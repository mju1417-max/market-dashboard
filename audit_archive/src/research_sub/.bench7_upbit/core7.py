#!/usr/bin/env python3
"""7차 업비트 독립 연구 — 공용 로더/검출기 (읽기 전용).

설계 원칙
- 운영 DB는 `file:...?mode=ro` + `PRAGMA query_only=1` 로만 연다. 쓰기 0.
- 6차(`.bench6_20261118/eval6.py`)를 import 하지 않고 **독립 재작성**했다.
  같은 정의를 옮겨 적고, 재현 수치가 맞는지부터 확인한다(§재현).
- 검출기는 forward_tracker.py 의 실제 정의를 베껴 벡터화했다(주석에 근거 표기).
"""
import sqlite3
import numpy as np
from datetime import datetime, timezone, timedelta

KST = timezone(timedelta(hours=9))
WS = "<WORKSPACE>"
OP_DB = WS + "/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
HIST_DB = WS + "/research/history_data.db"

NOISE_KRW = 10.0          # 10원 미만 틱 노이즈 제외 (운영 기준)
SURGE_PCT = 0.05
EVENT_COOLDOWN = 1800     # 6차 값(30분) — 재현용
TP_LO, TP_HI = 15 * 60, 60 * 60


def kst(*a):
    return int(datetime(*a, tzinfo=KST).timestamp())


def load_symbols(db=OP_DB, extra_where=""):
    """(market, dict(ts,o,h,l,c,v,tp)) 스트리밍. ts = 유닉스초(UTC)."""
    con = sqlite3.connect("file:%s?mode=ro" % db, uri=True)
    con.execute("PRAGMA query_only=1")
    con.execute("PRAGMA busy_timeout=5000")
    cur = con.execute(
        "SELECT market, CAST(strftime('%s', substr(ts_utc,1,19)) AS INTEGER), "
        "open, high, low, close, volume, trade_price FROM candles_1m "
        "ORDER BY market, ts_utc")
    sym, buf = None, []
    for row in cur:
        s = row[0]
        if s != sym:
            if sym is not None and buf:
                yield sym, _pack(buf)
            sym, buf = s, []
        buf.append(row[1:8])
    if sym is not None and buf:
        yield sym, _pack(buf)
    con.close()


def _pack(rows):
    n = len(rows)
    a = np.empty((n, 7))
    for i, r in enumerate(rows):
        a[i] = r[:7]
    return dict(ts=a[:, 0].astype(np.int64), o=a[:, 1], h=a[:, 2],
                l=a[:, 3], c=a[:, 4], v=a[:, 5], tp=a[:, 6], n=n)


def load_symbols_hist(db=HIST_DB):
    con = sqlite3.connect("file:%s?mode=ro" % db, uri=True)
    con.execute("PRAGMA query_only=1")
    cur = con.execute("SELECT market, ts, open, high, low, close, volume, trade_value "
                      "FROM upbit_1m ORDER BY market, ts")
    sym, buf = None, []
    for row in cur:
        s = row[0]
        if s != sym:
            if sym is not None and buf:
                yield sym, _pack(buf)
            sym, buf = s, []
        buf.append(row[1:8])
    if sym is not None and buf:
        yield sym, _pack(buf)
    con.close()


def find_events(a, cooldown=EVENT_COOLDOWN, noise=NOISE_KRW):
    """세션 내 +5% 첫 봉. 6차와 같은 정의(직전 4~6분 종가 대비), 독립 구현.

    반환: [(ts, {'d60':bool,'d15':bool})], [갭 직후 급등 ts]
    """
    ts, c = a["ts"], a["c"]
    n = len(ts)
    out, gap = [], []
    if n < 7:
        return out, gap
    idx_of = {int(t): k for k, t in enumerate(ts)}
    last = None
    for i in range(1, n):
        if ts[i] - ts[i - 1] > 600:          # 세션 갭: 갭 직후는 참조 없음
            prev = c[i - 1]
            if prev > 0 and c[i] / prev - 1.0 >= SURGE_PCT and c[i] >= noise:
                gap.append(int(ts[i]))
            continue
        if c[i] <= 0 or c[i] < noise:
            continue
        ref = None
        for back in (360, 300, 240):
            j = idx_of.get(int(ts[i]) - back)
            if j is not None and c[j] > 0:
                ref = c[j]
                break
        if ref is None or c[i] / ref - 1.0 < SURGE_PCT:
            continue
        if last is not None and ts[i] - last < cooldown:
            continue
        last = int(ts[i])
        d60 = i >= 60 and (ts[i] - ts[i - 60]) == 3600
        d15 = i >= 15 and (ts[i] - ts[i - 15]) == 900
        out.append((int(ts[i]), {"d60": bool(d60), "d15": bool(d15)}))
    return out, gap


def signals(a, rule, floor):
    """검출기별 신호 인덱스(벡터). forward_tracker.py 정의 그대로.

    S1   : 5분 거래량 ≥ 3×60분 평균, 5분 수익률 ≥ +0.5%, 최근 5봉 중 양봉 ≥3
    GEN3 : 당일 누적 레인지 하단 15% 이내, 60분 수익률 ≤ −1.5%, 60분 거래대금 ≥ 1천만
    ACCEL: 5분 수익률 ≥ +2.0% 이고 5분 수익률 ≥ 2× 직전 15분 수익률
    VOL3X: 5분 거래량 ≥ 3×60분 평균 (거래량만)
    공통 : 60분 연속 봉(dense), 60분 거래대금 ≥ floor, c>0
    """
    ts, o, h, l, c, v, tp = (a["ts"], a["o"], a["h"], a["l"], a["c"],
                             a["v"], a["tp"])
    n = len(ts)
    if n < 62:
        return np.array([], dtype=np.int64), {}
    i = np.arange(60, n)
    dense = (ts[i] - ts[i - 60]) == 3600
    pv = np.concatenate([[0.0], np.cumsum(tp)])
    vol60 = (pv[i] - pv[i - 60]) / 60.0
    ok = dense & (vol60 > 0) & (c[i] > 0) & (c[i - 60] > 0) & (c[i] >= NOISE_KRW)
    strength = np.zeros(len(i))
    if rule in ("S1", "VOL3X"):
        vol5 = (pv[i + 1] - pv[i - 4]) / 5.0
        ok &= vol5 >= 3.0 * vol60
        strength = vol5 / np.maximum(vol60, 1e-9)
        if rule == "S1":
            ret5 = c[i] / c[i - 5] - 1.0
            ok &= ret5 >= 0.005
            greens = np.zeros(len(i))
            for k in range(5):
                greens += (c[i - k] > o[i - k])
            ok &= greens >= 3
    elif rule == "ACCEL":
        ret5 = c[i] / c[i - 5] - 1.0
        prior15 = c[i - 5] / c[i - 20] - 1.0
        ok &= (ret5 >= 0.02) & (ret5 >= 2.0 * prior15)
        strength = ret5 * 100.0
    elif rule == "GEN3":
        day0 = np.array([int(datetime.fromtimestamp(int(t), KST).replace(
            hour=0, minute=0, second=0, microsecond=0).timestamp()) for t in ts[i]])
        ok &= ((ts[i] - day0) // 60) >= 60
        pos = np.ones(len(i))
        j = 0
        while j < len(i):
            k = j
            while k + 1 < len(i) and day0[k + 1] == day0[j]:
                k += 1
            hh = np.maximum.accumulate(h[i[j:k + 1]])
            ll = np.minimum.accumulate(l[i[j:k + 1]])
            rng = hh - ll
            pos[j:k + 1] = np.where(rng > 0,
                                    (c[i[j:k + 1]] - ll) / np.maximum(rng, 1e-9), 1.0)
            j = k + 1
        ok &= pos <= 0.15
        ret60 = c[i] / c[i - 60] - 1.0
        ok &= ret60 <= -0.015
        strength = -ret60 * 100.0        # 낙폭 깊이
    if len(strength) == len(i) and rule != "S1":
        pass
    turn = pv[i] - pv[i - 60]
    ok &= turn >= floor
    sel = np.where(ok)[0]
    return i[sel], {"strength": strength[sel]}


def to_signals(a, idx, strength, cooldown, session="24h"):
    """종목별 쿨다운 적용 → [(ts, strength)]."""
    if len(idx) == 0:
        return []
    ts = a["ts"]
    out, last = [], None
    for k, ii in enumerate(idx):
        t = int(ts[ii])
        if last is not None and t - last < cooldown:
            continue
        if not session_ok(t, session):
            continue
        out.append((t, float(strength[k])))
        last = t
    return out


def session_ok(ts, session):
    if session == "24h":
        return True
    dt = datetime.fromtimestamp(ts, KST)
    if dt.weekday() >= 5:
        return False
    m = dt.hour * 60 + dt.minute
    if session == "kr":
        return 540 <= m <= 930
    return m >= 1410 or m <= 360


def tp_hits(sig_ts, ev_ts):
    """신호별 적중 수: 같은 종목 급등 e 가 15분 ≤ e−t ≤ 60분."""
    if not sig_ts or not ev_ts:
        return 0
    ev = np.asarray(sorted(ev_ts), dtype=np.int64)
    k = np.searchsorted(ev, np.asarray(sig_ts, dtype=np.int64) + TP_LO, "left")
    ok = k < len(ev)
    hits = 0
    for a, b in zip(k, np.asarray(sig_ts, dtype=np.int64)):
        if a < len(ev) and ev[a] <= b + TP_HI:
            hits += 1
    return hits


def tp_hits_vec(sig_ts, ev_ts):
    """벡터화 판정(순열검정용): 적중 신호 인덱스 boolean 배열."""
    s = np.asarray(sig_ts, dtype=np.int64)
    if len(s) == 0 or not ev_ts:
        return np.zeros(len(s), dtype=bool)
    ev = np.asarray(sorted(ev_ts), dtype=np.int64)
    k = np.searchsorted(ev, s + TP_LO, "left")
    ok = np.zeros(len(s), dtype=bool)
    valid = k < len(ev)
    ok[valid] = ev[k[valid]] <= s[valid] + TP_HI
    return ok


def recall_events(sig_ts, ev_ts):
    """적중 급등 수: 급등 e 앞 15~60분 안에 신호가 있는 e."""
    if not sig_ts or not ev_ts:
        return 0
    sg = np.asarray(sorted(sig_ts), dtype=np.int64)
    hit = 0
    for e in ev_ts:
        k = np.searchsorted(sg, e - TP_LO, "right")
        if k > 0 and sg[k - 1] >= e - TP_HI:
            hit += 1
    return hit


def day_str(t):
    return datetime.fromtimestamp(int(t), KST).strftime("%Y-%m-%d")
