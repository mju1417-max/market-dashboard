#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""조기 포착 Shadow `UP_EARLY_CAPTURE_R1` — 5분 회차 러너에 붙는 F 팔 (비거래·연구 전용).

사전등록: research/.p88_track_b/shadow_prereg_UP_EARLY_CAPTURE_R1.json (기준은 DEV 11-18~23 고정)
규칙(고정 — 바꾸면 새 사전등록)
  후보 풀  : 89차 P1 '완화 풀' 과 같은 조건 — 일중 위치 pos<=0.40, 직전 60분 수익률 <= -0.5%,
             60분 거래대금 >= 1,000만원, 가격 >= 10원, KST 하루 첫 60분 제외, 종목당 30분 쿨다운.
  자격     : ① 시장 대비 상대강도 rs15 = 종목 직전 15분 수익률 − 전 종목 동일가중 15분 수익률 <= -0.50%p
             ② 거래대금 가속 turn_ratio = 직전 15분 거래대금 / (60분 거래대금/4) >= 0.80
             ③ 60분 거래대금 >= 3.0억원
  예산     : 하루 **체결 20건**(FIFO) · 종목 30분 쿨다운 · 120분 보유 · 왕복 0.1999% 차감
  진입     : 신호를 실제로 본 시점 이후 첫 1분봉 시가(룩어헤드 0). 과거 검증은 데이터 도착시각 기준.

왜 이 규칙인가(DEV 실측, 89차 P1 후속)
  급등군(누락 급등 직전 후보 판단점 369건) vs 동시간대·동유동성 대조군(1,488건):
    rs15 중앙 −0.658%p vs −0.313%p (AUC 0.383 — 급등 직전이 시장 대비 더 약하다)
    turn_ratio 중앙 0.954 vs 0.880 (AUC 0.518)
  DEV 그리드에서 필터 없이 유동성 순위만 쓰는 것(손익 +0.297)과 같은 손익을 유지하면서
  포착률을 18→26건으로 올린 셀이 이 조합이었다(상세 research/.p90_early/*.json).

쓰기는 이 액션의 state/ 안에서만. 업비트 1분봉 DB·GEN3 장부는 read-only.
"""
from __future__ import annotations

import json
import math
import os
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
ROOT = Path("<WORKSPACE>")
UPDB = ROOT / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"

NAME = "EARLY_CAPTURE_R1"
PREREG = ROOT / "research" / ".p88_track_b" / "shadow_prereg_UP_EARLY_CAPTURE_R1.json"
REGISTERED_AT = "2026-11-26T21:05:00+09:00"      # 사전등록 확정 시각 — 이 이후 신호만 분모
RULES = {
    "pos_max": 0.40,
    "ret60_max_pct": -0.5,
    "tv60_min_krw": 10_000_000.0,       # 후보 풀 최소 유동성
    "tv60_elig_min_krw": 300_000_000.0,  # 자격 ③
    "price_min_krw": 10.0,
    "minute_of_day_min": 60,
    "rs15_max_pct": -0.50,
    "turn_ratio_min": 0.80,
}
BUDGET_PER_DAY = 20
COOLDOWN_MIN = 30
HOLD_MIN = 120
FEE, SLIP = 0.0005, 0.0005
JUDGEMENT = {
    "matured_target": 200,
    "min_independent_blocks": 10,
    "block_min_trades": 5,
    "interim_days": 7,
    "primary": {"ci95_lower_gt": 0.0, "pf_gt": 1.05, "top3_excluded_gt": 0.0},
    "secondary": {"capture_lift_min": 1.5, "delta_vs_gen3_pp_min": -0.10},
    "stop": {"at_n": 75, "if_ci95_upper_lt": 0.0, "or_pf_lt": 0.85},
}
STORE_FIELDS = ["id", "symbol", "decision_at", "decision_epoch", "signal_ep", "entry_ts", "entry_ts_epoch",
                "entry_price", "exit_ts_epoch", "exit_price", "pnl_pct", "matured", "day_kst",
                "tv60", "tv15", "ret60", "ret15", "rs15", "mkt_ret15", "turn_ratio", "pos",
                "minute_of_day", "gate", "capture_hit", "capture_onset_ep", "lead_min", "late",
                # 2026-11-26 #19217 — 수신시각·진입시점 분해·판단시점 예측 고정(기록 필드 전용).
                "received_at", "received_epoch", "recv_verified", "entry_vs_onset",
                "expected_upside_pct", "expected_upside_state", "horizon_min", "horizon_state"]

# 판단 시점 예측이 없는 경우의 상태값(상수·휴리스틱으로 채우지 않는다).
UNMEASURED = "unmeasured"
RULE_FIXED = "rule_fixed"


def iso(ts):
    return datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%dT%H:%M:%S")


def ep_of(s):
    try:
        return int(datetime.fromisoformat(str(s)[:19]).replace(tzinfo=KST).timestamp())
    except Exception:
        return None


def rnd(x, k=4):
    if x is None:
        return None
    try:
        v = float(x)
    except Exception:
        return None
    return None if (math.isnan(v) or math.isinf(v)) else round(v, k)


def conn():
    c = sqlite3.connect("file:%s?mode=ro" % UPDB, uri=True, timeout=60)
    c.execute("PRAGMA busy_timeout=60000")
    return c


def kst_day_start(ts):
    d = datetime.fromtimestamp(int(ts), KST)
    return int(d.replace(hour=0, minute=0, second=0, microsecond=0).timestamp())


def utc_str(ts):
    return datetime.fromtimestamp(int(ts), timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


# ─────────────────────────────────────────────────────────── 후보 탐지(라이브)
def _series(g):
    """한 종목의 (grid, close, high, low, volume) — 1분 그리드, 결측은 ffill(거래량 0)."""
    import numpy as np
    import pandas as pd
    g = g.drop_duplicates("ts_utc").set_index("ts_utc")
    g["ep"] = (pd.to_datetime(g.index, utc=True).tz_localize(None)
               .astype("datetime64[s]").astype("int64"))
    g = g.set_index("ep").sort_index()
    grid = pd.RangeIndex(int(g.index.min()), int(g.index.max()) + 1, 60)
    return (grid,
            g["close"].reindex(grid).ffill(),
            g["high"].reindex(grid).ffill(),
            g["low"].reindex(grid),
            g["volume"].reindex(grid).fillna(0.0),
            g["open"].reindex(grid),
            g["close"].reindex(grid))


def detect(now_ts, look_back_min=6, con=None):
    """지금까지 들어온 1분봉으로 후보를 찾는다. 진입가는 여기서 쓰지 않는다(다음 봉 시가)."""
    import numpy as np
    import pandas as pd
    c = con or conn()
    own = con is None
    try:
        lo = kst_day_start(now_ts) - 3600
        q = ("select market, ts_utc, open, high, low, close, volume from candles_1m "
             "where ts_utc >= ?")
        df = pd.read_sql_query(q, c, params=[utc_str(lo)])
    finally:
        if own:
            c.close()
    if df.empty:
        return [], {"reason": "no_bars"}
    df = df.sort_values(["market", "ts_utc"])
    last_ep = int(pd.to_datetime(df["ts_utc"], utc=True).max().tz_localize(None)
                  .value // 10**9)
    # 평가 대상 분: 지금까지 확정된 최근 look_back_min 분
    tgrid = list(range(int(last_ep) - (look_back_min - 1) * 60, int(last_ep) + 1, 60))
    tgrid = [t for t in tgrid if t % 60 == 0]
    ret15_by_t = {}
    cand = []
    for m, g in df.groupby("market", sort=False):
        try:
            grid, close, high, low, vol, op, cl = _series(g)
        except Exception:
            continue
        if len(grid) < 70:
            continue
        day = (grid.to_numpy() + 9 * 3600) // 86400
        dser = pd.Series(day, index=grid)
        cum_h = high.groupby(dser).cummax()
        cum_l = low.groupby(dser).cummin()
        pos = (close - cum_l) / (cum_h - cum_l).replace(0, np.nan)
        ret60 = close / close.shift(60) - 1
        ret15 = close / close.shift(15) - 1
        tv = close * vol
        tv60 = tv.rolling(60, min_periods=20).sum()
        tv15 = tv.rolling(15, min_periods=5).sum()
        idx = {int(t): i for i, t in enumerate(grid.to_numpy())}
        for t in tgrid:
            i = idx.get(t)
            if i is None or pd.isna(close.iloc[i]) or pd.isna(ret60.iloc[i]) or pd.isna(ret15.iloc[i]):
                continue
            ret15_by_t.setdefault(t, []).append(float(ret15.iloc[i]))
            px = float(close.iloc[i])
            if px < RULES["price_min_krw"]:
                continue
            if float(pos.iloc[i]) > RULES["pos_max"]:
                continue
            if float(ret60.iloc[i]) * 100 > RULES["ret60_max_pct"]:
                continue
            if float(tv60.iloc[i]) < RULES["tv60_min_krw"]:
                continue
            mod = int((t + 9 * 3600) % 86400 // 60)
            if mod < RULES["minute_of_day_min"]:
                continue
            t15 = float(tv15.iloc[i]) if pd.notna(tv15.iloc[i]) else None
            cand.append({"symbol": m, "signal_ep": t, "close": px,
                         "ret15": float(ret15.iloc[i]) * 100, "ret60": float(ret60.iloc[i]) * 100,
                         "pos": float(pos.iloc[i]), "tv60": float(tv60.iloc[i]), "tv15": t15,
                         "turn_ratio": (t15 / (float(tv60.iloc[i]) / 4.0)) if (t15 and float(tv60.iloc[i]) > 0) else None,
                         "minute_of_day": mod})
    mkt = {t: (sum(v) / len(v) * 100 if v else None) for t, v in ret15_by_t.items()}
    for x in cand:
        mv = mkt.get(x["signal_ep"])
        x["mkt_ret15"] = mv
        x["rs15"] = (x["ret15"] - mv) if mv is not None else None
    out = []
    for x in cand:
        gate = None
        if x["rs15"] is None:
            gate = "rs15_missing"
        elif x["rs15"] > RULES["rs15_max_pct"]:
            gate = "rs15_gt_max"
        elif x["turn_ratio"] is None:
            gate = "turn_ratio_missing"
        elif x["turn_ratio"] < RULES["turn_ratio_min"]:
            gate = "turn_ratio_lt_min"
        elif x["tv60"] < RULES["tv60_elig_min_krw"]:
            gate = "tv60_lt_elig"
        out.append(dict(x, gate=gate))
    # 종목별로는 가장 이른 통과 시점 하나만 의미가 있다
    out.sort(key=lambda d: (d["signal_ep"], d["symbol"]))
    return out, {"last_bar_ep": last_ep, "evaluated_minutes": len(tgrid),
                 "pool_candidates": len(cand), "eligible": sum(1 for x in out if x["gate"] is None)}


# ─────────────────────────────────────────────────────────── 저장소
def store_path(state):
    return Path(state) / "shadow_early_capture.jsonl"


def load_store(state):
    rows = {}
    p = store_path(state)
    if p.exists():
        for line in p.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                d = json.loads(line)
            except Exception:
                continue
            if d.get("id"):
                rows[d["id"]] = d
    return rows


def save_store(state, rows):
    p = store_path(state)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(".jsonl.tmp")
    with open(tmp, "w", encoding="utf-8") as fh:
        for r in sorted(rows.values(), key=lambda x: (x.get("entry_ts_epoch") or 0, str(x.get("id")))):
            fh.write(json.dumps({k: r.get(k) for k in STORE_FIELDS}, ensure_ascii=False) + "\n")
    tmp.replace(p)


def _bars_at(con, sym, ts):
    row = con.execute("select open, close, high, low from candles_1m where market=? and ts_utc=?",
                      (sym, utc_str(ts))).fetchone()
    return row


def backfill(state, rows, now_ts, con=None):
    """진입·청산 가격과 포착 여부를 DB 에서 채운다(추정 금지 — 봉이 없으면 비워 둔다)."""
    c = con or conn()
    own = con is None
    try:
        for r in rows.values():
            e = r.get("entry_ts_epoch")
            if e and r.get("entry_price") is None:
                b = _bars_at(c, r["symbol"], int(e))
                if b:
                    r["entry_price"] = float(b[0])
            x = (int(e) + HOLD_MIN * 60) if e else None
            if x:
                r["exit_ts_epoch"] = x
                if r.get("exit_price") is None and now_ts >= x + 60:
                    b = _bars_at(c, r["symbol"], x)
                    if b:
                        r["exit_price"] = float(b[1])
            if (r.get("entry_price") and r.get("exit_price") and r.get("pnl_pct") is None):
                r["pnl_pct"] = ((float(r["exit_price"]) * (1 - FEE) * (1 - SLIP))
                                / (float(r["entry_price"]) * (1 + FEE) * (1 + SLIP)) * 100 - 100)
                r["matured"] = True
            if r.get("entry_ts_epoch") and r.get("capture_hit") is None \
                    and now_ts >= int(r["entry_ts_epoch"]) + 2 * 3600:
                hit, onset = surge_near(c, r["symbol"], int(r["entry_ts_epoch"]))
                r["capture_hit"] = bool(hit)
                r["capture_onset_ep"] = onset
                # ①/② 분해용 고정 필드(2026-11-26 #19217) — 나중에 규칙이 바뀌어도 남는다.
                if hit and onset:
                    r["entry_vs_onset"] = ("pre_onset" if int(onset) > int(r["entry_ts_epoch"])
                                          else "at_or_after_onset")
                elif hit is False:
                    r["entry_vs_onset"] = "no_surge"
                r["lead_min"] = (rnd((onset - int(r["entry_ts_epoch"])) / 60.0, 1)
                                 if (hit and onset and onset >= int(r["entry_ts_epoch"])) else None)
    finally:
        if own:
            c.close()
    return rows


def surge_near(con, sym, entry_ep):
    """그 종목에 진입 −5분 ~ +60분 사이에 +5%/60분 급등 사건 시작이 있었나(정의 고정)."""
    import numpy as np
    import pandas as pd
    lo, hi = int(entry_ep) - 300 - 7200, int(entry_ep) + 3600 + 7200
    q = ("select ts_utc, open, high, low, close, volume from candles_1m "
         "where market=? and ts_utc >= ? and ts_utc <= ? order by ts_utc")
    df = pd.read_sql_query(q, con, params=[sym, utc_str(lo), utc_str(hi)])
    if len(df) < 200:
        return None, None
    df["ep"] = (pd.to_datetime(df["ts_utc"], utc=True).dt.tz_localize(None)
                .astype("datetime64[s]").astype("int64"))
    g = df.set_index("ep").sort_index()
    grid = pd.RangeIndex(int(g.index.min()), int(g.index.max()) + 1, 60)
    close = g["close"].reindex(grid).ffill()
    high = g["high"].reindex(grid).ffill()
    vol = g["volume"].reindex(grid).fillna(0.0)
    tv60 = (close * vol).rolling(60, min_periods=20).sum()
    fwdmax = high[::-1].rolling(60).max()[::-1]
    ev = ((fwdmax / close - 1) * 100 >= 5.0) & (close >= 10) & (tv60 >= 1e7)
    idx = np.where(ev.fillna(False).to_numpy())[0]
    onsets = []
    last = -10**9
    for i in idx:
        if grid[i] - last >= 7200:
            onsets.append(int(grid[i]))
            last = grid[i]
    for on in onsets:
        if int(entry_ep) - 300 <= on <= int(entry_ep) + 3600:
            return True, on
    return False, None


def _capture_cache_load(state):
    p = Path(state) / ".capture_cache.json"
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except Exception:
        return {}


def _capture_cache_save(state, cache):
    try:
        p = Path(state) / ".capture_cache.json"
        tmp = p.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(cache, ensure_ascii=False), encoding="utf-8")
        tmp.replace(p)
    except OSError:
        pass


def capture_lookup(cache, con, sym, entry_ep):
    """(hit, onset) — 포착 사건 조회(캐시 공유). 데이터 부족은 (None, None)으로 두고 다음에 다시 본다."""
    key = "%s|%d" % (sym, int(entry_ep))
    if key not in cache:
        hit, onset = surge_near(con, sym, int(entry_ep))
        if hit is None:
            return None, None
        cache[key] = {"hit": bool(hit), "onset": onset}
    v = cache[key]
    return v.get("hit"), v.get("onset")


def receipts_for(rows, con):
    """신호봉 (symbol, signal_ep) 의 `bar_receipts.received_at` 을 채운다(추정 금지).

    영수증이 없는 행은 비워 두고 `recv_verified=False` 로 남긴다 — 시각을 지어내지 않는다.
    수집기가 나중에 그 봉을 받으면 다음 회차에 True 로 바뀐다.
    """
    need = [(r.get("symbol"), int(r["signal_ep"])) for r in rows
            if r.get("symbol") and r.get("signal_ep") and not r.get("received_epoch")]
    if not need:
        return 0
    got = {}
    symbols = sorted({s for s, _ in need})
    for i in range(0, len(symbols), 200):
        chunk = symbols[i:i + 200]
        q = ("select market, bar_ts, received_at from bar_receipts where market in (%s)"
             % ",".join("?" * len(chunk)))
        for m, ts, ra in con.execute(q, chunk):
            got[(m, int(ts))] = int(ra)
    filled = 0
    for r in rows:
        if not r.get("signal_ep") or r.get("received_epoch"):
            continue
        key = (r.get("symbol"), int(r["signal_ep"]))
        if key in got:
            r["received_epoch"] = got[key]
            r["received_at"] = iso(got[key])
            r["recv_verified"] = True
            filled += 1
        elif r.get("recv_verified") is None:
            r["recv_verified"] = False
    return filled


# ①/② 분해 정의 — 진입시각과 그 진입에 연결된 급등 시작(onset)의 순서로만 나눈다.
TIMING_BUCKETS = ("pre_onset", "at_or_after_onset", "no_surge", "unmeasured")
TIMING_DEF = {
    "pre_onset": "급등 시작 전 진입 — onset > entry (사전 포착), lead_min>0",
    "at_or_after_onset": "급등 시작 시점·이후 진입 — onset <= entry (추격, 진입 창은 onset-5분~+60분)",
    "no_surge": "연결된 급등 사건 없음(포착 채점 완료 후 미포착)",
    "unmeasured": "capture 채점 전(진입 +2시간 미경과 등) 또는 onset 미상 — 0으로 계상하지 않음",
}


def _timing_bucket(r):
    hit, onset, ent = r.get("capture_hit"), r.get("capture_onset_ep"), r.get("entry_ts_epoch")
    if hit is None or not ent:
        return "unmeasured"
    if not hit:
        return "no_surge"
    if not onset:
        return "unmeasured"
    return "pre_onset" if int(onset) > int(ent) else "at_or_after_onset"


def _bucket_stats(xs):
    pn = [float(x["pnl_pct"]) for x in xs
          if x.get("matured") and isinstance(x.get("pnl_pct"), (int, float))]
    return {"n": len(xs), "matured": len(pn),
            "mean_pnl_pct": rnd(sum(pn) / len(pn), 4) if pn else None,
            "receipt_verified": sum(1 for x in xs if x.get("recv_verified") is True)}


def entry_timing(rows):
    """2026-11-26 #19217 — ①급등 전 진입 ②급등 시점·이후 진입 ③수신시각 확인 건수 분해.

    같은 진입 표본을 세 축으로 나눈다(합은 전체와 같다). 판단 시점 예측 상승률이
    기록된 행만 `measured` 로 세고, 없으면 `unmeasured`(NULL) — 상수로 채우지 않는다.
    """
    import numpy as np
    rows = list(rows)
    buckets = {k: [] for k in TIMING_BUCKETS}
    for r in rows:
        buckets[_timing_bucket(r)].append(r)
    out = {"n_entries": len(rows)}
    for k in TIMING_BUCKETS:
        out[k] = _bucket_stats(buckets[k])
    known = sum(1 for r in rows if r.get("recv_verified") is True)
    out["receipt"] = {"verified": known, "unverified": len(rows) - known,
                      "rate_pct": rnd(100.0 * known / max(len(rows), 1), 1),
                      "basis": "bar_receipts에 신호봉 수신 기록이 있는 진입"}
    ups = [float(r["expected_upside_pct"]) for r in rows
           if r.get("expected_upside_pct") is not None
           and r.get("expected_upside_state") == "measured"]
    out["expected_upside"] = {
        "measured": len(ups), "unmeasured": len(rows) - len(ups),
        "median_pct": rnd(float(np.median(ups)), 3) if ups else None,
        "horizon_min": HOLD_MIN, "horizon_state": RULE_FIXED,
        "horizon_basis": "사전등록 보유 120분(규칙 고정) — 예측 도달시간(eta) 아님",
        "note": "판단 시점 예측 상승률 산출기가 없으면 unmeasured(NULL)로 남긴다."}
    out["definition"] = TIMING_DEF
    return out


def timing_of_entries(entries, state, con, cache=None):
    """다른 팔(GEN3 등)의 진입 목록에 같은 정의로 ①/②/③ 을 낸다(포착 캐시 공유).

    entries: [{"symbol", "entry_ts_epoch", "pnl_pct"?, "matured"?, "receipt_verified"?, ...}]
    """
    cache = cache if cache is not None else _capture_cache_load(state)
    rows = []
    for e in entries:
        sym, ent = e.get("symbol"), e.get("entry_ts_epoch")
        if not sym or not ent:
            continue
        hit, onset = capture_lookup(cache, con, sym, ent)
        rv = e.get("recv_verified")
        rows.append({"symbol": sym, "entry_ts_epoch": int(ent), "pnl_pct": e.get("pnl_pct"),
                     "matured": bool(e.get("matured")), "capture_hit": hit,
                     "capture_onset_ep": int(onset) if onset else None,
                     "recv_verified": True if rv is True else (False if rv is False else None),
                     "expected_upside_pct": e.get("expected_upside_pct"),
                     "expected_upside_state": e.get("expected_upside_state")})
    _capture_cache_save(state, cache)
    return entry_timing(rows)


def capture_of_entries(entries, state, con):
    """다른 팔(GEN3 A팔)의 진입 목록에 대해 같은 정의로 포착률을 낸다. 결과는 state/.capture_cache.json 에 캐시."""
    cache = _capture_cache_load(state)
    hits, leads, evaluated = 0, [], 0
    for e in entries:
        sym, t = e.get("symbol"), e.get("entry_ts_epoch")
        if not sym or not t:
            continue
        hit, onset = capture_lookup(cache, con, sym, int(t))
        if hit is None:
            continue                    # 데이터 부족 — 다음 회차에 다시
        evaluated += 1
        if hit:
            hits += 1
            if onset and onset >= int(t):
                leads.append((onset - int(t)) / 60.0)
    _capture_cache_save(state, cache)
    import numpy as np
    n = len(entries)
    return {"entries": n, "capture_evaluated": evaluated, "captured": hits,
            "capture_rate_pct": rnd(100.0 * hits / max(n, 1), 2),
            "capture_per_100_entries": rnd(100.0 * hits / max(n, 1), 2),
            "lead_median_min": rnd(float(np.median(leads)), 1) if leads else None, "lead_n": len(leads)}


# ─────────────────────────────────────────────────────────── 지표·판정
def metrics(pnls, block=10, iters=1500, seed=90):
    import random
    xs = [float(x) for x in pnls if x is not None]
    n = len(xs)
    if not n:
        return {"n": 0}
    wins = sum(1 for x in xs if x > 0)
    gains = sum(x for x in xs if x > 0)
    losses = -sum(x for x in xs if x <= 0)
    rnd = random.Random(seed)
    ci = [None, None]
    if n >= block * 2:
        nb = max(1, n // block)
        ms = []
        for _ in range(iters):
            s = 0.0
            for _ in range(nb):
                i = rnd.randrange(0, max(1, n - block + 1))
                s += sum(xs[i:i + block])
            ms.append(s / (nb * block))
        ms.sort()
        ci = [rnd_r(ms[int(0.025 * len(ms))]), rnd_r(ms[int(0.975 * len(ms)) - 1])]
    srt = sorted(xs, reverse=True)
    return {"n": n, "mean_pct": rnd_r(sum(xs) / n), "sum_pct": rnd_r(sum(xs), 3),
            "wins": wins, "win_rate": rnd_r(100.0 * wins / n, 2),
            "pf": (rnd_r(gains / losses, 3) if losses > 0 else None),
            "ci95_block": ci,
            "mean_excl_top3": (rnd_r(sum(srt[3:]) / max(1, len(srt) - 3)) if n > 3 else None)}


def rnd_r(x, k=4):
    return rnd(x, k)


def blocks_of(rows):
    per = {}
    for r in rows:
        if r.get("matured") and r.get("pnl_pct") is not None:
            per.setdefault(r.get("day_kst"), []).append(r)
    return {d: len(v) for d, v in sorted(per.items()) if len(v) >= JUDGEMENT["block_min_trades"]}


def verdict(m, gen3, n_matured, n_blocks, days_elapsed, capture, gen3_capture):
    res = {"arm": NAME, "n_matured": n_matured, "n_blocks": n_blocks, "days_elapsed": days_elapsed,
           "matured_target": JUDGEMENT["matured_target"], "min_blocks": JUDGEMENT["min_independent_blocks"],
           "verdict": "running", "interim_only": True, "reasons": []}
    ci = m.get("ci95_block") or [None, None]
    if n_matured >= JUDGEMENT["stop"]["at_n"] and \
            ((ci[1] is not None and ci[1] < JUDGEMENT["stop"]["if_ci95_upper_lt"])
             or (m.get("pf") is not None and m['pf'] < JUDGEMENT["stop"]["or_pf_lt"])):
        res.update(verdict="stop_discard", interim_only=False,
                   reasons=["중단 규칙: 성숙 %d건에서 CI 상한<0 또는 PF<0.85" % n_matured])
        return res
    if n_matured < JUDGEMENT["matured_target"] or n_blocks < JUDGEMENT["min_independent_blocks"]:
        if days_elapsed >= JUDGEMENT["interim_days"]:
            res["reasons"].append("7일 중간 점검(판정 아님): 성숙 %d/%d, 블록 %d/%d"
                                  % (n_matured, JUDGEMENT["matured_target"], n_blocks,
                                     JUDGEMENT["min_independent_blocks"]))
        return res
    pf_ok = ((m.get("pf") is None and m.get("n") and m.get("wins") == m.get("n"))
             or (m.get("pf") or 0) > JUDGEMENT["primary"]["pf_gt"])
    ok = (ci[0] is not None and ci[0] > JUDGEMENT["primary"]["ci95_lower_gt"] and pf_ok
          and (m.get("mean_excl_top3") if m.get("mean_excl_top3") is not None else -1)
          > JUDGEMENT["primary"]["top3_excluded_gt"])
    # 2차 A: 같은 예산에서 포착 효율
    f_per100 = capture.get("capture_per_100_entries")
    g_per100 = gen3_capture.get("capture_per_100_entries")
    res["capture_lift"] = (rnd(f_per100 / g_per100, 2) if (f_per100 is not None and g_per100) else None)
    if res["capture_lift"] is not None:
        ok = ok and res["capture_lift"] >= JUDGEMENT["secondary"]["capture_lift_min"]
    else:
        ok = False
    # 2차 B: 건당 손익이 GEN3 대비 −0.10%p 이내
    if m.get("mean_pct") is not None and (gen3 or {}).get("mean_pct") is not None:
        res["delta_vs_gen3_pp"] = rnd(m["mean_pct"] - gen3["mean_pct"], 4)
        ok = ok and res["delta_vs_gen3_pp"] >= JUDGEMENT["secondary"]["delta_vs_gen3_pp_min"]
    else:
        ok = False
    res.update(verdict=("pass_candidate_promotion" if ok else "hold"), interim_only=False,
               reasons=["성숙 200·블록 10 충족 후 판정(포착 효율·GEN3 대비 손익 포함)"])
    return res


# ─────────────────────────────────────────────────────────── 회차 실행
def measure(state, now_ts, gen3_metrics=None, gen3_capture=None, write=False, con=None):
    import numpy as np
    state = Path(state)
    store = load_store(state)
    reg = ep_of(REGISTERED_AT) or 0
    info = {"registered_at": REGISTERED_AT, "since": REGISTERED_AT, "rules": RULES,
            "budget_per_day": BUDGET_PER_DAY, "cooldown_min": COOLDOWN_MIN, "hold_min": HOLD_MIN,
            "prereg": str(PREREG)}
    # 1) 새 후보
    c = con or conn()
    own = con is None
    try:
        cand, det = detect(now_ts, con=c)
        live = [x for x in cand if x["signal_ep"] + 60 >= reg]
        today = iso(now_ts)[:10]
        day_rows = [r for r in store.values() if r.get("day_kst") == today]
        filled = sum(1 for r in day_rows if not r.get("gate"))
        last_by_sym = {}
        for r in day_rows:
            t = int(r.get("entry_ts_epoch") or r.get("signal_ep") or 0)
            last_by_sym[r["symbol"]] = max(last_by_sym.get(r["symbol"], 0), t)
        accepted, blocked = 0, {}
        entry_ep = ((int(now_ts) // 60) + 1) * 60       # 지금 이후 첫 봉 — 룩어헤드 0
        for x in live:
            if x["gate"]:
                blocked[x["gate"]] = blocked.get(x["gate"], 0) + 1
                continue
            sym = x["symbol"]
            if sym in last_by_sym and (x["signal_ep"] - last_by_sym[sym]) < COOLDOWN_MIN * 60:
                blocked["cooldown"] = blocked.get("cooldown", 0) + 1
                continue
            if filled >= BUDGET_PER_DAY:
                blocked["budget"] = blocked.get("budget", 0) + 1
                continue
            rid = "EC1-%s-%d" % (sym, x["signal_ep"])
            if rid in store:
                continue
            store[rid] = {"id": rid, "symbol": sym, "decision_at": iso(x["signal_ep"] + 60),
                          "decision_epoch": x["signal_ep"] + 60, "signal_ep": x["signal_ep"],
                          "entry_ts": iso(entry_ep), "entry_ts_epoch": entry_ep,
                          "entry_price": None, "exit_ts_epoch": None, "exit_price": None,
                          "pnl_pct": None, "matured": False, "day_kst": today,
                          "tv60": x["tv60"], "tv15": x["tv15"], "ret60": rnd(x["ret60"]),
                          "ret15": rnd(x["ret15"]), "rs15": rnd(x["rs15"]),
                          "mkt_ret15": rnd(x["mkt_ret15"]), "turn_ratio": rnd(x["turn_ratio"], 3),
                          "pos": rnd(x["pos"], 3), "minute_of_day": x["minute_of_day"],
                          "gate": None, "capture_hit": None, "capture_onset_ep": None, "lead_min": None,
                          "late": False,
                          # 2026-11-26 #19217 — 수신시각·진입시점·판단시점 예측 고정(기록 필드).
                          "received_at": None, "received_epoch": None, "recv_verified": None,
                          "entry_vs_onset": None,
                          "expected_upside_pct": None, "expected_upside_state": UNMEASURED,
                          "horizon_min": HOLD_MIN, "horizon_state": RULE_FIXED}
            last_by_sym[sym] = x["signal_ep"]
            filled += 1
            accepted += 1
        # 2) 가격·포착 채우기
        store = backfill(state, store, now_ts, con=c)
        # 3) 신호봉 수신시각(bar_receipts) — 영수증이 있는 건만 확인으로 센다.
        receipts_for([r for r in store.values() if (r.get("signal_ep") or 0) + 60 >= reg],
                     con=c)
    finally:
        if own:
            c.close()

    rows = [r for r in store.values() if (r.get("signal_ep") or 0) + 60 >= reg]
    matured = [r for r in rows if r.get("matured") and r.get("pnl_pct") is not None]
    m = metrics([r["pnl_pct"] for r in matured])
    bl = blocks_of(rows)
    entered = [r for r in rows if not r.get("gate")]
    cap_rows = [r for r in rows if r.get("capture_hit") is not None]
    cap_hits = [r for r in cap_rows if r.get("capture_hit")]
    leads = [r["lead_min"] for r in cap_rows if r.get("capture_hit") and r.get("lead_min") is not None]
    capture = {"entries": len(rows), "capture_evaluated": len(cap_rows), "captured": len(cap_hits),
               "capture_rate_pct": rnd(100.0 * len(cap_hits) / max(len(rows), 1), 2),
               "capture_per_100_entries": rnd(100.0 * len(cap_hits) / max(len(rows), 1), 2),
               "lead_median_min": rnd(float(np.median(leads)), 1) if leads else None, "lead_n": len(leads)}
    days = 0
    if rows:
        d0 = min(str(r.get("day_kst")) for r in rows)
        days = (datetime.strptime(iso(now_ts)[:10], "%Y-%m-%d") - datetime.strptime(d0, "%Y-%m-%d")).days + 1
    j = verdict(m, gen3_metrics or {}, len(matured), len(bl), days, capture, gen3_capture or {})
    j["blocks_per_day"] = bl
    timing = entry_timing(rows)
    stale = [r for r in rows if not r.get("matured")
             and r.get("entry_ts_epoch") and int(r["entry_ts_epoch"]) + (HOLD_MIN + 20) * 60 < now_ts]
    diag = {"reason": "ok" if (det.get("pool_candidates") or 0) or rows else "market",
            "detail": "후보 풀 %s · 자격 %s · 신규 채택 %s · 차단 %s" % (
                det.get("pool_candidates"), det.get("eligible"), accepted, blocked)}
    out = {"prereg": str(PREREG), "since": REGISTERED_AT, "rules": RULES,
           "cycle": {"last_bar_ep": det.get("last_bar_ep"), "last_bar_kst": iso(det["last_bar_ep"])
                     if det.get("last_bar_ep") else None,
                     "evaluated_minutes": det.get("evaluated_minutes"),
                     "pool_candidates": det.get("pool_candidates"), "eligible": det.get("eligible"),
                     "n_new_accepted": accepted, "blocked": blocked,
                     "n_entries": len(rows), "n_matured": len(matured), "n_stale_unmatured": len(stale)},
           "arms": {"F_EARLY_CAPTURE_R1": dict(m, entered=len(rows), blocks=len(bl))},
           "capture": capture, "entry_timing": timing,
           "gen3_reference": {"metrics": gen3_metrics or {}, "capture": gen3_capture or {}},
           "judgement": j, "diagnosis": diag, "store": str(store_path(state)),
           "budget_note": "하루 체결 20건 FIFO·종목 30분 쿨다운·120분 보유·왕복 0.1999% — GEN3(A팔)와 같은 예산.",
           "coverage": {"entries_with_price": sum(1 for r in rows if r.get("entry_price")),
                        "capture_pending": sum(1 for r in rows if r.get("capture_hit") is None)}}
    if write:
        state.mkdir(parents=True, exist_ok=True)
        save_store(state, store)
        p = state / "shadow_early_capture_runs.jsonl"
        with open(p, "a", encoding="utf-8") as fh:
            fh.write(json.dumps({"at_kst": iso(now_ts), "cycle": out["cycle"], "arms": out["arms"],
                                 "capture": capture, "entry_timing": timing,
                                 "judgement": {k: j.get(k) for k in
                                                                   ("verdict", "n_matured", "n_blocks")}},
                                ensure_ascii=False) + "\n")
    return out, store


# ─────────────────────────────────────────────────────────── 자체검증
def checks():
    """고정 픽스처로 자격·판정 기계를 검증한다(외부 데이터 없음)."""
    import numpy as np
    ok = {}
    # 자격 필터 기계 — 규칙 상수와 비교 로직
    def gate_of(rs15, turn_ratio, tv60):
        if rs15 is None:
            return "rs15_missing"
        if rs15 > RULES["rs15_max_pct"]:
            return "rs15_gt_max"
        if turn_ratio is None:
            return "turn_ratio_missing"
        if turn_ratio < RULES["turn_ratio_min"]:
            return "turn_ratio_lt_min"
        if tv60 < RULES["tv60_elig_min_krw"]:
            return "tv60_lt_elig"
        return None
    ok["gate_pass"] = gate_of(-0.9, 1.2, 5e8) is None
    ok["gate_rs15"] = gate_of(-0.1, 1.2, 5e8) == "rs15_gt_max"
    ok["gate_turn"] = gate_of(-0.9, 0.3, 5e8) == "turn_ratio_lt_min"
    ok["gate_tv"] = gate_of(-0.9, 1.2, 1e8) == "tv60_lt_elig"
    ok["gate_missing"] = gate_of(None, 1.0, 5e8) == "rs15_missing"

    # 지표 기계
    m = metrics([1.0] * 30 + [-0.5] * 30)
    ok["metrics_pf"] = abs(m["pf"] - 2.0) < 1e-6
    ok["metrics_mean"] = abs(m["mean_pct"] - 0.25) < 0.01
    v = verdict(m, {"mean_pct": 0.2}, 100, 5, 7, {"capture_per_100_entries": 10.0},
                {"capture_per_100_entries": 8.0})
    ok["verdict_running"] = v["verdict"] == "running" and v["interim_only"]
    mp = metrics([1.0 if i % 2 else 0.2 for i in range(240)])    # CI 하한>0 인 픽스처
    ok["fixture_ci_positive"] = (mp["ci95_block"][0] or 0) > 0
    v2 = verdict(mp, {"mean_pct": 0.2}, 240, 12, 20, {"capture_per_100_entries": 20.0},
                 {"capture_per_100_entries": 8.0})
    ok["verdict_pass_requires_both"] = v2["verdict"] == "pass_candidate_promotion"
    v3 = verdict(mp, {"mean_pct": 1.0}, 240, 12, 20, {"capture_per_100_entries": 20.0},
                 {"capture_per_100_entries": 8.0})
    ok["verdict_blocks_worse_pnl"] = v3["verdict"] == "hold"      # GEN3 대비 −0.10 초과 악화
    v4 = verdict(mp, {"mean_pct": 0.2}, 240, 12, 20, {"capture_per_100_entries": 8.0},
                 {"capture_per_100_entries": 8.0})
    ok["verdict_blocks_no_capture_lift"] = v4["verdict"] == "hold"
    # 블록 = KST 일, 성숙 5건 이상
    rows = [{"matured": True, "pnl_pct": 0.1, "day_kst": "2026-01-01"} for _ in range(5)]
    rows += [{"matured": True, "pnl_pct": 0.1, "day_kst": "2026-01-02"} for _ in range(3)]
    ok["blocks_min5"] = blocks_of(rows) == {"2026-01-01": 5}

    # 2026-11-26 #19217: ① 급등 전 진입 / ② 급등 시점·이후 진입 / ③ 수신확인 집계
    def _row(hit, onset, ent, rv=True):
        return {"capture_hit": hit, "capture_onset_ep": onset, "entry_ts_epoch": ent,
                "matured": True, "pnl_pct": 1.0, "recv_verified": rv}
    t_rows = [_row(True, 1000, 400), _row(True, 400, 400), _row(False, None, 500),
              _row(None, None, 600, rv=False), _row(True, 300, 700)]
    t5 = entry_timing(t_rows)
    ok["timing_pre_onset"] = t5["pre_onset"]["n"] == 1
    ok["timing_at_or_after_onset"] = t5["at_or_after_onset"]["n"] == 2   # onset==entry 도 '시점' 진입
    ok["timing_no_surge"] = t5["no_surge"]["n"] == 1
    ok["timing_unmeasured"] = t5["unmeasured"]["n"] == 1
    ok["timing_buckets_sum"] = sum(t5[k]["n"] for k in TIMING_BUCKETS) == t5["n_entries"] == 5
    ok["timing_receipt"] = t5["receipt"]["verified"] == 4 and t5["receipt"]["unverified"] == 1
    ok["timing_upside_unmeasured"] = (t5["expected_upside"]["measured"] == 0
                                      and t5["expected_upside"]["unmeasured"] == 5
                                      and t5["expected_upside"]["median_pct"] is None)
    ok["timing_horizon_rule_fixed"] = (t5["expected_upside"]["horizon_min"] == HOLD_MIN
                                       and t5["expected_upside"]["horizon_state"] == RULE_FIXED)
    return ok


def selftest():
    ok = checks()
    print(json.dumps({"checks": ok}, ensure_ascii=False, indent=1))
    return 0 if all(ok.values()) else 1


if __name__ == "__main__":
    raise SystemExit(selftest())
