#!/usr/bin/env python3
"""7차 미국 독립 연구 — Stage A: 종목별 신호·사건 추출 (읽기 전용).

- us_1m.db 는 mode=ro 로만 연다.
- 세션은 ET(UTC-5, 2026-11-xx 는 전부 EST) 기준: pre 04:00-09:30, reg 09:30-16:00, aft 16:00-20:00.
- 사건 A(6차 호환): close / close(240~360분 전) - 1 >= +5%, 30분 쿨다운, 갭봉(>10분) 별도.
- 사건 B(전방정의): F_bar 안에 60분 내 +5% 도달하는 첫 봉(연속 60분 확보 시).
- 결과는 research/.v7us/cache.pkl 로 저장.
"""
import json
import pickle
import sqlite3
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path

import numpy as np

WS = Path("<WORKSPACE>")
OUT = Path(__file__).resolve().parent
DB = WS / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db"
FLOORS = {"ACCEL": 1e5, "S3": 1e5, "GEN16": 1e6, "VOL3X": 1e5}
COOLDOWN = 1800
LEAD_LO, LEAD_HI = 15 * 60, 60 * 60
ET = 5 * 3600          # EST offset
SESSIONS = (("pre", 4 * 3600, 9 * 3600 + 1800),
            ("reg", 9 * 3600 + 1800, 16 * 3600),
            ("aft", 16 * 3600, 20 * 3600))


def sess_of(ts):
    s = (ts - ET) % 86400
    for name, a, b in SESSIONS:
        if a <= s < b:
            return name
    return None


def load_symbols():
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True)
    con.execute("PRAGMA query_only=1")
    cur = con.execute("SELECT symbol, ts_utc, open, high, low, close, volume FROM candles_1m ORDER BY 1, 2")
    sym, buf = None, []
    for row in cur:
        s = row[0]
        if s != sym:
            if sym is not None and buf:
                yield sym, buf
            sym, buf = s, []
        buf.append(row[1:])
    if sym is not None and buf:
        yield sym, buf
    con.close()


def pack(rows):
    n = len(rows)
    ts = np.fromiter((int(r[0]) for r in rows), dtype=np.int64, count=n)
    arr = np.array([[float(x) for x in r[1:]] for r in rows], dtype=np.float64)
    return ts, arr[:, 0], arr[:, 1], arr[:, 2], arr[:, 3], arr[:, 4]


def rule_idx(rule, ts, o, h, l, c, v, tp):
    n = len(ts)
    if rule == "GEN16":
        if n < 121:
            return np.array([], dtype=np.int64)
        i = np.arange(120, n)
        dense = (ts[i] - ts[i - 119]) == 7140
        pvc = np.concatenate([[0.0], np.cumsum(tp)])
        rng = (h - l) / np.maximum(c, 1e-9) * 100.0
        pr = np.concatenate([[0.0], np.cumsum(rng)])
        atr = (pr[i + 1] - pr[i + 1 - 60]) / 60.0
        to_now = pvc[i + 1] - pvc[i + 1 - 60]
        to_prev = pvc[i + 1 - 60] - pvc[i + 1 - 120]
        return i[dense & (atr >= 0.60) & (to_now >= 1e6) & (to_prev > 0) & (to_now >= to_prev)]
    if n < 62:
        return np.array([], dtype=np.int64)
    i = np.arange(60, n)
    dense = (ts[i] - ts[i - 60]) == 3600
    pv = np.concatenate([[0.0], np.cumsum(v)])
    vol60 = (pv[i] - pv[i - 60]) / 60.0
    ok = dense & (vol60 > 0) & (c[i] > 0) & (c[i - 60] > 0)
    if rule in ("S1", "VOL3X"):
        vol5 = (pv[i + 1] - pv[i - 4]) / 5.0
        ok &= vol5 >= 3.0 * vol60
        if rule == "S1":
            ok &= (c[i] / c[i - 5] - 1.0) >= 0.005
            greens = np.zeros(len(i))
            for k in range(5):
                greens += (c[i - k] > o[i - k])
            ok &= greens >= 3
    elif rule == "ACCEL":
        ret5 = c[i] / c[i - 5] - 1.0
        prior15 = c[i - 5] / c[i - 20] - 1.0
        ok &= (ret5 >= 0.02) & (ret5 >= 2.0 * prior15)
    elif rule == "S3":
        ok &= (c[i] / c[i - 60] - 1.0) >= 0.03
        ok &= (c[i - 2] / c[i - 12] - 1.0) <= -0.005
        ok &= (c[i] / c[i - 2] - 1.0) >= 0.006
        ok &= ((v[i - 1] + v[i]) / 2.0) >= 2.5 * vol60
    return i[ok]


def to_signals(a, idx, floor):
    if len(idx) == 0:
        return []
    ts, c, tp = a[0], a[4], a[5]
    pv = np.concatenate([[0.0], np.cumsum(tp)])
    turn = pv[idx] - pv[np.maximum(idx - 60, 0)]
    out, last = [], None
    for k, i in enumerate(idx):
        t = int(ts[i])
        if last is not None and t - last < COOLDOWN:
            continue
        if sess_of(t) is None or turn[k] < floor or c[i] < 1.0:
            continue
        out.append((t, sess_of(t), (t - ET) // 86400))
        last = t
    return out


def events_a(ts, c, floor):
    """6차 호환 사건: 4~6시간 전 종가 대비 +5%."""
    n = len(ts)
    out, gaps = [], 0
    if n < 7:
        return out, gaps
    idx_of = {int(t): k for k, t in enumerate(ts)}
    last_ev = None
    for i in range(1, n):
        if ts[i] - ts[i - 1] > 600:
            prev = c[i - 1]
            if prev > 0 and c[i] / prev - 1.0 >= 0.05 and c[i] >= floor:
                gaps += 1
            continue
        if c[i] <= 0 or c[i] < floor:
            continue
        ref = None
        for back in (360, 300, 240):
            j = idx_of.get(int(ts[i]) - back)
            if j is not None and c[j] > 0:
                ref = c[j]
                break
        if ref is None or c[i] / ref - 1.0 < 0.05:
            continue
        if last_ev is not None and ts[i] - last_ev < COOLDOWN:
            continue
        last_ev = int(ts[i])
        d60 = i >= 60 and (ts[i] - ts[i - 60]) == 3600
        d15 = i >= 15 and (ts[i] - ts[i - 15]) == 900
        out.append((int(ts[i]), sess_of(int(ts[i])), (int(ts[i]) - ET) // 86400, bool(d60), bool(d15)))
    return out, gaps


def events_b(ts, c, floor):
    """전방정의: 이후 60분 내 +5% 도달이 시작되는 첫 봉."""
    n = len(ts)
    if n < 62:
        return []
    # forward max close over next 60 bars (bar i+1 .. i+60)
    fmax = np.empty(n)
    fmax[:] = np.nan
    # sliding window max via reverse scan with deque
    from collections import deque
    dq = deque()
    fm = np.full(n, np.nan)
    for i in range(n - 1, -1, -1):
        while dq and dq[0] > i + 60:
            dq.popleft()
        while dq and c[dq[-1]] <= c[i]:
            dq.pop()
        dq.append(i)
        if i + 60 < n:
            fm[i] = c[dq[0]] if dq[0] > i else np.nan
    dens = np.zeros(n, dtype=bool)
    dens[: n - 60] = (ts[60:] - ts[: n - 60]) == 3600
    cand = np.where(dens & np.isfinite(fm) & (c >= floor) & (c > 0) & (fm / np.maximum(c, 1e-9) - 1.0 >= 0.05))[0]
    out, last = [], None
    for i in cand:
        t = int(ts[i])
        if last is not None and t - last < COOLDOWN:
            continue
        last = t
        out.append((t, sess_of(t), (t - ET) // 86400))
    return out


def main():
    t0 = time.monotonic()
    cache, nsym = {}, 0
    day_stats = {}
    session_bars = {"pre": 0, "reg": 0, "aft": 0, "out": 0}
    for sym, rows in load_symbols():
        nsym += 1
        ts, o, h, l, c, v = pack(rows)
        if len(ts) < 5:
            continue
        a = (ts, o, h, l, c, c * v)
        sig = {r: to_signals(a, rule_idx(r, ts, o, h, l, c, v, c * v), FLOORS[r])
               for r in ("ACCEL", "S3", "GEN16", "VOL3X")}
        evA, ngap = events_a(ts, c, 1.0)
        evB = events_b(ts, c, 1.0)
        # day aggregates
        ets = ts - ET
        days = ets // 86400
        for d in np.unique(days):
            m = days == d
            cc = c[m]
            cc = cc[cc > 0]
            if len(cc) < 2:
                continue
            ret = cc[-1] / cc[0] - 1.0
            hi = float(np.max(h[m]))
            lo = float(np.min(l[m]))
            day_stats.setdefault(int(d), []).append((sym, len(cc), float(ret), (hi - lo) / cc[0] * 100.0))
        # session bar coverage
        ss = np.array([sess_of(int(t)) or "out" for t in ts[::7]])
        for k in session_bars:
            session_bars[k] += int((ss == k).sum()) * 7
        spans, s0 = [], int(ts[0])
        for k in range(1, len(ts)):
            if ts[k] - ts[k - 1] > 600:
                spans.append((s0, int(ts[k - 1])))
                s0 = int(ts[k])
        spans.append((s0, int(ts[-1])))
        cache[sym] = dict(sig=sig, evA=evA, evB=evB, spans=spans, ngap=ngap,
                          first=int(ts[0]), last=int(ts[-1]), nb=len(ts),
                          premin=float(np.min(c)), med=float(np.median(c)))
        if nsym % 400 == 0:
            print("  loaded %d symbols %.1fs" % (nsym, time.monotonic() - t0), flush=True)
    with open(OUT / "cache.pkl", "wb") as f:
        pickle.dump(dict(symbols=cache, day_stats=day_stats, session_bars=session_bars,
                         nsym=nsym, built_at=datetime.now(timezone.utc).isoformat()), f, protocol=4)
    print("symbols=%d %.1fs cache=%.1fMB" % (nsym, time.monotonic() - t0,
                                             (OUT / "cache.pkl").stat().st_size / 1e6), flush=True)
    print("session bars:", session_bars, flush=True)
    for d in sorted(day_stats):
        v = day_stats[d]
        rets = np.array([x[2] for x in v])
        print(datetime.utcfromtimestamp(d * 86400 + ET + 4 * 3600).date(), "symbols", len(v),
              "med_ret %.3f%%" % (np.median(rets) * 100), "up%% %.1f" % (100 * (rets > 0).mean()),
              "atr_med %.2f%%" % np.median([x[3] for x in v]), flush=True)


if __name__ == "__main__":
    main()
