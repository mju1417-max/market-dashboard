#!/usr/bin/env python3
"""P77 트랙B 공통 — 1분봉 DB 읽기 전용 로더 + 시점고정 특징/라벨 산출.

경계: 모든 접속은 mode=ro + PRAGMA query_only=ON. 쓰기 없음.
"""
import sqlite3
import numpy as np
from datetime import datetime, timezone, timedelta

ROOT = "<WORKSPACE>"
# P78 재현용: P77 실행 이전 시점으로 데이터 고정(구/신버전 동일 데이터 A/B)
CUTOFF = 1795433400
KST = timezone(timedelta(hours=9))
ET = timezone(timedelta(hours=-5))  # 2026-11 미국 동부 표준시(EST)

MARKETS = {
    "UP": dict(db=f"{ROOT}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db",
               key="market", ts="text", offset=9 * 3600, price_floor=10.0, turnover_floor=1.0e8,
               cost=0.0020, cost_note="업비트 왕복 0.05%×2 + 슬리피지 0.10%"),
    "KR": dict(db=f"{ROOT}/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db",
               key="symbol", ts="int", offset=9 * 3600, price_floor=1000.0, turnover_floor=5.0e7,
               cost=0.0041, cost_note="한국 왕복 수수료 0.03% + 거래세 0.23% + 슬리피지 0.15%"),
    "US": dict(db=f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db",
               key="symbol", ts="int", offset=-5 * 3600, price_floor=1.0, turnover_floor=1.0e5,
               cost=0.0020, cost_note="미국 왕복 수수료 0.02% + 슬리피지 0.18%"),
}

SESSIONS = {
    "KR": {"full": (540, 930)},          # 09:00-15:30 KST
    "UP": {"full": (0, 1440)},
    "US": {"regular": (570, 960),        # 09:30-16:00 ET
           "pre": (240, 570),            # 04:00-09:30
           "extended": (240, 960)},      # 04:00-16:00
}

MIN_HIST = 240       # 시점고정 특징 최소 이력(분)
HIT_GRID = [1, 2, 3, 5, 8, 10, 15, 20, 30, 45, 60, 90, 120]
HORIZONS = [30, 60, 120]
TARGETS = [1.0, 2.0, 3.0, 5.0]


def ro(db):
    c = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    c.execute("PRAGMA query_only=ON")
    return c


def parse_ts(v, kind):
    if kind == "int":
        return int(v)
    return int(datetime.strptime(str(v)[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp())


def load_symbol(conn, key, sym, kind):
    rows = conn.execute(
        f"SELECT ts_utc, open, high, low, close, volume FROM candles_1m WHERE {key}=? ORDER BY ts_utc",
        (sym,)).fetchall()
    if len(rows) < 2:
        return None
    ts = np.array([parse_ts(r[0], kind) for r in rows], dtype=np.int64)
    o = np.array([r[1] for r in rows], dtype=np.float64)
    h = np.array([r[2] for r in rows], dtype=np.float64)
    l = np.array([r[3] for r in rows], dtype=np.float64)
    c = np.array([r[4] for r in rows], dtype=np.float64)
    v = np.array([r[5] for r in rows], dtype=np.float64)
    ok = (c > 0) & np.isfinite(c) & (h > 0) & (l > 0) & (ts <= CUTOFF)
    if ok.sum() < 2:
        return None
    return ts[ok], o[ok], h[ok], l[ok], c[ok], v[ok]


def minute_of_day(ts, market):
    return ((ts + MARKETS[market]["offset"]) // 60 % 1440).astype(np.int32)


def day_index(ts, market):
    return ((ts + MARKETS[market]["offset"]) // 86400).astype(np.int32)


def session_mask(ts, market, mode):
    a, b = SESSIONS[market][mode]
    mins = minute_of_day(ts, market)
    return (mins >= a) & (mins < b), mins


def day_str(dayidx, market):
    off = MARKETS[market]["offset"]
    return datetime.fromtimestamp(int(dayidx) * 86400 - off, timezone.utc).strftime("%Y-%m-%d")


def blocks_of(ts, days, maxgap=3600):
    if len(ts) < 2:
        return []
    brk = np.where((np.diff(ts) > maxgap) | (days[1:] != days[:-1]))[0]
    starts = np.r_[0, brk + 1]
    ends = np.r_[brk, len(ts) - 1]
    return list(zip(starts.tolist(), ends.tolist()))


def rmean(a, k, m):
    out = np.full(m, np.nan)
    if m >= k:
        cs = np.cumsum(np.insert(a.astype(np.float64), 0, 0.0))
        out[k - 1:] = (cs[k:] - cs[:-k]) / k
    return out


def rstd(a, k, m):
    out = np.full(m, np.nan)
    if m >= k:
        cs = np.cumsum(np.insert(a.astype(np.float64), 0, 0.0))
        cs2 = np.cumsum(np.insert(a.astype(np.float64) ** 2, 0, 0.0))
        mu = (cs[k:] - cs[:-k]) / k
        var = (cs2[k:] - cs2[:-k]) / k - mu ** 2
        out[k - 1:] = np.sqrt(np.maximum(var, 0))
    return out


def rsum(a, k, m):
    out = np.full(m, np.nan)
    if m >= k:
        cs = np.cumsum(np.insert(a.astype(np.float64), 0, 0.0))
        out[k - 1:] = cs[k:] - cs[:-k]
    return out


def rmax(a, k, m):
    out = np.full(m, np.nan)
    if m >= k:
        out[k - 1:] = np.lib.stride_tricks.sliding_window_view(a, k).max(axis=1)
    return out


def rmin(a, k, m):
    out = np.full(m, np.nan)
    if m >= k:
        out[k - 1:] = np.lib.stride_tricks.sliding_window_view(a, k).min(axis=1)
    return out


def shift1(a):
    out = np.full_like(a, np.nan)
    out[1:] = a[:-1]
    return out


def fwd_max_shift(h, k, m):
    """fwd[i] = max(h[i+1 .. i+k]) 벡터화."""
    rm = rmax(h, k, m)          # rm[i] = max(h[i-k+1..i])
    out = np.full(m, np.nan)
    out[:-1] = rm[1:]           # out[i] = rm[i+1] = max(h[i-k+2 .. i+1])
    # 위 식은 k-1 창이므로 k 창으로 다시 계산
    out = np.full(m, np.nan)
    if m > k:
        w = np.lib.stride_tricks.sliding_window_view(h, k + 1)   # 창 [i .. i+k]
        out[:m - k] = w[:, 1:].max(axis=1)                       # [i+1 .. i+k]
    return out


def fwd_min_shift(l, k, m):
    out = np.full(m, np.nan)
    if m > k:
        w = np.lib.stride_tricks.sliding_window_view(l, k + 1)
        out[:m - k] = w[:, 1:].min(axis=1)
    return out


def block_features(o, h, l, c, v):
    m = len(c)
    f = {}
    for k in (3, 5, 15, 30, 60, 120):
        a = np.full(m, np.nan)
        if m > k:
            a[k:] = (c[k:] / c[:-k] - 1.0) * 100.0
        f[f"ret_{k}"] = a
    hi = {k: rmax(h, k, m) for k in (5, 15, 60, 120, 240)}
    lo = {k: rmin(l, k, m) for k in (5, 15, 60, 120, 240)}
    for k in (5, 15, 60, 120, 240):
        with np.errstate(divide="ignore", invalid="ignore"):
            f[f"rng_{k}"] = np.where(lo[k] > 0, (hi[k] / lo[k] - 1.0) * 100.0, np.nan)
    with np.errstate(divide="ignore", invalid="ignore"):
        f["range_comp_15_120"] = np.where(f["rng_120"] > 0, f["rng_15"] / f["rng_120"], np.nan)
        f["range_comp_60_240"] = np.where(f["rng_240"] > 0, f["rng_60"] / f["rng_240"], np.nan)
        f["pos240"] = np.where((hi[240] - lo[240]) > 0, (c - lo[240]) / (hi[240] - lo[240]), np.nan)
        f["pos60"] = np.where((hi[60] - lo[60]) > 0, (c - lo[60]) / (hi[60] - lo[60]), np.nan)
        rng5 = hi[5] - lo[5]
        f["close_pos_5"] = np.where(rng5 > 0, (c - lo[5]) / rng5, np.nan)
        rng15 = hi[15] - lo[15]
        f["close_pos_15"] = np.where(rng15 > 0, (c - lo[15]) / rng15, np.nan)
        f["dist_hi60"] = (c / hi[60] - 1.0) * 100.0
        f["dist_hi120"] = (c / hi[120] - 1.0) * 100.0
        f["dist_lo60"] = (c / lo[60] - 1.0) * 100.0
    vm5 = rmean(v, 5, m); vm15 = rmean(v, 15, m); vm60 = rmean(v, 60, m); vm240 = rmean(v, 240, m)
    with np.errstate(divide="ignore", invalid="ignore"):
        f["volx_5"] = np.where(vm60 > 0, vm5 / vm60, np.nan)
        f["volx_15"] = np.where(vm60 > 0, vm15 / vm60, np.nan)
        f["voldry_60_240"] = np.where(vm240 > 0, vm60 / vm240, np.nan)
    f["atr_pct_60"] = f["rng_60"]
    f["turnover_60"] = rsum(c * v, 60, m)
    ma20 = rmean(c, 20, m)
    with np.errstate(divide="ignore", invalid="ignore"):
        f["ma20_gap"] = (c / ma20 - 1.0) * 100.0
    d = np.zeros(m); d[1:] = (np.diff(c) > 0).astype(float)
    f["bull5"] = rmean(d, 5, m)
    g = (c > o).astype(float)
    f["green5"] = rmean(g, 5, m)
    f["hi60_prev"] = shift1(hi[60])
    f["lo60_val"] = lo[60]
    f["hi240_val"] = hi[240]
    f["vm60"] = vm60
    f["vm2"] = rmean(v, 2, m)
    return f


def forward_labels(h, l, c, i, end):
    """i 시점 이후 라벨. c[i] 기준, 최초 도달 시간은 HIT_GRID(분)."""
    last = end
    px = c[i]
    out = {}
    fmax = {}
    for H in (30, 60, 120):
        j = min(last, i + H)
        if j <= i:
            out[f"fmax_{H}"] = np.nan; out[f"fmin_{H}"] = np.nan; out[f"fret_{H}"] = np.nan
            fmax[H] = None
            continue
        fmax[H] = np.max(h[i + 1:j + 1])
        out[f"fmax_{H}"] = (fmax[H] / px - 1.0) * 100.0
        out[f"fmin_{H}"] = (np.min(l[i + 1:j + 1]) / px - 1.0) * 100.0
        out[f"fret_{H}"] = (c[j] / px - 1.0) * 100.0
    # 최초 도달 시간(분) — 사후 최대고가 경로의 누적 최대
    if fmax[120] is not None:
        cm = np.maximum.accumulate(h[i + 1:min(last, i + 120) + 1])
        for th in TARGETS:
            tgt = px * (1.0 + th / 100.0)
            hit = np.where(cm >= tgt)[0]
            out[f"t{int(th)}"] = float(hit[0] + 1) if len(hit) else np.nan
    else:
        for th in TARGETS:
            out[f"t{int(th)}"] = np.nan
    return out


def exit_rules(o, h, l, c, i, end, entry, atr_pct):
    """진입 후 청산규칙별 순수익(%, 비용 전). SL을 TP보다 먼저 검사(보수적)."""
    res = {}
    res["x1_h30"] = (c[min(end, i + 30)] / entry - 1.0) * 100.0 if i + 30 <= end else np.nan
    res["x1_h60"] = (c[min(end, i + 60)] / entry - 1.0) * 100.0 if i + 60 <= end else np.nan
    res["x1_h120"] = (c[min(end, i + 120)] / entry - 1.0) * 100.0 if i + 120 <= end else np.nan

    def tpsl(tp, sl, H):
        lastbar = min(end, i + H)
        if lastbar <= i:
            return np.nan, np.nan
        lo_sl = entry * (1.0 - sl / 100.0); hi_tp = entry * (1.0 + tp / 100.0)
        for j in range(i + 1, lastbar + 1):
            if l[j] <= lo_sl:
                return -sl, float(j - i)
            if h[j] >= hi_tp:
                return tp, float(j - i)
        return (c[lastbar] / entry - 1.0) * 100.0, float(lastbar - i)

    r, t = tpsl(2.0, 1.5, 120)
    res["x2_tp2_sl1.5_h120"] = r; res["x2_hold_min"] = t
    r2, _ = tpsl(3.0, 2.0, 120)
    res["x2b_tp3_sl2_h120"] = r2
    if np.isfinite(atr_pct) and atr_pct > 0:
        tp = float(np.clip(2.5 * atr_pct, 0.8, 8.0))
        sl = float(np.clip(1.2 * atr_pct, 0.5, 4.0))
        r3, t3 = tpsl(tp, sl, 60)
        res["x3_vol_tp_sl_h60"] = r3; res["x3_hold_min"] = t3
        res["x3_tp"] = tp; res["x3_sl"] = sl
    else:
        res["x3_vol_tp_sl_h60"] = np.nan; res["x3_hold_min"] = np.nan
        res["x3_tp"] = np.nan; res["x3_sl"] = np.nan
    return res


PATTERNS = ["P1_QUIET_BOTTOM", "P2_PULLBACK", "P3_REL_STRENGTH", "P4_SQUEEZE_BREAKOUT",
            "P5_QB_REL"]
BASELINES = ["B_GEN3", "B_ZVOL", "B_GEN16", "B_S3"]


def pattern_masks(f, c, floor_to):
    with np.errstate(invalid="ignore"):
        ok_liq = (f["turnover_60"] >= floor_to) & np.isfinite(f["turnover_60"])
        p1 = (ok_liq & (f["range_comp_15_120"] <= 0.35) & (f["voldry_60_240"] <= 0.70)
              & (f["pos240"] <= 0.40) & (c >= f["lo60_val"] * 1.002)
              & (f["ret_5"] >= 0.10) & (f["close_pos_5"] >= 0.60)
              & (f["volx_5"] >= 1.20))
        p2 = (ok_liq & (f["ret_120"] >= 1.5) & (f["dist_hi60"] >= -3.0) & (f["dist_hi60"] <= -0.6)
              & (f["volx_15"] <= 0.85) & (f["ma20_gap"] >= -0.3)
              & (f["ret_3"] >= 0.05) & (f["close_pos_5"] >= 0.55))
        p3 = (ok_liq & (f["rel30"] >= 1.0) & (f["mkt_med30"] <= 0.0) & (f["ret_30"] >= 0.3)
              & (f["volx_15"] >= 1.20) & (f["ret_60"] <= 8.0))
        p4 = (ok_liq & (f["range_comp_60_240"] <= 0.45) & (f["rng_240"] <= 6.0)
              & (c >= f["hi60_prev"] * 0.9995) & (f["volx_5"] >= 1.80))
        p5 = p1 & (f["rel30"] >= 0.0)
    return dict(P1_QUIET_BOTTOM=p1, P2_PULLBACK=p2, P3_REL_STRENGTH=p3,
                P4_SQUEEZE_BREAKOUT=p4, P5_QB_REL=p5)


FEATURE_COLS = ["ret_5", "ret_15", "ret_30", "ret_60", "ret_120", "rng_15", "rng_60", "rng_240",
                "range_comp_15_120", "range_comp_60_240", "pos240", "pos60", "close_pos_5",
                "dist_hi60", "dist_hi120", "volx_5", "volx_15", "voldry_60_240", "atr_pct_60",
                "ma20_gap", "bull5", "green5", "rel30", "mkt_med30"]
