#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P79 Track A — 단일 인덱스 특징·패턴 판정(Shadow 실시간용).

p78_common.features() 는 배열 전체를 벡터화해 계산한다(스캔용). 5분 tick 이
수천 종목을 60초 안에 평가하려면 **특정 봉 하나**의 특징만 계산해야 하므로
같은 정의를 스칼라로 재구현했다. 정의가 어긋나면 동결 모형 입력이 달라지므로
`equivalent_to_bulk()` 로 실데이터 전수 대조한다(오라클 F1).

어떤 값도 미래 봉을 쓰지 않는다: 모든 창은 끝점 i 를 포함한 과거 [i-k+1, i].
"""
from __future__ import annotations

import numpy as np

PATTERNS = ("P1_QUIET_BOTTOM", "P2_PULLBACK", "P3_REL_STRENGTH", "P4_SQUEEZE_BREAKOUT", "P5_QB_REL")


def _win(a, i, k):
    if i - k + 1 < 0:
        return None
    return a[i - k + 1:i + 1]


def _win_max(a, i, k):
    w = _win(a, i, k)
    return np.nan if w is None else float(np.max(w))


def _win_min(a, i, k):
    w = _win(a, i, k)
    return np.nan if w is None else float(np.min(w))


def _win_mean(a, i, k):
    w = _win(a, i, k)
    if w is None or not np.all(np.isfinite(w)):
        return np.nan          # p78_common._rmean: 창 전체가 유효할 때만
    return float(np.mean(w))


def _win_sum(a, i, k):
    w = _win(a, i, k)
    if w is None or not np.all(np.isfinite(w)):
        return np.nan
    return float(np.sum(w))


def _asof_ret(ts, c, i, span):
    """c[i] / c[ts-span] - 1 (%), 5분 넘게 낡은 기준봉은 NaN — p78_common._asof_ret 동일."""
    target = ts[i] - span
    j = int(np.searchsorted(ts, target, side="right") - 1)
    if j < 0:
        return np.nan
    if ts[i] - ts[j] > span + 300:
        return np.nan
    if not (np.isfinite(c[j]) and c[j] > 0):
        return np.nan
    return float((c[i] / c[j] - 1.0) * 100.0)


def _div(a, b, positive=False):
    if not (np.isfinite(a) and np.isfinite(b)) or b == 0:
        return np.nan
    if positive and b <= 0:
        return np.nan
    return float(a / b)


def _tv2(tv, j):
    if j < 1:
        return np.nan
    w = tv[j - 1:j + 1]
    if not np.all(np.isfinite(w)):
        return np.nan
    return float(w.mean())


def features_at(d, i, mkt30, mkt60):
    """봉 i 하나의 특징 dict. 키는 p78_common.FEATURE_COLS + 패턴 판정 보조값."""
    ts, o, h, l, c, v = d["ts"], d["o"], d["h"], d["l"], d["c"], d["v"]
    days = d["days"]
    f = {}
    for k in (3, 5, 15, 30, 60, 120):
        f[f"ret_{k}"] = _asof_ret(ts, c, i, k * 60)
    hi = {k: _win_max(h, i, k) for k in (5, 15, 60, 120, 240)}
    lo = {k: _win_min(l, i, k) for k in (5, 15, 60, 120, 240)}
    for k in (5, 15, 60, 120, 240):
        f[f"rng_{k}"] = (float((hi[k] / lo[k] - 1.0) * 100.0)
                         if (np.isfinite(hi[k]) and np.isfinite(lo[k]) and lo[k] > 0) else np.nan)
    f["range_comp_15_120"] = _div(f["rng_15"], f["rng_120"], True)
    f["range_comp_60_240"] = _div(f["rng_60"], f["rng_240"], True)
    f["range_comp_5_60"] = _div(f["rng_5"], f["rng_60"], True)
    f["pos240"] = (float((c[i] - lo[240]) / (hi[240] - lo[240]))
                   if (np.isfinite(hi[240]) and np.isfinite(lo[240]) and (hi[240] - lo[240]) > 0) else np.nan)
    f["pos60"] = (float((c[i] - lo[60]) / (hi[60] - lo[60]))
                  if (np.isfinite(hi[60]) and np.isfinite(lo[60]) and (hi[60] - lo[60]) > 0) else np.nan)
    f["close_pos_5"] = (float((c[i] - lo[5]) / (hi[5] - lo[5]))
                        if (np.isfinite(hi[5]) and np.isfinite(lo[5]) and (hi[5] - lo[5]) > 0) else np.nan)
    f["close_pos_15"] = (float((c[i] - lo[15]) / (hi[15] - lo[15]))
                         if (np.isfinite(hi[15]) and np.isfinite(lo[15]) and (hi[15] - lo[15]) > 0) else np.nan)
    f["dist_hi60"] = (float((c[i] / hi[60] - 1.0) * 100.0)
                      if (np.isfinite(hi[60]) and hi[60] > 0) else np.nan)
    f["dist_hi120"] = (float((c[i] / hi[120] - 1.0) * 100.0)
                       if (np.isfinite(hi[120]) and hi[120] > 0) else np.nan)
    f["dist_lo60"] = (float((c[i] / lo[60] - 1.0) * 100.0)
                      if (np.isfinite(lo[60]) and lo[60] > 0) else np.nan)
    vm5, vm15, vm60, vm240 = (_win_mean(v, i, 5), _win_mean(v, i, 15),
                              _win_mean(v, i, 60), _win_mean(v, i, 240))
    f["volx_5"] = _div(vm5, vm60, True)
    f["volx_15"] = _div(vm15, vm60, True)
    f["voldry_60_240"] = _div(vm60, vm240, True)
    f["atr_pct_60"] = f["rng_60"]
    tv = c * v
    f["turnover_60"] = _win_sum(tv, i, 60)
    f["turnover_15"] = _win_sum(tv, i, 15)
    f["log_turnover"] = (float(np.log10(max(f["turnover_60"], 1.0)))
                         if np.isfinite(f["turnover_60"]) else np.nan)
    ma20 = _win_mean(c, i, 20)
    f["ma20_gap"] = (float((c[i] / ma20 - 1.0) * 100.0)
                     if (np.isfinite(ma20) and ma20 > 0) else np.nan)
    # bull5/green5: up[0]=0 규약 유지(창은 c[i-5..i] → 비교 5개)
    w = c[i - 5:i + 1] if i >= 5 else None
    f["bull5"] = float((np.diff(w) > 0).sum() / 5.0) if w is not None else np.nan
    f["green5"] = (float((c[i - 4:i + 1] > o[i - 4:i + 1]).sum() / 5.0) if i >= 4 else np.nan)
    f["hi60_prev"] = float(np.max(h[i - 60:i])) if i - 60 >= 0 else np.nan
    f["hi60_val"] = hi[60]
    f["lo60_val"] = lo[60]
    f["lo60_prev10"] = float(np.min(l[i - 69:i - 9])) if i - 69 >= 0 else np.nan
    f["hi240_val"] = hi[240]
    f["vm60"] = vm60
    f["vm2"] = _win_mean(v, i, 2)
    tv2_now = _tv2(tv, i)
    ref = [_tv2(tv, j) for j in range(i - 12, i - 1)]      # mu[i-2] = mean(tv2[i-12..i-2])
    f["tv_z2"] = np.nan
    if np.isfinite(tv2_now) and all(np.isfinite(x) for x in ref):
        mu = float(np.mean(ref))
        sd = float(np.sqrt(max(float((np.array(ref) ** 2).mean()) - mu ** 2, 0.0)))
        if sd > 0:
            f["tv_z2"] = float((tv2_now - mu) / sd)
    vs60 = _win_sum(v, i, 60)
    vwap60 = _div(f["turnover_60"], vs60, True)
    f["vwap_gap_60"] = (float((c[i] / vwap60 - 1.0) * 100.0)
                        if (np.isfinite(vwap60) and vwap60 > 0) else np.nan)
    f["slope_60"] = np.nan
    if i >= 59:
        ww = c[i - 59:i + 1].astype(np.float64)
        x = np.arange(60, dtype=np.float64)
        xc = x - x.mean()
        num = float((ww * xc).sum() / (xc ** 2).sum())
        mn = float(ww.mean())
        if mn > 0:
            f["slope_60"] = float(num / max(mn, 1e-12) * 100.0)
    s = i
    while s > 0 and days[s - 1] == days[i]:
        s -= 1
    hh = float(np.max(h[s:i + 1])); ll = float(np.min(l[s:i + 1]))
    f["ipos"] = float((c[i] - ll) / (hh - ll)) if (hh - ll) > 0 else np.nan
    f["day_open_gap"] = float((c[i] / o[s] - 1.0) * 100.0) if o[s] > 0 else np.nan
    f["rel30"] = (f["ret_30"] - mkt30
                  if (np.isfinite(f["ret_30"]) and np.isfinite(mkt30)) else np.nan)
    f["mkt_med30"] = mkt30
    f["mkt_med60"] = mkt60
    f["bars_hist"] = float(i)
    f["day_start_idx"] = s
    f["n_since_day_start"] = i - s + 1
    return f


def pattern_flags_at(f, c_i, turnover_floor):
    """p78_common.pattern_masks(단일 봉)와 동일 정의. NaN 비교는 numpy와 같이 False."""
    def le(a, b):
        return bool(np.isfinite(a) and a <= b)

    def ge(a, b):
        return bool(np.isfinite(a) and a >= b)

    ok = bool(np.isfinite(f["turnover_60"]) and f["turnover_60"] >= turnover_floor)
    if not ok:
        return {p: False for p in PATTERNS}
    p1 = (le(f["range_comp_15_120"], 0.35) and le(f["voldry_60_240"], 0.70)
          and le(f["pos240"], 0.40) and bool(np.isfinite(f["lo60_val"]) and c_i >= f["lo60_val"] * 1.002)
          and ge(f["ret_5"], 0.10) and ge(f["close_pos_5"], 0.60) and ge(f["volx_5"], 1.20))
    p2 = (ge(f["ret_120"], 1.5) and ge(f["dist_hi60"], -3.0) and le(f["dist_hi60"], -0.6)
          and le(f["volx_15"], 0.85) and ge(f["ma20_gap"], -0.3) and ge(f["ret_3"], 0.05)
          and ge(f["close_pos_5"], 0.55))
    p3 = (ge(f["rel30"], 1.0) and le(f["mkt_med30"], 0.0) and ge(f["ret_30"], 0.3)
          and ge(f["volx_15"], 1.20) and le(f["ret_60"], 8.0))
    p4 = (le(f["range_comp_60_240"], 0.45) and le(f["rng_240"], 6.0)
          and bool(np.isfinite(f["hi60_prev"]) and c_i >= f["hi60_prev"] * 0.9995)
          and ge(f["volx_5"], 1.80))
    return {"P1_QUIET_BOTTOM": bool(p1), "P2_PULLBACK": bool(p2), "P3_REL_STRENGTH": bool(p3),
            "P4_SQUEEZE_BREAKOUT": bool(p4), "P5_QB_REL": bool(p1) and ge(f["rel30"], 0.0)}
