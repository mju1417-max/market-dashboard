#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P79 트랙D 3단계 — 급등 전조 순서·유사 유동성/변동성 비급등 대조군 비교(순수 numpy).

사용: d_precursor.py
산출: out/precursor_<market>.json
"""
from __future__ import annotations

import glob
import json
import os
import sys

import numpy as np
import polars as pl

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

OUT = "<WORKSPACE>/research/.p79_track_d/out"
LAGS = [5, 10, 15, 20, 30, 45, 60]
FEATS = ["ret_5", "ret_15", "ret_30", "ret_60", "volx_5", "volx_15", "tv_z2", "rng_60", "rel30",
         "dist_hi60", "close_pos_5", "log_turnover", "pos240", "rng_15", "range_comp_15_120",
         "voldry_60_240", "ma20_gap"]
THRESH = {"volx_5": 1.5, "volx_15": 1.2, "tv_z2": 2.0, "ret_5": 0.5, "ret_30": 1.0, "rel30": 1.0,
          "rng_60": 1.0, "dist_hi60": -2.0, "close_pos_5": 0.6, "pos240": 0.3}
NC = 10 * 10 * 24


def load(pattern):
    fs = sorted(glob.glob(pattern))
    return pl.concat([pl.read_parquet(f) for f in fs], how="vertical_relaxed")


def arr(d, cols):
    return {c: d[c].to_numpy().astype(np.float64) for c in cols}


def cells(liq, vol, hour, edges_l, edges_v):
    lq = np.searchsorted(edges_l, np.where(np.isfinite(liq), liq, -99))
    vq = np.searchsorted(edges_v, np.where(np.isfinite(vol), vol, -99))
    h = np.where(np.isfinite(hour), hour, 0).astype(np.int64)
    return (lq * 10 + vq) * 24 + np.clip(h, 0, 23)


def cell_mean(code, val, nc=NC):
    ok = np.isfinite(val) & np.isfinite(code)
    c = code[ok].astype(np.int64); v = val[ok]
    s = np.bincount(c, weights=v, minlength=nc)
    n = np.bincount(c, minlength=nc)
    with np.errstate(invalid="ignore", divide="ignore"):
        m = np.where(n > 0, s / n, np.nan)
    return m, n


def strat(ev, ct, feats, edges_l, edges_v, code_ev, code_ct):
    out = {}
    for k in feats:
        ce, ne = cell_mean(code_ev, ev[k])
        cc, ncn = cell_mean(code_ct, ct[k])
        common = (ne > 0) & (ncn > 0) & np.isfinite(ce) & np.isfinite(cc)
        d = float(np.mean(ce[common] - cc[common])) if common.any() else np.nan
        sd = float(np.nanstd(ct[k]))
        out[k] = dict(ev=round(float(np.nanmean(ev[k])), 4), ctrl=round(float(np.nanmean(ct[k])), 4),
                      adj_diff=round(d, 4) if np.isfinite(d) else None,
                      smd=round(d / sd, 3) if sd and np.isfinite(d) else None, cells=int(common.sum()))
    return out


def hit_rates(ev, ct, feats):
    out = {}
    for k, t in THRESH.items():
        if k not in feats:
            continue
        if k == "pos240":
            pe = float(np.nanmean(ev[k] <= t)); pc = float(np.nanmean(ct[k] <= t))
        else:
            pe = float(np.nanmean(ev[k] >= t)); pc = float(np.nanmean(ct[k] >= t))
        out[k] = dict(thr=t, ev_rate=round(pe, 4), ctrl_rate=round(pc, 4),
                      lift=round(pe / pc, 2) if pc > 0 else None, pp=round((pe - pc) * 100, 2))
    return out


def run(market):
    ev = load(f"{OUT}/events_{market}_*.parquet")
    ct = load(f"{OUT}/control_{market}_*.parquet")
    ct_np = arr(ct, FEATS + ["hour"])
    lt = ct_np["log_turnover"]; rv = ct_np["rng_60"]
    edges_l = np.quantile(lt[np.isfinite(lt)], np.linspace(0, 1, 11)[1:-1])
    edges_v = np.quantile(rv[np.isfinite(rv)], np.linspace(0, 1, 11)[1:-1])
    code_ct = cells(lt, rv, ct_np["hour"], edges_l, edges_v)
    res = dict(market=market, n_events={str(t): int((ev["th"] == t).sum()) for t in (2.0, 3.0, 5.0)},
               n_ctrl=int(ct.height), lags=LAGS, feats=FEATS)
    for th in (5.0, 3.0, 2.0):
        e = ev.filter((pl.col("th") == th) & (pl.col("elig") == 1) & (pl.col("pre_bars") >= 30))
        rec = dict(n=int(e.height)); rec["by_lag"] = {}
        hour_e = e["hour"].cast(pl.Int64, strict=False).to_numpy().astype(np.float64)
        for lag in LAGS:
            cols = [f"p{lag}_{k}" for k in FEATS]
            d = arr(e, cols + [f"p{lag}_log_turnover", f"p{lag}_rng_60"])
            ee = {k: d[f"p{lag}_{k}"] for k in FEATS}
            code_ev = cells(ee["log_turnover"], ee["rng_60"], hour_e, edges_l, edges_v)
            rec["by_lag"][str(-lag)] = strat(ee, ct_np, FEATS, edges_l, edges_v, code_ev, code_ct)
        z = arr(e, ["ret_30", "ret_60", "turnover_60", "atr_pct_60"])["ret_30"]
        r30 = z[np.isfinite(z)]
        rec["at_event"] = dict(n=int(e.height), ret_30_mean=round(float(r30.mean()), 3),
                               ret_30_median=round(float(np.median(r30)), 3),
                               share_ret30_ge_p={f"p{p}": round(float(np.percentile(r30, p)), 3) for p in (25, 50, 75, 90)},
                               share_ret30_pos=round(float((r30 > 0).mean()), 4),
                               share_ret30_over_3=round(float((r30 >= 3).mean()), 4))
        if th == 5.0:
            for lag in (15, 5):
                d = arr(e, [f"p{lag}_{k}" for k in FEATS])
                ee = {k: d[f"p{lag}_{k}"] for k in FEATS}
                rec[f"hits_at_-{lag}"] = hit_rates(ee, ct_np, FEATS)
        res[str(th)] = rec
    seq = {}
    for lag in LAGS:
        cols = ["ret_5", "ret_15", "ret_30", "ret_60", "volx_5", "volx_15", "tv_z2", "rng_60",
                "rel30", "close_pos_5"]
        d = arr(ev, [f"p{lag}_{c}" for c in cols])
        d = {c: d[f"p{lag}_{c}"] for c in cols}
        seq[str(-lag)] = {c: round(float(np.nanmean(v)), 4) for c, v in d.items()}
    res["sequence_5pct"] = seq
    res["sequence_5pct_ctrl"] = {c: round(float(np.nanmean(v)), 4) for c, v in ct_np.items() if c != "hour"}
    json.dump(res, open(f"{OUT}/precursor_{market}.json", "w"), ensure_ascii=False, indent=1, default=str)
    print(f"[{market}] precursor done")


if __name__ == "__main__":
    for m in ("KR", "US", "UP90"):
        run(m)
