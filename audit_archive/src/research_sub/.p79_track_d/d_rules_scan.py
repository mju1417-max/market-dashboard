#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P79 트랙D 4단계(전수) — 전조 규칙 알림·정확 재현율(사건 60분 전 포착) 스캔.

사용: d_rules_scan.py KR|US|UP90
산출: out/rules_scan_<market>.json
"""
from __future__ import annotations

import glob
import json
import os
import sys
import time

import numpy as np
import polars as pl

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import d_common as C
import d_lib as L
import d_stream as S

OUT = "<WORKSPACE>/research/.p79_track_d/out"
COOLDOWN = 1800
FEATS = ["ret_5", "ret_15", "ret_30", "ret_60", "rng_15", "rng_60", "range_comp_15_120", "pos240",
         "close_pos_5", "dist_hi60", "volx_5", "volx_15", "voldry_60_240", "tv_z2", "ma20_gap",
         "rel30", "mkt_med30", "slope_60", "ipos", "day_open_gap", "log_turnover", "atr_pct_60"]


def scores(f, cfg):
    c = {k: f[k] for k in FEATS}
    rel, r30, r60, r5 = c["rel30"], c["ret_30"], c["ret_60"], c["ret_5"]
    rng15, rng60 = c["rng_15"], c["rng_60"]
    pos, dhi = c["pos240"], c["dist_hi60"]
    v5 = c["volx_5"]
    out = {}
    m = np.isfinite(rel) & np.isfinite(r30) & np.isfinite(rng15)
    out["R1_REL30"] = (np.where(np.isfinite(rel), rel, -99), m & (r30 >= 0.5) & (rng15 >= 0.8))
    out["R2_VOLMOM"] = (np.where(np.isfinite(rel) & np.isfinite(r30), rel + r30, -99), m & (rng15 >= 1.0))
    out["R3_DIPIGNITE"] = (np.where(np.isfinite(r5) & np.isfinite(v5), r5 + np.clip(v5, 0, 4) / 3, -99),
                           np.isfinite(pos) & (pos <= 0.35) & np.isfinite(dhi) & (dhi <= -1.5)
                           & np.isfinite(rng60) & (rng60 >= 1.0))
    out["R4_PULLMOM"] = (np.where(np.isfinite(r30), r30, -99),
                         np.isfinite(dhi) & (dhi >= -6) & (dhi <= -1) & np.isfinite(r60) & (r60 >= 0)
                         & np.isfinite(rng15) & (rng15 >= 1.0))
    mo = cfg["model"]
    X = np.column_stack([c[k] for k in FEATS]).astype(np.float64)
    med = np.array(mo["med"]); mean = np.array(mo["mean"]); sd = np.array(mo["scale"])
    Xi = np.where(np.isfinite(X), X, med)
    Z = (Xi - mean) / sd
    lin = Z @ np.array(mo["coef"]) + mo["intercept"]
    out["R5_MODEL"] = (lin, np.ones(lin.size, bool))
    return out


def cooldown_ts(ts, idx):
    keep = []
    last = -10 ** 18
    for i in idx:
        t = int(ts[i])
        if t - last < COOLDOWN:
            continue
        last = t
        keep.append(t)
    return np.array(keep, dtype=np.int64)


def symbol_rules(market, s, d, f, cfg, evd, acc, n_days):
    ts = d["ts"]
    sc = scores(f, cfg)
    evts = evd.get(s)
    for name, (score, pre) in sc.items():
        for lv, thr in cfg["rules"][name]["thr_levels"].items():
            key = f"{name}:{lv}"
            idx = np.flatnonzero(pre & np.isfinite(score) & (score >= thr))
            a = acc[key]
            if idx.size == 0:
                continue
            al = cooldown_ts(ts, idx)
            a["alerts"] += int(al.size)
            if evts is None or evts.size == 0:
                continue
            j = np.searchsorted(al, evts, side="right") - 1
            okj = j >= 0
            lead = np.where(okj, evts - al[np.clip(j, 0, max(al.size - 1, 0))], 10 ** 18)
            hit = okj & (lead >= 0) & (lead <= 3600)
            a["captured"] += int(hit.sum())
            a["leads"].extend((lead[hit] / 60.0).tolist())


def run(market):
    t0 = time.time()
    cfg = json.load(open(f"{OUT}/rules_{market}.json"))
    cap = pl.read_parquet(f"{OUT}/cap_{market}.parquet")
    e5 = cap.filter((pl.col("th") == 5.0) & (pl.col("elig") == 1))
    evd = {}
    for key, g in e5.group_by("symbol"):
        evd[key[0]] = np.sort(g["ts"].to_numpy().astype(np.int64))
    names = [f"{n}:{lv}" for n in cfg["rules"].keys() for lv in cfg["rules"][n]["thr_levels"].keys()]
    acc = {n: dict(alerts=0, captured=0, leads=[], days=set()) for n in names}
    mm = "UP" if market == "UP90" else market
    mkt_cfg = C.MARKETS[mm]
    if market == "UP90":
        grid = L.grid_market_index()
        mkt = L.GridLookup(grid)
        for fn, store in C.iter_archive_batches():
            for s, d in store.items():
                f = C.features(d)
                m30, m60 = mkt.at(d["ts"])
                f["mkt_med30"] = m30; f["mkt_med60"] = m60
                f["rel30"] = f["ret_30"] - m30
                symbol_rules(market, s, d, f, cfg, evd, acc, 90)
            print(f"  {fn} {time.time()-t0:.0f}s", flush=True)
    else:
        mode = "regular" if market == "US" else "full"
        grid = S.grid_index(market, mode, C.CUTOFF_TS)
        mkt = L.GridLookup(grid)
        print(f"  index {time.time()-t0:.0f}s", flush=True)
        for n, (s, d) in enumerate(S.iter_symbols(market, mode, C.CUTOFF_TS)):
            f = C.features(d)
            m30, m60 = mkt.at(d["ts"])
            f["mkt_med30"] = m30; f["mkt_med60"] = m60
            f["rel30"] = f["ret_30"] - m30
            symbol_rules(market, s, d, f, cfg, evd, acc, 10)
            if (n + 1) % 500 == 0:
                print(f"  {market} {n+1} {time.time()-t0:.0f}s", flush=True)
    sw = json.load(open(f"{OUT}/sweep_{market}.json"))
    ndays = sw.get("ndays", 90)
    base_cap = int((e5["cap"] == "사전포착").sum())
    n_ev = int(e5.height)
    res = dict(market=market, n_events_5_elig=n_ev, baseline_pre_captured=base_cap,
               baseline_recall=round(base_cap / max(n_ev, 1), 4), rules={})
    for n in names:
        a = acc[n]
        leads = np.array(a["leads"])
        res["rules"][n] = dict(alerts=a["alerts"], alerts_per_day=round(a["alerts"] / ndays, 1),
                               captured=int(a["captured"]),
                               recall=round(a["captured"] / max(n_ev, 1), 4),
                               **({"lead_median_min": round(float(np.median(leads)), 1),
                                   "lead_p25_min": round(float(np.percentile(leads, 25)), 1)}
                                  if leads.size else {}))
        res["rules"][n]["extra_vs_baseline"] = int(a["captured"]) - base_cap
    json.dump(res, open(f"{OUT}/rules_scan_{market}.json", "w"), ensure_ascii=False, indent=1)
    print(f"[{market}] scan done {time.time()-t0:.0f}s",
          {n: (v["alerts_per_day"], v["recall"]) for n, v in res["rules"].items()})


if __name__ == "__main__":
    run(sys.argv[1])
