#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P79 트랙D 보강 — 전조 규칙 진입 × 청산구조 결합 손익(동일 알림·쿨다운).

사용: d_combo.py KR|US|UP90
산출: out/combo_<m>.json
"""
from __future__ import annotations

import json
import os
import sys
import time

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import d_common as C
import d_lib as L
import d_stream as S
from d_rules_scan import scores, cooldown_ts

OUT = "<WORKSPACE>/research/.p79_track_d/out"
RULES = ("R1_REL30", "R4_PULLMOM")


def boot(x, reps=1500, seed=79):
    x = np.asarray([v for v in x if np.isfinite(v)])
    if x.size < 5:
        return (None, None)
    rng = np.random.default_rng(seed)
    m = np.array([x[rng.integers(0, x.size, x.size)].mean() for _ in range(reps)])
    return (round(float(np.percentile(m, 2.5)), 3), round(float(np.percentile(m, 97.5)), 3))


def run(market):
    t0 = time.time()
    cfg = json.load(open(f"{OUT}/rules_{market}.json"))
    mm = "UP" if market == "UP90" else market
    cost = C.MARKETS[mm]["cost"] * 100.0
    acc = {f"{r}:{lv}:{x}": [] for r in RULES for lv in ("L2",) for x in
           ("TP2SL15", "FIX60", "FIX120", "PRIORLOW", "TRAIL")}
    mode = "regular" if market == "US" else "full"
    if market == "UP90":
        grid = L.grid_market_index()
        gen = ((s, d) for fn, st in C.iter_archive_batches() for s, d in st.items())
    else:
        grid = S.grid_index(market, mode, C.CUTOFF_TS)
        gen = S.iter_symbols(market, mode, C.CUTOFF_TS)
    mkt = L.GridLookup(grid)
    n = 0
    for s, d in gen:
        n += 1
        f = C.features(d)
        m30, m60 = mkt.at(d["ts"])
        f["mkt_med30"] = m30; f["mkt_med60"] = m60
        f["rel30"] = f["ret_30"] - m30
        ts, o, h, l, c = d["ts"], d["o"], d["h"], d["l"], d["c"]
        m = c.size
        data_end = int(ts[-1] + 60)
        sends = C.session_ends({s: d}, mm, "regular" if market == "US" else "full")
        sc = scores(f, cfg)
        for r in RULES:
            score, pre = sc[r]
            for lv in ("L2",):
                thr = cfg["rules"][r]["thr_levels"][lv]
                idx = np.flatnonzero(pre & np.isfinite(score) & (score >= thr))
                if idx.size == 0:
                    continue
                al = cooldown_ts(ts, idx)
                for t in al:
                    j0 = int(np.searchsorted(ts, t, side="right"))
                    if j0 >= m - 1:
                        continue
                    px = float(o[j0])
                    if not (px > 0):
                        continue
                    ses = sends.get(int(d["days"][j0 - 1])) if j0 > 0 else None
                    ex = L.exit_variants(ts, o, h, l, c, j0, px, float(f["atr_pct_60"][j0 - 1]), ses, data_end)
                    for x in ("TP2SL15", "FIX60", "FIX120", "PRIORLOW", "TRAIL"):
                        v = ex[x]["net"]
                        if np.isfinite(v):
                            acc[f"{r}:{lv}:{x}"].append(float(v) - cost)
        if n % 500 == 0:
            print(f"  {market} {n} {time.time()-t0:.0f}s", flush=True)
    res = dict(market=market, cost_pct=cost, rules={})
    for k, v in acc.items():
        x = np.array(v)
        if x.size < 20:
            continue
        res["rules"][k] = dict(n=int(x.size), mean=round(float(x.mean()), 3), ci=list(boot(x)),
                               win=round(float((x > 0).mean()), 4), median=round(float(np.median(x)), 3))
    json.dump(res, open(f"{OUT}/combo_{market}.json", "w"), ensure_ascii=False, indent=1)
    print(f"[{market}] combo done {time.time()-t0:.0f}s",
          {k: (v["n"], v["mean"]) for k, v in res["rules"].items()})


if __name__ == "__main__":
    run(sys.argv[1])
