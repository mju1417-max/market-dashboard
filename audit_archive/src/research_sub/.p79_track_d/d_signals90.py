#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P79 트랙D — UP 90일 아카이브 기존공식(P1~P5, GEN3) 신호 재스캔(포착 분류용).

사용: d_signals90.py
산출: out/signals_UP90.parquet
"""
from __future__ import annotations

import os
import sys
import time

import numpy as np
import polars as pl

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import d_common as C
import d_lib as L

OUT = "<WORKSPACE>/research/.p79_track_d/out"
COOLDOWN = 1800


def run():
    t0 = time.time()
    grid = L.grid_market_index()
    mkt = L.GridLookup(grid)
    rows = []
    for fn, store in C.iter_archive_batches():
        for s, d in store.items():
            ts, o, h, l, c, v = d["ts"], d["o"], d["h"], d["l"], d["c"], d["v"]
            m = c.size
            f = C.features(d)
            m30, m60 = mkt.at(ts)
            f["mkt_med30"] = m30; f["mkt_med60"] = m60
            f["rel30"] = f["ret_30"] - m30
            ar = np.arange(m)
            recency = np.zeros(m, bool); recency[1:] = (np.diff(ts) <= 300)
            span_ok = np.ones(m, bool)
            ii = ar[C.MIN_HIST:]
            span_ok[ii] = (ts[ii] - ts[ii - C.MIN_HIST]) <= 3 * 86400
            elig = ((ar >= C.MIN_HIST) & recency & span_ok & np.isfinite(f["turnover_60"])
                    & (f["turnover_60"] >= 1.0e8) & (c >= 10.0) & (ar + 1 < m))
            if not elig.any():
                continue
            masks = C.pattern_masks(f, c, 1.0e8, None)
            masks["B_GEN3"] = (np.isfinite(f["ipos"]) & (f["ipos"] <= 0.15) & (f["ret_60"] <= -1.5)
                               & (f["turnover_60"] >= 1e7) & (c >= 10.0))
            for pname, mask in masks.items():
                idxs = np.flatnonzero(mask & elig)
                lastp = -10 ** 18
                for i in idxs:
                    t = int(ts[i])
                    if t - lastp < COOLDOWN:
                        continue
                    lastp = t
                    rows.append(dict(symbol=s, ts=t, pattern=pname,
                                     entry_ts=int(ts[i + 1]), entry=float(o[i + 1]),
                                     hour=str(int(d["mins"][i] // 60)),
                                     day=C.day_str(int(d["days"][i]), "UP"),
                                     turnover_60=float(f["turnover_60"][i]),
                                     atr=float(f["atr_pct_60"][i]),
                                     ret_30=float(f["ret_30"][i]),
                                     rel30=float(f["rel30"][i])))
        print(f"  {fn} rows={len(rows)} {time.time()-t0:.0f}s", flush=True)
    df = pl.DataFrame(rows)
    df.write_parquet(f"{OUT}/signals_UP90.parquet")
    print(f"[UP90sig] rows={df.height} patterns={df['pattern'].value_counts().to_dicts()} {time.time()-t0:.0f}s")


if __name__ == "__main__":
    run()
