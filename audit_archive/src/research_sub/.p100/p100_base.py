#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""p100 기준선 — 무조건부(신호 없음) 60분 전방수익·+1/+3% 도달률.

임의의 (종목, 활성 분) 표본에서 60분 보유 수익과 터치율을 재어, 대장 급등 이벤트와 비교한다.
"""
from __future__ import annotations

import json
import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p100_core as C

OUT = os.path.dirname(os.path.abspath(__file__))
NSAMP = 60000


def run(mkt, seed=5):
    g = C.load(mkt)
    F = C.features(g)
    cfg = C.cfg_for(mkt)
    D, NS, S = g["C"].shape
    P2, H2 = F["P"].reshape(-1, S), g["H"].reshape(-1, S)
    act = (F["n15"] >= cfg["act_min"]) & (F["age"] <= 2) & np.isfinite(F["R15"])
    rng = np.random.default_rng(seed)
    cand = np.argwhere(act.reshape(D, NS, S))
    cand = cand[(cand[:, 1] >= 60) & (cand[:, 1] <= NS - 70)]
    idx = rng.choice(len(cand), min(NSAMP, len(cand)), replace=False)
    cand = cand[idx]
    ret, t1, t2, t3, mfe = [], [], [], [], []
    for d, t, s in cand:
        e, x, _ = C.entry_exit(g, int(d) * NS + int(t), int(s), 0, 60)
        if e < 0 or x < 0:
            continue
        ec = float(P2[e, s])
        if not np.isfinite(ec) or ec <= 0:
            continue
        ret.append((float(P2[x, s]) / ec - 1.0) * 100.0)
        win = H2[e + 1:min(x, e + 60) + 1, s]
        if len(win):
            mfe.append(float(win.max()) / ec * 100.0 - 100.0)
            for arr, k in ((t1, 1.0), (t2, 2.0), (t3, 3.0)):
                hit = np.flatnonzero(win >= ec * (1 + k / 100.0))
                arr.append(hit[0] + 1 if len(hit) else np.nan)
    ret = np.array(ret); t1, t2, t3 = map(np.array, (t1, t2, t3))
    res = dict(market=mkt, n=int(len(ret)), mean_gross=round(float(ret.mean()), 4),
               median_gross=round(float(np.median(ret)), 4), win=round(float((ret > 0).mean()), 4),
               net=round(float(ret.mean() - cfg["cost"]), 4),
               p1=round(float(np.isfinite(t1).mean()), 4), p2=round(float(np.isfinite(t2).mean()), 4),
               p3=round(float(np.isfinite(t3).mean()), 4),
               mfe=round(float(np.nanmean(mfe)), 4))
    json.dump(res, open(os.path.join(OUT, f"base_{mkt}.json"), "w"), ensure_ascii=False, indent=1)
    print(json.dumps(res, ensure_ascii=False), flush=True)
    return res


if __name__ == "__main__":
    for m in (sys.argv[1:] or ["UP", "KR", "US", "UPL"]):
        run(m)
