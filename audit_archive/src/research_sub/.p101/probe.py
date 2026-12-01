#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P101 probe — UP90 한 청크에서 엔진 속도·양성률·궤적 분포 확인."""
import os
import sys
import time

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p101_core as C

mkt = sys.argv[1] if len(sys.argv) > 1 else "UP90"
g = C.Grid(mkt)
print(mkt, "T", g.T, "S", g.S, "cost", g.cost, "maxh", g.maxh, flush=True)

M = g.maxh
lo, hi = 40000, 44000
i0, i1 = lo - 1500, hi + M + 100
t0 = time.time()
gg = g.get(i0, i1)
print("slice", gg["close"].shape, "load %.1fs" % (time.time() - t0), flush=True)

t0 = time.time()
F = C.features(gg, lo - i0, hi - i0, M)
print("features %.1fs" % (time.time() - t0), list(F), flush=True)
t0 = time.time()
L = C.entry_and_labels(gg, lo - i0, hi - i0, M, g.cost)
print("labels %.1fs" % (time.time() - t0), flush=True)

v = L["valid"]
print("candidates", v.sum(), "of", v.size, "valid rate", round(float(v.mean()), 3), flush=True)
mfe = L["mfe_gross"]
net = mfe - g.cost
print("MFE pct", np.nanpercentile(mfe[v], [10, 50, 75, 90, 99]), flush=True)
for th in (3, 5, 10, 20):
    print(f"  net>= {th}%: n={int(np.nansum((net >= th) & v))} rate={float(np.nansum((net>=th)&v)/max(v.sum(),1)):.4f}", flush=True)
print("MAE pct", np.nanpercentile(L["mae_gross"][v], [5, 25, 50, 90]), flush=True)
# 결측(age) 분포
print("age pct", np.percentile(L["age"][v], [50, 90, 99]), flush=True)
for k, a in F.items():
    print(" ", k, "nan%%=%.2f" % (100 * np.mean(~np.isfinite(a))),
          "p10/50/90", np.nanpercentile(a, [10, 50, 90]).round(3), flush=True)
