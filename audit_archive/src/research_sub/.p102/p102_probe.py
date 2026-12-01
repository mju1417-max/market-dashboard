#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P102 probe — 데이터 상태·기저율·특징 분리도·불변성 시험 확인."""
import os
import sys
import time

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p102_core as PC

t0 = time.time()
g = PC.load("UP90")
print("load", round(time.time() - t0, 1), "s", g["C"].shape, flush=True)
P = PC.daily_panel(g)
print("panel", round(time.time() - t0, 1), flush=True)

# 1) 불변성 시험: 컷 이후를 난수로 교체 → 컷 이전(판단시각 이전) 특징 비트 동일?
tdec = PC.T_DEC["UP90"]
F0, _, _ = PC.feats(g, tdec, panels=P)
for (cd, cs) in [(40, tdec), (70, 300), (25, 0), (88, tdec)]:
    gm = PC.mutate_future(g, cd, cs)
    F1, _, _ = PC.feats(gm, tdec, panels=PC.daily_panel(gm))
    nday = cd + 1 if cs >= tdec else cd   # 판단시각 이전인 날짜만 비교
    bad = []
    for k in F0:
        a, b = F0[k][:nday], F1[k][:nday]
        if not np.array_equal(a, b, equal_nan=True):
            nb = int(np.sum(~((a == b) | (np.isnan(a) & np.isnan(b)))))
            bad.append((k, nb, int(np.isfinite(a).sum())))
    print(f"invariance cut=({cd},{cs}) compare_days={nday}: {len(bad)} features differ", bad[:8], flush=True)
    del gm, F1

# 2) 기저율
L = PC.labels(g, PC.T_DEC["UP90"], PC.HORIZONS["UP90"], PC.COST["UP90"], panels=P)
print("labels ok", round(time.time() - t0, 1), flush=True)
D, S = g["K"].shape[0], g["K"].shape[2]
tv21 = PC.roll_stat(P["DTV"], 21, np.nanmean, 10)
for H in (1, 3, 7, 14, 21):
    r = L[f"ret{H}"]
    m = L[f"mfe{H}"]
    fm = np.isfinite(r)
    print(f"H={H:2d} n={fm.sum():6d} mean={np.nanmean(r):+.3f} med={np.nanmedian(r):+.3f} "
          f"pos5={np.nanmean(r >= 5):.4f} pos10={np.nanmean(r >= 10):.4f} pos20={np.nanmean(r >= 20):.4f} "
          f"mfe5={np.nanmean(m >= 5):.4f} mfe10={np.nanmean(m >= 10):.4f} mfe20={np.nanmean(m >= 20):.4f}", flush=True)

# 3) 유동성 분포
for q in (10, 25, 50, 75, 90):
    print("tv21 p%d" % q, f"{np.nanpercentile(tv21[:, :], q):,.0f}", flush=True)
print("tv21 >=1e8 frac", np.nanmean(tv21 >= 1e8), ">=3e7", np.nanmean(tv21 >= 3e7), flush=True)

# 4) 특징 커버리지
F, _, Pt = PC.feats(g, PC.T_DEC["UP90"], panels=P)
for k in sorted(F):
    print(k, "cov=%.3f" % np.isfinite(F[k]).mean(), flush=True)
print("total", round(time.time() - t0, 1), "s")
