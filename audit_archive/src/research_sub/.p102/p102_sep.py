#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P102 stage1 — IS 구간에서 다일 전조 분리도(AUC·분위) 진단. OOS는 건드리지 않는다."""
import os
import sys
import time
import json

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p102_core as PC

t0 = time.time()
MKT = sys.argv[1] if len(sys.argv) > 1 else "UP90"
SPLIT = 55
g = PC.load(MKT)
P = PC.daily_panel(g)
D, NS, S = g["K"].shape
tdec = PC.T_DEC[MKT]
F, P, Pt = PC.feats(g, tdec, panels=P)
L = PC.labels(g, tdec, PC.HORIZONS[MKT], PC.COST[MKT], panels=P)
tv21 = PC.roll_stat(P["DTV"], 21, np.nanmean, 10)
liq = tv21 >= (1e8 if MKT.startswith("UP") else 3e8)

warm = 22
day_arr = np.arange(D)[:, None] * np.ones((1, S), np.int64)
valid = liq & np.isfinite(Pt) & (np.arange(D)[:, None] >= warm)

LABELS = {}
for H in (1, 3, 7, 14, 21):
    key = f"ret{H}"
    if key in L:
        LABELS[f"ret{H}>=5"] = (L[key] >= 5) & np.isfinite(L[key])
        LABELS[f"ret{H}>=10"] = (L[key] >= 10) & np.isfinite(L[key])
        LABELS[f"mfe{H}>=20"] = (L[f"mfe{H}"] >= 20) & np.isfinite(L[f"mfe{H}"])
LABELS["ret7>=20"] = (L["ret7"] >= 20) & np.isfinite(L["ret7"])

def auc(x, y):
    m = np.isfinite(x)
    x, y = x[m], y[m]
    if y.sum() < 5 or (~y).sum() < 5:
        return np.nan, int(m.sum()), int(y.sum())
    r = np.argsort(np.argsort(x)) + 1.0
    n1, n0 = y.sum(), (~y).sum()
    a = (r[y].sum() - n1 * (n1 + 1) / 2) / (n1 * n0)
    return float(a), int(len(y)), int(n1)

def per_date_auc(x, y, days):
    out = []
    for d in np.unique(days):
        m = days == d
        a, n, n1 = auc(x[m], y[m])
        if np.isfinite(a) and n >= 20:
            out.append(a)
    return np.array(out)

is_mask = (day_arr < SPLIT)
oos_mask = (day_arr >= SPLIT)
feats = [k for k in F if k not in ("r_today_atr",)]

rows = []
for name, lab in LABELS.items():
    y = lab & valid
    base = y.sum() / max(valid.sum(), 1)
    for k in feats:
        x = F[k]
        a_is, n_is, n1_is = auc(x[is_mask], y[is_mask])
        if not np.isfinite(a_is):
            continue
        yv = y[is_mask]; xv = x[is_mask]
        pa = per_date_auc(xv, yv, day_arr[is_mask])
        rows.append(dict(label=name, feat=k, auc=a_is, n=n_is, npos=n1_is,
                         pdate_med=float(np.median(pa)) if len(pa) else None,
                         pdate_pos=float((pa > 0.5).mean()) if len(pa) else None,
                         base=round(float(base), 4)))
rows.sort(key=lambda r: -abs(r["auc"] - 0.5))
print(f"=== {MKT} IS(day<{SPLIT}) 분리도 상위 (기저율 표시) ===", flush=True)
for r in rows[:60]:
    if abs(r["auc"] - 0.5) < 0.02:
        continue
    print(f"{r['label']:12s} {r['feat']:14s} AUC={r['auc']:.3f} pdate_med={r['pdate_med']} "
          f"pos_frac={r['pdate_pos']} n={r['n']} npos={r['npos']}", flush=True)

# 기준선 기저율
print("\n=== 기저율(IS, 유동성 필터) ===", flush=True)
for name, lab in LABELS.items():
    y = lab & valid & is_mask
    print(f"{name:12s} {y.sum()/max((valid&is_mask).sum(),1):.4f}  (n_pos={y.sum()})", flush=True)

# 대표 특징의 분위 표 (7일 +10%)
print("\n=== 분위 표: 7일 순수익 >=+10% (IS) ===", flush=True)
y2 = (LABELS["ret7>=10"] & valid)[is_mask]
for k in ["r1d", "r3d", "r7d", "r14d", "r21d", "dist_hi21", "pos21", "tv7_21", "tv3_14", "rs7_btc",
          "rs7_mkt", "up_days7", "hl_up5", "vol7", "vol_ratio", "squeeze", "dist_hi21_atr", "hi_age21", "r_today",
          "atr21p", "dist_lo21"]:
    x = F[k][is_mask]
    p_ = x[y2]; n_ = x[~y2 & np.isfinite(x)]
    q = lambda a: np.nanpercentile(a, [25, 50, 75])
    print(f"{k:14s} pos {q(p_)[0]:+8.2f}/{q(p_)[1]:+8.2f}/{q(p_)[2]:+8.2f}   "
          f"neg {q(n_)[0]:+8.2f}/{q(n_)[1]:+8.2f}/{q(n_)[2]:+8.2f}", flush=True)

# 십분위 단조성
print("\n=== 특징 십분위 -> 7일 순수익 평균/승률 (IS) ===", flush=True)
r7 = L["ret7"]
for k in ["r1d", "r3d", "r7d", "r21d", "dist_hi21", "dist_lo21", "pos21", "tv3_14", "rs7_btc", "vol7",
          "up_days7", "dist_hi21_atr", "hi_age21", "atr21p", "vol_ratio", "squeeze"]:
    x = F[k][is_mask]; yv = r7[is_mask]
    m = np.isfinite(x) & np.isfinite(yv)
    if m.sum() < 500:
        continue
    xm, ym = x[m], yv[m]
    qs = np.nanpercentile(xm, np.arange(10, 100, 10))
    bins = np.digitize(xm, qs)
    means = [np.nanmean(ym[bins == b]) for b in range(10)]
    win = [np.nanmean(ym[bins == b] > 0) for b in range(10)]
    print(f"{k:14s} " + " ".join(f"{v:+5.1f}" for v in means), flush=True)
    print(f"{'':14s} " + " ".join(f"{v:5.2f}" for v in win) + "  (승률)", flush=True)
print("elapsed", round(time.time() - t0, 1), flush=True)
