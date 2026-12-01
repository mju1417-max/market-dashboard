#!/usr/bin/env python3
"""P112 1단계 — DEV 전 구간 단일특징 센서스(10분위). 미래참조 없음.
각 특징 분위 버킷에서 급등률(60분 +5%)과 비용차감 기대수익(청산 3종)을 본다."""
import numpy as np, pandas as pd
import eval_lib as E

F, O, DAY = E.F, E.O, E.DAY
dev = np.isin(DAY, E.DEV_DAYS)
oos = np.isin(DAY, E.OOS_DAYS)
cost = 0.506

specs = {"H60": (None, None, None, 60), "TP3SL3_60": (3, 3, None, 60),
         "TP3TR3_120": (3, None, 3, 120), "TP5TR3_120": (5, None, 3, 120),
         "TR3_120": (None, None, 3, 120)}
R = {k: E.exit_ret(O, *v) for k, v in specs.items()}
ev60 = (O[:, 0] >= 0.05)  # fmax60 (fraction)
ev30 = (O[:, 2] >= 0.05)

rows = []
for fi, fname in enumerate(E.FN):
    x = F[:, fi].astype(np.float64)
    qs = np.nanquantile(x[dev], np.linspace(0, 1, 11))
    qs = np.unique(qs)
    bins = np.clip(np.digitize(x, qs[1:-1]), 0, len(qs) - 2)
    for b in range(len(qs) - 1):
        m = (bins == b) & dev
        mo = (bins == b) & oos
        if m.sum() < 300:
            continue
        r = dict(feature=fname, bin=b, lo=round(float(qs[b]), 4), hi=round(float(qs[b + 1]), 4),
                 n_dev=int(m.sum()), n_oos=int(mo.sum()),
                 ev60=round(float(ev60[m].mean()), 4), ev30=round(float(ev30[m].mean()), 3),
                 ev60_oos=round(float(ev60[mo].mean()), 4) if mo.sum() else np.nan)
        for k, (g, hb, cd) in R.items():
            r[f"{k}_dev"] = round(float(g[m].mean() - cost), 4)
            r[f"{k}_oos"] = round(float(g[mo].mean() - cost), 4) if mo.sum() else np.nan
        rows.append(r)
C = pd.DataFrame(rows)
C.to_csv("<WORKSPACE>/research/.p112/census_dev.csv", index=False)
pd.set_option("display.width", 250); pd.set_option("display.max_rows", 400)
# 각 특징의 최고 버킷(dev H60) 정렬
best = C.sort_values("H60_dev", ascending=False).head(40)
print(best.to_string(index=False))
