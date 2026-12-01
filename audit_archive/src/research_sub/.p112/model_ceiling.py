#!/usr/bin/env python3
"""P112 3단계 — DEV 학습 모델로 '달성 가능한 상한' 측정.
모든 특징을 결합한 비선형 모델이 DEV에서 학습해 OOS 상위 선택의 비용차감 EV가 +가 되는지."""
import numpy as np, pandas as pd
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.metrics import roc_auc_score
import eval_lib as E

F, O, DAY = E.F, E.O, E.DAY
dev = np.isin(DAY, E.DEV_DAYS); oos = np.isin(DAY, E.OOS_DAYS)
X = F.astype(np.float32)
ev60 = (O[:, E.OI["fmax60"]] >= 0.05).astype(int)
ev30 = (O[:, E.OI["fmax30"]] >= 0.05).astype(int)

TARGETS = {"H60": (None, None, None, 60), "TP5SL3_60": (5, 3, None, 60),
           "TP5SL1.5_120": (5, 1.5, None, 120), "TP3TR3_120": (3, None, 3, 120)}
res = []
for name, spec in TARGETS.items():
    g, _, _ = E.exit_ret(O, *spec)
    # 회귀: 순수익
    m = HistGradientBoostingRegressor(max_iter=300, learning_rate=0.05, max_depth=6,
                                      min_samples_leaf=60, l2_regularization=1.0, random_state=7)
    m.fit(X[dev], g[dev])
    p_oos = m.predict(X[oos])
    p_dev = m.predict(X[dev])
    row = {"target": name}
    for tag, sel_mask, pred, y in (("dev", dev, p_dev, g), ("oos", oos, p_oos, g)):
        net = (y - 0.506)
        for q in (0.99, 0.98, 0.95, 0.90):
            thr = np.quantile(pred, q)
            s = sel_mask.copy()
            s &= (m.predict(X) >= thr) if tag == "oos" else True
            idx = np.flatnonzero(s)
            row[f"{tag}_top{int((1-q)*100)}pct"] = round(float(net[idx].mean()), 3) if len(idx) else None
            row[f"{tag}_n_top{int((1-q)*100)}pct"] = int(len(idx))
    # 분류 AUC: 60분 +5%
    mc = HistGradientBoostingRegressor(max_iter=300, learning_rate=0.05, max_depth=6,
                                       min_samples_leaf=60, l2_regularization=1.0, random_state=7)
    mc.fit(X[dev], ev60[dev])
    p = mc.predict(X[oos])
    row["auc_ev60_oos"] = round(float(roc_auc_score(ev60[oos], p)), 4) if len(np.unique(ev60[oos])) > 1 else None
    top = np.argsort(-p)[:int(oos.sum() * 0.05)]
    idx_oos = np.flatnonzero(oos)[top]
    row["oos_top5pct_ev60_rate"] = round(float(ev60[idx_oos].mean()), 3)
    row["oos_base_ev60"] = round(float(ev60[oos].mean()), 3)
    res.append(row)
    print(pd.DataFrame([row]).to_string(index=False), flush=True)
pd.DataFrame(res).to_csv("<WORKSPACE>/research/.p112/model_ceiling.csv", index=False)
