#!/usr/bin/env python3
"""P112 4단계 — DEV 내부 교차검증으로 청산규격을 고르고 OOS 1회 평가.
프로토콜: DEV 4일 leave-one-day-out → 각 fold 상위 5% 그룹의 gross 평균 → 규격 선택 → OOS."""
import numpy as np, pandas as pd
from sklearn.ensemble import HistGradientBoostingRegressor
import eval_lib as E

F, O, DAY, TS, SYM = E.F, E.O, E.DAY, E.TS, E.SYM
X = F.astype(np.float32)
dev = np.isin(DAY, E.DEV_DAYS); oos = np.isin(DAY, E.OOS_DAYS)
TP = [None, 1, 1.5, 2, 2.5, 3, 4, 5, 6]; SL = [None, 1, 1.5, 2, 2.5, 3, 4]
EXITS = {}
for tp in TP:
    for sl in SL:
        for hold in (60, 120):
            EXITS[f"TP{tp}/SL{sl}/{hold}"] = (tp, sl, None, hold)
for tp in (None, 2, 3, 4):
    for tr in (2, 3):
        EXITS[f"TP{tp}/TR{tr}/120"] = (tp, None, tr, 120)
G = {k: E.exit_ret(O, *v)[0] for k, v in EXITS.items()}


def fit(train_mask, target_key, seed=7):
    m = HistGradientBoostingRegressor(max_iter=300, learning_rate=0.05, max_depth=6,
                                      min_samples_leaf=60, l2_regularization=1.0, random_state=seed)
    m.fit(X[train_mask], G[target_key][train_mask])
    return m


# 1) DEV 4-fold LODO: 목적함수는 '상위 5% gross'
folds = E.DEV_DAYS
cv = {k: [] for k in EXITS}
for d in folds:
    tr = dev & (DAY != d); va = dev & (DAY == d)
    m = fit(tr, "TP4/SLNone/120")          # 모델 타깃은 '대표 구조'로 고정(사전 선택)
    pv = m.predict(X[va])
    thr = np.quantile(pv, 0.95)
    s = np.zeros(len(X), bool); s[np.flatnonzero(va)] = pv >= thr
    for k in EXITS:
        cv[k].append(float(G[k][s].mean()))
CV = pd.DataFrame({k: dict(fold_mean=round(float(np.mean(v)), 3), folds=[round(x, 2) for x in v])
                   for k, v in cv.items()}).T
CV["fold_mean"] = CV["fold_mean"].astype(float)
CV = CV.sort_values("fold_mean", ascending=False)
print("=== DEV LODO CV (상위5% gross, 규격 선택용) ===")
print(CV.head(10).to_string())
print(CV.tail(3).to_string())
best = CV.index[0]
print("선택 규격:", best, EXITS[best])

# 2) OOS 1회
m = fit(dev, "TP4/SLNone/120")
p = m.predict(X)
thr = np.quantile(p[oos], 0.95)
s_oos = oos & (p >= thr)
print("thr", round(float(thr), 4))
g = G[best]
net = g - 0.506
mm = E.metrics(np.flatnonzero(s_oos), net, DAY, gross=g, code=None)
print("=== OOS top5% (선택 규격) ===")
print(mm)
print("per-day:", mm["days"])
# 상위 3건/최고일 제외
print("top3 excl", mm.get("top3_excl_mean"), "bestday excl", mm.get("best_day_excl_mean"))
# 손실 꼬리
v = net[s_oos]
print("p01/p05/median/p95/max", np.percentile(v, [1, 5, 50, 95, 100]).round(2))

# 3) 실제 실행(일별 상위 점수·3슬롯·FIFO·쿨다운) — 점수 상위부터 수용
def exec_sim(score, base_mask, cost=0.506, slots=3, per_day=10, cooldown=1800, hold=120):
    idx = np.flatnonzero(base_mask)
    out = []
    for d in np.unique(DAY[idx]):
        di = idx[DAY[idx] == d]
        di = di[np.argsort(-score[di])]
        busy = []; last = {}
        n = 0
        for i in di:
            if n >= per_day:
                break
            t = TS[i]
            busy = [b for b in busy if b > t]
            if len(busy) >= slots:
                continue
            k = SYM[i]
            if t - last.get(k, -10**9) < cooldown:
                continue
            out.append(i); busy.append(t + hold * 60); last[k] = t; n += 1
    return np.array(out, int)


sel = exec_sim(p, oos, hold=EXITS[best][3])
print("=== 실행 시뮬(3슬롯·일10건·상위점수) OOS ===")
print(E.metrics(sel, net, DAY, gross=g))
sel_all = exec_sim(p, dev | oos, hold=EXITS[best][3])
print("=== 전체(DEV+OOS) 실행 시뮬 ===")
print(E.metrics(sel_all, net, DAY, gross=g))
np.save("<WORKSPACE>/research/.p112/model_score.npy", p)
