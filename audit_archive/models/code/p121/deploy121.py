#!/usr/bin/env python3
"""P121 — 후보 모델 직렬화(전 구간 재학습). alpha4810 = HGB 알파회귀(48h·TP10 라벨).

P120 deploy.py 와 같은 방식: 전체 이력으로 재학습해 .joblib + 메타 .json 으로 저장.
운영 사용 시 주의는 보고서 9절 참조(일별 횡단면 상위 1%, 72h·TP+10% 지정가, 무손절).
"""
import json
import sys

import joblib
import numpy as np

sys.path.insert(0, "<WORKSPACE>/research/.p121")
import lib121 as Q  # noqa: E402
import lib120 as P  # noqa: E402
from wf121 import standardize_fit, transform  # noqa: E402
from sklearn.ensemble import HistGradientBoostingRegressor  # noqa: E402

NAME = "p121_us1h_alpha4810"


def main():
    ctx = Q.prep()
    d, base, day = ctx["d"], ctx["base"], ctx["day"]
    H, TP = 48, 0.10
    pay, hit, ok, mfe, term = P.payoff("hourly", d, H, TP)
    keep = base & ok
    alpha = P.demean_by_day(pay, keep, day)
    last = int(day.max())
    rows = np.flatnonzero(keep & (day < last - 3))
    rng = np.random.default_rng(11)
    if len(rows) > 300_000:
        rows = rows[rng.permutation(len(rows))[:300_000]]
    med, iqr = standardize_fit(d["F"], rows)
    X = transform(d["F"], med, iqr)[rows]
    y = alpha[rows]
    sd = float(np.nanstd(y)) or 1.0
    mdl = HistGradientBoostingRegressor(max_iter=250, learning_rate=0.06, max_leaf_nodes=31,
                                        min_samples_leaf=100, l2_regularization=1.0,
                                        early_stopping=True, validation_fraction=0.1,
                                        n_iter_no_change=20, random_state=7)
    mdl.fit(X, y / sd)
    # 저장 전 자체검증: 같은 입력으로 예측이 재현되는지
    pred = mdl.predict(X[:1000]) * sd
    joblib.dump(dict(model=mdl, median=med, iqr=iqr, target_scale=sd), Q.BASE + f"models/{NAME}.joblib")
    obj = joblib.load(Q.BASE + f"models/{NAME}.joblib")
    pred2 = obj["model"].predict(X[:1000]) * obj["target_scale"]
    diff = float(np.max(np.abs(pred - pred2)))
    meta = dict(name=NAME, model="HGBRegressor(250)", label=dict(H=H, TP=TP, target="alpha(당일 횡단면 평균 차감 손익)"),
                features=d["feats"], preprocess="x=(f-median)/IQR; clip[-8,8]; NaN→0",
                train_rows=int(len(rows)), trained_until=str(np.datetime64(last - 3, "D")),
                target_scale=sd, cost=ctx["cost"],
                signal="일별 횡단면 백분위 상위 1% (봉 단위 백분위는 별도 — 보고서 9절)",
                exit="다음 봉 시가 진입 · +10% 지정가 · 72시간 종가 청산 · 무손절",
                reload_max_abs_diff=diff)
    json.dump(meta, open(Q.BASE + f"models/{NAME}.json", "w"), ensure_ascii=False, indent=1)
    print(f"saved {NAME}: rows={len(rows):,} sd={sd:.4f} reload_diff={diff:.2e}", flush=True)


if __name__ == "__main__":
    import os
    os.makedirs(Q.BASE + "models", exist_ok=True)
    main()
