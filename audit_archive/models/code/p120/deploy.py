#!/usr/bin/env python3
"""P120 5단계 — Shadow 즉시 연결용 모델 직렬화(전 구간 재학습) + 명세.

후보 3종
 - KR 1h  : MLP 알파 회귀(라벨 H72·TP10)  → P119 KR_INDEX_DIP 규칙 위에 상위 1% 필터
 - KR 일봉: HGB 분류(라벨 H10·TP5%도달)   → 상위 1% 랭킹, H10·TP10 청산
 - US 일봉: HGB 분류(라벨 H10·TP5%도달)   → 상위 2% 랭킹, H10·TP10 청산
"""
import json
import sys

import joblib
import numpy as np

import lib120 as P

SPECS = [
    dict(key="p120_kr1h_mlp_alpha", mk="KR", ds="hourly", model="mlp_alpha"),
    dict(key="p120_krd_hgb_clf", mk="KR", ds="daily", model="hgb_clf"),
    dict(key="p120_usd_hgb_clf", mk="US", ds="daily", model="hgb_clf"),
]


def main():
    import os
    os.makedirs(P.BASE + "models", exist_ok=True)
    out = []
    for sp in SPECS:
        ds, mk, kind = sp["ds"], sp["mk"], sp["model"]
        d = P.load_daily(mk) if ds == "daily" else P.load_hourly(mk)
        F = d["F"]
        base = np.isfinite(F).sum(axis=1) >= int(0.6 * F.shape[1])
        H, TP = P.LABEL[ds]
        pay, hit, ok, mfe, term = P.payoff(ds, d, H, TP)
        rows = np.flatnonzero(base & ok)
        if len(rows) > 300_000:
            rows = rows[np.random.default_rng(7).permutation(len(rows))[:300_000]]
        med = np.nanmedian(F[rows], axis=0)
        iqr = np.nanpercentile(F[rows], 75, axis=0) - np.nanpercentile(F[rows], 25, axis=0)
        iqr = np.where(np.isfinite(iqr) & (iqr > 1e-9), iqr, 1.0)
        med = np.where(np.isfinite(med), med, 0.0).astype(np.float32)
        X = (F[rows].astype(np.float32) - med) / iqr.astype(np.float32)
        X = np.clip(np.nan_to_num(X, nan=0.0, posinf=8, neginf=-8), -8, 8)
        day = d["day"] if ds == "daily" else (d["ts"] // 86400).astype(np.int32)
        if kind == "mlp_alpha":
            y = P.demean_by_day(pay[rows], np.ones(len(rows), bool), day[rows])
            s = float(np.std(y)) or 1.0
            from sklearn.neural_network import MLPRegressor
            m = MLPRegressor(hidden_layer_sizes=(64, 32), alpha=1e-3, batch_size=2048,
                             learning_rate_init=1e-3, max_iter=40, early_stopping=True,
                             n_iter_no_change=6, validation_fraction=0.12, random_state=7)
            m.fit(X, y / s)
            target = "day_neutral_payoff"
        else:
            from sklearn.ensemble import HistGradientBoostingClassifier
            m = HistGradientBoostingClassifier(max_iter=300, learning_rate=0.06, max_leaf_nodes=31,
                                               min_samples_leaf=100, l2_regularization=1.0,
                                               early_stopping=True, validation_fraction=0.1,
                                               n_iter_no_change=25, random_state=7)
            m.fit(X, hit[rows].astype(np.int8))
            target = "hit_flag"
            s = 1.0
        path = P.BASE + f"models/{sp['key']}.joblib"
        joblib.dump(dict(model=m, med=med, iqr=iqr, target_scale=s), path)
        meta = dict(key=sp["key"], market=mk, dataset=ds, model=kind, target=target,
                    target_scale=s, label=dict(H=H, TP=TP), features=d["feats"],
                    train_rows=int(len(rows)),
                    trained_through=str(np.datetime64(int(day.max()), "D")),
                    preprocess="x=(f-median)/iqr; clip[-8,8]; nan→0",
                    path=path)
        json.dump(meta, open(P.BASE + f"models/{sp['key']}.json", "w"), ensure_ascii=False, indent=1)
        out.append(meta)
        print(f"saved {path} rows={len(rows)} through={meta['trained_through']}", flush=True)
    json.dump(out, open(P.BASE + "models/index.json", "w"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()
