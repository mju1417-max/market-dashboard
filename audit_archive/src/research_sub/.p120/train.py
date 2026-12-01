#!/usr/bin/env python3
"""P120 1단계 — 시장×데이터셋별 MLP(신경망)·HGB(트리) 학습 + 전 구간 점수 산출.

학습은 개발 구간(전반 65%) 안에서만. 스케일러(중앙값·IQR)도 개발 구간에서만 적합.
라벨: 분류=기준 설계 목표 도달, 회귀=기준 설계 수익(그대로/같은 날 횡단면 평균 제거=알파).
"""
import json
import sys
import time

import numpy as np

import lib120 as P

MAXTRAIN = 300_000
CHUNK = 200_000


def standardize_fit(F, rows):
    sub = F[rows]
    med = np.nanmedian(sub, axis=0)
    q75 = np.nanpercentile(sub, 75, axis=0)
    q25 = np.nanpercentile(sub, 25, axis=0)
    iqr = q75 - q25
    iqr = np.where(np.isfinite(iqr) & (iqr > 1e-9), iqr, 1.0)
    med = np.where(np.isfinite(med), med, 0.0)
    return med.astype(np.float32), iqr.astype(np.float32)


def transform(F, med, iqr):
    n = len(F)
    X = np.empty((n, F.shape[1]), np.float32)
    for a in range(0, n, CHUNK):
        b = min(a + CHUNK, n)
        x = (F[a:b].astype(np.float32) - med) / iqr
        x = np.nan_to_num(x, nan=0.0, posinf=8.0, neginf=-8.0)
        np.clip(x, -8.0, 8.0, out=x)
        X[a:b] = x
    return X


def score_all(model, X, positive=True):
    n = len(X)
    out = np.empty(n, np.float32)
    for a in range(0, n, CHUNK):
        b = min(a + CHUNK, n)
        xb = X[a:b]
        if positive:
            out[a:b] = model.predict_proba(xb)[:, 1]
        else:
            out[a:b] = model.predict(xb)
    return out


def main(mk, ds):
    t0 = time.time()
    d = P.load_daily(mk) if ds == "daily" else P.load_hourly(mk)
    F = d["F"]
    sp = P.split(ds, d)
    H, TP = P.LABEL[ds]
    pay, hit, ok, mfe, term = P.payoff(ds, d, H, TP)
    nfeat = np.isfinite(F).sum(axis=1)
    base = ok & (nfeat >= int(0.6 * F.shape[1]))
    alpha = P.demean_by_day(pay, base, d["day"])

    tr_rows = np.flatnonzero(base & sp["dev"])
    rng = np.random.default_rng(7)
    if len(tr_rows) > MAXTRAIN:
        tr_rows = tr_rows[rng.permutation(len(tr_rows))[:MAXTRAIN]]
    print(f"[{ds} {mk}] rows {len(F):,} dev {int((base & sp['dev']).sum()):,} "
          f"oos {int((base & sp['oos']).sum()):,} train {len(tr_rows):,} "
          f"base_rate(dev) {hit[base & sp['dev']].mean():.4f}", flush=True)

    med, iqr = standardize_fit(F, tr_rows)
    X = transform(F, med, iqr)
    Xtr = X[tr_rows]
    ytr_clf = hit[tr_rows].astype(np.int8)
    ytr_reg = pay[tr_rows].astype(np.float32)
    ytr_alpha = alpha[tr_rows].astype(np.float32)
    s_reg = float(np.nanstd(ytr_reg)) or 1.0
    s_alpha = float(np.nanstd(ytr_alpha)) or 1.0

    from sklearn.ensemble import HistGradientBoostingClassifier, HistGradientBoostingRegressor
    from sklearn.metrics import roc_auc_score
    from sklearn.neural_network import MLPClassifier, MLPRegressor

    scores = {}
    meta = dict(market=mk, dataset=ds, rows=int(len(F)), train_rows=int(len(tr_rows)),
                label=dict(H=H, TP=TP), base_rate_dev=float(hit[base & sp["dev"]].mean()),
                base_rate_dev2=float(hit[base & sp["dev2"]].mean()),
                base_rate_oos=float(hit[base & sp["oos"]].mean()),
                alpha_std=float(s_alpha), models={})

    def finish(name, sc, clf):
        scores[name] = sc.astype(np.float32)
        m = dict(seconds=None)
        if clf:
            yv = hit
            m["auc_dev1"] = float(roc_auc_score(yv[base & sp["dev1"]], sc[base & sp["dev1"]]))
            m["auc_dev2"] = float(roc_auc_score(yv[base & sp["dev2"]], sc[base & sp["dev2"]]))
            m["auc_oos"] = float(roc_auc_score(yv[base & sp["oos"]], sc[base & sp["oos"]]))
        else:
            for nm, mk_ in (("dev2", sp["dev2"]), ("oos", sp["oos"])):
                a = base & mk_
                m[f"corr_{nm}"] = float(np.corrcoef(sc[a], pay[a])[0, 1])
                m[f"corr_alpha_{nm}"] = float(np.corrcoef(sc[a], alpha[a])[0, 1])
        meta["models"][name] = m
        print(f"  {name} {m} {round(time.time() - t0, 1)}s", flush=True)

    # ① MLP 분류 — 목표 도달 확률
    clf = MLPClassifier(hidden_layer_sizes=(64, 32), activation="relu", alpha=1e-3,
                        batch_size=2048, learning_rate_init=1e-3, max_iter=40,
                        early_stopping=True, n_iter_no_change=6, validation_fraction=0.12,
                        random_state=7)
    clf.fit(Xtr, ytr_clf)
    finish("mlp_clf", score_all(clf, X), True)

    # ② MLP 회귀 — 설계 수익 그대로(시장 베타 포함)
    reg = MLPRegressor(hidden_layer_sizes=(64, 32), activation="relu", alpha=1e-3,
                       batch_size=2048, learning_rate_init=1e-3, max_iter=40,
                       early_stopping=True, n_iter_no_change=6, validation_fraction=0.12,
                       random_state=7)
    reg.fit(Xtr, ytr_reg / s_reg)
    finish("mlp_reg", score_all(reg, X, positive=False) * s_reg, False)

    # ③ MLP 회귀 — 같은 날 평균 제거(순수 종목 알파)
    reg2 = MLPRegressor(hidden_layer_sizes=(64, 32), activation="relu", alpha=1e-3,
                        batch_size=2048, learning_rate_init=1e-3, max_iter=40,
                        early_stopping=True, n_iter_no_change=6, validation_fraction=0.12,
                        random_state=7)
    reg2.fit(Xtr, ytr_alpha / s_alpha)
    finish("mlp_alpha", score_all(reg2, X, positive=False) * s_alpha, False)

    # ④ HGB 분류(트리 벤치마크)
    hclf = HistGradientBoostingClassifier(max_iter=300, learning_rate=0.06, max_leaf_nodes=31,
                                          min_samples_leaf=100, l2_regularization=1.0,
                                          early_stopping=True, validation_fraction=0.1,
                                          n_iter_no_change=25, random_state=7)
    hclf.fit(Xtr, ytr_clf)
    finish("hgb_clf", score_all(hclf, X), True)

    # ⑤ HGB 회귀(알파 타깃)
    hreg = HistGradientBoostingRegressor(max_iter=300, learning_rate=0.06, max_leaf_nodes=31,
                                         min_samples_leaf=100, l2_regularization=1.0,
                                         early_stopping=True, validation_fraction=0.1,
                                         n_iter_no_change=25, random_state=7)
    hreg.fit(Xtr, ytr_alpha)
    finish("hgb_alpha", score_all(hreg, X, positive=False), False)

    np.savez_compressed(P.BASE + f"scores_{ds}_{mk}.npz", **scores)
    meta["seconds"] = round(time.time() - t0, 1)
    meta["split"] = {k: (v.tolist() if isinstance(v, np.ndarray) else v) for k, v in sp.items()}
    json.dump(meta, open(P.BASE + f"train_{ds}_{mk}.json", "w"), ensure_ascii=False, indent=1)
    print(f"[{ds} {mk}] done {round(time.time() - t0, 1)}s", flush=True)


if __name__ == "__main__":
    for arg in (sys.argv[1:] or ["daily:KR", "daily:US", "daily:UP",
                                 "hourly:KR", "hourly:US", "hourly:UP"]):
        ds, mk = arg.split(":")
        main(mk, ds)
