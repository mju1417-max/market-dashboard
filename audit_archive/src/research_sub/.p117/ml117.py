#!/usr/bin/env python3
"""P117 — 학습 AI 3종: ⑪ MLP, ⑫ HistGB(점수), ⑬ KMeans(궤적 군집). 점수/군집을 저장."""
import numpy as np, json, sys, time
sys.path.insert(0, "<WORKSPACE>/research/.p117")
import build117 as B
from lib117 import load, split

LI = B.LI
PRE = "<WORKSPACE>/research/.p117/"


def prep(mkt):
    F, L, sym, day, ts = load(mkt)
    dev, oos, dl = split(mkt, day)
    y = (L[:, LI["fmax60"]] * 100 >= 5).astype(np.int8)
    return F, L, sym, day, ts, dev, oos, dl, y


def standardize(F, dev):
    X = F.astype(np.float32).copy()
    med = np.nanmedian(X[dev], axis=0)
    iqr = np.nanpercentile(X[dev], 75, axis=0) - np.nanpercentile(X[dev], 25, axis=0)
    iqr = np.where(iqr > 1e-9, iqr, 1.0)
    X = (X - med) / iqr
    return np.clip(X, -8, 8).astype(np.float32)


def main(mkt, model):
    t0 = time.time()
    F, L, sym, day, ts, dev, oos, dl, y = prep(mkt)
    n = len(F)
    rng = np.random.default_rng(7)
    if model == "kmeans":
        ti = [B.FN.index(f"tj{i}") for i in range(13)]
        tj = np.column_stack([F[:, t] for t in ti])
        mu = tj[dev].mean(0); sd = tj[dev].std(0) + 1e-9
        Z = np.clip((tj - mu) / sd, -6, 6)
        di = np.flatnonzero(dev)
        sub = di[rng.permutation(len(di))[:120000]]
        from sklearn.cluster import KMeans
        km = KMeans(n_clusters=8, n_init=4, random_state=7).fit(Z[sub])
        lab = km.predict(Z).astype(np.int8)
        np.save(PRE + f"{mkt.lower()}_kmeans.npy", lab)
        print(mkt, "kmeans done", np.bincount(lab), round(time.time() - t0, 1), flush=True)
        return
    X = standardize(F, dev)
    di = np.flatnonzero(dev)
    sub = di[rng.permutation(len(di))[:150000]]
    if model == "mlp":
        from sklearn.neural_network import MLPClassifier
        clf = MLPClassifier(hidden_layer_sizes=(32, 16), activation="relu", alpha=1e-3,
                            batch_size=1024, learning_rate_init=1e-3, max_iter=30,
                            early_stopping=False, random_state=7, verbose=False)
    else:
        from sklearn.ensemble import HistGradientBoostingClassifier
        clf = HistGradientBoostingClassifier(max_iter=250, learning_rate=0.06, max_leaf_nodes=31,
                                             min_samples_leaf=200, l2_regularization=1.0,
                                             early_stopping=False, random_state=7)
    clf.fit(X[sub], y[sub])
    sc = np.zeros(n, np.float32)
    for a in range(0, n, 200000):
        sc[a:a + 200000] = clf.predict_proba(X[a:a + 200000])[:, 1]
    np.save(PRE + f"{mkt.lower()}_{model}.npy", sc)
    from sklearn.metrics import roc_auc_score
    auc_oos = roc_auc_score(y[oos], sc[oos])
    auc_dev = roc_auc_score(y[dev], sc[dev])
    json.dump({"market": mkt, "model": model, "train_n": int(len(sub)), "auc_dev": round(float(auc_dev), 4),
               "auc_oos": round(float(auc_oos), 4), "base_rate_dev": round(float(y[dev].mean()), 4),
               "seconds": round(time.time() - t0, 1)},
              open(PRE + f"{mkt.lower()}_{model}_meta.json", "w"), indent=1)
    print(mkt, model, "AUC dev", round(auc_dev, 4), "oos", round(auc_oos, 4), "t", round(time.time() - t0, 1), flush=True)


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
