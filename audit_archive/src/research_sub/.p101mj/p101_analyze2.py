#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""p101 — 균등표본 패널로 '방향(순수익)' 예측력과 구간별 실제 PnL 검정.

targets
  big : mfe60 ≥ 5%+비용        (크기/폭발 — 사용자가 요청한 사건)
  up  : ret60 - cost > 0       (방향)
  up1 : ret60 - cost > 1.0     (의미 있는 방향)
"""
from __future__ import annotations

import json
import os
import sys

import numpy as np
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import roc_auc_score

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)


def p(*a):
    print(*a, flush=True)


def wq(x, w, q):
    o = np.argsort(x)
    cw = np.cumsum(w[o])
    return np.interp(np.asarray(q) * cw[-1], cw, x[o])


def wmean(x, w):
    ok = np.isfinite(x)
    return float(np.sum(x[ok] * w[ok]) / max(np.sum(w[ok]), 1e-9))


def boot_ci(x, w, day, B=1500, seed=7):
    ud = np.unique(day)
    rng = np.random.default_rng(seed)
    idx = {d: np.flatnonzero(day == d) for d in ud}
    out = np.empty(B)
    for b in range(B):
        pick = rng.integers(0, len(ud), len(ud))
        ii = np.concatenate([idx[ud[j]] for j in pick])
        out[b] = np.sum(x[ii] * w[ii]) / max(np.sum(w[ii]), 1e-9)
    return [round(float(np.percentile(out, 2.5)), 3), round(float(np.percentile(out, 97.5)), 3)]


def main(mkt):
    z = np.load(os.path.join(HERE, f"panelu_{mkt}.npz"), allow_pickle=True)
    X, names = z["X"], [str(x) for x in z["names"]]
    day = z["day"]
    w = z["w"].astype(float)
    mfe60, ret60, ret240 = z["mfe60"], z["ret60"], z["ret240"]
    mae60, mfe240, mae240 = z["mae60"], z["mfe240"], z["mae240"]
    cost = 0.1999 if not mkt.startswith("KR") else 0.2999
    net60 = ret60 - cost
    ds = np.unique(day)
    is_end = ds[int(len(ds) * 0.55) - 1]
    oos_start = ds[int(len(ds) * 0.70)]
    IS, OOS = day <= is_end, day >= oos_start
    med = np.nanmedian(X[IS], axis=0)
    Xi = np.where(np.isfinite(X), X, med)
    nu = np.array([len(np.unique(Xi[IS][:, k][:20000])) for k in range(Xi.shape[1])])
    keep = nu > 2
    Xi = Xi[:, keep]
    names = [names[k] for k in range(len(names)) if keep[k]]
    res = dict(mkt=mkt, n=int(len(day)), is_end=int(is_end), oos_start=int(oos_start),
               base=dict(net60=round(wmean(net60[OOS], w[OOS]), 4),
                         up=round(wmean((net60[OOS] > 0).astype(float), w[OOS]), 5),
                         big=round(wmean((mfe60[OOS] >= 5 + cost).astype(float), w[OOS]), 5)),
               targets=[], uni=[])
    p(f"[{mkt}] n={len(day):,} IS={int(IS.sum()):,} OOS={int(OOS.sum()):,}  "
      f"OOS 기저: 60분순수익 {res['base']['net60']:+.3f}% · 상승률 {res['base']['up']:.3%} · +5% {res['base']['big']:.3%}")

    targets = {
        "big": (mfe60 >= 5 + cost).astype(float),
        "up": (net60 > 0).astype(float),
        "up1": (net60 > 1.0).astype(float),
    }
    for tname, y in targets.items():
        gbm = HistGradientBoostingClassifier(max_iter=250, max_depth=3, learning_rate=0.06,
                                             l2_regularization=1.0, min_samples_leaf=300,
                                             random_state=0, early_stopping=False)
        gbm.fit(Xi[IS], y[IS], sample_weight=w[IS])
        s_oos = gbm.predict_proba(Xi[OOS])[:, 1]
        auc_is = roc_auc_score(y[IS], gbm.predict_proba(Xi[IS])[:, 1], sample_weight=w[IS])
        auc_oos = roc_auc_score(y[OOS], s_oos, sample_weight=w[OOS])
        rows = []
        for nm, q in (("top5%", 0.95), ("top1%", 0.99), ("top0.2%", 0.998)):
            th = wq(s_oos, w[OOS], [q])[0]
            m = s_oos >= th
            n = int(m.sum())
            if n < 20:
                continue
            ww = w[OOS][m]
            rows.append(dict(b=nm, n=n, net=round(wmean(net60[OOS][m], ww), 3),
                             ci=boot_ci(net60[OOS][m], ww, day[OOS][m]),
                             up=round(wmean(y[OOS][m], ww), 4),
                             mfe=round(wmean(mfe60[OOS][m], ww), 3),
                             mae=round(wmean(mae60[OOS][m], ww), 3),
                             net240=round(wmean(ret240[OOS][m] - cost, ww), 3),
                             mfe240=round(wmean(mfe240[OOS][m], ww), 3),
                             mae240=round(wmean(mae240[OOS][m], ww), 3),
                             base_lift=round(wmean(y[OOS][m], ww) / max(wmean(y[OOS], w[OOS]), 1e-9), 2)))
        res["targets"].append(dict(t=tname, auc_is=round(float(auc_is), 4),
                                   auc_oos=round(float(auc_oos), 4), buckets=rows))
        p(f"  [{tname}] IS AUC {auc_is:.4f} OOS AUC {auc_oos:.4f}")
        for r in rows:
            p(f"     {r['b']:>8} n={r['n']:>6,} 사건률 {r['up']:.3%}(x{r['base_lift']:.2f}) "
              f"60분순수익 {r['net']:+.3f}% CI{r['ci']} MFE {r['mfe']:.2f}% MAE {r['mae']:.2f}% | "
              f"240분 {r['net240']:+.3f}% MFE {r['mfe240']:.2f}% MAE {r['mae240']:.2f}%")

    # 단변량: 순수익 기준 상·하위 5% 실제 PnL
    uni = []
    for k, nm in enumerate(names):
        x = X[:, k]
        ok = np.isfinite(x)
        xi, ni, wi = x[ok & IS], net60[ok & IS], w[ok & IS]
        if len(xi) < 20000 or np.nanstd(xi) == 0:
            continue
        auc = roc_auc_score((ni > 0).astype(float), xi, sample_weight=wi)
        q = wq(xi, wi, [0.05, 0.95])
        hi = (x >= q[1]) & ok
        lo = (x <= q[0]) & ok
        uni.append(dict(f=nm, auc_up=round(float(auc), 4),
                        hi_net=round(wmean(net60[hi & OOS], w[hi & OOS]), 3) if (hi & OOS).sum() > 100 else None,
                        lo_net=round(wmean(net60[lo & OOS], w[lo & OOS]), 3) if (lo & OOS).sum() > 100 else None,
                        hi_up=round(wmean((net60[hi & OOS] > 0).astype(float), w[hi & OOS]), 4) if (hi & OOS).sum() > 100 else None,
                        p95=round(float(q[1]), 4), p5=round(float(q[0]), 4)))
    uni.sort(key=lambda d: -(d["hi_net"] if d["hi_net"] is not None else -9))
    res["uni"] = uni
    p("\n  ── 단변량(상위5% 구간 OOS 순수익) 상위 10 ──")
    for d in uni[:10]:
        p(f"   {d['f']:>12} AUC(상승) {d['auc_up']:.3f}  상위5%> {d['p95']:.3g} → 순수익 {d['hi_net']}% "
          f"(상승률 {d['hi_up']})  하위5% {d['lo_net']}%")
    p("  ── 최하위 5 ──")
    for d in uni[-5:]:
        p(f"   {d['f']:>12} AUC(상승) {d['auc_up']:.3f}  상위5% → {d['hi_net']}%  하위5% → {d['lo_net']}%")
    json.dump(res, open(os.path.join(HERE, f"analysisu_{mkt}.json"), "w"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "UP90")
