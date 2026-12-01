#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""p101 — 패널 분석: 단변량 분리 → 트리 규칙 역추출 → GBM → 시간순 OOS 평가.

출력: analysis_{mkt}.json + 콘솔 표
"""
from __future__ import annotations

import json
import os
import sys

import numpy as np
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import roc_auc_score
from sklearn.tree import DecisionTreeClassifier

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)


def p(*a):
    print(*a, flush=True)


def wq(x, w, q):
    o = np.argsort(x)
    cw = np.cumsum(w[o])
    return np.interp(np.asarray(q) * cw[-1], cw, x[o])


def wmean(x, w):
    return float(np.sum(x * w) / max(np.sum(w), 1e-9))


def boot_ci(x, w, day, B=2000, seed=7):
    ud = np.unique(day)
    rng = np.random.default_rng(seed)
    idx = {d: np.flatnonzero(day == d) for d in ud}
    out = np.empty(B)
    for b in range(B):
        pick = rng.integers(0, len(ud), len(ud))
        ii = np.concatenate([idx[ud[j]] for j in pick])
        out[b] = np.sum(x[ii] * w[ii]) / max(np.sum(w[ii]), 1e-9)
    return [float(np.percentile(out, 2.5)), float(np.percentile(out, 97.5))]


def main(mkt):
    z = np.load(os.path.join(HERE, f"panel_{mkt}.npz"), allow_pickle=True)
    X, names = z["X"], [str(x) for x in z["names"]]
    y, w, day = z["y"].astype(float), z["w"].astype(float), z["day"]
    R, C = z["R"], z["C"]
    ret60, mfe60, mae60 = z["ret60"], z["mfe60"], z["mae60"]
    import p101_core as CC
    cost = float(CC.SPEC[mkt]["cost"])
    ndays = len(np.unique(day))
    dsorted = np.unique(day)
    is_end = dsorted[int(len(dsorted) * 0.55) - 1]
    oos_start = dsorted[int(len(dsorted) * 0.70)]
    IS = day <= is_end
    OOS = day >= oos_start
    p(f"[{mkt}] n={len(y):,} IS={int(IS.sum()):,} OOS={int(OOS.sum()):,} "
      f"일 {len(dsorted)} (IS≤{is_end}, OOS≥{oos_start})")
    base_is = wmean(y[IS], w[IS])
    base_oos = wmean(y[OOS], w[OOS])
    p(f"  기저율 IS {base_is:.4%} OOS {base_oos:.4%}")

    res = dict(mkt=mkt, n=int(len(y)), is_n=int(IS.sum()), oos_n=int(OOS.sum()),
               days=int(len(dsorted)), is_end=int(is_end), oos_start=int(oos_start),
               base_is=round(base_is, 6), base_oos=round(base_oos, 6), uni=[], tree=None,
               gbm=None, note="")

    # ── 단변량: 가중 AUC + 상/하위 10% 사건률
    uni = []
    for k, nm in enumerate(names):
        x = X[:, k]
        ok = np.isfinite(x)
        xi, yi, wi = x[ok & IS], y[ok & IS], w[ok & IS]
        if len(xi) < 5000 or np.nanstd(xi) == 0:
            continue
        auc = roc_auc_score(yi, xi, sample_weight=wi)
        qs = wq(xi, wi, [0.1, 0.9])
        lo = wmean(yi[xi <= qs[0]], wi[xi <= qs[0]])
        hi = wmean(yi[xi >= qs[1]], wi[xi >= qs[1]])
        uni.append(dict(f=nm, auc=round(float(auc), 4), hi=round(hi, 5), lo=round(lo, 5),
                        lift_hi=round(hi / max(base_is, 1e-9), 2),
                        lift_lo=round(lo / max(base_is, 1e-9), 2),
                        p10=round(float(qs[0]), 4), p90=round(float(qs[1]), 4)))
    uni.sort(key=lambda d: -abs(d["auc"] - 0.5))
    res["uni"] = uni
    p("\n  ── 단변량 상위 12 (IS) ──")
    for d in uni[:12]:
        p(f"  {d['f']:>12} AUC {d['auc']:.3f}  상위10% 사건률 {d['hi']:.3%}(x{d['lift_hi']:.1f})"
          f"  하위10% {d['lo']:.3%}  (p10={d['p10']}, p90={d['p90']})")

    # ── 트리(깊이 3) 규칙 역추출
    med = np.nanmedian(X[IS], axis=0)
    Xi = np.where(np.isfinite(X), X, med)
    nu = np.array([len(np.unique(Xi[IS][:, k][:20000])) for k in range(Xi.shape[1])])
    keep = nu > 2
    if not keep.all():
        p(f"  상수/이진 열 제외: {[names[k] for k in range(len(names)) if not keep[k]]}")
        Xi = Xi[:, keep]
        names = [names[k] for k in range(len(names)) if keep[k]]
    tr = DecisionTreeClassifier(max_depth=3, min_samples_leaf=max(300, int(0.01 * IS.sum())),
                                random_state=0)
    tr.fit(Xi[IS], y[IS], sample_weight=w[IS])
    rule = extract_rules(tr, names)
    oos_sc = apply_rule(rule, Xi[OOS])
    prec_oos = wmean(y[OOS][oos_sc], w[OOS][oos_sc]) if oos_sc.any() else float("nan")
    cov_oos = float(w[OOS][oos_sc].sum() / w[OOS].sum())
    res["tree"] = dict(rules=rule, oos_cov=round(cov_oos, 5), oos_prec=round(prec_oos, 5),
                       oos_lift=round(prec_oos / max(base_oos, 1e-9), 2),
                       oos_ret=round(wmean(ret60[OOS][oos_sc], w[OOS][oos_sc]), 4) if oos_sc.any() else None,
                       oos_mfe=round(wmean(mfe60[OOS][oos_sc], w[OOS][oos_sc]), 4) if oos_sc.any() else None)
    p("\n  ── 트리 규칙(깊이3) ──")
    for r in rule:
        p(f"   if {r['f']} {r['op']} {r['th']:.4g}")
    p(f"   → OOS 커버리지 {cov_oos:.3%} 정밀도 {prec_oos:.3%} (기저 {base_oos:.3%}, "
      f"x{prec_oos/max(base_oos,1e-9):.1f}) 60분순수익 {res['tree']['oos_ret']}%")

    # ── GBM
    gbm = HistGradientBoostingClassifier(max_iter=200, max_depth=3, learning_rate=0.07,
                                         l2_regularization=1.0, min_samples_leaf=400,
                                         random_state=0, early_stopping=False)
    gbm.fit(Xi[IS], y[IS], sample_weight=w[IS])
    s_is = gbm.predict_proba(Xi[IS])[:, 1]
    s_oos = gbm.predict_proba(Xi[OOS])[:, 1]
    auc_is = roc_auc_score(y[IS], s_is, sample_weight=w[IS])
    auc_oos = roc_auc_score(y[OOS], s_oos, sample_weight=w[OOS])
    p(f"\n  ── GBM ── IS AUC {auc_is:.4f} · OOS AUC {auc_oos:.4f}")
    # 점수 상위 구간별
    qs = wq(s_oos, w[OOS], [0.9, 0.99, 0.999])
    buckets = []
    for nm, lo in (("top10%", qs[0]), ("top1%", qs[1]), ("top0.1%", qs[2])):
        s = s_oos >= lo
        if not s.any():
            continue
        ww = w[OOS][s]
        buckets.append(dict(b=nm, n=int(s.sum()), wcov=round(float(ww.sum() / w[OOS].sum()), 5),
                            prec=round(wmean(y[OOS][s], ww), 5),
                            lift=round(wmean(y[OOS][s], ww) / max(base_oos, 1e-9), 2),
                            ret=round(wmean(ret60[OOS][s], ww) - cost, 3),
                            mfe=round(wmean(mfe60[OOS][s], ww), 3),
                            ci=[round(v, 3) for v in boot_ci(ret60[OOS][s] - cost, ww, day[OOS][s])]))
    for b in buckets:
        p(f"   {b['b']:>7} n={b['n']:,} 사건률 {b['prec']:.3%}(x{b['lift']:.1f}) "
          f"60분순수익 {b['ret']:+.3f}% CI[{b['ci'][0]:+.2f},{b['ci'][1]:+.2f}]")
    res["gbm"] = dict(auc_is=round(float(auc_is), 4), auc_oos=round(float(auc_oos), 4),
                      top=buckets)

    # ── IS 최고 분리 특성으로 단순 규칙 1~2개 조합 탐색(IS에서만 채택)
    res["combo"] = combo_search(X, y, w, day, ret60, mfe60, names, IS, OOS, base_oos, cost)
    json.dump(res, open(os.path.join(HERE, f"analysis_{mkt}.json"), "w"), ensure_ascii=False, indent=1)
    p(f"\n저장: analysis_{mkt}.json")


def extract_rules(tree, names, max_depth=3):
    """정밀도가 가장 높은 리프까지의 경로를 조건 리스트로."""
    t = tree.tree_
    best, best_score = None, -1
    stack = [(0, [])]
    while stack:
        node, path = stack.pop()
        if t.children_left[node] == -1:
            n = t.n_node_samples[node]
            val = t.value[node][0]
            prec = val[1] / max(val.sum(), 1)
            score = prec * np.sqrt(n) if n > 300 else 0
            if n > 300 and score > best_score:
                best_score, best = score, path
            continue
        kk = int(t.feature[node]); f = names[kk]
        th = t.threshold[node]
        stack.append((t.children_left[node], path + [dict(f=f, k=kk, op="<=", th=float(th))]))
        stack.append((t.children_right[node], path + [dict(f=f, k=kk, op=">", th=float(th))]))
    return best or []


def apply_rule(rule, X):
    m = np.ones(X.shape[0], bool)
    for r in rule:
        k = r["k"]
        m &= (X[:, k] <= r["th"]) if r["op"] == "<=" else (X[:, k] > r["th"])
    return m


def combo_search(X, y, w, day, ret60, mfe60, names, IS, OOS, base_oos, cost, topk=6):
    """IS 상위 특성의 1개·2개 임계 조합을 IS에서 평가해 OOS로 넘긴다(다중검정 명시)."""
    xi, yi, wi = X[IS], y[IS], w[IS]
    base_is = wmean(yi, wi)
    # 단변량 AUC 상위
    scored = []
    for k, nm in enumerate(names):
        x = xi[:, k]
        ok = np.isfinite(x)
        if ok.sum() < 5000 or np.nanstd(x[ok]) == 0:
            continue
        a = roc_auc_score(yi[ok], x[ok], sample_weight=wi[ok])
        scored.append((abs(a - 0.5), k, a))
    scored.sort(reverse=True)
    cands = []
    for _, k, a in scored[:topk]:
        x = xi[:, k]
        for q in (0.5, 0.7, 0.8, 0.9, 0.95):
            th = wq(x[np.isfinite(x)], wi[np.isfinite(x)], [q])[0]
            for op in ("<=", ">"):
                m = (x <= th) if op == "<=" else (x > th)
                m &= np.isfinite(x)
                cov = w[IS][m].sum() / wi.sum()
                if cov < 0.01 or cov > 0.5:
                    continue
                prec = wmean(yi[m], wi[m])
                cands.append(dict(k=k, f=names[k], op=op, th=float(th), cov=float(cov),
                                  prec=float(prec), lift=float(prec / max(base_is, 1e-9)),
                                  score=float((prec - base_is) * np.sqrt(cov))))
    cands.sort(key=lambda d: -d["score"])
    # 2개 조합
    pairs = []
    top = cands[:12]
    for a_ in range(len(top)):
        for b_ in range(a_ + 1, len(top)):
            A, B = top[a_], top[b_]
            mA = (xi[:, A["k"]] <= A["th"]) if A["op"] == "<=" else (xi[:, A["k"]] > A["th"])
            mB = (xi[:, B["k"]] <= B["th"]) if B["op"] == "<=" else (xi[:, B["k"]] > B["th"])
            m = mA & mB & np.isfinite(xi[:, A["k"]]) & np.isfinite(xi[:, B["k"]])
            cov = w[IS][m].sum() / wi.sum()
            if cov < 0.005:
                continue
            prec = wmean(yi[m], wi[m])
            pairs.append((float((prec - base_is) * np.sqrt(cov)), A, B, float(cov), float(prec)))
    pairs.sort(key=lambda x: -x[0])
    out = []
    for sc, A, B, cov, prec in pairs[:6]:
        mA = (X[:, A["k"]] <= A["th"]) if A["op"] == "<=" else (X[:, A["k"]] > A["th"])
        mB = (X[:, B["k"]] <= B["th"]) if B["op"] == ">" else (X[:, B["k"]] > B["th"])
        m = mA & mB
        mi = m & IS
        mo = m & OOS
        po = wmean(y[mo], w[mo]) if mo.any() else float("nan")
        ro = wmean(ret60[mo], w[mo]) - cost if mo.any() else float("nan")
        out.append(dict(rule=f"{A['f']} {A['op']} {A['th']:.4g} AND {B['f']} {B['op']} {B['th']:.4g}",
                        is_cov=round(cov, 5), is_prec=round(prec, 5), is_lift=round(prec / max(base_is, 1e-9), 2),
                        is_ret=round(wmean(ret60[mi], w[mi]) - cost, 3),
                        is_n=int(mi.sum()), oos_n=int(mo.sum()),
                        oos_cov=round(float(w[mo].sum() / w[OOS].sum()), 5) if mo.any() else 0,
                        oos_prec=round(po, 5), oos_lift=round(po / max(base_oos, 1e-9), 2),
                        oos_ret=round(ro, 3),
                        oos_ci=[round(v, 3) for v in boot_ci(ret60[mo] - cost, w[mo], day[mo])] if mo.sum() > 30 else None))
    return dict(tested=len(cands) + len(pairs), best=out)


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "UP90")
