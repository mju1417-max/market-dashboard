#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""p101 — 역추적 상위 상태(top score)에 대한 경로 기반 TP/SL·세션 검증.

모델은 분석 스크립트와 동일(균등표본 패널, IS 학습 → OOS 점수).
각 신호는 t+5 지연 진입, TP/SL/시간청산을 실제 1분봉 경로로 판정.
"""
from __future__ import annotations

import json
import os
import sys

import numpy as np
from sklearn.ensemble import HistGradientBoostingClassifier

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import p101_core as C  # noqa: E402

TPSL = [(1.0, 0.5), (1.5, 0.75), (2.0, 1.0), (3.0, 1.5), (5.0, 1.5), (5.0, 2.5)]


def p(*a):
    print(*a, flush=True)


def wmean(x, w):
    ok = np.isfinite(x)
    return float(np.sum(x[ok] * w[ok]) / max(np.sum(w[ok]), 1e-9))


def main(mkt="UP90", target="big", topq=0.99):
    z = np.load(os.path.join(HERE, f"panelu_{mkt}.npz"), allow_pickle=True)
    X, names = z["X"], [str(x) for x in z["names"]]
    day, w = z["day"], z["w"].astype(float)
    mfe60, ret60 = z["mfe60"], z["ret60"]
    R, Cs = z["R"], z["C"]
    cost = C.SPEC[mkt]["cost"]
    ds = np.unique(day)
    is_end = ds[int(len(ds) * 0.55) - 1]
    oos_start = ds[int(len(ds) * 0.70)]
    IS, OOS = day <= is_end, day >= oos_start
    med = np.nanmedian(X[IS], axis=0)
    Xi = np.where(np.isfinite(X), X, med)
    nu = np.array([len(np.unique(Xi[IS][:, k][:20000])) for k in range(Xi.shape[1])])
    Xi = Xi[:, nu > 2]
    y = (mfe60 >= 5 + cost).astype(float) if target == "big" else (ret60 - cost > 0).astype(float)
    gbm = HistGradientBoostingClassifier(max_iter=250, max_depth=3, learning_rate=0.06,
                                         l2_regularization=1.0, min_samples_leaf=300,
                                         random_state=0, early_stopping=False)
    gbm.fit(Xi[IS], y[IS], sample_weight=w[IS])
    s = gbm.predict_proba(Xi)[:, 1]
    thr = np.quantile(s[OOS], topq)
    sel = OOS & (s >= thr)
    p(f"[{mkt}/{target}] OOS 상위 {1-topq:.1%} 신호 {int(sel.sum()):,}건 (전체 표본)")

    g = C.load(mkt)
    P = g.P.reshape(-1, g.S)
    Hh, Ll = g.H.reshape(-1, g.S), g.L.reshape(-1, g.S)
    K = g.K.reshape(-1, g.S)
    NS, T = g.NS, P.shape[0]

    idx = np.flatnonzero(sel)
    rows = R[idx]
    syms = Cs[idx]
    keep_ev = []
    for r, s_ in zip(rows, syms):
        d0 = r // NS
        e = -1
        for k in range(4):
            rr = r + 5 + k
            if rr // NS != d0 and not g.cross_day:
                break
            if K[min(rr, T - 1), s_]:
                e = min(rr, T - 1)
                break
        if e < 0 or not np.isfinite(P[e, s_]) or P[e, s_] <= 0:
            continue
        keep_ev.append((e, int(s_), int(d0)))
    p(f"  체결 가능 {len(keep_ev):,}건")
    if not keep_ev:
        return

    res = {}
    for tp, sl in TPSL:
        vals = []
        for e, s_, d0 in keep_ev:
            ep = P[e, s_]
            out = None
            for k in range(1, 61):
                rr = e + k
                if rr >= T or (not g.cross_day and rr // NS != d0):
                    break
                if np.isfinite(Hh[rr, s_]) and Hh[rr, s_] >= ep * (1 + tp / 100):
                    out = tp
                    break
                if np.isfinite(Ll[rr, s_]) and Ll[rr, s_] <= ep * (1 - sl / 100):
                    out = -sl
                    break
            if out is None:
                rr = min(e + 60, T - 1)
                if not g.cross_day and rr // NS != d0:
                    vals.append(np.nan)
                    continue
                out = (P[rr, s_] / ep - 1.0) * 100.0
            vals.append(out - cost)
        v = np.array(vals, float)
        ok = np.isfinite(v)
        res[f"tp{tp:g}_sl{sl:g}"] = dict(n=int(ok.sum()), mean=round(float(v[ok].mean()), 3),
                                        win=round(float((v[ok] > 0).mean()), 4),
                                        sd=round(float(v[ok].std()), 3))
        p(f"  TP {tp:g}% / SL {sl:g}% → 순평균 {res[f'tp{tp:g}_sl{sl:g}']['mean']:+.3f}% "
          f"승률 {res[f'tp{tp:g}_sl{sl:g}']['win']:.1%} (n={ok.sum():,})")

    # 세션·시간대 분해(60분 고정보유)
    ts = np.array([e for e, _, _ in keep_ev], np.int64)
    ss = np.array([s_ for _, s_, _ in keep_ev], np.int64)
    dd = ts // NS
    tod = ts % NS
    net = []
    for e, s_, d0 in keep_ev:
        rr = e + 60
        if rr >= T or (not g.cross_day and rr // NS != d0):
            net.append(np.nan)
        else:
            net.append((P[rr, s_] / P[e, s_] - 1.0) * 100.0 - cost)
    net = np.array(net)
    sid = C.session_id(g)
    sidv = sid[dd, tod]
    p("  ── 세션별 60분 순수익 ──")
    bys = {}
    rng = np.random.default_rng(3)
    for i, nm in enumerate(g.sess_names):
        m = sidv == i
        if m.sum() < 20:
            continue
        ddv = dd[m]
        vv = net[m]
        ud = np.unique(ddv)
        bs = []
        idxd = {u: np.flatnonzero(ddv == u) for u in ud}
        for _ in range(2000):
            pick = rng.integers(0, len(ud), len(ud))
            ii = np.concatenate([idxd[ud[j]] for j in pick])
            bs.append(np.nanmean(vv[ii]))
        bs = np.array(bs)
        bys[nm] = dict(n=int(m.sum()), net=round(float(np.nanmean(net[m])), 3),
                       win=round(float(np.nanmean(net[m] > 0)), 4),
                       ci=[round(float(np.percentile(bs, 2.5)), 3), round(float(np.percentile(bs, 97.5)), 3)],
                       days=int(len(ud)))
        p(f"   {nm:>8} n={m.sum():>5,} {bys[nm]['net']:+.3f}% 승률 {bys[nm]['win']:.1%} "
          f"CI{bys[nm]['ci']} ({bys[nm]['days']}일)")
    json.dump(dict(mkt=mkt, target=target, topq=topq, n=int(sel.sum()), tpsl=res, by_session=bys),
              open(os.path.join(HERE, f"path_{mkt}_{target}.json"), "w"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "UP90",
         sys.argv[2] if len(sys.argv) > 2 else "big",
         float(sys.argv[3]) if len(sys.argv) > 3 else 0.99)
