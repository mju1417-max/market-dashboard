#!/usr/bin/env python3
"""P123 4단계 — 시간순 Walk-Forward 재진화 검증.

OOS를 3개 연속 블록으로 나누고, 각 블록은 **그 블록 시작 이전 데이터로만** 진화한
GP 공식이 채점한다(엠바고 72h). 즉 매 블록마다 '다시 발굴 → 그다음 구간에 적용'이다.
이것이 지속 자가발전이 실제로 벌 수 있는지에 대한 가장 정직한 모의실험이다.

사용: python3 wf123.py KR
출력: research/.p123/wf_{MK}.json
"""
import argparse
import json
import sys
import time

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research/.p123")
import lib123 as L
import gp_symbolic as G
import lib120 as P

BASE = "<WORKSPACE>/research/.p123/"
EMBARGO = 72 * 3600


def build_X(F, med, iqr, rows):
    X = np.empty((len(rows), F.shape[1]), np.float32)
    for s in range(0, len(F), L.CHUNK):
        e = min(s + L.CHUNK, len(F))
        lo, hi = np.searchsorted(rows, s), np.searchsorted(rows, e)
        if hi <= lo:
            continue
        xb = L.transform(F, med, iqr, s, e)
        X[lo:hi] = xb[rows[lo:hi] - s]
    return X


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("market", choices=list(L.MARKETS))
    ap.add_argument("--pop", type=int, default=220)
    ap.add_argument("--gens", type=int, default=22)
    ap.add_argument("--sub", type=int, default=110_000)
    a = ap.parse_args()
    t0 = time.time()
    mk = a.market
    ctx = L.prep(mk)
    d, F, base, fill, day = ctx["d"], ctx["d"]["F"], ctx["base"], ctx["fill"], ctx["day"]
    ts = d["ts"]
    sp = ctx["split"]
    H, TP = L.DESIGN
    z = ctx["nets"][(H, TP)]
    cost = ctx["cost"]
    feats = d["feats"]

    t_lo, t_hi = int(sp["cut"]), int(ts.max())
    edges = [int(t_lo + (t_hi - t_lo) * f) for f in (0.0, 1 / 3, 2 / 3, 1.0)]
    folds = []
    for k in range(3):
        tr_end = edges[k] - EMBARGO
        tr = (ts < tr_end) & base & z["ok"]
        te = (ts >= edges[k]) & (ts < edges[k + 1] + (1 if k == 2 else 0)) & base & fill
        rows_tr = np.flatnonzero(tr)
        if len(rows_tr) < 50_000:
            folds.append(dict(fold=k, skipped="insufficient_train", n=int(len(rows_tr))))
            continue
        kstep = len(rows_tr) // a.sub + 1
        sample = rows_tr[::kstep][:a.sub]
        med, iqr = L.std_fit(F, rows_tr)
        X = build_X(F, med, iqr, sample)
        net_s = z["pay"][sample] - cost
        okd = np.isfinite(z["pay"][rows_tr])
        ud, inv = np.unique(day[rows_tr][okd], return_inverse=True)
        dmv = np.bincount(inv, weights=(z["pay"][rows_tr][okd] - cost)) / np.maximum(np.bincount(inv), 1)
        daymean = {int(u): float(v) for u, v in zip(ud, dmv)}
        dmb = np.array([daymean.get(int(x), np.nan) for x in day[sample]])
        excess = np.nan_to_num(net_s - dmb, nan=-1.0)

        ev = G.evolve(X, excess, pop_size=a.pop, gens=a.gens, seed=7 + k, log=lambda *x: None)
        expr, fit, tree = ev["hall"][0]
        expr = G.to_str(tree, feats)
        sec_per_gen = float(np.median([h["sec"] for h in ev["history"]]))
        # 공식 고정 → p 선택은 train 안에서만(전반/후반 최솟값)
        sc = L.score_all(F, med, iqr, tree, G.ev)
        rank = L.rank_all(sc, day, base & np.isfinite(sc))
        tmid = int(rows_tr.mean()) if False else int(np.median(ts[rows_tr]))
        devs = {}
        for p in L.PS:
            m = L.select_mask(rank, p, base, fill)
            r1 = L.eval_sel(ctx, m & tr & (ts < tmid), H, TP)
            r2 = L.eval_sel(ctx, m & tr & (ts >= tmid), H, TP)
            s1, s2 = P.summ(r1["net"], r1["day"]), P.summ(r2["net"], r2["day"])
            devs[p] = dict(train_early=dict(n=s1.get("n"), mean=s1.get("mean")),
                           train_late=dict(n=s2.get("n"), mean=s2.get("mean")))
        pick = max(L.PS, key=lambda p: min(devs[p]["train_early"]["mean"] if devs[p]["train_early"]["n"] >= 60 else -9,
                                           devs[p]["train_late"]["mean"] if devs[p]["train_late"]["n"] >= 60 else -9))
        m = L.select_mask(rank, pick, base, fill) & (ts >= edges[k]) & (ts < edges[k + 1] + (1 if k == 2 else 0))
        r = L.eval_sel(ctx, m, H, TP)
        s = P.summ(r["net"], r["day"])
        port = P.portfolio5(r["day"], r["exit_ts"] // 86400, r["net"],
                            np.nan_to_num(F[r["idx"], feats.index("d_liq20")], nan=0.0)) if s.get("n", 0) > 5 else None
        folds.append(dict(fold=k, train_rows=int(len(rows_tr)), sample=int(len(sample)),
                          train_from=str(np.datetime64(int(ts[rows_tr].min()), "h")),
                          train_to=str(np.datetime64(int(tr_end), "h")),
                          test_from=str(np.datetime64(int(edges[k]), "h")),
                          test_to=str(np.datetime64(int(edges[k + 1]), "h")),
                          expr=expr, tree=repr(tree), nodes=int(G.nodes(tree)), fit=float(fit),
                          sec_per_gen=round(sec_per_gen, 3), evolve_sec=ev["seconds"],
                          p=pick, dev=devs,
                          test=dict(n=s.get("n"), mean=s.get("mean"), ci_lo=s.get("ci_lo"), ci_hi=s.get("ci_hi"),
                                    win=s.get("win_rate"), ex5=s.get("mean_ex_top5"),
                                    port=(port or {}).get("ret"))))
        print(f"  fold{k} {expr[:70]} | p{pick} train≈{devs[pick]['train_late']['mean']:+.4f} "
              f"| TEST n={s.get('n')} mean={(s.get('mean') or 0):+.4f} "
              f"CI[{(s.get('ci_lo') or 0):+.4f})] port={((port or {}).get('ret') or 0):+.1%}", flush=True)

    good = [f for f in folds if "test" in f and f["test"]["n"] > 0]
    out = dict(market=mk, design=list(L.DESIGN), cost=cost, folds=folds,
               folds_positive=int(sum(1 for f in good if (f["test"]["mean"] or -1) > 0)),
               folds_total=len(good),
               mean_test=float(np.mean([f["test"]["mean"] for f in good])) if good else None,
               sec_per_gen_median=float(np.median([f["sec_per_gen"] for f in good])) if good else None,
               seconds=round(time.time() - t0, 1))
    L.jwrite(BASE + f"wf_{mk}.json", out)
    print(f"[{mk}] WF folds +{out['folds_positive']}/{out['folds_total']} "
          f"mean={out['mean_test']} sec/gen={out['sec_per_gen_median']} total={out['seconds']}s", flush=True)


if __name__ == "__main__":
    main()
