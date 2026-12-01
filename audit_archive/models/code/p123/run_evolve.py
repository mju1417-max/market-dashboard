#!/usr/bin/env python3
"""P123 1단계 — 시장별 Train(개발 전반)에서만 GP 진화. OOS는 이 단계에서 열지 않는다.

사용: python3 run_evolve.py KR --pop 300 --gens 30 --sub 150000
산출: research/.p123/evolve_{MK}.json (후보 수식·세대 로그·단일피처 대조)
"""
import argparse
import json
import sys
import time

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research/.p123")
import lib123 as L
import gp_symbolic as G

BASE = "<WORKSPACE>/research/.p123/"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("market", choices=list(L.MARKETS))
    ap.add_argument("--pop", type=int, default=300)
    ap.add_argument("--gens", type=int, default=30)
    ap.add_argument("--sub", type=int, default=150_000)
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--q", type=float, default=0.02)
    ap.add_argument("--topn", type=int, default=14)
    ap.add_argument("--tag", default="")
    ap.add_argument("--drop", default="", help="쉼표로 구분한 금지 피처(예: tod)")
    a = ap.parse_args()
    t0 = time.time()
    mk = a.market
    ctx = L.prep(mk)
    d, F, base, sp = ctx["d"], ctx["d"]["F"], ctx["base"], ctx["split"]
    ts, day = d["ts"], ctx["day"]
    H, TP = L.DESIGN
    z = ctx["nets"][(H, TP)]
    cost = ctx["cost"]

    dev1 = sp["dev1"] & base & z["ok"]
    rows_all = np.flatnonzero(dev1)
    rng = np.random.default_rng(a.seed)
    if len(rows_all) > a.sub:
        # 시간 순서를 유지한 균등 표본(앞뒤 구간이 모두 들어가게)
        k = len(rows_all) // a.sub + 1
        sample = rows_all[::k][:a.sub]
    else:
        sample = rows_all
    med, iqr = L.std_fit(F, rows_all)
    # 청크 표준화 후 표본행만 뽑는다(전체 복사 없이)
    X = np.empty((len(sample), F.shape[1]), np.float32)
    for s in range(0, len(F), L.CHUNK):
        e = min(s + L.CHUNK, len(F))
        lo = np.searchsorted(sample, s)
        hi = np.searchsorted(sample, e)
        if hi <= lo:
            continue
        xb = L.transform(F, med, iqr, s, e)
        X[lo:hi] = xb[sample[lo:hi] - s]

    net_s = np.where(z["ok"][sample], z["pay"][sample] - cost, np.nan)
    day_s = day[sample]
    # 날짜 평균은 개발 전반의 전체 유효행으로 계산(표본 편향 없이)
    okd = np.isfinite(z["pay"][rows_all])
    ud, inv = np.unique(day[rows_all][okd], return_inverse=True)
    dm = np.bincount(inv, weights=(z["pay"][rows_all][okd] - cost)) / np.maximum(np.bincount(inv), 1)
    daymean = {int(u): float(v) for u, v in zip(ud, dm)}
    dmb = np.array([daymean.get(int(x), np.nan) for x in day_s])
    excess = np.nan_to_num(net_s - dmb, nan=-1.0)  # 유효하지 않은 행은 최하위로
    valid = np.isfinite(net_s) & np.isfinite(dmb)

    print(f"[{mk}] dev1 rows={len(rows_all)} sample={len(sample)} feats={F.shape[1]} "
          f"split cut={sp['cut']} mid={sp['mid']}", flush=True)

    # ---- 단일 피처 대조(양방향 top-q 평균 excess): GP가 이걸 못 이기면 의미 없다
    singles = []
    for j, fname in enumerate(d["feats"]):
        col = X[:, j]
        v = np.where(valid, np.nan_to_num(col, nan=0.0), np.nan)
        if np.nanstd(v) < 1e-9:
            continue
        for sign in (1, -1):
            s = sign * v
            k = G.topk_mask(np.nan_to_num(s, nan=-1e30), a.q)
            singles.append(dict(feature=fname, sign=sign,
                                mean_excess=float(np.mean(excess[k])),
                                mean_net=float(np.nanmean(net_s[k]))))
    singles.sort(key=lambda r: -r["mean_excess"])
    print(f"  best single feature: {singles[0]}", flush=True)

    forbid = {d["feats"].index(f) for f in a.drop.split(",") if f}
    res = G.evolve(X, excess, pop_size=a.pop, gens=a.gens, seed=a.seed, q=a.q,
                   time_limit=None, log=lambda *x: print(*x, flush=True), forbid=forbid or None)
    feats = d["feats"]
    cands = []
    kept_vecs = []
    for expr, fit, tree in res["hall"]:
        s = np.asarray(G.ev(tree, [X[:, i] for i in range(X.shape[1])]), np.float32)
        if len(kept_vecs):
            cmax = max(abs(float(np.corrcoef(s, v)[0, 1])) if np.std(v) > 1e-9 else 0.0 for v in kept_vecs)
        else:
            cmax = 0.0
        if cmax > 0.97:
            continue
        k = G.topk_mask(np.nan_to_num(s, nan=-1e30), a.q)
        rk = np.argsort(np.argsort(s, kind="stable"), kind="stable") / max(len(s) - 1, 1)
        auc = float(np.corrcoef(rk, (net_s > 0).astype(float))[0, 1]) if np.std(rk) > 0 else None
        cands.append(dict(expr=expr if isinstance(expr, str) else G.to_str(tree, feats),
                          expr_raw=G.to_str(tree, feats), tree=repr(tree),
                          fit=float(fit), nodes=int(G.nodes(tree)), depth=int(G.depth(tree)),
                          vars=[feats[i] for i in sorted(G.vars_used(tree))],
                          top_mean_excess=float(np.mean(excess[k])),
                          top_mean_net=float(np.nanmean(net_s[k])),
                          top_win=float(np.nanmean((net_s[k] > 0).astype(float))),
                          max_corr_kept=float(cmax), corr_win=auc))
        kept_vecs.append(s)
        if len(cands) >= a.topn:
            break

    out = dict(market=mk, design=list(L.DESIGN), cost=cost, q=a.q,
               split=dict(cut=int(sp["cut"]), mid=int(sp["mid"]),
                          dev_span=[int(x) for x in sp["dev_span"]], oos_span=[int(x) for x in sp["oos_span"]]),
               dev1_rows=int(len(rows_all)), sample_rows=int(len(sample)),
               std=dict(med=med.tolist(), iqr=iqr.tolist()),
               evolve=dict(seconds=res["seconds"], gens=res["gens"], pop_size=res["pop_size"],
                           history=res["history"]),
               singles=singles[:12], candidates=cands,
               seconds=round(time.time() - t0, 1))
    L.jwrite(BASE + f"evolve_{mk}{a.tag}.json", out)   # trees are repr strings → json 안전
    print(f"[{mk}] top candidates:", flush=True)
    for c in cands[:8]:
        print(f"  fit={c['fit']:+.5f} n={c['nodes']} d={c['depth']} ex={c['top_mean_excess']:+.5f} "
              f"net={c['top_mean_net']:+.5f} | {c['expr_raw']}", flush=True)
    print(f"[{mk}] done {out['seconds']}s -> {BASE}evolve_{mk}{a.tag}.json", flush=True)


if __name__ == "__main__":
    main()
