#!/usr/bin/env python3
"""P118 5단계 — 후보 공식 파라미터 민감도·시장 전이 검정.

규칙이 '칼날 위'에서만 맞는지, 임계값 주변에서도 유지되는지, 다른 시장에도 통하는지 확인.
"""
import itertools
import json
import sys

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research/.p118")
import lib118 as L
import mine as M

F = M.F


def mask(Fm, conds):
    m = np.ones(len(Fm), bool)
    for f, op, th in conds:
        col = Fm[:, F[f]]
        m &= np.isfinite(col) & ((col <= th) if op == "<=" else (col >= th))
    return m


def evaluate(mk, conds, H, TP):
    z = np.load(L.BASE + f"feat_{mk}.npz")
    Fm, E, HI, LO, CL, OP = z["F"], z["E"], z["HI"], z["LO"], z["CL"], z["OP"]
    day, sym = z["day"], z["sym"]
    dv, d1, d2, ov, split, mid = M.split_masks(day)
    gross, eks, valid, hit = L.outcomes(E, HI, LO, CL, OP, H, TP, None)
    net = gross - L.COST[mk]
    m = mask(Fm, conds) & valid & np.isfinite(gross)
    o = M.stats(m & ov, net, hit, day, eks, sym)
    return dict(d1=M.stats(m & d1, net, hit, day, eks, sym),
                d2=M.stats(m & d2, net, hit, day, eks, sym), ob=o)


def grid_drop_gap():
    rows = []
    for mk in ("UP", "KR", "US"):
        for a, b, c in itertools.product((-0.05, -0.075, -0.10), (-0.05, -0.03, 0.0), (0.005, 0.01, 0.02)):
            conds = [("r5", "<=", a), ("rs5", ">=", b), ("gap1", ">=", c)]
            for (H, TP) in ((5, 0.05), (10, 0.05)):
                e = evaluate(mk, conds, H, TP)
                o = e["ob"]
                rows.append(dict(mk=mk, a=a, b=b, c=c, H=H, TP=TP, d1=e["d1"].get("mean"),
                                 d2=e["d2"].get("mean"), n=o.get("n"), mean=o.get("mean"),
                                 ci_lo=o.get("ci_lo"), win=o.get("win_rate"),
                                 ex5=o.get("mean_ex_top5"), days=None))
    return rows


def grid_brk():
    rows = []
    for mk in ("UP", "KR", "US"):
        for h, v, idxup in itertools.product((-0.005, -0.03), (1.2, 1.6, 2.0), (False, True)):
            conds = [("hh60", ">=", h), ("vratio5", ">=", v), ("c_ma20", ">", 0.0)]
            if idxup:
                conds.append(("idx_ma60", ">", 0.0))
            for (H, TP) in ((5, 0.05), (10, 0.05)):
                e = evaluate(mk, conds, H, TP)
                o = e["ob"]
                rows.append(dict(mk=mk, h=h, v=v, idxup=idxup, H=H, TP=TP, d1=e["d1"].get("mean"),
                                 d2=e["d2"].get("mean"), n=o.get("n"), mean=o.get("mean"),
                                 ci_lo=o.get("ci_lo"), win=o.get("win_rate"), ex5=o.get("mean_ex_top5")))
    return rows


def grid_rs():
    rows = []
    for mk in ("UP", "KR", "US"):
        for r, p, idxup in itertools.product((0.10, 0.20), (-0.02, -0.05), (False, True)):
            conds = [("rs20", ">=", r), ("c_ma60", ">", 0.0), ("ma20_ma60", ">", 0.0),
                     ("r3", "<=", p), ("r3", ">=", -0.12)]
            if idxup:
                conds.append(("idx_ma60", ">", 0.0))
            for (H, TP) in ((5, 0.05), (10, 0.05)):
                e = evaluate(mk, conds, H, TP)
                o = e["ob"]
                rows.append(dict(mk=mk, r=r, p=p, idxup=idxup, H=H, TP=TP, d1=e["d1"].get("mean"),
                                 d2=e["d2"].get("mean"), n=o.get("n"), mean=o.get("mean"),
                                 ci_lo=o.get("ci_lo"), win=o.get("win_rate"), ex5=o.get("mean_ex_top5")))
    return rows


if __name__ == "__main__":
    res = dict(drop_gap=grid_drop_gap(), brk=grid_brk(), rs=grid_rs())
    json.dump(res, open(L.BASE + "sensitivity.json", "w"), ensure_ascii=False, indent=1, default=float)
    for fam in res:
        print("==", fam)
        for r in res[fam]:
            if r["H"] != 5:
                continue
            print(f"  {r['mk']} " + " ".join(f"{k}={r[k]}" for k in r if k not in ("mk", "H", "TP", "d1", "d2", "n", "mean", "ci_lo", "win", "ex5", "days"))
                  + f" | d1 {r['d1']:+.4f} d2 {r['d2']:+.4f} OOS n {r['n']} mean {r['mean'] if r['mean'] is not None else float('nan'):+.4f} lo {r['ci_lo'] if r['ci_lo'] is not None else float('nan'):+.4f} win {r['win']:.3f} ex5 {r['ex5'] if r['ex5'] is not None else float('nan'):+.4f}")
