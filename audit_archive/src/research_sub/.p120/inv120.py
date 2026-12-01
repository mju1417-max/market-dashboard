#!/usr/bin/env python3
"""P120 — 미래봉 교란 불변성(인과성) 검증.

종목별로 시점 T에서 시계열을 절단해 특징을 재계산해도 T 이전 특징이 동일해야 하고,
T 이후 봉을 무작위 순열로 교란해도 T 이전 특징값이 변하지 않아야 한다.
"""
import json
import sys

import numpy as np

import lib120 as P
import lib118 as L18
import lib119 as L19


def main(ds, mk, n_sym=20, seed=11):
    rng = np.random.default_rng(seed)
    if ds == "daily":
        con = __import__("sqlite3").connect(f"file:{L18.DB}?mode=ro", uri=True)
        d = L18.load_bars(mk, con)
        idxmap = L18.index_series(con, {"KR": "^KS11", "US": "^GSPC"}.get(mk, "KRW-BTC")) if mk != "UP" else \
            {r[0]: r[1] for r in con.execute("select date,close from bars where market='UP' and symbol='KRW-BTC'")}
        con.close()
        comp = lambda dd, im: L18.compute_features(dd, im)[0:1] + (None,)  # F only
        Ffun = lambda dd, im: L18.compute_features(dd, im)["F"]
    else:
        con = __import__("sqlite3").connect(f"file:{L19.DB}?mode=ro", uri=True)
        d = L19.load(mk, "1h", con)
        idxmap = L19.index_map(con, mk)
        con.close()
        Ffun = lambda dd, im: L19.compute(dd, im)[0]

    names = d["names"]
    pick = rng.choice(len(names), size=min(n_sym, len(names)), replace=False)
    worst = 0.0
    checked = 0
    pert_bad = 0
    pert_checked = 0
    for si in pick:
        sel = np.flatnonzero(d["sym"] == si)
        if len(sel) < 260:
            continue
        sub = {k: (v[sel] if isinstance(v, np.ndarray) and len(v) == len(d["sym"]) else v)
               for k, v in d.items()}
        sub["sym"] = np.zeros(len(sel), np.int32)
        Ffull = Ffun(sub, idxmap)
        for cut_frac in (0.5, 0.75):
            cut = int(len(sel) * cut_frac)
            trunc = {k: (v[:cut] if isinstance(v, np.ndarray) and len(v) == len(sub["sym"]) else v)
                     for k, v in sub.items()}
            Ftr = Ffun(trunc, idxmap)
            m = min(len(Ftr), cut) - 3
            if m <= 60:
                continue
            A, B = Ftr[30:m], Ffull[30:m]
            ok = np.isfinite(A) & np.isfinite(B)
            if ok.sum() < 1000:
                continue
            rel = np.abs(A[ok] - B[ok]) / np.maximum(np.abs(B[ok]), 1e-6)
            worst = max(worst, float(np.nanmax(rel)))
            checked += 1
        cut = int(len(sel) * 0.6)
        if cut < 120 or len(sel) - cut < 60:
            continue
        pert = {k: (v.copy() if isinstance(v, np.ndarray) and len(v) == len(sub["sym"]) else v)
                for k, v in sub.items()}
        perm = cut + rng.permutation(len(sel) - cut)
        for k in ("o", "h", "l", "c", "v", "val"):
            if k in pert:
                pert[k][cut:] = sub[k][perm]
        if ds == "hourly":
            pert["ts"][cut:] = sub["ts"][perm]   # 시간축은 단조 유지 필요 → 재정렬
            ord_ = np.argsort(pert["ts"])
            pert = {k: (v[ord_] if isinstance(v, np.ndarray) and len(v) == len(sub["sym"]) else v)
                    for k, v in pert.items()}
        Fp = Ffun(pert, idxmap)
        A, B = Fp[30:cut], Ffull[30:cut]
        ok = np.isfinite(A) & np.isfinite(B)
        pert_checked += 1
        if ok.sum() and np.nanmax(np.abs(A[ok] - B[ok])) > 1e-5:
            pert_bad += 1
    out = dict(dataset=ds, market=mk, symbols_checked=int(checked), truncations=int(checked),
               max_rel_err=worst, perturb_checked=int(pert_checked),
               perturb_violations=int(pert_bad),
               PASS=bool(worst < 1e-4 and pert_bad == 0))
    json.dump(out, open(P.BASE + f"invariance_{ds}_{mk}.json", "w"), ensure_ascii=False, indent=1)
    print(ds, mk, out, flush=True)
    return out


if __name__ == "__main__":
    for arg in (sys.argv[1:] or ["daily:KR", "daily:US", "daily:UP", "hourly:KR"]):
        ds, mk = arg.split(":")
        main(ds, mk)
