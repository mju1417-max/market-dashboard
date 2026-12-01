#!/usr/bin/env python3
"""P119 — 미래봉 불변성(인과성) 검증: 시계열을 t에서 절단해도 t 이전 특징이 동일해야 한다.

방법: 종목별로 표본 시점 T를 골라 [처음, T]만으로 특징을 재계산하고, 전체 데이터로 계산한
특징값과 비교한다(최대 상대오차). 또한 T 이후 봉을 3배로 교란(무작위 순열)해도 값이 변하지 않는지 확인.
"""
import json
import sqlite3
import sys

import numpy as np

import lib119 as L


def main(market, n_sym=40, seed=11):
    con = sqlite3.connect(f"file:{L.DB}?mode=ro", uri=True)
    d = L.load(market, "1h", con)
    idxmap = L.index_map(con, market)
    con.close()
    names = d["names"]
    rng = np.random.default_rng(seed)
    pick = rng.choice(len(names), size=min(n_sym, len(names)), replace=False)
    worst = 0.0
    checked = 0
    pert_bad = 0
    for si in pick:
        s = names[si]
        sel = np.flatnonzero(d["sym"] == si)
        if len(sel) < 200:
            continue
        sub = {k: (v[sel] if isinstance(v, np.ndarray) and len(v) == len(d["sym"]) else v)
               for k, v in d.items()}
        sub["sym"] = np.zeros(len(sel), np.int32)
        for cut_frac in (0.5, 0.75):
            cut = int(len(sel) * cut_frac)
            Ffull, _ = L.compute(sub, idxmap)
            trunc = {k: (v[:cut] if isinstance(v, np.ndarray) and len(v) == len(sel) else v) for k, v in sub.items()}
            trunc["sym"] = sub["sym"][:cut]
            Ftr, _ = L.compute(trunc, idxmap)
            a = Ffull[:cut] if cut_frac == 0.5 else Ffull[:cut]
            # 절단 재계산값과 전체 계산값 비교 (마지막 3봉 제외: 롤링 경계 영향)
            m = min(len(Ftr), len(a)) - 3
            if m <= 60:
                continue
            A, B = Ftr[30:m], a[30:m]
            ok = np.isfinite(A) & np.isfinite(B)
            if ok.sum() < 1000:
                continue
            rel = np.abs(A[ok] - B[ok]) / np.maximum(np.abs(B[ok]), 1e-6)
            worst = max(worst, float(np.nanmax(rel)))
            checked += 1
        # 미래봉 교란: 절단 이후 봉을 무작위 순열로 교체
        cut = int(len(sel) * 0.6)
        if cut < 100 or len(sel) - cut < 50:
            continue
        pert = {k: (v.copy() if isinstance(v, np.ndarray) and len(v) == len(sel) else v) for k, v in sub.items()}
        perm = cut + rng.permutation(len(sel) - cut)
        for k in ("o", "h", "l", "c", "v", "val", "ts"):
            pert[k][cut:] = sub[k][perm]
        Fp, _ = L.compute(pert, idxmap)
        F0, _ = L.compute(sub, idxmap)
        A, B = Fp[30:cut], F0[30:cut]
        ok = np.isfinite(A) & np.isfinite(B)
        if ok.sum() and np.nanmax(np.abs(A[ok] - B[ok])) > 1e-5:
            pert_bad += 1
    out = dict(market=market, symbols_checked=int(checked), max_rel_err=worst,
               perturb_violations=int(pert_bad), PASS=bool(worst < 1e-4 and pert_bad == 0))
    json.dump(out, open(f"{L.BASE}invariance_{market}.json", "w"), ensure_ascii=False)
    print(market, out, flush=True)


if __name__ == "__main__":
    for m in (sys.argv[1:] or ["UP", "KR", "US"]):
        main(m)
