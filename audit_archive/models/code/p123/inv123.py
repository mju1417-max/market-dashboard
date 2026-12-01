#!/usr/bin/env python3
"""P123 3단계 — 최종 선정 공식의 인과성(미래봉 절단 불변성) 검사.

종목별 시계열을 520봉 남기고 절단한 뒤 특징을 다시 계산해도, 절단 이전 구간의
수식 출력이 **비트 동일(최대 절대오차 0.0)** 인지 본다.

사용: python3 inv123.py KR
출력: research/.p123/inv_{MK}.json
"""
import argparse
import ast
import json
import sys

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research/.p123")
import lib123 as L
import gp_symbolic as G
import lib119 as L19

BASE = "<WORKSPACE>/research/.p123/"
TAIL = 520


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("market", choices=list(L.MARKETS))
    ap.add_argument("--nsym", type=int, default=12)
    ap.add_argument("--seed", type=int, default=13)
    a = ap.parse_args()
    mk = a.market
    ctx = L.prep(mk)
    d = ctx["d"]
    F = d["F"]
    z = ctx["nets"][L.DESIGN]
    med, iqr = L.std_fit(F, np.flatnonzero(ctx["split"]["dev1"] & ctx["base"] & z["ok"]))
    ev = json.load(open(BASE + f"eval_{mk}.json"))
    cands = ev["cands"]

    import sqlite3
    con = sqlite3.connect(f"file:{L19.DB}?mode=ro", uri=True)
    idxmap = L19.index_map(con, mk)
    con.close()
    import lib120 as P
    v = P.hourly_volume(mk)
    val = np.load(f"<WORKSPACE>/research/.p119/feat_{mk}.npz", allow_pickle=True)["value"].astype(np.float64)

    names = d["names"]
    counts = np.bincount(d["sym"]) if d["sym"].max() + 1 < 10 ** 6 else None
    ok_syms = [s for s in range(len(names)) if counts[s] > TAIL + 300]
    rng = np.random.default_rng(a.seed)
    pick = rng.choice(np.array(ok_syms), size=min(a.nsym, len(ok_syms)), replace=False)

    trees = [(c["name"], ast.literal_eval(c["tree"])) for c in cands]
    per = []
    worst = 0.0
    worst_npz = 0.0
    for s in pick:
        sel = np.flatnonzero(d["sym"] == s)
        if len(sel) < TAIL + 300:
            continue
        sub = dict(sym=np.zeros(len(sel), np.int32), ts=d["ts"][sel], o=d["o"][sel],
                   h=d["h"][sel], l=d["l"][sel], c=d["c"][sel], v=v[sel], val=val[sel])
        Ffull, _ = L19.compute(sub, idxmap)
        # npz 특징과 재계산 특징의 일치(파이프라인 재현성)
        npzF = F[sel]
        ok = np.isfinite(npzF) & np.isfinite(Ffull)
        npz_diff = float(np.max(np.abs(npzF[ok] - Ffull[ok]))) if ok.any() else 0.0
        worst_npz = max(worst_npz, npz_diff)
        cut = len(sel) - TAIL
        subtr = {k: (vv[:cut] if isinstance(vv, np.ndarray) and len(vv) == len(sel) else vv)
                 for k, vv in sub.items()}
        Ftr, _ = L19.compute(subtr, idxmap)
        hi = cut - 2
        if hi <= 60:
            continue
        Af = (Ffull[:hi][None] if False else Ffull[:hi])
        # 표준화는 전체 구간과 동일한 고정값(개발구간) 사용
        Xfull = np.clip(np.nan_to_num((Ffull.astype(np.float32) - med) / iqr, nan=0.0,
                                      posinf=8.0, neginf=-8.0), -8, 8)
        Xtr = np.clip(np.nan_to_num((Ftr.astype(np.float32) - med) / iqr, nan=0.0,
                                    posinf=8.0, neginf=-8.0), -8, 8)
        row = dict(symbol=str(names[s]), bars=int(len(sel)), cut=int(cut), formulas={})
        for nm, tree in trees:
            cf = [Xfull[:hi, i] for i in range(Xfull.shape[1])]
            ct = [Xtr[:hi, i] for i in range(Xtr.shape[1])]
            o1 = np.asarray(G.ev(tree, cf), np.float32)
            o2 = np.asarray(G.ev(tree, ct), np.float32)
            dmax = float(np.max(np.abs(o1 - o2))) if len(o1) == len(o2) else float("inf")
            row["formulas"][nm] = dict(max_abs_diff=dmax, identical=bool(np.array_equal(o1, o2)))
            worst = max(worst, dmax)
        per.append(row)
        print(f"  [{mk}] {names[s]} bars={len(sel)} npz_vs_recompute={npz_diff:.2e} "
              f"max_formula_diff={max(x['max_abs_diff'] for x in row['formulas'].values()):.2e}", flush=True)

    out = dict(market=mk, tail_bars=TAIL, symbols=[r["symbol"] for r in per],
               npz_vs_recompute_max_abs=worst_npz,
               max_formula_abs_diff=worst,
               all_identical=bool(all(x["identical"] for r in per for x in r["formulas"].values())),
               PASS=bool(worst == 0.0), per_symbol=per)
    L.jwrite(BASE + f"inv_{mk}.json", out)
    print(f"[{mk}] invariance PASS={out['PASS']} worst={worst} symbols={len(per)}", flush=True)


if __name__ == "__main__":
    main()
