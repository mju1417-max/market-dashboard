#!/usr/bin/env python3
"""쟁점5 — 한국 쌍끌이: 수급×돌파 상호작용 통계 검정 + 날짜클러스터 부트스트랩 (읽기 전용)"""
import json
import sys
from collections import defaultdict
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path("<WORKSPACE>/research")
sys.path.insert(0, str(ROOT))
import global_strategies_lab as L  # noqa: E402

OUT = ROOT / ".reval_20261118"
COST = 0.41


def build_panel():
    syms, dates = L.load_kr_alpha()
    rows = []
    for sym, s in syms.items():
        c, h, o, v, di = s["c"], s["h"], s["o"], s["v"], s["di"]
        n = len(c)
        sp = s.get("sup")
        if sp is None:
            continue
        Fnet = np.full(n, np.nan); Onet = np.full(n, np.nan)
        Fnet[sp["bar"]] = sp["f"]; Onet[sp["bar"]] = sp["og"]
        both = (Fnet > 0) & (Onet > 0)
        s3f = Fnet + np.nan_to_num(L.sh(Fnet, 1)) + np.nan_to_num(L.sh(Fnet, 2))
        s3o = Onet + np.nan_to_num(L.sh(Onet, 1)) + np.nan_to_num(L.sh(Onet, 2))
        v3 = v + L.sh(v, 1) + L.sh(v, 2)
        ratio = (s3f + s3o) / np.maximum(np.nan_to_num(v3), 1.0)
        anyboth = both | np.r_[False, both[:-1]] | np.r_[False, False, both[:-2]]
        sup = (s3f > 0) & (s3o > 0) & (ratio >= 0.01) & anyboth
        hi20 = L.rmax_prev(h, 20)
        bo = c > hi20
        dv20 = L.rmean(c * v, 20)
        liq = dv20 >= L.LIQ["KRSUP"]
        for i in range(21, n - 10):
            if not (liq[i] and np.isfinite(o[i + 1]) and o[i + 1] > 0 and np.isfinite(c[i + 10])):
                continue
            rows.append((int(di[i]), sym, int(sup[i]), int(bo[i]),
                         (c[i + 10] / o[i + 1] - 1) * 100 - COST))
    df = pd.DataFrame(rows, columns=["di", "sym", "sup", "bo", "fwd"])
    return df, dates, len(syms)


def ols_fe(df, y="fwd", xs=("sup", "bo", "supbo")):
    """날짜 고정효과(within 변환) + 날짜 클러스터 강건 SE"""
    g = df.groupby("di")
    yv = df[y].to_numpy(float)
    X = df[list(xs)].to_numpy(float)
    ym = g[y].transform("mean").to_numpy(float)
    Xm = np.column_stack([g[x].transform("mean").to_numpy(float) for x in xs])
    yd = yv - ym; Xd = X - Xm
    XtX = Xd.T @ Xd; Xty = Xd.T @ yd
    beta = np.linalg.solve(XtX, Xty)
    resid = yd - Xd @ beta
    # cluster by di (one-way): meat = Σ_g (Σ_i x_i e_i)(Σ_i x_i e_i)'
    b = defaultdict(lambda: np.zeros(len(xs)))
    lab = df["di"].to_numpy()
    Xe = Xd * resid[:, None]
    for i in range(len(lab)):
        b[lab[i]] += Xe[i]
    G = len(b)
    meat = sum(np.outer(v, v) for v in b.values())
    n, kk = Xd.shape
    dof = (G / (G - 1)) * ((n - 1) / (n - kk))
    inv = np.linalg.inv(XtX)
    V = inv @ meat @ inv * dof
    se = np.sqrt(np.diag(V))
    return dict(beta=[round(float(x), 4) for x in beta], se=[round(float(x), 4) for x in se],
                t=[round(float(x / s), 2) for x, s in zip(beta, se)], n=int(n), clusters=int(G))


def main():
    df, dates, nsym = build_panel()
    split = dates[int(len(dates) * 0.6)]
    df["supbo"] = df["sup"] * df["bo"]
    print(f"패널 {len(df):,}행 · 종목 {df.sym.nunique():,} · 날짜 {df.di.nunique()} · split {split}")
    out = dict(panel_rows=int(len(df)), symbols=int(df.sym.nunique()), split=split, quad={}, ols={})

    def quad(sub, tag):
        q = {}
        for s in (0, 1):
            for b in (0, 1):
                x = sub[(sub.sup == s) & (sub.bo == b)]
                q[f"sup{s}_bo{b}"] = dict(n=int(len(x)), mean=round(float(x.fwd.mean()), 3)) if len(x) else dict(n=0)
        e = q["sup1_bo1"].get("mean"), q["sup0_bo0"].get("mean")
        out["quad"][tag] = q
        print(tag, q)

    quad(df, "full")
    quad(df[df.di >= np.searchsorted(dates, split)], "oos")
    # IS
    quad(df[df.di < np.searchsorted(dates, split)], "is")

    for tag, sub in (("full", df), ("oos", df[df.di >= np.searchsorted(dates, split)]),
                     ("is", df[df.di < np.searchsorted(dates, split)])):
        if len(sub) < 1000:
            continue
        r = ols_fe(sub)
        out["ols"][tag] = r
        print(tag, "OLS(날짜FE) β[sup,bo,sup*bo]=", r["beta"], "t=", r["t"], "n=", r["n"], "clusters=", r["clusters"])

    # 날짜 클러스터 부트스트랩: 상호작용 계수
    def boot_beta(sub, iters=2000, seed=5):
        g = sub.groupby("di")
        yv = sub["fwd"].to_numpy(float)
        X = sub[["sup", "bo", "supbo"]].to_numpy(float)
        yd = yv - g["fwd"].transform("mean").to_numpy(float)
        Xd = X - np.column_stack([g[x].transform("mean").to_numpy(float) for x in ("sup", "bo", "supbo")])
        labs = sub["di"].to_numpy()
        idx_by_d = {d: np.flatnonzero(labs == d) for d in np.unique(labs)}
        keys = list(idx_by_d)
        A = {d: Xd[i].T @ Xd[i] for d, i in idx_by_d.items()}
        b = {d: Xd[i].T @ yd[i] for d, i in idx_by_d.items()}
        rng = np.random.default_rng(seed)
        est = np.empty((iters, 3))
        for it in range(iters):
            pick = rng.choice(keys, size=len(keys), replace=True)
            Aa = sum(A[d] for d in pick); bb = sum(b[d] for d in pick)
            est[it] = np.linalg.solve(Aa, bb)
        return [[round(float(np.percentile(est[:, j], 2.5)), 3), round(float(np.percentile(est[:, j], 97.5)), 3)]
                for j in range(3)]

    for tag, sub in (("full", df), ("oos", df[df.di >= np.searchsorted(dates, split)])):
        ci = boot_beta(sub)
        out.setdefault("boot", {})[tag] = ci
        print(tag, "date-cluster bootstrap 95%CI [sup, bo, sup*bo] =", ci)

    (OUT / "krsup_interaction.json").write_text(json.dumps(out, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
