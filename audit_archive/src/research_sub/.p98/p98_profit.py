#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""98차 부속 — '수익 라벨' 직접 학습 진단: 1분봉 특징으로 t+5 비용차감 60분 순손익을 순위화할 수 있나.

라벨(labd=조용한 선행 급등)이 아니라 **실현 순손익(net_h60_E5, ±10% 윈저화)** 을 직접 적합해
같은 프로토콜(IS-fit → IS-val → MID → OOS 1회, 당일 내 순위 top-N)로 평가한다.
목적: "탐지 AUC가 낮아서"가 아니라 "수익 자체가 1분봉 특징으로 예측 불가"인지 분리 진단.
산출: research/.p98/profit_results.json
"""
from __future__ import annotations

import json
import os
import sys

import numpy as np
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.metrics import roc_auc_score

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import p98_io  # noqa: E402
import p98_auc as A  # noqa: E402
import p98_signal2 as S2  # noqa: E402

J_E5 = 2


def log(*a):
    print(*a, flush=True)


def run(mkt, spec):
    S = np.load(os.path.join(HERE, f"score_{mkt}.npz"))
    day, ts, sym = S["day"], S["ts"], S["sym"]
    net5 = S["net"][:, 0].astype(np.float64) if S["net"].shape[1] == 5 else None
    # net 열 순서: [h60_E1, h60_E3, h60_E5, tp3sl3_E5, tp5sl3h120_E5] → E5는 index 2
    net5 = S["net"][:, 2].astype(np.float64)
    dstr = A.dstr_of(day)
    sp = spec["splits"][mkt]
    is_m = dstr <= sp["is_end"]
    oos_m = dstr >= sp["oos_start"]
    mid_m = ((dstr >= sp["mid_start"]) & (dstr <= sp["mid_end"])) if sp.get("mid_start") else np.zeros(len(day), bool)
    auc = json.load(open(os.path.join(HERE, "auc_results.json")))
    fit_m = np.isin(day, auc[mkt]["is_fit_day_list"])
    val_m = np.isin(day, auc[mkt]["is_val_day_list"])

    P = p98_io.load_panel(mkt, ["day", "F", "X", "NF", "rs60", "rs15", "breadth"])
    allnames = A.FULL + A.NEWN
    cols = A.cols_of(P, allnames)

    y = np.clip(net5, -10, 10)
    ok = np.isfinite(y)
    NETARR = np.full((len(day), 8), np.nan, np.float32)
    for j in (0, 1, 2, 3, 4):
        NETARR[:, j] = net5
    res = dict(market=mkt, n_ok=int(ok.sum()))
    want = os.environ.get("P98_SETS", "A_existing33,C_all69").split(",")
    out = {}
    for nm, names in [(x, A.FULL if x == "A_existing33" else A.FULL + A.NEWN) for x in want]:
        jj = [allnames.index(c) for c in names]
        sel = [cols[j] for j in jj]
        tr = np.flatnonzero(fit_m & ok)
        Xtr = A.mat(sel, tr)
        med = np.nanmedian(Xtr, 0)
        med = np.where(np.isfinite(med), med, 0.0).astype(np.float32)
        A.fill_med(Xtr, med)
        mdl = HistGradientBoostingRegressor(learning_rate=0.05, max_iter=150, max_leaf_nodes=15,
                                            min_samples_leaf=200, l2_regularization=1.0, early_stopping=True,
                                            validation_fraction=0.15, n_iter_no_change=15, random_state=7)
        mdl.fit(Xtr, y[tr])
        del Xtr
        def score(rows):
            out_s = np.empty(len(rows), np.float32)
            for a in range(0, len(rows), 50_000):
                sub = rows[a:a + 50_000]
                out_s[a:a + len(sub)] = mdl.predict(A.fill_med(A.mat(sel, sub), med))
            return out_s
        s = score(np.arange(len(day)))
        pr = S2.rank_in_day(day, s)
        d = dict(stop=getattr(mdl, "n_iter_", -1))
        for per, m in (("is_val", val_m), ("mid", mid_m), ("oos", oos_m)):
            if m.sum() < 100:
                continue
            mm = m & ok
            d[f"ic_{per}"] = round(float(np.corrcoef(s[mm], y[mm])[0, 1]), 4)
            d[f"auc_pos_{per}"] = round(float(roc_auc_score((net5[mm] > 0).astype(int), s[mm])), 4)
            bo = {}
            for n in (5, 20, 60, 200):
                selrows = S2.topn_per_day(np.flatnonzero(m), day, pr, n, sym, ts)
                met = S2.metrics(NETARR, S["labd5"].reshape(-1), S["lab0_3"].reshape(-1), day, selrows)
                bo[f"top{n}"] = dict(n=met.get("n"), net=met.get("net_E5"), ci=met.get("ci"),
                                     ex3=met.get("ex_top3"), win=met.get("win"), posd=met.get("pos_days"))
            d[per] = bo
        out[nm] = d
        log(f"[{mkt}] {nm} {d}")
    res["models"] = out
    return res


def main(argv):
    spec = json.load(open("<WORKSPACE>/research/.p97/p97_spec.json"))
    targets = argv[1:] or list(spec["splits"])
    p = os.path.join(HERE, "profit_results.json")
    allr = json.load(open(p)) if os.path.exists(p) else {}
    for m in targets:
        r = run(m, spec)
        ent = allr.setdefault(m, {"market": m, "models": {}})
        ent["models"].update(r["models"])
        ent["n_ok"] = r["n_ok"]
        json.dump(allr, open(p, "w"), ensure_ascii=False, indent=1, default=str)
        log(f"[{m}] 저장")


if __name__ == "__main__":
    main(sys.argv)
