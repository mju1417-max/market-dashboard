#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P81 트랙C — 폴드별 안정성(UP 3확장창 / KR·US 1분할). 산출: out/stability_<MK>.json

각 폴드에서 모델·임계값을 **그 폴드의 학습일에서만** 다시 적합해 cap 10에서 비교한다.
"""
from __future__ import annotations

import glob
import json
import os
import sys

import numpy as np
import polars as pl

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p81c_eval as E  # noqa: E402
import p81c_common as M  # noqa: E402

KEY = ["EXIST", "REL30", "H1_DIRECT", "H1_PULLBACK", "CHASE", "P2_TOPK", "EV_TOPK", "EV_ALL"]
CAP = 10


def main():
    market = sys.argv[1]
    only = sys.argv[2].split(",") if len(sys.argv) > 2 else None
    d = E.load(market)
    P = E.build(d, market)
    c = M.COST[market]
    days = sorted(int(x) for x in np.unique(P["day"]))
    if market == "UP":
        folds = [dict(name="F1", train=days[:30], test=days[30:50]),
                 dict(name="F2", train=days[:50], test=days[50:70]),
                 dict(name="F3", train=days[:70], test=days[70:])]
    else:
        k = max(2, int(round(len(days) * 0.6)))
        folds = [dict(name="F1", train=days[:k], test=days[k:])]
    fam = P["fam"]
    pool = E.dedupe(P["ts"], P["sym"])
    idx_fam = {f: np.flatnonzero(fam == f) for f in sorted(set(fam))}
    rel_idx = idx_fam["REL30"][E.dedupe(P["ts"][idx_fam["REL30"]], P["sym"][idx_fam["REL30"]])]
    h1w = idx_fam["H1WATCH"]
    h1conf = h1w[P["h1_conf"][h1w] == 1]
    h1dir = h1w[E.dedupe(P["ts"][h1w], P["sym"][h1w])]
    prio = np.zeros(len(d), np.int64)
    for j, f in enumerate(E.EXIST):
        prio[fam == f] = j
    ex_all = E.dedupe(P["ts"], P["sym"], prefer=prio)
    ex_idx = np.array([i for i in ex_all if fam[i] in E.EXIST], int)
    evd = pl.concat([pl.read_parquet(f) for f in sorted(glob.glob(f"{M.OUT}/events_{market}_s0*.parquet"))],
                    how="diagonal_relaxed").filter((pl.col("th") == 5.0) & (pl.col("elig") == 1))
    path = f"{M.OUT}/stability_{market}.json"
    if only and os.path.exists(path):
        res = json.load(open(path))
        res["folds"] = [f for f in res["folds"] if f["name"] not in only]
    else:
        res = dict(market=market, cap=CAP, folds=[])
    for fold in folds:
        if only and fold["name"] not in only:
            continue
        tr = np.isin(P["day"], fold["train"])
        models = E.fit_models(d, P, pool, tr, c, list(M.FEATS))
        ev_te = evd.filter(pl.col("day").is_in([int(x) for x in fold["test"]]))
        ev = dict(sym=np.array(ev_te["symbol"].to_list(), dtype=object),
                  ts=ev_te["ts"].to_numpy().astype(np.int64),
                  elig=np.ones(ev_te.height, np.int64))
        specs = {
            "EXIST": (ex_idx, None, "net", "filled", "ok", "fmax"),
            "REL30": (rel_idx, np.nan_to_num(E.arr(d, "rel30"), nan=-1e9), "net", "filled", "ok", "fmax"),
            "H1_DIRECT": (h1dir, np.nan_to_num(E.arr(d, "rel30"), nan=-1e9), "net", "filled", "ok", "fmax"),
            "H1_PULLBACK": (h1conf, np.nan_to_num(E.arr(d, "rel30"), nan=-1e9), "h1_net", "h1_filled", "h1_ok", "h1_fmax"),
            "CHASE": (rel_idx, np.nan_to_num(E.arr(d, "rel30"), nan=-1e9), "net_chase", "chase_filled", "ok", "fmax"),
            "P2_TOPK": (pool, models["p_t2"], "net", "filled", "ok", "fmax"),
            "EV_TOPK": (pool, models["ev_direct"], "net", "filled", "ok", "fmax"),
            "EV_ALL": (pool, models["ev_direct"], "net", "filled", "ok", "fmax"),
        }
        blk = dict(name=fold["name"], test_first=M.day_str(market, fold["test"][0]),
                   test_last=M.day_str(market, fold["test"][-1]), n_test=len(fold["test"]), formulas={})
        for name in KEY:
            idx, sc, nk, fk, okk, fmk = specs[name]
            if sc is not None and sc.size == len(d):
                sc = sc[idx]
            ts = P["h1_alert"][idx] if name == "H1_PULLBACK" else P["ts"][idx]
            te = np.isin(P["day"][idx], fold["test"])
            tri = np.isin(P["day"][idx], fold["train"])
            if name == "EV_ALL":
                thr = 0.0
            elif sc is None:
                thr = -np.inf
            else:
                s_tr = np.sort(sc[tri])
                target = min(s_tr.size, CAP * len(fold["train"]))
                thr = float(np.quantile(s_tr, max(0.0, 1 - target / max(s_tr.size, 1))))
            sel = E.schedule(ts[te], P["day"][idx][te], P["sym"][idx][te],
                             np.zeros(int(te.sum())) if sc is None else sc[te], thr, CAP)
            i2 = idx[te][sel]
            V = E.view(P, i2, ts=(P["h1_alert"] if name == "H1_PULLBACK" else None),
                       net=nk, filled=fk, ok=okk, fmax=fmk)
            m = E.metrics(V, ev, len(fold["test"]), CAP, market)
            blk["formulas"][name] = dict(n_alerts=m.get("n_alerts"),
                                         fill_rate=m.get("fill_rate"),
                                         net_per_alert=m.get("net_per_alert"),
                                         net_per_filled=m.get("net_per_filled"),
                                         ci=m.get("net_per_alert_ci"),
                                         precision=m.get("precision"),
                                         capture_obs=m.get("capture_obs"),
                                         portfolio=m.get("portfolio", {}).get("portfolio_return_pct"))
            print(f"[{market} {fold['name']}] {name} n={m.get('n_alerts')} "
                  f"net/a={m.get('net_per_alert')}", flush=True)
        res["folds"].append(blk)
    res["folds"] = sorted(res["folds"], key=lambda x: x["name"])
    json.dump(res, open(path, "w"), ensure_ascii=False, indent=1, default=str)
    print("done", market, flush=True)


if __name__ == "__main__":
    main()
