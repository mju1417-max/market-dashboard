#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P79 트랙D 7단계 — N1 분해·매수회피 검증 + q80 모델 확률구간별 실제 성과.

사용: d_n1q80.py
산출: out/n1q80_<m>.json
"""
from __future__ import annotations

import glob
import json
import os
import sys

import numpy as np
import polars as pl
from sklearn.linear_model import LogisticRegression
from sklearn.preprocessing import StandardScaler

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

OUT = "<WORKSPACE>/research/.p79_track_d/out"
P78 = "<WORKSPACE>/research/.p78_work/out"
COST = {"KR": 0.41, "US": 0.20, "UP": 0.20}
PAT = ("P1_QUIET_BOTTOM", "P2_PULLBACK", "P3_REL_STRENGTH", "P4_SQUEEZE_BREAKOUT", "P5_QB_REL")
SRC = {"KR": f"{P78}/signals_KR_full_part*.parquet", "US": f"{P78}/signals_US_regular_part*.parquet",
       "UP": f"{P78}/signals_UP_full_part*.parquet"}
FEATS = ["ret_5", "ret_15", "ret_30", "ret_60", "ret_120", "rng_15", "rng_60", "rng_240",
         "range_comp_15_120", "range_comp_60_240", "pos240", "pos60", "close_pos_5", "dist_hi60",
         "dist_hi120", "volx_5", "volx_15", "voldry_60_240", "atr_pct_60", "ma20_gap", "bull5",
         "green5", "rel30", "mkt_med30", "slope_60", "tv_z2", "vwap_gap_60", "ipos", "day_open_gap",
         "log_turnover"]


def load(market):
    fs = sorted(glob.glob(SRC[market]))
    return pl.concat([pl.read_parquet(f) for f in fs], how="vertical_relaxed")


def boot(x, reps=2000, seed=79):
    x = np.asarray([v for v in x if np.isfinite(v)])
    if x.size < 5:
        return (None, None)
    rng = np.random.default_rng(seed)
    m = np.array([x[rng.integers(0, x.size, x.size)].mean() for _ in range(reps)])
    return (round(float(np.percentile(m, 2.5)), 3), round(float(np.percentile(m, 97.5)), 3))


def n1_mask(d):
    f = {k: d[k].to_numpy().astype(np.float64) for k in ("rng_60", "tv_z2", "ret_5", "ma20_gap",
                                                        "ret_60", "close_pos_5")}
    return (f["rng_60"] <= 1.20) & (f["tv_z2"] >= 3.0) & (f["ret_5"] >= 0.3) & (f["ma20_gap"] >= 0.0) \
        & (f["ret_60"] <= 3.0) & (f["close_pos_5"] >= 0.6)


def run(market):
    d = load(market)
    cost = COST[market]
    n1 = d.filter(pl.col("pattern") == "N1_LOWVOL_INFLOW")
    res = dict(market=market, n1_n=n1.height)
    net = n1["TP2_SL1.5_120_net"].to_numpy().astype(np.float64) - cost
    race = n1["race"].to_numpy()
    fmax = n1["h120_fmax"].to_numpy().astype(np.float64)
    fmin = n1["h120_fmin"].to_numpy().astype(np.float64)
    st = n1["h120_status"].to_numpy()
    ok = st.astype(str) == "OK"
    res["n1_decomp"] = dict(
        net_mean=round(float(np.nanmean(net)), 3), net_ci=list(boot(net)),
        race={k: round(float((race == k).mean()), 4) for k in
              ("TP_FIRST", "SL_FIRST", "TP_ONLY", "SL_ONLY", "NEITHER", "NO_DATA")},
        up_first=round(float(np.isin(race, ["TP_FIRST", "TP_ONLY"]).mean()), 4),
        down_first=round(float(np.isin(race, ["SL_FIRST", "SL_ONLY"]).mean()), 4),
        flat=round(float((np.abs(fmax) < 1).mean() * (np.abs(fmin) < 1).mean()), 4),
        no_move=round(float((np.isfinite(fmax) & (fmax < 1) & np.isfinite(fmin) & (fmin > -1)).mean()), 4),
        trade_gap=round(float(1 - ok.mean()), 4),
        already_done=round(float((n1["ret_60"].to_numpy().astype(np.float64) >= 3).mean()), 4),
        fmax120_mean=round(float(np.nanmean(fmax)), 3), fmin120_mean=round(float(np.nanmean(fmin)), 3),
        p2_60=round(float((n1["h60_fmax"].to_numpy().astype(np.float64) >= 2).mean()), 4))
    # N1 매수회피: P1~P5 전체에 N1 조건 적용
    allp = d.filter(pl.col("pattern").is_in(PAT))
    m = n1_mask(allp)
    netp = allp["TP2_SL1.5_120_net"].to_numpy().astype(np.float64) - cost
    keep = ~m & np.isfinite(netp)
    avoid = m & np.isfinite(netp)
    res["avoid_test"] = dict(
        n_all=int(np.isfinite(netp).sum()), n_avoid=int(avoid.sum()),
        net_all=round(float(np.nanmean(netp)), 3),
        net_avoided=round(float(np.nanmean(netp[avoid])), 3) if avoid.any() else None,
        net_kept=round(float(np.nanmean(netp[keep])), 3) if keep.any() else None,
        losses_avoided=round(float(-np.nansum(np.minimum(netp[avoid], 0))), 1) if avoid.any() else 0,
        profits_missed=round(float(np.nansum(np.maximum(netp[avoid], 0))), 1) if avoid.any() else 0,
        net_delta_total=round(float(-np.nansum(netp[avoid])), 1) if avoid.any() else 0,
        win_rate_avoided=round(float((netp[avoid] > 0).mean()), 4) if avoid.any() else None,
        win_rate_kept=round(float((netp[keep] > 0).mean()), 4) if keep.any() else None)
    # q80: 학습구간 로지스틱 → 고정 임계값 q70/q80/q90 → 검증구간 구간 성과
    smp = np.load(f"{P78}/sample_{market}_full.npz" if market != "US" else f"{P78}/sample_US_regular.npz")
    cols = list(smp["cols"])
    Xs = np.column_stack([smp[c] for c in cols]).astype(np.float64)
    meta = smp["meta"]
    tr = meta[:, 4] == 1
    y = (meta[:, 2] >= 2.0).astype(int)
    okm = np.isfinite(meta[:, 2])
    med = np.nanmedian(np.where(tr[:, None], Xs, np.nan), axis=0)
    med = np.where(np.isfinite(med), med, 0.0)
    Xi = np.where(np.isfinite(Xs), Xs, med)
    scl = StandardScaler().fit(Xi[tr])
    lr = LogisticRegression(max_iter=3000, C=0.5).fit(scl.transform(Xi[tr & okm]), y[tr & okm])
    p_tr = lr.predict_proba(scl.transform(Xi[tr]))[:, 1]
    thr = {q: float(np.quantile(p_tr, q)) for q in (0.70, 0.80, 0.90)}
    X = np.column_stack([d[k].to_numpy().astype(np.float64) for k in cols])
    X = np.where(np.isfinite(X), X, med)
    ps = lr.predict_proba(scl.transform(X))[:, 1]
    oos = ~d["is_train"].to_numpy().astype(bool)
    rows = []
    for pat in PAT + ("B_GEN3", "N1_LOWVOL_INFLOW"):
        sel = (d["pattern"].to_numpy() == pat) & oos
        if sel.sum() < 30:
            continue
        f60 = d["h60_fmax"].to_numpy().astype(np.float64)
        f120 = d["h120_fmax"].to_numpy().astype(np.float64)
        rc = d["race"].to_numpy()
        fx = d["FIX120_net"].to_numpy().astype(np.float64) - cost
        nt = d["TP2_SL1.5_120_net"].to_numpy().astype(np.float64) - cost
        for name, mm in (("all", np.ones(sel.sum(), bool)),
                         ("p<q70", ps[sel] < thr[0.70]),
                         ("q70-80", (ps[sel] >= thr[0.70]) & (ps[sel] < thr[0.80])),
                         ("q80-90", (ps[sel] >= thr[0.80]) & (ps[sel] < thr[0.90])),
                         (">=q90", ps[sel] >= thr[0.90])):
            k = sel.copy()
            idx = np.flatnonzero(sel)
            keepidx = idx[mm]
            if keepidx.size < 10:
                continue
            rows.append(dict(pattern=pat, bucket=name, n=int(keepidx.size),
                             p2_60=round(float(np.nanmean(f60[keepidx] >= 2)), 4),
                             p5_60=round(float(np.nanmean(f60[keepidx] >= 5)), 4),
                             tp_first=round(float(np.mean(rc[keepidx] == "TP_FIRST")), 4),
                             sl_first=round(float(np.mean(rc[keepidx] == "SL_FIRST")), 4),
                             fix120_net=round(float(np.nanmean(fx[keepidx])), 3),
                             tp2sl15_net=round(float(np.nanmean(nt[keepidx])), 3),
                             score_mean=round(float(ps[keepidx].mean()), 3)))
    res["q80_table"] = rows
    res["q80_thr"] = {k: round(v, 4) for k, v in thr.items()}
    # 검증구간 전체 점수 구간별(패턴 무관)
    osel = oos & np.isfinite(d["h60_fmax"].to_numpy().astype(np.float64))
    f60 = d["h60_fmax"].to_numpy().astype(np.float64)
    fx = d["FIX120_net"].to_numpy().astype(np.float64) - cost
    nt = d["TP2_SL1.5_120_net"].to_numpy().astype(np.float64) - cost
    rc = d["race"].to_numpy()
    overall = {}
    for name, mm in (("p<q70", ps < thr[0.70]),
                     ("q70-80", (ps >= thr[0.70]) & (ps < thr[0.80])),
                     ("q80-90", (ps >= thr[0.80]) & (ps < thr[0.90])),
                     (">=q90", ps >= thr[0.90])):
        k = osel & mm
        if k.sum() < 20:
            continue
        overall[name] = dict(n=int(k.sum()), p2_60=round(float((f60[k] >= 2).mean()), 4),
                             tp_first=round(float((rc[k] == "TP_FIRST").mean()), 4),
                             sl_first=round(float((rc[k] == "SL_FIRST").mean()), 4),
                             fix120_net=round(float(np.nanmean(fx[k])), 3),
                             tp2sl15_net=round(float(np.nanmean(nt[k])), 3))
    res["q80_overall_oos"] = overall
    json.dump(res, open(f"{OUT}/n1q80_{market}.json", "w"), ensure_ascii=False, indent=1, default=str)
    print(f"[{market}] n1q80 done n1={n1.height}", res["n1_decomp"]["net_mean"], res["avoid_test"]["net_delta_total"])
    return res


if __name__ == "__main__":
    for m in ("KR", "US", "UP"):
        run(m)
