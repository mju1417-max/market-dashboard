#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P79 트랙D 4단계 — 전조 규칙: 사전고정 임계값(학습구간) · 정밀도/재현율/알림예산/순손익.

phase1: pop 표본에서 규칙 점수·임계값 산출(out/rules_cfg.json)
phase2: d_rules_scan.py 가 전수 스캔으로 정확 재현율·알림 수 산출

사용: d_rules.py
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
FEATS = ["ret_5", "ret_15", "ret_30", "ret_60", "rng_15", "rng_60", "range_comp_15_120", "pos240",
         "close_pos_5", "dist_hi60", "volx_5", "volx_15", "voldry_60_240", "tv_z2", "ma20_gap",
         "rel30", "mkt_med30", "slope_60", "ipos", "day_open_gap", "log_turnover", "atr_pct_60"]
BUDGET_SIG_BARS = {"KR": 44368 / 3386327, "US": 35200 / 4017782, "UP90": 124126 / 7822203}


def loadp(pattern):
    fs = sorted(glob.glob(pattern))
    return pl.concat([pl.read_parquet(f) for f in fs], how="vertical_relaxed")


def rule_scores(d):
    """규칙별 점수와 사전 조건(마스크). 점수는 임계값 비교용 단조값."""
    c = {k: d[k].to_numpy().astype(np.float64) for k in FEATS}
    rel, r30, r60, r5 = c["rel30"], c["ret_30"], c["ret_60"], c["ret_5"]
    rng15, rng60 = c["rng_15"], c["rng_60"]
    pos, dhi, cp5 = c["pos240"], c["dist_hi60"], c["close_pos_5"]
    v5, v15 = c["volx_5"], c["volx_15"]
    out = {}
    m = np.isfinite(rel) & np.isfinite(r30) & np.isfinite(rng15)
    out["R1_REL30"] = (np.where(np.isfinite(rel), rel, -99), m & (r30 >= 0.5) & (rng15 >= 0.8))
    out["R2_VOLMOM"] = (np.where(np.isfinite(rel) & np.isfinite(r30), rel + r30, -99), m & (rng15 >= 1.0))
    out["R3_DIPIGNITE"] = (np.where(np.isfinite(r5) & np.isfinite(v5), r5 + np.clip(v5, 0, 4) / 3, -99),
                           np.isfinite(pos) & (pos <= 0.35) & np.isfinite(dhi) & (dhi <= -1.5)
                           & np.isfinite(rng60) & (rng60 >= 1.0))
    out["R4_PULLMOM"] = (np.where(np.isfinite(r30), r30, -99),
                         np.isfinite(dhi) & (dhi >= -6) & (dhi <= -1) & np.isfinite(r60) & (r60 >= 0)
                         & np.isfinite(rng15) & (rng15 >= 1.0))
    return out


def net_primary(d):
    race = d["race"].to_numpy()
    fr = d["fret120"].to_numpy().astype(np.float64)
    net = np.where(race == "TP_FIRST", 2.0, np.where(race == "SL_FIRST", -1.5, fr))
    net = np.where(np.isfinite(net), net, np.nan)
    return net


def boot(x, reps=2000, seed=79):
    x = np.asarray([v for v in x if np.isfinite(v)])
    if x.size < 5:
        return (None, None)
    rng = np.random.default_rng(seed)
    m = np.array([x[rng.integers(0, x.size, x.size)].mean() for _ in range(reps)])
    return (round(float(np.percentile(m, 2.5)), 3), round(float(np.percentile(m, 97.5)), 3))


def phase1(market):
    d = loadp(f"{OUT}/pop_{market}_*.parquet")
    days = sorted(d["day"].unique().to_list())
    cut = days[int(len(days) * 0.7)]
    tr = (d["day"] < cut).to_numpy()
    y = (d["fmax60"].to_numpy() >= 5.0)
    r = rule_scores(d)
    budget = BUDGET_SIG_BARS[market]
    out = dict(market=market, cut_day=cut, n_train=int(tr.sum()), n_oos=int((~tr).sum()),
               budget_raw_rate=round(budget, 5))
    sc = {}
    LEVELS = {"L1": 2.0, "L2": 6.0, "L3": 12.0}     # 알림예산 대비 원신호 비율(쿨다운 손실 보정)
    for name, (score, pre) in r.items():
        s_tr = score[tr & pre]
        thr = {}
        for lv, mult in LEVELS.items():
            q = float(np.clip(1 - budget * mult / max(float(pre[tr].mean()), 1e-9), 0.02, 0.999))
            thr[lv] = round(float(np.quantile(s_tr, q)), 4)
        sc[name] = dict(thr=thr["L2"], thr_levels=thr, pre_rate=round(float(pre.mean()), 4))
    # 모델(로지스틱)
    X = np.column_stack([d[k].to_numpy().astype(np.float64) for k in FEATS])
    med = np.nanmedian(np.where(tr[:, None], X, np.nan), axis=0)
    med = np.where(np.isfinite(med), med, 0.0)
    Xi = np.where(np.isfinite(X), X, med)
    scl = StandardScaler().fit(Xi[tr])
    ok = np.isfinite(d["fmax60"].to_numpy())
    lr = LogisticRegression(max_iter=3000, C=0.5)
    lr.fit(scl.transform(Xi[tr & ok]), y[tr & ok].astype(int))
    p = lr.predict_proba(scl.transform(Xi))[:, 1]
    thrl = {lv: float(np.quantile(p[tr], min(1 - budget * mult, 0.999))) for lv, mult in LEVELS.items()}
    sc["R5_MODEL"] = dict(thr=round(thrl["L2"], 4), thr_levels={k: round(v, 4) for k, v in thrl.items()},
                          pre_rate=1.0, coef={k: round(float(w), 4) for k, w in zip(FEATS, lr.coef_[0])})
    out["rules"] = sc
    out["model"] = dict(med=[float(v) for v in med], mean=[float(v) for v in scl.mean_],
                        scale=[float(v) for v in scl.scale_],
                        coef=[float(v) for v in lr.coef_[0]], intercept=float(lr.intercept_[0]))
    # OOS 평가
    oos = ~tr
    base = float(y[oos & ok].mean())
    ev = dict(base_rate_oos=round(base, 5), rules={})
    for name in list(r) + ["R5_MODEL"]:
        if name == "R5_MODEL":
            score, pre = p, np.ones(d.height, bool)
        else:
            score, pre = r[name]
        for lv, thr in sc[name]["thr_levels"].items():
          fire = pre & (score >= thr)
          okm = ok & oos
          n = int((fire & okm).sum())
          if n == 0:
            continue
          key = f"{name}:{lv}"
          prec5 = float((y[fire & okm]).mean())
          f = d["fmax60"].to_numpy()[fire & okm]
          prec2 = float((f >= 2).mean())
          import d_common as C
          cost = C.MARKETS["UP" if market == "UP90" else market]["cost"] * 100.0
          net = net_primary(d)[fire & okm] - cost
          net2 = net_primary(d)[fire & okm] - 2 * cost
          ev["rules"][key] = dict(n_oos_alerts=n, prec5=round(prec5, 4), lift5=round(prec5 / base, 2),
                                 prec2=round(prec2, 4), net_mean=round(float(np.nanmean(net)), 3),
                                 net_ci=list(boot(net)), net_double_cost=round(float(np.nanmean(net2)), 3),
                                 hold60_mean=round(float(np.nanmean(f)), 3))
    # 0.4초 단위 표본 → 하루 알림 환산
    nd = len([x for x in days if x >= cut])
    sw = json.load(open(f"{OUT}/sweep_{market}.json"))
    scale = sw["eligible"] / max(d.height, 1)
    for name, v in ev["rules"].items():
          v["alerts_per_day_oos"] = round(v["n_oos_alerts"] / max(nd, 1) * scale, 1)
    ev["baseline_alerts_per_day"] = round(sw["eligible"] * BUDGET_SIG_BARS[market] / sw["ndays"], 1) if "ndays" in sw else None
    out["oos"] = ev
    json.dump(out, open(f"{OUT}/rules_{market}.json", "w"), ensure_ascii=False, indent=1)
    print(f"[{market}] rules phase1 done; OOS base={base:.4f}",
          {k: (v["prec5"], v["lift5"], v["net_mean"]) for k, v in ev["rules"].items()})
    return out


if __name__ == "__main__":
    for m in ("KR", "US", "UP90"):
          phase1(m)
