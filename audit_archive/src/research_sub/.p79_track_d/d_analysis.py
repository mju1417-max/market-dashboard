#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P79 트랙D 분석 — 청산구조 비교(4항②)·지연/유효시간(4항③)·기준선 정밀도.

사용: d_analysis.py
산출: out/analysis_exits_<m>.json, out/baseline_precision.json
"""
from __future__ import annotations

import glob
import json
import os
import sys

import numpy as np
import polars as pl

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import d_common as C

OUT = "<WORKSPACE>/research/.p79_track_d/out"
RULES = ["TP2SL15", "PRIORLOW", "TRAIL", "BE_TRAIL", "TP2_TRAIL", "FIX60", "FIX120"]
COST = {"KR": 0.41, "US": 0.20, "UP": 0.20}


def boot(x, reps=2000, seed=79):
    x = np.asarray([v for v in x if np.isfinite(v)])
    if x.size < 5:
        return (None, None, int(x.size))
    rng = np.random.default_rng(seed)
    m = np.array([x[rng.integers(0, x.size, x.size)].mean() for _ in range(reps)])
    return (round(float(np.percentile(m, 2.5)), 3), round(float(np.percentile(m, 97.5)), 3), int(x.size))


def portfolio(recs, rule, slots=3, cooldown=3600, e0=100.0, cost=0.0):
    tr = sorted([r for r in recs if np.isfinite(r[f"{rule}_net"]) and np.isfinite(r[f"{rule}_exit"])],
                key=lambda r: r["ts"])
    open_until, last, filled = [], {}, []
    for r in tr:
        s = r["symbol"]
        if s in last and r["ts"] - last[s] < cooldown:
            continue
        open_until = [x for x in open_until if x > r["ts"]]
        if len(open_until) >= slots:
            continue
        open_until.append(r[f"{rule}_exit"])
        last[s] = r["ts"]
        filled.append(r)
    if not filled:
        return dict(n=0)
    filled.sort(key=lambda r: r[f"{rule}_exit"])
    eq, peak, mdd, curve = e0, e0, 0.0, []
    for r in filled:
        net = (r[f"{rule}_net"] - cost) / 100.0
        eq *= (1 + net / slots)
        peak = max(peak, eq)
        mdd = max(mdd, (peak - eq) / peak)
        curve.append(round(eq, 2))
    return dict(n=len(filled), final_capital=round(eq, 2), ret_pct=round(eq / e0 * 100 - 100, 2),
                mdd_pct=round(mdd * 100, 2))


def _fin(x):
    return x is not None and np.isfinite(x)


def analyze(market):
    d = pl.read_parquet(f"{OUT}/exits_{market}.parquet")
    cost = COST[market]
    recs = d.to_dicts()
    res = dict(market=market, n=d.height, cost_pct=cost, by_pattern={})
    cat = {
        "A_small_upside": lambda r: r["fmax120"] < 1.0,
        "B_gave_back": lambda r: r["fmax120"] >= 2.0 and (r["TP2SL15_net"] - cost) < 0.5,
        "C_other": lambda r: not (r["fmax120"] < 1.0 or (r["fmax120"] >= 2.0 and (r["TP2SL15_net"] - cost) < 0.5)),
    }
    def agg(rs):
        out = {}
        for rule in RULES:
            x = np.array([r[f"{rule}_net"] - cost for r in rs if _fin(r[f"{rule}_net"])])
            hd = np.array([r[f"{rule}_hold"] for r in rs if _fin(r[f"{rule}_hold"])])
            if x.size == 0:
                continue
            out[rule] = dict(n=int(x.size), net_mean=round(float(x.mean()), 3),
                             win_rate=round(float((x > 0).mean()), 4),
                             median_hold_min=round(float(np.median(hd)), 1) if hd.size else None,
                             ci=list(boot(x))[:2], port=portfolio(rs, rule, cost=cost))
        return out
    res["overall"] = agg(recs)
    for k, f in cat.items():
        sub = [r for r in recs if f(r)]
        res["category_share"] = res.get("category_share", {})
        res["category_share"][k] = round(len(sub) / max(len(recs), 1), 4)
        res["category_" + k] = agg(sub)
    for pat in ("P1_QUIET_BOTTOM", "P2_PULLBACK", "P3_REL_STRENGTH", "P4_SQUEEZE_BREAKOUT",
                "P5_QB_REL", "B_GEN3", "N1_LOWVOL_INFLOW"):
        sub = [r for r in recs if r["pattern"] == pat]
        if len(sub) >= 50:
            res["by_pattern"][pat] = dict(n=len(sub), **agg(sub))
    # 지연·유효시간
    dl_res = {}
    for dl in (120, 300, 600):
        col = f"d{dl}_net"
        sub = [r for r in recs if _fin(r[col])]
        valid = [r for r in sub if r[f"d{dl}_valid"] == 1]
        x = np.array([r[col] - cost for r in sub])
        xv = np.array([r[col] - cost for r in valid])
        mv = np.array([r[f"d{dl}_move"] for r in sub])
        im = np.array([r["TP2SL15_net"] - cost for r in recs if _fin(r["TP2SL15_net"])])
        dl_res[f"{dl}"] = dict(n=int(x.size), n_valid=int(len(valid)),
                               valid_share=round(len(valid) / max(len(sub), 1), 4),
                               net_mean=round(float(x.mean()), 3),
                               net_mean_valid=round(float(xv.mean()), 3) if xv.size else None,
                               ci=list(boot(x))[:2],
                               entry_move_mean=round(float(np.mean(mv)), 3),
                               entry_move_median=round(float(np.median(mv)), 3),
                               prec_fmax5=round(float(np.mean([r["fmax120"] >= 5 for r in sub])), 4),
                               net_gain_vs_immediate=round(float(x.mean() - im.mean()), 3) if im.size else None)
    im_prec = float(np.mean([r["fmax120"] >= 5 for r in recs]))
    _imm = [r["TP2SL15_net"] - cost for r in recs if _fin(r["TP2SL15_net"])]
    dl_res["immediate"] = dict(n=len(_imm), net_mean=round(float(np.mean(_imm)), 3),
                               prec_fmax5=round(im_prec, 4))
    # 종목별 60분 쿨다운 중복(같은 진입 반복) 제거 후 대표값
    seen, uniq = set(), []
    for r in sorted(recs, key=lambda x: x["ts"]):
        k = (r["symbol"], r["pattern"], r["ts"] // 3600)
        if k in seen:
            continue
        seen.add(k); uniq.append(r)
    res["dedup_hourly"] = dict(n=len(uniq), **agg(uniq))
    res["delay"] = dl_res
    json.dump(res, open(f"{OUT}/analysis_exits_{market}.json", "w"), ensure_ascii=False, indent=1)
    print(f"[{market}] exits analysis done; overall",
          {k: v["net_mean"] for k, v in res["overall"].items()})
    return res


def baseline_precision():
    P78 = "<WORKSPACE>/research/.p78_work/out"
    EX = ("P1_QUIET_BOTTOM", "P2_PULLBACK", "P3_REL_STRENGTH", "P4_SQUEEZE_BREAKOUT", "P5_QB_REL", "B_GEN3")
    src = {"KR": f"{P78}/signals_KR_full_part*.parquet", "US": f"{P78}/signals_US_regular_part*.parquet",
           "UP90": f"{OUT}/signals_UP90.parquet"}
    out = {}
    for m in ("KR", "US", "UP90"):
        fs = sorted(glob.glob(f"{OUT}/pop_{m}_*.parquet"))
        pop = pl.concat([pl.read_parquet(f) for f in fs], how="vertical_relaxed")
        fs2 = sorted(glob.glob(src[m]))
        sg = pl.concat([pl.read_parquet(f) for f in fs2], how="vertical_relaxed") if len(fs2) > 1 else pl.read_parquet(fs2[0])
        sg = sg.filter(pl.col("pattern").is_in(EX)).select(["symbol", "ts"])
        sgd = {k[0]: set(v["ts"].to_list()) for k, v in sg.group_by("symbol")}
        s = pop["symbol"].to_numpy(); t = pop["ts"].to_numpy()
        f60 = pop["fmax60"].to_numpy(); f120 = pop["fmax120"].to_numpy()
        same = np.array([t[i] in sgd.get(s[i], ()) for i in range(len(t))])
        prior = np.zeros(len(t), bool)
        sgl = {k[0]: np.sort(np.array(v["ts"].to_list(), dtype=np.int64)) for k, v in sg.group_by("symbol")}
        for i in range(len(t)):
            a = sgl.get(s[i])
            if a is None or a.size == 0:
                continue
            j = np.searchsorted(a, t[i], side="right") - 1
            if j >= 0 and t[i] - a[j] <= 3600:
                prior[i] = True
        ok = np.isfinite(f60)
        base = float((f60[ok] >= 5).mean())
        out[m] = dict(base_rate_5=round(base, 5),
                      n_signal_bars=int(same.sum()),
                      prec5_same_bar=round(float((f60[same & ok] >= 5).mean()), 4) if same.any() else None,
                      lift_same_bar=round(float((f60[same & ok] >= 5).mean()) / base, 2) if same.any() else None,
                      prec5_prior60=round(float((f60[prior & ok] >= 5).mean()), 4),
                      lift_prior60=round(float((f60[prior & ok] >= 5).mean()) / base, 2),
                      share_bars_prior60=round(float(prior.mean()), 4),
                      prec2_same_bar=round(float((f60[same & ok] >= 2).mean()), 4) if same.any() else None)
        print(m, out[m])
    json.dump(out, open(f"{OUT}/baseline_precision.json", "w"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "baseline":
        baseline_precision()
    else:
        for m in ("KR", "US", "UP"):
            analyze(m)
