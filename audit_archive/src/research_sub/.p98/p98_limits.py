#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""98차 — 한계 규명: 신규 특징의 정보 중복도·수익 연관성·손익분기 정밀도·표본 요구량.

산출: research/.p98/limits_results.json
"""
from __future__ import annotations

import json
import os
import sys

import numpy as np
import pandas as pd
from sklearn.metrics import roc_auc_score

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import p98_io  # noqa: E402
import p98_auc as A  # noqa: E402

J_E5 = 2


def log(*a):
    print(*a, flush=True)


def dstr_of(day):
    return pd.to_datetime(np.asarray(day) * 86400, unit="s", utc=True).tz_convert("Asia/Seoul").strftime("%Y-%m-%d").to_numpy()


def blocks_by_day(day, m, cap=6000, seed=98):
    rng = np.random.default_rng(seed)
    base = np.flatnonzero(m)
    d = day[base]
    o = np.argsort(d, kind="stable")
    ds, ob = d[o], base[o]
    s = np.r_[0, np.flatnonzero(np.diff(ds) != 0) + 1]
    e = np.r_[s[1:], len(ds)]
    out = []
    for a, b in zip(s, e):
        blk = ob[a:b]
        out.append(np.sort(rng.choice(blk, cap, replace=False)) if len(blk) > cap else blk)
    return out


def auc_diff_ci(xa, xb, y, blocks, B=200, seed=98):
    rng = np.random.default_rng(seed)
    nd = len(blocks)
    v = []
    for _ in range(B):
        r = np.concatenate([blocks[i] for i in rng.integers(0, nd, nd)])
        ok = np.isfinite(xa[r]) & np.isfinite(xb[r])
        yy = y[r][ok]
        if yy.sum() < 10 or yy.sum() == ok.sum():
            continue
        v.append(roc_auc_score(yy, xa[r][ok]) - roc_auc_score(yy, xb[r][ok]))
    if len(v) < 30:
        return [None, None]
    return [round(float(np.percentile(v, 2.5)), 4), round(float(np.percentile(v, 97.5)), 4)]


def run(mkt, spec):
    S = np.load(os.path.join(HERE, f"score_{mkt}.npz"))
    day = S["day"]
    y5 = S["labd5"].reshape(-1)
    net5 = S["net"][:, J_E5].astype(np.float64)
    sp, is_m, mid_m, oos_m = A.splits_of({"day": day}, spec, mkt) if False else (None, None, None, None)
    dstr = dstr_of(day)
    sp = spec["splits"][mkt]
    is_m = dstr <= sp["is_end"]
    oos_m = dstr >= sp["oos_start"]
    val_m = np.isin(day, json.load(open(os.path.join(HERE, "auc_results.json")))[mkt]["is_val_day_list"])

    P = p98_io.load_panel(mkt, ["day", "F", "X", "NF", "rs60", "rs15", "breadth"])
    allnames = A.FULL + A.NEWN
    cols = A.cols_of(P, allnames)

    out = dict(market=mkt)

    # 0) QC: 범위·결측
    qc = {}
    for j, nm in enumerate(A.NEWN):
        v = P["NF"][:, j].astype(np.float64)
        ok = np.isfinite(v)
        if ok.sum() == 0:
            qc[nm] = dict(nan=1.0)
            continue
        qc[nm] = dict(nan=round(float(1 - ok.mean()), 5), min=round(float(np.nanmin(v)), 4),
                      p01=round(float(np.nanpercentile(v, 1)), 4), med=round(float(np.nanmedian(v)), 4),
                      p99=round(float(np.nanpercentile(v, 99)), 4), max=round(float(np.nanmax(v)), 4))
    out["qc"] = qc

    # 1) 중복도: 신규 특징 vs 기존 33의 최대 |Spearman| (표본 20만)
    rng = np.random.default_rng(7)
    sub = np.sort(rng.choice(len(day), min(200_000, len(day)), replace=False))
    Xs = pd.DataFrame({nm: np.asarray(cols[j][sub], np.float64) for j, nm in enumerate(allnames)})
    corr = Xs.corr(method="spearman")
    red = {}
    for nm in A.NEWN:
        row = corr.loc[nm]
        ex = row[[c for c in A.FULL]].abs().sort_values(ascending=False)
        nw = row[[c for c in A.NEWN if c != nm]].abs().sort_values(ascending=False)
        red[nm] = dict(max_abs_corr_existing=round(float(ex.iloc[0]), 3), partner=ex.index[0],
                       max_abs_corr_new=round(float(nw.iloc[0]), 3), partner_new=nw.index[0])
    out["redundancy_vs_existing"] = red

    # 2) 수익 연관성: 특징과 '비용차감 60분 순손익'의 Spearman (IS / OOS)
    prof = {}
    for nm in allnames:
        v = np.asarray(cols[allnames.index(nm)], np.float64)
        r = {}
        for per, m in (("is", is_m), ("oos", oos_m)):
            ok = m & np.isfinite(v) & np.isfinite(net5)
            if ok.sum() < 1000:
                continue
            r[per] = round(float(pd.Series(v[ok]).corr(pd.Series(net5[ok]), method="spearman")), 4)
        prof[nm] = r
    out["spearman_with_net_E5"] = prof

    # 3) 최고 신규 vs 최고 기존 단독 AUC 차이 CI
    single = json.load(open(os.path.join(HERE, "auc_results.json")))[mkt]["single"]
    ranked = sorted(((nm, v["strength_is"]) for nm, v in single.items()), key=lambda z: -z[1])
    best_new = [nm for nm, _ in ranked if nm in A.NEWN][0]
    best_ex = [nm for nm, _ in ranked if nm in A.FULL][0]
    # 방향을 접어(|AUC−0.5|) 비교: 각 특징을 IS 방향으로 부호 정렬해 '판별력'만 비교한다
    def folded(nm):
        v = np.asarray(cols[allnames.index(nm)], np.float64)
        a = single[nm]["auc_is"]
        return -v if a < 0.5 else v
    diffs = {}
    for per, m in (("is", is_m), ("oos", oos_m)):
        bl = blocks_by_day(day, m)
        diffs[per] = auc_diff_ci(folded(best_new), folded(best_ex), y5, bl)
    out["single_auc_top"] = dict(best_new=best_new, best_new_auc_is=single[best_new]["auc_is"],
                                 best_new_auc_oos=single[best_new]["auc_oos"],
                                 best_existing=best_ex, best_existing_auc_is=single[best_ex]["auc_is"],
                                 best_existing_auc_oos=single[best_ex]["auc_oos"],
                                 diff_ci_is=diffs["is"], diff_ci_oos=diffs["oos"])

    # 4) 모델 수준: B−A, C−A AUC 차이 CI (IS-val·OOS)
    sc = {k: S[k].astype(np.float64) for k in ("A_existing33", "B_new36") if k in S}
    if "chosen" in S:
        sc["chosen"] = S["chosen"].astype(np.float64)
    md = {}
    for per, m in (("is_val", val_m), ("oos", oos_m)):
        bl = blocks_by_day(day, m)
        md[per] = {}
        for pair in (("B_new36", "A_existing33"), ("chosen", "A_existing33")):
            a, b = pair
            if a not in sc:
                continue
            md[per][f"{a}-{b}"] = auc_diff_ci(sc[a], sc[b], y5, bl)
            md[per][f"{a}-{b}_auc"] = [round(float(roc_auc_score(y5[m], sc[a][m])), 4),
                                       round(float(roc_auc_score(y5[m], sc[b][m])), 4)]
    out["model_auc_diff"] = md

    # 5) 손익분기 정밀도: p* = −net_miss/(net_hit−net_miss)  (사건=labd5)
    be = {}
    for per, m in (("is", is_m), ("oos", oos_m)):
        mm = m & (y5 == 1)
        mn = m & (y5 == 0)
        if mm.sum() < 20:
            continue
        hit = float(np.nanmean(net5[mm]))
        miss = float(np.nanmean(net5[mn]))
        pstar = -miss / (hit - miss) if hit > miss else None
        be[per] = dict(net_hit=round(hit, 4), net_miss=round(miss, 4), n_hit=int(mm.sum()),
                       breakeven_precision=None if pstar is None else round(pstar, 4),
                       base_rate=round(float(y5[m].mean()), 5),
                       required_lift=None if pstar is None else round(pstar / max(float(y5[m].mean()), 1e-9), 2))
    out["breakeven"] = be

    # 6) US 후보 표본 요구량: 관측 평균/표준편차로 엣지 검정에 필요한 거래 수
    import p98_signal2 as S2
    sig = json.load(open(os.path.join(HERE, "signal2_results.json")))[mkt]
    score = S["chosen"].astype(np.float64)
    score = np.where(np.isfinite(score), score, -1.0)
    pr = S2.rank_in_day(day, score)
    req = {}
    pool_oos = np.flatnonzero(oos_m)
    for n in (5, 20, 60, 200):
        sel = S2.topn_per_day(pool_oos, day, pr, n, S["sym"], S["ts"])
        v = net5[sel]
        v = v[np.isfinite(v)]
        if len(v) < 5:
            continue
        mu, sd = float(v.mean()), float(v.std(ddof=1))
        if mu > 0 and sd > 0:
            need = (1.96 + 0.84) ** 2 * sd ** 2 / mu ** 2
            req[f"top{n}"] = dict(mean=round(mu, 3), sd=round(sd, 3), n_obs=int(len(v)),
                                  n_needed=int(np.ceil(need)),
                                  days_needed=round(float(need / max(len(v) / max(oos_m.sum() * 0, 1) + 1e-9, 1e-9)), 1) if False else
                                  int(np.ceil(need / max(len(v) / 3.0, 1e-9))),
                                  excess_vs_placebo=round(mu - float(sig["by_score"]["chosen"]["budget"][f"top{n}"]["oos"]["placebo"]["net_mean"]), 3))
    out["sample_requirement"] = req
    return out


def main(argv):
    spec = json.load(open("<WORKSPACE>/research/.p97/p97_spec.json"))
    targets = argv[1:] or list(spec["splits"])
    p = os.path.join(HERE, "limits_results.json")
    allr = json.load(open(p)) if os.path.exists(p) else {}
    for m in targets:
        allr[m] = run(m, spec)
        json.dump(allr, open(p, "w"), ensure_ascii=False, indent=1, default=str)
        log(f"[{m}] 저장")
        log(json.dumps({k: allr[m][k] for k in ("single_auc_top", "model_auc_diff", "breakeven", "sample_requirement")},
                       ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main(sys.argv)
