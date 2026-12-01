#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""98차 v2 — 점수의 수익성 검정: 당일 내 순위(인과·체제적응) 기준.

왜 v2인가
  고정 임계(IS-val 점수 분위)는 체제가 바뀌면 점수 분포가 이동해 OOS 신호 수가 붕괴했다
  (KR 20건/일 목표 → OOS 1건). 운영 선택은 어차피 '당일 상위 N'이므로, **당일 내 순위**를
  기준으로 삼는다(그날의 다른 종목 점수만 사용 = 인과).

검정
  A. 점수 10분위(당일 내) 별 t+5 비용차감 순손익 — 점수가 수익 순서를 만드는가(단조성)
  B. 일 top-N(N=5/20/60/200) 예산 선택 vs 같은 풀 무작위 N/day(placebo) — 순위 실력 vs 예산 효과
  C. 눌림 필터(IS 분위) × 순위 선택, 그리고 순위를 다른 특징(daypos/ret5/dist_dh)으로 바꾼 대조
  모든 값은 t+5 진입 시가 − 왕복비용, 일 블록 부트스트랩 95% CI, 상위3건/3일 제외 병기.
산출: research/.p98/signal2_results.json
"""
from __future__ import annotations

import json
import os
import sys

import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import p98_io  # noqa: E402

J_E5, J_E1, J_E3, J_TP3, J_TP5 = 2, 0, 1, 3, 4
CD = 1800


def log(*a):
    print(*a, flush=True)


def dstr_of(day):
    return pd.to_datetime(np.asarray(day) * 86400, unit="s", utc=True).tz_convert("Asia/Seoul").strftime("%Y-%m-%d").to_numpy()


def splits(day, spec, mkt):
    dstr = dstr_of(day)
    sp = spec["splits"][mkt]
    is_m = dstr <= sp["is_end"]
    oos_m = dstr >= sp["oos_start"]
    mid_m = ((dstr >= sp["mid_start"]) & (dstr <= sp["mid_end"])) if sp.get("mid_start") else np.zeros(len(dstr), bool)
    return sp, is_m, mid_m, oos_m


def rank_in_day(day, score):
    """당일 내 내림차순 순위(1=최고). 인과: 그날 점수만 사용."""
    s = pd.Series(score)
    return s.groupby(pd.Series(day)).rank(ascending=False, method="first").to_numpy()


def cooldown_pick(rows, sym, ts, pr, cd=CD):
    rows = np.asarray(rows, np.int64)
    if len(rows) == 0:
        return rows
    rows = rows[np.argsort(-pr[rows], kind="stable")]
    keep, last = [], {}
    for i in rows:
        s = int(sym[i])
        t = int(ts[i])
        if t - last.get(s, -10 ** 12) >= cd:
            keep.append(int(i))
            last[s] = t
    return np.array(keep, np.int64)


def day_boot_ci(v, d, B=1000, seed=98):
    ok = np.isfinite(v)
    v, d = v[ok], d[ok]
    if len(v) < 5:
        return [None, None]
    o = np.argsort(d, kind="stable")
    v, d = v[o], d[o]
    starts = np.r_[0, np.flatnonzero(np.diff(d) != 0) + 1]
    ends = np.r_[starts[1:], len(v)]
    blocks = [v[s:e] for s, e in zip(starts, ends)]
    rng = np.random.default_rng(seed)
    ms = np.empty(B)
    for b in range(B):
        pick = rng.integers(0, len(blocks), len(blocks))
        ms[b] = np.concatenate([blocks[i] for i in pick]).mean()
    return [round(float(np.percentile(ms, 2.5)), 4), round(float(np.percentile(ms, 97.5)), 4)]


def metrics(net, labd5, lab0_3, day, rows):
    if len(rows) == 0:
        return dict(n=0)
    r = rows[np.isfinite(net[rows, J_E5])]
    if len(r) < 5:
        return dict(n=int(len(r)))
    v = net[r, J_E5]
    days = np.unique(day[r])
    pbd = {str(int(d)): round(float(np.mean(net[r[day[r] == d], J_E5])), 3) for d in days}
    srt = np.sort(v)[::-1]
    out = dict(n=int(len(r)), days=int(len(days)), per_day=round(len(r) / len(days), 2),
               net_E5=round(float(v.mean()), 4), med_E5=round(float(np.median(v)), 4),
               win=round(float((v > 0).mean()), 4), ci=day_boot_ci(net[:, J_E5], day, B=1000) if False else None,
               net_E1=round(float(np.mean(net[r, J_E1])), 4), net_E3=round(float(np.mean(net[r, J_E3])), 4),
               net_tp3=round(float(np.mean(net[r, J_TP3])), 4),
               net_tp5_120=round(float(np.mean(net[r, J_TP5])), 4) if np.isfinite(net[r, J_TP5]).all() else None,
               ex_top3=round(float(np.mean(srt[3:])), 4) if len(srt) > 4 else None,
               pos_days=int(sum(1 for x in pbd.values() if x > 0)), per_day_pnl=pbd,
               prec_labd5=round(float(labd5[r].mean()), 5), prec_lab0_3=round(float(lab0_3[r].mean()), 4),
               n_hit=int(labd5[r].sum()))
    out["ci"] = day_boot_ci(v, day[r])
    if len(days) > 4:
        drops = sorted(pbd.items(), key=lambda kv: -kv[1])[:3]
        m = np.isin(day[r], [int(k) for k, _ in drops])
        out["ex_top3_days"] = round(float(np.mean(v[~m])), 4)
    hit = labd5[r] == 1
    out["net_hit"] = round(float(np.mean(v[hit])), 4) if hit.sum() >= 3 else None
    out["net_miss"] = round(float(np.mean(v[~hit])), 4) if (~hit).sum() >= 3 else None
    return out


def placebo(net, labd5, day, pool_rows, budget, draws=200, seed=98):
    pool = np.asarray(pool_rows, np.int64)
    if len(pool) == 0:
        return None
    rng = np.random.default_rng(seed)
    dd = day[pool]
    blocks = {int(d): pool[dd == d] for d in np.unique(dd)}
    vals, precs = [], []
    for _ in range(draws):
        picks = [rows if len(rows) <= budget else rng.choice(rows, budget, replace=False) for rows in blocks.values()]
        r = np.concatenate(picks)
        v = net[r, J_E5]
        ok = np.isfinite(v)
        if ok.sum() < 5:
            continue
        vals.append(float(np.mean(v[ok])))
        precs.append(float(labd5[r[ok]].mean()))
    if not vals:
        return None
    return dict(draws=len(vals), net_mean=round(float(np.mean(vals)), 4),
                net_p5=round(float(np.percentile(vals, 5)), 4), net_p95=round(float(np.percentile(vals, 95)), 4),
                prec_mean=round(float(np.mean(precs)), 5), share_pos=round(float(np.mean(np.array(vals) > 0)), 3))


def topn_per_day(rows, day, pr, n, sym, ts):
    if len(rows) == 0:
        return rows
    keep = rows[np.lexsort((pr[rows], day[rows]))]
    d = day[keep]
    start = np.r_[0, np.flatnonzero(np.diff(d) != 0) + 1]
    lens = np.diff(np.r_[start, len(keep)])
    ranks = np.arange(len(keep)) - np.repeat(start, lens)
    sel = keep[ranks < n]
    return cooldown_pick(sel, sym, ts, pr)


def run(mkt, spec):
    S = np.load(os.path.join(HERE, f"score_{mkt}.npz"))
    day, ts, sym = S["day"], S["ts"], S["sym"]
    net = np.zeros((len(day), 8), np.float32)
    net[:, [J_E1, J_E3, J_E5, J_TP3, J_TP5]] = S["net"][:, [0, 1, 2, 3, 4]]
    labd5, lab0_3 = S["labd5"].reshape(-1), S["lab0_3"].reshape(-1)
    sp, is_m, mid_m, oos_m = splits(day, spec, mkt)
    auc = json.load(open(os.path.join(HERE, "auc_results.json")))
    val_m = np.isin(day, auc[mkt]["is_val_day_list"])

    P = p98_io.load_panel(mkt, ["X", "NF", "day"])
    dist_dh = P["X"][:, 10].astype(np.float64)
    daypos = P["X"][:, 11].astype(np.float64)

    uni = {}
    for per, m in (("is_val", val_m), ("mid", mid_m), ("oos", oos_m)):
        if m.sum() < 100:
            continue
        uni[per] = dict(net_E5=round(float(np.nanmean(net[m, J_E5])), 4), n=int(m.sum()),
                        days=int(len(np.unique(day[m]))),
                        labd5_rate=round(float(labd5[m].mean()), 5))
        mm = m & (labd5 == 1)
        if mm.sum() > 5:
            uni[per]["labd5_ceiling_E5"] = round(float(np.nanmean(net[mm, J_E5])), 4)
    res = dict(market=mkt, universe=uni, split=sp)

    out = {}
    for skey in ("chosen", "A_existing33", "B_new36"):
        score = S[skey].astype(np.float64)
        if not np.isfinite(score).all():
            score = np.where(np.isfinite(score), score, -1.0)
        pr = rank_in_day(day, score)
        # A. 당일 내 10분위
        nday = pd.Series(day).map(pd.Series(day).value_counts()).to_numpy()
        dec = np.clip(np.floor((pr - 1) / np.maximum(nday, 1) * 10).astype(int), 0, 9)
        deco = {}
        for per, m in (("is_val", val_m), ("mid", mid_m), ("oos", oos_m)):
            if m.sum() < 100:
                continue
            rowsm = {}
            for b in range(10):
                mb = m & (dec == b)
                if mb.sum() < 30:
                    continue
                rowsm[f"d{b + 1}(top{10 - b})"] = dict(n=int(mb.sum()),
                                                     net_E5=round(float(np.nanmean(net[mb, J_E5])), 4),
                                                     prec_labd5=round(float(labd5[mb].mean()), 5),
                                                     prec_lab0_3=round(float(lab0_3[mb].mean()), 4))
            deco[per] = rowsm
        # B. top-N/day vs placebo
        bud = {}
        for n in (5, 20, 60, 200):
            per_out = {}
            for per, m in (("is_val", val_m), ("mid", mid_m), ("oos", oos_m)):
                if m.sum() < 100:
                    continue
                pool = np.flatnonzero(m)
                sel = topn_per_day(pool, day, pr, n, sym, ts)
                per_out[per] = dict(sel=metrics(net, labd5, lab0_3, day, sel),
                                    placebo=placebo(net, labd5, day, pool, n))
            bud[f"top{n}"] = per_out
        out[skey] = dict(decile=deco, budget=bud)
        log(f"[{mkt}] {skey} 완료")

    # C. 눌림 필터 × 순위 (IS 분위 임계) + 대조(순위를 다른 특징으로 교체)
    filt = {}
    for qname, q in (("q05", 0.05), ("q10", 0.10), ("q20", 0.20)):
        thr = float(np.nanquantile(dist_dh[is_m], q))
        cand_is = np.flatnonzero(is_m & (dist_dh <= thr))
        fo = dict(thr=round(thr, 4), is_raw=metrics(net, labd5, lab0_3, day, cand_is),
                  is_raw_placebo=placebo(net, labd5, day, np.flatnonzero(is_m), 20))
        for per, m in (("is_val", val_m), ("mid", mid_m), ("oos", oos_m)):
            if m.sum() < 100:
                continue
            cand = np.flatnonzero(m & (dist_dh <= thr))
            if len(cand) < 20:
                fo[per] = dict(n_cand=int(len(cand)))
                continue
            prs = {k: rank_in_day(day, v) for k, v in
                   (("score", S["chosen"].astype(np.float64)), ("daypos", daypos), ("dist_dh", -dist_dh))}
            d = dict(n_cand=int(len(cand)), raw=metrics(net, labd5, lab0_3, day, cand))
            for rk, prv in prs.items():
                d[f"top20_{rk}"] = metrics(net, labd5, lab0_3, day, topn_per_day(cand, day, prv, 20, sym, ts))
            d["placebo20_in_cand"] = placebo(net, labd5, day, cand, 20)
            fo[per] = d
        filt[qname] = fo
    res["pullback_filter"] = filt
    res["by_score"] = out
    return res


def main(argv):
    spec = json.load(open("<WORKSPACE>/research/.p97/p97_spec.json"))
    targets = argv[1:] or list(spec["splits"])
    p = os.path.join(HERE, "signal2_results.json")
    allr = json.load(open(p)) if os.path.exists(p) else {}
    for m in targets:
        allr[m] = run(m, spec)
        json.dump(allr, open(p, "w"), ensure_ascii=False, indent=1, default=str)
        log(f"[{m}] 저장")


if __name__ == "__main__":
    main(sys.argv)
