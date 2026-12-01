#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""98차 — 점수 기반 신호의 비용차감 수익성·예산 교락 분리 평가.

핵심 질문
  · 새 특징으로 만든 점수가 '10분+ 조용한 선행' 급등을 실제 돈으로 바꾸는가
  · t+5 진입 시가 · 왕복비용 차감, 일 블록 부트스트랩 95% CI, 상위3건/3일 제외 민감도
  · **원신호 전체(raw)** vs **일 20건 FIFO 예산(budget)** vs **무작위 20건(placebo)** 3분해로
    '예산 효과'와 '선별 실력'을 분리
산출: research/.p98/signal_results.json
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
COST = {"UP": 0.1999, "KR": 0.2999, "US": 0.1999}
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


def cooldown_pick(rows, sym, ts, order_priority, cd=CD):
    """order_priority: 큰 값 우선. 같은 종목 cd초 이내 중복 제거."""
    rows = np.asarray(rows, np.int64)
    if len(rows) == 0:
        return rows
    rows = rows[np.argsort(-order_priority[rows], kind="stable")]
    keep, last = [], {}
    for i in rows:
        s = int(sym[i])
        t = int(ts[i])
        if t - last.get(s, -10 ** 12) >= cd:
            keep.append(i)
            last[s] = t
    return np.array(keep, np.int64)


def per_day_top(rows, day, score, budget):
    """일별 상위 budget개(점수순) — 쿨다운 전 후보."""
    if len(rows) == 0:
        return rows
    order = np.lexsort((-score[rows], day[rows]))
    rows = rows[order]
    d = day[rows]
    start = np.r_[0, np.flatnonzero(np.diff(d) != 0) + 1]
    lens = np.diff(np.r_[start, len(rows)])
    ranks = np.arange(len(rows)) - np.repeat(start, lens)
    return rows[ranks < budget]


def day_boot_ci(v, d, rows=None, B=1000, seed=98):
    if rows is not None:
        v, d = v[rows], d[rows]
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


def metrics(net, labd5, day, rows):
    if len(rows) == 0:
        return dict(n=0)
    v = net[rows, J_E5]
    ok = np.isfinite(v)
    r = rows[ok]
    if len(r) < 5:
        return dict(n=int(len(r)))
    v = net[r, J_E5]
    days = np.unique(day[r])
    pbd = {str(int(d)): round(float(np.mean(net[r[day[r] == d], J_E5])), 3) for d in days}
    srt = np.sort(v)[::-1]
    out = dict(n=int(len(r)), days=int(len(days)), per_day=round(len(r) / len(days), 2),
               net_E5=round(float(v.mean()), 4), med_E5=round(float(np.median(v)), 4),
               win=round(float((v > 0).mean()), 4), ci=day_boot_ci(net[:, J_E5], day, rows=r, B=1000),
               net_E1=round(float(np.mean(net[r, J_E1])), 4), net_E3=round(float(np.mean(net[r, J_E3])), 4),
               net_tp3=round(float(np.mean(net[r, J_TP3])), 4), net_tp5_120=round(float(np.mean(net[r, J_TP5])), 4),
               ex_top3=round(float(np.mean(srt[3:])), 4) if len(srt) > 4 else None,
               pos_days=int(sum(1 for x in pbd.values() if x > 0)), per_day_pnl=pbd,
               prec_labd5=round(float(labd5[r].mean()), 5))
    if len(days) > 4:
        drops = sorted(pbd.items(), key=lambda kv: -kv[1])[:3]
        m = np.isin(day[r], [int(k) for k, _ in drops])
        out["ex_top3_days"] = round(float(np.mean(v[~m])), 4)
    hit = labd5[r] == 1
    out["net_hit"] = round(float(np.mean(v[hit])), 4) if hit.sum() >= 3 else None
    out["net_miss"] = round(float(np.mean(v[~hit])), 4) if (~hit).sum() >= 3 else None
    out["n_hit"] = int(hit.sum())
    return out


def placebo(net, labd5, day, pool_rows, budget, draws=200, seed=98):
    rng = np.random.default_rng(seed)
    vals, precs = [], []
    pool = np.asarray(pool_rows, np.int64)
    if len(pool) == 0:
        return None
    dd = day[pool]
    blocks = {int(d): pool[dd == d] for d in np.unique(dd)}
    for _ in range(draws):
        picks = []
        for d, rows in blocks.items():
            if len(rows) <= budget:
                picks.append(rows)
            else:
                picks.append(rng.choice(rows, budget, replace=False))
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
                prec_mean=round(float(np.mean(precs)), 5), share_net_pos=round(float(np.mean(np.array(vals) > 0)), 3))


def run(mkt, spec, val_days=None):
    S = np.load(os.path.join(HERE, f"score_{mkt}.npz"))
    day, ts, sym, tod = S["day"], S["ts"], S["sym"], S["tod"]
    net = np.zeros((len(day), 8), np.float32)
    net[:, [J_E1, J_E3, J_E5, J_TP3, J_TP5]] = S["net"][:, [0, 1, 2, 3, 4]]
    labd5 = S["labd5"].reshape(-1)
    lab0_3 = S["lab0_3"].reshape(-1)
    sp, is_m, mid_m, oos_m = splits(day, spec, mkt)
    uni = {per: dict(net_E5=round(float(np.nanmean(net[m, J_E5])), 4),
                     n=int(m.sum()), days=int(len(np.unique(day[m]))))
           for per, m in (("is", is_m), ("mid", mid_m), ("oos", oos_m)) if m.any()}
    # 완전예지 상한(사건 자체의 t+5 순손익)
    for per, m in (("is", is_m), ("oos", oos_m)):
        mm = m & (labd5 == 1)
        if mm.sum() > 5:
            uni[per]["labd5_ceiling_E5"] = round(float(np.nanmean(net[mm, J_E5])), 4)
            uni[per]["labd5_n"] = int(mm.sum())
    res = dict(market=mkt, cost_rt_pct=COST[mkt], split=sp, universe=uni,
               base_labd5=round(float(labd5.mean()), 5), base_lab0_3=round(float(lab0_3.mean()), 4))
    log(f"[{mkt}] universe {uni}")

    out = {}
    for skey in ("chosen", "A_existing33", "B_new36"):
        score = S[skey].astype(np.float64)
        ok = np.isfinite(score)
        per_budget = {}
        cal = is_m & ok if val_days is None else np.isin(day, val_days) & ok
        for budget in (5, 20, 60):
            n_cal_days = len(np.unique(day[cal]))
            want = min(int(budget * n_cal_days), int(cal.sum()) - 50)
            thr = float(np.quantile(score[cal], 1.0 - want / max(int(cal.sum()), 1)))
            entry = dict(thr=round(thr, 6), budget=budget, periods={})
            for per, m in (("mid", mid_m), ("oos", oos_m)):
                if not m.any():
                    continue
                cand = np.flatnonzero(m & ok & (score >= thr))
                # raw: 임계 통과 전체(쿨다운만)
                raw = cooldown_pick(cand, sym, ts, score)
                # budget: 일별 상위 N → 쿨다운 → N
                bud = cooldown_pick(per_day_top(cand, day, score, budget), sym, ts, score)
                bud = per_day_top(bud, day, score, budget)
                d = dict(raw=metrics(net, labd5, day, raw), budget=metrics(net, labd5, day, bud),
                         n_cand=int(len(cand)),
                         placebo=placebo(net, labd5, day, np.flatnonzero(m), budget),
                         placebo_cand=placebo(net, labd5, day, cand, budget),
                         universe=dict(net_E5=round(float(np.nanmean(net[m, J_E5])), 4), n=int(m.sum())))
                entry["periods"][per] = d
                log(f"[{mkt}] {skey} b{budget} {per}: raw {d['raw'].get('net_E5')} (n={d['raw'].get('n')}) · "
                    f"budget {d['budget'].get('net_E5')} (n={d['budget'].get('n')}, CI {d['budget'].get('ci')}) · "
                    f"placebo {d['placebo']['net_mean'] if d['placebo'] else None}")
            per_budget[f"b{budget}"] = entry
        out[skey] = per_budget

    # 점수 10분위 단조성(IS 임계로 OOS에 적용) — 점수가 실제로 순서를 만드는지
    score = S["chosen"].astype(np.float64)
    ok = np.isfinite(score)
    cal = np.isin(day, val_days) & ok if val_days is not None else is_m & ok
    qs = np.quantile(score[cal], np.linspace(0.1, 0.9, 9))
    dec = {}
    bins = np.digitize(score, qs)
    for b in range(10):
        m = oos_m & ok & (bins == b)
        if m.sum() < 50:
            continue
        dec[f"d{b + 1}"] = dict(n=int(m.sum()), net_E5=round(float(np.nanmean(net[m, J_E5])), 4),
                                prec_labd5=round(float(labd5[m].mean()), 5),
                                prec_lab0_3=round(float(lab0_3[m].mean()), 4))
    res["decile_oos"] = dec
    res["by_budget"] = out

    # 단일특징 규칙 비교(최강 기존 특징 dist_dh 하위분위 + 예산 20)
    P = p98_io.load_panel(mkt, ["X", "day", "labd"])
    dist_dh = P["X"][:, 10]
    thr = float(np.nanquantile(dist_dh[is_m], 0.05))
    cand = np.flatnonzero(is_m & (dist_dh <= thr))
    res["rule_dist_dh05_is"] = dict(thr=round(thr, 4), n=int(len(cand)),
                                    net_E5=round(float(np.nanmean(net[cand, J_E5])), 4),
                                    prec_labd5=round(float(labd5[cand].mean()), 5))
    for per, m in (("oos", oos_m),):
        c2 = np.flatnonzero(m & (dist_dh <= thr))
        bud = per_day_top(cooldown_pick(c2, sym, ts, -dist_dh), day, score, 20)
        res["rule_dist_dh05_oos"] = dict(n_cand=int(len(c2)),
                                         raw=metrics(net, labd5, day, c2),
                                         budget20=metrics(net, labd5, day, bud))
    return res


def main(argv):
    spec = json.load(open("<WORKSPACE>/research/.p97/p97_spec.json"))
    targets = argv[1:] or list(spec["splits"])
    p = os.path.join(HERE, "signal_results.json")
    allr = json.load(open(p)) if os.path.exists(p) else {}
    auc = json.load(open(os.path.join(HERE, "auc_results.json"))) if os.path.exists(os.path.join(HERE, "auc_results.json")) else {}
    for m in targets:
        vd = auc.get(m, {}).get("is_val_day_list")
        allr[m] = run(m, spec, vd)
        json.dump(allr, open(p, "w"), ensure_ascii=False, indent=1, default=str)
        log(f"[{m}] 저장")


if __name__ == "__main__":
    main(sys.argv)
