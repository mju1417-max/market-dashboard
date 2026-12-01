#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P102 stage2 — 상대(같은 날 대조) 분리도: 규칙이 '그날의 급등'을 골라내는가 + 시장 베타 제거 손익."""
import os
import sys
import json

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p102_core as PC

B = 2000
SPLIT = {"UP90": 55, "UP": 12, "UPL": 12, "KR": 8, "US": 10}
WARM = {"UP90": 22, "UP": 8, "UPL": 8, "KR": 5, "US": 6}
LIQ = {"UP90": 1e8, "UP": 5e7, "UPL": 1e7, "KR": 3e8, "US": 2e7}


def boot_ci(x, day, B=B, seed=7):
    x = np.asarray(x, float); day = np.asarray(day)
    if len(x) < 5:
        return (np.nan, np.nan)
    ud = np.unique(day); rng = np.random.default_rng(seed)
    o = np.argsort(day); xs, ds = x[o], day[o]
    st = np.searchsorted(ds, ud); en = np.searchsorted(ds, ud, side="right")
    means = np.empty(B)
    for b in range(B):
        pick = rng.integers(0, len(ud), len(ud))
        means[b] = np.concatenate([xs[st[p]:en[p]] for p in pick]).mean()
    return float(np.percentile(means, 2.5)), float(np.percentile(means, 97.5))


def auc(x, y):
    m = np.isfinite(x)
    x, y = x[m], y[m]
    if y.sum() < 5 or (~y).sum() < 5:
        return np.nan
    r = np.argsort(np.argsort(x)) + 1.0
    n1, n0 = y.sum(), (~y).sum()
    return float((r[y].sum() - n1 * (n1 + 1) / 2) / (n1 * n0))


def stats(x, day, cost_extra=0.0, extra_cost=None):
    extra_cost = cost_extra if extra_cost is None else extra_cost
    x = np.asarray(x, float); m = np.isfinite(x); x = x[m] - extra_cost; d = np.asarray(day)[m]
    if len(x) == 0:
        return dict(n=0)
    lo, hi = boot_ci(x, d); s = np.sort(x)
    den = -s[s < 0].sum()
    return dict(n=int(len(x)), mean=round(float(x.mean()), 3), win=round(float((x > 0).mean()), 3),
                ci=[round(lo, 3), round(hi, 3)],
                ex_top1=round(float(s[:-1].mean()), 3) if len(s) > 1 else None,
                ex_top3=round(float(s[:-3].mean()), 3) if len(s) > 4 else None,
                ex_top5=round(float(s[:-5].mean()), 3) if len(s) > 6 else None,
                pf=round(float(s[s > 0].sum() / den), 2) if den > 0 else None)


def rel_stats(x, x_day_mean, day):
    x = np.asarray(x, float); r = x - np.asarray(x_day_mean, float)
    m = np.isfinite(r)
    if m.sum() == 0:
        return dict(n=0)
    lo, hi = boot_ci(r[m], np.asarray(day)[m])
    return dict(n=int(m.sum()), rel=round(float(r[m].mean()), 3), ci=[round(lo, 3), round(hi, 3)],
                pos_days=round(float(np.mean([np.nanmean(r[m][np.asarray(day)[m] == d]) > 0
                                              for d in np.unique(np.asarray(day)[m])])), 3))


def per_date_lift(hit, base_hit, day, min_n=30):
    out = []
    for d in np.unique(day):
        m = day == d
        if m.sum() < min_n or base_hit[m].mean() <= 0:
            continue
        out.append(hit[m].mean() / base_hit[m].mean())
    return (float(np.median(out)), float(np.mean(out)), len(out)) if out else (np.nan, np.nan, 0)


def prep(mkt):
    tdec = PC.T_DEC[mkt]; g = PC.load(mkt); P = PC.daily_panel(g)
    F, P, Pt = PC.feats(g, tdec, panels=P)
    L = PC.labels(g, tdec, PC.HORIZONS[mkt], PC.COST[mkt], panels=P)
    D, NS, S = g["K"].shape
    tv21 = PC.roll_stat(P["DTV"], 21, np.nanmean, 10)
    valid = (tv21 >= LIQ[mkt]) & np.isfinite(Pt) & (np.arange(D)[:, None] >= WARM[mkt])
    dayg = np.broadcast_to(np.arange(D)[:, None], (D, S))
    return g, P, F, L, valid, dayg, D, S


def day_base(ret, valid, dayg, D):
    base = np.full((D, 1), np.nan)
    for d in range(D):
        m = valid[d] & np.isfinite(ret[d])
        if m.sum() >= 5:
            base[d, 0] = np.mean(ret[d][m])
    return np.broadcast_to(base, ret.shape)


def main(mkt):
    cost = PC.COST[mkt]; g, P, F, L, valid, dayg, D, S = prep(mkt)
    sp = SPLIT[mkt]
    res = dict(market=mkt, split_day=int(g["days"][sp]), split_idx=int(sp), cost=cost, sep={}, rules={},
               base={}, ls={})
    for H in PC.HORIZONS[mkt]:
        ret = L[f"ret{H}"]; mfe = L[f"mfe{H}"]
        db = day_base(ret, valid, dayg, D)
        m = valid & np.isfinite(ret)
        res["base"][f"h{H}"] = dict(
            all=stats(ret[m], dayg[m]),
            is_tr=stats(ret[m & (dayg < sp - 10)], dayg[m & (dayg < sp - 10)]),
            is_va=stats(ret[m & (dayg >= sp - 10) & (dayg < sp)], dayg[m & (dayg >= sp - 10) & (dayg < sp)]),
            oos=stats(ret[m & (dayg >= sp)], dayg[m & (dayg >= sp)]),
            pos5=round(float((ret[m] >= 5).mean()), 3), pos10=round(float((ret[m] >= 10).mean()), 3),
            pos20=round(float((ret[m] >= 20).mean()), 3),
            mfe10=round(float((mfe[m] >= 10).mean()), 3), mfe20=round(float((mfe[m] >= 20).mean()), 3),
            mkt_ew=round(float(np.nanmean(db[m])), 3))
    print(json.dumps(res["base"], ensure_ascii=False, indent=1), flush=True)
    return res, (g, P, F, L, valid, dayg, D, S)


if __name__ == "__main__":
    mkt = sys.argv[1] if len(sys.argv) > 1 else "UP90"
    main(mkt)
