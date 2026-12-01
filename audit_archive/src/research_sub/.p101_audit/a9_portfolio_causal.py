#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""⑨ 인과 표본 자본곡선·동시보유 한도 (look-ahead 제거판)."""
from __future__ import annotations

import heapq
import json
import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import audit_common as A  # noqa: E402

meta = json.load(open(os.path.join(A.P101, "out", "meta.json")))
R = {"generated_kst": "2026-11-28", "part": "portfolio_causal", "note": "인과 trailing 24h 기준 재계산", "runs": {}}


def load_c(mkt):
    d = np.load(os.path.join(A.HERE, "causal", f"deepc_{mkt}.npz"))
    return {k: d[k] for k in d.files}


def max_concurrency(tr):
    h = []
    best = 0
    for x in sorted(tr, key=lambda z: z["entry"]):
        while h and h[0] <= x["entry"]:
            heapq.heappop(h)
        heapq.heappush(h, x["exit"])
        best = max(best, len(h))
    return best


def pf(tr, n_slots, compound=True, denom_slots=None):
    if not tr:
        return {}
    tr = sorted(tr, key=lambda x: (x["entry"], x["sym"]))
    infinite = n_slots >= 10 ** 6
    denom_fixed = denom_slots or n_slots
    cash = 1.0
    h = []
    eqc = []
    taken = skipped = 0
    max_open = 0
    open_time = 0.0
    last_t = tr[0]["entry"]
    rets = []
    for x in tr:
        while h and h[0][0] <= x["entry"]:
            ex, alloc, ret = heapq.heappop(h)
            open_time += (ex - last_t) * (len(h) + 1)
            last_t = ex
            cash += alloc * (1 + ret / 100.0)
            eqc.append((ex, cash + sum(y[1] for y in h)))
        equity = cash + sum(y[1] for y in h)
        k = len(h)
        if not infinite and k >= n_slots:
            skipped += 1
            continue
        denom = denom_fixed if infinite else n_slots
        alloc = min((equity / denom) if compound else (1.0 / denom), cash)
        if alloc <= 1e-12:
            skipped += 1
            continue
        cash -= alloc
        taken += 1
        rets.append(x["ret"])
        heapq.heappush(h, (x["exit"], alloc, x["ret"]))
        max_open = max(max_open, len(h))
    while h:
        ex, alloc, ret = heapq.heappop(h)
        open_time += (ex - last_t) * (len(h) + 1)
        last_t = ex
        cash += alloc * (1 + ret / 100.0)
        eqc.append((ex, cash + sum(y[1] for y in h)))
    eq = np.array([e for _, e in eqc])
    ts = np.array([t for t, _ in eqc], float)
    dd = eq / np.maximum.accumulate(eq) - 1.0
    curve = {}
    for t_, e_ in zip((ts // 1440).astype(int), eq):
        curve[int(t_)] = float(e_)
    curve = [[A.day2date(k), round(v, 4)] for k, v in sorted(curve.items())]
    span = max(last_t - tr[0]["entry"], 1)
    rets = np.array(rets)
    return dict(n=len(tr), taken=int(taken), skipped=int(skipped), take_rate=taken / max(len(tr), 1),
                total=float((cash - 1) * 100), mdd=float(dd.min() * 100), max_open=int(max_open),
                avg_open=float(open_time / span), per_trade=float(rets.mean()) if len(rets) else None,
                days=float(span / 1440), equity_daily=curve)


for mkt in ["UP90", "UP"]:
    split = int(meta[mkt]["split_day"])
    c = load_c(mkt)
    day = c["day"].astype(int)
    R["runs"][mkt] = {}
    print("=" * 96)
    print(f"{mkt} (인과)  split {A.day2date(split)}")
    for pol, rk, hk in (("24h", "ret1440", "hold1440"), ("tr12", "ret_tr12", "hold_tr12")):
        all_tr = [dict(sym=int(c["sym"][i]), entry=int(c["entry_cal"][i]),
                       exit=int(c["entry_cal"][i] + c[hk][i]), ret=float(c[rk][i]), day=int(day[i]))
                  for i in range(len(day))]
        R["runs"][mkt][pol] = {}
        for label in ("FULL", "IS", "OOS"):
            tr = [x for x in all_tr if (label == "FULL" or (x["day"] < split) == (label == "IS"))]
            ncap = max_concurrency(tr)
            for ns in (10 ** 9, 10, 5):
                sk = "inf" if ns >= 10 ** 6 else str(ns)
                for comp in (True, False):
                    r = pf(tr, ns, compound=comp, denom_slots=ncap)
                    R["runs"][mkt][pol][f"{label}|{sk}|{'compound' if comp else 'fixed'}"] = r
                    if not comp:
                        print(f"  {pol:4s} {label:4s} slot {sk:>3} 고정 | n {r['n']:5d} 체결 {r['taken']:5d} ({r['take_rate']*100:3.0f}%) "
                              f"총 {r['total']:8.1f}%  MDD {r['mdd']:6.1f}%  거래당 {r['per_trade']:5.2f}%  동시최대 {r['max_open']:3d}")
                    elif ns >= 10 ** 6:
                        print(f"  {pol:4s} {label:4s} slot {sk:>3} 복리 | 총 {r['total']:8.1f}%  MDD {r['mdd']:6.1f}%")

json.dump(R, open(os.path.join(A.HERE, "out_causal_portfolio.json"), "w"), ensure_ascii=False, indent=1)
print("\nwrote out_causal_portfolio.json")
