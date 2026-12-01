#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""③ 과거 자본곡선·동시 보유 한도 시뮬레이션 (UP 깊은 할인 단독 규칙).

진입: 24h 고점 대비 ≤-10% + 종목당 1일 1회, t+5분 이후 첫 봉 진입, 왕복비용 차감(원 표본값).
슬롯: 무제한 / 10 / 5.
  · 10·5 슬롯: 슬롯당 자기자본/N (복리) — 요청된 1/N 균등 배분
  · 무제한    : 모든 신호 체결, 진입 시점 동시 보유 k개 기준 1/(k+1) 균등 배분
  · 비교용으로 비복리(초기자본 1/N 고정)도 함께 산출
슬롯이 모두 차면 신규 신호는 건너뛴다(대기열 없음).
"""
from __future__ import annotations

import heapq
import json
import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import audit_common as A  # noqa: E402

meta = json.load(open(os.path.join(A.P101, "out", "meta.json")))
R = {"generated_kst": "2026-11-28", "part": "3_portfolio", "assumptions": {
    "slot_sizing": "10·5슬롯 = 진입 시점 자기자본/N(복리), 무제한 = 1/(동시보유+1) 균등",
    "noncompound": "초기자본의 1/N 고정(복리 없음) — 복리 폭주를 분리해 보기 위한 비교",
    "skip_rule": "슬롯이 모두 차면 신규 신호는 건너뛴다(대기열 없음)",
    "mdd": "실현 자본곡선(청산 이벤트 평가)의 최대 낙폭 %, 미실현 평가손 미반영",
    "cost": "원 표본의 왕복비용 차감 순수익(%p) 그대로 사용",
}, "runs": {}}


def trades_for(mkt):
    d = A.load_exact(A.DEEP_FILES[mkt])
    g = A.Grid(mkt)
    out = {"hold1440": [], "tr12": []}
    for i in range(len(d["day"])):
        nm = g.syms[int(d["sym"][i])]
        e = g.entry_index(nm, int(d["t"][i]))
        if e is None:
            continue
        base = dict(sym=nm, day=int(d["day"][i]), entry_cal=int(g.cal[e]), dist=float(d["dist_hi1440"][i]))
        for p in ("hold1440", "tr12"):
            hold = float(d[p + "_h"][i])
            if not np.isfinite(hold) or not np.isfinite(float(d[p][i])):
                continue
            rec = dict(base)
            rec["exit_cal"] = rec["entry_cal"] + int(round(hold))
            rec["ret"] = float(d[p][i])
            rec["hold"] = int(round(hold))
            out[p].append(rec)
    return out


def pf(trades, n_slots, compound=True, t_from=None, t_to=None, denom_slots=None):
    tr = [x for x in trades]
    if t_from is not None:
        tr = [x for x in tr if x["entry_cal"] >= t_from]
    if t_to is not None:
        tr = [x for x in tr if x["entry_cal"] < t_to]
    tr.sort(key=lambda x: (x["entry_cal"], x["sym"]))
    if not tr:
        return {}
    infinite = n_slots >= 10 ** 6
    denom_fixed = denom_slots if denom_slots else n_slots
    cash = 1.0
    heap = []
    eq_curve = []
    taken = skipped = 0
    max_open = 0
    open_time = 0.0
    dep_time = 0.0
    last_t = tr[0]["entry_cal"]
    rets = []
    for x in tr:
        while heap and heap[0][0] <= x["entry_cal"]:
            ex, alloc, ret = heapq.heappop(heap)
            open_time += (ex - last_t) * (len(heap) + 1)
            last_t = ex
            cash += alloc * (1.0 + ret / 100.0)
            eq_curve.append((ex, cash + sum(h[1] for h in heap)))
        open_cost = sum(h[1] for h in heap)
        equity = cash + open_cost
        k = len(heap)
        if not infinite and k >= n_slots:
            skipped += 1
            continue
        denom = denom_fixed if infinite else n_slots
        alloc = (equity / denom) if compound else (1.0 / denom)
        alloc = min(alloc, cash)
        if alloc <= 1e-12:
            skipped += 1
            continue
        cash -= alloc
        taken += 1
        rets.append(x["ret"])
        heapq.heappush(heap, (x["exit_cal"], alloc, x["ret"]))
        max_open = max(max_open, len(heap))
        dep_time += (min([h[0] for h in heap]) - x["entry_cal"]) * 0
    while heap:
        ex, alloc, ret = heapq.heappop(heap)
        open_time += (ex - last_t) * (len(heap) + 1)
        last_t = ex
        cash += alloc * (1.0 + ret / 100.0)
        eq_curve.append((ex, cash + sum(h[1] for h in heap)))
    eq = np.array([e for _, e in eq_curve], float)
    ts = np.array([t for t, _ in eq_curve], float)
    peak = np.maximum.accumulate(eq)
    dd = eq / peak - 1.0
    # 일별 마지막 자본(곡선)
    days = (ts // 1440).astype(int)
    curve = {}
    for d_, e_ in zip(days, eq):
        curve[int(d_)] = float(e_)
    curve = [[A.day2date(k), round(v, 4)] for k, v in sorted(curve.items())]
    total_span = max(last_t - tr[0]["entry_cal"], 1)
    rets = np.array(rets, float)
    return dict(n_signals=len(tr), n_taken=int(taken), n_skipped=int(skipped),
                take_rate=float(taken / max(len(tr), 1)),
                total_return_pct=float((cash - 1.0) * 100.0),
                mdd_pct=float(dd.min() * 100.0),
                max_concurrent=int(max_open),
                avg_concurrent=float(open_time / max(total_span, 1)),
                per_trade_mean=float(rets.mean()) if len(rets) else None,
                per_trade_median=float(np.median(rets)) if len(rets) else None,
                per_trade_win=float((rets > 0).mean()) if len(rets) else None,
                trades_sum_pct=float(rets.sum()) if len(rets) else None,
                days=float(total_span / 1440.0), equity_daily=curve)


def max_concurrency(trades):
    tr = sorted(trades, key=lambda x: x["entry_cal"])
    heap = []
    best = 0
    for x in tr:
        while heap and heap[0] <= x["entry_cal"]:
            heapq.heappop(heap)
        heapq.heappush(heap, x["exit_cal"])
        best = max(best, len(heap))
    return best


for mkt in ["UP90", "UP"]:
    split = int(meta[mkt]["split_day"])
    T = trades_for(mkt)
    R["runs"][mkt] = {}
    print("=" * 100)
    print(f"{mkt}  (split {A.day2date(split)})")
    for p in ("hold1440", "tr12"):
        R["runs"][mkt][p] = {}
        for label, t0, t1 in (("FULL", None, None), ("IS", None, split * 1440), ("OOS", split * 1440, None)):
            for ns in (10 ** 9, 10, 5):
                sk = "∞" if ns >= 10 ** 6 else str(ns)
                ncap = max_concurrency([x for x in T[p] if (t0 is None or x["entry_cal"] >= t0) and (t1 is None or x["entry_cal"] < t1)]) if ns >= 10 ** 6 else ns
                for comp in (True, False):
                    r = pf(T[p], ns, compound=comp, t_from=t0, t_to=t1, denom_slots=ncap)
                    key = f"{label}|slots={sk}|{'compound' if comp else 'fixed'}"
                    R["runs"][mkt][p][key] = r
                    print(f"  {p:8s} {label:4s} 슬롯{sk:>3} {'복리' if comp else '고정'} | 신호 {r['n_signals']:4d} 체결 {r['n_taken']:4d} "
                          f"({r['take_rate']*100:3.0f}%) | 총수익 {r['total_return_pct']:9.1f}%  MDD {r['mdd_pct']:6.1f}%  "
                          f"거래당 {r['per_trade_mean']:5.2f}%  동시최대 {r['max_concurrent']:3d} 평균 {r['avg_concurrent']:5.1f}")

json.dump(R, open(os.path.join(A.HERE, "out_part3.json"), "w"), ensure_ascii=False, indent=1)
print("\nwrote out_part3.json")
