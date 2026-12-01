#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P103-5 — 동일 예산(3슬롯) 장부 시뮬. READ-ONLY.

E1 신호를 시간순으로 훑어 빈 슬롯이 있을 때만 진입(자본 1/3씩). 청산은 각 정책.
일별 실현손익(자본 대비 %) · 누적곡선 · 최대낙폭 · 진입 가능률 비교.
"""
from __future__ import annotations

import json
import os
import sys

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from evaluate2 import Sim, build, load  # noqa: E402

SLOTS = 3
SPLIT = 20744


def run_book(t0, ends, net, order, slots):
    free = np.full(slots, -1e18)
    taken = np.zeros(len(t0), bool)
    pnl = np.zeros(len(t0))
    for i in order:
        s = int(free.argmin())
        if t0[i] >= free[s]:
            taken[i] = True
            free[s] = ends[i]
            pnl[i] = net[i] / slots
    return taken, pnl


def main():
    D = load(); sim = Sim(D)
    n = sim.n
    P = sim.P
    t0 = P["t"].astype(np.float64)
    order = np.lexsort((P["sym"], t0))
    oos_days = np.unique(sim.day[sim.day >= SPLIT])
    is_days = np.unique(sim.day[sim.day < SPLIT])

    rules = {
        "fixed60": dict(kind="fixed", hold=60),
        "fixed120": dict(kind="fixed", hold=120),
        "fixed240": dict(kind="fixed", hold=240),
        "fixed480": dict(kind="fixed", hold=480),
        "fixed1440": dict(kind="fixed", hold=1440),
        "trail12": dict(kind="trail", trail=12.0),
        "Ct_x-2": dict(kind="ext", x=-2.0, mode="trail", trail=12.0),
        "A_k30_a2": dict(kind="cut", k=30, a=2.0),
    }
    out = {"slots": SLOTS, "oos_days": int(len(oos_days)), "rules": {}}
    for nm, ru in rules.items():
        net, off, reason = build(sim, ru)
        ends = t0 + off
        taken, pnl = run_book(t0, ends, net, order, SLOTS)
        # t 는 격자 행 인덱스(분) → 상대일 = (t+off)//1440, 절대일 = 20689 + 상대일
        day_of = 20689 + (ends // 1440).astype(int)
        ent_day = sim.day
        for tag, days in (("IS", is_days), ("OOS", oos_days)):
            m = taken & np.isin(day_of, days)
            per = np.array([pnl[m & (day_of == d)].sum() for d in days])
            eq = np.cumsum(per)
            dd = float((eq - np.maximum.accumulate(eq)).min())
            sig = np.isin(ent_day, days)
            out["rules"].setdefault(nm, {})[tag] = dict(
                n_trades=int(m.sum()), taken_share=round(float(taken[sig].mean()), 3),
                total_ret=round(float(per.sum()), 1),
                mean_day=round(float(per.mean()), 3),
                win_day=round(float((per > 0).mean()), 3),
                maxdd=round(dd, 1),
                worst_day=round(float(per.min()), 2),
                best_day=round(float(per.max()), 2),
                avg_concurrent=round(float(np.mean([taken[sig].sum() / max(len(days), 1) *
                                                   (off[sig].mean() / 1440.0)])), 2))
    # 개선: 진입 가능률(전체 대비)
    json.dump(out, open(os.path.join(HERE, "book.json"), "w"), ensure_ascii=False, indent=1)
    print("== 3-slot book (E1) ==")
    for nm, v in out["rules"].items():
        o = v["OOS"]
        print("  %-10s OOS n=%4d ret %+7.1f%% daymean %+6.3f%% dd %6.1f  worst %6.2f best %6.2f | IS ret %+7.1f%% dd %6.1f" % (
            nm, o["n_trades"], o["total_ret"], o["mean_day"], o["maxdd"], o["worst_day"], o["best_day"],
            v["IS"]["total_ret"], v["IS"]["maxdd"]))


if __name__ == "__main__":
    main()
