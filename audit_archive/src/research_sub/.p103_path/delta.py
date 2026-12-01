#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P103-7 — 규칙 vs 120분 만기의 '차이'에 대한 일블록 부트스트랩 CI. READ-ONLY."""
from __future__ import annotations

import json
import os
import sys

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from evaluate2 import Sim, build, load, SPLIT  # noqa: E402

KEYS = ["fixed120", "fixed60", "fixed240", "fixed480", "fixed720", "fixed1440", "trail8", "trail12", "trail20",
        "A_k30_a2", "A_k30_a2_b1", "A_k60_a2.5", "B_k45_g1.5_d1", "Bp_k45_g1.5_d1",
        "Ct_z0", "Ct_x-2", "Ct_x0", "Ct_y10", "C_z0_h1440", "D_k60_a4_x-1_t"]
RULE = {
    "fixed120": dict(kind="fixed", hold=120), "fixed60": dict(kind="fixed", hold=60), "fixed240": dict(kind="fixed", hold=240),
    "fixed480": dict(kind="fixed", hold=480), "fixed720": dict(kind="fixed", hold=720),
    "fixed1440": dict(kind="fixed", hold=1440), "trail8": dict(kind="trail", trail=8.0),
    "trail12": dict(kind="trail", trail=12.0), "trail20": dict(kind="trail", trail=20.0),
    "A_k30_a2": dict(kind="cut", k=30, a=2.0),
    "A_k30_a2_b1": dict(kind="cut", k=30, a=2.0, b=1.0),
    "A_k60_a2.5": dict(kind="cut", k=60, a=2.5),
    "B_k45_g1.5_d1": dict(kind="lock", k=45, g=1.5, d=1.0),
    "Bp_k45_g1.5_d1": dict(kind="lock", k=45, g=1.5, d=1.0, pos=1),
    "Ct_z0": dict(kind="ext", z=0.0, mode="trail", trail=12.0),
    "Ct_x-2": dict(kind="ext", x=-2.0, mode="trail", trail=12.0),
    "Ct_x0": dict(kind="ext", x=0.0, mode="trail", trail=12.0),
    "Ct_y10": dict(kind="ext", y=10, mode="trail", trail=12.0),
    "C_z0_h1440": dict(kind="ext", z=0.0, hor=1440),
    "D_k60_a4_x-1_t": dict(kind="cut_ext", k=60, a=4.0, x=-1.0, mode="trail", trail=12.0),
}


def boot_delta(x, day, B=5000, seed=13):
    ud = np.unique(day)
    order = np.argsort(day)
    xs, ds = x[order], day[order]
    st = np.searchsorted(ds, ud)
    en = np.searchsorted(ds, ud, side="right")
    rng = np.random.default_rng(seed)
    out = np.empty(B)
    for b in range(B):
        p = rng.integers(0, len(ud), len(ud))
        idx = np.concatenate([np.arange(st[q], en[q]) for q in p])
        out[b] = xs[idx].mean()
    return [round(float(np.percentile(out, 2.5)), 3), round(float(np.percentile(out, 97.5)), 3)]


def main():
    D = load(); sim = Sim(D)
    oos = sim.day >= SPLIT; is_ = ~oos
    net = {k: build(sim, RULE[k])[0] for k in KEYS}
    base = net["fixed120"]
    res = {}
    for k in KEYS:
        d = net[k] - base
        res[k] = dict(
            d_oos_mean=round(float(d[oos].mean()), 3), d_oos_ci=boot_delta(d[oos], sim.day[oos]),
            d_is_mean=round(float(d[is_].mean()), 3), d_is_ci=boot_delta(d[is_], sim.day[is_]),
            win_rate_delta=round(float((d[oos] > 0).mean()), 3),
            share_identical=round(float((np.abs(d[oos]) < 1e-9).mean()), 3),
            tail_share=round(float((net[k][oos] <= -3).mean()), 3),
            tail_share_base=round(float((base[oos] <= -3).mean()), 3))
    json.dump(res, open(os.path.join(HERE, "delta.json"), "w"), ensure_ascii=False, indent=1)
    print("%-16s %8s %-18s %8s %-18s %s" % ("rule", "dOOS", "CI(OOS)", "dIS", "CI(IS)", "tail%"))
    for k in KEYS:
        v = res[k]
        print("%-16s %+8.3f %-18s %+8.3f %-18s %.3f (base %.3f)" % (
            k, v["d_oos_mean"], str(v["d_oos_ci"]), v["d_is_mean"], str(v["d_is_ci"]),
            v["tail_share"], v["tail_share_base"]))


if __name__ == "__main__":
    main()
