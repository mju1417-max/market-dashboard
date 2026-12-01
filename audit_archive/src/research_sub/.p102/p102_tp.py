#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P102 TP/SL 경로 청산 검증 — 다일 전조 후보를 +10% 익절/-5% 손절로 운용하면 OOS에서 남는가."""
import json
import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p102_core as PC
import p102_eval2 as E
import p102_final as PF
import p102_path as PP


def dayblock(trades):
    """trades: list of (day, ret) → 일별 평균 시계열 기반 통계."""
    if not trades:
        return dict(n=0)
    d = np.array([t[0] for t in trades]); x = np.array([t[1] for t in trades])
    ud = np.unique(d)
    dm = np.array([x[d == u].mean() for u in ud])
    lo, hi = E.boot_ci(dm, ud)
    s = np.sort(x)
    den = -s[s < 0].sum()
    return dict(trades=int(len(x)), days=int(len(ud)), mean=round(float(x.mean()), 3),
                day_mean=round(float(dm.mean()), 3), ci=[round(lo, 3), round(hi, 3)],
                win=round(float((x > 0).mean()), 3),
                pf=round(float(s[s > 0].sum() / den), 2) if den > 0 else None,
                ex_top3=round(float(s[:-3].mean()), 3) if len(s) > 4 else None)


def main():
    mkt = "UP90"; cost = PC.COST[mkt]; tdec = PC.T_DEC[mkt]
    g, P, F, L, valid, dayg, D, S, sp, bd, bh = PF.build(mkt)
    L["_HZ"] = [1, 3, 7, 14, 21]
    TH = PF.thresholds(F, valid, dayg, sp, list(F))
    eidx = L["eidx"]; Pe = L["Pe"]

    def mask(conds):
        m = np.ones((D, S), bool)
        for f, op, v in conds:
            thr = TH[(f, v)] if isinstance(v, int) and (f, v) in TH else float(v)
            x = F[f]
            m &= np.isfinite(x) & ((x <= thr) if op == "<=" else (x >= thr))
        return m & valid

    # 후보: (이름, 마스크, H, 설명)
    vol = mask([("vol21", ">=", 70)])
    atr = mask([("atr21p", ">=", 70)])
    disc = mask([("dist_hi21", "<=", 25).copy() if False else ("dist_hi21", "<=", 25)])
    ext = mask([("dist_lo21", ">=", 70)])
    rev = mask([("r21d", "<=", 25)])
    tv = mask([("tv21_log", ">=", 70)])
    cands = {
        "VOL21_TOP30": (vol, 7),
        "ATR21_TOP30": (atr, 7),
        "DISC21_BOT25": (disc, 7),
        "EXT_LO21_TOP30": (ext, 7),
        "REV21_BOT25": (rev, 7),
        "TV21_TOP30": (tv, 7),
        "VOLxEXT": (vol & ext, 7),
        "VOLxDISC": (vol & disc, 7),
    }
    FL = PP.flat(g)
    is_tr = dayg < sp - 10; is_va = (dayg >= sp - 10) & (dayg < sp); oos = dayg >= sp
    combos = [(10, 5), (15, 7), (10, 10), (20, 10)]
    res = {}
    print(f"{'cand':16s} {'split':6s} " + " ".join(f"TP{tp}/SL{sl:<3d}" for tp, sl in combos) + "   (건수)", flush=True)
    for name, (m, H) in cands.items():
        res[name] = {}
        for sp_name, sm in (("IS_tr", is_tr), ("IS_va", is_va), ("OOS", oos)):
            samples = [(int(d), int(s)) for d, s in np.argwhere(m & sm)
                       if np.isfinite(L[f"ret{H}"][d, s])]
            for j, (tp, sl) in enumerate(combos):
                trades = []
                for d, s in samples:
                    r = PP.sim(g, eidx, Pe, [(d, s)], tdec, H, tp, sl, cost, FL=FL)
                    if len(r):
                        trades.append((d, float(r[0])))
                res[name][f"{sp_name}_TP{tp}_SL{sl}"] = dayblock(trades)
            cells = []
            for (tp, sl) in combos:
                st = res[name][f"{sp_name}_TP{tp}_SL{sl}"]
                cells.append(f"{st.get('mean', float('nan')):+6.2f}" if st.get('trades') else "   n/a")
            n = res[name][f"{sp_name}_TP{combos[0][0]}_SL{combos[0][1]}"].get('trades', 0)
            print(f"{name:16s} {sp_name:6s} " + " ".join(cells) + f"   n={n}", flush=True)
    json.dump(res, open("<WORKSPACE>/research/.p102/tp_result.json", "w"), ensure_ascii=False, indent=1)
    print("saved tp_result.json", flush=True)


if __name__ == "__main__":
    main()
