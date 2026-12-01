#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P102 composite — IS-train에서 고른 축의 일별 상위 K 선택 성과(고정보유 + TP/SL 경로)."""
import json
import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p102_core as PC
import p102_eval2 as E
import p102_final as PF
import p102_path as PP


def dayblock(x, d):
    x = np.asarray(x, float); d = np.asarray(d)
    m = np.isfinite(x)
    x, d = x[m], d[m]
    if not len(x):
        return dict(n=0)
    ud = np.unique(d)
    dm = np.array([x[d == u].mean() for u in ud])
    lo, hi = E.boot_ci(dm, ud)
    s = np.sort(x)
    den = -s[s < 0].sum()
    return dict(trades=int(len(x)), days=int(len(ud)), mean=round(float(x.mean()), 3),
                ci=[round(lo, 3), round(hi, 3)], win=round(float((x > 0).mean()), 3),
                ex_top3=round(float(s[:-3].mean()), 3) if len(s) > 4 else None,
                pf=round(float(s[s > 0].sum() / den), 2) if den > 0 else None)


def main():
    mkt = "UP90"; cost = PC.COST[mkt]; tdec = PC.T_DEC[mkt]
    g, P, F, L, valid, dayg, D, S, sp, bd, bh = PF.build(mkt)
    FL = PP.flat(g)
    eidx, Pe = L["eidx"], L["Pe"]
    is_tr = dayg < sp - 10; is_va = (dayg >= sp - 10) & (dayg < sp); oos = dayg >= sp
    z = {}
    for k in F:
        x = F[k]
        mu, sd = np.nanmedian(x[is_tr & valid]), np.nanstd(x[is_tr & valid])
        z[k] = np.clip((x - mu) / max(sd, 1e-9), -3, 3)
    SCORES = {
        "S1_VOL+EXT-HI": z["vol21"] + z["dist_lo21"] - z["dist_hi21"],
        "S2_VOL+EXT": z["vol21"] + z["dist_lo21"],
        "S3_DISC_ONLY": -z["dist_hi21"],
        "S4_VOL_ONLY": z["vol21"],
        "S5_REV21": -z["r21d"],
        "S6_ATR+EXT": z["atr21p"] + z["dist_lo21"],
        "S7_VOL+EXT+TV": z["vol21"] + z["dist_lo21"] - z["dist_hi21"] + 0.5 * z["tv21_log"],
    }
    res = {}
    print(f"{'score':16s} {'K':>2s} {'split':6s} {'7일고정':>22s} {'TP10/SL5':>22s} {'TP15/SL7':>22s}", flush=True)
    for name, sc in SCORES.items():
        sc = np.where(valid, sc, np.nan)
        res[name] = {}
        for K in (3, 5):
            picks = {}
            for d in range(D):
                ok = np.isfinite(sc[d]) & np.isfinite(L["ret7"][d])
                if ok.sum() < 10:
                    continue
                idx = np.flatnonzero(ok)[np.argsort(-sc[d][ok])][:K]
                picks[d] = [(d, int(s)) for s in idx]
            for sp_name, sm in (("IS_tr", is_tr), ("IS_va", is_va), ("OOS", oos)):
                days_sel = [d for d in picks if sm[d, 0]]
                x7 = np.array([np.mean([L["ret7"][d, s] for _, s in picks[d]]) for d in days_sel])
                st7 = dayblock(x7, np.array(days_sel))
                out = {"fixed7": st7}
                for (tp, sl) in ((10, 5), (15, 7)):
                    tr = []
                    for d in days_sel:
                        for _, s in picks[d]:
                            r = PP.sim(g, eidx, Pe, [(d, s)], tdec, 7, tp, sl, cost, FL=FL)
                            if len(r):
                                tr.append((d, float(r[0])))
                    out[f"tp{tp}_{sl}"] = dayblock([x[1] for x in tr], [x[0] for x in tr])
                res[name][f"k{K}_{sp_name}"] = out
                f = lambda s: f"{s.get('mean', float('nan')):+6.2f}[{s.get('ci',[0,0])[0]:+5.2f},{s.get('ci',[0,0])[1]:+5.2f}]" if s.get('trades') else "     n/a"
                print(f"{name:16s} {K:2d} {sp_name:6s} {f(st7):>22s} {f(out['tp10_5']):>22s} {f(out['tp15_7']):>22s}", flush=True)
    json.dump(res, open("<WORKSPACE>/research/.p102/composite_result.json", "w"), ensure_ascii=False, indent=1)

    # 게이트 커버리지
    bi = g["syms"].index("KRW-BTC")
    for nm, cond in (("btc7>0", F["r7d"][:, bi] > 0), ("btc21>0", F["r21d"][:, bi] > 0)):
        cov = {"is_tr": float(np.mean(cond[is_tr[:, 0]])), "is_va": float(np.mean(cond[is_va[:, 0]])),
               "oos": float(np.mean(cond[oos[:, 0]]))}
        print(nm, {k: round(v, 3) for k, v in cov.items()}, flush=True)
    print("saved composite_result.json", flush=True)


if __name__ == "__main__":
    main()
