#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P102 placebo — vol+ext 축 top3 TP/SL 성과의 대조군·집중도·비용 민감도."""
import json
import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p102_core as PC
import p102_eval2 as E
import p102_final as PF
import p102_path as PP
from p102_composite import dayblock


def main():
    mkt = "UP90"; cost = PC.COST[mkt]; tdec = PC.T_DEC[mkt]
    g, P, F, L, valid, dayg, D, S, sp, bd, bh = PF.build(mkt)
    FL = PP.flat(g); eidx, Pe = L["eidx"], L["Pe"]
    is_tr = dayg < sp - 10; is_va = (dayg >= sp - 10) & (dayg < sp); oos = dayg >= sp
    z = {}
    for k in F:
        x = F[k]
        mu, sd = np.nanmedian(x[is_tr & valid]), np.nanstd(x[is_tr & valid])
        z[k] = np.clip((x - mu) / max(sd, 1e-9), -3, 3)
    S6 = np.where(valid, z["atr21p"] + z["dist_lo21"], np.nan)
    S1 = np.where(valid, z["vol21"] + z["dist_lo21"] - z["dist_hi21"], np.nan)
    out = {}
    rng = np.random.default_rng(11)

    def picks_for(score, K, days_sel):
        pk = {}
        for d in days_sel:
            ok = np.isfinite(score[d]) & np.isfinite(L["ret7"][d])
            if ok.sum() < 10:
                continue
            idx = np.flatnonzero(ok)[np.argsort(-score[d][ok])][:K]
            pk[d] = [int(s) for s in idx]
        return pk

    def run_tp(pk, tp, sl, extra_cost=0.0):
        tr = []
        for d, ss in pk.items():
            for s in ss:
                r = PP.sim(g, eidx, Pe, [(d, s)], tdec, 7, tp, sl, cost + extra_cost, FL=FL)
                if len(r):
                    tr.append((d, float(r[0])))
        return tr

    for nm, sc in (("S6_ATR+EXT", S6), ("S1_VOL+EXT-HI", S1)):
        out[nm] = {}
        for sp_name, sm in (("IS_tr", is_tr), ("IS_va", is_va), ("OOS", oos)):
            days_sel = [d for d in range(D) if sm[d, 0] and d <= D - 8]
            pk = picks_for(sc, 3, days_sel)
            tr = run_tp(pk, 10, 5)
            st = dayblock([x[1] for x in tr], [x[0] for x in tr])
            st05 = dayblock(*zip(*[(x[0], x[1] - (0.5 - cost)) for x in tr])) if tr else dict(n=0)
            syms = {}
            for d, s in [(d, s) for d, ss in pk.items() for s in ss]:
                syms[g["syms"][s]] = syms.get(g["syms"][s], 0) + 1
            # placebo: 같은 날 같은 개수 무작위
            reps = []
            for rep in range(300):
                trp = []
                for d, ss in pk.items():
                    ok = np.flatnonzero(valid[d] & np.isfinite(L["ret7"][d]))
                    if len(ok) < len(ss):
                        continue
                    for s in rng.choice(ok, size=len(ss), replace=False):
                        r = PP.sim(g, eidx, Pe, [(d, int(s))], tdec, 7, 10, 5, cost, FL=FL)
                        if len(r):
                            trp.append((d, float(r[0])))
                reps.append(np.mean([x[1] for x in trp]) if trp else np.nan)
            reps = np.array(reps)
            st["placebo_mean"] = round(float(np.nanmean(reps)), 3)
            st["placebo_p"] = round(float(np.nanmean(reps >= st.get("mean", 0))), 3)
            st["cost50"] = st05
            st["top_syms"] = sorted(syms.items(), key=lambda x: -x[1])[:5]
            out[nm][sp_name] = st
            print(nm, sp_name, json.dumps(st, ensure_ascii=False), flush=True)
    # 일별 선택 종목 수
    print("\nS6 OOS 일별 선택 예시:")
    pk = picks_for(S6, 3, [d for d in range(sp, D - 7)])
    for d in list(pk)[:5]:
        print(" ", g["days"][d], [g["syms"][s] for s in pk[d]])
    json.dump(out, open("<WORKSPACE>/research/.p102/placebo_result.json", "w"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()
