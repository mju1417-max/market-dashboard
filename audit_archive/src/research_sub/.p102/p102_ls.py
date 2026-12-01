#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P102 L/S — 같은 날 상·하위 선택의 7일 수익 스프레드(시장 베타 제거한 순수 분리력)."""
import json
import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p102_core as PC
import p102_eval2 as E
import p102_final as PF


def main():
    mkt = "UP90"
    g, P, F, L, valid, dayg, D, S, sp, bd, bh = PF.build(mkt)
    is_tr = dayg < sp - 10; is_va = (dayg >= sp - 10) & (dayg < sp); oos = dayg >= sp
    ret = L["ret7"]
    res = {}
    print(f"{'feature':16s} {'split':6s} {'top3-bottom3':>26s} {'top10%-bottom10%':>26s}", flush=True)
    for k in ["r1d", "r3d", "r7d", "r14d", "r21d", "dist_hi7", "dist_hi21", "dist_lo21", "pos21",
              "vol7", "vol21", "atr21p", "tv7_21", "tv3_14", "tv21_log", "rs7_btc", "rs21_btc",
              "up_days7", "hl_up5", "squeeze", "accel7", "hi_age21", "vol_ratio", "dist_hi21_atr"]:
        x = F[k]
        res[k] = {}
        for nm, sm in (("IS_tr", is_tr), ("IS_va", is_va), ("OOS", oos)):
            spreads3, spreads10 = [], []
            for d in range(D):
                if not sm[d, 0]:
                    continue
                ok = np.isfinite(x[d]) & np.isfinite(ret[d]) & valid[d]
                if ok.sum() < 40:
                    continue
                v = x[d][ok]; r = ret[d][ok]
                o = np.argsort(v)
                spreads3.append(r[o[-3:]].mean() - r[o[:3]].mean())
                m = max(1, len(o) // 10)
                spreads10.append(r[o[-m:]].mean() - r[o[:m]].mean())
            for tag, arr in (("top3-bot3", spreads3), ("top10-bot10", spreads10)):
                arr = np.array(arr)
                if len(arr) < 5:
                    res[k][f"{nm}_{tag}"] = dict(n=len(arr)); continue
                dd = np.arange(len(arr))
                lo, hi = E.boot_ci(arr, dd)
                res[k][f"{nm}_{tag}"] = dict(days=int(len(arr)), mean=round(float(arr.mean()), 3),
                                             ci=[round(lo, 3), round(hi, 3)],
                                             pos=round(float((arr > 0).mean()), 3))
        f = lambda key: (f"{res[k][key]['mean']:+6.2f}[{res[k][key]['ci'][0]:+5.2f},{res[k][key]['ci'][1]:+5.2f}]"
                         if res[k][key].get("days") else "        n/a")
        print(f"{k:16s} IS_tr  {f('IS_tr_top3-bot3'):>26s} {f('IS_tr_top10-bot10'):>26s}", flush=True)
        print(f"{'':16s} IS_va  {f('IS_va_top3-bot3'):>26s} {f('IS_va_top10-bot10'):>26s}", flush=True)
        print(f"{'':16s} OOS    {f('OOS_top3-bot3'):>26s} {f('OOS_top10-bot10'):>26s}", flush=True)
    json.dump(res, open("<WORKSPACE>/research/.p102/ls_result.json", "w"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()
