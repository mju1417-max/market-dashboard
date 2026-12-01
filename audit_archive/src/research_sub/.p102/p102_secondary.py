#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P102 secondary — UP(20일)·KR(14일)·US(17일) 단기 다일(1~3일) 전조 기술 통계.
창이 14~20일뿐이라 21일 특징·7일 OOS 검증은 구조적으로 불가능하다. 기술 통계만 낸다."""
import json
import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p102_core as PC
import p102_eval2 as E


def main():
    res = {}
    for mkt in ("UP", "KR", "US"):
        cost = PC.COST[mkt]
        g = PC.load(mkt); P = PC.daily_panel(g)
        D, NS, S = g["K"].shape
        tdec = PC.T_DEC[mkt]
        F, P, Pt = PC.feats(g, tdec, panels=P)
        HZ = [1, 3] if D < 20 else [1, 3, 7]
        L = PC.labels(g, tdec, tuple(HZ), cost, panels=P)
        tvall = PC.roll_stat(P["DTV"], 7, np.nanmean, 3)
        liq_min = {"UP": 5e7, "KR": 3e8, "US": 2e7}[mkt]
        valid = (tvall >= liq_min) & np.isfinite(Pt) & (np.arange(D)[:, None] >= 5)
        dayg = np.broadcast_to(np.arange(D)[:, None], (D, S))
        sp = int(D * 0.6)
        r = dict(days=int(D), syms=int(S), split_idx=sp, split_day=int(g["days"][sp]),
                 window=[int(g["days"][0]), int(g["days"][-1])], base={}, auc={}, rules={})
        for H in HZ:
            ret = L[f"ret{H}"]; mfe = L[f"mfe{H}"]
            m = valid & np.isfinite(ret)
            if m.sum() < 30:
                continue
            r["base"][f"h{H}"] = dict(
                n=int(m.sum()), mean=round(float(np.nanmean(ret[m])), 3),
                mkt_ew=round(float(np.nanmean([np.nanmean(ret[d][valid[d] & np.isfinite(ret[d])])
                                               for d in range(D) if (valid[d] & np.isfinite(ret[d])).sum() > 5])), 3),
                is_=round(float(np.nanmean(ret[m & (dayg < sp)])), 3),
                oos=round(float(np.nanmean(ret[m & (dayg >= sp)])), 3),
                pos5=round(float((ret[m & (dayg >= sp)] >= 5).mean()), 3),
                pos10=round(float((ret[m & (dayg >= sp)] >= 10).mean()), 3),
                mfe10=round(float((mfe[m & (dayg >= sp)] >= 10).mean()), 3))
            lab = m & (ret >= 5)
            a = {}
            for k in F:
                a1 = E.auc(F[k][dayg < sp], lab[dayg < sp]); a2 = E.auc(F[k][dayg >= sp], lab[dayg >= sp])
                if np.isfinite(a1):
                    a[k] = [round(a1, 3), round(a2, 3) if np.isfinite(a2) else None]
            r["auc"][f"ret{H}>=5"] = dict(n_pos_is=int(lab[dayg < sp].sum()), n_pos_oos=int(lab[dayg >= sp].sum()), auc=a)
            # 상·하위 3분위 적중률 비율(IS 임계 고정)
            for k in ("r3d", "dist_hi7", "pos7", "vol7", "tv3_14", "rs7_mkt", "hl_up5", "up_days7"):
                if k not in F:
                    continue
                x = F[k]
                q20, q80 = np.nanpercentile(x[dayg < sp], [20, 80])
                lo_m = m & np.isfinite(x) & (x <= q20); hi_m = m & np.isfinite(x) & (x >= q80)
                base_hit = lab[m].mean() if m.sum() else np.nan
                r["rules"].setdefault(k, {})[f"h{H}"] = dict(
                    base=round(float(base_hit), 3),
                    lo=[round(float(lab[lo_m].mean()), 3) if lo_m.sum() else None, int(lo_m.sum())],
                    hi=[round(float(lab[hi_m].mean()), 3) if hi_m.sum() else None, int(hi_m.sum())],
                    lo_oos=[round(float(lab[lo_m & (dayg >= sp)].mean()), 3) if (lo_m & (dayg >= sp)).sum() else None],
                    hi_oos=[round(float(lab[hi_m & (dayg >= sp)].mean()), 3) if (hi_m & (dayg >= sp)).sum() else None])
        res[mkt] = r
        print(f"\n### {mkt} days={D} syms={S} split={r['split_day']}", flush=True)
        print(json.dumps(r["base"], ensure_ascii=False), flush=True)
        for lab, v in r["auc"].items():
            rows = sorted([(k, a, b) for k, (a, b) in v["auc"].items() if b is not None], key=lambda t: -abs(t[2] - .5))
            print(f"  {lab} ISpos={v['n_pos_is']} OOSpos={v['n_pos_oos']} | " +
                  " ".join(f"{k}:{a:.2f}/{b:.2f}" for k, a, b in rows[:8]), flush=True)
        for k, hv in r["rules"].items():
            print(f"  {k:8s} " + " ".join(f"h{H}:{d['lo_oos']}/{d['hi_oos']}(base{d['base']})" for H, d in hv.items()), flush=True)
    json.dump(res, open("<WORKSPACE>/research/.p102/secondary_result.json", "w"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()
