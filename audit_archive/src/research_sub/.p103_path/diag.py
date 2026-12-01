#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P103-3 — 경로 가시성 진단. READ-ONLY.

Q: 120분 손실 꼬리(−3% 이하)는 60분 시점에 보이는가? 조기 청산이 실제로 무엇을 자르는가?
"""
from __future__ import annotations

import json
import os

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
SPLIT = 20744


def main():
    z = np.load(os.path.join(HERE, "paths_E1.npz"))
    m = np.load(os.path.join(HERE, "mat_E1.npz"))
    CL = m["close"].astype(np.float64); E = m["E"]
    day = z["day"]; oos = ~(day < SPLIT); is_ = ~oos
    r120, r60, r30, r45 = z["r_120"], z["r_60"], z["r_30"], z["r_45"]
    mfe60 = z["mfe_60"]; mfe120 = z["mfe_120"]
    out = {}

    # ── 1. 120분 꼬리는 60분에 보이나
    tail = r120 <= -2.8          # 순 −3.0% (=−2.8 gross)
    for tag, msk in (("ALL", np.ones(len(day), bool)), ("IS", is_), ("OOS", oos)):
        t = tail & msk
        out[f"tailvis_{tag}"] = dict(
            n=int(t.sum()), share=round(float(t.sum() / max(msk.sum(), 1)), 4),
            r60_q=[round(float(x), 2) for x in np.percentile(r60[t], [10, 25, 50, 75, 90])],
            share_r60_le1=round(float((r60[t] <= -1.0).mean()), 3),
            share_r60_le25=round(float((r60[t] <= -2.5).mean()), 3),
            share_r60_gt_0=round(float((r60[t] > 0.0).mean()), 3),
            share_mfe60_ge_1=round(float((mfe60[t] >= 1.0).mean()), 3),
            r30_share_le1=round(float((r30[t] <= -1.0).mean()), 3),
            r30_share_gt_0=round(float((r30[t] > 0.0).mean()), 3))

    # ── 2. 조기 컷 시뮬: 60분 −2.5% 컷의 '자른 것' 상세
    for k, a in ((60, 2.5), (60, 1.5), (30, 2.0)):
        rk = z[f"r_{k}"]
        cut = rk <= -a
        px_cut = z[f"px_{k}"]
        # 120분 청산가(첫 봉 at>=120)
        c120 = np.full(len(day), np.nan)
        for i in range(len(day)):
            sub = CL[i, 120:]
            j = np.argmax(np.isfinite(sub))
            c120[i] = CL[i, 120 + j] if np.isfinite(sub[j]) else CL[i, np.isfinite(CL[i])][-1]
        net120 = (c120 / E - 1) * 100 - 0.1999
        netcut = (np.where(cut, px_cut, c120) / E - 1) * 100 - 0.1999
        d = net120 - netcut          # >0 이면 컷이 손해(놓친 회복)
        for tag, msk in (("IS", is_), ("OOS", oos)):
            c = cut & msk
            out[f"cutdiag_k{k}_a{a}_{tag}"] = dict(
                n_cut=int(c.sum()), share_cut=round(float(c.sum() / msk.sum()), 3),
                good=int((d[c] < 0).sum()), bad=int((d[c] > 0).sum()), same=int((d[c] == 0).sum()),
                saved=round(float(-d[c & (d < 0)].sum()), 1),
                missed=round(float(d[c & (d > 0)].sum()), 1),
                mean120=round(float(net120[msk].mean()), 3),
                mean_cut=round(float(netcut[msk].mean()), 3),
                tail120=int((net120[msk] <= -3).sum()), tail_cut=int((netcut[msk] <= -3).sum()),
                tail_sum120=round(float(net120[msk][net120[msk] <= -3].sum()), 1),
                tail_sum_cut=round(float(netcut[msk][netcut[msk] <= -3].sum()), 1))

    # ── 3. R(상승 후 반납) / D(눌림 후 회복) 경로의 시간별 결과
    R = (mfe120 >= 2.0) & (r120 < 0.5 * mfe120)
    F = (~R) & (mfe120 < 2.0) & (r120 <= -1.5)
    D = (~R) & (~F) & (z["mae_120"] <= -1.0) & (r120 >= 0.5)
    for nm, msk in (("R", R), ("F", F), ("D", D)):
        out[f"path_{nm}"] = dict(
            n=int(msk.sum()),
            h60=round(float(np.nanmean(z["h60"][msk])), 3),
            h120=round(float(np.nanmean(z["h120"][msk])), 3),
            h240=round(float(np.nanmean(z["h240"][msk])), 3),
            h480=round(float(np.nanmean(z["h480"][msk])), 3),
            h1440=round(float(np.nanmean(z["h1440"][msk])), 3),
            tr12=round(float(np.nanmean(z["tr12"][msk])), 3),
            share_h1440_gt_h120=round(float((z["h1440"][msk] > z["h120"][msk]).mean()), 3))
        # 경로별 '120분 종가 이후' 추가 수익(120→1440)
        out[f"path_{nm}"]["after120_mean"] = round(float(np.nanmean(z["h1440"][msk] - z["h120"][msk])), 3)

    # ── 4. 고점 시각 분포 : 반납은 언제 시작되나
    pk = z["pk_t_120"]
    out["peak_time_120"] = dict(
        all_q=[round(float(x), 0) for x in np.percentile(pk, [10, 25, 50, 75, 90])],
        R_q=[round(float(x), 0) for x in np.percentile(pk[R], [10, 25, 50, 75, 90])],
        D_q=[round(float(x), 0) for x in np.percentile(pk[D], [10, 25, 50, 75, 90])],
        share_peak_in_first60=round(float((pk <= 60).mean()), 3))

    # ── 5. 120분 시점 상태별 잔여 상승 (연장 게이트 근거)
    for x in (-3, -2, -1, 0, 1, 2):
        msk = r120 >= x
        out[f"ext_at120_r{x}"] = dict(
            n=int(msk.sum()), share=round(float(msk.mean()), 3),
            h120=round(float(np.nanmean(z["h120"][msk])), 3),
            h480=round(float(np.nanmean(z["h480"][msk])), 3),
            h1440=round(float(np.nanmean(z["h1440"][msk])), 3),
            tr12=round(float(np.nanmean(z["tr12"][msk])), 3))
    json.dump(out, open(os.path.join(HERE, "diag.json"), "w"), ensure_ascii=False, indent=1)
    print(json.dumps(out, ensure_ascii=False, indent=1)[:4000])


if __name__ == "__main__":
    main()
