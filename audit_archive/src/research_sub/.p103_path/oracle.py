#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P103-6 — 오라클 상한: 경로를 '완벽히' 알 때 청산 규칙이 벌 수 있는 최대치. READ-ONLY."""
from __future__ import annotations

import json
import os

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
SPLIT = 20744


def main():
    z = np.load(os.path.join(HERE, "paths_E1.npz"))
    day = z["day"]; oos = day >= SPLIT; is_ = ~oos
    r120, mfe120, mae120 = z["r_120"], z["mfe_120"], z["mae_120"]
    R = (mfe120 >= 2.0) & (r120 < 0.5 * mfe120)
    F = (~R) & (mfe120 < 2.0) & (r120 <= -1.5)
    D = (~R) & (~F) & (mae120 <= -1.0) & (r120 >= 0.5)
    out = {}
    for tag, msk in (("IS", is_), ("OOS", oos)):
        n = msk.sum()
        h120 = z["h120"][msk]; h1440 = z["h1440"][msk]; tr = z["tr12"][msk]
        base = np.nanmean(h120)
        o = {"n": int(n), "base120": round(float(base), 3),
             "base1440": round(float(np.nanmean(h1440)), 3),
             "base_trail12": round(float(np.nanmean(tr)), 3)}
        for k in (30, 45, 60, 90):
            hk = ((z[f"px_{k}"] / z["E"] - 1.0) * 100.0 - 0.1999)[msk]
            f = F[msk]
            o[f"oracle_cutF_k{k}"] = dict(
                mean=round(float(np.nanmean(np.where(f, hk, h120))), 3),
                delta=round(float(np.nanmean(np.where(f, hk, h120)) - base), 3),
                save_per_F=round(float(np.nanmean(hk[f] - h120[f])), 3) if f.any() else None,
                share_F=round(float(f.mean()), 3))
            # 완벽히 'F'만 자르고 나머지는 더 들고 가는 상한
            o[f"oracle_cutF_ext_k{k}"] = round(
                float(np.nanmean(np.where(f, hk, h1440))), 3)
        # 오라클 락: R 은 120분 내 고점에서 청산(사후 정보)
        lockr = np.where(R[msk], mfe120[msk] - 0.1999, h120)
        o["oracle_lockR_at_peak"] = dict(mean=round(float(np.nanmean(lockr)), 3),
                                        delta=round(float(np.nanmean(lockr) - base), 3),
                                        share_R=round(float(R[msk].mean()), 3))
        # 오라클 최선(각 거래의 0~120분 최고가에 청산)
        o["oracle_best_in120"] = round(float(np.nanmean(mfe120[msk] - 0.1999)), 3)
        # 오라클: F 만 자르고 R 은 고점, 나머지는 1440
        p60 = ((z["px_60"] / z["E"] - 1.0) * 100.0 - 0.1999)[msk]
        mix = np.where(F[msk], p60, np.where(R[msk], mfe120[msk] - 0.1999, h1440))
        o["oracle_F_cut60_R_lock_rest1440"] = round(float(np.nanmean(mix)), 3)
        out[tag] = o
    json.dump(out, open(os.path.join(HERE, "oracle.json"), "w"), ensure_ascii=False, indent=1)
    print(json.dumps(out, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
