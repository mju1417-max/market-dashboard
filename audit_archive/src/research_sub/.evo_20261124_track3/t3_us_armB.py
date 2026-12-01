#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""#13 A/B의 B팔 검증 — 현행 동결 파이프라인(P1~P5·B_GEN3)이 US 프리마켓에서
신호를 낼 수 있는가. P78 공통엔진(p78_common)의 특징·패턴 정의를 그대로 호출한다(읽기 전용 import).

산출: out/us_armB.json
"""
from __future__ import annotations

import json
import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from t3_common import OUT, US_ET_OFF
from t3_us_model_lib import FLOOR_TO, build_store, iter_symbols

sys.path.insert(0, "<WORKSPACE>/research/.p78_work_v78_backup/v78_pre_p80_20261123_233307/code")
import p78_common as C     # noqa: E402  (읽기 전용 import — 파일 수정 없음)


def seg(d, sel):
    return dict(ts=d["ts"][sel], o=d["o"][sel], h=d["h"][sel], l=d["l"][sel],
                c=d["c"][sel], v=d["v"][sel], mins=d["mins"][sel], days=d["days"][sel])


def main():
    z = build_store()
    pre = dict(bars=0, elig=0, volx_finite=0, turnover_pos=0,
               signals={p: 0 for p in C.PATTERNS}, gen3=0)
    reg = dict(bars=0, elig=0, volx_finite=0, turnover_pos=0,
               signals={p: 0 for p in C.PATTERNS}, gen3=0)
    for sym, a in iter_symbols(z):
        ts = a[:, 0].astype(np.int64)
        d0 = dict(ts=ts, o=a[:, 1], h=a[:, 2], l=a[:, 3], c=a[:, 4], v=a[:, 5],
                  mins=(((ts + US_ET_OFF) // 60) % 1440).astype(np.int32),
                  days=(((ts + US_ET_OFF) // 86400)).astype(np.int32))
        for tag, lo, hi, acc in (("pre", 240, 570, pre), ("reg", 570, 700, reg)):
            sel = np.flatnonzero((d0["mins"] >= lo) & (d0["mins"] < hi))
            if sel.size < 62:
                continue
            d = seg(d0, sel)
            f = C.features(d)
            f["mkt_med30"] = np.zeros(sel.size)     # rel30 기준(시장 중앙값) 미사용 → 0 고정
            f["mkt_med60"] = np.zeros(sel.size)
            f["rel30"] = f["ret_30"] - f["mkt_med30"]
            m = sel.size
            ar = np.arange(m)
            recency = np.zeros(m, bool); recency[1:] = (np.diff(d["ts"]) <= 300)
            to = f["turnover_60"]
            elig = ((ar >= C.MIN_HIST) & recency & np.isfinite(to) & (to >= FLOOR_TO)
                    & (d["c"] >= 1.0) & (ar + 1 < m))
            acc["bars"] += int(m)
            acc["elig"] += int(elig.sum())
            acc["volx_finite"] += int(np.isfinite(f["volx_5"]).sum())
            acc["turnover_pos"] += int((to > 0).sum())
            masks = C.pattern_masks(f, d["c"], FLOOR_TO, None, with_new=False)
            masks["B_GEN3"] = (np.isfinite(f["ipos"]) & (f["ipos"] <= 0.15) & (f["ret_60"] <= -1.5)
                               & (to >= 1e7) & (d["c"] >= 1.0))
            for p in C.PATTERNS:
                acc["signals"][p] += int((masks[p] & elig).sum())
            acc["gen3"] += int((masks["B_GEN3"] & elig).sum())
    out = dict(
        rule="elig = MIN_HIST(240) & recency & turnover_60>=1e5(US floor) & close>=1 & 다음봉 존재",
        premarket=pre, regular_first_90min=reg,
        conclusion=("프리마켓은 volume=0 → turnover_60=0 → 거래대금 게이트에서 전량 탈락. "
                    "volx_* 특징도 NaN. 따라서 B팔(동결 파이프라인)은 프리마켓 신호 0건으로 "
                    "구조적으로 A팔과 같은 표본에서 경쟁할 수 없다."),
        note="정규장 대조군은 같은 게이트가 정상 작동함을 보이기 위한 것(게이트 자체 결함 아님).")
    json.dump(out, open(f"{OUT}/us_armB.json", "w"), ensure_ascii=False, indent=1)
    print(json.dumps(out, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
