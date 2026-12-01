#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P81 트랙C — 데이터 범위·결측 계측(지시서 4항①). 산출: out/scope2_<MK>.json"""
from __future__ import annotations

import json
import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p81c_common as M  # noqa: E402


def main():
    out = {}
    for market in ("UP", "KR", "US"):
        cov, nb, span, ndays, eligible, total = [], [], [], 0, 0, 0
        syms = 0
        for sym, d in M.iter_bars(market):
            if d is None:
                continue
            syms += 1
            ts, c = d["ts"], d["c"]
            total += ts.size
            dy = d["days"]
            # 240봉 연속 이력 가용 봉
            ar = np.arange(ts.size)
            rec = np.zeros(ts.size, bool); rec[1:] = np.diff(ts) <= 300
            span_ok = np.ones(ts.size, bool)
            ii = ar[M.MIN_HIST:]
            span_ok[ii] = (ts[ii] - ts[ii - M.MIN_HIST]) <= 3 * 86400
            eligible += int((rec & span_ok & (ar + 1 < ts.size)).sum())
            for day in np.unique(dy):
                m = dy == day
                t = ts[m]
                ndays += 1
                nb.append(int(m.sum()))
                sp = int(t[-1] - t[0]) // 60 + 1
                span.append(sp)
                cov.append(float(m.sum()) / sp)
        cov = np.array(cov); nb = np.array(nb)
        out[market] = dict(
            symbols=int(syms), symbol_days=int(ndays), bars=int(total),
            eligible_bars=int(eligible),
            eligible_share=round(float(eligible / max(total, 1)), 4),
            coverage_median=round(float(np.median(cov)), 4),
            coverage_p10=round(float(np.percentile(cov, 10)), 4),
            symbol_days_lt90pct=int((cov < 0.90).sum()),
            symbol_days_lt90pct_share=round(float((cov < 0.90).mean()), 4),
            symbol_days_ge240bars=int((nb >= 240).sum()),
            symbol_days_ge240_share=round(float((nb >= 240).mean()), 4),
            median_bars_per_symbol_day=float(np.median(nb)),
            note=("UP=거래소 일괄 다운로드(빈 구간=무체결)" if market == "UP"
                  else "수집기 1분봉(빈 구간=수집 누락 또는 무체결)"),
        )
        print(market, out[market], flush=True)
    json.dump(out, open(f"{M.OUT}/scope2.json", "w"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()
