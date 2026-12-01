#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P80 트랙C P1 — N1 보유 중 축소/청산 독립 실험.

같은 보유 포지션(B_GEN3 × C_new × TP2/SL1.5/120)에서
  ① 기존 매도 유지 ② N1 발생 시 50% 축소 ③ N1 발생 시 전량 청산
을 비교한다. N1 = N1_LOWVOL_INFLOW 신호(1,800초 쿨다운), 체결가 = 신호 다음 봉 시가.

사용: python3 p80c_n1.py UP|KR|US
산출: out/n1_<MK>.json
"""
from __future__ import annotations

import json
import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p80c_lib as L  # noqa: E402
from p80c_models import DS, nmean  # noqa: E402

OUT = L.OUT


def main():
    market = sys.argv[1]
    c = L.COST[market]
    d = L.load_cand(market)
    d = DS.from_pl(d)
    fam = np.array([str(x) for x in d["family"]], dtype=object)
    base = d.subset((fam == "B_GEN3") & (d["x_filled"] == 1) & np.isfinite(d["x_exit_ts"]))
    n1 = d.subset((fam == "N1_LOWVOL_INFLOW") & np.isfinite(d["x_entry_ts"]))
    n1_sym = np.array([str(x) for x in n1["symbol"]], dtype=object)
    n1_ts = n1["x_entry_ts"].astype(np.int64)
    n1_px = n1["x_entry_px"].astype(float)
    order = np.argsort(n1_ts, kind="stable")
    n1_sym, n1_ts, n1_px = n1_sym[order], n1_ts[order], n1_px[order]
    # 종목별 목록
    by = {}
    for s, t, p in zip(n1_sym, n1_ts, n1_px):
        by.setdefault(s, []).append((int(t), float(p)))
    rows = []
    for i in range(base.n):
        s = str(base["symbol"][i])
        ent = int(base["x_entry_ts"][i]); ext = int(base["x_exit_ts"][i])
        epx = float(base["x_entry_px"][i])
        gross = float(base["x_gross"][i])
        if not (np.isfinite(gross) and np.isfinite(epx) and epx > 0):
            continue
        net_base = gross - c
        lst = by.get(s, [])
        trig = None
        for t, p in lst:
            if ent < t < ext:
                trig = (t, p)
                break
            if t >= ext:
                break
        rec = dict(symbol=s, entry_ts=ent, exit_ts=ext, net_base=net_base,
                   n1=int(trig is not None))
        if trig:
            t, p = trig
            pnl_n1 = (p / epx - 1.0) * 100.0
            rec.update(n1_ts=t, n1_delay_min=(t - ent) / 60.0, pnl_n1=pnl_n1,
                       net_cut100=pnl_n1 - c,
                       net_cut50=0.5 * pnl_n1 + 0.5 * gross - c,
                       extra_fee_50=0.5 * 0.015,
                       avoided_loss=float(max((pnl_n1 - c) - net_base, 0.0)),
                       missed_gain=float(max(net_base - (pnl_n1 - c), 0.0)))
        rows.append(rec)
    arr = {k: np.array([r.get(k, np.nan) for r in rows], float) for k in
           ("net_base", "n1", "net_cut100", "net_cut50", "pnl_n1", "n1_delay_min",
            "avoided_loss", "missed_gain")}
    m = arr["n1"] == 1
    res = dict(market=market, cost_pct=c, n_trades=int(len(rows)), n_with_n1=int(m.sum()),
               n1_share=round(float(m.mean()), 4) if len(rows) else None,
               base=dict(mean=round(float(nmean(arr["net_base"])), 4),
                         win=round(float(np.nanmean(arr["net_base"] > 0)), 4),
                         sum=round(float(np.nansum(arr["net_base"])), 2)),
               with_n1=dict(
                   base_mean=round(float(nmean(arr["net_base"][m])), 4),
                   base_sum=round(float(np.nansum(arr["net_base"][m])), 2),
                   cut100_mean=round(float(nmean(arr["net_cut100"][m])), 4),
                   cut100_sum=round(float(np.nansum(arr["net_cut100"][m])), 2),
                   cut50_mean=round(float(nmean(arr["net_cut50"][m])), 4),
                   cut50_sum=round(float(np.nansum(arr["net_cut50"][m])), 2),
                   pnl_n1_mean=round(float(nmean(arr["pnl_n1"][m])), 4),
                   delay_median=round(float(np.nanmedian(arr["n1_delay_min"][m])), 1),
                   avoided_loss_sum=round(float(np.nansum(arr["avoided_loss"][m])), 2),
                   missed_gain_sum=round(float(np.nansum(arr["missed_gain"][m])), 2),
                   n_worse=int(np.nansum((arr["net_cut100"][m] - arr["net_base"][m]) < 0)),
                   n_better=int(np.nansum((arr["net_cut100"][m] - arr["net_base"][m]) > 0)),
                   delta_ci=L.boot_ci(arr["net_cut100"][m] - arr["net_base"][m]),
                   share_better=round(float(np.nanmean((arr["net_cut100"][m] - arr["net_base"][m]) > 0)), 4),
                   delta_cut100_vs_base=round(float(nmean(arr["net_cut100"][m] - arr["net_base"][m])), 4),
                   delta_cut50_vs_base=round(float(nmean(arr["net_cut50"][m] - arr["net_base"][m])), 4)),
               all_trades=dict(
                   cut100_mean=round(float(nmean(np.where(m, arr["net_cut100"], arr["net_base"]))), 4),
                   cut50_mean=round(float(nmean(np.where(m, arr["net_cut50"], arr["net_base"]))), 4),
                   cut50_mean_extra_fee=round(float(nmean(np.where(m, arr["net_cut50"] - 0.0075, arr["net_base"]))), 4),
                   delta_cut100=round(float(nmean(np.where(m, arr["net_cut100"], arr["net_base"]) - arr["net_base"])), 4),
                   delta_cut50=round(float(nmean(np.where(m, arr["net_cut50"], arr["net_base"]) - arr["net_base"])), 4)),
               note="비례 수수료 가정에서는 50% 분할매도의 총 매도대금이 100%와 같아 추가 비용 0. "
                    "고정 수수료 민감도만 0.015%p·0.5건으로 별도 계산.")
    json.dump(res, open(f"{OUT}/n1_{market}.json", "w"), ensure_ascii=False, indent=1, default=str)
    print(market, json.dumps(res["with_n1"], ensure_ascii=False), res["all_trades"])


if __name__ == "__main__":
    main()
