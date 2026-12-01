#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/fill_delay_analysis.py — 모의체결 지연이 정밀도·손익에 미치는 영향(18차 P0-3).

무엇을 재나
  OOS(2026-11-04~11-18)에서 ACCEL·ZVOL2.5 의 온라인 선택(FIFO B10·쿨다운 30분)을 그대로 쓰고,
  **진입 시점만** 바꿔 같은 선택을 비교한다.

    A. 이론적 다음 봉 시가      = 결정(신호봉 마감 ts+60)에 시작하는 봉의 시가
    B. 추가 1·3·5분 지연 시가   = 결정 + d분에 시작하는 봉의 시가
    (참고 d=0 = 신호봉 종가 — 기존 평가기의 기준)

  측정: 진입 후 정밀도(+5%가 -3%보다 먼저), 기대 순손익(비용 0.20% 차감), 손절 빈도, 추격 진입 비율
  (진입 시가가 신호봉 종가보다 +2% 이상 높은 비율 / 진입 전에 이미 +5%에 닿아 있었던 비율).
  봉이 끊겨(1분 연속 아님) 그 시각 시가를 쓸 수 없으면 `censored`로 세고 성과에서 제외한다.

원칙
  운영 DB·원장은 `mode=ro` 로만 읽는다(쓰기 0건). 미측정 항목은 `null` 로 남긴다.
사용: python3 research/fill_delay_analysis.py [--out research/fill_delay_20261120.json]
"""
from __future__ import annotations

import argparse
import json
import sys

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research")
import online_evaluator as OE  # noqa: E402

MKT = "UP"
RULES = ("ACCEL", "ZVOL2.5")
DELAYS = (0, 1, 3, 5)


def simulate(C, bars, names, sel, d):
    """진입 = 결정(d=0: 신호봉 마감) + d분 봉의 **시가**. 60분 TP/SL 시뮬."""
    fee = OE.FEE[MKT] * 100.0
    rows, cens, chase = [], 0, []
    for i in sel:
        a = bars[names[int(C["sym"][i])]]
        bts, bo, bh, bl, bc = a["ts"], a["o"], a["h"], a["l"], a["c"]
        k = int(np.searchsorted(bts, int(C["ts"][i])))
        if k >= len(bts) or bts[k] != int(C["ts"][i]):
            cens += 1
            continue
        ke = k + 1 + d                       # 결정 = k+1 (ts+60) 기준 d분 추가
        if ke + OE.HOLD >= len(bts) or bts[ke] - bts[k] != 60 * (1 + d) \
                or bts[ke + OE.HOLD] - bts[ke] != 60 * OE.HOLD:
            cens += 1
            continue
        ent = float(bo[ke])
        if not np.isfinite(ent) or ent <= 0:
            cens += 1
            continue
        sig_close = float(bc[k])
        gap = (ent / sig_close - 1.0) * 100.0
        chase.append(gap)
        hh, ll = bh[ke + 1:ke + 1 + OE.HOLD], bl[ke + 1:ke + 1 + OE.HOLD]
        it = np.nonzero(hh >= ent * (1 + OE.TP))[0]
        isl = np.nonzero(ll <= ent * (1 - OE.SL))[0]
        ktp = int(it[0]) + 1 if len(it) else 10 ** 6
        ksl = int(isl[0]) + 1 if len(isl) else 10 ** 6
        if ktp < ksl:
            gross, code = OE.TP * 100, "tp"
        elif ksl < ktp:
            gross, code = -OE.SL * 100, "sl"
        else:
            gross, code = (float(bc[ke + OE.HOLD]) / ent - 1.0) * 100, "time"
        # 진입 전에 이미 +5%에 닿았는가(그 시점 매수는 목표가를 놓친 상태)
        pre = bool(np.any(bh[k + 1:ke + 1] >= sig_close * (1 + OE.TP)))
        hit5 = bool(np.any(hh >= ent * (1 + OE.TP)))
        rows.append(dict(i=int(i), code=code, net=gross - fee, gap=gap, pre=pre, hit5=hit5,
                         hold=ktp if ktp < ksl else (ksl if ksl < ktp else OE.HOLD)))
    net = np.array([r["net"] for r in rows])
    gap = np.array(chase) if chase else np.array([0.0])
    out = dict(delay_min=d, n=len(rows), censored=int(cens),
               precision=round(float((net > 0).mean()), 4) if len(net) else None,
               tp_rate=round(float(np.mean([r["code"] == "tp" for r in rows])), 4) if rows else None,
               sl_rate=round(float(np.mean([r["code"] == "sl" for r in rows])), 4) if rows else None,
               time_rate=round(float(np.mean([r["code"] == "time" for r in rows])), 4) if rows else None,
               mean_net=round(float(net.mean()), 4) if len(net) else None,
               median_net=round(float(np.median(net)), 4) if len(net) else None,
               sum_net_pct=round(float(net.sum()), 2) if len(net) else None,
               win_rate=round(float((net > 0).mean()), 4) if len(net) else None,
               gap_mean=round(float(gap.mean()), 3), gap_median=round(float(np.median(gap)), 3),
               chase_2pct=round(float((gap >= 2.0).mean()), 4),
               chase_5pct=round(float((gap >= 5.0).mean()), 4),
               pre_tp=round(float(np.mean([r["pre"] for r in rows])), 4) if rows else None,
               hit5_rate=round(float(np.mean([r["hit5"] for r in rows])), 4) if rows else None,
               hold_median=float(np.median([r["hold"] for r in rows])) if rows else None,
               ids=[r["i"] for r in rows],
               tp_ids=[r["i"] for r in rows if r["code"] == "tp"],
               hit5_ids=[r["i"] for r in rows if r["hit5"]],
               net_by_id={str(r["i"]): round(r["net"], 4) for r in rows},
               gap_by_id={str(r["i"]): round(r["gap"], 3) for r in rows})
    return out


def mcnemar_exact(a_ids, b_ids):
    """같은 선택(짝지은 표본)의 성공/실패 변화 — 불일치 쌍만으로 양측 정확 이항검정."""
    import math
    A, B = set(a_ids), set(b_ids)
    both = len(A & B)
    a_only, b_only = len(A - B), len(B - A)
    n = a_only + b_only
    if n == 0:
        return dict(both=both, a_only=0, b_only=0, p=1.0)
    k = min(a_only, b_only)
    p = sum(math.comb(n, j) for j in range(0, k + 1)) * (0.5 ** n) * 2
    return dict(both=both, a_only=a_only, b_only=b_only, p=round(min(1.0, p), 4))


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="<WORKSPACE>/research/fill_delay_20261120.json")
    a = ap.parse_args(argv)
    z = np.load(f"{OE.PD19}/{MKT}.npz")
    Z = {k: z[k] for k in z.files}
    meta = json.load(open(f"{OE.PD19}/{MKT}_meta.json"))
    names = meta["symbols"]
    bars = OE.load_bars(MKT)
    C = OE.build_candidates(MKT, Z, meta, bars)
    oos = np.isin(C["labels"][C["day"]], OE.CFG[MKT]["OOS"])
    doc = dict(market=MKT, oos_days=OE.CFG[MKT]["OOS"], fee_pct=OE.FEE[MKT] * 100,
               tp=OE.TP * 100, sl=OE.SL * 100, hold_min=OE.HOLD,
               note="선택은 OOS FIFO B10·쿨다운 30분 그대로, 진입 시점만 변경", rules={})
    for rn in RULES:
        mask, score = OE.RULES[rn]["fn"](C)
        idx = np.where(mask & oos)[0]
        sel = OE.sel_fifo(idx, C["day"], C["ts"], C["sym"], 10, OE.CD_PRIMARY)
        lab = C["lab"][sel]
        lab_known = lab[lab >= 0]
        rec = dict(n_signal_oos=int(len(idx)), n_selected=int(len(sel)),
                   label_precision=round(float((lab_known == 1).mean()), 4) if len(lab_known) else None,
                   label_censored=int((lab < 0).sum()), by_delay={})
        for d in DELAYS:
            rec["by_delay"][f"d{d}"] = simulate(C, bars, names, sel, d)
        A = rec["by_delay"]["d0"]
        rec["paired_vs_A"] = {}
        for d in DELAYS[1:]:
            B = rec["by_delay"][f"d{d}"]
            rec["paired_vs_A"][f"d{d}"] = dict(
                net=round(sum(B["net_by_id"].values()) - sum(A["net_by_id"].values()), 2),
                tp=mcnemar_exact(A["tp_ids"], B["tp_ids"]),
                hit5=mcnemar_exact(A["hit5_ids"], B["hit5_ids"]))
        doc["rules"][rn] = rec
        print(f"{rn}: sel={len(sel)} label_prec={rec['label_precision']}")
        for d in DELAYS:
            s = rec["by_delay"][f"d{d}"]
            print("  d=%d n=%d prec=%s net=%s sl=%s chase2=%s preTP=%s cens=%d"
                  % (d, s["n"], s["precision"], s["mean_net"], s["sl_rate"],
                     s["chase_2pct"], s["pre_tp"], s["censored"]))
    json.dump(doc, open(a.out, "w"), ensure_ascii=False, indent=1)
    print("saved", a.out)
    return 0


if __name__ == "__main__":
    sys.exit(main())
