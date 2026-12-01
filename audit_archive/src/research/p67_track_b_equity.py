#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p67_track_b_equity.py — 제67차 P0-2: 진입시점 미확정 반영 · 5분 단위 자산곡선/MDD 재계산.

수정 전(66차) vs 수정 후(67차)
  A  p66 공식 엔진(`p66_track_b_c1_portfolio.simulate`, 무수정 임포트) — 일별·실현손익 기준 MDD
  B  같은 사건집합(66차 방식: 청산확정 사건만)을 5분 MTM 자산곡선으로 재측정 — 측정 입도 효과
  C  67차: 당시 발생한 주문 전부 반영(체결공백은 지연체결) + 5분 MTM + 미해결 포지션 평가
  C' C 에서 자본평가 시점을 t−1 종가로 바꾼 인과 버전(강건성)

경계: p66 스크립트는 임포트만, 패널·원자료는 읽기 전용. 쓰기는 `research/.p67_track_b/`에만.
"""
from __future__ import annotations

import json

import numpy as np

import p67_track_b_common as P
import p66_track_b_c1_portfolio as PP   # 읽기 전용 임포트(66차 공식 엔진)


def p66_reference(ev66, C, slot_of, slots):
    """A: 66차 공식 엔진 수치 재현(같은 함수·같은 사건집합)."""
    out = {}
    for st in P.STRATS:
        r = PP.simulate(ev66, C, slot_of, st, slots)
        out[st] = {k: r[k] for k in ("total_net_pct", "final_equity", "mdd_pct", "boot_ci95_daily",
                                     "n_taken", "fill_rate", "trade_net_mean_pct", "n_unresolved")}
    return out


def main():
    ev = P.jload(P.OUT67 / "events_all.json")
    if ev is None:
        raise SystemExit("먼저 research/p67_track_b_events.py")
    ev66 = P.jload(P.P66 / "c1_events_cache.json")
    C, mks = P.load_close5()
    slot_of = {m: i for i, m in enumerate(mks)}
    out = {
        "built_kst": P.now_kst(),
        "engine": {
            "capital": P.CAPITAL,
            "entry": "결정 직후 첫 거래 5분봉 시가(체결공백은 최초 거래봉 지연체결, 최대 60분)",
            "sizing": "진입 시점 평가자본/슬롯 균등(A·B·C), C'는 t−1 종가 기준(인과)",
            "cash": "현금 부족 시 부분체결, 슬롯 없으면 미체결",
            "cost": "진입 시 왕복 비용 전액 차감(net)",
            "exits": "24h 종가 / 72h TP+10%·SL−5% 선도달 / 미확정·데이터종료는 기말 5분 종가 평가",
            "mdd": "5분 자산곡선 고점대비 최대낙폭 — 실현(realized)과 MTM 두 가지",
            "bootstrap": "일별 수익률 2,000회 재표본 95% 구간(seed 67)",
        },
        "splits": {},
    }
    for split in ("OOS", "RETRO"):
        res = {}
        for st in P.STRATS:
            res[st] = {}
            for slots in (5, 20, 50, 100, 1000):
                b = P.simulate_5m(ev[split], C, slot_of, st, slots, include_pending_orders=False, sizing_lag=0)
                c = P.simulate_5m(ev[split], C, slot_of, st, slots, include_pending_orders=True, sizing_lag=0)
                c2 = P.simulate_5m(ev[split], C, slot_of, st, slots, include_pending_orders=True, sizing_lag=1)
                res[st][slots] = {"B_66set_5m": b, "C_67_all_orders_5m": c, "C2_67_causal_sizing": c2}
        # A: 66차 공식 엔진(모든 슬롯)
        A = {}
        for slots in (5, 20, 50, 100, 1000):
            A[str(slots)] = p66_reference(ev66[split], C, slot_of, slots)
        res["A_66_official"] = A
        out["splits"][split] = res
    # 곡선 저장(주요 설정) — 5분 자산곡선 전체
    curves = {}
    for split in ("OOS", "RETRO"):
        for st in P.STRATS:
            for slots in (20, 100):
                cc = P.simulate_5m(ev[split], C, slot_of, st, slots, return_curve=True)["curve"]
                curves[f"{split}|{st}|{slots}"] = cc
    P.jsave(P.OUT67 / "equity_curves.json", curves)

    # 판정
    verdict = {}
    for split in ("OOS", "RETRO"):
        rr = out["splits"][split]
        v = {}
        for st in P.STRATS:
            rows = {}
            for slots in (20, 100):
                a = rr["A_66_official"][str(slots)][st]
                b = rr[st][slots]["B_66set_5m"]
                c = rr[st][slots]["C_67_all_orders_5m"]
                c2 = rr[st][slots]["C2_67_causal_sizing"]
                rows[str(slots)] = {
                    "A66_total_net_pct": a["total_net_pct"], "A66_mdd_pct": a["mdd_pct"],
                    "A66_ci95": a["boot_ci95_daily"], "A66_n_taken": a["n_taken"],
                    "B_total_net_pct": b["total_net_pct"], "B_mdd_realized_pct": b["mdd_realized_pct"],
                    "B_mdd_mtm_pct": b["mdd_mtm_pct"], "B_ci95": b["boot_ci95_daily"],
                    "C_total_net_pct": c["total_net_pct"], "C_mdd_realized_pct": c["mdd_realized_pct"],
                    "C_mdd_mtm_pct": c["mdd_mtm_pct"], "C_ci95": c["boot_ci95_daily"],
                    "C_n_taken": c["n_taken"], "C_n_unresolved": c["n_unresolved"],
                    "C_max_concurrent": c["max_concurrent"],
                    "C2_total_net_pct": c2["total_net_pct"], "C2_mdd_mtm_pct": c2["mdd_mtm_pct"],
                    "C2_ci95": c2["boot_ci95_daily"],
                    "delta_C_minus_A_pp": P.r_((c["total_net_pct"] or 0) - (a["total_net_pct"] or 0)),
                    "delta_C_minus_B_pp": P.r_((c["total_net_pct"] or 0) - (b["total_net_pct"] or 0)),
                    "mdd_deepening_B_vs_A_pp": P.r_((b["mdd_mtm_pct"] or 0) - (a["mdd_pct"] or 0)),
                    "ci_lower_gt0": bool(c["boot_ci95_daily"][0] is not None and c["boot_ci95_daily"][0] > 0),
                }
            v[st] = rows
        verdict[split] = v
    best = []
    for split in ("OOS",):
        for st in P.STRATS:
            for slots in ("20", "100"):
                x = verdict[split][st][slots]
                best.append((x["C_ci95"][0], split, st, slots, x))
    best.sort(key=lambda z: (z[0] if z[0] is not None else -9e9), reverse=True)
    out["verdict"] = {
        "comparison": verdict,
        "best_ci_lower": {"split": best[0][1], "strategy": best[0][2], "slots": best[0][3],
                          "ci95": best[0][4]["C_ci95"], "total_net_pct": best[0][4]["C_total_net_pct"]},
        "any_ci_lower_gt0": any((verdict[s][st][k]["ci_lower_gt0"]
                                 for s in ("OOS", "RETRO") for st in P.STRATS for k in ("20", "100"))),
        "promotion": "불가 — 재사용 OOS·RETRO 어느 설정에서도 일별 95% CI 하한이 0 이하. "
                     "체결공백 59건을 당시 주문으로 되돌리면 사건단위 24h 순수익은 0.605%→0.379%, "
                     "72h 0.297%→0.132% 로 더 내려간다. 독립 미래 표본(2026-11-22 이후)도 아직 없다.",
    }
    P.jsave(P.OUT67 / "equity_v67.json", out)
    print(json.dumps({"stage": "equity",
                      "OOS_24h_slots20": verdict["OOS"]["24h_close"]["20"],
                      "OOS_72h_slots20": verdict["OOS"]["72h_tp10sl5"]["20"],
                      "any_ci_lower_gt0": out["verdict"]["any_ci_lower_gt0"]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
