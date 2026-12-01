#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""88차 트랙B 보완(#18529) 합병 — supplement.json 4개 항목을 백데이터 JSON에 편입한다.

원칙
  - 기존 백데이터(`gpt_88th_track_b_20261126.json`)는 읽어서 키만 추가한다. 재계산·재조립 없음.
  - 보고서 `.md`는 사람이 쓴 본문이므로 이 스크립트가 건드리지 않는다(합병 후 별도 검증).
산출
  - research/evaluation_summaries/gpt_88th_track_b_20261126.json (supplement_* 키 추가)
"""
from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone

WS = "<WORKSPACE>"
HERE = os.path.join(WS, "research", ".p88_track_b")
BUNDLE = os.path.join(WS, "research", "evaluation_summaries", "gpt_88th_track_b_20261126.json")
KST = timezone(timedelta(hours=9))


def main():
    sup = json.load(open(os.path.join(HERE, "supplement.json")))
    d = json.load(open(BUNDLE))

    p1 = sup["part1_audit_1415"]
    p2 = sup["part2_filter_comparison"]
    p3 = sup["part3_sample_roles"]
    p4 = sup["part4_promotion_criteria"]

    base = p2["base"]
    arms = {a["arm"]: a for a in p2["three_way"]}
    fA = p2["filters"]["REGIME_GATE_R1"]
    fB = p2["filters"]["ENTRY_GAP_R1"]
    fAB = p2["filters"]["BOTH"]
    fA_look = p2["filters"]["REGIME_GATE_R1_containing_bucket"]

    d["directive"] = ("research/directives/gpt_88th_directive_20261126.md §2·§3 "
                      "+ 사용자 보완 지시 #18529(1~4항)")
    d["merged_at"] = datetime.now(KST).isoformat(timespec="seconds")
    d["supplement_meta"] = {
        "source": "research/.p88_track_b/supplement.json",
        "script": "research/.p88_track_b/p88b_supplement.py",
        "merge_script": "research/.p88_track_b/p88b_merge.py",
        "generated_at": sup["generated_at"],
        "snapshot": sup["snapshot"],
        "scope": sup["scope"],
        "reuse_note": ("기존 산출물(gen3_horizon_rows.json·regime_feats.json·analysis.json·decomposition.json"
                       "·extras.json·lgbm.json)과 원장 mode=ro, 공개 저장소 clone 사본만 재사용. 전체 재실행 없음."),
    }

    d["supplement_summary"] = {
        "1_audit_1415_34": {
            "window": "10:45:23(closed 1,232) → 13:45:02(1,266) 커밋 차분",
            "gpt_claim": {"n": 34, "wins": 11, "sum_pnl_pct": -32.296},
            "verified": {"n": p1["windows"]["w34"]["n"], "wins": p1["windows"]["w34"]["wins"],
                         "commit_sum_pnl_pct": p1["reconciliation"]["commit_34_sum"],
                         "ledger_sum_3dp": p1["reconciliation"]["ledger_34_sum_3dp"]},
            "parts": {"prior_22": {"n": 22, "wins": 8, "sum": p1["windows"]["w22"]["sum_pnl_pct_3dp"],
                                   "ids": "01308~01329"},
                      "later_12": {"n": 12, "wins": 3, "sum": p1["windows"]["w12"]["sum_pnl_pct_3dp"],
                                   "ids": "01330~01341"}},
            "unidentified_two": {
                "ids": [r["id"] for r in p1["unidentified_two"]],
                "detail": {r["id"]: r["pnl_pct"] for r in p1["unidentified_two"]},
                "public_coverage": p1["public_id_coverage"],
                "cause": p1["cluster_explaining_missing"],
                "verdict": "공개 recent_trades(4슬롯)에는 안 잡혔지만 내부 원장에서 값이 확정된 2건(11:24:59 정산, 같은 4분에 6건 정산되어 슬롯에서 밀림). 34건·11승은 확정.",
            },
            "verdict": p1["reconciliation"]["verdict"],
        },
        "2_three_way": {
            "base_group": "GEN3 1,277건(14:34 스냅숏), 비용 왕복 0.1999% 차감 후 pnl_pct",
            "arms": {a["arm"]: {"trades": a["trades"], "sum_pnl_pct": a["sum_pnl_pct"],
                                "per_candidate_pct": a["per_candidate_pct"],
                                "mean_per_trade_pct": a["mean_per_trade_pct"],
                                "profit_factor": a["profit_factor"],
                                "mean_excl_top3": a["mean_excl_top3"], "mean_excl_top5": a["mean_excl_top5"]}
                     for a in p2["three_way"]},
            "retention_removal": {
                "A_regime_causal": {"retention": fA["retention"], "removal": fA["removal"],
                                    "forgone_net_profit_pct": fA["forgone_net_profit_pct"],
                                    "avoided_net_loss_pct": fA["avoided_net_loss_pct"]},
                "B_entry_gap": {"retention": fB["retention"], "removal": fB["removal"],
                                "forgone_net_profit_pct": fB["forgone_net_profit_pct"],
                                "avoided_net_loss_pct": fB["avoided_net_loss_pct"]},
                "A_plus_B": {"retention": fAB["retention"], "removal": fAB["removal"],
                             "forgone_net_profit_pct": fAB["forgone_net_profit_pct"],
                             "avoided_net_loss_pct": fAB["avoided_net_loss_pct"]},
            },
            "lookahead_correction": {
                "note": ("보고서 §6.2의 '브레드스<45% & 가속도>−0.18 = 836건 +0.126/건 PF 1.187'은 "
                         "진입 시각이 속한 15분 버킷의 종가까지 쓴 값이다(룩어헤드). 직전 완결 버킷만 쓰는 "
                         "인과 버전은 781건 −0.0268/건 PF 0.967로 개선 폭이 +0.012/건까지 줄어든다."),
                "containing_bucket": {"trades": fA_look["kept"]["n"], "mean": fA_look["kept"]["mean_pnl_pct"],
                                      "pf": fA_look["kept"]["profit_factor"]},
                "causal_prev_bucket": {"trades": fA["kept"]["n"], "mean": fA["kept"]["mean_pnl_pct"],
                                       "pf": fA["kept"]["profit_factor"]},
            },
            "baseline": {"n": base["n"], "wins": base["wins"], "sum_pnl_pct": base["sum_pnl_pct"],
                         "mean_pnl_pct": base["mean_pnl_pct"], "profit_factor": base["profit_factor"],
                         "ci95": base["ci95_block_bootstrap"], "latency": base["latency"]},
            "per_arm_latency": {"A_kept": fA["latency_kept"], "A_excluded": fA["latency_excluded"],
                                "B_kept": fB["latency_kept"], "B_excluded": fB["latency_excluded"]},
            "budget": p2["days"],
        },
        "3_roles": {
            "cause_analysis_only": "GEN3 1,266(13:45) + ZVOL 79 = 1,345건 → 원인 분석 전용",
            "strategy_specific": list(p3["strategy_specific"]["groups"].keys()),
            "judgment": p3["judgment"],
        },
        "4_promotion": p4,
    }

    # 4개 항목 본문(기계 판독 전체) — 단 거래 단위 배열은 기존 조립 방식대로 표본만 담고 전체는 supplement.json에 둔다
    p2_slim = {k: v for k, v in p2.items() if k != "per_trade"}
    p2_slim["per_trade_n"] = len(p2["per_trade"])
    p2_slim["per_trade_sample"] = p2["per_trade"][:10]
    p2_slim["per_trade_full"] = "research/.p88_track_b/supplement.json → part2_filter_comparison.per_trade"

    d["supplement_1_audit_1415"] = p1
    d["supplement_2_filter_three_way"] = p2_slim
    d["supplement_3_sample_roles"] = p3
    d["supplement_4_promotion_criteria"] = p4

    json.dump(d, open(BUNDLE, "w"), ensure_ascii=False, indent=1)
    print("merged ->", BUNDLE, os.path.getsize(BUNDLE))


if __name__ == "__main__":
    main()
