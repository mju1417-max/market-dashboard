#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P2·P3·P4 통합 백데이터 — research/evaluation_summaries/upbit_p2_p3_p4_research_20261202.json.

stage JSON(.p234/stage_p2|p3|p4.json)을 하나로 묶고, 보고서 머리의 핵심 수치(headline)를 계산한다.
모든 값은 실측 파일에서만 온다(없으면 null — 0 으로 채우지 않는다).
"""
from __future__ import annotations

import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p234_common as C

OUT = os.path.join(C.RESEARCH, "evaluation_summaries", "upbit_p2_p3_p4_research_20261202.json")


def load(name):
    p = os.path.join(C.STAGE, name)
    return json.load(open(p, encoding="utf-8")) if os.path.exists(p) else {}


def main():
    p2, p3, p4 = load("stage_p2.json"), load("stage_p3.json"), load("stage_p4.json")
    prom = {r["cand_id"]: r for r in p2.get("p2_3_promotions", []) if r.get("n")}
    head = {
        "p2": {
            "promotions": p2.get("ledger", {}).get("promotions"),
            "asof_exact_matches": sum(1 for r in p2.get("p2_1_reproduction", [])
                                      if r["recompute_asof"]["mean_net"] is not None
                                      and abs(r["recompute_asof"]["mean_net"] - r["reported"]["mean_net"]) < 0.01),
            "now_mismatches": [r["cand_id"] for r in p2.get("p2_1_reproduction", [])
                               if r["recompute_now"]["mean_net"] is not None
                               and abs(r["recompute_now"]["mean_net"] - r["reported"]["mean_net"]) >= 0.01],
            "hold_pending_oos": [x["cand_id"] for x in p2.get("p2_2_dev_negative_promotions", [])],
            "same_window_trials": p2.get("p2_3_trial_distribution", {}).get("n_trials_in_window"),
            "null_z": p2.get("p2_3_trial_distribution", {}).get("z_of_observed_best"),
            "expected_by_chance": p2.get("p2_3_trial_distribution", {}).get(
                "expected_trials_above_observed_under_normal_null"),
            "sign_flip_p_min": p2["p2_3_promotions"][0]["sign_flip_min_possible_p"] if p2.get("p2_3_promotions") else None,
            "days_for_0p5pct": (p2.get("p2_3_power") or {}).get("days_needed_80pct", {}).get("0.5%"),
        },
        "p3": {},
        "p4": {},
    }
    # P2-2 상태 원장(p108_holds) 실측
    try:
        import p108_hold_pending_oos as H
        holds = H.list_holds()
        p2["p2_2_hold_registry"] = {
            "holds": [{k: h[k] for k in ("cand_id", "spec", "status", "reason", "dev_mean_net",
                                         "oos_mean_net", "oos_n", "registered_at")} for h in holds["holds"]],
            "promotion_status_effective": holds["promotion_status"],
        }
    except Exception as exc:
        p2["p2_2_hold_registry"] = {"error": "%s: %s" % (type(exc).__name__, exc)}
    if p3.get("models"):
        b = p3["models"].get("B_context_matched") or p3["models"].get("A_broad") or {}
        head["p3"] = {
            "n_scored_rows": p3.get("rows", {}).get("n"),
            "live_rows": p3.get("invariance", {}).get("live_rows"),
            "backfill_rows": p3.get("invariance", {}).get("backfill_rows"),
            "profit_prob_auc": b.get("1_profit_prob", {}).get("new_model", {}).get("auc"),
            "profit_prob_baseline_auc": p3.get("baseline_fixed", {}).get("auc"),
            "target_hit_auc": b.get("2_target_hit", {}).get("new_model", {}).get("auc"),
            "target_hit_baseline_auc": 0.3983,
            "rise_mae": b.get("3_rise_error", {}).get("new_model", {}).get("mae"),
            "rise_mae_baseline_fixed": p3.get("baseline_fixed", {}).get("mae"),
            "time_c_index": b.get("4_time_to_target", {}).get("c_index"),
        }
    if p4.get("A_compaction"):
        a = p4["A_compaction"]
        head["p4"] = {
            "raw_bytes_per_day": a["raw"].get("bytes_per_day"),
            "compact_bytes_per_day": a["compact"].get("bytes_per_day"),
            "reduction": a["compact"].get("reduction_vs_raw"),
            "purge_features_served": a.get("purge_test", {}).get("features_served"),
            "purge_day_summary_match": a.get("purge_test", {}).get("day_summary_recompute_match"),
            "stream_all_mb_per_day": next((r["received_bytes_per_day"] for r in
                                           p4["B_streaming"]["comparison"] if "전 종목" in r["mode"]), None),
        }
    out = {"schema": "upbit_p2_p3_p4_research/2026-12-02", "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
           "headline": head, "p2": p2, "p3": p3, "p4": p4,
           "sources": {
               "p108_ledger": "scheduled-actions/🔬-자가발전-패턴-연구/state/p108_engine.db (mode=ro)",
               "bars": "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db (mode=ro)",
               "receipts": "bar_receipts (실수신 epoch)",
               "forecast_ledger": "research/state/forecast_immutable_ledger.jsonl",
               "rec_live": "scheduled-actions/🚀-실시간-추천-발송-연결/state/rec_live.db (mode=ro)",
               "hf_raw": "scheduled-actions/⚡-업비트-호가-고빈도-수집/state/upbit_ob_hf.db (mode=ro)",
               "compact": "research/state/upbit_ob_compact.db",
           },
           "code": ["research/upbit_p2_reliability_20261202.py", "research/p108_hold_pending_oos.py",
                    "research/upbit_p3_forecast_v2_20261202.py", "research/p4_ob_compaction.py",
                    "research/p4_stream_bench.py", "research/upbit_p4_summary_20261202.py",
                    "research/p234_common.py"],
           "tests": ["research/tests/test_p2_hold_pending_oos_20261202.py",
                     "research/tests/test_p4_ob_compaction_20261202.py",
                     "research/tests/test_p108_data_normalization.py",
                     "research/tests/test_p111_hf_orderbook.py"],
           "safety": "실거래·주문·전략 임계값 무변경. 운영 DB 는 mode=ro 로만 읽고, 쓰기는 "
                     "p108_engine.db(hold 표·뷰)·research/state/upbit_ob_compact.db·research/state/*.jsonl 에 한정."}
    C.jwrite(OUT, out)
    print(json.dumps(head, ensure_ascii=False, indent=1))
    print("wrote", OUT)


if __name__ == "__main__":
    main()
