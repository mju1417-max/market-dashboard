#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""85차 트랙C 백데이터 JSON 조립 — artifacts/* 를 하나의 평가 요약으로 묶는다."""
import json, os, hashlib, datetime as dt, glob

ART = "<WORKSPACE>/research/.p85_track_c/artifacts"
OUT = "<WORKSPACE>/research/evaluation_summaries/gpt_85th_track_c_20261125.json"
KST = dt.timezone(dt.timedelta(hours=9))
J = lambda n: json.load(open(os.path.join(ART, n)))

fr = J("freeze_reconcile.json"); la = J("liquidation_audit.json"); tp = J("trump_case.json")
kr = J("kr_s16_reconcile.json"); cs = J("control_study.json"); rm = J("true_expiry_remark.json")
hl = J("dayhl_audit.json"); ev = J("events_v2.json"); gaps = J("receipt_gaps.json")
ex = J("exit_rules_study.json"); cc = J("curve_compare.json"); bl = J("gen3_baseline.json")
sh = J("gen3_exit_rule_shadow_spec.json"); el = J("eligibility_300s.json"); gw = J("gap_window_closed.json")

# 큰 rows는 요약하고, ID 단위 표는 필요한 부분만 남긴다
audit_rows = la.pop("rows")
la["rows_top_stale"] = sorted([r for r in audit_rows if r.get("window_minus_exit_sec")],
                              key=lambda x: -x["window_minus_exit_sec"])[:60]
la["rows_gap_window"] = [r for r in audit_rows if str(r.get("exit_kst", "")).startswith("2026-11-24T22:0")]
cs_rows = cs.pop("rows")
cs["rows_summary"] = {"n": len(cs_rows),
                      "mean_excess_ctrl": cs["summary"]["mean_excess_ctrl"],
                      "worst5": sorted([(r["pnl"], r["symbol"], r["id"]) for r in cs_rows])[:5],
                      "best5": sorted([(r["pnl"], r["symbol"], r["id"]) for r in cs_rows], reverse=True)[:5]}

doc = {
 "schema": 1,
 "id": "gpt_85th_track_c_20261125",
 "title": "제85차 트랙C — GEN3 대조·추천 전략 개선·3시장 실전 발송 자격",
 "generated_at": dt.datetime.now(KST).isoformat(),
 "directive": "research/directives/gpt_85th_directive_20261125.md §4 (+ 추가 지시 #16833)",
 "boundary": "읽기 전용/격리. 운영 DB·수집기·동결 전략·실거래 수정 0. 텔레그램 실발송 0. 신규 예약 등록 0.",
 "inputs": fr["frozen_files"],
 "sections": {
  "1_ledger_freeze": {"freezes": fr["freezes"], "intervals": [
      {k: v for k, v in i.items() if k not in ("new_trades",)} for i in fr["intervals"]],
      "corrections_after_0400": fr["corrections_after_0400"],
      "settle_batches": fr["settle_batches_0350_0410"],
      "interval_new_trades": {f"{i['from']}->{i['to']}": i["new_trades"] for i in fr["intervals"]},
      "method_note": fr["note"]},
  "1b_liquidation_audit": la,
  "1c_trump_case": tp,
  "1d_gap_window_closed": gw,
  "1e_kr_s16": kr,
  "2_control_study": cs,
  "2b_true_expiry_remark": rm,
  "3a_receipt_gaps": {k: v for k, v in gaps.items() if k != "outage_list"},
  "3b_dayhl_mismatch": hl,
  "3c_unique_events": ev,
  "3d_event_availability": J("event_availability.json"),
  "3e_gap_lost_surges": J("gap_lost_surges.json"),
  "4a_curve_compare": cc,
  "4b_gen3_baseline": bl,
  "4c_exit_rules": ex,
  "4d_shadow_spec": sh,
  "5_eligibility_300s": el,
 },
 "headline": {
  "freeze_counts": {f["freeze"]: [f["reconstructed_n"], f["gh_closed"]] for f in fr["freezes"]},
  "freeze_sums": {f["freeze"]: [f["reconstructed_sum_pnl_pct"], f["gh_sum_pnl_pct"]] for f in fr["freezes"]},
  "rebound_giveback": {"F1_to_F3_pct": round(fr["freezes"][2]["reconstructed_sum_pnl_pct"] - fr["freezes"][0]["reconstructed_sum_pnl_pct"], 3),
                       "F3_to_F5_pct": round(fr["freezes"][4]["reconstructed_sum_pnl_pct"] - fr["freezes"][2]["reconstructed_sum_pnl_pct"], 3)},
  "top1_trade": {"id": "UPBIT_GEN3-00563", "symbol": "KRW-SKY", "pnl": 49.85},
  "sum_excl_top1": -11.763, "mean_excl_top1": -0.0105,
  "stale_expiry_share": round(la["expiry_stale"]["n"] / la["n_audited"], 4),
  "control_excess_ci": cs["summary"]["ci_excess_ctrl"],
  "unique_event_recall": ev["unique"]["captured"], "unique_events": ev["unique"]["events"],
  "chosen_exit_rule": ex["selection"]["chosen_on_derive"], "holdout_rank": ex["selection"]["holdout_rank"],
  "eligibility": {k: v["verdict"] for k, v in el["market_eligibility"].items()},
 },
 "verification": "research/test_results/verify_p85_track_c_20261125.json (24/24 PASS)",
}
json.dump(doc, open(OUT, "w"), ensure_ascii=False, indent=1)
print("wrote", OUT, os.path.getsize(OUT))
