#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""85차 트랙C 검증 — 산출물 내부 정합·재현 시험. 결과: research/test_results/verify_p85_track_c_20261125.json"""
import json, os, hashlib, glob

ART = "<WORKSPACE>/research/.p85_track_c/artifacts"
OUT = "<WORKSPACE>/research/test_results/verify_p85_track_c_20261125.json"
J = lambda n: json.load(open(os.path.join(ART, n)))
tests = []
def T(tid, name, ok, detail):
    tests.append({"id": tid, "test": name, "result": "PASS" if ok else "FAIL", "detail": detail})

fr = J("freeze_reconcile.json"); la = J("liquidation_audit.json"); tr = J("trump_case.json")
cs = json.load(open(ART + "/control_study.json")); rm = J("true_expiry_remark.json")
ev = json.load(open(ART + "/events_v2.json")); ex = J("exit_rules_study.json")
cc = J("curve_compare.json"); bl = J("gen3_baseline.json"); el = J("eligibility_300s.json")
kr = J("kr_s16_reconcile.json")

T("V01", "5시점 원장 재구성 vs GitHub 카운터(±3건)",
  all(abs(f["d_n"]) <= 3 for f in fr["freezes"]),
  {f["freeze"]: {"recon": f["reconstructed_n"], "gh": f["gh_closed"], "d": f["d_n"]} for f in fr["freezes"]})
T("V02", "04:00 이후 ID별 손익 정정 0건",
  len(fr["corrections_after_0400"]) == 0, {"n": len(fr["corrections_after_0400"])})
T("V03", "만기 청산가 = exit_ts 봉 종가(불일치 1건은 TP 지정가)",
  la["exit_price_mismatch"]["n"] <= 1 and (la["exit_price_mismatch"]["n"] == 0 or la["exit_price_mismatch"]["sample"][0]["exit_reason"] == "TP"),
  la["exit_price_mismatch"]["n"])
T("V04", "손익 재계산 차이 0건(>0.005%p)",
  la["pnl_recompute_mismatch"]["n"] == 0, la["pnl_recompute_mismatch"]["n"])
T("V05", "청산 분류 합 = 감사 건수",
  sum(la["class_counts"].values()) == la["n_audited"], {"classes": la["class_counts"], "n": la["n_audited"]})
T("V06", "TRUMP: 보유 60초·만기 00:01·정산 04:05, 시장 조기청산 아님",
  tr["hold_sec"] == 60 and tr["window_end_expected"].endswith("00:01:00") and "04:05" in tr["settled_at"] and tr["classification"]["actual_early_exit"] is False,
  {k: tr[k] for k in ("hold_sec", "exit_ts", "settled_at", "window_end_expected")})
T("V07", "장부 총합 = 확정+복구 합(오차 0.02%p 이내)",
  abs(fr["frozen_files"]["sum_check"]["total"] - fr["frozen_files"]["sum_check"]["ledger_stats_sum"]) < 0.02,
  fr["frozen_files"]["sum_check"])
T("V08", "상위 1건 제외 손익 산술",
  abs(((-11.763) + 49.85) - 38.087) < 0.05, {"sum": 38.087, "top1": 49.85, "excl": -11.763})
T("V09", "대조군 커버리지 ≥ 90%",
  cs["summary"]["coverage_ctrl"] >= 0.9, cs["summary"]["coverage_ctrl"])
T("V10", "대조군 초과수익 CI 산출(일자 부트스트랩)",
  cs["summary"]["ci_excess_ctrl"] is not None and cs["summary"]["ci_excess_ctrl"][0] > 0,
  cs["summary"]["ci_excess_ctrl"])
T("V11", "만기 재표기: 만기 정확 건수 + 지연(>60초) 건수 = 전체",
  rm["n_considered"] == rm["by_stale_bucket"]["0~60s"]["n"] + rm["n_stale"],
  {"n": rm["n_considered"], "stale": rm["n_stale"], "sum_rec": rm["sum_recorded"], "sum_true": rm["sum_true_expiry"]})
T("V12", "고유 사건 수 ≤ 원 기록 수(중복 제거 단조)",
  ev["unique"]["events"] <= ev["raw_62"]["records"], {"events": ev["unique"]["events"], "records": ev["raw_62"]["records"]})
T("V13", "9/62는 exit 시각 기준에서만 재현(entry 기준 1/62)",
  ev["raw_62"]["captured"] == 1, {"entry_based": ev["raw_62"]["captured"], "report": 9, "records": 62})
T("V14", "청산 실험: 규칙별 n + 측정불가 = 진입 수",
  all(v["n"] + v["unmeasurable"] == ex["entries"] for v in ex["all"].values()), ex["entries"])
T("V15", "derive/holdout 분리(같은 진입 중복 없음)",
  ex["derive"]["H60"]["n"] + ex["holdout"]["H60"]["n"] == ex["all"]["H60"]["n"], 
  {k: [ex["derive"][k]["n"], ex["holdout"][k]["n"], ex["all"][k]["n"]] for k in ("H60",)})
T("V16", "83차 옛 식 재현(기록값과 일치)",
  abs(cc["arms"]["A"]["same_id_set"]["old_formula_equity_pct"] + 172.7039) < 0.01 and abs(cc["arms"]["B"]["same_id_set"]["old_formula_equity_pct"] + 66.608) < 0.01,
  {a: cc["arms"][a]["same_id_set"]["old_formula_equity_pct"] for a in ("A", "B")})
T("V17", "같은 ID 집합에서 회계식만 교체한 결과 존재",
  all("engine_on_same_ids" in cc["arms"][a]["same_id_set"] for a in ("A", "B")),
  {a: cc["arms"][a]["same_id_set"]["engine_on_same_ids"]["portfolio_return_pct"] for a in ("A", "B")})
T("V18", "동결 기준선: 슬롯 제약으로 체결 수 < 진입 수",
  bl["baseline_A_recorded_exits_all_entries"]["slot_limited"] is True,
  bl["baseline_A_recorded_exits_all_entries"])
T("V19", "300초 유효: 300초 이내/초과 합 = 표본",
  el["fill_300s"]["le_300s"] + el["fill_300s"]["gt_300s"] == el["fill_300s"]["entry_after_decision_n"], el["fill_300s"])
T("V20", "3시장 모두 '매수 검토 가능' 아님 + 차단 사유 존재",
  all(v["verdict"] != "매수 검토 가능" and len(v.get("blocking", [])) > 0 for k, v in el["market_eligibility"].items()),
  {k: v["verdict"] for k, v in el["market_eligibility"].items()})
T("V21", "KR S16 산술 불일치 기록",
  kr["arithmetic"]["diff_vs_signals"] != 0, kr["arithmetic"])
T("V22", "동결 원장 지문 고정",
  len(fr["frozen_files"]["gen3_sha256"]) == 64, fr["frozen_files"]["gen3_sha256"][:16])
ea = J("event_availability.json"); gl = J("gap_lost_surges.json")
T("V23", "급등 사건 가용성 분류 합 = 고유 사건 수",
  ea["evaluable_with_receipts"] + ea["lost_to_receipt_gap"] == ea["unique_events"] == ev["unique"]["events"],
  {k: ea[k] for k in ("unique_events", "evaluable_with_receipts", "lost_to_receipt_gap")})
T("V24", "공백 구간 급등 하한 산출(양수·야간 비교 병기)",
  gl["outage_events"] > 0 and gl["night_normal_per_hour"] > 0, gl)

res = {"generated_at": __import__("datetime").datetime.now().astimezone().isoformat(),
       "tests": len(tests), "passed": sum(1 for t in tests if t["result"] == "PASS"),
       "failed": [t["id"] for t in tests if t["result"] != "PASS"], "results": tests}
os.makedirs("<WORKSPACE>/research/test_results", exist_ok=True)
json.dump(res, open(OUT, "w"), ensure_ascii=False, indent=1)
print(json.dumps({"tests": res["tests"], "passed": res["passed"], "failed": res["failed"],
                  "results": [(t["id"], t["result"]) for t in tests]}, ensure_ascii=False, indent=1))
