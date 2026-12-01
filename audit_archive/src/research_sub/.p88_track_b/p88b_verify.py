#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""88차 트랙B 보완 합병 검증 — 백데이터 JSON 파싱·정합성 + 보고서 반영 확인.

검사
  1) JSON 파싱과 supplement_* 키 존재
  2) 1항: 22+12 = 34 (건수·승수·합계), 커밋 차분 정합, 34건 개별 행 수, 공개 확인 32/34
  3) 2항: 팔별 후보당 = 합계/1,277, kept+excluded 분할, 보존율·제거율 재계산, 포기+회피=제외군 합
  4) 3·4항: 판정 표본 0, GEN2 표본 0, LightGBM 건당값 존재, 성숙 참고값, 사전 고정 임계 산식
  5) 보고서 .md에 핵심 수치·섹션이 실제로 들어갔는지
출력: PASS/FAIL 개수와 실패 목록 (exit 1 if any fail)
"""
from __future__ import annotations

import json
import os
import sys

WS = "<WORKSPACE>"
J = os.path.join(WS, "research", "evaluation_summaries", "gpt_88th_track_b_20261126.json")
MD = os.path.join(WS, "research", "reports", "gpt_88th_track_b_20261126.md")

ok, bad = [], []


def chk(name, cond, detail=""):
    (ok if cond else bad).append(f"{name} {detail}")


def main():
    d = json.load(open(J))
    md = open(MD).read()

    # 1) 키
    for k in ("supplement_meta", "supplement_summary", "supplement_1_audit_1415",
              "supplement_2_filter_three_way", "supplement_3_sample_roles",
              "supplement_4_promotion_criteria", "item2_audit", "item3"):
        chk(f"key:{k}", k in d)

    s1, s2 = d["supplement_1_audit_1415"], d["supplement_2_filter_three_way"]
    s3, s4 = d["supplement_3_sample_roles"], d["supplement_4_promotion_criteria"]

    # 2) 1항
    w, pairs = s1["windows"], s1["commit_pairs"]
    chk("34건=34·11승", w["w34"]["n"] == 34 and w["w34"]["wins"] == 11)
    chk("22+12 건수", w["w22"]["n"] + w["w12"]["n"] == 34)
    chk("22+12 승수", w["w22"]["wins"] + w["w12"]["wins"] == 11)
    chk("22+12 합=34 합",
        abs(w["w22"]["sum_pnl_pct_3dp"] + w["w12"]["sum_pnl_pct_3dp"] - w["w34"]["sum_pnl_pct_3dp"]) < 1e-9)
    chk("커밋 22+12=34", pairs["22건_10:45:23→12:35:34"]["closed"] + pairs["12건_12:35:34→13:45:02"]["closed"] == 34)
    chk("커밋 승 8+3=11", pairs["22건_10:45:23→12:35:34"]["wins"] + pairs["12건_12:35:34→13:45:02"]["wins"] == 11)
    chk("커밋 합 정합", abs(pairs["22건_10:45:23→12:35:34"]["sum_pnl_pct"]
                          + pairs["12건_12:35:34→13:45:02"]["sum_pnl_pct"]
                          - pairs["34건_10:45:23→13:45:02"]["sum_pnl_pct"]) < 2e-3)
    chk("34건 개별 행", len(s1["per_trade_34"]) == 34)
    chk("34건 개별 합=원장 합",
        abs(sum(r["pnl_pct"] for r in s1["per_trade_34"]) - s1["reconciliation"]["ledger_34_sum_3dp"]) < 1e-9)
    chk("개별 승수 11", sum(1 for r in s1["per_trade_34"] if r["win"]) == 11)
    chk("공개 확인 32/34", s1["public_id_coverage"]["of_34_seen"] == 32 and len(s1["unidentified_two"]) == 2)
    chk("GPT−원장 차 ≤0.01", abs(-32.296 - s1["reconciliation"]["ledger_34_sum_3dp"]) < 0.01)

    # 3) 2항
    base = s2["base"]
    n = base["n"]
    chk("기준군 1,277·557승", n == 1277 and base["wins"] == 557)
    chk("승+패=n", base["wins"] + base["losses"] == n)
    for a in s2["three_way"]:
        if a["trades"]:
            chk(f"후보당 {a['arm'][:10]}", abs(a["sum_pnl_pct"] / n - a["per_candidate_pct"]) < 6e-5)
    for name, f in s2["filters"].items():
        k, e, uni = f["kept"], f["excluded"], f["universe_n"]
        chk(f"유지+제외=모집단 {name}", k["n"] + e["n"] == uni, (k["n"], e["n"], uni))
        chk(f"보존율 {name}", abs(f["retention"]["numerator"] / f["retention"]["denominator"] * 100
                                - f["retention"]["rate_pct"]) < 0.01)
        chk(f"제거율 {name}", abs(f["removal"]["numerator"] / f["removal"]["denominator"] * 100
                                - f["removal"]["rate_pct"]) < 0.01)
        chk(f"포기+회피=제외군 {name}", abs(f["forgone_net_profit_pct"] + f["avoided_net_loss_pct"]
                                      - f["net_filter_effect_pct"]) < 2e-3)
        if uni == n:
            chk(f"모집단 합 일치 {name}", abs(k["sum_pnl_pct"] + e["sum_pnl_pct"] - base["sum_pnl_pct"]) < 2e-3)
            chk(f"승 분할 {name}",
                f["kept_wins_excluded_wins"][0] + f["kept_wins_excluded_wins"][1] == base["wins"])
            chk(f"패 분할 {name}",
                f["kept_losses_excluded_losses"][0] + f["kept_losses_excluded_losses"][1] == base["losses"])

    fA = s2["filters"]["REGIME_GATE_R1"]
    chk("A 인과 < 룩어헤드", fA["kept"]["mean_pnl_pct"] < s2["filters"]["REGIME_GATE_R1_containing_bucket"]["kept"]["mean_pnl_pct"])

    # 4) 3·4항
    chk("판정 표본 0", s3["judgment"]["registered_now"] == 0)
    chk("GEN2 표본 0", s3["strategy_specific"]["groups"]["UP_GEN2"]["n"] == 0)
    chk("KR 표본 0", s3["strategy_specific"]["groups"]["KR_S16"]["n"] == 0
        and s3["strategy_specific"]["groups"]["KR_VCP"]["n"] == 0)
    for k, v in s3["strategy_specific"]["lightgbm"].items():
        chk(f"LightGBM {k}", v["mean_net_pct"] is not None)
    mt = s4["maturity"]["snapshot_reference_GEN3"]["buckets"]
    chk("성숙 참고 24h/72h", set(mt) == {"24h", "72h"} and mt["24h"]["n"] == 109 and mt["72h"]["n"] == 781)
    rb = s4["reference_baseline_asof"]
    chk("recall 기준선", abs(rb["recall_at_k"] - 0.0735) < 1e-9)
    chk("선행 하한 12.6", abs(0.8 * rb["lead_median_min"] - 12.56) < 0.01)
    chk("MAE +25% = 2.89", abs(rb["rise_error_mae_pct"] * 1.25 - 2.8861) < 0.01)
    chk("체결률 −5%p = 0.806", abs(rb["judged_fillable_rate"] - 0.05 - 0.8058) < 1e-6)
    chk("정밀도 0.8× = 0.0555", abs(rb["precision_gt5"] * 0.8 - 0.05552) < 1e-5)

    # 5) 보고서 반영
    need = ["# 보완 #18529", "## 10. 보완 1항", "## 11. 보완 2항", "## 12. 보완 3항", "## 13. 보완 4항",
            "−32.296", "−32.292", "−16.464", "−15.828", "01311", "01312", "32 / 34",
            "59.61", "37.64", "57.81", "49.58", "35.91", "67.92",
            "+0.0550", "+0.0481", "−0.0164", "−0.0387", "+0.1260", "−0.0268",
            "332 / 557", "357 / 720", "489 / 720", "0.0735", "12.6", "2.89", "0.806",
            "109건 −0.4564", "781건 +0.0282", "1,345건"]
    for t in need:
        chk(f"md:{t}", t in md)

    print(f"PASS {len(ok)} / FAIL {len(bad)}")
    for b in bad:
        print("  FAIL:", b)
    return 0 if not bad else 1


if __name__ == "__main__":
    sys.exit(main())
