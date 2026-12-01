#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/build_39th_summary.py — 39차 실행 결과를 GPT 전달용 단일 JSON으로 묶는다(무과금)."""
from __future__ import annotations

import datetime as dt
import json
import sys
from pathlib import Path

RES = Path("<WORKSPACE>/research")
sys.path.insert(0, str(RES))
import panel39_common as pc  # noqa: E402

KST = dt.timezone(dt.timedelta(hours=9))
S = RES / "evaluation_summaries"
OUT = S / "gpt_39th_research_execution_20261121.json"


def j(name):
    return json.loads((S / name).read_text(encoding="utf-8"))


def main() -> int:
    ev, lf, e2e, gp = (j("event_dataset_39th_20261121.json"), j("n1_n9_lift_study_20261121.json"),
                       j("failure_to_nextgen_e2e_20261121.json"), j("level3_expr_gp_20261121.json"))
    panels = {}
    for mk in ("UP", "KR", "US"):
        P = pc.load_or_build(mk)
        panels[mk] = dict(rows=int(len(P["ts"])), symbols=len(P["sym_names"]),
                          splits={str(k): int((P["split"] == k).sum()) for k in (0, 1, 2, 3)},
                          cases={str(k): int(((P["split"] == k) & (P["lab"] == 1)).sum()) for k in (1, 2, 3)},
                          censored=int(P["censored"].sum()),
                          excluded_days=list(P.get("excluded_days") or []),
                          frame=P["frame"])
    doc = dict(
        generated_at=dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
        version="gpt_39th_research_execution/1.0.0",
        scope="GPT 39차 요구 2·3·4·5·7번 + 공동연구 1차 트랙B(H1~H3·Pickle 가설·반론)",
        data_frame=dict(cutoff_kst="2026-11-20T22:31 KST(31차 predev와 동일 고정)",
                        universe="pre-DEV 동결 150종목 × 3시장",
                        split="DEV/VAL/OOS 시간순. UP 11-11~16/17~18/19~20, KR 11-10~16/17~18/20, US 11-11~13/16~17/18~19",
                        quality_rule="유니버스 일별 봉 수가 중앙값의 65% 미만인 날은 부분 수집일로 평가 제외",
                        panels=panels),
        definition=dict(
            event="38차와 동일: 종가 대비 전방 60분 고가 +5% (1분 연속), 60분 내 후보 병합=1사건",
            case="임박 개시: 직전 15봉 최저 종가 대비 +2% 첫 돌파(개시)까지 1~15분 남은 판단행",
            control="그 외 판단행(개시 후 30분 이내 제외)",
            correction="38차식 '전방 60분 최초 분'은 실제 상승보다 구조적으로 약 60분 앞서므로 "
                       "선행특징 비교에는 임박(15분) 라벨을 사용. 구 정의 수치는 lab60으로 보존",
            net="TP +5%/SL -3%/지평 종가청산, 진입 다음봉 종가(지연 0/5분), 왕복비용 차감, 일10건·종목30분 FIFO"),
        event_dataset=dict(
            reproduced_events={mk: ev["markets"][mk]["scan"]["event_count"] for mk in ("UP", "KR", "US")},
            reasons={mk: ev["markets"][mk]["scan"]["reasons"] for mk in ("UP", "KR", "US")},
            with_60bar={mk: ev["markets"][mk]["panel_chain"]["s1_60bar"] for mk in ("UP", "KR", "US")},
            independence=ev["markets"],
            chain={mk: {k: ev["markets"][mk]["panel_chain"][k] for k in
                        ("s0", "s1_60bar", "s2_in_universe_all", "s3_covered_all",
                         "s4_panel_independent_clusters", "first_panel_row_offset_min")}
                   for mk in ("UP", "KR", "US")},
            continuity={mk: {k: ev["markets"][mk]["scan"][k] for k in
                             ("step_continuity", "grid_rows", "grid_rows_strict60", "grid_strict_share",
                              "session_minutes", "session_bars_per_minute_median",
                              "session_minutes_below_20pct")} for mk in ("UP", "KR", "US")},
            cost_kr=ev["cost_kr"], mfe_vs_net=ev["mfe_vs_net"], dev_reeval=ev["dev_reeval"],
            oos_cells=ev["oos_cells"], selection_bias=ev["selection_bias"]),
        lift_study=dict(
            base_rates={mk: lf["markets"][mk]["base_rates"] for mk in ("UP", "KR", "US")},
            cases={mk: lf["markets"][mk]["cases"] for mk in ("UP", "KR", "US")},
            hypotheses={mk: lf["markets"][mk]["hypotheses"] for mk in ("UP", "KR", "US")},
            features={mk: lf["markets"][mk]["features"] for mk in ("UP", "KR", "US")},
            baselines={mk: lf["markets"][mk]["baseline"] for mk in ("UP", "KR", "US")},
            examples={mk: lf["markets"][mk].get("examples") for mk in ("UP", "KR", "US")}),
        failure_e2e=dict(classifier=e2e["A_classifier"], F03=e2e["B_F03"], F06=e2e["B_F06"],
                         ledger=e2e["ledger"]),
        level3_gp=dict(grammar=gp["grammar"], protocol=gp["protocol"],
                       markets={mk: {k: gp["markets"][mk][k] for k in
                                     ("rows", "cases", "generated_unique", "candidates_after_dev",
                                      "novelty_rejected", "novel_submitted_val", "generations",
                                      "results", "baselines", "verdict")} for mk in ("UP", "KR", "US")}),
        verdict=dict(
            event_dataset="2,741건 재현. 60봉 이력 601건(21.9%). 패널 독립 클러스터 249건. "
                          "KR은 278건 중 254건이 패널 유니버스(60종목) 밖.",
            predictive="H1·H2·H3는 임박창에서 lift≤1.2(지지 없음). N1~N9 중 N2·n1_atr_ratio·h3_clv_sum5가 "
                       "시장별로 lift 1.4~4.8을 보였으나 비용후 순손익은 모두 음수.",
            pickle_hypothesis="P1(얇은 호가 스퀴즈) UP lift 2.19/2.35/1.74(dev/val/oos, p=5.3e-5/0.006/0.005), "
                              "KR 2.10/1.42/10.8 — 예측력은 재현되나 순손익은 -0.4~-1.4%.",
            failure_e2e="F03(비용 초과): 지평 60→120/240 확대 가설은 DEV에서 악화(H60 -0.70% → H120 -1.80%)로 기각. "
                        "F06(ZVOL+N2): N2 조건이 정밀도를 오히려 0으로 만들어 기각.",
            level3="UP 88·KR 87·US 85개 고유 수식. 중복 31·29·27개 제거. UP 후보 ((ret60-n6_trend_pos)*ret60) "
                   "VAL lift 3.64(p=4.4e-5)·OOS 3.22(p=1.2e-9)이나 DEV/VAL 순손익 -0.7%로 비용 미달, OOS만 +0.81%.",
            overall="추가 예측력은 일부 확인(주로 변동성·가격반응 계열). 그러나 어떤 후보도 비용 차감 후 "
                    "전 구간 양수가 아니므로 다음 세대 반영 0건. 38차·31차의 'OOS 양성 셀은 다검정 잔여물' 결론과 일치."),
        files=dict(report="research/reports/gpt_39th_research_execution_20261121.md",
                   this_json="research/evaluation_summaries/gpt_39th_research_execution_20261121.json",
                   code=["research/panel39_common.py", "research/event_dataset_39th.py",
                         "research/n1_n9_lift_study.py", "research/failure_to_nextgen_e2e.py",
                         "research/level3_expr_gp.py", "research/verify_39th.py"],
                   raw=["research/evaluation_summaries/event_dataset_39th_20261121.json",
                        "research/evaluation_summaries/n1_n9_lift_study_20261121.json",
                        "research/evaluation_summaries/failure_to_nextgen_e2e_20261121.json",
                        "research/evaluation_summaries/level3_expr_gp_20261121.json"]),
        tests=dict(script="research/verify_39th.py", result="ALL PASS (20개 체크)",
                   includes=["사건 2,741 재현", "60봉 601", "클러스터 249", "KR 비용 분해",
                             "특징 미래정보 없음(절단 재계산)", "라벨 lead 1~15분",
                             "H1~H3·P1 계산", "F01~F12 분류기", "GP 문법·예산 조건"]),
        reused_references=dict(
            audit38="research/reports/gpt_38th_baseline_audit_20261121.md "
                    "(2,741/249, F01~F12 표, Level1~3 판정, OOS 셀 10%, 동일 DEV 89%)",
            verify31="research/reports/gpt_31st_verification_report_20261121.md "
                     "(KR 0.41%=0.03+0.20+0.18, MFE vs 비용, P0~P1 검증)"))
    OUT.write_text(json.dumps(doc, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    print("saved", OUT, len(json.dumps(doc)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
