#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""89차 P1 — 최종 산출물 병합: research/evaluation_summaries/gpt_89th_p1_strategy_oos_20261126.json"""
from __future__ import annotations

import json
import os
from datetime import datetime, timezone, timedelta

OUT = "<WORKSPACE>/research/.p89_p1"
DST = "<WORKSPACE>/research/evaluation_summaries/gpt_89th_p1_strategy_oos_20261126.json"
KST = timezone(timedelta(hours=9))


def L(n):
    return json.load(open(os.path.join(OUT, n)))


snap, ana, early, pool, cand = L("snapshot.json"), L("analysis.json"), L("early_candidate.json"), L("early_pool.json"), L("candidate.json")

doc = {
    "meta": {
        "title": "89차 P1 — 1,385건(기준 1,397건) 성공·실패 해부 · 기준군 vs 독립 Shadow 대조 · 6대 지표 · OOS 통계",
        "generated_at": datetime.now(KST).isoformat(timespec="seconds"),
        "directive": "research/directives/gpt_89th_audit_directive_20261126.md P1 4건 + #18740 2항 후반",
        "mode": "읽기 전용(원장·운영 파일·동결 전략·발송 잠금 무변경)",
        "cost_model_pct": 0.1999,
        "scope": "기존 실패 가설 272개 전수 재실행 생략(#18740 2항). 새 실험은 1분봉·원장에서 최소 5팔+1후보만.",
        "sample_basis": "GEN3 1,318 + ZVOL 79 = 1,397 (exit_ts_epoch ≤ 2026-11-26 18:20 KST)",
        "gpt_1385_reconciliation": {
            "gpt": 1385,
            "decomposition": "GEN3 1,306 + ZVOL 79",
            "our_basis": 1397,
            "delta": 12,
            "why": "GEN3 1,306 은 exit_ts 기준 약 17:20 스냅숏과 일치(17:20=1,306~1,309). 공개 5분 스냅숏·장부 반영 지연분 12건이 차이.",
            "sensitivity": ana["baseline_groups"]["GEN3"]["subsets"]["1385_sensitivity_GEN3_first1306"],
            "sensitivity_note": "1,306건으로 잘라도 건당 -0.0578%(전체 -0.0552%)·PF 0.929 로 결론 불변",
        },
    },
    "basis": snap,
    "anatomy": {
        "baseline_groups": ana["baseline_groups"],
        "group_diff": ana["anatomy_groups"],
        "quintiles": ana["anatomy_quintiles"],
        "hour": ana["anatomy_hour"],
        "pre_signal": ana["pre_signal_features"],
        "pre_signal_quintiles": ana["pre_signal_quintiles"],
    },
    "entry_delay": ana["entry_delay"],
    "loss_avoidance": ana["loss_avoidance"],
    "regime": ana["regime"],
    "baselines": ana["strategy_baselines"],
    "shadow_compare": ana["shadow_compare"],
    "six_metrics": ana["six_metrics"],
    "maturity": ana["maturity"],
    "early_selection": {
        "surge_study": {k: early[k] for k in ("meta", "event_counts", "picked_surge_profile", "capture", "reconstruction_check")},
        "candidate_pool_strict": early["candidate_pool"],
        "variants_strict_rule": early["variants"],
        "widened_pool_test": pool,
        "final_candidate": cand,
    },
    "verdict": ana["verdict"],
    "limits": [
        "인샘플 원인 분석(9일·1국면: 알트 약세) — 판정 근거 아님",
        "후보 3조건은 같은 표본에서 고른 다중비교 산물일 수 있음",
        "원장에는 미선택 후보 스트림이 없어 슬롯 대체(refill)·Recall@K 재계산 불가(88차 0.0735 유지)",
        "예상 상승률(예측값) 필드가 없어 오차는 '학습 MFE 중앙값' 대체 측정",
        "24h/72h 보유 측정은 1분봉 결측(60분 허용)과 스파스 수집 영향",
        "KR·US 전략은 이번 회차 재계산하지 않음(원장 불변, 88차 값 유지)",
    ],
    "artifacts": [
        "research/.p89_p1/p89_build.py", "research/.p89_p1/p89_analysis.py", "research/.p89_p1/p89_early_candidate.py",
        "research/.p89_p1/p89_early_pool.py", "research/.p89_p1/p89_candidate_final.py",
        "research/.p89_p1/trades.pkl", "research/.p89_p1/candidates.pkl", "research/.p89_p1/pool_loose.pkl",
        "research/.p89_p1/events.pkl", "research/.p89_p1/snapshot.json", "research/.p89_p1/analysis.json",
        "research/.p89_p1/early_candidate.json", "research/.p89_p1/early_pool.json", "research/.p89_p1/candidate.json",
    ],
}
json.dump(doc, open(DST, "w"), ensure_ascii=False, indent=1, default=str)
print("wrote", DST, os.path.getsize(DST), "bytes")
