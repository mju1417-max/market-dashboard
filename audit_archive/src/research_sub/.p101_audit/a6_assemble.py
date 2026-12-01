#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""⑥ 산출물 조립 — 인과(수정) 계산을 정본으로, 원(버그) 표본 진단은 참고용으로."""
from __future__ import annotations

import json
import os

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = "<WORKSPACE>/research/evaluation_summaries/gpt_99th_p101_audit_and_gen3_20261128.json"

P = {}
for i, name in ((1, "dates"), (2, "up20_corrected"), (3, "portfolio"), (4, "gen3_filter"), (5, "krus_horizon")):
    P[name] = json.load(open(os.path.join(HERE, f"out_part{i}.json")))
C = {
    "stats": json.load(open(os.path.join(HERE, "out_causal_stats.json"))),
    "portfolio": json.load(open(os.path.join(HERE, "out_causal_portfolio.json"))),
    "krus": json.load(open(os.path.join(HERE, "out_causal_krus.json"))),
}
INV = json.load(open(os.path.join(HERE, "out_invariance.json")))
RET = json.load(open(os.path.join(HERE, "out_retraction.json")))

J = {
    "title": "P101 정밀 검증(긴급 정정 반영) — look-ahead 제거 인과 재계산 · 백데이터 정정 · 자본곡선 · 실제 GEN3 · KR/US 기간정의",
    "generated_kst": "2026-11-28T15:05+09:00",
    "mode": "read_only(mode=ro) — 운영 파일·원장·예약·DB 쓰기 0건, AI 추가 호출 0회",
    "validity": {
        "primary": "causal (roll_max_end look-ahead 수정판). 모든 결론은 이 값으로 판정.",
        "invalid": "orig_buggy — 원 P101 npz·보고서 수치. 참고/대조용이며 유효하지 않음.",
    },
    "look_ahead_bug": {
        "location": "research/.p101/p101_core2.py: roll_max_end() / roll_min_end()",
        "mechanism": "y[i] = max(현재 블록 i..끝, 이전 블록 전체 최대) → 창(i-w+1..i) 밖, 즉 최대 1,439분 뒤 고가를 참조",
        "example": {"x": list(range(10)), "w": 4, "buggy": [1, 1, 5, 5, 5, 5, 9, 9, 9, 9], "correct": list(range(10))},
        "fixed_impl": "research/.p101_audit/a7_causal_extract.py roll_max_trailing() — 무작위 5케이스 전수 일치 검증",
        "affected_features": ["dist_hi1440", "rng15", "rng_ratio", "hi60/lo60", "hi720/lo720"],
        "unaffected_features": ["pos_day", "r60", "r240", "vol60", "tv_accel", "tv_z", "up_ratio60", "ma_gap240"],
        "contamination_diag": C["stats"]["contamination_diag"],
        "note": "shadow 검증이 보고한 '58.2%가 신호 이후 고점 참조'와 본 검증의 교차 지표(원 표본 중 인과 기준 −10% 미달)는 측정 정의가 달라 수치가 다르다(UP90 48.0%).",
    },
    "summary": {
        "1_p101_rule_dead": "인과 기준 UP90 OOS 24h +0.02%(CI −1.48~1.30) / 트레일 +0.13%, 라이브 19일 −0.88/−0.59, 전체 −1.00/−1.00 → 기대값 0. 원 보고 +3.14/+3.22는 look-ahead 산물로 무효.",
        "2_false_signals": "원 표본 중 인과 기준 −10% 미달: UP90 48.0%, UP 39.7%, KR 29.2%, US 25.4%.",
        "3_portfolio": "인과 UP90 24h 무제한(84슬롯) +8.7%(MDD −4.1%) / 10슬롯 −44.1%(−50.0%) / 5슬롯 −30.4%. 기대값 0 규칙에 슬롯 집중은 손실 증폭. UP 19일은 전 구간 음수(−4.8~−25.6%).",
        "4_dates": "백데이터 정정(버그와 별개): UP 20일 '2,269건·113/일·88일'은 deep_UP* 글롭 오염(686건·36.1/일·19일), KR 'IS 9/OOS 5'는 오기(실제 6/8=909/1,485건), 경계 누수 UP90 1.0%·UP 7.9%·KR 38.9%·US 11.2%.",
        "5_gen3_real": "이건은 처음부터 인과(DB 직접). 실제 GEN3 원장 756건: 원장 120분 −0.12→−0.15(−10% 게이트), 테일 66→52건·큰수익 15→14건. 24h 반사실 −0.43→+0.30(−10%)/+2.81(−15%)/+3.22(−20%). R2 차단군 −0.28 vs 통과 −0.03.",
        "6_usds1713": "+49.85%는 TP 지정가 가정. 신호 5,540→진입 5,640(+1.8%), 실제 수신 지연 171초(판단 270초). R2 차단(btc +0.303%)했고 깊은할인(−12.76%)은 통과. 지정가 없으면 +38.8%, 120분 만기면 +20.4%.",
        "7_kr_us": "원 구현 시계 24h는 휴장에서 직전 봉 청산(KR 25.3%·US 55.4%가 24h 미만). 인과: 시계 24h KR −0.05 / US −0.00(다음개장 정의), 장중 거래분 1440은 완결표본 KR −2.78 / US −4.95 → 거래분 누적 기각.",
        "8_trace": "roll_max_end 의존 4건 전수 추적: p101 보고서 = 철회, 90d 조건부 청산 = E1 계열 부분 철회(E2 유효), R2/USDS/호가 = 코드 일치 0건으로 유효(무관), P101 shadow = 자체 인과 deque로 유효(전진). 수치 삭제 없이 배너·JSON 키만 부착.",
        "9_invariance": "미래 봉 절단·값변경에 대해 수정 롤링맥스의 특징·신호가 비트 단위 불변(시장별 14~15종목 전 항목 PASS). 원 roll_max_end 대조군은 0/30(UP90·KR·US)로 FAIL → 시험이 버그를 검출.",
        "10_retraction_summary": "정정 전후: UP90 1,583→1,636(공통 316·제외 1,267[가짜 760]·신규 1,320), OOS 24h +3.14→+0.02. 제외군 24h +5.34% vs 공통 316건 +0.72% — 이익의 전부가 미래 고점을 본 신호에서 나왔다.",
    },
    "corrections_to_p101_report": [
        {"where": "§결론 3·표 전체", "before": "UP90 OOS 24h +3.14 / 트레일 +3.22, 라이브 20일 +2.84/+3.34",
         "after": "인과 UP90 OOS +0.02/+0.13, UP 19일 −0.88/−0.59 (전체 −1.00/−1.00)", "cause": "roll_max_end look-ahead"},
        {"where": "§6 기존 신호 대비", "before": "GEN3유사 −0.49 → 깊은할인 게이트 +2.35",
         "after": "무효(버그 피처). 실제 GEN3 원장 인과 기준 −0.43 → +0.30(−10%) / +2.81(−15%)", "cause": "동일 버그 + 표본 차이"},
        {"where": "§결론 표 · 업비트 라이브(20일) 행", "before": "2,269건(113/일), 88일",
         "after": "686건(36.1/일), 19일(11-09~11-27)", "cause": "deep_UP* 글롭 오염"},
        {"where": "§8 한계 3 · 한국 표본", "before": "14일(IS 9일, OOS 5일)", "after": "IS 6거래일(909건)/OOS 8거래일(1,485건)", "cause": "split_day 달력일 계산 + 문구 반올림"},
        {"where": "§8 한계 1 · 미국", "before": "미국 미재현(24h OOS −0.42)", "after": "인과 기준 OOS −1.66(원 정의) / 다음개장 정의 +1.56 — 기각 유지, 정의 명기 필요", "cause": "청산 규약(휴장 시 직전 봉)"},
    ],
    "causal_primary": {
        "stats": C["stats"],
        "portfolio": C["portfolio"],
        "kr_us_horizon": C["krus"],
    },
    "gen3_real_filter_causal": P["gen3_filter"],
    "contamination_trace": RET["trace"],
    "causal_invariance_test": INV,
    "retraction_summary": RET["retraction_summary"],
    "orig_buggy_reference_only": {
        "note": "아래는 원 P101 npz(버그 피처)에서 나온 값이다. 표본 선택 자체가 오염되어 있어 유효하지 않다. 참고·대조용.",
        "dates_boundary_overlap": P["dates"],
        "up20_corrected_loader_only": P["up20_corrected"],
        "portfolio_buggy": P["portfolio"],
        "kr_us_horizon_buggy": P["krus_horizon"],
    },
    "verdicts": {
        "p101_deep_discount_rule": "기각/보류 — 인과 OOS +0.02(CI 0 포함), 라이브 음수. 원 +3.14는 look-ahead 산물.",
        "portfolio_slot_cap": "기대값 0 규칙에서는 슬롯 제한이 손실을 증폭(UP90 10슬롯 −44%). 무제한 +8.7%는 84동시보유 필요로 실전 불가.",
        "gen3_deep_gate": "유지하되 성격 규정: −10%는 큰손실 −40%·큰수익 −7% 테일 축소 장치. 수익은 −15%에서만(+2.81).",
        "r2_gate": "방향 재현(차단군 −0.28 vs 통과 −0.03). 단 상위 10건 중 4건·최대 수익 01713을 차단 → 결합규칙 A/B 필요.",
        "kr_24h": "장중 거래분 1440 기각(완결 −2.78). 시계 24h 정의는 '다음 개장 첫 봉'으로 고정해야 하나 규칙 자체 기대값 0.",
        "us_24h": "기각 유지(인과 OOS −1.66 원정의 / +1.56 다음개장). 정규장만·13거래일.",
        "data_fixes": "roll_max_end 인과 수정 · 시장별 명시 파일 로드 · split_day 거래일 기준 · fixed 청산 정의 명기",
    },
    "repro": {
        "dir": "research/.p101_audit/",
        "scripts": ["audit_common.py", "a1_dates.py", "a2_up_correct.py", "a3_portfolio.py", "a4_gen3.py",
                    "a5_krus_horizon.py", "a6_assemble.py", "a7_causal_extract.py", "a8_causal_stats.py",
                    "a9_portfolio_causal.py", "a10_krus_causal.py"],
        "causal_npz": "research/.p101_audit/causal/deepc_{UP90,UP,KR,US}.npz",
    },
}

os.makedirs(os.path.dirname(OUT), exist_ok=True)
json.dump(J, open(OUT, "w"), ensure_ascii=False, indent=1)
print("wrote", OUT, os.path.getsize(OUT))
