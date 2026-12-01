#!/usr/bin/env python3
"""7차 미국 독립 연구 — 최종 조립: research/v7_us.json (stage A~F 결과 + 판정).

추가 DB 조회 없음. .v7us/stage_*.json 만 읽는다.
"""
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

OUT = Path(__file__).resolve().parent
RES = OUT.parent / "v7_us.json"

sb = json.load(open(OUT / "stage_b.json"))
sc = json.load(open(OUT / "stage_c.json"))
sd = json.load(open(OUT / "stage_d.json"))
se = json.load(open(OUT / "stage_e.json"))
sf = json.load(open(OUT / "stage_f.json"))

SIXTH = {  # 6차 eval6_results.json (미국) — 대조 기준
    "ACCEL": {"H1": dict(signals=285, tp=17, precision_pct=5.96, recall_pct=14.74, fp_per_kst_day=53.6),
              "H2": dict(signals=215, tp=31, precision_pct=14.42, recall_pct=29.59, fp_per_kst_day=46.0)},
    "GEN16": {"H1": dict(signals=125, tp=15, precision_pct=12.0, recall_pct=13.68, fp_per_kst_day=22.0),
              "H2": dict(signals=89, tp=11, precision_pct=12.36, recall_pct=10.2, fp_per_kst_day=19.5)},
    "S3": {"H1": dict(signals=15, tp=1, precision_pct=6.67, recall_pct=1.05, fp_per_kst_day=2.8),
           "H2": dict(signals=12, tp=1, precision_pct=8.33, recall_pct=1.02, fp_per_kst_day=2.8)},
    "VOL3X": {"H1": dict(signals=3956, tp=13, precision_pct=0.33, recall_pct=13.68, fp_per_kst_day=788.6),
              "H2": dict(signals=3331, tp=8, precision_pct=0.24, recall_pct=10.2, fp_per_kst_day=830.8)},
}

def t_of(d, key):
    return d.get(key)

out = {
    "schema": "v7_us/1",
    "market": "US",
    "generated_at_kst": datetime.now(timezone.utc).isoformat(),
    "labels": {
        "verified_live": "운영 수집·실행 기록에서 직접 확인",
        "replay": "us_1m.db 완전 봉 기준 재현 계산(미래정보 없음, 신호는 t봉 종가 확정)",
        "estimate": "실측에서 유도한 추정(가정 명시)",
        "unverified": "확인 불가(수신시각 미저장 등)",
    },
    "scope": {
        "db": "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db (mode=ro)",
        "db_bars": 3831740, "db_symbols": 1968,
        "data_span_et": "2026-11-09~2026-11-18",
        "session_definition_et": {"pre": "04:00-09:30", "reg": "09:30-16:00", "aft": "16:00-20:00"},
        "timezone_note": "미국 세션은 KST 자정을 가로지른다. 6차는 KST 날짜로 일자를 나눠 세션을 절반으로 절단했다(본 연구는 ET 세션일 사용).",
        "evaluation_windows_et": {
            "W1": ["2026-11-11", "2026-11-12", "2026-11-13"],
            "W2": ["2026-11-16", "2026-11-17"],
            "excluded": "ET 11-10(537종목 부분 백필), ET 11-18(진행 중·종목별 4시간 창 단위 거친 커버리지)",
        },
        "target": "신호 후 15~60분 내 +5% 급등(종목별 30분 쿨다운으로 중복 신호·중복 사건 제거), $1 미만 제외",
        "event_definitions": {
            "A_legacy_6th": "종가가 4~6시간 전 종가 대비 +5% 이상이 되는 첫 봉(30분 쿨다운). 6차 ACCEL 18.4/14.4% 수치의 정의.",
            "B_forward": "그 봉 종가 대비 이후 60분 내 +5% 도달이 시작되는 첫 봉(30분 쿨다운). '앞으로 5% 오르는가'에 직접 대응.",
        },
    },

    # ────────────────────────── #1 통계검정 오류 정정 ──────────────────────────
    "issue1_statistics": {
        "label": "replay",
        "6th_code_audit": {
            "permutation_count": 30,
            "p_min_possible": round(1 / 31, 4),
            "reported_by_6th": "p_emp = 0.00 (다중비교 보정 후 p<0.008 주장)",
            "verdict": "성립하지 않음. 30회 순열에서 0회 초과는 p=0.0323이 상한이며, 'p=0.00'은 p값이 아니다.",
            "shift_mechanism_as_coded": "신호마다 rng.integers(900, 259200)초를 독립적으로 더한다(같은 종목·같은 날 보존 없음).",
            "shift_validity_measured": {
                "share_landing_inside_0400_2000_ET": 0.666,
                "share_landing_inside_regular_session": 0.269,
                "share_landing_on_a_window_day": "0.48~0.64",
                "comment": "세션·시각을 보존하지 않고, 봉 존재 여부도 검사하지 않는다. 이탈한 신호는 사건과 만날 수 없어 귀무 적중률이 인위적으로 낮아진다(6차 lift 과대).",
            },
            "market_common_shock_preserved": False,
            "time_clustering_preserved": "부분적(같은 종목 안에서만 인접 신호 유지, 날짜 간 블록 이동은 없음)",
        },
        "corrected_designs": {
            "B_per_symbol_same_session_other_day": "종목 고정, 같은 시각(→세션 자동 보존), 같은 창 안의 다른 ET 거래일로 이동. 종목 내 사건 성향 보존.",
            "A_market_day_block": "같은 ET 세션일의 모든 신호를 같은 다른 날로 통째 이동 → 시장 공통 충격·횡단면 군집 보존.",
            "N_perms": sd["NPERM"],
            "exact_p": "p=(k+1)/(N+1), 최소 0.0002",
            "multiplicity": {
                "family": "검출기 4 × 창 3 × 사건정의 2 = 24",
                "method": "BH-FDR 및 Bonferroni",
                "bonferroni_threshold_005": round(0.05 / 24, 5),
                "results_all_p_0.0002_bonferroni": round(0.0002 * 24, 4),
            },
        },
        "corrected_results": sd["tests"],
        "bh_fdr": sd["multiplicity"]["bh_q"],
        "bonferroni": sd["multiplicity"]["bonferroni"],
        "conclusion": {
            "p_value": "교정 귀무설계에서도 ACCEL·GEN16·S3의 초과 적중은 5,000회 중 0회 → p=0.0002(해상도 한계), Bonferroni 24검정 후 0.0048로 유의.",
            "lift_correction": "6차 lift 9.2~26배 → 교정 lift 2.0~4.9배. 6차의 큰 lift는 세션을 깨는 shift 설계 때문이었다.",
            "caveat": "유의성은 '신호가 급등과 같은 시각·같은 종목에 겹친다'는 뜻이고, 인과적 예측력이나 수익성을 뜻하지 않는다.",
        },
    },

    # ────────────────────────── #2 ACCEL 포착률 원본 대조 ──────────────────────────
    "issue2_accel_reconciliation": {
        "label": "replay",
        "reproduction_of_6th": {
            "tool": "6차 eval6.py 미국 블록 재실행(KST 날짜 60/40, 정규장, 사건 A/d60)",
            "note": "동일 코드·동일 정의로 재실행했으나 DB가 6차 실행(11-18 23:05 KST) 이후 더 수집돼 H2 봉이 늘었고, 본 연구는 신호에도 $1 하한을 적용했다.",
            "6th": SIXTH,
            "reproduced_now": sb["reproduction_6th"],
            "diff_explained": [
                "H2 신호 265 vs 215: 6차 실행 이후 같은 KST 버킷(11-18)에 ET 11-18 오전 봉이 추가 수집됨.",
                "H1 신호 242 vs 285 (TP 17 동일): 본 연구의 $1 하한이 6차에서 오경보로 세던 동전주 신호 43건을 제거(정밀도 5.96→7.02%). 6차는 사건에만 $1을 적용해 분자·분모 기준이 어긋나 있었다.",
            ],
        },
        "tp_signals_vs_unique_events": {
            "A_legacy": {"ACCEL": {"tp_signals": 68, "unique_events": 57, "dup_signals": 11,
                                   "signals": 464, "events_population": 151},
                         "GEN16": {"tp_signals": 35, "unique_events": 30, "dup_signals": 5,
                                   "signals": 252, "events_population": 151},
                         "S3": {"tp_signals": 3, "unique_events": 3, "signals": 25, "events_population": 151}},
            "B_forward": {"ACCEL": {"tp_signals": 123, "unique_events": 121, "dup_signals": 2,
                                    "signals": 464, "events_population": 815},
                          "GEN16": {"tp_signals": 56, "unique_events": 53, "dup_signals": 3,
                                    "signals": 252, "events_population": 815},
                          "S3": {"tp_signals": 9, "unique_events": 9, "signals": 25, "events_population": 815}},
            "comparison_6th_claim": "6차는 미국 ACCEL 'H2 TP 31 / 사건 98'만 제시해 TP 신호 수와 고유 사건 수를 분리하지 않았다. 실제로는 TP 신호 68 = 고유 사건 57 + 중복 11(사건 A), 123 = 121 + 2(사건 B).",
            "first_received_at": "null — 분봉 수신시각이 DB에 없다(fetch_log는 종목별 최종 수집시각만). 모든 TP는 unverified(실시간 성공 아님).",
        },
        "records": {
            "note": "모든 TP 신호 원본 배열. 시장·종목·신호시각·수신시각(null/unverified)·사건시각·선행분·중복수 포함.",
            "counts": {k: len(v) for k, v in se["tp_records"].items()},
            "data": se["tp_records"],
        },
    },

    # ────────────────────────── #3·#4 미국 독립 분석·공정 비교 ──────────────────────────
    "issue3_4_us_analysis": {
        "label": "replay",
        "evaluations": sc["evaluations"],
        "event_population": sc["event_population"],
        "per_day": se["per_day"],
        "per_session_day_B": se["per_session_day_B"],
        "session_split_B": sd["session_tests"],
        "alarm_budget": sc["budget"],
        "market_direction_B": se["market_direction_B"],
        "liquidity_matched": sf["liquidity_matched"],
        "event_coverage": {"A": sf["eventA_coverage_W12"], "B": sf["eventB_coverage_W12"]},
        "already_moved_at_signal": {"A": sf["already_moved_ACCEL_A"], "B": sf["already_moved_ACCEL_B"]},
        "lead_profile_B_ACCEL": se["lead_profile_B_ACCEL"],
        "continuation": {"eventA": sc["eventA_continuation"], "eventB": se["eventB_continuation"]},
        "miss_reasons_A_W12_ACCEL": se["miss_reasons_A_W12_ACCEL"],
        "holdout_partial_1118": se["holdout_1118"],
        "premarket_finding": "프리마켓(04:00-09:30 ET) 5세션 동안 ACCEL·GEN16 신호가 0건이었다(60분 거래대금 $10만/$100만 하한 미달 또는 60봉 연속 미확보). 따라서 프리마켓 성과는 '측정 불가'이며 0%가 아니다.",
        "h1_h2_explanation": {
            "what_6th_said": "H1은 GEN16 우위(12.0 vs 5.96), H2는 ACCEL 우위(14.42 vs 12.36).",
            "reproduced_eventA": {"W1": {"ACCEL": 13.11, "GEN16": 13.25}, "W2": {"ACCEL": 16.36, "GEN16": 14.85}},
            "reproduced_eventB": {"W1": {"ACCEL": 27.46, "GEN16": 21.19}, "W2": {"ACCEL": 25.45, "GEN16": 23.76}},
            "cause_1_day_dispersion": "세션일별 ACCEL 정밀도(사건 B)가 10.5%(11-10)→42.7%(11-16)로 4배 진동한다. 일자 분산이 검출기 차이(1~6%p)를 압도한다.",
            "cause_2_ci_overlap": "ACCEL 26.5%[17.4, 34.8] vs GEN16 22.2%[12.6, 33.8] — 신뢰구간이 겹친다. W1/W2 우열翻转은 표본 220~250건에서 우연 범위.",
            "cause_3_event_definition": "사건 B(전방정의)로 바꾸면 두 창 모두 ACCEL 우위로 일관된다. '우열이 갈린다'는 결론은 KST 날짜 분할 + 사건 A 정의의 산물.",
            "cause_4_market_regime": "정규장 5세션 중 4세션이 하락(중앙 -0.27~-1.00%). ACCEL은 하락 세션 27.6%(366신호) vs 상승 세션 14.6%(41신호)로 하락장 개별주 스파이크에서 더 잘 맞는다. GEN16도 같은 방향(22.4% vs 15.0%). H1/H2의 시장 방향 차이는 없었다(둘 다 하락 위주).",
            "cause_5_unequal_periods": "6차 H2의 KST 날짜 버킷은 정규장 커버리지가 19.5시간뿐(H1 23.3시간). 같은 '4일'이 같은 길이가 아니었다.",
        },
        "fair_comparison_checklist": {
            "same_symbols": "동일 1,967종목 풀",
            "same_sessions": "동일 5개 ET 완전 세션(11-11~13, 16~17)",
            "same_evaluation_period": "동일 창·동일 사건 모집단",
            "dedupe": "종목별 30분 쿨다운 + 사건별 30분 쿨다운",
            "lead_window": "15~60분 동일",
            "alarm_budget": "ET 거래일당 시간순 상위 5/10/20건 동일 적용",
            "liquidity_match": "ACCEL 신호의 98.7%가 이미 60분 거래대금 $100만 이상 → GEN16($100만 하한)과 유동성 조건이 사실상 동일(정밀도 차이 없음: 14.66→14.85%).",
            "right_censoring": "신호 후 60분이 데이터 끝을 넘는 신호는 오경보에서 제외(6차는 포함해 정밀도를 약간 깎았다).",
        },
        "optimization_bias": {
            "accel_first_coded": "2026-11-18 23:05 KST, research/.bench6_20261118/eval6.py",
            "parameter_basis": "5분 +2% 및 직전 15분 대비 2배는 손으로 정한 라운드 값(그리드 탐색 없음). 다만 기존 규칙 실패를 본 뒤 같은 세션에서 채택했다.",
            "h1_h2_usage": "H1·H2 모두 6차 연구에서 이미 사용(ACCEL은 같은 실행에서 두 창 모두 평가). 어느 쪽도 독립 OOS가 아니다.",
            "only_new_window": "ET 11-18 10:00 이후는 6차 실행 이후 수집분으로 사후(post hoc) 홀드아웃. 표본 25신호·36%(사건 B)로 작고 세션이 진행 중.",
            "verdict": "ACCEL의 파라미터 최적화 편향은 작지만(자유도 2), '15~60분 선행'이라는 목표 자체가 이미 본 데이터로 정한 것이다. 진짜 OOS는 11-19 이후 축적분이다.",
        },
        "lead_time_and_data_availability": {
            "lead_median_min": {
                "ACCEL_A_W12": round(float(__import__("numpy").median([r["actual_lead_min"] for r in se["tp_records"]["ACCEL_A_W12"]])), 1),
                "ACCEL_B_W12": se["lead_profile_B_ACCEL"]["median_min"],
                "GEN16_A_W12": round(float(__import__("numpy").median([r["actual_lead_min"] for r in se["tp_records"]["GEN16_A_W12"]])), 1),
                "GEN16_B_W12": round(float(__import__("numpy").median([r["actual_lead_min"] for r in se["tp_records"]["GEN16_B_W12"]])), 1),
            },
            "data_available_at_signal": {
                "replay_pct": 100.0,
                "basis": "ACCEL·GEN16은 규칙 정의상 신호봉 직전 60분 연속 61봉을 요구하므로 통과한 신호는 100% 데이터 확보 상태",
                "realtime_verified_pct": 0.0,
                "realtime_verified_note": "분봉 수신시각 미저장 → 실시간 확보율은 검증 불가(unverified)",
                "realtime_estimated_within_15min_pct": round(15 / 73 * 100, 1),
                "realtime_estimate_basis": "수집 순환 73분 실측에서 유도(estimate). 신호봉이 다음 순환까지 대기하므로 15분 내 판정 가능한 비율은 약 1/5",
            },
        },
        "live_usability": {
            "label": "verified_live(수집 기록) + estimate(지연 유도)",
            "rotation_measured": "2026-11-19 04:01:40~05:14:53 KST, 16회 배치로 1,513종목 갱신 → 전 종목 1회 순환 약 73분",
            "bar_age_at_fetch": "액체 종목 중앙 1.3분(p90 2.8분) — 야후 1분봉 자체는 신선",
            "decision_latency": "어떤 신호봉이든 그 종목의 다음 순환까지 기다려야 판정 가능 → 대기 중앙 약 36분(균등 가정, estimate), 최대 73분",
            "implication": "15분 선행 신호는 현재 미국 수집 구조에서는 실시간 사용 불가. 알림으로 쓰려면 순환을 15분 이내로 줄이거나(요청/분 100건) 우선순위 종목만 촘촘히 봐야 한다.",
            "6th_claim_correction": "6차 '미국 ACCEL 오경보 46건/일'은 KST 날짜 버킷(정규장 19.5시간) 기준 과소값. ET 세션일 기준으로는 정규장 81건/일, 전 세션 93건/일이다.",
        },
        "data_quality": {
            "off_grid_bars": 18110, "off_grid_pct": 0.47, "symbols_affected": 1860, "symbols_gt50": 33,
            "impact": "1분 격자를 벗어난 봉이 끼면 60봉 연속 조건이 깨져 그 구간 신호·사건이 계산되지 않는다(과소 추정, 검출기 편향은 없음). 기존 감사에서 남은 '분 단위 중복 정제' 과제와 동일 건.",
            "coverage": "ET 완전 세션 5개에서 종목별 유효 봉 중앙 361~380개(정규장 390분 중 체결 없는 분 미생성 포함).",
        },
        "conclusion": {
            "best_pattern": "5분 +2% 가격 가속(ACCEL)은 미국에서도 통계적으로 유의하다(p=0.0002, 교정 lift 3.1~4.1). 다만 이는 '이미 움직이기 시작한 종목의 지속' 신호에 가깝다.",
            "improvement_vs_existing": "ACCEL 26.5%(사건 B) vs GEN16 22.2% — 4.3%p 우위, 신뢰구간 겹침. 사건 A 기준 14.7% vs 13.9%로 사실상 동률.",
            "failure_causes": "재현율 손실의 58%가 $10만 거래대금 하한(유동성), 18%가 60분 연속 데이터 결측, 19%가 규칙 자체(5분 +2% 미발생 또는 2배 가속 실패).",
            "counter_example": "사건 A 적중의 26.5%는 신호 시점에 이미 6시간 전 대비 +4% 이상 올라 있던 종목 — '선행'이 아니라 '지속 확인'. 사건 B 적중도 18.7%가 같은 상태.",
            "bottleneck": "수집 순환 73분 > 목표 선행 15분. 이 병목을 풀지 않으면 미국은 리서치-only.",
            "next_hypothesis_1": "'이미 1시간 +1% 이상 오른 종목 제외' 필터를 ACCEL에 붙이면 정밀도가 오르는가(신선한 출발만 남기는 가설). 동일 5세션에서 즉시 검증 가능.",
        },
        "rules_verdict": {
            "keep": ["ACCEL을 후보 생성기(1차 트리거)로 유지 — 단 알림이 아니라 스캔 후보", "US_S3 — 표본 25건·정밀도 36%(사건 B)로 표본 부족하나 폐기 근거 없음, 전진검증 유지"],
            "drop_or_park": ["VOL3X(거래량 3배) — 정밀도 0.72%, 오경보 1,600건/일, 판정 근거로 부적합", "US_GEN16 단독 알림 — ACCEL 대비 정밀도·커버리지 모두 열위(GEN16만 잡은 사건 5/151, 12/815)"],
            "verify_next": ["ACCEL + '신선 출발' 필터(직전 60분 상승률 < +1%)", "ACCEL + 유동성 $1M 이상 + 프리마켓 제외(이미 대부분 충족, 확인용)", "수집 순환 15분 이내 축소 가능성(종목 우선순위·요청 예산) — 실현 전까지 미국 15분 선행은 리서치-only"],
        },
    },

    # ────────────────────────── #6 장기 누적 스키마 ──────────────────────────
    "issue6_long_term_schema": {
        "label": "estimate(설계안)",
        "principle": "시장별 독립 스키마. 미국은 세션(pre/reg/aft)이 1급 키이고, KST 날짜가 아니라 ET 세션일을 쓴다.",
        "storage": "JSONL(일별 append) + SQLite 인덱스. 종목당 1행이 아니라 '종목 × 세션일' 1행 + 사건/신호 자식행.",
        "tables": {
            "symbol_master": {"symbol": "str", "first_seen_et": "date", "last_seen_et": "date",
                              "data_sources": "[{source, first_ts, last_ts, bars, gaps}]",
                              "reliability": {"bars_median": "int", "off_grid_bars": "int", "session_coverage": "{pre,reg,aft} 0~1"}},
            "symbol_session_daily": {"symbol": "str", "et_day": "date", "session": "pre|reg|aft",
                                     "bars": "int", "first_ts": "ts", "last_ts": "ts",
                                     "ret_pct": "float", "range_pct": "float", "turnover_usd": "float",
                                     "market_regime": {"median_ret_pct": "float", "pct_up": "float", "vix_proxy": "float"},
                                     "data_quality": {"off_grid": "int", "max_gap_min": "int"}},
            "surge_events": {"event_id": "str", "symbol": "str", "session": "str", "et_day": "date",
                             "onset_ts": "ts", "definition": "A|B", "rise_pct": "float", "duration_min": "int",
                             "chained_within_60m": "bool", "market_median_ret_pct": "float",
                             "news_earnings_tag": "null|unknown|known(외부 데이터 없음)"},
            "pre_event_features": {"event_id": "str", "window_min": "5|15|30|60",
                                   "ret_pct": "float", "turnover_ratio_vs_60m": "float", "atr_pct": "float",
                                   "spread_proxy": "float", "volume_accel": "float"},
            "signals": {"signal_id": "str", "rule": "str", "rule_version": "int", "symbol": "str",
                        "session": "str", "et_day": "date", "signal_ts": "ts", "confirmed_at": "ts",
                        "first_received_at": "ts|null", "decision_available_at": "ts|null",
                        "data_available": {"bars_60m": "int", "continuity_ok": "bool"},
                        "linked_event_id": "str|null", "lead_min": "float|null",
                        "outcome": "tp|fp|censored", "label": "verified_live|replay|unverified"},
            "pattern_ledger": {"pattern_id": "str", "rule": "str", "first_found_et": "date",
                               "first_found_basis": "in_sample|oos", "params": "{}",
                               "verification": [{"window": "str", "n": "int", "precision": "float", "recall": "float",
                                                 "p_exact": "float", "null_design": "str"}],
                               "status": "candidate|live_forward|retired", "counterexamples": "[event_id]"},
        },
        "anti_bias_rules": [
            "모든 패턴에 first_found_basis(in_sample|oos)를 기록하고, OOS 주장은 최초 발견 이후 구간만으로 계산한다.",
            "같은 사건을 여러 번 세지 않는다: event_id 로 연결, 중복 신호는 dup_signals_on_same_event 로만 기록.",
            "패턴별로 어떤 데이터로 파라미터를 정했는지(params_source_window)를 남긴다.",
        ],
        "us_specific": "세션 키 필수(pre/reg/aft), ET 날짜 필수, 프리마켓은 신호 0건이었으므로 유동성 하한과 함께 기록. 실시간 수신시각이 없으면 verified_live 금지.",
    },

    "report_summary_10_lines": [
        "① 6차 p=0.00은 30회 순열의 표기 오류(p 최소 0.0323) — 5,000회로 확대하면 p=0.0002(해상도 한계), Bonferroni 24검정 후 0.0048로 여전히 유의.",
        "② 그러나 6차 lift 9.2~26배는 과대 — 6차 shift가 세션·시각을 보존하지 않아(정규장 안에 남는 비율 26.9%) 귀무 적중률을 인위적으로 낮췄다. 교정 lift는 2.0~4.9배.",
        "③ 미국 ACCEL(사건 A 정의): 464신호·TP 68·고유사건 57·정밀도 14.66%[6.45,22.79]·재현율 39.7%·오경보 79건/일.",
        "④ 사건을 '앞으로 60분 내 +5% 시작'으로 바꾸면 ACCEL 26.5%[17.4,34.8]·GEN16 22.2%·S3 36.0%(25신호) — ACCEL이 두 창 모두 우위.",
        "⑤ 'H1 GEN16 / H2 ACCEL' 우열은 재현되지 않는다: W1 13.11 vs 13.25(차 0.14%p, CI 겹침), 세션일별 정밀도는 10.5~42.7%로 진동.",
        "⑥ 6차 '46건/일'은 과소: KST 날짜 버킷이 정규장을 절단(H2 커버리지 19.5시간) → 실제 정규장 81건/일, 전 세션 93건/일.",
        "⑦ 미포착 원인: $10만 거래대금 하한 58%, 60분 연속 데이터 결측 18%, 규칙 자체 19%. 프리마켓은 신호 0건(측정 불가).",
        "⑧ 적중의 26.5%(사건 A)·18.7%(사건 B)는 신호 시점에 이미 +4% 이상 오른 '지속 확인' — 선행이 아니다.",
        "⑨ 실시간성: 미국 수집 순환 73분(실측) > 목표 선행 15분 → 15분 선행은 리서치-only. 이 병목이 1순위.",
        "⑩ 판정: ACCEL 후보 생성기 유지, VOL3X·GEN16 단독 알림 폐기, 다음 검증은 '신선 출발 필터(직전 60분 +1% 미만)'.",
    ],
}

RES.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
# 유효성 검증
chk = json.loads(RES.read_text(encoding="utf-8"))
print("OK", RES, "%.1fKB" % (RES.stat().st_size / 1024), "top_keys", len(chk))
print("records:", {k: len(v) for k, v in chk["issue2_accel_reconciliation"]["records"]["data"].items()})
