#!/usr/bin/env python3
"""최종 백데이터 조립 — research/evaluation_summaries/gpt_99th_r2_usds_and_micro_20261128.json"""
import json
from datetime import datetime as _dt, timezone, timedelta

BASE = "<WORKSPACE>"
KST = timezone(timedelta(hours=9))
out_path = f"{BASE}/research/evaluation_summaries/gpt_99th_r2_usds_and_micro_20261128.json"

led = json.load(open(f"{BASE}/research/.p103/ledger_r2.json"))
cov = json.load(open(f"{BASE}/research/.p103/micro_coverage.json"))
ma = json.load(open(f"{BASE}/research/.p103/micro_analysis.json"))
mb = json.load(open(f"{BASE}/research/.p103/micro_analysis2.json"))
shadow = json.load(open(f"{BASE}/scheduled-actions/🔬-p100-장세게이트-r2-shadow/state/p100_reg_gate_r2_shadow.json"))

rows = {r["id"]: r for r in led["rows"]}
BODY = ["id", "symbol", "entry_ts", "exit_ts", "settled_at", "pnl_pct", "exit_reason", "r2_block", "btc60", "r2_src"]

usds = rows["UPBIT_GEN3-01713"]
obs = {o["id"]: o for o in shadow["obs"]}
usds_obs = obs.get("UPBIT_GEN3-01713", {})

diff16 = [r for r in led["diff_1714_1730"] if r["id"] != "UPBIT_GEN3-01711"]
ai = rows.get("UPBIT_GEN3-01711")

res = {
    "meta": {
        "title": "GPT 99차 대응 — R2 규칙 고정·USDS +49.85% 대조·UP 호가/체결강도 커버리지·설명력 검증",
        "built_at": _dt.now(KST).strftime("%Y-%m-%dT%H:%M:%S"),
        "mode": "읽기 전용(원장·DB·예약·운영파일 쓰기 0)",
        "sources": {
            "forward_ledger": "scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_{gen3,zvol}.json + forward_trades_closed_archive.jsonl",
            "r2_shadow": "scheduled-actions/🔬-p100-장세게이트-r2-shadow/state/p100_reg_gate_r2_shadow.json + retro_seed.json",
            "micro_db": "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_micro.db",
            "bars": "state/upbit_1m.replica.db + state/archive/upbit_1m_precutover_20261127T160033.db",
            "p101": "research/reports/p101_multitf_liquidity_session_20261128.md"
        },
        "repro": "research/.p103/{build_r2.py,micro_cov.py,build_panel.py,micro_analysis.py,micro_extra.py,assemble.py}",
    },
    "ledger_reconstruction": {
        "n_settled": led["n_settled"],
        "sum_pnl_pct": led["all"]["sum"],
        "wins": led["all"]["wins"],
        "by_track": led["by_track"],
        "all": led["all"],
    },
    "item1_usds": {
        "trade": usds,
        "shadow_observation": usds_obs,
        "r2_variants": {
            "at_signal(신호봉 시작)": usds_obs.get("regime_at_signal"),
            "at_feature(판단시각 수신봉)": (usds_obs.get("regime") or {}).get("btc_ret_60m"),
            "at_decision(판단시각)": (usds_obs.get("regime_at_decision") or {}).get("btc_ret_60m"),
            "independent_calc(진입봉 직전 완료봉)": round(usds["btc60_calc"], 4) if usds.get("btc60_calc") is not None else None,
        },
        "r2_blocks_under_all_variants": True,
        "usds_aggregate": {"n": 18, "wins": 8, "sum_pnl_pct": 52.169, "single_trade_share_pct": 95.6,
                           "gen3": {"n": 8, "sum": 59.655}, "zvol": {"n": 10, "sum": -7.486}},
        "usds_all_trades": [
            {k: r[k] for k in ("id", "entry_ts", "exit_ts", "pnl_pct", "exit_reason", "r2_block")}
            for r in led["rows"] if r["symbol"] == "KRW-USDS"
        ],
    },
    "item1_by_track": {
        "denominator": "원장 전 확정거래(1,744건 = GEN3 1,645 + ZVOL 99)",
        "UPBIT_GEN3": led["by_track"]["UPBIT_GEN3"],
        "UP_ZVOL_GATE": led["by_track"]["UP_ZVOL_GATE"],
        "ALL": led["all"],
        "by_bucket": led["by_bucket"],
        "sensitivity_by_feature_basis": {
            "received_bar(정직)": {"n": 1299, "blocked_n": 442, "blocked_sum": -27.09, "kept_sum": 90.90, "blocked_mean": -0.061, "kept_mean": 0.106},
            "decision_at_signal": {"n": 301, "blocked_n": 88, "blocked_sum": -83.69, "kept_sum": -21.89, "blocked_mean": -0.951, "kept_mean": -0.103},
            "entry_fallback(11-18~19, 신호봉 미기록)": {"n": 95, "blocked_n": 23, "blocked_sum": 1.42, "kept_sum": -1.82, "blocked_mean": 0.062, "kept_mean": -0.025},
            "calc_signal_bar(09:34 이후 신규 36건)": {"n": 36, "blocked_n": 33, "blocked_sum": 26.22, "kept_sum": -5.66, "blocked_mean": 0.795, "kept_mean": -1.887},
            "signal_bar(decision 없음)": {"n": 13, "blocked_n": 6, "blocked_sum": -10.88, "kept_sum": -6.60},
        },
        "forward_cohort_shadow": {
            "registered_at": shadow["registered_at"], "tier": shadow["tier"],
            "closed": 36, "blocked": 28, "kept": 8,
            "blocked_sum": 23.37, "kept_sum": -2.81,
            "blocked_tail_le3": {"n": 7, "sum": -24.42},
            "kept_tail_le3": {"n": 1, "sum": -3.08},
            "note": "전진 표본 36건·차단율 77.8% — 판정 최소선(청산 200·5일) 미달. 차단군이 +23.37(USDS +49.85 포함)로 손실 차단 효과 없음.",
        },
    },
    "item1_cutoffs": {
        "timeline": led["timeline"],
        "cutoff_1353_vs_1359": {
            "at_13:53:40": {"n": 1740, "wins": 771, "sum": -38.242},
            "at_13:59:00": {"n": 1743, "wins": 772, "sum": -38.527},
            "delta": {"n": 3, "wins": 1, "sum": -0.285},
            "added": [
                {"id": "UPBIT_GEN3-01723", "symbol": "KRW-DKA", "exit_ts": "2026-11-28T13:54:00", "settled_at": "2026-11-28T13:59:00", "pnl_pct": 1.45, "r2_block": True},
                {"id": "UPBIT_GEN3-01724", "symbol": "KRW-MON", "exit_ts": "2026-11-28T13:52:00", "settled_at": "2026-11-28T13:59:00", "pnl_pct": -0.934, "r2_block": True},
                {"id": "UPBIT_GEN3-01725", "symbol": "KRW-VIRTUAL", "exit_ts": "2026-11-28T13:54:00", "settled_at": "2026-11-28T13:59:00", "pnl_pct": -0.801, "r2_block": True},
            ],
            "cause": "정산 주기(채점 check ~5분) 지연. 13:53:40 시점에 MON은 13:52에 이미 종료됐지만 미정산, DKA·VIRTUAL은 13:54 종료로 진행 중.",
        },
        "audit_1714_1730": {
            "prior": {"cache_at": "2026-11-28T10:33:33", "n": 1714, "wins": 763, "sum": -74.816, "our_recon": {"n": 1714, "wins": 763, "sum": -74.811}},
            "current": {"cache_at": "2026-11-28T12:43:56", "n": 1730, "wins": 767, "sum": -33.682, "our_recon": {"n": 1730, "wins": 767, "sum": -33.680}},
            "delta": {"n": 16, "wins": 4, "sum": 41.134, "our_recon_sum": 41.131, "residual": 0.003, "residual_reason": "행별 3자리 반올림 누적"},
            "rows": [{k: r[k] for k in BODY} for r in diff16],
            "excluded_from_window": {"id": ai["id"], "symbol": ai["symbol"], "settled_at": ai["settled_at"], "pnl_pct": ai["pnl_pct"],
                                     "reason": "12:40:36 정산됐지만 12:43:56 research 캐시에 미반영 → 감사 16건에서 제외됨. 캐시가 최소 3분20초 낡았다는 증거."},
            "concentration": {"usds": 49.85, "ex_usds_sum": round(sum(r["pnl_pct"] for r in diff16 if r["symbol"] != "KRW-USDS"), 3),
                              "ex_usds_wins": sum(1 for r in diff16 if r["symbol"] != "KRW-USDS" and r["pnl_pct"] > 0)},
            "r2_split": {"blocked_n": 15, "blocked_sum": 44.206, "kept_n": 1, "kept_sum": -3.075},
        },
        "ledger_edit_check": {
            "verdict": "장부 수정 0건",
            "checks": [
                {"check": "13:53 스냅숏(감사 29행) 대비 현재 원장 값 변경", "result": "0/29 변경(전 필드 일치)"},
                {"check": "id 중복", "result": "확정 1,744행 unique(archive 1,056 + GEN3 closed 589 + ZVOL 99, no_fill 제외), 교집합 0"},
                {"check": "신규 행 id 연속성", "result": "구간 직전 최대 id 이후 신규만(01697~01712, 01713) — 과거 행 소급 편집 없음"},
                {"check": "settled_at − exit_ts", "result": "16건 4.4~11.6분(정상 채점 지연). settled_at < exit_ts 0건"},
                {"check": "재계산 재현", "result": "10:33:33 → 1,714/763/−74.811, 12:43:56(AI 제외) → 1,730/767/−33.680 (감사 −33.682와 0.002 차)"},
            ],
        },
    },
    "item3_p101_watch": {
        "record_id": "P101V-WATCH-UP-001",
        "status": "변동성 감시 후보(매수 전략 아님) · 등록 후보 0 · 전진검증 대기",
        "source_report": "research/reports/p101_multitf_liquidity_session_20261128.md",
        "what_it_predicts": "60분 내 +5% 도달(=크기/변동성 확대) — 업비트90 OOS 사건률 24.7%(기저 0.86%, ×28.8), GBM 상위1% 17.1%(×19.9), OOS AUC 0.878",
        "what_it_does_not_predict": "방향. OOS 방향 AUC 0.566, 상위1% 60분 순수익 −0.429%(CI [−0.81,−0.01]), MFE +3.27% vs MAE −3.22% 대칭",
        "conditions": {"tree_rule": "rng60 > 6.95% AND vol15 > 0.87", "gbm_top": "점수 상위 1%",
                       "session_window": "08:00~10:00 KST(09:00 일봉 리셋 전후) 사건률 2.61% vs 아시아장 0.90%"},
        "allowed_use": ["감시 리스트 승격(관심종목 알림)", "보유 종목의 청산 폭·TP/SL 설계", "변동성 확대 경보"],
        "forbidden_use": ["매수 진입 신호", "추천 알림", "점수 상위 선택 매수"],
        "micro_round_evidence": {"direction_increment_auc": "HGB 기준 +0.006(0.574→0.580), 선형 +0.000 — 추가 설명력 없음",
                                  "buy_ratio_filter": "매수우위(≥5000bp) 필터는 오히려 악화(전체격자 60분 순 −0.427% → −0.551%)",
                                  "conclusion": "변동성 감시에 호가·체결강도를 더할 근거 없음. 대신 비용·체결가능성 측정에만 유효"},
        "limits": ["업비트 90일 OOS 27일로 확정, KR/US는 OOS 4~5일", "세션 효과는 사건률에서만 강하고 분류 조건으로는 약함(AUC 0.51)",
                   "사후 상위 1% 선택은 성과가 아님(§post_vs_exante)"],
    },
    "item3_micro_coverage": cov,
    "item3_candidates": {
        "definition": "GEN3 규칙 재현: 당일 레인지 하단 15% & 60분 수익률 ≤ −1.5% & 60분 거래대금 ≥ 1,000만원(종목별 30분 쿨다운)",
        "cand_sample": ma["cand_sample"],
        "univariate_auc": ma["univariate_auc"],
    },
    "item3_model": {
        "linear_groupkfold": ma["model_cv"],
        "hgb_groupkfold": mb["hgb"],
        "note": "GroupKFold(5) by market. AUC는 시장 외삽 기준. ΔAUC(bar→bar+micro) = 방향 +0.000(선형)/+0.006(HGB), 순수익 −0.004(선형)/+0.002(HGB).",
    },
    "item3_cost_and_fill": {
        "cost": mb["cost"],
        "fill_gate": ma["fill_gate"],
        "ledger_entries": {k: v for k, v in mb["ledger"].items() if k != "rows"},
        "ledger_rows": mb["ledger"].get("rows"),
        "note": "왕복비용 = 수수료 0.10% + 2×측정 반스프레드(테이커). 원장 가정 0.20% 대비 후보군 중앙값 0.506%(2.5배).",
    },
    "post_vs_exante": {
        "forward_cells": mb["forward_cells_boot"],
        "posthoc_top1pct_oos": mb["posthoc"],
        "exante_top1pct_oos": {
            "bar": {"net_flat": -1.626, "n": 27, "win_pct": 25.9},
            "bar+micro": {"net_flat": -0.882, "n": 27, "win_pct": 44.4},
        },
        "note": "사전 = IS에서 문턱 고정 후 OOS 그대로 적용. 사후 = OOS 결과를 본 뒤 상위 1% 선택(성과 아님, 선택 착시의 상한).",
    },
    "superficial_discrepancies": [
        {"item": "감사 −33.682 vs 재계산 −33.680", "cause": "행별 반올림", "impact": "0.002%p"},
        {"item": "13:53 보고 −38.245 vs 13:53:40 재계산 −38.242", "cause": "행별 반올림", "impact": "0.003%p"},
        {"item": "원장 1,744 vs stats 1,645+99=1,744", "cause": "없음(일치)", "impact": "0"},
    ],
}
json.dump(res, open(out_path, "w"), ensure_ascii=False, indent=1)
print("wrote", out_path, len(json.dumps(res, ensure_ascii=False)) // 1024, "KB")
