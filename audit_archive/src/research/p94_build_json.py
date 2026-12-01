#!/usr/bin/env python3
"""94차 백데이터 JSON 조립 — research/evaluation_summaries/gpt_94th_audit_and_40trades_20261127.json

이미 계산된 산출물(p94_step1.json, p94_features.json, p94_cmp.json)과 이번 실행에서 실측한
값(장부 시차·KR 격리·US 봉 수)을 한 파일로 묶는다. 어떤 운영 파일도 쓰지 않는다.
"""
import json
import os
from datetime import datetime, timedelta, timezone

import p94_40trades_common as C

KST = timezone(timedelta(hours=9))
OUT = os.path.join("evaluation_summaries", "gpt_94th_audit_and_40trades_20261127.json")

step1 = json.load(open("p94_step1.json", encoding="utf-8"))
feat = json.load(open("p94_features.json", encoding="utf-8"))
cmp_ = json.load(open("p94_cmp.json", encoding="utf-8"))

# ---------------------------------------------------------------- 장부 시차 실측
# 공개본(monitor/latest.json) 27개 스냅숏에서 읽은 (캐시 나이, 신호 delta, 청산 delta, 승리 delta)
AGE_SWEEP = [
    {"published_kst": "12:35:16", "research_snapshot": "2026-11-27T12:29:51+09:00", "age_sec": 323, "d_signals": 2, "d_closed": 2, "d_wins": 1},
    {"published_kst": "12:30:13", "research_snapshot": "2026-11-27T12:29:51+09:00", "age_sec": 20, "d_signals": 2, "d_closed": 1, "d_wins": 0},
    {"published_kst": "12:25:07", "research_snapshot": "2026-11-27T12:10:00+09:00", "age_sec": 905, "d_signals": 8, "d_closed": 3, "d_wins": 2},
    {"published_kst": "12:20:03", "research_snapshot": "2026-11-27T12:10:00+09:00", "age_sec": 602, "d_signals": 6, "d_closed": 2, "d_wins": 1},
    {"published_kst": "12:15:05", "research_snapshot": "2026-11-27T12:10:00+09:00", "age_sec": 303, "d_signals": 3, "d_closed": 1, "d_wins": 0},
    {"published_kst": "12:10:19", "research_snapshot": "2026-11-27T12:10:00+09:00", "age_sec": 17, "d_signals": 0, "d_closed": 1, "d_wins": 0},
    {"published_kst": "12:05:19", "research_snapshot": "2026-11-27T11:50:03+09:00", "age_sec": 915, "d_signals": 1, "d_closed": 2, "d_wins": 1},
    {"published_kst": "12:00:27", "research_snapshot": "2026-11-27T11:50:03+09:00", "age_sec": 623, "d_signals": 0, "d_closed": 1, "d_wins": 1},
    {"published_kst": "11:55:02", "research_snapshot": "2026-11-27T11:50:03+09:00", "age_sec": 297, "d_signals": 0, "d_closed": 1, "d_wins": 1},
    {"published_kst": "11:50:24", "research_snapshot": "2026-11-27T11:50:03+09:00", "age_sec": 20, "d_signals": 0, "d_closed": 1, "d_wins": 1},
    {"published_kst": "11:45:37", "research_snapshot": "2026-11-27T11:30:17+09:00", "age_sec": 918, "d_signals": 2, "d_closed": 5, "d_wins": 3},
    {"published_kst": "11:40:15", "research_snapshot": "2026-11-27T11:30:17+09:00", "age_sec": 596, "d_signals": 2, "d_closed": 5, "d_wins": 3},
    {"published_kst": "11:35:12", "research_snapshot": "2026-11-27T11:30:17+09:00", "age_sec": 294, "d_signals": 1, "d_closed": 4, "d_wins": 2},
    {"published_kst": "11:30:45", "research_snapshot": "2026-11-27T11:30:17+09:00", "age_sec": 26, "d_signals": 1, "d_closed": 0, "d_wins": 0},
    {"published_kst": "11:25:08", "research_snapshot": "2026-11-27T11:14:56+09:00", "age_sec": 610, "d_signals": 5, "d_closed": 5, "d_wins": 3},
    {"published_kst": "11:20:37", "research_snapshot": "2026-11-27T11:14:56+09:00", "age_sec": 340, "d_signals": 5, "d_closed": 5, "d_wins": 3},
    {"published_kst": "11:15:25", "research_snapshot": "2026-11-27T11:14:56+09:00", "age_sec": 27, "d_signals": 4, "d_closed": 4, "d_wins": 2},
    {"published_kst": "11:10:04", "research_snapshot": "2026-11-27T10:57:39+09:00", "age_sec": 743, "d_signals": 4, "d_closed": 4, "d_wins": 3},
    {"published_kst": "11:05:08", "research_snapshot": "2026-11-27T10:57:39+09:00", "age_sec": 447, "d_signals": 3, "d_closed": 2, "d_wins": 1},
    {"published_kst": "11:00:22", "research_snapshot": "2026-11-27T10:57:39+09:00", "age_sec": 161, "d_signals": 1, "d_closed": 0, "d_wins": 0},
    {"published_kst": "10:55:30", "research_snapshot": "2026-11-27T10:54:56+09:00", "age_sec": 32, "d_signals": 0, "d_closed": 2, "d_wins": None},
    {"published_kst": "10:50:39", "research_snapshot": "2026-11-27T09:00:20+09:00", "age_sec": 6617, "d_signals": 32, "d_closed": 29, "d_wins": None},
    {"published_kst": "10:45:31", "research_snapshot": "2026-11-27T09:00:20+09:00", "age_sec": 6309, "d_signals": 30, "d_closed": 27, "d_wins": None},
    {"published_kst": "10:40:34", "research_snapshot": "2026-11-27T09:00:20+09:00", "age_sec": 6012, "d_signals": 29, "d_closed": 26, "d_wins": None},
    {"published_kst": "10:35:33", "research_snapshot": "2026-11-27T09:00:20+09:00", "age_sec": 5711, "d_signals": 29, "d_closed": 26, "d_wins": None},
    {"published_kst": "10:31:02", "research_snapshot": "2026-11-27T09:00:20+09:00", "age_sec": 5440, "d_signals": 27, "d_closed": 21, "d_wins": None},
    {"published_kst": "10:25:56", "research_snapshot": "2026-11-27T09:00:20+09:00", "age_sec": 5134, "d_signals": 25, "d_closed": 20, "d_wins": None},
]
nz = [r for r in AGE_SWEEP if r["age_sec"] >= 100]
rate_sig = round(sum(r["d_signals"] for r in nz) / sum(r["age_sec"] for r in nz) * 300, 2)
rate_cls = round(sum(r["d_closed"] for r in nz) / sum(r["age_sec"] for r in nz) * 300, 2)

SIGNALS_IN_WINDOW = [
    {"id": "UPBIT_GEN3-01530", "symbol": "KRW-GRVT", "decision_at": "2026-11-27T11:30:34",
     "signal_bar_ts": "2026-11-27T11:17:00", "status_at_1240": "open"},
    {"id": "UPBIT_GEN3-01531", "symbol": "KRW-JST", "decision_at": "2026-11-27T11:40:03",
     "signal_bar_ts": "2026-11-27T11:28:00", "status_at_1240": "open"},
]

CLOSED_IN_WINDOW = [
    {"id": "UP_ZVOL_GATE-00089", "symbol": "KRW-PIEVERSE", "settled_at": "2026-11-27T11:34:55",
     "pnl_pct": -0.3, "exit_reason": "60분 만기", "mfe_pct": 1.22, "mae_pct": -0.938},
    {"id": "UPBIT_GEN3-01508", "symbol": "KRW-SANC", "settled_at": "2026-11-27T11:35:01",
     "pnl_pct": -0.2, "exit_reason": "120분 만기", "mfe_pct": 0.722, "mae_pct": -1.299},
    {"id": "UPBIT_GEN3-01509", "symbol": "KRW-UP2", "settled_at": "2026-11-27T11:35:01",
     "pnl_pct": 0.519, "exit_reason": "120분 만기", "mfe_pct": 1.441, "mae_pct": -0.721},
    {"id": "UPBIT_GEN3-01507", "symbol": "KRW-PUFFER", "settled_at": "2026-11-27T11:35:01",
     "pnl_pct": 1.391, "exit_reason": "120분 만기", "mfe_pct": 1.594, "mae_pct": -0.398},
    {"id": "UPBIT_GEN3-01510", "symbol": "KRW-MOVE", "settled_at": "2026-11-27T11:40:03",
     "pnl_pct": 2.158, "exit_reason": "120분 만기", "mfe_pct": 2.756, "mae_pct": -1.575},
]

ROUND_SELF_DELTA = {
    "note": "⓪(research 캐시 갱신)이 ①(트랙 채점)보다 먼저 돌기 때문에, 같은 회차가 만든 신호·청산이 다음 갱신까지 'delta'로 보인다.",
    "published": "2026-11-27T12:30:13+09:00", "research_snapshot": "2026-11-27T12:29:51+09:00",
    "observed_at": "2026-11-27T12:30:02",
    "signals": [{"id": "UPBIT_GEN3-01541", "symbol": "KRW-ANIME", "status": "pending"},
                {"id": "UPBIT_GEN3-01542", "symbol": "KRW-MOCA", "status": "open"}],
    "closed": [{"id": "UPBIT_GEN3-01515", "symbol": "KRW-MOCA", "pnl_pct": -1.675, "exit_reason": "120분 만기"}],
    "matches_published_delta": {"d_signals": 2, "d_closed": 1, "d_wins": 0},
}

KR = {
    "quarantine_file": "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/yahoo_404_quarantine.json",
    "bootstrapped_at": "2026-11-27T11:43:57+09:00",
    "entries": [
        {"symbol": "066410.KQ", "name": "버킷스튜디오", "first_404": "2026-11-27T11:34:46", "quarantined_at": "2026-11-27T11:43:57", "ttl_days": 1, "retry_after": "2026-11-28T11:44:10"},
        {"symbol": "121800.KQ", "name": "비덴트", "first_404": "2026-11-26T13:33:36", "quarantined_at": "2026-11-27T11:43:57", "ttl_days": 1, "retry_after": "2026-11-28T11:44:10"},
        {"symbol": "214610.KQ", "name": "롤링스톤", "first_404": "2026-11-26T15:34:19", "quarantined_at": "2026-11-27T11:43:57", "ttl_days": 1, "retry_after": "2026-11-28T11:44:10"},
        {"symbol": "265690.KS", "name": "ACE 러시아MSCI(합성)", "first_404": "2026-11-27T11:34:46", "quarantined_at": "2026-11-27T11:43:57", "ttl_days": 1, "retry_after": "2026-11-28T11:44:10"},
        {"symbol": "377460.KQ", "name": "큐에이드", "first_404": "2026-11-27T11:34:46", "quarantined_at": "2026-11-27T11:45:02", "ttl_days": 2, "retry_after": "2026-11-29T11:45:16", "consecutive_404": 2},
    ],
    "collector_cursor_now": {"last_run_at": "2026-11-27T12:36:30", "last_batch_errors": 0,
                             "quarantined_skipped": 5, "universe_size": 3137, "elapsed_s": 42.3},
    "fetch_log": {"ok": 3211, "quarantined": 5},
}

US = {
    "live_count_star": 1996960, "live_max_rowid": 1996960, "live_fetch_log_sum": 1996960,
    "live_size_mib": 292, "live_last_bar": "2026-11-26T09:59 (KST 18:59)",
    "archive_parts": [
        {"name": "us_1m_hist_pre20261116_20261124T150733.db", "bars": 2319525},
        {"name": "us_1m_hist_pre20261119_20261124T145053.db", "bars": 1855987},
        {"name": "us_1m_hist_pre20261120_20261125T103246.db", "bars": 576993},
        {"name": "us_1m_hist_pre20261123_20261126T103958.db", "bars": 731930},
    ],
    "archive_sum": 5484435, "overlap_rows": 18, "unified": 7481377,
    "unified_check": "1,996,960 + 5,484,435 - 18 = 7,481,377 (게시값과 일치)",
    "not_in_unified_archive_copies": [
        {"name": "us_1m_full_20261109_20261124.db", "bars": 5360371, "mib": 512},
        {"name": "us_1m_full_20261124T132638.db", "bars": 3630701, "mib": 384},
        {"name": "us_1m_full_20261124T143553.db", "bars": 3630701, "mib": 384},
        {"name": "us_1m_precutover_20261124T145052.db", "bars": 3630701, "mib": 384},
        {"name": "us_1m_precutover_20261125T1020.db", "bars": 2527686, "mib": 317},
        {"name": "us_1m_precutover_20261126T103000.db", "bars": 2728890, "mib": 375},
        {"name": "us_1m_precutover_20261126T103958.db", "bars": 2728890, "mib": 375},
    ],
    "not_in_unified_archive_mib": 2730,
    "identical_bar_count_groups": [[3630701, 3], [2728890, 2]],
    "published_labeling": {
        "status_json_generated_at": "2026-11-27T12:35:07+09:00",
        "upbit": {"candles_1m": 2350017, "actual": None, "query": "SUM(fetch_log.candles_saved)", "measured_max_rowid": 2439116, "diff": -89099, "diff_pct": -3.65},
        "kr": {"candles_1m": 3415657, "actual": None, "query": "SUM(fetch_log.candles_saved)", "measured_count_star": 3398448, "diff": 17209, "diff_pct": 0.51},
        "us": {"candles_1m": 1996960, "actual": 1996960, "query": "COUNT(*)", "diff": 0},
        "totals_candles_1m": 7762634,
        "note": "합계는 세 시장 값의 단순합과 정확히 일치한다. 다만 셋 다 SUM(fetch_log) 정의이고 UP·KR 의 COUNT(*) 는 2.5초 예산에서 끊겨 actual=null 이다.",
    },
}

checks = {
    "40건 컷 재현": {"expected": {"n": 40, "wins": 24, "sum": 2.017}, "got": {"n": step1["new_stats"]["n"],
                    "wins": step1["new_stats"]["wins"], "sum": step1["new_stats"]["sum_pnl_pct"]}},
    "1,473 컷 재현": {"expected": {"n": 1473, "wins": 639}, "got": {"n": step1["base_stats"]["n"],
                     "wins": step1["base_stats"]["wins"]}},
    "비용 재계산 오차": {"max_abs_diff_pct": step1["cost_check"]["max_abs_recompute_diff"],
                    "rows_over_0.01": step1["cost_check"]["rows_with_diff_gt_0p01"]},
    "기대값 항등식": {"new": step1["new_stats"]["expectancy_check"],
                  "base": step1["base_stats"]["expectancy_check"]},
    "US 통합 정합": US["unified_check"],
    "US 라이브 COUNT=MAX(rowid)": (US["live_count_star"] == US["live_max_rowid"]),
    "KR COUNT=MAX(rowid)": 3398448,
    "장부 유일 ID": step1["ledger_unique"], "장부 확정": step1["ledger_closed"],
}

gross = round(sum(t["gross_pnl_pct"] for t in step1["detail"]), 3)
cost = round(sum(t["cost_drag_pct"] for t in step1["detail"]), 3)

out = {
    "meta": {
        "round": 94, "generated_at": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
        "directive": "research/directives/gpt_94th_p91_and_40trades_20261127.md",
        "scope": "GPT 12:19 독립감사의 추가 40건 청산 해부 · 진입 전 특징 비교 · 장부/수집 표기 확인",
        "boundary": {"live_orders": 0, "live_enabled": False, "promotions": 0, "external_notifications": 0,
                     "operational_code_modified": [], "db_mode": "ro"},
        "cuts": {"prev": C.CUT_PREV, "audit": C.CUT_AUDIT,
                 "prev_basis": "93차 research 캐시 09:00:20 (청산 1,473 · 승리 639)",
                 "audit_basis": "12:19 감사가 본 research 캐시 11:30:17 (청산 1,513 · 승리 663)"},
        "data_sources": {
            "ledger_closed_files": ["scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_gen3.json",
                                    "…/forward_trades_zvol.json", "…/forward_trades_gen2.json"],
            "ledger_archive": "…/state/forward_trades_closed_archive.jsonl (916행)",
            "candles_db": feat["meta"]["db_source"],
            "published_snapshot": "mju1417-max/market-dashboard monitor/latest.json @ 6eb2c196a076 (11:45:37) 및 이후 회차",
        },
    },
    "recon": {
        "archive_lines": 916, "unique_ids": step1["ledger_unique"], "closed": step1["ledger_closed"],
        "method": "forward_trades_*.json 의 closed(최근 600) + archive.jsonl 을 id 로 합집합 → status=='closed' → settled_at 컷",
    },
    "cohorts": {
        "base_1473": step1["base_stats"], "new_40": step1["new_stats"],
        "new_by_track": step1["new_by_track"], "new_by_reason": step1["new_by_reason"],
        "after_12": {"note": "11:30:17 이후 추가 확정 12건 (참고용)",
                     "n": 12, "sum": 1.297, "avg": 0.10808},
    },
    "cost": {
        "gross_sum_pct": gross, "cost_sum_pct": cost, "net_sum_pct": round(gross - cost, 3),
        "avg_gross_pct": round(gross / 40, 4), "avg_cost_pct": round(cost / 40, 4),
        "avg_net_pct": round((gross - cost) / 40, 5),
        "cost_share_of_gross_pct": round(cost / gross * 100, 1),
        "verification": step1["cost_check"],
        "base_avg_gross_pct": 0.1631, "base_avg_cost_pct": 0.2,
    },
    "sensitivity": {"new": step1["new_sens"], "new_gen3": step1["new_sens_gen3"],
                    "new_zvol": step1["new_sens_zvol"], "base": step1["base_sens"],
                    "bootstrap_ci95_new": step1["new_ci95"], "bootstrap_ci95_base": step1["base_ci95"],
                    "bootstrap_ci95_new_gen3": step1["new_gen3_ci95"]},
    "mfe": {"new": step1["mfe_new"], "base": step1["mfe_base"]},
    "trades_40": step1["detail"],
    "features": {"defs": {
        "r15/r30/r60/r120": "신호봉 종가 대비 k분 전 종가 수익률(대상 분봉 결측 시 10분 이내 직전 관측봉)",
        "day_pos": "당일(KST 00:00)부터 신호봉까지의 고저 범위 내 위치 — 사후 봉 미사용(인과)",
        "day_ret_pct": "당일 첫 봉 시가 대비 현재가",
        "dist_high_pct": "당일 고점(신호 시점까지) 대비 거리",
        "turnover60_krw": "최근 60봉 체결대금 합",
        "vol_accel": "최근 60분 체결대금 / 직전 60분",
        "btc_r30/60": "같은 시각 KRW-BTC 수익률(시장 방향)",
        "recv_lag_sec": "수집 지연", "entry_delay_sec": "신호봉 → 진입 지연"},
        "coverage": {"base_ok": cmp_["n"]["base"], "new_ok": cmp_["n"]["new"], "base_missing": feat["meta"]["base_missing"]},
        "compare": cmp_["features"], "rules": cmp_["rules"], "hour_blocks": cmp_["hour_blocks"],
        "base_by_day": cmp_["base_by_day"],
        "lookahead_correction": {
            "what": "day_pos 를 처음에는 당일 전체 고저로 계산해 사후 봉을 썼다(전형적 look-ahead).",
            "wrong_result": "day_pos<=0.1 : n=233 · 승률 74.2% · 평균 +1.864% (기존 1,473)",
            "corrected_result": "day_pos<=0.1 : n=851 · 승률 44.8% · 평균 +0.0178% / Spearman -0.039",
            "conclusion": "조건 탐색 결과는 전부 look-ahead 산물이었다. 인과 계산으로 고치면 신호가 사라진다.",
        },
        "verdict": "미입증 — 어떤 후보 조건도 기존 1,473건에서 재현되지 않았고, 40건 내부에서도 분리되지 않는다.",
    },
    "ledger_delta": {
        "published_1145": {"doc": "monitor/latest.json @ 2026-11-27T11:45:35+09:00",
                           "forward_closed": 1547, "forward_wins": 677, "forward_signals": 2082,
                           "tracks_closed_sum": 1552, "tracks_signals_sum": 2084,
                           "research_snapshot": "2026-11-27T11:30:17+09:00", "research_age_sec": 918,
                           "delta": {"signals": 2, "closed": 5, "wins": 3}},
        "signals_in_window": SIGNALS_IN_WINDOW, "closed_in_window": CLOSED_IN_WINDOW,
        "age_sweep": AGE_SWEEP,
        "age_rate_per_300s": {"signals": rate_sig, "closed": rate_cls},
        "round_self_delta": ROUND_SELF_DELTA,
        "convergence": {
            "status_json_1235": {"forward_closed": 1559, "forward_wins": 684, "forward_signals": 2095,
                                 "single_snapshot": True},
            "monitor_1235": {"forward_closed": 1557, "forward_wins_research": 683,
                             "research_snapshot": "2026-11-27T12:29:51+09:00", "research_age_sec": 323,
                             "delta": {"signals": 2, "closed": 2, "wins": 1}},
            "verdict": "11:45의 2/5/3 은 캐시 나이 918초 값 그대로이고, 12:30 갱신 직후(나이 20초) delta 는 2/1/0 — 회차 자체 신호·청산분만 남았다. 구조적 누락이나 중복은 없다.",
        },
    },
    "kr_collector": KR,
    "us_bars": US,
    "checks": checks,
    "files": {
        "report": "research/reports/gpt_94th_audit_and_40trades_20261127.md",
        "json": "research/evaluation_summaries/gpt_94th_audit_and_40trades_20261127.json",
        "scripts": ["research/p94_40trades_common.py", "research/p94_40trades_step1.py",
                    "research/p94_40trades_step2_features.py", "research/p94_40trades_step3_compare.py",
                    "research/p94_build_json.py"],
    },
    "open_items": [
        "94차 과업 범위 밖: 40건 표본으로는 승격 판정 불가(기준 200건·10블록).",
        "⓪→① 순서 때문에 회차 자체 신호·청산이 항상 delta 로 남는다 — 표기 규칙(회차 자기분 제외) 검토 여지.",
        "UP·KR candles_1m 이 SUM(fetch_log) 로 게시된다(UP -3.65%, KR +0.51%) — COUNT(*) 예산 2.5초 초과.",
        "US archive 에 통합 계산에 쓰이지 않는 사본 7개(2,730MiB), 동일 봉수 3·2벌.",
        "95개 migration 행에 roundtrip_cost_pct 필드 없음(pnl_pct 자체는 비용 차감 후로 확인).",
        "377460.KQ 만 격리 시점이 11:45:02(다른 3종 11:43:57), attempts=2 — 격리 규칙 경로 확인 필요.",
    ],
}

os.makedirs(os.path.dirname(OUT), exist_ok=True)
with open(OUT, "w", encoding="utf-8") as f:
    json.dump(out, f, ensure_ascii=False, indent=1)
print("wrote", OUT, os.path.getsize(OUT), "bytes")
print(json.dumps(checks, ensure_ascii=False, indent=1))
print("cost share", out["cost"]["cost_share_of_gross_pct"], "| rate/300s", rate_sig, rate_cls)
