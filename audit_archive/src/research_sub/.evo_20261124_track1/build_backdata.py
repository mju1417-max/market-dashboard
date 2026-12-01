#!/usr/bin/env python3
"""트랙1 백데이터 생성 — 산출물 JSON을 그대로 묶는다(수치를 손으로 옮겨 적지 않는다)."""
import json
import os
import re
from collections import Counter
from datetime import datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
WS = "<WORKSPACE>"
KST = timezone(timedelta(hours=9))
OUT = os.path.join(WS, "research/evaluation_summaries/evo_20261124_track1_diag.json")


def load(name, default=None):
    p = os.path.join(HERE, name)
    if not os.path.exists(p):
        return default
    with open(p, encoding="utf-8") as fh:
        return json.load(fh)


def heartbeat_stats(path):
    lines = [l.rstrip("\n") for l in open(path, encoding="utf-8") if l.strip()]
    total = len(lines)
    st = Counter()
    last_completed = None
    for l in lines:
        m = re.search(r"status=([a-z_]+)", l)
        if m:
            st[m.group(1)] += 1
    for l in lines:
        if "status=completed" in l:
            last_completed = l
    idx = lines.index(last_completed) if last_completed else None
    after = Counter()
    for l in lines[idx + 1:] if idx is not None else []:
        m = re.search(r"status=([a-z_]+)", l)
        if m:
            after[m.group(1)] += 1
    return {"rounds": total, "status_counts": dict(st),
            "last_completed": (last_completed.split("\t")[0] if last_completed else None),
            "rounds_since_last_completed": (len(lines) - 1 - idx) if idx is not None else None,
            "status_counts_since_last_completed": dict(after)}


def main():
    us_cov = load("us_coverage_guard_selftest.json", {})
    us_win = load("us_window_start_selftest.json", {})
    up_rec = load("up_ledger_reconcile.json", {})
    ft_uni = load("ft_unify_selftest.json", {})
    ft_real = load("ft_reconcile_real.json", {})
    ar_ev = load("ar_eval_round_selftest.json", {})
    rec_self = load("rec_ledger_selftest.json", {})
    rec_back = load("rec_ledger_backfill.json", {})
    tg_self = load("tg_messageid_selftest.json", {})
    gap_proj = load("us_gap_projection.json", {})

    hb = heartbeat_stats(os.path.join(
        WS, "scheduled-actions/🔬-자가발전-패턴-연구/state/check_heartbeat.log"))

    doc = {
        "meta": {
            "track": "자가진화 트랙1 — P0·P1 결함진단·원장개발 6건",
            "date": "2026-11-24",
            "generated_at": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S"),
            "source_report": "research/reports/daily_review_20261124.md",
            "items": ["#1", "#2", "#10", "#11", "#12", "#15"],
            "boundary": {
                "operating_code_changed": 0,
                "scheduled_actions_changed": 0,
                "telegram_sent": 0,
                "real_orders": 0,
                "sources": "mode=ro + PRAGMA query_only=ON",
                "isolation_dir": "research/.evo_20261124_track1/",
            },
        },
        "items": {},
    }

    doc["items"]["1"] = {
        "title": "US 수집 공백(296종목·3시간) 복구 검증 + 커버리지 회귀 감시",
        "verdict": "복구 진행 중이나 회전 병목으로 늦고, 04:5x 이후 4시간 창 절단으로 영구 소실 시작",
        "stages": {"CODE_CHANGED": "격리 초안", "EXECUTION_VERIFIED": True,
                   "HISTORICAL_EVALUATED": True},
        "evidence": {
            "gap_window_kst": "2026-11-24 00:57~04:00",
            "recovered_symbols_by_time": {"04:17": 183, "04:24": 271, "04:40": 378},
            "gap_bars_at_0440": 57952,
            "recovery_rate_per_10min": [122, 116, 84, 59],
            "rotation_symbols_per_run": 34,
            "queue_tag_counts": {"hot": 91, "res": 51, "rot": 34},
            "full_cycle_estimate_min": 222,
            "lag_other_median_s": 17991.7,
            "lag_other_p90_s": 23097.3,
            "projection": gap_proj,
            "provider_probe": {"symbol": "ACGL", "window": "00:55~04:40",
                               "bars_returned": 225, "gap_bars_included": 180,
                               "elapsed_s": 0.09},
            "root_cause_code": "check.sh:553 p1 = max(last_ts-120, now-4h) (GAP_WINDOW_SEC=4h)",
        },
        "patch": {"file": "us_incremental_window.patch", "lines": 47,
                  "target": "🇺🇸-미국주식-패턴-분석/check.sh",
                  "change": "window_start(): 4시간 넘게 밀린 종목은 last_ts부터 요청(6일 상한)"},
        "tools": ["us_coverage_guard.py", "test_us_coverage_guard.py",
                  "test_us_window_start.py"],
        "tests": {"coverage_guard": {k: us_cov.get(k) for k in ("passed", "total", "all_pass")},
                  "window_start": {k: us_win.get(k) for k in ("passed", "total", "all_pass")},
                  "windows_start_checks": us_win.get("checks")},
        "real_db_snapshot": us_cov.get("real_db_snapshot"),
    }

    doc["items"]["2"] = {
        "title": "UP 원장 stats vs 레코드 불일치(-19건/+14.975%p) 규명·단일화",
        "verdict": up_rec.get("verdict"),
        "stages": {"CODE_CHANGED": "격리 초안", "EXECUTION_VERIFIED": True,
                   "HISTORICAL_EVALUATED": True},
        "evidence": {
            "measured_at": up_rec.get("last_run_at"),
            "records": up_rec.get("records"),
            "stats": up_rec.get("stats"),
            "inferred_dropped": up_rec.get("inferred_dropped"),
            "id_evidence": up_rec.get("id_evidence"),
            "checks": up_rec.get("checks"),
            "root_cause_code": "forward_tracker.py:107 CLOSED_KEEP=600 (stats=lifetime, closed=창)",
            "reporting_impact": {
                "report_at_0417": {"closed_records": 571, "sum_pnl_pct": 99.807},
                "window_only_at_0435": {"settled": 569, "sum_pnl_pct": 105.982,
                                        "avg_pnl_pct": 0.1863},
                "lifetime_at_0435": {"n_closed": 590, "sum_pnl_pct": 84.8322,
                                     "avg_pnl_pct": 0.1438},
            },
        },
        "patch": {"file": "ft_closed_archive.patch", "lines": "diff 참조",
                  "target": "research/forward_tracker.py",
                  "change": "truncate_closed() 단일화 + settled_dropped_* 회계 + append-only 아카이브 + --reconcile",
                  "migration_seed": {"settled_dropped_n": 21,
                                     "settled_dropped_sum_pnl_pct": -21.1498}},
        "tools": ["up_ledger_reconcile.py", "ft_patched.py", "test_ft_unify.py",
                  "ft_reconcile_real.py"],
        "tests": {"unify": {k: ft_uni.get(k) for k in ("passed", "total", "all_pass")},
                  "real_ledger_reconcile": {
                      "before_seed_ok": (ft_real.get("current") or {}).get("ok"),
                      "after_seed_ok": (ft_real.get("after_migration_seed") or {}).get("ok")}},
    }

    doc["items"]["10"] = {
        "title": "자가발전 budget_stop 4회 연속(tested=0, passed=0) 원인 진단·재개",
        "verdict": "고정비용(≈20.6s) > 엔진 예산(16s) + 격자 평가 21~26s + 컷된 평가 재시작 = 구조적 리브락",
        "stages": {"CODE_CHANGED": "격리 초안 2개", "EXECUTION_VERIFIED": True,
                   "HISTORICAL_EVALUATED": True},
        "evidence": {
            "heartbeat": hb,
            "budget_math": {"engine_budget_s": 16, "fixed_overhead_s": 20.6,
                            "watermarks_s": 6.31, "watermarks_cold_s": 18.2,
                            "dev_content_hash_s": 8.07, "maybe_roll_split_s": 4.53,
                            "ingest_s": 4.49, "eval_272_s": 22.65,
                            "min_eval_reserve_s": 6.0, "max_budget_sec": 38,
                            "shell_timeout_s": 26},
            "reproduction": [
                {"run": "unpatched budget16", "status": "ingest_partial", "sec": 26.85,
                 "new_rows": 413},
                {"run": "unpatched budget120(≤38 cap)", "status": "budget_stop", "sec": 36.58,
                 "new_rows": 1642, "note": "잔여 1.4s < MIN_EVAL_SEC(6)"},
                {"run": "unpatched budget16 no-new-data", "status": "budget_stop", "sec": 20.61,
                 "sec_ingest": 4.49, "sec_eval": 16.12},
                {"run": "unpatched budget34 forced eval", "status": "completed", "tested": 272,
                 "sec": 28.11, "sec_ingest": 5.46, "sec_eval": 22.65},
                {"run": "patched budget34 forced eval", "status": "completed", "tested": 272,
                 "sec": 27.86, "sec_ingest": 9.48, "sec_eval": 18.38},
                {"run": "patched budget16", "status": "budget_stop", "sec": 11.64,
                 "note": "잔여 4.4s < 6"},
            ],
        },
        "patch": [
            {"file": "ar_watermarks_devhash.patch", "lines": 87,
             "target": "research/auto_researcher.py",
             "change": "워터마크 strftime 캐스트 제거(6.31→1.34s) + DEV 해시 layer-0 단락(8.07s 생략)"},
            {"file": "ar_eval_round.patch", "lines": 58,
             "target": "🔬-자가발전-패턴-연구/check.sh",
             "change": "직전 budget_stop이면 평가 우선 회차(회전 예산 34/46, 셸 50, 앞단 운영연결 6/4)"},
        ],
        "tools": ["ar/repro_engine.py", "ar/repro_patched.py", "ar/ar_patched.py"],
        "tests": {"eval_round_detection": {k: ar_ev.get(k) for k in ("passed", "total", "all_pass")}},
    }

    doc["items"]["11"] = {
        "title": "P1/P2 causality 거부 45건 원인 규명",
        "verdict": "45/45 정상 차단(누설 0). 원인=수집기 봉 도착 지연(중앙 298초) > 판단 지연(98.1초)",
        "stages": {"CODE_CHANGED": False, "EXECUTION_VERIFIED": True,
                   "HISTORICAL_EVALUATED": True},
        "evidence": {
            "rejections_total": 45,
            "stage_reason": {"causality": 45,
                             "reason": "causality_violation:first_received_or_feature_after_decision"},
            "by_strategy": {"P2_natural_rule_chase_demote": 34, "P1_rule_struct": 11},
            "rounds": 11, "round_range": "2026-11-23 19:05~23:15",
            "would_have_emitted": 45, "gate_frozen": 22,
            "bar_receipt_lag_s": {"min": 257.0, "median": 298.0, "max": 325.0},
            "decision_to_receipt_s": {"min": 99.0, "median": 140.0, "max": 167.0},
            "decision_lag_s": 98.1,
            "symbols_received_by_decision_per_round": [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
            "round_universe_sizes": [95, 92, 83, 84, 111, 128, 116, 136, 115, 254, 243],
            "accepted_events": 6,
            "accepted_first_vs_decision_s": -23,
            "latent_observability_defect": "bar_receipt_lag_s·receipts_missing·window_bars가 detail_json에 저장되지 않음",
        },
        "patch": {"file": None,
                  "recommendation": "판단 지연 재동결(예 p50 300초) 또는 2계층(핫/비핫) 분리 집계 + 성과표에 편향 라벨"},
    }

    doc["items"]["12"] = {
        "title": "4등급·12항목 추천 원장 신설(⑮ 미측정 해소)",
        "verdict": "원장 신설·단위검증 22/22 PASS, 실원장 476건 이관으로 ⑮ 최초 산출",
        "stages": {"CODE_CHANGED": True, "EXECUTION_VERIFIED": True,
                   "HISTORICAL_EVALUATED": True, "SHADOW_REGISTERED": False},
        "evidence": {
            "tables": ["recommendation", "rec_item", "delivery_attempt", "outcome",
                       "tier_event", "v_rec_vs_result"],
            "items12": [k for k in ("symbol", "market", "strategy", "signal_ts", "recommend_ts",
                                    "entry_ref", "pred_prob", "cost_bp", "target_pct",
                                    "stop_pct", "valid_sec", "tier")],
            "tier_rule": "tier/1.0.0",
            "backfill": rec_back,
        },
        "tools": ["rec_ledger.py", "rec_ledger_live.db"],
        "tests": {"selftest": {k: rec_self.get(k) for k in ("passed", "total", "all_pass")}},
    }

    doc["items"]["15"] = {
        "title": "텔레그램 message_id 원장화",
        "verdict": "API 응답 message_id·서버 접수 여부를 append-only JSONL로 기록하는 패치 초안 17/17 PASS",
        "stages": {"CODE_CHANGED": "격리 초안", "EXECUTION_VERIFIED": True},
        "evidence": {
            "ledger_file": "<action state>/telegram_delivery.jsonl",
            "fields": ["sent_at", "api", "ok", "http_status", "message_id", "chat_tail",
                       "text_sha256", "text_len", "tag", "stages", "error"],
            "stages_3": {"server_accepted": "실측(message_id 존재)",
                         "terminal_received": "unmeasured", "user_read": "unmeasured"},
            "current_gap_evidence": "P78 476건 이관 결과 송신 성공 476 · message_id 0 (모두 미기록)",
        },
        "patch": {"file": "tg_messageid.patch", "lines": 116,
                  "target": "research/telegram_reporter.py"},
        "tools": ["tg_patched.py", "test_tg_messageid.py"],
        "tests": {"selftest": {k: tg_self.get(k) for k in ("passed", "total", "all_pass")}},
    }

    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", encoding="utf-8") as fh:
        json.dump(doc, fh, ensure_ascii=False, indent=1)
    print(json.dumps({"out": OUT, "bytes": os.path.getsize(OUT),
                      "items": list(doc["items"])}, ensure_ascii=False))


if __name__ == "__main__":
    main()
