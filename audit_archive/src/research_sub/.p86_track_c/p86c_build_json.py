#!/usr/bin/env python3
"""86차 트랙C 백데이터 JSON 조립 — 산출물에서 그대로 모아 research/evaluation_summaries/gpt_86th_track_c_20261126.json"""
from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
ROOT = "<WORKSPACE>"
ART = f"{ROOT}/research/.p86_track_c/artifacts"

cap = json.load(open(f"{ART}/capacity.json"))
aud = json.load(open(f"{ART}/rec_audit.json"))
cls = json.load(open(f"{ART}/rec_class.json"))
stu = json.load(open(f"{ROOT}/research/.p86_track_c/sandbox_us/state.json"))
upu = json.load(open(f"{ROOT}/research/.p86_track_c/sandbox_up/state.json"))
ver = json.load(open(f"{ROOT}/research/test_results/verify_p86_track_c_20261126.json"))

# 용량 요약
cap_sum = {}
for m, d in cap["dbs"].items():
    cap_sum[m] = {k: d[k] for k in ("path", "bytes", "mib", "pct_of_512mib", "headroom_mib", "journal_mode",
                                    "rows", "symbols", "receipts", "bytes_per_row", "min_ts_kst", "max_ts_kst",
                                    "hourly_median_rows", "rows_per_day_recent", "mib_per_day_normal",
                                    "mib_per_hour_normal", "days_to_512", "freelist")}
    cap_sum[m]["per_day"] = d["per_day"]
    cap_sum[m]["backfill_bursts"] = d["backfill_bursts"]
    cap_sum[m]["policies"] = d["policies"]

dry = {
    "engine": "research/.p86_track_c/p86c_dryrun.py",
    "US": {"sandbox": "research/.p86_track_c/sandbox_us", "plan": {k: stu["plan"][k] for k in ("keep", "kept_days", "cutoff",
                                                                           "drop_days", "build_seconds")},
           "verify": stu["verify"], "inflow": stu.get("inflow"), "merge": stu.get("merge"),
           "reconcile": stu.get("reconcile"), "verify_after_merge": {
               k: v for k, v in (stu.get("verify_after_merge") or {}).items() if k != "detail"},
           "swap": stu.get("swap"), "final": stu.get("final"), "rollback": stu.get("rollback"),
           "fail_before": stu.get("fail_before"),
           "lock_test": json.load(open('<WORKSPACE>/research/.p86_track_c/sandbox_us/locktest/lock_test.json')),
           "collision_test": json.load(open('<WORKSPACE>/research/.p86_track_c/sandbox_us/collision_test.json'))},
    "UP": {"sandbox": "research/.p86_track_c/sandbox_up", "plan": {k: upu["plan"][k] for k in ("keep", "kept_days", "cutoff",
                                                                           "drop_days", "build_seconds")},
           "verify": upu["verify"], "inflow": upu.get("inflow"), "merge": upu.get("merge"),
           "reconcile": upu.get("reconcile"), "swap": upu.get("swap"), "final": upu.get("final")},
}

rec = {
    "field_audit": aud["field_audit"],
    "tracks": {"A_replay": aud["track_a_replay"], "B_shadow": {
        "p78_all": aud["track_b_shadow"]["p78"]["exits_all"],
        "p78_window12": aud["track_b_shadow"]["p78"]["window_1125_0400_to_1126_0400"],
        "p78_window_strict_0400": aud["track_b_shadow"]["p78"]["window_strict_0400"],
        "p78_window_ids": aud["track_b_shadow"]["p78"]["window_ids"],
        "p1p2": {k: v for k, v in aud["track_b_shadow"]["prospective_p1p2"].items() if k != "rows"},
        "p1p2_rows": aud["track_b_shadow"]["prospective_p1p2"]["rows"],
        "time_gate": aud["track_b_shadow"]["time_gate_shadow"]},
        "C_mock": aud["track_c_mock"], "D_live_send": {
            "markets": {k: v["enabled"] for k, v in aud["track_d_live_send"]["gate"]["markets"].items()},
            "approved": aud["track_d_live_send"]["approved"]["approved"],
            "rounds_logged": aud["track_d_live_send"]["rounds_logged"],
            "rounds_sent_sum": aud["track_d_live_send"]["rounds_sent_sum"],
            "rounds_eligible_sum": aud["track_d_live_send"]["rounds_eligible_sum"],
            "first_round_at": aud["track_d_live_send"]["first_round_at"],
            "last_round_at": aud["track_d_live_send"]["last_round_at"],
            "registered_at_utc": aud["track_d_live_send"]["registered_at_utc"],
            "next_run_at_utc": aud["track_d_live_send"]["next_run_at_utc"]}},
    "classification": {"definitions": cls["definitions"], "window": cls["window"],
                       "sets": {name: {m: {k: v for k, v in d.items() if k != "detail"} for m, d in per.items()}
                                for name, per in cls["sets"].items()},
                       "markets_denominator": {m: {k: v[k] for k in (
                           "bars_loaded", "symbols_loaded", "derived_events_raw", "derived_events_unique30m",
                           "retained_log_rows_in_window", "retained_events_unique30m",
                           "captured_events_by_track_decisions", "capture_rate_derived")}
                           for m, v in cls["markets"].items()}},
}

out = {
    "kind": "gpt_86th_track_c_20261126",
    "at_kst": datetime.now(KST).isoformat(timespec="seconds"),
    "directive": "gpt_86th_directive_20261126.md P1 + #17761 1~4항",
    "scope": {"operational_writes": 0, "telegram_sent": 0, "new_schedules": 0, "auto_cutover_applied": False},
    "capacity": {"limit_bytes": cap["limit_bytes"], "dbs": cap_sum,
                 "us_cutover_effect": cap["us_cutover_effect"], "safe_windows": cap["safe_windows"]},
    "dryrun": dry,
    "recommendation": rec,
    "registration_85e": {
        "action": "scheduled-actions/🚀-실시간-추천-발송-연결",
        "registered_at_kst": "2026-11-25T07:50:00+09:00",
        "registered_at_utc": aud["track_d_live_send"]["registered_at_utc"],
        "check_sha": "70c4a8aa581f8ed7",
        "check_test": "quiet",
        "rounds_total_logged": 142,
        "rounds_total_in_db": 143,
        "automatic_rounds_after_registration": 130,
        "first_auto_round": "2026-11-25T07:55:03+09:00",
        "last_auto_round": "2026-11-26T08:30:08+09:00",
        "median_gap_minutes": 5.0,
        "median_elapsed_seconds": 14.3,
        "max_elapsed_seconds": 36.6,
        "status_all_ok": True,
        "pause": {"from": "2026-11-25T14:05:19+09:00", "to": "2026-11-26T04:00:45+09:00", "minutes": 835.4},
        "registration_id": None,
        "registration_id_note": "폴더 meta.json에 ID 문자열이 없다. 플랫폼 등록 반환값에만 존재 → 미확인",
        "market_status_counts": {"UP/UP_GEN3": {"SIGNALS": 60, "NO_SIGNAL": 81, "DATA_GAP": 1},
                                 "KR/KR_S16": {"NO_SIGNAL": 142},
                                 "KR/KR_VCP": {"NO_SIGNAL": 87, "DATA_GAP": 55},
                                 "US/US_GEN16": {"SIGNALS": 1, "NO_SIGNAL": 140, "DATA_GAP": 1},
                                 "US/US_WAVE": {"NO_SIGNAL": 141, "DATA_GAP": 1}},
    },
    "verdicts": {
        "operational_recovery": {"verdict": "부분 복구",
                                 "verified": ["UP 신선(마지막 봉 08:22 KST)", "US 신선(08:23)",
                                              "추천 자동 회차 5분 주기 128회 정상",
                                              "발송 잠금 3중 유지·발송 0"],
                                 "open": ["KR 11-25 14:05 이후 정체(18.3시간)", "KR VCP DATA_GAP 55회차",
                                          "13.9시간 정지 후 04:00 재개"]},
        "independent_forward": {"verdict": "승격 가능 시장 0",
                                "UP": "GEN3 24h −0.3525%/건, 사전포착 1/219, P78 누적 −0.683%/건(CI 0 배제)",
                                "KR": "확정 청산 0, 신호 66건 전부 데이터 공백",
                                "US": "GEN16 −0.148%/건(35건), WAVE 2건, P1/P2 9건 CI 0 포함"},
        "p78_vs_new_shadow": {
            "p78_window12": {"n": 12, "mean_pct": -0.678, "sum_pct": -8.1366, "ci95": [-1.5435, 0.1874]},
            "p78_window_strict_0400": {"n": 10, "mean_pct": -0.6572, "sum_pct": -6.5718, "ci95": [-1.7022, 0.3878]},
            "p78_all": {"n": 44, "mean_pct": -0.6826, "ci95": [-1.1258, -0.2395]},
            "p1p2_prereg": {"n": 9, "mean_pct": 2.0032, "ci95": [-1.2432, 5.2495],
                            "top1_excluded_mean_pct": 0.9206, "top3_excluded_sum_pct": -4.4302},
            "up_time_gate_prereg3": {"n_pairs": 3, "mean_pct_per_trade": -0.1085},
            "conclusion": "P78은 음수, 신규 사전등록 Shadow는 표본 9건으로 판정 불가(상위 3건 제거 시 음수)"},
    },
    "approvals_pending": [
        "운영 자동 절체 도입(US 2세션·UP 주1회/14일 보존 권고)",
        "UP 즉시 1회 분할 여부(72.1%, 6.8일 여유)",
        "settle_open 만기청산 라벨/실봉 분리(트랙C 보류)",
        "state/archive 중복 백업 정리(동일 383.9MiB 3개, 약 767.8MiB)",
        "backfill 행 tier 표기 분리(과거재생 40건 '매수 검토 가능')",
        "예측 확률·도달시간 필드 실제 저장(현재 상수/미측정)"],
    "verification": {"total": ver["total"], "pass": ver["pass"], "fail": ver["fail"],
                     "path": "research/test_results/verify_p86_track_c_20261126.json"},
}
p = f"{ROOT}/research/evaluation_summaries/gpt_86th_track_c_20261126.json"
os.makedirs(os.path.dirname(p), exist_ok=True)
json.dump(out, open(p + ".tmp", "w"), ensure_ascii=False, indent=1)
os.replace(p + ".tmp", p)
print("→", p, round(os.path.getsize(p) / 1024, 1), "KiB")
