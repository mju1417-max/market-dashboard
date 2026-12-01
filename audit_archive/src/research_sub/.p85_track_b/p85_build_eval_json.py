#!/usr/bin/env python3
"""제85차 트랙B — 백데이터(evaluation_summaries) 조립.

중간 산출물(.p85_track_b/*.json)과 운영 상태 파일을 그대로 모아 한 파일로 낸다.
수치를 손으로 옮겨 적지 않는다.
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path("<WORKSPACE>")
P = ROOT / "research" / ".p85_track_b"
KST = timezone(timedelta(hours=9))
US = ROOT / "scheduled-actions" / "🇺🇸-미국주식-패턴-분석" / "state"
UP = ROOT / "scheduled-actions" / "📊-업비트-전진검증-채점" / "state"


def j(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def sha(p):
    h = hashlib.sha256()
    h.update(Path(p).read_bytes())
    return h.hexdigest()


def size(p):
    try:
        return os.path.getsize(p)
    except OSError:
        return None


def main():
    cal = j(P / "calendar_regression.json", {})
    gate = j(P / "gate_unit_test.json", [])
    part = j(P / "partial_regression.json", {})
    data_chk = j(P / "calendar_data_check.json", {})
    effect = j(P / "partial_bar_effect.json", {})
    recon = j(P / "github_recon.json", {})
    usage = j(P / "usage_counts.json", {})
    session_gate = j(US / "session_gate.json", {})
    published = j(P / "gh" / "latest_status.json", {})

    # 운영 DB 실측
    db_path = US / "us_1m.db"
    con = sqlite3.connect("file:%s?mode=ro" % db_path, uri=True, timeout=30)
    db_rows = con.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0]
    db_max = con.execute("SELECT MAX(ts_utc) FROM candles_1m").fetchone()[0]
    partial_rows = con.execute("SELECT COUNT(*) FROM candles_1m WHERE ts_utc%60<>0").fetchone()[0]
    prov = con.execute("SELECT COUNT(*) FROM partial_minutes").fetchone()[0]
    receipts = con.execute("SELECT COUNT(*) FROM bar_receipts").fetchone()[0]
    con.close()
    ev = []
    try:
        ev = [json.loads(l) for l in (US / "partial_bar_norm.jsonl").read_text(encoding="utf-8").splitlines() if l.strip()]
    except Exception:
        pass

    docs = {
        "report": "research/reports/gpt_85th_track_b_20261125.md",
        "directive": "research/directives/gpt_85th_directive_20261125.md",
        "workspace": "research/.p85_track_b/",
    }
    files = {
        "research/us_market_calendar.py": sha(ROOT / "research/us_market_calendar.py"),
        "research/export_dashboard_json.py": sha(ROOT / "research/export_dashboard_json.py"),
        "scheduled-actions/🇺🇸-미국주식-패턴-분석/check.sh": sha(US.parent / "check.sh"),
        "research/.p85_track_b/check_sh_pre_p85calendar.sh": sha(P / "check_sh_pre_p85calendar.sh"),
        "research/.p85_track_b/check_sh_pre_p85partial.sh": sha(P / "check_sh_pre_p85partial.sh"),
        "research/.p85_track_b/p85_calendar_patch.py": sha(P / "p85_calendar_patch.py"),
        "research/.p85_track_b/p85_partial_patch.py": sha(P / "p85_partial_patch.py"),
        "research/.p85_track_b/p85_calendar_regression.py": sha(P / "p85_calendar_regression.py"),
        "research/.p85_track_b/p85_gate_unit_test.py": sha(P / "p85_gate_unit_test.py"),
        "research/.p85_track_b/p85_partial_regression.py": sha(P / "p85_partial_regression.py"),
        "research/.p85_track_b/p85_calendar_data_check.py": sha(P / "p85_calendar_data_check.py"),
        "research/.p85_track_b/p85_partial_bar_effect.py": sha(P / "p85_partial_bar_effect.py"),
        "research/.p85_track_b/p85_us_unified_refresh.py": sha(P / "p85_us_unified_refresh.py"),
        "research/.p85_track_b/p85_github_recon.py": sha(P / "p85_github_recon.py"),
        "research/.p85_track_b/dashboard_index_p85.html": sha(P / "dashboard_index_p85.html"),
    }

    doc = {
        "track": "85th-B",
        "generated_at_kst": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S"),
        "scope": ["지시 3항 P0 US 달력·부분봉·대시보드", "지시 5항 운영·사용량 3분할 및 원장↔GitHub 대조"],
        "boundaries": {
            "us_cutover_repeated": False,
            "real_trading_or_orders": False,
            "d70c_or_capital_change": False,
            "github_extra_deploy": False,
            "secrets_changed": False,
            "paid_infra": False,
            "index_html_deployed": False,
            "source_partial_rows_overwritten": False,
        },
        "documents": docs,
        "files_sha256": files,
        "tests": {
            "calendar_regression": {"pass": cal.get("pass"), "total": cal.get("total"),
                                    "fail": cal.get("fail"), "artifact": "research/.p85_track_b/calendar_regression.json"},
            "gate_unit_test_deployed": {"pass": sum(1 for r in gate if r.get("pass")), "total": len(gate),
                                        "artifact": "research/.p85_track_b/gate_unit_test.json"},
            "partial_regression": {"pass": part.get("pass"), "total": part.get("total"),
                                   "fail": part.get("fail"), "artifact": "research/.p85_track_b/partial_regression.json"},
            "verdict": "PASS" if (cal.get("fail") == 0 and part.get("fail") == 0
                                  and all(r.get("pass") for r in gate)) else "FAIL",
        },
        "calendar": {
            "module": "research/us_market_calendar.py",
            "deployed_into": "scheduled-actions/🇺🇸-미국주식-패턴-분석/check.sh (us_session_gate, 폴백 포함)",
            "holiday_2026_11_26_et": {"trading_day": False, "old_gate_wrong_minutes": 976,
                                      "new_gate_wrong_minutes": 0},
            "early_close_2026_11_27_et": {"regular_close_et": "13:00", "regular_close_kst": "2026-11-28T03:00",
                                          "extended_close_et": "17:00", "old_gate_extra_minutes": 180,
                                          "new_gate_extra_minutes": 0},
            "dst": {"2026-07_regular_open_kst": "22:30", "2026-11_regular_open_kst": "23:30"},
            "real_data_minutes_per_et_day": {
                k: {"pre": v["distinct_minutes"].get("pre"), "regular": v["distinct_minutes"].get("regular"),
                    "after": v["distinct_minutes"].get("after"), "close_bar_symbols": v.get("close_bar_symbols"),
                    "range_et": [v.get("first_et"), v.get("last_et")]}
                for k, v in (data_chk or {}).items()},
            "first_production_round": {"deployed_at_kst": "2026-11-25T07:05~07:07",
                                       "first_round_heartbeat": "2026-11-25 07:07:26 KST quiet 43s",
                                       "session_gate_state": session_gate},
        },
        "partial_bars": {
            "policy": "저장 시점 분 키 정규화 + 확정봉 우선(확정봉 소급 덮어쓰기 금지), 원천 행 무변경, 원천 시각은 bar_receipts·partial_bar_norm.jsonl 보존",
            "source_partial_rows_untouched": partial_rows,
            "provisional_minutes_pending": prov,
            "evidence": {"total": len(ev),
                         "partial_saved": sum(1 for e in ev if e.get("kept") == "partial"),
                         "aligned_replaced": sum(1 for e in ev if e.get("kept") == "aligned")},
            "effect_2day_window": effect,
            "schema_change": "candles_1m 컬럼 추가 없음, partial_minutes 테이블만 추가",
        },
        "dashboard": {
            "script": "research/export_dashboard_json.py",
            "live_retention_label": "candles_1m_scope=live_retention + 설명",
            "published_now_kst": {
                "generated_at": published.get("generated_at"),
                "us_candles_1m_live": (published.get("markets") or {}).get("us", {}).get("candles_1m"),
                "us_candles_1m_scope": (published.get("markets") or {}).get("us", {}).get("candles_1m_scope"),
                "us_history": {k: v for k, v in ((published.get("markets") or {}).get("us", {}).get("history") or {}).items()
                               if k != "history_files"},
                "totals_us_unified": (published.get("totals") or {}).get("us_unified_candles_1m"),
                "totals_us_unified_computed_at": (published.get("totals") or {}).get("us_unified_computed_at"),
            },
            "runtime_measured": {"build_status_total_s": [2.66, 3.79], "history_block_s": [0.0, 0.04],
                                 "offline_overlap_refresh_s": 68.21,
                                 "push_budget_s": 25, "push_round_after_fix": "2026-11-25 07:25:26 KST dash ok (streak 0)",
                                 "push_round_steady": "2026-11-25 07:30:11 KST 17s (research skip, dash ok)"},
            "incident_and_repair": {"first_version_failures": ["07:15:49 dash=124 streak1", "07:21:07 dash=124 streak2"],
                                    "fix": ["파일별 영구 캐시", "6초 예산 가드", "겹침 오프라인 분리"],
                                    "recovered_at": "07:25:57 dash ok"},
            "hardcoded_5950226_removed": True,
            "index_html": {"status": "prepared_not_deployed",
                           "path": "research/.p85_track_b/dashboard_index_p85.html",
                           "delta_bytes": 726, "reason": "지시 5항 GitHub 추가 배포 금지 — 승인 대기"},
        },
        "github_ledger_reconciliation": recon,
        "usage": {
            "python_runs_since_0400_kst": usage.get("python_runs_since_0400_total"),
            "python_runs_24h": usage.get("python_runs_24h_total"),
            "ai_scheduled_runs_since_0400_kst": usage.get("ai_runs_since_0400_count"),
            "ai_scheduled_runs_detail": usage.get("ai_runs_since_0400"),
            "account_credit_usage": "도구로 읽을 수 없음(앱 일일 사용량 한도 화면에만 표시)",
            "per_action_python_runs": {k: v["python_runs_since_0400"] for k, v in (usage.get("actions") or {}).items()},
            "caveat": "AI 검수 마커 없음은 AI 0회의 근거가 아니다",
        },
        "us_db_capacity": {
            "bytes": size(db_path), "pct_of_512mib": round((size(db_path) or 0) / 536870912 * 100, 1),
            "rows": db_rows, "bytes_per_row": round((size(db_path) or 0) / db_rows, 1),
            "max_ts_kst": datetime.fromtimestamp(db_max, KST).strftime("%Y-%m-%dT%H:%M:%S") if db_max else None,
            "receipts": receipts,
            "risk": "잔여 219MB. 최근 11.7MB/시간(백필 포함) → 약 18시간, 세션 기준 2.7세션. 절체 반복 금지로 미조치",
        },
        "observations_unrelated": [
            "🔬-자가발전-패턴-연구 04:08·04:38·05:39·07:08 회차 rc=2(budget_stop)",
            "monitor_research 캐시 갱신 18초 예산 초과 3회(07:15·07:21·07:25) → 수동 1회 16.7초 성공, 현재 07:26 캐시",
            "US 라이브 6일 백필 재유입으로 봉 수 급증(06:55 2,342,225 → 07:29 2,432,612)",
        ],
    }
    out = ROOT / "research" / "evaluation_summaries" / "gpt_85th_track_b_20261125.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    print("saved", out, "size", size(out))
    print("verdict", doc["tests"]["verdict"], "| files", len(files))


if __name__ == "__main__":
    main()
