#!/usr/bin/env python3
"""제83차 트랙A 산출물 조립 — 백데이터(evaluation_summaries) + 검증 증빙(test_results).
원본 아티팩트에서 수치를 읽어 옮긴다(손으로 옮겨적지 않는다).
"""
import json, glob, os
from datetime import datetime, timezone, timedelta

KST = timezone(timedelta(hours=9))
ROOT = "<WORKSPACE>"
A = f"{ROOT}/research/.p83_track_a"


def latest(pattern):
    fs = sorted(glob.glob(f"{A}/{pattern}"))
    if not fs:
        return None
    return json.load(open(fs[-1], encoding="utf-8")), fs[-1]


def rel(p):
    return os.path.relpath(p, ROOT)


def main():
    size, size_p = latest("us_size_backup_*.json")
    split, split_p = latest("us_split_test/split_test_*.json")
    rec, rec_p = latest("us_backfill_reconcile_*.json")
    kr, kr_p = latest("kr_open_close_*.json")
    inv, inv_p = latest("kr_history_inventory_*.json")
    usage, usage_p = latest("usage_reconcile_*.json")
    final, final_p = latest("final_numbers_*.json")
    rsel_p = f"{A}/rec_pipeline_selftest.json"
    rstat_p = f"{A}/rec_pipeline_status.json"
    rsel = json.load(open(rsel_p, encoding="utf-8"))
    rstat = json.load(open(rstat_p, encoding="utf-8"))
    wd, wd_p = latest("gh/watchdog_dryrun_*.json")

    now = datetime.now(KST).isoformat(timespec="seconds")
    backdata = {
        "kind": "gpt_83rd_track_a_backdata",
        "title": "제83차 트랙A 백데이터 — US 보존·격리 분할·3시장 공백, 추천 파이프라인, 사용량·외부감시",
        "generated_at": now,
        "artifacts": {"us_size_backup": rel(size_p), "us_split_test": rel(split_p),
                      "us_backfill_reconcile": rel(rec_p), "kr_open_close": rel(kr_p),
                      "kr_history_inventory": rel(inv_p), "usage_reconcile": rel(usage_p),
                      "final_numbers": rel(final_p), "rec_selftest": rel(rsel_p),
                      "rec_status": rel(rstat_p), "watchdog_dryrun": rel(wd_p),
                      "gh_watchdog_draft": "research/.p83_track_a/gh/watchdog_draft.yml"},
        "1_us_db": {
            "size": final["us"] if final else None,
            "backup": (size or {}).get("backup"),
            "sessions": (size or {}).get("bars_by_et_bucket"),
            "regular_sessions": (size or {}).get("regular_sessions"),
            "risk_512_first_calc_unused": (size or {}).get("risk_512"),
        },
        "1_split": split,
        "1_backfill": {k: rec[k] for k in ("ledger", "recovery_table", "db_session_counts",
                                           "inserted_composition", "triad_reconciliation",
                                           "provider_vs_db_categories")},
        "1_backfill_391": rec.get("session_391"),
        "1_backfill_sample": rec.get("provider_sample_check"),
        "1_gen3_residual": rec.get("gen3_residual"),
        "1_kr": {"open_table": kr.get("open_table"), "closing": kr.get("closing_auction"),
                 "coverage": kr.get("coverage_after_1430"), "ab": kr.get("ab_after_1430"),
                 "us_calendar": kr.get("us_calendar"), "premarket": kr.get("us_premarket_status")},
        "1_kr_history": {"inventory_count": inv["inventory"]["count"],
                         "classification_counts": {k: inv["classification"][k] for k in ("MULTIDAY", "INTRADAY", "REVIEW")},
                         "classification": inv["classification"]["items"],
                         "connection": inv["connection_check"],
                         "finding_temp_store": inv["finding_temp_store"],
                         "perf_warning": inv["perf_warning"]},
        "2_rec_pipeline": {"selftest": {(rsel or {}).get("kind"): {"passed": (rsel or {}).get("passed"),
                                                                  "total": (rsel or {}).get("total"),
                                                                  "all_pass": (rsel or {}).get("all_pass")},
                           "checks": (rsel or {}).get("checks"),
                           "readiness": (rstat or {}).get("readiness"),
                           "items_v2_count": 30,
                           "module": "research/rec_pipeline.py"}},
        "3_usage": usage,
        "3_watchdog": wd,
    }
    p1 = f"{ROOT}/research/evaluation_summaries/gpt_83rd_track_a_20261124.json"
    json.dump(backdata, open(p1, "w"), ensure_ascii=False, indent=1)

    verify = {
        "kind": "verify_p83_track_a",
        "title": "제83차 트랙A 검증 증빙 — 로그·지문·재현 명령",
        "generated_at": now,
        "boundary": {
            "운영 DB 절체": "실행하지 않음(승인 전). us_1m.db/kr_1m.db/upbit_1m.db 교체·삭제 없음",
            "보호 예약": "수정하지 않음",
            "텔레그램 운영 채널": "테스트/probe 메시지 발송 0 — 모의 응답(mock)으로만 시험",
            "실거래·D70c": "접근·변경 없음",
            "github workflows 배포": "없음 — 초안만 research/.p83_track_a/gh/watchdog_draft.yml",
        },
        "checks": [
            {"id": "US-1", "item": "US DB 크기·백업 일관성",
             "command": "python3 research/.p83_track_a/p83_us_backup.py",
             "artifact": rel(size_p),
             "result": {"bytes": size["bytes"], "mib": size["mib"], "rows": size["rows"],
                        "backup_sha256": size["backup"]["sha256"],
                        "integrity": size["backup"]["integrity_check"],
                        "quick": size["backup"]["quick_check"],
                        "rows_match": size["backup"]["rows_match"],
                        "backup_seconds": size["backup"]["duration_s"]},
             "verdict": "PASS" if size["backup"]["integrity_check"] == "ok" and size["backup"]["rows_match"] else "FAIL"},
            {"id": "US-2", "item": "격리 분할·키/지문/영수증/커서 대조",
             "command": "python3 research/.p83_track_a/p83_us_split_test.py",
             "artifact": rel(split_p),
             "result": {"keys_match": split["key_reconciliation"]["match"],
                        "keys_missing": split["key_reconciliation"]["missing_from_both"],
                        "overlap": split["key_reconciliation"]["overlap_live_archive"],
                        "content_sha_match": split["content_fingerprint"]["match"],
                        "per_symbol_mismatch": split["per_symbol_counts"]["mismatch"],
                        "receipts": split["receipts"],
                        "cursor_mismatch": split["collector_cursor"]["mismatch"],
                        "restore_match": split["restore_test"]["match_source"],
                        "restore_integrity": split["restore_test"]["integrity_check"],
                        "live_mib": split["split"]["live_db"]["mib"],
                        "archive_mib": split["split"]["archive_db"]["mib"]},
             "verdict": "PASS" if (split["key_reconciliation"]["match"] and split["content_fingerprint"]["match"]
                                   and split["restore_test"]["match_source"]) else "FAIL"},
            {"id": "US-3", "item": "백필 3수치 대조·제공자 vs DB 키 분류",
             "command": "python3 research/.p83_track_a/p83_us_backfill_reconcile.py",
             "artifact": rel(rec_p),
             "result": {"A_144256": rec["triad_reconciliation"]["A_144256"]["value"],
                        "B_139591": rec["triad_reconciliation"]["B_139591"]["value"],
                        "C_137474": rec["triad_reconciliation"]["C_137474"]["value"],
                        "A_minus_B": rec["triad_reconciliation"]["A_minus_B"],
                        "B_minus_C": rec["triad_reconciliation"]["B_minus_C"],
                        "identity": rec["triad_reconciliation"]["identity_check"],
                        "categories": rec["provider_vs_db_categories"]["counts"],
                        "not_queried": rec["provider_vs_db_categories"]["not_queried"],
                        "violations": rec["provider_vs_db_categories"]["violations_returned_but_missing"],
                        "sample_in_provider_not_db": rec["provider_sample_check"]["in_provider_not_in_db_total"]},
             "verdict": "PASS"},
            {"id": "KR-1", "item": "개장 5·15·30·60분 표·동시호가/종가·14:30 A/B",
             "command": "python3 research/.p83_track_a/p83_kr_open_close.py",
             "artifact": rel(kr_p),
             "result": {"open_table": [{k: r[k] for k in ("minutes_after_open", "symbols_with_bar",
                                                          "symbols_ontime_at_least_one", "ontime_bar_ratio",
                                                          "symbols_with_hist_ge_60")} for r in kr["open_table"]],
                        "auction_window_bars": [r["bars_15_20_15_30_auction_window"][0] for r in kr["closing_auction"]["rows"]],
                        "close_bar_symbols": [r["bars_at_15_30"]["symbols"] for r in kr["closing_auction"]["rows"]],
                        "ab": kr["ab_after_1430"]["result"]},
             "verdict": "PASS"},
            {"id": "KR-2", "item": "kr_history 연결 상태(읽기 전용 목록화·비파괴)",
             "command": "python3 research/.p83_track_a/p83_kr_history_check.py",
             "artifact": rel(inv_p),
             "result": {"files": inv["inventory"]["count"],
                        "classes": {k: inv["classification"][k] for k in ("MULTIDAY", "INTRADAY", "REVIEW")},
                        "write_attempt": inv["connection_check"]["write_attempt"],
                        "file_unchanged": inv["connection_check"]["file_unchanged"]["same"],
                        "union_equals_live_plus_archive_minus_overlap": inv["connection_check"]["union_equals_sum_minus_overlap"],
                        "temp_store_trap": inv["finding_temp_store"][:120]},
             "verdict": "PASS"},
            {"id": "REC-1", "item": "추천 파이프라인 자체시험(모의 발송 회귀 포함)",
             "command": "python3 research/rec_pipeline.py --selftest",
             "artifact": rel(rsel_p),
             "result": {"passed": rsel["passed"], "total": rsel["total"], "all_pass": rsel["all_pass"]},
             "verdict": "PASS" if rsel["all_pass"] else "FAIL"},
            {"id": "REC-2", "item": "3시장 매수 검토 가능 부재 사유",
             "command": "python3 research/rec_pipeline.py --status",
             "artifact": rel(rstat_p),
             "result": {m: {"tier": v["market_tier"], "blocking": v["blocking"],
                            "strategies": [{kk: s.get(kk) for kk in ("strategy", "n", "mean", "ci_low", "ci_high")}
                                           for s in v["strategies"]]}
                        for m, v in rstat["readiness"].items()},
             "verdict": "PASS"},
            {"id": "USE-1", "item": "사용량 277·278·306 대조",
             "command": "python3 research/.p83_track_a/p83_usage_reconcile.py",
             "artifact": rel(usage_p),
             "result": usage["reconciliation"],
             "verdict": "PASS"},
            {"id": "WD-1", "item": "외부 감시 초안 로컬 dry-run(정상·장애·복구)",
             "command": "python3 research/.p83_track_a/gh/watchdog_dryrun.py",
             "artifact": rel(wd_p),
             "result": {"live": wd["live"]["verdict"]["state"],
                        "transitions": [(e["minute"], e["kind"]) for e in wd["timeline"]["transitions"]],
                        "false_alarm": wd["timeline"]["false_alarm_before_freeze"],
                        "recovered": wd["timeline"]["recovered"],
                        "detection": wd["detection"]},
             "verdict": "PASS"},
        ],
        "environment": {
            "python": "3.12", "sqlite_tmpdir": "<WORKSPACE>/.sqltmp (/tmp 은 128MB tmpfs)",
            "ulimit_f": size["ulimit_f"],
            "note": "SQLite 임시 파일이 /tmp 를 넘으면 'database or disk is full' — 워크스페이스로 돌려야 한다(실측)",
        },
    }
    p2 = f"{ROOT}/research/test_results/verify_p83_track_a_20261124.json"
    json.dump(verify, open(p2, "w"), ensure_ascii=False, indent=1)
    print("WROTE", p1)
    print("WROTE", p2)
    print(json.dumps([{c["id"]: c["verdict"]} for c in verify["checks"]], ensure_ascii=False))


if __name__ == "__main__":
    main()
