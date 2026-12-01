#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""95차 트랙A 백데이터 생성 — 실행한 실측값을 그대로 옮겨 적는다(수기 숫자 금지)."""
import json, os, subprocess, sqlite3
from datetime import datetime, timezone, timedelta
from pathlib import Path

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
DB = WS / "scheduled-actions" / "🇰🇷-한국주식-패턴-분석" / "state" / "kr_1m.db"
CAP = 536870912
ALERT = 400 * 1024 * 1024
OUT = WS / "research" / "evaluation_summaries" / "gpt_95th_kr_and_research_20261127.json"

split = json.load(open(WS / "research/.p95_kr_split/verify_result.json"))
snap_state = json.load(open(WS / "research/.p95_kr_split/work/state.json"))["snapshot"]
mid = json.load(open(WS / "research/test_results/verify_p95_middle_delete_20261127.json"))
p94 = json.load(open(WS / "research/test_results/verify_p94_rowid_20261127.json"))
probe = json.load(open(WS / "research/evaluation_summaries/p95_research_runkey_20261127.json"))
pub = json.load(open(WS / "tmp/latest_pub.json"))

now_size = DB.stat().st_size
samples = [
    {"at_kst": "2026-11-27 13:51:45", "bytes": 512794624, "pages": 125194, "rows": 3517674, "max_rowid": 3517674},
    {"at_kst": "2026-11-27 13:56:36", "bytes": 513495040, "pages": 125365, "rows": 3522220, "max_rowid": 3522232},
    {"at_kst": "2026-11-27 13:57:26", "bytes": 513568768, "pages": 125383, "rows": 3522728, "max_rowid": 3522728,
     "note": "분할 시험 스냅숏 기준점"},
    {"at_kst": "2026-11-27 14:15:44", "bytes": 517423104, "pages": 126324, "rows": 3547412, "max_rowid": 3547412,
     "note": "파일 mtime 14:11:44"},
    {"at_kst": "2026-11-27 14:24:35", "bytes": now_size, "pages": None, "rows": None, "max_rowid": None},
]
for s in samples:
    s["mib"] = round(s["bytes"] / 1048576, 2)
    s["pct_of_cap"] = round(s["bytes"] / CAP * 100, 2)
    s["remaining_mib"] = round((CAP - s["bytes"]) / 1048576, 2)


def rate(a, b):
    secs = (datetime.strptime(b["at_kst"], "%Y-%m-%d %H:%M:%S")
            - datetime.strptime(a["at_kst"], "%Y-%m-%d %H:%M:%S")).total_seconds()
    db = b["bytes"] - a["bytes"]
    dr = (b["rows"] - a["rows"]) if (a.get("rows") and b.get("rows")) else None
    return {"from": a["at_kst"], "to": b["at_kst"], "seconds": secs,
            "bytes": db, "mib_per_min": round(db / 1048576 / (secs / 60), 3),
            "mib_per_hour": round(db / 1048576 / (secs / 3600), 2),
            "rows": dr, "rows_per_min": (round(dr / (secs / 60), 1) if dr else None),
            "bytes_per_row": (round(db / dr, 1) if dr else None)}


speed = [rate(samples[0], samples[1]), rate(samples[2], samples[3])]
for sp in speed:
    sp["eta_to_cap_kst"] = (datetime.strptime(
        sp["to"], "%Y-%m-%d %H:%M:%S") + timedelta(minutes=(CAP - [s for s in samples if s["at_kst"] == sp["to"]][0]["bytes"]) / 1048576 / sp["mib_per_min"])
        ).strftime("%Y-%m-%d %H:%M")

data = {
    "meta": {
        "task": "handoffs/🗄️-95차-kr용량-연구회전-중간삭제검증",
        "directive": "research/directives/gpt_95th_kr_p91_exit_research_20261127.md 1항·4항 (msg #20250, 13:51 KST)",
        "at_kst": datetime.now(KST).isoformat(timespec="seconds"),
        "boundary": {"live_trading": "변경 0", "auto_order": "변경 0", "frozen_strategy": "변경 0",
                     "live_enabled=false": "유지", "external_telegram": "발송 0",
                     "kr_1m.db 쓰기": "0회(전부 mode=ro·스냅숏 사본)", "다른 트랙 폴더": "수정 0"},
    },
    "capacity": {
        "db": str(DB), "cap_bytes": CAP, "cap_mib": 512.0, "alert_bytes": ALERT,
        "alert_mib": 400.0, "alert_exceeded": True,
        "now": {"bytes": now_size, "mib": round(now_size / 1048576, 2),
                "pct_of_cap": round(now_size / CAP * 100, 2),
                "remaining_mib": round((CAP - now_size) / 1048576, 2)},
        "sidecars": {"wal": (DB.with_name(DB.name + "-wal")).exists(),
                     "shm": (DB.with_name(DB.name + "-shm")).exists(),
                     "journal": (DB.with_name(DB.name + "-journal")).exists()},
        "sqlite": {"journal_mode": "delete", "page_size": 4096, "page_count": 126324,
                   "freelist_count": 0, "auto_vacuum": 0,
                   "note": "freelist 0·auto_vacuum 0 → 삭제·VACUUM 없이는 공간 회수 불가(파일은 줄지 않는다)"},
        "rows": {"count_exact": 3522728, "count_exact_at_kst": "2026-11-27 13:57:26",
                 "note": "13:57:26 실측 COUNT(*)"},
        "samples": samples, "speed": speed,
        "verdict": "상한(512 MiB)까지 16.26 MiB. 실측 증가율 0.20~0.32 MiB/분이면 도달 15:15~15:46 KST — 장마감(15:30) 전후에 걸친다.",
        "collector_guard": "check.sh 에 512MiB 가드 없음(grep 0건) — 초과 시 수집 쓰기가 실패할 수 있다",
    },
    "split_test": {
        "mode": "사본 시험(운영 쓰기 0) — p85 절체 파이프라인 재사용, KEEP_SESSIONS=3",
        "snapshot": {k: snap_state[k] for k in ("path", "seconds", "bytes", "mib", "rows", "symbols",
                                                "receipts", "quick_check", "fingerprint", "sha256")},
        "live_new": {"rows": split["live_n"], "mib": split["live"]["mib"], "symbols": split["live"]["symbols"],
                     "min_kst": split["live"]["min_kst"], "max_kst": split["live"]["max_kst"],
                     "kept_dates": split["live_kept_dates"],
                     "pct_of_cap": round(split["live"]["mib"] / 512 * 100, 2),
                     "headroom_mib": round(512 - split["live"]["mib"], 2)},
        "hist_new": {"rows": split["hist_n"], "mib": split["hist"]["mib"], "symbols": split["hist"]["symbols"],
                     "min_kst": split["hist"]["min_kst"], "max_kst": split["hist"]["max_kst"],
                     "dates": split["hist_dates"]},
        "verify": {k: split[k] for k in ("keys_equal", "overlap", "missing", "extra",
                                         "symbol_count_mismatch", "receipts", "fetch_log",
                                         "quick_check", "live_max_utc", "snap_max_utc", "PASS", "seconds")},
        "runner": {"path": "research/.p95_kr_split/p95_kr_split_run.py",
                   "gate": "장중(09:00~15:35) 자동 중단 + 교체 직전 mtime·크기·보조저널 가드",
                   "steps": "preflight→snap→build→verify→replace(os.replace 2회)→manifest→post",
                   "preserve": "state/archive/kr_1m_precutover_<ts>.db (바이트 보존) + kr_history_manifest.json 등록"},
    },
    "research_runkey": {
        "evidence_file": "research/evaluation_summaries/p95_research_runkey_20261127.json",
        "today_rounds": [{"at": r["started_at"], "status": r["status"], "run_key": r["run_key"],
                          "deferred": r["deferred_steps"]} for r in probe["rounds_today_up"][-6:]],
        "same_run_key_chain_today": [c for c in probe["run_key_chains"] if c["run_key16"] == "cda3f9a88775be4e"],
        "production_budget_stop_then_completed": probe["evidence"]["chains_with_budget_stop_then_completed"][:4],
        "ingest_checkpoint": probe["ingest_checkpoint"],
        "conclusion": ("운영에서 신규 입력→예산중단→다음 회차 평가 완료가 **같은 run_key**로 이어진 실측 사례: "
                       "UP b266f34fa01f2001(11-26 07:38 budget_stop → 09:08 completed 272 → 이후 no_new_data 15회), "
                       "KR 3b40f253fd1722e7(11-24 20:38 → 11-25 04:37 completed), 11-24·11-23에도 동일 패턴. "
                       "오늘은 13:00·13:22 ingest_partial(run_key null) → 13:52 timeout_guard → 14:22 적재 완료 후 "
                       "DEV 서명 동일로 no_new_data(run_key cda3f9a88775be4e 유지)."),
    },
    "rowid_middle_delete": {
        "problem": "중간 rowid DELETE 는 MAX(rowid)·파일 크기·freelist 가 그대로일 수 있어 기존 4개 지표로는 못 잡는다",
        "added_metrics": ["PRAGMA freelist_count 증가", "PRAGMA page_count 감소",
                          "고정 표본 종목 지문(행수·ts합, 검증 상한 ts 이하로 비교 → 신규 봉 오탐 없음)",
                          "파일 헤더 change counter·schema cookie(감사 기록)"],
        "sample": {"keys": 160, "rotate": "04시 검증마다 연중일 % step 으로 구간 회전",
                   "cost": {"spec_seconds": 2.77, "compare_seconds": 0.047, "scan_seconds": 0.067}},
        "tests": {"middle_delete": {"all_pass": mid["all_pass"], "n": len(mid["cases"]),
                                    "cases": [c["case"] for c in mid["cases"]]},
                  "p94_regression": {"all_pass": p94["all_pass"], "n": len(p94["cases"])},
                  "files": ["research/test_p95_middle_delete.py",
                            "research/test_results/verify_p95_middle_delete_20261127.json",
                            "research/test_results/verify_p94_rowid_20261127.json"]},
        "activation": "다음 `--verify-counts`(04시) 부터 표본·트립와이어가 기록되고, 그 뒤 5분 게시 경로에서 검사된다",
    },
    "publication_check": {
        "url": "https://raw.githubusercontent.com/mju1417-max/market-dashboard/main/monitor/latest.json",
        "generated_at": pub.get("generated_at"),
        "kr": pub["research"]["markets"]["kr"].get("candle_count_provenance"),
        "us": pub["research"]["markets"]["us"].get("candle_count_provenance"),
        "upbit": pub["research"]["markets"]["upbit"].get("candle_count_provenance"),
        "candle_count_audit_kr": pub.get("candle_count_audit", {}).get("kr", {}),
        "finding": ("`research.markets.<m>.candle_count_provenance` 에 MAX(rowid) 참고값 라벨 + 정확 COUNT(*) 검증 시각"
                    "(KR 11:49:23·US 11:49:34) 이 실려 있다. 다만 `candle_count_audit.kr.bars_actual` 은 "
                    "'OperationalError: interrupted'(예산 2.56초)로 실패해 그 블록에는 라벨·검증시각이 없고, "
                    "UP 은 COUNT(*) 가 아니라 수집기 SUM(candles_saved) 이다."),
    },
    "files": {
        "new": ["research/.p95_kr_split/p95_kr_split_test.py", "research/.p95_kr_split/p95_kr_split_run.py",
                "research/.p95_kr_split/verify_test.py", "research/.p95_kr_split/verify_result.json",
                "research/p95_rowid_patch.py", "research/test_p95_middle_delete.py",
                "research/p95_research_probe.py",
                "research/evaluation_summaries/p95_research_runkey_20261127.json",
                "research/test_results/verify_p95_middle_delete_20261127.json"],
        "modified": ["research/monitor_research_20261120.py"],
        "backups": sorted(str(p) for p in (WS / "research/backups_95th").glob("*")),
    },
    "limits": [
        "분할 시험은 13:57 스냅숏 기준이다 — 실행 시점 스냅숏으로 다시 build·verify 해야 한다(러너가 자동 수행).",
        "표본 지문은 검증 시점 상한(ts<=max)까지만 검사한다 — 검증 이후 새로 들어온 행의 삭제는 다음 정확 COUNT(*) 에서만 잡힌다.",
        "512 MiB 초과 시 실제 동작(쓰기 실패인지·수집기 중단인지)은 이번에 확인하지 못했다.",
        "오늘 운영 회차에서는 '새 DEV 입력 → 평가 완료'가 발생하지 않아(서명 동일) 그 경로는 11-26 이력으로만 증거가 있다.",
    ],
}
OUT.parent.mkdir(parents=True, exist_ok=True)
OUT.write_text(json.dumps(data, ensure_ascii=False, indent=1), encoding="utf-8")
print(json.dumps(data["capacity"]["speed"], ensure_ascii=False, indent=1))
print("wrote", OUT, OUT.stat().st_size)
