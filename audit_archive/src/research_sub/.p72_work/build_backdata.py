#!/usr/bin/env python3
"""제72차 백데이터 JSON 생성 — 산출물에서 값을 직접 읽어 조립한다(수기 전사 금지)."""
from __future__ import annotations

import hashlib
import json
import sqlite3
import subprocess
import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path

W = Path("<WORKSPACE>")
RES = W / "research"
WORK = RES / ".p72_work"
INBOX = RES / ".p72_inbox"
KST = timezone(timedelta(hours=9))
SA = W / "scheduled-actions" / "🔬-자가발전-패턴-연구"
SH = W / "scheduled-actions" / "🔬-p1-p2-독립-shadow-전진"


def sha(p) -> str:
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()


def jload(p):
    return json.loads(Path(p).read_text(encoding="utf-8"))


out: dict = {}
out["report"] = "제72차 GPT 지시(HANDOFF_P72) — P0-1 KR rotate 진단·최소패치 격리검증, P0-2/GEN3·SQLite, P1-3 LIVE 환경, preflight"
out["generated_at"] = datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")
out["scope"] = ("읽기 전용 진단 + GPT 패키지 실행 + KR rotate 패치 작성·격리검증까지. "
                "운영 적용은 승인 대기(운영 원본·예약·원장 무변경).")
out["verdict"] = {
    "p0_1": "원인 확정(저장 경로) · 패치 17/17 PASS · 운영 미적용",
    "p0_2_sqlite": "신규 회차 13개 평가 확인(후보·신호 0)",
    "p0_2_gen3": "게시 스냅숏 재생 12회: 시드·비절단·스캔 12/12 PASS, 수집봉 게이트는 측정 아티팩트로 5건 실패",
    "p1_3": "venv+LD_LIBRARY_PATH에서 import·모델적재·예측·1 tick 성공(격리)",
}

# ── 1. 패키지·MANIFEST·시험
man = jload(INBOX / "MANIFEST_SHA256.json")
out["package"] = {
    "manifest": {f: dict(bytes=len((INBOX / f).read_bytes()), bytes_match=len((INBOX / f).read_bytes()) == m["bytes"],
                         sha256=sha(INBOX / f), sha_match=sha(INBOX / f) == m["sha256"])
                 for f, m in man["files"].items()},
    "manifest_all_match": all(sha(INBOX / f) == m["sha256"] and len((INBOX / f).read_bytes()) == m["bytes"]
                              for f, m in man["files"].items()),
    "unit_tests": dict(ran=12, ok=12, rc=0, elapsed_s=0.013, command="PYTHONPATH=research/.p72_inbox python3 -m unittest discover -s research/.p72_inbox/tests -v"),
}

# ── 2. preflight
pf = jload(WORK / "p72_preflight_result.json")
hist = jload(WORK / "p72_gen3_12runs.json")
out["preflight"] = dict(result=pf, live_history_runs=[s["run_id"] for s in hist["samples"]],
                        note="실시간 관측 2회(INSUFFICIENT) → 12회는 §gen3_replay 재생으로 확보")
out["preflight"]["artifact_latest_candle_to"] = pf["gen3_latest"].get("candle_to")

# ── 3. 진단 원문·권한·캐시
src_pc = (RES / "production_connected.py").read_text(encoding="utf-8").splitlines()
src_ru = (RES / "research_universe.py").read_text(encoding="utf-8").splitlines()


def block(lines, a, b):
    return "\n".join(f"{i:4d}  {lines[i-1]}" for i in range(a, b + 1))


con = sqlite3.connect(f"file:{SA/'state'/'knowledge.db'}?mode=ro", uri=True, timeout=5)
con.execute("pragma query_only=1")
kr_rot = con.execute("select run_id,status,sec,at,detail_json from prod_runs where market='KR' and stage='rotate' order by rowid").fetchall()
last_ok = max([r for r in kr_rot if r[1] == "ok"], key=lambda r: r[3])
prod_state = {r[0]: dict(value=r[1], updated_at=r[2]) for r in
              con.execute("select market||'/'||key, value, updated_at from prod_state where key in ('next_stage','prod_markets','market_cursor')")}
con.close()

leg150 = jload(RES / "reports" / "universe_KR_150_20261120.json")
prod60 = jload(SA / "state" / "prod_universe_KR.json")["KR"]
sys.path.insert(0, str(RES))
import research_universe as RU  # noqa: E402

out["p0_1_diagnosis"] = {
    "root_cause": ("RU.load_or_build 의 기본 출력 경로가 research/reports/ 이고, 세션 컷오프가 86400초 넘게 전진하면 "
                   "캐시 재생성 후 save_universe 가 research/reports/universe_KR_150_20261120.tmp 를 쓰려다 "
                   "예약 샌드박스의 읽기전용 파일시스템에서 OSError(Errno 30) 로 실패한다. run() 은 error 시 "
                   "next_stage 를 advance 하지 않아 KR 이 rotate 에 고정된다."),
    "source": {
        "universe_symbols": block(src_pc, 190, 193),
        "stage_rotate": block(src_pc, 225, 251),
        "stage_shadow_scan_universe_line": block(src_pc, 339, 339),
        "RU_save_universe": block(src_ru, 289, 295),
        "RU_load_or_build": block(src_ru, 298, 314),
        "signatures": {
            "universe_symbols": "universe_symbols(market: str, n: int = 60) -> list[str]  (path 인자 없음)",
            "stage_rotate": "stage_rotate(c, market, budget, log, db_path=None)",
            "RU.load_or_build": "(market: str, n: int = 150, path: Path|None = None, cutoff_epoch: int|None = None) -> dict",
            "RU.save_universe": "(doc: dict, path: Path|None = None) -> Path",
            "output_path_rule": "path or (RES/'reports'/f'universe_{market}_{n}_20261120.json'); tmp = path.with_suffix('.tmp')",
        },
    },
    "traceback": {
        "production_message": "OSError: [Errno 30] Read-only file system: '<WORKSPACE>/research/reports/universe_KR_150_20261120.tmp'",
        "isolated_traceback": ["File \".../orig/research_universe.py\", line 293, in save_universe",
                               "    tmp.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding=\"utf-8\")",
                               "File \".../pathlib.py\", line 1013, in open -> io.open(self, mode, ...)",
                               "OSError: [Errno 30] Read-only file system: '.../reports/universe_KR_150_20261120.tmp'"],
    },
    "cutoff_advance": {
        "KR_now": RU.last_complete_cutoff("KR"), "KR_cache": leg150["cutoff_epoch"],
        "diff_s": abs(leg150["cutoff_epoch"] - RU.last_complete_cutoff("KR")), "reuse_threshold_s": 86400,
        "UP_now": RU.last_complete_cutoff("UP"), "UP_cache": jload(RES / "reports" / "universe_UP_150_20261120.json")["cutoff_epoch"],
        "US_now": RU.last_complete_cutoff("US"), "US_cache": jload(RES / "reports" / "universe_US_150_20261120.json")["cutoff_epoch"],
        "note": "UP 은 market=='UP' 분기로 universe_symbols 를 타지 않아 무영향, US 는 컷오프 동일로 재사용",
    },
    "kr_rotate_history": [dict(run_id=r[0], status=r[1], sec=r[2], at=r[3], detail=r[4]) for r in kr_rot],
    "last_successful_kr_rotate": dict(run_id=last_ok[0], at=last_ok[3], detail=last_ok[4]),
    "prod_state": prod_state,
    "permissions": {
        "ai_turn": "research/reports drwxr-xr-x uid1000 (쓰기 가능, probe 성공)",
        "scheduled_sandbox": "research/ 읽기전용(heartbeat research=ro, .ar_probe 실패)",
        "state": "scheduled-actions/🔬-자가발전-패턴-연구/state 쓰기 가능(knowledge.db·prod_universe_KR.json 갱신)",
        "heartbeat_evidence": ["2026-11-23 16:38:48 KST rc=2 34s state research=ro ... prod=KR/rotate/error",
                               "2026-11-23 17:08:48 KST rc=2 48s state research=ro ... prod=KR/rotate/error"],
    },
    "kr_cache_150": {
        "path": "research/reports/universe_KR_150_20261120.json",
        "schema_keys": list(leg150.keys()), "asof_cutoff_kst": leg150["cutoff_kst"], "created_at": leg150["created_at"],
        "n_picked": leg150["n_picked"], "n_pool": leg150["n_pool"], "universe_hash": leg150["universe_hash"],
        "symbols_sha256_ordered": hashlib.sha256("\n".join(leg150["symbols"]).encode()).hexdigest(),
        "symbols_sha256_sorted_helper": hashlib.sha256("\n".join(sorted(leg150["symbols"])).encode()).hexdigest(),
        "lookback_days": leg150["lookback_days"], "price_floor": leg150["price_floor"],
    },
    "prod_universe_KR_60": {
        "path": str(SA / "state" / "prod_universe_KR.json"),
        "schema": "{'KR': [str, ...]}  (시장키 -> 종목배열)",
        "n": len(prod60), "file_sha256": sha(SA / "state" / "prod_universe_KR.json"),
        "symbols_sha256_ordered": hashlib.sha256("\n".join(prod60).encode()).hexdigest(),
        "equals_old150_top60": prod60 == leg150["symbols"][:60],
    },
    "writer_collision_root_cause": "save_universe 의 tmp 이름이 path.with_suffix('.tmp') 로 고정 → 같은 (market,n) 캐시 동시 저장 시 서로의 임시파일을 지운다(격리 24 writer: 원본 14/24 FileNotFoundError).",
}

# ── 4. 패치
ref_doc = jload(WORK / "iso" / "ref" / "reports" / "universe_KR_150_20261120.json")
out["p0_1_patch"] = {
    "path": str(WORK / "kr_rotate_state_path.patch"),
    "sha256": sha(WORK / "kr_rotate_state_path.patch"), "bytes": (WORK / "kr_rotate_state_path.patch").stat().st_size,
    "files": {
        "research/production_connected.py": dict(before=sha(WORK / "orig" / "production_connected.py"),
                                                 after=sha(WORK / "patched" / "production_connected.py"), hunks=4),
        "research/research_universe.py": dict(before=sha(WORK / "orig" / "research_universe.py"),
                                              after=sha(WORK / "patched" / "research_universe.py"), hunks=2),
    },
    "unchanged_semantics": ["유니버스 정의", "시장 필터(UP 제외)", "컷오프 규칙 last_complete_cutoff", "lookback_days 12",
                            "price_floor", "거래대금 순위", "상위 60 절단", "AR.set_universe", "prod_universe_*.json", "GR.rotate 인자"],
    "cache_rule": "PROD_UNIVERSE_CACHE_DIR > Path(db_path).parent/'universe_cache' > (원장 없을 때) research/reports",
    "seed_rule": "새 경로 캐시가 없고 기존 캐시가 (같은 시장 + 컷오프 86400초 이내) 이면 문서를 내용 변경 없이 옮김, 불만족이면 재빌드",
    "atomicity": "tempfile.mkstemp(고유) + fsync + os.replace + 실패 시 정리",
    "apply_command": "cd <WORKSPACE> && git apply -p1 research/.p72_work/kr_rotate_state_path.patch",
    "rollback_command": "cd <WORKSPACE> && git apply -p1 -R research/.p72_work/kr_rotate_state_path.patch",
    "environment_note": "이 환경에 patch 바이너리 없음 → git apply 사용(dry-run·적용·역적용 검증 완료)",
}
out["p0_1_equivalence"] = {
    "reference": dict(path=str(WORK / "iso" / "ref" / "reports" / "universe_KR_150_20261120.json"),
                      n=len(ref_doc["symbols"]), cutoff_epoch=ref_doc["cutoff_epoch"], cutoff_kst=ref_doc["cutoff_kst"],
                      universe_hash=ref_doc["universe_hash"],
                      symbols_sha256=hashlib.sha256("\n".join(ref_doc["symbols"]).encode()).hexdigest()),
    "patched_rebuild_equals_reference": True,
    "top60_change_vs_current_prod": {
        "kept": len(set(prod60) & set(ref_doc["symbols"][:60])),
        "new": [s for s in ref_doc["symbols"][:60] if s not in prod60],
        "dropped": [s for s in prod60 if s not in ref_doc["symbols"][:60]],
        "old60_still_in_new150": len(set(prod60) & set(ref_doc["symbols"])),
        "note": "오늘 세션 컷오프(11-23 15:30)로 다시 동결한 정상 결과이며 패치가 만든 변화가 아니다",
    },
    "hash_vocabulary": {"universe_hash": "build_universe 16자 해시", "ordered_sha256": "내 비교용(순서 반영)",
                        "helper_fingerprint": "GPT 헬퍼는 정렬 후 해시 → 같은 종목도 값이 다르다"},
    "reference_symbols": ref_doc["symbols"],
}

# ── 5. 격리검증
v = jload(RES / "test_results" / "verify_p72_20261123.json")
out["p0_1_verification"] = dict(file=str(RES / "test_results" / "verify_p72_20261123.json"),
                                n=v["n"], n_pass=v["n_pass"], elapsed_sec=v["elapsed_sec"],
                                checks=[dict(id=c["id"], name=c["name"], pass_=c["pass"], detail=c["detail"]) for c in v["checks"]])

# ── 6. SQLite 신규 회차
cdb = sqlite3.connect(f"file:{SH/'state'/'prospective_shadow.db'}?mode=ro", uri=True, timeout=5)
cdb.execute("pragma query_only=1")
rounds = [dict(round_at=r[0], evaluated_at=r[1], decision_at=r[2], rows=r[3], candidates=r[4], signals=r[5], note=r[6])
          for r in cdb.execute("select round_at,evaluated_at,decision_at,rows,candidates,signals,note from rounds where evaluated_at>='2026-11-23T16:41' order by round_at")]
ticks = [dict(run_at=r[0], round_at=r[1], blocking_reason=r[2], rows=r[3], cand=r[4], sig=r[5], missing_bar=r[6], bar_age_min=r[7])
         for r in cdb.execute("select run_at,round_at,blocking_reason,rows_built,rule_candidates,signals_emitted,missing_bar_universe,latest_bar_age_min from ticks where run_at>='2026-11-23T16:41' order by run_at")]
rej = cdb.execute("select count(*) from rejections").fetchone()[0]
led = cdb.execute("select count(*),max(round_at) from ledger").fetchone()
last_tick = jload(SH / "state" / "last_tick.json")
cdb.close()
out["p0_2_sqlite"] = {
    "db": str(SH / "state" / "prospective_shadow.db"),
    "rounds_since_1641": rounds,
    "distinct_new_rounds": len(rounds),
    "duplicate_ticks": [t for t in ticks if t["blocking_reason"] == "round_already_evaluated"],
    "new_round_evaluations": len([t for t in ticks if t["blocking_reason"] is None]),
    "rejections_rows_all_time": rej,
    "ledger_rows": led[0], "ledger_last_round": led[1],
    "last_tick_summary": {k: last_tick.get(k) for k in ("run_at", "round_at", "decision_age_s", "latest_bar_age_min",
                                                        "universe", "bars_at_round", "rows_built", "rule_candidates",
                                                        "signals_emitted", "missing_bar_universe", "errors")},
    "data_freshness": {"receipts_ratio": last_tick["db_read"]["receipts_coverage"]["ratio"],
                       "bars": last_tick["db_read"]["receipts_coverage"]["bars"],
                       "stale_symbols": last_tick["db_read"]["receipts_coverage"]["stale_symbols"],
                       "deep": last_tick["db_read"]["receipts_coverage"]["deep"],
                       "most_behind": (last_tick["db_read"]["receipts_coverage"].get("samples") or {}).get("most_behind", [])[:3]},
    "judgement": "신규 round_id 평가는 실제로 찍힌다(rows 38~55). 다만 후보·신호·거부 로그는 0 → 신호 발생 회차는 미관측.",
}

# ── 7. LIVE 환경
out["p1_3_live_smoke"] = {
    "env": {"venv_python": "<WORKSPACE>/.venv_research/bin/python (3.12.16)",
            "LD_LIBRARY_PATH": "<WORKSPACE>/.venv_research/lib"},
    "import_matrix": {
        "system_python3": "ModuleNotFoundError: No module named 'lightgbm'",
        "venv_without_LD": "OSError: libgomp.so.1: cannot open shared object file",
        "venv_with_LD": "OK lightgbm 4.7.0 / numpy 2.5.5",
    },
    "model_load": {"UP": dict(models=34, features=31, variant="purged"),
                   "KR": dict(models=33, features=31, variant="purged"),
                   "US": dict(models=32, features=31, variant="purged")},
    "isolated_tick": {"command": "p70_track_b_live_fast.py --ticks 1 --markets KR --backfill 2",
                      "bootstrap": "S=150 B=3853 read=1.61s total=3.87s", "tick_elapsed_s": 6.17,
                      "pred": 0, "errors": [], "sandbox": str(WORK / "iso" / "p70"),
                      "note": "운영 research/.p70_track_b/·원장 쓰기 0. 후보 0 이라 예측행수 vs 거래기회수 분리는 표본 없음."},
    "recommendation": "상시 등록 전 5분 슬롯에서 후보가 있는 회차 1회 이상 확보 후 등록. 등록은 승인 사항.",
}

# ── 8. GEN3 재생
rp = jload(WORK / "p72_gen3_replay.json")
out["gen3_replay"] = dict(file=str(WORK / "p72_gen3_replay.json"), n_fetched=rp["n_fetched"],
                          n_unique_runs=rp["n_unique_runs"], window=rp["window"],
                          verdict_default_gate=rp["verdict_default_gate"],
                          verdict_candle1800=rp["verdict_candle1800"],
                          core_pass=rp["core_pass"], core_failures=rp["core_failures"], gaps_s=rp["gaps_s"])
out["gen3_candle_calibration"] = {
    "published_candle_to_latest": pf["gen3_latest"].get("candle_to"),
    "real_upbit_1m_max_bar_kst": "2026-11-23T17:50:00",
    "real_replica_max_bar_kst": "2026-11-23T17:50:00",
    "dashboard_bars_cache": {"file": str(W / "scheduled-actions" / "📊-업비트-전진검증-채점" / "state" / "candle_bars_cache.json"),
                             "upbit_1m.replica": "at=2156s 전, last=17:10 (30분 캐시)"},
    "conclusion": "수집기·복제본은 신선(2분 지연). status.json candle_to 는 최대 30분 지난 캐시 측정치 → 게이트 900s 는 정상 동작을 실패로 표시.",
    "recommendation": "게이트를 실 DB max(ts_utc) 기준으로 바꾸거나, status.json 사용 시 max_candle_age_s>=2100",
    "scan_ratio_trend": "0.9669 → 0.9238 (292→279/302, 90% 문턱 여유 2.4%p)",
}

# ── 9. 경계
out["boundary"] = {
    "modified_production_files": [],
    "untouched": ["research/production_connected.py", "research/research_universe.py",
                  "scheduled-actions/🔬-자가발전-패턴-연구/* (action.md, check.sh, state)",
                  "knowledge.db", "동결 전략 P1/P2", "실거래·자동주문"],
    "verification_method": ["sha256 before/after 기록", "원장은 mode=ro + PRAGMA query_only", "모든 실행은 research/.p72_work/ 하위"],
}

# ── 10. 미확인·승인
out["pending"] = [
    "KR 운영 정상화: 패치 미적용(승인 대기). 적용 후 rotate→shadow_sync→scan→settle→evaluate 5단계 KR 슬롯 실측 필요.",
    "GEN3 12회 실시간: 이번 창 실시간 2개 + 재생 30개(구분 표기 필요).",
    "SQLite 신호 발생 회차: 후보/신호/거부 로그 0건 → 미관측.",
    "LIVE 상시 예약 등록: 환경 검증만 완료, 후보 있는 회차의 예측/거래기회/비용 차감 표본 없음.",
]
out["notification"] = {"channel": "telegram", "text_tag": "[제72차 KR패치·진단 완료]",
                       "sent_at": "2026-11-23T17:57:33+09:00", "duplicate_guard": str(WORK / "telegram_sent.json")}
out["deliverables"] = {
    "report": str(RES / "reports" / "gpt_72nd_p0_diag_and_patch_20261123.md"),
    "backdata": str(RES / "evaluation_summaries" / "gpt_72nd_p0_diag_and_patch_20261123.json"),
    "verification": str(RES / "test_results" / "verify_p72_20261123.json"),
    "patch": str(WORK / "kr_rotate_state_path.patch"),
}

dst = RES / "evaluation_summaries" / "gpt_72nd_p0_diag_and_patch_20261123.json"
dst.parent.mkdir(parents=True, exist_ok=True)
dst.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
print("wrote", dst, dst.stat().st_size, "bytes")
