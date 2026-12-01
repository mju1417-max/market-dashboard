#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""94차 #20171 — 보고서 백데이터(JSON) 조립.

원천에서 직접 읽어 넣는다(손으로 숫자를 옮겨 적지 않는다):
  · P91: research/p91_shadow_latest.json (집계기 산출)
  · 연구 회전: 격리 사본 테스트 로그(tmp/rot94/*.json) + 운영 원장 최근 회차(knowledge.db, mode=ro)
  · rowid/캐시: research/test_results/verify_p94_rowid_20261127.json + mr_db_facts_verify.json 상태
"""
import json
import os
import sqlite3
from pathlib import Path

WS = Path("<WORKSPACE>")
OUT = WS / "research" / "evaluation_summaries" / "gpt_94th_p91_research_rowid_20261127.json"
KDB = WS / "scheduled-actions" / "🔬-자가발전-패턴-연구" / "state" / "knowledge.db"


def j(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def rot_runs(n=8):
    out = []
    try:
        con = sqlite3.connect("file:%s?mode=ro" % KDB, uri=True)
        con.row_factory = sqlite3.Row
        for r in con.execute("select rotation_id,status,run_status,checkpoint_status,deferred_steps,"
                             "run_key,tested,passed,started_at,sec,note from rotation_runs "
                             "order by started_at desc limit ?", (n,)):
            d = dict(r)
            d["note"] = (d.get("note") or "")[:160]
            out.append(d)
        con.close()
    except Exception as exc:
        out = [{"error": "%s: %s" % (type(exc).__name__, exc)}]
    return out


p91 = j(WS / "research" / "p91_shadow_latest.json", {}) or {}
rowid_test = j(WS / "research" / "test_results" / "verify_p94_rowid_20261127.json", {}) or {}


def rot_case(name, path, extra=None):
    d = j(path, {}) or {}
    e = d.get("engine") or {}
    return dict(case=name, status=d.get("status"), stop_reason=d.get("stop_reason"),
                eval_pending=d.get("eval_pending"), deferred_steps=d.get("deferred_steps"),
                tested=d.get("tested"), passed=d.get("passed"),
                engine={k: e.get(k) for k in ("status", "new_rows", "sec", "sec_ingest", "sec_eval",
                                              "run_key", "eval_gate", "note")},
                resume_decision=(d.get("resume_decision") or {}).get("decision"),
                checkpoint_status=d.get("checkpoint_status"), sec=d.get("sec"),
                probe=(extra or {}))


seq = {}
for f in sorted((WS / "tmp" / "rot94").glob("seq_*.json")):
    key = f.stem.replace("seq_", "")
    d = j(f, {}) or {}
    e = d.get("engine") or {}
    seq[key] = dict(status=d.get("status"), stop_reason=d.get("stop_reason"), tested=d.get("tested"),
                    passed=d.get("passed"), deferred=d.get("deferred_steps"),
                    eval_gate=e.get("eval_gate"), sec=d.get("sec"))

doc = dict(
    schema="gpt_94th_backdata/1.0",
    generated_at=p91.get("generated_at"),
    task="94차 #20171 1~3항 (P91 대조·연구 체크포인트·rowid 무효화)",
    source_directive="research/directives/gpt_94th_p91_and_40trades_20261127.md",
    p91_shadow=dict(
        rule_id=p91.get("rule_id"),
        separation=p91.get("separation"),
        counts=p91.get("counts"),
        timing=p91.get("timing"),
        rule_arm=p91.get("rule_arm"),
        achievable_arm=p91.get("achievable_arm"),
        criteria=p91.get("criteria"),
        by_day=p91.get("by_day"),
        replay_reference=p91.get("replay_reference"),
        signal_rows=p91.get("rows"),
        file="research/p91_shadow_latest.json",
        published=dict(public_section="monitor/latest.json → p91_shadow",
                       report_block="research/reports/gpt_94th_p91_research_rowid_20261127.md 1절 / 04시 보고 p91_blocks.p91_shadow_block"),
    ),
    research_rotation=dict(
        problem=("예산 게이트가 DEV 서명 계산보다 앞에 있어 재평가가 불필요한 회차도 budget_stop 으로 남았고, "
                 "예산 중단 회차는 run_key 를 남기지 않아 재개 연결이 없었으며, timeout_guard 가 체크포인트를 "
                 "run_key=null 로 덮었다. 그 결과 운영 하트비트에서 budget_stop↔no_new_data 교대, tested 30시간 0."),
        changes=[
            "research/auto_researcher.py: dev_sig_of() 를 MIN_EVAL_SEC 게이트 앞으로 이동 + research_meta 캐시"
            "(DEV 구간에 새 행이 없을 때만 재사용) + budget_stop 시 run_key·input_snapshot_id·eval_gate 기록"
            " + publish_rotation_progress() 로 진행 중 rotation_runs 행에 run_key 선기록.",
            "research/generation_rotation.py: pending_eval 판정, 4단계(평가) deferred, ⑤~⑧ eval_pending 시 deferred,"
            " stop_reason(completed·no_new_data·budget_stop_eval_pending·timeout_guard) 분리, timeout_guard 가"
            " 체크포인트 run_key·엔진 요약 보존(run_key_source), 이전 회차 값이 이번 엔진 결과를 덮지 않게 수정.",
            "scheduled-actions/🔬-자가발전-패턴-연구/check.sh: 평가 우선 판정을 eval_pending/4단계 deferred 기준으로,"
            " 하트비트에 stop=/eval= 추가. action.md: 동작·검증 기록.",
        ],
        isolated_test=dict(
            note="운영 원장 사본(tmp/rot94) + 격리 상태 디렉터리에서 실행. 운영 knowledge.db 는 쓰기 0(읽기만).",
            sequence=seq,
            run_budget_stop=rot_case("새 입력 + 예산 4/22초", WS / "tmp" / "rot94" / "run3.json"),
            run_completed=rot_case("같은 입력 + 예산 38/50초", WS / "tmp" / "rot94" / "run6.json"),
            run_same_no_new=rot_case("같은 입력 + 예산 30/40초", WS / "tmp" / "rot94" / "run4.json"),
            emergency_guard=dict(
                stop_reason="timeout_guard", run_key_preserved="b266f34fa01f2001",
                run_key_source="prev_checkpoint",
                note="감시자 단위 호출로 체크포인트가 run_key 를 잃지 않는 것 확인"),
        ),
        production_recent_runs=rot_runs(8),
        check_test_in_real_env=dict(
            command="scheduled-action check scheduled-actions/🔬-자가발전-패턴-연구",
            outcome="quiet", exit_code=1,
            round=dict(at="2026-11-27 13:01:34 KST", status="ingest_partial", new_rows=96,
                       engine_sec=37.58, stop_reason="ingest_partial", eval_gate="ingest_partial",
                       note="새 필드(stop=·eval=)가 운영 하트비트에 처음 기록됐고 timeout_guard 없이 JSON 으로 끝났다")),
        production_note=("운영 원장은 이번 작업에서 이 검증 회차 1회만 돌았다(30분 예약 회차는 다음부터 새 코드)."),
    ),
    rowid_and_cache=dict(
        changes=[
            "research/monitor_research_20261120.py: _db_identity()·_identity_change()·_invalidate_dbfacts() 추가 —"
            " inode/device 변경(DB 교체)·파일 크기 감소(삭제·VACUUM·분할)·rowid 감소·mtime 역행 시 기존 검증값 자동 무효화"
            "(invalidated_at·invalidate_reason·invalidated_snapshot 보존).",
            "MAX(rowid) 는 candle_count_label='빠른 참고값' 로 표기, 정확 COUNT(*) 는 검증 시각(candle_count_verified_at)과 함께.",
            "verify_counts(invoked_by=...) — 검증 호출 경로·publish_path=false 를 기록. 5분 경로(check.sh ⓪ --refresh)는"
            " 이 함수를 부르지 않음(호출 지점: 04시 action.md `--verify-counts`).",
            "mark_refresh_attempt/ok/fail + cache_health() — 갱신 실패(예외·timeout 강제종료) 시 last_error·last_failed_at·"
            "stale_age_sec·attempt_unfinished·consecutive_failures 를 상태(mr_refresh_state.json)와 게시(mr_refresh_state →"
            " monitor/latest.json research_cache_health)에 남긴다.",
            "research/collab_ledger.py: monitor/latest.json 에 research_cache_health(라이브 계산) 추가.",
        ],
        tests=rowid_test,
        production_state=dict(
            verify_file="scheduled-actions/📊-업비트-전진검증-채점/state/mr_db_facts_verify.json",
            refresh_state="scheduled-actions/📊-업비트-전진검증-채점/state/mr_refresh_state.json",
            last_refresh=j(WS / "scheduled-actions" / "📊-업비트-전진검증-채점" / "state" / "mr_refresh_state.json", {}),
        ),
        path_check=dict(
            five_minute_path_calls_verify=False,
            evidence="grep verify-counts scheduled-actions/📊-업비트-전진검증-채점/check.sh → 0건; "
                     "04시 action.md 165행에서만 호출",
        ),
    ),
    files_changed=[
        "research/p91_shadow_report.py (신규)", "research/p91_shadow_latest.json (신규)",
        "research/p91_blocks.py (+p91_shadow_block)", "research/daily_report_generator.py (블록 등록 1줄)",
        "research/collab_ledger.py (+p91_shadow 섹션, +research_cache_health)",
        "research/auto_researcher.py", "research/generation_rotation.py",
        "research/monitor_research_20261120.py",
        "scheduled-actions/🔬-자가발전-패턴-연구/check.sh", "scheduled-actions/🔬-자가발전-패턴-연구/action.md",
        "scheduled-actions/🌅-매일-04시-종합-성과-리뷰-보고서/action.md",
        "research/test_p94_rowid_invalidation.py (신규)", "research/backups_94th_p91/ (수정 전·후 사본)",
        "research/backup_94th_p91.py / backup_94th_p91_b.py (역치환 백업 스크립트)",
    ],
    boundaries=dict(live_enabled=False, live_orders=0, external_messages_created=0,
                    frozen_strategies_untouched=True, scan_coverage_action_untouched=True,
                    kr_action_untouched=True,
                    note=("실거래·자동주문·동결 전략·발송 잠금 변경 0, 외부 발송 0. "
                          "📉-스캔-커버리지-감시·🇰🇷-한국주식-패턴-분석 폴더 수정 0.")),
    unverified=[
        "운영 30분 회전이 새 코드로 도는 것은 다음 예약 회차부터 — 이번 보고 시점의 운영 로그는 아직 구 코드 회차.",
        "00:00 UTC 이후 US 세션·VACUUM/분할 같은 실제 DB 교체 사건은 이번 작업 중 발생하지 않아, 무효화는 합성 케이스로만 검증.",
        "P91 표본 15건·일 1블록 — 사전 기준(200건·10블록)에 미달해 성과 판정 아님.",
    ],
)

OUT.parent.mkdir(parents=True, exist_ok=True)
OUT.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
print("wrote", OUT, "bytes", OUT.stat().st_size)
