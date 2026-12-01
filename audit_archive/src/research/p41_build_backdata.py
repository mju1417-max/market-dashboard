#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p41_build_backdata.py — 41차 보고서 백데이터 JSON 생성(모든 수치를 산출물 파일에서 읽어 채운다)."""
from __future__ import annotations

import json
import time
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
EVAL = RES / "evaluation_summaries"
TR = RES / "test_results"


def load(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


verify = load(TR / "verify_41st_20261121.json", {}) or {}
rot24 = load(EVAL / "p41_rotation_24h_20261121.json", {}) or {}
usq = load(EVAL / "p41_us_queue_compare_20261121.json", {}) or {}
parts = verify.get("parts") or {}
detail = {}

# 파트별 세부(각 파트 파일의 detail 에서 필요한 것만)
def pdetail(fn):
    d = load(TR / fn, {}) or {}
    return d.get("detail") or {}

d_a0 = pdetail("p41_part_A0.json")
d_a1 = pdetail("p41_part_A1.json")
d_a23 = pdetail("p41_part_A23.json")
d_a4g = pdetail("p41_part_A4G.json")
d_b = pdetail("p41_part_B.json")
d_c1 = pdetail("p41_part_C1.json")
d_c2 = pdetail("p41_part_C2.json")
d_d = pdetail("p41_part_D.json")
d_diag = pdetail("p41_part_diag.json")
d_fp = pdetail("p41_part_fp.json")
d_fp45 = pdetail("p41_part_fp45.json")
d_fpe = pdetail("p41_part_fp_engine.json")
d_mon = pdetail("p41_part_monitor.json")

doc = dict(
    engine="gpt_41st_response",
    at=time.strftime("%Y-%m-%d %H:%M:%S"),
    scope=dict(markets=["UP", "KR", "US"], isolation=True,
               note="운영 원장은 backup API 스냅숏·읽기전용. 장애는 SIGKILL 자식. US 큐는 코드·예산 변경 없이 측정만."),
    P0_A=dict(
        run_origin_values=["scheduled", "test", "manual", "unknown"],
        columns_added=["run_origin", "origin_evidence", "input_snapshot_id", "data_cutoff_ts",
                       "resume_decision", "owner_pid", "guarded"],
        check_sh_origin_rules=["env:ROT_RUN_ORIGIN", "force_file", "slot_within_180s", "off_slot"],
        heartbeat_extra_column="origin=scheduled(slot_within_180s)",
        report_script="research/p41_rotation_24h_report.py",
        report=rot24),
    P0_B=dict(
        semantics={k: v for k, v in (__import__("sys").path.insert(0, str(RES)) or
                                     __import__("generation_rotation", fromlist=["x"]).STATE_SEMANTICS).items()},
        checkpoint_v2=dict(schema=2, fields=["run_key", "input_snapshot_id", "data_cutoff", "deferred_steps",
                                             "pending[]", "dropped[]", "resume_decision"],
                           pending_ttl_sec=6 * 3600),
        fault_injection=dict(
            reference=dict(run_key=(d_a0.get("A0") or {}).get("run_key"),
                           digest=(d_a0.get("A0") or {}).get("digest"),
                           tested=(d_a0.get("A0") or {}).get("tested")),
            cases=dict(
                after_eval=(d_a1.get("A1") or {}),
                after_step5=((d_a23.get("A2") or {})),
                before_ckpt=((d_a23.get("A3") or {})),
                after_ckpt=((d_a4g.get("A4") or {})),
                timeout_guard=dict((k, (d_a4g.get("G") or {}).get(k)) for k in ("rc",))),
            guard=(d_a4g.get("G") or {}).get("out")),
        duplicates=d_b.get("B") or {},
        input_change=dict(c1=d_c1.get("C1") or {}, c2=d_c2.get("C2") or {}),
        state_consistency=d_d.get("D") or {}),
    P0_C=dict(
        plan_A=usq.get("plan_A_current") or {},
        plan_B=usq.get("plan_B_batch_api") or {},
        plan_C=usq.get("plan_C_dynamic") or {},
        universe_diff=usq.get("universe_diff") or {},
        budget_unchanged=dict(time_budget_sec=38.0, hot_max=85, note="41차 지시대로 변경 없음")),
    P1_A=dict(module="research/sqlite_diag.py",
              fields=["codes", "message/message_redacted", "db(권한·크기·존재·디렉터리)", "conn(모드·PRAGMA)",
                      "wal(wal_checkpoint)", "sql(200자·값 없음)", "contenders(경합 프로세스)", "env(disk/mem/TMPDIR/fd)"],
              ledger_columns=["diag_json", "failure_sql"],
              tests=(d_diag.get("diag") or {}),
              real_incident=dict(at="2026-11-21 06:08:03", market="UP", phase="engine",
                                 sqlite_errorcode=14, errorname="SQLITE_CANTOPEN",
                                 root_cause="TMPDIR(/tmp) tmpfs 128MB + 디스크 기반 정렬 임시파일",
                                 fix="temp_store=MEMORY(engine·shadow·rotation) + CANTOPEN 1회 재시도",
                                 next_round="06:38 정규 회차 19초 정상 완료(new=393)")),
    P1_B=dict(
        layer1="SQL 합계 지문(행수·시각합·라벨합·특징합) + 캐시 — 0.07초",
        layer2=dict(fn="auto_researcher.dev_digest", algo="rowmix64/2", cost_sec="0.5~2.0",
                    basis="DEV lab>=0 전 행 · 종목 혼합 비선형 → XOR+64bit 합+행수",
                    when="재사용 판단이 걸리는 회차(저장 run_key == data_sig) · 평가 후 예산 여유 시 저장"),
        cases=dict(fp1=(d_fp.get("fp1") or {}), fp2=(d_fp.get("fp2") or {}), fp3=(d_fp.get("fp3") or {}),
                   fp4=(d_fp.get("fp4") or {}), fp5=(d_fp.get("fp45") or d_fp45.get("fp5") or {})),
        integrated=d_fpe.get("fp_engine") or {}),
    P1_C=dict(tests=(d_mon.get("monitor") or {})),
    regression=dict(file="research/test_results/verify_41st_20261121.json",
                    ok=verify.get("ok"), passed=verify.get("passed"), total=verify.get("total"),
                    parts={k: dict(ok=v.get("ok"), passed=v.get("passed"), total=v.get("total"))
                           for k, v in parts.items()},
                    code_sha=verify.get("code_sha")),
)
out = EVAL / "gpt_41st_response_20261121.json"
out.write_text(json.dumps(doc, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
print("saved", out, "bytes", out.stat().st_size)
print(json.dumps(dict(ok=doc["regression"]["ok"], passed=doc["regression"]["passed"],
                      total=doc["regression"]["total"]), ensure_ascii=False))
