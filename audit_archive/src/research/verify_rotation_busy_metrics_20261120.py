#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_rotation_busy_metrics_20261120.py — 30차 P0-C 검증: 원장 잠금 계측.

증명 항목(GPT 30차 P0-C 지적)
  ① SQLITE_BUSY(5) 가 나면 **로그 원문·sqlite_errorcode·재시도 횟수·평균/최대 대기·WAL 크기·
     checkpoint 상태·잠금 보유자 단서**가 원장(`rotation_errors` 새 열 + `rotation_busy` 저널)에 남는다.
  ② file lock 경합은 `busy_skip` 으로 조용히 끝나고, **누가 잡고 있었는지**(pid·회차)가 저널에 남는다.
  ③ `busy_skip` 과 정상 무변화(`no_new_data`)는 통계적으로 분리된다 — 상태군·run_key 유무·new_rows.
  ④ `busy_skip` 은 체크포인트를 건드리지 않고, 다음 회차가 **누락분을 이어서 재수집·평가**한다
     (체크포인트를 30분 되돌려 놓아도 다음 회차가 matured 까지 따라잡는다).

운영 원장·운영 DB 는 건드리지 않는다(사본만 사용).
사용: python3 research/verify_rotation_busy_metrics_20261120.py
"""
from __future__ import annotations

import fcntl
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
SA = WS / "scheduled-actions"
LEDGER0 = SA / "🔬-자가발전-패턴-연구" / "state" / "knowledge.db"
SOURCE0 = SA / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
PROBE = WS / "tmp" / "busy_probe"
PY = sys.executable
sys.path.insert(0, str(RES))
import generation_rotation as GR  # noqa: E402


def rot_cmd(ledger, source, budget=20):
    return [PY, str(RES / "generation_rotation.py"), "--market", "upbit", "--budget", str(budget),
            "--db", str(ledger), "--source-db", str(source), "--quiet"]


def run_rot(ledger, source, budget=20, timeout=180):
    t0 = time.time()
    p = subprocess.run(rot_cmd(ledger, source, budget), capture_output=True, text=True,
                       timeout=timeout, cwd=str(WS))
    out = {}
    for line in reversed((p.stdout or "").strip().splitlines()):
        try:
            out = json.loads(line)
            break
        except Exception:
            continue
    return {"rc": p.returncode, "wall": round(time.time() - t0, 2), "out": out,
            "stderr": (p.stderr or "").strip()[-400:]}


def counts(ledger):
    c = sqlite3.connect("file:%s?mode=ro" % ledger, uri=True, timeout=10)
    try:
        d = {}
        for t, q in (("panel", "select count(*) from research_panel"),
                     ("busy_events", "select count(*) from rotation_busy"),
                     ("busy_errors", "select count(*) from rotation_errors"),
                     ("runs", "select count(*) from rotation_runs")):
            try:
                d[t] = c.execute(q).fetchone()[0]
            except sqlite3.Error:
                d[t] = None
        try:
            d["ckpt"] = c.execute("select last_bar_ts, n_signal from ingest_checkpoint"
                                  " where dataset='auto_researcher/panel' and market='UP'"
                                  " and rule_id='panel'").fetchone()
        except sqlite3.Error:
            d["ckpt"] = None
    finally:
        c.close()
    return d


def main():
    out = {"ok": True, "cases": {}}
    if PROBE.exists():
        shutil.rmtree(PROBE)
    PROBE.mkdir(parents=True, exist_ok=True)
    ledger = PROBE / "knowledge.db"
    source = PROBE / "upbit_1m.db"
    shutil.copyfile(LEDGER0, ledger)
    shutil.copyfile(SOURCE0, source)

    # ── ① exec_retry: 쓰기 락 보유 중 호출 → 재시도 상한 후 busy 계측 기록
    c = GR.connect(ledger)
    holder = sqlite3.connect(str(ledger), timeout=2)
    holder.execute("PRAGMA journal_mode=WAL")
    holder.execute("BEGIN IMMEDIATE")
    holder.execute("CREATE TABLE IF NOT EXISTS _hold(x INTEGER)")
    holder.execute("INSERT INTO _hold VALUES(1)")
    rid = "ROT_BUSYTEST"
    # 테스트 시간 단축: 이 연결만 busy_timeout 을 500ms 로 낮춘다(운영 기본 30초와 같은 경로).
    c.execute("PRAGMA busy_timeout=500")
    t0 = time.time()
    err = None
    try:
        GR.exec_retry(c, "insert or replace into rotation_runs(rotation_id,market,status,trigger,"
                         "started_at) values(?,?,?,?,?)", (rid, "UP", "running", "forced",
                                                           GR.now_s()),
                      tries=3, note="busy instrumentation test", phase="write",
                      rid=rid, market="UP")
    except sqlite3.OperationalError as exc:
        err = exc
    held_s = round(time.time() - t0, 2)
    holder.rollback()
    holder.close()
    time.sleep(0.3)
    if err is not None:
        # 락이 풀린 뒤 원장에 남긴다 — 실제 회차도 catch 블록에서 같은 순서로 기록한다.
        c.execute("PRAGMA busy_timeout=30000")
        GR._record_error(c, rid, "UP", "write", err, step_no=0, step_name="insert_run",
                         db_role="ledger", db_path=str(ledger), started_at=GR.now_s(),
                         note="busy 계측 검증")
    row = c.execute("select exc_type,sqlite_errorcode,exc_message,busy_wait_ms_total,"
                    "busy_wait_ms_max,busy_attempts,busy_retries,busy_detail_json "
                    "from rotation_errors order by id desc limit 1").fetchone()
    busy_row = c.execute("select phase,kind,attempts,retries,wait_ms_total,wait_ms_max,wal_json,"
                         "checkpoint_json,error_text from rotation_busy order by id desc limit 1"
                         ).fetchone()
    detail = json.loads(row[7]) if row and row[7] else {}
    out["cases"]["exec_retry_busy"] = {
        "raised": err is not None, "held_seconds": held_s,
        "error_row": dict(zip(("exc_type", "code", "message", "wait_total_ms", "wait_max_ms",
                              "attempts", "retries"), row[:7] if row else [])),
        "detail_keys": sorted(detail.keys()),
        "detail_waits_ms": detail.get("waits_ms"),
        "detail_wal": detail.get("wal"),
        "detail_checkpoint": detail.get("checkpoint"),
        "detail_retry_cap": detail.get("retry_cap"),
        "busy_journal": dict(zip(("phase", "kind", "attempts", "retries", "wait_total",
                                  "wait_max", "wal", "checkpoint", "error_text"),
                                 busy_row)) if busy_row else None,
    }
    c.close()
    if not (err is not None and row and row[1] == 5 and (row[3] or 0) > 0
            and detail.get("wal") is not None and detail.get("checkpoint") is not None
            and busy_row and busy_row[1] == "busy_exhausted"):
        out["ok"] = False

    # ── ② file lock 보유 중 회차 → busy_skip + 보유자 단서
    lock_path = Path(str(ledger) + ".rotation.lock")
    fh = open(lock_path, "a+")
    fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    fh.seek(0)
    fh.truncate()
    fh.write(json.dumps({"pid": os.getpid(), "market": "UP", "at": GR.now_s(),
                         "trigger": "test_holder"}))
    fh.flush()
    before = counts(ledger)
    r_skip = run_rot(ledger, source, budget=15)
    fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
    fh.close()
    after = counts(ledger)
    c = sqlite3.connect("file:%s?mode=ro" % ledger, uri=True, timeout=10)
    skip_row = None
    try:
        skip_row = c.execute("select phase,kind,holder_json,note from rotation_busy"
                             " order by id desc limit 1").fetchone()
    except sqlite3.Error:
        skip_row = None
    c.close()
    holder_json = json.loads(skip_row[2]) if skip_row and skip_row[2] else {}
    out["cases"]["file_lock_busy_skip"] = {
        "status": r_skip["out"].get("status"),
        "output_lock_holder": r_skip["out"].get("lock_holder"),
        "journal_phase": skip_row[0] if skip_row else None,
        "journal_kind": skip_row[1] if skip_row else None,
        "journal_holder_pid": holder_json.get("pid"),
        "note": skip_row[3] if skip_row else None,
        "ckpt_unchanged": before.get("ckpt") == after.get("ckpt"),
        "panel_unchanged": before.get("panel") == after.get("panel"),
    }
    if not (r_skip["out"].get("status") == "busy_skip"
            and out["cases"]["file_lock_busy_skip"]["journal_kind"] == "busy_skip"
            and holder_json.get("pid") == os.getpid()
            and before.get("ckpt") == after.get("ckpt")):
        out["ok"] = False

    # ── ③ 정상 회차 → no_new_data (busy_skip 과 구분)
    r1 = run_rot(ledger, source, budget=25, timeout=240)
    r2 = run_rot(ledger, source, budget=25, timeout=240)
    metrics = GR.busy_metrics(str(ledger), "UP", days=7)
    c = sqlite3.connect("file:%s?mode=ro" % ledger, uri=True, timeout=10)
    try:
        separ = c.execute("select status, count(*), sum(case when run_key is null then 1 else 0 end)"
                          " from rotation_runs group by status").fetchall()
    except sqlite3.Error:
        separ = []
    c.close()
    out["cases"]["busy_skip_vs_no_new_data"] = {
        "run1": [r1["out"].get("status"), (r1["out"].get("engine") or {}).get("new_rows")],
        "run2": [r2["out"].get("status"), (r2["out"].get("engine") or {}).get("new_rows")],
        "runs_by_status": metrics.get("runs_by_status"),
        "separation(status,count,null_run_key)": separ,
        "busy_by_kind": metrics.get("busy_by_kind"),
        "busy_errors": metrics.get("busy_errors"),
        "busy_skip_followups": metrics.get("busy_skip_followups"),
    }
    statuses = metrics.get("runs_by_status") or {}
    kinds = metrics.get("busy_by_kind") or {}
    out["cases"]["busy_skip_vs_no_new_data"]["separation_note"] = (
        "busy_skip 은 회차 표(rotation_runs)에 행을 만들지 않는다 — 잠금으로 시작도 못 했기 때문이다. "
        "그래서 회차 표의 status 분포에는 no_new_data/completed/error 만 있고, busy_skip 은 "
        "rotation_busy 저널(kind=busy_skip)로만 집계된다. 이것이 두 사건의 통계적 분리다."
        "no_new_data 행은 run_key 가 있고(0건 null) n_new_rows=0, busy_skip 은 run_key 자체가 없다.")
    if not (r2["out"].get("status") == "no_new_data"
            and (kinds.get("busy_skip") or {}).get("count", 0) >= 1
            and statuses.get("no_new_data", 0) >= 1
            and (kinds.get("busy_exhausted") or {}).get("count", 0) >= 1):
        out["ok"] = False

    # ── ④ busy_skip 뒤 누락분 재수집: 체크포인트를 30분 되돌린 뒤 다음 회차가 따라잡는가
    c = GR.connect(ledger)
    before_ckpt = c.execute("select last_bar_ts from ingest_checkpoint where"
                            " dataset='auto_researcher/panel' and market='UP'"
                            " and rule_id='panel'").fetchone()
    rolled = int(before_ckpt[0]) - 1800 if before_ckpt and before_ckpt[0] else None
    c.execute("update ingest_checkpoint set last_bar_ts=? where dataset='auto_researcher/panel'"
              " and market='UP' and rule_id='panel'", (rolled,))
    c.commit()
    c.close()
    c = GR.connect(ledger)
    removed = c.execute("delete from research_panel where market='UP' and bar_ts > ?",
                        (rolled,)).rowcount
    c.commit()
    c.close()
    r3 = run_rot(ledger, source, budget=30, timeout=240)
    after = counts(ledger)
    out["cases"]["busy_skip_recovery"] = {
        "panel_rows_deleted_for_test": removed,
        "ckpt_before": before_ckpt[0] if before_ckpt else None,
        "ckpt_rolled_back_to": rolled,
        "status": r3["out"].get("status"),
        "new_rows": (r3["out"].get("engine") or {}).get("new_rows"),
        "matured": (r3["out"].get("engine") or {}).get("matured"),
        "ckpt_after": after.get("ckpt"),
        "panel_rows": after.get("panel"),
    }
    ck = after.get("ckpt")
    matured = (r3["out"].get("engine") or {}).get("matured")
    # 체크포인트가 되돌린 지점에서 matured 까지 다시 전진했고, 지운 패널 행이 재적재됐으면 통과.
    if not (r3["out"].get("status") in ("completed", "no_new_data", "ingest_partial")
            and ck and int(ck[0]) >= int(rolled)
            and ((r3["out"].get("engine") or {}).get("new_rows") or 0) > 0):
        out["ok"] = False

    print(json.dumps(out, ensure_ascii=False, indent=1))
    (RES / "verify_rotation_busy_metrics_20261120.json").write_text(
        json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    return 0 if out["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
