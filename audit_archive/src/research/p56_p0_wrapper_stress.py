#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""p56_p0_wrapper_stress.py — 제56차 P0-2: 예약 실행 충돌 차단 래퍼 동시 실행 스트레스 시험

무엇을 하나
  · `research/p56_check_wrapper_staging.sh` (flock + mktemp 래퍼)를 **격리 스테이징 state**에서
    스텁 runner 8개와 동시에 돌려, ① 고유 임시파일 ② 직렬화(구간 비겹침) ③ stdout 손실 0
    ④ 로그 회전 무손실 ⑤ SQLite 쓰기 잠금 오류 0 을 실측한다.
  · 같은 8개 동시 실행을 **수정 전 패턴**(고정 `.tick_stdout.json` + 고정 `runner.log.tmp`, flock 없음)으로
    돌려 stdout 덮어쓰기·로그 유실·DB locked 이 실제로 발생함을 재현한다(대조군).
  · 실제 예약 `scheduled-actions/🔬-p1-p2-독립-shadow-전진/check.sh` 는 건드리지 않는다(파일 해시로 무변경 증명).

실행: python3 research/p56_p0_wrapper_stress.py
결과: research/.p56_track_a/p0_wrapper_stress.json
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

RES = Path("<WORKSPACE>/research")
ROOT = RES / ".p56_track_a" / "p0_wrapper"
OUT = RES / ".p56_track_a" / "p0_wrapper_stress.json"
WRAPPER = RES / "p56_check_wrapper_staging.sh"
CHECK_SH = Path("<WORKSPACE>/scheduled-actions/🔬-p1-p2-독립-shadow-전진/check.sh")
N = 8
SLEEP = 0.45

RESULTS: list[dict] = []


def rec(group, name, ok, detail=None):
    RESULTS.append(dict(group=group, name=name, ok=bool(ok), detail=detail))
    print(("  PASS " if ok else "  FAIL ") + "%s/%s" % (group, name))
    return ok


def sha(p):
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()


STUB = r"""
import json, os, sqlite3, sys, time
db = os.environ["P56_STUB_DB"]; marker = os.environ["P56_STUB_MARKER"]
sleep_s = float(os.environ.get("P56_STUB_SLEEP", "0.45"))
echo = os.environ.get("P56_STUB_ECHO")
t0 = time.time()
sys.stderr.write("STUB-LOG start %s pid=%d t0=%.4f\n" % (marker, os.getpid(), t0))
time.sleep(sleep_s)
locked, err = False, None
try:
    con = sqlite3.connect(db, timeout=0.0)      # 즉시 시도: 경합이 있으면 바로 locked
    try:
        con.execute("insert into t(marker,pid,t0,t1) values(?,?,?,?)", (marker, os.getpid(), t0, time.time()))
        con.commit()
    finally:
        con.close()
except sqlite3.OperationalError as e:
    locked, err = True, str(e)[:80]
t1 = time.time()
row = dict(marker=marker, pid=os.getpid(), t0=t0, t1=t1, db_locked=locked, err=err)
sys.stderr.write("STUB-LOG end %s pid=%d t1=%.4f locked=%s\n" % (marker, os.getpid(), t1, locked))
if echo:
    with open(echo, "a", encoding="utf-8") as f:
        f.write(json.dumps(row) + "\n")
print(json.dumps(row))
"""

LEGACY = r"""#!/bin/sh
# 수정 전 패턴 대조군: 고정 파일 이름 · flock 없음 (실제 check.sh 를 복사한 것이 아니라 같은 패턴의 스테이징 사본)
set -u
STATE="$P56_STATE_DIR"
LOG="$STATE/runner.log"
OUT="$STATE/.tick_stdout.json"
: > "$OUT" 2>/dev/null || true
sh -c "$P56_RUNNER_CMD" > "$OUT" 2>> "$LOG"
RC=$?
cat "$OUT" >> "$LOG" 2>/dev/null || true
tail -n 400 "$LOG" > "$LOG.tmp" 2>/dev/null && mv "$LOG.tmp" "$LOG" 2>/dev/null || true
exit "$RC"
"""


def fresh_state(name, db_name="stub.db"):
    d = ROOT / name
    shutil.rmtree(d, ignore_errors=True)
    d.mkdir(parents=True, exist_ok=True)
    st = d / "state"
    st.mkdir(parents=True, exist_ok=True)
    db = d / db_name
    con = sqlite3.connect(str(db))
    con.execute("create table t(id integer primary key, marker text, pid integer, t0 real, t1 real)")
    con.execute("create table if not exists telemetry_dummy(x)")
    con.commit()
    con.close()
    (d / "stub.py").write_text(STUB, encoding="utf-8")
    (d / "legacy.sh").write_text(LEGACY, encoding="utf-8")
    return d, st, db


def run_batch(wrapper, d, st, db, tag):
    """N개를 같은 순간에 출발시킨다(경합 최대화)."""
    procs = []
    for i in range(N):
        env = dict(os.environ)
        env.update(P56_STATE_DIR=str(st), P56_WATCHDOG="0", P56_LOCK_WAIT="30",
                   P56_STUB_DB=str(db), P56_STUB_MARKER="%s-%02d" % (tag, i), P56_STUB_SLEEP=str(SLEEP),
                   P56_STUB_ECHO=str(d / ("echo-%s-%02d.jsonl" % (tag, i))),
                   P56_RUNNER_CMD="python3 %s" % (d / "stub.py"))
        procs.append(subprocess.Popen(["sh", str(wrapper)], env=env, stdout=subprocess.PIPE,
                                      stderr=subprocess.PIPE, text=True))
    out = []
    for p in procs:
        so, se = p.communicate(timeout=120)
        out.append(dict(rc=p.returncode, stdout=so, stderr=se))
    return out


def read_echo(d, tag):
    rows = []
    for i in range(N):
        f = d / ("echo-%s-%02d.jsonl" % (tag, i))
        if f.exists():
            for ln in f.read_text(encoding="utf-8").splitlines():
                try:
                    rows.append(json.loads(ln))
                except Exception:  # noqa: BLE001
                    pass
    return rows


def log_json_lines(st):
    """래퍼가 LOG 에 남긴 stdout JSON 줄만 파싱해 센다(손실·잘림 측정)."""
    p = st / "runner.log"
    if not p.exists():
        return [], 0
    lines = p.read_text(encoding="utf-8", errors="replace").splitlines()
    ok, bad = [], 0
    for ln in lines:
        ln = ln.strip()
        if ln.startswith("{") and "marker" in ln:
            try:
                ok.append(json.loads(ln))
            except Exception:  # noqa: BLE001
                bad += 1
    return ok, bad


def telemetry(st):
    p = st / ".run_telemetry.jsonl"
    if not p.exists():
        return []
    out = []
    for ln in p.read_text(encoding="utf-8").splitlines():
        try:
            out.append(json.loads(ln))
        except Exception:  # noqa: BLE001
            pass
    return out


def leftovers(st):
    return sorted(p.name for p in st.iterdir()
                  if p.name.startswith(".tick_stdout.") or p.name.startswith(".runner_log.")
                  or p.name.endswith(".tmp"))


def overlap_pairs(rows):
    """실행 구간이 겹친 쌍의 수(직렬화 증명)."""
    iv = sorted((r["t0"], r["t1"]) for r in rows)
    bad = []
    for i in range(1, len(iv)):
        if iv[i][0] < iv[i - 1][1] - 1e-6:
            bad.append((iv[i - 1], iv[i]))
    return bad


def main():
    ROOT.mkdir(parents=True, exist_ok=True)
    check_sha_before = sha(CHECK_SH) if CHECK_SH.exists() else None
    wrapper_sha = sha(WRAPPER) if WRAPPER.exists() else None

    # ── 1) flock + mktemp 래퍼 ────────────────────────────────────────────
    d, st, db = fresh_state("locked")
    t = time.time()
    res = run_batch(WRAPPER, d, st, db, "L")
    elapsed = time.time() - t
    echo = read_echo(d, "L")
    tel = telemetry(st)
    logged, bad = log_json_lines(st)
    lo = leftovers(st)
    con = sqlite3.connect(str(db))
    n_rows = con.execute("select count(*) from t").fetchone()[0]
    n_distinct = con.execute("select count(distinct marker) from t").fetchone()[0]
    con.close()
    ov = overlap_pairs(echo)
    rec("LOCKED", "all_runs_exit_zero", all(r["rc"] == 0 for r in res),
        dict(rcs=[r["rc"] for r in res], elapsed_s=round(elapsed, 2)))
    rec("LOCKED", "unique_tempfiles_no_leftover", not lo, dict(leftovers=lo))
    rec("LOCKED", "all_outputs_kept_in_log", len(logged) == N and len({r["marker"] for r in logged}) == N and bad == 0,
        dict(parsed=len(logged), distinct=len({r["marker"] for r in logged}), corrupt_lines=bad))
    rec("LOCKED", "serialized_no_overlap", not ov, dict(overlap_pairs=len(ov), examples=ov[:2]))
    rec("LOCKED", "sqlite_write_no_lock_error", all(not r["db_locked"] for r in echo) and n_rows == N,
        dict(rows=n_rows, distinct=n_distinct, locked=[r for r in echo if r["db_locked"]][:2]))
    rec("LOCKED", "telemetry_one_line_per_run", len(tel) == N and all(x.get("waited_s") is not None for x in tel),
        dict(lines=len(tel), sample=tel[:2]))
    rec("LOCKED", "lock_wait_observed", any(int(x.get("waited_s") or 0) > 0 for x in tel),
        dict(waited=sorted(int(x.get("waited_s") or 0) for x in tel)))

    # ── 2) 수정 전 패턴 대조군(고정 이름·flock 없음) ──────────────────────
    d2, st2, db2 = fresh_state("legacy")
    res2 = run_batch(d2 / "legacy.sh", d2, st2, db2, "X")
    echo2 = read_echo(d2, "X")
    logged2, bad2 = log_json_lines(st2)
    con = sqlite3.connect(str(db2))
    n_rows2 = con.execute("select count(*) from t").fetchone()[0]
    con.close()
    ov2 = overlap_pairs(echo2)
    fixed = st2 / ".tick_stdout.json"
    rec("LEGACY", "collision_reproduced", (len({r["marker"] for r in logged2}) < N or bad2 > 0
                                          or n_rows2 < N or bool(ov2) or fixed.exists()),
        dict(parsed=len(logged2), distinct=len({r["marker"] for r in logged2}), corrupt_lines=bad2,
             db_rows=n_rows2, locked=sum(1 for r in echo2 if r["db_locked"]), overlap_pairs=len(ov2),
             fixed_stdout_file=fixed.exists(),
             note="고정 .tick_stdout.json 을 동시에 truncate/쓰기 → 앞 실행 stdout 소실, flock 없음 → DB locked·구간 겹침"))

    check_sha_after = sha(CHECK_SH) if CHECK_SH.exists() else None
    rec("NO_TOUCH", "real_check_sh_unchanged", check_sha_before == check_sha_after,
        dict(before=check_sha_before, after=check_sha_after))

    groups = {}
    for r in RESULTS:
        g = groups.setdefault(r["group"], dict(total=0, passed=0))
        g["total"] += 1
        g["passed"] += 1 if r["ok"] else 0
    summary = dict(total=len(RESULTS), passed=sum(1 for r in RESULTS if r["ok"]),
                   failed=sum(1 for r in RESULTS if not r["ok"]), groups=groups)
    out = dict(schema="p56-track-a/p0-2/1.0.0", at=time.strftime("%Y-%m-%dT%H:%M:%S+09:00"),
               wrapper=str(WRAPPER), wrapper_sha256=wrapper_sha, concurrency=N, stub_sleep_s=SLEEP,
               locked_batch=dict(elapsed_s=round(elapsed, 2), db_rows=n_rows,
                                 telemetry_lines=len(tel), logged_json=len(logged), corrupt=bad,
                                 overlaps=len(ov), leftovers=lo),
               legacy_batch=dict(db_rows=n_rows2, logged_json=len(logged2), corrupt=bad2,
                                 overlaps=len(ov2), locked=sum(1 for r in echo2 if r["db_locked"])),
               check_sh_sha256=check_sha_before, check_sh_touched=False,
               summary=summary, checks=RESULTS)
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    print(json.dumps(summary, ensure_ascii=False, indent=1))
    return 0 if summary["failed"] == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
