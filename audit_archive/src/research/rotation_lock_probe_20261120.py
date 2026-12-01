#!/usr/bin/env python3
"""research/rotation_lock_probe_20261120.py — P0-3 원인 실측(가정 금지).

2026-11-20 17:29·18:59·19:29·19:59 회차가 14.8~15.3초 만에 status=error 로 끝났다.
15초는 `connect()` 의 `busy_timeout=15000` 과 일치하지만, **어느 DB 의 어떤 단계가 막혔는지**는
당시 원장이 예외 원문을 덮어써서 알 수 없었다(P0-3 지적 그대로).

이 스크립트는 운영 DB 를 건드리지 않는다(사본만 사용):
  · ledger  : state/knowledge.db 사본
  · source  : upbit_1m.db 사본
케이스별로 경합을 인위적으로 만들어 rotation 을 돌리고, 새 `rotation_errors` 원장에 남은
phase·exc_type·sqlite_errorcode·elapsed 를 출력한다.

사용
  python3 research/rotation_lock_probe_20261120.py --case baseline
  python3 research/rotation_lock_probe_20261120.py --case lock_source
  python3 research/rotation_lock_probe_20261120.py --case lock_ledger
  python3 research/rotation_lock_probe_20261120.py --case collector_overlap
"""
from __future__ import annotations

import argparse
import json
import multiprocessing as mp
import os
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

WS = Path("<WORKSPACE>")
PROBE = WS / "tmp" / "rot_probe"
LEDGER = PROBE / "knowledge.db"
SOURCE = PROBE / "upbit_1m.db"


def hold_write_lock(path, seconds, note):
    """BEGIN IMMEDIATE 로 쓰기 락을 잡고 seconds 동안 유지한다(사본에만 사용)."""
    c = sqlite3.connect(str(path), timeout=30)
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("BEGIN IMMEDIATE")
    try:
        c.execute("CREATE TABLE IF NOT EXISTS _probe_lock(x INTEGER)")
        c.execute("INSERT INTO _probe_lock VALUES(1)")
        print("[holder] %s write-lock 획득 %s" % (path.name, note), flush=True)
        t0 = time.time()
        while time.time() - t0 < seconds:
            time.sleep(0.2)
        c.rollback()
    finally:
        c.close()
    print("[holder] %s 해제" % path.name, flush=True)


def collector_like_churn(path, seconds, rows_per_tx=60):
    """5분 수집기 흉내: 짧은 INSERT 트랜잭션 + 주기적 WAL 체크포인트(사본)."""
    c = sqlite3.connect(str(path), timeout=30)
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("PRAGMA synchronous=NORMAL")
    c.execute("CREATE TABLE IF NOT EXISTS _probe_churn(sym TEXT, ts INTEGER)")
    t0 = time.time()
    n = 0
    while time.time() - t0 < seconds:
        c.execute("BEGIN IMMEDIATE")
        c.executemany("INSERT INTO _probe_churn VALUES(?,?)",
                      [("PROBE", int(time.time() * 1000) + i) for i in range(rows_per_tx)])
        c.commit()
        n += 1
        if n % 10 == 0:
            c.execute("PRAGMA wal_checkpoint(PASSIVE)")
        time.sleep(0.05)
    c.close()
    print("[churn] %d 트랜잭션 완료" % n, flush=True)


def run_rotation(ledger, source, budget, timeout_s):
    t0 = time.time()
    proc = subprocess.run(
        [sys.executable, str(WS / "research" / "generation_rotation.py"),
         "--market", "upbit", "--budget", str(budget),
         "--db", str(ledger), "--source-db", str(source), "--quiet"],
        capture_output=True, text=True, timeout=timeout_s, cwd=str(WS))
    elapsed = round(time.time() - t0, 2)
    out = None
    for line in reversed((proc.stdout or "").strip().splitlines()):
        try:
            out = json.loads(line)
            break
        except Exception:
            continue
    return {"rc": proc.returncode, "wall_s": elapsed,
            "status": (out or {}).get("status"), "engine": (out or {}).get("engine"),
            "stderr": (proc.stderr or "").strip()[-400:]}


def read_errors(ledger, since_ts):
    c = sqlite3.connect("file:%s?mode=ro" % ledger, uri=True, timeout=10)
    try:
        rows = c.execute(
            "select rotation_id,phase,step_no,exc_type,exc_message,sqlite_errorcode,"
            "sqlite_errorname,db_role,db_path,started_at,failed_at,elapsed_s,note "
            "from rotation_errors where created_at >= ? order by id", (since_ts,)).fetchall()
    except sqlite3.Error as exc:
        rows = [("read_error", type(exc).__name__, str(exc))]
    finally:
        c.close()
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--case", default="baseline",
                    choices=["baseline", "lock_source", "lock_ledger", "collector_overlap"])
    ap.add_argument("--budget", type=float, default=20.0)
    ap.add_argument("--hold", type=float, default=25.0)
    ap.add_argument("--timeout", type=float, default=45.0)
    ap.add_argument("--out", default=None)
    a = ap.parse_args()

    if not LEDGER.exists() or not SOURCE.exists():
        raise SystemExit("사본 DB 가 없습니다: %s" % PROBE)

    since = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(time.time() - 1))
    procs = []
    ctx = mp.get_context("spawn")
    if a.case == "lock_source":
        p = ctx.Process(target=hold_write_lock, args=(SOURCE, a.hold, "source"))
        p.start()
        procs.append(p)
        time.sleep(1.5)
    elif a.case == "lock_ledger":
        p = ctx.Process(target=hold_write_lock, args=(LEDGER, a.hold, "ledger"))
        p.start()
        procs.append(p)
        time.sleep(1.5)
    elif a.case == "collector_overlap":
        p = ctx.Process(target=collector_like_churn, args=(SOURCE, a.hold))
        p.start()
        procs.append(p)
        time.sleep(1.0)

    res = run_rotation(LEDGER, SOURCE, a.budget, a.timeout)
    for p in procs:
        p.join(timeout=a.hold + 10)
        if p.is_alive():
            p.terminate()
    errs = read_errors(LEDGER, since)
    report = {"case": a.case, "budget_s": a.budget, "rotation": res,
              "rotation_errors": errs}
    print(json.dumps(report, ensure_ascii=False, indent=1))
    if a.out:
        Path(a.out).write_text(json.dumps(report, ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
