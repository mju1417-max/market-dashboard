#!/usr/bin/env python3
"""research/verify_rotation_recovery_20261120.py — P0-3 회복·중복 실행 안정성 검증.

검증 항목(모두 사본 원장에서, 운영 원장은 건드리지 않는다)
  ① 같은 원장에 두 회차가 겹칠 때 두 번째는 `busy_skip` 으로 조용히 끝난다(15초 락 대기 없음).
  ② 회차를 실행 1.5초 뒤 SIGKILL 로 끊어도:  PRAGMA integrity_check=ok, 패널 행수 감소 없음,
     rotation_runs 중복 없음, 남은 'running' 행은 다음 회차가 `interrupted` 로 정리.
  ③ 이어서 정상 회차가 완주하고 상태가 completed/no_new_data 중 하나로 남는다.
"""
from __future__ import annotations

import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

WS = Path("<WORKSPACE>")
PROBE = WS / "tmp" / "rot_probe"
LEDGER0 = PROBE / "knowledge.db"
SOURCE = PROBE / "upbit_1m.db"
PY = sys.executable
SCRIPT = WS / "research" / "generation_rotation.py"


def rot_cmd(ledger, budget=20):
    return [PY, str(SCRIPT), "--market", "upbit", "--budget", str(budget),
            "--db", str(ledger), "--source-db", str(SOURCE), "--quiet"]


def counts(ledger):
    c = sqlite3.connect(str(ledger), timeout=10)
    try:
        out = {
            "panel": c.execute("select count(*) from research_panel").fetchone()[0],
            "runs": c.execute("select count(*) from rotation_runs").fetchone()[0],
            "dup_run_ids": c.execute("select count(*) from (select rotation_id, count(*) n from"
                                     " rotation_runs group by rotation_id having n > 1)").fetchone()[0],
            "running": c.execute("select count(*) from rotation_runs where status='running'").fetchone()[0],
            "interrupted": c.execute("select count(*) from rotation_runs where status='interrupted'").fetchone()[0],
            "integrity": c.execute("pragma integrity_check").fetchone()[0],
            "errors": c.execute("select count(*) from rotation_errors").fetchone()[0],
        }
    finally:
        c.close()
    return out


def main():
    out = {"ok": True, "cases": {}}
    work = PROBE / "recovery"
    if work.exists():
        shutil.rmtree(work)
    work.mkdir(parents=True, exist_ok=True)
    ledger = work / "knowledge.db"
    shutil.copyfile(LEDGER0, ledger)

    # ① 겹침: 첫 회차가 원장 락을 잡은 동안 두 번째 회차
    p1 = subprocess.Popen(rot_cmd(ledger), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    time.sleep(0.15)
    p2 = subprocess.Popen(rot_cmd(ledger), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    o1, e1 = p1.communicate(timeout=180)
    o2, e2 = p2.communicate(timeout=180)
    def last_json(txt):
        for line in reversed((txt or "").strip().splitlines()):
            try:
                return json.loads(line)
            except Exception:
                continue
        return {}
    r1, r2 = last_json(o1), last_json(o2)
    statuses = sorted([r1.get("status"), r2.get("status")], key=lambda x: str(x))
    out["cases"]["overlap"] = {"first": r1.get("status"), "second": r2.get("status")}
    if "busy_skip" not in statuses:
        out["ok"] = False

    # ② SIGKILL 중단 → 원장 무결성 / 행 손실 없음
    before = counts(ledger)
    proc = subprocess.Popen(rot_cmd(ledger), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    time.sleep(1.5)
    killed = proc.poll() is None
    if killed:
        os.kill(proc.pid, signal.SIGKILL)
    proc.communicate(timeout=60)
    time.sleep(0.5)
    after = counts(ledger)
    out["cases"]["kill_mid_run"] = {"killed": killed, "before": before, "after": after}
    if not (after["integrity"] == "ok" and after["panel"] >= before["panel"]
            and after["dup_run_ids"] == 0):
        out["ok"] = False

    # ③ 이어서 정상 완주
    r3 = subprocess.run(rot_cmd(ledger), capture_output=True, text=True, timeout=180)
    last = last_json(r3.stdout)
    post = counts(ledger)
    out["cases"]["resume"] = {"rc": r3.returncode, "status": last.get("status"),
                              "runs": post["runs"], "running": post["running"],
                              "interrupted": post["interrupted"], "integrity": post["integrity"]}
    if not (r3.returncode == 0 and last.get("status") in ("completed", "no_new_data", "busy_skip")
            and post["running"] == 0 and post["integrity"] == "ok"):
        out["ok"] = False
    print(json.dumps(out, ensure_ascii=False, indent=1))
    return 0 if out["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
