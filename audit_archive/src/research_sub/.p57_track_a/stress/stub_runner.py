#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/.p57_track_a/stress/stub_runner.py — check.sh 충돌 스트레스용 **가짜 runner**(실제 runner 대체).

목적: check.sh 의 래퍼(잠금·고유 임시파일·로그회전·종료코드)만 따로 시험한다.
  · watchdog 가 'ok' 로 판정할 수 있는 최소 기록(ticks.jsonl·last_tick.json·DB ticks)을 자기 state 에 남긴다.
  · 자기 tick_id·pid·구간을 .stub_ledger.jsonl(O_APPEND) 에 남겨, check.sh 가 **자기 것**을 읽었는지 대조한다.

실제 runner·동결·원장은 건드리지 않는다. 쓰기 경로는 --state-dir/--db 인자뿐이다.
"""
import json
import os
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))


def now_kst():
    return datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def main(argv):
    db = state = None
    for i, a in enumerate(argv):
        if a == "--db" and i + 1 < len(argv):
            db = argv[i + 1]
        if a == "--state-dir" and i + 1 < len(argv):
            state = argv[i + 1]
    tick_id = "stub-%d-%d" % (os.getpid(), int(time.time() * 1000) % 1000000)
    t0 = time.time()
    time.sleep(float(os.environ.get("P57_STUB_SLEEP", "1.2")))
    run_at = now_kst()
    # DB: 실제 runner 와 같은 형태의 ticks 행(WAL·timeout 20 과 동일 조건)
    try:
        con = sqlite3.connect(db, timeout=20)
        con.execute("CREATE TABLE IF NOT EXISTS ticks(tick_id TEXT PRIMARY KEY, run_at TEXT)")
        con.execute("PRAGMA journal_mode=WAL")
        con.execute("INSERT OR IGNORE INTO ticks(tick_id, run_at) VALUES(?,?)", (tick_id, run_at))
        con.commit()
        con.close()
        db_ok = True
    except Exception as exc:  # noqa: BLE001
        db_ok = False
        with open(os.path.join(state, "stub_db_errors.log"), "a") as f:
            f.write(repr(exc) + "\n")
    rec = {"run_at": run_at, "tick_id": tick_id, "errors": [], "outcome": "ok",
           "blockers": None, "signals": 0, "round_at": run_at}
    with open(os.path.join(state, "ticks.jsonl"), "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    with open(os.path.join(state, "last_tick.json"), "w", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False))
    # 대조용 자기 기록(원자적 append)
    line = json.dumps({"pid": os.getpid(), "tick_id": tick_id, "t0": t0, "t1": time.time(),
                       "db_ok": db_ok}) + "\n"
    fd = os.open(os.path.join(state, ".stub_ledger.jsonl"), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
    os.write(fd, line.encode())
    os.close(fd)
    print(json.dumps({"tick_id": tick_id, "errors": [], "outcome": "ok", "ws_messages": 0,
                      "elapsed_ms": round((time.time() - t0) * 1000, 1)}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
