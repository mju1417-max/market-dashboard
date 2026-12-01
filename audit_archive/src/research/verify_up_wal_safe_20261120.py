#!/usr/bin/env python3
"""research/verify_up_wal_safe_20261120.py — P0-4 검증: 활성 WAL DB 안전 읽기.

2026-11-20 관측: 채점(📊)이 운영 1분봉 DB(upbit_1m.db, WAL)를 `mode=ro` 로 읽다가
`-shm`/잠금 경합으로 실패한 회차가 있었다. 이 스크립트는 그 상태를 **인위적으로 재현**하고,
safe_ro 의 ①재시도 ②스냅숏 복사 경로가 실제 봉·시가를 읽어내는지 확인한다.

재현 방법: 다른 프로세스가 `PRAGMA locking_mode=EXCLUSIVE` + 쓰기 트랜잭션으로 DB 전체를 잠근다
(WAL 에서도 다른 연결의 열기/읽기를 막는 유일한 정상 경로). immutable=1 같은 무검증 우회는 쓰지 않는다.

사용: python3 research/verify_up_wal_safe_20261120.py
"""
from __future__ import annotations

import json
import multiprocessing as mp
import shutil
import sqlite3
import sys
import tempfile
import time
from pathlib import Path

WS = Path("<WORKSPACE>")
sys.path.insert(0, str(WS / "research"))
import safe_ro  # noqa: E402

UP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"


def build_wal_db(dirpath):
    p = Path(dirpath) / "live_wal.db"
    c = sqlite3.connect(str(p))
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("CREATE TABLE candles_1m(market TEXT, ts_utc INTEGER, open REAL, high REAL,"
              " low REAL, close REAL, volume REAL)")
    c.executemany("INSERT INTO candles_1m VALUES(?,?,?,?,?,?,?)",
                  [("KRW-BTC", 1795100000 + i, 100.0 + i, 101.0 + i, 99.0 + i, 100.5 + i, 1.0)
                   for i in range(50)])
    c.commit()
    c.close()
    return p


def exclusive_holder(path, seconds, q):
    """locking_mode=EXCLUSIVE + 쓰기 트랜잭션으로 다른 연결의 열기를 막는다."""
    c = sqlite3.connect(str(path), timeout=30)
    c.execute("PRAGMA locking_mode=EXCLUSIVE")
    c.execute("BEGIN IMMEDIATE")
    c.execute("CREATE TABLE IF NOT EXISTS _hold(x INTEGER)")
    c.execute("INSERT INTO _hold VALUES(1)")
    q.put("locked")
    t0 = time.time()
    while time.time() - t0 < seconds:
        time.sleep(0.05)
    c.rollback()
    c.close()


def main():
    out = {"ok": True, "cases": {}}
    tmp = Path(tempfile.mkdtemp(prefix="walp0_"))
    dbp = build_wal_db(tmp)
    ctx = mp.get_context("spawn")

    # ── A) 짧은 잠금(1.0s) — 재시도로 풀려야 한다
    q = ctx.Queue()
    p = ctx.Process(target=exclusive_holder, args=(dbp, 1.0, q))
    p.start()
    q.get(timeout=10)
    try:
        c = sqlite3.connect("file:%s?mode=ro" % dbp, uri=True, timeout=0.3)
        c.execute("SELECT count(*) FROM candles_1m").fetchone()
        c.close()
        direct = {"result": "opened"}
    except sqlite3.Error as exc:
        direct = {"result": "error", "error": "%s: %s" % (type(exc).__name__, str(exc)[:160])}
    conn, info = safe_ro.open_ro(dbp, timeout=0.3, snap_dir=tmp / "snapA",
                                 health_path=tmp / "health.json", label="short_lock")
    rows = conn.execute("SELECT count(*) FROM candles_1m").fetchone()[0]
    conn.close()
    p.join(timeout=10)
    out["cases"]["short_lock"] = {"direct": direct, "mode": info["mode"], "rows": rows,
                                  "retries": info["retries"], "last_error": info["last_error"]}
    if not (rows == 50 and info["mode"] in ("ro", "snapshot", "replica_ro", "snapshot_backup")):
        out["ok"] = False

    # ── B) 긴 잠금(6s) — 스냅숏 복사 경로로 실제 값을 읽어야 한다
    q = ctx.Queue()
    p = ctx.Process(target=exclusive_holder, args=(dbp, 6.0, q))
    p.start()
    q.get(timeout=10)
    t0 = time.time()
    conn, info = safe_ro.open_ro(dbp, timeout=0.3, snap_dir=tmp / "snapB",
                                 health_path=tmp / "health.json", label="long_lock")
    r = conn.execute("SELECT count(*), min(open), max(close) FROM candles_1m").fetchone()
    conn.close()
    p.join(timeout=15)
    out["cases"]["long_lock"] = {"mode": info["mode"], "rows": r[0], "min_open": r[1],
                                 "max_close": r[2], "retries": info["retries"],
                                 "last_error": info["last_error"],
                                 "seconds": round(time.time() - t0, 2),
                                 "snapshot": info["snapshot"]}
    if not (r[0] == 50 and info["mode"] in ("ro", "snapshot", "replica_ro", "snapshot_backup")):
        out["ok"] = False

    # ── C) 운영 DB 정상 읽기 — 실제 봉·시가(통계 JSON 대체 아님)
    if UP_DB.exists():
        conn, info = safe_ro.open_ro(UP_DB, snap_dir=tmp / "snapUp",
                                     health_path=tmp / "health.json", label="upbit_1m")
        row = conn.execute("SELECT count(*), max(ts_utc) FROM candles_1m").fetchone()
        last = conn.execute("SELECT market, ts_utc, open, close FROM candles_1m"
                            " ORDER BY ts_utc DESC LIMIT 1").fetchone()
        conn.close()
        # 30차 P0-B: 수집기가 게시한 복제본이 신선하면 replica_ro 로 연다(잠금 경합 회피).
        out["cases"]["live_upbit"] = {"mode": info["mode"], "candles": row[0],
                                      "max_ts": row[1], "last_bar": last,
                                      "replica": info.get("snapshot"),
                                      "replica_used": info["mode"] in ("replica_ro",)}
        if not (info["mode"] in ("ro", "replica_ro") and row[0] > 0 and last
                and last[2] and last[3]):
            out["ok"] = False
    else:
        out["cases"]["live_upbit"] = {"missing": str(UP_DB)}
        out["ok"] = False

    shutil.rmtree(tmp, ignore_errors=True)
    print(json.dumps(out, ensure_ascii=False, indent=1))
    return 0 if out["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
