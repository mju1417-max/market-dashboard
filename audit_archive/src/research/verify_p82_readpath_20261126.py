#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P82-READPATH-V1 검증 — GPT #17871 최우선 지시(2026-11-26) 반영 뒤 실제 동작 실측.

검증 항목
  ① 정상 경로: 원본 라이브 DB 를 mode=ro 로 연다(폴백 없음).
  ② 원본 열기 실패(CANTOPEN·locked 모사) → 수집기가 게시한 복제본(replica_ro)으로 폴백.
  ③ 복제본이 없는 시장 → backup() 완결 스냅숏으로 폴백(다음 호출은 TTL 캐시 재사용).
  ④ 세 경로가 모두 실패 → DBReadError + 확장 오류코드·경로 접근 진단이 남는다.
  ⑤ tick 수준: 이월 1·2회는 quiet('DB 읽기 실패·검증 이월'), 연속 3회에서 장애 경보(error).
  ⑥ 라이브 DB 에 immutable=1 을 쓰지 않는다(폴백 스냅숏에만 쓴다).

실행: python3 research/verify_p82_readpath_20261126.py
"""
from __future__ import annotations

import importlib.util
import json
import os
import shutil
import sqlite3
import sys
import time

WS = "<WORKSPACE>"
RUNNER = os.path.join(WS, "scheduled-actions/🔬-p78-shadow-전진/runner/p79_shadow.py")
SCRATCH = os.path.join(WS, "research/.p82_verify")
OUT = []


def load_runner():
    spec = importlib.util.spec_from_file_location("p79_shadow", RUNNER)
    mod = importlib.util.module_from_spec(spec)
    sys.modules["p79_shadow"] = mod
    spec.loader.exec_module(mod)
    return mod


def rec(name, ok, **detail):
    OUT.append(dict(check=name, ok=bool(ok), **detail))
    print(("PASS " if ok else "FAIL ") + name + " " + json.dumps(detail, ensure_ascii=False)[:400],
          flush=True)


def fail_live_only(path, timeout=6.0, _orig=None):
    """라이브 DB 경로만 실패시키고 고정 스냅숏·복제본 경로는 정상 동작시킨다."""
    if path.endswith(".replica.db") or "/db_snapshots/" in path:
        return _orig(path, timeout=timeout)
    raise sqlite3.OperationalError("unable to open database file")


def main():
    R = load_runner()
    os.makedirs(SCRATCH, exist_ok=True)
    state = os.path.join(SCRATCH, "state")
    os.makedirs(state, exist_ok=True)
    R._READ_STATE_DIR = state
    up = R.C.MARKETS["UP"]["db"]
    kr = R.C.MARKETS["KR"]["db"]
    now = int(time.time())

    # ① 정상 경로
    t0 = time.time()
    conn, info = R.open_source(up, market="UP", state_dir=state, now_ts=now)
    wm = info.get("watermark")
    rec("① 정상: 원본 mode=ro", info["mode"] == "source_ro" and info.get("fallback") is False,
        mode=info["mode"], tries=info.get("tries"), watermark=wm, age_s=(now - wm) if wm else None,
        sec=round(time.time() - t0, 2))
    conn.close()

    # ② 원본 실패 → 게시 복제본 폴백
    orig = R._open_live
    R._open_live = lambda p, timeout=6.0: fail_live_only(p, timeout=timeout, _orig=orig)
    try:
        t0 = time.time()
        conn, info = R.open_source(up, market="UP", state_dir=state, now_ts=now)
        n = conn.execute("select count(*) from candles_1m where market='KRW-BTC'").fetchone()[0]
        rec("② 원본 실패 → 복제본 폴백", info["mode"] == "replica_ro" and n > 0,
            mode=info["mode"], fallback=info.get("fallback"), tries=info.get("tries"),
            replica_age_s=info.get("age_s"), verified=info.get("verified"),
            immutable=info.get("immutable"), btc_rows=n, attempts=info.get("attempts"),
            sec=round(time.time() - t0, 2))
        conn.close()

        # ③ 게시 복제본이 없는 DB → 완결 스냅숏(소형 실측 DB, 복제본도 강제 실패)
        small = os.path.join(state, "small_live.db")
        conn_s = sqlite3.connect(small)
        conn_s.execute("PRAGMA journal_mode=WAL")
        conn_s.execute("CREATE TABLE IF NOT EXISTS candles_1m(market TEXT, ts_utc TEXT, ts_kst TEXT,"
                       " open REAL, high REAL, low REAL, close REAL, volume REAL, trade_price REAL,"
                       " PRIMARY KEY(market, ts_utc))")
        conn_s.execute("CREATE TABLE IF NOT EXISTS fetch_log(market TEXT PRIMARY KEY, last_fetched_at TEXT)")
        rows = [("KRW-BTC", "2026-11-24T%02d:%02d:00" % (i // 60, i % 60),
                 "2026-11-24T%02d:%02d:00" % (i // 60, i % 60),
                 1.0, 1.0, 1.0, 1.0, 1.0, 1.0) for i in range(4000)]
        conn_s.executemany("INSERT OR IGNORE INTO candles_1m VALUES(?,?,?,?,?,?,?,?,?)", rows)
        conn_s.execute("INSERT OR REPLACE INTO fetch_log VALUES('KRW-BTC','2026-11-26T07:40:00')")
        conn_s.commit()          # writer 연결을 닫지 않는다(수집 중 DB 와 같은 상태)
        orig_repl = R._open_replica
        orig_live = R._open_live
        R._open_live = lambda p, timeout=6.0: (fail_live_only(p, timeout=timeout, _orig=orig_live)
                                               if p == small else orig_live(p, timeout=timeout))
        R._open_replica = lambda *a, **k: (_ for _ in ()).throw(
            sqlite3.OperationalError("replica_reject:file_or_manifest_missing"))
        try:
            t0 = time.time()
            conn, info = R.open_source(small, market="UP", state_dir=state, now_ts=now,
                                       snap_deadline=time.time() + 30.0)
            s1 = round(time.time() - t0, 2)
            ok3 = info["mode"] in ("snapshot_backup", "snapshot_cached")
            n = conn.execute("select count(*) from candles_1m").fetchone()[0]
            conn.close()
            t0 = time.time()
            conn, info2 = R.open_source(small, market="UP", state_dir=state, now_ts=now,
                                        snap_deadline=time.time() + 30.0)
            s2 = round(time.time() - t0, 2)
            conn.close()
            rec("③ 복제본 불가 → 완결 스냅숏(+TTL 재사용)",
                ok3 and info2["mode"] == "snapshot_cached" and n == 4000,
                first_mode=info["mode"], first_sec=s1, snapshot_sec=info.get("snapshot_sec"),
                rows=n, second_mode=info2["mode"], second_sec=s2, verified=info2.get("verified"))
        finally:
            R._open_replica = orig_repl
            R._open_live = orig_live
            conn_s.close()
        # ③-b 예산보다 오래 걸릴 생성은 시작하지 않는다(KR 실측 30초)
        try:
            R._open_snapshot(kr, "KR", state, time.time() + 8.0)
            rec("③-b 예산 부족 시 생성 포기", False, note="거부되지 않았다")
        except sqlite3.OperationalError as e:
            rec("③-b 예산 부족 시 생성 포기", "snapshot_skipped" in str(e), reason=str(e)[:120])
    finally:
        R._open_live = orig

    # ④ 세 경로 모두 실패 → DBReadError + 진단
    bogus = os.path.join(state, "no_such_market.db")
    try:
        R.open_source(bogus, market="XX", state_dir=state, now_ts=now)
        rec("④ 전 경로 실패 → DBReadError", False, note="예외가 나지 않았다")
    except R.DBReadError as e:
        a = e.attempts[0] if e.attempts else {}
        d = e.diag or {}
        rec("④ 전 경로 실패 → DBReadError", bool(e.attempts) and "code" in a,
            attempts=len(e.attempts), first_route=a.get("route"), code=a.get("code"),
            errname=a.get("name"), db_exists=(d.get("db") or {}).get("exists"),
            dir_writable=d.get("dir_writable"), tmp_writable=d.get("tmp_writable"))

    # ⑤ tick 수준 이월 1·2회 quiet, 3회 장애 경보
    def force_fail(*_a, **_k):
        raise R.DBReadError("forced:unable to open database file", market="UP",
                            attempts=[dict(route="source_ro", try_no=1, type="OperationalError",
                                           msg="unable to open database file", code=14,
                                           name="SQLITE_CANTOPEN")],
                            diag=dict(db=dict(exists=True, bytes=1), dir_writable=True,
                                      tmp_writable=True, open_fds=42))
    boom_repl, boom_snap, boom_open = R._open_replica, R._open_snapshot, R._open_live
    R._open_replica = lambda *a, **k: force_fail()
    R._open_snapshot = lambda *a, **k: force_fail()
    R._open_live = lambda *a, **k: force_fail()
    led = os.path.join(SCRATCH, "defer_state")
    os.makedirs(led, exist_ok=True)
    shutil.copy(os.path.join(WS, "scheduled-actions/🔬-p78-shadow-전진/state/p78_shadow.db"),
                os.path.join(led, "p78_shadow.db"))
    try:
        results = []
        for i in range(3):
            out = R.tick(["UP"], os.path.join(led, "p78_shadow.db"), max_sec=10,
                         origin="verify_direct", verbose=False)
            up_rec = [x for x in out if x.get("market") == "UP"][0]
            results.append(dict(consec=up_rec.get("consecutive_fail"),
                                alarm=bool(up_rec.get("error")),
                                status=up_rec.get("scan_status"),
                                resume=up_rec.get("resume")))
            time.sleep(1.1)
        con = sqlite3.connect(os.path.join(led, "p78_shadow.db"))
        row = con.execute("select consecutive_fail,deferred_count,last_error,last_mode "
                          "from db_read_state where market='UP'").fetchone()
        con.close()
        quiet12 = (not results[0]["alarm"]) and (not results[1]["alarm"])
        alarm3 = results[2]["alarm"] is True
        rec("⑤ 이월 1·2회 quiet / 3회 경보", quiet12 and alarm3 and row[0] == 3,
            rounds=results, ledger=row)
    finally:
        R._open_replica, R._open_snapshot, R._open_live = boom_repl, boom_snap, boom_open

    # ⑥ 라이브 DB 에 immutable 이 붙지 않았는지(코드 수준 확인)
    src = open(RUNNER, encoding="utf-8").read()
    live_ro_only = "mode=ro&immutable=1" in src and "_open_fixed" in src
    no_live_immutable = "immutable=1\", uri=True, timeout=15.0)\n        c.execute" not in src
    rec("⑥ 라이브 DB immutable 금지", live_ro_only and no_live_immutable)

    path = os.path.join(WS, "research/evaluation_summaries/p82_readpath_verify_20261126.json")
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(dict(at=time.strftime("%Y-%m-%d %H:%M:%S"), checks=OUT,
                       passed=sum(1 for x in OUT if x["ok"]), total=len(OUT)),
                  fh, ensure_ascii=False, indent=2)
    print("\n%d/%d PASS → %s" % (sum(1 for x in OUT if x["ok"]), len(OUT), path))


if __name__ == "__main__":
    main()
