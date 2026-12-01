#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/test_production_connected_repair.py — 2026-11-29 수리(KR·US 연구 Shadow 정지) 자기 테스트.

검사 항목
  A) rotate 가 연속 `ingest_partial` 로 끝나도 **상한(ROTATE_STREAK_MAX)에서 순환이 이어진다**.
     (종전: `next_stage=rotate` 고정 → shadow_scan 이 영원히 안 돌았다. 4일 정지의 직접 원인.)
  B) 정지로 스캔 창이 크게 벌어지면 **과거 봉을 신호로 소급 기록하지 않고** 전진 기록만 한다.
     건너뛴 구간은 `prod_state.last_scan_gap_skipped` 에 남는다.
  C) `_panel_backlog` 가 체크포인트와 소스 워터마크의 차이를 초 단위로 낸다.
  D) 짧은 공백(정상 회차 간격)에서는 B 의 건너뛰기가 발동하지 않는다.

모든 DB 는 `tmp/repair_krus/selftest/` 아래 임시 파일이다(운영 원장·운영 1분봉 DB 무접촉).
실행: python3 research/test_production_connected_repair.py
"""
from __future__ import annotations

import datetime as dt
import json
import shutil
import sqlite3
import sys
import time
from pathlib import Path

WS = Path("<WORKSPACE>")
sys.path.insert(0, str(WS / "research"))
import production_connected as PC   # noqa: E402

KST = dt.timezone(dt.timedelta(hours=9))
SANDBOX = WS / "tmp" / "repair_krus" / "selftest"
FAILS = []


def check(name, cond, detail=""):
    print(("PASS " if cond else "FAIL ") + name + (("  " + str(detail)) if detail else ""))
    if not cond:
        FAILS.append(name)


def fresh(name):
    p = SANDBOX / name
    if p.exists():
        shutil.rmtree(p)
    p.mkdir(parents=True, exist_ok=True)
    return p


def make_market_db(path: Path, symbol="TEST.KS", n=200, start_kst=None):
    """KR 형식(candles_1m, ts_utc INTEGER)의 작은 1분봉 DB. 정규장 안에서 n분."""
    c = sqlite3.connect(path)
    c.execute("""CREATE TABLE candles_1m(symbol TEXT NOT NULL, ts_utc INTEGER NOT NULL,
                 ts_kst TEXT NOT NULL, open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL,
                 close REAL NOT NULL, volume REAL NOT NULL, PRIMARY KEY(symbol, ts_utc))""")
    start = start_kst or dt.datetime(2026, 11, 27, 9, 0, tzinfo=KST)
    rows = []
    for i in range(n):
        t = start + dt.timedelta(minutes=i)
        rows.append((symbol, int(t.timestamp()), t.strftime("%Y-%m-%dT%H:%M:%S"),
                     10000.0, 10005.0, 9995.0, 10000.0, 1000.0))
    c.executemany("INSERT INTO candles_1m VALUES(?,?,?,?,?,?,?,?)", rows)
    c.commit()
    c.close()


def test_a_streak():
    d = fresh("a")
    db = str(d / "ledger.db")
    market_db = d / "kr_1m.db"
    make_market_db(market_db)
    old_cfg = dict(PC.SE.MARKET_CFG["KR"])
    PC.SE.MARKET_CFG["KR"]["db"] = market_db
    old_rotate = PC.stage_rotate
    try:
        c = PC.connect(db)
        PC.set_state(c, "GLOBAL", prod_markets=["KR"], market_cursor="KR")
        PC.set_state(c, "KR", next_stage="rotate")
        c.close()
        PC.stage_rotate = lambda *a, **k: dict(status="ingest_partial", engine_status="ingest_partial",
                                               backlog_sec=999999)
        seq = []
        for _ in range(3):
            out = PC.run(db, stage="rotate", market="KR", budget=2, quiet=True)
            c = PC.connect(db)
            seq.append((PC.next_stage(c, "KR"), dict(PC.get_state(c, "KR")).get("rotate_partial_streak"),
                        out["detail"].get("advanced_despite_partial")))
            c.close()
        check("A1 1회차 partial → 다음 회차도 rotate", seq[0][0] == "rotate", seq[0])
        check("A2 2회차 partial → 다음 단계(shadow_sync)로 전진", seq[1][0] == "shadow_sync", seq[1])
        check("A3 전진한 회차에 advanced_despite_partial 표시", bool(seq[1][2]), seq[1])
        check("A4 전진 뒤 streak 초기화", str(seq[1][1]) in ("0", "None"), seq[1][1])
        # 정상 rotate 는 곧바로 다음 단계로 간다
        PC.stage_rotate = lambda *a, **k: dict(status="no_new_data", engine_status="no_new_data")
        PC.run(db, stage="rotate", market="KR", budget=2, quiet=True)
        c = PC.connect(db)
        ns, st = PC.next_stage(c, "KR"), dict(PC.get_state(c, "KR")).get("rotate_partial_streak")
        c.close()
        check("A5 정상 rotate → 다음 단계", ns == "shadow_sync", ns)
        check("A6 정상 rotate → streak 0", str(st) in ("0", "None"), st)
    finally:
        PC.stage_rotate = old_rotate
        PC.SE.MARKET_CFG["KR"].update(old_cfg)


def _seed_shadow(c, last_scanned_ts, rule_cond=None):
    now = int(time.time())
    c.execute("""insert or replace into prod_shadow
        (prod_id,market,shadow_id,rule_id,params_json,conditions_json,registered_at,shadow_start_ts,
         data_cutoff_ts,status,last_scanned_ts,symbol_cursor,fee_pct,stale_max_sec,verify_plan_json,updated_at)
        values('P_TEST_KR','KR',NULL,'TEST_RULE',?,NULL,?,?,NULL,'shadow',?,0,0.41,NULL,?,?)""",
              (json.dumps(rule_cond if rule_cond is not None else [dict(col=3, op=">=", thr=0.5)]),
               (dt.datetime.now(KST) - dt.timedelta(days=6)).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
               int(now) - 6 * 86400, int(last_scanned_ts), json.dumps(dict(min_labelled=20)), PC.now_iso()))
    c.commit()


def _run_scan(db, market_db, last_scanned_ts, n_bars=200):
    d = Path(db_).parent if False else None      # noqa: F841  (가독성용 자리)
    old_cfg = dict(PC.SE.MARKET_CFG["KR"])
    old_uni = PC.universe_symbols
    PC.SE.MARKET_CFG["KR"]["db"] = market_db
    PC.universe_symbols = lambda *a, **k: ["TEST.KS"]
    try:
        c = PC.connect(db)
        _seed_shadow(c, last_scanned_ts)
        out = PC.stage_shadow_scan(c, "KR", budget=20.0, deadline=time.monotonic() + 20.0,
                                   log=lambda *a: None, now_ts=int(time.time()))
        n_sig = c.execute("select count(*) from prod_signals where market='KR'").fetchone()[0]
        st = dict(PC.get_state(c, "KR"))
        row = c.execute("select last_scanned_ts from prod_shadow where prod_id='P_TEST_KR'").fetchone()
        c.close()
        return out, n_sig, st, (row[0] if row else None)
    finally:
        PC.SE.MARKET_CFG["KR"].update(old_cfg)
        PC.universe_symbols = old_uni


def test_b_gap_skip():
    d = fresh("b")
    db = str(d / "ledger.db")
    market_db = d / "kr_1m.db"
    make_market_db(market_db)
    old = int(time.time()) - 5 * 86400          # 5일 전 마지막 스캔
    out, n_sig, st, last = _run_scan(db, market_db, old)
    gaps = out.get("scan_gap_skipped") or []
    check("B1 상태 ok", out.get("status") == "ok", out.get("status"))
    check("B2 5일 공백을 건너뛰었다", bool(gaps), gaps)
    check("B3 건너뛴 초 ≈ 5일", gaps and abs(int(gaps[0]["skipped_sec"]) - 5 * 86400) < 300,
          gaps and gaps[0].get("skipped_sec"))
    check("B4 과거 봉을 신호로 소급 기록하지 않음", n_sig == 0, n_sig)
    check("B5 last_scan_gap_skipped 가 원장에 남았다", bool(st.get("last_scan_gap_skipped")), st.get("last_scan_gap_skipped"))
    check("B6 last_scanned_ts 가 지금으로 전진", last and abs(int(last) - int(time.time())) < 120, last)


def test_d_short_gap_no_skip():
    d = fresh("d")
    db = str(d / "ledger.db")
    market_db = d / "kr_1m.db"
    make_market_db(market_db)
    out, n_sig, st, last = _run_scan(db, market_db, int(time.time()) - 300)   # 5분 전
    check("D1 짧은 공백은 건너뛰지 않는다", not (out.get("scan_gap_skipped") or []),
          out.get("scan_gap_skipped"))


def test_c_backlog():
    d = fresh("c")
    db = str(d / "ledger.db")
    market_db = d / "kr_1m.db"
    make_market_db(market_db, n=200)
    old_cfg = dict(PC.SE.MARKET_CFG["KR"])
    PC.SE.MARKET_CFG["KR"]["db"] = market_db
    try:
        c = PC.connect(db)
        c.execute("""CREATE TABLE IF NOT EXISTS ingest_checkpoint(
                     dataset TEXT NOT NULL, market TEXT NOT NULL, rule_id TEXT NOT NULL,
                     last_bar_ts INTEGER, n_signal INTEGER NOT NULL DEFAULT 0,
                     n_event INTEGER NOT NULL DEFAULT 0, run_hash TEXT, updated_at TEXT NOT NULL,
                     PRIMARY KEY(dataset, market, rule_id))""")
        mc = sqlite3.connect(f"file:{market_db}?mode=ro", uri=True)
        src_max = int(mc.execute("select max(ts_utc) from candles_1m").fetchone()[0])
        mc.close()
        c.execute("""insert into ingest_checkpoint(dataset,market,rule_id,last_bar_ts,n_signal,n_event,
                     run_hash,updated_at) values('auto_researcher/panel','KR','panel',?,0,0,'x',?)""",
                  (src_max - 7200, PC.now_iso()))
        c.commit()
        c.close()
        bl = PC._panel_backlog("KR", db)
        check("C1 백로그 초를 낸다", bl.get("backlog_sec") is not None and bl["backlog_sec"] > 0, bl.get("backlog_sec"))
        check("C2 matured = 소스최대 − 3600s", bl.get("matured_ts") and bl.get("source_max_ts")
              and bl["matured_ts"] == (bl["source_max_ts"] - 3600) // 60 * 60, bl.get("matured_ts"))
        rep = PC.backlog_report(db)
        check("C3 보고에 KR·US 판정이 실린다", "catchup_needed" in rep and "KR" in rep.get("markets", {}),
              list(rep.get("markets", {})))
        check("C4 _epoch 이 ISO TEXT 도 읽는다", PC._epoch("2026-11-29T00:21:00") ==
              int(dt.datetime(2026, 11, 29, 0, 21, tzinfo=dt.timezone.utc).timestamp()),
              PC._epoch("2026-11-29T00:21:00"))
    finally:
        PC.SE.MARKET_CFG["KR"].update(old_cfg)


if __name__ == "__main__":
    SANDBOX.mkdir(parents=True, exist_ok=True)
    test_a_streak()
    test_b_gap_skip()
    test_d_short_gap_no_skip()
    test_c_backlog()
    print("\n%d FAIL" % len(FAILS) if FAILS else "\nALL PASS")
    sys.exit(1 if FAILS else 0)
