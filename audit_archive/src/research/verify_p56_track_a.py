#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""verify_p56_track_a.py — 제56차 트랙A 독립 검증 (P0-1 · P0-2 · P1-WS · P4/P5)

검증 원칙
  · 산출물 JSON 을 읽어 "통과했다"고 믿지 않는다. 핵심은 **격리 DB에서 다시 실행**해 직접 확인한다.
  · 운영 원장(state/prospective_shadow.db)·수집기·동결 파라미터·예약 check.sh 는 읽기/해시만 한다.
  · 실패는 숨기지 않는다(FAIL 로 남기고 summary 에 센다).

실행: python3 research/verify_p56_track_a.py
결과: research/test_results/verify_p56_track_a_20261122.json
"""
from __future__ import annotations

import difflib
import hashlib
import json
import os
import re
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
sys.path.insert(0, str(RES))
import p55_prospective_shadow_runner as R          # noqa: E402
import p55_ws_feature_bridge_v2 as V2              # noqa: E402

WS = Path("<WORKSPACE>")
ROOT = RES / ".p56_track_a"
VDIR = ROOT / "verify"
LIVE = WS / "scheduled-actions" / "🔬-p1-p2-독립-shadow-전진" / "state" / "prospective_shadow.db"
ACTION = WS / "scheduled-actions" / "🔬-p1-p2-독립-shadow-전진"
UP = WS / "scheduled-actions" / "📈-업비트-모의투자-분석"
UP_DB = UP / "state" / "upbit_1m.db"
RUNNER = RES / "p55_prospective_shadow_runner.py"
LEGACY = RES / ".bak_p56_pre_p0_20261122.py"
WRAPPER = RES / "p56_check_wrapper_staging.sh"
WS_V3 = RES / "p56_ws_feature_v3.py"
P0_JSON = ROOT / "p0_savepoint_fault_injection.json"
P0W_JSON = ROOT / "p0_wrapper_stress.json"
WS_JSON = ROOT / "p1_ws_v3.json"
OPS_JSON = ROOT / "p4_ops.json"
WS_LEDGER = ROOT / "ws_v3_ledger.db"
V2_JSON = RES / ".p55_diag" / "p55_ws_feature_bridge_v2_20261122.json"
V2_RAW = RES / ".p55_ws_300_v2" / "ws_bars.jsonl"
OUT = RES / "test_results" / "verify_p56_track_a_20261122.json"
TASK_START = time.mktime(time.strptime("2026-11-22 12:11:00", "%Y-%m-%d %H:%M:%S"))
DEC = 1795317000.0
C0 = DEC - R.DECISION_LAG_S
CHECKS: list[dict] = []


def chk(section, name, ok, detail=None):
    CHECKS.append(dict(section=section, name=name, ok=bool(ok), detail=detail))
    print(("  PASS " if ok else "  FAIL ") + "%s/%s" % (section, name))
    return ok


def sha(p):
    try:
        return hashlib.sha256(Path(p).read_bytes()).hexdigest()
    except Exception:  # noqa: BLE001
        return None


def load(p):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return None


def ro(p):
    return sqlite3.connect("file:%s?mode=ro" % p, uri=True, timeout=10)


def fresh_db(name):
    VDIR.mkdir(parents=True, exist_ok=True)
    p = VDIR / (name + ".db")
    for suf in ("", "-wal", "-shm"):
        f = Path(str(p) + suf)
        if f.exists():
            f.unlink()
    con = sqlite3.connect(str(p), timeout=20)
    con.executescript(R.LEDGER_DDL)
    R.ensure_columns(con)
    con.execute("PRAGMA journal_mode=WAL")
    con.commit()
    return con, p


def add_pos(con, sym, entry=100.0, age_s=3900):
    eid = R.event_id_for("UP", sym, "P1_rule_struct", R.iso(DEC), R.iso(C0))
    q = R.ORDER_KRW / entry
    row = dict(event_id=eid, market="UP", symbol=sym, strategy_id="P1_rule_struct", signal_id="v-" + sym,
               decision_at=R.iso(DEC), first_received_at=R.iso(DEC - 5), feature_available_at=R.iso(DEC - 3),
               feature_cutoff=R.iso(C0), model_version="frozen-p1", model_sha256="0" * 64,
               prediction_target="surge_5pct", prediction_horizon="PT15M", entry_decision_at=R.iso(DEC),
               entry_price=float(entry), entry_price_source="ws_orderbook:ask_vwap_1m",
               entry_quote_received_at=R.iso(DEC - age_s), entry_filled_krw=R.ORDER_KRW, entry_fill_ratio=1.0,
               entry_filled_qty=q, remaining_qty=q, cum_exit_qty=0.0, cum_exit_proceeds_krw=0.0,
               cum_realized_pnl_krw=0.0, fill_status="filled_ws_ask_vwap", exit_reason="pending_maturity",
               maturity_status="immature", data_provenance=R.PROV, round_at=R.iso(C0), run_id="v", tick_id="v",
               created_at=R.now_iso(), accounting_version=R.QTY_ACCOUNTING_VERSION)
    R.insert_signal(con, row, "v", "v", DEC - 3600)
    con.commit()
    return eid


def qbook(prices, at, age=1.0):
    krw = sum(p * s for p, s in prices)
    top = prices[0][0]
    return dict(best_bid=top, best_ask=top * 1.001, bid_vwap=top, ask_vwap=top * 1.001, bid_fill_krw=krw,
                ask_fill_krw=krw, bid_fillable_1m=krw >= R.ORDER_KRW, ask_fillable_1m=krw >= R.ORDER_KRW,
                bid_fill_ratio=min(1.0, krw / R.ORDER_KRW), ask_fill_ratio=min(1.0, krw / R.ORDER_KRW),
                spread_pct=0.1, levels=len(prices), bids=list(prices), asks=[(top * 1.001, 1e9)],
                observed_at=int(at - age), received_at=float(at), source="upbit_public_ws_orderbook30")


def state(con):
    led = {r[1]: dict(exit_price=r[8], remaining=r[4], cum_qty=r[5], cum_pnl=r[7], ret=r[9],
                      entry_qty=r[3])
           for r in con.execute("select event_id,symbol,entry_price,entry_filled_qty,coalesce(remaining_qty,0),"
                                "coalesce(cum_exit_qty,0),coalesce(cum_exit_proceeds_krw,0),"
                                "coalesce(cum_realized_pnl_krw,0),exit_price,realized_return"
                                " from ledger").fetchall()}
    fills = {}
    for sym in con.execute("select distinct symbol from exit_fills").fetchall():
        fills[sym[0]] = con.execute("select count(*),coalesce(sum(exit_qty),0) from exit_fills where symbol=?",
                                    (sym[0],)).fetchone()
    return led, fills


def inject(target_eid, mode):
    orig_one, orig_fill, orig_ev = R._process_one_exit, R._record_exit_fill, R.add_event

    def one(con, p, books, now, run_id, tick_id, round_iso, diag):
        if mode == "before" and p.get("event_id") == target_eid:
            raise RuntimeError("verify_inject_before")
        return orig_one(con, p, books, now, run_id, tick_id, round_iso, diag)

    def fill(*a, **k):
        r = orig_fill(*a, **k)
        if mode == "after_fill" and a[1].get("event_id") == target_eid:
            raise RuntimeError("verify_inject_after_fill")
        return r

    def ev(con, eid, kind, payload):
        if mode == "after_update" and eid == target_eid and str(kind).startswith("exit"):
            raise RuntimeError("verify_inject_after_update")
        return orig_ev(con, eid, kind, payload)

    R._process_one_exit, R._record_exit_fill, R.add_event = one, fill, ev


# ── A. P0-1 ──────────────────────────────────────────────────────────────────
def part_A():
    src = RUNNER.read_text(encoding="utf-8")
    body = src[src.index("def _process_exits("):src.index("def _process_one_exit(")]
    chk("A_p0_1", "savepoint_code_present",
        "SAVEPOINT" in body and "ROLLBACK TO" in body and "RELEASE" in body
        and body.count("con.rollback()") <= 2, dict(savepoint=body.count("SAVEPOINT"),
                                                    rollback_to=body.count("ROLLBACK TO"),
                                                    release=body.count("RELEASE"),
                                                    full_rollback_calls=body.count("con.rollback()"),
                                                    note="docstring 1회 + savepoint 실패 시 폴백 1회만 남긴다"))
    ver = load(P0_JSON) or {}
    chk("A_p0_1", "harness_all_pass", (ver.get("summary") or {}).get("failed") == 0
        and (ver.get("summary") or {}).get("total", 0) >= 20, ver.get("summary"))
    legacy_row = [c for c in (ver.get("checks") or []) if c["group"] == "X_legacy"]
    chk("A_p0_1", "legacy_defect_reproduced",
        bool(legacy_row) and legacy_row[0]["ok"]
        and (legacy_row[0]["detail"].get("returned") != legacy_row[0]["detail"].get("persisted")),
        legacy_row[0]["detail"] if legacy_row else None)

    # 독립 재실행 ①: 3포지션 중 B 예외(ledger UPDATE 후) → 반환 2 == 영속 2
    con, path = fresh_db("a1_three")
    eA = add_pos(con, "KRW-VA", 100.0)
    eB = add_pos(con, "KRW-VB", 200.0, 3800)
    eC = add_pos(con, "KRW-VC", 50.0, 3700)
    at = DEC + 3700
    books = {"KRW-VA": qbook([(110.0, 20000.0)], at), "KRW-VB": qbook([(220.0, 20000.0)], at),
             "KRW-VC": qbook([(52.5, 40000.0)], at)}
    inject(eB, "after_update")
    d = {}
    try:
        n = R._process_exits(con, R._open_positions(con), books, at, "v", "tv", diag=d)
        con.commit()
    finally:
        import importlib
        importlib.reload(R)      # 주입 원복(모듈 소스에서 함수 재정의)
    led, fills = state(con)
    per = con.execute("select count(*) from ledger where exit_price is not null").fetchone()[0]
    ok = (n == 2 and per == 2 and led["KRW-VA"]["exit_price"] is not None
          and led["KRW-VC"]["exit_price"] is not None and led["KRW-VB"]["exit_price"] is None
          and (fills.get("KRW-VB") or (0, 0))[0] == 0)
    chk("A_p0_1", "independent_three_positions", ok,
        dict(returned=n, persisted=per, B=led["KRW-VB"], B_fills=fills.get("KRW-VB"), errors=d.get("exit_errors")))
    chk("A_p0_1", "returned_equals_persisted_new_closed", n == per, dict(returned=n, persisted=per))
    # 회계 불변식
    bad = []
    for sym, r in led.items():
        if abs(r["cum_qty"] + r["remaining"] - (R.ORDER_KRW / (100.0 if sym == "KRW-VA" else 200.0 if sym == "KRW-VB" else 50.0))) > 1e-6:
            bad.append(sym)
    chk("A_p0_1", "qty_conserved", not bad, dict(bad=bad))
    # 재실행 중복 0
    n2 = R._process_exits(con, R._open_positions(con), books, at + 5, "v", "tv2")
    con.commit()
    led2, fills2 = state(con)
    chk("A_p0_1", "rerun_no_duplicate", n2 == 1 and all((fills2.get(s) or (0, 0))[0] == 1 for s in ("KRW-VA", "KRW-VB", "KRW-VC")),
        dict(second_run=n2, fills={k: v[0] for k, v in fills2.items()}))
    con.close()

    # 독립 재실행 ②: 부분 청산 후 예외 → 부분만 영속, 실패 포지션 무변경
    con, path = fresh_db("a2_partial")
    eP = add_pos(con, "KRW-VP", 100.0)
    eQ = add_pos(con, "KRW-VQ", 100.0, 3800)
    books = {"KRW-VP": qbook([(105.0, 4000.0)], at), "KRW-VQ": qbook([(110.0, 20000.0)], at)}
    d = {}
    R._process_one_exit = (lambda orig: (lambda c, p, b, nw, ri, ti, rs, dg:
                                         (_ for _ in ()).throw(RuntimeError("boom")) if p["event_id"] == eQ
                                         else orig(c, p, b, nw, ri, ti, rs, dg)))(R._process_one_exit)
    try:
        n = R._process_exits(con, R._open_positions(con), books, at, "v", "tvp", diag=d)
        con.commit()
    finally:
        import importlib
        importlib.reload(R)
    led, fills = state(con)
    ok = (n == 0 and abs(led["KRW-VP"]["cum_qty"] - 4000.0) < 1e-9 and abs(led["KRW-VP"]["remaining"] - 6000.0) < 1e-9
          and led["KRW-VP"]["exit_price"] is None and (fills.get("KRW-VP") or (0, 0))[0] == 1
          and led["KRW-VQ"]["exit_price"] is None and (fills.get("KRW-VQ") or (0, 0))[0] == 0)
    chk("A_p0_1", "independent_partial_then_error", ok, dict(returned=n, VP=led["KRW-VP"], VQ=led["KRW-VQ"]))
    con.close()

    # 독립 재실행 ③: 크래시 복구
    con, path = fresh_db("a3_crash")
    add_pos(con, "KRW-VC1", 100.0)
    e2 = add_pos(con, "KRW-VC2", 200.0, 3800)
    con.commit()
    con.close()
    script = VDIR / "_crash.py"
    script.write_text(CRASH_SRC, encoding="utf-8")
    p = subprocess.run([sys.executable, str(script), str(path), str(DEC), e2], capture_output=True, text=True, timeout=90)
    con = sqlite3.connect(str(path))
    integ = con.execute("pragma integrity_check").fetchone()[0]
    led, fills = state(con)
    at2 = DEC + 3705
    books = {"KRW-VC1": qbook([(110.0, 20000.0)], at2), "KRW-VC2": qbook([(220.0, 20000.0)], at2)}
    nrec = R._process_exits(con, R._open_positions(con), books, at2, "v", "tvc")
    con.commit()
    led2, fills2 = state(con)
    ok = (p.returncode == 9 and integ == "ok" and led2["KRW-VC1"]["exit_price"] is not None
          and led2["KRW-VC2"]["exit_price"] is not None
          and all((fills2.get(s) or (0, 0))[0] == 1 for s in ("KRW-VC1", "KRW-VC2")))
    chk("A_p0_1", "independent_crash_recovery", ok,
        dict(rc=p.returncode, integrity=integ, recovery_run=nrec, fills={k: v[0] for k, v in fills2.items()}))
    con.close()

    # 통합: tick 안에서 청산 → ticks.exits_filled == exits_filled_persisted
    R.DIAG = ROOT
    d = VDIR / "tick_state"
    d.mkdir(parents=True, exist_ok=True)
    db = VDIR / "tick_integration.db"
    for suf in ("", "-wal", "-shm"):
        f = Path(str(db) + suf)
        if f.exists():
            f.unlink()
    con = R.open_db(db, "test")
    now = time.time()
    Cn = int(now // 300) * 300
    decn = Cn + R.DECISION_LAG_S
    eid = R.event_id_for("UP", "KRW-TICK", "P1_rule_struct", R.iso(decn), R.iso(Cn))
    row = dict(event_id=eid, market="UP", symbol="KRW-TICK", strategy_id="P1_rule_struct", signal_id="s",
               decision_at=R.iso(decn), first_received_at=R.iso(decn - 5), feature_available_at=R.iso(decn - 3),
               feature_cutoff=R.iso(Cn), model_version="m", model_sha256="0" * 64, prediction_target="t",
               prediction_horizon="PT60M", entry_decision_at=R.iso(decn), entry_price=100.0,
               entry_price_source="ws_orderbook:ask_vwap_1m", entry_quote_received_at=R.iso(now - 4000),
               entry_filled_krw=R.ORDER_KRW, entry_filled_qty=10000.0, remaining_qty=10000.0,
               cum_exit_qty=0.0, cum_exit_proceeds_krw=0.0, cum_realized_pnl_krw=0.0, entry_fill_ratio=1.0,
               fill_status="filled_ws_ask_vwap", exit_reason="pending_maturity", maturity_status="immature",
               data_provenance=R.PROV, round_at=R.iso(Cn), run_id="x", tick_id="x", created_at=R.now_iso(),
               accounting_version=R.QTY_ACCOUNTING_VERSION)
    R.insert_signal(con, row, "x", "x", now - 3600)
    con.commit()
    con.close()
    orig_ws = R.ws_collect_sync
    R.ws_collect_sync = lambda *a, **k: dict(books={"KRW-TICK": qbook([(110.0, 20000.0)], time.time())},
                                             candles={}, messages=3, errors=[])
    try:
        out = R.tick(db, d, mode="test", max_sec=40, now=time.time(), want_ws=True, run_source="verify")
    finally:
        R.ws_collect_sync = orig_ws
    con = sqlite3.connect(str(db))
    got = con.execute("select exits_filled,exits_filled_persisted,exit_count_match,errors from ticks"
                      " order by run_at desc limit 1").fetchone()
    con.close()
    chk("A_p0_1", "tick_row_count_verified", got and got[0] == 1 and got[1] == 1 and got[2] == 1
        and (got[3] or "[]") == "[]", dict(ticks_row=got, exit_eval=out.get("exit_eval", {}).get("exits_filled")))


CRASH_SRC = r"""
import importlib.util, os, sqlite3, sys
sys.path.insert(0, "<WORKSPACE>/research")
spec = importlib.util.spec_from_file_location("vcrash", "<WORKSPACE>/research/p55_prospective_shadow_runner.py")
R = importlib.util.module_from_spec(spec); spec.loader.exec_module(R)
db, dec, target = sys.argv[1], float(sys.argv[2]), sys.argv[3]
con = sqlite3.connect(db, timeout=20)
orig_one, orig_ev = R._process_one_exit, R.add_event
R._process_one_exit = lambda *a, **k: orig_one(*a, **k)
def ev(con_, eid, kind, payload):
    if eid == target and str(kind).startswith("exit"):
        os._exit(9)
    return orig_ev(con_, eid, kind, payload)
R.add_event = ev
at = dec + 3700.0
bk = lambda p: dict(best_bid=p, best_ask=p * 1.001, bid_vwap=p, ask_vwap=p * 1.001, bid_fill_krw=2e6,
                    ask_fill_krw=2e6, bid_fillable_1m=True, ask_fillable_1m=True, spread_pct=0.1, levels=30,
                    bids=[(p, 20000.0)], asks=[(p * 1.001, 1e9)], observed_at=int(at - 1), received_at=at,
                    source="upbit_public_ws_orderbook30")
R._process_exits(con, R._open_positions(con), {"KRW-VC1": bk(110.0), "KRW-VC2": bk(220.0)}, at, "v", "tvc")
con.commit()
print("no_crash")
"""


# ── B. P0-2 ─────────────────────────────────────────────────────────────────
def part_B():
    txt = WRAPPER.read_text(encoding="utf-8") if WRAPPER.exists() else ""
    chk("B_p0_2", "wrapper_has_flock_mktemp_trap",
        "flock -w" in txt and "mktemp" in txt and "trap cleanup" in txt
        and 'OUT="$STATE/.tick_stdout.json"' not in txt and 'LOG.tmp' not in txt,
        dict(flock="flock -w" in txt, mktemp=txt.count("mktemp"), fixed_stdout_absent='.tick_stdout.json"' not in txt,
             fixed_rotation_absent="LOG.tmp" not in txt))
    w = load(P0W_JSON) or {}
    lb = w.get("locked_batch") or {}
    lg = w.get("legacy_batch") or {}
    chk("B_p0_2", "stress_all_pass", (w.get("summary") or {}).get("failed") == 0, w.get("summary"))
    chk("B_p0_2", "locked_serialized_no_collision",
        lb.get("db_rows") == w.get("concurrency") and lb.get("overlaps") == 0 and lb.get("corrupt") == 0
        and not lb.get("leftovers") and lb.get("logged_json") == w.get("concurrency"),
        lb)
    chk("B_p0_2", "legacy_collision_observed",
        (lg.get("logged_json", 0) < w.get("concurrency", 0)) or (lg.get("locked", 0) > 0) or (lg.get("overlaps", 0) > 0),
        lg)
    cur_sha = sha(ACTION / "check.sh")
    chk("B_p0_2", "scheduled_check_sh_untouched", cur_sha == w.get("check_sh_sha256") and cur_sha is not None,
        dict(now=cur_sha, stress_recorded=w.get("check_sh_sha256")))

    # 지금 다시 4개 동시 실행(독립 확인)
    d = VDIR / "b_live"
    st = d / "state"
    if d.exists():
        import shutil
        shutil.rmtree(d)
    st.mkdir(parents=True, exist_ok=True)
    db = d / "b.db"
    con = sqlite3.connect(str(db))
    con.execute("create table t(id integer primary key, marker text, pid integer, t0 real, t1 real)")
    con.commit()
    con.close()
    stub = d / "stub.py"
    stub.write_text(STUB, encoding="utf-8")
    procs = []
    for i in range(4):
        env = dict(os.environ)
        env.update(P56_STATE_DIR=str(st), P56_WATCHDOG="0", P56_LOCK_WAIT="20", P56_STUB_DB=str(db),
                   P56_STUB_MARKER="V-%02d" % i, P56_STUB_SLEEP="0.35",
                   P56_STUB_ECHO=str(d / ("e%02d.jsonl" % i)),
                   P56_RUNNER_CMD="python3 %s" % stub)
        procs.append(subprocess.Popen(["sh", str(WRAPPER)], env=env, stdout=subprocess.DEVNULL,
                                      stderr=subprocess.DEVNULL))
    rcs = [p.wait(timeout=90) for p in procs]
    rows = []
    for i in range(4):
        f = d / ("e%02d.jsonl" % i)
        if f.exists():
            for ln in f.read_text(encoding="utf-8").splitlines():
                try:
                    rows.append(json.loads(ln))
                except Exception:  # noqa: BLE001
                    pass
    iv = sorted((r["t0"], r["t1"]) for r in rows)
    ov = sum(1 for i in range(1, len(iv)) if iv[i][0] < iv[i - 1][1] - 1e-6)
    con = sqlite3.connect(str(db))
    nrows = con.execute("select count(*) from t").fetchone()[0]
    con.close()
    leftovers = [p.name for p in st.iterdir() if p.name.startswith(".tick_stdout.") or p.name.endswith(".tmp")]
    chk("B_p0_2", "independent_four_way_serialized",
        all(r == 0 for r in rcs) and len(rows) == 4 and nrows == 4 and ov == 0 and not leftovers,
        dict(rcs=rcs, runs=len(rows), db_rows=nrows, overlaps=ov, leftovers=leftovers))

    ops = load(OPS_JSON) or {}
    rs = ops.get("run_source") or {}
    stt = ops.get("shadow_state") or {}
    total = stt.get("ticks") or 0
    counted = sum((rs.get("counts") or {}).values())
    chk("B_p0_2", "run_source_recorded_vs_estimated_split",
        bool(rs) and counted == total and (rs.get("recorded_rows") or 0) > 0
        and all((r.get("confidence") == "recorded") for r in (rs.get("rows") or []) if r.get("recorded")),
        dict(recorded=rs.get("recorded_rows"), estimated=rs.get("estimated_rows"), counts=rs.get("counts"),
             note=rs.get("note")))


STUB = r"""
import json, os, sqlite3, sys, time
db = os.environ["P56_STUB_DB"]; marker = os.environ["P56_STUB_MARKER"]
sleep_s = float(os.environ.get("P56_STUB_SLEEP", "0.35"))
echo = os.environ.get("P56_STUB_ECHO")
t0 = time.time()
time.sleep(sleep_s)
locked, err = False, None
try:
    con = sqlite3.connect(db, timeout=0.0)
    try:
        con.execute("insert into t(marker,pid,t0,t1) values(?,?,?,?)", (marker, os.getpid(), t0, time.time()))
        con.commit()
    finally:
        con.close()
except sqlite3.OperationalError as e:
    locked, err = True, str(e)[:80]
row = dict(marker=marker, pid=os.getpid(), t0=t0, t1=time.time(), db_locked=locked, err=err)
if echo:
    with open(echo, "a", encoding="utf-8") as f:
        f.write(json.dumps(row) + "\n")
print(json.dumps(row))
"""


# ── C. P1-WS ────────────────────────────────────────────────────────────────
def _ts(s):
    return int(R.parse_iso(s))


def independent_item(sym, bar_ts, dec, raw_map):
    """v3 규칙을 **다시 구현**해 감사 시리즈와 특징 참조 봉의 가용성을 재검증한다(v3 함수 미사용)."""
    C = int(bar_ts) + 60
    con = R.connect_ro()
    rows = con.execute("select ts_kst,open,high,low,close,volume from candles_1m where market=? and ts_kst>=?"
                       " order by ts_kst", (sym, R.iso(C - R.BAR_LOOKBACK_S)[:19])).fetchall()
    rc = {int(b): int(a) for b, a in con.execute(
        "select bar_ts,received_at from bar_receipts where market=? and bar_ts>=?",
        (sym, int(C - R.BAR_LOOKBACK_S))).fetchall()}
    con.close()
    series, avail = [], {}
    for r in rows:
        bt = _ts(r[0])
        ra = rc.get(bt)
        if ra is not None and ra > dec:
            continue
        if ra is None and (dec - (bt + 60)) < 3 * 3600:
            continue
        series.append((r[0], r[1], r[2], r[3], r[4], r[5]))
        avail[bt] = ra if ra is not None else None
    w = raw_map.get((sym, int(bar_ts)))
    if w and float(w["close_detected_at"]) <= dec:
        series = [r for r in series if _ts(r[0]) != int(w["bar_ts"])]
        series.append((R.iso(int(w["bar_ts"]))[:19], w["open"], w["high"], w["low"], w["close"], w["volume"]))
        series.sort(key=lambda r: r[0])
        avail[int(w["bar_ts"])] = float(w["close_detected_at"])
    ts = np.array([_ts(r[0]) for r in series], dtype=np.int64)
    refs, j = V2.feature_bars(ts, C)
    late = unaudited = 0
    used = set()
    for name, idxs in (refs or {}).items():
        for i in idxs:
            bt = int(ts[i])
            used.add(bt)
            a = avail.get(bt)
            if a is None:
                unaudited += 1
            elif a > dec:
                late += 1
    return dict(series_len=len(series), refs=len(used), late=late, unaudited=unaudited,
                as_of=(int(ts[-1]) if len(ts) else None))


def part_C():
    w = load(WS_JSON) or {}
    s = w.get("summary") or {}
    items = w.get("items") or []
    chk("C_ws", "summary_present", bool(s) and s.get("compared") == 250, dict(compared=s.get("compared")))
    before = s.get("before_v2_as_measured") or {}
    chk("C_ws", "before_3_of_250_from_v2_artifact",
        before.get("symbols_with_late_feature_bars") == 3 and before.get("compared") == 250
        and sorted(before.get("symbols") or []) == ["KRW-BLEND", "KRW-ENS", "KRW-ETC"],
        before)
    after = s.get("after_v3_rule") or {}
    chk("C_ws", "after_0_of_250",
        after.get("symbols_with_late_feature_bars") == 0 and after.get("late_feature_refs") == 0
        and all((i.get("feature_refs_violation") or 0) == 0 for i in items), after)
    chk("C_ws", "all_ws_bars_final_only", items and all(i.get("ws_bar_final") == 1 for i in items),
        dict(items=len(items)))
    # 독립 재계산(무작위 12건 + 원 위반 3종목)
    raw = {}
    for ln in V2_RAW.read_text(encoding="utf-8").splitlines():
        try:
            b = json.loads(ln)
            raw[(b["symbol"], int(b["bar_ts"]))] = b
        except Exception:  # noqa: BLE001
            continue
    picks = [i for i in items if i["symbol"] in ("KRW-BLEND", "KRW-ENS", "KRW-ETC")]
    step = max(1, len(items) // 12)
    picks += items[::step][:12]
    seen, worse = set(), []
    for i in picks:
        k = (i["symbol"], i["bar_ts"])
        if k in seen:
            continue
        seen.add(k)
        r = independent_item(i["symbol"], _ts(i["bar_ts"]), _ts(i["decision_at"]), raw)
        if r["late"] != 0 or r["series_len"] != i.get("bars_in_audited_series"):
            worse.append(dict(item=k, recomputed=r, recorded=dict(bars=i.get("bars_in_audited_series"),
                                                                  late=i.get("feature_refs_violation"))))
    chk("C_ws", "independent_recompute_zero_violations", not worse,
        dict(checked=len(seen), mismatches=worse[:3]))
    # 원 위반 3종목이 실제로 특징이 달라졌는지(필터가 작동했다는 증거)
    orig = [i for i in items if i["symbol"] in ("KRW-BLEND", "KRW-ENS", "KRW-ETC")]
    per_sym = {}
    for i in orig:
        per_sym.setdefault(i["symbol"], []).append(i.get("feature_max_abs_diff") or 0)
    chk("C_ws", "original_three_changed_by_filter",
        sorted(per_sym) == ["KRW-BLEND", "KRW-ENS", "KRW-ETC"] and all(max(v) > 0 for v in per_sym.values()),
        dict(max_diff_per_symbol={k: max(v) for k, v in per_sym.items()},
             items=[(i["symbol"], i["round_at"], i.get("feature_max_abs_diff"), i.get("signal_equal")) for i in orig][:12]))
    # 부분봉 분리: v3 의 실제 분류기(load_raw)에 합성 봉을 넣어 확인
    import p56_ws_feature_v3 as X
    tmp = VDIR / "syn_raw.jsonl"
    base = 1700000000
    bars = [dict(symbol="KRW-FIN", bar_ts=base, open=1, high=2, low=1, close=2, volume=10,
                 close_detected_at=base + 61, messages=5),
            dict(symbol="KRW-NONE", bar_ts=base, open=1, high=2, low=1, close=2, volume=10,
                 close_detected_at=None, messages=3),
            dict(symbol="KRW-EARLY", bar_ts=base, open=1, high=2, low=1, close=2, volume=10,
                 close_detected_at=base + 30, messages=2)]
    tmp.write_text("\n".join(json.dumps(b) for b in bars) + "\n", encoding="utf-8")
    orig_raw = X.V2_RAW
    X.V2_RAW = tmp
    try:
        lr = X.load_raw()
    finally:
        X.V2_RAW = orig_raw
    got = dict(final=sorted(k[0] for k in lr["final"]), incomplete=sorted(x["symbol"] for x in lr["incomplete"]))
    chk("C_ws", "incomplete_bar_classifier",
        got["final"] == ["KRW-FIN"] and got["incomplete"] == ["KRW-EARLY", "KRW-NONE"], got)
    # 시드 통일(2일)
    src = WS_V3.read_text(encoding="utf-8")
    threes = [ln.strip() for ln in src.splitlines() if "3 * 3600" in ln]
    chk("C_ws", "seed_unified_two_days",
        X.SEED_S == R.BAR_LOOKBACK_S == 2 * 86400 and src.count("C - SEED_S") >= 3
        and len(threes) == 2 and any("COLLECTOR_LAG_BOUND_S" in t for t in threes)
        and any("seed3h" in t or "lo = C - 3 * 3600" in t for t in threes),
        dict(seed_s=X.SEED_S, lookback=R.BAR_LOOKBACK_S, seed_uses=src.count("C - SEED_S"),
             three_hour_lines=threes,
             note="3h 는 (a) 수신기록 없는 봉의 보수 상한 (b) 3h vs 2일 비교 함수에만 쓰인다. 시드·수신기록 창은 2일."))
    chk("C_ws", "seed_gap_measured",
        bool((s.get("seed_gap_now") or {}).get("compared")) or bool((s.get("seed_3h_vs_2d") or {}).get("compared")),
        dict(in250=s.get("seed_3h_vs_2d"), now=s.get("seed_gap_now")))
    # 원장 분리
    con = ro(WS_LEDGER) if WS_LEDGER.exists() else None
    cols = [c[1] for c in con.execute("pragma table_info(ws_v3)")] if con else []
    n = con.execute("select count(*),count(distinct strategy_version),min(data_provenance) from ws_v3").fetchone() if con else (0, 0, None)
    n_latest = con.execute("select count(*) from ws_v3 where at=(select max(at) from ws_v3)").fetchone()[0] if con else 0
    con.close() if con else None
    live = ro(LIVE)
    live_ws = live.execute("select count(*) from ledger where strategy_id like 'ws_%' or data_provenance like 'ws_%'").fetchone()[0]
    live_n = live.execute("select count(*) from ledger").fetchone()[0]
    live.close()
    chk("C_ws", "ledger_separated", n[0] >= 250 and n_latest == 250 and n[1] == 1 and n[2] == "ws_feature_research_v3"
        and "exit_price" not in cols and "entry_price" not in cols and "realized_return" not in cols and live_ws == 0,
        dict(rows_total=n[0], rows_latest_batch=n_latest, versions=n[1], provenance=n[2],
             pnl_columns_absent=("exit_price" not in cols), live_ws_rows=live_ws, live_ledger_rows=live_n))


# ── D. P4/P5 ────────────────────────────────────────────────────────────────
def part_D():
    ops = load(OPS_JSON) or {}
    st = ops.get("shadow_state") or {}
    p57 = st.get("p5_7") or {}
    # 독립 재계산: 운영 원장(ro)
    con = ro(LIVE)
    n_led = con.execute("select count(*) from ledger where data_provenance=?", (R.PROV,)).fetchone()[0]
    n_closed = con.execute("select count(*) from ledger where data_provenance=? and exit_price is not null",
                           (R.PROV,)).fetchone()[0]
    sums = con.execute("select coalesce(sum(signals_emitted),0),coalesce(sum(entries_filled),0),"
                       "coalesce(sum(exits_filled),0),coalesce(sum(ws_orderbooks),0),"
                       "coalesce(sum(ws_messages),0),coalesce(sum(live_quote_symbols),0) from ticks").fetchone()
    n_ticks = con.execute("select count(*) from ticks").fetchone()[0]
    o429 = con.execute("select max(ops_429_total),min(ops_429_total),coalesce(sum(ops_429_delta),0) from ticks").fetchone()
    errs = con.execute("select count(*) from ticks where errors not in ('[]','') and errors is not null").fetchone()[0]
    gapped = con.execute("select count(*) from ticks where tick_gap_min>12").fetchone()[0]
    meta = dict(con.execute("select key,value from meta"))
    con.close()
    chk("D_ops", "p5_7_matches_live_db",
        p57.get("new_shadow_trades") == n_led and p57.get("entries_filled") == sums[1]
        and p57.get("signals_emitted") == sums[0] and p57.get("exits_filled") == sums[2]
        and (p57.get("full_quote_observations") or {}).get("orderbook_snapshots") == sums[3],
        dict(recorded=p57, live=dict(ledger=n_led, closed=n_closed, signals=sums[0], entries=sums[1],
                                     exits=sums[2], ws_orderbooks=sums[3], ws_messages=sums[4],
                                     live_quote_symbols=sums[5], ticks=n_ticks)))
    chk("D_ops", "no_new_shadow_trade_since_start", n_led == 0 and sums[1] == 0,
        dict(ledger=n_led, entries=sums[1], prospective_start_at=meta.get("prospective_start_at"),
             note="프로스펙티브 시작 이후 신규 Shadow 거래 0건"))
    chk("D_ops", "no_data_loss_no_errors", errs == 0 and gapped == 0,
        dict(error_ticks=errs, gaps_over_12min=gapped,
             rounds=st.get("rounds")))
    chk("D_ops", "ops_429_unchanged", o429[0] == o429[1] and (o429[2] or 0) == 0,
        dict(total_max=o429[0], total_min=o429[1], delta_sum=o429[2]))
    ou = ops.get("ops_unchanged") or {}
    chk("D_ops", "collector_and_frozen_untouched",
        all((ou["collector_check.sh"] or {}).get(k) for k in ("sha256",))
        and ou["collector_check.sh"]["older_than_task_start"] is True
        and ou["frozen_prototypes.json"]["older_than_task_start"] is True
        and ou["p54_frozen_code.py"]["older_than_task_start"] is True
        and ou["frozen_param_match"]["equal"] is True and ou["frozen_code_match"]["equal"] is True,
        dict(collector=ou.get("collector_check.sh"), frozen=ou.get("frozen_prototypes.json"),
             param_equal=(ou.get("frozen_param_match") or {}).get("equal"),
             code_equal=(ou.get("frozen_code_match") or {}).get("equal")))
    ar = ops.get("archive") or {}
    chk("D_ops", "archive_built_but_not_auto_loaded",
        ar.get("exists") is True and (ar.get("counts") or {}).get("events", 0) >= 0
        and ar.get("auto_ingest") is False, dict(counts=ar.get("counts"), auto_ingest=ar.get("auto_ingest"),
                                                last=ar.get("last_ingest"), mtime=ar.get("mtime")))
    # diff 범위(운영 파일 수정이 P0-1 4개 지점에만 국한)
    old = LEGACY.read_text(encoding="utf-8").splitlines()
    new = RUNNER.read_text(encoding="utf-8").splitlines()
    hunks, cur = [], None
    changed = 0
    for ln in difflib.unified_diff(old, new, n=0, lineterm=""):
        if ln.startswith("@@"):
            m = re.match(r"@@ -(\d+)(?:,\d+)? \+(\d+)", ln)
            hunks.append(int(m.group(1)) if m else -1)
        elif ln.startswith(("+", "-")) and not ln.startswith(("+++", "---")):
            changed += 1
    allowed = [(700, 780), (1180, 1270), (1470, 1520), (1550, 1620)]
    in_scope = all(any(lo <= h <= hi for lo, hi in allowed) for h in hunks)
    chk("D_ops", "runner_diff_limited_to_p0_1",
        bool(hunks) and in_scope and changed <= 70,
        dict(hunks=hunks, changed_lines=changed, expected="EXTRA_COLUMNS · _process_exits · tick 청산검증 · ticks 행"))
    sc = ops.get("storage_cpu") or {}
    disk = sc.get("disk") or {}
    chk("D_ops", "storage_bounded",
        (disk.get("p56_track_a_bytes") or 0) < 100 * 1024 * 1024 and (disk.get("live_db_bytes") or 0) < 8 * 1024 * 1024,
        dict(p56=disk.get("p56_track_a_bytes"), live=disk.get("live_db_bytes"), mirror=disk.get("mirror_db_bytes"),
             archive=disk.get("archive_bytes")))
    cpu = sc.get("cpu") or {}
    chk("D_ops", "cpu_within_tick_budget",
        (cpu.get("production_tick_elapsed_ms") or {}).get("p50", 0) < 24000
        and (cpu.get("duty_cycle_pct") or 0) < 15,
        dict(prod=cpu.get("production_tick_elapsed_ms"), duty=cpu.get("duty_cycle_pct"),
             isolated=cpu.get("isolated_tick")))
    rel = ops.get("operating_structure") or {}
    chk("D_ops", "operating_structure_compared",
        bool(rel.get("options")) and len(rel["options"]) >= 2 and bool(rel.get("recommendation")),
        dict(options=[o["name"] for o in rel.get("options") or []]))


def main():
    t0 = time.time()
    print("[제56차 트랙A 독립 검증]")
    part_A()
    part_B()
    part_C()
    part_D()
    groups = {}
    for c in CHECKS:
        g = groups.setdefault(c["section"], dict(total=0, passed=0))
        g["total"] += 1
        g["passed"] += 1 if c["ok"] else 0
    summary = dict(total=len(CHECKS), passed=sum(1 for c in CHECKS if c["ok"]),
                   failed=sum(1 for c in CHECKS if not c["ok"]), groups=groups,
                   elapsed_s=round(time.time() - t0, 1))
    out = dict(schema="p56-track-a/verify/1.0.0", at=time.strftime("%Y-%m-%dT%H:%M:%S+09:00"),
               task="제56차 트랙A — SAVEPOINT·실행충돌차단·WS시각정합·장기운영",
               artifacts=dict(p0=str(P0_JSON), p0_wrapper=str(P0W_JSON), ws_v3=str(WS_JSON),
                              ops=str(OPS_JSON), runner=str(RUNNER), runner_sha256=sha(RUNNER),
                              runner_backup=str(LEGACY), runner_backup_sha256=sha(LEGACY),
                              wrapper=str(WRAPPER), wrapper_sha256=sha(WRAPPER),
                              ws_v3_script=str(WS_V3), ws_v3_script_sha256=sha(WS_V3)),
               summary=summary, checks=CHECKS)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    print(json.dumps(summary, ensure_ascii=False, indent=1))
    return 0 if summary["failed"] == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
