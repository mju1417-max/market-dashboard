#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""p56_p0_savepoint_tests.py — 제56차 P0-1: `_process_exits()` 포지션별 SAVEPOINT 회귀·장애주입 시험

하는 일
  · `p55_prospective_shadow_runner._process_exits` 를 **격리 테스트 DB**(research/.p56_track_a/p0/)에서만
    실제로 호출해, 포지션별 SAVEPOINT 격리가 지켜지는지 6개 묶음으로 검증한다.
    ① 서로 다른 포지션 3개 중 1개 예외(예외 위치 3종: 진입 전 / exit_fills INSERT 후 / ledger UPDATE 후)
    ② 부분 청산 후 예외  ③ 청산 원장 INSERT 후 예외(고아 행 0)  ④ 재실행 중복 청산 0건
    ⑤ 크래시(os._exit) 복구  ⑥ 전체 포지션 수량·원금 회계 불변식
  · 같은 시나리오를 수정 전 백업본(`research/.bak_p56_pre_p0_20261122.py`)으로도 돌려
    **수정 전 결함(반환 2 vs 영속 1)** 을 재현한다(수정이 실제로 무엇을 고쳤는지의 증거).
  · 운영 원장(state/prospective_shadow.db)·수집기·check.sh 는 건드리지 않는다(읽기조차 하지 않는다).

실행: python3 research/p56_p0_savepoint_tests.py
결과: research/.p56_track_a/p0_savepoint_fault_injection.json
"""
from __future__ import annotations

import importlib.util
import json
import os
import sqlite3
import subprocess
import sys
from pathlib import Path

RES = Path("<WORKSPACE>/research")
sys.path.insert(0, str(RES))
ROOT = RES / ".p56_track_a"
OUT_DIR = ROOT / "p0"
OUT = ROOT / "p0_savepoint_fault_injection.json"
RUNNER = RES / "p55_prospective_shadow_runner.py"
LEGACY = RES / ".bak_p56_pre_p0_20261122.py"

RESULTS: list[dict] = []


def rec(group, name, ok, detail=None):
    RESULTS.append(dict(group=group, name=name, ok=bool(ok), detail=detail))
    print(("  PASS " if ok else "  FAIL ") + "%s/%s" % (group, name))
    return ok


def load_runner(path):
    spec = importlib.util.spec_from_file_location("p56_p0_%d" % (abs(hash(str(path))) % 100000), path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


R = load_runner(RUNNER)


def fresh_db(name):
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    p = OUT_DIR / (name + ".db")
    for suf in ("", "-wal", "-shm"):
        f = Path(str(p) + suf)
        if f.exists():
            f.unlink()
    con = sqlite3.connect(str(p), timeout=20)
    con.executescript(R.LEDGER_DDL)
    R.ensure_columns(con)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA synchronous=NORMAL")
    con.commit()
    return con, p


DEC = 1795317000.0            # 2026-11-22 12:10:00 KST 근처의 고정 시각(결정론)
C = DEC - R.DECISION_LAG_S


def add_pos(con, sym, entry=100.0, krw=R.ORDER_KRW, qty=None, age_s=3900, tag=""):
    """미청산 포지션 1개를 append-only 원장에 넣는다(청산 경로만 시험하기 위한 최소 필드)."""
    eid = R.event_id_for("UP", sym, "P1_rule_struct", R.iso(DEC), R.iso(C))
    q = float(qty if qty is not None else krw / entry)
    row = dict(event_id=eid, market="UP", symbol=sym, strategy_id="P1_rule_struct",
               signal_id="p56-" + sym + tag, decision_at=R.iso(DEC), first_received_at=R.iso(DEC - 5),
               feature_available_at=R.iso(DEC - 3), feature_cutoff=R.iso(C), model_version="frozen-p1",
               model_sha256="0" * 64, predicted_probability=0.5, prediction_target="surge_5pct",
               prediction_horizon="PT15M", predicted_return=0.05, entry_decision_at=R.iso(DEC),
               entry_quote_received_at=R.iso(DEC - age_s), entry_price=float(entry),
               entry_price_source="ws_orderbook:ask_vwap_1m", entry_filled_krw=float(krw),
               entry_fill_ratio=1.0, entry_filled_qty=q, remaining_qty=q, cum_exit_qty=0.0,
               cum_exit_proceeds_krw=0.0, cum_realized_pnl_krw=0.0, exit_reason="pending_maturity",
               fill_status="filled_ws_ask_vwap", maturity_status="immature", data_provenance=R.PROV,
               round_at=R.iso(C), run_id="p56-test", tick_id="tk-p56", created_at=R.now_iso(),
               accounting_version=R.QTY_ACCOUNTING_VERSION)
    ok = R.insert_signal(con, row, "p56-test", "tk-p56", DEC - 3600)
    con.commit()
    return eid if ok else None


def qbook(prices, at, age=1.0):
    """prices: [(가격, 코인수량)] — 실제 bid 사다리 형태."""
    krw = sum(p * s for p, s in prices)
    top = prices[0][0]
    return dict(best_bid=top, best_ask=top * 1.001, bid_vwap=top, ask_vwap=top * 1.001, bid_fill_krw=krw,
                ask_fill_krw=krw, bid_fillable_1m=krw >= R.ORDER_KRW, ask_fillable_1m=krw >= R.ORDER_KRW,
                bid_fill_ratio=min(1.0, krw / R.ORDER_KRW), ask_fill_ratio=min(1.0, krw / R.ORDER_KRW),
                spread_pct=0.1, levels=len(prices), bids=list(prices), asks=[(top * 1.001, 1e9)],
                observed_at=int(at - age), received_at=float(at), source="upbit_public_ws_orderbook30")


def positions_of(con):
    return R._open_positions(con)


def db_state(con):
    """원장·체결 원장의 회계 상태를 한 번에 읽는다(수정 없음)."""
    out = {}
    for eid, sym, epx, eqty, rem, cumq, cump, cum_pnl, expx, ret, st, ms in con.execute(
            "select event_id, symbol, entry_price, coalesce(entry_filled_qty,0), coalesce(remaining_qty,0),"
            " coalesce(cum_exit_qty,0), coalesce(cum_exit_proceeds_krw,0), coalesce(cum_realized_pnl_krw,0),"
            " exit_price, realized_return, exit_fill_status, maturity_status from ledger order by symbol"):
        out[sym] = dict(event_id=eid, entry_price=epx, entry_qty=eqty, remaining_qty=rem, cum_exit_qty=cumq,
                        cum_proceeds=cump, cum_pnl=cum_pnl, exit_price=expx, realized_return=ret,
                        exit_fill_status=st, maturity_status=ms)
    fills = {}
    for eid, sym, kind, q, krw, leg, cumq, cump, cumpnl in con.execute(
            "select event_id, symbol, fill_kind, exit_qty, exit_krw, leg_pnl_krw, cum_qty_sold,"
            " cum_proceeds_krw, cum_realized_pnl_krw from exit_fills order by fill_id"):
        fills.setdefault(sym, []).append(dict(event_id=eid, kind=kind, qty=q, krw=krw, leg_pnl=leg,
                                              cum_qty=cumq, cum_proceeds=cump, cum_pnl=cumpnl))
    return out, fills


def audit(con, label, expect_closed=(), expect_open=(), max_fill_per_pos=1):
    """수량·원금 회계 불변식. 모든 시험 뒤에 반드시 통과해야 한다."""
    led, fills = db_state(con)
    bad = []
    # (1) 수량 보존: entry_qty == cum_exit_qty + remaining_qty
    for sym, r in led.items():
        if abs(r["entry_qty"] - (r["cum_exit_qty"] + r["remaining_qty"])) > max(1e-9, r["entry_qty"] * 1e-9):
            bad.append("qty_not_conserved:%s:%s" % (sym, r))
        # (2) exit_fills 합 == 누적 청산 수량·금액
        fs = fills.get(sym) or []
        if fs:
            if abs(sum(f["qty"] for f in fs) - r["cum_exit_qty"]) > max(1e-9, r["entry_qty"] * 1e-9):
                bad.append("fills_qty_sum_mismatch:%s" % sym)
            if abs(sum(f["krw"] for f in fs) - r["cum_proceeds"]) > 1e-3:
                bad.append("fills_krw_sum_mismatch:%s" % sym)
            if abs(sum(f["leg_pnl"] for f in fs) - r["cum_pnl"]) > 1e-3:
                bad.append("fills_pnl_sum_mismatch:%s" % sym)
            if len(fs) > max_fill_per_pos:
                bad.append("too_many_fills:%s:%d" % (sym, len(fs)))
        # (3) 청산된 행은 잔량 0·exit_price 존재, 미청산 행은 exit_price 없음
        if r["exit_price"] is not None:
            if abs(r["remaining_qty"]) > 1e-9:
                bad.append("closed_but_remaining:%s" % sym)
            if r["maturity_status"] != "matured":
                bad.append("closed_but_not_matured:%s" % sym)
        else:
            if r["maturity_status"] == "matured":
                bad.append("matured_without_exit_price:%s" % sym)
        # (4) 고아 exit_fills 금지
        for f in fs:
            if f["event_id"] != r["event_id"]:
                bad.append("orphan_fill:%s" % sym)
    # (5) 기대 상태
    for sym in expect_closed:
        r = led.get(sym)
        if not r or r["exit_price"] is None or abs(r["remaining_qty"]) > 1e-9:
            bad.append("expected_closed_not:%s" % sym)
    for sym in expect_open:
        r = led.get(sym)
        if not r or r["exit_price"] is not None:
            bad.append("expected_open_but_closed:%s" % sym)
    return rec("F_invariants", label, not bad, dict(violations=bad[:8], closed=expect_closed, open=expect_open))


def persisted_full_exits(con):
    return int(con.execute("select count(*) from ledger where exit_price is not null").fetchone()[0])


def patch(Rm, target_eid, mode):
    """Rm(모듈)의 청산 경로에 예외를 주입한다. 반환값은 원복 함수."""
    orig_one, orig_fill, orig_event = Rm._process_one_exit, Rm._record_exit_fill, Rm.add_event

    def one(con, p, books, now, run_id, tick_id, round_iso, diag):
        if mode == "before" and p.get("event_id") == target_eid:
            raise RuntimeError("injected_before_%s" % p.get("symbol"))
        return orig_one(con, p, books, now, run_id, tick_id, round_iso, diag)

    def fill(*a, **k):
        r = orig_fill(*a, **k)
        p = a[1]
        if mode == "after_fill_insert" and p.get("event_id") == target_eid:
            raise RuntimeError("injected_after_fill_insert_%s" % p.get("symbol"))
        return r

    def ev(con, event_id, kind, payload):
        if mode == "after_ledger_update" and event_id == target_eid and str(kind).startswith("exit"):
            raise RuntimeError("injected_after_ledger_update_%s" % event_id)
        return orig_event(con, event_id, kind, payload)

    Rm._process_one_exit, Rm._record_exit_fill, Rm.add_event = one, fill, ev

    def undo():
        Rm._process_one_exit, Rm._record_exit_fill, Rm.add_event = orig_one, orig_fill, orig_event
    return undo


# ── ① 포지션 3개 중 1개 예외 (예외 위치 3종) ────────────────────────────────
def t1_three_positions(mode):
    con, path = fresh_db("t1_%s" % mode)
    eA = add_pos(con, "KRW-AAA", entry=100.0)
    eB = add_pos(con, "KRW-BBB", entry=200.0, age_s=3800)
    eC = add_pos(con, "KRW-CCC", entry=50.0, age_s=3700)
    at = DEC + 3700
    books = {"KRW-AAA": qbook([(110.0, 20000.0)], at),        # +10% → target
             "KRW-BBB": qbook([(220.0, 20000.0)], at),
             "KRW-CCC": qbook([(52.5, 40000.0)], at)}         # +5% → target
    undo = patch(R, eB, mode)
    d = {}
    try:
        n = R._process_exits(con, positions_of(con), books, at, "p56", "tk-p56-t1", diag=d)
        con.commit()
    finally:
        undo()
    led, fills = db_state(con)
    per = persisted_full_exits(con)
    ok = (n == 2 and per == 2 and led["KRW-AAA"]["exit_price"] is not None
          and led["KRW-CCC"]["exit_price"] is not None and led["KRW-BBB"]["exit_price"] is None
          and len(fills.get("KRW-BBB") or []) == 0 and len(fills.get("KRW-AAA") or []) == 1
          and len(fills.get("KRW-CCC") or []) == 1)
    rec("A_isolation", "three_positions_%s" % mode, ok,
        dict(returned=n, persisted=per, diag=dict(exit_errors=d.get("exit_errors"), ok=d.get("exit_savepoint_ok"),
                                                  rolled=d.get("exit_savepoint_rolled_back")),
             B=led["KRW-BBB"], b_fills=len(fills.get("KRW-BBB") or [])))
    audit(con, "t1_%s" % mode, expect_closed=("KRW-AAA", "KRW-CCC"), expect_open=("KRW-BBB",))
    # ④ 재실행: 이미 닫힌 A·C 는 다시 청산되지 않고, B 만 1회 청산된다(중복 0)
    at2 = at + 5
    n2 = R._process_exits(con, positions_of(con), books, at2, "p56", "tk-p56-t1b")
    con.commit()
    led2, fills2 = db_state(con)
    ok2 = (n2 == 1 and persisted_full_exits(con) == 3
           and all(len(fills2.get(s) or []) == 1 for s in ("KRW-AAA", "KRW-BBB", "KRW-CCC")))
    rec("D_rerun", "rerun_after_%s" % mode, ok2,
        dict(returned=n2, persisted=persisted_full_exits(con), fills={k: len(v) for k, v in fills2.items()}))
    audit(con, "t1_rerun_%s" % mode, expect_closed=("KRW-AAA", "KRW-BBB", "KRW-CCC"))
    con.close()
    return path


# ── ② 부분 청산 후 예외 ─────────────────────────────────────────────────────
def t2_partial_then_error():
    con, path = fresh_db("t2_partial_then_error")
    eP = add_pos(con, "KRW-PART", entry=100.0)     # 10,000 코인
    eQ = add_pos(con, "KRW-FAIL", entry=100.0, age_s=3800)
    at = DEC + 3700
    # PART: +5% 이지만 bid 잔량이 4,000 코인뿐 → 부분 청산(4,000 매도, 6,000 유지)
    books = {"KRW-PART": qbook([(105.0, 4000.0)], at), "KRW-FAIL": qbook([(110.0, 20000.0)], at)}
    undo = patch(R, eQ, "after_ledger_update")
    d = {}
    try:
        n = R._process_exits(con, positions_of(con), books, at, "p56", "tk-p56-t2", diag=d)
        con.commit()
    finally:
        undo()
    led, fills = db_state(con)
    p = led["KRW-PART"]
    ok = (n == 0 and abs(p["cum_exit_qty"] - 4000.0) < 1e-9 and abs(p["remaining_qty"] - 6000.0) < 1e-9
          and p["exit_price"] is None and len(fills.get("KRW-PART") or []) == 1
          and (fills["KRW-PART"][0]["kind"] == "partial")
          and led["KRW-FAIL"]["exit_price"] is None and not (fills.get("KRW-FAIL") or []))
    rec("B_partial", "partial_persisted_other_rolled_back", ok,
        dict(returned=n, part=p, part_fills=fills.get("KRW-PART"), fail=led["KRW-FAIL"]))
    audit(con, "t2_partial", expect_open=("KRW-PART", "KRW-FAIL"))
    # 부분 청산 누적 뒤 재실행으로 잔량 전량 청산 → 누적 정합(2번째 체결이 잔량 6,000)
    at2 = at + 5
    books2 = {"KRW-PART": qbook([(105.0, 20000.0)], at2), "KRW-FAIL": qbook([(110.0, 20000.0)], at2)}
    n2 = R._process_exits(con, positions_of(con), books2, at2, "p56", "tk-p56-t2b")
    con.commit()
    led2, fills2 = db_state(con)
    q = led2["KRW-PART"]
    ok2 = (n2 == 2 and q["exit_price"] is not None and abs(q["remaining_qty"]) < 1e-9
           and abs(q["cum_exit_qty"] - 10000.0) < 1e-6
           and abs(sum(f["qty"] for f in fills2["KRW-PART"]) - 10000.0) < 1e-6
           and abs(q["realized_return"] - 5.0) < 1e-6)    # 50,000/1,000,000 → +5.0% (net 은 수수료 0.1% 차감 4.9%)
    rec("B_partial", "partial_then_full_cumulative", ok2,
        dict(returned=n2, part=q, legs=fills2["KRW-PART"]))
    audit(con, "t2_partial_full", expect_closed=("KRW-PART", "KRW-FAIL"), max_fill_per_pos=2)
    con.close()
    return path


# ── ③ 청산 원장 INSERT 후 예외 → 고아 행·부분 갱신 0 ───────────────────────
def t3_orphan_free():
    con, path = fresh_db("t3_orphan_free")
    eX = add_pos(con, "KRW-ORPH", entry=100.0)
    at = DEC + 3700
    books = {"KRW-ORPH": qbook([(110.0, 20000.0)], at)}
    undo = patch(R, eX, "after_fill_insert")
    d = {}
    try:
        n = R._process_exits(con, positions_of(con), books, at, "p56", "tk-p56-t3", diag=d)
        con.commit()
    finally:
        undo()
    led, fills = db_state(con)
    r = led["KRW-ORPH"]
    ok = (n == 0 and r["exit_price"] is None and abs(r["cum_exit_qty"]) < 1e-12
          and not (fills.get("KRW-ORPH") or [])
          and con.execute("select count(*) from events where kind like 'exit%'").fetchone()[0] == 0)
    rec("C_orphan", "fill_insert_rolled_back", ok,
        dict(returned=n, ledger=r, fills=fills.get("KRW-ORPH") or [],
             events=int(con.execute("select count(*) from events").fetchone()[0])))
    audit(con, "t3_orphan", expect_open=("KRW-ORPH",))
    con.close()
    return path


# ── ⑤ 크래시 복구: A 릴리스 후 B 도중 os._exit ──────────────────────────────
CRASH_SRC = r"""
import importlib.util, json, os, sqlite3, sys
sys.path.insert(0, "<WORKSPACE>/research")
spec = importlib.util.spec_from_file_location("p56crash", "<WORKSPACE>/research/p55_prospective_shadow_runner.py")
R = importlib.util.module_from_spec(spec); spec.loader.exec_module(R)
db, dec = sys.argv[1], float(sys.argv[2])
con = sqlite3.connect(db, timeout=20)
orig_one, orig_ev = R._process_one_exit, R.add_event
def one(con_, p, books, now, run_id, tick_id, round_iso, diag):
    return orig_one(con_, p, books, now, run_id, tick_id, round_iso, diag)
def ev(con_, event_id, kind, payload):
    if event_id == sys.argv[3] and str(kind).startswith("exit"):
        os._exit(9)          # 커밋 없이 프로세스 즉사(크래시)
    return orig_ev(con_, event_id, kind, payload)
R._process_one_exit, R.add_event = one, ev
at = dec + 3700.0
books = {"KRW-CR1": dict(best_bid=110.0, best_ask=110.1, bid_vwap=110.0, ask_vwap=110.1, bid_fill_krw=2e6,
                         ask_fill_krw=2e6, bid_fillable_1m=True, ask_fillable_1m=True, spread_pct=0.1,
                         levels=30, bids=[(110.0, 20000.0)], asks=[(110.1, 1e9)], observed_at=int(at - 1),
                         received_at=at, source="upbit_public_ws_orderbook30"),
         "KRW-CR2": dict(best_bid=220.0, best_ask=220.1, bid_vwap=220.0, ask_vwap=220.1, bid_fill_krw=2e6,
                         ask_fill_krw=2e6, bid_fillable_1m=True, ask_fillable_1m=True, spread_pct=0.1,
                         levels=30, bids=[(220.0, 20000.0)], asks=[(220.1, 1e9)], observed_at=int(at - 1),
                         received_at=at, source="upbit_public_ws_orderbook30")}
R._process_exits(con, R._open_positions(con), books, at, "p56", "tk-p56-crash")
con.commit()
print("no_crash")
"""


def t5_crash():
    con, path = fresh_db("t5_crash")
    e1 = add_pos(con, "KRW-CR1", entry=100.0)
    e2 = add_pos(con, "KRW-CR2", entry=200.0, age_s=3800)
    con.commit()
    con.close()
    script = OUT_DIR / "_crash_runner.py"
    script.write_text(CRASH_SRC, encoding="utf-8")
    p = subprocess.run([sys.executable, str(script), str(path), str(DEC), e2], capture_output=True, text=True, timeout=90)
    crash_rc = p.returncode
    con = sqlite3.connect(str(path), timeout=20)
    integ = con.execute("pragma integrity_check").fetchone()[0]
    led, fills = db_state(con)
    # 크래시 직후: A 는 RELEASE 로 커밋됐거나(영속) 아니면 미적용 — 어느 쪽이든 '깨진 상태'는 없어야 한다
    a_state = led["KRW-CR1"]["exit_price"] is not None
    ok_crash = (crash_rc == 9 and integ == "ok" and led["KRW-CR2"]["exit_price"] is None
                and not (fills.get("KRW-CR2") or []))
    rec("E_crash", "crash_leaves_consistent_state", ok_crash,
        dict(rc=crash_rc, integrity=integ, A_closed=a_state, B_closed=led["KRW-CR2"]["exit_price"] is not None,
             fills={k: len(v) for k, v in fills.items()}))
    audit(con, "t5_crash_after", expect_open=("KRW-CR2",))
    # 복구 실행: 남은 포지션을 정상 청산 → 각 포지션 체결 1건, 중복 0
    at = DEC + 3705
    books = {"KRW-CR1": qbook([(110.0, 20000.0)], at), "KRW-CR2": qbook([(220.0, 20000.0)], at)}
    n = R._process_exits(con, positions_of(con), books, at, "p56", "tk-p56-t5b")
    con.commit()
    led2, fills2 = db_state(con)
    ok_rec = (led2["KRW-CR1"]["exit_price"] is not None and led2["KRW-CR2"]["exit_price"] is not None
              and all(len(fills2.get(s) or []) == 1 for s in ("KRW-CR1", "KRW-CR2"))
              and n == (2 if not a_state else 1))
    rec("E_crash", "recovery_closes_each_position_once", ok_rec,
        dict(returned=n, persisted=persisted_full_exits(con), fills={k: len(v) for k, v in fills2.items()}))
    audit(con, "t5_crash_recovered", expect_closed=("KRW-CR1", "KRW-CR2"))
    con.close()
    return path


# ── 수정 전 백업본 대조(결함 재현) ─────────────────────────────────────────
def legacy_control():
    if not LEGACY.exists():
        return rec("X_legacy", "legacy_backup_present", False, str(LEGACY))
    L = load_runner(LEGACY)
    con, path = fresh_db("x_legacy")
    eA = add_pos(con, "KRW-AAA", entry=100.0)
    eB = add_pos(con, "KRW-BBB", entry=200.0, age_s=3800)
    eC = add_pos(con, "KRW-CCC", entry=50.0, age_s=3700)
    at = DEC + 3700
    books = {"KRW-AAA": qbook([(110.0, 20000.0)], at), "KRW-BBB": qbook([(220.0, 20000.0)], at),
             "KRW-CCC": qbook([(52.5, 40000.0)], at)}
    undo = patch(L, eB, "after_ledger_update")
    d = {}
    try:
        n = L._process_exits(con, L._open_positions(con), books, at, "p56", "tk-p56-legacy", diag=d)
        con.commit()
    finally:
        undo()
    led, fills = db_state(con)
    per = persisted_full_exits(con)
    defect = (n != per)
    rec("X_legacy", "defect_reproduced_before_fix", defect,
        dict(returned=n, persisted=per, A_closed=led["KRW-AAA"]["exit_price"] is not None,
             C_closed=led["KRW-CCC"]["exit_price"] is not None,
             note="수정 전: 성공 A 의 미커밋 기록이 B 예외의 전체 rollback 으로 사라져 반환 수 != 영속 수"))
    con.close()
    return path


def main():
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    print("[P0-1] 포지션별 SAVEPOINT 장애주입 — 격리 DB %s" % OUT_DIR)
    t1_three_positions("after_ledger_update")
    t1_three_positions("after_fill_insert")
    t1_three_positions("before")
    t2_partial_then_error()
    t3_orphan_free()
    t5_crash()
    legacy_control()
    groups = {}
    for r in RESULTS:
        groups.setdefault(r["group"], dict(total=0, passed=0))
        groups[r["group"]]["total"] += 1
        groups[r["group"]]["passed"] += 1 if r["ok"] else 0
    summary = dict(total=len(RESULTS), passed=sum(1 for r in RESULTS if r["ok"]),
                   failed=sum(1 for r in RESULTS if not r["ok"]), groups=groups)
    out = dict(schema="p56-track-a/p0-1/1.0.0", at=R.now_iso(), runner=RUNNER.name,
               runner_sha256=R.sha256_file(RUNNER) if hasattr(R, "sha256_file") else None,
               legacy_source=LEGACY.name,
               isolation_dir=str(OUT_DIR), live_db_untouched=True,
               summary=summary, checks=RESULTS)
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    print(json.dumps(summary, ensure_ascii=False, indent=1))
    return 0 if summary["failed"] == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
