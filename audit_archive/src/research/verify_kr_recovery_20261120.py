#!/usr/bin/env python3
"""research/verify_kr_recovery_20261120.py — P0-1·P0-2 수리 검증(네트워크 없음).

검증 항목
  A. 거래소 캘린더: 목표 평가일이 '오늘·종가확정 시각·휴장일'로 결정되는가
  B. KR_S16 자기잠금 회귀: DB 최대일이 뒤처져 있어도 목표일이 전진하고, 결측이면 게이트가 막는가
  C. KR_S16 멱등: 같은 상태에서 두 번 돌려도 신호·체결이 중복되지 않는가
  D. KR_VCP 커버리지 가드: 종목 1개짜리 날을 '확정 거래일'로 쓰지 않는가
  E. KR_VCP 미체결 신호 후속 처리: 늦게 들어온 일봉으로 규칙가(다음 거래일 시가) 체결되는가
  F. KR_VCP 중복 진입 방지: 같은 종목이 두 번 들어가지 않는가

사용: python3 research/verify_kr_recovery_20261120.py
"""
from __future__ import annotations

import argparse
import importlib.util
import json
import sqlite3
import sys
import tempfile
from datetime import datetime, timedelta
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
sys.path.insert(0, str(RES))
import krx_calendar as CAL  # noqa: E402


def load_mod(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


S16 = load_mod("ft_s16", RES / "forward_tracker_kr_s16.py")
VCP = load_mod("ft_vcp", RES / "forward_tracker_kr_vcp.py")

# 합성 데이터는 종목 수가 적다 — '거래일' 판정 하한을 테스트용으로 낮춘다(자체검증과 같은 방식).
S16.MIN_DAY_SYMBOLS, S16.MIN_SUPPLY_ROWS = 1, 1
VCP.MIN_DAY_SYMBOLS = 1

results = []


def check(name, cond, detail=""):
    results.append({"test": name, "ok": bool(cond), "detail": detail})
    print(("  [ok] " if cond else "  [FAIL] ") + name + (" — " + str(detail) if detail else ""))
    return bool(cond)


def weekdays(start, n):
    out, d = [], start
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d.strftime("%Y-%m-%d"))
        d += timedelta(days=1)
    return out


def test_calendar():
    print("A. 거래소 캘린더")
    check("평일 10:00 은 직전 영업일이 목표",
          CAL.target_eval_date(datetime(2026, 11, 19, 10, 0, tzinfo=CAL.KST)) == "2026-11-18")
    check("평일 16:00 은 당일이 목표",
          CAL.target_eval_date(datetime(2026, 11, 20, 16, 0, tzinfo=CAL.KST)) == "2026-11-20")
    check("휴장일(12-25)은 직전 영업일이 목표",
          CAL.target_eval_date(datetime(2026, 12, 25, 16, 0, tzinfo=CAL.KST)) == "2026-12-24")
    check("토요일은 금요일이 목표",
          CAL.target_eval_date(datetime(2026, 11, 21, 16, 0, tzinfo=CAL.KST)) == "2026-11-20")
    check("(11-18, 11-20] 구간 거래일 = [11-19, 11-20]",
          CAL.trading_days_between("2026-11-18", "2026-11-20") == ["2026-11-19", "2026-11-20"])


def build_s16_db(path, days, symbols=("A", "B", "C"), upto_idx=None):
    conn = sqlite3.connect(str(path))
    conn.executescript("""
        CREATE TABLE universe(symbol TEXT PRIMARY KEY, name TEXT, market TEXT,
            market_cap REAL, trading_value REAL, close REAL, updated_at TEXT);
        CREATE TABLE daily(symbol TEXT NOT NULL, date TEXT NOT NULL, open REAL, high REAL,
            low REAL, close REAL, volume REAL, PRIMARY KEY(symbol, date)) WITHOUT ROWID;
        CREATE TABLE supply(symbol TEXT NOT NULL, date TEXT NOT NULL, foreign_net REAL,
            organ_net REAL, indiv_net REAL, foreign_hold_ratio REAL, close REAL, volume REAL,
            PRIMARY KEY(symbol, date)) WITHOUT ROWID;
        CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT);
    """)
    for s in symbols:
        conn.execute("INSERT INTO universe VALUES(?,?,?,?,?,?,?)", (s, s, "KOSPI", 5000, 1e10, 5000, "2026-01-01"))
    last = len(days) - 1 if upto_idx is None else upto_idx
    for i, d in enumerate(days[:last + 1]):
        for s in symbols:
            base = 10000.0 + i * 10
            conn.execute("INSERT INTO daily VALUES(?,?,?,?,?,?,?)", (s, d, base, base * 1.01, base * 0.99, base, 1e6))
            if i >= last - 6:
                conn.execute("INSERT INTO supply VALUES(?,?,?,?,?,?,?,?)", (s, d, 5e6, 0, 0, 5.0, base, 1e6))
    conn.commit()
    conn.close()


def s16_args(db, state_dir, force=None, update_bars=False):
    return argparse.Namespace(db=str(db), state_dir=str(state_dir), budget=8.0,
                              refresh_universe=False, update_bars=update_bars, rate=25,
                              threads=2, quiet=True, force_date=force, no_seed=True,
                              seed_source=str(db))


def test_s16_selflock():
    print("B. KR_S16 자기잠금 회귀")
    tmp = Path(tempfile.mkdtemp(prefix="s16ver_"))
    days = weekdays(datetime(2026, 1, 5).date(), 210)
    db = tmp / "t.db"
    build_s16_db(db, days, upto_idx=len(days) - 3)      # DB 는 3일 뒤처짐
    db_max = days[len(days) - 3]
    real_now = S16.now_kst
    try:
        S16.now_kst = lambda: datetime(2026, 11, 20, 16, 30, tzinfo=S16.KST)
        args = s16_args(db, tmp)
        S16.run_daily(args)
        st = S16.load_json(tmp / S16.STATE_NAME)
        ls = st["last_status"]
        check("목표일이 DB 최대일이 아니라 캘린더(오늘)로 전진",
              ls.get("target_date") == "2026-11-20",
              "target=%s db_max=%s" % (ls.get("target_date"), ls.get("db_max_date")))
        check("결측일 표시(게이트) — 데이터 없이 그날을 평가하지 않는다",
              ls.get("data_gate") in ("pending", "incomplete") and ls.get("as_of") == db_max,
              "gate=%s as_of=%s gaps=%s" % (ls.get("data_gate"), ls.get("as_of"), ls.get("gap_dates")))
        check("결측 상태가 state.data_gaps 에 남는다",
              any(g.get("action") == "backfill_pending" for g in (st.get("data_gaps") or [])),
              [g.get("date") for g in (st.get("data_gaps") or [])])
    finally:
        S16.now_kst = real_now


def test_s16_idempotent():
    print("C. KR_S16 멱등(중복 없음)")
    tmp = Path(tempfile.mkdtemp(prefix="s16idem_"))
    days = weekdays(datetime(2026, 1, 5).date(), 205)
    db = tmp / "t.db"
    build_s16_db(db, days)
    args = s16_args(db, tmp)
    S16.run_daily(args)
    s1 = S16.load_json(tmp / S16.STATE_NAME)
    n1 = (len(s1["signals"]), len(s1["open"]), len(s1["closed"]))
    S16.run_daily(args)
    s2 = S16.load_json(tmp / S16.STATE_NAME)
    n2 = (len(s2["signals"]), len(s2["open"]), len(s2["closed"]))
    check("두 번 실행해도 신호·포지션이 늘지 않는다", n1 == n2, "%s → %s" % (n1, n2))
    ids = [p["id"] for p in s2["open"] + s2["closed"]]
    check("포지션 id 중복 없음", len(ids) == len(set(ids)), ids)


def build_vcp_db(path, days, symbols=("000010.KS",)):
    conn = VCP.db_open(path)
    for s in symbols:
        conn.execute("INSERT OR REPLACE INTO symbols VALUES(?,?,?,?)", (s, s, "KOSPI", "test"))
        for i, d in enumerate(days):
            base = 10000.0 + (i % 7)
            conn.execute("INSERT OR REPLACE INTO daily VALUES(?,?,?,?,?,?,?)",
                         (s, d, base, base * 1.01, base * 0.99, base, 1e6))
    conn.commit()
    VCP.meta_set(conn, "seeded_at", "test")
    return conn


def test_vcp_guard():
    print("D. KR_VCP 커버리지 가드")
    tmp = Path(tempfile.mkdtemp(prefix="vcpguard_"))
    days = weekdays(datetime(2026, 1, 5).date(), 300)
    db = tmp / VCP.TRACK_DB_NAME
    syms = tuple("0000%02d.KS" % i for i in range(10))   # 10종목 × 300일 = 정상 거래일
    conn = build_vcp_db(db, days[:-1], symbols=syms)     # 마지막 날은 아직 없음
    # 마지막 날에 종목 1개만 봉이 있는 상태를 만든다(11-19/20 '1종목' 사고 재현)
    conn.execute("INSERT INTO daily VALUES(?,?,?,?,?,?,?)",
                 ("005930", days[-1], 70000, 71000, 69000, 70500, 1e6))
    conn.execute("INSERT OR REPLACE INTO symbols VALUES(?,?,?,?)", ("005930", "삼성전자", "KOSPI", "ref"))
    conn.commit()
    conn.close()
    conn = VCP.db_open(db)
    uni_n = len(VCP.universe_symbols(conn))
    last_complete = VCP.last_complete_date(conn, uni_n + 1)
    conn.close()
    check("종목 1개짜리 마지막 날을 '확정 거래일'로 쓰지 않는다",
          last_complete == days[-2],
          "last_complete=%s (1종목 날=%s, 유니버스 %d종목)" % (last_complete, days[-1], uni_n))


def test_vcp_pending_and_dup():
    print("E·F. KR_VCP 미체결 후속 처리·중복 진입 방지")
    tmp = Path(tempfile.mkdtemp(prefix="vcpfill_"))
    days = weekdays(datetime(2026, 1, 5).date(), 300)
    db = tmp / VCP.TRACK_DB_NAME
    sym = "000010.KS"
    conn = build_vcp_db(db, days, symbols=(sym,))
    # 신호일 D = days[-3], 진입일 = days[-2] (시가 12345)
    conn.execute("UPDATE daily SET open=12345 WHERE symbol=? AND date=?", (sym, days[-2]))
    conn.commit()
    conn.close()
    state = VCP.new_state()
    state["forward_started_date"] = days[-10]
    state["last_evaluated_date"] = days[-1]     # 스캔은 이미 끝난 것으로 두고 체결만 본다
    state["pending"] = [dict(id="%s-%s" % (sym, days[-3]), symbol=sym, name=sym, strategy="VCP",
                             status="pending", signal_date=days[-3], signal_close=10000.0,
                             atr14=300.0, atrp_pct=3.0, stop_2_5atr=9000.0, high20=10000.0,
                             vol_ratio=1.6, contract=None, dry=None, created_at="x")]
    (tmp / VCP.STATE_NAME).write_text(json.dumps(state, ensure_ascii=False))
    out1 = VCP.run_daily(tmp, budget=6.0, dry_run=False, verbose=False)
    st1 = json.loads((tmp / VCP.STATE_NAME).read_text())
    held = st1["open"] + st1["closed"]
    check("늦게 확정된 일봉으로 규칙가(다음 거래일 시가) 체결",
          out1.get("fills") == 1 and held and abs(held[0]["entry_price"] - 12345) < 0.01,
          "fills=%s 보유/청산=%s" % (out1.get("fills"),
                                    [(p["symbol"], p["entry_price"], p["status"]) for p in held]))
    out2 = VCP.run_daily(tmp, budget=6.0, dry_run=False, verbose=False)
    st2 = json.loads((tmp / VCP.STATE_NAME).read_text())
    check("다시 돌려도 같은 종목이 중복 진입하지 않는다",
          len(st2["open"] + st2["closed"]) == len(st1["open"] + st1["closed"]) and out2.get("fills") == 0,
          "포지션 %d → %d, fills=%d" % (len(st1["open"] + st1["closed"]),
                                       len(st2["open"] + st2["closed"]), out2.get("fills")))
    check("보유 중 같은 종목 재신호는 skipped(중복 방지)",
          all(p["symbol"] not in {q["symbol"] for q in st2["pending"]} for p in st2["open"]),
          [p["symbol"] for p in st2["pending"]])


def main():
    test_calendar()
    test_s16_selflock()
    test_s16_idempotent()
    test_vcp_guard()
    test_vcp_pending_and_dup()
    ok = all(r["ok"] for r in results)
    print(json.dumps({"ok": ok, "passed": sum(1 for r in results if r["ok"]),
                      "failed": [r for r in results if not r["ok"]]}, ensure_ascii=False))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
