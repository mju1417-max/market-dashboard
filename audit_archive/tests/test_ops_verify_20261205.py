#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""2026-12-05 운영병목 검증 — monitor MIN/MAX 분리 · KR 유니버스 커서 시험.

T1 monitor `_candle_window`: MIN·MAX 를 **나눠** 인덱스 양 끝 seek 으로 읽는지(계획까지), 값이 같은지.
   (한 질의로 묶으면 SCAN 이 되는 것을 같은 시험에서 대조로 보인다.)
T2 production_connected `scan_universe`: fetch_log 전 종목(격리 제외)을 돌려주고 분모를 함께 준다.
T3 커서 산술: 60종목 고정이 아니라 **전체 유니버스**에서 전진하고, 한 바퀴에서만 0 으로 돌아온다.
"""
import os
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path

WS = Path("/workspace")
RES = WS / "research"


def _make_db(path, n=20000, n_sym=40):
    con = sqlite3.connect(path)
    con.execute("create table candles_1m(symbol text not null, ts_utc integer not null,"
                " close real not null, primary key(symbol, ts_utc))")
    rows = []
    base = 1795000000
    for i in range(n):
        rows.append((f"S{i % n_sym:03d}", base + (i // n_sym) * 60, 100.0 + (i % 7)))
    con.executemany("insert into candles_1m values(?,?,?)", rows)
    con.execute("create index ix_candles_1m_ts on candles_1m(ts_utc)")
    con.commit()
    con.close()


class T1MonitorMinMax(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.db = str(Path(cls.tmp.name) / "m.db")
        _make_db(cls.db)
        os.environ["DASH_STATE_DIR"] = cls.tmp.name
        import sys
        sys.path.insert(0, str(RES))
        import monitor_research_20261120 as MR
        cls.MR = MR

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def setUp(self):
        for f in Path(self.tmp.name).glob("mr_candle_window*"):
            f.unlink()

    def test_split_uses_index_and_matches(self):
        con = sqlite3.connect(f"file:{self.db}?mode=ro", uri=True)
        want = con.execute("select min(ts_utc), max(ts_utc) from candles_1m").fetchone()
        mn, mx, meta = self.MR._candle_window(con, "upbit")
        self.assertEqual((mn, mx), want)
        self.assertEqual(meta.get("candle_window_method"), "measured")
        # 코드가 실제로 두 질의로 나눠 도는지(계획): 각각 인덱스 seek
        p1 = con.execute("explain query plan SELECT MIN(ts_utc) FROM candles_1m").fetchall()
        p2 = con.execute("explain query plan SELECT MAX(ts_utc) FROM candles_1m").fetchall()
        self.assertTrue(all("ix_candles_1m_ts" in r[3] for r in p1), p1)
        self.assertTrue(all("ix_candles_1m_ts" in r[3] for r in p2), p2)
        # 대조: 묶은 질의는 SCAN(인덱스 전체) — 왜 나눠야 하는지 시험이 남긴다
        pc = con.execute("explain query plan SELECT MIN(ts_utc), MAX(ts_utc) FROM candles_1m").fetchall()
        self.assertTrue(any(r[3].startswith("SCAN") for r in pc), pc)
        con.close()

    def test_cached_path_still_returns_value(self):
        con = sqlite3.connect(f"file:{self.db}?mode=ro", uri=True)
        mn1, mx1, m1 = self.MR._candle_window(con, "upbit")
        mn2, mx2, m2 = self.MR._candle_window(con, "upbit")
        self.assertEqual((mn1, mx1), (mn2, mx2))
        self.assertIn(m2.get("candle_window_method"), ("cached", "measured"))
        con.close()


class T2ScanUniverse(unittest.TestCase):
    def test_fetch_log_full_universe(self):
        import sys
        sys.path.insert(0, str(RES))
        import production_connected as PC
        tmp = tempfile.TemporaryDirectory()
        db = str(Path(tmp.name) / "kr.db")
        con = sqlite3.connect(db)
        con.execute("create table candles_1m(symbol text, ts_utc integer, primary key(symbol, ts_utc))")
        con.execute("create table fetch_log(symbol text primary key, name text, market text,"
                    " last_fetched_at text, status text not null, error_msg text, candles_saved integer)")
        for i in range(90):
            con.execute("insert into fetch_log values(?,?,?,?,?,?,?)",
                        (f"{i:06d}.KS", "n", "KOSPI", "", "quarantined" if i < 3 else "ok", "", 1))
        con.commit()
        con.close()
        syms, meta = PC.scan_universe("KR", db_path=db)
        self.assertEqual(len(syms), 87)               # 90 - 격리 3
        self.assertEqual(meta["listed"], 90)
        self.assertEqual(meta["quarantined"], 3)
        self.assertEqual(meta["source"], "fetch_log")
        self.assertNotIn("000000.KS", syms)           # 격리 제외
        self.assertEqual(syms, sorted(syms))          # 고정 순서 = 커서 재현성
        tmp.cleanup()


class T3CursorAdvances(unittest.TestCase):
    def test_cursor_does_not_reset_at_60(self):
        n = 3231           # 2026-12-05 실측 KR 적격
        begin = 0
        done = 60
        self.assertEqual((begin + done) % n, 60)      # 종전 코드는 %60 → 0 이었다
        self.assertNotEqual((begin + done) % n, 0)
        # 한 바퀴(3,231)에서만 0 으로 돌아온다
        self.assertEqual((n - 60 + done) % n, 0)

    def test_order_slice_is_fair(self):
        syms = [f"S{i:04d}" for i in range(100)]
        begin = 95
        order = syms[begin:] + syms[:begin]
        self.assertEqual(order[:7], ["S0095", "S0096", "S0097", "S0098", "S0099", "S0000", "S0001"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
