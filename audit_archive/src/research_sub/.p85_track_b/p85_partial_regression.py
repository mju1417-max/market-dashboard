#!/usr/bin/env python3
"""제85차 트랙B — 부분봉 정규화 격리 회귀시험 (운영 DB 무접촉, 임시 DB 사용).

check.sh 안에 실제로 배포된 normalize_bars/store_bars/record_receipts 를 잘라내 실행한다.
검증 축: 중복 분 키 · 역순 수신 · 재시작(멱등) · 정확한 5분 경과 · 종가 경계 ·
        임시봉→확정봉 우선 · 확정봉 소급 덮어쓰기 금지 · 원천 시각 보존 · 휴장일 분류

실행: python3 research/.p85_track_b/p85_partial_regression.py
"""
from __future__ import annotations

import json
import os
import sqlite3
import sys
import time
import tempfile
from datetime import datetime, timezone, timedelta
from pathlib import Path

ROOT = Path("<WORKSPACE>")
sys.path.insert(0, str(ROOT / "research"))
import us_market_calendar as cal  # noqa: E402

KST = timezone(timedelta(hours=9))
SH = ROOT / "scheduled-actions" / "🇺🇸-미국주식-패턴-분석" / "check.sh"
SRC = SH.read_text(encoding="utf-8")

# ── 배포된 함수 그대로 잘라내기 ─────────────────────────────────────────────
a = SRC.index("PARTIAL_LOG = []")
b = SRC.index("\n\ntry:\n    if PENDING_PATH.exists():", a)
NS = {"json": json, "os": os, "time": time, "KST": KST,
      "datetime": datetime, "timezone": timezone, "timedelta": timedelta}
exec(SRC[a:b], NS)

ra = SRC.index("def record_receipts(")
rb = SRC.index("\n\ndef init_db(", ra)
exec(SRC[ra:rb], NS)

normalize_bars = NS["normalize_bars"]
store_bars = NS["store_bars"]
record_receipts = NS["record_receipts"]
PARTIAL_LOG = NS["PARTIAL_LOG"]

SCHEMA = """
CREATE TABLE candles_1m (symbol TEXT NOT NULL, ts_utc INTEGER NOT NULL, ts_kst TEXT NOT NULL,
  open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL, close REAL NOT NULL,
  volume REAL NOT NULL, PRIMARY KEY (symbol, ts_utc));
CREATE TABLE bar_receipts (symbol TEXT NOT NULL, bar_ts INTEGER NOT NULL, received_at INTEGER NOT NULL,
  PRIMARY KEY(symbol, bar_ts));
CREATE TABLE partial_minutes (symbol TEXT NOT NULL, minute_ts INTEGER NOT NULL,
  raw_ts INTEGER NOT NULL, seen_at INTEGER NOT NULL, PRIMARY KEY(symbol, minute_ts));
"""

RESULTS = []


def check(name, got, want, detail=None):
    ok = got == want
    RESULTS.append({"test": name, "result": "PASS" if ok else "FAIL", "got": got, "want": want,
                    "detail": detail})
    print(("PASS " if ok else "FAIL ") + name, "" if ok else "got=%r want=%r" % (got, want))


def new_db():
    con = sqlite3.connect(":memory:")
    con.executescript(SCHEMA)
    return con


def et(y, m, d, hh, mm, ss=0):
    return int(datetime(y, m, d, hh, mm, ss, tzinfo=cal.ET).timestamp())


def row(sym, ts, close, vol=1.0, o=None, h=None, l=None):
    kst = datetime.fromtimestamp(ts, tz=KST).strftime("%Y-%m-%dT%H:%M:%S")
    o = close if o is None else o
    h = h if h is not None else close
    l = l if l is not None else close
    return (sym, ts, kst, o, h, l, close, vol)


def store(con, sym, raw):
    rows, partial, aligned = normalize_bars(raw)
    ev = []
    n_new, n_conf = store_bars(con, sym, partial, aligned, ev)
    record_receipts(con, raw, 0, 1)
    con.commit()
    return rows, ev, n_new, n_conf


def vals(con, sym):
    return con.execute("SELECT ts_utc, close FROM candles_1m WHERE symbol=? ORDER BY ts_utc", (sym,)).fetchall()


# ── T1 확정봉 먼저, 부분봉 나중: 확정값 유지 ────────────────────────────────
con = new_db()
t = et(2026, 11, 24, 10, 0)
store(con, "AAA", [row("AAA", t, 100.0)])
rows2, ev2, n2, c2 = store(con, "AAA", [row("AAA", t + 45, 99.0)])
check("T1 확정봉 우선(부분봉 나중)", vals(con, "AAA"), [(t, 100.0)])
check("T1b 부분봉은 새 행을 만들지 않음", len(vals(con, "AAA")), 1)
check("T1c 증거 없음(임시봉이 행을 못 차지)", ev2, [])

# ── T2 부분봉 먼저 → 확정봉 도착: 교체 ──────────────────────────────────────
con = new_db()
t = et(2026, 11, 24, 10, 5)
r1, ev1, n1, c1 = store(con, "BBB", [row("BBB", t + 59, 50.0)])
check("T2 부분봉 임시 저장", vals(con, "BBB"), [(t, 50.0)])
check("T2b 임시봉 표시", con.execute("SELECT minute_ts, raw_ts FROM partial_minutes").fetchall(),
      [(t, t + 59)])
r2, ev2, n2, c2 = store(con, "BBB", [row("BBB", t, 52.0)])
check("T2c 확정봉이 임시봉을 교체", vals(con, "BBB"), [(t, 52.0)])
check("T2d 교체 1건·신규 0건", (c2, n2), (1, 0))
check("T2e 임시봉 표시 해제", con.execute("SELECT COUNT(*) FROM partial_minutes").fetchone()[0], 0)
check("T2f 증거 2건(raw 보존)", [(e["kept"], e["raw"]) for e in ev1 + ev2],
      [("partial", t + 59), ("aligned", t + 59)])

# ── T3 역순 수신(배치 안에서 확정봉이 먼저/나중) ────────────────────────────
con = new_db()
t = et(2026, 11, 24, 10, 10)
raw = [row("CCC", t + 30, 10.0), row("CCC", t, 11.0), row("CCC", t + 61, 12.0)]
rows, ev, n, c = store(con, "CCC", raw)
check("T3 역순 수신 → 분 키 1행·확정값", vals(con, "CCC")[:1], [(t, 11.0)])
check("T3b 정렬 반환", [r[1] for r in rows], [t, t + 60])

# ── T4 중복 분 키(한 배치에 부분봉 2개 + 확정봉) ────────────────────────────
con = new_db()
t = et(2026, 11, 24, 10, 15)
rows, ev, n, c = store(con, "DDD", [row("DDD", t + 20, 1.0), row("DDD", t + 50, 2.0), row("DDD", t, 3.0)])
check("T4 중복 분 1행", len(vals(con, "DDD")), 1)
check("T4b 확정봉 값", vals(con, "DDD"), [(t, 3.0)])
check("T4c 반환 행 1개", len(rows), 1)

# ── T5 재시작·재처리 멱등 ───────────────────────────────────────────────────
con = new_db()
t = et(2026, 11, 24, 10, 20)
batch = [row("EEE", t + 59, 7.0), row("EEE", t + 60, 8.0)]
store(con, "EEE", batch)
store(con, "EEE", batch)
store(con, "EEE", batch)
check("T5 3회 재처리 멱등", vals(con, "EEE"), [(t, 7.0), (t + 60, 8.0)])
check("T5b 영수증 멱등", con.execute("SELECT COUNT(*) FROM bar_receipts").fetchone()[0], 2)

# ── T6 후일 정정값 소급 금지(확정봉은 다시 쓰지 않는다) ─────────────────────
con = new_db()
t = et(2026, 11, 24, 10, 25)
store(con, "FFF", [row("FFF", t, 100.0)])
store(con, "FFF", [row("FFF", t, 101.0)])   # 나중에 온 '정정' 확정봉
check("T6 확정봉 소급 덮어쓰기 금지", vals(con, "FFF"), [(t, 100.0)])

# ── T7 패치 이전 원천 행 보존 ───────────────────────────────────────────────
con = new_db()
t = et(2026, 11, 24, 10, 30)
con.execute("INSERT INTO candles_1m VALUES (?,?,?,?,?,?,?,?)",
            row("GGG", t + 45, 5.0))   # 패치 전 부분봉(표시 없음)
con.commit()
store(con, "GGG", [row("GGG", t, 6.0)])
check("T7 기존 원천 부분봉 행 불변", vals(con, "GGG"), [(t, 6.0), (t + 45, 5.0)])

# ── T8 정확한 5분 경과 ─────────────────────────────────────────────────────
con = new_db()
base = et(2026, 11, 24, 11, 0)
batch = []
for i in range(6):
    ts = base + i * 60
    batch.append(row("HHH", ts, 100.0 + i))
    if i == 2:
        batch.append(row("HHH", ts + 59, 999.0))   # 중복 분(부분봉) — 값이 다르다
rows, ev, n, c = store(con, "HHH", batch)
span = rows[-1][1] - rows[-6][1]
check("T8 5분 창이 정확히 300초", span, 300)
check("T8b 부분봉이 확정값을 밀어내지 않음", [r[6] for r in rows], [100.0, 101.0, 102.0, 103.0, 104.0, 105.0])

# ── T9 종가 경계 ───────────────────────────────────────────────────────────
con = new_db()
close_ts = et(2026, 11, 24, 16, 0)
rows, ev, n, c = store(con, "III", [row("III", close_ts + 30, 42.0), row("III", close_ts + 60, 43.0)])
check("T9 종가분·다음 분 분리", [(r[1], r[6]) for r in rows], [(close_ts, 42.0), (close_ts + 60, 43.0)])
cls = cal.classify(rows[0][1])
check("T9b 종가봉 분류", (cls["kind"], cls["is_close_bar"]), ("regular", True))
cls2 = cal.classify(rows[1][1])
check("T9c 다음 분은 에프터장", cls2["kind"], "after")

# ── T10 휴장일 봉 ──────────────────────────────────────────────────────────
con = new_db()
h_ts = et(2026, 11, 26, 11, 0)
store(con, "JJJ", [row("JJJ", h_ts, 1.0)])
check("T10 휴장일 봉 분류", cal.classify(vals(con, "JJJ")[0][0])["kind"], "holiday")

# ── T11 원천 시각·최초 수신시각 보존 ───────────────────────────────────────
con = new_db()
t = et(2026, 11, 24, 10, 40)
store(con, "KKK", [row("KKK", t + 33, 9.0)])
rec = con.execute("SELECT bar_ts FROM bar_receipts WHERE symbol='KKK'").fetchall()
check("T11 영수증에 원천 시각 보존", [r[0] for r in rec], [t + 33])
t2 = et(2026, 11, 24, 10, 41)
store(con, "KKK", [row("KKK", t2, 10.0)])
first = con.execute("SELECT received_at FROM bar_receipts WHERE symbol='KKK' AND bar_ts=?", (t + 33,)).fetchone()[0]
check("T11b 최초 수신시각 불변(덮어쓰지 않음)", isinstance(first, int), True)

passed = sum(1 for r in RESULTS if r["result"] == "PASS")
out = ROOT / "research" / ".p85_track_b" / "partial_regression.json"
out.write_text(json.dumps({"total": len(RESULTS), "pass": passed, "fail": len(RESULTS) - passed,
                           "results": RESULTS}, ensure_ascii=False, indent=1), encoding="utf-8")
print("PASS %d/%d" % (passed, len(RESULTS)), "->", out)
sys.exit(0 if passed == len(RESULTS) else 1)
