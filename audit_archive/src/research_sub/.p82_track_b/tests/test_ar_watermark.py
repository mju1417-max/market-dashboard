#!/usr/bin/env python3
"""82차 트랙B #2 — 자가발전 워터마크·입력지문 시험.

T1 워터마크 TEXT 경로: 고정 형식이면 CAST 경로와 같은 값
T2 혼합 구분자('T'/'공백') 테이블: 사전순 max 가 실제보다 이르다 → TEXT 경로가 틀린다(폴백해야 함)
T3 혼합 테이블에서 watermarks() 가 CAST 경로와 같은 값을 돌려준다(폴백 동작)
T4 형식 검사 결과 캐시(research_meta.wm_layout:*): 신규 봉만 재검사
T5 [핵심] 행 수·최대시각이 그대로인 **값 정정** 탐지 — 기존 dev_content_hash 가 잡는다
T6 [검토 기각 근거] '행수·최대시각'만 보는 단락(patches 원안)은 T5 정정을 놓친다
"""
import importlib.util
import json
import sqlite3
import sys
from pathlib import Path

AR = Path(__file__).resolve().parents[1] / "src" / "auto_researcher.py"
checks = []


def ck(name, ok, detail=""):
    checks.append({"name": name, "ok": bool(ok), "detail": str(detail)})


def load():
    spec = importlib.util.spec_from_file_location("ar_p82", AR)
    mod = importlib.util.module_from_spec(spec)
    sys.modules["ar_p82"] = mod
    spec.loader.exec_module(mod)
    return mod


def make_db(rows, ts_col="ts_utc"):
    con = sqlite3.connect(":memory:")
    con.execute("create table candles_1m(market text, ts_utc text, open real, high real, low real,"
                " close real, volume real, trade_price real)")
    con.executemany("insert into candles_1m(market,ts_utc) values('KRW-X',?)", [(r,) for r in rows])
    return con


def make_panel(rows):
    con = sqlite3.connect(":memory:")
    colnames = ", ".join("f%d" % i for i in range(18))
    cols = ", ".join("f%d real" % i for i in range(18))
    con.execute("create table research_panel(market text, symbol text, bar_ts integer, day text,"
                " day_i integer, tod integer, price real, %s, lab integer, net_d0 real, code_d0 text,"
                " fwd_max real, panel_version text, inserted_at text)" % cols)
    con.execute("create table research_meta(market text, key text, value text, primary key(market,key))")
    for i, (sym, ts, f0) in enumerate(rows):
        vals = [0.1 * (i % 7)] * 18
        vals[0] = f0
        con.execute("insert into research_panel(market,symbol,bar_ts,day_i,price,%s,lab,net_d0)"
                    " values(?,?,?,?,?,%s,?,?)" % (colnames, ",".join("?" * 18)),
                    ["UP", sym, ts, 1, 1.0] + vals + [1, 0.5])
    return con


def main():
    ar = load()
    ar.MARKETS["XX"] = dict(ar.MARKETS["UP"], ts_text=True)
    # ── T1 고정 형식
    con = make_db(["2026-11-24T00:00:00", "2026-11-24T00:01:00"])
    mn, mx = ar.watermarks(con, "XX")
    exp = (int(__import__("datetime").datetime(2026, 11, 24, tzinfo=__import__("datetime").timezone.utc).timestamp()),
           int(__import__("datetime").datetime(2026, 11, 24, 0, 1, tzinfo=__import__("datetime").timezone.utc).timestamp()))
    ck("T1a TEXT 형식 → 사전순 값", (mn, mx) == exp, (mn, mx, exp))
    # ── T2 혼합 형식에서 사전순이 틀리는 것 확인
    mixed = ["2026-11-24T01:00:00", "2026-11-24 23:00:00"]
    con2 = make_db(mixed)
    lex_max = con2.execute("select max(ts_utc) from candles_1m").fetchone()[0]
    import datetime as _dt
    true_max = max(mixed, key=lambda x: _dt.datetime.fromisoformat(x))
    ck("T2a 혼합 형식: 사전순 max ≠ 실제 최신(시간순)",
       lex_max != true_max and true_max.endswith("23:00:00"), (lex_max, true_max))
    # ── T3 폴백: watermarks 가 실제 최신(23:00)을 돌려준다
    mn3, mx3 = ar.watermarks(con2, "XX")
    ck("T3a 혼합 형식 → CAST 폴백(실제 최신)",
       mx3 == int(_dt.datetime(2026, 11, 24, 23, tzinfo=_dt.timezone.utc).timestamp()), mx3)
    # ── T4 캐시: 검사 구간(이전 max 이후)만 재검사
    con3 = make_db(["2026-11-24T00:00:00", "2026-11-24T00:01:00"])
    con3.execute("create table research_meta(market text, key text, value text, primary key(market,key))")

    class Cache:
        def get(self, k):
            r = con3.execute("select value from research_meta where key=?", (k,)).fetchone()
            return r[0] if r else None

        def set(self, k, v):
            con3.execute("insert or replace into research_meta(key,value) values(?,?)", (k, v))

    ar.watermarks(con3, "XX", cache=Cache())
    cache = con3.execute("select value from research_meta where key='wm_layout:XX'").fetchone()
    ck("T4a 형식 검사 결과 캐시 저장", cache is not None, cache)
    con3.execute("insert into candles_1m(market,ts_utc) values('KRW-X','2026-11-24 00:02:00')")
    mn4, mx4 = ar.watermarks(con3, "XX", cache=Cache())
    ck("T4b 신규 봉이 혼합 형식이면 폴백(00:02 실제 최신)",
       mx4 == int(_dt.datetime(2026, 11, 24, 0, 2, tzinfo=_dt.timezone.utc).timestamp()), mx4)
    # ── T5 값 정정 탐지(행 수·최대시각 동일)
    p = make_panel([("A", 1000, 0.50), ("B", 1060, 0.35), ("A", 1120, 0.22)])
    h1 = ar.dev_content_hash(p, "UP", 0, 99)
    p.execute("update research_panel set f0=f0+0.01 where symbol='B'")   # 값 하나만 정정
    n_after = p.execute("select count(*), max(bar_ts) from research_panel").fetchone()
    h2 = ar.dev_content_hash(p, "UP", 0, 99)
    ck("T5a 정정 전후 행 수·최대시각 동일", tuple(n_after) == (3, 1120), n_after)
    ck("T5b 기존 지문이 값 정정을 탐지", h1["content"] != h2["content"],
       (h1["content"], h2["content"]))
    # ── T6 원안 layer-0(행수·최대시각만) 은 같은 정정을 놓친다
    same_gate = (h1["n_rows"], 1120) == (2 + 1, 1120)
    ck("T6a '행수·최대시각' 단락은 정정을 못 본다(기각 근거)", same_gate is True,
       "row_count+max 동일 → 단락 시 h1 캐시 재사용")
    ok = all(c["ok"] for c in checks)
    print(json.dumps({"suite": "p82_ar_watermark", "checks": checks,
                      "passed": sum(c["ok"] for c in checks), "total": len(checks),
                      "all_pass": ok}, ensure_ascii=False, indent=1))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
