#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""95차 #20250 4항 — **중간 행 삭제**로 MAX(rowid)·파일 크기가 그대로인 경우의 검증 무효화 테스트.

  python3 research/test_p95_middle_delete.py

임시 DB 만 쓴다(운영 DB·운영 state 무접촉).
"""
from __future__ import annotations

import json
import os
import shutil
import sqlite3
import sys
import time
from pathlib import Path

WS = Path("<WORKSPACE>")
TMP = WS / "tmp" / "mr95_test"
os.environ["DASH_STATE_DIR"] = str(TMP)
os.environ.setdefault("MR_SAMPLE_KEYS_N", "48")
sys.path.insert(0, str(WS / "research"))

import monitor_research_20261120 as MR  # noqa: E402

RESULTS = []


def rec(name, ok, detail):
    RESULTS.append(dict(case=name, ok=bool(ok), detail=detail))
    print(("PASS " if ok else "FAIL ") + name + " :: " + json.dumps(detail, ensure_ascii=False)[:400])


def make_db(path: Path, n_sym=40, n_bar=200):
    if path.exists():
        path.unlink()
    con = sqlite3.connect(str(path))
    con.execute("""CREATE TABLE candles_1m (
        symbol TEXT NOT NULL, ts_utc INTEGER NOT NULL, ts_kst TEXT NOT NULL,
        open REAL, high REAL, low REAL, close REAL, volume REAL,
        PRIMARY KEY (symbol, ts_utc))""")
    con.execute("""CREATE TABLE bar_receipts (symbol TEXT NOT NULL, bar_ts INTEGER NOT NULL,
        received_at INTEGER NOT NULL, PRIMARY KEY(symbol, bar_ts))""")
    con.execute("CREATE TABLE fetch_log (symbol TEXT PRIMARY KEY, status TEXT)")
    base = 1795000000
    for s in range(n_sym):
        sym = "KRW-SYM%03d" % s
        con.executemany("INSERT INTO candles_1m VALUES(?,?,?,?,?,?,?,?)",
                        [(sym, base + i * 60, "x", 100.0 + i, 101.0, 99.0, 100.5, 1.0)
                         for i in range(n_bar)])
        con.execute("INSERT INTO fetch_log VALUES(?, 'ok')", (sym,))
    con.commit()
    con.close()


def fetch_verify(mkt="upbit"):
    return json.loads((TMP / "mr_db_facts_verify.json").read_text(encoding="utf-8")).get(mkt) or {}


def facts(db):
    con = sqlite3.connect(str(db))
    row = con.execute("select count(*), max(rowid) from candles_1m").fetchone()
    fl = con.execute("pragma freelist_count").fetchone()[0]
    pg = con.execute("pragma page_count").fetchone()[0]
    con.close()
    return dict(count=row[0], rowid=row[1], freelist=fl, pages=pg, size=db.stat().st_size)


def main():
    if TMP.exists():
        shutil.rmtree(TMP)
    TMP.mkdir(parents=True, exist_ok=True)
    db = TMP / "upbit_1m.db"
    make_db(db)
    MR.DBS = {"upbit": db}

    # 1) 검증 → 정확값 + 트립와이어·표본 기록
    MR.verify_counts(verbose=False, invoked_by="test:95th")
    v = fetch_verify()
    rec("verify_records_tripwires_and_sample",
        v.get("equal") is True and int(v.get("count_exact") or 0) == 40 * 200
        and (v.get("tripwires") or {}).get("page_count") and len(v.get("sample") or {}) > 0,
        dict(count_exact=v.get("count_exact"), rowid=v.get("rowid"),
             tripwires=v.get("tripwires"), sample_n=len(v.get("sample") or {}),
             sample_col=v.get("sample_col")))

    # 2) 신규 봉 추가(정상 수집) → 무효화되면 안 된다(오탐 방지)
    con = sqlite3.connect(str(db))
    con.executemany("INSERT INTO candles_1m VALUES(?,?,?,?,?,?,?,?)",
                    [("KRW-SYM%03d" % s, 1795000000 + 200 * 60 + i * 60, "x", 1, 1, 1, 1, 1)
                     for s in range(3) for i in range(5)])
    con.commit()
    con.close()
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    n, meta = MR._rowid_count(con, "upbit")
    con.close()
    v2 = fetch_verify()
    rec("append_does_not_invalidate",
        meta["candle_count_verified_invalidated"] is False and not v2.get("invalidated_epoch")
        and meta["candle_count_method"] == "rowid_max"          # 신규 행 → 정확값 대신 참고값(정상)
        and n == 8015 and meta["candle_count_verified_at"],
        dict(n=n, method=meta["candle_count_method"],
             verified_at=meta.get("candle_count_verified_at"),
             invalidated=bool(v2.get("invalidated_epoch")),
             guard=(meta.get("candle_count_middle_delete_guard") or {}).get("detected")))

    # 3) **중간 행 삭제** — MAX(rowid)·파일 크기·freelist 그대로
    before = facts(db)
    con = sqlite3.connect(str(db))
    con.execute("DELETE FROM candles_1m WHERE symbol='KRW-SYM003' AND ts_utc=?",
                (1795000000 + 50 * 60,))          # 중간(50번째 봉) 한 행
    con.commit()
    con.close()
    after = facts(db)
    pre = dict(before=before, after=after,
               same_rowid=before["rowid"] == after["rowid"],
               same_size=before["size"] == after["size"],
               same_freelist=before["freelist"] == after["freelist"])
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    n, meta = MR._rowid_count(con, "upbit")
    con.close()
    v3 = fetch_verify()
    rec("invalidate_on_middle_row_delete_same_rowid_same_size",
        pre["same_rowid"] and pre["same_size"] and pre["same_freelist"]
        and meta["candle_count_verified_invalidated"] is True
        and meta["candle_count_method"] == "rowid_max"
        and v3.get("invalidate_reason") == "sample_mismatch",
        dict(pre=pre, n=n, method=meta["candle_count_method"],
             reason=v3.get("invalidate_reason"),
             guard=(meta.get("candle_count_middle_delete_guard") or {})))

    # 4) 재검증 → 무효화 해제
    MR.verify_counts(verbose=False, invoked_by="test:95th:reverify")
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    n, meta = MR._rowid_count(con, "upbit")
    con.close()
    v4 = fetch_verify()
    rec("reverify_after_middle_delete",
        not v4.get("invalidated_epoch") and meta["candle_count_method"] == "count_exact"
        and n == v4.get("count_exact"),
        dict(n=n, count_exact=v4.get("count_exact"), method=meta["candle_count_method"]))

    # 5) 큰 중간 구간 삭제 → 페이지가 비어 freelist 증가(표본 밖 종목이어도 잡힌다)
    con = sqlite3.connect(str(db))
    con.execute("DELETE FROM candles_1m WHERE symbol IN "
                "('KRW-SYM010','KRW-SYM011','KRW-SYM012') AND ts_utc < ?",
                (1795000000 + 120 * 60,))
    con.commit()
    con.close()
    b5 = facts(db)
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    n, meta = MR._rowid_count(con, "upbit")
    con.close()
    v5 = fetch_verify()
    rec("invalidate_on_bulk_middle_delete_freelist",
        meta["candle_count_verified_invalidated"] is True
        and v5.get("invalidate_reason") in ("freelist_increased", "sample_mismatch", "page_count_decreased"),
        dict(reason=v5.get("invalidate_reason"), freelist=b5["freelist"],
             guard=(meta.get("candle_count_middle_delete_guard") or {})))

    ok = all(r["ok"] for r in RESULTS)
    print("\n== SUMMARY ==")
    print(json.dumps(dict(all_pass=ok, n=len(RESULTS),
                          failed=[r["case"] for r in RESULTS if not r["ok"]]), ensure_ascii=False))
    outp = WS / "research" / "test_results" / "verify_p95_middle_delete_20261127.json"
    outp.parent.mkdir(parents=True, exist_ok=True)
    outp.write_text(json.dumps(dict(at=MR.iso(), all_pass=ok, cases=RESULTS),
                               ensure_ascii=False, indent=1), encoding="utf-8")
    print("wrote", outp)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
