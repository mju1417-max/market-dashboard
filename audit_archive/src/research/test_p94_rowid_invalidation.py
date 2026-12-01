#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""94차 #20171 3항 검증 — MAX(rowid) 참고값 / COUNT(*) 검증 시각 / 자동 무효화 / 캐시 실패 기록.

운영 DB·운영 state 는 건드리지 않는다: 임시 디렉터리에 작은 DB 를 만들어 `DBS` 를 바꿔 끼우고,
`DASH_STATE_DIR` 도 임시 경로를 준다.

  python3 research/test_p94_rowid_invalidation.py
"""
from __future__ import annotations

import json
import os
import shutil
import sqlite3
import sys
import tempfile
import time
from pathlib import Path

WS = Path("<WORKSPACE>")
TMP = WS / "tmp" / "mr94_test"
os.environ["DASH_STATE_DIR"] = str(TMP)
sys.path.insert(0, str(WS / "research"))

import monitor_research_20261120 as MR  # noqa: E402

RESULTS = []


def rec(name, ok, detail):
    RESULTS.append(dict(case=name, ok=bool(ok), detail=detail))
    print(("PASS " if ok else "FAIL ") + name + " :: " + json.dumps(detail, ensure_ascii=False)[:300])


def make_db(path: Path, n=200):
    if path.exists():
        path.unlink()
    con = sqlite3.connect(str(path))
    con.execute("CREATE TABLE candles_1m(market TEXT NOT NULL, ts_utc TEXT NOT NULL, close REAL)")
    con.execute("CREATE INDEX ix ON candles_1m(market, ts_utc)")
    for i in range(n):
        con.execute("INSERT INTO candles_1m(market, ts_utc, close) VALUES('UP', ?, ?)",
                    ("2026-11-27T%02d:%02d:00" % (i // 60, i % 60), 100.0 + i))
    con.commit()
    con.close()


def fetch_verify(mkt="upbit"):
    return json.loads((TMP / "mr_db_facts_verify.json").read_text(encoding="utf-8")).get(mkt) or {}


def main():
    if TMP.exists():
        shutil.rmtree(TMP)
    TMP.mkdir(parents=True, exist_ok=True)
    db = TMP / "upbit_1m.db"
    make_db(db, 200)
    MR.DBS = {"upbit": db}

    # 1) 검증 → 정확값 사용
    out = MR.verify_counts(verbose=False, invoked_by="test:94th")
    v = out["upbit"]
    rec("verify_counts_records_identity",
        v.get("equal") is True and v.get("count_exact") == 200 and v.get("db_identity", {}).get("inode"),
        {k: v.get(k) for k in ("rowid", "count_exact", "equal", "invoked_by", "publish_path")})
    conn = sqlite3.connect(str(db))
    n, meta = MR._rowid_count(conn, "upbit")
    conn.close()
    rec("exact_used_when_unchanged", n == 200 and meta["candle_count_method"] == "count_exact",
        {k: meta.get(k) for k in ("candle_count_method", "candle_count_verified_at", "candle_count_verified_invalidated")})

    # 2) 행 삭제(rowid 감소·크기 감소) → 자동 무효화
    conn = sqlite3.connect(str(db))
    conn.execute("DELETE FROM candles_1m WHERE rowid > 150")
    conn.commit()
    conn.close()
    conn = sqlite3.connect(str(db))
    n, meta = MR._rowid_count(conn, "upbit")
    conn.close()
    v2 = fetch_verify()
    rec("invalidate_on_row_deletion",
        n == 150 and meta["candle_count_verified_invalidated"] is True
        and meta["candle_count_method"] == "rowid_max"
        and v2.get("invalidate_reason") in ("size_decreased", "rowid_decreased", "file_rewritten"),
        dict(n=n, method=meta["candle_count_method"], reason=v2.get("invalidate_reason"),
             invalidated_at=v2.get("invalidated_at"),
             kept_snapshot=bool(v2.get("invalidated_snapshot"))))

    # 3) 다시 검증하면 무효화가 해제되고 정확값이 쓰인다
    MR.verify_counts(verbose=False, invoked_by="test:94th:reverify")
    conn = sqlite3.connect(str(db))
    n, meta = MR._rowid_count(conn, "upbit")
    conn.close()
    v3 = fetch_verify()
    rec("reverify_clears_invalidation",
        n == 150 and meta["candle_count_method"] == "count_exact" and not v3.get("invalidated_epoch"),
        dict(n=n, method=meta["candle_count_method"], previous_invalidated=bool(v3.get("previous_invalidated"))))

    # 4) VACUUM(압축) → 크기 감소 감지
    conn = sqlite3.connect(str(db))
    conn.execute("DELETE FROM candles_1m WHERE rowid > 140")
    conn.commit()
    conn.execute("VACUUM")
    conn.commit()
    conn.close()
    conn = sqlite3.connect(str(db))
    n, meta = MR._rowid_count(conn, "upbit")
    conn.close()
    v4 = fetch_verify()
    rec("invalidate_on_vacuum",
        n == 140 and meta["candle_count_verified_invalidated"] is True,
        dict(n=n, reason=v4.get("invalidate_reason"), size_before=(v4.get("invalidated_snapshot") or {}).get("db_identity", {}).get("size"),
             size_now=meta.get("db_identity_now", {}).get("size")))

    # 5) DB 파일 교체(inode 변경)
    MR.verify_counts(verbose=False, invoked_by="test:94th:reverify2")
    alt = TMP / "alt.db"
    make_db(alt, 160)
    os.replace(alt, db)                       # inode 가 바뀐다
    conn = sqlite3.connect(str(db))
    n, meta = MR._rowid_count(conn, "upbit")
    conn.close()
    v5 = fetch_verify()
    rec("invalidate_on_db_replacement",
        meta["candle_count_verified_invalidated"] is True and v5.get("invalidate_reason") in
        ("db_replaced", "size_decreased"),
        dict(n=n, reason=v5.get("invalidate_reason")))

    # 6) 캐시 갱신 실패 기록 — 시도만 있고 종료 기록이 없는 경우(timeout/강제종료)
    MR.mark_refresh_attempt("refresh")
    st = json.loads((TMP / "mr_refresh_state.json").read_text(encoding="utf-8"))
    st["attempt_started_epoch"] = time.time() - 120      # 2분 전에 시작, 끝기록 없음
    st["attempt_started_at"] = MR.iso()
    (TMP / "mr_refresh_state.json").write_text(json.dumps(st, ensure_ascii=False), encoding="utf-8")
    h = MR.cache_health()
    rec("cache_health_reports_killed_attempt",
        h.get("attempt_unfinished") is True and bool(h.get("last_error")) and h.get("last_failed_at"),
        {k: h.get(k) for k in ("attempt_unfinished", "last_error", "last_failed_at", "stale_age_sec",
                               "cache_age_sec", "consecutive_failures")})

    # 7) 정상 갱신 → 실패 기록이 지워지고 last_ok 가 남는다
    _orig_build, _orig_enrich = MR.build, MR.enrich
    MR.build = lambda: {"generated_at": MR.iso(), "schema": 3, "markets": {}}   # 운영 DB 읽기 없이 경로만 검증
    MR.enrich = lambda d: d
    try:
        doc = MR.build_and_save()
    finally:
        MR.build, MR.enrich = _orig_build, _orig_enrich
    MR.mark_refresh_ok(doc, "refresh")
    h2 = MR.cache_health()
    rec("cache_health_ok_after_success",
        h2.get("attempt_unfinished") is False and h2.get("last_error") in (None, "")
        and bool(h2.get("last_ok_at")) and h2.get("consecutive_failures") == 0,
        {k: h2.get(k) for k in ("attempt_unfinished", "last_error", "last_ok_at", "cache_age_sec")})
    rec("built_doc_contains_cache_health", "cache_health" in doc and "cache_state" in doc,
        {"keys": [k for k in doc.keys() if k.startswith("cache")]})

    # 8) 예외 실패 기록
    try:
        raise TimeoutError("simulated timeout")
    except Exception as exc:            # noqa: BLE001
        MR.mark_refresh_fail(exc, "refresh")
    h3 = MR.cache_health()
    rec("cache_health_reports_exception",
        "TimeoutError" in str(h3.get("last_error")) and h3.get("consecutive_failures") == 1
        and bool(h3.get("last_failed_at")),
        {k: h3.get(k) for k in ("last_error", "last_failed_at", "consecutive_failures", "stale_age_sec")})

    ok = all(r["ok"] for r in RESULTS)
    print("\n== SUMMARY ==")
    print(json.dumps(dict(all_pass=ok, n=len(RESULTS), failed=[r["case"] for r in RESULTS if not r["ok"]]),
                     ensure_ascii=False))
    outp = WS / "research" / "test_results" / "verify_p94_rowid_20261127.json"
    outp.parent.mkdir(parents=True, exist_ok=True)
    outp.write_text(json.dumps(dict(at=MR.iso(), all_pass=ok, cases=RESULTS), ensure_ascii=False, indent=1),
                    encoding="utf-8")
    print("wrote", outp)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
