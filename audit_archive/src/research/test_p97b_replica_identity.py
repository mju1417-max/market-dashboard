#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""97차 0031 후속(2026-11-28) — **검증값의 신원 불일치** 수리 검증.

실사고: `mr_db_facts_verify.json` 의 upbit 값(2,531,661행 / equal=true)이 라이브
`upbit_1m.db`(97.7만행)가 아니라 **분할 전 옛 복제본** `upbit_1m.replica.db`(254만행)를 잰
값이었는데, `db_identity` 는 원본 경로 것을 적혀 있어 자동 무효화가 걸리지 않았다.

이 테스트가 확인하는 것
  1. `verify_counts` 는 **원본을 먼저** 열고, 실제로 읽은 파일의 신원을 남긴다(verified_target/read_file).
  2. 복제본으로 폴백한 경우, 신선도 증명이 실패하면 `count_exact`·`equal` 을 None 으로 두고
     잰 값은 `replica_observed` 에만 남긴다(라이브 사실로 게시 금지).
  3. 신선도가 증명된 복제본(재씨앗 직후)은 정상 기록된다.
  4. `_rowid_count` 는 복제본에서 잰(또는 표시 없는 구 레코드) 검증값을 쓰지 않고 무효화한다.
  5. `wal_replica`: 옛 복제본을 `needs_reseed` 로 내리고 증분을 멈추며, `resolve_reader` 가
     원본으로 폴백한다. 재씨앗 뒤에는 다시 복제본을 쓴다.

운영 DB·운영 state 는 건드리지 않는다(임시 디렉터리 + DBS 패치).
  python3 research/test_p97b_replica_identity.py
"""
from __future__ import annotations

import json
import os
import shutil
import sqlite3
import sys
from pathlib import Path

WS = Path("<WORKSPACE>")
TMP = WS / "tmp" / "mr97b_test"
os.environ["DASH_STATE_DIR"] = str(TMP)
sys.path.insert(0, str(WS / "research"))

import monitor_research_20261120 as MR  # noqa: E402
import wal_replica as WR  # noqa: E402

RESULTS = []


def rec(name, ok, detail):
    RESULTS.append(dict(case=name, ok=bool(ok), detail=detail))
    print(("PASS " if ok else "FAIL ") + name + " :: " + json.dumps(detail, ensure_ascii=False)[:400])


def make_db(path: Path, n_bar=300, n_sym=6, base_ts=1795000000, start_offset=0):
    if path.exists():
        path.unlink()
    con = sqlite3.connect(str(path))
    con.execute("""CREATE TABLE candles_1m (
        market TEXT NOT NULL, ts_utc TEXT NOT NULL,
        open REAL, high REAL, low REAL, close REAL, volume REAL)""")
    con.execute("CREATE INDEX ix_ts ON candles_1m(market, ts_utc)")
    con.execute("CREATE TABLE fetch_log (market TEXT PRIMARY KEY, status TEXT)")
    for s in range(n_sym):
        m = "KRW-SYM%02d" % s
        con.executemany("INSERT INTO candles_1m VALUES(?,?,?,?,?,?,?)",
                        [(m, "2026-11-%02dT%02d:%02d:00" % (10 + start_offset + i // 1440,
                                                            (i // 60) % 24, i % 60),
                          100.0 + i, 101.0, 99.0, 100.5, 1.0) for i in range(n_bar)])
        con.execute("INSERT INTO fetch_log VALUES(?, 'ok')", (m,))
    con.commit()
    con.close()


def verify(mkt="upbit"):
    return json.loads((TMP / "mr_db_facts_verify.json").read_text(encoding="utf-8")).get(mkt) or {}


def count_rows(path):
    con = sqlite3.connect("file:%s?mode=ro" % path, uri=True)
    try:
        return int(con.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0])
    finally:
        con.close()


def main():
    if TMP.exists():
        shutil.rmtree(TMP)
    TMP.mkdir(parents=True, exist_ok=True)
    src = TMP / "upbit_1m.db"
    make_db(src, n_bar=300, n_sym=6)                     # 원본 300행/종목
    MR.DBS = {"upbit": src}
    live_rows = count_rows(src)

    # ── 1) 원본 우선 검증 — 실제로 읽은 파일의 신원을 남긴다
    out = MR.verify_counts(verbose=False, invoked_by="test:97b")
    v = out["upbit"]
    rec("verify_prefers_source_and_records_read_file",
        v.get("verified_target") == "source" and v.get("verified_for_source") is True
        and v.get("count_exact") == live_rows and v.get("equal") is True
        and v.get("db_identity", {}).get("inode") == v.get("source_identity", {}).get("inode")
        and v.get("read_file") == src.name,
        {k: v.get(k) for k in ("verified_target", "verified_for_source", "read_file", "rowid",
                               "count_exact", "equal", "identity_matches_source")})

    # ── 2) 옛 복제본이 옆에 있어도 원본을 잰다 (사고 재현 조건)
    make_db(TMP / "seed_old.db", n_bar=600, n_sym=6, start_offset=-20)   # 옛 스냅숏 = 더 많은 행
    old = WR.replica_path(src)
    shutil.copyfile(TMP / "seed_old.db", old)
    WR._write_atomic(WR.manifest_path(src), (json.dumps({
        "schema": 3, "kind": "sqlite_incremental_replica", "generated_at": WR._now_iso(),
        "status": "ok",
        "source": {"file": src.name},
        "replica": {"file": old.name, "bytes": old.stat().st_size},
        "watermark": {"table": "candles_1m", "rows": count_rows(old), "max_ts": "2026-11-20T00:00:00"},
        "checks": {}, "defects": [],
    }, ensure_ascii=False) + "\n").encode())
    res = WR.resolve_reader(src)
    rec("resolve_rejects_replica_larger_than_source",
        res[0] == src and "replica_larger_than_source" in (res[1].get("reason") or ""),
        {"used": res[1].get("used"), "reason": res[1].get("reason")})
    out2 = MR.verify_counts(verbose=False, invoked_by="test:97b:with_old_replica")
    v2 = out2["upbit"]
    rec("verify_reads_live_not_old_replica",
        v2.get("verified_target") == "source" and v2.get("count_exact") == live_rows
        and v2.get("count_exact") != count_rows(old),
        {"count_exact": v2.get("count_exact"), "live": live_rows, "old_replica": count_rows(old),
         "verified_target": v2.get("verified_target")})

    # ── 3) 부득이 복제본으로 폴백했는데 신선도 증명이 실패하면 → 값을 라이브 사실로 남기지 않는다
    proof = MR._replica_read_proof(src, old)
    rec("replica_proof_flags_stale_copy",
        proof.get("trusted") is False and any("replica_larger_than_source" in p
                                              for p in proof.get("problems") or []),
        {"trusted": proof.get("trusted"), "problems": proof.get("problems")})

    real_open = MR.safe_ro.open_ro

    def fake_open_to_old(p, **kw):
        conn = sqlite3.connect("file:%s?mode=ro" % old, uri=True)
        conn.execute("PRAGMA query_only=1")
        return conn, {"db": str(p), "mode": "replica_ro", "snapshot": str(old), "label": "upbit"}

    MR.safe_ro.open_ro = fake_open_to_old
    try:
        out3 = MR.verify_counts(verbose=False, invoked_by="test:97b:forced_replica")
    finally:
        MR.safe_ro.open_ro = real_open
    v3 = out3["upbit"]
    rec("forced_stale_replica_never_published_as_live",
        v3.get("verified_target") == "replica" and v3.get("verified_for_source") is False
        and v3.get("count_exact") is None and v3.get("equal") is None
        and v3.get("refused_reason") == "replica_not_fresh"
        and (v3.get("replica_observed") or {}).get("count_exact") == count_rows(old)
        and v3.get("identity_matches_source") is False,
        {k: v3.get(k) for k in ("verified_target", "verified_for_source", "count_exact",
                                "refused_reason", "identity_matches_source", "read_file")})

    # ── 4) 그 레코드가 남아 있어도 _rowid_count 는 그 값을 쓰지 않고 무효화한다
    con = sqlite3.connect(str(src))
    n, meta = MR._rowid_count(con, "upbit")
    con.close()
    v4 = verify()
    rec("rowid_count_refuses_replica_verified_value",
        meta["candle_count_method"] == "rowid_max" and meta["candle_count_verified_invalidated"] is True
        and v4.get("invalidate_reason") == "verified_from_replica_no_proof" and n == live_rows,
        {"n": n, "method": meta["candle_count_method"],
         "invalidated": meta["candle_count_verified_invalidated"],
         "reason": v4.get("invalidate_reason"), "target": meta.get("candle_count_verified_target")})

    # ── 5) 표시가 없는 **구 레코드**(read_mode=replica_ro)도 쓰지 않는다 (오늘 사고 파일 그대로)
    st = json.loads((TMP / "mr_db_facts_verify.json").read_text(encoding="utf-8"))
    st["upbit"] = {"db": src.name, "checked_at": MR.iso(), "verified_epoch": MR.time.time(),
                   "db_identity": MR._db_identity(src), "rowid": count_rows(old),
                   "count_exact": count_rows(old), "equal": True, "read_mode": "replica_ro",
                   "invoked_by": "cli:--verify-counts"}
    (TMP / "mr_db_facts_verify.json").write_text(json.dumps(st, ensure_ascii=False), encoding="utf-8")
    con = sqlite3.connect(str(src))
    n, meta = MR._rowid_count(con, "upbit")
    con.close()
    v5 = verify()
    rec("legacy_replica_record_is_invalidated",
        n == live_rows and meta["candle_count_method"] == "rowid_max"
        and meta["candle_count_verified_invalidated"] is True
        and v5.get("invalidate_reason") == "verified_from_replica_no_proof",
        {"n": n, "method": meta["candle_count_method"], "reason": v5.get("invalidate_reason")})

    # ── 6) wal_replica 증분은 옛 복제본에 더 쓰지 않고 needs_reseed 로 내린다
    man = WR.sync(src, budget_s=5, quiet=True)
    rec("sync_stops_on_stale_replica",
        man.get("status") == "needs_reseed" and man.get("reason", "").startswith("replica_larger_than_source")
        and count_rows(old) == count_rows(TMP / "seed_old.db"),
        {"status": man.get("status"), "reason": man.get("reason"),
         "replica_rows_before": count_rows(TMP / "seed_old.db"), "replica_rows_after": count_rows(old)})

    # ── 7) 재씨앗(publish) → 신선도 증명 통과 → 복제본을 다시 쓴다
    man2 = WR.publish(src, budget_s=60, quiet=True)
    res2 = WR.resolve_reader(src)
    rec("reseed_restores_usable_replica",
        man2.get("status") == "ok" and res2[0] == old and man2.get("seed", {}).get("identity", {}).get("inode")
        == MR._db_identity(src).get("inode"),
        {"status": man2.get("status"), "used": res2[1].get("used"), "reason": res2[1].get("reason"),
         "seed_kind": (man2.get("seed") or {}).get("kind"), "defects": man2.get("defects")})

    # 7-b) 재씨앗된 복제본은 verify_counts 가 (복제본으로 읽어도) 신뢰한다
    real_open2 = MR.safe_ro.open_ro

    def fake_open_to_new(p, **kw):
        conn = sqlite3.connect("file:%s?mode=ro" % old, uri=True)
        conn.execute("PRAGMA query_only=1")
        return conn, {"db": str(p), "mode": "replica_ro", "snapshot": str(old), "label": "upbit"}

    MR.safe_ro.open_ro = fake_open_to_new
    try:
        out7 = MR.verify_counts(verbose=False, invoked_by="test:97b:fresh_replica")
    finally:
        MR.safe_ro.open_ro = real_open2
    v7 = out7["upbit"]
    rec("fresh_replica_is_trusted",
        v7.get("verified_for_source") is True and v7.get("count_exact") == live_rows
        and v7.get("verified_target") == "replica",
        {k: v7.get(k) for k in ("verified_target", "verified_for_source", "count_exact", "equal")})

    # ── 8) 원본이 교체되면(씨앗 이후 inode 변경) 복제본을 쓰지 않는다
    man3 = WR.read_manifest(src)
    alt = TMP / "alt.db"
    make_db(alt, n_bar=200, n_sym=6)
    WR.publish(alt, quiet=True)                     # alt 씨앗(사본 경로는 alt 기준)
    os.replace(alt, src)                            # 원본 교체 → inode 변경
    res3 = WR.resolve_reader(src)
    rec("source_replacement_rejects_replica",
        res3[0] == src and "source_replaced_since_seed" in (res3[1].get("reason") or ""),
        {"used": res3[1].get("used"), "reason": res3[1].get("reason"),
         "manifest_at": (man3 or {}).get("generated_at")})

    ok = all(r["ok"] for r in RESULTS)
    print("\n== SUMMARY ==")
    print(json.dumps(dict(all_pass=ok, n=len(RESULTS),
                          failed=[r["case"] for r in RESULTS if not r["ok"]]), ensure_ascii=False))
    outp = WS / "research" / "test_results" / "verify_p97b_replica_identity_20261128.json"
    outp.parent.mkdir(parents=True, exist_ok=True)
    outp.write_text(json.dumps(dict(at=MR.iso(), all_pass=ok, cases=RESULTS), ensure_ascii=False, indent=1),
                    encoding="utf-8")
    print("wrote", outp)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
