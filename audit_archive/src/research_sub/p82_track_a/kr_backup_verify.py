#!/usr/bin/env python3
"""82차 트랙A ② KR DB 일관 백업 + 복원 검증 (전환 전 필수 단계).

지시서: "쓰기 중인 SQLite는 일관된 백업 방식으로 복사한다. 복구용 사본에서 무결성,
테이블별 행 수, 종목별 시각 범위, 인덱스, 대표 기간 조회를 확인한다."
→ 이 스크립트는 `sqlite3.Connection.backup()`(온라인 백업 API)만 쓴다. 파일 복사(cp)를 쓰지 않는 이유:
   체크포인트·저널 상태에 따라 복사본이 깨질 수 있기 때문이다.
원본은 절대 수정·삭제하지 않는다(읽기 전용으로만 열고, 백업 API의 source로만 쓴다).
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
ROOT = Path("<WORKSPACE>")
KR = ROOT / "scheduled-actions" / "🇰🇷-한국주식-패턴-분석" / "state"
SRC = KR / "kr_1m.db"
OUT = ROOT / "research" / "p82_track_a"


def k(ts, fmt="%Y-%m-%d %H:%M"):
    return datetime.fromtimestamp(ts, KST).strftime(fmt)


def sha256(path, chunk=4 << 20):
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        while True:
            b = fh.read(chunk)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


def content_sha(con, batch=200_000):
    """전 행 지문 — 메모리를 쓰지 않고 스트리밍 해시(5.3M행 ≈ 수 초)."""
    h = hashlib.sha256()
    cur = con.execute("select symbol, ts_utc, close from candles_1m order by symbol, ts_utc")
    while True:
        rows = cur.fetchmany(batch)
        if not rows:
            break
        h.update("|".join(f"{r[0]}{r[1]}{r[2]:.6f}" for r in rows).encode())
    return h.hexdigest()


def file_facts(p: Path):
    st = p.stat()
    return {"path": str(p), "bytes": st.st_size, "mib": round(st.st_size / 1048576, 2),
            "mtime": datetime.fromtimestamp(st.st_mtime, KST).isoformat(timespec="seconds")}


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(KST).strftime("%Y%m%dT%H%M%S")
    facts = {"started": datetime.now(KST).isoformat(timespec="seconds")}
    # 1) 본체·WAL·저널·여유공간
    facts["source"] = file_facts(SRC)
    facts["sidecars"] = {s.name: file_facts(s) for s in (KR.glob("kr_1m.db-*"))}
    st = os.statvfs(KR)
    facts["filesystem"] = {"path": str(KR), "free_bytes": st.f_bavail * st.f_frsize,
                           "free_mib": round(st.f_bavail * st.f_frsize / 1048576, 1)}
    con = sqlite3.connect(f"file:{SRC}?mode=ro", uri=True, timeout=30)
    con.execute("PRAGMA query_only=ON")
    facts["source_pragmas"] = {
        "journal_mode": con.execute("PRAGMA journal_mode").fetchone()[0],
        "page_size": con.execute("PRAGMA page_size").fetchone()[0],
        "page_count": con.execute("PRAGMA page_count").fetchone()[0],
        "freelist": con.execute("PRAGMA freelist_count").fetchone()[0],
        "db_page_bytes": con.execute("PRAGMA page_size").fetchone()[0] * con.execute("PRAGMA page_count").fetchone()[0],
    }
    facts["source_schema"] = [(r[0], r[1]) for r in con.execute(
        "select type, name from sqlite_master where type in ('table','index') order by type, name")]
    # 원본 지문(대조용) — 행 수·해시 집계
    facts["source_fingerprint"] = {
        "candles_rows": con.execute("select count(*) from candles_1m").fetchone()[0],
        "symbols": con.execute("select count(distinct symbol) from candles_1m").fetchone()[0],
        "min_ts": con.execute("select min(ts_utc) from candles_1m").fetchone()[0],
        "max_ts": con.execute("select max(ts_utc) from candles_1m").fetchone()[0],
        "fetch_log_rows": con.execute("select count(*) from fetch_log").fetchone()[0],
        "receipts_rows": con.execute("select count(*) from bar_receipts").fetchone()[0],
        "ts_sum": con.execute("select sum(ts_utc) from candles_1m").fetchone()[0],
        # 전 행 체크섬: 종목·시각·종가를 문자열로 이어 붙인 sha (경계 검증용 결정적 지문)
        "content_sha": content_sha(con),
    }
    # 2) 온라인 백업
    dst = KR / "archive" / ("kr_1m_full_%s_%s.db" % (
        k(facts["source_fingerprint"]["min_ts"], "%Y%m%d"),
        k(facts["source_fingerprint"]["max_ts"], "%Y%m%d")))
    if dst.exists():
        dst = dst.with_name(dst.stem + "_" + stamp + ".db")
    t0 = time.time()
    bck = sqlite3.connect(str(dst))
    con.backup(bck, pages=2000, progress=None)
    bck.close()
    con.close()
    facts["backup"] = {"dest": str(dst), "seconds": round(time.time() - t0, 1), **file_facts(dst)}
    facts["backup"]["sha256"] = sha256(dst)

    # 3) 복구용 사본 검증
    v = sqlite3.connect(str(dst))
    v.execute("PRAGMA query_only=ON")
    val = {"integrity_check": v.execute("PRAGMA integrity_check").fetchall(),
           "quick_check": v.execute("PRAGMA quick_check").fetchone()[0],
           "foreign_key_check": v.execute("PRAGMA foreign_key_check").fetchall(),
           "pragmas": {"journal_mode": v.execute("PRAGMA journal_mode").fetchone()[0],
                       "page_size": v.execute("PRAGMA page_size").fetchone()[0],
                       "page_count": v.execute("PRAGMA page_count").fetchone()[0],
                       "freelist": v.execute("PRAGMA freelist_count").fetchone()[0]}}
    val["tables"] = {t: v.execute("select count(*) from %s" % t).fetchone()[0]
                     for (t,) in v.execute("select name from sqlite_master where type='table'")}
    val["indexes"] = [(r[0], r[1]) for r in v.execute(
        "select name, tbl_name from sqlite_master where type='index' order by tbl_name, name")]
    val["fingerprint"] = {
        "candles_rows": v.execute("select count(*) from candles_1m").fetchone()[0],
        "symbols": v.execute("select count(distinct symbol) from candles_1m").fetchone()[0],
        "min_ts": v.execute("select min(ts_utc) from candles_1m").fetchone()[0],
        "max_ts": v.execute("select max(ts_utc) from candles_1m").fetchone()[0],
        "ts_sum": v.execute("select sum(ts_utc) from candles_1m").fetchone()[0],
        "content_sha": content_sha(v),
    }
    val["fingerprint_match"] = all(
        val["fingerprint"][x] == facts["source_fingerprint"][x]
        for x in ("candles_rows", "symbols", "min_ts", "max_ts", "ts_sum", "content_sha"))
    # 종목별 시각 범위(상위·하위 5종목)
    rows = v.execute("select symbol, count(*), min(ts_utc), max(ts_utc) from candles_1m "
                     "group by symbol order by count(*) desc").fetchall()
    val["symbol_count"] = len(rows)
    val["per_symbol_extremes"] = {
        "most_bars": [{"symbol": s, "bars": n, "first": k(a), "last": k(b)} for s, n, a, b in rows[:5]],
        "fewest_bars": [{"symbol": s, "bars": n, "first": k(a), "last": k(b)} for s, n, a, b in rows[-5:]],
    }
    val["daily_rows"] = [{"date": k(d, "%Y-%m-%d"), "rows": n, "symbols": s}
                         for d, n, s in v.execute(
                             "select (ts_utc + 32400)/86400*86400 - 32400 as d, count(*), count(distinct symbol) "
                             "from candles_1m group by d order by d")]
    # 대표 기간 조회(원본과 동일 결과인지)
    # 대표 조회: 특정 종목·특정일의 봉 수와 마지막 종가
    rep_rows = v.execute("select symbol, count(*), min(ts_utc), max(ts_utc) from candles_1m "
                         "where ts_utc >= strftime('%s','2026-11-20 09:00:00')-32400 "
                         "and ts_utc < strftime('%s','2026-11-20 15:31:00')-32400 group by symbol "
                         "order by count(*) desc limit 3").fetchall()
    val["representative_query_20261120"] = [
        {"symbol": s, "bars": n, "first": k(a), "last": k(b)} for s, n, a, b in rep_rows]
    src_con = sqlite3.connect(f"file:{SRC}?mode=ro", uri=True)
    same = src_con.execute("select count(*) from candles_1m where ts_utc >= strftime('%s','2026-11-20 09:00:00')-32400 "
                           "and ts_utc < strftime('%s','2026-11-20 15:31:00')-32400").fetchone()[0]
    cop = v.execute("select count(*) from candles_1m where ts_utc >= strftime('%s','2026-11-20 09:00:00')-32400 "
                    "and ts_utc < strftime('%s','2026-11-20 15:31:00')-32400").fetchone()[0]
    val["representative_query_match"] = {"source_rows": same, "copy_rows": cop, "match": same == cop}
    src_con.close()
    v.close()

    # 4) 512MB 한도 적용 단위 실측: 이 프로세스에 걸린 ulimit -f
    import resource
    soft, hard = resource.getrlimit(resource.RLIMIT_FSIZE)
    facts["limit"] = {"rlimit_fsize_soft": soft, "rlimit_fsize_hard": hard,
                      "limit_mib": (round(soft / 1048576, 1) if soft != resource.RLIM_INFINITY else None),
                      "note": "개별 파일 상한(ulimit -f). state 폴더 합계가 아니라 파일 1개 기준."}
    out = {"kind": "p82_track_a_kr_backup_verify", "at": datetime.now(KST).isoformat(timespec="seconds"),
           "source": facts, "validation": val}
    path = OUT / f"kr_backup_verify_{stamp}.json"
    json.dump(out, open(path, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print("saved", path)
    print("backup", facts["backup"]["dest"], facts["backup"]["mib"], "MiB in", facts["backup"]["seconds"], "s")
    print("integrity", val["integrity_check"], "quick", val["quick_check"], "fk", len(val["foreign_key_check"]))
    print("tables", val["tables"])
    print("fingerprint_match", val["fingerprint_match"], "content_sha", val["fingerprint"]["content_sha"][:16])
    print("per-symbol count", val["symbol_count"], "daily", [(d["date"], d["rows"]) for d in val["daily_rows"]][-4:])
    print("rep match", val["representative_query_match"])
    print("limit", facts["limit"])
    return out


if __name__ == "__main__":
    main()
