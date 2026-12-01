#!/usr/bin/env python3
"""82차 트랙A ②-3 KR 라이브 DB 트림(최근 거래일만 남김) — 빠르고 안전한 경로.

앞선 '분할 샤드' 구현은 이 파일시스템에서 표 읽기 속도(콜드 ~5MB/s) 때문에 5.3M행을
두 번 훑는 데 5분 이상 걸렸다. 여기서는 **필요한 꼬리만** 읽는다:

  · 정렬 키 = rowid(봉 적재 순서). cutoff 이상 첫 rowid를 이분탐색으로 찾아
    `rowid >= X` 구간만 스트리밍 복사한다(읽는 양 5.3M → ~2.1M).
  · 아카이브(과거 전량)는 이미 검증된 **전량 백업**을 그대로 쓴다
    (`state/archive/kr_1m_full_20261110_20261123.db`, sha256 기록). 백업은 '백업'이므로
    꼬리 구간이 양쪽에 있는 것은 정상이며, 아래 검증은 **라이브에서 빠진 구간이 백업에
    그대로 있는지**와 **남긴 구간이 원본과 한 행도 다르지 않은지**를 본다.
  · 교체 전에 스냅샷 이후 새로 들어온 봉(delta)을 반영하고 합계를 다시 맞춘다.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sqlite3
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
ROOT = Path("<WORKSPACE>")
KR = ROOT / "scheduled-actions" / "🇰🇷-한국주식-패턴-분석" / "state"
LIVE = KR / "kr_1m.db"
ARCH = KR / "archive"
OUT = ROOT / "research" / "p82_track_a"
LIMIT_MIB = 512.0


def k(ts, fmt="%Y-%m-%d %H:%M"):
    return datetime.fromtimestamp(int(ts), KST).strftime(fmt)


def q1(con, sql, args=()):
    r = con.execute(sql, args).fetchone()
    return r[0] if r else None


def ddl_of(con):
    return [r[0] for r in con.execute(
        "select sql from sqlite_master where sql is not null and name not like 'sqlite_%'")]


def day_hash(con, day_epoch, schema="main"):
    h = hashlib.sha256()
    n = 0
    for sym, ts, o, hi, lo, c, v in con.execute(
            "select symbol, ts_utc, open, high, low, close, volume from %s.candles_1m "
            "where (ts_utc+32400)/86400 = ? order by symbol, ts_utc" % schema, (day_epoch,)):
        h.update(f"{sym}{ts}{o:.6f}{hi:.6f}{lo:.6f}{c:.6f}{v:.1f}|".encode())
        n += 1
    return n, h.hexdigest()


def find_split_rowid(con, cutoff):
    """rowid 순서에서 ts_utc >= cutoff 인 첫 rowid (이분탐색). 봉 적재 순서가 시간순이라는
    성질을 쓰되, 결과를 '앞은 모두 cutoff 미만 / 뒤는 모두 cutoff 이상'으로 검증한다."""
    lo, hi = 1, q1(con, "select max(rowid) from candles_1m") or 0
    if q1(con, "select min(ts_utc) from candles_1m") >= cutoff:
        return 1
    if q1(con, "select max(ts_utc) from candles_1m") < cutoff:
        return hi + 1
    while lo < hi:
        mid = (lo + hi) // 2
        mn = q1(con, "select min(ts_utc) from candles_1m where rowid between ? and ?", (mid, mid + 5000))
        if mn is None:
            lo = mid + 1
            continue
        if mn >= cutoff:
            hi = mid
        else:
            mx = q1(con, "select max(ts_utc) from candles_1m where rowid between ? and ?", (mid, mid + 5000))
            if mx is not None and mx < cutoff:
                lo = mid + 5001
            else:
                # 경계가 이 구간 안에 있다 → 선형으로 좁힌다
                r = con.execute("select rowid from candles_1m where rowid between ? and ? and ts_utc >= ? "
                                "order by rowid limit 1", (mid, mid + 5000, cutoff)).fetchone()
                if r:
                    return r[0]
                lo = mid + 5001
    return lo


def run(cutoff_date, batch=50_000, apply_swap=False):
    cutoff = int(datetime.strptime(cutoff_date, "%Y-%m-%d").replace(tzinfo=KST).timestamp())
    stamp = datetime.now(KST).strftime("%Y%m%dT%H%M%S")
    t0 = time.time()
    res = {"stamp": stamp, "cutoff_kst": k(cutoff), "live_before_mib": round(LIVE.stat().st_size / 1048576, 2)}
    src = sqlite3.connect(f"file:{LIVE}?mode=ro", uri=True, timeout=30)
    src.execute("PRAGMA query_only=ON")
    ddl = ddl_of(src)
    split_rowid = find_split_rowid(src, cutoff)
    res["split_rowid"] = split_rowid
    # rowid 순서가 완전한 시간순은 아니다(늦게 들어온 과거 봉). 이분탐색은 **빠른 길**로만 쓰고,
    # 꼬리 구간에서 빠질 수 있는 '앞쪽 구간의 최근 봉'은 별도 조건으로 함께 복사한다.
    res["keep_rows_est"] = q1(src, "select count(*) from candles_1m where rowid >= ?", (split_rowid,))
    res["drop_rows_est"] = q1(src, "select count(*) from candles_1m where rowid < ?", (split_rowid,))
    res["source_max_ts"] = q1(src, "select max(ts_utc) from candles_1m")

    # 1) 새 라이브 파일: 꼬리만
    new = KR / ("kr_1m_trim_%d.db" % cutoff)
    if new.exists():
        new.unlink()
    d = sqlite3.connect(str(new))
    d.execute("PRAGMA journal_mode=OFF")
    d.execute("PRAGMA synchronous=OFF")
    for stmt in ddl:
        d.execute(stmt)
    d.commit()
    n = 0
    for sql, args in (("select * from candles_1m where rowid >= ?", (split_rowid,)),
                      ("select * from candles_1m where rowid < ? and ts_utc >= ?", (split_rowid, cutoff))):
        cur = src.execute(sql, args)
        while True:
            rows = cur.fetchmany(batch)
            if not rows:
                break
            d.executemany("insert or ignore into candles_1m values (?,?,?,?,?,?,?,?)", rows)
            n += len(rows)
    d.executemany("insert or ignore into bar_receipts values (?,?,?)",
                  src.execute("select * from bar_receipts where bar_ts >= ?", (cutoff,)).fetchall())
    ncol = len(d.execute("pragma table_info(fetch_log)").fetchall())
    d.executemany("insert or replace into fetch_log values (%s)" % ",".join("?" * ncol),
                  src.execute("select * from fetch_log").fetchall())
    d.commit()
    res["copied_rows"] = n
    res["keep_rows_src"] = q1(src, "select count(*) from candles_1m where ts_utc >= ?", (cutoff,))
    res["drop_rows_src"] = q1(src, "select count(*) from candles_1m where ts_utc < ?", (cutoff,))
    res["new_mib"] = round(new.stat().st_size / 1048576, 2)
    res["copy_s"] = round(time.time() - t0, 1)

    # 2) 검증: 남긴 날짜는 원본과 지문 동일 / 버린 날짜는 백업에 동일하게 존재
    nd = sqlite3.connect(f"file:{new}?mode=ro", uri=True)
    days_keep = [int(r[0]) for r in nd.execute(
        "select distinct (ts_utc+32400)/86400 from candles_1m order by 1")]
    days_drop = [int(r[0]) for r in src.execute(
        "select distinct (ts_utc+32400)/86400 from candles_1m where ts_utc < ? order by 1", (cutoff,))]
    keep_ok, keep_detail = True, []
    for day in days_keep:
        a = day_hash(nd, day)
        b = day_hash(src, day)
        keep_ok &= (a == b)
        keep_detail.append({"day": k(day * 86400 - 32400, "%Y-%m-%d"), "rows_new": a[0], "rows_src": b[0],
                            "sha_match": a == b})
    nd.close()
    res["keep_days_verified"] = keep_detail
    res["keep_sha_match"] = keep_ok
    backup = sorted(ARCH.glob("kr_1m_full_*.db"))[-1] if list(ARCH.glob("kr_1m_full_*.db")) else None
    drop_ok, drop_detail = True, []
    if backup:
        bk = sqlite3.connect(f"file:{backup}?mode=ro", uri=True)
        for day in days_drop:
            a = day_hash(bk, day)
            b = day_hash(src, day)
            drop_ok &= (a == b)
            drop_detail.append({"day": k(day * 86400 - 32400, "%Y-%m-%d"), "rows_backup": a[0],
                                "rows_src": b[0], "sha_match": a == b})
        bk.close()
    res["drop_days_in_backup"] = {"backup": str(backup), "all_match": drop_ok, "detail": drop_detail}
    res["integrity_new"] = [r[0] for r in sqlite3.connect(f"file:{new}?mode=ro", uri=True)
                            .execute("PRAGMA integrity_check")]
    res["verify_s"] = round(time.time() - t0, 1)
    ok = (keep_ok and drop_ok and res["integrity_new"] == ["ok"]
          and res["new_mib"] <= LIMIT_MIB and n == res["keep_rows_src"])
    res["all_pass"] = ok
    if not (apply_swap and ok):
        json.dump(res, open(OUT / f"kr_trim_{stamp}.json", "w", encoding="utf-8"),
                  ensure_ascii=False, indent=1)
        print(json.dumps({x: res[x] for x in ("cutoff_kst", "keep_rows_src", "drop_rows_src", "copied_rows", "new_mib",
                                              "keep_sha_match", "integrity_new", "all_pass",
                                              "verify_s")}, ensure_ascii=False))
        return res
    # 3) delta 반영 후 원자적 교체
    live_now = sqlite3.connect(f"file:{LIVE}?mode=ro", uri=True)
    stage_max = res["source_max_ts"]
    live_max = q1(live_now, "select max(ts_utc) from candles_1m")
    delta = 0
    if live_max and stage_max and live_max > stage_max:
        rows = live_now.execute("select * from candles_1m where ts_utc > ?", (stage_max,)).fetchall()
        recs = live_now.execute("select * from bar_receipts where bar_ts > ?", (stage_max,)).fetchall()
        d = sqlite3.connect(str(new))
        d.executemany("insert or ignore into candles_1m values (?,?,?,?,?,?,?,?)", rows)
        d.executemany("insert or ignore into bar_receipts values (?,?,?)", recs)
        d.commit()
        d.close()
        delta = len(rows)
    live_now.close()
    res["delta_rows"] = delta
    res["new_mib_after_delta"] = round(new.stat().st_size / 1048576, 2)
    os.replace(str(new), str(LIVE))
    res["swapped"] = True
    res["live_after_mib"] = round(LIVE.stat().st_size / 1048576, 2)
    res["live_sha256_after"] = hashlib.sha256(open(LIVE, "rb").read()).hexdigest()
    res["total_s"] = round(time.time() - t0, 1)
    json.dump(res, open(OUT / f"kr_trim_{stamp}.json", "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print(json.dumps({x: res.get(x) for x in ("cutoff_kst", "keep_rows", "new_mib", "live_after_mib",
                                              "delta_rows", "swapped", "total_s")}, ensure_ascii=False))
    return res


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--cutoff-date", default="2026-11-19")
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args()
    run(a.cutoff_date, apply_swap=a.apply)
