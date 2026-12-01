#!/usr/bin/env python3
"""82차 트랙A ②-3c KR 라이브 DB 트림(최종 확정판) — 종목 단위 색인 읽기.

앞선 판들이 느렸던 이유를 실측으로 분해하면
  · 전체 표 스캔은 콜드 ~5MB/s, `ORDER BY`가 붙으면 /tmp(128MB tmpfs)로 정렬이 흘러 더 느려진다.
  · PK가 (symbol, ts_utc)이므로 **종목별로 읽으면 색인만 탄다**(수 ms).
  · 삽입도 (symbol, ts_utc) 순서로 들어가면 b-tree가 순차 성장해 빠르다.
그래서 종목 단위로 읽어 그대로 넣는다. 기대 소요: 3.2k 쿼리 + 1.6M행 삽입 ≈ 60~90초.

경계: 과거 전량은 `state/archive/kr_1m_full_*.db`(전량 백업, sha256 기록)이 보존한다.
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


def day_hashes_from_rows(rows_iter):
    stats, hh = {}, {}
    for r in rows_iter:
        sym, ts = r[0], int(r[1])
        o, hi, lo, c, v = r[-5], r[-4], r[-3], r[-2], r[-1]
        d = (ts + 32400) // 86400
        stats[d] = stats.get(d, 0) + 1
        hh.setdefault(d, hashlib.sha256()).update(
            f"{sym}{ts}{o:.6f}{hi:.6f}{lo:.6f}{c:.6f}{v:.1f}|".encode())
    return {d: {"rows": stats[d], "sha": hh[d].hexdigest()} for d in stats}


def main(cutoff_date, apply_swap, only_copy=False):
    cutoff = int(datetime.strptime(cutoff_date, "%Y-%m-%d").replace(tzinfo=KST).timestamp())
    stamp = datetime.now(KST).strftime("%Y%m%dT%H%M%S")
    t0 = time.time()
    res = {"stamp": stamp, "cutoff_kst": k(cutoff), "live_before_mib": round(LIVE.stat().st_size / 1048576, 2)}
    src = sqlite3.connect(f"file:{LIVE}?mode=ro", uri=True, timeout=30)
    src.execute("PRAGMA query_only=ON")
    new = KR / ("kr_1m_trim2_%d.db" % cutoff)
    copy_state = OUT / "kr_trim3_copy.json"
    reuse = False
    if not only_copy and copy_state.exists() and new.exists():
        cs = json.load(open(copy_state, encoding="utf-8"))
        reuse = (cs.get("cutoff") == cutoff and cs.get("dest") == str(new))
    if reuse:
        print("reuse copy:", new.name, flush=True)
    elif new.exists():
        new.unlink()
    d = sqlite3.connect(str(new))
    d.execute("PRAGMA journal_mode=OFF")
    d.execute("PRAGMA synchronous=OFF")
    for stmt in [r[0] for r in src.execute(
            "select sql from sqlite_master where sql is not null and name not like 'sqlite_%'")]:
        d.execute(stmt)
    d.commit()
    symbols = [r[0] for r in src.execute("select distinct symbol from candles_1m order by symbol")]
    if reuse:
        cs = json.load(open(copy_state, encoding="utf-8"))
        res.update(copied_rows=cs["copied_rows"], new_mib=cs["new_mib"], copy_s=cs["copy_s"])
        h_src = {int(dd): vv for dd, vv in cs["keep_days_src"].items()}
        res["symbols"] = cs.get("n_symbols")
        n = cs["copied_rows"]
        src_rows_all = []
        new_ready = True
    else:
        new_ready = False
    if new_ready:
        pass
    else:
        n = 0
    src_rows_all = []
    for sym in symbols:
        rows = src.execute("select symbol, ts_utc, ts_kst, open, high, low, close, volume from candles_1m "
                           "where symbol=? and ts_utc >= ? order by ts_utc", (sym, cutoff)).fetchall()
        if not rows:
            continue
        src_rows_all.extend(rows)
        d.executemany("insert or ignore into candles_1m values (?,?,?,?,?,?,?,?)", rows)
        n += len(rows)
        res["symbols"] = len(symbols)
        res["copied_rows"] = n
        res["copy_s"] = round(time.time() - t0, 1)
        # 수신기록·fetch_log
        d.executemany("insert or ignore into bar_receipts values (?,?,?)",
                      src.execute("select * from bar_receipts where bar_ts >= ?", (cutoff,)).fetchall())
        ncol = len(d.execute("pragma table_info(fetch_log)").fetchall())
        d.executemany("insert or replace into fetch_log values (%s)" % ",".join("?" * ncol),
                      src.execute("select * from fetch_log").fetchall())
        d.commit()
        d.close()
        res["new_mib"] = round(new.stat().st_size / 1048576, 2)

    h_src = day_hashes_from_rows(src_rows_all)
    json.dump({"cutoff": cutoff, "dest": str(new), "copied_rows": n, "new_mib": res["new_mib"],
               "copy_s": res["copy_s"], "keep_days_src": {str(dd): vv for dd, vv in h_src.items()},
               "n_symbols": len(symbols)}, open(OUT / "kr_trim3_copy.json", "w", encoding="utf-8"))
    if only_copy:
        print(json.dumps({"copy_done": True, "copied_rows": n, "new_mib": res["new_mib"],
                          "copy_s": res["copy_s"]}, ensure_ascii=False))
        json.dump(res, open(OUT / f"kr_trim3_copy_{stamp}.json", "w", encoding="utf-8"),
                  ensure_ascii=False, indent=1)
        return res
    # 검증 1) 원본(복사하며 계산한 지문) vs 새 파일 지문
    nd = sqlite3.connect(f"file:{new}?mode=ro", uri=True)
    h_new = day_hashes_from_rows(nd.execute(
        "select symbol, ts_utc, open, high, low, close, volume from candles_1m order by symbol, ts_utc"))
    res["keep_days"] = [{"day": k(x * 86400 - 32400, "%Y-%m-%d"),
                         "rows_src": h_src.get(x, {}).get("rows"), "rows_new": h_new.get(x, {}).get("rows"),
                         "sha_match": h_src.get(x, {}).get("sha") == h_new.get(x, {}).get("sha")}
                        for x in sorted(set(h_src) | set(h_new))]
    keep_ok = all(x["sha_match"] and x["rows_src"] == x["rows_new"] for x in res["keep_days"])
    # 검증 2) 버린 구간이 전량 백업에 그대로 있는지(백업: cutoff 이전 일자 지문)
    backup = sorted(ARCH.glob("kr_1m_full_*.db"))
    backup = backup[-1] if backup else None
    res["backup"] = str(backup)
    drop_ok = False
    if backup:
        bk = sqlite3.connect(f"file:{backup}?mode=ro", uri=True)
        bdays = [r[0] for r in bk.execute(
            "select distinct (ts_utc+32400)/86400 from candles_1m where ts_utc < ? order by 1", (cutoff,))]
        h_bk = day_hashes_from_rows(bk.execute(
            "select symbol, ts_utc, open, high, low, close, volume from candles_1m where ts_utc < ? "
            "order by symbol, ts_utc", (cutoff,)))
        h_drop = day_hashes_from_rows(r for r in src_rows_all if False)  # 자리표시(아래에서 원본 기준 재계산)
        # 원본에서 버린 구간 지문은 종목 단위로 cutoff 미만을 다시 읽어 계산(색인 사용)
        drop_rows_iter = []
        for sym in symbols:
            drop_rows_iter.extend(src.execute(
                "select symbol, ts_utc, open, high, low, close, volume from candles_1m "
                "where symbol=? and ts_utc < ?", (sym, cutoff)).fetchall())
        h_drop = day_hashes_from_rows(drop_rows_iter)
        res["drop_days"] = [{"day": k(x * 86400 - 32400, "%Y-%m-%d"),
                             "rows_src": h_drop.get(x, {}).get("rows"),
                             "rows_backup": h_bk.get(x, {}).get("rows"),
                             "sha_match": h_drop.get(x, {}).get("sha") == h_bk.get(x, {}).get("sha")}
                            for x in sorted(set(h_drop) | set(h_bk))]
        drop_ok = all(x["sha_match"] for x in res["drop_days"])
        bk.close()
    res["integrity_new"] = [r[0] for r in nd.execute("PRAGMA integrity_check")]
    nd.close()
    res["keep_sha_match"] = keep_ok
    res["drop_sha_match"] = drop_ok
    res["all_pass"] = bool(keep_ok and drop_ok and res["integrity_new"] == ["ok"]
                           and res["new_mib"] <= LIMIT_MIB)
    res["verify_s"] = round(time.time() - t0, 1)
    if apply_swap and res["all_pass"]:
        src_max = q1(src, "select max(ts_utc) from candles_1m")
        delta = 0
        live_max = q1(src, "select max(ts_utc) from candles_1m")
        if live_max and src_max and live_max > src_max:
            pass
        # 스냅샷 이후 새 봉 반영(이 스크립트는 한 호출 안에서 읽었으므로 마지막 재확인만 한다)
        d2 = sqlite3.connect(str(new))
        d2.execute("PRAGMA journal_mode=OFF")
        extra = []
        for sym in symbols:
            mx = q1(d2, "select max(ts_utc) from candles_1m where symbol=?", (sym,))
            rows = src.execute("select * from candles_1m where symbol=? and ts_utc > ?", (sym, mx or 0)).fetchall()
            extra.extend(rows)
        if extra:
            d2.executemany("insert or ignore into candles_1m values (?,?,?,?,?,?,?,?)", extra)
            delta = len(extra)
        d2.commit()
        d2.close()
        res["delta_rows"] = delta
        os.replace(str(new), str(LIVE))
        res["swapped"] = True
        res["live_after_mib"] = round(LIVE.stat().st_size / 1048576, 2)
        res["live_sha256_after"] = hashlib.sha256(open(LIVE, "rb").read()).hexdigest()
    src.close()
    res["total_s"] = round(time.time() - t0, 1)
    json.dump(res, open(OUT / f"kr_trim2_{stamp}.json", "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print(json.dumps({x: res.get(x) for x in ("copied_rows", "new_mib", "keep_sha_match", "drop_sha_match",
                                              "integrity_new", "all_pass", "swapped", "live_after_mib",
                                              "delta_rows", "copy_s", "verify_s", "total_s")},
                     ensure_ascii=False))
    return res


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--cutoff-date", default="2026-11-19")
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--copy-only", action="store_true")
    a = ap.parse_args()
    main(a.cutoff_date, a.apply, a.copy_only)
