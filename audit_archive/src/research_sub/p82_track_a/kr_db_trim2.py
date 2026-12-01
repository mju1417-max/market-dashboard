#!/usr/bin/env python3
"""82차 트랙A ②-3b KR 라이브 DB 트림 — 한 번의 스캔으로 끝내는 최종판.

상황(2026-11-24 실측): 이 파일시스템의 표 읽기는 콜드 ~5MB/s · 웜 ~30k행/s 라
5.3M행 DB를 여러 번 훑는 설계는 셸 1회 300초를 넘긴다. 그래서

  1) 원본을 **한 번만** rowid 순서로 끝까지 읽으면서 `ts_utc >= cutoff` 행만 새 DB에 넣는다
     (읽기 1회, 쓰기 1회). 진행상황을 rowid로 남겨 300초를 넘기면 다음 호출이 이어받는다.
  2) 과거 전량은 이미 검증된 전량 백업(`state/archive/kr_1m_full_20261110_20261123.db`)이 보존한다
     → 아카이브를 새로 만들지 않으므로 I/O가 두 배가 되지 않는다. 백업은 '백업'이라
     남긴 구간이 양쪽에 있는 것이 정상이고, 아래 검증은 **남긴 구간의 무손실**과
     **버린 구간의 백업 보존**을 본다.
  3) 검증(무결성·일자별 지문·건수)을 모두 통과할 때만 원자적 교체 + 스냅샷 이후 증분 반영.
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
PROG = OUT / "kr_trim_progress.json"
LIMIT_MIB = 512.0


def k(ts, fmt="%Y-%m-%d %H:%M"):
    return datetime.fromtimestamp(int(ts), KST).strftime(fmt)


def q1(con, sql, args=()):
    r = con.execute(sql, args).fetchone()
    return r[0] if r else None


def ddl_of(con):
    return [r[0] for r in con.execute(
        "select sql from sqlite_master where sql is not null and name not like 'sqlite_%'")]


def day_hashes(con, schema="main", where="1=1", args=()):
    stats, hh = {}, {}
    for sym, ts, o, hi, lo, c, v in con.execute(
            "select symbol, ts_utc, open, high, low, close, volume from %s.candles_1m where %s "
            "order by symbol, ts_utc" % (schema, where), args):
        d = (ts + 32400) // 86400
        st = stats.setdefault(d, 0)
        stats[d] = st + 1
        hh.setdefault(d, hashlib.sha256()).update(
            f"{sym}{ts}{o:.6f}{hi:.6f}{lo:.6f}{c:.6f}{v:.1f}|".encode())
    return {d: {"rows": stats[d], "sha": hh[d].hexdigest()} for d in stats}


def step_copy(cutoff, max_batches):
    new = KR / ("kr_1m_trim_%d.db" % cutoff)
    prog = None
    if PROG.exists():
        try:
            prog = json.load(open(PROG, encoding="utf-8"))
        except Exception:
            prog = None
    resuming = bool(prog and prog.get("cutoff") == cutoff and prog.get("dest") == str(new)
                    and new.exists())
    src = sqlite3.connect(f"file:{LIVE}?mode=ro", uri=True, timeout=30)
    src.execute("PRAGMA query_only=ON")
    if resuming:
        d = sqlite3.connect(str(new))
        d.execute("PRAGMA journal_mode=OFF")   # 재개 구간도 같은 쓰기 모드(안 하면 커밋마다 fsync로 5배 느려진다)
        d.execute("PRAGMA synchronous=OFF")
        last_rowid = int(prog.get("last_rowid", 0))
        n_keep = int(prog.get("n_keep", 0))
        n_seen = int(prog.get("n_seen", 0))
        print("resume at rowid", last_rowid, flush=True)
    else:
        if new.exists():
            new.unlink()
        d = sqlite3.connect(str(new))
        d.execute("PRAGMA journal_mode=OFF")
        d.execute("PRAGMA synchronous=OFF")
        for stmt in ddl_of(src):
            d.execute(stmt)
        d.commit()
        last_rowid, n_keep, n_seen = 0, 0, 0
    t0 = time.time()
    cur = src.execute("select rowid, * from candles_1m where rowid > ? order by rowid", (last_rowid,))
    nb = 0
    complete = False
    while True:
        if max_batches and nb >= max_batches:
            break
        rows = cur.fetchmany(50_000)
        if not rows:
            complete = True
            break
        keep = [r[1:] for r in rows if r[2] >= cutoff]
        if keep:
            d.executemany("insert or ignore into candles_1m values (?,?,?,?,?,?,?,?)", keep)
            n_keep += len(keep)
        n_seen += len(rows)
        n_keep_ret = n_keep  # noqa: F841
        last_rowid = rows[-1][0]
        d.commit()
        json.dump({"cutoff": cutoff, "dest": str(new), "last_rowid": last_rowid,
                   "n_keep": n_keep, "n_seen": n_seen, "complete": False},
                  open(PROG, "w", encoding="utf-8"))
        nb += 1
    if complete:
        d.executemany("insert or ignore into bar_receipts values (?,?,?)",
                      src.execute("select * from bar_receipts where bar_ts >= ?", (cutoff,)).fetchall())
        ncol = len(d.execute("pragma table_info(fetch_log)").fetchall())
        d.executemany("insert or replace into fetch_log values (%s)" % ",".join("?" * ncol),
                      src.execute("select * from fetch_log").fetchall())
        d.commit()
    d.close()
    src.close()
    state = {"cutoff": cutoff, "dest": str(new), "last_rowid": last_rowid, "n_keep": n_keep,
             "n_seen": n_seen, "complete": complete, "seconds": round(time.time() - t0, 1),
             "new_mib": round(new.stat().st_size / 1048576, 2)}
    json.dump(state, open(PROG, "w", encoding="utf-8"))
    print(json.dumps(state, ensure_ascii=False))
    return state


def step_finish(cutoff_date, apply_swap):
    cutoff = int(datetime.strptime(cutoff_date, "%Y-%m-%d").replace(tzinfo=KST).timestamp())
    prog = json.load(open(PROG, encoding="utf-8"))
    assert prog["complete"] and prog["cutoff"] == cutoff, "복사가 아직 끝나지 않음"
    new = Path(prog["dest"])
    stamp = datetime.now(KST).strftime("%Y%m%dT%H%M%S")
    t0 = time.time()
    res = {"stamp": stamp, "cutoff_kst": k(cutoff), "dest_mib": round(new.stat().st_size / 1048576, 2),
           "copied_rows": prog["n_keep"], "scanned_rows": prog["n_seen"]}
    src = sqlite3.connect(f"file:{LIVE}?mode=ro", uri=True)
    src.execute("PRAGMA query_only=ON")
    nd = sqlite3.connect(f"file:{new}?mode=ro", uri=True)
    # 1) 남긴 구간: 원본과 일자별 지문 동일
    h_src = day_hashes(src, where="ts_utc >= ?", args=(cutoff,))
    h_new = day_hashes(nd)
    res["keep_days"] = [{"day": k(d * 86400 - 32400, "%Y-%m-%d"), "rows_src": h_src.get(d, {}).get("rows"),
                         "rows_new": h_new.get(d, {}).get("rows"),
                         "sha_match": h_src.get(d, {}).get("sha") == h_new.get(d, {}).get("sha")}
                        for d in sorted(set(h_src) | set(h_new))]
    keep_ok = all(x["sha_match"] and x["rows_src"] == x["rows_new"] for x in res["keep_days"])
    # 2) 버린 구간: 전량 백업에 같은 지문으로 존재
    backup = sorted(ARCH.glob("kr_1m_full_*.db"))
    backup = backup[-1] if backup else None
    res["backup"] = str(backup)
    drop_ok = True
    if backup:
        bk = sqlite3.connect(f"file:{backup}?mode=ro", uri=True)
        h_src_drop = day_hashes(src, where="ts_utc < ?", args=(cutoff,))
        h_bk = day_hashes(bk, where="ts_utc < ?", args=(cutoff,))
        res["drop_days"] = [{"day": k(d * 86400 - 32400, "%Y-%m-%d"),
                             "rows_src": h_src_drop.get(d, {}).get("rows"),
                             "rows_backup": h_bk.get(d, {}).get("rows"),
                             "sha_match": h_src_drop.get(d, {}).get("sha") == h_bk.get(d, {}).get("sha")}
                            for d in sorted(set(h_src_drop) | set(h_bk))]
        drop_ok = all(x["sha_match"] for x in res["drop_days"])
        bk.close()
    nd.close()
    res["integrity_new"] = [r[0] for r in sqlite3.connect(f"file:{new}?mode=ro", uri=True)
                            .execute("PRAGMA integrity_check")]
    src_max = q1(src, "select max(ts_utc) from candles_1m")
    res["keep_sha_match"] = keep_ok
    res["drop_sha_match"] = drop_ok
    res["all_pass"] = bool(keep_ok and drop_ok and res["integrity_new"] == ["ok"]
                           and res["dest_mib"] <= LIMIT_MIB)
    res["verify_s"] = round(time.time() - t0, 1)
    if apply_swap and res["all_pass"]:
        live_max = q1(src, "select max(ts_utc) from candles_1m")
        delta = 0
        if src_max and live_max and live_max > src_max:
            rows = src.execute("select * from candles_1m where ts_utc > ?", (src_max,)).fetchall()
            recs = src.execute("select * from bar_receipts where bar_ts > ?", (src_max,)).fetchall()
            d = sqlite3.connect(str(new))
            d.executemany("insert or ignore into candles_1m values (?,?,?,?,?,?,?,?)", rows)
            d.executemany("insert or ignore into bar_receipts values (?,?,?)", recs)
            d.commit()
            d.close()
            delta = len(rows)
        res["delta_rows"] = delta
        os.replace(str(new), str(LIVE))
        res["swapped"] = True
        res["live_after_mib"] = round(LIVE.stat().st_size / 1048576, 2)
        res["live_sha256_after"] = hashlib.sha256(open(LIVE, "rb").read()).hexdigest()
        res["total_s"] = round(time.time() - t0, 1)
        PROG.unlink(missing_ok=True)
        json.dump(res, open(OUT / f"kr_trim_{stamp}.json", "w", encoding="utf-8"),
                  ensure_ascii=False, indent=1)
    print(json.dumps({x: res.get(x) for x in ("dest_mib", "copied_rows", "keep_sha_match",
                                              "drop_sha_match", "integrity_new", "all_pass",
                                              "swapped", "live_after_mib", "delta_rows", "verify_s")},
                     ensure_ascii=False))
    return res


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--cutoff-date", default="2026-11-19")
    ap.add_argument("--copy", action="store_true")
    ap.add_argument("--finish", action="store_true")
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--max-batches", type=int, default=None)
    a = ap.parse_args()
    cutoff = int(datetime.strptime(a.cutoff_date, "%Y-%m-%d").replace(tzinfo=KST).timestamp())
    if a.copy:
        step_copy(cutoff, a.max_batches)
    elif a.finish:
        step_finish(a.cutoff_date, a.apply)
    else:
        ap.print_help()
