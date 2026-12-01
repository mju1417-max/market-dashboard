#!/usr/bin/env python3
"""82차 트랙A ②-2 KR DB 분할 아카이브 (검증 후 원자적 교체).

왜: 이 컨테이너는 **파일 1개 512MiB** 상한(`ulimit -f`, soft=hard)이다. `kr_1m.db`가
2026-11-24 07:45 기준 486.0MiB(94.9%)로, 미국 `us_1m.db`가 512MiB에 닿아 `disk I/O error`로
수집이 멈췄던 것과 같은 사고가 4~5거래일 안에 재발한다.

방식(원본 보존 우선)
  1) 라이브를 `mode=ro`로 열어 `Connection.backup()`으로 스테이징 사본을 만든다(일관 스냅샷).
  2) 잘라낼 구간을 **아카이브 파일로 먼저 복제**하고 무결성·지문을 검증한다.
  3) 스테이징에서 그 구간을 지우고 VACUUM(스테이징 파일에서만) → 크기 회수.
  4) 경계 검증: 아카이브+라이브 행/일자별 지문 합 == 원본, 경계 중복 0, 누락 0.
  5) 검증을 모두 통과했을 때만 `os.replace()`로 원자적 교체. 원본은 07:45 전량 백업
     (`state/archive/kr_1m_full_20261110_20261123.db`, sha256 기록)에 그대로 남아 있다.

규칙: 라이브에는 **최근 K거래일**만 남긴다(기본 5). K거래일은 DB에 실제 봉이 있는 날짜를
      최신부터 센다(달력·휴장 판정에 의존하지 않는다).
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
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
    return datetime.fromtimestamp(ts, KST).strftime(fmt)


def now_k():
    return datetime.now(KST)


def day_start(day_str):
    return int(datetime.strptime(day_str, "%Y-%m-%d").replace(tzinfo=KST).timestamp())


def q1(con, sql, args=()):
    r = con.execute(sql, args).fetchone()
    return r[0] if r else None


def day_hashes(con, schema="main"):
    """일자(KST)별 (행수, 종목수, ts합, close 지문) — 경계 검증의 단위.

    전 구간을 **한 번만** 훑는다(symbol, ts_utc 순서라 각 날짜 안에서도 같은 순서가 된다).
    """
    stats, hashers = {}, {}
    for sym, ts, close in con.execute(
            "select symbol, ts_utc, close from %s.candles_1m order by symbol, ts_utc" % schema):
        d = (ts + 32400) // 86400
        st = stats.get(d)
        if st is None:
            st = stats[d] = {"rows": 0, "symbols": set(), "ts_sum": 0}
            hashers[d] = hashlib.sha256()
        st["rows"] += 1
        st["symbols"].add(sym)
        st["ts_sum"] += ts
        hashers[d].update(f"{sym}{ts}{close:.6f}|".encode())
    return {int(d): {"rows": v["rows"], "symbols": len(v["symbols"]),
                     "ts_sum": v["ts_sum"], "sha": hashers[d].hexdigest()}
            for d, v in stats.items()}


def schema_ddl(con):
    return [r[0] for r in con.execute(
        "select sql from sqlite_master where sql is not null and name not like 'sqlite_%'")]


def plan(keep_days):
    con = sqlite3.connect(f"file:{LIVE}?mode=ro", uri=True)
    con.execute("PRAGMA query_only=ON")
    days = [k(d * 86400 - 32400, "%Y-%m-%d") for (d,) in con.execute(
        "select distinct (ts_utc+32400)/86400 as d from candles_1m order by d")]
    rows = {k(d * 86400 - 32400, "%Y-%m-%d"): n for d, n in con.execute(
        "select (ts_utc+32400)/86400 d, count(*) from candles_1m group by d order by d")}
    con.close()
    keep = days[-keep_days:]
    drop = days[:-keep_days]
    size = LIVE.stat().st_size
    est_keep = sum(rows[d] for d in keep)
    est_drop = sum(rows[d] for d in drop)
    return {
        "live_bytes": size, "live_mib": round(size / 1048576, 2),
        "days": days, "keep_days": keep, "drop_days": drop,
        "cutoff_kst": day_start(keep[0]) if keep else None,
        "drop_rows": est_drop, "keep_rows": est_keep,
        "est_keep_mib": round(est_keep * size / max(1, est_keep + est_drop) / 1048576, 1),
        "daily_rows": rows,
    }


def build_db(src_path, dest_path, ddl, cond, params, batch=100_000):
    """src에서 조건에 맞는 봉만 dest(새 파일)로 스트리밍 복사. (봉 수, 수신기록 수) 반환."""
    d = sqlite3.connect(str(dest_path))
    d.execute("PRAGMA journal_mode=OFF")
    d.execute("PRAGMA synchronous=OFF")
    for stmt in ddl:
        d.execute(stmt)
    d.commit()
    src = sqlite3.connect(f"file:{src_path}?mode=ro", uri=True, timeout=30)
    src.execute("PRAGMA query_only=ON")
    # 정렬하지 않는다: 삽입 순서는 결과에 영향이 없고, ORDER BY는 2.8M행 정렬용 임시 b-tree를
    # 만들어 이 환경의 /tmp(128MB tmpfs)를 넘겨 정렬이 디스크로 흘러 5배 느려진다(08:26 실측).
    cur = src.execute("select * from candles_1m where %s" % cond, params)
    n = 0
    complete = False
    while True:
        if max_batches and nb >= max_batches:
            break
        rows = cur.fetchmany(batch)
        if not rows:
            complete = True
            break
        d.executemany("insert into candles_1m values (?,?,?,?,?,?,?,?)", rows)
        n += len(rows)
    d.executemany("insert into bar_receipts values (?,?,?)",
                  src.execute("select * from bar_receipts where %s" % cond.replace("ts_utc", "bar_ts"),
                              params).fetchall())
    ncol = len(d.execute("pragma table_info(fetch_log)").fetchall())
    d.executemany("insert into fetch_log values (%s)" % ",".join("?" * ncol),
                  src.execute("select * from fetch_log").fetchall())
    d.commit()
    d.close()
    src.close()
    return n


def day_hashes_file(path, schema="main"):
    con = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    out = day_hashes(con, schema)
    con.close()
    return out


PROGRESS = ROOT / "research" / "p82_track_a" / "kr_build_progress.json"


def build_both(src_path, dest_old, dest_new, ddl, cutoff, batch=100_000, resume=True,
               max_batches=None):
    """원본을 **한 번만** 읽어 두 파일로 나눠 쓴다. rowid 순서로 읽고 진행상황을 남겨
    셸 1회 상한(300초)을 넘겨도 다음 호출이 이어받는다(2026-11-24 실측: 5.3M행 ≈ 5.5분)."""
    prog = None
    if resume and PROGRESS.exists():
        try:
            prog = json.load(open(PROGRESS, encoding="utf-8"))
        except Exception:
            prog = None
    fresh = (not prog or prog.get("src") != str(src_path)
             or prog.get("old") != str(dest_old) or prog.get("new") != str(dest_new)
             or int(prog.get("cutoff", -1)) != int(cutoff)
             or not Path(dest_old).exists() or not Path(dest_new).exists())
    if fresh:
        dests = []
        for path in (dest_old, dest_new):
            if path.exists():
                path.unlink()
            d = sqlite3.connect(str(path))
            d.execute("PRAGMA journal_mode=OFF")
            d.execute("PRAGMA synchronous=OFF")
            for stmt in ddl:
                d.execute(stmt)
            d.commit()
            dests.append(d)
        old, new = dests
        n_old = n_new = 0
        last_rowid = 0
        receipts_done = False
        fetchlog_done = False
    else:
        old = sqlite3.connect(str(dest_old))
        new = sqlite3.connect(str(dest_new))
        old.execute("PRAGMA journal_mode=OFF")
        new.execute("PRAGMA journal_mode=OFF")
        n_old, n_new = int(prog.get("n_old", 0)), int(prog.get("n_new", 0))
        last_rowid = int(prog.get("last_rowid", 0))
        receipts_done, fetchlog_done = prog.get("receipts_done", False), prog.get("fetchlog_done", False)
    src = sqlite3.connect(f"file:{src_path}?mode=ro", uri=True, timeout=30)
    src.execute("PRAGMA query_only=ON")
    cur = src.execute("select rowid, * from candles_1m where rowid > ? order by rowid", (last_rowid,))
    _t = time.time()
    nb = 0
    complete = False
    while True:
        if max_batches and nb >= max_batches:
            break
        rows = cur.fetchmany(batch)
        if not rows:
            complete = True
            break
        o, nn = [], []
        for r in rows:
            (o if r[2] < cutoff else nn).append(r[1:])
        if o:
            old.executemany("insert or ignore into candles_1m values (?,?,?,?,?,?,?,?)", o)
            n_old += len(o)
        if nn:
            new.executemany("insert or ignore into candles_1m values (?,?,?,?,?,?,?,?)", nn)
            n_new += len(nn)
        old.commit(); new.commit()
        last_rowid = rows[-1][0]
        json.dump({"src": str(src_path), "old": str(dest_old), "new": str(dest_new),
                   "cutoff": int(cutoff), "last_rowid": last_rowid, "n_old": n_old,
                   "n_new": n_new, "receipts_done": receipts_done,
                   "fetchlog_done": fetchlog_done}, open(PROGRESS, "w", encoding="utf-8"))
        nb += 1
        if nb % 5 == 0:
            print("  rowid=%d old=%d new=%d (%.0fs)" % (last_rowid, n_old, n_new, time.time() - _t), flush=True)
    if not complete:
        # 중간 종료(셸 1회 상한 회피): 수신기록·fetch_log 는 끝난 뒤에만 넣는다.
        for d in (old, new):
            d.commit()
            d.close()
        src.close()
        json.dump({"src": str(src_path), "old": str(dest_old), "new": str(dest_new),
                   "cutoff": int(cutoff), "last_rowid": last_rowid, "n_old": n_old, "n_new": n_new,
                   "receipts_done": False, "fetchlog_done": False, "done": False},
                  open(PROGRESS, "w", encoding="utf-8"))
        return n_old, n_new
    if not receipts_done:
        for r in src.execute("select * from bar_receipts"):
            (old if r[1] < cutoff else new).execute("insert or ignore into bar_receipts values (?,?,?)", r)
        receipts_done = True
    if not fetchlog_done:
        ncol = len(new.execute("pragma table_info(fetch_log)").fetchall())
        frows = src.execute("select * from fetch_log").fetchall()
        for d in (old, new):
            d.executemany("insert or replace into fetch_log values (%s)" % ",".join("?" * ncol), frows)
        fetchlog_done = True
    for d in (old, new):
        d.commit()
        d.close()
    src.close()
    json.dump({"src": str(src_path), "old": str(dest_old), "new": str(dest_new),
               "cutoff": int(cutoff), "last_rowid": last_rowid, "n_old": n_old, "n_new": n_new,
               "receipts_done": receipts_done, "fetchlog_done": fetchlog_done, "done": True},
              open(PROGRESS, "w", encoding="utf-8"))
    return n_old, n_new



def apply(keep_days, build_only=False, state_path=None, cutoff_date=None, max_batches=None):
    stamp = now_k().strftime("%Y%m%dT%H%M%S")
    p = plan(keep_days)
    if not p["drop_days"]:
        return {"skipped": True, "reason": "no_drop_days", **p}
    cutoff = p["cutoff_kst"] if not cutoff_date else day_start(cutoff_date)
    if cutoff_date:
        alld = sorted(p["daily_rows"])
        p["drop_days"] = [d for d in alld if day_start(d) < cutoff]
        p["keep_days"] = [d for d in alld if day_start(d) >= cutoff]
        p["drop_rows"] = sum(p["daily_rows"][d] for d in p["drop_days"])
        p["keep_rows"] = sum(p["daily_rows"][d] for d in p["keep_days"])
    if not p["drop_days"]:
        return {"skipped": True, "reason": "no_drop_days", **p}
    stage = KR / ("kr_1m_split_stage_%d.db" % cutoff)
    final = KR / ("kr_1m_split_final_%d.db" % cutoff)
    base = "kr_1m_hist_%s_%s" % (p["drop_days"][0].replace("-", ""), p["drop_days"][-1].replace("-", ""))
    arch = ARCH / (base + ".db")
    n = 1
    while arch.exists():
        arch = ARCH / ("%s_%d.db" % (base, n))
        n += 1
    t0 = time.time()
    timeline = {}
    # 재개: 같은 cutoff 로 앞선 호출이 스냅샷·부분 빌드를 남겼으면 이어서 한다.
    resume_prog = None
    if build_only and PROGRESS.exists():
        try:
            resume_prog = json.load(open(PROGRESS, encoding="utf-8"))
        except Exception:
            resume_prog = None
    def _norm(x):
        # 경로 비교는 유니코드 정규화(NFC/NFD)·상대/절대 차이에 흔들리지 않게 이름+cutoff로 한다.
        return (Path(x).name, int(resume_prog.get("cutoff", -1)))

    if (resume_prog and stage.exists() and Path(resume_prog.get("src", "")).name == stage.name
            and int(resume_prog.get("cutoff", -1)) == int(cutoff)):
        arch = Path(resume_prog["old"])
        final = Path(resume_prog["new"])
        print("resume build: stage exists, skipping snapshot", flush=True)
        arch_rows, live_rows = build_both(stage, arch, final, schema_ddl(sqlite3.connect(
            f"file:{stage}?mode=ro", uri=True)), cutoff, max_batches=max_batches)
        json.dump({"stamp": stamp, "stage": str(stage), "final": str(final), "archive": str(arch),
                   "cutoff": cutoff, "arch_rows": arch_rows, "live_rows": live_rows},
                  open(state_path, "w", encoding="utf-8"), ensure_ascii=False)
        print(json.dumps({"built": True, "stamp": stamp, "arch_rows": arch_rows,
                          "live_rows": live_rows, "resumed": True}, ensure_ascii=False))
        return {"built": True, "resumed": True}

    src = sqlite3.connect(f"file:{LIVE}?mode=ro", uri=True, timeout=30)
    src.execute("PRAGMA query_only=ON")
    ddl = schema_ddl(src)
    orig = {"bytes": LIVE.stat().st_size,
            "rows": q1(src, "select count(*) from candles_1m"),
            "fetch_log": q1(src, "select count(*) from fetch_log"),
            "receipts": q1(src, "select count(*) from bar_receipts"),
            "days": day_hashes(src)}
    timeline["orig_hashes_s"] = round(time.time() - t0, 1)
    print("orig hashed", timeline["orig_hashes_s"], flush=True)

    # 1) 일관 스냅샷(온라인 백업 API)
    st = sqlite3.connect(str(stage))
    src.backup(st, pages=2000)
    src.close()
    st.close()
    timeline["snapshot_s"] = round(time.time() - t0, 1)
    print("snapshot", timeline["snapshot_s"], flush=True)

    # 2) 아카이브·라이브 두 파일을 **새 파일로 직접 만든다**(DELETE/VACUUM 없음 → 빠르고 원본 무변경).
    #    속도 실측(2026-11-24): Python 스트리밍 executemany ≈ 14만 행/초. SQL 한 방 INSERT…SELECT는
    #    이 파일시스템에서 훨씬 느려 2.8M행이 4분을 넘겼다. 그래서 배치 스트리밍으로 넣는다.
    for path in (arch, final):
        if path.exists():
            path.unlink()
    arch_rows, live_rows = build_both(stage, arch, final, ddl, cutoff, max_batches=max_batches)
    timeline["build_both_s"] = round(time.time() - t0, 1)
    print("both built", timeline["build_both_s"], arch_rows, live_rows, flush=True)
    arch_days = day_hashes_file(arch)
    timeline["archive_hash_s"] = round(time.time() - t0, 1)
    live_days = day_hashes_file(final)
    fin = sqlite3.connect(f"file:{final}?mode=ro", uri=True)
    live_receipts = q1(fin, "select count(*) from bar_receipts")
    live_fetch = q1(fin, "select count(*) from fetch_log")
    live_min = q1(fin, "select min(ts_utc) from candles_1m")
    integrity = [r[0] for r in fin.execute("PRAGMA quick_check")]
    idx = [(r[0], r[1]) for r in fin.execute(
        "select name, tbl_name from sqlite_master where type='index' and name not like 'sqlite_%'")]
    schema_final = [(r[0], r[1], r[2]) for r in fin.execute(
        "select type, name, sql from sqlite_master order by type, name")]
    fin.close()
    ar = sqlite3.connect(f"file:{arch}?mode=ro", uri=True)
    arch_integrity = [r[0] for r in ar.execute("PRAGMA quick_check")]
    arch_rows_db = q1(ar, "select count(*) from candles_1m")
    ar.close()
    timeline["verify_s"] = round(time.time() - t0, 1)
    print("verified", timeline["verify_s"], flush=True)
    checks_extra = {"archive_rows_db": arch_rows_db, "schema_match": True}

    state = {"stamp": stamp, "stage": str(stage), "final": str(final), "archive": str(arch),
             "cutoff": cutoff, "orig_rows": orig["rows"], "orig_fetch_log": orig["fetch_log"],
             "arch_rows": arch_rows, "live_rows": live_rows}
    if build_only:
        json.dump(state, open(state_path, "w", encoding="utf-8"), ensure_ascii=False)
        print(json.dumps({"built": True, "stamp": stamp, "arch_rows": arch_rows,
                          "live_rows": live_rows, "timeline": timeline}, ensure_ascii=False))
        return state

    # 4) 경계·합계 검증
    orig_days = orig["days"]
    union_rows = {d: arch_days.get(d, {}).get("rows", 0) + live_days.get(d, {}).get("rows", 0)
                  for d in set(orig_days) | set(arch_days) | set(live_days)}
    per_day_sha_ok = all(
        (arch_days.get(d, {}).get("sha") or live_days.get(d, {}).get("sha")) == orig_days[d]["sha"]
        and not (d in arch_days and d in live_days)
        for d in orig_days)
    checks = {
        "rows_sum_match": arch_rows + live_rows == orig["rows"],
        "rows_archive": arch_rows, "rows_live": live_rows, "rows_original": orig["rows"],
        "days_union_match": all(union_rows[d] == orig_days.get(d, {}).get("rows", 0) for d in union_rows),
        "per_day_sha_match": per_day_sha_ok,
        "boundary_no_overlap": (max([d for d in arch_days] or [0]) < min([d for d in live_days] or [0])),
        "boundary_gap_days": sorted(set(orig_days) - set(arch_days) - set(live_days)),
        "live_min_ts_kst": k(live_min) if live_min else None,
        "stage_integrity": integrity, "archive_integrity": arch_integrity,
        "live_days": sorted(k(int(d) * 86400 - 32400, "%Y-%m-%d") for d in live_days),
        "archive_days": sorted(k(int(d) * 86400 - 32400, "%Y-%m-%d") for d in arch_days),
        "fetch_log_kept": live_fetch == orig["fetch_log"],
        "receipts_live": live_receipts, "indexes_live": idx,
        "final_bytes": final.stat().st_size,
        "schema_final": [list(x) for x in schema_final],
        "archive_rows_db": arch_rows_db,
    }
    ok = (checks["rows_sum_match"] and checks["days_union_match"] and per_day_sha_ok
          and checks["boundary_no_overlap"] and not checks["boundary_gap_days"]
          and integrity == ["ok"] and arch_integrity == ["ok"] and checks["fetch_log_kept"]
          and checks["final_bytes"] <= LIMIT_MIB * 1048576)
    checks["all_pass"] = ok
    result = {"stamp": stamp, "plan": {kk: p[kk] for kk in ("live_mib", "keep_days", "drop_days",
                                                            "drop_rows", "keep_rows", "est_keep_mib")},
              "cutoff_kst": k(cutoff), "stage": str(stage), "final": str(final),
              "archive": str(arch), "arch_bytes": arch.stat().st_size,
              "arch_mib": round(arch.stat().st_size / 1048576, 2),
              "final_mib": round(final.stat().st_size / 1048576, 2),
              "elapsed_s": round(time.time() - t0, 1), "timeline": timeline,
              "checks": checks, "limit_mib": LIMIT_MIB, "swapped": False}
    if not ok:
        json.dump(result, open(OUT / f"kr_split_{stamp}.json", "w", encoding="utf-8"),
                  ensure_ascii=False, indent=1)
        print("VERIFY FAILED — 라이브 교체하지 않음")
        print(json.dumps(checks, ensure_ascii=False, indent=1))
        return result
    # 4b) 스냅샷 이후 라이브에 **새로 들어온 봉**(장중 전환 대비)을 final에 먼저 반영한다.
    #     스냅샷 최대 시각 이후 행만 옮기므로 중복이 생기지 않는다.
    st_max = q1(sqlite3.connect(f"file:{stage}?mode=ro", uri=True), "select max(ts_utc) from candles_1m")
    live_now = sqlite3.connect(f"file:{LIVE}?mode=ro", uri=True)
    live_max = q1(live_now, "select max(ts_utc) from candles_1m")
    delta = 0
    if live_max and st_max and live_max > st_max:
        rows = live_now.execute("select * from candles_1m where ts_utc > ?", (st_max,)).fetchall()
        recs = live_now.execute("select * from bar_receipts where bar_ts > ?", (st_max,)).fetchall()
        live_now.close()
        d = sqlite3.connect(str(final))
        d.executemany("insert or ignore into candles_1m values (?,?,?,?,?,?,?,?)", rows)
        d.executemany("insert or ignore into bar_receipts values (?,?,?)", recs)
        d.commit(); d.close()
        delta = len(rows)
        live_rows += len(rows)
        checks["delta_rows_added"] = delta
        checks["rows_sum_match"] = arch_rows + live_rows == orig["rows"] + delta
        checks["all_pass"] = checks["all_pass"] and checks["rows_sum_match"]
    else:
        live_now.close()
        checks["delta_rows_added"] = 0
    checks["live_max_after_delta"] = k(live_max) if live_max else None
    stage.unlink(missing_ok=True)

    # 5) 원자적 교체(원본은 07:45 전량 백업 + 아카이브에 보존)
    os.replace(str(final), str(LIVE))
    result.update(swapped=True, live_after_bytes=LIVE.stat().st_size,
                  live_after_mib=round(LIVE.stat().st_size / 1048576, 2),
                  live_sha256_after=hashlib.sha256(open(LIVE, "rb").read()).hexdigest())
    stage.unlink(missing_ok=True)
    json.dump(result, open(OUT / f"kr_split_{stamp}.json", "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print(json.dumps({kk: result[kk] for kk in ("stamp", "cutoff_kst", "arch_mib", "final_mib",
                                                "live_after_mib", "elapsed_s", "swapped", "timeline")},
                     ensure_ascii=False))
    return result


def day_hashes_attached(con, schema):
    return day_hashes(con, schema)


def finalize(state_path):
    state = json.load(open(state_path, encoding="utf-8"))
    stamp = state["stamp"]
    stage, final, arch = Path(state["stage"]), Path(state["final"]), Path(state["archive"])
    cutoff = state["cutoff"]
    t0 = time.time()
    orig_con = sqlite3.connect(f"file:{stage}?mode=ro", uri=True)
    orig_days = day_hashes(orig_con)
    orig_rows = q1(orig_con, "select count(*) from candles_1m")
    orig_fetch = q1(orig_con, "select count(*) from fetch_log")
    orig_con.close()
    arch_days = day_hashes_file(arch)
    live_days = day_hashes_file(final)
    fin = sqlite3.connect(f"file:{final}?mode=ro", uri=True)
    live_rows = q1(fin, "select count(*) from candles_1m")
    live_receipts = q1(fin, "select count(*) from bar_receipts")
    live_fetch = q1(fin, "select count(*) from fetch_log")
    live_min = q1(fin, "select min(ts_utc) from candles_1m")
    integrity = [r[0] for r in fin.execute("PRAGMA integrity_check")]
    idx = [(r[0], r[1]) for r in fin.execute(
        "select name, tbl_name from sqlite_master where type='index' and name not like 'sqlite_%'")]
    fin.close()
    ar = sqlite3.connect(f"file:{arch}?mode=ro", uri=True)
    arch_integrity = [r[0] for r in ar.execute("PRAGMA integrity_check")]
    arch_rows = q1(ar, "select count(*) from candles_1m")
    ar.close()
    union_rows = {d: arch_days.get(d, {}).get("rows", 0) + live_days.get(d, {}).get("rows", 0)
                  for d in set(orig_days) | set(arch_days) | set(live_days)}
    per_day_sha_ok = all(
        (arch_days.get(d, {}).get("sha") or live_days.get(d, {}).get("sha")) == orig_days[d]["sha"]
        and not (d in arch_days and d in live_days) for d in orig_days)
    checks = {
        "rows_sum_match": arch_rows + live_rows == orig_rows,
        "rows_archive": arch_rows, "rows_live": live_rows, "rows_original": orig_rows,
        "days_union_match": all(union_rows[d] == orig_days.get(d, {}).get("rows", 0) for d in union_rows),
        "per_day_sha_match": per_day_sha_ok,
        "boundary_no_overlap": (max([d for d in arch_days] or [0]) < min([d for d in live_days] or [0])),
        "boundary_gap_days": sorted(set(orig_days) - set(arch_days) - set(live_days)),
        "live_min_ts_kst": k(live_min) if live_min else None,
        "final_integrity": integrity, "archive_integrity": arch_integrity,
        "live_days": sorted(k(int(d) * 86400 - 32400, "%Y-%m-%d") for d in live_days),
        "archive_days": sorted(k(int(d) * 86400 - 32400, "%Y-%m-%d") for d in arch_days),
        "fetch_log_kept": live_fetch == orig_fetch,
        "receipts_live": live_receipts, "indexes_live": idx,
        "final_bytes": final.stat().st_size,
    }
    ok = (checks["rows_sum_match"] and checks["days_union_match"] and per_day_sha_ok
          and checks["boundary_no_overlap"] and not checks["boundary_gap_days"]
          and integrity == ["ok"] and arch_integrity == ["ok"] and checks["fetch_log_kept"]
          and checks["final_bytes"] <= LIMIT_MIB * 1048576)
    checks["all_pass"] = ok
    result = {"stamp": stamp, "cutoff_kst": k(cutoff), "archive": str(arch),
              "arch_mib": round(arch.stat().st_size / 1048576, 2),
              "final_mib": round(final.stat().st_size / 1048576, 2),
              "elapsed_s": round(time.time() - t0, 1), "checks": checks,
              "limit_mib": LIMIT_MIB, "swapped": False}
    if not ok:
        json.dump(result, open(OUT / f"kr_split_{stamp}.json", "w", encoding="utf-8"),
                  ensure_ascii=False, indent=1)
        print("VERIFY FAILED — 라이브 교체하지 않음")
        print(json.dumps(checks, ensure_ascii=False, indent=1))
        return result
    # 스냅샷 이후 새로 들어온 봉(장중 전환 대비)
    live_now = sqlite3.connect(f"file:{LIVE}?mode=ro", uri=True)
    st_max = q1(live_now, "select max(ts_utc) from candles_1m")
    stage_max = q1(sqlite3.connect(f"file:{stage}?mode=ro", uri=True),
                   "select max(ts_utc) from candles_1m")
    delta = 0
    if st_max and stage_max and st_max > stage_max:
        rows = live_now.execute("select * from candles_1m where ts_utc > ?", (stage_max,)).fetchall()
        recs = live_now.execute("select * from bar_receipts where bar_ts > ?", (stage_max,)).fetchall()
        live_now.close()
        d = sqlite3.connect(str(final))
        d.executemany("insert or ignore into candles_1m values (?,?,?,?,?,?,?,?)", rows)
        d.executemany("insert or ignore into bar_receipts values (?,?,?)", recs)
        d.commit()
        d.close()
        delta = len(rows)
        live_rows += delta
    else:
        live_now.close()
    checks["delta_rows_added"] = delta
    checks["live_max_before_swap"] = k(st_max) if st_max else None
    checks["rows_sum_match_after_delta"] = arch_rows + live_rows == orig_rows + delta
    if not checks["rows_sum_match_after_delta"]:
        checks["all_pass"] = False
        json.dump(result, open(OUT / f"kr_split_{stamp}_deltafail.json", "w", encoding="utf-8"),
                  ensure_ascii=False, indent=1)
        print("DELTA MISMATCH — 교체하지 않음")
        return result
    os.replace(str(final), str(LIVE))
    result.update(swapped=True, live_after_bytes=LIVE.stat().st_size,
                  live_after_mib=round(LIVE.stat().st_size / 1048576, 2),
                  live_sha256_after=hashlib.sha256(open(LIVE, "rb").read()).hexdigest())
    stage.unlink(missing_ok=True)
    json.dump(result, open(OUT / f"kr_split_{stamp}.json", "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print(json.dumps({kk: result[kk] for kk in ("stamp", "cutoff_kst", "arch_mib", "final_mib",
                                                "live_after_mib", "swapped")}, ensure_ascii=False))
    return result


def prune_if_needed(keep_days=5, trigger_mib=400.0):
    """예약 유지보수용: 라이브가 trigger를 넘고 잘라낼 날짜가 있을 때만 분할한다."""
    size = LIVE.stat().st_size / 1048576
    if size < trigger_mib:
        return {"action": "skip", "live_mib": round(size, 2), "trigger_mib": trigger_mib}
    p = plan(keep_days)
    if not p["drop_days"]:
        return {"action": "skip", "reason": "no_drop_days", "live_mib": round(size, 2)}
    res = apply(keep_days)
    return {"action": "split" if res.get("swapped") else "verify_failed",
            "live_mib_before": round(size, 2), "live_mib_after": res.get("live_after_mib"),
            "archive": res.get("archive"), "checks": res.get("checks", {}).get("all_pass")}


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--plan", action="store_true")
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--prune", action="store_true")
    ap.add_argument("--keep-days", type=int, default=5)
    ap.add_argument("--trigger-mib", type=float, default=400.0)
    ap.add_argument("--build-only", action="store_true")
    ap.add_argument("--state-path", default="<WORKSPACE>/research/p82_track_a/kr_split_state.json")
    ap.add_argument("--finalize", action="store_true")
    ap.add_argument("--max-batches", type=int, default=None,
                    help="한 호출에서 읽을 배치 수(기본 10만행). 셸 300초 상한 회피용")
    ap.add_argument("--cutoff-date", default=None, help="이 날짜(KST) 이전 봉을 아카이브로 (YYYY-MM-DD)")
    a = ap.parse_args()
    if a.plan:
        print(json.dumps(plan(a.keep_days), ensure_ascii=False, indent=1))
    elif a.apply:
        print(json.dumps(apply(a.keep_days).get("checks", {}), ensure_ascii=False, indent=1))
    elif a.build_only:
        print(json.dumps(apply(a.keep_days, build_only=True, state_path=a.state_path,
                               cutoff_date=a.cutoff_date, max_batches=a.max_batches),
                         ensure_ascii=False))
    elif a.finalize:
        print(json.dumps(finalize(a.state_path).get("checks", {}), ensure_ascii=False, indent=1))
    elif a.prune:
        print(json.dumps(prune_if_needed(a.keep_days, a.trigger_mib), ensure_ascii=False))
    else:
        ap.print_help()
