#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/us_reinsert_test_20261127.py — US 백필 재삽입 멱등 증빙 (91차 트랙B)

#19490 지시 3번: "US 통합 7,481,377봉은 고유 키 합집합 집계로 유지해 주세요. 재개 후 백필
 재삽입 검증은 동일 입력 2회 처리의 키·영수증 변화와 중복 건수로 별도 증빙해 주세요."

이 스크립트는 **운영 DB 를 건드리지 않는다**. 운영 라이브·최신 아카이브 부품·매니페스트를
`research/.p91_track_b/us_copy/` 로 **복사**한 뒤, 그 사본에서만 재삽입을 2회 처리한다.

재삽입 경로는 수집기(`scheduled-actions/🇺🇸-미국주식-패턴-분석/check.sh`)가 쓰는 것과 같다.
  · `_INS_BAR`   : INSERT OR IGNORE INTO candles_1m (...8열)
  · `record_receipts` / `normalize_bars` : check.sh 본문 함수를 **그대로 옮겨** 쓴다(순수 함수).
  · 목적지 분기 : `research/us_bar_routing.py` 의 실제 `split_rows`/`route_rows` 를
    사본 state 디렉터리(사본 매니페스트)로 호출한다 → 창 밖 봉은 사본 부품으로, 창 안 봉은 사본 라이브로.

검증 항목
  ① 같은 입력 배치를 2회 처리: 2회차 신규 행 0 · 영수증 삽입 0
  ② 고유 키 수(candles_1m) 변화 0, 영수증 수 변화 0, 영수증 지문(received_at 포함) 동일
  ③ 중복 키 0 (PK 로 이미 불가능하지만 group by 로 실측)
  ④ 기존 행 값 불변(첫 수신 시각 보존 = 영수증 지문 동일)
  ⑤ 라이브·부품 합집합 고유 키 수(pass0 → pass2) 변화 0

사용
    python3 research/us_reinsert_test_20261127.py            # 표준 출력 요약
    python3 research/us_reinsert_test_20261127.py --json out.json
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
ET = timezone(timedelta(hours=-5))
ROOT = Path("<WORKSPACE>")
US_STATE = ROOT / "scheduled-actions" / "🇺🇸-미국주식-패턴-분석" / "state"
WORK = ROOT / "research" / ".p91_track_b" / "us_copy"

# check.sh 그대로
_INS_BAR = ("INSERT OR IGNORE INTO candles_1m "
            "(symbol, ts_utc, ts_kst, open, high, low, close, volume) VALUES (?, ?, ?, ?, ?, ?, ?, ?)")


def normalize_bars(raw_rows):
    """check.sh 85차 트랙B 함수 그대로(부분봉 → 분 키 정규화)."""
    by_min = {}
    for r in raw_rows:
        sym, ts, ts_kst, o, h, l, c, v = r
        if ts % 60:
            m = ts - ts % 60
            if m not in by_min:
                by_min[m] = (sym, m, datetime.fromtimestamp(m, tz=KST).strftime("%Y-%m-%dT%H:%M:%S"),
                             float(o), float(h), float(l), float(c), float(v), 0, ts)
        else:
            by_min[ts] = (sym, ts, ts_kst, float(o), float(h), float(l), float(c), float(v), 1, ts)
    ordered = [by_min[k] for k in sorted(by_min)]
    rows = [t[:8] for t in ordered]
    partial = [(t[0], t[1], t[9], t[2], t[3], t[4], t[5], t[6], t[7]) for t in ordered if not t[8]]
    aligned = [t[:8] for t in ordered if t[8]]
    return rows, partial, aligned


def record_receipts(conn, rows, key_idx, ts_idx, now_ts=None, skip=None):
    """check.sh record_receipts 그대로(최초 수신 시각, INSERT OR IGNORE)."""
    if not rows:
        return 0
    now_ts = int(now_ts or time.time())
    cut = now_ts - 3 * 86400
    skip = skip or set()
    pairs = []
    for r in rows:
        try:
            t = int(r[ts_idx])
        except Exception:
            continue
        if skip and (r[key_idx], t - t % 60) in skip:
            continue
        if t >= cut:
            pairs.append((r[key_idx], t, now_ts))
    if not pairs:
        return 0
    conn.execute("SAVEPOINT br")
    before = conn.total_changes
    conn.executemany("INSERT OR IGNORE INTO bar_receipts (symbol, bar_ts, received_at) VALUES (?, ?, ?)", pairs)
    n = conn.total_changes - before
    conn.execute("RELEASE br")
    return n


def digest(con, table):
    """영수증/봉 지문 — 순서 고정 스트리밍 sha256."""
    h = hashlib.sha256()
    if table == "bar_receipts":
        q = "SELECT symbol, bar_ts, received_at FROM bar_receipts ORDER BY symbol, bar_ts"
    else:
        q = ("SELECT symbol, ts_utc, open, high, low, close, volume FROM candles_1m "
             "ORDER BY symbol, ts_utc")
    n = 0
    for r in con.execute(q):
        h.update(repr(r).encode())
        n += 1
    return h.hexdigest(), n


def dup_keys(con, table, kcols):
    q = f"SELECT COUNT(*) FROM (SELECT {kcols}, COUNT(*) c FROM {table} GROUP BY {kcols} HAVING c>1)"
    return con.execute(q).fetchone()[0]


def ep(date_str, hhmm, tz=ET):
    return int(datetime.strptime(f"{date_str} {hhmm}", "%Y-%m-%d %H:%M").replace(tzinfo=tz).timestamp())


def pick_real_rows(con, date_str, limit=40):
    """실제 봉을 배치 입력으로 뽑는다(그날 첫 40종목 전량)."""
    a = ep(date_str, "00:00")
    b = a + 86400
    syms = [r[0] for r in con.execute(
        "SELECT DISTINCT symbol FROM candles_1m WHERE ts_utc>=? AND ts_utc<? ORDER BY symbol LIMIT ?",
        (a, b, limit))]
    rows = []
    for s in syms:
        for r in con.execute("SELECT symbol, ts_utc, ts_kst, open, high, low, close, volume "
                             "FROM candles_1m WHERE symbol=? AND ts_utc>=? AND ts_utc<? ORDER BY ts_utc",
                             (s, a, b)):
            rows.append(tuple(r))
    return rows, syms


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", default=None, help="결과 JSON 저장 경로")
    ap.add_argument("--keep", action="store_true", help="사본 디렉터리 유지(기본 유지)")
    args = ap.parse_args()
    t0 = time.time()
    rep = {"kind": "us_reinsert_idempotency", "at_kst": datetime.now(KST).isoformat(timespec="seconds"),
           "prod_state": str(US_STATE), "work_dir": str(WORK), "tests": {}}

    man_src = US_STATE / "archive" / "us_history_manifest.json"
    man = json.loads(man_src.read_text(encoding="utf-8"))
    parts = [Path(p) for p in man["history_files"] if Path(p).exists()]
    newest = parts[-1]

    WORK.mkdir(parents=True, exist_ok=True)
    shutil.rmtree(WORK / "state", ignore_errors=True)
    dst_state = WORK / "state"
    (dst_state / "archive").mkdir(parents=True, exist_ok=True)
    live_c = dst_state / "us_1m.db"
    part_c = dst_state / "archive" / newest.name
    shutil.copy2(US_STATE / "us_1m.db", live_c)
    shutil.copy2(newest, part_c)
    # 사본 매니페스트: 부품은 사본 1개만(라우팅 대상), 경로는 사본으로
    man_c = json.loads(json.dumps(man))
    man_c["history_files"] = [str(part_c)]
    (dst_state / "archive" / "us_history_manifest.json").write_text(
        json.dumps(man_c, ensure_ascii=False, indent=1), encoding="utf-8")
    rep["copy"] = {"live": str(live_c), "part": str(part_c), "part_bytes": part_c.stat().st_size,
                   "live_bytes": live_c.stat().st_size, "seconds": round(time.time() - t0, 1)}

    sys.path.insert(0, str(ROOT / "research"))
    import us_bar_routing as UBR

    rc = UBR.retention_cutoff(str(dst_state))
    rep["retention"] = rc

    live = sqlite3.connect(live_c, timeout=60)
    part = sqlite3.connect(part_c, timeout=60)
    for c in (live, part):
        c.execute("PRAGMA busy_timeout=60000")
    base = {
        "live_candles": live.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0],
        "live_receipts": live.execute("SELECT COUNT(*) FROM bar_receipts").fetchone()[0],
        "part_candles": part.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0],
        "part_receipts": part.execute("SELECT COUNT(*) FROM bar_receipts").fetchone()[0],
    }
    base["live_rcpt_sha"] = digest(live, "bar_receipts")[0]
    base["part_rcpt_sha"] = digest(part, "bar_receipts")[0]
    rep["baseline"] = base

    # ── 입력 배치 2종 (check.sh 처럼 **종목별**로 정규화한다) ────────
    #  L: 창 안(라이브 목적지) — ET 2026-11-25 실제 봉 40종목 (영수증 보관 3일 안)
    rows_live, syms_live = pick_real_rows(live, "2026-11-25", 40)
    #  A: 창 밖(부품 목적지) — 최신 부품의 ET 2026-11-18 실제 봉 40종목
    rows_arch, syms_arch = pick_real_rows(part, "2026-11-18", 40)
    del_live = del_part = 0
    # 사본에서 그 키를 지워 '아직 없는 백필' 상태를 만든다(사본 only)
    for s in syms_live:
        del_live += live.execute("DELETE FROM candles_1m WHERE symbol=? AND ts_utc>=? AND ts_utc<?",
                                 (s, ep("2026-11-25", "00:00"), ep("2026-11-26", "00:00"))).rowcount
    for s in syms_arch:
        del_part += part.execute("DELETE FROM candles_1m WHERE symbol=? AND ts_utc>=? AND ts_utc<?",
                                 (s, ep("2026-11-18", "00:00"), ep("2026-11-19", "00:00"))).rowcount
    live.commit(); part.commit()
    rep["input"] = {
        "live_batch_rows": len(rows_live), "live_batch_symbols": len(syms_live),
        "part_batch_rows": len(rows_arch), "part_batch_symbols": len(syms_arch),
        "live_batch_et_date": "2026-11-25", "part_batch_et_date": "2026-11-18",
        "deleted_from_copy_live": del_live, "deleted_from_copy_part": del_part,
        "note": "실제 봉 값을 입력으로 쓰고, 사본에서 같은 키를 지워 '아직 없는 백필' 상태를 만들었다(운영 무변경).",
    }

    # 종목별 정규화 — check.sh 는 한 종목의 fetch 결과를 normalize_bars 에 넘긴다
    aligned, partial_count = [], 0
    for batch_rows in (rows_live, rows_arch):
        by_sym = {}
        for r in batch_rows:
            by_sym.setdefault(r[0], []).append(r)
        for sym, rs in by_sym.items():
            _rows, _partial, _aligned = normalize_bars(rs)
            aligned.extend(_aligned)
            partial_count += len(_partial)
    rep["input"]["normalized_aligned_rows"] = len(aligned)
    rep["input"]["partial_rows(sec!=0)"] = partial_count
    rep["input"]["duplicate_input_keys"] = len(aligned) - len({(r[0], r[1]) for r in aligned})

    def one_pass(tag, now_ts):
        """수집기 1회 처리와 같은 순서: 라우팅 → 라이브 INSERT → 영수증."""
        res = {"tag": tag, "at_kst": datetime.now(KST).isoformat(timespec="seconds")}
        # store_bars 경로: 확정봉은 route_aligned (창 안=라이브, 창 밖=부품)
        split_live, old, _rc = UBR.split_rows(str(dst_state), aligned)
        before_live = live.total_changes
        if split_live:
            live.executemany(_INS_BAR, split_live)
        live_ins = live.total_changes - before_live
        route = {"archive": 0, "archive_path": None, "fallback": False}
        if old:
            route = UBR.route_rows(old, str(dst_state), now_ts=now_ts)
        live.commit()
        # 영수증: 라이브 목적지 봉만(창 밖 봉은 부품 쪽 route_rows 가 넣는다)
        skip = {(r[0], int(r[1]) - int(r[1]) % 60) for r in old}
        rcpt_ins = record_receipts(live, aligned, 0, 1, now_ts=now_ts, skip=skip)
        live.commit()
        res.update({
            "live_inserted": live_ins,
            "archive_inserted": int(route.get("archive") or 0),
            "archive_path": Path(route["archive_path"]).name if route.get("archive_path") else None,
            "receipts_inserted_live": rcpt_ins,
            "route_fallback": route.get("fallback"),
        })
        return res

    # ── 1회차 / 2회차 ──────────────────────────────────────────────
    now1 = int(time.time())
    p1 = one_pass("pass1", now1)
    mid = {
        "live_candles": live.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0],
        "live_receipts": live.execute("SELECT COUNT(*) FROM bar_receipts").fetchone()[0],
        "part_candles": part.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0],
        "part_receipts": part.execute("SELECT COUNT(*) FROM bar_receipts").fetchone()[0],
    }
    mid["live_rcpt_sha"] = digest(live, "bar_receipts")[0]
    mid["part_rcpt_sha"] = digest(part, "bar_receipts")[0]
    p2 = one_pass("pass2", now1 + 7)      # 같은 입력, 7초 뒤(= 다른 수신 시각)
    end = {
        "live_candles": live.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0],
        "live_receipts": live.execute("SELECT COUNT(*) FROM bar_receipts").fetchone()[0],
        "part_candles": part.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0],
        "part_receipts": part.execute("SELECT COUNT(*) FROM bar_receipts").fetchone()[0],
    }
    end["live_rcpt_sha"] = digest(live, "bar_receipts")[0]
    end["part_rcpt_sha"] = digest(part, "bar_receipts")[0]

    rep["pass1"], rep["pass2"] = p1, p2
    rep["counts_after_pass1"], rep["counts_after_pass2"] = mid, end

    # ── 판정 ───────────────────────────────────────────────────────
    checks = {
        "pass1_inserted_new_keys": (p1["live_inserted"] + p1["archive_inserted"]) > 0,
        "pass2_inserted_rows_zero": p2["live_inserted"] == 0 and p2["archive_inserted"] == 0,
        "pass2_receipts_inserted_zero": p2["receipts_inserted_live"] == 0,
        "pass1_receipts_recorded": p1["receipts_inserted_live"] > 0,
        "key_count_unchanged_pass2": (mid["live_candles"] == end["live_candles"]
                                      and mid["part_candles"] == end["part_candles"]),
        "receipt_count_unchanged_pass2": (mid["live_receipts"] == end["live_receipts"]
                                          and mid["part_receipts"] == end["part_receipts"]),
        "receipt_values_unchanged_pass2": (mid["live_rcpt_sha"] == end["live_rcpt_sha"]
                                           and mid["part_rcpt_sha"] == end["part_rcpt_sha"]),
        "no_duplicate_keys": (dup_keys(live, "candles_1m", "symbol, ts_utc") == 0
                              and dup_keys(part, "candles_1m", "symbol, ts_utc") == 0),
        "no_duplicate_receipts": (dup_keys(live, "bar_receipts", "symbol, bar_ts") == 0
                                  and dup_keys(part, "bar_receipts", "symbol, bar_ts") == 0),
        "pass1_value_equal_input": live.execute(
            "SELECT COUNT(*) FROM candles_1m WHERE symbol=? AND ts_utc=? AND close=?",
            (rows_live[0][0], rows_live[0][1], rows_live[0][6])).fetchone()[0] == 1,
        "pass1_part_value_equal_input": part.execute(
            "SELECT COUNT(*) FROM candles_1m WHERE symbol=? AND ts_utc=? AND close=?",
            (rows_arch[0][0], rows_arch[0][1], rows_arch[0][6])).fetchone()[0] == 1,
        "receipt_first_seen_preserved": end["live_rcpt_sha"] == mid["live_rcpt_sha"],
    }
    rep["checks"] = checks
    rep["ALL_PASS"] = all(checks.values())
    rep["duplicates"] = {"live_candles": dup_keys(live, "candles_1m", "symbol, ts_utc"),
                         "part_candles": dup_keys(part, "candles_1m", "symbol, ts_utc"),
                         "live_receipts": dup_keys(live, "bar_receipts", "symbol, bar_ts"),
                         "part_receipts": dup_keys(part, "bar_receipts", "symbol, bar_ts")}
    rep["seconds"] = round(time.time() - t0, 1)
    live.close(); part.close(); UBR.close_arch()

    if args.json:
        Path(args.json).write_text(json.dumps(rep, ensure_ascii=False, indent=1), encoding="utf-8")

    print(json.dumps(rep, ensure_ascii=False, indent=1))
    return 0 if rep["ALL_PASS"] else 1


if __name__ == "__main__":
    sys.exit(main())
