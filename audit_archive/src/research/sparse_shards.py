#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/sparse_shards.py — 25차 P0-3: sparse_grid 시간 단위 샤딩 / 아카이브 계층.

왜 필요한가
  `research/sparse_grid.db` 가 실행 환경의 **파일 상한 512MiB** 에 가까워졌다(압축 후 385MB).
  302종목 × 1분 격자는 하루 약 43만 행(≈45MB)이고, 14일 창을 한 파일에 계속 쌓으면 상한을 넘는다.
  GPT 25차 §4 는 단일 파일 확대 대신 **시간 단위 샤딩**을 요구했다.

구조
  활성 DB   research/sparse_grid.db          — 쓰기 가능(새 창·최근 구간). 기존 표·뷰 그대로.
  아카이브  research/sparse_shards/*.db       — **읽기 전용** 샤드. KST 하루 경계로 자른다.
  카탈로그  활성 DB 의 shard_catalog          — 샤드별 시간범위·행수·내용해시·검증시각·프루닝시각.
  통합리더  open_panel()                      — 활성+샤드를 attach 하고 `panel_all` 뷰로 하나처럼 읽는다.

원칙(GPT 25차 §4 6항)
  1. 기존 DEV/HOLD 데이터는 삭제하지 않는다 — 샤드로 **보존**하고, 프루닝은 해시 검증 뒤에만.
  2. 활성 DB 가 한계에 도달하기 **전에** 아카이브한다 — capacity() 가 80% 에서 경고·차단.
  3. 아카이브 실패 시 원본 삭제 금지 — 카탈로그 'verified' 전에는 prune 불가, 실패 샤드는 'failed'.
  4. 중단·재개 무손실·무중복 — (샤드, 종목, 창) 단위 커밋 + shard_progress + INSERT OR REPLACE.
  5. DB 파일과 WAL 용량을 함께 감시 — capacity() 가 파일·WAL·page_count 를 모두 본다.
  6. 장기 재현성 — 샤드별 내용해시·특징버전·스키마버전·원본 범위를 MANIFEST.json 에 남긴다.

사용
  python3 research/sparse_shards.py --capacity
  python3 research/sparse_shards.py --plan
  python3 research/sparse_shards.py --archive [--keep-days 2] [--apply] [--limit-days N]
  python3 research/sparse_shards.py --verify
  python3 research/sparse_shards.py --manifest
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
R = WS / "research"
ACTIVE_DB = R / "sparse_grid.db"
SHARD_DIR = R / "sparse_shards"
MANIFEST = SHARD_DIR / "MANIFEST.json"

KST = timezone(timedelta(hours=9))
FILE_LIMIT = 512 * 1024 * 1024          # 실행 환경의 개별 파일 상한
CAPACITY_WARN = 0.80                    # 활성 DB(+WAL)가 상한의 80% 면 경고
DAY = 86400
SCHEMA_VER = "sparse-grid-shard-1"
FEAT_VER = "v2"

# 샤드에 담는 표 — 활성 DB 와 **같은 스키마·같은 사전 id**. (마켓·창·라벨코드 사전을 그대로 복사해
#  샤드끼리도 market_id/window_id 가 같다 → 통합 뷰에서 그냥 UNION ALL 이 성립한다.)
SHARD_SCHEMA = """
CREATE TABLE IF NOT EXISTS pg_markets(id INTEGER PRIMARY KEY, market TEXT NOT NULL UNIQUE);
CREATE TABLE IF NOT EXISTS pg_windows(id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE);
CREATE TABLE IF NOT EXISTS pg_codes(id INTEGER PRIMARY KEY, code TEXT NOT NULL UNIQUE);
CREATE TABLE IF NOT EXISTS pg_panel(
  market_id INTEGER NOT NULL,
  minute_ts INTEGER NOT NULL,
  observed_close REAL,
  last_trade_price REAL,
  is_no_trade INTEGER NOT NULL,
  is_missing_fetch INTEGER NOT NULL,
  is_unresolved INTEGER NOT NULL,
  minutes_since_last_trade INTEGER,
  active_minutes_60 INTEGER,
  turnover_5m REAL,
  turnover_60m REAL,
  x_r5 REAL, x_p15 REAL, x_zvol REAL, x_zvol_v1 REAL,
  lab INTEGER, lab_code_id INTEGER, censored INTEGER NOT NULL DEFAULT 0,
  ambiguous INTEGER NOT NULL DEFAULT 0, net REAL,
  window_id INTEGER NOT NULL,
  PRIMARY KEY(market_id, minute_ts)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS pg_feat_ver(
  market_id INTEGER NOT NULL, window_id INTEGER NOT NULL,
  feat_ver TEXT NOT NULL, updated_at TEXT NOT NULL,
  PRIMARY KEY(market_id, window_id)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS sparse_grid_meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
-- 재개용: 어느 (종목, 창) 그룹까지 옮겼고 그 내용해시가 무엇인지 샤드 안에 남긴다.
CREATE TABLE IF NOT EXISTS shard_progress(
  market_id INTEGER NOT NULL, window_id INTEGER NOT NULL, rows INTEGER NOT NULL,
  content_hash TEXT NOT NULL, done_at TEXT NOT NULL,
  PRIMARY KEY(market_id, window_id)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS shard_meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
"""

CATALOG_SCHEMA = """
CREATE TABLE IF NOT EXISTS shard_catalog(
  shard TEXT PRIMARY KEY,
  path TEXT NOT NULL,
  t_start INTEGER NOT NULL,
  t_end INTEGER NOT NULL,
  shard_days INTEGER NOT NULL,
  rows INTEGER NOT NULL,
  markets INTEGER NOT NULL,
  windows TEXT NOT NULL,
  content_hash TEXT NOT NULL,
  bytes INTEGER,
  schema_ver TEXT NOT NULL,
  feat_ver TEXT NOT NULL,
  status TEXT NOT NULL,                -- building | verified | failed | pruned
  created_at TEXT NOT NULL,
  verified_at TEXT,
  pruned_at TEXT
);
CREATE TABLE IF NOT EXISTS shard_catalog_window(
  shard TEXT NOT NULL,
  window TEXT NOT NULL,
  rows INTEGER NOT NULL,
  content_hash TEXT NOT NULL,
  verified_at TEXT,
  PRIMARY KEY(shard, window)
);
CREATE TABLE IF NOT EXISTS shard_log(
  at TEXT NOT NULL, shard TEXT, event TEXT NOT NULL, detail TEXT
);
"""

ROW_COLS = ("minute_ts,observed_close,last_trade_price,is_no_trade,is_missing_fetch,is_unresolved,"
            "minutes_since_last_trade,active_minutes_60,turnover_5m,turnover_60m,x_r5,x_p15,"
            "x_zvol,x_zvol_v1,lab,lab_code_id,censored,ambiguous,net")

# 샤드 시간범위 판정에 쓰는 "아카이브 대상 창" — 새 창이 자동으로 늘어나도 이 목록만 보면 된다.
PANEL_WINDOWS = ("dev", "hold")


def now() -> str:
    return datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S")


def kst_day(ts: int) -> int:
    """KST 날짜 인덱스(epoch//86400) — 예산 일 경계와 같은 기준."""
    return (int(ts) + 9 * 3600) // DAY


def day_bounds(day_idx: int) -> tuple:
    """KST 날짜 인덱스 → [t_start, t_end) epoch."""
    start = day_idx * DAY - 9 * 3600
    return start, start + DAY


def day_str(day_idx: int) -> str:
    return datetime.fromtimestamp(day_idx * DAY - 9 * 3600, KST).strftime("%Y-%m-%d")


# ─────────────────────────────────────────────────────────── 연결·스키마
def connect_active(ro: bool = False, path: Path = None) -> sqlite3.Connection:
    path = path or ACTIVE_DB
    if ro:
        c = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=60)
    else:
        c = sqlite3.connect(str(path), timeout=60)
        c.execute("PRAGMA journal_mode=WAL")
        c.execute("PRAGMA busy_timeout=30000")
        c.execute("PRAGMA synchronous=NORMAL")
    tune_temp(c)
    return c


def tune_temp(c: sqlite3.Connection) -> None:
    """/tmp 이 128MB tmpfs 라 큰 GROUP BY 정렬이 'disk is full' 로 죽는다 — 임시 저장을 워크스페이스로 돌린다."""
    for pragma in (f"PRAGMA temp_store_directory='{WS / 'tmp'}'", "PRAGMA temp_store=MEMORY",
                   "PRAGMA cache_size=-200000"):
        try:
            c.execute(pragma)
        except sqlite3.OperationalError:
            pass


def ensure_catalog(c: sqlite3.Connection) -> None:
    c.executescript(CATALOG_SCHEMA)
    c.commit()


def log(c: sqlite3.Connection, shard: str, event: str, detail="") -> None:
    c.execute("insert into shard_log values(?,?,?,?)",
              (now(), shard, event, json.dumps(detail, ensure_ascii=False) if detail else None))
    c.commit()


def catalog(c: sqlite3.Connection, status=None) -> list:
    q = "select shard,path,t_start,t_end,shard_days,rows,markets,windows,content_hash,bytes,"\
        "schema_ver,feat_ver,status,created_at,verified_at,pruned_at from shard_catalog"
    args = ()
    if status:
        q += " where status in (%s)" % ",".join("?" * len(status))
        args = tuple(status)
    q += " order by t_start"
    return [dict(zip(("shard", "path", "t_start", "t_end", "shard_days", "rows", "markets", "windows",
                      "content_hash", "bytes", "schema_ver", "feat_ver", "status", "created_at",
                      "verified_at", "pruned_at"), r)) for r in c.execute(q, args)]


def archived_ranges(c: sqlite3.Connection) -> list:
    """통합 리더가 활성 표에서 **제외**할 구간 — verified/pruned 샤드의 시간범위."""
    return [(r["t_start"], r["t_end"]) for r in catalog(c, ("verified", "pruned"))]


# ─────────────────────────────────────────────────────────── 내용 해시
def _fmt(v) -> str:
    if v is None:
        return "-"
    if isinstance(v, float):
        if v != v:                       # NaN
            return "nan"
        return f"{v:.12g}"
    return str(v)


def _row_repr(market: str, window: str, row) -> bytes:
    return ("|".join([market, window] + [_fmt(v) for v in row]) + "\n").encode()


def group_digest(c: sqlite3.Connection, panel: str, where: str, params: tuple) -> tuple:
    """(행수, sha256) — 시장명·창명·행 전체를 정규화해 정렬 순서대로 해시한다."""
    h = hashlib.sha256()
    n = 0
    q = (f"select m.market, w.name, p.{ROW_COLS.replace(',', ',p.')} from {panel} p"
         f" join pg_markets m on m.id=p.market_id join pg_windows w on w.id=p.window_id"
         f" {where} order by m.market, w.name, p.minute_ts")
    for r in c.execute(q, params):
        h.update(_row_repr(r[0], r[1], r[2:]))
        n += 1
    return n, h.hexdigest()


def range_digest(c: sqlite3.Connection, panel: str, t_start: int, t_end: int) -> tuple:
    return group_digest(c, panel, "where p.minute_ts>=? and p.minute_ts<?", (t_start, t_end))


# ─────────────────────────────────────────────────────────── 샤드 생성
def _copy_dicts(src: sqlite3.Connection, dst: sqlite3.Connection) -> tuple:
    """사전(마켓·창·코드)을 id 그대로 복사 — 샤드끼리 market_id/window_id 가 동일해진다."""
    counts = {}
    for t in ("pg_markets", "pg_windows", "pg_codes"):
        rows = src.execute(f"select * from {t}").fetchall()
        dst.executemany(f"insert or replace into {t} values(" + ",".join("?" * len(rows[0])) + ")", rows) \
            if rows else None
        counts[t] = len(rows)
    return counts


def _groups_in_range(src: sqlite3.Connection, t_start: int, t_end: int) -> list:
    """그 구간에 실제 행이 있는 (market_id, window_id, rows) 목록."""
    return src.execute("select market_id, window_id, count(*) from pg_panel"
                       " where minute_ts>=? and minute_ts<? group by market_id, window_id"
                       " order by market_id, window_id", (t_start, t_end)).fetchall()


def build_shard(t_start: int, t_end: int, *, apply_prune: bool = False, keep_days: int = 0,
                limit_days: int = None, fail_after: int = None, verbose: bool = True,
                active: Path = None, shard_dir: Path = None) -> dict:
    """하루(또는 N일) 구간 샤드를 만든다. **원본은 검증 전까지 절대 지우지 않는다.**

    · 중간산출: <shard>.building (같은 스키마+shard_progress) → 완료·검증 후 .db 로 이름만 바꾼다.
    · 재개: .building 이 남아 있으면 shard_progress 에 있는 그룹은 건너뛴다(무손실·무중복).
    · fail_after: N개 그룹 뒤에 예외를 던져 중단을 흉내낸다(검증 테스트용).
    """
    active = active or ACTIVE_DB
    shard_dir = shard_dir or SHARD_DIR
    shard_dir.mkdir(parents=True, exist_ok=True)
    d0, d1 = kst_day(t_start), kst_day(t_end - 1)
    name = f"shard_{day_str(d0)}_{day_str(d1)}_{d1 - d0 + 1}d"
    final = shard_dir / f"{name}.db"
    building = shard_dir / f"{name}.building.db"
    if final.exists():
        return dict(shard=name, status="exists", path=str(final), rows=None)
    src = sqlite3.connect(f"file:{active}?mode=ro", uri=True, timeout=60)
    dst = sqlite3.connect(str(building), timeout=60)
    dst.execute("PRAGMA journal_mode=WAL")
    dst.execute("PRAGMA synchronous=OFF")
    dst.execute("PRAGMA cache_size=-100000")
    dst.executescript(SHARD_SCHEMA)
    _copy_dicts(src, dst)
    dst.executemany("insert or replace into sparse_grid_meta values(?,?)",
                    src.execute("select * from sparse_grid_meta").fetchall())
    dst.executemany("insert or replace into pg_feat_ver values(?,?,?,?)",
                    src.execute("select * from pg_feat_ver").fetchall())
    groups = _groups_in_range(src, t_start, t_end)
    done = {(r[0], r[1]) for r in dst.execute("select market_id,window_id from shard_progress")}
    todo = [g for g in groups if (g[0], g[1]) not in done]
    n_groups = 0
    for mid_, wid_, _cnt in todo:
        rows = src.execute("select " + ROW_COLS + " from pg_panel where market_id=? and window_id=?"
                           " and minute_ts>=? and minute_ts<? order by minute_ts",
                           (mid_, wid_, t_start, t_end)).fetchall()
        dst.executemany("insert or replace into pg_panel(market_id," + ROW_COLS + ",window_id) values("
                        + ",".join("?" * 21) + ")",
                        [(mid_,) + tuple(r) + (wid_,) for r in rows])
        # 그룹 내용해시 — 활성 원본과 샤드가 같은 문자열 규약으로 계산된다.
        n_dst, h = group_digest(dst, "pg_panel", "where p.market_id=? and p.window_id=? and "
                                                "p.minute_ts>=? and p.minute_ts<?",
                                (mid_, wid_, t_start, t_end))
        dst.execute("insert or replace into shard_progress values(?,?,?,?,?)",
                    (mid_, wid_, n_dst, h, now()))
        dst.execute("insert or replace into shard_meta values(?,?)",
                    ("range", json.dumps(dict(t_start=t_start, t_end=t_end, schema_ver=SCHEMA_VER,
                                              feat_ver=FEAT_VER, active=str(active)))))
        dst.commit()
        n_groups += 1
        if verbose and n_groups % 50 == 0:
            print(f"    {name}: {n_groups}/{len(todo)} groups", flush=True)
        if fail_after is not None and n_groups >= fail_after:
            dst.commit()
            dst.close()
            src.close()
            raise RuntimeError(f"simulated interruption after {n_groups} groups ({name})")
    # 그룹별 해시를 원본과 대조(원본은 읽기만)
    mism = []
    for mid_, wid_, _cnt in groups:
        row = dst.execute("select rows,content_hash from shard_progress where market_id=? and window_id=?",
                          (mid_, wid_)).fetchone()
        n_src, h_src = group_digest(src, "pg_panel", "where p.market_id=? and p.window_id=? and "
                                                    "p.minute_ts>=? and p.minute_ts<?",
                                    (mid_, wid_, t_start, t_end))
        if row is None or int(row[0]) != n_src or row[1] != h_src:
            mism.append(dict(market_id=mid_, window_id=wid_, src=(n_src, h_src),
                             shard=(None if row is None else [row[0], row[1]])))
    n_rows, h_total = range_digest(dst, "pg_panel", t_start, t_end)
    src_rows, src_hash = range_digest(src, "pg_panel", t_start, t_end)
    _ic = dst.execute("pragma quick_check").fetchone()
    integrity = _ic[0] if _ic else "unknown"
    # 마지막 연결을 닫으면 SQLite 가 WAL 을 체크포인트하고 -wal 을 지운다. 파일명을 바꾸기 전에
    # 반드시 WAL 이 비어 있어야 한다(비어 있지 않으면 이름 변경 = 데이터 유실).
    dst.close()
    src.close()
    w = Path(str(building) + "-wal")
    if w.exists() and w.stat().st_size:
        try:
            c2 = sqlite3.connect(str(building))
            c2.execute("pragma wal_checkpoint(TRUNCATE)")
            c2.close()
        except sqlite3.OperationalError:
            pass
    if w.exists() and w.stat().st_size:
        c = connect_active(path=active)
        ensure_catalog(c)
        log(c, name, "wal_not_checkpointed", dict(wal_bytes=w.stat().st_size))
        c.close()
        return dict(shard=name, status="failed", reason="wal_not_checkpointed",
                    path=str(building), rows=None)
    if mism or src_rows != n_rows or src_hash != h_total or integrity != "ok":
        c = connect_active(path=active)
        ensure_catalog(c)
        log(c, name, "verify_failed",
            dict(mismatches=mism[:5], n_mismatch=len(mism), src_rows=src_rows, shard_rows=n_rows,
                 src_hash=src_hash, shard_hash=h_total, integrity=integrity))
        c.close()
        return dict(shard=name, status="failed", mismatches=mism[:5], n_mismatch=len(mism),
                    src_rows=src_rows, shard_rows=n_rows, integrity=integrity,
                    src_hash=src_hash, shard_hash=h_total, path=str(building))
    os.replace(building, final)
    wal = Path(str(final) + "-wal")
    if wal.exists():          # 이름 바꾼 뒤 WAL 은 이미 TRUNCATE 되어 있다 — 잔여 파일만 정리
        try:
            wal.unlink()
        except OSError:
            pass
    bytes_ = final.stat().st_size
    status = "verified"
    c = connect_active(path=active)
    ensure_catalog(c)
    wins = [dict(window=r[0], rows=r[1]) for r in c.execute(
        "select w.name, count(*) from pg_panel p join pg_windows w on w.id=p.window_id"
        " where p.minute_ts>=? and p.minute_ts<? group by w.name", (t_start, t_end))]
    markets = c.execute("select count(distinct market_id) from pg_panel where minute_ts>=? and minute_ts<?",
                        (t_start, t_end)).fetchone()[0]
    c.execute("insert or replace into shard_catalog values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
              (name, str(final), t_start, t_end, d1 - d0 + 1, n_rows, markets,
               json.dumps([w["window"] for w in wins]), h_total, bytes_, SCHEMA_VER, FEAT_VER,
               status, now(), now(), None))
    for w in wins:
        nw, hw = group_digest(final_path_conn(final), "pg_panel",
                              "where p.window_id=(select id from pg_windows where name=?)", (w["window"],))
        c.execute("insert or replace into shard_catalog_window values(?,?,?,?,?)",
                  (name, w["window"], nw, hw, now()))
    log(c, name, "archived", dict(rows=n_rows, bytes=bytes_, groups=len(groups)))
    if apply_prune:
        prune_range(t_start, t_end, name, active=active)
    c.commit()
    c.close()
    return dict(shard=name, status=status, path=str(final), rows=n_rows, bytes=bytes_,
                content_hash=h_total, markets=markets, windows=[w["window"] for w in wins],
                groups=len(groups), src_rows=src_rows)


def final_path_conn(path: Path) -> sqlite3.Connection:
    return sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=30)


def prune_range(t_start: int, t_end: int, shard: str, active: Path = None) -> dict:
    """검증된 샤드 구간의 활성 표 행을 지운다(원본 삭제는 **검증 후에만**).

    카탈로그가 verified 여야 하고, 지우기 전에 샤드 해시를 한 번 더 확인한다. 실패하면 아무것도 지우지 않는다.
    """
    c = connect_active(path=active)
    ensure_catalog(c)
    row = c.execute("select status,content_hash,path from shard_catalog where shard=?", (shard,)).fetchone()
    if not row or row[0] not in ("verified",):
        c.close()
        return dict(shard=shard, pruned=False, reason=f"status={row[0] if row else 'missing'}")
    sc = final_path_conn(Path(row[2]))
    n_now, h_now = range_digest(sc, "pg_panel", t_start, t_end)
    sc.close()
    if h_now != row[1]:
        log(c, shard, "prune_refused", dict(reason="shard hash changed", hash=h_now))
        c.close()
        return dict(shard=shard, pruned=False, reason="hash_mismatch")
    n_del = c.execute("select count(*) from pg_panel where minute_ts>=? and minute_ts<?",
                      (t_start, t_end)).fetchone()[0]
    c.execute("delete from pg_panel where minute_ts>=? and minute_ts<?", (t_start, t_end))
    c.execute("update shard_catalog set status='pruned', pruned_at=? where shard=?", (now(), shard))
    c.commit()
    c.execute("pragma wal_checkpoint(TRUNCATE)")
    log(c, shard, "pruned", dict(rows_deleted=n_del))
    c.close()
    return dict(shard=shard, pruned=True, rows_deleted=n_del)


def restore(shard: str, active: Path = None) -> dict:
    """샤드를 활성 DB 로 되돌린다(카탈로그 해제). 샤드 파일은 지우지 않는다 — 재현성 보존.

    아카이브된 구간에 새 특징 버전으로 다시 쓰려면 먼저 복원해야 한다(그대로 쓰면 통합 뷰가 가린다).
    """
    c = connect_active(path=active)
    ensure_catalog(c)
    row = c.execute("select t_start,t_end,path,content_hash,status from shard_catalog where shard=?",
                    (shard,)).fetchone()
    if not row:
        c.close()
        return dict(shard=shard, restored=False, reason="not in catalog")
    t0_, t1_, path, h, status = row
    sc = final_path_conn(Path(path))
    rows = sc.execute("select market_id," + ROW_COLS + ",window_id from pg_panel"
                      " where minute_ts>=? and minute_ts<? order by minute_ts", (t0_, t1_)).fetchall()
    sc.close()
    c.executemany("insert or replace into pg_panel(market_id," + ROW_COLS + ",window_id) values("
                  + ",".join("?" * 21) + ")", rows)
    c.commit()
    n, h2 = range_digest(c, "pg_panel", t0_, t1_)
    ok = (h2 == h)
    if ok:
        c.execute("delete from shard_catalog_window where shard=?", (shard,))
        c.execute("delete from shard_catalog where shard=?", (shard,))
        c.commit()
        log(c, shard, "restored", dict(rows=n, previous_status=status))
    else:
        log(c, shard, "restore_hash_mismatch", dict(rows=n, expected=h, got=h2))
    c.close()
    return dict(shard=shard, restored=bool(ok), rows=n, hash_match=ok,
                previous_status=status, file_kept=path)


def plan(keep_days: int = 2, active: Path = None) -> list:
    """아카이브 대상 KST 날짜 구간 계획 — 최근 keep_days 일은 활성 DB 에 남긴다."""
    active = active or ACTIVE_DB
    c = sqlite3.connect(f"file:{active}?mode=ro", uri=True, timeout=30)
    lo, hi = c.execute("select min(minute_ts), max(minute_ts) from pg_panel").fetchone()
    c.close()
    if lo is None:
        return []
    last_day = kst_day(hi)
    keep_from = last_day - int(keep_days) + 1
    out = []
    for d in range(kst_day(lo), keep_from):
        out.append(dict(day=day_str(d), t_start=day_bounds(d)[0], t_end=day_bounds(d)[1]))
    return out


# ─────────────────────────────────────────────────────────── 통합 리더
def open_panel(readonly: bool = True, active: Path = None, shard_dir: Path = None,
               include_shards: bool = True) -> sqlite3.Connection:
    """활성 DB + 검증된 샤드를 attach 하고 `panel_all` 등 통합 뷰를 만든 연결을 돌려준다.

    활성 표에서 **카탈로그가 차지한 구간은 제외**한다 — 샤드로 옮긴 구간이 아직 지워지지 않았어도
    (프루닝 전이어도) 통합 뷰는 각 행을 정확히 한 번만 돌려준다.
    """
    active = active or ACTIVE_DB
    shard_dir = shard_dir or SHARD_DIR
    c = connect_active(ro=readonly) if active == ACTIVE_DB else \
        (sqlite3.connect(f"file:{active}?mode=ro", uri=True, timeout=60) if readonly
         else sqlite3.connect(str(active), timeout=60))
    tune_temp(c)
    shards = []
    if include_shards:
        try:
            shards = catalog(c, ("verified", "pruned"))
        except sqlite3.OperationalError:
            shards = []
    att = []
    for i, s in enumerate(shards):
        p = Path(s["path"])
        if not p.exists():
            continue
        alias = f"sd{i}"
        try:
            c.execute(f"ATTACH DATABASE ? AS {alias}", (f"file:{p}?mode=ro",))
        except sqlite3.OperationalError:
            try:
                c.execute(f"ATTACH DATABASE ? AS {alias}", (str(p),))
            except sqlite3.OperationalError:
                continue
        att.append((alias, s))
    # 활성 표에서 제외할 구간. 아카이브 구간이 패널 시작부터 **연속**이면 조건 하나로 줄인다
    # (프루닝 전 활성 4.6M 행을 훑을 때 범위 10개 OR 보다 훨씬 빠르다).
    rng = sorted((int(s["t_start"]), int(s["t_end"])) for _a, s in att)
    merged = []
    for a, b in rng:
        if merged and a <= merged[-1][1]:
            merged[-1][1] = max(merged[-1][1], b)
        else:
            merged.append([a, b])
    pmin = None
    if merged:
        try:
            pmin = c.execute("select min(minute_ts) from main.pg_panel").fetchone()[0]
        except sqlite3.OperationalError:
            pmin = None
    if merged and pmin is not None and pmin >= merged[0][0] and len(merged) == 1:
        excl = f"p.minute_ts>={merged[0][1]}"
    else:
        excl = " and ".join(f"not (p.minute_ts>={a} and p.minute_ts<{b})" for a, b in merged) \
            if merged else "1=1"
    parts = [f"select * from main.pg_panel p where {excl}"]
    for alias, _s in att:
        parts.append(f"select * from {alias}.pg_panel")
    c.execute("drop view if exists temp.panel_all")
    c.execute("create temp view panel_all as " + " union all ".join(parts))
    def pv_sql(panel_ref: str) -> str:
        return ("select m.market as market, p.minute_ts as minute_ts,"
                " p.observed_close as observed_close, p.last_trade_price as last_trade_price,"
                " p.is_no_trade as is_no_trade, p.is_missing_fetch as is_missing_fetch,"
                " p.is_unresolved as is_unresolved,"
                " p.minutes_since_last_trade as minutes_since_last_trade,"
                " p.active_minutes_60 as active_minutes_60,"
                " p.turnover_5m as turnover_5m, p.turnover_60m as turnover_60m,"
                " case when p.turnover_60m is null then null else p.active_minutes_60/60.0 end"
                "   as trade_coverage_60,"
                " case when p.minutes_since_last_trade is null or p.minutes_since_last_trade<0 then null"
                "   else p.minutes_since_last_trade*60 end as price_staleness_sec,"
                " case when p.is_unresolved=1 then 'unresolved' when p.is_missing_fetch=1 then 'missing_fetch'"
                " when p.is_no_trade=1 then 'no_trade' else 'ok' end as quality_flag,"
                " p.x_r5 as x_r5, p.x_p15 as x_p15, p.x_zvol as x_zvol, p.x_zvol_v1 as x_zvol_v1,"
                " p.lab as lab, c.code as lab_code, p.censored as censored, p.ambiguous as ambiguous,"
                " p.net as net, w.name as window"
                f" from {panel_ref} p join main.pg_markets m on m.id=p.market_id"
                " join main.pg_windows w on w.id=p.window_id"
                " left join main.pg_codes c on c.id=p.lab_code_id")
    c.execute("drop view if exists temp.panel_view_all")
    # panel_all 이 이미 활성(아카이브 구간 제외) + 모든 샤드를 합친 뷰다 — 여기서 또 샤드를 더하면 중복이다.
    c.execute("create temp view panel_view_all as " + pv_sql("panel_all"))
    c.execute("drop view if exists temp.panel_state_all")
    c.execute("create temp view panel_state_all as select market, window, minute_ts,"
              " case when observed_close is not null then 'traded' when is_missing_fetch=1 then 'missing_fetch'"
              " when is_unresolved=1 then 'unresolved' when is_no_trade=1 then 'no_trade' else 'invalid' end"
              " as state from panel_view_all")
    return c


def attached_shards(conn: sqlite3.Connection) -> list:
    """이 연결에 붙은 샤드 이름(검사·보고용)."""
    try:
        return [r[0] for r in conn.execute("select shard from main.shard_catalog"
                                           " where status in ('verified','pruned') order by t_start")]
    except sqlite3.OperationalError:
        return []


def panel_table(conn: sqlite3.Connection) -> str:
    """이 연결에서 패널 전체를 읽을 표 이름 — 통합 뷰가 있으면 panel_all, 아니면 pg_panel."""
    try:
        r = conn.execute("select name from sqlite_temp_master where type='view' and name='panel_all'"
                         ).fetchone()
        return "panel_all" if r else "pg_panel"
    except sqlite3.OperationalError:
        return "pg_panel"


# ─────────────────────────────────────────────────────────── 무결성·용량
def capacity(active: Path = None) -> dict:
    active = active or ACTIVE_DB
    size = active.stat().st_size if active.exists() else 0
    wal = Path(str(active) + "-wal")
    shm = Path(str(active) + "-shm")
    wal_b = wal.stat().st_size if wal.exists() else 0
    c = final_path_conn(active)
    pc = c.execute("pragma page_count").fetchone()[0]
    ps = c.execute("pragma page_size").fetchone()[0]
    n = c.execute("select count(*) from pg_panel").fetchone()[0]
    c.close()
    shard_bytes = sum(p.stat().st_size for p in SHARD_DIR.glob("*.db")) if SHARD_DIR.exists() else 0
    used = size + wal_b
    return dict(active_db=str(active), file_bytes=size, wal_bytes=wal_b, shm_bytes=(
        shm.stat().st_size if shm.exists() else 0), page_count=pc, page_size=ps,
        page_bytes=pc * ps, pages_match_file=(pc * ps == size), rows=int(n),
        limit_bytes=FILE_LIMIT, used_bytes=used, used_ratio=round(used / FILE_LIMIT, 4),
        headroom_bytes=FILE_LIMIT - used, shard_bytes=shard_bytes,
        shard_files=len(list(SHARD_DIR.glob("*.db"))) if SHARD_DIR.exists() else 0,
        warn_at=CAPACITY_WARN, warn=used / FILE_LIMIT >= CAPACITY_WARN,
        block_write=used / FILE_LIMIT >= 0.95,
        bytes_per_row=round(size / n, 1) if n else None)


def guard_capacity(active: Path = None) -> dict:
    """쓰기 전 용량 가드 — 95% 이상이면 예외(아카이브 먼저), 80% 이상이면 경고만."""
    cap = capacity(active)
    if cap["block_write"]:
        raise RuntimeError(f"sparse_grid 활성 DB 가 상한의 {cap['used_ratio']:.1%} 입니다 — "
                           f"`sparse_shards.py --archive --apply` 로 먼저 아카이브하세요")
    return cap


def verify_shard(entry: dict) -> dict:
    p = Path(entry["path"])
    out = dict(shard=entry["shard"], path=str(p), ok=False)
    if not p.exists():
        out["error"] = "missing file"
        return out
    size = p.stat().st_size
    c = final_path_conn(p)
    integrity = c.execute("pragma quick_check").fetchone()[0]
    pc = c.execute("pragma page_count").fetchone()[0]
    ps = c.execute("pragma page_size").fetchone()[0]
    n, h = range_digest(c, "pg_panel", entry["t_start"], entry["t_end"])
    inside = c.execute("select count(*) from pg_panel where minute_ts<? or minute_ts>=?",
                       (entry["t_start"], entry["t_end"])).fetchone()[0]
    stored = {r[0]: int(r[1]) for r in c.execute(
        "select w.name, count(*) from pg_panel p join pg_windows w on w.id=p.window_id"
        " group by w.name").fetchall()}
    prog = c.execute("select count(*), sum(rows) from shard_progress").fetchone()
    c.close()
    out.update(bytes=size, bytes_match=(entry["bytes"] is None or size == entry["bytes"]),
               page_count=pc, page_size=ps, pages_match_file=(pc * ps == size),
               integrity=integrity, rows=n, rows_match=(n == entry["rows"]),
               hash=h, hash_match=(h == entry["content_hash"]),
               rows_outside_range=inside, range_contained=(inside == 0),
               progress_groups=int(prog[0] if prog[0] is not None else 0),
               progress_rows=int(prog[1] if prog[1] is not None else 0),
               windows=stored)
    out["ok"] = (out["bytes_match"] and out["pages_match_file"] and out["integrity"] == "ok"
                 and out["rows_match"] and out["hash_match"] and out["range_contained"])
    return out


def verify_all(active: Path = None) -> dict:
    c = connect_active(path=active)
    ensure_catalog(c)
    ents = catalog(c, ("verified", "pruned"))
    shard_dir = SHARD_DIR
    out = dict(generated_at=now(), shards=[], n_shards=len(ents))
    ranges = []
    for e in ents:
        v = verify_shard(e)
        v["status"] = e["status"]
        v["t_start"], v["t_end"] = e["t_start"], e["t_end"]
        v["window_detail"] = [dict(window=r[0], rows=r[1]) for r in c.execute(
            "select window, rows from shard_catalog_window where shard=? order by window", (e["shard"],))]
        out["shards"].append(v)
        ranges.append((e["t_start"], e["t_end"]))
    ranges.sort()
    out["ranges_disjoint"] = all(ranges[i][1] <= ranges[i + 1][0] for i in range(len(ranges) - 1))
    out["range_gaps"] = [dict(after=day_str(kst_day(ranges[i][1])), before=day_str(kst_day(ranges[i + 1][0])))
                         for i in range(len(ranges) - 1) if ranges[i][1] < ranges[i + 1][0]]
    # 활성 DB 와 샤드를 합친 행 수 == 카탈로그 합 + 활성 잔여(구간 밖)
    tot_active = c.execute("select count(*) from pg_panel").fetchone()[0]
    covered = 0
    for e in ents:
        covered += c.execute("select count(*) from pg_panel where minute_ts>=? and minute_ts<?",
                             (e["t_start"], e["t_end"])).fetchone()[0]
    out["active_rows"] = int(tot_active)
    out["active_rows_in_archived_ranges"] = int(covered)
    out["shard_rows"] = int(sum(s["rows"] for s in out["shards"]))
    out["union_rows"] = int(tot_active - covered + out["shard_rows"])
    out["all_ok"] = all(s["ok"] for s in out["shards"]) and out["ranges_disjoint"]
    c.close()
    return out


def write_manifest(active: Path = None) -> dict:
    c = connect_active(path=active)
    ensure_catalog(c)
    ents = catalog(c)
    cap = capacity(active)
    doc = dict(generated_at=now(), schema_ver=SCHEMA_VER, feat_ver=FEAT_VER,
               source_db=str(ACTIVE_DB), file_limit_bytes=FILE_LIMIT,
               active=dict(rows=cap["rows"], file_bytes=cap["file_bytes"], wal_bytes=cap["wal_bytes"],
                           used_ratio=cap["used_ratio"]),
               shards=[{k: e[k] for k in ("shard", "path", "t_start", "t_end", "rows", "markets",
                                          "windows", "content_hash", "bytes", "status",
                                          "schema_ver", "feat_ver", "created_at", "verified_at",
                                          "pruned_at")} for e in ents],
               windows={})
    for e in ents:
        doc["windows"][e["shard"]] = [dict(window=r[0], rows=r[1], content_hash=r[2])
                                      for r in c.execute("select window,rows,content_hash"
                                                         " from shard_catalog_window where shard=?"
                                                         " order by window", (e["shard"],))]
    SHARD_DIR.mkdir(parents=True, exist_ok=True)
    MANIFEST.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    c.close()
    return doc


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--capacity", action="store_true")
    ap.add_argument("--plan", action="store_true")
    ap.add_argument("--archive", action="store_true")
    ap.add_argument("--apply", action="store_true", help="검증 후 활성 표에서 아카이브 구간을 지운다")
    ap.add_argument("--keep-days", type=int, default=2)
    ap.add_argument("--limit-days", type=int, default=None)
    ap.add_argument("--verify", action="store_true")
    ap.add_argument("--manifest", action="store_true")
    ap.add_argument("--restore", default=None, help="샤드 이름(또는 all) → 활성 DB 로 복원·카탈로그 해제")
    a = ap.parse_args(argv)
    if a.capacity:
        print(json.dumps(capacity(), ensure_ascii=False, indent=1))
    if a.plan:
        print(json.dumps(plan(a.keep_days), ensure_ascii=False, indent=1))
    if a.archive:
        pl = plan(a.keep_days)
        if a.limit_days:
            pl = pl[:a.limit_days]
        out = []
        for p in pl:
            print(f"  archiving {p['day']} ...", flush=True)
            out.append(build_shard(p["t_start"], p["t_end"], apply_prune=a.apply))
        print(json.dumps(out, ensure_ascii=False, indent=1))
        write_manifest()
    if a.verify:
        print(json.dumps(verify_all(), ensure_ascii=False, indent=1))
    if a.manifest:
        print(json.dumps(write_manifest(), ensure_ascii=False, indent=1)[:4000])
    if a.restore:
        names = [r["shard"] for r in catalog(connect_active(), ("verified", "pruned"))] \
            if a.restore == "all" else [a.restore]
        print(json.dumps([restore(n) for n in names], ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
