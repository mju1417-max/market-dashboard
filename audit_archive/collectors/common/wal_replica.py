#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/wal_replica.py — WAL DB 의 **일관된 온라인 백업 복제본** 게시·선택 (30차 P0-B).

문제(2026-11-20, GPT 제30차 P0-B 지적)
  `safe_ro` 의 스냅숏 경로는 `db` + `-wal` + `-shm` 을 **파일 단위로 차례로 복사**했다. 활동 중인
  writer 가 있으면 세 파일이 서로 다른 시점의 것이 되어 "단일 시점 일관성"이 없고, 한 번의
  quick_check 통과로 전체 안전성을 입증할 수도 없다. WAL 사본을 일관성 증거로 쓰면 안 된다.

해법(이 모듈)
  ① **쓰기 가능한 소유 환경**(수집기 `📈-업비트-모의투자-분석/check.sh`)에서 SQLite
     `Connection.backup()` 으로 복제본을 만든다. backup API 는 내부적으로 읽기 트랜잭션을 잡고
     페이지를 복사하므로 **한 시점의 일관된 DB** 가 나온다. 파일 복사가 아니다.
  ② 복제본은 임시 파일에 만들고 `journal_mode=DELETE` 로 내려 -wal/-shm 없이 단독으로 읽히게 한 뒤,
     `fsync` + `os.replace` 로 **원자적** 교체한다(게시 도중 독자가 반쯤 쓴 파일을 볼 수 없다).
  ③ 게시 전 검증: 원본(읽기 트랜잭션 스냅숏)과 복제본의
     행수·min/max 워터마크·데이터 집계 해시·중복 레코드 0·quick_check·foreign_key_check·
     페이지수×페이지크기 = 파일 바이트·파일 sha256. 하나라도 어긋나면 **재시도**, 끝까지 실패하면
     이전 복제본을 그대로 두고 manifest 를 `status="hold"` 로 남긴다(안전 실패).
  ④ 읽기 전용 채점기·대시보드는 `resolve_reader()` 로 **완성된 복제본만** 고른다. 복제본이 없거나
     오래됐거나 manifest 와 파일이 어긋나면 원본 DB 로 폴백한다(오늘 동작보다 나빠지지 않게).

공개 저장소에 올리는 값이 아니지만 절대경로·비밀은 남기지 않는다(파일명·해시 접두어만).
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

KST = timezone(timedelta(hours=9))
REPLICA_SUFFIX = ".replica.db"
MANIFEST_SUFFIX = ".replica.json"
SCHEMA_VERSION = 3
DEFAULT_TABLE = "candles_1m"
MAX_ATTEMPTS = 3

# 제31차 P0-5: 원본-복제본 동일 컷오프 비교 임계값. 이를 넘으면 신호 평가는 복제본을 쓰지 않고
#   원본으로 폴백하며(근거 표시) manifest 의 cutoff_gate 에 pause 로 남긴다.
CUTOFF_MAX_LAG_SEC = 900.0          # 전체 워터마크 지연 상한(15분)
CUTOFF_MAX_SYMBOL_LAG_SEC = 1800.0  # 종목별 최신시각 지연 상한(30분)


# ─────────────────────────────────────────────────────────── 경로 규약
def replica_path(db_path) -> Path:
    db_path = Path(db_path)
    return db_path.with_name(db_path.stem + REPLICA_SUFFIX)


def manifest_path(db_path) -> Path:
    db_path = Path(db_path)
    return db_path.with_name(db_path.name + MANIFEST_SUFFIX)


# 97차 0031 후속(2026-11-28) — 복제본이 **옛 스냅숏**인지 싸게 판정하는 도구들.
#   실사고: `upbit_1m.db` 가 11-27 분할로 97만행(197MB)이 됐는데, 분할 전에 씨앗된 복제본은
#   증분 INSERT 만 계속 되어 254만행(379MB)으로 남았고, manifest 는 status=ok 였다. 그래서
#   대시보드·04시 검증이 그 복제본을 "라이브"로 읽었다. 원본에 없는 행을 갖는 복제본은
#   **원본보다 크거나, 분할 전 시점(MIN ts) 행을 갖는다** — 둘 다 O(1)/인덱스로 싸다.
SIZE_TOL_MIN_BYTES = 64 * 1024 * 1024      # WAL·freelist·페이지 여유. 이 이상 크면 옛 행이 있다


def _file_identity(path) -> dict:
    """파일 신원(inode·device·크기·mtime) — 교체·분할 감지용."""
    try:
        s = Path(path).stat()
        return {"inode": int(getattr(s, "st_ino", 0)), "device": int(getattr(s, "st_dev", 0)),
                "bytes": s.st_size, "mtime": int(s.st_mtime)}
    except OSError as exc:
        return {"error": type(exc).__name__}


def _size_tol(src_bytes, src_path=None) -> int:
    """복제본이 원본보다 이만큼까지는 커도 된다(원본 WAL·페이지 반올림 여유).

    복제본은 `Connection.backup()` 으로 -wal 내용까지 포함해 쓰여지므로, 원본 파일 + **현재 WAL 크기**
    까지는 정상이다. 그 이상 커지면 원본에 없는 행(분할 전 옛 행)을 가진 것으로 본다.
    """
    base = int((src_bytes or 0) * 0.05)
    if src_path is not None:
        try:
            wal = Path(str(src_path) + "-wal").stat().st_size
        except OSError:
            wal = 0
        if wal:
            base = max(base, wal + 2 * 1024 * 1024)
    return max(base, 64 * 1024)


def size_tolerance(src_bytes, src_path=None) -> int:
    """공개 이름 — 다른 모듈(monitor_research 의 복제본 신선도 증명)이 **같은 기준**을 쓴다."""
    return _size_tol(src_bytes, src_path)


def _staleness(src_path, dst, prev: dict) -> list[str]:
    """복제본을 원본과 **같은 데이터**로 볼 수 없는 이유 목록(비었으면 정상).

    · replica_larger_than_source: 원본보다 큰 복제본 = 원본에 없는 행을 갖고 있다(분할·삭제 후)
    · source_replaced / source_shrank: 씨앗 이후 원본 파일이 바뀌었다(교체·VACUUM·분할)
    """
    reasons: list[str] = []
    if src_path is None:
        return reasons
    src = _file_identity(src_path)
    rep = _file_identity(dst)
    if src.get("error") or rep.get("error"):
        return []                       # 신원을 못 재면 다른 검사에 맡긴다(여기서 단정하지 않는다)
    tol = _size_tol(src.get("bytes"), src_path)
    if int(rep.get("bytes") or 0) > int(src.get("bytes") or 0) + tol:
        reasons.append("replica_larger_than_source(%d>%d+tol%d)"
                       % (rep["bytes"], src["bytes"], tol))
    seed = ((prev or {}).get("seed") or {})
    seed_id = seed.get("identity") or {}
    if seed_id.get("inode"):
        if (src.get("inode") != seed_id.get("inode") or src.get("device") != seed_id.get("device")):
            reasons.append("source_replaced(inode %s→%s)" % (seed_id.get("inode"), src.get("inode")))
        elif seed_id.get("bytes") and int(src.get("bytes") or 0) < int(seed_id["bytes"]) - tol:
            reasons.append("source_shrank(seed %d → now %d)" % (seed_id["bytes"], src["bytes"]))
    return reasons


def _now_iso() -> str:
    return datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def _write_atomic(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    with open(tmp, "wb") as fh:
        fh.write(data)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)
    try:
        dfd = os.open(str(path.parent), os.O_RDONLY)
        try:
            os.fsync(dfd)
        finally:
            os.close(dfd)
    except Exception:
        pass


def _fsync_file(path: Path) -> None:
    fd = os.open(str(path), os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


# ─────────────────────────────────────────────────────────── 지문(워터마크·해시)
def _table_cols(conn, table):
    return [r[1] for r in conn.execute("PRAGMA table_info(%s)" % table)]


def _sym_col(cols):
    for cand in ("market", "symbol"):
        if cand in cols:
            return cand
    return None


def fingerprint(conn, table: str = DEFAULT_TABLE) -> dict:
    """행수·시각 워터마크·데이터 집계 해시. 원본과 복제본에 같은 질의를 던져 1:1 비교한다.

    · `data_hash` = (행수, min/max ts, open/high/low/close/volume 합계) 의 sha1 — 값이 하나라도
      다르면 달라진다(부동소수 합계는 같은 행 집합에서 결정적이다).
    · `schema_sig` = candles_1m 정의의 sha1 — 복제본 스키마가 원본과 같은지.
    · `duplicate_rows` = (시각, 종목) 키가 중복인 행 수 — PK 가 있으면 항상 0이어야 한다.
    """
    cols = _table_cols(conn, table)
    if not cols:
        return {"table": table, "error": "table_missing"}
    sym = _sym_col(cols)
    aggs = [c for c in ("open", "high", "low", "close", "volume") if c in cols]
    q = ("SELECT COUNT(*), MIN(ts_utc), MAX(ts_utc)"
         + "".join(", TOTAL(%s)" % c for c in aggs)
         + " FROM %s" % table)
    row = conn.execute(q).fetchone()
    data_hash = hashlib.sha1(repr(tuple(row)).encode()).hexdigest()[:16]
    dup = None
    if sym:
        try:
            dup = int(conn.execute(
                "SELECT COUNT(*) FROM (SELECT 1 FROM %s GROUP BY %s, ts_utc"
                " HAVING COUNT(*) > 1)" % (table, sym)).fetchone()[0])
        except sqlite3.Error:
            dup = None
    try:
        ddl = conn.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name=?",
                           (table,)).fetchone()
        schema_sig = hashlib.sha1((ddl[0] or "").encode()).hexdigest()[:12] if ddl else None
    except sqlite3.Error:
        schema_sig = None
    first_ts = row[1]
    out = {"table": table, "rows": int(row[0]), "min_ts": (str(first_ts) if first_ts is not None else None),
           "max_ts": (str(row[2]) if row[2] is not None else None),
           "data_hash": data_hash, "schema_sig": schema_sig, "duplicate_rows": dup,
           "sym_col": sym}
    return out


def _replica_checks(rep_path: Path, table: str, deep: bool = False) -> dict:
    """복제본 단독 검사 — 페이지/바이트 정합·지문(항상), quick_check·FK(deep 일 때만).

    quick_check 는 DB 전체를 읽어야 해서 이 환경의 콜드 캐시에서 100초까지 걸렸다(실측).
    5분 회차(60초 상한)에는 넣을 수 없으므로 **매 회차 게시는 light**, 전체 구조 검사는
    `deep=True`(테스트·정기 심층검증)로 분리한다. light 도 비었거나 잘린 복제본·중복
    레코드·원본과 다른 내용은 그 자리에서 잡는다.
    """
    out = {"level": "deep" if deep else "light", "quick_check": None,
           "foreign_key_check": None, "pages": None, "page_size": None,
           "bytes": None, "file_sha256": None, "integrity_error": None, "tables": None}
    try:
        conn = sqlite3.connect("file:%s?mode=ro" % rep_path, uri=True, timeout=10)
    except sqlite3.Error as exc:
        out["integrity_error"] = "%s: %s" % (type(exc).__name__, str(exc)[:160])
        return out
    try:
        try:
            out["tables"] = int(conn.execute(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table'").fetchone()[0])
        except sqlite3.Error:
            out["tables"] = None
        if deep:
            try:
                out["quick_check"] = conn.execute("PRAGMA quick_check").fetchone()[0]
            except sqlite3.Error as exc:
                out["quick_check"] = "error:%s" % type(exc).__name__
            try:
                out["foreign_key_check"] = len(conn.execute("PRAGMA foreign_key_check").fetchall())
            except sqlite3.Error:
                out["foreign_key_check"] = None
        try:
            out["pages"] = int(conn.execute("PRAGMA page_count").fetchone()[0])
            out["page_size"] = int(conn.execute("PRAGMA page_size").fetchone()[0])
        except sqlite3.Error:
            pass
        try:
            out["journal_mode"] = conn.execute("PRAGMA journal_mode").fetchone()[0]
        except sqlite3.Error:
            out["journal_mode"] = None
        out["fp"] = fingerprint(conn, table)
    finally:
        conn.close()
    try:
        out["bytes"] = rep_path.stat().st_size
        h = hashlib.sha256()
        with open(rep_path, "rb") as fh:
            for chunk in iter(lambda: fh.read(1 << 20), b""):
                h.update(chunk)
        out["file_sha256"] = h.hexdigest()
    except OSError as exc:
        out["integrity_error"] = "%s: %s" % (type(exc).__name__, str(exc)[:160])
    return out


# ─────────────────────────────────────────────────────────── 게시
def _open_source(src):
    """경로면 `mode=ro` 연결(읽기 전용), 연결이면 그대로. (conn, close_needed)"""
    if isinstance(src, sqlite3.Connection):
        return src, False
    conn = sqlite3.connect("file:%s?mode=ro" % src, uri=True, timeout=10)
    return conn, True


def _publish_once(src, dst: Path, table: str, deep: bool) -> tuple[bool, dict]:
    """1회 복제 시도. (성공여부, 증거 dict) — 실패해도 dst 는 건드리지 않는다."""
    ev = {"at": _now_iso(), "table": table, "deep": deep}
    conn, close_needed = _open_source(src)
    tmp = dst.with_name(dst.name + ".building")
    for suf in ("", "-wal", "-shm", "-journal"):
        f = Path(str(tmp) + suf)
        if f.exists():
            try:
                f.unlink()
            except OSError:
                pass
    try:
        return _publish_txn(conn, src, dst, tmp, table, deep, ev)
    except Exception as exc:
        # 원본이 읽히지 않거나 백업 중 오류 — **이전 복제본을 건드리지 않고** hold 로 실패한다.
        ev["defects"] = list(ev.get("defects") or []) + ["exception:%s" % type(exc).__name__,
                                                          str(exc)[:160]]
        return False, ev
    finally:
        for suf in ("", "-wal", "-shm", "-journal"):
            f = Path(str(tmp) + suf)
            if f.exists():
                try:
                    f.unlink()
                except OSError:
                    pass
        if close_needed:
            try:
                conn.close()
            except Exception:
                pass


def _publish_txn(conn, src, dst: Path, tmp: Path, table: str, deep: bool, ev: dict):
    """실제 복제 본문(예외는 호출자가 hold 로 바꾼다)."""
    if conn is not None:   # 임시 파일 정리·연결 종료는 _publish_once 의 finally 가 맡는다.
        # 원본 스냅숏 지문 — BEGIN 으로 읽기 트랜잭션을 잡아 두면 backup 도 같은 시점을 본다.
        try:
            conn.execute("BEGIN")
            tx = True
        except sqlite3.Error:
            tx = False
        try:
            src_fp = fingerprint(conn, table)
            try:
                ev["market_watermarks"] = _market_watermarks(conn, table)
            except sqlite3.Error:
                ev["market_watermarks"] = {}
            t0 = time.monotonic()
            tgt = sqlite3.connect(str(tmp))
            try:
                conn.backup(tgt)
                # WAL 흔적을 남기지 않는다 → -shm 없이 단독 read-only 로 열린다.
                try:
                    tgt.execute("PRAGMA journal_mode=DELETE")
                except sqlite3.Error:
                    pass
            finally:
                tgt.close()
            ev["backup_seconds"] = round(time.monotonic() - t0, 2)
        finally:
            if tx:
                try:
                    conn.rollback()
                except sqlite3.Error:
                    pass
        _fsync_file(tmp)
        checks = _replica_checks(tmp, table, deep=deep)
        rep_fp = checks.get("fp") or {}
        ev.update(source=src_fp, checks=checks, rep=rep_fp)

        defects = []
        if src_fp.get("error"):
            defects.append("source_%s" % src_fp["error"])
        if checks.get("integrity_error"):
            defects.append("replica_open:%s" % checks["integrity_error"])
        if not checks.get("tables"):
            defects.append("no_tables_in_replica")
        if deep:
            if checks.get("quick_check") != "ok":
                defects.append("quick_check=%s" % checks.get("quick_check"))
            if checks.get("foreign_key_check") not in (0, None):
                defects.append("foreign_key_violations=%s" % checks.get("foreign_key_check"))
        if rep_fp.get("duplicate_rows") not in (0, None):
            defects.append("duplicate_rows=%s" % rep_fp.get("duplicate_rows"))
        if not rep_fp.get("rows"):
            defects.append("empty_replica")
        for key in ("rows", "min_ts", "max_ts", "data_hash", "schema_sig"):
            if src_fp.get(key) != rep_fp.get(key):
                defects.append("%s_mismatch(%r!=%r)" % (key, src_fp.get(key), rep_fp.get(key)))
        if checks.get("pages") and checks.get("page_size"):
            want = int(checks["pages"]) * int(checks["page_size"])
            if checks.get("bytes") != want:
                defects.append("bytes=%s!=pages*page=%s" % (checks.get("bytes"), want))
        ev["defects"] = defects
        if defects:
            return False, ev
        # 원자적 게시
        os.replace(tmp, dst)
        try:
            dfd = os.open(str(dst.parent), os.O_RDONLY)
            try:
                os.fsync(dfd)
            finally:
                os.close(dfd)
        except Exception:
            pass
        ev["published"] = True
        return True, ev


# ─────────────────────────────────────────────────────────── 같은 컷오프 비교 (P0-5)
def _ts_epoch(v):
    """ts_utc 표기(ISO 문자열/epoch 정수)를 epoch 초로."""
    if v is None:
        return None
    if isinstance(v, (int, float)):
        return float(v)
    s = str(v).strip()
    try:
        return float(s)
    except ValueError:
        pass
    try:
        dt = datetime.strptime(s[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except ValueError:
        return None


def _guard(conn, deadline):
    """쿼리가 예산을 넘기면 SQLite 가 스스로 중단하게 한다(회차 60초 보호)."""
    if deadline is None:
        return
    def cb():
        return 1 if time.monotonic() > deadline else 0
    try:
        conn.set_progress_handler(cb, 2000)
    except sqlite3.Error:
        pass


def _symbol_max(conn, table: str, sample: int | None = None, cursor: int = 0):
    """종목별 마지막 봉 — PK(market, ts_utc) 로 종목마다 조회한다(302종목 워엄 0.05초).

    콜드 I/O 에서는 302 seek 이 몇 초가 되므로 `sample` 을 주면 회전 표본만 읽는다
    (전체는 10분 정밀 감사가 맡는다). 반환: (맵, 전체 종목 수)
    """
    cols = _table_cols(conn, table)
    sym = _sym_col(cols)
    if not sym or "ts_utc" not in cols:
        return {}, 0
    syms = []
    try:
        fl_cols = _table_cols(conn, "fetch_log")
        fl_sym = _sym_col(fl_cols)
        if fl_sym:
            order = " ORDER BY latest_kst DESC" if "latest_kst" in fl_cols else ""
            syms = [r[0] for r in conn.execute(
                "SELECT %s FROM fetch_log%s" % (fl_sym, order)) if r[0]]
    except sqlite3.Error:
        syms = []
    if not syms:
        try:
            syms = [r[0] for r in conn.execute("SELECT DISTINCT %s FROM %s" % (sym, table)) if r[0]]
        except sqlite3.Error:
            return {}, 0
    total = len(syms)
    if sample and total > sample:
        k = int(cursor) % total
        syms = (syms[k:] + syms[:k])[:sample]
    out = {}
    for s in syms:
        try:
            v = conn.execute("SELECT MAX(ts_utc) FROM %s WHERE %s=?" % (table, sym), (s,)).fetchone()
        except sqlite3.Error:
            continue
        if v and v[0] is not None:
            out[str(s)] = str(v[0])
    return out, total


def _light_fp(conn, table: str, count: bool = False, ts: bool = False):
    """가벼운 지문 — 컷오프 비교용. schema_sig(+선택적 COUNT).

    `ts=True` 는 **쓰지 않는다**: ts_utc 가 PK 의 두 번째 열이라 `MIN/MAX(ts_utc)` 가 인덱스를 못 타고
    전수 스캔(콜드 30초 실측)이 된다. 워터마크는 종목별 MAX 로 만든다.
    """
    cols = _table_cols(conn, table)
    if not cols or "ts_utc" not in cols:
        return {"error": "table_missing"}
    out = {"rows": None, "min_ts": None, "max_ts": None, "schema_sig": None}
    if ts:
        try:
            mn, mx = conn.execute("SELECT MIN(ts_utc), MAX(ts_utc) FROM %s" % table).fetchone()
            out["min_ts"] = (None if mn is None else str(mn))
            out["max_ts"] = (None if mx is None else str(mx))
        except sqlite3.Error:
            pass
    try:
        ddl = conn.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name=?",
                           (table,)).fetchone()
        out["schema_sig"] = hashlib.sha1((ddl[0] or "").encode()).hexdigest()[:12] if ddl else None
    except sqlite3.Error:
        pass
    if count:
        try:
            out["rows"] = int(conn.execute("SELECT COUNT(*) FROM %s" % table).fetchone()[0])
        except sqlite3.Error:
            out["rows"] = None
    return out


def cutoff_compare(src, dst=None, *, table: str = DEFAULT_TABLE, deadline: float | None = None,
                   count_rows: bool | str = "source", symbol_sample: int | None = 8,
                   symbol_cursor: int = 0, replica_rows_hint: int | None = None,
                   max_lag_sec: float = CUTOFF_MAX_LAG_SEC,
                   max_symbol_lag_sec: float = CUTOFF_MAX_SYMBOL_LAG_SEC) -> dict:
    """원본과 복제본을 **같은 컷오프**에서 비교한다.

    기록: watermark(행수·최대시각) · 종목별 최신시각 차이 · 행수 차이 · 최대 지연 · schema_version.
    읽기는 양쪽 모두 `mode=ro`, 원본은 BEGIN 으로 한 시점을 잡는다. 원본이 WAL 이면 읽기 트랜잭션이
    일관된 스냅숏을 준다.
    """
    if isinstance(src, sqlite3.Connection):
        sconn, close_s = src, False
        if dst is None:
            raise ValueError("dst required when src is an open connection")
        dst = Path(dst)
    else:
        sconn, close_s = _open_source(src)
        dst = Path(dst) if dst else replica_path(src)
    out = {"at": _now_iso(), "table": table, "cutoff_kind": "source_read_txn_vs_replica",
           "thresholds": {"max_lag_sec": max_lag_sec, "max_symbol_lag_sec": max_symbol_lag_sec},
           "verdict": "unknown", "seconds": None}
    t0 = time.monotonic()
    rep = None
    tx = False
    try:
        if not dst.exists():
            out.update(verdict="replica_missing", error="replica_missing")
            return out
        _tb = time.monotonic()
        try:
            sconn.execute("BEGIN")
            tx = True
        except sqlite3.Error:
            pass
        steps = {"begin_s": round(time.monotonic() - _tb, 2)}
        _t = time.monotonic()
        _guard(sconn, deadline)
        # ⚠ ts_utc 는 PK 의 **두 번째** 열이라 `SELECT MAX(ts_utc)` 는 인덱스를 못 타고 전수 스캔이 된다
        #   (실측 콜드 30초). 그래서 전역 MIN/MAX 를 쓰지 않고 종목별 최대값으로 워터마크를 만든다.
        src_sym, src_total = _symbol_max(sconn, table, sample=symbol_sample, cursor=symbol_cursor)
        steps["source_symbol_max_s"] = round(time.monotonic() - _t, 2)
        src_rows = None
        if count_rows in (True, "both", "source"):
            try:
                src_rows = int(sconn.execute("SELECT COUNT(*) FROM %s" % table).fetchone()[0])
            except sqlite3.Error:
                src_rows = None
        _t = time.monotonic()
        src_fp = _light_fp(sconn, table, count=False)
        steps["source_fp_s"] = round(time.monotonic() - _t, 2)
        _t = time.monotonic()
        rep = sqlite3.connect("file:%s?mode=ro" % dst, uri=True, timeout=10)
        _guard(rep, deadline)
        steps["replica_open_s"] = round(time.monotonic() - _t, 2)
        _t = time.monotonic()
        rep_sym, rep_total = _symbol_max(rep, table, sample=symbol_sample, cursor=symbol_cursor)
        steps["replica_symbol_max_s"] = round(time.monotonic() - _t, 2)
        # 행수: COUNT(*) 는 인덱스 전수 스캔이다 — 워엄 0.2초지만 콜드 I/O 에서 수십 초가 걸렸다(실측).
        #   회차 경로는 count_rows=False 로 두고, 정확한 행수 차이는 10분 감사(--cutoff-check --count)가 센다.
        rep_fp = _light_fp(rep, table, count=False)
        rep_rows = None
        if count_rows in (True, "both"):
            try:
                rep_rows = int(rep.execute("SELECT COUNT(*) FROM %s" % table).fetchone()[0])
            except sqlite3.Error:
                rep_rows = None
        if rep_rows is None and replica_rows_hint is not None:
            rep_rows = int(replica_rows_hint)
            rep_rows_source = "manifest_tracked"
        else:
            rep_rows_source = "replica_count" if rep_rows is not None else "not_counted"
        # 종목별 지연
        syms = sorted(set(src_sym) | set(rep_sym))
        lags = {}
        equal = 0
        max_sym_lag, max_sym = 0.0, None
        for s in syms:
            a, b = _ts_epoch(src_sym.get(s)), _ts_epoch(rep_sym.get(s))
            if a is None or b is None:
                lags[s] = {"source": src_sym.get(s), "replica": rep_sym.get(s), "lag_sec": None}
                continue
            lag = a - b
            if lag == 0:
                equal += 1
                continue
            lags[s] = {"source": src_sym.get(s), "replica": rep_sym.get(s), "lag_sec": round(lag, 1)}
            if lag > max_sym_lag:
                max_sym_lag, max_sym = lag, s
        sym_src_max = max(src_sym.values()) if src_sym else None
        sym_rep_max = max(rep_sym.values()) if rep_sym else None
        wm_src = _ts_epoch(sym_src_max)
        wm_rep = _ts_epoch(sym_rep_max)
        max_lag = (round(wm_src - wm_rep, 1) if (wm_src is not None and wm_rep is not None) else None)
        rows_delta = ((src_rows - rep_rows) if (src_rows is not None and rep_rows is not None)
                      else None)
        verdict = "ok"
        reasons = []
        if max_lag is not None and max_lag > max_lag_sec:
            verdict = "lag_exceeded"
            reasons.append("watermark_lag_%.0fs>%.0fs" % (max_lag, max_lag_sec))
        if max_sym_lag > max_symbol_lag_sec:
            verdict = "lag_exceeded"
            reasons.append("symbol_lag_%.0fs(%s)>%.0fs" % (max_sym_lag, max_sym, max_symbol_lag_sec))
        if src_fp.get("schema_sig") != rep_fp.get("schema_sig"):
            verdict = "mismatch"
            reasons.append("schema_sig_mismatch")
        if src_rows is not None and rows_delta not in (0, None):
            reasons.append("rows_delta_%s" % rows_delta)
        out.update(
            source={"file": (Path(src).name if isinstance(src, (str, Path)) else "open_connection"),
                    "rows": src_rows, "max_ts": sym_src_max, "max_ts_basis": "symbol_max",
                    "symbols": len(src_sym), "symbols_total": src_total,
                    "schema_sig": src_fp.get("schema_sig")},
            replica={"file": dst.name, "rows": rep_rows, "rows_source": rep_rows_source,
                     "max_ts": sym_rep_max, "max_ts_basis": "symbol_max",
                     "symbols": len(rep_sym), "symbols_total": rep_total,
                     "schema_sig": rep_fp.get("schema_sig")},
            rows_delta=rows_delta,
            watermark_lag_sec=max_lag,
            symbols_compared=len(syms), symbols_max_ts_equal=equal,
            symbols_lagging=len(lags), max_symbol_lag_sec=round(max_sym_lag, 1),
            max_symbol_lag_market=max_sym,
            symbol_lags=dict(sorted(lags.items(), key=lambda kv: -(kv[1].get("lag_sec") or 0))[:10]),
            schema_version=SCHEMA_VERSION,
            schema_version_equal=(src_fp.get("schema_sig") == rep_fp.get("schema_sig")),
            reasons=reasons, verdict=verdict, steps=steps,
        )
        steps["tail_s"] = round(time.monotonic() - t0, 2)
    except Exception as exc:
        out.update(verdict="error", error="%s: %s" % (type(exc).__name__, str(exc)[:160]))
    finally:
        if tx:
            try:
                sconn.rollback()
            except sqlite3.Error:
                pass
        try:
            if rep is not None:
                rep.close()
        except Exception:
            pass
        if close_s:
            try:
                sconn.close()
            except Exception:
                pass
        out["seconds"] = round(time.monotonic() - t0, 2)
    return out


def cutoff_gate(cut: dict, *, max_lag_sec: float = CUTOFF_MAX_LAG_SEC,
                max_symbol_lag_sec: float = CUTOFF_MAX_SYMBOL_LAG_SEC) -> dict:
    """컷오프 비교 결과 → 신호 평가 게이트. 지연 초과면 복제본 사용 중지(원본 폴백)와 근거를 남긴다."""
    lag = cut.get("watermark_lag_sec")
    sym_lag = cut.get("max_symbol_lag_sec") or 0
    verdict = cut.get("verdict")
    if verdict in ("error", "replica_missing"):
        return dict(state="unknown", reason=("%s:%s" % (verdict, cut.get("error"))),
                    signal_evaluation="continue_replica",
                    evidence=dict(verdict=verdict, error=cut.get("error"), at=cut.get("at")),
                    thresholds=dict(max_lag_sec=max_lag_sec, max_symbol_lag_sec=max_symbol_lag_sec))
    pause = (verdict in ("lag_exceeded", "mismatch")
             or (lag is not None and lag > max_lag_sec)
             or sym_lag > max_symbol_lag_sec)
    reason = None
    if pause:
        reason = ("mismatch" if verdict == "mismatch" else
                  ("watermark_lag_%.0fs>%.0fs" % (lag, max_lag_sec) if (lag or 0) > max_lag_sec else
                   "symbol_lag_%.0fs>%.0fs" % (sym_lag, max_symbol_lag_sec)))
    return dict(state=("pause" if pause else "open"), reason=reason,
                signal_evaluation=("fallback_source" if pause else "continue_replica"),
                evidence=dict(verdict=verdict, watermark_lag_sec=lag,
                              max_symbol_lag_sec=sym_lag, max_symbol_lag_market=cut.get("max_symbol_lag_market"),
                              rows_delta=cut.get("rows_delta"), rows_counted=cut.get("source", {}).get("rows") is not None,
                              schema_version_equal=cut.get("schema_version_equal"),
                              at=cut.get("at")),
                thresholds=dict(max_lag_sec=max_lag_sec, max_symbol_lag_sec=max_symbol_lag_sec))


def publish(src, dst=None, *, table: str = DEFAULT_TABLE, attempts: int = MAX_ATTEMPTS,
            deep: bool = False, budget_s: float | None = None, quiet: bool = True) -> dict:
    """일관 복제본을 원자적으로 게시하고 manifest 를 남긴다. 반환: manifest dict.

    `src` 는 경로 또는 이미 열린 `sqlite3.Connection`(수집기 자기 연결) 이다.
    `budget_s` 가 주어지면 그 시간을 넘길 것 같으면 게시를 미룬다(`status="deferred"`) —
    5분 회차의 60초 상한을 넘기지 않기 위한 안전장치다.
    `deep=True` 면 quick_check·foreign_key_check 까지 돌린다(느림 → 테스트/심층검증용).
    """
    if isinstance(src, sqlite3.Connection):
        src_path = None
    else:
        src_path = Path(src)
        if not src_path.exists():
            raise FileNotFoundError(str(src_path))
    dst = Path(dst) if dst else replica_path(src_path)
    base_name = (dst.name[:-len(REPLICA_SUFFIX)] + ".db" if dst.name.endswith(REPLICA_SUFFIX)
                 else dst.name)
    man_path = manifest_path(dst.parent / base_name)
    dst.parent.mkdir(parents=True, exist_ok=True)
    t_start = time.monotonic()
    attempts_used = 0
    last_ev: dict = {}
    for i in range(max(1, attempts)):
        attempts_used = i + 1
        if budget_s is not None and (time.monotonic() - t_start) > budget_s:
            break
        ok, ev = _publish_once(src, dst, table, deep)
        last_ev = ev
        if ok:
            break
        if not quiet:
            print("[wal_replica] attempt %d defect: %s" % (attempts_used, ev.get("defects")),
                  file=sys.stderr)
        time.sleep(0.4 * (i + 1))
    published = bool(last_ev.get("published"))
    checks = last_ev.get("checks") or {}
    src_bytes = None
    if src_path is not None:
        try:
            src_bytes = src_path.stat().st_size
        except OSError:
            src_bytes = None
    # P0-5: 게시 직후 같은 컷오프 비교 — 지연·행수·schema 를 manifest 에 남긴다.
    cut = None
    gate = None
    if published and src_path is not None:
        try:
            cut = cutoff_compare(src_path, dst, table=table, count_rows=False, symbol_sample=None,
                                 deadline=(t_start + (budget_s or 20.0) * 1.5))
            gate = cutoff_gate(cut)
        except Exception as exc:
            cut = {"verdict": "error", "error": "%s: %s" % (type(exc).__name__, str(exc)[:120]),
                   "at": _now_iso()}
            gate = cutoff_gate(cut)
    man = {
        "schema": SCHEMA_VERSION,
        "kind": "sqlite_online_backup_replica",
        "generated_at": _now_iso(),
        "status": ("ok" if published else ("deferred" if not last_ev else "hold")),
        "seed": {"kind": "full_backup", "generated_at": _now_iso(),
                 "identity": (_file_identity(src_path) if src_path else None),
                 "source_bytes": src_bytes,
                 "rows": (last_ev.get("source") or {}).get("rows")},
        "source": {"file": (src_path.name if src_path else "open_connection"),
                   "bytes": src_bytes},
        "replica": {"file": dst.name, "bytes": checks.get("bytes"),
                    "page_count": checks.get("pages"), "page_size": checks.get("page_size"),
                    "file_sha256": checks.get("file_sha256")},
        "watermark": last_ev.get("source") or {},
        "market_watermarks": last_ev.get("market_watermarks") or {},
        "checks": {"level": ("deep" if deep else "light"),
                   "quick_check": checks.get("quick_check"),
                   "foreign_key_check": checks.get("foreign_key_check"),
                   "duplicate_rows": (checks.get("fp") or {}).get("duplicate_rows"),
                   "data_hash_equal": (last_ev.get("source") or {}).get("data_hash")
                   == (checks.get("fp") or {}).get("data_hash"),
                   "bytes_equal_pages": (bool(checks.get("pages")) and bool(checks.get("bytes"))
                                         and checks["bytes"] == checks["pages"] * checks["page_size"]),
                   "schema_sig_equal": (last_ev.get("source") or {}).get("schema_sig")
                   == (checks.get("fp") or {}).get("schema_sig")},
        "attempts": attempts_used,
        "seconds": round(time.monotonic() - t_start, 2),
        "defects": last_ev.get("defects") or [],
        "backup_seconds": last_ev.get("backup_seconds"),
        "journal_mode": checks.get("journal_mode"),
        "cutoff": cut,
        "cutoff_gate": gate,
        "publisher": {"pid": os.getpid()},
        "note": ("SQLite Connection.backup() 단일 시점 스냅숏. 실패 시 이전 복제본 유지(hold). "
                 "원본 경로·비밀 없음."),
    }
    if not published:
        # 이전 복제본과 그 manifest(ok)는 그대로 둔다 — 독자는 계속 이전 복제본을 쓴다.
        # 실패 사실은 별도 hold 파일에 남긴다(운영 로그·테스트가 이것을 본다).
        hold_path = man_path.with_name(man_path.name.replace(".replica.json",
                                                             ".replica.hold.json"))
        man["previous_manifest"] = "kept" if man_path.exists() else "none"
        _write_atomic(hold_path, (json.dumps(man, ensure_ascii=False, indent=1) + "\n").encode())
        man["hold_file"] = hold_path.name
        return man
    _write_atomic(man_path, (json.dumps(man, ensure_ascii=False, indent=1) + "\n").encode())
    return man


# ─────────────────────────────────────────────────────────── 읽기 선택
# ─────────────────────────────────────────────────────────── 증분 체크포인트 동기화
SYNC_SUPPORTED_TABLES = ("candles_1m", "fetch_log", "bar_receipts")


def _market_list(conn, table: str = DEFAULT_TABLE) -> list[str]:
    """감시 종목 목록 — fetch_log(종목 1행)가 있으면 그것을 쓴다(DISTINCT 스캔은 비싸다)."""
    try:
        fl_cols = _table_cols(conn, "fetch_log")
        fl_sym = _sym_col(fl_cols)
        if fl_sym:
            rows = [r[0] for r in conn.execute("SELECT %s FROM fetch_log" % fl_sym)
                    if r and r[0]]
            if rows:
                return sorted(set(rows))
    except sqlite3.Error:
        pass
    cols = _table_cols(conn, table)
    sym = _sym_col(cols)
    if not sym:
        return []
    try:
        return sorted({r[0] for r in conn.execute("SELECT DISTINCT %s FROM %s" % (sym, table))
                       if r and r[0]})
    except sqlite3.Error:
        return []


def _market_watermarks(conn, table: str = DEFAULT_TABLE) -> dict:
    """종목별 마지막 봉(ts_utc) — 씨앗 시점의 기준값. 이후 회차는 manifest 값을 이어 쓴다."""
    cols = _table_cols(conn, table)
    sym = _sym_col(cols)
    if not sym:
        return {}
    try:
        rows = conn.execute("SELECT %s, MAX(ts_utc) FROM %s GROUP BY %s" % (sym, table, sym)).fetchall()
        return {str(r[0]): str(r[1]) for r in rows if r[0] is not None}
    except sqlite3.Error:
        return {}


def sync(src, dst=None, *, table: str = DEFAULT_TABLE, overlap_min: int = 15,
         budget_s: float | None = None, verify: str = "none", quiet: bool = True) -> dict:
    """이미 게시된 복제본을 **트랜잭션 단위로 증분 갱신**한다(5분 회차용 경량 경로).

    왜 전체 backup 을 매회 하지 않는가: 이 환경의 242MB 복사는 한가할 때 4초지만 수집기 자신의
    쓰기·동시 IO 와 겹치면 47~100초까지 걸렸다(실측). 5분 회차 60초 상한에서 매번 전체 복사는
    불가능하다. 그래서 전체 backup 은 **씨앗(seed)·재구축**에만 쓰고, 매 회차는 바뀐 구간만 옮긴다.

    · 수집기는 `INSERT OR IGNORE` 로만 봉을 적재한다(기존 행을 고치지 않는다) → 종목별 마지막 봉
      이후(overlap 포함)만 복사하면 내용이 같다. `fetch_log` 는 매회 전량(종목 1행씩)이다.
      겹침(overlap)은 늦게 도착·백필되는 봉만 덮으면 되므로 기본 15분이다. 120분으로 두면 매 회차
      302종목×120봉을 다시 읽어 회차 예산을 잡아먹었다(22:04 회차 60종목/2초 실측).
    · 시작점은 manifest 의 `market_watermarks`(씨앗 시점 GROUP BY)를 쓰고, 복제본을 다시 읽지 않는다.
    · 각 쓰기는 SQLite 트랜잭션(60종목 단위 commit)이라 독자는 **완결된 상태만** 본다.
    · `budget_s` 를 넘기면 남은 종목은 다음 회차로 넘긴다(회전 커서). 60초 상한 보호.
    · `verify`: none(회차 기본 — 복제본을 읽지 않는다) | sample(회전 6종목 비교) | full(전종목+지문).
      복제본의 콜드 페이지 읽기는 종목당 수십 ms~초라 회차 경로에서는 읽지 않는다. 검증은
      sample/full(정기·테스트)과 `--publish --deep`(씨앗/재구축)이 맡는다.
    반환: manifest dict (`status`: ok | hold | needs_seed).
    """
    if isinstance(src, sqlite3.Connection):
        src_path = None
    else:
        src_path = Path(src)
    dst = Path(dst) if dst else replica_path(src_path)
    base_name = (dst.name[:-len(REPLICA_SUFFIX)] + ".db" if dst.name.endswith(REPLICA_SUFFIX)
                 else dst.name)
    man_path = manifest_path(dst.parent / base_name)
    t0 = time.monotonic()
    prev = read_manifest(dst.parent / base_name) or {}
    if not dst.exists():
        man = {"schema": SCHEMA_VERSION, "kind": "sqlite_incremental_replica",
               "generated_at": _now_iso(), "status": "needs_seed",
               "source": {"file": (src_path.name if src_path else "open_connection")},
               "note": "복제본이 없어 증분 동기화할 수 없다 — 전체 backup(--publish)으로 씨앗을 만든다.",
               "seconds": round(time.monotonic() - t0, 2)}
        _write_atomic(man_path, (json.dumps(man, ensure_ascii=False, indent=1) + "\n").encode())
        return man

    sconn, close_needed = _open_source(src)
    rep = sqlite3.connect(str(dst), timeout=20)
    rep.execute("PRAGMA busy_timeout=20000")
    rep.execute("PRAGMA synchronous=NORMAL")
    inserted = 0
    copied_markets = 0
    prev_rows = int((prev.get("watermark") or {}).get("rows") or 0)
    watermarks = dict(prev.get("market_watermarks") or {})
    cursor = int(((prev.get("checks") or {}).get("sample_cursor")) or 0)
    copy_cursor = int(((prev.get("checks") or {}).get("copy_cursor")) or 0)
    dbg = bool(os.environ.get("WAL_REPLICA_DEBUG"))
    count_bad, ts_bad = [], []
    page_bad = None
    markets: list[str] = []
    fp_rep = None
    wm_max = None
    try:
        markets = _market_list(sconn, table)
        cols = _table_cols(sconn, table)
        sym = _sym_col(cols)
        # ── 97차 0031 후속: 분할·교체 뒤에 남은 **낡은 복제본**에 계속 증분하지 않는다.
        #   원본에 없는 옛 행을 가진 복제본은 INSERT OR IGNORE 로는 절대 고쳐지지 않고
        #   커지기만 한다(2026-11-28: 379MB/254만행 vs 원본 197MB/97.7만행). 감지하면 status 를
        #   needs_reseed 로 내리고 쓰기를 생략한다 — resolve_reader 가 그것을 거부해 독자는 원본으로 간다.
        stale = _staleness(src_path, dst, prev)
        if not stale and markets and sym:
            sample = (markets[copy_cursor:] + markets[:copy_cursor])[:4]
            for m in sample:
                try:
                    a_min = sconn.execute("SELECT MIN(ts_utc) FROM %s WHERE %s=?" % (table, sym),
                                          (m,)).fetchone()[0]
                    b_min = rep.execute("SELECT MIN(ts_utc) FROM %s WHERE %s=?" % (table, sym),
                                        (m,)).fetchone()[0]
                except sqlite3.Error:
                    continue
                ae, be = _ts_epoch(a_min), _ts_epoch(b_min)
                if ae is not None and be is not None and be < ae:
                    stale.append("replica_has_older_rows(%s: replica %s < source %s)"
                                 % (m, b_min, a_min))
                    break
        if stale:
            man = {"schema": SCHEMA_VERSION, "kind": "sqlite_incremental_replica",
                   "generated_at": _now_iso(), "status": "needs_reseed",
                   "reason": "; ".join(stale),
                   "evidence": {"source_identity": _file_identity(src_path),
                                "replica_identity": _file_identity(dst),
                                "seed": (prev.get("seed") or {}),
                                "replica_watermark": prev.get("watermark"),
                                "size_tolerance_bytes": _size_tol((_file_identity(src_path) or {}).get("bytes"),
                                                                  src_path)},
                   "source": {"file": (src_path.name if src_path else "open_connection")},
                   "replica": {"file": dst.name, "bytes": (dst.stat().st_size if dst.exists() else None)},
                   "seed": (prev.get("seed") or {}),
                   "defects": ["needs_reseed"],
                   "seconds": round(time.monotonic() - t0, 2),
                   "note": ("원본과 다른 데이터다(분할·교체·옛 행) — 증분 복사를 중단했다. "
                            "`wal_replica.py --publish <원본> --budget-s N` 으로 다시 씨앗해야 한다. "
                            "그때까지 읽기 소비자는 원본 DB 로 폴백한다(resolve_reader 가 거부).")}
            _write_atomic(man_path, (json.dumps(man, ensure_ascii=False, indent=1) + "\n").encode())
            if not quiet:
                print("[wal_replica.sync] needs_reseed: %s" % stale, file=sys.stderr)
            return man
        col_sql = ", ".join(cols)
        ph = ",".join("?" * len(cols))
        ins = "INSERT OR IGNORE INTO %s (%s) VALUES (%s)" % (table, col_sql, ph)
        if not watermarks and markets:
            # 씨앗(backup) 때 watermark 를 못 남긴 경우의 1회 복구 — 원본에서 계산한다(원본은 캐시가 따뜻하다).
            watermarks = _market_watermarks(sconn, table)
        ordered = (markets[copy_cursor:] + markets[:copy_cursor]) if markets else []
        for i, m in enumerate(ordered):
            if budget_s is not None and (time.monotonic() - t0) > budget_s:
                break
            mark = watermarks.get(m)
            since = None
            if mark:
                if isinstance(mark, str):
                    try:
                        dt = datetime.strptime(mark[:19], "%Y-%m-%dT%H:%M:%S")
                    except ValueError:
                        dt = None
                    if dt is not None:
                        since = (dt - timedelta(minutes=overlap_min)).strftime("%Y-%m-%dT%H:%M:%S")
                else:
                    since = int(mark) - overlap_min * 60
            q = "SELECT %s FROM %s WHERE %s = ?" % (col_sql, table, sym)
            args = [m]
            if since is not None:
                q += " AND ts_utc >= ?"
                args.append(since)
            rows = sconn.execute(q, args).fetchall()
            if rows:
                before = rep.total_changes
                rep.executemany(ins, rows)
                inserted += rep.total_changes - before
                ts_i = cols.index("ts_utc")
                watermarks[m] = str(max(str(r[ts_i]) for r in rows))
            copied_markets += 1
            if (i + 1) % 60 == 0:
                rep.commit()
                if dbg:
                    print("[sync] copied %d markets %.2fs" % (i + 1, time.monotonic() - t0),
                          file=sys.stderr)
        rep.commit()
        # fetch_log 는 종목 1행씩이라 매회 전량 교체(수집기의 최신 status 가 곧 진실이다).
        try:
            fcols = _table_cols(sconn, "fetch_log")
            if fcols and _table_cols(rep, "fetch_log"):
                fsql = "INSERT OR REPLACE INTO fetch_log (%s) VALUES (%s)" % (
                    ", ".join(fcols), ",".join("?" * len(fcols)))
                frows = sconn.execute("SELECT %s FROM fetch_log" % ", ".join(fcols)).fetchall()
                rep.executemany(fsql, frows)
                rep.commit()
        except sqlite3.Error:
            pass
        # bar_receipts 도 함께 증분 동기화한다(누락 시 P1·P2 Shadow 가 replica 폴백에서 receipts_cover_low 로 멈춤).
        try:
            bcols = _table_cols(sconn, "bar_receipts")
            if bcols and _table_cols(rep, "bar_receipts") and "bar_ts" in bcols:
                rep_bmax = rep.execute("SELECT COALESCE(MAX(bar_ts), 0) FROM bar_receipts").fetchone()[0] or 0
                since_bts = max(0, int(rep_bmax) - int(overlap_min) * 60)
                bsql = "INSERT OR IGNORE INTO bar_receipts (%s) VALUES (%s)" % (
                    ", ".join(bcols), ",".join("?" * len(bcols)))
                brows = sconn.execute(
                    "SELECT %s FROM bar_receipts WHERE bar_ts >= ?" % ", ".join(bcols),
                    (since_bts,),
                ).fetchall()
                if brows:
                    rep.executemany(bsql, brows)
                    rep.commit()
        except sqlite3.Error:
            pass
        if dbg:
            print("[sync] copy done %.2fs inserted=%d" % (time.monotonic() - t0, inserted),
                  file=sys.stderr)
        # 검증 — verify=none 이면 복제본을 읽지 않는다(회차 경로). sample/full 만 읽는다.
        sample = [] if verify == "none" else (
            markets if verify == "full" else ((markets[cursor:] + markets[:cursor])[:6]
                                              if markets else []))
        for m in sample:
            if budget_s is not None and (time.monotonic() - t0) > budget_s * 2.5:
                break
            try:
                a_ts = sconn.execute("SELECT MAX(ts_utc) FROM %s WHERE %s = ?" % (table, sym),
                                     (m,)).fetchone()[0]
                b_ts = rep.execute("SELECT MAX(ts_utc) FROM %s WHERE %s = ?" % (table, sym),
                                   (m,)).fetchone()[0]
                a_n = sconn.execute("SELECT COUNT(*) FROM %s WHERE %s = ?" % (table, sym),
                                    (m,)).fetchone()[0]
                b_n = rep.execute("SELECT COUNT(*) FROM %s WHERE %s = ?" % (table, sym),
                                  (m,)).fetchone()[0]
            except sqlite3.Error:
                continue
            if str(a_ts) != str(b_ts):
                ts_bad.append({"market": m, "source": str(a_ts), "replica": str(b_ts)})
            if int(a_n) != int(b_n):
                count_bad.append({"market": m, "source": int(a_n), "replica": int(b_n)})
        # 불일치 종목은 그 종목만 전량 재복사(과거 시각 백필분 포함)로 스스로 고친다.
        repaired = []
        for item in list(count_bad):
            m = item["market"]
            try:
                rep.execute("DELETE FROM %s WHERE %s = ?" % (table, sym), (m,))
                rows = sconn.execute("SELECT %s FROM %s WHERE %s = ?" % (col_sql, table, sym),
                                     (m,)).fetchall()
                if rows:
                    rep.executemany(ins, rows)
                rep.commit()
                after = rep.execute("SELECT COUNT(*) FROM %s WHERE %s = ?" % (table, sym),
                                    (m,)).fetchone()[0]
                want = sconn.execute("SELECT COUNT(*) FROM %s WHERE %s = ?" % (table, sym),
                                     (m,)).fetchone()[0]
                if int(after) == int(want):
                    repaired.append(m)
            except sqlite3.Error:
                try:
                    rep.rollback()
                except sqlite3.Error:
                    pass
        if repaired:
            count_bad = [b for b in count_bad if b["market"] not in repaired]
        if verify == "full":
            fp_rep = fingerprint(rep, table)
            try:
                wm_max = str(rep.execute("SELECT MAX(ts_utc) FROM %s" % table).fetchone()[0])
            except sqlite3.Error:
                wm_max = None
        else:
            wm_max = max(watermarks.values()) if watermarks else None
        try:
            pag = (int(rep.execute("PRAGMA page_count").fetchone()[0]),
                   int(rep.execute("PRAGMA page_size").fetchone()[0]))
            rep_bytes = pag[0] * pag[1]
            actual_bytes = dst.stat().st_size
            if rep_bytes != actual_bytes:
                page_bad = "bytes=%s!=pages*page=%s" % (actual_bytes, rep_bytes)
            else:
                page_bad = None
        except (sqlite3.Error, OSError) as exc:
            page_bad = "%s:%s" % (type(exc).__name__, str(exc)[:80])
        if dbg:
            print("[sync] verify done %.2fs" % (time.monotonic() - t0), file=sys.stderr)
    finally:
        try:
            rep.close()
        except Exception:
            pass
        if close_needed:
            try:
                sconn.close()
            except Exception:
                pass
    defects = []
    if count_bad:
        defects.append("row_count_mismatch(%d markets)" % len(count_bad))
    if ts_bad:
        defects.append("max_ts_mismatch(%d markets)" % len(ts_bad))
    if not markets:
        defects.append("no_markets")
    if int((fp_rep or {}).get("duplicate_rows") or 0) > 0:
        defects.append("duplicate_rows")
    if page_bad:
        defects.append("page_byte_mismatch(%s)" % page_bad)
    total = (int((fp_rep or {}).get("rows")) if fp_rep else (prev_rows + inserted))
    # P0-5: 매 회차 원본-복제본을 같은 컷오프에서 비교한다(행수·워터마크·종목별 최신시각·schema).
    #   예산을 넘길 것 같으면 쿼리 자체를 중단핸들러로 끊고 verdict=error 로 남긴다(게이트는 unknown).
    cut = None
    gate = None
    if src_path is not None:
        try:
            # 회차 경로: 전역 COUNT(*) 는 이 디스크에서 콜드 12초(실측) → 세지 않는다.
            #   정확한 행수 차이는 정밀 감사(--cutoff-check --count, ops/검증 회차)가 재고,
            #   manifest 는 그 값을 나이와 함께 인용한다(rows_delta_from_audit).
            cut = cutoff_compare(src_path, dst, table=table, count_rows=False,
                                 replica_rows_hint=None,
                                 deadline=(t0 + max(0.5, (budget_s or 12.0) - 0.3)))
            audit = read_cutoff_audit(dst)
            if audit:
                cut["rows_delta_from_audit"] = (audit.get("cutoff") or {}).get("rows_delta")
                cut["rows_delta_audit_at"] = (audit.get("cutoff") or {}).get("at")
                try:
                    cut["rows_delta_audit_age_s"] = round(
                        time.time() - float(audit.get("_mtime") or 0), 1)
                except Exception:
                    pass
            gate = cutoff_gate(cut)
        except Exception as exc:
            cut = {"verdict": "error", "error": "%s: %s" % (type(exc).__name__, str(exc)[:120]),
                   "at": _now_iso()}
            gate = cutoff_gate(cut)
    man = {
        "schema": SCHEMA_VERSION,
        "kind": "sqlite_incremental_replica",
        "generated_at": _now_iso(),
        "status": "hold" if defects else "ok",
        "source": {"file": (src_path.name if src_path else "open_connection")},
        "replica": {"file": dst.name, "bytes": (dst.stat().st_size if dst.exists() else None),
                    "journal_mode": "delete"},
        "watermark": {"table": table, "rows": total, "max_ts": wm_max,
                      "data_hash": (fp_rep or {}).get("data_hash"),
                      "duplicate_rows": (fp_rep or {}).get("duplicate_rows")},
        "cutoff": cut,
        "cutoff_gate": gate,
        "checks": {"level": ("incremental_full" if verify == "full" else "incremental"),
                   "markets": len(markets), "markets_copied": copied_markets,
                   "count_checked": len(sample), "count_mismatches": count_bad[:5],
                   "max_ts_mismatches": ts_bad[:5], "rows_inserted": inserted,
                   "overlap_min": overlap_min,
                   "sample_cursor": ((cursor + len(sample)) % len(markets)) if markets else 0,
                   "copy_cursor": ((copy_cursor + copied_markets) % len(markets)) if markets else 0,
                   "repaired_markets": repaired[:5], "repaired_count": len(repaired)},
        "seed": {"kind": (prev.get("seed") or {}).get("kind") or "incremental_seed_marker",
                 "generated_at": (prev.get("seed") or {}).get("generated_at") or prev.get("generated_at"),
                 "identity": ((prev.get("seed") or {}).get("identity")
                              or (_file_identity(src_path) if src_path else None)),
                 "source_bytes": ((prev.get("seed") or {}).get("source_bytes")
                                  or (_file_identity(src_path).get("bytes") if src_path else None))},
        "market_watermarks": watermarks,
        "defects": defects,
        "seconds": round(time.monotonic() - t0, 2),
        "note": ("수집기 자신의 트랜잭션으로 증분 동기화(INSERT OR IGNORE). 독자는 완결된 상태만 본다. "
                 "전체 구조 검사는 --publish --deep(씨앗/재구축) 경로가 맡는다."),
    }
    _write_atomic(man_path, (json.dumps(man, ensure_ascii=False, indent=1) + "\n").encode())
    if defects and not quiet:
        print("[wal_replica.sync] defects: %s" % defects, file=sys.stderr)
    return man


AUDIT_SUFFIX = ".replica_cutoff.json"


def audit_path(db_path) -> Path:
    db_path = Path(db_path)
    return db_path.with_name(db_path.stem + AUDIT_SUFFIX)


def read_cutoff_audit(db_path_or_dst) -> dict | None:
    """10분 정밀 감사 결과(정확 행수 포함) — 회차 manifest 가 이 값을 인용해 근거로 삼는다."""
    p = Path(db_path_or_dst)
    cand = [p] if p.name.endswith(AUDIT_SUFFIX) else []
    base = p.name[:-len(REPLICA_SUFFIX)] + ".db" if p.name.endswith(REPLICA_SUFFIX) else p.name
    cand.append(p.parent / (Path(base).stem + AUDIT_SUFFIX))
    for c in cand:
        try:
            d = json.loads(c.read_text(encoding="utf-8"))
            d["_mtime"] = c.stat().st_mtime
            return d
        except Exception:
            continue
    return None


def write_cutoff_audit(db_path, cut: dict, gate: dict) -> Path:
    p = audit_path(db_path)
    p.parent.mkdir(parents=True, exist_ok=True)
    _write_atomic(p, (json.dumps(dict(cutoff=cut, gate=gate), ensure_ascii=False, indent=1)
                      + "\n").encode())
    return p


def read_manifest(db_path) -> dict | None:
    try:
        return json.loads(manifest_path(db_path).read_text(encoding="utf-8"))
    except Exception:
        return None


def resolve_reader(db_path, *, max_age_s: float = 900.0, allow_source: bool = True,
                   now: float | None = None, honor_gate: bool = True) -> tuple[Path, dict]:
    """읽기 전용 소비자가 쓸 경로를 고른다. 완성된 복제본만 후보가 된다.

    조건: manifest.status == ok, 복제본 존재, 크기 일치, 나이 <= max_age_s, 워터마크 행수 > 0.
    P0-5: `cutoff_gate.state == "pause"`(지연 초과·schema 불일치)면 복제본을 포기하고 원본으로
    폴백한다 — 이유와 근거를 info 에 실어 소비자(채점 상태·대시보드)가 그대로 보여줄 수 있게 한다.
    어긋나면 원본 DB(기존 동작)로 폴백한다 — 복제본 때문에 지금보다 나빠지지 않게.
    """
    db_path = Path(db_path)
    rep = replica_path(db_path)
    info = {"db": db_path.name, "replica": rep.name, "used": "source", "reason": None,
            "watermark": None, "manifest_at": None, "age_s": None, "gate": None}
    man = read_manifest(db_path)
    if not man:
        info["reason"] = "manifest_missing"
    elif man.get("status") != "ok":
        info["reason"] = "manifest_status_%s" % man.get("status")
    elif honor_gate and (man.get("cutoff_gate") or {}).get("state") == "pause":
        gate = man.get("cutoff_gate") or {}
        info["gate"] = gate
        info["reason"] = "cutoff_gate_pause(%s)" % (gate.get("reason") or "lag")
    elif not rep.exists():
        info["reason"] = "replica_missing"
    elif Path(str(rep) + "-journal").exists():
        # 쓰기가 중간에 끊긴 흔적(hot journal) — 읽기 전용 소비자는 rollback 을 못 하므로 쓰지 않는다.
        info["reason"] = "hot_journal"
    else:
        try:
            size = rep.stat().st_size
            want = (man.get("replica") or {}).get("bytes")
            age = (now if now is not None else time.time()) - rep.stat().st_mtime
            info["age_s"] = round(age, 1)
            info["manifest_at"] = man.get("generated_at")
            info["watermark"] = (man.get("watermark") or {}).get("max_ts")
            # 97차 0031 후속: 파일 크기·씨앗 신원으로 **옛 스냅숏**을 싸게 걸러낸다.
            #   manifest 는 size 일치·status=ok 여도, 복제본이 원본보다 크거나(원본에 없는 옛 행)
            #   원본이 씨앗 뒤 교체·분할됐으면 이 복제본은 원본의 사본이 아니다 → 원본으로 폴백.
            try:
                src_bytes = db_path.stat().st_size
            except OSError:
                src_bytes = None
            seed_id = ((man.get("seed") or {}).get("identity") or {})
            src_id = _file_identity(db_path)
            tol = _size_tol(src_bytes, db_path)
            info["source_bytes"] = src_bytes
            info["size_tolerance_bytes"] = tol
            if want and int(want) != int(size):
                info["reason"] = "size_mismatch(%s!=%s)" % (size, want)
            elif src_bytes and size > src_bytes + tol:
                info["reason"] = "replica_larger_than_source(%d>%d+tol%d)" % (size, src_bytes, tol)
            elif seed_id.get("inode") and (src_id.get("inode") != seed_id.get("inode")
                                           or src_id.get("device") != seed_id.get("device")):
                info["reason"] = "source_replaced_since_seed(inode %s→%s)" % (
                    seed_id.get("inode"), src_id.get("inode"))
            elif seed_id.get("bytes") and src_bytes and src_bytes < int(seed_id["bytes"]) - tol:
                info["reason"] = "source_shrank_since_seed(%d→%d)" % (seed_id["bytes"], src_bytes)
            elif max_age_s and age > max_age_s:
                info["reason"] = "stale(%.0fs>%.0fs)" % (age, max_age_s)
            elif not (man.get("watermark") or {}).get("rows"):
                info["reason"] = "empty_watermark"
            else:
                info["used"] = "replica"
                info["reason"] = "ok"
                info["gate"] = man.get("cutoff_gate")
                return rep, info
        except OSError as exc:
            info["reason"] = "stat_error:%s" % type(exc).__name__
    if not allow_source:
        raise FileNotFoundError("no usable replica for %s (%s)" % (db_path.name, info["reason"]))
    return db_path, info


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="WAL online-backup replica publisher/resolver")
    ap.add_argument("--publish", metavar="DB", help="복제본을 만들 원본 DB 경로")
    ap.add_argument("--dst", default=None, help="복제본 경로(기본: <db>.replica.db)")
    ap.add_argument("--resolve", metavar="DB", help="읽기 소비자가 쓸 경로를 출력")
    ap.add_argument("--status", metavar="DB", help="manifest 상태를 JSON 으로 출력")
    ap.add_argument("--sync", metavar="DB", help="게시된 복제본을 증분 동기화(5분 회차용)")
    ap.add_argument("--cutoff-check", metavar="DB", help="원본-복제본 같은 컷오프 비교만 수행(P0-5)")
    ap.add_argument("--count", action="store_true", help="--cutoff-check 에서 정확한 행수(COUNT) 포함")
    ap.add_argument("--out", action="store_true", help="--cutoff-check 결과를 10분 감사 파일로 기록")
    ap.add_argument("--max-lag", type=float, default=CUTOFF_MAX_LAG_SEC)
    ap.add_argument("--max-symbol-lag", type=float, default=CUTOFF_MAX_SYMBOL_LAG_SEC)
    ap.add_argument("--table", default=DEFAULT_TABLE)
    ap.add_argument("--max-age", type=float, default=900.0)
    ap.add_argument("--budget-s", type=float, default=None)
    ap.add_argument("--attempts", type=int, default=MAX_ATTEMPTS)
    ap.add_argument("--deep", action="store_true", help="quick_check·foreign_key_check 포함(느림)")
    ap.add_argument("--verify", default="none", choices=("none", "sample", "full"),
                    help="--sync 검증 범위(full 은 전종목 행수 + 지문, 느림)")
    ap.add_argument("--quiet", action="store_true")
    a = ap.parse_args(argv)
    if a.publish:
        man = publish(a.publish, a.dst, table=a.table, attempts=a.attempts,
                      deep=a.deep, budget_s=a.budget_s, quiet=a.quiet)
        print(json.dumps(man, ensure_ascii=False, indent=1))
        return 0 if man["status"] == "ok" else 2
    if a.sync:
        man = sync(a.sync, a.dst, table=a.table, budget_s=a.budget_s, verify=a.verify,
                   quiet=a.quiet)
        print(json.dumps(man, ensure_ascii=False, indent=1))
        return 0 if man.get("status") == "ok" else 2
    if a.resolve:
        path, info = resolve_reader(a.resolve, max_age_s=a.max_age)
        print(str(path))
        if not a.quiet:
            print(json.dumps(info, ensure_ascii=False), file=sys.stderr)
        return 0
    if a.cutoff_check:
        cut = cutoff_compare(a.cutoff_check, a.dst, table=a.table,
                             count_rows=("both" if a.count else "source"),
                             symbol_sample=(None if a.count else 8),
                             max_lag_sec=a.max_lag, max_symbol_lag_sec=a.max_symbol_lag,
                             deadline=(time.monotonic() + a.budget_s) if a.budget_s else None)
        gate = cutoff_gate(cut, max_lag_sec=a.max_lag, max_symbol_lag_sec=a.max_symbol_lag)
        if a.out:
            p = write_cutoff_audit(Path(a.cutoff_check), cut, gate)
            cut["audit_file"] = p.name
        else:
            cur = read_cutoff_audit(Path(a.cutoff_check))
            if cur:
                cut["rows_delta_from_audit"] = (cur.get("cutoff") or {}).get("rows_delta")
                cut["rows_delta_audit_at"] = (cur.get("cutoff") or {}).get("at")
        print(json.dumps(dict(cutoff=cut, gate=gate), ensure_ascii=False, indent=1))
        return 0 if gate.get("state") != "pause" else 3
    if a.status:
        print(json.dumps(read_manifest(a.status) or {}, ensure_ascii=False, indent=1))
        return 0
    ap.print_help()
    return 2


if __name__ == "__main__":
    sys.exit(main())
