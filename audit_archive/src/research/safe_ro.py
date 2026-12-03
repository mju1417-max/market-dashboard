#!/usr/bin/env python3
"""research/safe_ro.py — 활성 WAL DB 를 **검증된 방식으로만** 읽는 도우미 (P0-4, 30차 P0-B 개정).

문제(2026-11-20 관측)
  · 예약 check 샌드박스는 자기 `state/` 밖이 읽기전용이다. 운영 1분봉 DB(`upbit_1m.db`)는 WAL
    모드라서, `-shm` 이 없거나 다른 프로세스가 WAL 을 재시작하는 순간에는 `mode=ro` 연결이
    `unable to open database file` / `database is locked` / `attempt to write a readonly database`
    로 실패한다. 그때 채점이 그 회차를 통째로 잃었다.
  · `immutable=1` 은 파일이 변하지 않는다고 **가정**하고 잠금·-shm 검증을 건너뛰는 옵션이라
    살아 있는 수집 DB 에 그대로 쓰면 안 된다(무검증 우회 금지). 여기서는 쓰지 않는다.
  · **30차 P0-B**: 예전 ③단계는 `db`+`-wal`+`-shm` 을 파일 단위로 차례로 복사했다. 활동 중인
    writer 가 있으면 세 파일이 서로 다른 시점의 것이 되어 "단일 시점 일관성"이 없다. 이제는
    SQLite `Connection.backup()` 으로 **일관된 한 시점**의 사본을 만든다(파일 복사 금지).

이 도우미가 하는 일(순서대로, 실패는 삼키지 않고 기록)
  ⓪ 수집기가 게시한 **완성된 복제본**(`<db>.replica.db` + manifest, 신선도 이내)이 있으면 그것을
     `mode=ro` 로 연다 — 잠금 경합 자체를 피하는 정상 경로(30차 P0-B).
  ① `mode=ro` 직접 열기 (복제본이 없거나 오래됐을 때)
  ② 짧은 백오프(0.2/0.5/1.0/2.0s)로 재시도 — WAL 재시작·체크포인트 경합은 대개 1초 안에 풀린다
  ③ 그래도 안 되면 **online backup 스냅숏**: `Connection.backup()` 으로 쓰기 가능한 디렉터리에
     일관된 사본을 만들고(tmp → fsync → os.replace) 그 사본을 연다. 바이트 복사가 아니므로
     writer 와 겹쳐도 한 시점의 DB 가 나온다. 사본은 -wal 없이 단독으로 읽힌다.
  ④ 결과(성공 경로·재시도 횟수·마지막 오류·스냅숏 경로)를 health 파일에 남긴다.

`open_ro_simple(path)` (2026-12-03 DOT01 추가)
  · 1분봉 DB 를 `mode=ro` 로만 여는 **가벼운** 경로(복제본·백오프·스냅숏 없음). WAL 전환 대비로
    `-wal` 이 없거나 0바이트인 깨끗한 상태에서만 immutable 폴백을 쓴다. `-wal` 이 남아 있으면
    구값을 읽을 수 있으므로 예외를 그대로 올린다(fail-closed).
"""
from __future__ import annotations

import json
import os
import sqlite3
import time
from pathlib import Path

BACKOFF = (0.2, 0.5, 1.0, 2.0)


class _Conn(sqlite3.Connection):
    """속성을 붙일 수 있는 연결 — `sqlite3.Connection` 은 C 형이라 `__dict__` 가 없어
    `conn._wal_immutable_fallback = True` 가 **AttributeError** 로 터진다(2026-12-03 실측)."""


def _probe(conn):
    """연결이 실제로 읽히는지 최소 확인(스키마 조회)."""
    conn.execute("PRAGMA query_only=1")
    conn.execute("SELECT count(*) FROM sqlite_master").fetchone()
    return True


def _clean_wal(path):
    """`-wal` 이 없거나 0바이트 = 체크포인트가 끝나 파일만으로 완전한 상태.

    SQLite 는 마지막 연결이 정상 종료될 때 `-wal`/`-shm` 을 지운다. 그 상태에서는
    immutable=1 이 읽지 못하는 프레임이 없으므로 값이 정확하다(2026-12-03 실측).
    """
    wal_p = Path(str(path) + "-wal")
    try:
        return (not wal_p.exists()) or wal_p.stat().st_size == 0
    except OSError:
        return False


def open_ro_simple(path, timeout=5.0):
    """`mode=ro` 단독 오픈 + **깨끗한 WAL 상태에서만** immutable 폴백 (2026-12-03 DOT01).

    왜 필요한가: 예약 check 는 자기 `state/` 밖이 읽기전용이라 `-shm` 을 만들 수 없다. 1분봉
    DB 가 WAL 이면 ① 수집기가 방금 끝나 `-wal`/`-shm` 이 지워진 상태(장 마감 후 100%, 장중
    회차 사이 대부분)에서 `attempt to write a readonly database`, ② `-wal` 만 남은 크래시
    상태에서 `unable to open database file` 로 **첫 조회**가 실패한다. connect() 는 지연 실행이라
    예외가 connect() 가 아니라 첫 조회에서 나므로 여기서 바로 프로브한다.

    · `-wal` 이 남아 있으면(크래시·미체크포인트) **폴백하지 않고 예외를 그대로 올린다**(fail-closed).
      immutable=1 은 `-wal` 을 무시해 오래된 값을 읽기 때문이다 — 조용한 구값 사용 금지.
    · 폴백으로 연 연결에는 `_wal_immutable_fallback = True` 를 붙여 호출자가 기록할 수 있게 한다.
    """
    path = Path(path)
    conn = None
    try:
        conn = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=timeout,
                               factory=_Conn)
        _probe(conn)
        return conn
    except sqlite3.Error as exc:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
        _low = str(exc).lower()
        if ("unable to open" in _low or "readonly" in _low) and _clean_wal(path):
            conn = sqlite3.connect("file:%s?mode=ro&immutable=1" % path, uri=True,
                                   timeout=timeout, factory=_Conn)
            _probe(conn)
            conn._wal_immutable_fallback = True
            return conn
        raise


def _snapshot(path, snap_dir):
    """online backup 스냅숏 — DB 전체를 한 시점 기준으로 복사하고 원자적으로 교체한다.

    수집기·다른 프로세스가 동시에 쓰고 있어도 `backup()` 은 읽기 트랜잭션을 잡고 페이지를
    복사하므로 일관된 사본이 나온다. 목적지는 `journal_mode=DELETE` 로 내려 -wal/-shm 없이
    단독으로 열린다.
    """
    path = Path(path)
    snap_dir = Path(snap_dir)
    snap_dir.mkdir(parents=True, exist_ok=True)
    dst = snap_dir / (path.stem + ".snapshot.db")
    tmp = snap_dir / (path.stem + ".snapshot.building")
    for suf in ("", "-wal", "-shm", "-journal"):
        f = Path(str(tmp) + suf)
        if f.exists():
            try:
                f.unlink()
            except OSError:
                pass
    src = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=10)
    try:
        src.execute("BEGIN")
        tgt = sqlite3.connect(str(tmp))
        try:
            src.backup(tgt)
            try:
                tgt.execute("PRAGMA journal_mode=DELETE")
            except sqlite3.Error:
                pass
        finally:
            tgt.close()
        src.rollback()
    finally:
        try:
            src.close()
        except Exception:
            pass
    fd = os.open(str(tmp), os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp, dst)
    return dst


def _published_replica(path, max_age_s):
    """수집기가 게시한 복제본(30차 P0-B) — manifest 가 유효하고 신선할 때만 쓴다."""
    try:
        import wal_replica
        rep, info = wal_replica.resolve_reader(path, max_age_s=max_age_s)
        return (rep, info) if info.get("used") == "replica" else (None, info)
    except Exception as exc:
        return None, {"reason": "resolver_error:%s" % type(exc).__name__}


def open_ro(path, *, timeout=3.0, retries=len(BACKOFF), snap_dir=None, health_path=None,
            label=None, snapshot_ttl=90.0, prefer_replica=True, replica_max_age=1800.0):
    """(conn, info) — ⓪①②③ 순서로 시도. 실패하면 마지막 예외를 올린다."""
    path = Path(path)
    info = {"db": str(path), "label": label, "mode": None, "retries": 0,
            "last_error": None, "snapshot": None, "at": time.strftime("%Y-%m-%dT%H:%M:%S")}
    if prefer_replica:
        rep, rinfo = _published_replica(path, replica_max_age)
        if rep is not None:
            try:
                conn = sqlite3.connect("file:%s?mode=ro" % rep, uri=True, timeout=timeout)
                _probe(conn)
                info.update(mode="replica_ro", snapshot=str(rep), replica=rinfo)
                _save_health(health_path, info)
                return conn, info
            except sqlite3.Error as exc:
                info["last_error"] = "replica: %s: %s" % (type(exc).__name__, str(exc)[:160])
        else:
            info["replica_reject"] = (rinfo or {}).get("reason")
    errs = []
    for i in range(max(1, retries)):
        try:
            conn = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=timeout)
            _probe(conn)
            info.update(mode="ro", retries=i, last_error=(errs[-1] if errs else None))
            _save_health(health_path, info)
            return conn, info
        except sqlite3.Error as exc:
            errs.append("%s: %s" % (type(exc).__name__, str(exc)[:200]))
            info["last_error"] = errs[-1]
            # 읽기 전용 샌드박스(타 액션 state/)에서는 -shm 생성 불가로 unable to open 발생.
            # -wal 파일이 없거나 0바이트일 때만(체크포인트 완료 상태) immutable=1 로 안전하게 연다.
            wal_p = Path(str(path) + "-wal")
            _low = str(exc).lower()
            # `-shm` 생성 불가 오류가 'unable to open' 뿐 아니라 'attempt to write a readonly
            # database' 로도 나온다(WAL DB, 정상 종료로 -wal 이 지워진 상태 = S3). 둘 다 본다.
            if ("unable to open" in _low or "readonly" in _low) and (not wal_p.exists() or wal_p.stat().st_size == 0):
                try:
                    conn = sqlite3.connect("file:%s?mode=ro&immutable=1" % path, uri=True, timeout=timeout)
                    _probe(conn)
                    info.update(mode="ro_immutable_clean_wal", retries=i, last_error=errs[-1])
                    _save_health(health_path, info)
                    return conn, info
                except sqlite3.Error as exc2:
                    errs.append("immutable: %s" % str(exc2)[:160])
            if i < len(BACKOFF):
                time.sleep(BACKOFF[min(i, len(BACKOFF) - 1)])
    # ③ online backup 스냅숏 — 같은 사본을 TTL 동안 재사용한다(매 회차 수백 MB 복사를 반복하지 않게)
    if snap_dir is not None:
        try:
            existing = Path(snap_dir) / (Path(path).stem + ".snapshot.db")
            if snapshot_ttl and existing.exists() and (time.time() - existing.stat().st_mtime) < snapshot_ttl:
                conn = sqlite3.connect("file:%s?mode=ro" % existing, uri=True, timeout=timeout)
                _probe(conn)
                info.update(mode="snapshot_cached", snapshot=str(existing))
                _save_health(health_path, info)
                return conn, info
            dst = _snapshot(path, snap_dir)
            conn = sqlite3.connect("file:%s?mode=ro" % dst, uri=True, timeout=timeout)
            _probe(conn)
            info.update(mode="snapshot_backup", snapshot=str(dst))
            _save_health(health_path, info)
            return conn, info
        except Exception as exc:
            errs.append("snapshot: %s: %s" % (type(exc).__name__, str(exc)[:200]))
            info["last_error"] = errs[-1]
    info["mode"] = "failed"
    _save_health(health_path, info)
    raise sqlite3.OperationalError("; ".join(errs[-2:]) or "open_failed")


def _save_health(health_path, info):
    if not health_path:
        return
    try:
        p = Path(health_path)
        p.parent.mkdir(parents=True, exist_ok=True)
        prev = {}
        if p.exists():
            try:
                prev = json.loads(p.read_text(encoding="utf-8"))
            except Exception:
                prev = {}
        counts = prev.get("counts") or {}
        key = "%s|%s" % (info.get("label") or "db", info.get("mode") or "?")
        counts[key] = int(counts.get(key) or 0) + 1
        prev.update(last=info, counts=counts, updated_at=info["at"])
        tmp = p.with_suffix(".tmp")
        tmp.write_text(json.dumps(prev, ensure_ascii=False, indent=1), encoding="utf-8")
        os.replace(tmp, p)
    except Exception:
        pass
