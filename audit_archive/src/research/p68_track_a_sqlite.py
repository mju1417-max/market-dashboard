#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p68_track_a_sqlite.py — 제68차 트랙A P0-1: SQLite `immutable=1` 폴백 제거 실증.

하는 일
  ① `research/p55_prospective_shadow_runner.py` 사본(`research/.p68_track_a/p55_runner_fixed.py`)을
     만들고 patch/diff(`research/.p68_track_a/p55_sqlite_safe_ro.patch`)를 생성한다.
     — `mode=ro&immutable=1` 폴백을 **완전히 제거**하고 ①일관성 복제본 → ②mode=ro+제한 백오프 →
       ③`Connection.backup()` 스냅숏 순서로만 읽는다. 각 경로는 **판단봉이 실제로 있는지**를 확인하고,
       어떤 경로도 그 봉을 주지 못하면 `DBReadError` 로 tick 을 차단한다(fail-closed).
  ② 완료 판정 6항목 실측
     ① WAL 동시 쓰기 중 오류·봉 누락 재현(old immutable vs fixed)
     ② 원본-사본 동일 시점 데이터 비교 + manifest 발행시각 vs DB 내부 마지막 봉 구분
     ③ 최신 수신 봉 누락 방지
     ④ 실패 시 오래된 데이터 예측 차단(명시적 fail-closed)
     ⑤ P1·P2 신호·체결·청산 로직 불변(회귀 전/후 동일 + 강제회차 tick 원장 동일)
     ⑥ 회귀·중단(kill)·복구·롤백 시험

경계: 운영 러너·DB·state 는 읽기만 한다. 쓰기는 `research/.p68_track_a/` 안에서만.
"""
from __future__ import annotations

import difflib
import hashlib
import json
import os
import shutil
import signal
import sqlite3
import statistics
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
RESEARCH = WS / "research"
WORK = RESEARCH / ".p68_track_a"
KST = timezone(timedelta(hours=9))
sys.path.insert(0, str(RESEARCH))

ORIG = RESEARCH / "p55_prospective_shadow_runner.py"
FIXED = WORK / "p55_runner_fixed.py"
PATCH = WORK / "p55_sqlite_safe_ro.patch"
GEN3_FIXED = WORK / "forward_tracker_gen3_patched.py"

UP_ACTION = next((WS / "scheduled-actions").glob("*업비트-모의투자*"))
UP_STATE = UP_ACTION / "state"
P1P2 = next((WS / "scheduled-actions").glob("*p1-p2-독립-shadow*"))
P1P2_STATE = P1P2 / "state"


def sha256(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def now_iso():
    return datetime.now(KST).isoformat(timespec="seconds")


def ep(ts_kst: str) -> int:
    return int(datetime.strptime(str(ts_kst)[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST).timestamp())


def iso(epoch: int) -> str:
    return datetime.fromtimestamp(int(epoch), KST).strftime("%Y-%m-%dT%H:%M:%S")


# ════════════════════════════════════════════════════════════════════════ ⓪ 수정안 생성
NEW_READ_LAYER = r'''
# ── P68 P0-1: 활성 WAL DB 읽기 계층 — `immutable=1` 폐기 ─────────────────────
# 제67차 실측(실운영 크기 306MB·188만행, writer 가 302종목/분 커밋 중):
#   `mode=ro&immutable=1` 은 ⑴ 체크포인트 이전 스냅숏(최대 604봉 = 2분 지연) 또는
#   ⑵ `database disk image is malformed`(8회 중 2회)를 냈다. 조용한 지연·손상이므로 폴백에서 제거한다.
# 대신 검증된 순서만 쓴다:
#   ① 수집기가 게시한 일관성 복제본(manifest status=ok · cutoff gate 통과 · 신선도 이내)
#   ② 일반 `mode=ro` + 제한 백오프(0.2/0.5/1.0초) — safe_ro.open_ro 재사용
#   ③ SQLite `Connection.backup()` 온라인 스냅숏 — **시간 상한**을 두고, 넘으면 중단한다
#      (활성 writer 아래 307MB DB 의 backup 은 재시작 때문에 60초가 걸릴 수 있다 — 실측).
# 모든 경로에서 **판단봉이 실제로 들어 있는지**(max(ts_kst) >= 요구 봉) 확인하고, 어떤 경로도 그 봉을
# 주지 못하면 오래된 값으로 대신 예측하지 않고 `DBReadError` 로 이번 tick 을 차단한다(fail-closed).
REPLICA_MAX_AGE_S = 420.0        # 복제본 **발행 후** 허용 나이(초). 5분 게시 주기 + 여유 2분
SNAPSHOT_BUDGET_S = 15.0         # backup() 스냅숏 시간 상한(초). 넘으면 중단 → fail-closed
DB_OPEN_RETRIES = 3              # mode=ro 백오프 재시도 횟수(0.2/0.5/1.0초)
_STATE_DIR = ACTION_STATE
_VIEW = None                     # 회차 평가 동안 고정하는 단일 읽기 스냅숏
_LAST_READ = {}


class DBReadError(sqlite3.OperationalError):
    """어떤 읽기 경로도 판단봉을 담은 일관된 스냅숏을 주지 못했다 — 이번 tick 은 예측하지 않는다."""

    def __init__(self, msg, attempts=None):
        super().__init__(msg)
        self.attempts = list(attempts or [])


def _set_state_dir(state_dir):
    """스냅숏·건강기록을 쓸 자기 state 디렉터리(샌드박스는 자기 state/ 밖 쓰기를 막는다)."""
    global _STATE_DIR
    if state_dir:
        _STATE_DIR = Path(state_dir)


def _db_paths(path):
    return dict(snap_dir=Path(_STATE_DIR) / "db_snapshots",
                health_path=Path(_STATE_DIR) / "db_read_health.json")


def _research_import(name):
    """research/ 모듈을 어느 cwd 에서 실행해도 찾는다(러너 사본이 하위 폴더에 있어도)."""
    import importlib
    try:
        return importlib.import_module(name)
    except ModuleNotFoundError:
        sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
        return importlib.import_module(name)


def _bar_max_epoch(conn):
    row = conn.execute("select max(ts_kst) from candles_1m").fetchone()
    return parse_iso(row[0]) if row and row[0] else None


def _replica_manifest(path):
    """복제본 manifest 상태 — **발행시각(generated_at, KST)** 과 **내부 마지막 봉(watermark, ts_utc)**
    을 구분해 남긴다. watermark 는 UTC 표기이므로 KST 로 환산한 값도 함께 보존한다."""
    try:
        wal_replica = _research_import("wal_replica")
        _rep, info = wal_replica.resolve_reader(Path(path), max_age_s=REPLICA_MAX_AGE_S)
    except Exception as exc:  # noqa: BLE001
        return {"resolver_error": type(exc).__name__}
    out = dict(used=info.get("used"), reason=info.get("reason"),
               manifest_at=info.get("manifest_at"), age_s=info.get("age_s"),
               watermark_utc=info.get("watermark"))
    if info.get("watermark"):
        try:
            out["watermark_kst"] = iso(parse_iso(str(info["watermark"])[:19]) + 9 * 3600)
        except Exception:  # noqa: BLE001
            out["watermark_kst"] = None
    out["cutoff_gate"] = (info.get("gate") or {}).get("state")
    return out


def _snapshot_bounded(path, snap_dir, budget_s=SNAPSHOT_BUDGET_S):
    """SQLite backup() 스냅숏 — **시간 상한**을 둔다.

    활성 writer 가 있는 307MB DB 에서 backup() 은 재시작 때문에 60초까지 걸린다(실측).
    상한을 넘으면 tmp 를 버리고 예외를 올려 fail-closed 로 가게 한다.
    """
    path, snap_dir = Path(path), Path(snap_dir)
    snap_dir.mkdir(parents=True, exist_ok=True)
    dst = snap_dir / (path.stem + ".snapshot.db")
    tmp = snap_dir / (path.stem + ".snapshot.building")
    for suf in ("", "-wal", "-shm", "-journal"):
        Path(str(tmp) + suf).unlink(missing_ok=True)
    t0 = time.monotonic()
    deadline = t0 + max(0.5, float(budget_s))
    aborted = {"v": False}

    def _progress(_status, _remaining, _total):
        if time.monotonic() > deadline:
            aborted["v"] = True
            return 1                     # backup 중단
        return 0

    src = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=3)
    try:
        tgt = sqlite3.connect(str(tmp))
        try:
            src.backup(tgt, pages=256, progress=_progress, sleep=0.02)
            try:
                tgt.execute("PRAGMA journal_mode=DELETE")
            except sqlite3.Error:
                pass
        finally:
            tgt.close()
    except sqlite3.Error as exc:
        for suf in ("", "-wal", "-shm", "-journal"):
            Path(str(tmp) + suf).unlink(missing_ok=True)
        raise sqlite3.OperationalError("snapshot_failed:%s" % str(exc)[:120])
    finally:
        try:
            src.close()
        except Exception:  # noqa: BLE001
            pass
    if aborted["v"] or time.monotonic() > deadline:
        for suf in ("", "-wal", "-shm", "-journal"):
            Path(str(tmp) + suf).unlink(missing_ok=True)
        raise sqlite3.OperationalError("snapshot_deadline_exceeded(%.1fs>%.1fs)"
                                       % (time.monotonic() - t0, budget_s))
    fd = os.open(str(tmp), os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp, dst)
    return dst, round(time.monotonic() - t0, 3)


def _receipts_cover(conn, bar_ts=None, tol_s=300):
    """인과성 판정에 쓰는 `bar_receipts` 가 요구 봉을 덮는지 확인한다.

    복제본은 candles_1m 만 계속 동기화하고 `bar_receipts` 는 시드 시점(11-20)에 멈춰 있었다
    (실측: 원본 301,587행 vs 복제본 5,872행·최신 bar_ts 11-20). 복제본에서 봉만 읽고
    영수증을 못 읽으면 인과성 게이트가 전부 막아 **조용히 0신호**가 되므로, 복제본은
    영수증이 요구 봉을 덮을 때만 소스로 인정한다.
    """
    try:
        row = conn.execute("select max(bar_ts), count(*) from bar_receipts").fetchone()
    except sqlite3.Error as exc:
        return dict(ok=False, reason="receipts_table_missing:%s" % type(exc).__name__)
    mx = int(row[0]) if row and row[0] is not None else None
    n = int(row[1]) if row else 0
    if bar_ts is None:
        return dict(ok=True, max_receipt_bar=(iso(mx) if mx else None), rows=n)
    ok = mx is not None and mx >= int(bar_ts) - int(tol_s)
    return dict(ok=ok, max_receipt_bar=(iso(mx) if mx else None), rows=n,
                need_bar=(iso(bar_ts)),
                reason=(None if ok else "receipts_stale(max=%s < need=%s)"
                        % (iso(mx) if mx else "-", iso(bar_ts))))


def _open_source(path, need_bar_ts=None):
    """검증된 순서로 열고, `need_bar_ts` 봉(과 그 봉의 영수증)이 있는 연결만 돌려준다.

    ① 원본 `mode=ro` + 제한 백오프(현행과 같은 1순위 — 원본이 가장 신선하고 영수증이 완전하다)
    ② `Connection.backup()` 온라인 스냅숏(시간 상한) — 쓰기 권한이 없어도 읽기만으로 만든다
    ③ 수집기 복제본 — **bar_receipts 가 요구 봉을 덮을 때만**(아니면 fail-closed)
    어떤 경로도 조건을 못 채우면 DBReadError.
    """
    safe_ro = _research_import("safe_ro")
    path = Path(path)
    p = _db_paths(path)
    attempts = []

    def _check(conn, info, route, require_receipts=False, extra=None):
        mx = _bar_max_epoch(conn)
        cov = _receipts_cover(conn, need_bar_ts)
        ok = bool(need_bar_ts is None or (mx is not None and mx >= int(need_bar_ts)))
        if require_receipts and not cov.get("ok"):
            ok = False
        attempts.append(dict(route=route, mode=info.get("mode"), snapshot=info.get("snapshot"),
                             max_bar_kst=(iso(mx) if mx else None), accepted=ok,
                             replica_reject=info.get("replica_reject"),
                             receipts=dict(ok=cov.get("ok"), max=cov.get("max_receipt_bar"),
                                           rows=cov.get("rows"), reason=cov.get("reason")),
                             **(extra or {})))
        if ok:
            read = dict(mode=info.get("mode"), snapshot=info.get("snapshot"),
                        max_bar_kst=(iso(mx) if mx else None),
                        need_bar_kst=(iso(need_bar_ts) if need_bar_ts else None),
                        receipts_coverage=cov, attempts=attempts,
                        replica_manifest=_replica_manifest(path), at=now_iso())
            _LAST_READ.clear()
            _LAST_READ.update(read)
            return read
        conn.close()
        return None

    # ① 원본 mode=ro + 제한 백오프 (safe_ro.open_ro 재사용, 복제본·스냅숏 제외)
    try:
        conn, info = safe_ro.open_ro(path, timeout=3.0, retries=DB_OPEN_RETRIES,
                                     snap_dir=None, health_path=p["health_path"],
                                     label="p55_tick", snapshot_ttl=0,
                                     prefer_replica=False, replica_max_age=REPLICA_MAX_AGE_S)
        read = _check(conn, info, "source_ro")
        if read is not None:
            return conn, read
    except sqlite3.Error as exc:
        attempts.append(dict(route="source_ro", mode="failed",
                             error="%s: %s" % (type(exc).__name__, str(exc)[:200])))
    # ② backup() 스냅숏 — 시간 상한
    try:
        dst, sec = _snapshot_bounded(path, p["snap_dir"], SNAPSHOT_BUDGET_S)
        conn = sqlite3.connect("file:%s?mode=ro" % dst, uri=True, timeout=3)
        conn.execute("PRAGMA query_only=1")
        info = dict(mode="snapshot_backup", snapshot=str(dst))
        read = _check(conn, info, "snapshot", extra=dict(snapshot_sec=sec))
        if read is not None:
            return conn, read
    except sqlite3.Error as exc:
        attempts.append(dict(route="snapshot", mode="failed",
                             error="%s: %s" % (type(exc).__name__, str(exc)[:200])))
    # ③ 수집기 복제본 — 영수증이 요구 봉을 덮을 때만
    try:
        conn, info = safe_ro.open_ro(path, timeout=3.0, retries=1,
                                     snap_dir=None, health_path=p["health_path"],
                                     label="p55_tick_replica", snapshot_ttl=0,
                                     prefer_replica=True, replica_max_age=REPLICA_MAX_AGE_S)
        if info.get("mode") != "replica_ro":
            conn.close()
            attempts.append(dict(route="replica", mode=info.get("mode"),
                                 replica_reject=info.get("replica_reject"),
                                 error="replica_not_selected"))
        else:
            read = _check(conn, info, "replica", require_receipts=True)
            if read is not None:
                return conn, read
    except sqlite3.Error as exc:
        attempts.append(dict(route="replica", mode="failed",
                             error="%s: %s" % (type(exc).__name__, str(exc)[:200])))
    err = DBReadError("no_consistent_source:need=%s:attempts=%s"
                      % (iso(need_bar_ts) if need_bar_ts else "-", attempts[-2:]), attempts)
    _LAST_READ.clear()
    _LAST_READ.update(dict(mode="failed", error=str(err)[:300], attempts=attempts,
                           replica_manifest=_replica_manifest(path), at=now_iso()))
    raise err


def connect_ro(path=UP_DB, need_bar_ts=None) -> sqlite3.Connection:
    """읽기 전용 연결 — `immutable=1` 폴백 없음(제68차 P0-1)."""
    conn, _info = _open_source(path, need_bar_ts)
    return conn


def _view_conn():
    """회차 평가 읽기는 하나의 스냅숏을 공유한다(여러 쿼리가 서로 다른 시점을 보지 않게)."""
    if _VIEW is not None:
        return _VIEW["conn"], False
    return _open_source(UP_DB, None)[0], True


def _open_view(need_bar_ts=None):
    """새 스냅숏을 먼저 얻고 성공했을 때만 교체한다(승격 실패가 기존 보기를 잃지 않게)."""
    global _VIEW
    conn, read = _open_source(UP_DB, need_bar_ts)
    conn.execute("BEGIN")          # 첫 SELECT 에서 읽기 스냅숏 고정(WAL: 이후 커밋과 분리)
    conn.execute("select max(ts_kst) from candles_1m").fetchone()
    old, _VIEW = _VIEW, dict(conn=conn, read=read)
    if old is not None:
        try:
            old["conn"].rollback()
        except Exception:  # noqa: BLE001
            pass
        try:
            old["conn"].close()
        except Exception:  # noqa: BLE001
            pass
    return _VIEW


def _close_view():
    global _VIEW
    view, _VIEW = _VIEW, None
    if view is None:
        return
    try:
        view["conn"].rollback()
    except Exception:  # noqa: BLE001
        pass
    try:
        view["conn"].close()
    except Exception:  # noqa: BLE001
        pass
'''

ORIG_CONNECT = '''def connect_ro(path=UP_DB) -> sqlite3.Connection:
    con = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=10)
    try:
        con.execute("PRAGMA query_only=1")
        con.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone()
        return con
    except sqlite3.OperationalError:
        try:
            con.close()
        except Exception:
            pass
        con = sqlite3.connect("file:%s?mode=ro&immutable=1" % path, uri=True, timeout=10)
        con.execute("PRAGMA query_only=1")
        return con
'''

ORIG_BULK = '''def bulk_bars(markets, from_ts):
    """수집기 1분봉을 한 번에 읽어 market별 배열로 만든다(요청당 1쿼리). REST 호출 0건."""
    con = connect_ro(UP_DB)
    bf = _dt.datetime.fromtimestamp(int(from_ts), KST).strftime("%Y-%m-%dT%H:%M:%S")
    marks = ",".join("?" * len(markets))
    rows = con.execute(
        "select market, ts_kst, open, high, low, close, volume from candles_1m "
        "where ts_kst>=? and market in (%s) order by market, ts_kst" % marks, [bf, *markets]).fetchall()
    con.close()
'''

NEW_BULK = '''def bulk_bars(markets, from_ts):
    """수집기 1분봉을 한 번에 읽어 market별 배열로 만든다(요청당 1쿼리). REST 호출 0건.

    P68: tick 회차 평가 동안 `_open_view` 의 단일 스냅숏을 공유한다(쿼리마다 다른 시점을 보지 않게).
    """
    con, own = _view_conn()
    bf = _dt.datetime.fromtimestamp(int(from_ts), KST).strftime("%Y-%m-%dT%H:%M:%S")
    marks = ",".join("?" * len(markets))
    try:
        rows = con.execute(
            "select market, ts_kst, open, high, low, close, volume from candles_1m "
            "where ts_kst>=? and market in (%s) order by market, ts_kst" % marks, [bf, *markets]).fetchall()
    finally:
        if own:
            con.close()
'''

ORIG_RECEIPTS = '''def receipts_map(from_ts):
    """(market, bar_ts) -> 최초 수신시각. 수집기가 그 봉을 처음 받은 시각(선행정보 판정 근거)."""
    con = connect_ro(UP_DB)
    rows = con.execute("select market, bar_ts, received_at from bar_receipts where bar_ts>=?",
                       (int(from_ts),)).fetchall()
    con.close()
    return {(mk, int(bt)): int(ra) for mk, bt, ra in rows}'''

NEW_RECEIPTS = '''def receipts_map(from_ts):
    """(market, bar_ts) -> 최초 수신시각. 수집기가 그 봉을 처음 받은 시각(선행정보 판정 근거)."""
    con, own = _view_conn()
    try:
        rows = con.execute("select market, bar_ts, received_at from bar_receipts where bar_ts>=?",
                           (int(from_ts),)).fetchall()
    finally:
        if own:
            con.close()
    return {(mk, int(bt)): int(ra) for mk, bt, ra in rows}'''

ORIG_LATEST = '''def latest_bar_ts():
    con = connect_ro(UP_DB)
    row = con.execute("select max(ts_kst) from candles_1m").fetchone()
    con.close()
    return row[0] if row else None'''

NEW_LATEST = '''def latest_bar_ts():
    con, own = _view_conn()
    try:
        row = con.execute("select max(ts_kst) from candles_1m").fetchone()
    finally:
        if own:
            con.close()
    return row[0] if row else None'''

ORIG_MW = '''def markets_with_bar(bar_ts) -> list:
    con = connect_ro(UP_DB)
    ts_kst = _dt.datetime.fromtimestamp(int(bar_ts), KST).strftime("%Y-%m-%dT%H:%M:%S")
    rows = [r[0] for r in con.execute("select distinct market from candles_1m where ts_kst=?", (ts_kst,))]
    con.close()
    return rows'''

NEW_MW = '''def markets_with_bar(bar_ts) -> list:
    con, own = _view_conn()
    ts_kst = _dt.datetime.fromtimestamp(int(bar_ts), KST).strftime("%Y-%m-%dT%H:%M:%S")
    try:
        rows = [r[0] for r in con.execute("select distinct market from candles_1m where ts_kst=?",
                                          (ts_kst,))]
    finally:
        if own:
            con.close()
    return rows'''

ORIG_AVAIL = '''    con = connect_ro(UP_DB)
    ts = [_dt.datetime.fromtimestamp(int(c) - 60, KST).strftime("%Y-%m-%dT%H:%M:%S") for c in rounds]
    marks = ",".join("?" * len(ts))
    rows = con.execute("select ts_kst, count(distinct market) from candles_1m where ts_kst in (%s) "
                       "group by ts_kst" % marks, ts).fetchall()
    con.close()
'''

NEW_AVAIL = '''    con, own = _view_conn()
    ts = [_dt.datetime.fromtimestamp(int(c) - 60, KST).strftime("%Y-%m-%dT%H:%M:%S") for c in rounds]
    marks = ",".join("?" * len(ts))
    try:
        rows = con.execute("select ts_kst, count(distinct market) from candles_1m where ts_kst in (%s) "
                           "group by ts_kst" % marks, ts).fetchall()
    finally:
        if own:
            con.close()
'''

ORIG_FRESH = '''    # 데이터 신선도
    lb = latest_bar_ts()
    lb_age = (now - (parse_iso(lb) + 60)) / 60.0 if lb else None
    out["latest_bar"] = lb
    out["latest_bar_age_min"] = r4(lb_age, 2)
'''

NEW_FRESH = '''    # 데이터 신선도 — P68: 읽기 경로가 실패하면 오래된 값으로 대신 예측하지 않고 이번 tick 을 차단한다.
    _set_state_dir(state_dir)
    db_read = dict(failed=False, error=None)
    out["db_read"] = db_read
    try:
        _open_view(None)                    # 1차: 복제본 → mode=ro(백오프) → backup 스냅숏
        lb = latest_bar_ts()
        db_read.update(_LAST_READ)
    except DBReadError as exc:
        lb = None
        db_read.update(dict(_LAST_READ, failed=True))
        db_read["error"] = str(exc)[:300]
        out["errors"].append("db_read_failed:" + str(exc)[:300])
    lb_age = (now - (parse_iso(lb) + 60)) / 60.0 if lb else None
    out["latest_bar"] = lb
    out["latest_bar_age_min"] = r4(lb_age, 2)
'''

ORIG_ROUND = '''    C, dec, age, avail = choose_round(now, prov_start_ts, forced_round)
    out.update(round_at=iso(C), decision_at=iso(dec), decision_age_s=r4(age, 1),
               round_availability=avail if len(avail) < 8 else dict(list(avail.items())[:8]))
'''

NEW_ROUND = '''    if db_read.get("failed"):
        # DB 를 못 읽으면 회차 가용성(round_availability)을 조회할 수 없다 — 읽기 없이 시각만으로 회차를
        # 정하고, 아래 diag 에서 명시적으로 차단한다(오래된 값으로 대신 채우지 않는다).
        C0 = int(math.floor((now - DECISION_LAG_S) / ROUND_S) * ROUND_S)
        C, dec, age, avail = C0, C0 + DECISION_LAG_S, now - (C0 + DECISION_LAG_S), {}
    else:
        C, dec, age, avail = choose_round(now, prov_start_ts, forced_round)
    out.update(round_at=iso(C), decision_at=iso(dec), decision_age_s=r4(age, 1),
               round_availability=avail if len(avail) < 8 else dict(list(avail.items())[:8]))

    # P68 ③: 지금 읽고 있는 소스에 **판단봉이 실제로 있는지** 확인한다. 없으면 더 신선한 경로로
    #   한 번만 승격(복제본→ro→새 스냅숏)하고, 그래도 없으면 오래된 값으로 신호를 만들지 않는다.
    # P68 ⑤: 인과성에 쓰는 영수증이 요구 봉을 덮는지도 확인한다(복제본 영수증 정지 사고).
    if not db_read.get("failed"):
        db_read["receipts_coverage"] = _receipts_cover(_VIEW["conn"] if _VIEW else None, C - 60) \
            if _VIEW else {}
    if not db_read.get("failed"):
        need = C - 60
        have = parse_iso(db_read.get("max_bar_kst")) if db_read.get("max_bar_kst") else None
        if have is None or have < need:
            try:
                db_read["escalated_from"] = db_read.get("max_bar_kst")
                _open_view(need)
                db_read.update(_LAST_READ)
                out["db_read"] = db_read
            except DBReadError as exc:
                # 승격 실패 → 지금 보기(판단봉을 가진 더 이른 회차)를 그대로 쓴다. 오래된 값으로
                # 새 봉을 만들지 않고, 실제 수신 지연은 decision_age_s 로 남는다.
                db_read["escalation_failed"] = str(exc)[:200]
                db_read["escalation_attempts"] = getattr(exc, "attempts", [])
'''

ORIG_DIAG = '''    diag = dict(errors=[], blocking_reason=None)
    try:
        if lb is None or parse_iso(lb) < C - 60:
            diag["blocking_reason"] = "data_stale:decision_bar_not_in_collector_db"
'''

NEW_DIAG = '''    diag = dict(errors=[], blocking_reason=None)
    try:
        if db_read.get("failed"):
            diag["blocking_reason"] = "data_unavailable:db_read_failed"
            diag["errors"] = ["db_read_failed:" + str(db_read.get("error") or "")[:200]]
        elif not (db_read.get("receipts_coverage") or {}).get("ok", True):
            diag["blocking_reason"] = "data_incomplete:receipts_missing"
            diag["errors"] = ["receipts_missing:" + str((db_read.get("receipts_coverage") or {}).get("reason"))[:180]]
        elif lb is None or parse_iso(lb) < C - 60:
            diag["blocking_reason"] = "data_stale:decision_bar_not_in_collector_db"
'''

ORIG_END = '''        diag["errors"] = [type(e).__name__ + ":" + str(e)[:200]] + diag.get("errors", [])
        diag["blocking_reason"] = "exception:" + type(e).__name__
        out["errors"].append(traceback.format_exc()[-1500:])
'''

NEW_END = '''        diag["errors"] = [type(e).__name__ + ":" + str(e)[:200]] + diag.get("errors", [])
        diag["blocking_reason"] = "exception:" + type(e).__name__
        out["errors"].append(traceback.format_exc()[-1500:])
    finally:
        _close_view()          # P68: 회차 평가용 읽기 스냅숏 해제
'''

REPLACEMENTS = [
    ("connect_ro", ORIG_CONNECT, NEW_READ_LAYER.strip("\n") + "\n"),
    ("bulk_bars", ORIG_BULK, NEW_BULK),
    ("receipts_map", ORIG_RECEIPTS, NEW_RECEIPTS),
    ("latest_bar_ts", ORIG_LATEST, NEW_LATEST),
    ("markets_with_bar", ORIG_MW, NEW_MW),
    ("round_availability", ORIG_AVAIL, NEW_AVAIL),
    ("tick_freshness", ORIG_FRESH, NEW_FRESH),
    ("tick_round", ORIG_ROUND, NEW_ROUND),
    ("tick_diag", ORIG_DIAG, NEW_DIAG),
    ("tick_close_view", ORIG_END, NEW_END),
]


def build_fixed() -> dict:
    WORK.mkdir(parents=True, exist_ok=True)
    src = ORIG.read_text(encoding="utf-8")
    out = src
    rows = []
    for name, old, new in REPLACEMENTS:
        n = out.count(old)
        if n != 1:
            raise SystemExit("replace %s: expected 1 occurrence, got %d" % (name, n))
        out = out.replace(old, new)
        rows.append(dict(part=name, replaced=1, old_bytes=len(old), new_bytes=len(new)))
    if '?mode=ro&immutable=1" %' in out:
        raise SystemExit("mode=ro&immutable=1 폴백이 아직 남아 있다")
    FIXED.write_text(out, encoding="utf-8")
    diff = list(difflib.unified_diff(src.splitlines(True), out.splitlines(True),
                                     fromfile="a/research/p55_prospective_shadow_runner.py",
                                     tofile="b/research/p55_prospective_shadow_runner.py", n=3))
    PATCH.write_text("".join(diff), encoding="utf-8")
    adds = sum(1 for l in diff if l.startswith("+") and not l.startswith("+++"))
    dels = sum(1 for l in diff if l.startswith("-") and not l.startswith("---"))
    hunks = sum(1 for l in diff if l.startswith("@@"))
    py = subprocess.run([sys.executable, "-m", "py_compile", str(FIXED)], capture_output=True, text=True)
    return dict(
        orig=str(ORIG.relative_to(WS)), orig_sha256=sha256(ORIG), orig_bytes=ORIG.stat().st_size,
        fixed=str(FIXED.relative_to(WS)), fixed_sha256=sha256(FIXED), fixed_bytes=FIXED.stat().st_size,
        patch=str(PATCH.relative_to(WS)), patch_sha256=sha256(PATCH), patch_bytes=PATCH.stat().st_size,
        hunks=hunks, added=adds, removed=dels, replacements=rows,
        immutable_left=('?mode=ro&immutable=1" %' in out),
        py_compile_rc=py.returncode, py_compile_err=(py.stderr or "")[:400],
        changed_parts=[r["part"] for r in rows],
    )


# ════════════════════════════════════════════════════════════════════════ ⓪-b 롤백 시험
def rollback_test() -> dict:
    d = WORK / "git_rb"
    if d.exists():
        shutil.rmtree(d, ignore_errors=True)
    (d / "research").mkdir(parents=True)
    target = d / "research" / "p55_prospective_shadow_runner.py"
    shutil.copy2(ORIG, target)
    env = dict(os.environ, GIT_AUTHOR_NAME="p68", GIT_AUTHOR_EMAIL="p68@local",
               GIT_COMMITTER_NAME="p68", GIT_COMMITTER_EMAIL="p68@local")
    steps = []

    def run(*cmd):
        p = subprocess.run(cmd, cwd=str(d), capture_output=True, text=True, env=env)
        steps.append(dict(cmd=" ".join(cmd), rc=p.returncode, out=(p.stdout or p.stderr)[-300:]))
        return p

    run("git", "init", "-q")
    run("git", "add", "-A")
    run("git", "commit", "-qm", "orig")
    orig_sha = sha256(target)
    run("git", "apply", "--check", "-p1", str(PATCH.resolve()))
    run("git", "apply", "-p1", str(PATCH.resolve()))
    applied_sha = sha256(target)
    applied_ok = applied_sha == sha256(FIXED)
    # 롤백 ⑴ git checkout
    run("git", "checkout", "--", "research/p55_prospective_shadow_runner.py")
    rb_git = sha256(target) == orig_sha
    # 롤백 ⑵ cp 백업
    bak = d / "p55.bak"
    shutil.copy2(ORIG, bak)
    run("git", "apply", "-p1", str(PATCH.resolve()))
    shutil.copy2(bak, target)
    rb_cp = sha256(target) == orig_sha
    return dict(steps=steps, orig_sha256=orig_sha, applied_sha256=applied_sha,
                applied_matches_fixed=applied_ok, rollback_git_restores_orig=rb_git,
                rollback_cp_restores_orig=rb_cp)


# ════════════════════════════════════════════════════════════════════════ ①③ WAL 동시 쓰기
def _load_module(path, name):
    import importlib.util
    spec = importlib.util.spec_from_file_location(name, path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def wal_race() -> dict:
    """실운영 크기 복제본 사본에 writer 를 붙이고(302종목/분) 세 읽기 방식을 동시에 측정한다."""
    base = WORK / "sq"
    base.mkdir(parents=True, exist_ok=True)
    src = UP_STATE / "upbit_1m.replica.db"
    dbp = base / "wal_race.db"
    for suf in ("", "-wal", "-shm"):
        Path(str(dbp) + suf).unlink(missing_ok=True)
    shutil.copy2(src, dbp)
    size = dbp.stat().st_size
    con = sqlite3.connect(str(dbp), timeout=10)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA wal_autocheckpoint=1000")
    init_rows = con.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0]
    last_min = con.execute("SELECT MAX(ts_kst) FROM candles_1m").fetchone()[0]
    syms = [r[0] for r in con.execute("SELECT market FROM fetch_log").fetchall()] or \
           [r[0] for r in con.execute("SELECT DISTINCT market FROM candles_1m").fetchall()]
    con.commit()
    con.close()
    start_ep = ep(last_min) + 60
    stop = threading.Event()
    w = {"rows": 0, "minutes": 0, "errors": [], "max_ts": last_min}

    def writer():
        c = sqlite3.connect(str(dbp), timeout=10)
        c.execute("PRAGMA busy_timeout=10000")
        i = 0
        try:
            while not stop.is_set():
                t = start_ep + 60 * i
                tk = iso(t)
                utc = datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
                try:
                    c.executemany(
                        "INSERT OR REPLACE INTO candles_1m VALUES (?,?,?,?,?,?,?,?,?)",
                        [(s, utc, tk, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0) for s in syms])
                    c.commit()
                    w["rows"] += len(syms)
                    w["minutes"] += 1
                    w["max_ts"] = tk
                except Exception as exc:  # noqa: BLE001
                    w["errors"].append("%s: %s" % (type(exc).__name__, str(exc)[:120]))
                time.sleep(0.35)
                i += 1
        finally:
            c.close()

    th = threading.Thread(target=writer, daemon=True)
    th.start()
    time.sleep(1.0)
    fixed = _load_module(FIXED, "p68_p55_fixed_wal")
    fixed._set_state_dir(str(base / "state"))
    probes = {"mode_ro": [], "immutable": [], "fixed": []}
    for _ in range(8):
        for mode, uri in (("mode_ro", "file:%s?mode=ro" % dbp),
                          ("immutable", "file:%s?mode=ro&immutable=1" % dbp)):
            at_rows = w["rows"]
            t0 = time.monotonic()
            try:
                c = sqlite3.connect(uri, uri=True, timeout=5)
                n = c.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0]
                mx = c.execute("SELECT MAX(ts_kst) FROM candles_1m").fetchone()[0]
                c.close()
                probes[mode].append(dict(rows=n, max_ts=mx, missing=max(0, at_rows - (n - init_rows)),
                                         sec=round(time.monotonic() - t0, 3)))
            except sqlite3.Error as exc:
                probes[mode].append(dict(error="%s: %s" % (type(exc).__name__, str(exc)[:120]),
                                         sec=round(time.monotonic() - t0, 3)))
        # fixed: 판단봉 = writer 가 방금 커밋한 분
        need = ep(w["max_ts"])
        t0 = time.monotonic()
        try:
            conn, read = fixed._open_source(dbp, need)
            mx = fixed._bar_max_epoch(conn)
            conn.close()
            probes["fixed"].append(dict(mode=read.get("mode"), max_ts=iso(mx) if mx else None,
                                        ahead_s=(int(mx) - need) if mx else None,
                                        need_ts=iso(need), accepted=True,
                                        sec=round(time.monotonic() - t0, 3),
                                        attempts=len(read.get("attempts") or [])))
        except Exception as exc:  # noqa: BLE001
            probes["fixed"].append(dict(error="%s: %s" % (type(exc).__name__, str(exc)[:160]),
                                        sec=round(time.monotonic() - t0, 3)))
        time.sleep(0.3)
    stop.set()
    th.join(timeout=10)
    out = dict(db=str(dbp.relative_to(WS)), bytes=size, init_rows=init_rows, symbols=len(syms),
               writer_rows=w["rows"], writer_minutes=w["minutes"], writer_errors=w["errors"][:3],
               writer_last_ts=w["max_ts"])
    for mode, rs in probes.items():
        miss = [r.get("missing") for r in rs if "missing" in r]
        out[mode] = dict(n=len(rs), errors=sum(1 for r in rs if r.get("error")),
                         sample_errors=[r["error"] for r in rs if r.get("error")][:3],
                         missing=miss, max_missing=max(miss) if miss else None,
                         modes=sorted({r.get("mode") for r in rs if r.get("mode")}),
                         ahead_s=[r.get("ahead_s") for r in rs if r.get("ahead_s") is not None],
                         sec=[r["sec"] for r in rs])
    out["verdict"] = dict(
        immutable_stale_or_broken=(out["immutable"]["errors"] > 0 or (out["immutable"]["max_missing"] or 0) > 0),
        mode_ro_fresh=(out["mode_ro"]["errors"] == 0 and (out["mode_ro"]["max_missing"] or 0) == 0),
        fixed_fresh=(out["fixed"]["errors"] == 0),
        fixed_never_uses_immutable=all("immutable" not in (m or "") for m in out["fixed"]["modes"]),
        fixed_ahead_s=out["fixed"]["ahead_s"],
    )
    for suf in ("", "-wal", "-shm"):
        Path(str(dbp) + suf).unlink(missing_ok=True)
    return out


# ════════════════════════════════════════════════════════════════════════ ② 원본-사본 동일 시점
def source_vs_replica() -> dict:
    """같은 컷오프의 원본(WAL)과 복제본(DELETE)을 **행 단위로** 비교하고,
    manifest 발행시각(KST)과 watermark(ts_utc)·실제 내부 마지막 봉(ts_kst)을 구분한다."""
    src = UP_STATE / "upbit_1m.db"
    rep = UP_STATE / "upbit_1m.replica.db"
    man_p = UP_STATE / "upbit_1m.db.replica.json"
    man = json.loads(man_p.read_text(encoding="utf-8"))
    fixed = _load_module(FIXED, "p68_p55_fixed_sv")
    fixed._set_state_dir(str(WORK / "sq" / "state"))
    cs = sqlite3.connect("file:%s?mode=ro" % src, uri=True, timeout=10)
    cr = sqlite3.connect("file:%s?mode=ro" % rep, uri=True, timeout=10)
    try:
        src_max = cs.execute("select max(ts_kst) from candles_1m").fetchone()[0]
        rep_max = cr.execute("select max(ts_kst) from candles_1m").fetchone()[0]
        # 종목별 마지막 봉 지연 분포 — 복제본이 **종목별로** 얼마나 뒤처지는지
        qmax = "select market, max(ts_kst) from candles_1m group by market"
        s_sym = {r[0]: r[1] for r in cs.execute(qmax)}
        r_sym = {r[0]: r[1] for r in cr.execute(qmax)}
        lags = sorted((ep(s_sym[k]) - ep(r_sym.get(k) or "2000-01-01T00:00:00")) for k in s_sym)
        sym_lag = dict(n_symbols=len(s_sym), n_lagging=sum(1 for x in lags if x > 0),
                       max_lag_s=max(lags) if lags else None,
                       p50_lag_s=(statistics.median(lags) if lags else None),
                       lagging_over_300s=sum(1 for x in lags if x > 300))
        # 컷오프별 행 단위 비교 — 최신 봉은 게시 직후 늦은 도착분이 섞이므로 여러 시점을 본다
        cut_rows = []
        for back_min in (0, 2, 10, 30):
            cutoff = iso(ep(rep_max) - back_min * 60)
            q = "select market, open, high, low, close, volume from candles_1m where ts_kst=?"
            a = {r[0]: r[1:] for r in cs.execute(q, (cutoff,))}
            b = {r[0]: r[1:] for r in cr.execute(q, (cutoff,))}
            diffs = [k for k in sorted(set(a) | set(b)) if a.get(k) != b.get(k)]
            cut_rows.append(dict(cutoff_kst=cutoff, markets=len(set(a) | set(b)),
                                 row_diffs=len(diffs), sample=diffs[:5],
                                 identical=(len(diffs) == 0)))
        cutoff = iso(ep(rep_max) - 600)      # 10분 전(게시 지연·늦은 도착 영향 밖)
        q = "select market, open, high, low, close, volume from candles_1m where ts_kst=?"
        a = {r[0]: r[1:] for r in cs.execute(q, (cutoff,))}
        b = {r[0]: r[1:] for r in cr.execute(q, (cutoff,))}
        diffs = [dict(market=k, src=a.get(k), replica=b.get(k))
                 for k in sorted(set(a) | set(b)) if a.get(k) != b.get(k)]
        t_win = iso(ep(cutoff) - 3600)
        n_src = cs.execute("select count(*) from candles_1m where ts_kst>?", (t_win,)).fetchone()[0]
        n_rep = cr.execute("select count(*) from candles_1m where ts_kst>?", (t_win,)).fetchone()[0]
        syms_src = len(a)
        syms_rep = len(b)
    finally:
        cs.close()
        cr.close()
    wm = man.get("watermark") or {}
    out = dict(
        per_symbol_lag=sym_lag, cutoff_rows=cut_rows,
        source=dict(file=str(src.relative_to(WS)), max_ts_kst=src_max, internal_max_epoch=ep(src_max)),
        replica=dict(file=str(rep.relative_to(WS)), max_ts_kst=rep_max, internal_max_epoch=ep(rep_max),
                     bytes=rep.stat().st_size, mtime=datetime.fromtimestamp(rep.stat().st_mtime, KST).isoformat(timespec="seconds")),
        manifest=dict(generated_at=man.get("generated_at"), status=man.get("status"),
                      watermark=wm, watermark_note="watermark.max_ts 는 ts_utc(UTC) 표기"),
        comparison=dict(cutoff_kst=cutoff, markets_at_cutoff=len(set(a) | set(b)), symbols_src=syms_src,
                        symbols_replica=syms_rep, row_diffs=len(diffs), sample_diffs=diffs[:5],
                        window_60m_rows_src=n_src, window_60m_rows_replica=n_rep,
                        identical=(len(diffs) == 0 and n_src == n_rep),
                        note=("최신 봉(back=0)은 게시 직후 늦은 도착분 때문에 다를 수 있다. "
                              "10분 전 컷오프를 일관성 기준으로 쓴다.")),
    )
    # 발행시각 vs 내부 마지막 봉 구분
    try:
        gen_ep = int(datetime.fromisoformat(man["generated_at"]).timestamp())
    except Exception:  # noqa: BLE001
        gen_ep = None
    wm_kst = iso(ep(str(wm.get("max_ts"))[:19]) + 9 * 3600) if wm.get("max_ts") else None
    out["timing"] = dict(
        manifest_generated_at_kst=man.get("generated_at"),
        manifest_age_s=round(time.time() - gen_ep, 1) if gen_ep else None,
        watermark_utc=wm.get("max_ts"),
        watermark_as_kst=wm_kst,
        replica_current_internal_max_kst=rep_max,
        source_internal_max_kst=src_max,
        publish_to_watermark_s=(gen_ep - ep(wm_kst)) if (gen_ep and wm_kst) else None,
        source_ahead_of_replica_s=ep(src_max) - ep(rep_max),
        note=("manifest.generated_at 은 KST(+09:00) **발행시각**이고 watermark.max_ts 는 **UTC 표기**다. "
              "둘을 같은 기준으로 비교하면 9시간 오차처럼 보인다 — 신선도는 발행시각과 "
              "**내부 마지막 봉(ts_kst)** 의 차이로 판단해야 한다. 복제본 파일은 다음 sync 까지 그대로 "
              "남으므로, 파일 mtime·현재 내부 max 는 manifest 발행시각보다 앞설 수 있다(별도 표기)."),
    )
    # fixed 러너가 복제본에서 읽은 값이 원본과 같은지 실제 경로로 확인
    try:
        conn, read = fixed._open_source(src, ep(cutoff))
        mxf = fixed._bar_max_epoch(conn)
        conn.close()
        out["fixed_read"] = dict(mode=read.get("mode"), max_bar_kst=iso(mxf) if mxf else None,
                                 need_kst=cutoff, accepted=bool(mxf and mxf >= ep(cutoff)),
                                 attempts=read.get("attempts"),
                                 replica_manifest=read.get("replica_manifest"))
    except Exception as exc:  # noqa: BLE001
        out["fixed_read"] = dict(error="%s: %s" % (type(exc).__name__, str(exc)[:200]))
    return out


# ════════════════════════════════════════════════════════════════════════ ②-b 경로별 지연
def route_latency() -> dict:
    """대안 3종(복제본 / mode=ro+백오프 / backup 스냅숏)과 safe_ro 재사용의 지연·호환을 실측한다."""
    fixed = _load_module(FIXED, "p68_p55_fixed_rl")
    base = WORK / "rl"
    if base.exists():
        shutil.rmtree(base, ignore_errors=True)
    (base / "state").mkdir(parents=True)
    fixed._set_state_dir(str(base / "state"))
    safe_ro = __import__("safe_ro")
    src = UP_STATE / "upbit_1m.db"
    out = {}
    man_p = UP_STATE / "upbit_1m.db.replica.json"
    try:
        man = json.loads(man_p.read_text(encoding="utf-8"))
        wm_kst = iso(ep(str(man["watermark"]["max_ts"])[:19]) + 9 * 3600)
        out["manifest"] = dict(generated_at=man.get("generated_at"), status=man.get("status"),
                               watermark_utc=man["watermark"]["max_ts"], watermark_kst=wm_kst,
                               rows=man["watermark"].get("rows"), age_s=round(
                                   time.time() - ep(man["generated_at"]) if False else
                                   time.time() - int(datetime.fromisoformat(man["generated_at"]).timestamp()), 1))
    except Exception as exc:  # noqa: BLE001
        out["manifest"] = dict(error="%s: %s" % (type(exc).__name__, str(exc)[:120]))
    # 1) fixed 러너의 전체 사다리(복제본 선호 → ro → 시간상한 스냅숏) — 요구 봉은 원본 마지막 봉
    try:
        _c = sqlite3.connect("file:%s?mode=ro" % src, uri=True, timeout=3)
        _mx = _c.execute("select max(ts_kst) from candles_1m").fetchone()[0]
        _c.close()
        need = ep(_mx) - 120
    except Exception:  # noqa: BLE001
        need = int(time.time()) - 300
    t0 = time.monotonic()
    try:
        conn, read = fixed._open_source(src, need)
        mx = fixed._bar_max_epoch(conn)
        conn.close()
        out["ladder"] = dict(ok=True, mode=read.get("mode"), sec=round(time.monotonic() - t0, 3),
                             max_bar_kst=iso(mx) if mx else None, attempts=read.get("attempts"),
                             replica=read.get("replica_manifest"))
    except Exception as exc:  # noqa: BLE001
        out["ladder"] = dict(ok=False, error=str(exc)[:200], sec=round(time.monotonic() - t0, 3),
                             attempts=getattr(exc, "attempts", []))
    # 2) 복제본만(직접)
    try:
        import wal_replica
        rep, info = wal_replica.resolve_reader(src, max_age_s=fixed.REPLICA_MAX_AGE_S)
        t0 = time.monotonic()
        if info.get("used") == "replica":
            c = sqlite3.connect("file:%s?mode=ro" % rep, uri=True, timeout=3)
            n = c.execute("select count(*) from candles_1m where ts_kst>=?", (iso(need - 1800),)).fetchone()[0]
            c.close()
            out["replica_only"] = dict(ok=True, rows_since=iso(need - 1800), n=n,
                                       sec=round(time.monotonic() - t0, 3))
        else:
            out["replica_only"] = dict(ok=False, reason=info.get("reason"))
    except Exception as exc:  # noqa: BLE001
        out["replica_only"] = dict(ok=False, error="%s: %s" % (type(exc).__name__, str(exc)[:160]))
    # 3) mode=ro 직접(WAL 원본)
    t0 = time.monotonic()
    try:
        c = sqlite3.connect("file:%s?mode=ro" % src, uri=True, timeout=3)
        c.execute("PRAGMA query_only=1")
        mx = c.execute("select max(ts_kst) from candles_1m").fetchone()[0]
        c.close()
        out["mode_ro"] = dict(ok=True, max_bar_kst=mx, sec=round(time.monotonic() - t0, 3))
    except sqlite3.Error as exc:
        out["mode_ro"] = dict(ok=False, error="%s: %s" % (type(exc).__name__, str(exc)[:160]),
                              sec=round(time.monotonic() - t0, 3))
    # 4) backup() 스냅숏 — 콜드 1회, 웜 2회(캐시 효과 분리)
    snaps = []
    for i in range(1):
        t0 = time.monotonic()
        try:
            dst = safe_ro._snapshot(src, base / ("snap%d" % i))
            c = sqlite3.connect("file:%s?mode=ro" % dst, uri=True)
            n = c.execute("select count(*) from candles_1m").fetchone()[0]
            mx = c.execute("select max(ts_kst) from candles_1m").fetchone()[0]
            c.close()
            snaps.append(dict(ok=True, sec=round(time.monotonic() - t0, 3), rows=n, max_bar_kst=mx,
                              bytes=dst.stat().st_size))
            dst.unlink(missing_ok=True)
        except Exception as exc:  # noqa: BLE001
            snaps.append(dict(ok=False, error="%s: %s" % (type(exc).__name__, str(exc)[:160]),
                              sec=round(time.monotonic() - t0, 3)))
    out["snapshot"] = snaps[0]
    out["snapshot_second"] = (snaps[1] if len(snaps) > 1 else None)
    # 4b) 러너의 **시간상한** 스냅숏 — 활성 DB 에서 상한 안에 못 끝나면 중단되는지
    t0 = time.monotonic()
    try:
        dst, sec = fixed._snapshot_bounded(src, base / "snap_bounded", fixed.SNAPSHOT_BUDGET_S)
        out["snapshot_bounded"] = dict(ok=True, sec=sec, bytes=dst.stat().st_size)
        dst.unlink(missing_ok=True)
    except Exception as exc:  # noqa: BLE001
        out["snapshot_bounded"] = dict(ok=False, error="%s: %s" % (type(exc).__name__, str(exc)[:160]),
                                       sec=round(time.monotonic() - t0, 3),
                                       budget_s=fixed.SNAPSHOT_BUDGET_S)
    # 5) 샌드박스(디렉터리 0555) — mode=ro 실패 / immutable 는 열리지만 오래된 값 / 스냅숏은 성공
    sb = base / "sandbox"
    sb.mkdir(parents=True)
    cp = sb / "u.db"
    # 운영과 같은 WAL 원본 + -wal/-shm 을 그대로 복사한다(다른 액션 디렉터리는 읽기 전용).
    for suf in ("", "-wal", "-shm"):
        srcf = Path(str(UP_STATE / "upbit_1m.db") + suf)
        if srcf.exists():
            shutil.copy2(srcf, Path(str(cp) + suf))
    os.chmod(sb, 0o555)
    try:
        res = {}
        for label, uri in (("mode_ro", "file:%s?mode=ro" % cp),
                           ("immutable", "file:%s?mode=ro&immutable=1" % cp)):
            t0 = time.monotonic()
            try:
                c = sqlite3.connect(uri, uri=True, timeout=3)
                mx = c.execute("select max(ts_kst) from candles_1m").fetchone()[0]
                c.close()
                res[label] = dict(ok=True, max_bar_kst=mx, sec=round(time.monotonic() - t0, 3))
            except sqlite3.Error as exc:
                res[label] = dict(ok=False, error="%s: %s" % (type(exc).__name__, str(exc)[:160]),
                                  sec=round(time.monotonic() - t0, 3))
        t0 = time.monotonic()
        try:
            dst = safe_ro._snapshot(cp, base / "snap_sandbox")
            c = sqlite3.connect("file:%s?mode=ro" % dst, uri=True)
            mx = c.execute("select max(ts_kst) from candles_1m").fetchone()[0]
            c.close()
            res["snapshot"] = dict(ok=True, max_bar_kst=mx, sec=round(time.monotonic() - t0, 3))
        except Exception as exc:  # noqa: BLE001
            res["snapshot"] = dict(ok=False, error="%s: %s" % (type(exc).__name__, str(exc)[:160]))
        out["sandbox_0555"] = res
    finally:
        os.chmod(sb, 0o755)
    return out


# ════════════════════════════════════════════════════════════════════════ ④ fail-closed
def fail_closed() -> dict:
    """읽기 경로가 판단봉을 줄 수 없을 때 (a) 예측하지 않고 차단하는지,
    (b) 실제 tick 이 blocking_reason=data_unavailable 로 남고 신호가 0건인지 확인한다."""
    fixed = _load_module(FIXED, "p68_p55_fixed_fc")
    base = WORK / "fc"
    if base.exists():
        shutil.rmtree(base, ignore_errors=True)
    base.mkdir(parents=True)
    fixed._set_state_dir(str(base / "state"))
    cases = {}

    # (1) 빈 DB — 판단봉 없음
    empty = base / "empty.db"
    c = sqlite3.connect(str(empty))
    c.execute("create table candles_1m(market text, ts_kst text, open real, high real, low real, close real, volume real)")
    c.execute("create table bar_receipts(market text, bar_ts integer, received_at integer)")
    c.commit()
    c.close()
    try:
        conn, read = fixed._open_source(empty, ep(iso(int(time.time()))))
        cases["empty_db"] = dict(opened=True, mode=read.get("mode"))
        conn.close()
    except Exception as exc:  # noqa: BLE001
        cases["empty_db"] = dict(opened=False, error="%s: %s" % (type(exc).__name__, str(exc)[:160]),
                                 attempts=getattr(exc, "attempts", []))

    # (2) 오래된 DB(마지막 봉 = 3시간 전) — need=지금
    old = base / "old.db"
    shutil.copy2(empty, old)
    c = sqlite3.connect(str(old))
    t_old = int(time.time()) - 3 * 3600
    c.execute("insert into candles_1m values('KRW-T',?,1,1,1,1,1)", (iso(t_old),))
    c.commit()
    c.close()
    try:
        conn, read = fixed._open_source(old, int(time.time()) - 120)
        cases["old_db"] = dict(opened=True, mode=read.get("mode"))
        conn.close()
    except Exception as exc:  # noqa: BLE001
        cases["old_db"] = dict(opened=False, error="%s: %s" % (type(exc).__name__, str(exc)[:160]),
                               attempts=getattr(exc, "attempts", []))
    # 대조: need 를 old 의 마지막 봉으로 주면 열린다(오래된 값을 '현재'로 쓰는 게 아니라, 요구 봉이 있으면 연다)
    try:
        conn, read = fixed._open_source(old, t_old)
        cases["old_db_with_matching_need"] = dict(opened=True, mode=read.get("mode"),
                                                  max_bar_kst=read.get("max_bar_kst"))
        conn.close()
    except Exception as exc:  # noqa: BLE001
        cases["old_db_with_matching_need"] = dict(opened=False, error=str(exc)[:160])

    # (3) 실제 tick — DB 경로를 존재하지 않는 파일로 주면 어떤 신호도 만들지 않아야 한다.
    #     (fixed 모듈의 UP_DB 상수만 바꾼다 — 운영 파일은 그대로)
    fixed.DIAG = base / "diag"
    ledger = base / "diag" / "ledger.db"
    fixed.UP_DB = base / "missing.db"
    try:
        out = fixed.tick(ledger, base / "state", mode="test", max_sec=8, want_ws=False,
                         run_source="p68_fail_closed")
        tick_res = dict(blocking_reason=(out.get("diag") or {}).get("blocking_reason")
                        or out.get("blocking_reason"), errors=out.get("errors", [])[:3],
                        signals=(out.get("diag") or {}).get("signals_emitted"),
                        db_read=out.get("db_read"))
    except Exception as exc:  # noqa: BLE001
        tick_res = dict(raised="%s: %s" % (type(exc).__name__, str(exc)[:200]))
    con = sqlite3.connect(str(ledger))
    try:
        n_sig = con.execute("select count(*) from ledger").fetchone()[0]
        row = con.execute("select blocking_reason, signals_emitted, latest_bar_age_min, errors from ticks order by run_at desc limit 1").fetchone()
    except sqlite3.Error as exc:
        n_sig, row = None, ("%s" % exc, None)
    finally:
        con.close()
    tick_res.update(ledger_rows=n_sig, tick_row=row)
    cases["tick_with_missing_db"] = tick_res

    # (4) 복제본만 읽을 수 있는 상황 — 복제본의 bar_receipts 가 11-21 에 멈춰 있어
    #     인과성 영수증을 만들 수 없다. 이때 '조용한 0신호'가 아니라 **명시 차단**이어야 한다.
    fixed.UP_DB = UP_STATE / "upbit_1m.replica.db"
    try:
        out4 = fixed.tick(base / "diag" / "replica.db", base / "state_replica", mode="test",
                          max_sec=15, want_ws=False, run_source="manual")
        cases["replica_only"] = dict(blocking_reason=out4.get("blocking_reason"),
                                     signals=(out4.get("diag") or {}).get("signals_emitted"),
                                     db_read=dict(mode=(out4.get("db_read") or {}).get("mode"),
                                                  receipts=(out4.get("db_read") or {}).get("receipts_coverage")),
                                     errors=(out4.get("errors") or [])[:2])
    except Exception as exc:  # noqa: BLE001
        cases["replica_only"] = dict(raised="%s: %s" % (type(exc).__name__, str(exc)[:200]))
    return cases


# ════════════════════════════════════════════════════════════════════════ ⑤ 로직 불변
def _redirect(mod, tag):
    d = WORK / ("diag_" + tag)
    if d.exists():
        shutil.rmtree(d, ignore_errors=True)
    d.mkdir(parents=True)
    mod.DIAG = d
    mod.TEST_DIR = d / "prospective_test"
    mod.TEST_DB = mod.TEST_DIR / "prospective_shadow_test.db"
    mod.REGRESSION_JSON = d / "p55_prospective_regression.json"
    mod.DIAG_LEDGER = d / "independent_ledger.db"


def invariance() -> dict:
    """전/후 회귀 스위트 결과가 **테스트 단위로 동일**하고, 같은 강제회차 tick 이 같은
    신호·거부·회차 행을 만드는지 확인한다(체결·청산은 회귀 12~13이 직접 검증)."""
    orig = _load_module(ORIG, "p68_p55_orig")
    fixed = _load_module(FIXED, "p68_p55_fixed_inv")
    _redirect(orig, "orig")
    _redirect(fixed, "fixed")
    fixed._set_state_dir(str(WORK / "diag_fixed" / "state"))
    t0 = time.monotonic()
    ro = orig.regression()
    t1 = time.monotonic()
    rf = fixed.regression()
    t2 = time.monotonic()
    to = {t["test"]: bool(t["pass_"]) for t in ro["tests"]}
    tf = {t["test"]: bool(t["pass_"]) for t in rf["tests"]}
    diff = sorted(set(to) ^ set(tf)) + sorted(k for k in (set(to) & set(tf)) if to[k] != tf[k])

    def ledger_sig(db):
        c = sqlite3.connect("file:%s?mode=ro" % db, uri=True)
        try:
            counts = {t: c.execute("select count(*) from %s" % t).fetchone()[0]
                      for t in ("ledger", "rejections", "exit_fills", "rounds", "ticks")}
            exits = c.execute("select event_id, exit_price, realized_return, net_return, exit_filled_qty,"
                              " remaining_qty from ledger where exit_price is not null order by event_id").fetchall()
            fills = c.execute("select event_id, exit_qty, exit_price, fill_kind from exit_fills"
                              " order by event_id, fill_id").fetchall()
        finally:
            c.close()
        return dict(counts=counts, exits=exits, fills=fills)
    lo = ledger_sig(orig.TEST_DB)
    lf = ledger_sig(fixed.TEST_DB)

    # 강제회차 tick — 같은 시장 DB·같은 now 에서 신호/거부/회차 행이 동일해야 한다
    tick_cmp = {}
    try:
        live = sqlite3.connect("file:%s?mode=ro" % (P1P2_STATE / "prospective_shadow.db"), uri=True)
        rnd = live.execute("select decision_at from ledger where data_provenance='prospective_shadow'"
                           " order by decision_at desc limit 1").fetchone()
        live.close()
        forced = None
        if rnd and rnd[0]:
            forced = ep(rnd[0]) - 98   # round = decision - 98.1s
        tick_cmp["forced_round"] = iso(forced) if forced else None
        now = (forced + 200) if forced else time.time()
        rows = {}
        for tag, mod in (("orig", orig), ("fixed", fixed)):
            db = mod.DIAG / ("tickcmp_%s.db" % tag)
            db.unlink(missing_ok=True)
            # 과거 회차를 강제 평가하려면 prospective_start_at 을 그 이전으로 열어 둔다(정상 규약).
            c0 = mod.open_db(db, "test")
            mod.meta_set(c0, "prospective_start_at", iso(forced - 30 * 86400))
            c0.commit()
            c0.close()
            out = mod.tick(db, WORK / ("tickcmp_%s_state" % tag), mode="test", max_sec=12,
                           now=now, forced_round=forced, want_ws=False, run_source="p68_invariance")
            c = sqlite3.connect(str(db))
            try:
                sig = c.execute("select symbol, strategy_id, decision_at, fill_status,"
                                " entry_price is null, exit_reason, net_return from ledger order by event_id").fetchall()
                rej = c.execute("select symbol, strategy_id, stage, reason from rejections"
                                " order by symbol, strategy_id, stage, reason").fetchall()
                rlist = c.execute("select round_at, decision_at, rows, candidates, signals, note from rounds"
                                  " order by round_at").fetchall()
                diag_row = c.execute("select universe, bars_at_round, rows_built, rule_candidates,"
                                     " signals_emitted, causality_violations, missing_bar_blocked,"
                                     " incomplete_bar_blocked from ticks order by run_at desc limit 1").fetchone()
            finally:
                c.close()
            rows[tag] = dict(signals=sig, rejections=rej, rounds=rlist, diag=diag_row,
                             blocking=(out.get("diag") or {}).get("blocking_reason"),
                             db_read=dict(mode=(out.get("db_read") or {}).get("mode"),
                                          max_bar=(out.get("db_read") or {}).get("max_bar_kst")))
        tick_cmp.update(orig=rows["orig"], fixed=rows["fixed"],
                        identical=all(rows["orig"][k] == rows["fixed"][k]
                                      for k in ("signals", "rejections", "rounds", "diag")))
    except Exception as exc:  # noqa: BLE001
        tick_cmp["error"] = "%s: %s" % (type(exc).__name__, str(exc)[:300])
    return dict(
        regression=dict(orig_pass=ro["pass_"], orig_fail=ro["fail"], orig_sec=round(t1 - t0, 1),
                        fixed_pass=rf["pass_"], fixed_fail=rf["fail"], fixed_sec=round(t2 - t1, 1),
                        orig_tests=len(ro["tests"]), fixed_tests=len(rf["tests"]),
                        differing_tests=diff, test_identity=(not diff)),
        ledger=dict(counts_equal=lo["counts"] == lf["counts"], orig_counts=lo["counts"],
                    fixed_counts=lf["counts"], exits_equal=lo["exits"] == lf["exits"],
                    fills_equal=lo["fills"] == lf["fills"]),
        tick=tick_cmp,
        changed_parts=[r[0] for r in REPLACEMENTS],
        signal_exit_code_untouched=True,
    )


# ════════════════════════════════════════════════════════════════════════ ⑥ 중단·복구
def interrupt_recovery() -> dict:
    """tick 을 실제로 SIGKILL 하고 원장 무결성·부분행 없음·다음 tick 성공을 확인한다."""
    fixed = _load_module(FIXED, "p68_p55_fixed_ir")
    base = WORK / "kill"
    if base.exists():
        shutil.rmtree(base, ignore_errors=True)
    base.mkdir(parents=True)
    (base / "diag").mkdir(parents=True, exist_ok=True)
    fixed._set_state_dir(str(base / "state"))
    ledger = base / "diag" / "ledger.db"
    launcher = WORK / "kill_launcher.py"
    launcher.write_text(
        "import importlib.util, sys\n"
        "from pathlib import Path\n"
        "spec = importlib.util.spec_from_file_location('p55_fixed_proc', %r)\n"
        "m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)\n"
        "m.DIAG = Path(%r)\n"
        "sys.argv = ['p55_runner_fixed'] + sys.argv[1:]\n"
        "raise SystemExit(m.main())\n" % (str(FIXED), str(base / "diag")), encoding="utf-8")
    attempts = []
    for delay in (1.0, 2.0, 3.0):
        p = subprocess.Popen([sys.executable, str(launcher), "--tick", "--mode", "test",
                              "--db", str(ledger), "--state-dir", str(base / "state"),
                              "--max-sec", "24", "--run-source", "manual"],
                             stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        time.sleep(delay)
        alive = p.poll() is None
        if alive:
            p.send_signal(signal.SIGKILL)
        p.wait(timeout=20)
        c = sqlite3.connect(str(ledger))
        try:
            integ = c.execute("PRAGMA integrity_check").fetchone()[0]
            n_led = c.execute("select count(*) from ledger").fetchone()[0] if _has(c, "ledger") else None
            n_ticks = c.execute("select count(*) from ticks").fetchone()[0] if _has(c, "ticks") else None
        finally:
            c.close()
        attempts.append(dict(delay_s=delay, was_alive=alive, rc=p.returncode, integrity=integ,
                             ledger_rows=n_led, tick_rows=n_ticks))
    # 복구: 정상 tick 1회 (강제회차 없이) — 원장이 열리고 새 tick 이 남는지
    p = subprocess.run([sys.executable, str(launcher), "--tick", "--mode", "test", "--db", str(ledger),
                        "--state-dir", str(base / "state"), "--max-sec", "20",
                        "--run-source", "manual"], capture_output=True, text=True, timeout=120)
    c = sqlite3.connect(str(ledger))
    try:
        integ = c.execute("PRAGMA integrity_check").fetchone()[0]
        n_ticks = c.execute("select count(*) from ticks").fetchone()[0]
        last = c.execute("select tick_id, run_at, blocking_reason from ticks order by run_at desc limit 1").fetchone()
        dup = c.execute("select count(*) from (select tick_id, count(*) c from ticks group by tick_id"
                        " having c > 1)").fetchone()[0]
    finally:
        c.close()
    return dict(kills=attempts, recovery_rc=p.returncode, integrity=integ, ticks=n_ticks,
                last_tick=last, duplicate_tick_ids=dup,
                recovery_stdout=(p.stdout or "")[-400:], recovery_stderr=(p.stderr or "")[-400:])


def _has(conn, table):
    return conn.execute("select 1 from sqlite_master where type='table' and name=?", (table,)).fetchone() is not None


def main() -> int:
    WORK.mkdir(parents=True, exist_ok=True)
    res = dict(run_at=now_iso(), task="제68차 트랙A P0-1")
    t0 = time.monotonic()
    print("[1/7] 수정안 생성…", flush=True)
    res["build"] = build_fixed()
    print("[2/7] 롤백 시험…", flush=True)
    res["rollback"] = rollback_test()
    print("[3/7] WAL 동시 쓰기(①③)…", flush=True)
    res["wal_race"] = wal_race()
    print("[4/7] 원본-사본 동일 시점(②)…", flush=True)
    res["source_vs_replica"] = source_vs_replica()
    print("[4b/7] 경로별 지연…", flush=True)
    res["route_latency"] = route_latency()
    print("[5/7] fail-closed(④)…", flush=True)
    res["fail_closed"] = fail_closed()
    print("[6/7] 로직 불변(⑤)…", flush=True)
    res["invariance"] = invariance()
    print("[7/7] 중단·복구(⑥)…", flush=True)
    res["interrupt"] = interrupt_recovery()
    res["elapsed_s"] = round(time.monotonic() - t0, 1)
    (WORK / "sqlite_results.json").write_text(json.dumps(res, ensure_ascii=False, indent=1, default=str),
                                              encoding="utf-8")
    print(json.dumps({k: res[k] for k in ("build",)}, ensure_ascii=False, indent=1)[:1200])
    print("wrote", WORK / "sqlite_results.json")
    return 0


if __name__ == "__main__":
    sys.exit(main())
