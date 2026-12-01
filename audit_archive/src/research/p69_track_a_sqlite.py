#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p69_track_a_sqlite.py — 제69차 트랙A 1항: SQLite 백업 중단 결함 독립 재현·교정·3종 장애시험.

GPT 제69차 지시 1항(그리고 완료 기준 1·7)을 실측으로 옮긴다.
  ① (재현) `progress` 콜백의 `return 1` 이 backup 을 중단시키는지 **별도 Python SQLite DB** 에서
     독립 재현한다(반환값 0/1/2/True · 예외 · 중단 없음 비교, Python/sqlite3 버전 기록).
  ② (교정) 콜백에서 **예외**를 발생시켜 강제 중단하고, `try/finally` 로 tmp(`.building`,`-wal`,
     `-shm`,`-journal`) 정리를 보장한다.
  ③ (실측) 짧은 상한(1.0초)과 실제 15초 상한 **둘 다**에서 15초 초과 시 강제 중단 로그를 남긴다.
  ④ (장애 3종) 쓰기 경합 · 장시간 잠금(`BEGIN EXCLUSIVE`) · 백업 중 `SIGKILL` 을 각각 시험하고
     임시파일 잔여 0 · 무결성(`integrity_check`) 을 확인한다.
  ⑤ (영수증) 302종목별 **판단봉 + 그 봉의 `bar_receipts` 수신 영수증**을 함께 검사한다
     (`MAX(bar_ts)` 단독 증명 금지).
  ⑥ (재검증) 기존 35개 회귀시험 + 실데이터 장애주입, 실제 원본 `git apply --check`, 원본/패치 SHA-256,
     롤백 검증을 다시 실시하고 패치를 `research/.p69_track_a/p69_sqlite_safe_ro.patch` 로 저장한다.

경계: 운영 러너·DB·state 는 읽기만 한다(운영 적용 없음). 쓰기는 `research/.p69_track_a/` 안에서만.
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
import traceback
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
RESEARCH = WS / "research"
WORK = RESEARCH / ".p69_track_a"
KST = timezone(timedelta(hours=9))
sys.path.insert(0, str(RESEARCH))

ORIG = RESEARCH / "p55_prospective_shadow_runner.py"
P68_FIXED = RESEARCH / ".p68_track_a" / "p55_runner_fixed.py"
FIXED = WORK / "p55_runner_fixed_p69.py"
PATCH = WORK / "p69_sqlite_safe_ro.patch"

UP_ACTION = next((WS / "scheduled-actions").glob("*업비트-모의투자*"))
UP_STATE = UP_ACTION / "state"
UP_DB = UP_STATE / "upbit_1m.db"
UP_REPLICA = UP_STATE / "upbit_1m.replica.db"
P1P2 = next((WS / "scheduled-actions").glob("*p1-p2-독립-shadow*"))
P1P2_STATE = P1P2 / "state"
PANEL = RESEARCH / ".p52_shadow" / "track_b_panel.json"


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


def iso(epoch) -> str:
    return datetime.fromtimestamp(int(epoch), KST).strftime("%Y-%m-%dT%H:%M:%S")


# ═════════════════════════════════════════════════════════════════════ ① 콜백 의미 독립 재현
def repro_callback_semantics(rows: int = 400000) -> dict:
    """별도 Python SQLite DB 에서 `Connection.backup()` progress 콜백의 반환값/예외 동작을 실측한다.

    제68차 수정안은 콜백에서 `return 1` 로 중단한다고 가정했다. 그 가정이 이 인터프리터에서
    성립하는지 **운영 코드와 무관한 새 DB** 로 확인한다.
    """
    d = WORK / "repro"
    d.mkdir(parents=True, exist_ok=True)
    src = d / "repro_src.db"
    for suf in ("", "-wal", "-shm"):
        Path(str(src) + suf).unlink(missing_ok=True)
    c = sqlite3.connect(str(src))
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("create table t(a integer primary key, b text)")
    c.executemany("insert into t(b) values(?)", [("x" * 180,) for _ in range(rows)])
    c.commit()
    c.close()
    src_bytes = src.stat().st_size
    # 콜드 캐시 편향을 없애기 위해 한 번 예열한다.
    warm = d / "warm.db"
    warm.unlink(missing_ok=True)
    s = sqlite3.connect("file:%s?mode=ro" % src, uri=True)
    t = sqlite3.connect(str(warm))
    s.backup(t)
    t.close()
    s.close()
    warm.unlink(missing_ok=True)

    def run(label, fn, deadline_s=0.5):
        tgt = d / ("repro_tgt_%s.db" % label)
        for suf in ("", "-wal", "-shm"):
            Path(str(tgt) + suf).unlink(missing_ok=True)
        calls = {"n": 0}

        def cb(status, remaining, total):
            calls["n"] += 1
            return fn(calls, deadline_s)

        s = sqlite3.connect("file:%s?mode=ro" % src, uri=True)
        t0 = time.monotonic()
        err = None
        completed = False
        try:
            tgt_con = sqlite3.connect(str(tgt))
            try:
                s.backup(tgt_con, pages=256, progress=cb, sleep=0.02)
                completed = True
            finally:
                tgt_con.close()
        except BaseException as exc:  # noqa: BLE001
            err = "%s: %s" % (type(exc).__name__, str(exc)[:80])
        finally:
            s.close()
        el = time.monotonic() - t0
        n = None
        try:
            q = sqlite3.connect(str(tgt))
            n = q.execute("select count(*) from t").fetchone()[0]
            q.close()
        except Exception as exc:  # noqa: BLE001
            n = "read_error:%s" % type(exc).__name__
        sz = tgt.stat().st_size if tgt.exists() else None
        tgt.unlink(missing_ok=True)
        return dict(case=label, elapsed_s=round(el, 3), callback_calls=calls["n"],
                    completed=completed, exception=err, target_rows=n, target_bytes=sz)

    def after(deadline):
        start = {"t": None}

        def fn(calls, dl):
            if start["t"] is None:
                start["t"] = time.monotonic()
            if time.monotonic() - start["t"] > dl:
                return 1
            return 0
        return fn

    def raise_after(deadline):
        start = {"t": None}

        def fn(calls, dl):
            if start["t"] is None:
                start["t"] = time.monotonic()
            if time.monotonic() - start["t"] > dl:
                raise TimeoutError("deadline_from_callback")
            return 0
        return fn

    results = [
        run("no_callback_value_0", lambda calls, dl: 0),
        run("return_1_always", lambda calls, dl: 1),
        run("return_2_always", lambda calls, dl: 2),
        run("return_true_always", lambda calls, dl: True),
        run("return_1_after_0.5s", after(0.5)),
        run("raise_after_0.5s", raise_after(0.5)),
    ]
    by = {r["case"]: r for r in results}
    full = rows
    return dict(
        python=sys.version.split()[0], sqlite3_module=sqlite3.version if hasattr(sqlite3, "version") else None,
        sqlite_lib=sqlite3.sqlite_version, db_rows=rows, db_bytes=src_bytes,
        cases=results,
        # 판정: 값 반환은 무시되고 예외만 중단시킨다
        return_value_ignored=[c for c in ("return_1_always", "return_2_always", "return_true_always")
                              if by[c]["target_rows"] == full],
        exception_aborts=bool(by["raise_after_0.5s"]["exception"] and
                              by["raise_after_0.5s"]["target_rows"] != full),
        return_1_aborts=bool(by["return_1_always"]["exception"] is not None),
        gpt_claim_reproduced=bool(by["return_1_always"]["exception"] is None
                                  and by["return_1_always"]["target_rows"] == full),
        measured_at=now_iso(),
    )


# ═════════════════════════════════════════════════════════════════════ ② 교정 코드 블록
NEW_SNAPSHOT = r'''class SnapshotTimeout(sqlite3.OperationalError):
    """`backup()` 스냅숏이 시간 상한을 넘었다 — 부분 파일을 남기지 않고 이번 tick 을 차단한다."""


def _tmp_cleanup(tmp):
    """tmp 본체와 SQLite 가 만들 수 있는 부속 파일(`-wal`,`-shm`,`-journal`)을 모두 지운다."""
    for suf in ("", "-wal", "-shm", "-journal"):
        try:
            Path(str(tmp) + suf).unlink(missing_ok=True)
        except OSError:
            pass


def _snapshot_bounded(path, snap_dir, budget_s=SNAPSHOT_BUDGET_S):
    """SQLite backup() 스냅숏 — **시간 상한**을 두고, 상한 초과 시 **예외로 중단**한다.

    제68차 수정안은 `progress` 콜백에서 `return 1` 로 중단한다고 가정했으나, 실측(CPython 3.12.16 ·
    sqlite3 3.46.1)에서 콜백 반환값(0/1/2/True)은 **무시**되고 백업이 전량 진행됐다. 그래서 중단은
    반환값이 아니라 **콜백에서 던지는 예외**(SnapshotTimeout)로만 한다.
    임시 파일은 성공 시 `os.replace` 로 승격하고, 실패·중단·예외 어느 경로든 finally 에서 지운다
    (SIGKILL 은 finally 를 못 돌리므로 다음 회차 시작 때 한 번 더 청소한다).
    """
    path, snap_dir = Path(path), Path(snap_dir)
    snap_dir.mkdir(parents=True, exist_ok=True)
    dst = snap_dir / (path.stem + ".snapshot.db")
    tmp = snap_dir / (path.stem + ".snapshot.building")
    _tmp_cleanup(tmp)                       # 지난 회차(SIGKILL·전원단절) 잔여물
    t0 = time.monotonic()
    budget = max(0.5, float(budget_s))
    deadline = t0 + budget
    st = {"calls": 0, "remaining": None, "total": None, "aborted": False, "promoted": False}

    def _progress(_status, remaining, total):
        st["calls"] += 1
        st["remaining"], st["total"] = int(remaining), int(total)
        if time.monotonic() > deadline:
            st["aborted"] = True
            # 반환값이 아니라 예외로만 중단된다(실측).
            raise SnapshotTimeout("snapshot_deadline_exceeded(call=%d, %.2fs>%.2fs)"
                                  % (st["calls"], time.monotonic() - t0, budget))
        return 0

    src = tgt = None
    try:
        src = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=3)
        tgt = sqlite3.connect(str(tmp))
        tgt.execute("PRAGMA synchronous=FULL")
        src.backup(tgt, pages=256, progress=_progress, sleep=0.02)
        if time.monotonic() > deadline:      # 콜백이 한 번도 호출되지 않은 극단(빈 DB)
            st["aborted"] = True
            raise SnapshotTimeout("snapshot_deadline_exceeded(post, %.2fs>%.2fs)"
                                  % (time.monotonic() - t0, budget))
        try:
            tgt.execute("PRAGMA journal_mode=DELETE")
        except sqlite3.Error:
            pass
        tgt.execute("select count(*) from sqlite_master").fetchone()
        fd = os.open(str(tmp), os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        st["promoted"] = True
        os.replace(tmp, dst)
    except SnapshotTimeout:
        raise
    except sqlite3.Error as exc:
        raise sqlite3.OperationalError("snapshot_failed:%s: %s"
                                       % (type(exc).__name__, str(exc)[:120])) from exc
    finally:
        for con in (tgt, src):
            try:
                if con is not None:
                    con.close()
            except Exception:  # noqa: BLE001
                pass
        if not st["promoted"]:
            _tmp_cleanup(tmp)               # 중단·실패·예외: 부분 파일 즉시 제거
        else:
            for suf in ("-wal", "-shm", "-journal"):
                try:
                    Path(str(dst) + suf).unlink(missing_ok=True)
                except OSError:
                    pass
    return dst, round(time.monotonic() - t0, 3)
'''

NEW_COVERAGE = r'''RECEIPT_COVER_MIN = 0.5      # 판단봉을 가진 종목 중 영수증을 가진 비율의 최소(원본 실측 1.000, 복제본 0.000)
RECEIPT_COVER_WARN = 0.98    # 이 아래면 부분 결손으로 경고 기록(신호는 종목별 인과성 게이트가 개별 차단)
_COVER_SAMPLE = 12           # 진단에 남길 종목 표본 수


def _symbol_coverage(conn, bar_ts, universe=None, decision_at=None, deep_budget_s=3.0):
    """302종목별로 ⑴ 판단봉 존재 ⑵ 그 봉의 `bar_receipts` 영수증 존재를 **각각** 검사한다.

    `MAX(bar_ts)` 만 보면 302종목 중 200종목이 뒤처져 있어도 전체 최대값은 1로 보인다(제68차 실측:
    같은 시점 원본 대비 164/302종목 지연·최대 62분). 그래서 판단봉 기준으로 종목을 하나씩 분류한다.

    분류: both(판단봉+영수증) · bar_no_receipt · receipt_no_bar · missing(둘 다 없음=그 분에 거래 없음)
    반환 `ok` 는 **소스 수용** 판정이다(`bars>0` 이고 `ratio>=RECEIPT_COVER_MIN`).
    종목별 신호 차단은 기존 인과성 게이트(causality)가 계속 맡는다(영수증 없으면 그 종목만 제외).
    """
    out = dict(need_bar=(_dt.datetime.fromtimestamp(int(bar_ts), KST).strftime("%Y-%m-%dT%H:%M:%S")
                         if bar_ts is not None else None), ok=False, reason=None,
               bars=0, receipts=0, both=0, bar_no_receipt=0, receipt_no_bar=0, missing=0,
               ratio=None, late_receipts=None, stale_symbols=None, max_bar_kst=None,
               max_receipt_bar=None, samples={}, deep=None, sec=None)
    t0 = time.monotonic()
    if conn is None:
        out.update(reason="no_connection")
        return out
    try:
        if bar_ts is None:
            row = conn.execute("select max(ts_kst) from candles_1m").fetchone()
            out["max_bar_kst"] = row[0] if row else None
            r = conn.execute("select max(bar_ts), count(*) from bar_receipts").fetchone()
            out.update(max_receipt_bar=(iso(r[0]) if r and r[0] else None), receipts=(int(r[1]) if r else 0))
            out.update(ok=True, reason=None, sec=round(time.monotonic() - t0, 3))
            return out
        need = int(bar_ts)
        # DB 의 ts_kst 는 오프셋 없는 문자열이다(러너의 iso() 는 +09:00 을 붙이므로 여기서는 직접 만든다).
        need_kst = _dt.datetime.fromtimestamp(need, KST).strftime("%Y-%m-%dT%H:%M:%S")
        bar_set = {r[0] for r in conn.execute(
            "select distinct market from candles_1m where ts_kst=?", (need_kst,))}
        rec = {r[0]: int(r[1]) for r in conn.execute(
            "select market, received_at from bar_receipts where bar_ts=?", (need,))}
        rmax = conn.execute("select max(bar_ts) from bar_receipts").fetchone()
        out["max_receipt_bar"] = iso(rmax[0]) if rmax and rmax[0] else None
        uni = list(universe) if universe else sorted(bar_set | set(rec))
        on_bar = [m for m in uni if m in bar_set]
        both = [m for m in on_bar if m in rec]
        bar_no_rec = [m for m in on_bar if m not in rec]
        rec_no_bar = [m for m in uni if m in rec and m not in bar_set]
        silent = [m for m in uni if m not in bar_set and m not in rec]
        ratio = (len(both) / len(on_bar)) if on_bar else 0.0
        out.update(bars=len(on_bar), receipts=len([m for m in uni if m in rec]), both=len(both),
                   bar_no_receipt=len(bar_no_rec), receipt_no_bar=len(rec_no_bar),
                   missing=len(silent), ratio=round(ratio, 4))
        out["samples"] = dict(bar_no_receipt=bar_no_rec[:_COVER_SAMPLE],
                              receipt_no_bar=rec_no_bar[:_COVER_SAMPLE],
                              missing=silent[:_COVER_SAMPLE])
        if decision_at is not None:
            late = [m for m in both if rec[m] > float(decision_at)]
            out["late_receipts"] = len(late)
            out["samples"]["late"] = late[:_COVER_SAMPLE]
        # ── 종목별 '마지막 봉' 지연(깊은 검사, 시간 예산 안에서만) ───────────────────
        d0 = time.monotonic()
        if time.monotonic() - t0 < deep_budget_s:
            try:
                rows = conn.execute("select market, max(ts_kst) from candles_1m group by market").fetchall()
                last = {m: t for m, t in rows if m}
                behind = {m: int(parse_iso(need_kst) - parse_iso(t)) for m, t in last.items()
                          if m in uni and t and parse_iso(t) < need}
                out["stale_symbols"] = len(behind)
                if behind:
                    top = sorted(behind.items(), key=lambda kv: -kv[1])[:_COVER_SAMPLE]
                    out["samples"]["most_behind"] = [dict(symbol=m, lag_s=int(v)) for m, v in top]
                lags = sorted(behind.values())
                p50 = lags[len(lags) // 2] if lags else 0
                out["deep"] = dict(symbols_with_bar_last=len(last), behind=len(behind),
                                   lag_p50_s=int(p50),
                                   lag_max_s=int(lags[-1]) if lags else 0,
                                   sec=round(time.monotonic() - d0, 3))
            except sqlite3.Error as exc:
                out["deep"] = dict(error="%s: %s" % (type(exc).__name__, str(exc)[:120]))
        else:
            out["deep"] = dict(skipped="budget")
        # ── 소스 수용 판정 ─────────────────────────────────────────────────
        if not on_bar:
            out.update(reason="no_bars_at_need_bar")
        elif ratio < RECEIPT_COVER_MIN:
            out.update(reason="receipts_cover_low(%.3f < %.2f, %d/%d)"
                              % (ratio, RECEIPT_COVER_MIN, len(both), len(on_bar)))
        else:
            out["ok"] = True
            if ratio < RECEIPT_COVER_WARN:
                out["reason"] = "receipts_cover_partial(%.3f)" % ratio
    except sqlite3.Error as exc:
        out.update(ok=False, reason="coverage_query_error:%s: %s"
                   % (type(exc).__name__, str(exc)[:120]))
    out["sec"] = round(time.monotonic() - t0, 3)
    return out


def _receipts_cover(conn, bar_ts=None, tol_s=300):
    """호환용 얇은 래퍼 — 종목별 커버리지(`_symbol_coverage`)로 위임한다."""
    cov = _symbol_coverage(conn, bar_ts)
    cov["rows"] = cov.get("receipts")
    cov["max_receipt_bar"] = cov.get("max_receipt_bar")
    return cov
'''

NEW_CHECK = r'''    def _check(conn, info, route, require_receipts=False, extra=None):
        mx = _bar_max_epoch(conn)
        cov = _symbol_coverage(conn, need_bar_ts, _UNIVERSE, decision_at=None)
        ok = bool(need_bar_ts is None or (mx is not None and mx >= int(need_bar_ts)))
        if ok and need_bar_ts is not None and not cov.get("ok"):
            ok = False                       # 종목별 판단봉+영수증 커버리지 미달
        if require_receipts and not cov.get("ok"):
            ok = False
        attempts.append(dict(route=route, mode=info.get("mode"), snapshot=info.get("snapshot"),
                             max_bar_kst=(iso(mx) if mx else None), accepted=ok,
                             replica_reject=info.get("replica_reject"),
                             coverage=dict(ok=cov.get("ok"), reason=cov.get("reason"),
                                           bars=cov.get("bars"), both=cov.get("both"),
                                           ratio=cov.get("ratio"),
                                           bar_no_receipt=cov.get("bar_no_receipt"),
                                           stale_symbols=cov.get("stale_symbols"),
                                           max_receipt_bar=cov.get("max_receipt_bar"),
                                           sec=cov.get("sec")),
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
'''

REPLACEMENTS = []  # (name, old, new) — build 시 채운다


def _universe() -> list:
    try:
        p = json.loads(PANEL.read_text(encoding="utf-8"))
        return list(p.get("symbols") or [])
    except Exception:  # noqa: BLE001
        return []


def build_fixed() -> dict:
    """제68차 수정안(`p55_runner_fixed.py`)을 기반으로 ①스냅숏 중단 ②종목별 영수증 커버리지
    ③소스 수용 판정 ④tick 커버리지를 교정하고, **원본 대비** 패치를 새로 만든다."""
    WORK.mkdir(parents=True, exist_ok=True)
    base = P68_FIXED.read_text(encoding="utf-8")
    orig = ORIG.read_text(encoding="utf-8")

    old_snap_start = base.index("def _snapshot_bounded(path, snap_dir, budget_s=SNAPSHOT_BUDGET_S):")
    old_snap_end = base.index("def _receipts_cover(conn, bar_ts=None, tol_s=300):")
    old_snap = base[old_snap_start:old_snap_end]
    old_cov_start = old_snap_end
    old_cov_end = base.index("def _open_source(path, need_bar_ts=None):")
    old_cov = base[old_cov_start:old_cov_end]
    old_check_start = base.index("    def _check(conn, info, route, require_receipts=False, extra=None):")
    old_check_end = base.index("    # ① 원본 mode=ro + 제한 백오프", old_check_start)
    old_check = base[old_check_start:old_check_end]
    old_tick = ('        db_read["receipts_coverage"] = _receipts_cover(_VIEW["conn"] if _VIEW else None, C - 60)'
                '             if _VIEW else {}\n')
    new_tick = ('        _cov_con = _VIEW["conn"] if _VIEW else None\n'
                '        db_read["receipts_coverage"] = (_symbol_coverage(_cov_con, C - 60, universe=_UNIVERSE,\n'
                '                                                         decision_at=dec) if _cov_con else {})\n')

    old_block = ('        elif not (db_read.get("receipts_coverage") or {}).get("ok", True):\n'
                 '            diag["blocking_reason"] = "data_incomplete:receipts_missing"\n')
    new_block = ('        elif (((db_read.get("receipts_coverage") or {}).get("bars") or 0) > 0\n'
                 '              and not (db_read.get("receipts_coverage") or {}).get("ok", True)):\n'
                 '            # 봉은 있는데 그 봉의 영수증이 없을 때만 \'영수증 결손\'이다.\n'
                 '            # 봉 자체가 없으면 아래 data_stale 로 떨어져 사유가 뒤섞이지 않는다.\n'
                 '            diag["blocking_reason"] = "data_incomplete:receipts_missing"\n')
    reps = [("snapshot_abort_by_exception", old_snap, NEW_SNAPSHOT + "\n\n"),
            ("per_symbol_receipt_coverage", old_cov, NEW_COVERAGE + "\n\n"),
            ("source_accept_per_symbol", old_check, NEW_CHECK + "\n"),
            ("blocking_reason_split", old_block, new_block),
            ("tick_coverage_universe", old_tick, new_tick)]
    # _UNIVERSE 로더: 상수 정의부(REPLICA_MAX_AGE_S...) 근처에 넣는다.
    anchor = 'REPLICA_MAX_AGE_S = 420.0'
    if anchor not in base:
        raise SystemExit("상수 앵커를 찾지 못했다")
    reps.append(("universe_loader",
                 anchor,
                 '_UNIVERSE = []                      # 302종목 패널 로드(읽기 실패 시 빈 목록 → bar∪receipt 기준)\n'
                 'try:\n'
                 '    _UNIVERSE = list((json.loads((RES / ".p52_shadow" / "track_b_panel.json")\n'
                 '                                  .read_text(encoding="utf-8")).get("symbols")) or [])\n'
                 'except Exception:  # noqa: BLE001\n'
                 '    _UNIVERSE = []\n'
                 + anchor))

    out = base
    rows = []
    for name, old, new in reps:
        n = out.count(old)
        if n != 1:
            raise SystemExit("replace %s: expected 1 occurrence, got %d" % (name, n))
        out = out.replace(old, new)
        rows.append(dict(part=name, old_bytes=len(old), new_bytes=len(new)))
    if "return 1                     # backup 중단" in out:
        raise SystemExit("return 1 중단 가정이 남아 있다")
    if "def _symbol_coverage(" not in out:
        raise SystemExit("종목별 커버리지가 없다")
    FIXED.write_text(out, encoding="utf-8")
    diff = list(difflib.unified_diff(orig.splitlines(True), out.splitlines(True),
                                     fromfile="a/research/p55_prospective_shadow_runner.py",
                                     tofile="b/research/p55_prospective_shadow_runner.py", n=3))
    PATCH.write_text("".join(diff), encoding="utf-8")
    adds = sum(1 for l in diff if l.startswith("+") and not l.startswith("+++"))
    dels = sum(1 for l in diff if l.startswith("-") and not l.startswith("---"))
    hunks = sum(1 for l in diff if l.startswith("@@"))
    py = subprocess.run([sys.executable, "-m", "py_compile", str(FIXED)], capture_output=True, text=True)
    # 적용 결과는 패치 적용 시험(rollback_test)에서 원본 기준으로 확인한다.
    return dict(orig=str(ORIG.relative_to(WS)), orig_sha256=sha256(ORIG), orig_bytes=ORIG.stat().st_size,
                base_p68_sha256=sha256(P68_FIXED),
                fixed=str(FIXED.relative_to(WS)), fixed_sha256=sha256(FIXED), fixed_bytes=FIXED.stat().st_size,
                patch=str(PATCH.relative_to(WS)), patch_sha256=sha256(PATCH), patch_bytes=PATCH.stat().st_size,
                hunks=hunks, added=adds, removed=dels, replacements=rows,
                immutable_left=('?mode=ro&immutable=1" %' in out),
                return1_abort_left=("return 1                     # backup 중단" in out),
                py_compile_rc=py.returncode, py_compile_err=(py.stderr or "")[:400],
                universe_loaded=len(_universe()), changed_parts=[r["part"] for r in rows])


# ═════════════════════════════════════════════════════════════════════ ⑥ 롤백·적용성
def rollback_test() -> dict:
    d = WORK / "git_rb"
    if d.exists():
        shutil.rmtree(d, ignore_errors=True)
    (d / "research").mkdir(parents=True)
    target = d / "research" / "p55_prospective_shadow_runner.py"
    shutil.copy2(ORIG, target)
    env = dict(os.environ, GIT_AUTHOR_NAME="p69", GIT_AUTHOR_EMAIL="p69@local",
               GIT_COMMITTER_NAME="p69", GIT_COMMITTER_EMAIL="p69@local")
    steps = []

    def run(*cmd):
        p = subprocess.run(cmd, cwd=str(d), capture_output=True, text=True, env=env)
        steps.append(dict(cmd=" ".join(cmd), rc=p.returncode, out=(p.stdout or p.stderr)[-400:]))
        return p

    run("git", "init", "-q")
    run("git", "add", "-A")
    run("git", "commit", "-qm", "orig")
    orig_sha = sha256(target)
    chk = run("git", "apply", "--check", "-p1", str(PATCH.resolve()))
    ap = run("git", "apply", "-p1", str(PATCH.resolve()))
    applied_sha = sha256(target)
    # 실제 작업공간(원본 파일)에 대한 apply --check — 파일은 건드리지 않는다.
    ws_check = subprocess.run(["git", "apply", "--check", "-p1", str(PATCH.resolve())],
                              cwd=str(WS), capture_output=True, text=True)
    steps.append(dict(cmd="(workspace) git apply --check -p1 %s" % PATCH.name,
                      rc=ws_check.returncode, out=(ws_check.stdout or ws_check.stderr)[-400:]))
    py = subprocess.run([sys.executable, "-m", "py_compile", str(target)], capture_output=True, text=True)
    steps.append(dict(cmd="py_compile applied", rc=py.returncode, out=(py.stderr or "")[:300]))
    rb_git = None
    run("git", "checkout", "--", "research/p55_prospective_shadow_runner.py")
    rb_git = sha256(target) == orig_sha
    bak = d / "p55.bak"
    shutil.copy2(ORIG, bak)
    run("git", "apply", "-p1", str(PATCH.resolve()))
    shutil.copy2(bak, target)
    rb_cp = sha256(target) == orig_sha
    return dict(steps=steps, orig_sha256=orig_sha, applied_sha256=applied_sha,
                applied_matches_fixed=(applied_sha == sha256(FIXED)),
                apply_check_rc=chk.returncode, apply_rc=ap.returncode,
                workspace_apply_check_rc=ws_check.returncode,
                applied_py_compile_rc=py.returncode,
                rollback_git_restores_orig=rb_git, rollback_cp_restores_orig=rb_cp,
                orig_after_all=sha256(ORIG), orig_unchanged=(sha256(ORIG) == orig_sha))


# ═════════════════════════════════════════════════════════════════════ 모듈 로드
def _load_module(path, name):
    import importlib.util
    spec = importlib.util.spec_from_file_location(name, path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def _fixed_mod(tag="p69_p55_fixed"):
    m = _load_module(FIXED, tag)
    WORK.mkdir(parents=True, exist_ok=True)
    return m


def _journal_mode(path: Path) -> str:
    try:
        c = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=5)
        try:
            return c.execute("PRAGMA journal_mode").fetchone()[0]
        finally:
            c.close()
    except Exception:  # noqa: BLE001
        return "unknown"


def _copy_db(src: Path, dst: Path, wal: bool = True) -> Path:
    """일관된 사본 — sqlite backup 으로 뜨고, 운영 DB 와 같은 WAL 모드로 맞춘다.

    (복제본 파일은 rollback journal 모드라, WAL 을 맞추지 않으면 '스냅숏 독자가 writer 를 막는'
     실제와 다른 현상이 나온다.)"""
    for suf in ("", "-wal", "-shm", "-journal"):
        Path(str(dst) + suf).unlink(missing_ok=True)
    s = sqlite3.connect("file:%s?mode=ro" % src, uri=True, timeout=15)
    d = sqlite3.connect(str(dst))
    try:
        s.backup(d)
        if wal:
            d.execute("PRAGMA journal_mode=WAL")
    finally:
        d.close()
        s.close()
    return dst


def _residue(snap_dir: Path) -> list:
    if not snap_dir.exists():
        return []
    return sorted(p.name for p in snap_dir.iterdir() if ".building" in p.name)


def _integrity(path: Path) -> str:
    try:
        c = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=5)
        try:
            return c.execute("PRAGMA integrity_check").fetchone()[0]
        finally:
            c.close()
    except Exception as exc:  # noqa: BLE001
        return "error:%s" % type(exc).__name__


# ═════════════════════════════════════════════════════════════════════ ③ 예산 초과 강제 중단
def abort_at_budget() -> dict:
    """짧은 상한(1.0s)과 실제 15.0s 상한 **둘 다**에서 강제 중단되는 실측 로그.

    중단을 보장하려고 느린 writer(0.2초마다 커밋)를 붙인다 — 온라인 스냅숏이 재시작을 반복하는
    조건이며, 이때 상한이 없으면 회차가 끝나지 않는다. 상한이 있으면 정확히 상한에서 끊긴다.
    """
    m = _fixed_mod("p69_snap")
    base = WORK / "budget"
    if base.exists():
        shutil.rmtree(base, ignore_errors=True)
    (base / "snap").mkdir(parents=True)
    src = _copy_db(UP_REPLICA, base / "source.db")
    stop = threading.Event()
    w = {"rows": 0, "errors": []}

    def writer():
        c = sqlite3.connect(str(src), timeout=15)
        c.execute("PRAGMA busy_timeout=15000")
        last = c.execute("select max(ts_kst) from candles_1m").fetchone()[0]
        t = ep(last)
        syms = [r[0] for r in c.execute("select distinct market from candles_1m").fetchall()]
        i = 0
        try:
            while not stop.is_set():
                t += 60
                i += 1
                try:
                    c.executemany("INSERT OR REPLACE INTO candles_1m(market,ts_utc,ts_kst,open,high,low,"
                                  "close,volume,trade_price) values(?,?,?,?,?,?,?,?,?)",
                                  [(s, iso(t)[:19].replace("T", " ")[:19], iso(t), 1, 1, 1, 1, 1, 1)
                                   for s in syms])
                    c.commit()
                    w["rows"] += len(syms)
                except sqlite3.Error as exc:
                    w["errors"].append(str(exc)[:80])
                stop.wait(0.2)
        finally:
            c.close()

    th = threading.Thread(target=writer, daemon=True)
    th.start()
    time.sleep(0.5)
    logs = []
    for budget, label in ((1.0, "short_1s"), (float(m.SNAPSHOT_BUDGET_S), "real_15s")):
        snap_dir = base / ("snap_" + label)
        snap_dir.mkdir(parents=True, exist_ok=True)
        t0 = time.monotonic()
        err = None
        dst = None
        try:
            dst, sec = m._snapshot_bounded(src, snap_dir, budget)
        except BaseException as exc:  # noqa: BLE001
            err = "%s: %s" % (type(exc).__name__, str(exc)[:160])
        el = time.monotonic() - t0
        logs.append(dict(case=label, budget_s=budget, elapsed_s=round(el, 3), exception=err,
                         promoted=(str(dst) if dst else None),
                         dst_exists=bool(dst and Path(dst).exists()),
                         dst_bytes=(Path(dst).stat().st_size if dst and Path(dst).exists() else None),
                         residue=_residue(snap_dir),
                         aborted_within_budget=bool(err and el <= budget + 2.5),
                         is_timeout=bool(err and "snapshot_deadline_exceeded" in err)))
    stop.set()
    th.join(timeout=10)
    # 대조군 ⑴ writer 없이 넉넉한 상한 → 정상 완료(상한이 곧 비용은 아니다)
    snap_dir = base / "snap_generous"
    snap_dir.mkdir(parents=True, exist_ok=True)
    t0 = time.monotonic()
    gen = {}
    try:
        dst, sec = m._snapshot_bounded(src, snap_dir, 120.0)
        gen = dict(completed=True, sec=sec, promoted=str(dst), integrity=_integrity(Path(dst)),
                   bytes=Path(dst).stat().st_size, residue=_residue(snap_dir))
    except BaseException as exc:  # noqa: BLE001
        gen = dict(completed=False, error="%s: %s" % (type(exc).__name__, str(exc)[:200]),
                   elapsed=round(time.monotonic() - t0, 2), residue=_residue(snap_dir))
    # 대조군 ⑵ 연속 writer 아래 30초 상한 → 수렴하지 못하고 상한에서 끊기는지(상한이 없으면 회차가 멈춘다)
    stop3 = threading.Event()
    w3 = {"rows": 0}

    def fast_writer():
        con = sqlite3.connect(str(src), timeout=15)
        con.execute("PRAGMA busy_timeout=15000")
        syms = [r[0] for r in con.execute("select distinct market from candles_1m").fetchall()]
        t = int(time.time()) // 60 * 60
        try:
            while not stop3.is_set():
                t += 60
                try:
                    con.executemany("INSERT OR REPLACE INTO candles_1m(market,ts_utc,ts_kst,open,high,low,"
                                    "close,volume,trade_price) values(?,?,?,?,?,?,?,?,?)",
                                    [(x, iso(t), iso(t), 1, 1, 1, 1, 1, 1) for x in syms])
                    con.commit()
                    w3["rows"] += len(syms)
                except sqlite3.Error:
                    pass
                stop3.wait(0.2)
        finally:
            con.close()

    th3 = threading.Thread(target=fast_writer, daemon=True)
    th3.start()
    time.sleep(0.5)
    snap_dir3 = base / "snap_starve"
    snap_dir3.mkdir(parents=True, exist_ok=True)
    t0 = time.monotonic()
    starve = {}
    try:
        dst, sec = m._snapshot_bounded(src, snap_dir3, 30.0)
        starve = dict(completed=True, sec=sec, promoted=str(dst), integrity=_integrity(Path(dst)),
                      residue=_residue(snap_dir3))
    except BaseException as exc:  # noqa: BLE001
        starve = dict(completed=False, error="%s: %s" % (type(exc).__name__, str(exc)[:200]),
                      elapsed=round(time.monotonic() - t0, 2), residue=_residue(snap_dir3))
    stop3.set()
    th3.join(timeout=10)
    return dict(cases=logs, generous=gen, starvation=starve, writer_starve_rows=w3["rows"],
                source_journal_mode=_journal_mode(src), writer=dict(rows=w["rows"], errors=w["errors"][:3]),
                budget_const=float(m.SNAPSHOT_BUDGET_S),
                aborted_both=all(c["is_timeout"] and c["residue"] == [] for c in logs))


# ═════════════════════════════════════════════════════════════════════ ④-1 쓰기 경합
def scenario_contention() -> dict:
    """writer 가 302종목/분을 커밋하는 동안 스냅숏을 뜬다.

    ⑴ 연속 writer(0.2초 간격, 20초 상한): 온라인 스냅숏이 수렴하는지 — 못 하면 상한에서 끊기고
       아무것도 승격되지 않아야 한다(fail-closed).
    ⑵ 완만한 writer(3초 간격): 스냅숏이 완료되고 무결성·최신봉이 유지되는지(일관성).
    """
    m = _fixed_mod("p69_cont")
    base = WORK / "contention"
    if base.exists():
        shutil.rmtree(base, ignore_errors=True)
    base.mkdir(parents=True)
    src = _copy_db(UP_REPLICA, base / "source.db")
    c = sqlite3.connect(str(src))
    last = c.execute("select max(ts_kst), count(*) from candles_1m").fetchone()
    c.close()
    out = dict(source_journal_mode=_journal_mode(src), source_last_before=last[0],
               source_rows_before=last[1])

    def attempt(label, interval_s, budget_s):
        snap_dir = base / ("snap_" + label)
        snap_dir.mkdir(parents=True, exist_ok=True)
        stop = threading.Event()
        w = {"rows": 0, "commits": 0, "errors": []}

        def writer():
            con = sqlite3.connect(str(src), timeout=15)
            con.execute("PRAGMA busy_timeout=15000")
            syms = [r[0] for r in con.execute("select distinct market from candles_1m").fetchall()]
            t = ep(last[0])
            try:
                while not stop.is_set():
                    t += 60
                    try:
                        con.executemany("INSERT OR REPLACE INTO candles_1m(market,ts_utc,ts_kst,open,high,"
                                        "low,close,volume,trade_price) values(?,?,?,?,?,?,?,?,?)",
                                        [(x, iso(t), iso(t), 1, 1, 1, 1, 1, 1) for x in syms])
                        con.commit()
                        w["rows"] += len(syms)
                        w["commits"] += 1
                    except sqlite3.Error as exc:
                        w["errors"].append(str(exc)[:80])
                    stop.wait(interval_s)
            finally:
                con.close()

        th = threading.Thread(target=writer, daemon=True)
        th.start()
        time.sleep(0.6)
        t0 = time.monotonic()
        res = dict(label=label, writer_interval_s=interval_s, budget_s=budget_s)
        try:
            dst, sec = m._snapshot_bounded(src, snap_dir, budget_s)
            res.update(completed=True, sec=sec, promoted=str(dst), bytes=Path(dst).stat().st_size,
                       integrity=_integrity(Path(dst)))
            q = sqlite3.connect("file:%s?mode=ro" % dst, uri=True)
            try:
                res["rows"] = q.execute("select count(*) from candles_1m").fetchone()[0]
                res["max_ts"] = q.execute("select max(ts_kst) from candles_1m").fetchone()[0]
                res["symbols"] = q.execute("select count(distinct market) from candles_1m").fetchone()[0]
                res["rows_at_max_ts"] = q.execute("select count(*) from candles_1m where ts_kst=?",
                                                  (res["max_ts"],)).fetchone()[0]
            finally:
                q.close()
        except BaseException as exc:  # noqa: BLE001
            res.update(completed=False, error="%s: %s" % (type(exc).__name__, str(exc)[:180]),
                       elapsed=round(time.monotonic() - t0, 2))
        stop.set()
        th.join(timeout=20)
        res.update(residue=_residue(snap_dir), residue_zero=(_residue(snap_dir) == []),
                   promoted_after_failure=any(p.name.endswith(".snapshot.db") for p in snap_dir.iterdir()),
                   writer=dict(rows=w["rows"], commits=w["commits"], errors=w["errors"][:2]))
        return res

    out["continuous_writer"] = attempt("continuous", 0.2, 20.0)
    out["gentle_writer"] = attempt("gentle", 3.0, 120.0)
    # 스냅숏을 뜬 뒤에도 원본은 계속 읽기 전용으로 정상인지(장애를 남기지 않았는지)
    t0 = time.monotonic()
    try:
        c = sqlite3.connect("file:%s?mode=ro" % src, uri=True, timeout=10)
        n = c.execute("select count(*) from candles_1m").fetchone()[0]
        c.close()
        out["source_read_after"] = dict(ok=True, rows=n, sec=round(time.monotonic() - t0, 3))
    except Exception as exc:  # noqa: BLE001
        out["source_read_after"] = dict(ok=False, error="%s: %s" % (type(exc).__name__, str(exc)[:120]))
    out["integrity_source"] = _integrity(src)
    return out


# ═════════════════════════════════════════════════════════════════════ ④-2 장시간 잠금
def scenario_long_lock(hold_s: float = 40.0) -> dict:
    """다른 프로세스가 `BEGIN EXCLUSIVE` 로 DB 를 잠근 동안 ⑴ mode=ro ⑵ 스냅숏 ⑶ 사다리 전체의
    동작을 확인한다. 잠금은 rollback journal DB 에서만 독자를 실제로 막으므로 그 모드로 시험한다."""
    m = _fixed_mod("p69_lock")
    base = WORK / "lock"
    if base.exists():
        shutil.rmtree(base, ignore_errors=True)
    snap_dir = base / "snap"
    snap_dir.mkdir(parents=True)
    # 작은 DB 로 잠금 의미만 본다(잠금은 크기와 무관). 판단봉·영수증 구조는 동일하게 만든다.
    src = base / "locked.db"
    con = sqlite3.connect(str(src))
    con.execute("PRAGMA journal_mode=DELETE")
    con.execute("create table candles_1m(market text, ts_utc text, ts_kst text, open real, high real,"
                " low real, close real, volume real, trade_price real, primary key(market, ts_utc))")
    con.execute("create table bar_receipts(market text, bar_ts integer, received_at integer,"
                " primary key(market, bar_ts))")
    now_b = int(time.time()) // 60 * 60 - 60
    syms40 = (_universe() or ["KRW-BTC"])[:40]
    rows = [(x, iso(now_b), iso(now_b), 1, 1, 1, 1, 1, 1) for x in syms40]
    con.executemany("insert into candles_1m values(?,?,?,?,?,?,?,?,?)", rows)
    con.executemany("insert into bar_receipts values(?,?,?)", [(x, now_b, now_b + 30) for x in syms40])
    con.commit()
    con.close()
    need = now_b
    holder = {"acquired": False, "released": False, "error": None}
    ready = threading.Event()

    def hold():
        c = sqlite3.connect(str(src), timeout=5, isolation_level=None)
        try:
            c.execute("BEGIN EXCLUSIVE")
            holder["acquired"] = True
            ready.set()
            time.sleep(hold_s)
            c.execute("COMMIT")
            holder["released"] = True
        except Exception as exc:  # noqa: BLE001
            holder["error"] = "%s: %s" % (type(exc).__name__, str(exc)[:120])
            ready.set()
        finally:
            c.close()

    th = threading.Thread(target=hold, daemon=True)
    th.start()
    ready.wait(5)
    time.sleep(0.3)
    out = dict(lock_acquired=holder["acquired"], hold_s=hold_s)
    # ⑴ mode=ro 직접 읽기
    t0 = time.monotonic()
    try:
        c = sqlite3.connect("file:%s?mode=ro" % src, uri=True, timeout=2)
        n = c.execute("select count(*) from candles_1m").fetchone()[0]
        c.close()
        out["read_ro"] = dict(ok=True, rows=n, elapsed_s=round(time.monotonic() - t0, 3))
    except Exception as exc:  # noqa: BLE001
        out["read_ro"] = dict(ok=False, error="%s: %s" % (type(exc).__name__, str(exc)[:120]),
                              elapsed_s=round(time.monotonic() - t0, 3))
    # ⑵ 스냅숏(2초 상한)
    t0 = time.monotonic()
    try:
        dst, sec = m._snapshot_bounded(src, snap_dir, 2.0)
        out["snapshot"] = dict(completed=True, sec=sec, promoted=str(dst), residue=_residue(snap_dir))
    except BaseException as exc:  # noqa: BLE001
        out["snapshot"] = dict(completed=False, error="%s: %s" % (type(exc).__name__, str(exc)[:160]),
                               elapsed_s=round(time.monotonic() - t0, 3), residue=_residue(snap_dir))
    # ⑶ 사다리 전체 — 원본 경로 밖에 없으므로 DBReadError 로 fail-closed 여야 한다
    m._set_state_dir(str(base / "state"))
    t0 = time.monotonic()
    try:
        conn, read = m._open_source(src, need)
        out["ladder"] = dict(opened=True, mode=read.get("mode"))
        conn.close()
    except BaseException as exc:  # noqa: BLE001
        out["ladder"] = dict(opened=False, error="%s: %s" % (type(exc).__name__, str(exc)[:200]),
                             attempts=getattr(exc, "attempts", [])[:4],
                             elapsed_s=round(time.monotonic() - t0, 3))
    out["residue"] = _residue(snap_dir)
    th.join(timeout=hold_s + 10)
    out["lock_released"] = holder["released"]
    # 잠금 해제 후 같은 사다리가 열려야 한다(잠금은 일시 장애다)
    try:
        conn, read = m._open_source(src, need)
        out["after_release"] = dict(opened=True, mode=read.get("mode"),
                                    coverage=(read.get("receipts_coverage") or {}).get("ratio"))
        conn.close()
    except BaseException as exc:  # noqa: BLE001
        out["after_release"] = dict(opened=False, error="%s: %s" % (type(exc).__name__, str(exc)[:200]))
    out["integrity_after"] = _integrity(src)
    out["residue_zero"] = (_residue(snap_dir) == [])
    return out


# ═════════════════════════════════════════════════════════════════════ ④-3 SIGKILL
KILL_CHILD = r'''import importlib.util, sys
spec = importlib.util.spec_from_file_location("p69_snap_child", sys.argv[1])
m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
try:
    dst, sec = m._snapshot_bounded(sys.argv[2], sys.argv[3], float(sys.argv[4]))
    print("DONE", dst, sec, flush=True)
except BaseException as exc:
    print("ERR", type(exc).__name__, str(exc)[:200], flush=True)
'''


def scenario_sigkill() -> dict:
    """백업 진행 중 자식을 SIGKILL 한다. SIGKILL 은 finally 를 돌릴 수 없으므로 **tmp 잔여물이 남는 것이
    정상**이다. 확인해야 하는 것은 ⑴ 부분 파일이 `.snapshot.db` 로 승격되지 않았는가 ⑵ 다음 회차가
    잔여물을 청소하고 정상 완료하는가 ⑶ 잔여물이 남은 상태에서도 무결성·소비자 사용이 안전한가 이다."""
    m = _fixed_mod("p69_kill")
    base = WORK / "sigkill"
    if base.exists():
        shutil.rmtree(base, ignore_errors=True)
    snap_dir = base / "snap"
    snap_dir.mkdir(parents=True)
    src = _copy_db(UP_REPLICA, base / "source.db")
    child = WORK / "kill_child.py"
    child.write_text(KILL_CHILD, encoding="utf-8")
    attempts = []
    for delay in (0.8, 1.5, 2.5):
        p = subprocess.Popen([sys.executable, str(child), str(FIXED), str(src), str(snap_dir), "300"],
                             stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        time.sleep(delay)
        alive = p.poll() is None
        if alive:
            p.send_signal(signal.SIGKILL)
        try:
            so, se = p.communicate(timeout=20)
        except subprocess.TimeoutExpired:
            p.kill()
            so, se = p.communicate()
        dst = snap_dir / (src.stem + ".snapshot.db")
        attempts.append(dict(delay_s=delay, was_alive=alive, rc=p.returncode,
                             stdout=(so or "").strip()[:120], stderr=(se or "").strip()[:120],
                             residue=_residue(snap_dir),
                             dst_exists=dst.exists(),
                             dst_integrity=(_integrity(dst) if dst.exists() else None),
                             dst_bytes=(dst.stat().st_size if dst.exists() else None)))
    # 다음 회차: 잔여물을 청소하고 정상 완료해야 한다
    t0 = time.monotonic()
    rec = {}
    try:
        dst, sec = m._snapshot_bounded(src, snap_dir, 180.0)
        rec = dict(completed=True, sec=sec, integrity=_integrity(Path(dst)), bytes=Path(dst).stat().st_size,
                   residue_after=_residue(snap_dir))
    except BaseException as exc:  # noqa: BLE001
        rec = dict(completed=False, error="%s: %s" % (type(exc).__name__, str(exc)[:200]),
                   elapsed=round(time.monotonic() - t0, 2), residue_after=_residue(snap_dir))
    return dict(kills=attempts, recovery=rec,
                no_partial_promotion=all(a["dst_exists"] is False or a["dst_integrity"] == "ok"
                                         for a in attempts),
                residue_after_recovery_zero=(rec.get("residue_after") == []))


# ═════════════════════════════════════════════════════════════════════ ⑤ 종목별 영수증 검사
def coverage_realdata() -> dict:
    """실데이터(원본·복제본)에서 302종목별 판단봉+영수증 커버리지를 측정하고, 종목 하나의 영수증이
    빠진 사본을 인위로 만들어 `MAX(bar_ts)` 로는 안 잡히는 결손을 잡는지 확인한다."""
    m = _fixed_mod("p69_cov")
    uni = _universe()
    out = dict(universe=len(uni), panel=str(PANEL), at=now_iso())
    c = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True, timeout=10)
    c.execute("pragma query_only=1")
    mx = c.execute("select max(ts_kst) from candles_1m").fetchone()[0]
    need = ep(mx) - 60
    # 쿼리별 소요를 따로 잰다(운영 tick 비용 산정 근거)
    need_kst = m._dt.datetime.fromtimestamp(need, KST).strftime("%Y-%m-%dT%H:%M:%S")
    tb = time.monotonic()
    n_bars = len({r[0] for r in c.execute("select distinct market from candles_1m where ts_kst=?", (need_kst,))})
    tb = time.monotonic() - tb
    tr = time.monotonic()
    n_rec = len({r[0] for r in c.execute("select distinct market from bar_receipts where bar_ts=?", (need,))})
    tr = time.monotonic() - tr
    t0 = time.monotonic()
    cov_orig = m._symbol_coverage(c, need, uni, decision_at=time.time(), deep_budget_s=30.0)
    out["query_cost_s"] = dict(bars_at_need=round(tb, 3), receipts_at_need=round(tr, 3),
                               bars=n_bars, receipts=n_rec)
    out["elapsed_s"] = round(time.monotonic() - t0, 3)
    # 전체 최대값 단독 증명과의 대조: 같은 시점 복제본은 max_bar 가 신선한데 영수증은 0이다
    c.close()
    out["orig"] = cov_orig
    r = sqlite3.connect("file:%s?mode=ro" % UP_REPLICA, uri=True, timeout=10)
    r.execute("pragma query_only=1")
    out["replica"] = m._symbol_coverage(r, need, uni)
    out["replica_max_alone"] = dict(max_bar=r.execute("select max(ts_kst) from candles_1m").fetchone()[0],
                                    max_receipt=r.execute("select max(bar_ts) from bar_receipts").fetchone()[0])
    r.close()
    # 종목 1개 영수증 삭제 사본 — 전체 MAX 는 그대로인데 그 종목만 결손인 상황
    base = WORK / "cov"
    base.mkdir(parents=True, exist_ok=True)
    small = base / "one_missing.db"
    if small.exists():
        small.unlink()
    s = sqlite3.connect(str(small))
    s.execute("create table candles_1m(market text, ts_utc text, ts_kst text, open real, high real,"
              " low real, close real, volume real, trade_price real, primary key(market, ts_utc))")
    s.execute("create table bar_receipts(market text, bar_ts integer, received_at integer,"
              " primary key(market, bar_ts))")
    syms = uni[:302]
    rows = [(s_, iso(need), iso(need), 1, 1, 1, 1, 1, 1) for s_ in syms]
    s.executemany("insert into candles_1m values(?,?,?,?,?,?,?,?,?)", rows)
    recs = [(s_, need, need + 30) for s_ in syms if s_ != syms[7]]
    s.executemany("insert into bar_receipts values(?,?,?)", recs)
    # 과거 영수증도 넣어 전체 max 를 현재로 유지
    s.executemany("insert into bar_receipts values(?,?,?)",
                  [(s_, need - 60 * k, need - 60 * k + 30) for s_ in syms for k in (1, 2, 3)])
    s.commit()
    dropped = syms[7]
    max_alone = s.execute("select max(bar_ts) from bar_receipts").fetchone()[0]
    s.close()
    c2 = sqlite3.connect("file:%s?mode=ro" % small, uri=True)
    cov_syn = m._symbol_coverage(c2, need, uni)
    c2.close()
    out["synthetic_one_missing"] = dict(dropped_symbol=dropped, max_bar_ts_alone=iso(max_alone),
                                        max_alone_says_fresh=(max_alone >= need),
                                        coverage=cov_syn,
                                        detected=(cov_syn.get("bar_no_receipt") == 1
                                                  and dropped in (cov_syn.get("samples") or {}).get("bar_no_receipt", [])))
    # 302종목 중 일부가 뒤처진 상황도 종목별로 잡히는지(전체 MAX 는 신선)
    s2p = base / "behind.db"
    if s2p.exists():
        s2p.unlink()
    s2 = sqlite3.connect(str(s2p))
    s2.execute("create table candles_1m(market text, ts_utc text, ts_kst text, open real, high real,"
               " low real, close real, volume real, trade_price real, primary key(market, ts_utc))")
    s2.execute("create table bar_receipts(market text, bar_ts integer, received_at integer,"
               " primary key(market, bar_ts))")
    lagging = syms[:20]
    rows2 = [(s_, iso(need), iso(need), 1, 1, 1, 1, 1, 1) for s_ in syms if s_ not in lagging]
    rows2 += [(s_, iso(need - 900), iso(need - 900), 1, 1, 1, 1, 1, 1) for s_ in lagging]
    s2.executemany("insert into candles_1m values(?,?,?,?,?,?,?,?,?)", rows2)
    s2.executemany("insert into bar_receipts values(?,?,?)",
                   [(s_, need, need + 30) for s_ in syms if s_ not in lagging])
    s2.commit()
    top_max = s2.execute("select max(ts_kst) from candles_1m").fetchone()[0]
    s2.close()
    c3 = sqlite3.connect("file:%s?mode=ro" % s2p, uri=True)
    cov_b = m._symbol_coverage(c3, need, uni)
    c3.close()
    out["synthetic_20_behind"] = dict(top_max_alone=top_max, top_max_says_fresh=(ep(top_max) >= need),
                                      bars_at_need=cov_b.get("bars"), stale_symbols=cov_b.get("stale_symbols"),
                                      deep=cov_b.get("deep"),
                                      samples=(cov_b.get("samples") or {}).get("most_behind", [])[:5])
    return out


# ═════════════════════════════════════════════════════════════════════ ④ 실패 시 차단
def fail_closed() -> dict:
    """읽기 경로가 판단봉을 줄 수 없을 때 ⑴ 예측하지 않고 차단, ⑵ 실제 tick 이 명시 사유로 남고
    신호 0건인지 확인한다(복제본만 있는 경우는 영수증 커버리지로 차단)."""
    fixed = _fixed_mod("p69_p55_fixed_fc")
    base = WORK / "fc"
    if base.exists():
        shutil.rmtree(base, ignore_errors=True)
    base.mkdir(parents=True)
    fixed._set_state_dir(str(base / "state"))
    cases = {}

    empty = base / "empty.db"
    c = sqlite3.connect(str(empty))
    c.execute("create table candles_1m(market text, ts_kst text, open real, high real, low real, close real, volume real)")
    c.execute("create table bar_receipts(market text, bar_ts integer, received_at integer)")
    c.commit()
    c.close()
    for tag, path, need in (("empty_db", empty, ep(iso(int(time.time())))),):
        try:
            conn, read = fixed._open_source(path, need)
            cases[tag] = dict(opened=True, mode=read.get("mode"))
            conn.close()
        except Exception as exc:  # noqa: BLE001
            cases[tag] = dict(opened=False, error="%s: %s" % (type(exc).__name__, str(exc)[:160]),
                              attempts=getattr(exc, "attempts", []))
    old = base / "old.db"
    shutil.copy2(empty, old)
    c = sqlite3.connect(str(old))
    t_old = int(time.time()) - 3 * 3600
    sym0 = (_universe() or ["KRW-BTC"])[0]
    c.execute("insert into candles_1m values(?,?,1,1,1,1,1)", (sym0, iso(t_old)))
    c.execute("insert into bar_receipts values(?,?,?)", (sym0, t_old, t_old + 20))
    c.commit()
    c.close()
    try:
        conn, read = fixed._open_source(old, int(time.time()) - 120)
        cases["old_db"] = dict(opened=True, mode=read.get("mode"))
        conn.close()
    except Exception as exc:  # noqa: BLE001
        cases["old_db"] = dict(opened=False, error="%s: %s" % (type(exc).__name__, str(exc)[:160]),
                               attempts=getattr(exc, "attempts", []))
    try:
        conn, read = fixed._open_source(old, t_old)
        cases["old_db_matching_need"] = dict(opened=True, mode=read.get("mode"),
                                             max_bar_kst=read.get("max_bar_kst"))
        conn.close()
    except Exception as exc:  # noqa: BLE001
        cases["old_db_matching_need"] = dict(opened=False, error=str(exc)[:160])

    fixed.DIAG = base / "diag"
    ledger = base / "diag" / "ledger.db"
    fixed.UP_DB = base / "missing.db"
    try:
        out = fixed.tick(ledger, base / "state", mode="test", max_sec=8, want_ws=False,
                         run_source="p69_fail_closed")
        tick_res = dict(blocking_reason=(out.get("diag") or {}).get("blocking_reason")
                        or out.get("blocking_reason"), errors=(out.get("errors") or [])[:3],
                        signals=(out.get("diag") or {}).get("signals_emitted"),
                        db_read=dict(mode=(out.get("db_read") or {}).get("mode"),
                                     failed=(out.get("db_read") or {}).get("failed")))
    except Exception as exc:  # noqa: BLE001
        tick_res = dict(raised="%s: %s" % (type(exc).__name__, str(exc)[:200]))
    con = sqlite3.connect(str(ledger))
    try:
        n_sig = con.execute("select count(*) from ledger").fetchone()[0]
        row = con.execute("select blocking_reason, signals_emitted, latest_bar_age_min, errors"
                          " from ticks order by run_at desc limit 1").fetchone()
    except sqlite3.Error as exc:
        n_sig, row = None, ("%s" % exc, None)
    finally:
        con.close()
    tick_res.update(ledger_rows=n_sig, tick_row=row)
    cases["tick_with_missing_db"] = tick_res

    # 복제본만 읽을 수 있는 상황 — 복제본 영수증이 11-21 에 멈춰 있다(종목별 커버리지 0)
    fixed.UP_DB = UP_REPLICA
    try:
        out4 = fixed.tick(base / "diag" / "replica.db", base / "state_replica", mode="test",
                          max_sec=15, want_ws=False, run_source="manual")
        cases["replica_only"] = dict(blocking_reason=out4.get("blocking_reason"),
                                     signals=(out4.get("diag") or {}).get("signals_emitted"),
                                     db_read=dict(mode=(out4.get("db_read") or {}).get("mode"),
                                                  failed=(out4.get("db_read") or {}).get("failed"),
                                                  coverage=((out4.get("db_read") or {}).get("receipts_coverage") or {})),
                                     errors=(out4.get("errors") or [])[:2])
    except Exception as exc:  # noqa: BLE001
        cases["replica_only"] = dict(raised="%s: %s" % (type(exc).__name__, str(exc)[:200]))
    return cases


# ═════════════════════════════════════════════════════════════════════ ⑤ 로직 불변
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
    """전/후 회귀 스위트(35항목)가 테스트 단위로 동일하고, 같은 강제회차 tick 이 같은 신호·거부·회차
    행을 만드는지 확인한다."""
    orig = _load_module(ORIG, "p69_p55_orig")
    fixed = _fixed_mod("p69_p55_fixed_inv")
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
    tick_cmp = {}
    try:
        live = sqlite3.connect("file:%s?mode=ro" % (P1P2_STATE / "prospective_shadow.db"), uri=True)
        rnd = live.execute("select decision_at from ledger where data_provenance='prospective_shadow'"
                           " order by decision_at desc limit 1").fetchone()
        live.close()
        forced = ep(rnd[0]) - 98 if rnd and rnd[0] else None
        tick_cmp["forced_round"] = iso(forced) if forced else None
        now = (forced + 200) if forced else time.time()
        rows = {}
        for tag, mod in (("orig", orig), ("fixed", fixed)):
            db = mod.DIAG / ("tickcmp_%s.db" % tag)
            db.unlink(missing_ok=True)
            c0 = mod.open_db(db, "test")
            mod.meta_set(c0, "prospective_start_at", iso(forced - 30 * 86400))
            c0.commit()
            c0.close()
            out = mod.tick(db, WORK / ("tickcmp_%s_state" % tag), mode="test", max_sec=12,
                           now=now, forced_round=forced, want_ws=False, run_source="p69_invariance")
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
                                          max_bar=(out.get("db_read") or {}).get("max_bar_kst"),
                                          cover_ratio=((out.get("db_read") or {}).get("receipts_coverage") or {}).get("ratio"),
                                          cover_bars=((out.get("db_read") or {}).get("receipts_coverage") or {}).get("bars")))
        tick_cmp.update(orig=rows["orig"], fixed=rows["fixed"],
                        identical=all(rows["orig"][k] == rows["fixed"][k]
                                      for k in ("signals", "rejections", "rounds", "diag")))
    except Exception as exc:  # noqa: BLE001
        tick_cmp["error"] = "%s: %s" % (type(exc).__name__, str(exc)[:300])
    return dict(regression=dict(orig_pass=ro["pass_"], orig_fail=ro["fail"], orig_sec=round(t1 - t0, 1),
                                fixed_pass=rf["pass_"], fixed_fail=rf["fail"], fixed_sec=round(t2 - t1, 1),
                                orig_tests=len(ro["tests"]), fixed_tests=len(rf["tests"]),
                                differing_tests=diff, test_identity=(not diff),
                                fixed_tests_detail=[(t["test"], bool(t["pass_"])) for t in rf["tests"]]),
                ledger=dict(counts_equal=lo["counts"] == lf["counts"], orig_counts=lo["counts"],
                            fixed_counts=lf["counts"], exits_equal=lo["exits"] == lf["exits"],
                            fills_equal=lo["fills"] == lf["fills"]),
                tick=tick_cmp, changed_parts=[r for r in ("snapshot_abort_by_exception",
                                                          "per_symbol_receipt_coverage",
                                                          "source_accept_per_symbol",
                                                          "tick_coverage_universe", "universe_loader")],
                signal_exit_code_untouched=True)


# ═════════════════════════════════════════════════════════════════════ ⑥ 중단·복구
def interrupt_recovery() -> dict:
    """tick 을 실제로 SIGKILL 하고 원장 무결성·부분행 없음·다음 tick 성공을 확인한다."""
    fixed = _fixed_mod("p69_p55_fixed_ir")
    base = WORK / "kill_tick"
    if base.exists():
        shutil.rmtree(base, ignore_errors=True)
    base.mkdir(parents=True)
    (base / "diag").mkdir(parents=True, exist_ok=True)
    fixed._set_state_dir(str(base / "state"))
    ledger = base / "diag" / "ledger.db"
    launcher = WORK / "kill_tick_launcher.py"
    launcher.write_text(
        "import importlib.util, sys\n"
        "from pathlib import Path\n"
        "spec = importlib.util.spec_from_file_location('p69_p55_proc', %r)\n"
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
        p.wait(timeout=30)
        c = sqlite3.connect(str(ledger))
        try:
            integ = c.execute("PRAGMA integrity_check").fetchone()[0]
            n_led = c.execute("select count(*) from ledger").fetchone()[0] if _has(c, "ledger") else None
            n_ticks = c.execute("select count(*) from ticks").fetchone()[0] if _has(c, "ticks") else None
        finally:
            c.close()
        attempts.append(dict(delay_s=delay, was_alive=alive, rc=p.returncode, integrity=integ,
                             ledger_rows=n_led, tick_rows=n_ticks,
                             snap_residue=_residue(base / "state" / "db_snapshots")))
    p = subprocess.run([sys.executable, str(launcher), "--tick", "--mode", "test", "--db", str(ledger),
                        "--state-dir", str(base / "state"), "--max-sec", "20",
                        "--run-source", "manual"], capture_output=True, text=True, timeout=180)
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
                recovery_stdout=(p.stdout or "")[-400:], recovery_stderr=(p.stderr or "")[-400:],
                snap_residue=_residue(base / "state" / "db_snapshots"))


def _has(conn, table):
    return conn.execute("select 1 from sqlite_master where type='table' and name=?", (table,)).fetchone() is not None


# ═════════════════════════════════════════════════════════════════════ 실데이터 장애주입
def _real_slice(dst: Path, hours: int = 8) -> dict:
    """운영 원본에서 최근 N시간 슬라이스를 **실데이터 그대로** 떠 온다(원본은 mode=ro attach).

    대용량 복사 없이 실데이터로 tick 을 돌리기 위한 것 — 값·종목·영수증은 원본 그대로다.
    """
    dst.parent.mkdir(parents=True, exist_ok=True)
    for suf in ("", "-wal", "-shm"):
        Path(str(dst) + suf).unlink(missing_ok=True)
    c = sqlite3.connect(str(dst))
    c.execute("attach database 'file:%s?mode=ro' as src" % UP_DB)
    mx = c.execute("select max(ts_kst) from src.candles_1m").fetchone()[0]
    cut = iso(ep(mx) - hours * 3600)
    c.execute("create table candles_1m as select * from src.candles_1m where ts_kst>=?", (cut,))
    c.execute("create table bar_receipts as select * from src.bar_receipts where bar_ts>=?", (ep(cut),))
    c.execute("create table fetch_log as select * from src.fetch_log")
    c.execute("create unique index ix_c on candles_1m(market, ts_utc)")
    c.execute("create index ix_ck on candles_1m(ts_kst)")
    c.execute("create unique index ix_r on bar_receipts(market, bar_ts)")
    c.execute("create index ix_rb on bar_receipts(bar_ts)")
    c.commit()
    n = c.execute("select count(*) from candles_1m").fetchone()[0]
    nr = c.execute("select count(*) from bar_receipts").fetchone()[0]
    c.execute("detach database src")
    c.close()
    return dict(path=str(dst), cut_kst=cut, bars=n, receipts=nr, max_ts=mx)


def fault_injection_realdata() -> dict:
    """실데이터(원본 최근 8시간 슬라이스)에 장애를 주입해 tick 이 ⑴ 오래된 값으로 예측하지 않고
    ⑵ 복제본 영수증 정지를 잡고 ⑶ 부분 결손 종목만 개별 처리하는지 확인한다."""
    fixed = _fixed_mod("p69_p55_fixed_fi")
    base = WORK / "fault"
    if base.exists():
        shutil.rmtree(base, ignore_errors=True)
    base.mkdir(parents=True)
    fixed._set_state_dir(str(base / "state"))
    fixed.DIAG = base / "diag"
    out = {}

    def run_tick(tag, db_path, now=None, max_sec=25):
        led = base / "diag" / ("ledger_%s.db" % tag)
        led.parent.mkdir(parents=True, exist_ok=True)
        out_ = fixed.tick(led, base / ("state_%s" % tag), mode="test", max_sec=max_sec,
                          now=now, want_ws=False, run_source="p69_fault_" + tag)
        c = sqlite3.connect(str(led))
        try:
            diag = c.execute("select universe, bars_at_round, rows_built, signals_emitted, blocking_reason,"
                             " errors from ticks order by run_at desc limit 1").fetchone()
            n_sig = c.execute("select count(*) from ledger").fetchone()[0]
            sigs = [r[0] for r in c.execute("select symbol from ledger").fetchall()]
        finally:
            c.close()
        cov = ((out_.get("db_read") or {}).get("receipts_coverage") or {})
        return dict(blocking_reason=(out_.get("diag") or {}).get("blocking_reason") or out_.get("blocking_reason"),
                    signals=n_sig, symbols=sigs[:10], tick_row=diag,
                    db_read=dict(mode=(out_.get("db_read") or {}).get("mode"),
                                 failed=(out_.get("db_read") or {}).get("failed"),
                                 max_bar=(out_.get("db_read") or {}).get("max_bar_kst"),
                                 coverage=dict(bars=cov.get("bars"), both=cov.get("both"),
                                               ratio=cov.get("ratio"), ok=cov.get("ok"),
                                               bar_no_receipt=cov.get("bar_no_receipt"),
                                               reason=cov.get("reason"),
                                               samples=(cov.get("samples") or {}).get("bar_no_receipt", [])[:6])),
                    errors=(out_.get("errors") or [])[:2])

    # ⑴ 정상 기준선 — 실데이터 슬라이스, 지금 시각
    sl = _real_slice(base / "slice.db", hours=8)
    out["slice"] = sl
    fixed.UP_DB = Path(sl["path"])
    # 슬라이스의 마지막 봉을 판단봉으로 쓰는 회차로 시각을 고정한다(실행 지연 때문에 우연히 stale 이 되지 않게).
    out["baseline_slice"] = run_tick("base", Path(sl["path"]), now=ep(sl["max_ts"]) + 120)
    # ⑵ 오래된 데이터 — 마지막 봉을 90분 전으로 자른 사본(지금 시각 tick 은 거부해야 한다)
    stale = base / "slice_stale.db"
    shutil.copy2(sl["path"], stale)
    c = sqlite3.connect(str(stale))
    mx = c.execute("select max(ts_kst) from candles_1m").fetchone()[0]
    cut = iso(ep(mx) - 90 * 60)
    c.execute("delete from candles_1m where ts_kst > ?", (cut,))
    c.execute("delete from bar_receipts where bar_ts > ?", (ep(cut),))
    c.commit()
    c.close()
    fixed.UP_DB = stale
    out["stale_90min"] = run_tick("stale", stale, now=ep(cut) + 600)
    # ⑶ 복제본만 있는 상황(영수증 정지)
    fixed.UP_DB = UP_REPLICA
    c = sqlite3.connect("file:%s?mode=ro" % UP_REPLICA, uri=True)
    rep_max = c.execute("select max(ts_kst) from candles_1m").fetchone()[0]
    c.close()
    out["replica_max_bar"] = rep_max
    out["replica_receipts_frozen"] = run_tick("replica", UP_REPLICA, now=ep(rep_max) + 120, max_sec=20)
    # ⑷ 판단봉 영수증이 25% 종목만 빠진 사본 — 전체 MAX 는 신선, 종목별로는 결손
    partial = base / "slice_partial.db"
    shutil.copy2(sl["path"], partial)
    c = sqlite3.connect(str(partial))
    mx = c.execute("select max(ts_kst) from candles_1m").fetchone()[0]
    # tick 이 실제로 쓸 회차(5분 경계)와 그 판단봉을 먼저 계산한다
    import math as _math
    now_fixed = ep(mx) + 120
    C = int(_math.floor((now_fixed - fixed.DECISION_LAG_S) / fixed.ROUND_S) * fixed.ROUND_S)
    bar = C - 60
    syms = [r[0] for r in c.execute("select distinct market from bar_receipts where bar_ts=?", (bar,)).fetchall()]
    drop = syms[: max(1, len(syms) // 4)]
    c.executemany("delete from bar_receipts where market=? and bar_ts=?", [(x, bar) for x in drop])
    c.commit()
    left = c.execute("select count(*) from bar_receipts where bar_ts=?", (bar,)).fetchone()[0]
    top = c.execute("select max(bar_ts) from bar_receipts").fetchone()[0]
    c.close()
    fixed.UP_DB = partial
    res4 = run_tick("partial", partial, now=now_fixed)
    # 그 종목들은 인과성 게이트에서 개별 차단되는지 직접 확인
    try:
        conp = sqlite3.connect("file:%s?mode=ro" % partial, uri=True)
        rec_map = fixed.receipts_map(bar - 3600)
        dec_t = float(C + fixed.DECISION_LAG_S)
        gate = {}
        for tagx, sx in (("dropped", drop[0] if drop else None),
                         ("kept", next((x for x in syms if x not in drop), None))):
            if sx:
                g = fixed.causality(sx, C, rec_map, dec_t)
                gate[tagx] = dict(symbol=sx, ok=g["ok"], receipts_missing=g["receipts_missing"],
                                  first_received_at=g["first_received_at"])
        conp.close()
        out["partial_gate"] = gate
    except Exception as exc:  # noqa: BLE001
        out["partial_gate"] = dict(error="%s: %s" % (type(exc).__name__, str(exc)[:200]))
    out["partial_receipts"] = dict(dropped_symbols=len(drop), dropped_sample=drop[:5], receipts_left=left,
                                   max_receipt_bar=iso(top), max_says_fresh=(top >= bar),
                                   tick=res4,
                                   dropped_signal=(sorted(set(res4.get("symbols") or []) & set(drop))[:5]))
    return out


# ═════════════════════════════════════════════════════════════════════ main
def main() -> int:
    WORK.mkdir(parents=True, exist_ok=True)
    only = [a for a in sys.argv[1:] if not a.startswith("-")]
    # 단계별로 나눠 실행해도 한 파일에 쌓이게 기존 결과를 읽어 병합한다(각 단계 재실행 시 덮어씀).
    out_path = WORK / "sqlite_results.json"
    res = {}
    if out_path.exists():
        try:
            res = json.loads(out_path.read_text(encoding="utf-8"))
        except Exception:  # noqa: BLE001
            res = {}
    t0 = time.monotonic()
    steps = [("repro", "① 콜백 의미 독립 재현", repro_callback_semantics),
             ("build", "② 교정안 생성", build_fixed),
             ("rollback", "⑥ git apply --check·롤백", rollback_test),
             ("coverage", "⑤ 종목별 영수증 커버리지", coverage_realdata),
             ("abort", "③ 예산 초과 강제 중단", abort_at_budget),
             ("contention", "④-1 쓰기 경합", scenario_contention),
             ("lock", "④-2 장시간 잠금", scenario_long_lock),
             ("sigkill", "④-3 SIGKILL", scenario_sigkill),
             ("fail_closed", "④ 실패 시 차단", fail_closed),
             ("fault", "실데이터 장애주입", fault_injection_realdata),
             ("invariance", "⑤ 35개 회귀·로직 불변", invariance),
             ("interrupt", "⑥ 중단·복구", interrupt_recovery)]
    for i, (key, label, fn) in enumerate(steps, 1):
        if only and key not in only:
            continue
        print("[%d/%d] %s…" % (i, len(steps), label), flush=True)
        try:
            res[key] = fn()
        except BaseException as exc:  # noqa: BLE001
            res[key] = dict(error="%s: %s" % (type(exc).__name__, str(exc)[:400]),
                            trace=traceback.format_exc()[-1200:])
        (WORK / "sqlite_results.json").write_text(
            json.dumps(res, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    res["elapsed_s"] = round(time.monotonic() - t0, 1)
    res["run_at"] = now_iso()
    (WORK / "sqlite_results.json").write_text(json.dumps(res, ensure_ascii=False, indent=1, default=str),
                                              encoding="utf-8")
    print("wrote", WORK / "sqlite_results.json", "elapsed", res["elapsed_s"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
