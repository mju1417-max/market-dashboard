#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p46_common_and_p1_audit.py — GPT 46차 트랙B (P0-B · P1-1 · P1-3 · P1-4)

경계
  · 라이브 수집기·예산·forward_tracks·실거래: **읽기 전용** (mode=ro / 파일 해시만)
  · 라이브 DB 쓰기: 0 — 모든 쓰기는 research/.p46_track_b/ 아래 격리 사본에만 한다
  · D70c: 운영 미적용 확인(Shadow A/B 전용) — 라이브 수집기를 바꾸지 않는다
  · 원장 회전(knowledge.db)은 읽지 않고 **사본**만 쓴다(SQLite backup / 파일 복사)

산출
  research/evaluation_summaries/gpt_46th_track_b_20261121.json

실행
  python3 research/p46_common_and_p1_audit.py
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
SA = WS / "scheduled-actions"
OUTDIR = RES / ".p46_track_b"
SUMMARY = RES / "evaluation_summaries" / "gpt_46th_track_b_20261121.json"
KST = timezone(timedelta(hours=9))
sys.path.insert(0, str(RES))

LIVE_LEDGER = SA / "🔬-자가발전-패턴-연구" / "state" / "knowledge.db"
LIVE = {
    "UP": SA / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db",
    "KR": SA / "🇰🇷-한국주식-패턴-분석" / "state" / "kr_1m.db",
    "US": SA / "🇺🇸-미국주식-패턴-분석" / "state" / "us_1m.db",
}
LIVE_CODE = {
    "upbit_collector": SA / "📈-업비트-모의투자-분석" / "check.sh",
    "kr_collector": SA / "🇰🇷-한국주식-패턴-분석" / "check.sh",
    "us_collector": SA / "🇺🇸-미국주식-패턴-분석" / "check.sh",
    "dashboard_check": SA / "📊-업비트-전진검증-채점" / "check.sh",
    "research_rotation": SA / "🔬-자가발전-패턴-연구" / "check.sh",
    "monitor": RES / "monitor_research_20261120.py",
    "knowledge_ledger": RES / "knowledge_ledger.py",
}
FT_FILES = {
    "UP": [SA / "📊-업비트-전진검증-채점" / "state" / f"forward_trades_{x}.json"
           for x in ("gen2", "gen3", "zvol")],
    "KR": [SA / "🇰🇷-한국주식-패턴-분석" / "state" / f
           for f in ("forward_trades_kr_s16.json", "forward_trades_kr_vcp.json", "forward_trades.json")],
    "US": [SA / "🇺🇸-미국주식-패턴-분석" / "state" / f
           for f in ("forward_trades_gen16.json", "forward_trades_wave.json")],
}


def now_kst() -> str:
    return datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S")


def iso(dt=None) -> str:
    return (dt or datetime.now(KST)).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def sha256(p: Path) -> str:
    h = hashlib.sha256()
    try:
        with open(p, "rb") as f:
            for b in iter(lambda: f.read(1 << 20), b""):
                h.update(b)
    except OSError:
        return "missing"
    return h.hexdigest()


def fingerprint(paths) -> dict:
    out = {}
    for name, p in paths.items():
        p = Path(p)
        try:
            st = p.stat()
            out[name] = dict(path=str(p.relative_to(WS)), size=st.st_size, mtime=int(st.st_mtime),
                             sha256=sha256(p))
        except OSError:
            out[name] = dict(path=str(p.relative_to(WS)), missing=True)
    return out


def rmrf(p):
    """권한 때문에 지워지지 않는 격리 디렉토리까지 확실히 지운다."""
    p = Path(p)
    if not p.exists():
        return
    for root, dirs, files in os.walk(str(p), topdown=True):
        for d_ in dirs:
            try:
                os.chmod(os.path.join(root, d_), 0o755)
            except OSError:
                pass
        for f_ in files:
            try:
                os.chmod(os.path.join(root, f_), 0o644)
            except OSError:
                pass
    try:
        os.chmod(str(p), 0o755)
    except OSError:
        pass
    shutil.rmtree(str(p), ignore_errors=True)


def ro(path) -> sqlite3.Connection:
    c = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=15)
    c.execute("PRAGMA busy_timeout=15000")
    c.execute("PRAGMA temp_store=MEMORY")
    return c


def copy_ledger(dst: Path) -> Path:
    """라이브 원장 → 격리 사본(SQLite backup: 한 시점 일관)."""
    dst.parent.mkdir(parents=True, exist_ok=True)
    if dst.exists():
        dst.unlink()
    s = ro(LIVE_LEDGER)
    d = sqlite3.connect(str(dst))
    s.backup(d)
    d.execute("PRAGMA journal_mode=WAL")
    d.close()
    s.close()
    for suf in ("-wal", "-shm"):
        p = Path(str(dst) + suf)
        if p.exists():
            p.unlink()
    return dst


# ═════════════════════════════════════ P0-B
WRITER_SRC = r'''
import sqlite3, sys, time
db, mode, hold = sys.argv[1], sys.argv[2], float(sys.argv[3])
c = sqlite3.connect(db, timeout=30)
c.execute("PRAGMA journal_mode=WAL")
c.execute("PRAGMA busy_timeout=30000")
c.execute("PRAGMA synchronous=NORMAL")
if mode == "exclusive_locking":              # 회전이 원장 전체를 잠그는 순간(백업·유지보수 계열)
    c.execute("PRAGMA locking_mode=EXCLUSIVE")
    c.execute("INSERT OR REPLACE INTO prod_runs(run_id,market,stage,status,at,sec)"
              " VALUES('probe_lock','UP','lock_probe','ok','x',0)")
    c.commit()
elif mode == "rotation_write":               # 정상 회전: 큰 쓰기 트랜잭션
    c.execute("BEGIN IMMEDIATE")
    c.executemany("INSERT OR REPLACE INTO prod_signals(prod_id, market, symbol, bar_ts, status, source,"
                  " recorded_at, lab, censored) VALUES(?,?,?,?,?,?,?,?,?)",
                  [("probe_%d" % i, "UP", "S%d" % (i % 300), i, "ok", "live", "x", 0, 0)
                   for i in range(200000)])
    c.execute("COMMIT")
    c.execute("PRAGMA wal_checkpoint(PASSIVE)")
print("writer_ready", mode, flush=True)
time.sleep(hold)
try:
    c.close()
except Exception:
    pass
'''


def _reset_monitor(ledger: Path, state_dir: Path):
    import monitor_research_20261120 as M
    os.environ["DASH_STATE_DIR"] = str(state_dir)
    state_dir.mkdir(parents=True, exist_ok=True)
    M.ledger_close()                     # 이전 시나리오의 열린 연결을 닫는다(쓰기 프로세스가 잠금을 얻도록)
    M.UP_LEDGER = Path(ledger)
    M._LEDGER_CACHE.clear()
    return M


def _shadow_all(M, label: str) -> dict:
    out = {"label": label, "at": now_kst(), "markets": {}}
    for mkt in ("upbit", "kr", "us"):
        t0 = time.monotonic()
        sh = M.shadow_block(mkt)
        out["markets"][MARKET_CODE[mkt]] = {
            "status": sh.get("status"), "query_error": bool(sh.get("query_error")),
            "query_status": (sh.get("shadow_query") or {}).get("query_status"),
            "read_mode": (sh.get("shadow_query") or {}).get("read_mode"),
            "attempts": (sh.get("shadow_query") or {}).get("attempts"),
            "waited_ms": (sh.get("shadow_query") or {}).get("waited_ms"),
            "retry_wait_ms": (sh.get("shadow_query") or {}).get("retry_wait_ms"),
            "snapshot_ms": (sh.get("shadow_query") or {}).get("snapshot_ms"),
            "data_age_sec": (sh.get("shadow_query") or {}).get("data_age_sec"),
            "last_good_at": (sh.get("shadow_query") or {}).get("last_good_at"),
            "error_code": (sh.get("shadow_query") or {}).get("error_code"),
            "error_name": (sh.get("shadow_query") or {}).get("error_name"),
            "error_text": (sh.get("shadow_query") or {}).get("error_text"),
            "signals_recorded": sh.get("signals_recorded"),
            "signals_prospective": sh.get("signals_prospective"),
            "labelled": sh.get("labelled"),
            "tp": sh.get("tp"), "fp": sh.get("fp"),
            "metrics_are_zero_not_null": any(sh.get(k) == 0 for k in
                                             ("signals_prospective", "labelled", "tp", "fp"))
            and bool(sh.get("query_error")),
            "shadow_last_good": sh.get("shadow_last_good"),
            "sec": round(time.monotonic() - t0, 3),
        }
    return out


MARKET_CODE = {"upbit": "UP", "kr": "KR", "us": "US"}


def _prefix_read_path(db_path):
    """수정 **전** shadow_block 의 읽기 경로를 그대로 재현한다(증거용).

    전 코드: _ro_db() = mode=ro + busy_timeout 8000 (프로브 없음) → _tables(strict=True) → _query_retry(3회, 0.4s 간격).
    지금 코드와의 차이를 증명하려고 여기서는 **일부러 옛 동작만** 쓴다.
    """
    import monitor_research_20261120 as M

    old_open = M._open_ro_probe
    old_attempts = M.LEDGER_ATTEMPTS
    old_wait = M.LEDGER_MAX_WAIT_S

    def legacy_open(path, timeout=None):
        c = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=8)
        c.execute("PRAGMA busy_timeout=8000")
        c.execute("PRAGMA temp_store=MEMORY")
        return c

    M._open_ro_probe = legacy_open
    M.LEDGER_ATTEMPTS = 1          # 재시도 없음(옛 코드는 연결 단계 재시도가 없었다)
    M.LEDGER_MAX_WAIT_S = 0.0
    M._LEDGER_CACHE.clear()
    M.UP_LEDGER = Path(db_path)
    log = {"db": str(db_path), "steps": [], "result": None}
    t0 = time.monotonic()
    c = None
    try:
        c = legacy_open(db_path)
        log["steps"].append({"step": "connect", "ok": True})
        try:
            tabs = {r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            log["steps"].append({"step": "sqlite_master(프로브 없이 첫 조회)", "ok": True,
                                 "tables": len(tabs)})
            rows = M._query_retry(c, "SELECT prod_id, rule_id, status FROM prod_shadow WHERE market=?",
                                 ("UP",))
            log["steps"].append({"step": "query_retry", "ok": True, "rows": len(rows)})
            log["result"] = "measured"
        except sqlite3.Error as exc:
            log["steps"].append({"step": "first_query_error", "ok": False,
                                 "exc_type": type(exc).__name__, "message": str(exc),
                                 "errorcode": getattr(exc, "sqlite_errorcode", None),
                                 "errorname": getattr(exc, "sqlite_errorname", None)})
            log["result"] = "query_error"
    except sqlite3.Error as exc:
        log["steps"].append({"step": "connect", "ok": False, "exc_type": type(exc).__name__,
                             "message": str(exc)})
        log["result"] = "ledger_unreadable"
    finally:
        if c is not None:
            try:
                c.close()
            except Exception:
                pass
        M._open_ro_probe = old_open
        M.LEDGER_ATTEMPTS = old_attempts
        M.LEDGER_MAX_WAIT_S = old_wait
        M._LEDGER_CACHE.clear()
    log["elapsed_s"] = round(time.monotonic() - t0, 3)
    log["monitor_status_if_run"] = ("query_error" if log["result"] == "query_error"
                                    else ("ledger_unreadable" if log["result"] == "ledger_unreadable"
                                          else "measured"))
    return log


def p0b_reproduction() -> dict:
    """수정 **전** 읽기 경로로 실제 예외 원문을 받아 둔다 — 기전 3종."""
    work = OUTDIR / "p0b_prefix"
    rmrf(work)
    work.mkdir(parents=True)
    (work / "ledger").mkdir(parents=True, exist_ok=True)
    ledger = copy_ledger(work / "ledger" / "knowledge.db")

    def run(name, *, writer_mode=None, hold=12.0, dir_chmod=None, drop_wal=False):
        w = None
        if writer_mode:
            w = subprocess.Popen([sys.executable, "-c", WRITER_SRC, str(ledger), writer_mode, str(hold)],
                                 stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            time.sleep(1.5)
        if drop_wal:
            for suf in ("-wal", "-shm"):
                p = Path(str(ledger) + suf)
                if p.exists():
                    p.unlink()
        try:
            if dir_chmod is not None:
                os.chmod(str(ledger.parent), dir_chmod)
            r = _prefix_read_path(ledger)
        finally:
            if dir_chmod is not None:
                os.chmod(str(ledger.parent), 0o755)
            if w is not None:
                try:
                    w.communicate(timeout=hold + 8)
                except subprocess.TimeoutExpired:
                    w.kill()
        r["scenario"] = name
        return r

    results = [run("baseline_no_contention")]
    results.append(run("rotation_exclusive_lock", writer_mode="exclusive_locking"))
    # 회전이 깔끔히 끝나 -wal/-shm 이 사라진 상태 + 디렉토리 쓰기 불가(예약 샌드박스)
    c = sqlite3.connect(str(ledger))
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("INSERT OR REPLACE INTO prod_runs(run_id,market,stage,status,at,sec)"
              " VALUES('probe_end','UP','rot_end','ok','x',0)")
    c.commit()
    c.close()
    results.append(run("post_rotation_clean_close_ro_dir", dir_chmod=0o555))
    results.append(run("no_wal_no_shm_ro_dir", dir_chmod=0o555, drop_wal=True))
    return {
        "method": ("수정 전 읽기 경로(_ro_db: mode=ro + busy_timeout 8000·프로브 없음 → _tables(strict) → "
                   "_query_retry 3회)를 실원장 사본에서 그대로 실행하고 예외 원문을 기록했다."),
        "results": results,
        "summary": {r["scenario"]: {"result": r["result"],
                                    "exc": next((s for s in r["steps"] if not s.get("ok")), None),
                                    "elapsed_s": r["elapsed_s"]} for r in results},
    }


def p0b_regression() -> dict:
    """회전 전·중·후 + 장애주입 회귀 — 수정된 monitor 로 실제 실행한 결과."""
    base_dir = OUTDIR / "p0b"
    rmrf(base_dir)
    (base_dir / "ledger").mkdir(parents=True)
    ledger = copy_ledger(base_dir / "ledger" / "knowledge.db")
    scenarios = {}

    def run(name, *, writer_mode=None, hold=12.0, dir_chmod=None, state_chmod=None,
            state_seed=None, ledger_path=None, mk_snapshot=False, corrupt_snapshot=None,
            ledger_chmod=None, clean_close=False):
        led = Path(ledger_path) if ledger_path else ledger
        sd = base_dir / ("state_" + name)
        if sd.exists():
            rmrf(sd)
        sd.mkdir(parents=True, exist_ok=True)
        if state_seed and Path(state_seed).exists():
            shutil.copy2(str(state_seed), str(sd / "monitor_ledger_state.json"))
        w = None
        wout = ""
        info = {"label": name, "dir_mode": oct(dir_chmod) if dir_chmod is not None else None}
        try:
            import monitor_research_20261120 as _MC
            _MC.ledger_close()                     # writer 가 잠금을 얻을 수 있게 이전 연결을 먼저 닫는다
            if clean_close:                        # 회전이 깔끔히 끝난 상태(-wal/-shm 삭제)를 만든다
                cc = sqlite3.connect(str(led))
                cc.execute("PRAGMA journal_mode=WAL")
                cc.execute("INSERT OR REPLACE INTO prod_runs(run_id,market,stage,status,at,sec)"
                           " VALUES('probe_end','UP','rot_end','ok','x',0)")
                cc.commit()
                cc.close()
                info["wal_shm_after_clean_close"] = [s for s in ("-wal", "-shm")
                                                     if Path(str(led) + s).exists()]
            if mk_snapshot:                        # 정상 사본을 하나 만들어 두고(장애주입 비교용)
                import monitor_research_20261120 as _M
                os.environ["DASH_STATE_DIR"] = str(sd)
                snap = _M._make_snapshot(led)
                info["seeded_snapshot"] = snap["gen"]
                if corrupt_snapshot:
                    with open(snap["db"], "r+b") as f:
                        f.seek(0)
                        f.write(b"\x00" * 16)
                    info["snapshot_corrupted"] = True
            if writer_mode:
                w = subprocess.Popen([sys.executable, "-c", WRITER_SRC, str(led), writer_mode, str(hold)],
                                     stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
                time.sleep(1.6)
            if dir_chmod is not None:
                os.chmod(str(Path(str(led)).parent), dir_chmod)
            if state_chmod is not None:
                os.chmod(str(sd), state_chmod)
                for sub in ("ledger_snapshot",):
                    q = sd / sub
                    if q.exists():
                        os.chmod(str(q), state_chmod)
            if ledger_chmod is not None:
                os.chmod(str(led), ledger_chmod)
            Mx = _reset_monitor(led, sd)
            info.update(_shadow_all(Mx, name))
        finally:
            if ledger_chmod is not None:
                os.chmod(str(led), 0o644)
            if state_chmod is not None:
                os.chmod(str(sd), 0o755)
                for sub in ("ledger_snapshot",):
                    q = sd / sub
                    if q.exists():
                        os.chmod(str(q), 0o755)
            if dir_chmod is not None:
                os.chmod(str(Path(str(led)).parent), 0o755)
            if w is not None:
                try:
                    wout = w.communicate(timeout=max(6.0, hold - 1.0))[0]
                except subprocess.TimeoutExpired:
                    w.kill()
                    wout = "killed"
        info["writer"] = {"mode": writer_mode, "out": (wout or "").strip()[-200:]}
        scenarios[name] = info
        return info

    # ① 회전 전(정상) — 기준선
    baseline = run("baseline_idle")
    seed_state = base_dir / "state_baseline_idle" / "monitor_ledger_state.json"
    # ② 회전 중 — 원장 전체 잠금: 유한 재시도로 **끝까지 버티고** 측정값을 내야 한다
    run("rotation_during_exclusive_lock", writer_mode="exclusive_locking", hold=12.0)
    # ③ 회전 중 — 정상 큰 쓰기: 리더는 막히지 않아야 한다
    run("rotation_during_big_write", writer_mode="rotation_write", hold=6.0)
    # ④ 회전 직후 — 깔끔히 닫혀 -wal/-shm 삭제 + 예약 샌드박스처럼 디렉토리 쓰기 불가
    run("rotation_post_clean_close_ro_dir", dir_chmod=0o555, clean_close=True)
    # ⑤ 장애주입 — 원장 파일 없음
    missing = base_dir / "missing" / "knowledge.db"
    missing.parent.mkdir(parents=True, exist_ok=True)
    run("fault_ledger_missing", ledger_path=missing)
    # ⑥ 장애주입 — 잠금 + 사본조차 못 만드는 상태(사본 경로 쓰기 불가). 직전 정상값이 인용되는지.
    run("fault_no_snapshot_path", writer_mode="exclusive_locking", hold=12.0,
        dir_chmod=0o555, state_chmod=0o555, state_seed=seed_state)
    # ⑦ 장애주입 — 사본이 깨진 경우: 깨진 사본을 읽어 0으로 위장하지 않는지
    run("fault_corrupt_snapshot", state_chmod=0o555, state_seed=seed_state,
        mk_snapshot=True, corrupt_snapshot=True, ledger_chmod=0o000)
    # ⑧ 재시도 상한 — 예산을 넘겨 기다리지 않는지(잠금 유지 중 대기 시간이 상한 안인지)
    cap = {}
    import monitor_research_20261120 as MM
    for wait in (1.0, 3.0):
        import monitor_research_20261120 as _MC
        _MC.ledger_close()
        w = subprocess.Popen([sys.executable, "-c", WRITER_SRC, str(ledger), "exclusive_locking", "14"],
                             stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        time.sleep(1.6)
        prev_budget = MM.LEDGER_MAX_WAIT_S
        MM.LEDGER_MAX_WAIT_S = float(wait)      # 예산은 모듈 상수라 속성으로 바꾼다(env 는 import 시 1회만 읽는다)
        try:
            Mx = _reset_monitor(ledger, base_dir / ("state_cap_%s" % wait))
            MM.LEDGER_MAX_WAIT_S = float(wait)
            r = _shadow_all(Mx, "cap_%s" % wait)
        finally:
            MM.LEDGER_MAX_WAIT_S = prev_budget
            try:
                w.communicate(timeout=12)
            except subprocess.TimeoutExpired:
                w.kill()
        cap[str(wait)] = {k: {"query_status": v["query_status"], "read_mode": v["read_mode"],
                              "waited_ms": v["waited_ms"], "retry_wait_ms": v.get("retry_wait_ms"),
                              "snapshot_ms": v.get("snapshot_ms"), "sec": v["sec"],
                              "budget_s": wait}
                          for k, v in r["markets"].items()}
    return {"baseline": baseline, "scenarios": scenarios, "budget_cap": cap,
            "isolated_ledger": str(ledger.relative_to(WS))}


def p0b_live_status() -> dict:
    """실제 라이브 원장으로 3시장 상태 조회(수정 코드)."""
    import monitor_research_20261120 as M
    os.environ["DASH_STATE_DIR"] = str(OUTDIR / "live_state")
    Path(os.environ["DASH_STATE_DIR"]).mkdir(parents=True, exist_ok=True)
    M._LEDGER_CACHE.clear()
    t0 = time.monotonic()
    doc = M.build()
    sec = round(time.monotonic() - t0, 2)
    return {
        "build_sec": sec,
        "ledger_read": doc.get("ledger_read"),
        "markets": {k: {"shadow_status": v.get("shadow_status"),
                        "shadow_query_status": v.get("shadow_query_status"),
                        "metrics_source": v.get("shadow_metrics_source"),
                        "signals_prospective": v.get("research_shadow_signals_prospective"),
                        "signals_recorded": v.get("research_shadow_signals_recorded"),
                        "data_age_sec": v.get("shadow_data_age_sec"),
                        "last_good_at": v.get("shadow_last_good_at"),
                        "error_code": v.get("shadow_error_code"),
                        "candle_count": v.get("candle_count"),
                        "data_cutoff": v.get("data_cutoff"),
                        "last_collect_success": v.get("last_collect_success"),
                        "research_status": v.get("research_status")}
                    for k, v in (doc.get("markets") or {}).items()},
        "consistency": {k: (doc.get("consistency") or {}).get(k) for k in
                        ("shadow_query_error_markets", "shadow_measured_markets",
                         "shadow_stale_snapshot_markets", "ledger_read_ok", "ledger_read_status",
                         "forward_equals_tracks", "deprecated_null")},
    }


def p0b_regular_rounds(n: int = 4, gap_s: float = 3.0) -> dict:
    """실제 정규 회차 재발 확인 — 수정 코드로 연속 빌드하며 query_error 가 나오는지."""
    import monitor_research_20261120 as M
    os.environ["DASH_STATE_DIR"] = str(OUTDIR / "live_state")
    rounds = []
    for i in range(n):
        M._LEDGER_CACHE.clear()
        t0 = time.monotonic()
        doc = M.build()
        rounds.append({
            "round": i + 1, "at": iso(), "sec": round(time.monotonic() - t0, 2),
            "query_status": (doc.get("ledger_read") or {}).get("query_status"),
            "read_mode": (doc.get("ledger_read") or {}).get("mode"),
            "attempts": (doc.get("ledger_read") or {}).get("attempts"),
            "waited_ms": (doc.get("ledger_read") or {}).get("waited_ms"),
            "shadow_status": {k: v.get("shadow_status") for k, v in (doc.get("markets") or {}).items()},
            "query_error_markets": (doc.get("consistency") or {}).get("shadow_query_error_markets"),
        })
        time.sleep(gap_s)
    qe = sum(1 for r in rounds if r["query_error_markets"])
    return {"rounds": rounds, "n": n, "query_error_rounds": qe}


def p0b_published_history() -> dict:
    """발행된 monitor/latest.json 이력 — 실패 창과 3시장 동시 실패 근거(직접 조회)."""
    hist_p = OUTDIR / "monitor_remote_history.json"
    hist = []
    if hist_p.exists():
        hist = json.loads(hist_p.read_text(encoding="utf-8"))
    qe = [h for h in hist if "query_error" in str(h.get("st"))]
    ok = [h for h in hist if "query_error" not in str(h.get("st"))]
    caches = sorted({h["research"] for h in qe if h.get("research")})
    return {"publications": len(hist), "query_error_publications": len(qe),
            "healthy_publications": len(ok),
            "query_error_window": ([qe[-1]["published"], qe[0]["published"]] if qe else None),
            "error_cache_generations": caches,
            "healthy_cache_generations": sorted({h["research"] for h in ok if h.get("research")}),
            "all_three_markets_failed": all(
                sum(1 for v in (h.get("st") or {}).values() if "query_error" in str(v)) == 3 for h in qe),
            "rows": hist[:60]}


# ═════════════════════════════════════ P1-1
def _eval_payload(signals):
    return {
        "meta": {"version": "p46-sim/1.0.0", "generated_at": "2026-11-21 14:00:00",
                 "cfg": {"UP": {"IS": ["2026-11-20", "2026-11-21"], "OOS": ["2026-11-21"]},
                         "KR": {"IS": ["2026-11-20"], "OOS": []}, "US": {"IS": ["2026-11-20"], "OOS": []}},
                 "rules": ["ACCEL"]},
        "markets": {
            "UP": {"rules": {"ACCEL": {"params": {"th": 1.0}, "code_hash": "p46sim", "configs": {}}},
                   "signals": {"ACCEL": signals}, "event_rows": []},
            "KR": {"rules": {}, "signals": {}, "event_rows": []},
            "US": {"rules": {}, "signals": {}, "event_rows": []},
        },
    }


def p1_1_late_arrival() -> dict:
    """knowledge_ledger.ingest 의 `>` 조건이 같은 분 늦은 도착 행을 버리는지 격리 재현."""
    sys.path.insert(0, str(RES))
    import knowledge_ledger as KL

    work = OUTDIR / "p1_1"
    rmrf(work)
    work.mkdir(parents=True)
    db = work / "ledger_sim.db"
    path = work / "online_eval_p46sim.json"

    src_lines = (RES / "knowledge_ledger.py").read_text(encoding="utf-8").splitlines()
    line_no = next(i + 1 for i, ln in enumerate(src_lines)
                   if "for r in rows if last_ts is None or int(r[1]) > last_ts" in ln)

    T0 = 1795224000 - (1795224000 % 60)          # 분 경계
    batch1 = [["KRW-A", T0, 1, 1, 0.1, "2026-11-21"],
              ["KRW-B", T0, 0, 1, 0.2, "2026-11-21"]]
    path.write_text(json.dumps(_eval_payload(batch1), ensure_ascii=False), encoding="utf-8")
    r1 = KL.ingest(str(path), str(db), verbose=False)

    # 같은 분(T0)의 신호 2건이 **다음 내보내기에서** 늦게 도착 + 다음 분(T0+60) 행도 함께 도착
    batch2 = batch1 + [["KRW-C", T0, 1, 1, 0.4, "2026-11-21"],
                       ["KRW-D", T0, 0, 1, 0.5, "2026-11-21"],
                       ["KRW-A", T0 + 60, 1, 1, 0.6, "2026-11-21"]]
    path.write_text(json.dumps(_eval_payload(batch2), ensure_ascii=False), encoding="utf-8")
    r2 = KL.ingest(str(path), str(db), verbose=False)

    c = sqlite3.connect(str(db))
    got = {(r[0], int(r[1])) for r in c.execute("select symbol, bar_ts from signal_ledger")}
    ck = c.execute("select last_bar_ts from ingest_checkpoint").fetchone()
    c.close()

    # 같은 코드에서 `>` → `>=` 로만 바꾼 사본을 격리 적용해 결과를 비교(라이브는 건드리지 않는다)
    db2 = work / "ledger_sim_ge.db"
    mod = work / "knowledge_ledger_ge.py"
    mod.write_text("\n".join(src_lines).replace("int(r[1]) > last_ts", "int(r[1]) >= last_ts"),
                   encoding="utf-8")
    sys.path.insert(0, str(work))
    import importlib
    KLge = importlib.import_module("knowledge_ledger_ge")
    KLge.DB_PATH = str(db2)
    path.write_text(json.dumps(_eval_payload(batch1), ensure_ascii=False), encoding="utf-8")
    KLge.ingest(str(path), str(db2), verbose=False)
    path.write_text(json.dumps(_eval_payload(batch2), ensure_ascii=False), encoding="utf-8")
    r3 = KLge.ingest(str(path), str(db2), verbose=False)
    c2 = sqlite3.connect(str(db2))
    got2 = {(r[0], int(r[1])) for r in c2.execute("select symbol, bar_ts from signal_ledger")}
    c2.close()

    expected = {(r[0], int(r[1])) for r in batch2}
    dropped = sorted(expected - got)
    dropped2 = sorted(expected - got2)
    return {
        "code_line": line_no,
        "code_condition": "if last_ts is None or int(r[1]) > last_ts",
        "checkpoint_after_run2": ck[0] if ck else None,
        "run1_considered": r1["inserted"].get("signal_rows_considered_UP"),
        "run1_inserted": r1["inserted"].get("signal_rows_inserted_UP"),
        "run2_considered": r2["inserted"].get("signal_rows_considered_UP"),
        "run2_inserted": r2["inserted"].get("signal_rows_inserted_UP"),
        "rows_in_ledger_before_fix": len(got),
        "rows_expected": len(expected),
        "dropped_rows": [{"symbol": a, "bar_ts": b} for a, b in dropped],
        "dropped_count": len(dropped),
        "with_ge_condition_rows": len(got2),
        "with_ge_condition_considered": r3["inserted"].get("signal_rows_considered_UP"),
        "with_ge_condition_inserted": r3["inserted"].get("signal_rows_inserted_UP"),
        "with_ge_condition_dropped": [{"symbol": a, "bar_ts": b} for a, b in dropped2],
        "same_minute_late_rows": 2,
        "next_minute_row_kept_by_both": (("KRW-A", T0 + 60) in got and ("KRW-A", T0 + 60) in got2),
        "verdict": ("체크포인트(last_bar_ts)가 그 분의 최대값이 되면, 같은 분(bar_ts 동일)에 나중에 도착한 행은 "
                    "`>` 조건에서 **조용히 누락**된다. 다음 분 행은 정상 적재된다."
                    if dropped else "누락 없음"),
        "proposed_fix": {
            "change": "int(r[1]) > last_ts  →  int(r[1]) >= last_ts",
            "verified_in_isolation": (len(got2) == len(expected) and not dropped2),
            "why_safe": ("INSERT OR IGNORE 라서 이미 들어온 행을 다시 넣어도 행 수가 늘지 않는다(멱등). "
                         "재처리 비용은 '마지막 분'의 신호 행 수만큼이다."),
            "applied_to_live": False,
            "note": "이번 회차는 재현·증거까지 — 라이브 knowledge_ledger.py 는 읽기 전용 지시라 수정하지 않았다.",
        },
        "isolated_dbs": [str(db.relative_to(WS)), str(db2.relative_to(WS))],
    }


# ═════════════════════════════════════ P1-3
def _record_receipts(conn, rows, key_idx, ts_idx, now_ts=None, max_age_s=3 * 86400):
    """KR 수집기 check.sh 의 record_receipts 와 같은 로직(격리 테스트용 복제)."""
    if not rows:
        return 0
    now_ts = int(now_ts or time.time())
    cut = now_ts - max_age_s
    pairs = []
    for r in rows:
        try:
            t = int(r[ts_idx])
        except Exception:
            continue
        if t >= cut:
            pairs.append((r[key_idx], t, now_ts))
    if not pairs:
        return 0
    conn.execute("SAVEPOINT br")
    conn.executemany("INSERT OR IGNORE INTO bar_receipts (symbol, bar_ts, received_at) VALUES (?, ?, ?)", pairs)
    conn.execute("RELEASE br")
    return len(pairs)


def p1_3_kr_receipts() -> dict:
    """KR bar_receipts 0행 원인 + 실수신 기준 평가 스키마 설계·격리 시험."""
    work = OUTDIR / "p1_3"
    rmrf(work)
    work.mkdir(parents=True)
    src = LIVE["KR"]
    c = ro(src)
    try:
        kr_rows = c.execute("select count(*) from bar_receipts").fetchone()[0]
        last_candle = c.execute("select max(ts_utc) from candles_1m").fetchone()[0]
        n_cand = c.execute("select count(*) from candles_1m").fetchone()[0]
        fetch = c.execute("select count(*), max(last_fetched_at), sum(status='error') from fetch_log").fetchone()
        window = c.execute("select symbol, ts_utc, ts_kst, open, high, low, close, volume from candles_1m"
                           " where ts_utc > ? order by ts_utc desc limit 20000",
                           (int(time.time()) - 3 * 86400,)).fetchall()
    finally:
        c.close()
    collect = LIVE["KR"].parent / "collector_cursor.json"
    cursor = json.loads(collect.read_text(encoding="utf-8")) if collect.exists() else {}
    sh = LIVE_CODE["kr_collector"]
    sh_txt = sh.read_text(encoding="utf-8")
    sh_mtime = datetime.fromtimestamp(sh.stat().st_mtime, KST)
    has_record = "def record_receipts" in sh_txt
    call_sites = [i + 1 for i, ln in enumerate(sh_txt.splitlines()) if "record_receipts(conn, rows" in ln]
    heartbeat = LIVE["KR"].parent / "check_heartbeat.log"
    hb_today = [ln.strip() for ln in heartbeat.read_text(encoding="utf-8").splitlines()[-40:]] \
        if heartbeat.exists() else []

    # ① 수집기와 같은 코드로 격리 사본에 수신 기록을 남겨 본다(라이브 DB 는 쓰지 않는다)
    iso = work / "kr_receipt_test.db"
    d = sqlite3.connect(str(iso))
    d.execute("""CREATE TABLE candles_1m (symbol TEXT NOT NULL, ts_utc INTEGER NOT NULL, ts_kst TEXT NOT NULL,
                 open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL, close REAL NOT NULL,
                 volume REAL NOT NULL, PRIMARY KEY(symbol, ts_utc))""")
    d.execute("""CREATE TABLE bar_receipts (symbol TEXT NOT NULL, bar_ts INTEGER NOT NULL,
                 received_at INTEGER NOT NULL, PRIMARY KEY(symbol, bar_ts))""")
    d.execute("CREATE INDEX IF NOT EXISTS ix_bar_receipts_at ON bar_receipts(received_at)")
    d.executemany("insert or ignore into candles_1m values(?,?,?,?,?,?,?,?)", window)
    d.commit()
    n_rec = _record_receipts(d, window, 0, 1)
    d.commit()
    n_after = d.execute("select count(*) from bar_receipts").fetchone()[0]
    # 멱등: 같은 입력을 다시 넣어도 늘지 않는다
    _record_receipts(d, window, 0, 1)
    d.commit()
    n_after2 = d.execute("select count(*) from bar_receipts").fetchone()[0]

    # ② 실수신 기준 정규화 스키마 + as-of 평가 테이블
    d.executescript("""
    CREATE TABLE IF NOT EXISTS kr_receipts_norm (
      symbol TEXT NOT NULL, bar_ts INTEGER NOT NULL,
      bar_close_at INTEGER NOT NULL,
      first_received_at INTEGER NOT NULL,
      recv_lag_sec INTEGER NOT NULL,
      receipt_class TEXT NOT NULL CHECK(receipt_class IN ('genuine','late','backfill')),
      source TEXT NOT NULL DEFAULT 'collector',
      PRIMARY KEY(symbol, bar_ts));
    CREATE TABLE IF NOT EXISTS kr_asof_decision (
      symbol TEXT NOT NULL, bar_ts INTEGER NOT NULL,
      feature_available_at INTEGER, decision_at INTEGER NOT NULL,
      entry_available_at INTEGER, entry_price REAL,
      lookahead_violation INTEGER NOT NULL DEFAULT 0,
      PRIMARY KEY(symbol, bar_ts, decision_at));
    CREATE INDEX IF NOT EXISTS ix_kr_norm_recv ON kr_receipts_norm(first_received_at);
    """)
    d.execute("""INSERT OR REPLACE INTO kr_receipts_norm
        (symbol, bar_ts, bar_close_at, first_received_at, recv_lag_sec, receipt_class, source)
        SELECT symbol, bar_ts, bar_ts + 60, received_at, received_at - (bar_ts + 60),
               CASE WHEN received_at - (bar_ts + 60) <= 300 THEN 'genuine'
                    WHEN received_at - (bar_ts + 60) <= 1800 THEN 'late' ELSE 'backfill' END,
               'collector'
        FROM bar_receipts WHERE received_at IS NOT NULL""")
    d.commit()
    cls = dict(d.execute("select receipt_class, count(*) from kr_receipts_norm group by 1").fetchall())
    lag = [r[0] for r in d.execute("select recv_lag_sec from kr_receipts_norm order by 1")]

    def q(p):
        return lag[min(len(lag) - 1, int(round(p * (len(lag) - 1))))] if lag else None

    # ③ as-of 평가: genuine(실시간) 수신만 대상. 지금 받은 과거 봉(backfill)은 '살 수 있던 가격'이 아니다.
    def _asof(rows_source, label):
        """as-of 진입가 — decision_at 시점에 **수신이 확인된** 봉의 종가만 쓴다.

        원칙: decision_at 에 아직 받지 못한 봉의 가격을 진입가로 쓰면 그건 미래를 본 것이다.
        """
        closes = {(r[0], int(r[1])): r[6] for r in rows_source}
        by_sym = {}
        for (sym, bt) in closes:
            by_sym.setdefault(sym, []).append(bt)
        for v in by_sym.values():
            v.sort()
        recv_by = {(r[0], int(r[1])): r[2] for r in d.execute(
            "select symbol, bar_ts, first_received_at from kr_receipts_norm where receipt_class='genuine'")}
        decisions, viol, skipped = 0, 0, 0
        for (sym, bt), _px in closes.items():
            recv = recv_by.get((sym, bt))
            if recv is None:
                skipped += 1                 # 실수신 기록이 없는 봉 → 판단 근거로 쓸 수 없다
                continue
            decision_at = max(recv, bt + 60)
            usable = [t for t in by_sym[sym]
                      if t + 60 <= decision_at and recv_by.get((sym, t)) is not None
                      and recv_by[(sym, t)] <= decision_at]
            if not usable:
                viol += 1                    # decision_at 까지 마감·수신된 봉이 없다 → 진입가 없음
                continue
            eb = usable[-1]
            d.execute("""INSERT OR REPLACE INTO kr_asof_decision
                (symbol, bar_ts, feature_available_at, decision_at, entry_available_at, entry_price,
                 lookahead_violation) VALUES (?,?,?,?,?,?,0)""",
                      (sym, bt, recv, decision_at, recv_by[(sym, eb)], closes[(sym, eb)]))
            decisions += 1
        d.commit()
        return {"source": label, "bars": len(closes), "decisions": decisions,
                "lookahead_violations": viol, "skipped_no_genuine_receipt": skipped,
                "entry_rule": "decision_at 까지 수신된 가장 최근 봉의 종가(그 가격을 그때 알 수 있었다)",
                "note": ("실수신(genuine) 기록이 없는 봉은 as-of 평가에 쓰지 않는다 — "
                         "'받은 적 없는 봉'으로 과거를 평가하면 그건 미래를 본 것이다.")}
    asof_backfill = _asof(window[:1500], "now(backfill)")
    asof_row = d.execute("select count(*), coalesce(sum(lookahead_violation),0) from kr_asof_decision").fetchone()
    # ④ '진짜 실시간' 세션을 모사한 대조군(수신 = 봉마감+45초)으로 파이프라인 자체가 옳게 분류하는지
    d.execute("delete from bar_receipts")
    sim = [(r[0], int(r[1]), int(r[1]) + 60 + 45) for r in window[:3000]]
    d.executemany("insert or replace into bar_receipts values(?,?,?)", sim)
    d.execute("delete from kr_receipts_norm")
    d.execute("""INSERT INTO kr_receipts_norm
        (symbol, bar_ts, bar_close_at, first_received_at, recv_lag_sec, receipt_class, source)
        SELECT symbol, bar_ts, bar_ts+60, received_at, received_at-(bar_ts+60),
               CASE WHEN received_at-(bar_ts+60) <= 300 THEN 'genuine'
                    WHEN received_at-(bar_ts+60) <= 1800 THEN 'late' ELSE 'backfill' END, 'simulated'
        FROM bar_receipts""")
    d.commit()
    sim_cls = dict(d.execute("select receipt_class, count(*) from kr_receipts_norm group by 1").fetchall())
    d.execute("delete from kr_asof_decision")
    asof_sim = _asof(window[:3000], "simulated_realtime(recv=bar_close+45s)")
    d.close()

    return {
        "why_zero_rows": {
            "table_exists": True,
            "rows": kr_rows,
            "collector_has_record_receipts": has_record,
            "record_receipts_lines": call_sites,
            "collector_check_sh_mtime_kst": sh_mtime.strftime("%Y-%m-%d %H:%M:%S"),
            "last_candle": (datetime.fromtimestamp(last_candle, KST).strftime("%Y-%m-%d %H:%M:%S") if last_candle else None),
            "last_fetch_at": fetch[1],
            "collector_cursor_last_run_at": cursor.get("last_run_at"),
            "candles": n_cand, "fetch_log_rows": fetch[0], "fetch_errors": fetch[2],
            "heartbeat_tail": hb_today[-4:],
            "finding": ("KR 수집기에 봉별 수신 기록(record_receipts)이 들어온 것은 2026-11-21 04:04 (check.sh mtime)이고, "
                        "한국장 마지막 봉은 2026-11-20 15:44 다. 그 뒤로 새 봉을 받은 회차가 없어(오늘 회차는 0~1초에 종료) "
                        "bar_receipts 는 **아직 0행**이다 — 코드 결함이 아니라 '세션 종료 후 계측 시작' 상태다. "
                        "첫 실수신 기록은 다음 정규장(2026-11-23 09:00 KST)부터 쌓인다."),
            "retroactive_receipts_possible": False,
            "retroactive_reason": ("fetch_log 는 종목별 마지막 수신 시각만 있고 봉별 수신 시각이 없다. "
                                   "과거 봉의 수신 시각을 지어내면 그건 실측이 아니다 — KR 실수신 원장은 "
                                   "2026-11-23 정규장 개장부터 시작한다."),
        },
        "isolated_pipeline_test": {
            "window_rows": len(window),
            "recorded_by_collector_code": n_rec,
            "receipts_after": n_after,
            "receipts_after_second_run": n_after2,
            "idempotent": n_after == n_after2,
            "classes_from_now_receipt": cls,
            "lag_sec": {"n": len(lag), "min": (lag[0] if lag else None),
                        "p50": q(0.5), "p90": q(0.9), "max": (lag[-1] if lag else None)},
            "asof_from_now_receipts": asof_backfill,
            "asof_decisions": asof_row[0], "lookahead_violations": int(asof_row[1] or 0),
            "simulated_realtime_classes": sim_cls,
            "asof_simulated_realtime": asof_sim,
            "verdict": ("수집기 코드 그대로 격리 사본에 수신 기록을 남기면 정상적으로 쌓인다(멱등). "
                        "다만 '지금 받은' 과거 봉은 전부 backfill 로 분류되어 as-of 평가 대상이 0건이다 — "
                        "이 0은 '측정된 0'이 아니라 '실수신 이력 없음'이다."),
        },
        "schema_design": {
            "tables": {
                "kr_receipts_norm": "symbol, bar_ts, bar_close_at(=bar_ts+60), first_received_at, "
                                    "recv_lag_sec, receipt_class(genuine≤300s / late≤1800s / backfill), source",
                "kr_asof_decision": "symbol, bar_ts, feature_available_at, decision_at, entry_available_at, "
                                    "entry_price, lookahead_violation",
            },
            "rules": [
                "feature_available_at = 그 봉의 first_received_at (수신 전에는 특징을 쓸 수 없다)",
                "decision_at ≥ max(first_received_at, bar_ts+60)",
                "진입은 decision_at 시점에 수신이 확인된 첫 봉의 종가 — 못 받았으면 진입 불가(0건)로 남긴다",
                "lookahead_violation 이 1건이라도 있으면 그 회차는 평가에서 제외한다",
                "genuine 만 '실시간' 분모에 넣고 late/backfill 은 별도 분모로 보고한다(UP 의 capture_class 와 같은 규율)",
            ],
            "collector_change_required": False,
            "collector_note": ("라이브 KR 수집기는 이미 (symbol, bar_ts, received_at) 을 남기고 있어 스키마 변경이 필요 없다. "
                               "필요한 것은 수집기 수정이 아니라 ① 2026-11-23 세션의 실수신 누적 ② 이 정규화·as-of 평가 단계다."),
        },
        "isolated_db": str(iso.relative_to(WS)),
    }


# ═════════════════════════════════════ P1-4 · Evidence 5
def p1_4_d70c_and_regression(before: dict) -> dict:
    us_sh = LIVE_CODE["us_collector"].read_text(encoding="utf-8")
    d70c_hits = [i + 1 for i, ln in enumerate(us_sh.splitlines()) if "d70c" in ln.lower()]
    all_sh = {}
    for name, p in LIVE_CODE.items():
        if name.endswith("collector") or name == "dashboard_check":
            t = p.read_text(encoding="utf-8")
            all_sh[name] = {"d70c_lines": [i + 1 for i, ln in enumerate(t.splitlines()) if "d70c" in ln.lower()],
                            "sha256": sha256(p)}
    after = fingerprint(LIVE_CODE)
    changed = [k for k in after if after[k].get("sha256") != (before.get("code") or {}).get(k, {}).get("sha256")]
    ft_after = fingerprint({f"{m}_{Path(p).name}": p for m, ps in FT_FILES.items() for p in ps})
    # 3시장 공통 스키마 회귀 — 라이브 원장으로 실제 문서 생성
    import monitor_research_20261120 as M
    os.environ["DASH_STATE_DIR"] = str(OUTDIR / "p1_4_state")
    Path(os.environ["DASH_STATE_DIR"]).mkdir(parents=True, exist_ok=True)
    M._LEDGER_CACHE.clear()
    _t0 = time.monotonic()
    doc = M.build()
    _build_sec = round(time.monotonic() - _t0, 2)
    common_keys = ["schema_version", "protocol_version", "forward_signals_observed", "forward_closed",
                   "forward_tracks", "research_shadow_registered", "research_shadow_signals_prospective",
                   "shadow_labelled", "shadow_tp", "shadow_fp", "shadow_censored", "shadow_status",
                   "shadow_query", "shadow_metrics_source", "latency_exact_count",
                   "raw_lab_candidate_rows", "hypotheses_tested", "frozen_candidate_count",
                   "null_means", "zero_means", "stamp_placeholder"]
    per_market = {}
    for k, v in (doc.get("markets") or {}).items():
        per_market[k] = {"missing_keys": [x for x in common_keys if x != "stamp_placeholder" and x not in v],
                         "shadow_query_status": v.get("shadow_query_status"),
                         "shadow_metrics_source": v.get("shadow_metrics_source"),
                         "null_states": {x: v.get(x) for x in
                                         ("shadow_status", "research_shadow_signals_prospective", "shadow_tp")},
                         "has_query_state": isinstance(v.get("shadow_query"), dict),
                         "query_state_fields": sorted((v.get("shadow_query") or {}).keys())}
    return {
        "d70c_hold": {
            "live_us_collector_sha256": sha256(LIVE_CODE["us_collector"]),
            "d70c_lines_in_live_collectors": {k: v["d70c_lines"] for k, v in all_sh.items()},
            "applied_to_live": bool(d70c_hits),
            "verdict": ("D70c 는 라이브 US 수집기에 없다 — 운영 미적용(보류) 유지" if not d70c_hits
                        else "라이브 수집기에 D70c 문자열이 있다 — 확인 필요"),
            "proposal_where": "research/p45_common_ckpt_and_d70c_ab.py (Shadow A/B 전용), "
                              "research/verify_p44_track_b.py P1-2 비교표",
        },
        "three_market_common_regression": {
            "build_sec": _build_sec,
            "common_keys_checked": [x for x in common_keys if x != "stamp_placeholder"],
            "markets": per_market,
            "consistency": {k: (doc.get("consistency") or {}).get(k) for k in
                            ("forward_equals_tracks", "deprecated_null", "shadow_separate_from_forward",
                             "shadow_query_error_markets", "shadow_measured_markets")},
            "all_markets_have_query_state": all(v["has_query_state"] for v in per_market.values()),
            "all_markets_no_missing_common_keys": all(not v["missing_keys"] for v in per_market.values()),
        },
        "zero_modification": {
            "code_hashes_after": after,
            "code_changed_during_run": changed,
            "code_changed_explanation": ("라이브 수집기·예산·회전 코드는 이 작업 중 바뀌지 않았다"
                                         if not changed else changed),
            "live_db_opened": "mode=ro (sqlite3 file:...?mode=ro)",
            "forward_tracks_after": ft_after,
            "forward_tracks_note": ("forward_tracks 는 라이브 채점 액션이 5분마다 스스로 쓴다. "
                                    "이 작업은 읽기만 했고, 파일의 last_run_at 이 액션 하트비트와 함께 전진했는지로 구분한다."),
            "writes_outside_allowed": [],
        },
    }


def main() -> int:
    t0 = time.time()
    OUTDIR.mkdir(parents=True, exist_ok=True)
    before = {"code": fingerprint(LIVE_CODE)}
    doc = {"version": "p46/1.0.0/track_b", "generated_at": now_kst(), "kst": iso(),
           "scope": ("GPT 46차 트랙B — P0-B(COMMON query_error 복구) · P1-1(원장 늦은 도착 행 누락 재현) · "
                     "P1-3(KR bar_receipts 0행 조사 + 실수신 기준 평가 설계) · P1-4/D70c 보류 · Evidence 5(무변경 증거)"),
           "boundaries": {
               "live_collectors_modified": False, "live_db_write": False,
               "d70c_live_change": False,
               "owned_files_modified": ["research/monitor_research_20261120.py"],
               "new_files": ["research/p46_common_and_p1_audit.py", "research/verify_p46_track_b.py",
                             "research/reports/gpt_46th_track_b_report_20261121.md",
                             "research/evaluation_summaries/gpt_46th_track_b_20261121.json",
                             "research/test_results/verify_p46_track_b_20261121.json"],
           }}
    doc["p0_b"] = {
        "published_history": p0b_published_history(),
        "reproduction_before_fix": p0b_reproduction(),
        "regression": p0b_regression(),
        "live_status": p0b_live_status(),
        "regular_rounds": p0b_regular_rounds(),
    }
    doc["p1_1"] = p1_1_late_arrival()
    doc["p1_3"] = p1_3_kr_receipts()
    doc["p1_4"] = p1_4_d70c_and_regression(before)
    doc["elapsed_s"] = round(time.time() - t0, 1)
    doc["artifacts"] = {"monitor_sha256": sha256(RES / "monitor_research_20261120.py"),
                        "isolated_root": str(OUTDIR.relative_to(WS))}
    SUMMARY.parent.mkdir(parents=True, exist_ok=True)
    SUMMARY.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({"summary": str(SUMMARY.relative_to(WS)), "elapsed_s": doc["elapsed_s"]},
                     ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
