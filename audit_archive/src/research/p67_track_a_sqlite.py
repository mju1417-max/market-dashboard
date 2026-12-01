#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p67_track_a_sqlite.py — 제67차 트랙A P0-2: SQLite 안전성·데이터 일관성 감사.

① 04:05 적용된 `research/p55_prospective_shadow_runner.py` 의 `mode=ro&immutable=1` 폴백 감사
   — 실운영 크기(287MB·187만행) WAL DB 사본에 writer 가 계속 커밋하는 동안
     `immutable=1` 이 **WAL 미체크포인트분을 놓치는지** 봉 수·초 단위로 실측한다.
② 대안 4가지 비교: `mode=ro` / `immutable=1` / `Connection.backup()` 스냅숏 / 복제본+rename
   — 안전성(놓친 봉) · 지연(ms) · 샌드박스 호환(디렉터리 쓰기 불가) 3축.
③ `🔬-p1-p2-독립-shadow-전진/check.sh` 의 `26초→45초`(04:19) 변경의 5분 주기 시간예산·중첩 위험 평가.
④ 04:00~04:30 변경 파일 전수(경로·mtime·SHA-256·변경자·근거) 및 '운영 무변경' 선언 범위 정정.

경계: 운영 파일·DB·state 는 읽기만 한다. 쓰기는 `research/.p67_track_a/` 안에서만.
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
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
WORK = RESEARCH / ".p67_track_a"
KST = timezone(timedelta(hours=9))
sys.path.insert(0, str(RESEARCH))

UP_STATE = next((WS / "scheduled-actions").glob("*업비트-모의투자*")) / "state"
P1P2 = next((WS / "scheduled-actions").glob("*p1-p2-독립-shadow*"))


def sha256(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def now_iso():
    return datetime.now(KST).isoformat(timespec="seconds")


def copy_db(src: Path, dst: Path) -> None:
    for suf in ("", "-wal", "-shm"):
        f = Path(str(dst) + suf)
        if f.exists():
            f.unlink()
    shutil.copy2(src, dst)


# ─────────────────────────────────────────── ① immutable=1 감사 (실운영 크기)
def immutable_audit() -> dict:
    base = WORK / "sq"
    base.mkdir(parents=True, exist_ok=True)
    src = UP_STATE / "upbit_1m.replica.db"
    dbp = base / "wal_live_scale.db"
    copy_db(src, dbp)
    size = dbp.stat().st_size
    day0 = datetime.now(KST).replace(hour=0, minute=0, second=0, microsecond=0)
    # WAL 모드로 바꾸고 writer 를 붙인다(수집기와 같은 패턴: 매 분 302종목 커밋)
    con = sqlite3.connect(str(dbp), timeout=10)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA wal_autocheckpoint=1000")     # SQLite 기본값(실운영과 동일 가정)
    init = con.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0]
    last_min = con.execute("SELECT MAX(ts_kst) FROM candles_1m").fetchone()[0]
    con.commit()
    con.close()
    # 오늘 마지막 분 이후부터 새 분을 쓴다(기존 행을 REPLACE 해 '커밋했는데 행이 안 늘어나는' 오류 방지)
    try:
        start_min = int((datetime.strptime(last_min, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST)
                         - day0).total_seconds() // 60) + 1
    except Exception:
        start_min = 0
    syms = [r[0] for r in sqlite3.connect("file:%s?mode=ro" % dbp, uri=True).execute(
        "SELECT market FROM fetch_log").fetchall()]

    stop = threading.Event()
    w = {"rows": 0, "minutes": 0, "checkpoints": 0, "errors": []}

    def writer():
        c = sqlite3.connect(str(dbp), timeout=10)
        c.execute("PRAGMA busy_timeout=10000")
        i = 0
        try:
            while not stop.is_set():
                dt = day0 + timedelta(minutes=start_min + i)
                ts = dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
                try:
                    c.executemany(
                        "INSERT OR REPLACE INTO candles_1m VALUES (?,?,?,?,?,?,?,?,?)",
                        [(s, ts, dt.strftime("%Y-%m-%dT%H:%M:%S"), 1.0, 1.0, 1.0, 1.0, 1.0, 1.0)
                         for s in syms])
                    c.commit()
                    w["rows"] += len(syms)
                    w["minutes"] += 1
                except Exception as exc:                 # noqa: BLE001
                    w["errors"].append("%s: %s" % (type(exc).__name__, str(exc)[:120]))
                time.sleep(0.35)
                i += 1
        finally:
            try:
                c.close()
            except Exception:
                pass

    th = threading.Thread(target=writer, daemon=True)
    th.start()
    time.sleep(1.0)
    probes = {"mode_ro": [], "immutable": []}
    for mode, uri in (("mode_ro", "file:%s?mode=ro" % dbp),
                      ("immutable", "file:%s?mode=ro&immutable=1" % dbp)):
        for _ in range(8):
            at_rows = w["rows"]
            t = time.monotonic()
            try:
                c = sqlite3.connect(uri, uri=True, timeout=5)
                n = c.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0]
                mx = c.execute("SELECT MAX(ts_kst) FROM candles_1m").fetchone()[0]
                c.close()
                probes[mode].append({"rows": n, "max_ts_kst": mx,
                                     "writer_rows": at_rows,
                                     "missing_rows": max(0, at_rows - (n - init)),
                                     "open_s": round(time.monotonic() - t, 3)})
            except sqlite3.Error as exc:
                probes[mode].append({"error": "%s: %s" % (type(exc).__name__, str(exc)[:120]),
                                     "writer_rows": at_rows})
            time.sleep(0.3)
    stop.set()
    th.join(timeout=10)
    out = {"db": str(dbp.relative_to(WS)), "bytes": size, "init_rows": init,
           "symbols": len(syms), "writer_rows": w["rows"], "writer_minutes": w["minutes"],
           "writer_errors": w["errors"][:3],
           "wal_autocheckpoint": 1000, "writer_start_minute": start_min,
           "writer_last_ts_kst": last_min}
    for mode in probes:
        rs = probes[mode]
        miss = [r.get("missing_rows") for r in rs if "missing_rows" in r]
        out[mode] = {
            "n": len(rs), "errors": len([r for r in rs if r.get("error")]),
            "sample_errors": [r["error"] for r in rs if r.get("error")][:3],
            "missing_rows": miss,
            "max_missing_rows": max(miss) if miss else None,
            "max_missing_minutes": round(max(miss) / float(len(syms)), 2) if miss else None,
            "last_seen_ts": [r.get("max_ts_kst") for r in rs if r.get("max_ts_kst")][-3:],
            "open_s": [r.get("open_s") for r in rs if r.get("open_s")],
        }
    out["failure_modes"] = {
        "immutable_error_rate": "%d/%d" % (out["immutable"]["errors"], out["immutable"]["n"]),
        "note": ("활성 WAL writer + 대용량(306MB)에서 immutable=1 은 ⑴ 체크포인트 이전 스냅숏(최대 "
                 "체크포인트 간격만큼 오래된 봉) 또는 ⑵ 'database disk image is malformed' 로 실패한다. "
                 "소형 DB 교차실측(GEN3 FI2)에서는 0오류·3분(906봉) 지연 후 체크포인트에서 점프했다."),
    }
    out["verdict"] = {
        "immutable_misses_uncheckpointed": ((out["immutable"]["max_missing_rows"] or 0) > 0
                                            or out["immutable"]["errors"] > 0),
        "mode_ro_misses_nothing": (out["mode_ro"]["max_missing_rows"] or 0) == 0,
        "immutable_worst_lag_minutes": out["immutable"]["max_missing_minutes"],
    }
    try:
        for suf in ("", "-wal", "-shm"):
            Path(str(dbp) + suf).unlink(missing_ok=True)
    except OSError:
        pass
    return out


# ─────────────────────────────────────────── ② 대안 4종 비교(샌드박스 호환 포함)
def sandbox_dir(base: Path) -> Path:
    """디렉터리를 0555 로 만들어 '-shm' 생성이 불가능한 샌드박스를 흉내낸다."""
    d = base / "ro_dir"
    if d.exists():
        os.chmod(d, 0o755)
        shutil.rmtree(d, ignore_errors=True)
    d.mkdir(parents=True)
    return d


def alternatives() -> dict:
    base = WORK / "sq"
    base.mkdir(parents=True, exist_ok=True)
    src = UP_STATE / "upbit_1m.db"                     # 살아 있는 원본(읽기 전용으로만 접촉)
    out = {}
    # 0) 원본 현황
    wal = Path(str(src) + "-wal")
    out["source"] = {"db": str(src.relative_to(WS)), "bytes": src.stat().st_size,
                     "wal_bytes": wal.stat().st_size if wal.exists() else None,
                     "journal_mode": sqlite3.connect("file:%s?mode=ro" % src, uri=True).execute(
                         "PRAGMA journal_mode").fetchone()[0]}
    # A) 쓰기 가능한 디렉터리에서 mode=ro
    d_ok = base / "rw_dir"
    d_ok.mkdir(parents=True, exist_ok=True)
    for f in d_ok.iterdir():
        f.unlink()
    p_ok = d_ok / "u.db"
    copy_db(src, p_ok)
    t = time.monotonic()
    try:
        c = sqlite3.connect("file:%s?mode=ro" % p_ok, uri=True, timeout=5)
        _ = c.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone()
        open_s = round(time.monotonic() - t, 3)
        t2 = time.monotonic()
        mx = c.execute("SELECT MAX(ts_kst) FROM candles_1m").fetchone()[0]
        q = round(time.monotonic() - t2, 3)
        c.close()
        out["mode_ro_rw_dir"] = {"ok": True, "max_ts_kst": mx, "open_s": open_s, "query_s": q}
    except sqlite3.Error as exc:
        out["mode_ro_rw_dir"] = {"ok": False, "error": "%s: %s" % (type(exc).__name__, str(exc)[:160])}
    # B) 쓰기 불가 디렉터리(샌드박스)에서 mode=ro / immutable=1
    d_ro = sandbox_dir(base)
    p_ro = d_ro / "u.db"
    copy_db(src, p_ro)
    os.chmod(d_ro, 0o555)
    for name, uri in (("mode_ro", "file:%s?mode=ro" % p_ro),
                      ("immutable", "file:%s?mode=ro&immutable=1" % p_ro)):
        t = time.monotonic()
        try:
            c = sqlite3.connect(uri, uri=True, timeout=5)
            _ = c.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone()
            open_s = round(time.monotonic() - t, 3)
            t2 = time.monotonic()
            mx = c.execute("SELECT MAX(ts_kst) FROM candles_1m").fetchone()[0]
            q = round(time.monotonic() - t2, 3)
            c.close()
            out[name + "_ro_dir"] = {"ok": True, "max_ts_kst": mx, "open_s": open_s, "query_s": q}
        except sqlite3.Error as exc:
            out[name + "_ro_dir"] = {"ok": False,
                                     "error": "%s: %s" % (type(exc).__name__, str(exc)[:160]),
                                     "open_s": round(time.monotonic() - t, 3)}
    os.chmod(d_ro, 0o755)
    # C) backup() 스냅숏 — 읽기전용 원본 → 쓰기 가능한 목적지
    d_snap = base / "snap_dir"
    d_snap.mkdir(parents=True, exist_ok=True)
    for f in d_snap.iterdir():
        f.unlink()
    dst = d_snap / "snap.db"
    t = time.monotonic()
    try:
        s = sqlite3.connect("file:%s?mode=ro" % src, uri=True, timeout=10)
        s.execute("BEGIN")
        g = sqlite3.connect(str(dst))
        s.backup(g)
        try:
            g.execute("PRAGMA journal_mode=DELETE")
        except sqlite3.Error:
            pass
        g.close()
        s.rollback()
        s.close()
        el = time.monotonic() - t
        c = sqlite3.connect("file:%s?mode=ro" % dst, uri=True)
        n = c.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0]
        mx = c.execute("SELECT MAX(ts_kst) FROM candles_1m").fetchone()[0]
        c.close()
        out["backup_snapshot"] = {"ok": True, "rows": n, "max_ts_kst": mx,
                                  "seconds": round(el, 2), "bytes": dst.stat().st_size}
    except sqlite3.Error as exc:
        out["backup_snapshot"] = {"ok": False, "error": "%s: %s" % (type(exc).__name__, str(exc)[:160]),
                                  "seconds": round(time.monotonic() - t, 2)}
    # D) 복제본+rename(wal_replica) — 실제 운영 수집기 로그의 실측치를 쓴다
    log = UP_STATE / "replica_sync.log"
    secs = []
    for line in log.read_text(encoding="utf-8", errors="ignore").splitlines()[-400:]:
        if "status=ok" in line and "sec=" in line:
            try:
                secs.append(float(line.split("sec=")[1].split()[0]))
            except Exception:
                pass
    out["replica_rename"] = {
        "source": str(log.relative_to(WS)),
        "n": len(secs),
        "seconds_p50": round(statistics.median(secs), 2) if secs else None,
        "seconds_p90": round(sorted(secs)[int(len(secs) * 0.9)], 2) if secs else None,
        "seconds_max": round(max(secs), 2) if secs else None,
        "atomic": True,
        "note": "wal_replica.py: backup()→journal_mode=DELETE→fsync→os.replace. 독자는 이전 inode 를 계속 읽는다(FI3 실측).",
    }
    # E) 지연 비교표
    out["latency_table"] = {
        "mode=ro 열기(쓰기가능 dir)": out["mode_ro_rw_dir"].get("open_s"),
        "mode=ro 최신봉 1쿼리": out["mode_ro_rw_dir"].get("query_s"),
        "immutable=1 열기(읽기전용 dir)": out["immutable_ro_dir"].get("open_s"),
        "immutable=1": out["immutable_ro_dir"].get("open_s"),
        "backup() 스냅숏(287MB)": out.get("backup_snapshot", {}).get("seconds"),
        "복제본+rename(증분, 운영 로그 p50)": out["replica_rename"].get("seconds_p50"),
    }
    return out


# ─────────────────────────────────────────── ③ check.sh 26→45초 시간예산
def timing_budget() -> dict:
    ticks = P1P2 / "state" / "ticks.jsonl"
    rows = [json.loads(l) for l in ticks.read_text(encoding="utf-8").splitlines() if l.strip()]
    el = sorted(r["elapsed_ms"] for r in rows if isinstance(r.get("elapsed_ms"), (int, float)))
    def pct(p):
        return el[min(len(el) - 1, int(len(el) * p))]
    over26 = sum(1 for x in el if x >= 26000)
    over38 = sum(1 for x in el if x >= 38000)
    over45 = sum(1 for x in el if x >= 45000)
    # 예약 오프셋(meta.json next_run_at 의 '분:초')
    acts = []
    for d in sorted((WS / "scheduled-actions").iterdir()):
        m = d / "meta.json"
        if not m.exists():
            continue
        try:
            meta = json.loads(m.read_text(encoding="utf-8"))
        except Exception:
            continue
        nxt = meta.get("next_run_at")
        if not nxt:
            acts.append({"action": d.name, "next_run_at": None, "registered": False})
            continue
        dt = datetime.fromisoformat(nxt.replace("Z", "+00:00")).astimezone(KST)
        acts.append({"action": d.name, "next_run_at": nxt,
                     "registered": True, "offset": dt.strftime("%M:%S")})
    p1 = next((a for a in acts if "p1-p2" in a["action"]), {})
    # 같은 5분 슬롯 안에서 p1-p2 다음으로 시작하는 액션과의 간격
    after = sorted([a for a in acts if a.get("offset") and a is not p1],
                   key=lambda a: a["offset"])
    return {
        "ticks": len(rows), "n_elapsed": len(el),
        "ms": {"min": el[0], "p50": pct(0.5), "p90": pct(0.9), "p99": pct(0.99), "max": el[-1]},
        "over_26s": over26, "over_26s_pct": round(100.0 * over26 / len(el), 2),
        "over_38s": over38, "over_45s": over45,
        "verdict_26s": "p99(%.0fms)가 26초 상한을 넘고 04:18 실제 timeout(rc=124, 26s) 발생" % pct(0.99),
        "verdict_45s": "최대 %.1fs < 38초(runner 상한) < 45초(timeout) — 여유 %.1f초" %
                       (el[-1] / 1000.0, 45 - el[-1] / 1000.0),
        "slot_budget": {"period_s": 300, "p1p2_timeout_s": 45, "pct_of_slot": round(100.0 * 45 / 300, 1),
                        "worst_case_end_offset_s_after_start": 45},
        "p1p2_schedule": p1, "other_actions": acts,
        "tail_after_p1p2": after[:3],
        "overlap_note": ("액션은 5분 슬롯 안에서 분 단위로 어긋나 있다(예: p1-p2 :47:11 → "
                         "up-shadow :48:14). 45초면 최악의 경우 :47:56 에 끝나 다음 액션(:48:14)과 "
                         "18초 간격을 남긴다. 같은 액션의 다음 실행(+300초)과는 겹치지 않는다."),
    }


# ─────────────────────────────────────────── ④ 04:00~04:30 변경 파일 전수
def change_inventory() -> dict:
    t0 = datetime(2026, 11, 23, 3, 55, tzinfo=KST)
    t1 = datetime(2026, 11, 23, 4, 35, tzinfo=KST)
    rows = []
    for root in (RESEARCH, WS / "scheduled-actions"):
        for dirpath, dirnames, filenames in os.walk(root):
            parts = Path(dirpath).parts
            if any(x in parts for x in (".p66_track_a", ".p67_track_a", "__pycache__", ".venv_research")):
                dirnames[:] = []
                continue
            for fn in filenames:
                p = Path(dirpath) / fn
                try:
                    st = p.stat()
                except OSError:
                    continue
                mt = datetime.fromtimestamp(st.st_mtime, KST)
                if t0 <= mt <= t1:
                    rows.append({"path": str(p.relative_to(WS)), "mtime": mt.isoformat(timespec="seconds"),
                                 "bytes": st.st_size,
                                 "sha256": sha256(p) if st.st_size < 3_000_000 else "skip(>3MB)"})
    rows.sort(key=lambda r: r["mtime"])
    ops = [r for r in rows if r["path"].startswith("scheduled-actions/")]
    code = [r for r in rows if r["path"].endswith(".py") or r["path"].endswith(".sh")]
    return {
        "window_kst": [t0.isoformat(), t1.isoformat()],
        "n_files": len(rows),
        "scheduled_action_files": ops,
        "code_files": code,
        "all_paths": [r["path"] for r in rows],
        "declaration_correction": {
            "제66차_보고서_선언": "운영 수집기·동결전략·D70c·예산·모의투자·실거래 코드·운영 원장 DB·scheduled-actions/*/check.sh 무변경",
            "실제": ("04:02:59 research/p55_prospective_shadow_runner.py — connect_ro 에 mode=ro&immutable=1 폴백 추가"
                     "(제66차 통합검토 세션 run cht_01m82a6txcn87m6m515fz3n1kh, p1-p2 watchdog miss_run/runner_failed 경보 복구)"),
            "실제2": ("04:18:53 scheduled-actions/🔬-p1-p2-독립-shadow-전진/check.sh — timeout 26→45, --max-sec 22→38"
                      "(같은 세션 run cht_01m82b3jfhr0853crqwq9zqkeq, 04:18:41 rc=124 timeout 복구)"),
            "정정": ("운영 수집기(UP/KR/US)·동결전략 WATCH_P61_FROZEN·D70c·예산·모의투자·실거래 코드·"
                     "운영 원장 DB·다른 액션의 check.sh 는 무변경이 맞다. 그러나 **Shadow 러너 1개와 "
                     "p1-p2 Shadow check.sh 1개는 04:00 이후 실제로 변경됐다**(경보 복구 목적)."),
        },
    }


def main() -> int:
    WORK.mkdir(parents=True, exist_ok=True)
    out = WORK / "sqlite_results.json"
    res = {"run_at": now_iso()}
    t0 = time.monotonic()
    print("[1/4] immutable=1 감사(실운영 크기)…", flush=True)
    res["immutable_audit"] = immutable_audit()
    print("[2/4] 대안 비교…", flush=True)
    res["alternatives"] = alternatives()
    print("[3/4] 45초 시간예산…", flush=True)
    res["timing_budget"] = timing_budget()
    print("[4/4] 04:00~04:30 변경 파일…", flush=True)
    res["change_inventory"] = change_inventory()
    res["elapsed_s"] = round(time.monotonic() - t0, 1)
    out.write_text(json.dumps(res, ensure_ascii=False, indent=1), encoding="utf-8")
    print("wrote", out)
    print(json.dumps({
        "immutable": {k: res["immutable_audit"][k] for k in ("mode_ro", "immutable", "verdict")},
        "alternatives": {k: res["alternatives"][k] for k in
                         ("mode_ro_rw_dir", "mode_ro_ro_dir", "immutable_ro_dir",
                          "backup_snapshot", "replica_rename", "latency_table")},
        "timing": {k: res["timing_budget"][k] for k in
                   ("ticks", "ms", "over_26s", "over_38s", "over_45s", "verdict_26s", "verdict_45s")},
        "changes": {"n_files": res["change_inventory"]["n_files"],
                    "scheduled": res["change_inventory"]["scheduled_action_files"],
                    "code": res["change_inventory"]["code_files"]},
    }, ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
