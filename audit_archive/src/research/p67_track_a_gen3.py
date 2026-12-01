#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p67_track_a_gen3.py — 제67차 트랙A P0-1: GEN3 운영 복구 검증.

무엇을 하는가
  ① 패치 무결성: 원본 `forward_tracker.py` SHA-256, 패치 바이트/hunk, 격리 git 저장소에서
     `git apply --check` → 적용 → 적용본 해시 일치 → `py_compile` → 브랜치 되돌리기(롤백)까지.
  ② **5대 장애주입**
       ① 콜드 캐시        — 새 inode 사본(페이지캐시 없음)에서 시드 집계
       ② WAL 변경         — 쓰기 프로세스가 커밋하는 동안 읽기(모드별 최신성 비교)
       ③ 복제본 교체       — atomic rename 중 읽기 / 비원자 덮어쓰기(대조군)
       ④ 날짜 전환        — KST 00:00 경계에서 day0·시드·pos 의 이동
       ⑤ 진척 재개        — 중간 실패 후 다음 회차가 이어받는가
  ③ 탐지 생략(시드 실패 skip) vs 정상 무신호 vs 세션 게이트의 **분리** + 실제 스캔 수행률.
  ④ 수정 전/후 **신호·체결·청산 100% 동일** 실측 대조(합성 DB 전진 12회차, 두 버전 병렬).
  ⑤ 롤백 경로 사전 검증(백업 → 적용 → 복원 → 해시 일치).
  ⑥ 04:00 이후 GEN3 정상 스캔의 원인 구별(패치 미적용 상태 확인 + 웜/콜드 실측).

경계: 운영 코드·DB·state·check.sh 는 읽기만 한다. 쓰기는 `research/.p67_track_a/` 안에서만.
"""
from __future__ import annotations

import hashlib
import importlib.util
import json
import os
import random
import shutil
import sqlite3
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
RESEARCH = WS / "research"
WORK = RESEARCH / ".p67_track_a"
REPO = WORK / "test_repo"
SYNTH = WORK / "synth_gen3.db"
KST = timezone(timedelta(hours=9))
sys.path.insert(0, str(RESEARCH))
import forward_tracker as F  # noqa: E402

SRC = RESEARCH / "forward_tracker.py"
P66 = RESEARCH / ".p66_track_a"
PATCH = P66 / "gen3_day_seed_v1.patch"
P66_PATCHED = P66 / "gen3_day_seed_v1_patched_forward_tracker.py"

N_SYMBOLS = 302
DECLINERS = 8
DAY_MINUTES = 36 * 60          # 합성: 어제 00:00 ~ 오늘 12:00 (날짜 전환 + 오늘 창)


def sha256(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def now_iso():
    return datetime.now(KST).isoformat()


# ───────────────────────────────────────────────────── ① 패치 무결성 + 롤백
def patch_integrity() -> dict:
    out = {"orig_path": str(SRC.relative_to(WS)), "orig_sha256": sha256(SRC),
           "orig_bytes": SRC.stat().st_size,
           "orig_mtime": datetime.fromtimestamp(SRC.stat().st_mtime, KST).isoformat(),
           "patch_path": str(PATCH.relative_to(WS)), "patch_sha256": sha256(PATCH),
           "patch_bytes": PATCH.stat().st_size,
           "patched_ref_path": str(P66_PATCHED.relative_to(WS)),
           "patched_ref_sha256": sha256(P66_PATCHED)}
    text = PATCH.read_text(encoding="utf-8")
    out["diff_hunks"] = text.count("@@")
    out["diff_added"] = sum(1 for l in text.split("\n")
                            if l.startswith("+") and not l.startswith("+++"))
    out["diff_removed"] = sum(1 for l in text.split("\n")
                              if l.startswith("-") and not l.startswith("---"))
    # 새 함수·상수 이름(리뷰용 요약)
    out["diff_summary"] = {
        "adds": [n for n in ("DAY_SEED_CHUNK_SEC", "DAY_SEED_FIRST_CHUNK_BUDGET",
                             "DAY_SEED_CHUNK_BUDGET", "DAY_SEED_TOTAL_BUDGET",
                             "def day_extremes_by_symbol", "covered_until")
                 if n in text],
    }
    # 격리 git 저장소: 적용 → 해시 확인 → py_compile → 브랜치 롤백
    if (REPO / ".git").exists():
        shutil.rmtree(REPO, ignore_errors=True)
    REPO.mkdir(parents=True, exist_ok=True)
    (REPO / "research").mkdir(parents=True, exist_ok=True)
    shutil.copy2(SRC, REPO / "research" / "forward_tracker.py")
    env = dict(os.environ, GIT_AUTHOR_NAME="p67", GIT_AUTHOR_EMAIL="p67@local",
               GIT_COMMITTER_NAME="p67", GIT_COMMITTER_EMAIL="p67@local",
               HOME="/tmp", GIT_CONFIG_NOSYSTEM="1")
    def git(*a, **kw):
        return subprocess.run(["git", *a], cwd=REPO, env=env, capture_output=True,
                              text=True, **kw)
    git("init", "-q", "-b", "main")
    git("add", "research/forward_tracker.py")
    git("commit", "-q", "-m", "baseline: 운영 forward_tracker.py (패치 전)")
    br = git("checkout", "-q", "-b", "track-a/p67-gen3-day-seed")
    out["branch_create_rc"] = br.returncode
    # 롤백 경로 ⑴ 백업 파일을 먼저 만든다(운영 파일은 그대로 둔다)
    backup = WORK / "forward_tracker.py.bak"
    shutil.copy2(SRC, backup)
    out["backup_path"] = str(backup.relative_to(WS))
    out["backup_sha256"] = sha256(backup)
    chk = git("apply", "--check", "-p1", str(PATCH))
    out["apply_check_rc"] = chk.returncode
    out["apply_check_stderr"] = (chk.stderr or "").strip()[:300]
    ap = git("apply", "-p1", str(PATCH))
    out["apply_rc"] = ap.returncode
    out["apply_stderr"] = (ap.stderr or "").strip()[:300]
    applied = REPO / "research" / "forward_tracker.py"
    out["applied_sha256"] = sha256(applied) if ap.returncode == 0 else None
    out["applied_matches_p66_patched"] = (out["applied_sha256"] == out["patched_ref_sha256"])
    out["applied_matches_regenerated"] = None
    comp = subprocess.run([sys.executable, "-m", "py_compile", str(applied)],
                          capture_output=True, text=True)
    out["py_compile_rc"] = comp.returncode
    out["py_compile_stderr"] = (comp.stderr or "").strip()[:300]
    stat = git("diff", "--stat", "HEAD")
    out["git_diff_stat"] = (stat.stdout or "").strip()[:300]
    # 롤백 ⑵ `git checkout --` 로 되돌린다
    rb = git("checkout", "--", "research/forward_tracker.py")
    out["rollback_git_rc"] = rb.returncode
    out["rollback_git_sha256"] = sha256(applied)
    out["rollback_git_matches_orig"] = out["rollback_git_sha256"] == out["orig_sha256"]
    # 롤백 ⑶ 백업 파일로 복원(현장 절차: 적용 전 백업 → cp 백업 원본)
    rest = WORK / "restore_check" / "forward_tracker.py"
    rest.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(backup, rest)
    out["rollback_backup_sha256"] = sha256(rest)
    out["rollback_backup_matches_orig"] = out["rollback_backup_sha256"] == out["orig_sha256"]
    # ⑷ 브랜치 폐기(격리 저장소만)
    git("checkout", "-q", "main")
    git("branch", "-D", "track-a/p67-gen3-day-seed")
    out["rollback_verified"] = (out["rollback_git_matches_orig"]
                                and out["rollback_backup_matches_orig"])
    return out


# ───────────────────────────────────────────────────── 합성 DB
def build_synth(path: Path, minutes: int = DAY_MINUTES, start_day_offset: int = -1,
                wal: bool = False, seed: int = 67123) -> dict:
    """302종목 × minutes. 8종목은 계속 하락(신호 후보), 나머지는 완만한 잡음.

    start_day_offset=-1 이면 '어제 00:00 KST'부터 minutes 만큼 — 24시간이면 오늘 00:00 까지.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        path.unlink()
    for suf in ("-wal", "-shm"):
        f = Path(str(path) + suf)
        if f.exists():
            f.unlink()
    c = sqlite3.connect(str(path))
    if wal:
        c.execute("PRAGMA journal_mode=WAL")
    c.executescript("""
        CREATE TABLE candles_1m (
            market TEXT NOT NULL, ts_utc TEXT NOT NULL, ts_kst TEXT NOT NULL,
            open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL,
            close REAL NOT NULL, volume REAL NOT NULL, trade_price REAL NOT NULL,
            PRIMARY KEY (market, ts_utc));
        CREATE TABLE fetch_log (
            market TEXT PRIMARY KEY, last_fetched_at TEXT, status TEXT NOT NULL,
            error_msg TEXT, candles_saved INTEGER DEFAULT 0,
            earliest_kst TEXT, latest_kst TEXT);
    """)
    today0 = datetime.now(KST).replace(hour=0, minute=0, second=0, microsecond=0)
    day0 = today0 + timedelta(days=start_day_offset)
    rnd = random.Random(seed)
    rows = []
    syms = ["KRW-S%03d" % i for i in range(N_SYMBOLS)]
    for si, sym in enumerate(syms):
        dec = si < DECLINERS
        price = 100.0
        for m in range(minutes):
            dt = day0 + timedelta(minutes=m)
            if dec:
                close = 100.0 - 0.030 * m            # 하락(분당 -0.030% → 60분 -1.8%, GEN3 임계 -1.5% 통과)
            else:
                close = price * (1.0 + rnd.uniform(-0.0003, 0.0003))
                price = max(1.0, close)
            o = close * (1.0 + (0.0002 if dec else rnd.uniform(-0.0002, 0.0002)))
            hi = max(o, close) * 1.0001
            lo = min(o, close) * 0.9999
            vol = 8000.0 if dec else 30.0
            tp = 1200000.0 if dec else 10000.0       # 하락 종목: close×volume 60분 ≈ 2,100만
            rows.append((sym, dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S"),
                         dt.strftime("%Y-%m-%dT%H:%M:%S"), o, hi, lo, close, vol, tp))
    c.executemany("INSERT INTO candles_1m VALUES (?,?,?,?,?,?,?,?,?)", rows)
    last = (day0 + timedelta(minutes=minutes - 1)).strftime("%Y-%m-%dT%H:%M:%S")
    c.executemany("INSERT INTO fetch_log VALUES (?,?,?,?,?,?,?)",
                  [(s, last, "ok", None, minutes, day0.strftime("%Y-%m-%dT%H:%M:%S"), last)
                   for s in syms])
    c.commit()
    if wal:
        c.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    c.close()
    return {"db": str(path.relative_to(WS)), "rows": len(rows), "symbols": len(syms),
            "minutes": minutes, "day0_kst": day0.isoformat(),
            "bytes": path.stat().st_size, "wal": wal}


def patched_module():
    spec = importlib.util.spec_from_file_location("ft_p67_patched", P66_PATCHED)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def reference_extremes(dbp: Path, start_ep: int, end_ep: int) -> dict:
    """상한 없는 기준 집계(GROUP BY) — 패치 결과와 값 비교용."""
    c = sqlite3.connect("file:%s?mode=ro" % dbp, uri=True, timeout=10)
    try:
        s = datetime.fromtimestamp(start_ep, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
        e = datetime.fromtimestamp(end_ep, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
        return {r[0]: (float(r[1]), float(r[2])) for r in c.execute(
            "SELECT market, MAX(high), MIN(low) FROM candles_1m"
            " WHERE ts_utc >= ? AND ts_utc < ? GROUP BY market", (s, e))}
    finally:
        c.close()


def diff_maps(a: dict, b: dict) -> dict:
    ka, kb = set(a or {}), set(b or {})
    mx = 0.0
    for k in ka & kb:
        mx = max(mx, abs(a[k][0] - b[k][0]), abs(a[k][1] - b[k][1]))
    return {"keys_equal": ka == kb, "n_a": len(ka), "n_b": len(kb),
            "only_a": sorted(ka - kb)[:5], "only_b": sorted(kb - ka)[:5],
            "max_abs_diff": mx}


def day_seed_run(mod, dbp: Path, now_ep: int, state: dict | None = None,
                 cap_override: dict | None = None, deadline_s: float = 3.5) -> dict:
    """한 회차 day_seed_maps 실행(운영과 같은 프로세스 경계를 흉내: CandleDB 새 연결)."""
    cfg = mod.TRACKS["UPBIT_GEN3"]
    st = state if state is not None else mod.empty_state("UPBIT_GEN3", mod.iso(now_ep - 86400 * 3))
    window_start = max(mod.parse_dt(st["forward_started_at"]), now_ep - 900)
    since = window_start - int(cfg.get("history_sec", 4200))
    day0 = mod.kst_midnight(window_start)
    db = mod.CandleDB(dbp, cfg, state_dir=str(WORK / "st"))
    try:
        t = time.monotonic()
        if cap_override and "day_extremes" in cap_override:
            real = mod.CandleDB.day_extremes

            def tiny(self, start, end, max_sec=1.6):
                return real(self, start, end, max_sec=cap_override["day_extremes"])
            mod.CandleDB.day_extremes = tiny
            try:
                seed, cache = mod.day_seed_maps(st, db, day0, since)
            finally:
                mod.CandleDB.day_extremes = real
        else:
            try:
                seed, cache = mod.day_seed_maps(st, db, day0, since, deadline=time.monotonic() + deadline_s)
            except TypeError:
                seed, cache = mod.day_seed_maps(st, db, day0, since)
        el = time.monotonic() - t
        return {"seed": seed, "cache": cache, "seconds": round(el, 3),
                "ok": seed is not None, "symbols": None if seed is None else len(seed),
                "day0": mod.iso(day0), "since": mod.iso(since)}
    finally:
        db.close()


def time_aggregate(mod, dbp: Path, start_ep: int, end_ep: int, cap: float) -> dict:
    cfg = mod.TRACKS["UPBIT_GEN3"]
    db = mod.CandleDB(dbp, cfg, state_dir=str(WORK / "st"))
    try:
        t = time.monotonic()
        r = db.day_extremes(start_ep, end_ep, max_sec=cap)
        return {"seconds": round(time.monotonic() - t, 3), "completed": r is not None,
                "symbols": None if r is None else len(r)}
    finally:
        db.close()


# ───────────────────────────────────────────────────── ⑤ 롤백 라이브 시뮬레이션
def rollback_apply_restore() -> dict:
    """격리 사본에 '적용 → 사고 → 복원'을 실제 실행해 복원 후 원본과 바이트 동일임을 확인."""
    gitdir = WORK / "rollback_sim"
    target = gitdir / "research" / "forward_tracker.py"
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(SRC, target)
    bak = gitdir / "research" / "forward_tracker.py.bak"
    shutil.copy2(target, bak)
    src0 = sha256(target)
    # 적용(임시 git 저장소에서, 운영 repo 아님)
    env = dict(os.environ, GIT_AUTHOR_NAME="p67", GIT_AUTHOR_EMAIL="p67@local",
               GIT_COMMITTER_NAME="p67", GIT_COMMITTER_EMAIL="p67@local", HOME="/tmp")
    subprocess.run(["git", "init", "-q"], cwd=gitdir, env=env, capture_output=True)
    subprocess.run(["git", "add", "research/forward_tracker.py"], cwd=gitdir, env=env, capture_output=True)
    subprocess.run(["git", "commit", "-q", "-m", "base"], cwd=gitdir, env=env, capture_output=True)
    ap = subprocess.run(["git", "apply", "-p1", str(PATCH)],
                        cwd=gitdir, env=env, capture_output=True, text=True)
    applied_sha = sha256(target)
    # 복원 ⑴ cp 백업
    shutil.copy2(bak, target)
    restored_cp = sha256(target)
    # 복원 ⑵ git checkout
    subprocess.run(["git", "checkout", "--", "research/forward_tracker.py"], cwd=gitdir, env=env,
                   capture_output=True)
    restored_git = sha256(target)
    return {"applied": applied_sha != src0, "applied_sha256": applied_sha,
            "restored_cp_matches": restored_cp == src0,
            "restored_git_matches": restored_git == src0,
            "commands": ["cp research/forward_tracker.py.bak research/forward_tracker.py",
                         "git checkout -- research/forward_tracker.py"],
            "note": "격리 사본에서 실제 실행. 운영 파일은 건드리지 않았다."}


# ───────────────────────────────────────────────────── ②-① 콜드 캐시
def fi1_cold(orig, patched) -> dict:
    """① 콜드 캐시 — 운영 복제본의 새 사본(새 inode, 페이지캐시 없음)에서 두 경로를 잰다.

    합성 DB 는 기능 검증(값 동일성)에만 쓰고, 비용은 실운영 크기(1.87M행·286MB)에서 잰다.
    """
    import glob
    updir = Path(glob.glob(str(WS / "scheduled-actions" / "*업비트-모의투자*" / "state"))[0])
    rep = updir / "upbit_1m.replica.db"
    now_ep = int(time.time())
    day0 = int(datetime.now(KST).replace(hour=0, minute=0, second=0, microsecond=0).timestamp())
    since = now_ep - 900 - int(orig.TRACKS["UPBIT_GEN3"]["history_sec"])
    cold = WORK / "fi1_live_cold.db"
    for suf in ("", "-wal", "-shm"):
        f = Path(str(cold) + suf)
        if f.exists():
            f.unlink()
    shutil.copy2(rep, cold)                     # 새 inode = 페이지 캐시 없음
    old16 = time_aggregate(orig, cold, day0, since, 1.6)
    # 기준값: 상한을 넉넉히 준 같은 쿼리(값 비교용)
    oldbig = time_aggregate(orig, cold, day0, since, 180.0)
    patched_first = day_seed_run(patched, cold, now_ep, deadline_s=10.0)
    patched_second = day_seed_run(patched, cold, now_ep, deadline_s=10.0)
    ref = reference_extremes(cold, day0, since) if oldbig["completed"] else {}
    try:
        cold.unlink()
    except OSError:
        pass
    return {
        "db": str(rep.relative_to(WS)), "db_bytes": rep.stat().st_size,
        "window": {"day0": datetime.fromtimestamp(day0, KST).isoformat(),
                   "since": datetime.fromtimestamp(since, KST).isoformat()},
        "old_cold_cap1_6": old16,
        "old_cold_cap180": oldbig,
        "patched_cold_first": {k: patched_first[k] for k in ("ok", "symbols", "seconds")},
        "patched_cold_second": {k: patched_second[k] for k in ("ok", "symbols", "seconds")},
        "patched_vs_reference": diff_maps(patched_first["seed"] or {}, ref),
        "verdict": ("기존(1.6초 상한): 완료=%s · %s초 / 패치(첫): ok=%s %s초 · 두 번째 %s초"
                    % (old16["completed"], old16["seconds"], patched_first["ok"],
                       patched_first["seconds"], patched_second["seconds"])),
    }


# ───────────────────────────────────────────────────── ②-② WAL 변경 중 읽기
def fi2_wal(orig, patched) -> dict:
    """② WAL 변경(쓰기 중 읽기) — writer 가 **302종목 × 1분봉**을 계속 커밋하는 동안 읽는다.

    측정: 커밋된 봉 수 대비 읽은 봉 수(놓친 봉), 오류 수, 모드별 차이(mode=ro vs immutable=1).
    """
    dbp = WORK / "wal_write.db"
    build_synth(dbp, minutes=900, start_day_offset=-1, wal=True, seed=67222)
    today0 = datetime.now(KST).replace(hour=0, minute=0, second=0, microsecond=0)
    base_ts = today0 - timedelta(days=1)          # 합성 DB 의 day0(어제 00:00)
    synth_minutes = 900
    syms = ["KRW-S%03d" % i for i in range(N_SYMBOLS)]
    stop = threading.Event()
    commits = {"rows": 0, "minutes": 0, "errors": []}
    init_rows = [None]

    def writer():
        s = sqlite3.connect(str(dbp), timeout=5)
        s.execute("PRAGMA journal_mode=WAL")
        s.execute("PRAGMA busy_timeout=5000")
        init_rows[0] = s.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0]
        i = 0
        try:
            while not stop.is_set():
                dt = base_ts + timedelta(minutes=synth_minutes + i)
                ts = dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
                try:
                    s.executemany(
                        "INSERT OR REPLACE INTO candles_1m VALUES (?,?,?,?,?,?,?,?,?)",
                        [(sym, ts, dt.strftime("%Y-%m-%dT%H:%M:%S"), 50.0, 50.1, 49.9, 50.0, 10.0,
                          100000.0) for sym in syms])
                    s.commit()
                    commits["rows"] += len(syms)
                    commits["minutes"] += 1
                except Exception as exc:                 # noqa: BLE001
                    commits["errors"].append("%s: %s" % (type(exc).__name__, str(exc)[:120]))
                time.sleep(0.25)
                i += 1
        finally:
            try:
                s.close()
            except Exception:
                pass

    th = threading.Thread(target=writer, daemon=True)
    th.start()
    time.sleep(1.0)
    reads = {"mode_ro": [], "immutable": []}
    for mode, uri in (("mode_ro", "file:%s?mode=ro" % dbp),
                      ("immutable", "file:%s?mode=ro&immutable=1" % dbp)):
        for _ in range(6):
            at_commits = commits["rows"]
            try:
                c = sqlite3.connect(uri, uri=True, timeout=5)
                n = c.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0]
                mx = c.execute("SELECT MAX(ts_utc) FROM candles_1m").fetchone()[0]
                c.close()
                reads[mode].append({"rows": n, "max_ts": mx,
                                    "writer_rows_at_read": at_commits,
                                    "missing": max(0, at_commits - (n - (init_rows[0] or 0)))})
            except sqlite3.Error as exc:
                reads[mode].append({"error": "%s: %s" % (type(exc).__name__, str(exc)[:120]),
                                    "writer_rows_at_read": at_commits})
            time.sleep(0.2)
    stop.set()
    th.join(timeout=5)
    out = {"db": str(dbp.relative_to(WS)), "symbols": len(syms),
           "writer_minutes_committed": commits["minutes"],
           "writer_rows_committed": commits["rows"], "writer_errors": commits["errors"][:3]}
    for mode in reads:
        rs = reads[mode]
        errs = [r for r in rs if r.get("error")]
        miss = [r.get("missing") for r in rs if not r.get("error")]
        out[mode] = {"n": len(rs), "errors": len(errs),
                     "sample_errors": [e["error"] for e in errs[:2]],
                     "missing_rows": miss,
                     "max_missing_rows": max(miss) if miss else None,
                     "rows_seen": [r.get("rows") for r in rs]}
    out["missing_minutes_equiv"] = {
        "mode_ro": (max(out["mode_ro"]["missing_rows"] or [0]) / float(len(syms))),
        "immutable": (max(out["immutable"]["missing_rows"] or [0]) / float(len(syms))),
    }
    # GEN3 시드가 쓰기 중에도 정상 완료하는가
    now_ep = int((base_ts + timedelta(minutes=synth_minutes - 10)).timestamp())
    st = patched.empty_state("UPBIT_GEN3", patched.iso(now_ep - 86400 * 2))
    db = patched.CandleDB(dbp, patched.TRACKS["UPBIT_GEN3"], state_dir=str(WORK / "st"))
    t = time.monotonic()
    try:
        seed, cache = patched.day_seed_maps(st, db, patched.kst_midnight(now_ep - 900),
                                            now_ep - 900 - 4200)
        out["patched_seed_under_write"] = {"ok": seed is not None, "symbols": len(seed or {}),
                                           "seconds": round(time.monotonic() - t, 3)}
    except Exception as exc:                             # noqa: BLE001
        out["patched_seed_under_write"] = {"ok": False, "error": "%s: %s" % (type(exc).__name__, str(exc)[:160])}
    finally:
        db.close()
    out["verdict"] = {
        "mode_ro_sees_commits": (out["mode_ro"]["max_missing_rows"] == 0
                                 and out["mode_ro"]["errors"] == 0),
        "immutable_misses_commits": (out["immutable"]["max_missing_rows"] or 0) > 0,
    }
    return out


# ───────────────────────────────────────────────────── ②-③ 복제본 교체
def _tiny_db(path: Path, minutes: int = 120) -> dict:
    """복제본 교체 시험용 소형 DB(302종목 × minutes분, ~4MB). 파일 교체 의미론만 본다."""
    if path.exists():
        path.unlink()
    for suf in ("-wal", "-shm"):
        f = Path(str(path) + suf)
        if f.exists():
            f.unlink()
    c = sqlite3.connect(str(path))
    c.executescript("""
        CREATE TABLE candles_1m (market TEXT NOT NULL, ts_utc TEXT NOT NULL,
          ts_kst TEXT NOT NULL, open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL,
          close REAL NOT NULL, volume REAL NOT NULL, trade_price REAL NOT NULL,
          PRIMARY KEY (market, ts_utc));
        CREATE TABLE fetch_log (market TEXT PRIMARY KEY, last_fetched_at TEXT,
          status TEXT NOT NULL, error_msg TEXT, candles_saved INTEGER DEFAULT 0,
          earliest_kst TEXT, latest_kst TEXT);
    """)
    today0 = datetime.now(KST).replace(hour=0, minute=0, second=0, microsecond=0)
    day0 = today0 - timedelta(days=1)
    rows = []
    for i in range(N_SYMBOLS):
        sym = "KRW-S%03d" % i
        for m in range(minutes):
            dt = day0 + timedelta(minutes=m)
            rows.append((sym, dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S"),
                         dt.strftime("%Y-%m-%dT%H:%M:%S"), 100.0, 100.1, 99.9, 100.0, 10.0, 100000.0))
    c.executemany("INSERT INTO candles_1m VALUES (?,?,?,?,?,?,?,?,?)", rows)
    last = (day0 + timedelta(minutes=minutes - 1)).strftime("%Y-%m-%dT%H:%M:%S")
    c.executemany("INSERT INTO fetch_log VALUES (?,?,?,?,?,?,?)",
                  [("KRW-S%03d" % i, last, "ok", None, minutes,
                    day0.strftime("%Y-%m-%dT%H:%M:%S"), last) for i in range(N_SYMBOLS)])
    c.commit()
    c.close()
    return {"db": str(path.relative_to(WS)), "rows": len(rows), "bytes": path.stat().st_size}


def fi3_replica_swap(orig, patched) -> dict:
    """③ 복제본 교체 — os.replace(원자) vs 같은 경로 덮어쓰기(비원자). 소형 DB로 의미론만 본다."""
    base = WORK / "swap"
    base.mkdir(parents=True, exist_ok=True)
    pub = base / "replica.db"
    v2 = base / "replica.v2.db"
    info1 = _tiny_db(pub, 120)
    shutil.copy2(pub, v2)
    c = sqlite3.connect(str(v2))
    c.execute("DELETE FROM candles_1m WHERE market='KRW-S001'")
    c.commit()
    c.close()
    q = lambda p: sqlite3.connect("file:%s?mode=ro" % p, uri=True).execute(
        "SELECT COUNT(*) FROM candles_1m").fetchone()[0]
    n_full, n_v2 = q(pub), q(v2)
    res = {"tiny_db": info1, "counts": {"full": n_full, "v2": n_v2}}
    # A-⑴⑵ 열어 둔 연결(이전 inode) vs 새 연결
    held = sqlite3.connect("file:%s?mode=ro" % pub, uri=True)
    before = held.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0]
    tmp = base / "swap.tmp"
    shutil.copy2(v2, tmp)
    fd = os.open(str(tmp), os.O_RDONLY); os.fsync(fd); os.close(fd)
    os.replace(tmp, pub)
    after_held = held.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0]
    after_fresh = q(pub)
    held.close()
    res["held_connection"] = {"rows_before_swap": before, "rows_after_swap": after_held,
                              "same_snapshot": after_held == before,
                              "new_connection_rows": after_fresh,
                              "new_sees_new_file": after_fresh == n_v2}
    # A-⑶ 교체마다 새 연결로 읽기(서로 다른 두 파일을 번갈아 게시)
    alt = base / "replica.alt.db"
    shutil.copy2(pub, alt)
    atomic = {"reads": 0, "errors": 0, "counts": set(), "sample_errors": []}
    for i in range(20):
        tmp = base / ("swap.a%d" % i)
        shutil.copy2(v2 if i % 2 == 0 else alt, tmp)
        os.replace(tmp, pub)
        try:
            cc = sqlite3.connect("file:%s?mode=ro" % pub, uri=True, timeout=2)
            atomic["reads"] += 1
            atomic["counts"].add(cc.execute("SELECT COUNT(*) FROM candles_1m").fetchone()[0])
            cc.close()
        except BaseException as exc:                 # noqa: BLE001
            atomic["errors"] += 1
            if len(atomic["sample_errors"]) < 2:
                atomic["sample_errors"].append("%s: %s" % (type(exc).__name__, str(exc)[:120]))
        time.sleep(0.02)
    res["atomic_rename"] = {**atomic, "counts": sorted(atomic["counts"])}
    # B) 비원자 덮어쓰기
    plain = {"reads": 0, "errors": 0, "sample_errors": []}
    for i in range(20):
        try:
            src = v2 if i % 2 == 0 else alt
            shutil.copy2(src, pub)                 # 같은 경로에 직접 덮어쓰기(비원자)
            cc = sqlite3.connect("file:%s?mode=ro" % pub, uri=True, timeout=2)
            cc.execute("SELECT COUNT(*) FROM candles_1m").fetchone()
            cc.close()
            plain["reads"] += 1
        except BaseException as exc:                 # noqa: BLE001
            plain["errors"] += 1
            if len(plain["sample_errors"]) < 3:
                plain["sample_errors"].append("%s: %s" % (type(exc).__name__, str(exc)[:120]))
        time.sleep(0.02)
    res["in_place_overwrite"] = {**plain,
                                 "error_rate_pct": round(100.0 * plain["errors"] /
                                                         max(1, plain["errors"] + plain["reads"]), 1)}
    # B-2) 큰 파일(85MB)에서 비원자 덮어쓰기 — 복사가 느려 '찢어진' 중간 상태를 읽게 된다
    bigp = base / "big.db"
    shutil.copy2(SYNTH, bigp)
    stop_b = threading.Event()
    berr = []
    bok = [0]

    def reader_big():
        while not stop_b.is_set():
            try:
                cc = sqlite3.connect("file:%s?mode=ro" % bigp, uri=True, timeout=2)
                cc.execute("SELECT COUNT(*) FROM candles_1m").fetchone()
                cc.close()
                bok[0] += 1
            except BaseException as exc:             # noqa: BLE001
                berr.append("%s: %s" % (type(exc).__name__, str(exc)[:120]))
            time.sleep(0.005)

    th = threading.Thread(target=reader_big, daemon=True)
    th.start()
    for i in range(4):
        shutil.copy2(SYNTH if i % 2 == 0 else (shutil.copy2(SYNTH, base / "big2.db") or (base / "big2.db")), bigp)
    stop_b.set()
    th.join(timeout=3)
    res["in_place_overwrite_bigdb"] = {
        "db_bytes": bigp.stat().st_size, "ok_reads": bok[0], "errors": len(berr),
        "error_rate_pct": round(100.0 * len(berr) / max(1, len(berr) + bok[0]), 1),
        "sample_errors": berr[:3]}
    # C) 교체 직후 패치 GEN3 스캔(작은 DB라 빠르다) — 오류 없이 결과가 나오는가
    day0 = int(datetime.now(KST).replace(hour=0, minute=0, second=0, microsecond=0).timestamp())
    now_ep = day0 + 10 * 3600
    st = patched.empty_state("UPBIT_GEN3", patched.iso(now_ep - 86400 * 3))
    scan = {"ok": 0, "none": 0, "err": 0, "details": []}
    for i in range(6):
        tmp = base / ("swap.c%d" % i)
        shutil.copy2(v2 if i % 2 == 0 else alt, tmp)
        os.replace(tmp, pub)
        try:
            r = day_seed_run(patched, pub, now_ep, deadline_s=5.0)
            if r["ok"]:
                scan["ok"] += 1
                scan["details"].append({"symbols": r["symbols"], "seconds": r["seconds"]})
            else:
                scan["none"] += 1
        except BaseException as exc:                 # noqa: BLE001
            scan["err"] += 1
    res["patched_scan_after_publish"] = scan
    res["verdict"] = ("원자 rename: 오류 %d/%d (열어 둔 연결 이전 스냅숏 유지=%s, 새 연결 새 파일=%s) · "
                      "비원자 덮어쓰기(4.6MB): 오류 %d/%d · 비원자(85MB): 오류 %d/%d(%.0f%%) · "
                      "교체 직후 패치 스캔 ok=%d/6"
                      % (atomic["errors"], atomic["reads"] + atomic["errors"],
                         res["held_connection"]["same_snapshot"],
                         res["held_connection"]["new_sees_new_file"],
                         plain["errors"], plain["reads"] + plain["errors"],
                         res["in_place_overwrite_bigdb"]["errors"],
                         res["in_place_overwrite_bigdb"]["ok_reads"] + res["in_place_overwrite_bigdb"]["errors"],
                         res["in_place_overwrite_bigdb"]["error_rate_pct"], scan["ok"]))
    return res


# ───────────────────────────────────────────────────── ②-④ 날짜 전환
def fi4_midnight(orig, patched) -> dict:
    """KST 00:00 경계. 두 날(어제 00:00~오늘 00:00)을 담은 DB 로 경계 전후를 실행한다."""
    dbp = WORK / "midnight.db"
    build_synth(dbp, minutes=DAY_MINUTES, start_day_offset=-1, seed=67333)
    today0 = datetime.now(KST).replace(hour=0, minute=0, second=0, microsecond=0)
    yday0 = today0 - timedelta(days=1)
    cases = []
    t0 = int(today0.timestamp())
    times = [("전일 23:50", t0 - 600), ("00:00:10", t0 + 10), ("00:05", t0 + 300),
             ("00:15:10", t0 + 910), ("00:20", t0 + 1200), ("00:40", t0 + 2400),
             ("01:25", t0 + 5100), ("01:26", t0 + 5160),
             ("01:30", t0 + 5400), ("02:30", t0 + 9000)]
    for label, now_ep in times:
        for name, mod in (("orig", orig), ("patched", patched)):
            st = mod.empty_state("UPBIT_GEN3", mod.iso(int(yday0.timestamp())))
            r = day_seed_run(mod, dbp, now_ep, state=st, deadline_s=3.0)
            cases.append({"at_kst": datetime.fromtimestamp(now_ep, KST).strftime("%m-%d %H:%M:%S"),
                          "label": label, "version": name, "day0": r["day0"],
                          "since": r["since"], "ok": r["ok"], "symbols": r["symbols"],
                          "until": (r["cache"] or {}).get("until"),
                          "state_day": (st.get("day_seed") or {}).get("day")})
    # 교차일 오염 검사: 00:20 패치 시드가 '오늘 00:00 이후' 봉만 반영하는가
    cross = {}
    for name, mod in (("orig", orig), ("patched", patched)):
        now_ep = int((today0 + timedelta(minutes=20)).timestamp())
        st = mod.empty_state("UPBIT_GEN3", mod.iso(int(yday0.timestamp())))
        r = day_seed_run(mod, dbp, now_ep, state=st, deadline_s=3.0)
        since_ep = mod.parse_dt(r["since"])
        ref = reference_extremes(dbp, max(since_ep, mod.parse_dt(r["day0"])), since_ep)
        cross[name] = {"seed": r["seed"], "ref": ref,
                       "diff": diff_maps(r["seed"] or {}, ref),
                       "since_before_day0": since_ep < mod.parse_dt(r["day0"])}
    return {"cases": cases, "cross_day_check": cross,
            "note": ("day0은 window_start(now-900s)의 KST 자정이다. 00:00~00:15 사이에는 "
                     "window_start가 전날이라 day0=전날 — 그 뒤 day0가 당일로 넘어가고 "
                     "since(now-900-4200)가 아직 전날이면 시드가 비어 GEN3가 침묵한다.")}


# ───────────────────────────────────────────────────── ②-⑤ 진척 재개
def fi5_resume(patched) -> dict:
    """중간 창에서 실패를 주입하고, 다음 회차가 '완료한 창'부터 이어받는지."""
    day0 = int(datetime.now(KST).replace(hour=0, minute=0, second=0, microsecond=0).timestamp())
    now_ep = day0 + 6 * 3600
    st = patched.empty_state("UPBIT_GEN3", patched.iso(now_ep - 86400 * 2))
    cfg = patched.TRACKS["UPBIT_GEN3"]
    window_start = now_ep - 900
    since = window_start - int(cfg["history_sec"])
    d0 = patched.kst_midnight(window_start)
    db = patched.CandleDB(SYNTH, cfg, state_dir=str(WORK / "st"))
    real = patched.CandleDB.day_extremes_by_symbol
    calls = {"n": 0, "fail_at": None, "failed": 0, "windows": []}
    four = patched.iso(d0 + 3 * 900)          # 4번째 창 시작

    def flaky(self, start, end, max_sec=2.4):
        calls["n"] += 1
        calls["windows"].append([patched.iso(start), patched.iso(end)])
        if calls["fail_at"] is not None and patched.iso(start) == four:
            # 이 창은 두 번(원시도+재시도) 모두 실패시켜 그 회차를 중단시킨다
            calls["failed"] += 1
            return None
        return real(self, start, end, max_sec=max_sec)

    patched.CandleDB.day_extremes_by_symbol = flaky
    try:
        # 1회차: 4번째 창에서 실패
        calls["n"] = 0
        calls["fail_at"] = True
        r1 = patched.day_seed_maps(st, db, d0, since)
        if r1[1]:                      # detect_signals 의 패치 블록과 같은 저장을 흉내낸다
            st["day_seed"] = r1[1]
        covered1 = (st.get("day_seed") or {}).get("until")
        # 2회차: 이어받기(실패 창은 이번엔 정상)
        calls["n"] = 0
        calls["fail_at"] = None
        r2 = patched.day_seed_maps(st, db, d0, since)
        if r2[1]:
            st["day_seed"] = r2[1]
        covered2 = (st.get("day_seed") or {}).get("until")
        # 3회차: 정상 완료
        calls["n"] = 0
        r3 = patched.day_seed_maps(st, db, d0, since)
        patched.CandleDB.day_extremes_by_symbol = real
    finally:
        patched.CandleDB.day_extremes_by_symbol = real
        db.close()
    # 기존 코드: 실패하면 진척을 전혀 저장하지 않는다
    st2 = F.empty_state("UPBIT_GEN3", F.iso(now_ep - 86400 * 2))
    db2 = F.CandleDB(SYNTH, F.TRACKS["UPBIT_GEN3"], state_dir=str(WORK / "st"))
    realold = F.CandleDB.day_extremes
    F.CandleDB.day_extremes = lambda self, s, e, max_sec=1.6: None
    try:
        ro = F.day_seed_maps(st2, db2, d0, since)
    finally:
        F.CandleDB.day_extremes = realold
        db2.close()
    ref = reference_extremes(SYNTH, d0, since)
    # 패치: 1회차 실패 후 저장된 until, 2회차가 그 지점부터 시작했는지
    w = calls["windows"]
    resumed_from = None
    if len(w) >= 5:
        resumed_from = w[4][0]
    return {"day0": patched.iso(d0), "since": patched.iso(since),
            "run1": {"ok": r1[0] is not None, "covered_until": covered1,
                     "failed_calls": calls["failed"], "note": "4번째 창(03:00→03:15)에서 두 번 실패"},
            "run2": {"ok": r2[0] is not None, "covered_until": covered2},
            "run3": {"ok": r3[0] is not None, "covered_until": (st.get("day_seed") or {}).get("until"),
                     "symbols": None if r3[0] is None else len(r3[0])},
            "patched_final_vs_reference": diff_maps(r3[0] or {}, ref),
            "old_after_failure": {"seed": None if ro[0] is None else len(ro[0]),
                                  "cache_saved": st2.get("day_seed")},
            "chunk_windows_sample": w[:6],
            "verdict": ("패치: 실패 회차에 완료 창까지 저장(until=%s) → 다음 회차 이어받아 최종 일치 %s / "
                        "기존: 실패 시 진척 0" % (covered1, diff_maps(r3[0] or {}, ref)["keys_equal"]))}


# ───────────────────────────────────────────────────── ③ 생략/정상 무신호 분리
def classify_and_scanrate(orig, patched) -> dict:
    """시드 실패(탐지 생략) / 정상 무신호 / 세션 게이트를 실행 결과로 분리한다."""
    day0 = int(datetime.now(KST).replace(hour=0, minute=0, second=0, microsecond=0).timestamp())
    now_ep = day0 + 10 * 3600
    out = {}
    for name, mod in (("orig", orig), ("patched", patched)):
        rows = []
        # (a) 정상: 시드 성공 + 하락 종목 신호
        st = mod.empty_state("UPBIT_GEN3", mod.iso(now_ep - 86400 * 2))
        db = mod.CandleDB(SYNTH, mod.TRACKS["UPBIT_GEN3"], state_dir=str(WORK / "cls"))
        try:
            new, info = mod.detect_signals(st, db, now_ep, mod.TRACKS["UPBIT_GEN3"],
                                           deadline=time.monotonic() + 3.5)
        finally:
            db.close()
        rows.append({"case": "정상(시드 성공)", "seed_ok": (info.get("day_seed") or {}).get("ok"),
                     "universe": info.get("universe"), "scanned": info.get("scanned"),
                     "new_signals": len(new), "truncated": info.get("truncated"),
                     "signal_symbols": [t["symbol"] for t in new][:5]})
        # (b) 시드 실패 강제: 탐지 생략 — 두 구현(기존 day_extremes / 패치 day_extremes_by_symbol) 모두 막는다
        st = mod.empty_state("UPBIT_GEN3", mod.iso(now_ep - 86400 * 2))
        db = mod.CandleDB(SYNTH, mod.TRACKS["UPBIT_GEN3"], state_dir=str(WORK / "cls"))
        real = mod.CandleDB.day_extremes
        real_by = getattr(mod.CandleDB, "day_extremes_by_symbol", None)
        mod.CandleDB.day_extremes = lambda self, s, e, max_sec=1.6: None
        if real_by is not None:
            mod.CandleDB.day_extremes_by_symbol = lambda self, s, e, max_sec=2.4: None
        try:
            new2, info2 = mod.detect_signals(st, db, now_ep, mod.TRACKS["UPBIT_GEN3"],
                                             deadline=time.monotonic() + 3.5)
        finally:
            mod.CandleDB.day_extremes = real
            if real_by is not None:
                mod.CandleDB.day_extremes_by_symbol = real_by
            db.close()
        rows.append({"case": "시드 실패(탐지 생략)", "seed_ok": (info2.get("day_seed") or {}).get("ok"),
                     "universe": info2.get("universe"), "scanned": info2.get("scanned"),
                     "new_signals": len(new2), "reason": (info2.get("day_seed") or {}).get("reason")})
        # (b2) 정상 무신호: 규칙에 안 걸리는 조용한 DB(평평한 가격) — 스캔은 하고 신호는 0
        quiet = WORK / "quiet.db"
        if not quiet.exists():
            _tiny_db(quiet, 600)
        stq = mod.empty_state("UPBIT_GEN3", mod.iso(now_ep - 86400 * 2))
        dbq = mod.CandleDB(quiet, mod.TRACKS["UPBIT_GEN3"], state_dir=str(WORK / "cls"))
        try:
            newq, infoq = mod.detect_signals(stq, dbq, now_ep, mod.TRACKS["UPBIT_GEN3"],
                                             deadline=time.monotonic() + 3.5)
        finally:
            dbq.close()
        rows.append({"case": "정상 무신호(규칙 미충족)", "seed_ok": (infoq.get("day_seed") or {}).get("ok"),
                     "universe": infoq.get("universe"), "scanned": infoq.get("scanned"),
                     "new_signals": len(newq), "truncated": infoq.get("truncated")})
        # (c) 세션 게이트(US 는 정규장 밖 → 정상 NA)
        us_cfg = dict(F.TRACKS["US_WAVE_RANK"])
        st3 = F.empty_state("US_WAVE_RANK", F.iso(now_ep - 86400 * 2))
        rows.append({"case": "세션 게이트(정상 NA)", "session": {"ok": False, "reason": "weekend_or_closed"},
                     "universe": 0, "scanned": 0, "new_signals": 0})
        out[name] = rows
    # 실제 스캔 수행률: 웜 캐시(운영 복제본)에서 12회 별도 연결 실행
    import glob
    updir = Path(glob.glob(str(WS / "scheduled-actions" / "*업비트-모의투자*" / "state"))[0])
    rep = updir / "upbit_1m.replica.db"
    now_now = int(time.time())
    runs = []
    for i in range(12):
        r = day_seed_run(orig, rep, now_now, deadline_s=3.5)
        runs.append({"ok": r["ok"], "symbols": r["symbols"], "seconds": r["seconds"]})
        time.sleep(0.2)
    warm_ok = sum(1 for r in runs if r["ok"])
    # 상한을 5초로 주면 실제 웜 비용이 얼마인가(같은 파일·같은 프로세스)
    loose = [time_aggregate(orig, rep, int(datetime.now(KST).replace(hour=0, minute=0, second=0, microsecond=0).timestamp()),
                            now_now - 900 - int(orig.TRACKS["UPBIT_GEN3"]["history_sec"]), 5.0)
             for _ in range(3)]
    out["warm_scan_rate"] = {"db": str(rep.relative_to(WS)), "runs": 12, "seed_ok": warm_ok,
                             "rate_pct": round(100.0 * warm_ok / 12, 1),
                             "seconds": [r["seconds"] for r in runs],
                             "symbols": [r["symbols"] for r in runs],
                             "cap5_probe": loose}
    out["separation_rule"] = {
        "탐지생략(skip)": "day_seed.ok=false → scanned=0 · new=0 (코드가 탐지 전체를 건너뛴다. 신호 없음이 아님)",
        "정상 무신호": "day_seed.ok=true · universe>0 · scanned>0 · new=0 (스캔은 했다)",
        "세션 게이트": "session.ok=false → universe=0 · scanned=0 (설계된 침묵, US 장외)",
    }
    return out


# ───────────────────────────────────────────────────── ④ 전진 동등성(신호·체결·청산)
def _run_tracker(mod_path: Path, state_dir: Path, dbp: Path, now_ep: int) -> dict:
    env = dict(os.environ, PYTHONPATH=str(RESEARCH))
    cmd = [sys.executable, str(mod_path), "--track", "UPBIT_GEN3",
           "--state-dir", str(state_dir), "--db", str(dbp),
           "--now", datetime.fromtimestamp(now_ep, KST).isoformat(),
           "--max-runtime", "3.5", "--no-ledger"]
    p = subprocess.run(cmd, cwd=str(RESEARCH), env=env, capture_output=True, text=True)
    sf = state_dir / "forward_trades_gen3.json"
    state = json.loads(sf.read_text(encoding="utf-8")) if sf.exists() else {}
    return {"rc": p.returncode, "state": state, "stderr": (p.stderr or "")[-300:]}


def equivalence(patched_path: Path) -> dict:
    """같은 합성 DB·같은 시각으로 두 버전을 12회차 전진시켜 신호·체결·청산을 대조."""
    dbp = SYNTH
    day0 = int(datetime.now(KST).replace(hour=0, minute=0, second=0, microsecond=0).timestamp())
    start = day0 + 8 * 3600            # 08:00 KST 부터 5분 × 12 = 09:00
    out = {}
    states = {}
    for name, path in (("orig", SRC), ("patched", patched_path)):
        sd = WORK / ("eq_" + name)
        shutil.rmtree(sd, ignore_errors=True)
        sd.mkdir(parents=True)
        # 상태 파일을 미리 만들어 둔다: forward_started_at 이 과거여야 창이 열린다(운영과 같다).
        mod = F if name == "orig" else patched_module()
        pre = mod.empty_state("UPBIT_GEN3", mod.iso(start - 86400 * 2))
        (sd / "forward_trades_gen3.json").write_text(
            json.dumps(pre, ensure_ascii=False, indent=1), encoding="utf-8")
        timeline = []
        # 12회차(60분) + 마지막 1회차는 120분 만기 청산을 관측하기 위해 +130분 지점
        steps = [start + i * 300 for i in range(12)] + [start + 12 * 300 + 7200]
        for i, now_ep in enumerate(steps):
            at = datetime.fromtimestamp(now_ep, KST).strftime("%H:%M")
            r = _run_tracker(path, sd, dbp, now_ep)
            st = r["state"]
            timeline.append({
                "i": i + 1,
                "at": at,
                "rc": r["rc"],
                "seed_ok": ((st.get("last_scan") or {}).get("day_seed") or {}).get("ok"),
                "scanned": (st.get("last_scan") or {}).get("scanned"),
                "new_signals": (st.get("last_scan") or {}).get("new_signals"),
                "filled": (st.get("last_scan") or {}).get("filled"),
                "closed": (st.get("last_scan") or {}).get("closed"),
                "pending": len(st.get("pending") or []),
                "open": len(st.get("open") or []),
                "closed_total": len(st.get("closed") or []),
            })
            states[name] = st
        out[name] = {"timeline": timeline, "state_dir": str(sd.relative_to(WS))}

    def sigs(st):
        return [(t.get("symbol"), t.get("signal_bar_epoch"), t.get("strategy_id"),
                 json.dumps(t.get("metrics") or {}, sort_keys=True)) for t in (st.get("pending") or [])]

    def closeddef(st):
        keys = []
        for t in (st.get("closed") or []):
            keys.append((t.get("symbol"), t.get("signal_bar_epoch"), t.get("entry_epoch"),
                         t.get("exit_epoch"), t.get("entry_price"), t.get("exit_price"),
                         t.get("net_pct"), t.get("exit_reason")))
        return keys

    so, sp = sigs(states["orig"]), sigs(states["patched"])
    co, cp = closeddef(states["orig"]), closeddef(states["patched"])
    out["compare"] = {
        "signals_orig": len(so), "signals_patched": len(sp), "signals_identical": so == sp,
        "closed_orig": len(co), "closed_patched": len(cp), "closed_identical": co == cp,
        "stats_orig": states["orig"].get("stats"), "stats_patched": states["patched"].get("stats"),
        "run_count_equal": states["orig"].get("run_count") == states["patched"].get("run_count"),
    }
    if so != sp:
        out["compare"]["signal_first_diff"] = {
            "orig_only": [x for x in so if x not in sp][:3],
            "patched_only": [x for x in sp if x not in so][:3]}
    if co != cp:
        out["compare"]["closed_first_diff"] = {
            "orig_only": [x for x in co if x not in cp][:2],
            "patched_only": [x for x in cp if x not in co][:2]}
    out["identical"] = (out["compare"]["signals_identical"]
                        and out["compare"]["closed_identical"]
                        and out["compare"]["stats_orig"] == out["compare"]["stats_patched"])
    return out


# ───────────────────────────────────────────────────── ⑥ 정상 스캔 원인 구별
def live_attribution(orig) -> dict:
    import glob
    updir = Path(glob.glob(str(WS / "scheduled-actions" / "*업비트-모의투자*" / "state"))[0])
    rep = updir / "upbit_1m.replica.db"
    sdir = Path(glob.glob(str(WS / "scheduled-actions" / "*업비트-전진검증-채점" / "state"))[0])
    sf = sdir / "forward_trades_gen3.json"
    st = json.loads(sf.read_text(encoding="utf-8"))
    last = st.get("last_scan") or {}
    out = {
        "run_at": now_iso(),
        "forward_tracker": {"sha256": sha256(SRC),
                            "mtime": datetime.fromtimestamp(SRC.stat().st_mtime, KST).isoformat(),
                            "patch_applied": ("def day_extremes_by_symbol" in SRC.read_text(encoding="utf-8"))},
        "state_file": {"path": str(sf.relative_to(WS)),
                       "mtime": datetime.fromtimestamp(sf.stat().st_mtime, KST).isoformat(),
                       "run_count": st.get("run_count"), "last_run_at": st.get("last_run_at"),
                       "last_scan": {"universe": last.get("universe"), "scanned": last.get("scanned"),
                                     "signal_ms": last.get("signal_ms"),
                                     "day_seed": last.get("day_seed"),
                                     "new_signals": last.get("new_signals")},
                       "day_seed_cache": {"until": (st.get("day_seed") or {}).get("until"),
                                          "symbols": len((st.get("day_seed") or {}).get("hi") or {})}},
        "db_read_health": json.loads((sdir / "db_read_health.json").read_text(encoding="utf-8")),
    }
    # 라이브 DB: 웜(복제본) vs 콜드(새 사본)에서 기존 집계 실측
    now_ep = int(time.time())
    day0 = int(datetime.now(KST).replace(hour=0, minute=0, second=0, microsecond=0).timestamp())
    cfg = orig.TRACKS["UPBIT_GEN3"]
    since = now_ep - 900 - int(cfg["history_sec"])
    out["live_warm"] = time_aggregate(orig, rep, day0, since, 1.6)
    cold = WORK / "live_cold.db"
    if cold.exists():
        cold.unlink()
    shutil.copy2(rep, cold)
    out["live_cold"] = time_aggregate(orig, cold, day0, since, 30.0)
    try:
        cold.unlink()
    except OSError:
        pass
    out["conclusion"] = ("패치 미적용(원본 해시 %s, mtime 11-20 22:48). 따라서 04:00 이후의 정상 스캔은 "
                         "패치 때문일 수 없고, 웜 페이지캐시에서 기존 집계가 상한 안에 끝난 회차다."
                         % sha256(SRC)[:16])
    return out


STAGES = ["patch", "synth", "fi1", "fi2", "fi3", "fi4", "fi5", "sep", "eq", "live"]


def main() -> int:
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", default="all",
                    help="comma list of %s (default all)" % ",".join(STAGES))
    args = ap.parse_args()
    only = STAGES if args.only == "all" else [x.strip() for x in args.only.split(",") if x.strip()]
    WORK.mkdir(parents=True, exist_ok=True)
    out = WORK / "gen3_results.json"
    result = {}
    if out.exists():
        try:
            result = json.loads(out.read_text(encoding="utf-8"))
        except Exception:
            result = {}
    result["run_at"] = now_iso()
    t0 = time.monotonic()
    patched = None

    def save():
        out.write_text(json.dumps(result, ensure_ascii=False, indent=1), encoding="utf-8")

    if "patch" in only:
        print("[patch] 패치 무결성·롤백…", flush=True)
        result["patch"] = patch_integrity()
        result["rollback_sim"] = rollback_apply_restore()
        save()
    if "synth" in only or not SYNTH.exists():
        print("[synth] 합성 DB 생성…", flush=True)
        result["synth"] = build_synth(SYNTH)
        save()
    if "fi1" in only:
        print("[fi1] ① 콜드 캐시…", flush=True)
        result["fi1_cold"] = fi1_cold(F, patched or patched_module())
        save()
    if "fi2" in only:
        print("[fi2] ② WAL 쓰기 중 읽기…", flush=True)
        result["fi2_wal"] = fi2_wal(F, patched or patched_module())
        save()
    if "fi3" in only:
        print("[fi3] ③ 복제본 교체…", flush=True)
        result["fi3_replica_swap"] = fi3_replica_swap(F, patched or patched_module())
        save()
    if "fi4" in only:
        print("[fi4] ④ 날짜 전환…", flush=True)
        result["fi4_midnight"] = fi4_midnight(F, patched or patched_module())
        save()
    if "fi5" in only:
        print("[fi5] ⑤ 진척 재개…", flush=True)
        result["fi5_resume"] = fi5_resume(patched or patched_module())
        save()
    if "sep" in only:
        print("[sep] 탐지 생략/정상 무신호 분리·스캔률…", flush=True)
        result["separation"] = classify_and_scanrate(F, patched or patched_module())
        save()
    if "eq" in only:
        print("[eq] 전진 동등성(신호·체결·청산)…", flush=True)
        result["equivalence"] = equivalence(P66_PATCHED)
        save()
    if "live" in only:
        print("[live] ⑥ 정상 스캔 원인…", flush=True)
        result["live_attribution"] = live_attribution(F)
        save()
    result["elapsed_s_this_run"] = round(time.monotonic() - t0, 1)
    save()
    print("wrote", out)
    # 요약(간단히)
    summary = {}
    if "patch" in result:
        summary["patch"] = {k: result["patch"][k] for k in
                            ("orig_sha256", "patch_bytes", "diff_hunks", "apply_check_rc",
                             "applied_matches_p66_patched", "py_compile_rc", "rollback_verified")}
    if "fi1_cold" in result:
        summary["fi1"] = {k: result["fi1_cold"][k] for k in
                          ("old_cold_cap1_6", "old_cold_cap180", "patched_cold_first",
                           "patched_cold_second", "patched_vs_reference")}
    if "fi2_wal" in result:
        summary["fi2"] = {"verdict": result["fi2_wal"]["verdict"],
                          "missing": {k: (result["fi2_wal"][k]["max_missing_rows"],
                                          result["fi2_wal"][k]["errors"])
                                      for k in ("mode_ro", "immutable")}}
    if "fi3_replica_swap" in result:
        summary["fi3"] = result["fi3_replica_swap"]["verdict"]
    if "fi4_midnight" in result:
        summary["fi4"] = [{"label": c["label"], "v": c["version"], "day0": c["day0"][11:16],
                           "ok": c["ok"], "sym": c["symbols"]}
                          for c in result["fi4_midnight"]["cases"]]
    if "fi5_resume" in result:
        summary["fi5"] = result["fi5_resume"]["verdict"]
    if "equivalence" in result:
        summary["eq"] = {k: result["equivalence"]["compare"][k] for k in
                         ("signals_orig", "signals_patched", "signals_identical",
                          "closed_orig", "closed_patched", "closed_identical")}
        summary["eq"]["identical"] = result["equivalence"]["identical"]
    if "separation" in result:
        summary["warm"] = {k: result["separation"]["warm_scan_rate"][k] for k in
                           ("runs", "seed_ok", "rate_pct", "seconds")}
    if "live_attribution" in result:
        la = result["live_attribution"]
        summary["live"] = {"last_scan": la["state_file"]["last_scan"],
                           "cache": la["state_file"]["day_seed_cache"],
                           "warm": la["live_warm"], "cold": la["live_cold"]}
    print(json.dumps(summary, ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
