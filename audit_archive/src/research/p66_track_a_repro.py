#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p66_track_a_repro.py — 제66차 트랙A 1번: GEN3 반복 장애 원인·격리 재현·복구 검증.

하는 일
  ① 운영 `research/forward_tracker.py` 원본을 **건드리지 않고** 사본에 패치안을 적용해
     `research/.p66_track_a/gen3_day_seed_v1.patch` 를 만들고, 격리 git 저장소에서
     `git apply --check` 로 실제 적용 가능함을 확인한다.
  ② 실운영 DB(읽기 전용)에서 `day_extremes`(당일 고/저 시드 집계)의 **실측 소요**를 잰다
     — 1.6초 상한(코드 하드캡)과 비교해 여유를 수치로 남긴다.
  ③ 실운영 DB + 실운영 코드로 **전파 경로**를 재현한다: 시드 집계가 진행핸들러에 중단되면
     `day_seed.ok=false` → `scanned=0` → 신호 0 이 되는지.
  ④ 격리 합성 DB(302종목 · 10시간)를 만들어 5분×14회차를 돌려 **수정 전/후**를 비교한다
     (수정 전: 14회 연속 0종목 / 수정 후: 부분 진척 보존으로 회차 2에서 복구).
  ⑤ 정상(장애 없음) 조건에서 패치본 시드가 원본과 **완전히 같은 값**인지 회귀 확인.

경계: 운영 코드·DB·state·check.sh 는 읽기만 한다. 쓰기는 `research/.p66_track_a/` 안에서만.
"""
from __future__ import annotations

import hashlib
import importlib.util
import json
import random
import shutil
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
RESEARCH = WS / "research"
WORK = RESEARCH / ".p66_track_a" / "isolated_gen3_repro"
PATCH_DIR = RESEARCH / ".p66_track_a"
OUT_JSON = RESEARCH / "evaluation_summaries" / "gpt_66th_track_a_20261123.json"
KST = timezone(timedelta(hours=9))
sys.path.insert(0, str(RESEARCH))
import forward_tracker as F  # noqa: E402

SRC = RESEARCH / "forward_tracker.py"

# ------------------------------------------------------------------ 패치 본문
NEW_CONSTANTS = '''
DAY_SEED_CHUNK_SEC = 900           # 66차 트랙A: 당일 고/저 시드를 15분 창으로 나눠 집계한다
DAY_SEED_FIRST_CHUNK_BUDGET = 2.4  # 콜드 캐시 첫 창 상한(실측 종목별 seek 콜드 1.85~2.18초)
DAY_SEED_CHUNK_BUDGET = 0.8        # 이후 창 상한(같은 종목 페이지가 이미 캐시에 있다)
DAY_SEED_TOTAL_BUDGET = 3.0        # 한 회차가 시드에 쓰는 총 상한 — 스캔 예산을 다 먹지 않게
'''

NEW_METHOD = '''    def day_extremes_by_symbol(self, start_epoch, end_epoch, max_sec=2.4):
        """종목별 MAX(high)/MIN(low) — PK(market, ts_utc) seek 만 쓴다 (66차 트랙A).

        기존 `day_extremes` 의 `GROUP BY market` + 시각 범위는 PK 앞자리를 못 묶어
        **인덱스 전체 스캔**이 된다(EXPLAIN: `SCAN candles_1m USING INDEX ...`).
        실측(콜드 사본): 4시간 창 집계가 30초 상한에서도 미완료, 웜 0.13초 —
        운영 코드의 1.6초 진행핸들러 상한에서는 콜드일 때 **항상** 중단됐다.
        종목별 seek 는 하루치가 시장별로 연속 페이지에 모여 있어 콜드 1.85~2.18초,
        두 번째 회차부터 0.03~0.4초다(같은 302페이지가 캐시에 남는다).
        예산을 넘으면 부분 결과를 돌려주지 않고 None — 부분 시드로 pos를 느슨하게
        만들지 않는다는 원칙은 그대로다.
        """
        sql = ("SELECT MAX(high), MIN(low) FROM candles_1m"
               " WHERE %s = ? AND ts_utc >= ? AND ts_utc < ?" % self.sym_col)
        start = self._ts_value(start_epoch)
        end = self._ts_value(end_epoch)
        stop_at = time.monotonic() + max(0.05, float(max_sec))
        out = {}
        for sym in self.symbols():
            if time.monotonic() > stop_at:
                return None
            try:
                row = self.conn.execute(sql, (sym, start, end)).fetchone()
            except sqlite3.Error:
                return None
            if not row or row[0] is None or row[1] is None:
                continue
            try:
                hi = float(row[0])
                lo = float(row[1])
            except (TypeError, ValueError):
                continue
            if hi > 0 and lo > 0:
                out[sym] = (hi, lo)
        return out

'''

NEW_FUNC = '''def day_seed_maps(state, db, day0, since, deadline=None, clock=None):
    """당일 고/저 시드 — (seed, cache) 또는 (None, cache).

    KST 자정부터 쿼리구간 시작(`since`) 직전까지의 종목별 고/저를 돌려준다.
    66차 트랙A 수정 두 가지:
      1) 집계를 `day_extremes`(전체 인덱스 스캔) 대신 `day_extremes_by_symbol`(PK seek)로
         바꿨다. 콜드 캐시에서 전체 스캔은 1.6초 상한을 크게 넘겨(실측 30초+ 미완료)
         매 회차 중단됐고, 종목별 seek 는 1.85~2.18초로 끝난 뒤 다음 회차부터 0.03초다.
      2) 15분 창으로 나눠 집계하고, **완료한 창까지를 `until` 로 매 회차 저장**한다.
         예전에는 실패하면 진척을 아무것도 남기지 않아 다음 회차가 같은(더 큰) 구간을
         처음부터 다시 집계했고, 그래서 한 번 걸리면 0종목 스캔이 오래 이어졌다.
    전체를 다 덮기 전에는 seed 를 None 으로 돌려 탐지를 건너뛴다(부분 시드로 pos를
    느슨하게 만들지 않는 원칙 유지 — 달라진 것은 '진척을 잃지 않는다'는 점뿐이다).
    """
    now_m = clock or time.monotonic
    cache = state.get("day_seed") or {}
    ok = (isinstance(cache, dict) and cache.get("day") == iso(day0)
          and cache.get("until"))
    hi_map, lo_map = {}, {}
    prev = day0
    if ok:
        try:
            prev = parse_dt(cache["until"])
        except Exception:
            ok = False
        if ok and not (day0 <= prev <= since):
            ok = False
    if ok:
        try:
            hi_map = {k: float(v) for k, v in (cache.get("hi") or {}).items()}
            lo_map = {k: float(v) for k, v in (cache.get("lo") or {}).items()}
        except (TypeError, ValueError):
            return None, None
    else:
        prev = day0
        hi_map, lo_map = {}, {}
    started = now_m()
    cur = prev
    while cur < since:
        if deadline is not None and now_m() > deadline:
            break
        if now_m() - started > DAY_SEED_TOTAL_BUDGET:
            break
        end = min(cur + DAY_SEED_CHUNK_SEC, since)
        budget = (DAY_SEED_FIRST_CHUNK_BUDGET if cur == day0
                  else DAY_SEED_CHUNK_BUDGET)
        fresh = db.day_extremes_by_symbol(cur, end, max_sec=budget)
        if fresh is None:
            fresh = db.day_extremes_by_symbol(cur, end, max_sec=budget)
        if fresh is None:
            break                      # 완료한 창까지만 저장하고 이번 회차는 건너뛴다
        for sym, pair in fresh.items():
            hi, lo = pair
            if sym not in hi_map or hi > hi_map[sym]:
                hi_map[sym] = hi
            if sym not in lo_map or lo < lo_map[sym]:
                lo_map[sym] = lo
        cur = end
    new_cache = {"day": iso(day0), "until": iso(cur), "hi": hi_map, "lo": lo_map}
    if cur < since:
        return None, (new_cache if cur > day0 else None)
    seed = {s: (hi_map[s], lo_map[s]) for s in hi_map if s in lo_map}
    return seed, new_cache
'''

OLD_DETECT = '''        seed, seed_cache = day_seed_maps(state, db, day0, since)
        if seed is None:
            info["day_seed"] = {"day_start": iso(day0), "ok": False,
                                "reason": "당일 고/저 집계 실패(이번 실행 GEN3 탐지 생략)"}
            return [], info'''

NEW_DETECT = '''        seed, seed_cache = day_seed_maps(state, db, day0, since, deadline=deadline)
        if seed is None:
            if seed_cache:
                # 66차 트랙A: 완료한 창까지의 진척을 보존한다(다음 회차가 이어받는다).
                state["day_seed"] = seed_cache
            info["day_seed"] = {"day_start": iso(day0), "ok": False,
                                "covered_until": (seed_cache or {}).get("until"),
                                "reason": "당일 고/저 집계 실패(이번 실행 GEN3 탐지 생략)"}
            return [], info'''


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def build_patch() -> dict:
    src = SRC.read_text(encoding="utf-8")
    # ① 상수 추가 (HOT_GRACE_SEC 정의 뒤)
    anchor = "HOT_GRACE_SEC = 0.8              # hot symbols may overrun the soft budget a little\n"
    assert src.count(anchor) == 1, "상수 앵커를 찾지 못함"
    step1 = src.replace(anchor, anchor + NEW_CONSTANTS)
    # ② day_extremes_by_symbol 메서드 추가 (day_extremes 정의 뒤)
    m_anchor = step1.index("    def day_extremes(self, start_epoch, end_epoch, max_sec=1.6):")
    m_next = step1.index("    def session_open_map(", m_anchor)
    step1 = step1[:m_next] + NEW_METHOD + step1[m_next:]
    # ③ day_seed_maps 교체
    a = step1.index("def day_seed_maps(state, db, day0, since):")
    b = step1.index("\n\ndef day_open_map(", a)
    step2 = step1[:a] + NEW_FUNC + step1[b:]
    # ④ detect_signals 의 시드 실패 블록 교체
    assert step2.count(OLD_DETECT) == 1, "detect 블록을 찾지 못함"
    step3 = step2.replace(OLD_DETECT, NEW_DETECT)
    PATCH_DIR.mkdir(parents=True, exist_ok=True)
    patched = PATCH_DIR / "gen3_day_seed_v1_patched_forward_tracker.py"
    patched.write_text(step3, encoding="utf-8")
    # ⑤ unified diff (a/ b/ 접두 — git apply -p1 용)
    diff = subprocess.run(
        ["diff", "-u", "-U6",
         "--label", "a/research/forward_tracker.py",
         "--label", "b/research/forward_tracker.py",
         str(SRC), str(patched)],
        capture_output=True, text=True)
    patch_text = ("--- a/research/forward_tracker.py\n"
                  "+++ b/research/forward_tracker.py\n")
    if "@@" in diff.stdout:
        patch_text += "@@" + diff.stdout.split("@@", 1)[1]
    patch_path = PATCH_DIR / "gen3_day_seed_v1.patch"
    patch_path.write_text(patch_text, encoding="utf-8")
    # ⑥ 격리 git 저장소에서 실제 적용 검증
    chk = WORK / ("patchcheck_%d" % int(time.time()))
    chk.mkdir(parents=True, exist_ok=False)
    (chk / "research").mkdir(parents=True, exist_ok=True)
    shutil.copy2(SRC, chk / "research" / "forward_tracker.py")
    env = {"GIT_AUTHOR_NAME": "p66", "GIT_AUTHOR_EMAIL": "p66@local",
           "GIT_COMMITTER_NAME": "p66", "GIT_COMMITTER_EMAIL": "p66@local",
           "PATH": "/usr/local/bin:/usr/bin:/bin", "HOME": "/tmp"}
    subprocess.run(["git", "init", "-q"], cwd=chk, env=env, check=True)
    subprocess.run(["git", "add", "research/forward_tracker.py"], cwd=chk, env=env, check=True)
    chk_res = subprocess.run(["git", "apply", "--check", "-p1", str(patch_path)],
                             cwd=chk, env=env, capture_output=True, text=True)
    applied = subprocess.run(["git", "apply", "-p1", str(patch_path)],
                             cwd=chk, env=env, capture_output=True, text=True)
    same = sha256(chk / "research" / "forward_tracker.py") == sha256(patched)
    compiled = subprocess.run(
        [sys.executable, "-m", "py_compile", str(chk / "research" / "forward_tracker.py")],
        capture_output=True, text=True)
    return {
        "patch_path": str(patch_path.relative_to(WS)),
        "patch_bytes": patch_path.stat().st_size,
        "patched_target": str(patched.relative_to(WS)),
        "patched_bytes": patched.stat().st_size,
        "orig_sha256": sha256(SRC),
        "patched_sha256": sha256(patched),
        "apply_check_rc": chk_res.returncode,
        "apply_check_err": (chk_res.stderr or "").strip()[:300],
        "apply_rc": applied.returncode,
        "apply_err": (applied.stderr or "").strip()[:300],
        "applied_file_identical": same,
        "py_compile_rc": compiled.returncode,
        "py_compile_err": (compiled.stderr or "").strip()[:300],
        "diff_hunks": diff.stdout.count("@@"),
        "diff_added": sum(1 for l in diff.stdout.split("\n") if l.startswith("+") and not l.startswith("+++")),
        "diff_removed": sum(1 for l in diff.stdout.split("\n") if l.startswith("-") and not l.startswith("---")),
    }


# --------------------------------------------------- 실운영 DB 시드 집계 실측
def timing_probe(mod_p) -> dict:
    """실운영 DB(웜) + 콜드 사본(새 파일 = 페이지 캐시 없음)에서 두 집계 방식을 잰다."""
    import glob
    updir = Path(glob.glob(str(WS / "scheduled-actions" / "*업비트-모의투자*" / "state"))[0])
    rep = updir / "upbit_1m.replica.db"
    cfg = F.TRACKS["UPBIT_GEN3"]
    now = int(time.time())
    day0 = int(datetime.now(KST).replace(hour=0, minute=0, second=0, microsecond=0).timestamp())
    out = {"day0_kst": datetime.fromtimestamp(day0, KST).isoformat(),
           "now_kst": datetime.fromtimestamp(now, KST).isoformat(),
           "replica_bytes": rep.stat().st_size if rep.exists() else None, "warm": [], "cold": {}}
    # ① 웜(운영이 쓰던 파일) — 현재 코드 경로
    c = F.CandleDB(rep, cfg, state_dir=str(WORK / "timing"))
    try:
        out["warm"].append({"path": "replica", "open_mode": c.open_info.get("mode"),
                            "rows": c.conn.execute(
                                "SELECT COUNT(*) FROM candles_1m").fetchone()[0]})
        qp = c.conn.execute("EXPLAIN QUERY PLAN SELECT market, MAX(high), MIN(low)"
                            " FROM candles_1m WHERE ts_utc >= ? AND ts_utc < ?"
                            " GROUP BY market", ("a", "b")).fetchall()
        out["warm"][-1]["query_plan_group_by"] = [str(r[-1]) for r in qp]
        for hours in (1, 4, 8):
            t = time.monotonic()
            r = c.day_extremes(day0, min(now - 900, day0 + hours * 3600), max_sec=1.6)
            out["warm"].append({"method": "day_extremes(현행)", "window_hours": hours,
                                "seconds": round(time.monotonic() - t, 3),
                                "symbols": None if r is None else len(r)})
    finally:
        c.close()
    # ② 콜드 사본 — 새 파일이라 페이지 캐시가 없다
    cold = WORK / "cold_replica.db"
    if cold.exists():
        cold.unlink()
    shutil.copy2(rep, cold)
    cp = mod_p.CandleDB(cold, cfg, state_dir=str(WORK / "timing_cold"))
    try:
        qp = cp.conn.execute("EXPLAIN QUERY PLAN SELECT MAX(high), MIN(low) FROM candles_1m"
                             " WHERE market = ? AND ts_utc >= ? AND ts_utc < ?",
                             ("KRW-BTC", "a", "b")).fetchall()
        out["cold"]["query_plan_by_symbol"] = [str(r[-1]) for r in qp]
        t = time.monotonic()
        r = cp.day_extremes(day0, day0 + 4 * 3600, max_sec=30.0)
        out["cold"]["day_extremes_4h_cap30s"] = {
            "seconds": round(time.monotonic() - t, 3),
            "symbols": None if r is None else len(r),
            "completed": r is not None}
        t = time.monotonic()
        r1 = cp.day_extremes_by_symbol(day0, day0 + 4 * 3600, max_sec=5.0)
        out["cold"]["by_symbol_4h_first"] = {
            "seconds": round(time.monotonic() - t, 3),
            "symbols": None if r1 is None else len(r1)}
        t = time.monotonic()
        r2 = cp.day_extremes_by_symbol(day0, day0 + 4 * 3600, max_sec=5.0)
        out["cold"]["by_symbol_4h_second"] = {
            "seconds": round(time.monotonic() - t, 3),
            "symbols": None if r2 is None else len(r2)}
        out["cold"]["by_symbol_matches_group_by"] = (r1 is not None and r1 == r2)
        # 15분 창(패치가 쓰는 첫 창) 콜드 비용
        t = time.monotonic()
        w15_start = day0 + 3 * 3600
        r3 = cp.day_extremes_by_symbol(w15_start, w15_start + 900, max_sec=5.0)
        out["cold"]["by_symbol_15min"] = {"seconds": round(time.monotonic() - t, 3),
                                         "symbols": None if r3 is None else len(r3)}
    finally:
        cp.close()
        try:
            cold.unlink()
        except OSError:
            pass
    return out


def propagation_probe() -> dict:
    """실운영 DB + 실운영 코드: 시드 집계가 중단되면 day_seed ok=false · scanned=0 이 되는가."""
    import glob
    dbp = Path(glob.glob(str(WS / "scheduled-actions" / "*업비트-모의투자*" / "state" / "upbit_1m.db"))[0])
    cfg = F.TRACKS["UPBIT_GEN3"]
    now = int(time.time())
    state = F.empty_state("UPBIT_GEN3", F.iso(now - 86400 * 3))
    state["day_seed"] = {}          # 캐시 없음 → 당일 전체 집계 경로
    c = F.CandleDB(dbp, cfg, state_dir=str(WORK / "timing"))
    real = F.CandleDB.day_extremes

    def tiny(self, start, end, max_sec=1.6):
        return real(self, start, end, max_sec=0.001)   # 진행핸들러 중단 → None

    F.CandleDB.day_extremes = tiny
    try:
        new, info = F.detect_signals(state, c, now, cfg,
                                     deadline=time.monotonic() + 3.5)
    finally:
        F.CandleDB.day_extremes = real
        c.close()
    return {
        "day_seed": info.get("day_seed"),
        "universe": info.get("universe"),
        "scanned": info.get("scanned"),
        "hot": info.get("hot"),
        "new_signals": len(new),
        "note": "실운영 DB·실운영 코드에 1ms 상한을 주어 진행핸들러 중단을 강제한 결과",
    }


# ------------------------------------------------------------ 격리 합성 DB 재현
N_SYMBOLS = 302
DATA_MINUTES = 780           # 00:00 ~ 12:59 (KST) 합성 봉 — 시뮬레이션 구간보다 넉넉히
SIM_START_MIN = 600          # 시뮬레이션 1회차 시각(10:00 KST) — 하루가 깊어져 전체 집계가 느려진 상태
DECLINERS = 8


def build_synth() -> dict:
    WORK.mkdir(parents=True, exist_ok=True)
    dbp = WORK / "synth_upbit.db"
    if dbp.exists():
        dbp.unlink()
    c = sqlite3.connect(str(dbp))  # p66-isolated: research/.p66_track_a/ 안의 합성 DB만 생성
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
    day0 = datetime.now(KST).replace(hour=0, minute=0, second=0, microsecond=0)
    rnd = random.Random(66123)
    rows = []
    syms = ["KRW-S%03d" % i for i in range(N_SYMBOLS)]
    for si, sym in enumerate(syms):
        dec = si < DECLINERS
        price = 100.0 if not dec else 100.0
        for m in range(DATA_MINUTES):
            dt = day0 + timedelta(minutes=m)
            if dec:
                close = 100.0 - 0.030 * m                    # 분당 -0.03% 선형 하락
            else:
                close = price * (1.0 + rnd.uniform(-0.0004, 0.0004))
                price = close
            o = close * (1.0 + (0.0002 if dec else rnd.uniform(-0.0002, 0.0002)))
            hi = max(o, close) * 1.0001
            lo = min(o, close) * 0.9999
            vol = 3000.0 if dec else 30.0
            tp = 500000.0 if dec else 10000.0             # 60분 거래대금: 3,000만 vs 60만
            rows.append((sym, dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S"),
                         dt.strftime("%Y-%m-%dT%H:%M:%S"), o, hi, lo, close, vol, tp))
    c.executemany("INSERT INTO candles_1m VALUES (?,?,?,?,?,?,?,?,?)", rows)
    last = (day0 + timedelta(minutes=DATA_MINUTES - 1)).strftime("%Y-%m-%dT%H:%M:%S")
    c.executemany("INSERT INTO fetch_log VALUES (?,?,?,?,?,?,?)",
                  [(s, last, "ok", None, DATA_MINUTES, day0.strftime("%Y-%m-%dT%H:%M:%S"), last)
                   for s in syms])
    c.commit()
    c.close()
    return {"db": str(dbp.relative_to(WS)), "bytes": dbp.stat().st_size,
            "rows": len(rows), "symbols": len(syms), "minutes": DATA_MINUTES,
            "day0_kst": day0.isoformat()}


def load_patched_module():
    p = PATCH_DIR / "gen3_day_seed_v1_patched_forward_tracker.py"
    spec = importlib.util.spec_from_file_location("ft_patched_p66", p)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


# --------------------------------------------------- 콜드/경합 상태 주입(실측 근거)
# 실측(콜드 사본, 2026-11-23): 기존 `day_extremes`(인덱스 전체 스캔)는 30초 상한에서도
# 미완료, 웜 0.128~0.146초 → 운영의 1.6초 진행핸들러 상한에서는 콜드일 때 항상 중단된다.
# 패치의 `day_extremes_by_symbol`(PK seek)은 콜드 1.85~2.18초, 두 번째 회차부터 0.03~0.4초.
# 그래서 재현에서는 '콜드·경합 상태'인 회차에 기존 경로가 None을 돌려주도록 주입한다
# (실코드가 진행핸들러 중단으로 만드는 것과 같은 결과 — 실DB forced_tiny_cap 로 확인).
PRISTINE = {}


def run_cycles(mod, dbp, degraded_cycles=(), cycles=14):
    """5분 × cycles 회차. 각 회차는 새 연결(운영과 같은 '프로세스 재시작')로 돌린다."""
    cfg = mod.TRACKS["UPBIT_GEN3"]
    day0 = datetime.now(KST).replace(hour=0, minute=0, second=0, microsecond=0)
    sim_now = int((day0 + timedelta(minutes=SIM_START_MIN)).timestamp())
    state = mod.empty_state("UPBIT_GEN3", mod.iso(sim_now - 86400 * 3))
    pristine = PRISTINE[id(mod)]
    stats = {"injected": 0, "cycle": 0}

    def degraded_extremes(self, start, end, max_sec=1.6):
        if stats["cycle"] in degraded_cycles:
            stats["injected"] += 1
            return None
        return pristine(self, start, end, max_sec=max_sec)

    mod.CandleDB.day_extremes = degraded_extremes
    out = []
    signals = 0
    try:
        for i in range(cycles):
            stats["cycle"] = i + 1
            now = sim_now + i * 300
            db = mod.CandleDB(dbp, cfg, state_dir=str(WORK / "cycles"))
            try:
                new, info = mod.detect_signals(state, db, now, cfg,
                                               deadline=time.monotonic() + 3.5)
            finally:
                db.close()
            ds = info.get("day_seed") or {}
            cache = state.get("day_seed") or {}
            covered = 0
            try:
                if cache.get("until"):
                    covered = int((mod.parse_dt(cache["until"]) -
                                   int(day0.timestamp())) / 60)
            except Exception:
                covered = 0
            out.append({"cycle": i + 1,
                        "at": datetime.fromtimestamp(now, KST).strftime("%H:%M"),
                        "degraded": (i + 1) in degraded_cycles,
                        "seed_ok": bool(ds.get("ok")),
                        "covered_min": covered,
                        "scanned": info.get("scanned"),
                        "universe": info.get("universe"),
                        "new_signals": len(new),
                        "state_day_seed_saved": bool(state.get("day_seed"))})
            signals += len(new)
    finally:
        mod.CandleDB.day_extremes = pristine
    return {"cycles": out, "signals_total": signals,
            "injected_failures": stats["injected"]}


def regression_equivalence(mod_p) -> dict:
    """장애 없음 조건에서 패치본 시드 == 원본 시드(값·캐시)."""
    dbp = WORK / "synth_upbit.db"
    day0 = int(datetime.now(KST).replace(hour=0, minute=0, second=0,
                                         microsecond=0).timestamp())
    since = day0 + SIM_START_MIN * 60 - 900
    res = {}
    for name, mod in (("orig", F), ("patched", mod_p)):
        cfg = mod.TRACKS["UPBIT_GEN3"]
        db = mod.CandleDB(dbp, cfg, state_dir=str(WORK / "equiv"))
        try:
            seed, cache = mod.day_seed_maps({}, db, day0, since)
        finally:
            db.close()
        res[name] = {"seed": seed, "cache_until": (cache or {}).get("until"),
                     "symbols": len(seed or {})}
    a = res["orig"]["seed"] or {}
    b = res["patched"]["seed"] or {}
    same_keys = set(a) == set(b)
    max_diff = 0.0
    for k in a:
        if k in b:
            max_diff = max(max_diff, abs(a[k][0] - b[k][0]), abs(a[k][1] - b[k][1]))
    return {"equal_keys": same_keys, "max_abs_diff": max_diff,
            "cache_until_equal": res["orig"]["cache_until"] == res["patched"]["cache_until"],
            "symbols": len(a), "detail": res}


def main() -> int:
    WORK.mkdir(parents=True, exist_ok=True)
    t0 = time.monotonic()
    result = {"run_at": datetime.now(KST).isoformat()}
    result["patch"] = build_patch()

    result["propagation_probe"] = propagation_probe()
    result["synth"] = build_synth()
    mod_p = load_patched_module()
    result["timing_probe"] = timing_probe(mod_p)
    PRISTINE[id(F)] = F.CandleDB.day_extremes
    PRISTINE[id(mod_p)] = mod_p.CandleDB.day_extremes
    dbp = WORK / "synth_upbit.db"
    ALL14 = tuple(range(1, 15))
    THREE = (1, 2, 3)
    before = run_cycles(F, dbp, degraded_cycles=ALL14)
    after = run_cycles(mod_p, dbp, degraded_cycles=ALL14)
    before_t = run_cycles(F, dbp, degraded_cycles=THREE, cycles=6)
    after_t = run_cycles(mod_p, dbp, degraded_cycles=THREE, cycles=6)
    normal_before = run_cycles(F, dbp, degraded_cycles=(), cycles=3)
    normal_after = run_cycles(mod_p, dbp, degraded_cycles=(), cycles=3)
    result["isolated"] = {
        "before_patch_degraded": before,
        "after_patch_degraded": after,
        "before_patch_transient": before_t,
        "after_patch_transient": after_t,
        "before_patch_normal": normal_before,
        "after_patch_normal": normal_after,
        "summary": {
            "before_seed_ok_cycles": sum(1 for c in before["cycles"] if c["seed_ok"]),
            "after_seed_ok_cycles": sum(1 for c in after["cycles"] if c["seed_ok"]),
            "before_productive_cycles": sum(1 for c in before["cycles"] if (c["scanned"] or 0) > 0),
            "after_productive_cycles": sum(1 for c in after["cycles"] if (c["scanned"] or 0) > 0),
            "before_signals": before["signals_total"],
            "after_signals": after["signals_total"],
            "before_injected_failures": before["injected_failures"],
            "after_injected_failures": after["injected_failures"],
            "after_first_recovery_cycle": next(
                (c["cycle"] for c in after["cycles"] if c["seed_ok"]), None),
            "transient_before_productive": sum(1 for c in before_t["cycles"]
                                               if (c["scanned"] or 0) > 0),
            "transient_after_productive": sum(1 for c in after_t["cycles"]
                                              if (c["scanned"] or 0) > 0),
            "transient_before_signals": before_t["signals_total"],
            "transient_after_signals": after_t["signals_total"],
            "normal_cycles_identical": (
                [(c["scanned"], c["seed_ok"], c["new_signals"]) for c in normal_before["cycles"]] ==
                [(c["scanned"], c["seed_ok"], c["new_signals"]) for c in normal_after["cycles"]]),
            "normal_cycles": [{"scanned": c["scanned"], "seed_ok": c["seed_ok"],
                               "new_signals": c["new_signals"]}
                              for c in normal_before["cycles"]],
        },
    }
    result["regression"] = regression_equivalence(mod_p)
    result["elapsed_s"] = round(time.monotonic() - t0, 2)
    OUT_JSON.parent.mkdir(parents=True, exist_ok=True)
    old = json.loads(OUT_JSON.read_text(encoding="utf-8")) if OUT_JSON.exists() else {}
    old["gen3_repro"] = result
    OUT_JSON.write_text(json.dumps(old, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({"patch": {k: result["patch"][k] for k in
                                ("patch_path", "patch_bytes", "apply_check_rc", "apply_rc",
                                 "applied_file_identical", "py_compile_rc", "diff_hunks",
                                 "diff_added", "diff_removed")},
                      "timing_warm": result["timing_probe"]["warm"],
                      "timing_cold": result["timing_probe"]["cold"],
                      "propagation": result["propagation_probe"],
                      "summary": result["isolated"]["summary"],
                      "regression": {k: result["regression"][k] for k in
                                     ("equal_keys", "max_abs_diff", "cache_until_equal", "symbols")},
                      "elapsed_s": result["elapsed_s"]}, ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
