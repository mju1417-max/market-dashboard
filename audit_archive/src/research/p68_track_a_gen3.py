#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p68_track_a_gen3.py — 제68차 트랙A P0-2(GEN3 적용 승인 패키지) + P0-3(자정 공백 재검토).

P0-2 : 운영 `forward_tracker.py` 해시 확인 → `gen3_day_seed_v1.patch` 재검증(격리 git)
        → 적용 직전 백업·적용 후 롤백 조건/커맨드 → 승인 후 실전 확인 7지표 체크리스트
        → 현재 라이브 GEN3 상태(day_seed.ok·스캔률·신호) 표본.

P0-3 : A(현행) / B(당일 봉만) / C(전일 마지막 구간 초기화·교차일 60분 기준) /
        D(종목별 데이터 충분성) 를 **미래정보 없이** 비교한다.
        · 생산 스캔과 같은 슬라이스(since = window_start − 85분)를 그대로 만들어 A 를 재현하고,
          `forward_tracker.eval_upbit_gen3`(현행 정의)와 **판정 100% 일치**를 먼저 확인한다.
        · 관측시간 부족이 만드는 통계 왜곡(pos 편향·거래대금 과소)을 정량화한다.
        · 결과 라벨은 신호 이후 봉만 사용한다(entry=다음 봉 시가, exit=+120분 종가, 왕복 0.20%).

경계: 운영 DB 는 mode=ro 읽기만. 쓰기는 `research/.p68_track_a/` 안에서만.
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import shutil
import sqlite3
import statistics
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
RESEARCH = WS / "research"
WORK = RESEARCH / ".p68_track_a"
KST = timezone(timedelta(hours=9))
sys.path.insert(0, str(RESEARCH))

FT_PY = RESEARCH / "forward_tracker.py"
PATCH = RESEARCH / ".p66_track_a" / "gen3_day_seed_v1.patch"
PATCHED = RESEARCH / ".p66_track_a" / "gen3_day_seed_v1_patched_forward_tracker.py"
UP_STATE = next((WS / "scheduled-actions").glob("*업비트-모의투자*")) / "state"
UP_DB = UP_STATE / "upbit_1m.db"
GEN3_STATE = next((WS / "scheduled-actions").glob("*업비트-전진검증*")) / "state" / "forward_trades_gen3.json"
P67_ORIG_SHA = "7644cecb8d42c82c2d95af9e2dd06557cc95b653bad19af15b1dd00666e2b8e7"
P67_PATCHED_SHA = "792c0d3ee07964f7"


def sha256(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def now_iso():
    return datetime.now(KST).isoformat(timespec="seconds")


def ep(s) -> int:
    return int(datetime.strptime(str(s)[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST).timestamp())


def iso(t) -> str:
    return datetime.fromtimestamp(int(t), KST).strftime("%Y-%m-%dT%H:%M:%S")


# ════════════════════════════════════════════════════════════════════ P0-2 승인 패키지
def approval_package() -> dict:
    out = dict(at=now_iso())
    out["forward_tracker"] = dict(path=str(FT_PY.relative_to(WS)), sha256=sha256(FT_PY),
                                  bytes=FT_PY.stat().st_size,
                                  mtime=datetime.fromtimestamp(FT_PY.stat().st_mtime, KST).isoformat(timespec="seconds"),
                                  matches_p67_recorded=(sha256(FT_PY) == P67_ORIG_SHA))
    out["patch"] = dict(path=str(PATCH.relative_to(WS)), sha256=sha256(PATCH), bytes=PATCH.stat().st_size,
                        patched_copy=str(PATCHED.relative_to(WS)), patched_copy_sha256=sha256(PATCHED),
                        patched_copy_matches_p67=(sha256(PATCHED).startswith(P67_PATCHED_SHA)))
    # 격리 git 적용/롤백 재검증
    d = WORK / "gen3_rb"
    shutil.rmtree(d, ignore_errors=True)
    (d / "research").mkdir(parents=True)
    target = d / "research" / "forward_tracker.py"
    shutil.copy2(FT_PY, target)
    env = dict(os.environ, GIT_AUTHOR_NAME="p68", GIT_AUTHOR_EMAIL="p68@local",
               GIT_COMMITTER_NAME="p68", GIT_COMMITTER_EMAIL="p68@local")
    steps = []

    def run(*cmd):
        p = subprocess.run(cmd, cwd=str(d), capture_output=True, text=True, env=env)
        steps.append(dict(cmd=" ".join(cmd), rc=p.returncode, out=(p.stdout or p.stderr).strip()[-300:]))
        return p
    run("git", "init", "-q")
    run("git", "add", "-A")
    run("git", "commit", "-qm", "orig")
    orig_sha = sha256(target)
    chk = run("git", "apply", "--check", "-p1", str(PATCH))
    app = run("git", "apply", "-p1", str(PATCH))
    applied_sha = sha256(target)
    pyc = subprocess.run([sys.executable, "-m", "py_compile", str(target)], capture_output=True, text=True)
    # 롤백 ① git checkout ② cp 백업
    run("git", "checkout", "--", "research/forward_tracker.py")
    rb_git = sha256(target) == orig_sha
    bak = d / "ft.bak"
    shutil.copy2(FT_PY, bak)
    run("git", "apply", "-p1", str(PATCH))
    shutil.copy2(bak, target)
    rb_cp = sha256(target) == orig_sha
    out["apply_test"] = dict(steps=steps, check_rc=chk.returncode, apply_rc=app.returncode,
                             applied_sha256=applied_sha,
                             applied_matches_patched_copy=(applied_sha == sha256(PATCHED)),
                             py_compile_rc=pyc.returncode,
                             rollback_git_ok=rb_git, rollback_cp_ok=rb_cp,
                             orig_restored=sha256(target) == orig_sha)
    # 적용/롤백 커맨드(승인 시 그대로 실행)
    out["commands"] = dict(
        backup="cp research/forward_tracker.py research/forward_tracker.py.bak.p68 && sha256sum research/forward_tracker.py",
        apply="cd <WORKSPACE> && git apply -p1 research/.p66_track_a/gen3_day_seed_v1.patch",
        verify=("sha256sum research/forward_tracker.py   # 기대: %s" % sha256(PATCHED)),
        compile="python3 -m py_compile research/forward_tracker.py",
        rollback_cp="cp research/forward_tracker.py.bak.p68 research/forward_tracker.py",
        rollback_git="cd <WORKSPACE> && git checkout -- research/forward_tracker.py",
        post_check=("python3 -c \"import json;d=json.load(open('scheduled-actions/📊-업비트-전진검증-채점/state/"
                    "forward_trades_gen3.json'));print(json.dumps(d['last_scan'],ensure_ascii=False,indent=1))\""),
    )
    out["rollback_triggers"] = [
        "day_seed.ok 가 연속 2회 false (시드 집계 실패)",
        "실제 스캔 종목 / 전체 종목 < 0.5 가 연속 3회 (부분 스캔)",
        "scan_ms > 5000 이 연속 3회 (예산 초과로 스캔 축소)",
        "신호·체결·청산이 사전 동등성 시험과 불일치(같은 입력에서 1건이라도 다름)",
        "check.sh rc=124(timeout) 또는 프로세스 예외 1회",
    ]
    out["post_apply_metrics"] = [
        dict(metric="day_seed.ok", source="state/forward_trades_gen3.json → last_scan.day_seed.ok",
             pass_condition="첫 실행부터 true, 2회 연속 실패 없음"),
        dict(metric="분석 대상 전체 종목", source="last_scan.day_seed.symbols / universe",
             pass_condition=">= 250 (302종목 기준)"),
        dict(metric="실제 스캔 종목", source="last_scan.scanned / last_scan.universe",
             pass_condition=">= 0.9 * universe"),
        dict(metric="부분 스캔·예산 소진", source="last_scan.truncated / scan_ms / day_seed_sec",
             pass_condition="truncated=false 또는 scan_ms<3000"),
        dict(metric="신규 신호", source="state/forward_trades_gen3.json → last_signal_ts / open / closed",
             pass_condition="동등성 시험과 같은 회차에서 같은 신호"),
        dict(metric="DB 읽기 소스·신선도", source="state/db_read_health.json + last_scan.db",
             pass_condition="mode in (replica_ro, ro, snapshot) / latest_bar_age<=5분"),
        dict(metric="원본 대비 동등성", source="p67 장애주입 ⑤ + 이번 재검증(신호·체결·청산)",
             pass_condition="신호·체결·청산 100% 동일"),
    ]
    return out


def live_gen3_sample() -> dict:
    """라이브 GEN3 상태 표본 — 01:00~01:25 실제 신호 유무를 상태 파일에서 직접 센다."""
    d = json.loads(GEN3_STATE.read_text(encoding="utf-8"))
    sig = d.get("last_signal_ts") or {}
    hours = {}
    for sym, ts in sig.items():
        h = str(ts)[11:13]
        hours[h] = hours.get(h, 0) + 1
    early = {s: t for s, t in sig.items() if str(t)[11:16] >= "01:00" and str(t)[11:16] < "01:30"
             and str(t)[:10] in ("2026-11-22", "2026-11-23")}
    return dict(
        state_file=str(GEN3_STATE.relative_to(WS)), last_run_at=d.get("last_run_at"),
        run_count=d.get("run_count"), forward_started_at=d.get("forward_started_at"),
        last_scan=d.get("last_scan"), day_seed=d.get("day_seed"),
        last_signal_ts_count=len(sig), by_hour=dict(sorted(hours.items())),
        signals_01_00_01_30=early, n_01_00_01_30=len(early),
        open_positions=len(d.get("open") or []), closed=len(d.get("closed") or []),
        stats=d.get("stats"),
    )


# ════════════════════════════════════════════════════════════════════ P0-3 자정 비교
def kst_midnight(t: int) -> int:
    d = datetime.fromtimestamp(int(t), KST)
    return int(d.replace(hour=0, minute=0, second=0, microsecond=0).timestamp())


def load_bars(days_back: int = 7) -> dict:
    """종목별 1분봉(마지막 N일) — mode=ro 한 번에 읽는다."""
    import numpy as np
    con = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True, timeout=10)
    con.execute("PRAGMA query_only=1")
    start = iso(kst_midnight(int(time.time())) - days_back * 86400)
    rows = con.execute("select market, ts_kst, open, high, low, close, volume from candles_1m "
                       "where ts_kst>=? order by market, ts_kst", (start,)).fetchall()
    con.close()
    out = {}
    for mk, ts, o, h, l, c, v in rows:
        a = out.setdefault(mk, {"ts": [], "o": [], "h": [], "l": [], "c": [], "v": []})
        a["ts"].append(ep(ts)); a["o"].append(o); a["h"].append(h); a["l"].append(l)
        a["c"].append(c); a["v"].append(v)
    for mk, a in out.items():
        a["ts"] = np.array(a["ts"], dtype=np.int64)
        for k in ("o", "h", "l", "c", "v"):
            a[k] = np.array(a[k], dtype=np.float64)
    return out


def bars_slice(a: dict, lo: int, hi: int) -> list:
    """[lo, hi] 봉을 eval_upbit_gen3 입력 형식(ts,o,h,l,c,v,tp)으로."""
    import numpy as np
    i0 = int(np.searchsorted(a["ts"], lo, side="left"))
    i1 = int(np.searchsorted(a["ts"], hi, side="right"))
    return [(int(a["ts"][i]), float(a["o"][i]), float(a["h"][i]), float(a["l"][i]),
             float(a["c"][i]), float(a["v"][i]), None) for i in range(i0, i1)]


def make_shim(bars_all: dict, until: int):
    """day_seed_maps 가 요구하는 db 인터페이스(day_extremes/last_closes_before) — until 이전만 본다."""
    class Shim:
        def day_extremes(self, start_epoch, end_epoch, max_sec=1.6):
            import numpy as np
            if end_epoch <= start_epoch:
                return {}
            out = {}
            for mk, a in bars_all.items():
                i0 = int(np.searchsorted(a["ts"], start_epoch, side="left"))
                i1 = int(np.searchsorted(a["ts"], min(end_epoch, until + 60), side="left"))
                if i1 <= i0:
                    continue
                hi = float(np.max(a["h"][i0:i1]))
                lo = float(np.min(a["l"][i0:i1]))
                if hi > 0 and lo > 0:
                    out[mk] = (hi, lo)
            return out

        def last_closes_before(self, ts):
            import numpy as np
            out = {}
            for mk, a in bars_all.items():
                i = int(np.searchsorted(a["ts"], min(int(ts), until + 60), side="left")) - 1
                if i >= 0:
                    out[mk] = (int(a["ts"][i]), float(a["c"][i]))
            return out
    return Shim()


def eval_gen3(bars, i, ctx, allow_cross_day_ref=False, require_day_slots=True, min_col=60):
    """`forward_tracker.eval_upbit_gen3` 의 정의를 그대로 옮긴 연구용 평가기.

    두 개의 스위치만 추가한다(둘 다 False/True 기본값이면 현행 정의와 100% 동일):
      allow_cross_day_ref : 60분 기준봉이 전일이어도 사용(C 방식)
      require_day_slots   : 60분 거래대금 창이 당일 안에 있어야 함(현행). False 면 관측 60봉 합(C 방식)
    """
    if i < 0 or i >= len(bars):
        return None
    ts, o, h, l, c, v, _tp = bars[i]
    if c <= 0 or ts <= 0:
        return None
    pos_max = float(ctx.get("pos_max", 0.15))
    ret60_max = float(ctx.get("ret60_max", -1.5))
    turn_min = float(ctx.get("turnover_min", 1e7))
    day0 = kst_midnight(ts)
    col = int((ts - day0) // 60)
    if col < int(min_col):
        return None
    j = i
    while j > 0 and bars[j - 1][0] >= day0:
        j -= 1
    hi = -float("inf")
    lo = float("inf")
    for k in range(j, i + 1):
        if bars[k][2] > hi:
            hi = bars[k][2]
        if 0 < bars[k][3] < lo:
            lo = bars[k][3]
    seed = ctx.get("day_seed") or {}
    pair = seed.get(ctx.get("symbol"))
    if pair and int(ctx.get("day_start") or 0) == day0:
        if pair[0] > hi:
            hi = pair[0]
        if pair[1] < lo:
            lo = pair[1]
    if not (hi > 0 and lo > 0 and hi >= lo):
        return None
    pos = (c - lo) / max(hi - lo, 1e-9)
    if pos > pos_max + 1e-12:
        return None
    ref_cap = ts - 3600
    k = i
    while k >= 0 and bars[k][0] > ref_cap:
        k -= 1
    c60 = None
    ref_ts = None
    if k >= 0:
        if kst_midnight(bars[k][0]) != day0 and not allow_cross_day_ref:
            return None
        c60, ref_ts = bars[k][4], bars[k][0]
    else:
        pair = (ctx.get("day_ref") or {}).get(ctx.get("symbol"))
        if not pair:
            return None
        ref_ts, c60 = pair
        if ref_ts > ref_cap or (kst_midnight(ref_ts) != day0 and not allow_cross_day_ref):
            return None
    if c60 is None or c60 <= 0:
        return None
    ret60 = (c / c60 - 1.0) * 100.0
    if ret60 > ret60_max:
        return None
    t_from = ts - 59 * 60
    if require_day_slots and t_from < day0:
        return None
    to60 = 0.0
    k = i
    while k >= 0 and bars[k][0] >= t_from:
        to60 += bars[k][4] * bars[k][5]
        k -= 1
    if to60 < turn_min:
        return None
    return dict(intraday_pos=round(pos, 4), day_high=round(hi, 8), day_low=round(lo, 8),
                day_range_pct=round((hi / lo - 1.0) * 100.0, 3) if lo > 0 else None,
                ret_60m_pct=round(ret60, 3), ret60_ref_gap_min=int(round((ts - int(ref_ts)) / 60.0)),
                turnover_60m_krw=round(to60, 0), kst_minute_of_day=col)


def outcome(bars_day: list, i: int, hold_min: int = 120, fee_pct: float = 0.20):
    """신호봉 i 이후만 사용: entry=다음 봉 시가, exit=+hold분 종가. 순수익(%p, 비용 차감)."""
    if i + 1 >= len(bars_day):
        return None
    entry = bars_day[i + 1][1]
    if not entry or entry <= 0:
        return None
    j = min(i + hold_min, len(bars_day) - 1)
    exitp = bars_day[j][4]
    net = (exitp / entry - 1.0) * 100.0 - fee_pct
    mx = max((bars_day[k][2] for k in range(i + 1, j + 1)), default=entry)
    mn = min((bars_day[k][3] for k in range(i + 1, j + 1)), default=entry)
    return dict(entry=entry, exit=exitp, net_pct=round(net, 4),
                max_up_pct=round((mx / entry - 1.0) * 100.0, 3),
                max_down_pct=round((mn / entry - 1.0) * 100.0, 3),
                minutes=hold_min)


def midnight_experiment(days: int = 4, step_min: int = 5) -> dict:
    import numpy as np
    import forward_tracker as FT
    bars_all = load_bars(days + 3)
    base_day = kst_midnight(int(time.time()))
    test_days = [base_day - k * 86400 for k in range(1, days + 1)]
    samples = []
    parity_checked = parity_mismatch = 0
    methods = ("A", "B", "C", "D")
    per_method = {m: dict(signals=[], eligible=[], excluded=0) for m in methods}
    seed_states = []
    distortion = []
    for day0 in test_days:
        for mnt in range(0, 121, step_min):
            t = day0 + mnt * 60          # 스캔 시각(now)
            window_start = t - 900       # SIGNAL_WINDOW_SEC
            since = window_start - 4200  # history_sec
            ws_day0 = kst_midnight(window_start)
            shim = make_shim(bars_all, t)
            seed, cache = FT.day_seed_maps({}, shim, ws_day0, since)
            refs = shim.last_closes_before(since)
            row = dict(day=iso(day0)[:10], at=iso(t), window_start=iso(window_start),
                       since=iso(since), ws_day_start=iso(ws_day0),
                       seed_none=(seed is None), seed_symbols=(len(seed) if seed else 0))
            seed_states.append(row)
            if seed is None:
                # 현행 코드는 이 회차 GEN3 탐지를 통째로 생략한다
                for m in ("A", "D"):
                    per_method[m]["signals"].append(dict(day=row["day"], at=row["at"], skipped="seed_none"))
                continue
            day_eve = day0
            prev_lo = day0 - 85 * 60
            # 전일 마지막 85분 고/저(C 초기화)
            c_seed = {}
            for mk, a in bars_all.items():
                i0 = int(np.searchsorted(a["ts"], prev_lo, side="left"))
                i1 = int(np.searchsorted(a["ts"], day0, side="left"))
                if i1 > i0:
                    c_seed[mk] = (float(np.max(a["h"][i0:i1])), float(np.min(a["l"][i0:i1])))
            for mk, a in bars_all.items():
                # 생산 스캔과 같은 슬라이스(신호 후보는 since 이후 봉만 평가)
                sl = bars_slice(a, since, t)
                if not sl:
                    continue
                ctxA = dict(symbol=mk, day_seed=seed or {}, day_ref=refs, day_start=ws_day0,
                            pos_max=0.15, ret60_max=-1.5, turnover_min=1e7)
                ctxAnyDay = dict(ctxA, day_start=day0)
                bars_today = bars_slice(a, day0, t)
                # 후보 지수: t 봉(마지막)에서만 평가한다(스캔은 최근 15분 봉을 후보로 본다)
                cand = [i for i, b in enumerate(sl) if b[0] == t] or [len(sl) - 1]
                i = cand[-1]
                if sl[i][0] <= t - 900:
                    continue
                r = {}
                # A: 현행 (seed + 슬라이스)
                r["A"] = FT.eval_upbit_gen3(sl, i, ctxA)
                # B: 당일 확보 봉만(seed 없음)
                r["B"] = FT.eval_upbit_gen3(sl, i, dict(ctxAnyDay, day_seed={}))
                # C: 전일 마지막 구간 초기화 + 교차일 60분 기준 + 관측 60봉 거래대금
                sl_c = bars_slice(a, day0 - 85 * 60, t)
                i_c = len(sl_c) - 1
                r["C"] = (eval_gen3(sl_c, i_c, dict(ctxAnyDay, day_seed=c_seed),
                                    allow_cross_day_ref=True, require_day_slots=False, min_col=1)
                          if sl_c and sl_c[-1][0] == t else None)
                # D: 종목별 충분성(당일 61봉 이상 + t-60 기준봉 존재)일 때만 B 와 동일 규칙
                win = [b for b in bars_today if b[0] >= t - 3600]
                enough = len(win) >= 55 and any(b[0] <= t - 3600 for b in bars_today)
                r["D"] = FT.eval_upbit_gen3(sl, i, dict(ctxAnyDay, day_seed={})) if enough else None
                if not enough:
                    per_method["D"]["excluded"] += 1
                # 현행 정의 패리티(A/B/D 는 같은 함수; C 는 스위치를 끄면 같아야 한다)
                r0 = eval_gen3(sl, i, dict(ctxAnyDay, day_seed={}))
                parity_checked += 1
                if (r0 is None) != (r["B"] is None):
                    parity_mismatch += 1
                for m in methods:
                    v = r[m]
                    if v:
                        sl_f = bars_slice(a, since, t + 130 * 60)
                        i_f = next((q for q, b in enumerate(sl_f) if b[0] == sl[i][0]), None)
                        oc = outcome(sl_f, i_f) if i_f is not None else None
                        per_method[m]["signals"].append(
                            dict(day=row["day"], at=iso(sl[i][0]), bar_ts=int(sl[i][0]), symbol=mk,
                                 pos=v["intraday_pos"], ret60=v["ret_60m_pct"],
                                 turnover=v["turnover_60m_krw"], minute=v["kst_minute_of_day"],
                                 ref_gap=v["ret60_ref_gap_min"],
                                 win_obs=len(win), bars_today=len(bars_today), outcome=oc))
                per_method[m]["eligible"].append(1)
            # 통계 왜곡: 같은 봉에서 관측 구간만 쓴 pos vs 그날 전체 봉으로 계산한 pos
            for mk, a in list(bars_all.items())[::20]:
                sl = bars_slice(a, since, t)
                if not sl:
                    continue
                full = bars_slice(a, day0, day0 + 86400)
                if not full:
                    continue
                hi_t = max(b[2] for b in sl if b[0] >= day0) if any(b[0] >= day0 for b in sl) else None
                lo_t = min(b[3] for b in sl if b[0] >= day0 and b[3] > 0) if any(b[0] >= day0 for b in sl) else None
                hi_f = max(b[2] for b in full)
                lo_f = min(b[3] for b in full if b[3] > 0)
                if hi_t and lo_t and hi_f > lo_f:
                    c_last = sl[-1][4]
                    pos_t = (c_last - lo_t) / max(hi_t - lo_t, 1e-9)
                    pos_f = (c_last - lo_f) / max(hi_f - lo_f, 1e-9)
                    distortion.append(dict(day=row["day"], at=iso(t), symbol=mk,
                                           pos_truncated=round(pos_t, 4), pos_full_day=round(pos_f, 4),
                                           bias=round(pos_t - pos_f, 4),
                                           gate_flip=(pos_t <= 0.15) != (pos_f <= 0.15)))

    def summarize(rows):
        # 같은 봉이 여러 스캔 시각에 잡히므로 (일, 종목, 봉) 단위로 한 번만 센다(첫 관측 유지)
        seen, uniq = set(), []
        for r in rows:
            if r.get("skipped"):
                uniq.append(r)
                continue
            k = (r.get("day"), r.get("symbol"), r.get("bar_ts"))
            if k in seen:
                continue
            seen.add(k)
            uniq.append(r)
        rows = uniq
        ocs = [r["outcome"]["net_pct"] for r in rows if r.get("outcome")]
        by_bucket = {}
        for r in rows:
            if r.get("skipped") or not r.get("at"):
                continue
            hm = r["at"][11:16]
            b = "00:00-01:00" if hm < "01:00" else ("01:00-01:25" if hm < "01:25" else "01:25-02:00")
            by_bucket[b] = by_bucket.get(b, 0) + 1
        bucket_stats = {}
        for b in ("00:00-01:00", "01:00-01:25", "01:25-02:00"):
            sub = [r["outcome"]["net_pct"] for r in rows if r.get("outcome") and r.get("at")
                   and (("00:00-01:00" if r["at"][11:16] < "01:00" else
                         ("01:00-01:25" if r["at"][11:16] < "01:25" else "01:25-02:00")) == b)]
            bucket_stats[b] = dict(n=len(sub), mean_pct=round(statistics.mean(sub), 4) if sub else None,
                                   win_rate=round(sum(1 for x in sub if x > 0) / len(sub), 3) if sub else None)
        win_obs = [r["win_obs"] for r in rows if not r.get("skipped") and r.get("win_obs") is not None]
        return dict(bucket_stats=bucket_stats,
                    median_win_obs=(statistics.median(win_obs) if win_obs else None),
                    n=len([r for r in rows if not r.get("skipped")]),
                    n_skipped=len([r for r in rows if r.get("skipped")]),
                    by_bucket=by_bucket, n_outcomes=len(ocs),
                    mean_net_pct=round(statistics.mean(ocs), 4) if ocs else None,
                    median_net_pct=round(statistics.median(ocs), 4) if ocs else None,
                    win_rate=round(sum(1 for x in ocs if x > 0) / len(ocs), 3) if ocs else None,
                    max_up_mean=round(statistics.mean([r["outcome"]["max_up_pct"] for r in rows
                                                       if r.get("outcome")]), 3) if ocs else None,
                    boot_ci95=(bootstrap_ci(ocs) if len(ocs) >= 5 else None))

    res = dict(
        at=now_iso(), days=[iso(d)[:10] for d in test_days], step_min=step_min,
        samples=len(seed_states), seed_none_rows=sum(1 for s in seed_states if s["seed_none"]),
        seed_boundary=dict(first_seed_symbols=[s for s in seed_states if s["seed_symbols"] > 0][:1],
                           rows=[s for s in seed_states if s["day"] == iso(test_days[-1])[:10]]),
        parity=dict(checked=parity_checked, mismatch=parity_mismatch),
        methods={m: dict(summary=summarize(per_method[m]["signals"]),
                         excluded_symbol_evals=per_method[m]["excluded"],
                         sample_signals=[s for s in per_method[m]["signals"] if s.get("outcome")][:8])
                 for m in methods},
        distortion=dict(n=len(distortion),
                        mean_pos_bias=round(statistics.mean([d["bias"] for d in distortion]), 4) if distortion else None,
                        mean_abs_bias=round(statistics.mean([abs(d["bias"]) for d in distortion]), 4) if distortion else None,
                        gate_flip_rate=round(sum(1 for d in distortion if d["gate_flip"]) / len(distortion), 3) if distortion else None,
                        understated_by_bucket=sum(1 for d in distortion if d["bias"] < -0.01),
                        overstated_by_bucket=sum(1 for d in distortion if d["bias"] > 0.01),
                        sample=distortion[:10]),
    )
    return res


def bootstrap_ci(xs, n=2000, seed=68):
    import random
    rnd = random.Random(seed)
    means = []
    for _ in range(n):
        means.append(statistics.mean(rnd.choice(xs) for _ in xs))
    means.sort()
    return [round(means[int(n * 0.025)], 4), round(means[int(n * 0.975)], 4)]


def main() -> int:
    WORK.mkdir(parents=True, exist_ok=True)
    res = dict(run_at=now_iso(), task="제68차 트랙A P0-2/P0-3")
    t0 = time.monotonic()
    print("[1/3] GEN3 적용 승인 패키지…", flush=True)
    res["approval"] = approval_package()
    print("[2/3] 라이브 GEN3 표본…", flush=True)
    res["live"] = live_gen3_sample()
    print("[3/3] 자정 공백 4방식 비교…", flush=True)
    res["midnight"] = midnight_experiment()
    res["elapsed_s"] = round(time.monotonic() - t0, 1)
    (WORK / "gen3_results.json").write_text(json.dumps(res, ensure_ascii=False, indent=1, default=str),
                                            encoding="utf-8")
    print(json.dumps({k: res["approval"][k] for k in ("forward_tracker", "patch")}, ensure_ascii=False, indent=1)[:1200])
    print("wrote", WORK / "gen3_results.json")
    return 0


if __name__ == "__main__":
    sys.exit(main())
