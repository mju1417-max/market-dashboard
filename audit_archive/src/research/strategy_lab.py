#!/usr/bin/env python3
"""strategy_lab.py — 3세대 전략 탐색: 5대 기법 패밀리 전수 백테스트 + 시간분할(OOS) 검증

대상(읽기 전용): us_1m.db / kr_1m.db / upbit_1m.db
기법 패밀리
  A. ORB (Opening Range Breakout)      : 시초 범위 고점 돌파 + 거래대금 증가
  B. VWAP 돌파 / 눌림 지지              : 당일 누적 VWAP 상향 돌파, VWAP 위 눌림 재상승
  C. 과매도 투매 급반등 (Capitulation)  : 단기 급락 + 거래대금 폭증 후 첫 양봉
  D. 시장 대비 상대강도 (RS)            : 시장 중앙 대비 초과 강세 + 거래대금 지속
  E. 변동성 스퀴즈 돌파 (Squeeze)       : 레인지 수축 후 첫 확장 봉
  F. 확장: 전일고가 돌파, 갭 지속/되돌림, 장초 강세, 장중 저점 매수, 눌림 재돌파

채점 규칙(전 시장 공통 고정)
  · 신호 = 봉 종가 확정 → 3분 뒤 봉 시가 진입(D=3). 최종 후보는 별도 스크립트에서 D=5 재검증
  · 종목별 30분 쿨다운, 왕복 비용 차감(미국 0.10% / 한국 0.41% / 업비트 0.20%)
  · 청산 7종: 고정 30/60/120/240분, +3/−1.5/60분, +5/−3/120분, +2/−1/45분
  · 시간분할: 시간순 앞 60% 세션 = IS, 뒤 40% = OOS. 독립 버킷 = (세션, 30분) 조합.

사용: python3 research/strategy_lab.py --market UP|KR|US|all
산출: research/strategy_lab_{MKT}.json
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import sqlite3
import time
import warnings
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
from numpy.lib.stride_tricks import sliding_window_view

import safe_ro  # research/ 안전 읽기 도우미 — WAL 1분봉 DB 를 읽기전용 샌드박스에서도 읽는다

ROOT = Path(__file__).resolve().parent.parent
# 예약 check 샌드박스는 자기 state/ 밖이 읽기전용이다 → 산출물 경로를 env 로 돌릴 수 있게 한다.
LAB = Path(os.environ.get("LAB_DIR") or (ROOT / "research" / ".lab"))
LAB_OUT_DIR = Path(os.environ.get("LAB_OUT_DIR") or (ROOT / "research"))
LAB.mkdir(parents=True, exist_ok=True)
os.environ.setdefault("SQLITE_TMPDIR", str(LAB))
warnings.filterwarnings("ignore", "All-NaN")
warnings.filterwarnings("ignore", "invalid value")
warnings.filterwarnings("ignore", "divide by zero")

MARKETS = {
    "US": dict(db=ROOT / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db",
               key="symbol", tz_off=-5 * 3600, W=960, base_col=240, trade_col=330, cost=0.10, liq_min=1.0e6, mkt_liq=1.0e6, unit="$", min_day_frac=0.40),
    "KR": dict(db=ROOT / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db",
               key="symbol", tz_off=9 * 3600, W=390, base_col=540, trade_col=0,
               cost=0.41, liq_min=3.0e8, mkt_liq=1.0e8, unit="원", min_day_frac=0.40,
               est_sec=14.0),
    "UP": dict(db=ROOT / "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db",
               key="market", tz_off=9 * 3600, W=1440, base_col=0, trade_col=0,
               cost=0.20, liq_min=1.0e7, mkt_liq=5.0e7, unit="원", min_day_frac=0.15,
               est_sec=20.0),
}

POLICY = {
    "f30": dict(kind="fix", h=30),
    "f60": dict(kind="fix", h=60),
    "f120": dict(kind="fix", h=120),
    "f240": dict(kind="fix", h=240),
    "tp3sl15": dict(kind="tp", tp=3.0, sl=-1.5, h=60),
    "tp5sl3": dict(kind="tp", tp=5.0, sl=-3.0, h=120),
    "tp2sl1": dict(kind="tp", tp=2.0, sl=-1.0, h=45),
}
FWD_H = [45, 60, 120, 240]
CLS_H = [30, 45, 60, 120, 240]
D_ENTRY = 3
COOLDOWN = 30


# ── rolling helpers (2D per-symbol, axis=1 = minutes in session) ───────────
def rsum(A, k):
    out = np.full(A.shape, np.nan, np.float64)
    if A.shape[1] < k:
        return out
    cs = np.cumsum(A, axis=1, dtype=np.float64)
    out[:, k - 1] = cs[:, k - 1]
    out[:, k:] = cs[:, k:] - cs[:, :-k]
    return out


def rmax(A, k):
    out = np.full(A.shape, np.nan, np.float32)
    if A.shape[1] >= k:
        out[:, k - 1:] = sliding_window_view(A, k, axis=1).max(axis=2)
    return out


def rmin(A, k):
    out = np.full(A.shape, np.nan, np.float32)
    if A.shape[1] >= k:
        out[:, k - 1:] = sliding_window_view(A, k, axis=1).min(axis=2)
    return out


def rmean(A, k):
    out = np.full(A.shape, np.nan, np.float32)
    if A.shape[1] >= k:
        out[:, k - 1:] = sliding_window_view(A, k, axis=1).mean(axis=2)
    return out


def fwd_max(A, k):
    n = A.shape[1]
    out = np.full(A.shape, np.nan, np.float32)
    if n < k:
        return out
    w = sliding_window_view(A[:, ::-1], k, axis=1).max(axis=2)
    tmp = np.full(A.shape, np.nan, np.float32)
    tmp[:, k - 1:] = w
    out[:] = tmp[:, ::-1]
    return out


def fwd_min(A, k):
    n = A.shape[1]
    out = np.full(A.shape, np.nan, np.float32)
    if n < k:
        return out
    w = sliding_window_view(A[:, ::-1], k, axis=1).min(axis=2)
    tmp = np.full(A.shape, np.nan, np.float32)
    tmp[:, k - 1:] = w
    out[:] = tmp[:, ::-1]
    return out


def shift(A, k):
    out = np.full(A.shape, np.nan, np.float32)
    if k < A.shape[1]:
        out[:, k:] = A[:, :-k]
    return out


# ── grid build / cache ─────────────────────────────────────────────────────
def build_grid(mkt, budget_s=None):
    """격자 캐시. 없으면 **종목 단위 체크포인트로 재개 가능하게** 만든다(P0-5/P0-6).

    예약 check 는 회차마다 60초 상한이라 3,000종목 격자를 한 번에 못 만든다. 그래서 진행
    위치를 `{mkt}_grid_progress.json` 에 남기고, 다음 호출이 그 종목부터 이어 만든다.
    예산이 끝나면 `meta['partial']=True` 로 돌려주고 캐시로 쓰지 않는다.
    """
    cfg = MARKETS[mkt]
    path, obs_path = LAB / f"{mkt}_grid.npy", LAB / f"{mkt}_obs.npy"
    meta_path = LAB / f"{mkt}_meta.json"
    prog_path = LAB / f"{mkt}_grid_progress.json"
    t0 = time.time()
    conn = safe_ro.open_ro_simple(cfg['db'], timeout=5.0)   # WAL 전환 대비(깨끗한 WAL 에서만 immutable 폴백)
    conn.execute("PRAGMA cache_size=-120000")
    syms = [r[0] for r in conn.execute(f"SELECT {cfg['key']} FROM fetch_log ORDER BY 1")]
    expr = "CAST(strftime('%s', ts_utc) AS INTEGER)" if mkt == "UP" else "ts_utc"
    tq = f"({expr} + ({cfg['tz_off']}))"
    rows = conn.execute(
        f"SELECT CAST({tq}/86400 AS INTEGER) AS d, COUNT(*) FROM candles_1m GROUP BY d ORDER BY d").fetchall()
    counts = {int(d): int(n) for d, n in rows if n}
    ref = float(np.median(sorted(counts.values())[-5:]))
    days = [d for d, n in sorted(counts.items()) if n >= cfg['min_day_frac'] * ref]
    if path.exists() and meta_path.exists():
        meta = json.loads(meta_path.read_text())
        if meta.get("days") == days and meta.get("ns") == len(syms):
            print(f"[{mkt}] cached grid {meta['ns']}x{meta['nd']}x{meta['W']} "
                  f"{meta['days'][0]}-{meta['days'][-1]}", flush=True)
            conn.close()
            return np.load(path, mmap_mode="r"), np.load(obs_path, mmap_mode="r"), meta
        # 세션 구성이 바뀌었다(새 거래일/종목) → 다시 만든다. 이전 캐시는 지우지 않고 덮어쓴다.
        print(f"[{mkt}] grid 무효화: 캐시 {meta.get('days')} != 현재 {days}", flush=True)
        try:
            meta_path.unlink()
        except FileNotFoundError:
            pass
    didx = {d: i for i, d in enumerate(days)}
    nd, W, ns, base = len(days), cfg["W"], len(syms), cfg["base_col"]
    print(f"[{mkt}] sessions={nd} {days} syms={ns} W={W} ref/day={ref:.0f}", flush=True)
    # ── 재개: 같은 구성(days/syms/W)으로 만들던 중이면 이어서
    start_si = 0
    prog = None
    if prog_path.exists():
        try:
            prog = json.loads(prog_path.read_text())
        except Exception:
            prog = None
    if (prog and prog.get("days") == days and prog.get("ns") == ns and prog.get("W") == W
            and path.exists() and obs_path.exists()):
        start_si = int(prog.get("next_si") or 0)
        grid = np.lib.format.open_memmap(path, mode="r+")
        obs = np.lib.format.open_memmap(obs_path, mode="r+")
        print(f"[{mkt}] grid 재개 {start_si}/{ns}", flush=True)
    else:
        start_si = 0
        grid = np.lib.format.open_memmap(path, mode="w+", dtype=np.float32, shape=(5, ns, nd, W))
        obs = np.lib.format.open_memmap(obs_path, mode="w+", dtype=np.uint8, shape=(ns, nd, W))
        prog_path.write_text(json.dumps({"days": days, "ns": ns, "W": W, "next_si": 0,
                                         "started_at": time.time()}))
    for si, sym in enumerate(syms):
        if si < start_si:
            continue                     # 이미 만든 구간 — 체크포인트 재개(2026-11-24 84차 수리)
        r = conn.execute(
            f"SELECT {tq} AS t, open, high, low, close, volume FROM candles_1m "
            f"WHERE {cfg['key']}=? ORDER BY t", (sym,)).fetchall()
        if r:
            arr = np.asarray(r, dtype=np.float64)
            di = np.array([didx.get(int(x), -1) for x in np.floor(arr[:, 0] / 86400)], dtype=np.int64)
            col = np.floor((arr[:, 0] % 86400) / 60).astype(np.int64) - base
            ok = (di >= 0) & (col >= 0) & (col < W)
            if ok.any():
                di, col = di[ok], col[ok]
                for f_i, src in enumerate((1, 2, 3, 4, 5)):
                    grid[f_i, si, di, col] = arr[ok, src]
                obs[si, di, col] = 1
        if si % 200 == 0:
            prog_path.write_text(json.dumps({"days": days, "ns": ns, "W": W, "next_si": si,
                                             "started_at": prog.get("started_at") if prog else None}))
        if budget_s is not None and time.time() - t0 > budget_s:
            prog_path.write_text(json.dumps({"days": days, "ns": ns, "W": W, "next_si": si,
                                             "started_at": prog.get("started_at") if prog else None}))
            conn.close()
            grid.flush(); obs.flush()
            print(f"[{mkt}] grid 부분 {si}/{ns} (예산 종료, 다음 회차 재개) {time.time()-t0:.0f}s",
                  flush=True)
            return grid, obs, dict(syms=syms, days=days, W=W, nd=nd, ns=ns, base_col=base,
                                   trade_col=cfg["trade_col"], cost=cfg["cost"], partial=True)
        if si % 800 == 0:
            print(f"[{mkt}] grid {si}/{ns} {time.time()-t0:.0f}s", flush=True)
    conn.close()
    try:
        grid.flush(); obs.flush()      # 84차: memmap 더티 페이지를 먼저 커밋(종료 지연·SIGKILL 위험 감소)
    except Exception:
        pass
    meta = dict(syms=syms, days=days, W=W, nd=nd, ns=ns, base_col=base,
                trade_col=cfg["trade_col"], cost=cfg["cost"])
    meta_path.write_text(json.dumps(meta))
    try:
        prog_path.unlink()
    except FileNotFoundError:
        pass
    print(f"[{mkt}] grid built {time.time()-t0:.1f}s", flush=True)
    return np.load(path, mmap_mode="r"), np.load(obs_path, mmap_mode="r"), meta


# ── per-symbol features ────────────────────────────────────────────────────
FLAGS = ["f_vwap_x", "f_vwap_xs", "f_vwap_x30", "f_hi30b", "f_or15b", "f_or30b",
         "f_or60b", "f_pdhb", "f_orp15b", "f_orp30b"]
FEATS = ["ret5", "ret15", "ret30", "ret60", "ret_open", "intraday_pos", "dd_hi60",
         "dd_hi_day", "gap", "accel15", "barvol", "rng60", "squeeze", "atr60",
         "vwap_dev", "vwap_slope", "upper_wick", "lower_wick", "to60",
         "close", "open", "vwap", "day_open", "or_high15", "or_high30", "or_high60",
         "hi30", "pdh", "orp15", "orp30"]
COLS = ["sym", "col", "day", "smin", "sr", "E"] + FEATS + FLAGS \
       + [f"fmax{h}" for h in FWD_H] + [f"fmin{h}" for h in FWD_H] + [f"cls{h}" for h in CLS_H]


def symbol_features(G, OBSm, si, meta):
    nd, W, ts = meta["nd"], meta["W"], meta["trade_col"]
    o = np.array(G[0, si], np.float32)
    h = np.array(G[1, si], np.float32)
    l = np.array(G[2, si], np.float32)
    c = np.array(G[3, si], np.float32)
    v = np.array(G[4, si], np.float32)
    ob = np.array(OBSm[si], bool)
    rr = np.arange(nd)[:, None]
    idx = np.where(ob, np.arange(W)[None, :], -1)
    np.maximum.accumulate(idx, axis=1, out=idx)
    bad = idx < 0
    cf = c[rr, np.where(bad, 0, idx)]
    cf[bad] = np.nan
    of = np.where(ob, o, cf)
    hf = np.where(ob, h, cf)
    lf = np.where(ob, l, cf)
    vf = np.where(ob, v, 0.0).astype(np.float32)
    eps = 1e-12
    to = np.nan_to_num(cf * vf, nan=0.0)
    F = {"close": cf, "open": of}
    with np.errstate(invalid="ignore", divide="ignore"):
        F["ret5"] = (cf / shift(cf, 5) - 1) * 100
        F["ret15"] = (cf / shift(cf, 15) - 1) * 100
        F["ret30"] = (cf / shift(cf, 30) - 1) * 100
        F["ret60"] = (cf / shift(cf, 60) - 1) * 100
        t60 = rsum(to, 60)
        F["to60"] = t60.astype(np.float32)
        F["accel15"] = (rsum(to, 15) / np.maximum(shift(t60, 60) / 4.0, eps)).astype(np.float32)
        F["barvol"] = (vf / np.maximum(rmean(vf, 60), 1e-9)).astype(np.float32)
        mx60 = rmax(hf, 60)
        F["dd_hi60"] = (cf / mx60 - 1) * 100
        r30 = (rmax(hf, 30) - rmin(lf, 30)) / cf * 100
        F["rng60"] = ((mx60 - rmin(lf, 60)) / cf * 100).astype(np.float32)
        F["squeeze"] = (r30 / np.maximum(shift(r30, 30), 0.02)).astype(np.float32)
        F["atr60"] = (rmean(hf - lf, 60) / cf * 100).astype(np.float32)
        F["upper_wick"] = ((hf - np.maximum(of, cf)) / cf * 100).astype(np.float32)
        F["lower_wick"] = ((np.minimum(of, cf) - lf) / cf * 100).astype(np.float32)
        act = np.ones((1, W), bool)
        vwap = (np.cumsum(np.nan_to_num(to), axis=1) /
                np.maximum(np.cumsum(vf, axis=1), eps)).astype(np.float32)
        F["vwap"] = vwap
        above = cf > vwap
        F["vwap_dev"] = (cf / vwap - 1) * 100
        F["vwap_slope"] = (vwap / shift(vwap, 30) - 1) * 100
        actob = np.where(act, ob, False)
        first = np.argmax(actob, axis=1)
        has = actob.any(axis=1)
        do = np.repeat(cf[rr[:, 0], first][:, None], W, axis=1).astype(np.float32)
        do[~has] = np.nan
        F["day_open"] = do
        dh = np.maximum.accumulate(np.where(act, np.nan_to_num(hf, nan=-np.inf), -np.inf), axis=1)
        dl = np.minimum.accumulate(np.where(act, np.nan_to_num(lf, nan=np.inf), np.inf), axis=1)
        F["ret_open"] = (cf / do - 1) * 100
        F["intraday_pos"] = (cf - dl) / np.maximum(dh - dl, eps)
        F["dd_hi_day"] = (cf / dh - 1) * 100
        prev_c = np.full((nd, 1), np.nan, np.float32)
        prev_c[1:, 0] = cf[:-1, -1]
        F["gap"] = (do / prev_c - 1) * 100
        ar = np.repeat(np.arange(W)[None, :], nd, axis=0)
        # 시초 k분 고점: 확장 누적 후 OR 창 끝에서 고정 (미래 정보 없음)
        for k in (15, 30, 60):
            cap = np.minimum(ar, ts + k - 1)
            F[f"or_high{k}"] = np.take_along_axis(dh, cap, axis=1).astype(np.float32)
        dh0 = np.maximum.accumulate(hf, axis=1)
        for k in (15, 30):
            F[f"orp{k}"] = np.take_along_axis(dh0, np.minimum(ar, k - 1), axis=1).astype(np.float32)
        pdh = np.full((nd, 1), np.nan, np.float32)
        pdh[1:, 0] = dh[:-1, -1]
        F["pdh"] = np.repeat(pdh, W, axis=1).astype(np.float32)
        h30 = shift(rmax(hf, 30), 1)
        F["hi30"] = h30.astype(np.float32)
        pc1 = shift(cf, 1)
        flags = {
            "f_vwap_x": above & (pc1 <= shift(vwap, 1)),
            "f_vwap_xs": above & (pc1 <= shift(vwap, 1)) & (F["vwap_slope"] >= 0),
            "f_vwap_x30": above & (shift(above, 30) == False),
            "f_hi30b": cf > h30,
            "f_or15b": (cf > F["or_high15"]) & (pc1 <= F["or_high15"]),
            "f_or30b": (cf > F["or_high30"]) & (pc1 <= F["or_high30"]),
            "f_or60b": (cf > F["or_high60"]) & (pc1 <= F["or_high60"]),
            "f_pdhb": (cf > F["pdh"]) & (pc1 <= F["pdh"]),
            "f_orp15b": (cf > F["orp15"]) & (pc1 <= F["orp15"]),
            "f_orp30b": (cf > F["orp30"]) & (pc1 <= F["orp30"]),
        }
        for k, val in flags.items():
            F[k] = np.nan_to_num(np.asarray(val, np.float32), nan=0.0)
    for k in F:
        if F[k].dtype != np.float32:
            F[k] = F[k].astype(np.float32)
    return F, dict(o=of, h=hf, l=lf, c=cf, ob=ob)


# ── candidate table (two passes: count then fill; 메모리 절약) ───────────────
def _cand_mask(mkt, F, ob, colidx, nd, ts, drange=None):
    cfg = MARKETS[mkt]
    ecol = colidx + D_ENTRY
    e = F["open"][np.arange(nd)[:, None], np.minimum(ecol, F["open"].shape[1] - 1)]
    m = (ob & (colidx >= 6) & (colidx <= F["open"].shape[1] - 31)
            & np.isfinite(F["to60"]) & (F["to60"] >= cfg["liq_min"])
            & (ecol < F["open"].shape[1]) & np.isfinite(e) & (e > 0))
    if drange is not None:
        m = m & (np.arange(nd)[:, None] >= drange[0]) & (np.arange(nd)[:, None] < drange[1])
    return m


def candidate_table(mkt, drange=None):
    G, OBSm, meta = build_grid(mkt)
    nd, W, ns, ts = meta["nd"], meta["W"], meta["ns"], meta["trade_col"]
    colidx = np.arange(W)[None, :]
    t0 = time.time()
    cnt = np.zeros(ns, np.int64)
    for si in range(ns):
        F, P = symbol_features(G, OBSm, si, meta)
        cnt[si] = int(_cand_mask(mkt, F, P["ob"], colidx, nd, ts, drange).sum())
    total = int(cnt.sum())
    print(f"[{mkt}] candidates {total:,} · {time.time()-t0:.1f}s", flush=True)
    off = np.concatenate([[0], np.cumsum(cnt)])
    T = {k: np.zeros(total, np.float32) for k in COLS}
    for k in ("sym", "col"):
        T[k] = np.zeros(total, np.int32)
    T["day"] = np.zeros(total, np.int16)
    T["smin"] = np.zeros(total, np.int16)
    T["sr"] = np.zeros(total, np.int16)
    for si in range(ns):
        if cnt[si] == 0:
            continue
        F, P = symbol_features(G, OBSm, si, meta)
        h, l, c, o, ob = P["h"], P["l"], P["c"], P["o"], P["ob"]
        m = _cand_mask(mkt, F, ob, colidx, nd, ts, drange)
        ii, jj = np.nonzero(m)
        a, b = off[si], off[si] + len(ii)
        T["sym"][a:b] = si
        T["col"][a:b] = ii * W + jj
        T["day"][a:b] = ii
        T["smin"][a:b] = jj
        T["sr"][a:b] = jj - ts
        T["E"][a:b] = o[ii, jj + D_ENTRY]
        for k in FEATS + FLAGS:
            T[k][a:b] = F[k][ii, jj]
        for hh in FWD_H:
            ok = (jj + D_ENTRY + hh) < W
            jd = np.minimum(jj + D_ENTRY, W - 1)
            T[f"fmax{hh}"][a:b] = np.where(ok, fwd_max(h, hh)[ii, jd], np.nan)
            T[f"fmin{hh}"][a:b] = np.where(ok, fwd_min(l, hh)[ii, jd], np.nan)
        for hh in CLS_H:
            ok = (jj + D_ENTRY + hh) < W
            T[f"cls{hh}"][a:b] = np.where(ok, c[ii, np.minimum(jj + D_ENTRY + hh, W - 1)], np.nan)
        if si % 800 == 0:
            print(f"[{mkt}] fill {si}/{ns} {time.time()-t0:.0f}s", flush=True)
    print(f"[{mkt}] table ready {time.time()-t0:.1f}s", flush=True)
    return T, meta


# ── market context ─────────────────────────────────────────────────────────
def add_market(T, meta, mkt):
    ncol = meta["nd"] * meta["W"]
    col = T["col"]
    liq = np.isfinite(T["to60"]) & (T["to60"] >= MARKETS[mkt]["mkt_liq"])
    cL = col[liq]
    for src, dst in (("ret60", "m_ret60"), ("ret30", "m_ret30"), ("ret15", "m_ret15")):
        v = T[src][liq].astype(np.float64)
        ok = np.isfinite(v)
        cc, vv = cL[ok], v[ok]
        order = np.argsort(cc, kind="stable")
        cc, vv = cc[order], vv[order]
        bnd = np.searchsorted(cc, np.arange(ncol + 1))
        cnt = np.diff(bnd)
        med = np.full(ncol, np.nan, np.float32)
        br = np.full(ncol, np.nan, np.float32)
        nz = cnt > 0
        med[nz] = vv[bnd[:-1][nz] + cnt[nz] // 2]
        csum = np.concatenate([[0], np.cumsum((vv > 0).astype(np.int64))])
        br[nz] = (csum[bnd[1:][nz]] - csum[bnd[:-1][nz]]) / cnt[nz]
        T[dst] = med[col]
        if dst == "m_ret60":
            T["breadth60"] = br[col]
        elif dst == "m_ret30":
            T["breadth30"] = br[col]
    T["rs60"] = T["ret60"] - T["m_ret60"]
    T["rs30"] = T["ret30"] - T["m_ret30"]
    T["rs15"] = T["ret15"] - T["m_ret15"]
    return T


# ── rules ──────────────────────────────────────────────────────────────────
OVERLAYS = {
    "md": ("시장약세(중앙60분≤−0.3%)", lambda F: F["m_ret60"] <= -0.3),
    "mu": ("시장강세(중앙60분≥+0.1%)", lambda F: F["m_ret60"] >= 0.1),
    "bd": ("시장폭붕괴(상승비율≤0.35)", lambda F: F["breadth60"] <= 0.35),
}


def build_rules(T, mkt):
    # NaN은 비교에서 자동으로 False가 되므로 그대로 둔다(센티넬 치환 금지: 과거 버그)
    F = {k: v.astype(np.float64) for k, v in T.items() if v.dtype.kind == "f"}
    sr = T["sr"].astype(np.int32)
    sm = T["smin"].astype(np.int32)
    is_us = mkt == "US"
    R = []

    def add(fam, name, cond, ov=None):
        cond = cond if cond.dtype == bool else cond.astype(bool)
        R.append(dict(fam=fam, name=name, mask=cond, ov=ov))

    def ext(level):
        return (F["close"] / F[level] - 1) * 100

    # A. ORB
    add("A", "ORB 시초15분 고점 돌파(15~120분, 확장≤3%)",
        (T["f_or15b"] > 0) & (sr >= 15) & (sr <= 120) & (ext("or_high15") <= 3.0))
    add("A", "ORB 시초30분 고점 돌파(30~150분, 확장≤3%)",
        (T["f_or30b"] > 0) & (sr >= 30) & (sr <= 150) & (ext("or_high30") <= 3.0))
    add("A", "ORB 시초60분 고점 돌파(60~180분, 확장≤3%)",
        (T["f_or60b"] > 0) & (sr >= 60) & (sr <= 180) & (ext("or_high60") <= 3.0))
    add("A", "ORB 시초15분 돌파+거래대금(accel15≥1.5, barvol≥1.2)",
        (T["f_or15b"] > 0) & (F["accel15"] >= 1.5) & (F["barvol"] >= 1.2) & (sr <= 120))
    add("A", "ORB 시초30분 돌파+거래대금 3배(accel15≥3)",
        (T["f_or30b"] > 0) & (F["accel15"] >= 3.0) & (sr <= 150))
    add("A", "ORB 시초30분 돌파 후 리테스트(고점+0.3% 이내, 양봉)",
        (F["close"] > F["or_high30"]) & (ext("or_high30") <= 0.3)
        & (sr >= 35) & (sr <= 150) & (F["close"] > F["open"]))
    add("A", "ORB 시초60분 고점 −0.5~+0.5% 근접+거래대금",
        (ext("or_high60") >= -0.5) & (ext("or_high60") <= 0.5)
        & (F["accel15"] >= 1.5) & (sr >= 60) & (sr <= 180))
    add("A", "ORB 시초5분 고점 돌파(5~60분)",
        (T["f_or15b"] > 0) & (sr >= 5) & (sr <= 60))
    add("A", "ORB 시초30분 돌파+60분 신고가 동시",
        (T["f_or30b"] > 0) & (T["f_hi30b"] > 0) & (sr <= 150))
    if is_us:
        add("A", "프리장 ORB(04:00~04:15 고점 돌파, ~05:30)",
            (T["f_orp15b"] > 0) & (sm >= 15) & (sm <= 90))
        add("A", "프리장 ORB(04:00~04:30 고점 돌파)+거래대금",
            (T["f_orp30b"] > 0) & (F["accel15"] >= 1.5) & (sm >= 30) & (sm <= 120))

    # B. VWAP
    add("B", "VWAP 상향 돌파(전봉 아래→위)", (T["f_vwap_x"] > 0) & (sr >= 10))
    add("B", "VWAP 상향 돌파+기울기≥0", (T["f_vwap_xs"] > 0) & (sr >= 10))
    add("B", "VWAP 위 눌림(이탈 0~0.4%)+양봉",
        (F["close"] > F["vwap"]) & (F["vwap_dev"] >= 0) & (F["vwap_dev"] <= 0.4)
        & (F["close"] > F["open"]) & (sr >= 20))
    add("B", "VWAP 위 눌림+거래대금(accel15≥1.5)",
        (F["close"] > F["vwap"]) & (F["vwap_dev"] <= 0.6) & (F["close"] > F["open"])
        & (F["accel15"] >= 1.5) & (sr >= 20))
    add("B", "VWAP 30분 아래→위 회복", (T["f_vwap_x30"] > 0) & (sr >= 35))
    add("B", "VWAP 위 추세 지속(dev≥0.5, slope≥0.05, ret15≥0.5)",
        (F["vwap_dev"] >= 0.5) & (F["vwap_slope"] >= 0.05) & (F["ret15"] >= 0.5) & (sr >= 20))
    add("B", "VWAP 상향 돌파+거래대금 3배",
        (T["f_vwap_x"] > 0) & (F["accel15"] >= 3.0) & (sr >= 10))
    add("B", "VWAP 아래 이탈 심화(dev≤−1)+반등 양봉",
        (F["vwap_dev"] <= -1.0) & (F["close"] > F["open"]) & (F["ret5"] >= 0.2))

    # C. Capitulation
    add("C", "급락 −2%(ret30)+양봉 전환", (F["ret30"] <= -2.0) & (F["close"] > F["open"]))
    add("C", "급락 −3%(ret30)+양봉 전환", (F["ret30"] <= -3.0) & (F["close"] > F["open"]))
    add("C", "급락 −4%(ret30)+양봉 전환", (F["ret30"] <= -4.0) & (F["close"] > F["open"]))
    add("C", "급락 −3%+거래대금 2배+양봉",
        (F["ret30"] <= -3.0) & (F["accel15"] >= 2.0) & (F["close"] > F["open"]))
    add("C", "급락 −3%(ret60)+거래대금 2배+양봉",
        (F["ret60"] <= -3.0) & (F["accel15"] >= 2.0) & (F["close"] > F["open"]))
    add("C", "아래꼬리 반전(아래꼬리≥0.8%, ret15≤−1.5, 종가 상단40%)",
        (F["lower_wick"] >= 0.8) & (F["ret15"] <= -1.5) & (F["intraday_pos"] >= 0.6))
    add("C", "시장 급락 동반 낙폭과대(breadth60≤0.25, ret30≤−2, 양봉)",
        (F["breadth60"] <= 0.25) & (F["ret30"] <= -2.0) & (F["close"] > F["open"]))
    add("C", "급락 후 첫 반등(ret5≥0.3, ret15≤−1.5, 양봉)",
        (F["ret5"] >= 0.3) & (F["ret15"] <= -1.5) & (F["close"] > F["open"]))
    add("C", "급락 −2%(ret60)+저거래대금 소형(≤1억, 2세대 후보 재현)",
        (F["ret60"] <= -2.0) & (T["to60"] <= 1.0e8))
    add("C", "급락 −3%(ret60)+저거래대금 소형(≤1억)",
        (F["ret60"] <= -3.0) & (T["to60"] <= 1.0e8))

    # D. Relative strength
    add("D", "RS60≥2%p+거래대금 1.5배", (T["rs60"] >= 2.0) & (F["accel15"] >= 1.5))
    add("D", "RS60≥3%p+ret60≥1+고가권",
        (T["rs60"] >= 3.0) & (F["ret60"] >= 1.0) & (F["intraday_pos"] >= 0.6))
    add("D", "RS30≥2%p+양봉+거래대금 3배",
        (T["rs30"] >= 2.0) & (F["close"] > F["open"]) & (F["accel15"] >= 3.0))
    add("D", "RS60≥2%p+60분 신고가", (T["rs60"] >= 2.0) & (F["dd_hi60"] >= -0.1))
    add("D", "시장하락 속 강세(breadth60≤0.4, ret60≥1, RS≥2)",
        (F["breadth60"] <= 0.4) & (F["ret60"] >= 1.0) & (T["rs60"] >= 2.0))
    add("D", "RS60≥2%p+VWAP 위+거래대금",
        (T["rs60"] >= 2.0) & (F["vwap_dev"] >= 0.3) & (F["accel15"] >= 1.5))

    # E. Squeeze
    add("E", "스퀴즈(≤0.6)+30분 신고가+거래대금 1.5배",
        (F["squeeze"] <= 0.6) & (T["f_hi30b"] > 0) & (F["accel15"] >= 1.5))
    add("E", "스퀴즈(≤0.5)+30분 신고가+거래대금 3배",
        (F["squeeze"] <= 0.5) & (T["f_hi30b"] > 0) & (F["accel15"] >= 3.0))
    add("E", "ATR 압축(atr60/rng60≤0.5)+30분 신고가",
        (F["atr60"] / np.maximum(F["rng60"], 0.02) <= 0.5) & (T["f_hi30b"] > 0))
    add("E", "스퀴즈+당일 고점 돌파(확장≤0.05%)+거래대금",
        (F["squeeze"] <= 0.6) & (F["dd_hi_day"] >= -0.05) & (F["accel15"] >= 1.5))
    add("E", "스퀴즈+VWAP 상향 돌파", (F["squeeze"] <= 0.7) & (T["f_vwap_x"] > 0))

    # F. 확장
    add("F", "전일고가 돌파(확장≤3%, ret30≥0)",
        (T["f_pdhb"] > 0) & (ext("pdh") <= 3.0) & (F["ret30"] >= 0))
    add("F", "갭업 지속(gap≥2, 시가 위, 양봉)",
        (F["gap"] >= 2.0) & (F["close"] > F["day_open"]) & (F["close"] > F["open"]))
    add("F", "장초 강세 지속(ret_open≥2, VWAP 위, 90분 이내)",
        (F["ret_open"] >= 2.0) & (F["close"] > F["vwap"]) & (sr <= 90) & (sr >= 10))
    add("F", "장중 저점 매수(intraday_pos≤0.15, ret60≤−1.5)",
        (F["intraday_pos"] <= 0.15) & (F["ret60"] <= -1.5))
    add("F", "눌림 후 재돌파(60분 신고가 −1~0%, ret5≥0.3, 거래대금)",
        (F["dd_hi60"] >= -1.0) & (F["dd_hi60"] <= 0.0) & (F["ret5"] >= 0.3)
        & (F["accel15"] >= 1.2))
    add("F", "갭다운 되돌림(gap≤−2, 시가 위 회복, 양봉)",
        (F["gap"] <= -2.0) & (F["close"] > F["day_open"]) & (F["close"] > F["open"]))
    add("F", "장중 신저가 후 반등(intraday_pos≤0.25, ret30≥0.2, 양봉)",
        (F["intraday_pos"] <= 0.25) & (F["ret30"] >= 0.2) & (F["close"] > F["open"]))

    # 시장방향 오버레이 (기본 규칙 × 3)
    for r in list(R):
        for code, (label, fn) in OVERLAYS.items():
            R.append(dict(fam=r["fam"], name=f"{r['name']} · {label}",
                          mask=r["mask"] & fn(F), ov=code))
    return R


# ── policies / stats (버킷 단위 스트리밍 집계: 일자 청크로 메모리 절약) ──────
def net_for(T, pol, cost, idx):
    E = T["E"][idx].astype(np.float64)
    if pol["kind"] == "fix":
        return (T[f"cls{pol['h']}"][idx].astype(np.float64) / E - 1.0) * 100.0
    tp, sl, h_ = pol["tp"], pol["sl"], pol["h"]
    fmx = T[f"fmax{h_}"][idx].astype(np.float64)
    fmn = T[f"fmin{h_}"][idx].astype(np.float64)
    cl = T[f"cls{h_}"][idx].astype(np.float64)
    net = (cl / E - 1.0) * 100.0
    rmax_ = (fmx / E - 1.0) * 100.0
    rmin_ = (fmn / E - 1.0) * 100.0
    bad = ~np.isfinite(fmx) | ~np.isfinite(fmn) | ~np.isfinite(cl) | ~np.isfinite(E)
    hit_sl = rmin_ <= sl
    hit_tp = rmax_ >= tp
    net = np.where(hit_sl, float(sl), net)
    net = np.where(~hit_sl & hit_tp, float(tp), net)
    net[bad] = np.nan
    return net


def add_bucket(agg, key, net, T, cost, extra=None, sel=None):
    m = np.isfinite(net)
    if not m.any():
        return
    x = net[m] - cost
    base = np.arange(len(net)) if sel is None else np.asarray(sel)
    idx = base[m]                      # 원본 표의 행 번호로 되돌린다
    day = T["day"][idx].astype(np.int64)
    bk = day * 100 + (T["smin"][idx].astype(np.int64) // 30)
    ub, inv = np.unique(bk, return_inverse=True)
    d = agg.setdefault(key, dict(cnt=np.zeros(0), sum=np.zeros(0), sq=np.zeros(0),
                                npos=np.zeros(0), pos=np.zeros(0), neg=np.zeros(0),
                                abstot=0.0, syms=set(), keys=np.zeros(0, np.int64), ov=None,
                                fam=None, name=None, sig=0))
    if d["ov"] is None and extra:
        d["ov"] = extra.get("ov")
        d["fam"] = extra.get("fam")
        d["name"] = extra.get("name")
        d["sig"] = extra.get("sig", 0)
    d["syms"].update(np.unique(T["sym"][idx]).tolist())
    d["abstot"] += float(np.abs(x).sum())
    new_keys = ub[~np.isin(ub, d["keys"])]
    if len(new_keys):
        k = np.concatenate([d["keys"], new_keys])
        order = np.argsort(k)
        pad = len(new_keys)
        for f in ("cnt", "sum", "sq", "npos", "pos", "neg"):
            d[f] = np.concatenate([d[f], np.zeros(pad)])[order]
        d["keys"] = k[order]
    # 기존 버킷에 누적
    pos_map = {int(k): i for i, k in enumerate(d["keys"])}
    cnt = np.bincount(inv, minlength=len(ub))
    ssum = np.bincount(inv, weights=x, minlength=len(ub))
    ssq = np.bincount(inv, weights=x * x, minlength=len(ub))
    npos = np.bincount(inv, weights=(x > 0).astype(float), minlength=len(ub))
    psum = np.bincount(inv, weights=np.where(x > 0, x, 0.0), minlength=len(ub))
    nsum = np.bincount(inv, weights=np.where(x < 0, x, 0.0), minlength=len(ub))
    rows = np.array([pos_map[int(k)] for k in ub])
    d["cnt"][rows] += cnt
    d["sum"][rows] += ssum
    d["sq"][rows] += ssq
    d["npos"][rows] += npos
    d["pos"][rows] += psum
    d["neg"][rows] += nsum


def finish(d, split, nd):
    """버킷 집계 → 통계 사전(is_/oos/all_)"""
    if d is None or len(d["cnt"]) == 0:
        return None
    day = d["keys"] // 100
    out = {}
    for tag, m in (("all_", np.ones(len(day), bool)), ("is_", day < split), ("oos", day >= split)):
        cnt, ssum, ssq = d["cnt"][m], d["sum"][m], d["sq"][m]
        n = cnt.sum()
        if n <= 0:
            out[tag] = None
            continue
        mean = ssum.sum() / n
        var = max((ssq.sum() - n * mean * mean) / (n - 1), 0.0) if n > 1 else 0.0
        sd = np.sqrt(var)
        bm = ssum / np.maximum(cnt, 1)
        sdb = bm.std(ddof=1) if len(bm) > 1 else 0.0
        tb = float(bm.mean() / (sdb / np.sqrt(len(bm)))) if len(bm) > 2 and sdb > 0 else None
        pos, neg = float(d["pos"][m].sum()), float(-d["neg"][m].sum())
        tot = d["abstot"]
        by_day, n_day, day_sum = {}, {}, {}
        for dd in np.unique(day[m]):
            sel = day == dd
            s_ = float(d["sum"][sel].sum())
            c_ = float(d["cnt"][sel].sum())
            by_day[str(int(dd))] = round(s_ / c_, 3)
            n_day[str(int(dd))] = int(c_)
            day_sum[str(int(dd))] = s_
        conc = max((abs(v) / tot for v in day_sum.values()), default=None) if tot > 0 else None
        out[tag] = dict(n=int(n), win=round(float(d["npos"][m].sum() / n), 4),
                        ev=round(float(mean), 4),
                        med=None,
                        t=round(float(mean / (sd / np.sqrt(n))), 2) if sd > 0 else None,
                        pf=round(pos / neg, 2) if neg > 0 else None,
                        n_sym=len(d["syms"]), n_days=int(len(np.unique(day[m]))),
                        n_buckets=int(m.sum()), ev_bucket=round(float(bm.mean()), 4),
                        t_bucket=round(tb, 2) if tb else None,
                        max_day_share=round(conc, 3) if conc is not None else None,
                        by_day=by_day, by_day_n=n_day)
    return out


def cooldown_idx(mask, T, gap=COOLDOWN, W=None):
    """종목 30분 쿨다운 — **세션 경계에서 리셋**한다.

    2026-11-20 P0-5: col 은 day*W+smin 이라, 세션을 넘는 30분 쿨다운이 붙어 있었다
    (전일 마지막 30분 신호가 다음날 첫 30분 신호를 지웠다). 세션 기준을 고정하면
    일괄 실행과 세션 분할 실행의 집계가 같은 정의를 쓴다(정합성 검증의 전제).
    """
    idx = np.flatnonzero(mask)
    if len(idx) == 0:
        return idx
    sym = T["sym"][idx]
    col = T["col"][idx]
    if W is None:
        W = int(col.max()) + 1
    day = col // W
    order = np.lexsort((col, sym, day))
    idx, sym, col, day = idx[order], sym[order], col[order], day[order]
    keep = np.ones(len(idx), bool)
    last = {}
    for j in range(len(idx)):
        key = (int(sym[j]), int(day[j]))
        lk = last.get(key, -10 ** 9)
        if int(col[j]) - lk >= gap:
            last[key] = int(col[j])
        else:
            keep[j] = False
    return idx[keep]


def accumulate(agg, T, mkt, cost, W=None):
    b_idx = cooldown_idx(np.ones(len(T["sym"]), bool), T, W=W)
    for pk, pol in POLICY.items():
        add_bucket(agg, ("BASE", "BASE", pk), net_for(T, pol, cost, b_idx), T, cost,
                   extra=dict(ov="BASE", fam="BASE", name="기준선(모든 유동 후보)", sig=len(b_idx)),
                   sel=b_idx)
    for r in build_rules(T, mkt):
        idx = cooldown_idx(r["mask"], T, W=W)
        if len(idx) == 0:
            continue
        for pk, pol in POLICY.items():
            add_bucket(agg, (r["fam"], r["name"], pk), net_for(T, pol, cost, idx), T, cost,
                       extra=dict(ov=r["ov"], fam=r["fam"], name=r["name"], sig=int(r["mask"].sum())),
                       sel=idx)


def finalize(agg, meta, mkt, split):
    cost = MARKETS[mkt]["cost"]
    out = dict(market=mkt, meta={k: meta[k] for k in ("days", "W", "nd", "ns", "trade_col")},
               cost=cost, split=split, liq_min=MARKETS[mkt]["liq_min"],
               is_days=meta["days"][:split], oos_days=meta["days"][split:],
               n_candidates=agg.get("_n_candidates", 0), baseline={}, rules=[])
    for key, d in agg.items():
        if not isinstance(key, tuple) or len(key) != 3:
            continue
        fam, name, pk = key
        st = finish(d, split, meta["nd"])
        if st is None:
            continue
        if fam == "BASE":
            out["baseline"][pk] = st
        else:
            hit = next((r for r in out["rules"] if r["name"] == name), None)
            if hit is None:
                hit = dict(fam=fam, name=name, ov=d["ov"], n_signal=d["sig"], res={})
                out["rules"].append(hit)
            hit["res"][pk] = st
    # 기준선 대비 초과(α)
    for r in out["rules"]:
        for pk, st in r["res"].items():
            b = out["baseline"].get(pk)
            if not b:
                continue
            for tag in ("is_", "oos", "all_"):
                if st[tag] and b[tag]:
                    st[tag]["alpha"] = round(st[tag]["ev"] - b[tag]["ev"], 4)
                    st[tag]["day_alpha"] = {d: round(st[tag]["by_day"][d] - b[tag]["by_day"].get(d, 0), 3)
                                            for d in st[tag]["by_day"]}
    return out


# ── 오버나이트/1일 보유 (일봉 집계) ─────────────────────────────────────────
def daily_tables(mkt):
    G, OBSm, meta = build_grid(mkt)
    ns, nd, W, ts = meta["ns"], meta["nd"], meta["W"], meta["trade_col"]
    keys = ("c", "o", "h", "l", "to", "pos", "up", "gap", "dret", "r5", "to_ratio", "hi20")
    D = {k: np.full((ns, nd), np.nan, np.float32) for k in keys}
    for si in range(ns):
        ob = np.asarray(OBSm[si], bool)
        c = np.asarray(G[3, si], np.float32)
        o = np.asarray(G[0, si], np.float32)
        h = np.asarray(G[1, si], np.float32)
        l = np.asarray(G[2, si], np.float32)
        v = np.asarray(G[4, si], np.float32)
        cnt = ob.sum(axis=1)
        last = W - 1 - np.argmax(ob[:, ::-1], axis=1)
        ok = cnt >= 30
        rr = np.arange(nd)
        cl = c[rr, last]
        op = np.where(ob, o, np.nan)
        first = np.argmax(ob, axis=1)
        dopen = o[rr, first]
        hi = np.where(ob, h, np.nan)
        lo = np.where(ob, l, np.nan)
        dhi = np.nanmax(np.where(ob, h, np.nan), axis=1)
        dlo = np.nanmin(np.where(ob, l, np.nan), axis=1)
        to = np.nansum(np.where(ob, c * v, 0), axis=1)
        for k, arr in (("c", cl), ("o", dopen), ("h", dhi), ("l", dlo), ("to", to)):
            D[k][si] = np.where(ok, arr, np.nan)
        D["pos"][si] = np.where(ok, (cl - dlo) / np.maximum(dhi - dlo, 1e-9), np.nan)
        D["up"][si] = np.where(ok, (cl > dopen).astype(np.float32), np.nan)
        D["dret"][si] = np.where(ok, (cl / dopen - 1) * 100, np.nan)
    with np.errstate(invalid="ignore", divide="ignore"):
        D["gap"] = (D["o"][:, 1:] / D["c"][:, :-1] - 1) * 100
        D["gap"] = np.concatenate([np.full((ns, 1), np.nan, np.float32), D["gap"]], axis=1)
        c = D["c"]
        lag5 = np.full_like(c, np.nan)
        if nd > 5:
            lag5[:, 5:] = c[:, :-5]
        D["r5"] = (c / lag5 - 1) * 100
        lag20 = np.full_like(D["to"], np.nan)
        if nd > 20:
            lag20[:, 20:] = D["to"][:, :-20]
        D["to_ratio"] = D["to"] / np.maximum(lag20, 1)
        prevmax = np.full_like(c, -np.inf)
        for k in range(1, 21):
            sh = np.full_like(c, -np.inf)
            if nd > k:
                sh[:, k:] = np.nan_to_num(c[:, :-k], nan=-np.inf)
            prevmax = np.maximum(prevmax, sh)
        prevmax[~np.isfinite(prevmax)] = np.nan
        D["hi20"] = (c / prevmax - 1) * 100
    return D, meta


def overnight_eval(mkt):
    D, meta = daily_tables(mkt)
    ns, nd = meta["ns"], meta["nd"]
    split = max(1, int(round(nd * 0.6)))
    cost = MARKETS[mkt]["cost"]
    rules = [
        ("O1 급락일 다음날(전일 −5%↓ & 종가 양봉)", (D["dret"] <= -5) & (D["up"] > 0)),
        ("O2 급락일 저가권 마감(전일 −3%↓ & pos≤0.3)", (D["dret"] <= -3) & (D["pos"] <= 0.3)),
        ("O3 급등일 고가권 마감(전일 +5%↑ & pos≥0.7)", (D["dret"] >= 5) & (D["pos"] >= 0.7)),
        ("O4 3일 누적 급락(r5≤−8%) & 당일 양봉", (D["r5"] <= -8) & (D["up"] > 0)),
        ("O5 신고가 돌파(20일 고점 +0~3%)", (D["hi20"] >= 0) & (D["hi20"] <= 3)),
        ("O6 갭다운 −2%↓ & 종가 반등 양봉", (D["gap"] <= -2) & (D["up"] > 0)),
        ("O7 거래대금 3배 & 상승(+3%↑)", (D["to_ratio"] >= 3) & (D["dret"] >= 3)),
        ("O8 거래대금 3배 & 하락(−3%↓) & 양봉", (D["to_ratio"] >= 3) & (D["dret"] <= -3) & (D["up"] > 0)),
    ]
    out = []
    for name, cond in rules:
        row = dict(name=name, res={})
        for hold in (1, 2, 3):
            e = D["c"][:, :nd - hold]
            x = D["c"][:, hold:]
            m = cond[:, :nd - hold] & np.isfinite(e) & np.isfinite(x)
            net = (x / e - 1) * 100 - cost
            ii, jj = np.nonzero(m)
            vals = net[ii, jj]
            if len(vals) < 30:
                continue
            dd = dict(is_=vals[jj < split], oos=vals[jj >= split])
            rec = {}
            for k, v in dd.items():
                if len(v) < 10:
                    rec[k] = None
                    continue
                sd = v.std(ddof=1)
                rec[k] = dict(n=int(len(v)), win=round(float((v > 0).mean()), 4),
                              ev=round(float(v.mean()), 4), med=round(float(np.median(v)), 4),
                              t=round(float(v.mean() / (sd / np.sqrt(len(v)))), 2) if sd > 0 else None,
                              pf=round(float(v[v > 0].sum() / -v[v < 0].sum()), 2) if (v < 0).any() else None,
                              n_days=int(len(np.unique(jj[jj < split if k == "is_" else jj >= split]))))
            row["res"][f"hold{hold}"] = rec
        out.append(row)
    return dict(market=mkt, cost=cost, split=split, is_days=meta["days"][:split],
                oos_days=meta["days"][split:], rules=out)


# ── P0-5: 세션별 독립 청크 산출물 + 체크포인트/재개 + 원자적 최종 병합 ─────────
#   문제: 7세션을 한 번에 돌리면 280초를 넘겨 아무 산출물도 남기지 못했다(6/7 로 끝난 회차도
#         최종 JSON 처럼 보였다). 이제 세션 하나가 하나의 청크 산출물(npz + manifest)이고,
#         재실행은 이미 있는 청크를 건너뛴다. 최종 JSON 은 **모든 세션이 같은 실험 ID 로
#         완료된 경우에만** 원자적으로 교체된다(부분 결과로 최종 성적을 덮지 않는다).
CHUNK_ROOT = Path(os.environ.get("LAB_CHUNK_ROOT") or (ROOT / "research" / "lab_chunks"))
KST = timezone(timedelta(hours=9))

try:
    import lab_protocol
except Exception:                                   # pragma: no cover
    lab_protocol = None


def code_sha():
    h = hashlib.sha1()
    h.update(Path(__file__).read_bytes())
    return h.hexdigest()[:16]


def feature_version():
    """특징·규칙·비용 정의가 바뀌면 청크를 재사용하지 않도록 하는 식별자."""
    blob = json.dumps(dict(FEATS=FEATS, FLAGS=FLAGS, POLICY=POLICY, FWD_H=FWD_H,
                           CLS_H=CLS_H, D_ENTRY=D_ENTRY, COOLDOWN=COOLDOWN,
                           code=code_sha()), sort_keys=True)
    return hashlib.sha1(blob.encode()).hexdigest()[:16]


def cutoff_of(mkt, meta):
    """data_cutoff — 그 시장 그리드의 마지막 세션(일)과 시장 설정을 함께 고정한다."""
    days = meta["days"]
    d = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(days=int(days[-1]))
    return d.strftime("%Y-%m-%d")


def session_basis(mkt, meta):
    cfg = MARKETS[mkt]
    return dict(W=meta["W"], trade_col=meta["trade_col"], tz_off=cfg["tz_off"],
                min_day_frac=cfg["min_day_frac"], cost=cfg["cost"],
                liq_min=cfg["liq_min"], mkt_liq=cfg["mkt_liq"], base_col=cfg["base_col"])


def experiment_id(mkt, meta):
    return "lab_%s_%s_%s" % (mkt, cutoff_of(mkt, meta).replace("-", ""), feature_version()[:8])


def _chunk_dir(mkt, eid):
    d = CHUNK_ROOT / mkt / eid
    d.mkdir(parents=True, exist_ok=True)
    return d


def _chunk_path(mkt, eid, i, day):
    return _chunk_dir(mkt, eid) / ("sess_%02d_%d.npz" % (i, day))


def save_agg(path, agg, meta_extra):
    """agg(버킷 집계) → npz 한 파일. 키·버킷 정의를 meta 에 함께 넣는다."""
    payload, buckets = {}, {}
    n = 0
    for key, d in agg.items():
        if not isinstance(key, tuple) or len(key) != 3:
            continue
        p = "b%04d" % n
        payload[p + "_cnt"] = d["cnt"]
        payload[p + "_sum"] = d["sum"]
        payload[p + "_sq"] = d["sq"]
        payload[p + "_npos"] = d["npos"]
        payload[p + "_pos"] = d["pos"]
        payload[p + "_neg"] = d["neg"]
        payload[p + "_keys"] = d["keys"]
        buckets[p] = dict(key=list(key), ov=d.get("ov"), fam=d.get("fam"), name=d.get("name"),
                          sig=int(d.get("sig") or 0), abstot=float(d.get("abstot") or 0.0),
                          syms=sorted(int(x) for x in d.get("syms") or []))
        n += 1
    payload["_meta"] = np.array(json.dumps(dict(buckets=buckets, **meta_extra), ensure_ascii=False))
    tmp = Path(str(path) + ".tmp.npz")
    np.savez_compressed(tmp, **payload)
    os.replace(tmp, path)
    return path


def _merge_into(agg, key, d_src, extra):
    """버킷 하나를 agg 에 병합(키 정렬·누적). add_bucket 과 같은 불변식을 쓴다."""
    cur = agg.get(key)
    if cur is None:
        cur = dict(cnt=np.zeros(0), sum=np.zeros(0), sq=np.zeros(0), npos=np.zeros(0),
                   pos=np.zeros(0), neg=np.zeros(0), abstot=0.0, syms=set(), keys=np.zeros(0, np.int64),
                   ov=extra.get("ov"), fam=extra.get("fam"), name=extra.get("name"),
                   sig=int(extra.get("sig") or 0))
        agg[key] = cur
    if cur.get("ov") is None:
        cur["ov"], cur["fam"], cur["name"] = extra.get("ov"), extra.get("fam"), extra.get("name")
    cur["sig"] = max(int(cur.get("sig") or 0), int(extra.get("sig") or 0))
    cur["abstot"] += float(extra.get("abstot") or 0.0)
    cur["syms"].update(extra.get("syms") or [])
    new_keys = d_src["keys"]
    if len(new_keys) == 0:
        return
    allk = np.concatenate([cur["keys"], new_keys])
    order = np.argsort(allk, kind="stable")
    merged = {f: np.concatenate([cur[f], d_src[f]])[order]
              for f in ("cnt", "sum", "sq", "npos", "pos", "neg")}
    keys_sorted = allk[order]
    if len(np.unique(keys_sorted)) != len(keys_sorted):
        # 같은 버킷 키가 양쪽에 있으면 합산한다(중복 키 제거).
        uk, inv = np.unique(keys_sorted, return_inverse=True)
        packed = {f: np.zeros(len(uk)) for f in merged}
        for f, v in merged.items():
            packed[f] = np.bincount(inv, weights=v, minlength=len(uk))
        cur.update(packed)
        cur["keys"] = uk.astype(np.int64)
    else:
        cur.update(merged)
        cur["keys"] = keys_sorted.astype(np.int64)


def load_agg(path, agg):
    z = np.load(path, allow_pickle=False)
    meta = json.loads(str(z["_meta"]))
    for p, extra in meta["buckets"].items():
        d_src = {f: z[p + "_" + f] for f in ("cnt", "sum", "sq", "npos", "pos", "neg", "keys")}
        _merge_into(agg, tuple(extra["key"]), d_src, extra)
    return meta


def chunk_status(mkt, meta):
    """현재 실험의 세션별 청크 상태(있음/없음) — 재개 지점과 완결성 판정."""
    eid = experiment_id(mkt, meta)
    out = []
    for i, day in enumerate(meta["days"]):
        p = _chunk_path(mkt, eid, i, day)
        man = Path(str(p) + ".json")
        st = {"index": i, "day": int(day), "done": p.exists() and man.exists(),
              "path": str(p.relative_to(ROOT)) if p.exists() else None}
        if st["done"]:
            try:
                st.update(json.loads(man.read_text()))
            except Exception:
                st["done"] = False
        out.append(st)
    return eid, out


def run_session_chunk(mkt, meta, i, eid, W):
    """세션 i 하나를 계산해 청크로 저장한다(부분 실패는 아무것도 남기지 않는다)."""
    day = int(meta["days"][i])
    t0 = time.time()
    T, _m = candidate_table(mkt, (i, i + 1))
    rows = int(len(T["sym"]))
    agg = {}
    if rows:
        T = add_market(T, meta, mkt)
        accumulate(agg, T, mkt, MARKETS[mkt]["cost"], W=W)
    del T
    path = _chunk_path(mkt, eid, i, day)
    man = dict(index=i, day=day, experiment_id=eid, data_cutoff=cutoff_of(mkt, meta),
               feature_version=feature_version(), session_basis=session_basis(mkt, meta),
               n_candidates=rows, seconds=round(time.time() - t0, 1),
               market=mkt, created_at=datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S"))
    save_agg(path, agg, man)
    Path(str(path) + ".json").write_text(json.dumps(man, ensure_ascii=False, indent=1))
    print("[%s] chunk sess=%d day=%d rows=%d buckets=%d %.1fs"
          % (mkt, i, day, rows, len(agg), time.time() - t0), flush=True)
    return man


def run_chunks(mkt, max_seconds=230.0, force=False, grid_budget=None):
    """청크가 없는 세션을 순서대로 계산한다(시간 예산 안에서). 완료 여부를 돌려준다."""
    _, _OBS, meta = build_grid(mkt, budget_s=grid_budget)
    if meta.get("partial"):
        print("[%s] 격자 생성 중(%d/%d) — 이번 회차는 격자만 이어 만든다"
              % (mkt, 0, meta["ns"]), flush=True)
        return {"market": mkt, "experiment_id": None, "sessions": meta["nd"], "done": 0,
                "missing": [], "complete": False, "grid_partial": True,
                "note": "격자 캐시 생성 중 — 다음 회차가 이어서 만든다"}
    eid, status = chunk_status(mkt, meta)
    W = meta["W"]
    t0 = time.time()
    # 세션 1개 예상 소요 — 시장별 실측값(KR 13~16초, US 38초, UP 20초).
    est = float(MARKETS[mkt].get("est_sec") or 25.0)
    times = []
    for st in status:
        if st["done"] and not force:
            continue
        # 다음 세션이 예산을 넘길 것 같으면 시작하지 않는다(회차 중간에 잘려 산출물을 잃지 않게).
        # 84차: 측정된 세션 시간이 있으면 여유 8초를 둬 회차 상한(44초) SIGKILL 을 피한다.
        margin = 8.0 if times else 0.0
        if time.time() - t0 + est + margin > max_seconds:
            break
        man = run_session_chunk(mkt, meta, st["index"], eid, W)
        times.append(float(man.get("seconds") or est))
        est = max(8.0, max(times))       # 가장 느린 세션을 기준으로 다음 회차를 계획한다
    eid, status = chunk_status(mkt, meta)
    done = [s["index"] for s in status if s["done"]]
    print("[%s] chunks %d/%d (eid=%s)" % (mkt, len(done), len(status), eid), flush=True)
    return {"market": mkt, "experiment_id": eid, "data_cutoff": cutoff_of(mkt, meta),
            "sessions": len(status), "done": len(done),
            "missing": [s["day"] for s in status if not s["done"]],
            "complete": len(done) == len(status), "seconds": round(time.time() - t0, 1)}


def finalize_market(mkt, allow_partial=False):
    """모든 청크를 병합해 최종 JSON 을 원자적으로 교체한다(미완결이면 쓰지 않는다).

    2026-11-24 84차 수리: 격자 캐시가 아직 미완결이면 **예산 없는 build_grid 를 부르지 않는다**.
    종전에는 run_chunks 가 격자를 부분 생성하고 돌아온 뒤 여기서 무제한 재생성을 시작해,
    예약 회차의 44초 서브프로세스 상한에 걸려 SIGKILL(rc=-9) 됐다(원인 실측).
    """
    if (LAB / f"{mkt}_grid_progress.json").exists() and not (LAB / f"{mkt}_meta.json").exists():
        msg = {"market": mkt, "experiment_id": None, "complete": False, "grid_partial": True,
               "note": "격자 캐시 미완결 — 이번 회차는 격자만 이어 만들고 최종 JSON 은 쓰지 않는다"}
        print(json.dumps(msg, ensure_ascii=False), flush=True)
        return msg
    G, OBS, meta = build_grid(mkt)
    eid, status = chunk_status(mkt, meta)
    done = [s for s in status if s["done"]]
    if len(done) != len(status) and not allow_partial:
        msg = {"market": mkt, "experiment_id": eid, "complete": False,
               "missing": [s["day"] for s in status if not s["done"]],
               "note": "미완결 세션이 있어 최종 JSON 을 쓰지 않는다(이전 검증본 유지)"}
        print(json.dumps(msg, ensure_ascii=False), flush=True)
        return msg
    t0 = time.time()
    nd = meta["nd"]
    split = max(1, int(round(nd * 0.6)))
    agg, n_cand = {}, 0
    for s in done:
        m = load_agg(Path(ROOT) / s["path"], agg)
        n_cand += int(m.get("n_candidates") or 0)
    agg["_n_candidates"] = n_cand
    out = finalize(agg, meta, mkt, split)
    out["overnight"] = overnight_eval(mkt)
    out["provenance"] = dict(experiment_id=eid, data_cutoff=cutoff_of(mkt, meta),
                             feature_version=feature_version(), code_sha=code_sha(),
                             session_basis=session_basis(mkt, meta),
                             sessions=[{"index": s["index"], "day": s["day"],
                                        "n_candidates": s.get("n_candidates"),
                                        "seconds": s.get("seconds"),
                                        "experiment_id": s.get("experiment_id")}
                                       for s in done],
                             completeness="%d/%d" % (len(done), len(status)),
                             complete=len(done) == len(status),
                             cooldown_scope="session", merge="atomic_chunks",
                             protocol_version=(lab_protocol.PROTOCOL_VERSION
                                               if lab_protocol else "lab_protocol_v2_session_cooldown"))
    out["complete"] = len(done) == len(status)
    p = LAB_OUT_DIR / ("strategy_lab_%s.json" % mkt)
    tmp = Path(str(p) + ".tmp")
    tmp.write_text(json.dumps(out, ensure_ascii=False, indent=1))
    os.replace(tmp, p)
    print("[%s] saved %s · 후보 %d · %d/%d 세션 · %.0fs"
          % (mkt, p.name, n_cand, len(done), len(status), time.time() - t0), flush=True)
    return {"market": mkt, "experiment_id": eid, "complete": out["complete"],
            "sessions": len(done), "n_candidates": n_cand, "path": str(p),
            "data_cutoff": out["provenance"]["data_cutoff"]}


def parity_check(mkt, sessions=(0, 1), tol=2e-3):
    """소규모 동일 패널에서 '일괄 1회' vs '세션별 분할' 집계 정합성.

    같은 세션 집합을 (a) 하나의 테이블로 한 번에 accumulate, (b) 세션별 테이블로 나눠 accumulate
    후 병합 → 규칙·정책별 n/승률/기대값이 같은지 비교한다(부동소수 누적 순서 차이는 허용 오차).
    """
    G, OBS, meta = build_grid(mkt)
    W = meta["W"]
    d0, d1 = sessions
    # (a) 일괄
    agg_a = {}
    T, _ = candidate_table(mkt, (d0, d1))
    if len(T["sym"]):
        T = add_market(T, meta, mkt)
        accumulate(agg_a, T, mkt, MARKETS[mkt]["cost"], W=W)
    rows_all = len(T["sym"])
    del T
    # (b) 분할
    agg_b = {}
    per = []
    for i in range(d0, d1):
        Ti, _ = candidate_table(mkt, (i, i + 1))
        per.append(len(Ti["sym"]))
        if len(Ti["sym"]):
            Ti = add_market(Ti, meta, mkt)
            agg_b_i = {}
            accumulate(agg_b_i, Ti, mkt, MARKETS[mkt]["cost"], W=W)
            for k, v in agg_b_i.items():
                _merge_into(agg_b, k, v, dict(ov=v.get("ov"), fam=v.get("fam"), name=v.get("name"),
                                              sig=v.get("sig"), abstot=v.get("abstot"),
                                              syms=v.get("syms")))
        del Ti
    split = max(1, int(round(meta["nd"] * 0.6)))
    diffs = []
    worst = 0.0
    n_keys = 0
    for k, va in agg_a.items():
        if not isinstance(k, tuple):
            continue
        vb = agg_b.get(k)
        if vb is None:
            diffs.append({"bucket": list(k), "why": "missing_in_split"})
            continue
        for tag, m in (("all_", np.ones(len(va["keys"]), bool)),
                       ("is_", (va["keys"] // 100) < split), ("oos", (va["keys"] // 100) >= split)):
            na, nb = float(va["cnt"][m].sum()), float(vb["cnt"][m].sum())
            n_keys += 1
            if na != nb:
                diffs.append({"bucket": list(k), "tag": tag, "n_batch": na, "n_split": nb})
                continue
            if na <= 0:
                continue
            ea = float(va["sum"][m].sum()) / na
            eb = float(vb["sum"][m].sum()) / nb
            d = abs(ea - eb)
            worst = max(worst, d)
            if d > tol:
                diffs.append({"bucket": list(k), "tag": tag, "ev_batch": round(ea, 6),
                              "ev_split": round(eb, 6), "diff": round(d, 8)})
    out = {"market": mkt, "sessions": [int(meta["days"][i]) for i in range(d0, d1)],
           "rows_batch": rows_all, "rows_split": per, "compared": n_keys,
           "max_ev_diff": round(worst, 8), "tol": tol, "mismatches": diffs[:20],
           "ok": (not diffs) and rows_all == sum(per)}
    print(json.dumps(out, ensure_ascii=False), flush=True)
    return out


def fmt(s):
    if not s:
        return "—"
    a = f"{s['alpha']:+6.2f}" if s.get("alpha") is not None else "  —  "
    tb = s["t_bucket"] if s["t_bucket"] is not None else 0
    t = s["t"] if s["t"] is not None else 0
    return (f"n={s['n']:>5} 승{s['win']*100:>4.1f}% ev{s['ev']:+6.2f} α{a} "
            f"PF{s['pf'] if s['pf'] else 0:>5} t{t:>6} 버킷{s['n_buckets']:>3} tB{tb:>6}")


def passes(v, base):
    """IS·OOS 모두 통과 기준 (사전 고정)"""
    s, o = v["is_"], v["oos"]
    if not s or not o:
        return False, "표본없음"
    why = []
    if s["n"] < 100:
        why.append("IS n<100")
    if s["n_buckets"] < 15:
        why.append("IS 버킷<15")
    if s["ev"] <= 0:
        why.append("IS ev≤0")
    if s.get("alpha", -9) <= 0:
        why.append("IS α≤0")
    if (s["t_bucket"] or 0) < 1.5:
        why.append("IS tB<1.5")
    if o["n"] < 50:
        why.append("OOS n<50")
    if o["n_buckets"] < 8:
        why.append("OOS 버킷<8")
    if o["ev"] <= 0:
        why.append("OOS ev≤0")
    if o.get("alpha", -9) <= 0:
        why.append("OOS α≤0")
    if (o["t_bucket"] or 0) < 1.0:
        why.append("OOS tB<1.0")
    da = o.get("day_alpha") or {}
    dn = o.get("by_day_n") or {}
    valid = [d for d in da if dn.get(d, 0) >= 20]
    if valid:
        good = sum(1 for d in valid if da[d] > 0)
        if good < len(valid):
            why.append(f"OOS 일별 α 양수 {good}/{len(valid)}")
    return (len(why) == 0), ",".join(why)


def report(out):
    print(f"\n=== {out['market']} · 비용 {out['cost']}% · 후보 {out['n_candidates']:,} · "
          f"IS {out['is_days']} / OOS {out['oos_days']}")
    print("-- 기준선(모든 유동 후보 진입)")
    for pk in POLICY:
        b = out["baseline"][pk]
        print(f"  {pk:8s} IS {fmt(b['is_'])} | OOS {fmt(b['oos'])}")
    base_rules = [r for r in out["rules"] if r["ov"] is None]
    for fam in "ABCDEF":
        rr = [r for r in base_rules if r["fam"] == fam]
        if not rr:
            continue
        cands = []
        for r in rr:
            for pk, v in r["res"].items():
                s = v["is_"]
                if s and s["n"] >= 60 and s["n_buckets"] >= 12:
                    cands.append(((s["t_bucket"] or -9), r, pk, v))
        cands.sort(key=lambda z: -z[0])
        print(f"-- 패밀리 {fam}")
        if not cands:
            print("   (IS 표본 부족)")
        for tb, r, pk, v in cands[:2]:
            ok, why = passes(v, None)
            print(f"  {'★' if ok else ' '} {r['name']} [{pk}]")
            print(f"      IS  {fmt(v['is_'])}")
            print(f"      OOS {fmt(v['oos'])}" + (f"   {'PASS' if ok else '◀ '+why}"))
    print("-- 시장방향 오버레이 상위(참고)")
    ovs = []
    for r in out["rules"]:
        if r["ov"] is None:
            continue
        for pk, v in r["res"].items():
            s = v["is_"]
            if s and s["n"] >= 60:
                ovs.append(((s["t_bucket"] or -9), r, pk, v))
    ovs.sort(key=lambda z: -z[0])
    for tb, r, pk, v in ovs[:5]:
        ok, why = passes(v, None)
        print(f"  {r['name']} [{pk}] IS {fmt(v['is_'])} | OOS {fmt(v['oos'])} {'PASS' if ok else '◀ '+why}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--market", default="UP")
    ap.add_argument("--chunk", type=int, default=1, help="한 번에 처리할 세션 수(구 단일 실행 경로)")
    ap.add_argument("--session-chunks", action="store_true",
                    help="세션별 청크 산출물 모드(P0-5). 남은 세션을 예산 안에서 계산·저장")
    ap.add_argument("--finalize", action="store_true",
                    help="청크 병합 → 전 시장 완결 시에만 최종 JSON 원자적 교체")
    ap.add_argument("--max-seconds", type=float, default=230.0,
                    help="한 실행이 청크 계산에 쓰는 상한(초)")
    ap.add_argument("--force", action="store_true", help="기존 청크도 다시 계산")
    ap.add_argument("--grid-seconds", type=float, default=None,
                    help="격자 캐시 생성에 쓸 시간(미완결이면 진행 위치를 남기고 다음 회차 재개)")
    ap.add_argument("--parity", action="store_true",
                    help="일괄 vs 세션분할 집계 정합성 검증(소규모 패널)")
    ap.add_argument("--parity-sessions", default="0:2", help="정합성 검증 세션 범위 d0:d1")
    args = ap.parse_args()
    mkts = list(MARKETS) if args.market == "all" else [args.market]
    if args.parity:
        d0, d1 = (int(x) for x in args.parity_sessions.split(":"))
        res = [parity_check(m, (d0, d1)) for m in mkts]
        print(json.dumps(res, ensure_ascii=False))
        return 0 if all(r["ok"] for r in res) else 1
    if args.session_chunks or args.finalize:
        results = []
        for mkt in mkts:
            grid_partial = False
            if args.session_chunks:
                chunk_res = run_chunks(mkt, args.max_seconds, force=args.force,
                                       grid_budget=args.grid_seconds)
                results.append(chunk_res)
                grid_partial = bool(chunk_res.get("grid_partial"))
            if args.finalize and not grid_partial:
                results.append(finalize_market(mkt))
        print(json.dumps(results, ensure_ascii=False))
        return 0
    for mkt in mkts:
        t0 = time.time()
        meta = json.loads((LAB / f"{mkt}_meta.json").read_text()) if (LAB / f"{mkt}_meta.json").exists() else None
        G, OBSm, meta_ = build_grid(mkt)
        meta = meta_
        nd = meta["nd"]
        split = max(1, int(round(nd * 0.6)))
        agg = {}
        rows = 0
        for d0 in range(0, nd, args.chunk):
            d1 = min(nd, d0 + args.chunk)
            T, _m = candidate_table(mkt, (d0, d1))
            rows += len(T["sym"])
            if len(T["sym"]):
                T = add_market(T, meta, mkt)
                accumulate(agg, T, mkt, MARKETS[mkt]["cost"])
            del T
        agg["_n_candidates"] = rows
        out = finalize(agg, meta, mkt, split)
        report(out)
        ov = overnight_eval(mkt)
        out["overnight"] = ov
        print("-- 오버나이트/1일 보유 (일봉)")
        for r in ov["rules"]:
            for hk, rec in r["res"].items():
                if not rec or not rec.get("is_") or not rec.get("oos"):
                    continue
                a, b = rec["is_"], rec["oos"]
                print(f"  {r['name']} [{hk}] IS n={a['n']:>5} 승{a['win']*100:4.1f}% ev{a['ev']:+6.2f} "
                      f"| OOS n={b['n']:>5} 승{b['win']*100:4.1f}% ev{b['ev']:+6.2f}")
        p = ROOT / "research" / f"strategy_lab_{mkt}.json"
        p.write_text(json.dumps(out, ensure_ascii=False, indent=1))
        print(f"[{mkt}] saved {p} · 후보 {rows:,} · {time.time()-t0:.0f}s")


if __name__ == "__main__":
    main()
