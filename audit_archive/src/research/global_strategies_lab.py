#!/usr/bin/env python3
"""global_strategies_lab.py — 세계 유명 투자기법 2차 전수 대입 (6대 기법)

대상(읽기 전용 mode=ro, 기존 check.sh/state 무변경)
  · research/history_data.db : 일봉 3년 (US 1,394 · KOSPI/KOSDAQ 1,000) + 업비트 1분봉 30일
  · research/kr_alpha.db     : 한국 일봉 + 외인·기관 순매매

기법
  1) LW      Larry Williams 변동성 돌파 (일봉 k=0.4/0.5/0.6 + 업비트 1분봉·60분봉)
  2) ICH     일목균형표 구름대 돌파 (전환9>기준26 & 종가>구름상단 첫 돌파 + 거래량)
  3) DM/CSM  듀얼 모멘텀(Antonacci) · 횡단면 모멘텀(Jegadeesh-Titman)
  4) BB      볼린저 밴드 스퀴즈 돌파(BBW 60일 하위15%) · W형 저점 반전
  5) ELDER   엘더 삼중창(Force Index) · 임펄스 시스템
  6) KRSUP   한국 외인+기관 쌍끌이 3일 양매수 + 돌파/VCP 추세

채점 규칙(전 시장 공통)
  · 신호일 D 종가 확정 → D+1 시가 진입 (일봉 돌파형은 D-1 레인지로 계산한 D일 트리거 레벨, D일 장중 체결)
  · 왕복 비용 차감: 미국 0.10% / 한국 0.41% / 업비트 0.20%
  · 시간분할: 시장 달력 앞 60% = IS, 뒤 40% = OOS
  · 기준선: ① 무조건 동일보유기간 ② 같은 진입일 전 종목 평균(날짜매칭) → 초과수익 α
  · 일관성: 분기 버킷 부호 일관성 + 월별 승률 + 일별 승률

사용: python3 research/global_strategies_lab.py [--markets US,KR,UP,KRSUP] [--out ...] [--quick]
산출: research/global_strategies_results.json
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sqlite3
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
from numpy.lib.stride_tricks import sliding_window_view

ROOT = Path(__file__).resolve().parent.parent
DB = Path(os.environ.get("HIST_DB", str(ROOT / "research" / "history_data.db")))
KRDB = Path(os.environ.get("KR_DB", str(ROOT / "research" / "kr_alpha.db")))
KST = timezone(timedelta(hours=9))
COST = {"US": 0.10, "KR": 0.41, "UP": 0.20, "KRSUP": 0.41}
MIN_PRICE = {"US": 1.0, "KR": 1000.0, "KRSUP": 1000.0}
PREF = re.compile(r"\d?우[BC]?$")
LIQ = {"US": 5.0e5, "KR": 3.0e8, "KRSUP": 3.0e8}     # 일 거래대금 하한(달러/원)
NSPLIT = {}                                          # 시장별 액면분할 보정 종목 수


# ───────────────────────── rolling helpers ─────────────────────────
def rmean(a, k):
    n = len(a); out = np.full(n, np.nan)
    if n >= k:
        cs = np.concatenate(([0.0], np.cumsum(a)))
        out[k - 1:] = (cs[k:] - cs[:-k]) / k
    return out


def rstd(a, k):
    n = len(a); out = np.full(n, np.nan)
    if n >= k:
        cs = np.concatenate(([0.0], np.cumsum(a)))
        cs2 = np.concatenate(([0.0], np.cumsum(a * a)))
        s = cs[k:] - cs[:-k]; s2 = cs2[k:] - cs2[:-k]
        out[k - 1:] = np.sqrt(np.maximum(s2 / k - (s / k) ** 2, 0))
    return out


def ema(a, k):
    n = len(a); out = np.full(n, np.nan)
    if n == 0:
        return out
    alpha = 2.0 / (k + 1.0)
    out[0] = a[0]
    for i in range(1, n):
        out[i] = alpha * a[i] + (1 - alpha) * out[i - 1]
    return out


def rmax_incl(a, k):
    n = len(a); out = np.full(n, np.nan)
    if n >= k:
        out[k - 1:] = sliding_window_view(a, k).max(axis=1)
    return out


def rmin_incl(a, k):
    n = len(a); out = np.full(n, np.nan)
    if n >= k:
        out[k - 1:] = sliding_window_view(a, k).min(axis=1)
    return out


def rmax_prev(a, k):
    n = len(a); out = np.full(n, np.nan)
    if n > k:
        out[k:] = sliding_window_view(a, k).max(axis=1)[:n - k]
    return out


def rmin_prev(a, k):
    n = len(a); out = np.full(n, np.nan)
    if n > k:
        out[k:] = sliding_window_view(a, k).min(axis=1)[:n - k]
    return out


def sh(a, k):
    """k>0: k일 전 값"""
    n = len(a); out = np.full(n, np.nan)
    if n > k:
        out[k:] = a[:n - k]
    return out


def rsi(a, k):
    n = len(a); out = np.full(n, np.nan)
    if n <= k:
        return out
    d = np.diff(a)
    up = np.where(d > 0, d, 0.0); dn = np.where(d < 0, -d, 0.0)
    au = rmean(up, k); ad = rmean(dn, k)
    out[1:] = 100.0 - 100.0 / (1.0 + au / np.maximum(ad, 1e-12))
    return out


def atr(o, h, l, c, k=14):
    n = len(c); tr = np.full(n, np.nan)
    if n > 1:
        tr[1:] = np.maximum(h[1:] - l[1:], np.maximum(np.abs(h[1:] - c[:-1]), np.abs(l[1:] - c[:-1])))
        tr[0] = h[0] - l[0]
    return rmean(tr, k)


def pct_rank_last(a, k):
    """최근 k개 중 현재값의 백분위(0~100). 미래정보 없음."""
    n = len(a); out = np.full(n, np.nan)
    if n < k:
        return out
    w = sliding_window_view(a, k)                      # shape (n-k+1, k)
    cur = w[:, -1:]
    out[k - 1:] = (w <= cur).sum(axis=1) / k * 100.0
    return out



# ───────────────────────── 액면분할 보정 ─────────────────────────
def _split_like(x):
    """x = 1+수익률. 단순 분할비(p/q)에 1.2% 이내로 맞으면 분할로 간주."""
    if not np.isfinite(x) or x <= 0:
        return None
    for p in range(2, 13):
        for q in range(1, 13):
            if p == q:
                continue
            v = p / q
            if abs(x / v - 1) < 0.012:
                return v
    return None


def desplit(o, h, l, c, v):
    """미조정 액면분할(역분할 포함) 점프를 0% 수익으로 보정. 반환: 보정 후 배열, 보정 건수"""
    n = len(c)
    if n < 3:
        return o, h, l, c, v, 0
    r1 = np.r_[np.nan, c[1:] / np.maximum(c[:-1], 1e-12) - 1]
    flags = np.zeros(n, bool)
    for t in range(1, n):
        r = r1[t]
        if np.isfinite(r) and abs(r) > 0.33 and _split_like(1 + r) is not None:
            flags[t] = True
    k = int(flags.sum())
    if k == 0:
        return o, h, l, c, v, 0
    adj = np.ones(n)
    cum = 1.0
    for t in range(n - 1, 0, -1):
        adj[t] = cum
        if flags[t]:
            cum *= (1 + r1[t])
    adj[0] = cum
    return o * adj, h * adj, l * adj, c * adj, v, k


# ───────────────────────── 데이터 로딩 ─────────────────────────
def load_daily(mkt):
    """history_data.db 일봉 → {sym: dict(o,h,l,c,v,di,name)} · DATES(문자열 리스트)"""
    conn = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    where = "'US'" if mkt == "US" else "'KOSPI','KOSDAQ'"
    dates = [r[0] for r in conn.execute(
        f"SELECT DISTINCT date FROM daily WHERE market IN ({where}) ORDER BY date")]
    dcode = {d: i for i, d in enumerate(dates)}
    q = (f"SELECT symbol, name, date, open, high, low, close, volume FROM daily "
         f"WHERE market IN ({where}) ORDER BY symbol, date")
    raw = defaultdict(lambda: dict(name="", di=[], o=[], h=[], l=[], c=[], v=[]))
    for sym, name, d, o, h, l, c, v in conn.execute(q):
        if None in (o, h, l, c, v):
            continue
        try:
            o, h, l, c, v = float(o), float(h), float(l), float(c), float(v)
        except (TypeError, ValueError):
            continue
        if not all(np.isfinite([o, h, l, c, v])) or o <= 0 or c <= 0:
            continue
        s = raw[sym]; s["name"] = name or sym
        s["di"].append(dcode[d]); s["o"].append(o); s["h"].append(h)
        s["l"].append(l); s["c"].append(c); s["v"].append(v)
    conn.close()
    out = {}
    for sym, s in raw.items():
        n = len(s["c"])
        if n < 60:
            continue
        c = np.array(s["c"], np.float64)
        if np.median(c) < MIN_PRICE[mkt]:
            continue
        if mkt != "US" and PREF.search((s["name"] or "").strip()):
            continue
        o_, h_, l_, c_, v_, nsp = desplit(np.array(s["o"], np.float64), np.array(s["h"], np.float64),
                                          np.array(s["l"], np.float64), c, np.array(s["v"], np.float64))
        if nsp:
            NSPLIT[mkt] = NSPLIT.get(mkt, 0) + 1
        out[sym] = dict(name=s["name"], di=np.array(s["di"], np.int32),
                        o=o_, h=h_, l=l_, c=c_, v=v_, nsplit=nsp)
    return out, dates


def load_kr_alpha(dates_hist=None):
    """kr_alpha.db 일봉 + 수급 → {sym: {...}} · 수급 있는 날짜만 사용"""
    conn = sqlite3.connect(f"file:{KRDB}?mode=ro", uri=True)
    sup_dates = [r[0] for r in conn.execute("SELECT DISTINCT date FROM supply ORDER BY date")]
    if not sup_dates:
        conn.close(); return {}, []
    d0 = sup_dates[0]
    dcode = {d: i for i, d in enumerate(sup_dates)}
    bars = defaultdict(lambda: dict(di=[], o=[], h=[], l=[], c=[], v=[]))
    for sym, d, o, h, l, c, v in conn.execute(
            "SELECT symbol, date, open, high, low, close, volume FROM daily WHERE date>=? "
            "ORDER BY symbol, date", (d0,)):
        if None in (o, h, l, c) or d not in dcode:
            continue
        o, h, l, c = float(o), float(h), float(l), float(c)
        if not all(np.isfinite([o, h, l, c])) or o <= 0 or c <= 0:
            continue
        b = bars[sym]; b["di"].append(dcode[d]); b["o"].append(o); b["h"].append(h)
        b["l"].append(l); b["c"].append(c); b["v"].append(float(v or 0))
    names = {r[0]: (r[1] or r[0]) for r in conn.execute("SELECT symbol,name FROM universe")}
    sup = defaultdict(lambda: dict(di=[], f=[], o_=[], i=[]))
    for sym, d, f, og, iv, cl, vol in conn.execute(
            "SELECT symbol, date, foreign_net, organ_net, indiv_net, close, volume FROM supply"):
        if d not in dcode or f is None or og is None:
            continue
        s = sup[sym]; s["di"].append(dcode[d]); s["f"].append(float(f))
        s["o_"].append(float(og) if og is not None else np.nan); s["i"].append(float(iv or 0))
    conn.close()
    out = {}
    for sym, b in bars.items():
        n = len(b["c"])
        if n < 60:
            continue
        c = np.array(b["c"], np.float64)
        if np.median(c) < MIN_PRICE["KRSUP"]:
            continue
        if PREF.search((names.get(sym) or "").strip()):
            continue
        di = np.array(b["di"], np.int32)
        o_, h_, l_, c_, v_, nsp = desplit(np.array(b["o"], np.float64), np.array(b["h"], np.float64),
                                          np.array(b["l"], np.float64), c, np.array(b["v"], np.float64))
        if nsp:
            NSPLIT["KRSUP"] = NSPLIT.get("KRSUP", 0) + 1
        s = dict(name=names.get(sym, sym), di=di, o=o_, h=h_, l=l_, c=c_, v=v_, nsplit=nsp, sup=None)
        if sym in sup:
            sp = sup[sym]
            sdi = np.array(sp["di"], np.int32)
            # 수급일 → 일봉 인덱스 매핑 (일치하는 날짜만)
            pos = np.searchsorted(di, sdi)
            ok = (pos < n) & (di[np.clip(pos, 0, n - 1)] == sdi)
            if ok.sum() > 20:
                s["sup"] = dict(bar=pos[ok].astype(np.int32),
                                f=np.array(sp["f"], np.float64)[ok],
                                og=np.array(sp["o_"], np.float64)[ok],
                                iv=np.array(sp["i"], np.float64)[ok])
        out[sym] = s
    return out, sup_dates


# ───────────────────────── 피처 ─────────────────────────
def features(s):
    o, h, l, c, v = s["o"], s["h"], s["l"], s["c"], s["v"]
    n = len(c)
    F = {}
    with np.errstate(divide="ignore", invalid="ignore"):
        F["r1"] = np.r_[np.nan, c[1:] / c[:-1] - 1]
        for k in (5, 20, 60, 120, 252):
            F[f"r{k}"] = c / sh(c, k) - 1
        F["sma5"] = rmean(c, 5); F["sma10"] = rmean(c, 10)
        F["sma20"] = rmean(c, 20); F["sma50"] = rmean(c, 50)
        F["sma150"] = rmean(c, 150); F["sma200"] = rmean(c, 200)
        F["sma200_20"] = sh(F["sma200"], 20)
        F["ema13"] = ema(c, 13); F["ema20"] = ema(c, 20)
        F["ema26"] = ema(c, 26); F["ema60"] = ema(c, 60)
        F["ema20_5"] = sh(F["ema20"], 5)
        F["hi20"] = rmax_prev(h, 20); F["hi60"] = rmax_prev(h, 60)
        F["lo10"] = rmin_prev(l, 10); F["lo252"] = rmin_prev(l, 252)
        F["hi252"] = rmax_prev(h, 252)
        F["atr14"] = atr(o, h, l, c, 14)
        F["atrp"] = F["atr14"] / c * 100
        F["rsi2"] = rsi(c, 2); F["rsi14"] = rsi(c, 14)
        F["v20"] = rmean(v, 20); F["v50"] = rmean(v, 50)
        F["vratio"] = v / np.maximum(F["v20"], 1e-12)
        F["rng"] = (h - l) / np.maximum(o, 1e-12)
        F["rng_prev"] = sh(F["rng"], 1)
        F["rng_prev_abs"] = sh(h - l, 1)
        # 볼린저
        F["bb_mid"] = F["sma20"]
        sd = rstd(c, 20)
        F["bb_up"] = F["bb_mid"] + 2 * sd
        F["bb_dn"] = F["bb_mid"] - 2 * sd
        F["bbw"] = (F["bb_up"] - F["bb_dn"]) / np.maximum(F["bb_mid"], 1e-12) * 100
        F["bbw_rank"] = pct_rank_last(F["bbw"], 60)
        # 일목균형표
        ten = (rmax_incl(h, 9) + rmin_incl(l, 9)) / 2
        kij = (rmax_incl(h, 26) + rmin_incl(l, 26)) / 2
        mid52 = (rmax_incl(h, 52) + rmin_incl(l, 52)) / 2
        F["tenkan"] = ten; F["kijun"] = kij
        F["senkouA"] = sh((ten + kij) / 2, 26)
        F["senkouB"] = sh(mid52, 26)
        F["cloud_top"] = np.maximum(F["senkouA"], F["senkouB"])
        F["cloud_bot"] = np.minimum(F["senkouA"], F["senkouB"])
        # MACD
        m = F["ema13"] - F["ema26"]
        F["macd"] = m; F["macd_sig"] = ema(m, 9)
        F["macd_hist"] = m - F["macd_sig"]
        F["macd_hist_up"] = F["macd_hist"] > sh(F["macd_hist"], 1)
        # Elder Force Index(2)
        fi = (c - sh(c, 1)) * v
        fi[np.isnan(fi)] = 0.0
        F["fi2"] = ema(fi, 2)
    s["F"] = F
    s["n"] = n
    return s


# ───────────────────────── 체결 시뮬레이터(신호→다음날 시가 진입) ─────────────────────────
def sim_nextopen(s, sig, spec, cost):
    o, h, l, c = s["o"], s["h"], s["l"], s["c"]
    F = s["F"]; n = s["n"]
    H = spec["hold"]
    stop_atr = spec.get("stop_atr")
    trail_atr = spec.get("trail_atr")
    tp = spec.get("tp")
    rule = spec.get("rule")
    idx = np.flatnonzero(np.asarray(sig, bool) & np.isfinite(c))
    out = []
    last_exit = -1
    for i in idx:
        e_i = i + 1
        if e_i >= n or i <= last_exit or e_i + H > n:
            continue
        e = o[e_i]
        if not np.isfinite(e) or e <= 0:
            continue
        a = F["atr14"][i]
        aref = a if np.isfinite(a) and a > 0 else e * 0.02
        stop = e - stop_atr * aref if stop_atr else None
        target = e * (1 + tp / 100.0) if tp else None
        end = min(e_i + H, n)          # exclusive
        peak = e
        exit_px = None; exit_j = None
        for j in range(e_i, end):
            if j > e_i:                # 갭 처리
                if stop is not None and o[j] <= stop:
                    exit_px, exit_j = o[j], j; break
                if target is not None and o[j] >= target:
                    exit_px, exit_j = o[j], j; break
            if stop is not None and l[j] <= stop:
                exit_px, exit_j = stop, j; break
            if target is not None and h[j] >= target:
                exit_px, exit_j = target, j; break
            if j > e_i and rule is not None and rule_ok(s, rule, j):
                exit_px, exit_j = c[j], j; break
            if j > e_i and trail_atr:
                peak = max(peak, h[j])
                stop = max(stop if stop is not None else -1e18, peak - trail_atr * aref)
            peak = max(peak, h[j])
        trunc = 0
        if exit_px is None:
            exit_j = end - 1
            exit_px = c[exit_j]
            if e_i + H > n:
                trunc = 1
        out.append(dict(sym=s["sym"], e_i=e_i, x_i=exit_j,
                        ed=int(s["di"][e_i]), xd=int(s["di"][exit_j]),
                        gross=(exit_px / e - 1) * 100.0, hold=exit_j - e_i + 1, trunc=trunc))
        last_exit = exit_j
    return out


def rule_ok(s, rule, j):
    F = s["F"]
    if rule == "ma20":
        v = F["sma20"][j]; return bool(np.isfinite(v) and s["c"][j] < v)
    if rule == "ma10":
        v = F["sma10"][j]; return bool(np.isfinite(v) and s["c"][j] < v)
    if rule == "kijun":
        v = F["kijun"][j]; return bool(np.isfinite(v) and s["c"][j] < v)
    if rule == "bbmid":
        v = F["bb_mid"][j]; return bool(np.isfinite(v) and s["c"][j] < v)
    if rule == "bbup":
        v = F["bb_up"][j]; return bool(np.isfinite(v) and s["c"][j] > v)
    if rule == "lo10":
        v = F["lo10"][j]; return bool(np.isfinite(v) and s["c"][j] < v)
    if rule == "macdneg":
        v = F["macd_hist"][j]; return bool(np.isfinite(v) and v < 0)
    if rule == "redbar":
        return bool(not (F["ema13"][j] > F["ema13"][j - 1] and F["macd_hist_up"][j]))
    return False


# ───────────────────────── 체결 시뮬레이터(트리거 레벨 장중 돌파) ─────────────────────────
def sim_level(s, level, spec, cost):
    """level[t] = D일 트리거(D-1 레인지로 계산, D일 시가 확정 후 유효). D일 장중 돌파 시 체결."""
    o, h, l, c = s["o"], s["h"], s["l"], s["c"]
    n = s["n"]; H = spec["hold"]
    out = []
    last_exit = -1
    for t in np.flatnonzero(np.isfinite(level)):
        if t <= last_exit or t + H > n:
            continue
        lv = level[t]
        if not (h[t] >= lv):
            continue
        gap = o[t] > lv
        e = o[t] if gap else lv
        if not np.isfinite(e) or e <= 0:
            continue
        stop = None
        if spec.get("stop_range"):
            stop = e - spec["stop_range"] * (h[t - 1] - l[t - 1])
        end = min(t + H, n)
        exit_px = None; exit_j = None
        for j in range(t, end):
            if j > t and stop is not None and o[j] <= stop:
                exit_px, exit_j = o[j], j; break
            if stop is not None and l[j] <= stop:
                exit_px, exit_j = stop, j; break
        trunc = 0
        if exit_px is None:
            exit_j = end - 1
            exit_px = c[exit_j]
            if t + H > n:
                trunc = 1
        out.append(dict(sym=s["sym"], e_i=t, x_i=exit_j,
                        ed=int(s["di"][t]), xd=int(s["di"][exit_j]),
                        gross=(exit_px / e - 1) * 100.0, hold=exit_j - t + 1,
                        trunc=trunc, gap=int(gap)))
        last_exit = exit_j
    return out


# ───────────────────────── 기법별 신호 ─────────────────────────
def strat_signals(s):
    """일봉 기법 신호 사전: key -> (sig_or_level, spec, kind)"""
    F = s["F"]; o, h, l, c, v = s["o"], s["h"], s["l"], s["c"], s["v"]
    fin = np.isfinite
    out = {}
    # ── 1) Larry Williams 변동성 돌파 (일봉): D일 트리거 = D일 시가 + k × (D-1일 고저)
    #    트리거는 D일 시가 확정 후 알 수 있으므로 룩어헤드 아님. 체결은 레벨 터치 가정.
    rng1 = sh(h - l, 1)
    o_t = o
    for k in (0.4, 0.5, 0.6):
        lvl = o_t + k * rng1
        out[f"LW_K{int(k*10):02d}_D1"] = (lvl, dict(hold=1), "level")
    lvl5 = o_t + 0.5 * rng1
    out["LW_K05_H3"] = (lvl5, dict(hold=3), "level")
    out["LW_K05_H5"] = (lvl5, dict(hold=5), "level")
    #    실전형: 전일 레인지가 20일 평균 레인지의 1.2배 이상일 때만 (변동성 확장일)
    wide = rng1 >= 1.2 * rmean(h - l, 20)
    out["LW_K05_WIDE"] = (np.where(wide, lvl5, np.nan), dict(hold=5), "level")
    # ── 2) 일목균형표: 전환선>기준선 & 종가가 구름 상단 첫 돌파 + 거래량
    ct = F["cloud_top"]
    above = (c > ct) & (F["tenkan"] > F["kijun"])
    prev_above = np.r_[False, above[:-1]]
    first = above & (~prev_above)
    volok = F["vratio"] >= 1.3
    out["ICH"] = (first & volok, dict(hold=60, stop_atr=2.0, rule="kijun"), "next")
    out["ICH_NOCHIK"] = (first, dict(hold=60, stop_atr=2.0, rule="kijun"), "next")
    out["ICH_CHIKOU"] = (first & volok & (c > sh(c, 26)), dict(hold=60, stop_atr=2.0, rule="kijun"), "next")
    out["ICH_H20"] = (first & volok, dict(hold=20), "next")
    # ── 4) 볼린저: 스퀴즈(BBW 60일 하위 15%) 후 상단 돌파
    sq = (F["bbw_rank"] <= 15)
    sq5 = np.zeros_like(sq)
    for k in range(1, 6):
        sq5 |= np.r_[np.zeros(k, bool), sq[:-k]]
    bo = (c > F["bb_up"])
    prev_bo = np.r_[False, bo[:-1]]
    out["BB_SQ"] = (bo & (~prev_bo) & sq5 & (F["vratio"] >= 1.3),
                    dict(hold=40, stop_atr=2.0, rule="bbmid"), "next")
    out["BB_SQ_NOVOL"] = (bo & (~prev_bo) & sq5, dict(hold=40, stop_atr=2.0, rule="bbmid"), "next")
    out["BB_SQ_H20"] = (bo & (~prev_bo) & sq5 & (F["vratio"] >= 1.3), dict(hold=20), "next")
    #    W형 저점 반전: 하단 이탈 후 재진입 + 직전 저점보다 높은 저점
    below5 = np.zeros(s["n"], bool)
    for k in range(1, 6):
        below5 |= np.r_[np.zeros(k, bool), (c < F["bb_dn"])[:-k]]
    out["BB_W"] = (below5 & (c > F["bb_dn"]) & (l > sh(l, 1)) & (c > sh(c, 1)),
                   dict(hold=10, stop_atr=2.0, rule="bbmid"), "next")
    # ── 5) 엘더: 추세(EMA20>EMA60, EMA20 상승) + Force Index(2) 음→양 반전 + 당일 고가 돌파
    warm = np.arange(s["n"]) >= 60          # EMA60 워밍업
    trend = (F["ema20"] > F["ema60"]) & (F["ema20"] > F["ema20_5"]) & warm
    fi = F["fi2"]; fi_prev = sh(fi, 1)
    fi_turn = (fi > 0) & (fi_prev <= 0)
    trigger = c > sh(h, 1)
    out["ELDER_FI"] = (trend & fi_turn & trigger, dict(hold=30, stop_atr=2.0, rule="ma20"), "next")
    out["ELDER_FI_NOVOL"] = (trend & fi_turn, dict(hold=30, stop_atr=2.0, rule="ma20"), "next")
    #    임펄스: 빨간봉 연속 후 첫 초록봉(EMA13 상승 & MACD히스토그램 상승) + 고가 돌파
    green = (F["ema13"] > sh(F["ema13"], 1)) & F["macd_hist_up"]
    red3 = np.zeros(s["n"], bool)
    rv = ~green
    red3 = rv & np.r_[False, rv[:-1]] & np.r_[False, False, rv[:-2]]
    prev_red = np.r_[False, red3[:-1]]
    out["ELDER_IMP"] = (green & prev_red & trigger, dict(hold=40, stop_atr=2.0, rule="redbar"), "next")
    return out


def strat_krsup(s):
    """한국 외인+기관 쌍끌이 + 돌파/VCP 추세 (kr_alpha.db)"""
    F = s["F"]; c, h, l, v = s["c"], s["h"], s["l"], s["v"]
    n = s["n"]
    out = {}
    sp = s.get("sup")
    if not sp:
        return out
    bar, f, og, iv = sp["bar"], sp["f"], sp["og"], sp["iv"]
    # 수급 배열을 일봉 인덱스로 확장
    Fnet = np.full(n, np.nan); Onet = np.full(n, np.nan)
    Fnet[bar] = f; Onet[bar] = og
    both = (Fnet > 0) & (Onet > 0)          # 당일 쌍끌이
    # 3일 연속 쌍끌이
    both3 = both & np.r_[False, both[:-1]] & np.r_[False, False, both[:-2]]
    # 3일 합계 양매수 & 거래량 대비 1% 이상
    s3f = Fnet + np.nan_to_num(sh(Fnet, 1)) + np.nan_to_num(sh(Fnet, 2))
    s3o = Onet + np.nan_to_num(sh(Onet, 1)) + np.nan_to_num(sh(Onet, 2))
    v3 = v + sh(v, 1) + sh(v, 2)
    ratio = (s3f + s3o) / np.maximum(np.nan_to_num(v3), 1.0)
    strong = (s3f > 0) & (s3o > 0) & (ratio >= 0.01) & (both | np.r_[False, both[:-1]] | np.r_[False, False, both[:-2]])
    bo20 = c > F["hi20"]
    trend = (c > F["sma50"]) & (F["sma50"] > F["sma150"]) & (F["sma150"] > F["sma200"]) & (c >= 0.75 * F["hi252"])
    out["KR_DUAL_BO"] = (both3 & bo20 & (F["vratio"] >= 1.2), dict(hold=10, stop_atr=2.0), "next")
    out["KR_DUAL_STRONG"] = (strong & bo20, dict(hold=10, stop_atr=2.0), "next")
    out["KR_DUAL_TREND"] = (strong & trend, dict(hold=20, stop_atr=2.5), "next")
    out["KR_DUAL_ONLY"] = (both3, dict(hold=10, stop_atr=2.0), "next")
    out["KR_BO_ONLY"] = (bo20 & (F["vratio"] >= 1.2), dict(hold=10, stop_atr=2.0), "next")
    return out


def market_regime(syms, nd, k=20):
    """동일가중 시장지수(전 종목 중간 일간수익률 누적) > k일 이동평균 이면 True"""
    day_r = [[] for _ in range(nd)]
    for s in syms.values():
        c = s["c"]; n = len(c); di = s["di"]
        if n < 2:
            continue
        r = c[1:] / np.maximum(c[:-1], 1e-12) - 1
        for j in range(1, n):
            if np.isfinite(r[j - 1]):
                day_r[di[j]].append(r[j - 1])
    lvl = np.zeros(nd)
    cur = 1.0
    for i in range(nd):
        cur *= (1 + (float(np.median(day_r[i])) if day_r[i] else 0.0))
        lvl[i] = cur
    ma = np.full(nd, np.nan)
    for i in range(k - 1, nd):
        ma[i] = lvl[i - k + 1:i + 1].mean()
    return lvl > ma


# ───────────────────────── 통계 ─────────────────────────
def q_edges_from(dates, start_i):
    qs = []
    y = int(dates[start_i][:4]); m = ((int(dates[start_i][5:7]) - 1) // 3) * 3 + 1
    while True:
        a = f"{y:04d}-{m:02d}-01"
        if a > dates[-1]:
            break
        m2, y2 = m + 3, y
        if m2 > 12:
            m2 -= 12; y2 += 1
        qs.append((a, f"{y2:04d}-{m2:02d}-01"))
        m, y = m2, y2
    return qs


def stats(trades, cost, split_date, dates, base_by_date, q_edges=None):
    if not trades:
        return None
    tr = sorted(trades, key=lambda t: t["ed"])
    gross = np.array([t["gross"] for t in tr])
    net = gross - cost
    ed = np.array([t["ed"] for t in tr])
    ed_s = [dates[i] for i in ed]
    d = dict(n=len(tr), avg=float(net.mean()), med=float(np.median(net)),
             win=float((net > 0).mean() * 100), std=float(net.std(ddof=1)) if len(net) > 1 else None,
             gross=float(gross.mean()), hold=float(np.mean([t["hold"] for t in tr])),
             best=float(net.max()), worst=float(net.min()),
             truncated=int(sum(t.get("trunc", 0) for t in tr)))
    gp = net[net > 0].sum(); gl = -net[net < 0].sum()
    d["pf"] = float(gp / gl) if gl > 0 else None
    eq = np.cumsum(net)
    d["sum"] = float(eq[-1])
    d["maxdd"] = float((np.maximum.accumulate(eq) - eq).max()) if len(eq) else 0.0
    if len(net) > 2 and d["std"]:
        d["t"] = float(net.mean() / (net.std(ddof=1) / np.sqrt(len(net))))
    # 시간분할
    is_m = np.array([x < split_date for x in ed_s])
    for tag, mk in (("is", is_m), ("oos", ~is_m)):
        sub = net[mk]
        d[f"n_{tag}"] = int(mk.sum())
        d[f"avg_{tag}"] = float(sub.mean()) if sub.size else None
        d[f"win_{tag}"] = float((sub > 0).mean() * 100) if sub.size else None
        d[f"pf_{tag}"] = float(sub[sub > 0].sum() / -sub[sub < 0].sum()) if sub.size and (sub < 0).any() else None
    # 기준선(무조건 동일보유기간) - 기법 보유기간 중앙값 기준
    avail = sorted(base_by_date.keys())
    bh = min(avail, key=lambda x: abs(x - d["hold"]))
    bm = base_by_date.get(bh)
    if bm:
        tot = bm["all"]
        d["bench_h"] = bh
        d["bench"] = round(tot - cost, 3)
        d["excess"] = round(d["avg"] - (tot - cost), 3)
        for tag, mk in (("is", is_m), ("oos", ~is_m)):
            if mk.any():
                bkey = "is_" if tag == "is" else "oos"
                d[f"bench_{tag}"] = round(bm[bkey] - cost, 3)
                if d[f"avg_{tag}"] is not None:
                    d[f"excess_{tag}"] = round(d[f"avg_{tag}"] - (bm[bkey] - cost), 3)
    # 날짜매칭 기준선(같은 진입일 전 종목 평균)
    if bm:
        vals = np.full(len(tr), np.nan)
        for i, x in enumerate(ed_s):
            v = bm["bydate"].get(x)
            if v is not None and np.isfinite(v):
                vals[i] = v - cost
        ok = np.isfinite(vals)
        if ok.sum() > 10:
            d["alpha_match"] = round(float(net[ok].mean() - vals[ok].mean()), 3)
            d["bench_match"] = round(float(vals[ok].mean()), 3)
            d["alpha_ci"] = bootstrap_ci(net[ok] - vals[ok])
            for tag, mk in (("is", is_m), ("oos", ~is_m)):
                m2 = mk & ok
                if m2.sum() > 2:
                    d[f"alpha_match_{tag}"] = round(float(net[m2].mean() - vals[m2].mean()), 3)
    # 분기 일관성
    if q_edges:
        qs = []
        for a, b in q_edges:
            mk = np.array([(x >= a) and (x < b) for x in ed_s])
            qs.append(dict(q=a[:7], n=int(mk.sum()),
                           avg=float(net[mk].mean()) if mk.any() else None))
        d["quarters"] = qs
        d["q_pos"] = sum(1 for x in qs if x["avg"] is not None and x["avg"] > 0)
        d["q_n"] = sum(1 for x in qs if x["n"] >= 3)
        d["q_pos_frac"] = round(d["q_pos"] / d["q_n"] * 100, 1) if d["q_n"] else None
        # OOS 분기
        oq = [x for x in qs if x["q"] >= split_date[:7] and x["n"] > 0]
        d["q_pos_oos"] = sum(1 for x in oq if x["avg"] > 0)
        d["q_n_oos"] = len(oq)
    # 일별/월별 승률
    byday = defaultdict(list); bymon = defaultdict(list)
    for t, x in zip(tr, ed_s):
        byday[x].append(t["gross"] - cost); bymon[x[:7]].append(t["gross"] - cost)
    d["day_pos"] = round(np.mean([np.mean(v) > 0 for v in byday.values()]) * 100, 1)
    d["mon_pos"] = round(np.mean([np.mean(v) > 0 for v in bymon.values()]) * 100, 1)
    d["n_days"] = len(byday)
    return d


def bootstrap_ci(net, block=5, iters=2000, seed=11):
    net = np.asarray(net, float)
    n = len(net)
    if n < 20:
        return None
    rng = np.random.default_rng(seed)
    nb = int(np.ceil(n / block))
    means = np.empty(iters)
    for k in range(iters):
        starts = rng.integers(0, max(1, n - block), nb)
        idx = (starts[:, None] + np.arange(block)[None, :]).ravel()[:n]
        means[k] = net[idx].mean()
    return [round(float(np.percentile(means, 2.5)), 3), round(float(np.percentile(means, 97.5)), 3)]


# ───────────────────────── 메인: 일봉 시장 ─────────────────────────
def run_market(mkt, out):
    t0 = time.time()
    cost = COST[mkt]
    syms, dates = load_daily(mkt)
    nd = len(dates)
    split_i = int(nd * 0.6)
    split_date = dates[split_i]
    print(f"[{mkt}] 종목 {len(syms):,} · 날짜 {nd} · {dates[0]}~{dates[-1]} · IS<{split_date}", flush=True)
    # 기준선: 보유기간별
    HZ = [1, 2, 3, 5, 10, 15, 20, 30, 40, 60]
    base = {H: dict(sum=np.zeros(nd), cnt=np.zeros(nd), lsum=np.zeros(nd), lcnt=np.zeros(nd)) for H in HZ}
    liq_min = LIQ["US"] if mkt == "US" else LIQ["KR"]
    for sym, s in syms.items():
        c, o = s["c"], s["o"]; n = len(c); di = s["di"]
        dv20 = rmean(c * s["v"], 20)
        liq = dv20 >= liq_min
        for H in HZ:
            hi = n - H
            if hi < 1:
                continue
            r = (c[H:hi + H] / o[1:hi + 1] - 1) * 100.0
            ok = np.isfinite(r)
            np.add.at(base[H]["sum"], di[1:hi + 1][ok], r[ok])
            np.add.at(base[H]["cnt"], di[1:hi + 1][ok], 1)
            ok2 = ok & liq[1:hi + 1]
            np.add.at(base[H]["lsum"], di[1:hi + 1][ok2], r[ok2])
            np.add.at(base[H]["lcnt"], di[1:hi + 1][ok2], 1)
    base_by_date = {}
    for H in HZ:
        sm, cn = base[H]["lsum"], base[H]["lcnt"]
        bydate = {dates[i]: (sm[i] / cn[i] if cn[i] else np.nan) for i in range(nd)}
        allv = sm[cn > 0] / cn[cn > 0] if (cn > 0).any() else np.array([0.0])
        isv = [sm[i] / cn[i] for i in range(split_i) if cn[i] > 0]
        osv = [sm[i] / cn[i] for i in range(split_i, nd) if cn[i] > 0]
        base_by_date[H] = dict(all=float(allv.mean()),
                               is_=float(np.mean(isv)) if isv else 0.0,
                               oos=float(np.mean(osv)) if osv else 0.0,
                               bydate=bydate)
        base_by_date[H]["is"] = base_by_date[H]["is_"]
    q_edges = q_edges_from(dates, 1)
    # 유동성 필터용 거래대금 중간값
    res = {}
    trades = defaultdict(list)
    nused = 0
    for sym, s in syms.items():
        s["sym"] = sym
        features(s)
        nused += 1
        s["liq"] = (s["c"] * s["F"]["v20"]) >= liq_min
        sg = strat_signals(s)
        for key, (arr, spec, kind) in sg.items():
            if kind == "level":
                lv = np.where(s["liq"], arr, np.nan)
                trades[key] += sim_level(s, lv, spec, cost)
            else:
                trades[key] += sim_nextopen(s, np.asarray(arr, bool) & s["liq"], spec, cost)
        if nused % 200 == 0:
            print(f"  [{mkt}] {nused}종목 처리 {time.time()-t0:.0f}s", flush=True)
    print(f"[{mkt}] 채점 대상 {nused:,}종목 · {time.time()-t0:.0f}s", flush=True)
    for key, tr in trades.items():
        st = stats(tr, cost, split_date, dates, base_by_date, q_edges)
        if st is None:
            continue
        net = np.array([t["gross"] for t in sorted(tr, key=lambda z: z["ed"])]) - cost
        st["boot_ci"] = bootstrap_ci(net)
        if "LW" in key or key.startswith("ICH") or key.startswith("BB") or key.startswith("ELDER"):
            st["gap_frac"] = round(float(np.mean([t.get("gap", 0) for t in tr])) * 100, 1)
        res[key] = st
        print(f"  {key:16s} n={st['n']:5d} avg={st['avg']:+.3f}% win={st['win']:.0f}% "
              f"IS={st.get('avg_is') and round(st['avg_is'],3)} OOS={st.get('avg_oos') and round(st['avg_oos'],3)} "
              f"bench={st.get('bench')} α={st.get('alpha_match')} αOOS={st.get('alpha_match_oos')} "
              f"q+={st.get('q_pos')}/{st.get('q_n')} CI={st['boot_ci']}", flush=True)
    out["markets"][mkt] = dict(symbols=nused, dates=[dates[0], dates[-1]], n_dates=nd,
                               split_date=split_date, cost=cost,
                               baseline={H: dict(all=round(base_by_date[H]["all"], 3),
                                                 is_=round(base_by_date[H]["is"], 3),
                                                 oos=round(base_by_date[H]["oos"], 3)) for H in HZ},
                               strategies=res, runtime_s=round(time.time() - t0, 1))
    out["trades"] = out.get("trades", {})
    out["trades"][mkt] = {k: len(v) for k, v in trades.items()}
    return out


# ───────────────────────── 포트폴리오(모멘텀) ─────────────────────────
def run_momentum(mkt, out):
    """듀얼 모멘텀 / 횡단면 모멘텀 — 월말(또는 20일) 리밸런스, 상위 N% 동일가중 롱온리"""
    t0 = time.time()
    cost = COST[mkt]
    syms, dates = load_daily(mkt)
    nd = len(dates)
    split_date = dates[int(nd * 0.6)]
    liq_min = LIQ["US"] if mkt == "US" else LIQ["KR"]
    for sym, s in syms.items():
        s["sym"] = sym
        posarr = np.full(nd, -1, np.int32)
        posarr[s["di"]] = np.arange(len(s["di"]), dtype=np.int32)
        s["pos"] = posarr                       # 시장 날짜 인덱스 → 종목 배열 인덱스
        s["dv20"] = rmean(s["c"] * s["v"], 20)
    month_last = {}
    for i, d in enumerate(dates):
        month_last[d[:7]] = i
    rebal_all = sorted(month_last.values())
    res = {}
    specs = [
        ("DM_12M", dict(look=252, skip=0, top=0.1, absf=True, reb="M")),
        ("DM_6M", dict(look=120, skip=0, top=0.1, absf=True, reb="M")),
        ("DM_3M", dict(look=60, skip=0, top=0.1, absf=True, reb="M")),
        ("CSM_6M_SKIP1M", dict(look=120, skip=20, top=0.2, absf=False, reb="M")),
        ("CSM_3M_20D", dict(look=60, skip=0, top=0.1, absf=False, reb="20D")),
        ("DM_12M_NOABS", dict(look=252, skip=0, top=0.1, absf=False, reb="M")),
    ]
    for key, sp in specs:
        look, skip = sp["look"], sp["skip"]
        if sp["reb"] == "20D":
            reb = list(range(look + skip + 1, nd - 1, 20))
        else:
            reb = [i for i in rebal_all if i >= look + skip + 1 and i < nd - 1]
        recs = []
        prev_hold = set()
        for i_k in range(len(reb) - 1):
            di_k, nxt = reb[i_k], reb[i_k + 1]
            cands = []
            for sym, s in syms.items():
                p = s["pos"]
                j = int(p[di_k]); j2 = int(p[nxt])
                if j < 0 or j2 < 0 or j2 <= j + 1 or j - look - skip < 0:
                    continue
                if not (s["dv20"][j] >= liq_min):
                    continue
                c0 = s["c"][j - look - skip]; c1 = s["c"][j - skip]
                if not (np.isfinite(c0) and c0 > 0 and np.isfinite(c1)):
                    continue
                cands.append((c1 / c0 - 1, sym, j, j2))
            if len(cands) < 40:
                continue
            cands.sort(key=lambda x: -x[0])
            kk = min(50, max(3, int(len(cands) * sp["top"])))
            pick = cands[:kk]
            if sp["absf"]:
                pick = [p for p in pick if p[0] > 0]
            def r_of(lst):
                vals = []
                for r, sym, j, j2 in lst:
                    sc = syms[sym]
                    e = sc["o"][j + 1]; x = sc["c"][j2]
                    if np.isfinite(e) and e > 0 and np.isfinite(x):
                        vals.append((x / e - 1) * 100)
                return float(np.mean(vals)) if vals else np.nan
            if not pick:
                recs.append(dict(d=dates[di_k], n=0, gross=0.0, ret=0.0,
                                 bench=r_of(cands) - cost, top=0.0, bot=0.0))
                prev_hold = set()
                continue
            gross = r_of(pick)
            hold = {p[1] for p in pick}
            turnover = 1 - len(hold & prev_hold) / max(len(hold), 1)
            net = gross - cost * turnover
            recs.append(dict(d=dates[di_k], n=len(pick), gross=gross, ret=net,
                             bench=r_of(cands) - cost, top=gross,
                             bot=r_of(cands[-kk:]), turnover=turnover))
            prev_hold = hold
        if not recs:
            continue
        st = pstats(recs, split_date, key)
        st["cost"] = cost
        res[key] = st
        print(f"  [P:{mkt}] {key:14s} n={st['n']:3d} avgM={st['avg']:+.2f}% α={st['alpha']:+.2f} "
              f"αIS={st.get('alpha_is')} αOOS={st.get('alpha_oos')} αCI={st.get('alpha_ci')} "
              f"win={st['win']:.0f}% CAGR={st['cagr']}%", flush=True)
    out["markets"][f"{mkt}_MOM"] = dict(dates=[dates[0], dates[-1]], n_dates=nd, split_date=split_date,
                                       cost=cost, strategies=res, runtime_s=round(time.time() - t0, 1))
    return out


def pstats(recs, split_date, key):
    ret = np.array([r["ret"] for r in recs], float)
    bm = np.array([r["bench"] if r["bench"] is not None else np.nan for r in recs], float)
    bot = np.array([r.get("bot", np.nan) for r in recs], float)
    ds = [r["d"] for r in recs]
    is_m = np.array([d < split_date for d in ds])
    alpha = ret - bm
    d = dict(n=len(recs), avg=round(float(ret.mean()), 3),
             win=round(float((ret > 0).mean() * 100), 1),
             std=round(float(ret.std(ddof=1)), 3) if len(ret) > 1 else None,
             sum=round(float(ret.sum()), 2),
             bench=round(float(np.nanmean(bm)), 3),
             alpha=round(float(np.nanmean(alpha)), 3),
             bot=round(float(np.nanmean(bot)), 3),
             period=[ds[0], ds[-1]])
    gp = ret[ret > 0].sum(); gl = -ret[ret < 0].sum()
    d["pf"] = round(float(gp / gl), 2) if gl > 0 else None
    eq = np.cumprod(1 + ret / 100)
    d["equity"] = round(float(eq[-1]), 3)
    d["cagr"] = round(float((eq[-1] ** (12.0 / len(ret)) - 1) * 100), 1)
    peak = np.maximum.accumulate(eq)
    d["maxdd"] = round(float(((peak - eq) / peak).max() * 100), 1)
    for tag, mk in (("is", is_m), ("oos", ~is_m)):
        sub = ret[mk]; a = alpha[mk]
        d[f"n_{tag}"] = int(mk.sum())
        d[f"avg_{tag}"] = round(float(sub.mean()), 3) if sub.size else None
        d[f"win_{tag}"] = round(float((sub > 0).mean() * 100), 1) if sub.size else None
        d[f"alpha_{tag}"] = round(float(np.nanmean(a)), 3) if sub.size else None
    d["alpha_ci"] = bootstrap_ci(alpha[np.isfinite(alpha)])
    d["months_pos"] = int((ret > 0).sum())
    return d


# ───────────────────────── 업비트 1분봉 LW ─────────────────────────
def load_upbit_arrays():
    """업비트 1분봉을 시장별 numpy 배열로 로드 (array.array로 메모리 절약)"""
    import array
    conn = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    cur = conn.execute("SELECT market, ts, open, high, low, close FROM upbit_1m ORDER BY market, ts")
    mkt_code = {}; mkt_list = []
    ts = array.array("q"); o = array.array("d"); h = array.array("d")
    l = array.array("d"); c = array.array("d"); mk = array.array("i")
    for m, t, oo, hh, ll, cc in cur:
        k = mkt_code.get(m)
        if k is None:
            k = len(mkt_list); mkt_code[m] = k; mkt_list.append(m)
        mk.append(k); ts.append(int(t)); o.append(float(oo)); h.append(float(hh))
        l.append(float(ll)); c.append(float(cc))
    conn.close()
    n = len(ts)
    TS = np.frombuffer(ts, np.int64); O = np.frombuffer(o, np.float64)
    H = np.frombuffer(h, np.float64); L = np.frombuffer(l, np.float64)
    C = np.frombuffer(c, np.float64); MK = np.frombuffer(mk, np.int32)
    day = ((TS + 9 * 3600) // 86400).astype(np.int64)
    return MK, TS, O, H, L, C, day, mkt_list


def run_upbit(out, k_list=(0.4, 0.5, 0.6)):
    """래리 윌리엄스 변동성 돌파 — 업비트 1분봉(24h). 트리거 = 당일 00:00 시가 + k×전일 레인지"""
    t0 = time.time()
    cost = COST["UP"]
    MK, TS, O, H, L, C, DAY, mkt_list = load_upbit_arrays()
    n = len(TS)
    # 시장 경계
    bounds = {}
    for k in range(len(mkt_list)):
        idx = np.flatnonzero(MK == k)
        if idx.size:
            bounds[k] = (int(idx[0]), int(idx[-1]) + 1)
    alldays = np.unique(DAY)
    di = {int(d): i for i, d in enumerate(alldays)}
    split_day = int(alldays[int(len(alldays) * 0.6)])
    # 시장-일자 OHLC 집계
    day_key = MK.astype(np.int64) * 100000 + (DAY - DAY.min())
    uk, inv = np.unique(day_key, return_inverse=True)
    first = np.zeros(len(uk), np.int64); last = np.zeros(len(uk), np.int64)
    d_open = np.zeros(len(uk)); d_high = np.full(len(uk), -np.inf)
    d_low = np.full(len(uk), np.inf); d_close = np.zeros(len(uk)); d_day = np.zeros(len(uk), np.int64)
    # 순서대로 첫/마지막 인덱스
    order = np.argsort(day_key, kind="stable")
    ks = day_key[order]
    starts = np.searchsorted(ks, uk)
    ends = np.searchsorted(ks, uk, side="right") - 1
    first[uk.argsort()] = order[starts]
    last[uk.argsort()] = order[ends]
    d_open = O[first]; d_close = C[last]
    d_high = np.maximum.reduceat(H[order], starts)
    d_low = np.minimum.reduceat(L[order], starts)
    d_day = DAY[first]
    key_mk = (uk // 100000).astype(np.int32)
    day_of_key = (uk % 100000) + DAY.min()
    key_index = {(int(key_mk[i]), int(day_of_key[i])): i for i in range(len(uk))}
    # 기준선: 시장-일자 시초→종가
    base_by_day = defaultdict(list)
    for i in range(len(uk)):
        if d_open[i] > 0 and np.isfinite(d_close[i]):
            base_by_day[int(d_day[i])].append((d_close[i] / d_open[i] - 1) * 100)
    base = {d: float(np.mean(v)) for d, v in base_by_day.items() if v}

    def run_variant(kk, stop_mult, bar):
        trades = []
        for m in range(len(mkt_list)):
            a0, a1 = bounds.get(m, (0, 0))
            if a1 - a0 < 100:
                continue
            sub = np.arange(a0, a1)
            day = DAY[sub]
            # 일자 경계
            starts_d = np.r_[0, np.flatnonzero(np.diff(day)) + 1]
            ends_d = np.r_[starts_d[1:] - 1, len(sub) - 1]
            for di_k in range(1, len(starts_d)):
                d = int(day[starts_d[di_k]])
                pkey = key_index.get((m, d - 1))
                if pkey is None:
                    pkey = key_index.get((m, d - 2))       # 1분봉 공백 대비
                if pkey is None:
                    continue
                prng = d_high[pkey] - d_low[pkey]
                if not np.isfinite(prng) or prng <= 0:
                    continue
                a = int(sub[starts_d[di_k]]); b = int(sub[ends_d[di_k]])
                day_open = O[a]
                lvl = day_open + kk * prng
                if bar == 1:
                    hit = np.flatnonzero(H[a:b + 1] >= lvl)
                    if hit.size == 0:
                        continue
                    e_j = a + int(hit[0]); e_end = e_j
                    e = O[e_j] if O[e_j] > lvl else lvl
                else:
                    e = None
                    for j in range(a, b + 1, 60):
                        jend = min(j + 59, b)
                        bh = H[j:jend + 1].max()
                        if bh >= lvl:
                            e = O[j] if O[j] > lvl else lvl
                            e_j = j; e_end = jend
                            break
                    if e is None:
                        continue
                if not np.isfinite(e) or e <= 0:
                    continue
                x = None
                if stop_mult:
                    stop = e - stop_mult * prng
                    seg = L[e_end + 1:b + 1]
                    hit2 = np.flatnonzero(seg <= stop)
                    if hit2.size:
                        x = stop
                if x is None:
                    x = C[b]
                trades.append(dict(mk=mkt_list[m], d=d, gross=(x / e - 1) * 100.0,
                                   gap=int(O[e_j] > lvl)))
        return trades

    res = {}
    for kk in k_list:
        for tag, stop_mult, bar in ((f"LW_UP_K{int(kk*10)}_1M_DC", None, 1),
                                    (f"LW_UP_K{int(kk*10)}_1M_STOP1", 1.0, 1),
                                    (f"LW_UP_K{int(kk*10)}_60M_DC", None, 60)):
            tr = run_variant(kk, stop_mult, bar)
            if not tr:
                continue
            st = upstats(tr, cost, base, split_day)
            res[tag] = st
            print(f"  [UP] {tag:20s} n={st['n']:5d} avg={st['avg']:+.3f}% win={st['win']:.0f}% "
                  f"IS={st.get('avg_is')} OOS={st.get('avg_oos')} αOOS={st.get('alpha_oos')} "
                  f"CI={st.get('boot_ci')}", flush=True)
    allb = [base[d] for d in base]
    isb = [v for d, v in base.items() if d < split_day]; osb = [v for d, v in base.items() if d >= split_day]
    out["markets"]["UP"] = dict(n_markets=len(mkt_list), n_bars=int(n),
                                days=[str(alldays[0]), str(alldays[-1])], n_days=int(len(alldays)),
                                split_day=str(split_day), cost=cost,
                                baseline=dict(all=round(float(np.mean(allb)), 3),
                                              is_=round(float(np.mean(isb)), 3),
                                              oos=round(float(np.mean(osb)), 3)),
                                strategies=res, runtime_s=round(time.time() - t0, 1))
    return out


def upstats(trades, cost, base, split_day):
    net = np.array([t["gross"] for t in trades]) - cost
    dd = [t["d"] for t in trades]
    is_m = np.array([d < split_day for d in dd])
    d = dict(n=len(trades), avg=round(float(net.mean()), 3), med=round(float(np.median(net)), 3),
             win=round(float((net > 0).mean() * 100), 1),
             std=round(float(net.std(ddof=1)), 3) if len(net) > 1 else None,
             sum=round(float(net.sum()), 2))
    gp = net[net > 0].sum(); gl = -net[net < 0].sum()
    d["pf"] = round(float(gp / gl), 2) if gl > 0 else None
    d["boot_ci"] = bootstrap_ci(net)
    if len(net) > 2:
        d["t"] = round(float(net.mean() / (net.std(ddof=1) / np.sqrt(len(net)))), 2)
    for tag, mk in (("is", is_m), ("oos", ~is_m)):
        sub = net[mk]
        d[f"n_{tag}"] = int(mk.sum())
        d[f"avg_{tag}"] = round(float(sub.mean()), 3) if sub.size else None
        d[f"win_{tag}"] = round(float((sub > 0).mean() * 100), 1) if sub.size else None
        # 날짜매칭 기준선
        bvals = [base[x] - cost for x, m in zip(dd, mk) if m and x in base]
        if bvals:
            d[f"bench_{tag}"] = round(float(np.mean(bvals)), 3)
            if sub.size == len(bvals):
                d[f"alpha_{tag}"] = round(float(sub.mean() - np.mean(bvals)), 3)
    # 일자 버킷 일관성 (5일 단위)
    ds = sorted(set(dd))
    buckets = defaultdict(list)
    for t, x in zip(trades, dd):
        buckets[x // 5].append(t["gross"] - cost)
    d["bucket_pos"] = int(sum(1 for v in buckets.values() if np.mean(v) > 0))
    d["bucket_n"] = len(buckets)
    return d


# ───────────────────────── 한국 수급 ─────────────────────────
def run_krsup(out):
    t0 = time.time()
    cost = COST["KRSUP"]
    syms, dates = load_kr_alpha()
    nd = len(dates)
    if nd < 100:
        print("[KRSUP] 데이터 부족"); return out
    split_date = dates[int(nd * 0.6)]
    print(f"[KRSUP] 종목 {len(syms):,} · 날짜 {nd} · {dates[0]}~{dates[-1]} · IS<{split_date}", flush=True)
    HZ = [5, 10, 15, 20, 30]
    base = {H: dict(sum=np.zeros(nd), cnt=np.zeros(nd)) for H in HZ}
    liq_min = LIQ["KRSUP"]
    for sym, s in syms.items():
        c, o = s["c"], s["o"]; n = len(c); di = s["di"]
        liq = (c * rmean(c * s["v"], 20)) >= liq_min
        for H in HZ:
            hi = n - H
            if hi < 1:
                continue
            r = (c[H:hi + H] / o[1:hi + 1] - 1) * 100.0
            ok = np.isfinite(r) & liq[1:hi + 1]
            np.add.at(base[H]["sum"], di[1:hi + 1][ok], r[ok])
            np.add.at(base[H]["cnt"], di[1:hi + 1][ok], 1)
    base_by_date = {}
    for H in HZ:
        sm, cn = base[H]["sum"], base[H]["cnt"]
        bydate = {dates[i]: (sm[i] / cn[i] if cn[i] else np.nan) for i in range(nd)}
        base_by_date[H] = dict(all=float((sm[cn > 0] / cn[cn > 0]).mean()),
                               is_=0.0, oos=0.0, bydate=bydate)
        isv = [sm[i] / cn[i] for i in range(nd) if cn[i] > 0 and dates[i] < split_date]
        osv = [sm[i] / cn[i] for i in range(nd) if cn[i] > 0 and dates[i] >= split_date]
        base_by_date[H]["is_"] = float(np.mean(isv)) if isv else 0.0
        base_by_date[H]["oos"] = float(np.mean(osv)) if osv else 0.0
    q_edges = q_edges_from(dates, 1)
    regime = market_regime(syms, nd, 20)
    print(f"[KRSUP] 시장 레짐(동일가중지수>MA20) {int(regime.sum())}/{nd}일", flush=True)
    trades = defaultdict(list)
    nused = 0
    for sym, s in syms.items():
        s["sym"] = sym
        features(s)
        nused += 1
        s["liq"] = (s["c"] * s["F"]["v20"]) >= LIQ["KRSUP"]
        for key, (arr, spec, kind) in strat_krsup(s).items():
            base = np.asarray(arr, bool) & s["liq"]
            trades[key] += sim_nextopen(s, base, spec, cost)
            if key in ("KR_DUAL_STRONG", "KR_DUAL_BO"):
                trades[key + "_MKT"] += sim_nextopen(s, base & regime[s["di"]], spec, cost)
    res = {}
    for key, tr in trades.items():
        st = stats(tr, cost, split_date, dates, base_by_date, q_edges)
        if st is None:
            continue
        net = np.array([t["gross"] for t in sorted(tr, key=lambda z: z["ed"])]) - cost
        st["boot_ci"] = bootstrap_ci(net)
        res[key] = st
        print(f"  [KRSUP] {key:16s} n={st['n']:5d} avg={st['avg']:+.3f}% win={st['win']:.0f}% "
              f"IS={st.get('avg_is')} OOS={st.get('avg_oos')} αOOS={st.get('alpha_match_oos')} "
              f"q+={st.get('q_pos')}/{st.get('q_n')}", flush=True)
    out["markets"]["KRSUP"] = dict(symbols=nused, dates=[dates[0], dates[-1]], n_dates=nd,
                                   split_date=split_date, cost=cost,
                                   baseline={H: dict(all=round(base_by_date[H]["all"], 3),
                                                     is_=round(base_by_date[H]["is_"], 3),
                                                     oos=round(base_by_date[H]["oos"], 3)) for H in HZ},
                                   strategies=res, runtime_s=round(time.time() - t0, 1))
    return out



# ───────────────────────── 모멘텀 견고성(민감도) 점검 ─────────────────────────
def run_momentum_sensitivity(out):
    """US/KR 듀얼모멘텀 파라미터·유니버스 민감도 (과적합 여부 확인용)"""
    res = {}
    for mkt in ("US", "KR"):
        syms, dates = load_daily(mkt)
        nd = len(dates)
        liq_min = LIQ["US"] if mkt == "US" else LIQ["KR"]
        cost = COST[mkt]
        for sym, s in syms.items():
            s["sym"] = sym
            pos = np.full(nd, -1, np.int32)
            pos[s["di"]] = np.arange(len(s["di"]), dtype=np.int32)
            s["pos"] = pos
            s["dv20"] = rmean(s["c"] * s["v"], 20)
        ml = {}
        for i, d in enumerate(dates):
            ml[d[:7]] = i
        reb = [i for i in ml.values() if i >= 253 and i < nd - 1]
        split = dates[int(nd * 0.6)]
        variants = [
            ("base(top10%,cap50)", dict(top=0.10, cap=50, look=252, liq=liq_min, minbars=0)),
            ("top5%,cap40", dict(top=0.05, cap=40, look=252, liq=liq_min, minbars=0)),
            ("cap20", dict(top=0.10, cap=20, look=252, liq=liq_min, minbars=0)),
            ("cap100", dict(top=0.10, cap=100, look=252, liq=liq_min, minbars=0)),
            ("유동성 20배(2M$)", dict(top=0.10, cap=50, look=252, liq=liq_min * 20, minbars=0)),
            ("6M 형성", dict(top=0.10, cap=50, look=120, liq=liq_min, minbars=0)),
            ("3M 형성", dict(top=0.10, cap=50, look=60, liq=liq_min, minbars=0)),
            ("3년 전구간 종목만", dict(top=0.10, cap=50, look=252, liq=liq_min, minbars=700 if mkt == "US" else 680)),
        ]
        rows = []
        for label, v in variants:
            look = v["look"]
            recs = []
            prev = set()
            for k in range(len(reb) - 1):
                dk, nxt = reb[k], reb[k + 1]
                cands = []
                for sym, s in syms.items():
                    if len(s["c"]) < v["minbars"]:
                        continue
                    j = int(s["pos"][dk]); j2 = int(s["pos"][nxt])
                    if j < 0 or j2 < 0 or j2 <= j + 1 or j - look < 0:
                        continue
                    if not (s["dv20"][j] >= v["liq"]):
                        continue
                    c0, c1 = s["c"][j - look], s["c"][j]
                    if not (np.isfinite(c0) and c0 > 0):
                        continue
                    cands.append((c1 / c0 - 1, sym, j, j2))
                if len(cands) < 40:
                    continue
                cands.sort(key=lambda x: -x[0])
                kk = min(v["cap"], max(3, int(len(cands) * v["top"])))
                pick = cands[:kk]

                def r_of(lst):
                    vals = [(syms[sy]["c"][j2] / syms[sy]["o"][j + 1] - 1) * 100
                            for _r, sy, j, j2 in lst if syms[sy]["o"][j + 1] > 0]
                    return float(np.mean(vals)) if vals else 0.0
                hold = {p[1] for p in pick}
                to = 1 - len(hold & prev) / max(len(hold), 1)
                recs.append((dates[dk], r_of(pick) - cost * to - (r_of(cands) - cost)))
                prev = hold
            a = np.array([x[1] for x in recs])
            ds = [x[0] for x in recs]
            ism = np.array([d < split for d in ds])
            rows.append(dict(label=label, n=len(a), alpha=round(float(a.mean()), 2),
                             alpha_is=round(float(a[ism].mean()), 2),
                             alpha_oos=round(float(a[~ism].mean()), 2),
                             alpha_ex_best=round(float(np.sort(a)[:-1].mean()), 2),
                             y25=round(float(np.mean([x for x, d in zip(a, ds) if d[:4] == "2025"] or [0])), 2),
                             y26=round(float(np.mean([x for x, d in zip(a, ds) if d[:4] == "2026"] or [0])), 2)))
            print(f"  [SENS:{mkt}] {label:20s} n={len(a):3d} α={rows[-1]['alpha']:+.2f} "
                  f"IS={rows[-1]['alpha_is']:+.2f} OOS={rows[-1]['alpha_oos']:+.2f} "
                  f"최고월제외={rows[-1]['alpha_ex_best']:+.2f}", flush=True)
        res[mkt] = rows
    out["sensitivity_momentum"] = res
    return out


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--markets", default="US,KR,US_MOM,KR_MOM,UP,KRSUP")
    ap.add_argument("--out", default=str(ROOT / "research" / "global_strategies_results.json"))
    ap.add_argument("--quick", action="store_true")
    ap.add_argument("--sensitivity", action="store_true")
    a = ap.parse_args(argv)
    t0 = time.time()
    out = dict(generated_at=datetime.now(KST).isoformat(timespec="seconds"),
               conventions=dict(cost=COST, is_frac=0.6, bench="무조건 동기간보유 + 동일진입일 전종목 평균",
                                entry="신호 확정 후 D+1 시가 (LW는 D일 트리거 장중 체결)"),
               markets={})
    todo = [x.strip() for x in a.markets.split(",") if x.strip()]
    for m in todo:
        if m in ("US", "KR"):
            out = run_market(m, out)
        elif m in ("US_MOM", "KR_MOM"):
            out = run_momentum(m.split("_")[0], out)
        elif m == "UP":
            out = run_upbit(out)
        elif m == "KRSUP":
            out = run_krsup(out)
    if a.sensitivity:
        out = run_momentum_sensitivity(out)
    Path(a.out).write_text(json.dumps(out, ensure_ascii=False, indent=1, default=float))
    print(f"[done] {a.out} ({time.time()-t0:.0f}s)")


if __name__ == "__main__":
    main()
