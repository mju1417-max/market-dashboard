#!/usr/bin/env python3
"""history_daily_lab.py — 과거 2년 일봉(research/history_data.db)에서
  ① 폭등(+10%/+15%/+20%) 직전 공통 지문 역추적  ② 유명 성공 기법 5종의 IS/OOS·비용차감 성적표

읽기 전용. 기존 5분 파이프라인 DB와 무관.
기법
  VCP       Mark Minervini 변동성 축소 패턴 (추세 템플릿 + 변동성/거래량 수축 후 피벗 돌파)
  ONEIL     William O'Neil 피벗 = 20일 신고가 + 52주 신고가 근접 + 거래량 2배
  RSI2      Larry Connors RSI(2) 과매도 반전 (200일선 위)
  TURTLE    Donchian 20일 돌파 + 10일 저점/2ATR 청산
  VDU       거래량 가뭄 후 첫 거래량 폭증 양봉

채점
  · 신호일 종가 확정 → 다음 거래일 시가 진입(미래 정보 없음), 일별 고/저로 손절·목표 판정
  · 왕복 비용 차감: 미국 0.10% / 한국 0.41%
  · 시간분할: 달력 앞 60% = IS, 뒤 40% = OOS + 분기 버킷 부호 일관성

사용: python3 research/history_daily_lab.py [--out research/history_daily_lab.json]
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sqlite3
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
from numpy.lib.stride_tricks import sliding_window_view

ROOT = Path(__file__).resolve().parent.parent
DB = Path(os.environ.get("HIST_DB", str(ROOT / "research" / "history_data.db")))
KST = timezone(timedelta(hours=9))
COST = {"US": 0.10, "KR": 0.41}
MIN_PRICE = {"US": 1.0, "KR": 1000.0}
PREF = re.compile(r"\d?우[BC]?$")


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


def rmax_prev(a, k):
    """직전 k일 최대(오늘 제외) = max(a[t-k .. t-1])"""
    n = len(a); out = np.full(n, np.nan)
    if n > k:
        out[k:] = sliding_window_view(a, k).max(axis=1)[:n - k]
    return out


def rmin_prev(a, k):
    n = len(a); out = np.full(n, np.nan)
    if n > k:
        out[k:] = sliding_window_view(a, k).min(axis=1)[:n - k]
    return out


def rsi(c, k):
    n = len(c); out = np.full(n, np.nan)
    if n <= k:
        return out
    d = np.diff(c)
    up = np.where(d > 0, d, 0.0); dn = np.where(d < 0, -d, 0.0)
    au = rmean(up, k); ad = rmean(dn, k)
    out[1:] = 100.0 - 100.0 / (1.0 + au / np.maximum(ad, 1e-12))
    return out


def atr(o, h, l, c, k=14):
    n = len(c)
    tr = np.full(n, np.nan)
    if n > 1:
        tr[1:] = np.maximum(h[1:] - l[1:], np.maximum(np.abs(h[1:] - c[:-1]), np.abs(l[1:] - c[:-1])))
        tr[0] = h[0] - l[0]
    return rmean(tr, k)


def load_market(mkt):
    conn = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    q = ("SELECT symbol, name, date, open, high, low, close, volume FROM daily WHERE market IN (%s) "
         "ORDER BY symbol, date") % ("'US'" if mkt == "US" else "'KOSPI','KOSDAQ'")
    rows = conn.execute(q).fetchall()
    conn.close()
    by = {}
    for sym, name, d, o, h, l, c, v in rows:
        by.setdefault(sym, dict(name=name, d=[], o=[], h=[], l=[], c=[], v=[]))
        s = by[sym]
        if not all(np.isfinite([o, h, l, c, v])):
            continue
        s["d"].append(d); s["o"].append(o); s["h"].append(h); s["l"].append(l)
        s["c"].append(c); s["v"].append(v)
    out = {}
    for sym, s in by.items():
        if len(s["c"]) < 260:
            continue
        if np.median(s["c"]) < MIN_PRICE[mkt]:
            continue
        if mkt == "KR" and PREF.search((s["name"] or "").strip()):
            continue
        out[sym] = dict(name=s["name"], d=np.array(s["d"]),
                        o=np.array(s["o"], np.float64), h=np.array(s["h"], np.float64),
                        l=np.array(s["l"], np.float64), c=np.array(s["c"], np.float64),
                        v=np.array(s["v"], np.float64))
    return out


def features(s):
    o, h, l, c, v = s["o"], s["h"], s["l"], s["c"], s["v"]
    n = len(c)
    F = {}
    F["r1"] = np.r_[np.nan, c[1:] / c[:-1] - 1]
    with np.errstate(divide="ignore", invalid="ignore"):
        prev = lambda k: np.r_[np.full(k, np.nan), c[:-k]]
        for k in (5, 20, 60, 120):
            F[f"r{k}"] = c / prev(k) - 1
        F["sma5"] = rmean(c, 5); F["sma20"] = rmean(c, 20); F["sma50"] = rmean(c, 50)
        F["sma150"] = rmean(c, 150); F["sma200"] = rmean(c, 200)
        F["sma200_20"] = np.r_[np.full(20, np.nan), F["sma200"][:-20]]
        F["hi20"] = rmax_prev(h, 20); F["hi252"] = rmax_prev(h, 252)
        F["lo252"] = rmin_prev(l, 252); F["lo10"] = rmin_prev(l, 10)
        F["atr14"] = atr(o, h, l, c, 14)
        F["atrp"] = F["atr14"] / c * 100
        F["rsi2"] = rsi(c, 2); F["rsi14"] = rsi(c, 14)
        F["v5"] = rmean(v, 5); F["v20"] = rmean(v, 20); F["v50"] = rmean(v, 50)
        F["vratio"] = v / np.maximum(F["v20"], 1e-12)
        F["dry"] = F["v5"] / np.maximum(F["v50"], 1e-12)
        F["rng"] = (h - l) / np.maximum(c, 1e-12) * 100
        F["rng20"] = rstd(F["rng"], 20); F["rng60"] = rstd(F["rng"], 60)
        F["contract"] = F["rng20"] / np.maximum(F["rng60"], 1e-12)
        F["dist_hi252"] = (c / F["hi252"] - 1) * 100
        F["dist_lo252"] = (c / F["lo252"] - 1) * 100
        F["dist_ma50"] = (c / F["sma50"] - 1) * 100
        F["dist_ma200"] = (c / F["sma200"] - 1) * 100
        dn = (F["r1"] < 0).astype(float)
        F["down5"] = rmean(dn, 5)
        F["pos20"] = (c - rmin_prev(l, 20)) / np.maximum(rmax_prev(h, 20) - rmin_prev(l, 20), 1e-12)
    s["F"] = F
    return s


# ── 체결 시뮬레이터 ──────────────────────────────────────────────
def simulate(s, sig, exit_kind, params):
    """sig: bool array(신호일). 다음날 시가 진입. 종목당 동시 1포지션."""
    o, h, l, c = s["o"], s["h"], s["l"], s["c"]
    F = s["F"]
    n = len(c)
    trades = []
    i = 0
    idx = np.flatnonzero(sig)
    last_exit = -1
    for i in idx:
        if i <= last_exit or i + 1 >= n:
            continue
        e = o[i + 1]
        if not np.isfinite(e) or e <= 0:
            continue
        atr0 = F["atr14"][i]
        stop = e * (1 - params.get("stop_pct", 7.0) / 100.0)
        atr_ref = atr0 if np.isfinite(atr0) else e * 0.03
        if params.get("stop_atr"):
            stop = e - params["stop_atr"] * atr_ref
        target = e * (1 + params["tp"] / 100.0) if params.get("tp") else None
        H = params.get("max_hold", 30)
        max_close = e
        exit_px = exit_i = None
        for j in range(i + 1, min(i + 1 + H, n)):
            if exit_kind == "trail" and j > i + 1:
                stop = max(stop, max_close - params["trail_atr"] * atr_ref)
            dj = o[j]
            if dj <= stop:                                  # 갭하락 → 시가 체결
                exit_px, exit_i = dj, j; break
            if target is not None and dj >= target:          # 갭상승 → 시가 체결
                exit_px, exit_i = dj, j; break
            if l[j] <= stop:                                # 장중 손절(동시 도달 시 손절 우선)
                exit_px, exit_i = stop, j; break
            if target is not None and h[j] >= target:
                exit_px, exit_i = target, j; break
            if exit_kind == "ma" and np.isfinite(F["sma5"][j]) and c[j] > F["sma5"][j]:
                exit_px, exit_i = c[j], j; break
            if exit_kind == "donchian" and np.isfinite(F["lo10"][j]) and c[j] < F["lo10"][j]:
                exit_px, exit_i = c[j], j; break
            if exit_kind == "rsi" and np.isfinite(F["rsi2"][j]) and F["rsi2"][j] > 65:
                exit_px, exit_i = c[j], j; break
            max_close = max(max_close, c[j])
        if exit_px is None:
            exit_i = min(i + 1 + H - 1, n - 1)
            exit_px = c[exit_i]
        trades.append(dict(sym=s["sym"], entry_i=i + 1, exit_i=exit_i,
                           entry_date=s["d"][i + 1], exit_date=s["d"][exit_i],
                           gross=(exit_px / e - 1) * 100.0, hold=exit_i - i))
        last_exit = exit_i
    return trades


def signals(s):
    """신호 배열만 계산(부수효과 없음)."""
    F = s["F"]; c, v, h = s["c"], s["v"], s["h"]
    fin = lambda a: np.isfinite(a)
    sig = {}
    # 1) VCP — Minervini 추세 템플릿 + 변동성/거래량 수축 + 피벗 돌파
    trend = (fin(F["sma200"]) & (c > F["sma50"]) & (F["sma50"] > F["sma150"]) & (F["sma150"] > F["sma200"])
             & (F["sma200"] > F["sma200_20"]) & (c >= F["hi252"] * 0.75)
             & (F["dist_lo252"] >= 25.0))
    contract = fin(F["contract"]) & (F["contract"] <= 0.80) & fin(F["dry"]) & (F["dry"] <= 0.95)
    breakout = fin(F["hi20"]) & (c > F["hi20"]) & fin(F["vratio"]) & (F["vratio"] >= 1.5)
    sig["VCP"] = trend & contract & breakout
    # 2) O'Neil 피벗
    sig["ONEIL"] = (fin(F["hi20"]) & (c > F["hi20"]) & (F["dist_hi252"] >= -5.0)
                    & fin(F["vratio"]) & (F["vratio"] >= 2.0) & (c > F["sma50"]))
    # 3) Connors RSI(2)
    sig["RSI2"] = (fin(F["rsi2"]) & fin(F["sma200"]) & (c > F["sma200"]) & (F["rsi2"] <= 10))
    # 4) Turtle / Donchian 20일 돌파
    sig["TURTLE"] = fin(F["hi20"]) & (c > F["hi20"])
    # 5) 거래량 가뭄 + 첫 폭증 양봉
    drymin = np.full(len(c), np.nan)
    d = F["dry"]
    for i in range(len(c)):
        w = d[max(0, i - 9):i + 1]
        if np.isfinite(w).sum() >= 5:
            drymin[i] = np.nanmin(w)
    sig["VDU"] = ((np.nan_to_num(drymin, nan=9) <= 0.60) & (F["r1"] >= 0.03)
                  & fin(F["vratio"]) & (F["vratio"] >= 2.5))
    # ── 변이(견고성 확인용)
    sig["TURTLE_TREND"] = sig["TURTLE"] & fin(F["sma200"]) & (c > F["sma200"])
    sig["VCP_NOVOL"] = trend & contract & fin(F["hi20"]) & (c > F["hi20"])
    sig["ONEIL_V3"] = (fin(F["hi20"]) & (c > F["hi20"]) & (F["dist_hi252"] >= -5.0)
                       & fin(F["vratio"]) & (F["vratio"] >= 3.0) & (c > F["sma50"]))
    sig["RSI2_5"] = (fin(F["rsi2"]) & fin(F["sma200"]) & (c > F["sma200"]) & (F["rsi2"] <= 5))
    return sig


def strategies(s):
    sig = signals(s)
    params = {
        "VCP":    dict(exit_kind="trail", tp=None, stop_atr=2.5, trail_atr=2.5, max_hold=60),
        "ONEIL":  dict(exit_kind="tp", tp=20.0, stop_pct=7.0, max_hold=30),
        "RSI2":   dict(exit_kind="ma", tp=None, stop_pct=8.0, max_hold=10),
        "TURTLE": dict(exit_kind="donchian", tp=None, stop_atr=2.0, max_hold=60),
        "VDU":    dict(exit_kind="tp", tp=8.0, stop_pct=4.0, max_hold=15),
        "TURTLE_TREND": dict(exit_kind="donchian", tp=None, stop_atr=2.0, max_hold=60),
        "VCP_NOVOL": dict(exit_kind="trail", tp=None, stop_atr=2.5, trail_atr=2.5, max_hold=60),
        "ONEIL_V3": dict(exit_kind="tp", tp=20.0, stop_pct=7.0, max_hold=30),
        "RSI2_5":  dict(exit_kind="ma", tp=None, stop_pct=8.0, max_hold=10),
    }
    out = {}
    for k, sg in sig.items():
        p = dict(params[k])
        ek = p.pop("exit_kind")
        out[k] = simulate(s, sg, ek, p)
    return out


# ── 통계 ────────────────────────────────────────────────────────
def stats(trades, cost, day_split_date=None, q_edges=None, horizons=None):
    if not trades:
        return None
    tr = sorted(trades, key=lambda t: t["exit_date"])
    net = np.array([t["gross"] - cost for t in tr])
    ed = [t["entry_date"] for t in tr]
    d = dict(n=len(tr), avg=float(net.mean()), win=float((net > 0).mean() * 100),
             med=float(np.median(net)), std=float(net.std()),
             avg_gross=float(np.mean([t["gross"] for t in tr])),
             hold=float(np.mean([t["hold"] for t in tr])),
             best=float(net.max()), worst=float(net.min()))
    gp = net[net > 0].sum(); gl = -net[net < 0].sum()
    d["pf"] = float(gp / gl) if gl > 0 else None
    eq = np.cumsum(net)
    d["sum"] = float(eq[-1])
    d["maxdd"] = float((np.maximum.accumulate(eq) - eq).max()) if len(eq) else 0.0
    if day_split_date:
        is_m = np.array([x < day_split_date for x in ed])
        d["n_is"] = int(is_m.sum()); d["n_oos"] = int((~is_m).sum())
        d["avg_is"] = float(net[is_m].mean()) if is_m.any() else None
        d["avg_oos"] = float(net[~is_m].mean()) if (~is_m).any() else None
        d["win_is"] = float((net[is_m] > 0).mean() * 100) if is_m.any() else None
        d["win_oos"] = float((net[~is_m] > 0).mean() * 100) if (~is_m).any() else None
    if q_edges:
        qs = []
        for a, b in q_edges:
            m = np.array([(x >= a) and (x < b) for x in ed])
            qs.append(dict(bucket=f"{a[:7]}", n=int(m.sum()),
                           avg=float(net[m].mean()) if m.any() else None))
        d["quarters"] = qs
        d["q_pos"] = sum(1 for x in qs if x["avg"] is not None and x["avg"] > 0)
        d["q_n"] = sum(1 for x in qs if x["n"] > 0)
    return d


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=str(ROOT / "research" / "history_daily_lab.json"))
    a = ap.parse_args(argv)
    t0 = time.time()
    report = dict(generated_at=datetime.now(KST).isoformat(timespec="seconds"), markets={})
    all_res = {}
    for mkt in ("US", "KR"):
        syms = load_market(mkt)
        print(f"[daily:{mkt}] 종목 {len(syms)} · 봉 {sum(len(s['c']) for s in syms.values()):,}", flush=True)
        cost = COST[mkt]
        dates = sorted({x for s in syms.values() for x in s["d"]})
        start = 260                     # 워밍업 이후만 거래 가능
        split_date = dates[start + int((len(dates) - start) * 0.6)]
        # 분기 버킷 경계(워밍업 이후부터)
        q_edges = []
        y0 = int(dates[start][:4]); m0 = int(dates[start][5:7])
        yy, mm = y0, ((m0 - 1) // 3) * 3 + 1
        while f"{yy:04d}-{mm:02d}-01" <= dates[-1]:
            a0 = f"{yy:04d}-{mm:02d}-01"
            mm += 3
            if mm > 12:
                yy += 1; mm -= 12
            q_edges.append((a0, f"{yy:04d}-{mm:02d}-01"))
        # 지문용: 지수 대비 시장 방향
        print(f"[daily:{mkt}] 기간 {dates[0]} ~ {dates[-1]} ({len(dates)}일) 거래가능 {dates[start]}~ IS<{split_date} 분기 {len(q_edges)}",
              flush=True)
        trades = {k: [] for k in ("VCP", "ONEIL", "RSI2", "TURTLE", "VDU",
                                  "TURTLE_TREND", "VCP_NOVOL", "ONEIL_V3", "RSI2_5")}
        bench = {k: [] for k in trades}
        surge = {10.0: [], 15.0: [], 20.0: []}          # (feature row dict) 리스트
        base_rows = []
        per_day = {}                                     # 날짜 -> 당일 종목수익률(시장 방향)
        nused = 0
        for sym, s in syms.items():
            s["sym"] = sym
            features(s)
            nused += 1
            for d, r in zip(s["d"], s["F"]["r1"]):
                if np.isfinite(r):
                    per_day.setdefault(d, []).append(r)
            res = strategies(s)
            for k in trades:
                trades[k] += res[k]
        # 기준선: 같은 보유기간 무작위 진입 기대치 (전체/IS/OOS 별도)
        HZ = dict(VCP=30, ONEIL=20, RSI2=5, TURTLE=25, VDU=10,
                  TURTLE_TREND=25, VCP_NOVOL=30, ONEIL_V3=20, RSI2_5=5)
        base_by_h = {}
        rets = {}
        for sym, s in syms.items():
            c, o, dts = s["c"], s["o"], s["d"]
            n = len(c)
            for H in set(HZ.values()):
                if n > H + 2:
                    r = (c[H + 1:] / o[1:n - H] - 1) * 100
                    rets.setdefault(H, []).append((r, dts[1:n - H]))
        for H, parts in rets.items():
            arr = np.concatenate([p[0] for p in parts])
            dts = np.concatenate([p[1] for p in parts])
            ok = np.isfinite(arr)
            arr, dts = arr[ok], dts[ok]
            is_m = dts < split_date
            base_by_h[H] = dict(
                n=int(arr.size), avg=float(arr.mean() - cost), win=float((arr > cost).mean() * 100),
                avg_is=float(arr[is_m].mean() - cost) if is_m.any() else None,
                avg_oos=float(arr[~is_m].mean() - cost) if (~is_m).any() else None)
        stats_out = {}
        for k, tr in trades.items():
            st = stats(tr, cost, split_date, q_edges)
            bm = base_by_h.get(HZ[k])
            st["bench"] = bm
            st["horizon"] = HZ[k]
            if bm:
                st["excess"] = round(st["avg"] - bm["avg"], 3)
                if st.get("avg_is") is not None and bm.get("avg_is") is not None:
                    st["excess_is"] = round(st["avg_is"] - bm["avg_is"], 3)
                if st.get("avg_oos") is not None and bm.get("avg_oos") is not None:
                    st["excess_oos"] = round(st["avg_oos"] - bm["avg_oos"], 3)
            stats_out[k] = st
            print(f"[daily:{mkt}] {k:6s} n={st['n']:5d} avg={st['avg']:+.3f}% win={st['win']:.1f}% "
                  f"IS={st['avg_is'] if st['avg_is'] is None else round(st['avg_is'],3)} "
                  f"OOS={st['avg_oos'] if st['avg_oos'] is None else round(st['avg_oos'],3)} "
                  f"초과(IS/OOS)={st.get('excess_is')}/{st.get('excess_oos')} q+={st['q_pos']}/{st['q_n']}",
                  flush=True)
        # ── 폭등 직전 지문: 당일(i) 급등 여부 ← 전일(i-1)까지 관측 가능한 피처
        FP = ["dry", "contract", "dist_hi252", "dist_lo252", "r20", "r5", "rsi2", "rsi14", "atrp",
              "vratio", "pos20", "down5", "dist_ma50", "dist_ma200", "rng20", "r60", "mkt_dir"]
        FP_RAW = [f for f in FP if f != "mkt_dir"]
        mkt_dir = {d: float(np.median(v)) * 100 for d, v in per_day.items() if len(v) >= 20}
        rng = np.random.default_rng(777)
        feat_vals = {f: [] for f in FP_RAW}
        lab = {t: [] for t in surge}
        mkt_dir_vals = []
        for sym, s in syms.items():
            fe = s["F"]
            r1 = fe["r1"]
            n = len(r1)
            if n <= 262:
                continue
            base_i = np.arange(261, n)
            pick = base_i[rng.random(base_i.size) < 0.15]
            if pick.size == 0:
                continue
            for f in FP_RAW:
                feat_vals[f].append(fe[f][pick - 1].astype(np.float64))
            for t in surge:
                lab[t].append((r1[pick] * 100 >= t).astype(np.float32))
            mkt_dir_vals.append(np.array([mkt_dir.get(s["d"][i], np.nan) for i in pick]))

        def cat(lst):
            lst = [x for x in lst if x.size]
            return np.concatenate(lst) if lst else np.array([])

        FV = {f: cat(feat_vals[f]) for f in FP_RAW}
        FV["mkt_dir"] = cat(mkt_dir_vals)
        LAB = {t: cat(lab[t]) for t in surge}
        print(f"[daily:{mkt}] 지문 표본 {FV[FP[0]].size:,}일", flush=True)
        fp_out = {}
        for f in FP:
            v = FV[f]
            ok = np.isfinite(v)
            if ok.sum() < 500:
                continue
            vv = v[ok]
            qs = np.percentile(vv, [10, 25, 50, 75, 90])
            edges = [(-np.inf, qs[0]), (qs[0], qs[1]), (qs[1], qs[2]), (qs[2], qs[3]),
                     (qs[3], qs[4]), (qs[4], np.inf)]
            tags = ["P0-10", "P10-25", "P25-50", "P50-75", "P75-90", "P90-100"]
            out = []
            for t in (10.0, 15.0):
                y = LAB[t][ok]
                base_rate = float(y.mean() * 100)
                rr = []
                for (lo, hi), tg in zip(edges, tags):
                    m = (vv >= lo) & (vv < hi)
                    rr.append(dict(bucket=tg, n=int(m.sum()),
                                   rate=float(y[m].mean() * 100) if m.any() else None,
                                   lift=float(y[m].mean() * 100 / base_rate) if m.any() and base_rate else None))
                out.append(dict(threshold=t, base_rate=base_rate, rows=rr))
            fp_out[f] = out
        # 지문 요약: +10% 기준 lift 상위
        fp_summary = []
        for f, outs in fp_out.items():
            o10 = outs[0]
            best = max((r for r in o10["rows"] if r["lift"]), key=lambda r: r["lift"], default=None)
            worst = min((r for r in o10["rows"] if r["lift"]), key=lambda r: r["lift"], default=None)
            fp_summary.append(dict(feat=f, base=o10["base_rate"], best=best, worst=worst, detail=outs))
        fp_summary.sort(key=lambda x: -(x["best"]["lift"] if x["best"] else 0))
        report["markets"][mkt] = dict(symbols=nused, bars=int(sum(len(s["c"]) for s in syms.values())),
                                      dates=[dates[0], dates[-1]], n_dates=len(dates), split_date=split_date,
                                      strategies=stats_out, baseline=base_by_h,
                                      fingerprint=fp_summary, cost=cost)
    Path(a.out).write_text(json.dumps(report, ensure_ascii=False, indent=1))
    print(f"[daily] done {a.out} ({time.time()-t0:.0f}s)")


if __name__ == "__main__":
    main()
