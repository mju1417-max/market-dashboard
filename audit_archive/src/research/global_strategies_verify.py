#!/usr/bin/env python3
"""global_strategies_verify.py — 6대 기법 성적표 **독립 재계산** 검증

목적: `global_strategies_lab.py`와 **다른 코드 경로**(pandas·명시적 for 루프)로
      주요 성적표 숫자를 처음부터 다시 계산해 대조한다. 같은 DB만 공유한다.

검증 대상(시장별)
  · LW_K05_D1     래리 윌리엄스 k=0.5 당일청산 (트리거 레벨 장중 체결)
  · ICH_H20       일목균형표 첫 구름돌파 + 20일 시간청산
  · BB_SQ         볼린저 스퀴즈 돌파 (중심선 이탈 청산)
  · ELDER_FI      엘더 Force Index 반전 (MA20 이탈 청산 + 2ATR 손절)
  · DM_12M        듀얼 모멘텀(12M, 상위 50, 월간)
  · KR_DUAL_STRONG 외인+기관 3일 양매수 + 20일 신고가 돌파
  · LW_UP_K5      업비트 1분봉 LW k=0.5 당일청산

사용: python3 research/global_strategies_verify.py [--out research/global_strategies_verify.json]
"""
from __future__ import annotations

import argparse
import json
import re
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
DB = ROOT / "research" / "history_data.db"
KRDB = ROOT / "research" / "kr_alpha.db"
KST = timezone(timedelta(hours=9))
COST = {"US": 0.10, "KR": 0.41, "UP": 0.20, "KRSUP": 0.41}
PREF = pd.Series(dtype=bool)


def q(sql, db=DB, **kw):
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    df = pd.read_sql_query(sql, con, **kw)
    con.close()
    return df


def fix_splits(df):
    """미조정 분할 점프(단순 분할비) 보정 — 랩과 독립적으로 다시 구현"""
    c = df["close"].to_numpy(float)
    n = len(c)
    if n < 3:
        return df
    ratio = c[1:] / c[:-1]
    flags = np.zeros(n, bool)
    for t in range(1, n):
        x = ratio[t - 1]
        if not np.isfinite(x) or abs(x - 1) <= 0.33:
            continue
        for p in range(2, 13):
            for qq in range(1, 13):
                if p == qq:
                    continue
                if abs(x / (p / qq) - 1) < 0.012:
                    flags[t] = True
                    break
            if flags[t]:
                break
    if not flags.any():
        return df
    adj = np.ones(n)
    cum = 1.0
    for t in range(n - 1, 0, -1):
        adj[t] = cum
        if flags[t]:
            cum *= ratio[t - 1]
    adj[0] = cum
    out = df.copy()
    for col in ("open", "high", "low", "close"):
        out[col] = out[col].to_numpy(float) * adj
    return out


def load_market(mkt):
    where = "'US'" if mkt == "US" else "'KOSPI','KOSDAQ'"
    df = q(f"SELECT symbol,name,date,open,high,low,close,volume FROM daily WHERE market IN ({where}) ORDER BY symbol,date")
    out = {}
    for sym, g in df.groupby("symbol", sort=True):
        g = g.reset_index(drop=True)
        if len(g) < 60:
            continue
        if g["close"].median() < (1.0 if mkt == "US" else 1000.0):
            continue
        if mkt != "US" and re.search(r"\d?우[BC]?$", str(g["name"].iloc[0]).strip()):
            continue
        g = fix_splits(g)
        g = g[["date", "open", "high", "low", "close", "volume"]].reset_index(drop=True)
        out[sym] = g
    return out


def dates_of(syms):
    ds = sorted({d for g in syms.values() for d in g["date"]})
    return ds


def bench_by_date(syms, H, liq):
    """동일 보유기간 기준선: 같은 진입일 전 종목 평균(유동성 필터)"""
    acc = {}
    for g in syms.values():
        o = g["open"].to_numpy(float); c = g["close"].to_numpy(float)
        dts = g["date"].to_numpy(); dv = (g["close"] * g["volume"]).rolling(20).mean().to_numpy(float)
        n = len(c)
        for t in range(1, n - H + 1):
            if not np.isfinite(o[t]) or o[t] <= 0 or not np.isfinite(c[t + H - 1]):
                continue
            if not (np.isfinite(dv[t]) and dv[t] >= liq):
                continue
            r = (c[t + H - 1] / o[t] - 1) * 100.0
            a = acc.setdefault(dts[t], [0.0, 0])
            a[0] += r; a[1] += 1
    return {d: v[0] / v[1] for d, v in acc.items() if v[1] > 0}


def agg(trades, cost, split_date, bench, label):
    if not trades:
        return None
    dates = [t[0] for t in trades]
    net = np.array([t[1] for t in trades]) - cost
    b = np.array([bench.get(d, np.nan) - cost for d in dates], float)
    ism = np.array([d < split_date for d in dates])
    ok = np.isfinite(b)
    res = dict(label=label, n=len(net), avg=round(float(net.mean()), 3),
               win=round(float((net > 0).mean() * 100), 1),
               pf=round(float(net[net > 0].sum() / -net[net < 0].sum()), 3) if (net < 0).any() else None,
               avg_is=round(float(net[ism].mean()), 3) if ism.any() else None,
               avg_oos=round(float(net[~ism].mean()), 3) if (~ism).any() else None,
               alpha=round(float((net[ok] - b[ok]).mean()), 3) if ok.any() else None,
               alpha_is=round(float((net[ism & ok] - b[ism & ok]).mean()), 3) if (ism & ok).any() else None,
               alpha_oos=round(float((net[~ism & ok] - b[~ism & ok]).mean()), 3) if (~ism & ok).any() else None)
    return res


def atr14(g):
    h = g["high"].to_numpy(float); l = g["low"].to_numpy(float); c = g["close"].to_numpy(float)
    pc = np.r_[np.nan, c[:-1]]
    tr = np.maximum(h - l, np.maximum(np.abs(h - pc), np.abs(l - pc)))
    tr[0] = h[0] - l[0]
    return pd.Series(tr).rolling(14).mean().to_numpy()


def verify_ich(syms, mkt, H=20, vsplit=None):
    """일목: 전환>기준 & 종가 > 구름상단 첫 돌파 + 거래량 1.3배 → 다음날 시가, H일 뒤 종가"""
    cost = COST[mkt]; liq = 5e5 if mkt == "US" else 3e8
    trades = []
    for sym, g in syms.items():
        c = g["close"].to_numpy(float); h = g["high"].to_numpy(float); l = g["low"].to_numpy(float)
        o = g["open"].to_numpy(float); v = g["volume"].to_numpy(float); dts = g["date"].to_numpy()
        n = len(c)
        ten = (pd.Series(h).rolling(9).max().to_numpy() + pd.Series(l).rolling(9).min().to_numpy()) / 2
        kij = (pd.Series(h).rolling(26).max().to_numpy() + pd.Series(l).rolling(26).min().to_numpy()) / 2
        mid52 = (pd.Series(h).rolling(52).max().to_numpy() + pd.Series(l).rolling(52).min().to_numpy()) / 2
        sA = np.full(n, np.nan); sB = np.full(n, np.nan)
        sA[26:] = (ten + kij)[:-26] / 2 if n > 26 else np.nan
        sB[26:] = mid52[:-26] if n > 26 else np.nan
        top = np.maximum(sA, sB)
        vol20 = pd.Series(v).rolling(20).mean().to_numpy()
        dv20 = (g["close"] * g["volume"]).rolling(20).mean().to_numpy(float)
        last_exit = -1
        for i in range(27, n - H):
            if i <= last_exit:
                continue
            if not (ten[i] > kij[i] and np.isfinite(top[i]) and c[i] > top[i]):
                continue
            if np.isfinite(top[i - 1]) and c[i - 1] > top[i - 1] and ten[i - 1] > kij[i - 1]:
                continue
            if not (vol20[i] > 0 and v[i] >= 1.3 * vol20[i]):
                continue
            if not (np.isfinite(dv20[i]) and dv20[i] >= liq):
                continue
            e, x = o[i + 1], c[i + H]
            if not (np.isfinite(e) and e > 0):
                continue
            trades.append((dts[i + 1], (x / e - 1) * 100))
            last_exit = i + H
    return trades


def verify_bb(syms, mkt):
    """볼린저 스퀴즈: BBW 60일 하위15% 후 상단 첫 돌파 + 거래량1.3 → 다음날 시가, 중심선 이탈/40일"""
    cost = COST[mkt]; liq = 5e5 if mkt == "US" else 3e8
    trades = []
    for sym, g in syms.items():
        c = g["close"].to_numpy(float); h = g["high"].to_numpy(float); l = g["low"].to_numpy(float)
        o = g["open"].to_numpy(float); v = g["volume"].to_numpy(float); dts = g["date"].to_numpy()
        n = len(c)
        mid = pd.Series(c).rolling(20).mean()
        sd = pd.Series(c).rolling(20).std(ddof=0)
        up = (mid + 2 * sd).to_numpy(); mid = mid.to_numpy()
        bbw = (up - (mid - 2 * sd.to_numpy())) / np.maximum(mid, 1e-12) * 100
        # 60일 내 백분위(현재값 포함, 과거만)
        rank = np.full(n, np.nan)
        for i in range(59, n):
            w = bbw[i - 59:i + 1]
            if np.isfinite(w[-1]) and np.isfinite(w).sum() > 30:
                rank[i] = (np.nansum(w <= w[-1])) / np.isfinite(w).sum() * 100
        vol20 = pd.Series(v).rolling(20).mean().to_numpy()
        dv20 = (g["close"] * g["volume"]).rolling(20).mean().to_numpy(float)
        a = atr14(g)
        last_exit = -1
        for i in range(60, n - 40):
            if i <= last_exit:
                continue
            if not (np.isfinite(up[i]) and c[i] > up[i]):
                continue
            if np.isfinite(up[i - 1]) and c[i - 1] > up[i - 1]:
                continue
            sq = any(np.isfinite(rank[i - k]) and rank[i - k] <= 15 for k in range(1, 6))
            if not sq:
                continue
            if not (vol20[i] > 0 and v[i] >= 1.3 * vol20[i]):
                continue
            if not (np.isfinite(dv20[i]) and dv20[i] >= liq):
                continue
            e = o[i + 1]
            if not (np.isfinite(e) and e > 0):
                continue
            stop = e - 2.0 * (a[i] if np.isfinite(a[i]) else e * 0.02)
            x = None; ex = i + 40
            for j in range(i + 1, i + 41):
                if j > i + 1 and o[j] <= stop:
                    x, ex = o[j], j; break
                if l[j] <= stop:
                    x, ex = stop, j; break
                if j > i + 1 and c[j] < mid[j]:
                    x, ex = c[j], j; break
            if x is None:
                x = c[i + 40]
            trades.append((dts[i + 1], (x / e - 1) * 100))
            last_exit = ex
    return trades


def verify_elder(syms, mkt):
    """엘더: EMA20>EMA60 & EMA20 상승 + FI(2) 음→양 + 당일 고가 돌파 → 다음날 시가, MA20 이탈/2ATR/30일"""
    cost = COST[mkt]; liq = 5e5 if mkt == "US" else 3e8
    trades = []
    for sym, g in syms.items():
        c = g["close"].to_numpy(float); h = g["high"].to_numpy(float); l = g["low"].to_numpy(float)
        o = g["open"].to_numpy(float); v = g["volume"].to_numpy(float); dts = g["date"].to_numpy()
        n = len(c)
        e20 = pd.Series(c).ewm(span=20, adjust=False).mean().to_numpy()
        e60 = pd.Series(c).ewm(span=60, adjust=False).mean().to_numpy()
        dv20 = (g["close"] * g["volume"]).rolling(20).mean().to_numpy(float)
        ma20 = pd.Series(c).rolling(20).mean().to_numpy()
        a14 = atr14(g)
        fi = (c - np.r_[np.nan, c[:-1]]) * v
        fi[0] = 0.0
        fi2 = pd.Series(fi).ewm(span=2, adjust=False).mean().to_numpy()
        last_exit = -1
        for i in range(61, n - 30):
            if i <= last_exit:
                continue
            if not (e20[i] > e60[i] and e20[i] > e20[i - 5]):
                continue
            if not (fi2[i] > 0 and fi2[i - 1] <= 0):
                continue
            if not (c[i] > h[i - 1]):
                continue
            if not (np.isfinite(dv20[i]) and dv20[i] >= liq):
                continue
            e = o[i + 1]
            if not (np.isfinite(e) and e > 0):
                continue
            stop = e - 2.0 * (a14[i] if np.isfinite(a14[i]) else e * 0.02)
            x = None; ex = i + 30
            for j in range(i + 1, i + 31):
                if j > i + 1 and o[j] <= stop:
                    x, ex = o[j], j; break
                if l[j] <= stop:
                    x, ex = stop, j; break
                if j > i + 1 and c[j] < ma20[j]:
                    x, ex = c[j], j; break
            if x is None:
                x = c[i + 30]
            trades.append((dts[i + 1], (x / e - 1) * 100))
            last_exit = ex
    return trades


def verify_lw(syms, mkt, k=0.5, H=1):
    """LW: D-1 레인지로 D일 트리거 = D일 시가 + k×레인지, 장중 터치 체결, H일 뒤 종가 청산"""
    liq = 5e5 if mkt == "US" else 3e8
    trades = []
    for sym, g in syms.items():
        c = g["close"].to_numpy(float); h = g["high"].to_numpy(float); l = g["low"].to_numpy(float)
        o = g["open"].to_numpy(float); dts = g["date"].to_numpy()
        dv20 = (g["close"] * g["volume"]).rolling(20).mean().to_numpy(float)
        n = len(c)
        last_exit = -1
        for t in range(1, n - H + 1):
            if t <= last_exit:
                continue
            if not (np.isfinite(dv20[t]) and dv20[t] >= liq):
                continue
            lvl = o[t] + k * (h[t - 1] - l[t - 1])
            if not (h[t] >= lvl):
                continue
            e = o[t] if o[t] > lvl else lvl
            if not (np.isfinite(e) and e > 0):
                continue
            x = c[t + H - 1]
            trades.append((dts[t], (x / e - 1) * 100))
            last_exit = t + H - 1
    return trades


def verify_mom(syms, mkt, look=252, cap=50):
    """듀얼 모멘텀 12M: 월말 종가 신호 → 다음날 시가 진입, 다음 월말 종가 청산, 상위 10%(최대 50)"""
    cost = COST[mkt]; liq = 5e5 if mkt == "US" else 3e8
    ds = dates_of(syms)
    nd = len(ds)
    didx = {d: i for i, d in enumerate(ds)}
    ml = {}
    for i, d in enumerate(ds):
        ml[d[:7]] = i
    reb = sorted(ml.values())
    dcode = {d: i for i, d in enumerate(ds)}
    pos = {}
    for sym, g in syms.items():
        arr = np.full(nd, -1, np.int32)
        codes = [dcode[d] for d in g["date"].to_numpy()]
        arr[codes] = np.arange(len(codes), dtype=np.int32)
        pos[sym] = arr
    dv = {sym: (g["close"] * g["volume"]).rolling(20).mean().to_numpy(float) for sym, g in syms.items()}
    recs = []
    prev = set()
    reb = [i for i in reb if look + 1 <= i < nd - 1]
    for i_k in range(len(reb) - 1):
        dk, nxt = reb[i_k], reb[i_k + 1]
        rows = []
        for sym, g in syms.items():
            p = pos[sym]
            j = int(p[dk]); j2 = int(p[nxt])
            if j < 0 or j2 < 0 or j2 <= j + 1 or j - look < 0:
                continue
            if not (np.isfinite(dv[sym][j]) and dv[sym][j] >= liq):
                continue
            c0 = g["close"].iat[j - look]; c1 = g["close"].iat[j]
            if not (np.isfinite(c0) and c0 > 0):
                continue
            rows.append((c1 / c0 - 1, sym, j, j2))
        if len(rows) < 40:
            continue
        rows.sort(key=lambda x: -x[0])
        kk = min(cap, max(3, int(len(rows) * 0.1)))
        pick = rows[:kk]

        def r_of(lst):
            vv = []
            for r, sym, j, j2 in lst:
                g = syms[sym]
                e = g["open"].iat[j + 1]; x = g["close"].iat[j2]
                if np.isfinite(e) and e > 0:
                    vv.append((x / e - 1) * 100)
            return float(np.mean(vv)) if vv else np.nan
        hold = {p[1] for p in pick}
        to = 1 - len(hold & prev) / max(len(hold), 1)
        recs.append((ds[dk], r_of(pick) - cost * to, r_of(rows) - cost))
        prev = hold
    return recs


def verify_krsup(min_days=3, hold=10):
    """한국 쌍끌이: 외인·기관 3일 연속 양매수 + 3일 합계 ≥ 거래량 1% + 20일 신고가 돌파"""
    con = sqlite3.connect(f"file:{KRDB}?mode=ro", uri=True)
    bars = pd.read_sql_query("SELECT symbol,date,open,high,low,close,volume FROM daily WHERE date>=? ORDER BY symbol,date",
                             con, params=("2025-05-28",))
    sup = pd.read_sql_query("SELECT symbol,date,foreign_net,organ_net FROM supply ORDER BY symbol,date", con)
    uni = pd.read_sql_query("SELECT symbol,name FROM universe", con)
    con.close()
    sup_dates = sorted(sup["date"].unique())
    sup_split = sup_dates[int(len(sup_dates) * 0.6)]
    names = dict(zip(uni["symbol"], uni["name"]))
    trades = []
    for sym, g in bars.groupby("symbol"):
        g = g.reset_index(drop=True)
        if len(g) < 60 or g["close"].median() < 1000:
            continue
        if re.search(r"\d?우[BC]?$", str(names.get(sym, "")).strip()):
            continue
        g = fix_splits(g)
        s = sup[sup["symbol"] == sym]
        if len(s) < 20:
            continue
        m = dict(zip(s["date"], zip(s["foreign_net"], s["organ_net"])))
        o = g["open"].to_numpy(float); h = g["high"].to_numpy(float)
        l = g["low"].to_numpy(float); c = g["close"].to_numpy(float)
        v = g["volume"].to_numpy(float); dts = g["date"].to_numpy()
        dv20 = (g["close"] * g["volume"]).rolling(20).mean().to_numpy(float)
        n = len(c)
        last_exit = -1
        for i in range(21, n - hold - 1):
            if i <= last_exit:
                continue
            if not (np.isfinite(dv20[i]) and dv20[i] >= 3e8):
                continue
            f0, og0 = m.get(dts[i], (np.nan, np.nan))
            if not (np.isfinite(f0) and np.isfinite(og0)):
                continue
            ok_days = 0; sf = 0.0; so = 0.0; sv = 0.0
            for k in range(min_days):
                f, og = m.get(dts[i - k], (np.nan, np.nan))
                if np.isfinite(f) and np.isfinite(og) and f > 0 and og > 0:
                    ok_days += 1
                sf += f if np.isfinite(f) else 0
                so += og if np.isfinite(og) else 0
                sv += v[i - k]
            if ok_days < 1 or not (sf > 0 and so > 0):
                continue
            if not ((sf + so) / max(sv, 1) >= 0.01):
                continue
            if not (c[i] > max(h[i - 20:i])):
                continue
            e = o[i + 1]
            if not (np.isfinite(e) and e > 0):
                continue
            a = atr14(g)
            stop = e - 2.0 * (a[i] if np.isfinite(a[i]) else e * 0.02)
            x = None; ex = i + hold
            for j in range(i + 1, i + hold + 1):
                if j > i + 1 and o[j] <= stop:
                    x, ex = o[j], j; break
                if l[j] <= stop:
                    x, ex = stop, j; break
            if x is None:
                x = c[i + hold]
            trades.append((dts[i + 1], (x / e - 1) * 100))
            last_exit = ex
    return trades, sup_split


def verify_upbit(k=0.5):
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    df = pd.read_sql_query("SELECT market,ts,open,high,low,close FROM upbit_1m ORDER BY market,ts", con)
    con.close()
    df["day"] = ((df["ts"] + 9 * 3600) // 86400).astype(int)
    trades = []
    for mk, g in df.groupby("market"):
        g = g.reset_index(drop=True)
        dopen = g.groupby("day")["open"].first()
        dclose = g.groupby("day")["close"].last()
        dhigh = g.groupby("day")["high"].max()
        dlow = g.groupby("day")["low"].min()
        days = list(dopen.index)
        arr_o = g["open"].to_numpy(float); arr_h = g["high"].to_numpy(float)
        arr_c = g["close"].to_numpy(float); arr_d = g["day"].to_numpy()
        starts = {}
        for i, d in enumerate(arr_d):
            starts.setdefault(int(d), i)
        lo = g.groupby("day").apply(lambda x: x.index[0]).to_dict()
        hi = g.groupby("day").apply(lambda x: x.index[-1]).to_dict()
        for idx in range(1, len(days)):
            d = days[idx]; pd_ = days[idx - 1]
            prng = dhigh[pd_] - dlow[pd_]
            if not np.isfinite(prng) or prng <= 0:
                continue
            a, b = lo[d], hi[d]
            lvl = arr_o[a] + k * prng
            seg = np.flatnonzero(arr_h[a:b + 1] >= lvl)
            if seg.size == 0:
                continue
            j = a + int(seg[0])
            e = arr_o[j] if arr_o[j] > lvl else lvl
            x = arr_c[b]
            trades.append((d, (x / e - 1) * 100))
    return trades


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=str(ROOT / "research" / "global_strategies_verify.json"))
    ap.add_argument("--lab", default=str(ROOT / "research" / "global_strategies_results.json"))
    a = ap.parse_args(argv)
    lab = json.load(open(a.lab))
    out = dict(generated_at=datetime.now(KST).isoformat(timespec="seconds"),
               note="lab과 독립된 pandas 구현으로 재계산. 같은 DB·같은 규칙(분할보정 포함)만 공유", results=[])

    def compare(area, key, res, lab_stats, split_date=None):
        if res is None:
            out["results"].append(dict(area=area, key=key, status="no_trades"))
            return
        row = dict(area=area, key=key, verify=res)
        if lab_stats:
            row["lab"] = {k: lab_stats.get(k) for k in ("n", "avg", "win", "pf", "avg_is", "avg_oos",
                                                        "alpha_match", "alpha_match_is", "alpha_match_oos",
                                                        "alpha", "alpha_is", "alpha_oos", "bench")}
            chk = []
            n_lab = lab_stats.get("n", -1)
            chk.append(abs(res["n"] - n_lab) <= max(3, 0.01 * max(n_lab, 1)))
            for f in ("avg", "avg_oos"):
                exp = lab_stats.get(f)
                chk.append(exp is not None and abs(res[f] - exp) <= 0.03)
            row["match"] = bool(all(chk))
            row["diffs"] = {f: round(res[f] - lab_stats[f], 4) for f in ("n", "avg", "avg_oos")
                            if lab_stats.get(f) is not None}
        out["results"].append(row)
        print(f"[verify:{area}] {key:16s} n={res['n']:6d} avg={res['avg']:+.3f} OOS={res['avg_oos']} "
              f"α={res['alpha']} αOOS={res['alpha_oos']} match={row.get('match')}", flush=True)

    for mkt in ("US", "KR"):
        syms = load_market(mkt)
        ds = dates_of(syms)
        split = ds[int(len(ds) * 0.6)]
        liq = 5e5 if mkt == "US" else 3e8
        m = lab["markets"][mkt]["strategies"]
        print(f"[verify:{mkt}] 종목 {len(syms)} · {ds[0]}~{ds[-1]} · split {split}", flush=True)
        # LW
        tr = verify_lw(syms, mkt)
        b = bench_by_date(syms, 1, liq)
        compare(mkt, "LW_K05_D1", agg(tr, COST[mkt], split, b, "LW"), m.get("LW_K05_D1"))
        # ICH
        tr = verify_ich(syms, mkt)
        hh = m.get("ICH_H20", {}).get("bench_h", 20)
        compare(mkt, "ICH_H20", agg(tr, COST[mkt], split, bench_by_date(syms, hh, liq), "ICH"), m.get("ICH_H20"))
        # BB
        tr = verify_bb(syms, mkt)
        hh = m.get("BB_SQ", {}).get("bench_h", 20)
        compare(mkt, "BB_SQ", agg(tr, COST[mkt], split, bench_by_date(syms, hh, liq), "BB"), m.get("BB_SQ"))
        # ELDER
        tr = verify_elder(syms, mkt)
        hh = m.get("ELDER_FI", {}).get("bench_h", 10)
        compare(mkt, "ELDER_FI", agg(tr, COST[mkt], split, bench_by_date(syms, hh, liq), "ELDER"), m.get("ELDER_FI"))
        # MOM
        recs = verify_mom(syms, mkt)
        net = np.array([r[1] for r in recs]); bmv = np.array([r[2] for r in recs])
        ism = np.array([r[0] < split for r in recs])
        res = dict(label="DM_12M", n=len(net), avg=round(float(net.mean()), 3),
                   win=round(float((net > 0).mean() * 100), 1),
                   avg_is=round(float(net[ism].mean()), 3), avg_oos=round(float(net[~ism].mean()), 3),
                   alpha=round(float((net - bmv).mean()), 3),
                   alpha_is=round(float((net - bmv)[ism].mean()), 3),
                   alpha_oos=round(float((net - bmv)[~ism].mean()), 3))
        lk = lab["markets"][f"{mkt}_MOM"]["strategies"]["DM_12M"]
        row = dict(area=f"{mkt}_MOM", key="DM_12M", verify=res,
                   lab={k: lk.get(k) for k in ("n", "avg", "avg_is", "avg_oos", "alpha", "alpha_is", "alpha_oos")})
        row["match"] = (res["n"] == lk["n"] and abs(res["alpha"] - lk["alpha"]) <= 0.02
                        and abs(res["alpha_oos"] - lk["alpha_oos"]) <= 0.02)
        out["results"].append(row)
        print(f"[verify:{mkt}_MOM] DM_12M n={res['n']} α={res['alpha']} αOOS={res['alpha_oos']} match={row['match']}", flush=True)

    # KRSUP
    tr, split = verify_krsup()
    sup = q("SELECT DISTINCT date FROM supply ORDER BY date", db=KRDB)["date"].tolist()
    syms2, _ = None, None
    # 기준선: kr_alpha 일봉 전체(유동성 3억)
    df = q("SELECT symbol,date,open,high,low,close,volume FROM daily WHERE date>=?", db=KRDB,
           params=("2025-05-28",))
    acc = {}
    for sym, g in df.groupby("symbol"):
        g = g.reset_index(drop=True)
        if len(g) < 60 or g["close"].median() < 1000:
            continue
        g = fix_splits(g)
        o = g["open"].to_numpy(float); c = g["close"].to_numpy(float)
        dts = g["date"].to_numpy(); dv = (g["close"] * g["volume"]).rolling(20).mean().to_numpy(float)
        n = len(c)
        for t in range(1, n - 10 + 1):
            if not np.isfinite(o[t]) or o[t] <= 0 or not (np.isfinite(dv[t]) and dv[t] >= 3e8):
                continue
            r = (c[t + 9] / o[t] - 1) * 100
            ac = acc.setdefault(dts[t], [0.0, 0]); ac[0] += r; ac[1] += 1
    b = {d: v[0] / v[1] for d, v in acc.items() if v[1] > 0}
    compare("KRSUP", "KR_DUAL_STRONG", agg(tr, COST["KRSUP"], split, b, "KRDUAL"),
            lab["markets"]["KRSUP"]["strategies"].get("KR_DUAL_STRONG"))

    # UP
    tr = verify_upbit()
    alld = sorted({t[0] for t in tr})
    # 기준선: 시장-일 시초→종가
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    up = pd.read_sql_query("SELECT market,ts,open,close FROM upbit_1m", con)
    con.close()
    up["day"] = ((up["ts"] + 9 * 3600) // 86400).astype(int)
    g1 = up.groupby(["market", "day"]).agg(o=("open", "first"), c=("close", "last"))
    base = g1.assign(r=(g1["c"] / g1["o"] - 1) * 100).groupby("day")["r"].mean()
    days = sorted(base.index)
    split_day = days[int(len(days) * 0.6)]
    net = np.array([r[1] for r in tr]) - COST["UP"]
    ddl = np.array([r[0] for r in tr])
    ism = ddl < split_day
    bb = np.array([base.get(d, np.nan) - COST["UP"] for d in ddl])
    ok = np.isfinite(bb)
    res = dict(label="LW_UP_K5", n=len(net), avg=round(float(net.mean()), 3),
               win=round(float((net > 0).mean() * 100), 1),
               avg_is=round(float(net[ism].mean()), 3), avg_oos=round(float(net[~ism].mean()), 3),
               alpha_oos=round(float((net[~ism & ok] - bb[~ism & ok]).mean()), 3))
    lk = lab["markets"]["UP"]["strategies"]["LW_UP_K5_1M_DC"]
    row = dict(area="UP", key="LW_UP_K5_1M_DC", verify=res,
               lab={k: lk.get(k) for k in ("n", "avg", "avg_is", "avg_oos", "alpha_oos")})
    row["match"] = res["n"] == lk["n"] and abs(res["avg"] - lk["avg"]) <= 0.02
    out["results"].append(row)
    print(f"[verify:UP] LW_UP_K5 n={res['n']} avg={res['avg']} match={row['match']}", flush=True)

    Path(a.out).write_text(json.dumps(out, ensure_ascii=False, indent=1, default=float))
    nm = sum(1 for r in out["results"] if r.get("match"))
    print(f"[verify] 일치 {nm}/{len(out['results'])} → {a.out}")


if __name__ == "__main__":
    main()
