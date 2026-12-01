#!/usr/bin/env python3
"""P75 2-B단계 — 급등 사건 재정의(시간창 기준) + 유동성 하한.

기존 초안은 '다음 30봉'을 썼는데, 봉이 성긴 종목에서는 30봉이 수 시간을 덮어
+35% 같은 허수 사건을 만들었다(실측: KRW-IOTA 43.6→43.6). 따라서
  · 창 = 시각 t 이후 30분 이내 봉만 (t < ts <= t+1800)
  · 창 내 봉 수 ≥ 5, 창 내 거래대금 ≥ 종목 유동성 하한
  · 사건 = 그 창의 최고가 / close[t] - 1 ≥ 5%
로 고친다. 그 외(블록 분리·60분 쿨다운)는 동일.
"""
import sqlite3, os, json, time
from datetime import datetime, timezone, timedelta
import numpy as np
import polars as pl

ROOT = "<WORKSPACE>"
OUT = f"{ROOT}/research/.p75_analysis/out"
KST = timezone(timedelta(hours=9))
W_SEC, COOLDOWN, MAXFILL, THR = 1800, 3600, 3600, 0.05
MIN_BARS_IN_WIN = 5
LIQ = {"UP": 1_000_000.0, "KR": 100_000_000.0, "US": 1_000_000.0}
MARKETS = {
    "UP": dict(db=f"{ROOT}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db", key="market", ts="text"),
    "KR": dict(db=f"{ROOT}/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db", key="symbol", ts="int"),
    "US": dict(db=f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db", key="symbol", ts="int"),
}


def ro(db):
    c = sqlite3.connect(f"file:{db}?mode=ro", uri=True); c.execute("PRAGMA query_only=ON"); return c


def pts(v, kind):
    return int(v) if kind == "int" else int(datetime.strptime(v[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp())


def forward_win(ts, h, c, v, W=W_SEC):
    """각 i 에 대해 (창 최고가, 창 내 봉수, 창 내 거래대금) — 시각 기준."""
    n = len(ts)
    mx = np.full(n, -np.inf); cnt = np.zeros(n, int); tvw = np.zeros(n)
    for k in range(1, 31):
        if k >= n:
            break
        ok = np.zeros(n, bool)
        ok[:n - k] = (ts[k:] - ts[:n - k]) <= W
        hk = np.full(n, -np.inf); hk[:n - k] = h[k:]
        mx = np.where(ok & (hk > mx), hk, mx)
        cnt += ok
        vk = np.zeros(n); vk[:n - k] = c[k:] * v[k:]
        tvw += np.where(ok, vk, 0.0)
    return mx, cnt, tvw


def features_at(c, h, l, v, i, med30=None):
    def ret(k):
        return (c[i] / c[i - k] - 1.0) * 100.0 if i - k >= 0 else np.nan
    f = {f"ret_{k}": ret(k) for k in (5, 15, 30, 60)}
    vm60 = np.nanmean(v[max(0, i - 59):i + 1])
    f["volx_5"] = float(np.nanmean(v[max(0, i - 4):i + 1]) / vm60) if vm60 and vm60 > 0 else np.nan
    f["volx_15"] = float(np.nanmean(v[max(0, i - 14):i + 1]) / vm60) if vm60 and vm60 > 0 else np.nan
    hi5 = np.max(h[max(0, i - 4):i + 1]); lo5 = np.min(l[max(0, i - 4):i + 1])
    hi60 = np.max(h[max(0, i - 59):i + 1]); lo60 = np.min(l[max(0, i - 59):i + 1])
    f["rng5_pct"] = (hi5 / lo5 - 1.0) * 100.0 if lo5 > 0 else np.nan
    f["rng60_pct"] = (hi60 / lo60 - 1.0) * 100.0 if lo60 > 0 else np.nan
    f["rng_comp"] = ((hi5 - lo5) / (hi60 - lo60)) if (hi60 - lo60) > 0 else np.nan
    f["atr_pct_60"] = ((hi60 - lo60) / c[i]) * 100.0 if c[i] > 0 else np.nan
    f["dist_hi60"] = (c[i] / hi60 - 1.0) * 100.0 if hi60 > 0 else np.nan
    rng = hi5 - lo5
    f["upper_wick_5"] = ((hi5 - c[i]) / rng * 100.0) if rng > 0 else np.nan
    f["close_pos_5"] = ((c[i] - lo5) / rng) if rng > 0 else np.nan
    f["turnover_60"] = float(np.nansum(c[max(0, i - 59):i + 1] * v[max(0, i - 59):i + 1]))
    return f


def process(market, cfg, log=print):
    t0 = time.time()
    c = ro(cfg["db"]); key = cfg["key"]; kind = cfg["ts"]
    syms = [r[0] for r in c.execute(f"SELECT DISTINCT {key} FROM candles_1m ORDER BY {key}")]
    rows_out, buckets = [], {}
    cov = dict(symbols=len(syms), bars=0, tmin=None, tmax=None, symbols_with_bars=0,
               blocks=0, events=0, dropped_low_liq=0, dropped_sparse=0)
    for s in syms:
        rr = c.execute(f"SELECT ts_utc, high, low, close, volume FROM candles_1m WHERE {key}=? ORDER BY ts_utc", (s,)).fetchall()
        if not rr:
            continue
        ts = np.array([pts(r[0], kind) for r in rr], np.int64)
        h = np.array([r[1] for r in rr], float); l = np.array([r[2] for r in rr], float)
        cl = np.array([r[3] for r in rr], float); v = np.array([r[4] for r in rr], float)
        cov["bars"] += len(ts); cov["symbols_with_bars"] += 1
        cov["tmin"] = int(ts.min()) if cov["tmin"] is None else min(cov["tmin"], int(ts.min()))
        cov["tmax"] = int(ts.max()) if cov["tmax"] is None else max(cov["tmax"], int(ts.max()))
        b = {}
        for i in range(len(ts)):
            b[int(ts[i] // 1800)] = cl[i]
        buckets[s] = b
        brk = np.where(np.diff(ts) > MAXFILL)[0]
        starts = np.r_[0, brk + 1]; ends = np.r_[brk, len(ts) - 1]
        cov["blocks"] += len(starts)
        for a, e in zip(starts, ends):
            sl = slice(a, e + 1)
            if e - a + 1 < 31:
                continue
            mx, cnt, tvw = forward_win(ts[sl], h[sl], cl[sl], v[sl])
            g = mx / np.where(cl[sl] > 0, cl[sl], np.nan) - 1.0
            idx = np.where((g >= THR) & np.isfinite(g))[0]
            for i in idx:
                if cnt[i] < MIN_BARS_IN_WIN:
                    cov["dropped_sparse"] += 1; continue
                if tvw[i] < LIQ[market]:
                    cov["dropped_low_liq"] += 1; continue
                gi = a + i
                f = features_at(cl, h, l, v, gi)
                if not (f["turnover_60"] >= LIQ[market]):
                    cov["dropped_low_liq"] += 1; continue
                rows_out.append(dict(market=market, symbol=s, ts=int(ts[gi]),
                                     ts_kst=datetime.fromtimestamp(int(ts[gi]), KST).strftime("%Y-%m-%d %H:%M"),
                                     hour_kst=datetime.fromtimestamp(int(ts[gi]), KST).hour,
                                     gain30=float(g[i]), win_bars=int(cnt[i]), win_turnover=float(tvw[i]),
                                     close=float(cl[gi]), **f))
        if cov["bars"] % 1_000_000 < 200_000:
            log(f"  {market} {cov['bars']:,} bars, raw={len(rows_out):,} {time.time()-t0:.0f}s")
    c.close()
    df = pl.DataFrame(rows_out).sort(["symbol", "ts"]) if rows_out else pl.DataFrame()
    # 종목별 60분 쿨다운 + 시장 동조(30분 버킷 중앙 수익률)
    if df.height:
        keep = []
        last = {}
        for r in df.sort(["symbol", "ts", "gain30"], descending=[False, False, True]).to_dicts():
            k = r["symbol"]
            if r["ts"] - last.get(k, -10**18) < COOLDOWN:
                continue
            last[k] = r["ts"]; keep.append(r)
        df = pl.DataFrame(keep)
        allb = sorted({b for m in buckets.values() for b in m})
        pos = {b: i for i, b in enumerate(allb)}
        mat = np.full((len(allb), len(buckets)), np.nan)
        for j, (s, bm) in enumerate(buckets.items()):
            for b, px in bm.items():
                mat[pos[b], j] = px
        med = np.full(len(allb), np.nan)
        for i in range(1, len(allb)):
            a_, b_ = mat[i - 1], mat[i]
            ok = np.isfinite(a_) & np.isfinite(b_) & (a_ > 0)
            if ok.sum() >= 20:
                med[i] = float(np.median(b_[ok] / a_[ok] - 1)) * 100
        bk = (df["ts"] // 1800).to_numpy()
        df = df.with_columns(pl.Series("mkt_medret_30", [med[pos[b]] for b in bk]))
        df = df.with_columns((pl.col("ret_30") - pl.col("mkt_medret_30")).alias("rel_str30"))
        df.write_parquet(f"{OUT}/surges_{market}.parquet")
    cov.update(events=int(df.height) if df.height else 0,
               tmin_kst=datetime.fromtimestamp(cov["tmin"], KST).strftime("%Y-%m-%d %H:%M") if cov["tmin"] else None,
               tmax_kst=datetime.fromtimestamp(cov["tmax"], KST).strftime("%Y-%m-%d %H:%M") if cov["tmax"] else None,
               elapsed_sec=round(time.time() - t0, 1))
    log(market, cov)
    return cov


if __name__ == "__main__":
    import sys
    which = sys.argv[1:] or list(MARKETS)
    covp = f"{OUT}/coverage.json"
    cov = json.load(open(covp)) if os.path.exists(covp) else {}
    for m in which:
        cov[m] = process(m, MARKETS[m])
        json.dump(cov, open(covp, "w"), ensure_ascii=False, indent=1)
