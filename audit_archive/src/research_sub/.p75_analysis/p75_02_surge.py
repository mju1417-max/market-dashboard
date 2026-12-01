#!/usr/bin/env python3
"""P75 2단계 — 1분봉 DB에서 급등 사건(+5%, 30분 창)과 급등 전 특징을 읽기 전용으로 산출.

정의(기존 surge_miner 와 동일 규칙):
  · 같은 거래 블록(간격 60분 초과 시 분리) 안에서
  · gain30(t) = max(high[t+1 .. t+30]) / close[t] - 1  ≥ 0.05  → 사건
  · 종목별 60분 쿨다운 그리디 중복 제거 → "고유 사건"
특징은 모두 시점 t까지의 정보만 사용(미래정보 없음).
출력: out/surges_<market>.parquet, out/coverage.json
"""
import sqlite3, os, sys, json, time
from datetime import datetime, timezone, timedelta
import numpy as np
import polars as pl

ROOT = "<WORKSPACE>"
OUT = f"{ROOT}/research/.p75_analysis/out"
os.makedirs(OUT, exist_ok=True)
KST = timezone(timedelta(hours=9))
W = 30            # 급등 판정 창(분)
COOLDOWN = 3600   # 고유 사건 중복 제거(초)
MAXFILL = 3600    # 블록 분리 임계 간격(초)
SURGE_THR = 0.05

MARKETS = {
    "UP": dict(db=f"{ROOT}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db", key="market", ts="text"),
    "KR": dict(db=f"{ROOT}/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db", key="symbol", ts="int"),
    "US": dict(db=f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db", key="symbol", ts="int"),
}


def ro(db):
    c = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    c.execute("PRAGMA query_only=ON")
    return c


def parse_ts(v, kind):
    if kind == "int":
        return int(v)
    return int(datetime.strptime(v[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp())


def roll_mean(a, k):
    out = np.full(len(a), np.nan)
    if len(a) >= k:
        cs = np.cumsum(np.insert(a, 0, 0.0))
        out[k - 1:] = (cs[k:] - cs[:-k]) / k
    return out


def roll_max(a, k):
    if len(a) < k:
        return np.full(len(a), np.nan)
    out = np.full(len(a), np.nan)
    out[k - 1:] = np.max(np.lib.stride_tricks.sliding_window_view(a, k), axis=1)
    return out


def roll_min(a, k):
    if len(a) < k:
        return np.full(len(a), np.nan)
    out = np.full(len(a), np.nan)
    out[k - 1:] = np.min(np.lib.stride_tricks.sliding_window_view(a, k), axis=1)
    return out


def features_at(c, h, l, v, i):
    """인덱스 i 시점까지의 정보만 사용하는 급등 전 특징."""
    def ret(k):
        if i - k < 0:
            return np.nan
        return (c[i] / c[i - k] - 1.0) * 100.0
    f = {}
    f["ret_5"] = ret(5); f["ret_15"] = ret(15); f["ret_30"] = ret(30); f["ret_60"] = ret(60)
    vm60 = np.nanmean(v[max(0, i - 59):i + 1]) if i >= 0 else np.nan
    f["volx_5"] = (np.nanmean(v[max(0, i - 4):i + 1]) / vm60) if vm60 and vm60 > 0 else np.nan
    f["volx_15"] = (np.nanmean(v[max(0, i - 14):i + 1]) / vm60) if vm60 and vm60 > 0 else np.nan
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
    f["bull_ratio_15"] = float(np.mean(np.diff(c[max(0, i - 15):i + 1]) > 0)) if i >= 2 else np.nan
    return f


def process(market, cfg, log=print):
    t0 = time.time()
    c = ro(cfg["db"]); key = cfg["key"]; kind = cfg["ts"]
    syms = [r[0] for r in c.execute(f"SELECT DISTINCT {key} FROM candles_1m ORDER BY {key}")]
    ev_rows = []
    bucket_closes = {}   # 30분 버킷 종가(시장 동조 계산용)
    cov = dict(symbols=len(syms), bars=0, tmin=None, tmax=None, blocks=0, skipped=0)
    per_sym_bars = []
    for n, s in enumerate(syms):
        rows = c.execute(f"SELECT ts_utc, high, low, close, volume FROM candles_1m WHERE {key}=? ORDER BY ts_utc", (s,)).fetchall()
        if not rows:
            continue
        ts = np.array([parse_ts(r[0], kind) for r in rows], dtype=np.int64)
        h = np.array([r[1] for r in rows], dtype=np.float64)
        l = np.array([r[2] for r in rows], dtype=np.float64)
        cl = np.array([r[3] for r in rows], dtype=np.float64)
        v = np.array([r[4] for r in rows], dtype=np.float64)
        cov["bars"] += len(ts)
        per_sym_bars.append((s, len(ts)))
        lo, hi = int(ts.min()), int(ts.max())
        cov["tmin"] = lo if cov["tmin"] is None else min(cov["tmin"], lo)
        cov["tmax"] = hi if cov["tmax"] is None else max(cov["tmax"], hi)
        # 30분 버킷 종가(시장 동조)
        b = dict()
        for i in range(len(ts)):
            b[int(ts[i] // 1800)] = cl[i]
        bucket_closes[s] = b
        # 블록 분리
        brk = np.where(np.diff(ts) > MAXFILL)[0]
        starts = np.r_[0, brk + 1]; ends = np.r_[brk, len(ts) - 1]
        cov["blocks"] += len(starts)
        cands = []
        for a, e in zip(starts, ends):
            m = e - a + 1
            if m < W + 6:
                cov["skipped"] += 1
                continue
            hh = h[a:e + 1]; cc = cl[a:e + 1]
            gain = np.full(m, -np.inf)
            for k in range(1, W + 1):
                sh = np.full(m, np.nan)
                sh[:m - k] = hh[k:]
                gain = np.maximum(gain, sh / cc - 1.0)
            idx = np.where(np.isfinite(gain) & (gain >= SURGE_THR) & (cc > 0))[0]
            for i in idx:
                cands.append((int(ts[a + i]), a + i, float(gain[i])))
        if not cands:
            continue
        cands.sort()
        last = -10 ** 18
        for (t, i, g) in cands:
            if t - last < COOLDOWN:
                continue
            last = t
            f = features_at(cl, h, l, v, i)
            # 사후 결과(미래 정보 — 라벨용으로만 사용)
            e = min(len(cl) - 1, i + 60)
            fut_h = h[i + 1:e + 1]; fut_l = l[i + 1:e + 1]
            ev_rows.append(dict(
                market=market, symbol=s, ts=t,
                ts_kst=datetime.fromtimestamp(t, KST).strftime("%Y-%m-%d %H:%M"),
                hour_kst=datetime.fromtimestamp(t, KST).hour,
                weekday=datetime.fromtimestamp(t, KST).weekday(),
                gain30=g,
                gain60=(float(np.max(fut_h) / cl[i] - 1.0) * 100 if len(fut_h) else np.nan),
                dd60=(float(np.min(fut_l) / cl[i] - 1.0) * 100 if len(fut_l) else np.nan),
                close=float(cl[i]),
                turnover_60=float(np.nansum(cl[i - 59:i + 1] * v[i - 59:i + 1])),
                **{k: float(x) for k, x in f.items()},
            ))
        if (n + 1) % 500 == 0:
            log(f"  {market} {n+1}/{len(syms)} events={len(ev_rows)} {time.time()-t0:.0f}s")
    c.close()
    df = pl.DataFrame(ev_rows) if ev_rows else pl.DataFrame()
    # 시장 동조: 30분 버킷별 종목 중앙 수익률
    if bucket_closes:
        allb = sorted({b for m in bucket_closes.values() for b in m})
        pos = {b: i for i, b in enumerate(allb)}
        mat = np.full((len(allb), len(bucket_closes)), np.nan)
        for j, s in enumerate(bucket_closes):
            for b, px in bucket_closes[s].items():
                mat[pos[b], j] = px
        med30 = np.full(len(allb), np.nan)
        for i in range(len(allb)):
            prev = mat[max(0, i - 1)]
            cur = mat[i]
            ok = np.isfinite(prev) & np.isfinite(cur) & (prev > 0)
            if ok.sum() >= 20:
                med30[i] = float(np.median(cur[ok] / prev[ok] - 1.0)) * 100
        if df.height:
            bk = (df["ts"] // 1800).to_numpy()
            mm = np.array([med30[pos[b]] if b in pos else np.nan for b in bk])
            df = df.with_columns(pl.Series("mkt_medret_30", mm))
            df = df.with_columns((pl.col("ret_30") - pl.col("mkt_medret_30")).alias("rel_str30"))
    if df.height:
        df.write_parquet(f"{OUT}/surges_{market}.parquet")
    cov.update(events=int(df.height) if df.height else 0, elapsed_sec=round(time.time() - t0, 1),
               tmin_kst=datetime.fromtimestamp(cov["tmin"], KST).strftime("%Y-%m-%d %H:%M") if cov["tmin"] else None,
               tmax_kst=datetime.fromtimestamp(cov["tmax"], KST).strftime("%Y-%m-%d %H:%M") if cov["tmax"] else None,
               n_syms_with_data=len(per_sym_bars))
    log(f"{market} done: {cov}")
    return cov


if __name__ == "__main__":
    which = sys.argv[1:] or list(MARKETS)
    covp = f"{OUT}/coverage.json"
    cov = json.load(open(covp)) if os.path.exists(covp) else {}
    for m in which:
        cov[m] = process(m, MARKETS[m])
        json.dump(cov, open(covp, "w"), ensure_ascii=False, indent=1)
    print(json.dumps(cov, ensure_ascii=False, indent=1))
