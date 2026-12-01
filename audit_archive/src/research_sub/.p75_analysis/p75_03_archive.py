#!/usr/bin/env python3
"""P75 3단계 — 90일 공식 1분봉 아카이브(research/.p64_long_data/day/*.parquet) 급등 사건 추출.

2GB RAM 제약 때문에 7일 청크 + 앞뒤 3시간 겹침으로 읽고, 겹침 구간 사건은
(market, ts) 중복 제거 후 60분 쿨다운을 전역으로 다시 적용한다.
"""
import os, glob, json, time
from datetime import datetime, timezone, timedelta
import numpy as np
import polars as pl

ROOT = "<WORKSPACE>"
OUT = f"{ROOT}/research/.p75_analysis/out"
DAY = f"{ROOT}/research/.p64_long_data/day"
KST = timezone(timedelta(hours=9))
W, COOLDOWN, MAXFILL, THR = 30, 3600, 3600, 0.05

files = sorted(glob.glob(f"{DAY}/*.parquet"))
files = [f for f in files if "_index" not in f]
print("files", len(files), files[0], files[-1])

def feat(c, h, l, v, i):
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
    return f

CHUNK = 7
allev = []
t0 = time.time()
tot_rows = 0
cov_rows_by_day = {}
for s in range(0, len(files), CHUNK):
    grp = files[s:s + CHUNK]
    lo_day = (datetime.strptime(os.path.basename(grp[0])[:8], "%Y%m%d") - timedelta(days=1))
    hi_day = (datetime.strptime(os.path.basename(grp[-1])[:8], "%Y%m%d") + timedelta(days=2))
    lo_ts = int(lo_day.timestamp()); hi_ts = int(hi_day.timestamp())
    parts = []
    for f in grp:
        df = pl.read_parquet(f)
        tot_rows += df.height
        cov_rows_by_day[os.path.basename(f)[:8]] = df.height
        # 하루 앞뒤 겹침: 이전 파일(최대 1일)과 다음 파일(1일)도 붙인다
        parts.append(df)
    # 앞뒤 겹침용 이웃 파일
    idx0 = files.index(grp[0]); idx1 = files.index(grp[-1])
    for j in (idx0 - 1, idx1 + 1):
        if 0 <= j < len(files):
            parts.append(pl.read_parquet(files[j]))
    df = pl.concat(parts).unique(subset=["market", "ts"]).sort(["market", "ts"])
    df = df.with_columns(pl.from_epoch(pl.col("ts"), time_unit="s").alias("_dt"))
    for (mk,), g in df.group_by(["market"], maintain_order=True):
        ts = g["ts"].to_numpy(); h = g["high"].cast(pl.Float64).to_numpy()
        l = g["low"].cast(pl.Float64).to_numpy(); c = g["close"].cast(pl.Float64).to_numpy()
        v = g["acc_trade_volume"].cast(pl.Float64).to_numpy()
        brk = np.where(np.diff(ts) > MAXFILL)[0]
        starts = np.r_[0, brk + 1]; ends = np.r_[brk, len(ts) - 1]
        for a, e in zip(starts, ends):
            m = e - a + 1
            if m < W + 6:
                continue
            hh = h[a:e + 1]; cc = c[a:e + 1]; tt = ts[a:e + 1]; vv = v[a:e + 1]
            gain = np.full(m, -np.inf); cnt = np.zeros(m, int); tvw = np.zeros(m)
            for k in range(1, 31):
                if k >= m: break
                ok = np.zeros(m, bool); ok[:m - k] = (tt[k:] - tt[:m - k]) <= 1800
                sh = np.full(m, np.nan); sh[:m - k] = hh[k:]
                gk = sh / cc - 1.0
                gain = np.where(ok & (gk > gain), gk, gain); cnt += ok
                vk = np.zeros(m); vk[:m - k] = cc[k:] * vv[k:]
                tvw += np.where(ok, vk, 0.0)
            for i in np.where(np.isfinite(gain) & (gain >= THR) & (cc > 0)
                              & (cnt >= 5) & (tvw >= 1_000_000.0))[0]:
                t = int(ts[a + i])
                if not (lo_ts <= t < hi_ts):
                    continue
                f = feat(c, h, l, v, a + i)
                e2 = min(len(c) - 1, a + i + 60)
                fh = h[a + i + 1:e2 + 1]; fl = l[a + i + 1:e2 + 1]
                allev.append(dict(market=mk, ts=t, gain30=float(gain[i]),
                                  gain60=float(np.max(fh) / cc[i] - 1.0) * 100 if len(fh) else np.nan,
                                  dd60=float(np.min(fl) / cc[i] - 1.0) * 100 if len(fl) else np.nan,
                                  turnover_60=float(np.nansum(c[max(0, a + i - 59):a + i + 1] *
                                                              v[max(0, a + i - 59):a + i + 1])),
                                  hour_kst=datetime.fromtimestamp(t, KST).hour, **f))
    print(f"chunk {s//CHUNK+1}: rows={tot_rows:,} events_raw={len(allev):,} {time.time()-t0:.0f}s")
    del df, parts

print("raw events", len(allev))
df = pl.DataFrame(allev).unique(subset=["market", "ts"]).sort(["market", "ts", "gain30"], descending=[False, False, True])
# 종목 단위 60분 쿨다운
keep = []
last = {}
for row in df.to_dicts():
    k = row["market"]; t = row["ts"]
    if t - last.get(k, -10**18) < COOLDOWN:
        continue
    last[k] = t; keep.append(row)
ev = pl.DataFrame(keep)
ev.write_parquet(f"{OUT}/surges_ARCHIVE.parquet")
days = sorted({datetime.fromtimestamp(int(t), KST).strftime("%Y-%m-%d") for t in ev["ts"].to_list()})
cov = dict(files=len(files), rows=tot_rows, n_markets=ev["market"].n_unique(),
           events=ev.height, first_day=days[0], last_day=days[-1],
           first_day_file=os.path.basename(files[0]), last_day_file=os.path.basename(files[-1]),
           elapsed_sec=round(time.time() - t0, 1),
           rows_per_day={k: v for k, v in sorted(cov_rows_by_day.items())})
json.dump(cov, open(f"{OUT}/coverage_archive.json", "w"), ensure_ascii=False, indent=1)
print(json.dumps({k: v for k, v in cov.items() if k != "rows_per_day"}, ensure_ascii=False, indent=1))
