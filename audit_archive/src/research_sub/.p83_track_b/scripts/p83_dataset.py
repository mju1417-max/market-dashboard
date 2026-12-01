"""Feature/label dataset for the model comparison (UP, official 90-day 1m bars).

15-minute decision grid, all features strictly causal (bars with close <= slot),
labels look forward only:
  y5     : 1 if max(high in (slot, slot+60min]) / close - 1 >= +5%
  fmax60 : that forward max in %
  fmin60 : forward min in %
  t_hit  : minutes to first +5% touch within 120 min (NaN if never)
  net120 : realised net % of entering at the next bar open and exiting at the
           last bar close <= entry+120min, minus 0.20% round trip
Writes artifacts/dataset/part-*.parquet (one row per symbol-slot).
"""
import json, os, time
import numpy as np
import duckdb

HERE = os.path.dirname(os.path.abspath(__file__))
BASE = os.path.dirname(HERE)
ART = os.path.join(BASE, "artifacts")
OUT = os.path.join(ART, "dataset")
OFFICIAL = "<WORKSPACE>/research/.p64_long_data/bars/*.parquet"
COST = 0.20


def kst_day_start(ts):
    return ts - ((ts + 9 * 3600) % 86400)


def build_symbol(con, sym):
    d = con.execute(f"""SELECT ts, open, high, low, close, acc_trade_price tv, acc_trade_volume vol
                        FROM read_parquet('{OFFICIAL}') WHERE market = ? ORDER BY ts""", [sym]).fetchnumpy()
    ts = np.asarray(d["ts"], np.int64)
    o = np.asarray(d["open"], float); h = np.asarray(d["high"], float)
    l = np.asarray(d["low"], float); c = np.asarray(d["close"], float)
    tv = np.asarray(d["tv"], float); vol = np.asarray(d["vol"], float)
    n = len(ts)
    if n < 500:
        return None
    day0 = np.array([kst_day_start(t) for t in ts], np.int64)
    # running day high/low
    dhi = np.empty(n); dlo = np.empty(n)
    seg = np.r_[0, np.flatnonzero(np.diff(day0)) + 1, n]
    for a, b in zip(seg[:-1], seg[1:]):
        dhi[a:b] = np.maximum.accumulate(h[a:b])
        run = np.inf
        for k in range(a, b):
            if 0 < l[k] < run:
                run = l[k]
            dlo[k] = run
    # cumulative sums for windowed turnover
    ctv = np.concatenate([[0.0], np.cumsum(tv)])

    def back_sum(window_s):
        i0 = np.searchsorted(ts, ts - window_s, side="left")
        return ctv[np.arange(n) + 1] - ctv[i0]

    def back_ret(window_s):
        k = np.searchsorted(ts, ts - window_s, side="right") - 1
        r = np.full(n, np.nan)
        ok = (k >= 0) & (c[k] > 0) & (day0[k] == day0)
        r[ok] = (c[ok] / c[k[ok]] - 1.0) * 100.0
        return r

    tv5, tv15, tv60 = back_sum(300), back_sum(900), back_sum(3600)
    r1, r5, r15, r30, r60 = [back_ret(w) for w in (60, 300, 900, 1800, 3600)]
    # 1-minute log-return volatility over the last 60 observed bars
    lr = np.zeros(n)
    lr[1:] = np.log(np.maximum(c[1:], 1e-12) / np.maximum(c[:-1], 1e-12))
    vol60 = np.array([np.std(lr[max(0, i - 60):i + 1]) for i in range(n)]) * 100.0
    # up-bar share last 5
    up = (c > o).astype(float)
    up5 = np.array([up[max(0, i - 4):i + 1].mean() for i in range(n)])
    # forward labels
    idx1h = np.searchsorted(ts, ts + 3600, side="right")
    idx2h = np.searchsorted(ts, ts + 7200, side="right")
    fmax = np.full(n, np.nan); fmin = np.full(n, np.nan)
    for i in range(n):
        a, b = i + 1, idx1h[i]
        if b > a:
            fmax[i] = h[a:b].max(); fmin[i] = l[a:b].min()
    fmax60 = (fmax / c - 1.0) * 100.0
    fmin60 = (fmin / c - 1.0) * 100.0
    # net120 of a filled trade starting at the next bar
    net = np.full(n, np.nan); thit = np.full(n, np.nan)
    for i in range(n):
        j = i + 1
        if j >= n:
            continue
        entry_ts = ts[j]; entry = o[j]
        if entry <= 0 or ts[j] - ts[i] > 900:
            continue
        k = np.searchsorted(ts, entry_ts + 7200, side="right") - 1
        if k < j or ts[k] < entry_ts + 7200 - 3600:
            continue
        net[i] = (c[k] / entry - 1.0) * 100.0 - COST
        b = idx2h[i]
        if b > j:
            hit = np.flatnonzero(h[j:b] >= c[i] * 1.05)
            if len(hit):
                thit[i] = (ts[j + hit[0]] - ts[i]) / 60.0
    # 15-minute grid, at least 60 minutes into the KST day
    grid = np.flatnonzero((ts % 900) == 0)
    grid = grid[(pos_ok := ((ts[grid] - day0[grid]) >= 3600))]
    if len(grid) < 100:
        return None
    pos = np.where(dhi > dlo, (c - dlo) / np.maximum(dhi - dlo, 1e-9), np.nan)
    rows = {
        "symbol": np.array([sym] * len(grid)),
        "ts": ts[grid],
        "day": ((ts[grid] + 9 * 3600) // 86400).astype(np.int32),
        "hour_kst": (((ts[grid] + 9 * 3600) % 86400) // 3600).astype(np.int8),
        "minute_kst": (((ts[grid] + 9 * 3600) % 3600) // 60).astype(np.int8),
        "close": c[grid],
        "pos_day": pos[grid],
        "dist_hi60": ((dhi[grid] - c[grid]) / c[grid] * 100.0),
        "dist_lo60": ((c[grid] - dlo[grid]) / c[grid] * 100.0),
        "ret_1m": r1[grid], "ret_5m": r5[grid], "ret_15m": r15[grid],
        "ret_30m": r30[grid], "ret_60m": r60[grid],
        "tv_5m": tv5[grid], "tv_15m": tv15[grid], "tv_60m": tv60[grid],
        "log_tv60": np.log10(np.maximum(tv60[grid], 1.0)),
        "tv_accel": np.where(tv60[grid] > 0, tv15[grid] * 4.0 / np.maximum(tv60[grid], 1.0), np.nan),
        "vol_60": vol60[grid], "up5": up5[grid],
        "fmax60": fmax60[grid], "fmin60": fmin60[grid], "t_hit": thit[grid],
        "net120": net[grid],
        "y5": (fmax60[grid] >= 5.0).astype(np.int8),
        "y3": (fmax60[grid] >= 3.0).astype(np.int8),
        "y2": (fmax60[grid] >= 2.0).astype(np.int8),
        "y_down3": (fmin60[grid] <= -3.0).astype(np.int8),
    }
    return rows


def main():
    os.makedirs(OUT, exist_ok=True)
    con = duckdb.connect()
    con.execute("SET memory_limit='900MB'")
    con.execute("SET threads=1")
    con.execute(f"SET temp_directory='{os.path.join(BASE,'duckdb_tmp')}'")
    syms = [r[0] for r in con.execute(
        f"SELECT market, count(*) n FROM read_parquet('{OFFICIAL}') GROUP BY 1 HAVING n>2000 ORDER BY 1").fetchall()]
    import pyarrow as pa, pyarrow.parquet as pq
    t0 = time.time()
    done = 0
    for sym in syms:
        p = os.path.join(OUT, f"{sym.replace('/','_')}.parquet")
        if os.path.exists(p):
            done += 1
            continue
        if time.time() - t0 > 240:
            print("time stop", done, "/", len(syms), flush=True)
            break
        r = build_symbol(con, sym)
        if r is None:
            continue
        tbl = pa.table({k: pa.array(v) for k, v in r.items()})
        pq.write_table(tbl, p + ".tmp", compression="zstd")
        os.replace(p + ".tmp", p)
        done += 1
    print("built", done, "of", len(syms), "files", len(os.listdir(OUT)), flush=True)


if __name__ == "__main__":
    main()
