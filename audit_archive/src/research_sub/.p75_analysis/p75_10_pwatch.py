#!/usr/bin/env python3
"""P75 10단계 — GEN3 신호 시점의 동결 WATCH 확률(p_watch) 재계산.

목적: `P76_PWATCH50_SHADOW`(비거래) 가설 — "GEN3 신호 중 p_watch ≥ 0.1022(DEV 중앙)만 남기면
      경제성이 개선되는가" — 를 **동일 시장·동일 기간·동일 비용**으로 비교하기 위한 사전 작업.

모델·특징 정의는 `research/.p61_track_a/frozen_watch_p61.json`(동결)과
`research/p62_causal_watch_entry.py`의 grid_features 를 그대로 옮겼다(재튜닝 0).
입력은 업비트 1분봉 DB(mode=ro) 뿐이며 미래 정보는 쓰지 않는다(특징은 t까지).
"""
import sqlite3, json, os
from datetime import datetime, timezone
import numpy as np

ROOT = "<WORKSPACE>"
OUT = f"{ROOT}/research/.p75_analysis/out"
DB = f"{ROOT}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
FROZEN = f"{ROOT}/research/.p61_track_a/frozen_watch_p61.json"
TICK = 300


def rom(db):
    c = sqlite3.connect(f"file:{db}?mode=ro", uri=True); c.execute("PRAGMA query_only=ON"); return c


def rmean(a, k):
    out = np.full(len(a), np.nan)
    if len(a) >= k:
        cs = np.concatenate([[0.0], np.cumsum(a)])
        out[k - 1:] = (cs[k:] - cs[:-k]) / k
    return out


def rsum(a, k):
    out = np.full(len(a), np.nan)
    if len(a) >= k:
        cs = np.concatenate([[0.0], np.cumsum(a)])
        out[k - 1:] = cs[k:] - cs[:-k]
    return out


def rstd(a, k):
    m = rmean(a, k)
    m2 = rmean(a * a, k)
    return np.sqrt(np.maximum(m2 - m * m, 0.0))


def rmax(a, k):
    out = np.full(len(a), np.nan)
    if len(a) >= k:
        out[k - 1:] = np.max(np.lib.stride_tricks.sliding_window_view(a, k), axis=1)
    return out


def rmin(a, k):
    out = np.full(len(a), np.nan)
    if len(a) >= k:
        out[k - 1:] = np.min(np.lib.stride_tricks.sliding_window_view(a, k), axis=1)
    return out


def shift(a, k):
    out = np.full(len(a), np.nan)
    if k < len(a):
        out[k:] = a[:-k]
    return out


def sym_features(t, o, h, l, c, v):
    """1분 배열 → 1분 그리드 기준 특징(모두 t까지)."""
    n = len(c)
    eps = 1e-12
    ret = lambda k: np.concatenate([np.full(k, np.nan), c[k:] / np.maximum(c[:-k], eps) - 1.0]) if k < n else np.full(n, np.nan)
    lr = np.zeros(n); lr[1:] = np.log(np.maximum(c[1:], eps) / np.maximum(c[:-1], eps))
    vol15 = rstd(lr, 15); vol60 = rstd(lr, 60)
    tv = c * v
    tv5, tv30, tv60, tv120 = rsum(tv, 5), rsum(tv, 30), rsum(tv, 60), rsum(tv, 120)
    tvx = np.where(tv60 / 12.0 > 1e-6, tv5 / np.maximum(tv60 / 12.0, 1e-9), np.nan)
    h15, h30, h60, h120 = rmax(h, 15), rmax(h, 30), rmax(h, 60), rmax(h, 120)
    l5, l10, l15, l30, l60, l120 = rmin(l, 5), rmin(l, 10), rmin(l, 15), rmin(l, 30), rmin(l, 60), rmin(l, 120)
    rng15 = (h15 - l15) / np.maximum(c, eps); rng30 = (h30 - l30) / np.maximum(c, eps)
    rng60 = (h60 - l60) / np.maximum(c, eps); rng120 = (h120 - l120) / np.maximum(c, eps)
    comp = np.where(rng120 > 1e-6, rng15 / np.maximum(rng120, 1e-9), np.nan)
    idx = np.arange(n)
    hl15 = np.where(idx >= 9, (l5 > shift(l5, 5)).astype(float), np.nan)
    l10p1, l10p2 = shift(l10, 10), shift(l10, 20)
    hl30 = np.where(idx >= 29, (l10 > l10p1).astype(float) + (l10p1 > l10p2).astype(float), np.nan)
    ma5, ma20 = rmean(c, 5), rmean(c, 20)
    return {
        "r5": ret(5), "r15": ret(15), "r30": ret(30), "r60": ret(60),
        "tvx": tvx, "ltv60": np.log1p(np.maximum(tv60, 0)), "volx": np.where(vol60 > 1e-9, vol15 / np.maximum(vol60, 1e-12), np.nan),
        "rng15": rng15, "rng30": rng30, "rng60": rng60, "comp": comp,
        "disthi60": c / np.maximum(h60, eps) - 1.0, "disthi120": c / np.maximum(h120, eps) - 1.0,
        "hl15": hl15, "hl30": hl30, "supdist30": c / np.maximum(l30, eps) - 1.0,
        "ma_ratio": ma5 / np.maximum(ma20, eps) - 1.0, "ma20slope15": ma20 / np.maximum(shift(ma20, 15), eps) - 1.0,
        "brk30": c / np.maximum(shift(h30, 1), eps) - 1.0,
        "fill60": rmean(np.ones(n), 60), "vol60": vol60,
    }


def main():
    wm = json.load(open(FROZEN))
    fin = wm["models"]["FINAL"]; feats = wm["features"]
    w = np.asarray(fin["w"], float); mu = np.asarray(fin["mu"], float); sd = np.asarray(fin["sd"], float)
    import polars as pl
    lt = pl.read_parquet(f"{OUT}/ledger_trades.parquet").filter(
        (pl.col("market") == "UP") & pl.col("signal_epoch").is_not_null())
    need = {}
    for r in lt.select(["symbol", "signal_epoch", "track", "pnl_pct", "status"]).to_dicts():
        need.setdefault(r["symbol"], set()).add(int(r["signal_epoch"]) // TICK * TICK)
    c = rom(DB)
    rows, rs_store = [], {}
    for si, (sym, ticks) in enumerate(need.items()):
        rr = c.execute("select ts_utc,open,high,low,close,volume from candles_1m where market=? order by ts_utc", (sym,)).fetchall()
        if not rr:
            continue
        t = np.array([int(datetime.strptime(x[0][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp()) for x in rr], np.int64)
        o = np.array([x[1] for x in rr], float); h = np.array([x[2] for x in rr], float)
        l = np.array([x[3] for x in rr], float); cl = np.array([x[4] for x in rr], float); v = np.array([x[5] for x in rr], float)
        # 1분 그리드(결측 전방채움)
        t0, t1 = int(t[0]), int(t[-1]); n = (t1 - t0) // 60 + 1
        gt = t0 + np.arange(n, dtype=np.int64) * 60
        src = np.clip(np.searchsorted(t, gt, side="right") - 1, 0, None)
        has = t[src] == gt
        gc, gh, gl, go = cl[src], h[src], l[src], o[src]
        gv = np.where(has, v[src], 0.0)
        F = sym_features(gt, go, gh, gl, gc, gv)
        F["fill60"] = rmean(has.astype(float), 60)
        for tick in sorted(ticks):
            i = (tick - t0) // 60
            if i < 120 or i >= n:
                continue
            fr = {k: float(F[k][i]) for k in feats if k in F}
            fr["market"] = sym; fr["tick"] = tick
            for r30 in ("r15", "r30", "r60"):
                pass
            rows.append(fr)
            rs_store.setdefault(tick, {})[sym] = (fr["r15"], fr["r30"], fr["r60"])
    c.close()
    # 횡단면 백분위(rs_pct)
    for r in rows:
        d = rs_store.get(r["tick"], {})
        if len(d) < 20:
            r.update({"rs_pct15": np.nan, "rs_pct30": np.nan, "rs_pct60": np.nan}); continue
        for k, key in ((0, "rs_pct15"), (1, "rs_pct30"), (2, "rs_pct60")):
            arr = np.array([x[k] for x in d.values()], float)
            arr = arr[np.isfinite(arr)]
            mine = r["r15" if k == 0 else ("r30" if k == 1 else "r60")]
            r[key] = float((arr < mine).mean()) if len(arr) and np.isfinite(mine) else np.nan
    # p_watch
    for r in rows:
        x = np.array([r.get(f, np.nan) for f in feats], float)
        z = np.clip((x - mu) / sd, -8, 8)
        z = np.nan_to_num(z, nan=0.0, posinf=8.0, neginf=-8.0)
        r["p_watch"] = float(1 / (1 + np.exp(-np.clip(np.r_[1.0, z] @ w, -30, 30))))
    df = pl.DataFrame(rows)
    df.write_parquet(f"{OUT}/gen3_pwatch.parquet")
    v = df["p_watch"].to_numpy()
    print("n", df.height, "p_watch quantiles",
          {q: round(float(np.nanpercentile(v, q)), 4) for q in (10, 25, 50, 75, 90, 95)})
    print("share >=0.1022:", round(float((v >= 0.1022).mean()), 4))


if __name__ == "__main__":
    main()
