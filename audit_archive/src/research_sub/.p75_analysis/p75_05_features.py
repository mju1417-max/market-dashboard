#!/usr/bin/env python3
"""P75 5단계 — 거래/후보 신호 시점의 '급등 전 특징'을 1분봉 DB에서 재구성(읽기 전용).

대상: ① 전진 원장 signal_ts (out/ledger_trades.parquet)
      ② p62 동결전략 후보 cand_t (research/.p62_causal/executed_ledger.json)
      ③ 시장 동조용 30분 버킷 중앙 수익률(out/mkt_index_<M>.parquet)
출력: out/trades_feat.parquet, out/p62_feat.parquet
"""
import sqlite3, os, json
from datetime import datetime, timezone, timedelta
import numpy as np
import polars as pl

ROOT = "<WORKSPACE>"
OUT = f"{ROOT}/research/.p75_analysis/out"
KST = timezone(timedelta(hours=9))
MAXFILL = 3600
MARKETS = {
    "UP": dict(db=f"{ROOT}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db", key="market", ts="text"),
    "KR": dict(db=f"{ROOT}/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db", key="symbol", ts="int"),
    "US": dict(db=f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db", key="symbol", ts="int"),
}


def ro(db):
    c = sqlite3.connect(f"file:{db}?mode=ro", uri=True); c.execute("PRAGMA query_only=ON"); return c


def pts(v, kind):
    return int(v) if kind == "int" else int(datetime.strptime(str(v)[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp())


def load(conn, key, sym, kind):
    rows = conn.execute(f"SELECT ts_utc, open, high, low, close, volume FROM candles_1m WHERE {key}=? ORDER BY ts_utc", (sym,)).fetchall()
    if not rows:
        return None
    ts = np.array([pts(r[0], kind) for r in rows], dtype=np.int64)
    o = np.array([r[1] for r in rows], float); h = np.array([r[2] for r in rows], float)
    l = np.array([r[3] for r in rows], float); c = np.array([r[4] for r in rows], float)
    v = np.array([r[5] for r in rows], float)
    return ts, o, h, l, c, v


def feats(ts, o, h, l, c, v, t):
    """t 시각(봉 시작 epoch)까지의 정보만 사용."""
    idx = np.searchsorted(ts, t)
    if idx >= len(ts) or ts[idx] != t:
        # 2분 이내 근사 허용
        if idx > 0 and abs(ts[idx - 1] - t) <= 120:
            idx -= 1
        elif idx < len(ts) and abs(ts[idx] - t) <= 120:
            pass
        else:
            return None, None
    i = int(idx)
    out = {}
    for k in (3, 5, 15, 30, 60):
        out[f"ret_{k}"] = (c[i] / c[i - k] - 1) * 100 if i - k >= 0 else np.nan
    vm60 = np.nanmean(v[max(0, i - 59):i + 1])
    out["volx_5"] = float(np.nanmean(v[max(0, i - 4):i + 1]) / vm60) if vm60 and vm60 > 0 else np.nan
    out["volx_15"] = float(np.nanmean(v[max(0, i - 14):i + 1]) / vm60) if vm60 and vm60 > 0 else np.nan
    hi5 = np.max(h[max(0, i - 4):i + 1]); lo5 = np.min(l[max(0, i - 4):i + 1])
    hi60 = np.max(h[max(0, i - 59):i + 1]); lo60 = np.min(l[max(0, i - 59):i + 1])
    out["rng5_pct"] = (hi5 / lo5 - 1) * 100 if lo5 > 0 else np.nan
    out["rng60_pct"] = (hi60 / lo60 - 1) * 100 if lo60 > 0 else np.nan
    out["rng_comp"] = ((hi5 - lo5) / (hi60 - lo60)) if (hi60 - lo60) > 0 else np.nan
    out["atr_pct_60"] = ((hi60 - lo60) / c[i]) * 100 if c[i] > 0 else np.nan
    out["dist_hi60"] = (c[i] / hi60 - 1) * 100 if hi60 > 0 else np.nan
    rng = hi5 - lo5
    out["upper_wick_5"] = ((hi5 - c[i]) / rng * 100) if rng > 0 else np.nan
    out["close_pos_5"] = ((c[i] - lo5) / rng) if rng > 0 else np.nan
    out["turnover_60"] = float(np.nansum(c[max(0, i - 59):i + 1] * v[max(0, i - 59):i + 1]))
    # 사후 경로(라벨·검증용)
    e30 = min(len(c) - 1, i + 30); e60 = min(len(c) - 1, i + 60)
    out["fwd_gain30"] = float(np.max(h[i + 1:e30 + 1]) / c[i] - 1) * 100 if e30 > i else np.nan
    out["fwd_dd60"] = float(np.min(l[i + 1:e60 + 1]) / c[i] - 1) * 100 if e60 > i else np.nan
    out["fwd_ret15"] = (c[min(len(c) - 1, i + 15)] / c[i] - 1) * 100 if i + 15 < len(c) else np.nan
    out["fwd_ret60"] = (c[min(len(c) - 1, i + 60)] / c[i] - 1) * 100 if i + 60 < len(c) else np.nan
    out["bar_hour_kst"] = datetime.fromtimestamp(int(ts[i]), KST).hour
    out["bar_ts"] = int(ts[i])
    return out, i


def market_index(mkt):
    p = f"{OUT}/mkt_index_{mkt}.parquet"
    if os.path.exists(p):
        return pl.read_parquet(p).to_dicts()
    cfg = MARKETS[mkt]; c = ro(cfg["db"]); key = cfg["key"]; kind = cfg["ts"]
    syms = [r[0] for r in c.execute(f"SELECT DISTINCT {key} FROM candles_1m")]
    buckets, closes = [], []
    for s in syms:
        rows = c.execute(f"SELECT ts_utc, close FROM candles_1m WHERE {key}=? ORDER BY ts_utc", (s,)).fetchall()
        if not rows:
            continue
        d = {}
        for t, cl in rows:
            d[pts(t, kind) // 1800] = cl
        ks = np.array(sorted(d), dtype=np.int64)
        buckets.append(ks); closes.append(np.array([d[k] for k in ks], dtype=np.float64))
    c.close()
    allb = np.array(sorted(set(np.concatenate(buckets).tolist())), dtype=np.int64)
    pos = {int(b): i for i, b in enumerate(allb)}
    mat = np.full((len(allb), len(buckets)), np.nan)
    for j, (ks, vs) in enumerate(zip(buckets, closes)):
        mat[[pos[int(k)] for k in ks], j] = vs
    med = np.full(len(allb), np.nan)
    for i in range(1, len(allb)):
        a, b = mat[i - 1], mat[i]
        ok = np.isfinite(a) & np.isfinite(b) & (a > 0)
        if ok.sum() >= 20:
            med[i] = float(np.median(b[ok] / a[ok] - 1)) * 100
    df = pl.DataFrame({"bucket": allb, "mkt_medret_30": med})
    df.write_parquet(p)
    return df.to_dicts()


def enrich(rows, mkt, ts_field):
    """rows: list of dict(symbol, <ts_field>) → 특징 부착"""
    mi = market_index(mkt)
    mk = {int(r["bucket"]): r["mkt_medret_30"] for r in mi}
    cfg = MARKETS[mkt]; c = ro(cfg["db"]); key = cfg["key"]; kind = cfg["ts"]
    cache = {}
    out = []
    for r in rows:
        sym = r["symbol"]
        if sym not in cache:
            cache[sym] = load(c, key, sym, kind)
        sr = cache[sym]
        if sr is None:
            continue
        f, i = feats(*sr, t=int(r[ts_field]))
        if not f:
            continue
        b = int(sr[0][i]) // 1800
        f["mkt_medret_30"] = mk.get(b)
        f["rel_str30"] = (f.get("ret_30") - mk[b]) if mk.get(b) is not None and np.isfinite(f.get("ret_30", np.nan)) else np.nan
        f.update({k: v for k, v in r.items() if k != "symbol"})
        f["symbol"] = sym
        out.append(f)
    c.close()
    return out


# ① 전진 원장
lt = pl.read_parquet(f"{OUT}/ledger_trades.parquet")
tr_rows = []
for mkt in ("UP", "KR", "US"):
    sub = lt.filter(pl.col("market") == mkt)
    rr = []
    for r in sub.to_dicts():
        t = r.get("signal_epoch")
        if not t:
            ts = r.get("signal_ts") or r.get("entry_ts")
            if not ts:
                continue
            try:
                t = int(datetime.strptime(ts[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp())
            except Exception:
                continue
        t = int(t)
        rr.append(dict(symbol=r["symbol"], t=t, track=r["track"], pnl=r["pnl_pct"]))
    ex = enrich(rr, mkt, "t")
    for e in ex:
        e["market"] = mkt
    tr_rows += ex
    print(mkt, "trades enriched", len(ex), "/", len(rr))
trf = pl.DataFrame(tr_rows)
trf.write_parquet(f"{OUT}/trades_feat.parquet")

# ② p62 후보
p62 = json.load(open(f"{ROOT}/research/.p62_causal/executed_ledger.json"))
rr = [dict(symbol=r["mk"], t=int(r["cand_t"]), h=r["h"], block=r["block"],
           p62_pnl=r.get("net_full_pct"), p62_gross=r.get("net_gross_pct")) for r in p62]
ex = enrich(rr, "UP", "t")
for e in ex:
    e["market"] = "UP"
pl.DataFrame(ex).write_parquet(f"{OUT}/p62_feat.parquet")
print("p62 enriched", len(ex), "/", len(rr))
