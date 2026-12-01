#!/usr/bin/env python3
"""P100 — 기존 원장 장세(Regime) 손실차단 게이트 분석: 데이터 준비 (읽기 전용).

경계
- 원장/DB 는 mode=ro 로만 연다. 어떤 운영 파일도 쓰지 않는다.
- 출력은 research/p100/ 아래 새 파일뿐이다.

구성
1) UP 전진검증 원장(GEN2/GEN3/ZVOL) closed 행 + archive.jsonl → id 기준 유일화
2) 1분봉: archive part(2026-11-08T22:02Z~2026-11-20T14:59Z) + live replica(2026-11-20T15:00Z~)
   → 시장×분 격자(forward fill, 마지막 봉 경과분 기록)
3) 진입 시점 t 이전(마지막 봉 ts <= t-1분)만으로 계산한 장세 특징
   - KRW-BTC: 15m/60m/240m/1440m 수익률, 60m 실현변동성, 24h 고점 대비 낙폭, 1h/6h MA 괴리
   - 시장 Breadth(상승종목 비율) 15m/60m/240m, 동일가중 지수 수익률 60m/240m
   - 횡단면 분산, 알트−BTC 상대수익, 활동량(거래대금) 비율, KST 시각
4) research/p100/regime_trades_20261128.csv 로 저장
"""
import json
import os
import sqlite3
import sys
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

WS = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FT_STATE = os.path.join(WS, "scheduled-actions", "📊-업비트-전진검증-채점", "state")
UP_STATE = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state")
ARCH_PART = os.path.join(UP_STATE, "archive", "upbit_1m_hist_pre20261121_20261127T160659.db")
LIVE_REP = os.path.join(UP_STATE, "upbit_1m.replica.db")
OUT_DIR = os.path.join(WS, "research", "p100")
KST = timezone(timedelta(hours=9))
os.makedirs(OUT_DIR, exist_ok=True)

# ---------------------------------------------------------------- 1) 원장
def load_ledger():
    rows = {}
    for t in ("gen2", "gen3", "zvol"):
        p = os.path.join(FT_STATE, f"forward_trades_{t}.json")
        if not os.path.exists(p):
            continue
        with open(p, encoding="utf-8") as f:
            d = json.load(f)
        for c in d.get("closed") or []:
            rows[c["id"]] = c
    ap = os.path.join(FT_STATE, "forward_trades_closed_archive.jsonl")
    n_arch = 0
    with open(ap, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            n_arch += 1
            d = json.loads(line)
            old = rows.get(d["id"])
            if old is None or len(d) > len(old):
                rows[d["id"]] = d
    closed = [r for r in rows.values() if r.get("status") == "closed"]
    return closed, len(rows), n_arch


def parse_epoch(r):
    for k in ("entry_ts_epoch", "entry_ts"):
        v = r.get(k)
        if isinstance(v, (int, float)):
            return int(v)
        if isinstance(v, str) and v:
            s = v.replace("+09:00", "").replace("Z", "")
            return int(datetime.strptime(s[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST).timestamp())
    return None


def trades_frame(closed):
    recs = []
    for r in closed:
        ep = parse_epoch(r)
        if ep is None:
            continue
        recs.append({
            "id": r["id"],
            "track": r.get("track"),
            "strategy": r.get("strategy"),
            "symbol": r.get("symbol"),
            "entry_epoch": ep,
            "entry_ts_kst": datetime.fromtimestamp(ep, KST).strftime("%Y-%m-%dT%H:%M:%S"),
            "entry_price": r.get("entry_price"),
            "exit_price": r.get("exit_price"),
            "pnl_pct": r.get("pnl_pct"),
            "exit_reason": r.get("exit_reason"),
            "hold_sec": r.get("hold_sec"),
            "mfe_pct": r.get("mfe_pct"),
            "mae_pct": r.get("mae_pct"),
            "roundtrip_cost_pct": r.get("roundtrip_cost_pct"),
            "ledger_label": r.get("ledger_label"),
            "recv_lag_sec": r.get("recv_lag_sec"),
            "decision_epoch": r.get("decision_epoch"),
            "ret_60m_pct_sig": (r.get("metrics") or {}).get("ret_60m_pct"),
            "intraday_pos_sig": (r.get("metrics") or {}).get("intraday_pos"),
            "turnover_60m_sig": (r.get("metrics") or {}).get("turnover_60m_krw"),
            "kst_minute_sig": (r.get("metrics") or {}).get("kst_minute_of_day"),
        })
    df = pd.DataFrame(recs)
    df = df[df["pnl_pct"].notna()].copy()
    df.sort_values("entry_epoch", inplace=True)
    return df.reset_index(drop=True)


# ---------------------------------------------------------------- 2) 1분봉
def read_bars():
    frames = []
    for path, tag in ((ARCH_PART, "arch"), (LIVE_REP, "live")):
        c = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=30)
        q = "select market, ts_utc, close, coalesce(trade_price, close*volume) tv, volume from candles_1m"
        df = pd.read_sql_query(q, c)
        c.close()
        df["src"] = tag
        frames.append(df)
        print(f"  {tag}: {len(df):,} rows  {df.ts_utc.min()} ~ {df.ts_utc.max()}", flush=True)
    bars = pd.concat(frames, ignore_index=True)
    # 같은 (market,ts) 중복은 live 우선
    bars["pr"] = bars["src"].map({"live": 0, "arch": 1})
    bars.sort_values(["market", "ts_utc", "pr"], inplace=True)
    bars.drop_duplicates(["market", "ts_utc"], keep="first", inplace=True)
    bars["ts"] = pd.to_datetime(bars["ts_utc"]) + pd.Timedelta(hours=9)   # KST naive
    return bars[["market", "ts", "close", "volume", "tv"]]


def build_grid(bars):
    """시장×분 격자 (ffill 가격, 마지막 봉 경과분, 1분 거래대금 합).
    반환: index=분(KST), columns=market 인 DataFrame 4종."""
    t0 = bars["ts"].min().floor("min")
    t1 = bars["ts"].max().floor("min")
    grid = pd.date_range(t0, t1, freq="1min")
    pos = pd.Series(np.arange(len(grid)), index=grid)
    bars = bars.assign(mi=pos.reindex(bars["ts"]).values).dropna(subset=["mi"])
    bars["mi"] = bars["mi"].astype(int)
    markets = sorted(bars["market"].unique())
    midx = {m: i for i, m in enumerate(markets)}
    n_m, n_t = len(markets), len(grid)
    P = np.full((n_m, n_t), np.nan, dtype=np.float64)
    A = np.full((n_m, n_t), -1, dtype=np.int32)      # 마지막 봉 위치(-1=없음)
    V = np.zeros((n_m, n_t), dtype=np.float64)       # 분당 거래대금
    mi = bars["mi"].values
    mj = bars["market"].map(midx).values
    P[mj, mi] = bars["close"].values
    A[mj, mi] = mi
    np.add.at(V, (mj, mi), bars["tv"].fillna(0).values)
    # ffill
    lastP = np.full(n_m, np.nan)
    lastA = np.full(n_m, -1, dtype=np.int64)
    for t in range(n_t):
        col = P[:, t]
        has = ~np.isnan(col)
        lastP[has] = col[has]
        lastA[has] = t
        P[:, t] = lastP
        A[:, t] = lastA
    return grid, markets, P, A, V


def shift_ret(P, A, h, max_age=2):
    """out[:, t] = P[t]/P[t-h]-1 (%), t 시점까지 관측 가능한 완료봉만.
    A 는 각 칸의 '마지막 실제 봉 위치' → 오래된 봉은 max_age 초과로 배제."""
    n = P.shape[1]
    out = np.full_like(P, np.nan)
    if h >= n:
        return out
    cur, prev = P[:, h:], P[:, :-h]
    a_cur, a_prev = A[:, h:], A[:, :-h]
    ok = (~np.isnan(cur)) & (~np.isnan(prev)) & (cur > 0) & (prev > 0)
    fresh = ((a_cur - np.arange(h, n)[None, :]) <= max_age) & \
            ((a_prev - np.arange(0, n - h)[None, :]) <= max_age)
    with np.errstate(invalid="ignore", divide="ignore"):
        r = np.where(ok & fresh, (cur / prev - 1.0) * 100.0, np.nan)
    out[:, h:] = r
    return out


def realized_vol(P, A, h=60, max_age=2):
    """t-1 시점까지 h분 1분 로그수익률 표준편차(%) — 연속 봉(1분 간격)만."""
    lp = np.log(np.where(P > 0, P, np.nan))
    d = np.full_like(lp, np.nan)
    d[:, 1:] = (lp[:, 1:] - lp[:, :-1]) * 100.0
    gap = np.full_like(lp, np.nan)
    gap[:, 1:] = A[:, 1:] - A[:, :-1]
    d = np.where(gap == 1, d, np.nan)
    # 판다스 rolling std(관측치 min_periods) — 302×27k 격자에서 벡터화
    df = pd.DataFrame(d.T)   # index=분, columns=market
    cnt = df.notna().rolling(h, min_periods=1).sum()
    sd = df.rolling(h, min_periods=max(10, h // 4)).std(ddof=0)
    sd = sd.where(cnt >= max(10, h // 4))
    return sd.to_numpy().T


def regime_table(bars):
    grid, markets, P, A, V = build_grid(bars)
    n_t = len(grid)
    print(f"  grid {grid[0]} ~ {grid[-1]} ({n_t:,} min) × {len(markets)} markets", flush=True)
    btc_i = markets.index("KRW-BTC") if "KRW-BTC" in markets else None

    feats = {}
    rets = {}
    for h in (15, 60, 240, 1440):
        R = shift_ret(P, A, h)
        rets[h] = R
        if btc_i is not None:
            feats[f"btc_ret_{h}m"] = R[btc_i]
        with np.errstate(invalid="ignore"):
            feats[f"mkt_med_{h}m"] = np.nanmedian(R, axis=0)
            feats[f"mkt_mean_{h}m"] = np.nanmean(R, axis=0)
            feats[f"disp_{h}m"] = np.nanstd(R, axis=0)
    for h in (15, 60, 240):
        R = rets[h]
        valid = ~np.isnan(R)
        n_valid = valid.sum(axis=0)
        up = np.where(valid, (R > 0), False).sum(axis=0)
        feats[f"breadth_{h}m"] = np.where(n_valid >= 50, up / np.maximum(n_valid, 1), np.nan)
        feats[f"n_valid_{h}m"] = n_valid

    # BTC 실현변동성·낙폭·MA
    if btc_i is not None:
        vol = realized_vol(P, A, 60)
        feats["btc_vol_60m"] = vol[btc_i]
        vol4 = realized_vol(P, A, 240)
        feats["btc_vol_240m"] = vol4[btc_i]
        btc = P[btc_i]
        hi24 = pd.Series(btc).rolling(1440, min_periods=600).max().values
        lo24 = pd.Series(btc).rolling(1440, min_periods=600).min().values
        feats["btc_dd_24h"] = (btc / hi24 - 1.0) * 100.0
        feats["btc_up_24h"] = (btc / lo24 - 1.0) * 100.0
        ma60 = pd.Series(btc).rolling(60, min_periods=40).mean().values
        ma360 = pd.Series(btc).rolling(360, min_periods=200).mean().values
        feats["btc_ma60_gap"] = (btc / ma60 - 1.0) * 100.0
        feats["btc_ma360_gap"] = (btc / ma360 - 1.0) * 100.0
        # 알트 − BTC 60m 상대
        feats["alt_minus_btc_60m"] = feats["mkt_mean_60m"] - feats["btc_ret_60m"]

    # 활동량: 60m 거래대금 / 직전 60m
    tot = np.nansum(np.where((A >= 0), V, np.nan), axis=0)
    s = pd.Series(tot)
    a60 = s.rolling(60, min_periods=30).sum().values
    a120 = s.rolling(120, min_periods=90).sum().values
    prev60 = a120 - a60
    feats["act_ratio_60m"] = np.where(prev60 > 0, a60 / prev60, np.nan)
    feats["log_act_60m"] = np.log10(np.where(a60 > 0, a60, np.nan))
    # Breadth 변화(가속)
    feats["breadth_delta_15_60"] = feats["breadth_15m"] - feats["breadth_60m"]

    df = pd.DataFrame(feats, index=grid)
    # 사이즈: 상승종목 수(60m)
    df["advancers_60m"] = (df["breadth_60m"] * df["n_valid_60m"])
    df["hour_kst"] = df.index.hour
    df["dow"] = df.index.dayofweek
    return df


def attach(trades, reg):
    """진입 분 t 의 '직전 완료봉'(t-1분) 특징을 붙인다."""
    idx = reg.index
    t = pd.to_datetime(trades["entry_ts_kst"]) - pd.Timedelta(minutes=1)
    pos = idx.searchsorted(t, side="right") - 1
    out = trades.copy()
    ok = pos >= 0
    sub = reg.iloc[np.clip(pos, 0, len(idx) - 1)].reset_index(drop=True)
    sub.loc[~ok] = np.nan
    for c in reg.columns:
        if c in ("hour_kst", "dow"):
            continue
        out[c] = sub[c].values
    out["hour_kst"] = t.dt.hour.values
    out["dow"] = t.dt.dayofweek.values
    out["reg_min_lag"] = (pd.to_datetime(trades["entry_ts_kst"]).values - idx[np.clip(pos, 0, len(idx) - 1)].values) / np.timedelta64(1, "m")
    # 같은 시장 내 최근 30/60분 진입 수(자기 원장 기준, 인과)
    ep = out["entry_epoch"].values
    out["entries_30m"] = [int(np.sum((ep > e - 1800) & (ep <= e))) for e in ep]
    out["entries_60m"] = [int(np.sum((ep > e - 3600) & (ep <= e))) for e in ep]
    return out


def main():
    closed, n_uniq, n_arch = load_ledger()
    print(f"ledger: unique {n_uniq}, archive {n_arch}, closed {len(closed)}", flush=True)
    tr = trades_frame(closed)
    print(f"trades: {len(tr)}  {tr.entry_ts_kst.min()} ~ {tr.entry_ts_kst.max()}", flush=True)
    print("  by track:", tr.track.value_counts().to_dict(), flush=True)

    bars = read_bars()
    print(f"bars: {len(bars):,}  markets {bars.market.nunique()}", flush=True)
    reg = regime_table(bars)
    print(f"regime rows {len(reg):,}, NaN율 상위:", flush=True)
    print(reg.isna().mean().sort_values(ascending=False).head(8).round(3).to_string(), flush=True)

    out = attach(tr, reg)
    p = os.path.join(OUT_DIR, "regime_trades_20261128.csv")
    out.to_csv(p, index=False)
    print("saved", p, out.shape, flush=True)
    print(out[["btc_ret_60m", "breadth_60m", "btc_vol_60m"]].describe().round(3).to_string(), flush=True)
    return out


if __name__ == "__main__":
    main()
