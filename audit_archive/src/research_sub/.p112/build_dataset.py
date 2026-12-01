#!/usr/bin/env python3
"""P112 — 데이터셋 빌더 v2 (청산 경로 인덱스 포함).

진입 = 판단봉 t 종가 확인 후 t+1 시가. 특징 ≤ t. 청산 경로는 t+1부터 최대 120봉.
저장 열
  F: 31 특징, O: 전방통계 + 청산 1차도달 인덱스 (TP/SL 1.5·2·3·5%, 트레일 2·3·5%)
"""
import sqlite3, numpy as np, pandas as pd

DB = "<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
OUT = "<WORKSPACE>/research/.p112/dataset.npz"
MAXGAP = 90
HOLDMAX = 120
INF = 9999

FNAMES = ["ret1", "ret5", "ret15", "ret30", "ret60", "z_ret5", "vol_ratio", "z_vol",
          "range_pos", "dist_high60", "log_tv60", "tv5_share", "ret_from_open", "up_frac",
          "prior15", "ret1_sum5", "sd1m60", "consec_up", "rebound_low60", "range60",
          "btc_ret15", "btc_ret60", "rel_ret60", "breadth15", "cs_rank60", "log_tv5",
          "accel", "tv_accel", "tod_sin", "tod_cos", "ret20"]
TPLV = [0.01, 0.015, 0.02, 0.025, 0.03, 0.04, 0.05, 0.06]
SLLV = [0.01, 0.015, 0.02, 0.025, 0.03, 0.04]
TRLV = [0.015, 0.02, 0.025, 0.03, 0.04, 0.05]
ONAMES = (["fmax30", "fmin30", "fmax60", "fmin60", "fmax120", "fmin120",
           "ret30", "ret60", "ret120", "entry"]
          + [f"ktp{v}" for v in TPLV] + [f"ksl{v}" for v in SLLV]
          + [f"ktr{v}_60" for v in TRLV] + [f"ktr{v}_120" for v in TRLV]
          + [f"xtr{v}_60" for v in TRLV] + [f"xtr{v}_120" for v in TRLV])


def load():
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    df = pd.read_sql_query(
        "select market, ts_utc, open, high, low, close, volume, trade_price from candles_1m", con)
    con.close()
    df["ts"] = ((pd.to_datetime(df.ts_utc) - pd.Timestamp("1970-01-01")) // pd.Timedelta("1s")).astype("int64")
    df["day"] = pd.to_datetime(df.ts + 9 * 3600, unit="s").dt.strftime("%Y-%m-%d")
    df["tod"] = ((df.ts + 9 * 3600) % 86400) // 60
    return df.sort_values(["market", "ts"]).reset_index(drop=True)


def firsthit(boolmat):
    """행별 첫 True 인덱스(없으면 INF)."""
    any_ = boolmat.any(1)
    idx = boolmat.argmax(1)
    return np.where(any_, idx, INF), any_


def main():
    df = load()
    print("rows", len(df), "markets", df.market.nunique(), flush=True)
    btc = df[df.market == "KRW-BTC"].set_index("ts").sort_index()
    grid = range(int(df.ts.min()), int(df.ts.max()) + 1)
    bc = btc.close.reindex(grid).ffill()
    btc_r15 = bc / bc.shift(15) - 1.0
    btc_r60 = bc / bc.shift(60) - 1.0
    d = df[["market", "ts", "close"]].sort_values(["market", "ts"])
    d["c15"] = d.groupby("market", sort=False).close.pct_change(15)
    d["c60"] = d.groupby("market", sort=False).close.pct_change(60)
    piv = d.pivot_table(index="ts", columns="market", values="c15")
    breadth = ((piv > 0).sum(axis=1) / piv.notna().sum(axis=1).replace(0, np.nan)).reindex(grid).ffill()
    rank60 = d.pivot_table(index="ts", columns="market", values="c60").rank(axis=1, pct=True)

    feats, outs, meta_sym, meta_ts, meta_day, meta_tod = [], [], [], [], [], []
    nseg = 0
    for mk, g in df.groupby("market", sort=False):
        if len(g) < 200:
            continue
        ts = g.ts.values.astype(np.int64)
        brk = np.where(np.diff(ts) > MAXGAP)[0]
        bounds = np.r_[-1, brk, len(ts) - 1]
        o = g.open.values.astype(np.float64); h = g.high.values.astype(np.float64)
        l = g.low.values.astype(np.float64); c = g.close.values.astype(np.float64)
        v = g.volume.values.astype(np.float64); tv = g.trade_price.values.astype(np.float64)
        days = g.day.values; tods = g.tod.values.astype(np.int64)
        rk = rank60[mk].reindex(ts).values * 100 if mk in rank60.columns else np.full(len(ts), np.nan)
        br = breadth.reindex(ts).values * 100
        b15 = btc_r15.reindex(ts).values * 100; b60 = btc_r60.reindex(ts).values * 100
        for k in range(len(bounds) - 1):
            s0, e0 = bounds[k] + 1, bounds[k + 1] + 1
            L = e0 - s0
            if L < 60 + HOLDMAX + 2:
                continue
            nseg += 1
            S = slice(s0, e0)
            ts_, o_, h_, l_, c_, v_, tv_ = ts[S], o[S], h[S], l[S], c[S], v[S], tv[S]
            dd = days[S]; td = tods[S]
            n = L
            dec = np.arange(60, n - HOLDMAX - 1)

            def r(w):
                out = np.full(n, np.nan); out[w:] = c_[w:] / c_[:-w] - 1.0; return out
            ret1, ret5, ret15, ret30, ret60, ret20 = r(1), r(5), r(15), r(30), r(60), r(20)
            p1 = np.full(n, np.nan); p1[1:] = c_[1:] / c_[:-1] - 1.0
            sd60 = pd.Series(p1).rolling(60).std().values
            v5 = pd.Series(v_).rolling(5).mean().values
            v60 = pd.Series(v_).rolling(60).mean().values
            lv5 = np.log1p(v5); lvz = (lv5 - pd.Series(lv5).rolling(60).mean().values) / pd.Series(lv5).rolling(60).std().values
            hi60 = pd.Series(h_).rolling(60).max().values
            lo60 = pd.Series(l_).rolling(60).min().values
            tv5 = pd.Series(tv_).rolling(5).sum().values
            tv60 = pd.Series(tv_).rolling(60).sum().values
            upf = pd.Series((p1 > 0).astype(float)).rolling(20).mean().values
            p15 = np.full(n, np.nan); p15[30:] = c_[15:-15] / c_[:-30] - 1.0
            r1s5 = pd.Series(p1).rolling(5).sum().values
            cu = np.zeros(n, dtype=np.int16)
            for i in range(1, n):
                cu[i] = cu[i - 1] + 1 if p1[i] > 0 else 0
            day_open = np.full(n, np.nan); cur = c_[0]
            for i in range(n):
                if i and dd[i] != dd[i - 1]:
                    cur = c_[i]
                day_open[i] = cur
            feat = np.column_stack([
                ret1[dec] * 100, ret5[dec] * 100, ret15[dec] * 100, ret30[dec] * 100, ret60[dec] * 100,
                ret5[dec] / (sd60[dec] * np.sqrt(5) + 1e-12),
                v5[dec] / (v60[dec] + 1e-12), lvz[dec],
                (c_[dec] - lo60[dec]) / (hi60[dec] - lo60[dec] + 1e-12),
                (c_[dec] / (hi60[dec] + 1e-12) - 1.0) * 100,
                np.log10(tv60[dec] + 1.0), tv5[dec] / (tv60[dec] + 1e-12),
                (c_[dec] / (day_open[dec] + 1e-12) - 1.0) * 100,
                upf[dec], p15[dec] * 100, r1s5[dec] * 100, sd60[dec] * 100,
                cu[dec].astype(np.float64),
                (c_[dec] / (lo60[dec] + 1e-12) - 1.0) * 100,
                (hi60[dec] - lo60[dec]) / (c_[dec] + 1e-12) * 100,
                b15[dec], b60[dec], ret60[dec] * 100 - b60[dec], br[dec], rk[dec],
                np.log10(tv5[dec] + 1.0), (ret5[dec] - ret15[dec] / 3.0) * 100,
                tv5[dec] / (tv60[dec] / 12.0 + 1e-12),
                np.sin(2 * np.pi * td[dec] / 1440.0), np.cos(2 * np.pi * td[dec] / 1440.0),
                ret20[dec] * 100])
            entry = o_[dec + 1]
            j = dec + 1
            hh = np.lib.stride_tricks.sliding_window_view(h_, HOLDMAX)[j]
            ll = np.lib.stride_tricks.sliding_window_view(l_, HOLDMAX)[j]
            def wmax(w):
                return np.lib.stride_tricks.sliding_window_view(h_, w)[j].max(1)
            def wmin(w):
                return np.lib.stride_tricks.sliding_window_view(l_, w)[j].min(1)
            en = entry[:, None]
            cols = [wmax(30) / entry - 1, wmin(30) / entry - 1, wmax(60) / entry - 1,
                    wmin(60) / entry - 1, hh.max(1) / entry - 1, ll.min(1) / entry - 1,
                    c_[j + 29] / entry - 1, c_[j + 59] / entry - 1, c_[j + 119] / entry - 1, entry]
            for tp in TPLV:
                k, _ = firsthit(hh >= en * (1 + tp)); cols.append(k)
            for sl in SLLV:
                k, _ = firsthit(ll <= en * (1 - sl)); cols.append(k)
            cm = np.maximum.accumulate(hh, axis=1)
            cm60 = np.maximum.accumulate(hh[:, :60], axis=1)
            rows_i = np.arange(len(dec))
            k60s, k120s = [], []
            for tr in TRLV:
                k60, _ = firsthit(ll[:, :60] <= cm60 * (1 - tr)); k60s.append(k60)
            for tr in TRLV:
                k120, _ = firsthit(ll <= cm * (1 - tr)); k120s.append(k120)
            cols.extend(k60s); cols.extend(k120s)
            for tr, k60 in zip(TRLV, k60s):
                pk = cm60[rows_i, np.clip(k60, 0, 59)]
                cols.append(np.where(k60 < INF, pk * (1 - tr) / entry - 1, c_[j + 59] / entry - 1))
            for tr, k120 in zip(TRLV, k120s):
                pk = cm[rows_i, np.clip(k120, 0, 119)]
                cols.append(np.where(k120 < INF, pk * (1 - tr) / entry - 1, c_[j + 119] / entry - 1))
            out = np.column_stack(cols)
            ok = np.isfinite(feat).all(1) & np.isfinite(out).all(1) & (entry > 0)
            feats.append(feat[ok].astype(np.float32)); outs.append(out[ok].astype(np.float32))
            meta_sym.append(np.repeat(mk, ok.sum()))
            meta_ts.append(ts_[dec][ok]); meta_day.append(dd[dec][ok]); meta_tod.append(td[dec][ok])
    F = np.vstack(feats); O = np.vstack(outs)
    np.savez_compressed(OUT, F=F, O=O, sym=np.concatenate(meta_sym).astype("U20"),
                        ts=np.concatenate(meta_ts), day=np.concatenate(meta_day).astype("U10"),
                        tod=np.concatenate(meta_tod).astype(np.int32),
                        fnames=np.array(FNAMES), onames=np.array(ONAMES))
    print("segments", nseg, "rows", len(F), "symbols", len(np.unique(np.concatenate(meta_sym))),
          "cols O", O.shape[1], len(ONAMES), flush=True)


if __name__ == "__main__":
    main()
