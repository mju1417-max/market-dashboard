#!/usr/bin/env python3
"""마이크로구조 패널 구축 — 동일 후보·동일 시점에서 '분봉만' vs '분봉+호가·체결강도'.
읽기 전용. 산출: research/.p103/panel.parquet (없으면 pickle)
"""
import json, sqlite3, numpy as np, pandas as pd
from datetime import datetime, timedelta, timezone

BASE = "<WORKSPACE>"
MIC = f"{BASE}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_micro.db"
LIVE = f"{BASE}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.replica.db"
ARCH = f"{BASE}/scheduled-actions/📈-업비트-모의투자-분석/state/archive/upbit_1m_precutover_20261127T160033.db"
ST = f"{BASE}/scheduled-actions/📊-업비트-전진검증-채점/state"
KST = timezone(timedelta(hours=9))


def load_bars():
    frames = []
    for db in (ARCH, LIVE):
        c = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
        df = pd.read_sql_query(
            "select market, ts_kst, open, high, low, close, volume, trade_price from candles_1m "
            "where ts_kst >= '2026-11-27T00:00' and ts_kst < '2026-11-28T16:00'", c)
        c.close()
        frames.append(df)
    df = pd.concat(frames).drop_duplicates(["market", "ts_kst"], keep="last")
    df["ts"] = pd.to_datetime(df["ts_kst"]).dt.floor("min").dt.tz_localize("Asia/Seoul")
    df["epoch"] = ((df["ts"] - pd.Timestamp("1970-01-01", tz="UTC")) // pd.Timedelta(seconds=1)).astype("int64")
    df["day"] = df["ts"].dt.strftime("%Y-%m-%d")
    df["turnover"] = df["volume"] * df["trade_price"]
    return df.sort_values(["market", "ts"])


def main():
    bars = load_bars()
    print("bars", len(bars), bars.market.nunique(), bars.ts.min(), bars.ts.max())
    mic = pd.read_sql_query("select * from micro_5m", sqlite3.connect(f"file:{MIC}?mode=ro", uri=True))
    mic["ts_epoch"] = mic["ts"]
    print("micro", len(mic), mic.market.nunique(), mic.ts.nunique())

    # 각 (market, ts)의 '직전 완료봉'(ts-60) 기준 특징
    bars = bars.set_index(["market", "epoch"]).sort_index()
    feat_rows = []
    g = bars.groupby("market", sort=False)
    # 시장별 시계열 사전
    per = {}
    for m, d in g:
        per[m] = {
            "ep": d.index.get_level_values("epoch").to_numpy(),
            "close": d["close"].to_numpy(), "open": d["open"].to_numpy(),
            "high": d["high"].to_numpy(), "low": d["low"].to_numpy(),
            "turn": d["turnover"].to_numpy(), "day": d["day"].to_numpy(),
        }

    def idx_at(ep_arr, t):
        i = np.searchsorted(ep_arr, t, side="right") - 1
        return i if i >= 0 and ep_arr[i] == t else None

    out = []
    for m, rows in mic.groupby("market"):
        d = per.get(m)
        if d is None:
            continue
        ep = d["ep"]
        closes = d["close"]
        for _, r in rows.iterrows():
            t = int(r["ts_epoch"])
            tb = t - 60                       # 직전 완료봉
            i = idx_at(ep, tb)
            rec = {"market": m, "ts": t, "ts_kst": datetime.fromtimestamp(t, KST).strftime("%Y-%m-%dT%H:%M"),
                   "bar_top5_bp": r["bar_top5_bp"], "bar_all_bp": r["bar_all_bp"],
                   "spread_bp10": r["spread_bp10"], "bid_depth5_krw": r["bid_depth5_krw"],
                   "bid_conc5_bp": r["bid_conc5_bp"], "buy_ratio_bp": r["buy_ratio_bp"],
                   "net_buy_krw": r["net_buy_krw"], "n_trades": r["n_trades"], "tick_span_s": r["tick_span_s"]}
            if i is None or i < 60:
                rec["ok_bar"] = False
                out.append(rec)
                continue
            c = closes[i]
            c60 = closes[i - 60]
            win = slice(max(0, i - 59), i + 1)
            hi = d["high"][win].max(); lo = d["low"][win].min()
            vol = d["turn"][win]
            day_mask = d["day"][win] == d["day"][i]
            n_day_before = np.searchsorted(d["day"], d["day"][i], side="left")
            day_hi = d["high"][n_day_before:i + 1].max()
            day_lo = d["low"][n_day_before:i + 1].min()
            r1 = np.diff(closes[max(0, i - 60):i + 1]) / closes[max(0, i - 60):i] * 100
            rec.update({
                "ok_bar": True,
                "ret60": (c / c60 - 1) * 100 if c60 else None,
                "turnover60": float(vol.sum()),
                "rng60": (hi - lo) / c * 100 if c else None,
                "vol60": float(np.std(r1, ddof=1)) if len(r1) > 5 else None,
                "dist_hi60": (c / hi - 1) * 100 if hi else None,
                "intraday_pos": (c - day_lo) / (day_hi - day_lo) if day_hi > day_lo else None,
                "day_range": (day_hi / day_lo - 1) * 100 if day_lo else None,
            })
            # 결과: t+60 봉 시가 진입, 60분 후 종가 / 120분 후 종가 (양 끝 봉이 실재할 때만)
            j = idx_at(ep, t + 60)
            j60 = idx_at(ep, t + 60 + 3600)
            j120 = idx_at(ep, t + 60 + 7200)
            if j is not None:
                e = d["open"][j]
                rec["ok_entry"] = True
                rec["px_entry"] = e
                rec["ok60"] = j60 is not None
                rec["ok120"] = j120 is not None
                if j60 is not None:
                    rec["r60"] = (closes[j60] / e - 1) * 100
                    seg_h = d["high"][j:j60 + 1].max(); seg_l = d["low"][j:j60 + 1].min()
                    rec["mfe60"] = (seg_h / e - 1) * 100
                    rec["mae60"] = (seg_l / e - 1) * 100
                    rec["n_bars60"] = int(j60 - j + 1)
                if j120 is not None:
                    rec["r120"] = (closes[j120] / e - 1) * 100
                    seg_h2 = d["high"][j:j120 + 1].max(); seg_l2 = d["low"][j:j120 + 1].min()
                    rec["mfe120"] = (seg_h2 / e - 1) * 100
                    rec["mae120"] = (seg_l2 / e - 1) * 100
                    rec["n_bars120"] = int(j120 - j + 1)
            else:
                rec["ok_entry"] = False
            out.append(rec)
    p = pd.DataFrame(out)
    p["ok60"] = p.get("ok60", pd.Series(False, index=p.index)).fillna(False)
    p["ok120"] = p.get("ok120", pd.Series(False, index=p.index)).fillna(False)
    print("panel", len(p), "ok_bar", int(p["ok_bar"].sum()), "ok60", int(p["ok60"].sum()), "ok120", int(p["ok120"].sum()))
    p.to_pickle(f"{BASE}/research/.p103/panel.pkl")
    # 후보 정의(GEN3): intraday_pos<=0.15 & ret60<=-1.5 & turnover60>=1e7, 시장별 30분 쿨다운
    print(p[p.ok_bar == True].describe().T[["count", "mean", "50%", "max"]])


if __name__ == "__main__":
    main()
