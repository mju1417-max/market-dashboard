#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""89차 P1 후속 — 조기 포착 Shadow(EARLY_CAPTURE_R1) 1단계: 후보 풀 + 대조군용 특징 테이블 구축.

읽기 전용: upbit_1m.db(mode=ro) 만 읽고, 산출은 research/.p90_early/ 에만 쓴다.

무엇을 만드나
  pool.pkl   — 1분봉 전 종목에서 만든 '완화 후보' 판단점(89차 P1 과 같은 조건: pos<=0.40,
               ret60<=-0.5%, tv60>=1,000만원, 가격>=10원, 하루 첫 1시간 제외, 종목당 30분 쿨다운).
               판단 시점까지의 특징(상대강도 RS15/RS60, 거래대금 가속 TURN_RATIO/Z)을 붙인다.
  causality.json — bar_receipts 수신시각 기준 '판단 시점까지 실제로 도착했는가' 통계.

인과성(룩어헤드 0) 규칙 — 고정
  · 판단점 t 의 특징은 t 이하로 끝난 봉만 쓴다(t 봉 종가까지).
  · t 봉까지 창(61봉)에 들어간 봉의 도착 지연 A = max(received_at-(bar_ts+60)) 를 구하고,
    '프롬프트' = A <= 60초 로 본다.
  · 진입은 A 가 지난 뒤 첫 봉의 시가(정보가 실제로 도착한 뒤). A<=60 이면 t+60 봉 시가(=기존 정의).
    수신이 늦은 데이터는 늦게 진입하며 그 지연을 delay_min 에 남긴다(앞당기지 않는다).
메모리: 3GB 환경 — 전 종목 특징 프레임을 쌓지 않고 (ep, ret15, ret60) 만 모아 시장 평균을 낸다.
"""
from __future__ import annotations

import json
import os
import sqlite3
import sys
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

WS = "<WORKSPACE>"
OUT = os.path.join(WS, "research", ".p90_early")
UP_DB = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state", "upbit_1m.db")
P89 = os.path.join(WS, "research", ".p89_p1")
KST = timezone(timedelta(hours=9))
START_KST = "2026-11-18T00:00:00"
COOLDOWN_MIN = 30
TURN_MIN = 1e7
PRICE_MIN = 10.0

os.makedirs(OUT, exist_ok=True)


def log(*a):
    print(*a, flush=True)


def main():
    con = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True, timeout=120)
    con.execute("pragma busy_timeout=120000")
    t0 = int(datetime.fromisoformat(START_KST).replace(tzinfo=KST).timestamp())
    bars = pd.read_sql_query(
        "select market, ts_utc, open, high, low, close, volume from candles_1m "
        "where rowid > 0", con)
    bars["ep"] = (pd.to_datetime(bars["ts_utc"], utc=True).dt.tz_localize(None)
                  .astype("datetime64[s]").astype("int64"))
    bars = bars[bars["ep"] >= t0].sort_values(["market", "ep"]).reset_index(drop=True)
    for c in ("open", "high", "low", "close", "volume"):
        bars[c] = bars[c].astype("float32")
    log("bars", len(bars), "markets", bars["market"].nunique(),
        "from", datetime.fromtimestamp(int(bars.ep.min()), KST), "to", datetime.fromtimestamp(int(bars.ep.max()), KST))

    rc = pd.read_sql_query(
        "select market, bar_ts, received_at from bar_receipts where bar_ts >= %d" % (t0 - 7200), con)
    rc["ep"] = rc["bar_ts"].astype("int64")
    rc["arr"] = (rc["received_at"].astype("int64") - (rc["ep"] + 60)).astype("float32")
    rc = rc[["market", "ep", "arr"]]
    con.close()
    log("receipts", len(rc))
    arr_by = {m: (g["ep"].to_numpy(), g["arr"].to_numpy()) for m, g in rc.groupby("market")}
    del rc

    op, cl = {}, {}
    for m, g in bars.groupby("market", sort=False):
        op[m] = (g["ep"].to_numpy(), g["open"].to_numpy())
        cl[m] = (g["ep"].to_numpy(), g["close"].to_numpy())

    rows, mkt = [], []
    for m, g in bars.groupby("market", sort=False):
        g = g.drop_duplicates("ep").set_index("ep")
        if len(g) < 240:
            continue
        grid = pd.RangeIndex(int(g.index.min()), int(g.index.max()) + 1, 60)
        c = g["close"].reindex(grid).ffill()
        h = g["high"].reindex(grid).ffill()
        lo = g["low"].reindex(grid)
        v = g["volume"].reindex(grid).fillna(0.0)
        obs = g["close"].reindex(grid).notna()
        day = (grid.to_numpy() + 9 * 3600) // 86400
        dayser = pd.Series(day, index=grid)
        cum_h = h.groupby(dayser).cummax()
        cum_l = lo.groupby(dayser).cummin()
        pos = (c - cum_l) / (cum_h - cum_l).replace(0, np.nan)
        ret60 = (c / c.shift(60) - 1).astype("float32")
        ret15 = (c / c.shift(15) - 1).astype("float32")
        ret5 = (c / c.shift(5) - 1).astype("float32")
        tv = c * v
        tv60 = tv.rolling(60, min_periods=20).sum()
        tv15 = tv.rolling(15, min_periods=5).sum()
        va = v.rolling(5).mean() / v.shift(5).rolling(30).mean().replace(0, np.nan)
        upshare = (c.diff() > 0).rolling(30).mean()
        minute_of_day = (grid.to_numpy() + 9 * 3600) % 86400 // 60

        arr = pd.Series(np.nan, index=grid, dtype="float32")
        if m in arr_by:
            a_ep, a_v = arr_by[m]
            arr.loc[a_ep] = a_v
        arr_max60 = arr.rolling(61, min_periods=1).max()
        arr_cnt60 = arr.rolling(61, min_periods=1).count()

        mkt.append(pd.DataFrame({"ep": grid.to_numpy(),
                                 "ret15": ret15.to_numpy(dtype="float32"),
                                 "ret60": ret60.to_numpy(dtype="float32")}))

        cond = ((pos <= 0.40) & (ret60 <= -0.005) & (tv60 >= TURN_MIN) & (c >= PRICE_MIN)
                & (pd.Series(minute_of_day, index=grid) >= 60) & obs)
        ci = np.where(cond.fillna(False).to_numpy())[0]
        last = -10**9
        for i in ci:
            if grid[i] - last < COOLDOWN_MIN * 60:
                continue
            last = grid[i]
            rows.append({"symbol": m, "ep": int(grid[i]),
                         "close": float(c.iloc[i]), "tv60": float(tv60.iloc[i]),
                         "tv15": (float(tv15.iloc[i]) if pd.notna(tv15.iloc[i]) else None),
                         "ret60": float(ret60.iloc[i] * 100), "ret15": float(ret15.iloc[i] * 100),
                         "ret5": (float(ret5.iloc[i] * 100) if pd.notna(ret5.iloc[i]) else None),
                         "pos": float(pos.iloc[i]),
                         "vol_accel": (float(min(va.iloc[i], 50)) if pd.notna(va.iloc[i]) else None),
                         "upshare": (float(upshare.iloc[i]) if pd.notna(upshare.iloc[i]) else None),
                         "minute_of_day": int(minute_of_day[i]),
                         "arr_max60": (float(arr_max60.iloc[i]) if pd.notna(arr_max60.iloc[i]) else None),
                         "arr_cnt60": int(arr_cnt60.iloc[i])})
        if len(rows) % 5000 < 120:
            log("  ...", m, len(rows))
        del g, grid, c, h, lo, v, obs, pos, ret60, ret15, ret5, tv, tv60, tv15, va, upshare, arr, arr_max60, arr_cnt60
    del bars, arr_by

    pool = pd.DataFrame(rows)
    log("pool", len(pool))

    mk = pd.concat(mkt, ignore_index=True)
    del mkt
    m15 = mk[mk.ret15.notna()].groupby("ep")["ret15"].mean() * 100
    m60 = mk[mk.ret60.notna()].groupby("ep")["ret60"].mean() * 100
    n15 = mk[mk.ret15.notna()].groupby("ep")["ret15"].count()
    n60 = mk[mk.ret60.notna()].groupby("ep")["ret60"].count()
    del mk
    pool["mkt_ret15"] = pool["ep"].map(m15).astype("float32")
    pool["mkt_ret60"] = pool["ep"].map(m60).astype("float32")
    pool["mkt_n15"] = pool["ep"].map(n15).astype("int32")
    pool["mkt_n60"] = pool["ep"].map(n60).astype("int32")
    pool["rs15"] = pool["ret15"] - pool["mkt_ret15"]
    pool["rs60"] = pool["ret60"] - pool["mkt_ret60"]
    pool["turn_ratio"] = pool["tv15"] / (pool["tv60"] / 4.0)
    pool["log_turn_ratio"] = np.log(pool["turn_ratio"].clip(lower=1e-6))
    pool = pool.sort_values(["symbol", "ep"]).reset_index(drop=True)

    zs = np.full(len(pool), np.nan)
    for sym, idx in pool.groupby("symbol").indices.items():
        idx = np.sort(idx)
        e = pool["ep"].to_numpy()[idx]
        v = pool["log_turn_ratio"].to_numpy()[idx]
        s = pd.Series(v, index=pd.to_datetime(e, unit="s"))
        mu = s.rolling("360min", closed="left", min_periods=6).mean()
        sd = s.rolling("360min", closed="left", min_periods=6).std()
        zs[idx] = ((s - mu) / sd).to_numpy()
    pool["turn_z"] = zs
    pool["day"] = pd.to_datetime(pool["ep"] + 9 * 3600, unit="s").dt.strftime("%Y-%m-%d")

    entry, delay, entry_ep = [], [], []
    for sym, t, arr in zip(pool["symbol"], pool["ep"], pool["arr_max60"]):
        e_arr, o_arr = op[sym]
        a = t + 60 + (0.0 if (arr is None or np.isnan(arr)) else float(arr))
        target = max(int(np.ceil(a / 60.0) * 60), t + 60)
        j = int(np.searchsorted(e_arr, target, side="left"))
        if j >= len(e_arr):
            entry.append(np.nan); entry_ep.append(-1); delay.append(np.nan); continue
        entry.append(float(o_arr[j])); entry_ep.append(int(e_arr[j]))
        delay.append((int(e_arr[j]) - (t + 60)) / 60.0)
    pool["entry_px"] = entry
    pool["entry_ep"] = entry_ep
    pool["delay_min"] = delay
    pool["recv_tier1"] = (pool["arr_cnt60"] >= 45) & (pool["arr_max60"] <= 600)
    pool["prompt"] = pool["recv_tier1"] & (pool["delay_min"].fillna(999) <= 0.0001)
    pool["arr_known"] = pool["arr_cnt60"].fillna(0) > 0

    exitp = []
    for sym, t in zip(pool["symbol"], pool["entry_ep"]):
        if t is None or t < 0:
            exitp.append(np.nan); continue
        c_arr, c_val = cl[sym]
        tt = int(t) + 120 * 60
        j = int(np.searchsorted(c_arr, tt, side="right")) - 1
        if j < 0 or c_arr[j] < int(t) + 105 * 60:
            exitp.append(np.nan); continue
        exitp.append(float(c_val[j]))
    pool["exit_px"] = exitp
    FEE, SLIP = 0.0005, 0.0005
    pool["pnl"] = ((pool["exit_px"] * (1 - FEE) * (1 - SLIP))
                   / (pool["entry_px"] * (1 + FEE) * (1 + SLIP)) * 100 - 100)
    pool = pool.dropna(subset=["entry_px", "exit_px"]).reset_index(drop=True)
    log("pool with pnl", len(pool))

    pool.to_pickle(os.path.join(OUT, "pool.pkl"))

    old = os.path.join(P89, "events.pkl")
    ev_old = pd.read_pickle(old) if os.path.exists(old) else None
    caus = {
        "note": "판단점 t 의 61봉 도착 지연 = received_at-(bar_ts+60). prompt=창 최대 지연<=60초.",
        "pool_rows": int(len(pool)),
        "arr_known_share_pct": round(100 * float(pool["arr_known"].mean()), 2),
        "prompt_share_pct": round(100 * float(pool["prompt"].mean()), 2),
        "delay_min_p50": round(float(pool["delay_min"].median()), 2),
        "delay_min_p90": round(float(pool["delay_min"].quantile(0.9)), 2),
        "delay_min_max": round(float(pool["delay_min"].max()), 2),
        "by_day": {d: {"n": int(v["n"]), "prompt_pct": round(float(v["prompt"]), 1),
                       "delay_p50": round(float(v["delay_p50"]), 1)}
                   for d, v in (pool.groupby("day").agg(
                       n=("ep", "size"), prompt=("prompt", lambda s: 100 * s.mean()),
                       delay_p50=("delay_min", "median")).to_dict("index").items())},
        "events_89th": (int(len(ev_old)) if ev_old is not None else None),
    }
    json.dump(caus, open(os.path.join(OUT, "causality.json"), "w"), ensure_ascii=False, indent=1)
    log(json.dumps(caus, ensure_ascii=False, indent=1)[:1500])
    return 0


if __name__ == "__main__":
    sys.exit(main())
