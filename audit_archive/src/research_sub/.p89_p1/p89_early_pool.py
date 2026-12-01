#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""89차 P1 — 3b단계: '조기 선별' 후보를 실제로 시험한다.

완화 풀(pos≤0.40, 60분 낙폭 ≤ -0.5%)을 1분봉 전 종목에서 다시 만들어,
같은 예산(20건/일)·같은 30분 쿨다운에서 세 가지 선별·순위 규칙을 비교한다.
산출: research/.p89_p1/early_pool.json, pool_loose.pkl, events.pkl
"""
from __future__ import annotations

import json
import math
import os
import random
import sqlite3
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

WS = "<WORKSPACE>"
OUT = os.path.join(WS, "research", ".p89_p1")
UP_DB = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state", "upbit_1m.db")
KST = timezone(timedelta(hours=9))
FEE, SLIP = 0.0005, 0.0005
random.seed(89)
TRAIN_END = "2026-11-24"
BUDGET, COOLDOWN, HOLD = 20, 30, 120
TURN_MIN = 1e7


def r(x, k=4):
    if x is None:
        return None
    try:
        v = float(x)
    except Exception:
        return None
    return None if math.isnan(v) or math.isinf(v) else round(v, k)


def net(a, b):
    return (b * (1 - FEE) * (1 - SLIP)) / (a * (1 + FEE) * (1 + SLIP)) * 100 - 100


def stats(xs):
    xs = [float(x) for x in xs if x is not None and not (isinstance(x, float) and math.isnan(x))]
    n = len(xs)
    if not n:
        return {"n": 0}
    g = sum(x for x in xs if x > 0)
    l = -sum(x for x in xs if x <= 0)
    return {"n": n, "wins": sum(1 for x in xs if x > 0), "win_rate": r(100 * sum(1 for x in xs if x > 0) / n, 2),
            "mean_pct": r(np.mean(xs)), "median_pct": r(np.median(xs)), "sum_pct": r(sum(xs), 3),
            "pf": r(g / l, 3) if l else None}


def boot(df_):
    grp = [g["pnl"].to_numpy() for _, g in df_.groupby("day")]
    if len(grp) < 2:
        return None
    ms = []
    for _ in range(1500):
        pick = [grp[random.randrange(len(grp))] for _ in range(len(grp))]
        ms.append(np.concatenate(pick).mean())
    ms.sort()
    return [r(ms[37]), r(ms[1462])]


con = sqlite3.connect(f"file:{UP_DB}?mode=ro", uri=True, timeout=90)
con.execute("pragma busy_timeout=90000")
bars = pd.read_sql_query("select market, ts_utc, open, high, low, close, volume from candles_1m", con)
con.close()
bars["ep"] = pd.to_datetime(bars["ts_utc"], utc=True).dt.tz_localize(None).astype("datetime64[s]").astype("int64")
bars = bars[bars["ep"] >= int(datetime(2026, 11, 18, 0, 0, tzinfo=KST).timestamp())]
bars = bars.sort_values(["market", "ep"]).reset_index(drop=True)

POOL, EVENTS = [], []
close_by = {}
open_by = {}
for m, g in bars.groupby("market", sort=False):
    g = g.drop_duplicates("ep").set_index("ep")
    close_by[m] = (g.index.to_numpy(), g["close"].to_numpy())
    open_by[m] = (g.index.to_numpy(), g["open"].to_numpy())
    if len(g) < 200:
        continue
    grid = pd.RangeIndex(int(g.index.min()), int(g.index.max()) + 1, 60)
    c = g["close"].reindex(grid).ffill()
    h = g["high"].reindex(grid).ffill()
    lo = g["low"].reindex(grid)
    v = g["volume"].reindex(grid).fillna(0.0)
    obs = g["close"].reindex(grid).notna().to_numpy()
    day = (grid.to_numpy() + 9 * 3600) // 86400
    dayser = pd.Series(day, index=grid)
    cum_h = h.groupby(dayser).cummax()
    cum_l = lo.groupby(dayser).cummin()
    pos = (c - cum_l) / (cum_h - cum_l).replace(0, np.nan)
    ret60 = c / c.shift(60) - 1
    ret15 = c / c.shift(15) - 1
    ret5 = c / c.shift(5) - 1
    tv60 = (g["close"] * g["volume"]).reindex(grid).fillna(0).rolling(60, min_periods=20).sum()
    va = v.rolling(5).mean() / v.shift(5).rolling(30).mean().replace(0, np.nan)
    upshare = (c.diff() > 0).rolling(30).mean()
    rank = pd.Series(np.arange(len(grid)), index=grid)
    highrank = pd.Series(np.where(h.to_numpy() >= cum_h.to_numpy(), np.arange(len(grid)), np.nan), index=grid).ffill()
    msh = rank - highrank
    fwdmax = h[::-1].rolling(60).max()[::-1]
    ev = ((fwdmax / c - 1) * 100 >= 5.0) & obs & (c >= 10) & (tv60 >= TURN_MIN)
    idx = np.where(ev.fillna(False).to_numpy())[0]
    last = -10**9
    for i in idx:
        if grid[i] - last >= 7200:
            EVENTS.append({"symbol": m, "onset_ep": int(grid[i]), "ret60": r(ret60.iloc[i] * 100),
                           "pos": r(pos.iloc[i]), "msh": r(msh.iloc[i], 1),
                           "vol_accel": r(min(va.iloc[i], 50) if pd.notna(va.iloc[i]) else None)})
            last = grid[i]
    minute_of_day = (grid.to_numpy() + 9 * 3600) % 86400 // 60
    cond = ((pos <= 0.40) & (ret60 <= -0.005) & (tv60 >= TURN_MIN) & (c >= 10)
            & (minute_of_day >= 60) & obs)
    ci = np.where(cond.fillna(False).to_numpy())[0]
    last = -10**9
    for i in ci:
        if grid[i] - last < COOLDOWN * 60:
            continue
        last = grid[i]
        POOL.append({"symbol": m, "ep": int(grid[i]), "tv60": float(tv60.iloc[i]),
                     "ret60": float(ret60.iloc[i] * 100),
                     "ret15": r(ret15.iloc[i] * 100), "ret5": r(ret5.iloc[i] * 100),
                     "pos": float(pos.iloc[i]), "msh": r(msh.iloc[i], 1),
                     "vol_accel": r(min(va.iloc[i], 50) if pd.notna(va.iloc[i]) else None, 3),
                     "upshare": r(upshare.iloc[i]), "minute_of_day": int(minute_of_day[i]),
                     "close": float(c.iloc[i])})

pool = pd.DataFrame(POOL)
pool["day"] = pd.to_datetime(pool["ep"] + 9 * 3600, unit="s").dt.strftime("%Y-%m-%d")
pool["entry_ep"] = pool["ep"] + 60
pool["entry_px"] = [float(open_by[m][1][np.searchsorted(open_by[m][0], t, side="right")]) if
                    np.searchsorted(open_by[m][0], t, side="right") < len(open_by[m][0]) else np.nan
                    for m, t in zip(pool["symbol"], pool["entry_ep"])]
pool["entry_px"] = pool["entry_px"].fillna(pool["close"])
pool["exit_px"] = [float(close_by[m][1][np.searchsorted(close_by[m][0], t + HOLD * 60, side="right") - 1])
                   if np.searchsorted(close_by[m][0], t + HOLD * 60, side="right") > 0 and
                   close_by[m][0][np.searchsorted(close_by[m][0], t + HOLD * 60, side="right") - 1] >= t + (HOLD - 15) * 60
                   else np.nan for m, t in zip(pool["symbol"], pool["entry_ep"])]
pool = pool.dropna(subset=["exit_px"])
pool["pnl"] = [net(a, b) for a, b in zip(pool["entry_px"], pool["exit_px"])]
pool.to_pickle(os.path.join(OUT, "pool_loose.pkl"))
pd.DataFrame(EVENTS).to_pickle(os.path.join(OUT, "events.pkl"))
print("pool", len(pool), "events", len(EVENTS), flush=True)


def arm(mask, rank_col, ascending=False, label="", min_n_per_day=0):
    sub = pool[mask].copy()
    sub = sub.sort_values(["day", rank_col], ascending=[True, ascending])
    take = sub.groupby("day", group_keys=False).head(BUDGET)
    return take


def report(take):
    return {**stats(take["pnl"]), "ci95": boot(take), "excl_top3": r(np.mean(sorted(take["pnl"], reverse=True)[3:]))}


EV = pd.DataFrame(EVENTS)


def capture(take):
    by = {}
    for t in take.itertuples(index=False):
        by.setdefault(t.symbol, []).append(int(t.entry_ep))
    cap, lead = 0, []
    for row in EV.itertuples(index=False):
        arr = by.get(row.symbol, [])
        hits = [x for x in arr if row.onset_ep - 3600 <= x <= row.onset_ep + 300]
        if hits:
            cap += 1
            pre = [row.onset_ep - x for x in hits if x <= row.onset_ep]
            if pre:
                lead.append(min(pre) / 60)
    return {"events": len(EV), "captured": cap, "capture_rate_pct": r(100 * cap / max(len(EV), 1), 2),
            "lead_median_min": r(np.median(lead)) if lead else None}


pool["quality"] = (pool["vol_accel"].fillna(0) * (pool["ret60"].abs())).clip(upper=200)
arms = {
    "A_현행규칙(재구성·pos≤0.15·ret60≤-1.5·유동성순)": arm((pool["pos"] <= 0.15) & (pool["ret60"] <= -1.5), "tv60"),
    "M1_완화(pos≤0.40·ret60≤-0.5·유동성순)": arm(pool["pos"] <= 0.40, "tv60"),
    "M2_완화+품질순(거래량가속×낙폭)": arm(pool["pos"] <= 0.40, "quality"),
    "M3_완화+가속필터(vol_accel≥1.5)": arm((pool["pos"] <= 0.40) & (pool["vol_accel"] >= 1.5), "tv60"),
    "M4_완화+09-11 제외+유동성순": arm((pool["pos"] <= 0.40) & (~pool["minute_of_day"].between(540, 660)), "tv60"),
}
res = {}
for k, take in arms.items():
    tr = take[take["day"] < TRAIN_END]
    te = take[take["day"] >= TRAIN_END]
    res[k] = {"all": report(take), "train": report(tr), "test": report(te),
              "n_per_day": r(len(take) / take["day"].nunique(), 2),
              "capture": capture(take)}
    print(k, res[k]["all"]["n"], res[k]["all"]["mean_pct"], res[k]["test"]["mean_pct"], res[k]["capture"]["capture_rate_pct"], flush=True)

json.dump({"pool_rows": len(pool), "events": len(EV), "arms": res,
           "note": "같은 예산 20건/일·30분 쿨다운·120분 만기·왕복 0.1999%. 학습 11-18~23 / 시험 11-24~26."},
          open(os.path.join(OUT, "early_pool.json"), "w"), ensure_ascii=False, indent=1, default=str)
