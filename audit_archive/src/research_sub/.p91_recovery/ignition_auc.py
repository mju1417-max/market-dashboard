#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""91차 #19552 2항 보강 — 상승 지속형(눌림 없는 급등)은 판단 시점 정보로 선별 가능한가?

89차는 '눌림 뒤 급등' 369건에 대해 대조군 AUC 를 쟀다(rs15 0.383 등 약함).
여기서는 **눌림 없는 상승 지속형 469건**에 대해 같은 방식으로 AUC 를 잰다.
  · 급등군: 상승 지속형 사건의 onset−5분 봉(그 시점까지의 봉만 사용)
  · 대조군: 같은 시간대(±30분)·60분 거래대금 5분위 동일·다른 종목·그 종목 사건 없음(±60분),
            사건마다 최대 5개 고정 시드
  · 특징: pos(일중 위치) · ret5/15/60 · vol_accel · upshare · tv60 · breakout(직전 60분 고점 돌파)
출력: research/.p91_recovery/ignition_auc.json
읽기 전용: upbit_1m.db(mode=ro).
"""
from __future__ import annotations

import json
import os
import random
import sqlite3
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

WS = "<WORKSPACE>"
OUT = os.path.join(WS, "research", ".p91_recovery")
P89 = os.path.join(WS, "research", ".p89_p1")
P90 = os.path.join(WS, "research", ".p90_early")
UP_DB = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state", "upbit_1m.db")
KST = timezone(timedelta(hours=9))
W0, W1 = "2026-11-20", "2026-11-27"
PRE = 300           # onset −5분 봉


def log(*a):
    print(*a, flush=True)


def r(x, k=4):
    if x is None:
        return None
    try:
        v = float(x)
    except Exception:
        return None
    return None if (np.isnan(v) or np.isinf(v)) else round(v, k)


def auc(x_pos, x_neg):
    """Mann-Whitney AUC — 값이 큰 쪽이 급등군일 확률."""
    a = np.asarray([x for x in x_pos if x is not None and not np.isnan(x)], dtype=float)
    b = np.asarray([x for x in x_neg if x is not None and not np.isnan(x)], dtype=float)
    if not len(a) or not len(b):
        return None
    allv = np.concatenate([a, b])
    order = allv.argsort()
    ranks = np.empty(len(allv), dtype=float)
    ranks[order] = np.arange(1, len(allv) + 1)
    # ties → average rank
    s = pd.Series(allv)
    ranks = s.rank().to_numpy()
    ra = ranks[:len(a)].sum()
    return float((ra - len(a) * (len(a) + 1) / 2) / (len(a) * len(b)))


def main():
    con = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True, timeout=180)
    con.execute("pragma busy_timeout=180000")
    lo = int(datetime.fromisoformat(W0 + "T00:00:00").replace(tzinfo=KST).timestamp()) - 2 * 3600
    hi = int(datetime.fromisoformat(W1 + "T00:00:00").replace(tzinfo=KST).timestamp()) + 2 * 3600
    lo_s = datetime.fromtimestamp(lo, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    hi_s = datetime.fromtimestamp(hi, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    bars = pd.read_sql_query("select market, ts_utc, open, high, low, close, volume from candles_1m "
                             "where ts_utc>=? and ts_utc<?", con, params=[lo_s, hi_s])
    con.close()
    bars["ep"] = (pd.to_datetime(bars["ts_utc"], utc=True).dt.tz_localize(None)
                  .astype("datetime64[s]").astype("int64"))
    bars = bars.sort_values(["market", "ep"]).drop_duplicates(["market", "ep"])

    FEAT = {}
    for m, g in bars.groupby("market", sort=False):
        if len(g) < 200:
            continue
        g = g.set_index("ep")
        grid = pd.RangeIndex(int(g.index.min()), int(g.index.max()) + 1, 60)
        c = g["close"].reindex(grid).ffill()
        h = g["high"].reindex(grid).ffill()
        lo_ = g["low"].reindex(grid)
        v = g["volume"].reindex(grid).fillna(0.0)
        day = (grid.to_numpy() + 9 * 3600) // 86400
        dayser = pd.Series(day, index=grid)
        cum_h = h.groupby(dayser).cummax()
        cum_l = lo_.groupby(dayser).cummin()
        pos = (c - cum_l) / (cum_h - cum_l).replace(0, np.nan)
        tv60 = (c * v).rolling(60, min_periods=20).sum()
        va = v.rolling(5).mean() / v.shift(5).rolling(30).mean().replace(0, np.nan)
        df = pd.DataFrame({
            "ep": grid.to_numpy(), "close": c.to_numpy(),
            "ret5": (c / c.shift(5) - 1).to_numpy() * 100,
            "ret15": (c / c.shift(15) - 1).to_numpy() * 100,
            "ret60": (c / c.shift(60) - 1).to_numpy() * 100,
            "pos": pos.to_numpy(), "tv60": tv60.to_numpy(), "vol_accel": va.to_numpy(),
            "upshare": (c.diff() > 0).rolling(30).mean().to_numpy(),
            "brk": (c >= h.shift(1).rolling(60, min_periods=20).max()).to_numpy(),
            "observed": c.notna().to_numpy(),
        })
        df = df[df.observed]
        FEAT[m] = df.set_index("ep")

    ev = pd.read_pickle(os.path.join(P89, "events.pkl"))
    ev["day"] = pd.to_datetime(ev.onset_ep + 9 * 3600, unit="s").dt.strftime("%Y-%m-%d")
    evw = ev[(ev.day >= W0) & (ev.day < W1)].reset_index(drop=True)
    pool = pd.read_pickle(os.path.join(P90, "pool.pkl"))
    pw = pool[(pool.day >= W0) & (pool.day < W1)]
    bys = {}
    for s, e in zip(pw.symbol, pw.ep):
        bys.setdefault(s, []).append(int(e))
    evw["has_pool_prior60"] = [any(o - 3600 <= x <= o for x in bys.get(s, []))
                               for s, o in zip(evw.symbol, evw.onset_ep)]
    np_ev = evw[~evw.has_pool_prior60].reset_index(drop=True)
    log("events", len(evw), "no-pullback", len(np_ev))

    def feat_at(sym, ep):
        d = FEAT.get(sym)
        if d is None or ep not in d.index:
            return None
        return d.loc[ep]

    rows = []
    for x in np_ev.itertuples(index=False):
        f = feat_at(x.symbol, int(x.onset_ep) - PRE)
        if f is None:
            continue
        rows.append({"grp": "surge", "symbol": x.symbol, "ep": int(x.onset_ep), "tv60": f.tv60,
                     "ret5": f.ret5, "ret15": f.ret15, "ret60": f.ret60, "pos": f.pos,
                     "vol_accel": f.vol_accel, "upshare": f.upshare, "brk": float(f.brk)})
    surge = pd.DataFrame(rows)
    log("surge rows", len(surge))

    # 대조군: 같은 시간대(±30분)·같은 tv60 5분위·다른 종목·해당 종목 ±60분 사건 없음
    rnd = random.Random(890926)
    ev_by_sym = {}
    for x in evw.itertuples(index=False):
        ev_by_sym.setdefault(x.symbol, []).append(int(x.onset_ep))
    q_edges = np.percentile(surge["tv60"].dropna(), [20, 40, 60, 80])
    ctrl = []
    syms = list(FEAT.keys())
    for row in surge.itertuples(index=False):
        bucket = int(np.searchsorted(q_edges, row.tv60))
        taken = 0
        for _ in range(40):
            if taken >= 5:
                break
            s2 = syms[rnd.randrange(len(syms))]
            if s2 == row.symbol:
                continue
            t2 = row.ep + rnd.randrange(-30 * 60, 30 * 60 + 1, 60)
            f = feat_at(s2, t2)
            if f is None or pd.isna(f.tv60) or pd.isna(f.pos):
                continue
            if int(np.searchsorted(q_edges, f.tv60)) != bucket:
                continue
            if any(abs(t2 - e) <= 3600 for e in ev_by_sym.get(s2, [])):
                continue
            if pd.isna(f.ret5) or pd.isna(f.ret15) or pd.isna(f.ret60):
                continue
            ctrl.append({"grp": "ctrl", "symbol": s2, "ep": t2, "tv60": f.tv60, "ret5": f.ret5,
                         "ret15": f.ret15, "ret60": f.ret60, "pos": f.pos, "vol_accel": f.vol_accel,
                         "upshare": f.upshare, "brk": float(f.brk)})
            taken += 1
    ctl = pd.DataFrame(ctrl)
    log("control rows", len(ctl))

    out = {"meta": {"window": [W0, W1], "pre_offset_sec": PRE, "surge_rows": len(surge),
                    "control_rows": len(ctl), "event_type": "눌림 없이 상승한 유형(상승 지속형)만",
                    "definition": "사건 onset−5분 봉의 상태(그 시점까지의 봉만) vs 같은 시간대·같은 유동성 5분위 대조군",
                    "dev_test_split": "DEV 11-20~23 / TEST 11-24~26"},
            "median": {}, "auc": {}, "auc_dev_test": {}}
    for col in ("ret5", "ret15", "ret60", "pos", "tv60", "vol_accel", "upshare", "brk"):
        out["median"][col] = {"surge": r(np.nanmedian(surge[col].astype(float)), 3),
                              "ctrl": r(np.nanmedian(ctl[col].astype(float)), 3)}
        out["auc"][col] = r(auc(list(surge[col].astype(float)), list(ctl[col].astype(float))), 3)
        d = pd.to_datetime(surge.ep + 9 * 3600, unit="s").dt.strftime("%Y-%m-%d")
        sc = pd.to_datetime(ctl.ep + 9 * 3600, unit="s").dt.strftime("%Y-%m-%d")
        out["auc_dev_test"][col] = {
            "dev": r(auc(list(surge.loc[d < "2026-11-24", col].astype(float)),
                         list(ctl.loc[sc < "2026-11-24", col].astype(float))), 3),
            "test": r(auc(list(surge.loc[d >= "2026-11-24", col].astype(float)),
                          list(ctl.loc[sc >= "2026-11-24", col].astype(float))), 3)}
    json.dump(out, open(os.path.join(OUT, "ignition_auc.json"), "w"), ensure_ascii=False, indent=1)
    for k in out["auc"]:
        log("%-10s surge %8s ctrl %8s AUC %5s (dev %5s test %5s)" % (
            k, out["median"][k]["surge"], out["median"][k]["ctrl"], out["auc"][k],
            out["auc_dev_test"][k]["dev"], out["auc_dev_test"][k]["test"]))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
