#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P79 트랙D 8단계 — 시장별 추가 연구(KR 전일종가 기준·마감 인접, US 프리마켓, UP 시간대).

사용: d_market.py KR | KR_EOD | US_PRE | UP
산출: out/market_<x>.json
"""
from __future__ import annotations

import glob
import json
import os
import sys
import time

import numpy as np
import polars as pl

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import d_common as C
import d_lib as L
import d_stream as S

OUT = "<WORKSPACE>/research/.p79_track_d/out"
P78 = "<WORKSPACE>/research/.p78_work/out"


def kr_prevclose():
    """KR: 장중(+5% from 당일 시가) vs 전일종가 기준(+5% from 전일 종가) 사건 수."""
    t0 = time.time()
    rows = 0
    tot = dict(days=0, intraday=0, prevclose=0, both=0, gap_only=0, intraday_only=0)
    by_day = {}
    for s, d in S.iter_symbols("KR", "full", C.CUTOFF_TS):
        ts, o, h, c = d["ts"], d["o"], d["h"], d["c"]
        days = d["days"]
        start = 0
        prev_close = np.nan
        for i in range(1, days.size + 1):
            if i == days.size or days[i] != days[start]:
                if i - start >= 30:
                    dopen = float(o[start]); mx = float(np.max(h[start:i])); cl = float(c[i - 1])
                    intra = (mx / dopen - 1) * 100 >= 5
                    prevc = (mx / prev_close - 1) * 100 >= 5 if np.isfinite(prev_close) and prev_close > 0 else None
                    if prevc is not None:
                        tot["days"] += 1
                        tot["intraday"] += int(intra); tot["prevclose"] += int(prevc)
                        tot["both"] += int(intra and prevc)
                        tot["gap_only"] += int(prevc and not intra)
                        tot["intraday_only"] += int(intra and not prevc)
                        dk = C.day_str(int(days[start]), "KR")
                        b = by_day.setdefault(dk, dict(days=0, intraday=0, prevclose=0))
                        b["days"] += 1; b["intraday"] += int(intra); b["prevclose"] += int(prevc)
                prev_close = float(c[i - 1])
                start = i
        rows += 1
    res = dict(symbols=rows, **tot)
    res["share_prevclose_only_of_prevclose"] = round(tot["gap_only"] / max(tot["prevclose"], 1), 4)
    res["share_intraday_of_prevclose"] = round(tot["intraday"] / max(tot["prevclose"], 1), 4)
    res["by_day"] = by_day
    json.dump(res, open(f"{OUT}/market_KR_prevclose.json", "w"), ensure_ascii=False, indent=1)
    print("KR prevclose", res, f"{time.time()-t0:.0f}s")


def kr_eod():
    """KR: 마감 60분 이내 신호 — 당일 종가 청산 vs 익일 보유(다음날 시가→종가)."""
    sig = pl.concat([pl.read_parquet(f) for f in sorted(glob.glob(f"{P78}/signals_KR_full_part*.parquet"))],
                    how="vertical_relaxed")
    sig = sig.filter(pl.col("pattern").is_in(("P1_QUIET_BOTTOM", "P2_PULLBACK", "P3_REL_STRENGTH",
                                             "P4_SQUEEZE_BREAKOUT", "P5_QB_REL", "B_GEN3")))
    late = sig.filter(pl.col("hour").cast(pl.Int64) >= 14)
    by = {}
    for k, g in late.group_by("symbol"):
        by[k[0]] = g["ts"].to_numpy().astype(np.int64)
    same, nxt, n = [], [], 0
    for s, d in S.iter_symbols("KR", "full", C.CUTOFF_TS):
        a = by.get(s)
        if a is None:
            continue
        ts, o, h, l, c = d["ts"], d["o"], d["h"], d["l"], d["c"]
        days = d["days"]
        for t in a:
            j = int(np.searchsorted(ts, t, side="right"))
            if j >= c.size:
                continue
            day = int(days[j - 1])
            k_end = j
            while k_end < c.size and int(days[k_end]) == day:
                k_end += 1
            if k_end >= c.size:
                continue
            k_next_end = k_end
            nd = int(days[k_end])
            while k_next_end < c.size and int(days[k_next_end]) == nd:
                k_next_end += 1
            if k_next_end <= k_end:
                continue
            px = float(o[j])
            if not (px > 0):
                continue
            same.append((float(c[k_end - 1]) / px - 1) * 100)
            o2 = float(o[k_end]); c2 = float(c[k_next_end - 1])
            if o2 > 0:
                nxt.append((c2 / o2 - 1) * 100)
            n += 1
    def st(x):
        x = np.array([v for v in x if np.isfinite(v)])
        return dict(n=int(x.size), mean=round(float(x.mean()), 3), median=round(float(np.median(x)), 3),
                    win=round(float((x > 0).mean()), 4)) if x.size else {}
    res = dict(late_signals=n, same_day=st(same), next_day=st(nxt))
    json.dump(res, open(f"{OUT}/market_KR_eod.json", "w"), ensure_ascii=False, indent=1)
    print("KR EOD", res)


def us_pre():
    """US 프리마켓(04:00~09:30 ET): 봉·거래량 존재 범위와 +5% 사건·성과."""
    t0 = time.time()
    cap = dict(bars=0, vol_bars=0, symbols=0, events={2.0: 0, 3.0: 0, 5.0: 0})
    ev_rows = []
    for n, (s, d) in enumerate(S.iter_symbols("US", "pre", C.CUTOFF_TS)):
        cap["symbols"] += 1
        cap["bars"] += int(d["c"].size)
        cap["vol_bars"] += int((d["v"] > 0).sum())
        f = C.features(d)
        f["rel30"] = f["ret_30"]
        f["mkt_med30"] = np.nan
        fr = L.FwdRange(d["ts"], d["h"], d["l"])
        ent = np.r_[d["o"][1:], np.nan]
        topen = np.isfinite(f["turnover_60"]) & (f["turnover_60"] >= C.MARKETS["US"]["turnover_floor"])
        for r in L.event_rows("US", s, d, f, fr, ent, {}, int(d["ts"][-1] + 60), 1.0, 5e5):
            if r["th"] != 5.0:
                continue
            cap["events"][r["th"]] += 1
            ev_rows.append(dict(symbol=s, session="pre", ts=r["ts"], entry=r["entry_px"], fmax60=r["fmax60"],
                                fret120=r["fret120"], race=r["race"], turnover_ok=int(r["turnover_ok"]),
                                t2=r.get("t2")))
        if (n + 1) % 400 == 0:
            print(f"  pre {n+1} {time.time()-t0:.0f}s", flush=True)
    e = pl.DataFrame(ev_rows) if ev_rows else pl.DataFrame()
    if e.height:
        cost = 0.20
        net = np.where(e["race"].to_numpy() == "TP_FIRST", 2.0,
                       np.where(e["race"].to_numpy() == "SL_FIRST", -1.5,
                                e["fret120"].to_numpy().astype(np.float64))) - cost
        cap["ev5"] = dict(n=e.height, turnover_ok=int(e["turnover_ok"].sum()),
                          p2_60=round(float(np.nanmean(e["fmax60"].to_numpy() >= 2)), 4),
                          net_tp2sl15=round(float(np.nanmean(net)), 3),
                          net_turnover_ok=round(float(np.nanmean(net[e["turnover_ok"].to_numpy() == 1])), 3)
                          if (e["turnover_ok"].to_numpy() == 1).any() else None)
        e.write_parquet(f"{OUT}/us_pre_events.parquet")
    cap["elapsed"] = round(time.time() - t0, 1)
    json.dump(cap, open(f"{OUT}/market_US_pre.json", "w"), ensure_ascii=False, indent=1)
    print("US pre", {k: v for k, v in cap.items() if k != "ev5"}, cap.get("ev5"))


def up_hours():
    """UP: 시간대·거래대금 구간·진입지연 구간별 성과(기존 P1~P5+GEN3, 15일 DB)."""
    sig = pl.concat([pl.read_parquet(f) for f in sorted(glob.glob(f"{P78}/signals_UP_full_part*.parquet"))],
                    how="vertical_relaxed")
    sig = sig.filter(pl.col("pattern").is_in(("P1_QUIET_BOTTOM", "P2_PULLBACK", "P3_REL_STRENGTH",
                                             "P4_SQUEEZE_BREAKOUT", "P5_QB_REL", "B_GEN3")))
    cost = 0.20
    d = sig.to_dicts()
    def agg(rs):
        if not rs:
            return None
        n1 = np.array([r["TP2_SL1.5_120_net"] - cost for r in rs if r["TP2_SL1.5_120_net"] is not None])
        f6 = np.array([r["FIX60_net"] - cost for r in rs if r["FIX60_net"] is not None])
        return dict(alerts=len(rs), net_tp2sl15=round(float(n1.mean()), 3) if n1.size else None,
                    net_fix60=round(float(f6.mean()), 3) if f6.size else None,
                    p2_60=round(float(np.mean([r["h60_fmax"] is not None and r["h60_fmax"] >= 2 for r in rs])), 4))
    hrs = {}
    for r in d:
        h = int(r["hour"])
        b = f"{(h//6)*6:02d}-{(h//6)*6+6:02d}"
        hrs.setdefault(b, []).append(r)
    lt = np.array([r["log_turnover"] if r["log_turnover"] is not None else np.nan for r in d])
    qs = np.nanquantile(lt[np.isfinite(lt)], [0.2, 0.4, 0.6, 0.8])
    liq = {}
    for r in d:
        v = r["log_turnover"]
        if v is None or not np.isfinite(v):
            continue
        b = int(np.searchsorted(qs, v))
        liq.setdefault(f"Q{b+1}", []).append(r)
    dl = {}
    for r in d:
        v = r["entry_delay_sec"]
        if v is None:
            continue
        b = "0-60s" if v <= 60 else ("60-180s" if v <= 180 else ("180-600s" if v <= 600 else ">600s"))
        dl.setdefault(b, []).append(r)
    res = dict(n=len(d), by_hour={k: agg(v) for k, v in sorted(hrs.items())},
               by_liquidity={k: agg(v) for k, v in sorted(liq.items())},
               by_entry_delay={k: agg(v) for k, v in sorted(dl.items())},
               liquidity_edges=[round(float(x), 2) for x in qs])
    json.dump(res, open(f"{OUT}/market_UP_hours.json", "w"), ensure_ascii=False, indent=1)
    print("UP hours", {k: v["net_fix60"] for k, v in res["by_hour"].items()}, {k: v["net_fix60"] for k, v in res["by_entry_delay"].items()})


if __name__ == "__main__":
    w = sys.argv[1]
    {"KR": kr_prevclose, "KR_EOD": kr_eod, "US_PRE": us_pre, "UP": up_hours}[w]()
