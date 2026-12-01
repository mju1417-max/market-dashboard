#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P79 트랙D 2단계 — 급등사건 포착 분류(사전포착/늦은포착/미포착/관측불가).

사용: d_capture.py
산출(out/): capture_<market>.json, cap_<market>.parquet (사건별 분류)
"""
from __future__ import annotations

import glob
import json
import os
import sys

import numpy as np
import polars as pl

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import d_common as C

OUT = "<WORKSPACE>/research/.p79_track_d/out"
P78 = "<WORKSPACE>/research/.p78_work/out"
EXISTING = ("P1_QUIET_BOTTOM", "P2_PULLBACK", "P3_REL_STRENGTH", "P4_SQUEEZE_BREAKOUT", "P5_QB_REL",
            "B_GEN3")

TAGS = {"KR": ("KR", f"{P78}/signals_KR_full_part*.parquet"),
        "US": ("US", f"{P78}/signals_US_regular_part*.parquet"),
        "UP90": ("UP90", f"{OUT}/signals_UP90.parquet")}


def load_events(market):
    fs = sorted(glob.glob(f"{OUT}/events_{market}_*.parquet"))
    return pl.concat([pl.read_parquet(f) for f in fs], how="vertical_relaxed")


def load_signals(market, pat):
    fs = sorted(glob.glob(pat))
    if len(fs) == 1:
        d = pl.read_parquet(fs[0])
    else:
        d = pl.concat([pl.read_parquet(f) for f in fs], how="vertical_relaxed")
    d = d.filter(pl.col("pattern").is_in(EXISTING)).select(["symbol", "ts", "pattern"])
    return d.sort(["symbol", "ts"])


def classify(market):
    ev = load_events(market)
    sg = load_signals(market, TAGS[market][1])
    # 종목별 신호 시각 배열
    sig = {}
    for key, g in sg.group_by("symbol"):
        sig[key[0]] = g["ts"].to_numpy().astype(np.int64)
    syms = ev["symbol"].to_numpy()
    ts = ev["ts"].to_numpy().astype(np.int64)
    elig = ev["elig"].to_numpy().astype(int)
    pre = ev["pre_bars"].to_numpy().astype(int)
    ths = ev["th"].to_numpy().astype(float)
    cap = np.full(syms.size, "미포착", dtype=object)
    lead = np.full(syms.size, np.nan)
    lag = np.full(syms.size, np.nan)
    which = np.full(syms.size, "", dtype=object)
    cache = {}
    for i in range(syms.size):
        s = syms[i]
        a = sig.get(s)
        if a is None or a.size == 0:
            continue
        if s not in cache:
            cache[s] = a
        arr = cache[s]
        j = int(np.searchsorted(arr, ts[i], side="right")) - 1
        if j >= 0:
            d = ts[i] - int(arr[j])
            lead[i] = d / 60.0
        j2 = int(np.searchsorted(arr, ts[i], side="left"))
        if j2 < arr.size:
            lag[i] = (int(arr[j2]) - ts[i]) / 60.0
    out_of_view = (elig == 0) | (pre < 30)
    pre_hit = np.isfinite(lead) & (lead >= 0) & (lead <= 60)
    late_hit = np.isfinite(lag) & (lag > 0) & (lag <= 30)
    cap[~out_of_view & pre_hit] = "사전포착"
    cap[~out_of_view & ~pre_hit & late_hit] = "늦은포착"
    cap[out_of_view] = "관측불가"
    res = {}
    for th in (2.0, 3.0, 5.0):
        m = ths == th
        n = int(m.sum())
        rec = dict(n=n, observed=int((m & ~out_of_view).sum()),
                   unobserved=int((m & out_of_view).sum()),
                   pre=int((m & (cap == "사전포착")).sum()),
                   late=int((m & (cap == "늦은포착")).sum()),
                   miss=int((m & (cap == "미포착")).sum()))
        obs = max(rec["observed"], 1)
        rec["pre_rate_of_obs"] = round(rec["pre"] / obs, 4)
        rec["pre_rate_of_all"] = round(rec["pre"] / max(n, 1), 4)
        rec["late_rate_of_obs"] = round(rec["late"] / obs, 4)
        rec["miss_rate_of_obs"] = round(rec["miss"] / obs, 4)
        for w in (15, 30, 60):
            rec[f"pre_rate_within_{w}m"] = round(float((m & np.isfinite(lead) & (lead >= 0) & (lead <= w)).sum()) / obs, 4)
        lm = lead[m & np.isfinite(lead) & (lead >= 0) & (lead <= 60)]
        if lm.size:
            rec["lead_median_min"] = round(float(np.median(lm)), 1)
            rec["lead_p25_min"] = round(float(np.percentile(lm, 25)), 1)
        rec["unobs_reason"] = dict(
            not_elig=int((m & (elig == 0)).sum()), gap=int((m & (pre < 30)).sum()),
            hist=int((m & (ev["elig_hist"].to_numpy() == 0)).sum()),
            turnover=int((m & (ev["elig_to"].to_numpy() == 0)).sum()))
        res[str(th)] = rec
    # 시간대·요일 분포 및 관측불가 사유(5% 기준)
    m5 = ths == 5.0
    hb = {}
    for h, c in zip(ev["hour"].to_numpy()[m5], cap[m5]):
        hb.setdefault(h, {}).setdefault(c, 0)
        hb[h][c] += 1
    res["by_hour_5"] = hb
    # 포착별 사후 성과 비교용 요약(사건 후 60분 내 +2% 추가 도달, 120분 유지수익)
    perf = {}
    fm = ev["fmax60"].to_numpy(); fr = ev["fret120"].to_numpy()
    for th in (2.0, 3.0, 5.0):
        for c in ("사전포착", "늦은포착", "미포착"):
            mm = (ths == th) & (cap == c) & np.isfinite(fm)
            if mm.sum() == 0:
                continue
            perf.setdefault(str(th), {})[c] = dict(n=int(mm.sum()),
                                                 fmax60_mean=round(float(np.nanmean(fm[mm])), 3),
                                                 fret120_mean=round(float(np.nanmean(fr[mm & np.isfinite(fr)])), 3) if (mm & np.isfinite(fr)).any() else None)
    res["outcome_by_capture"] = perf
    pl.DataFrame(dict(symbol=syms, ts=ts, th=ths, day=ev["day"].to_numpy(),
                      hour=ev["hour"].to_numpy(), cap=cap, lead_min=lead, lag_min=lag,
                      elig=elig, pre_bars=pre)).write_parquet(f"{OUT}/cap_{market}.parquet")
    json.dump(res, open(f"{OUT}/capture_{market}.json", "w"), ensure_ascii=False, indent=1, default=str)
    print(f"[{market}] capture done", {k: (v['pre_rate_of_obs'] if isinstance(v, dict) and 'pre_rate_of_obs' in v else None) for k, v in res.items() if k in ('2.0', '3.0', '5.0')})
    return res


if __name__ == "__main__":
    for m in ("KR", "US", "UP90"):
        classify(m)
