#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""#14 — KR 세션종료 CENSORED 익일보유 A/B.

표본: P78 KR 스캔 시그널 152,736건 중 h60_status=CENSORED 30,278건(원 보고서 수치와 동일).
정책(진입·비용 동일, 청산만 교체):
  A  당일 마지막 관측봉 종가 청산(현행)
  B1 익일 첫 관측봉 시가 청산(갭 그대로 노출)
  B2 익일 첫 30분(09:00~09:29) 마지막 관측봉 종가 청산
  B3 익일 첫 30분 안에서 TP+2%/SL-1.5%(같은 봉 동시터치=SL 우선), 미달이면 09:29 종가
비용: KR 왕복 0.41%(수수료 0.03% + 거래세 0.23% + 슬리피지 0.15%) — 네 정책 동일.
산출: out/kr_censored_ab.json
"""
from __future__ import annotations

import glob
import json
import os
import sys
from collections import defaultdict

import numpy as np
import polars as pl

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from t3_common import KR_DB, OUT, day_bootstrap_ci, describe, kst_str, ro

COST = 0.0041
SESS_A, SESS_B = 540, 930        # 09:00~15:29 KST
EARLY_END = 600                   # 09:30


def load_signals():
    fs = sorted(glob.glob("<WORKSPACE>/research/.p78_work/out/signals_KR_full_part*.parquet"))
    df = pl.concat([pl.read_parquet(f) for f in fs])
    n_all = df.height
    c = df.filter(pl.col("h60_status") == "CENSORED")
    cols = ["symbol", "ts", "entry_ts", "entry", "pattern", "family", "hour",
            "h60_obs_bars", "h60_fmax", "h60_fret", "FIX60_net", "FIX60_reason",
            "FIX60_exit_ts", "ret_5", "ret_15", "ret_30", "ret_60", "volx_5", "volx_15",
            "pos60", "rel30", "cost_pct"]
    c = c.select([k for k in cols if k in c.columns])
    return n_all, c


def build_day_maps(con, symbols):
    """{symbol: {kst_day: dict(first_open, first_ts, last_close, last_ts,
                              e_open, e_close, e_high, e_low, e_n)}}  (e = 09:00~09:29)"""
    out = {}
    for k, s in enumerate(symbols):
        rows = con.execute(
            "SELECT ts_utc,open,high,low,close FROM candles_1m WHERE symbol=? ORDER BY ts_utc",
            (s,)).fetchall()
        if not rows:
            continue
        a = np.array(rows, dtype=np.float64)
        ts = a[:, 0].astype(np.int64)
        mins = (((ts + 9 * 3600) // 60) % 1440)
        days = ((ts + 9 * 3600) // 86400)
        m = (mins >= SESS_A) & (mins < SESS_B)
        if m.sum() < 2:
            continue
        ts, o, h, l, c, mins, days = ts[m], a[m, 1], a[m, 2], a[m, 3], a[m, 4], mins[m], days[m]
        d = {}
        for dy in np.unique(days):
            w = np.flatnonzero(days == dy)
            ew = w[mins[w] < EARLY_END]
            d[int(dy)] = dict(first_open=float(o[w[0]]), first_ts=int(ts[w[0]]),
                              last_close=float(c[w[-1]]), last_ts=int(ts[w[-1]]),
                              e_open=float(o[ew[0]]) if ew.size else np.nan,
                              e_close=float(c[ew[-1]]) if ew.size else np.nan,
                              e_high=float(h[ew].max()) if ew.size else np.nan,
                              e_low=float(l[ew].min()) if ew.size else np.nan,
                              e_n=int(ew.size))
        out[s] = d
        if (k + 1) % 400 == 0:
            print(f"  days {k+1}/{len(symbols)}", flush=True)
    return out


def main():
    n_all, sig = load_signals()
    print("signals", n_all, "censored", sig.height, flush=True)
    syms = sorted(sig["symbol"].unique().to_list())
    con = ro(KR_DB)
    dm = build_day_maps(con, syms)
    con.close()

    rows = []
    miss_day = 0
    for r in sig.iter_rows(named=True):
        s = r["symbol"]
        ts = int(r["ts"])
        kd = (ts + 9 * 3600) // 86400
        dd = dm.get(s)
        if not dd or int(kd) not in dd:
            miss_day += 1
            continue
        cur = dd[int(kd)]
        nxt_keys = [k for k in dd if k > int(kd)]
        if not nxt_keys:
            continue
        nxt = dd[min(nxt_keys)]
        entry = float(r["entry"])
        if not (entry > 0):
            continue
        gA = (cur["last_close"] / entry - 1.0) * 100.0
        gB1 = (nxt["first_open"] / entry - 1.0) * 100.0
        gB2 = (nxt["e_close"] / entry - 1.0) * 100.0
        # B3: 익일 장초 TP/SL
        gB3 = np.nan
        if np.isfinite(nxt["e_high"]):
            tp = entry * 1.02
            sl = entry * 0.985
            if nxt["e_low"] <= sl and nxt["e_high"] >= tp:
                gB3 = -1.5      # 동시 터치 불명 → 보수적
            elif nxt["e_low"] <= sl:
                gB3 = -1.5
            elif nxt["e_high"] >= tp:
                gB3 = 2.0
            else:
                gB3 = (nxt["e_close"] / entry - 1.0) * 100.0
        gap = (nxt["first_open"] / cur["last_close"] - 1.0) * 100.0
        early = ((nxt["e_close"] / nxt["first_open"] - 1.0) * 100.0
                 if np.isfinite(nxt["e_close"]) else np.nan)
        rows.append(dict(day=int(kd), sym=s, entry_ts=int(r["entry_ts"]), entry=entry,
                         pattern=r["pattern"], hour=r["hour"],
                         exitA_ts=cur["last_ts"], exitA_time=kst_str(cur["last_ts"])[11:16],
                         next_ts=nxt["first_ts"], next_time=kst_str(nxt["first_ts"])[11:16],
                         gap_days=int(nxt["first_ts"] // 86400 - cur["last_ts"] // 86400),
                         gA=gA, gB1=gB1, gB2=gB2, gB3=gB3, gap=gap, early=early,
                         fix60=r["FIX60_net"], reason=r["FIX60_reason"],
                         e_n=nxt["e_n"]))
    print("rows", len(rows), "miss_day", miss_day, flush=True)
    R = {k: np.array([r[k] for r in rows], dtype=float) for k in
         ("day", "gA", "gB1", "gB2", "gB3", "gap", "early", "fix60")}
    days = R["day"].astype(np.int64)
    nc = COST * 100.0

    def agg(g):
        net = g - nc
        lo, hi = day_bootstrap_ci(net, days)
        d = describe(net)
        d["day_ci"] = [round(lo, 4) if lo is not None else None,
                       round(hi, 4) if hi is not None else None]
        d["sum"] = round(float(np.nansum(net)), 2)
        return d

    out = dict(source=dict(signals_total=int(n_all), censored=int(sig.height),
                          used=int(len(rows)), matched=bool(len(rows) > 0)),
               cost_pct=nc, exit_A="당일 세션 마지막 관측봉 종가",
               exit_B1="익일 첫 관측봉 시가", exit_B2="익일 09:00~09:29 마지막 관측봉 종가",
               exit_B3="익일 장초 TP+2%/SL-1.5%(동시터치 SL 우선)",
               policies=dict(A=agg(R["gA"]), B1=agg(R["gB1"]), B2=agg(R["gB2"]),
                             B3=agg(R["gB3"])))
    # 정책 간 차이(동일 표본 짝지음)
    for nm, g in (("B1_minus_A", R["gB1"] - R["gA"]), ("B2_minus_A", R["gB2"] - R["gA"]),
                  ("B3_minus_A", R["gB3"] - R["gA"])):
        lo, hi = day_bootstrap_ci(g, days)
        d = describe(g)
        d["day_ci"] = [round(lo, 4) if lo is not None else None,
                       round(hi, 4) if hi is not None else None]
        d["share_positive"] = round(float((g > 0).mean()), 4)
        out[f"diff_{nm}"] = d
    out["gap"] = describe(R["gap"])
    out["early_drift"] = describe(R["early"])
    out["cross_check_fix60"] = dict(
        n=int(np.isfinite(R["fix60"]).sum()),
        max_abs_diff=round(float(np.nanmax(np.abs(R["gA"] - R["fix60"]))), 6) if np.isfinite(R["fix60"]).any() else None,
        corr=round(float(np.corrcoef(R["gA"][np.isfinite(R["fix60"])],
                                     R["fix60"][np.isfinite(R["fix60"])])[0, 1]), 6)
        if np.isfinite(R["fix60"]).sum() > 10 else None)

    # 갭 꼬리·위험
    g = R["gap"][np.isfinite(R["gap"])]
    out["gap_risk"] = dict(n=int(g.size), p1=round(float(np.percentile(g, 1)), 3),
                           p5=round(float(np.percentile(g, 5)), 3),
                           le_m2=round(float((g <= -2).mean()), 4),
                           le_m5=round(float((g <= -5).mean()), 4),
                           ge_p5=round(float((g >= 5).mean()), 4),
                           min=round(float(g.min()), 3), max=round(float(g.max()), 3))
    # 청산시각·다음세션 시각 분포
    import collections
    ta = collections.Counter(r["exitA_time"][:2] + ":" + str(int(r["exitA_time"][3:5]) // 10 * 10) for r in rows)
    tn = collections.Counter(r["next_time"][:2] for r in rows)
    out["exit_time_mix"] = dict(day_last_hour=dict(sorted(ta.items())),
                                next_first_hour=dict(sorted(tn.items())))
    day_gap = collections.Counter(r["gap_days"] for r in rows)
    out["calendar_gap_days"] = {str(k): v for k, v in sorted(day_gap.items())}
    # 일별 평균(정책별)
    by_day = {}
    for d in np.unique(days):
        w = days == d
        by_day[kst_str(int(d) * 86400 - 9 * 3600)[:10]] = dict(
            n=int(w.sum()),
            A=round(float(np.nanmean(R["gA"][w] - nc)), 4),
            B1=round(float(np.nanmean(R["gB1"][w] - nc)), 4),
            B2=round(float(np.nanmean(R["gB2"][w] - nc)), 4),
            B3=round(float(np.nanmean(R["gB3"][w] - nc)), 4),
            gap=round(float(np.nanmean(R["gap"][w])), 4))
    out["by_day"] = by_day
    # 비용 스트레스(1.5배)
    out["cost_stress_1_5x"] = {k: round(float(np.nanmean(v - nc * 1.5)), 4)
                               for k, v in (("A", R["gA"]), ("B1", R["gB1"]),
                                            ("B2", R["gB2"]), ("B3", R["gB3"]))}
    json.dump(out, open(f"{OUT}/kr_censored_ab.json", "w"), ensure_ascii=False, indent=1)
    print(json.dumps({k: out[k] for k in ("source", "policies", "diff_B1_minus_A",
                                          "diff_B2_minus_A", "diff_B3_minus_A", "gap",
                                          "gap_risk", "calendar_gap_days")},
                     ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
