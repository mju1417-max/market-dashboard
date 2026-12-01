#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P79 트랙D 5·6단계 — 동일 진입목록에서 청산구조 비교 + 신호 지연/유효시간.

사용: d_exits.py KR|US|UP
산출: out/exits_<m>.parquet (신호별 청산·지연 결과)
"""
from __future__ import annotations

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
USE = ("P1_QUIET_BOTTOM", "P2_PULLBACK", "P3_REL_STRENGTH", "P4_SQUEEZE_BREAKOUT", "P5_QB_REL",
       "B_GEN3", "N1_LOWVOL_INFLOW")
SRC = {"KR": f"{P78}/signals_KR_full_part*.parquet", "US": f"{P78}/signals_US_regular_part*.parquet",
       "UP": f"{P78}/signals_UP_full_part*.parquet"}
DELAYS = (120, 300, 600)


def load_signals(market):
    import glob
    fs = sorted(glob.glob(SRC[market]))
    d = pl.concat([pl.read_parquet(f) for f in fs], how="vertical_relaxed")
    keep = ["symbol", "ts", "day", "hour", "pattern", "entry", "entry_ts", "atr_pct_60", "is_train",
            "h120_fmax", "h120_fmin", "h120_fret", "race", "close", "log_turnover", "rel30"]
    d = d.filter(pl.col("pattern").is_in(USE)).select(keep)
    return d


def run(market):
    t0 = time.time()
    mode = "regular" if market == "US" else "full"
    sig = load_signals(market)
    by = {}
    for key, g in sig.sort("ts").group_by("symbol"):
        by[key[0]] = g
    rows = []
    n = 0
    for s, d in S.iter_symbols(market, mode, C.CUTOFF_TS):
        g = by.get(s)
        if g is None:
            continue
        n += 1
        ts, o, h, l, c = d["ts"], d["o"], d["h"], d["l"], d["c"]
        m = c.size
        data_end = int(ts[-1] + 60)
        sends = C.session_ends({s: d}, market, mode)
        sym = g["symbol"].to_numpy(); tsa = g["ts"].to_numpy().astype(np.int64)
        pats = g["pattern"].to_numpy(); atr = g["atr_pct_60"].to_numpy().astype(np.float64)
        closep = g["close"].to_numpy().astype(np.float64)
        days = g["day"].to_numpy(); hours = g["hour"].to_numpy()
        hmax = g["h120_fmax"].to_numpy().astype(np.float64)
        for i in range(tsa.size):
            j0 = int(np.searchsorted(ts, tsa[i], side="right"))
            if j0 >= m - 1:
                continue
            entry_px = float(o[j0])
            if not (np.isfinite(entry_px) and entry_px > 0):
                continue
            ses = sends.get(int(d["days"][j0 - 1])) if j0 > 0 else None
            ex = L.exit_variants(ts, o, h, l, c, j0, entry_px, float(atr[i]), ses, data_end)
            rec = dict(market=market, symbol=s, ts=int(tsa[i]), day=str(days[i]), hour=str(hours[i]),
                       pattern=str(pats[i]), entry_px=entry_px, close=float(closep[i]),
                       fmax120=float(hmax[i]), atr=float(atr[i]) if np.isfinite(atr[i]) else np.nan,
                       is_train=int(j0 and tsa[i] < C.CUTOFF_TS))
            for k, v in ex.items():
                rec[f"{k}_net"] = float(v["net"]) if np.isfinite(v["net"]) else np.nan
                rec[f"{k}_exit"] = int(v["exit_ts"]) if np.isfinite(v["exit_ts"]) else np.nan
                rec[f"{k}_hold"] = float(v["hold"]) if np.isfinite(v["hold"]) else np.nan
                rec[f"{k}_reason"] = v["reason"]
            # 지연 진입·유효시간
            for dl in DELAYS:
                jd = int(np.searchsorted(ts, tsa[i] + dl, side="left"))
                if jd >= m - 1:
                    continue
                px = float(o[jd])
                if not (np.isfinite(px) and px > 0):
                    continue
                exd = L.exit_variants(ts, o, h, l, c, jd, px, float(atr[i]), ses, data_end)
                v = exd["TP2SL15"]
                rec[f"d{dl}_net"] = float(v["net"]) if np.isfinite(v["net"]) else np.nan
                rec[f"d{dl}_move"] = (px / entry_px - 1.0) * 100.0
                rec[f"d{dl}_delay_sec"] = int(ts[jd] - (tsa[i] + 60))
                # 유효: 지연 진입가가 신호 종가 대비 ±0.5% 이내
                rec[f"d{dl}_valid"] = int(abs(px / float(closep[i]) - 1.0) <= 0.005 and np.isfinite(closep[i]))
            rows.append(rec)
        if n % 300 == 0:
            print(f"  {market} {n} sig_rows={len(rows)} {time.time()-t0:.0f}s", flush=True)
    df = pl.DataFrame(rows, infer_schema_length=None)
    df.write_parquet(f"{OUT}/exits_{market}.parquet")
    meta = dict(market=market, symbols=len(by), rows=df.height, elapsed=round(time.time() - t0, 1),
                patterns={k: int(v) for k, v in df["pattern"].value_counts().rows()})
    json.dump(meta, open(f"{OUT}/exits_{market}.json", "w"), ensure_ascii=False, indent=1)
    print(f"[{market}] exits done rows={df.height} {time.time()-t0:.0f}s")


if __name__ == "__main__":
    run(sys.argv[1])
