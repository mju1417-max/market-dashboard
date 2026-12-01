#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P79 트랙D 1단계 — 3시장 전수 급등사건 추출(+2/+3/+5%) + 대조군 표본.

사용: d_sweep.py KR | US | UP90
산출(out/): events_<m>.parquet, control_<m>.parquet, sweep_<m>.json
"""
from __future__ import annotations

import gc
import json
import os
import sys
import time

import numpy as np
import polars as pl

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import d_common as C
import d_lib as L

OUT = "<WORKSPACE>/research/.p79_track_d/out"
os.makedirs(OUT, exist_ok=True)
CTRL_EVERY = int(os.environ.get("CTRL_EVERY", "40"))
FLUSH = int(os.environ.get("FLUSH", "20000"))


def _flush(rows, path_tag, k):
    if not rows:
        return k
    pl.DataFrame(rows, infer_schema_length=None).write_parquet(f"{OUT}/{path_tag}_{k:02d}.parquet")
    return k + 1


def symbol_pass(market, s, d, f, mkt, sends, cfg, day_refs, split_ts, ev_rows, ct_rows, cov, pop_rows=None):
    ts, o, h, l, c, v = d["ts"], d["o"], d["h"], d["l"], d["c"], d["v"]
    m = c.size
    data_end = int(ts[-1] + 60)
    fr = L.FwdRange(ts, h, l)
    ent_o = np.r_[o[1:], np.nan]

    recency = np.zeros(m, bool)
    recency[1:] = (np.diff(ts) <= 300)
    ar = np.arange(m)
    span_ok = np.ones(m, bool)
    ii = ar[C.MIN_HIST:]
    span_ok[ii] = (ts[ii] - ts[ii - C.MIN_HIST]) <= 3 * 86400
    hist_ok = ar >= C.MIN_HIST
    to_ok = np.isfinite(f["turnover_60"]) & (f["turnover_60"] >= cfg["turnover_floor"])
    px_ok = c >= cfg["price_floor"]
    elig = hist_ok & recency & span_ok & to_ok & px_ok & (ar + 1 < m)
    cov["bars"] += int(m)
    cov["eligible"] += int(elig.sum())
    cov["hist_ok"] += int(hist_ok.sum())
    cov["to_ok"] += int(to_ok.sum())
    cov["price_ok"] += int(px_ok.sum())

    day_arr, open_arr, prev_arr = day_refs
    rows = L.event_rows(market, s, d, f, fr, ent_o, sends, data_end,
                        cfg["price_floor"], cfg["turnover_floor"])
    evts = []
    for r in rows:
        i = r["idx"]
        r["elig_hist"] = int(hist_ok[i]); r["elig_to"] = int(to_ok[i])
        r["elig_recency"] = int(recency[i]); r["elig_span"] = int(span_ok[i])
        r["elig"] = int(elig[i])
        r["pre_bars"] = int(i - np.searchsorted(ts, ts[i] - 3600, side="right") + 1)
        r["prev_close"] = float(prev_arr.get(int(day_arr[i]), np.nan))
        r["day_open"] = float(open_arr.get(int(day_arr[i]), np.nan))
        with np.errstate(invalid="ignore", divide="ignore"):
            r["gap_pct"] = (r["entry_px"] / r["prev_close"] - 1.0) * 100.0 if r["prev_close"] > 0 else np.nan
        r["split_tr"] = int(ts[i] < split_ts)
        evts.append(r)
        cov["events"][str(r["th"])] = cov["events"].get(str(r["th"]), 0) + 1
        if r["elig"]:
            cov["events_elig"][str(r["th"])] = cov["events_elig"].get(str(r["th"]), 0) + 1
    ev_rows.extend(evts)

    e2 = np.array([r["ts"] for r in evts if r["th"] == 2.0], dtype=np.int64)
    cand = np.flatnonzero(elig)
    cand = cand[::CTRL_EVERY]
    if e2.size:
        pos = np.searchsorted(e2, ts[cand])
        near = np.zeros(cand.size, bool)
        for dd in (-1, 0):
            j = np.clip(pos + dd, 0, e2.size - 1)
            near |= (np.abs(ts[cand] - e2[j]) <= 1800)
        cand = cand[~near]
    for i in cand:
        try:
            ct_rows.append(L.ctrl_row(market, s, d, f, fr, ent_o, sends, data_end, i))
        except Exception:
            continue
    cov["ctrl_sample"] += int(cand.size)
    if pop_rows is not None:
        pc = np.flatnonzero(elig)[::CTRL_EVERY]
        for i in pc:
            try:
                pop_rows.append(L.pop_row(market, s, d, f, fr, ent_o, sends, data_end, i))
            except Exception:
                continue
        cov["pop_sample"] += int(pc.size)
    return rows


def day_reference(d, market):
    """(dayidx 배열, 당일 첫 봉 시가 dict, 전일 마지막 종가 dict)."""
    days = d["days"]
    opens, closes = {}, {}
    start = 0
    for i in range(1, days.size + 1):
        if i == days.size or days[i] != days[start]:
            dy = int(days[start])
            opens[dy] = float(d["o"][start])
            closes[dy] = float(d["c"][i - 1])
            start = i
    prev = {}
    ks = sorted(closes)
    for a, b in zip(ks, ks[1:]):
        prev[b] = closes[a]
    return days, opens, prev


def run(market):
    t0 = time.time()
    cfg = C.MARKETS["UP" if market == "UP90" else market]
    mode = "full" if market in ("KR", "UP", "UP90") else "regular"
    cov = dict(market=market, bars=0, eligible=0, hist_ok=0, to_ok=0, price_ok=0,
               events={}, events_elig={}, ctrl_sample=0, pop_sample=0, symbols=0)
    ev_rows, ct_rows, pop_rows = [], [], []
    ek = ck = pk = 0
    grid = None
    if market == "UP90":
        mm = "UP"
        grid = L.grid_market_index()
        mkt = L.GridLookup(grid)
        it = C.iter_archive_batches()
        syms = set()
        for fn, store in it:
            for s, d in store.items():
                syms.add(s)
                f = C.features(d)
                m30, m60 = mkt.at(d["ts"])
                f["mkt_med30"] = m30; f["mkt_med60"] = m60
                f["rel30"] = f["ret_30"] - m30
                dr = day_reference(d, mm)
                symbol_pass(mm, s, d, f, mkt, {}, C.MARKETS[mm], dr, 10 ** 18, ev_rows, ct_rows, cov, pop_rows)
                if len(ev_rows) >= FLUSH:
                    ek = _flush(ev_rows, "events_UP90", ek); ev_rows = []
                if len(ct_rows) >= FLUSH:
                    ck = _flush(ct_rows, "control_UP90", ck); ct_rows = []
                if len(pop_rows) >= FLUSH:
                    pk = _flush(pop_rows, "pop_UP90", pk); pop_rows = []
            gc.collect()
            print(f"  {fn} events={cov['events']} pop={cov['pop_sample']} {time.time()-t0:.0f}s", flush=True)
        cov["symbols"] = len(syms)
        days = sorted({r["day"] for r in []})
        cov["symbols_index"] = grid["symbols"]
    else:
        store = C.load_store(market, mode, cutoff=C.CUTOFF_TS)
        mx = int(os.environ.get("D_MAX_SYMBOLS", "0"))
        if mx:
            store = {k: store[k] for k in sorted(store)[:mx]}
        print(f"[{market}] loaded {len(store)} symbols {time.time()-t0:.0f}s", flush=True)
        idx = C.market_index(store, leaky=False)
        mkt = C.MktLookup(idx)
        sends = C.session_ends(store, market, mode)
        dayids = sorted({int(x) for vv in store.values() for x in np.unique(vv["days"]).tolist()})
        split_day = dayids[int(len(dayids) * 0.7)] if len(dayids) > 1 else dayids[0]
        split_ts = split_day * 86400 - cfg["offset"]
        cov.update(first_day=C.day_str(dayids[0], market), last_day=C.day_str(dayids[-1], market),
                   ndays=len(dayids), split_date=C.day_str(split_day, market), symbols=len(store))
        for n, (s, d) in enumerate(store.items()):
            f = C.features(d)
            m30, m60 = mkt.at(d["ts"])
            f["mkt_med30"] = m30; f["mkt_med60"] = m60
            f["rel30"] = f["ret_30"] - m30
            dr = day_reference(d, market)
            symbol_pass(market, s, d, f, mkt, sends, cfg, dr, split_ts, ev_rows, ct_rows, cov, pop_rows)
            if len(ev_rows) >= FLUSH:
                ek = _flush(ev_rows, f"events_{market}", ek); ev_rows = []
            if len(ct_rows) >= FLUSH:
                ck = _flush(ct_rows, f"control_{market}", ck); ct_rows = []
            if len(pop_rows) >= FLUSH:
                pk = _flush(pop_rows, f"pop_{market}", pk); pop_rows = []
            if (n + 1) % 500 == 0:
                print(f"  {market} {n+1}/{len(store)} events={cov['events']} {time.time()-t0:.0f}s", flush=True)
        del store; gc.collect()
    ek = _flush(ev_rows, f"events_{market if market!='UP90' else 'UP90'}", ek)
    ck = _flush(ct_rows, f"control_{market if market!='UP90' else 'UP90'}", ck)
    pk = _flush(pop_rows, f"pop_{market if market!='UP90' else 'UP90'}", pk)
    cov["event_parts"] = ek; cov["ctrl_parts"] = ck; cov["pop_parts"] = pk
    cov["elapsed_s"] = round(time.time() - t0, 1)
    json.dump(cov, open(f"{OUT}/sweep_{market}.json", "w"), ensure_ascii=False, indent=1)
    print(f"[{market}] DONE {cov['events']} events, ctrl={cov['ctrl_sample']}, {time.time()-t0:.0f}s", flush=True)


if __name__ == "__main__":
    run(sys.argv[1])
