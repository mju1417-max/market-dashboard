#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P81 트랙C 1단계 — 후보 스캔(가설1 내부관찰·눌림회복 / 청산변형 / 급등사건).

사용: python3 p81c_scan.py UP|KR|US [--shard k --nshards n] [--limit N]
산출: out/cand_<MK>_s<k>_<nn>.parquet, out/events_<MK>_s<k>.parquet, out/scope_<MK>_s<k>.json
"""
from __future__ import annotations

import argparse
import glob
import json
import os
import sys
import time
from datetime import datetime, timezone

import numpy as np
import polars as pl

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p81c_common as M  # noqa: E402
import p81c_core as K  # noqa: E402
import p78_common as C  # noqa: E402

COOLDOWN = 1800
EXIST_FAMS = ["P1_QUIET_BOTTOM", "P2_PULLBACK", "P3_REL_STRENGTH", "P4_SQUEEZE_BREAKOUT",
              "P5_QB_REL", "B_GEN3"]
STR_FIELDS = {"symbol", "market", "family"}


def _is_str(k):
    return k in STR_FIELDS or ("reason" in k) or ("status" in k) or k.endswith("race") or k == "xc_kind"
BASE_KEYS = ("filled", "fill_reason", "entry_ts", "entry_px", "wait_sec", "gross", "exit_ts",
             "hold", "exit_reason", "exit_idx", "h120_ok", "h120_status", "h120_fmax",
             "h120_fmin", "h120_fret", "ret5", "t_up2", "t_dn1_5", "race", "k5_ok")


def _rollmax_shift(a, k):
    """[i-k, i-1] 구간 최대(미래정보 없음)."""
    out = np.full(a.size, -np.inf)
    if a.size > 1:
        w = np.lib.stride_tricks.sliding_window_view(np.nan_to_num(a, nan=-np.inf), k)
        out[k:] = w.max(axis=1)[:a.size - k]
    return out


def scan(market, shard=None, limit=None, chunk=4000, sid=0):
    mi = M.load_index(market)
    t0, med, sess_map = mi["t0"], mi["med"], mi["sess"]
    floor, pfloor = M.FLOOR[market], M.PRICE_FLOOR[market]
    rows, events, sc = [], [], dict(n_symbols=0, n_bars=0, n_eligible=0, n_days=0,
                                    expected=0, partial_days=0, day_hist={})
    sess_len = M.SESSIONS[market][1] - M.SESSIONS[market][0]
    parts = 0

    for sym, d in M.iter_bars(market, shard=shard, limit=limit):
        if d is None:
            continue
        ts, o, h, l, c, v = d["ts"], d["o"], d["h"], d["l"], d["c"], d["v"]
        m = ts.size
        f = C.features(d)
        gi = np.clip((ts - t0) // 60, 0, med.size - 1)
        m30 = med[gi].astype(np.float32)
        f["mkt_med30"] = m30
        f["rel30"] = f["ret_30"] - m30
        tv = c * v
        ar = np.arange(m)
        recency = np.zeros(m, bool); recency[1:] = (np.diff(ts) <= 300)
        span_ok = np.ones(m, bool)
        ii = ar[M.MIN_HIST:]
        span_ok[ii] = (ts[ii] - ts[ii - M.MIN_HIST]) <= 3 * 86400
        elig = ((ar >= M.MIN_HIST) & recency & span_ok & np.isfinite(f["turnover_60"])
                & (f["turnover_60"] >= floor) & (c >= pfloor) & (ar + 1 < m))
        # 범위·결측 계측
        nd = np.unique(d["days"]).size
        sc["n_symbols"] += 1
        sc["n_bars"] += int(m)
        sc["n_eligible"] += int(elig.sum())
        sc["n_days"] += int(nd)
        sc["expected"] += int(nd * sess_len)
        for dy, cntd in zip(*np.unique(d["days"], return_counts=True)):
            sc["day_hist"][str(int(dy))] = sc["day_hist"].get(str(int(dy)), 0) + int(cntd)
            if cntd < 0.9 * sess_len:
                sc["partial_days"] += 1
        if not elig.any():
            continue
        data_end = int(ts[-1] + 60)
        masks = C.pattern_masks(f, c, floor, None)
        masks["B_GEN3"] = (np.isfinite(f["ipos"]) & (f["ipos"] <= 0.15) & (f["ret_60"] <= -1.5)
                           & (f["turnover_60"] >= 1e7) & (c >= pfloor))
        masks["N1_LOWVOL_INFLOW"] = (
            np.isfinite(f["rng_60"]) & (f["rng_60"] <= 1.20) & (f["tv_z2"] >= 3.0)
            & (f["ret_5"] >= 0.3) & (f["ma20_gap"] >= 0.0) & (f["ret_60"] <= 3.0)
            & (f["close_pos_5"] >= 0.6))
        rel30 = f["rel30"]
        rng15 = f["rng_15"]
        ok_liq = np.isfinite(f["turnover_60"]) & (f["turnover_60"] >= floor)
        masks["REL30"] = ok_liq & np.isfinite(rel30) & (rel30 >= 0.5) & (rng15 >= 0.8)
        prior = _rollmax_shift(rel30, 10)
        masks["H1WATCH"] = masks["REL30"] & np.isfinite(prior) & (prior < 0.5)
        n1 = masks["N1_LOWVOL_INFLOW"] & ok_liq
        # 급등 사건
        for ev in K.surge_events(ts, o, h, c, d["days"], f, market, pfloor, floor):
            ev["symbol"] = sym
            events.append(ev)

        for fam, mask in masks.items():
            if fam in ("N1_LOWVOL_INFLOW",):
                continue
            idxs = np.flatnonzero(mask & elig)
            if idxs.size == 0:
                continue
            lastp = -10 ** 18
            for i in idxs:
                t = int(ts[i])
                if t - lastp < COOLDOWN:
                    continue
                lastp = t
                dy = int(d["days"][i])
                sess_end = sess_map.get(dy) if sess_map else None
                row = dict(symbol=sym, market=market, ts=t, day=dy, family=fam,
                           sig_close=float(c[i]),
                           rel30=float(rel30[i]) if np.isfinite(rel30[i]) else np.nan,
                           ret_30=float(f["ret_30"][i]), rng_15=float(rng15[i]),
                           score=float(rel30[i]) if np.isfinite(rel30[i]) else np.nan)
                for k in M.FEATS:
                    row[k] = float(f[k][i]) if np.isfinite(f[k][i]) else np.nan
                b = K.sim_from_bar(ts, o, h, l, c, i, sess_end, data_end)
                for k in BASE_KEYS:
                    row["b_" + k] = b[k] if k != "fill_reason" else b[k]
                row["b_h120_status"] = b["h120_status"]
                row["b_exit_status"] = b["exit_status"]
                ch = K.sim_from_bar(ts, o, h, l, c, i, sess_end, data_end, cap_pct=None)
                row.update(c_filled=ch["filled"], c_reason=ch["fill_reason"],
                           c_entry_px=ch["entry_px"], c_gross=ch["gross"],
                           c_exit_ts=ch["exit_ts"])
                d2 = K.sim_from_bar(ts, o, h, l, c, i, sess_end, data_end, delay_bar=2)
                row.update(d_filled=d2["filled"], d_reason=d2["fill_reason"],
                           d_entry_px=d2["entry_px"], d_gross=d2["gross"],
                           d_exit_ts=d2["exit_ts"])
                row.update(K.exit_variants(ts, o, h, l, c, b, n1, sess_end, data_end))
                if fam in ("REL30", "H1WATCH"):
                    h1 = K.h1_search(ts, o, h, l, c, i, sess_end, data_end)
                    for k, vv in h1.items():
                        row[k] = vv
                rows.append(row)
        if len(rows) >= chunk:
            _flush(market, sid, rows, parts)
            rows = []
            parts += 1
    if rows:
        _flush(market, sid, rows, parts)
        parts += 1
    tag = f"{market}_s{sid}"
    if events:
        pl.DataFrame(events, infer_schema_length=500).write_parquet(f"{M.OUT}/events_{tag}.parquet")
    else:
        pl.DataFrame({"market": [], "symbol": []}).write_parquet(f"{M.OUT}/events_{tag}.parquet")
    json.dump(sc, open(f"{M.OUT}/scope_{tag}.json", "w"), ensure_ascii=False, indent=1)
    return parts


H1_FIELDS = ["h1_watch_ts", "h1_alert_ts", "h1_wait_min", "h1_pull", "h1_confirmed",
             "h1_alert_idx", "h1_late_ret"] + ["h1_" + k for k in BASE_KEYS] + \
            ["h1_gross_nocap", "h1_filled_nocap", "h1_exit_ts_nocap",
             "h1_d2_filled", "h1_d2_gross", "h1_d2_exit_ts"]
RFIELDS = set(["symbol", "market", "ts", "day", "family", "sig_close", "rel30",
               "ret_30", "rng_15", "score"] + ["b_" + k for k in BASE_KEYS] +
              ["b_h120_status", "b_exit_status", "c_filled", "c_reason", "c_entry_px",
               "c_gross", "c_exit_ts", "d_filled", "d_reason", "d_entry_px", "d_gross",
               "d_exit_ts", "x5_gross", "x5_exit_ts", "x5_fg", "xn_gross", "xn_exit_ts",
               "xn_fg", "xn_n50", "xc_gross", "xc_exit_ts", "xc_fg", "xc_kind"] +
              list(M.FEATS) + H1_FIELDS)


def _norm_row(r):
    """모든 행의 열 집합 통일."""
    for k in RFIELDS:
        if k in r:
            continue
        r[k] = "" if _is_str(k) else float("nan")
    for k, vv in list(r.items()):
        if _is_str(k):
            r[k] = "" if vv is None else str(vv)
        else:
            try:
                r[k] = float(vv) if vv is not None else float("nan")
            except (TypeError, ValueError):
                r[k] = float("nan")
    return r


def _flush(market, shard, rows, part):
    for r in rows:
        _norm_row(r)
    cols = sorted(RFIELDS)
    schema = {c: (pl.Utf8 if _is_str(c) else pl.Float64) for c in cols}
    df = pl.DataFrame([{c: r.get(c, "" if _is_str(c) else float("nan")) for c in cols}
                       for r in rows], schema=schema)
    df.write_parquet(f"{M.OUT}/cand_{market}_s{shard}_{part:02d}.parquet")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("market")
    ap.add_argument("--shard", type=int, default=0)
    ap.add_argument("--nshards", type=int, default=1)
    ap.add_argument("--limit", type=int, default=0)
    a = ap.parse_args()
    market = a.market
    os.makedirs(M.OUT, exist_ok=True)
    if not os.path.exists(f"{M.OUT}/mktidx_{market}.npz"):
        print(f"[{market}] building market index...", flush=True)
        M.save_index(market, M.market_index(market))
    for f in glob.glob(f"{M.OUT}/cand_{market}_s{a.shard}_*.parquet"):
        os.remove(f)
    shard = (a.shard, a.nshards) if a.nshards > 1 else None
    t = time.time()
    parts = scan(market, shard=shard, limit=(a.limit or None), sid=a.shard)
    meta = dict(market=market, shard=a.shard, nshards=a.nshards, parts=parts,
                elapsed_sec=round(time.time() - t, 1), cutoff=M.CUTOFF,
                created_utc=datetime.now(timezone.utc).isoformat(timespec="seconds"))
    json.dump(meta, open(f"{M.OUT}/scan_{market}_s{a.shard}.meta.json", "w"),
              ensure_ascii=False, indent=1)
    print(json.dumps(meta, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
