#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P78 1단계 — 인과수정 스캔(P0-A/B/C). 시장·세션별 신호 + 정확시간 라벨 + 커버리지.

사용:
  python3 p78_scan.py UP full [--mkt-mode asof|leaky] [--with-new] [--tag s]
                              [--source db|archive] [--max-symbols N]
산출(out/):
  signals_<tag>.parquet / baseline_<tag>.json / sample_<tag>.npz / surges_<tag>.parquet
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time

import numpy as np
import polars as pl

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p78_common as C

BASE = "<WORKSPACE>/research/.p78_work"
OUT = f"{BASE}/out"
os.makedirs(OUT, exist_ok=True)
os.makedirs(f"{OUT}/logs", exist_ok=True)

COOLDOWN = 1800
SAMPLE_EVERY = 20
MAX_SAMPLE = 120000
HMAX = 120
HROWS = HMAX + 12      # 1분 미만 간격 봉(수집 중복)이 섞여도 창 개수가 H를 약간 넘을 수 있음


class FwdRange:
    """(진입시각, 진입시각+H분] 안 완결봉의 고가최대/저가최소 — 시간 정확, 결측에 강함."""

    def __init__(self, ts, h, l):
        self.ts, self.m = ts, int(ts.size)
        m = self.m
        self.entry = np.r_[ts[1:], ts[-1]]
        self.A = np.full((HROWS, m), -np.inf)
        self.B = np.full((HROWS, m), np.inf)
        for d in range(1, min(HROWS, m - 1) + 1):
            self.A[d - 1, :m - d] = h[d:]
            self.B[d - 1, :m - d] = l[d:]
        self.M = np.maximum.accumulate(self.A, axis=0)
        self.N = np.minimum.accumulate(self.B, axis=0)
        self._D = {}

    def D(self, H):
        if H not in self._D:
            k = np.searchsorted(self.ts, self.entry + H * 60 - 60, side="right") - 1
            self._D[H] = (k - np.arange(self.m)).astype(int)
        return self._D[H]

    def hi(self, H):
        D = self.D(H)
        ok = D > 0
        out = np.full(self.m, np.nan)
        idx = np.flatnonzero(ok)
        out[idx] = self.M[np.clip(D[idx] - 1, 0, HROWS - 1), idx]
        return out, ok

    def lo(self, H):
        D = self.D(H)
        ok = D > 0
        out = np.full(self.m, np.nan)
        idx = np.flatnonzero(ok)
        out[idx] = self.N[np.clip(D[idx] - 1, 0, HROWS - 1), idx]
        return out, ok


def sample_labels(ts, o, h, l, c, i, ses, data_end, fr):
    if i + 1 >= len(ts):
        return (np.nan,) * 5
    entry_ts = int(ts[i + 1]); px = float(o[i + 1])
    if not (np.isfinite(px) and px > 0):
        return (np.nan,) * 5
    out = [np.nan, np.nan, np.nan, np.nan, np.nan]
    for w, H in enumerate((30, 60, 120)):
        k, _, _, st = C._win_bounds(ts, entry_ts, H, ses, data_end)
        if k > i and st == "OK":
            out[w] = (h[i + 1:k + 1].max() / px - 1.0) * 100.0
    k, _, _, st = C._win_bounds(ts, entry_ts, 120, ses, data_end)
    if k > i and st == "OK":
        hit = np.flatnonzero(h[i + 1:k + 1] >= px * 1.02)
        out[4] = float(ts[i + 1 + hit[0]] + 60 - entry_ts) / 60.0 if hit.size else np.nan
    return tuple(out)


SCHEMA = {}


def _frame(rows):
    """조각별 Null/float 혼재로 스키마가 갈리지 않도록 첫 조각 스키마로 캐스팅."""
    f = pl.DataFrame(rows, infer_schema_length=None)
    if not SCHEMA:
        SCHEMA.update(dict(f.schema))
        return f
    exprs = []
    for c in f.columns:
        t = SCHEMA.get(c)
        exprs.append(pl.col(c).cast(t, strict=False) if t is not None else pl.col(c))
    return f.select(exprs)


def add_hour(cov, key, keys_, market):
    if len(keys_) == 0:
        return
    u, c = np.unique(keys_, return_counts=True)
    for k, n in zip(u, c):
        kk = str(int(k))
        cov[key][kk] = cov[key].get(kk, 0) + int(n)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("market"); ap.add_argument("mode")
    ap.add_argument("--mkt-mode", default="asof", choices=["asof", "leaky"])
    ap.add_argument("--with-new", action="store_true")
    ap.add_argument("--tag", default=None)
    ap.add_argument("--source", default="db", choices=["db", "archive"])
    ap.add_argument("--max-symbols", type=int, default=0)
    ap.add_argument("--cutoff", type=int, default=C.CUTOFF_TS)
    args = ap.parse_args()
    market, mode = args.market, args.mode
    tag = args.tag or (f"{market}_{mode}" if args.mkt_mode == "asof" else f"{market}_{mode}_{args.mkt_mode}")
    t0 = time.time()
    cfg = C.MARKETS[market]

    store = C.load_store(market, mode, cutoff=args.cutoff, source=args.source)
    if args.max_symbols:
        store = {k: store[k] for k in sorted(store)[:args.max_symbols]}
    print(f"[{tag}] loaded {len(store)} symbols {time.time()-t0:.0f}s", flush=True)

    idx = C.market_index(store, leaky=(args.mkt_mode == "leaky"))
    mkt = C.MktLookup(idx)
    mi = {}
    if idx["mode"] == "asof":
        mi = dict(contrib_min=int(idx["cnt30"].min()) if idx["cnt30"].size else 0,
                  contrib_median=float(np.median(idx["cnt30"])) if idx["cnt30"].size else 0,
                  contrib_max=int(idx["cnt30"].max()) if idx["cnt30"].size else 0,
                  min_sym=idx["min_sym"], n_ts=int(idx["ts30"].size))
    else:
        mi = dict(n_buckets=idx["n_buckets"], median_count=idx["median_count"])
    print(f"[{tag}] market index {args.mkt_mode} {time.time()-t0:.0f}s", flush=True)

    sends = C.session_ends(store, market, mode)
    floor_to, price_floor, cost = cfg["turnover_floor"], cfg["price_floor"], cfg["cost"]

    dayids = sorted({int(x) for vv in store.values() for x in np.unique(vv["days"]).tolist()})
    first_day = C.day_str(dayids[0], market); last_day = C.day_str(dayids[-1], market)
    if len(dayids) > 1:
        split_day = dayids[min(int(len(dayids) * 0.7), len(dayids) - 1)]
        split_ts = split_day * 86400 - cfg["offset"]; split_label = C.day_str(split_day, market)
    else:
        split_ts, split_label = 10 ** 18, None

    base = {(H, th): dict(n=0, hit=0, n_tr=0, hit_tr=0, n_os=0, hit_os=0) for H in C.HORIZONS for th in C.TARGETS}
    g60_sum = [0.0, 0]
    cnt = dict(eligible=0, eligible_p77_style=0, signals={p: 0 for p in C.PATTERNS},
               extras={p: 0 for p in C.NEW_FORMULAS}, baseline_signals={b: 0 for b in C.BASELINES},
               surges=0, surges_eligible=0, symbols=len(store), bars=0)
    cov = dict(eligible_by_hour={}, p77_by_hour={}, signals_by_hour={}, surges_by_hour={},
               eligible_by_day={}, signals_by_day={})
    sig_rows, surge_rows = [], []
    parts = []
    CHUNK = 25000
    samp = {k: [] for k in C.FEATURE_COLS}
    samp_meta = []
    entry_delays = []
    st_counts = {}

    for n, (s, d) in enumerate(store.items()):
        ts, o, h, l, c, v = d["ts"], d["o"], d["h"], d["l"], d["c"], d["v"]
        m = c.size
        days = d["days"]
        data_end = int(ts[-1] + 60)
        f = C.features(d)
        m30, m60 = mkt.at(ts)
        f["mkt_med30"] = m30; f["mkt_med60"] = m60
        f["rel30"] = f["ret_30"] - m30
        fr = FwdRange(ts, h, l)

        p77_ok = np.zeros(m, bool)
        start = 0
        for i in range(1, m + 1):
            if i == m or days[i] != days[start]:
                if i - start >= C.MIN_HIST + 61:
                    p77_ok[start + C.MIN_HIST:i - 60] = True
                start = i

        recency = np.zeros(m, bool)
        recency[1:] = (np.diff(ts) <= 300)
        ar = np.arange(m)
        span_ok = np.ones(m, bool)
        ii = ar[C.MIN_HIST:]
        span_ok[ii] = (ts[ii] - ts[ii - C.MIN_HIST]) <= 3 * 86400
        elig = ((ar >= C.MIN_HIST) & recency & span_ok & np.isfinite(f["turnover_60"])
                & (f["turnover_60"] >= floor_to) & (c >= price_floor) & (ar + 1 < m))
        cnt["bars"] += int(m)
        cnt["eligible"] += int(elig.sum())
        cnt["eligible_p77_style"] += int((elig & p77_ok).sum())
        eidx = np.flatnonzero(elig)
        if eidx.size:
            add_hour(cov, "eligible_by_hour", d["mins"][elig] // 60, market)
            add_hour(cov, "p77_by_hour", d["mins"][elig & p77_ok] // 60, market)
            u, cc = np.unique(days[elig], return_counts=True)
            for kk, nn2 in zip(u, cc):
                dk = C.day_str(int(kk), market)
                cov["eligible_by_day"][dk] = cov["eligible_by_day"].get(dk, 0) + int(nn2)
            ent = o[np.minimum(eidx + 1, m - 1)]
            trm = ts[eidx] < split_ts
            for H in C.HORIZONS:
                hi, okh = fr.hi(H)
                g = (hi[eidx] / ent - 1.0) * 100.0
                fin = np.isfinite(g)
                for th in C.TARGETS:
                    hv = g >= th
                    rec = base[(H, th)]
                    rec["n"] += int(fin.sum()); rec["hit"] += int((hv & fin).sum())
                    rec["n_tr"] += int((fin & trm).sum()); rec["hit_tr"] += int((hv & fin & trm).sum())
                    rec["n_os"] += int((fin & ~trm).sum()); rec["hit_os"] += int((hv & fin & ~trm).sum())
                if H == 60:
                    g60_sum[0] += float(np.nansum(g)); g60_sum[1] += int(fin.sum())
            if len(samp_meta) < MAX_SAMPLE:
                sel = eidx[::SAMPLE_EVERY][:MAX_SAMPLE - len(samp_meta)]
                ses_all = None
                for i in sel:
                    for k in C.FEATURE_COLS:
                        val = f[k][i]
                        samp[k].append(float(val) if np.isfinite(val) else np.nan)
                    ses = sends.get(int(days[i]))
                    a = sample_labels(ts, o, h, l, c, i, ses, data_end, fr)
                    samp_meta.append((int(ts[i]), a[0], a[1], a[2], float(ts[i] < split_ts), a[4]))

        # 급등 사건(정확 30분 창 +5%, 종목 60분 쿨다운)
        hi30, _ = fr.hi(30)
        nxt = np.r_[o[1:], np.nan]
        g30 = (hi30 / nxt - 1.0) * 100.0
        sidx = np.flatnonzero(np.isfinite(g30) & (g30 >= 5.0))
        lastt = -10 ** 18
        for i in sidx:
            t = int(ts[i])
            if t - lastt < 3600:
                continue
            lastt = t
            cnt["surges"] += 1
            if elig[i]:
                cnt["surges_eligible"] += 1
            hb = str(int(d["mins"][i] // 60))
            cov["surges_by_hour"][hb] = cov["surges_by_hour"].get(hb, 0) + 1
            surge_rows.append(dict(symbol=s, ts=t, day=C.day_str(int(days[i]), market), hour=hb,
                                   eligible=int(elig[i]), market=market))

        masks = C.pattern_masks(f, c, floor_to, None, with_new=args.with_new)
        masks["B_GEN3"] = (np.isfinite(f["ipos"]) & (f["ipos"] <= 0.15) & (f["ret_60"] <= -1.5)
                           & (f["turnover_60"] >= 1e7) & (c >= price_floor))
        masks["B_ZVOL"] = (np.isfinite(f["tv_z2"]) & (f["tv_z2"] >= 2.5) & (f["ret_5"] >= 1.0)
                           & (f["turnover_60"] >= 1e9) & (c >= 10.0))
        prev_to = np.full(m, np.nan); prev_to[60:] = f["turnover_60"][:-60]
        masks["B_GEN16"] = (np.isfinite(f["atr_pct_60"]) & (f["atr_pct_60"] >= 0.60)
                            & np.isfinite(prev_to) & (f["turnover_60"] >= prev_to)
                            & (f["turnover_60"] >= 1e6) & (c >= 1.0)
                            & np.isfinite(f["mkt_med60"]) & (f["mkt_med60"] <= -0.38))
        hi10 = C._rmax(h, 10)
        r2 = np.full(m, np.nan); r2[2:] = (c[2:] / c[:-2] - 1.0) * 100.0
        masks["B_S3"] = ((f["ret_60"] >= 3.0) & np.isfinite(hi10) & ((c / hi10 - 1.0) <= -0.5)
                         & (r2 >= 0.6) & np.isfinite(f["vm60"]) & (f["vm2"] >= 2.5 * f["vm60"])
                         & (c >= price_floor))

        for pname, mask in masks.items():
            idxs = np.flatnonzero(mask & elig)
            if idxs.size == 0:
                continue
            lastp = -10 ** 18
            for i in idxs:
                t = int(ts[i])
                if t - lastp < COOLDOWN:
                    continue
                lastp = t
                if pname in C.PATTERNS:
                    cnt["signals"][pname] += 1
                    hb = str(int(d["mins"][i] // 60))
                    cov["signals_by_hour"][hb] = cov["signals_by_hour"].get(hb, 0) + 1
                    dk = C.day_str(int(days[i]), market)
                    cov["signals_by_day"][dk] = cov["signals_by_day"].get(dk, 0) + 1
                elif pname in C.NEW_FORMULAS:
                    cnt["extras"][pname] += 1
                else:
                    cnt["baseline_signals"][pname] += 1
                entry_ts = int(ts[i + 1]); entry_px = float(o[i + 1])
                if not (np.isfinite(entry_px) and entry_px > 0):
                    continue
                ses = sends.get(int(days[i]))
                lab = C.labels(ts, h, l, c, i, entry_ts, entry_px, ses, data_end)
                ex = C.exits(ts, h, l, c, i, entry_ts, entry_px, ses, data_end, float(f["atr_pct_60"][i]))
                row = dict(symbol=s, ts=t, avail_ts=t + 60, day=C.day_str(int(days[i]), market),
                           hour=str(int(d["mins"][i] // 60)), pattern=pname,
                           family=("pattern" if pname in C.PATTERNS else
                                   ("new" if pname in C.NEW_FORMULAS else "baseline")),
                           close=float(c[i]), entry=entry_px, entry_ts=entry_ts,
                           entry_delay_sec=int(entry_ts - (t + 60)),
                           overnight=int(i > 0 and int(days[i]) != int(days[i - 1])),
                           is_train=int(t < split_ts), cost_pct=cost * 100.0)
                for k in C.FEATURE_COLS:
                    val = f[k][i]
                    row[k] = float(val) if np.isfinite(val) else None
                for H in C.HORIZONS:
                    rec = lab[H]
                    row[f"h{H}_status"] = rec["status"]
                    row[f"h{H}_obs_bars"] = int(rec.get("obs_bars", 0))
                    row[f"h{H}_fmax"] = float(rec["fmax"]) if np.isfinite(rec["fmax"]) else None
                    row[f"h{H}_fmin"] = float(rec["fmin"]) if np.isfinite(rec["fmin"]) else None
                    row[f"h{H}_fret"] = float(rec["fret"]) if np.isfinite(rec["fret"]) else None
                    st_counts[f"h{H}_{rec['status']}"] = st_counts.get(f"h{H}_{rec['status']}", 0) + 1
                ft = lab["first_touch"]
                row["race"] = ft["race"]
                for kk in ("t1", "t2", "t3", "t5", "t_adv"):
                    vv = ft.get(kk, np.nan)
                    row[kk] = float(vv) if vv is not None and np.isfinite(vv) else None
                for rule in C.RULE_NAMES:
                    r = ex[rule]
                    row[f"{rule}_net"] = float(r["net"]) if np.isfinite(r["net"]) else None
                    row[f"{rule}_hold"] = float(r["hold_min"]) if np.isfinite(r["hold_min"]) else None
                    row[f"{rule}_exit_ts"] = int(r["exit_ts"]) if np.isfinite(r["exit_ts"]) else None
                    row[f"{rule}_reason"] = r["reason"]
                    alt = r.get("net_alt", np.nan)
                    row[f"{rule}_net_alt"] = float(alt) if alt is not None and np.isfinite(alt) else None
                    row[f"{rule}_ambig"] = int(bool(r.get("ambiguous", False)))
                # 체결 지연 스트레스: 신호봉 다음봉이 아니라 **그 다음봉** 시가 진입(1봉 지연)
                if i + 2 < m and np.isfinite(o[i + 2]) and o[i + 2] > 0:
                    ex1 = C.exits(ts, h, l, c, i, int(ts[i + 2]), float(o[i + 2]), ses, data_end,
                                  float(f["atr_pct_60"][i]))
                    r1 = ex1[C.PRIMARY_RULE]
                    row["primary_net_d1"] = float(r1["net"]) if np.isfinite(r1["net"]) else None
                    row["primary_exit_ts_d1"] = int(r1["exit_ts"]) if np.isfinite(r1["exit_ts"]) else None
                    row["primary_hold_d1"] = float(r1["hold_min"]) if np.isfinite(r1["hold_min"]) else None
                    row["entry_delay1_sec"] = int(ts[i + 2] - (t + 60))
                else:
                    row["primary_net_d1"] = None
                    row["primary_exit_ts_d1"] = None
                    row["primary_hold_d1"] = None
                    row["entry_delay1_sec"] = None
                sig_rows.append(row)
                entry_delays.append(row["entry_delay_sec"])
            if len(sig_rows) >= CHUNK:
                parts.append(_frame(sig_rows))
                sig_rows = []
        if (n + 1) % 500 == 0:
            print(f"  scan {n+1}/{len(store)} rows={len(sig_rows)} {time.time()-t0:.0f}s", flush=True)

    if sig_rows:
        parts.append(_frame(sig_rows))
        sig_rows = []
    nrows = 0
    import gc
    for i, p_ in enumerate(parts):
        p_.write_parquet(f"{OUT}/signals_{tag}_part{i:02d}.parquet")
        nrows += p_.height
    parts = []
    n_sym = len(store)
    del store
    gc.collect()
    if surge_rows:
        pl.DataFrame(surge_rows).write_parquet(f"{OUT}/surges_{tag}.parquet")

    tables = []
    for H in C.HORIZONS:
        for th in C.TARGETS:
            t = base[(H, th)]
            nn = max(t["n"], 1)
            tables.append(dict(horizon=H, target=th, n=t["n"], hit=t["hit"],
                               p_all=round(t["hit"] / nn, 6),
                               n_tr=t["n_tr"], p_tr=round(t["hit_tr"] / max(t["n_tr"], 1), 6),
                               n_os=t["n_os"], p_os=round(t["hit_os"] / max(t["n_os"], 1), 6),
                               mean_g60=round(g60_sum[0] / max(g60_sum[1], 1), 4) if H == 60 else None))
    base_out = dict(market=market, mode=mode, label_mode="time", mkt_mode=args.mkt_mode,
                    cutoff=args.cutoff,
                    cutoff_kst=C.datetime.fromtimestamp(args.cutoff, C.KST).strftime("%Y-%m-%d %H:%M"),
                    cost_pct=cost * 100.0, cost_note=cfg["cost_note"],
                    turnover_floor=floor_to, price_floor=price_floor,
                    first_day=first_day, last_day=last_day, ndays=len(dayids),
                    split_date=split_label, split_ts=split_ts,
                    symbols=n_sym, eligible_bars=cnt["eligible"],
                    eligible_bars_p77_style=cnt["eligible_p77_style"], bars=cnt["bars"],
                    surges=cnt["surges"], surges_eligible=cnt["surges_eligible"],
                    pattern_signal_counts=cnt["signals"], baseline_signal_counts=cnt["baseline_signals"],
                    new_formula_signal_counts=cnt["extras"], status_counts=st_counts,
                    entry_delay_sec=dict(
                        median=float(np.median(entry_delays)) if entry_delays else None,
                        p95=float(np.percentile(entry_delays, 95)) if entry_delays else None,
                        max=int(np.max(entry_delays)) if entry_delays else None,
                        nonzero=int((np.array(entry_delays) > 0).sum()) if entry_delays else 0),
                    market_index=mi, coverage=cov, tables=tables)
    json.dump(base_out, open(f"{OUT}/baseline_{tag}.json", "w"), ensure_ascii=False, indent=1)

    arr = {k: np.array(samp[k], dtype=np.float32) for k in C.FEATURE_COLS}
    meta = np.array(samp_meta, dtype=np.float64) if samp_meta else np.zeros((0, 6))
    np.savez_compressed(f"{OUT}/sample_{tag}.npz", **arr, meta=meta, cols=np.array(C.FEATURE_COLS))
    print(f"[{tag}] DONE eligible={cnt['eligible']} (p77style={cnt['eligible_p77_style']}) "
          f"surges={cnt['surges']} rows={nrows} {time.time()-t0:.0f}s", flush=True)


if __name__ == "__main__":
    main()
