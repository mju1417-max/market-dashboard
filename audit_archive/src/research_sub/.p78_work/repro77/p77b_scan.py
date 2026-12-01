#!/usr/bin/env python3
"""P77 트랙B 1단계 — 3시장 전수 스캔(읽기 전용).

산출물(연구/.p77_track_b/out/):
  signals_<M>_<mode>.parquet : 패턴·기준선 신호 + 시점고정 특징 + 사후 라벨/청산규칙 결과
  baseline_<M>_<mode>.json   : 기저 상승확률(전체 eligible 봉), train/OOS 분할
  binlift_<M>_<mode>.json    : 특징 구간별 상승확률 리프트(표본 기반 발굴 스캔)
  sample_<M>_<mode>.npz      : 로지스틱 학습/평가용 표본
사용: python3 p77b_scan.py UP full | KR full | US regular | US extended
"""
import json
import os
import sys
import time
import numpy as np
import polars as pl

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from p77b_common import (MARKETS, MIN_HIST, TARGETS, HORIZONS, PATTERNS, BASELINES,
                         FEATURE_COLS, ro, load_symbol, session_mask, day_index, blocks_of,
                         block_features, forward_labels, exit_rules, pattern_masks,
                         fwd_max_shift, day_str, KST)

OUT = "<WORKSPACE>/research/.p78_work/repro77/out"
os.makedirs(OUT, exist_ok=True)
COOLDOWN = 1800
SAMPLE_EVERY = 25
MAX_SAMPLE = 200000


def build_market_index(store):
    buckets = {}
    for s, d in store.items():
        b = (d["ts"] // 1800).astype(np.int64)
        cb = {}
        for i in range(len(b)):
            cb[int(b[i])] = float(d["c"][i])
        buckets[s] = cb
    allb = sorted({b for m in buckets.values() for b in m})
    pos = {b: i for i, b in enumerate(allb)}
    mat = np.full((len(allb), len(buckets)), np.nan, dtype=np.float32)
    for j, s in enumerate(buckets):
        for b, px in buckets[s].items():
            mat[pos[b], j] = px
    med30 = np.full(len(allb), np.nan); med60 = np.full(len(allb), np.nan)
    for i in range(len(allb)):
        cur = mat[i]
        if i >= 1:
            prev = mat[i - 1]
            ok = np.isfinite(prev) & np.isfinite(cur) & (prev > 0)
            if ok.sum() >= 20:
                med30[i] = float(np.median(cur[ok] / prev[ok] - 1.0)) * 100.0
        if i >= 2:
            p2 = mat[i - 2]
            ok = np.isfinite(p2) & np.isfinite(cur) & (p2 > 0)
            if ok.sum() >= 20:
                med60[i] = float(np.median(cur[ok] / p2[ok] - 1.0)) * 100.0
    return allb, med30, med60


def timestamp_str(t, market):
    from datetime import datetime, timezone, timedelta
    off = MARKETS[market]["offset"]
    return datetime.fromtimestamp(int(t), timezone(timedelta(seconds=off))).strftime("%Y-%m-%d %H:%M")


def main(market, mode):
    t0 = time.time()
    cfg = MARKETS[market]
    conn = ro(cfg["db"])
    syms = [r[0] for r in conn.execute(f"SELECT DISTINCT {cfg['key']} FROM candles_1m ORDER BY {cfg['key']}")]
    store = {}
    skipped = 0
    for n, s in enumerate(syms):
        ld = load_symbol(conn, cfg["key"], s, cfg["ts"])
        if ld is None:
            skipped += 1; continue
        ts, o, h, l, c, v = ld
        m, mins = session_mask(ts, market, mode)
        if m.sum() < MIN_HIST + 61:
            skipped += 1; continue
        store[s] = dict(ts=ts[m], o=o[m], h=h[m], l=l[m], c=c[m], v=v[m], mins=mins[m],
                        days=day_index(ts[m], market))
        if (n + 1) % 1000 == 0:
            print(f"  load {n+1}/{len(syms)} {time.time()-t0:.0f}s", flush=True)
    conn.close()
    print(f"[{market}/{mode}] loaded {len(store)}/{len(syms)} skipped={skipped} {time.time()-t0:.0f}s", flush=True)

    allb, med30, med60 = build_market_index(store)
    bpos = {b: i for i, b in enumerate(allb)}
    print(f"  buckets={len(allb)} {time.time()-t0:.0f}s", flush=True)

    dayids = sorted({int(x) for vv in store.values() for x in np.unique(vv["days"]).tolist()})
    days = [day_str(d, market) for d in dayids]
    cut_i = int(len(dayids) * 0.7)
    split_day = dayids[min(cut_i, len(dayids) - 1)]
    print(f"  days={len(days)} split day={day_str(split_day, market)}", flush=True)

    base = {(H, th): dict(n=0, hit=0, n_tr=0, hit_tr=0, n_os=0, hit_os=0,
                          sum_fret=0.0, sum_fret_tr=0.0, sum_fret_os=0.0, std_fret=0.0, sq_fret=0.0)
            for H in HORIZONS for th in TARGETS}
    sig_rows, surge_rows = [], []
    samp_cols = {k: [] for k in FEATURE_COLS}
    samp_meta = []
    cnt = dict(eligible=0, signals={p: 0 for p in PATTERNS},
               baseline_signals={b: 0 for b in BASELINES}, surges=0, surges_eligible=0,
               blocks=0, bars=0,
               raw_occurrences={p: 0 for p in list(PATTERNS) + list(BASELINES)})
    floor_to = cfg["turnover_floor"]; price_floor = cfg["price_floor"]; cost = cfg["cost"]

    for n, (s, d) in enumerate(store.items()):
        ts, o, h, l, c, v = d["ts"], d["o"], d["h"], d["l"], d["c"], d["v"]
        daysarr = d["days"]
        ipos = np.full(len(c), np.nan)
        for day in np.unique(daysarr):
            idx = np.where(daysarr == day)[0]
            hh = np.maximum.accumulate(h[idx]); ll = np.minimum.accumulate(l[idx])
            with np.errstate(divide="ignore", invalid="ignore"):
                ipos[idx] = np.where((hh - ll) > 0, (c[idx] - ll) / (hh - ll), np.nan)

        for (a, e) in blocks_of(ts, daysarr):
            m = e - a + 1
            if m < MIN_HIST + 61:
                continue
            cnt["blocks"] += 1; cnt["bars"] += m
            bo, bh, bl, bc, bv = o[a:e + 1], h[a:e + 1], l[a:e + 1], c[a:e + 1], v[a:e + 1]
            bts, bip = ts[a:e + 1], ipos[a:e + 1]
            f = block_features(bo, bh, bl, bc, bv)
            bk = (bts // 1800)
            mm30 = np.array([med30[bpos[b]] if b in bpos else np.nan for b in bk])
            mm60 = np.array([med60[bpos[b]] if b in bpos else np.nan for b in bk])
            f["mkt_med30"] = mm30
            f["rel30"] = f["ret_30"] - mm30

            fmax = {H: fwd_max_shift(bh, H, m) for H in HORIZONS}
            fret60 = np.full(m, np.nan)
            if m > 60:
                fret60[:m - 60] = (bc[60:] / bc[:m - 60] - 1.0) * 100.0

            ar = np.arange(m)
            elig = (ar >= MIN_HIST) & np.isfinite(f["turnover_60"]) & (f["turnover_60"] >= floor_to) & (bc >= price_floor)
            elig &= (ar + 60 <= m - 1)
            if elig.sum() == 0:
                continue
            cnt["eligible"] += int(elig.sum())
            eidx = np.where(elig)[0]
            is_tr = bts[eidx] < (split_day * 86400 - cfg["offset"])
            for H in HORIZONS:
                g = np.where(np.isfinite(fmax[H]), (fmax[H] / bc - 1.0) * 100.0, np.nan)
                gv = g[eidx]
                fin = np.isfinite(gv)
                if fin.sum() == 0:
                    continue
                e2 = eidx[fin]; tr2 = is_tr[fin]
                for th in TARGETS:
                    hv = gv[fin] >= th
                    rec = base[(H, th)]
                    rec["n"] += len(e2); rec["hit"] += int(hv.sum())
                    rec["n_tr"] += int(tr2.sum()); rec["hit_tr"] += int((hv & tr2).sum())
                    rec["n_os"] += int((~tr2).sum()); rec["hit_os"] += int((hv & ~tr2).sum())
            fr = fret60[eidx]; okf = np.isfinite(fr)
            rec = base[(60, 1.0)]
            rec["sum_fret"] += float(np.nansum(fr))
            rec["sum_fret_tr"] += float(np.nansum(fr[okf & is_tr]))
            rec["sum_fret_os"] += float(np.nansum(fr[okf & ~is_tr]))
            rec["sq_fret"] += float(np.nansum(fr ** 2))

            # 표본
            sel = eidx[::SAMPLE_EVERY]
            if len(samp_meta) < MAX_SAMPLE:
                take = min(len(sel), MAX_SAMPLE - len(samp_meta))
                sel = sel[:take]
                g30 = np.where(np.isfinite(fmax[30]), (fmax[30] / bc - 1.0) * 100.0, np.nan)
                g60 = np.where(np.isfinite(fmax[60]), (fmax[60] / bc - 1.0) * 100.0, np.nan)
                g120 = np.where(np.isfinite(fmax[120]), (fmax[120] / bc - 1.0) * 100.0, np.nan)
                for i in sel:
                    for k in FEATURE_COLS:
                        val = f["mkt_med30"][i] if k == "mkt_med30" else f[k][i]
                        samp_cols[k].append(val if np.isfinite(val) else np.nan)
                    samp_meta.append((int(bts[i]), float(g30[i]), float(g60[i]), float(g120[i]),
                                      float(bts[i] < (split_day * 86400 - cfg["offset"]))))

            # 급등 사건(+5%, 30분)
            g30all = np.where(np.isfinite(fmax[30]), (fmax[30] / bc - 1.0) * 100.0, np.nan)
            sidx = np.where(np.isfinite(g30all) & (g30all >= 5.0))[0]
            last = -10 ** 18
            for i in sidx:
                t = int(bts[i])
                if t - last < 3600:
                    continue
                last = t
                cnt["surges"] += 1
                if elig[i] or elig[max(0, i - 1)]:
                    cnt["surges_eligible"] += 1
                surge_rows.append(dict(symbol=s, ts=t, kst=timestamp_str(t, market),
                                       is_train=int(t < (split_day * 86400 - cfg["offset"]))))

            # 패턴 + 기준선
            masks = pattern_masks(f, bc, floor_to)
            masks["B_GEN3"] = (np.isfinite(bip) & (bip <= 0.15) & (f["ret_60"] <= -1.5)
                               & (f["turnover_60"] >= 1e7) & (bc >= price_floor))
            tv5 = rsum_tv(bc, bv, m)
            z5 = np.full(m, np.nan)
            if m > 17:
                mu11 = rmean_f(tv5, 11, m); sd11 = rstd_f(tv5, 11, m)
                # t-2 시점의 직전 11개(tv5[t-12..t-2]) 평균/표준편차
                ref_mu = np.full(m, np.nan); ref_sd = np.full(m, np.nan)
                ref_mu[2:] = mu11[:-2]; ref_sd[2:] = sd11[:-2]
                with np.errstate(invalid="ignore", divide="ignore"):
                    z5 = np.where(ref_sd > 0, (tv5 - ref_mu) / ref_sd, np.nan)
            with np.errstate(invalid="ignore"):
                masks["B_ZVOL"] = (np.isfinite(z5) & (z5 >= 2.5) & (f["ret_5"] >= 1.0)
                                   & (f["turnover_60"] >= 1e9) & (bc >= 10.0))
                tv60 = f["turnover_60"]
                prev_to = np.full(m, np.nan); prev_to[60:] = tv60[:-60]
                masks["B_GEN16"] = (np.isfinite(f["atr_pct_60"]) & (f["atr_pct_60"] >= 0.60)
                                    & np.isfinite(prev_to) & (tv60 >= prev_to) & (tv60 >= 1e6)
                                    & (bc >= 1.0) & np.isfinite(mm60) & (mm60 <= -0.38))
                r2 = np.full(m, np.nan)
                if m > 2:
                    r2[2:] = (bc[2:] / bc[:-2] - 1.0) * 100.0
                hi10 = rmax10(bh, m)
                with np.errstate(divide="ignore", invalid="ignore"):
                    m3 = (f["ret_60"] >= 3.0) & np.isfinite(hi10) & ((bc / hi10 - 1.0) <= -0.5)
                    m3 &= (r2 >= 0.6) & np.isfinite(f["vm60"]) & (f["vm2"] >= 2.5 * f["vm60"]) & (bc >= price_floor)
                masks["B_S3"] = m3

            for pname, mask in masks.items():
                idxs = np.where(mask & elig)[0]
                if len(idxs) == 0:
                    continue
                cnt["raw_occurrences"][pname] += int(len(idxs))
                lastt = -10 ** 18
                for i in idxs:
                    t = int(bts[i])
                    if t - lastt < COOLDOWN:
                        continue
                    lastt = t
                    if pname in PATTERNS:
                        cnt["signals"][pname] += 1
                    else:
                        cnt["baseline_signals"][pname] += 1
                    if i + 1 > m - 1:
                        continue
                    entry = bo[i + 1]
                    if not (np.isfinite(entry) and entry > 0):
                        continue
                    lab = forward_labels(bh, bl, bc, i, m - 1)
                    ex = exit_rules(bo, bh, bl, bc, i, m - 1, entry, f["atr_pct_60"][i])
                    row = dict(symbol=s, ts=t, kst=timestamp_str(t, market), pattern=pname,
                               is_train=int(t < (split_day * 86400 - cfg["offset"])),
                               close=float(bc[i]), entry=float(entry),
                               entry_gap_sec=int(bts[i + 1] - bts[i]),
                               cost_pct=cost * 100.0,
                               ipos=float(bip[i]) if np.isfinite(bip[i]) else None)
                    for k in FEATURE_COLS:
                        val = f["mkt_med30"][i] if k == "mkt_med30" else f[k][i]
                        row[k] = float(val) if np.isfinite(val) else None
                    row["log_turnover"] = float(np.log10(max(f["turnover_60"][i], 1.0)))
                    for kk, vv in lab.items():
                        row[kk] = float(vv) if np.isfinite(vv) else None
                    for kk, vv in ex.items():
                        row[kk] = float(vv) if np.isfinite(vv) else None
                    sig_rows.append(row)
        if (n + 1) % 500 == 0:
            print(f"  scan {n+1}/{len(store)} sig={len(sig_rows)} {time.time()-t0:.0f}s", flush=True)

    df = pl.DataFrame(sig_rows) if sig_rows else pl.DataFrame()
    if df.height:
        df.write_parquet(f"{OUT}/signals_{market}_{mode}.parquet")
    if surge_rows:
        pl.DataFrame(surge_rows).write_parquet(f"{OUT}/surges_{market}_{mode}.parquet")

    tables = []
    for H in HORIZONS:
        for th in TARGETS:
            t = dict(base[(H, th)])
            n = max(t["n"], 1)
            tables.append(dict(horizon=H, target=th, n=t["n"], hit=t["hit"],
                               p_all=round(t["hit"] / n, 6),
                               n_tr=t["n_tr"], p_tr=round(t["hit_tr"] / max(t["n_tr"], 1), 6),
                               n_os=t["n_os"], p_os=round(t["hit_os"] / max(t["n_os"], 1), 6),
                               mean_fret60=round(t["sum_fret"] / n, 4) if H == 60 else None,
                               sd_fret60=round((max(t["sq_fret"] / n - (t["sum_fret"] / n) ** 2, 0)) ** 0.5, 4) if H == 60 else None,
                               mean_fret60_tr=round(t["sum_fret_tr"] / max(t["n_tr"], 1), 4) if H == 60 else None,
                               mean_fret60_os=round(t["sum_fret_os"] / max(t["n_os"], 1), 4) if H == 60 else None))
    base_out = dict(market=market, mode=mode, cost_pct=cost * 100.0, cost_note=cfg["cost_note"],
                    turnover_floor=floor_to, price_floor=price_floor,
                    split_date=day_str(split_day, market), split_ts=split_day * 86400 - cfg["offset"],
                    days=days, symbols=len(store), eligible_bars=cnt["eligible"],
                    blocks=cnt["blocks"], bars=cnt["bars"], surges=cnt["surges"],
                    surges_eligible=cnt["surges_eligible"],
                    pattern_signal_counts=cnt["signals"], baseline_signal_counts=cnt["baseline_signals"],
                    raw_occurrences=cnt["raw_occurrences"],
                    tables=tables)
    json.dump(base_out, open(f"{OUT}/baseline_{market}_{mode}.json", "w"), ensure_ascii=False, indent=1)

    arr = {k: np.array(samp_cols[k], dtype=np.float32) for k in FEATURE_COLS}
    meta = np.array(samp_meta, dtype=np.float64) if samp_meta else np.zeros((0, 5))
    np.savez_compressed(f"{OUT}/sample_{market}_{mode}.npz", **arr, meta=meta, cols=np.array(FEATURE_COLS))

    binlift = {}
    if len(meta):
        tr = meta[:, 4] == 1
        for k in FEATURE_COLS:
            v = arr[k]
            fin = np.isfinite(v)
            if fin.sum() < 200:
                continue
            qs = np.unique(np.nanquantile(v[fin & tr] if (fin & tr).sum() > 100 else v[fin], [0.1, 0.25, 0.5, 0.75, 0.9]))
            b = np.digitize(v, qs)
            rows = []
            for bi in range(len(qs) + 1):
                mm_ = (b == bi) & fin
                if mm_.sum() < 50:
                    continue
                rows.append(dict(bin=bi, n=int(mm_.sum()),
                                 n_tr=int((mm_ & tr).sum()), n_os=int((mm_ & ~tr).sum()),
                                 p_g1_30=round(float((meta[mm_, 1] >= 1).mean()), 4),
                                 p_g2_60_tr=round(float((meta[mm_ & tr, 2] >= 2).mean()), 4) if (mm_ & tr).sum() else None,
                                 p_g2_60=round(float((meta[mm_, 2] >= 2).mean()), 4),
                                 p_g2_60_os=round(float((meta[mm_ & ~tr, 2] >= 2).mean()), 4) if (mm_ & ~tr).sum() else None,
                                 p_g5_120=round(float((meta[mm_, 3] >= 5).mean()), 4),
                                 lo=round(float(np.nanmin(v[mm_])), 4), hi=round(float(np.nanmax(v[mm_])), 4)))
            binlift[k] = dict(edges=[round(float(x), 4) for x in qs], bins=rows,
                              p_g2_60_all=round(float((meta[:, 2] >= 2).mean()), 4),
                              p_g5_120_all=round(float((meta[:, 3] >= 5).mean()), 4))
    json.dump(binlift, open(f"{OUT}/binlift_{market}_{mode}.json", "w"), ensure_ascii=False, indent=1)
    print(f"[{market}/{mode}] DONE eligible={cnt['eligible']} surges={cnt['surges']} "
          f"signals={df.height if df.height else 0} {time.time()-t0:.0f}s", flush=True)


def rmean_f(a, k, m):
    out = np.full(m, np.nan)
    if m >= k:
        cs = np.cumsum(np.insert(a.astype(np.float64), 0, 0.0))
        out[k - 1:] = (cs[k:] - cs[:-k]) / k
    return out


def rstd_f(a, k, m):
    out = np.full(m, np.nan)
    if m >= k:
        cs = np.cumsum(np.insert(a.astype(np.float64), 0, 0.0))
        cs2 = np.cumsum(np.insert(a.astype(np.float64) ** 2, 0, 0.0))
        mu = (cs[k:] - cs[:-k]) / k
        var = (cs2[k:] - cs2[:-k]) / k - mu ** 2
        out[k - 1:] = np.sqrt(np.maximum(var, 0))
    return out


def rsum_tv(c, v, m):
    tv = c * v
    out = np.full(m, np.nan)
    if m >= 5:
        cs = np.cumsum(np.insert(tv, 0, 0.0))
        out[4:] = cs[5:] - cs[:-5]
    return out


def rmax10(h, m):
    out = np.full(m, np.nan)
    if m >= 10:
        out[9:] = np.lib.stride_tricks.sliding_window_view(h, 10).max(axis=1)
    return out


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
