#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P79 트랙C — UP 90일 아카이브 재스캔(읽기 전용) + MTM 경로 수집.

p78_wf.py의 scan_archive()를 **동일 조건**으로 재현하되, 포트폴리오 회계·MTM 검증에
필요한 두 필드를 추가로 저장한다.
  · entry_px : 신호봉 다음 관측봉 시가(실제 진입가)
  · path     : entry_ts 기준 1분 간격 종가(0~120분, 121개) → 평가손익(MTM) 계산용

경계: research/.p78_work/ 는 import만(쓰기 없음). 산출물은 research/.p79_track_c/ 아래만.
"""
from __future__ import annotations

import argparse
import glob
import json
import os
import sys
import time

import numpy as np
from datetime import datetime, timezone

BASE = "<WORKSPACE>/research/.p79_track_c"
sys.path.insert(0, "<WORKSPACE>/research/.p78_work")
import p78_common as C  # noqa: E402  (읽기 전용 import)

OUT = f"{BASE}/out"
ARCH = "<WORKSPACE>/research/.p64_long_data/bars"
USE = ["P1_QUIET_BOTTOM", "P2_PULLBACK", "P3_REL_STRENGTH", "P4_SQUEEZE_BREAKOUT", "P5_QB_REL"]
BASE_P = ["B_GEN3"]
RULES = ["FIX60", "FIX120", C.PRIMARY_RULE]
COOLDOWN = 1800
DAY = 86400
PATH_MIN = 121          # 0..120분


def build_market_index():
    """p78_wf.build_market_index()와 동일(as-of 시장 중앙값)."""
    import polars as pl
    fs = sorted(glob.glob(f"{ARCH}/*.parquet"))
    tmin, tmax = None, None
    for f in fs:
        d = pl.read_parquet(f, columns=["ts"])
        lo = int(d["ts"].min()); hi = int(d["ts"].max())
        tmin = lo if tmin is None else min(tmin, lo)
        tmax = hi if tmax is None else max(tmax, hi)
    n_min = (tmax - tmin) // 60 + 2
    colmap, mats = {}, {"30": None, "60": None}
    t0 = time.time()
    for fn, store in C.iter_archive_batches():
        for s, d in store.items():
            if s not in colmap:
                colmap[s] = len(colmap)
                for k in mats:
                    if mats[k] is None or mats[k].shape[1] < len(colmap):
                        newm = np.full((n_min, len(colmap) + 250), np.nan, dtype=np.float32)
                        if mats[k] is not None:
                            newm[:, :mats[k].shape[1]] = mats[k]
                        mats[k] = newm
            col = colmap[s]
            ts, c = d["ts"], d["c"]
            gi = np.clip((ts - tmin) // 60, 0, n_min - 1)
            for span, key in ((1800, "30"), (3600, "60")):
                j = np.searchsorted(ts, ts - span, side="right") - 1
                ok = j >= 0
                jj = np.where(ok, j, 0)
                stale = np.where(ok, ts - ts[jj], 10 ** 9) > span + 300
                good = ok & (~stale)
                r = np.full(ts.size, np.nan, dtype=np.float32)
                r[good] = ((c[good] / c[jj[good]] - 1.0) * 100.0).astype(np.float32)
                mats[key][gi[good], col] = r[good]
        print(f"  index {fn} syms={len(colmap)} {time.time()-t0:.0f}s", flush=True)
    out = {}
    for key in mats:
        M = mats[key][:, :len(colmap)]
        S = np.sort(M, axis=1)
        cnt = np.isfinite(M).sum(axis=1)
        med = np.full(S.shape[0], np.nan, dtype=np.float32)
        ok = cnt >= 20
        mid = cnt[ok] // 2
        med[ok] = S[ok, mid]
        out[key] = (med, cnt)
        del S, M
    out["tmin"] = tmin
    out["n_min"] = n_min
    out["nsym"] = len(colmap)
    return out


def _minute_path(ts, c, i, n=PATH_MIN):
    """신호 i의 진입시각(ts[i+1]) 기준 0..n-1분 종가 시계열(마지막 관측 종가 유지)."""
    base = int(ts[i + 1])
    end = int(ts[-1]) + 60
    offs = base + 60 * np.arange(n)
    j = np.searchsorted(ts, offs, side="right") - 1          # offs 이하 마지막 봉
    j = np.clip(j, 0, ts.size - 1)
    px = c[j].astype(np.float32)
    # 관측이 5분 이상 끊긴 구간은 NaN(추정 금지), 자료 말단 이후도 NaN
    stale = (offs - (ts[j] + 60)) > 300
    px = np.where(stale, np.nan, px)
    px = np.where(offs > end, np.nan, px)
    return px


def scan_archive(mi):
    rows, paths = [], []
    t0 = time.time()
    mkt30, mkt60, tmin = mi["30"][0], mi["60"][0], mi["tmin"]
    n_bars = 0
    n_sym = 0
    for fn, store in C.iter_archive_batches():
        for s in sorted(store):
            d = store[s]
            ts, o, h, l, c, v = d["ts"], d["o"], d["h"], d["l"], d["c"], d["v"]
            m = c.size
            f = C.features(d)
            gi = np.clip((ts - tmin) // 60, 0, len(mkt30) - 1)
            aligned = ((ts - tmin) % 60) == 0
            m30 = np.where(aligned, mkt30[gi], np.nan).astype(np.float32)
            m60 = np.where(aligned, mkt60[gi], np.nan).astype(np.float32)
            f["mkt_med30"] = m30; f["mkt_med60"] = m60
            f["rel30"] = f["ret_30"] - m30
            tv = c * v
            ar = np.arange(m)
            recency = np.zeros(m, bool); recency[1:] = (np.diff(ts) <= 300)
            span_ok = np.ones(m, bool)
            ii = ar[C.MIN_HIST:]
            span_ok[ii] = (ts[ii] - ts[ii - C.MIN_HIST]) <= 3 * DAY
            elig = ((ar >= C.MIN_HIST) & recency & span_ok & np.isfinite(f["turnover_60"])
                    & (f["turnover_60"] >= 1.0e8) & (c >= 10.0) & (ar + 1 < m))
            n_bars += int(elig.sum()); n_sym += 1
            if not elig.any():
                continue
            masks = C.pattern_masks(f, c, 1.0e8, None)
            masks["B_GEN3"] = (np.isfinite(f["ipos"]) & (f["ipos"] <= 0.15) & (f["ret_60"] <= -1.5)
                               & (f["turnover_60"] >= 1e7) & (c >= 10.0))
            data_end = int(ts[-1] + 60)
            for pname, mask in masks.items():
                idxs = np.flatnonzero(mask & elig)
                lastp = -10 ** 18
                for i in idxs:
                    t = int(ts[i])
                    if t - lastp < COOLDOWN:
                        continue
                    lastp = t
                    ets = int(ts[i + 1]); epx = float(o[i + 1])
                    if not (np.isfinite(epx) and epx > 0):
                        continue
                    lab = C.labels(ts, h, l, c, i, ets, epx, None, data_end)
                    ex = C.exits(ts, h, l, c, i, ets, epx, None, data_end, float(f["atr_pct_60"][i]))
                    r = dict(symbol=s, ts=t, entry_ts=ets, entry_px=epx, pattern=pname,
                             family=("baseline" if pname in BASE_P else "pattern"),
                             h60=lab[60]["fmax"], h60s=lab[60]["status"],
                             h120=lab[120]["fmax"], h120s=lab[120]["status"],
                             race=lab["first_touch"]["race"], t2=lab["first_touch"].get("t2", np.nan))
                    for rr in RULES:
                        rr_ = ex[rr]
                        r[rr] = float(rr_["net"]) if np.isfinite(rr_["net"]) else None
                        r[rr + "_exit"] = int(rr_["exit_ts"]) if np.isfinite(rr_["exit_ts"]) else None
                    r["hold"] = (float(ex[C.PRIMARY_RULE]["hold_min"])
                                 if np.isfinite(ex[C.PRIMARY_RULE]["hold_min"]) else None)
                    r["reason"] = ex[C.PRIMARY_RULE]["reason"]
                    r["exit_status"] = ex[C.PRIMARY_RULE]["status"]
                    r[C.PRIMARY_RULE + "_ambig"] = int(bool(ex[C.PRIMARY_RULE].get("ambiguous")))
                    for k in C.FEATURE_COLS:
                        r[k] = float(f[k][i]) if np.isfinite(f[k][i]) else None
                    rows.append(r)
                    paths.append(_minute_path(ts, c, i))
        print(f"  archive {fn} rows={len(rows)} bars={n_bars} {time.time()-t0:.0f}s", flush=True)
    return rows, np.vstack(paths) if paths else np.zeros((0, PATH_MIN), np.float32), n_bars, n_sym


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tag", default="UP90")
    a = ap.parse_args()
    os.makedirs(f"{OUT}/logs", exist_ok=True)
    import polars as pl
    t0 = time.time()
    print("[scan] market index", flush=True)
    mi = build_market_index()
    rows, paths, n_bars, n_sym = scan_archive(mi)
    print(f"[scan] rows={len(rows)} bars={n_bars} syms={n_sym} {time.time()-t0:.0f}s", flush=True)
    df = pl.DataFrame(rows, infer_schema_length=2000)
    df.write_parquet(f"{OUT}/scan_{a.tag}.parquet")
    np.save(f"{OUT}/paths_{a.tag}.npy", paths)
    meta = dict(tag=a.tag, rows=len(rows), eligible_bars=n_bars, symbols=n_sym,
                archive=ARCH, patterns=USE + BASE_P, cooldown_sec=COOLDOWN,
                primary_rule=C.PRIMARY_RULE, cost_pct=0.20,
                path_minutes=int(PATH_MIN), elapsed_sec=round(time.time() - t0, 1),
                created_utc=datetime.now(timezone.utc).isoformat(timespec="seconds"))
    json.dump(meta, open(f"{OUT}/scan_{a.tag}.meta.json", "w"), ensure_ascii=False, indent=1)
    print(json.dumps(meta, ensure_ascii=False))


if __name__ == "__main__":
    main()
