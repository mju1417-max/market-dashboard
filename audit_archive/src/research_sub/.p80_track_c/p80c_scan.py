#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P80 트랙C 1단계 — 시장별 후보 스캔(C_new 진입·120분 창 결과). 샤드 단위 실행.

사용: python3 p80c_scan.py UP [--shard k --nshards n]
산출: out/cand_<MK>_s<k>_<nn>.parquet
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
import p80c_core as K  # noqa: E402

OUT = "<WORKSPACE>/research/.p80_track_c/out"


def load_index(market):
    z = np.load(f"{OUT}/mktidx_{market}.npz", allow_pickle=True)
    return dict(t0=int(z["t0"]), n_min=int(z["n_min"]), med=z["med"],
                nsym=int(z["nsym"]), sess=z["sess"].item())


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("market")
    ap.add_argument("--shard", type=int, default=0)
    ap.add_argument("--nshards", type=int, default=1)
    a = ap.parse_args()
    market = a.market
    os.makedirs(OUT, exist_ok=True)
    t0 = time.time()
    if not os.path.exists(f"{OUT}/mktidx_{market}.npz"):
        mi = K.market_index(market)
        np.savez(f"{OUT}/mktidx_{market}.npz", t0=mi["t0"], n_min=mi["n_min"], med=mi["med"],
                 nsym=mi["nsym"], sess=np.array(mi["sess"], dtype=object))
    mi = load_index(market)
    shard = (a.shard, a.nshards) if a.nshards > 1 else None
    for f in glob.glob(f"{OUT}/cand_{market}_s{a.shard}_*.parquet"):
        os.remove(f)
    n = 0
    parts = 0
    for rows in K.scan_candidates(market, mi, chunk_rows=5000, shard=shard):
        df = pl.DataFrame(rows, infer_schema_length=500)
        df.write_parquet(f"{OUT}/cand_{market}_s{a.shard}_{parts:02d}.parquet")
        parts += 1
        n += df.height
        del df
        print(f"[{market}/s{a.shard}] part {parts-1} rows={n} {time.time()-t0:.0f}s", flush=True)
    meta = dict(market=market, shard=a.shard, nshards=a.nshards, rows=int(n), parts=parts,
                elapsed_sec=round(time.time() - t0, 1), cutoff=K.CUTOFF,
                created_utc=datetime.now(timezone.utc).isoformat(timespec="seconds"))
    json.dump(meta, open(f"{OUT}/scan_{market}_s{a.shard}.meta.json", "w"), ensure_ascii=False, indent=1)
    print(json.dumps(meta, ensure_ascii=False))


if __name__ == "__main__":
    main()
