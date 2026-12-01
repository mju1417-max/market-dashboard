#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P81 트랙B — US 후보 스캔(제80차 트랙C 코드 동일, 원천 스냅샷만 고정).

사용:
  python3 p81b_us_scan.py <STATE> --shard k --nshards n [--recv-cutoff EPOCH]
STATE: 사용자가 붙이는 이름표(예: late, early). 산출 out/us_<STATE>/cand_...parquet

환경변수 P81_US_DB(고정 사본), P81_US_RECV_CUTOFF(수신시각 컷오프)로
p81b_core가 가시 데이터 집합을 정한다. 산출은 research/.p81_track_b/ 아래에만 쓴다.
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

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import p81b_core as K  # noqa: E402

ROOT = "<WORKSPACE>/research/.p81_track_b"


def load_index(state):
    z = np.load(f"{ROOT}/out/us_{state}/mktidx_US.npz", allow_pickle=True)
    return dict(t0=int(z["t0"]), n_min=int(z["n_min"]), med=z["med"],
                nsym=int(z["nsym"]), sess=z["sess"].item())


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("state")
    ap.add_argument("--shard", type=int, default=0)
    ap.add_argument("--nshards", type=int, default=1)
    ap.add_argument("--build-index", action="store_true")
    a = ap.parse_args()
    out = f"{ROOT}/out/us_{a.state}"
    os.makedirs(out, exist_ok=True)
    t0 = time.time()
    if a.build_index:
        mi = K.market_index("US")
        np.savez(f"{out}/mktidx_US.npz", t0=mi["t0"], n_min=mi["n_min"], med=mi["med"],
                 nsym=mi["nsym"], sess=np.array(mi["sess"], dtype=object))
        json.dump(dict(state=a.state, t0=int(mi["t0"]), n_min=int(mi["n_min"]), nsym=int(mi["nsym"]),
                       n_sess_days=len(mi["sess"]), db=K.C.MARKETS["US"]["db"],
                       recv_cutoff=K.RECV_CUTOFF, cutoff=K.CUTOFF,
                       created_utc=datetime.now(timezone.utc).isoformat(timespec="seconds")),
                  open(f"{out}/mktidx_meta.json", "w"), ensure_ascii=False, indent=1)
        print(json.dumps(dict(index="built", nsym=int(mi["nsym"]), n_min=int(mi["n_min"]),
                              elapsed=round(time.time() - t0, 1))), flush=True)
        return
    mi = load_index(a.state)
    shard = (a.shard, a.nshards) if a.nshards > 1 else None
    for f in glob.glob(f"{out}/cand_US_s{a.shard}_*.parquet"):
        os.remove(f)
    n = 0
    parts = 0
    started_utc = datetime.now(timezone.utc).isoformat(timespec="seconds")
    for rows in K.scan_candidates("US", mi, chunk_rows=5000, shard=shard):
        df = pl.DataFrame(rows, infer_schema_length=500)
        df.write_parquet(f"{out}/cand_US_s{a.shard}_{parts:02d}.parquet")
        parts += 1
        n += df.height
        del df
        print(f"[US/{a.state}/s{a.shard}] part {parts-1} rows={n} {time.time()-t0:.0f}s", flush=True)
    meta = dict(state=a.state, shard=a.shard, nshards=a.nshards, rows=int(n), parts=parts,
                elapsed_sec=round(time.time() - t0, 1), cutoff=K.CUTOFF,
                recv_cutoff=K.RECV_CUTOFF, db=K.C.MARKETS["US"]["db"],
                started_utc=started_utc,
                finished_utc=datetime.now(timezone.utc).isoformat(timespec="seconds"))
    json.dump(meta, open(f"{out}/scan_US_s{a.shard}.meta.json", "w"), ensure_ascii=False, indent=1)
    print(json.dumps(meta, ensure_ascii=False))


if __name__ == "__main__":
    main()
