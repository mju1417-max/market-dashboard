#!/usr/bin/env python3
"""P119 — 시장별 특징·전방결과 캐시 생성 → research/.p119/feat_{MARKET}.npz

저장: F(특징 34), ts, sym, entry, mfe/mae/term(5지평), day(UTC), valid(가격·진입가능), names
"""
import json
import os
import sqlite3
import sys

import numpy as np

import lib119 as L


def build(market, interval="1h"):
    con = sqlite3.connect(f"file:{L.DB}?mode=ro", uri=True)
    d = L.load(market, interval, con)
    idxmap = L.index_map(con, market)
    con.close()
    n = len(d["c"])
    print(f"{market} {interval}: {n:,} bars, {len(d['names'])} symbols", flush=True)
    F, day = L.compute(d, idxmap)
    fw = L.forward(d)
    valid = np.isfinite(fw["entry"]) & (fw["entry"] > 0) & (fw["entry"] >= L.MIN_PX[market])
    valid &= np.isfinite(d["c"]) & (d["c"] > 0)
    # 원자적 교체 — 다른 프로세스(p123_selfevolve·Shadow)가 쓰다 만 npz 를 읽지 않게 한다.
    tmp = f"{L.BASE}feat_{market}.npz.tmp"
    with open(tmp, "wb") as fh:
        np.savez(
            fh,
            F=F, ts=d["ts"], sym=d["sym"], day=day, entry=fw["entry"].astype(np.float32),
            mfe=fw["mfe"], mae=fw["mae"], term=fw["term"], valid=valid, names=d["names"],
            close=d["c"].astype(np.float32), high=d["h"].astype(np.float32), low=d["l"].astype(np.float32),
            open=d["o"].astype(np.float32), value=d["val"].astype(np.float32))
    os.replace(tmp, f"{L.BASE}feat_{market}.npz")
    meta = dict(market=market, interval=interval, n=n, n_sym=len(d["names"]),
                first_ts=int(d["ts"][0]), last_ts=int(d["ts"][-1]),
                valid=int(valid.sum()), feats=L.FEATS)
    jtmp = f"{L.BASE}build_{market}.json.tmp"
    with open(jtmp, "w") as fh:
        json.dump(meta, fh, ensure_ascii=False, indent=1)
    os.replace(jtmp, f"{L.BASE}build_{market}.json")
    print(f"{market}: valid {valid.sum():,}", flush=True)


if __name__ == "__main__":
    for m in (sys.argv[1:] or ["UP", "KR", "US"]):
        build(m)
