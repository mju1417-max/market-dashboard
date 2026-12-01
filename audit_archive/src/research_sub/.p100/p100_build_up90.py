#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""p100 — 업비트 90일 아카이브(research/.p64_long_data/day/*.parquet)로 장기 격자 생성.

왜: 라이브+이력(19일)만으로는 OOS가 5일뿐이다. 공식 90일 1분봉(2026-08-24~11-22)으로
    UP 전파 가설을 독립 미래구간 20일 이상으로 다시 검증한다.

파일 구조: market, ts(epoch sec), open, high, low, close, acc_trade_price(누적), acc_trade_volume(누적)
  → 분 거래대금 = acc_trade_price 차분(시장·일 단위, 음수는 0으로 절단)

유니버스: 90일 일별 거래대금(acc_trade_price 최댓값) 중앙값 상위 N종목(사전 고정)
산출: research/.p100/grid_UP90.npz (기존 격자와 동일 스키마)
"""
from __future__ import annotations

import glob
import json
import os
import sys

import duckdb
import numpy as np

HERE = "<WORKSPACE>/research/.p100"
DAY_DIR = "<WORKSPACE>/research/.p64_long_data/day"
NSLOT, T0 = 1440, 0
TOPN = 120
TV_MIN = 2e7


def main(topn=TOPN):
    con = duckdb.connect()
    files = sorted(glob.glob(os.path.join(DAY_DIR, "*.parquet")))
    files = [f for f in files if os.path.basename(f).replace(".parquet", "").isdigit()]
    print("files", len(files), flush=True)

    # 1) 시장별 일 거래대금 → 중앙값 상위
    q = """
    select market, cast(ts/86400 as bigint) as day, max(acc_trade_price) as tv
    from read_parquet(?)
    group by market, day
    """
    rows = con.execute(q, [files]).fetchall()
    dall = sorted({int(day) for _, day, _ in rows})
    early = set(dall[:10])                     # 유니버스는 첫 10일만 보고 고정(이후 lookahead 0)
    d = {}
    for m, day, tv in rows:
        if int(day) in early:
            d.setdefault(m, []).append(tv if tv else 0.0)
    med = {m: float(np.median(v)) for m, v in d.items()}
    qs = np.quantile(list(med.values()), [0.5, 0.8, 0.9, 0.95, 0.99])
    print("median daily TV q50/80/90/95/99:", [f"{x:,.0f}" for x in qs], flush=True)
    pick = [m for m, v in sorted(med.items(), key=lambda x: -x[1]) if v >= TV_MIN][:topn]
    print("universe", len(pick), "of", len(med), flush=True)

    # 2) 일별로 읽어 격자 채우기
    days = sorted({int(fn.split("/")[-1].replace(".parquet", "")) for fn in files})
    # 파일명은 UTC 날짜지만 실제 day int는 ts/86400 (KST 기준) → 먼저 스캔해서 실제 day 집합 확보
    dset = sorted({int(day) for _, day, _ in rows})
    day_idx = {d_: i for i, d_ in enumerate(dset)}
    D = len(dset)
    S = len(pick)
    sidx = {m: j for j, m in enumerate(pick)}
    C = np.full((D * NSLOT, S), np.nan, np.float32)
    H = np.full((D * NSLOT, S), np.nan, np.float32)
    L = np.full((D * NSLOT, S), np.nan, np.float32)
    V = np.zeros((D * NSLOT, S), np.float32)
    K = np.zeros((D * NSLOT, S), bool)

    for i, f in enumerate(files):
        tbl = con.execute(
            "select market, ts, high, low, close, acc_trade_price from read_parquet(?) "
            "where market in (select unnest(?))  order by market, ts",
            [f, pick]).to_arrow_table()
        mk = np.asarray(tbl["market"].to_pylist(), dtype=object)
        ts = tbl["ts"].to_numpy(zero_copy_only=False).astype(np.int64)
        hi = tbl["high"].to_numpy(zero_copy_only=False).astype(np.float32)
        lo = tbl["low"].to_numpy(zero_copy_only=False).astype(np.float32)
        cl = tbl["close"].to_numpy(zero_copy_only=False).astype(np.float32)
        ac = tbl["acc_trade_price"].to_numpy(zero_copy_only=False).astype(np.float64)
        if len(ts) == 0:
            continue
        col = np.array([sidx[m] for m in mk], np.int64)
        day = (ts + 9 * 3600) // 86400
        slot = ((ts + 9 * 3600) % 86400) // 60
        di = np.array([day_idx.get(int(x), -1) for x in day], np.int64)
        ok = (di >= 0) & (cl >= 10.0)
        v = np.zeros(len(ts), np.float32)
        # 누적 거래대금 차분(같은 시장 내)
        newm = np.r_[True, col[1:] != col[:-1]]
        first = np.flatnonzero(newm)
        v[first] = ac[first]
        v[1:] = np.where(newm[1:], ac[1:], np.diff(ac))
        v = np.clip(np.where(np.isfinite(v), v, 0.0), 0, None).astype(np.float32)
        p, c = (di * NSLOT + slot)[ok], col[ok]
        C[p, c] = cl[ok]
        H[p, c] = hi[ok]
        L[p, c] = lo[ok]
        V[p, c] = v[ok]
        K[p, c] = True
        del tbl
        if i % 15 == 0:
            print(f"  {i+1}/{len(files)} {os.path.basename(f)} rows={len(ts)}", flush=True)

    fill = K.reshape(D, NSLOT, S).mean(axis=(1, 2))
    np.savez_compressed(os.path.join(HERE, "grid_UP90.npz"),
                        days=np.array(dset, np.int64), nslot=NSLOT, t0=T0,
                        close=C, high=H, low=L, tv=V, keep=K, symbols=np.array(pick))
    meta = dict(symbols=S, rows=int(D * NSLOT), days=int(D), first_day=int(dset[0]), last_day=int(dset[-1]),
                tv_min=TV_MIN, price_min=10.0, cost_rt=0.1999, nslot=NSLOT, t0=T0,
                fill_ratio=round(float(K.mean()), 4), topn=topn, source=".p64_long_data/day parquet 90일")
    p = os.path.join(HERE, "build_meta.json")
    m = json.load(open(p)) if os.path.exists(p) else {}
    m["UP90"] = meta
    json.dump(m, open(p, "w"), ensure_ascii=False, indent=1)
    print(json.dumps(meta, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv) > 1 else TOPN)
