#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""p101 — 미국주식 확장 격자(04:00~20:00 ET, 960슬롯) 빌드 (읽기 전용).

왜: 기존 grid_US.npz는 정규장(09:30~16:00 ET, 391슬롯)만 담고 있어
    "프리장 초반"·"애프터장" 세션 결합 검증이 불가능하다. 라이브 DB에는
    tod 240~1199(ET 04:00~20:00) 봉이 있으므로 프리/정규/애프터를 모두 담는
    격자를 만든다.

유니버스: 첫 3거래일 거래대금(근사=volume×close 누적) 상위 TOPN (사전 고정, lookahead 0)
경계: mode=ro, 쓰기·예약·원장 접근 0. 산출 research/.p101/grid_US960.npz
"""
from __future__ import annotations

import json
import os
import sys
import time

os.environ.setdefault("TMPDIR", "<WORKSPACE>/.sqltmp")
os.environ.setdefault("SQLITE_TMPDIR", "<WORKSPACE>/.sqltmp")
os.makedirs("<WORKSPACE>/.sqltmp", exist_ok=True)

import numpy as np
import pandas as pd

WS = "<WORKSPACE>"
sys.path.insert(0, os.path.join(WS, "research"))
import online_evaluator as OE  # noqa: E402
import us_history as UH  # noqa: E402

OUT = os.path.join(WS, "research", ".p101")
NSLOT, T0 = 960, 240          # ET 04:00 ~ 19:59
TOPN = 300
PRICE_MIN = 1.0


def log(*a):
    print(*a, flush=True)


def main():
    t0 = time.time()
    con = UH.connect_us()
    # 주의: connect_us가 TEMP VIEW를 만든 뒤 PRAGMA temp_store 를 바꾸면 임시객체가 전부 삭제된다.
    con.execute("PRAGMA busy_timeout=60000")

    # 1) 종목·일자별 거래대금 → 첫 3거래일 상위 TOPN
    pool_p = os.path.join(OUT, "us960_pool.json")
    if os.path.exists(pool_p):
        pj = json.load(open(pool_p))
        days, pick = np.array(pj["days"], np.int64), pj["pick"]
        log(f"[US960] 풀 캐시 사용 {len(pick)}종 · {len(days)}일")
    else:
        q = ("select symbol, cast((ts_utc-5*3600)/86400 as bigint) as d, "
             "sum(volume*close) as tv from candles_1m_all group by symbol, d")
        t = time.time()
        df = pd.read_sql_query(q, con)
        log(f"[US960] 일별 거래대금 집계 {len(df):,}행 ({time.time()-t:.0f}s)")
        days = np.array(sorted(df["d"].unique()), np.int64)
        log(f"[US960] {len(days)}일 {days[0]}~{days[-1]}")
        first = set(days[:3].tolist())
        f3 = df[df["d"].isin(first)].groupby("symbol")["tv"].sum().sort_values(ascending=False)
        pick = [str(s) for s in f3.index[:TOPN]]
        log(f"[US960] 유니버스 {len(pick)} / 전체 {df['symbol'].nunique()}")
        with open(pool_p, "w") as fh:
            json.dump(dict(days=[int(x) for x in days], pick=pick), fh)
            fh.flush()
        log(f"[US960] 풀 저장 {pool_p}")

    D, S = len(days), len(pick)
    day_idx = {int(d): i for i, d in enumerate(days)}
    sidx = {s: j for j, s in enumerate(pick)}
    T = D * NSLOT
    C = np.full((T, S), np.nan, np.float32)
    H = np.full((T, S), np.nan, np.float32)
    L = np.full((T, S), np.nan, np.float32)
    V = np.zeros((T, S), np.float32)
    K = np.zeros((T, S), bool)

    # 2) 본 스캔 (종목 필터)
    q2 = ("select symbol, ts_utc, high, low, close, volume from candles_1m_all "
          "where symbol in (" + ",".join("'" + s.replace("'", "''") + "'" for s in pick) + ")"
          " order by ts_utc")
    t = time.time()
    n = 0
    for ch in pd.read_sql_query(q2, con, chunksize=900_000):
        n += len(ch)
        ts = ch["ts_utc"].to_numpy(np.int64)
        dint, tod = OE.day_tod("US", ts)
        di = np.array([day_idx.get(int(x), -1) for x in dint], np.int64)
        ok = di >= 0
        slot = tod.astype(np.int64) - T0
        ok &= (slot >= 0) & (slot < NSLOT)
        col = np.array([sidx.get(s, -1) for s in ch["symbol"].to_numpy()], np.int64)
        ok &= col >= 0
        cl = ch["close"].to_numpy(float)
        ok &= cl >= PRICE_MIN
        pos = (di * NSLOT + slot)[ok]
        cc = col[ok]
        C[pos, cc] = cl[ok].astype(np.float32)
        H[pos, cc] = ch["high"].to_numpy(np.float32)[ok]
        L[pos, cc] = ch["low"].to_numpy(np.float32)[ok]
        V[pos, cc] = (cl * ch["volume"].to_numpy(float))[ok].astype(np.float32)
        K[pos, cc] = True
        del ch
    log(f"[US960] 본 스캔 {n:,}행 ({time.time()-t:.0f}s) 채움률 {K.mean():.4f}")
    con.close()

    np.savez_compressed(os.path.join(OUT, "grid_US960.npz"),
                        days=days, nslot=NSLOT, t0=T0,
                        close=C, high=H, low=L, tv=V, keep=K,
                        symbols=np.array(pick))
    meta = dict(symbols=S, rows=int(T), days=int(D), first_day=int(days[0]), last_day=int(days[-1]),
                nslot=NSLOT, t0=T0, fill_ratio=round(float(K.mean()), 4), topn=TOPN,
                source="us_1m.db live+history (candles_1m_all)", seconds=round(time.time() - t0, 1))
    json.dump(meta, open(os.path.join(OUT, "build_us960.json"), "w"), ensure_ascii=False, indent=1)
    log(json.dumps(meta, ensure_ascii=False))


if __name__ == "__main__":
    main()
