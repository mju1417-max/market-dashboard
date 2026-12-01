#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P103b — E1(깊은 할인) 진입의 24시간 가격 경로 행렬 저장. READ-ONLY.

paths_E1.npz 는 체크포인트 특징만 갖고 있어 '임의 조건부 청산'을 사후 재현할 수 없다.
여기서는 각 진입 e 에 대해 e+0..e+1440 분의 실제 봉(close/high/low)을 행렬로 저장한다.
  M[t, j] : 진입 e 에서 j분 뒤의 봉 값 (그 분에 봉이 없으면 NaN)
정책 시뮬레이터는 'k분 이후 첫 유효 열'을 청산가로 쓴다(= p101 fixed 정책과 동일 의미).
"""
from __future__ import annotations

import os
import sys

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, "<WORKSPACE>/research/.p101")
import p101_core2 as C  # noqa: E402

HOR = 1440
NJ = HOR + 1


def main():
    m = C.Mkt("UP90")
    deep = np.load("<WORKSPACE>/research/.p101/out/deep_UP90.npz")
    sig = {}
    for s, t in zip(deep["sym"].astype(int), deep["t"].astype(int)):
        sig.setdefault(int(s), []).append(int(t))

    rec = []
    for s in range(m.S):
        o = m.sym(s)
        if int(o["keep"].sum()) < 1500:
            continue
        cal, K, Cc, H, L = o["cal"], o["keep"], o["close"], o["high"], o["low"]
        rows = np.flatnonzero(K)
        for t in sig.get(s, []):
            # p101 entry_at
            tgt = cal[t] + 5
            j = int(np.searchsorted(cal, tgt, side="left"))
            if j >= len(cal) or not K[j]:
                j2 = np.flatnonzero(K[j:j + 6])
                if len(j2) == 0:
                    continue
                j = j + int(j2[0])
            if cal[j] - cal[t] > 10:
                continue
            e = j
            off = cal[rows] - cal[e]
            sel = (off >= 0) & (off <= HOR)
            oo = off[sel]
            rr = rows[sel]
            cl = np.full(NJ, np.nan, np.float32)
            hi = np.full(NJ, np.nan, np.float32)
            lo = np.full(NJ, np.nan, np.float32)
            cl[oo] = Cc[rr]
            hi[oo] = H[rr]
            lo[oo] = L[rr]
            rec.append(dict(sym=s, t=int(t), e=int(e), day=int(cal[e] // 1440),
                            E=float(Cc[e]), last_off=int(off.max()),
                            close=cl, high=hi, low=lo))
    n = len(rec)
    CL = np.stack([r["close"] for r in rec])
    HI = np.stack([r["high"] for r in rec])
    LO = np.stack([r["low"] for r in rec])
    np.savez(os.path.join(HERE, "mat_E1.npz"),
             close=CL, high=HI, low=LO,
             sym=np.array([r["sym"] for r in rec], np.int32),
             t=np.array([r["t"] for r in rec], np.int64),
             e=np.array([r["e"] for r in rec], np.int64),
             day=np.array([r["day"] for r in rec], np.int64),
             E=np.array([r["E"] for r in rec], np.float64),
             last_off=np.array([r["last_off"] for r in rec], np.int32))
    print("mat_E1", CL.shape, "MB", round(CL.nbytes * 3 / 1e6, 1), flush=True)


if __name__ == "__main__":
    main()
