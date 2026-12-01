#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""⑦ 인과(causal) 재추출 — roll_max_end 의 look-ahead 버그를 고친 trailing 24h 고점으로
'깊은 할인' 표본을 다시 뽑고, 24h 고정 / 트레일12% 청산을 재계산한다(읽기 전용).

수정 함수 검증: 원 p101_core2.roll_max_end(x,4) 는 i 시점에 **블록 미래** 최고가를 반환한다
  x=[0..9] → [1,1,5,5,5,5,9,9,9,9]  (정답은 [0,1,2,3,4,5,6,7,8,9])
"""
from __future__ import annotations

import json
import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import audit_common as A  # noqa: E402

OUT = os.path.join(A.HERE, "causal")
os.makedirs(OUT, exist_ok=True)
COST = A.COST
HOR = 1440


def roll_max_trailing(x, w):
    """y[i] = max(x[i-w+1..i]) — 인과(미래 0). 첫 구간은 배열 시작에서 잘린다."""
    x = np.asarray(x, np.float64)
    n = len(x)
    if n == 0:
        return x.copy()
    pad = (-n) % w
    xp = np.concatenate([np.full(pad, -np.inf), x]) if pad else x
    m = len(xp) // w
    b = xp.reshape(m, w)
    pref = np.maximum.accumulate(b, axis=1)
    suff = np.maximum.accumulate(b[:, ::-1], axis=1)[:, ::-1]
    out = np.empty_like(b)
    out[0] = pref[0]                       # 첫 블록: 배열 시작에서 잘린 창
    if m > 1:
        sp = np.full((m - 1, w), -np.inf)  # 이전 블록의 '오프셋+1'부터 끝까지(창은 i-w+1에서 시작)
        sp[:, :w - 1] = suff[:-1][:, 1:]
        out[1:] = np.maximum(pref[1:], sp)
    return out.ravel()[pad:]


def roll_min_trailing(x, w):
    return -roll_max_trailing(-np.asarray(x, np.float64), w)


def ffill_close(C, K, maxage=60):
    n = len(C)
    pos = np.where(K, np.arange(n), -1)
    last = np.maximum.accumulate(pos)
    age = np.arange(n) - last
    ok = (last >= 0) & (age <= maxage)
    return np.where(ok, C[np.maximum(last, 0)], np.nan)


def extract(mkt):
    g = A.Grid(mkt)
    cost = COST[mkt]
    cal = g.cal
    rows_out = []
    n_used = 0
    for s in range(len(g.syms)):
        nm = g.syms[s]
        j = g.col_of.get(nm)
        if j is None:
            continue
        C = g.close[:, j].astype(np.float64)
        H = g.high[:, j].astype(np.float64)
        L = g.low[:, j].astype(np.float64)
        K = g.keep[:, j]
        if K.sum() < 1500:
            continue
        Cf = ffill_close(C, K)
        Hn = np.where(K, H, np.nan)
        hi = roll_max_trailing(np.where(np.isfinite(Hn), Hn, -np.inf), HOR)
        with np.errstate(invalid="ignore"):
            dist = (Cf / hi - 1.0) * 100.0
        cand = np.flatnonzero(K & np.isfinite(dist) & (dist <= -10.0))
        if len(cand) == 0:
            continue
        last = -10 ** 9
        rows = np.flatnonzero(K)
        for t in cand:
            if cal[t] - last < 1440:
                continue
            # 진입: t+5분 이후 첫 실제 봉(10분 초과는 제외)
            k = int(np.searchsorted(cal, cal[t] + 5, side="left"))
            if k >= len(cal) or not K[k]:
                k2 = np.flatnonzero(K[k:k + 6])
                if len(k2) == 0:
                    continue
                k = k + int(k2[0])
            if cal[k] - cal[t] > 10:
                continue
            last = cal[t]
            e = k
            E = C[e]
            j0 = int(np.searchsorted(rows, e, side="right"))
            j1 = int(np.searchsorted(cal[rows], cal[e] + HOR, side="right"))
            seg = rows[j0:j1]
            if len(seg) == 0:
                continue
            # 24h 고정(원 구현과 동일: cal[e]+1440 이하 마지막 봉)
            x1 = int(seg[-1])
            r1440 = (C[x1] / E - 1.0) * 100.0 - cost
            h1440 = int(cal[x1] - cal[e])
            # 트레일 12% (봉 high 로 피크 갱신, 관통 봉은 min(레벨, 종가) 체결 — 보수적)
            hh = H[seg]
            ll = L[seg]
            cmax = np.maximum.accumulate(np.maximum(hh, E))
            peak_prev = np.concatenate([[E], cmax[:-1]])
            lvl = peak_prev * (1 - 0.12)
            hit = (peak_prev > E) & (ll <= lvl)
            if hit.any():
                kk = int(np.argmax(hit))
                px = min(lvl[kk], C[seg[kk]])
                rtr = (px / E - 1.0) * 100.0 - cost
                htr = int(cal[seg[kk]] - cal[e])
            else:
                rtr = r1440
                htr = h1440
            mfe = (np.nanmax(hh) / E - 1.0) * 100.0 - cost
            mae = (np.nanmin(ll) / E - 1.0) * 100.0 - cost
            rows_out.append((s, t, e, int(cal[t] // 1440), int(cal[e]), int(cal[e]) + h1440, h1440,
                             r1440, htr, rtr, float(dist[t]), float(dist[t]), float(mfe), float(mae)))
        n_used += 1
    arr = np.array(rows_out, np.float64) if rows_out else np.zeros((0, 14))
    keys = ["sym", "t", "e", "day", "entry_cal", "exit_cal", "hold1440", "ret1440",
            "hold_tr12", "ret_tr12", "dist", "dist_sig", "mfe", "mae"]
    d = {k: arr[:, i] for i, k in enumerate(keys)}
    d["sym"] = d["sym"].astype(np.int32)
    np.savez_compressed(os.path.join(OUT, f"deepc_{mkt}.npz"), **d)
    print(f"{mkt}: 종목 {n_used} / {len(g.syms)} · 깊은할인(인과) {len(rows_out)}건", flush=True)
    return d


if __name__ == "__main__":
    for mkt in sys.argv[1:] or ["UP90", "UP", "KR", "US"]:
        extract(mkt)
