#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""#13 2단계 — US 프리마켓 가격전용 모델 A/B (라이브러리, 벡터화).

표본(모두 과거정보만):
  E1 개장 전: 프리마켓 봉(ET 04:00~08:30) 중 당일 프리마켓 60봉 이력 → 이후 60분 내 +2%/+5% 도달
  Q  개장 후: 프리마켓 마지막 봉(ET 08:30~09:29) 점수 → 09:30 시가 진입 → 09:30~10:29 TP2/SL1.5/60분 청산
  R  정규장 특징 A/B: 09:30~11:00 정규장 봉에서 가격전용 vs 가격+거래량 특징의 예측력 비교
"""
from __future__ import annotations

import os

import numpy as np
from numpy.lib.stride_tricks import sliding_window_view as swv

from t3_common import OUT, US_ARC, US_DB, US_ET_OFF, ro

CACHE = f"{OUT}/us_store.npz"
COST = 0.0020
HIST = 60
SIG_LO, SIG_HI = 510, 570
OPEN_MIN, POST_END = 570, 630
FLOOR_TO = 1.0e5

# tmark = 개장까지 남은 분(프리마켓) / 개장 후 경과 분의 음수(정규장) — 인과적 시간 표지
PRICE_FEATS = ["r5", "r15", "r30", "r60", "rng15", "rng60", "pos60", "ma20gap",
               "gap_prev", "seg_ret", "tmark", "logpx", "slope30"]
VOL_FEATS = ["volx5", "volx15", "logtv60"]


def build_store(force=False):
    if os.path.exists(CACHE) and not force:
        return np.load(CACHE, allow_pickle=False)
    c1, c2 = ro(US_DB), ro(US_ARC)
    q = (f"SELECT ts_utc,open,high,low,close,volume FROM candles_1m WHERE symbol=? "
         f"AND ((ts_utc+{US_ET_OFF})/60)%1440>=240 AND ((ts_utc+{US_ET_OFF})/60)%1440<700 "
         f"ORDER BY ts_utc")
    syms = sorted({r[0] for r in c1.execute("SELECT DISTINCT symbol FROM candles_1m")}
                  | {r[0] for r in c2.execute("SELECT DISTINCT symbol FROM candles_1m")})
    pack = {}
    for k, s in enumerate(syms):
        d = {}
        for r in c2.execute(q, (s,)).fetchall():
            d[int(r[0])] = r
        for r in c1.execute(q, (s,)).fetchall():
            d[int(r[0])] = r
        if len(d) < 70:
            continue
        ts = np.array(sorted(d), dtype=np.int64)
        arr = np.array([d[t] for t in ts], dtype=np.float64)
        pack[s] = np.column_stack([ts.astype(np.float64), arr[:, 1], arr[:, 2],
                                   arr[:, 3], arr[:, 4], arr[:, 5]])
        if (k + 1) % 400 == 0:
            print(f"  load {k+1}/{len(syms)}", flush=True)
    c1.close(); c2.close()
    keys = list(pack)
    meta = np.array([len(pack[k]) for k in keys], dtype=np.int64)
    data = np.concatenate([pack[k] for k in keys], axis=0)
    np.savez_compressed(CACHE, keys=np.array(keys), meta=meta, data=data)
    return np.load(CACHE, allow_pickle=False)


def iter_symbols(z):
    keys = z["keys"]; meta = z["meta"]; data = z["data"]
    off = 0
    for k, n in zip(keys, meta):
        yield str(k), data[off:off + n]
        off += n


def _roll_max(a, k):
    out = np.full(a.size, np.nan)
    if a.size >= k:
        out[k - 1:] = swv(a, k).max(axis=1)
    return out


def _roll_min(a, k):
    out = np.full(a.size, np.nan)
    if a.size >= k:
        out[k - 1:] = swv(a, k).min(axis=1)
    return out


def _roll_mean(a, k):
    out = np.full(a.size, np.nan)
    if a.size >= k:
        out[k - 1:] = swv(a, k).mean(axis=1)
    return out


def _fwd_max(a, k):
    """fwd[i] = max(a[i:i+k]) — 시작 인덱스 i 기준(진입봉 포함)."""
    out = np.full(a.size, np.nan)
    if a.size >= k:
        out[:a.size - k + 1] = swv(a, k).max(axis=1)
    return out


def features(seg, mins_et, prev_close, with_vol=False):
    """seg=[ts,o,h,l,c,v] 오름차순. 행 i는 i봉 시점까지의 정보만 사용."""
    o, h, l, c, v = seg[:, 1], seg[:, 2], seg[:, 3], seg[:, 4], seg[:, 5]
    m = c.size
    cols = []
    for k in (5, 15, 30, 60):
        r = np.full(m, np.nan)
        if m > k:
            r[k:] = (c[k:] / c[:-k] - 1.0) * 100.0
        cols.append(r)
    hi15, lo15 = _roll_max(h, 15), _roll_min(l, 15)
    hi60, lo60 = _roll_max(h, 60), _roll_min(l, 60)
    cols.append(np.where(lo15 > 0, (hi15 / lo15 - 1.0) * 100.0, np.nan))
    cols.append(np.where(lo60 > 0, (hi60 / lo60 - 1.0) * 100.0, np.nan))
    cols.append(np.where(hi60 > lo60, (c - lo60) / (hi60 - lo60), np.nan))
    ma20 = _roll_mean(c, 20)
    cols.append(np.where(ma20 > 0, (c / ma20 - 1.0) * 100.0, np.nan))
    pc = prev_close if (prev_close and prev_close > 0) else np.nan
    cols.append((c / pc - 1.0) * 100.0 if np.isfinite(pc) else np.full(m, np.nan))
    cols.append((c / c[0] - 1.0) * 100.0)
    cols.append((OPEN_MIN - mins_et).astype(float))
    cols.append(np.log(np.maximum(c, 1e-9)))
    # 30봉 선형회귀 기울기(%/분) = conv(c, w) / mean(c) * 100
    k = 30
    x = np.arange(k, dtype=np.float64)
    xc = x - x.mean()
    w = xc / (xc ** 2).sum()
    sl = np.full(m, np.nan)
    ma30 = _roll_mean(c, k)
    if m >= k:
        cv = np.convolve(c, w[::-1], mode="valid")     # cv[i] = sum(c[i+k-1-j]*w[j])
        sl[k - 1:] = cv / np.maximum(ma30[k - 1:], 1e-12) * 100.0
    cols.append(sl)
    if with_vol:
        vm5, vm15, vm60 = _roll_mean(v, 5), _roll_mean(v, 15), _roll_mean(v, 60)
        cols.append(np.where(vm60 > 0, vm5 / vm60, np.nan))
        cols.append(np.where(vm60 > 0, vm15 / vm60, np.nan))
        tv = c * v
        s = np.full(m, np.nan)
        if m >= 60:
            s[59:] = swv(tv, 60).sum(axis=1)
        cols.append(np.log10(np.maximum(s, 1.0)))
    return np.column_stack(cols)


def tpsl_path(h, l, c, start, end, entry):
    sl = entry * 0.985
    tp = entry * 1.02
    for i in range(start, end):
        if l[i] <= sl:
            return -1.5, 1      # SL
        if h[i] >= tp:
            return 2.0, 2       # TP
    return (c[end - 1] / entry - 1.0) * 100.0, 3   # TIME
