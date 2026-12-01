#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P79 트랙D — 저메모리 스트리밍 로더(종목 단위 SQLite 순차 읽기) + 5분 격자 시장지수.

3.1GB 환경에서 5백만 봉을 한꺼번에 올리면 OOM 이 나므로, 종목 하나씩 읽고 버린다.
모든 접속은 mode=ro + PRAGMA query_only=ON.
"""
from __future__ import annotations

import sqlite3
from datetime import datetime, timezone

import numpy as np

import d_common as C

STEP = 300


def symbols(market):
    cfg = C.MARKETS[market]
    c = C.ro(cfg["db"])
    key = cfg["key"]
    out = [r[0] for r in c.execute(f"SELECT DISTINCT {key} FROM candles_1m ORDER BY {key}")]
    c.close()
    return out


def load_symbol(market, sym, cutoff=None, mode="full"):
    """한 종목 (ts,o,h,l,c,v,mins,days) — 세션·컷오프 필터. 없으면 None."""
    cfg = C.MARKETS[market]
    c = C.ro(cfg["db"])
    ld = C.load_symbol_sqlite(c, cfg["key"], sym, cfg["ts_kind"], cutoff)
    c.close()
    if ld is None:
        return None
    ts, o, h, l, c_, v = ld
    m, mins = C.session_mask(ts, market, mode)
    if m.sum() < C.MIN_HIST + 2:
        return None
    return dict(ts=ts[m], o=o[m], h=h[m], l=l[m], c=c_[m], v=v[m], mins=mins[m],
                days=C.day_index(ts[m], market))


def iter_symbols(market, mode="full", cutoff=None):
    for s in symbols(market):
        d = load_symbol(market, s, cutoff, mode)
        if d is not None:
            yield s, d


def grid_index(market, mode="full", cutoff=None, step=STEP, min_sym=10):
    """5분 격자 as-of 시장 중앙값(DB판). 값은 격자 분봉 종가까지의 정보만."""
    syms = symbols(market)
    tmin = tmax = None
    for s in syms:
        d = load_symbol(market, s, cutoff, mode)
        if d is None:
            continue
        lo, hi = int(d["ts"][0]), int(d["ts"][-1])
        tmin = lo if tmin is None else min(tmin, lo)
        tmax = hi if tmax is None else max(tmax, hi)
    tmin, tmax = (tmin // step) * step, (tmax // step) * step
    n = (tmax - tmin) // step + 2
    ns = len(syms)
    mats = {"30": np.full((n, ns), np.nan, np.float32), "60": np.full((n, ns), np.nan, np.float32)}
    for j, s in enumerate(syms):
        d = load_symbol(market, s, cutoff, mode)
        if d is None:
            continue
        ts, c = d["ts"], d["c"]
        use = (ts % step) == 0
        if use.sum() < 10:
            continue
        tsg, cg = ts[use], c[use]
        pos = ((tsg - tmin) // step).astype(np.int64)
        for span, key in ((1800, "30"), (3600, "60")):
            k = np.searchsorted(ts, tsg - span, side="right") - 1
            ok = k >= 0
            kk = np.where(ok, k, 0)
            stale = np.where(ok, tsg - ts[kk], 10 ** 9) > span + step
            good = ok & (~stale) & (pos >= 0) & (pos < n)
            mats[key][pos[good], j] = ((cg[good] / c[kk[good]] - 1.0) * 100.0).astype(np.float32)
        del d
    out = {}
    for key, mat in mats.items():
        cnt = np.isfinite(mat).sum(axis=1)
        med = np.full(n, np.nan, np.float32)
        rows = np.flatnonzero(cnt >= min_sym)
        for a in range(0, rows.size, 4000):
            blk = rows[a:a + 4000]
            med[blk] = np.nanmedian(mat[blk], axis=1)
        out[f"med{key}"] = med; out[f"cnt{key}"] = cnt
    out["ts_grid"] = tmin + np.arange(n, dtype=np.int64) * step
    out.update(tmin=int(tmin), tmax=int(tmax), symbols=ns, min_sym=min_sym, step=step)
    return out
