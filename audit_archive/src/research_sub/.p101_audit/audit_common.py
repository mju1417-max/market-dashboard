#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P101 audit common — 읽기 전용 로더(글롭 오염 없이 파일을 명시적으로 지정)."""
from __future__ import annotations

import datetime as dt
import glob
import json
import os
import sys

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
P101 = os.path.join(os.path.dirname(HERE), ".p101")
P100 = os.path.join(os.path.dirname(HERE), ".p100")
OUT = os.path.join(P101, "out")
sys.path.insert(0, P101)

EPOCH = dt.date(1970, 1, 1)
# 시장별 deep/det 파일을 **명시적으로** 나열한다(글롭 금지: deep_UP* 가 deep_UP90 까지 잡는다).
DEEP_FILES = {
    "UP90": ["deep_UP90.npz"],
    "UP": ["deep_UP.npz"],
    "KR": ["deep_KR.npz"],
    "US": [f"deep_US_{c}.npz" for c in "abcdef"],
}
DET_FILES = {
    "UP90": ["det_UP90.npz"],
    "UP": ["det_UP.npz"],
    "KR": ["det_KR.npz"],
    "US": [f"det_US_{c}.npz" for c in "abcdef"],
}
COST = {"UP90": 0.1999, "UP": 0.1999, "UPL": 0.1999, "KR": 0.2999, "US": 0.1999}


def load_exact(files):
    parts = [np.load(os.path.join(OUT, f)) for f in files]
    keys = sorted(set().union(*[set(p.files) for p in parts]))
    d = {}
    for k in keys:
        vals = [p[k] for p in parts if k in p.files]
        d[k] = np.concatenate([np.asarray(v) for v in vals])
    return d


def load_glob(tag, mkt):
    """원 p101_analyze.load() 와 동일한 글롭 로더(오염 재현용)."""
    fs = sorted(glob.glob(os.path.join(OUT, f"{tag}_{mkt}*.npz")))
    parts = [np.load(f) for f in fs]
    keys = sorted(set().union(*[set(p.files) for p in parts]))
    d = {}
    for k in keys:
        vals = [p[k] for p in parts if k in p.files]
        try:
            d[k] = np.concatenate(vals)
        except Exception:
            d[k] = np.concatenate([v.astype(np.float64) for v in vals])
    return d, [os.path.basename(f) for f in fs]


def day2date(d):
    return (EPOCH + dt.timedelta(days=int(d))).isoformat()


def cal2str(cal):
    cal = int(cal)
    return (EPOCH + dt.timedelta(days=cal // 1440, minutes=cal % 1440)).strftime("%Y-%m-%d %H:%M")


def dayboot(day, x, n=3000, seed=11):
    x = np.asarray(x, np.float64)
    ok = np.isfinite(x)
    x, day = x[ok], np.asarray(day)[ok]
    if len(x) < 10:
        return dict(n=int(len(x)), mean=None, ci=None)
    u, inv = np.unique(day, return_inverse=True)
    sums = np.bincount(inv, weights=x)
    cnt = np.bincount(inv)
    rng = np.random.default_rng(seed)
    m = np.empty(n)
    for i in range(n):
        pick = rng.integers(0, len(u), len(u))
        m[i] = sums[pick].sum() / max(cnt[pick].sum(), 1)
    return dict(n=int(len(x)), mean=float(x.mean()),
                ci=[float(np.percentile(m, 2.5)), float(np.percentile(m, 97.5))],
                median=float(np.median(x)), win=float((x > 0).mean()), days=int(len(u)),
                pf=float(x[x > 0].sum() / max(-x[x < 0].sum(), 1e-9)))


class Grid:
    """필요한 종목 열만 메모리에 올리는 읽기 전용 격자 뷰."""

    def __init__(self, mkt, need_syms=None):
        self.mkt = mkt
        f = np.load(os.path.join(P100, f"grid_{mkt}.npz"))
        self.syms = [str(s) for s in f["symbols"]]
        self.nslot = int(f["nslot"])
        self.t0 = int(f["t0"])
        days = np.asarray(f["days"], np.int64)
        T = int(np.asarray(f["close"]).shape[0]) if need_syms is None else None
        rep = np.repeat(days, self.nslot)
        tod = np.tile(np.arange(self.nslot, dtype=np.int64), len(days)) + self.t0
        self.cal = (rep * 1440 + tod).astype(np.int64)
        self.days = days
        self.cost = COST[mkt]
        if need_syms is None:
            need = set(self.syms)
        else:
            need = set(self.syms[i] if isinstance(i, (int, np.integer)) else i for i in need_syms)
        cols = [i for i, s in enumerate(self.syms) if s in need]
        self.col_of = {self.syms[i]: j for j, i in enumerate(cols)}
        self.close = np.asarray(f["close"])[:, cols].astype(np.float32)
        self.keep = np.asarray(f["keep"])[:, cols]
        self.high = np.asarray(f["high"])[:, cols].astype(np.float32)
        self.low = np.asarray(f["low"])[:, cols].astype(np.float32)
        f.close()

    def arrays(self, s):
        j = self.col_of[s]
        return dict(close=self.close[:, j].astype(np.float64),
                    high=self.high[:, j].astype(np.float64),
                    low=self.low[:, j].astype(np.float64),
                    keep=self.keep[:, j],
                    cal=self.cal)

    def rows(self, s):
        return np.flatnonzero(self.keep[:, self.col_of[s]])

    def entry_index(self, s, t):
        """t+5분 이후 첫 실제 봉(원 p101 entry_at 과 동일 규칙, 10분 초과는 None)."""
        j = self.col_of[s]
        keep = self.keep[:, j]
        cal = self.cal
        tgt = cal[t] + 5
        k = int(np.searchsorted(cal, tgt, side="left"))
        if k >= len(cal) or not keep[k]:
            k2 = np.flatnonzero(keep[k:k + 6])
            if len(k2) == 0:
                return None
            k = k + int(k2[0])
        if cal[k] - cal[t] > 10:
            return None
        return k

    def exit_clock(self, s, e_idx, minutes):
        """시계 기준: cal[e]+minutes 이하 마지막 실제 봉(원 p101 fixed 정책과 동일)."""
        j = self.col_of[s]
        rows = np.flatnonzero(self.keep[:, j])
        j1 = np.searchsorted(self.cal[rows], self.cal[e_idx] + minutes, side="right")
        if j1 == 0:
            return e_idx, 0
        x = int(rows[j1 - 1])
        return x, int(self.cal[x] - self.cal[e_idx])

    def exit_trademin(self, s, e_idx, minutes):
        """거래분 누적: 진입 이후 실제 봉 minutes 개째(장 마감·휴장은 건너뜀)."""
        j = self.col_of[s]
        rows = np.flatnonzero(self.keep[:, j])
        j0 = np.searchsorted(rows, e_idx, side="right")
        j1 = min(j0 + minutes, len(rows) - 1)
        x = int(rows[j1])
        return x, int(self.cal[x] - self.cal[e_idx])

    def sym_index(self, name):
        return self.col_of.get(name)
