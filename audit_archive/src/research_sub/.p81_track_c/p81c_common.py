#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P81 트랙C 공통 — 데이터 소스·범위·시장 중앙값·특징.

경계
  · 원천 DB는 `mode=ro` + `PRAGMA query_only=ON`만 사용 (쓰기 0).
  · 78차 엔진(`research/.p78_work/p78_common.py`)은 import만.
  · 산출물은 `research/.p81_track_c/` 아래에만.

데이터 소스(제81차 지시서 4항①)
  UP : `research/.p64_long_data/bars` 90일 아카이브 (2026-08-24~11-21)
  KR : `scheduled-actions/🇰🇷…/state/kr_1m.db` (2026-11-10~11-23)
  US : `scheduled-actions/🇺🇸…/state/archive/us_1m_full_20261109_20261124.db`
       ∪ 최신 `state/us_1m.db` (봉 단위 합집합, 아카이브 우선) — 2026-11-10~11-23
"""
from __future__ import annotations

import os
import sqlite3
import sys

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research/.p78_work")
import p78_common as C  # noqa: E402

ROOT = "<WORKSPACE>"
BASE = f"{ROOT}/research/.p81_track_c"
OUT = f"{BASE}/out"

UP_DB = f"{ROOT}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
KR_DB = f"{ROOT}/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db"
US_ARCH = (f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/archive/"
           f"us_1m_full_20261109_20261124.db")
US_LIVE = f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db"

# 2026-11-24 00:40 KST — 이번 라운드 실행 시각으로 고정(재현용).
CUTOFF = 1795448400

COST = {"UP": 0.20, "KR": 0.41, "US": 0.20}
FLOOR = {"UP": 1.0e8, "KR": 5.0e7, "US": 1.0e5}
PRICE_FLOOR = {"UP": 10.0, "KR": 1000.0, "US": 1.0}
OFF = {"UP": 9 * 3600, "KR": 9 * 3600, "US": -5 * 3600}
KEY = {"UP": "market", "KR": "symbol", "US": "symbol"}

SESSIONS = {"KR": (540, 930), "UP": (0, 1440), "US": (570, 960)}
MIN_HIST = C.MIN_HIST
FEATS = C.FEATURE_COLS


def ro(db):
    c = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    c.execute("PRAGMA query_only=ON")
    return c


def _sym_list(db, key):
    conn = ro(db)
    syms = [r[0] for r in conn.execute(
        f"SELECT DISTINCT {key} FROM candles_1m ORDER BY {key}")]
    conn.close()
    return syms


def _load_one(conn, key, sym, kind, cutoff):
    rows = conn.execute(
        f"SELECT ts_utc, open, high, low, close, volume FROM candles_1m WHERE {key}=? ORDER BY ts_utc",
        (sym,)).fetchall()
    if len(rows) < 2:
        return None
    ts = np.fromiter((C.parse_ts(r[0], kind) for r in rows), dtype=np.int64, count=len(rows))
    o = np.array([r[1] for r in rows], dtype=np.float64)
    h = np.array([r[2] for r in rows], dtype=np.float64)
    l = np.array([r[3] for r in rows], dtype=np.float64)
    c = np.array([r[4] for r in rows], dtype=np.float64)
    v = np.array([r[5] for r in rows], dtype=np.float64)
    ts, o, h, l, c, v = C._clean(ts, o, h, l, c, v)
    if ts.size < 2:
        return None
    if cutoff is not None:
        m = ts <= cutoff
        ts, o, h, l, c, v = ts[m], o[m], h[m], l[m], c[m], v[m]
        if ts.size < 2:
            return None
    return ts, o, h, l, c, v


def _merge(primary, extra):
    """봉 단위 합집합(primary 우선). ts 기준 정렬."""
    if primary is None:
        return extra
    if extra is None:
        return primary
    tp, te = primary[0], extra[0]
    have = set(tp.tolist())
    keep = np.array([t not in have for t in te.tolist()], bool)
    if not keep.any():
        return primary
    ts = np.concatenate([tp, te[keep]])
    arrays = [np.concatenate([p, e[keep]]) for p, e in zip(primary[1:], extra[1:])]
    order = np.argsort(ts, kind="stable")
    return (ts[order],) + tuple(a[order] for a in arrays)


def iter_bars(market, shard=None, limit=None):
    """(symbol, dict) 순차 공급. shard=(k,n)."""
    if market == "UP":
        files = sorted(f for f in os.listdir(C.ARCHIVE_DIR) if f.endswith(".parquet"))
        if shard:
            files = [f for i, f in enumerate(files) if i % shard[1] == shard[0]]
        want = set(files)
        k = 0
        for fn, store in C.iter_archive_batches(cutoff=CUTOFF):
            if fn not in want:
                continue
            for s, d in store.items():
                yield s, d
                k += 1
                if limit and k >= limit:
                    return
        return
    if market == "KR":
        conn = ro(KR_DB)
        syms = [r[0] for r in conn.execute("SELECT DISTINCT symbol FROM candles_1m ORDER BY symbol")]
        if shard:
            syms = [s for i, s in enumerate(syms) if i % shard[1] == shard[0]]
        for n, s in enumerate(syms):
            ld = _load_one(conn, "symbol", s, "int", CUTOFF)
            if ld is None:
                continue
            yield s, _prep_market(ld, market)
            if limit and n + 1 >= limit:
                break
        conn.close()
        return
    # US — 아카이브 ∪ 라이브
    ca, cl = ro(US_ARCH), ro(US_LIVE)
    arch = [r[0] for r in ca.execute("SELECT DISTINCT symbol FROM candles_1m")]
    live = [r[0] for r in cl.execute("SELECT DISTINCT symbol FROM candles_1m")]
    syms = sorted(set(arch) | set(live))
    if shard:
        syms = [s for i, s in enumerate(syms) if i % shard[1] == shard[0]]
    for n, s in enumerate(syms):
        a = _load_one(ca, "symbol", s, "int", CUTOFF)
        b = _load_one(cl, "symbol", s, "int", CUTOFF)
        ld = _merge(a, b)
        if ld is None:
            continue
        yield s, _prep_market(ld, market)
        if limit and n + 1 >= limit:
            break
    ca.close()
    cl.close()


def _prep_market(ld, market):
    ts, o, h, l, c, v = ld
    a, b = SESSIONS[market]
    mins = ((ts + OFF[market]) // 60 % 1440).astype(np.int32)
    m = (mins >= a) & (mins < b)
    if m.sum() < MIN_HIST + 2:
        return None
    ts, o, h, l, c, v, mins = ts[m], o[m], h[m], l[m], c[m], v[m], mins[m]
    days = ((ts + OFF[market]) // 86400).astype(np.int32)
    return dict(ts=ts, o=o, h=h, l=l, c=c, v=v, tv=c * v, mins=mins, days=days)


def day_str(market, dayidx):
    from datetime import datetime, timezone
    return datetime.fromtimestamp(int(dayidx) * 86400, timezone.utc).strftime("%Y-%m-%d")


def market_index(market):
    """시장 중앙값(as-of, 1분 격자) — 78차 P0-A 방식 그대로."""
    t0, t1 = None, None
    day_last = {}
    for s, d in iter_bars(market):
        if d is None:
            continue
        lo, hi = int(d["ts"][0]), int(d["ts"][-1])
        t0 = lo if t0 is None else min(t0, lo)
        t1 = hi if t1 is None else max(t1, hi)
        for dy, t in zip(d["days"], d["ts"]):
            dy = int(dy); t = int(t)
            if t > day_last.get(dy, 0):
                day_last[dy] = t
    n_min = (t1 - t0) // 60 + 2
    col = 0
    mat = None
    for s, d in iter_bars(market):
        if d is None:
            continue
        ts, c = d["ts"], d["c"]
        j = np.searchsorted(ts, ts - 1800, side="right") - 1
        ok = j >= 0
        jj = np.where(ok, j, 0)
        stale = np.where(ok, ts - ts[jj], 10 ** 9) > 1800 + 300
        good = ok & (~stale)
        r = np.full(ts.size, np.nan, dtype=np.float32)
        r[good] = ((c[good] / c[jj[good]] - 1.0) * 100.0).astype(np.float32)
        if mat is None:
            mat = np.full((n_min, 512), np.nan, dtype=np.float32)
        while col >= mat.shape[1]:
            newm = np.full((n_min, mat.shape[1] + 256), np.nan, dtype=np.float32)
            newm[:, :mat.shape[1]] = mat
            del mat
            mat = newm
        gi = np.clip((ts - t0) // 60, 0, n_min - 1).astype(np.int64)
        mat[gi[good], col] = r[good]
        col += 1
    mat = mat[:, :col]
    S = np.sort(mat, axis=1)
    cnt = np.isfinite(mat).sum(axis=1)
    med = np.full(n_min, np.nan, dtype=np.float32)
    okc = cnt >= 20
    mid = cnt[okc] // 2
    med[okc] = S[okc, mid]
    del S, mat
    sess = {}
    if market != "UP":
        end_min = SESSIONS[market][1]
        for dy, t in day_last.items():
            nom = dy * 86400 + end_min * 60 - OFF[market]
            sess[dy] = min(nom, t + 60)
    return dict(t0=int(t0), n_min=int(n_min), med=med, nsym=int(col), sess=sess, day_last=day_last)


def load_index(market):
    z = np.load(f"{OUT}/mktidx_{market}.npz", allow_pickle=True)
    return dict(t0=int(z["t0"]), n_min=int(z["n_min"]), med=z["med"],
                nsym=int(z["nsym"]), sess=z["sess"].item())


def save_index(market, mi):
    os.makedirs(OUT, exist_ok=True)
    np.savez(f"{OUT}/mktidx_{market}.npz", t0=mi["t0"], n_min=mi["n_min"], med=mi["med"],
             nsym=mi["nsym"], sess=np.array(mi["sess"], dtype=object))
