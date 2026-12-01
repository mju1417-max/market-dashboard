#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""트랙3 공통 — 읽기전용 원천 접속·시각 유틸. 모든 SQLite 접속은 mode=ro + query_only=ON."""
from __future__ import annotations

import os
import sqlite3
from datetime import datetime, timedelta, timezone

import numpy as np

ROOT = "<WORKSPACE>"
KST = timezone(timedelta(hours=9))
BASE = f"{ROOT}/research/.evo_20261124_track3"
OUT = f"{BASE}/out"
os.makedirs(OUT, exist_ok=True)

KR_DB = f"{ROOT}/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db"
US_DB = f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db"
US_ARC = (f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/archive/"
          "us_1m_full_20261109_20261124.db")

US_ET_OFF = -5 * 3600          # EST (겨울) — DB의 US 봉은 ET 기준 09:30 개장을 쓴다
KR_OFF = 9 * 3600


def ro(path):
    con = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=30)
    con.execute("PRAGMA query_only=ON")
    # /tmp 가 128MB tmpfs 라 그룹화 임시파일이 디스크 풀로 실패한다 → 메모리 정렬 강제
    con.execute("PRAGMA temp_store=MEMORY")
    con.execute("PRAGMA cache_size=-40000")
    return con


def kst_str(ts):
    return datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%d %H:%M:%S")


def load_symbol(con, sym, offset):
    """(ts(int, UTC sec), o,h,l,c,v, mins, days) — 오름차순 정렬·유효봉만."""
    rows = con.execute(
        "SELECT ts_utc, open, high, low, close, volume FROM candles_1m "
        "WHERE symbol=? ORDER BY ts_utc", (sym,)).fetchall()
    if len(rows) < 2:
        return None
    a = np.array(rows, dtype=np.float64)
    ts = a[:, 0].astype(np.int64)
    o, h, l, c, v = a[:, 1], a[:, 2], a[:, 3], a[:, 4], a[:, 5]
    ok = (c > 0) & (o > 0) & (h > 0) & (l > 0) & np.isfinite(c)
    ts, o, h, l, c, v = ts[ok], o[ok], h[ok], l[ok], c[ok], v[ok]
    mins = (((ts + offset) // 60) % 1440).astype(np.int32)
    days = ((ts + offset) // 86400).astype(np.int32)
    return ts, o, h, l, c, v, mins, days


def day_str(dayidx, offset):
    return datetime.fromtimestamp(int(dayidx) * 86400 - offset, timezone.utc).strftime("%Y-%m-%d")


# ── 통계 유틸
def day_bootstrap_ci(vals, days, n_boot=2000, seed=7):
    """일 단위 클러스터 부트스트랩(같은 날 신호는 상관 → 일을 재표집)."""
    vals = np.asarray(vals, float)
    days = np.asarray(days)
    ud = np.unique(days)
    if vals.size == 0 or ud.size < 2:
        return None, None
    rng = np.random.default_rng(seed)
    idx_by_day = [np.flatnonzero(days == d) for d in ud]
    means = np.empty(n_boot)
    for b in range(n_boot):
        pick = rng.integers(0, ud.size, ud.size)
        sel = np.concatenate([idx_by_day[p] for p in pick])
        means[b] = np.nanmean(vals[sel])
    return float(np.percentile(means, 2.5)), float(np.percentile(means, 97.5))


def mean_ci(vals):
    """단순 평균의 95% CI(정규근사) — 표본 독립 가정, 참고용."""
    v = np.asarray(vals, float)
    v = v[np.isfinite(v)]
    if v.size < 2:
        return None
    se = v.std(ddof=1) / np.sqrt(v.size)
    return float(v.mean() - 1.96 * se), float(v.mean() + 1.96 * se)


def describe(vals):
    v = np.asarray(vals, float)
    v = v[np.isfinite(v)]
    if v.size == 0:
        return dict(n=0)
    return dict(n=int(v.size), mean=round(float(v.mean()), 4), median=round(float(np.median(v)), 4),
                sd=round(float(v.std(ddof=1)), 4) if v.size > 1 else None,
                win=round(float((v > 0).mean()), 4),
                p5=round(float(np.percentile(v, 5)), 4), p95=round(float(np.percentile(v, 95)), 4),
                min=round(float(v.min()), 4), max=round(float(v.max()), 4))
