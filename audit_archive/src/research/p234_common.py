#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P2·P3·P4 공통 데이터 로더 (2026-12-02).

업비트 1분봉·수신시각(bar_receipts)·P108 원장·15초 호가 원본을 **읽기 전용(mode=ro)** 으로만 읽는다.
실거래·주문 잠금·기존 전략 임계값은 건드리지 않는다.
"""
from __future__ import annotations

import json
import os
import sqlite3
import sys
import time

import numpy as np
import pandas as pd

WS = "/workspace"
RESEARCH = os.path.join(WS, "research")
sys.path.insert(0, RESEARCH)

import safe_ro  # noqa: E402

DB = {
    "upbit_1m": "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db",
    "upbit_micro": "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_micro.db",
    "upbit_ob_hf": "scheduled-actions/⚡-업비트-호가-고빈도-수집/state/upbit_ob_hf.db",
    "rec_live": "scheduled-actions/🚀-실시간-추천-발송-연결/state/rec_live.db",
    "p108_engine": "scheduled-actions/🔬-자가발전-패턴-연구/state/p108_engine.db",
}
STAGE = os.path.join(RESEARCH, ".p234")
os.makedirs(STAGE, exist_ok=True)


def log(msg):
    print("[%s] %s" % (time.strftime("%H:%M:%S"), msg), flush=True)


def ro(key):
    conn, info = safe_ro.open_ro(str(os.path.join(WS, DB[key])), prefer_replica=False, timeout=10.0)
    conn.execute("PRAGMA query_only=ON")
    return conn, info


# ── 1분봉
def load_bars(conn=None, since=None):
    """market → dict(t,o,h,l,c,v,tv) (초 단위 epoch, 정렬)."""
    own = conn is None
    if own:
        conn, _ = ro("upbit_1m")
    q = ("select market, cast(strftime('%s', ts_utc) as integer) t, open, high, low, close, volume, trade_price "
         "from candles_1m")
    params = ()
    if since is not None:
        q += " where ts_utc >= datetime(?, 'unixepoch')"
        params = (int(since),)
    q += " order by market, ts_utc"
    rows = conn.execute(q, params).fetchall()
    if own:
        conn.close()
    df = pd.DataFrame(rows, columns=["market", "t", "o", "h", "l", "c", "v", "tv"])
    for col in ("o", "h", "l", "c", "v", "tv"):
        df[col] = df[col].astype(float)
    df["t"] = df["t"].astype(np.int64)
    out = {}
    for mk, g in df.groupby("market", sort=False):
        out[mk] = {k: g[k].values for k in ("t", "o", "h", "l", "c", "v", "tv")}
    return out, {"rows": int(len(df)), "markets": len(out),
                 "first": int(df.t.min()) if len(df) else None, "last": int(df.t.max()) if len(df) else None}


def load_receipts(conn=None):
    """market → (bar_ts[], received_at[]) 정렬 배열."""
    own = conn is None
    if own:
        conn, _ = ro("upbit_1m")
    rows = conn.execute("select market, bar_ts, received_at from bar_receipts order by market, bar_ts").fetchall()
    if own:
        conn.close()
    df = pd.DataFrame(rows, columns=["market", "bar_ts", "received_at"])
    out = {}
    for mk, g in df.groupby("market", sort=False):
        out[mk] = (g.bar_ts.values.astype(np.int64), g.received_at.values.astype(np.int64))
    return out, {"rows": int(len(df)), "markets": len(out)}


def delay_for(receipts, market, bar_ts):
    """(market, bar_ts) → 수신 지연(초). 없으면 None."""
    r = receipts.get(market)
    if r is None:
        return None
    ts, rc = r
    i = np.searchsorted(ts, bar_ts)
    if i < len(ts) and ts[i] == bar_ts:
        return float(rc[i] - (bar_ts + 60))
    return None


# ── 진입·청산 재계산 (봉만 사용)
def _exit_bar(t, e_idx, hold_min=120):
    """진입봉 e_idx 에서 hold_min 뒤 봉 인덱스(±10분 허용, 없으면 마지막 관측)."""
    target = t[e_idx] + hold_min * 60
    j = int(np.searchsorted(t, target, "left"))
    if j >= len(t):
        return None
    if t[j] - target > 600:
        j = int(np.searchsorted(t, target, "right")) - 1
        if j <= e_idx:
            return None
        if target - t[j] > 600:
            return None
    return j


def trade_from_bars(bars, market, bar_ts, spec_tp, delay=None, timing="receive",
                    hold_min=120, entry_tol_s=180):
    """신호봉 bar_ts(봉 마감 t+60) → 진입 → TP/시간청산 그로스(%).

    timing='receive': 판단 = bar_ts+60+delay(실수신), 진입 = 그 뒤 첫 봉 시가(3분 이내)
    timing='fixed2' : 판단 = bar_ts+60, 진입 = 2분 뒤 봉 시가(= bar_ts+180)
    """
    b = bars.get(market)
    if b is None:
        return None
    t, o, h, l, c = b["t"], b["o"], b["h"], b["l"], b["c"]
    if timing == "receive":
        d = delay if delay is not None else 158.4
        t_entry_min = bar_ts + 60 + d
    else:
        t_entry_min = bar_ts + 180
    e = int(np.searchsorted(t, t_entry_min, "left"))
    if e >= len(t):
        return None
    if t[e] - t_entry_min > entry_tol_s:
        return None
    entry = float(o[e])
    if not np.isfinite(entry) or entry <= 0:
        return None
    j = _exit_bar(t, e, hold_min)
    if j is None or j <= e:
        return None
    hi = float(np.nanmax(h[e:j + 1]))
    tp_px = entry * (1.0 + spec_tp / 100.0)
    if hi >= tp_px:
        gross = spec_tp
        hit = 1
        # 도달 봉 인덱스(첫 고가 ≥ tp)
        k = e + int(np.argmax(h[e:j + 1] >= tp_px))
        exit_ts = int(t[k])
    else:
        gross = (float(c[j]) / entry - 1.0) * 100.0
        hit = 0
        exit_ts = int(t[j])
    return dict(gross=round(gross, 4), entry=entry, entry_ts=int(t[e]), exit_ts=exit_ts, hit=hit,
                bars=int(j - e + 1))


def _range_extreme(arr, lo, hi, is_max=True, fill=0.0):
    """구간 [lo, hi] 최대/최소 (스파스 테이블, O(n log n) 구축 + O(1) 질의)."""
    a = np.asarray(arr, dtype=np.float64)
    n = len(a)
    if n == 0 or len(lo) == 0:
        return np.zeros(0)
    sign = 1.0 if is_max else -1.0
    v = a * sign
    K = int(np.floor(np.log2(max(n, 2)))) + 1
    sp = np.empty((K, n), dtype=np.float64)
    sp[0] = v
    for k in range(1, K):
        step = 1 << (k - 1)
        span = n - (1 << k) + 1
        if span > 0:
            sp[k, :span] = np.maximum(sp[k - 1, :span], sp[k - 1, step:step + span])
        sp[k, max(span, 0):] = sp[k - 1, max(span, 0):]
    lo = np.asarray(lo, dtype=np.int64)
    hi = np.asarray(hi, dtype=np.int64)
    ln = np.maximum(hi - lo + 1, 1)
    kk = (np.floor(np.log2(ln))).astype(np.int64)
    hi2 = np.maximum(hi - (1 << kk) + 1, 0)
    res = np.maximum(sp[kk, np.clip(lo, 0, n - 1)], sp[kk, np.clip(hi2, 0, n - 1)])
    return res * sign


def forward_receipt_block(t, o, h, l, c, delays, horizons=(5, 15, 30, 60, 120),
                          hold_tol_s=600, entry_tol_s=180):
    """수신시각 기반 라벨: 판단 t+60+delay → 그 뒤 첫 봉 시가 진입."""
    n = len(t)
    ent = np.searchsorted(t, t + 60 + delays, "left")
    ok_e = ent < n
    ent_c = np.minimum(ent, n - 1)
    ok_e &= (t[ent_c] - (t + 60 + delays)) <= entry_tol_s
    entry = np.where(ok_e, o[ent_c], np.nan)
    out = {"entry_px": entry, "entry_ok": ok_e.astype(np.int8)}
    for hh in horizons:
        xi = np.searchsorted(t, t[ent_c] + hh * 60, "left")
        ok = ok_e & (xi < n)
        xi_c = np.minimum(xi, n - 1)
        span = t[xi_c] - t[ent_c]
        nb = xi_c - ent_c
        ok &= (span <= hh * 60 + hold_tol_s) & (nb >= max(3, int(hh * 0.5)))
        out["fwd_ret%d" % hh] = np.where(ok, (c[xi_c] / np.maximum(entry, 1e-12) - 1.0) * 100.0, np.nan)
        fmax = np.full(n, np.nan)
        fmin = np.full(n, np.nan)
        idx = np.where(ok)[0]
        if len(idx):
            e = ent_c[idx]
            x = xi_c[idx]
            fmax[idx] = (_range_extreme(h, e, x, True) / entry[idx] - 1.0) * 100.0
            fmin[idx] = (_range_extreme(l, e, x, False) / entry[idx] - 1.0) * 100.0
        out["fmax%d" % hh] = fmax
        out["fmin%d" % hh] = fmin
        out["lsig%d" % hh] = ok.astype(np.int8)
    return out


# ── 통계
def day_bootstrap_ci(day, values, B=2000, seed=20261202):
    v = np.asarray(values, float)
    d = np.asarray(day)
    ok = np.isfinite(v)
    v, d = v[ok], d[ok]
    if len(v) < 5:
        return (None, None)
    uniq = np.unique(d)
    if len(uniq) < 2:
        return (None, None)
    rng = np.random.default_rng(seed)
    idx = [np.where(d == u)[0] for u in uniq]
    k = len(uniq)
    means = np.empty(B)
    for b in range(B):
        pick = rng.integers(0, k, k)
        sel = np.concatenate([idx[j] for j in pick])
        means[b] = v[sel].mean()
    return (float(np.percentile(means, 2.5)), float(np.percentile(means, 97.5)))


def cluster_bootstrap_ci(cluster, values, B=2000, seed=20261202):
    """클러스터(에피소드·날짜) 단위 재표집 CI — 겹치는 보유의 표본 부풀림을 제거."""
    v = np.asarray(values, float)
    g = np.asarray(cluster)
    ok = np.isfinite(v)
    v, g = v[ok], g[ok]
    if len(v) < 5:
        return (None, None)
    uniq = np.unique(g)
    if len(uniq) < 2:
        return (None, None)
    rng = np.random.default_rng(seed)
    idx = [np.where(g == u)[0] for u in uniq]
    k = len(uniq)
    means = np.empty(B)
    for b in range(B):
        pick = rng.integers(0, k, k)
        sel = np.concatenate([idx[j] for j in pick])
        means[b] = v[sel].mean()
    return (float(np.percentile(means, 2.5)), float(np.percentile(means, 97.5)))


def sign_flip_p(day, values, one_sided=True):
    """일 평균의 부호 반전 검정(정확 분포) — 3일이면 최소 p=0.125."""
    v = np.asarray(values, float)
    d = np.asarray(day)
    ok = np.isfinite(v)
    v, d = v[ok], d[ok]
    if len(v) == 0:
        return None, None
    df = pd.DataFrame({"d": d, "v": v}).groupby("d").v.agg(["mean", "size"])
    means = df["mean"].values
    sizes = df["size"].values
    k = len(means)
    if k < 2:
        return None, k
    obs = float(np.average(means, weights=sizes))
    cnt = 0
    tot = 0
    for mask in range(2 ** k):
        signs = np.array([1 if (mask >> i) & 1 else -1 for i in range(k)])
        val = float(np.average(means * signs, weights=sizes))
        tot += 1
        if one_sided:
            if val >= obs - 1e-12:
                cnt += 1
        else:
            if abs(val) >= abs(obs) - 1e-12:
                cnt += 1
    return cnt / tot, k


def episodes(trades):
    """같은 종목의 겹치는 보유(120분)를 1건으로 묶는다 → episode id."""
    df = trades.sort_values(["symbol", "bar_ts"]).copy()
    eid = np.zeros(len(df), dtype=int)
    cur, last_end, n = -1, -10 ** 12, -1
    for i, (sym, ts) in enumerate(zip(df.symbol.values, df.bar_ts.values)):
        if sym != cur or ts > last_end:
            n += 1
            cur = sym
            last_end = ts + 7200
        eid[i] = n
    df["episode"] = eid
    return df


def design_effect(day, values):
    """일 내 상관을 반영한 설계효과·유효표본수(1원 배치 ANOVA ICC)."""
    v = np.asarray(values, float)
    d = np.asarray(day)
    ok = np.isfinite(v)
    v, d = v[ok], d[ok]
    if len(np.unique(d)) < 2:
        return None, None, None
    df = pd.DataFrame({"d": d, "v": v})
    g = df.groupby("d").v
    n_i = g.size().values.astype(float)
    m_i = g.mean().values
    k = len(n_i)
    n = n_i.sum()
    grand = v.mean()
    ssb = float((n_i * (m_i - grand) ** 2).sum())
    ssw = float(((df.v - df.groupby("d").v.transform("mean")) ** 2).sum())
    msb = ssb / max(k - 1, 1)
    msw = ssw / max(n - k, 1)
    m0 = (n - (n_i ** 2).sum() / n) / max(k - 1, 1)
    icc = (msb - msw) / max(msb + (m0 - 1) * msw, 1e-12)
    icc = float(max(0.0, min(1.0, icc)))
    m_bar = n / k
    deff = 1.0 + (m_bar - 1) * icc
    return icc, deff, n / deff


def bh_fdr(pvals, q=0.05):
    p = np.asarray([1.0 if v is None else v for v in pvals], float)
    n = len(p)
    order = np.argsort(p)
    ranked = p[order]
    thr = q * (np.arange(1, n + 1) / n)
    passed = ranked <= thr
    k = int(np.max(np.where(passed)[0]) + 1) if passed.any() else 0
    out = np.zeros(n, bool)
    if k:
        out[order[:k]] = True
    return out


def first_cross(h, e, x, px):
    """각 행의 구간 [e,x] 안에서 h >= px 를 처음 만족하는 인덱스(없으면 -1).

    구간 최대값 질의가 단조이므로 이진탐색을 벡터화해 O(log n)에 푼다(160k 행도 수 초).
    """
    e = np.asarray(e, np.int64)
    x = np.asarray(x, np.int64)
    px = np.asarray(px, float)
    res = np.full(len(e), -1, np.int64)
    lo, hi = e.copy(), x.copy()
    active = (lo <= hi) & np.isfinite(px)
    for _ in range(40):
        if not active.any():
            break
        mid = (lo + hi) // 2
        m = np.zeros(len(e), bool)
        idx = np.where(active)[0]
        mm = _range_extreme(h, e[idx], mid[idx], True) >= px[idx]
        m[idx[mm]] = True
        res[m] = mid[m]
        hi = np.where(m, mid - 1, hi)
        lo = np.where(m, lo, mid + 1)
        active = active & (lo <= hi)
    return res


def jwrite(path, obj):
    with open(path, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1, default=_jd)
    return path


def _jd(o):
    if isinstance(o, (np.integer,)):
        return int(o)
    if isinstance(o, (np.floating,)):
        return float(o)
    if isinstance(o, (np.ndarray,)):
        return o.tolist()
    if isinstance(o, (pd.Timestamp,)):
        return str(o)
    return str(o)
