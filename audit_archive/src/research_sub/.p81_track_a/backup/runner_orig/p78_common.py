#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P78 공통 엔진 — 제78차 P0-A/B/C/D 인과수정 반영 로더·특징·라벨.

경계
  · 모든 SQLite 접속은 `mode=ro` + `PRAGMA query_only=ON`. 쓰기 없음.
  · 산출물은 `research/.p78_work/` 아래에만 생성.
  · 운영 파일(production_connected.py 등)·예약·실거래·예산 변경 없음.

수정 요약
  P0-A `market_index(mode="asof")`: 신호봉이 **가용**해지는 시각(봉 시작+60초)에
       이미 완결된 봉만으로 시장 중앙값을 계산한다. 같은 30분 버킷의 뒷봉을 쓰지 않는다.
       (구버전 재현은 mode="leaky" — 버킷 마지막 종가를 앞봉에 배정하던 P77 방식.)
  P0-B `labels()/exits()`: 라벨 구간은 봉 인덱스가 아니라 **초 단위 시각**
       (entry_ts, entry_ts+H*60] 이고, 창 안에서 완결된 봉만 관측값으로 쓴다.
       결측/미완결/세션종료/미도래를 NO_DATA·CENSORED·NOT_MATURED로 분리 기록한다.
       진입은 '신호봉 다음 관측봉 시가'이며 실제 진입 지연(초)과 경과시간을 기록한다.
  P0-C `features()`: 특징 히스토리를 **거래일 단위로 리셋하지 않는다**. 직전 세션의
       과거 봉을 그대로 이어 쓰고(과거만), 최소 이력(MIN_HIST봉)도 연속 기준이다.
       (구버전 재현은 hist_mode="perday" — 일별 240봉 리셋 + 블록 종료 60봉 조건.)
  P0-D 상태: HISTORICAL_EVALUATED(과거 분할) / SHADOW_REGISTERED / FORWARD_RUNNING /
       FORWARD_SETTLING / FORWARD_EVALUATED / IMPROVEMENT_VALIDATED / REJECTED.
       과거 OOS는 HISTORICAL_OOS_CANDIDATE 로만 표기하고 LIVE_FORWARD 로 오칭하지 않는다.
"""
from __future__ import annotations

import os
import sqlite3
from datetime import datetime, timezone, timedelta

import numpy as np

ROOT = "<WORKSPACE>"
ARCHIVE_DIR = f"{ROOT}/research/.p64_long_data/bars"

KST = timezone(timedelta(hours=9))

# 모든 실시간 DB 스캔의 공통 데이터 컷오프(초). P77 실행(2026-11-23 20:46~20:57 KST)
# 이전 시점으로 고정해 구/신버전 A/B가 **동일 데이터**를 쓰게 한다.
CUTOFF_TS = int(datetime(2026, 11, 23, 11, 30, tzinfo=timezone.utc).timestamp())

MARKETS = {
    "UP": dict(db=f"{ROOT}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db",
               key="market", ts_kind="text", offset=9 * 3600,
               price_floor=10.0, turnover_floor=1.0e8, cost=0.0020,
               cost_note="업비트 왕복 0.05%×2 + 슬리피지 0.10%"),
    "KR": dict(db=f"{ROOT}/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db",
               key="symbol", ts_kind="int", offset=9 * 3600,
               price_floor=1000.0, turnover_floor=5.0e7, cost=0.0041,
               cost_note="한국 왕복 수수료 0.03% + 거래세 0.23% + 슬리피지 0.15%"),
    "US": dict(db=f"{ROOT}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db",
               key="symbol", ts_kind="int", offset=-5 * 3600,
               price_floor=1.0, turnover_floor=1.0e5, cost=0.0020,
               cost_note="미국 왕복 수수료 0.02% + 슬리피지 0.18%"),
}

SESSIONS = {
    "KR": {"full": (540, 930)},        # 09:00-15:30 KST
    "UP": {"full": (0, 1440)},         # 24시간
    "US": {"regular": (570, 960),      # 09:30-16:00 ET
           "pre": (240, 570),
           "extended": (240, 960)},
}

MIN_HIST = 240          # 최소 특징 이력(봉) — 연속 히스토리 기준
HORIZONS = [5, 15, 30, 60, 120]
TARGETS = [1.0, 2.0, 3.0, 5.0]
RACE_TP = 2.0           # 최초 +2% 도달
RACE_SL = 1.5           # 최초 -1.5% 역행
COST_STRESS = {"base": None, "conservative": 1.00, "kr_base": 0.41, "up_us_base": 0.20}

STATUSES = ["NO_DATA", "CENSORED", "NOT_MATURED", "OK", "SPARSE"]


# ─────────────────────────────────────────────────────────────── 접속/로더
def ro(db):
    c = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    c.execute("PRAGMA query_only=ON")
    return c


def parse_ts(v, kind):
    if kind == "int":
        return int(v)
    s = str(v)[:19].replace(" ", "T")
    return int(datetime.strptime(s, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp())


def _clean(ts, o, h, l, c, v):
    ok = (c > 0) & np.isfinite(c) & (h > 0) & (l > 0) & (o > 0) & (ts > 0)
    ts, o, h, l, c, v = ts[ok], o[ok], h[ok], l[ok], c[ok], v[ok]
    order = np.argsort(ts, kind="stable")
    return ts[order], o[order], h[order], l[order], c[order], v[order]


def load_symbol_sqlite(conn, key, sym, kind, cutoff=None):
    rows = conn.execute(
        f"SELECT ts_utc, open, high, low, close, volume FROM candles_1m WHERE {key}=? ORDER BY ts_utc",
        (sym,)).fetchall()
    if len(rows) < 2:
        return None
    ts = np.fromiter((parse_ts(r[0], kind) for r in rows), dtype=np.int64, count=len(rows))
    o = np.array([r[1] for r in rows], dtype=np.float64)
    h = np.array([r[2] for r in rows], dtype=np.float64)
    l = np.array([r[3] for r in rows], dtype=np.float64)
    c = np.array([r[4] for r in rows], dtype=np.float64)
    v = np.array([r[5] for r in rows], dtype=np.float64)
    ts, o, h, l, c, v = _clean(ts, o, h, l, c, v)
    if ts.size < 2:
        return None
    if cutoff is not None:
        m = ts <= cutoff
        ts, o, h, l, c, v = ts[m], o[m], h[m], l[m], c[m], v[m]
        if ts.size < 2:
            return None
    return ts, o, h, l, c, v


def minute_of_day(ts, market):
    return ((ts + MARKETS[market]["offset"]) // 60 % 1440).astype(np.int32)


def day_index(ts, market):
    return ((ts + MARKETS[market]["offset"]) // 86400).astype(np.int32)


def day_str(dayidx, market):
    off = MARKETS[market]["offset"]
    return datetime.fromtimestamp(int(dayidx) * 86400 - off, timezone.utc).strftime("%Y-%m-%d")


def session_mask(ts, market, mode):
    a, b = SESSIONS[market][mode]
    mins = minute_of_day(ts, market)
    return (mins >= a) & (mins < b), mins


def load_store(market, mode, cutoff=CUTOFF_TS, source="db", min_bars=None):
    """{sym: dict(ts,o,h,l,c,v,mins,days)} — 세션·컷오프 필터 적용."""
    cfg = MARKETS[market]
    min_bars = MIN_HIST + 2 if min_bars is None else min_bars
    store = {}
    if source == "db":
        conn = ro(cfg["db"])
        syms = [r[0] for r in conn.execute(
            f"SELECT DISTINCT {cfg['key']} FROM candles_1m ORDER BY {cfg['key']}")]
        for s in syms:
            ld = load_symbol_sqlite(conn, cfg["key"], s, cfg["ts_kind"], cutoff)
            if ld is None:
                continue
            ts, o, h, l, c, v = ld
            m, mins = session_mask(ts, market, mode)
            if m.sum() < min_bars:
                continue
            store[s] = dict(ts=ts[m], o=o[m], h=h[m], l=l[m], c=c[m], v=v[m],
                            mins=mins[m], days=day_index(ts[m], market))
        conn.close()
        return store
    raise ValueError(source)


def iter_archive_batches(batch=25, mode="full", cutoff=None):
    """UP 90일 아카이브(.p64_long_data)를 종목 묶음으로 순차 공급. 25종목/파일."""
    import polars as pl
    files = sorted(f for f in os.listdir(ARCHIVE_DIR) if f.endswith(".parquet"))
    for fn in files:
        d = pl.read_parquet(f"{ARCHIVE_DIR}/{fn}")
        if cutoff is not None:
            d = d.filter(pl.col("ts") <= cutoff)
        out = {}
        for (mk,), g in d.sort("ts").group_by(["market"], maintain_order=True):
            ts = g["ts"].to_numpy().astype(np.int64)
            o = g["open"].to_numpy().astype(np.float64)
            h = g["high"].to_numpy().astype(np.float64)
            l = g["low"].to_numpy().astype(np.float64)
            c = g["close"].to_numpy().astype(np.float64)
            tv = g["acc_trade_price"].to_numpy().astype(np.float64)
            vol = g["acc_trade_volume"].to_numpy().astype(np.float64)
            ts, o, h, l, c, tv = _clean(ts, o, h, l, c, tv)
            if ts.size < MIN_HIST + 2:
                continue
            # UP 24시간 → 세션 필터 없음. 거래량은 acc_trade_volume, 거래대금은 acc_trade_price.
            out[mk] = dict(ts=ts, o=o, h=h, l=l, c=c, v=vol[:ts.size] if vol.size >= ts.size else np.ones_like(c),
                           tv=tv, mins=minute_of_day(ts, "UP"), days=day_index(ts, "UP"))
        if out:
            yield fn, out


# ─────────────────────────────────────────────────────────────── 시장 중앙값(P0-A)
def _asof_idx(ts, target):
    """각 봉 시점 ts[i] 에 대해 'ts[i]-target' 이하 마지막 봉 인덱스(없으면 -1)."""
    return np.searchsorted(ts, ts - target, side="right") - 1


def _grouped_median(keys, vals, min_count=10):
    """keys로 묶은 vals의 중앙값. keys/vals 정렬 후 그룹 경계에서 계산."""
    ok = np.isfinite(vals)
    keys, vals = keys[ok], vals[ok].astype(np.float64)
    if keys.size == 0:
        return np.zeros(0, np.int64), np.zeros(0, np.float64), np.zeros(0, np.int32)
    order = np.argsort(keys, kind="stable")
    k, v = keys[order], vals[order]
    uniq, starts = np.unique(k, return_index=True)
    ends = np.r_[starts[1:], k.size]
    med = np.full(uniq.size, np.nan)
    cnt = np.zeros(uniq.size, np.int32)
    for gi in range(uniq.size):
        a, b = int(starts[gi]), int(ends[gi])
        cnt[gi] = b - a
        if b - a >= min_count:
            med[gi] = np.median(v[a:b])
    return uniq.astype(np.int64), med, cnt


def market_index(store, leaky=False, min_sym=10):
    """시장 중앙값 시계열.

    asof(기본): 각 봉 i의 r30/r60을 **그 봉 시점까지 실제로 존재하는 봉**만으로 계산
      (as-of 검색 + 5분 이내 신선도 요구)하고, 같은 ts 봉들의 중앙값을 시장값으로 쓴다.
      신호 가용시각 = ts+60 이므로 ts 봉은 모두 가용하다 → 미래정보 0.
    leaky: P77 원형. ts//1800 버킷의 **마지막** 종가를 그 버킷 앞쪽 봉에 배정.
    """
    if leaky:
        buckets = {}
        for s, d in store.items():
            b = (d["ts"] // 1800).astype(np.int64)
            cb = {}
            for i in range(len(b)):
                cb[int(b[i])] = float(d["c"][i])
            buckets[s] = cb
        allb = sorted({bb for m in buckets.values() for bb in m})
        pos = {bb: i for i, bb in enumerate(allb)}
        mat = np.full((len(allb), len(buckets)), np.nan, dtype=np.float32)
        for j, s in enumerate(buckets):
            for bb, px in buckets[s].items():
                mat[pos[bb], j] = px
        med30 = np.full(len(allb), np.nan)
        med60 = np.full(len(allb), np.nan)
        for i in range(len(allb)):
            cur = mat[i]
            if i >= 1:
                prev = mat[i - 1]
                okm = np.isfinite(prev) & np.isfinite(cur) & (prev > 0)
                if okm.sum() >= 20:
                    med30[i] = float(np.median(cur[okm] / prev[okm] - 1.0)) * 100.0
            if i >= 2:
                p2 = mat[i - 2]
                okm = np.isfinite(p2) & np.isfinite(cur) & (p2 > 0)
                if okm.sum() >= 20:
                    med60[i] = float(np.median(cur[okm] / p2[okm] - 1.0)) * 100.0
        bts = np.array(allb, dtype=np.int64)
        return dict(mode="leaky", bucket_ts=bts, med30=med30, med60=med60,
                    lookup="bucket", n_buckets=len(allb), median_count=20)

    if not store:
        e = np.zeros(0, np.int64)
        return dict(mode="asof", ts30=e, med30=e.astype(float), cnt30=e.astype(np.int32),
                    ts60=e, med60=e.astype(float), cnt60=e.astype(np.int32), lookup="ts", min_sym=min_sym)
    ks, v30, v60 = [], [], []
    for s, d in store.items():
        ts, c = d["ts"], d["c"]
        for tgt, acc in ((1800, v30), (3600, v60)):
            j = _asof_idx(ts, tgt)
            okj = j >= 0
            jj = np.where(okj, j, 0)
            stale = np.where(okj, ts - ts[jj], 10 ** 9) > tgt + 300   # 5분 이상 결측이면 제외
            good = okj & (~stale)
            r = np.full(ts.size, np.nan)
            r[good] = (c[good] / c[jj[good]] - 1.0) * 100.0
            acc.append((ts, r))
    k30 = np.concatenate([a[0] for a in v30]); r30 = np.concatenate([a[1] for a in v30])
    k60 = np.concatenate([a[0] for a in v60]); r60 = np.concatenate([a[1] for a in v60])
    u30, m30, c30 = _grouped_median(k30, r30, min_sym)
    u60, m60, c60 = _grouped_median(k60, r60, min_sym)
    return dict(mode="asof", ts30=u30, med30=m30, cnt30=c30,
                ts60=u60, med60=m60, cnt60=c60, lookup="ts", min_sym=min_sym)


class MktLookup:
    """시점 → 시장 중앙값 조회(미래정보 없음)."""

    def __init__(self, idx):
        self.idx = idx
        if idx["lookup"] == "bucket":
            self.key = idx["bucket_ts"]
            self.a, self.b = idx["med30"], idx["med60"]
        else:
            self.k30, self.a = idx["ts30"], idx["med30"]
            self.k60, self.b = idx["ts60"], idx["med60"]

    def at(self, ts):
        ts = np.asarray(ts, dtype=np.int64)
        if self.idx["lookup"] == "bucket":
            key = (ts // 1800) * 1800
            j = np.searchsorted(self.key, key)
            j = np.clip(j, 0, len(self.key) - 1)
            okj = self.key[j] == key
            return (np.where(okj, self.a[j], np.nan), np.where(okj, self.b[j], np.nan))
        j30 = np.clip(np.searchsorted(self.k30, ts, side="right") - 1, 0, max(len(self.k30) - 1, 0))
        j60 = np.clip(np.searchsorted(self.k60, ts, side="right") - 1, 0, max(len(self.k60) - 1, 0))
        m30 = np.where(self.k30[j30] == ts, self.a[j30], np.nan) if len(self.k30) else np.full(ts.size, np.nan)
        m60 = np.where(self.k60[j60] == ts, self.b[j60], np.nan) if len(self.k60) else np.full(ts.size, np.nan)
        return m30, m60


# ─────────────────────────────────────────────────────────────── 특징(P0-C)
def _roll_sums(a, k):
    """NaN 안전 롤링 합·개수. cumsum은 NaN을 전파하므로 유효값만 0으로 치환해 누적한다."""
    a = np.asarray(a, dtype=np.float64)
    fin = np.isfinite(a)
    x = np.where(fin, a, 0.0)
    cs = np.cumsum(np.insert(x, 0, 0.0))
    cs2 = np.cumsum(np.insert(x ** 2, 0, 0.0))
    cnt = np.cumsum(np.insert(fin.astype(np.float64), 0, 0.0))
    s = cs[k:] - cs[:-k]
    s2 = cs2[k:] - cs2[:-k]
    n = cnt[k:] - cnt[:-k]
    return s, s2, n


def _rmean(a, k):
    m = np.asarray(a).size
    out = np.full(m, np.nan)
    if m >= k:
        s, _, n = _roll_sums(a, k)
        out[k - 1:] = np.where(n >= k, s / k, np.nan)     # 창 전체가 유효할 때만
    return out


def _rstd(a, k):
    m = np.asarray(a).size
    out = np.full(m, np.nan)
    if m >= k:
        s, s2, n = _roll_sums(a, k)
        mu = s / k
        var = s2 / k - mu ** 2
        out[k - 1:] = np.where(n >= k, np.sqrt(np.maximum(var, 0)), np.nan)
    return out


def _rsum(a, k):
    m = np.asarray(a).size
    out = np.full(m, np.nan)
    if m >= k:
        s, _, n = _roll_sums(a, k)
        out[k - 1:] = np.where(n >= k, s, np.nan)
    return out


def _rmax(a, k):
    m = a.size
    out = np.full(m, np.nan)
    if m >= k:
        out[k - 1:] = np.lib.stride_tricks.sliding_window_view(a, k).max(axis=1)
    return out


def _rmin(a, k):
    m = a.size
    out = np.full(m, np.nan)
    if m >= k:
        out[k - 1:] = np.lib.stride_tricks.sliding_window_view(a, k).min(axis=1)
    return out


def _shift(a, k=1):
    out = np.full_like(a, np.nan, dtype=np.float64)
    out[k:] = a[:-k]
    return out


def _asof_ret(ts, c, span):
    """시간 정확 수익률(%): c[t] / c[ts-span] - 1. 5분 넘게 낡은 기준봉은 NaN."""
    j = _asof_idx(ts, span)
    ok = j >= 0
    jj = np.where(ok, j, 0)
    stale = np.where(ok, ts - ts[jj], 10 ** 9) > span + 300
    good = ok & (~stale)
    out = np.full(ts.size, np.nan)
    out[good] = (c[good] / c[jj[good]] - 1.0) * 100.0
    return out, good


def features(d):
    """과거만 사용하는 특징. 봉 개수 창은 '연속 히스토리' 기준(일별 리셋 없음)."""
    ts, o, h, l, c, v = d["ts"], d["o"], d["h"], d["l"], d["c"], d["v"]
    m = c.size
    f = {}
    # 시간 정확 수익률(결측에 강함)
    for k in (3, 5, 15, 30, 60, 120):
        f[f"ret_{k}"], _ = _asof_ret(ts, c, k * 60)
    # 봉 개수 창(과거만)
    hi = {k: _rmax(h, k) for k in (5, 15, 60, 120, 240)}
    lo = {k: _rmin(l, k) for k in (5, 15, 60, 120, 240)}
    for k in (5, 15, 60, 120, 240):
        with np.errstate(divide="ignore", invalid="ignore"):
            f[f"rng_{k}"] = np.where(lo[k] > 0, (hi[k] / lo[k] - 1.0) * 100.0, np.nan)
    with np.errstate(divide="ignore", invalid="ignore"):
        f["range_comp_15_120"] = np.where(f["rng_120"] > 0, f["rng_15"] / f["rng_120"], np.nan)
        f["range_comp_60_240"] = np.where(f["rng_240"] > 0, f["rng_60"] / f["rng_240"], np.nan)
        f["range_comp_5_60"] = np.where(f["rng_60"] > 0, f["rng_5"] / f["rng_60"], np.nan)
        f["pos240"] = np.where((hi[240] - lo[240]) > 0, (c - lo[240]) / (hi[240] - lo[240]), np.nan)
        f["pos60"] = np.where((hi[60] - lo[60]) > 0, (c - lo[60]) / (hi[60] - lo[60]), np.nan)
        f["close_pos_5"] = np.where((hi[5] - lo[5]) > 0, (c - lo[5]) / (hi[5] - lo[5]), np.nan)
        f["close_pos_15"] = np.where((hi[15] - lo[15]) > 0, (c - lo[15]) / (hi[15] - lo[15]), np.nan)
        f["dist_hi60"] = (c / hi[60] - 1.0) * 100.0
        f["dist_hi120"] = (c / hi[120] - 1.0) * 100.0
        f["dist_lo60"] = (c / lo[60] - 1.0) * 100.0
    vm5, vm15, vm60, vm240 = _rmean(v, 5), _rmean(v, 15), _rmean(v, 60), _rmean(v, 240)
    with np.errstate(divide="ignore", invalid="ignore"):
        f["volx_5"] = np.where(vm60 > 0, vm5 / vm60, np.nan)
        f["volx_15"] = np.where(vm60 > 0, vm15 / vm60, np.nan)
        f["voldry_60_240"] = np.where(vm240 > 0, vm60 / vm240, np.nan)
    f["atr_pct_60"] = f["rng_60"]
    tv = c * v
    f["turnover_60"] = _rsum(tv, 60)
    f["turnover_15"] = _rsum(tv, 15)
    f["log_turnover"] = np.log10(np.maximum(f["turnover_60"], 1.0))
    ma20 = _rmean(c, 20)
    with np.errstate(divide="ignore", invalid="ignore"):
        f["ma20_gap"] = (c / ma20 - 1.0) * 100.0
    up = np.zeros(m); up[1:] = (np.diff(c) > 0).astype(float)
    f["bull5"] = _rmean(up, 5)
    grn = (c > o).astype(float)
    f["green5"] = _rmean(grn, 5)
    f["hi60_prev"] = _shift(hi[60], 1)
    f["hi60_val"] = hi[60]
    f["lo60_val"] = lo[60]
    f["lo60_prev10"] = _shift(lo[60], 10)      # 10봉 전까지의 60봉 저점(실패 이탈 판정용)
    f["hi240_val"] = hi[240]
    f["vm60"] = vm60
    f["vm2"] = _rmean(v, 2)
    # 유동성 유입 z(2봉 거래대금 vs 직전 60봉, t-2 기준 → 미래정보 없음)
    tv2 = _rmean(tv, 2)
    mu = _rmean(tv2, 11)
    sd = _rstd(tv2, 11)
    ref_mu = _shift(mu, 2)
    ref_sd = _shift(sd, 2)
    with np.errstate(divide="ignore", invalid="ignore"):
        f["tv_z2"] = np.where(ref_sd > 0, (tv2 - ref_mu) / ref_sd, np.nan)
    # VWAP(60봉) 괴리
    with np.errstate(divide="ignore", invalid="ignore"):
        vwap60 = np.where(_rsum(v, 60) > 0, f["turnover_60"] / _rsum(v, 60), np.nan)
        f["vwap_gap_60"] = (c / vwap60 - 1.0) * 100.0
    # 추세 기울기(60봉 선형회귀, %/분)
    x = np.arange(60, dtype=np.float64)
    xm = x.mean(); xc = x - xm; sxx = float((xc ** 2).sum())
    sl = np.full(m, np.nan)
    if m >= 60:
        w = np.lib.stride_tricks.sliding_window_view(c, 60).astype(np.float64)   # 창 [i-59..i]
        num = (w * xc).sum(axis=1) / sxx
        sl[59:] = num / np.maximum(w.mean(axis=1), 1e-12) * 100.0
    f["slope_60"] = sl
    # 일중 위치(당일 시가 이후 누적 고/저 — 과거만)
    days = d["days"]
    ipos = np.full(m, np.nan)
    start = 0
    for i in range(1, m + 1):
        if i == m or days[i] != days[start]:
            seg = slice(start, i)
            hh = np.maximum.accumulate(h[seg]); ll = np.minimum.accumulate(l[seg])
            with np.errstate(divide="ignore", invalid="ignore"):
                ipos[seg] = np.where((hh - ll) > 0, (c[seg] - ll) / (hh - ll), np.nan)
            start = i
    f["ipos"] = ipos
    # 세션 첫 봉 대비(당일 시가 갭) — 당일 첫 봉 종가 대비
    f["day_open_gap"] = np.full(m, np.nan)
    start = 0
    for i in range(1, m + 1):
        if i == m or days[i] != days[start]:
            seg = slice(start, i)
            with np.errstate(divide="ignore", invalid="ignore"):
                f["day_open_gap"][seg] = (c[seg] / o[start] - 1.0) * 100.0
            start = i
    # 봉 개수 이력(연속)
    f["bars_hist"] = np.arange(m, dtype=np.float64)
    return f


# ─────────────────────────────────────────────────────────────── 라벨(P0-B)
def session_ends(store, market, mode):
    """거래일별 '실효 세션 종료 시각'(초). 시장 전체 마지막 봉+60초와 정규 종료 중 이른 쪽.
    조기폐장(반일장)은 시장 전체 마지막 봉으로 자동 반영된다.
    UP은 24시간 연속시장 → 세션 종료 개념 없음(None): 120분 보유가 자정을 넘어도 CENSORED 아님."""
    if market == "UP":
        return {}
    out = {}
    last = {}
    for d in store.values():
        for t, dy in zip(d["ts"], d["days"]):
            dy = int(dy)
            if t > last.get(dy, 0):
                last[dy] = int(t)
    nominal_end_min = SESSIONS[market][mode][1]
    off = MARKETS[market]["offset"]
    for dy, t in last.items():
        nom = dy * 86400 + nominal_end_min * 60 - off
        out[dy] = min(nom, t + 60)
    return out


def _win_bounds(ts, entry_ts, H, sess_end, data_end):
    """(entry_ts, entry_ts+H*60] 안에서 **완결된** 봉의 마지막 인덱스와 상태."""
    target_end = entry_ts + H * 60
    if data_end is not None and data_end < target_end:
        status = "NOT_MATURED"
    elif sess_end is not None and sess_end < target_end:
        status = "CENSORED"
    else:
        status = "OK"
    obs_end = target_end if sess_end is None else min(target_end, sess_end)
    last_ts = obs_end - 60                      # 이 시각까지 시작한 봉은 창 안에서 완결
    k = int(np.searchsorted(ts, last_ts, side="right") - 1)
    return k, target_end, obs_end, status


def labels(ts, h, l, c, i, entry_ts, entry_px, sess_end, data_end):
    """진입시각·진입가 기준 정확 구간 라벨. 봉 인덱스 i+60 을 쓰지 않는다."""
    out = {}
    j0 = int(np.searchsorted(ts, entry_ts, side="left"))
    for H in HORIZONS:
        k, target_end, obs_end, status = _win_bounds(ts, entry_ts, H, sess_end, data_end)
        n = k - j0 + 1
        rec = dict(status=status, obs_bars=0, expected_bars=H, target_end=target_end)
        if status == "OK":
            if n <= 0:
                rec["status"] = "NO_DATA"
            elif n < max(3, H // 2):
                rec["status"] = "SPARSE"
        if n <= 0:
            rec.update(fmax=np.nan, fmin=np.nan, fret=np.nan, last_close=np.nan)
            out[H] = rec
            continue
        hi = float(np.max(h[j0:k + 1])); lo = float(np.min(l[j0:k + 1]))
        rec.update(obs_bars=int(n),
                   fmax=(hi / entry_px - 1.0) * 100.0,
                   fmin=(lo / entry_px - 1.0) * 100.0,
                   fret=(float(c[k]) / entry_px - 1.0) * 100.0,
                   last_close=float(c[k]),
                   obs_end_actual=int(ts[k] + 60))
        out[H] = rec
    # 최초 도달/역행 시간(분, 실제 경과)
    k120, _, _, st120 = _win_bounds(ts, entry_ts, 120, sess_end, data_end)
    n = k120 - j0 + 1
    out["first_touch"] = dict(status=st120, obs_bars=int(max(n, 0)))
    if n > 0:
        hh = h[j0:k120 + 1]; ll = l[j0:k120 + 1]; tt = ts[j0:k120 + 1]
        for th in TARGETS:
            tgt = entry_px * (1.0 + th / 100.0)
            hit = np.flatnonzero(hh >= tgt)
            out["first_touch"][f"t{int(th)}"] = (float(tt[hit[0]] + 60 - entry_ts) / 60.0) if hit.size else np.nan
        tgt = entry_px * (1.0 - RACE_SL / 100.0)
        hit = np.flatnonzero(ll <= tgt)
        out["first_touch"]["t_adv"] = (float(tt[hit[0]] + 60 - entry_ts) / 60.0) if hit.size else np.nan
        # +2% 가 -1.5% 보다 먼저인가 (동봉이면 SL 우선 = 보수적)
        a2 = out["first_touch"].get("t2", np.nan)
        aa = out["first_touch"]["t_adv"]
        if np.isfinite(a2) and np.isfinite(aa):
            out["first_touch"]["race"] = "TP_FIRST" if a2 < aa else "SL_FIRST"
        elif np.isfinite(a2):
            out["first_touch"]["race"] = "TP_ONLY"
        elif np.isfinite(aa):
            out["first_touch"]["race"] = "SL_ONLY"
        else:
            out["first_touch"]["race"] = "NEITHER"
            out["first_touch"]["t120_close"] = float(c[k120] / entry_px - 1.0) * 100.0 if k120 >= j0 else np.nan
    else:
        for th in TARGETS:
            out["first_touch"][f"t{int(th)}"] = np.nan
        out["first_touch"]["t_adv"] = np.nan
        out["first_touch"]["race"] = "NO_DATA"
    return out


def exits(ts, h, l, c, i, entry_ts, entry_px, sess_end, data_end, atr_pct):
    """고정 청산 규칙별 손익(비용 전, 진입가 기준 %). SL을 TP보다 먼저 검사(보수적)."""
    j0 = int(np.searchsorted(ts, entry_ts, side="left"))
    res = {}

    def fixed(H):
        k, target_end, obs_end, status = _win_bounds(ts, entry_ts, H, sess_end, data_end)
        if k < j0:
            return dict(net=np.nan, exit_ts=np.nan, hold_min=np.nan,
                        reason=status if status != "OK" else "NO_DATA", status=status,
                        net_alt=np.nan, ambiguous=False)
        reason = "SESSION_END" if (status == "CENSORED") else "TIME"
        return dict(net=(float(c[k]) / entry_px - 1.0) * 100.0, exit_ts=int(ts[k] + 60),
                    hold_min=float(ts[k] + 60 - entry_ts) / 60.0, reason=reason, status=status)

    res["FIX30"] = fixed(30)
    res["FIX60"] = fixed(60)
    res["FIX120"] = fixed(120)

    def tpsl(tp, sl, H):
        k, target_end, obs_end, status = _win_bounds(ts, entry_ts, H, sess_end, data_end)
        if k < j0:
            return dict(net=np.nan, exit_ts=np.nan, hold_min=np.nan,
                        reason=status if status != "OK" else "NO_DATA", status=status,
                        net_alt=np.nan, ambiguous=False)
        lo_sl = entry_px * (1.0 - sl / 100.0)
        hi_tp = entry_px * (1.0 + tp / 100.0)
        sl_hit = np.flatnonzero(l[j0:k + 1] <= lo_sl)
        tp_hit = np.flatnonzero(h[j0:k + 1] >= hi_tp)
        a = int(sl_hit[0]) if sl_hit.size else 10 ** 9
        b = int(tp_hit[0]) if tp_hit.size else 10 ** 9
        if a == b and a != 10 ** 9:
            # 같은 1분봉에서 TP·SL 동시 터치 → 순서 불명. 보수(SL 우선) 결과 + TP 우선 결과 병기.
            return dict(net=-sl, exit_ts=int(ts[j0 + a] + 60),
                        hold_min=float(ts[j0 + a] + 60 - entry_ts) / 60.0,
                        reason="AMBIGUOUS_ORDER", status=status, tp=tp, sl=sl, net_alt=tp,
                        ambiguous=True)
        if a == 10 ** 9 and b == 10 ** 9:
            return dict(net=(float(c[k]) / entry_px - 1.0) * 100.0, exit_ts=int(ts[k] + 60),
                        hold_min=float(ts[k] + 60 - entry_ts) / 60.0,
                        reason="SESSION_END" if status == "CENSORED" else "TIME", status=status,
                        tp=tp, sl=sl, net_alt=np.nan, ambiguous=False)
        if a <= b:      # 동봉이면 SL 우선(보수)
            return dict(net=-sl, exit_ts=int(ts[j0 + a] + 60),
                        hold_min=float(ts[j0 + a] + 60 - entry_ts) / 60.0, reason="SL", status=status,
                        tp=tp, sl=sl, net_alt=np.nan, ambiguous=False)
        return dict(net=tp, exit_ts=int(ts[j0 + b] + 60),
                    hold_min=float(ts[j0 + b] + 60 - entry_ts) / 60.0, reason="TP", status=status,
                    tp=tp, sl=sl, net_alt=np.nan, ambiguous=False)

    res["TP2_SL1.5_120"] = tpsl(2.0, 1.5, 120)
    res["TP3_SL2_120"] = tpsl(3.0, 2.0, 120)
    if np.isfinite(atr_pct) and atr_pct > 0:
        tp = float(np.clip(2.5 * atr_pct, 0.8, 8.0))
        sl = float(np.clip(1.2 * atr_pct, 0.5, 4.0))
        res["VOL_TPSL_60"] = tpsl(tp, sl, 60)
    else:
        res["VOL_TPSL_60"] = dict(net=np.nan, exit_ts=np.nan, hold_min=np.nan,
                                  reason="NO_ATR", status="NO_DATA", net_alt=np.nan, ambiguous=False)
    return res


# ─────────────────────────────────────────────────────────────── 패턴
PATTERNS = ["P1_QUIET_BOTTOM", "P2_PULLBACK", "P3_REL_STRENGTH", "P4_SQUEEZE_BREAKOUT", "P5_QB_REL"]
BASELINES = ["B_GEN3", "B_ZVOL", "B_GEN16", "B_S3"]
NEW_FORMULAS = ["N1_LOWVOL_INFLOW", "N2_FAIL_RECLAIM", "N3_HL_TREND", "N4_DEEP_PULLBACK",
                "N5_GAP_HOLD", "N6_STRONG_IN_STRONG"]


def pattern_masks(f, c, floor_to, mkt_store, with_new=False):
    """P77 정의 유지(비교 가능) + 신규 공식 후보(조건 사전 고정)."""
    masked = np.isfinite(f["turnover_60"]) & (f["turnover_60"] >= floor_to)
    with np.errstate(invalid="ignore"):
        ok_liq = masked
        p1 = (ok_liq & (f["range_comp_15_120"] <= 0.35) & (f["voldry_60_240"] <= 0.70)
              & (f["pos240"] <= 0.40) & (c >= f["lo60_val"] * 1.002)
              & (f["ret_5"] >= 0.10) & (f["close_pos_5"] >= 0.60)
              & (f["volx_5"] >= 1.20))
        p2 = (ok_liq & (f["ret_120"] >= 1.5) & (f["dist_hi60"] >= -3.0) & (f["dist_hi60"] <= -0.6)
              & (f["volx_15"] <= 0.85) & (f["ma20_gap"] >= -0.3)
              & (f["ret_3"] >= 0.05) & (f["close_pos_5"] >= 0.55))
        p3 = (ok_liq & (f["rel30"] >= 1.0) & (f["mkt_med30"] <= 0.0) & (f["ret_30"] >= 0.3)
              & (f["volx_15"] >= 1.20) & (f["ret_60"] <= 8.0))
        p4 = (ok_liq & (f["range_comp_60_240"] <= 0.45) & (f["rng_240"] <= 6.0)
              & (c >= f["hi60_prev"] * 0.9995) & (f["volx_5"] >= 1.80))
        p5 = p1 & (f["rel30"] >= 0.0)
        out = dict(P1_QUIET_BOTTOM=p1, P2_PULLBACK=p2, P3_REL_STRENGTH=p3,
                   P4_SQUEEZE_BREAKOUT=p4, P5_QB_REL=p5)
        if with_new:
            n1 = (ok_liq & (f["rng_60"] <= 1.20) & (f["tv_z2"] >= 3.0) & (f["ret_5"] >= 0.3)
                  & (f["ma20_gap"] >= 0.0) & (f["ret_60"] <= 3.0) & (f["close_pos_5"] >= 0.6))
            n2 = (ok_liq & (f["lo60_val"] <= f["lo60_prev10"] * 1.0005) & (c >= f["lo60_val"])
                  & (f["ret_5"] >= 0.2) & (f["volx_5"] >= 1.3) & (f["dist_hi60"] >= -4.0))
            n3 = (ok_liq & (f["slope_60"] > 0) & (f["ma20_gap"] > 0) & (f["volx_15"] >= 1.2)
                  & (f["ret_30"] >= 0.2) & (f["ret_30"] <= 3.0) & (f["pos240"] >= 0.5))
            n4 = (ok_liq & (f["ret_60"] >= 3.0) & (f["dist_hi60"] >= -5.0) & (f["dist_hi60"] <= -2.0)
                  & (f["volx_15"] <= 0.60) & (f["ma20_gap"] >= -0.5) & (f["ret_3"] >= 0.0))
            n5 = (ok_liq & (f["day_open_gap"] >= 2.0) & (f["close_pos_15"] >= 0.6)
                  & (f["volx_15"] >= 1.2) & (f["ret_5"] >= 0.0) & (f["dist_hi60"] >= -2.0))
            n6 = (ok_liq & (f["rel30"] >= 2.0) & (f["mkt_med30"] >= 0.0) & (f["ret_30"] >= 0.5)
                  & (f["volx_15"] >= 1.2) & (f["ret_60"] <= 8.0))
            out.update(N1_LOWVOL_INFLOW=n1, N2_FAIL_RECLAIM=n2, N3_HL_TREND=n3,
                       N4_DEEP_PULLBACK=n4, N5_GAP_HOLD=n5, N6_STRONG_IN_STRONG=n6)
    return out


FEATURE_COLS = ["ret_5", "ret_15", "ret_30", "ret_60", "ret_120", "rng_15", "rng_60", "rng_240",
                "range_comp_15_120", "range_comp_60_240", "pos240", "pos60", "close_pos_5",
                "dist_hi60", "dist_hi120", "volx_5", "volx_15", "voldry_60_240", "atr_pct_60",
                "ma20_gap", "bull5", "green5", "rel30", "mkt_med30", "slope_60", "tv_z2",
                "vwap_gap_60", "ipos", "day_open_gap", "log_turnover"]

NEW_FEATURE_COLS = ["rng_60", "tv_z2", "ret_5", "ret_30", "ret_60", "dist_hi60", "ma20_gap",
                    "slope_60", "vwap_gap_60", "volx_5", "volx_15", "close_pos_15", "pos240",
                    "rel30", "mkt_med30", "day_open_gap", "atr_pct_60"]

RULE_NAMES = ["FIX30", "FIX60", "FIX120", "TP2_SL1.5_120", "TP3_SL2_120", "VOL_TPSL_60"]
PRIMARY_RULE = "TP2_SL1.5_120"      # 사전 고정(사후 선택 금지)


def read_signals(tag, out="<WORKSPACE>/research/.p78_work/out"):
    """스캔이 조각으로 쓴 신호 parquet를 모두 읽어 하나로."""
    import glob
    import polars as pl
    fs = sorted(glob.glob(f"{out}/signals_{tag}_part*.parquet"))
    if not fs:
        f = f"{out}/signals_{tag}.parquet"
        return pl.read_parquet(f) if os.path.exists(f) else pl.DataFrame()
    return pl.concat([pl.read_parquet(f) for f in fs], how="vertical_relaxed")


def wilson(k, n, z=1.96):
    if n <= 0:
        return (None, None)
    p = k / n
    d = 1 + z * z / n
    c = p + z * z / (2 * n)
    r = z * np.sqrt(p * (1 - p) / n + z * z / (4 * n * n))
    return (round(float((c - r) / d), 5), round(float((c + r) / d), 5))


def boot_ci(x, reps=4000, seed=7817):
    x = np.asarray([v for v in x if v is not None and np.isfinite(v)], dtype=float)
    if len(x) < 5:
        return (None, None, len(x))
    rng = np.random.default_rng(seed)
    means = np.empty(reps)
    for r in range(reps):
        means[r] = x[rng.integers(0, len(x), len(x))].mean()
    return (round(float(np.percentile(means, 2.5)), 4), round(float(np.percentile(means, 97.5)), 4), int(len(x)))
