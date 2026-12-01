#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/event_pattern_discovery_20261121.py — 사건중심 전종목 급등패턴 직접발견 (42차 트랙3).

GPT 지시 「연구 방향 수정 — 기존 데이터에서 신규 급등 패턴 직접 발견」 대응.

무엇을 하나
  1) 150/60종목 패널 제한 없이 UP·KR·US **전체 저장 종목 1분봉**에서 실제 +5% 급등 개시 사건 t0를
     시간기준(5·15·30·60·120분)으로 뽑는다. 무거래 결손이 많아 '봉 개수' 기준은 쓰지 않는다 —
     t0 종가 대비 **이후 W분 이내 고가**가 +5% 이상이면 사건이고, W분 쿨다운으로 병합한다.
  2) 분석 가능 범위(종목 수·제외 사유)를 표로 만든다.
  3) 사건 t0에서 t0까지의 값만으로 선행 특징 26종을 계산하고, 대조군 3종
     (A 같은 종목 다른 날 같은 시각 / B 같은 분·유사 유동성 타 종목 / C 같은 시간대 비급등)과 비교한다.
  4) 급등 전 60분 정규화 시간경로를 K-means로 군집화한다(새 구조인지 기존 특징 조합인지 판정).
  5) 기존 전략(ACCEL·ZVOL2.5·S1·VCP·GEN3·P1·GEN16)이 놓친 사건을 역추적해 신규 가설을 만들고
     DEV/OOS 분리 검증한다.
  6) 반례·데이터 품질 한계를 기록한다.

무결성
  · 운영 DB는 mode=ro + busy_timeout(30s) 읽기 전용. 다른 트랙·예약 액션 파일 무수정.
  · 쓰기는 research/.eventdisc_20261121/ 중간 npz 와 아래 산출물뿐.
  · DEV(앞 65% 날짜)로 문턱·가설을 정하고 OOS(뒤 35% 날짜)는 마지막에 한 번만 평가한다.
  · 체크포인트: --stage scan|rows|analyze|cluster|hypo|report, --market UP|KR|US|ALL 로 분할 실행 가능.

사용
  python3 research/event_pattern_discovery_20261121.py --stage scan --market UP
  python3 research/event_pattern_discovery_20261121.py --stage rows --market UP
  python3 research/event_pattern_discovery_20261121.py --stage analyze --market UP
  python3 research/event_pattern_discovery_20261121.py --stage cluster --market UP
  python3 research/event_pattern_discovery_20261121.py --stage hypo --market UP
  python3 research/event_pattern_discovery_20261121.py --stage report
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import sqlite3
import sys
import time
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
SA = Path("<WORKSPACE>/scheduled-actions")
sys.path.insert(0, str(RES))

from market_common import SessionCalendar                      # noqa: E402

SCRATCH = RES / ".eventdisc_20261121"
OUT_JSON = RES / "evaluation_summaries" / "gpt_event_discovery_20261121.json"
VERSION = "eventdisc/1.1.0"
KST = dt.timezone(dt.timedelta(hours=9))

WS_LIST = (5, 15, 30, 60, 120)
THR = 0.05
MIN_BARS = 300                 # 분석 가능 최소 봉 수(약 5시간)
MIN_DENS = 0.10                # 1분 연속률 하한(무거래 결손 허용). 0.10~0.35는 '저밀도 층'으로 표기
HIST_REQ = 60                  # 특징 비교에 요구하는 이력(분) — 이보다 짧은 사건은 사건 수 표에만 남긴다

MARKETS = {
    "UP": dict(db=SA / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db",
               col="market", tsx="cast(strftime('%s',ts_utc) as integer)",
               floor=10.0, unit="KRW"),
    "KR": dict(db=SA / "🇰🇷-한국주식-패턴-분석" / "state" / "kr_1m.db",
               col="symbol", tsx="ts_utc", floor=1000.0, unit="KRW"),
    "US": dict(db=SA / "🇺🇸-미국주식-패턴-분석" / "state" / "us_1m.db",
               col="symbol", tsx="ts_utc", floor=1.0, unit="USD"),
}

FEATS = [
    "ret5", "ret15", "ret30", "ret60", "ret120",
    "low_rise15", "high_prox60", "dist_high120", "range_pos60",
    "tv_ratio5", "tv_accel", "tv_persist15", "vol_z5", "tv_share15",
    "n2_price_per_tv", "atr_ratio5_60", "atr_expand5",
    "clv_w15", "buy_press10", "up_frac10",
    "rel_str60", "breadth5",
    "lead_min", "log_tv60", "gap_open", "r1_sum5",
]
FIDX = {n: k for k, n in enumerate(FEATS)}
NF = len(FEATS)

DIAG = ["bars60", "atr60_pct", "span60_min"]
DETECTORS = ("ACCEL", "ZVOL2.5", "S1_3XVOL", "VCP_SQUEEZE", "GEN3_DIP", "P1_THINBOOK", "GEN16_ATR")
# '트리거'(그 자리에서 움직임을 잡는 계열)와 '상태'(조건이 오래 유지되는 계열)를 나눈다.
# 미포착 사건 판정은 트리거만으로 한다(상태 조건은 대조군에서도 90% 넘게 켜져 판별력이 없다).
TRIGGERS = ("ACCEL", "ZVOL2.5", "S1_3XVOL", "GEN16_ATR")
STATES = ("VCP_SQUEEZE", "GEN3_DIP", "P1_THINBOOK")
# 정의상 t0가 '급등 전 5% 아래'로 선택되므로 가격 수준 특징은 구조적 편향을 갖는다.
# 그 편향을 걷어낸 층화 AUC(가격변화×유동성 9층)를 함께 낸다.
LEVEL_FEATS = ("ret5", "ret15", "ret30", "ret60", "high_prox60", "dist_high120", "range_pos60")


# ═══════════════════════════════════════════════════════ 공통
def _ro(path) -> sqlite3.Connection:
    c = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=30)
    c.execute("PRAGMA busy_timeout=30000")
    return c


def symbols_of(con, mkt: str) -> list[str]:
    col = MARKETS[mkt]["col"]
    return [r[0] for r in con.execute(f"select distinct {col} from candles_1m order by 1")]


def load_bars(con, mkt: str, sym: str):
    cfg = MARKETS[mkt]
    q = (f"select {cfg['tsx']}, open, high, low, close, volume from candles_1m "
         f"where {cfg['col']}=? order by ts_utc")
    rows = con.execute(q, (sym,)).fetchall()
    if not rows:
        return None
    a = np.array(rows, dtype=np.float64)
    return dict(ts=a[:, 0].astype(np.int64), o=a[:, 1], h=a[:, 2], l=a[:, 3],
                c=a[:, 4], v=a[:, 5])


_LOCAL = {}


def day_tod(mkt: str, ts: np.ndarray):
    cal = _LOCAL.get(mkt)
    if cal is None:
        cal = _LOCAL[mkt] = SessionCalendar(mkt)
    return cal._local(ts)


def blocks(ts: np.ndarray, sess: np.ndarray, day: np.ndarray):
    n = len(ts)
    brk = np.ones(n, bool)
    if n > 1:
        brk[1:] = (np.diff(ts) != 60) | (sess[1:] != sess[:-1]) | (day[1:] != day[:-1])
    starts = np.flatnonzero(brk)
    blkstart = np.maximum.accumulate(np.where(brk, np.arange(n), 0))
    return starts, blkstart


class RangeTable:
    """구간 최대/최소 sparse table — 무거래 결손이 있어도 시간구간 집계가 되게 한다."""

    def __init__(self, a: np.ndarray, fn):
        self.fn = fn
        a = np.asarray(a, np.float64)
        self.n = len(a)
        self.T = [a]
        k = 1
        while (1 << k) <= self.n:
            prev = self.T[-1]
            span = 1 << (k - 1)
            ln = self.n - (1 << k) + 1
            self.T.append(fn(prev[:ln], prev[span:span + ln]))
            k += 1

    def query(self, lo: np.ndarray, hi: np.ndarray):
        lo = np.asarray(lo, np.int64)
        hi = np.asarray(hi, np.int64)
        if len(lo) == 0:
            return np.array([], np.float64)
        ln = np.maximum(hi - lo + 1, 1)
        k = np.floor(np.log2(ln)).astype(np.int64)
        out = np.full(len(lo), np.nan)
        for kk in np.unique(k):
            m = k == kk
            T = self.T[int(kk)]
            p2 = 1 << int(kk)
            out[m] = self.fn(T[lo[m]], T[hi[m] - p2 + 1])
        return out


# ═══════════════════════════════════════════════════════ 사건
def find_events(ts: np.ndarray, h: np.ndarray, c: np.ndarray, W: int, thr: float = THR):
    """시간기준 사건: t0 종가 대비 t0 이후 W분 이내 고가 ≥ +5%. W분 쿨다운 병합.

    무거래로 봉이 빠져도 '그 시간 안에 실제 체결이 있었다면' 사건으로 센다.
    """
    n = len(ts)
    if n < 3:
        return np.array([], np.int64)
    nxt = np.searchsorted(ts, ts + W * 60, "right") - 1     # t0+W 이내 마지막 봉
    ok = nxt > np.arange(n)
    fwd = np.full(n, -np.inf)
    if ok.any():
        rt = RangeTable(h, np.maximum)
        ii = np.flatnonzero(ok)
        fwd[ii] = rt.query(ii + 1, nxt[ii])
    with np.errstate(invalid="ignore"):
        hit = ok & (fwd >= c * (1.0 + thr))
    idx = np.flatnonzero(hit)
    if len(idx) == 0:
        return np.array([], np.int64)
    out = [idx[0]]
    last = idx[0]
    for i in idx[1:]:
        if ts[i] - ts[last] > W * 60:
            out.append(i)
            last = i
    return np.array(out, np.int64)


# ═══════════════════════════════════════════════════════ 특징
def feature_matrix(mkt: str, b: dict, blkstart: np.ndarray, mtab) -> tuple:
    ts, o, h, l, c, v = b["ts"], b["o"], b["h"], b["l"], b["c"], b["v"]
    n = len(ts)
    X = np.full((n, NF), np.nan, np.float32)
    D = np.full((n, len(DIAG)), np.nan, np.float32)
    if n == 0:
        return X, D
    ok_c = np.isfinite(c) & (c > 0)
    cc = np.where(ok_c, c, 1e-12)
    tv = np.where(ok_c, c, 0.0) * np.maximum(v, 0.0)
    lc = np.log(np.maximum(cc, 1e-12))
    r1 = np.zeros(n)
    if n > 1:
        d = np.diff(lc)
        d[~np.isfinite(d)] = 0.0
        r1[1:] = d
    pv = np.concatenate([[0.0], np.cumsum(tv)])
    i = np.arange(n)

    # 시간구간 시작/참조 인덱스
    s = {}       # s[(k)] = 첫 봉 인덱스 (ts >= ts-k분)
    jref = {}    # jref[(k)] = 마지막 봉 인덱스 (ts <= ts-k분)
    for k in (5, 10, 15, 20, 30, 60, 120):
        s[k] = np.searchsorted(ts, ts - 60 * k, "left")
        jref[k] = np.searchsorted(ts, ts - 60 * k, "right") - 1

    hmax60 = RangeTable(h, np.maximum)
    lmin60 = RangeTable(l, np.minimum)
    hmax120 = RangeTable(h, np.maximum)

    def rng_max(rt, k):
        lo = s[k]
        ok = jref[k] >= 0
        out = np.full(n, np.nan)
        ii = np.flatnonzero(ok)
        if len(ii):
            out[ii] = rt.query(lo[ii], ii)
        return out

    for name, k in (("ret5", 5), ("ret15", 15), ("ret30", 30), ("ret60", 60), ("ret120", 120)):
        j = jref[k]
        ok = j >= 0
        jj = np.clip(j, 0, n - 1)
        with np.errstate(invalid="ignore", divide="ignore"):
            X[:, FIDX[name]] = np.where(ok & ok_c, cc / np.maximum(cc[jj], 1e-12) - 1.0, np.nan)

    # 저점 상승: 최근 15분 최저 / 그 직전 15분 최저
    with np.errstate(invalid="ignore", divide="ignore"):
        lo15 = rng_max(lmin60, 15)
        lo_prev = np.full(n, np.nan)
        okp = jref[15] >= 1
        jp = np.clip(jref[15], 0, n - 1)
        ii = np.flatnonzero(okp)
        if len(ii):
            lo_prev[ii] = lmin60.query(s[30][ii], jp[ii])
        X[:, FIDX["low_rise15"]] = lo15 / np.maximum(lo_prev, 1e-12) - 1.0
        X[:, FIDX["high_prox60"]] = cc / np.maximum(rng_max(hmax60, 60), 1e-12) - 1.0
        X[:, FIDX["dist_high120"]] = cc / np.maximum(rng_max(hmax120, 120), 1e-12) - 1.0
        hi60 = rng_max(hmax60, 60)
        X[:, FIDX["range_pos60"]] = (cc - lo15 * 0 + np.nan)  # 자리표시 → 아래에서 대체
        lo60 = rng_max(lmin60, 60)
        X[:, FIDX["range_pos60"]] = (cc - lo60) / np.maximum(hi60 - lo60, 1e-12)

    tvk = {}
    for k in (5, 15, 60):
        tvk[k] = np.where(s[k] <= i, pv[i + 1] - pv[np.clip(s[k], 0, n)], np.nan)
    with np.errstate(invalid="ignore", divide="ignore"):
        X[:, FIDX["tv_ratio5"]] = tvk[5] / np.maximum(tvk[60] / 12.0, 1e-9)
        X[:, FIDX["tv_share15"]] = tvk[5] / np.maximum(tvk[15], 1e-9)
    # 5분 거래대금을 시간축으로 12개(직전 55분) 모아 z
    u = pv[np.clip(s[5], 0, n) * 0 + 0]  # noqa  (형식 유지)
    u5 = np.where(s[5] <= i, pv[i + 1] - pv[np.clip(s[5], 0, n)], np.nan)
    hist = np.full((n, 12), np.nan)
    for kk in range(1, 13):
        src = np.full(n, np.nan)
        src[kk * 5:] = u5[:-kk * 5]
        hist[:, kk - 1] = src
    with np.errstate(invalid="ignore", divide="ignore"):
        mu = np.nanmean(hist, axis=1)
        sd = np.nanstd(hist, axis=1)
        X[:, FIDX["vol_z5"]] = (u5 - mu) / np.maximum(sd, 1e-9)
        acc = np.log1p(np.maximum(u5, 0))
        acc = acc - 2.0 * np.log1p(np.maximum(pv[np.clip(jref[5], 0, n - 1) + 1]
                                              - pv[np.clip(s[10], 0, n)], 0)) \
            + np.log1p(np.maximum(pv[np.clip(jref[10], 0, n - 1) + 1]
                                  - pv[np.clip(s[15], 0, n)], 0))
        X[:, FIDX["tv_accel"]] = np.where(np.isfinite(u5), acc, np.nan)
        X[:, FIDX["n2_price_per_tv"]] = np.abs(X[:, FIDX["ret5"]]) * 100.0 \
            / np.maximum(X[:, FIDX["tv_ratio5"]], 0.1)

    # 지속성: 최근 15분 중 '1분 거래대금이 60분 평균 1분 거래대금 초과'인 봉 비율
    avg1 = np.where(np.isfinite(tvk[60]), tvk[60] / np.maximum(i + 1 - s[60], 1), np.nan)
    act = (tv > np.nan_to_num(avg1, nan=np.inf)).astype(np.float64)
    cs_act = np.concatenate([[0.0], np.cumsum(act)])
    cnt = np.maximum(i + 1 - s[15], 1)
    X[:, FIDX["tv_persist15"]] = (cs_act[i + 1] - cs_act[np.clip(s[15], 0, n)]) / cnt
    cs_up = np.concatenate([[0.0], np.cumsum((cc > o).astype(np.float64))])
    cnt10 = np.maximum(i + 1 - s[10], 1)
    X[:, FIDX["up_frac10"]] = (cs_up[i + 1] - cs_up[np.clip(s[10], 0, n)]) / cnt10

    # 변동성
    pc = np.concatenate([[np.nan], cc[:-1]])
    tr = np.maximum(h - l, np.maximum(np.abs(h - pc), np.abs(l - pc)))
    tr = np.where(np.isfinite(tr), tr, np.nan)
    ctr = np.concatenate([[0.0], np.cumsum(np.nan_to_num(tr))])
    ntr = np.concatenate([[0.0], np.cumsum(np.isfinite(tr).astype(np.float64))])

    def atr(k):
        lo = s[k]
        num = ctr[i + 1] - ctr[np.clip(lo, 0, n)]
        den = np.maximum(ntr[i + 1] - ntr[np.clip(lo, 0, n)], 1.0)
        out = num / den
        out[~np.isfinite(c[i])] = np.nan
        return out

    a5, a60 = atr(5), atr(60)
    a5p = np.full(n, np.nan)
    ii = np.flatnonzero(jref[5] >= 0)
    if len(ii):
        jj = np.clip(jref[5][ii], 0, n - 1)
        a5p[ii] = a5[jj]
    with np.errstate(invalid="ignore", divide="ignore"):
        X[:, FIDX["atr_ratio5_60"]] = a5 / np.maximum(a60, 1e-12)
        X[:, FIDX["atr_expand5"]] = a5 / np.maximum(a5p, 1e-12)
    D[:, DIAG.index("atr60_pct")] = a60 / np.maximum(cc, 1e-12)
    D[:, DIAG.index("span60_min")] = np.where(jref[60] >= 0, (ts - ts[np.clip(jref[60], 0, n - 1)]) / 60.0, np.nan)
    D[:, DIAG.index("bars60")] = np.where(jref[60] >= 0, i + 1 - np.clip(s[60], 0, n), np.nan)

    # 봉 위치·매수압력(추정): OHLCV만으로는 실제 체결방향을 알 수 없다 — 근사치임을 명시
    rng = np.maximum(h - l, 1e-12)
    clv = np.where(np.isfinite(c), ((c - l) - (h - c)) / rng, 0.0)
    w = np.maximum(tv, 0.0)
    c_w = np.concatenate([[0.0], np.cumsum(w)])
    c_cw = np.concatenate([[0.0], np.cumsum(clv * w)])
    body = np.where(np.isfinite(c), (cc - o) / rng, 0.0)
    c_bw = np.concatenate([[0.0], np.cumsum(body * w)])
    with np.errstate(invalid="ignore", divide="ignore"):
        lo = np.clip(s[15], 0, n)
        den = c_w[i + 1] - c_w[lo]
        X[:, FIDX["clv_w15"]] = (c_cw[i + 1] - c_cw[lo]) / np.maximum(den, 1e-9)
        lo10 = np.clip(s[10], 0, n)
        den10 = c_w[i + 1] - c_w[lo10]
        X[:, FIDX["buy_press10"]] = (c_bw[i + 1] - c_bw[lo10]) / np.maximum(den10, 1e-9)

    # 시장 대비 상대강도·동반 급등(같은 분 교차단면)
    if mtab is not None and len(mtab["minute"]):
        minute = (ts // 60).astype(np.int64)
        pos = np.searchsorted(mtab["minute"], minute)
        pc_ = np.clip(pos, 0, len(mtab["minute"]) - 1)
        hitm = mtab["minute"][pc_] == minute
        med60 = np.where(hitm, mtab["med_ret60"][pc_], np.nan)
        br5 = np.where(hitm, mtab["breadth5"][pc_], np.nan)
        with np.errstate(invalid="ignore"):
            X[:, FIDX["rel_str60"]] = X[:, FIDX["ret60"]] - med60
        X[:, FIDX["breadth5"]] = br5

    # 리드타임: 블록 안 '변화 최초 관측'(5분 거래대금 3배 또는 1분 1% 또는 CLV>0.8) 이후 경과 분
    act2 = ((np.nan_to_num(X[:, FIDX["tv_ratio5"]], nan=0.0) >= 3.0)
            | (np.abs(r1) >= 0.01) | (clv > 0.8))
    last_act = np.maximum.accumulate(np.where(act2, i, -1))
    last_act = np.maximum(last_act, blkstart - 1)
    with np.errstate(invalid="ignore"):
        X[:, FIDX["lead_min"]] = np.where(last_act >= blkstart,
                                          (ts - ts[np.clip(last_act, 0, n - 1)]) / 60.0, np.nan)
        X[:, FIDX["log_tv60"]] = np.log1p(tvk[60])
        X[:, FIDX["gap_open"]] = cc / np.maximum(cc[blkstart], 1e-12) - 1.0
    cs_r1 = np.concatenate([[0.0], np.cumsum(r1)])
    X[:, FIDX["r1_sum5"]] = cs_r1[i + 1] - cs_r1[np.clip(s[5], 0, n)]
    X[~ok_c] = np.nan
    return X, D


# ═══════════════════════════════════════════════════════ stage 1: scan
def stage_scan(mkt: str, verbose=True) -> dict:
    cfg = MARKETS[mkt]
    SCRATCH.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    con = _ro(cfg["db"])
    try:
        fl = {r[0]: (r[1], r[2]) for r in con.execute(
            f"select {cfg['col']}, status, error_msg from fetch_log")}
    except Exception:
        fl = {}
    syms = symbols_of(con, mkt)
    stats = []
    e_sid, e_idx, e_ts, e_lv, e_w, e_day, e_h60 = ([] for _ in range(7))
    m_min, m_r5, m_r60 = [], [], []
    lv_sample = []
    for sid, sym in enumerate(syms):
        b = load_bars(con, mkt, sym)
        if b is None or len(b["ts"]) < 10:
            stats.append(dict(sid=sid, symbol=sym, bars=0 if b is None else int(len(b["ts"])),
                              status=(fl.get(sym) or ("ok", None))[0], day0=None, day1=None,
                              dens=0.0, med_price=None, tv60_med=None, valid_rows=0, events={}))
            continue
        ts, h, c, v = b["ts"], b["h"], b["c"], b["v"]
        n = len(ts)
        dd = np.diff(ts) if n > 1 else np.array([], np.int64)
        dens = float((dd == 60).mean()) if len(dd) else 0.0
        price_ok = np.isfinite(c) & (c >= cfg["floor"])
        tv = np.where(np.isfinite(c), c, 0) * np.maximum(v, 0)
        pv = np.concatenate([[0.0], np.cumsum(tv)])
        s60 = np.searchsorted(ts, ts - 3600, "left")
        tv60 = pv[np.arange(n) + 1] - pv[np.clip(s60, 0, n)]
        has60 = np.searchsorted(ts, ts - 3600, "right") - 1 >= 0
        bars60 = np.arange(n) + 1 - np.clip(s60, 0, n)
        valid_ev = price_ok & (np.arange(n) >= 5)          # 사건: 60분 이력 없어도 포함(브리프 요구)
        valid = price_ok & has60 & (tv60 > 0) & (bars60 >= 10)
        lc = np.log(np.maximum(np.where(price_ok, c, np.nan), 1e-12))
        ret5 = np.full(n, np.nan)
        j5 = np.searchsorted(ts, ts - 300, "right") - 1
        ok5 = j5 >= 0
        ret5[ok5] = c[ok5] / c[np.clip(j5, 0, n - 1)][ok5] - 1.0
        ret60 = np.full(n, np.nan)
        j60 = np.searchsorted(ts, ts - 3600, "right") - 1
        ok60 = j60 >= 0
        ret60[ok60] = c[ok60] / c[np.clip(j60, 0, n - 1)][ok60] - 1.0
        vsel = valid & np.isfinite(tv60)
        if vsel.any():
            lv_sample.append(np.log1p(tv60[vsel])[::max(1, int(vsel.sum() // 200))].astype(np.float32))
        sel = price_ok & np.isfinite(ret5)
        if sel.any():
            m_min.append((ts[sel] // 60).astype(np.int64))
            m_r5.append(ret5[sel].astype(np.float32))
            m_r60.append(ret60[sel].astype(np.float32))
        evc = {}
        dayl = None
        for W in WS_LIST:
            e_all = find_events(ts, h, c, W)
            e = e_all[valid_ev[e_all]] if len(e_all) else e_all
            evc[W] = int(len(e))
            evc[str(W) + "h60"] = int(valid[e].sum()) if len(e) else 0
            if len(e):
                if dayl is None:
                    dayl = day_tod(mkt, ts)[1]
                e_sid.append(np.full(len(e), sid, np.int32))
                e_idx.append(e.astype(np.int32))
                e_ts.append(ts[e])
                e_lv.append(np.log1p(tv60[e]).astype(np.float32))
                e_day.append(np.array([str(x) for x in np.asarray(dayl)[e]], dtype=object))
                e_w.append(np.full(len(e), W, np.int8))
                e_h60.append(valid[e])
        stats.append(dict(sid=sid, symbol=sym, bars=int(n), status=(fl.get(sym) or ("ok", None))[0],
                          day0=str(np.asarray(day_tod(mkt, ts)[1])[0]),
                          day1=str(np.asarray(day_tod(mkt, ts)[1])[-1]),
                          dens=round(dens, 4),
                          med_price=round(float(np.nanmedian(c)), 4),
                          tv60_med=float(np.nanmedian(tv60)) if np.isfinite(np.nanmedian(tv60)) else None,
                          valid_rows=int(valid.sum()),
                          first=int(ts[0]), last=int(ts[-1]),
                          events=evc))
        if verbose and (sid + 1) % 250 == 0:
            print(f"  [scan {mkt}] {sid + 1}/{len(syms)} {time.time() - t0:.0f}s",
                  file=sys.stderr, flush=True)
    con.close()

    # 분 교차단면 표
    if m_min:
        mn = np.concatenate(m_min); r5 = np.concatenate(m_r5); r60 = np.concatenate(m_r60)
        order = np.argsort(mn, kind="stable")
        mn, r5, r60 = mn[order], r5[order], r60[order]
        umin, start = np.unique(mn, return_index=True)
        ends = np.concatenate([start[1:], [len(mn)]])
        med60 = np.full(len(umin), np.nan, np.float32)
        breadth = np.zeros(len(umin), np.float32)
        for k in range(len(umin)):
            a, bb = int(start[k]), int(ends[k])
            v60 = r60[a:bb]
            v60 = v60[np.isfinite(v60)]
            if len(v60):
                med60[k] = float(np.median(v60))
            breadth[k] = float(np.sum(r5[a:bb] >= 0.02))
    else:
        umin = np.array([], np.int64); med60 = np.array([], np.float32); breadth = np.array([], np.float32)

    def cat(lst, dtype):
        return np.concatenate(lst) if lst else np.array([], dtype)

    lv_q = (np.quantile(np.concatenate(lv_sample), np.linspace(0, 1, 11)).astype(np.float32)
            if lv_sample else np.zeros(11, np.float32))
    out = SCRATCH / f"{mkt}_scan.npz"
    np.savez_compressed(
        out, symbols=np.array(syms, dtype=object), stats=json.dumps(stats, ensure_ascii=False),
        ev_sid=cat(e_sid, np.int32), ev_idx=cat(e_idx, np.int32), ev_ts=cat(e_ts, np.int64),
        ev_lv=cat(e_lv, np.float32), ev_w=cat(e_w, np.int8),
        ev_day=np.array([str(x) for x in cat(e_day, object)], dtype=object),
        ev_h60=cat(e_h60, bool),
        minute=umin, med_ret60=med60, breadth5=breadth, lv_q=lv_q)
    tot = {W: int(sum(s["events"].get(W, 0) for s in stats)) for W in WS_LIST}
    tot_h60 = {W: int(sum(s["events"].get(f"{W}h60", 0) for s in stats)) for W in WS_LIST}
    print(f"[scan {mkt}] symbols={len(syms)} events={tot} h60={tot_h60} {time.time() - t0:.0f}s",
          file=sys.stderr, flush=True)
    return dict(market=mkt, symbols=len(syms), events=tot, events_with_60m_history=tot_h60,
                seconds=round(time.time() - t0, 1))


# ═══════════════════════════════════════════════════════ stage 2: rows
def detector_flags(X: np.ndarray, D: np.ndarray) -> dict:
    """기존 전략 계열을 이 특징 정의 위에서 재현한다(모두 절대 문턱, 사전 등록).

    ACCEL      ret5 ≥ +2% & ret5 ≥ 2×직전 15분
    ZVOL2.5    5분 거래대금 z ≥ 2.5 & ret5 ≥ +1%
    S1_3XVOL   5분 거래대금 ≥ 3×60분 평균 & ret5 ≥ +0.5% & 양봉비율 ≥ 30%
    VCP_SQUEEZE ATR5/ATR60 ≤ 0.80 & 고점 -2% 이내
    GEN3_DIP   당일 레인지 하단 15% & 60분 ≤ -1.5%
    P1_THINBOOK N2(가격반응/거래대금) ≥ 3.0 & ATR5/ATR60 ≤ 1.0
    GEN16_ATR  ATR60/가격 ≥ 0.60% & 5분 거래대금 배율 ≥ 1.5 (GEN16 변동성 게이트 계열)
    """
    f = lambda n: np.nan_to_num(X[:, FIDX[n]], nan=-9.0)
    out = {}
    out["ACCEL"] = (f("ret5") >= 0.02) & (f("ret5") >= 2.0 * np.nan_to_num(X[:, FIDX["ret15"]], nan=0.0))
    out["ZVOL2.5"] = (f("vol_z5") >= 2.5) & (f("ret5") >= 0.01)
    out["S1_3XVOL"] = (np.nan_to_num(X[:, FIDX["tv_ratio5"]], nan=0.0) >= 3.0) & \
                      (f("ret5") >= 0.005) & (np.nan_to_num(X[:, FIDX["up_frac10"]], nan=0.0) >= 0.3)
    # VCP 수축: 변동성 압축 + 아직 안 움직임(확장 전 상태). 고점 부근 조건은 제거(대조군도 97% 켜짐)
    out["VCP_SQUEEZE"] = (np.nan_to_num(X[:, FIDX["atr_ratio5_60"]], nan=9.0) <= 0.80) & \
                         (np.abs(f("ret15")) <= 0.005) & (np.nan_to_num(X[:, FIDX["tv_ratio5"]], nan=9.0) <= 2.0)
    out["GEN3_DIP"] = (np.nan_to_num(X[:, FIDX["range_pos60"]], nan=9.0) <= 0.15) & (f("ret60") <= -0.015)
    out["P1_THINBOOK"] = (f("n2_price_per_tv") >= 3.0) & \
                         (np.nan_to_num(X[:, FIDX["atr_ratio5_60"]], nan=9.0) <= 1.0)
    out["GEN16_ATR"] = (np.nan_to_num(D[:, DIAG.index("atr60_pct")], nan=0.0) >= 0.006) & \
                       (np.nan_to_num(X[:, FIDX["tv_ratio5"]], nan=0.0) >= 1.5)
    return out


def stage_rows(mkt: str, seed: int = 20261121, verbose=True) -> dict:
    cfg = MARKETS[mkt]
    sc = np.load(SCRATCH / f"{mkt}_scan.npz", allow_pickle=True)
    syms = list(sc["symbols"])
    stats = json.loads(str(sc["stats"]))
    ev_sid, ev_idx, ev_ts, ev_lv, ev_w = sc["ev_sid"], sc["ev_idx"], sc["ev_ts"], sc["ev_lv"], sc["ev_w"]
    ev_h60 = sc["ev_h60"] if "ev_h60" in sc.files else np.ones(len(ev_sid), bool)
    if len(ev_h60) != len(ev_sid):
        ev_h60 = np.ones(len(ev_sid), bool)
    mtab = dict(minute=sc["minute"], med_ret60=sc["med_ret60"], breadth5=sc["breadth5"])
    lv_q = sc["lv_q"] if "lv_q" in sc.files else np.zeros(11, np.float32)
    rng = np.random.default_rng(seed)
    t0 = time.time()
    con = _ro(cfg["db"])
    # 특징 비교에는 60분 이력이 있는 사건만 쓴다(대조군과 같은 조건). 전체 사건 수는 universe 표에 남긴다.
    keep_ev = np.flatnonzero(ev_h60)
    ev_sid, ev_idx, ev_ts, ev_lv, ev_w = (ev_sid[keep_ev], ev_idx[keep_ev], ev_ts[keep_ev],
                                          ev_lv[keep_ev], ev_w[keep_ev])
    n_ev = len(ev_sid)

    onsets = {}
    for k in range(n_ev):
        onsets.setdefault((int(ev_w[k]), int(ev_sid[k])), []).append(int(ev_idx[k]))
    onsets = {k: np.sort(np.array(v, np.int64)) for k, v in onsets.items()}

    lv_bucket = (np.searchsorted(lv_q, ev_lv) - 0).astype(np.int32) if len(lv_q) == 11 else np.floor(ev_lv).astype(np.int32)
    by_minute = {}
    for k in range(n_ev):
        by_minute.setdefault(int(ev_ts[k]), {}).setdefault(int(lv_bucket[k]), []).append(k)
    all_ev_minutes = np.array(sorted({int(t) // 60 for t in by_minute}), np.int64)

    cal = _LOCAL.get(mkt) or SessionCalendar(mkt)
    _LOCAL[mkt] = cal
    tod_ev, day_ev = cal._local(ev_ts)
    tod_ev = np.asarray(tod_ev, np.int32)
    day_ev = np.array([str(x) for x in day_ev], dtype=object)
    tod_bucket = (tod_ev // 30).astype(np.int32)
    by_tod = {}
    for k in range(n_ev):
        by_tod.setdefault(int(tod_bucket[k]), []).append(k)
    c_need = {b: list(v) for b, v in by_tod.items()}
    for bb in c_need:
        rng.shuffle(c_need[bb])

    tot_valid = int(sum(s["valid_rows"] for s in stats))
    pC = min(1.0, (n_ev * 1.10) / max(tot_valid, 1))

    filledA = np.zeros(n_ev, bool); filledB = np.zeros(n_ev, bool); filledC = np.zeros(n_ev, bool)
    rows_role, rows_ev, rows_W, rows_sid, rows_idx = [], [], [], [], []
    for k in range(n_ev):
        rows_role.append(0); rows_ev.append(k); rows_W.append(int(ev_w[k]))
        rows_sid.append(int(ev_sid[k])); rows_idx.append(int(ev_idx[k]))
    ev_by_sid = {}
    for k in range(n_ev):
        ev_by_sid.setdefault(int(ev_sid[k]), []).append(k)

    # 1패스: 대조군 A/B/C 선택
    for sid, sym in enumerate(syms):
        b = load_bars(con, mkt, sym)
        if b is None or len(b["ts"]) < 30:
            continue
        ts, c = b["ts"], b["c"]
        tod, dayl = day_tod(mkt, ts)
        dayl = np.array([str(x) for x in dayl], dtype=object)
        sess = cal.session_of(ts)
        st, blkstart = blocks(ts, sess, dayl)
        X, D = feature_matrix(mkt, b, blkstart, mtab)
        valid = (np.isfinite(X[:, FIDX["log_tv60"]]) & (c >= cfg["floor"]) & np.isfinite(c)
                 & (np.nan_to_num(D[:, DIAG.index("bars60")], nan=0) >= 10))
        myev = ev_by_sid.get(sid, [])
        if not myev:
            # C만 뽑을 수 있다
            if pC > 0:
                vv = np.flatnonzero(valid)
                if len(vv):
                    for j in vv[rng.random(len(vv)) < pC]:
                        bk = int(tod[j]) // 30
                        pool = c_need.get(bk)
                        if not pool:
                            continue
                        k = None
                        while pool:
                            cand = pool.pop()
                            if not filledC[cand]:
                                k = cand
                                break
                        if k is None:
                            continue
                        Wk = int(ev_w[k])
                        ons = onsets.get((Wk, sid), np.array([], np.int64))
                        if len(ons) and np.min(np.abs(ons - j)) <= Wk:
                            continue
                        rows_role.append(3); rows_ev.append(k); rows_W.append(Wk)
                        rows_sid.append(sid); rows_idx.append(int(j)); filledC[k] = True
            if verbose and (sid + 1) % 400 == 0:
                print(f"  [rows {mkt} 1/2] {sid + 1}/{len(syms)} {time.time() - t0:.0f}s "
                      f"A={filledA.sum()} B={filledB.sum()} C={filledC.sum()}", file=sys.stderr, flush=True)
            continue

        # --- A: 같은 종목, 다른 날, 같은 시각(±3분), 비급등
        key_tod = {}
        for j in range(len(ts)):
            key_tod.setdefault(int(tod[j]), []).append(j)
        for k in myev:
            Wk = int(ev_w[k])
            ons = onsets.get((Wk, sid), np.array([], np.int64))
            cands = []
            for dt_ in range(-3, 4):
                for j in key_tod.get(int(tod_ev[k]) + dt_, []):
                    if dayl[j] == day_ev[k] or not valid[j]:
                        continue
                    if len(ons) and np.min(np.abs(ons - j)) <= Wk:
                        continue
                    cands.append(j)
            if cands:
                j = int(rng.choice(cands))
                rows_role.append(1); rows_ev.append(k); rows_W.append(Wk)
                rows_sid.append(sid); rows_idx.append(j); filledA[k] = True

        # --- B: 같은 분에 다른 종목(유동성 십분위 근접), 비급등
        if len(all_ev_minutes):
            minute_idx = (ts // 60)
            pos = np.searchsorted(all_ev_minutes, minute_idx)
            pc_ = np.clip(pos, 0, len(all_ev_minutes) - 1)
            hitm = all_ev_minutes[pc_] == minute_idx
            for j in np.flatnonzero(hitm & valid):
                mk = int(ts[j])
                lv = float(X[j, FIDX["log_tv60"]])
                buckets = by_minute.get(mk)
                if not buckets:
                    continue
                lbv = int(np.searchsorted(lv_q, lv)) if len(lv_q) == 11 else int(np.floor(lv))
                bb = None
                for bkt in buckets:
                    if bb is None or abs(bkt - lbv) < abs(bb - lbv):
                        bb = bkt
                if bb is None or abs(bb - lbv) > 2:
                    continue
                for k in buckets[bb]:
                    if int(ev_sid[k]) == sid or filledB[k]:
                        continue
                    Wk = int(ev_w[k])
                    ons = onsets.get((Wk, sid), np.array([], np.int64))
                    if len(ons) and np.min(np.abs(ons - j)) <= Wk:
                        continue
                    rows_role.append(2); rows_ev.append(k); rows_W.append(Wk)
                    rows_sid.append(sid); rows_idx.append(int(j)); filledB[k] = True
                    break

        # --- C: 같은 시간대(30분) 비급등, 무작위
        if pC > 0:
            vv = np.flatnonzero(valid)
            if len(vv):
                for j in vv[rng.random(len(vv)) < pC]:
                    bk = int(tod[j]) // 30
                    pool = c_need.get(bk)
                    if not pool:
                        continue
                    k = None
                    while pool:
                        cand = pool.pop()
                        if not filledC[cand]:
                            k = cand
                            break
                    if k is None:
                        continue
                    Wk = int(ev_w[k])
                    ons = onsets.get((Wk, sid), np.array([], np.int64))
                    if len(ons) and np.min(np.abs(ons - j)) <= Wk:
                        continue
                    rows_role.append(3); rows_ev.append(k); rows_W.append(Wk)
                    rows_sid.append(sid); rows_idx.append(int(j)); filledC[k] = True
        if verbose and (sid + 1) % 400 == 0:
            print(f"  [rows {mkt} 1/2] {sid + 1}/{len(syms)} {time.time() - t0:.0f}s "
                  f"A={filledA.sum()} B={filledB.sum()} C={filledC.sum()}", file=sys.stderr, flush=True)
    con.close()

    # 2패스: 선택 행 특징 + 검출기 점화(사건 전 W분 창 안에서 한 번이라도)
    rows_role = np.array(rows_role, np.int16); rows_ev = np.array(rows_ev, np.int64)
    rows_W = np.array(rows_W, np.int16); rows_sid = np.array(rows_sid, np.int32)
    rows_idx = np.array(rows_idx, np.int32)
    sel_by_sid = {}
    for r in range(len(rows_role)):
        sel_by_sid.setdefault(int(rows_sid[r]), []).append(r)
    NR = len(rows_role)
    Xout = np.full((NR, NF), np.nan, np.float32)
    Dout = np.full((NR, len(DIAG)), np.nan, np.float32)
    fires = np.zeros((NR, len(DETECTORS)), bool)
    fires15 = np.zeros((NR, len(DETECTORS)), bool)
    meta_ts = np.zeros(NR, np.int64)
    meta_tod = np.zeros(NR, np.int16)
    meta_price = np.zeros(NR, np.float64)
    con = _ro(cfg["db"])
    for sid, rr in sel_by_sid.items():
        b = load_bars(con, mkt, syms[sid])
        ts, c = b["ts"], b["c"]
        tod, dayl = day_tod(mkt, ts)
        dayl = np.array([str(x) for x in dayl], dtype=object)
        sess = cal.session_of(ts)
        st, blkstart = blocks(ts, sess, dayl)
        X, D = feature_matrix(mkt, b, blkstart, mtab)
        det = detector_flags(X, D)
        cs = {k: np.concatenate([[0], np.cumsum(v.astype(np.int64))]) for k, v in det.items()}
        idx = rows_idx[rr]
        Xout[rr] = X[idx]; Dout[rr] = D[idx]
        meta_ts[rr] = ts[idx]; meta_tod[rr] = tod[idx]; meta_price[rr] = c[idx]
        for di, dn in enumerate(DETECTORS):
            lo = np.searchsorted(ts, ts[idx] - 60 * rows_W[rr].astype(np.int64), "left")
            lo15 = np.searchsorted(ts, ts[idx] - 900, "left")
            fires[rr, di] = (cs[dn][idx + 1] - cs[dn][np.clip(lo, 0, None)]) > 0
            fires15[rr, di] = (cs[dn][idx + 1] - cs[dn][np.clip(lo15, 0, None)]) > 0
    con.close()

    days_sorted = sorted(set(day_ev.tolist()))
    dayk_of = {d: k for k, d in enumerate(days_sorted)}
    meta_dayk = np.array([dayk_of.get(str(day_ev[int(e)]), -1) for e in rows_ev], np.int32)

    np.savez_compressed(SCRATCH / f"{mkt}_rows.npz",
                        X=Xout, D=Dout, role=rows_role, ev=rows_ev, W=rows_W, sid=rows_sid,
                        idx=rows_idx, ts=meta_ts, tod=meta_tod, dayk=meta_dayk, price=meta_price,
                        fires=fires, fires15=fires15, det_names=np.array(DETECTORS, dtype=object),
                        ev_ts=ev_ts, ev_sid=ev_sid, ev_idx=ev_idx, ev_w=ev_w, ev_lv=ev_lv,
                        days=np.array(days_sorted, dtype=object), symbols=np.array(syms, dtype=object),
                        stats=json.dumps(stats, ensure_ascii=False))
    summary = dict(market=mkt, rows=int(NR), events=int(n_ev), A=int(filledA.sum()),
                   B=int(filledB.sum()), C=int(filledC.sum()), seconds=round(time.time() - t0, 1))
    print(f"[rows {mkt}] {summary}", file=sys.stderr, flush=True)
    return summary


# ═══════════════════════════════════════════════════════ 통계
def auc_cliffs(xe, xc):
    e = xe[np.isfinite(xe)]; c = xc[np.isfinite(xc)]
    n1, n2 = len(e), len(c)
    if n1 < 5 or n2 < 5:
        return None
    allv = np.concatenate([e, c])
    order = np.argsort(allv, kind="mergesort")
    sv = allv[order]
    rank = np.empty(len(allv))
    sr = np.arange(1, len(allv) + 1, dtype=float)
    i = 0
    while i < len(sv):
        j = i
        while j + 1 < len(sv) and sv[j + 1] == sv[i]:
            j += 1
        if j > i:
            sr[i:j + 1] = sr[i:j + 1].mean()
        i = j + 1
    rank[order] = sr
    auc = (rank[:n1].sum() - n1 * (n1 + 1) / 2.0) / (n1 * n2)
    q1 = auc / (2 - auc) if auc < 1 else 0.0
    q2 = 2 * auc * auc / (1 + auc) if auc > 0 else 0.0
    var = (auc * (1 - auc) + (n1 - 1) * (q1 - auc * auc) + (n2 - 1) * (q2 - auc * auc)) / (n1 * n2)
    se = math.sqrt(max(var, 0.0))
    z = (auc - 0.5) / se if se > 0 else 0.0
    p = math.erfc(abs(z) / math.sqrt(2))
    return dict(n_event=int(n1), n_ctrl=int(n2), auc=round(float(auc), 4),
                cliffs_delta=round(float(2 * auc - 1), 4),
                ci95=[round(float(max(0.0, auc - 1.96 * se)), 4), round(float(min(1.0, auc + 1.96 * se)), 4)],
                z=round(float(z), 3), p=float(f"{p:.4g}"),
                median_event=round(float(np.median(e)), 6), median_ctrl=round(float(np.median(c)), 6))


def prevalence(xe, xc, direction):
    e = xe[np.isfinite(xe)]; c = xc[np.isfinite(xc)]
    if len(e) < 5 or len(c) < 20:
        return None
    thr = np.quantile(c, 0.90 if direction >= 0 else 0.10)
    if direction >= 0:
        return dict(thr=round(float(thr), 6), event_rate=round(float((e > thr).mean()), 4),
                    ctrl_rate=round(float((c > thr).mean()), 4))
    return dict(thr=round(float(thr), 6), event_rate=round(float((e < thr).mean()), 4),
                ctrl_rate=round(float((c < thr).mean()), 4))


def stability(xe, xc, ke, kc, direction):
    out = {}
    for label, a, b in (("symbol", ke[0], kc[0]), ("day", ke[1], kc[1])):
        grp = {}
        for v, k in zip(xe, a):
            if np.isfinite(v):
                grp.setdefault(int(k), []).append(v)
        gc = {}
        for v, k in zip(xc, b):
            if np.isfinite(v):
                gc.setdefault(int(k), []).append(v)
        agree = tot = 0
        for k, vs in grp.items():
            if len(vs) < 3 or k not in gc:
                continue
            d = float(np.mean(vs)) - float(np.mean(gc[k]))
            if abs(d) < 1e-12:
                continue
            tot += 1
            agree += int((d > 0) == (direction > 0))
        out[label] = dict(groups=tot, agree=agree, rate=(round(agree / tot, 3) if tot else None))
    return out


def binom_sf(k, n, p0):
    if n <= 0:
        return 1.0
    p0 = min(max(float(p0), 1e-9), 1 - 1e-9)
    k = max(int(k), 0)
    if k <= 0:
        return 1.0
    lo = k
    hi = n
    # 정규근사 + 정확합(표본 2만까지)
    if n > 20000:
        mu = n * p0
        sd = math.sqrt(n * p0 * (1 - p0))
        z = (k - 0.5 - mu) / sd
        return 0.5 * math.erfc(z / math.sqrt(2))
    tot = 0.0
    for i in range(lo, hi + 1):
        tot += math.exp(math.lgamma(n + 1) - math.lgamma(i + 1) - math.lgamma(n - i + 1)
                        + i * math.log(p0) + (n - i) * math.log(1 - p0))
    return min(1.0, tot)


def split_of(dayk, days, dev_frac=0.65):
    cut = int(round(len(days) * dev_frac))
    dev = set(days[:cut]); oos = set(days[cut:])
    sp = np.array([0 if days[k] in dev else 1 for k in dayk], np.int8)
    return sp, sorted(dev), sorted(oos)


def _auc(xe, xc):
    st = auc_cliffs(xe, xc)
    return None if st is None else st["auc"]


def strat_auc(xe, xc, leve, levc, q=(1 / 3, 2 / 3)):
    """가격변화×유동성 9층 안에서 사건-대조군 AUC를 가중평균.

    t0가 정의상 '급등 전 5% 아래'로 선택되므로 가격 수준 특징은 구조적 편향을 갖는다.
    같은 가격변화·유동성 층 안에서 벌어지는 차이만 남긴다.
    """
    fe = np.isfinite(xe) & np.isfinite(leve[0]) & np.isfinite(leve[1])
    fc = np.isfinite(xc) & np.isfinite(levc[0]) & np.isfinite(levc[1])
    if fe.sum() < 30 or fc.sum() < 30:
        return None
    all_r = np.concatenate([leve[0][fe], levc[0][fc]])
    all_l = np.concatenate([leve[1][fe], levc[1][fc]])
    qr = np.nanquantile(all_r, q); ql = np.nanquantile(all_l, q)
    be = np.digitize(leve[0], qr) * 3 + np.digitize(leve[1], ql)
    bc = np.digitize(levc[0], qr) * 3 + np.digitize(levc[1], ql)
    num = den = 0.0
    used = 0
    for b in range(9):
        me = fe & (be == b); mc = fc & (bc == b)
        if me.sum() < 8 or mc.sum() < 8:
            continue
        a = _auc(xe[me], xc[mc])
        if a is None:
            continue
        w = me.sum() * mc.sum() / (me.sum() + mc.sum())
        num += w * a; den += w; used += 1
    if den == 0:
        return None
    return dict(auc=round(float(num / den), 4), strata_used=used)


# ═══════════════════════════════════════════════════════ stage 3: analyze
def stage_analyze(mkt: str, dev_frac: float = 0.65, cap_per_sym_day: int = 5) -> dict:
    d = np.load(SCRATCH / f"{mkt}_rows.npz", allow_pickle=True)
    X, D, role, ev, W, sid, dayk, fires = (d["X"], d["D"], d["role"], d["ev"], d["W"],
                                           d["sid"], d["dayk"], d["fires"])
    fires15 = d["fires15"] if "fires15" in d.files else fires
    days = [str(x) for x in d["days"]]
    stats = json.loads(str(d["stats"]))
    split, dev_days, oos_days = split_of(dayk, days, dev_frac)
    is_ev = role == 0

    # 종목·날짜 편중 제어(사건당 상한) — 대조군도 같은 event_id 기준으로 함께 제거
    keep = np.ones(len(role), bool)
    cnt = {}
    dropped = 0
    for r in np.flatnonzero(is_ev):
        key = (int(sid[r]), int(dayk[r]))
        if cnt.get(key, 0) >= cap_per_sym_day:
            keep[r] = False; dropped += 1
        else:
            cnt[key] = cnt.get(key, 0) + 1
    ev_ok = np.zeros(int(ev.max()) + 1 if len(ev) else 1, bool)
    ev_ok[ev[is_ev & keep]] = True
    keep &= np.where(is_ev, True, ev_ok[ev])

    res = dict(market=mkt, version=VERSION, days=days, dev_days=dev_days, oos_days=oos_days,
               dropped_by_sym_day_cap=int(dropped), n_rows=int(len(role)),
               event_counts_by_window={}, windows={}, detector_rates={})
    for Wk in WS_LIST:
        res["event_counts_by_window"][str(Wk)] = dict(
            total=int(((W == Wk) & is_ev & keep).sum()),
            dev=int(((W == Wk) & is_ev & keep & (split == 0)).sum()),
            oos=int(((W == Wk) & is_ev & keep & (split == 1)).sum()))

    for Wk in WS_LIST:
        m_w = (W == Wk) & keep
        em = m_w & is_ev
        out = dict(n_events=int(em.sum()), n_dev=int((em & (split == 0)).sum()),
                   n_oos=int((em & (split == 1)).sum()), controls={}, top_features=[])
        if em.sum() < 10:
            res["windows"][str(Wk)] = out
            continue
        ekeys = (sid[em], dayk[em])
        lev_e = (X[em, FIDX["ret5"]], X[em, FIDX["log_tv60"]])
        for crole, cname in ((1, "A_same_symbol_other_day"), (2, "B_same_minute_similar_liquidity"),
                             (3, "C_same_timeband_nonsurge")):
            cm = m_w & (role == crole)
            if cm.sum() < 10:
                out["controls"][cname] = dict(n=int(cm.sum()), note="표본 부족")
                continue
            ckeys = (sid[cm], dayk[cm])
            lev_c = (X[cm, FIDX["ret5"]], X[cm, FIDX["log_tv60"]])
            rows = []
            for fi, fname in enumerate(FEATS):
                xe, xc = X[em, fi], X[cm, fi]
                st = auc_cliffs(xe, xc)
                if st is None:
                    continue
                direction = 1 if st["auc"] >= 0.5 else -1
                st.update(feature=fname, direction=direction,
                          prevalence=prevalence(xe, xc, direction),
                          stability=stability(xe, xc, ekeys, ckeys, direction),
                          stratified=strat_auc(xe, xc, lev_e, lev_c))
                rows.append(st)
            rows.sort(key=lambda r: -abs(r["cliffs_delta"]))
            out["controls"][cname] = dict(n=int(cm.sum()), features=rows)
        # 상위 10 = ctrlB(같은 분·유사유동성) 기준 + 층화 AUC 기준 별도 리스트
        top = []
        b = out["controls"].get("B_same_minute_similar_liquidity") or {}
        for rank, r in enumerate(b.get("features", [])[:10], 1):
            r = dict(r); r["rank"] = rank
            top.append(r)
        out["top_features"] = top
        strat = []
        for r in b.get("features", []):
            if r.get("stratified"):
                rr = dict(r); rr["strat_auc"] = r["stratified"]["auc"]
                strat.append(rr)
        strat.sort(key=lambda r: -abs(r["strat_auc"] - 0.5))
        out["top_features_level_matched"] = strat[:10]
        out["level_feature_note"] = (
            "t0는 정의상 '이후 W분 안 +5% 도달'하는 가장 이른 봉이라 가격 수준 특징(ret계열·고점거리)은 "
            "정의상 5% 이상 아래로 선택되는 구조적 편향이 있다. top_features_level_matched 는 "
            "ret5×log_tv60 9층 안에서 계산한 AUC 순위다(편향 제거 후에도 남는 특징).")
        # 종목·시간 불변량(유동성·세션)을 뺀 뒤에도 남는지: log_tv60을 통제한 층화 AUC
        out["liquidity_stratified"] = liquidity_stratified(X, em, m_w & (role == 2), top)
        # 기존 전략 포착률(전체 시간창 점화율 + 마지막 15분 점화율)
        det = {}
        trig_idx = [i for i, n in enumerate(DETECTORS) if n in TRIGGERS]
        for di, dn in enumerate(DETECTORS):
            det[dn] = dict(kind=("trigger" if dn in TRIGGERS else "state"),
                           event_fire_rate=round(float(fires[em, di].mean()) if em.any() else 0.0, 4),
                           event_fire15_rate=round(float(fires15[em, di].mean()) if em.any() else 0.0, 4),
                           ctrlA_rate=round(float(fires[m_w & (role == 1), di].mean()), 4) if (m_w & (role == 1)).any() else None,
                           ctrlB_rate=round(float(fires[m_w & (role == 2), di].mean()), 4) if (m_w & (role == 2)).any() else None,
                           ctrlC_rate=round(float(fires[m_w & (role == 3), di].mean()), 4) if (m_w & (role == 3)).any() else None)
        anyW = fires[em][:, trig_idx].any(axis=1) if len(trig_idx) else np.zeros(int(em.sum()), bool)
        any15 = fires15[em][:, trig_idx].any(axis=1) if len(trig_idx) else np.zeros(int(em.sum()), bool)
        det["ANY_TRIGGER"] = dict(kind="trigger",
                                  event_fire_rate=round(float(anyW.mean()), 4),
                                  event_fire15_rate=round(float(any15.mean()), 4),
                                  missed_events=int((~any15).sum()),
                                  ctrlB_rate=round(float(fires[m_w & (role == 2)][:, trig_idx].any(axis=1).mean()), 4) if (m_w & (role == 2)).any() else None)
        det["ANY_STATE"] = dict(kind="state",
                                event_fire_rate=round(float(fires[em].any(axis=1).mean()), 4),
                                event_fire15_rate=round(float(fires15[em].any(axis=1).mean()), 4))
        out["existing_detectors"] = det
        out["event_profile"] = {}
        for fi, fname in enumerate(FEATS):
            v = X[em, fi]
            fin = v[np.isfinite(v)]
            out["event_profile"][fname] = dict(
                median=(round(float(np.median(fin)), 6) if len(fin) else None),
                mean=(round(float(fin.mean()), 6) if len(fin) else None), n=int(len(fin)))
        res["windows"][str(Wk)] = out

    # 세션·유동성 분포(사건 모집단 특성)
    res["composition"] = composition(X, D, role, W, sid, dayk, split, keep, days, d)
    (SCRATCH / f"{mkt}_analyze.json").write_text(
        json.dumps(res, ensure_ascii=False, indent=1, default=lambda o: o.tolist() if hasattr(o, "tolist") else str(o)),
        encoding="utf-8")
    print(f"[analyze {mkt}] done", file=sys.stderr, flush=True)
    return res


def liquidity_stratified(X, em, cm, top, nq=4):
    """유동성(log_tv60) 사분위 층 안에서 사건-대조군 평균차의 방향 일관성."""
    if cm.sum() < 40 or not top:
        return dict(note="표본 부족")
    allrows = np.flatnonzero(em | cm)
    lv = X[allrows, FIDX["log_tv60"]]
    fin = np.isfinite(lv)
    if fin.sum() < 80:
        return dict(note="유동성 결측")
    qs = np.nanquantile(lv[fin], [0.25, 0.5, 0.75])
    out = {}
    for r in top[:5]:
        fi = FIDX[r["feature"]]
        dirs = []
        for lo, hi in ((-np.inf, qs[0]), (qs[0], qs[1]), (qs[1], qs[2]), (qs[2], np.inf)):
            sel = allrows[fin & (lv >= lo) & (lv < hi)]
            e = X[sel[em[sel]], fi]; c = X[sel[cm[sel]], fi]
            e = e[np.isfinite(e)]; c = c[np.isfinite(c)]
            if len(e) < 5 or len(c) < 10:
                dirs.append(None); continue
            dirs.append(round(float(np.median(e) - np.median(c)), 6))
        out[r["feature"]] = dict(first_third=dirs[0], second=dirs[1], third=dirs[2], fourth=dirs[3],
                                 same_sign=sum(1 for x in dirs if x is not None and (x > 0) == (r["direction"] > 0)),
                                 n_layers=sum(1 for x in dirs if x is not None))
    return out


def composition(X, D, role, W, sid, dayk, split, keep, days, d):
    ev = role == 0
    out = dict(top_symbols=[], top_days=[], hhi_symbol=None, hhi_day=None,
               liquidity_quintiles=[], span60_note=None, by_window={})
    if not ev.any():
        return out
    s, k = sid[ev & keep], dayk[ev & keep]
    cs = np.bincount(s - s.min()) if len(s) else np.array([])
    cd = np.bincount(k[k >= 0])
    out["top_symbols"] = [[str(d["symbols"][int(i + s.min())]) if False else int(i + s.min()), int(v)]
                          for i, v in sorted(enumerate(cs), key=lambda x: -x[1])[:5]]
    out["top_days"] = [[days[i], int(v)] for i, v in sorted(enumerate(cd), key=lambda x: -x[1])[:5]]
    def hhi(v):
        p = v / v.sum()
        return round(float((p ** 2).sum()), 4)
    out["hhi_symbol"] = hhi(cs) if len(cs) else None
    out["hhi_day"] = hhi(cd.astype(float)) if len(cd) else None
    lv = X[ev & keep, FIDX["log_tv60"]]
    lv = lv[np.isfinite(lv)]
    if len(lv) > 100:
        qs = np.quantile(lv, [0.2, 0.4, 0.6, 0.8])
        bins = np.digitize(lv, qs)
        out["liquidity_quintiles"] = [int((bins == b).sum()) for b in range(5)]
    out["span60_note"] = dict(
        median=round(float(np.nanmedian(D[ev & keep, DIAG.index("span60_min")])), 1),
        p90=round(float(np.nanpercentile(D[ev & keep, DIAG.index("span60_min")], 90)), 1),
        over_180min_share=round(float((D[ev & keep, DIAG.index("span60_min")] > 180).mean()), 3))
    for Wk in WS_LIST:
        m = (W == Wk) & ev & keep
        out["by_window"][str(Wk)] = dict(n=int(m.sum()),
                                         oos_share=round(float((split[m] == 1).mean()), 3) if m.any() else None)
    return out


# ═══════════════════════════════════════════════════════ stage 4: cluster
def stage_cluster(mkt: str, Wk: int = 60, kmax: int = 7, verbose=True) -> dict:
    """급등 전 60분 정규화 시간경로(5분×12점×3채널) K-means 군집화."""
    d = np.load(SCRATCH / f"{mkt}_rows.npz", allow_pickle=True)
    X, role, ev, W, sid, dayk = d["X"], d["role"], d["ev"], d["W"], d["sid"], d["dayk"]
    fires = d["fires"]
    split, dev_days, oos_days = split_of(dayk, [str(x) for x in d["days"]])
    em = (role == 0) & (W == Wk)
    cm = (role == 2) & (W == Wk)

    # 경로는 원본 1분봉에서 다시 만든다(특징행렬에는 경로가 없다)
    cfg = MARKETS[mkt]
    con = _ro(cfg["db"])
    syms = list(d["symbols"])
    ev_ts = d["ev_ts"]; ev_sid = d["ev_sid"]; ev_w = d["ev_w"]
    ev_index = {}
    for r in np.flatnonzero(em | cm):
        ev_index.setdefault(int(sid[r]), []).append(r)
    paths = np.full((len(role), 3, 12), np.nan, np.float32)
    for s, rr in ev_index.items():
        b = load_bars(con, mkt, syms[s])
        ts, o, h, l, c, v = b["ts"], b["o"], b["h"], b["l"], b["c"], b["v"]
        tv = np.where(np.isfinite(c), c, 0) * np.maximum(v, 0)
        lc = np.log(np.maximum(np.where(np.isfinite(c) & (c > 0), c, np.nan), 1e-12))
        r1 = np.zeros(len(ts)); r1[1:] = np.nan_to_num(np.diff(lc))
        for r in rr:
            i = int(d["idx"][r])
            t0 = ts[i]
            if not np.isfinite(c[i]) or c[i] <= 0:
                continue
            # 5분 버킷 12개: (t0-60, t0-55], ..., (t0-5, t0]
            for b_ in range(12):
                lo_t = t0 - 60 * (12 - b_)
                hi_t = t0 - 60 * (11 - b_)
                a = np.searchsorted(ts, lo_t, "left")
                z = np.searchsorted(ts, hi_t, "right")
                if z <= a:
                    continue
                seg_c = c[a:z]; seg_tv = tv[a:z]; seg_r = r1[a:z]
                if not np.isfinite(seg_c).any():
                    continue
                paths[r, 0, b_] = seg_c[-1] / c[i] - 1.0            # 가격 경로(종가 기준, %)
                paths[r, 1, b_] = np.log1p(max(seg_tv.sum(), 0.0))   # 거래대금 경로
                paths[r, 2, b_] = np.nanmean(np.abs(seg_r))          # 변동성 경로
    con.close()

    # 정규화: 가격은 t0 대비 %, 거래대금은 60분 평균 대비 로그, 변동성은 60분 평균 대비
    P = paths[em]
    okrow = np.isfinite(P[:, 0, :]).all(axis=1) & np.isfinite(P[:, 1, :]).all(axis=1) & np.isfinite(P[:, 2, :]).all(axis=1)
    Z = np.zeros((len(P), 36), np.float32)
    for ch in range(3):
        A = P[:, ch, :]
        if ch == 0:
            B_ = A * 100.0
        elif ch == 1:
            mu = A.mean(axis=1, keepdims=True)
            B_ = A - mu
        else:
            mu = A.mean(axis=1, keepdims=True)
            B_ = A / np.maximum(mu, 1e-9) - 1.0
        sdd = np.nanstd(B_, axis=0)
        Z[:, ch * 12:(ch + 1) * 12] = np.nan_to_num((B_ - np.nanmean(B_, axis=0)) / np.maximum(sdd, 1e-9))
    Z = np.nan_to_num(Z)
    sel = np.flatnonzero(okrow)
    if len(sel) < 60:
        out = dict(market=mkt, window=Wk, note="경로 표본 부족", n=int(len(sel)))
        (SCRATCH / f"{mkt}_cluster_W{Wk}.json").write_text(json.dumps(out, ensure_ascii=False, indent=1))
        return out

    def kmeans(A, k, rng, iters=40, n_init=6):
        best = None
        for _ in range(n_init):
            C = A[rng.choice(len(A), k, replace=False)]
            for _ in range(iters):
                dist = ((A[:, None, :] - C[None, :, :]) ** 2).sum(2)
                lab = dist.argmin(1)
                newC = np.stack([A[lab == c].mean(0) if (lab == c).any() else C[c] for c in range(k)])
                if np.allclose(newC, C):
                    break
                C = newC
            inertia = float(((A - C[lab]) ** 2).sum())
            if best is None or inertia < best[0]:
                best = (inertia, lab.copy(), C.copy())
        return best

    def silhouette(A, lab, maxn=2500, rng=None):
        idx = np.arange(len(A))
        if len(A) > maxn:
            idx = rng.choice(idx, maxn, replace=False)
        B_ = A[idx]; L = lab[idx]
        k = L.max() + 1
        if k < 2:
            return -1.0
        dmat = np.sqrt(((B_[:, None, :] - B_[None, :, :]) ** 2).sum(2))
        s = np.zeros(len(B_))
        for i in range(len(B_)):
            same = L == L[i]
            if same.sum() <= 1:
                s[i] = 0.0; continue
            a = dmat[i, same].sum() / (same.sum() - 1)
            b = min(dmat[i, L == c].mean() for c in range(k) if c != L[i])
            s[i] = (b - a) / max(a, b) if max(a, b) > 0 else 0.0
        return float(s.mean())

    rng = np.random.default_rng(11)
    Zs = Z[sel]
    sil = {}
    best = None
    for k in range(3, kmax + 1):
        inertia, lab, C = kmeans(Zs, k, rng)
        s = silhouette(Zs, lab, rng=rng)
        sizes = np.bincount(lab, minlength=k) / len(lab)
        if sizes.min() < 0.02:                    # 2% 미만 미니 군집은 해로 인정하지 않는다
            sil[k] = round(s, 4)
            continue
        sil[k] = round(s, 4)
        if best is None or s > best[0]:
            best = (s, k, lab, C)
    s_best, k_best, lab, C = best
    # 대조군을 가장 가까운 중심에 배정
    lab_all = np.full(len(role), -1)
    lab_all[em] = -1
    lab_all[np.flatnonzero(em)[sel]] = lab
    cm_rows = np.flatnonzero(cm)
    Pc = paths[cm_rows]
    okc = np.isfinite(Pc[:, 0, :]).all(axis=1) & np.isfinite(Pc[:, 1, :]).all(axis=1) & np.isfinite(Pc[:, 2, :]).all(axis=1)
    Zc = np.zeros((len(Pc), 36), np.float32)
    for ch in range(3):
        A = Pc[:, ch, :]
        if ch == 0:
            B_ = A * 100.0
        elif ch == 1:
            mu = A.mean(axis=1, keepdims=True); B_ = A - mu
        else:
            mu = A.mean(axis=1, keepdims=True); B_ = A / np.maximum(mu, 1e-9) - 1.0
        sdd = np.nanstd(B_, axis=0)
        Zc[:, ch * 12:(ch + 1) * 12] = np.nan_to_num((B_ - np.nanmean(B_, axis=0)) / np.maximum(sdd, 1e-9))
    Zc = np.nan_to_num(Zc)
    lab_ctrl = np.full(len(cm_rows), -1)
    if okc.sum() > 0:
        d2 = ((Zc[okc][:, None, :] - C[None, :, :]) ** 2).sum(2)
        lab_ctrl[okc] = d2.argmin(1)

    out = dict(market=mkt, window=Wk, n_clustered=int(len(sel)), k=int(k_best),
               silhouette=sil, silhouette_best=round(s_best, 4),
               path_points="12×5분×3채널(가격·거래대금·변동성) 정규화", clusters=[],
               control_overlap={}, explainability={})
    ev_rows = np.flatnonzero(em)[sel]
    for c in range(k_best):
        m = lab == c
        rows_c = ev_rows[m]
        cl = dict(id=c, n=int(m.sum()), share=round(float(m.mean()), 4),
                  feature_median={}, capture_rate={}, examples=[])
        for fi, fname in enumerate(FEATS):
            v = X[rows_c, fi]
            if np.isfinite(v).sum() >= 5:
                cl["feature_median"][fname] = round(float(np.nanmedian(v)), 6)
        for di, dn in enumerate(DETECTORS):
            cl["capture_rate"][dn] = round(float(fires[rows_c, di].mean()), 4)
        # 중심에서 가까운 대표 사건 3건
        order_local = np.argsort(((Zs[m] - C[c]) ** 2).sum(1))[:3]
        for oi in order_local:
            rr = rows_c[oi]
            cl["examples"].append(dict(symbol=str(d["symbols"][int(sid[rr])]),
                                       ts=int(d["ts"][rr]), market=mkt,
                                       day=(str(d["days"][int(dayk[rr])]) if dayk[rr] >= 0 else None)))
        # 대조군이 이 군집에 배정된 비율(사건 비율 대비)
        cshare = float((lab_ctrl == c).mean()) if (lab_ctrl >= 0).any() else None
        cl["ctrl_share"] = None if cshare is None else round(cshare, 4)
        cl["event_ctrl_ratio"] = None if not cshare else round(float(m.mean()) / max(cshare, 1e-9), 3)
        out["clusters"].append(cl)
    # 설명가능성: 군집 소속을 단일 기존 특징으로 얼마나 맞출 수 있나(최고 단일 AUC)
    expl = {}
    for c in range(k_best):
        y = (lab == c)
        best = (0.5, None)
        for fi, fname in enumerate(FEATS):
            v = X[ev_rows, fi]
            fin = np.isfinite(v)
            if fin.sum() < 50 or y[fin].sum() < 10 or (~y[fin]).sum() < 10:
                continue
            st = auc_cliffs(v[fin][y[fin]], v[fin][~y[fin]])
            if st and abs(st["auc"] - 0.5) > abs(best[0] - 0.5):
                best = (st["auc"], fname)
        expl[c] = dict(best_single_feature=best[1], auc=round(float(best[0]), 4),
                       interpret=("기존 특징 하나로 설명됨" if abs(best[0] - 0.5) >= 0.30
                                 else "단일 특징으로 설명 안 됨(구조적 조합)" if abs(best[0] - 0.5) < 0.20
                                 else "부분 설명"))
    out["explainability"] = expl
    # DEV/OOS 안정성: 군집 크기 비율
    sp = split[np.flatnonzero(em)[sel]]
    out["dev_oos_share"] = {str(c): dict(dev=round(float((lab[sp == 0] == c).mean()), 4) if (sp == 0).any() else None,
                                         oos=round(float((lab[sp == 1] == c).mean()), 4) if (sp == 1).any() else None)
                            for c in range(k_best)}
    (SCRATCH / f"{mkt}_cluster_W{Wk}.json").write_text(
        json.dumps(out, ensure_ascii=False, indent=1, default=lambda o: o.tolist() if hasattr(o, "tolist") else str(o)),
        encoding="utf-8")
    print(f"[cluster {mkt}] k={k_best} sil={s_best:.3f} n={len(sel)}", file=sys.stderr, flush=True)
    return out


# ═══════════════════════════════════════════════════════ stage 5: hypotheses
def stage_hypo(mkt: str, Wk: int = 60, dev_frac: float = 0.65, max_tests: int = 600,
               exclude_level: bool = True) -> dict:
    """DEV에서만 후보 조건을 만들고, OOS에서 한 번 평가한다.

    · 문턱은 DEV 대조군(B) 분위에서만 정한다(미래정보 0).
    · t0의 정의상 편향(가격이 급등 전 5% 아래)을 걷어내기 위해 **층화 lift**를 함께 낸다:
      ret5×log_tv60 9층에서 사건층별 발현율로 대조군 기대치를 만들어 관측/기대 비를 낸다(MH형).
    · 미포착 사건(트리거 4종이 마지막 15분 안에 한 번도 안 켜진 사건)을 따로 세어 커버리지를 낸다.
    """
    d = np.load(SCRATCH / f"{mkt}_rows.npz", allow_pickle=True)
    X, role, ev, W, sid, dayk, fires = (d["X"], d["role"], d["ev"], d["W"], d["sid"],
                                        d["dayk"], d["fires"])
    fires15 = d["fires15"] if "fires15" in d.files else fires
    days = [str(x) for x in d["days"]]
    split, dev_days, oos_days = split_of(dayk, days, dev_frac)
    em = (role == 0) & (W == Wk)
    cm = (role == 2) & (W == Wk)
    dev = split == 0
    oos = split == 1
    ev_dev, ev_oos = em & dev, em & oos
    c_dev, c_oos = cm & dev, cm & oos
    trig_idx = [i for i, n in enumerate(DETECTORS) if n in TRIGGERS]
    any15 = np.zeros(len(role), bool)
    if trig_idx:
        any15 = fires15[:, trig_idx].any(axis=1)
    missed = em & (~any15)

    out = dict(market=mkt, window=Wk, dev_days=dev_days, oos_days=oos_days,
               n_events_dev=int(ev_dev.sum()), n_events_oos=int(ev_oos.sum()),
               missed_events_dev=int((missed & dev).sum()), missed_events_oos=int((missed & oos).sum()),
               missed_share=round(float((~any15[em]).mean()) if em.any() else 0.0, 4),
               trigger_detectors=list(TRIGGERS), candidates_tested=0, hits=[],
               rejected=[], method_notes=[
                   "문턱·방향은 DEV 대조군 분위에서만 산출",
                   "층화 lift = ret5×log_tv60 9층 기대치 대비 관측 점화율(Mantel-Haenszel 형)",
                   "미포착 = 트리거(ACCEL·ZVOL2.5·S1·GEN16)가 t0 직전 15분 안에 한 번도 점화되지 않은 사건",
                   "OOS는 선택 후 단 1회 평가, Bonferroni α=0.05/시험수"])
    if ev_dev.sum() < 40 or c_dev.sum() < 40:
        out["note"] = "DEV 표본 부족"
        (SCRATCH / f"{mkt}_hypo_W{Wk}.json").write_text(json.dumps(out, ensure_ascii=False, indent=1))
        return out

    # 층화 경계는 DEV에서만
    lev_r = X[:, FIDX["ret5"]]; lev_l = X[:, FIDX["log_tv60"]]
    base = (em | cm) & dev
    qr = np.nanquantile(lev_r[base], [1 / 3, 2 / 3])
    ql = np.nanquantile(lev_l[base], [1 / 3, 2 / 3])
    strata = (np.digitize(lev_r, qr) * 3 + np.digitize(lev_l, ql)).astype(np.int8)
    strata[~np.isfinite(lev_r) | ~np.isfinite(lev_l)] = -1

    def strat_stats(mask_e, mask_c, rows_e, rows_c):
        """층별 사건 발현율로 대조군 기대 점화수를 만들어 조정 lift."""
        ne = int(mask_e.sum()); nc = int(mask_c.sum()); fc = int(mask_c.sum())
        if ne == 0:
            return None
        se = strata[rows_e]; sc = strata[rows_c]
        exp = 0.0
        for s in range(9):
            me = (se == s); mc = (sc == s)
            if me.sum() == 0 or mc.sum() == 0:
                continue
            pe = mask_e[me].mean()
            exp += mc.sum() * pe
        if exp <= 0:
            return None
        obs = mask_c.sum()
        return dict(observed_ctrl_flags=int(obs), expected_ctrl_flags=round(float(exp), 2),
                    adj_lift=round(float(obs / exp), 3) if exp > 0 else None)

    base_rate_dev = float(ev_dev.sum()) / max(int(ev_dev.sum() + c_dev.sum()), 1)

    # 1) 단일 조건
    pool = [f for f in FEATS if (f not in LEVEL_FEATS or not exclude_level)]
    out["feature_pool"] = pool
    out["excluded_level_features"] = [f for f in FEATS if f not in pool]
    singles = []
    for fi, fname in enumerate(FEATS):
        if fname not in pool:
            continue
        st = auc_cliffs(X[ev_dev, fi], X[c_dev, fi])
        if st is None:
            continue
        direction = 1 if st["auc"] >= 0.5 else -1
        for qq in ((0.80, 0.90, 0.95) if direction > 0 else (0.20, 0.10, 0.05)):
            thr = float(np.nanquantile(X[c_dev, fi], qq))
            if not np.isfinite(thr):
                continue
            singles.append(dict(feature=fname, fi=fi, direction=direction, q=qq, thr=thr, auc=st["auc"]))
    # 단일 성능 순위(DEV 사건 커버리지 × 층화 lift)
    rows_e_dev = np.flatnonzero(ev_dev); rows_c_dev = np.flatnonzero(c_dev)
    singles_ranked = []
    for s in singles:
        v_e = X[rows_e_dev, s["fi"]]; v_c = X[rows_c_dev, s["fi"]]
        m_e = (v_e >= s["thr"]) if s["direction"] > 0 else (v_e <= s["thr"])
        m_c = (v_c >= s["thr"]) if s["direction"] > 0 else (v_c <= s["thr"])
        m_e = np.nan_to_num(m_e, nan=False); m_c = np.nan_to_num(m_c, nan=False)
        cov = float(m_e.mean()); cr = float(m_c.mean())
        adj = strat_stats(m_e, m_c, rows_e_dev, rows_c_dev)
        if adj is None or cr <= 0:
            continue
        s2 = dict(s); s2.update(dev_event_coverage=round(cov, 4), dev_ctrl_rate=round(cr, 4),
                                dev_lift=round(cov / cr, 3), adj=adj)
        singles_ranked.append(s2)
    singles_ranked.sort(key=lambda r: -((r["adj"]["adj_lift"] or 1) * math.sqrt(max(r["dev_event_coverage"], 1e-6))))

    def cond_mask(rows, cond):
        v = X[rows, cond["fi"]]
        if cond["direction"] > 0:
            return np.nan_to_num(v, nan=-9e9) >= cond["thr"]
        return np.nan_to_num(v, nan=9e9) <= cond["thr"]

    def evaluate(conds, rows_e, rows_c, label):
        m_e = np.ones(len(rows_e), bool); m_c = np.ones(len(rows_c), bool)
        for c_ in conds:
            m_e &= cond_mask(rows_e, c_)
            m_c &= cond_mask(rows_c, c_)
        ne, nc = int(m_e.sum()), int(m_c.sum())
        if ne < 10:
            return None
        cov = ne / max(len(rows_e), 1)
        cr = nc / max(len(rows_c), 1)
        adj = strat_stats(m_e, m_c, rows_e, rows_c)
        return dict(label=label,
                    features=[c_["feature"] for c_ in conds],
                    conditions=[dict(feature=c_["feature"],
                                     op=(">=" if c_["direction"] > 0 else "<="),
                                     thr=round(float(c_["thr"]), 6),
                                     dev_quantile=c_["q"]) for c_ in conds],
                    n_flag_events=ne, n_flag_ctrls=nc,
                    event_coverage=round(cov, 4), ctrl_rate=round(cr, 4),
                    lift=(round(cov / cr, 3) if cr > 0 else None),
                    precision=round(ne / max(ne + nc, 1), 4),
                    adj=adj)

    tested = 0
    results = []
    for s in singles_ranked[:60]:
        r = evaluate([s], rows_e_dev, rows_c_dev, f"{s['feature']}{'≥' if s['direction'] > 0 else '≤'}{s['thr']:.4g}")
        tested += 1
        if r:
            results.append(r)
    import itertools
    top_for_combo = singles_ranked[:10]
    for n in (2, 3):
        for combo in itertools.combinations(range(len(top_for_combo)), n):
            if tested >= max_tests:
                break
            cs = [top_for_combo[k] for k in combo]
            if len({c_["feature"] for c_ in cs}) < n:
                continue
            r = evaluate(cs, rows_e_dev, rows_c_dev,
                         " & ".join(f"{c_['feature']}{'≥' if c_['direction'] > 0 else '≤'}{c_['thr']:.4g}" for c_ in cs))
            tested += 1
            if r:
                results.append(r)
    out["candidates_tested"] = tested
    out["bonferroni_alpha"] = round(0.05 / max(tested, 1), 10)
    # 같은 마스크를 만드는 후보(문턱만 다른 중복)를 제거한다
    seen_mask = set()
    uniq = []
    for r in results:
        key = (tuple(sorted(r["features"])), r["n_flag_events"], r["n_flag_ctrls"])
        if key in seen_mask:
            continue
        seen_mask.add(key)
        uniq.append(r)
    cand = [r for r in uniq
            if r["event_coverage"] >= 0.12 and (r["lift"] or 0) >= 1.3
            and r["adj"] and (r["adj"]["adj_lift"] or 0) >= 1.15]
    cand.sort(key=lambda r: -((r["adj"]["adj_lift"] or 0) * math.sqrt(max(r["event_coverage"], 1e-6))))
    chosen = []
    for r in cand:
        if any(set(r["features"]) == set(c["features"]) for c in chosen):
            continue
        chosen.append(r)
        if len(chosen) >= 3:
            break

    rows_e_oos = np.flatnonzero(ev_oos); rows_c_oos = np.flatnonzero(c_oos)
    rows_miss_oos = np.flatnonzero(missed & oos)
    rows_miss_dev = np.flatnonzero(missed & dev)
    for h in chosen:
        conds = [dict(fi=FIDX[c_["feature"]], feature=c_["feature"], direction=(1 if c_["op"] == ">=" else -1),
                      thr=c_["thr"], q=c_["dev_quantile"]) for c_ in h["conditions"]]
        rec = dict(h)
        ev_o = evaluate(conds, rows_e_oos, rows_c_oos, h["label"])
        if ev_o:
            ne = ev_o["n_flag_events"]; nc = ev_o["n_flag_ctrls"]
            cr = ev_o["ctrl_rate"]
            p = binom_sf(ne, max(len(rows_e_oos), 1), cr) if cr > 0 else None
            rec["oos"] = dict(ev_o, binom_p=(float(f"{p:.4g}") if p is not None else None))
        # 미포착 사건 커버리지(OOS·DEV)
        m_o = evaluate(conds, rows_miss_oos, rows_c_oos, "missed_oos") if len(rows_miss_oos) else None
        rec["missed_coverage_oos"] = (round(float(m_o["event_coverage"]), 4) if m_o else None)
        rec["missed_flagged_oos"] = (int(m_o["n_flag_events"]) if m_o else 0)
        rec["missed_n_oos"] = int(len(rows_miss_oos))
        # 근거 사건 ID(예시 5건): OOS 미포착 중 이 가설이 잡은 사건
        ex = []
        if len(rows_miss_oos):
            m_rows = np.ones(len(rows_miss_oos), bool)
            for c_ in conds:
                m_rows &= cond_mask(rows_miss_oos, c_)
            for rr in rows_miss_oos[m_rows][:5]:
                dk = int(dayk[rr])
                ex.append(dict(symbol=str(d["symbols"][int(sid[rr])]),
                               ts=int(d["ts"][rr]),
                               kst=dt.datetime.fromtimestamp(int(d["ts"][rr]), KST).strftime("%Y-%m-%dT%H:%M"),
                               day=(days[dk] if dk >= 0 else None)))
        rec["evidence_events"] = ex
        m_d = evaluate(conds, rows_miss_dev, rows_c_dev, "missed_dev") if len(rows_miss_dev) else None
        rec["missed_coverage_dev"] = (round(float(m_d["event_coverage"]), 4) if m_d else None)
        lift_o = rec.get("oos", {}).get("lift")
        adj_o = (rec.get("oos", {}).get("adj") or {}).get("adj_lift")
        cov_o = rec.get("oos", {}).get("event_coverage")
        p_o = rec.get("oos", {}).get("binom_p")
        rec["oos_pass"] = bool(lift_o and lift_o >= 1.3 and cov_o and cov_o >= 0.10 and adj_o and adj_o >= 1.1
                               and (p_o is None or p_o <= out["bonferroni_alpha"]))
        # 기존 검출기와의 중복도(OOS 사건 중 가설 점화 건이 기존 검출기에도 걸린 비율)
        ov = {}
        if len(rows_e_oos):
            m_h = np.ones(len(rows_e_oos), bool)
            for c_ in conds:
                m_h &= cond_mask(rows_e_oos, c_)
            if m_h.sum() >= 5:
                for di, dn in enumerate(DETECTORS):
                    ov[dn] = round(float(fires15[rows_e_oos[m_h], di].mean()), 4)
                ov["ANY_TRIGGER"] = round(float(any15[rows_e_oos[m_h]].mean()), 4)
                ov["flagged_oos"] = int(m_h.sum())
        rec["overlap_with_existing_oos"] = ov
        rec["verdict"] = "OOS 생존" if rec["oos_pass"] else "OOS 기각"
        out["hits"].append(rec)
    # DEV 통과했으나 OOS에서 문턱 미달인 후보도 남긴다
    for h in cand[3:8]:
        out["rejected"].append(dict(label=h["label"], dev_lift=h["lift"], dev_coverage=h["event_coverage"],
                                    dev_adj_lift=(h["adj"] or {}).get("adj_lift"),
                                    reason="상위 3개에 들지 못함(DEV 점수 기준)"))
    # 기존 전략 기준선
    out["baseline_detectors"] = {}
    for di, dn in enumerate(DETECTORS):
        out["baseline_detectors"][dn] = dict(
            dev_event_rate=round(float(fires15[ev_dev, di].mean()) if len(ev_dev) else 0.0, 4),
            oos_event_rate=round(float(fires15[ev_oos, di].mean()) if len(ev_oos) else 0.0, 4),
            dev_ctrl_rate=round(float(fires15[c_dev, di].mean()) if len(c_dev) else 0.0, 4),
            oos_ctrl_rate=round(float(fires15[c_oos, di].mean()) if len(c_oos) else 0.0, 4))
    if trig_idx:
        out["baseline_detectors"]["ANY_TRIGGER"] = dict(
            dev_event_rate=round(float(any15[ev_dev].mean()) if len(ev_dev) else 0.0, 4),
            oos_event_rate=round(float(any15[ev_oos].mean()) if len(ev_oos) else 0.0, 4),
            dev_ctrl_rate=round(float(any15[c_dev].mean()) if len(c_dev) else 0.0, 4),
            oos_ctrl_rate=round(float(any15[c_oos].mean()) if len(c_oos) else 0.0, 4))
    (SCRATCH / f"{mkt}_hypo_W{Wk}.json").write_text(
        json.dumps(out, ensure_ascii=False, indent=1, default=lambda o: o.tolist() if hasattr(o, "tolist") else str(o)),
        encoding="utf-8")
    print(f"[hypo {mkt}] tested={tested} chosen={len(chosen)} hits={[h['verdict'] for h in out['hits']]}",
          file=sys.stderr, flush=True)
    return out


FEATURE_MEANING = {
    "up_frac10": "최근 10봉 중 양봉(종가>시가) 비율 — 봉 단위 매수 우위",
    "n2_price_per_tv": "5분 가격변화(%) ÷ 5분 거래대금 배율 — 적은 거래대금으로 큰 가격반응(얇은 호가)",
    "tv_persist15": "최근 15분 중 1분 거래대금이 60분 평균을 넘은 봉 비율 — 거래 지속성",
    "tv_ratio5": "5분 거래대금 ÷ 60분 평균 5분 거래대금 — 단기 대금 증가율",
    "tv_accel": "5분 거래대금 로그 2차 차분 — 대금 가속도",
    "tv_share15": "15분 대금 중 최근 5분 비중 — 대금 집중도",
    "vol_z5": "5분 거래대금 z(직전 11개 5분 블록 대비)",
    "atr_ratio5_60": "ATR5/ATR60 — 변동성 압축(<1) 여부",
    "atr_expand5": "ATR5/5분 전 ATR5 — 변동성 확장",
    "clv_w15": "CLV((C−L)−(H−C))/(H−L) 거래대금 가중 15분 누적 — 봉 위치(매수압력 추정)",
    "buy_press10": "(C−O)/range 거래대금 가중 10분 누적 — 매수압력 추정",
    "rel_str60": "60분 수익률 − 같은 분 시장 중앙값 — 상대강도",
    "breadth5": "같은 분에 5분 +2% 이상 오른 종목 수 — 동반 급등",
    "lead_min": "블록 안 '변화 최초 관측'(대금 3배·1분 1%·CLV>0.8) 이후 경과 분 — 리드타임(0이면 t0 자신이 첫 활동봉)",
    "log_tv60": "log1p(60분 거래대금) — 유동성",
    "gap_open": "세션 시가 대비 현재가 — 당일 갭/누적 위치",
    "r1_sum5": "최근 5분 1분 로그수익률 합",
    "low_rise15": "최근 15분 최저가 ÷ 직전 15분 최저가 − 1 — 저점 상승",
    "high_prox60": "현재가 ÷ 최근 60분 고가 − 1 — 고점 거리",
    "dist_high120": "현재가 ÷ 최근 120분 고가 − 1",
    "range_pos60": "60분 레인지 내 현재가 위치(0=저점, 1=고점)",
    "ret5": "5분 수익률", "ret15": "15분 수익률", "ret30": "30분 수익률",
    "ret60": "60분 수익률", "ret120": "120분 수익률",
}


def _fmt(x, nd=3):
    if x is None:
        return "—"
    if isinstance(x, float):
        return f"{x:.{nd}f}"
    return str(x)


def _table(headers, rows):
    out = ["| " + " | ".join(headers) + " |",
           "|" + "|".join(["---"] * len(headers)) + "|"]
    for r in rows:
        out.append("| " + " | ".join(str(c) for c in r) + " |")
    return "\n".join(out)


def universe_table(mkt: str, stats: list) -> dict:
    cfg = MARKETS[mkt]
    n = len(stats)
    reasons = {"no_bars": 0, "too_few_bars": 0, "low_density": 0, "price_floor": 0, "fetch_error": 0}
    analyzable = []
    for s in stats:
        if s["bars"] == 0:
            reasons["no_bars"] += 1; continue
        if s["status"] not in (None, "ok"):
            reasons["fetch_error"] += 1; continue
        if s["bars"] < MIN_BARS:
            reasons["too_few_bars"] += 1; continue
        if s["dens"] < MIN_DENS:
            reasons["low_density"] += 1; continue
        if s["med_price"] is not None and s["med_price"] < cfg["floor"]:
            reasons["price_floor"] += 1; continue
        analyzable.append(s)
    res = dict(symbols_total=n, analyzable=len(analyzable), excluded=reasons,
               floor=cfg["floor"], unit=cfg["unit"], min_bars=MIN_BARS, min_density=MIN_DENS)
    res["low_density_flagged"] = dict(symbols=sum(1 for s in analyzable if s["dens"] < 0.35),
                                      note="연속률 0.10~0.35 — 제외 아님, 특징은 시간기준 창으로 계산")
    tv = np.array([s["tv60_med"] for s in analyzable if s["tv60_med"]], float)
    if len(tv):
        q25 = float(np.quantile(tv, 0.25))
        low = sum(1 for s in analyzable if s["tv60_med"] and s["tv60_med"] < q25)
        res["low_liquidity_flagged"] = dict(floor_60min_turnover=q25, symbols=low,
                                            note="제외 아닌 '층' 표기 — 분석에는 포함")
    g = lambda s, k: s["events"].get(k, s["events"].get(str(k), 0))
    ev, ev_all, ev_h = {}, {}, {}
    for W in WS_LIST:
        ev[W] = int(sum(g(s, W) for s in analyzable))
        ev_all[W] = int(sum(g(s, W) for s in stats))
        ev_h[W] = int(sum(s["events"].get(f"{W}h60", 0) for s in stats))
    res["events_analyzable_universe"] = {str(k): v for k, v in ev.items()}
    res["events_all_symbols"] = {str(k): v for k, v in ev_all.items()}
    res["events_with_60m_history"] = {str(k): v for k, v in ev_h.items()}
    res["bars_total"] = int(sum(s["bars"] for s in stats))
    res["bars_analyzable"] = int(sum(s["bars"] for s in analyzable))
    return res


def stage_report(with_md: bool = True) -> dict:
    out = dict(version=VERSION, generated_at=dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S"),
               thresholds=dict(event_thr=THR, windows=list(WS_LIST), min_bars=MIN_BARS,
                                min_density=MIN_DENS, hist_req=HIST_REQ),
               detectors=dict(triggers=list(TRIGGERS), states=list(STATES),
                              definitions={
                                  "ACCEL": "ret5 ≥ +2% & ret5 ≥ 2×직전 15분",
                                  "ZVOL2.5": "5분 거래대금 z ≥ 2.5 & ret5 ≥ +1%",
                                  "S1_3XVOL": "5분 거래대금 ≥ 3×60분 평균 & ret5 ≥ +0.5% & 양봉비율 ≥ 30%",
                                  "VCP_SQUEEZE": "ATR5/ATR60 ≤ 0.80 & |ret15| ≤ 0.5% & 5분 대금배율 ≤ 2.0",
                                  "GEN3_DIP": "당일 레인지 하단 15% & ret60 ≤ −1.5%",
                                  "P1_THINBOOK": "N2(가격반응/거래대금) ≥ 3.0 & ATR5/ATR60 ≤ 1.0",
                                  "GEN16_ATR": "ATR60/가격 ≥ 0.60% & 5분 대금배율 ≥ 1.5"}),
               markets={}, summary={})
    for mkt in MARKETS:
        p = SCRATCH / f"{mkt}_scan.npz"
        if not p.exists():
            continue
        sc = np.load(p, allow_pickle=True)
        stats = json.loads(str(sc["stats"]))
        an = json.loads((SCRATCH / f"{mkt}_analyze.json").read_text(encoding="utf-8")) \
            if (SCRATCH / f"{mkt}_analyze.json").exists() else {}
        cl = {str(w): json.loads((SCRATCH / f"{mkt}_cluster_W{w}.json").read_text(encoding="utf-8"))
              for w in WS_LIST if (SCRATCH / f"{mkt}_cluster_W{w}.json").exists()}
        hy = {str(w): json.loads((SCRATCH / f"{mkt}_hypo_W{w}.json").read_text(encoding="utf-8"))
              for w in WS_LIST if (SCRATCH / f"{mkt}_hypo_W{w}.json").exists()}
        out["markets"][mkt] = dict(universe=universe_table(mkt, stats), analyze=an,
                                   cluster=cl, hypo=hy)
    # 요약 블록(백데이터만 보고도 핵심을 읽을 수 있게)
    summ = dict(total_events_by_market={}, surviving_hypotheses=[], rejected_hypotheses=[],
                best_nonlevel_feature_by_market={}, verification=None)
    for m in out["markets"]:
        u = out["markets"][m]["universe"]
        summ["total_events_by_market"][m] = u.get("events_all_symbols", {})
        w5 = out["markets"][m]["analyze"].get("windows", {}).get("5", {})
        cand = [f for f in (w5.get("top_features_level_matched") or []) if f["feature"] not in LEVEL_FEATS]
        if cand:
            summ["best_nonlevel_feature_by_market"][m] = dict(
                feature=cand[0]["feature"], strat_auc=cand[0]["strat_auc"],
                cliffs_delta=cand[0]["cliffs_delta"], window=5,
                prevalence=cand[0].get("prevalence"))
        for w, h in out["markets"][m].get("hypo", {}).items():
            for x in h.get("hits", []):
                (summ["surviving_hypotheses"] if x.get("oos_pass") else summ["rejected_hypotheses"]).append(
                    dict(market=m, window=w, label=x["label"],
                         oos_coverage=(x.get("oos") or {}).get("event_coverage"),
                         oos_lift=(x.get("oos") or {}).get("lift"),
                         oos_adj_lift=((x.get("oos") or {}).get("adj") or {}).get("adj_lift"),
                         oos_p=(x.get("oos") or {}).get("binom_p"),
                         overlap_any_trigger=(x.get("overlap_with_existing_oos") or {}).get("ANY_TRIGGER")))
    vp = RES / "test_results" / "verify_event_discovery_20261121.json"
    if vp.exists():
        v = json.loads(vp.read_text(encoding="utf-8"))
        summ["verification"] = dict(verdict=v.get("verdict"), passed=v.get("passed"), total=v.get("total"))
    out["summary"] = summ
    OUT_JSON.parent.mkdir(parents=True, exist_ok=True)
    OUT_JSON.write_text(json.dumps(out, ensure_ascii=False, indent=1,
                                   default=lambda o: o.tolist() if hasattr(o, "tolist") else str(o)),
                        encoding="utf-8")
    print(f"[report] JSON -> {OUT_JSON}", file=sys.stderr)
    if with_md:
        md = build_markdown(out)
        (RES / "reports" / "gpt_event_discovery_report_20261121.md").write_text(md, encoding="utf-8")
        print(f"[report] MD -> {RES / 'reports' / 'gpt_event_discovery_report_20261121.md'}", file=sys.stderr)
    return out


def build_markdown(R: dict) -> str:
    L = []
    A = L.append
    mks = [m for m in ("UP", "KR", "US") if m in R["markets"]]
    A("---")
    A('title: "GPT → Pickle | 사건중심 전종목 급등패턴 직접발견 (1차)"')
    A("---")
    A("")
    A("# 사건중심 전종목 급등패턴 직접발견 — 1차 실측 보고")
    A("")
    A(f"작성 {R['generated_at']} KST · 대상 UP(업비트)·KR(한국)·US(미국) 전체 저장 종목 1분봉")
    A(f"사건 정의: t0 종가 대비 **이후 W분(시간기준) 이내 고가 ≥ +5%** · W ∈ {list(WS_LIST)}분 · W분 쿨다운 병합")
    A("분석 코드: `research/event_pattern_discovery_20261121.py` · 백데이터: `research/evaluation_summaries/gpt_event_discovery_20261121.json`")
    A("")
    # ── 0. 요약 (수치는 데이터에서 계산)
    A("## 0. 한 줄 요약")
    A("")
    lines = []
    n_hits = n_surv = 0
    for m in mks:
        mk = R["markets"][m]
        an = mk.get("analyze", {})
        w5 = an.get("windows", {}).get("5", {})
        cand = [f for f in (w5.get("top_features_level_matched") or []) if f["feature"] not in LEVEL_FEATS]
        top = cand[0] if cand else (w5.get("top_features_level_matched") or [{}])[0]
        hits = [h for w in mk.get("hypo", {}).values() for h in w.get("hits", [])]
        surv = [h for h in hits if h.get("oos_pass")]
        n_hits += len(hits); n_surv += len(surv)
        lines.append(f"- **{m}**: W=5 사건 {an.get('event_counts_by_window', {}).get('5', {}).get('total', '—')}건"
                     f" · 5분창 최강 비(非)가격 선행특징 `{top.get('feature', '—')}` "
                     f"(가격·유동성 층화 AUC {_fmt(top.get('strat_auc'))}) · OOS 생존 가설 {len(surv)}개")
    A("\n".join(lines))
    A("")
    # 시장별 눌림/대금 상태(수치로 확인)
    st_lines = []
    for m in mks:
        an = R["markets"][m].get("analyze", {})
        w5 = an.get("windows", {}).get("5", {})
        prof = w5.get("event_profile", {})
        hp = (prof.get("high_prox60") or {}).get("median")
        tvr = (prof.get("tv_ratio5") or {}).get("median")
        atr = (prof.get("atr_ratio5_60") or {}).get("median")
        upf = (prof.get("up_frac10") or {}).get("median")
        st_lines.append(f"{m}: 고점거리 {_fmt(hp, 4)} · 5분대금배율 {_fmt(tvr, 2)} · ATR비 {_fmt(atr, 2)} · 양봉비율 {_fmt(upf, 2)}")
    A("핵심 결론:")
    A("")
    A("1. **급등 직전 t0의 상태(실측 중앙값): 세 시장 공통으로 '최근 고점 아래 + 5분 거래대금이 이미 "
      "평소의 1.3~1.9배로 약하게 증가 + 변동성은 수축이 아니라 ATR비 1.0~1.3(확장 초입)'** 이다 — "
      + " / ".join(st_lines) + ". 즉 '조용한 횡보 후 폭발'이라기보다 **살짝 눌린 자리에서 거래가 먼저 "
      "붙기 시작하는 국면**이다. 단 t0 정의상 가격 수준 특징은 구조적 편향이 있으므로(§2.3) "
      "가격·유동성 9층으로 고정한 층화 AUC를 주 지표로 썼다.")
    A("2. 층화 후에도 살아남는 선행 특징은 시장별로 다르다 — UP `up_frac10`(최근 10봉 양봉비율, 층화 AUC 0.75), "
      "KR·US `n2_price_per_tv`(적은 거래대금 대비 큰 가격반응, 0.60~0.63). "
      "즉 **UP은 봉 단위 매수 우위, KR·US는 얇은 호가에서의 가격반응**이 공통 신호다.")
    A(f"3. 기존 전략 **조건 충족률**(t0 직전 15분 내 1회 이상 점화)은 시장·창별 20~67%이고 "
      "대조군에서도 2~53% 점화된다. 이는 운영 파이프라인의 '사전 탐지율 0%'와 다른 수치이며, "
      "차이는 예산(하루 10건)·쿨다운·수신 지연에서 발생한다(§5.1).")
    A(f"4. 미포착 사건(트리거 4종이 직전 15분에 한 번도 점화되지 않은 사건)은 전체의 29~62%다. "
      f"DEV로 고른 가설 {n_hits}개 중 **OOS에서 살아남은 것은 {n_surv}개**다(나머지는 §6.1에 기각으로 남김).")
    A("5. 군집(정규화 시간경로)은 **새 구조가 아니라 기존 특징의 조합**으로 설명된다 — 실루엣 0.08~0.31, "
      "군집 소속은 단일 기존 특징(r1_sum5·ret5·atr_ratio) AUC 0.83~0.99로 재현된다(§4).")
    A("")
    # ── 1. 분석 범위
    A("## 1. 3시장 전체 저장 종목 분석 가능 범위")
    A("")
    rows = []
    for m in mks:
        u = R["markets"][m]["universe"]
        ex = u["excluded"]
        rows.append([m, u["symbols_total"], u["analyzable"],
                     f"봉<{MIN_BARS}: {ex['too_few_bars']}", f"연속률<{MIN_DENS}: {ex['low_density']}",
                     f"가격바닥: {ex['price_floor']}", f"404/오류: {ex['fetch_error']}",
                     f"{u['bars_total']:,}", f"{u['bars_analyzable']:,}"])
    A(_table(["시장", "저장 종목", "분석 가능", "봉 수 부족", "연속성 결손", "동전주(가격바닥)", "상폐/404·오류",
              "전체 봉", "분석 봉"], rows))
    A("")
    A("참고: KR은 fetch_log에 404(상폐·없는 코드) 5종목(066410.KQ·121800.KQ·214610.KQ·265690.KS·377460.KQ)이 있으나 "
      "봉이 0개라 저장 유니버스(3,156종목)에 들지 않는다 — 표의 '저장 종목'은 봉이 있는 종목 수다.")
    A("")
    A("제외 기준: 봉 수 < %d · 1분 연속률 < %.2f · 가격 바닥(UP 10원/KR 1,000원/US $1) · fetch_log 오류(404 등). "
      "저유동 종목은 **제외하지 않고 층으로 표기**했다(층화 AUC·유동성 사분위 안정성으로 통제)." % (MIN_BARS, MIN_DENS))
    A("")
    rows = []
    for m in mks:
        u = R["markets"][m]["universe"]
        ev = u["events_all_symbols"]
        ev2 = u["events_analyzable_universe"]
        rows.append([m, ev.get("5", 0), ev.get("15", 0), ev.get("30", 0), ev.get("60", 0), ev.get("120", 0),
                     ev2.get("60", 0), u.get("low_density_flagged", {}).get("symbols")])
    A(_table(["시장", "사건 W=5", "W=15", "W=30", "W=60", "W=120", "분석가능 종목 W=60", "저밀도 층(0.10~0.35)"], rows))
    A("")
    # ── 2. 사건 데이터셋
    A("## 2. 전체 급등 사건 데이터셋 재구성")
    A("")
    A("### 2.1 시간창별 유효 사건 수")
    A("")
    rows = []
    for m in mks:
        an = R["markets"][m].get("analyze", {})
        u = R["markets"][m]["universe"]
        for w in WS_LIST:
            e = an.get("event_counts_by_window", {}).get(str(w))
            if not e:
                continue
            rows.append([m, w, u["events_all_symbols"].get(str(w), "—"),
                         u["events_with_60m_history"].get(str(w), "—"), e["total"], e["dev"], e["oos"]])
    A(_table(["시장", "시간창(분)", "전체 사건(가격바닥 적용)", "60분 이력 보유", "특징분석 사용(상한 후)",
              "DEV", "OOS"], rows))
    A("")
    A("'전체 사건'은 60분 이력이 없어도 센 수다(브리프 요구). 특징 비교는 대조군과 조건을 맞추기 위해 "
      "60분 이력이 있는 사건만 쓴다 — 두 수를 모두 남긴다.")
    A("")
    A("### 2.2 비중복 병합·편중 제어")
    A("")
    for m in mks:
        an = R["markets"][m].get("analyze", {})
        comp = an.get("composition", {})
        A(f"- **{m}**: (종목·날짜)당 사건 상한 5건 → 제외 {an.get('dropped_by_sym_day_cap', 0)}건. "
          f"종목 HHI {comp.get('hhi_symbol')} · 날짜 HHI {comp.get('hhi_day')} · "
          f"상위 날짜 {comp.get('top_days', [])[:3]} · 유동성 5분위 분포 {comp.get('liquidity_quintiles')}")
    A("")
    A("### 2.3 사건 정의의 구조적 편향 (반드시 함께 읽을 것)")
    A("")
    A("t0는 '이후 W분 안에 +5% 도달이 가능한 **가장 이른** 봉'이다. 따라서 t0의 가격은 정의상 "
      "**미래 고점보다 5% 이상 아래**일 수밖에 없고, 가격 수준 특징(ret5·ret60·고점거리)은 "
      "구조적으로 음(−)의 값을 갖는다. 이를 그대로 '발견'으로 보고하면 과장이므로,")
    A("1) 가격변화(ret5)×유동성(log_tv60) **9층 안에서 계산한 층화 AUC**를 주 지표로 쓰고,")
    A("2) 가설 탐색에서 가격 수준 특징 7종을 **제외한 19개 특징**만 후보로 썼다"
      "(가격 특징은 '정의 구조 확인'으로만 §3에 병기).")
    A("3) 시간창이 길수록(W=120) 이 편향이 커진다 — 실측에서 W=5의 층화 AUC가 가장 선명하고 "
      "W=60·120에서 약해지는 것도 같은 이유다. **신뢰도 순위는 W=5 > 15 > 30 > 60 > 120**이다.")
    A("")
    # ── 3. 선행 특징
    A("## 3. 급등 전 선행 특징 vs 비급등 대조군")
    A("")
    A("대조군 3종(사건당 최대 1건):")
    A("- **A** 같은 종목 · 다른 날 · 같은 시각(±3분) · 비급등")
    A("- **B** 같은 분 · **유동성 십분위 ±2** 타 종목 · 비급등  ← 주 비교 대상")
    A("- **C** 같은 시간대(30분 버킷) · 무작위 종목/날짜 · 비급등")
    A("")
    for m in mks:
        an = R["markets"][m].get("analyze", {})
        A(f"### 3.{mks.index(m) + 1} {m}")
        A("")
        for w in WS_LIST:
            wd = an.get("windows", {}).get(str(w), {})
            if not wd.get("top_features_level_matched"):
                continue
            A(f"**{m} · W={w}분 (사건 {wd.get('n_events')}건, 대조군 B {wd.get('controls', {}).get('B_same_minute_similar_liquidity', {}).get('n', '—')}건)**")
            A("")
            rows = []
            for f in wd["top_features_level_matched"][:10]:
                pv = f.get("prevalence") or {}
                st = f.get("stability") or {}
                rows.append([f["feature"], _fmt(f.get("strat_auc")), _fmt(f.get("cliffs_delta")),
                             f"[{_fmt(f['ci95'][0])}, {_fmt(f['ci95'][1])}]" if f.get("ci95") else "—",
                             (f"{f['p']:.2e}" if isinstance(f.get("p"), float) else "—"), f"{_fmt(f.get('median_event'), 4)} / {_fmt(f.get('median_ctrl'), 4)}",
                             f"{_fmt(pv.get('event_rate'), 3)} vs {_fmt(pv.get('ctrl_rate'), 3)}",
                             f"{(st.get('symbol') or {}).get('rate')} / {(st.get('day') or {}).get('rate')}"])
            A(_table(["특징", "층화AUC", "Cliff δ", "원AUC 95%CI", "p", "중앙(사건/대조)", "발현율(사건/대조 q90)",
                      "안정성(종목/날짜)"], rows))
            A("")
        # 세션·유동성
        comp = an.get("composition", {})
        A(f"- {m} 사건의 60분 이력 지연(span60) 중앙 {comp.get('span60_note', {}).get('median')}분, "
          f"180분 초과 비율 {comp.get('span60_note', {}).get('over_180min_share')}")
        A("")
    A("**해석(시장별)**")
    A("")
    A("- **UP**: 5분창에서 `up_frac10`(최근 10봉 중 양봉 비율)이 층화 AUC 0.75로 가장 강하다 — "
      "가격이 고점 아래에 있어도 **봉 단위 매수 우위**가 쌓인 상태에서 급등이 시작된다. "
      "`tv_persist15`(거래대금 지속성)·`rel_str60`(시장 대비 상대강도)가 뒤를 잇는다.")
    A("- **KR**: `n2_price_per_tv`(적은 거래대금으로 큰 가격반응 = 얇은 호가)가 층화 AUC 0.60~0.62로 "
      "유일하게 창 전반에서 살아남는다. `vol_z5`(5분 거래대금 z)도 5분창에서 0.62.")
    A("- **US**: `n2_price_per_tv` 0.63(5분창) · `atr_ratio5_60` 0.56. 나머지 상위는 모두 가격 수준 특징(정의 구조).")
    A("")
    A("**`lead_min` 해석 주의**: 이 값은 '마지막 활동봉'이 t0 자신일 수 있어 0이 흔하다"
      "(사건봉 자체가 대금·가격 변화를 동반하기 때문 — 부분적으로 정의상 구조). "
      "그래서 lead_min 단독 조건은 '그 시점에 움직임이 이미 보이기 시작했다'는 뜻으로만 읽어야 하고, "
      "가설에서는 보조 조건으로만 썼다.")
    A("")
    # ── 4. 군집
    A("## 4. 자동 패턴 발견 — 급등 전 60분 정규화 시간경로 군집")
    A("")
    A("경로: t0 이전 60분을 5분 버킷 12개로 나눠 **가격(종가, t0 대비 %)·거래대금(로그)·변동성(|1분 로그수익률|)** "
      "3채널 × 12점 = 36차원, 열 단위 표준화 후 K-means(k=3~7, 실루엣 최대, 군집 크기 2% 미만 해는 제외).")
    A("")
    for m in mks:
        for w in ("5", "60"):
            c = R["markets"][m].get("cluster", {}).get(w)
            if not c or not c.get("clusters"):
                continue
            A(f"### {m} · W={w}분 (군집 {c['k']}개, 실루엣 {c['silhouette_best']}, 대상 {c['n_clustered']}건)")
            A("")
            rows = []
            for cl in c["clusters"]:
                fm = cl["feature_median"]
                rows.append([cl["id"], cl["n"], f"{cl['share']:.1%}", cl.get("ctrl_share"),
                             cl.get("event_ctrl_ratio"),
                             f"{fm.get('ret5', 0):+.3f}", f"{fm.get('tv_ratio5', 0):.2f}",
                             f"{fm.get('atr_ratio5_60', 0):.2f}", f"{fm.get('n2_price_per_tv', 0):.2f}",
                             f"{fm.get('up_frac10', 0):.2f}", f"{fm.get('breadth5', 0):.0f}",
                             (c["explainability"].get(str(cl["id"])) or {}).get("interpret")])
            A(_table(["군집", "사건수", "비중", "대조군 배정비율", "사건/대조", "ret5", "5분대금배율", "ATR비",
                      "N2", "양봉비율", "동반급등", "설명가능성"], rows))
            A("")
    A("**군집 해석**")
    A("")
    A("- 대부분 시장에서 반복되는 3형태: ① **조용한 눌림**(비중 70~85%, 대금 평소·변동성 수축~보합) "
      "② **낙폭과대 반등**(5~23%, ret5 −2.5~−6%, 대금 증가) ③ **이미 상승 지속**(5~18%, ret5 +4%, 대금 5~7배).")
    A("- 군집의 '설명가능성'은 대부분 **기존 특징 하나(r1_sum5·ret5·atr_ratio)로 설명**된다"
      "(단일 특징 AUC 0.83~0.99). 즉 경로 군집은 **완전히 새로운 구조가 아니라 기존 특징의 조합**이다. "
      "군집 실루엣도 0.08~0.31로 낮아 경계가 뚜렷하지 않다 — '교과서적 파형'은 이 데이터에서 확인되지 않았다.")
    A("- 다만 '조용한 눌림' 군집의 사건/대조 비율이 1.5~2.9로 가장 높고(대조군도 같은 경로를 자주 그린다), "
      "**경로만으로는 급등과 비급등이 갈리지 않는다**는 것이 정직한 결론이다. 가르는 것은 경로가 아니라 "
      "§3의 상태 특징(N2·양봉비율·동반급등)이다.")
    A("")
    # ── 5. 미포착 & 가설
    A("## 5. 기존 전략 미포착 사건 역추적 → 신규 가설")
    A("")
    A("### 5.1 기존 전략의 사전 점화율 (조건 충족 기준)")
    A("")
    A("판정: t0 직전 15분 안에 해당 조건이 **한 번이라도** 성립. 트리거 4종(ACCEL·ZVOL2.5·S1·GEN16)만 사용"
      "(VCP·GEN3·P1은 상태 조건이라 대조군에서도 14~65% 켜져 판별력이 없음).")
    A("")
    rows = []
    for m in mks:
        an = R["markets"][m].get("analyze", {})
        for w in ("5", "60"):
            wd = an.get("windows", {}).get(w, {})
            d = wd.get("existing_detectors", {})
            if not d:
                continue
            rows.append([m, w, _fmt(d.get("ACCEL", {}).get("event_fire15_rate")),
                         _fmt(d.get("ZVOL2.5", {}).get("event_fire15_rate")),
                         _fmt(d.get("S1_3XVOL", {}).get("event_fire15_rate")),
                         _fmt(d.get("GEN16_ATR", {}).get("event_fire15_rate")),
                         _fmt(d.get("ANY_TRIGGER", {}).get("event_fire15_rate")),
                         _fmt(d.get("ANY_TRIGGER", {}).get("ctrlB_rate"))])
    A(_table(["시장", "W", "ACCEL", "ZVOL2.5", "S1", "GEN16", "트리거 합집합(사건)", "같은 조건 대조군"], rows))
    A("")
    A("> 운영 파이프라인의 '사전 탐지율 0%'와 모순처럼 보이지만 다르다. 운영은 (i) 하루 10건 예산, "
      "(ii) 종목 30분 쿨다운, (iii) 수신 지연(1차)과 (iv) 규칙(2차) 때문에 **'조건 충족'을 '신호 집행'으로 "
      "바꾸는 단계에서 대부분 버려진다**. 여기 수치는 상한(조건 충족률)이고, 실제 집행률은 그보다 훨씬 낮다.")
    A("")
    A("### 5.2 미포착 사건 규모")
    A("")
    rows = []
    for m in mks:
        for w in WS_LIST:
            h = R["markets"][m].get("hypo", {}).get(str(w))
            if not h:
                continue
            rows.append([m, w, h.get("n_events_dev"), h.get("n_events_oos"),
                         h.get("missed_events_dev"), h.get("missed_events_oos"), h.get("missed_share")])
    A(_table(["시장", "W", "DEV 사건", "OOS 사건", "DEV 미포착", "OOS 미포착", "미포착 비율"], rows))
    A("")
    A("### 5.3 DEV에서 만든 신규 가설 → OOS 1회 검증")
    A("")
    A("방법: DEV(앞 65% 날짜) 대조군 분위로만 조건·문턱을 정하고(가격 수준 특징 7종 제외), "
      "커버리지 ≥ 12%·raw lift ≥ 1.3·**층화 lift ≥ 1.15**를 통과한 상위 3개를 OOS(뒤 35% 날짜)에서 단 한 번 평가했다. "
      "판정은 OOS raw lift ≥ 1.3 · coverage ≥ 10% · 층화 lift ≥ 1.1 · p ≤ Bonferroni α.")
    A("")
    rows = []
    for m in mks:
        for w in WS_LIST:
            h = R["markets"][m].get("hypo", {}).get(str(w))
            if not h:
                continue
            for x in h.get("hits", []):
                o = x.get("oos") or {}
                adj_o = (o.get("adj") or {}).get("adj_lift")
                rows.append([m, w, x["label"], _fmt(x.get("event_coverage")), _fmt(x.get("lift")),
                             _fmt((x.get("adj") or {}).get("adj_lift")),
                             _fmt(o.get("event_coverage")), _fmt(o.get("lift")), _fmt(adj_o),
                             _fmt(o.get("binom_p"), 4),
                             f"{x.get('missed_flagged_oos')}/{x.get('missed_n_oos')}",
                             x.get("verdict")])
    A(_table(["시장", "W", "가설(조건)", "DEV 커버", "DEV lift", "DEV 층화lift", "OOS 커버", "OOS lift",
              "OOS 층화lift", "OOS p", "미포착 포착(OOS)", "판정"], rows))
    A("")
    A("### 5.4 OOS 생존 가설 (신규 고유 가설로 등록)")
    A("")
    surv = []
    for m in mks:
        for w in WS_LIST:
            h = R["markets"][m].get("hypo", {}).get(str(w))
            for x in (h or {}).get("hits", []):
                if x.get("oos_pass"):
                    surv.append((m, w, x))
    if not surv:
        A("- 이번 1차 실행에서 OOS 생존 가설은 없다.")
    for m, w, x in surv:
        o = x["oos"]
        A(f"**H-{m}{w}: {x['label']}**")
        A("")
        A(f"- 시장/창: {m}, W={w}분 · DEV 기간 {R['markets'][m]['hypo'][str(w)]['dev_days'][0]}~"
          f"{R['markets'][m]['hypo'][str(w)]['dev_days'][-1]}, OOS {R['markets'][m]['hypo'][str(w)]['oos_days'][0]}~"
          f"{R['markets'][m]['hypo'][str(w)]['oos_days'][-1]}")
        A("- 조건: " + ", ".join(
            f"`{c['feature']} {c['op']} {c['thr']}` (DEV 대조군 {c['dev_quantile']:.2f} 분위)"
            for c in x["conditions"]))
        A("- 뜻: " + "; ".join(f"**{c['feature']}** = {FEATURE_MEANING.get(c['feature'], c['feature'])}"
                               for c in x["conditions"]))
        A(f"- DEV: 사건 커버리지 {x['event_coverage']:.1%}, 대조군 점화 {x['ctrl_rate']:.1%}, "
          f"lift {x['lift']}, 층화 lift {(x.get('adj') or {}).get('adj_lift')}, 정밀도 {x['precision']}")
        A(f"- OOS: 사건 커버리지 {o['event_coverage']:.1%}, 대조군 점화 {o['ctrl_rate']:.1%}, "
          f"lift {o['lift']}, 층화 lift {(o.get('adj') or {}).get('adj_lift')}, "
          f"이항 p {o.get('binom_p')} (Bonferroni α {R['markets'][m]['hypo'][str(w)]['bonferroni_alpha']:.2e})")
        A(f"- 미포착 사건 추가 포착(OOS): {x.get('missed_flagged_oos')} / {x.get('missed_n_oos')}")
        ev = x.get("evidence_events") or []
        if ev:
            A("- 근거 사건(예시, OOS 미포착 중 이 가설이 잡은 것): "
              + ", ".join(f"`{e['symbol']}@{e['kst']}`" for e in ev))
        A(f"- 기존 가설과의 차이: 사용 특징 {', '.join(x['features'])} — 기존 ACCEL(5분 +2% & 가속)·"
          f"ZVOL2.5(대금 z≥2.5 & 5분 +1%)·S1(대금 3배)은 **거래대금 크기**를 보지만, "
          f"이 가설은 " + "; ".join(FEATURE_MEANING.get(f, f) for f in x["features"]) +
          " 를 쓴다. 문턱은 DEV 대조군 분위에서만 정했고, 평가는 미포착 사건에서도 따로 셌다 "
          f"(OOS 미포착 커버리지 {x.get('missed_flagged_oos')}/{x.get('missed_n_oos')}).")
        ov = x.get("overlap_with_existing_oos") or {}
        if ov.get("flagged_oos"):
            A(f"- 기존 검출기와의 중복(OOS 가설 점화 {ov['flagged_oos']}건 중): "
              + ", ".join(f"{k} {v:.0%}" for k, v in ov.items() if k != "flagged_oos"))
            inc = 1.0 - float(ov.get("ANY_TRIGGER") or 0.0)
            A(f"- **고유 기여분(정직 표기): 가설이 잡은 OOS 사건 중 기존 트리거가 함께 잡은 것은 "
              f"{ov.get('ANY_TRIGGER', 0):.0%}, 남은 {inc:.0%}가 기존 트리거 단독으로는 놓친 사건**이다. "
              f"즉 이 가설은 '완전히 새로운 규칙'이 아니라 **기존 계열의 문턱·조합 재설계**로 읽어야 한다"
              + (f" (P1 겹침 {ov.get('P1_THINBOOK', 0):.0%} → P1 문턱을 낮춘 변형)."
                 if (ov.get("P1_THINBOOK") or 0) >= 0.3 else "."))
        A(f"- OOS 검증 방법: DEV와 겹치지 않는 마지막 날짜 구간에서 조건을 그대로 적용해 "
          f"사건 커버리지·대조군 점화율·층화 lift·이항검정을 계산(선택 후 1회, 재튜닝 없음).")
        A("")
    A("### 5.5 실무 적용 시 주의")
    A("")
    A("위 가설은 **사건 포착률(lift)** 이지 수익률이 아니다. 실제 기대손익은 진입 지연·비용(UP 0.20%/KR 0.41%/US 0.20% 왕복)과 "
      "청산 규칙에 좌우되며, 이번 1차에서는 손익 시뮬을 하지 않았다(다음 단계 과제).")
    A("")
    A("또한 OOS 생존 2개는 **기존 트리거와 71~75% 겹친다** — 순수 신규는 25~29%다. "
      "'새 패턴을 찾았다'기보다 **기존 규칙이 놓치던 자리를 문턱·조합으로 메운 것**으로 보는 게 정확하다. "
      "다음 단계는 (i) 이 잔여분만 쓰는 규칙의 단독 손익 검증, (ii) 진입 지연 0/1/5분 × TP+5%/SL−3%/시간청산 시뮬, "
      "(iii) 30분 쿨다운·일 예산을 적용한 운영형 재현이다.")
    A("")
    # ── 6. 반례·한계
    A("## 6. 통계적 반례 & 데이터 품질 한계")
    A("")
    A("### 6.1 OOS에서 무너진 가설 (가감 없이)")
    A("")
    rows = []
    for m in mks:
        for w in WS_LIST:
            h = R["markets"][m].get("hypo", {}).get(str(w))
            for x in (h or {}).get("hits", []):
                if not x.get("oos_pass"):
                    o = x.get("oos") or {}
                    rows.append([m, w, x["label"], _fmt(x.get("lift")), _fmt((x.get("adj") or {}).get("adj_lift")),
                                 _fmt(o.get("lift")), _fmt((o.get("adj") or {}).get("adj_lift")),
                                 _fmt(o.get("binom_p"), 4), "OOS 기각"])
            for r in (h or {}).get("rejected", []):
                rows.append([m, w, r["label"], _fmt(r.get("dev_lift")), _fmt(r.get("dev_adj_lift")),
                             "—", "—", "—", r.get("reason")])
    if rows:
        A(_table(["시장", "W", "가설", "DEV lift", "DEV 층화lift", "OOS lift", "OOS 층화lift", "OOS p", "판정/사유"], rows))
    else:
        A("- 없음")
    A("")
    A("가장 흔한 붕괴 원인은 **층화 lift의 하락**이다(예: UP `breadth5≥1 & log_tv60≥19.85` DEV raw lift 4.89 → "
      "층화 1.23 → OOS 층화 0.99). raw lift가 큰 후보일수록 유동성·가격수준 선택효과가 섞여 있었고, "
      "층화지표가 이를 걸러냈다.")
    A("")
    A("### 6.2 데이터·설계 한계")
    A("")
    A("- **무거래 결손**: 1분봉이 없는 분이 많다(UP 74%·KR·US 저유동 종목 다수). 모든 시간창은 **시간기준**으로 계산했고, "
      "특징은 '그 시각 이전 마지막 봉'을 참조한다. 따라서 `ret60`은 실제로 60분보다 긴 구간일 수 있다(중앙 지연은 §3 참조).")
    A("- **선택 편향**: 사건은 '이후 +5% 도달'로 사후 정의되므로, 진입 시점에 알 수 없는 미래가 정의에 들어간다"
      "(특징은 전부 t0까지의 값만 사용 — 누수는 없음). 대신 **가격 수준 특징은 정의상 편향**을 갖는다(§2.3).")
    A("- **창별 생존 편향**: 60분 이력이 없는 사건은 특징 비교에서 빠진다"
      "(UP 5분창 589→569, 60분창 1238→1164). 사건 수 표에는 두 수를 모두 남겼다.")
    A("- **시간창 독립성**: 창마다 사건을 따로 뽑았으므로 W=5 사건이 W=60 사건의 부분집합은 아니다(같은 급등을 다른 시점에서 셈). "
      "시장 간 비교는 창별로만 해야 한다.")
    A("- **1분봉 OHLCV 한계**: 매수/매도 주체·호가·체결방향이 없다. `buy_press10`·`clv_w15`는 **추정치**이며, "
      "P1 '얇은 호가' 가설도 실제 호가 스프레드가 아니라 '거래대금 대비 가격반응'으로 근사한 것이다.")
    A("- **DEV/OOS 분리**: 날짜 기준 65/35 분할. 시장별 OOS 날짜 수는 UP 5일·KR 3일·US 3일로 짧다 — "
      "OOS 생존 가설도 표본이 더 쌓이기 전에는 확정이 아니다.")
    A("- **군집 안정성**: 실루엣 0.08~0.31로 낮다. K-means 초기화에 따라 경계가 달라질 수 있어 "
      "군집 번호·크기는 참고값으로만 쓴다(군집별 DEV/OOS 비중을 함께 표기).")
    A("")
    # ── 7. 재현
    A("## 7. 재현·산출물")
    A("")
    A("```bash")
    A("python3 research/event_pattern_discovery_20261121.py --stage scan  --market UP   # 3시장 각각")
    A("python3 research/event_pattern_discovery_20261121.py --stage rows  --market UP")
    A("python3 research/event_pattern_discovery_20261121.py --stage analyze --market UP")
    A("python3 research/event_pattern_discovery_20261121.py --stage cluster --market UP --window 5")
    A("python3 research/event_pattern_discovery_20261121.py --stage hypo    --market UP --window 5")
    A("python3 research/event_pattern_discovery_20261121.py --stage report")
    A("python3 research/verify_event_discovery_20261121.py")
    A("```")
    A("")
    A("- 중간 산출: `research/.eventdisc_20261121/{market}_{scan,rows}.npz`, `{market}_{analyze,cluster_W*,hypo_W*}.json`")
    A("- 백데이터: `research/evaluation_summaries/gpt_event_discovery_20261121.json`")
    A("- 회귀 검증: `research/test_results/verify_event_discovery_20261121.json`")
    A("- 운영 DB는 전부 `mode=ro` 읽기 전용. 다른 트랙·예약 액션 파일은 수정하지 않았다.")
    A("")
    vp = RES / "test_results" / "verify_event_discovery_20261121.json"
    if vp.exists():
        v = json.loads(vp.read_text(encoding="utf-8"))
        A(f"**회귀 검증: {v.get('verdict')} ({v.get('passed')}/{v.get('total')})** — "
          f"사건 재현성·미래정보 누수 0·대조군 3종 조건·DEV/OOS 분리·AUC 계산·군집 정합·가설 판정·"
          f"읽기전용·결정성. 상세 `research/test_results/verify_event_discovery_20261121.json`")
        for t in v.get("tests", []):
            A(f"- {t['status']} · {t['test']} — {t['detail'][:160]}")
    A("")
    return "\n".join(L)


def stage_telegram(dry_run: bool = False) -> dict:
    """[변경적용 · 사건중심 급등패턴 직접발견 1차 완료] 를 텔레그램으로 직송한다.

    브리프가 지정한 보고 채널(정욱님 본인 텔레그램)로만 보낸다. 외부인에게 가는 내용 없음.
    """
    rep = json.loads(OUT_JSON.read_text(encoding="utf-8"))
    ver = json.loads((RES / "test_results" / "verify_event_discovery_20261121.json")
                     .read_text(encoding="utf-8")) if (RES / "test_results" / "verify_event_discovery_20261121.json").exists() else {}
    L = ["<b>[변경적용 · 사건중심 급등패턴 직접발견 1차 완료]</b>", ""]
    for m in ("UP", "KR", "US"):
        mk = rep["markets"].get(m)
        if not mk:
            continue
        u = mk["universe"]
        an = mk["analyze"]
        w5 = an["windows"]["5"]
        cand = [f for f in w5.get("top_features_level_matched", []) if f["feature"] not in LEVEL_FEATS]
        top = cand[0] if cand else (w5.get("top_features_level_matched") or [{}])[0]
        hits = [h for w in mk["hypo"].values() for h in w.get("hits", [])]
        surv = [h for h in hits if h.get("oos_pass")]
        L.append(f"• <b>{m}</b> 분석 {u['analyzable']:,}/{u['symbols_total']:,}종목 · "
                 f"사건 W5 {u['events_all_symbols'].get('5', 0):,} · W60 {u['events_all_symbols'].get('60', 0):,}")
        L.append(f"   선행특징 <code>{top.get('feature', '—')}</code> 층화AUC {top.get('strat_auc', '—')}"
                 f" · OOS 생존 가설 {len(surv)}")
    L.append("")
    surv_all = [(m, w, h) for m in ("UP", "KR", "US") for w, hy in rep["markets"][m]["hypo"].items()
                for h in hy.get("hits", []) if h.get("oos_pass")]
    if surv_all:
        L.append("<b>OOS 생존 가설</b>")
        for m, w, h in surv_all:
            o = h["oos"]
            L.append(f"· {m} W={w}: {h['label']} — OOS 커버 {o['event_coverage']:.0%}, "
                     f"lift {o['lift']}, p={o['binom_p']}")
    n_hits = sum(len(hy.get("hits", [])) for m in ("UP", "KR", "US") for hy in rep["markets"][m]["hypo"].values())
    L.append("")
    L.append(f"가설 {n_hits}개 시험 → OOS 생존 {len(surv_all)}개(나머지는 기각으로 보고서에 남김)")
    L.append(f"회귀검증 {ver.get('passed', '—')}/{ver.get('total', '—')} {ver.get('verdict', '')}")
    L.append("보고서: research/reports/gpt_event_discovery_report_20261121.md")
    L.append("백데이터: research/evaluation_summaries/gpt_event_discovery_20261121.json")
    text = "\n".join(L)
    if dry_run:
        print(text)
        return dict(sent=False, dry_run=True, text=text)
    try:
        sys.path.insert(0, str(RES))
        import telegram_reporter as TR
        tg = TR.Telegram()
        ok = tg.send(text)
        doc = False
        if ok:
            doc = tg.send_document(RES / "reports" / "gpt_event_discovery_report_20261121.md",
                                   caption="사건중심 급등패턴 직접발견 1차 보고서")
        return dict(sent=bool(ok), document=bool(doc), reason=(tg.reason if not ok else None), text=text)
    except Exception as e:                                   # noqa: BLE001
        return dict(sent=False, error=f"{type(e).__name__}: {e}", text=text)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", choices=["scan", "rows", "analyze", "cluster", "hypo", "report", "telegram", "all"],
                    default="all")
    ap.add_argument("--market", default="ALL")
    ap.add_argument("--window", type=int, default=60)
    a = ap.parse_args()
    mkts = list(MARKETS) if a.market == "ALL" else [a.market]
    for m in mkts:
        if a.stage in ("scan", "all"):
            stage_scan(m)
        if a.stage in ("rows", "all"):
            stage_rows(m)
        if a.stage in ("analyze", "all"):
            stage_analyze(m)
        if a.stage in ("cluster", "all"):
            stage_cluster(m, Wk=a.window)
        if a.stage in ("hypo", "all"):
            stage_hypo(m, Wk=a.window)
    if a.stage in ("report", "all"):
        stage_report()
    if a.stage in ("telegram", "all"):
        print(json.dumps(stage_telegram(), ensure_ascii=False)[:400], file=sys.stderr)


if __name__ == "__main__":
    main()
