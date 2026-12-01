#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/repro_package/repro_verify.py — 독립 재현 검증기(의존성: numpy + 표준 라이브러리).

목적
  원시 시세는 재배포하지 않는다. 대신 **규칙(특징 정의·라벨·분할·선택·통계)** 과
  **결정적 합성 표본(고정 시드)** 을 공개해, 제3자(GPT 등)가 같은 계산을 자기 환경에서 다시 돌려
  우리 산출물의 수치를 독립적으로 검증할 수 있게 한다.

무엇을 재현하나 (P119 / P120 / P123 핵심 로직)
  P119  ① 1시간봉 특징 26개(모멘텀·변동성·위치·일봉 문맥·시장 국면·시간대)
        ② 전방 라벨(MFE/MAE/만기 수익) — 진입은 다음 봉 시가, 지평은 6/12/24/48/72시간
  P120  ③ 체결 필터(다음 봉 시가 갭>5%·가격 고정봉·거래량 20% 미만·신호봉 +25% 이상 제외)
        ④ 학습/검증 분할(전반 65%, 경계 72시간 엠바고) + OOS 1회 평가 + **Walk-Forward 4블록**
           (각 블록은 그 블록 시작 −72시간 이전 데이터로만 표준화·점수)
  P123  ⑤ GP 수식(텍스트) 파싱·평가 — `max/min/abs/…`, 부호 보존 안전나눗셈 포함
        ⑥ 상위 p% 선택 → 비용 차감 손익 → 일(day) 블록 부트스트랩 95% CI · 상위5일 제외 · 3블록 게이트

  ※ 신경망(P120 MLP)·부스트팅 학습 자체는 버전·스레드에 따라 비트 단위 재현이 어려워 **실행하지 않는다**.
    대신 모델이 쓰는 입력(특징·라벨·분할·체결필터)과 평가 게이트를 재현한다. 학습 사양은
    `REPRO_SPEC.md` 7절에 적었다(구조·시드·조기종료 기준). 이 선택은 `--report` 에도 표시된다.

사용
  python3 research/repro_package/repro_verify.py --report   # 지금 계산한 값 표로 출력
  python3 research/repro_package/repro_verify.py --check    # expected_outputs.json 과 대조(PASS/FAIL)
  python3 research/repro_package/repro_verify.py --emit     # expected_outputs.json 재생성(값 변경 시)
  python3 research/repro_package/repro_verify.py --json     # 계산 결과 전체 JSON
  python3 research/repro_package/test_repro_verify.py       # 단위 테스트

경계
  · 네트워크 0, DB 0, 원시 시세 0. 합성 표본은 이 파일이 시드로 직접 만든다.
  · 실데이터 수치(원장·DB)를 주장하지 않는다 — 재현 대상은 **계산 규칙**이다.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import sys

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
EXPECTED = os.path.join(HERE, "expected_outputs.json")
UNIVERSE = os.path.join(HERE, "universe_frozen.json")
VERSION = "repro_verify/1.0.1"
SEED = 20261201
N_SYM = 12
N_BARS = 900
HORIZONS = (6, 12, 24, 48, 72)
COST = {"UP": 0.0045, "KR": 0.0025, "US": 0.0015}
RTOL = 1e-6          # 부트스트랩·백분위는 라이브러리 버전에 따라 마지막 자리가 달라질 수 있다

# 재현 중 확인된 **생산 코드의 이름/값 불일치** — 숫자는 생산 코드 그대로 재현하고, 해석만 주의한다.
KNOWN_DEFECTS = [
    {"id": "P119-IDX-LABEL-SWAP",
     "where": "research/.p119/lib119.py · FEATS 31='idx_dd20', 32='idx_ma60' vs compute() 배치",
     "what": "'idx_dd20' 열에 지수/MA60−1(지수 위치), 'idx_ma60' 열에 지수/480봉 최고−1(낙폭)이 들어간다.",
     "impact": "수식 문자열의 변수 이름과 실제 계산 의미가 뒤바뀐다(예: 'idx_dd20'=낙폭으로 읽으면 틀림). "
               "P123 공식의 숫자·게이트 결과는 이 이름을 쓰지 않으므로 그대로 유효하나, 해석·보고 문구는 수정 대상.",
     "evidence": "합성 표본에서 재현 구현과 lib119.compute 를 26개 특징으로 대조: 24개 최대상대오차 6e-8, "
                 "idx_dd20·idx_ma60 두 열만 값이 서로 바뀌어 존재(열을 맞바꾸면 일치)."},
]

FEATS = [
    "r1", "r3", "r6", "r12", "r24", "r72",
    "vol24", "atr24", "rng24", "vr6_24", "vr24_120",
    "hh24", "c_ma24", "c_ma120", "ma24_120", "pos24", "upfrac24",
    "d_ret1", "d_gap", "d_dd20",
    "idx_r24", "idx_r120", "idx_ma20_60", "idx_dd20", "idx_ma60",
    "tod",
]
FI = {k: i for i, k in enumerate(FEATS)}

# 원장(research/.p123/formula_ledger.jsonl)에서 그대로 가져온 수식.
#   A: SYM-KR-001 계열(연속 점수 — 동점 없이 순위가 갈린다)
#   B: 같은 수식의 부호 반전(A 의 최하위 2%를 고르는 셈) — 순위 방향이 뒤집히면 결과도 달라져야 한다
#   ⚠ 'idx_dd20' 열의 실제 값은 '지수/MA60−1' 이다(KNOWN_DEFECTS 참조) — 수식 의미 해석 시 주의.
EXPR_A = "max(min(r1,c_ma24),(abs(ma24_120)+(-idx_dd20)))"
EXPR_B = "(-max(min(r1,c_ma24),(abs(ma24_120)+(-idx_dd20))))"


# ---------------------------------------------------------------- 기본 통계(원 정의와 동일)
def rmean(a, n):
    a = np.asarray(a, float)
    ok = ~np.isnan(a)
    x = np.where(ok, a, 0.0)
    out = np.full(len(a), np.nan)
    if len(a) < n:
        return out
    cs = np.concatenate([[0.0], np.cumsum(x)])
    cc = np.concatenate([[0.0], np.cumsum(ok.astype(float))])
    s = cs[n:] - cs[:-n]
    k = cc[n:] - cc[:-n]
    out[n - 1:] = np.where(k >= max(2, n // 2), s / np.maximum(k, 1), np.nan)
    return out


def rstd(a, n):
    a = np.asarray(a, float)
    ok = ~np.isnan(a)
    x = np.where(ok, a, 0.0)
    out = np.full(len(a), np.nan)
    if len(a) < n:
        return out
    cs = np.concatenate([[0.0], np.cumsum(x)])
    cs2 = np.concatenate([[0.0], np.cumsum(x * x)])
    cc = np.concatenate([[0.0], np.cumsum(ok.astype(float))])
    s = cs[n:] - cs[:-n]
    s2 = cs2[n:] - cs2[:-n]
    k = np.maximum(cc[n:] - cc[:-n], 1)
    mean = s / k
    var = s2 / k - mean * mean
    out[n - 1:] = np.where(k >= max(3, n // 2), np.sqrt(np.maximum(var, 0)), np.nan)
    return out


def rmax(a, n):
    a = np.asarray(a, float)
    out = np.full(len(a), np.nan)
    if len(a) < n:
        return out
    out[n - 1:] = np.max(np.lib.stride_tricks.sliding_window_view(a, n), axis=1)
    return out


def rmin(a, n):
    a = np.asarray(a, float)
    out = np.full(len(a), np.nan)
    if len(a) < n:
        return out
    out[n - 1:] = np.min(np.lib.stride_tricks.sliding_window_view(a, n), axis=1)
    return out


# ---------------------------------------------------------------- 합성 표본(고정 시드)
def synth_bars(seed=SEED, n_sym=N_SYM, n_bars=N_BARS, market="UP"):
    """결정적 합성 1시간봉 + 시장 지수.

    가격: 로그정규 수익률(평균 0, 표준편차 0.3~0.6%) + 드문 급변(0.4% 확률 ±3~8%) — 급등·급락을
    모두 넣고 표본 평균을 0으로 맞춰 **선택 능력이 없으면 평균이 0 근처**가 되게 한다
    (음성 대조가 통과하면 안 되는 이유).
    반환: dict(sym, ts, o, h, l, c, v, val, names, index{ts, close})
    """
    rng = np.random.default_rng(seed)
    t0 = 1794000000 - (1794000000 % 3600)          # 시간 경계에 맞춘 시작
    ts = t0 + 3600 * np.arange(n_bars, dtype=np.int64)
    sym, o, h, l, c, v = [], [], [], [], [], []
    idx_ret = np.zeros(n_bars)
    for s in range(n_sym):
        px0 = float(rng.uniform(100.0, 50000.0))
        sd = float(rng.uniform(0.003, 0.006))
        ret = rng.normal(0.0, sd, n_bars)
        jump = rng.random(n_bars) < 0.004
        mag = rng.uniform(0.03, 0.08, n_bars) * np.where(rng.random(n_bars) < 0.5, 1.0, -1.0)
        ret = ret + np.where(jump, mag, 0.0)
        ret = ret - ret.mean()          # 표본 추세 제거 — 선택 능력이 없으면 기대 손익이 0(비용만 남는다)
        close = px0 * np.exp(np.cumsum(ret))
        open_ = np.concatenate([[px0], close[:-1]])
        rng_amp = np.abs(rng.normal(0.004, 0.002, n_bars))
        high = np.maximum(open_, close) * (1 + rng_amp)
        low = np.minimum(open_, close) * (1 - rng_amp)
        vol = np.round(np.exp(rng.normal(8.0, 0.7, n_bars))).astype(float)
        # 거래가 없던 봉 흉내(가격 고정)를 0.5% 확률로
        lock = rng.random(n_bars) < 0.005
        high[lock] = open_[lock]
        low[lock] = open_[lock]
        close[lock] = open_[lock]
        sym.append(np.full(n_bars, s, dtype=np.int32))
        o.append(open_)
        h.append(high)
        l.append(low)
        c.append(close)
        v.append(vol)
        idx_ret += ret / n_sym
    idx_close = 2000.0 * np.exp(np.cumsum(idx_ret + rng.normal(0, 0.001, n_bars)))
    return dict(sym=np.concatenate(sym), ts=np.tile(ts, n_sym),
                o=np.concatenate(o), h=np.concatenate(h), l=np.concatenate(l),
                c=np.concatenate(c), v=np.concatenate(v), val=np.concatenate(c) * np.concatenate(v),
                names=np.array(["SYM%02d" % i for i in range(n_sym)]),
                index=dict(ts=ts, close=idx_close), market=market)


# ---------------------------------------------------------------- P119: 특징
def compute_features(d):
    """lib119.compute 와 같은 정의(26개 부분집합). `REPRO_SPEC.md` 4절의 수식과 1:1 대응."""
    n = len(d["c"])
    F = np.full((n, len(FEATS)), np.nan)
    sym, ts, o, h, l, c, v, val = d["sym"], d["ts"], d["o"], d["h"], d["l"], d["c"], d["v"], d["val"]
    ikeys = np.asarray(d["index"]["ts"], np.int64)
    ivals = np.asarray(d["index"]["close"], float)
    starts = np.flatnonzero(np.r_[True, sym[1:] != sym[:-1]])
    ends = np.r_[starts[1:], n]
    for a, b in zip(starts, ends):
        m = b - a
        if m < 30:
            continue
        oo, hh, ll, cc, vv, vv2, tt = o[a:b], h[a:b], l[a:b], c[a:b], v[a:b], val[a:b], ts[a:b]
        r1 = np.full(m, np.nan)
        r1[1:] = cc[1:] / cc[:-1] - 1
        r1[0] = 0.0
        F[a:b, FI["r1"]] = r1
        for k, col in [(3, "r3"), (6, "r6"), (12, "r12"), (24, "r24"), (72, "r72")]:
            x = np.full(m, np.nan)
            if m > k:
                x[k:] = cc[k:] / cc[:-k] - 1
            F[a:b, FI[col]] = x
        F[a:b, FI["vol24"]] = rstd(r1, 24)
        tr = np.full(m, np.nan)
        tr[1:] = np.maximum(hh[1:] - ll[1:], np.maximum(np.abs(hh[1:] - cc[:-1]), np.abs(ll[1:] - cc[:-1])))
        tr[0] = hh[0] - ll[0]
        F[a:b, FI["atr24"]] = rmean(tr, 24) / cc
        rmax24, rmin24 = rmax(hh, 24), rmin(ll, 24)
        F[a:b, FI["rng24"]] = (rmax24 - rmin24) / cc
        vm6, vm24, vm120 = rmean(vv, 6), rmean(vv, 24), rmean(vv, 120)
        with np.errstate(divide="ignore", invalid="ignore"):
            F[a:b, FI["vr6_24"]] = vm6 / vm24
            F[a:b, FI["vr24_120"]] = vm24 / vm120
            F[a:b, FI["hh24"]] = cc / rmax(hh, 24) - 1
            ma24, ma120 = rmean(cc, 24), rmean(cc, 120)
            F[a:b, FI["c_ma24"]] = cc / ma24 - 1
            F[a:b, FI["c_ma120"]] = cc / ma120 - 1
            F[a:b, FI["ma24_120"]] = ma24 / ma120 - 1
            F[a:b, FI["pos24"]] = (cc - rmin24) / (rmax24 - rmin24)
        up = (r1 > 0).astype(float)
        up[0] = 0.0
        F[a:b, FI["upfrac24"]] = rmean(up, 24)
        # 일봉 문맥 — UTC 날짜로 리샘플, '전일까지'만 사용
        uday, inv = np.unique(tt // 86400, return_inverse=True)
        if len(uday) >= 3:
            nd = len(uday)
            dclose = np.full(nd, np.nan)
            dopen = np.full(nd, np.nan)
            dhigh = np.full(nd, np.nan)
            for k in range(nd):
                sel = inv == k
                dopen[k] = oo[sel][0]
                dclose[k] = cc[sel][-1]
                dhigh[k] = hh[sel].max()
            dr = np.full(nd, np.nan)
            dr[1:] = dclose[1:] / dclose[:-1] - 1
            dmax20 = rmax(dhigh, 20)
            pv = inv - 1
            okp = pv >= 0

            def prev(x):
                out = np.full(m, np.nan)
                out[okp] = x[np.maximum(pv[okp], 0)]
                return out

            F[a:b, FI["d_ret1"]] = prev(dr)
            with np.errstate(divide="ignore", invalid="ignore"):
                F[a:b, FI["d_gap"]] = np.where(
                    okp, dopen[inv] / np.where(okp, dclose[np.maximum(pv, 0)], np.nan) - 1, np.nan)
                F[a:b, FI["d_dd20"]] = prev(dclose / dmax20 - 1)
        # 시장 국면 — 봉 시각 기준 지수 특징(해당 시각까지)
        if len(ikeys):
            pos = np.searchsorted(ikeys, tt, side="right") - 1
            ic = np.where(pos >= 0, ivals[np.maximum(pos, 0)], np.nan)

            def back(k):
                out = np.full(m, np.nan)
                if m > k:
                    out[k:] = ic[:-k]
                return out

            with np.errstate(divide="ignore", invalid="ignore"):
                F[a:b, FI["idx_r24"]] = ic / back(24) - 1
                F[a:b, FI["idx_r120"]] = ic / back(120) - 1
            icf = ic.copy()
            lastv = np.nan
            for k in range(m):
                if np.isnan(icf[k]):
                    icf[k] = lastv
                else:
                    lastv = icf[k]
            ma20, ma60 = rmean(icf, 120), rmean(icf, 360)
            with np.errstate(divide="ignore", invalid="ignore"):
                # ⚠ 생산 코드(lib119.compute)의 **열 배치를 그대로** 따른다. 이름과 값이 뒤바뀌어 있다:
                #   'idx_dd20' 열에는 지수/MA60 − 1 이, 'idx_ma60' 열에는 지수/480봉 최고 − 1 이 들어간다.
                #   (FEATS 이름 순서상 31=idx_dd20, 32=idx_ma60 인데 코드가 31←icf/ma60, 32←icf/rmax480)
                #   재현이 목적이므로 값을 그대로 옮기고, 이 결함은 KNOWN_DEFECTS 에 적어 보고한다.
                F[a:b, FI["idx_ma20_60"]] = ma20 / ma60 - 1
                F[a:b, FI["idx_dd20"]] = icf / ma60 - 1
                F[a:b, FI["idx_ma60"]] = icf / rmax(icf, 480) - 1
        F[a:b, FI["tod"]] = (tt % 86400) / 86400.0
    return F


# ---------------------------------------------------------------- P119: 전방 라벨
def forward(d, horizons=HORIZONS):
    """각 봉 i → 진입 i+1 시가, H시간 안 최고/최저/만기 종가(lib119.forward 동일 규칙)."""
    n = len(d["c"])
    sym, ts, o, h, l, c = d["sym"], d["ts"], d["o"], d["h"], d["l"], d["c"]
    nh = len(horizons)
    mfe = np.full((n, nh), np.nan)
    mae = np.full((n, nh), np.nan)
    term = np.full((n, nh), np.nan)
    entry = np.full(n, np.nan)
    starts = np.flatnonzero(np.r_[True, sym[1:] != sym[:-1]])
    ends = np.r_[starts[1:], n]
    for a, b in zip(starts, ends):
        m = b - a
        if m < 30:
            continue
        oo, hh, ll, cc, tt = o[a:b], h[a:b], l[a:b], c[a:b], ts[a:b]
        e = np.full(m, np.nan)
        e[:-1] = oo[1:]
        entry[a:b] = e
        for j, H in enumerate(horizons):
            deadline = tt + H * 3600
            ex = np.searchsorted(tt, deadline, side="right") - 1
            span = ex - np.arange(m)
            valid = (span >= 1) & np.isfinite(e) & (e > 0)
            idx = np.arange(m)
            cmax = np.full(m, -np.inf)
            cmin = np.full(m, np.inf)
            K = int(min(H, span[valid].max() if valid.any() else 0))
            for k in range(1, K + 1):
                act = valid & (span >= k)
                sel = act & (idx + k < m)
                cmax[sel] = np.maximum(cmax[sel], hh[idx[sel] + k])
                cmin[sel] = np.minimum(cmin[sel], ll[idx[sel] + k])
            last = np.where(valid, cc[np.clip(ex, 0, m - 1)], np.nan)
            with np.errstate(divide="ignore", invalid="ignore"):
                mfe[a:b, j] = np.where(valid, cmax / e - 1, np.nan)
                mae[a:b, j] = np.where(valid, cmin / e - 1, np.nan)
                term[a:b, j] = np.where(valid, last / e - 1, np.nan)
    return dict(entry=entry, mfe=mfe, mae=mae, term=term)


def payoff(fw, H, TP, cost):
    """목표(TP) 도달이면 TP, 아니면 만기 수익 — 왕복 비용 차감(lib120.payoff 동일 규칙)."""
    j = HORIZONS.index(H)
    mfe = fw["mfe"][:, j]
    term = fw["term"][:, j]
    hit = np.isfinite(mfe) & (mfe >= TP)
    pay = np.where(hit, TP, term)
    ok = np.isfinite(pay) & np.isfinite(fw["entry"]) & (fw["entry"] > 0)
    net = np.where(ok, pay - cost, np.nan)
    return net, hit, ok


# ---------------------------------------------------------------- P120: 체결 필터·분할
def fill_ok(d, fw, ok, max_gap=0.05, max_bar=0.25, vol_frac=0.2):
    """다음 봉 시가 갭>5% · 가격 고정봉(시=고=저) · 진입봉 거래량<신호봉 20% · 신호봉 +25% 이상 제외."""
    n = len(d["c"])
    nxt = np.minimum(np.arange(n) + 1, n - 1)
    sym, o, h, l, c, v = d["sym"], d["o"], d["h"], d["l"], d["c"], d["v"]
    with np.errstate(divide="ignore", invalid="ignore"):
        same = (np.arange(n) + 1 < n) & (sym[nxt] == sym)
        gap = o[nxt] / c - 1
        lock = (o[nxt] == h[nxt]) & (h[nxt] == l[nxt])
        vshort = v[nxt] < vol_frac * v
        move = c / o - 1
    return ok & same & np.isfinite(gap) & (gap <= max_gap) & ~lock & ~vshort & (v[nxt] > 0) & (move < max_bar)


def split_hourly(ts, frac=0.65, embargo_h=72):
    """전반 65% = 개발(끝 72시간 엠바고), 후반 35% = OOS(1회 평가)."""
    t0, t1 = int(ts.min()), int(ts.max())
    cut = int(t0 + frac * (t1 - t0))
    dev = ts < cut - embargo_h * 3600
    oos = ts >= cut
    dm = ts[dev]
    mid = int(dm.min() + 0.5 * (dm.max() - dm.min())) if dm.size else cut
    return dict(dev=dev, dev1=dev & (ts < mid), dev2=dev & (ts >= mid), oos=oos, cut=cut, mid=mid)


def wf_blocks(ts, frac=0.65, n_oos=4, embargo_h=72):
    """OOS 구간을 시간순 4블록으로 나눈다(각 블록은 '그 블록 이전 데이터'로만 학습·표준화).

    P120 `wf.py` 와 같은 발상 — 개발 구간은 전반 65%, OOS 는 후반 35% 를 4등분하고,
    블록 시작에서 엠바고(1h 데이터 3일=72시간)를 뺀 시점까지의 데이터만 학습에 쓴다.
    """
    t0, t1 = int(ts.min()), int(ts.max())
    cut = int(t0 + frac * (t1 - t0))
    oos = ts >= cut
    ot = ts[oos]
    if ot.size == 0:
        return []
    edges = np.quantile(ot, np.linspace(0, 1, n_oos + 1))
    out = []
    for k in range(n_oos):
        a, b = int(edges[k]), int(edges[k + 1])
        hold = oos & (ts >= a) & (ts <= b)
        train = ts < a - embargo_h * 3600
        if hold.any() and train.sum() > 100:
            out.append({"k": k, "start": a, "end": b, "hold": hold, "train": train})
    return out


def standardize(F, rows, a, b):
    """개발 구간(rows) 중앙값·IQR 로 고정 — 전체 구간 통계 사용 금지(미래참조 방지)."""
    import warnings
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", RuntimeWarning)      # 전부 NaN 인 열(초기 구간) 경고는 무해
        med = np.nanmedian(F[rows], axis=0)
        iqr = np.nanpercentile(F[rows], 75, axis=0) - np.nanpercentile(F[rows], 25, axis=0)
    iqr = np.where(np.isfinite(iqr) & (iqr > 1e-9), iqr, 1.0)
    med = np.where(np.isfinite(med), med, 0.0)
    x = (F[a:b] - med) / iqr
    x = np.nan_to_num(x, nan=0.0, posinf=8.0, neginf=-8.0)
    return np.clip(x, -8.0, 8.0)


# ---------------------------------------------------------------- P123: 수식 파서·평가
TOKEN = re.compile(r"\s*(?:(\d+\.?\d*)|([A-Za-z_][A-Za-z_0-9]*)|(.))")


def parse_expr(text):
    """텍스트 수식 → 트리. 문법: 숫자 · 변수 · + - * / · 단항 - · max(a,b) · min(a,b) · abs(a)."""
    toks = []
    for m in TOKEN.finditer(text):
        num, name, op = m.groups()
        if num is not None:
            toks.append(("num", float(num)))
        elif name is not None:
            toks.append(("name", name))
        elif op is not None and not op.isspace():
            toks.append(("op", op))
    pos = [0]

    def peek():
        return toks[pos[0]] if pos[0] < len(toks) else (None, None)

    def take():
        t = peek()
        pos[0] += 1
        return t

    def expr():
        node = term()
        while peek() in (("op", "+"), ("op", "-")):
            op = take()[1]
            node = ("b", "add" if op == "+" else "sub", node, term())
        return node

    def term():
        node = unary()
        while peek() in (("op", "*"), ("op", "/")):
            op = take()[1]
            node = ("b", "mul" if op == "*" else "sdiv", node, unary())
        return node

    def unary():
        if peek() == ("op", "-"):
            take()
            return ("u", "neg", unary())
        if peek() == ("op", "+"):
            take()
            return unary()
        return atom()

    def atom():
        kind, val = take()
        if kind == "num":
            return ("c", val)
        if kind == "op" and val == "(":
            node = expr()
            if peek() != ("op", ")"):
                raise ValueError("unbalanced paren in %r" % text)
            take()
            return node
        if kind == "name":
            if peek() == ("op", "("):
                take()
                args = [expr()]
                while peek() == ("op", ","):
                    take()
                    args.append(expr())
                if peek() != ("op", ")"):
                    raise ValueError("bad call %r" % text)
                take()
                if val in ("max", "min") and len(args) == 2:
                    return ("b", val, args[0], args[1])
                if val == "abs" and len(args) == 1:
                    return ("u", "abs", args[0])
                raise ValueError("unsupported call %r" % val)
            if val not in FI:
                raise ValueError("unknown var %r" % val)
            return ("f", FI[val])
        raise ValueError("unexpected token %r" % (val,))

    tree = expr()
    if pos[0] != len(toks):
        raise ValueError("trailing tokens in %r" % text)
    return tree


def _sdiv(a, b):
    """부호 보존 안전 나눗셈 a/(|b|+1e-3) — gp_symbolic._sdiv 와 동일."""
    b = np.asarray(b, float)
    d = np.abs(b) + 1e-3
    q = a / d
    return np.where(b >= 0, q, -q)


def ev(node, cols):
    t = node[0]
    if t == "f":
        return cols[node[1]]
    if t == "c":
        return node[1]
    if t == "u":
        op, x = node[1], ev(node[2], cols)
        if op == "abs":
            return np.abs(x)
        if op == "neg":
            return -x
        if op == "tanh":
            return np.tanh(x)
        if op == "log1p_abs":
            return np.sign(x) * np.log1p(np.abs(x))
        if op == "sign_sqrt":
            return np.sign(x) * np.sqrt(np.abs(x))
        raise ValueError(op)
    op, a, b = node[1], ev(node[2], cols), ev(node[3], cols)
    if op == "add":
        return a + b
    if op == "sub":
        return a - b
    if op == "mul":
        return a * b
    if op == "sdiv":
        return _sdiv(a, b)
    if op == "max":
        return np.maximum(a, b)
    if op == "min":
        return np.minimum(a, b)
    raise ValueError(op)


# ---------------------------------------------------------------- P123: 선택·게이트 통계
def boot_ci(x, days, n_boot=2000, seed=7):
    """일(day) 블록 부트스트랩 95% CI — 같은 날 표본을 함께 재표집(자기상관 보존)."""
    x = np.asarray(x, float)
    ok = ~np.isnan(x)
    x, days = x[ok], np.asarray(days)[ok]
    if len(x) < 5:
        return (float("nan"), float("nan"), float("nan"))
    uniq, inv = np.unique(days, return_inverse=True)
    sums = np.zeros(len(uniq))
    cnts = np.zeros(len(uniq))
    np.add.at(sums, inv, x)
    np.add.at(cnts, inv, 1)
    rng = np.random.default_rng(seed)
    m = len(uniq)
    means = np.empty(n_boot)
    for b in range(n_boot):
        s = rng.integers(0, m, m)
        c = cnts[s].sum()
        means[b] = sums[s].sum() / c if c else np.nan
    lo, hi = np.nanpercentile(means, [2.5, 97.5])
    return (float(np.mean(x)), float(lo), float(hi))


def gate_stats(net, days, top_k=5, nblk=3):
    """선택 표본의 평균·CI 하한·상위5일 제외 평균·시간 3블록 평균 (P123 승격 게이트 입력)."""
    net = np.asarray(net, float)
    ok = ~np.isnan(net)
    net, days = net[ok], np.asarray(days)[ok]
    if len(net) == 0:
        return {"n": 0}
    mean, lo, hi = boot_ci(net, days)
    uniq, inv = np.unique(days, return_inverse=True)
    contrib = np.zeros(len(uniq))
    np.add.at(contrib, inv, net)
    drop = set(np.argsort(contrib)[-top_k:].tolist()) if len(uniq) > top_k else set()
    keep = ~np.isin(inv, list(drop))
    order = np.argsort(days, kind="stable")
    blocks = []
    for k in range(nblk):
        part = order[k * len(order) // nblk:(k + 1) * len(order) // nblk]
        blocks.append(float(np.mean(net[part])) if len(part) else float("nan"))
    d = {"n": int(len(net)), "mean": mean, "ci_lo": lo, "ci_hi": hi,
         "mean_ex_top5": float(np.mean(net[keep])) if keep.sum() else None,
         "blocks": blocks}
    d["gate_pass"] = bool(mean > 0 and lo > 0 and d["mean_ex_top5"] is not None
                          and d["mean_ex_top5"] > 0 and all(b > 0 for b in blocks))
    return d


def select_top(score, mask, pct, min_k=40):
    """국면 내 상위 p% 선택(최소 min_k) — P123 의 두 선택률(p=2·5)과 같은 방식."""
    idx = np.flatnonzero(mask)
    if len(idx) == 0:
        return idx
    k = max(int(round(len(idx) * pct / 100.0)), min_k)
    k = min(k, len(idx))
    order = idx[np.argsort(-score[idx], kind="stable")]
    return order[:k]


def evaluate_score(d, fw, score, pct, market="KR", H=72, TP=0.10, label=None):
    """점수 배열 → 상위 p% 선택 → 비용 차감 손익 → 게이트 통계."""
    net, hit, ok = payoff(fw, H, TP, COST[market])
    fok = fill_ok(d, fw, ok)
    sp = split_hourly(d["ts"])
    score = np.asarray(score, float)
    sel = select_top(score, sp["oos"] & fok, pct)
    days = (d["ts"][sel] // 86400).astype(np.int64)
    st = gate_stats(net[sel], days)
    st["expr"] = label
    st["p_select"] = pct
    st["score_sum_selected"] = round(float(np.sum(score[sel])), 6) if len(sel) else 0.0
    st["score_unique_selected"] = int(len(np.unique(score[sel]))) if len(sel) else 0  # 동점 여부
    return st


def standardized_cols(F, d):
    """개발 구간 중앙값·IQR 로 표준화한 피처 열(전 구간에 같은 변환 적용)."""
    sp = split_hourly(d["ts"])
    dev_rows = np.flatnonzero(sp["dev"])
    X = standardize(F, dev_rows, 0, len(F))
    return [X[:, i] for i in range(F.shape[1])]


def evaluate_expr(F, d, fw, expr, pct, market="KR", H=72, TP=0.10):
    cols = standardized_cols(F, d)
    score = np.asarray(ev(parse_expr(expr), cols), float)
    return evaluate_score(d, fw, score, pct, market, H, TP, label=expr)


def evaluate_expr_wf(F, d, fw, expr, pct, market="KR", H=72, TP=0.10):
    """Walk-Forward 재현 — 블록마다 '그 이전 데이터'로 표준화·점수·선택하고 OOS 를 모아 게이트."""
    net, hit, ok = payoff(fw, H, TP, COST[market])
    fok = fill_ok(d, fw, ok)
    chosen, days, blocks_mean = [], [], []
    for b in wf_blocks(d["ts"]):
        tr = np.flatnonzero(b["train"])
        Xb = standardize(F, tr, 0, len(F))
        score = np.asarray(ev(parse_expr(expr), [Xb[:, i] for i in range(F.shape[1])]), float)
        sel = select_top(score, b["hold"] & fok, pct)
        if len(sel) == 0:
            continue
        chosen.append(sel)
        days.append((d["ts"][sel] // 86400).astype(np.int64))
        blocks_mean.append(float(np.nanmean(net[sel])))
    if not chosen:
        return {"state": "unmeasured", "note": "Walk-Forward 블록을 만들 수 없다", "expr": expr}
    sel = np.concatenate(chosen)
    dayv = np.concatenate(days)
    st = gate_stats(net[sel], dayv)
    st.update({"expr": expr, "p_select": pct, "state": "measured",
               "wf_block_means": [round(x, 6) for x in blocks_mean]})
    return st


# ---------------------------------------------------------------- 유니버스 지문
def universe_check(path=UNIVERSE):
    """동결 유니버스의 해시를 다시 계산해 원본 산출물과 대조.

    원 정의(research_universe.py): sha256(json.dumps({market, cutoff, lookback_days, n,
    price_floor, symbols}, sort_keys=True).encode())[:16]
    """
    if not os.path.exists(path):
        return {"state": "unmeasured", "note": "universe_frozen.json 없음"}
    with open(path, encoding="utf-8") as f:
        doc = json.load(f)
    out = {}
    for mk, m in doc["markets"].items():
        payload = dict(market=mk, cutoff=int(m["cutoff_epoch"]), lookback_days=int(m["lookback_days"]),
                       n=int(m["n_picked"]), price_floor=float(m["price_floor"]),
                       symbols=list(m["symbols"]))
        h = hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()[:16]
        out[mk] = {"n": len(m["symbols"]), "computed": h, "expected": m["universe_hash"],
                   "match": h == m["universe_hash"], "cutoff_kst": m["cutoff_kst"]}
    out["state"] = "measured"
    out["all_match"] = all(v["match"] for v in out.values() if isinstance(v, dict) and "match" in v)
    return out


# ---------------------------------------------------------------- 전체 실행
def run_all():
    d = synth_bars()
    F = compute_features(d)
    fw = forward(d)
    ok = np.isfinite(fw["entry"]) & (fw["entry"] > 0)
    sp = split_hourly(d["ts"])
    j = HORIZONS.index(72)
    finite = np.isfinite(F)
    out = {
        "version": VERSION,
        "seed": SEED,
        "synthetic": {"n_symbols": int(len(d["names"])), "n_bars": int(len(d["c"])),
                      "symbols": [str(x) for x in d["names"]],
                      "first_ts": int(d["ts"].min()), "last_ts": int(d["ts"].max())},
        "features": {
            "names": FEATS,
            "n_rows": int(F.shape[0]),
            "finite_ratio": round(float(finite.mean()), 6),
            "sum": round(float(np.nansum(F)), 6),
            "abs_sum": round(float(np.nansum(np.abs(F))), 6),
            "sample_rows": {str(r): {k: round(float(F[r, FI[k]]), 8) for k in
                                     ("r1", "r12", "c_ma24", "pos24", "idx_dd20")}
                            for r in (100, 400, 800)},
        },
        "forward": {
            "horizons": list(HORIZONS),
            "n_valid_72h": int(np.isfinite(fw["mfe"][:, j]).sum()),
            "mfe72_mean": round(float(np.nanmean(fw["mfe"][:, j])), 8),
            "mfe72_median": round(float(np.nanmedian(fw["mfe"][:, j])), 8),
            "mfe72_p90": round(float(np.nanpercentile(fw["mfe"][:, j], 90)), 8),
            "term72_mean": round(float(np.nanmean(fw["term"][:, j])), 8),
        },
        "fill_filter": {
            "n_ok": int(np.isfinite(fw["entry"]).sum()),
            "n_fillable": int(fill_ok(d, fw, ok).sum()),
            "pass_rate": round(float(fill_ok(d, fw, ok).sum() / max(np.isfinite(fw["entry"]).sum(), 1)), 6),
        },
        "split": {
            "cut_ts": int(sp["cut"]), "mid_ts": int(sp["mid"]),
            "n_dev": int(sp["dev"].sum()), "n_oos": int(sp["oos"].sum()),
            "oos_first_ts": int(d["ts"][sp["oos"]].min()) if sp["oos"].any() else None,
        },
        "selection": {
            "A_p2": evaluate_expr(F, d, fw, EXPR_A, 2),
            "A_p5": evaluate_expr(F, d, fw, EXPR_A, 5),
            "B_p2_sign_flipped": evaluate_expr(F, d, fw, EXPR_B, 2),
            # 음성 대조: 의미 없는 난수 점수(고정 시드) — 게이트가 '통과'로 나오면 안 된다.
            "C_p2_noise": evaluate_score(d, fw, np.random.default_rng(SEED + 7).random(len(d["c"])), 2,
                                          label="noise(seed %d)" % (SEED + 7)),
            # Walk-Forward: OOS 4블록 × '블록 이전 데이터만' 학습(엠바고 72h)
            "A_wf_p2": dict(evaluate_expr_wf(F, d, fw, EXPR_A, 2),
                            **{"n_blocks": len(wf_blocks(d["ts"]))}),
        },
        "universe": universe_check(),
        "known_defects": KNOWN_DEFECTS,
        "not_reproduced": [
            "P120 신경망(MLP)·HGB 학습 가중치 자체(버전·스레드 의존) — 입력·분할·게이트만 재현",
            "원시 시세(재배포 제한) — 합성 표본으로 대체",
            "실데이터 구간·종목별 실적(원장 비공개 경로) — 규칙만 공개",
        ],
    }
    return out


def _close(a, b, rtol=RTOL):
    if isinstance(a, float) and isinstance(b, float):
        if math.isnan(a) and math.isnan(b):
            return True
        return abs(a - b) <= rtol * max(1.0, abs(a), abs(b))
    return a == b


def compare(expected, actual, path="", diffs=None):
    diffs = diffs if diffs is not None else []
    if isinstance(expected, dict) and isinstance(actual, dict):
        for k in expected:
            if k not in actual:
                diffs.append("%s.%s 없음" % (path, k))
            else:
                compare(expected[k], actual[k], "%s.%s" % (path, k), diffs)
        return diffs
    if isinstance(expected, list) and isinstance(actual, list):
        if len(expected) != len(actual):
            diffs.append("%s 길이 %d≠%d" % (path, len(expected), len(actual)))
            return diffs
        for i, (e, a) in enumerate(zip(expected, actual)):
            compare(e, a, "%s[%d]" % (path, i), diffs)
        return diffs
    if not _close(expected, actual):
        diffs.append("%s 기대=%r 실제=%r" % (path, expected, actual))
    return diffs


def main(argv=None):
    ap = argparse.ArgumentParser(description="독립 재현 검증")
    ap.add_argument("--report", action="store_true")
    ap.add_argument("--check", action="store_true")
    ap.add_argument("--emit", action="store_true")
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args(argv)
    out = run_all()
    if a.emit:
        with open(EXPECTED, "w", encoding="utf-8") as f:
            json.dump(out, f, ensure_ascii=False, indent=1)
        print("작성: %s" % EXPECTED)
    if a.check:
        if not os.path.exists(EXPECTED):
            print("FAIL expected_outputs.json 없음 — 먼저 --emit")
            return 2
        with open(EXPECTED, encoding="utf-8") as f:
            exp = json.load(f)
        diffs = compare({k: v for k, v in exp.items() if k != "not_reproduced"}, out)
        if diffs:
            print("FAIL 재현 불일치 %d건" % len(diffs))
            for d in diffs[:10]:
                print("  -", d)
            return 1
        print("PASS 독립 재현 일치 — 특징·라벨·분할·선택·게이트 (허용 rtol %g)" % RTOL)
        return 0
    if a.json:
        print(json.dumps(out, ensure_ascii=False, indent=1))
    if a.report or not (a.emit or a.check or a.json):
        s = out["selection"]
        print("독립 재현 — 합성 표본 %d종목×%d봉 (seed %d)" % (
            out["synthetic"]["n_symbols"], out["synthetic"]["n_bars"], out["seed"]))
        print("  특징 %d개 유한비율 %.4f · 라벨 유효 %d · 체결 통과율 %.4f" % (
            len(out["features"]["names"]), out["features"]["finite_ratio"],
            out["forward"]["n_valid_72h"], out["fill_filter"]["pass_rate"]))
        print("  MFE(72h) 평균 %.4f · 중앙 %.4f · p90 %.4f" % (
            out["forward"]["mfe72_mean"], out["forward"]["mfe72_median"], out["forward"]["mfe72_p90"]))
        u = out["universe"]
        if u.get("state") == "measured":
            print("  유니버스 해시: " + " · ".join("%s %s(%s)" % (k, v["computed"], "일치" if v["match"] else "불일치")
                                              for k, v in u.items() if isinstance(v, dict) and "computed" in v))
        print("  분할 cut=%d dev=%d oos=%d" % (
            out["split"]["cut_ts"], out["split"]["n_dev"], out["split"]["n_oos"]))
        for k in ("A_p2", "A_p5", "B_p2_sign_flipped", "C_p2_noise", "A_wf_p2"):
            v = s[k]
            print("  %-22s n=%d 평균 %+.5f CI하한 %+.5f 상위5일제외 %+.5f 블록 %s 게이트 %s" % (
                k, v["n"], v["mean"], v["ci_lo"],
                v["mean_ex_top5"] if v["mean_ex_top5"] is not None else float("nan"),
                "/".join("%+.4f" % b for b in v["blocks"]), "PASS" if v["gate_pass"] else "fail"))
        print("  재현하지 않음: " + "; ".join(out["not_reproduced"][:2]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
