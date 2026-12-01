#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""p101 — 데이터 우선(Data-first) 급등 역추적 코어.  읽기 전용.

철학: 기법을 먼저 정하지 않는다. 먼저 **실제 급등 사건을 전수 추출**하고
      (t+5분 지연 진입, +5%/+10% 도달), 그 직전 시점의 원시 시계열 특성과
      같은 시간대의 비급등 대조군을 나란히 놓아 데이터가 가르는 조건을 찾는다.

정의
  · 진입 e = t+5 (그 분에 체결이 있을 때만 유효), 지평 H=60/240분
  · mfe   = max(high[e+1..e+H]) / P[e] - 1   [%]
  · mae   = min(low [e+1..e+H]) / P[e] - 1   [%]
  · ret   = P[e+H] / P[e] - 1                [%]
  · 라벨 L(th) = mfe ≥ th + 왕복비용  → 비용 차감 후 +th%
  · onset = 라벨 True 구간의 **첫 분**(이미 급등 중인 뒤쪽 분은 학습·평가에서 제외)
경계
  · 모든 특성은 t 이하 봉만 사용. 상위 타임프레임은 **완성된 직전 봉**만.
  · DB는 열지 않는다(이미 만든 읽기전용 격자만 사용).
"""
from __future__ import annotations

import json
import os
import warnings

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
GRID = "<WORKSPACE>/research/.p100"

SPEC = {
    "UP": dict(path=f"{GRID}/grid_UP.npz", pool=150, cost=0.1999, cross_day=True, align=540),
    "UP90": dict(path=f"{GRID}/grid_UP90.npz", pool=120, cost=0.1999, cross_day=True, align=540),
    "KR": dict(path=f"{GRID}/grid_KR.npz", pool=200, cost=0.2999, cross_day=False, align=None),
    "US": dict(path=f"{GRID}/grid_US.npz", pool=300, cost=0.1999, cross_day=False, align=None),
    "US960": dict(path=f"{HERE}/grid_US960.npz", pool=300, cost=0.1999, cross_day=False, align=None),
}

DELAY = 5
HORIZONS = (60, 240)


class G:
    pass


# ─────────────────────────────────────────────────────────────── 적재
def ffill3(C, limit=5):
    out = C.copy()
    for _ in range(limit):
        out[:, 1:, :] = np.where(np.isfinite(out[:, 1:, :]), out[:, 1:, :], out[:, :-1, :])
    return out


def load(mkt, pool=None, min_fill=0.5, warm=3):
    spec = SPEC[mkt]
    z = np.load(spec["path"])
    days = z["days"].astype(np.int64)
    NS, D = int(z["nslot"]), len(days)
    syms_all = np.array([str(x) for x in z["symbols"]])
    S_all = len(syms_all)
    tv = z["tv"].reshape(D, NS, S_all)
    kp = z["keep"].reshape(D, NS, S_all)
    first = np.nansum(tv[:warm], axis=(0, 1))
    # 데이터 품질 필터: 초반 warm일 체결률(유동성·연속성) — 인과적
    fill0 = kp[:warm].mean(axis=(0, 1))
    order = np.argsort(-np.nan_to_num(first))
    order = np.array([j for j in order if fill0[j] >= min_fill])
    cols = np.sort(order[: min(pool or spec["pool"], S_all)])
    g = G()
    g.mkt, g.days, g.NS, g.D = mkt, days, NS, D
    g.syms = syms_all[cols]
    g.S = len(cols)
    g.cost = spec["cost"]
    g.cross_day = spec["cross_day"]
    g.align = spec["align"]
    g.V = tv[:, :, cols].copy()
    del tv
    g.H = z["high"].reshape(D, NS, S_all)[:, :, cols].copy()
    g.L = z["low"].reshape(D, NS, S_all)[:, :, cols].copy()
    C = z["close"].reshape(D, NS, S_all)[:, :, cols].copy()
    g.K = z["keep"].reshape(D, NS, S_all)[:, :, cols].copy()
    del z
    g.P = ffill3(C.astype(np.float32), 5)
    del C
    return g


# ─────────────────────────────────────────────────────────────── rolling (전일 꼬리 연결)
def _prepend(X, d, w, fill):
    NS, S = X.shape[1], X.shape[2]
    if d == 0:
        pad = np.full((w - 1, S), fill, np.float32)
    else:
        pad = X[d - 1, NS - (w - 1):, :]
    return np.concatenate([pad, X[d]], axis=0)


def roll_sum(X, w):
    D, NS, S = X.shape
    out = np.empty((D, NS, S), np.float32)
    for d in range(D):
        Y = _prepend(X, d, w, 0.0)
        Z = np.nan_to_num(Y, nan=0.0, posinf=0.0, neginf=0.0)
        acc = np.concatenate([np.zeros((1, S), np.float32), np.cumsum(Z, axis=0)], axis=0)
        out[d] = acc[w:] - acc[:-w]
    return out


def roll_cnt(X, w):
    D, NS, S = X.shape
    out = np.empty((D, NS, S), np.float32)
    for d in range(D):
        Y = _prepend(np.isfinite(X).astype(np.float32), d, w, 0.0)
        acc = np.concatenate([np.zeros((1, S), np.float32), np.cumsum(Y, axis=0)], axis=0)
        out[d] = acc[w:] - acc[:-w]
    return out


def roll_mean(X, w, minc=None):
    s = roll_sum(X, w)
    c = roll_cnt(X, w)
    minc = minc if minc is not None else max(3, int(w * 0.5))
    with np.errstate(invalid="ignore", divide="ignore"):
        out = s / c
    out[c < minc] = np.nan
    return out.astype(np.float32)


def _roll_mm(X, w, ismax):
    D, NS, S = X.shape
    fill = -np.inf if ismax else np.inf
    out = np.empty((D, NS, S), np.float32)
    for d in range(D):
        Xd = np.where(np.isfinite(X[d]), X[d], fill).astype(np.float32)
        pad = (np.full((w - 1, S), fill, np.float32) if d == 0
               else np.where(np.isfinite(X[d - 1, NS - (w - 1):, :]), X[d - 1, NS - (w - 1):, :], fill))
        Y = np.concatenate([pad, Xd], axis=0)
        v = np.lib.stride_tricks.sliding_window_view(Y, w, axis=0)
        out[d] = v.max(axis=2) if ismax else v.min(axis=2)
    out[~np.isfinite(out)] = np.nan
    return out


def roll_max(X, w):
    return _roll_mm(X, w, True)


def roll_min(X, w):
    return _roll_mm(X, w, False)


def _fwd(g, w, ismax, cross_day=None):
    X, D, NS, S = (g.H if ismax else g.L), g.D, g.NS, g.S
    cross = g.cross_day if cross_day is None else cross_day
    fill = -np.inf if ismax else np.inf
    out = np.full((D, NS, S), np.nan, np.float32)
    for d in range(D):
        Xd = np.where(np.isfinite(X[d]), X[d], fill).astype(np.float32)
        if cross and d + 1 < D:
            tail = np.where(np.isfinite(X[d + 1][:w]), X[d + 1][:w], fill).astype(np.float32)
        else:
            tail = np.full((w, S), fill, np.float32)
        Y = np.concatenate([Xd, tail], axis=0)
        v = np.lib.stride_tricks.sliding_window_view(Y, w, axis=0)[1:NS + 1]
        out[d] = v.max(axis=2) if ismax else v.min(axis=2)
        if not cross:
            lim = NS - w
            if lim > 0:
                out[d, lim:] = np.nan
    out[~np.isfinite(out)] = np.nan
    return out


def fwd_max(g, w, cross_day=None):
    return _fwd(g, w, True, cross_day)


def fwd_min(g, w, cross_day=None):
    return _fwd(g, w, False, cross_day)


def shift_pct(g, k):
    P = g.P.reshape(-1, g.S)
    T = P.shape[0]
    out = np.full_like(P, np.nan)
    if k < T:
        with np.errstate(invalid="ignore", divide="ignore"):
            out[k:] = (P[k:] / P[:-k] - 1.0) * 100.0
    return out.reshape(g.D, g.NS, g.S)


def shift_arr(X, k):
    X2 = X.reshape(-1, X.shape[-1])
    T = X2.shape[0]
    out = np.full_like(X2, np.nan)
    if k < T:
        out[k:] = X2[:-k]
    return out.reshape(X.shape)


# ─────────────────────────────────────────────────────────────── 라벨
def entry_exit(g, H):
    """진입 e = t+5 이후 첫 체결봉(최대 +3분), 청산 x = e+H 이후 첫 체결봉(최대 +5분)."""
    P = g.P.reshape(-1, g.S)
    K = g.K.reshape(-1, g.S)
    T, S, NS = P.shape[0], g.S, g.NS
    t = np.arange(T)
    e = np.full((T, S), -1, np.int32)
    for k in range(4):
        r = t + DELAY + k
        rr = np.minimum(r, T - 1)
        ok = (r < T)[:, None] & K[rr]
        if not g.cross_day:
            ok &= ((r // NS) == (t // NS))[:, None]
        e = np.where((e < 0) & ok, rr.astype(np.int32)[None, :] if False else rr.astype(np.int32)[:, None], e)
    x = np.full((T, S), -1, np.int32)
    ee = np.maximum(e, 0)
    for k in range(6):
        r = ee + H + k
        r = np.where(e >= 0, r, -1)
        rr = np.clip(r, 0, T - 1)
        ok = (r >= 0) & (r < T) & np.take_along_axis(K, rr, 0)
        if not g.cross_day:
            ok &= ((rr // NS) == (ee // NS))
        x = np.where((x < 0) & ok, rr.astype(np.int32), x)
    return e, x


def labels(g, H=60):
    P = g.P.reshape(-1, g.S)
    T = P.shape[0]
    e, x = entry_exit(g, H)
    ok = (e >= 0) & (x >= 0)
    ei = np.maximum(e, 0)
    xi = np.maximum(x, 0)
    pe = np.take_along_axis(P, ei, 0)
    rmx = roll_max(g.H, H).reshape(-1, g.S)
    rmn = roll_min(g.L, H).reshape(-1, g.S)
    hh = np.clip(ei + H, 0, T - 1)
    mfe = (np.take_along_axis(rmx, hh, 0) / pe - 1.0) * 100.0
    mae = (np.take_along_axis(rmn, hh, 0) / pe - 1.0) * 100.0
    ret = (np.take_along_axis(P, xi, 0) / pe - 1.0) * 100.0
    ok &= np.isfinite(pe) & (pe > 0)
    for a in (mfe, mae, ret):
        a[~ok] = np.nan
    return dict(mfe=mfe.reshape(g.D, g.NS, g.S), mae=mae.reshape(g.D, g.NS, g.S),
                ret=ret.reshape(g.D, g.NS, g.S), valid=ok.reshape(g.D, g.NS, g.S),
                e=e.reshape(g.D, g.NS, g.S), x=x.reshape(g.D, g.NS, g.S))


def onset_mask(L):
    X = L.reshape(-1, L.shape[-1])
    prev = np.zeros_like(X)
    prev[1:] = X[:-1]
    return (X & ~prev).reshape(L.shape)


# ─────────────────────────────────────────────────────────────── 세션
def session_id(g):
    """상호배타 세션 라벨(0=가장 이름 붙은 순)."""
    D, NS = g.D, g.NS
    if g.mkt.startswith("UP"):
        m = np.arange(NS)
        cond = [(m >= 480) & (m < 600), (m >= 600) & (m < 930), (m >= 930) & (m < 1320),
                (m >= 1320) | (m < 360), (m >= 360) & (m < 480)]
        names = ["reset", "asia", "eve", "us", "dawn"]
    elif g.mkt == "KR":
        m = np.arange(NS) + 540
        cond = [(m < 570), (m >= 570) & (m < 870), (m >= 870) & (m <= 930)]
        names = ["open30", "mid", "close60"]
    else:
        t0 = 240 if g.mkt == "US960" else 570
        m = np.arange(NS) + t0
        cond = [(m < 570), (m >= 570) & (m < 630), (m >= 630) & (m < 900),
                (m >= 900) & (m < 960), (m >= 960)]
        names = ["pre", "open60", "mid", "close60", "after"]
    sid = np.full(NS, len(names) - 1, np.int16)
    assigned = np.zeros(NS, bool)
    for i, c in enumerate(cond):
        c = np.asarray(c) & ~assigned
        sid[c] = i
        assigned |= c
    g.sess_names = names
    return np.broadcast_to(sid[None, :], (D, NS)).copy()


# ─────────────────────────────────────────────────────────────── 상위 타임프레임(완성봉만)
def bar_feats(g, freq):
    """freq분 완성봉 → 분 단위 (EMA21 대비 프리미엄 %, BB폭 60봉 백분위)."""
    D, NS, S = g.D, g.NS, g.S
    align = g.align
    if align is None:
        nb, nA, blen = NS // freq, D, (NS // freq) * freq
        starts = [ad * NS for ad in range(D)]
    else:
        nb, nA, blen = 1440 // freq, D - 1, 1440
        starts = [ad * NS + align for ad in range(D - 1)]
    Tb = nA * nb
    Cb = np.full((Tb, S), np.nan, np.float32)
    Pb, Hb2, Lb2, Kb = g.P.reshape(-1, S), g.H.reshape(-1, S), g.L.reshape(-1, S), g.K.reshape(-1, S)
    nrow = Pb.shape[0]
    for ad in range(nA):
        st = starts[ad]
        if st + blen > nrow:
            continue
        blk = slice(st, st + blen)
        cc = Pb[blk].reshape(nb, freq, S)
        kk = Kb[blk].reshape(nb, freq, S)
        cnt = kk.sum(axis=1)
        rev = cc[:, ::-1, :]
        fin = np.isfinite(rev)
        idx = np.argmax(fin, axis=1)
        last = np.take_along_axis(rev, idx[:, None, :], axis=1)[:, 0, :]
        last[~fin.any(axis=1)] = np.nan
        last[cnt < max(3, int(freq * 0.5))] = np.nan
        Cb[ad * nb:(ad + 1) * nb] = last
    ema = np.full((Tb, S), np.nan, np.float32)
    a = 2.0 / 22.0
    cur = np.full(S, np.nan, np.float32)
    for i in range(Tb):
        x = Cb[i]
        f = np.isfinite(x)
        cur = np.where(f, np.where(np.isfinite(cur), cur + a * (x - cur), x), cur)
        ema[i] = cur
    prem = np.where(np.isfinite(Cb) & np.isfinite(ema) & (ema > 0), (Cb / ema - 1.0) * 100.0, np.nan)
    w0, w1 = 20, 60
    bbw = np.full((Tb, S), np.nan, np.float32)
    for i in range(w0 - 1, Tb):
        x = Cb[i - w0 + 1:i + 1]
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            mu = np.nanmean(x, axis=0)
            sd = np.nanstd(x, axis=0)
        bbw[i] = 2.0 * sd / np.maximum(mu, 1e-9)
    pct = np.full((Tb, S), np.nan, np.float32)
    for i in range(w1 - 1, Tb):
        x = bbw[i - w1 + 1:i + 1]
        cur_b = bbw[i]
        num = np.nansum(x <= cur_b[None, :], axis=0)
        den = np.isfinite(x).sum(axis=0)
        pct[i] = np.where(den >= 20, num / np.maximum(den, 1), np.nan)

    t = np.arange(NS)
    jj = t if align is None else (t - align) % 1440
    idx = (jj + 1) // freq - 1
    hasbar = jj >= freq - 1
    outa = np.full((D, NS, S), np.nan, np.float32)
    outp = np.full((D, NS, S), np.nan, np.float32)
    for d in range(D):
        aday = np.full(NS, d, np.int64) if align is None else np.where(t >= align, d, d - 1)
        bg = aday * nb + idx
        ok = hasbar & (bg >= 0) & (bg < Tb)
        bg2 = np.where(ok, bg, (aday - 1) * nb + (nb - 1))
        ok2 = (bg2 >= 0) & (bg2 < Tb)
        sel = np.flatnonzero(ok2)
        if not len(sel):
            continue
        bs = bg2[sel].astype(np.int64)
        outa[d, sel, :] = prem[bs, :]
        outp[d, sel, :] = pct[bs, :] * 100.0
    return dict(above=outa, bbwp=outp)


# ─────────────────────────────────────────────────────────────── 특성
def feat(g, name):
    P = g.P
    D, NS, S = g.D, g.NS, g.S
    if name.startswith("ret") and name[3:].isdigit():
        return shift_pct(g, int(name[3:]))
    if name == "tv1":
        return np.log1p(g.V).astype(np.float32)
    if name == "tv_r5_60":
        return (roll_sum(g.V, 5) / np.maximum(roll_sum(g.V, 60) / 12.0, 1e-9)).astype(np.float32)
    if name == "tv_r15_60":
        return (roll_sum(g.V, 15) / np.maximum(roll_sum(g.V, 60) / 4.0, 1e-9)).astype(np.float32)
    if name == "tv_r60_240":
        return (roll_sum(g.V, 60) / np.maximum(roll_sum(g.V, 240) / 4.0, 1e-9)).astype(np.float32)
    if name == "tv_day":
        # 당일 누적(트레일링) 거래대금 대비 60분 거래대금 — 미래 정보 0
        cum = np.cumsum(np.nan_to_num(g.V, nan=0.0), axis=1)
        mins = np.maximum(np.arange(NS, dtype=np.float32) + 1.0, 1.0)[None, :, None]
        avg = cum / (mins / 60.0) / 60.0          # 분당 평균(당일 누적 기준)
        return (roll_sum(g.V, 60) / np.maximum(avg, 1e-9)).astype(np.float32)
    if name in ("vol15", "vol60", "vol_r"):
        r1 = shift_pct(g, 1)
        q = roll_mean(r1 * r1, 15 if name == "vol15" else 60)
        if name == "vol_r":
            a = np.sqrt(np.maximum(roll_mean(r1 * r1, 15), 0))
            b = np.sqrt(np.maximum(roll_mean(r1 * r1, 60), 0))
            return (a / np.maximum(b, 1e-9)).astype(np.float32)
        return np.sqrt(np.maximum(q, 0)).astype(np.float32)
    if name == "rng_r5_60":
        a = roll_max(g.H, 5) - roll_min(g.L, 5)
        b = roll_max(g.H, 60) - roll_min(g.L, 60)
        return (a / np.maximum(b, 1e-9) * 100).astype(np.float32)
    if name.startswith("rng") and name[3:].isdigit():
        w = int(name[3:])
        return ((roll_max(g.H, w) - roll_min(g.L, w)) / np.maximum(P, 1e-9) * 100).astype(np.float32)
    if name == "body1":
        rng = np.maximum(g.H - g.L, 1e-9)
        return (np.abs(P - shift_arr(P, 1)) / rng).astype(np.float32)
    if name == "upwick5":
        rng = np.maximum(g.H - g.L, 1e-9)
        mx = np.maximum(P, shift_arr(P, 1))
        return roll_mean((g.H - mx) / rng, 5).astype(np.float32)
    if name == "lowick5":
        rng = np.maximum(g.H - g.L, 1e-9)
        mn = np.minimum(P, shift_arr(P, 1))
        return roll_mean((mn - g.L) / rng, 5).astype(np.float32)
    if name == "bull10":
        return roll_mean((P > shift_arr(P, 1)).astype(np.float32), 10).astype(np.float32)
    if name == "pos60":
        hi, lo = roll_max(g.H, 60), roll_min(g.L, 60)
        return ((P - lo) / np.maximum(hi - lo, 1e-9)).astype(np.float32)
    if name in ("dist_hi60", "dist_hi240"):
        w = 60 if name.endswith("60") else 240
        return ((P / np.maximum(roll_max(g.H, w), 1e-9) - 1.0) * 100).astype(np.float32)
    if name == "dist_dayhi":
        # 당일 **러닝** 최고가(그 분까지) — 미래 정보 0
        Hf = np.where(np.isfinite(g.H), g.H, -np.inf)
        run = np.maximum.accumulate(Hf, axis=1)
        run[~np.isfinite(run)] = np.nan
        return ((P / np.maximum(run, 1e-9) - 1.0) * 100).astype(np.float32)
    if name == "dist_dayopen":
        first = g.P[:, 0, :][:, None, :]
        return ((P / np.maximum(first, 1e-9) - 1.0) * 100).astype(np.float32)
    if name == "vwap60":
        num = roll_sum(P * g.V, 60)
        den = roll_sum(g.V, 60)
        with np.errstate(invalid="ignore", divide="ignore"):
            vw = num / np.maximum(den, 1e-9)
        return ((P / np.maximum(vw, 1e-9) - 1.0) * 100).astype(np.float32)
    if name.startswith("sma") and name[3:-1].isdigit():
        w = int(name[3:-1])
        return ((P / np.maximum(roll_mean(P, w), 1e-9) - 1.0) * 100).astype(np.float32)
    if name == "rsi14":
        r1 = shift_pct(g, 1)
        up = roll_mean(np.maximum(r1, 0), 14)
        dn = roll_mean(np.maximum(-r1, 0), 14)
        return (100.0 - 100.0 / (1.0 + up / np.maximum(dn, 1e-9))).astype(np.float32)
    if name in ("rank15", "rank60"):
        r = shift_pct(g, 15 if name == "rank15" else 60)
        order = np.argsort(np.argsort(np.nan_to_num(r, nan=-1e9), axis=2), axis=2)
        cnt = np.isfinite(r).sum(axis=2)[:, :, None]
        return (order / np.maximum(cnt - 1, 1)).astype(np.float32)
    if name in ("rel15", "rel60", "mkt15", "breadth15"):
        r = shift_pct(g, 60 if name == "rel60" else 15)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            m = np.nanmean(r, axis=2)[:, :, None]
        if name == "mkt15":
            return np.broadcast_to(m, r.shape).astype(np.float32).copy()
        if name == "breadth15":
            return np.broadcast_to(np.nanmean((r > 0).astype(np.float32), axis=2)[:, :, None],
                                   r.shape).astype(np.float32).copy()
        return (r - m).astype(np.float32)
    if name == "liq_pctl":
        tv60 = roll_sum(g.V, 60)
        order = np.argsort(np.argsort(np.nan_to_num(tv60, nan=-1e9), axis=2), axis=2)
        return (order / max(g.S - 1, 1)).astype(np.float32)
    if name in ("act15", "gap60"):
        kf = g.K.astype(np.float32)
        w = 15 if name == "act15" else 60
        a = roll_mean(kf, w, minc=3)
        return a if name == "act15" else (1.0 - a).astype(np.float32)
    if name == "tod":
        return np.broadcast_to(np.arange(NS, dtype=np.float32)[None, :, None], (D, NS, S)).copy()
    if name == "dow":
        dw = ((g.days + 3) % 7).astype(np.float32)
        return np.broadcast_to(dw[:, None, None], (D, NS, S)).copy()
    if name == "sess":
        return session_id(g).astype(np.float32)[:, :, None].repeat(S, axis=2)
    if name in ("ema1h", "bbw1h", "ema4h", "bbw4h"):
        freq = 60 if name.endswith("1h") else 240
        if not hasattr(g, "_bars"):
            g._bars = {}
        if freq not in g._bars:
            g._bars[freq] = bar_feats(g, freq)
        b = g._bars[freq]
        return (b["above"] if name.startswith("ema") else b["bbwp"]).astype(np.float32)
    raise KeyError(name)


FEATURES = [
    "ret1", "ret3", "ret5", "ret15", "ret30", "ret60", "ret120", "ret240",
    "tv1", "tv_r5_60", "tv_r15_60", "tv_r60_240", "tv_day",
    "vol15", "vol60", "vol_r", "rng5", "rng15", "rng60", "rng_r5_60",
    "body1", "upwick5", "lowick5", "bull10",
    "pos60", "dist_hi60", "dist_hi240", "dist_dayhi", "dist_dayopen", "vwap60",
    "sma5r", "sma20r", "rsi14",
    "rank15", "rank60", "rel15", "rel60", "breadth15", "mkt15", "liq_pctl",
    "act15", "gap60", "tod", "dow", "sess",
    "ema1h", "bbw1h", "ema4h",
]


# ─────────────────────────────────────────────────────────────── 패널
def build_panel(mkt, max_neg=250_000, seed=5, thresh=(5.0, 10.0), H=60):
    g = load(mkt)
    lab = labels(g, H)
    lab240 = labels(g, 240)
    cost = g.cost
    rng = np.random.default_rng(seed)
    valid = lab["valid"]
    info, rows_out = {}, {}
    for th in thresh:
        L = (lab["mfe"] >= th + cost) & valid
        on = onset_mask(L)
        n_on = int(on.sum())
        neg = valid & ~L
        near = on.copy()
        for k in (1, 2, 3):
            near[:, k:, :] |= on[:, :-k, :]
            near[:, :-k, :] |= on[:, k:, :]
        neg &= ~near
        n_neg_all = int(neg.sum())
        p = min(1.0, max_neg / max(n_neg_all, 1))
        ri, ci, di = np.nonzero(neg)
        if p < 1.0:
            sel = rng.random(len(ri)) < p
            ri, ci, di = ri[sel], ci[sel], di[sel]
        po, pc, pd = np.nonzero(on)
        rows_out[str(int(th))] = dict(
            R=np.concatenate([po, ri]).astype(np.int64),
            C=np.concatenate([pc, ci]).astype(np.int64),
            day=np.concatenate([pd, di]).astype(np.int64),
            y=np.concatenate([np.ones(len(po), np.int8), np.zeros(len(ri), np.int8)]),
            w=np.concatenate([np.ones(len(po), np.float32),
                              np.full(len(ri), 1.0 / max(p, 1e-6), np.float32)]))
        info[str(int(th))] = dict(onset=n_on, neg_pop=n_neg_all, neg_sampled=int(len(ri)),
                                  p_neg=round(p, 5),
                                  base_rate=round(n_on / max(n_on + n_neg_all, 1), 6))
    R, C, Dd = rows_out["5"]["R"], rows_out["5"]["C"], rows_out["5"]["day"]
    n = len(R)
    names = list(FEATURES)
    X = np.empty((n, len(names)), np.float32)
    gR, gC = R % g.NS, C
    for k, nm in enumerate(names):
        a = feat(g, nm)
        X[:, k] = a[Dd, gR, gC]
        if hasattr(g, "_bars"):
            g._bars = {}
        del a
        if k % 10 == 0:
            print(f"  [{mkt}] feat {k+1}/{len(names)} {nm}", flush=True)
    labcols = {}
    for nm, lb in (("60", lab), ("240", lab240)):
        for key in ("mfe", "mae", "ret"):
            labcols[f"{key}{nm}"] = lb[key][Dd, gR, gC]
    out = dict(mkt=np.array(mkt), X=X, names=np.array(names), R=R, C=C, day=Dd,
               syms=g.syms, days=g.days, NS=g.NS, cost=np.array(g.cost),
               sess_names=np.array(g.sess_names))
    for k in rows_out:
        out[f"y{k}"] = rows_out[k]["y"]
        out[f"w{k}"] = rows_out[k]["w"]
        out[f"R{k}"] = rows_out[k]["R"]
        out[f"C{k}"] = rows_out[k]["C"]
        out[f"D{k}"] = rows_out[k]["day"]
    out.update(labcols)
    for k in rows_out:
        info[k]["sample_n"] = int(len(rows_out[k]["y"]))
    return g, out, info


if __name__ == "__main__":
    import sys
    m = sys.argv[1] if len(sys.argv) > 1 else "UP90"
    g, out, info = build_panel(m)
    np.savez_compressed(os.path.join(HERE, f"panel_{m}.npz"), **out)
    json.dump(info, open(os.path.join(HERE, f"panel_{m}_info.json"), "w"), ensure_ascii=False, indent=1)
    print(m, json.dumps(info, ensure_ascii=False))
