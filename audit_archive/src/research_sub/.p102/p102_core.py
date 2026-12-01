#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P102 core — 다일(1~21일) 장기 전조 역추출 엔진. 전 과정 읽기 전용(mode=ro).

규칙
  · 인과: 판단일 d의 특징은 **d-1일까지 완결된 일봉** + **d일 t_dec 슬롯 직전 분봉**만 사용.
          미래 봉(≥ t_dec)은 어떤 특징에도 들어가지 않는다. → 불변성 시험으로 비트 단위 검증.
  · 진입: t_dec + 5분 이후 첫 실제 체결봉 종가. 10분 내 미체결이면 후보 제외.
  · 청산: d+H일 같은 시각(t_dec) 이후 첫 체결봉 종가. 없으면 당일 마지막 체결 → 전일 마지막 체결(폴백 기록).
  · 비용: 왕복 100% 차감 (UP 0.1999 / KR 0.2999 / US 0.1999 %p) + 0.50% 민감도 병기.
"""
from __future__ import annotations

import os

import numpy as np

P100 = "<WORKSPACE>/research/.p100"
COST = {"UP90": 0.1999, "UP": 0.1999, "UPL": 0.1999, "KR": 0.2999, "US": 0.1999}
T_DEC = {"UP90": 540, "UP": 540, "UPL": 540, "KR": 5, "US": 10}
HORIZONS = {"UP90": (1, 3, 7, 14, 21), "UP": (1, 3, 7, 14), "UPL": (1, 3, 7, 14),
            "KR": (1, 3, 7), "US": (1, 3, 7)}


# ─────────────────────────────────────────── 적재
def load(mkt):
    d = np.load(os.path.join(P100, f"grid_{mkt}.npz"), mmap_mode="r")
    NS = int(d["nslot"])
    D = len(d["days"])
    S = len(d["symbols"])
    f = lambda k: d[k].reshape(D, NS, S)
    return dict(mkt=mkt, NS=NS, t0=int(d["t0"]), D=D, S=S,
                days=np.asarray(d["days"], np.int64),
                syms=[str(x) for x in d["symbols"]],
                C=f("close"), H=f("high"), L=f("low"), V=f("tv"), K=f("keep"))


def daily_panel(g):
    """일봉 패널 (D,S): 마지막 종가/고가/저가/거래대금/봉수."""
    C, H, L, V, K = g["C"], g["H"], g["L"], g["V"], g["K"]
    D, NS, S = K.shape
    DC = np.full((D, S), np.nan, np.float64)
    DH = np.full((D, S), np.nan, np.float64)
    DL = np.full((D, S), np.nan, np.float64)
    DTV = np.zeros((D, S), np.float64)
    DN = np.zeros((D, S), np.int32)
    for d in range(D):
        k = np.asarray(K[d])
        c = np.asarray(C[d], np.float64)
        h = np.asarray(H[d], np.float64)
        l = np.asarray(L[d], np.float64)
        v = np.asarray(V[d], np.float64)
        any_ = k.any(axis=0)
        w = np.flatnonzero(any_)
        if not len(w):
            continue
        last = NS - 1 - np.argmax(k[::-1], axis=0)
        DC[d, w] = c[last[w], w]
        DH[d, w] = np.where(k, h, -np.inf).max(axis=0)[w]
        DL[d, w] = np.where(k, l, np.inf).min(axis=0)[w]
        DTV[d] = np.where(k, v, 0.0).sum(axis=0)
        DN[d] = k.sum(axis=0)
    return dict(DC=DC, DH=DH, DL=DL, DTV=DTV, DN=DN)


def ffill_days(X, limit=3):
    out = X.copy()
    for _ in range(limit):
        out[1:] = np.where(np.isfinite(out[1:]), out[1:], out[:-1])
    return out


def price_at_slot(g, d, upto):
    K = g["K"][d]
    C = np.asarray(g["C"][d], np.float64)
    blk = K[:upto + 1]
    any_ = blk.any(axis=0)
    idx = upto - np.argmax(blk[::-1], axis=0)
    out = np.full(K.shape[1], np.nan)
    w = np.flatnonzero(any_)
    out[w] = C[idx[w], w]
    return out


def entry_index(g, t_dec, lag=5, maxwait=10):
    D, NS, S = g["K"].shape
    idx = np.full((D, S), -1, np.int32)
    for k in range(maxwait):
        s = t_dec + lag + k
        if s >= NS:
            break
        blk = g["K"][:, s]
        take = (idx < 0) & blk
        idx[take] = s
    return idx


def entry_prices(g, t_dec, lag=5, maxwait=10):
    idx = entry_index(g, t_dec, lag, maxwait)
    return idx_to_price(g, idx), idx


def idx_to_price(g, idx):
    D, NS, S = g["K"].shape
    out = np.full((D, S), np.nan)
    for d in range(D):
        w = np.flatnonzero(idx[d] >= 0)
        if len(w):
            out[d, w] = np.asarray(g["C"][d], np.float64)[idx[d, w], w]
    return out


def exit_prices(g, t_dec):
    D, NS, S = g["K"].shape
    out = np.full((D, S), np.nan)
    fb = np.zeros((D, S), np.int8)
    for d in range(D):
        k = g["K"][d]
        c = np.asarray(g["C"][d], np.float64)
        tail = k[t_dec:]
        anyt = tail.any(axis=0)
        first = np.argmax(tail, axis=0)
        last = NS - 1 - np.argmax(k[::-1], axis=0)
        anyd = k.any(axis=0)
        w = np.flatnonzero(anyt)
        out[d, w] = c[t_dec + first[w], w]
        m = np.flatnonzero(anyd & ~anyt)
        out[d, m] = c[last[m], m]
        fb[d, m] = 1
    return out, fb


# ─────────────────────────────────────────── 특징 (인과)
def roll_stat(X, w, fn, minobs=3):
    D, S = X.shape
    o = np.full((D, S), np.nan)
    for d in range(D):
        a = max(0, d - w)
        seg = X[a:d]
        if len(seg):
            cnt = np.isfinite(seg).sum(0)
            with np.errstate(invalid="ignore", divide="ignore"):
                v = fn(seg, axis=0) if fn is not None else seg.mean(axis=0)
            o[d] = np.where(cnt >= minobs, v, np.nan)
    return o


def feats(g, t_dec, panels=None, btc_symbol="KRW-BTC"):
    """판단일 d의 다일 특징 (D,S). d일 t_dec 직전까지만 사용."""
    D, NS, S = g["K"].shape
    P = panels if panels is not None else daily_panel(g)
    DC, DH, DL, DTV = P["DC"], P["DH"], P["DL"], P["DTV"]
    DCf = ffill_days(DC, 3)
    prev = np.full((D, S), np.nan)
    prev[1:] = DCf[:-1]
    Pt = np.full((D, S), np.nan)
    for d in range(D):
        Pt[d] = price_at_slot(g, d, t_dec - 1)
    Pt = np.where(np.isfinite(Pt), Pt, prev)

    F = {}
    def lag(k):
        o = np.full((D, S), np.nan)
        if k < D:
            o[k:] = DCf[:D - k]
        return o
    for k, name in ((1, "r1d"), (3, "r3d"), (7, "r7d"), (14, "r14d"), (21, "r21d")):
        F[name] = (prev / lag(k + 1) - 1.0) * 100.0
    F["r_today"] = (Pt / prev - 1.0) * 100.0
    DR = np.full((D, S), np.nan)
    DR[1:] = (DCf[1:] / DCf[:-1] - 1.0) * 100.0

    hi7 = np.full((D, S), np.nan); lo7 = np.full((D, S), np.nan)
    hi21 = np.full((D, S), np.nan); lo21 = np.full((D, S), np.nan)
    for d in range(1, D):
        a7, a21 = max(0, d - 7), max(0, d - 21)
        hi7[d] = np.nanmax(DH[a7:d], axis=0)
        lo7[d] = np.nanmin(DL[a7:d], axis=0)
        hi21[d] = np.nanmax(DH[a21:d], axis=0)
        lo21[d] = np.nanmin(DL[a21:d], axis=0)
    with np.errstate(invalid="ignore", divide="ignore"):
        F["dist_hi7"] = (Pt / hi7 - 1.0) * 100.0
        F["dist_hi21"] = (Pt / hi21 - 1.0) * 100.0
        F["dist_lo21"] = (Pt / lo21 - 1.0) * 100.0
        F["pos21"] = (Pt - lo21) / np.maximum(hi21 - lo21, 1e-12) * 100.0
        F["pos7"] = (Pt - lo7) / np.maximum(hi7 - lo7, 1e-12) * 100.0

    F["vol7"] = roll_stat(DR, 7, np.nanstd)
    F["vol21"] = roll_stat(DR, 21, np.nanstd, 5)
    rng_pct = (DH - DL) / np.maximum(DC, 1e-12) * 100.0
    F["atr21p"] = roll_stat(rng_pct, 21, np.nanmean, 5)
    atr_abs = roll_stat(DH - DL, 21, np.nanmean, 5)
    with np.errstate(invalid="ignore", divide="ignore"):
        F["dist_hi21_atr"] = (Pt - hi21) / np.maximum(atr_abs, 1e-12)
        F["dist_hi7_atr"] = (Pt - hi7) / np.maximum(atr_abs, 1e-12)

    tv1 = roll_stat(DTV, 1, np.nanmean, 1)
    tv3 = roll_stat(DTV, 3, np.nanmean, 2)
    tv7 = roll_stat(DTV, 7, np.nanmean, 4)
    tv14 = roll_stat(DTV, 14, np.nanmean, 6)
    tv21 = roll_stat(DTV, 21, np.nanmean, 10)
    F["tv7_21"] = np.log(np.maximum(tv7, 1.0) / np.maximum(tv21, 1.0))
    F["tv3_14"] = np.log(np.maximum(tv3, 1.0) / np.maximum(tv14, 1.0))
    F["tv1_7"] = np.log(np.maximum(tv1, 1.0) / np.maximum(tv7, 1.0))
    F["tv21_log"] = np.log10(np.maximum(tv21, 1.0))
    tvz = np.full((D, S), np.nan)
    for d in range(1, D):
        a = max(0, d - 21)
        seg = DTV[a:d]
        if len(seg) >= 10:
            with np.errstate(invalid="ignore", divide="ignore"):
                tvz[d] = (DTV[d - 1] - np.nanmean(seg, 0)) / np.maximum(np.nanstd(seg, 0), 1e-12)
    F["tv_z1"] = tvz

    up = np.where(np.isfinite(DR), (DR > 0).astype(np.float64), np.nan)
    F["up_days7"] = roll_stat(up, 7, np.nanmean, 4) * 7
    F["up_days14"] = roll_stat(up, 14, np.nanmean, 7) * 14
    hl = np.full((D, S), np.nan)
    hl[1:] = (DL[1:] > DL[:-1]).astype(np.float64)
    hl[1:][~np.isfinite(DL[1:]) | ~np.isfinite(DL[:-1])] = np.nan
    F["hl_up5"] = roll_stat(hl, 5, np.nanmean, 3) * 5

    btc_idx = g["syms"].index(btc_symbol) if btc_symbol in g["syms"] else None
    for k in (7, 21):
        key = f"r{k}d"
        if btc_idx is not None:
            F[f"rs{k}_btc"] = F[key] - F[key][:, [btc_idx]]
        with np.errstate(invalid="ignore"):
            med = np.nanmedian(F[key], axis=1, keepdims=True)
        F[f"rs{k}_mkt"] = F[key] - med

    F["accel3"] = F["r3d"] - F["r7d"] * (3.0 / 7.0)
    F["accel7"] = F["r7d"] - F["r21d"] * (7.0 / 21.0)
    with np.errstate(invalid="ignore", divide="ignore"):
        F["squeeze"] = ((hi7 - lo7) / np.maximum(Pt, 1e-12)) / np.maximum((hi21 - lo21) / np.maximum(Pt, 1e-12), 1e-12)
    F["vol_ratio"] = F["vol7"] / np.maximum(F["vol21"], 1e-12)
    age = np.full((D, S), np.nan)
    for d in range(1, D):
        a = max(0, d - 21)
        seg = DH[a:d]
        with np.errstate(invalid="ignore"):
            mx = np.nanmax(seg, axis=0)
        for s in range(S):
            col = seg[:, s]
            if np.isfinite(mx[s]) and np.isfinite(col).any():
                idx = np.flatnonzero(col >= mx[s] - 1e-12)
                age[d, s] = d - (a + idx[-1])
    F["hi_age21"] = age
    return F, P, Pt


# ─────────────────────────────────────────── 라벨 (미래, 평가 전용)
def labels(g, t_dec, horizons, cost, panels=None):
    D, NS, S = g["K"].shape
    P = panels if panels is not None else daily_panel(g)
    Pe, eidx = entry_prices(g, t_dec)
    Px, fb = exit_prices(g, t_dec)
    out = dict(Pe=Pe, eidx=eidx, Px=Px, fb=fb, DC=P["DC"].copy(), DH=P["DH"].copy())
    for H in horizons:
        ret = np.full((D, S), np.nan)
        mfe = np.full((D, S), np.nan)
        for d in range(D - H):
            e = Pe[d]
            x = Px[d + H].copy()
            for back in range(1, 3):
                miss = ~np.isfinite(x)
                if not miss.any():
                    break
                x = np.where(miss, Px[d + H - back], x)
            ok = np.isfinite(e) & np.isfinite(x) & (e > 0) & (x > 0)
            ret[d, ok] = (x[ok] / e[ok] - 1.0) * 100.0 - cost
            # MFE: 진입일 진입시각~말 + d+1..d+H (d+H는 청산시각까지만)
            hi = np.full(S, -np.inf)
            ent = eidx[d]
            for s in np.flatnonzero(ok):
                k0 = g["K"][d, ent[s]:, s]
                h0 = np.asarray(g["H"][d, ent[s]:, s], np.float64)
                if k0.any():
                    hi[s] = np.nanmax(np.where(k0, h0, -np.inf))
            for hh in range(1, H):
                blk = np.asarray(g["H"][d + hh], np.float64)
                with np.errstate(invalid="ignore"):
                    hi = np.maximum(hi, np.where(np.isfinite(blk), blk, -np.inf).max(axis=0))
            blk = np.asarray(g["H"][d + H, :t_dec + 1], np.float64)
            with np.errstate(invalid="ignore"):
                hi = np.maximum(hi, np.where(np.isfinite(blk), blk, -np.inf).max(axis=0))
            with np.errstate(invalid="ignore", divide="ignore"):
                m = (hi / e - 1.0) * 100.0
            mfe[d] = np.where(ok & np.isfinite(m), m, np.nan)
        out[f"ret{H}"] = ret
        out[f"mfe{H}"] = mfe
    return out


# ─────────────────────────────────────────── 불변성 시험
def mutate_future(g, cut_day, cut_slot, seed=12345):
    """cut(day, slot) 이후 데이터를 난수로 교체한 사본. 특징이 과거에서 변하지 않아야 한다."""
    rng = np.random.default_rng(seed)
    C = np.array(g["C"], np.float64)
    H = np.array(g["H"], np.float64)
    L = np.array(g["L"], np.float64)
    V = np.array(g["V"], np.float64)
    K = np.array(g["K"], bool)
    D, NS, S = C.shape
    for d in range(cut_day, D):
        a = cut_slot if d == cut_day else 0
        if a >= NS:
            continue
        blk_c = C[d, a:]
        base = np.nanmean(blk_c, axis=0) if np.isfinite(blk_c).any() else np.full(S, 100.0)
        base = np.where(np.isfinite(base) & (base > 0), base, 100.0)
        noise = rng.uniform(0.2, 5.0, size=blk_c.shape)
        C[d, a:] = base[None, :] * noise
        H[d, a:] = C[d, a:] * 1.1
        L[d, a:] = C[d, a:] * 0.9
        V[d, a:] = rng.uniform(1e5, 1e9, size=blk_c.shape)
        K[d, a:] = rng.random(size=blk_c.shape) > 0.3
    return dict(g, C=C, H=H, L=L, V=V, K=K)
