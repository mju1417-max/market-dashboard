#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/.p55_research/p55_paths.py — 55차 트랙B 매매목표 경로 계산기

패널의 각 행(=결정시점·종목)에 대해 실제 1분봉 경로로 거래 목표별 결과를 계산한다.
  · 진입: decision_at(회차시각+지연) 이후 마감되는 첫 1분봉 종가 (과거 가격 선취 금지)
  · TP/SL: 목표가/손절가 최초 도달. 같은 봉에서 둘 다 닿으면 SL 우선(보수적).
  · 시간청산: 목표 도달 없이 h분 봉 마감 종가.
  · 트레일링: 직전 봉까지의 고점 대비 d% 되돌림(인과적: 현재 봉 고가로 고점을 먼저 올리지 않음).
  · 비용: net = gross - FEE - spread - impact (모든 목표·팔 동일)
"""
from __future__ import annotations

import numpy as np

FEE_PCT = 0.10
MAX_H = 60
WIN = MAX_H + 2

PSL = [(tp, sl, 60) for tp in (1.0, 1.5, 2.0, 3.0, 5.0) for sl in (0.8, 1.0, 1.5, 2.0, 3.0)]
SHORT = [(tp, sl, h) for h in (10, 15) for tp in (0.8, 1.0, 1.5) for sl in (0.8, 1.0)]
TIME = [(0.0, 0.0, h) for h in (10, 15)]
TRAIL = [(g, d, 60) for (g, d) in ((1.0, 0.4), (1.0, 0.6), (0.5, 0.5))]

PROFILES = []
for tp, sl, h in PSL:
    PROFILES.append(dict(id=f"psl_tp{tp}_sl{sl}_h{h}", kind="psl", tp=tp, sl=sl, h=h))
for tp, sl, h in SHORT:
    PROFILES.append(dict(id=f"psl_tp{tp}_sl{sl}_h{h}", kind="psl", tp=tp, sl=sl, h=h))
for _, _, h in TIME:
    PROFILES.append(dict(id=f"time_h{h}", kind="time", h=h))
for g, d, h in TRAIL:
    PROFILES.append(dict(id=f"trail_g{g}_d{d}_h{h}", kind="trail", g=g, d=d, h=h))
PID = {p["id"]: k for k, p in enumerate(PROFILES)}
NP_ = len(PROFILES)


def compute_paths(P, B, profiles=PROFILES, verbose=False, decision_lag_s=None):
    """반환: gross[NP_, n] (%) · hold[NP_, n] (분) · reason[NP_, n] (0=time,1=tp,2=sl,3=trail,4=no_bar)
       mfe60, mae60 (%) · entry_at/entry_px/nofill (지연 적용 시 재계산)
       decision_lag_s 가 주어지면 진입을 '회차시각+지연 이후 마감되는 첫 1분봉 종가'로 다시 잡는다(과거가격 선취 없음)."""
    as_of = P["as_of"]; syms = P["syms"]
    entry_at = np.asarray(P["entry_at"], dtype=np.int64).copy()
    entry_px = np.asarray(P["entry_px"], dtype=np.float64).copy()
    nofill = np.asarray(P["no_fill"], dtype=bool).copy()
    n = len(syms)
    gross = np.full((len(profiles), n), np.nan, dtype=np.float32)
    hold = np.full((len(profiles), n), np.nan, dtype=np.float32)
    reason = np.full((len(profiles), n), 4, dtype=np.int8)
    mfe = np.full(n, np.nan, dtype=np.float32)
    mae = np.full(n, np.nan, dtype=np.float32)
    off = B["offsets"]; ts = B["ts"]; cl = B["close"]; hi = B["high"]; lo = B["low"]; vol = B["vol"]

    order = np.argsort(syms, kind="stable")
    cuts = np.searchsorted(syms[order], np.arange(len(P["markets"]) + 1))
    for s in range(len(P["markets"])):
        rows = order[cuts[s]:cuts[s + 1]]
        if len(rows) == 0:
            continue
        a, b = int(off[s]), int(off[s + 1])
        t_s, c_s, h_s, l_s, v_s = ts[a:b], cl[a:b], hi[a:b], lo[a:b], vol[a:b]
        m = b - a
        if decision_lag_s is None:
            e = np.searchsorted(t_s, entry_at[rows] - 60, side="left")
        else:
            dec = as_of[rows].astype(np.float64) + float(decision_lag_s)
            e = np.searchsorted(t_s, dec - 60.0, side="right")
        ok_e = (e < m)
        e = np.clip(e, 0, max(m - 1, 0))
        bad = (~ok_e) | (~(v_s[e] > 0)) | (~(c_s[e] > 0))
        if decision_lag_s is not None:
            ea = np.where(ok_e, t_s[e] + 60, entry_at[rows])
            ep_ = np.where(ok_e, c_s[e], entry_px[rows])
            nofill[rows] = bad
            entry_at[rows] = ea
            entry_px[rows] = ep_
        else:
            ea = entry_at[rows]; ep_ = entry_px[rows]
        idx = e[:, None] + np.arange(1, WIN + 1)[None, :]
        valid = (idx < m)
        idx_c = np.clip(idx, 0, max(m - 1, 0))
        t_open = np.where(valid, t_s[idx_c], np.iinfo(np.int64).max)
        close_t = t_open + 60
        end_t = ea[:, None] + MAX_H * 60
        valid &= close_t <= end_t
        valid &= ok_e[:, None]
        H = np.where(valid, h_s[idx_c], np.nan)
        L = np.where(valid, l_s[idx_c], np.nan)
        C = np.where(valid, c_s[idx_c], np.nan)
        ep = ep_[:, None].astype(np.float64)
        anyv = valid.any(axis=1)
        with np.errstate(invalid="ignore"):
            mfe[rows] = np.where(anyv, (np.nanmax(np.where(valid, H, -np.inf), axis=1) / ep_ - 1.0) * 100, np.nan)
            mae[rows] = np.where(anyv, (np.nanmin(np.where(valid, L, np.inf), axis=1) / ep_ - 1.0) * 100, np.nan)
        prior_peak = np.where(valid, np.fmax.accumulate(np.where(valid, H, -np.inf), axis=1), -np.inf)
        prior_peak = np.concatenate([np.full((len(rows), 1), -np.inf), prior_peak[:, :-1]], axis=1)
        for k, pr in enumerate(profiles):
            hmin = pr["h"]
            h_end = ea[:, None] + hmin * 60
            vw = valid & (close_t <= h_end)
            anyw = vw.any(axis=1)
            Hw = np.where(vw, H, np.nan); Lw = np.where(vw, L, np.nan)
            kx = np.argmax(vw[:, ::-1], axis=1)
            jx = vw.shape[1] - 1 - kx
            ex_to = C[np.arange(len(rows)), jx]
            g_to = (ex_to / ep_ - 1.0) * 100
            h_to = (close_t[np.arange(len(rows)), jx] - ea) / 60.0
            if pr["kind"] == "time":
                gross[k, rows] = np.where(anyw, g_to, np.nan)
                hold[k, rows] = np.where(anyw, h_to, np.nan)
                reason[k, rows] = np.where(anyw, 0, 4)
            elif pr["kind"] == "psl":
                tgt = ep_ * (1 + pr["tp"] / 100.0)
                stp = ep_ * (1 - pr["sl"] / 100.0)
                up = np.nan_to_num(Hw, nan=-np.inf) >= tgt[:, None]
                dn = np.nan_to_num(Lw, nan=np.inf) <= stp[:, None]
                iu = np.where(up.any(axis=1), up.argmax(axis=1), -1)
                idn = np.where(dn.any(axis=1), dn.argmax(axis=1), -1)
                stop_first = (idn >= 0) & ((iu < 0) | (idn <= iu))
                tp_hit = (iu >= 0) & ~stop_first
                g = np.where(stop_first, -pr["sl"], np.where(tp_hit, pr["tp"], g_to))
                ih = np.where(stop_first, idn, np.where(tp_hit, iu, -1))
                ct = np.take_along_axis(close_t, np.clip(ih, 0, None)[:, None], 1)[:, 0]
                hh = np.where(ih >= 0, (ct - ea) / 60.0, h_to)
                rsn = np.where(stop_first, 2, np.where(tp_hit, 1, 0))
                gross[k, rows] = np.where(anyw, g, np.nan)
                hold[k, rows] = np.where(anyw, hh, np.nan)
                reason[k, rows] = np.where(anyw, rsn, 4)
            else:  # trail
                pk_gain = (prior_peak / ep - 1.0) * 100
                armed = np.nan_to_num(pk_gain, nan=-np.inf) >= pr["g"]
                lvl = prior_peak * (1 - pr["d"] / 100.0)
                hit = armed & (np.nan_to_num(Lw, nan=np.inf) <= lvl)
                ih = np.where(hit.any(axis=1), hit.argmax(axis=1), -1)
                ok = ih >= 0
                lv = np.take_along_axis(lvl, np.clip(ih, 0, None)[:, None], 1)[:, 0]
                g_tr = (lv / ep_ - 1.0) * 100
                ct = np.take_along_axis(close_t, np.clip(ih, 0, None)[:, None], 1)[:, 0]
                gross[k, rows] = np.where(anyw, np.where(ok, g_tr, g_to), np.nan)
                hold[k, rows] = np.where(anyw, np.where(ok, (ct - ea) / 60.0, h_to), np.nan)
                reason[k, rows] = np.where(anyw, np.where(ok, 3, 0), 4)
        if verbose and s % 50 == 0:
            print("  paths", s, flush=True)
    return dict(gross=gross, hold=hold, reason=reason, mfe60=mfe, mae60=mae,
                entry_at=entry_at, entry_px=entry_px, nofill=nofill,
                profiles=[p["id"] for p in profiles])


def nets(gross, spread, impact, fee=FEE_PCT):
    return gross - fee - np.asarray(spread, dtype=np.float64) - np.asarray(impact, dtype=np.float64)
