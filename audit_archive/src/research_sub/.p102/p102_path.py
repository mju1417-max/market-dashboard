#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P102 path — 다일 보유 경로 청산(TP/SL/시간) 시뮬레이션. 실제 봉 high/low만 사용."""
import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p102_core as PC


def flat(g):
    D, NS, S = g["K"].shape
    f = lambda X: np.asarray(X).reshape(D * NS, S)
    return dict(C=f(g["C"]), H=f(g["H"]), L=f(g["L"]), K=f(g["K"]), D=D, NS=NS, S=S)


def sim(g, eidx, Pe, samples, t_dec, H, tp, sl, cost, FL=None):
    """samples: [(d,s)]. 진입 e 이후 봉 high/low로 TP/SL 터치 판정(같은 봉 동시 터치는 SL 우선)."""
    FL = FL if FL is not None else flat(g)
    D, NS, S, C2, H2, L2, K2 = FL["D"], FL["NS"], FL["S"], FL["C"], FL["H"], FL["L"], FL["K"]
    out = []
    for d, s in samples:
        if eidx[d, s] < 0 or not np.isfinite(Pe[d, s]) or Pe[d, s] <= 0:
            continue
        e = int(d) * NS + int(eidx[d, s])          # 전역 분 인덱스
        end_day = min(int(d) + H, D - 1)
        end = end_day * NS + t_dec
        if end <= e:
            continue
        hi = H2[e + 1:end + 1, s].astype(np.float64)
        lo = L2[e + 1:end + 1, s].astype(np.float64)
        k = K2[e + 1:end + 1, s]
        ec = Pe[d, s]
        tp_px = ec * (1 + tp / 100.0)
        sl_px = ec * (1 - sl / 100.0)
        iu = np.flatnonzero(k & (hi >= tp_px))
        idn = np.flatnonzero(k & (lo <= sl_px))
        if len(idn) and (not len(iu) or idn[0] <= iu[0]):
            out.append(-sl - cost)
        elif len(iu):
            out.append(tp - cost)
        else:
            # 시간 청산: 마지막 체결가
            kk = np.flatnonzero(k)
            if not len(kk):
                continue
            px = float(C2[e + 1:end + 1, s][kk[-1]])
            out.append((px / ec - 1.0) * 100.0 - cost)
    return np.array(out)


def stats(x, day=None):
    x = np.asarray(x, float)
    x = x[np.isfinite(x)]
    if not len(x):
        return dict(n=0)
    s = np.sort(x)
    den = -s[s < 0].sum()
    m = dict(n=int(len(x)), mean=round(float(x.mean()), 3), win=round(float((x > 0).mean()), 3),
             ex_top3=round(float(s[:-3].mean()), 3) if len(s) > 4 else None,
             pf=round(float(s[s > 0].sum() / den), 2) if den > 0 else None)
    if day is not None:
        import p102_eval2 as E
        lo, hi = E.boot_ci(x, np.asarray(day)[np.isfinite(np.asarray(day, float))])
        m["ci"] = [round(lo, 3), round(hi, 3)]
    return m
