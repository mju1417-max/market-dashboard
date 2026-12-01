#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P103 — 90일 보유 경로(path) 추출기. READ-ONLY.

같은 진입에서 진입 후 k분 시점에 '그때 알 수 있는 값'만으로 경로 유형을 가르는 특징을 뽑는다.

진입 집합
  E1 deep  : 24h 고점 대비 -10% 이하, 종목당 1440분 1회  (= p101 채택 후보의 진입 그대로)
  E2 gen3  : 당일 레인지 하단 15% 이하 & 60분 수익률 <= -1.5%, 종목당 120분 쿨다운
             (= 현행 원장 GEN3 눌림 신호의 재현)
진입 시각: 신호 t +5분 이후 첫 실제 봉 종가 (10분 내 미체결 제외) — p101 과 동일.

체크포인트 k ∈ KS (분). 모든 값은 cal(절대분) 기준 e+k 시점까지의 실제 봉만 사용.
  r_k      : 종가 수익률(%) = close(첫 봉 at>=e+k)/E - 1
  mfe_k    : max(high) over [e, e+k] / E - 1
  mae_k    : min(low)  over [e, e+k] / E - 1
  pdr_k    : close_k / mfe_high_k - 1      (고점 대비 되돌림, %)
  pk_t_k   : 고점까지 걸린 분
  vol15_k  : [k-15,k) 1분 로그수익률 표준편차(%)
  tvx15_k  : 그 15분 거래대금 / (직전 60분/4)  (거래대금 가속)
  posr_k   : (close_k - min low)/(max high - min low) *100  (진입 후 레인지 내 위치)
  tabok_k  : 진입가 위에 있던 봉 비율
  mom15_k  : r_k - r_{k-15}
산출: research/.p103_path/paths_E1.npz , paths_E2.npz
"""
from __future__ import annotations

import os
import sys
import time

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, "<WORKSPACE>/research/.p101")
import p101_core2 as C  # noqa: E402

KS = (15, 30, 45, 60, 90, 120, 180, 240, 360, 480, 720, 1440)
COST = 0.1999
HOR = 1440


def entry_at(o, t):
    """p101 과 완전히 동일: t+5분 이후 첫 실제 봉, 10분 내 없으면 None."""
    K, Cc, cal = o["keep"], o["close"], o["cal"]
    tgt = cal[t] + 5
    j = int(np.searchsorted(cal, tgt, side="left"))
    if j >= len(cal) or not K[j]:
        j2 = np.flatnonzero(K[j:j + 6])
        if len(j2) == 0:
            return None
        j = j + int(j2[0])
    if cal[j] - cal[t] > 10:
        return None
    return j


def sim_fixed(o, e, hold, cost=COST):
    """p101 fixed 정책과 동일: 목표시각 이후 첫 실제 봉 종가 청산."""
    K, Cc, cal = o["keep"], o["close"], o["cal"]
    tgt = cal[e] + hold
    j = int(np.searchsorted(cal, tgt, side="left"))
    rows = np.flatnonzero(K)
    j0 = np.searchsorted(rows, e, side="right")
    j1 = np.searchsorted(cal[rows], tgt, side="right")
    cand = rows[j0:j1]
    if len(cand) == 0:
        return None, None
    x = int(cand[-1])
    return (float(Cc[x]) / float(Cc[e]) - 1.0) * 100.0 - cost, x


def sim_trail(o, e, trail=12.0, hor=1440, cost=COST):
    """고점 대비 trail% 되돌림 청산(p101 과 같은 규칙: 레벨 관통 시 레벨가(갭은 봉종가) 체결)."""
    K, Cc, H, L, cal = o["keep"], o["close"], o["high"], o["low"], o["cal"]
    rows = np.flatnonzero(K)
    j0 = np.searchsorted(rows, e, side="right")
    j1 = np.searchsorted(cal[rows], cal[e] + hor, side="right")
    seg = rows[j0:j1]
    if len(seg) == 0:
        return np.nan, None
    E = float(Cc[e])
    peak = E
    for b in seg:
        if peak > E:
            lvl = peak * (1 - trail / 100.0)
            if L[b] <= lvl:
                px = min(lvl, float(Cc[b]))
                return (px / E - 1.0) * 100.0 - cost, int(b)
        if H[b] > peak:
            peak = float(H[b])
    return (float(Cc[seg[-1]]) / E - 1.0) * 100.0 - cost, int(seg[-1])


def path_feats(o, e, ks=KS, hor=HOR):
    """진입 e 기준 경로 특징. 반환 dict of scalars."""
    K, Cc, H, L, V, cal = o["keep"], o["close"], o["high"], o["low"], o["tv"], o["cal"]
    rows = np.flatnonzero(K)
    E = float(Cc[e])
    j0 = np.searchsorted(rows, e + 1, side="left")
    j1 = np.searchsorted(cal[rows], cal[e] + hor, side="right")
    seg = rows[j0:j1]
    seg = seg[cal[seg] <= cal[e] + hor]
    out = {}
    if len(seg) == 0:
        for k in ks:
            for nm in ("r", "mfe", "mae", "pdr", "pk_t", "vol15", "tvx15", "posr", "tabok"):
                out[f"{nm}_{k}"] = np.nan
        return out
    tm = (cal[seg] - cal[e]).astype(np.int64)          # 분 오프셋
    c = Cc[seg]
    h = H[seg]
    l = L[seg]
    v = V[seg]
    for k in ks:
        # 첫 봉 at>=k 를 포함한 누적 (k 시점 관측)
        jj = int(np.searchsorted(tm, k, side="left"))
        if jj >= len(seg):
            jj = len(seg) - 1
        sl = slice(0, jj + 1)
        hi = float(np.max(h[sl])) if jj >= 0 else np.nan
        lo = float(np.min(l[sl])) if jj >= 0 else np.nan
        ck = float(c[jj])
        out[f"r_{k}"] = (ck / E - 1.0) * 100.0
        out[f"mfe_{k}"] = (hi / E - 1.0) * 100.0
        out[f"mae_{k}"] = (lo / E - 1.0) * 100.0
        out[f"pdr_{k}"] = (ck / hi - 1.0) * 100.0 if hi > 0 else np.nan
        out[f"pk_t_{k}"] = float(tm[int(np.argmax(h[sl]))])
        out[f"posr_{k}"] = (ck - lo) / (hi - lo) * 100.0 if hi > lo else 50.0
        out[f"tabok_{k}"] = float((c[sl] >= E).mean())
        out[f"px_{k}"] = ck
        # 최근 15분 변동성·거래대금 가속
        a = np.searchsorted(tm, k - 15, side="left")
        b = jj
        if b - a >= 3:
            cc = c[a:b + 1]
            rr = np.diff(np.log(cc)) * 100.0
            out[f"vol15_{k}"] = float(np.std(rr)) if len(rr) > 1 else np.nan
            vv = float(np.sum(v[a:b + 1]))
            a2 = np.searchsorted(tm, k - 60, side="left")
            v60 = float(np.sum(v[a2:b + 1]))
            out[f"tvx15_{k}"] = vv / max(v60 / 4.0, 1.0)
        else:
            out[f"vol15_{k}"] = np.nan
            out[f"tvx15_{k}"] = np.nan
    for k in (30, 45, 60, 90, 120):
        out[f"mom15_{k}"] = out.get(f"r_{k}", np.nan) - out.get(f"r_{k-15}", np.nan)
    return out


def one_sym(o, s, sig1, sig2):
    """한 종목의 두 진입 집합 처리."""
    cal = o["cal"]
    K = o["keep"]
    base = dict(sym=s, E=np.nan)
    recs = {1: [], 2: []}
    for tag, sigs in ((1, sig1), (2, sig2)):
        for t in sigs:
            if not K[t]:
                continue
            e = entry_at(o, t)
            if e is None:
                continue
            if cal[e] + HOR > cal[-1]:
                # 최소 120분은 남아야 평가 가능
                if cal[e] + 120 > cal[-1]:
                    continue
            d = path_feats(o, e)
            d["sym"] = s
            d["t"] = int(t)
            d["e"] = int(e)
            d["day"] = int(cal[e] // 1440)
            d["E"] = float(o["close"][e])
            d["min_left"] = int(cal[-1] - cal[e])
            for hold in (60, 120, 240, 480, 720, 1440):
                net, x = sim_fixed(o, e, hold)
                d[f"h{hold}"] = net if net is not None else np.nan
            d["tr12"], _ = sim_trail(o, e, 12.0, HOR)
            recs[tag].append(d)
    return recs


def main():
    t0 = time.time()
    m = C.Mkt("UP90")
    deep = np.load("<WORKSPACE>/research/.p101/out/deep_UP90.npz")
    sig1 = {}
    for s, t in zip(deep["sym"].astype(int), deep["t"].astype(int)):
        sig1.setdefault(int(s), []).append(int(t))

    out = {1: [], 2: []}
    done = 0
    for s in range(m.S):
        o = m.sym(s)
        if int(o["keep"].sum()) < 1500:
            continue
        F = m.feats(o)
        cal, K = o["cal"], o["keep"]
        # E2: GEN3 유사 (당일 레인지 하단 15% & 60분 <= -1.5%), 쿨다운 120분
        cond = K & np.isfinite(F["pos_day"]) & np.isfinite(F["r60"]) & (F["pos_day"] <= 15.0) & (F["r60"] <= -1.5)
        cand = np.flatnonzero(cond)
        keep2 = []
        last = -10 ** 9
        for t in cand:
            if cal[t] - last < 120:
                continue
            keep2.append(int(t))
            last = cal[t]
        r = one_sym(o, s, sig1.get(s, []), keep2)
        out[1].extend(r[1])
        out[2].extend(r[2])
        done += 1
        if done % 20 == 0:
            print(f"  {done} syms E1={len(out[1])} E2={len(out[2])} {time.time()-t0:.0f}s", flush=True)

    for tag, recs in out.items():
        if not recs:
            continue
        keys = sorted({k for d in recs for k in d})
        obj = {k: np.array([d.get(k, np.nan) for d in recs], np.float64) for k in keys}
        np.savez_compressed(os.path.join(HERE, f"paths_E{tag}.npz"), **obj)
        print(f"E{tag}: {len(recs)} rows -> paths_E{tag}.npz", flush=True)
    print(f"done {time.time()-t0:.0f}s", flush=True)


if __name__ == "__main__":
    main()
