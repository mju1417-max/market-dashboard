#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P101 extract v2 — 3층 구조로 데이터에서 직접 뽑는다(전부 읽기 전용).

L1 구조(rally)     : 5분 표본 zigzag 로 '실제 상승 구간'을 전수 추출. 저점→고점 상승률,
                     고점까지 걸린 시간, 고점 후 되돌림(꺾임) 구조 — 사후 구조 기술용.
L2 감지(detector)  : 매 분 '최근 60분 최저가 대비 +1.0% 반등'(쿨다운 120분)이 실제로 뜨는
                     지점 = 살 수 있었던 시점. 여기서 t+5분 진입, 실제 봉 high/low 로 청산 시뮬.
                     → 사후 정보 0. 특징은 전부 감지 시점 이하 봉만.
L3 대조(ctrl)      : 무작위 시점 표본(6시간 격자) — 같은 청산정책·같은 특징. placebo.

산출물: research/.p101/out/{rally,det,ctrl}_{MKT}.npz
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p101_core2 as C

OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "out")
os.makedirs(OUT, exist_ok=True)

POL = {
    "hold120": dict(kind="fixed", hold=120),
    "hold240": dict(kind="fixed", hold=240),
    "hold480": dict(kind="fixed", hold=480),
    "hold720": dict(kind="fixed", hold=720),
    "hold1440": dict(kind="fixed", hold=1440),
    "sl2": dict(kind="sl", sl=-2.0),
    "sl3": dict(kind="sl", sl=-3.0),
    "tr8": dict(kind="trail", trail=8.0),
    "tr12": dict(kind="trail", trail=12.0),
    "tr20": dict(kind="trail", trail=20.0),
    "sl2_tr8": dict(kind="sl_trail", sl=-2.0, trail=8.0),
    "sl2_tr12": dict(kind="sl_trail", sl=-2.0, trail=12.0),
}
SMALL = ("hold120", "hold480", "hold1440", "sl2", "tr12", "sl2_tr12")


def sim_policies(o, entries, policies, hor, cost):
    K, H, L, Cc, cal = o["keep"], o["high"], o["low"], o["close"], o["cal"]
    rows = np.flatnonzero(K)
    ntr = len(entries)
    if ntr == 0:
        return {}
    Hb = np.full((ntr, hor), np.nan, np.float32)
    Lb = np.full((ntr, hor), np.nan, np.float32)
    Cb = np.full((ntr, hor), np.nan, np.float32)
    Tb = np.zeros((ntr, hor), np.int64)
    mlen = np.zeros(ntr, np.int32)
    for k, e in enumerate(entries):
        j0 = np.searchsorted(rows, e + 1, side="left")
        j1 = np.searchsorted(cal[rows], cal[e] + hor, side="right")
        seg = rows[j0:j1]
        mm = min(len(seg), hor)
        if mm:
            Hb[k, :mm] = H[seg[:mm]]
            Lb[k, :mm] = L[seg[:mm]]
            Cb[k, :mm] = Cc[seg[:mm]]
            Tb[k, :mm] = cal[seg[:mm]]
            mlen[k] = mm
    E = Cc[entries]
    res = {}
    valid = mlen > 0
    for name, pol in policies.items():
        kind = pol["kind"]
        exit_px = np.full(ntr, np.nan)
        hold = np.zeros(ntr)
        reason = np.zeros(ntr, np.int8)
        peak = E.copy()
        peak_t = np.zeros(ntr)
        if kind == "fixed":
            tgt = cal[entries] + pol["hold"]
            for k in range(ntr):
                if not valid[k]:
                    exit_px[k] = E[k]
                    continue
                j1 = np.searchsorted(cal[rows], tgt[k], side="right")
                j0 = np.searchsorted(rows, entries[k], side="right")
                seg = rows[j0:j1]
                if len(seg) == 0:
                    exit_px[k] = E[k]
                else:
                    exit_px[k] = Cc[seg[-1]]
                    hold[k] = cal[seg[-1]] - cal[entries[k]]
        else:
            sl = pol.get("sl")
            tr = pol.get("trail")
            sl_lvl = E * (1 + (sl if sl is not None else -1e9) / 100.0)
            for t in range(hor):
                live = valid & ~np.isfinite(exit_px) & (t < mlen)
                if not live.any():
                    break
                hh = np.where(live, Hb[:, t], -np.inf)
                ll = np.where(live, Lb[:, t], np.inf)
                if sl is not None:
                    hit = live & (ll <= sl_lvl)
                    if hit.any():
                        # 갭 관통 시 그 봉 종가로 체결(보수적)
                        exit_px[hit] = np.minimum(sl_lvl[hit], np.where(np.isfinite(Cb[hit, t]), Cb[hit, t], sl_lvl[hit]))
                        hold[hit] = Tb[hit, t] - cal[entries[hit]]
                        reason[hit] = 1
                if tr is not None:
                    lvl = peak * (1 - tr / 100.0)
                    ok = lvl > sl_lvl
                    hit = live & ~np.isfinite(exit_px) & ok & (peak > E) & (ll <= lvl)
                    if hit.any():
                        exit_px[hit] = np.minimum(lvl[hit], np.where(np.isfinite(Cb[hit, t]), Cb[hit, t], lvl[hit]))
                        hold[hit] = Tb[hit, t] - cal[entries[hit]]
                        reason[hit] = 3
                upd = live & np.isfinite(hh)
                newer = upd & (hh > peak)
                peak = np.where(newer, hh, peak)
                peak_t = np.where(newer, Tb[:, t] - cal[entries], peak_t)
            rem = valid & ~np.isfinite(exit_px)
            if rem.any():
                last = np.maximum(mlen - 1, 0)
                exit_px[rem] = Cb[rem, last[rem]]
                hold[rem] = Tb[rem, last[rem]] - cal[entries[rem]]
                reason[rem] = 0
        net = (exit_px / E - 1.0) * 100.0 - cost
        res[name] = dict(net=net, hold=hold, reason=reason, peak_t=peak_t,
                         mfe=(np.nanmax(np.where(np.isfinite(Hb), Hb, -np.inf), axis=1) / E - 1) * 100 - cost,
                         mae=(np.nanmin(np.where(np.isfinite(Lb), Lb, np.inf), axis=1) / E - 1) * 100 - cost)
    del Hb, Lb, Cb, Tb
    return res


def detector(o, c_pct=1.0, cooldown=120, look=60):
    """최근 look분 최저 종가 대비 +c% 반등 시점. 쿨다운 cooldown분."""
    K, Cc, cal = o["keep"], o["close"], o["cal"]
    rows = np.flatnonzero(K)
    c = Cc[rows]
    n = len(rows)
    if n < look + 10:
        return np.array([], np.int64)
    mn = C.roll_min_end(np.where(np.isfinite(c), c, np.inf), look)   # mn[i]=min(c[i-look+1..i])
    rise = np.full(n, np.nan)
    rise[look:] = (c[look:] / mn[look - 1:-1] - 1.0) * 100.0        # c[t] vs min(c[t-look..t-1])
    fire = np.flatnonzero(np.isfinite(rise) & (rise >= c_pct))
    if len(fire) == 0:
        return np.array([], np.int64)
    keep = []
    last = -10 ** 9
    for f in fire:
        if cal[rows[f]] - last >= cooldown:
            keep.append(f)
            last = cal[rows[f]]
    return rows[np.array(keep, np.int64)]


def run_mkt(mkt, max_syms=None, ctrl_cap=180, small=False, start=0, suffix=""):
    t0 = time.time()
    m = C.Mkt(mkt)
    rally, det, ctl, deeprec = [], [], [], []
    n_sym = 0
    pols = {k: POL[k] for k in SMALL} if small else POL
    for s in range(start, m.S):
        if max_syms and s >= max_syms:
            break
        o = m.sym(s)
        nkeep = int(o["keep"].sum())
        if nkeep < 1500:
            continue
        F = m.feats(o)
        rows = np.flatnonzero(o["keep"])
        cal = o["cal"]
        # ── L1 구조
        legs = m.rallies(o)
        for (tl, pk, lp, hp, rise, mins) in legs:
            d = dict(sym=s, trough=int(tl), peak=int(pk), rise=rise, rise_net=rise - m.cost,
                     to_peak_leg=int(cal[pk] - cal[tl]))
            d["to_peak_from_break"] = np.nan
            d["to_peak_from_rise1"] = np.nan
            # 반등 확인(저점 대비 +1.0%) 시점에서 남은 상승·시간
            jj = np.flatnonzero(o["close"][tl:pk + 1] >= lp * 1.01)
            if len(jj):
                br = tl + int(jj[0])
                d["to_peak_from_break"] = int(cal[pk] - cal[br])
                d["to_peak_from_rise1"] = (hp / o["close"][br] - 1.0) * 100.0
            # 고점 이후 2% 되돌림까지 시간·최대 되돌림
            j0 = np.searchsorted(rows, pk, side="right")
            j1 = np.searchsorted(cal[rows], cal[pk] + m.hor, side="right")
            seg = rows[j0:j1]
            if len(seg):
                pkp = o["high"][pk]
                d["post_dd"] = (np.min(o["low"][seg]) / pkp - 1.0) * 100.0
                brk = np.flatnonzero(o["low"][seg] <= pkp * (1 - 2.0 / 100.0))
                d["break2_min"] = int(cal[seg[brk[0]]] - cal[pk]) if len(brk) else np.nan
                d["end_ret"] = (float(o["close"][seg[-1]]) / o["close"][tl] - 1.0) * 100.0 - m.cost
            else:
                d["post_dd"] = np.nan; d["break2_min"] = np.nan; d["end_ret"] = np.nan
            for k in C.FEATS:
                d[k] = F[k][tl]
            rally.append(d)
        # ── L2 감지 시점
        fire = detector(o)
        ents, fmeta = [], []
        for t in fire:
            e = m.entry_at(o, t)
            if e is None:
                continue
            ents.append(e[0])
            fmeta.append(t)
        if ents:
            ents = np.array(ents)
            sims = sim_policies(o, ents, pols, m.hor, m.cost)
            for i, t in enumerate(fmeta):
                d = dict(sym=s, t=int(t), day=int(cal[t] // 1440))
                for k in C.FEATS:
                    d[k] = F[k][t]
                for pname in pols:
                    d[pname] = sims[pname]["net"][i]
                    d[pname + "_h"] = sims[pname]["hold"][i]
                    if i == 0 or pname in ("sl2", "tr12", "sl2_tr12"):
                        d[pname + "_r"] = sims[pname]["reason"][i]
                d["mfe"] = sims["hold1440"]["mfe"][i]
                d["mae"] = sims["hold1440"]["mae"][i]
                det.append(d)
        # ── L4 깊은 할인 상태 규칙: 24h 고점 대비 -10% 이상 아래 + 종목별 1일 1회
        deep = np.flatnonzero(o["keep"] & np.isfinite(F["dist_hi1440"]) & (F["dist_hi1440"] <= -10.0))
        dsel, dmeta = [], []
        last = -10 ** 9
        for t in deep:
            if cal[t] - last < 1440:
                continue
            e = m.entry_at(o, t)
            if e is None:
                continue
            last = cal[t]
            dsel.append(e[0]); dmeta.append(t)
        if dsel:
            dsel = np.array(dsel)
            sims4 = sim_policies(o, dsel, pols, m.hor, m.cost)
            for i, t in enumerate(dmeta):
                d = dict(sym=s, t=int(t), day=int(cal[t] // 1440))
                for k in C.FEATS:
                    d[k] = F[k][t]
                for pname in pols:
                    d[pname] = sims4[pname]["net"][i]
                    d[pname + "_h"] = sims4[pname]["hold"][i]
                d["mfe"] = sims4["hold1440"]["mfe"][i]
                d["mae"] = sims4["hold1440"]["mae"][i]
                deeprec.append(d)
        # ── L3 대조군
        cand = np.flatnonzero((cal % 360 == 0) & o["keep"])
        if len(cand) > ctrl_cap:
            cand = cand[np.linspace(0, len(cand) - 1, ctrl_cap).astype(int)]
        ents2, cmeta = [], []
        for t in cand:
            e = m.entry_at(o, t)
            if e is None:
                continue
            ents2.append(e[0]); cmeta.append(t)
        if ents2:
            ents2 = np.array(ents2)
            sims2 = sim_policies(o, ents2, {k: pols[k] for k in SMALL if k in pols}, m.hor, m.cost)
            for i, t in enumerate(cmeta):
                d = dict(sym=s, t=int(t), day=int(cal[t] // 1440))
                for k in C.FEATS:
                    d[k] = F[k][t]
                for pname in sims2:
                    d[pname] = sims2[pname]["net"][i]
                    d[pname + "_h"] = sims2[pname]["hold"][i]
                d["mfe"] = sims2["hold1440"]["mfe"][i]
                d["mae"] = sims2["hold1440"]["mae"][i]
                ctl.append(d)
        n_sym += 1
        if n_sym % 25 == 0:
            print(f"  {mkt} {n_sym}/{m.S} rally={len(rally)} det={len(det)} ctrl={len(ctl)} deep={len(deeprec)} {time.time()-t0:.0f}s", flush=True)

    for tag, arr in (("rally", rally), ("det", det), ("ctrl", ctl), ("deep", deeprec)):
        if not arr:
            continue
        keys = sorted({k for d in arr for k in d} - {"sym"})
        obj = {k: np.array([d.get(k, np.nan) for d in arr], np.float64) for k in keys}
        obj["sym"] = np.array([d["sym"] for d in arr], np.int32)
        np.savez_compressed(os.path.join(OUT, f"{tag}_{mkt}{suffix}.npz"), **obj)
        print(f"{mkt} {tag}: {len(arr)} rows", flush=True)
    meta = dict(mkt=mkt, n_sym=n_sym, cost=m.cost, hor=m.hor, days=[int(m.days[0]), int(m.days[-1])],
                n_days=m.n_days, split_day=m.split_day, seconds=round(time.time() - t0, 1),
                symbols=m.S, pols=list(pols))
    p = os.path.join(OUT, "meta.json")
    j = json.load(open(p)) if os.path.exists(p) else {}
    if not suffix:
        j[mkt] = meta
    json.dump(j, open(p, "w"), ensure_ascii=False, indent=1)
    print(json.dumps(meta, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("mkt")
    ap.add_argument("--max-syms", type=int, default=0)
    ap.add_argument("--ctrl-cap", type=int, default=180)
    ap.add_argument("--small", action="store_true")
    ap.add_argument("--start", type=int, default=0)
    ap.add_argument("--suffix", default="")
    a = ap.parse_args()
    run_mkt(a.mkt, max_syms=a.max_syms or None, ctrl_cap=a.ctrl_cap, small=a.small, start=a.start, suffix=a.suffix)
