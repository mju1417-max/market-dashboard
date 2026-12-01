#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""p101 — 급등 사건 전수 집계 + 급등 직전군 vs 같은 시간대 대조군 특성 비교."""
from __future__ import annotations

import json
import os
import sys

import numpy as np
from sklearn.metrics import roc_auc_score

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import p101_core as C  # noqa: E402

CMP = ["rng60", "rng15", "vol60", "vol15", "rng5", "act15", "gap60", "tv_r5_60",
       "tv_r15_60", "ret15", "ret60", "ret120", "dist_hi60", "dist_hi240",
       "dist_dayhi", "pos60", "ema1h", "ema4h", "bbw1h", "liq_pctl",
       "mkt15", "breadth15", "rank15", "rel15", "bull10", "body1",
       "upwick5", "lowick5", "vwap60", "tv_day", "dist_dayopen", "sma5r", "rsi14"]


def p(*a):
    print(*a, flush=True)


def census(mkt, H=60, th=5.0, quiet=1.5):
    g = C.load(mkt)
    lab = C.labels(g, H)
    lab240 = C.labels(g, 240)
    cost = g.cost
    v = lab["valid"]
    r15 = C.shift_pct(g, 15)
    quietm = np.isfinite(r15) & (r15 <= quiet)
    ev = (lab["mfe"] >= th + cost) & v
    on = C.onset_mask(ev)
    out = dict(mkt=mkt, days=int(g.D), symbols=int(g.S), nslot=int(g.NS),
               day_first=int(g.days[0]), day_last=int(g.days[-1]),
               valid_rows=int(v.sum()), valid_frac=round(float(v.mean()), 4),
               events=int(ev.sum()), event_rate=round(float(ev.sum() / max(v.sum(), 1)), 5),
               onsets=int(on.sum()), onsets_per_day=round(float(on.sum()) / g.D, 2),
               quiet_share=round(float(quietm[v].mean()), 4),
               quiet_events=int((ev & quietm).sum()),
               quiet_onset=int((on & quietm).sum()),
               quiet_event_rate=round(float((ev & quietm).sum() / max((v & quietm).sum(), 1)), 5),
               hot_event_rate=round(float((ev & ~quietm).sum() / max((v & ~quietm).sum(), 1)), 5),
               ev10=int(((lab["mfe"] >= 10 + cost) & v).sum()),
               ev240_5=int(((lab240["mfe"] >= 5 + cost) & lab240["valid"]).sum()),
               ev240_10=int(((lab240["mfe"] >= 10 + cost) & lab240["valid"]).sum()))
    # 직전 60분 수익률 구간별 사건률 (모멘텀 지속 여부)
    r60 = C.shift_pct(g, 60)
    edges = [-1e9, -5, -2, -1, 0, 1, 2, 5, 1e9]
    byr = {}
    for i in range(len(edges) - 1):
        m = v & np.isfinite(r60) & (r60 > edges[i]) & (r60 <= edges[i + 1])
        if m.sum() < 1000:
            continue
        byr[f"{edges[i]:g}~{edges[i+1]:g}"] = round(float(ev[m].mean()), 5)
    out["event_rate_by_ret60"] = byr
    # 세션 분포
    sid = C.session_id(g)
    d, t, s = np.nonzero(on)
    sess = sid[d, t]
    tot = max(len(sess), 1)
    out["by_session"] = {nm: dict(onsets=int((sess == i).sum()),
                                  share=round(float((sess == i).sum() / tot), 4),
                                  rows_share=round(float((sid == i).mean()), 4))
                         for i, nm in enumerate(g.sess_names)}
    # 종목 분포 상위
    cnt = np.bincount(s, minlength=g.S)
    top = np.argsort(-cnt)[:8]
    out["top_symbols"] = [dict(sym=str(g.syms[i]), onsets=int(cnt[i])) for i in top]
    # 세션×시간대 참고: 시간대별 사건률
    tod_rate = []
    for i, nm in enumerate(g.sess_names):
        m = (sid == i)[:, :, None] & v
        tod_rate.append(round(float((ev & (sid == i)[:, :, None]).sum() / max(m.sum(), 1)), 5))
    out["session_event_rate"] = dict(zip(g.sess_names, tod_rate))
    del lab240, ev, on, lab, g
    return out


def compare(mkt):
    """급등 직전(조용) vs 같은 시간대 비급등 대조군 — 특성 평균·중앙·AUC."""
    z = np.load(os.path.join(HERE, f"panel_{mkt}.npz"), allow_pickle=True)
    X, names = z["X"], [str(x) for x in z["names"]]
    y, w = z["y"].astype(float), z["w"].astype(float)
    R, Cs = z["R"], z["C"]
    import p101_core as CC
    g = CC.load(mkt, pool=None)
    r15 = CC.shift_pct(g, 15)
    Dd, To = R // g.NS, R % g.NS
    r15v = r15[Dd, To, Cs]
    quiet = np.isfinite(r15v) & (r15v <= 1.5)
    pos = (y > 0) & quiet
    neg = (y == 0) & quiet
    sid = CC.session_id(g)[Dd, To]
    p(f"[{mkt}] 비교표: 양성 {int(pos.sum()):,} / 음성 {int(neg.sum()):,} (조용구간)")
    rows = []
    for nm in CMP:
        if nm not in names:
            continue
        k = names.index(nm)
        x = X[:, k]
        ok = np.isfinite(x)
        mp = float(np.average(x[pos & ok], weights=w[pos & ok])) if (pos & ok).any() else np.nan
        mn = float(np.average(x[neg & ok], weights=w[neg & ok])) if (neg & ok).any() else np.nan
        medp = float(np.median(x[pos & ok])) if (pos & ok).any() else np.nan
        medn = float(np.median(x[neg & ok])) if (neg & ok).any() else np.nan
        sub = ok & (pos | neg)
        auc = roc_auc_score(y[sub], x[sub], sample_weight=w[sub]) if sub.sum() > 1000 else np.nan
        rows.append(dict(f=nm, pos=round(mp, 4), neg=round(mn, 4),
                         med_pos=round(medp, 4), med_neg=round(medn, 4),
                         auc=round(float(auc), 4),
                         diff=round(mp - mn, 4)))
    rows.sort(key=lambda d: -abs(d["auc"] - 0.5))
    return rows, int(pos.sum()), int(neg.sum())


if __name__ == "__main__":
    import gc
    for mkt in (sys.argv[1:] or ["UP90", "KR", "US"]):
        cen = census(mkt)
        gc.collect()
        rows, npos, nneg = compare(mkt)
        gc.collect()
        cen.update(rows=rows, n_pos=npos, n_neg=nneg)
        json.dump(cen, open(os.path.join(HERE, f"cmp_{mkt}.json"), "w"), ensure_ascii=False, indent=1)
        p(f"[{mkt}] 사건 {cen['events']:,} (기저 {cen['event_rate']:.4%}) onset {cen['onsets']:,}"
          f" ({cen['onsets_per_day']}/일) 조용구간 사건률 {cen['quiet_event_rate']:.3%}"
          f" vs 진행중 {cen['hot_event_rate']:.3%}")
        p(f"[{mkt}] 상위 10 특성 (급등직전 vs 대조)")
        for r in rows[:10]:
            p(f"   {r['f']:>12} {r['pos']:.3f} vs {r['neg']:.3f}  AUC {r['auc']:.3f}")
