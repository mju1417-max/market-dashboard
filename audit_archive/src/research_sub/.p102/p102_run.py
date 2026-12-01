#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P102 run — 다일 전조 규칙 IS(선택)→OOS(검증) + 비용·CI·상위제외·대조군.

사용: python3 p102_run.py UP90 [--json out.json]
"""
from __future__ import annotations

import json
import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p102_core as PC

B = 3000
SPLIT = {"UP90": 55, "UP": 12, "UPL": 12, "KR": 8, "US": 10}
WARM = {"UP90": 22, "UP": 8, "UPL": 8, "KR": 5, "US": 6}
LIQ = {"UP90": 1e8, "UP": 5e7, "UPL": 1e7, "KR": 3e8, "US": 2e7}


def boot_ci(x, day, B=B, seed=7):
    x = np.asarray(x, float); day = np.asarray(day)
    if len(x) < 5:
        return (np.nan, np.nan)
    ud = np.unique(day)
    rng = np.random.default_rng(seed)
    o = np.argsort(day); xs, ds = x[o], day[o]
    st = np.searchsorted(ds, ud); en = np.searchsorted(ds, ud, side="right")
    means = np.empty(B)
    for b in range(B):
        pick = rng.integers(0, len(ud), len(ud))
        means[b] = np.concatenate([xs[st[p]:en[p]] for p in pick]).mean()
    return (float(np.percentile(means, 2.5)), float(np.percentile(means, 97.5)))


def stats(ret, days, cost_extra=0.0):
    x = np.asarray(ret, float)
    m = np.isfinite(x)
    x = x[m] - cost_extra
    d = np.asarray(days)[m]
    if len(x) == 0:
        return dict(n=0)
    lo, hi = boot_ci(x, d)
    s = np.sort(x)
    pf_den = -s[s < 0].sum(); pf_num = s[s > 0].sum()
    return dict(n=int(len(x)), days=int(len(np.unique(d))),
                mean=round(float(x.mean()), 4), median=round(float(np.median(x)), 4),
                win=round(float((x > 0).mean()), 4), ci=[round(lo, 4), round(hi, 4)],
                sd=round(float(x.std()), 4),
                ex_top1=round(float(s[:-1].mean()), 4) if len(s) > 1 else None,
                ex_top3=round(float(s[:-3].mean()), 4) if len(s) > 4 else None,
                ex_top5=round(float(s[:-5].mean()), 4) if len(s) > 6 else None,
                pf=round(float(pf_num / pf_den), 3) if pf_den > 0 else None,
                sig_per_day=round(float(len(x) / max(len(np.unique(d)), 1)), 2))


def auc(x, y):
    m = np.isfinite(x)
    x, y = x[m], y[m]
    if y.sum() < 5 or (~y).sum() < 5:
        return np.nan
    r = np.argsort(np.argsort(x)) + 1.0
    n1, n0 = y.sum(), (~y).sum()
    return float((r[y].sum() - n1 * (n1 + 1) / 2) / (n1 * n0))


def main(mkt):
    cost = PC.COST[mkt]
    HZ = PC.HORIZONS[mkt]
    tdec = PC.T_DEC[mkt]
    g = PC.load(mkt)
    P = PC.daily_panel(g)
    D, NS, S = g["K"].shape
    F, P, Pt = PC.feats(g, tdec, panels=P)
    L = PC.labels(g, tdec, HZ, cost, panels=P)
    tv21 = PC.roll_stat(P["DTV"], 21, np.nanmean, 10)
    liq = tv21 >= LIQ[mkt]
    dayg = np.broadcast_to(np.arange(D)[:, None], (D, S))
    valid = liq & np.isfinite(Pt) & (dayg >= WARM[mkt])
    sp = SPLIT[mkt]
    is_tr = dayg < sp - 10
    is_va = (dayg >= sp - 10) & (dayg < sp)
    oos = dayg >= sp

    out = dict(market=mkt, cost=cost, split_day=int(g["days"][sp]), n_days=int(D), n_sym=int(S),
               horizons=list(HZ), warm=WARM[mkt], liq_min=LIQ[mkt], base={}, rules=[], composite={},
               sep={}, invariance=None)
    # ── 기저율
    for H in HZ:
        r = L[f"ret{H}"]
        m = valid & np.isfinite(r)
        out["base"][f"h{H}"] = dict(
            all=stats(r[m], dayg[m]), is_tr=stats(r[m & is_tr], dayg[m & is_tr]),
            is_va=stats(r[m & is_va], dayg[m & is_va]), oos=stats(r[m & oos], dayg[m & oos]),
            pos5=round(float((r[m & oos] >= 5).mean()), 4), pos10=round(float((r[m & oos] >= 10).mean()), 4),
            pos20=round(float((r[m & oos] >= 20).mean()), 4),
            mfe10=round(float((L[f'mfe{H}'][m & oos] >= 10).mean()), 4),
            mfe20=round(float((L[f'mfe{H}'][m & oos] >= 20).mean()), 4),
            mkt_ew=None)
    # 시장 동일가중 (일별 전 종목 평균 7일 수익 → 시장 상태 기술)
    for H in HZ:
        r = L[f"ret{H}"]; m = valid & np.isfinite(r)
        dm = [np.nanmean(r[d][valid[d] & np.isfinite(r[d])]) for d in range(D)
              if (valid[d] & np.isfinite(r[d])).sum() > 5]
        out["base"][f"h{H}"]["mkt_ew"] = round(float(np.nanmean(dm)), 4) if dm else None

    # ── 분리도(AUC): IS-train / OOS, 라벨별
    LAB = {}
    for H in HZ:
        for thr in (5, 10, 20):
            k = f"ret{H}>={thr}"
            LAB[k] = np.isfinite(L[f"ret{H}"]) & (L[f"ret{H}"] >= thr)
    feats = [k for k in F]
    for name, y0 in LAB.items():
        y = y0 & valid
        if y.sum() < 30:
            continue
        row = dict(label=name, base_is=round(float(y[is_tr].sum() / max(valid[is_tr].sum(), 1)), 4),
                   base_oos=round(float(y[oos].sum() / max(valid[oos].sum(), 1)), 4), auc={})
        for k in feats:
            a1 = auc(F[k][is_tr], y[is_tr])
            a2 = auc(F[k][oos], y[oos])
            if np.isfinite(a1):
                row["auc"][k] = [round(a1, 3), round(a2, 3) if np.isfinite(a2) else None]
        out["sep"][name] = row

    # ── 규칙 라이브러리 (임계값은 IS-train 분위에서 고정)
    def q(feat, p, mask=None):
        m = is_tr & valid if mask is None else mask
        return float(np.nanpercentile(F[feat][m], p))

    TH = {}
    for f in feats:
        for p in (10, 25, 30, 50, 60, 70, 75, 80, 90):
            TH[(f, p)] = q(f, p)

    def mk(feat, op, p):
        return (feat, op, ("q", p))

    RULES = [
        ("R01_REV21_BOT25", [mk("r21d", "<=", 25)], 7),
        ("R02_REV21_BOT10", [mk("r21d", "<=", 10)], 7),
        ("R03_REV21xVOLHI", [mk("r21d", "<=", 25), mk("vol7", ">=", 50)], 7),
        ("R04_DISC21_ABS15", [("dist_hi21", "<=", ("abs", -15.0))], 7),
        ("R05_DISC21_ATR", [mk("dist_hi21_atr", "<=", 10)], 7),
        ("R06_EXT_LO21", [mk("dist_lo21", ">=", 80)], 1),
        ("R07_VOL7_HIGH", [mk("vol7", ">=", 80)], 7),
        ("R08_ATR_HIGH", [mk("atr21p", ">=", 80)], 7),
        ("R09_TV_ACCEL", [mk("tv3_14", ">=", 70)], 7),
        ("R10_TV_SPIKE", [mk("tv1_7", ">=", 80)], 3),
        ("R11_RS7_BTC", [mk("rs7_btc", ">=", 70)], 7),
        ("R12_RS21_BTC", [mk("rs21_btc", ">=", 70)], 7),
        ("R13_HL_UP5", [("hl_up5", ">=", ("abs", 4.0))], 7),
        ("R14_POS21_MID", [mk("pos21", ">=", 25), mk("pos21", "<=", 75)], 7),
        ("R15_SQUEEZE_LOW", [mk("squeeze", "<=", 25)], 7),
        ("R16_HI_AGE_OLD", [("hi_age21", ">=", ("abs", 10.0))], 7),
        ("R17_MOM7", [mk("r7d", ">=", 80)], 7),
        ("R18_MOM1", [mk("r1d", ">=", 80)], 1),
        ("R19_REV21xRS7", [mk("r21d", "<=", 25), mk("rs7_btc", ">=", 50)], 7),
        ("R20_ACCEL7", [mk("accel7", ">=", 70)], 7),
        ("R21_UPDAYS7", [("up_days7", ">=", ("abs", 5.0))], 7),
        ("R22_MOM1xTV", [mk("r1d", ">=", 70), mk("tv_z1", ">=", 60)], 3),
        ("R23_DIP_IN_UP", [mk("r7d", "<=", 25), mk("r21d", ">=", 60)], 7),
        ("R24_DEEP_ACCUM", [("dist_hi21", "<=", ("abs", -10.0)), mk("tv7_21", ">=", 70)], 7),
        ("R25_REV21xATR", [mk("r21d", "<=", 25), mk("atr21p", ">=", 50)], 7),
        ("R26_QUIET_REV", [mk("r21d", "<=", 25), mk("vol_ratio", "<=", 50)], 7),
    ]

    def thr_of(f, v):
        kind, val = v if isinstance(v, tuple) else ("abs", v)
        return TH[(f, val)] if kind == "q" else float(val)

    def mask_of(conds):
        m = np.ones((D, S), bool)
        for f, op, v in conds:
            thr = thr_of(f, v)
            x = F[f]
            m &= np.isfinite(x)
            m &= (x <= thr) if op == "<=" else (x >= thr)
        return m

    for name, conds, Hd in RULES:
        m = mask_of(conds) & valid
        e = dict(name=name, conds=[[f, op, list(v) if isinstance(v, tuple) else v] for f, op, v in conds],
                 thr={f"{f}{op}{thr_of(f, v):.4f}": round(thr_of(f, v), 4) for f, op, v in conds},
                 design_h=Hd, splits={})
        for H in HZ:
            r = L[f"ret{H}"]
            ok = m & np.isfinite(r)
            e["splits"][f"h{H}"] = dict(is_tr=stats(r[ok & is_tr], dayg[ok & is_tr]),
                                        is_va=stats(r[ok & is_va], dayg[ok & is_va]),
                                        oos=stats(r[ok & oos], dayg[ok & oos]))
            if H in (3, 7, 14, 21):
                rr = r[ok & oos]
                dd = dayg[ok & oos]
                if len(rr) > 10:
                    e["splits"][f"h{H}"]["oos_cost50"] = stats(rr, dd, cost_extra=0.5 - cost)
        out["rules"].append(e)

    # ── 복합 점수 (IS-train AUC 방향·가중) + 일별 top3
    Hc = 7
    y = LAB[f"ret{Hc}>=10"] & valid
    w = {}
    for k in feats:
        a = auc(F[k][is_tr], y[is_tr])
        if np.isfinite(a) and abs(a - 0.5) >= 0.03:
            w[k] = (a - 0.5)
    score = np.zeros((D, S))
    used = 0
    for k, wt in w.items():
        x = F[k]
        mu, sd = np.nanmedian(x[is_tr]), np.nanstd(x[is_tr])
        z = np.clip((x - mu) / max(sd, 1e-9), -3, 3)
        score += wt * np.where(np.isfinite(z), z, 0.0)
        used += 1
    score[~valid] = np.nan
    comp = dict(weights={k: round(v, 4) for k, v in w.items()}, n_feats=used, topk={})
    r7 = L[f"ret{Hc}"]
    for K in (1, 3, 5, 10):
        rows = []
        for d in range(D):
            sc = score[d]
            ok = np.isfinite(sc) & np.isfinite(r7[d])
            if ok.sum() < K or sc[ok].max() <= 0:
                continue
            idx = np.flatnonzero(ok)[np.argsort(-sc[ok])][:K]
            if np.max(sc[idx]) <= 0:
                continue
            rows.append((d, float(np.mean(r7[d, idx]))))
        for split, fn in (("is_tr", lambda d: d < sp - 10), ("is_va", lambda d: sp - 10 <= d < sp),
                          ("oos", lambda d: d >= sp)):
            v = [(d, x) for d, x in rows if fn(d)]
            if not v:
                comp["topk"][f"k{K}_{split}"] = dict(n=0); continue
            dd = np.array([a for a, _ in v]); xx = np.array([b for _, b in v])
            lo, hi = boot_ci(xx, dd)
            comp["topk"][f"k{K}_{split}"] = dict(n=int(len(v)), mean=round(float(xx.mean()), 4),
                                                 ci=[round(lo, 4), round(hi, 4)],
                                                 win=round(float((xx > 0).mean()), 4),
                                                 cum=round(float(xx.sum()), 2))
    # 대조군: 같은 날 무작위 종목
    rng = np.random.default_rng(5)
    pl = []
    for d in range(D):
        if d < sp:
            continue
        sc = score[d]; ok = np.isfinite(sc) & np.isfinite(r7[d])
        if ok.sum() < 10:
            continue
        cand = np.flatnonzero(ok)
        pick = rng.choice(cand, size=min(3, len(cand)), replace=False)
        pl.append((d, float(np.mean(r7[d, pick]))))
    if pl:
        dd = np.array([a for a, _ in pl]); xx = np.array([b for _, b in pl])
        lo, hi = boot_ci(xx, dd)
        comp["placebo_top3_oos"] = dict(n=int(len(pl)), mean=round(float(xx.mean()), 4),
                                        ci=[round(lo, 4), round(hi, 4)], win=round(float((xx > 0).mean()), 4))
    out["composite"] = comp
    return out, F, L, valid, dayg, sp, TH


if __name__ == "__main__":
    mkt = sys.argv[1] if len(sys.argv) > 1 else "UP90"
    res, F, L, valid, dayg, sp, TH = main(mkt)
    print(json.dumps({k: v for k, v in res.items() if k in ("market", "split_day", "base")},
                     ensure_ascii=False, indent=1)[:4000], flush=True)
    print("\n=== 규칙 OOS (설계 H 기준, 비용 차감) ===", flush=True)
    for r in res["rules"]:
        H = r["design_h"]
        s = r["splits"][f"h{H}"]
        f1 = lambda x: f"{x['mean']:+.3f}[{x['ci'][0]:+.2f},{x['ci'][1]:+.2f}]n={x['n']}" if x.get("n", 0) else "n=0"
        print(f"{r['name']:20s} h{H:<2d} IS_tr {f1(s['is_tr']):32s} IS_va {f1(s['is_va']):32s} OOS {f1(s['oos'])}", flush=True)
    print("\n=== 복합 top-K (7일) ===", flush=True)
    print(json.dumps(res["composite"], ensure_ascii=False)[:3000], flush=True)
