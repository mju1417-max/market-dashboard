#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""p100 — 대장주→후발주 전파(선도-후행) 엔진 v2.

원칙
  · 인과: t 시점 신호는 t 이하 봉만. 진입은 **t+LAG분 이후 첫 체결봉 종가**(기본 5분).
  · 비용: 왕복 실비용 100% 차감(UP 0.1999 / KR 0.2999 / US 0.1999 %p — .p98 규약).
  · 클러스터: 평가일 시작 전까지의 트레일링 5일 15분수익률 상관(당일 정보 0). 유동성 상위 400종만.
  · 측정: 고정 보유(10/20/30/60분) + 도달(MFE/MAE·+1·2·3% 터치시각) + TP/SL 청산.

변형
  lag   : 직전 15분 수익률 ≤ 0 (눌림/미동조)
  mild  : -0.3% ≤ r15 ≤ +0.3% (옆걸음)
  deep  : r15 ≤ -1.0% (깊은 눌림)
"""
from __future__ import annotations

import json
import os
import sys
import warnings

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))

BASE = dict(cost=dict(UP=0.1999, KR=0.2999, US=0.1999),
            lead_abs=dict(UP=1.0, KR=1.0, US=0.8),
            corr_min=dict(UP=0.40, KR=0.50, US=0.50),
            act_min=dict(UP=5, KR=8, US=6))
COMMON = dict(gap_min=1.0, corr_w=15, top_corr=25, liq_top=400, vol_surge=1.2,
              warm_days=3, corr_days=5, cd=30)
LAG_RNG = {"lag": (-1e9, 0.0), "mild": (-0.3, 0.3), "deep": (-1e9, -1.0)}
HORIZONS = (10, 20, 30, 60)
TPSL = ((1.0, 1.0), (2.0, 1.0), (3.0, 1.5))


def log(*a):
    print(*a, flush=True)


def base(mkt):
    return "UP" if mkt.startswith("UP") else mkt


def cfg_for(mkt):
    c = dict(COMMON)
    for k, v in BASE.items():
        c[k] = v[base(mkt)]
    return c


# ─────────────────────────────────────────────── 적재·특징
def load(mkt):
    d = np.load(os.path.join(HERE, f"grid_{mkt}.npz"))
    days = d["days"].astype(np.int64)
    NS = int(d["nslot"])
    syms = [str(x) for x in d["symbols"]]
    D = len(days)
    f = lambda k: d[k].reshape(D, NS, -1)
    C, H, L, V, K = f("close"), f("high"), f("low"), f("tv"), f("keep")
    fill = K.mean(axis=(1, 2))
    keep = fill >= 0.05
    return dict(days=days[keep], C=C[keep], H=H[keep], L=L[keep], V=V[keep], K=K[keep],
                syms=syms, NS=NS, fill=fill[keep])


def ffill3(X, limit=5):
    out = X.copy()
    for _ in range(limit):
        out[:, 1:, :] = np.where(np.isnan(out[:, 1:, :]), out[:, :-1, :], out[:, 1:, :])
    return out


def age3(K, limit=15):
    age = np.where(K, 0, np.int16(99)).astype(np.int16)
    for k in range(1, limit):
        age[:, k:, :] = np.minimum(age[:, k:, :], age[:, :-k, :] + k)
    return age


def shift_ret(P, k):
    out = np.full_like(P, np.nan)
    if k < P.shape[1]:
        out[:, k:, :] = (P[:, k:, :] / P[:, :-k, :] - 1.0) * 100.0
    return out


def rsum(X, w):
    D, T, S = X.shape
    cs = np.concatenate([np.zeros((D, 1, S), np.float64), np.cumsum(X, axis=1, dtype=np.float64)], axis=1)
    out = np.full((D, T, S), np.nan, np.float32)
    if T > w - 1:
        out[:, w - 1:, :] = (cs[:, w:] - cs[:, :-w]).astype(np.float32)
    return out


def features(g):
    P = ffill3(g["C"], 5)
    ag = age3(g["K"], 15)
    R5, R15, R30, R60 = (shift_ret(P, k) for k in (5, 15, 30, 60))
    tv5, tv15, tv60 = rsum(g["V"], 5), rsum(g["V"], 15), rsum(g["V"], 60)
    n15 = rsum(g["K"].astype(np.float32), 15)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        tv60_med = np.nanmedian(tv60, axis=2)
    return dict(P=P, age=ag, R5=R5, R15=R15, R30=R30, R60=R60, tv5=tv5, tv15=tv15, tv60=tv60,
                n15=n15, vol_surge=tv5 / np.maximum(tv60 / 12.0, 1e-9), tv60_med=tv60_med)


def liq_set(g, top):
    tv = np.nansum(g["V"], axis=1)
    first = np.nanmean(tv[:3], axis=0)
    order = np.argsort(-np.nan_to_num(first))
    return np.sort(order[:min(top, g["C"].shape[2])])


def corr_maps(g, F, c, ms):
    D, NS, _ = g["C"].shape
    sub = F["P"][:, :, ms]
    w = c["corr_w"]
    idx = np.arange(w, NS, w)
    Rg = (sub[:, idx, :] / np.maximum(sub[:, idx - w, :], 1e-12) - 1.0) * 100.0
    Rg = np.where(np.isfinite(Rg), Rg, 0.0).astype(np.float32)
    maps = []
    for d in range(D):
        a = max(0, d - c["corr_days"])
        X = Rg[a:d].reshape(-1, len(ms)).astype(np.float64)
        if len(X) < 30:
            maps.append(np.zeros((len(ms), len(ms)), np.float32))
            continue
        X -= X.mean(0, keepdims=True)
        sd = X.std(0)
        sd[~np.isfinite(sd) | (sd < 1e-9)] = 1e-9
        Z = X / sd
        maps.append(((Z.T @ Z) / len(Z)).astype(np.float32))
    return maps


def leader_mask(g, F, c, ms):
    act = (F["n15"] >= c["act_min"]) & (F["age"] <= 2) & np.isfinite(F["R15"]) & np.isfinite(F["R60"])
    R15 = F["R15"]
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        q99 = np.nanpercentile(np.where(act, R15, np.nan), 99, axis=2)
    q99 = np.where(np.isfinite(q99), q99, 1e9)
    lm = (act & (R15 >= np.maximum(q99[:, :, None], c["lead_abs"])) & (F["R5"] > 0)
          & (F["vol_surge"] >= c["vol_surge"]) & (F["tv60"] >= 2.0 * F["tv60_med"][:, :, None]))
    keep = np.zeros(g["C"].shape[2], bool)
    keep[ms] = True
    return lm & keep[None, None, :], act & keep[None, None, :]


def gen_events(g, F, maps, c, ms, lag=5, variant="lag"):
    pos = np.full(g["C"].shape[2], -1, np.int64)
    pos[ms] = np.arange(len(ms))
    lo, hi = LAG_RNG[variant]
    D, NS, S = g["C"].shape
    lm, act = leader_mask(g, F, c, ms)
    R15 = F["R15"]
    rows = []
    for d in range(c["warm_days"], D):
        Cm = maps[d]
        lp = np.argwhere(lm[d])
        if not len(lp):
            continue
        et, el, ef, ep = [], [], [], []
        for t, s in lp:
            ps = pos[s]
            if ps < 0:
                continue
            rl = R15[d, t, s]
            cand = np.flatnonzero(Cm[ps] >= c["corr_min"])
            if not len(cand):
                continue
            cand = cand[np.argsort(-Cm[ps, cand])][:c["top_corr"]]
            fs = ms[cand]
            ok = (act[d, t, fs] & (R15[d, t, fs] >= lo) & (R15[d, t, fs] <= hi)
                  & (R15[d, t, fs] <= rl - c["gap_min"]) & (fs != s))
            for f in fs[ok]:
                et.append(int(t)); el.append(int(s)); ef.append(int(f)); ep.append(float(rl - R15[d, t, f]))
        if not et:
            continue
        et, el, ef, ep = map(np.array, (et, el, ef, ep))
        pri = np.array([R15[d, et[j], el[j]] for j in range(len(et))])
        keep, last = [], {}
        for j in np.argsort(-pri, kind="stable"):
            if et[j] - last.get(int(el[j]), -10 ** 9) >= c["cd"]:
                keep.append(int(j)); last[int(el[j])] = et[j]
        keep = np.array(sorted(keep))
        et, el, ef, ep = et[keep], el[keep], ef[keep], ep[keep]
        keep, last = [], {}
        for j in np.argsort(-ep, kind="stable"):
            if et[j] - last.get(int(ef[j]), -10 ** 9) >= c["cd"]:
                keep.append(int(j)); last[int(ef[j])] = et[j]
        for j in keep:
            rows.append((d, int(et[j]), int(el[j]), int(ef[j]), float(ep[j])))
    return (np.array(rows, np.int64) if rows else np.zeros((0, 5), np.int64)), lm


def entry_exit(g, r, s, lag, H, fallback=True):
    """(진입행, 청산행, 폴백여부). 폴백=목표 시각 이후 체결이 없어 당일 마지막 체결가로 청산."""
    NS, K = g["NS"], g["K"]
    d0 = r // NS
    e = -1
    for k in range(0, 4):
        rr = r + lag + k
        if rr // NS != d0:
            break
        if K[rr // NS, rr % NS, s]:
            e = rr
            break
    if e < 0:
        return -1, -1, 0
    for k in range(0, 6):
        rr = e + H + k
        if rr // NS != d0:
            break
        if K[rr // NS, rr % NS, s]:
            return e, rr, 0
    if fallback:
        end = min((d0 + 1) * NS - 1, e + H + 5)
        for rr in range(end, e, -1):
            if K[rr // NS, rr % NS, s]:
                return e, rr, 1
    return e, -1, 0


def returns(mkt, g, F, ev, lag=5):
    c = cfg_for(mkt)
    D, NS, S = g["C"].shape
    P2, H2, L2 = F["P"].reshape(-1, S), g["H"].reshape(-1, S), g["L"].reshape(-1, S)
    r1 = np.full((D, NS, S), np.nan, np.float32)
    r1[:, 1:, :] = (F["P"][:, 1:, :] / F["P"][:, :-1, :] - 1.0) * 100.0
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        m1 = np.nanmean(r1, axis=2)
    mcum = np.cumsum(np.nan_to_num(m1, nan=0.0), axis=1)
    n = len(ev)
    out = {f"n{H}": np.full(n, np.nan, np.float32) for H in HORIZONS}
    for k in ("raw60", "mkt60", "lead60", "mfe60", "mae60", "t1", "t2", "t3", "fb"):
        out[k] = np.full(n, np.nan, np.float32)
    for tp, sl in TPSL:
        out[f"tpsl_{tp}_{sl}"] = np.full(n, np.nan, np.float32)
    out["gap"], out["day"], out["row"] = ev[:, 4].astype(float), ev[:, 0], ev[:, 1]
    out["lead"], out["follow"] = ev[:, 2], ev[:, 3]
    for j in range(n):
        d, t, l, f = int(ev[j, 0]), int(ev[j, 1]), int(ev[j, 2]), int(ev[j, 3])
        e, x60, fb60 = entry_exit(g, d * NS + t, f, lag, 60)
        if e < 0 or x60 < 0:
            continue
        ec = float(P2[e, f])
        if not np.isfinite(ec) or ec <= 0:
            continue
        for H in HORIZONS:
            _, xh, fbh = entry_exit(g, e, f, 0, H)
            if xh >= 0:
                out[f"n{H}"][j] = (float(P2[xh, f]) / ec - 1.0) * 100.0
        out["raw60"][j] = (float(P2[x60, f]) / ec - 1.0) * 100.0
        out["fb"][j] = float(fb60)
        dd, te, tx = e // NS, e % NS, x60 % NS
        out["mkt60"][j] = float(mcum[dd, tx] - mcum[dd, te]) if x60 // NS == dd else np.nan
        el = entry_exit(g, d * NS + t, l, lag, 60)
        if el[0] >= 0 and el[1] >= 0:
            out["lead60"][j] = (float(P2[el[1], l]) / float(P2[el[0], l]) - 1.0) * 100.0
        # 경로: 진입 다음 분부터 60분
        end = min(x60, e + 60)
        hi = H2[e + 1:end + 1, f].max() if end > e else np.nan
        low = L2[e + 1:end + 1, f].min() if end > e else np.nan
        out["mfe60"][j] = (float(hi) / ec - 1.0) * 100.0
        out["mae60"][j] = (float(low) / ec - 1.0) * 100.0
        for kk, key in ((1.0, "t1"), (2.0, "t2"), (3.0, "t3")):
            hit = np.flatnonzero(H2[e + 1:end + 1, f] >= ec * (1 + kk / 100.0))
            out[key][j] = float(hit[0] + 1) if len(hit) else np.nan
        for tp, sl in TPSL:
            up = np.flatnonzero(H2[e + 1:end + 1, f] >= ec * (1 + tp / 100.0))
            dn = np.flatnonzero(L2[e + 1:end + 1, f] <= ec * (1 - sl / 100.0))
            iu = up[0] if len(up) else 10 ** 9
            idn = dn[0] if len(dn) else 10 ** 9
            if iu < idn:
                g_ = tp
            elif idn < iu:
                g_ = -sl
            else:
                g_ = (float(P2[x60, f]) / ec - 1.0) * 100.0
            out[f"tpsl_{tp}_{sl}"][j] = g_
    for k in list(out):
        if k.startswith("n") and k[1:].isdigit():
            out[k] = out[k] - c["cost"]
    for tp, sl in TPSL:
        out[f"tpsl_{tp}_{sl}"] = out[f"tpsl_{tp}_{sl}"] - c["cost"]
    return out


def placebo(mkt, g, F, ev, lag=5, seed=11):
    rng = np.random.default_rng(seed)
    NS, S = g["NS"], F["P"].shape[2]
    P2 = F["P"].reshape(-1, S)
    c = cfg_for(mkt)
    act = (F["n15"] >= c["act_min"]) & (F["age"] <= 2) & np.isfinite(F["R15"])
    out = {f"n{H}": [] for H in HORIZONS}
    for d, t, l, f, _gp in ev:
        cand = np.flatnonzero(act[d, :, f])
        cand = cand[(cand >= 60) & (cand <= NS - 70)]
        if not len(cand):
            continue
        tt = int(rng.choice(cand))
        e, x60, _fb = entry_exit(g, d * NS + tt, int(f), lag, 60)
        if e < 0 or x60 < 0:
            continue
        ec = float(P2[e, int(f)])
        vals, ok = {}, True
        for H in HORIZONS:
            _, xh, _fb2 = entry_exit(g, e, int(f), 0, H)
            if xh < 0:
                ok = False
                break
            vals[H] = (float(P2[xh, int(f)]) / ec - 1.0) * 100.0 - c["cost"]
        if not ok:
            continue
        for H in HORIZONS:
            out[f"n{H}"].append(vals[H])
    return {k: np.array(v) for k, v in out.items()}


# ─────────────────────────────────────────────── 통계
def boot_ci(x, day, B=3000, seed=7):
    x, day = np.asarray(x, float), np.asarray(day)
    if len(x) < 5:
        return (np.nan, np.nan)
    ud = np.unique(day)
    rng = np.random.default_rng(seed)
    o = np.argsort(day)
    xs, ds = x[o], day[o]
    st = np.searchsorted(ds, ud)
    en = np.searchsorted(ds, ud, side="right")
    means = np.empty(B)
    for b in range(B):
        pick = rng.integers(0, len(ud), len(ud))
        means[b] = np.concatenate([xs[st[p]:en[p]] for p in pick]).mean()
    return (float(np.percentile(means, 2.5)), float(np.percentile(means, 97.5)))


def summ(mkt, R, idx):
    o = {}
    d = R["day"]
    for H in HORIZONS:
        v = R[f"n{H}"][idx]
        dd = d[idx]
        ok = np.isfinite(v)
        x = v[ok]
        e = dict(n=int(ok.sum()))
        if len(x):
            lo, hi = boot_ci(x, dd[ok])
            e.update(mean=round(float(x.mean()), 4), median=round(float(np.median(x)), 4),
                     win=round(float((x > 0).mean()), 4), ci=[round(lo, 4), round(hi, 4)],
                     ex_top3=round(float(np.sort(x)[:-3].mean()), 4) if len(x) > 3 else None,
                     sd=round(float(x.std()), 4))
        o[f"h{H}"] = e
    v = R["raw60"][idx]
    ok = np.isfinite(v)
    m = R["mkt60"][idx]
    o["h60"]["ex_mkt"] = round(float(np.nanmean(v - m)), 4) if len(v) else None
    o["h60"]["gross"] = round(float(np.nanmean(v)), 4) if len(v) else None
    o["h60"]["lead60"] = round(float(np.nanmean(R["lead60"][idx])), 4)
    rel = v - R["lead60"][idx]
    okr = np.isfinite(rel)
    o["h60"]["rel_lead"] = round(float(np.nanmean(rel[okr])), 4) if okr.any() else None
    o["h60"]["mfe"] = round(float(np.nanmean(R["mfe60"][idx])), 4)
    o["h60"]["mae"] = round(float(np.nanmean(R["mae60"][idx])), 4)
    for kk, key in ((1.0, "t1"), (2.0, "t2"), (3.0, "t3")):
        tt = R[key][idx]
        e = o.setdefault(f"hit_{kk:g}", {})
        e["p"] = round(float(np.isfinite(tt).mean()), 4) if len(tt) else None
        e["t_med"] = round(float(np.nanmedian(tt)), 2) if np.isfinite(tt).any() else None
    for tp, sl in TPSL:
        x = R[f"tpsl_{tp}_{sl}"][idx]
        x = x[np.isfinite(x)]
        o[f"tpsl_{tp:g}_{sl:g}"] = dict(n=int(len(x)), mean=round(float(x.mean()), 4) if len(x) else None,
                                       win=round(float((x > 0).mean()), 4) if len(x) else None)
    return o


def run(mkt, lag=5, variant="lag", g=None, F=None, maps=None, ms=None, ev=None, quiet=False):
    c = cfg_for(mkt)
    if g is None:
        g = load(mkt)
    if F is None:
        F = features(g)
    if ms is None:
        ms = liq_set(g, c["liq_top"])
    if maps is None:
        maps = corr_maps(g, F, c, ms)
    if ev is None:
        ev, lm = gen_events(g, F, maps, c, ms, lag=lag, variant=variant)
    R = returns(mkt, g, F, ev, lag=lag)
    P = placebo(mkt, g, F, ev, lag=lag)
    D = g["C"].shape[0]
    days = g["days"]
    odo = list(range(c["warm_days"], D))
    n = len(odo)
    is_end = odo[max(0, int(n * 0.55) - 1)]
    oos_start = odo[min(n - 1, int(n * 0.70))]
    res = dict(market=mkt, lag=lag, variant=variant, n_events=int(len(ev)),
               eval_days=[int(days[odo[0]]), int(days[odo[-1]])], is_end=int(days[int(is_end)]),
               oos_start=int(days[int(oos_start)]), splits={}, placebo={}, by_day={})
    res["splits"]["ALL"] = summ(mkt, R, np.ones(len(ev), bool))
    res["splits"]["IS"] = summ(mkt, R, R["day"] <= is_end)
    res["splits"]["OOS"] = summ(mkt, R, R["day"] >= oos_start)
    slot = np.zeros(len(ev), bool)
    for d in np.unique(R["day"]):
        ii = np.flatnonzero(R["day"] == d)
        slot[ii[np.argsort(-R["gap"][ii])][:20]] = True
    res["splits"]["SLOT20"] = summ(mkt, R, slot)
    res["placebo"] = {f"h{H}": dict(n=int(np.isfinite(P[f'n{H}']).sum()),
                                    mean=round(float(np.nanmean(P[f'n{H}'])), 4) if len(P[f'n{H}']) else None,
                                    win=round(float(np.nanmean(P[f'n{H}'] > 0)), 4) if len(P[f'n{H}']) else None)
                      for H in HORIZONS}
    for d in np.unique(R["day"]):
        v = R["n60"][R["day"] == d]
        res["by_day"][str(int(days[int(d)]))] = dict(n=int(np.isfinite(v).sum()),
                                                    mean=round(float(np.nanmean(v)), 4) if np.isfinite(v).any() else None)
    if not quiet:
        log(f"[{mkt}/{variant}/lag{lag}] 이벤트 {len(ev)} · h60 {res['splits']['ALL']['h60']}")
    return res, R, ev, g, F, maps, ms


if __name__ == "__main__":
    mkt = sys.argv[1] if len(sys.argv) > 1 else "UP"
    lag = int(sys.argv[sys.argv.index("--lag") + 1]) if "--lag" in sys.argv else 5
    var = sys.argv[sys.argv.index("--variant") + 1] if "--variant" in sys.argv else "lag"
    res, *_ = run(mkt, lag=lag, variant=var)
    log(json.dumps(res["splits"], ensure_ascii=False, indent=1, default=str))
