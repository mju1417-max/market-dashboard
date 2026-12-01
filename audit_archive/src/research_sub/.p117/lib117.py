#!/usr/bin/env python3
"""P117 — 공통 평가기: 청산 재생, 시장별 비용, 에피소드 중복 제거, 부트스트랩 CI, FIFO 집행."""
import numpy as np
import sys
sys.path.insert(0, "<WORKSPACE>/research/.p117")
import build117 as B

PRE = "<WORKSPACE>/research/.p117/"
LI = B.LI
COST = {"UP": 0.416, "KR": 0.25, "US": 0.15}       # 왕복 %
COST_LO = {"UP": 0.326, "KR": 0.15, "US": 0.10}
COST_HI = {"UP": 0.506, "KR": 0.40, "US": 0.25}
DEV_END = {"KR": "2026-11-20", "US": "2026-11-19", "UP": "2026-11-27"}  # 이 날짜 미만 = dev


def load(mkt):
    z = np.load(PRE + mkt.lower() + "_ds.npz", allow_pickle=True)
    return z["F"], z["L"], z["sym"], z["day"], z["ts"]


def dates(day):
    import datetime as dt
    u, inv = np.unique(day, return_inverse=True)
    lab = np.array([str(dt.date(1970, 1, 1) + dt.timedelta(days=int(d))) for d in u])
    return lab[inv]


def split(mkt, day):
    d = dates(day)
    dev = d < DEV_END[mkt]
    return dev, ~dev, d


EXITS = ([(f"TP{tp}/SL{sl or '-'}/{h}", ("tp", tp, sl, h)) for tp in (4, 5, 6)
          for sl in (None, 3, 4) for h in (120, 240)]
         + [(f"TRAIL{d}/{h}", ("trail", d, None, h)) for d in (2, 3) for h in (120, 240)])


def gross(L, spec, mask=None):
    """spec=("tp",tp,sl,hold) 또는 ("trail",d,None,hold). gross %(비용 전). 유효하지 않은 행은 NaN."""
    kind = spec[0]
    n = len(L)
    hold = spec[3]
    idx = np.arange(n) if mask is None else np.flatnonzero(mask)
    out = np.full(n, np.nan)
    if kind == "tp":
        tp, sl = spec[1], spec[2]
        ktp = L[idx, LI[f"ktp{tp}"]]
        ksl = L[idx, LI[f"ksl{sl}"]] if sl else np.full(len(idx), 300, np.int16)
        ret_h = L[idx, LI[f"ret{hold}"]] * 100
        tp_hit = (ktp < hold) & (ktp < ksl)
        sl_hit = (ksl < hold) & ~tp_hit
        v = np.where(tp_hit, float(tp), np.where(sl_hit, -float(sl or 0), ret_h))
    else:
        d = spec[1]
        ktr = L[idx, LI[f"ktr{d}"]]
        xtr = L[idx, LI[f"xtr{d}"]] * 100
        ret_h = L[idx, LI[f"ret{hold}"]] * 100
        v = np.where(ktr < hold, xtr, ret_h)
    ok = np.isfinite(v)
    if hold == 240:
        ok &= (L[idx, LI["trunc240"]] < 0.5)
    out[idx[ok]] = v[ok]
    return out


def episode_ids(sym, ts, gap=7200):
    """같은 종목 gap초 이내 판단은 같은 에피소드(중복 베팅)."""
    n = len(sym)
    order = np.lexsort((ts, sym))
    ids = np.empty(n, np.int64)
    cur = -1; ps = -1; pt = -10 ** 18
    for i in order:
        if sym[i] != ps or ts[i] - pt > gap:
            cur += 1
        ids[i] = cur; ps = sym[i]; pt = ts[i]
    return ids


def first_per_ep(ep, mask):
    """mask 안에서 에피소드별 첫 1건."""
    idx = np.flatnonzero(mask)
    if len(idx) == 0:
        return idx
    _, first = np.unique(ep[idx], return_index=True)
    return idx[np.sort(first)]


def boot(vals, groups, Bn=2000, seed=11, lo=2.5, hi=97.5):
    if len(vals) < 8:
        return None, None
    u, inv = np.unique(groups, return_inverse=True)
    if len(u) < 4:
        return None, None
    s = np.bincount(inv, weights=vals); c = np.bincount(inv)
    rng = np.random.default_rng(seed); k = len(u)
    m = np.empty(Bn)
    for b in range(Bn):
        p = rng.integers(0, k, k)
        cc = c[p].sum(); m[b] = s[p].sum() / cc if cc else np.nan
    m = m[np.isfinite(m)]
    return float(np.percentile(m, lo)), float(np.percentile(m, hi))


def summ(net, ep, daylab):
    ok = np.isfinite(net)
    v = net[ok]
    if len(v) == 0:
        return {"n": 0}
    d = dict(n=int(len(v)), mean=round(float(v.mean()), 4), win=round(float((v > 0).mean()), 3),
             median=round(float(np.median(v)), 4), sd=round(float(v.std()), 3))
    lo, hi = boot(v, daylab[ok]); d["ci_day"] = [None if lo is None else round(lo, 4), None if hi is None else round(hi, 4)]
    lo, hi = boot(v, ep[ok]); d["ci_ep"] = [None if lo is None else round(lo, 4), None if hi is None else round(hi, 4)]
    s = np.sort(v)
    if len(s) > 3: d["top3_excl"] = round(float(s[:-3].mean()), 4)
    if len(s) > 5: d["top5_excl"] = round(float(s[:-5].mean()), 4)
    ud = np.unique(daylab[ok])
    dm = np.array([v[daylab[ok] == u].mean() for u in ud])
    d["n_days"] = int(len(ud)); d["pos_days"] = int((dm > 0).sum())
    d["day_means"] = {str(u): round(float(x), 3) for u, x in zip(ud, dm)}
    if len(ud) > 5:
        drop = ud[np.argsort(-dm)[:5]]
        keep = ~np.isin(daylab[ok], drop)
        if keep.sum() > 0:
            d["top5day_excl"] = round(float(v[keep].mean()), 4)
    return d


def fifo(idx_sorted, ts, sym, hold_min=120, slots=3, per_day=10, cooldown=1800, daylab=None):
    """시간순 후보를 3슬롯 FIFO로 집행. 반환: 집행된 인덱스."""
    pick = []
    busy = []  # 슬롯 만료 시각
    last = {}
    cnt = {}
    for i in idx_sorted:
        t = ts[i]; d = daylab[i]
        if cnt.get(d, 0) >= per_day:
            continue
        busy = [b for b in busy if b > t]
        if len(busy) >= slots:
            continue
        k = sym[i]
        if t - last.get(k, -10 ** 9) < cooldown:
            continue
        pick.append(i); busy.append(t + hold_min * 60); last[k] = t
        cnt[d] = cnt.get(d, 0) + 1
    return np.array(pick, dtype=np.int64)


def evaluate(mkt, L, mask, spec, ep, daylab, ts, sym, cost=None):
    """신호 mask에 대해: 에피소드 중복 제거 → 순수익 지표 + FIFO 집행."""
    c = COST[mkt] if cost is None else cost
    g = gross(L, spec, mask)
    net = g - c
    m = mask & np.isfinite(net)
    e1 = first_per_ep(ep, m)
    res = {"exit": spec, "cost": c}
    res["sig_all"] = summ(net[m], ep[m], daylab[m])
    res["ep"] = summ(net[e1], ep[e1], daylab[e1])
    res["ep_lo_cost"] = round(res["ep"]["mean"] + (c - COST_LO[mkt]), 4) if res["ep"].get("n") else None
    res["ep_hi_cost"] = round(res["ep"]["mean"] - (COST_HI[mkt] - c), 4) if res["ep"].get("n") else None
    # FIFO
    order = e1[np.argsort(ts[e1], kind="stable")]
    pick = fifo(order, ts, sym, hold_min=spec[3], daylab=daylab)
    res["fifo"] = summ(net[pick], ep[pick], daylab[pick])
    res["fifo"]["n_cand"] = int(len(e1))
    return res
