#!/usr/bin/env python3
"""P120 공용 라이브러리 — 3시장 장기 일봉·1시간봉 MLP(신경망)·HGB(트리) 스윙 발굴.

원칙
 - 특징은 P118(일봉·34개)·P119(1h·34개)의 인과 특징을 그대로 재사용한다(미래참조 없음, 불변성 PASS 이력).
 - 학습 구간(전반 65%)에서만 스케일러·모델·상위 p% 임계값을 고정한다. OOS(후반 35%)는 1회만 평가.
 - 진입은 신호 다음 봉 시가, 청산은 목표가/만기. 손익은 왕복 비용 차감 후.
 - 체결 필터(보수적): 다음 시가 갭 +5% 초과·진입봉 가격고정(시=고=저)·진입봉 거래량 20% 미만·신호봉 +25% 이상 제외.
"""
import json
import sqlite3
import sys

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research/.p118")
sys.path.insert(0, "<WORKSPACE>/research/.p119")
import lib118 as L18  # noqa: E402
import lib119 as L19  # noqa: E402

BASE = "<WORKSPACE>/research/.p120/"
D18 = "<WORKSPACE>/research/.p118/"
D19 = "<WORKSPACE>/research/.p119/"
COST = {"UP": 0.0045, "KR": 0.0025, "US": 0.0015}
DS_HORIZONS = {"daily": [3, 5, 10], "hourly": [24, 48, 72]}
DESIGNS = {"daily": [(3, 0.05), (5, 0.05), (10, 0.05), (10, 0.10)],
           "hourly": [(24, 0.05), (48, 0.05), (72, 0.05), (72, 0.10)]}
# 학습 라벨(분류=목표 도달, 회귀=해당 설계 수익)의 기준 설계
LABEL = {"daily": (10, 0.05), "hourly": (72, 0.10)}
FEATS18 = list(L18.FEATS)
FEATS19 = list(L19.FEATS)
MAXGAP = 0.05
MAXBAR = 0.25


# ---------------------------------------------------------------- load
def load_daily(mk):
    z = np.load(D18 + f"feat_{mk}.npz", allow_pickle=True)
    d = {k: z[k] for k in ("F", "E", "HI", "LO", "CL", "OP", "day", "sym",
                           "o", "h", "l", "c")}
    d["names"] = z["names"]
    d["feats"] = FEATS18
    return d


def load_hourly(mk):
    z = np.load(D19 + f"feat_{mk}.npz", allow_pickle=True)
    d = {k: z[k] for k in ("F", "ts", "sym", "day", "entry", "mfe", "mae", "term",
                           "valid", "close", "high", "low", "open", "value")}
    d["names"] = z["names"]
    d["feats"] = FEATS19
    d["o"], d["h"], d["l"], d["c"] = d["open"], d["high"], d["low"], d["close"]
    return d


def hourly_volume(mk):
    """체결 필터용 거래량(봉 수). L19.load 와 같은 정렬(symbol, ts)로 뽑는다."""
    con = sqlite3.connect(f"file:{L19.DB}?mode=ro", uri=True)
    rows = con.execute("select volume from bars where market=? and interval='1h' "
                       "order by symbol, ts", (mk,)).fetchall()
    con.close()
    return np.array([r[0] if r[0] is not None else 0.0 for r in rows], np.float64)


# ---------------------------------------------------------------- split
def split_daily(day, frac=0.65, embargo=15):
    ud = np.unique(day)
    split = int(ud[int(len(ud) * frac)])
    mid = int(ud[int(len(ud) * frac / 2)])
    dev = day <= split - embargo
    return dict(dev=dev, dev1=dev & (day <= mid), dev2=dev & (day > mid),
                oos=day >= split, split=int(split), mid=int(mid),
                dev_span=[int(ud.min()), split - embargo], oos_span=[split, int(ud.max())])


def split_hourly(ts, frac=0.65, embargo_h=72):
    t0, t1 = int(ts.min()), int(ts.max())
    cut = int(t0 + frac * (t1 - t0))
    dev = ts < cut - embargo_h * 3600
    oos = ts >= cut
    dm = ts[dev]
    mid = int(dm.min() + 0.5 * (dm.max() - dm.min()))
    return dict(dev=dev, dev1=dev & (ts < mid), dev2=dev & (ts >= mid), oos=oos,
                cut=cut, mid=mid, dev_span=[int(dm.min()), int(dm.max())], oos_span=[cut, t1])


def split(ds, d):
    return split_daily(d["day"]) if ds == "daily" else split_hourly(d["ts"])


# ---------------------------------------------------------------- target
def payoff_daily(d, H, TP):
    E, HI, CL = d["E"], d["HI"], d["CL"]
    with np.errstate(invalid="ignore"):
        mfe = np.nanmax(HI[:, :H], axis=1) / E - 1
        term = CL[:, H - 1] / E - 1
    hit = np.isfinite(mfe) & (mfe >= TP)
    pay = np.where(hit, TP, term)
    ok = np.isfinite(pay) & np.isfinite(E) & (E > 0)
    return pay, hit, ok, mfe, term


def payoff_hourly(d, H, TP):
    j = L19.HORIZONS.index(H)
    mfe = d["mfe"][:, j].astype(np.float64)
    term = d["term"][:, j].astype(np.float64)
    hit = np.isfinite(mfe) & (mfe >= TP)
    pay = np.where(hit, TP, term)
    ok = np.isfinite(pay) & np.isfinite(d["entry"]) & (d["entry"] > 0)
    return pay, hit, ok, mfe, term


def payoff(ds, d, H, TP):
    return payoff_daily(d, H, TP) if ds == "daily" else payoff_hourly(d, H, TP)


def demean_by_day(x, ok, day):
    """같은 날 횡단면 평균을 뺀 알파 타깃. (미래 정보는 타깃 정의에만 쓰이고 특징에는 없다.)"""
    ud, inv = np.unique(day[ok], return_inverse=True)
    s = np.bincount(inv, weights=x[ok])
    c = np.bincount(inv)
    mean = s / np.maximum(c, 1)
    out = x.copy()
    out[ok] = x[ok] - mean[inv]
    return out


# ---------------------------------------------------------------- fill filters
def fill_ok_daily(d, ok):
    E, OP, HI, LO, CL, c = d["E"], d["OP"], d["HI"], d["LO"], d["CL"], d["c"]
    with np.errstate(invalid="ignore", divide="ignore"):
        gap = E / c - 1
        lock = (OP[:, 0] == HI[:, 0]) & (HI[:, 0] == LO[:, 0])
        entry_move = CL[:, 0] / OP[:, 0] - 1
    return ok & np.isfinite(gap) & (gap <= MAXGAP) & ~lock & (entry_move < MAXBAR)


def fill_ok_hourly(d, v, ok):
    o, h, l, c, sym = d["o"], d["h"], d["l"], d["c"], d["sym"]
    n = len(c)
    nxt = np.minimum(np.arange(n) + 1, n - 1)
    with np.errstate(invalid="ignore", divide="ignore"):
        same = (np.arange(n) + 1 < n) & (sym[nxt] == sym)
        gap = o[nxt] / c - 1
        lock = (o[nxt] == h[nxt]) & (h[nxt] == l[nxt])
        vshort = v[nxt] < 0.2 * v
        move = c / o - 1
    return ok & same & np.isfinite(gap) & (gap <= MAXGAP) & ~lock & ~vshort & (v[nxt] > 0) & (move < MAXBAR)


# ---------------------------------------------------------------- thinning
def thin_daily(mask, exit_k, sym, day):
    """같은 종목 보유 중 중복 진입 제거(에피소드)."""
    idx = np.flatnonzero(mask)
    out = np.zeros(len(mask), bool)
    free = {}
    n = len(day)
    for i in idx:
        s = sym[i]
        if day[i] < free.get(s, -1):
            continue
        out[i] = True
        k = int(exit_k[i]) if np.isfinite(exit_k[i]) else 1
        j = i + max(k, 1)
        free[s] = day[j] if (j < n and sym[j] == s) else day[i]
    return out


def episodes(idx, sym, ts, H):
    keep = []
    for s in np.unique(sym[idx]):
        ii = idx[sym[idx] == s]
        ii = ii[np.argsort(ts[ii])]
        last = -10 ** 18
        for i in ii:
            if ts[i] - last >= H * 3600:
                keep.append(i)
                last = ts[i]
    return np.array(sorted(keep), np.int64)


# ---------------------------------------------------------------- stats
def boot_ci(x, days, n_boot=2000, seed=7):
    x = np.asarray(x, float)
    ok = ~np.isnan(x)
    x, days = x[ok], np.asarray(days)[ok]
    if len(x) < 5:
        return (np.nan, np.nan, np.nan)
    uniq, inv = np.unique(days, return_inverse=True)
    sums = np.zeros(len(uniq))
    cnts = np.zeros(len(uniq))
    np.add.at(sums, inv, x)
    np.add.at(cnts, inv, 1)
    rng = np.random.default_rng(seed)
    m = len(uniq)
    means = np.empty(n_boot)
    for b in range(n_boot):
        s = rng.integers(0, m, m)
        c = cnts[s].sum()
        means[b] = sums[s].sum() / c if c else np.nan
    lo, hi = np.nanpercentile(means, [2.5, 97.5])
    return (float(np.mean(x)), float(lo), float(hi))


def summ(net, days, hit=None, top_k=5):
    net = np.asarray(net, float)
    ok = ~np.isnan(net)
    net, days = net[ok], np.asarray(days)[ok]
    hit = np.asarray(hit)[ok] if hit is not None else None
    if len(net) == 0:
        return dict(n=0)
    mean, lo, hi = boot_ci(net, days)
    uniq, inv = np.unique(days, return_inverse=True)
    contrib = np.zeros(len(uniq))
    np.add.at(contrib, inv, net)
    drop = set(np.argsort(contrib)[-top_k:].tolist()) if len(uniq) > top_k else set()
    keep = ~np.isin(inv, list(drop))
    ex5 = float(np.mean(net[keep])) if keep.sum() else None
    gains = net[net > 0].sum()
    losses = -net[net < 0].sum()
    return dict(n=int(len(net)), mean=float(mean), ci_lo=lo, ci_hi=hi,
                win_rate=float((net > 0).mean()),
                hit_rate=float(hit.mean()) if hit is not None else None,
                median=float(np.median(net)), sum=float(net.sum()),
                mean_ex_top5=ex5, pf=float(gains / losses) if losses > 0 else None,
                days=int(len(uniq)), per_day=float(len(net) / max(len(uniq), 1)),
                avg_win=float(net[net > 0].mean()) if (net > 0).any() else None,
                avg_loss=float(net[net < 0].mean()) if (net < 0).any() else None,
                p05=float(np.percentile(net, 5)), worst=float(net.min()),
                best=float(net.max()))


def portfolio5(entry_day, exit_day, net, liq, slots=5, days=None):
    """5슬롯 FIFO: 각 20% 배분. 청산일 실현 → 그날 빈 슬롯에 거래대금 상위부터 진입."""
    if days is None:
        days = np.unique(np.r_[entry_day, exit_day])
    order = np.argsort(entry_day, kind="stable")
    by_day = {}
    for i in order:
        by_day.setdefault(int(entry_day[i]), []).append(i)
    open_pos = []          # (exit_day, idx)
    equity = 1.0
    peak = 1.0
    mdd = 0.0
    taken = 0
    for d in days:
        realized = 0.0
        keep = []
        for (exd, i) in open_pos:
            if exd <= d:
                realized += net[i] / slots
            else:
                keep.append((exd, i))
        open_pos = keep
        if realized:
            equity *= (1 + realized)
            peak = max(peak, equity)
            mdd = min(mdd, equity / peak - 1)
        free = slots - len(open_pos)
        cands = by_day.get(int(d), [])
        if free > 0 and cands:
            cands = sorted(cands, key=lambda i: -liq[i])[:free]
            for i in cands:
                open_pos.append((int(exit_day[i]), i))
                taken += 1
    # 마지막 미청산분 정산
    rest = sum(net[i] / slots for (_, i) in open_pos)
    if rest:
        equity *= (1 + rest)
        peak = max(peak, equity)
        mdd = min(mdd, equity / peak - 1)
    return dict(trades=int(taken), ret=float(equity - 1), mdd=float(mdd), slots=slots)


def quarterly(net, days):
    q = (np.asarray(days) - 719163) // 90  # 1970-01-01 기준 90일 블록
    out = {}
    for u in np.unique(q):
        x = net[q == u]
        x = x[~np.isnan(x)]
        if len(x):
            out[str(int(u))] = dict(n=int(len(x)), mean=float(x.mean()),
                                    win=float((x > 0).mean()),
                                    start=str(np.datetime64(int(719163 + u * 90), "D")))
    return out


def rule_mask(F, conds, feats):
    """conds: [(feature, op, th), ...]"""
    idx = {f: i for i, f in enumerate(feats)}
    m = np.ones(len(F), bool)
    for f, op, th in conds:
        col = F[:, idx[f]]
        m &= np.isfinite(col) & ((col <= th) if op == "<=" else (col >= th))
    return m
