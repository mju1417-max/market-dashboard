#!/usr/bin/env python3
"""P118 공용 라이브러리 — 일봉 특징·전방 결과·검정 도구.

원칙
 - 모든 특징은 t일 종가까지의 정보만 사용 (미래참조 금지).
 - 진입은 t+1일 시가, 청산은 목표가/손절가/보유 H일 종가.
 - 손익은 왕복 비용 차감 후.
"""
import os
import sqlite3
import numpy as np

BASE = "<WORKSPACE>/research/.p118/"
DB = BASE + "daily_bars.db"
COST = {"UP": 0.0045, "KR": 0.0025, "US": 0.0015}
COST_SENS = {"UP": [0.0035, 0.0045, 0.005], "KR": [0.0025], "US": [0.0015]}
HORIZONS = [2, 3, 5, 7, 10]
TPS = [0.03, 0.05, 0.10, 0.15]
SLS = [None, 0.04, 0.07]

FEATS = [
    "r1", "r3", "r5", "r10", "r20", "r60",
    "vol5", "vol20", "vol60", "sq_v5_20", "atr14",
    "rng20", "rng5_20",
    "hh60", "hh252",
    "c_ma20", "c_ma60", "ma20_ma60", "c_ma120",
    "vratio5", "vratio20",
    "pos20", "pos60", "up10", "dd60", "dd252",
    "rs20", "rs5", "liq20", "gap1", "body",
    "idx_ma60", "idx_ma20_60", "idx_r20",
]
NF = len(FEATS)


def _fit_nan(a):
    """선두 단일 NaN(수익률 첫 행 등)만 0으로 채운다. 결측 봉 자체는 건드리지 않는다."""
    a = np.asarray(a, float).copy()
    bad = np.isnan(a)
    if bad.any():
        first_good = np.argmax(~bad)
        a[:first_good] = 0.0
    return a


def _roll_mean(a, n):
    a = _fit_nan(a)
    ok = ~np.isnan(a)
    x = np.where(ok, a, 0.0)
    out = np.full(len(a), np.nan, np.float64)
    if len(a) < n:
        return out
    cs = np.concatenate([[0.0], np.cumsum(x)])
    cc = np.concatenate([[0.0], np.cumsum(ok.astype(float))])
    s = cs[n:] - cs[:-n]
    k = cc[n:] - cc[:-n]
    out[n - 1:] = np.where(k >= max(2, n // 2), s / np.maximum(k, 1), np.nan)
    return out


def _roll_std(a, n):
    a = _fit_nan(a)
    ok = ~np.isnan(a)
    x = np.where(ok, a, 0.0)
    out = np.full(len(a), np.nan, np.float64)
    if len(a) < n:
        return out
    cs = np.concatenate([[0.0], np.cumsum(x)])
    cs2 = np.concatenate([[0.0], np.cumsum(x * x)])
    cc = np.concatenate([[0.0], np.cumsum(ok.astype(float))])
    s = cs[n:] - cs[:-n]
    s2 = cs2[n:] - cs2[:-n]
    k = cc[n:] - cc[:-n]
    kk = np.maximum(k, 1)
    mean = s / kk
    var = s2 / kk - mean * mean
    out[n - 1:] = np.where(k >= max(3, n // 2), np.sqrt(np.maximum(var, 0)), np.nan)
    return out


def _roll_max(a, n):
    out = np.full(len(a), np.nan)
    if len(a) < n:
        return out
    out[n - 1:] = np.max(np.lib.stride_tricks.sliding_window_view(a, n), axis=1)
    return out


def _roll_min(a, n):
    out = np.full(len(a), np.nan)
    if len(a) < n:
        return out
    out[n - 1:] = np.min(np.lib.stride_tricks.sliding_window_view(a, n), axis=1)
    return out


def load_bars(market, con=None):
    own = con is None
    if own:
        con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    rows = con.execute("select symbol,date,open,high,low,close,volume,value from bars where market=? "
                       "order by symbol,date", (market,)).fetchall()
    if own:
        con.close()
    if not rows:
        raise SystemExit(f"no bars for {market}")
    names = []
    symidx = np.empty(len(rows), np.int32)
    j = -1
    prev = None
    for i, r in enumerate(rows):
        if r[0] != prev:
            names.append(r[0]); j += 1; prev = r[0]
        symidx[i] = j
    day = np.array([int(np.datetime64(r[1], "D").astype(np.int64)) for r in rows], np.int32)
    o = np.array([r[2] for r in rows], np.float64)
    h = np.array([r[3] for r in rows], np.float64)
    l = np.array([r[4] for r in rows], np.float64)
    c = np.array([r[5] for r in rows], np.float64)
    v = np.array([r[6] for r in rows], np.float64)
    val = np.array([r[7] if r[7] is not None else r[5] * r[6] for r in rows], np.float64)
    return dict(sym=symidx, names=np.array(names), day=day, o=o, h=h, l=l, c=c, v=v, val=val)


def index_series(con, ticker):
    rows = con.execute("select date,close from bars where market='REF' and symbol=? order by date", (ticker,)).fetchall()
    return {r[0]: r[1] for r in rows}


def build_features(market, idx_ticker=None, idx_map=None):
    """특징 행렬 F(전체행×NF)와 전방 결과용 배열을 만든다. 데이터는 전부 t일까지."""
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    d = load_bars(market, con)
    idxmap = idx_map if idx_map is not None else (index_series(con, idx_ticker) if idx_ticker else {})
    con.close()
    return compute_features(d, idxmap)


def compute_features(d, idxmap):
    daystr = {}
    n = len(d["c"])
    F = np.full((n, NF), np.nan, np.float32)
    E = np.full(n, np.nan)          # t+1 시가
    HI = np.full((n, 10), np.nan)   # t+k 고가
    LO = np.full((n, 10), np.nan)
    CL = np.full((n, 10), np.nan)
    OP = np.full((n, 10), np.nan)
    sym, day, o, h, l, c, v, val = d["sym"], d["day"], d["o"], d["h"], d["l"], d["c"], d["v"], d["val"]
    starts = np.flatnonzero(np.r_[True, sym[1:] != sym[:-1]])
    ends = np.r_[starts[1:], n]
    for a, b in zip(starts, ends):
        m = b - a
        if m < 40:
            continue
        oo, hh, ll, cc, vv, vv2 = o[a:b], h[a:b], l[a:b], c[a:b], v[a:b], val[a:b]
        r1 = np.full(m, np.nan); r1[1:] = cc[1:] / cc[:-1] - 1
        r1[0] = 0.0
        F[a:b, 0] = r1
        for k, col in [(3, 1), (5, 2), (10, 3), (20, 4), (60, 5)]:
            x = np.full(m, np.nan); x[k:] = cc[k:] / cc[:-k] - 1
            F[a:b, col] = x
        vol5, vol20, vol60 = _roll_std(r1, 5), _roll_std(r1, 20), _roll_std(r1, 60)
        F[a:b, 6] = vol5; F[a:b, 7] = vol20; F[a:b, 8] = vol60
        with np.errstate(divide="ignore", invalid="ignore"):
            F[a:b, 9] = vol5 / vol20
        tr = np.full(m, np.nan)
        tr[1:] = np.maximum(hh[1:] - ll[1:], np.maximum(np.abs(hh[1:] - cc[:-1]), np.abs(ll[1:] - cc[:-1])))
        tr[0] = hh[0] - ll[0]
        F[a:b, 10] = _roll_mean(tr, 14) / cc
        rmax20, rmin20 = _roll_max(hh, 20), _roll_min(ll, 20)
        rng20 = (rmax20 - rmin20) / cc
        rmax5, rmin5 = _roll_max(hh, 5), _roll_min(ll, 5)
        F[a:b, 11] = rng20
        with np.errstate(divide="ignore", invalid="ignore"):
            F[a:b, 12] = (rmax5 - rmin5) / cc / rng20
        with np.errstate(divide="ignore", invalid="ignore"):
            F[a:b, 13] = cc / _roll_max(hh, 60) - 1
            F[a:b, 14] = cc / _roll_max(hh, 252) - 1
        ma20, ma60, ma120 = _roll_mean(cc, 20), _roll_mean(cc, 60), _roll_mean(cc, 120)
        with np.errstate(divide="ignore", invalid="ignore"):
            F[a:b, 15] = cc / ma20 - 1
            F[a:b, 16] = cc / ma60 - 1
            F[a:b, 17] = ma20 / ma60 - 1
            F[a:b, 18] = cc / ma120 - 1
        vm5, vm20, vm60 = _roll_mean(vv, 5), _roll_mean(vv, 20), _roll_mean(vv, 60)
        with np.errstate(divide="ignore", invalid="ignore"):
            F[a:b, 19] = vm5 / vm20
            F[a:b, 20] = vm20 / vm60
        with np.errstate(divide="ignore", invalid="ignore"):
            F[a:b, 21] = (cc - rmin20) / (rmax20 - rmin20)
            rmax60, rmin60 = _roll_max(hh, 60), _roll_min(ll, 60)
            F[a:b, 22] = (cc - rmin60) / (rmax60 - rmin60)
        up = (r1 > 0).astype(np.float64); up[0] = 0.0
        F[a:b, 23] = _roll_mean(up, 10)
        with np.errstate(divide="ignore", invalid="ignore"):
            F[a:b, 24] = cc / _roll_max(cc, 60) - 1
            F[a:b, 25] = cc / _roll_max(cc, 252) - 1
        # 상대강도
        if idxmap:
            ds = [str(np.datetime64(int(x), "D")) for x in day[a:b]]
            iv = np.array([idxmap.get(x, np.nan) for x in ds], np.float64)
            # 지수 휴장일 NaN은 직전값 유지
            last = np.nan
            for i in range(m):
                if np.isnan(iv[i]):
                    iv[i] = last
                else:
                    last = iv[i]
            ir = np.full(m, np.nan)
            ir[20:] = iv[20:] / iv[:-20] - 1
            ir5 = np.full(m, np.nan)
            ir5[5:] = iv[5:] / iv[:-5] - 1
            F[a:b, 26] = F[a:b, 4] - ir
            F[a:b, 27] = F[a:b, 2] - ir5
        F[a:b, 28] = np.log10(_roll_mean(vv2, 20) + 1)
        g = np.full(m, np.nan); g[1:] = oo[1:] / cc[:-1] - 1
        F[a:b, 29] = g
        with np.errstate(divide="ignore", invalid="ignore"):
            F[a:b, 30] = (cc - oo) / np.maximum(hh - ll, 1e-12)
        # 전방 결과
        if m >= 2:
            E[a:b - 1] = oo[1:]
        for k in range(1, 11):
            if m > k:
                HI[a:b - k, k - 1] = hh[k:]
                LO[a:b - k, k - 1] = ll[k:]
                CL[a:b - k, k - 1] = cc[k:]
                OP[a:b - k, k - 1] = oo[k:]
    # 시장(지수) 국면 특징 — 모든 행에 동일 적용
    if idxmap:
        uds = np.unique(day)
        ic = np.array([idxmap.get(str(np.datetime64(int(x), "D")), np.nan) for x in uds], np.float64)
        good = ~np.isnan(ic)
        if good.sum() > 80:
            icf = ic.copy()
            lastv = np.nan
            for i in range(len(icf)):
                if np.isnan(icf[i]):
                    icf[i] = lastv
                else:
                    lastv = icf[i]
            ma20 = np.full(len(icf), np.nan); ma60 = np.full(len(icf), np.nan)
            for i in range(len(icf)):
                if i >= 19:
                    ma20[i] = icf[i - 19:i + 1].mean()
                if i >= 59:
                    ma60[i] = icf[i - 59:i + 1].mean()
            with np.errstate(divide="ignore", invalid="ignore"):
                f60 = icf / ma60 - 1
                f2060 = ma20 / ma60 - 1
            r20 = np.full(len(icf), np.nan); r20[20:] = icf[20:] / icf[:-20] - 1
            di = {int(x): i for i, x in enumerate(uds)}
            pos = np.array([di[int(x)] for x in day], np.int64)
            F[:, 31] = f60[pos]; F[:, 32] = f2060[pos]; F[:, 33] = r20[pos]
    return dict(F=F, E=E, HI=HI, LO=LO, CL=CL, OP=OP, day=day, sym=sym, names=d["names"],
                o=o, h=h, l=l, c=c, close=c)


def outcomes(E, HI, LO, CL, OP, H, TP, SL):
    """진입가 E, 보유 H일, 목표 TP, 손절 SL(없으면 None).
    반환 gross(비용 전)와 exit_day(1..H, 미청산=H)."""
    n = len(E)
    tgt = E * (1 + TP)
    slp = E * (1 - SL) if SL is not None else None
    exit_px = np.full(n, np.nan)
    exit_k = np.zeros(n, np.int16)
    done = np.zeros(n, bool)
    for k in range(H):
        ok = ~done
        hi, lo, cl, op = HI[:, k], LO[:, k], CL[:, k], OP[:, k]
        if slp is not None:
            hs = ok & (lo <= slp) & ~np.isnan(lo)
            # 갭 하락이면 시가 체결
            fill = np.where((op < slp) & ~np.isnan(op), op, slp)
            exit_px[hs] = fill[hs]; exit_k[hs] = k + 1; done |= hs
        ht = ok & ~done & (hi >= tgt) & ~np.isnan(hi)
        fill = np.where((op > tgt) & ~np.isnan(op), op, tgt)
        exit_px[ht] = fill[ht]; exit_k[ht] = k + 1; done |= ht
    last = ~done & ~np.isnan(CL[:, H - 1])
    exit_px[last] = CL[last, H - 1]; exit_k[last] = H
    valid = ~np.isnan(exit_px) & ~np.isnan(E) & (E > 0)
    gross = np.where(valid, exit_px / np.where(E > 0, E, np.nan) - 1, np.nan)
    hit = valid & (HI[:, :H].max(axis=1) >= tgt)
    return gross, exit_k, valid, hit


def boot_ci(x, days, n_boot=2000, seed=7):
    """일 단위 블록 부트스트랩 (같은 날 진입 다건 상관 반영)."""
    x = np.asarray(x, float)
    if len(x) < 5:
        return (np.nan, np.nan, np.nan)
    uniq, inv = np.unique(days, return_inverse=True)
    sums = np.zeros(len(uniq)); cnts = np.zeros(len(uniq))
    np.add.at(sums, inv, x); np.add.at(cnts, inv, 1)
    rng = np.random.default_rng(seed)
    m = len(uniq)
    means = np.empty(n_boot)
    for b in range(n_boot):
        s = rng.integers(0, m, m)
        c = cnts[s].sum()
        means[b] = sums[s].sum() / c if c else np.nan
    lo, hi = np.nanpercentile(means, [2.5, 97.5])
    return (float(np.mean(x)), float(lo), float(hi))


def summarize(net, gross, hit, days, top_k=5):
    net = np.asarray(net, float)
    ok = ~np.isnan(net)
    net, gross, hit, days = net[ok], gross[ok], hit[ok], days[ok]
    if len(net) == 0:
        return dict(n=0)
    mean, lo, hi = boot_ci(net, days)
    # 상위 5일 제외 내성 — 기여 상위 5개 진입일 제거
    uniq, inv = np.unique(days, return_inverse=True)
    contrib = np.zeros(len(uniq))
    np.add.at(contrib, inv, net)
    drop = set(np.argsort(contrib)[-top_k:].tolist())
    keep = ~np.isin(inv, list(drop))
    ex5 = float(np.mean(net[keep])) if keep.sum() else np.nan
    gains = net[net > 0].sum(); losses = -net[net < 0].sum()
    return dict(n=int(len(net)), win_rate=float((net > 0).mean()), mean=mean, ci_lo=lo, ci_hi=hi,
                median=float(np.median(net)), sum_net=float(net.sum()),
                mean_ex_top5=ex5, hit_rate=float(hit.mean()), gross_mean=float(np.mean(gross)),
                pf=float(gains / losses) if losses > 0 else np.inf,
                days=int(len(uniq)), trades_per_day=float(len(net) / max(len(uniq), 1)))
