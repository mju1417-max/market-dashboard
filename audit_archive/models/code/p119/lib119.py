#!/usr/bin/env python3
"""P119 공용 라이브러리 — 장기 1h/4h/15m 봉의 데이·스윙(6~72시간) 역추출.

원칙
 - 특징은 t봉 종가까지의 정보만 사용(당일 일봉 마감값은 쓰지 않고 '전일까지'의 일봉 문맥만 사용).
 - 진입은 t+1봉 시가. 청산은 목표가/손절가/보유 H시간 마감(마지막 봉 종가).
 - 보유 지평 H는 벽시계 시간(6/12/24/48/72h)이고, 청산은 그 시간 안의 봉에서만 일어난다.
 - 손익은 왕복 비용 차감 후.
"""
import sqlite3

import numpy as np

BASE = "<WORKSPACE>/research/.p119/"
DB = BASE + "bars.db"
COST = {"UP": 0.0045, "KR": 0.0025, "US": 0.0015}
MIN_PX = {"UP": 10.0, "KR": 1000.0, "US": 1.0}
HORIZONS = [6, 12, 24, 48, 72]
TPS = [3, 5, 8, 10]
SLS = [None, 3, 5]
IDX_TICKER = {"UP": "KRW-BTC", "KR": "^KS11", "US": "^GSPC"}

# 시장 국면 — 열 번호(위치)는 **바꾸지 않는다**(저장된 .npz·피처 행렬·기존 보고가 위치 기반이다).
# 2026-12-13 수리: 31·32번 이름이 뒤바뀌어 있던 것을 바로잡았다(계산식은 원래대로, 이름만 정정).
#   31번 = 지수 / 지수 360봉(≈60거래일) 단순평균 − 1   → `idx_ma60`
#   32번 = 지수 / 지수 480봉(≈20거래일) 고점 − 1      → `idx_dd20`
# 수리 전에는 이름과 식이 뒤바뀌어(FI["idx_dd20"] 이 31번, FI["idx_ma60"] 이 32번) 
# 이름으로 찾는 코드가 다른 식을 읽었다. 과거에 그 이름으로 저장된 규칙 문자열(예:
# US_INDEXDD_PULL "idx_dd20<=-0.051402")은 31번 열로 채점되었으므로, 그 재현은
# 아래 `LEGACY_FI`/`fi(..., frozen=True)` 로 한다.
FEATS = [
    # 모멘텀(봉 오프셋 = 거래시간)
    "r1", "r3", "r6", "r12", "r24", "r72",
    # 변동성·레인지
    "vol24", "atr24", "rng24", "vr6_24", "vr24_120",
    # 위치
    "hh24", "hh120", "c_ma24", "c_ma120", "ma24_120", "pos24", "upfrac24",
    # 일봉 문맥(전일까지)
    "d_ret1", "d_ret5", "d_ret20", "d_gap", "d_dd20", "d_hh60", "d_rs5", "d_liq20", "d_sq5_20", "d_up10",
    # 시장 국면
    "idx_r24", "idx_r120", "idx_ma20_60", "idx_ma60", "idx_dd20",
    # 시간대
    "tod",
]
NF = len(FEATS)
FI = {k: i for i, k in enumerate(FEATS)}
# 2026-12-13 수리 전 열 번호 — 그때 저장된 규칙 문자열·성적표를 **그대로 재현**할 때만 쓴다.
LEGACY_FI = {"idx_dd20": 31}   # 수리 전 idx_dd20 은 idx_ma60 식(지수/60봉 평균−1) 열이었다


def fi(name, frozen=False):
    """특징 이름 → 열 번호. `frozen=True` 면 2026-12-13 수리 전 저장 규칙의 열 번호."""
    if frozen and name in LEGACY_FI:
        return LEGACY_FI[name]
    return FI[name]


def _fit(a):
    a = np.asarray(a, float).copy()
    return a


def rmean(a, n):
    ok = ~np.isnan(a)
    x = np.where(ok, a, 0.0)
    out = np.full(len(a), np.nan)
    if len(a) < n:
        return out
    cs = np.concatenate([[0.0], np.cumsum(x)])
    cc = np.concatenate([[0.0], np.cumsum(ok.astype(float))])
    s = cs[n:] - cs[:-n]
    k = cc[n:] - cc[:-n]
    out[n - 1:] = np.where(k >= max(2, n // 2), s / np.maximum(k, 1), np.nan)
    return out


def rstd(a, n):
    ok = ~np.isnan(a)
    x = np.where(ok, a, 0.0)
    out = np.full(len(a), np.nan)
    if len(a) < n:
        return out
    cs = np.concatenate([[0.0], np.cumsum(x)])
    cs2 = np.concatenate([[0.0], np.cumsum(x * x)])
    cc = np.concatenate([[0.0], np.cumsum(ok.astype(float))])
    s = cs[n:] - cs[:-n]
    s2 = cs2[n:] - cs2[:-n]
    k = np.maximum(cc[n:] - cc[:-n], 1)
    mean = s / k
    var = s2 / k - mean * mean
    out[n - 1:] = np.where(k >= max(3, n // 2), np.sqrt(np.maximum(var, 0)), np.nan)
    return out


def rmax(a, n):
    out = np.full(len(a), np.nan)
    if len(a) < n:
        return out
    out[n - 1:] = np.max(np.lib.stride_tricks.sliding_window_view(a, n), axis=1)
    return out


def rmin(a, n):
    out = np.full(len(a), np.nan)
    if len(a) < n:
        return out
    out[n - 1:] = np.min(np.lib.stride_tricks.sliding_window_view(a, n), axis=1)
    return out


# ------------------------------------------------------------------ load
def load(market, interval="1h", con=None, symbols=None):
    own = con is None
    if own:
        con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    q = ("select symbol, ts, open, high, low, close, volume, value from bars "
         "where market=? and interval=? ")
    args = [market, interval]
    if symbols:
        q += "and symbol in (%s) " % ",".join("?" * len(symbols))
        args += list(symbols)
    q += "order by symbol, ts"
    rows = con.execute(q, args).fetchall()
    if own:
        con.close()
    if not rows:
        raise SystemExit(f"no bars {market} {interval}")
    names, symidx = [], np.empty(len(rows), np.int32)
    prev, j = None, -1
    for i, r in enumerate(rows):
        if r[0] != prev:
            names.append(r[0]); j += 1; prev = r[0]
        symidx[i] = j
    ts = np.array([r[1] for r in rows], np.int64)
    o = np.array([r[2] for r in rows], np.float64)
    h = np.array([r[3] for r in rows], np.float64)
    l = np.array([r[4] for r in rows], np.float64)
    c = np.array([r[5] for r in rows], np.float64)
    v = np.array([r[6] for r in rows], np.float64)
    val = np.array([r[7] if r[7] is not None else r[5] * r[6] for r in rows], np.float64)
    return dict(sym=symidx, names=np.array(names), ts=ts, o=o, h=h, l=l, c=c, v=v, val=val)


def index_map(con, market):
    """시장 기준봉(1h) 시각→종가. UP은 KRW-BTC, KR은 ^KS11, US는 ^GSPC."""
    tk = IDX_TICKER[market]
    rows = con.execute("select ts, close from bars where market=? and interval='1h' and symbol=? order by ts",
                       (market if market == "UP" else "REF", tk)).fetchall()
    return {int(t): float(c) for t, c in rows}


# ------------------------------------------------------------------ features
def compute(d, idxmap):
    n = len(d["c"])
    F = np.full((n, NF), np.nan, np.float32)
    sym, ts, o, h, l, c, v, val = d["sym"], d["ts"], d["o"], d["h"], d["l"], d["c"], d["v"], d["val"]
    starts = np.flatnonzero(np.r_[True, sym[1:] != sym[:-1]])
    ends = np.r_[starts[1:], n]
    day = np.full(n, -1, np.int32)          # UTC 날짜 인덱스(전 시장 공통 축)
    ikeys = np.sort(np.array(list(idxmap.keys()), np.int64)) if idxmap else np.array([], np.int64)
    ivals = np.array([idxmap[k] for k in ikeys], float) if len(ikeys) else np.array([])
    for a, b in zip(starts, ends):
        m = b - a
        if m < 30:
            continue
        oo, hh, ll, cc, vv, vv2, tt = o[a:b], h[a:b], l[a:b], c[a:b], v[a:b], val[a:b], ts[a:b]
        r1 = np.full(m, np.nan); r1[1:] = cc[1:] / cc[:-1] - 1; r1[0] = 0.0
        F[a:b, 0] = r1
        # 봉 오프셋 수익률
        for k, col in [(3, 1), (6, 2), (12, 3), (24, 4), (72, 5)]:
            x = np.full(m, np.nan)
            if m > k:
                x[k:] = cc[k:] / cc[:-k] - 1
            F[a:b, col] = x
        F[a:b, 6] = rstd(r1, 24)
        tr = np.full(m, np.nan)
        tr[1:] = np.maximum(hh[1:] - ll[1:], np.maximum(np.abs(hh[1:] - cc[:-1]), np.abs(ll[1:] - cc[:-1])))
        tr[0] = hh[0] - ll[0]
        F[a:b, 7] = rmean(tr, 24) / cc
        rmax24, rmin24 = rmax(hh, 24), rmin(ll, 24)
        F[a:b, 8] = (rmax24 - rmin24) / cc
        vm6, vm24, vm120 = rmean(vv, 6), rmean(vv, 24), rmean(vv, 120)
        with np.errstate(divide="ignore", invalid="ignore"):
            F[a:b, 9] = vm6 / vm24
            F[a:b, 10] = vm24 / vm120
            F[a:b, 11] = cc / rmax(hh, 24) - 1
            F[a:b, 12] = cc / rmax(hh, 120) - 1
            ma24, ma120 = rmean(cc, 24), rmean(cc, 120)
            F[a:b, 13] = cc / ma24 - 1
            F[a:b, 14] = cc / ma120 - 1
            F[a:b, 15] = ma24 / ma120 - 1
            F[a:b, 16] = (cc - rmin24) / (rmax24 - rmin24)
        up = (r1 > 0).astype(float); up[0] = 0.0
        F[a:b, 17] = rmean(up, 24)
        # ---- 일봉 문맥: UTC 날짜로 리샘플, '전일까지'만 사용
        uday, inv = np.unique(tt // 86400, return_inverse=True)
        if len(uday) >= 3:
            nd = len(uday)
            dclose = np.full(nd, np.nan); dopen = np.full(nd, np.nan)
            dhigh = np.full(nd, np.nan); dlow = np.full(nd, np.nan); dval = np.full(nd, np.nan)
            for k in range(nd):
                sel = inv == k
                dopen[k] = oo[sel][0]; dclose[k] = cc[sel][-1]
                dhigh[k] = hh[sel].max(); dlow[k] = ll[sel].min(); dval[k] = vv2[sel].sum()
            dr = np.full(nd, np.nan); dr[1:] = dclose[1:] / dclose[:-1] - 1
            dma20 = rmean(dclose, 20); dma60 = rmean(dclose, 60)
            dmax20 = rmax(dhigh, 20); dmax60 = rmax(dhigh, 60)
            dstd5, dstd20 = rstd(dr, 5), rstd(dr, 20)
            dup = (dr > 0).astype(float); dup[0] = 0.0
            dret5 = np.full(nd, np.nan); dret5[5:] = dclose[5:] / dclose[:-5] - 1
            dret20 = np.full(nd, np.nan); dret20[20:] = dclose[20:] / dclose[:-20] - 1
            # 전일 인덱스
            pv = inv - 1
            okp = pv >= 0
            def prev(x, fill=np.nan):
                out = np.full(m, np.nan)
                out[okp] = x[np.maximum(pv[okp], 0)]
                return out
            F[a:b, 18] = prev(dr)
            F[a:b, 19] = prev(dret5)
            F[a:b, 20] = prev(dret20)
            with np.errstate(divide="ignore", invalid="ignore"):
                F[a:b, 21] = np.where(okp, dopen[inv] / np.where(okp, dclose[np.maximum(pv, 0)], np.nan) - 1, np.nan)
                F[a:b, 22] = prev(dclose / dmax20 - 1)
                F[a:b, 23] = prev(dclose / dmax60 - 1)
                F[a:b, 25] = prev(np.log10(rmean(dval, 20) + 1))
                F[a:b, 26] = prev(dstd5 / dstd20)
            F[a:b, 27] = prev(rmean(dup, 10))
            # 상대강도(일봉 5일, 지수 대비)
            if len(ikeys):
                dts = uday * 86400 + 12 * 3600        # 해당일 정오의 지수값
                pos = np.searchsorted(ikeys, dts, side="right") - 1
                ic = np.where(pos >= 0, ivals[np.maximum(pos, 0)], np.nan)
                ir5 = np.full(nd, np.nan)
                okx = pos >= 0
                ic2 = ic.copy()
                last = np.nan
                for k in range(nd):
                    if np.isnan(ic2[k]):
                        ic2[k] = last
                    else:
                        last = ic2[k]
                if nd > 5:
                    ir5[5:] = ic2[5:] / ic2[:-5] - 1
                F[a:b, 24] = prev(dret5 - ir5)
        # ---- 시장 국면: 봉 시각 기준 지수 특징(해당 시각까지)
        if len(ikeys):
            pos = np.searchsorted(ikeys, tt, side="right") - 1
            ic = ivals[np.maximum(pos, 0)].astype(float)
            ic = np.where(pos >= 0, ic, np.nan)
            # 24봉·120봉 전 지수값
            def back(k):
                out = np.full(m, np.nan)
                if m > k:
                    out[k:] = ic[:-k]
                return out
            with np.errstate(divide="ignore", invalid="ignore"):
                F[a:b, 28] = ic / back(24) - 1
                F[a:b, 29] = ic / back(120) - 1
            # 지수 MA20/60 (봉 120/360개)
            icf = ic.copy()
            lastv = np.nan
            for k in range(m):
                if np.isnan(icf[k]):
                    icf[k] = lastv
                else:
                    lastv = icf[k]
            ma20 = rmean(icf, 120); ma60 = rmean(icf, 360)
            with np.errstate(divide="ignore", invalid="ignore"):
                F[a:b, 30] = ma20 / ma60 - 1          # idx_ma20_60
                F[a:b, 31] = icf / ma60 - 1           # idx_ma60  (= 지수/60거래일선 − 1)
                # 지수 20일 고점 대비 (봉 480개)
                F[a:b, 32] = icf / rmax(icf, 480) - 1  # idx_dd20  (= 20일 고점 대비 낙폭)
        F[a:b, 33] = (tt % 86400) / 86400.0
        day[a:b] = (tt // 86400).astype(np.int32)
    return F, day


# ------------------------------------------------------------------ forward
def forward(d, horizons=HORIZONS):
    """각 봉 i에 대해 진입(i+1 시가) 후 H시간 내 최고/최저/만기 종가."""
    n = len(d["c"])
    sym, ts, o, h, l, c = d["sym"], d["ts"], d["o"], d["h"], d["l"], d["c"]
    nh = len(horizons)
    mfe = np.full((n, nh), np.nan, np.float32)
    mae = np.full((n, nh), np.nan, np.float32)
    term = np.full((n, nh), np.nan, np.float32)
    entry = np.full(n, np.nan)
    starts = np.flatnonzero(np.r_[True, sym[1:] != sym[:-1]])
    ends = np.r_[starts[1:], n]
    for a, b in zip(starts, ends):
        m = b - a
        if m < 30:
            continue
        oo, hh, ll, cc, tt = o[a:b], h[a:b], l[a:b], c[a:b], ts[a:b]
        e = np.full(m, np.nan)
        e[:-1] = oo[1:]
        entry[a:b] = e
        for j, H in enumerate(horizons):
            deadline = tt + H * 3600
            ex = np.searchsorted(tt, deadline, side="right") - 1
            span = ex - np.arange(m)
            valid = (span >= 1) & np.isfinite(e) & (e > 0)
            idx = np.arange(m)
            cmax = np.full(m, -np.inf); cmin = np.full(m, np.inf)
            K = int(min(H, span[valid].max() if valid.any() else 0))
            for k in range(1, K + 1):
                act = valid & (span >= k)
                sel = act & (idx + k < m)
                cmax[sel] = np.maximum(cmax[sel], hh[idx[sel] + k])
                cmin[sel] = np.minimum(cmin[sel], ll[idx[sel] + k])
            last = np.where(valid, cc[np.clip(ex, 0, m - 1)], np.nan)
            with np.errstate(divide="ignore", invalid="ignore"):
                mfe[a:b, j] = np.where(valid, cmax / e - 1, np.nan)
                mae[a:b, j] = np.where(valid, cmin / e - 1, np.nan)
                term[a:b, j] = np.where(valid, last / e - 1, np.nan)
    return dict(entry=entry, mfe=mfe, mae=mae, term=term)


def exact(idx, d, H, TP, SL, cost, delay=0):
    """후보 봉 인덱스(idx 전역)에 대해 경로 재생. 손절 먼저 검사(보수적).
    반환: (net, span_bars, exit_ts)."""
    sym, ts, o, h, l, c = d["sym"], d["ts"], d["o"], d["h"], d["l"], d["c"]
    n = len(c)
    out = np.full(len(idx), np.nan)
    exits = np.zeros(len(idx), np.int16)
    exit_ts = np.zeros(len(idx), np.int64)
    sympos = {}
    for s in np.unique(sym[idx]):
        base_arr = np.flatnonzero(sym == s)
        base, end = base_arr[0], base_arr[-1] + 1
        sel = np.flatnonzero(sym[idx] == s)
        ii = idx[sel]
        ok = (ii + 1 + delay < end)
        e = np.full(len(ii), np.nan)
        e[ok] = o[ii[ok] + 1 + delay]
        deadline = ts[ii] + H * 3600
        ex = np.searchsorted(ts[base:end], deadline, side="right") - 1
        span = np.full(len(ii), 0)
        span[ok] = ex[ok] - (ii[ok] - base)
        startk = 1 + delay
        tgt = e * (1 + TP / 100.0)
        slp = e * (1 - SL / 100.0) if SL else None
        done = np.zeros(len(ii), bool)
        px = np.full(len(ii), np.nan)
        jx = np.zeros(len(ii), np.int64)
        K = int(span.max()) if span.size else 0
        for k in range(startk, K + 1):
            act = ok & ~done & (span >= k)
            if not act.any():
                break
            j = ii[act] + k
            if slp is not None:
                hit = l[j] <= slp[act]
                fill = np.where(o[j] < slp[act], o[j], slp[act])
                sub = np.flatnonzero(act)[hit]
                px[sub] = fill[hit]; jx[sub] = j[hit]; done[sub] = True
            act2 = act & ~done
            if act2.any():
                j2 = ii[act2] + k
                hit2 = h[j2] >= tgt[act2]
                fill2 = np.where(o[j2] > tgt[act2], o[j2], tgt[act2])
                sub2 = np.flatnonzero(act2)[hit2]
                px[sub2] = fill2[hit2]; jx[sub2] = j2[hit2]; done[sub2] = True
        rem = np.flatnonzero(ok & ~done)
        if rem.size:
            j = np.clip(ii[rem] + span[rem], 0, n - 1)
            px[rem] = c[j]; jx[rem] = j
        gross = px / e - 1
        out[sel] = gross - cost
        exits[sel] = span
        exit_ts[sel] = ts[np.clip(jx, 0, n - 1)]
    return out, exits, exit_ts



def exact_strict(idx, d, H, TP, SL, cost):
    """엄격체결: 목표가 도달 봉의 '종가'가 목표가 이상일 때만 목표 체결로 인정.
    아니면 그 봉 종가로 청산(스파이크 미체결)."""
    sym, ts, o, h, l, c = d["sym"], d["ts"], d["o"], d["h"], d["l"], d["c"]
    n = len(c)
    out = np.full(len(idx), np.nan)
    for s in np.unique(sym[idx]):
        base_arr = np.flatnonzero(sym == s)
        base, end = base_arr[0], base_arr[-1] + 1
        sel = np.flatnonzero(sym[idx] == s)
        ii = idx[sel]
        ok = (ii + 1 < end)
        e = np.full(len(ii), np.nan); e[ok] = o[ii[ok] + 1]
        span = np.zeros(len(ii))
        ex = np.searchsorted(ts[base:end], ts[ii] + H * 3600, side="right") - 1
        span[ok] = ex[ok] - (ii[ok] - base)
        tgt = e * (1 + TP / 100.0)
        slp = e * (1 - SL / 100.0) if SL else None
        done = np.zeros(len(ii), bool); px = np.full(len(ii), np.nan)
        K = int(span.max()) if span.size else 0
        startk = 1
        for k in range(startk, K + 1):
            act = ok & ~done & (span >= k)
            if not act.any():
                break
            j = ii[act] + k
            if slp is not None:
                hit = l[j] <= slp[act]
                fill = np.where(o[j] < slp[act], o[j], slp[act])
                sub = np.flatnonzero(act)[hit]
                px[sub] = fill[hit]; done[sub] = True
            act2 = act & ~done
            if act2.any():
                j2 = ii[act2] + k
                touch = h[j2] >= tgt[act2]
                conf = touch & (c[j2] >= tgt[act2])
                sub2 = np.flatnonzero(act2)[conf]
                px[sub2] = np.where(o[j2][conf] > tgt[act2][conf], o[j2][conf], tgt[act2][conf])
                done[sub2] = True
                # 스파이크 미확인 → 그 봉 종가 청산
                unc = touch & ~conf
                sub3 = np.flatnonzero(act2)[unc]
                px[sub3] = c[j2][unc]; done[sub3] = True
        rem = np.flatnonzero(ok & ~done)
        if rem.size:
            px[rem] = c[np.clip((ii[rem] + span[rem]).astype(np.int64), 0, n - 1)]
        out[sel] = px / e - 1 - cost
    return out

def _as_day(days):
    """에포크 초(1e9 이상)가 들어오면 UTC 일 단위로 묶는다 — 일 블록 부트스트랩."""
    d = np.asarray(days)
    if d.size and np.nanmax(d) > 1e9:
        d = (d.astype(np.int64) // 86400)
    return d


def boot_ci(x, days, n_boot=2000, seed=7):
    x = np.asarray(x, float)
    ok = ~np.isnan(x)
    x, days = x[ok], _as_day(np.asarray(days)[ok])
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
        csum = cnts[s].sum()
        means[b] = sums[s].sum() / csum if csum else np.nan
    lo, hi = np.nanpercentile(means, [2.5, 97.5])
    return (float(np.mean(x)), float(lo), float(hi))


def summarize(net, days, top_k=5):
    net = np.asarray(net, float)
    ok = ~np.isnan(net)
    net, days = net[ok], _as_day(np.asarray(days)[ok])
    if len(net) == 0:
        return dict(n=0)
    mean, lo, hi = boot_ci(net, days)
    uniq, inv = np.unique(days, return_inverse=True)
    contrib = np.zeros(len(uniq)); np.add.at(contrib, inv, net)
    drop = set(np.argsort(contrib)[-top_k:].tolist()) if len(uniq) > top_k else set()
    keep = ~np.isin(inv, list(drop))
    ex5 = float(np.mean(net[keep])) if keep.sum() else np.nan
    gains = net[net > 0].sum(); losses = -net[net < 0].sum()
    return dict(n=int(len(net)), win_rate=float((net > 0).mean()), mean=mean,
                ci_lo=lo, ci_hi=hi, median=float(np.median(net)),
                mean_ex_top5=float(ex5) if ex5 == ex5 else None,
                pf=float(gains / losses) if losses > 0 else None,
                days=int(len(uniq)), per_day=float(len(net) / max(len(uniq), 1)),
                avg_win=float(net[net > 0].mean()) if (net > 0).any() else None,
                avg_loss=float(net[net < 0].mean()) if (net < 0).any() else None,
                p05=float(np.percentile(net, 5)), worst=float(net.min()))
