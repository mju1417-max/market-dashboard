#!/usr/bin/env python3
"""P116 3단계 — 스윙 판단 데이터셋 (15분봉, 특징 ≤ t / 진입 t+1 시가 / 라벨 t+1..H).
특징: 스퀴즈·거래대금 점진증가·바닥다지기·시간대·상대강도·일봉 맥락. 미래참조 없음.
"""
import numpy as np, json, sys
sys.path.insert(0, "<WORKSPACE>/research/.p116")
import lib116 as L

P116 = "<WORKSPACE>/research/.p116/"
BIN = 900
PRICE_MIN = {"UP": 10.0, "KR": 1000.0, "US": 1.0}
HS = {"4h": 4 * 3600, "12h": 12 * 3600, "24h": 24 * 3600, "48h": 48 * 3600}
LOOK = 110

FN = ["ret1h", "ret4h", "ret1d", "ret2d", "ret4d", "ma20", "ma52", "ma104", "ma_slope",
      "bbw20", "squeeze", "atr14", "rng_cmp", "vol_r", "val_r", "dist_hi52", "dist_hi104",
      "since_hi104", "dist_lo52", "pos52", "up_frac20", "consec_up", "tod_frac",
      "rs_4h", "z_4h", "mkt_4h", "breadth", "log_liq", "gap_open", "d_ret1", "d_ret3",
      "d_dist_hi20", "d_vol_r", "d_atr"]
NF = len(FN)
LB = ["fmax", "fmin", "ret", "ktp5", "ktp8", "ktp10", "ksl3", "ksl5", "cens"]


def sroll(x, w, fn):
    n = len(x)
    out = np.full(n, np.nan)
    if n >= w:
        v = np.lib.stride_tricks.sliding_window_view(x, w)
        out[w - 1:] = fn(v, axis=1)
    return out


def build(mkt):
    z = np.load(P116 + f"{mkt}_15m.npz")
    zz = np.load(P116 + f"{mkt}_1d.npz")
    sym, ts, o, h, l, c, v = z["sym"], z["ts"], z["o"], z["h"], z["l"], z["c"], z["v"]
    val, day, tod = z["val"], z["day"], z["tod"]
    n_all = len(sym)
    print(mkt, "bars", n_all, flush=True)

    # ---- 일봉 맥락 사전 ----
    dsym, dday, dc, dv, dhigh = zz["sym"], zz["day"], zz["c"], zz["val"], zz["h"]
    dst, den = L.seg_bounds(dsym)
    daily = {}
    for a, b in zip(dst, den):
        s = int(dsym[a])
        cc = dc[a:b].astype(np.float64); vv = dv[a:b].astype(np.float64); hh = dhigh[a:b].astype(np.float64)
        dd = dday[a:b]; nn = len(cc)
        r1 = np.r_[np.nan, cc[1:] / np.maximum(1e-12, cc[:-1]) - 1] * 100
        r3 = np.full(nn, np.nan); r3[3:] = (cc[3:] / np.maximum(1e-12, cc[:-3]) - 1) * 100
        vr = np.full(nn, np.nan)
        for i in range(20, nn):
            vr[i] = vv[i] / max(1e-9, vv[i - 20:i].mean())
        dh = np.full(nn, np.nan)
        for i in range(20, nn):
            dh[i] = (cc[i] / max(1e-12, hh[i - 20:i + 1].max()) - 1) * 100
        atr = np.full(nn, np.nan)
        for i in range(14, nn):
            hh_ = hh[i - 13:i + 1]
            atr[i] = (hh_.max() - hh_.min()) / cc[i] * 100
        daily[s] = dict(day=dd, r1=r1, r3=r3, vr=vr, dh=dh, atr=atr)

    st, en = L.seg_bounds(sym)
    Fs, Ss, Ts, Ds, Os, Ls = [], [], [], [], [], []
    for si, (a, b) in enumerate(zip(st, en)):
        M = b - a
        if M < LOOK + 2:
            continue
        cs = c[a:b].astype(np.float64); hs = h[a:b].astype(np.float64); ls = l[a:b].astype(np.float64)
        os_ = o[a:b].astype(np.float64); vs = v[a:b].astype(np.float64); va = val[a:b].astype(np.float64)
        tt = ts[a:b]; dd = day[a:b]; to = tod[a:b]; S = int(sym[a])
        F = np.full((M, NF), np.nan, np.float32)

        def r(k):
            out = np.full(M, np.nan)
            out[k:] = cs[k:] / cs[:-k] - 1
            return out * 100
        F[:, 0] = r(4); F[:, 1] = r(16); F[:, 2] = r(26); F[:, 3] = r(52); F[:, 4] = r(104)
        m20 = sroll(cs, 20, np.mean); m52 = sroll(cs, 52, np.mean); m104 = sroll(cs, 104, np.mean)
        F[:, 5] = (cs / m20 - 1) * 100; F[:, 6] = (cs / m52 - 1) * 100; F[:, 7] = (cs / m104 - 1) * 100
        sl = np.full(M, np.nan); sl[8:] = (m20[8:] / m20[:-8] - 1) * 100
        F[:, 8] = sl
        F[:, 9] = sroll(cs, 20, np.std) / m20 * 100
        F[:, 10] = sroll(cs, 8, np.std) / sroll(cs, 52, np.std)
        rng = (hs - ls) / cs * 100
        F[:, 11] = sroll(rng, 14, np.mean)
        F[:, 12] = sroll(rng, 8, np.mean) / sroll(rng, 52, np.mean)
        F[:, 13] = sroll(vs, 8, np.mean) / sroll(vs, 52, np.mean)
        F[:, 14] = sroll(va, 8, np.mean) / np.maximum(1e-9, sroll(va, 52, np.mean))
        h52 = sroll(hs, 52, np.max); h104 = sroll(hs, 104, np.max); l52 = sroll(ls, 52, np.min)
        F[:, 15] = (cs / h52 - 1) * 100; F[:, 16] = (cs / h104 - 1) * 100
        sh = np.full(M, np.nan)
        if M >= 104:
            w = np.lib.stride_tricks.sliding_window_view(hs, 104)
            sh[103:] = 103 - np.argmax(w, axis=1)
        F[:, 17] = sh
        F[:, 18] = (cs / l52 - 1) * 100
        F[:, 19] = (cs - l52) / np.maximum(1e-9, h52 - l52)
        p1 = np.full(M, np.nan); p1[1:] = cs[1:] / cs[:-1] - 1
        F[:, 20] = sroll((p1 > 0).astype(float), 20, np.mean)
        cu = np.zeros(M); cur = 0
        for i in range(1, M):
            cur = cur + 1 if p1[i] > 0 else 0
            cu[i] = cur
        F[:, 21] = cu
        F[:, 22] = to / 86400.0
        F[:, 27] = np.log1p(np.maximum(0, sroll(va, 52, np.mean)))
        go = np.full(M, np.nan)
        ufirst = np.r_[True, dd[1:] != dd[:-1]]
        prev_close = np.nan
        for i in np.flatnonzero(ufirst):
            if not np.isnan(prev_close):
                go[i:] = os_[i] / prev_close - 1
            j = i
            while j < M and dd[j] == dd[i]:
                j += 1
            prev_close = cs[j - 1]
        F[:, 28] = go * 100
        D = daily.get(S)
        if D is not None:
            pos = np.clip(np.searchsorted(D["day"], dd) - 1, 0, len(D["day"]) - 1)
            F[:, 29] = D["r1"][pos]; F[:, 30] = D["r3"][pos]
            F[:, 31] = D["dh"][pos]; F[:, 32] = D["vr"][pos]; F[:, 33] = D["atr"][pos]

        # ---- 라벨 ----
        can = np.zeros(M, bool)
        if M > LOOK + 1:
            can[LOOK:-1] = (tt[1:] - tt[:-1])[LOOK:M - 1] <= 2 * BIN
        can &= cs >= PRICE_MIN[mkt]
        idx = np.flatnonzero(can)
        if len(idx) == 0:
            continue
        entry = os_[idx + 1]
        # 호라이즌별
        labs = {}
        for hn, H in HS.items():
            W = H // BIN
            J = idx[:, None] + np.arange(1, W + 1)[None, :]
            valid = J < M
            Jc = np.clip(J, 0, M - 1)
            msk = valid & ((tt[Jc] - tt[idx][:, None]) <= H)
            fmax = np.where(msk, hs[Jc], -1e9).max(1)
            fmin = np.where(msk, ls[Jc], 1e9).min(1)
            last = np.where(msk, Jc, -1).max(1)
            ret = np.where(last >= 0, cs[np.clip(last, 0, M - 1)], np.nan)
            out = np.full((len(idx), 9), np.nan, np.float32)
            out[:, 0] = (fmax / entry - 1) * 100
            out[:, 1] = (fmin / entry - 1) * 100
            out[:, 2] = (ret / entry - 1) * 100
            out[:, 8] = ((tt[idx] + H) > tt[-1] + 1800) | (last < 0)
            for k, x in enumerate((5, 8, 10)):
                hit = msk & (hs[Jc] >= entry[:, None] * (1 + x / 100.0))
                any_h = hit.any(1)
                first = np.where(any_h, hit.argmax(1) + 1, 999)
                out[:, 3 + k] = first
            for k, x in enumerate((3, 5)):
                hit = msk & (ls[Jc] <= entry[:, None] * (1 - x / 100.0))
                any_h = hit.any(1)
                first = np.where(any_h, hit.argmax(1) + 1, 999)
                out[:, 6 + k] = first
            labs[hn] = out
        Fs.append(F[idx].astype(np.float32)); Ss.append(np.full(len(idx), S, np.int32))
        Ts.append(tt[idx]); Ds.append(dd[idx]); Os.append((to[idx] // BIN).astype(np.int16))
        Ls.append({hn: labs[hn] for hn in HS})
        if si % 400 == 0:
            print("  seg", si, sum(len(x) for x in Ss), flush=True)
    F = np.concatenate(Fs); Sarr = np.concatenate(Ss); Tarr = np.concatenate(Ts)
    Darr = np.concatenate(Ds); Oarr = np.concatenate(Os)
    LAB = {hn: np.concatenate([x[hn] for x in Ls]) for hn in HS}
    del Fs, Ss, Ts, Ds, Os, Ls
    print(mkt, "decisions", len(F), flush=True)

    # ---- 시장 상대강도 ----
    d0 = int(Darr.min())
    key = (Darr - d0) * 96 + Oarr
    kk = int(key.max()) + 1
    ret16 = F[:, 1].astype(np.float64)
    ok = np.isfinite(ret16)
    cnt = np.bincount(key[ok], minlength=kk).astype(np.float64)
    ssum = np.bincount(key[ok], weights=ret16[ok], minlength=kk)
    m = np.divide(ssum, cnt, out=np.full(kk, np.nan), where=cnt > 0)
    sq = np.bincount(key[ok], weights=ret16[ok] ** 2, minlength=kk)
    var = np.divide(sq, cnt, out=np.full(kk, np.nan), where=cnt > 0) - m ** 2
    sd = np.sqrt(np.maximum(var, 1e-12))
    up = (ret16 > 0).astype(np.float64)
    br = np.divide(np.bincount(key[ok], weights=up[ok], minlength=kk), cnt, out=np.full(kk, np.nan), where=cnt > 0)
    F[:, 25] = m[key]; F[:, 24] = (ret16 - m[key]) / sd[key]; F[:, 23] = ret16 - m[key]
    F[:, 26] = br[key] * 100
    np.savez(P116 + f"ds_{mkt}.npz", F=F, fnames=np.array(FN), sym=Sarr, ts=Tarr, day=Darr,
             tod_bin=Oarr, **{f"lab_{hn}": LAB[hn] for hn in HS}, lbnames=np.array(LB))
    print(mkt, "saved", F.shape, {hn: int((~np.nan_to_num(LAB[hn][:, 8], nan=1).astype(bool)).sum()) for hn in HS}, flush=True)


if __name__ == "__main__":
    for m in sys.argv[1:]:
        build(m)
