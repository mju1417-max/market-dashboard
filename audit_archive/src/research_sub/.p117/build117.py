#!/usr/bin/env python3
"""P117 — 3시장 공통 판단 데이터셋 (특징 ≤ t, 진입 = t+1 시가, 청산 경로 t+1..t+240).

사용:  python3 build117.py pass1 KR        (시장 단면 통계 생성)
       python3 build117.py pass2 KR s0 s1  (심볼 인덱스 블록 처리 → chunk npz)
"""
import numpy as np, sys, json, time, os

PRE = "<WORKSPACE>/research/.p117/"
P114 = "<WORKSPACE>/research/.p114/"
UP_DB = "<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
HMAX = 240
os.makedirs(PRE, exist_ok=True)
sv = np.lib.stride_tricks.sliding_window_view


def bars(mkt):
    m = mkt.lower()
    if mkt == "UP":
        f = PRE + "up_bars.npz"
        if os.path.exists(f):
            z = np.load(f)
            return z["sym"], z["ts"], z["o"], z["h"], z["l"], z["c"], z["v"]
        import sqlite3
        con = sqlite3.connect(f"file:{UP_DB}?mode=ro", uri=True)
        rows = con.execute("select market,ts_utc,open,high,low,close,volume from candles_1m "
                           "order by market,ts_utc").fetchall()
        con.close()
        names = np.array([str(r[0]) for r in rows])
        ts = np.array([r[1] for r in rows]).astype("datetime64[s]").astype(np.int64)
        o = np.array([r[2] for r in rows], np.float32); h = np.array([r[3] for r in rows], np.float32)
        l = np.array([r[4] for r in rows], np.float32); c = np.array([r[5] for r in rows], np.float32)
        v = np.array([r[6] for r in rows], np.float32)
        un, symi = np.unique(names, return_inverse=True)
        np.savez(f, sym=symi.astype(np.int32), ts=ts, o=o, h=h, l=l, c=c, v=v, names=un)
        return symi.astype(np.int32), ts, o, h, l, c, v
    sym = np.load(P114 + m + "_sym.npy"); ts = np.load(P114 + m + "_ts.npy")
    o = np.load(P114 + m + "_o.npy"); h = np.load(P114 + m + "_h.npy")
    l = np.load(P114 + m + "_l.npy"); c = np.load(P114 + m + "_c.npy"); v = np.load(P114 + m + "_v.npy")
    return sym, ts, o, h, l, c, v


def names_of(mkt):
    if mkt == "UP":
        return [str(x) for x in np.load(PRE + "up_bars.npz")["names"]]
    return [str(x) for x in np.load(P114 + mkt.lower() + "_names.npy")]


def geom(mkt, ts):
    """세션 필터·일 키·세션 내 경과분."""
    if mkt == "KR":
        kst = ts + 9 * 3600
        tod = kst % 86400
        ins = (tod >= 9 * 3600) & (tod < 15 * 3600 + 1800)
        day = kst // 86400
        tdm = tod // 60 - 540
    elif mkt == "US":
        tod = ts % 86400
        ins = (tod >= 14 * 3600 + 1800) & (tod < 21 * 3600)
        day = ts // 86400
        tdm = tod // 60 - (14 * 60 + 30)
    else:
        kst = ts + 9 * 3600
        tod = kst % 86400
        ins = np.ones(len(ts), bool)
        day = kst // 86400
        tdm = tod // 60
    return ins, day.astype(np.int32), tdm.astype(np.int32)


def pass1(mkt):
    t0 = time.time()
    sym, ts, o, h, l, c, v = bars(mkt)
    N = len(ts)
    ins, day, tdm = geom(mkt, ts)
    r15 = np.full(N, np.nan, np.float32); r60 = np.full(N, np.nan, np.float32)
    starts = np.r_[0, np.where(np.diff(sym) != 0)[0] + 1]; ends = np.r_[starts[1:], N]
    for a, b in zip(starts, ends):
        idx = np.flatnonzero(ins[a:b]) + a
        if len(idx) < 61:
            continue
        tt = ts[idx]; dd = day[idx]
        brk = np.where((np.diff(tt) != 60) | (np.diff(dd) != 0))[0]
        rb = np.r_[0, brk + 1, len(idx)]
        for k in range(len(rb) - 1):
            s0, s1 = rb[k], rb[k + 1]
            if s1 - s0 < 61:
                continue
            ii = idx[s0:s1]; cc = c[ii].astype(np.float64)
            r15[ii[15:]] = (cc[15:] / cc[:-15] - 1) * 100
            r60[ii[60:]] = (cc[60:] / cc[:-60] - 1) * 100
    ts0 = int(ts.min()); mi = ((ts - ts0) // 60).astype(np.int64); nmin = int(mi.max()) + 1
    out = {"ts0": ts0, "nmin": nmin}
    for nm, arr in [("r15", r15), ("r60", r60)]:
        ok = np.isfinite(arr)
        s = np.bincount(mi[ok], weights=arr[ok].astype(np.float64), minlength=nmin)
        n = np.bincount(mi[ok], minlength=nmin).astype(np.float64)
        mean = np.divide(s, n, out=np.full(nmin, np.nan), where=n > 0)
        s2 = np.bincount(mi[ok], weights=(arr[ok].astype(np.float64) ** 2), minlength=nmin)
        var = np.divide(s2, n, out=np.full(nmin, np.nan), where=n > 0) - mean ** 2
        out[nm + "_mean"] = mean.astype(np.float32)
        out[nm + "_sd"] = np.sqrt(np.maximum(var, 0)).astype(np.float32)
    ok = np.isfinite(r15)
    out["breadth15"] = (np.bincount(mi[ok], weights=(r15[ok] > 0).astype(np.float64), minlength=nmin) /
                        np.maximum(np.bincount(mi[ok], minlength=nmin), 1) * 100).astype(np.float32)
    if mkt == "UP":
        names = names_of(mkt)
        if "KRW-BTC" in names:
            bi = names.index("KRW-BTC"); a, b = starts[bi], ends[bi]
            bts = ts[a:b]; bc = c[a:b].astype(np.float64)
            grid = np.arange(ts0, int(ts.max()) + 120, 60)
            ser = np.interp(grid, bts, bc)
            g15 = ser / np.r_[np.full(15, np.nan), ser[:-15]] - 1
            g60 = ser / np.r_[np.full(60, np.nan), ser[:-60]] - 1
            np.save(PRE + "up_btc15.npy", (g15 * 100).astype(np.float32))
            np.save(PRE + "up_btc60.npy", (g60 * 100).astype(np.float32))
    np.savez(PRE + mkt.lower() + "_mkt.npz", **out)
    print(mkt, "pass1 done", round(time.time() - t0, 1), "bars", N, flush=True)


FN = ["ret1", "ret3", "ret5", "ret10", "ret15", "ret30", "ret60", "z_ret5", "vol_ratio5", "vol_z",
      "v_spike", "pos60", "dist_high60", "dist_low60", "range60", "sd1m30", "up_frac20",
      "ret_from_open", "day_range_pos", "gap_open", "tod_min", "breadth15", "mkt_ret15",
      "rel_ret60", "z_ret60_cs", "consec_up", "accel", "log_tv60", "log_price", "run_len",
      "prev_day_ret", "dollar_vol60",
      "ma5_r", "ma20_r", "ma60_r", "ma_align", "bb_pos", "bb_sd_z", "rsi14", "don20", "don60",
      "vwap_dist", "body_pct", "body_z", "wick_lo", "wick_up", "or15_pct", "bo_k", "prev_day_range",
      "prev_high_dist", "prev_low_dist", "idx_ret60", "idx_rel60", "sd20", "atr14", "vol_ratio20",
      "px_rng_z"] + [f"tj{i}" for i in range(13)]
LBL = (["fmax30", "fmin30", "fmax60", "fmin60", "fmax120", "fmin120", "fmax240", "fmin240",
        "ret60", "ret120", "ret240", "entry", "entry_vol", "trunc240"]
       + [f"ktp{x}" for x in (3, 4, 5, 6)] + [f"ksl{x}" for x in (3, 4)]
       + [f"ktr{d}" for d in (2, 3, 4)] + [f"xtr{d}" for d in (2, 3, 4)])
LI = {n: i for i, n in enumerate(LBL)}


def pass2(mkt, s0, s1):
    t0 = time.time()
    sym, ts, o, h, l, c, v = bars(mkt)
    N = len(ts)
    ins, day, tdm = geom(mkt, ts)
    mktz = np.load(PRE + mkt.lower() + "_mkt.npz")
    ts0 = int(mktz["ts0"])
    m15a = mktz["r15_mean"]; s15a = mktz["r15_sd"]; m60a = mktz["r60_mean"]; s60a = mktz["r60_sd"]
    bra = mktz["breadth15"]
    b15a = b60a = None
    if mkt == "UP" and os.path.exists(PRE + "up_btc60.npy"):
        b15a = np.load(PRE + "up_btc15.npy"); b60a = np.load(PRE + "up_btc60.npy")
    minabs = 10.0 if mkt == "UP" else (1000.0 if mkt == "KR" else 1.0)
    GAP = 120 if mkt == "UP" else 60
    starts = np.r_[0, np.where(np.diff(sym) != 0)[0] + 1]; ends = np.r_[starts[1:], N]
    s0 = max(0, s0); s1 = min(len(starts), s1)
    Fs, Ls, Ms, MD, MT = [], [], [], [], []
    nj = 0; nrun = 0
    for si in range(s0, s1):
        a, b = starts[si], ends[si]
        idx = np.flatnonzero(ins[a:b]) + a
        if len(idx) < 200:
            continue
        tt = ts[idx]; dd = day[idx]; td = tdm[idx]
        oo = o[idx].astype(np.float64); hh_ = h[idx].astype(np.float64)
        ll_ = l[idx].astype(np.float64); cc = c[idx].astype(np.float64); vv = v[idx].astype(np.float64)
        dbrk = np.where(np.diff(dd) != 0)[0]
        db = np.r_[0, dbrk + 1, len(idx)]
        prev = None; prev2 = None
        for dk in range(len(db) - 1):
            ds, de = db[dk], db[dk + 1]
            if de - ds < 62:
                if de > ds:
                    prev2 = prev; prev = (cc[de - 1], hh_[ds:de].max(), ll_[ds:de].min())
                continue
            day_open_px = oo[ds]
            k15 = min(15, de - ds)
            or15px = hh_[ds:ds + k15].max() - ll_[ds:ds + k15].min()
            dh = hh_[ds:de].max(); dl = ll_[ds:de].min()
            gap = (day_open_px / prev[0] - 1) * 100 if prev else np.nan
            prng = (prev[1] - prev[2]) / prev[0] * 100 if prev else np.nan
            pprev_ret = (prev[0] / prev2[0] - 1) * 100 if (prev and prev2) else np.nan
            prev_hi = prev[1] if prev else np.nan; prev_lo = prev[2] if prev else np.nan
            seg_tt = tt[ds:de]
            brk = np.where(np.diff(seg_tt) > GAP)[0]
            rb = np.r_[0, brk + 1, de - ds]
            for rk in range(len(rb) - 1):
                rs, re_ = rb[rk], rb[rk + 1]
                L = re_ - rs
                if L < 182:
                    continue
                p0 = ds + rs
                O = oo[p0:p0 + L]; H = hh_[p0:p0 + L]; Lo = ll_[p0:p0 + L]
                C = cc[p0:p0 + L]; V = vv[p0:p0 + L]; T = tt[p0:p0 + L]; TD = td[p0:p0 + L]
                dec = np.arange(60, L - 120)
                if len(dec) == 0:
                    continue
                nrun += 1
                n = L
                dhi_pre = hh_[ds:p0].max() if p0 > ds else -np.inf
                dlo_pre = ll_[ds:p0].min() if p0 > ds else np.inf

                def r(w):
                    out = np.full(n, np.nan); out[w:] = C[w:] / C[:-w] - 1; return out * 100
                ret1, ret3, ret5, ret10, ret15, ret30, ret60 = r(1), r(3), r(5), r(10), r(15), r(30), r(60)
                p1 = np.full(n, np.nan); p1[1:] = C[1:] / C[:-1] - 1
                sd30 = np.full(n, np.nan); sd30[29:] = sv(p1, 30).std(1)
                v5 = np.full(n, np.nan); v5[4:] = sv(V, 5).mean(1)
                v20 = np.full(n, np.nan); v20[19:] = sv(V, 20).mean(1)
                v60 = np.full(n, np.nan); v60[59:] = sv(V, 60).mean(1)[:n - 59]
                lv = np.log1p(v5); lvm = np.full(n, np.nan); lvs = np.full(n, np.nan)
                lvm[59:] = sv(lv, 60).mean(1)[:n - 59]
                lvs[59:] = sv(lv, 60).std(1)[:n - 59]
                hi60 = np.full(n, np.nan); lo60 = np.full(n, np.nan)
                hi60[59:] = sv(H, 60).max(1)[:n - 59]; lo60[59:] = sv(Lo, 60).min(1)[:n - 59]
                upf = np.full(n, np.nan); upf[19:] = sv((p1 > 0).astype(float), 20).mean(1)[:n - 19]
                tv = C * V
                tv60 = np.full(n, np.nan); tv60[59:] = sv(tv, 60).sum(1)[:n - 59]
                pos = (p1 > 0)
                cu = np.zeros(n)
                for zi in range(1, n):
                    cu[zi] = cu[zi - 1] + 1 if pos[zi] else 0
                dlo = np.minimum.accumulate(Lo); dhi = np.maximum.accumulate(H)
                if np.isfinite(dhi_pre):
                    dhi = np.maximum(dhi, dhi_pre); dlo = np.minimum(dlo, dlo_pre)
                tpv = (H + Lo + C) / 3
                vw = np.cumsum(tpv * V) / np.maximum(np.cumsum(V), 1e-9)
                ma = {}
                for w in (5, 20, 60):
                    x = np.full(n, np.nan); x[w - 1:] = sv(C, w).mean(1)[:n - w + 1]; ma[w] = x
                mid = ma[20]
                sd20 = np.full(n, np.nan); sd20[19:] = sv(C, 20).std(1)[:n - 19]
                bbw = 4 * sd20 / np.maximum(mid, 1e-12) * 100
                wm = np.full(n, np.nan); wsd = np.full(n, np.nan)
                sw = sv(bbw, 60)
                wm[59:] = np.nanmean(sw, 1)[:n - 59]; wsd[59:] = np.nanstd(sw, 1)[:n - 59]
                bbsz = (bbw - wm) / (wsd + 1e-9)
                g_ = np.where(p1 > 0, p1, 0.0); l_ = np.where(p1 < 0, -p1, 0.0)
                g14o = np.full(n, np.nan); l14o = np.full(n, np.nan)
                g14o[13:] = sv(g_, 14).mean(1); l14o[13:] = sv(l_, 14).mean(1)
                g14 = g14o; l14 = l14o
                rsi = 100 * g14 / (g14 + l14 + 1e-12)
                hi20p = np.full(n, np.nan); hi60p = np.full(n, np.nan)
                hi20p[20:] = sv(H, 20).max(1)[:n - 20]
                hi60p[60:] = sv(H, 60).max(1)[:n - 60]
                body = C - O
                rng_ = np.maximum(H - Lo, 1e-12)
                wlo = (np.minimum(O, C) - Lo) / rng_
                wup = (H - np.maximum(O, C)) / rng_
                pc = np.r_[np.nan, C[:-1]]
                a14 = np.full(n, np.nan); a14[13:] = sv(rng_, 14).mean(1)[:n - 13]
                tj = np.zeros((n, 13))
                for k in range(12):
                    sh = 60 - k * 5
                    x = np.full(n, np.nan); x[sh:] = C[sh:] / C[:-sh] - 1
                    tj[:, k] = x * 100
                mi = np.clip((T - ts0) // 60, 0, len(m15a) - 1)
                m15 = m15a[mi].astype(np.float64); s15 = s15a[mi].astype(np.float64)
                m60 = m60a[mi].astype(np.float64); s60 = s60a[mi].astype(np.float64)
                br = bra[mi].astype(np.float64)
                if b15a is not None:
                    b15v = b15a[mi].astype(np.float64); b60v = b60a[mi].astype(np.float64)
                else:
                    b15v = m15; b60v = m60
                feat = np.column_stack([
                    ret1[dec], ret3[dec], ret5[dec], ret10[dec], ret15[dec], ret30[dec], ret60[dec],
                    ret5[dec] / (sd30[dec] * np.sqrt(5) * 100 + 1e-9),
                    v5[dec] / (v60[dec] + 1e-12), (lv[dec] - lvm[dec]) / (lvs[dec] + 1e-9),
                    V[dec] / (v60[dec] + 1e-12),
                    (C[dec] - lo60[dec]) / (hi60[dec] - lo60[dec] + 1e-12),
                    (C[dec] / hi60[dec] - 1) * 100, (C[dec] / lo60[dec] - 1) * 100,
                    (hi60[dec] - lo60[dec]) / C[dec] * 100, sd30[dec] * 100, upf[dec],
                    (C[dec] / day_open_px - 1) * 100,
                    (C[dec] - dlo[dec]) / (dhi[dec] - dlo[dec] + 1e-12),
                    np.full(len(dec), gap), TD[dec], br[dec], m15[dec],
                    ret60[dec] - m60[dec], (ret60[dec] - m60[dec]) / (s60[dec] + 1e-9),
                    cu[dec], ret5[dec] - ret15[dec] / 3, np.log10(tv60[dec] + 1.0), np.log10(C[dec]),
                    np.arange(rs, rs + L)[dec].astype(float), np.full(len(dec), pprev_ret),
                    np.log10(tv60[dec] * C[dec] + 1.0),
                    (C[dec] / ma[5][dec] - 1) * 100, (C[dec] / ma[20][dec] - 1) * 100,
                    (C[dec] / ma[60][dec] - 1) * 100,
                    (ma[5][dec] > ma[20][dec]).astype(float) + (ma[20][dec] > ma[60][dec]).astype(float),
                    (C[dec] - mid[dec]) / (2 * sd20[dec] + 1e-12), bbsz[dec], rsi[dec],
                    (C[dec] / hi20p[dec] - 1) * 100, (C[dec] / hi60p[dec] - 1) * 100,
                    (C[dec] / vw[dec] - 1) * 100,
                    body[dec] / np.where(np.isfinite(pc[dec]), pc[dec], C[dec]) * 100,
                    body[dec] / (sd30[dec] * C[dec] + 1e-12), wlo[dec], wup[dec],
                    np.full(len(dec), or15px / day_open_px * 100), (C[dec] - day_open_px) / (or15px + 1e-12),
                    np.full(len(dec), prng),
                    (C[dec] / prev_hi - 1) * 100 if np.isfinite(prev_hi) else np.full(len(dec), np.nan),
                    (C[dec] / prev_lo - 1) * 100 if np.isfinite(prev_lo) else np.full(len(dec), np.nan),
                    b60v[dec], ret60[dec] - b60v[dec], sd20[dec] / C[dec] * 100, a14[dec] / C[dec] * 100,
                    v5[dec] / (v20[dec] + 1e-12), (H[dec] - Lo[dec]) / (sd30[dec] * C[dec] + 1e-12),
                ] + [tj[dec, k] for k in range(13)])
                entry = O[dec + 1]; j = dec + 1
                pad = np.full(HMAX, C[-1])
                hp = np.r_[H, pad]; lp = np.r_[Lo, pad]
                hh = sv(hp, HMAX)[j]; ll = sv(lp, HMAX)[j]
                en = entry[:, None]

                def wmax(w, arr):
                    return sv(np.r_[arr, np.full(w, arr[-1])], w)[j].max(1)

                def wmin(w, arr):
                    return sv(np.r_[arr, np.full(w, arr[-1])], w)[j].min(1)

                def firsthit(bm):
                    return np.where(bm.any(1), bm.argmax(1), 300).astype(np.int16)
                cols = [wmax(30, H) / entry - 1, wmin(30, Lo) / entry - 1, wmax(60, H) / entry - 1,
                        wmin(60, Lo) / entry - 1, wmax(120, H) / entry - 1, wmin(120, Lo) / entry - 1,
                        hh.max(1) / entry - 1, ll.min(1) / entry - 1,
                        C[np.minimum(j + 59, L - 1)] / entry - 1,
                        C[np.minimum(j + 119, L - 1)] / entry - 1,
                        C[np.minimum(j + 239, L - 1)] / entry - 1, entry, V[j]]
                cols.append((j + 239 > L - 1).astype(np.float64))
                for tp in (3, 4, 5, 6):
                    cols.append(firsthit(hh >= en * (1 + tp / 100)))
                for sl in (3, 4):
                    cols.append(firsthit(ll <= en * (1 - sl / 100)))
                cm = np.maximum.accumulate(np.maximum(hh, en), axis=1)
                r_ = np.arange(len(j))
                for d in (2, 3, 4):
                    hit = ll <= cm * (1 - d / 100)
                    kk = np.where(hit.any(1), hit.argmax(1), 300).astype(np.int16)
                    cols.append(kk)
                for d in (2, 3, 4):
                    hit = ll <= cm * (1 - d / 100)
                    kk = np.where(hit.any(1), hit.argmax(1), 300).astype(np.int16)
                    pk = cm[r_, np.clip(kk, 0, HMAX - 1)]
                    cols.append(np.where(kk < 300, pk * (1 - d / 100) / entry - 1,
                                         C[np.minimum(j + 119, L - 1)] / entry - 1))
                out = np.column_stack(cols)
                ok = (np.isfinite(feat).all(1) & np.isfinite(out).all(1) & (entry >= minabs) & (V[j] > 0))
                if ok.sum() == 0:
                    continue
                Fs.append(feat[ok].astype(np.float32)); Ls.append(out[ok].astype(np.float32))
                Ms.append(np.full(int(ok.sum()), si, np.int32))
                MD.append(dd[rs:rs + L][dec][ok].astype(np.int32))
                MT.append(T[dec][ok])
                nj += int(ok.sum())
            prev2 = prev; prev = (cc[de - 1], dh, dl)
        if si % 200 == 0:
            print(" ", si, nj, round(time.time() - t0, 1), flush=True)
    if not Fs:
        print("empty chunk"); return
    F = np.vstack(Fs); Lv = np.vstack(Ls)
    tag = f"{mkt.lower()}_{s0}_{s1}"
    np.savez(PRE + "chunk_" + tag + ".npz", F=F, L=Lv, sym=np.concatenate(Ms),
             day=np.concatenate(MD), ts=np.concatenate(MT))
    print("chunk", tag, "judge", nj, "runs", nrun, "t", round(time.time() - t0, 1), flush=True)


if __name__ == "__main__":
    mode = sys.argv[1]
    if mode == "pass1":
        pass1(sys.argv[2])
    else:
        pass2(sys.argv[2], int(sys.argv[3]), int(sys.argv[4]))
