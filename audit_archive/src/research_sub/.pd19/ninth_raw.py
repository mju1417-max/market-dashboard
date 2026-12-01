#!/usr/bin/env python3
"""9차 통합 실측 (raw): ① 전방 60분 요구로 인한 후보 제외의 정보누출 검사
② ACCEL 신호 0/1/3/5/10분 지연 × 고가/종가 TP × 거래비용 민감도.
읽기 전용(mode=ro). 산출: research/.pd19/ninth_raw.json
"""
import sys, json, time, collections
import numpy as np
sys.path.insert(0, "<WORKSPACE>/research/.pd19")
import panel as P

CFG = {"UP": dict(noise=10.0, floor=1e9, sess=["24h"]),
       "KR": dict(noise=1000.0, floor=5e7, sess=["reg"]),
       "US": dict(noise=1.0, floor=1e5, sess=["reg"])}


def sess_of(mkt, ts):
    if mkt == "US":
        tod = ((ts - 5 * 3600) % 86400) // 60
        s = np.full(len(ts), "out", dtype="U3")
        s[(tod >= 240) & (tod < 570)] = "pre"
        s[(tod >= 570) & (tod <= 960)] = "reg"
        s[(tod > 960) & (tod <= 1200)] = "aft"
        return s
    if mkt == "KR":
        tod = ((ts + 9 * 3600) % 86400) // 60
        return np.where((tod >= 540) & (tod <= 930), "reg", "out").astype("U3")
    return np.full(len(ts), "24h", dtype="U3")


def run(mkt):
    t0 = time.time()
    cfg = CFG[mkt]
    data = P.load_market(mkt)
    names = sorted(data)
    # 시장 전체를 종목별 1개 배열로 이어붙인다(구간 경계 표시 포함)
    TS, O, H, L_, C, TV, LEFT, SYM = [], [], [], [], [], [], [], []
    off = 0
    for si, sym in enumerate(names):
        a = data[sym]
        segs = P.segments(a["ts"])
        for (s, e) in segs:
            n = e - s
            TS.append(a["ts"][s:e]); O.append(a["o"][s:e]); H.append(a["h"][s:e]); L_.append(a["l"][s:e])
            C.append(a["c"][s:e]); TV.append(a["tv"][s:e])
            LEFT.append(np.arange(n - 1, -1, -1, dtype=np.int32))
            SYM.append(np.full(n, si, dtype=np.int32))
            off += n
    ts = np.concatenate(TS); o = np.concatenate(O); h = np.concatenate(H); l = np.concatenate(L_)
    c = np.concatenate(C); tv = np.concatenate(TV); left = np.concatenate(LEFT); sym = np.concatenate(SYM)
    n = len(ts)
    del TS, O, H, L_, C, TV, LEFT, SYM
    # 과거 60봉이 같은 구간 안에 있는 지점만 후보(원 실험과 동일 규칙)
    pv = np.concatenate([[0.0], np.cumsum(tv)])
    r5 = np.full(n, np.nan); r15 = np.full(n, np.nan); r60 = np.full(n, np.nan)
    prior15 = np.full(n, np.nan); tv60 = np.full(n, np.nan)
    okpast = np.zeros(n, dtype=bool)
    # 구간 시작 위치: left가 (n-1)로 점프하는 지점
    starts = np.where(np.concatenate([[True], left[1:] > left[:-1]]))[0]
    for s0 in starts:
        # 구간 끝 = left==0 인 위치
        e0 = s0 + int(left[s0])
        idx = np.arange(s0 + 60, e0 + 1)
        if len(idx) == 0:
            continue
        okpast[idx] = True
        r5[idx] = c[idx] / np.maximum(c[idx - 5], 1e-12) - 1.0
        r15[idx] = c[idx] / np.maximum(c[idx - 15], 1e-12) - 1.0
        r60[idx] = c[idx] / np.maximum(c[idx - 60], 1e-12) - 1.0
        prior15[idx] = c[idx - 5] / np.maximum(c[idx - 20], 1e-12) - 1.0
        tv60[idx] = pv[idx + 1] - pv[idx - 59]
    sess = sess_of(mkt, ts)
    base = okpast & (c >= cfg["noise"]) & (tv60 >= cfg["floor"]) & np.isin(sess, cfg["sess"])
    accel = base & (r5 >= 0.02) & (r5 >= 2 * prior15)
    sig = np.where(accel)[0]
    res = dict(market=mkt, n_bars=int(n), n_sym=len(names), n_sig=int(len(sig)),
               build_s=None, leak={}, delay={})
    if len(sig) == 0:
        return res
    # 세션일
    if mkt == "US":
        x = ts - 5 * 3600
        day = (x // 86400) - (((x % 86400) // 60) < 240).astype(np.int64)
        tod = ((ts - 5 * 3600) % 86400) // 60
    else:
        day = (ts + 9 * 3600) // 86400
        tod = ((ts + 9 * 3600) % 86400) // 60
    d_sig = day[sig]
    days = np.unique(d_sig)
    res["days"] = int(len(days)); res["sig_per_day"] = round(len(sig) / len(days), 2)
    # 구간 끝 위치
    seg_end = np.empty(n, dtype=np.int64)
    for s0 in starts:
        e0 = min(s0 + int(left[s0]), n - 1)
        seg_end[s0:e0 + 1] = e0
    full = left >= 60
    partial = ~full
    HZ = (10, 20, 30, 40, 50, 60)
    fmax_h = {z: np.full(len(sig), np.nan) for z in HZ}
    for j, k in enumerate(sig):
        e0 = seg_end[k]
        if k + 1 > e0:
            continue
        for z in HZ:
            hi = min(k + z, e0)
            if hi >= k + 1:
                fmax_h[z][j] = h[k + 1:hi + 1].max() / c[k] - 1.0
    fmax_avail = fmax_h[60].copy()
    ps = partial[sig]
    res["leak"] = dict(
        n_full=int(full[sig].sum()), n_partial=int(ps.sum()),
        partial_share=round(float(ps.mean()), 4),
        full_hit5=round(float(np.nanmean(fmax_avail[~ps] >= 0.05)), 4),
        partial_hit5=round(float(np.nanmean(fmax_avail[ps] >= 0.05)), 4) if ps.any() else None,
        partial_censored=int(np.isnan(fmax_avail[ps]).sum()) if ps.any() else None,
        partial_fwd_max_mean=round(float(np.nanmean(fmax_avail[ps])), 5) if ps.any() else None,
        full_fwd_max_mean=round(float(np.nanmean(fmax_avail[~ps])), 5),
        full_fwd_max_p90=round(float(np.nanpercentile(fmax_avail[~ps], 90)), 4),
        partial_tail_median=int(np.median(left[sig][ps])) if ps.any() else None,
        partial_tail_hist=sorted(collections.Counter((left[sig][ps] // 10 * 10).tolist()).items()),
    )
    # 지평 길이를 맞춘 비교: 부분 신호는 자기 가용 길이(tail), 전체 신호는 같은 지평
    tl = left[sig]
    buckets = [(0, 10), (10, 20), (20, 30), (30, 40), (40, 50), (50, 60)]
    matched = []
    for lo, hi in buckets:
        m = ps & (tl > lo) & (tl <= hi)
        if not m.any():
            continue
        z = min(hi, 60)
        matched.append(dict(tail_bucket=[lo, hi], n=int(m.sum()),
                            partial_hit=round(float(np.nanmean(fmax_h[z][m] >= 0.05)), 4),
                            full_same_horizon=round(float(np.nanmean(fmax_h[z][~ps] >= 0.05)), 4),
                            full_same_horizon_mean=round(float(np.nanmean(fmax_h[z][~ps])), 5)))
    res["leak"]["matched_horizon"] = matched
    # 시간대별 부분 비중
    hp = collections.defaultdict(lambda: [0, 0])
    for k, p in zip(tod[sig], ps):
        hh = int(k) // 60
        hp[hh][0] += 1; hp[hh][1] += int(p)
    res["hour_partial"] = {str(k): v for k, v in sorted(hp.items())}
    # 이미 급등중 비율
    res["ignited_share"] = round(float((r60[sig] >= 0.03).mean()), 4)
    res["r60_median"] = round(float(np.nanmedian(r60[sig])), 4)

    # ── 지연·TP·비용
    gross_store = {}
    for d in (0, 1, 3, 5, 10):
        ok = full & (left >= 60 + d)
        s = sig[ok[sig]]
        if len(s) == 0:
            continue
        ent = c[s + d]
        for mode in ("high", "close"):
            ktp = np.full(len(s), 30000, dtype=np.int32)
            ksl = np.full(len(s), 30000, dtype=np.int32)
            tpser = h if mode == "high" else c
            for off in range(1, 61):
                hh = tpser[s + d + off]; ll = l[s + d + off]
                m1 = (hh >= ent * 1.05) & (ktp > 29000)
                ktp[m1] = off
                m2 = (ll <= ent * 0.97) & (ksl > 29000)
                ksl[m2] = off
            exitp = c[s + d + 60]
            gross = np.where(ktp < ksl, 5.0,
                    np.where(ksl < ktp, -3.0, (exitp / ent - 1.0) * 100.0))
            gross_store[(d, mode)] = (gross, ktp, ksl)
    for (d, mode), (gross, ktp, ksl) in gross_store.items():
        arr = gross
        for cost in (0.0, 0.1, 0.2, 0.41):
            if cost and not (mode == "high" and d in (0, 3)):
                continue
            net = arr - cost
            key = f"d{d}_{mode}_c{cost}"
            res["delay"][key] = dict(
                n=int(len(arr)), mean_net=round(float(net.mean()), 3),
                median_net=round(float(np.median(net)), 3),
                hit5=round(float((ktp < ksl).mean()), 4),
                sl=round(float((ksl < ktp).mean()), 4),
                both=round(float(((ktp < 29000) & (ksl < 29000) & (ktp == ksl)).mean()), 4),
                winrate=round(float((net > 0).mean()), 4),
                hold_med=float(np.median(np.minimum(np.minimum(ktp, ksl), 60))),
            )
    res["build_s"] = round(time.time() - t0, 1)
    return res


if __name__ == "__main__":
    res = {}
    for m in (sys.argv[1:] or ["UP", "KR", "US"]):
        res[m] = run(m)
        r = res[m]
        print(m, "sig", r.get("n_sig"), "days", r.get("days"), "leak", r.get("leak"), flush=True)
        print("   d0h", r["delay"].get("d0_high_c0.0"), "d3h", r["delay"].get("d3_high_c0.0"), flush=True)
    json.dump(res, open("<WORKSPACE>/research/.pd19/ninth_raw.json", "w"), ensure_ascii=False, indent=1)
    print("saved")
