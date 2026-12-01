#!/usr/bin/env python3
"""P116 2단계 — 스윙 급등 사건 센서스. 15분봉 기준, 미래참조 차단(진입 t+1 시가).
사건 정의: 판단봉 t 종가에서 진입(t+1 시가) 후 H시간 내 고가가 진입가 대비 +X% 도달.
"""
import numpy as np, json, sys
sys.path.insert(0, "<WORKSPACE>/research/.p116")
import lib116 as L

P116 = "<WORKSPACE>/research/.p116/"
HS = {"4h": 4 * 3600, "12h": 12 * 3600, "24h": 24 * 3600, "48h": 48 * 3600}
BIN = 900
PRICE_MIN = {"UP": 10.0, "KR": 1000.0, "US": 1.0}


def load(mkt, tag="15m"):
    z = np.load(P116 + f"{mkt}_{tag}.npz")
    return {k: z[k] for k in z.files}


def census(mkt):
    g = load(mkt)
    sym, ts, o, h, l, c, v = g["sym"], g["ts"], g["o"], g["h"], g["l"], g["c"], g["v"]
    st, en = L.seg_bounds(sym)
    Wmax = max(HS.values()) // BIN
    mkt_end = int(ts.max())
    acc = {hn: dict(n=0, ev={5: 0, 8: 0, 10: 0}, fmax=[], fmin=[], ret=[], cens=0) for hn in HS}
    raw = {hn: dict(n=0, ev={5: 0, 8: 0, 10: 0}) for hn in HS}
    sym_ev = {}
    day_of = {}
    per_day_event = {}
    dedup_events = {hn: 0 for hn in HS}
    n_dec = 0
    for a, b in zip(st, en):
        S = sym[a]; M = b - a
        if M < 3:
            continue
        cs = c[a:b].astype(np.float64); hs = h[a:b].astype(np.float64); ls = l[a:b].astype(np.float64)
        os_ = o[a:b].astype(np.float64); vs = v[a:b].astype(np.float64); tt = ts[a:b]
        day = g["day"][a:b]
        # 진입: 다음 봉 시가, 30분 이내
        dt = np.diff(np.r_[tt, tt[-1]])
        can = np.zeros(M, bool)
        can[:-1] = (tt[1:] - tt[:-1]) <= 2 * BIN
        can &= cs >= PRICE_MIN[mkt]
        d = np.flatnonzero(can)
        if len(d) == 0:
            continue
        entry = os_[d + 1]
        for hn, H in HS.items():
            W = H // BIN
            J = d[:, None] + np.arange(1, W + 1)[None, :]
            valid = J < M
            Jc = np.clip(J, 0, M - 1)
            mask = valid & ((tt[Jc] - tt[d][:, None]) <= H)
            fmax = np.where(mask, hs[Jc], -1e9).max(1)
            fmin = np.where(mask, ls[Jc], 1e9).min(1)
            last = np.where(mask, Jc, -1).max(1)
            ret = np.where(last >= 0, cs[np.clip(last, 0, M - 1)], np.nan)
            # 검열: 표본 종료(시장 전체 마지막 봉)에 걸려 미래 창이 잘린 경우만
            cens = (tt[d] + H) > mkt_end
            cens |= (last < 0)
            fx = (fmax / entry - 1) * 100
            fn = (fmin / entry - 1) * 100
            rr = (ret / entry - 1) * 100
            for x in (5, 8, 10):
                raw[hn]["ev"][x] += int((fx >= x).sum())
            raw[hn]["n"] += len(d)
            keep = ~cens
            fx2, fn2, rr2 = fx[keep], fn[keep], rr[keep]
            acc[hn]["n"] += int(keep.sum())
            acc[hn]["cens"] += int((~keep).sum())
            for x in (5, 8, 10):
                acc[hn]["ev"][x] += int((fx2 >= x).sum())
            # 에피소드 단위 사건 수: 같은 종목 H 이내 중복 제거
            di = d[keep]
            ev_bar = fx2 >= 5
            ep = L.ep_ids(np.full(len(di), S, np.int32), tt[di], H)
            nev = len(set(ep[ev_bar].tolist()))
            acc[hn].setdefault("ep5", 0)
            acc[hn]["ep5"] += nev
            acc[hn].setdefault("dec_ep", 0)
            acc[hn]["dec_ep"] += len(set(ep.tolist()))
            # 수집(샘플) 통계
            rng = np.random.default_rng(7)
            n_s = min(len(fx2), 400)
            if n_s > 0:
                sel = rng.choice(len(fx2), n_s, replace=False)
                acc[hn]["fmax"].append(np.round(fx2[sel], 3))
                acc[hn]["fmin"].append(np.round(fn2[sel], 3))
                acc[hn]["ret"].append(np.round(rr2[sel], 3))
            # +5% 사건의 날짜 분포
            for i in np.flatnonzero(ev_bar)[:200]:
                k = f"{day[di[i]]}"
                per_day_event.setdefault(hn, {}).setdefault(str(int(day[di[i]])), 0)
                per_day_event[hn][str(int(day[di[i]]))] += 1
            sym_ev.setdefault(hn, []).append((int(S), int(ev_bar.sum())))
    out = dict(mkt=mkt, bin_sec=BIN, horizons={})
    for hn in HS:
        A = acc[hn]
        fx = np.concatenate(A["fmax"]) if A["fmax"] else np.array([])
        fn = np.concatenate(A["fmin"]) if A["fmin"] else np.array([])
        rr = np.concatenate(A["ret"]) if A["ret"] else np.array([])
        out["horizons"][hn] = dict(
            decisions_strict=A["n"], censored=A["cens"],
            events={f"+{x}%": A["ev"][x] for x in (5, 8, 10)},
            event_rate={f"+{x}%": round(A["ev"][x] / max(A["n"], 1), 4) for x in (5, 8, 10)},
            ep_events_5pct=A.get("ep5"), ep_decisions=A.get("dec_ep"),
            raw_all=raw[hn],
            sample_mean=dict(fmax=round(float(fx.mean()), 3) if len(fx) else None,
                             fmin=round(float(fn.mean()), 3) if len(fn) else None,
                             ret=round(float(rr.mean()), 3) if len(rr) else None,
                             sd_ret=round(float(rr.std()), 3) if len(rr) else None),
            sample_median=dict(fmax=round(float(np.median(fx)), 3) if len(fx) else None,
                               fmin=round(float(np.median(fn)), 3) if len(fx) else None,
                               ret=round(float(np.median(rr)), 3) if len(rr) else None),
            per_day_events=per_day_event.get(hn, {}),
        )
    # 종목명
    names = json.load(open(P116 + f"bars_{mkt}.json"))["symbols"]
    top = {}
    for hn in HS:
        lst = sorted(sym_ev.get(hn, []), key=lambda x: -x[1])[:12]
        top[hn] = dict(named=[[names[int(i)] if int(i) < len(names) else str(i), c] for i, c in lst],
                       total=int(sum(c for _, c in sym_ev.get(hn, []))),
                       top10_share=round(sum(c for _, c in lst[:10]) / max(1, sum(c for _, c in sym_ev.get(hn, []))), 3))
        out["horizons"][hn]["symbol_concentration"] = top[hn]
    json.dump(out, open(P116 + f"census_{mkt}.json", "w"), ensure_ascii=False, indent=1)
    print(json.dumps({k: {kk: vv for kk, vv in v.items() if kk in ("decisions_strict", "event_rate", "ep_events_5pct", "sample_mean")} for k, v in out["horizons"].items()}, ensure_ascii=False))
    return out


if __name__ == "__main__":
    for m in sys.argv[1:]:
        census(m)
