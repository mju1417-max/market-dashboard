#!/usr/bin/env python3
"""P116 4단계 — 스윙 전조 역추출(해부) 및 dev→OOS 규칙 탐색.
정책: TP(5/8/10) 무손절 / TP+SL(3/5) / 시간청산. 비용 차감 후, 같은 시각 횡단면 초과로 판정.
에피소드 = 같은 종목 보유기간 H 내 중복 베팅 1건.
"""
import numpy as np, json, sys
sys.path.insert(0, "<WORKSPACE>/research/.p116")
import lib116 as L

P116 = "<WORKSPACE>/research/.p116/"
HS = {"4h": 4 * 3600, "12h": 12 * 3600, "24h": 24 * 3600, "48h": 48 * 3600}
COST = {"UP": 0.40, "KR": 0.40, "US": 0.234}
LB = ["fmax", "fmin", "ret", "ktp5", "ktp8", "ktp10", "ksl3", "ksl5", "cens"]
LI = {n: i for i, n in enumerate(LB)}
FN = ["ret1h", "ret4h", "ret1d", "ret2d", "ret4d", "ma20", "ma52", "ma104", "ma_slope",
      "bbw20", "squeeze", "atr14", "rng_cmp", "vol_r", "val_r", "dist_hi52", "dist_hi104",
      "since_hi104", "dist_lo52", "pos52", "up_frac20", "consec_up", "tod_frac",
      "rs_4h", "z_4h", "mkt_4h", "breadth", "log_liq", "gap_open", "d_ret1", "d_ret3",
      "d_dist_hi20", "d_vol_r", "d_atr"]
FI = {n: i for i, n in enumerate(FN)}


def load(mkt):
    z = np.load(P116 + f"ds_{mkt}.npz")
    d = dict(F=z["F"], sym=z["sym"], ts=z["ts"], day=z["day"], tod=z["tod_bin"])
    for hn in HS:
        d[hn] = z[f"lab_{hn}"]
    days = np.unique(d["day"])
    half = len(days) // 2
    d["dev_days"] = days[:half]
    d["oos_days"] = days[half:]
    d["is_dev"] = np.isin(d["day"], d["dev_days"])
    return d


def policy(lab, H, tp, sl=None):
    """비용 전 gross %, code. 같은 봉 TP/SL 동시 → SL 우선."""
    W = H // 900
    kt = lab[:, LI[f"ktp{tp}"]]
    hit_tp = kt < 999
    if sl is None:
        g = np.where(hit_tp, float(tp), lab[:, LI["ret"]])
        return g
    ks = lab[:, LI[f"ksl{sl}"]]
    hit_sl = (ks < 999) & ~(hit_tp & (kt < ks))
    hit_tp2 = hit_tp & (kt < ks)
    return np.where(hit_tp2, float(tp), np.where(hit_sl, -float(sl), lab[:, LI["ret"]]))


_CACHE = {}


def prep(mkt, H, tp, sl=None, min_liq=None):
    if mkt not in _CACHE:
        _CACHE[mkt] = load(mkt)
    d = _CACHE[mkt]
    g = policy(d[hn_of(H)], H, tp, sl) - COST[mkt]
    cens = d[hn_of(H)][:, LI["cens"]] > 0
    g[cens] = np.nan
    ok = np.isfinite(g)
    if min_liq is not None:
        ok &= d["F"][:, FI["log_liq"]] >= min_liq
    # 같은 시각 횡단면 평균(정책 동일)
    key = (d["day"] - int(d["day"].min())) * 96 + d["tod"]
    kk = int(key.max()) + 1
    s = np.bincount(key[ok], weights=g[ok], minlength=kk)
    n = np.bincount(key[ok], minlength=kk)
    bm = np.divide(s, n, out=np.full(kk, 0.0), where=n > 0)
    ex = g - bm[key]
    return d, g, ex, ok


def hn_of(H):
    for k, v in HS.items():
        if v == H:
            return k


def ep_first(mask, sym, ts, H):
    """규칙 충족 신호를 에피소드(같은 종목 H)당 1건(시간순 첫)으로."""
    idx = np.flatnonzero(mask)
    if len(idx) == 0:
        return idx
    o = idx[np.lexsort((ts[idx], sym[idx]))]
    so = sym[o]; to = ts[o]
    newep = np.r_[True, (so[1:] != so[:-1]) | (np.diff(to) > H)]
    return o[newep]


def stats(vals, day, sym=None, ts=None, H=None):
    if len(vals) == 0:
        return {"n": 0}
    d = dict(n=int(len(vals)), mean=round(float(vals.mean()), 4), med=round(float(np.median(vals)), 3),
             win=round(float((vals > 0).mean()), 3), sd=round(float(vals.std()), 3))
    lo, hi = L.boot(vals, day)
    d["ci_day"] = [None if lo is None else round(lo, 4), None if hi is None else round(hi, 4)]
    if sym is not None and ts is not None and H:
        ep = L.ep_ids(sym, ts, H)
        lo, hi = L.boot(vals, ep)
        d["ci_ep"] = [None if lo is None else round(lo, 4), None if hi is None else round(hi, 4)]
        d["n_ep"] = int(len(np.unique(ep)))
    s = np.sort(vals)
    if len(s) > 3:
        d["top3"] = round(float(s[:-3].mean()), 4)
    if len(s) > 5:
        d["top5"] = round(float(s[:-5].mean()), 4)
    ud = np.unique(day)
    d["n_days"] = int(len(ud))
    dm = np.array([vals[day == u].mean() for u in ud])
    d["pos_days"] = int((dm > 0).sum())
    d["day_means"] = {str(int(x)): round(float(v), 3) for x, v in zip(ud, dm)}
    if len(ud) > 5:
        worst = np.argsort(-dm)[:5]
        keep = np.ones(len(vals), bool)
        for k in worst:
            keep &= day != ud[k]
        if keep.sum() > 3:
            d["top5day"] = round(float(vals[keep].mean()), 4)
    return d


def anatomy(mkt, H, tp=5):
    d, g, ex, ok = prep(mkt, H, tp)
    hn = hn_of(H)
    lab = d[hn]
    out = {}
    ev = (lab[:, LI["fmax"]] >= tp) & ok
    out["uncond"] = stats(g[ok], d["day"][ok], d["sym"][ok], d["ts"][ok], H)
    out["uncond_ep"] = stats(g[ep_first(ok, d["sym"], d["ts"], H)], d["day"][ep_first(ok, d["sym"], d["ts"], H)],
                             d["sym"][ep_first(ok, d["sym"], d["ts"], H)], d["ts"][ep_first(ok, d["sym"], d["ts"], H)], H)
    out["event_rate"] = round(float(ev[ok].mean()), 4)
    # 특징별 AUC·분위 사건률 (dev/OOS)
    feats = {}
    for f in FN:
        x = d["F"][:, FI[f]]
        a_dev = L.auc(x[ok & d["is_dev"]], ev[ok & d["is_dev"]])
        a_oos = L.auc(x[ok & ~d["is_dev"]], ev[ok & ~d["is_dev"]])
        xd = x[ok & d["is_dev"]]
        if np.isfinite(xd).sum() < 500:
            continue
        q = np.nanpercentile(xd, [10, 25, 50, 75, 90])
        evd = ev[ok & d["is_dev"]]
        eo = ev[ok & ~d["is_dev"]]
        xo = x[ok & ~d["is_dev"]]
        tab = {}
        for nm, sel_d, sel_o in [("p10", xd <= q[0], xo <= q[0]), ("p25", xd <= q[1], xo <= q[1]),
                                 ("p50", xd <= q[2], xo <= q[2]), ("p75", xd <= q[3], xo <= q[3]),
                                 ("p90", xd <= q[4], xo <= q[4])]:
            tab[nm] = [round(float(evd[sel_d].mean()), 4) if sel_d.sum() else None,
                       round(float(eo[sel_o].mean()), 4) if sel_o.sum() else None]
        # 최고 분위(상위 10%) 사건률
        tab["top10"] = [round(float(evd[xd >= q[4]].mean()), 4), round(float(eo[xo >= q[4]].mean()), 4)]
        feats[f] = dict(auc_dev=None if a_dev is None else round(a_dev, 3),
                        auc_oos=None if a_oos is None else round(a_oos, 3), ev=tab)
    out["features"] = feats
    # 시간대(개장 후 15분 빈) 사건률
    tod = d["tod"]
    tt = {}
    for b in range(0, 96, 4):
        m = ok & (tod // 4 == b // 4)
        if m.sum() > 100:
            tt[str(b * 15)] = [round(float(ev[m].mean()), 4), round(float(g[m].mean()), 3)]
    out["tod"] = tt
    out["uncond_by_tod"] = {k: v[1] for k, v in tt.items()}
    return out


def mine(mkt, H, tp=5, sl=None, top_single=20, top_pair=12, min_ep_dev=25, min_ep_pair=20, nq=9):
    d, g, ex, ok = prep(mkt, H, tp, sl)
    hn = hn_of(H)
    lab = d[hn]
    ev = (lab[:, LI["fmax"]] >= tp)
    dev = d["is_dev"] & ok
    oos = (~d["is_dev"]) & ok
    ndev = int(dev.sum())
    res = {"mkt": mkt, "H": hn_of(H), "tp": tp, "sl": sl, "n_dev": ndev, "n_oos": int(oos.sum())}
    rows = []
    for f in FN:
        x = d["F"][:, FI[f]]
        xd = x[dev]
        if np.isfinite(xd).sum() < 2000:
            continue
        qs = np.nanpercentile(xd, [10, 20, 30, 40, 50, 60, 70, 80, 90] if nq == 9 else
                             ([10, 25, 50, 75, 90] if nq == 5 else [20, 50, 80]))
        for qi, q in enumerate(qs):
            for dirn in ("le", "ge"):
                m = dev & ((x <= q) if dirn == "le" else (x >= q))
                idx = ep_first(m, d["sym"], d["ts"], H)
                if len(idx) < min_ep_dev:
                    continue
                v = g[idx]
                vx = ex[idx]
                rows.append(dict(f=f, q=round(float(q), 4), dir=dirn, n_dev=len(idx),
                                 dev=round(float(v.mean()), 4), dev_ex=round(float(vx.mean()), 4),
                                 dev_win=round(float((v > 0).mean()), 3),
                                 dev_ev=round(float(ev[idx].mean()), 4)))
    rows.sort(key=lambda r: -r["dev_ex"])
    res["n_rules"] = len(rows)
    res["top_dev"] = rows[:top_single]
    # OOS 평가
    oos_rows = []
    for r in rows[:top_single]:
        x = d["F"][:, FI[r["f"]]]
        m = oos & ((x <= r["q"]) if r["dir"] == "le" else (x >= r["q"]))
        idx = ep_first(m, d["sym"], d["ts"], H)
        if len(idx) < 5:
            continue
        st = stats(g[idx], d["day"][idx], d["sym"][idx], d["ts"][idx], H)
        stx = stats(ex[idx], d["day"][idx])
        oos_rows.append(dict(rule=r, oos_n=st["n"], oos=st["mean"], oos_ex=stx["mean"],
                             ci_ep=st.get("ci_ep"), top3=st.get("top3"), top5day=st.get("top5day"),
                             oos_ev=round(float(ev[idx].mean()), 4), pos_days=st.get("pos_days"), n_days=st.get("n_days")))
    res["single_oos"] = oos_rows
    # 조건쌍: dev 상위 단일의 특징 10개 × 임계값
    seen = []
    for r in rows:
        if r["f"] not in [s["f"] for s in seen]:
            seen.append(r)
        if len(seen) >= 10:
            break
    pairs = []
    for i in range(len(seen)):
        for j in range(i + 1, len(seen)):
            a, b = seen[i], seen[j]
            xa, xb = d["F"][:, FI[a["f"]]], d["F"][:, FI[b["f"]]]
            ma = (xa <= a["q"]) if a["dir"] == "le" else (xa >= a["q"])
            mb = (xb <= b["q"]) if b["dir"] == "le" else (xb >= b["q"])
            m = dev & ma & mb
            idx = ep_first(m, d["sym"], d["ts"], H)
            if len(idx) < min_ep_pair:
                continue
            pairs.append(dict(a=a["f"], aq=a["q"], ad=a["dir"], b=b["f"], bq=b["q"], bd=b["dir"],
                              n_dev=len(idx), dev=round(float(g[idx].mean()), 4),
                              dev_ex=round(float(ex[idx].mean()), 4),
                              dev_win=round(float((g[idx] > 0).mean()), 3)))
    pairs.sort(key=lambda r: -r["dev_ex"])
    res["n_pairs"] = len(pairs)
    res["top_pairs_dev"] = pairs[:12]
    po = []
    for r in pairs[:top_pair]:
        xa, xb = d["F"][:, FI[r["a"]]], d["F"][:, FI[r["b"]]]
        ma = (xa <= r["aq"]) if r["ad"] == "le" else (xa >= r["aq"])
        mb = (xb <= r["bq"]) if r["bd"] == "le" else (xb >= r["bq"])
        idx = ep_first(oos & ma & mb, d["sym"], d["ts"], H)
        if len(idx) < 5:
            continue
        st = stats(g[idx], d["day"][idx], d["sym"][idx], d["ts"][idx], H)
        stx = stats(ex[idx], d["day"][idx])
        po.append(dict(rule=r, oos_n=st["n"], oos=st["mean"], oos_ex=stx["mean"], ci_ep=st.get("ci_ep"),
                       top3=st.get("top3"), top5day=st.get("top5day"), pos_days=st.get("pos_days")))
    res["pair_oos"] = po
    return res


if __name__ == "__main__":
    cmd = sys.argv[1]
    mkts = sys.argv[2].split(",")
    H = int(sys.argv[3]) * 3600
    tp = int(sys.argv[4]) if len(sys.argv) > 4 else 5
    sl = int(sys.argv[5]) if len(sys.argv) > 5 and sys.argv[5] != "none" else None
    out = {}
    for m in mkts:
        if cmd == "anatomy":
            out[m] = anatomy(m, H, tp)
        else:
            out[m] = mine(m, H, tp, sl)
        print(m, "done", flush=True)
    tag = f"{cmd}_{'-'.join(mkts)}_{sys.argv[3]}h_tp{tp}{'_sl'+str(sl) if sl else ''}"
    json.dump(out, open(P116 + tag + ".json", "w"), ensure_ascii=False, indent=1)
    print("wrote", tag)
