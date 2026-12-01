#!/usr/bin/env python3
"""P119 — 최종 후보 상세 성적표(보고서용)."""
import json
import sqlite3

import numpy as np

import lib119 as L
from final import episodes, exec_filter, parse_cond, portfolio, rule_mask, split

FINALISTS = {
    "KR": [
        dict(id="KR_PARAB_H72", rule="rng24>=0.21448 & hh24>=-0.0046083", H=72, TP=10),
        dict(id="KR_INDEXDIP_RANGE", rule="idx_r24<=-0.035364 & rng24>=0.21448", H=72, TP=10),
        dict(id="KR_INDEXDIP_PULL", rule="idx_r24<=-0.035364 & hh24<=-0.12355", H=72, TP=10),
        dict(id="KR_INDEXDIP_MA", rule="idx_r24<=-0.035364 & ma24_120<=-0.089345", H=72, TP=10),
        dict(id="KR_BREAK_VR25", rule="hh120>=-0.005 & vr6_24>=2.5", H=72, TP=10),
        dict(id="KR_DROP12_RS", rule="r24<=-0.12 & d_rs5>=-0.03", H=72, TP=10),
    ],
    "US": [
        dict(id="US_INDEXDD_PULL", rule="idx_dd20<=-0.051402 & r24<=-0.067287", H=72, TP=10),
        dict(id="US_IDXR120_PULL", rule="idx_r120<=-0.054815 & c_ma24<=-0.024575", H=72, TP=10),
        dict(id="US_DEEPDISC", rule="d_dd20<=-0.45 & r1>=0.0", H=72, TP=10),
        dict(id="US_DROP18_RS", rule="r24<=-0.18 & d_rs5>=0.0", H=72, TP=10),
    ],
    "UP": [
        dict(id="UP_IDXDIP_MA", rule="idx_r24<=-0.030648 & c_ma24<=-0.039075", H=72, TP=10),
        dict(id="UP_DROP8_GAP", rule="r24<=-0.08 & d_gap>=0.003", H=72, TP=10),
    ],
}


def quarters(ts):
    return (ts.astype("datetime64[s]").astype("datetime64[M]").astype(int) // 3).astype(int)


def detail(market, spec, d, F, ts, sym, valid, cost):
    sp = split(ts)
    m = rule_mask(F, spec["rule"])
    res = dict(**spec)
    for nm in ("dev1", "dev2", "dev", "oos"):
        idx = exec_filter(np.flatnonzero(m & sp[nm] & valid), d)
        n_raw = len(idx)
        idx = episodes(idx, sym, ts, spec["H"])
        net, ex, ets = L.exact(idx, d, spec["H"], spec["TP"], None, cost)
        s = L.summarize(net, ts[idx])
        s["n_raw"] = int(n_raw)
        if len(net) > 5:
            s["portfolio"] = portfolio(net, ts[idx], ets)
            s["hold_bars_med"] = float(np.nanmedian(ex)) if len(ex) else None
            s["trades_per_day"] = float(len(net) / max(len(np.unique(ts[idx] // 86400)), 1))
            s["top5_symbol_share"] = float(np.sort(np.bincount(sym[idx]))[::-1][:5].sum() / len(idx)) if len(idx) else None
            q = quarters(ts[idx])
            qd = {}
            for u in np.unique(q):
                x = net[q == u]
                x = x[np.isfinite(x)]
                if len(x):
                    qd[str(u)] = dict(n=int(len(x)), mean=float(x.mean()))
            s["quarterly"] = qd
        res[nm] = s
    # 손절 대안
    for SL in (3, 5):
        idx = episodes(exec_filter(np.flatnonzero(m & sp["oos"] & valid), d), sym, ts, spec["H"])
        net, _, _ = L.exact(idx, d, spec["H"], spec["TP"], SL, cost)
        res[f"oos_SL{SL}"] = L.summarize(net, ts[idx])
    # 비용 +0.3%p
    idx = episodes(exec_filter(np.flatnonzero(m & sp["oos"] & valid), d), sym, ts, spec["H"])
    net, _, _ = L.exact(idx, d, spec["H"], spec["TP"], None, cost + 0.003)
    res["oos_cost_plus30bp"] = L.summarize(net, ts[idx])
    # 엄격체결
    net_strict = L.exact_strict(idx, d, spec["H"], spec["TP"], None, cost)
    res["oos_strict_fill"] = L.summarize(net_strict, ts[idx])
    # 청산 대안(같은 신호, 다른 목표·지평)
    alt = {}
    for H in L.HORIZONS:
        for TP in (3, 5, 8, 10):
            idxa = episodes(exec_filter(np.flatnonzero(m & sp["oos"] & valid), d), sym, ts, H)
            nn, _, _ = L.exact(idxa, d, H, TP, None, cost)
            s = L.summarize(nn, ts[idxa])
            alt[f"H{H}_TP{TP}"] = dict(n=s.get("n"), mean=s.get("mean"), ci_lo=s.get("ci_lo"),
                                       wr=s.get("win_rate"), ex5=s.get("mean_ex_top5"))
    res["oos_exit_grid"] = alt
    # 플래토
    parts = [p.strip() for p in spec["rule"].split("&")]
    plat = []
    for p in parts:
        feat, op, thr = parse_cond(p)
        for v in (thr * 0.8, thr * 1.2):
            rr = " & ".join([q for q in parts if q != p] + [f"{feat}{op}{v:.6g}"])
            mm = rule_mask(F, rr)
            ii = episodes(exec_filter(np.flatnonzero(mm & sp["oos"] & valid), d), sym, ts, spec["H"])
            nn, _, _ = L.exact(ii, d, spec["H"], spec["TP"], None, cost)
            s = L.summarize(nn, ts[ii])
            plat.append(dict(rule=rr, n=s.get("n"), mean=s.get("mean"), ci_lo=s.get("ci_lo"),
                             ex5=s.get("mean_ex_top5")))
    res["plateau"] = plat
    # 동일 시각 횡단면 평균(시장 베타) 제거
    zz = np.load(f"{L.BASE}feat_{market}.npz", mmap_mode="r")
    valid_all = np.asarray(zz["valid"], bool)
    j = L.HORIZONS.index(spec["H"])
    allnet = np.where(zz["mfe"][:, j] >= spec["TP"] / 100.0, spec["TP"] / 100.0, zz["term"][:, j]) - cost
    allnet = np.where(valid_all, allnet, np.nan)
    ordr = np.argsort(ts[valid_all])
    tv = ts[valid_all][ordr]; av = allnet[valid_all][ordr]
    ut, st = np.unique(tv, return_index=True)
    mavg = np.add.reduceat(av, st) / np.diff(np.append(st, len(av)))
    idxo = episodes(exec_filter(np.flatnonzero(m & sp["oos"] & valid), d), sym, ts, spec["H"])
    neto, _, _ = L.exact(idxo, d, spec["H"], spec["TP"], None, cost)
    pos = np.clip(np.searchsorted(ut, ts[idxo]), 0, len(ut) - 1)
    excess = neto - mavg[pos]
    se = L.summarize(excess[np.isfinite(excess)], ts[idxo][np.isfinite(excess)])
    res["oos_market_neutral"] = dict(n=se.get("n"), mean=se.get("mean"), ci_lo=se.get("ci_lo"),
                                     ci_hi=se.get("ci_hi"), mkt_mean=float(np.nanmean(mavg[pos])))
    so = res["oos"]
    res["gates"] = dict(G1=bool(so.get("mean", 0) > 0),
                        G2=bool(so.get("ci_lo") is not None and so.get("mean", 0) > 0 and so["ci_lo"] > 0),
                        G3=bool(so.get("mean_ex_top5") is not None and so["mean_ex_top5"] > 0),
                        G4=bool(so.get("portfolio") and so["portfolio"]["ret"] > 0))
    res["pass4"] = all(res["gates"].values())
    return res


def main():
    out = {}
    for market, specs in FINALISTS.items():
        con = sqlite3.connect(f"file:{L.DB}?mode=ro", uri=True)
        d = L.load(market, "1h", con)
        con.close()
        z = np.load(f"{L.BASE}feat_{market}.npz", mmap_mode="r")
        F = np.asarray(z["F"]); ts = np.asarray(z["ts"]); sym = np.asarray(z["sym"])
        valid = np.asarray(z["valid"], bool)
        out[market] = []
        for spec in specs:
            r = detail(market, spec, d, F, ts, sym, valid, L.COST[market])
            out[market].append(r)
            o = r["oos"]
            print(f"{market} {spec['id']} {'PASS' if r['pass4'] else '----'} "
                  f"dev {r['dev1'].get('mean',0):+.4f}/{r['dev2'].get('mean',0):+.4f} "
                  f"oos {o.get('mean',0):+.4f} CI[{o.get('ci_lo',0):+.4f},{o.get('ci_hi',0):+.4f}] "
                  f"n{o.get('n')} wr{o.get('win_rate',0):.2f} ex5 {o.get('mean_ex_top5',0):+.4f} "
                  f"port {(o.get('portfolio') or {}).get('ret',0):+.1%} mdd {(o.get('portfolio') or {}).get('mdd',0):+.1%} "
                  f"SL3 {r['oos_SL3'].get('mean',0):+.4f} cost+30 {r['oos_cost_plus30bp'].get('mean',0):+.4f} "
                  f"strict {r['oos_strict_fill'].get('mean',0):+.4f} hold {o.get('hold_bars_med')}", flush=True)
    json.dump(out, open(f"{L.BASE}finalists.json", "w"), ensure_ascii=False)


if __name__ == "__main__":
    main()
