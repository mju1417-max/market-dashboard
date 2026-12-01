#!/usr/bin/env python3
"""P116 7단계 — 손익분기 적중률·검출력·전조 십분위 경제성."""
import numpy as np, json, sys
sys.path.insert(0, "<WORKSPACE>/research/.p116")
import analyze as A
import lib116 as L

P116 = "<WORKSPACE>/research/.p116/"
HS = A.HS


def one(mkt, H, tp):
    hn = A.hn_of(H)
    d = A._CACHE.get(mkt) or A.load(mkt)
    A._CACHE[mkt] = d
    lab = d[hn]
    cens = np.nan_to_num(lab[:, 8], nan=1).astype(bool)
    ok = ~cens
    gp = A.policy(lab, H, tp)
    g = gp - A.COST[mkt]
    hit = lab[:, A.LI[f"ktp{tp}"]] < 999
    dev = d["is_dev"] & ok
    oos = (~d["is_dev"]) & ok
    out = {}
    for tag, sel in (("dev", dev), ("oos", oos)):
        p = float(hit[sel].mean())
        mm = float(np.nanmean(gp[sel & ~hit]))
        pstar = (A.COST[mkt] - mm) / (tp - mm)
        out[tag] = dict(n=int(sel.sum()), p=round(p, 4), mu_miss=round(mm, 3), p_star=round(pstar, 4),
                        mean_net=round(float(np.nanmean(g[sel])), 3),
                        win=round(float(np.nanmean(g[sel] > 0)), 3))
    # ATR 십분위(개발 기준 임계값 고정)
    a = d["F"][:, A.FI["atr14"]]
    qs = np.nanpercentile(a[dev], [10, 20, 30, 40, 50, 60, 70, 80, 90])
    dec = {}
    for i, q in enumerate(qs):
        sel = (a <= q) & ok
        for tag, base in (("dev", dev), ("oos", oos)):
            s2 = sel & base
            if s2.sum() < 50:
                continue
            ii = A.ep_first(s2, d["sym"], d["ts"], H)
            dec.setdefault(f"D{i+1}", {})[tag] = dict(
                ev=round(float(hit[s2].mean()), 4), mean=round(float(np.nanmean(g[s2])), 3),
                win=round(float(np.nanmean(g[s2] > 0)), 3), n_ep=int(len(ii)),
                ex=round(float(np.nanmean((g - np.nanmean(g[s2]) * 0)[s2] - 0)), 3) if False else None)
    out["atr_deciles"] = dec
    # 검출력
    ii = A.ep_first(oos, d["sym"], d["ts"], H)
    v = g[ii]
    v = v[np.isfinite(v)]
    sd = float(v.std()) if len(v) > 5 else None
    lo, hi = L.boot(v, d["day"][ii][np.isfinite(g[ii])]) if len(v) > 5 else (None, None)
    se_boot = (hi - lo) / 3.92 if lo is not None else None
    n = len(v)
    se_naive = sd / np.sqrt(n) if (sd and n) else None
    deff = (se_boot / se_naive) ** 2 if (se_boot and se_naive) else None
    holds_per_day = 1.0 if H <= 4 * 3600 else (6.5 / (H / 3600.0))
    tpd = 3 * holds_per_day
    out["power"] = dict(n_oos_ep=n, sd=round(sd, 3) if sd else None,
                        ci=[[None if lo is None else round(lo, 3), None if hi is None else round(hi, 3)]],
                        se_naive=round(se_naive, 4) if se_naive else None,
                        se_boot=round(se_boot, 4) if se_boot else None,
                        deff=round(deff, 2) if deff else None,
                        trades_per_day=round(tpd, 2),
                        n_needed_1pct=round((2.8 ** 2) * (sd ** 2) / 1.0 ** 2 * (deff or 1)) if sd else None,
                        n_needed_2pct=round((2.8 ** 2) * (sd ** 2) / 2.0 ** 2 * (deff or 1)) if sd else None)
    pw = out["power"]
    # 일 단위 검출력: 하루 평균의 횡단면 분산이 진짜 표본 단위
    di = ii[np.isfinite(g[ii])]
    dm = np.array([np.nanmean(g[di][d["day"][di] == u]) for u in np.unique(d["day"][di])])
    sd_day = float(dm.std(ddof=1)) if len(dm) > 2 else None
    pw["n_days_oos"] = int(len(dm)); pw["sd_day"] = round(sd_day, 3) if sd_day else None
    pw["day_means"] = [round(float(x), 3) for x in dm]
    if sd_day:
        pw["mde_now"] = round(2.8 * sd_day / np.sqrt(len(dm)), 3)
        for e in (0.5, 1.0, 2.0):
            pw[f"days_needed_{e}"] = round((2.8 * sd_day / e) ** 2, 1)
    return out


if __name__ == "__main__":
    res = {}
    for mkt in sys.argv[1].split(","):
        res[mkt] = {}
        for hn, H in HS.items():
            res[mkt][hn] = {f"tp{tp}": one(mkt, H, tp) for tp in (5, 8, 10)}
            print(mkt, hn, json.dumps(res[mkt][hn]["tp5"]["power"], ensure_ascii=False), flush=True)
    json.dump(res, open(P116 + "power.json", "w"), ensure_ascii=False, indent=1)
    print("done")
