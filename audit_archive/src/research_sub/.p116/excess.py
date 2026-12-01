#!/usr/bin/env python3
"""P116 8단계 — 전조의 시장중립(같은 시각 횡단면) 초과수익: dev/OOS 양쪽 일관성.
롱온리 현금 계좌와 분리해 '신호 자체의 값'을 측정한다."""
import numpy as np, json, sys
sys.path.insert(0, "<WORKSPACE>/research/.p116")
import analyze as A

P116 = "<WORKSPACE>/research/.p116/"
HS = A.HS
FEATS = ["atr14", "dist_hi52", "squeeze", "val_r", "vol_r", "since_hi104", "pos52", "rs_4h",
         "log_liq", "d_ret1", "ma52", "tod_frac", "breadth", "rng_cmp", "up_frac20"]


def run(mkt, H, tp=5):
    hn = A.hn_of(H)
    d, g, ex, ok = A.prep(mkt, H, tp)
    dev = d["is_dev"] & ok
    oos = (~d["is_dev"]) & ok
    out = {}
    for f in FEATS:
        x = d["F"][:, A.FI[f]]
        qs = np.nanpercentile(x[dev], [10, 25, 50, 75, 90])
        tab = {}
        for nm, sel in (("p10", x <= qs[0]), ("p25", x <= qs[1]), ("p50", x <= qs[2]),
                        ("p75", x <= qs[3]), ("p90", x <= qs[4]), ("top10", x >= qs[4])):
            row = {}
            for tag, base in (("dev", dev), ("oos", oos)):
                m = sel & base
                if m.sum() < 200:
                    continue
                ii = A.ep_first(m, d["sym"], d["ts"], H)
                row[tag] = dict(ex=round(float(np.nanmean(ex[ii])), 3), raw=round(float(np.nanmean(g[ii])), 3),
                                n_ep=int(len(ii)), ev=round(float(np.nanmean((A.policy(d[hn], H, tp)[ii] > 0))), 3))
            tab[nm] = row
        out[f] = tab
    return out


if __name__ == "__main__":
    import os
    fp = P116 + "excess.json"
    res = json.load(open(fp)) if os.path.exists(fp) else {}
    for mkt in sys.argv[1].split(","):
        res[mkt] = {}
        for hn, H in HS.items():
            res[mkt][hn] = run(mkt, H)
            print(mkt, hn, "done", flush=True)
    json.dump(res, open(P116 + "excess.json", "w"), ensure_ascii=False, indent=1)
