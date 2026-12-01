#!/usr/bin/env python3
"""P116 12단계 — 발굴된 시장중립 전조(상대약세/상승봉비율/레인지압축)를 장세 게이트와 결합해
현금 계좌 절대수익이 되는지 확인. 게이트 임계값은 개발 반기에서만 정한다."""
import numpy as np, json, sys
sys.path.insert(0, "<WORKSPACE>/research/.p116")
import analyze as A
import lib116 as L

P116 = "<WORKSPACE>/research/.p116/"
HS = A.HS
CANDS = {
    "KR": [("rs_4h", "le", "4h"), ("rs_4h", "le", "24h"), ("rs_4h", "le", "48h")],
    "US": [("up_frac20", "ge", "4h"), ("up_frac20", "ge", "24h"), ("up_frac20", "ge", "48h")],
    "UP": [("rng_cmp", "le", "48h"), ("atr14", "ge", "4h")],
}


def run(mkt, f, d, hn, tp, gate=None):
    H = HS[hn]
    dat, g, ex, ok = A.prep(mkt, H, tp)
    F, sym, ts, day = dat["F"], dat["sym"], dat["ts"], dat["day"]
    dev = dat["is_dev"]
    x = F[:, A.FI[f]]
    q = np.nanpercentile(x[dev & ok], 10 if d == "le" else 90)
    m = ((x <= q) if d == "le" else (x >= q)) & ok
    res = {"mkt": mkt, "f": f, "dir": d, "H": hn, "tp": tp, "q": round(float(q), 4)}
    if gate:
        gf, gd, gq = gate
        gx = F[:, A.FI[gf]]
        gthr = np.nanpercentile(gx[dev & ok], gq)
        gm = (gx >= gthr) if gd == "ge" else (gx <= gthr)
        m = m & gm
        res["gate"] = [gf, round(float(gthr), 3)]
    for tag, base in (("dev", dev), ("oos", ~dev)):
        ii = A.ep_first(m & base, sym, ts, H)
        if len(ii) < 10:
            res[tag] = {"n": len(ii)}
            continue
        v = g[ii]
        st = A.stats(v, day[ii], sym[ii], ts[ii], H)
        st["win"] = round(float((v > 0).mean()), 3)
        st["ex"] = round(float(np.nanmean(ex[ii])), 3)
        res[tag] = st
        tr = L.fifo(sym, day, ts, m & base, hold_sec=H, budget=10, slots=3, cooldown=H)
        if len(tr) >= 5:
            vv = g[tr]
            f2 = A.stats(vv, day[tr], sym[tr], ts[tr], H)
            f2["win"] = round(float((vv > 0).mean()), 3)
            res[tag]["fifo"] = {k: f2.get(k) for k in ("n", "mean", "win", "ci_ep", "top3")}
    return res


if __name__ == "__main__":
    out = []
    gates = [None, ("breadth", "ge", 50), ("mkt_4h", "ge", 50), ("breadth", "ge", 70)]
    for mkt, lst in CANDS.items():
        for f, d, hn in lst:
            for tp in (5, 8):
                for gt in gates:
                    r = run(mkt, f, d, hn, tp, gt)
                    out.append(r)
                    print(mkt, hn, f, d, "tp", tp, "gate", gt, "dev", r.get("dev", {}).get("mean"), r.get("dev", {}).get("n"),
                          "| oos", r.get("oos", {}).get("mean"), r.get("oos", {}).get("n"), "win", r.get("oos", {}).get("win"),
                          "fifo", r.get("oos", {}).get("fifo", {}).get("mean"), flush=True)
    json.dump(out, open(P116 + "gate_combo.json", "w"), ensure_ascii=False, indent=1)
