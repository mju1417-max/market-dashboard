#!/usr/bin/env python3
"""P121 3단계 — 최종 후보 상세 검증(개발/OOS·비용·체결 민감도·시장중립·손실꼬리·플래토·분기)."""
import json
import sys
import time

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research/.p121")
import lib121 as Q  # noqa: E402
import lib120 as P  # noqa: E402


def main():
    t0 = time.time()
    ev = json.load(open(Q.BASE + "eval121_US.json"))
    ctx = Q.prep()
    d, base, fill, day, ts = ctx["d"], ctx["base"], ctx["fill"], ctx["day"], ctx["ts"]
    FI = {f: i for i, f in enumerate(d["feats"])}
    split = ev["split_day"]
    dev, oos = day < split, day >= split
    wf_new = np.load(Q.BASE + "wf121_US.npz")
    wf_old = np.load(P.BASE + "wf_hourly_US.npz")
    raw = {}
    for m in json.load(open(P.BASE + "wf_hourly_US.json"))["models"]:
        raw[m] = wf_old[m]
    for m in json.load(open(Q.BASE + "wf121_US.json"))["models"]:
        raw[m] = wf_new[m]
    rank = {m: Q.rank_by(ts, sc, base & np.isfinite(sc)) for m, sc in raw.items()}
    rank["ens_clf"] = Q.rank_by(ts, (np.nan_to_num(rank["mlp_clf"]) + np.nan_to_num(rank["hgb_clf"])) / 2, base)
    rank["ens_alpha"] = Q.rank_by(ts, (np.nan_to_num(rank["mlp_alpha"]) + np.nan_to_num(rank["hgb_alpha"])) / 2, base)
    rank["ens45"] = Q.rank_by(ts, (np.nan_to_num(rank["hgb45"]) + np.nan_to_num(rank["hgb_clf"])) / 2, base)
    dipv = d["F"][:, FI["idx_r24"]]

    def mask(model, p, dip):
        m = base & fill & np.isfinite(rank[model]) & (rank[model] >= 1 - p / 100.0)
        if dip is not None:
            m &= np.isfinite(dipv) & (dipv <= dip)
        return m

    def part(spec, region, extra_cost=0.0):
        r = Q.sample(ctx, mask(spec["model"], spec["p"], spec["dip"]) & region,
                     spec["H"], spec["TP"], extra_cost=extra_cost)
        return r, Q.summary(ctx, r)

    picks = ev["oos"]
    good = [p for p in picks if sum(1 for v in p["gates"].values() if v) >= 4]
    uncond = sorted([p for p in picks if p["family"] == "unconditional"], key=lambda p: -p["dev_score"])[:4]
    cond = [p for p in good if p["family"] == "conditional"][:3]
    good = (uncond + [p for p in cond if p not in uncond])[:7]
    specs = [dict(name=f"{p['model']} p{p['p']} dip={p['dip']} H{p['H']}TP{int(p['TP']*100)}",
                  model=p["model"], p=p["p"], dip=p["dip"], H=p["H"], TP=p["TP"], family=p["family"]) for p in good]

    out = []
    for s in specs:
        row = dict(s)
        rdev, dev_s = part(s, dev)
        roos, oos_s = part(s, oos)
        row["dev"], row["oos"] = dev_s, oos_s
        rst, oos_strict = part(s, oos, extra_cost=0.003)
        row["oos_strict30"] = oos_strict
        net, ok = P.payoff("hourly", d, s["H"], s["TP"])[0] - ctx["cost"], None
        z_ok = P.payoff("hourly", d, s["H"], s["TP"])[2]
        bn = np.where(z_ok & base, net, np.nan)
        good_b = np.isfinite(bn)
        ud, inv = np.unique(day[good_b], return_inverse=True)
        dmv = np.bincount(inv, weights=bn[good_b]) / np.maximum(np.bincount(inv), 1)
        mp = {int(ud[i]): dmv[i] for i in range(len(ud))}
        ex = np.array([roos["net"][i] - mp.get(int(roos["day"][i]), np.nan) for i in range(len(roos["net"]))])
        e = P.summ(ex, roos["day"])
        row["excess"] = dict(n=e.get("n"), mean=e.get("mean"), ci_lo=e.get("ci_lo"), ci_hi=e.get("ci_hi"))
        row["loss"] = dict(avg_win=oos_s.get("avg_win"), avg_loss=oos_s.get("avg_loss"),
                           p05=oos_s.get("p05"), worst=oos_s.get("worst"),
                           frac_le10=float((roos["net"] <= -0.10).mean()) if oos_s["n"] else None)
        row["symbols"] = int(len(np.unique(d["sym"][roos["idx"]])))
        row["top_symbols"] = sorted([(str(d["names"][k]), int((d["sym"][roos["idx"]] == k).sum()))
                                     for k in np.unique(d["sym"][roos["idx"]])], key=lambda x: -x[1])[:8]
        plat = []
        for p in (1, 2, 5):
            for (H, TP) in [(48, 0.05), (48, 0.10), (72, 0.05), (72, 0.10)]:
                for dip in ([s["dip"]] if s["dip"] is not None else [None, -0.02, -0.03]):
                    mm = mask(s["model"], p, dip) & oos
                    rr = Q.sample(ctx, mm, H, TP)
                    ss = P.summ(rr["net"], rr["day"])
                    plat.append(dict(p=p, H=H, TP=TP, dip=dip, n=ss.get("n"), mean=ss.get("mean"),
                                     ci_lo=ss.get("ci_lo"), ex5=ss.get("mean_ex_top5")))
        row["plateau"] = plat
        row["plateau_pos"] = int(sum(1 for x in plat if (x["mean"] or 0) > 0))
        row["plateau_n"] = len(plat)
        # 손익 해부(왜 0인가): 도달률 × 이익 − 미달 × 손실
        pay, hit, ok, mfe, term = P.payoff("hourly", d, s["H"], s["TP"])
        mm = mask(s["model"], s["p"], s["dip"]) & oos & ok
        hh = hit[mm]
        row["anatomy"] = dict(n=int(mm.sum()), hit_rate=float(hh.mean()) if mm.sum() else None,
                              mean_mfe=float(np.nanmean(mfe[mm])) if mm.sum() else None,
                              mean_term=float(np.nanmean(term[mm])) if mm.sum() else None,
                              mean_pay=float(np.nanmean(pay[mm])) if mm.sum() else None,
                              base_hit_oos=float(hit[base & ok & oos].mean()),
                              base_pay_oos=float(np.nanmean(pay[base & ok & oos])))
        out.append(row)
        print(f"{row['name']}: dev n={dev_s.get('n')} m={(dev_s.get('mean') or 0):+.4f} | "
              f"OOS n={oos_s['n']} m={oos_s['mean']:+.4f} CI[{oos_s['ci_lo']:+.4f},{oos_s['ci_hi']:+.4f}] "
              f"ex5={(oos_s['mean_ex_top5'] or 0):+.4f} port={(oos_s.get('portfolio') or {}).get('ret', 0):+.1%} "
              f"mdd={(oos_s.get('portfolio') or {}).get('mdd', 0):+.1%} strict={(oos_strict['mean']):+.4f} "
              f"excess={(e.get('mean') or 0):+.4f} q+={sum(1 for v in oos_s['quarterly'].values() if v['mean'] > 0)}"
              f"/{len(oos_s['quarterly'])} plateau+={row['plateau_pos']}/{row['plateau_n']}", flush=True)

    json.dump(out, open(Q.BASE + "final121.json", "w"), ensure_ascii=False, indent=1, default=float)
    print(f"[final121] {round(time.time() - t0, 1)}s", flush=True)


if __name__ == "__main__":
    main()
