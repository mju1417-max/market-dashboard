#!/usr/bin/env python3
"""P116 11단계 — 최종 원장 JSON 조립(모든 수치 재계산 없이 기존 산출에서 취합 + 국면표)."""
import numpy as np, json, sys
sys.path.insert(0, "<WORKSPACE>/research/.p116")
import analyze as A

P116 = "<WORKSPACE>/research/.p116/"
HS = A.HS


def regime(mkt):
    d = A.load(mkt)
    out = {}
    for hn in ("4h", "12h", "24h", "48h"):
        lab = d[hn]
        cens = np.nan_to_num(lab[:, 8], nan=1).astype(bool)
        ok = ~cens
        r = lab[:, A.LI["ret"]]
        row = {}
        for tag, sel in (("dev", d["is_dev"] & ok), ("oos", (~d["is_dev"]) & ok)):
            x = r[sel]
            x = x[np.isfinite(x)]
            row[tag] = dict(n=int(len(x)), mean=round(float(x.mean()), 3), median=round(float(np.median(x)), 3),
                            up=round(float((x > 0).mean()), 3))
        # 날짜별 시장 평균(무조건)
        day = d["day"]
        sel = ok
        dm = {}
        for u in np.unique(day[sel]):
            v = r[sel & (day == u)]
            v = v[np.isfinite(v)]
            if len(v) > 50:
                dm[str(int(u))] = round(float(v.mean()), 2)
        row["day_mean"] = dm
        out[hn] = row
    return out


if __name__ == "__main__":
    final = dict(
        generated="2026-11-29", project="P116 3시장 중기·스윙(4h~48h) 공식 역추출",
        data={}, census={}, regime={}, power={}, excess={}, sweep={}, deep={}, replay={},
        invariance=json.load(open(P116 + "invariance.json")))
    for m in ("UP", "KR", "US"):
        final["census"][m] = json.load(open(P116 + f"census_{m}.json"))
        final["data"][m] = json.load(open(P116 + f"bars_{m}.json"))
        print("regime", m, flush=True)
        final["regime"][m] = regime(m)
    final["power"] = json.load(open(P116 + "power.json"))
    final["excess"] = json.load(open(P116 + "excess.json"))
    sw = {}
    for m in ("UP", "KR", "US"):
        sw[m] = []
        for l in open(P116 + f"sweeprows_{m}.jsonl"):
            r = json.loads(l)
            sw[m].append(dict(H=r["H"], tp=r["tp"], tested=r["tested"], n_pos=r["n_pos"], n_cipos=r["n_cipos"],
                              best_oos=r["rows"][0]["oos"] if r["rows"] else None,
                              best_rule=r["rows"][0]["rule"] if r["rows"] else None,
                              dev_pos_oos_pos=len([x for x in r["rows"] if x["dev"] > 0 and x["oos"] > 0])))
    final["sweep"] = sw
    deep = json.load(open(P116 + "deep_s1.json"))
    keep = []
    for r in deep:
        keep.append(dict(id=r["id"], mkt=r["mkt"], H=r["H"], tp=r["tp"], rules=r["rules"],
                         dev={k: r.get("dev", {}).get(k) for k in ("n", "mean", "win", "ci_day", "ci_ep", "pos_days", "n_days", "ex_mean", "tprate")},
                         oos={k: r.get("oos", {}).get(k) for k in ("n", "mean", "win", "ci_day", "ci_ep", "top3", "top5day", "pos_days", "n_days", "ex_mean", "tprate", "day_means")},
                         fifo={k: r.get("fifo_oos", {}).get(k) for k in ("n", "mean", "win", "ci_day", "ci_ep", "top3", "pos_days", "n_days")},
                         cost=r["cost_sens"], trail={k: {kk: v.get(kk) for kk in ("n", "mean", "win")} for k, v in r["trail"].items()}))
    final["deep"] = keep
    final["replay"] = json.load(open(P116 + "replay_s2.json"))
    final["gate_combo"] = json.load(open(P116 + "gate_combo.json"))
    final["anatomy"] = {f"{m}_{h}": json.load(open(P116 + f"anatomy_{m}_{h}h_tp5.json"))[m] for m in ("UP","KR","US") for h in (4,24)}
    json.dump(final, open("<WORKSPACE>/research/evaluation_summaries/p116_swing_horizon_discovery_20261129.json", "w"),
              ensure_ascii=False, indent=1)
    print("wrote evaluation summary")
    for m in ("UP", "KR", "US"):
        print(m, json.dumps(final["regime"][m]["24h"], ensure_ascii=False))
