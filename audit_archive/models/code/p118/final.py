#!/usr/bin/env python3
"""P118 6단계 — 최종 후보 상세 성적(분기·국면·동시보유·비용 여유·미래봉 교란)."""
import json
import sys

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research/.p118")
import lib118 as L
import mine as M
import validate as V

F = M.F
FINAL = {
    "UP": [
        ("UP_BREAK60", [("hh60", ">=", -0.03), ("vratio5", ">=", 1.6), ("c_ma20", ">", 0.0), ("idx_ma60", ">", 0.0)]),
        ("UP_BREAK60_strict", [("hh60", ">=", -0.03), ("vratio5", ">=", 2.0), ("c_ma20", ">", 0.0), ("idx_ma60", ">", 0.0)]),
    ],
    "KR": [
        ("KR_DROPGAP_M", [("r5", "<=", -0.075), ("rs5", ">=", -0.03), ("gap1", ">=", 0.01)]),
        ("KR_DROPGAP_S", [("r5", "<=", -0.05), ("rs5", ">=", -0.05), ("gap1", ">=", 0.005)]),
        ("KR_BREAK60", [("hh60", ">=", -0.005), ("vratio5", ">=", 1.2), ("c_ma20", ">", 0.0)]),
    ],
    "US": [
        ("US_DROPGAP", [("r5", "<=", -0.05), ("rs5", ">=", -0.05), ("gap1", ">=", 0.02)]),
        ("US_DROPGAP_loose", [("r5", "<=", -0.05), ("rs5", ">=", -0.05), ("gap1", ">=", 0.005)]),
    ],
}
DES = [(3, 0.05), (5, 0.05), (10, 0.05), (5, 0.10), (10, 0.10), (10, 0.15)]


def conds_to_V(conds):
    return [dict(f=f, op=op, th=th) for f, op, th in conds]


def detail(mk, name, conds):
    z = np.load(L.BASE + f"feat_{mk}.npz")
    Fm, E, HI, LO, CL, OP = z["F"], z["E"], z["HI"], z["LO"], z["CL"], z["OP"]
    day, sym = z["day"], z["sym"]
    dv, d1, d2, ov, split, mid = M.split_masks(day)
    rm = V.rule_mask(Fm, conds_to_V(conds))
    above = Fm[:, F["idx_ma60"]] > 0
    out = dict(market=mk, name=name, conds=conds, cost=L.COST[mk], designs={})
    for (H, TP) in DES:
        gross, eks, valid, hit = L.outcomes(E, HI, LO, CL, OP, H, TP, None)
        net = gross - L.COST[mk]
        m = rm & valid & np.isfinite(gross)
        d = dict(dev1=M.stats(m & d1, net, hit, day, eks, sym),
                 dev2=M.stats(m & d2, net, hit, day, eks, sym),
                 oos=M.stats(m & ov, net, hit, day, eks, sym))
        th = M.thin(m & ov, eks, sym, day)
        if th.sum():
            dd = day[th]
            u, c = np.unique(dd, return_counts=True)
            d["signal_days"] = int(len(u)); d["max_same_day"] = int(c.max())
            ss = sym[th]; us, cs = np.unique(ss, return_counts=True)
            d["symbols"] = int(len(us)); d["top_symbol_share"] = float(cs.max() / cs.sum())
            hh = np.nanmax(HI[:, :H], axis=1)
            for tp2 in (0.05, 0.10, 0.15):
                d[f"mfe{int(tp2*100)}"] = float(((hh / np.where(E > 0, E, np.nan) - 1 >= tp2)[th]).mean())
            # 분기
            q = {}
            for k in np.unique((dd - day.min()) // 90):
                mm = (dd - day.min()) // 90 == k
                if mm.sum() >= 5:
                    q[str(np.datetime64(int(day.min() + k * 90), "D"))] = dict(
                        n=int(mm.sum()), mean=float(net[th][mm].mean()), win=float((net[th][mm] > 0).mean()))
            d["quarters"] = q
            # 국면
            d["oos_above_idx"] = L.summarize(net[th & above], net[th & above], hit[th & above], dd[above[th]]) if (th & above).sum() > 4 else dict(n=int((th & above).sum()))
            d["oos_below_idx"] = L.summarize(net[th & ~above], net[th & ~above], hit[th & ~above], dd[~above[th]]) if (th & ~above).sum() > 4 else dict(n=int((th & ~above).sum()))
            # 동시 보유 (진입일 기준)
            conc = np.zeros(len(np.unique(dd)), int)
            for i in np.flatnonzero(th):
                k = int(eks[i]) if np.isfinite(eks[i]) else 1
                conc[np.searchsorted(np.unique(dd), dd)] = 0  # noop
            # 단순 동시보유 근사: 진입일별 신호수 * 보유일 / 총일수
            d["avg_positions"] = float(c.mean() * H / max(len(u), 1) * len(u) / H) if len(u) else np.nan
            d["signals_per_day"] = float(len(th) / max(len(np.unique(day[ov])), 1))
            # 비용 여유
            d["cost_margin"] = {}
            for extra in (0.001, 0.002, 0.003):
                d["cost_margin"][f"+{round(extra*100,1)}%p"] = float((net[th] - extra).mean())
        out["designs"][f"H{H}_tp{int(TP*100)}"] = d
    return out


if __name__ == "__main__":
    res = {}
    for mk, items in FINAL.items():
        for name, conds in items:
            d = detail(mk, name, conds)
            res[f"{mk}:{name}"] = d
            print(f"== {mk} {name} {conds}", flush=True)
            for k, v in d["designs"].items():
                o = v["oos"]
                if not o.get("n"):
                    continue
                print(f"   {k:12s} d1 {v['dev1'].get('mean', np.nan):+.4f} d2 {v['dev2'].get('mean', np.nan):+.4f}"
                      f" | OOS n {o['n']:4d} mean {o['mean']:+.4f} lo {o['ci_lo']:+.4f} hi {o['ci_hi']:+.4f}"
                      f" win {o['win_rate']:.3f} ex5 {o['mean_ex_top5']:+.4f} pf {o['pf']:.2f}"
                      f" days {v.get('signal_days')} mfe5 {v.get('mfe5', float('nan')):.2f} mfe10 {v.get('mfe10', float('nan')):.2f}", flush=True)
            d5 = d["designs"]["H5_tp5"]
            if d5["oos"].get("n"):
                print("   분기", {k: (round(x["mean"], 3), x["n"]) for k, x in d5["quarters"].items()}, flush=True)
                print("   국면 OOS 지수60선위", round(d5["oos_above_idx"].get("mean", np.nan), 4), d5["oos_above_idx"].get("n"),
                      "아래", round(d5["oos_below_idx"].get("mean", np.nan), 4), d5["oos_below_idx"].get("n"), flush=True)
                print("   비용여유", {k: round(x, 4) for k, x in d5["cost_margin"].items()}, flush=True)
    json.dump(res, open(L.BASE + "finalists.json", "w"), ensure_ascii=False, indent=1, default=float)
    # 미래봉 교란 시험
    pert = {}
    for mk, items in FINAL.items():
        con = __import__("sqlite3").connect(f"file:{L.DB}?mode=ro", uri=True)
        day = np.array([int(np.datetime64(r[0], "D").astype(np.int64)) for r in
                        con.execute("select distinct date from bars where market=? order by date", (mk,))])
        con.close()
        cutoff = int(np.quantile(day, 0.5))
        for name, conds in items:
            pert[f"{mk}:{name}"] = V.perturb_test(mk, conds_to_V(conds), cutoff)
            print("perturb", mk, name, pert[f"{mk}:{name}"], flush=True)
    json.dump(pert, open(L.BASE + "perturb_final.json", "w"), ensure_ascii=False, indent=1)
