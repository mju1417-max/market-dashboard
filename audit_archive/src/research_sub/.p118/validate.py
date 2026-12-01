#!/usr/bin/env python3
"""P118 4단계 — 후보 공식 최종 검증.

- OOS 절대 성과 + 같은 설계 기저 대비 초과
- 일 블록 부트스트랩 95% CI, 상위 5일 제외 내성
- 비용 민감도(UP 0.35/0.45/0.5%), 분기별 안정성, 신호 집중도
- 미래 봉 교란 불변성(미래참조 없음) 시험
"""
import json
import sys

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research/.p118")
import lib118 as L
import mine as M

F = M.F
SHORTLIST = {
    "UP": [
        ("BRK60_v16_UP", [dict(f="hh60", op=">=", th=-0.03), dict(f="vratio5", op=">=", th=1.6),
                          dict(f="c_ma20", op=">", th=0.0), dict(f="idx_ma60", op=">", th=0.0)], "추세추종"),
        ("BRK60_v16", [dict(f="hh60", op=">=", th=-0.03), dict(f="vratio5", op=">=", th=1.6),
                       dict(f="c_ma20", op=">", th=0.0)], "추세추종"),
        ("KR_DIP", [dict(f="rs20", op="<=", th=-0.147), dict(f="idx_ma60", op="<=", th=-0.04),
                    dict(f="idx_ma20_60", op=">=", th=-0.008)], "역추세"),
    ],
    "KR": [
        ("RS_PULL_02", [dict(f="rs20", op=">=", th=0.20), dict(f="c_ma60", op=">", th=0.0),
                        dict(f="ma20_ma60", op=">", th=0.0), dict(f="r3", op="<=", th=-0.02),
                        dict(f="r3", op=">=", th=-0.12), dict(f="idx_ma60", op=">", th=0.0)], "추세추종"),
        ("RS_PULL_02_noIDX", [dict(f="rs20", op=">=", th=0.20), dict(f="c_ma60", op=">", th=0.0),
                              dict(f="ma20_ma60", op=">", th=0.0), dict(f="r3", op="<=", th=-0.02),
                              dict(f="r3", op=">=", th=-0.12)], "추세추종"),
        ("KR_DIP", [dict(f="rs20", op="<=", th=-0.147), dict(f="idx_ma60", op="<=", th=-0.04),
                    dict(f="idx_ma20_60", op=">=", th=-0.008)], "역추세"),
        ("KR_DIP_gap", [dict(f="r5", op="<=", th=-0.074), dict(f="rs5", op=">=", th=-0.031),
                        dict(f="gap1", op=">=", th=0.01)], "역추세"),
    ],
    "US": [
        ("RS_PULL_02", [dict(f="rs20", op=">=", th=0.20), dict(f="c_ma60", op=">", th=0.0),
                        dict(f="ma20_ma60", op=">", th=0.0), dict(f="r3", op="<=", th=-0.02),
                        dict(f="r3", op=">=", th=-0.12), dict(f="idx_ma60", op=">", th=0.0)], "추세추종"),
        ("US_VOL_DIP", [dict(f="vol20", op=">=", th=0.04), dict(f="idx_ma60", op="<=", th=0.0),
                        dict(f="idx_r20", op=">=", th=-0.007)], "역추세"),
        ("US_RNG_DIP", [dict(f="rng20", op=">=", th=0.287), dict(f="idx_ma60", op="<=", th=0.0),
                        dict(f="idx_r20", op=">=", th=-0.007)], "역추세"),
    ],
}
EVAL_DESIGNS = [(3, 0.05, None), (5, 0.05, None), (10, 0.05, None),
                (5, 0.10, None), (10, 0.10, None), (10, 0.15, None), (5, 0.03, None)]


def rule_mask(Fm, conds):
    m = np.ones(len(Fm), bool)
    for c in conds:
        col = Fm[:, F[c["f"]]]
        fin = np.isfinite(col)
        m &= fin & ((col <= c["th"]) if c["op"] == "<=" else (col >= c["th"]))
    return m


def qstats(net, day, hit):
    s = L.summarize(net, net, hit, day)
    by_q = {}
    q = (day - day.min()) // 90
    for k in np.unique(q):
        m = q == k
        if m.sum() >= 5:
            by_q[str(np.datetime64(int(day.min() + k * 90), "D"))] = dict(
                n=int(m.sum()), mean=float(net[m].mean()), win=float((net[m] > 0).mean()))
    s["by_quarter"] = by_q
    return s


def main():
    out = {}
    for mk, items in SHORTLIST.items():
        z = np.load(L.BASE + f"feat_{mk}.npz")
        Fm, E, HI, LO, CL, OP = z["F"], z["E"], z["HI"], z["LO"], z["CL"], z["OP"]
        day, sym, names = z["day"], z["sym"], z["names"]
        dv, d1, d2, ov, split, mid = M.split_masks(day)
        valid_entry = np.isfinite(E)
        mk_out = {}
        for name, conds, kind in items:
            rm = rule_mask(Fm, conds)
            entry = {}
            for (H, TP, SL) in EVAL_DESIGNS:
                for cost in L.COST_SENS[mk]:
                    gross, eks, _, hit = L.outcomes(E, HI, LO, CL, OP, H, TP, SL)
                    net = gross - cost
                    base = cost == L.COST[mk]
                    m = rm & valid_entry & np.isfinite(gross)
                    key = f"H{H}_tp{int(TP*100)}" + ("" if base else f"_c{int(cost*1000)}")
                    if not base:
                        # 비용 민감도는 같은 진입 집합의 평균만 기록
                        thinm = M.thin(m & ov, eks, sym, day)
                        entry.setdefault("cost_sens", {})[f"H{H}_tp{int(TP*100)}_c{cost}"] = float(
                            (net[thinm]).mean()) if thinm.sum() else None
                        continue
                    d = dict(
                        dev1=M.stats(m & d1, net, hit, day, eks, sym),
                        dev2=M.stats(m & d2, net, hit, day, eks, sym),
                        oos=qstats(net[M.thin(m & ov, eks, sym, day)], day[M.thin(m & ov, eks, sym, day)],
                                   hit[M.thin(m & ov, eks, sym, day)]) if (m & ov).sum() else dict(n=0),
                    )
                    # 기저(전 종목 동일 설계)
                    bmask = valid_entry & np.isfinite(gross) & ov
                    bthin = M.thin(bmask, eks, sym, day)
                    b = L.summarize(net[bthin], net[bthin], hit[bthin], day[bthin])
                    d["baseline_oos"] = dict(n=b["n"], mean=b["mean"], win=b["win_rate"])
                    # 상위 5일 제외
                    d["oos"]["mean_ex_top5"] = d["oos"].get("mean_ex_top5")
                    d["excess_vs_base"] = d["oos"]["mean"] - b["mean"] if d["oos"].get("n") else None
                    # 신호 집중도
                    thinm = M.thin(m & ov, eks, sym, day)
                    if thinm.sum():
                        dd = day[thinm]
                        u, c = np.unique(dd, return_counts=True)
                        d["signal_days"] = int(len(u))
                        d["max_same_day"] = int(c.max())
                        ss = sym[thinm]
                        us, cs = np.unique(ss, return_counts=True)
                        d["symbols"] = int(len(us))
                        d["top_symbol_share"] = float(cs.max() / cs.sum())
                        # MFE 도달률
                        for tp2 in (0.05, 0.10, 0.15):
                            hh = np.nanmax(HI[:, :H], axis=1)
                            mm = thinm & (hh / np.where(E > 0, E, np.nan) - 1 >= tp2)
                            d[f"mfe{int(tp2*100)}"] = float(mm.sum() / thinm.sum())
                    entry[key] = d
            mk_out[name] = dict(kind=kind, conds=conds, results=entry)
            print(mk, name, flush=True)
            for k, v in entry.items():
                if k == "cost_sens":
                    continue
                o = v["oos"]
                if o.get("n"):
                    print(f"   {k:14s} dev1 {v['dev1'].get('mean', np.nan):+.4f} dev2 {v['dev2'].get('mean', np.nan):+.4f}"
                          f" | OOS n {o['n']:4d} mean {o['mean']:+.4f} CI[{o['ci_lo']:+.4f},{o['ci_hi']:+.4f}]"
                          f" win {o['win_rate']:.3f} ex5 {o['mean_ex_top5']:+.4f} base {v['baseline_oos']['mean']:+.4f}", flush=True)
        out[mk] = mk_out
    json.dump(out, open(L.BASE + "validate.json", "w"), ensure_ascii=False, indent=1, default=float)


def perturb_test(mk, conds, cutoff):
    """미래 봉을 무작위 교란해도 t≤cutoff 신호가 동일한지 확인."""
    con = __import__("sqlite3").connect(f"file:{L.DB}?mode=ro", uri=True)
    d = L.load_bars(mk, con)
    idxmap = ({r[0]: r[1] for r in con.execute("select date,close from bars where market='UP' and symbol='KRW-BTC'")}
              if mk == "UP" else L.index_series(con, {"KR": "^KS11", "US": "^GSPC"}[mk]))
    con.close()
    base = L.compute_features(d, idxmap)
    m0 = rule_mask(base["F"], conds) & (base["day"] <= cutoff)
    rng = np.random.default_rng(11)
    d2 = {k: (v.copy() if isinstance(v, np.ndarray) else v) for k, v in d.items()}
    fut = d2["day"] > cutoff
    for col in ("o", "h", "l", "c", "v"):
        arr = d2[col]
        # 종목 내 미래 구간만 무작위 순열
        new = arr.copy()
        for s in np.unique(d2["sym"][fut]):
            idx = np.flatnonzero((d2["sym"] == s) & fut)
            if len(idx) > 1:
                new[idx] = arr[idx][rng.permutation(len(idx))]
        d2[col] = new
    fut_idx = {k: v for k, v in idxmap.items() if np.datetime64(k) > np.datetime64(int(cutoff), "D")}
    if fut_idx:
        vals = list(fut_idx.values())
        perm = rng.permutation(len(vals))
        for k, i in zip(list(fut_idx.keys()), perm):
            idxmap[k] = vals[i]
    pert = L.compute_features(d2, idxmap)
    m1 = rule_mask(pert["F"], conds) & (pert["day"] <= cutoff)
    same = bool((m0 == m1).all())
    return dict(identical=same, n_signals_pre=int(m0.sum()), n_changed=int((m0 != m1).sum()),
                nan_ratio=float(np.isnan(pert["F"][pert["day"] <= cutoff]).mean()))


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "perturb":
        res = {}
        for mk, items in SHORTLIST.items():
            con = __import__("sqlite3").connect(f"file:{L.DB}?mode=ro", uri=True)
            day = np.array([int(np.datetime64(r[0], "D").astype(np.int64)) for r in
                            con.execute("select distinct date from bars where market=? order by date", (mk,))])
            con.close()
            cutoff = int(np.quantile(day, 0.5))
            for name, conds, kind in items[:2]:
                res[f"{mk}:{name}"] = perturb_test(mk, conds, cutoff)
                print(mk, name, res[f"{mk}:{name}"], flush=True)
        json.dump(res, open(L.BASE + "perturb.json", "w"), ensure_ascii=False, indent=1)
    else:
        main()
