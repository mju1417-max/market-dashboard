#!/usr/bin/env python3
"""P120 4단계 — 최종 후보 상세 검증(개발/OOS, 5게이트, 분기, 비용·체결 민감도, 플래토).

후보
 A. KR 1h  기존 규칙(KR_INDEX_DIP) ∩ MLP 알파 상위 1%   — 결합 시너지 후보
 B. KR 1h  MLP 알파 상위 1% 단독
 C. KR 일봉 HGB 분류 상위 1% (H10·TP10)
 D. KR 일봉 KR_DROPGAP_S ∩ HGB 분류 상위 1%
 E. US 일봉 HGB 분류 상위 2% (H10·TP10)
"""
import json
import sys
import time

import numpy as np

import lib120 as P
import eval120 as E


def rank_pct(sc, day, base):
    return E.rank_pct(sc, day, base)


def build(ds, mk):
    d, base, fill, cost, nets = E.prep(ds, mk)
    wf = np.load(P.BASE + f"wf_{ds}_{mk}.npz")
    meta = json.load(open(P.BASE + f"wf_{ds}_{mk}.json"))
    day = (d["day"] if ds == "daily" else (d["ts"] // 86400)).astype(np.int32)
    rk = {m: rank_pct(wf[m], day, base & np.isfinite(wf[m])) for m in meta["models"]}
    return dict(d=d, base=base, fill=fill, cost=cost, nets=nets, wf=wf, meta=meta, day=day,
                rank=rk, split=meta["split_day"])


def combo_mask(ctx, model, p, conds=()):
    d, base, day, rank = ctx["d"], ctx["base"], ctx["day"], ctx["rank"]
    m = base & ctx["fill"] & np.isfinite(rank[model]) & (rank[model] >= 1 - p / 100.0)
    if conds:
        m &= P.rule_mask(d["F"], conds, d["feats"])
    return m


def stats(ctx, m, H, TP, split=None, extra_cost=0.0):
    ds = ctx["ds"]
    r = E.evaluate(ds, ctx["d"], m, H, TP, ctx["cost"], extra_cost)
    s = E.gate_summary(ds, ctx["d"], r, np.nan_to_num(ctx["wf"][ctx["model"]]))
    if split is not None:
        keep = (r["day"] < ctx["split"]) if split == "dev" else (r["day"] >= ctx["split"])
        r2 = {k: (v[keep] if isinstance(v, np.ndarray) and len(v) == len(r["net"]) else v)
              for k, v in r.items()}
        s = E.gate_summary(ds, ctx["d"], r2, np.nan_to_num(ctx["wf"][ctx["model"]]))
    return s, r


CANDS = [
    dict(name="A KR1h 규칙∩MLP알파 p1", ds="hourly", mk="KR", model="mlp_alpha", p=1,
         conds=[("idx_r24", "<=", -0.0354), ("rng24", ">=", 0.214)], H=72, TP=0.10),
    dict(name="B KR1h MLP알파 p1 단독", ds="hourly", mk="KR", model="mlp_alpha", p=1, conds=[], H=72, TP=0.10),
    dict(name="C KR일봉 HGB분류 p1", ds="daily", mk="KR", model="hgb_clf", p=1, conds=[], H=10, TP=0.10),
    dict(name="D KR일봉 급락갭∩HGB p1", ds="daily", mk="KR", model="hgb_clf", p=1,
         conds=[("r5", "<=", -0.05), ("rs5", ">=", -0.05), ("gap1", ">=", 0.005)], H=10, TP=0.10),
    dict(name="E US일봉 HGB분류 p2", ds="daily", mk="US", model="hgb_clf", p=2, conds=[], H=10, TP=0.10),
]


def main(only=None):
    out = []
    cache = {}
    for c in CANDS:
        if only and c["name"][0] not in only:
            continue
        key = (c["ds"], c["mk"])
        if key not in cache:
            ctx = build(c["ds"], c["mk"])
            ctx["ds"] = c["ds"]
            ctx["model"] = c["model"]
            cache[key] = ctx
        ctx = cache[key]
        ctx["model"] = c["model"]
        m = combo_mask(ctx, c["model"], c["p"], c["conds"])
        row = dict(**c, gates_inv=json.load(open(P.BASE + f"invariance_{c['ds']}_{c['mk']}.json"))["PASS"])
        for part in ("dev", "oos"):
            s, r = stats(ctx, m, c["H"], c["TP"], split=part)
            row[part] = s
            if part == "oos":
                # 비용·체결 민감도
                r_strict = E.evaluate(c["ds"], ctx["d"], m, c["H"], c["TP"], ctx["cost"], extra_cost=0.003)
                row["oos_strict30"] = P.summ(r_strict["net"], r_strict["day"])
                # 시장중립 초과(같은 시각 전체 종목 평균 차감)
                z = ctx["nets"][(c["H"], c["TP"])]
                bn = np.where(z["ok"] & ctx["base"], z["pay"] - ctx["cost"], np.nan)
                okb = np.isfinite(bn)
                ud, inv = np.unique(ctx["day"][okb], return_inverse=True)
                dmv = np.bincount(inv, weights=bn[okb]) / np.maximum(np.bincount(inv), 1)
                mp = {int(ud[i]): dmv[i] for i in range(len(ud))}
                ex = np.array([r["net"][i] - mp.get(int(r["day"][i]), np.nan) for i in range(len(r["net"]))])
                e = P.summ(ex, r["day"])
                row["excess"] = dict(n=e.get("n"), mean=e.get("mean"), ci_lo=e.get("ci_lo"), ci_hi=e.get("ci_hi"))
                row["loss"] = dict(avg_win=s.get("avg_win"), avg_loss=s.get("avg_loss"),
                                   p05=s.get("p05"), worst=s.get("worst"),
                                   frac_le10=float((r["net"] <= -0.10).mean()) if s["n"] else None)
                row["symbols"] = int(len(np.unique(ctx["d"]["sym"][r["idx"]])))
        g = dict(G1=bool(row["oos"]["n"] > 0 and row["oos"]["mean"] > 0),
                 G2=bool(row["oos"]["n"] > 5 and row["oos"]["ci_lo"] is not None and row["oos"]["ci_lo"] > 0),
                 G3=bool(row["oos"]["mean_ex_top5"] is not None and row["oos"]["mean_ex_top5"] > 0),
                 G4=bool(row["oos"].get("portfolio") and row["oos"]["portfolio"]["ret"] > 0),
                 G5=bool(row["gates_inv"]))
        row["gates"] = g
        row["PASS5"] = all(g.values())
        # 플래토: p·TP·H 변형
        plat = []
        for p in (1, 2, 5):
            for TP in (0.05, 0.10):
                for H in ([24, 48, 72] if c["ds"] == "hourly" else [5, 10]):
                    mm = combo_mask(ctx, c["model"], p, c["conds"])
                    s, _ = stats(ctx, mm, H, TP, split="oos")
                    plat.append(dict(p=p, H=H, TP=TP, n=s.get("n"), mean=s.get("mean"),
                                     ci_lo=s.get("ci_lo"), ex5=s.get("mean_ex_top5")))
        row["plateau"] = plat
        out.append(row)
        o = row["oos"]
        print(f"{row['name']}: dev n={row['dev'].get('n')} m={(row['dev'].get('mean') or 0):+.4f} | "
              f"OOS n={o['n']} m={o['mean']:+.4f} CI[{o['ci_lo']:+.4f},{o['ci_hi']:+.4f}] "
              f"ex5={(o['mean_ex_top5'] or 0):+.4f} port={(o.get('portfolio') or {}).get('ret', 0):+.1%} "
              f"PASS5={row['PASS5']}", flush=True)
    json.dump(out, open(P.BASE + "final120.json", "w"), ensure_ascii=False, indent=1, default=float)


if __name__ == "__main__":
    main(sys.argv[1:] or None)
