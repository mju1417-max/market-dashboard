#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P103-4 — E2(현행 GEN3 눌림 신호 재현)에서 120분 만기 vs 조건부 청산. READ-ONLY.

E2 는 24시간 경로 행렬을 만들지 않았으므로 체크포인트 청산가(px_k)와 고정 연장
(h240/480/720/1440), 전구간 트레일(tr12)만 쓴다. 트레일을 연장에 쓰는 규칙은
'컷 조건에 걸리지 않은 거래'에 tr12 를 적용하는 방식(근사).
"""
from __future__ import annotations

import json
import os
import sys

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from evaluate2 import stats, SPLIT, COST  # noqa: E402

KS = (15, 30, 45, 60, 90, 120, 180, 240, 360, 480, 720)


def net_from_px(px, E):
    return (px / E - 1.0) * 100.0 - COST


def main():
    z = np.load(os.path.join(HERE, "paths_E2.npz"))
    E = z["E"]; day = z["day"]
    is_ = day < SPLIT; oos = ~is_
    px = {k: z[f"px_{k}"] for k in KS if f"px_{k}" in z}
    R = {}

    def add(name, family, rule, net, extra=None):
        R[name] = dict(family=family, rule=rule, net=net, **(extra or {}))

    def fixed(k):
        return net_from_px(px[k] if k in px else z.get(f"h{k}") + COST, E) if k in px else z[f"h{k}"]
    # 고정 보유: h60/h120/h240/h480/h720/h1440 는 이미 순수익
    for h in (60, 120, 240, 480, 720, 1440):
        add(f"fixed{h}", "baseline", dict(kind="fixed", hold=h), z[f"h{h}"])
    add("trail12", "baseline", dict(kind="trail", trail=12.0), z["tr12"])
    b120 = z["h120"]

    def cut_mask(k, a):
        m = z[f"r_{k}"] <= -a
        return m

    def lock_mask(k, g, d):
        return (z[f"mfe_{k}"] >= g) & (z[f"r_{k}"] <= z[f"mfe_{k}"] - d)

    for k in (30, 45, 60, 90):
        for a in (1.0, 1.5, 2.0, 2.5, 3.0, 4.0):
            m = cut_mask(k, a) & np.isfinite(px[k])
            net = b120.copy()
            net[m] = net_from_px(px[k], E)[m]
            add(f"A_k{k}_a{a:g}", "A_cut", dict(kind="cut", k=k, a=a), net,
                dict(n_cut=int(m.sum()), share_cut=round(float(m.mean()), 3)))
    for k in (45, 60):
        for g in (1.5, 2.0, 3.0):
            for d in (0.5, 1.0, 1.5):
                m = lock_mask(k, g, d) & np.isfinite(px[k])
                net = b120.copy()
                net[m] = net_from_px(px[k], E)[m]
                add(f"B_k{k}_g{g:g}_d{d:g}", "B_lock", dict(kind="lock", k=k, g=g, d=d), net,
                    dict(n_cut=int(m.sum()), share_cut=round(float(m.mean()), 3)))
    for x in (-3.0, -2.0, -1.0, 0.0, 1.0):
        g = z["r_120"] >= x
        for h in (240, 480, 1440):
            net = b120.copy()
            net[g] = z[f"h{h}"][g]
            add(f"C_x{x:g}_h{h}", "C_ext_fixed", dict(kind="ext", x=x, hor=h), net,
                dict(share_ext=round(float(g.mean()), 3)))
        net = b120.copy(); net[g] = z["tr12"][g]
        add(f"Ct_x{x:g}", "C_ext_trail", dict(kind="ext", x=x, mode="trail"), net,
            dict(share_ext=round(float(g.mean()), 3)))
    for y in (20, 40, 60):
        g = z["posr_120"] >= y
        for h in (480, 1440):
            net = b120.copy(); net[g] = z[f"h{h}"][g]
            add(f"C_y{y}_h{h}", "C_ext_fixed", dict(kind="ext", y=y, hor=h), net,
                dict(share_ext=round(float(g.mean()), 3)))
        net = b120.copy(); net[g] = z["tr12"][g]
        add(f"Ct_y{y}", "C_ext_trail", dict(kind="ext", y=y, mode="trail"), net,
            dict(share_ext=round(float(g.mean()), 3)))
    for k in (45, 60):
        for a in (2.0, 3.0):
            for x in (-1.0, 0.0):
                cm = cut_mask(k, a)
                g = z["r_120"] >= x
                net = b120.copy()
                net[g] = z["tr12"][g]
                net[cm] = net_from_px(px[k], E)[cm]
                add(f"D_k{k}_a{a:g}_x{x:g}", "D_cut_ext", dict(kind="cut_ext", k=k, a=a, x=x), net,
                    dict(n_cut=int(cm.sum()), share_ext=round(float(g.mean()), 3)))

    res = {"meta": dict(n=int(len(day)), n_is=int(is_.sum()), n_oos=int(oos.sum()),
                        split_day=SPLIT, cost=COST, n_rules=len(R)), "rules": {}}
    for nm, v in R.items():
        res["rules"][nm] = dict(family=v["family"], rule=v["rule"],
                                n_cut=v.get("n_cut"), share_cut=v.get("share_cut"),
                                share_ext=v.get("share_ext"),
                                IS=stats(v["net"], day, is_), OOS=stats(v["net"], day, oos))
    fam = {}
    for nm, e in res["rules"].items():
        fam.setdefault(e["family"], []).append(nm)
    sel = {}
    for f, names in fam.items():
        if f == "baseline":
            continue
        best = max(names, key=lambda nm: res["rules"][nm]["IS"]["mean"])
        om = np.array([res["rules"][nm]["OOS"]["mean"] for nm in names])
        sel[f] = dict(n_tested=len(names), best=best, rule=res["rules"][best]["rule"],
                      IS=res["rules"][best]["IS"], OOS=res["rules"][best]["OOS"],
                      oos_across=dict(p10=round(float(np.percentile(om, 10)), 3),
                                      med=round(float(np.median(om)), 3),
                                      p90=round(float(np.percentile(om, 90)), 3),
                                      share_pos=round(float((om > 0).mean()), 3)))
    res["selected"] = sel
    json.dump(res, open(os.path.join(HERE, "rules_e2.json"), "w"), ensure_ascii=False, indent=1, default=str)
    print("== E2 baseline ==")
    for k in ("fixed60", "fixed120", "fixed240", "fixed480", "fixed720", "fixed1440", "trail12"):
        e = res["rules"][k]
        print("  %-9s IS %6.3f OOS %6.3f CI %-17s win %.2f pf %.2f tail %4d/%7.0f p5 %6.2f dd %5.1f ex3 %5.2f" % (
            k, e["IS"]["mean"], e["OOS"]["mean"], str(e["OOS"]["ci"]), e["OOS"]["win"], e["OOS"]["pf"],
            e["OOS"]["tail_n"], e["OOS"]["tail_sum"], e["OOS"]["p5mean"], e["OOS"]["maxdd"], e["OOS"]["ex_top3"]))
    print("== E2 selected ==")
    for f, v in sel.items():
        print("  %-14s n=%2d IS %6.3f OOS %6.3f %s" % (f, v["n_tested"], v["IS"]["mean"], v["OOS"]["mean"], v["best"]))


if __name__ == "__main__":
    main()
