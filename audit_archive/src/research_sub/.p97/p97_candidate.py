#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""97차 — 최근접 후보 집중 검증(US 눌림·수축 계열) + 3시장 이식 + 선행시간 프로파일."""
from __future__ import annotations

import json
import os
import sys

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from p97_search import (OUT, J_PRIMARY, col, dstr_of, metrics, select_production, block_ci,
                        apply_conds, log)


def load(mkt):
    d = np.load(os.path.join(OUT, f"panel_{mkt}.npz"))
    return {k: d[k] for k in ("ts", "sym", "day", "tod", "F", "X", "net", "lab0", "labd", "diag")}

# 후보 계열(2단계 상위 계열): 고점 대비 깊은 눌림 + 당일 상단 유지 + 변동성 수축
FAMILY = [("dist_dh", 0.05, "pull_dd05"), ("dist_high60", 0.05, "pull_dh05"),
          ("dist_dh", 0.10, "pull_dd10"), ("dist_high60", 0.10, "pull_dh10")]
COND2 = ("daypos", ">=", 0.70)
COND3 = [("vcontract", "<=", 0.30), ("vcontract", "<=", 0.20)]


def thr_of(P, name, op, q, is_m):
    v = col(P, name).astype(np.float32)
    t = float(np.nanquantile(v[is_m], q))
    return t


def profile(P, rows, name):
    Dg = P["diag"]; lab0 = P["lab0"]; net = P["net"]
    if len(rows) == 0:
        return None
    out = dict(name=name, n=int(len(rows)))
    for k in (2, 3, 5):
        out[f"hit{k}_10"] = round(float(np.mean(Dg[rows, 11] >= k)), 4)
        out[f"hit{k}_20"] = round(float(np.mean(Dg[rows, 12] >= k)), 4)
        out[f"hit{k}_30"] = round(float(np.mean(Dg[rows, 13] >= k)), 4)
        out[f"hit{k}_60"] = round(float(np.mean(Dg[rows, 14] >= k)), 4)
    out["net_E5"] = round(float(np.nanmean(net[rows, 2])), 4)
    out["net_E3"] = round(float(np.nanmean(net[rows, 1])), 4)
    out["net_E1"] = round(float(np.nanmean(net[rows, 0])), 4)
    out["net_tp3_E5"] = round(float(np.nanmean(net[rows, 5])), 4)
    out["net_tp5h120_E5"] = round(float(np.nanmean(net[rows, 6])), 4)
    out["net_limit"] = round(float(np.nanmean(net[rows, 7])), 4)
    out["prec"] = {f"+{k}%": round(float(lab0[rows, i].mean()), 4) for i, k in enumerate((2, 3, 5))}
    out["d5_med"] = round(float(np.nanmedian(Dg[rows, 1])), 4)
    out["tod_hist"] = {f"{lo:02d}": int(((P["tod"][rows] // 60) == lo).sum()) for lo in range(24)}
    return out


def main(argv):
    spec = json.load(open(os.path.join(OUT, "p97_spec.json")))
    cpath = os.path.join(OUT, "candidate.json")
    res = json.load(open(cpath)) if os.path.exists(cpath) else {}
    for mkt in (argv[1:] or ["UP", "KR", "US"]):
        P = load(mkt)
        dstr = dstr_of(P["day"])
        sp = spec["splits"][mkt]
        is_m = dstr <= sp["is_end"]
        mid_m = (dstr >= sp["mid_start"]) & (dstr <= sp["mid_end"]) if sp.get("mid_start") else np.zeros(len(dstr), bool)
        oos_m = dstr >= sp["oos_start"]
        rows = {}
        for c1, q1, nm in FAMILY:
            t1 = thr_of(P, c1, "<=", q1, is_m)
            t2 = thr_of(P, COND2[0], COND2[1], COND2[2], is_m)
            for c3, q3 in (("vcontract", 0.30), ("vcontract", 0.20)):
                t3 = thr_of(P, c3, "<=", q3, is_m)
                conds = sorted([[c1, "<=", round(t1, 8)], [COND2[0], ">=", round(t2, 8)], [c3, "<=", round(t3, 8)]])
                key = f"{nm}+daypos70+{c3}{int(q3*100)}"
                all_rows = np.flatnonzero(apply_conds(P, conds, np.ones(len(dstr), bool)))
                per = {}
                for labn, m_ in (("IS", is_m), ("MID", mid_m), ("OOS", oos_m)):
                    r_ = all_rows[m_[all_rows]]
                    sel = select_production(r_, P["sym"], P["ts"], P["day"])
                    mm = metrics(P["net"], P["lab0"], P["day"], sel) if len(sel) else None
                    if mm:
                        mm["ci"] = block_ci(P["net"][:, J_PRIMARY], P["day"], sel)
                        mm["base_prec_3"] = round(float(P["lab0"][m_, 1].mean()), 4)
                        mm["lift_3"] = round(mm["prec"]["+3%"] / max(mm["base_prec_3"], 1e-9), 2)
                        mm["lift_5"] = round(mm["prec"]["+5%"] / max(float(P["lab0"][m_, 2].mean()), 1e-9), 2)
                    per[labn] = dict(budget=mm, raw_n=int(len(r_)))
                per["conds"] = conds
                per["thr"] = dict(t1=round(t1, 6), t2=round(t2, 6), t3=round(t3, 6))
                per["profile_oos"] = profile(P, all_rows[oos_m[all_rows]], key)
                per["profile_is"] = profile(P, all_rows[is_m[all_rows]], key)
                rows[key] = per
                o = (per["OOS"]["budget"] or {})
                log(f"[{mkt}] {key} IS {(per['IS']['budget'] or {}).get('net')} → OOS {o.get('net')} "
                    f"n={o.get('n')} ci={o.get('ci')} lift3={o.get('lift_3')} | OOS lead +5%@10/20/30/60 "
                    f"{(per['profile_oos'] or {}).get('hit5_10')}/{(per['profile_oos'] or {}).get('hit5_20')}/"
                    f"{(per['profile_oos'] or {}).get('hit5_30')}/{(per['profile_oos'] or {}).get('hit5_60')}")
        res[mkt] = rows
        json.dump(res, open(os.path.join(OUT, "candidate.json"), "w"), ensure_ascii=False, indent=1, default=str)
    log("done")


if __name__ == "__main__":
    main(sys.argv)
