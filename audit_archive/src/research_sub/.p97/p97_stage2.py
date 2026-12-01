#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""97차 2단계 — 진단이 지목한 방향(깊은 눌림 + 거래량/추세)을 IS에서만 확정하고 같은 프로토콜로 재검증.

주의: 1단계 사전등록 풀에는 'dist_high60 상위(고점 근접)' 방향만 있었고, 진단(전체표본 AUC)에서
'고점 대비 깊은 눌림' 방향이 더 강하게 나왔다. OOS 오염을 피하기 위해 **방향 확인을 IS로만 다시**
하고(IS AUC), 임계·조건 선택도 IS만, MID 게이트 → OOS 1회를 그대로 지킨다.
"""
from __future__ import annotations

import itertools
import json
import os
import sys

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from p97_search import (OUT, FULL, FN, XN, KST, J_PRIMARY, J_E3, col, dstr_of, load, metrics,
                        select_production, block_ci, apply_conds, period_eval, log)

KIND = {}


def atoms2(P, is_m):
    spec = [
        ("pull_dh05", "dist_high60", "<=", 0.05, "pull"),
        ("pull_dh10", "dist_high60", "<=", 0.10, "pull"),
        ("pull_dh20", "dist_high60", "<=", 0.20, "pull"),
        ("pull_dd05", "dist_dh", "<=", 0.05, "pull"),
        ("pull_dd10", "dist_dh", "<=", 0.10, "pull"),
        ("pull_dd20", "dist_dh", "<=", 0.20, "pull"),
        ("pull_rp20", "range_pos", "<=", 0.20, "pull"),
        ("pull_rp30", "range_pos", "<=", 0.30, "pull"),
        ("pull_r510", "ret5", "<=", 0.10, "pull"),
        ("pull_r520", "ret5", "<=", 0.20, "pull"),
        ("pull_r1520", "ret15", "<=", 0.20, "pull"),
        ("pull_z5", "z_ret5", "<=", 0.20, "pull"),
        ("volsh30", "tv5_share", "<=", 0.30, "vol"),
        ("volsh70", "tv5_share", ">=", 0.70, "vol"),
        ("volvr70", "vol_ratio", ">=", 0.70, "vol"),
        ("volvr80", "vol_ratio", ">=", 0.80, "vol"),
        ("volzv70", "z_vol", ">=", 0.70, "vol"),
        ("volacc70", "tvacc", ">=", 0.70, "vol"),
        ("volacc80", "tvacc", ">=", 0.80, "vol"),
        ("vc20", "vcontract", "<=", 0.20, "struct"),
        ("vc30", "vcontract", "<=", 0.30, "struct"),
        ("trend_fo70", "ret_from_open", ">=", 0.70, "trend"),
        ("trend_r3070", "ret30", ">=", 0.70, "trend"),
        ("trend_rs70", "rs60", ">=", 0.70, "trend"),
        ("trend_daypos70", "daypos", ">=", 0.70, "trend"),
        ("liq60", "log_tv60", ">=", 0.60, "liq"),
    ]
    out = []
    for name, cname, op, q, kind in spec:
        v = col(P, cname).astype(np.float32)
        thr = float(np.nanquantile(v[is_m], q))
        out.append(dict(name=name, col=cname, op=op, thr=thr, q=q, kind=kind,
                        mask=(v >= thr) if op == ">=" else (v <= thr)))
    return out


def main(argv):
    spec = json.load(open(os.path.join(OUT, "p97_spec.json")))
    targets = argv[1:] or list(spec["splits"])
    p = os.path.join(OUT, "stage2_results.json")
    allr = json.load(open(p)) if os.path.exists(p) else {}
    for mkt in targets:
        P = load(mkt)
        dstr = dstr_of(P["day"])
        sp = spec["splits"][mkt]
        is_m = dstr <= sp["is_end"]
        mid_m = (dstr >= sp["mid_start"]) & (dstr <= sp["mid_end"]) if sp.get("mid_start") else np.zeros(len(dstr), bool)
        oos_m = dstr >= sp["oos_start"]
        net = P["net"]; lab0 = P["lab0"]; labd = P["labd"]
        # IS 전용 방향 확인 (AUC)
        def auc_is(v, pos):
            a = v[is_m & pos]; b = v[is_m & ~pos]
            if len(a) < 50 or len(b) < 50:
                return None
            r = pd.Series(np.concatenate([a, b])).rank().to_numpy()
            return round(float((r[:len(a)].sum() - len(a) * (len(a) + 1) / 2) / (len(a) * len(b))), 4)
        dirchk = {}
        for nm, cname in (("dist_high60", "dist_high60"), ("dist_dh", "dist_dh"), ("range_pos", "range_pos"),
                          ("ret_from_open", "ret_from_open"), ("log_tv60", "log_tv60")):
            v = col(P, cname).astype(np.float32)
            dirchk[nm] = dict(auc_labd3_is=auc_is(v, labd[:, 1] == 1), auc_labd5_is=auc_is(v, labd[:, 2] == 1),
                              auc_lab03_is=auc_is(v, lab0[:, 1] == 1))
        # 같은 시각 단면 중앙값(시장 공통 드리프트) — 초과수익 계산용
        med_ts = pd.Series(net[:, J_PRIMARY]).groupby(pd.Series(P["ts"])).transform("median").to_numpy()
        exc = (net[:, J_PRIMARY] - med_ts).astype(np.float32)

        atoms = atoms2(P, is_m)
        combos = [[a] for a in atoms]
        for a, b in itertools.combinations(atoms, 2):
            if a["kind"] == b["kind"] and a["kind"] in ("pull", "trend"):
                continue
            if not ({a["kind"], b["kind"]} & {"vol", "struct", "liq"}):
                continue
            combos.append([a, b])
        for a in [x for x in atoms if x["kind"] == "pull"]:
            for b in [x for x in atoms if x["kind"] == "trend"]:
                for c in [x for x in atoms if x["kind"] in ("vol", "struct")]:
                    combos.append([a, b, c])
        res = []
        for cmb in combos:
            mask = np.ones(len(P["ts"]), bool)
            for a in cmb:
                mask &= a["mask"]
            rows = np.flatnonzero(mask & is_m)
            if len(rows) < 20:
                continue
            sel = select_production(rows, P["sym"], P["ts"], P["day"])
            if len(sel) < 15:
                continue
            mm = metrics(net, lab0, P["day"], sel)
            if mm is None or mm["n"] < 40 or mm["days"] < 5 or mm["n_per_day"] > 40:
                continue
            mm["excess"] = round(float(np.mean(exc[sel])), 4)
            mm["conds"] = sorted([[a["col"], a["op"], round(a["thr"], 8)] for a in cmb])
            mm["names"] = sorted(a["name"] for a in cmb)
            res.append(mm)
        res.sort(key=lambda r: -r["net"])
        log(f"[{mkt}] stage2 시험 {len(combos)} 평가 {len(res)} 최고 {res[0]['net'] if res else None}")
        # IS CI 부착 → 상위 12개만
        top = []
        for r in res[:12]:
            sel = select_production(np.flatnonzero(apply_conds(P, r["conds"], is_m)), P["sym"], P["ts"], P["day"])
            r["ci"] = block_ci(net[:, J_PRIMARY], P["day"], sel)
            r["ci_excess"] = block_ci(exc, P["day"], sel)
            mid_a, mid_s = period_eval(P, r["conds"], mid_m) if mid_m.any() else (None, None)
            oos_a, oos_s = period_eval(P, r["conds"], oos_m)
            rows_o = np.flatnonzero(apply_conds(P, r["conds"], oos_m))
            oos_exc = round(float(np.mean(exc[rows_o])), 4) if len(rows_o) else None
            top.append(dict(conds=r["conds"], names=r["names"], is_net=r["net"], is_ci=r["ci"], is_n=r["n"],
                            is_days=r["days"], is_prec=r["prec"], is_excess=r.get("excess"),
                            is_e1=r["net_h60_E1"], is_e3=r["net_h60_E3"], is_tp3=r["net_tp3sl3_E5"],
                            is_tp5=r["net_tp5sl3h120_E5"], is_pos_days=r["pos_days"],
                            oos_excess_all=oos_exc,
                            mid=dict(all=mid_a, budget=mid_s), oos=dict(all=oos_a, budget=oos_s)))
            log(f"[{mkt}] s2 {r['names']} IS {r['net']:+.4f} CI {r['ci']} ex {r['excess']:+.4f} → MID "
                f"{((mid_s or {}).get('net'))} → OOS {((oos_s or {}).get('net'))} CI {((oos_s or {}).get('ci'))} ex {oos_exc}")
        allr[mkt] = dict(direction_is=dirchk, n_tests=len(combos), n_eval=len(res), top=top)
        json.dump(allr, open(p, "w"), ensure_ascii=False, indent=1, default=str)
    log("done")


if __name__ == "__main__":
    main(sys.argv)
