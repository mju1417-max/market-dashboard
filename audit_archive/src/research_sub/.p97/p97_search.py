#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""97차 — 지연 진입 기준 패턴 탐색 (IS에서만 규칙 선택 → MID 게이트 → OOS 1회 평가).

사전등록 spec: `.p97/p97_spec.json`.
- 진입: E1(t+1 시가, 기존 P91 기준) / E3(t+3) / E5(t+5)
- 주 목적함수: net h60_E5 (비용 차감, 60분 종가 청산)
- 선택: IS만. 일 20건 FIFO + 종목 30분 쿨다운. n>=40, days>=5, 주 지표 블록부트스트랩 95% CI 하한>0,
        net_h60_E3>0, 보조 3개 중 2개>0.
- 평가: MID(게이트) → OOS 1회.
산출: search_results.json (프로토콜 결과 + 계열별 표 + IS 상위 규칙 설명용)
"""
from __future__ import annotations

import datetime as dt
import itertools
import json
import os
import sys

import numpy as np
import pandas as pd

WS = "<WORKSPACE>"
OUT = os.path.join(WS, "research", ".p97")
KST = dt.timezone(dt.timedelta(hours=9))
KS = [2, 3, 5]
BUDGET, COOLDOWN = 20, 1800
J_PRIMARY, J_E3, J_TP3, J_TP5 = 2, 1, 5, 6

FN = ["ret5", "ret15", "ret30", "ret60", "z_ret5", "z_ret15", "pct5", "vol_ratio", "z_vol", "vcontract",
      "range_pos", "dist_high60", "log_tv60", "ret_from_open", "up_frac10", "tv5_share", "prior15", "ret1_sum5"]
XN = ["r1", "r3", "r10", "tv1", "tv3", "tv5", "tv15", "tv30", "log_tv60x", "tvacc", "dist_dh", "daypos"]
FULL = FN + XN + ["rs60", "rs15", "breadth"]

POOL = [
    ("trend_fo", "ret_from_open", ">=", [0.5, 0.6, 0.7]),
    ("trend_rs", "rs60", ">=", [0.6, 0.7, 0.8]),
    ("trend_r60", "ret60", ">=", [0.5, 0.6, 0.7]),
    ("trend_r30", "ret30", ">=", [0.6, 0.7, 0.8]),
    ("trend_daypos", "daypos", ">=", [0.6, 0.7, 0.8]),
    ("dip_r5", "ret5", "<=", [0.1, 0.2, 0.3]),
    ("dip_r15", "ret15", "<=", [0.1, 0.2, 0.3]),
    ("dip_z5", "z_ret5", "<=", [0.1, 0.3]),
    ("dip_pct", "pct5", "<=", [0.2, 0.3]),
    ("vol_vr", "vol_ratio", ">=", [0.7, 0.8, 0.9]),
    ("vol_zv", "z_vol", ">=", [0.7, 0.8, 0.9]),
    ("vol_share", "tv5_share", ">=", [0.7, 0.8, 0.9]),
    ("vol_acc", "tvacc", ">=", [0.7, 0.8, 0.9]),
    ("struct_dh", "dist_high60", ">=", [0.3, 0.5]),
    ("struct_rp", "range_pos", ">=", [0.5, 0.6]),
    ("struct_vc", "vcontract", "<=", [0.3]),
    ("liq", "log_tv60", ">=", [0.6, 0.8]),
    ("quiet_r5", "ret5", "<=", [0.2]),
    ("quiet_vc", "vcontract", "<=", [0.2]),
    ("quiet_share", "tv5_share", "<=", [0.2]),
]
KIND = {n: n.split("_")[0] for n, *_ in POOL}


def log(*a):
    print(*a, flush=True)


def dstr_of(day):
    return pd.to_datetime(np.asarray(day) * 86400, unit="s", utc=True).tz_convert("Asia/Seoul").strftime("%Y-%m-%d").to_numpy()


def load(mkt, keys=("ts", "sym", "day", "tod", "F", "X", "net", "lab0", "labd", "c", "ent3", "ent5", "rs60", "rs15", "breadth")):
    d = np.load(os.path.join(OUT, f"panel_{mkt}.npz"))
    return {k: d[k] for k in keys}


def col(P, name):
    if name == "abs_ret5":
        return np.abs(P["F"][:, 0])
    if name in FULL[:18]:
        return P["F"][:, FULL[:18].index(name)]
    if name in FULL[18:30]:
        return P["X"][:, FULL[18:30].index(name)]
    return P[name]


def select_production(rows, sym, ts, day, budget=BUDGET, cd=COOLDOWN):
    rows = np.asarray(rows, dtype=np.int64)
    if len(rows) == 0:
        return rows
    key = sym[rows].astype(np.int64) * 10_000_000 + (ts[rows] // cd)
    _, first = np.unique(key, return_index=True)
    rows = rows[np.sort(first)]
    order = np.lexsort((ts[rows], day[rows]))
    rows = rows[order]
    d = day[rows]
    start = np.r_[0, np.flatnonzero(np.diff(d) != 0) + 1]
    lens = np.diff(np.r_[start, len(rows)])
    ranks = np.arange(len(rows)) - np.repeat(start, lens)
    return rows[ranks < budget]


def block_ci(net, day, rows, B=1500, seed=97, q=(2.5, 97.5)):
    if len(rows) < 5:
        return [None, None]
    d = day[rows]
    v = net[rows]
    ok = np.isfinite(v)
    d, v = d[ok], v[ok]
    if len(v) < 5:
        return [None, None]
    o = np.argsort(d, kind="stable")
    d, v = d[o], v[o]
    starts = np.r_[0, np.flatnonzero(np.diff(d) != 0) + 1]
    ends = np.r_[starts[1:], len(d)]
    blocks = [v[s:e] for s, e in zip(starts, ends)]
    rng = np.random.default_rng(seed)
    ms = np.empty(B)
    for b in range(B):
        pick = rng.integers(0, len(blocks), len(blocks))
        ms[b] = np.concatenate([blocks[i] for i in pick]).mean()
    lo, hi = np.percentile(ms, q)
    return [round(float(lo), 4), round(float(hi), 4)]


def metrics(net, lab0, day, rows):
    v = net[rows, J_PRIMARY]
    ok = np.isfinite(v)
    r = rows[ok]
    if len(r) == 0:
        return None
    days = np.unique(day[r])
    out = dict(n=int(len(r)), days=int(len(days)), n_per_day=round(len(r) / max(len(days), 1), 2),
               net=round(float(np.mean(net[r, J_PRIMARY])), 4),
               med=round(float(np.median(net[r, J_PRIMARY])), 4),
               win=round(float(np.mean(net[r, J_PRIMARY] > 0)), 4))
    for nm, j in (("h60_E1", 0), ("h60_E3", 1), ("tp3sl3_E5", 5), ("tp5sl3h120_E5", 6), ("limit_h60", 7)):
        vv = net[r, j]
        vv = vv[np.isfinite(vv)]
        out[f"net_{nm}"] = round(float(np.mean(vv)), 4) if len(vv) else None
    out["prec"] = {f"+{K}%": round(float(lab0[r, i].mean()), 4) for i, K in enumerate(KS)}
    pbd = {}
    for d_ in days:
        m = day[r] == d_
        pbd[str(d_)] = round(float(np.mean(net[r[m], J_PRIMARY])), 3)
    out["per_day"] = pbd
    out["pos_days"] = int(sum(1 for x in pbd.values() if x > 0))
    vv = net[r, J_PRIMARY]
    srt = np.sort(vv)[::-1]
    out["ex_top3_trades"] = round(float(np.mean(srt[3:])), 4) if len(srt) > 4 else None
    if len(days) > 4:
        top3d = sorted(pbd.items(), key=lambda kv: -kv[1])[:3]
        drop = np.isin(day[r], [int(k) for k, _ in top3d])
        out["ex_top3_days"] = round(float(np.mean(vv[~drop])), 4)
    return out


def apply_conds(P, conds, m_):
    mask = np.ones(len(P["ts"]), bool)
    for c in conds:
        v = col(P, c[0]).astype(np.float32)
        v = np.abs(v) if c[0] == "abs_ret5" else v
        mask &= (v >= c[2]) if c[1] == ">=" else (v <= c[2])
    return mask & m_


def period_eval(P, conds, m_):
    rows = np.flatnonzero(apply_conds(P, conds, m_))
    if len(rows) == 0:
        return None, None
    allm = metrics(P["net"], P["lab0"], P["day"], rows)
    sel = select_production(rows, P["sym"], P["ts"], P["day"])
    selm = metrics(P["net"], P["lab0"], P["day"], sel) if len(sel) else None
    if selm:
        selm["ci"] = block_ci(P["net"][:, J_PRIMARY], P["day"], sel)
        base3 = float(P["lab0"][m_, 1].mean())
        selm["base_prec_3"] = round(base3, 4)
        selm["lift_3"] = round(selm["prec"]["+3%"] / max(base3, 1e-9), 3)
    if allm:
        allm["raw_signals"] = int(len(rows))
    return allm, selm


def run(mkt, spec):
    P = load(mkt)
    dstr = dstr_of(P["day"])
    sp = spec["splits"][mkt]
    is_m = dstr <= sp["is_end"]
    oos_m = dstr >= sp["oos_start"]
    mid_m = (dstr >= sp["mid_start"]) & (dstr <= sp["mid_end"]) if sp.get("mid_start") else np.zeros(len(dstr), bool)
    log(f"[{mkt}] IS {len(np.unique(dstr[is_m]))}일 {int(is_m.sum()):,}행 / "
        f"MID {len(np.unique(dstr[mid_m]))}일 {int(mid_m.sum()):,}행 / "
        f"OOS {len(np.unique(dstr[oos_m]))}일 {int(oos_m.sum()):,}행")

    atoms = []
    for name, cname, op, qs in POOL:
        v = col(P, cname).astype(np.float32)
        for q in qs:
            thr = float(np.nanquantile(v[is_m], q))
            atoms.append(dict(name=name, col=cname, op=op, thr=thr, q=q, kind=KIND[name],
                              mask=(v >= thr) if op == ">=" else (v <= thr)))
    v5 = col(P, "ret5").astype(np.float32)
    for q in (0.2, 0.4):
        thr = float(np.nanquantile(np.abs(v5[is_m]), q))
        atoms.append(dict(name="quiet_abs5", col="abs_ret5", op="<=", thr=thr, q=q, kind="quiet",
                          mask=np.abs(v5) <= thr))
    log(f"[{mkt}] 원자 {len(atoms)}")

    combos = [[a] for a in atoms]
    for a, b in itertools.combinations(atoms, 2):
        if a["kind"] == b["kind"] and a["kind"] in ("trend", "dip", "quiet"):
            continue
        if not ({a["kind"], b["kind"]} & {"vol", "struct", "liq"}):
            continue
        combos.append([a, b])
    for a in [x for x in atoms if x["kind"] == "trend"]:
        for b in [x for x in atoms if x["kind"] in ("dip", "quiet")]:
            for c in [x for x in atoms if x["kind"] in ("vol", "struct")]:
                combos.append([a, b, c])
    log(f"[{mkt}] 조합 {len(combos)}")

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
        m = metrics(P["net"], P["lab0"], P["day"], sel)
        if m is None or m["n_per_day"] > 40 or m["n"] < 40 or m["days"] < 5:
            continue
        m["conds"] = sorted([[a["col"], a["op"], round(a["thr"], 8)] for a in cmb])
        m["names"] = sorted(a["name"] for a in cmb)
        res.append(m)
    log(f"[{mkt}] 평가 통과 {len(res)}")
    if not res:
        return dict(market=mkt, n_tests=len(combos), evaluated=0, is_ci_pass=0, survivors=[], top=[], families={})
    res.sort(key=lambda r: -r["net"])

    cand = []
    for r in res[:150]:
        sel = select_production(np.flatnonzero(apply_conds(P, r["conds"], is_m)), P["sym"], P["ts"], P["day"])
        ci = block_ci(P["net"][:, J_PRIMARY], P["day"], sel)
        r["ci"] = ci
        r["n_sec_pos"] = sum(1 for k in ("net_h60_E3", "net_tp3sl3_E5", "net_tp5sl3h120_E5")
                             if (r.get(k) or -9) > 0)
        if ci[0] is None or ci[0] <= 0:
            continue
        if (r.get("net_h60_E3") or -9) <= 0:
            continue
        if r["n_sec_pos"] < 2:
            continue
        cand.append(r)
    log(f"[{mkt}] IS CI 통과 {len(cand)}")

    # ── 프로토콜: 생존 후보만 MID → OOS
    survivors = []
    for r in cand[:3]:
        mid_all, mid_sel = period_eval(P, r["conds"], mid_m) if mid_m.any() else (None, None)
        oos_all, oos_sel = period_eval(P, r["conds"], oos_m)
        survivors.append(dict(conds=r["conds"], names=r["names"], is_net=r["net"], is_ci=r["ci"], is_n=r["n"],
                              is_days=r["days"], is_prec=r["prec"], mid=dict(all=mid_all, budget=mid_sel),
                              oos=dict(all=oos_all, budget=oos_sel)))

    # ── 설명용: IS 상위 규칙 MID/OOS (생존 판정 아님)
    top = []
    for r in res[:6]:
        mid_all, mid_sel = period_eval(P, r["conds"], mid_m) if mid_m.any() else (None, None)
        oos_all, oos_sel = period_eval(P, r["conds"], oos_m)
        top.append(dict(conds=r["conds"], names=r["names"], is_net=r["net"], is_ci=r.get("ci"), is_n=r["n"],
                        is_days=r["days"], is_prec=r["prec"], is_net_E1=r["net_h60_E1"],
                        is_net_E3=r["net_h60_E3"], is_tp3=r["net_tp3sl3_E5"], is_tp5=r["net_tp5sl3h120_E5"],
                        is_win=r["win"], is_ex_top3=r.get("ex_top3_trades"), is_pos_days=r["pos_days"],
                        mid=dict(all=mid_all, budget=mid_sel), oos=dict(all=oos_all, budget=oos_sel)))
        log(f"[{mkt}] top {r['names']} IS {r['net']:+.4f} CI {r.get('ci')} → MID "
            f"{((mid_sel or {}).get('net'))} → OOS {((oos_sel or {}).get('net'))} "
            f"CI {((oos_sel or {}).get('ci'))}")

    # ── 계열별(단일 원자 최선) IS/MID/OOS
    fams = {}
    for r in res:
        if len(r["names"]) != 1:
            continue
        nm = r["names"][0]
        if nm in fams:
            continue
        mid_all, mid_sel = period_eval(P, r["conds"], mid_m) if mid_m.any() else (None, None)
        oos_all, oos_sel = period_eval(P, r["conds"], oos_m)
        fams[nm] = dict(conds=r["conds"], is_net=r["net"], is_n=r["n"], is_prec=r["prec"], is_ci=r.get("ci"),
                        mid_net=((mid_sel or {}).get("net")), oos_net=((oos_sel or {}).get("net")),
                        oos_n=((oos_sel or {}).get("n")), oos_prec3=((oos_sel or {}).get("prec") or {}).get("+3%"))

    # ── 다중검정 진단: IS 상위 300 규칙의 IS↔OOS 순위 상관
    pairs = []
    for r in res[:300]:
        _, oos_sel = period_eval(P, r["conds"], oos_m)
        if oos_sel and oos_sel["n"] >= 3:
            pairs.append([r["net"], oos_sel["net"]])
    ic = None
    if len(pairs) > 20:
        a = pd.Series([x[0] for x in pairs]).rank().to_numpy()
        b = pd.Series([x[1] for x in pairs]).rank().to_numpy()
        ic = round(float(np.corrcoef(a, b)[0, 1]), 4)
    # ── 우주 전체(참조)
    uni = dict(is_net_E5=round(float(np.nanmean(P["net"][is_m, J_PRIMARY])), 4),
               mid_net_E5=round(float(np.nanmean(P["net"][mid_m, J_PRIMARY])), 4) if mid_m.any() else None,
               oos_net_E5=round(float(np.nanmean(P["net"][oos_m, J_PRIMARY])), 4),
               oos_net_E3=round(float(np.nanmean(P["net"][oos_m, J_E3])), 4),
               oos_prec3=round(float(P["lab0"][oos_m, 1].mean()), 4))
    return dict(market=mkt, n_tests=len(combos), evaluated=len(res), is_ci_pass=len(cand),
                is_oos_rank_corr=ic, rank_pairs_n=len(pairs), universe=uni,
                survivors=survivors, top=top, families=fams)


def main(argv):
    spec = json.load(open(os.path.join(OUT, "p97_spec.json")))
    targets = argv[1:] or list(spec["splits"])
    p = os.path.join(OUT, "search_results.json")
    allr = json.load(open(p)) if os.path.exists(p) else {}
    for m in targets:
        allr[m] = run(m, spec)
        json.dump(allr, open(p, "w"), ensure_ascii=False, indent=1, default=str)
        log(f"[{m}] 저장 완료")
    log("done")


if __name__ == "__main__":
    main(sys.argv)
