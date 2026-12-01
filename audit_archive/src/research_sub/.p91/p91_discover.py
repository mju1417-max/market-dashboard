#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""91차 — 2단계: 사건·대조군 비교 + 후보 규칙 탐색(IS 전용) v3.

- 사건: t에서 전방 60분 고가가 종가 대비 +K%(2/3/5) 이상. t = 상승 직전 마지막 판단봉. 종목당 120분 비중복.
- 대조군: 같은 시장·30분 시간대·유동성 5분위·변동성 5분위의 '오르지 않은' 다른 종목.
- 규칙 탐색: IS 구간만. 목적함수는 **비용 차감 후 건당 순손익**(7개 청산 사양 × 사전등록).
- 규칙은 F 18열(Shadow 스캐너와 동일 특징)만 쓰고, 실제 운영과 같은 **종목 30분 쿨다운 + 하루 20건 FIFO**를 적용해 계산한다.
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
OUT = os.path.join(WS, "research", ".p91")
KST = dt.timezone(dt.timedelta(hours=9))
KS = [2, 3, 5]
EXITS = ["TP2/SL3 h60", "TP3/SL3 h60", "TP5/SL3 h60", "TP5/SL3 h120", "보유60분 종가", "TP2/SL1.5 h60", "TP3/SL1.5 h60"]

FN = ["ret5", "ret15", "ret30", "ret60", "z_ret5", "z_ret15", "pct5", "vol_ratio", "z_vol", "vcontract",
      "range_pos", "dist_high60", "log_tv60", "ret_from_open", "up_frac10", "tv5_share", "prior15", "ret1_sum5"]
XN = ["r1", "r3", "r10", "tv1", "tv3", "tv5", "tv15", "tv30", "log_tv60x", "tvacc", "dist_dh", "daypos"]

SPLIT = {
    "UP": dict(is_end="2026-11-22", oos_start="2026-11-23"),
    "KR": dict(is_end="2026-11-23", oos_start="2026-11-24"),
    "US": dict(is_end="2026-11-20", oos_start="2026-11-23"),
}
BUDGET, COOLDOWN = 20, 1800
POOL = [
    ("trend_fo", "ret_from_open", ">=", [0.5, 0.6, 0.7]),
    ("trend_rs", "rs60", ">=", [0.6, 0.7, 0.8]),
    ("trend_r60", "ret60", ">=", [0.5, 0.6, 0.7]),
    ("trend_r30", "ret30", ">=", [0.6, 0.7, 0.8]),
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
]
KIND = {n: n.split("_")[0] for n, *_ in POOL}


def log(*a):
    print(*a, flush=True)


def day_labels(day):
    return pd.to_datetime(np.asarray(day) * 86400, unit="s", utc=True).tz_convert("Asia/Seoul").strftime("%Y-%m-%d").to_numpy()


def load(mkt):
    d = np.load(os.path.join(OUT, f"panel_{mkt}.npz"))
    out = {k: d[k] for k in d.files}
    out["dstr"] = day_labels(out["day"])
    out["FF"] = np.concatenate([out["F"], out["X"], out["rs60"][:, None], out["rs15"][:, None],
                                out["breadth"][:, None]], 1)
    out["FN2"] = FN + XN + ["rs60", "rs15", "breadth"]
    return out


def dedupe_events(sym, ts, mask, gap=7200):
    idx = np.flatnonzero(mask)
    if len(idx) == 0:
        return idx
    idx = idx[np.lexsort((ts[idx], sym[idx]))]
    keep, last = [], {}
    for i in idx:
        s = int(sym[i])
        if int(ts[i]) - last.get(s, -10 ** 12) >= gap:
            keep.append(i)
            last[s] = int(ts[i])
    return np.array(keep, dtype=np.int64)


def auc(a, b):
    a = a[np.isfinite(a)]
    b = b[np.isfinite(b)]
    if len(a) < 5 or len(b) < 5:
        return None
    r = pd.Series(np.concatenate([a, b])).rank().to_numpy()
    ra = r[:len(a)].sum()
    return float((ra - len(a) * (len(a) + 1) / 2) / (len(a) * len(b)))


def binom_p(k, n, p0):
    if n == 0 or p0 <= 0:
        return 1.0
    from scipy.stats import binom
    return float(binom.sf(k - 1, n, p0))


def select_production(rows, sym, ts, day, budget=BUDGET, cd=COOLDOWN):
    """운영 선택과 동일 의미: 종목 30분 쿨다운 + 하루 budget건 FIFO.

    완전 벡터화를 위해 쿨다운은 '종목 × 30분 버킷 첫 신호'로 근사한다(경계 1버킷 차이만 남는다).
    """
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


def analyse_market(mkt, K_primary=3):
    t0 = dt.datetime.now()
    P = load(mkt)
    sp = SPLIT[mkt]
    dstr = P["dstr"]
    is_m = dstr <= sp["is_end"]
    oos_m = dstr >= sp["oos_start"]
    ts, sym, F, X, FF = P["ts"], P["sym"], P["F"], P["X"], P["FF"]
    lab, net = P["lab"], P["net"]
    ki = KS.index(K_primary)
    res = dict(market=mkt, split=sp, rows=int(len(ts)), is_days=sorted(set(dstr[is_m])),
               oos_days=sorted(set(dstr[oos_m])), is_rows=int(is_m.sum()), oos_rows=int(oos_m.sum()),
               base_rate_is={}, base_rate_oos={}, events_is={}, events_oos={}, exits=EXITS,
               cost_model=dict(budget_per_day=BUDGET, cooldown_sec=COOLDOWN))
    for j, K in enumerate(KS):
        res["base_rate_is"][K] = round(float(lab[is_m, j].mean()), 4)
        res["base_rate_oos"][K] = round(float(lab[oos_m, j].mean()), 4)
        res["events_is"][K] = int(len(dedupe_events(sym[is_m], ts[is_m], lab[is_m, j] == 1)))
        res["events_oos"][K] = int(len(dedupe_events(sym[oos_m], ts[oos_m], lab[oos_m, j] == 1)))
    log(f"[{mkt}] IS {len(res['is_days'])}일 {res['is_rows']:,}행 / OOS {len(res['oos_days'])}일 {res['oos_rows']:,}행 "
        f"· 사건 IS {res['events_is']} OOS {res['events_oos']} · 기준율 IS {res['base_rate_is']}")

    # ── 사건 vs 대조군
    rows_is = np.flatnonzero(is_m)
    ev = dedupe_events(sym[is_m], ts[is_m], lab[is_m, ki] == 1)
    ev_g = rows_is[ev]
    liq = np.searchsorted(np.nanquantile(F[is_m, 12], [0.2, 0.4, 0.6, 0.8]), F[:, 12])
    vol = np.searchsorted(np.nanquantile(F[is_m, 9], [0.2, 0.4, 0.6, 0.8]), F[:, 9])
    strata = ((P["tod"] // 30).astype(np.int64) * 100 + liq * 10 + vol)
    rng = np.random.default_rng(91)
    by = {}
    for i in rows_is:
        if lab[i, ki] != 1:
            by.setdefault(int(strata[i]), []).append(int(i))
    ctrl = []
    for i in ev_g:
        cand = by.get(int(strata[i])) or [int(x) for x in rng.integers(0, len(rows_is), 2)]
        pick = cand[int(rng.integers(0, len(cand)))]
        if int(sym[pick]) == int(sym[i]) and len(cand) > 1:
            pick = cand[int(rng.integers(0, len(cand)))]
        ctrl.append(int(pick))
    ctrl = np.array(ctrl, dtype=np.int64)
    comp = []
    for ci, name in enumerate(P["FN2"]):
        a, b = FF[ev_g, ci].astype(float), FF[ctrl, ci].astype(float)
        comp.append(dict(feature=name, event_median=round(float(np.nanmedian(a)), 6) if len(a) else None,
                         control_median=round(float(np.nanmedian(b)), 6) if len(b) else None,
                         auc_event_vs_control=auc(a, b)))
    res["event_vs_control"] = dict(n_event=int(len(ev_g)), n_control=int(len(ctrl)), rows=comp,
                                   strata="30분 시간대 × 유동성(log_tv60) 5분위 × 변동성(vcontract) 5분위, 다른 종목 1:1")
    pre = {}
    for name, vec in (("가격 1분(%)", X[:, 0]), ("가격 3분(%)", X[:, 1]), ("가격 5분(%)", F[:, 0] * 100),
                      ("가격 10분(%)", X[:, 2]), ("가격 15분(%)", F[:, 1] * 100),
                      ("가격 30분(%)", F[:, 2] * 100), ("가격 60분(%)", F[:, 3] * 100)):
        pre[name] = dict(event=round(float(np.nanmedian(vec[ev_g])), 4),
                         control=round(float(np.nanmedian(vec[ctrl])), 4),
                         auc=auc(vec[ev_g].astype(float), vec[ctrl].astype(float)))
    tv = {}
    for name, name_x in (("거래대금 5분", "tv5"), ("거래대금 15분", "tv15"), ("거래대금 30분", "tv30"),
                         ("거래대금 60분(log)", "log_tv60x")):
        ci = P["FN2"].index(name_x)
        vec = FF[:, ci]
        tv[name] = dict(event=round(float(np.nanmedian(vec[ev_g])), 3),
                        control=round(float(np.nanmedian(vec[ctrl])), 3),
                        auc=auc(vec[ev_g].astype(float), vec[ctrl].astype(float)))
    res["pre_movement"] = dict(price=pre, turnover=tv,
                               note="거래대금은 log1p 값(5/15/30분)과 log(60분). 원화·달러 환산은 log_tv60x expm1")

    # ── 규칙 탐색
    col = {n: i for i, n in enumerate(P["FN2"])}
    base_is = float(lab[is_m, ki].mean())
    atoms = []
    for name, cname, op, qs in POOL:
        v = FF[:, col[cname]]
        for q in qs:
            thr = float(np.nanquantile(v[is_m], q))
            atoms.append(dict(name=name, col=cname, cidx=col[cname], op=op, thr=thr, q=q, kind=KIND[name],
                              mask=(v >= thr) if op == ">=" else (v <= thr)))
    lab_k = lab[:, ki] == 1
    days_is = sorted(set(dstr[is_m]))
    day_idx = {}
    for d_ in days_is:
        day_idx[d_] = np.flatnonzero(is_m & (dstr == d_))

    def eval_mask(mask, boot=False):
        m = mask & is_m
        sel = select_production(np.flatnonzero(m), sym, ts, P["day"])
        if len(sel) < 15:
            return None
        nd = int(len(np.unique(dstr[sel])))
        outd = dict(n=int(len(sel)), days=nd, n_per_day=round(len(sel) / max(nd, 1), 2),
                    touch_pct=round(100 * len(sel) / max(int(m.sum()), 1), 4))
        outd["precision"] = {f"+{K}%": round(float(lab[sel, j].mean()), 4) for j, K in enumerate(KS)}
        outd["lift"] = {f"+{K}%": round(float(lab[sel, j].mean()) / max(base_is if j == ki else float(lab[is_m, j].mean()), 1e-9), 3)
                        for j, K in enumerate(KS)}
        outd["p_event"] = {f"+{K}%": binom_p(int(lab[sel, j].sum()), len(sel), float(lab[is_m, j].mean()))
                           for j, K in enumerate(KS)}
        pbd = {str(d_): net[sel[dstr[sel] == d_], :] for d_ in np.unique(dstr[sel])}
        outd["mean_net"] = {EXITS[e]: round(float(np.nanmean(net[sel, e])), 4) for e in range(len(EXITS))}
        outd["med_net"] = {EXITS[e]: round(float(np.nanmedian(net[sel, e])), 4) for e in range(len(EXITS))}
        outd["pos_days"] = {EXITS[e]: int(sum(1 for d_ in pbd if np.nanmean(pbd[d_][:, e]) > 0)) for e in range(len(EXITS))}
        outd["ci95"] = {}
        if boot:
            rng2 = np.random.default_rng(7)
            for e in range(len(EXITS)):
                arrs = [pbd[d_][:, e][np.isfinite(pbd[d_][:, e])] for d_ in pbd]
                arrs = [a for a in arrs if len(a)]
                if len(arrs) < 2:
                    continue
                ms = []
                for _ in range(1200):
                    pick = [arrs[int(rng2.integers(0, len(arrs)))] for _ in range(len(arrs))]
                    ms.append(float(np.concatenate(pick).mean()))
                ms.sort()
                outd["ci95"][EXITS[e]] = [round(ms[int(0.025 * len(ms))], 4), round(ms[int(0.975 * len(ms)) - 1], 4)]
            outd["per_day_net"] = {str(d_): {EXITS[e]: round(float(np.nanmean(pbd[d_][:, e])), 3)
                                             for e in range(len(EXITS))} for d_ in pbd}
        return outd

    combos = [[a] for a in atoms]
    for a, b in itertools.combinations(atoms, 2):
        if a["kind"] == b["kind"] and a["kind"] in ("trend", "dip"):
            continue
        pair = {a["kind"], b["kind"]}
        if not (pair & {"vol", "struct", "liq"}):
            continue
        combos.append([a, b])
    for a in [x for x in atoms if x["kind"] == "trend"]:
        for b in [x for x in atoms if x["kind"] == "dip"]:
            for c in [x for x in atoms if x["kind"] in ("vol", "struct")]:
                combos.append([a, b, c])
    evaluated = []
    for cmb in combos:
        mask = np.ones(len(ts), bool)
        for a in cmb:
            mask &= a["mask"]
        r = eval_mask(mask)
        if r is None or r["n_per_day"] > 40:
            continue
        r["conds"] = [[a["col"], a["op"], round(a["thr"], 8)] for a in sorted(cmb, key=lambda x: x["col"])]
        r["names"] = sorted(a["name"] for a in cmb)
        evaluated.append(r)
    n_tests = max(len(evaluated), 1)
    for r in evaluated:
        r["p_bonf"] = {k: min(1.0, v * n_tests * len(EXITS)) for k, v in r["p_event"].items()}
    best = []
    for r in evaluated:
        e = max(range(len(EXITS)), key=lambda e: r["mean_net"][EXITS[e]])
        r["best_exit"] = EXITS[e]
        r["best_net"] = r["mean_net"][EXITS[e]]
        r["best_pos_days"] = r["pos_days"][EXITS[e]]
        best.append(r)
    best.sort(key=lambda r: -r["best_net"])
    top = []
    for r in best[:25]:
        cmb = [a for a in atoms if [a["col"], a["op"], round(a["thr"], 8)] in r["conds"]]
        mask = np.ones(len(ts), bool)
        for a in cmb:
            mask &= a["mask"]
        r2 = eval_mask(mask, boot=True)
        if r2:
            r.update({"ci95": r2.get("ci95", {}), "per_day_net": r2.get("per_day_net", {})})
        top.append(r)
    min_net = {"UP": 0.15, "KR": 0.25, "US": 0.15}[mkt]
    min_days = {"UP": 5, "KR": 2, "US": 3}[mkt]
    sel = []
    for r in best:
        e = r["best_exit"]
        if r["best_net"] < min_net or r["days"] < min_days:
            continue
        if r["best_pos_days"] < max(2, int(0.7 * r["days"])):
            continue
        if r["n_per_day"] < 0.2:
            continue
        r2 = dict(r)
        cmb = [a for a in atoms if [a["col"], a["op"], round(a["thr"], 8)] in r["conds"]]
        mask = np.ones(len(ts), bool)
        for a in cmb:
            mask &= a["mask"]
        rr = eval_mask(mask, boot=True)
        if rr:
            r2.update({"ci95": rr.get("ci95", {}), "per_day_net": rr.get("per_day_net", {})})
        ci = (r2.get("ci95") or {}).get(e) or [0, 0]
        if ci[0] <= 0:
            continue
        sel.append(r2)
    sel.sort(key=lambda r: -r["best_net"])
    uniq = []
    for r in sel:
        sig = json.dumps(r["conds"])
        if any(json.dumps(u["conds"]) == sig for u in uniq):
            continue
        uniq.append(r)
        if len(uniq) >= 5:
            break
    res["search"] = dict(n_tests=n_tests, family_size=n_tests * len(EXITS), k_primary=K_primary,
                         base_is=base_is, min_net=min_net, evaluated=len(evaluated),
                         baseline_mean_net={EXITS[e]: round(float(np.nanmean(net[is_m, e])), 4) for e in range(len(EXITS))},
                         baseline_hold=round(float(np.nanmean(net[is_m, 4])), 4))
    res["top"] = [{k: v for k, v in r.items() if k != "per_day_net"} for r in top]
    res["selected"] = uniq
    log(f"[{mkt}] 시험 {n_tests}×7 · 상위 {round(best[0]['best_net'],3) if best else None} · 통과 {len(uniq)} · "
        f"{round((dt.datetime.now()-t0).total_seconds(),1)}s")
    json.dump(res, open(os.path.join(OUT, f"discovery_{mkt}.json"), "w"), ensure_ascii=False, indent=1, default=str)
    return res


def main(argv):
    targets = argv[1:] or list(SPLIT)
    p = os.path.join(OUT, "candidates_IS.json")
    cand = json.load(open(p)) if os.path.exists(p) else {}
    ckp = os.path.join(OUT, "checkpoint.json")
    ck = json.load(open(ckp)) if os.path.exists(ckp) else {}
    for m in targets:
        r = analyse_market(m)
        cand[m] = dict(selected=r["selected"], search=r["search"], split=r["split"],
                       events_is=r["events_is"], base_rate_is=r["base_rate_is"])
        json.dump(cand, open(p, "w"), ensure_ascii=False, indent=1, default=str)
        ck.setdefault("discover", {})[m] = dict(at=dt.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
                                                n_tests=r["search"]["n_tests"], n_selected=len(r["selected"]))
        ck["next"] = "verify"
        json.dump(ck, open(ckp, "w"), ensure_ascii=False, indent=1)
    print(json.dumps({m: len(v["selected"]) for m, v in cand.items()}, ensure_ascii=False))


if __name__ == "__main__":
    main(sys.argv)
