#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P103-2b — 같은 진입에서 120분 만기 vs 조건부 청산. READ-ONLY.
각 규칙에 청산시점(off)까지 붙여 '평균보유가 같은 고정정책'과 비교한다(조건의 증분가치 측정).
"""
from __future__ import annotations

import json
import os

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
SPLIT = 20744
COST = 0.1999


def load():
    m = np.load(os.path.join(HERE, "mat_E1.npz"))
    p = np.load(os.path.join(HERE, "paths_E1.npz"))
    assert np.allclose(m["E"], p["E"]), "row misalignment"
    return dict(CL=m["close"].astype(np.float64), HI=m["high"].astype(np.float64),
                LO=m["low"].astype(np.float64), E=m["E"], day=m["day"], P=p)


class Sim:
    def __init__(self, D):
        self.CL, self.HI, self.LO, self.E, self.day = D["CL"], D["HI"], D["LO"], D["E"], D["day"]
        self.valid = np.isfinite(self.CL)
        self.n, self.T = self.CL.shape
        self.last = np.where(self.valid.any(1), self.T - 1 - np.argmax(self.valid[:, ::-1], 1), 0)
        self.P = D["P"]

    def px_at(self, k):
        out = np.empty(self.n)
        sub = self.valid[:, k:]
        any_ = sub.any(1)
        j = np.argmax(sub, 1) + k
        idx = np.where(any_, j, self.last)
        out = self.CL[np.arange(self.n), idx]
        return out, idx.astype(np.float64)

    def net(self, px):
        return (px / self.E - 1.0) * 100.0 - COST

    def trail(self, trail=12.0, k0=0, k1=1440):
        px, off = self.px_at(k1)
        done = np.zeros(self.n, bool)
        sub = self.valid[:, :k0 + 1]
        peak = np.max(np.where(sub, self.HI[:, :k0 + 1], -np.inf), axis=1)
        peak = np.maximum(peak, self.E)
        for j in range(k0, min(k1, self.T)):
            live = ~done & self.valid[:, j]
            if not live.any():
                continue
            lvl = peak * (1 - trail / 100.0)
            hit = live & (peak > self.E) & (self.LO[:, j] <= lvl)
            if hit.any():
                px[hit] = np.minimum(lvl[hit], self.CL[hit, j])
                off[hit] = j
                done |= hit
            upd = live & (self.HI[:, j] > peak)
            peak = np.where(upd, self.HI[:, j], peak)
        off = np.where(done, off, self.last)
        return px, off


def build(sim, P):
    kind = P["kind"]
    n = sim.n
    rr = sim.P
    if kind == "fixed":
        px, off = sim.px_at(P["hold"])
        return sim.net(px), off, np.zeros(n, np.int8)
    if kind == "trail":
        px, off = sim.trail(P["trail"], 0, P.get("hor", 1440))
        return sim.net(px), off, np.zeros(n, np.int8)
    bpx, boff = sim.px_at(P.get("base", 120))
    px, off = bpx.copy(), boff.copy()
    reason = np.zeros(n, np.int8)
    if kind in ("cut", "lock", "lockcut", "cut_ext", "lock_cut_ext"):
        k = P.get("k", 60)
        kpx, koff = sim.px_at(k)
        cond = np.zeros(n, bool)
        if kind in ("cut", "cut_ext"):
            cond = rr[f"r_{k}"] <= -P["a"]
            if P.get("b") is not None:
                cond &= rr[f"mfe_{k}"] < P["b"]
        if kind in ("lock", "lockcut", "lock_cut_ext"):
            lk = (rr[f"mfe_{k}"] >= P["g"]) & (rr[f"r_{k}"] <= rr[f"mfe_{k}"] - P["d"])
            if P.get("pos"):
                lk &= rr[f"r_{k}"] >= 0
            cond |= lk
        px[cond] = kpx[cond]; off[cond] = koff[cond]; reason[cond] = 1
    if kind in ("ext", "cut_ext", "lock_cut_ext"):
        gate = np.ones(n, bool)
        if P.get("x") is not None:
            gate &= rr["r_120"] >= P["x"]
        if P.get("y") is not None:
            gate &= rr["posr_120"] >= P["y"]
        if P.get("z") is not None:
            gate &= rr["mfe_120"] >= P["z"]
        if P.get("neg"):
            gate = ~gate
        gate &= reason == 0
        if P.get("mode") == "trail":
            tpx, toff = sim.trail(P.get("trail", 12.0), 121, P.get("hor", 1440))
        else:
            tpx, toff = sim.px_at(P.get("hor", 1440))
        px[gate] = tpx[gate]; off[gate] = toff[gate]; reason[gate] = 2
    return sim.net(px), off, reason


def boot_ci(x, day, B=3000, seed=7):
    x = np.asarray(x, float); day = np.asarray(day)
    if len(x) < 5:
        return [None, None]
    ud = np.unique(day)
    o = np.argsort(day); xs, ds = x[o], day[o]
    st = np.searchsorted(ds, ud); en = np.searchsorted(ds, ud, side="right")
    rng = np.random.default_rng(seed)
    out = np.empty(B)
    for b in range(B):
        p = rng.integers(0, len(ud), len(ud))
        out[b] = np.concatenate([xs[st[q]:en[q]] for q in p]).mean()
    return [round(float(np.percentile(out, 2.5)), 3), round(float(np.percentile(out, 97.5)), 3)]


def maxdd(net, day):
    ud = np.unique(day)
    dm = np.array([net[day == d].mean() for d in ud])
    c = np.cumsum(dm)
    return round(float((c - np.maximum.accumulate(c)).min()), 3)


def stats(net, day, mask=None):
    if mask is None:
        mask = np.ones(len(net), bool)
    ok = mask & np.isfinite(net)
    x = net[ok]; d = day[ok]
    if len(x) == 0:
        return None
    srt = np.sort(x)
    pos = x[x > 0].sum(); neg = x[x < 0].sum()
    tail = x <= -3.0
    b5 = srt[:max(1, int(round(len(x) * 0.05)))]
    return dict(n=int(len(x)), mean=round(float(x.mean()), 3), total=round(float(x.sum()), 1),
                win=round(float((x > 0).mean()), 3), pf=round(float(pos / max(-neg, 1e-9)), 3),
                tail_n=int(tail.sum()), tail_sum=round(float(x[tail].sum()), 1),
                p5mean=round(float(b5.mean()), 3), p5=round(float(np.percentile(x, 5)), 3),
                med=round(float(np.median(x)), 3), mx=round(float(x.max()), 2), mn=round(float(x.min()), 2),
                ex_top1=round(float((x.sum() - srt[-1]) / (len(x) - 1)), 3) if len(x) > 1 else None,
                ex_top3=round(float((x.sum() - srt[-3:].sum()) / (len(x) - 3)), 3) if len(x) > 3 else None,
                maxdd=maxdd(x, d), ci=boot_ci(x, d))


def main():
    D = load(); sim = Sim(D); P = sim.P
    is_ = sim.day < SPLIT; oos = ~is_
    R = {}

    def add(name, rule, family):
        net, off, reason = build(sim, rule)
        R[name] = dict(family=family, rule={k: v for k, v in rule.items() if k != "r"},
                       net=net, off=off, reason=reason)

    for h in (60, 120, 240, 480, 720, 1440):
        add(f"fixed{h}", dict(kind="fixed", hold=h), "baseline")
    for tr in (8.0, 12.0, 20.0):
        add(f"trail{tr:g}", dict(kind="trail", trail=tr, hor=1440), "baseline")

    # A: 조기 컷 (폭넓게 / 좁게)
    for k in (30, 45, 60):
        for a in (1.5, 2.0, 2.5, 3.0, 3.5, 4.0, 5.0):
            add(f"A_k{k}_a{a:g}", dict(kind="cut", k=k, a=a), "A_cut")
        for a in (2.0, 3.0, 4.0):
            for b in (0.5, 1.0):
                add(f"A_k{k}_a{a:g}_b{b:g}", dict(kind="cut", k=k, a=a, b=b), "A_cutpeak")
    # B: 이익 잠금(고점 반납)
    for k in (30, 45, 60):
        for g in (1.5, 2.0, 2.5, 3.0):
            for d in (0.5, 1.0, 1.5, 2.0):
                add(f"B_k{k}_g{g:g}_d{d:g}", dict(kind="lock", k=k, g=g, d=d), "B_lock")
                add(f"Bp_k{k}_g{g:g}_d{d:g}", dict(kind="lock", k=k, g=g, d=d, pos=1), "B_lock_profit")
    # C: 120분 조건부 연장
    for x in (-3.0, -2.0, -1.0, -0.5, 0.0, 0.5, 1.0, 2.0):
        for h in (240, 480, 720, 1440):
            add(f"C_x{x:g}_h{h}", dict(kind="ext", x=x, hor=h), "C_ext_fixed")
        add(f"Ct_x{x:g}", dict(kind="ext", x=x, mode="trail", trail=12.0), "C_ext_trail")
    for y in (10, 20, 30, 40, 50, 60, 70):
        for h in (480, 1440):
            add(f"C_y{y}_h{h}", dict(kind="ext", y=y, hor=h), "C_ext_fixed")
        add(f"Ct_y{y}", dict(kind="ext", y=y, mode="trail", trail=12.0), "C_ext_trail")
    for z in (0.0, 1.0, 2.0, 3.0, 4.0):
        for h in (480, 1440):
            add(f"C_z{z:g}_h{h}", dict(kind="ext", z=z, hor=h), "C_ext_fixed")
        add(f"Ct_z{z:g}", dict(kind="ext", z=z, mode="trail", trail=12.0), "C_ext_trail")
    for x in (-1.0, 0.0):
        for y in (20, 40):
            for h in (480, 1440):
                add(f"C_xy{x:g}_{y}_h{h}", dict(kind="ext", x=x, y=y, hor=h), "C_ext_fixed")
    # D: 컷 + 연장
    for k in (45, 60):
        for a in (2.5, 3.0, 4.0):
            for x in (-1.0, 0.0):
                add(f"D_k{k}_a{a:g}_x{x:g}_t", dict(kind="cut_ext", k=k, a=a, x=x, mode="trail",
                                                  trail=12.0), "D_cut_ext")
                add(f"D_k{k}_a{a:g}_x{x:g}_h", dict(kind="cut_ext", k=k, a=a, x=x, hor=1440), "D_cut_ext")

    # 평가
    res = {"meta": dict(n=int(sim.n), n_is=int(is_.sum()), n_oos=int(oos.sum()),
                        split_day=SPLIT, cost=COST, n_rules=len(R)), "rules": {}}
    for nm, v in R.items():
        e = dict(family=v["family"], rule=v["rule"],
                 IS=stats(v["net"], sim.day, is_), OOS=stats(v["net"], sim.day, oos),
                 hold_is=round(float(np.nanmean(v["off"][is_])), 1),
                 hold_oos=round(float(np.nanmean(v["off"][oos])), 1),
                 exit_early=round(float((v["reason"] == 1)[oos].mean()), 3),
                 M120=v["net"] - R["fixed120"]["net"],
                 M1440=v["net"] - R["fixed1440"]["net"])
        res["rules"][nm] = e

    # 기준선 요약
    res["baseline"] = {nm: dict(IS=R[nm] and res["rules"][nm]["IS"], OOS=res["rules"][nm]["OOS"],
                                hold_oos=res["rules"][nm]["hold_oos"])
                       for nm in ("fixed60", "fixed120", "fixed240", "fixed480", "fixed720",
                                  "fixed1440", "trail8", "trail12", "trail20")}

    # 평균보유 일치 고정정책 대비 증분 (조건의 가치)
    def matched(hold, msk):
        k = int(round(hold))
        px, off = sim.px_at(k)
        net = sim.net(px)
        return net, k

    for nm, e in res["rules"].items():
        for tag, msk in (("is", is_), ("oos", oos)):
            h = e[f"hold_{tag}"]
            netm, k = matched(h, msk)
            e[f"matched_{tag}"] = dict(horizon=k, mean=round(float(np.nanmean(netm[msk])), 3))
            e[f"cond_alpha_{tag}"] = round(float(np.nanmean(R[nm]["net"][msk]) - np.nanmean(netm[msk])), 3)

    # family 별 IS 최고 → OOS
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
                      hold_oos=res["rules"][best]["hold_oos"],
                      matched_oos=res["rules"][best]["matched_oos"],
                      cond_alpha_oos=res["rules"][best]["cond_alpha_oos"],
                      oos_across=dict(p10=round(float(np.percentile(om, 10)), 3),
                                      med=round(float(np.median(om)), 3),
                                      p90=round(float(np.percentile(om, 90)), 3),
                                      share_pos=round(float((om > 0).mean()), 3)))
    res["selected"] = sel
    res["is_best_all"] = dict(name=(b := max(res["rules"], key=lambda nm: res["rules"][nm]["IS"]["mean"])),
                              rule=res["rules"][b]["rule"], IS=res["rules"][b]["IS"],
                              OOS=res["rules"][b]["OOS"], hold_oos=res["rules"][b]["hold_oos"])

    # OOS 최고(참고 — 선택 편향 명시용)
    ob = max((nm for nm in res["rules"] if res["rules"][nm]["family"] != "baseline"),
             key=lambda nm: res["rules"][nm]["OOS"]["mean"])
    res["oos_best_all"] = dict(name=ob, rule=res["rules"][ob]["rule"], IS=res["rules"][ob]["IS"],
                               OOS=res["rules"][ob]["OOS"], hold_oos=res["rules"][ob]["hold_oos"])

    json.dump(res, open(os.path.join(HERE, "rules2.json"), "w"), ensure_ascii=False, indent=1, default=str)

    print("== baseline ==")
    for k in ("fixed60", "fixed120", "fixed240", "fixed480", "fixed720", "fixed1440", "trail12"):
        r = res["rules"][k]
        print("  %-9s IS %6.3f OOS %6.3f CI %-16s win %.2f pf %.2f tail %3d/%6.0f p5 %.2f dd %5.1f ex1 %5.3f ex3 %5.3f" % (
            k, r["IS"]["mean"], r["OOS"]["mean"], str(r["OOS"]["ci"]), r["OOS"]["win"], r["OOS"]["pf"],
            r["OOS"]["tail_n"], r["OOS"]["tail_sum"], r["OOS"]["p5mean"], r["OOS"]["maxdd"],
            r["OOS"]["ex_top1"], r["OOS"]["ex_top3"]))
    print("== family selected (IS-best -> OOS) ==")
    for f, v in sel.items():
        print("  %-14s n=%3d IS %6.3f OOS %6.3f hold %5.0f m120 %6.3f matched %6.3f alpha %+6.3f %s" % (
            f, v["n_tested"], v["IS"]["mean"], v["OOS"]["mean"], v["hold_oos"],
            v["OOS"]["mean"] - res["rules"]["fixed120"]["OOS"]["mean"],
            v["matched_oos"]["mean"], v["cond_alpha_oos"], v["best"]))
    print("== is_best_all ==", res["is_best_all"]["name"], res["is_best_all"]["IS"]["mean"],
          res["is_best_all"]["OOS"]["mean"], "hold", res["is_best_all"]["hold_oos"])
    print("== oos_best_all ==", res["oos_best_all"]["name"], res["oos_best_all"]["IS"]["mean"],
          res["oos_best_all"]["OOS"]["mean"], "hold", res["oos_best_all"]["hold_oos"])


if __name__ == "__main__":
    main()
