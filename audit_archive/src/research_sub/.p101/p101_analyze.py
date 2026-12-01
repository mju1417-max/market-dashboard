#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P101 analyze — 추출물에서 표·통계를 만들고 백데이터 JSON 을 쓴다(읽기 전용 입력)."""
from __future__ import annotations

import glob
import json
import os
import sys

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "out")
sys.path.insert(0, HERE)

FEATS = ["r5", "r15", "r60", "r240", "vol60", "rng15", "rng_ratio", "pos_day",
         "dist_hi1440", "tv_accel", "tv_z", "up_ratio60", "ma_gap240", "nbar60"]
MKT_ORDER = ["UP90", "UP", "KR", "US"]


def load(tag, mkt):
    fs = sorted(glob.glob(os.path.join(OUT, f"{tag}_{mkt}*.npz")))
    if not fs:
        return None
    parts = [np.load(f) for f in fs]
    keys = sorted(set().union(*[set(p.files) for p in parts]))
    d = {}
    for k in keys:
        vals = [p[k] for p in parts if k in p.files]
        try:
            d[k] = np.concatenate(vals)
        except Exception:
            d[k] = np.concatenate([v.astype(np.float64) for v in vals])
    return d


def dayboot(day, x, n=3000, seed=11):
    x = np.asarray(x, np.float64)
    ok = np.isfinite(x)
    x, day = x[ok], np.asarray(day)[ok]
    if len(x) < 10:
        return dict(n=len(x), mean=None, ci=None)
    u, inv = np.unique(day, return_inverse=True)
    sums = np.bincount(inv, weights=x)
    cnt = np.bincount(inv)
    rng = np.random.default_rng(seed)
    m = np.empty(n)
    for i in range(n):
        pick = rng.integers(0, len(u), len(u))
        m[i] = sums[pick].sum() / max(cnt[pick].sum(), 1)
    return dict(n=int(len(x)), mean=float(x.mean()), ci=[float(np.percentile(m, 2.5)), float(np.percentile(m, 97.5))],
                median=float(np.median(x)), win=float((x > 0).mean()), days=int(len(u)),
                pf=float(x[x > 0].sum() / max(-x[x < 0].sum(), 1e-9)),
                ex_top3=float(np.sort(x)[:-3].mean()) if len(x) > 5 else None,
                p05=float(np.percentile(x, 5)), p01=float(np.percentile(x, 1)))


def equity_stats(day, x):
    """일별 평균을 시간순 누적 — MDD(일 단위)."""
    u = np.unique(day)
    ser = np.array([x[day == d].mean() for d in u])
    eq = np.cumsum(ser)
    peak = np.maximum.accumulate(eq)
    mdd = float(np.min(eq - peak))
    return dict(days=int(len(u)), pos_days=int((ser > 0).sum()), mdd=mdd, total=float(eq[-1]))


def main():
    meta = json.load(open(os.path.join(OUT, "meta.json")))
    R = {"generated_kst": "2026-11-28", "note": "읽기 전용 역추출. 모든 수익은 왕복비용 차감 순수익(%p).",
         "cost_rt_pct": {k: v["cost"] for k, v in meta.items()}, "markets": {}}
    for mkt in MKT_ORDER:
        if mkt not in meta:
            continue
        r = load("rally", mkt)
        d = load("deep", mkt)
        c = load("ctrl", mkt)
        e = load("det", mkt)
        split = meta[mkt]["split_day"]
        M = {"split_day": split, "days": meta[mkt]["days"], "n_days": meta[mkt]["n_days"],
             "n_sym": meta[mkt]["n_sym"], "cost": meta[mkt]["cost"]}
        if r is not None:
            M["rally_structure"] = dict(
                n=int(len(r["rise"])),
                rise_pct={k: float(np.nanpercentile(r["rise"], q)) for k, q in
                          (("p25", 25), ("p50", 50), ("p75", 75), ("p90", 90), ("p99", 99))},
                rise_net_median=float(np.nanmedian(r["rise_net"])),
                to_peak_min={k: float(np.nanpercentile(r["to_peak_leg"], q)) for k, q in
                             (("p25", 25), ("p50", 50), ("p75", 75), ("p90", 90))},
                to_peak_from_break_min={k: float(np.nanpercentile(r["to_peak_from_break"], q)) for k, q in
                                        (("p25", 25), ("p50", 50), ("p75", 75), ("p90", 90))},
                residual_rise_after_confirm={k: float(np.nanpercentile(r["to_peak_from_rise1"], q)) for k, q in
                                             (("p25", 25), ("p50", 50), ("p75", 75), ("p90", 90))},
                post_peak_dd={k: float(np.nanpercentile(r["post_dd"], q)) for k, q in
                              (("p25", 25), ("p50", 50), ("p75", 75))},
                break2_min={k: float(np.nanpercentile(r["break2_min"], q)) for k, q in
                            (("p25", 25), ("p50", 50), ("p75", 75))},
            )
            # 폭발 직전 궤적 vs 대조군
            sig = {}
            if c is not None:
                for k in FEATS:
                    a = np.asarray(r[k], float)
                    b = np.asarray(c[k], float)
                    q = np.nanpercentile(np.r_[a, b], [10, 25, 50, 75, 90])
                    sig[k] = dict(rally={p: float(np.nanpercentile(a, p)) for p in (25, 50, 75)},
                                  ctrl={p: float(np.nanpercentile(b, p)) for p in (25, 50, 75)},
                                  edges=[float(x) for x in q])
            M["pre_launch_signature"] = sig
        # 깊은 할인 규칙
        if d is not None:
            is_ = d["day"] < split
            pols = [p for p in ("hold120", "hold240", "hold480", "hold720", "hold1440",
                                "sl2", "sl3", "tr8", "tr12", "tr20", "sl2_tr8", "sl2_tr12")
                    if p in d]
            M["deep_rule"] = dict(n=int(len(d["sym"])), n_is=int(is_.sum()), n_oos=int((~is_).sum()),
                                  per_day=float(len(d["sym"]) / meta[mkt]["n_days"]),
                                  depth_quantiles={k: float(np.nanpercentile(d["dist_hi1440"], q)) for k, q in
                                                   (("p10", 10), ("p50", 50), ("p90", 90))},
                                  policies={})
            for p in pols:
                M["deep_rule"]["policies"][p] = dict(
                    IS=dayboot(d["day"][is_], d[p][is_]),
                    OOS=dayboot(d["day"][~is_], d[p][~is_]),
                    OOS_equity=equity_stats(d["day"][~is_], d[p][~is_]))
            # 컨트롤(무작위 시점)
            if c is not None:
                ci = c["day"] < split
                M["deep_rule"]["ctrl_random"] = {}
                for p in ("hold120", "hold480", "hold1440", "sl2", "tr12", "sl2_tr12"):
                    if p in c:
                        M["deep_rule"]["ctrl_random"][p] = dict(
                            IS=dayboot(c["day"][ci], c[p][ci]), OOS=dayboot(c["day"][~ci], c[p][~ci]))
            # 깊이 사다리 (UP90·UP 한정)
            if "dist_hi1440" in d and "hold1440" in d:
                lad = []
                v = d["dist_hi1440"]
                for lo, hi in ((-5, -2), (-10, -5), (-15, -10), (-20, -15), (-100, -20)):
                    m = (v > lo) & (v <= hi)
                    if m.sum() < 30:
                        continue
                    lad.append(dict(band=f"({lo},{hi}]", n=int(m.sum()),
                                    IS=dayboot(d["day"][m & is_], d["hold1440"][m & is_]),
                                    OOS=dayboot(d["day"][m & ~is_], d["hold1440"][m & ~is_])))
                M["depth_ladder"] = lad
        # 기존 눌림 신호(GEN3 유사) vs 깊은 할인
        if e is not None and d is not None:
            ei = e["day"] < split
            g3 = (e["pos_day"] <= 15) & (e["r60"] <= -1.5)
            zv = (e["tv_z"] >= 2.5) & (e["r5"] >= 1.0)
            M["baseline_signals"] = dict(
                gen3_like={p: dict(IS=dayboot(e["day"][g3 & ei], e[p][g3 & ei]),
                                   OOS=dayboot(e["day"][g3 & ~ei], e[p][g3 & ~ei]))
                           for p in ("hold120", "hold240", "hold480", "hold1440", "tr12") if p in e},
                zvol_like={p: dict(IS=dayboot(e["day"][zv & ei], e[p][zv & ei]),
                                   OOS=dayboot(e["day"][zv & ~ei], e[p][zv & ~ei]))
                           for p in ("hold120", "hold480", "hold1440", "tr12") if p in e},
                det_all={p: dict(IS=dayboot(e["day"][ei], e[p][ei]), OOS=dayboot(e["day"][~ei], e[p][~ei]))
                         for p in ("hold120", "hold480", "hold1440", "tr12") if p in e},
            )
            g3d = g3 & (e["dist_hi1440"] <= -10)
            M["baseline_signals"]["gen3_like_deep"] = {
                p: dict(IS=dayboot(e["day"][g3d & ei], e[p][g3d & ei]),
                        OOS=dayboot(e["day"][g3d & ~ei], e[p][g3d & ~ei])) for p in ("hold120", "hold480", "hold1440", "tr12") if p in e}
            M["baseline_signals"]["n"] = dict(gen3=int(g3.sum()), zvol=int(zv.sum()), gen3_deep=int(g3d.sum()),
                                              det=int(len(e["sym"])))
        R["markets"][mkt] = M
    out = "<WORKSPACE>/research/evaluation_summaries/p101_holding_asymmetric_20261128.json"
    json.dump(R, open(out, "w"), ensure_ascii=False, indent=1)
    print("wrote", out, os.path.getsize(out))


if __name__ == "__main__":
    main()
