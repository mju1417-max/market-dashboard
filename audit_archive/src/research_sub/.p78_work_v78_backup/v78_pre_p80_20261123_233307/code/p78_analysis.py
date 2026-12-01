#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P78 2단계 — 패/기준선/신규공식별 조건부 확률·리프트·선행시간·비용차감 기대값·대조군.

비용 스트레스: 시장 기준비용(UP/US 0.20%, KR 0.41%) + 보수 1.00%.
모든 확률의 분모는 **정확시간 창에서 관측된 표본**(OK/SPARSE)만 쓰고 CENSORED/NO_DATA/
NOT_MATURED는 따로 센다(분모 오염 방지).
산출: out/analysis_<tag>.json
"""
from __future__ import annotations

import argparse
import json
import os
import sys

import numpy as np
import polars as pl

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p78_common as C

OUT = "<WORKSPACE>/research/.p78_work/out"
OK_ST = ("OK", "SPARSE")
CMP_FEATS = ["ret_5", "ret_15", "ret_30", "ret_60", "ret_120", "range_comp_15_120", "pos240",
             "close_pos_5", "volx_5", "volx_15", "voldry_60_240", "rel30", "atr_pct_60",
             "log_turnover", "slope_60", "tv_z2", "vwap_gap_60", "mkt_med30"]


def col(rows, k):
    return np.array([np.nan if r.get(k) is None else float(r[k]) for r in rows], float)


def groups_stats(rows, name, btab, cost, hours=None):
    rec = dict(n=len(rows), family=(rows[0]["family"] if rows else None))
    if not rows:
        return rec
    istr = np.array([bool(r["is_train"]) for r in rows])
    for H in C.HORIZONS:
        st = np.array([r[f"h{H}_status"] for r in rows])
        obs = np.isin(st, OK_ST)
        fm = col(rows, f"h{H}_fmax"); fr = col(rows, f"h{H}_fret")
        rec[f"status_h{H}"] = {s: int((st == s).sum()) for s in C.STATUSES if (st == s).any()}
        for th in C.TARGETS:
            m = obs & np.isfinite(fm)
            hit = m & (fm >= th)
            b = btab.get((H, th), {})
            p = float(hit.sum() / m.sum()) if m.sum() else None
            h_tr = int((hit & istr).sum()); n_tr = int((m & istr).sum())
            h_os = int((hit & ~istr).sum()); n_os = int((m & ~istr).sum())
            d = dict(n=int(m.sum()), hit=int(hit.sum()), p=None if p is None else round(p, 5),
                     ci=C.wilson(int(hit.sum()), int(m.sum())), base=b.get("p_all"),
                     lift=None if (p is None or not b.get("p_all")) else round(p / b["p_all"], 3),
                     n_tr=n_tr, p_tr=round(h_tr / n_tr, 5) if n_tr else None,
                     n_os=n_os, p_os=round(h_os / n_os, 5) if n_os else None,
                     lift_os=None if (not n_os or not b.get("p_os")) else round((h_os / n_os) / b["p_os"], 3),
                     mean_fret=round(float(np.nanmean(fr[m])), 4) if m.any() else None)
            rec[f"h{H}_{int(th)}"] = d
    # 선행시간
    for th in (1, 2, 3, 5):
        tv = col(rows, f"t{th}"); hv = tv[np.isfinite(tv)]
        rec[f"lead_{th}pct"] = dict(n_hit=int(hv.size),
                                    median=float(np.median(hv)) if hv.size else None,
                                    p25=float(np.percentile(hv, 25)) if hv.size else None,
                                    p75=float(np.percentile(hv, 75)) if hv.size else None,
                                    share_le5=round(float((hv <= 5).mean()), 4) if hv.size else None,
                                    share_le15=round(float((hv <= 15).mean()), 4) if hv.size else None,
                                    share_le30=round(float((hv <= 30).mean()), 4) if hv.size else None,
                                    share_le60=round(float((hv <= 60).mean()), 4) if hv.size else None)
    n_amb = {r: int(np.nansum(col(rows, f"{r}_ambig"))) for r in C.RULE_NAMES}
    rec["ambiguous_counts"] = {k: v for k, v in n_amb.items() if v}
    # +2% vs -1.5% 최초 도달 경쟁
    race = np.array([r.get("race") for r in rows], dtype=object)
    n_ok = int(np.isin(race, ["TP_FIRST", "SL_FIRST", "TP_ONLY", "SL_ONLY", "NEITHER"]).sum())
    rec["race"] = dict(
        n=n_ok,
        tp_first=int(np.isin(race, ["TP_FIRST", "TP_ONLY"]).sum()),
        sl_first=int(np.isin(race, ["SL_FIRST", "SL_ONLY"]).sum()),
        neither=int((race == "NEITHER").sum()),
        p_tp_before_sl=round(float(np.isin(race, ["TP_FIRST", "TP_ONLY"]).sum() / n_ok), 4) if n_ok else None,
        p_sl_before_tp=round(float(np.isin(race, ["SL_FIRST", "SL_ONLY"]).sum() / n_ok), 4) if n_ok else None,
        p_neither=round(float((race == "NEITHER").sum() / n_ok), 4) if n_ok else None)
    # 규칙별 기대값(비용 차감)
    exp = {}
    for rule in C.RULE_NAMES:
        raw = col(rows, f"{rule}_net")
        hold = col(rows, f"{rule}_hold")
        m = np.isfinite(raw)
        if m.sum() == 0:
            continue
        cost_pct = float(rows[0]["cost_pct"])
        net_b = raw[m] - cost_pct
        net_c = raw[m] - 1.00
        lo, hi, nn = C.boot_ci(net_b)
        lo_c, hi_c, _ = C.boot_ci(net_c)
        es = dict(n=int(m.sum()), mean_raw=round(float(raw[m].mean()), 4),
                  cost_pct=cost_pct,
                  mean_net=round(float(net_b.mean()), 4),
                  ci=[lo, hi], win_rate=round(float((net_b > 0).mean()), 4),
                  sd=round(float(net_b.std(ddof=1)), 4) if m.sum() > 1 else None,
                  median_hold_min=float(np.median(hold[m])) if np.isfinite(hold[m]).any() else None,
                  p95_hold_min=float(np.percentile(hold[m], 95)) if np.isfinite(hold[m]).any() else None,
                  mean_net_cons1p0=round(float(net_c.mean()), 4), ci_cons1p0=[lo_c, hi_c],
                  win_cons1p0=round(float((net_c > 0).mean()), 4),
                  mean_net_tr=round(float((raw[m] - cost_pct)[istr[m]].mean()), 4) if istr[m].any() else None,
                  mean_net_os=round(float((raw[m] - cost_pct)[~istr[m]].mean()), 4) if (~istr[m]).any() else None,
                  n_os=int((~istr[m]).sum()),
                  top5_excluded=round(float(np.sort(net_b)[:-5].mean()), 4) if m.sum() > 5 else None)
        srt = np.sort(net_b)
        es["worst5_mean"] = round(float(srt[:5].mean()), 4) if srt.size >= 5 else None
        amb = col(rows, f"{rule}_ambig")[m] > 0
        alt = col(rows, f"{rule}_net_alt")[m]
        es["n_ambiguous"] = int(amb.sum())
        es["share_ambiguous"] = round(float(amb.mean()), 4) if m.any() else None
        es["mean_net_alt_ambiguous"] = (round(float(np.nanmean(alt[amb]) - cost_pct), 4)
                                        if amb.any() and np.isfinite(alt[amb]).any() else None)
        es["mean_net_if_alt_used"] = (round(float(np.nansum(np.where(amb, np.where(np.isfinite(alt), alt, 0.0),
                                                                 raw[m])) / m.sum() - cost_pct), 4) if m.any() else None)
        exp[rule] = es
    rec["expectancy"] = exp
    # 대조군(신호 내 상승 vs 미상승 + 모집단)
    hit2 = np.isin(np.array([r["h60_status"] for r in rows]), OK_ST) & (col(rows, "h60_fmax") >= 2.0)
    miss2 = np.isin(np.array([r["h60_status"] for r in rows]), OK_ST) & (col(rows, "h60_fmax") < 2.0)
    rec["control_diff"] = {}
    for k in CMP_FEATS:
        v = col(rows, k)
        hv, mv = v[hit2 & np.isfinite(v)], v[miss2 & np.isfinite(v)]
        rec["control_diff"][k] = dict(
            hit_mean=None if not hv.size else round(float(hv.mean()), 4),
            miss_mean=None if not mv.size else round(float(mv.mean()), 4),
            diff=None if not hv.size or not mv.size else round(float(hv.mean() - mv.mean()), 4))
    # 시간대 분포
    hrs = np.array([int(r["hour"]) for r in rows])
    rec["by_hour"] = {str(int(k)): int(v) for k, v in zip(*np.unique(hrs, return_counts=True))}
    rec["overnight_share"] = round(float(np.mean([int(r["overnight"]) for r in rows])), 4)
    return rec


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("tag")
    args = ap.parse_args()
    tag = args.tag
    base = json.load(open(f"{OUT}/baseline_{tag}.json"))
    df = C.read_signals(tag, OUT)
    cost = base["cost_pct"]
    btab = {(t["horizon"], t["target"]): t for t in base["tables"]}
    pop = {}
    try:
        smp = np.load(f"{OUT}/sample_{tag}.npz")
        pop = {k: smp[k] for k in smp.files if k not in ("meta", "cols")}
    except Exception:
        pass

    out = dict(market=base["market"], mode=base["mode"], label_mode="time", mkt_mode=base["mkt_mode"],
               cutoff_kst=base["cutoff_kst"], cost_pct=cost, cost_note=base["cost_note"],
               snapshot=dict(symbols=base["symbols"], eligible=base["eligible_bars"],
                             eligible_p77_style=base["eligible_bars_p77_style"],
                             days=[base["first_day"], base["last_day"]], ndays=base["ndays"],
                             surges=base["surges"], surges_eligible=base["surges_eligible"],
                             split_date=base["split_date"], entry_delay=base["entry_delay_sec"],
                             status_counts=base["status_counts"], market_index=base["market_index"]),
               baseline=base["tables"], coverage=base["coverage"],
               signal_counts=dict(patterns=base["pattern_signal_counts"],
                                  baselines=base["baseline_signal_counts"],
                                  new=base["new_formula_signal_counts"]),
               groups={})

    names = sorted(set(df["pattern"].to_list()))
    for name in names:
        rows = df.filter(pl.col("pattern") == name).to_dicts()
        out["groups"][name] = groups_stats(rows, name, btab, cost)
        g = out["groups"][name]
        d = sorted(pop.values()) if False else None
        for k in CMP_FEATS:
            v = pop.get(k)
            if v is None:
                continue
            v = v[np.isfinite(v)]
            if v.size:
                g["control_diff"][k]["pop_mean"] = round(float(v.mean()), 4)

    # 급등 사건 포착률(정확 900초 창)
    try:
        sur = pl.read_parquet(f"{OUT}/surges_{tag}.parquet").to_dicts()
    except Exception:
        sur = []
    by_sym = {}
    sig_tbl = df.filter(pl.col("family").is_in(["pattern", "new"])).select(
        ["symbol", "ts", "pattern"]).to_dicts()
    for r in sig_tbl:
        by_sym.setdefault(r["symbol"], []).append((r["ts"], r["pattern"]))
    del sig_tbl
    for k in by_sym:
        by_sym[k].sort()
    cap = dict(surges=len(sur), captured=0, by_pattern={})
    for ev in sur:
        lst = by_sym.get(ev["symbol"], [])
        if not lst:
            continue
        ts_arr = [x[0] for x in lst]
        j = int(np.searchsorted(ts_arr, ev["ts"])) - 1
        if j >= 0 and ev["ts"] - ts_arr[j] <= 900:
            cap["captured"] += 1
            cap["by_pattern"][lst[j][1]] = cap["by_pattern"].get(lst[j][1], 0) + 1
    cap["recall"] = round(cap["captured"] / max(len(sur), 1), 4) if sur else None
    out["capture"] = cap

    json.dump(out, open(f"{OUT}/analysis_{tag}.json", "w"), ensure_ascii=False, indent=1)
    print(f"[{tag}] analysis groups={len(out['groups'])}")
    for name in C.PATTERNS + C.BASELINES + C.NEW_FORMULAS:
        g = out["groups"].get(name)
        if not g:
            continue
        h = g.get("h60_2", {})
        e = g.get("expectancy", {}).get(C.PRIMARY_RULE, {})
        print(f"  {name:22s} n={g['n']:6d} p2_60={h.get('p')} lift={h.get('lift')} "
              f"p2_os={h.get('p_os')} net={e.get('mean_net')} ci={e.get('ci')} "
              f"race={g['race'].get('p_tp_before_sl')}")


if __name__ == "__main__":
    main()
