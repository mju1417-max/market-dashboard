#!/usr/bin/env python3
"""P77 트랙B 2단계 — 패턴별 조건부 확률·리프트·선행시간·비용차감 기대수익·대조군 비교.

사용: python3 p77b_analyze.py UP full
출력: out/analysis_<M>_<mode>.json
"""
import json
import os
import sys
import numpy as np
import polars as pl

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from p77b_common import PATTERNS, BASELINES, TARGETS, HORIZONS, HIT_GRID, FEATURE_COLS

OUT = "<WORKSPACE>/research/.p78_work/repro77/out"
RULES = ["x1_h30", "x1_h60", "x1_h120", "x2_tp2_sl1.5_h120", "x2b_tp3_sl2_h120", "x3_vol_tp_sl_h60"]
CMP_FEATS = ["ret_5", "ret_15", "ret_30", "ret_60", "ret_120", "range_comp_15_120", "pos240",
             "close_pos_5", "volx_5", "volx_15", "voldry_60_240", "rel30", "atr_pct_60", "log_turnover"]


def wilson(k, n, z=1.96):
    if n <= 0:
        return (None, None)
    p = k / n
    d = 1 + z * z / n
    c = p + z * z / (2 * n)
    r = z * np.sqrt(p * (1 - p) / n + z * z / (4 * n * n))
    return (round(float((c - r) / d), 5), round(float((c + r) / d), 5))


def boot_ci(x, reps=4000, seed=7717):
    x = np.asarray([v for v in x if v is not None and np.isfinite(v)], dtype=float)
    if len(x) < 5:
        return (None, None, len(x))
    rng = np.random.default_rng(seed)
    means = np.array([x[rng.integers(0, len(x), len(x))].mean() for _ in range(reps)])
    return (round(float(np.percentile(means, 2.5)), 4), round(float(np.percentile(means, 97.5)), 4), len(x))


def main(market, mode):
    tag = f"{market}_{mode}"
    base = json.load(open(f"{OUT}/baseline_{tag}.json"))
    df = pl.read_parquet(f"{OUT}/signals_{tag}.parquet")
    btab = {(t["horizon"], t["target"]): t for t in base["tables"]}
    cost = base["cost_pct"]

    try:
        smp = np.load(f"{OUT}/sample_{tag}.npz")
        pop = {k: smp[k] for k in smp.files if k != "meta" and k != "cols"}
        pop_meta = smp["meta"]
    except Exception:
        pop, pop_meta = {}, np.zeros((0, 5))

    out = dict(market=market, mode=mode, cost_pct=cost, cost_note=base["cost_note"],
               snapshot=dict(symbols=base["symbols"], eligible_bars=base["eligible_bars"],
                             split_date=base["split_date"], days=base["days"]),
               baseline=base["tables"], raw_occurrences=base.get("raw_occurrences", {}),
               pattern_signal_counts=base["pattern_signal_counts"],
               baseline_signal_counts=base["baseline_signal_counts"],
               patterns={})

    def add_pattern(rows, name):
        n = len(rows)
        rec = dict(n=n, raw_occurrences=base.get("raw_occurrences", {}).get(name))
        if n == 0:
            out["patterns"][name] = rec
            return
        f60 = np.array([r["fmax_60"] if r["fmax_60"] is not None else np.nan for r in rows])
        f120 = np.array([r["fmax_120"] if r["fmax_120"] is not None else np.nan for r in rows])
        f30 = np.array([r["fmax_30"] if r["fmax_30"] is not None else np.nan for r in rows])
        istr = np.array([bool(r["is_train"]) for r in rows])
        for H, arr in ((30, f30), (60, f60), (120, f120)):
            for th in TARGETS:
                m = np.isfinite(arr)
                hits = int((arr[m] >= th).sum())
                b = btab.get((H, th), {})
                p = hits / m.sum() if m.sum() else None
                bp = b.get("p_all")
                rec[f"h{H}_{int(th)}"] = dict(
                    n=int(m.sum()), hit=hits, p=None if p is None else round(p, 5),
                    ci=wilson(hits, int(m.sum())), baseline=bp,
                    lift=None if not p or not bp else round(p / bp, 3),
                    n_tr=int((m & istr).sum()),
                    hit_tr=int((arr[m] >= th)[istr[m]].sum()),
                    p_tr=None if not (m & istr).sum() else round(float((arr[m] >= th)[istr[m]].mean()), 5),
                    n_os=int((m & ~istr).sum()),
                    hit_os=int((arr[m] >= th)[~istr[m]].sum()),
                    p_os=None if not (m & ~istr).sum() else round(float((arr[m] >= th)[~istr[m]].mean()), 5),
                    base_tr=b.get("p_tr"), base_os=b.get("p_os"))
                if rec[f"h{H}_{int(th)}"]["p_os"] and b.get("p_os"):
                    rec[f"h{H}_{int(th)}"]["lift_os"] = round(rec[f"h{H}_{int(th)}"]["p_os"] / b["p_os"], 3)
        # 선행시간 분포(+2%/60분, +5%/120분)
        for th, arr in ((2, f60), (5, f120)):
            key = f"t{th}"
            tv = np.array([r.get(key) if r.get(key) is not None else np.nan for r in rows])
            hitv = tv[np.isfinite(tv)]
            hist = {str(g): int((hitv == g).sum()) for g in HIT_GRID if (hitv == g).sum() > 0}
            rec[f"lead_time_{th}pct"] = dict(
                n_hit=int(len(hitv)),
                share_le5=round(float((hitv <= 5).mean()), 4) if len(hitv) else None,
                share_le15=round(float((hitv <= 15).mean()), 4) if len(hitv) else None,
                median=float(np.median(hitv)) if len(hitv) else None,
                p25=float(np.percentile(hitv, 25)) if len(hitv) else None,
                p75=float(np.percentile(hitv, 75)) if len(hitv) else None,
                hist=hist)
        # 비용 차감 기대수익
        exp_rules = {}
        for rule in RULES:
            raw = np.array([r[rule] if r.get(rule) is not None else np.nan for r in rows])
            m = np.isfinite(raw)
            if m.sum() == 0:
                continue
            net = raw[m] - cost
            lo, hi, nn = boot_ci(net)
            srt = np.sort(net)
            top5_removed = float(srt[:-5].mean()) if len(srt) > 5 else None
            exp_rules[rule] = dict(n=int(m.sum()), mean_raw=round(float(raw[m].mean()), 4),
                                   mean_net=round(float(net.mean()), 4),
                                   sd=round(float(net.std(ddof=1)), 4) if len(net) > 1 else None,
                                   win_rate=round(float((net > 0).mean()), 4),
                                   ci_low=lo, ci_high=hi,
                                   top5_excluded_net=None if top5_removed is None else round(top5_removed, 4),
                                   profit_factor=None if not np.isfinite(net[net < 0]).any() or net[net < 0].sum() == 0
                                   else round(float(net[net > 0].sum() / -net[net < 0].sum()), 3),
                                   mean_net_tr=round(float((raw[m] - cost)[np.array([bool(r['is_train']) for r in rows])[m]].mean()), 4)
                                   if (np.array([bool(r['is_train']) for r in rows])[m]).sum() else None,
                                   mean_net_os=round(float((raw[m] - cost)[~np.array([bool(r['is_train']) for r in rows])[m]].mean()), 4)
                                   if (~np.array([bool(r['is_train']) for r in rows])[m]).sum() else None)
        rec["expectancy"] = exp_rules
        # 대조군 비교(신호 내 상승 vs 미상승)
        hit2 = np.isfinite(f60) & (f60 >= 2.0)
        miss2 = np.isfinite(f60) & (f60 < 2.0)
        cmp = {}
        for k in CMP_FEATS:
            v = np.array([r.get(k) if r.get(k) is not None else np.nan for r in rows], dtype=float)
            hv, mv = v[hit2 & np.isfinite(v)], v[miss2 & np.isfinite(v)]
            pv = pop.get(k, np.array([]))
            pv = pv[np.isfinite(pv)] if len(pv) else np.array([])
            cmp[k] = dict(hit_mean=None if not len(hv) else round(float(hv.mean()), 4),
                          miss_mean=None if not len(mv) else round(float(mv.mean()), 4),
                          hit_median=None if not len(hv) else round(float(np.median(hv)), 4),
                          miss_median=None if not len(mv) else round(float(np.median(mv)), 4),
                          pop_mean=None if not len(pv) else round(float(pv.mean()), 4),
                          pop_median=None if not len(pv) else round(float(np.median(pv)), 4),
                          diff=None if not len(hv) or not len(mv) else round(float(hv.mean() - mv.mean()), 4))
        rec["control_diff"] = cmp
        out["patterns"][name] = rec

    for p in PATTERNS + BASELINES:
        rows = [r for r in df.to_dicts() if r["pattern"] == p]
        add_pattern(rows, p)

    # 표본 기반 발굴 스캔 요약: 리프트 상위 구간
    bl = json.load(open(f"{OUT}/binlift_{tag}.json"))
    tops = []
    for feat, d in bl.items():
        pbase = d.get("p_g2_60_all")
        for b in d["bins"]:
            if b["n"] < 200 or pbase in (None, 0):
                continue
            lift = b["p_g2_60"] / pbase
            if lift >= 1.25:
                tops.append(dict(feature=feat, bin=b["bin"], lo=b["lo"], hi=b["hi"], n=b["n"],
                                 p_g2_60=b["p_g2_60"], lift=round(lift, 3),
                                 p_g2_60_tr=b["p_g2_60_tr"], p_g2_60_os=b["p_g2_60_os"],
                                 p_g5_120=b["p_g5_120"]))
    tops.sort(key=lambda x: -x["lift"])
    out["discovery_top_bins"] = tops[:25]
    out["discovery_bottom_bins"] = sorted(
        [t for t in tops], key=lambda x: x["lift"])[:0]
    lows = []
    for feat, d in bl.items():
        pbase = d.get("p_g2_60_all")
        for b in d["bins"]:
            if b["n"] < 200 or pbase in (None, 0):
                continue
            lift = b["p_g2_60"] / pbase
            if lift <= 0.75:
                lows.append(dict(feature=feat, bin=b["bin"], lo=b["lo"], hi=b["hi"], n=b["n"],
                                 p_g2_60=b["p_g2_60"], lift=round(lift, 3), p_g2_60_os=b["p_g2_60_os"]))
    out["discovery_bottom_bins"] = sorted(lows, key=lambda x: x["lift"])[:15]
    pbase_all = bl.get("ret_60", {}).get("p_g2_60_all")
    out["sample_baseline_p_g2_60"] = pbase_all

    # 급등 사건 포착률
    try:
        sur = pl.read_parquet(f"{OUT}/surges_{tag}.parquet").to_dicts()
    except Exception:
        sur = []
    sig = df.to_dicts()
    by_sym = {}
    for r in sig:
        by_sym.setdefault(r["symbol"], []).append(r["ts"])
    for k in by_sym:
        by_sym[k].sort()
    for period, cond in (("all", lambda x: True), ("oos", lambda x: not x)):
        cap = dict(surges=0, captured=0, captured_any_pattern=0, captured_baseline=0)
        for ev in sur:
            if not cond(bool(ev["is_train"])):
                continue
            cap["surges"] += 1
            lst = by_sym.get(ev["symbol"], [])
            j = np.searchsorted(lst, ev["ts"]) - 1
            if j >= 0 and ev["ts"] - lst[j] <= 900:
                cap["captured"] += 1
                # 어떤 패턴이었는지
                ts_set = [r for r in sig if r["symbol"] == ev["symbol"] and lst[j] == r["ts"]]
                if any(r["pattern"] in PATTERNS for r in ts_set):
                    cap["captured_any_pattern"] += 1
                if any(r["pattern"] in BASELINES for r in ts_set):
                    cap["captured_baseline"] += 1
        cap["recall"] = round(cap["captured"] / cap["surges"], 4) if cap["surges"] else None
        cap["recall_pattern"] = round(cap["captured_any_pattern"] / cap["surges"], 4) if cap["surges"] else None
        out[f"capture_{period}"] = cap

    json.dump(out, open(f"{OUT}/analysis_{tag}.json", "w"), ensure_ascii=False, indent=1)
    print(f"[{tag}] analysis written patterns={len(out['patterns'])}")
    for p in PATTERNS + BASELINES:
        r = out["patterns"].get(p, {})
        h = r.get("h60_2")
        e = (r.get("expectancy") or {}).get("x2_tp2_sl1.5_h120")
        if h:
            print(f"  {p:20s} n={r['n']:5d} p2_60={h['p']} lift={h['lift']} p_os={h['p_os']} "
                  f"net_x2={e['mean_net'] if e else None} ci_low={e['ci_low'] if e else None}")


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
