#!/usr/bin/env python3
"""7차 KR — 사건 정의·TP 원본 레코드·순열검정(5,000회)·다중검정 보정."""
import bisect, json, pickle
from datetime import datetime, timezone, timedelta
import numpy as np

KST = timezone(timedelta(hours=9))
OUT = "<WORKSPACE>/research/.v7_kr"
DAYS6 = ["2026-11-11", "2026-11-12", "2026-11-13", "2026-11-16", "2026-11-17", "2026-11-18"]
H1, H2 = DAYS6[:3], DAYS6[3:]
DAY0 = {d: int(datetime.strptime(d, "%Y-%m-%d").replace(tzinfo=KST).timestamp()) for d in DAYS6}
DIDX = {d: k for k, d in enumerate(DAYS6)}
NPERM = 5000
LEAD_LO, LEAD_HI = 900, 3600


def iso(t):
    return datetime.fromtimestamp(t, KST).strftime("%Y-%m-%dT%H:%M:%S")


def day_of(t):
    return datetime.fromtimestamp(t + 9 * 3600, timezone.utc).strftime("%Y-%m-%d")


def tp_count(sig_ts, ev_arr):
    if not sig_ts or not len(ev_arr):
        return 0
    h = 0
    for t in sig_ts:
        k = bisect.bisect_left(ev_arr, t + LEAD_LO)
        if k < len(ev_arr) and ev_arr[k] <= t + LEAD_HI:
            h += 1
    return h


def rotate(ts_list, k, ds):
    base = [DIDX[d] for d in ds]
    out = []
    for t in ts_list:
        j = base.index(DIDX[day_of(t)])
        jj = (j + k) % len(base)
        out.append(DAY0[ds[jj]] + ((t + 9 * 3600) % 86400))
    return sorted(out)


def main():
    with open(OUT + "/derived.pkl", "rb") as f:
        D = pickle.load(f)

    def evset(key):
        return {s: sorted(e["ts"] for e in lst if e["kind"] == "intraday") for s, lst in D[key].items()}

    ev = {"strict": evset("ev_strict"), "tol5": evset("ev_robust"),
          "d60": {s: sorted(x[0] for x in v["ev"] if x[1]["d60"]) for s, v in D["ev6"].items()},
          "eval6all": {s: sorted(x[0] for x in v["ev"]) for s, v in D["ev6"].items()}}
    gapcount = {s: sum(1 for e in lst if e["kind"] == "open_gap") for s, lst in D["ev_strict"].items()}

    # ---------- 사건 통계 ----------
    event_stats = {}
    for w, ds in (("H1", H1), ("H2", H2), ("ALL", DAYS6)):
        nd = len(ds)
        row = {"days": nd}
        for k in ("strict", "tol5", "d60", "eval6all"):
            n = sum(1 for s, lst in ev[k].items() for t in lst if day_of(t) in ds)
            syms = len({s for s, lst in ev[k].items() for t in lst if day_of(t) in ds})
            row[k] = {"events": n, "per_day": round(n / nd, 1), "symbols": syms}
        row["open_gap"] = {"events": sum(n for s, n in gapcount.items()),
                           "per_day": round(sum(n for s, n in gapcount.items()) / nd, 1)}
        mins = {}
        for s, lst in ev["strict"].items():
            for t in lst:
                if day_of(t) in ds:
                    mins[t - t % 60] = mins.get(t - t % 60, 0) + 1
        row["clustering"] = {"max_events_same_minute": max(mins.values(), default=0),
                             "top10_minute_share_pct": round(100 * sum(sorted(mins.values(), reverse=True)[:10]) / max(sum(mins.values()), 1), 1),
                             "minutes_with_event": len(mins)}
        # 종목 집중도
        per_sym = sorted(((sum(1 for t in lst if day_of(t) in ds), s) for s, lst in ev["strict"].items()), reverse=True)
        row["top_symbol_share_pct"] = round(100 * sum(c for c, s in per_sym[:10]) / max(sum(c for c, s in per_sym), 1), 1)
        row["d60_share_of_strict_pct"] = round(100 * row["d60"]["events"] / max(row["strict"]["events"], 1), 1)
        event_stats[w] = row

    # ---------- 검출기 성능 ----------
    perf = {}
    for rule in ("ACCEL", "S3", "VOL3X"):
        perf[rule] = {}
        for w, ds in (("H1", H1), ("H2", H2), ("ALL", DAYS6)):
            nd = len(ds)
            by_sym = {}
            for s, lst in D["sig"][rule].items():
                ss = sorted(f["ts"] for f in lst if f["sym_day"] in ds)
                if ss:
                    by_sym[s] = ss
            n = sum(len(v) for v in by_sym.values())
            cell = {"signals": n, "signals_per_day": round(n / nd, 1), "symbols": len(by_sym)}
            for tag in ("strict", "d60"):
                tp = 0; hit_ev = set()
                for s, ss in by_sym.items():
                    arr = np.array(ev[tag].get(s, []), dtype=np.int64)
                    tp += tp_count(ss, arr)
                    for e in arr:
                        if any(e - LEAD_HI <= t <= e - LEAD_LO for t in ss):
                            hit_ev.add((s, int(e)))
                nev = sum(1 for s, lst in ev[tag].items() for t in lst if day_of(t) in ds)
                cell[tag] = {"tp": tp, "precision_pct": round(100 * tp / n, 2) if n else None,
                             "fp": n - tp, "fp_per_day": round((n - tp) / nd, 1),
                             "events_hit": len(hit_ev), "recall_pct": round(100 * len(hit_ev) / nev, 2) if nev else None,
                             "recall_raw": "%d/%d" % (len(hit_ev), nev)}
            perf[rule][w] = cell

    # ---------- ACCEL TP 원본 레코드 ----------
    recs = []
    acc = D["sig"]["ACCEL"]
    for s, lst in acc.items():
        ss = sorted(f["ts"] for f in lst if f["sym_day"] in DIDX)
        arr = ev["strict"].get(s, [])
        for f in lst:
            if f["sym_day"] not in DIDX:
                continue
            t = f["ts"]
            hit = [e for e in arr if LEAD_LO <= e - t <= LEAD_HI]
            if not hit:
                continue
            e = hit[0]
            dup = sum(1 for t2 in ss if LEAD_LO <= e - t2 <= LEAD_HI)
            recs.append({"market": "KR", "symbol": s, "signal_ts": iso(t), "signal_epoch": t,
                         "first_received_at": None, "receive_time_status": "unverified",
                         "surge_ts": iso(e), "surge_epoch": int(e),
                         "pre_signal_data_available": bool(f["cov60"] >= 55 and f["prior60"] is not None),
                         "cov60_bars": f["cov60"], "actual_lead_min": round((e - t) / 60.0, 1),
                         "dup_signals_on_same_event": dup,
                         "feature": {k: f[k] for k in ("tod", "ret5", "prior15", "prior60", "dist_high_pct",
                                                       "above_vwap", "gap_pct", "vol5_over_vol60")}})
    recs.sort(key=lambda r: r["signal_epoch"])
    tp_summary = {"tp_signals": len(recs),
                  "unique_events": len({(r["symbol"], r["surge_epoch"]) for r in recs}),
                  "dup_signal_mean": round(float(np.mean([r["dup_signals_on_same_event"] for r in recs])), 2) if recs else None,
                  "lead_min_mean": round(float(np.mean([r["actual_lead_min"] for r in recs])), 1) if recs else None,
                  "lead_min_median": round(float(np.median([r["actual_lead_min"] for r in recs])), 1) if recs else None,
                  "pre_signal_data_available_pct": round(100 * float(np.mean([r["pre_signal_data_available"] for r in recs])), 1) if recs else None,
                  "signals_per_event_max": max([r["dup_signals_on_same_event"] for r in recs], default=0),
                  "unique_symbols": len({r["symbol"] for r in recs})}

    # ---------- 순열검정 ----------
    rng = np.random.default_rng(20261119)
    perm = {}
    for rule in ("ACCEL", "S3", "VOL3X"):
        perm[rule] = {}
        for w, ds in (("H1", H1), ("H2", H2)):
            by_sym = {}
            for s, lst in D["sig"][rule].items():
                ss = sorted(f["ts"] for f in lst if f["sym_day"] in ds)
                if ss:
                    by_sym[s] = ss
            obs = sum(tp_count(ss, np.array(ev["strict"].get(s, []), dtype=np.int64)) for s, ss in by_sym.items())
            syms = list(by_sym)
            tab = {s: [tp_count(rotate(by_sym[s], k, ds), np.array(ev["strict"].get(s, []), dtype=np.int64)) for k in (1, 2)] for s in syms}
            if syms:
                vals = np.array([sum(tab[s][int(rng.integers(0, 2))] for s in syms) for _ in range(NPERM)])
            else:
                vals = np.zeros(NPERM, dtype=int)
            p_in = (int((vals >= obs).sum()) + 1) / (NPERM + 1)
            tab6 = {s: [tp_count(rotate(by_sym[s], k, DAYS6), np.array(ev["strict"].get(s, []), dtype=np.int64)) for k in range(1, 6)] for s in syms}
            vals6 = np.array([sum(tab6[s][int(rng.integers(0, 5))] for s in syms) for _ in range(NPERM)]) if syms else np.zeros(NPERM, dtype=int)
            p_cross = (int((vals6 >= obs).sum()) + 1) / (NPERM + 1)
            common = {k: sum(tp_count(rotate(by_sym[s], k, ds), np.array(ev["strict"].get(s, []), dtype=np.int64)) for s in syms) for k in (1, 2)}
            # eval6 방식 재현
            obs6 = sum(tp_count(ss, np.array(ev["d60"].get(s, []), dtype=np.int64)) for s, ss in by_sym.items())
            e6 = []
            allowed = {DIDX[d] for d in ds}
            for _ in range(NPERM):
                tot = 0
                for s, ss in by_sym.items():
                    sh = int(rng.integers(900, 86400 * 3))
                    arr = sorted(t + sh for t in ss if DIDX.get(day_of(t + sh)) in allowed)
                    tot += tp_count(arr, np.array(ev["d60"].get(s, []), dtype=np.int64))
                e6.append(tot)
            e6 = np.array(e6)
            perm[rule][w] = {
                "signals": sum(len(v) for v in by_sym.values()),
                "observed_tp": obs,
                "obs_tp_eval6_events": obs6,
                "null_window_rotation": {"mean": round(float(vals.mean()), 2), "sd": round(float(vals.std()), 2),
                                          "p95": int(np.percentile(vals, 95)), "max": int(vals.max()),
                                          "p_exact": round(p_in, 5), "perms": NPERM,
                                          "preserves": ["symbol", "session/time-of-day", "signal count", "intra-symbol clustering"]},
                "null_cross6d": {"mean": round(float(vals6.mean()), 2), "sd": round(float(vals6.std()), 2),
                                  "p95": int(np.percentile(vals6, 95)), "max": int(vals6.max()), "p_exact": round(p_cross, 5)},
                "null_common_rotation": {"observed": obs, "shifts": common,
                                          "min_possible_p": round((1 + sum(1 for v in common.values() if v >= obs)) / 3, 3)},
                "null_eval6_method": {"observed_tp_d60": obs6, "mean": round(float(e6.mean()), 2), "sd": round(float(e6.std()), 2),
                                       "p95": int(np.percentile(e6, 95)), "max": int(e6.max()),
                                       "p_uncorrected": round(float((e6 >= obs6).mean()), 5),
                                       "p_corrected": round((int((e6 >= obs6).sum()) + 1) / (NPERM + 1), 5)},
                "lift_vs_window_null": round(obs / float(vals.mean()), 2) if vals.mean() > 0 else None,
            }
    # BH-FDR / Bonferroni (3 검출기 × 2 창 = 6)
    fam = sorted([(r, w, perm[r][w]["null_window_rotation"]["p_exact"]) for r in perm for w in ("H1", "H2")], key=lambda x: x[2])
    m = len(fam); prev = 1.0; bh = {}
    for rank, (r, w, p) in reversed(list(enumerate(fam, 1))):
        prev = min(prev, p * m / rank); bh[(r, w)] = prev
    for r, w in bh:
        perm[r][w]["p_bh"] = round(bh[(r, w)], 5)
        perm[r][w]["p_bonferroni"] = round(min(1.0, perm[r][w]["null_window_rotation"]["p_exact"] * m), 5)

    res = {"event_stats": event_stats, "performance": perf, "permutation": perm,
           "multiple_testing": {"family": "3 detectors x 2 windows", "m": m, "methods": ["BH-FDR", "Bonferroni"]},
           "tp_summary": tp_summary, "tp_records": recs,
           "notes": {
               "primary_events": "ev_strict: intraday close +5% vs last bar 60-65min earlier, price>=1000, 30min cooldown, open_gap 제외",
               "secondary_events": "ev_tol5: 기준봉 55-65분 허용",
               "eval6_events": "eval6 원본: -240/-300/-360분 봉이 정확히 존재해야 사건으로 인정 → 데이터 밀집 종목만 남음",
               "label": "모든 수치는 replay(운영 DB 봉 시각 기반). first_received_at은 DB에 미저장 → unverified",
           }}
    with open(OUT + "/stat.json", "w", encoding="utf-8") as f:
        json.dump(res, f, ensure_ascii=False, indent=1)
    print(json.dumps(event_stats, ensure_ascii=False, indent=1))
    print(json.dumps(perf, ensure_ascii=False, indent=1))
    print(json.dumps({r: {w: {k: v[k] for k in ("observed_tp", "null_window_rotation", "null_common_rotation", "null_eval6_method", "p_bh")} for w in perm[r]} for r in perm}, ensure_ascii=False, indent=1))
    print(json.dumps(tp_summary, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
