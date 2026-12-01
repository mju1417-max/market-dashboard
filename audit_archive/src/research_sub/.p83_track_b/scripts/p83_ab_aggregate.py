"""p83 A/B portfolio aggregation + event non-capture classification.

Reads the per-symbol checkpoints written by p83_event_study.py and produces:
  artifacts/events.parquet, artifacts/candidates.parquet,
  artifacts/ab_summary.json  (stage metrics, 7-class non-capture, pre-event vs control)

Portfolio rules (identical for both arms):
  3 slots, equal weight 1/3, symbol cooldown 30 min from entry, a slot is busy
  while entry_ts <= t < exit_ts, round-trip cost 0.20% already in net_pct.
"""
import glob, json, os, statistics
from collections import defaultdict

HERE = os.path.dirname(os.path.abspath(__file__))
BASE = os.path.dirname(HERE)
ART = os.path.join(BASE, "artifacts")
CK = os.path.join(ART, "eventstudy_ck")
SLOTS, COOLDOWN, HOLD = 3, 1800, 7200


def load():
    rows = []
    for p in sorted(glob.glob(os.path.join(CK, "*.json"))):
        with open(p) as f:
            rows.append(json.load(f))
    return rows


def portfolio(cands, arm):
    """Assign each candidate a portfolio state; return ordered decisions."""
    cs = sorted([c for c in cands if c["arm"] == arm], key=lambda x: (x["decision_ts"], x["symbol"]))
    active = []          # (exit_ts, symbol)
    last_entry = {}
    out = []
    for c in cs:
        t = c["decision_ts"]
        active = [(x, s) for (x, s) in active if x > t]
        rec = dict(c)
        if c["state"] in ("EXPIRED_NO_FILL", "EXPIRED_PRICE", "NO_PRICE"):
            rec["portfolio_state"] = c["state"]
        elif len(active) >= SLOTS:
            rec["portfolio_state"] = "SLOT_DROP"
        elif c["symbol"] in last_entry and t - last_entry[c["symbol"]] < COOLDOWN:
            rec["portfolio_state"] = "COOLDOWN"
        else:
            rec["portfolio_state"] = "ENTERED"
            last_entry[c["symbol"]] = c["entry_ts"]
            active.append((c["exit_ts"], c["symbol"]))
        out.append(rec)
    return out


def equity_stats(trades):
    if not trades:
        return {"n": 0, "sum_net_pct": 0.0, "mean_net_pct": None, "equity_pct": 0.0, "mdd_pct": 0.0,
                "per_day": {}, "win_rate": None}
    byday = defaultdict(float)
    for t in trades:
        # KST day of exit
        d = (t["exit_ts"] + 9 * 3600) // 86400
        byday[int(d)] += t["net_pct"] / SLOTS
    eq, peak, mdd = 0.0, 0.0, 0.0
    for d in sorted(byday):
        eq += byday[d]
        peak = max(peak, eq)
        mdd = min(mdd, eq - peak)
    nets = [t["net_pct"] for t in trades]
    return {"n": len(nets), "sum_net_pct": round(sum(nets), 4),
            "mean_net_pct": round(sum(nets) / len(nets), 4),
            "equity_pct": round(sum(nets) / SLOTS, 4),
            "win_rate": round(sum(1 for x in nets if x > 0) / len(nets), 4),
            "mdd_pct": round(mdd, 4),
            "per_day": {str(k): round(v, 4) for k, v in sorted(byday.items())}}


def welch_ci(xs, z=1.96):
    n = len(xs)
    if n < 2:
        return (None, None)
    m = statistics.mean(xs)
    sd = statistics.stdev(xs)
    se = sd / (n ** 0.5)
    return (round(m - z * se, 4), round(m + z * se, 4))


def classify(events, per_symbol, arm_cands_by_symbol, portfolio_rows):
    """7-step non-capture classification for the baseline arm A."""
    port_by = defaultdict(list)
    for r in portfolio_rows:
        port_by[r["symbol"]].append(r)
    out = []
    for e in events:
        sym, onset = e["symbol"], e["onset_ts"]
        pre0, pre1 = onset - 3600, onset
        # eligibility
        if e["close"] < 10:
            cls = "감시제외(가격미달)"
        elif e["turn60"] < 1e7:
            cls = "감시제외(유동성미달)"
        elif e["bars_in_pre60"] < 30:
            cls = "데이터미수신(전60분봉<30)"
        else:
            slots = per_symbol[sym]["sig_slots"]["A"]
            pre = [s for s in slots if pre0 <= s < pre1]
            post = [s for s in slots if pre1 <= s <= pre1 + 3600]
            port = [r for r in port_by.get(sym, []) if r["decision_ts"] >= pre0 and r["decision_ts"] <= onset]
            entered = [r for r in port if r["portfolio_state"] == "ENTERED"]
            holding = [r for r in entered if r["entry_ts"] <= onset < r["exit_ts"]]
            captured = [r for r in entered if r["entry_ts"] <= onset and r["mfe_pct"] is not None and r["mfe_pct"] >= 5.0]
            if captured:
                cls = "포착(급등전유효추천)"
            elif holding:
                cls = "포착(급등당시보유)"
            elif any(r["portfolio_state"] == "SLOT_DROP" for r in port):
                cls = "슬롯탈락"
            elif any(r["portfolio_state"] == "COOLDOWN" for r in port):
                cls = "쿨다운탈락"
            elif any(r["portfolio_state"] in ("EXPIRED_NO_FILL", "EXPIRED_PRICE") for r in port):
                cls = "가격·시간미체결"
            elif entered:
                cls = "진입후조기청산"
            elif pre:
                cls = "신호 있었으나 미체결"
            elif post:
                cls = "신호지연"
            else:
                cls = "패턴부재"
        e2 = dict(e)
        e2["class"] = cls
        out.append(e2)
    return out


def main():
    per = load()
    print("symbols", len(per))
    events = [e for p in per for e in p.get("events", [])]
    cands = [c for p in per for c in p.get("cands", [])]
    controls = [c for p in per for c in p.get("controls", [])]
    summary = {"symbols": len(per), "events": len(events), "controls": len(controls),
               "bars_total": sum(p.get("bars", 0) for p in per),
               "slots_present": sum(p.get("slots_present", 0) for p in per),
               "candidates": {a: sum(1 for c in cands if c["arm"] == a) for a in ("A", "B")}}
    # coverage per day
    day_slots = defaultdict(int)
    for p in per:
        for d, v in (p.get("grid_days") or {}).items():
            day_slots[d] += v
    summary["grid_days"] = len(day_slots)
    summary["grid_slots_total"] = sum(day_slots.values())
    if day_slots:
        summary["grid_slots_per_symbol_day_median"] = round(statistics.median(day_slots.values()), 1)
    # slots coverage vs expected (288 per day per symbol)
    summary["slot_coverage_pct"] = round(100.0 * summary["grid_slots_total"] /
                                        (288.0 * len(day_slots) * len(per)), 2) if day_slots else None

    arms = {}
    port_by_arm = {}
    for arm in ("A", "B"):
        pr = portfolio(cands, arm)
        port_by_arm[arm] = pr
        trades = [r for r in pr if r["portfolio_state"] == "ENTERED" and r["state"] == "CLOSED"]
        st = equity_stats(trades)
        st["notifications"] = sum(1 for r in pr if r["portfolio_state"] in ("ENTERED", "SLOT_DROP", "COOLDOWN"))
        st["filled"] = sum(1 for r in pr if r["portfolio_state"] == "ENTERED" and r["entry_ts"])
        st["slot_drop"] = sum(1 for r in pr if r["portfolio_state"] == "SLOT_DROP")
        st["cooldown"] = sum(1 for r in pr if r["portfolio_state"] == "COOLDOWN")
        st["expired_no_fill"] = sum(1 for r in pr if r["portfolio_state"] in ("EXPIRED_NO_FILL", "EXPIRED_PRICE"))
        st["no_price"] = sum(1 for r in pr if r["portfolio_state"] == "NO_PRICE")
        st["ci95_mean_net"] = welch_ci([t["net_pct"] for t in trades])
        arms[arm] = st
    summary["arm_summary"] = arms

    # per-event capture per arm (pre-60min notification, fill, holding, mfe>=5)
    def event_capture(arm):
        pr = port_by_arm[arm]
        by = defaultdict(list)
        for r in pr:
            by[r["symbol"]].append(r)
        res = {"pre60_signal": 0, "pre60_filled": 0, "holding_at_onset": 0,
               "valid_reco_before": 0, "mfe5": 0}
        for e in events:
            onset = e["onset_ts"]
            rows = [r for r in by.get(e["symbol"], []) if onset - 3600 <= r["decision_ts"] <= onset]
            if rows:
                res["pre60_signal"] += 1
            fills = [r for r in rows if r["portfolio_state"] == "ENTERED"]
            if fills:
                res["pre60_filled"] += 1
            if any(r["entry_ts"] and r["entry_ts"] <= onset < (r["exit_ts"] or 0) for r in fills):
                res["holding_at_onset"] += 1
            if any(r["entry_ts"] and r["entry_ts"] <= onset and (r["mfe_pct"] or 0) >= 5.0 for r in fills):
                res["valid_reco_before"] += 1
                res["mfe5"] += 1
        return res
    summary["event_capture"] = {a: event_capture(a) for a in ("A", "B")}
    cls = classify(events, {p["symbol"]: p for p in per}, None, port_by_arm["A"])
    from collections import Counter
    summary["non_capture_classes_A"] = dict(Counter(c["class"] for c in cls))
    summary["surge_events"] = len(events)
    summary["event_rate_baseline"] = None

    # pre-event vs control comparison
    def stats(xs):
        xs = [x for x in xs if x is not None]
        if not xs:
            return None
        return {"n": len(xs), "mean": round(statistics.mean(xs), 4),
                "median": round(statistics.median(xs), 4),
                "p10": round(sorted(xs)[int(0.1 * (len(xs) - 1))], 4),
                "p90": round(sorted(xs)[int(0.9 * (len(xs) - 1))], 4)}
    comp = {}
    for k in ["ret_1m", "ret_3m", "ret_5m", "ret_10m", "ret_15m", "ret_30m", "ret_60m"]:
        comp[k] = {"events": stats([e.get(k) for e in events]),
                   "controls": stats([c.get("ret60") for c in controls]) if k == "ret_60m" else None}
    summary["pre_event_returns"] = comp
    summary["control_hit_rate"] = round(sum(1 for c in controls if (c.get("fwd_max_pct") or 0) >= 5) / max(1, len(controls)), 4)
    summary["event_hit_rate"] = 1.0

    # persist tables
    try:
        import pyarrow as pa, pyarrow.parquet as pq
        if events:
            keys = sorted({k for e in cls for k in e})
            tbl = pa.table({k: [e.get(k) for e in cls] for k in keys})
            pq.write_table(tbl, os.path.join(ART, "events.parquet"), compression="zstd")
        if cands:
            flat = port_by_arm["A"] + port_by_arm["B"]
            keys = sorted({k for r in flat for k in r})
            tbl = pa.table({k: [r.get(k) for r in flat] for k in keys})
            pq.write_table(tbl, os.path.join(ART, "candidates.parquet"), compression="zstd")
    except Exception as e:
        summary["parquet_error"] = str(e)[:200]

    with open(os.path.join(ART, "ab_summary.json"), "w") as f:
        json.dump(summary, f, ensure_ascii=False, indent=1)
    print(json.dumps({k: v for k, v in summary.items() if k != "arm_summary"}, ensure_ascii=False, indent=1)[:3000])
    print("ARMS", json.dumps(arms, ensure_ascii=False)[:1200])


if __name__ == "__main__":
    main()
