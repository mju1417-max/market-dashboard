#!/usr/bin/env python3
"""7차 KR — ACCEL TP 적중 원본 레코드(신호×사건 쌍 단위)."""
import bisect, json, pickle
import numpy as np
from datetime import datetime, timezone, timedelta

KST = timezone(timedelta(hours=9))
OUT = "<WORKSPACE>/research/.v7_kr"
DAYS6 = ["2026-11-11", "2026-11-12", "2026-11-13", "2026-11-16", "2026-11-17", "2026-11-18"]
LEAD_LO, LEAD_HI = 900, 3600


def iso(t):
    return datetime.fromtimestamp(t, KST).strftime("%Y-%m-%dT%H:%M:%S")


def main():
    der = pickle.load(open(OUT + "/derived.pkl", "rb"))
    sig = pickle.load(open(OUT + "/signals.pkl", "rb"))["ACCEL"]
    ev = {s: sorted(e["ts"] for e in lst if e["kind"] == "intraday") for s, lst in der["ev_strict"].items()}
    refmap = {(s, e["ts"]): e.get("ref_ts") for s, lst in der["ev_strict"].items() for e in lst if e["kind"] == "intraday"}
    cache = pickle.load(open(OUT + "/cache.pkl", "rb"))
    data = cache["data"]
    def close_at(sym, t):
        arr = data[sym]; ts = arr[:, 0].astype(np.int64)
        j = int(np.searchsorted(ts, t))
        return float(arr[j, 4]) if j < len(ts) and ts[j] == t else None
    by_sym = {}
    for r in sig:
        by_sym.setdefault(r["symbol"], []).append(r)
    recs = []
    for sym, rr in by_sym.items():
        ts_list = sorted(x["ts"] for x in rr)
        for r in rr:
            t = r["ts"]
            hits = [e for e in ev.get(sym, []) if LEAD_LO <= e - t <= LEAD_HI]
            for e in hits:
                dup = sum(1 for t2 in ts_list if LEAD_LO <= e - t2 <= LEAD_HI)
                rf = refmap.get((sym, e))
                ct = close_at(sym, t); ce = close_at(sym, e); cr = close_at(sym, rf) if rf else None
                pre = round(100 * (ct / cr - 1), 2) if (ct and cr) else None
                post = round(100 * (ce / ct - 1), 2) if (ct and ce) else None
                recs.append({
                    "market": "KR", "symbol": sym,
                    "signal_ts": iso(t), "signal_epoch": t,
                    "first_received_at": None, "receive_time_status": "unverified",
                    "receive_gap_evidence_s": "전진트랙 KR_S3 실측 132~371초(bar확정→api_recv). 재생 신호는 수신시각 미저장",
                    "surge_ts": iso(e), "surge_epoch": int(e),
                    "pre_signal_data_available": bool(r["cov60"] >= 55 and r["prior60"] is not None),
                    "cov60_bars": r["cov60"],
                    "actual_lead_min": round((e - t) / 60.0, 1),
                    "dup_signals_on_same_event": dup,
                    "pre_signal_gain_pct": pre, "post_signal_gain_pct": post,
                    "clean_lead": (pre is not None and post is not None and pre < 3.0 and post >= 2.0),
                    "signal_feature": {k: r[k] for k in ("tod", "ret5", "prior15", "prior60", "dist_high_pct",
                                                          "above_vwap", "gap_pct", "vol5_over_vol60", "hit5", "max_high_pct", "max_dd_pct")}})
    recs.sort(key=lambda x: x["signal_epoch"])
    uniq_sig = len({(r["symbol"], r["signal_epoch"]) for r in recs})
    uniq_ev = len({(r["symbol"], r["surge_epoch"]) for r in recs})
    summary = {
        "tp_pairs": len(recs), "distinct_tp_signals": uniq_sig, "distinct_surge_events": uniq_ev,
        "signals_total": len(sig),
        "tp_signal_share_pct": round(100 * uniq_sig / len(sig), 2),
        "events_per_signal_max": max((r["dup_signals_on_same_event"] for r in recs), default=0),
        "events_per_signal_mean": round(sum(r["dup_signals_on_same_event"] for r in recs) / max(len(recs), 1), 2),
        "lead_min_mean": round(sum(r["actual_lead_min"] for r in recs) / max(len(recs), 1), 1),
        "lead_min_median": round(sorted(r["actual_lead_min"] for r in recs)[len(recs) // 2], 1) if recs else None,
        "lead_buckets": {
            "15-30min": sum(1 for r in recs if r["actual_lead_min"] <= 30),
            "30-45min": sum(1 for r in recs if 30 < r["actual_lead_min"] <= 45),
            "45-60min": sum(1 for r in recs if 45 < r["actual_lead_min"] <= 60)},
        "pre_signal_data_available_pct": round(100 * sum(r["pre_signal_data_available"] for r in recs) / max(len(recs), 1), 1),
        "pre_signal_gain_pct_median": round(float(sorted(r["pre_signal_gain_pct"] for r in recs if r["pre_signal_gain_pct"] is not None)[len(recs)//2]), 2),
        "post_signal_gain_pct_median": round(float(sorted(r["post_signal_gain_pct"] for r in recs if r["post_signal_gain_pct"] is not None)[len(recs)//2]), 2),
        "share_pre_gain_ge5_pct": round(100 * sum(1 for r in recs if (r["pre_signal_gain_pct"] or 0) >= 5.0) / max(len(recs), 1), 1),
        "share_post_gain_lt1_pct": round(100 * sum(1 for r in recs if (r["post_signal_gain_pct"] or 0) < 1.0) / max(len(recs), 1), 1),
        "clean_lead_pairs": sum(1 for r in recs if r["clean_lead"]),
        "clean_lead_signals": len({(r["symbol"], r["signal_epoch"]) for r in recs if r["clean_lead"]}),
        "clean_lead_note": "사건의 60분 측정창이 신호시각을 걸치므로 '사건 완성 선행'만으로는 부풀 수 있다. 신호 전 상승분(pre) <3%이고 신호 후 상승분(post) >=2%인 쌍을 clean lead로 분리했다.",
        "unique_symbols": len({r["symbol"] for r in recs}),
        "note": "TP = 신호봉 종가 이후 15~60분 사이에 그 종목 봉이 직전 60~65분 전 종가 대비 +5%에 도달(사건 완성). "
                "pair 단위로 저장했으므로 신호 1건이 사건 2건을 앞설 수 있음.",
    }
    json.dump({"summary": summary, "records": recs}, open(OUT + "/records.json", "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print(json.dumps(summary, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
