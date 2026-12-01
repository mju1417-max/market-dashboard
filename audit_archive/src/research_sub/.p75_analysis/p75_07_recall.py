#!/usr/bin/env python3
"""P75 7단계 — event_recall 결과의 좌·우 절단 보정.

event_recall.py 는 bars CSV 전 구간의 사건을 분모로 센다. 알림 원장이 실제로 존재하는
구간 밖 사건(포착 불가능)을 빼고 재계산해야 공정한 Recall 이 된다.
"""
import json, subprocess, sys, os
from datetime import datetime, timezone

P76 = "<WORKSPACE>/research/.p76_inbox"
OUT = "<WORKSPACE>/research/.p75_analysis/out"
BARS = f"{P76}/outputs/up_1m_2d.csv"
ALERTS = {"v16": f"{OUT}/alerts_v16.csv", "live3": f"{OUT}/alerts_live3.csv"}
FIRST = {"v16": 1795254826, "live3": 1795413216}   # 원장 첫 decision (UTC epoch)


def run(alerts, th, tag):
    out = f"{OUT}/recall_{tag}_th{th}.json"
    cmd = [sys.executable, "event_recall.py", "--bars-csv", BARS, "--alerts-csv", alerts,
           "--topk", "3", "--threshold", str(th), "--min-lead-min", "5", "--max-lead-min", "60",
           "--strict-receipt", "--out", out]
    subprocess.run(cmd, cwd=P76, check=True, capture_output=True)
    d = json.load(open(out))
    return d


res = {}
for tag, ap in ALERTS.items():
    first = FIRST[tag]
    last = max(int(r.split(",")[1]) for r in open(ap).read().splitlines()[1:] if r.strip())
    for th in (0.05, 0.10, 0.20):
        d = run(ap, th, f"{tag}")
        matched = d["matched_events"]; missed = d["missed_events"]
        # 좌절단: 첫 알림 + min_lead(5분) 이전 사건은 원리상 포착 불가
        lo = first + 300
        m2 = [e for e in matched if e["event_ts"] >= lo]
        miss2 = [e for e in missed if lo <= e["event_ts"] <= last]
        n2 = len(m2) + len(miss2)
        res[f"{tag}_th{th}"] = dict(
            raw_n_events=d["n_events"], raw_recall=d["recall_at_k"],
            adjusted_n_events=n2, adjusted_captured=len(m2),
            adjusted_recall=round(len(m2) / n2, 6) if n2 else None,
            lead_median_min=d["lead_median_min"],
            unmatched_alerts=d["n_unmatched_alerts"], selected_alerts=d["n_alerts_selected_unique"],
            evidence_status=d["evidence_status"],
            window_utc=[datetime.fromtimestamp(first, timezone.utc).isoformat(),
                        datetime.fromtimestamp(last, timezone.utc).isoformat()],
            matched_examples=[{k: e[k] for k in ("symbol", "event_ts", "first_signal_ts", "lead_min", "rise_pct")}
                              for e in m2[:8]])
        print(tag, th, "raw", d["n_events"], d["recall_at_k"], "-> adj", n2, res[f"{tag}_th{th}"]["adjusted_recall"])

json.dump(res, open(f"{OUT}/recall_summary.json", "w"), ensure_ascii=False, indent=1)
