#!/usr/bin/env python3
"""p76 event_recall 입력용 alerts CSV 변환(읽기 전용).

원천: 기존 수신정렬 Shadow 원장(live_signals.jsonl / v16_signals.jsonl)과
      전진 원장(closed)의 decision 시각. 모두 '실제 수신시각(first_received_at)'이 있는 행만 verified.
"""
import json, csv, sys, os
from datetime import datetime, timezone

SRC = {
    "v16": "<WORKSPACE>/scheduled-actions/🔬-up-shadow-수신정렬-연구/state/v16_signals.jsonl",
    "live3": "<WORKSPACE>/scheduled-actions/🔬-up-shadow-수신정렬-연구/state/live_signals.jsonl",
}
OUT = "<WORKSPACE>/research/.p75_analysis/out"


def iso(t):
    return datetime.fromtimestamp(int(t), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def conv(name, path, models=None):
    rows = [json.loads(l) for l in open(path) if l.strip()]
    if models:
        rows = [r for r in rows if r.get("model") in models]
    p = f"{OUT}/alerts_{name}.csv"
    from collections import Counter
    per_round = Counter(r["decision_at"] for r in rows)
    with open(p, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["symbol", "decision_ts", "score", "source", "first_received_ts", "actual_created_ts"])
        for r in rows:
            fr = r.get("first_received_at"); cr = r.get("decision_at")
            w.writerow([r["market"], int(cr), float(r.get("score") or 0), r.get("model") or name,
                        iso(fr) if fr else "", iso(cr) if cr else ""])
    return dict(name=name, path=p, n=len(rows), rounds=len(per_round),
                mean_per_round=round(sum(per_round.values()) / len(per_round), 2),
                first=iso(min(r["decision_at"] for r in rows)), last=iso(max(r["decision_at"] for r in rows)))


if __name__ == "__main__":
    print(json.dumps([conv("v16", SRC["v16"]), conv("live3", SRC["live3"])], ensure_ascii=False, indent=1))
