#!/usr/bin/env python3
"""관측 JSONL → 회차 표 요약. state.last_status.started_at 변화를 회차 경계로 본다."""
import json
import sys
from pathlib import Path

path = Path(sys.argv[1])
rows = []
prev = {"s16": None, "vcp": None}
for line in path.read_text(encoding="utf-8").splitlines():
    try:
        d = json.loads(line)
    except Exception:
        continue
    for key, label in (("s16_ledger", "S16"), ("vcp_ledger", "VCP")):
        ls = (d.get(key) or {}).get("last_status") or {}
        started = ls.get("started_at")
        if not started or started == prev[label.lower()]:
            continue
        prev[label.lower()] = started
        rows.append({"observed_at": d["at"], "track": label, "started_at": started,
                     "status": ls, "ledger": {k: v for k, v in (d.get(key) or {}).items() if k != "last_status"},
                     "db": d.get("s16_db" if label == "S16" else "vcp_db"),
                     "heartbeat": d.get("heartbeat_tail")})

out = path.with_name(path.stem + "_rounds.json")
out.write_text(json.dumps(rows, ensure_ascii=False, indent=1), encoding="utf-8")
for r in rows:
    s = r["status"]
    print("=" * 100)
    print(r["track"], "| started_at", r["started_at"], "| observed", r["observed_at"])
    if r["track"] == "S16":
        print("  target_date", s.get("target_date"), "| as_of", s.get("as_of"), "| data_gate", s.get("data_gate"),
              "| signal_date", s.get("signal_date"), "| new_signals", s.get("new_signals"))
        print("  coverage", json.dumps(s.get("coverage"), ensure_ascii=False), "| gap_dates", s.get("gap_dates"),
              "| low_cov_pre", s.get("low_coverage_pre"))
        print("  bars_fetched", s.get("bars_fetched"), "| bars_incomplete", s.get("bars_incomplete"),
              "| supply_fetched", s.get("supply_fetched"), "| supply_latest", s.get("supply_latest"),
              "| elapsed", s.get("elapsed_s"), "| budget", s.get("budget_s"))
        print("  nontrading", s.get("nontrading_detected"), "| note", s.get("note"), "| errors", s.get("errors"))
        print("  stats", json.dumps(s.get("stats"), ensure_ascii=False))
    else:
        print("  as_of", s.get("as_of"), "| last_eval", s.get("last_evaluated_date"), "| new_signals", s.get("new_signals"),
              "| fills", s.get("fills"), "| settled", s.get("settled"), "| pending", s.get("pending"), "| open", s.get("open"))
        print("  note", s.get("note"), "| errors", s.get("errors"), "| elapsed", s.get("elapsed_s"))
        print("  net", json.dumps(s.get("net"), ensure_ascii=False)[:600])
    if r["db"]:
        print("  db", json.dumps({k: r["db"].get(k) for k in ("daily_tail", "supply_tail", "meta_nontrading", "meta_delayed")}, ensure_ascii=False))
    print("  ledger", json.dumps({k: r["ledger"].get(k) for k in ("signal_dates", "last_signal_date", "new_signals", "pending", "open")}, ensure_ascii=False) if r["track"] == "S16" else "")
    print("  hb", r["heartbeat"][-2:] if r.get("heartbeat") else None)
print("\nrounds json:", out)
