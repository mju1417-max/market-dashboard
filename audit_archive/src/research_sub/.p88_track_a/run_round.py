#!/usr/bin/env python3
"""제88차 트랙A — 격리 시험 하네스.

사용: python3 run_round.py <script_path> <sandbox_dir> <label> [budget] [force_date] [extra...]
  sandbox_dir/state/{kr_s16_data.db,forward_trades_kr_s16.json} 를 사용한다(운영 경로 아님).
결과: sandbox_dir/rounds/<label>.json  (회차 전후 DB·장부 스냅숏 + 상태)
"""
import json
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

script = Path(sys.argv[1]).resolve()
sandbox = Path(sys.argv[2]).resolve()
label = sys.argv[3]
budget = sys.argv[4] if len(sys.argv) > 4 else "32"
force_date = sys.argv[5] if len(sys.argv) > 5 else "2026-11-26"
extra = sys.argv[6:]

state_dir = sandbox / "state"
db = state_dir / "kr_s16_data.db"
ledger = state_dir / "forward_trades_kr_s16.json"
out_dir = sandbox / "rounds"
out_dir.mkdir(parents=True, exist_ok=True)


def snap():
    c = sqlite3.connect(str(db))
    d = {
        "daily_max": c.execute("SELECT MAX(date) FROM daily").fetchone()[0],
        "daily_by_date": dict(c.execute(
            "SELECT date, COUNT(*) FROM daily WHERE date >= '2026-11-20' GROUP BY date").fetchall()),
        "supply_by_date": dict(c.execute(
            "SELECT date, COUNT(*) FROM supply WHERE date >= '2026-11-18' GROUP BY date").fetchall()),
        "supply_max": c.execute("SELECT MAX(date) FROM supply").fetchone()[0],
        "universe": c.execute("SELECT COUNT(*) FROM universe").fetchone()[0],
        "universe_mcap_1000": c.execute(
            "SELECT COUNT(*) FROM universe WHERE market_cap >= 1000").fetchone()[0],
        "meta": dict(c.execute("SELECT key, value FROM meta").fetchall()),
        "nontrading_keys": [r[0] for r in c.execute(
            "SELECT key FROM meta WHERE key LIKE 'nontrading:%'").fetchall()],
        "delayed_keys": [r[0] for r in c.execute(
            "SELECT key FROM meta WHERE key LIKE 'collection_delayed:%'").fetchall()],
    }
    c.close()
    st = json.loads(ledger.read_text(encoding="utf-8"))
    d["ledger"] = {
        "signal_dates": st.get("signal_dates"),
        "last_signal_date": st.get("last_signal_date"),
        "signals_total": st.get("signals_total"),
        "pending": len(st.get("pending") or []),
        "open": len(st.get("open") or []),
        "closed": len(st.get("closed") or []),
        "new_signals": st.get("new_signals"),
        "data_gaps_tail": (st.get("data_gaps") or [])[-4:],
        "low_coverage_tail": (st.get("low_coverage_dates") or [])[-4:],
        "last_status": st.get("last_status"),
        "stats": {k: (st.get("stats") or {}).get(k) for k in
                  ("signals_detected", "entries", "n_closed", "open_positions", "total_return_pct")},
    }
    return d


before = snap()
cmd = [sys.executable, str(script), "--mode", "daily", "--state-dir", str(state_dir),
       "--db", str(db), "--seed-source", "<WORKSPACE>/research/kr_alpha.db",
       "--budget", budget, "--force-date", force_date] + extra
t0 = time.time()
proc = subprocess.run(cmd, capture_output=True, text=True, timeout=180, cwd="<WORKSPACE>")
elapsed = round(time.time() - t0, 1)
after = snap()
rec = {"label": label, "cmd": cmd, "rc": proc.returncode, "elapsed_s": elapsed,
       "stdout_tail": (proc.stdout or "")[-4000:], "stderr_tail": (proc.stderr or "")[-2000:],
       "before": before, "after": after,
       "last_status": after["ledger"]["last_status"]}
(out_dir / ("%s.json" % label)).write_text(json.dumps(rec, ensure_ascii=False, indent=1), encoding="utf-8")

ls = after["ledger"]["last_status"] or {}
print(json.dumps({
    "label": label, "rc": proc.returncode, "elapsed_s": elapsed,
    "daily_by_date": after["daily_by_date"],
    "supply_by_date": after["supply_by_date"],
    "target_date": ls.get("target_date"), "as_of": ls.get("as_of"),
    "data_gate": ls.get("data_gate"), "gate_dates": ls.get("gate_dates"),
    "coverage_pre": ls.get("coverage_pre"), "coverage": ls.get("coverage"),
    "gap_dates": ls.get("gap_dates"), "low_coverage_pre": ls.get("low_coverage_pre"),
    "new_signals": ls.get("new_signals"), "signal_date": ls.get("signal_date"),
    "supply_latest": ls.get("supply_latest"), "supply_fetched": ls.get("supply_fetched"),
    "bars_fetched": ls.get("bars_fetched"), "bars_attempted": ls.get("bars_attempted"),
    "nontrading_detected": ls.get("nontrading_detected"),
    "collection_delayed": ls.get("collection_delayed"),
    "nontrading_keys": after["nontrading_keys"], "delayed_keys": after["delayed_keys"],
    "note": ls.get("note"), "errors": ls.get("errors"),
    "signal_dates": after["ledger"]["signal_dates"], "signals_total": after["ledger"]["signals_total"],
}, ensure_ascii=False, indent=1))
