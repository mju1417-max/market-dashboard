#!/usr/bin/env python3
"""제88차 트랙A — 시계 고정 하네스(운영과 동일 경로).

--force-date 는 T 까지 강제해 목표일 물림 효과를 가리므로, 여기서는 모듈의
target_eval_date() 만 '15:46 이후 오늘'로 바꿔 운영과 같은 조건을 만든다.

사용: python3 run_clock.py <script_path> <sandbox_dir> <label> <target_date> [budget] [--no-bars]
"""
import argparse
import importlib.util
import json
import sqlite3
import sys
import time
from pathlib import Path



script = Path(sys.argv[1]).resolve()
sys.path.insert(0, str(script.parent))
sandbox = Path(sys.argv[2]).resolve()
label = sys.argv[3]
target = sys.argv[4]
budget = float(sys.argv[5]) if len(sys.argv) > 5 else 32.0
no_bars = "--no-bars" in sys.argv

spec = importlib.util.spec_from_file_location("ft_%s" % label, str(script))
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)
mod.target_eval_date = lambda *a, **k: target

state_dir = sandbox / "state"
db = state_dir / "kr_s16_data.db"
ledger = state_dir / "forward_trades_kr_s16.json"
out_dir = sandbox / "rounds"
out_dir.mkdir(parents=True, exist_ok=True)


def snap():
    c = sqlite3.connect(str(db))
    d = {"daily_by_date": dict(c.execute(
        "SELECT date, COUNT(*) FROM daily WHERE date >= '2026-11-20' GROUP BY date").fetchall()),
        "supply_max": c.execute("SELECT MAX(date) FROM supply").fetchone()[0],
        "universe_mcap_1000": c.execute(
            "SELECT COUNT(*) FROM universe WHERE market_cap >= 1000").fetchone()[0],
        "nontrading_keys": [r[0] for r in c.execute(
            "SELECT key FROM meta WHERE key LIKE 'nontrading:%'").fetchall()],
        "delayed_keys": [r[0] for r in c.execute(
            "SELECT key FROM meta WHERE key LIKE 'collection_delayed:%'").fetchall()]}
    c.close()
    st = json.loads(ledger.read_text(encoding="utf-8"))
    per_date = {}
    for s in st.get("signals") or []:
        per_date[s.get("signal_date")] = per_date.get(s.get("signal_date"), 0) + 1
    d["ledger"] = {"signal_dates": st.get("signal_dates"),
                   "signals_per_date_tail": {k: v for k, v in sorted(per_date.items())[-4:]},
                   "last_signal_date": st.get("last_signal_date"),
                   "stats": {k: (st.get("stats") or {}).get(k) for k in
                             ("signals_detected", "entries", "open_positions", "total_return_pct")}}
    return d


args = argparse.Namespace(mode="daily", state_dir=str(state_dir), db=str(db),
                          seed_source="<WORKSPACE>/research/kr_alpha.db", no_seed=False,
                          budget=budget, rate=25.0, threads=12, force_date=None,
                          refresh_universe=False, update_bars=(not no_bars),
                          quiet=True, dry_run=False)
before = snap()
t0 = time.time()
rc = mod.run_daily(args)
elapsed = round(time.time() - t0, 1)
after = snap()
st = json.loads(ledger.read_text(encoding="utf-8"))
ls = st.get("last_status") or {}
rec = {"label": label, "target": target, "rc": rc, "elapsed_s": elapsed,
       "before": before, "after": after, "last_status": ls}
(out_dir / ("%s.json" % label)).write_text(json.dumps(rec, ensure_ascii=False, indent=1), encoding="utf-8")
print(json.dumps({"label": label, "target": target, "rc": rc, "elapsed_s": elapsed,
                  "daily_by_date": after["daily_by_date"],
                  "target_date": ls.get("target_date"), "as_of": ls.get("as_of"),
                  "data_gate": ls.get("data_gate"), "gate_dates": ls.get("gate_dates"),
                  "coverage": ls.get("coverage"), "gap_dates": ls.get("gap_dates"),
                  "new_signals": ls.get("new_signals"), "signal_date": ls.get("signal_date"),
                  "nontrading_detected": ls.get("nontrading_detected"),
                  "collection_delayed": ls.get("collection_delayed"),
                  "nontrading_keys": after["nontrading_keys"],
                  "delayed_keys": after["delayed_keys"],
                  "note": ls.get("note"), "errors": ls.get("errors"),
                  "signal_dates": after["ledger"]["signal_dates"],
                  "signals_per_date_tail": after["ledger"]["signals_per_date_tail"]},
                 ensure_ascii=False, indent=1))
