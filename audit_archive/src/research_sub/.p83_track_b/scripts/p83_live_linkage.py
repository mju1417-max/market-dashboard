"""Live linkage: real GEN3 ledger vs +5% surge events, and the time-gate Shadow evidence.

1) Surge events on the live UP 1m bars (11-09..11-24) with the same independent
   definition as the A/B (dedupe 120 min).
2) For each event: was a GEN3 position open at the onset ('급등 당시 모의 보유'),
   and was there a filled GEN3 entry before the onset that reached MFE>=+5%
   ('급등 전 유효 추천')? Also counts of entries that expired before the surge.
3) Time-gate Shadow (scheduled-actions/🔬-up-시간대-shadow-전진) registration and
   automatic-run evidence, read-only.
"""
import json, os, sqlite3
import numpy as np
import duckdb

HERE = os.path.dirname(os.path.abspath(__file__))
BASE = os.path.dirname(HERE)
ART = os.path.join(BASE, "artifacts")
LEDGER_DIR = "<WORKSPACE>/scheduled-actions/📊-업비트-전진검증-채점/state"
SHADOW_DB = "<WORKSPACE>/scheduled-actions/🔬-up-시간대-shadow-전진/state/time_gate_shadow.db"
SHADOW_META = "<WORKSPACE>/scheduled-actions/🔬-up-시간대-shadow-전진/meta.json"
LIVE = f"{BASE}/parquet_store/bars/market=UP/src=live/date=*/*.parquet"


def kst(epoch):
    import datetime
    return datetime.datetime.fromtimestamp(epoch, datetime.timezone(datetime.timedelta(hours=9))).strftime("%Y-%m-%d %H:%M:%S")


def surge_events(con, turn_min=1e7, px_min=10.0, pct=5.0, dedupe=7200):
    con.execute(f"""CREATE TEMP TABLE b AS SELECT symbol, ts, high, low, close, trade_price
                    FROM read_parquet('{LIVE}') ORDER BY symbol, ts""")
    # rolling forward 60-min max high via window over a minute grid per symbol
    rows = con.execute("""
      SELECT symbol, ts, close, high,
             max(high) OVER (PARTITION BY symbol ORDER BY ts RANGE BETWEEN 1 FOLLOWING AND 3600 FOLLOWING) fmax,
             sum(trade_price) OVER (PARTITION BY symbol ORDER BY ts RANGE BETWEEN 3599 PRECEDING AND CURRENT ROW) tv60,
             count(*) OVER (PARTITION BY symbol ORDER BY ts RANGE BETWEEN 3599 PRECEDING AND CURRENT ROW) n60
      FROM b
    """).fetchall()
    ev = []
    last = {}
    for sym, ts, c, h, fmax, tv60, n60 in rows:
        if c is None or fmax is None or tv60 is None or c < px_min or tv60 < turn_min:
            continue
        if (fmax / c - 1.0) * 100.0 < pct:
            continue
        if n60 < 30:
            continue
        if sym in last and ts - last[sym] < dedupe:
            continue
        last[sym] = ts
        ev.append({"symbol": sym, "onset_ts": ts, "close": c, "fmax_pct": round((fmax / c - 1) * 100, 3),
                   "tv60": round(tv60, 0), "bars_in_pre60": n60})
    return ev


def ledger_trades():
    out = []
    for name in ["forward_trades_gen3.json"]:
        p = os.path.join(LEDGER_DIR, name)
        d = json.load(open(p))
        for key, status in (("closed", "closed"), ("open", "open"), ("pending", "pending")):
            for t in d.get(key, []):
                if not t.get("entry_ts_epoch"):
                    continue
                out.append({"id": t.get("id"), "symbol": t.get("symbol"), "status": status,
                            "decision_ts": t.get("decision_epoch") or t.get("signal_confirmed_epoch"),
                            "entry_ts": t.get("entry_ts_epoch"), "exit_ts": t.get("exit_ts_epoch"),
                            "mfe_pct": t.get("mfe_pct"), "net": t.get("pnl_pct"),
                            "exit_reason": t.get("exit_reason")})
    # archived closed rows (82nd track B)
    arc = os.path.join(LEDGER_DIR, "forward_trades_closed_archive.jsonl")
    if os.path.exists(arc):
        for line in open(arc):
            line = line.strip()
            if not line:
                continue
            try:
                t = json.loads(line)
            except Exception:
                continue
            if not t.get("entry_ts_epoch"):
                continue
            out.append({"id": t.get("id"), "symbol": t.get("symbol"), "status": "closed_archive",
                        "decision_ts": t.get("decision_epoch"), "entry_ts": t.get("entry_ts_epoch"),
                        "exit_ts": t.get("exit_ts_epoch"), "mfe_pct": t.get("mfe_pct"),
                        "net": t.get("pnl_pct"), "exit_reason": t.get("exit_reason")})
    return out


def main():
    con = duckdb.connect()
    con.execute("SET memory_limit='900MB'")
    con.execute("SET threads=2")
    con.execute(f"SET temp_directory='{os.path.join(BASE,'duckdb_tmp')}'")
    ev = surge_events(con)
    tr = ledger_trades()
    by = {}
    for t in tr:
        by.setdefault(t["symbol"], []).append(t)
    holding = 0; valid_before = 0; expired_before = 0; none = 0
    per = []
    for e in ev:
        ts = e["onset_ts"]
        rows = by.get(e["symbol"], [])
        h = [t for t in rows if t["entry_ts"] <= ts < (t["exit_ts"] or 10**12)]
        v = [t for t in rows if t["decision_ts"] and t["decision_ts"] <= ts and t["entry_ts"] <= ts
             and (t["mfe_pct"] or -99) >= 5.0]
        x = [t for t in rows if t["entry_ts"] <= ts - 7200]
        if h:
            holding += 1
        if v:
            valid_before += 1
        if x:
            expired_before += 1
        if not h and not v:
            none += 1
        per.append({"symbol": e["symbol"], "onset": kst(ts), "fmax_pct": e["fmax_pct"],
                    "holding": [t["id"] for t in h], "valid_reco_before": [t["id"] for t in v],
                    "earlier_entries": len(x)})
    # fair comparison window: the ledger only starts 2026-11-18
    ledger_start = min(t["entry_ts"] for t in tr) if tr else 0
    ev_win = [e for e in ev if e["onset_ts"] >= ledger_start]
    hw = sum(1 for x in per if False)
    out = {"events": len(ev), "events_in_ledger_window": len(ev_win),
           "events_per_day": round(len(ev_win) / max(1, len({kst(e["onset_ts"])[:10] for e in ev_win})), 1),
           "holding_at_surge": holding, "valid_reco_before": valid_before,
           "earlier_entries_before_but_expired": expired_before, "neither": none,
           "ledger_trades": len(tr), "ledger_period": sorted({kst(t["entry_ts"])[:10] for t in tr}),
           "note": "GEN3 원장(창 600 + 아카이브) 실거래 기록과 실제 급등 사건의 연결. 원장은 11-18 이후만 존재한다.",
           "sample": per[:15]}
    # shadow evidence
    sh = {}
    if os.path.exists(SHADOW_DB):
        c = sqlite3.connect(f"file:{SHADOW_DB}?mode=ro", uri=True)
        q = lambda s: c.execute(s).fetchall()
        ticks = q("SELECT tick_id, run_at, n_new, n_fill_a, n_fill_b, n_settled FROM ticks ORDER BY run_at")
        orders = q("SELECT arm, symbol, state, entry_ts, entry_px, exit_ts, exit_px, net, reason, settled_at FROM orders ORDER BY created_at")
        sh = {"registered_at_utc": json.load(open(SHADOW_META)).get("registered_at"),
              "first_tick": {"id": ticks[0][0], "at_kst": kst(ticks[0][1]), "new": ticks[0][2]} if ticks else None,
              "first_signal_at_kst": kst(q("SELECT min(seen_at) FROM signals")[0][0]) if q("SELECT min(seen_at) FROM signals")[0][0] else None,
              "first_fill_at_kst": kst(min(t[3] for t in orders if t[3])) if any(t[3] for t in orders) else None,
              "first_settled_at_kst": kst(min(t[9] for t in orders if t[9])) if any(t[9] for t in orders) else None,
              "ticks": len(ticks), "last_tick_at_kst": kst(ticks[-1][1]) if ticks else None,
              "signals": q("SELECT count(*) FROM signals")[0][0],
              "orders": {s: sum(1 for t in orders if t[2] == s) for s in sorted({t[2] for t in orders})},
              "closed_net": round(sum(t[7] or 0 for t in orders if t[2] == "CLOSED" and t[0] == "A"), 4),
              "closed_net_B": round(sum(t[7] or 0 for t in orders if t[2] == "CLOSED" and t[0] == "B"), 4),
              "notify_ok": q("SELECT sum(api_ok), count(*) FROM notify")[0],
              "notify_error_sample": q("SELECT err FROM notify WHERE api_ok=0 LIMIT 1")[0][0] if q("SELECT count(*) FROM notify WHERE api_ok=0")[0][0] else None}
        c.close()
    # windowed recount (same rules, text dates compared in KST)
    import datetime
    start_kst = kst(ledger_start)
    w = [x for x in per if x["onset"] >= start_kst]
    out["window_counts"] = {"events": len(w),
                            "holding_at_surge": sum(1 for x in w if x["holding"]),
                            "valid_reco_before": sum(1 for x in w if x["valid_reco_before"]),
                            "neither": sum(1 for x in w if not x["holding"] and not x["valid_reco_before"])}
    out["shadow_time_gate"] = sh
    with open(os.path.join(ART, "live_linkage.json"), "w") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    print(json.dumps({k: v for k, v in out.items() if k != "sample"}, ensure_ascii=False, indent=1)[:2500])


if __name__ == "__main__":
    main()
