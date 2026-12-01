#!/usr/bin/env python3
"""제88차 트랙A — 15:45/15:46 운영 회차 실측 관측기(읽기 전용).

사용: python3 observe.py <seconds> [interval_s]
  운영 state/ 를 mode=ro 로만 읽어 JSONL 로 남긴다. 쓰기는 research/.p88_track_a/live/ 에만.
"""
import hashlib
import json
import sqlite3
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
ST = WS / "scheduled-actions" / "🇰🇷-한국주식-패턴-분석" / "state"
OUT = WS / "research" / ".p88_track_a" / "live"
OUT.mkdir(parents=True, exist_ok=True)
LOG = OUT / ("observe_%s.jsonl" % datetime.now(KST).strftime("%Y%m%d"))

secs = float(__import__("sys").argv[1]) if len(__import__("sys").argv) > 1 else 240
interval = float(__import__("sys").argv[2]) if len(__import__("sys").argv) > 2 else 45


def sha(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()[:16]


def db_peek(path):
    if not path.exists():
        return None
    try:
        c = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=3)
        c.execute("PRAGMA busy_timeout=3000")
        d = {}
        for k, q in (
                ("daily_tail", "SELECT date, COUNT(*) FROM daily WHERE date >= '2026-11-20' GROUP BY date ORDER BY date"),
                ("supply_tail", "SELECT date, COUNT(*) FROM supply WHERE date >= '2026-11-18' GROUP BY date ORDER BY date"),
                ("meta_nontrading", "SELECT key FROM meta WHERE key LIKE 'nontrading:%'"),
                ("meta_delayed", "SELECT key FROM meta WHERE key LIKE 'collection_delayed:%'"),
                ("meta_collect", "SELECT key, value FROM meta WHERE key LIKE 'collect:2026-11-2%'")):
            try:
                rows = c.execute(q).fetchall()
                d[k] = dict(rows) if k in ("daily_tail", "supply_tail") else (
                    rows if k != "meta_collect" else {r[0]: r[1] for r in rows})
            except Exception as exc:
                d[k] = None
        c.close()
        return d
    except Exception as exc:
        return {"error": type(exc).__name__}


def ledger_peek(path):
    try:
        st = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        return {"error": type(exc).__name__}
    per = {}
    for s in st.get("signals") or []:
        per[s.get("signal_date")] = per.get(s.get("signal_date"), 0) + 1
    return {"last_run_at": st.get("last_run_at"), "signal_dates": st.get("signal_dates"),
            "last_signal_date": st.get("last_signal_date"),
            "signals_per_date": per,
            "new_signals": st.get("new_signals"),
            "pending": len(st.get("pending") or []), "open": len(st.get("open") or []),
            "closed": len(st.get("closed") or []),
            "last_status": st.get("last_status")}


def tail(p, n=12):
    try:
        lines = p.read_text(encoding="utf-8", errors="replace").splitlines()
        return lines[-n:]
    except Exception:
        return []


end = time.time() + secs
while True:
    now = datetime.now(KST)
    rec = {"at": now.isoformat(timespec="seconds")}
    for name in ("kr_s16_daily.log", "kr_vcp_daily.log", "session_state.json", "hot_symbols.json",
                 "pending_report.json", "check_heartbeat.log", "forward_trades_kr_s16.json",
                 "forward_trades_kr_vcp.json", "collector_cursor.json"):
        p = ST / name
        if p.exists():
            s = p.stat()
            rec[name] = {"mtime": datetime.fromtimestamp(s.st_mtime, KST).isoformat(timespec="seconds"),
                         "size": s.st_size}
    rec["heartbeat_tail"] = tail(ST / "check_heartbeat.log", 4)
    try:
        mh = json.loads((ST / "market_history.json").read_text(encoding="utf-8"))
        rec["postclose_marker"] = {"last_postclose_date": mh.get("last_postclose_date"),
                                   "last_report_slot": mh.get("last_report_slot")}
    except Exception:
        rec["postclose_marker"] = None
    ab = WS / "research" / ".daily" / ("absorbed_%s.jsonl" % now.strftime("%Y%m%d"))
    rec["absorbed"] = {"exists": ab.exists(), "size": ab.stat().st_size if ab.exists() else 0}
    rec["s16_log"] = tail(ST / "kr_s16_daily.log", 20)
    rec["vcp_log"] = tail(ST / "kr_vcp_daily.log", 20)
    rec["s16_db"] = db_peek(ST / "kr_s16_data.db")
    rec["vcp_db"] = db_peek(ST / "kr_vcp_data.db")
    rec["s16_ledger"] = ledger_peek(ST / "forward_trades_kr_s16.json")
    rec["vcp_ledger"] = ledger_peek(ST / "forward_trades_kr_vcp.json")
    with open(LOG, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
    if time.time() >= end:
        break
    time.sleep(interval)
print(json.dumps({"written": str(LOG), "samples_until": datetime.now(KST).isoformat(timespec="seconds")},
                 ensure_ascii=False))
