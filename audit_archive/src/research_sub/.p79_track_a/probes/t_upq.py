import sys, time, sqlite3, json
sys.path.insert(0, "<WORKSPACE>/research/.p78_work")
import numpy as np, p78_common as C

db = C.MARKETS["UP"]["db"]
con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
con.execute("PRAGMA query_only=ON")
syms = [r[0] for r in con.execute("SELECT market FROM fetch_log")]
print("syms", len(syms))
for label, q, args_fn in [
    ("LIMIT 520", "SELECT ts_utc,open,high,low,close,volume FROM candles_1m WHERE market=? ORDER BY ts_utc DESC LIMIT 520", lambda s: (s,)),
    ("LIMIT 1700", "SELECT ts_utc,open,high,low,close,volume FROM candles_1m WHERE market=? ORDER BY ts_utc DESC LIMIT 1700", lambda s: (s,)),
    ("RANGE day-520", "SELECT ts_utc,open,high,low,close,volume FROM candles_1m WHERE market=? AND ts_utc>=? ORDER BY ts_utc", None),
    ("DAY agg", "SELECT MAX(high),MIN(low) FROM candles_1m WHERE market=? AND ts_utc>=?", None),
]:
    t = time.time(); n = 0
    for s in syms[:20]:
        if args_fn is not None:
            rows = con.execute(q, args_fn(s)).fetchall()
        elif label.startswith("RANGE"):
            rows = con.execute(q, (s, "2026-11-23 03:00:00")).fetchall()
        else:
            rows = con.execute(q, (s, "2026-11-23 00:00:00")).fetchall()
        n += len(rows)
    d = time.time() - t
    print(f"{label:14s} rows={n:7d} {d:.2f}s for 20 -> {d/20*1000:.1f}ms/sym")
con.close()
