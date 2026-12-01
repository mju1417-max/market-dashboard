import sys, time, sqlite3
sys.path.insert(0, "<WORKSPACE>/research/.p78_work")
import p78_common as C
from datetime import datetime, timezone
cfg = C.MARKETS["US"]
con = sqlite3.connect(f"file:{cfg['db']}?mode=ro", uri=True)
con.execute("PRAGMA query_only=ON")
syms = [r[0] for r in con.execute("SELECT symbol FROM fetch_log")][:5]
now = int(time.time())
for s in syms:
    rows = con.execute("SELECT ts_utc, ts_kst, close, volume FROM candles_1m WHERE symbol=? ORDER BY ts_utc LIMIT 3", (s,)).fetchall()
    last = con.execute("SELECT ts_utc, ts_kst, close, volume FROM candles_1m WHERE symbol=? ORDER BY ts_utc DESC LIMIT 3", (s,)).fetchall()
    cnt = con.execute("SELECT COUNT(*) FROM candles_1m WHERE symbol=?", (s,)).fetchone()[0]
    print(s, "n=", cnt, "first", rows[0], "last", last[0], "now-et-min", ((now - 5*3600) // 60 % 1440))
    # per-day counts last 5 days
    days = con.execute("SELECT substr(ts_kst,1,10) d, COUNT(*), MIN(volume), MAX(volume) FROM candles_1m WHERE symbol=? GROUP BY d ORDER BY d DESC LIMIT 5", (s,)).fetchall()
    print("   days", days)
con.close()
