import sys, time, os
sys.path.insert(0, "<WORKSPACE>/research/.p78_work")
import numpy as np, p78_common as C
m = sys.argv[1] if len(sys.argv) > 1 else "UP"
mode = {"UP": "full", "KR": "full", "US": "regular"}[m]
t0 = time.time(); cfg = C.MARKETS[m]; con = C.ro(cfg["db"])
syms = [r[0] for r in con.execute(f"SELECT DISTINCT {cfg['key']} FROM candles_1m")]
print(m, "syms", len(syms), "list %.2fs" % (time.time() - t0), flush=True)
t = time.time()
lasts = {}
for r in con.execute(f"SELECT {cfg['key']}, MAX(ts_utc) FROM candles_1m GROUP BY {cfg['key']}"):
    lasts[r[0]] = r[1]
print("maxscan %.2fs" % (time.time() - t), flush=True)
t = time.time(); n = 0
for s in syms[:300]:
    rows = con.execute(f"SELECT ts_utc,open,high,low,close,volume FROM candles_1m WHERE {cfg['key']}=? ORDER BY ts_utc DESC LIMIT 520", (s,)).fetchall()
    n += len(rows)
d = time.time() - t
print("300sym fetch %d rows %.2fs -> est all %.1fs" % (n, d, d / 300 * len(syms)), flush=True)
con.close()
