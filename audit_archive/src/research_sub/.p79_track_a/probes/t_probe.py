import sys, time, os
sys.path.insert(0, "<WORKSPACE>/research/.p78_work")
import numpy as np, p78_common as C
for m, mode in (("UP", "full"), ("KR", "full"), ("US", "regular")):
    t0 = time.time(); cfg = C.MARKETS[m]; con = C.ro(cfg["db"])
    syms = [r[0] for r in con.execute(f"SELECT DISTINCT {cfg['key']} FROM candles_1m")]
    t1 = time.time()
    lasts = {}
    for r in con.execute(f"SELECT {cfg['key']}, MAX(ts_utc) FROM candles_1m GROUP BY {cfg['key']}"):
        lasts[r[0]] = r[1]
    t2 = time.time()
    n = 0; t3 = time.time()
    for s in syms[:400]:
        rows = con.execute(f"SELECT ts_utc,open,high,low,close,volume FROM candles_1m WHERE {cfg['key']}=? ORDER BY ts_utc DESC LIMIT 520", (s,)).fetchall()
        n += len(rows)
    t4 = time.time()
    con.close()
    print(m, "syms", len(syms), "list %.2fs" % (t1 - t0), "maxscan %.2fs" % (t2 - t1),
          "| 400sym fetch %d rows %.2fs -> est all %.1fs" % (n, t4 - t3, (t4 - t3) / 400 * len(syms)))
