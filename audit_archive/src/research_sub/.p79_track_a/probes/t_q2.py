import sys, time, sqlite3
sys.path.insert(0, "<WORKSPACE>/research/.p78_work")
import p78_common as C
from datetime import datetime, timezone

def run(m, since_h, nsym=30):
    cfg = C.MARKETS[m]
    con = sqlite3.connect(f"file:{cfg['db']}?mode=ro", uri=True)
    con.execute("PRAGMA query_only=ON")
    syms = [r[0] for r in con.execute(f"SELECT {cfg['key']} FROM fetch_log")][:nsym]
    since = int(time.time()) - int(since_h * 3600)
    if cfg["ts_kind"] == "text":
        s = datetime.fromtimestamp(since, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    else:
        s = since
    t = time.time(); n = 0
    for sym in syms:
        rows = con.execute(f"SELECT ts_utc,open,high,low,close,volume FROM candles_1m WHERE {cfg['key']}=? AND ts_utc>=? ORDER BY ts_utc", (sym, s)).fetchall()
        n += len(rows)
    d = time.time() - t
    print(f"{m} since={since_h}h syms={len(syms)} rows={n} {d:.2f}s -> {d/len(syms)*1000:.1f}ms/sym {d/max(n,1)*1e6:.1f}us/row")
    con.close()

for m, h in (("UP", 400/60), ("KR", 26), ("US", 26)):
    run(m, h)
