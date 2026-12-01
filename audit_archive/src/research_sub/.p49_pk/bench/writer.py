
import sqlite3, time, datetime as dt, sys, random
db = sys.argv[1]; seconds = float(sys.argv[2]); period = float(sys.argv[3])
c = sqlite3.connect(db, timeout=5)
c.execute("pragma journal_mode=wal")
t_end = time.time() + seconds
n = 0; busy = 0
markets = [r[0] for r in c.execute("select distinct market from candles_1m limit 40")]
while time.time() < t_end:
    try:
        m = random.choice(markets)
        t = int(time.time() // 60 * 60) - 86400 - 60*random.randint(0, 5)
        ts = dt.datetime.fromtimestamp(t, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
        c.execute("insert or replace into candles_1m(market,ts_utc,ts_kst,open,high,low,close,volume,trade_price)"
                  " values(?,?,?,?,?,?,?,?,?)", (m, ts, ts, 1, 2, 0.5, 1.5, 10, 1.5))
        c.execute("insert or replace into bar_receipts(market,bar_ts,received_at) values(?,?,?)",
                  (m, t, int(time.time())))
        c.commit(); n += 1
    except sqlite3.OperationalError as e:
        busy += 1
    time.sleep(period)
print("writes=%d busy=%d" % (n, busy))
