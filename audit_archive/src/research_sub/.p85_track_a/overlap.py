import sqlite3, os, time
A="<WORKSPACE>/scheduled-actions/🇰🇷-한국주식-패턴-분석/state"
c=sqlite3.connect(f"file:{A}/kr_1m.db?mode=ro",uri=True,timeout=120)
c.execute("pragma cache_size=-200000")
c.execute("attach database ? as h",(f"file:{A}/archive/kr_1m_full_20261110_20261123.db?mode=ro",))
t0=time.time()
q1="""select count(*) from main.candles_1m m where m.ts_utc < strftime('%s','2026-11-20 00:00:00')"""
print('live rows before 11-20 KST:', c.execute(q1).fetchone()[0])
miss=c.execute("""select count(*) from main.candles_1m m
  where m.ts_utc < strftime('%s','2026-11-20 00:00:00')
    and not exists(select 1 from h.candles_1m x where x.symbol=m.symbol and x.ts_utc=m.ts_utc)""").fetchone()[0]
print('of which NOT in full archive:', miss, round(time.time()-t0,1),'s')
# value mismatch check on shared keys
mism=c.execute("""select count(*) from main.candles_1m m join h.candles_1m x on x.symbol=m.symbol and x.ts_utc=m.ts_utc
  where m.ts_utc < strftime('%s','2026-11-20 00:00:00')
    and (abs(m.open-x.open)>1e-9 or abs(m.high-x.high)>1e-9 or abs(m.low-x.low)>1e-9 or abs(m.close-x.close)>1e-9 or abs(m.volume-x.volume)>1e-6)""").fetchone()[0]
print('value mismatches on shared keys:', mism, round(time.time()-t0,1),'s')
# receipts coverage in archive for those days
print('live receipts before 11-20:', c.execute("select count(*) from bar_receipts where bar_ts < strftime('%s','2026-11-20 00:00:00')").fetchone()[0])
missr=c.execute("""select count(*) from main.bar_receipts r where r.bar_ts < strftime('%s','2026-11-20 00:00:00')
  and not exists(select 1 from h.bar_receipts x where x.symbol=r.symbol and x.bar_ts=r.bar_ts)""").fetchone()[0]
print('live receipts before 11-20 NOT in archive:', missr, round(time.time()-t0,1),'s')
