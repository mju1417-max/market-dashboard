import sqlite3, datetime, json
KST=datetime.timezone(datetime.timedelta(hours=9))
def k(t): return datetime.datetime.fromtimestamp(t,KST).strftime('%Y-%m-%d %H:%M')
def e(y,mo,d,h,mi): return int(datetime.datetime(y,mo,d,h,mi,tzinfo=KST).timestamp())
NOW=e(2026,11,26,7,33)
con=sqlite3.connect("file:live_snap.db?mode=ro",uri=True,timeout=180)
c=con.cursor()
PRE=(e(2026,11,25,18,0),e(2026,11,25,23,30)); REG=(e(2026,11,25,23,30),e(2026,11,26,6,0)); AFT=(e(2026,11,26,6,0),NOW)
print('AFT expected minutes', (NOW-AFT[0])//60)
for nm,(a,b) in [('pre',PRE),('reg',REG),('aft',AFT)]:
    rows=c.execute("""select symbol,count(*),min(ts_utc),max(ts_utc) from candles_1m
                      where ts_utc>=? and ts_utc<? group by symbol""",(a,b)).fetchall()
    exp=(b-a)//60
    full=sum(1 for r in rows if r[1]>=exp*0.99)
    half=sum(1 for r in rows if r[1]<exp*0.5)
    print(nm,'symbols',len(rows),'expected_min',exp,'full(>=99%)',full,'below50%',half,'median_bars',sorted(r[1] for r in rows)[len(rows)//2])
    if nm=='reg':
        from collections import Counter
        hist=Counter()
        for r in rows:
            p=r[1]/exp
            hist[round(p*10)/10]+=1
        print('  coverage histogram',sorted(hist.items()))
    # per-symbol: how many have a gap that starts before 04:00 and ends after?
# symbols active on 11-24 regular but with zero bars on 11-25 regular
act24=set(r[0] for r in c.execute("select distinct symbol from candles_1m where ts_utc>=? and ts_utc<?",(e(2026,11,24,23,30),e(2026,11,25,6,0))))
act25=set(r[0] for r in c.execute("select distinct symbol from candles_1m where ts_utc>=? and ts_utc<?",REG))
print('active 11-24 reg',len(act24),'active 11-25 reg',len(act25),'missing on 11-25',len(act24-act25))
print('sample missing',sorted(act24-act25)[:20])
# last bar before 04:01 and first after, for symbols that were behind
