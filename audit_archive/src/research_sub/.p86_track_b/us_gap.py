import sqlite3, datetime, json
KST=datetime.timezone(datetime.timedelta(hours=9))
def k(t): return datetime.datetime.fromtimestamp(t,KST).strftime('%Y-%m-%d %H:%M')
def e(y,mo,d,h,mi): return int(datetime.datetime(y,mo,d,h,mi,tzinfo=KST).timestamp())
con=sqlite3.connect("file:live_snap.db?mode=ro",uri=True,timeout=180)
c=con.cursor()
S={'pre':(e(2026,11,25,18,0),e(2026,11,25,23,30)),
   'reg':(e(2026,11,25,23,30),e(2026,11,26,6,0)),
   'aft':(e(2026,11,26,6,0),e(2026,11,26,10,0))}
out={}
for name,(a,b) in S.items():
    n,sym,nmin=c.execute("select count(*),count(distinct symbol),count(distinct ts_utc) from candles_1m where ts_utc>=? and ts_utc<?",(a,b)).fetchone()
    exp=(b-a)//60
    rt=c.execute("""select count(*) from candles_1m x join bar_receipts r on r.symbol=x.symbol and r.bar_ts=x.ts_utc
                    where x.ts_utc>=? and x.ts_utc<? and r.received_at - (x.ts_utc+60) <= 180""",(a,b)).fetchone()[0]
    back=c.execute("""select count(*) from candles_1m x join bar_receipts r on r.symbol=x.symbol and r.bar_ts=x.ts_utc
                    where x.ts_utc>=? and x.ts_utc<? and r.received_at - (x.ts_utc+60) > 180""",(a,b)).fetchone()[0]
    norec=c.execute("""select count(*) from candles_1m x where x.ts_utc>=? and x.ts_utc<? and not exists
                    (select 1 from bar_receipts r where r.symbol=x.symbol and r.bar_ts=x.ts_utc)""",(a,b)).fetchone()[0]
    out[name]=dict(bars=n,symbols=sym,minutes_present=nmin,minutes_expected=exp,realtime=rt,backfilled=back,no_receipt=norec)
    print(name,out[name])
# minutes with zero bars in reg session
present=set(r[0] for r in c.execute("select distinct ts_utc from candles_1m where ts_utc>=? and ts_utc<?",S['reg']))
miss=[t for t in range(S['reg'][0],S['reg'][1],60) if t not in present]
print('reg missing minutes',len(miss), [k(t) for t in miss[:5]], [k(t) for t in miss[-5:]])
present_pre=set(r[0] for r in c.execute("select distinct ts_utc from candles_1m where ts_utc>=? and ts_utc<?",S['pre']))
missp=[t for t in range(S['pre'][0],S['pre'][1],60) if t not in present_pre]
print('pre missing minutes',len(missp),[k(t) for t in missp[:5]])
present_aft=set(r[0] for r in c.execute("select distinct ts_utc from candles_1m where ts_utc>=? and ts_utc<?",S['aft']))
missa=[t for t in range(S['aft'][0],S['aft'][1],60) if t not in present_aft]
print('aft missing minutes',len(missa),[k(t) for t in missa[:5]])
json.dump({k2:v for k2,v in out.items()}|{'reg_missing_minutes':len(miss),'pre_missing_minutes':len(missp),'aft_missing_minutes':len(missa)},open('us_gap.json','w'),ensure_ascii=False,indent=1)
