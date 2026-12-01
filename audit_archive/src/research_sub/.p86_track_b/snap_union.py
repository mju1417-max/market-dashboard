import sqlite3, datetime, json, os, time
KST=datetime.timezone(datetime.timedelta(hours=9))
SA="<WORKSPACE>/scheduled-actions/🇺🇸-미국주식-패턴-분석/state"
LIVE=SA+"/us_1m.db"
SNAP="<WORKSPACE>/research/.p86_track_b/live_snap.db"
t0=time.time()
if not os.path.exists(SNAP):
    src=sqlite3.connect("file:%s?mode=ro"%LIVE,uri=True,timeout=120)
    dst=sqlite3.connect(SNAP)
    src.backup(dst)
    dst.close(); src.close()
print('snapshot',os.path.getsize(SNAP),'bytes',round(time.time()-t0,1),'s')
con=sqlite3.connect("file:%s?mode=ro"%SNAP,uri=True,timeout=120)
con.execute("pragma temp_store=memory"); con.execute("pragma cache_size=-200000")
c=con.cursor()
live_n,lmin,lmax=c.execute("select count(*),min(ts_utc),max(ts_utc) from candles_1m").fetchone()
print('LIVE rows',live_n,'min',datetime.datetime.fromtimestamp(lmin,KST),'max',datetime.datetime.fromtimestamp(lmax,KST))
print('live symbols',c.execute("select count(distinct symbol) from candles_1m").fetchone()[0])
print('receipts',c.execute("select count(*),min(received_at),max(received_at) from bar_receipts").fetchone())
CUT=1795568340  # 2026-11-25 09:59 KST live max at cutover
print('rows > cutover max ts:',c.execute("select count(*) from candles_1m where ts_utc>?",(CUT,)).fetchone()[0])
parts=["us_1m_hist_pre20261116_20261124T150733.db","us_1m_hist_pre20261119_20261124T145053.db","us_1m_hist_pre20261120_20261125T103246.db"]
arch=0; ov=0; per=[]
for p in parts:
    con.execute("attach database ? as h",("file:%s/archive/%s?mode=ro"%(SA,p),))
    n,mn,mx=con.execute("select count(*),min(ts_utc),max(ts_utc) from h.candles_1m").fetchone()
    dup=con.execute("select count(*) from h.candles_1m x where exists(select 1 from main.candles_1m m where m.symbol=x.symbol and m.ts_utc=x.ts_utc)").fetchone()[0]
    arch+=n; ov+=dup
    per.append(dict(name=p,bars=n,overlap=dup,from_kst=str(datetime.datetime.fromtimestamp(mn,KST)),to_kst=str(datetime.datetime.fromtimestamp(mx,KST))))
    print('PART',p,n,'overlap',dup,round(time.time()-t0,1))
    con.execute("detach database h")
print('ARCHIVE',arch,'OVERLAP',ov)
print('UNIFIED=live+archive-overlap',live_n+arch-ov)
json.dump(dict(live_rows=live_n,live_min=int(lmin),live_max=int(lmax),archive_rows=arch,overlap_rows=ov,
   unified=live_n+arch-ov,parts=per,cutover_max_ts=CUT,rows_after_cutover=int(c.execute("select count(*) from candles_1m where ts_utc>?",(CUT,)).fetchone()[0]),
   snap_bytes=os.path.getsize(SNAP), snap_mtime=datetime.datetime.fromtimestamp(os.path.getmtime(SNAP),KST).isoformat(),
   computed_at=datetime.datetime.now(KST).isoformat()),open('union_snap.json','w'),ensure_ascii=False,indent=1)
print('done',round(time.time()-t0,1))
