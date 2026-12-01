import json, os, sqlite3, time
W="<WORKSPACE>/research/.p85_track_a/kr_cut"
FULL="<WORKSPACE>/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/archive/kr_1m_full_20261110_20261123.db"
s=json.load(open(f"{W}/state.json")); sn=s["snapshot"]["path"]; lv=f"{W}/live_new.db"; hi=f"{W}/hist_new.db"
cut=s["plan"]["cutoff_kst_epoch"]; ddl=s["snapshot"]["ddl"]
for ext in ("","-journal","-wal","-shm"):
    if os.path.exists(hi+ext): os.remove(hi+ext)
src=sqlite3.connect(f"file:{sn}?mode=ro",uri=True,timeout=120); src.execute("pragma cache_size=-200000")
live=sqlite3.connect(f"file:{lv}?mode=ro",uri=True,timeout=120)
livekeys=set(live.execute("select symbol||'|'||ts_utc from candles_1m where ts_utc<?",(cut,)))
print("live keys before cutoff", len(livekeys), flush=True)
out=sqlite3.connect(hi); out.execute("pragma journal_mode=OFF"); out.execute("pragma synchronous=OFF"); out.execute("pragma cache_size=-200000")
for d in ddl: out.execute(d)
t0=time.time(); n=0; buf=[]
cur=src.execute("select symbol,ts_utc,ts_kst,open,high,low,close,volume from candles_1m where ts_utc<?",(cut,))
for row in cur:
    if f"{row[0]}|{row[1]}" in livekeys: continue
    buf.append(row); n+=1
    if len(buf)>=50000:
        out.executemany("insert into candles_1m values(?,?,?,?,?,?,?,?)",buf); buf=[]
if buf: out.executemany("insert into candles_1m values(?,?,?,?,?,?,?,?)",buf)
print("candles",n,round(time.time()-t0,1),"s",flush=True)
t0=time.time()
arc=sqlite3.connect(f"file:{FULL}?mode=ro",uri=True,timeout=120)
rows=arc.execute("select symbol,bar_ts,received_at from bar_receipts where bar_ts>=? and bar_ts<?",(int(time.mktime(time.strptime('2026-11-18','%Y-%m-%d')))-32400, cut)).fetchall()
print("archive receipts in range",len(rows),round(time.time()-t0,1),flush=True)
t0=time.time(); out.executemany("insert or replace into bar_receipts values(?,?,?)",rows)
print("receipts inserted",round(time.time()-t0,1),flush=True)
out.commit()
print("quick",out.execute("pragma quick_check").fetchone()[0],flush=True)
info={"path":hi,"rows":out.execute("select count(*) from candles_1m").fetchone()[0],
 "symbols":out.execute("select count(distinct symbol) from candles_1m").fetchone()[0],
 "receipts":out.execute("select count(*) from bar_receipts").fetchone()[0],
 "bytes":os.path.getsize(hi),"mib":round(os.path.getsize(hi)/1048576,2),
 "min_kst":out.execute("select min(ts_kst) from candles_1m").fetchone()[0],
 "max_kst":out.execute("select max(ts_kst) from candles_1m").fetchone()[0],
 "quick_check":out.execute("pragma quick_check").fetchone()[0]}
out.close(); s["hist_new"]=info; json.dump(s,open(f"{W}/state.json","w"),ensure_ascii=False,indent=1)
print(json.dumps(info,ensure_ascii=False))
