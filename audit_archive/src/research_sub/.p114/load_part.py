#!/usr/bin/env python3
"""P114 — 단일 DB 파트 로드: python3 load_part.py <tag> <dbpath> <symmap_json>"""
import sqlite3, numpy as np, os, sys, time, json
tag, path, mp = sys.argv[1], sys.argv[2], sys.argv[3]
symmap=json.load(open(mp)) if os.path.exists(mp) else {}
t0=time.time()
con=sqlite3.connect(f"file:{path}?mode=ro",uri=True); con.execute("pragma temp_store=MEMORY")
n=con.execute("select count(*) from candles_1m").fetchone()[0]
print("rows",n,flush=True)
sym=np.empty(n,np.int32); ts=np.empty(n,np.int64)
o=np.empty(n,np.float32); h=np.empty(n,np.float32); l=np.empty(n,np.float32)
c=np.empty(n,np.float32); v=np.empty(n,np.float32)
cur=con.execute("select symbol,ts_utc,open,high,low,close,volume from candles_1m")
k=0
while True:
    rows=cur.fetchmany(50000)
    if not rows: break
    m=len(rows)
    for j,(s,t,oo,hh,ll,cc,vv) in enumerate(rows):
        i=symmap.get(s)
        if i is None:
            i=len(symmap); symmap[s]=i
        sym[k+j]=i; ts[k+j]=t; o[k+j]=oo; h[k+j]=hh; l[k+j]=ll; c[k+j]=cc; v[k+j]=vv
    k+=m
    if k%500000<50000: print("  ",k,round(time.time()-t0,1),flush=True)
con.close()
key=sym.astype(np.int64)*2_000_000_000+ts
_,keep=np.unique(key[::-1],return_index=True); keep=np.sort(n-1-keep)
sym,ts,o,h,l,c,v=sym[keep],ts[keep],o[keep],h[keep],l[keep],c[keep],v[keep]
del key,keep
order=np.lexsort((ts,sym)); 
for nm,a in [("sym",sym[order]),("ts",ts[order]),("o",o[order]),("h",h[order]),("l",l[order]),("c",c[order]),("v",v[order])]:
    np.save(f"<WORKSPACE>/research/.p114/{tag}_{nm}.npy",a)
json.dump(symmap,open(mp,"w"))
print(tag,"saved",len(sym),"symbols_total",len(symmap),round(time.time()-t0,1),flush=True)
