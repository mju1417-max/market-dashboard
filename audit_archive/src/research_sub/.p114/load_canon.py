#!/usr/bin/env python3
"""P114 — KR/US 누적 1분봉 정본 로더 (mode=ro). DB별 npy 저장 후 병합. 메모리 절약형."""
import sqlite3, numpy as np, os, time

KR_DBS=["scheduled-actions/🇰🇷-한국주식-패턴-분석/state/archive/kr_1m_full_20261110_20261123.db",
        "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/archive/kr_1m_precutover_20261127T154207.db",
        "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db"]
US_DBS=["scheduled-actions/🇺🇸-미국주식-패턴-분석/state/archive/us_1m_full_20261109_20261124.db",
        "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/archive/us_1m_precutover_20261126T103000.db",
        "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db"]

def read_db(path, symmap, tmpdir, tag):
    t0=time.time()
    con=sqlite3.connect(f"file:{path}?mode=ro",uri=True)
    con.execute("pragma temp_store=MEMORY")
    n=con.execute("select count(*) from candles_1m").fetchone()[0]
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
        if k%600000<50000: print("   ",tag,k,round(time.time()-t0,1),flush=True)
    con.close()
    assert k==n
    key=sym.astype(np.int64)*2_000_000_000+ts
    _,keep=np.unique(key[::-1],return_index=True); keep=np.sort(n-1-keep)
    sym,ts,o,h,l,c,v=sym[keep],ts[keep],o[keep],h[keep],l[keep],c[keep],v[keep]
    del key,keep
    order=np.lexsort((ts,sym)); sym,ts,o,h,l,c,v=sym[order],ts[order],o[order],h[order],l[order],c[order],v[order]
    del order
    base=os.path.join(tmpdir,tag)
    for nm,a in [("sym",sym),("ts",ts),("o",o),("h",h),("l",l),("c",c),("v",v)]:
        np.save(base+"_"+nm+".npy",a)
    print("  db done",os.path.basename(path),len(sym),round(time.time()-t0,1),flush=True)
    return base

def build(mkt,dbs,out):
    tmp="<WORKSPACE>/research/.p114"; symmap={}; bases=[]
    for k,p in enumerate(dbs):
        print("read",os.path.basename(p),flush=True)
        bases.append(read_db(p,symmap,tmp,f"{mkt}_part{k}"))
    arrs={}
    for nm in ["sym","ts","o","h","l","c","v"]:
        arrs[nm]=np.concatenate([np.load(b+"_"+nm+".npy",mmap_mode="r") for b in bases])
    sym,ts,o,h,l,c,v=arrs["sym"],arrs["ts"],arrs["o"],arrs["h"],arrs["l"],arrs["c"],arrs["v"]
    n=len(sym)
    key=sym.astype(np.int64)*2_000_000_000+ts
    _,keep=np.unique(key,return_index=True); del key
    keep=np.sort(keep); print("dup removed",n-len(keep),"of",n,flush=True)
    sym,ts,o,h,l,c,v=sym[keep],ts[keep],o[keep],h[keep],l[keep],c[keep],v[keep]
    order=np.lexsort((ts,sym)); sym,ts,o,h,l,c,v=sym[order],ts[order],o[order],h[order],l[order],c[order],v[order]
    del arrs,keep,order
    names=np.empty(len(symmap),dtype="U20")
    for s,i in symmap.items(): names[i]=s
    for nm,a in [("sym",sym),("ts",ts),("o",o),("h",h),("l",l),("c",c),("v",v),("names",names)]:
        np.save(out+"_"+nm+".npy",a)
    for b in bases:
        for nm in ["sym","ts","o","h","l","c","v"]:
            try: os.remove(b+"_"+nm+".npy")
            except: pass
    print(mkt,"TOTAL rows",len(sym),"symbols",len(symmap),flush=True)

if __name__=="__main__":
    build("KR",KR_DBS,"<WORKSPACE>/research/.p114/kr")
    build("US",US_DBS,"<WORKSPACE>/research/.p114/us")
