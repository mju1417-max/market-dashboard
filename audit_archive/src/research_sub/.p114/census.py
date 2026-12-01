import sqlite3, numpy as np, collections, json, sys

DBS={
 "KR":["scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db"],
 "US":["scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db"],
}
def load(path):
    con=sqlite3.connect(f"file:{path}?mode=ro",uri=True)
    con.execute("pragma temp_store=MEMORY")
    rows=con.execute("select symbol,ts_utc,open,high,low,close,volume from candles_1m order by symbol,ts_utc").fetchall()
    con.close()
    return rows

for mkt,paths in DBS.items():
    rows=load(paths[0])
    print("==",mkt,len(rows))
    syms=[r[0] for r in rows]; ts=np.array([r[1] for r in rows],dtype=np.int64)
    # boundaries per symbol
    change=np.r_[True,np.array(syms[1:])!=np.array(syms[:-1])]
    idx=np.where(change)[0]; idx=np.r_[idx,len(syms)]
    dts_all=[]
    n1=0; n_tot=0
    for a,b in zip(idx[:-1],idx[1:]):
        d=np.diff(ts[a:b])//60
        dts_all.append(d)
        n_tot+=len(d); n1+=int((d==1).sum())
    dts=np.concatenate(dts_all)
    print("consecutive-pair fraction(dt==1min):",round(n1/n_tot,4),"pairs",n_tot)
    vals,cnts=np.unique(np.clip(dts,0,30),return_counts=True)
    print("dt(min) hist:",dict(zip(vals.tolist(),cnts.tolist())) if False else [(int(v),int(c)) for v,c in zip(vals,cnts)][:12])
    # per-symbol median dt
    med=[]
    for a,b in zip(idx[:-1],idx[1:]):
        if b-a>10: med.append(np.median(np.diff(ts[a:b])//60))
    print("per-symbol median dt: median",np.median(med),"p10",np.percentile(med,10),"p90",np.percentile(med,90))
    # segment lengths of dt==1
    seg=[]; cur=1
    for d in dts:
        if d==1: cur+=1
        else: seg.append(cur); cur=1
    seg.append(cur)
    seg=np.array(seg)
    print("segments(dt==1) n",len(seg),">=61",int((seg>=61).sum()),">=121",int((seg>=121).sum()),"max",int(seg.max()))
