import sys, json, sqlite3, numpy as np
sys.path.insert(0,"<WORKSPACE>/research")
import auto_researcher as AR, online_evaluator as OE
UP=str(AR.MARKETS["UP"]["db"])
def seg_stats(lo, hi, maxgap=90):
    a=sqlite3.connect("file:%s?mode=ro"%UP,uri=True)
    by={}
    for m,ts in a.execute("select market,ts_utc from candles_1m where ts_utc>=? and ts_utc<? order by market,ts_utc",
                          (AR.fmt_ts("UP",lo),AR.fmt_ts("UP",hi))):
        ep=int(AR._dt.datetime.strptime(ts,"%Y-%m-%dT%H:%M:%S").replace(tzinfo=AR._dt.timezone.utc).timestamp())
        by.setdefault(m,[]).append(ep)
    a.close()
    out={}
    for m,v in by.items():
        arr=np.asarray(v,dtype=np.int64); best=0; Ls=None
        for s0,e0 in OE.segments(arr,maxgap):
            if e0-s0>best: best=e0-s0; Ls=(s0,e0)
        out[m]=best
    return out
KST=AR._dt.timezone(AR._dt.timedelta(hours=9))
def ts(y,mo,d): return int(AR._dt.datetime(y,mo,d,tzinfo=KST).timestamp())
res={}
for name,lo,hi in [("dev_1116_1117",ts(2026,11,16),ts(2026,11,18)),
                   ("last48h_1118_1119",ts(2026,11,18),ts(2026,11,20)),
                   ("last24h_1119",ts(2026,11,19),ts(2026,11,20))]:
    r=seg_stats(lo,hi)
    n=len(r); ge=[m for m,v in r.items() if v>=122]
    mins=(hi-lo)//60
    res[name]=dict(markets=n,minutes=mins,ge122=len(ge),ge122_pct=round(100*len(ge)/max(n,1),1),
                   ge122_symbols=sorted(ge), median_max=float(np.median(list(r.values()))))
    print(name, res[name]["markets"], res[name]["ge122"], res[name]["ge122_pct"])
json.dump(res,open("<WORKSPACE>/research/.bk18/continuity_windows.json","w"),ensure_ascii=False,indent=1)
