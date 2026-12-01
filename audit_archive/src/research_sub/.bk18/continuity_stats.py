import sys, json, sqlite3, numpy as np
from collections import Counter
sys.path.insert(0,"<WORKSPACE>/research")
import auto_researcher as AR, online_evaluator as OE
UP=AR.MARKETS["UP"]["db"]
lo=int(AR.day_start_ts("UP",20773)); hi=int(AR.day_start_ts("UP",20775))
def load():
    c=sqlite3.connect("file:%s?mode=ro"%UP,uri=True)
    by={}
    for m,ts in c.execute("select market, ts_utc from candles_1m where ts_utc>=? and ts_utc<? order by market,ts_utc",
                          (AR.fmt_ts("UP",lo), AR.fmt_ts("UP",hi))):
        ep=int(AR._dt.datetime.strptime(ts,"%Y-%m-%dT%H:%M:%S").replace(tzinfo=AR._dt.timezone.utc).timestamp())
        by.setdefault(m,[]).append(ep)
    c.close(); return by
def max_run(ts):
    best=cur=0; prev=None
    for t in ts:
        cur = cur+1 if (prev is not None and t-prev==60) else 1
        best=max(best,cur); prev=t
    return best
def max_seg(ts):
    """OE.segments(간격<=90s) 기준 최장 연속 길이"""
    a=np.asarray(ts,dtype=np.int64); best=0
    for s0,e0 in OE.segments(a): best=max(best,e0-s0)
    return best
def labelable(ts):
    a=np.asarray(ts,dtype=np.int64)
    for s0,e0 in OE.segments(a):
        Ls=e0-s0
        if Ls<122: continue
        f=max(60,int(np.searchsorted(a[s0:e0],lo,"left")))
        l=min(Ls-61,int(np.searchsorted(a[s0:e0],hi,"right"))-1)
        if l>=f: return True
    return False
by=load()
print("markets",len(by),"candles",sum(len(v) for v in by.values()))
mr=[max_run(by[m]) for m in by]; ms=[max_seg(by[m]) for m in by]
lab=sum(1 for m in by if labelable(by[m]))
b=Counter("0" if v==0 else "1~59" if v<60 else "60~121" if v<122 else "122~299" if v<300 else "300+" for v in mr)
print("max60 run median",int(np.median(mr)),"buckets",dict(b))
print("max_seg(<=90s) median",int(np.median(ms)),">=122:",sum(1 for v in ms if v>=122))
print("labelable(122) 종목수:",lab)
# per-symbol detail
det=[dict(market=m,bars=len(by[m]),max_run60=max_run(by[m]),max_seg=max_seg(by[m]),labelable=labelable(by[m])) for m in sorted(by)]
det.sort(key=lambda d:-d["max_run60"])
json.dump(dict(window=dict(lo=AR.fmt_ts("UP",lo),hi=AR.fmt_ts("UP",hi)),
               markets=len(by),candles=sum(len(v) for v in by.values()),
               max60_buckets=dict(b),max60_median=int(np.median(mr)),
               maxseg_median=int(np.median(ms)),maxseg_ge122=sum(1 for v in ms if v>=122),
               labelable122=lab, per_symbol=det),
          open("<WORKSPACE>/research/.bk18/continuity_after_backfill.json","w"),ensure_ascii=False,indent=1)
