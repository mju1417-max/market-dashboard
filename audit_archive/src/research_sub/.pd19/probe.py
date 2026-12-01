import sys, time, numpy as np
sys.path.insert(0,"<WORKSPACE>/research/.pd19")
import panel as P

t0=time.time()
mkt=sys.argv[1]
data=P.load_market(mkt)
print(f"{mkt}: {len(data)} symbols, load {time.time()-t0:.1f}s")
tot_bars=sum(len(d['ts']) for d in data.values()); print("bars",tot_bars)

ncand=0; nseg=0; runs=[]; ev=0; cand_by_day={}; ev_by_day={}
for sym,a in data.items():
    ts=a['ts']; c=a['c']; h=a['h']
    n=len(ts)
    for (s,e) in P.segments(ts):
        L=e-s
        if L>=121: ncand += L-120; runs.append(L); nseg+=1
print("segments>=121:",nseg,"candidates:",ncand, "median run",np.median(runs) if runs else 0, "p90",np.percentile(runs,90) if runs else 0)
