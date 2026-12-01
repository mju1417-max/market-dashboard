import bisect, json, os, sys
import numpy as np, pandas as pd
sys.path.insert(0,'<WORKSPACE>/research/.p90_early')
from p90_sim import take_daily, stats, capture
OUT='<WORKSPACE>/research/.p90_early'
P89='<WORKSPACE>/research/.p89_p1'
pool=pd.read_pickle(os.path.join(OUT,'pool.pkl')).reset_index(drop=True)
ev=pd.read_pickle(os.path.join(P89,'events.pkl'))
td=pd.read_pickle(os.path.join(P89,'trades.pkl'))
g3=td[td.book=='GEN3'].copy()
W0,W1='2026-11-20','2026-11-27'
ev['day']=pd.to_datetime(ev.onset_ep+9*3600,unit='s').dt.strftime('%Y-%m-%d')
evw=ev[(ev.day>=W0)&(ev.day<W1)].reset_index(drop=True)
def caps(entries,events,key='cap_ep'):
    by={}
    for s,t in zip(entries.symbol,entries[key]): by.setdefault(s,[]).append(int(t))
    out={}
    for r in events.itertuples(index=False):
        hit=[t for t in by.get(r.symbol,[]) if r.onset_ep-3600<=t<=r.onset_ep+300]
        out[(r.symbol,r.onset_ep)]=hit
    return out
# GEN3 arm
g3w=g3[g3.day_kst.notna()].copy(); g3w['day']=g3w['day_kst']
g3w['cap_ep']=g3w['entry_ts_epoch'].astype('int64')
g3a=take_daily(g3w.rename(columns={'pnl_pct':'pnl'}),rank_col='decision_epoch',ascending=True)
print('GEN3 arm n',len(g3a), stats(g3a.pnl)['mean_pct'], 'days',g3a.day_kst.nunique())
cg=caps(g3a,evw)
print('window events',len(evw),'captured GEN3 in window',sum(1 for v in cg.values() if v))
# R1 arm
pool['cap_ep']=pool['entry_ep']
elig=pool[(pool.rs15<=-0.5)&(pool.turn_ratio>=0.8)&(pool.tv60>=3e8)]
r1=take_daily(elig,'ep',ascending=True)
r1w=r1[r1.day>=W0]
print('R1 arm n',len(r1),len(r1w), stats(r1w.pnl)['mean_pct'])
cr=caps(r1,evw)
print('captured R1 in window',sum(1 for v in cr.values() if v))
# candidate existence in window (pool any, elig any)
idx={}
for s,t,i in zip(pool.symbol,pool.ep,pool.index): idx.setdefault(s,[]).append((int(t),i))
for v in idx.values(): v.sort()
elig_mask=((pool.rs15<=-0.5)&(pool.turn_ratio>=0.8)&(pool.tv60>=3e8)).to_numpy()
cnt={'no_pool':0,'pool_not_elig':0,'elig':0}
for r in evw.itertuples(index=False):
    v=idx.get(r.symbol,[])
    ts=[x[0] for x in v]; j=bisect.bisect_right(ts,r.onset_ep)-1
    cand=[]
    k=j
    while k>=0 and ts[k]>=r.onset_ep-3600:
        cand.append(v[k][1]); k-=1
    if not cand: cnt['no_pool']+=1
    elif not any(elig_mask[i] for i in cand): cnt['pool_not_elig']+=1
    else: cnt['elig']+=1
print(cnt)
