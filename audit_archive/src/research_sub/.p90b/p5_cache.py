#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""8항 — 연구 캐시 갱신 성능 + 동일 cutoff 장부 정합성 (게시물 전수)."""
import json, glob, os, pandas as pd
from datetime import timezone, timedelta, datetime
KST=timezone(timedelta(hours=9))
df=pd.read_pickle('trades.pkl')
rows=[]
for p in glob.glob('posts/*.json'):
    d=json.load(open(p))
    res=d.get('research') or {}; up=(d.get('markets') or {}).get('upbit') or {}; tot=d.get('totals') or {}
    lr=res.get('ledger_read') or {}
    rows.append(dict(commit=os.path.basename(p)[:-5], gen=d.get('generated_at'), cache_gen=res.get('generated_at'),
        closed=up.get('forward_closed'), wins=up.get('forward_wins'), sum_pnl=up.get('forward_sum_pnl_pct'),
        age=tot.get('research_cache_age_sec'), ttl=tot.get('research_cache_ttl_sec'), stale=tot.get('research_cache_stale'),
        ledger_status=lr.get('query_status'), ledger_attempts=lr.get('attempts'), waited_ms=lr.get('waited_ms'),
        snap_ms=lr.get('snapshot_ms'), data_age=lr.get('data_age_sec'),
        consistent=((d.get('research_consistency') or {}).get('forward_closed_equals_tracks'))))
rows=[r for r in rows if r['closed']]
rows.sort(key=lambda r:r['gen'])
def reconstruct(cut):
    ts=pd.Timestamp(cut)
    if ts.tz is None: ts=ts.tz_localize(KST)
    m=df.settled_eff<=ts
    return int(m.sum()), int(df[m].win.sum()), round(float(df[m].pnl_pct.sum()),3)
for r in rows:
    if r['cache_gen']:
        n,w,s=reconstruct(r['cache_gen'])
        r['ledger_closed']=n; r['ledger_wins']=w; r['ledger_sum']=s
        r['d_closed']=r['closed']-n if r['closed'] is not None else None
        r['d_wins']=r['wins']-w if r['wins'] is not None else None
        r['d_sum']=round((r['sum_pnl']-s),3) if r['sum_pnl'] is not None else None
out={'n_posts':len(rows),'window':[rows[0]['gen'],rows[-1]['gen']]}
out['posts']=rows
ages=[r['age'] for r in rows if r['age'] is not None]
out['age']={'n':len(ages),'median':float(pd.Series(ages).median()),'max':max(ages),'min':min(ages),
  'over_900':sum(1 for a in ages if a>900),'over_1200':sum(1 for a in ages if a>1200),
  'stale_true':sum(1 for r in rows if r['stale'] is True),'pct_over_900':round(100*sum(1 for a in ages if a>900)/len(ages),1),
  'pct_over_1200':round(100*sum(1 for a in ages if a>1200)/len(ages),1)}
# refresh intervals
gens=sorted(set(r['cache_gen'] for r in rows if r['cache_gen']))
gts=[pd.Timestamp(g) for g in gens]
iv=[(gts[i+1]-gts[i]).total_seconds() for i in range(len(gts)-1)]
out['refresh']={'n_refreshes':len(gens),'first':gens[0],'last':gens[-1],
  'interval_median':float(pd.Series(iv).median()) if iv else None,'interval_min':min(iv) if iv else None,
  'interval_max':max(iv) if iv else None,'intervals':iv}
# consistency
d=[r['d_closed'] for r in rows if r.get('d_closed') is not None]
out['consistency']={'n_compared':len(d),'n_zero':sum(1 for x in d if x==0),'max_abs':max(abs(x) for x in d) if d else None,
  'n_nonzero':[{'gen':r['gen'],'cache_gen':r['cache_gen'],'post_closed':r['closed'],'ledger':r['ledger_closed'],'d':r['d_closed'],'d_sum':r['d_sum']} for r in rows if r.get('d_closed') not in (None,0)],
  'by_ledger_status':{}}
from collections import defaultdict
agg=defaultdict(lambda:{'n':0,'zero':0,'maxabs':0})
for r in rows:
    if r.get('d_closed') is None: continue
    k=r['ledger_status'] or '?'
    agg[k]['n']+=1; agg[k]['zero']+= (r['d_closed']==0); agg[k]['maxabs']=max(agg[k]['maxabs'],abs(r['d_closed']))
out['consistency']['by_ledger_status']={k:dict(v) for k,v in agg.items()}
json.dump(out,open('p5.json','w'),ensure_ascii=False,indent=1,default=str)
print(json.dumps({k:out[k] for k in ['n_posts','window','age','refresh','consistency']},ensure_ascii=False,indent=1)[:3000])
print('\nlast 8 posts:')
for r in rows[-8:]:
    print(r['gen'][11:19], 'cache',r['cache_gen'][11:19], 'closed',r['closed'],'ledger',r.get('ledger_closed'),'d',r.get('d_closed'),'d_sum',r.get('d_sum'),'age',r['age'],r['ledger_status'])
