#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""구간 정의(오늘 한정) + 15/79/39 재현 탐색 + 비용 구조 검증."""
import json, pandas as pd, numpy as np
from datetime import timezone, timedelta
KST=timezone(timedelta(hours=9))
df=pd.read_pickle('trades.pkl')
CAP=pd.Timestamp('2026-11-26 21:30:14',tz=KST)
S2A=pd.Timestamp('2026-11-26 11:10:07',tz=KST)
S3A=pd.Timestamp('2026-11-26 17:50:23',tz=KST)
snap=df[df.settled_eff<=CAP]
today=snap[snap.settled_eff>=pd.Timestamp('2026-11-26 00:00',tz=KST)]
def st(sub):
    s=sub.pnl_pct
    if len(sub)==0: return dict(n=0)
    g=s[s>0]; l=s[s<=0]
    return dict(n=len(sub),wins=int((s>0).sum()),win_rate=round(100*float((s>0).mean()),2),
        sum_pct=round(float(s.sum()),3),mean_pct=round(float(s.mean()),4),median_pct=round(float(s.median()),4),
        pf=round(float(g.sum()/-l.sum()),3) if l.sum()<0 else None,
        payoff=round(float(g.mean()/-l.mean()),3) if len(g) and len(l) else None)
out={}
S1=today[today.settled_eff<S2A]; S2=today[(today.settled_eff>=S2A)&(today.settled_eff<=S3A)]
S3=today[(today.settled_eff>S3A)&(today.num<=1426)]
REST=today[~today.index.isin(S1.index)|~today.index.isin(S2.index)]
out['defs']={'S1':'오늘 00:00~11:10:07 확정','S2':'오늘 11:10:07~17:50:23 확정','S3':'오늘 17:50:23 초과 확정 & ID≤01426(=39건 블록)'}
out['S1']=st(S1); out['S2']=st(S2); out['S3']=st(S3)
out['today_total']=st(today); out['today_after_S3']=st(today[today.settled_eff>S3A])
out['books']={k:{b:st(v[v.book==b]) for b in ['GEN3','ZVOL']} for k,v in [('S1',S1),('S2',S2),('S3',S3),('today',today)]}
# 비용 구조 검증
e=S3.copy()
e['gross']=(e.exit_price.astype(float)/e.entry_price.astype(float)-1)*100
e['rt']=pd.to_numeric(e.roundtrip_cost_pct,errors='coerce')
e['resid']=e.pnl_pct-(e.gross-e.rt)
out['cost_check']={'n':int(len(e)),'roundtrip_median':round(float(e.rt.median()),5),
  'residual_median_abs':round(float(e.resid.abs().median()),4),'residual_max_abs':round(float(e.resid.abs().max()),4),
  'note':'pnl_pct = (exit/entry-1)*100 - roundtrip_cost_pct. 잔차는 호가단위 반올림.'}
allr=snap.copy(); allr['gross']=(allr.exit_price.astype(float)/allr.entry_price.astype(float)-1)*100
allr['rt']=pd.to_numeric(allr.roundtrip_cost_pct,errors='coerce')
out['cost_check_all']={'n':int(len(allr)),'roundtrip_median':round(float(allr.rt.median()),5),
  'gross_sum':round(float(allr.gross.sum()),3),'net_sum':round(float(allr.pnl_pct.sum()),3),
  'cost_drag_sum':round(float((allr.gross-allr.pnl_pct).sum()),3)}
# 15/79/39 재현 탐색: 오늘 확정시각 순서로 2개 컷 전수
t=today.sort_values('settled_eff').reset_index(drop=True)
hits=[]
for i in range(1,len(t)-1):
    for j in range(i+1,len(t)):
        sizes=(i,j-i,len(t)-j)
        if sizes in [(15,79,39),(15,39,79),(79,15,39),(79,39,15),(39,15,79),(39,79,15)]:
            a,b,c=t.iloc[:i],t.iloc[i:j],t.iloc[j:]
            if abs(len(c)-39)==0 or True:
                hits.append(dict(cuts=[str(t.settled_eff.iloc[i])[5:16],str(t.settled_eff.iloc[j])[5:16]],
                    sizes=list(sizes),s1=st(a),s2=st(b),s3=st(c)))
out['exhaustive_15_79_39']={'today_n_settled':len(t),'hits':hits[:20],'n_hits':len(hits)}
# 오전 구간에서 15건과 일치하는 창
w=[]
for i in range(0,max(0,len(t)-14)):
    s=t.iloc[i:i+15]
    w.append(dict(start=str(s.settled_eff.iloc[0])[5:16],end=str(s.settled_eff.iloc[-1])[5:16],
                  wins=int(s.win.sum()),sum_pct=round(float(s.pnl_pct.sum()),3)))
out['windows15']=w
out['windows15_positive']=[x for x in w if x['sum_pct']>0]
# 15건과 sum이 33.2나 35.4 근처인 창도 없다는 확인
out['windows15_range']={'min':min(x['sum_pct'] for x in w),'max':max(x['sum_pct'] for x in w)}
json.dump(out,open('p2.json','w'),ensure_ascii=False,indent=1,default=str)
print(json.dumps({k:out[k] for k in ['S1','S2','S3','today_total','today_after_S3','cost_check','cost_check_all','exhaustive_15_79_39','windows15_range']},ensure_ascii=False,indent=1)[:3000])
print('books',json.dumps(out['books'],ensure_ascii=False)[:1200])
print('windows15',len(w),out['windows15'][:5])
