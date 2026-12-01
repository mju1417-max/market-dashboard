#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""90차 통합 — 구간·기여도·중복 통제 최종 집계."""
import json, numpy as np, pandas as pd
df=pd.read_pickle('.p90_audit/trades.pkl')
t=pd.read_pickle('.p90_audit/today_feat.pkl')
g=df[df.book=='GEN3']
t=t.copy(); t['eff']=t.settled_ts.dt.tz_localize('Asia/Seoul')
t.loc[t.eff.isna(),'eff']=t.loc[t.eff.isna(),'exit_kst']
m1=t.eff<pd.Timestamp('2026-11-26 11:10:07',tz='Asia/Seoul')
m2=(t.eff>=pd.Timestamp('2026-11-26 11:10:07',tz='Asia/Seoul'))&(t.eff<=pd.Timestamp('2026-11-26 17:50:23',tz='Asia/Seoul'))
m3=(t.eff>pd.Timestamp('2026-11-26 17:50:23',tz='Asia/Seoul'))&(t.num<=1411)
seg={'S1':t[m1],'S2':t[m2],'S3':t[m3]}
def st(s):
    p=s.pnl_pct; w=(p>0).sum(); ga=p[p>0].sum(); lo=-p[p<=0].sum()
    return dict(n=int(len(s)),wins=int(w),win_rate=round(100*w/len(s),1) if len(s) else None,
                mean=round(float(p.mean()),3) if len(s) else None,sum=round(float(p.sum()),3),
                pf=round(float(ga/lo),3) if lo>0 else None)
ded={}
for k,s in seg.items():
    u=s.sort_values('entry_epoch').drop_duplicates(subset=['symbol'])
    ded[k]={'raw':st(s),'unique_symbol':st(u),'dropped':int(len(s)-len(u))}
# 종목 기여 집중도 (전체 / GEN3)
def conc(s):
    by=s.groupby('symbol').pnl_pct.sum().sort_values(ascending=False)
    pos=by[by>0]; tot=pos.sum()
    return dict(n_symbols=int(len(by)),pos_symbols=int(len(pos)),pos_sum=round(float(tot),3),
                top1=round(float(by.iloc[0]),3),top1_share_pct=round(float(by.iloc[0]/tot*100),1),
                top5_share_pct=round(float(by.head(5).sum()/tot*100),1),
                top10_share_pct=round(float(by.head(10).sum()/tot*100),1),
                worst=round(float(by.iloc[-1]),3),top10=by.head(10).round(3).to_dict(),
                bottom10=by.tail(10).round(3).to_dict())
out={'segments':{k:st(v) for k,v in seg.items()},'dedupe':ded,
     'concentration':{'all':conc(df),'gen3':conc(g)},
     'strategy':{'GEN3':st(g),'ZVOL':st(df[df.book=='ZVOL'])}}
json.dump(out,open('.p90_audit/pfinal.json','w'),ensure_ascii=False,indent=1)
print(json.dumps(out,ensure_ascii=False,indent=1)[:3000])
