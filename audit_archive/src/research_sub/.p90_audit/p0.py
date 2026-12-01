#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P0-1 장부 차분 대조 + P0-2 상위 제거 민감도·기여도 (읽기 전용)."""
import json, pandas as pd, numpy as np
from datetime import timezone, timedelta
KST=timezone(timedelta(hours=9))
df=pd.read_pickle('.p90_audit/trades.pkl')
df['settled_ts']=df['settled_ts'].dt.tz_localize(KST, ambiguous='NaT', nonexistent='NaT') if df['settled_ts'].dt.tz is None else df['settled_ts']
g=df[df.book=='GEN3'].copy()

def cut(ts):
    s=df[df.settled_ts<=pd.Timestamp(ts,tz=KST)]
    gg=s[s.book=='GEN3']; zz=s[s.book=='ZVOL']
    return dict(n=int(len(s)),wins=int(s.win.sum()),sum_pct=round(float(s.pnl_pct.sum()),3),
                gen3_n=int(len(gg)),gen3_wins=int(gg.win.sum()),gen3_max_id=int(gg.num.max()) if len(gg) else None,
                zvol_n=int(len(zz)),zvol_wins=int(zz.win.sum()),
                gen3_sum=round(float(gg.pnl_pct.sum()),3))

snaps={}
for name,ts in [('A_1905_pub','2026-11-26 18:40:29'),('B_2005_pub','2026-11-26 20:04:50'),
                ('C_2020_pub','2026-11-26 20:20:11'),('now','2026-11-26 22:30:00')]:
    snaps[name]=cut(ts)
out={'snapshots':snaps}

def rows(sub):
    cols=['id','symbol','strategy','entry_kst','exit_kst','pnl_pct','gap_pct','mfe_pct','mae_pct','settled_at','book']
    r=sub[cols].copy()
    for c in ['entry_kst','exit_kst']:
        r[c]=r[c].dt.strftime('%Y-%m-%d %H:%M')
    r['settled_at']=pd.to_datetime(r['settled_at']).dt.strftime('%Y-%m-%d %H:%M:%S')
    r['pnl_pct']=r['pnl_pct'].round(3); r['gap_pct']=r['gap_pct'].round(3)
    return r.to_dict('records')

def stat(sub):
    s=sub.pnl_pct
    wins=(s>0).sum(); gains=s[s>0].sum(); losses=-s[s<=0].sum()
    return dict(n=int(len(sub)),wins=int(wins),win_rate=round(100*wins/len(sub),2) if len(sub) else None,
                sum_pct=round(float(s.sum()),3), mean_pct=round(float(s.mean()),3) if len(sub) else None,
                pf=round(float(gains/losses),3) if losses>0 else None,
                max_win=round(float(s.max()),3) if len(sub) else None,
                max_loss=round(float(s.min()),3) if len(sub) else None)

g13=g[(g.num>=1399)&(g.num<=1411)].sort_values('num')
g24=g[(g.num>=1388)&(g.num<=1411)].sort_values('num')
out['d13']={'stat':stat(g13),'rows':rows(g13),
            'ids_first_last':[g13.id.iloc[0],g13.id.iloc[-1]],
            'exit_range':[str(g13.exit_kst.min()),str(g13.exit_kst.max())]}
out['d24']={'stat':stat(g24),'rows':rows(g24),
            'ids_first_last':[g24.id.iloc[0],g24.id.iloc[-1]],
            'exit_range':[str(g24.exit_kst.min()),str(g24.exit_kst.max())]}

# P0-2 민감도
def sens(sub,label):
    sub=sub.sort_values('pnl_pct',ascending=False).reset_index(drop=True)
    d={'label':label,'base':stat(sub)}
    for k in [1,3,5,10]:
        if len(sub)>k: d[f'top{k}_excl']=stat(sub.iloc[k:])
    d['excluded_top5']=[{'id':r.id,'symbol':r.symbol,'pnl_pct':round(float(r.pnl_pct),3)} for _,r in sub.head(5).iterrows()]
    return d
out['sens']={'d13':sens(g13,'13건(01399-01411)'),'d24':sens(g24,'24건(01388-01411)'),
             'all':sens(df,'전체 누적 1,437건'),'gen3':sens(g,'GEN3 1,358'),'zvol':sens(df[df.book=='ZVOL'],'ZVOL 79')}

# 종목별 기여도 (전체/GEN3)
def bysym(sub):
    t=sub.groupby(['symbol','book']).agg(n=('pnl_pct','size'),wins=('win','sum'),sum_pct=('pnl_pct','sum'),
                                          mean_pct=('pnl_pct','mean')).reset_index()
    t['sum_pct']=t.sum_pct.round(3); t['mean_pct']=t.mean_pct.round(3)
    t=t.sort_values('sum_pct',ascending=False)
    pos=t[t.sum_pct>0]; neg=t[t.sum_pct<=0]
    return dict(rows=t.to_dict('records'),
                top10=t.head(10).to_dict('records'),
                pos_sum=round(float(pos.sum_pct.sum()),3),pos_syms=int(len(pos)),
                neg_sum=round(float(neg.sum_pct.sum()),3),neg_syms=int(len(neg)),
                top1_share=round(float(t.sum_pct.iloc[0]/t.sum_pct.sum()*100),1) if t.sum_pct.sum()!=0 else None)
out['bysym']={'all':bysym(df),'gen3':bysym(g)}
json.dump(out,open('.p90_audit/p0.json','w'),ensure_ascii=False,indent=1)
print(json.dumps(out['snapshots'],ensure_ascii=False,indent=1))
print('d13',json.dumps(out['d13']['stat'],ensure_ascii=False),out['d13']['ids_first_last'])
print('d24',json.dumps(out['d24']['stat'],ensure_ascii=False),out['d24']['ids_first_last'])
for k,v in out['sens'].items():
    print(k, {kk:vv for kk,vv in v.items() if kk in('base','top1_excl','top3_excl','top5_excl')})
