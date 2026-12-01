#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P1-2 상승 선행 공식·손실 회피 조건 재검증(전체 원장, 사전고정 아님 표기)."""
import json, numpy as np, pandas as pd
df=pd.read_pickle('.p90_audit/trades.pkl'); g=df[df.book=='GEN3'].copy()
g['intraday_pos']=g.metrics.map(lambda m:m.get('intraday_pos') if isinstance(m,dict) else None)
g['day_range_pct']=g.metrics.map(lambda m:m.get('day_range_pct') if isinstance(m,dict) else None)
g['gap_ok']=g.gap_pct.notna()
H=g[g.gap_ok].copy()
H['date']=H.exit_kst.dt.strftime('%Y-%m-%d')

def ci_block(s,B=4000,seed=7):
    rng=np.random.default_rng(seed); d=s.groupby('date').pnl_pct.agg(['sum','size'])
    if len(d)<2: return None
    vals=[]; idx=np.arange(len(d))
    for _ in range(B):
        b=d.iloc[rng.choice(idx,size=len(idx),replace=True)]
        vals.append(b['sum'].sum()/b['size'].sum())
    return [round(float(np.percentile(vals,2.5)),3), round(float(np.percentile(vals,97.5)),3)]

def stat(s):
    if len(s)==0: return {}
    p=s.pnl_pct; wins=(p>0).sum(); gains=p[p>0].sum(); losses=-p[p<=0].sum()
    return dict(n=int(len(s)),wins=int(wins),win_rate=round(100*wins/len(s),1),mean=round(float(p.mean()),3),
                sum=round(float(p.sum()),3),pf=round(float(gains/losses),3) if losses>0 else None,
                ci=ci_block(s),mean_excl_top3=round(float(p.sort_values(ascending=False).iloc[3:].mean()),3) if len(s)>3 else None)

def auc(x,y):
    d=pd.DataFrame({'x':x,'y':y}).dropna()
    if d.y.nunique()<2: return None
    r=d.x.rank()
    n1=(d.y==1).sum(); n0=(d.y==0).sum()
    return round(float((r[d.y==1].sum()-n1*(n1+1)/2)/(n1*n0)),3)

rules={}
rules['base']=stat(H)
rules['R1_gap_le_0.2']=stat(H[H.gap_pct<=0.2])
rules['R3_gap_le_0']=stat(H[H.gap_pct<=0])
rules['R4_ret60_ge_-2']=stat(H[H.ret60>=-2])
rules['R5_dayrange_le_10']=stat(H[H.day_range_pct<=10])
rules['R6_turnover_ge_50m']=stat(H[H.turnover60>=5e7])
rules['R8_excl_09_11']=stat(H[~H.exit_kst.dt.hour.isin([9,10,11])])
rules['R9_R1_and_R4']=stat(H[(H.gap_pct<=0.2)&(H.ret60>=-2)])
# 사전고정 Shadow가 쓰는 규칙을 원장에 그대로 적용(전진 표본 없음, 참고용)
rules['E_gap_le_0_and_tv_le_88.86m']=stat(H[(H.gap_pct<=0)&(H.turnover60<=88860000)])
# DEV/TEST 분리
dev=H[H.date<='2026-11-23']; test=H[H.date>='2026-11-24']
split={}
for k,s in [('base',H),('R1',H[H.gap_pct<=0.2]),('R3',H[H.gap_pct<=0]),('R9',H[(H.gap_pct<=0.2)&(H.ret60>=-2)])]:
    split[k]={'dev':stat(s[s.date<='2026-11-23']),'test':stat(s[s.date>='2026-11-24'])}
# 특징 판별력 (DEV/TEST)
feats=['gap_pct','ret60','turnover60','intraday_pos','day_range_pct']
aucs={f:{'dev':auc(dev[f],dev.win.astype(int)),'test':auc(test[f],test.win.astype(int)),
         'all':auc(H[f],H.win.astype(int))} for f in feats}
# 이익 크기 예측(상승 선행) — 승리 중 MFE/실현과 특징 상관
corr={f:round(float(pd.Series(H[f]).corr(H.pnl_pct,method='spearman')),3) for f in feats}
out=dict(base_n=int(len(H)),rules=rules,split=split,auc=aucs,spearman=corr,
         days={d:int(n) for d,n in H.groupby('date').size().items()})
json.dump(out,open('.p90_audit/p12.json','w'),ensure_ascii=False,indent=1)
for k,v in rules.items(): print(k,v)
print('split'); print(json.dumps(split,ensure_ascii=False))
print('auc');print(json.dumps(aucs,ensure_ascii=False));print('corr',corr)
