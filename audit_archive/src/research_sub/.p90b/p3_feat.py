#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""진입 전 특징 비교 (S1 40 / S2 79 / S3 39) — 판단 시점 수신 인과."""
import json, sqlite3, numpy as np, pandas as pd, bisect
from datetime import timezone, timedelta
KST=timezone(timedelta(hours=9))
DB='<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db'
df=pd.read_pickle('trades.pkl')
df['intraday_pos']=df.metrics.map(lambda m: m.get('intraday_pos') if isinstance(m,dict) else None)
df['day_range_pct']=df.metrics.map(lambda m: m.get('day_range_pct') if isinstance(m,dict) else None)
CAP=pd.Timestamp('2026-11-26 21:30:14',tz=KST)
S2A=pd.Timestamp('2026-11-26 11:10:07',tz=KST); S3A=pd.Timestamp('2026-11-26 17:50:23',tz=KST)
g=df[(df.book=='GEN3')&(df.settled_eff<=CAP)]
today=g[g.exit_kst.dt.strftime('%Y-%m-%d')=='2026-11-26'].copy()
m1=today.settled_eff<S2A
m2=(today.settled_eff>=S2A)&(today.settled_eff<=S3A)
m3=(today.settled_eff>S3A)&(today.num<=1426)
today['seg']=np.where(m1,'S1',np.where(m2,'S2',np.where(m3,'S3','REST')))
con=sqlite3.connect(f'file:{DB}?mode=ro',uri=True); con.execute('pragma busy_timeout=8000')
u0=pd.Timestamp('2026-11-25 22:00',tz=KST).tz_convert('UTC').strftime('%Y-%m-%dT%H:%M:%S')
u1=pd.Timestamp('2026-11-26 23:00',tz=KST).tz_convert('UTC').strftime('%Y-%m-%dT%H:%M:%S')
bars=pd.read_sql("select market,ts_utc,high,low,close,volume from candles_1m where ts_utc>=? and ts_utc<?",con,params=(u0,u1))
bars['ts']=pd.to_datetime(bars.ts_utc,utc=True).dt.tz_convert(KST)
bars['ep']=((bars.ts-pd.Timestamp('1970-01-01',tz='UTC')).dt.total_seconds()).astype('int64')
close=bars.pivot_table(index='ep',columns='market',values='close',aggfunc='last')
high=bars.pivot_table(index='ep',columns='market',values='high',aggfunc='last')
low=bars.pivot_table(index='ep',columns='market',values='low',aggfunc='last')
vol=bars.pivot_table(index='ep',columns='market',values='volume',aggfunc='last')
rec=pd.read_sql("select market,bar_ts,received_at from bar_receipts where bar_ts>=?",con,params=(int(pd.Timestamp('2026-11-25 22:00',tz=KST).timestamp()),))
rec=rec.sort_values(['market','received_at'])
R={}
for m,grp in rec.groupby('market'):
    R[m]=(grp.received_at.values.astype('int64'), grp.bar_ts.values.astype('int64'))
def bar_of(m,t):
    a=R.get(m)
    if a is None: return None
    i=bisect.bisect_right(a[0],t)-1
    return int(a[1][i]) if i>=0 else None
IDX=close.index
def cval(m,ep):
    if m not in close.columns: return None
    i=IDX.searchsorted(ep,side='right')-1
    if i<0: return None
    v=close.iloc[i][m]
    return float(v) if pd.notna(v) else None
def feats(row):
    m=row.symbol; t=int(row.decision_epoch or row.signal_confirmed_epoch or row.signal_bar_epoch)
    out={'seg_ok':False}
    bs=bar_of(m,t)
    if bs is None: return out
    out['stock_ret60']=row.ret60
    rets=[];bm=None
    for mm in close.columns:
        if mm==m: continue
        b=bar_of(mm,t)
        if b is None: continue
        bm=b if bm is None else max(bm,b)
        c1=cval(mm,b); c0=cval(mm,b-3600)
        if c1 is None or c0 is None or c0<=0: continue
        rets.append((c1/c0-1)*100)
    if len(rets)<20: return out
    rets=np.array(rets)
    out['market_ret60_med']=float(np.median(rets)); out['market_n']=int(len(rets))
    out['market_bar_age_sec']=int(t-(bm+60)) if bm else None
    if row.ret60 is not None and np.isfinite(row.ret60):
        out['rs_vs_market']=float(row.ret60-out['market_ret60_med'])
        out['rs_pctile']=float((rets<float(row.ret60)).mean()*100)
    sb=int(row.signal_bar_epoch)
    c0=cval(m,sb); c15=cval(m,sb-900); c60=cval(m,sb-3600)
    if None not in (c0,c15,c60) and c60>0 and c15>0:
        r15=(c0/c15-1)*100; r60=(c0/c60-1)*100
        out['stock_ret15']=float(r15); out['accel']=float(r15-r60/4)
    if m in high.columns:
        sl_h=high.loc[sb-3540:sb,m].max(); sl_l=low.loc[sb-3540:sb,m].min()
        if pd.notna(sl_h) and pd.notna(sl_l) and sl_l>0: out['range60']=float((sl_h/sl_l-1)*100)
    tv=[]
    for mm in close.columns:
        if mm==m: continue
        b=bar_of(mm,t)
        if b is None: continue
        s=(vol.loc[b-3540:b,mm]*close.loc[b-3540:b,mm]).sum()
        if s>0: tv.append(float(s))
    if tv: out['market_turnover_med']=float(np.median(tv))
    out['seg_ok']=True
    return out
F=pd.DataFrame([feats(r) for _,r in today.iterrows()],index=today.index)
today=pd.concat([today,F],axis=1)
today.to_pickle('today_feat.pkl')
def summ(s):
    d={'n':int(len(s)),'wins':int(s.win.sum()),'win_rate':round(100*float(s.win.mean()),1) if len(s) else None,
       'mean_pct':round(float(s.pnl_pct.mean()),3) if len(s) else None,'sum_pct':round(float(s.pnl_pct.sum()),3) if len(s) else None}
    g_=s.pnl_pct[s.pnl_pct>0].sum(); l_=-s.pnl_pct[s.pnl_pct<=0].sum()
    d['pf']=round(float(g_/l_),3) if l_>0 else None
    for c in ['gap_pct','ret60','turnover60','intraday_pos','day_range_pct','market_ret60_med','market_n','rs_vs_market','rs_pctile','stock_ret15','accel','range60','market_bar_age_sec','market_turnover_med']:
        if c in s:
            x=pd.to_numeric(s[c],errors='coerce').dropna()
            if len(x): d[c+'_med']=round(float(x.median()),3); d[c+'_mean']=round(float(x.mean()),3); d[c+'_n']=int(len(x))
    d['seg_ok_pct']=round(100*float(s.seg_ok.fillna(False).mean()),1)
    return d
out={'counts':today.seg.value_counts().to_dict()}
for k in ['S1','S2','S3','REST']:
    out[k]=summ(today[today.seg==k])
out['today_all']=summ(today)
out['win_vs_loss_today']={'win':summ(today[today.win]),'loss':summ(today[~today.win])}
# 부트스트랩 구간 평균 CI
rng=np.random.default_rng(20261126)
ci={}
for k in ['S1','S2','S3']:
    x=today[today.seg==k].pnl_pct.values
    if len(x)<5: continue
    bs=[rng.choice(x,size=len(x),replace=True).mean() for _ in range(4000)]
    ci[k]=[round(float(np.percentile(bs,2.5)),3),round(float(np.percentile(bs,97.5)),3)]
out['bootstrap_mean_ci95']=ci
# 순열검정 S1-S2, S2-S3
def perm(a,b,n=5000):
    obs=a.mean()-b.mean(); pool=np.concatenate([a,b]); cnt=0
    for _ in range(n):
        p=rng.permutation(pool); cnt+=abs(p[:len(a)].mean()-p[len(a):].mean())>=abs(obs)
    return round(obs,3), round(float(cnt/n),4)
out['perm_tests']={'S1_S2':perm(today[today.seg=='S1'].pnl_pct.values,today[today.seg=='S2'].pnl_pct.values),
                   'S2_S3':perm(today[today.seg=='S2'].pnl_pct.values,today[today.seg=='S3'].pnl_pct.values),
                   'S1_S3':perm(today[today.seg=='S1'].pnl_pct.values,today[today.seg=='S3'].pnl_pct.values)}
json.dump(out,open('p3.json','w'),ensure_ascii=False,indent=1,default=str)
print(json.dumps(out,ensure_ascii=False,indent=1)[:4000])
