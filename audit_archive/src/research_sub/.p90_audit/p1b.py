#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P1-1 (개정) — 세 구간 진입 전 특징. 인과성: bar_receipts 수신시각 ≤ 판단시각."""
import json, sqlite3, numpy as np, pandas as pd, bisect
from datetime import timezone, timedelta
KST=timezone(timedelta(hours=9))
DB='<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db'
df=pd.read_pickle('.p90_audit/trades.pkl')
df['intraday_pos']=df.metrics.map(lambda m: m.get('intraday_pos') if isinstance(m,dict) else None)
df['day_range_pct']=df.metrics.map(lambda m: m.get('day_range_pct') if isinstance(m,dict) else None)
g=df[df.book=='GEN3'].copy()
today=g[g.exit_kst.dt.strftime('%Y-%m-%d')=='2026-11-26'].copy()

con=sqlite3.connect(f'file:{DB}?mode=ro',uri=True); con.execute('pragma busy_timeout=5000')
u0=pd.Timestamp('2026-11-25 22:00',tz=KST).tz_convert('UTC').strftime('%Y-%m-%dT%H:%M:%S')
u1=pd.Timestamp('2026-11-26 22:30',tz=KST).tz_convert('UTC').strftime('%Y-%m-%dT%H:%M:%S')
bars=pd.read_sql("select market,ts_utc,high,low,close,volume from candles_1m where ts_utc>=? and ts_utc<?",con,params=(u0,u1))
bars['ts']=pd.to_datetime(bars.ts_utc,utc=True).dt.tz_convert(KST)
bars['ep']=((bars.ts-pd.Timestamp('1970-01-01',tz='UTC')).dt.total_seconds()).astype('int64')
close=bars.pivot_table(index='ep',columns='market',values='close',aggfunc='last')
high=bars.pivot_table(index='ep',columns='market',values='high',aggfunc='last')
low=bars.pivot_table(index='ep',columns='market',values='low',aggfunc='last')
vol=bars.pivot_table(index='ep',columns='market',values='volume',aggfunc='last')
rec=pd.read_sql("select market,bar_ts,received_at from bar_receipts where bar_ts>=?",con,params=(int(pd.Timestamp('2026-11-25 22:00',tz=KST).timestamp()),))
print('bars',len(bars),'grid',close.shape,'receipts',len(rec))
# market -> (received_at sorted array, bar_ts sorted array aligned)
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
    m=row.symbol; t=int(row.decision_epoch)
    out={'seg_ok':False}
    bs=bar_of(m,t)
    if bs is None: return out
    # 종목: 원장 신호봉 기준(판단 시점에 확정) — 원장 metrics 사용
    out['stock_ret60']=row.ret60
    # 시장: 판단 시점까지 실제 수신된 최신 봉 기준 60분 수익률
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
    out['market_ret60_med']=float(np.median(rets)); out['market_ret60_mean']=float(rets.mean())
    out['market_n']=int(len(rets))
    out['market_bar_age_sec']=int(t-(bm+60)) if bm else None
    # 종목 상대강도(원장 ret60 - 시장)
    if row.ret60 is not None and np.isfinite(row.ret60):
        out['rs_vs_market']=float(row.ret60-out['market_ret60_med'])
        out['rs_pctile']=float((rets<float(row.ret60)).mean()*100)
    # 가속도: 신호봉 기준 15분 vs 60분
    sb=int(row.signal_bar_epoch)
    c0=cval(m,sb); c15=cval(m,sb-900); c60=cval(m,sb-3600)
    if None not in (c0,c15,c60) and c60>0 and c15>0:
        r15=(c0/c15-1)*100; r60=(c0/c60-1)*100
        out['stock_ret15']=float(r15); out['stock_ret60_bars']=float(r60); out['accel']=float(r15-r60/4)
    # 60분 변동폭
    if m in high.columns:
        sl_h=high.loc[sb-3540:sb,m].max(); sl_l=low.loc[sb-3540:sb,m].min()
        if pd.notna(sl_h) and pd.notna(sl_l) and sl_l>0: out['range60']=float((sl_h/sl_l-1)*100)
    # 시장 60분 거래대금 중앙(원 단위 근사)
    tv=[]
    for mm in close.columns:
        if mm==m: continue
        b=bar_of(mm,t)
        if b is None: continue
        try:
            s=(vol.loc[b-3540:b,mm]*close.loc[b-3540:b,mm]).sum()
            if s>0: tv.append(s)
        except Exception: pass
    if tv: out['market_turnover_med']=float(np.median(tv))
    out['seg_ok']=True
    return out

F=pd.DataFrame([feats(r) for _,r in today.iterrows()],index=today.index)
today=pd.concat([today,F],axis=1)
today.to_pickle('.p90_audit/today_feat.pkl')

today=today.copy(); today['eff']=today.settled_ts.dt.tz_localize('Asia/Seoul')
today.loc[today.eff.isna(),'eff']=today.loc[today.eff.isna(),'exit_kst']
m1=today.eff<pd.Timestamp('2026-11-26 11:10:07',tz=KST)
m2=(today.eff>=pd.Timestamp('2026-11-26 11:10:07',tz=KST))&(today.eff<=pd.Timestamp('2026-11-26 17:50:23',tz=KST))
m3=(today.eff>pd.Timestamp('2026-11-26 17:50:23',tz=KST))&(today.num<=1411)
S1=today[m1]; S2=today[m2]; S3=today[m3]; rest=today[~(m1|m2|m3)]
def summ(s):
    d={'n':int(len(s)),'wins':int(s.win.sum()),'win_rate':round(100*s.win.mean(),1),
       'mean':round(float(s.pnl_pct.mean()),3),'sum':round(float(s.pnl_pct.sum()),3)}
    gains=s.pnl_pct[s.pnl_pct>0].sum(); losses=-s.pnl_pct[s.pnl_pct<=0].sum()
    d['pf']=round(float(gains/losses),3) if losses>0 else None
    for c in ['gap_pct','ret60','turnover60','intraday_pos','day_range_pct','market_ret60_med','market_n',
              'rs_vs_market','rs_pctile','stock_ret15','accel','range60','market_bar_age_sec','market_turnover_med']:
        if c in s:
            x=pd.to_numeric(s[c],errors='coerce').dropna()
            if len(x): d[c+'_med']=round(float(x.median()),3); d[c+'_mean']=round(float(x.mean()),3)
    d['seg_ok_pct']=round(100*float(s.seg_ok.fillna(False).mean()),1)
    return d
out={'S1':summ(S1),'S2':summ(S2),'S3':summ(S3),'REST':summ(rest)}
# 승/패 분해 (세 구간 통합, 오늘)
w=today[today.win]; l=today[~today.win]
out['today_win_vs_loss']={'win':summ(w),'loss':summ(l)}
# 중복 진입
zz=df[df.book=='ZVOL']
zz=zz[zz.exit_kst.dt.strftime('%Y-%m-%d')=='2026-11-26']
def dupcount(s):
    n=0; pair=[]
    for _,r in s.iterrows():
        cand=today[(today.symbol==r.symbol)&(today.id!=r.id)&(abs(today.entry_epoch-r.entry_epoch)<=3600)]
        cand2=zz[(zz.symbol==r.symbol)&(abs(zz.entry_epoch-r.entry_epoch)<=3600)]
        n+=len(cand)+len(cand2)
        for _,c in cand.iterrows(): pair.append((r.id,c.id,round((c.entry_epoch-r.entry_epoch)/60,0)))
        for _,c in cand2.iterrows(): pair.append((r.id,'ZVOL-'+str(c.get('id')),round((c.entry_epoch-r.entry_epoch)/60,0)))
    return n,pair
out['dup']={}
for nm,s in [('S1',S1),('S2',S2),('S3',S3)]:
    n,pair=dupcount(s); out['dup'][nm]={'pairs_within_60m':int(n),'pairs':pair[:40],'unique_symbols':int(s.symbol.nunique())}
json.dump(out,open('.p90_audit/p1b.json','w'),ensure_ascii=False,indent=1)
print(json.dumps({k:v for k,v in out.items() if k!='dup'},ensure_ascii=False,indent=1))
print(json.dumps(out['dup'],ensure_ascii=False)[:1500])
