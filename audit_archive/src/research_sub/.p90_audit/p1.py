#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P1-1 세 구간 진입 전 특징 비교 (인과성: 봉 수신시각 기준)."""
import json, sqlite3, numpy as np, pandas as pd
from datetime import timezone, timedelta
KST=timezone(timedelta(hours=9))
DB='<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db'
df=pd.read_pickle('.p90_audit/trades.pkl'); g=df[df.book=='GEN3'].copy()
g['intraday_pos']=g.metrics.map(lambda m: m.get('intraday_pos') if isinstance(m,dict) else None)
g['day_range_pct']=g.metrics.map(lambda m: m.get('day_range_pct') if isinstance(m,dict) else None)

S1=g[(g.exit_kst>=pd.Timestamp('2026-11-26 04:00',tz=KST))&(g.exit_kst<pd.Timestamp('2026-11-26 11:10:07',tz=KST))]
S2=g[(g.exit_kst>=pd.Timestamp('2026-11-26 11:10:07',tz=KST))&(g.exit_kst<=pd.Timestamp('2026-11-26 17:50:23',tz=KST))]
S3=g[(g.num>=1388)&(g.num<=1411)]
seg={}
for name,s in [('S1_morning',S1),('S2_afternoon',S2),('S3_evening',S3)]:
    seg[name]=s.copy()

con=sqlite3.connect(f'file:{DB}?mode=ro',uri=True); con.execute('pragma busy_timeout=5000')
t0=int(pd.Timestamp('2026-11-25 22:00',tz=KST).timestamp()); t1=int(pd.Timestamp('2026-11-26 22:00',tz=KST).timestamp())
u0=pd.Timestamp('2026-11-25 22:00',tz=KST).tz_convert('UTC').strftime('%Y-%m-%dT%H:%M:%S')
u1=pd.Timestamp('2026-11-26 22:00',tz=KST).tz_convert('UTC').strftime('%Y-%m-%dT%H:%M:%S')
bars=pd.read_sql("select market,ts_utc,open,high,low,close,volume from candles_1m where ts_utc>=? and ts_utc<?",
                 con, params=(u0,u1))
bars['ts']=pd.to_datetime(bars.ts_utc,utc=True).dt.tz_convert(KST)
bars['ep']=((bars.ts-pd.Timestamp('1970-01-01',tz='UTC')).dt.total_seconds()).astype('int64')
close=bars.pivot_table(index='ep',columns='market',values='close',aggfunc='last')
high=bars.pivot_table(index='ep',columns='market',values='high',aggfunc='last')
low=bars.pivot_table(index='ep',columns='market',values='low',aggfunc='last')
print('bars',bars.shape,'grid',close.shape)

# 수신 영수증 (수신시각 기준 인과성)
rec=pd.read_sql("select market,bar_ts,received_at from bar_receipts where bar_ts>=?",con,params=(t0,))
rec_idx=rec.set_index(['market','bar_ts'])['received_at']

def bar_end(ep): return ep+60  # 봉 시각 + 60초 = 마감

def avail(market, ep, t):
    """봉 마감 후 실제 수신시각이 t 이전인가(영수증 있을 때). 반환: (사용가능, 영수증여부)"""
    try: r=rec_idx.loc[(market,ep)]
        # multiple receipts unlikely
    except KeyError:
        return (bar_end(ep)<=t, False)
    if isinstance(r,pd.Series): r=int(r.min())
    return (int(r)<=t, True)

def feats(row):
    sym=row.symbol; t=int(row.decision_epoch); t0b=(t//60)*60
    idx=close.index
    def at(ep):
        # ep 이하 마지막 봉
        i=idx.searchsorted(ep,side='right')-1
        return idx[i] if i>=0 else None
    e_now=at(t0b); e60=at(t0b-3600); e15=at(t0b-900)
    out={}
    if e_now is None or e60 is None: return out
    c_now=close.loc[e_now]; c60=close.loc[e60]
    ok=(c_now.notna())&(c60.notna())&(c_now.index!=sym)
    rets=(c_now[ok]/c60[ok]-1)*100
    out['market_ret60']=float(rets.median()); out['market_ret60_mean']=float(rets.mean())
    out['market_n']=int(ok.sum())
    if sym in c_now.index and sym in c60.index and pd.notna(c_now[sym]) and pd.notna(c60[sym]):
        out['stock_ret60_bars']=float((c_now[sym]/c60[sym]-1)*100)
        out['rs_vs_market']=out['stock_ret60_bars']-out['market_ret60']
        out['rs_pctile']=float((rets<out['stock_ret60_bars']).mean()*100)
    if e15 is not None and pd.notna(c_now.get(sym)) and pd.notna(close.loc[e15].get(sym)):
        r15=float((c_now[sym]/close.loc[e15][sym]-1)*100)
        out['stock_ret15_bars']=r15
        if 'stock_ret60_bars' in out: out['accel_15_vs_60']=r15-out['stock_ret60_bars']/4
    # 60분 변동폭
    sl=slice(e60,e_now)
    try:
        h=high.loc[e60:e_now,sym].max(); l=low.loc[e60:e_now,sym].min()
        if pd.notna(h) and pd.notna(l) and l>0: out['range60_pct']=float((h/l-1)*100)
    except Exception: pass
    # 영수증 커버리지
    a1,r1=avail(sym,e_now,t); a0,r0=avail(sym,e60,t)
    out['bar_recv_ok']=bool(a1 and a0); out['bar_receipt_present']=bool(r1 or r0)
    return out

for name,s in seg.items():
    F=s.apply(lambda r: pd.Series(feats(r)),axis=1)
    s2=pd.concat([s.reset_index(drop=True),F.reset_index(drop=True)],axis=1)
    seg[name]=s2

# 전략 중복 진입 통제
allg=g[g.exit_kst.dt.strftime('%Y-%m-%d')=='2026-11-26'].copy()
def dup_info(s):
    same=0; uniq=0; rows=[]
    for _,r in s.iterrows():
        m=allg[(allg.symbol==r.symbol)&(abs(allg.entry_epoch-r.entry_epoch)<=3600)&(allg.id!=r.id)]
        same+= len(m)
        rows.append(len(m))
    return same,rows
def summarize(s):
    d={}
    d['n']=int(len(s))
    d['wins']=int(s.win.sum()); d['win_rate']=round(100*s.win.mean(),1)
    d['mean_pct']=round(float(s.pnl_pct.mean()),3); d['sum_pct']=round(float(s.pnl_pct.sum()),3)
    gains=s.pnl_pct[s.pnl_pct>0].sum(); losses=-s.pnl_pct[s.pnl_pct<=0].sum()
    d['pf']=round(float(gains/losses),3) if losses>0 else None
    d['gap_med']=round(float(s.gap_pct.median()),3); d['gap_mean']=round(float(s.gap_pct.mean()),3)
    d['gap_gt02_pct']=round(100*float((s.gap_pct>0.2).mean()),1)
    for c,lab in [('ret60','ret60'),('turnover60','turnover60'),('intraday_pos','intraday_pos'),
                  ('day_range_pct','day_range_pct'),('market_ret60','market_ret60'),
                  ('rs_vs_market','rs_vs_market'),('rs_pctile','rs_pctile'),
                  ('accel_15_vs_60','accel_15_vs_60'),('range60_pct','range60_pct'),
                  ('market_n','market_n')]:
        if c in s:
            x=pd.to_numeric(s[c],errors='coerce').dropna()
            if len(x): d[lab+'_med']=round(float(x.median()),4); d[lab+'_mean']=round(float(x.mean()),4)
    if 'bar_recv_ok' in s: d['bar_recv_ok_pct']=round(100*float(s.bar_recv_ok.fillna(False).mean()),1)
    if 'bar_receipt_present' in s: d['bar_receipt_present_pct']=round(100*float(s.bar_receipt_present.fillna(False).mean()),1)
    return d

res={'segments':{},'dup':{}}
for name,s in seg.items():
    res['segments'][name]=summarize(s)
    same,rows=dup_info(s)
    res['dup'][name]={'same_symbol_within_60m_total':int(same),
                      'entries_with_dup':int(sum(1 for x in rows if x>0)),
                      'unique_symbols':int(s.symbol.nunique())}
# 고유 사건 기준(같은 종목 2시간 버킷 첫 진입만)
res['unique']={}
for name,s in seg.items():
    s=s.sort_values('entry_epoch').copy()
    s['bucket']=(s.entry_epoch//7200).astype('int64')
    u=s.drop_duplicates(subset=['symbol','bucket'])
    res['unique'][name]=summarize(u); res['unique'][name]['dropped']=int(len(s)-len(u))
# 특징 표 저장용 원자료
raw={name:s[['id','symbol','entry_kst','exit_kst','pnl_pct','gap_pct','ret60','turnover60','intraday_pos','day_range_pct',
              'market_ret60','stock_ret60_bars','rs_vs_market','rs_pctile','accel_15_vs_60','range60_pct','bar_recv_ok','bar_receipt_present']].assign(
              entry_kst=lambda d:d.entry_kst.dt.strftime('%H:%M'),exit_kst=lambda d:d.exit_kst.dt.strftime('%H:%M')).to_dict('records')
     for name,s in seg.items()}
res['raw']=raw
json.dump(res,open('.p90_audit/p1.json','w'),ensure_ascii=False,indent=1)
print(json.dumps({k:res[k] for k in ['segments','dup','unique']},ensure_ascii=False,indent=1))
