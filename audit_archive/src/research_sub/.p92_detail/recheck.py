# -*- coding: utf-8 -*-
"""p90_build 후보 조건을 (종목,일) 단위로 재계산 — 풀에서 탈락한 후보(진입/청산 봉 없음)를 되살린다.
   검증: 풀에 행이 있는 (종목,일)에서 후보 분(minute) 집합이 일치해야 한다."""
import os, sqlite3
from datetime import datetime, timedelta, timezone
import numpy as np, pandas as pd

WS='<WORKSPACE>'
UP_DB=os.path.join(WS,'scheduled-actions','📈-업비트-모의투자-분석','state','upbit_1m.db')
KST=timezone(timedelta(hours=9))
TURN_MIN=1e7; PRICE_MIN=10.0; COOLDOWN=30

def load(con, symbols, day0, day1):
    """day0~day1 (KST 날짜 문자열) 구간의 봉·영수증."""
    t0=int(datetime.fromisoformat(day0+'T00:00:00').replace(tzinfo=KST).timestamp())-3600
    t1=int(datetime.fromisoformat(day1+'T00:00:00').replace(tzinfo=KST).timestamp())+86400
    q="select market,ts_utc,open,high,low,close,volume from candles_1m where market in (%s) and ts_utc>=? and ts_utc<?"%(
        ','.join('?'*len(symbols)))
    b=pd.read_sql_query(q,con,params=list(symbols)+[datetime.fromtimestamp(t0,timezone.utc).strftime('%Y-%m-%dT%H:%M:%S'),
                                                    datetime.fromtimestamp(t1,timezone.utc).strftime('%Y-%m-%dT%H:%M:%S')])
    r=pd.read_sql_query("select market,bar_ts,received_at from bar_receipts where market in (%s) and bar_ts>=? and bar_ts<?"%(
        ','.join('?'*len(symbols))),con,params=list(symbols)+[t0,t1])
    b['ep']=(pd.to_datetime(b.ts_utc,utc=True).dt.tz_localize(None).astype('datetime64[s]').astype('int64'))
    return b,r

def cand_series(g, arr_map):
    """한 종목의 하루치 → 분 단위 특징 + 후보 여부(쿨다운 적용)."""
    g=g.drop_duplicates('ep').set_index('ep').sort_index()
    grid=pd.RangeIndex(int(g.index.min()),int(g.index.max())+1,60)
    c=g['close'].reindex(grid).ffill(); h=g['high'].reindex(grid).ffill(); lo=g['low'].reindex(grid)
    v=g['volume'].reindex(grid).fillna(0.0); o=g['open'].reindex(grid)
    obs=g['close'].reindex(grid).notna()
    day=(grid.to_numpy()+9*3600)//86400; ds=pd.Series(day,index=grid)
    pos=(c-h.groupby(ds).cummax())/(h.groupby(ds).cummax()-lo.groupby(ds).cummin()).replace(0,np.nan)
    pos=(c-lo.groupby(ds).cummin())/(h.groupby(ds).cummax()-lo.groupby(ds).cummin()).replace(0,np.nan)
    ret60=c/c.shift(60)-1; ret15=c/c.shift(15)-1
    tv=c*v; tv60=tv.rolling(60,min_periods=20).sum(); tv15=tv.rolling(15,min_periods=5).sum()
    minute_of_day=(grid.to_numpy()+9*3600)%86400//60
    arr=pd.Series(np.nan,index=grid,dtype='float32')
    aep,av=[x[0] for x in arr_map],[x[1] for x in arr_map]
    arr.loc[aep]=av
    arr_max60=arr.rolling(61,min_periods=1).max(); arr_cnt60=arr.rolling(61,min_periods=1).count()
    cond=((pos<=0.40)&(ret60<=-0.005)&(tv60>=TURN_MIN)&(c>=PRICE_MIN)&(pd.Series(minute_of_day,index=grid)>=60)&obs).fillna(False)
    ci=np.where(cond.to_numpy())[0]
    keep=[];last=-10**9
    for i in ci:
        if grid[i]-last<COOLDOWN*60: continue
        last=grid[i]; keep.append(i)
    rows=[]
    e_arr=g.index.to_numpy()                  # 실제 봉 시각(빈 분은 없음)
    o_arr=g['open'].to_numpy(dtype='float64')
    v_arr=g['volume'].to_numpy(dtype='float64')
    for i in keep:
        t=int(grid[i]); a=None if pd.isna(arr_max60.iloc[i]) else float(arr_max60.iloc[i])
        target=max(int(np.ceil((t+60+(0 if a is None else a))/60.0)*60),t+60)
        j=int(np.searchsorted(e_arr,target,side='left'))
        ent_ep=int(e_arr[j]) if j<len(e_arr) else -1
        ent_px=float(o_arr[j]) if j<len(e_arr) else None
        ent_vol=float(v_arr[j]) if j<len(e_arr) else None
        rows.append(dict(symbol=g.attrs.get('sym'),ep=t,close=float(c.iloc[i]),tv60=float(tv60.iloc[i]),
                         tv15=(float(tv15.iloc[i]) if pd.notna(tv15.iloc[i]) else None),
                         ret60=float(ret60.iloc[i]*100),ret15=float(ret15.iloc[i]*100),pos=float(pos.iloc[i]),
                         minute_of_day=int(minute_of_day[i]),arr_max60=a,
                         recv_t=float(t+60+(0 if a is None else a)),
                         entry_ep=ent_ep,entry_px=ent_px,entry_vol=ent_vol,
                         delay_min=(float(ent_ep-(t+60))/60.0 if ent_ep>=0 else None)))
    return pd.DataFrame(rows)

def candidates_for(con, pairs, log=print):
    """pairs: set/list of (symbol, day_kst) → DataFrame of candidate rows (재계산)."""
    out=[]
    df_b,df_r=load(con, sorted({p[0] for p in pairs}), min(p[1] for p in pairs), max(p[1] for p in pairs))
    arr={(m,int(t)):int(x) for m,t,x in zip(df_r.market,df_r.bar_ts,df_r.received_at)}
    for sym,day in sorted(pairs):
        d0=int(datetime.fromisoformat(day+'T00:00:00').replace(tzinfo=KST).timestamp())
        d1=d0+86400
        g=df_b[(df_b.market==sym)&(df_b.ep>=d0-3600)&(df_b.ep<d1+7200)]
        if g.empty or len(g)<60: continue
        am=[(int(t),int(arr[(sym,int(t))]) - (int(t)+60)) for t in g.ep if (sym,int(t)) in arr]
        cd=cand_series(g[['ep','open','high','low','close','volume']], am)
        if cd.empty: continue
        cd['symbol']=sym; cd['day']=day
        out.append(cd)
    return pd.concat(out,ignore_index=True) if out else pd.DataFrame()
