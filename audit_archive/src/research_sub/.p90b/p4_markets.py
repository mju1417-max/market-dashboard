#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""6항 — UP/KR/US 실제 분석 종목 수·신규 예측·적중/오탐/미성숙 (읽기 전용)."""
import json, sqlite3, collections
from datetime import timezone, timedelta, datetime
KST=timezone(timedelta(hours=9))
W='<WORKSPACE>'
DB={'UP':f'{W}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db',
    'KR':f'{W}/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db',
    'US':f'{W}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db'}
out={'measured_at_kst':datetime.now(KST).isoformat(timespec='seconds'),'universe':{}}
for mk,p in DB.items():
    con=sqlite3.connect(f'file:{p}?mode=ro',uri=True); con.execute('pragma busy_timeout=8000')
    d={}
    d['db_bytes']=__import__('os').path.getsize(p)
    d['bars_total']=con.execute("select count(*) from candles_1m").fetchone()[0]
    col='market' if mk=='UP' else 'symbol'
    d['symbol_col']=col
    d['symbols_total']=con.execute(f"select count(distinct {col}) from candles_1m").fetchone()[0]
    d['first_bar']=con.execute("select min(ts_utc) from candles_1m").fetchone()[0]
    d['last_bar']=con.execute("select max(ts_utc) from candles_1m").fetchone()[0]
    d['last_bar_kst']=con.execute("select max(CASE WHEN typeof(ts_utc)='integer' THEN datetime(ts_utc,'unixepoch','+9 hours') ELSE datetime(ts_utc,'+9 hours') END) from candles_1m").fetchone()[0]
    # today in KST = 2026-11-26 (UTC window 11-25T15:00 ~ 11-26T15:00)
    typ=con.execute("select typeof(ts_utc) from candles_1m limit 1").fetchone()[0]
    E0=int(datetime(2026,11,25,15,0,tzinfo=timezone.utc).timestamp()); E1=int(datetime(2026,11,26,15,0,tzinfo=timezone.utc).timestamp())
    E7=int(datetime(2026,11,19,15,0,tzinfo=timezone.utc).timestamp())
    if typ=='integer':
        tf="ts_utc>=? and ts_utc<?"; tf7="ts_utc>=?"
        w0,w1,w7=E0,E1,E7
        dayexpr="date(ts_utc,'unixepoch','+9 hours')"
    else:
        tf="ts_utc>=? and ts_utc<?"; tf7="ts_utc>=?"
        w0,w1,w7=datetime(2026,11,25,15,0,tzinfo=timezone.utc).strftime('%Y-%m-%dT%H:%M:%S'),datetime(2026,11,26,15,0,tzinfo=timezone.utc).strftime('%Y-%m-%dT%H:%M:%S'),datetime(2026,11,19,15,0,tzinfo=timezone.utc).strftime('%Y-%m-%dT%H:%M:%S')
        dayexpr="substr(datetime(ts_utc,'+9 hours'),1,10)"
    d['ts_type']=typ
    d['symbols_today']=con.execute(f"select count(distinct {col}) from candles_1m where {tf}",(w0,w1)).fetchone()[0]
    d['bars_today']=con.execute(f"select count(*) from candles_1m where {tf}",(w0,w1)).fetchone()[0]
    rows=con.execute(f"select {dayexpr} d, count(distinct {col}) s, count(*) b from candles_1m where {tf7} group by d order by d",(w7,)).fetchall()
    d['per_day']=[{'day':r[0],'symbols':r[1],'bars':r[2]} for r in rows]
    try:
        d['fetch_log_universe']=con.execute("select count(*) from fetch_log").fetchone()[0]
        d['fetch_log_max']=con.execute("select max(rowid) from fetch_log").fetchone()[0]
    except Exception: pass
    # surge events today (>=5% within 60m) — operational definition from post totals.surges_ge5
    try:
        d['surge_table_rows']=con.execute("select count(*) from sqlite_master where name like '%surge%'").fetchone()[0]
    except Exception: pass
    out['universe'][mk]=d
    con.close()

# forward ledger signals today
g3=json.load(open('ro/forward_trades_gen3.json')); zv=json.load(open('ro/forward_trades_zvol.json'))
def today_of(ts): return str(ts)[:10]
sig_today=[c for c in g3['closed'] if today_of(c.get('signal_bar_ts'))=='2026-11-26']
op_today=[o for o in g3['open'] if today_of(o.get('signal_bar_ts'))=='2026-11-26']
ent_today=[c for c in g3['closed']+g3['open'] if today_of(c.get('entry_ts'))=='2026-11-26']
out['forward_up']={
 'gen3':{'signals_total':g3['stats']['signals_detected'],'entries_total':g3['stats']['entries'],'no_fill_total':g3['stats']['no_fill'],
         'closed_total':g3['stats']['n_closed'],'wins_total':g3['stats']['wins'],'sum_pct_total':g3['stats']['sum_pnl_pct'],
         'open_now':len(g3['open']),
         'signals_today_from_closed_or_open':len(sig_today)+len(op_today),
         'entries_today':len(ent_today),
         'closed_today':len([c for c in g3['closed'] if today_of(c.get('exit_ts'))=='2026-11-26']),
         'no_fill_note':'no_fill 76건 중 보존 13건 — 오늘 no_fill 건수는 장부에 보존되지 않음'},
 'zvol':{'signals_total':zv['stats']['signals_detected'],'entries_total':zv['stats']['entries'],'closed_total':zv['stats']['n_closed'],
         'wins_total':zv['stats']['wins'],'sum_pct_total':zv['stats']['sum_pnl_pct'],'open_now':len(zv.get('open',[])),
         'signals_today':len([c for c in zv['closed'] if today_of(c.get('signal_bar_ts'))=='2026-11-26'])},
 'gen2':{'signals_total':0,'closed_total':0,'note':'규칙 미발화'}}
# signal receipt ledger
con=sqlite3.connect(f"file:{W}/scheduled-actions/📊-업비트-전진검증-채점/state/knowledge.db?mode=ro",uri=True)
out['up_signal_ledger']={'total':con.execute("select count(*) from signal_ledger").fetchone()[0],
 'today':con.execute("select count(*) from signal_ledger where trade_day='2026-11-26'").fetchone()[0],
 'by_label_today':dict(con.execute("select eval_label,count(*) from signal_ledger where trade_day='2026-11-26' group by eval_label").fetchall()),
 'by_label_all':dict(con.execute("select eval_label,count(*) from signal_ledger group by eval_label").fetchall()),
 'by_day':dict(con.execute("select trade_day,count(*) from signal_ledger group by trade_day order by trade_day").fetchall())}
con.close()
# KR
s16=json.load(open(f'{W}/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/forward_trades_kr_s16.json'))
vcp=json.load(open(f'{W}/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/forward_trades_kr_vcp.json'))
out['forward_kr']={
 's16':{'signals_total':s16['stats']['signals_detected'],'entries_total':s16['stats']['entries'],'no_fill_total':s16['stats']['no_fill'],
        'closed_total':s16['stats']['n_closed'],'open_now':len(s16['open']),'pending_entries':len(s16['pending']),
        'signals_today':len([p for p in s16['pending'] if p.get('signal_date')=='2026-11-26']),
        'open_signal_dates':dict(collections.Counter(o.get('signal_date') for o in s16['open']))},
 'vcp':{'signals_total':vcp['stats']['signals_detected'],'entries_total':vcp['stats']['entries'],'closed_total':vcp['stats']['n_closed'],
        'open_now':len(vcp['open']),'signals_today':len([o for o in vcp['open'] if o.get('signal_date')=='2026-11-26'])}}
# US
us=json.load(open(f'{W}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/forward_trades_gen16.json'))
wave=json.load(open(f'{W}/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/forward_trades_wave.json'))
out['forward_us']={
 'gen16':{'signals_total':us['stats']['signals_detected'],'entries_total':us['stats']['entries'],'no_fill_total':us['stats']['no_fill'],
          'closed_total':us['stats']['n_closed'],'wins_total':us['stats']['wins'],'sum_pct_total':us['stats']['sum_pnl_pct'],
          'open_now':len(us.get('open',[])),'expired_stale':us['stats'].get('expired_stale'),
          'signals_today':len([c for c in us['closed'] if str(c.get('signal_bar_ts'))[:10]=='2026-11-26'])},
 'wave':{'signals_total':wave['stats'].get('signals_detected'),'entries_total':wave['stats'].get('entries'),
         'closed_total':wave['stats'].get('n_closed'),'wins_total':wave['stats'].get('wins'),'sum_pct_total':wave['stats'].get('sum_pnl_pct'),
         'open_now':len(wave.get('open',[])),'signals_today':len([c for c in wave.get('closed',[]) if str(c.get('signal_bar_ts'))[:10]=='2026-11-26'])}}
# research shadow
con=sqlite3.connect(f'file:{W}/scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db?mode=ro',uri=True)
ps=con.execute("select market,lab,status,censored,count(*) from prod_signals group by market,lab,status,censored").fetchall()
out['research_shadow']={'rows':[{'market':r[0],'lab':r[1],'status':r[2],'censored':r[3],'n':r[4]} for r in ps]}
out['research_shadow']['by_market']={}
for mk in ('UP','KR','US'):
    tp=con.execute("select count(*) from prod_signals where market=? and lab=1",(mk,)).fetchone()[0]
    fp=con.execute("select count(*) from prod_signals where market=? and lab=0",(mk,)).fetchone()[0]
    cens=con.execute("select count(*) from prod_signals where market=? and lab is null and censored=1",(mk,)).fetchone()[0]
    tot=con.execute("select count(*) from prod_signals where market=?",(mk,)).fetchone()[0]
    today=con.execute("select count(*) from prod_signals where market=? and budget_day='2026-11-26'",(mk,)).fetchone()[0]
    out['research_shadow']['by_market'][mk]={'total':tot,'tp':tp,'fp':fp,'censored_or_unlabelled':cens,
        'precision':round(tp/(tp+fp),4) if (tp+fp) else None,'new_today':today,
        'last_signal':con.execute("select max(bar_ts) from prod_signals where market=?",(mk,)).fetchone()[0]}
con.close()
json.dump(out,open('p4.json','w'),ensure_ascii=False,indent=1,default=str)
print(json.dumps(out,ensure_ascii=False,indent=1)[:5000])
