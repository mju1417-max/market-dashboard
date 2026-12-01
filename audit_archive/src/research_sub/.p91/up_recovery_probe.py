import sqlite3, datetime, json, statistics as st
KST=datetime.timezone(datetime.timedelta(hours=9))
DB='<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db'
c=sqlite3.connect('file:'+DB+'?mode=ro',uri=True)
def ep(s): return int(datetime.datetime.strptime(s,'%Y-%m-%d %H:%M:%S').replace(tzinfo=KST).timestamp())
def k(ts): return datetime.datetime.fromtimestamp(int(ts),KST).strftime('%m-%d %H:%M')
out={}
lo,hi=ep('2026-11-27 04:00:00'),ep('2026-11-27 04:05:00')
rows=c.execute('select market,bar_ts,received_at from bar_receipts where received_at>=? and received_at<?',(lo,hi)).fetchall()
n=len(rows); mk=len(set(r[0] for r in rows))
lags=[r[2]-(r[1]+60) for r in rows]
on=[l for l in lags if l<=300]; bf=[l for l in lags if l>300]
out['recovery_burst']={'window_kst':['2026-11-27 04:00','2026-11-27 04:05'],'first_receipt_rows':n,'markets':mk,
 'bar_ts_range':[k(min(r[1] for r in rows)),k(max(r[1] for r in rows))],
 'on_time_le300':len(on),'backfill_gt300':len(bf),
 'lag_p50':st.median(lags),'lag_min':min(lags),'lag_max':max(lags)}
# gap window bars only (bar produced during outage 22:49-04:02)
gap0,gap1=ep('2026-11-26 22:49:00'),ep('2026-11-27 04:03:00')
gap=[l for r,l in zip(rows,lags) if gap0<=r[1]<gap1]
out['recovery_burst']['gap_window_bars']={'n':len(gap),'on_time_le300':sum(1 for l in gap if l<=300),'backfill_gt300':sum(1 for l in gap if l>300)}
# per-minute receipts after fix
hits=[]
for m,cnt in c.execute("select strftime('%H:%M',received_at,'unixepoch','+9 hours'),count(*) from bar_receipts where received_at>=? group by 1 order by 1",(ep('2026-11-27 04:00:00'),)):
    hits.append((m,cnt))
out['receipts_per_minute_from_0400']=hits[:12]
# DB totals (offline, one-off)
out['db_now']={'candles_1m_rows':c.execute('select count(*) from candles_1m').fetchone()[0],
 'symbols':c.execute('select count(distinct market) from candles_1m').fetchone()[0],
 'bar_receipts':c.execute('select count(*) from bar_receipts').fetchone()[0],
 'max_ts_kst':c.execute('select max(ts_kst) from candles_1m').fetchone()[0],
 'fetch_log_sum':c.execute('select sum(candles_saved),count(*) from fetch_log').fetchone()[0]}
print(json.dumps(out,ensure_ascii=False,indent=1))
