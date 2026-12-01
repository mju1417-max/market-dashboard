import sqlite3, json, os
WS='<WORKSPACE>'
p=f'{WS}/scheduled-actions/🔬-p78-shadow-전진/state/p78_shadow.db'
con=sqlite3.connect(f'file:{p}?mode=ro',uri=True); con.execute('PRAGMA query_only=ON')
q=lambda s: list(con.execute(s))
print('--- exits rows')
for r in q("select sig_id,exit_ts,reason,hold_min,net_pct,net_after_cost,recomputed_pct,origin from exits"): print(r)
print('--- notified'); [print(r) for r in q("select id,kind,market,sent_at from notified order by sent_at")]
print('--- notify_log'); [print(r) for r in q("select msg_id,ts,n_signals,n_exits,n_expired,api_ok,err from notify_log order by ts")]
print('--- ticks summary'); print(q("select count(*),min(run_at),max(run_at) from ticks"))
for r in q("select market,count(*),sum(n_signals),sum(n_settled),sum(n_expired),sum(n_pending),sum(n_pattern_candidates),sum(n_scored) from ticks group by 1"): print(r)
print('--- last 6 ticks UP')
for r in q("select tick_id,run_at,market,round_no,session_state,n_symbols_loaded,n_bars,n_pattern_candidates,n_scored,n_signals,n_expired,n_pending from ticks order by run_at desc limit 6"): print(r)
print('--- signals with actionability') 
for r in q("select status,actionable,actionable_reason,count(*) from signals group by 1,2,3"): print(r)
print('--- signals time range'); print(q("select min(created_at),max(created_at) from signals"))
print('--- SETTLED detail')
for r in q("select sig_id,market,symbol,status,entry_px,sim_entry_ts,notify_state,origin,late_sec from signals where status in ('SETTLED','PENDING_ENTRY','EXPIRED_NO_FILL')"): print(r)
con.close()
