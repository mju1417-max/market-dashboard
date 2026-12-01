import sqlite3, json, os
WS='<WORKSPACE>'
p=f'{WS}/scheduled-actions/🔬-p78-shadow-전진/state/p78_shadow.db'
con=sqlite3.connect(f'file:{p}?mode=ro',uri=True); con.execute('PRAGMA query_only=ON')
q=lambda s: list(con.execute(s))
print('--- signals by market/status')
for r in q("select market,status,gate,count(*) from signals group by 1,2,3 order by 1,2,3"): print(r)
print('--- signals cols'); print([d[1] for d in q("pragma table_info(signals)")])
print('--- exits by market/reason')
for r in q("select market,reason,count(*),round(avg(net_after_cost),4) from exits group by 1,2"): print(r)
print('--- exit cols'); print([d[1] for d in q("pragma table_info(exits)")])
print('--- notified'); [print(r) for r in q("select kind,market,count(*) from notified group by 1,2")]
print('--- notify_log'); [print(r) for r in q("select msg_id,ts,n_signals,n_exits,n_expired,api_ok from notify_log order by ts")]
print('--- ticks summary'); print(q("select count(*),min(run_at),max(run_at) from ticks"))
print('--- ticks by market'); [print(r) for r in q("select market,count(*),sum(n_signals),sum(n_settled),sum(n_expired),sum(n_pending) from ticks group by 1")]
print('--- tick cols'); print([d[1] for d in q("pragma table_info(ticks)")])
con.close()

p2=f'{WS}/scheduled-actions/🔬-p1-p2-독립-shadow-전진/state/prospective_shadow.db'
con=sqlite3.connect(f'file:{p2}?mode=ro',uri=True); con.execute('PRAGMA query_only=ON')
print('===== prospective')
print('--- ledger cols'); print([d[1] for d in con.execute("pragma table_info(ledger)")])
for r in con.execute("select market,strategy_id,status,count(*) from ledger group by 1,2,3"): print(r)
print('--- exit_fills'); print([d[1] for d in con.execute("pragma table_info(exit_fills)")])
for r in con.execute("select * from exit_fills limit 3"): print(r)
print('--- ticks sum'); print(list(con.execute("select count(*),min(run_at),max(run_at),sum(signals_emitted),sum(entries_filled),sum(exits_filled) from ticks")))
print('--- meta'); [print(r) for r in con.execute("select * from meta")]
con.close()
