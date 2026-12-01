import sqlite3, json
WS='<WORKSPACE>'
p=f'{WS}/scheduled-actions/🔬-p1-p2-독립-shadow-전진/state/prospective_shadow.db'
con=sqlite3.connect(f'file:{p}?mode=ro',uri=True); con.execute('PRAGMA query_only=ON')
print('ledger cols', [d[1] for d in con.execute('pragma table_info(ledger)')])
for r in con.execute("select event_id,market,symbol,strategy_id,predicted_probability,fill_status,net_return,exit_reason,decision_at from ledger limit 12"): print(r)
print('--- exit_fills cols', [d[1] for d in con.execute('pragma table_info(exit_fills)')])
for r in con.execute("select * from exit_fills limit 6"): print(r)
print('--- ticks sum', con.execute("select count(*),min(run_at),max(run_at),sum(signals_emitted),sum(entries_filled),sum(exits_filled),sum(rule_candidates),sum(causality_violations) from ticks").fetchone())
print('--- rejections', list(con.execute("select stage,reason,count(*) from rejections group by 1,2")))
con.close()
