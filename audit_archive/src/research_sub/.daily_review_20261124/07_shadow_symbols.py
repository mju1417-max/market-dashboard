import sqlite3, json
WS='<WORKSPACE>'
p=f'{WS}/scheduled-actions/🔬-p78-shadow-전진/state/p78_shadow.db'
con=sqlite3.connect(f'file:{p}?mode=ro',uri=True); con.execute('PRAGMA query_only=ON')
rows=list(con.execute("select sig_id,market,symbol,status,gate,origin,late_sec,bar_confirm_ts,sim_entry_ts,entry_px from signals"))
print('total signals', len(rows))
from collections import Counter
print('by market', Counter(r[1] for r in rows))
print('symbols UP', sorted({r[2] for r in rows if r[1]=='UP'}))
print('symbols US', sorted({r[2] for r in rows if r[1]=='US'}))
print('--- US rows detail')
for r in rows:
    if r[1]=='US': print(r)
con.close()
