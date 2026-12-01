import sys, json, numpy as np
sys.path.insert(0,'<WORKSPACE>/research/.evo_20261124_track2')
from lib import *
from collections import Counter

d=load_gen3()
closed=[t for t in d['closed'] if t.get('pnl_pct') is not None and t.get('entry_ts_epoch')]
print('closed with pnl+entry:',len(closed))
rows=[]
for t in closed:
    bars=up_sym_bars(t['symbol'])
    ep=t['entry_ts_epoch']; px=t['entry_price']; end=ep+7200
    win=bars_between(bars, ep, end)
    n=len(win)
    exp=t['exit_price']
    # replay identically: SL/TP first, else last close in (entry, entry+7200]
    actual=win[-1][4] if win else None
    rep=None if actual is None else pnl_pct(px, actual)
    rows.append(dict(id=t['id'], sym=t['symbol'], nbars=n, expect=exp, actual=actual,
                     rep=rep, ledger=t['pnl_pct'], reason=t['exit_reason'],
                     day=kst_day(ep), entry_ep=ep, hold=t.get('hold_sec')))
ok=[r for r in rows if r['rep'] is not None and abs(r['rep']-r['ledger'])<0.01]
print('reproductions within 0.01pp:',len(ok),'/',len(rows))
bad=[r for r in rows if r not in ok]
print('mismatch:',len(bad))
for r in bad[:10]: print(r)
c=Counter(r['reason'] for r in rows); print(c)
print('bars per trade: min/med/max', min(r['nbars'] for r in rows), np.median([r['nbars'] for r in rows]), max(r['nbars'] for r in rows))
print('zero-bar trades:', sum(1 for r in rows if r['nbars']==0), 'short(<60):', sum(1 for r in rows if r['nbars']<60))
print('days:', sorted(set(r['day'] for r in rows)))
print('max entry', max(r['entry_ep'] for r in rows), 'min', min(r['entry_ep'] for r in rows))
jdump(dict(n=len(rows), reproduced=len(ok), reasons=dict(c),
            zero_bars=sum(1 for r in rows if r['nbars']==0),
            short60=sum(1 for r in rows if r['nbars']<60),
            mismatch=[r for r in bad][:20]), 'repro.json')
