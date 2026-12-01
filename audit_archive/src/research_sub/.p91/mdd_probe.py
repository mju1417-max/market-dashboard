import json, sys, itertools
sys.path.insert(0,'<WORKSPACE>/research')
from daily_report_generator import capital_curve, mdd_bases

LED='<WORKSPACE>/scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_gen3.json'
d=json.load(open(LED))
closed=d.get('closed') or []
print('closed rows', len(closed))
val=[r for r in closed if isinstance(r.get('pnl_pct'),(int,float))]
print('with pnl', len(val))
print('status set', set(r.get('status') for r in closed))
# full
res=mdd_bases(closed)
print('FULL', json.dumps(res))
# sort by exit epoch
val2=sorted(val, key=lambda r:(r.get('exit_ts_epoch') or 0))
for k in (0,1,2,3,4,5,6,8,10,12,15,20):
    sub=val2[:len(val2)-k] if k else val2
    r=mdd_bases(sub)
    print('drop_last_exit',k,'n',r['n'],'sum',r['sum_pct'],'lin',r['linear_dd_pct'],'cap',r['capital_mdd_pct'],'slot3',r['slot3_mdd_pct'])
