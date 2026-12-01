import json, sys, re, itertools
sys.path.insert(0,'<WORKSPACE>/research')
from daily_report_generator import mdd_bases
ST='<WORKSPACE>/scheduled-actions/📊-업비트-전진검증-채점/state/'
cur=json.load(open(ST+'forward_trades_gen3.json')).get('closed') or []
arch=[json.loads(l) for l in open(ST+'forward_trades_closed_archive.jsonl') if l.strip()]
late=[r for r in arch if (r.get('archived_at') or '') > '2026-11-26T23:14']
print('dropped after 23:14', len(late))
cur_sorted=sorted(cur, key=lambda r:r['id'])
print('cur ids', cur_sorted[0]['id'], cur_sorted[-1]['id'])
# candidates: old = first N of current sorted by id, plus late
for N in (578,577,576,579,580,575):
    sub=cur_sorted[:N]+late
    r=mdd_bases(sub)
    print('N',N,'total',len(sub),'n',r['n'],'sum',r['sum_pct'],'lin',r['linear_dd_pct'],'cap',r['capital_mdd_pct'],'slot3',r['slot3_mdd_pct'])
# also: date-based (settled/exit before cutoff) from union
