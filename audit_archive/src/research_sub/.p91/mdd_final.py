import json, sys, re
sys.path.insert(0,'<WORKSPACE>/research')
from daily_report_generator import mdd_bases, capital_curve
ST='<WORKSPACE>/scheduled-actions/📊-업비트-전진검증-채점/state/'
cur=json.load(open(ST+'forward_trades_gen3.json')).get('closed') or []
arch=[json.loads(l) for l in open(ST+'forward_trades_closed_archive.jsonl') if l.strip()]
late=[r for r in arch if (r.get('archived_at') or '') > '2026-11-26T23:14']
cur_sorted=sorted(cur, key=lambda r:r['id'])
win_2314=cur_sorted[:578]+late
full=arch+cur
def clean(rows):
    seen={}
    for r in rows:
        seen[r['id']]=r
    return list(seen.values())
res={
 'window_2314': mdd_bases(win_2314),
 'window_now': mdd_bases(cur),
 'full_history': mdd_bases(clean(full)),
 'n_full_closed': sum(1 for r in clean(full) if r.get('status')=='closed'),
 'n_arch': len(arch), 'n_cur': len(cur), 'n_late': len(late),
}
# sensitivity: 3-slot value by window size (last N closed, id order)
sens=[]
for N in (200,300,400,500,600,len(clean(full))):
    rows=clean(full)
    rows=[r for r in rows if r.get('status')=='closed' and isinstance(r.get('pnl_pct'),(int,float))]
    rows=sorted(rows,key=lambda r:r['id'])[-N:]
    m=mdd_bases(rows)
    sens.append({'N':N,'n':m['n'],'sum_pct':m['sum_pct'],'slot3_mdd_pct':m['slot3_mdd_pct'],'cap1_mdd_pct':m['capital_mdd_pct']})
res['slot3_by_window']=sens
print(json.dumps(res,ensure_ascii=False,indent=1))
