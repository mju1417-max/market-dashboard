import json, sys, re
sys.path.insert(0,'<WORKSPACE>/research')
from daily_report_generator import capital_curve, mdd_bases
ST='<WORKSPACE>/scheduled-actions/📊-업비트-전진검증-채점/state/'
cur=json.load(open(ST+'forward_trades_gen3.json')).get('closed') or []
arch=[json.loads(l) for l in open(ST+'forward_trades_closed_archive.jsonl') if l.strip()]
byid={}
for r in arch+cur: byid[r['id']]=r
def num(i):
    m=re.search(r'(\d+)$',i or ''); return int(m.group(1)) if m else 0
rows=sorted(byid.values(), key=lambda r:num(r['id']))
print('union',len(rows),'max id',max(num(r['id']) for r in rows))
best=[]
for K in range(1380, max(num(r['id']) for r in rows)+1):
    sub=[r for r in rows if num(r['id'])<=K]
    closed=[r for r in sub if r.get('status')=='closed']
    if not closed: continue
    res=mdd_bases(closed)
    line=(K,len(sub),len(closed),res['sum_pct'],res['linear_dd_pct'],res['slot3_mdd_pct'])
    if len(closed) in (586,587,588): print(line)
