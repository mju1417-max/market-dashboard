import json, sys, datetime
sys.path.insert(0,'<WORKSPACE>/research')
from daily_report_generator import capital_curve, mdd_bases
KST=datetime.timezone(datetime.timedelta(hours=9))
ST='<WORKSPACE>/scheduled-actions/📊-업비트-전진검증-채점/state/'
cur=json.load(open(ST+'forward_trades_gen3.json')).get('closed') or []
arch=[json.loads(l) for l in open(ST+'forward_trades_closed_archive.jsonl') if l.strip()]
byname={}
for r in arch+cur:
    byname[r['id']]=r
allrows=list(byname.values())
print('union', len(allrows))
def ep(s):
    if not s: return None
    try: return int(datetime.datetime.strptime(str(s)[:19],'%Y-%m-%dT%H:%M:%S').replace(tzinfo=KST).timestamp())
    except Exception:
        try: return int(datetime.datetime.strptime(str(s)[:19],'%Y-%m-%d %H:%M:%S').replace(tzinfo=KST).timestamp())
        except Exception: return None
def sel(cutoff=None, keep=600):
    rows=[r for r in allrows if r.get('status')=='closed' and isinstance(r.get('pnl_pct'),(int,float))]
    if cutoff:
        rows=[r for r in rows if (r.get('exit_ts_epoch') or 0)<=cutoff and (ep(r.get('exit_ts')) or 0)!=None]
    rows.sort(key=lambda r:(r.get('id')))
    if keep: rows=rows[-keep:]
    return rows
CUT=ep('2026-11-26T23:14:00')
for name,rows in (
    ('cut23:14 keep600', sel(CUT,600)),
    ('cut23:14 all', sel(CUT,None)),
    ('all closed', sel(None,None)),
    ('seed keep600', sel(None,600)),
):
    r=mdd_bases(rows)
    print(name,'n',r['n'],'sum',r['sum_pct'],'lin',r['linear_dd_pct'],'cap',r['capital_mdd_pct'],'slot3',r['slot3_mdd_pct'])
