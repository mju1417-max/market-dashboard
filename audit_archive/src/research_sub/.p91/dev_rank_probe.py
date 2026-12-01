import json, random, statistics as st, hashlib, datetime
KST=datetime.timezone(datetime.timedelta(hours=9))
R='<WORKSPACE>/scheduled-actions/🔬-up-shadow-entry-gap-r2/state/'
gap=[json.loads(l) for l in open(R+'shadow_entry_gap.jsonl') if l.strip()]
ec=[json.loads(l) for l in open(R+'shadow_early_capture.jsonl') if l.strip()]
mat=[r for r in gap if r.get('matured') and r.get('pnl_pct') is not None]
print('GEN3 pool',len(gap),'matured',len(mat))
pos=sum(1 for r in mat if r['pnl_pct']>0)
print('positives',pos)
def recall_at(rows,k):
    top=sorted(rows,key=lambda r:r['_score'])[:k]
    hit=sum(1 for r in top if r['pnl_pct']>0)
    return hit, (hit/pos if pos else None), round(sum(r['pnl_pct'] for r in top)/k,4)
def setscore(rows,fn):
    for r in rows: r['_score']=fn(r)
    return rows
out={}
# (a) 기존 선정 순서(진입 순) — 장부 id 순
rows=[dict(r) for r in mat]
setscore(rows, lambda r: r['id'])
out['existing_order']={f'K{k}':recall_at(rows,k) for k in (1,3,5)}
# (c) 갭 단독(작을수록 우선)
rows=[dict(r) for r in mat]
setscore(rows, lambda r: r.get('gap_pct') if r.get('gap_pct') is not None else 99)
out['gap_asc']={f'K{k}':recall_at(rows,k) for k in (1,3,5)}
# (d) 거래대금 내림차순(대안 순위)
rows=[dict(r) for r in mat]
setscore(rows, lambda r: -(r.get('turnover_60m_krw') or 0))
out['turnover_desc']={f'K{k}':recall_at(rows,k) for k in (1,3,5)}
# (b) 무작위 기준선
random.seed(20261127)
base={k:[] for k in (1,3,5)}
for _ in range(2000):
    sh=mat[:]; random.shuffle(sh)
    for k in (1,3,5):
        hit=sum(1 for r in sh[:k] if r['pnl_pct']>0)
        base[k].append((hit, hit/pos, sum(r['pnl_pct'] for r in sh[:k])/k))
out['random']={f'K{k}':{'recall_p50':round(st.median([x[1] for x in v]),4),'pnl_mean':round(st.mean([x[2] for x in v]),4)} for k,v in base.items()}
# F pool
fm=[r for r in ec if r.get('matured') and r.get('pnl_pct') is not None]
print('F matured',len(fm),'pos',sum(1 for r in fm if r['pnl_pct']>0))
out['F']={'pool':len(ec),'matured':len(fm),'positives':sum(1 for r in fm if r['pnl_pct']>0),
          'mean_pct':round(st.mean([r['pnl_pct'] for r in fm]),4),
          'sum_pct':round(sum(r['pnl_pct'] for r in fm),4)}
out['GEN3']={'pool':len(gap),'matured':len(mat),'positives':pos,
             'mean_pct':round(st.mean([r['pnl_pct'] for r in mat]),4),
             'sum_pct':round(sum(r['pnl_pct'] for r in mat),4)}
print(json.dumps(out,ensure_ascii=False,indent=1))
json.dump(out,open('<WORKSPACE>/tmp/p91_dev_rank.json','w'),ensure_ascii=False,indent=1)
