import json,urllib.request,urllib.error,time,statistics as st
from concurrent.futures import ThreadPoolExecutor
def one(args):
    m,cnt=args
    t0=time.monotonic()
    r=urllib.request.Request(f'https://api.upbit.com/v1/candles/minutes/1?market={m}&count={cnt}',headers={'User-Agent':'pickle-probe/1.0'})
    try:
        with urllib.request.urlopen(r,timeout=25) as f:
            b=f.read(); h=dict(f.headers); s=f.status
    except urllib.error.HTTPError as e:
        b=e.read(); h=dict(e.headers); s=e.code
    ms=(time.monotonic()-t0)*1000
    try: n=len(json.loads(b)); newest=json.loads(b)[0]['candle_date_time_kst']
    except Exception: n=0; newest=None
    return {'market':m,'status':s,'ms':round(ms),'bytes':len(b),'n':n,'newest':newest,'remaining':h.get('Remaining-Req')}
s=json.load(urllib.request.urlopen(urllib.request.Request('https://api.upbit.com/v1/market/all?isDetails=false',headers={'User-Agent':'p'})))
mks=[m['market'] for m in s if m['market'].startswith('KRW-')]
out={'probe_at':time.strftime('%Y-%m-%dT%H:%M:%S%z'),'markets':len(mks),'passes':[]}
for cnt,workers in ((8,6),(200,6)):
    t0=time.monotonic()
    with ThreadPoolExecutor(max_workers=workers) as ex:
        rows=list(ex.map(one,[(m,cnt) for m in mks]))
    el=time.monotonic()-t0
    ok=[r for r in rows if r['status']==200]
    out['passes'].append({'count':cnt,'workers':workers,'elapsed_s':round(el,1),
        'n_ok':len(ok),'n_429':sum(1 for r in rows if r['status']==429),
        'other_err':[ (r['market'],r['status']) for r in rows if r['status'] not in (200,429)][:5],
        'ms_median':round(st.median([r['ms'] for r in rows]),1),'ms_p95':round(sorted(r['ms'] for r in rows)[int(len(rows)*0.95)],1),
        'bytes_total':sum(r['bytes'] for r in rows),'bars_total':sum(r['n'] for r in rows),
        'remaining_min_seen':min(int(r['remaining'].split('min=')[1].split(';')[0]) for r in rows if r.get('remaining')),
        'stale_markets':sum(1 for r in ok if r['newest'] and r['newest']<'2026-11-18T20:40')})
json.dump(out,open('upbit_cycle.json','w'),ensure_ascii=False,indent=1)
print(json.dumps(out['passes'],ensure_ascii=False,indent=1))
