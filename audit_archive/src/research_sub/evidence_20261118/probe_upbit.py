import json,urllib.request,urllib.error,time,statistics as st,sys
def get(u):
    t0=time.monotonic()
    r=urllib.request.Request(u,headers={'User-Agent':'pickle-probe/1.0'})
    try:
        with urllib.request.urlopen(r,timeout=25) as f:
            b=f.read(); return f.status, dict(f.headers), b, (time.monotonic()-t0)*1000
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers), e.read(), (time.monotonic()-t0)*1000
def rem(h): return h.get('Remaining-Req') or h.get('remaining-req')
s,h,b,ms=get('https://api.upbit.com/v1/market/all?isDetails=false')
mks=[m['market'] for m in json.loads(b) if m['market'].startswith('KRW-')]
res={'probe_at':time.strftime('%Y-%m-%dT%H:%M:%S%z'),'markets':len(mks),'rounds':[]}
for cnt in (10,200):
    rows=[]
    for m in mks[:20]:
        s,h,b,ms=get(f'https://api.upbit.com/v1/candles/minutes/1?market={m}&count={cnt}')
        try: d=json.loads(b); n=len(d); newest=d[0]['candle_date_time_kst']; oldest=d[-1]['candle_date_time_kst']
        except Exception: n=0; newest=oldest=None
        rows.append({'market':m,'status':s,'ms':round(ms),'bytes':len(b),'n':n,'newest':newest,'oldest':oldest,'remaining':rem(h)})
    oks=[r for r in rows if r['status']==200]
    res['rounds'].append({'count':cnt,'n_req':len(rows),'n_ok':len(oks),
        'ms_mean':round(st.mean(r['ms'] for r in rows),1),'ms_median':round(st.median(r['ms'] for r in rows),1),
        'ms_max':max(r['ms'] for r in rows),'bytes_total':sum(r['bytes'] for r in rows),
        'bytes_mean':round(st.mean(r['bytes'] for r in rows)),
        'status_429':sum(1 for r in rows if r['status']==429),
        'remaining_first':rows[0]['remaining'],'remaining_last':rows[-1]['remaining'],
        'spans_min_median':round(st.median([ (__import__('datetime').datetime.fromisoformat(r['newest'])-__import__('datetime').datetime.fromisoformat(r['oldest'])).total_seconds()/60 for r in oks if r['n']>1]),1) if oks else None,
        'rows':rows})
# 'to' semantics test: count=5 with to = 30 minutes ago
import datetime
now=datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=9))).replace(second=0,microsecond=0)
to=(now-datetime.timedelta(minutes=30)).strftime('%Y-%m-%dT%H:%M:%S')
m=mks[0]
s,h,b,ms=get(f'https://api.upbit.com/v1/candles/minutes/1?market={m}&count=5&to={to}')
d=json.loads(b)
res['to_test']={'market':m,'to':to,'requested_at_kst':now.isoformat(),'status':s,
  'candles':[x['candle_date_time_kst'] for x in d]}
json.dump(res,open('upbit_probe.json','w'),ensure_ascii=False,indent=1)
print(json.dumps({k:v for k,v in res.items() if k!='rounds'},ensure_ascii=False)[:500])
for r in res['rounds']:
    print({k:v for k,v in r.items() if k!='rows'})
