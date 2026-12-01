import json,urllib.request,urllib.error,time,statistics as st
from concurrent.futures import ThreadPoolExecutor
def fetch(m,cnt,retry=2):
    for a in range(retry+1):
        t0=time.monotonic()
        r=urllib.request.Request(f'https://api.upbit.com/v1/candles/minutes/1?market={m}&count={cnt}',headers={'User-Agent':'pickle-probe/1.0'})
        try:
            with urllib.request.urlopen(r,timeout=25) as f:
                b=f.read(); s=f.status
        except urllib.error.HTTPError as e:
            b=e.read(); s=e.code
        ms=(time.monotonic()-t0)*1000
        if s==200: return {'market':m,'status':s,'ms':round(ms),'bytes':len(b),'n':len(json.loads(b)),'tries':a+1}
        if s!=429: return {'market':m,'status':s,'ms':round(ms),'bytes':0,'n':0,'tries':a+1}
        time.sleep(0.4*(a+1))
    return {'market':m,'status':429,'ms':0,'bytes':0,'n':0,'tries':retry+1}
s=json.load(urllib.request.urlopen(urllib.request.Request('https://api.upbit.com/v1/market/all?isDetails=false',headers={'User-Agent':'p'})))
mks=[m['market'] for m in s if m['market'].startswith('KRW-')]
RATE=7.0  # req/s token bucket
def run(cnt):
    t0=time.monotonic(); rows=[]
    def job(i):
        # pace each request by index
        target=t0+i/RATE
        d=target-time.monotonic()
        if d>0: time.sleep(d)
        return fetch(mks[i],cnt)
    with ThreadPoolExecutor(max_workers=12) as ex:
        rows=list(ex.map(job,range(len(mks))))
    el=time.monotonic()-t0
    ok=[r for r in rows if r['status']==200]
    return {'count':cnt,'rate':RATE,'elapsed_s':round(el,1),'n_ok':len(ok),
            'n_429_final':sum(1 for r in rows if r['status']==429),
            'n_retried':sum(1 for r in rows if r['tries']>1),
            'ms_median':round(st.median([r['ms'] for r in rows]),0),
            'bars_total':sum(r['n'] for r in ok),'bytes_total':sum(r['bytes'] for r in rows)}
out={"probe_at":time.strftime("%Y-%m-%dT%H:%M:%S%z"),"markets":len(mks),"runs":[run(200)]}
json.dump(out,open('upbit_ratelimit_200.json','w'),ensure_ascii=False,indent=1)
print(json.dumps(out['runs'],ensure_ascii=False,indent=1))
