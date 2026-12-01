import sys, json, time
sys.path.insert(0,"<WORKSPACE>/research")
import upbit_backfill as B
c=B.open_db(write=False); mk=B.markets_of(c)[:60]; c.close()
out=[]
w=B.collector_guard_wait(); 
if w>0: print("guard wait",round(w,1)); time.sleep(w)
for pace,label in ((0.111,"9req/s"),(0.143,"7req/s")):
    for cnt in (6,200):
        api=B.UpbitAPI(pace=pace); t0=time.time(); lat=[]
        for m in mk:
            t=time.monotonic(); page=api.candles(m,count=cnt); lat.append(time.monotonic()-t)
        el=time.time()-t0; lat.sort()
        r=dict(pace=pace,label=label,count=cnt,n=len(mk),elapsed_s=round(el,2),
               ms_med=round(1000*lat[len(lat)//2],1),ms_p90=round(1000*lat[int(len(lat)*.9)],1),
               n429=api.n_429,n_err=api.n_err, req_per_s=round(len(mk)/el,2))
        out.append(r); print(r, flush=True)
json.dump(dict(probe=out,at=time.strftime("%Y-%m-%d %H:%M:%S")),open("<WORKSPACE>/research/.bk18/priority_probe2.json","w"),ensure_ascii=False,indent=1)
