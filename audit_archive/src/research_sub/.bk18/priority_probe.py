import sys, json, time
sys.path.insert(0,"<WORKSPACE>/research")
import upbit_backfill as B
api=B.UpbitAPI(pace=0.111)
c=B.open_db(write=False)
mk=B.markets_of(c)[:60]
c.close()
res=[]
for cnt in (6,200):
    t0=time.time(); lat=[]
    for m in mk:
        t=time.monotonic(); page=api.candles(m,count=cnt); lat.append(time.monotonic()-t)
        assert page is not None
    el=time.time()-t0; lat.sort()
    res.append(dict(count=cnt,n=len(mk),elapsed_s=round(el,2),
                    ms_med=round(1000*lat[len(lat)//2],1),ms_p90=round(1000*lat[int(len(lat)*.9)],1),
                    total_req_today=api.n_req, n429=api.n_429))
    print(cnt, res[-1])
# 제안 조합 실측: 우선 80종목 count=6 + 나머지 222 count=6(순환분 짧게) 두 바퀴 = 302+302 req
json.dump(dict(probe=res, at=time.strftime("%Y-%m-%d %H:%M:%S")),open("<WORKSPACE>/research/.bk18/priority_probe.json","w"),ensure_ascii=False,indent=1)
