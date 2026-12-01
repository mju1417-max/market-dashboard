#!/usr/bin/env python3
"""P99 D-변형: 'daypos'를 (당일 고가-저가) 내 위치로 해석했을 때의 동일 조건 재현.
brief의 daypos 표기가 range_pos(60봉 범위)인지 당일 범위 위치인지 불명확해 두 해석을 모두 측정한다."""
import json, sqlite3, numpy as np, datetime as dt
from zoneinfo import ZoneInfo
DB = "<WORKSPACE>/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db"
ET = ZoneInfo("America/New_York")
c = sqlite3.connect("file:" + DB + "?mode=ro", uri=True)
rows = c.execute("select symbol,ts_utc,high,low,close,volume from candles_1m where ts_utc>=? order by symbol,ts_utc",
                 (int(dt.datetime(2026,11,22,tzinfo=dt.timezone.utc).timestamp()),)).fetchall()
c.close()
by = {}
for s,ts,h,l,cl,v in rows: by.setdefault(s,[]).append((ts,h,l,cl,v))
ev = 0; per = {}; fwd = {10: [], 30: [], 60: []}
for s,arr in by.items():
    if len(arr) < 130: continue
    ts = np.array([a[0] for a in arr]); h=np.array([a[1] for a in arr],float)
    l=np.array([a[2] for a in arr],float); cl=np.array([a[3] for a in arr],float)
    v=np.array([a[4] for a in arr],float)
    ets=[dt.datetime.fromtimestamp(int(t),dt.timezone.utc).astimezone(ET) for t in ts]
    reg=np.array([(x.hour*60+x.minute)>=570 and (x.hour*60+x.minute)<=960 for x in ets])
    day=np.array([x.date().isoformat() for x in ets])
    r1=np.diff(np.log(np.maximum(cl,1e-12))); pv1=np.concatenate([[0],np.cumsum(r1)]); pv2=np.concatenate([[0],np.cumsum(r1*r1)])
    tv=cl*v; pv=np.concatenate([[0],np.cumsum(tv)])
    L=len(arr)
    for k in range(120,L):
        if not reg[k] or cl[k]<1.0: continue
        if day[k] != day[k-1]: pass
        sa=max(k-60,0); n=max(k-sa,1); m=(pv1[k]-pv1[sa])/n; s60=np.sqrt(max((pv2[k]-pv2[sa])/n-m*m,0))
        sa15=max(k-15,0); n15=max(k-sa15,1); m15=(pv1[k]-pv1[sa15])/n15; s15=np.sqrt(max((pv2[k]-pv2[sa15])/n15-m15*m15,0))
        vc=s15/max(s60,1e-6)
        d0=k
        while d0>0 and day[d0-1]==day[k]: d0-=1
        dh=h[d0:k+1].max(); dl=l[d0:k+1].min()
        daypos=(cl[k]-dl)/max(dh-dl,1e-9)
        wh=h[k-59:k+1].max(); dist=cl[k]/wh-1
        tv60=pv[k+1]-pv[k-59]
        if tv60<1e5: continue
        if dist<=-0.0303 and daypos>=0.614 and vc<=0.761:
            ev+=1; per[day[k]]=per.get(day[k],0)+1
            for hz in (10,30,60):
                j=k+hz
                if j<L and day[j]==day[k]: fwd[hz].append(cl[j]/cl[k]-1)
res={"interpretation":"daypos = 당일(ET) 고가-저가 범위 내 위치","events_total":ev,"by_day":per,
     "fwd":{str(k):{"n":len(v),"mean_pct":round(float(np.mean(v)*100),4) if v else None} for k,v in fwd.items()}}
json.dump(res,open("<WORKSPACE>/research/.p99_up_micro/us_posthoc_daypos.json","w"),ensure_ascii=False,indent=1)
print(json.dumps(res,ensure_ascii=False,indent=1))
