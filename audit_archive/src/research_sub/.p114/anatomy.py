#!/usr/bin/env python3
"""P114 — 급등 사건 해부: 사건 직전 상태 vs 대조, 분위별 사건률, 경로 비대칭."""
import numpy as np, json, sys
sys.path.insert(0,"<WORKSPACE>/research/.p114")
from lib114 import *
MKT=sys.argv[1]
F,L,sym,day,ts,names,fn=load(MKT)
n=len(F)
kst=ts+9*3600
dnum=(kst//86400) if MKT=="KR" else (ts//86400)
import datetime as dt
daymap={int(d):str(dt.date(1970,1,1)+dt.timedelta(days=int(d))) for d in np.unique(dnum)}
dstr=np.array([daymap[int(d)] for d in dnum])
if MKT=="KR":
    DEV=["2026-11-11","2026-11-12","2026-11-13","2026-11-16","2026-11-17","2026-11-18","2026-11-19"]
    OOS=["2026-11-20","2026-11-23","2026-11-24","2026-11-25","2026-11-26","2026-11-27"]
else:
    DEV=["2026-11-11","2026-11-12","2026-11-13","2026-11-16","2026-11-17","2026-11-18"]
    OOS=["2026-11-19","2026-11-20","2026-11-23","2026-11-24","2026-11-25","2026-11-27"]
dev_m=np.isin(dstr,DEV); oos_m=np.isin(dstr,OOS)
price=L[:,LI["entry"]]; evv=L[:,LI["entry_vol"]]
filt=(price>=(1000 if MKT=="KR" else 1.0))&(evv>0)
fmax60=L[:,LI["fmax60"]]*100; fmin60=L[:,LI["fmin60"]]*100
ev5=(fmax60>=5); ev3=(fmax60>=3)
ep=episode_ids(sym,ts)
res={"market":MKT,"n":int(filt.sum())}
# 사건 에피소드 수(중복 제거)
for tag,m in [("dev",dev_m&filt),("oos",oos_m&filt)]:
    res[f"episodes_{tag}"]=dict(ev3=int(len(np.unique(ep[m&ev3]))),ev5=int(len(np.unique(ep[m&ev5]))),
                                bars5=int((m&ev5).sum()),base5=round(float(ev5[m].mean()*100),2))
# 특징별 사건-대조 대비
tab=[]
for j,f in enumerate(fn):
    x=F[:,j]
    md=dev_m&filt
    a=auc(x[md],ev5[md]); b=auc(x[oos_m&filt],ev5[oos_m&filt])
    me=np.nanmedian(x[md&ev5]); mc=np.nanmedian(x[md&~ev5])
    tab.append(dict(feature=f,med_event=round(float(me),4),med_control=round(float(mc),4),
                    auc_dev=None if a is None else round(a,3),auc_oos=None if b is None else round(b,3)))
tab.sort(key=lambda r: -abs((r["auc_oos"] or 0.5)-0.5))
res["feature_event_gap"]=tab
# 상위 특징 8개 분위별 사건률 + 평균 fmax/TP4선행/SL3선행
topf=[r["feature"] for r in tab[:8]]
dec={}
for f in topf:
    j=fn.index(f); x=F[:,j]
    edges=np.unique(np.nanpercentile(x[dev_m&filt],np.arange(0,101,10)))
    out=[]
    for k in range(len(edges)-1):
        m=(x>=edges[k])&(x<edges[k+1]) if k<len(edges)-2 else (x>=edges[k])
        for tag,mm in [("dev",dev_m),("oos",oos_m)]:
            s=m&mm&filt
            if s.sum()<50: continue
            out.append(dict(bin=k,tag=tag,lo=round(float(edges[k]),4),hi=round(float(edges[k+1]),4) if k<len(edges)-2 else None,
                            n=int(s.sum()),ev5=round(float(ev5[s].mean()*100),2),fmax=round(float(fmax60[s].mean()),2),
                            fmin=round(float(fmin60[s].mean()),2)))
    dec[f]=out
res["deciles"]=dec
# 경로 비대칭: 사건 vs 전체
def path(mask):
    g4,_,_=policy(L,4,None,120); c3,_,_=policy(L,3,None,120)
    tp4=(g4[mask]>=3.999).mean(); sl3=(c3[mask]<=-2.999).mean()
    return dict(n=int(mask.sum()),tp4_first=round(float(tp4*100),1),sl3_first=round(float(sl3*100),1),
                mean_fmax60=round(float(fmax60[mask].mean()),2),mean_fmin60=round(float(fmin60[mask].mean()),2))
res["path_all_oos"]=path(oos_m&filt)
res["path_event_oos"]=path(oos_m&filt&ev5)
res["path_control_oos"]=path(oos_m&filt&~ev5)
# 시간대별 사건
todm=F[:,fn.index("tod_min")]
bins=np.arange(0,400,30)
hist=[]
for b0 in bins:
    m=(todm>=b0)&(todm<b0+30)&oos_m&filt
    if m.sum()<200: continue
    hist.append(dict(tod=int(b0),n=int(m.sum()),ev5=round(float(ev5[m].mean()*100),2),ev3=round(float(ev3[m].mean()*100),2)))
res["tod_oos"]=hist
# 사건의 상위 3종목 집중도
m5=oos_m&filt&ev5
u,c=np.unique(sym[m5],return_counts=True)
order=np.argsort(-c)[:10]
res["event_top_symbols"]=[(names[int(u[k])],int(c[k])) for k in order]
res["event_symbols"]=int(len(u))
json.dump(res,open(f"<WORKSPACE>/research/.p114/{MKT}_anatomy.json","w"),ensure_ascii=False,indent=1)
print(MKT,"anatomy done"); print(res["episodes_oos"]); print(res["path_event_oos"],res["path_control_oos"])
for r in tab[:6]: print("  ",r)
