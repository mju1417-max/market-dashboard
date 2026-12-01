#!/usr/bin/env python3
"""P114 — KR/US 전수 역추출: 센서스 → 무조건부 EV → 특징 AUC → 규칙 발굴(dev) → OOS 1회."""
import numpy as np, json, sys, time
sys.path.insert(0,"<WORKSPACE>/research/.p114")
from lib114 import *

MKT=sys.argv[1]; STAGE=sys.argv[2] if len(sys.argv)>2 else "all"
COST={"KR":0.40,"US":0.10}[MKT]
F,L,sym,day,ts,names,fn=load(MKT)
n=len(F)
# day index & date
kst=ts+9*3600
dnum=(kst//86400) if MKT=="KR" else (ts//86400)
d0=dnum.min()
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
# tradability filters
price=L[:,LI["entry"]]; ev=L[:,LI["entry_vol"]]
filt=(price>=(1000 if MKT=="KR" else 1.0))&(ev>0)
print(MKT,"rows",n,"dev",int((dev_m&filt).sum()),"oos",int((oos_m&filt).sum()),flush=True)
fmax60=L[:,LI["fmax60"]]*100; fmax30=L[:,LI["fmax30"]]*100
ev3=(fmax60>=3); ev5=(fmax60>=5); ev3_30=(fmax30>=3)
ep=episode_ids(sym,ts)

out={"market":MKT,"rows":int(n),"tradable":int(filt.sum()),"dev_days":DEV,"oos_days":OOS,
     "cost_used":COST}
# census per day
days=sorted(set(dstr[filt]))
cens={}
for d in days:
    m=filt&(dstr==d)
    cens[d]=dict(rows=int(m.sum()),symbols=int(len(np.unique(sym[m]))),
                 ev3=round(float(ev3[m].mean()*100),2),ev5=round(float(ev5[m].mean()*100),2))
out["census"]=cens
# base rates
for tag,m in [("dev",dev_m&filt),("oos",oos_m&filt),("all",filt)]:
    out[f"base_{tag}"]=dict(n=int(m.sum()),event3=round(float(ev3[m].mean()*100),2),
        event5=round(float(ev5[m].mean()*100),2),event3_30=round(float(ev3_30[m].mean()*100),2),
        mean_fmax60=round(float(fmax60[m].mean()),3),mean_fmin60=round(float((-L[m,LI['fmin60']]*100).mean()),3),
        mean_ret60=round(float(L[m,LI['ret60']].mean()*100),3),
        symbols=int(len(np.unique(sym[m]))),episodes=int(len(np.unique(ep[m]))))
# unconditional exits
uncond={}
for tp,sl,h in POLICIES:
    g,_,_=policy(L,tp,sl,h)
    for cname,cost in [("base",COST)]+[("lo",COST*0.6),("hi",COST*1.5)]:
        net=g-cost
        uncond[f"TP{tp or 0}_SL{sl or 0}_{h}_{cname}"]=round(float(net[oos_m&filt].mean()),4)
out["uncond_oos"]=uncond
# feature AUC (event5_60, event3_60)
aucs=[]
for j,f in enumerate(fn):
    x=F[:,j]
    aucs.append(dict(feature=f,auc_dev=auc(x[dev_m&filt],ev5[dev_m&filt]),
                     auc_oos=auc(x[oos_m&filt],ev5[oos_m&filt]),
                     auc3_oos=auc(x[oos_m&filt],ev3[oos_m&filt])))
aucs.sort(key=lambda r:-(r["auc_oos"] or 0))
out["feature_auc"]=aucs
json.dump(out,open(f"<WORKSPACE>/research/.p114/{MKT}_stage1.json","w"),ensure_ascii=False,indent=1)
print(MKT,"stage1 done",flush=True)
print("base oos",out["base_oos"])
print("top auc",[(r["feature"],round(r["auc_oos"],3) if r["auc_oos"] else None) for r in aucs[:8]])
