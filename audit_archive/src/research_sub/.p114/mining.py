#!/usr/bin/env python3
"""P114 — 규칙 발굴(dev) → OOS 1회. 초과수익 = 동일 분위(daykey) 전종목 평균 대비."""
import numpy as np, json, sys, time
sys.path.insert(0,"<WORKSPACE>/research/.p114")
from lib114 import *
MKT=sys.argv[1]
COST={"KR":0.40,"US":0.10}[MKT]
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
fmax60=L[:,LI["fmax60"]]*100
ev5=(fmax60>=5); ev3=(fmax60>=3)
ep=episode_ids(sym,ts)
# benchmark: 동일 daykey 전체 평균 gross (정책별)
def bench(gross,key):
    s=np.bincount(key,weights=np.where(np.isfinite(gross),gross,0),minlength=key.max()+2)
    c=np.bincount(key,weights=np.isfinite(gross).astype(float),minlength=key.max()+2)
    m=np.divide(s,c,out=np.zeros_like(s),where=c>0)
    return m[key]
res={"market":MKT,"cost":COST}
# --- 규칙 평가 함수
def evalrule(mask,pol,tag=""):
    g,code,bars=policy(L,*pol)
    bm=bench(g,day)
    ex=g-bm-COST
    d=dict(rule=tag,n_dev=int((mask&dev_m&filt).sum()),n_oos=int((mask&oos_m&filt).sum()))
    for nm,m in [("dev",mask&dev_m&filt),("oos",mask&oos_m&filt)]:
        if m.sum()<5:
            d[nm]=None; continue
        d[nm]=dict(mean=round(float(ex[m].mean()),4),raw=round(float(( g[m]-COST).mean()),4),
                   gross=round(float(g[m].mean()),4),bm=round(float(bm[m].mean()),4),
                   ev5=round(float(ev5[m].mean()*100),2),win=round(float((ex[m]>0).mean()),3))
    return d
# --- 단일 조건 격자 (dev에서만 문턱 선택)
QS=np.arange(5,100,5)
single=[]
g0,_,_=policy(L,4,None,120); bm0=bench(g0,day); ex0=g0-bm0-COST
print(MKT,"bench mean dev ex",round(float(ex0[dev_m&filt].mean()),4),flush=True)
for j,f in enumerate(fn):
    x=F[:,j]
    dv=x[dev_m&filt]
    if not np.isfinite(dv).any(): continue
    qs=np.unique(np.nanpercentile(dv,QS))
    for q in qs:
        for op in (">=","<="):
            mask=(x>=q) if op==">=" else (x<=q)
            nd=int((mask&dev_m&filt).sum())
            if nd<300: continue
            md=float(ex0[mask&dev_m&filt].mean())
            single.append((j,f,op,float(q),nd,md))
print("single tested",len(single),flush=True)
single.sort(key=lambda r:-r[5])
top=single[:40]
out_single=[]
for j,f,op,q,nd,md in top:
    mask=(F[:,j]>=q) if op==">=" else (F[:,j]<=q)
    d=evalrule(mask,(4,None,120),f"{f} {op} {q:.4g}")
    d["dev_sel_mean"]=round(md,4); out_single.append(d)
res["single_top"]=out_single
# OOS 양수 비율·부호 일치
pos=[d for d in out_single if d["oos"]]
res["single_summary"]=dict(tested=len(single),top=len(out_single),
    oos_positive=int(sum(1 for d in pos if d["oos"]["mean"]>0)),n=len(pos),
    sign_agree=int(sum(1 for d in pos if np.sign(d["oos"]["mean"])==np.sign(d["dev_sel_mean"]))))
# --- 상위 조건쌍
conds=[(j,f,op,q) for j,f,op,q,nd,md in single[:14]]
pairs=[]
for i in range(len(conds)):
    for k in range(i+1,len(conds)):
        j1,f1,o1,q1=conds[i]; j2,f2,o2,q2=conds[k]
        m1=(F[:,j1]>=q1) if o1==">=" else (F[:,j1]<=q1)
        m2=(F[:,j2]>=q2) if o2==">=" else (F[:,j2]<=q2)
        mask=m1&m2
        nd=int((mask&dev_m&filt).sum())
        if nd<150: continue
        md=float(ex0[mask&dev_m&filt].mean())
        pairs.append((j1,f1,o1,q1,j2,f2,o2,q2,nd,md))
pairs.sort(key=lambda r:-r[-1])
res["pair_tested"]=len(pairs)
out_pair=[]
for p in pairs[:25]:
    j1,f1,o1,q1,j2,f2,o2,q2,nd,md=p
    m1=(F[:,j1]>=q1) if o1==">=" else (F[:,j1]<=q1)
    m2=(F[:,j2]>=q2) if o2==">=" else (F[:,j2]<=q2)
    d=evalrule(m1&m2,(4,None,120),f"{f1} {o1} {q1:.4g} & {f2} {o2} {q2:.4g}")
    d["dev_sel_mean"]=round(md,4); out_pair.append(d)
res["pair_top"]=out_pair
res["pair_summary"]=dict(tested=len(pairs),top=len(out_pair),
    oos_positive=int(sum(1 for d in out_pair if d["oos"] and d["oos"]["mean"]>0)))
json.dump(res,open(f"<WORKSPACE>/research/.p114/{MKT}_stage2.json","w"),ensure_ascii=False,indent=1)
print("single top:")
for d in out_single[:10]:
    print("  ",d["rule"],"dev",d["dev_sel_mean"],"oos",d["oos"]["mean"] if d["oos"] else None,"n",d["n_dev"],d["n_oos"],"ev5",d["oos"]["ev5"] if d["oos"] else None)
print("pair top:")
for d in out_pair[:8]:
    print("  ",d["rule"],"dev",d["dev_sel_mean"],"oos",d["oos"]["mean"] if d["oos"] else None,"n",d["n_dev"],d["n_oos"])
