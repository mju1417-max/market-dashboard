#!/usr/bin/env python3
"""P114 — 후보 심층: FIFO 실제집행, 청산 24종, CI(일/에피소드), 상위제외, 비용·슬롯 민감도."""
import numpy as np, json, sys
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
ep=episode_ids(sym,ts)
didx=np.array([int(d.split('-')[2])*100+int(d.split('-')[1])*31+int(d.split('-')[0])%100 for d in dstr],dtype=np.int32)
fmax60=L[:,LI["fmax60"]]*100; ev5=(fmax60>=5)

def bench(g,key):
    s=np.bincount(key,weights=np.where(np.isfinite(g),g,0),minlength=key.max()+2)
    c=np.bincount(key,weights=np.isfinite(g).astype(float),minlength=key.max()+2)
    m=np.divide(s,c,out=np.zeros_like(s),where=c>0); return m[key]

def mask_of(spec):
    m=np.ones(n,bool)
    for c in spec:
        j=fn.index(c["f"]); x=F[:,j]
        m&= (x>=c["q"]) if c["op"]==">=" else (x<=c["q"])
    return m

_PC={}
def _pol(tp,sl,hold):
    k=(tp,sl,hold)
    if k not in _PC:
        g,code,bars=policy(L,tp,sl,hold); _PC[k]=(g,code,bars,bench(g,day))
    return _PC[k]

def run(mask,tp,sl,hold,cost,slots=3,budget=10,cooldown=1800,detail=True):
    g,code,bars,bm=_pol(tp,sl,hold)
    net=g-cost
    sel=fifo(sym,didx,ts,mask&filt,budget=budget,slots=slots,hold_min=hold,cooldown=cooldown)
    d={"policy":f"TP{tp or 0}/SL{sl or 0}/{hold}","n_sel":int(len(sel))}
    for tag,per in [("dev",dev_m),("oos",oos_m)]:
        s=sel[per[sel]]
        if len(s)<5: d[tag]=None; continue
        r=summ(net[s],dstr[s],ep[s])
        r["excess"]=summ(net[s]-bm[s],dstr[s],ep[s])
        r["raw_gross"]=round(float(g[s].mean()),4)
        r["ev5"]=round(float(ev5[s].mean()*100),2)
        d[tag]=r
    return d

stage2=json.load(open(f"<WORKSPACE>/research/.p114/{MKT}_stage2.json"))
# 후보: OOS 양수 & n>=300 (single/pair) 상위 + dev 최상위 2개
cands=[]
for kind in ["single_top","pair_top"]:
    for d in stage2[kind]:
        if d["oos"] and d["n_oos"]>=300 and d["oos"]["mean"]>0:
            cands.append((kind,d["rule"],d["dev_sel_mean"],d["oos"]["mean"],d["n_oos"]))
for d in stage2["single_top"][:2]+stage2["pair_top"][:2]:
    cands.append(("devbest",d["rule"],d["dev_sel_mean"],d["oos"]["mean"] if d["oos"] else None,d["n_oos"]))
seen=set(); cands=[c for c in cands if not (c[1] in seen or seen.add(c[1]))]
print(MKT,"candidates",len(cands))
def parse(rule):
    out=[]
    for part in rule.split(" & "):
        toks=part.split(); out.append(dict(f=toks[0],op=toks[1],q=float(toks[2])))
    return out
# dev 청산 선택 → OOS 1회
results=[]
for kind,rule,dm,om,no in cands:
    spec=parse(rule); mask=mask_of(spec)&filt
    if mask.sum()<100: continue
    # dev에서 정책 선택
    best=None
    for tp,sl,hold in POLICIES:
        r=run(mask,tp,sl,hold,COST)
        if r["dev"] is None: continue
        if r["dev"]["n"]<30: continue
        sc=r["dev"]["mean"]
        if best is None or sc>best[0]: best=(sc,tp,sl,hold,r)
    if best is None: continue
    sc,tp,sl,hold,r=best
    rec=dict(kind=kind,rule=rule,mask_n=int(mask.sum()),dev_excess=dm,oos_excess_stage2=om,
             chosen=r["policy"],dev=r["dev"],oos=r["oos"])
    # OOS 민감도 (고정 정책으로)
    sens={}
    for cost in [round(COST*0.6,3),COST,round(COST*1.5,3)]:
        rr=run(mask,tp,sl,hold,cost)
        sens[f"cost_{cost}"]={k:(rr[k]["mean"] if rr[k] else None) for k in ["dev","oos"]}
    for slots in [1,2,3,5]:
        rr=run(mask,tp,sl,hold,COST,slots=slots)
        sens[f"slots_{slots}"]={k:(rr[k]["mean"] if rr[k] else None) for k in ["dev","oos"]}
    for bud in [5,10,20,50]:
        rr=run(mask,tp,sl,hold,COST,budget=bud)
        sens[f"budget_{bud}"]={k:(rr[k]["mean"] if rr[k] else None) for k in ["dev","oos"]}
    rec["sensitivity"]=sens
    results.append(rec)
    o=r["oos"]
    print(" ",kind,rule,"| dev ex",dm,"| chosen",r["policy"],"| dev n",r["dev"]["n"] if r["dev"] else None,
          "| oos n",o["n"] if o else None,"oos net",o["mean"] if o else None,"ci",o["ci_ep"] if o else None,flush=True)
json.dump(dict(market=MKT,cost=COST,candidates=results),
          open(f"<WORKSPACE>/research/.p114/{MKT}_deepdive.json","w"),ensure_ascii=False,indent=1)
print("saved",len(results))
