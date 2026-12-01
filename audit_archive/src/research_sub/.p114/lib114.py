#!/usr/bin/env python3
"""P114 공통: 청산 재생, 비용, FIFO, 부트스트랩, AUC."""
import numpy as np

TPLV=[2,3,4,5,6]; SLLV=[2,3,4]
LBL=["fmax30","fmin30","fmax60","fmin60","fmax120","fmin120","ret60","ret120","entry","entry_vol"]+[f"ktp{x}" for x in TPLV]+[f"ksl{x}" for x in SLLV]
LI={n:i for i,n in enumerate(LBL)}

def load(mkt,pre="<WORKSPACE>/research/.p114/"):
    m=mkt.lower()
    F=np.load(pre+m+"_F.npy"); L=np.load(pre+m+"_L.npy")
    sym=np.load(pre+m+"_msym.npy"); day=np.load(pre+m+"_mday.npy"); ts=np.load(pre+m+"_mts.npy")
    names=[str(x) for x in np.load(pre+m+"_names.npy")]; fn=[str(x) for x in np.load(pre+m+"_fnames.npy")]
    return F,L,sym,day,ts,names,fn

def policy(L,tp=None,sl=None,hold=60):
    """gross %, 보수적 동시터치=손절. ktp/ksl은 진입 후 봉 오프셋."""
    n=len(L)
    ktp=L[:,LI[f"ktp{tp}"]] if tp else np.full(n,200)
    ksl=L[:,LI[f"ksl{sl}"]] if sl else np.full(n,200)
    ret_hold=L[:,LI[f"ret{hold}"]]*100
    tp_hit=(ktp<hold)&(ktp<ksl)
    sl_hit=(ksl<hold)&~(tp_hit)
    out=np.where(tp_hit,float(tp or 0),np.where(sl_hit,-float(sl or 0),ret_hold))
    code=np.where(tp_hit,0,np.where(sl_hit,1,2)).astype(np.int8)
    bars=np.where(tp_hit,ktp,np.where(sl_hit,ksl,hold)).astype(np.int16)
    return out,code,bars

POLICIES=[(tp,sl,h) for tp in TPLV for sl in [None,2,3,4] for h in (60,120)]

def fifo(sym,day,ts,mask,budget=10,slots=3,hold_min=60,cooldown=1800,cap_per_day=400):
    idx=np.flatnonzero(mask)
    if len(idx)==0: return idx
    order=idx[np.lexsort((ts[idx],day[idx]))]
    out=[]; per={}; busy=[]; last={}; seen={}
    for i in order:
        d=day[i]
        if seen.get(d,0)>=cap_per_day: continue
        seen[d]=seen.get(d,0)+1
        if per.get(d,0)>=budget: continue
        t=ts[i]
        busy=[b for b in busy if b>t]
        if len(busy)>=slots: continue
        k=sym[i]
        if t-last.get(k,-10**9)<cooldown: continue
        out.append(i); busy.append(t+hold_min*60); last[k]=t; per[d]=per.get(d,0)+1
    return np.array(out,dtype=np.int64)

def boot(vals,groups,B=3000,seed=11,lo=2.5,hi=97.5):
    if len(vals)<8: return None,None
    u,inv=np.unique(groups,return_inverse=True)
    if len(u)<3: return None,None
    s=np.bincount(inv,weights=vals); c=np.bincount(inv)
    rng=np.random.default_rng(seed); k=len(u)
    m=np.empty(B)
    for b in range(B):
        p=rng.integers(0,k,k); cc=c[p].sum(); m[b]=s[p].sum()/cc if cc else np.nan
    m=m[np.isfinite(m)]
    return float(np.percentile(m,lo)),float(np.percentile(m,hi))

def auc(x,y):
    ok=np.isfinite(x); x=x[ok]; y=y[ok]
    n1=int(y.sum()); n0=len(y)-n1
    if n1<10 or n0<10: return None
    order=np.argsort(x,kind="stable"); r=np.empty(len(x)); r[order]=np.arange(1,len(x)+1)
    return float((r[y].sum()-n1*(n1+1)/2)/(n1*n0))

def episode_ids(sym,ts,gap=7200):
    """같은 종목 2시간 내 판단은 같은 에피소드."""
    ep=np.zeros(len(sym),dtype=np.int64); e=0; last_sym=-1; last_ts=-10**18
    order=np.lexsort((ts,sym))
    ids=np.empty(len(sym),dtype=np.int64)
    prev_s=None; prev_t=None; cur=-1
    for i in order:
        if sym[i]!=prev_s or ts[i]-prev_t>gap:
            cur+=1
        ids[i]=cur; prev_s=sym[i]; prev_t=ts[i]
    return ids

def summ(vals,day,ep,sym=None,ts=None):
    if len(vals)==0: return {"n":0}
    d=dict(n=int(len(vals)),mean=round(float(vals.mean()),4),median=round(float(np.median(vals)),4),
           win=round(float((vals>0).mean()),3),sd=round(float(vals.std()),3))
    lo,hi=boot(vals,day); d["ci_day"]=[None if lo is None else round(lo,4),None if hi is None else round(hi,4)]
    lo,hi=boot(vals,ep); d["ci_ep"]=[None if lo is None else round(lo,4),None if hi is None else round(hi,4)]
    s=np.sort(vals)
    if len(s)>3: d["top3_excl"]=round(float(s[:-3].mean()),4)
    if len(s)>5: d["top5_excl"]=round(float(s[:-5].mean()),4)
    ud=np.unique(day)
    if len(ud)>2:
        dm=np.array([vals[day==u].mean() for u in ud])
        d["n_days"]=int(len(ud)); d["pos_days"]=int((dm>0).sum())
        d["day_means"]={str(x):round(float(v),3) for x,v in zip(ud,dm)}
        if len(ud)>5:
            worst=np.argsort(-dm)[:5]
            keep=np.ones(len(vals),bool)
            for k in worst: keep&= (day!=ud[k])
            if keep.sum()>0: d["top5day_excl"]=round(float(vals[keep].mean()),4)
    return d
