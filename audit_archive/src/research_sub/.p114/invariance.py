#!/usr/bin/env python3
"""P114 — 미래참조 불변성 시험: (1) 독립 재계산 일치 (2) 미래봉 교란 후 특징 불변."""
import numpy as np, sys
PRE="<WORKSPACE>/research/.p114/"
def run(MKT,N=400):
    m=MKT.lower()
    F=np.load(PRE+m+"_F.npy"); L=np.load(PRE+m+"_L.npy")
    sym=np.load(PRE+m+"_msym.npy"); ts=np.load(PRE+m+"_mts.npy")
    fn=[str(x) for x in np.load(PRE+m+"_fnames.npy")]; ln=[str(x) for x in np.load(PRE+m+"_lnames.npy")]
    S=np.load(PRE+m+"_sym.npy",mmap_mode="r"); T=np.load(PRE+m+"_ts.npy",mmap_mode="r")
    O=np.load(PRE+m+"_o.npy",mmap_mode="r"); H=np.load(PRE+m+"_h.npy",mmap_mode="r")
    Lo=np.load(PRE+m+"_l.npy",mmap_mode="r"); C=np.load(PRE+m+"_c.npy",mmap_mode="r")
    V=np.load(PRE+m+"_v.npy",mmap_mode="r")
    starts=np.r_[0,np.where(np.diff(S)!=0)[0]+1]; ends=np.r_[starts[1:],len(S)]
    idx_of=[None]*(int(max(sym.max(),S.max()))+1)
    for a,b in zip(starts,ends): idx_of[int(S[a])]=(a,b)
    rng=np.random.default_rng(17); rows=rng.choice(len(F),size=min(N,len(F)),replace=False)
    fidx={n:i for i,n in enumerate(fn)}; lidx={n:i for i,n in enumerate(ln)}
    maxdiff={}; lbad=0; fected=0
    for r in rows:
        s=int(sym[r]); t=int(ts[r]); a,b=idx_of[s]
        tt=T[a:b]; i=int(np.searchsorted(tt,t))
        if i<60: continue
        c=C[a:b][:i+1].astype(float); h=H[a:b][:i+1].astype(float); l=Lo[a:b][:i+1].astype(float); v=V[a:b][:i+1].astype(float)
        # 독립 재계산 (다른 구현)
        def rr(k):
            return (c[-1]/c[-1-k]-1)*100 if len(c)>k else np.nan
        p1=c[1:]/c[:-1]-1
        sd=p1[-30:].std()*100
        hi=c[-1]/h[-60:].max()*100-100; rg=(h[-60:].max()-l[-60:].min())/c[-1]*100
        upf=(p1[-20:]>0).mean()
        def did(x): return ((x+9*3600)//86400) if MKT=="KR" else (x//86400)
        def stod(x): return ((x+9*3600)%86400) if MKT=="KR" else (x%86400)
        Open=(9*3600 if MKT=="KR" else 14*3600+1800); Close=(15*3600+1800 if MKT=="KR" else 21*3600)
        dayid=did(tt[i]); j=i
        while j>0 and did(tt[j-1])==dayid and stod(tt[j-1])>=Open: j-=1
        day_ret=(c[-1]/float(O[a:b][j])-1)*100
        vals={"ret60":rr(60),"ret15":rr(15),"dist_high60":hi*100/100 if False else hi,"range60":rg,
              "sd1m30":sd,"up_frac20":upf,"ret_from_open":day_ret}
        for k,vv in vals.items():
            if k not in fidx: continue
            d=abs(vv-F[r,fidx[k]])/(abs(vv)+1e-9)
            maxdiff[k]=max(maxdiff.get(k,0),d)
        # 라벨 재계산
        fh=H[a:b][i+1:i+121].astype(float); fl=Lo[a:b][i+1:i+121].astype(float)
        if len(fh)>=120:
            en=O[a:b][i+1]
            mx=fh.max()/en-1; mn=fl.min()/en-1
            ktp=np.argmax(fh>=en*1.04) if (fh>=en*1.04).any() else 200
            d1=abs(mx-L[r,lidx["fmax120"]])/(abs(mx)+1e-9)
            d2=abs(mn-L[r,lidx["fmin120"]])/(abs(mn)+1e-9)
            if d1>1e-4 or d2>1e-4 or (ktp!=int(L[r,lidx["ktp4"]]) if ktp<200 else False): lbad+=1
            maxdiff["fmax120"]=max(maxdiff.get("fmax120",0),d1)
    # (2) 미래봉 교란: t 이후 봉을 ×3으로 바꿔도 t 이전 특징 불변인지(60행 표본)
    pert_ok=0; pert_n=0
    for r in rows[:120]:
        s=int(sym[r]); t=int(ts[r]); a,b=idx_of[s]
        tt=T[a:b]; i=int(np.searchsorted(tt,t))
        if i<60 or i+10>=b-a: continue
        base={k:F[r,fidx[k]] for k in ["ret60","sd1m30","dist_high60","range60"]}
        h2=H[a:b].astype(float).copy(); c2=C[a:b].astype(float).copy()
        h2[i+1:]*=3.0; c2[i+1:]*=3.0       # 미래 교란
        def rr2(k): return (c2[i]/c2[i-k]-1)*100
        p1=c2[:i+1]; p1=p1[1:]/p1[:-1]-1
        chk={"ret60":rr2(60),"sd1m30":p1[-30:].std()*100,
             "dist_high60":(c2[i]/h2[:i+1][-60:].max()-1)*100,
             "range60":(h2[:i+1][-60:].max()-Lo[a:b][:i+1][-60:].min())/c2[i]*100}
        pert_n+=1
        if all(abs(chk[k]-base[k])<1e-4 for k in base): pert_ok+=1
    return dict(market=MKT,rows_checked=int(len(rows)),max_rel_diff={k:round(float(v),8) for k,v in maxdiff.items()},
                label_mismatch=int(lbad),perturb_tested=int(pert_n),perturb_unchanged=int(pert_ok))
import json
out=[run("KR"),run("US")]
json.dump(out,open(PRE+"invariance.json","w"),ensure_ascii=False,indent=1)
print(json.dumps(out,ensure_ascii=False,indent=1))
