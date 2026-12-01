#!/usr/bin/env python3
"""P103 분석 4: 시장중립(상대수익) 기준 급변 반응 + 원시 베타 + 종목별 시차계수."""
import json, numpy as np
from pathlib import Path
D=Path("data"); uni=json.loads((D/"universe.json").read_text())["universe"]
R={}
tsets=[]
for u in uni:
    d=json.loads((D/"sym"/f"{u['market']}.json").read_text())
    U={int(r[0]):r for r in d["up"]}; B={int(r[0]):r for r in d["bn"]}
    ts=sorted(set(U)&set(B))
    if len(ts)<1000: continue
    R[u["market"]]=dict(ts=ts, o=np.array([U[t][1] for t in ts]), c=np.array([U[t][4] for t in ts]),
                        bo=np.array([B[t][1] for t in ts]), bc=np.array([B[t][4] for t in ts]))
    tsets.append(set(ts))
allts=[t for m in R for t in R[m]["ts"]]
lo=max(min(R[m]["ts"][0] for m in R), max(min(R[m]["ts"][0] for m in R), 0))
lo=int(np.percentile([min(R[m]["ts"]) for m in R], 90)//60*60)
hi=int(np.percentile([max(R[m]["ts"]) for m in R], 10)//60*60)
common=list(range(lo, hi+1, 60))
print("common minutes",len(common))
idx={t:i for i,t in enumerate(common)}
M=[m for m in R]
UP=np.full((len(M),len(common)),np.nan); BN=np.full_like(UP,np.nan)
for k,m in enumerate(M):
    for i,t in enumerate(R[m]["ts"]):
        j=idx.get(t)
        if j is not None:
            UP[k,j]=R[m]["c"][i]; BN[k,j]=R[m]["bc"][i]
rUP=np.diff(np.log(UP),axis=1); rBN=np.diff(np.log(BN),axis=1)
mkt=np.nanmean(rUP,axis=0)
out={"n_sym":len(M),"n_min":len(common)}

# 원시 베타(종목별 r_up ~ r_bn)
betas=[]
for k in range(len(M)):
    x=rBN[k]; y=rUP[k]; ok=np.isfinite(x)&np.isfinite(y)
    if ok.sum()>500:
        b=np.polyfit(x[ok],y[ok],1)[0]; r=np.corrcoef(x[ok],y[ok])[0,1]
        betas.append((M[k],round(float(b),3),round(float(r),3)))
betas.sort(key=lambda z:-z[1])
out["beta_bn_to_up"]={"median":round(float(np.median([b[1] for b in betas])),3),"top5":betas[:5],"bottom5":betas[-5:]}
out["corr_lag0_median"]=round(float(np.median([b[2] for b in betas])),3)

# 시장중립 상대수익으로 급변 반응
rel=rUP-mkt[None,:]
def shock_forward(thr=0.010, look=3, side=1):
    res={h:[] for h in (1,2,3,5,10,30)}
    n=0
    for k in range(len(M)):
        bc=BN[k]; rb=np.full(len(bc),np.nan); rb[look:]=np.log(bc[look:]/bc[:-look])
        last=-99
        for i in range(look+2, len(common)-35):
            if not np.isfinite(rb[i]): continue
            if (side>0 and rb[i]>=thr) or (side<0 and rb[i]<=-thr):
                if i-last<5: continue
                last=i; n+=1
                e=UP[k][i+1]
                if not np.isfinite(e) or e<=0: continue
                for h in res: res[h].append(np.log(UP[k][i+h]/e) - (mkt[i+1:i+h+1].sum() if np.isfinite(mkt[i+1:i+h+1]).all() else np.nan))
    return {"n":n, **{f"t+{h}":{"mean_rel_pct":round(float(np.nanmean(v))*100,4),"n":int(np.isfinite(v).sum()),
        "t":round(float(np.nanmean(v)/ (np.nanstd(v)/np.sqrt(np.isfinite(v).sum()))),2)} for h,v in res.items()}}
out["market_neutral_bn_up_1pct"]=shock_forward(0.010,3,1)
out["market_neutral_bn_up_2pct"]=shock_forward(0.020,3,1)
out["market_neutral_bn_dn_1pct"]=shock_forward(0.010,3,-1)

# 종목별 lag1 전이계수 분포
coefs=[]
for k in range(len(M)):
    x0=rBN[k][:-1]; x1=rBN[k][1:]; y=rUP[k][1:]
    ok=np.isfinite(x0)&np.isfinite(x1)&np.isfinite(y)
    if ok.sum()<500: continue
    A=np.column_stack([np.ones(ok.sum()),x0[ok],x1[ok]])
    b=np.linalg.lstsq(A,y[ok],rcond=None)[0]
    coefs.append((M[k],round(float(b[1]),3),round(float(b[2]),3)))
l1=[c[2] for c in coefs]
out["lag1_coef"]={"median":round(float(np.median(l1)),3),"p25":round(float(np.percentile(l1,25)),3),
  "p75":round(float(np.percentile(l1,75)),3),"share_positive":round(float(np.mean(np.array(l1)>0)*100),1),"n":len(l1),
  "top":sorted(coefs,key=lambda c:-c[2])[:5],"bottom":sorted(coefs,key=lambda c:c[2])[:5]}
Path("data/analysis4.json").write_text(json.dumps(out,ensure_ascii=False,indent=1))
print(json.dumps(out,ensure_ascii=False,indent=1))
