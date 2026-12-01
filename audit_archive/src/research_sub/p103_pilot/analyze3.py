#!/usr/bin/env python3
"""P103 분석 3: '미반영 급변'(바이낸스는 움직였는데 업비트가 아직) 조건부 수익 + 시차 회귀."""
import json, numpy as np
from pathlib import Path
D=Path("data")
uni=json.loads((D/"universe.json").read_text())["universe"]
fx=json.loads((D/"fx.json").read_text()); ECB=float(fx["frankfurter"]["rates"]["2026-11-27"]["KRW"])
usdt={int(r[0]):float(r[2]) for r in json.loads((D/"usdtkrw_1m.json").read_text())}
R={}
for u in uni:
    d=json.loads((D/"sym"/f"{u['market']}.json").read_text())
    U={int(r[0]):r for r in d["up"]}; B={int(r[0]):r for r in d["bn"]}
    ts=sorted(set(U)&set(B))
    if len(ts)<1000: continue
    R[u["market"]]=dict(ts=np.array(ts), o=np.array([U[t][1] for t in ts]), c=np.array([U[t][4] for t in ts]),
                        bo=np.array([B[t][1] for t in ts]), bc=np.array([B[t][4] for t in ts]))
out={}
# ① 시차 회귀(종목 내 표준화): r_up(t) = b0 r_bn(t) + b1 r_bn(t-1) + b2 r_bn(t-2)
X=[];Y=[]
for m,d in R.items():
    ru=np.diff(np.log(d["c"])); rb=np.diff(np.log(d["bc"]))
    for L in (0,1,2):
        pass
    n=len(ru)
    rows=np.column_stack([rb[2:], rb[1:-1], rb[:-2]])
    yy=ru[2:]
    sd=np.nanstd(yy); sdr=np.nanstd(rb)
    X.append(rows/sdr); Y.append(yy/sd)
X=np.vstack(X); Y=np.concatenate(Y)
k=np.isfinite(X).all(1)&np.isfinite(Y)
beta,res,rank,sv=np.linalg.lstsq(np.column_stack([np.ones(k.sum()),X[k]]),Y[k],rcond=None)
yhat=np.column_stack([np.ones(k.sum()),X[k]])@beta
ss_res=((Y[k]-yhat)**2).sum(); ss_tot=((Y[k]-Y[k].mean())**2).sum()
out["lag_regression_std"]={"coef_const":round(float(beta[0]),5),"b_lag0":round(float(beta[1]),4),"b_lag1":round(float(beta[2]),4),
    "b_lag2":round(float(beta[3]),4),"R2":round(float(1-ss_res/ss_tot),4),"n":int(k.sum())}

# ② 미반영 급변 조건부
def sig_study(bn_thr, up_thr, look, horizons=(1,2,3,5,10,30)):
    rows=[]
    for m,d in R.items():
        rb=np.full(len(d["bc"]),np.nan); rb[look:]=np.log(d["bc"][look:]/d["bc"][:-look])
        ru=np.full(len(d["c"]),np.nan); ru[look:]=np.log(d["c"][look:]/d["c"][:-look])
        last=-99
        for i in range(look+2,len(d["c"])-35):
            if rb[i]>=bn_thr and (ru[i]<=up_thr) and i-last>=5:
                last=i; e=d["o"][i+1]
                if e<=0 or not np.isfinite(e): continue
                r={f"t+{h}": float(np.log(d["c"][i+h]/e)) for h in horizons}
                r["bn_move"]=float(rb[i]); r["up_move"]=float(ru[i]); rows.append(r)
    n=len(rows)
    st={"n":n}
    for h in horizons:
        v=np.array([r[f"t+{h}"] for r in rows if np.isfinite(r[f"t+{h}"])])
        st[f"t+{h}"]={"mean_pct":round(float(v.mean()*100),4),"median_pct":round(float(np.median(v)*100),4),
            "hit_gt0":round(float((v>0).mean()*100),1),"hit_gt_0.3":round(float((v>0.003).mean()*100),1),
            "t_stat":round(float(v.mean()/(v.std(ddof=1)/np.sqrt(len(v)))),2) if len(v)>2 else None,
            "net_after_34bp":round(float(v.mean()*100-0.34),4)}
    if rows: st["median_bn_move_pct"]=round(float(np.median([r["bn_move"] for r in rows])*100),3)
    return st
out["unpriced_shock"]={
    "bn1m_0.7_up0.15": sig_study(0.007,0.0015,1),
    "bn1m_1.0_up0.2": sig_study(0.010,0.002,1),
    "bn3m_1.5_up0.5": sig_study(0.015,0.005,3),
    "bn1m_0.5_up0.1": sig_study(0.005,0.001,1),
}

# ③ 프리미엄 극단(업비트 싸다) → 이후 수익, 기준선 비교
base={}
for m,d in R.items():
    c=d["c"]
    for h in (5,15,60):
        base.setdefault(h,[]).append(np.log(c[h:]/c[:-h]))
basemean={h:float(np.concatenate(v).mean()*100) for h,v in base.items()}
res={}
for q in (-2.0,-1.5,1.5,2.0):
    vals={5:[],15:[],60:[]}
    for m,d in R.items():
        p=d["c"]/(d["bc"]*np.array([usdt.get(t,ECB) for t in d["ts"]]))-1
        p=np.where(np.isfinite(p),p,np.nan); mu=np.nanmean(p); sd=np.nanstd(p)
        if not sd: continue
        z=(p-mu)/sd
        idx=np.where(z<q)[0] if q<0 else np.where(z>q)[0]
        for i in idx:
            for h in vals:
                if i+h<len(d["c"]): vals[h].append(np.log(d["c"][i+h]/d["c"][i]))
    res[f"z<{q}" if q<0 else f"z>{q}"]={f"t+{h}":{"n":len(v),"mean_pct":round(float(np.mean(v))*100,4),
        "excess_vs_base_pct":round(float(np.mean(v))*100-basemean[h],4)} for h,v in vals.items() if v}
out["premium_extreme"]=res; out["baseline_pct"]={str(k):round(v,4) for k,v in basemean.items()}
Path("data/analysis3.json").write_text(json.dumps(out,ensure_ascii=False,indent=1))
print(json.dumps(out,ensure_ascii=False,indent=1)[:4000])
