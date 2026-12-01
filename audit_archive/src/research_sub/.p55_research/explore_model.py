import numpy as np, json, datetime as dt, sys, os
sys.path.insert(0,"research/.p55_research")
from p55_paths import nets
import lightgbm as lgb
KST=dt.timezone(dt.timedelta(hours=9))
P=np.load("research/.p52_shadow/track_b_panel.npz",allow_pickle=True)
R=np.load("research/.p55_research/paths_explore.npz",allow_pickle=True)
X3=np.load("research/.p54_shadow/r1_prep.npz",allow_pickle=True)["X3"].astype(np.float64)
X=P["X"].astype(np.float64); as_of=P["as_of"].astype(np.int64)
spread=P["spread"].astype(np.float64); impact=P["impact"].astype(np.float64); no_fill=P["no_fill"].astype(bool)
feats=[str(x) for x in json.load(open("research/.p52_shadow/track_b_panel.json"))["features"]]
X3N=[str(x) for x in np.load("research/.p54_shadow/r1_prep.npz",allow_pickle=True)["names"]]
F=np.column_stack([X, X3, spread, impact])
names=feats+X3N+["spread","impact"]
TRAIN_END=int(dt.datetime.strptime("2026-11-14T04:00:00","%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST).timestamp())
OOS_LO=int(dt.datetime.strptime("2026-11-14T08:05:00","%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST).timestamp())
VAL_LO=int(dt.datetime.strptime("2026-11-12T08:30:00","%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST).timestamp())
fit=(as_of<VAL_LO)&~no_fill; val=(as_of>=VAL_LO)&(as_of<=TRAIN_END)&~no_fill
oos=(as_of>=OOS_LO)&~no_fill
prof=list(R["profiles"]); days=((as_of+9*3600)//86400)
print("fit",fit.sum(),"val",val.sum(),"oos",oos.sum())
def ev(mask,pred,k,q):
    m=mask&np.isfinite(pred); idx=np.where(m)[0]
    if len(idx)<50: return None
    thr=np.quantile(pred[idx],1-q); s=idx[pred[idx]>=thr]
    net=nets(R["gross"][k],spread,impact)[s]; v=net[np.isfinite(net)]
    if len(v)<10: return None
    d=days[s][np.isfinite(net)]; u=np.unique(d); ii={x:np.where(d==x)[0] for x in u}
    rng=np.random.default_rng(5); ms=[v[np.concatenate([ii[x] for x in rng.choice(u,size=len(u),replace=True)])].mean() for _ in range(300)]
    return dict(n=int(len(v)),mean=round(float(v.mean()),3),lo=round(float(np.percentile(ms,2.5)),3),win=round(float((v>0).mean()),3))
params=dict(objective="l2",learning_rate=0.05,num_leaves=31,min_data_in_leaf=200,feature_fraction=0.8,
            bagging_fraction=0.8,bagging_freq=1,lambda_l2=1.0,verbose=-1,num_threads=4,seed=11)
for pname in ["psl_tp5.0_sl3.0_h60","psl_tp3.0_sl1.5_h60","psl_tp2.0_sl1.0_h60","psl_tp1.5_sl1.0_h15","psl_tp0.8_sl1.0_h10","trail_g1.0_d0.4_h60","time_h15"]:
    k=prof.index(pname); net=nets(R["gross"][k],spread,impact)
    yv=np.where(np.isfinite(net),net,np.nan)
    m=fit&np.isfinite(yv)
    ds=lgb.Dataset(F[m],label=yv[m])
    bst=lgb.train(params,ds,num_boost_round=400)
    pv=np.full(len(F),np.nan); pv[val]=bst.predict(F[val])
    po=np.full(len(F),np.nan); po[oos]=bst.predict(F[oos])
    out={f"top{q}":{ "val":ev(val,pv,k,q),"oos":ev(oos,po,k,q)} for q in (0.01,0.02,0.05,0.10)}
    print(pname, {a:{kk:(vv["mean"],vv["lo"],vv["n"]) if vv else None for kk,vv in b.items()} for a,b in out.items()})
    imp=sorted(zip(names,bst.feature_importance("gain")),key=lambda x:-x[1])[:5]
    print("   top feat",[(a,int(b)) for a,b in imp])
