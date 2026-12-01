import numpy as np, json, datetime as dt, sys
sys.path.insert(0,"research/.p55_research")
from p55_paths import nets
KST=dt.timezone(dt.timedelta(hours=9))
P=np.load("research/.p52_shadow/track_b_panel.npz",allow_pickle=True)
R=np.load("research/.p55_research/paths_explore.npz",allow_pickle=True)
X=P["X"].astype(np.float64); as_of=P["as_of"].astype(np.int64); syms=P["syms"].astype(np.int64)
spread=P["spread"].astype(np.float64); impact=P["impact"].astype(np.float64); no_fill=P["no_fill"].astype(bool)
feats=[str(x) for x in json.load(open("research/.p52_shadow/track_b_panel.json"))["features"]]
FI={f:i for i,f in enumerate(feats)}; g=lambda n:X[:,FI[n]]
prof=list(R["profiles"])
TRAIN_END=int(dt.datetime.strptime("2026-11-14T04:00:00","%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST).timestamp())
OOS_LO=int(dt.datetime.strptime("2026-11-14T08:05:00","%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST).timestamp())
tr=(as_of<=TRAIN_END)&~no_fill; oos=(as_of>=OOS_LO)&~no_fill
days=((as_of+9*3600)//86400)
def stat(mask,k):
    net=nets(R["gross"][k],spread,impact); m=mask&np.isfinite(net); v=net[m]
    if len(v)<30: return None
    d=days[m]; u=np.unique(d); idx={x:np.where(d==x)[0] for x in u}
    rng=np.random.default_rng(3); ms=[]
    for _ in range(300):
        pick=rng.choice(u,size=len(u),replace=True); ms.append(v[np.concatenate([idx[x] for x in pick])].mean())
    return dict(n=int(len(v)),mean=round(float(v.mean()),3),lo=round(float(np.percentile(ms,2.5)),3),
                win=round(float((v>0).mean()),3))
z=g("f_z_vol_5m"); r5=g("f_ret_5m"); tv60=g("a_tv60_krw"); obs=g("a_obs60")
prior=g("a_prior_surge30")>=0.5; ret15=g("f_ret_15m"); ret30=g("f_ret_30m"); pos=g("f_intraday_pos")
rule=(np.nan_to_num(z,nan=-9)>=2.5)&(np.nan_to_num(r5,nan=-9)>=0.01)
struct=(spread<=1.0)&(impact<=0.3)&(np.nan_to_num(tv60,nan=0)>=1e7)&(np.nan_to_num(obs,nan=0)>=20)&(np.nan_to_num(g("a_last_age_min"),nan=99)<=2.0)
overext=(np.nan_to_num(ret30)>=0.06)|((np.nan_to_num(ret15)>=0.04)&(np.nan_to_num(pos)>=0.90))|prior
cohorts={"all":np.ones(len(X),bool),"rule":rule,"rule+struct":rule&struct&~overext,
 "rule+struct+noprior":rule&struct&~overext&~prior,
 "vol_exp":(g("f_range_60m")>=0.034335)&(z>=0.290539),
 "dip":(g("f_dist_day_high")<=-0.081188)&(g("d_div1560")<=-0.006993),
 "lead":(g("d_rel60")>=0.011101)&(z>=0.290539),
 "rule+lowcost":rule&(spread<=0.15),
 "rule+liquid":rule&(tv60>=1e8),
 "rule+quiet":rule&(g("f_range_15m")<=np.nanpercentile(g("f_range_15m")[tr],40)),
}
sel={p:prof.index(p) for p in ["psl_tp5.0_sl3.0_h60","psl_tp2.0_sl1.0_h60","psl_tp1.5_sl1.0_h15","psl_tp0.8_sl1.0_h10","time_h15","trail_g1.0_d0.4_h60"]}
print(f"{'cohort':22s}{'split':6s}{'n':>7s}", "".join(f"{p[4:22]:>19s}" for p in sel))
for cn,cm in cohorts.items():
    for sn,sm in (("train",tr),("OOS",oos)):
        row=f"{cn:22s}{sn:6s}{(cm&sm).sum():7d}"
        for p,k in sel.items():
            s=stat(cm&sm,k)
            row+=f"{(str(s['mean'])+'/'+str(s['win'])) if s else '-':>19s}"
        print(row)
# rule 후보의 시간대별/비용별
print("\nrule+struct OOS by spread quartile (psl2/1):")
k=sel["psl_tp2.0_sl1.0_h60"]
q=np.quantile(spread[tr],([0.25,0.5,0.75]))
for i,(lo_,hi_) in enumerate([(0,q[0]),(q[0],q[1]),(q[1],q[2]),(q[2],9)]):
    m=rule&struct&~overext&(spread>=lo_)&(spread<hi_)
    print(" q",i,round(lo_,3),round(hi_,3),"OOS",stat(m&oos,k),"tr",stat(m&tr,k))
