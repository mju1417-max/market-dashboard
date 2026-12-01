import numpy as np, json, datetime as dt, sys, time
sys.path.insert(0,"research/.p55_research")
from p55_paths import compute_paths, nets, PROFILES
KST=dt.timezone(dt.timedelta(hours=9))
P=np.load("research/.p52_shadow/track_b_panel.npz",allow_pickle=True)
B=np.load("research/.p52_shadow/track_b_bars.npz",allow_pickle=True)
t0=time.time()
R=compute_paths(P,B)
print("sec",round(time.time()-t0,1))
np.savez_compressed("research/.p55_research/paths_explore.npz",**R)
as_of=P["as_of"].astype(np.int64); spread=P["spread"].astype(np.float64); impact=P["impact"].astype(np.float64)
y=P["y"].astype(np.int64); no_fill=P["no_fill"].astype(bool)
TRAIN_END=int(dt.datetime.strptime("2026-11-14T04:00:00","%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST).timestamp())
OOS_LO=int(dt.datetime.strptime("2026-11-14T08:05:00","%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST).timestamp())
tr=(as_of<=TRAIN_END)&~no_fill; oos=(as_of>=OOS_LO)&~no_fill
def ci(v,groups,nb=400,seed=7):
    v=np.asarray(v); groups=np.asarray(groups)
    if len(v)<5: return None
    u=np.unique(groups); idx={g:np.where(groups==g)[0] for g in u}
    rng=np.random.default_rng(seed); ms=[]
    for _ in range(nb):
        pick=rng.choice(u,size=len(u),replace=True)
        ms.append(v[np.concatenate([idx[g] for g in pick])].mean())
    return [round(float(np.percentile(ms,2.5)),3), round(float(np.percentile(ms,97.5)),3)]
days_tr=((as_of+9*3600)//86400); days_oos=((as_of+9*3600)//86400)
rows=[]
for k,pid in enumerate(R["profiles"]):
    g=R["gross"][k]
    net=nets(g,spread,impact)
    a=tr&np.isfinite(net); b=oos&np.isfinite(net)
    rows.append(dict(pid=pid,
      tr_n=int(a.sum()), tr_mean=round(float(net[a].mean()),3), tr_ci=ci(net[a],days_tr[a]),
      tr_win=round(float((net[a]>0).mean()),3),
      oos_n=int(b.sum()), oos_mean=round(float(net[b].mean()),3), oos_ci=ci(net[b],days_oos[b]),
      oos_win=round(float((net[b]>0).mean()),3),
      tr_hold=round(float(np.nanmean(R["hold"][k][a])),1)))
rows.sort(key=lambda r:-(r["tr_ci"][0] if r["tr_ci"] else -99))
print(f"{'profile':34s} {'tr_n':>6s}{'tr_mean':>9s}{'ci_lo':>8s}{'ci_hi':>8s}{'win':>6s}{'oos_mean':>9s}{'oos_ci':>18s}{'hold':>6s}")
for r in rows:
    print(f"{r['pid']:34s} {r['tr_n']:6d}{r['tr_mean']:9.3f}{(r['tr_ci'] or [0,0])[0]:8.3f}{(r['tr_ci'] or [0,0])[1]:8.3f}{r['tr_win']:6.3f}{r['oos_mean']:9.3f}{str(r['oos_ci']):>18s}{r['tr_hold']:6.1f}")
# MFE/MAE
mfe=R["mfe60"]; mae=R["mae60"]
for nm,m in (("train",tr),("oos",oos)):
    print(nm,"MFE mean/med/p75/p90",[round(float(x),3) for x in [np.nanmean(mfe[m]),np.nanmedian(mfe[m]),np.nanpercentile(mfe[m],75),np.nanpercentile(mfe[m],90)]],
          "MAE mean/med/p25/p10",[round(float(x),3) for x in [np.nanmean(mae[m]),np.nanmedian(mae[m]),np.nanpercentile(mae[m],25),np.nanpercentile(mae[m],10)]])
    ratio=mfe[m]/(np.abs(mae[m])+1e-9); ratio=np.clip(ratio,0,20)
    print("   ratio med/mean",round(float(np.nanmedian(ratio)),3),round(float(np.nanmean(ratio)),3),
          "MPE>cost share",round(float((mfe[m]>0.48).mean()),3),"|MAE|>cost",round(float((-mae[m]>0.48).mean()),3))
json.dump(rows,open("research/.p55_research/explore_profiles.json","w"),ensure_ascii=False,indent=1)
