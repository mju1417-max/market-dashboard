#!/usr/bin/env python3
"""P114 — 모델 상한: dev 학습 → OOS, 점수 상위 구간의 사건률과 비용차감 EV (venv: lightgbm)."""
import numpy as np, json, sys, time
sys.path.insert(0,"<WORKSPACE>/research/.p114")
from lib114 import *
from sklearn.ensemble import HistGradientBoostingClassifier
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
fmax60=L[:,LI["fmax60"]]*100; ev5=(fmax60>=5)
px_all=L[:,LI["entry"]]
cost_tick=np.maximum(0.01,px_all*0.00005)/px_all*100+0.002 if MKT=="US" else np.full(len(F),COST)
y=ev5.astype(int)
# LGBM target: 급등 여부
dtr=dev_m&filt; doe=oos_m&filt
X=F.astype(np.float32)
tr=np.flatnonzero(dtr); te=np.flatnonzero(doe)
rng=np.random.default_rng(3); tr=tr[rng.permutation(len(tr))][:250000]
bo=HistGradientBoostingClassifier(max_iter=250,learning_rate=0.06,max_leaf_nodes=31,
    min_samples_leaf=200,l2_regularization=1.0,early_stopping=False,random_state=3)
bo.fit(X[tr],y[tr])
sc=np.zeros(n,np.float32); sc[te]=bo.predict_proba(X[te])[:,1].astype(np.float32)
res={"market":MKT,"cost":COST,"train_n":int(len(tr)),"oos_n":int(len(te))}
def auc_score(yy,ss):
    from lib114 import auc
    return auc(ss,yy.astype(bool))
res["auc_oos"]=round(auc_score(y[te],sc[te]),4)
res["cost_model"]="tick_or_5bp_roundtrip" if MKT=="US" else "flat"
res["cost_median"]=round(float(np.median(cost_tick[doe])),3)
g,code,bars=policy(L,4,None,120)
# 가격 기반 스프레드 비용: 미국 틱 1센트 왕복(최소) 또는 5bp 중 큰 쪽 + 수수료
net=g-cost_tick
bm_s=np.bincount(day,weights=g,minlength=day.max()+2)/np.maximum(np.bincount(day,minlength=day.max()+2),1)
ex=net-bm_s[day]
rows=[]
order=te[np.argsort(-sc[te])]
for pct in [1,2,5,10,25,50,100]:
    k=max(1,int(len(order)*pct/100)); sel=order[:k]
    rows.append(dict(pct=pct,n=int(k),ev5=round(float(ev5[sel].mean()*100),2),
                     net=round(float(net[sel].mean()),4),excess=round(float(ex[sel].mean()),4),
                     win=round(float((net[sel]>0).mean()),3)))
res["score_buckets"]=rows
ep_all=episode_ids(sym,ts)
# 에피소드 중복 제거(같은 종목 2시간 내 1건만)
_,first=np.unique(ep_all,return_index=True)
epmask=np.zeros(n,bool); epmask[first]=True
rows2=[]
order=te[np.argsort(-sc[te])]
for pct in [1,2,5,10,25,100]:
    k=max(1,int(len(order)*pct/100)); sel=order[:k]
    sel=sel[epmask[sel]]
    rows2.append(dict(pct=pct,n=int(len(sel)),ev5=round(float(ev5[sel].mean()*100),2),
                      net=round(float(net[sel].mean()),4),excess=round(float(ex[sel].mean()),4),
                      ci_ep=summ(net[sel],dstr[sel],ep_all[sel]).get("ci_ep"),
                      top3=summ(net[sel],dstr[sel],ep_all[sel]).get("top3_excl")))
res["score_buckets_ep_dedup"]=rows2
# 상위 신호를 일별 예산으로 실제 집행(FIFO 대신 점수순)
sel_all=[]
for d in np.unique(dstr[doe]):
    m=doe&(dstr==d)
    idx=np.flatnonzero(m)
    top=idx[np.argsort(-sc[idx])][:10]
    sel_all.append(top)
sel=np.concatenate(sel_all) if sel_all else np.array([],int)
ep=episode_ids(sym,ts)
sel_ep=sel[epmask[sel]]
res["fifo_top10_ep_dedup"]=dict(n=int(len(sel_ep)),net=round(float(net[sel_ep].mean()),4),
    excess=round(float(ex[sel_ep].mean()),4),ci_ep=summ(net[sel_ep],dstr[sel_ep],ep_all[sel_ep])["ci_ep"],
    top3=summ(net[sel_ep],dstr[sel_ep],ep_all[sel_ep]).get("top3_excl"),
    top5=summ(net[sel_ep],dstr[sel_ep],ep_all[sel_ep]).get("top5_excl"),
    days=summ(net[sel_ep],dstr[sel_ep],ep_all[sel_ep]).get("day_means"))
res["fifo_top10"]=dict(n=int(len(sel)),net=round(float(net[sel].mean()),4),excess=round(float(ex[sel].mean()),4),
    price_median=round(float(np.median(px_all[sel])),2),cost_median=round(float(np.median(cost_tick[sel])),3),
    trades=[(names[int(sym[i])],str(dstr[i]),round(float(px_all[i]),2),round(float(g[i]),2),round(float(cost_tick[i]),2)) for i in sel[:60]],
    ev5=round(float(ev5[sel].mean()*100),2),ci_day=summ(net[sel],dstr[sel],ep[sel])["ci_day"],
    ci_ep=summ(net[sel],dstr[sel],ep[sel])["ci_ep"],top5_excl=summ(net[sel],dstr[sel],ep[sel])["top5_excl"])
res["importance"]=[]
np.save(f"<WORKSPACE>/research/.p114/{MKT}_score.npy",sc)
json.dump(res,open(f"<WORKSPACE>/research/.p114/{MKT}_model.json","w"),ensure_ascii=False,indent=1)
print(MKT,"AUC",res["auc_oos"])
for r in rows: print("  ",r)
print("  fifo_top10",res["fifo_top10"])

