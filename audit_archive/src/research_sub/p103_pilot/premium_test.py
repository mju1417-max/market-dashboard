#!/usr/bin/env python3
"""P103 김프 괴리 검정: 롤링 z(미래정보 없음) + 과거수익 통제 이중정렬."""
import json, numpy as np
from pathlib import Path
D=Path("data"); uni=json.loads((D/"universe.json").read_text())["universe"]
fx=json.loads((D/"fx.json").read_text()); ECB=float(fx["frankfurter"]["rates"]["2026-11-27"]["KRW"])
usdt={int(r[0]):float(r[2]) for r in json.loads((D/"usdtkrw_1m.json").read_text())}
R={}
for u in uni:
    d=json.loads((D/"sym"/f"{u['market']}.json").read_text())
    U={int(r[0]):r for r in d["up"]}; B={int(r[0]):r for r in d["bn"]}
    ts=sorted(set(U)&set(B))
    if len(ts)<1500: continue
    R[u["market"]]=dict(ts=np.array(ts),o=np.array([U[t][1] for t in ts]),c=np.array([U[t][4] for t in ts]),
                        bc=np.array([B[t][4] for t in ts]))
print("syms",len(R))
WIN=360
ev=[]
for m,d in R.items():
    p=d["c"]/(d["bc"]*np.array([usdt.get(t,ECB) for t in d["ts"]]))-1
    p=np.where(np.isfinite(p),p,np.nan)
    z=np.full(len(p),np.nan); 
    for i in range(WIN,len(p)):
        w=p[i-WIN:i]; mu=np.nanmean(w); sd=np.nanstd(w)
        if sd and np.isfinite(p[i]): z[i]=(p[i]-mu)/sd
    ru=np.full(len(p),np.nan); ru[60:]=np.log(d["c"][60:]/d["c"][:-60])
    last=-999
    for i in range(WIN+61,len(p)-121):
        if not np.isfinite(z[i]) or i-last<120: continue
        if abs(z[i])<1.5: continue
        last=i
        e=d["o"][i+1]
        if e<=0 or not np.isfinite(e): continue
        row={"m":m,"i":i,"z":float(z[i]),"past60":float(ru[i]) if np.isfinite(ru[i]) else np.nan,"prem":float(p[i])}
        for h in (5,15,30,60,120):
            row[f"t+{h}"]=float(np.log(d["c"][i+h]/e)) if i+h<len(p) else np.nan
        ev.append(row)
print("events",len(ev))
def summ(sel,h):
    v=np.array([e[f"t+{h}"] for e in sel if np.isfinite(e[f"t+{h}"])])
    return {"n":int(len(v)),"mean_pct":round(float(v.mean()*100),3),"median_pct":round(float(np.median(v)*100),3),
            "hit_pos":round(float((v>0).mean()*100),1),"sd":round(float(v.std()*100),2)} if len(v) else None
out={"win_min":WIN,"n_events":len(ev)}
low=[e for e in ev if e["z"]<=-1.5]; high=[e for e in ev if e["z"]>=1.5]
out["z<=-1.5"]={f"t+{h}":summ(low,h) for h in (5,15,30,60,120)}
out["z>=1.5"]={f"t+{h}":summ(high,h) for h in (5,15,30,60,120)}
out["z<=-2"]={f"t+{h}":summ([e for e in ev if e["z"]<=-2],h) for h in (5,15,30,60,120)}
out["z>=2"]={f"t+{h}":summ([e for e in ev if e["z"]>=2],h) for h in (5,15,30,60,120)}
# 과거 60분 수익 이중정렬: 프리미엄이 과거수익과 별개 정보인가
past=np.array([e["past60"] for e in low])
q=np.nanpercentile(past,[33,67])
grp={"past_low":[], "past_mid":[], "past_high":[]}
for e in low:
    v=e["past60"]
    k="past_low" if v<=q[0] else ("past_mid" if v<=q[1] else "past_high")
    grp[k].append(e)
out["low_premium_by_past60"]={k:{"n":len(v),"t+60":summ(v,60),"t+15":summ(v,15)} for k,v in grp.items()}
# 대조군: 프리미엄 z 무관, 과거 60분 -2% 이하 종목 (통상 낙폭반등과 비교)
ctrl=[]
for m,d in R.items():
    ru=np.full(len(d["c"]),np.nan); ru[60:]=np.log(d["c"][60:]/d["c"][:-60])
    last=-999
    for i in range(61,len(d["c"])-121):
        if np.isfinite(ru[i]) and ru[i]<=-0.02 and i-last>=120:
            last=i; e=d["o"][i+1]
            if e<=0: continue
            ctrl.append({"t+60":float(np.log(d["c"][i+60]/e)),"t+15":float(np.log(d["c"][i+15]/e))})
out["control_drop2pct"]={k:summ(ctrl,int(k[2:])) for k in ("t+15","t+60")}
Path("data/premium_test.json").write_text(json.dumps(out,ensure_ascii=False,indent=1))
print(json.dumps(out,ensure_ascii=False,indent=1))
