#!/usr/bin/env python3
"""P114 — 모델 점수 상위 신호를 점수순으로 실제 집행(일 10건·3슬롯): 시장가 vs 지정가."""
import numpy as np, sqlite3, json
exec(open("<WORKSPACE>/research/.p114/maker_exec.py").read().split("def sim(")[0])
def sim2(mk,t,P,fill_win=30,hold=120,tps=(3,4,5)):
    b=BARS.get(mk)
    if b is None: return None
    i=np.searchsorted(b[:,0],t)
    if i>=len(b) or b[i,0]!=t or i+1>=len(b): return None
    seg=b[i+1:min(i+fill_win,len(b)-1)+1]
    hit=np.flatnonzero(seg[:,3]<=P)
    if len(hit)==0: return dict(filled=False)
    j=i+1+int(hit[0]); end=min(j+hold,len(b)-1); path=b[j+1:end+1]
    hs=half_spread(mk,P)/1e4; out={"filled":True,"delay":j-i}
    for tp in tps:
        tpx=P*(1+tp/100); k=np.flatnonzero(path[:,2]>=tpx) if len(path) else np.array([])
        g=tp if len(k)>0 else ((path[-1,4]/P-1)*100 if len(path) else 0.0)
        out[tp]=dict(net=float(g-0.10-(0 if len(k)>0 else hs*100)))
    return out
def mkt2(mk,t,tps=(3,4,5),hold=120):
    b=BARS.get(mk); 
    if b is None: return None
    i=np.searchsorted(b[:,0],t)
    if i>=len(b) or b[i,0]!=t or i+1>=len(b): return None
    op=b[i+1,1]; end=min(i+1+hold,len(b)-1); path=b[i+1:end+1]
    hs=half_spread(mk,op)/1e4; out={}
    for tp in tps:
        tpx=op*(1+tp/100); k=np.flatnonzero(path[:,2]>=tpx)
        g=tp if len(k)>0 else (path[-1,4]/op-1)*100
        out[tp]=dict(net=float(g-0.10-hs*100-(0 if len(k)>0 else hs*100)))
    return out
thr=np.percentile(SC[oos],95); mask=oos&(SC>=thr)
# 점수순 선택: 일별 상위, 3슬롯·30분 쿨다운
sel=[]; 
for d in OOS:
    idx=np.flatnonzero(mask&(DAY==d))
    idx=idx[np.argsort(-SC[idx])]
    busy=[]; last={}; n=0
    for i in idx:
        if n>=10: break
        t=int(TS[i]); busy=[b for b in busy if b>t]
        if len(busy)>=3: continue
        s=SYM[i]
        if t-last.get(s,-10**9)<1800: continue
        sel.append(i); busy.append(t+7200); last[s]=t; n+=1
print("selected",len(sel),"of",int(mask.sum()))
res={}
for vn in ["market","maker_close","maker_bid"]:
    vals={3:[],4:[],5:[]}; fill=0
    for i in sel:
        mk=SYM[i]; t=int(TS[i])
        if vn=="market": r=mkt2(mk,t); ok=True
        else:
            b=BARS[mk]; j=np.searchsorted(b[:,0],t)
            P=b[j,4]*(1-(half_spread(mk,b[j,4])/1e4 if vn=="maker_bid" else 0))
            r=sim2(mk,t,P); ok=r and r["filled"]
            if ok: fill+=1
        for tp in [3,4,5]:
            vals[tp].append(r[tp]["net"] if ok else 0.0)
    res[vn]={f"tp{tp}_per_signal":round(float(np.mean(vals[tp])),3) for tp in [3,4,5]}
    res[vn]["fill_rate"]=round(fill/len(sel),3) if vn!="market" else 1.0
    res[vn]["tp4_filled_only"]=round(float(np.mean([v for v in vals[4] if v!=0])),3) if any(v!=0 for v in vals[4]) else None
    res[vn]["n_filled"]=int(np.sum([v!=0 for v in vals[4]]))
# 에피소드 블록 CI (3건 묶음)
def ci(v):
    v=np.array(v); rng=np.random.default_rng(2); k=max(3,len(v)//3); m=[]
    for _ in range(2000):
        p=rng.integers(0,k,k); m.append(v[p].mean())
    return [round(float(np.percentile(m,2.5)),3),round(float(np.percentile(m,97.5)),3)]
res["tp4_ci"]=ci([r for r in [ (lambda r: r[4]["net"] if r and r.get("filled",True) else 0)(sim2(SYM[i],int(TS[i]),BARS[SYM[i]][np.searchsorted(BARS[SYM[i]][:,0],int(TS[i])),4])) for i in sel]])
json.dump(res,open("<WORKSPACE>/research/.p114/maker_score_exec.json","w"),ensure_ascii=False,indent=1)
print(json.dumps(res,ensure_ascii=False,indent=1))
