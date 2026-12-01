#!/usr/bin/env python3
"""P114 — 업비트 지정가(메이커) 진입·청산 현실성 시뮬레이션.
시장가 진입(비용 0.506%) vs 지정가 진입(미체결·역선택 반영)."""
import numpy as np, sqlite3, json, sys
UP="scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
DB="scheduled-actions/🔬-자가발전-패턴-연구/state/p108_engine.db"
HF="scheduled-actions/⚡-업비트-호가-고빈도-수집/state/upbit_ob_hf.db"
D=np.load("research/.p112/dataset.npz",allow_pickle=True)
F=D["F"]; O=D["O"]; SYM=D["sym"]; TS=D["ts"]; DAY=D["day"]
FN=[str(x) for x in D["fnames"]]; ON=[str(x) for x in D["onames"]]
SC=np.load("research/.p112/model_score.npy")
# bars
con=sqlite3.connect(f"file:{UP}?mode=ro",uri=True); con.execute("pragma temp_store=MEMORY")
rows=con.execute("select market,cast(strftime('%s',ts_utc) as integer),open,high,low,close,volume from candles_1m order by market,ts_utc").fetchall()
con.close()
B={}
for m,t,o,h,l,c,v in rows:
    B.setdefault(m,[]).append((t,o,h,l,c,v))
BARS={m:np.array(v,dtype=np.float64) for m,v in B.items()}
print("markets",len(BARS),"bars",len(rows))
# half-spread (bp) per market from HF top-of-book; fallback tick
con=sqlite3.connect(f"file:{HF}?mode=ro",uri=True)
q={}
for m,a,b in con.execute("select market,ask1,bid1 from ob_hf where ask1>0 and bid1>0"):
    if a>b: q.setdefault(m,[]).append((a-b)/((a+b)/2)*1e4)
con.close()
def tick(p):
    for lim,t in [(10,0.01),(100,0.1),(1000,1),(10000,5),(100000,50),(500000,100),(1000000,500)]:
        if p<lim: return t
    return 1000
HS={}
for m,v in q.items():
    hs=float(np.median(v))/2
    HS[m]=hs
MED=float(np.median(list(HS.values()))) if HS else 15.0
print("half-spread bp median",round(MED,2),"n",len(HS))
def half_spread(m,p):
    hs=HS.get(m,MED)
    return max(hs, tick(p)/p*1e4/2)
# candidates
import pandas as pd
from numpy import array
def mask_conds(conds):
    m=np.ones(len(F),bool)
    for c in conds:
        if c["feature"] not in FN: return None
        j=FN.index(c["feature"]); x=F[:,j]
        m&=(x>=c["thr"]) if c["op"]==">=" else (x<=c["thr"])
    return m
con=sqlite3.connect(f"file:{DB}?mode=ro",uri=True)
ids=[c["cand"] for c in json.load(open("research/evaluation_summaries/p112_watch_deep_mining_20261129.json"))["p108"]["candidates"]]
conds={r[0]:json.loads(r[1]) for r in con.execute("select cand_id,conds_json from p108_candidates where cand_id in (%s)"%",".join("?"*len(ids)),ids)}
con.close()
DEV=["2026-11-21","2026-11-22","2026-11-23","2026-11-24"]
OOS=["2026-11-25","2026-11-26","2026-11-27","2026-11-28","2026-11-29"]
dev=np.isin(DAY,DEV); oos=np.isin(DAY,OOS)

def sim_row(mk,t,P,fill_win=30,pen=0.0,hold=120,tps=(3,4,5),hs_bp=None):
    """지정가 매수 P, 침투 pen(비율) 요구, 체결 후 TP 지정가/시간청산. returns dict or None."""
    b=BARS.get(mk)
    if b is None: return None
    i=np.searchsorted(b[:,0],t)
    if i>=len(b) or b[i,0]!=t: return None
    if i+1>=len(b): return None
    last=min(i+fill_win,len(b)-1)
    seg=b[i+1:last+1]
    thr=P*(1-pen)
    hit=np.flatnonzero(seg[:,3]<=thr)
    if len(hit)==0: return None
    j=i+1+int(hit[0]); entry=P            # 지정가는 항상 자기 가격에 체결
    end=min(j+hold,len(b)-1)
    path=b[j+1:end+1]                    # 체결봉 내부 순서 불명 → 다음 봉부터 청산 판정(보수)
    if len(path)<1: return None
    if len(path)<1: return None
    hsp=(half_spread(mk,entry) if hs_bp is None else hs_bp)/1e4
    res={}
    for tp in tps:
        tpx=entry*(1+tp/100)
        k=np.flatnonzero(path[:,2]>=tpx)
        if len(k)>0:
            gross=tp; kind="tp"
        else:
            gross=(path[-1,4]/entry-1)*100; kind="time"
        fee=0.05*2
        cost=fee+(0 if kind=="tp" else hsp*100)
        res[tp]=dict(gross=round(float(gross),4),net=round(float(gross-cost),4),kind=kind)
    return dict(fill_i=j-i,entry=entry,res=res,maxup=(path[:,2].max()/entry-1)*100,maxdn=(path[:,3].min()/entry-1)*100)

def run_mask(mask,tag,tps=(3,4,5),hold=120,pen=0.0):
    idx=np.flatnonzero(mask)
    rows=[]
    for i in idx:
        mk=SYM[i]; t=int(TS[i])
        b=BARS.get(mk)
        if b is None: continue
        j=np.searchsorted(b[:,0],t)
        if j>=len(b) or b[j,0]!=t or j+1>=len(b): continue
        c0=b[j,4]; op=b[j+1,1]
        Hs=half_spread(mk,c0)/1e4
        variants={"maker_close":c0,"maker_bid":c0*(1-Hs)}
        # 시장가 기준
        end=min(j+1+hold,len(b)-1); path=b[j+1:end+1]
        mkt={}
        for tp in tps:
            tpx=op*(1+tp/100); k=np.flatnonzero(path[:,2]>=tpx)
            g=tp if len(k)>0 else (path[-1,4]/op-1)*100
            mkt[tp]=g-0.10-0.406   # 수수료 0.10 + 스프레드 0.406(보수)
        rec=dict(day=DAY[i],sym=mk,mkt=mkt)
        for vn,P in variants.items():
            rec[vn+("_pen5" if pen else "")]=sim_row(mk,t,P,hold=hold,pen=pen)
        rows.append(rec)
    return rows

def agg(rows,tag):
    out={"tag":tag,"signals":len(rows)}
    for period,pm in [("dev",dev),("oos",oos),("all",np.ones(len(rows),bool))]:
        rr=[r for r in rows if pm[list(np.flatnonzero(pm))[0]] ] if False else None
    return out
# --- 후보별 실행
summary={}
cands={}
skipped=[]
for cid,c in conds.items():
    mm=mask_conds(c)
    if mm is None: skipped.append(cid); continue
    cands[cid]=mm
print("skipped(미지원 특징)",len(skipped))
thr95=np.percentile(SC[oos],95)
cands["model_top5_oos"]=np.isin(DAY,OOS)&(SC>=thr95)
cands["all"]=np.ones(len(F),bool)
print("mask sizes",{k:int(v.sum()) for k,v in cands.items()})
for cid,mask in cands.items():
    rows=run_mask(mask,cid,pen=(0.0 if cid in ("all","model_top5_oos") else 0.0005))
    s={"n":len(rows)}
    for per,pdays in [("dev",DEV),("oos",OOS)]:
        pm=np.isin([r["day"] for r in rows],pdays)
        rr=[r for k,r in enumerate(rows) if pm[k]]
        if not rr: s[per]=None; continue
        d={}
        for vn in ["maker_close","maker_bid"]+(["maker_close_pen5","maker_bid_pen5"] if False else []):
            filled=[r for r in rr if r[vn]]
            d[vn]=dict(fill_rate=round(len(filled)/len(rr),3),n=len(filled))
            for tp in [3,4,5]:
                if filled:
                    nets=[r[vn]["res"][tp]["net"] for r in filled]
                    d[vn][f"tp{tp}_net"]=round(float(np.mean(nets)),3)
                    d[vn][f"tp{tp}_median"]=round(float(np.median(nets)),3)
                    d[vn][f"tp{tp}_win"]=round(float(np.mean([x>0 for x in nets])),3)
        d["market"]={f"tp{tp}_net":round(float(np.mean([r['mkt'][tp] for r in rr])),3) for tp in [3,4,5]}
        d["market"]["fill_rate"]=1.0
        s[per]=d
    summary[cid]=s
    print(cid,int(mask.sum()),json.dumps(s,ensure_ascii=False)[:300],flush=True)
json.dump(summary,open("research/.p114/maker_sim.json","w"),ensure_ascii=False,indent=1)
print("saved")
