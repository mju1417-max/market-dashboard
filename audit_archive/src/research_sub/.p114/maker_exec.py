#!/usr/bin/env python3
"""P114 — 메이커 진입의 실제 집행 비교: 동일 신호·동일 청산에서 시장가 vs 지정가.
FIFO(일 10건·3슬롯·30분 쿨다운)로 실제 잡을 수 있는 신호만 사용."""
import numpy as np, sqlite3, json, sys
sys.path.insert(0,"<WORKSPACE>/research/.p114")
from lib114 import fifo
UP="scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
DB="scheduled-actions/🔬-자가발전-패턴-연구/state/p108_engine.db"
HF="scheduled-actions/⚡-업비트-호가-고빈도-수집/state/upbit_ob_hf.db"
D=np.load("research/.p112/dataset.npz",allow_pickle=True)
F=D["F"]; SYM=D["sym"]; TS=D["ts"].astype(np.int64); DAY=D["day"]; SC=np.load("research/.p112/model_score.npy")
FN=[str(x) for x in D["fnames"]]
con=sqlite3.connect(f"file:{UP}?mode=ro",uri=True); con.execute("pragma temp_store=MEMORY")
rows=con.execute("select market,cast(strftime('%s',ts_utc) as integer),open,high,low,close,volume from candles_1m order by market,ts_utc").fetchall()
con.close()
B={}
for m,t,o,h,l,c,v in rows: B.setdefault(m,[]).append((t,o,h,l,c,v))
BARS={m:np.array(v,float) for m,v in B.items()}
con=sqlite3.connect(f"file:{HF}?mode=ro",uri=True)
q={}
for m,a,b in con.execute("select market,ask1,bid1 from ob_hf where ask1>0 and bid1>0"):
    if a>b: q.setdefault(m,[]).append((a-b)/((a+b)/2)*1e4)
con.close()
def tick(p):
    for lim,t in [(10,0.01),(100,0.1),(1000,1),(10000,5),(100000,50),(500000,100),(1000000,500)]:
        if p<lim: return t
    return 1000
HS={m:float(np.median(v))/2 for m,v in q.items()}
MED=float(np.median(list(HS.values()))) if HS else 15.0
def half_spread(m,p): return max(HS.get(m,MED), tick(p)/p*1e4/2)
DEV=["2026-11-21","2026-11-22","2026-11-23","2026-11-24"]
OOS=["2026-11-25","2026-11-26","2026-11-27","2026-11-28","2026-11-29"]
dev=np.isin(DAY,DEV); oos=np.isin(DAY,OOS)
con=sqlite3.connect(f"file:{DB}?mode=ro",uri=True)
ids=[c["cand"] for c in json.load(open("research/evaluation_summaries/p112_watch_deep_mining_20261129.json"))["p108"]["candidates"]]
conds={r[0]:json.loads(r[1]) for r in con.execute("select cand_id,conds_json from p108_candidates where cand_id in (%s)"%",".join("?"*len(ids)),ids)}
con.close()
def mask_conds(cs):
    m=np.ones(len(F),bool)
    for c in cs:
        if c["feature"] not in FN: return None
        j=FN.index(c["feature"]); x=F[:,j]
        m&=(x>=c["thr"]) if c["op"]==">=" else (x<=c["thr"])
    return m
cands={}
for cid,c in conds.items():
    mm=mask_conds(c)
    if mm is not None: cands[cid]=mm
thr=np.percentile(SC[oos],95)
cands["model_top5"]=oos&(SC>=thr)

def sim(mk,t,P,fill_win=30,hold=120,tps=(3,4,5)):
    b=BARS.get(mk)
    if b is None: return None
    i=np.searchsorted(b[:,0],t)
    if i>=len(b) or b[i,0]!=t or i+1>=len(b): return None
    seg=b[i+1:min(i+fill_win,len(b)-1)+1]
    hit=np.flatnonzero(seg[:,3]<=P)
    if len(hit)==0: return dict(filled=False)
    j=i+1+int(hit[0]); end=min(j+hold,len(b)-1)
    path=b[j+1:end+1]
    out={"filled":True,"delay":j-i}
    hs=half_spread(mk,P)/1e4
    for tp in tps:
        tpx=P*(1+tp/100); k=np.flatnonzero(path[:,2]>=tpx) if len(path) else np.array([])
        if len(k)>0: g=tp; kind="tp"
        else: g=(path[-1,4]/P-1)*100 if len(path) else 0.0; kind="time"
        out[tp]=dict(gross=float(g),net=float(g-0.10-(0 if kind=="tp" else hs*100)),kind=kind)
    return out

def market_entry(mk,t,tps=(3,4,5),hold=120):
    b=BARS.get(mk)
    if b is None: return None
    i=np.searchsorted(b[:,0],t)
    if i>=len(b) or b[i,0]!=t or i+1>=len(b): return None
    op=b[i+1,1]; end=min(i+1+hold,len(b)-1); path=b[i+1:end+1]
    out={}
    hs=half_spread(mk,op)/1e4
    for tp in tps:
        tpx=op*(1+tp/100); k=np.flatnonzero(path[:,2]>=tpx)
        g=tp if len(k)>0 else (path[-1,4]/op-1)*100
        # 시장가 진입: 수수료 0.10 + 진입 반스프레드 + 청산(TP=지정가 0.05, 시간청산=반스프레드)
        cost=0.10+hs*100+(0 if len(k)>0 else hs*100)
        out[tp]=dict(gross=float(g),net=float(g-cost))
    return out

def block_ci(vals,groups,B=3000,seed=5):
    if len(vals)<5: return [None,None]
    u,inv=np.unique(groups,return_inverse=True)
    if len(u)<3: return [None,None]
    s=np.bincount(inv,weights=vals); c=np.bincount(inv)
    rng=np.random.default_rng(seed); k=len(u); m=np.empty(B)
    for b in range(B):
        p=rng.integers(0,k,k); cc=c[p].sum(); m[b]=s[p].sum()/cc if cc else np.nan
    m=m[np.isfinite(m)]
    return [round(float(np.percentile(m,2.5)),3),round(float(np.percentile(m,97.5)),3)]

symid={s:i for i,s in enumerate(np.unique(SYM))}
SID=np.array([symid[s] for s in SYM])
didx=np.array([int(d[-2:]) for d in DAY])
res={}
for cid,mask in cands.items():
    for per,pdays,pm in [("dev",DEV,dev),("oos",OOS,oos)]:
        mm=mask&pm
        sel=fifo(SID,didx,TS,mm,budget=10,slots=3,hold_min=120,cooldown=1800)
        if len(sel)==0: continue
        rec={"n_sel":int(len(sel)),"signals":int(mm.sum())}
        for vn in ["market","maker_close","maker_bid"]:
            vals={3:[],4:[],5:[]}; filled=0; delays=[]
            for i in sel:
                mk=SYM[i]; t=int(TS[i]); b=BARS.get(mk)
                if b is None: continue
                j=np.searchsorted(b[:,0],t)
                if j>=len(b) or b[j,0]!=t: continue
                if vn=="market":
                    r=market_entry(mk,t); ok=True
                else:
                    P=b[j,4]*(1-(half_spread(mk,b[j,4])/1e4 if vn=="maker_bid" else 0))
                    r=sim(mk,t,P); ok=r and r["filled"]
                if ok:
                    filled+=1
                    if vn!="market": delays.append(r["delay"])
                for tp in [3,4,5]:
                    vals[tp].append(r[tp]["net"] if ok else 0.0)
            d={"fill_rate":round(filled/len(sel),3)}
            for tp in [3,4,5]:
                v=np.array(vals[tp]); d[f"tp{tp}"]=round(float(v.mean()),3)
                d[f"tp{tp}_filled_only"]=round(float(v[v!=0].mean()),3) if (v!=0).any() else None
            if vn=="market": d["tp4_ci_ep"]=block_ci(np.array(vals[4]),np.arange(len(sel))//3)
            else: d["tp4_ci_ep"]=block_ci(np.array(vals[4]),np.arange(len(sel))//3); d["median_delay_min"]=float(np.median(delays)) if delays else None
            rec[vn]=d
        res[f"{cid}|{per}"]=rec
        print(cid,per,json.dumps(rec,ensure_ascii=False)[:260],flush=True)
json.dump(res,open("research/.p114/maker_exec.json","w"),ensure_ascii=False,indent=1)
print("saved",len(res))
