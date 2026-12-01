import sys, json, sqlite3, numpy as np
sys.path.insert(0,"<WORKSPACE>/research")
import auto_researcher as AR, online_evaluator as OE
UP=str(AR.MARKETS["UP"]["db"])
lo=int(AR.day_start_ts("UP",20773)); hi=int(AR.day_start_ts("UP",20775))
c=sqlite3.connect("file:%s?mode=ro"%UP,uri=True)
by={}; tv={}
for m,ts,tp,cl in c.execute("select market,ts_utc,trade_price,close from candles_1m where ts_utc>=? and ts_utc<?",
                            (AR.fmt_ts("UP",lo),AR.fmt_ts("UP",hi))):
    ep=int(AR._dt.datetime.strptime(ts,"%Y-%m-%dT%H:%M:%S").replace(tzinfo=AR._dt.timezone.utc).timestamp())
    by.setdefault(m,[]).append(ep); tv[m]=tv.get(m,0.0)+float(tp)
c.close()
def maxseg(v):
    arr=np.asarray(sorted(v),dtype=np.int64); b=0
    for s0,e0 in OE.segments(arr): b=max(b,e0-s0)
    return b
order=sorted(tv, key=lambda m:-tv[m])
audit=json.load(open("<WORKSPACE>/research/.bk18/coverage_audit_after_backfill_20261120.json"))
cont={s["symbol"] for s in audit["symbols"] if s["reason"]!="라벨 가능 122봉 구간 없음" or s["recomputed_rows"]>0}
# 31개(④) = max_run 기준 판정은 audit reason 으로 정확히 알 수 없으므로 max_seg 로 다시 센다
res={}
for n in (20,40,60,80,100,120):
    sub=order[:n]
    ok=[m for m in sub if maxseg(by[m])>=122]
    res[f"top{n}"]=dict(n=n, ge122=len(ok), pct=round(100*len(ok)/n,1),
                        tv_share=round(100*sum(tv[m] for m in sub)/sum(tv.values()),1),
                        symbols_ge122=ok)
tot_ge=[m for m in by if maxseg(by[m])>=122]
print("전체 max_seg>=122:",len(tot_ge))
for k,v in res.items():
    print(k, v["ge122"], v["pct"],"%  거래대금점유",v["tv_share"],"%")
json.dump(dict(all_ge122=len(tot_ge),subsets=res,
               note="DEV창(11-16~11-17 KST) 백필 후 DB 기준 max_seg(간격<=90s)>=122"),
          open("<WORKSPACE>/research/.bk18/liquid_subset.json","w"),ensure_ascii=False,indent=1)
