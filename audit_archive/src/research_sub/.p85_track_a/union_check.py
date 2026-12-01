import sys, time, hashlib, json, os
sys.path.insert(0,'<WORKSPACE>/research')
import kr_history as kh
W="<WORKSPACE>/research/.p85_track_a/kr_cut"
FULL="<WORKSPACE>/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/archive/kr_1m_full_20261110_20261123.db"
mode=sys.argv[1]
if mode=="pre":
    con=kh.connect_kr(parts=[FULL])
else:
    con=kh.connect_kr(live=f"{W}/live_new.db", parts=[f"{W}/hist_new.db", FULL])
t0=time.time()
n=con.execute("select count(*) from candles_1m_all").fetchone()[0]
print(mode,"union rows",n,"count_s",round(time.time()-t0,1),flush=True)
t0=time.time(); h=hashlib.sha256(); m=0
for r in con.execute("select symbol,ts_utc,open,high,low,close,volume from candles_1m_all order by symbol,ts_utc"):
    h.update(f"{r[0]}|{r[1]}|{r[2]:.6f}|{r[3]:.6f}|{r[4]:.6f}|{r[5]:.6f}|{r[6]:.4f}\n".encode()); m+=1
print(mode,"fp",h.hexdigest()[:16],"rows",m,"fp_s",round(time.time()-t0,1),flush=True)
# 240봉 이력 요구: 통합 조회에서 종목별 보유 봉수 분포
t0=time.time()
q=con.execute("select count(*) from (select symbol,count(*) c from candles_1m_all group by symbol having c>=240)").fetchone()[0]
tot=con.execute("select count(distinct symbol) from candles_1m_all").fetchone()[0]
print(mode,"symbols>=240bars",q,"/",tot,"s",round(time.time()-t0,1),flush=True)
rng=con.execute("select min(ts_utc),max(ts_utc) from candles_1m_all").fetchone()
print(mode,"range",rng,flush=True)
res={"mode":mode,"union_rows":n,"fp":h.hexdigest(),"rows_fp":m,"symbols_240":q,"symbols":tot,"range":list(rng)}
json.dump(res,open(f"{W}/union_{mode}.json","w"),ensure_ascii=False,indent=1)
con.close()
