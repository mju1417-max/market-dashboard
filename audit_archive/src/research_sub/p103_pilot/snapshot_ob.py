import json,time,urllib.request
UA="Mozilla/5.0 (P103Pilot/1.0)"
UP="https://api.upbit.com"; BN="https://data-api.binance.vision"
def gj(u,n=3):
    for i in range(n):
        try:
            t=time.time()
            r=urllib.request.urlopen(urllib.request.Request(u,headers={"User-Agent":UA}),timeout=12)
            b=r.read(); return json.loads(b), round((time.time()-t)*1000,1), len(b)
        except Exception as e:
            if i==n-1: return {"_err":str(e)},None,0
            time.sleep(0.3)
uni=json.loads(open("data/universe.json").read())["universe"]
mk=[u["market"] for u in uni]
out={"asof":time.strftime("%Y-%m-%dT%H:%M:%S%z"),"up":{},"bn":{},"rtt":{}}
rtt={"up_ob":[], "bn_depth":[], "up_ticker":[], "bn_ticker":[], "up_candle":[], "bn_candle":[]}
# 업비트 호가 (30개씩)
for i in range(0,len(mk),30):
    d,ms,n=gj(f"{UP}/v1/orderbook?markets={','.join(mk[i:i+30])}")
    rtt["up_ob"].append(ms)
    if isinstance(d,dict) and "_err" in d: print("ob err",d); continue
    for o in d:
        u=o["orderbook_units"][0]
        out["up"][o["market"]]={"bid":u["bid_price"],"ask":u["ask_price"],
            "bid_sz":u["bid_size"],"ask_sz":u["ask_size"],
            "total_bid":o["total_bid_size"],"total_ask":o["total_ask_size"]}
# 바이낸스 depth
for u in uni:
    d,ms,n=gj(f"{BN}/api/v3/depth?symbol={u['bn']}&limit=5"); rtt["bn_depth"].append(ms)
    if isinstance(d,dict) and "bids" in d:
        out["bn"][u["bn"]]={"bid":float(d["bids"][0][0]),"ask":float(d["asks"][0][0]),
            "bid_sz":float(d["bids"][0][1]),"ask_sz":float(d["asks"][0][1])}
# RTT 반복 측정
for k,u in [("up_ticker",UP+"/v1/ticker?markets=KRW-BTC"),("bn_ticker",BN+"/api/v3/ticker/price?symbol=BTCUSDT"),
            ("up_candle",UP+"/v1/candles/minutes/1?market=KRW-BTC&count=2"),("bn_candle",BN+"/api/v3/klines?symbol=BTCUSDT&interval=1m&limit=2")]:
    for _ in range(15):
        d,ms,n=gj(u); rtt[k].append(ms)
out["rtt"]=rtt
# 서버·로컬 시각
d,_,_=gj(BN+"/api/v3/time"); out["bn_server_ms"]=d.get("serverTime")
d,_,_=gj(UP+"/v1/ticker?markets=KRW-BTC"); out["up_ts_ms"]=d[0]["trade_timestamp"] if isinstance(d,list) else None
out["local_ms"]=int(time.time()*1000)
open("data/orderbook_snapshot.json","w").write(json.dumps(out,ensure_ascii=False))
import statistics as st
for k,v in rtt.items():
    v=[x for x in v if x]; 
    if v: print(k,"n",len(v),"p50",st.median(v),"max",max(v))
print("local-bn",out["local_ms"]-out["bn_server_ms"],"local-up",out["local_ms"]-out["up_ts_ms"])
print("symbols up",len(out["up"]),"bn",len(out["bn"]))
