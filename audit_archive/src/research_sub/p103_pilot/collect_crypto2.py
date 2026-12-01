#!/usr/bin/env python3
"""P103: 업비트 KRW vs 바이낸스 USDT 1분봉 수집 (재개 가능·호출당 시간예산)."""
import json, time, urllib.request, urllib.parse, os, sys
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
UA = "Mozilla/5.0 (P103Pilot/1.0)"
OUT = Path("<WORKSPACE>/research/p103_pilot/data"); OUT.mkdir(parents=True, exist_ok=True)
SYMDIR = OUT/"sym"; SYMDIR.mkdir(exist_ok=True)
DAYS = float(os.environ.get("DAYS", "3"))
BUDGET = float(os.environ.get("BUDGET_S", "230"))
T0 = time.time()

def get_json(url, timeout=15, retries=3):
    for i in range(retries):
        try:
            r = urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"}), timeout=timeout)
            return json.loads(r.read())
        except Exception:
            if i == retries-1: raise
            time.sleep(0.4*(i+1))

UP="https://api.upbit.com"; BN="https://data-api.binance.vision"

def bn_klines(sym, start_ms, end_ms):
    rows=[]; cur=start_ms
    while cur < end_ms:
        d = get_json(f"{BN}/api/v3/klines?symbol={sym}&interval=1m&startTime={cur}&endTime={end_ms}&limit=1000")
        if not d: break
        rows += [[k[0]//1000, float(k[1]), float(k[2]), float(k[3]), float(k[4]), float(k[5]), float(k[7]), int(k[8])] for k in d]
        cur = d[-1][0]+60000
        if len(d)<1000: break
    return rows

def up_klines(market, end_dt, n_min):
    rows={}; to=end_dt; got=0
    while got < n_min:
        d = get_json(f"{UP}/v1/candles/minutes/1?market={market}&count=200&to={urllib.parse.quote(to.strftime('%Y-%m-%d %H:%M:%S'))}")
        if not d: break
        for c in d:
            ts=int(datetime.fromisoformat(c["candle_date_time_utc"]).replace(tzinfo=timezone.utc).timestamp())
            rows[ts]=[ts,float(c["opening_price"]),float(c["high_price"]),float(c["low_price"]),float(c["trade_price"]),float(c["candle_acc_trade_volume"]),float(c["candle_acc_trade_price"])]
        got+=len(d)
        to=datetime.fromisoformat(d[-1]["candle_date_time_utc"]).replace(tzinfo=timezone.utc)-timedelta(minutes=1)
        if len(d)<200: break
    return [rows[k] for k in sorted(rows)]

def build_universe(nsym=60):
    mk=get_json(UP+"/v1/market/all"); krw=[m["market"] for m in mk if m["market"].startswith("KRW-")]
    tk={}
    for i in range(0,len(krw),90):
        for t in get_json(UP+"/v1/ticker?markets="+",".join(krw[i:i+90])): tk[t["market"]]=t
    STABLE={"KRW-USDT","KRW-USDC","KRW-USDE","KRW-DAI","KRW-BUSD","KRW-TUSD","KRW-USDS","KRW-FDUSD","KRW-PYUSD"}
    info=get_json(BN+"/api/v3/exchangeInfo")
    trad={s["symbol"] for s in info["symbols"] if s["quoteAsset"]=="USDT" and s["status"]=="TRADING"}
    ranked=sorted([(m,t) for m,t in tk.items() if m not in STABLE], key=lambda x:-x[1]["acc_trade_price_24h"])
    uni=[]
    for m,t in ranked:
        base=m.split("-",1)[1]; sym=base+"USDT"
        if sym in trad and t["trade_price"]>=10:
            uni.append({"market":m,"base":base,"bn":sym,"up_price":t["trade_price"],"up_acc_24h":t["acc_trade_price_24h"]})
        if len(uni)>=nsym: break
    # 바이낸스 가격 배치
    prices={}
    for i in range(0,len(uni),20):
        pr=get_json(BN+"/api/v3/ticker/price?symbols="+json.dumps([u["bn"] for u in uni[i:i+20]]).replace(" ",""))
        for p in pr: prices[p["symbol"]]=float(p["price"])
    for u in uni: u["bn_price"]=prices.get(u["bn"])
    return uni

def main():
    now=datetime.now(timezone.utc); end_dt=now.replace(second=0,microsecond=0)
    start_dt=end_dt-timedelta(days=DAYS)
    uni_p=OUT/"universe.json"
    if uni_p.exists():
        U=json.loads(uni_p.read_text())
        if datetime.fromisoformat(U["end"]) > end_dt-timedelta(hours=6): uni=U["universe"]
        else: uni=None
    else: uni=None
    if uni is None:
        uni=build_universe(int(os.environ.get("NSYM","60")))
        uni_p.write_text(json.dumps({"asof":now.isoformat(),"start":start_dt.isoformat(),"end":end_dt.isoformat(),"universe":uni},ensure_ascii=False,indent=1),encoding="utf-8")
    print("universe",len(uni),"elapsed",round(time.time()-T0,1),flush=True)

    todo=[u for u in uni if not (SYMDIR/f"{u['market']}.json").exists()]
    done=0
    def one(u):
        up=up_klines(u["market"], end_dt-timedelta(minutes=1), int(DAYS*1440))
        bn=bn_klines(u["bn"], int(start_dt.timestamp()*1000), int(end_dt.timestamp()*1000))
        return up,bn
    with ThreadPoolExecutor(max_workers=int(os.environ.get("WORKERS","6"))) as ex:
        futs={ex.submit(one,u):u for u in todo}
        for f,u in list(futs.items()):
            if time.time()-T0 > BUDGET:
                print("budget stop, remaining", len([x for x in futs.values() if not (SYMDIR/f"{x['market']}.json").exists()]),flush=True)
                break
            try:
                up,bn=f.result(timeout=max(5,BUDGET-(time.time()-T0)))
                (SYMDIR/f"{u['market']}.json").write_text(json.dumps({"up":up,"bn":bn}),encoding="utf-8")
                done+=1
                print(f"ok {u['market']} up={len(up)} bn={len(bn)} done={done}/{len(todo)} t={round(time.time()-T0,1)}",flush=True)
            except Exception as e:
                print("err",u["market"],repr(e)[:120],flush=True)
    left=[u['market'] for u in uni if not (SYMDIR/f"{u['market']}.json").exists()]
    print("LEFT",len(left),left[:10],flush=True)

main()
