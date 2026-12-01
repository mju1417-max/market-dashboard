#!/usr/bin/env python3
"""P103 파일럿: 업비트 KRW vs 바이낸스 USDT 1분봉 3일치 수집 (읽기 전용·외부 시세만)."""
import json, time, urllib.request, urllib.error, os, sys
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
UA = "Mozilla/5.0 (P103Pilot/1.0)"
OUT = Path("<WORKSPACE>/research/p103_pilot/data")
OUT.mkdir(parents=True, exist_ok=True)
DAYS = float(os.environ.get("DAYS", "3"))

def get_json(url, timeout=15, retries=3):
    for i in range(retries):
        try:
            r = urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"}), timeout=timeout)
            return json.loads(r.read())
        except Exception as e:
            if i == retries - 1:
                raise
            time.sleep(0.4 * (i + 1))

UP = "https://api.upbit.com"
BN = "https://data-api.binance.vision"

def upbit_markets():
    mk = get_json(UP + "/v1/market/all")
    return [m["market"] for m in mk if m["market"].startswith("KRW-")]

def upbit_tickers(krw):
    out = {}
    for i in range(0, len(krw), 90):
        chunk = krw[i:i+90]
        for t in get_json(UP + "/v1/ticker?markets=" + ",".join(chunk)):
            out[t["market"]] = t
    return out

def bn_symbols():
    info = get_json(BN + "/api/v3/exchangeInfo")
    return {s["symbol"]: s for s in info["symbols"] if s["quoteAsset"] == "USDT" and s["status"] == "TRADING"}

def bn_klines(sym, start_ms, end_ms):
    rows = []
    cur = start_ms
    while cur < end_ms:
        u = f"{BN}/api/v3/klines?symbol={sym}&interval=1m&startTime={cur}&endTime={end_ms}&limit=1000"
        d = get_json(u)
        if not d:
            break
        for k in d:
            rows.append((k[0]//1000, float(k[1]), float(k[2]), float(k[3]), float(k[4]), float(k[5]), float(k[7]), int(k[8])))
        cur = d[-1][0] + 60000
        if len(d) < 1000:
            break
        time.sleep(0.12)
    return rows

def up_klines(market, end_dt, n_min):
    rows = {}
    to = end_dt
    got = 0
    while got < n_min:
        u = f"{UP}/v1/candles/minutes/1?market={market}&count=200&to={to.strftime('%Y-%m-%d %H:%M:%S')}"
        d = get_json(u)
        if not d:
            break
        for c in d:
            ts = int(datetime.fromisoformat(c["candle_date_time_utc"]).replace(tzinfo=timezone.utc).timestamp())
            rows[ts] = (ts, float(c["opening_price"]), float(c["high_price"]), float(c["low_price"]),
                        float(c["trade_price"]), float(c["candle_acc_trade_volume"]), float(c["candle_acc_trade_price"]))
        got += len(d)
        last = datetime.fromisoformat(d[-1]["candle_date_time_utc"]).replace(tzinfo=timezone.utc)
        to = last - timedelta(minutes=1)
        time.sleep(0.11)
    return [rows[k] for k in sorted(rows)]

def main():
    now = datetime.now(timezone.utc)
    end_dt = now.replace(second=0, microsecond=0)
    start_dt = end_dt - timedelta(days=DAYS)
    start_ms = int(start_dt.timestamp()*1000)
    end_ms = int(end_dt.timestamp()*1000)
    n_min = int(DAYS*1440)

    krw = upbit_markets()
    tk = upbit_tickers(krw)
    STABLE = {"KRW-USDT","KRW-USDC","KRW-USDE","KRW-DAI","KRW-BUSD","KRW-TUSD","KRW-USDS","KRW-FDUSD","KRW-PYUSD"}
    ranked = sorted([(m,t) for m,t in tk.items() if m not in STABLE], key=lambda x: -x[1]["acc_trade_price_24h"])
    bns = bn_symbols()
    uni = []
    for m,t in ranked:
        base = m.split("-",1)[1]
        sym = base + "USDT"
        if sym in bns and t["trade_price"] >= 10:
            uni.append({"market": m, "base": base, "bn": sym,
                        "up_price": t["trade_price"], "up_acc_24h": t["acc_trade_price_24h"],
                        "bn_price": float(get_json(f"{BN}/api/v3/ticker/price?symbol={sym}")["price"])})
        if len(uni) >= int(os.environ.get("NSYM","60")):
            break
    Path(OUT/"universe.json").write_text(json.dumps({"asof": now.isoformat(), "start": start_dt.isoformat(),
        "end": end_dt.isoformat(), "universe": uni}, ensure_ascii=False, indent=1), encoding="utf-8")
    print("universe", len(uni), flush=True)

    def one(item):
        m = item["market"]
        try:
            up = up_klines(m, end_dt - timedelta(minutes=1), n_min)
            bn = bn_klines(item["bn"], start_ms, end_ms)
        except Exception as e:
            return m, None, str(e)
        return m, {"up": up, "bn": bn}, None

    res, errs = {}, []
    with ThreadPoolExecutor(max_workers=int(os.environ.get("WORKERS","5"))) as ex:
        for i,(m,d,e) in enumerate(ex.map(one, uni)):
            if d: res[m]=d
            else: errs.append((m,e))
            if i % 10 == 0: print(f"{i+1}/{len(uni)} {m} rows_up={len(d['up']) if d else 0} rows_bn={len(d['bn']) if d else 0}", flush=True)
    Path(OUT/"klines_1m.json").write_text(json.dumps({"meta":{"collected":datetime.now(timezone.utc).isoformat(),
        "days":DAYS,"n_sym":len(res),"errors":errs}, "data":res}), encoding="utf-8")
    print("done", len(res), "errors", len(errs), flush=True)
    for e in errs[:10]: print(" ERR", e, flush=True)

main()
