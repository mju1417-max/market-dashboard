#!/usr/bin/env python3
"""P103 라이브: 바이낸스·업비트 WS 동시 수신 → 초 단위 선행 시차·수신 지연 실측."""
import asyncio, json, time, os, sys
from pathlib import Path
import websockets

SECS = float(os.environ.get("SECS", "240"))
NSYM = int(os.environ.get("NSYM", "15"))
OUT = Path("data/live"); OUT.mkdir(parents=True, exist_ok=True)
uni = json.loads(Path("data/universe.json").read_text())["universe"][:NSYM]
bnsyms = [u["bn"].lower() for u in uni]
upcodes = [u["market"] for u in uni]

rec = []   # (side, symbol, local_recv, exch_ts, price)
raw_lat = []

async def bn():
    url = "wss://data-stream.binance.vision/stream?streams=" + "/".join(f"{s}@trade" for s in bnsyms)
    async for ws in websockets.connect(url, open_timeout=10, ping_interval=20, max_queue=None):
        try:
            async with ws:
                t_end = time.time() + SECS
                while time.time() < t_end:
                    m = await asyncio.wait_for(ws.recv(), timeout=5)
                    now = time.time()
                    d = json.loads(m)["data"]
                    rec.append(("bn", d["s"], now, d["T"]/1000.0, float(d["p"])))
        except Exception as e:
            print("bn err", repr(e)[:80], flush=True); await asyncio.sleep(1)

async def up():
    async for ws in websockets.connect("wss://api.upbit.com/websocket/v1", open_timeout=10, ping_interval=20):
        try:
            async with ws:
                await ws.send(json.dumps([{"ticket":"p103"},{"type":"trade","codes":upcodes}]))
                t_end = time.time() + SECS
                while time.time() < t_end:
                    m = await asyncio.wait_for(ws.recv(), timeout=5)
                    now = time.time()
                    d = json.loads(m)
                    rec.append(("up", d["code"], now, d["trade_timestamp"]/1000.0, float(d["trade_price"])))
        except Exception as e:
            print("up err", repr(e)[:80], flush=True); await asyncio.sleep(1)

async def rtt():
    import urllib.request
    t_end = time.time() + SECS
    while time.time() < t_end:
        for side, u in (("bn_rest", "https://data-api.binance.vision/api/v3/time"), ("up_rest", "https://api.upbit.com/v1/ticker?markets=KRW-BTC")):
            try:
                t0 = time.time()
                await asyncio.get_event_loop().run_in_executor(None, lambda u=u: urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent":"p103"}), timeout=8).read())
                raw_lat.append((side, time.time(), round((time.time()-t0)*1000, 1)))
            except Exception: pass
        await asyncio.sleep(8)

async def main():
    await asyncio.gather(bn(), up(), rtt())
    tag = time.strftime("%H%M%S")
    (OUT/f"live_{tag}.json").write_text(json.dumps({"start": time.strftime("%Y-%m-%dT%H:%M:%S"), "secs": SECS,
        "syms": [(u["market"], u["bn"]) for u in uni], "rec": rec, "rtt": raw_lat}))
    print("saved", tag, "records", len(rec), "bn", sum(1 for r in rec if r[0]=="bn"), "up", sum(1 for r in rec if r[0]=="up"), flush=True)

asyncio.run(main())
