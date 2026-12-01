#!/usr/bin/env python3
"""P103 라이브 2: BN/UP WS 동시 수신, 초 단위 선행시차·수신지연 (단일 연결·시간종료 보장)."""
import asyncio, json, time, os
from pathlib import Path
import websockets

SECS = float(os.environ.get("SECS", "200")); NSYM = int(os.environ.get("NSYM", "15"))
OUT = Path("data/live"); OUT.mkdir(parents=True, exist_ok=True)
uni = json.loads(Path("data/universe.json").read_text())["universe"][:NSYM]
rec = []; rtt = []

async def bn(t_end):
    url = "wss://data-stream.binance.vision/stream?streams=" + "/".join(f"{u['bn'].lower()}@trade" for u in uni)
    ws = await websockets.connect(url, open_timeout=10, ping_interval=20)
    while time.time() < t_end:
        try:
            m = await asyncio.wait_for(ws.recv(), timeout=max(0.5, t_end-time.time()))
        except asyncio.TimeoutError:
            break
        now = time.time(); d = json.loads(m)["data"]
        rec.append(["bn", d["s"], round(now,3), round(d["T"]/1000.0,3), float(d["p"])])
    await ws.close()

async def up(t_end):
    ws = await websockets.connect("wss://api.upbit.com/websocket/v1", open_timeout=10, ping_interval=20)
    await ws.send(json.dumps([{"ticket":"p103"},{"type":"trade","codes":[u["market"] for u in uni]}]))
    while time.time() < t_end:
        try:
            m = await asyncio.wait_for(ws.recv(), timeout=max(0.5, t_end-time.time()))
        except asyncio.TimeoutError:
            break
        now = time.time(); d = json.loads(m)
        rec.append(["up", d["code"], round(now,3), round(d["trade_timestamp"]/1000.0,3), float(d["trade_price"])])
    await ws.close()

async def main():
    t0 = time.time(); t_end = t0 + SECS
    await asyncio.gather(bn(t_end), up(t_end))
    tag = time.strftime("%Y%m%d_%H%M%S")
    p = OUT/f"live_{tag}.json"
    p.write_text(json.dumps({"start": time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(t0)), "secs": SECS,
        "syms": [[u["market"], u["bn"]] for u in uni], "rec": rec}))
    print("saved", p, "rec", len(rec), "bn", sum(1 for r in rec if r[0]=="bn"), "up", sum(1 for r in rec if r[0]=="up"),
          "elapsed", round(time.time()-t0,1), flush=True)

asyncio.run(main())
