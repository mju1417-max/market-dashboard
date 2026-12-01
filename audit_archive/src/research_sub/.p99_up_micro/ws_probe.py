#!/usr/bin/env python3
"""P99 보조: 업비트 WebSocket trade 스트림으로 302종목 체결을 60초 수신할 때의 비용 실측.

REST /trades/ticks 전종목 스캔(회당 15.4MB·40초, 분당 302요청)의 대안 비교용.
수신만 하며 주문·구독 외 동작 없음.
"""
import asyncio, json, time, statistics, sys
import websockets

WS = "wss://api.upbit.com/websocket/v1"
SECS = 60


async def run(codes):
    sub = [{"ticket": "p99pilot"}, {"type": "trade", "codes": codes}, {"format": "DEFAULT"}]
    n = 0
    bytes_ = 0
    lags = []
    per = {}
    t0 = time.time()
    async with websockets.connect(WS, max_size=2 ** 22, ping_interval=20) as w:
        await w.send(json.dumps(sub))
        while time.time() - t0 < SECS:
            try:
                msg = await asyncio.wait_for(w.recv(), timeout=SECS)
            except asyncio.TimeoutError:
                break
            n += 1
            bytes_ += len(msg) if isinstance(msg, (bytes, str)) else 0
            try:
                d = json.loads(msg)
            except Exception:
                continue
            if isinstance(d, dict) and d.get("type") == "trade":
                m = d.get("code")
                per[m] = per.get(m, 0) + 1
                ts = d.get("trade_timestamp") or d.get("timestamp")
                if ts:
                    lags.append(time.time() - ts / 1000.0)
    el = time.time() - t0
    out = {"subscribed_markets": len(codes), "seconds": round(el, 1), "messages": n,
           "msg_per_sec": round(n / el, 1), "MB_total": round(bytes_ / 1048576, 2),
           "MB_per_min": round(bytes_ / 1048576 / el * 60, 2),
           "markets_with_trades": len(per), "lag_median_ms": round(statistics.median(lags) * 1000, 1) if lags else None,
           "lag_p90_ms": round(sorted(lags)[int(len(lags) * .9)] * 1000, 1) if lags else None}
    return out


def main():
    import urllib.request

    def get(u):
        with urllib.request.urlopen(u, timeout=15) as r:
            return json.loads(r.read())
    mk = [x["market"] for x in get("https://api.upbit.com/v1/market/all") if x["market"].startswith("KRW-")]
    res = {"all_markets": len(mk)}
    res["full_302"] = asyncio.run(run(mk))
    print(json.dumps(res, ensure_ascii=False, indent=1))
    with open("<WORKSPACE>/research/.p99_up_micro/ws_probe.json", "w") as f:
        json.dump(res, f, ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()
