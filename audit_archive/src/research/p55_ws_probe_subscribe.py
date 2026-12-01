#!/usr/bin/env python3
"""GPT 55차 트랙A — 구독 변경(subscribe lifecycle) 실측 프로브.

목적: 2계층 구조에서 계층2(후보·보유 orderbook+trade)를 **동적으로 추가/축소**할 때
      어떤 방식이 가장 안정적·무손실인지 실측으로 판정한다.

케이스
  A. 단일 소켓 유지 + **증분 구독 메시지 추가**(기존 candle 구독 위에 orderbook 추가)
     → 기존 스트림이 끊기지 않는가? 오류가 나는가? 스냅샷 폭주가 있는가?
  B. 단일 소켓에 **같은 타입 재구독**(codes 변경) → 추가인가 교체인가?
     (교체가 아니면 축소 불가 → 소켓 분리 필요)
  C. 단일 소켓 **전체 재구독**(ticket 새로 = 새 연결처럼) → 기존 구독 유지 여부
  D. **두 번째 소켓 분리**(계층1 유지 + 계층2 신규 소켓) → 계층1 무영향·계층2 독립 실패 격리

원시 결과: research/.p55_ws/probe_subscribe.json
"""
from __future__ import annotations

import asyncio
import json
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
OUT = WS / "research" / ".p55_ws"
OUT.mkdir(parents=True, exist_ok=True)
KST = timezone(timedelta(hours=9))
URL = "wss://api.upbit.com/websocket/v1"
PROBE_MARKETS = ["KRW-BTC", "KRW-ETH", "KRW-XRP", "KRW-SOL", "KRW-DOGE"]


def now_kst() -> str:
    return datetime.now(KST).isoformat(timespec="milliseconds")


def sub_msg(types: list[str], codes: list[str], tag: str) -> str:
    msg = [{"ticket": tag}]
    for t in types:
        msg.append({"type": t, "codes": codes})
    msg.append({"format": "DEFAULT"})
    return json.dumps(msg)


class Counter:
    def __init__(self):
        self.n = {"candle.1m": 0, "orderbook": 0, "trade": 0, "ticker": 0, "error": 0}
        self.codes = {k: set() for k in self.n}
        self.errors: list[dict] = []
        self.bytes = 0
        self.first_seen: dict[str, float] = {}
        self.last_seen: dict[str, float] = {}

    def feed(self, raw) -> str:
        self.bytes += len(raw)
        try:
            m = json.loads(raw)
        except Exception:
            return "unparseable"
        if "error" in m:
            self.n["error"] += 1
            self.errors.append({"ts": now_kst(), "error": m.get("error")})
            return "error"
        t = m.get("type")
        if t in self.n:
            self.n[t] += 1
            c = m.get("code")
            if c:
                self.codes[t].add(c)
            self.first_seen.setdefault(t, time.time())
            self.last_seen[t] = time.time()
        return t or "other"

    def window(self, t0: float, t1: float) -> dict:
        return {k: v for k, v in self.n.items()}


async def drain(ws, c: Counter, seconds: float, stop_when: float | None = None) -> None:
    end = time.time() + seconds
    while time.time() < end:
        if stop_when is not None and time.time() - stop_when > 0:
            return
        try:
            raw = await asyncio.wait_for(ws.recv(), timeout=0.5)
        except asyncio.TimeoutError:
            continue
        c.feed(raw)


async def case_incremental_same_socket() -> dict:
    """A: candle 5종목 → (30초 뒤) 같은 연결에 orderbook 증분 구독 메시지."""
    from websockets.asyncio.client import connect

    c = Counter()
    t0 = time.time()
    async with connect(URL, open_timeout=10, max_size=None) as ws:
        await ws.send(sub_msg(["candle.1m"], PROBE_MARKETS, "p55-probe-A"))
        await drain(ws, c, 20.0)
        pre = dict(c.n)
        await ws.send(sub_msg(["orderbook"], PROBE_MARKETS, "p55-probe-A2"))
        snap = {"after_incremental_error": len(c.errors)}
        await drain(ws, c, 35.0)
        post = dict(c.n)
        # 추가 증분(코드 1개) 도달 확인
        async def _after():
            return None
    return {
        "case": "A_same_socket_incremental",
        "counts_pre": pre,
        "counts_post": post,
        "delta": {k: post[k] - pre[k] for k in post},
        "candle_codes": sorted(c.codes["candle.1m"]),
        "orderbook_codes": sorted(c.codes["orderbook"]),
        "errors": c.errors,
        "bytes": c.bytes,
        "verdict_candle_continues": (post["candle.1m"] - pre["candle.1m"]) > 0,
        "verdict_orderbook_added": post["orderbook"] > 0 and not c.errors,
    }


async def case_resub_same_type() -> dict:
    """B: candle 3종목 구독 → 같은 연결에 candle 2종목 재구독 → 교체인지 추가인지."""
    from websockets.asyncio.client import connect

    codes_a = PROBE_MARKETS[:3]
    codes_b = PROBE_MARKETS[3:5]
    c = Counter()
    async with connect(URL, open_timeout=10, max_size=None) as ws:
        await ws.send(sub_msg(["candle.1m"], codes_a, "p55-probe-B1"))
        await drain(ws, c, 18.0)
        before = sorted(c.codes["candle.1m"])
        await ws.send(sub_msg(["candle.1m"], codes_b, "p55-probe-B2"))
        await drain(ws, c, 30.0)
        after = sorted(c.codes["candle.1m"])
    return {
        "case": "B_same_type_resubscribe",
        "codes_initial": codes_a,
        "codes_second": codes_b,
        "codes_before": before,
        "codes_after": after,
        "a_still_flowing": len(set(codes_a) & set(after)),
        "b_added": len(set(codes_b) & set(after)),
        "errors": c.errors,
        "verdict_mode": ("replace" if len(set(codes_b) & set(after)) == 2 and len(set(codes_a) & set(after)) == 0
                         else ("additive" if len(set(codes_a) & set(after)) >= 2 and len(set(codes_b) & set(after)) >= 1
                               else "unclear")),
    }


async def case_full_new_ticket() -> dict:
    """C: candle 3종목 → 새 ticket 메시지로 candle 2종목 → 기존 구독이 살아있는지."""
    from websockets.asyncio.client import connect

    codes_a = PROBE_MARKETS[:3]
    codes_b = PROBE_MARKETS[2:4]
    c = Counter()
    async with connect(URL, open_timeout=10, max_size=None) as ws:
        await ws.send(sub_msg(["candle.1m"], codes_a, "p55-probe-C1"))
        await drain(ws, c, 18.0)
        before = sorted(c.codes["candle.1m"])
        await ws.send(sub_msg(["candle.1m"], codes_b, "p55-probe-C2"))
        await drain(ws, c, 28.0)
        after = sorted(c.codes["candle.1m"])
    return {
        "case": "C_full_new_ticket",
        "codes_initial": codes_a, "codes_second": codes_b,
        "codes_before": before, "codes_after": after,
        "errors": c.errors,
        "verdict_mode": ("additive" if len(set(codes_a) & set(after)) >= 2 else "replace"),
    }


async def case_second_socket() -> dict:
    """D: 계층1(candle 5종목) 유지 + 계층2 별도 소켓(orderbook 3종목) → 상호 영향·지연."""
    from websockets.asyncio.client import connect

    c1, c2 = Counter(), Counter()
    lat = []
    t0 = time.time()

    async def tier1():
        async with connect(URL, open_timeout=10, max_size=None) as ws:
            await ws.send(sub_msg(["candle.1m"], PROBE_MARKETS, "p55-probe-D1"))
            await drain(ws, c1, 46.0)

    async def tier2():
        await asyncio.sleep(2.0)  # 계층1이 먼저 흐르는 상태에서 추가
        async with connect(URL, open_timeout=10, max_size=None) as ws:
            await ws.send(sub_msg(["orderbook", "trade"], PROBE_MARKETS[:3], "p55-probe-D2"))
            end = time.time() + 44.0
            while time.time() < end:
                try:
                    raw = await asyncio.wait_for(ws.recv(), timeout=0.5)
                except asyncio.TimeoutError:
                    continue
                c2.feed(raw)
                try:
                    m = json.loads(raw)
                    if m.get("type") == "orderbook" and m.get("timestamp"):
                        lat.append(time.time() * 1000 - float(m["timestamp"]))
                except Exception:
                    pass

    await asyncio.gather(tier1(), tier2())
    lat.sort()
    return {
        "case": "D_second_socket",
        "tier1_counts": c1.n, "tier1_errors": c1.errors,
        "tier2_counts": c2.n, "tier2_errors": c2.errors,
        "tier1_candle_codes": sorted(c1.codes["candle.1m"]),
        "tier2_orderbook_codes": sorted(c2.codes["orderbook"]),
        "tier2_trade_codes": sorted(c2.codes["trade"]),
        "tier2_ex_to_recv_ms_median": round(lat[len(lat) // 2], 1) if lat else None,
        "wall_sec": round(time.time() - t0, 1),
        "verdict_isolated": len(c1.errors) == 0 and len(c2.errors) == 0,
    }


async def case_tier2_churn() -> dict:
    """E: 계층2 소켓을 3회 재구독(코드 집합 교체)하며 계층1 candle 무손실 여부·재구독 비용."""
    from websockets.asyncio.client import connect

    c1 = Counter()
    churn = []

    async def tier1():
        async with connect(URL, open_timeout=10, max_size=None) as ws:
            await ws.send(sub_msg(["candle.1m"], PROBE_MARKETS, "p55-probe-E1"))
            await drain(ws, c1, 70.0)

    async def tier2():
        sets = [PROBE_MARKETS[:2], PROBE_MARKETS[1:4], PROBE_MARKETS[2:5]]
        for k, codes in enumerate(sets):
            t = time.time()
            async with connect(URL, open_timeout=10, max_size=None) as ws:
                await ws.send(sub_msg(["orderbook"], codes, f"p55-probe-E2-{k}"))
                c = Counter()
                await drain(ws, c, 18.0)
            churn.append({"round": k, "codes": codes, "msgs": c.n["orderbook"], "errors": c.errors,
                          "connect_to_first_msg_s": round((c.first_seen.get("candle.1m") or 0) -
                                                          (time.time() - 18.0), 3) if False else None,
                          "wall": round(time.time() - t, 1)})
            await asyncio.sleep(1.0)

    await asyncio.gather(tier1(), tier2())
    return {"case": "E_tier2_churn", "tier1_counts": c1.n, "tier1_errors": c1.errors,
            "tier1_candle_codes": sorted(c1.codes["candle.1m"]), "churn": churn}


async def main() -> None:
    out = {"generated_kst": now_kst(), "endpoint": URL, "markets": PROBE_MARKETS, "cases": {}}
    only = None
    import sys

    if len(sys.argv) > 1:
        only = set(sys.argv[1].split(","))
    plan = [("A", case_incremental_same_socket), ("B", case_resub_same_type),
            ("C", case_full_new_ticket), ("D", case_second_socket), ("E", case_tier2_churn)]
    for name, fn in plan:
        if only and name not in only:
            continue
        try:
            r = await fn()
        except Exception as e:  # noqa: BLE001
            r = {"case": name, "fatal": f"{type(e).__name__}: {e}"}
        out["cases"][name] = r
        print(f"[{name}] {json.dumps(r, ensure_ascii=False)[:600]}")
        (OUT / "probe_subscribe.json").write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"saved": str(OUT / "probe_subscribe.json")}, ensure_ascii=False))


if __name__ == "__main__":
    asyncio.run(main())
