#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/.p57_track_a/ws5_probe.py — 57차 트랙A 항목2: 300종목 5단 호가·체결·1분봉 WS 연속수신 실측 프로브

목적
  · 현재 실행환경에서 **한 번의 프로세스가 실제로 몇 초까지 끊김 없이 300종목 WS 를 받을 수 있는지**를
    초 단위로 남긴다(초당 수신 건수·바이트·연결 유지 여부). shell 300초 상한 / 백그라운드 종료 실측에 쓴다.
  · 저장 용량 산정 근거: 30단 원본 대비 **5단으로 줄였을 때의 실제 바이트**를 메시지마다 계산한다.
  · 관측 공백 산정 근거: 구독 직후 **종목별 첫 호가 도착 시각**(워밍업) 을 남긴다.

경계
  · 읽기 전용: upbit_1m.db 는 mode=ro 로 유니버스만 읽는다. 주문 없음, 쓰기는 --out/--heartbeat 두 파일뿐.
  · 운영 수집기·동결·예산·원장 무수정. REST 호출 0건(유니버스는 로컬 DB).

사용
  python3 research/.p57_track_a/ws5_probe.py --seconds 600 --markets 300 --out OUT.json --heartbeat HB.jsonl
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import signal
import sqlite3
import statistics
import sys
import time
from pathlib import Path

import websockets

WS = Path("<WORKSPACE>")
UP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
WS_URL = "wss://api.upbit.com/websocket/v1"


def universe(n: int) -> list[str]:
    con = sqlite3.connect(f"file:{UP_DB}?mode=ro", uri=True)
    try:
        rows = con.execute(
            "SELECT market, SUM(close*volume) AS v FROM candles_1m "
            "WHERE market LIKE 'KRW-%' AND ts_utc >= (SELECT MAX(ts_utc) FROM candles_1m) - 86400 "
            "GROUP BY market ORDER BY v DESC LIMIT ?", (n,)).fetchall()
    finally:
        con.close()
    return [r[0] for r in rows]


class Probe:
    def __init__(self, codes, seconds, out_path, hb_path):
        self.codes = codes
        self.seconds = seconds
        self.out_path = Path(out_path)
        self.hb_path = Path(hb_path)
        self.t0 = time.monotonic()
        self.wall0 = time.time()
        self.pid = os.getpid()
        self.msgs = {"orderbook": 0, "trade": 0, "candle.1m": 0, "ticker": 0, "error": 0}
        self.bytes = {"orderbook": 0, "trade": 0, "candle.1m": 0, "ticker": 0, "error": 0}
        self.bytes_l5 = {"orderbook": 0}
        self.first_book = {}
        self.first_any = None
        self.per_sec = []
        self.connects = 0
        self.reconnects = 0
        self.errors = []
        self._cur = {"sec": 0, "msgs": 0, "bytes": 0, "book": 0}
        self.last_msg_mono = None
        self.close_info = []
        self.hb = self.hb_path.open("a", encoding="utf-8")

    def beat(self, note=""):
        rec = {"pid": self.pid, "mono": round(time.monotonic(), 3),
               "elapsed": round(time.monotonic() - self.t0, 2), "wall": round(time.time(), 3),
               "msgs_total": sum(self.msgs.values()),
               "last_msg_ago": (round(time.monotonic() - self.last_msg_mono, 2)
                                if self.last_msg_mono else None),
               "note": note}
        self.hb.write(json.dumps(rec) + "\n")
        self.hb.flush()

    async def beater(self, stop_evt):
        """메시지 유무와 무관하게 5초마다 박동한다(프로세스 생존 vs 수신 정지를 구분하기 위해)."""
        while not stop_evt.is_set():
            self.beat("alive")
            try:
                await asyncio.wait_for(stop_evt.wait(), timeout=5.0)
            except asyncio.TimeoutError:
                continue

    def on_msg(self, raw: bytes | str):
        self.last_msg_mono = time.monotonic()
        nbytes = len(raw)
        try:
            m = json.loads(raw)
        except Exception:
            self.msgs["error"] += 1
            self.errors.append({"kind": "unparseable", "ts": round(time.time(), 3)})
            return
        if not isinstance(m, dict):
            return
        typ = m.get("type") or ("error" if "error" in m else "unknown")
        if typ not in self.msgs:
            typ = "error" if "error" in m else "unknown"
        if typ in self.msgs:
            self.msgs[typ] += 1
            self.bytes[typ] = self.bytes.get(typ, 0) + nbytes
        if typ == "orderbook":
            code = m.get("code")
            now_el = time.monotonic() - self.t0
            if code and code not in self.first_book:
                self.first_book[code] = round(now_el, 3)
            if self.first_any is None:
                self.first_any = round(now_el, 3)
            units = m.get("orderbook_units") or []
            l5 = [{"p": u.get("ask_price"), "s": u.get("ask_size")} for u in units[:5]]
            l5b = [{"p": u.get("bid_price"), "s": u.get("bid_size")} for u in units[:5]]
            self.bytes_l5["orderbook"] += len(json.dumps({"c": code, "a": l5, "b": l5b},
                                                         separators=(",", ":")).encode())
        if self.first_any is None and typ != "error":
            self.first_any = round(time.monotonic() - self.t0, 3)
        self._cur["msgs"] += 1
        self._cur["bytes"] += nbytes
        if typ == "orderbook":
            self._cur["book"] += 1
        el = time.monotonic() - self.t0
        sec = int(el)
        while self._cur["sec"] < sec:
            self.per_sec.append(dict(self._cur))
            self._cur = {"sec": self._cur["sec"] + 1, "msgs": 0, "bytes": 0, "book": 0}


    async def run(self):
        sub = [{"ticket": f"p57-{self.pid}"}]
        sub.append({"type": "orderbook", "codes": self.codes})
        sub.append({"type": "trade", "codes": self.codes})
        sub.append({"type": "candle.1m", "codes": self.codes})
        sub.append({"format": "DEFAULT"})
        payload = json.dumps(sub)
        self.beat("start")
        stop_evt = asyncio.Event()
        bt = asyncio.create_task(self.beater(stop_evt))
        deadline = self.t0 + self.seconds
        subscribe_sent = None
        try:
            async with websockets.connect(WS_URL, ping_interval=20, ping_timeout=20, close_timeout=5) as ws:
                self.connects += 1
                await ws.send(payload)
                subscribe_sent = round(time.monotonic() - self.t0, 3)
                while time.monotonic() < deadline:
                    timeout = max(0.05, deadline - time.monotonic())
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=min(1.0, timeout))
                    except asyncio.TimeoutError:
                        continue
                    self.on_msg(raw)
            self.close_info.append({"elapsed": round(time.monotonic() - self.t0, 2), "kind": "clean_close"})
        except websockets.exceptions.ConnectionClosed as exc:
            self.close_info.append({"elapsed": round(time.monotonic() - self.t0, 2), "kind": "connection_closed",
                                    "code": getattr(exc, "code", None), "reason": str(getattr(exc, "reason", ""))[:200]})
            raise
        finally:
            stop_evt.set()
            self.beat("stop_try")
            bt.cancel()
        return subscribe_sent

    def summary(self, subscribe_sent=None, terminated=False):
        wall = time.monotonic() - self.t0
        secs = max(1e-9, wall)
        l5_rate_ratio = (self.bytes_l5["orderbook"] / self.bytes["orderbook"]) if self.bytes["orderbook"] else None
        return {
            "pid": self.pid,
            "codes": len(self.codes),
            "requested_seconds": self.seconds,
            "observed_seconds": round(wall, 2),
            "started_wall": self.wall0,
            "ended_wall": time.time(),
            "terminated_early": terminated,
            "subscribe_sent_at_s": subscribe_sent,
            "connects": self.connects,
            "reconnects": self.reconnects,
            "msgs": self.msgs,
            "msgs_per_sec": round(sum(self.msgs.values()) / secs, 2),
            "bytes": self.bytes,
            "bytes_per_sec": round(sum(self.bytes.values()) / secs, 1),
            "kbps": round(sum(self.bytes.values()) / secs / 1024.0, 2),
            "orderbook_l5_bytes_share": round(l5_rate_ratio, 4) if l5_rate_ratio else None,
            "orderbook_l5_bytes_per_sec": round(self.bytes_l5["orderbook"] / secs, 1),
            "first_msg_at_s": self.first_any,
            "first_book_symbols_1s": sum(1 for v in self.first_book.values() if v <= 1.0),
            "first_book_symbols_3s": sum(1 for v in self.first_book.values() if v <= 3.0),
            "first_book_symbols_5s": sum(1 for v in self.first_book.values() if v <= 5.0),
            "first_book_symbols_10s": sum(1 for v in self.first_book.values() if v <= 10.0),
            "first_book_symbols_all": len(self.first_book),
            "first_book_ms_median": round(statistics.median(self.first_book.values()) * 1000, 1) if self.first_book else None,
            "first_book_ms_p90": round(sorted(self.first_book.values())[int(0.9 * (len(self.first_book) - 1))] * 1000, 1) if self.first_book else None,
            "close_info": self.close_info,
            "errors": self.errors[:20],
            "per_sec_len": len(self.per_sec),
            "per_sec_gaps": [i for i in range(1, len(self.per_sec)) if self.per_sec[i]["msgs"] == 0],
            "wall_clock_permitted_max": 300,
        }


async def main_async(a):
    codes = universe(a.markets)
    p = Probe(codes, a.seconds, a.out, a.heartbeat)
    stop = {"flag": False}

    def handler(signum, frame):
        stop["flag"] = True

    for s in (signal.SIGTERM, signal.SIGINT):
        try:
            signal.signal(s, handler)
        except Exception:
            pass
    try:
        sub_sent = await p.run()
    except Exception as exc:  # noqa: BLE001
        p.errors.append({"kind": "fatal", "error": f"{type(exc).__name__}: {exc}"})
        sub_sent = None
    p.beat("finally")
    s = p.summary(sub_sent, terminated=stop["flag"])
    Path(a.out).write_text(json.dumps(s, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({"ok": True, "out": a.out, "observed_seconds": s["observed_seconds"],
                      "msgs_per_sec": s["msgs_per_sec"], "kbps": s["kbps"],
                      "codes": s["codes"], "errors": len(s["errors"])}, ensure_ascii=False))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seconds", type=float, default=600)
    ap.add_argument("--markets", type=int, default=300)
    ap.add_argument("--out", required=True)
    ap.add_argument("--heartbeat", required=True)
    a = ap.parse_args()
    asyncio.run(main_async(a))


if __name__ == "__main__":
    main()
