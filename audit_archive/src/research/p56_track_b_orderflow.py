#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p56_track_b_orderflow.py — GPT 56차 트랙B (P1 300종목 수급 실측·장기설계 / P3 5단 불균형 재검증 / P2 탐지·매매 분리)

지시(GPT 제56차 `#11765` 트랙B)
  P1  300종목 최우선 5단 호가·체결 독립 실측(새 시간대) + 5일 복제·14일 미래검증용 장기 수집 설계·디스크 산정
      ① 적극 매수·매도 체결대금 ② 30s·1m·3m CVD ③ 최우선 5단 vs 전체 15단 불균형
      ④ 매도호가 유동성 감소·재충전(감소를 '취소'로 단정 금지) ⑤ 스프레드·1백만원 호가충격·유동성 국면
      ⑥ 급등 5·15·30·60분 전 변화(관측 창 내) ⑦ 미관측 급등 사건·관측 실패 종목 구분 기록
  P3  제55차 5단 호가불균형(IC +0.057, +0.031%p)을 '새 독립 기간'에서 재검증 — 시간대·종목·거래대금·스프레드
      구간 안정성, 군집 신뢰구간, 실거래비용(수수료+스프레드+슬리피지) 반영. 순수익 95% CI 하한 ≤ 0 이면 승격 불가.
  P2  급등 '탐지'와 '수익형 매수·매도'의 분리 평가 — 탐지: 예측 시점·점화까지 시간·사건별 재현율·일 알림수·오탐률.
      매매: 실제 관측 호가 기준 시장가·지정가(대기열·부분체결·미체결 보수 반영)·눌림 진입·청산 비교.
      '체결된 거래의 평균 순수익'과 '모든 진입 시도당 기대순수익'을 각각 보고. 시장가 gross<0 이면 비용축소로 해결 불가 명시.

경계(불변)
  · 운영 3시장 수집기·예약작업·동결 P1/P2·모델·예산·D70c·모의투자·실거래 코드·운영 원장 **무수정**.
  · REST 캔들 호출 0건. 운영 `http_429_total` 증가 0건 유지(수집은 공개 WebSocket만).
  · 쓰기 경로는 `research/.p56_track_b/` 뿐. `upbit_1m.db` 는 `mode=ro`.
  · 자동 주문·예약 등록 없음. 테스트 PASS 는 수익성 근거가 아니다.

사용
  boundary                                   보호파일 sha256 + 429 스냅샷(수집 전)
  capture --seconds 285 --tag R1 [--levels 15]  공개 WS 3소켓(orderbook/trade/candle.1m) 300종목
  build                                      격자 특징·전방라벨·사건·커버리지·유동성감소 → rows/books.npz
  p3                                         독립 재검증 IC·안정성·비용 → ic.json
  p2                                         탐지 vs 매매 분리 → p2.json
  plan                                       장기 수집 설계·디스크 용량 → plan.json
  report [--no-telegram]                     보고서·요약·텔레그램
"""
from __future__ import annotations

import argparse
import asyncio
import gzip
import hashlib
import json
import math
import os
import sqlite3
import statistics
import sys
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
RES = WS / "research"
OUT = RES / ".p56_track_b"
LIVE = OUT / "live"
ROWS = OUT / "rows.jsonl"
BOOKS_NPZ = OUT / "books.npz"
REPORT = RES / "reports" / "gpt_56th_track_b_20261122.md"
SUMMARY = RES / "evaluation_summaries" / "gpt_56th_track_b_20261122.json"
TEST_JSON = RES / "test_results" / "verify_p56_track_b_20261122.json"
UP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
CURSOR = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "collector_cursor.json"
WS_URL = "wss://api.upbit.com/websocket/v1"

FEE_RT = 0.10          # 왕복 수수료 %(편도 0.05%)
ORDER_KRW = 1_000_000.0
GRID_MS = 30_000
STALE_MS = 30_000      # 격자 스냅샷 허용 지연
FWD_TOL_MS = 30_000    # 전방 라벨 허용 지연
SURGE_5M = 3.0
SURGE_15M = 5.0

PROTECTED = [
    "scheduled-actions/📈-업비트-모의투자-분석/check.sh",
    "scheduled-actions/📈-업비트-모의투자-분석/analyze_1m.py",
    "scheduled-actions/📊-업비트-전진검증-채점/check.sh",
    "scheduled-actions/🇰🇷-한국주식-패턴-분석/check.sh",
    "scheduled-actions/🇺🇸-미국주식-패턴-분석/check.sh",
    "scheduled-actions/🔬-자가발전-패턴-연구/check.sh",
    "scheduled-actions/🔬-up-shadow-수신정렬-연구/check.sh",
    "research/forward_tracker.py",
    "research/forward_tracker_kr_s16.py",
    "research/forward_tracker_kr_vcp.py",
    "research/p46_up_shadow_causality_and_models.py",
    "research/p48_alert_tracker_and_v16.py",
    "research/.p48_shadow/lgbm_v16_frozen.pkl",
    "research/.p48_shadow/lgbm_v16_frozen.json",
    "research/.p45_shadow/model_freeze.pkl",
    "research/.p55_ws/forward_ws.db",
    "research/.p54_ws/stage302/orderbook_events.jsonl",
    "research/.p54_ws/stage302b/orderbook_events.jsonl",
]


# ════════════════════════════════════════════════════════════ 공용 유틸
def now_kst() -> str:
    return datetime.now(KST).isoformat(timespec="seconds")


def iso(ts_ms: int | float) -> str:
    return datetime.fromtimestamp(int(ts_ms) / 1000.0, KST).isoformat(timespec="seconds")


def hhmm(ts_ms: int | float) -> str:
    return datetime.fromtimestamp(int(ts_ms) / 1000.0, KST).strftime("%H:%M")


def jload(p: Path, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return default


def jsave(p: Path, obj):
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=1), encoding="utf-8")
    os.replace(tmp, p)


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def cursor_snapshot() -> dict:
    d = jload(CURSOR, {}) or {}
    return {"ts_kst": now_kst(), "http_429_total": d.get("http_429_total"),
            "http_requests_total": d.get("http_requests_total"),
            "last_http_429_count": d.get("last_http_429_count"),
            "last_run_at": d.get("last_run_at"), "total_cycles": d.get("total_cycles")}


def http_json(url: str, log: list) -> object:
    log.append(url.split("?")[0])
    with urllib.request.urlopen(url, timeout=20) as r:
        return json.loads(r.read().decode())


def load_op_candles(t0_ms: int, t1_ms: int) -> dict:
    """운영 1분봉 DB(읽기 전용) — 과거 60분 변화·전 시장 급등 대조용. REST 호출 없음."""
    out: dict[str, dict] = {}
    try:
        con = sqlite3.connect(f"file:{UP_DB}?mode=ro", uri=True)
        lo = datetime.fromtimestamp((t0_ms - 3 * 3600_000) / 1000, KST).isoformat()
        hi = datetime.fromtimestamp((t1_ms + 120_000) / 1000, KST).isoformat()
        rows = con.execute(
            "select market, ts_kst, close from candles_1m where ts_kst>=? and ts_kst<=? order by market, ts_kst",
            (lo, hi)).fetchall()
        con.close()
        for mk, ts, close in rows:
            try:
                t = int(datetime.fromisoformat(ts).timestamp() * 1000)
            except Exception:  # noqa: BLE001
                continue
            d = out.setdefault(mk, {"t": [], "c": []})
            d["t"].append(t)
            d["c"].append(float(close))
    except Exception as e:  # noqa: BLE001
        out["__err__"] = {"msg": str(e)[:200]}  # type: ignore
    return out


# ════════════════════════════════════════════════════════════ boundary
def cmd_boundary(_a):
    files = {}
    for rel in PROTECTED:
        p = WS / rel
        files[rel] = ({"sha256": sha256_file(p), "bytes": p.stat().st_size,
                       "mtime_kst": datetime.fromtimestamp(p.stat().st_mtime, KST).isoformat()}
                      if p.exists() else {"missing": True})
    jsave(OUT / "boundary_base.json", {"recorded_kst": now_kst(), "files": files,
                                       "cursor": cursor_snapshot(),
                                       "rst_candle_calls": 0})
    print(json.dumps({"recorded": now_kst(), "protected": len(files),
                      "429": cursor_snapshot()["http_429_total"]}, ensure_ascii=False))


# ════════════════════════════════════════════════════════════ capture
def universe(force: bool = False) -> tuple[list[str], dict, dict, list]:
    cache = OUT / "universe.json"
    u = jload(cache)
    if u and not force and time.time() - u.get("_at", 0) < 1800:
        return u["codes"], u["tv24"], u["px"], []
    log: list = []
    mk = http_json("https://api.upbit.com/v1/market/all?isDetails=false", log)
    krw = sorted(m["market"] for m in mk if m["market"].startswith("KRW-"))
    tv: dict = {}
    px: dict = {}
    for i in range(0, len(krw), 100):
        for t in http_json("https://api.upbit.com/v1/ticker?markets=" + ",".join(krw[i:i + 100]), log):
            tv[t["market"]] = float(t.get("acc_trade_price_24h") or 0.0)
            px[t["market"]] = t.get("trade_price")
    jsave(cache, {"_at": time.time(), "codes": krw, "tv24": tv, "px": px,
                  "n": len(krw), "rest_endpoints": sorted(set(log))})
    return krw, tv, px, log


class Writer:
    def __init__(self, tag: str):
        LIVE.mkdir(parents=True, exist_ok=True)
        self.tag = tag
        self.fh: dict = {}
        self.n = {"book": 0, "trade": 0, "candle": 0, "bytes": {}}

    def _f(self, kind: str, now: float):
        key = f"{kind}_{self.tag}_" + datetime.fromtimestamp(now, KST).strftime("%H")
        if key not in self.fh:
            self.fh[key] = open(LIVE / (key + ".jsonl"), "a", buffering=1 << 20)
        return self.fh[key]

    def w(self, kind: str, rec: dict, now: float):
        s = json.dumps(rec, separators=(",", ":"))
        self._f(kind, now).write(s + "\n")
        self.n[kind] += 1
        self.n["bytes"][kind] = self.n["bytes"].get(kind, 0) + len(s) + 1

    def close(self):
        for f in self.fh.values():
            f.close()


def vwap_side(levels: list, krw: float) -> tuple[float | None, float]:
    """호가 사다리에서 krw원 시장가 소진 시 평균체결가와 충족률."""
    left = krw
    cost = 0.0
    qty = 0.0
    for p, s in levels:
        v = p * s
        take = min(left, v)
        if take <= 0:
            break
        cost += take
        qty += take / p
        left -= take
    if qty <= 0:
        return None, 0.0
    return cost / qty, (krw - max(0.0, left)) / krw


def pack_book(m: dict, levels: int) -> dict:
    units = m.get("orderbook_units") or []
    asks = [(float(u["ask_price"]), float(u["ask_size"])) for u in units][:levels]
    bids = [(float(u["bid_price"]), float(u["bid_size"])) for u in units][:levels]
    if not asks or not bids:
        return {}
    ba, bb = asks[0][0], bids[0][0]
    mid = (ba + bb) / 2.0
    a5 = asks[:5]
    b5 = bids[:5]
    ak5 = sum(p * s for p, s in a5)
    bk5 = sum(p * s for p, s in b5)
    ak = sum(p * s for p, s in asks)
    bk = sum(p * s for p, s in bids)
    vb, fb = vwap_side(asks, ORDER_KRW)
    vs, fs = vwap_side(bids, ORDER_KRW)
    return {"c": m["code"], "t": 0, "ex": m.get("timestamp"),
            "ba": round(ba, 10), "bb": round(bb, 10),
            "spr": round((ba - bb) / mid * 1e4, 3),
            "a": [[round(p, 10), round(s, 6)] for p, s in a5],
            "b": [[round(p, 10), round(s, 6)] for p, s in b5],
            "ak5": round(ak5, 1), "bk5": round(bk5, 1),
            "ak15": round(ak, 1), "bk15": round(bk, 1),
            "ta": round(float(m.get("total_ask_size") or 0.0), 4),
            "tb": round(float(m.get("total_bid_size") or 0.0), 4),
            "vb": round(vb, 10) if vb else None, "fb": round(fb, 4),
            "vs": round(vs, 10) if vs else None, "fs": round(fs, 4),
            "nl": len(units)}


async def run_book(codes, wr: Writer, stop: float, levels: int, st: dict):
    import websockets
    while time.time() < stop:
        try:
            async with websockets.connect(WS_URL, max_size=2 ** 23, ping_interval=20,
                                          close_timeout=5, open_timeout=10) as ws:
                await ws.send(json.dumps([{"ticket": f"p56-{wr.tag}-book"},
                                          {"type": "orderbook", "codes": codes},
                                          {"format": "DEFAULT"}]))
                while time.time() < stop:
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=max(0.5, stop - time.time()))
                    except asyncio.TimeoutError:
                        break
                    now = time.time()
                    st["recv"] += 1
                    try:
                        m = json.loads(raw)
                    except Exception:  # noqa: BLE001
                        st["bad"] += 1
                        continue
                    if not isinstance(m, dict) or m.get("type") != "orderbook":
                        continue
                    rec = pack_book(m, levels)
                    if not rec:
                        continue
                    rec["t"] = int(now * 1000)
                    wr.w("book", rec, now)
            if time.time() >= stop:
                break
        except Exception as e:  # noqa: BLE001
            st["errors"].append(str(e)[:160])
            st["reconnects"] += 1
            await asyncio.sleep(0.8)


async def run_trade(codes, wr: Writer, stop: float, st: dict):
    import websockets
    while time.time() < stop:
        try:
            async with websockets.connect(WS_URL, max_size=2 ** 23, ping_interval=20,
                                          close_timeout=5, open_timeout=10) as ws:
                await ws.send(json.dumps([{"ticket": f"p56-{wr.tag}-trade"},
                                          {"type": "trade", "codes": codes},
                                          {"format": "DEFAULT"}]))
                while time.time() < stop:
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=max(0.5, stop - time.time()))
                    except asyncio.TimeoutError:
                        break
                    now = time.time()
                    try:
                        m = json.loads(raw)
                    except Exception:  # noqa: BLE001
                        st["bad"] += 1
                        continue
                    if not isinstance(m, dict) or m.get("type") != "trade":
                        continue
                    wr.w("trade", {"t": int(now * 1000), "c": m["code"],
                                   "ts": m.get("trade_timestamp"), "p": m.get("trade_price"),
                                   "v": m.get("trade_volume"), "ab": m.get("ask_bid"),
                                   "seq": m.get("sequential_id")}, now)
            if time.time() >= stop:
                break
        except Exception as e:  # noqa: BLE001
            st["errors"].append(str(e)[:160])
            st["reconnects"] += 1
            await asyncio.sleep(0.8)


async def run_candle(codes, wr: Writer, stop: float, st: dict):
    import websockets
    while time.time() < stop:
        try:
            async with websockets.connect(WS_URL, max_size=2 ** 23, ping_interval=20,
                                          close_timeout=5, open_timeout=10) as ws:
                await ws.send(json.dumps([{"ticket": f"p56-{wr.tag}-candle"},
                                          {"type": "candle.1m", "codes": codes},
                                          {"format": "DEFAULT"}]))
                while time.time() < stop:
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=max(0.5, stop - time.time()))
                    except asyncio.TimeoutError:
                        break
                    now = time.time()
                    try:
                        m = json.loads(raw)
                    except Exception:  # noqa: BLE001
                        st["bad"] += 1
                        continue
                    if not isinstance(m, dict) or not str(m.get("type", "")).startswith("candle"):
                        continue
                    wr.w("candle", {"t": int(now * 1000), "c": m.get("code") or m.get("market"),
                                    "ts": m.get("timestamp"),
                                    "o": m.get("opening_price"), "h": m.get("high_price"),
                                    "l": m.get("low_price"), "p": m.get("trade_price"),
                                    "v": m.get("candle_acc_trade_volume"),
                                    "tv": m.get("candle_acc_trade_price")}, now)
            if time.time() >= stop:
                break
        except Exception as e:  # noqa: BLE001
            st["errors"].append(str(e)[:160])
            st["reconnects"] += 1
            await asyncio.sleep(0.8)


async def _collect(tag: str, seconds: float, levels: int):
    t0 = time.time()
    codes, tv, px, _log = universe()
    wr = Writer(tag)
    st_b = {"recv": 0, "bad": 0, "errors": [], "reconnects": 0}
    st_t = {"recv": 0, "bad": 0, "errors": [], "reconnects": 0}
    st_c = {"recv": 0, "bad": 0, "errors": [], "reconnects": 0}
    stop = t0 + seconds
    jsave(LIVE / f"meta_{tag}.json",
          {"tag": tag, "start_kst": datetime.fromtimestamp(t0, KST).isoformat(),
           "planned_sec": seconds, "codes": len(codes), "levels": levels, "state": "running"})
    await asyncio.gather(run_book(codes, wr, stop, levels, st_b),
                         run_trade(codes, wr, stop, st_t),
                         run_candle(codes, wr, stop, st_c),
                         return_exceptions=True)
    wr.close()
    wall = time.time() - t0
    meta = {"tag": tag, "start_kst": datetime.fromtimestamp(t0, KST).isoformat(),
            "end_kst": datetime.fromtimestamp(time.time(), KST).isoformat(),
            "planned_sec": seconds, "wall_sec": round(wall, 1), "codes": len(codes),
            "levels": levels, "n": wr.n["book"] + wr.n["trade"] + wr.n["candle"],
            "n_book": wr.n["book"], "n_trade": wr.n["trade"], "n_candle": wr.n["candle"],
            "bytes": dict(wr.n["bytes"]),
            "bytes_total": sum(wr.n["bytes"].values()),
            "kbps": round(sum(wr.n["bytes"].values()) / 1024 / max(1e-9, wall), 1),
            "book_per_sec": round(wr.n["book"] / max(1e-9, wall), 1),
            "trade_per_sec": round(wr.n["trade"] / max(1e-9, wall), 1),
            "bad": st_b["bad"] + st_t["bad"] + st_c["bad"],
            "reconnects": st_b["reconnects"] + st_t["reconnects"] + st_c["reconnects"],
            "socket_errors": (st_b["errors"] + st_t["errors"] + st_c["errors"])[:10],
            "rest_endpoints": ["wss://api.upbit.com/websocket/v1"],
            "state": "done"}
    jsave(LIVE / f"meta_{tag}.json", meta)
    with open(LIVE / "runs.jsonl", "a", encoding="utf-8") as f:
        f.write(json.dumps(meta, ensure_ascii=False) + "\n")
    print(json.dumps({k: meta[k] for k in ("tag", "start_kst", "end_kst", "wall_sec",
                                           "n_book", "n_trade", "n_candle", "kbps",
                                           "reconnects")}, ensure_ascii=False))


def cmd_capture(a):
    asyncio.run(_collect(a.tag, a.seconds, a.levels))


# ════════════════════════════════════════════════════════════ load live
def load_live(tags: list[str] | None = None):
    books: dict = {}
    trades: dict = {}
    candles: dict = {}
    files: dict = {"book": [], "trade": [], "candle": []}
    pat = (lambda k: f"{k}_R*.jsonl") if tags is None else (lambda k: f"{k}_R*.jsonl")
    for kind in ("book", "trade", "candle"):
        for f in sorted(LIVE.glob(pat(kind))):
            if tags and not any(t in f.name for t in tags):
                continue
            if f.stat().st_size == 0:
                continue
            files[kind].append(f.name)
            with open(f, "r", encoding="utf-8", buffering=1 << 20) as fh:
                for line in fh:
                    try:
                        r = json.loads(line)
                    except Exception:  # noqa: BLE001
                        continue
                    c = r.get("c")
                    if not c:
                        continue
                    if kind == "book":
                        d = books.get(c)
                        if d is None:
                            d = books[c] = {"t": [], "ba": [], "bb": [], "spr": [],
                                            "ap": [], "asz": [], "bp": [], "bsz": [],
                                            "ak5": [], "bk5": [], "ak15": [], "bk15": [],
                                            "ta": [], "tb": [], "vb": [], "fb": [],
                                            "vs": [], "fs": []}
                        d["t"].append(r["t"])
                        d["ba"].append(r["ba"])
                        d["bb"].append(r["bb"])
                        d["spr"].append(r["spr"])
                        d["ap"].append([x[0] for x in r["a"]])
                        d["asz"].append([x[1] for x in r["a"]])
                        d["bp"].append([x[0] for x in r["b"]])
                        d["bsz"].append([x[1] for x in r["b"]])
                        for k in ("ak5", "bk5", "ak15", "bk15", "ta", "tb", "fb", "fs"):
                            d[k].append(r.get(k))
                        d["vb"].append(r.get("vb"))
                        d["vs"].append(r.get("vs"))
                    elif kind == "trade":
                        d = trades.get(c)
                        if d is None:
                            d = trades[c] = {"t": [], "p": [], "v": [], "buy": []}
                        d["t"].append(r["t"])
                        d["p"].append(r["p"])
                        d["v"].append(r["v"])
                        d["buy"].append(1 if r.get("ab") == "BID" else 0)
                    else:
                        d = candles.get(c)
                        if d is None:
                            d = candles[c] = {}
                        try:
                            mt = int(r["t"] // 60000 * 60000)
                        except Exception:  # noqa: BLE001
                            continue
                        d[mt] = (r.get("o"), r.get("h"), r.get("l"), r.get("p"), r.get("v"))
    arr: dict = {}
    for c, d in books.items():
        o = {}
        for k, v in d.items():
            if k in ("ap", "asz", "bp", "bsz"):
                o[k] = np.asarray(v, dtype=float) if v else np.zeros((0, 5))
            else:
                o[k] = np.asarray(v, dtype=float)
        order = np.argsort(o["t"], kind="mergesort")
        for k in list(o):
            o[k] = o[k][order]
        # 중복 타임스탬프 제거(마지막 유지)
        t = o["t"]
        if len(t) > 1:
            keep = np.concatenate([[True], np.diff(t) > 0])
            for k in list(o):
                o[k] = o[k][keep]
        arr[c] = o
    tr = {}
    for c, d in trades.items():
        o = {k: np.asarray(v, dtype=float) for k, v in d.items()}
        order = np.argsort(o["t"], kind="mergesort")
        for k in list(o):
            o[k] = o[k][order]
        tr[c] = o
    cd = {}
    for c, d in candles.items():
        if not d:
            continue
        ts = np.array(sorted(d.keys()), dtype=np.int64)
        close = np.array([d[t][3] if d[t][3] is not None else np.nan for t in ts], dtype=float)
        cd[c] = {"t": ts, "c": close}
    return arr, tr, cd, files


def _sel(ts: np.ndarray, target: int, tol: int) -> int:
    if len(ts) == 0:
        return -1
    i = int(np.searchsorted(ts, target, "right")) - 1
    if i < 0:
        return -1
    if abs(ts[i] - target) > tol:
        return -1
    return i


def _past(arr: np.ndarray, target: int, tol: int) -> float | None:
    """target 시점의 마지막 값(과거) — 전방누출 없이."""
    if len(arr) == 0:
        return None
    i = int(np.searchsorted(arr, target, "right")) - 1
    if i < 0 or target - arr[i] > tol:
        return None
    return float(arr[i])


# ════════════════════════════════════════════════════════════ build
def build_rows(books, trades, candles, tv24, ops=None):
    ops = ops or {}
    ops_np = {}
    for mk, d in ops.items():
        if mk.startswith("__"):
            continue
        ops_np[mk] = (np.asarray(d["t"], dtype=np.int64), np.asarray(d["c"], dtype=float))
    rows = []
    coverage = {}
    t_all0 = min(int(b["t"][0]) for b in books.values() if len(b["t"]))
    t_all1 = max(int(b["t"][-1]) for b in books.values() if len(b["t"]))

    for c, b in books.items():
        t = b["t"]
        n = len(t)
        mid = (b["ba"] + b["bb"]) / 2.0
        tr = trades.get(c)
        tt = tr["t"] if tr is not None else np.zeros(0)
        tp = tr["p"] if tr is not None else np.zeros(0)
        tvv = tr["v"] if tr is not None else np.zeros(0)
        tbuy = tr["buy"] if tr is not None else np.zeros(0)
        # 커버리지
        gaps = np.diff(t) if n > 1 else np.array([0.0])
        coverage[c] = {"snapshots": int(n), "first_kst": iso(t[0]), "last_kst": iso(t[-1]),
                       "span_sec": round((t[-1] - t[0]) / 1000, 1),
                       "max_gap_sec": round(float(gaps.max()) / 1000, 1) if n > 1 else None,
                       "median_gap_sec": round(float(np.median(gaps)) / 1000, 2) if n > 1 else None,
                       "trades": int(len(tt)),
                       "observed": bool(n >= 20 and (t[-1] - t[0]) >= 300_000)}

        g = int(math.ceil(t[0] / GRID_MS) * GRID_MS)
        while g <= t[-1]:
            i = _sel(t, g, STALE_MS)
            if i < 0:
                g += GRID_MS
                continue
            m0 = float(mid[i])
            if m0 <= 0:
                g += GRID_MS
                continue
            row = {"sym": c, "t": int(g), "min": int(g // 60000), "g60": int(g % 60000 == 0),
                   "mid": m0, "spr": float(b["spr"][i]),
                   "ak5": float(b["ak5"][i]), "bk5": float(b["bk5"][i]),
                   "ak15": float(b["ak15"][i]), "bk15": float(b["bk15"][i]),
                   "ta": float(b["ta"][i]), "tb": float(b["tb"][i]),
                   "vb": (float(b["vb"][i]) if b["vb"][i] is not None and not np.isnan(b["vb"][i]) else None),
                   "vs": (float(b["vs"][i]) if b["vs"][i] is not None and not np.isnan(b["vs"][i]) else None),
                   "fb": float(b["fb"][i]), "fs": float(b["fs"][i]),
                   "depth": float(b["ak5"][i] + b["bk5"][i]),
                   "tv24": float(tv24.get(c) or 0.0),
                   "stale_ms": int(g - t[i])}
            s5 = row["ak5"] + row["bk5"]
            s15 = row["ak15"] + row["bk15"]
            sf = row["ta"] + row["tb"]
            row["imb5"] = (row["bk5"] - row["ak5"]) / s5 if s5 > 0 else None
            row["imb15"] = (row["bk15"] - row["ak15"]) / s15 if s15 > 0 else None
            row["imbf"] = (row["tb"] - row["ta"]) / sf if sf > 0 else None
            ap, asz = b["ap"][i], b["asz"][i]
            bp, bsz = b["bp"][i], b["bsz"][i]
            q_ask = float(asz.sum())
            q_bid = float(bsz.sum())
            row["imb5q"] = (q_bid - q_ask) / (q_bid + q_ask) if (q_bid + q_ask) > 0 else None
            row["imb15q"] = ((float(b["tb"][i]) - float(b["ta"][i])) /
                             (float(b["tb"][i]) + float(b["ta"][i]))) if (row["ta"] + row["tb"]) > 0 else None
            # 1백만원 호가충격(bps)
            if row["vb"]:
                row["slip_bps"] = (row["vb"] - float(b["ba"][i])) / m0 * 1e4
            else:
                row["slip_bps"] = None
            # 체결 특징(과거 창)
            for w_sec in (30, 60, 180):
                a0 = int(g - w_sec * 1000)
                lo = int(np.searchsorted(tt, a0, "left"))
                hi = int(np.searchsorted(tt, g, "right"))
                if hi > lo:
                    v = tvv[lo:hi]
                    p = tp[lo:hi]
                    buy = tbuy[lo:hi]
                    gbuy = float((v * (buy > 0) * p).sum())
                    gsell = float((v * (buy == 0) * p).sum())
                    tot = gbuy + gsell
                    row[f"ofi{w_sec}"] = (gbuy - gsell) / tot if tot > 0 else None
                    row[f"cvd{w_sec}"] = (gbuy - gsell) / (row["ak15"] + row["bk15"]) * 100 if (row["ak15"] + row["bk15"]) > 0 else None
                    if w_sec == 60:
                        row["n60"] = int(hi - lo)
                        row["avg60"] = tot / (hi - lo) if hi > lo else None
                        row["big60"] = float(((v * p) >= ORDER_KRW).mean()) if hi > lo else None
                else:
                    row[f"ofi{w_sec}"] = None
                    row[f"cvd{w_sec}"] = None
            # 과거 가격 변화 — 시각배열 t에서 찾아 mid[i0]을 쓴다(가격배열에 시각을 넣지 않는다)
            for w_sec in (60, 300, 900):
                tgt = int(g - w_sec * 1000)
                i0 = int(np.searchsorted(t, tgt, "right")) - 1
                row[f"ret{w_sec}"] = (float((m0 / float(mid[i0]) - 1) * 100)
                                      if (i0 >= 0 and tgt - t[i0] <= 90_000 and float(mid[i0]) > 0) else None)
            # 30·60분 전 변화 — 운영 1분봉 DB(읽기전용) 보조. WS 세션 창(19분)만으로는 나올 수 없다.
            o = ops_np.get(c)
            for w_min in (30, 60):
                pv = None
                if o is not None and len(o[0]):
                    tgt = int(g - w_min * 60000)
                    k0 = int(np.searchsorted(o[0], tgt, "right")) - 1
                    if k0 >= 0 and tgt - o[0][k0] <= 120_000 and o[1][k0] > 0:
                        pv = float(o[1][k0])
                row[f"ret{w_min * 60}"] = (m0 / pv - 1) * 100 if pv else None
            # 전방 라벨
            for h in (60, 180, 300):
                j = _sel(t, g + h * 1000, FWD_TOL_MS)
                if j > i:
                    row[f"f{h}"] = (float(mid[j]) / m0 - 1) * 100
                    row[f"f{h}_vs"] = (float(b["vs"][j]) / m0 - 1) * 100 if b["vs"][j] is not None and not np.isnan(b["vs"][j]) else None
                else:
                    row[f"f{h}"] = None
                    row[f"f{h}_vs"] = None
            rows.append(row)
            g += GRID_MS
    return rows, coverage, (t_all0, t_all1)


def depletion_analysis(books, trades):
    """매도/매수호가 잔량 감소·재충전. 같은 최우선호가 유지 구간만.
    감소 중 '체결로 설명되는 양'을 뺀 나머지를 **unexplained(취소로 단정하지 않음)** 로 기록."""
    agg = {"ask": {"traded": 0.0, "unexplained": 0.0, "replenish": 0.0, "intervals": 0,
                   "levels": 0, "observed_decrease": 0.0},
           "bid": {"traded": 0.0, "unexplained": 0.0, "replenish": 0.0, "intervals": 0,
                   "levels": 0, "observed_decrease": 0.0}}
    per_sym = []
    for c, b in books.items():
        t = b["t"]
        if len(t) < 3:
            continue
        tr = trades.get(c)
        tt = tr["t"] if tr is not None else np.zeros(0)
        tp = tr["p"] if tr is not None else np.zeros(0)
        tvv = tr["v"] if tr is not None else np.zeros(0)
        a = {"traded": 0.0, "unexplained": 0.0, "replenish": 0.0, "intervals": 0,
             "levels": 0, "observed_decrease": 0.0}
        bu = {"traded": 0.0, "unexplained": 0.0, "replenish": 0.0, "intervals": 0,
              "levels": 0, "observed_decrease": 0.0}
        for i in range(1, len(t)):
            dt = t[i] - t[i - 1]
            if dt <= 0 or dt > 5000:
                continue
            if b["ba"][i] != b["ba"][i - 1] or b["bb"][i] != b["bb"][i - 1]:
                continue
            lo = int(np.searchsorted(tt, t[i - 1], "left"))
            hi = int(np.searchsorted(tt, t[i], "right"))
            for side, (P, S, Z) in (("ask", (b["ap"], b["asz"], a)), ("bid", (b["bp"], b["bsz"], bu))):
                Z["intervals"] += 1
                p0, s0 = P[i - 1], S[i - 1]
                p1, s1 = P[i], S[i]
                for k in range(len(p0)):
                    price = p0[k]
                    if price <= 0 or s0[k] <= 0:
                        continue
                    j = int(np.argmin(np.abs(p1 - price)))
                    if abs(p1[j] - price) > price * 1e-9:
                        continue
                    Z["levels"] += 1
                    d = s0[k] - s1[j]
                    if d > 0:
                        Z["observed_decrease"] += d * price
                        traded = 0.0
                        if hi > lo:
                            m = np.abs(tp[lo:hi] - price) <= price * 1e-9
                            if m.any():
                                traded = float((tvv[lo:hi][m] * price).sum())
                        Z["traded"] += min(traded, d * price)
                        Z["unexplained"] += max(0.0, d * price - traded)
                    elif d < 0:
                        Z["replenish"] += (-d) * price
        if a["levels"]:
            per_sym.append({"sym": c, "ask_unexplained_share":
                            (a["unexplained"] / a["observed_decrease"]) if a["observed_decrease"] > 0 else None,
                            "ask_intervals": a["intervals"]})
            for side, Z in (("ask", a), ("bid", bu)):
                for k in agg[side]:
                    agg[side][k] += Z[k]
    for side in agg:
        z = agg[side]
        z["unexplained_share"] = (z["unexplained"] / z["observed_decrease"]) if z["observed_decrease"] > 0 else None
        z["unexplained_vs_traded"] = (z["unexplained"] / z["traded"]) if z["traded"] > 0 else None
        z["note"] = "unexplained = 체결로 설명되지 않는 잔량 감소. 취소 주문으로 단정하지 않음(부분취소·이동·표시변경 포함 가능)."
    return agg, sorted(per_sym, key=lambda x: -(x["ask_intervals"] or 0))[:5]


def surge_events(candles, books, trades, t0, t1):
    ev = []
    for c, cd in candles.items():
        ts, close = cd["t"], cd["c"]
        n = len(ts)
        for i in range(n):
            if ts[i] < t0 or ts[i] > t1:
                continue
            for w, thr in ((5, SURGE_5M), (15, SURGE_15M)):
                if i - w < 0 or ts[i] - ts[i - w] > (w + 2) * 60000:
                    continue
                if not (close[i] > 0 and close[i - w] > 0):
                    continue
                r = (close[i] / close[i - w] - 1) * 100
                if r >= thr:
                    b = books.get(c)
                    tr = trades.get(c)
                    nb = int(((b["t"] >= ts[i] - 300_000) & (b["t"] <= ts[i])).sum()) if b is not None else 0
                    nt = int(((tr["t"] >= ts[i] - 300_000) & (tr["t"] <= ts[i])).sum()) if tr is not None else 0
                    ev.append({"sym": c, "event_ms": int(ts[i]), "event_kst": iso(ts[i]),
                               "window_min": w, "ret_pct": round(r, 2),
                               "book_5m": nb, "trade_5m": nt,
                               "micro_observed": bool(nb >= 5)})
    # 같은 (sym, 시각) 5분/15분 중복 제거 — 5분 우선
    seen = set()
    out = []
    for e in sorted(ev, key=lambda x: (x["sym"], x["event_ms"], x["window_min"])):
        k = (e["sym"], e["event_ms"])
        if k in seen:
            continue
        seen.add(k)
        out.append(e)
    return out


def cmd_build(_a):
    t_start = time.time()
    books, trades, candles, files = load_live()
    uni = jload(OUT / "universe.json", {}) or {}
    tv24 = uni.get("tv24", {}) or {}
    t_span0 = int(min(b["t"][0] for b in books.values() if len(b["t"])))
    t_span1 = int(max(b["t"][-1] for b in books.values() if len(b["t"])))
    ops = load_op_candles(t_span0, t_span1)
    rows, coverage, span = build_rows(books, trades, candles, tv24, ops)
    dep, dep_top = depletion_analysis(books, trades)
    ev = surge_events(candles, books, trades, span[0], span[1])
    # 비급등 대조군은 rows 전체(비급등 시각 포함) — 이벤트만 따로 표기
    for r in rows:
        r["surge_state"] = int(bool(r.get("ret300") is not None and r["ret300"] >= 1.0))
    with open(ROWS, "w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    # 매매 시뮬레이션용 압축 저장
    npz = {}
    for c, b in books.items():
        npz[f"{c}|t"] = b["t"].astype(np.int64)
        for k in ("ba", "bb", "vb", "vs", "fb", "fs", "ak5", "bk5", "ta", "tb"):
            npz[f"{c}|{k}"] = b[k].astype(np.float64)
        npz[f"{c}|ap"] = b["ap"].astype(np.float64)
        npz[f"{c}|asz"] = b["asz"].astype(np.float64)
        npz[f"{c}|bp"] = b["bp"].astype(np.float64)
        npz[f"{c}|bsz"] = b["bsz"].astype(np.float64)
    for c, tr in trades.items():
        npz[f"{c}|tt"] = tr["t"].astype(np.int64)
        npz[f"{c}|tp"] = tr["p"].astype(np.float64)
        npz[f"{c}|tv"] = tr["v"].astype(np.float64)
        npz[f"{c}|tbuy"] = tr["buy"].astype(np.float64)
    np.savez_compressed(BOOKS_NPZ, **npz)
    jsave(OUT / "coverage.json", {"n_symbols": len(coverage),
                                  "n_observed": sum(1 for v in coverage.values() if v["observed"]),
                                  "coverage": coverage})
    jsave(OUT / "events.json", {"events": ev, "n": len(ev),
                                "n_5m3": sum(1 for e in ev if e["window_min"] == 5),
                                "n_15m5": sum(1 for e in ev if e["window_min"] == 15),
                                "n_micro_observed": sum(1 for e in ev if e["micro_observed"]),
                                "note": "사건 시각 = 1분봉 마감(WS candle.1m). 5분 +3% 우선, 같은 시각 15분 +5%는 중복 제거."})
    jsave(OUT / "depletion.json", {"agg": dep, "top_symbols": dep_top})
    rows, coverage, span = build_rows(books, trades, candles, tv24, ops)
    # ⑦ 미관측 급등 — 운영 1분봉(읽기전용)으로 세션 창 급등을 찾아 '우리 유니버스 밖' 종목을 구분
    unobs = []
    for mk, d in ops.items():
        if mk.startswith("__"):
            continue
        ts = np.asarray(d["t"], dtype=np.int64)
        cl = np.asarray(d["c"], dtype=float)
        for i in range(5, len(ts)):
            if not (span[0] <= ts[i] <= span[1]) or cl[i - 5] <= 0 or cl[i] <= 0:
                continue
            r = (cl[i] / cl[i - 5] - 1) * 100
            if r >= SURGE_5M:
                unobs.append({"sym": mk, "event_kst": iso(ts[i]), "event_ms": int(ts[i]),
                              "ret_pct": round(r, 2), "in_ws_universe": bool(mk in books)})
    for u in unobs:
        if not u["in_ws_universe"]:
            u["status"] = "미구독 종목(유니버스 밖) — WS 관측 불가"
        else:
            cov_ = coverage.get(u["sym"]) or {}
            u["status"] = "WS 관측" if cov_.get("observed") else "구독했으나 관측 실패(스냅샷 부족)"
    failed = [c for c, v in coverage.items() if not v["observed"]]
    weak = [c for c, v in coverage.items() if not v["observed"] or v["snapshots"] < 60]
    jsave(OUT / "unobserved.json", {
        "ops_surges_5m3": unobs,
        "outside_universe": [u for u in unobs if not u["in_ws_universe"]],
        "inside_universe_events": [u for u in unobs if u["in_ws_universe"]],
        "observed_failed_symbols": failed,
        "weak_coverage_symbols": weak[:40],
        "n_outside": sum(1 for u in unobs if not u["in_ws_universe"]),
        "n_failed": len(failed), "n_weak": len(weak),
        "ops_db_error": (ops.get("__err__") if isinstance(ops, dict) else None),
        "note": ("운영 1분봉 DB(읽기전용)로 세션 창 5분 +3% 급등을 전수 확인. 유니버스 밖 종목은 WS를 붙이지 않아 "
                 "관측 불가로 기록하고, 구독했으나 스냅샷이 부족한 종목은 '관측 실패'로 기록한다.")})
    jsave(OUT / "build_meta.json", {"built_kst": now_kst(), "rows": len(rows),
                                    "symbols": len(books), "trades_symbols": len(trades),
                                    "candle_symbols": len(candles), "files": files,
                                    "session_start_kst": iso(span[0]), "session_end_kst": iso(span[1]),
                                    "elapsed_sec": round(time.time() - t_start, 1)})
    print(json.dumps({"rows": len(rows), "symbols": len(books), "observed":
                      sum(1 for v in coverage.values() if v["observed"]),
                      "events": len(ev), "elapsed_sec": round(time.time() - t_start, 1)},
                     ensure_ascii=False))


# ════════════════════════════════════════════════════════════ 통계 도구
def ranks(x: np.ndarray) -> np.ndarray:
    x = np.asarray(x, dtype=float)
    order = np.argsort(x, kind="mergesort")
    r = np.empty(len(x), dtype=float)
    r[order] = np.arange(1, len(x) + 1, dtype=float)
    # 동순위 평균
    xs = x[order]
    i = 0
    while i < len(xs):
        j = i
        while j + 1 < len(xs) and xs[j + 1] == xs[i]:
            j += 1
        if j > i:
            r[order[i:j + 1]] = (i + j) / 2.0 + 1
        i = j + 1
    return r


def ic_of(xr: np.ndarray, yr: np.ndarray) -> float:
    if len(xr) < 12:
        return float("nan")
    sx, sy = xr.std(), yr.std()
    if sx == 0 or sy == 0:
        return float("nan")
    return float(((xr - xr.mean()) * (yr - yr.mean())).mean() / (sx * sy))


def auc_of(xr: np.ndarray, y: np.ndarray) -> float:
    pos = y > 0
    n1 = int(pos.sum())
    n0 = int((~pos).sum())
    if n1 == 0 or n0 == 0:
        return float("nan")
    return float((xr[pos].sum() - n1 * (n1 + 1) / 2.0) / (n1 * n0))


def cluster_boot_idx(groups: np.ndarray, rng, B: int):
    uniq = np.unique(groups)
    buckets = {g: np.where(groups == g)[0] for g in uniq}
    for _ in range(B):
        pick = rng.choice(uniq, size=len(uniq), replace=True)
        yield np.concatenate([buckets[g] for g in pick])


def two_way_boot(rows60, rng, B=800):
    """분(分) 군집 + 종목 군집 2원 부트스트랩: 분 재표집 후, 그 안에서 종목 재표집."""
    by_min: dict = {}
    for i, r in enumerate(rows60):
        by_min.setdefault(r["min"], {}).setdefault(r["sym"], []).append(i)
    mins = np.array(sorted(by_min))
    for _ in range(B):
        pm = rng.choice(mins, size=len(mins), replace=True)
        idx = []
        for m in pm:
            syms = list(by_min[m].keys())
            ps = rng.choice(syms, size=len(syms), replace=True)
            for s in ps:
                idx.extend(by_min[m][s])
        yield np.asarray(idx, dtype=np.int64)


def pct(vals, q=2.5):
    v = [x for x in vals if x is not None and not (isinstance(x, float) and math.isnan(x))]
    if not v:
        return None
    return float(np.percentile(v, q))


def ols_cluster(X: np.ndarray, y: np.ndarray, cl: np.ndarray) -> dict:
    XtX = X.T @ X
    try:
        bread = np.linalg.inv(XtX)
    except np.linalg.LinAlgError:
        return {"coef": None, "se": None, "t": None}
    beta = bread @ (X.T @ y)
    u = y - X @ beta
    meat = np.zeros_like(XtX)
    for g in np.unique(cl):
        m = cl == g
        Xg = X[m]
        ug = u[m]
        s = Xg.T @ ug
        meat += np.outer(s, s)
    V = bread @ meat @ bread
    se = np.sqrt(np.maximum(np.diag(V), 0))
    return {"coef": beta.tolist(), "se": se.tolist(),
            "t": (beta / np.where(se > 0, se, np.nan)).tolist(), "n_clusters": int(len(np.unique(cl)))}


# ════════════════════════════════════════════════════════════ P3
def cmd_p3(_a):
    rows = [json.loads(l) for l in open(ROWS, encoding="utf-8")]
    rows60 = [r for r in rows if r["g60"] and r.get("f60") is not None and r.get("imb5") is not None]
    rng = np.random.default_rng(560056)

    def core(sample, label, boot=True, key="imb5"):
        x = np.array([r[key] for r in sample], dtype=float)
        y = np.array([r["f60"] for r in sample], dtype=float)
        xr, yr = ranks(x), ranks(y)
        ic = ic_of(xr, yr)
        mins = np.array([r["min"] for r in sample])
        syms = np.array([r["sym"] for r in sample])
        # 분 군집 부트스트랩(작은 표본의 종목별 계산에서는 생략 — 점추정만)
        bm, bs, bt = [], [], []
        if boot:
            for idx in cluster_boot_idx(mins, rng, 1200):
                if len(idx) > 30:
                    bm.append(ic_of(xr[idx], yr[idx]))
            for idx in cluster_boot_idx(syms, rng, 600):
                if len(idx) > 30:
                    bs.append(ic_of(xr[idx], yr[idx]))
            for k, idx in enumerate(two_way_boot(sample, rng, 400)):
                if len(idx) > 30:
                    bt.append(ic_of(xr[idx], yr[idx]))
        # Fama-MacBeth
        fm = []
        for m in np.unique(mins):
            k = mins == m
            if k.sum() >= 8:
                v = ic_of(xr[k], yr[k])
                if not math.isnan(v):
                    fm.append(v)
        fm_mean = float(np.mean(fm)) if fm else None
        fm_t = (float(np.mean(fm) / (np.std(fm, ddof=1) / math.sqrt(len(fm))))
                if len(fm) > 2 and np.std(fm, ddof=1) > 0 else None)
        # 다변량(스프레드·가격·유동성 통제, 분 군집 SE)
        X = np.column_stack([np.ones(len(sample)), x,
                             np.array([r["spr"] for r in sample], float),
                             np.log10(np.array([max(1.0, r["depth"]) for r in sample], float)),
                             np.log10(np.array([max(1e-3, r["mid"]) for r in sample], float))])
        mv = ols_cluster(X, y, mins)
        return {"label": label, "n": len(sample), "n_min": int(len(np.unique(mins))),
                "n_sym": int(len(np.unique(syms))),
                "ic": None if math.isnan(ic) else round(ic, 4),
                "ic_ci_min_cluster": [round(pct(bm, 2.5), 4) if bm else None,
                                      round(pct(bm, 97.5), 4) if bm else None],
                "ic_ci_sym_cluster": [round(pct(bs, 2.5), 4) if bs else None,
                                      round(pct(bs, 97.5), 4) if bs else None],
                "ic_ci_two_way": [round(pct(bt, 2.5), 4) if bt else None,
                                  round(pct(bt, 97.5), 4) if bt else None],
                "fm_mean_ic": None if fm_mean is None else round(fm_mean, 4),
                "fm_t": None if fm_t is None else round(fm_t, 2),
                "auc_f60_pos": None if math.isnan(auc_of(xr, (y > 0).astype(int))) else
                round(auc_of(xr, (y > 0).astype(int)), 3),
                "auc_f60_03": None if math.isnan(auc_of(xr, (y >= 0.3).astype(int))) else
                round(auc_of(xr, (y >= 0.3).astype(int)), 3),
                "ols_imb5_coef_pctp": None if mv["coef"] is None else round(mv["coef"][1], 4),
                "ols_imb5_t": None if mv["t"] is None else round(mv["t"][1], 2),
                "ols_n_clusters": mv.get("n_clusters")}

    out = {"sample": {"rows_all": len(rows), "rows60": len(rows60),
                      "note": "60초 격자·전방 60초 라벨·imb5 존재 행. 55차와 다른 새 시간대(독립 세션)."},
           "targets_55th": {"ic": 0.057, "ci": [0.030, 0.087], "q5_minus_q1_pctp": 0.031},
           "primary": core(rows60, "imb5 전체")}
    # 5단 vs 15단 vs 전체깊이
    variants = {}
    for name, key in (("imb5", "imb5"), ("imb15", "imb15"), ("imb_full", "imbf"),
                      ("imb15_qty", "imb15q")):
        s = [r for r in rows60 if r.get(key) is not None]
        variants[name] = core(s, name, key=key)
    variants["imb5"] = out["primary"]   # 동일 표본·동일 재표집으로 맞춘다
    out["depth_variants"] = variants

    # 스프레드 필터
    for cap in (10, 30, 50, 100):
        s = [r for r in rows60 if r["spr"] is not None and r["spr"] <= cap]
        out[f"spread_le_{cap}bps"] = core(s, f"spread<={cap}bps") if len(s) > 60 else {"n": len(s), "ic": None}

    # 5분위 + 비용
    x = np.array([r["imb5"] for r in rows60], float)
    qs = np.percentile(x, [20, 40, 60, 80])
    buckets = []
    for qi in range(5):
        s = [r for r in rows60 if (qi == 0 or r["imb5"] > qs[qi - 1]) and (qi == 4 or r["imb5"] <= qs[qi])]
        if not s:
            buckets.append(None)
            continue
        f = float(np.mean([r["f60"] for r in s]))
        spr = float(np.mean([r["spr"] for r in s]))
        cost = FEE_RT + spr / 100.0
        buckets.append({"q": qi + 1, "n": len(s), "mean_imb5": round(float(np.mean([r["imb5"] for r in s])), 3),
                        "mean_f60_pct": round(f, 4), "mean_spr_bps": round(spr, 2),
                        "cost_pct": round(cost, 4), "net_pct": round(f - cost, 4),
                        "win_rate": round(float(np.mean([r["f60"] > cost for r in s])), 3)})
    out["quintiles"] = buckets
    if buckets[4] and buckets[0]:
        d_raw = buckets[4]["mean_f60_pct"] - buckets[0]["mean_f60_pct"]
        d_cost = (buckets[4]["cost_pct"] + buckets[0]["cost_pct"]) / 2
        # Q5-Q1 부트스트랩(분 군집)
        diff = []
        mins = np.sort(np.unique(np.array([r["min"] for r in rows60])))
        for idx in cluster_boot_idx(np.array([r["min"] for r in rows60]), rng, 1200):
            ss = [rows60[i] for i in idx]
            x2 = np.array([r["imb5"] for r in ss], float)
            if len(x2) < 60:
                continue
            q2 = np.percentile(x2, [20, 80])
            lo = np.array([r["f60"] for r in ss if r["imb5"] <= q2[0]])
            hi = np.array([r["f60"] for r in ss if r["imb5"] > q2[1]])
            if len(lo) > 5 and len(hi) > 5:
                diff.append(float(hi.mean() - lo.mean()))
        out["q5_minus_q1"] = {"diff_pctp": round(d_raw, 4), "avg_cost_pct": round(d_cost, 4),
                              "net_pctp": round(d_raw - d_cost, 4),
                              "diff_ci_min_cluster": [round(pct(diff, 2.5), 4), round(pct(diff, 97.5), 4)] if diff else None,
                              "net_ci_lower": round(pct(diff, 2.5) - d_cost, 4) if diff else None,
                              "ratio_signal_to_cost": round(d_raw / d_cost, 3) if d_cost else None}

    # 안정성
    st = {}
    mins_sorted = sorted(set(r["min"] for r in rows60))
    if mins_sorted:
        mid = mins_sorted[len(mins_sorted) // 2]
        st["first_half"] = core([r for r in rows60 if r["min"] < mid], "first_half")
        st["second_half"] = core([r for r in rows60 if r["min"] >= mid], "second_half")
    blocks = {}
    for r in rows60:
        blocks.setdefault(int(r["min"] // 5 * 5), []).append(r)
    st["5min_blocks"] = [dict(core(s, hhmm(b * 60000), boot=False), block=hhmm(b * 60000))
                         for b, s in sorted(blocks.items()) if len(s) > 40]
    for name, key, cuts in (("spread", "spr", [15, 30, 60]),
                            ("turnover24", "tv24", [2e9, 1e10, 5e10]),
                            ("depth", "depth", [5e7, 2e8, 1e9])):
        vals = np.array([r[key] for r in rows60], float)
        edges = np.percentile(vals, [25, 50, 75]) if key != "spr" else np.array(cuts, float)
        grp = np.digitize(vals, edges)
        st[f"by_{name}"] = [dict(core([r for r, g in zip(rows60, grp) if g == k], f"{name}_q{k + 1}"), quartile=k + 1,
                                 edge_range=[round(float(edges[max(0, k - 1)]), 2) if k > 0 else None,
                                             round(float(edges[k]), 2) if k < len(edges) else None])
                            for k in range(len(edges) + 1)
                            if sum(1 for g in grp if g == k) > 50]
    per_sym = []
    for s in sorted(set(r["sym"] for r in rows60)):
        ss = [r for r in rows60 if r["sym"] == s]
        if len(ss) >= 10:
            v = core(ss, s, boot=False)
            per_sym.append({"sym": s, "n": len(ss), "ic": v["ic"]})
    ics = [p["ic"] for p in per_sym if p["ic"] is not None]
    st["per_symbol"] = {"n_symbols": len(per_sym), "mean_ic": round(float(np.mean(ics)), 4) if ics else None,
                        "median_ic": round(float(np.median(ics)), 4) if ics else None,
                        "share_positive": round(float(np.mean([i > 0 for i in ics])), 3) if ics else None,
                        "top": sorted(per_sym, key=lambda x: -(x["ic"] or -9))[:8],
                        "bottom": sorted(per_sym, key=lambda x: (x["ic"] if x["ic"] is not None else 9))[:8]}
    out["stability"] = st

    # 비용 반영 신호 vs 비용 (스프레드 구간)
    sig_rows = []
    for lo, hi in ((0, 10), (10, 30), (30, 100), (100, 1e9)):
        s = [r for r in rows60 if lo <= r["spr"] < hi]
        if len(s) < 60:
            continue
        x2 = np.array([r["imb5"] for r in s], float)
        if x2.std() == 0:
            continue
        q2 = np.percentile(x2, [20, 80])
        lo_s = np.array([r["f60"] for r in s if r["imb5"] <= q2[0]])
        hi_s = np.array([r["f60"] for r in s if r["imb5"] > q2[1]])
        if len(lo_s) < 5 or len(hi_s) < 5:
            continue
        spr = float(np.mean([r["spr"] for r in s]))
        sig_rows.append({"spread_band_bps": [lo, hi if hi < 1e8 else None], "n": len(s),
                         "mean_spr_bps": round(spr, 2),
                         "signal_pctp": round(float(hi_s.mean() - lo_s.mean()), 4),
                         "cost_pct": round(FEE_RT + spr / 100, 4),
                         "net_pct": round(float(hi_s.mean() - lo_s.mean()) - (FEE_RT + spr / 100), 4)})
    out["signal_vs_cost"] = sig_rows

    primary = out["primary"]
    ci_low = primary["ic_ci_two_way"][0] if primary["ic_ci_two_way"] else None
    net_low = out.get("q5_minus_q1", {}).get("net_ci_lower")
    out["verdict"] = {
        "replicated_ic_significant": bool(primary["ic"] is not None and primary["ic"] > 0 and ci_low is not None and ci_low > 0),
        "net_ci_lower_le_0": bool(net_low is None or net_low <= 0),
        "promotable_to_trading": bool(primary["ic"] is not None and primary["ic"] > 0
                                      and (ci_low or -1) > 0 and net_low is not None and net_low > 0),
        "reason": "5단 불균형이 통계적으로 재현되어도 비용차감 순수익 95% CI 하한이 0 이하이면 매매 승격 불가.",
        "n_rows": len(rows60)}
    jsave(OUT / "ic.json", out)
    print(json.dumps({"rows60": len(rows60), "ic": primary["ic"],
                      "ci": primary["ic_ci_two_way"], "fm_t": primary["fm_t"],
                      "q5_q1": out.get("q5_minus_q1"), "verdict": out["verdict"]}, ensure_ascii=False))


# ════════════════════════════════════════════════════════════ P2 — 탐지 vs 매매
def _snap(t: np.ndarray, target: int, tol: int = 30_000) -> int:
    """target 이하 마지막 스냅샷(지연 tol 이내)."""
    if len(t) == 0:
        return -1
    i = int(np.searchsorted(t, target, "right")) - 1
    if i < 0 or target - t[i] > tol:
        return -1
    return i


def _nxt(t: np.ndarray, target: int, tol: int = 30_000) -> int:
    """target 이상 첫 스냅샷(지연 tol 이내)."""
    if len(t) == 0:
        return -1
    i = int(np.searchsorted(t, target, "left"))
    if i >= len(t) or t[i] - target > tol:
        return -1
    return i


class BookStore:
    """books.npz 읽기 전용 접근(호가 5단 사다리·1백만원 VWAP·체결)."""

    def __init__(self, path: Path):
        self.z = np.load(path)

    def has(self, s: str) -> bool:
        return f"{s}|t" in self.z.files

    def b(self, s: str) -> dict:
        z = self.z
        return {k: z[f"{s}|{k}"] for k in ("t", "ba", "bb", "vb", "vs", "fb", "fs",
                                           "ap", "asz", "bp", "bsz")}

    def tr(self, s: str) -> dict:
        z = self.z
        if f"{s}|tt" not in z.files:
            return {"tt": np.zeros(0, np.int64), "tp": np.zeros(0), "tv": np.zeros(0)}
        return {"tt": z[f"{s}|tt"], "tp": z[f"{s}|tp"], "tv": z[f"{s}|tv"]}


def limit_fill(bs: BookStore, sym: str, i: int, limit_p: float, t_sig: int,
               win_ms: int = 120_000) -> dict:
    """지정가 매수 **보수적** 체결 모형.

    (1) 제출 시점에 그 가격에 있는 잔량(queue) 뒤에 선다 — 앞선 주문을 건너뛸 수 없다.
    (2) 이후 창 안에서 'limit 이하 가격' 체결 누적량이 queue + 내 수량을 넘어야 체결.
    (3) 부분체결 허용(넘은 만큼만), 창 내 미충족은 미체결.
    (4) 대기열 잔량을 모르는 경우(가격 없음)는 즉시 체결로 치지 않고 queue=0·체결 0 처리하지 않는다
        — 가격이 사다리에 없으면 그 가격에 줄을 설 수 없으므로 미체결.
    """
    b = bs.b(sym)
    tr = bs.tr(sym)
    queue = None
    for p, s in zip(b["bp"][i], b["bsz"][i]):
        if p > 0 and abs(p - limit_p) <= limit_p * 1e-9:
            queue = float(s)
            break
    qty = ORDER_KRW / limit_p if limit_p > 0 else 0.0
    tt, tp, tvv = tr["tt"], tr["tp"], tr["tv"]
    lo = int(np.searchsorted(tt, t_sig, "left"))
    hi = int(np.searchsorted(tt, t_sig + win_ms, "right"))
    cum = 0.0
    if hi > lo:
        m = tp[lo:hi] <= limit_p * (1 + 1e-12)
        if m.any():
            cum = float(tvv[lo:hi][m].sum())
    if queue is None:
        return {"filled": 0.0, "qty": qty, "queue": None, "cum": cum, "no_level": True}
    filled = float(min(qty, max(0.0, cum - queue)))
    return {"filled": filled, "qty": qty, "queue": queue, "cum": cum, "no_level": False}


def _trade_stats(recs: list, label: str, rng=None) -> dict:
    """체결당 평균 순수익과 시도당 기대순수익을 함께 낸다."""
    nets = np.array([r.get("net", float("nan")) for r in recs], float)
    gross = np.array([r.get("gross", float("nan")) for r in recs], float)
    filled = np.isfinite(nets)
    out = {"label": label, "attempts": int(len(recs)), "filled": int(filled.sum()),
           "fill_rate": round(float(filled.mean()), 3) if recs else None}
    if not filled.any():
        out.update({"mean_net_pct": None, "expected_net_per_attempt_pct": 0.0,
                    "mean_gross_pct": None})
        return out
    n = nets[filled]
    g = gross[filled]
    out.update({"mean_net_pct": round(float(n.mean()), 4),
                "median_net_pct": round(float(np.median(n)), 4),
                "mean_gross_pct": round(float(np.nanmean(g)), 4) if np.isfinite(g).any() else None,
                "gross_negative_share": round(float(np.mean(g[g == g] < 0)), 3) if np.isfinite(g).any() else None,
                "win_rate_net": round(float(np.mean(n > 0)), 3),
                "expected_net_per_attempt_pct": round(float(n.sum() / max(1, len(recs))), 4),
                "best_pct": round(float(n.max()), 3), "worst_pct": round(float(n.min()), 3)})
    fs = np.array([r["sym"] for r in recs], dtype=object)[filled]
    uniq = np.unique(fs)
    rng = rng or np.random.default_rng(560200)
    if len(uniq) >= 5:
        buckets = {u: n[fs == u] for u in uniq}
        means, ea = [], []
        for _ in range(1000):
            pick = rng.choice(uniq, size=len(uniq), replace=True)
            v = np.concatenate([buckets[u] for u in pick])
            if len(v):
                means.append(float(v.mean()))
        out["net_ci_symbol_cluster"] = ([round(pct(means, 2.5), 4), round(pct(means, 97.5), 4)]
                                        if means else None)
        # 시도당 기대순수익 CI(같은 재표집에서 분모도 함께)
        out["expected_net_ci_symbol_cluster"] = (
            [round(pct(means, 2.5) * len(n) / max(1, len(recs)), 4),
             round(pct(means, 97.5) * len(n) / max(1, len(recs)), 4)] if means else None)
    else:
        se = float(n.std(ddof=1) / math.sqrt(len(n))) if len(n) > 1 else 0.0
        out["net_ci_normal"] = [round(float(n.mean() - 1.96 * se), 4),
                                round(float(n.mean() + 1.96 * se), 4)]
    return out


def cmd_p2(_a):
    rows = [json.loads(l) for l in open(ROWS, encoding="utf-8")]
    ev = (jload(OUT / "events.json", {}) or {}).get("events", [])
    bs = BookStore(BOOKS_NPZ)
    rows60 = [r for r in rows if r["g60"] and r.get("imb5") is not None]
    sess_start = int(min(r["t"] for r in rows60))
    sess_end = int(max(r["t"] for r in rows60))
    sess_min = max(1.0, (sess_end - sess_start) / 60000.0)

    ev_by_sym: dict = {}
    for e in ev:
        ev_by_sym.setdefault(e["sym"], []).append(int(e["event_ms"]))

    def hit_within(sym: str, t: int, win_ms: int = 900_000):
        for et in sorted(ev_by_sym.get(sym, [])):
            if t < et <= t + win_ms:
                return True, (et - t) / 60000.0
        return False, None

    # ── 탐지 규칙: 같은 분 횡단면 imb5 상위 5% + 스프레드≤50bps + 최근60초 체결≥3 + 1백만원 충족률≥0.9
    SPR_CAP, MIN_TR, MIN_FB, PCTILE = 50.0, 3, 0.9, 95.0

    def pick_alerts(rows_in):
        by_min: dict = {}
        for r in rows_in:
            by_min.setdefault(r["min"], []).append(r)
        out, n_cand_total = [], 0
        for m, rs in sorted(by_min.items()):
            cand = [r for r in rs if (r.get("spr") or 1e9) <= SPR_CAP
                    and (r.get("n60") or 0) >= MIN_TR and (r.get("fb") or 0) >= MIN_FB]
            n_cand_total += len(cand)
            if len(cand) < 8:
                continue
            thr = float(np.percentile([r["imb5"] for r in cand], PCTILE))
            for r in cand:
                if r["imb5"] >= thr:
                    out.append(r)
        return out, n_cand_total

    alerts, n_cand = pick_alerts(rows60)
    det_rows = []
    for r in alerts:
        hit, lead = hit_within(r["sym"], int(r["t"]))
        det_rows.append({"sym": r["sym"], "t": int(r["t"]), "kst": iso(r["t"]),
                         "hit": hit, "lead_min": lead,
                         "evaluable": (sess_end - int(r["t"])) >= 900_000,
                         "imb5": r["imb5"], "spr": r["spr"], "mid": r["mid"]})
    evl = [d for d in det_rows if d["evaluable"]]
    prec = float(np.mean([d["hit"] for d in evl])) if evl else None

    # 무작위 알림 기준선: 같은 필터를 통과한 모든 (종목, 분) 표본의 15분 내 사건 비율
    base_rows = []
    for m, rs in _group_by(rows60, "min"):
        for r in rs:
            if (r.get("spr") or 1e9) > SPR_CAP or (r.get("n60") or 0) < MIN_TR or (r.get("fb") or 0) < MIN_FB:
                continue
            if (sess_end - int(r["t"])) < 900_000:
                continue
            base_rows.append(r)
    base_pool = [hit_within(r["sym"], int(r["t"]))[0] for r in base_rows]
    base_rate = float(np.mean(base_pool)) if base_pool else None

    rec_detail = []
    for e in ev:
        pre = [d for d in det_rows
               if d["sym"] == e["sym"] and e["event_ms"] - 1_800_000 <= d["t"] < e["event_ms"]]
        rec_detail.append({"sym": e["sym"], "event_kst": e["event_kst"],
                           "window_min": e["window_min"], "ret_pct": e["ret_pct"],
                           "micro_observed": e["micro_observed"],
                           "alert_before_30m": bool(pre),
                           "lead_min": round((e["event_ms"] - max(d["t"] for d in pre)) / 60000.0, 1)
                           if pre else None})
    micro = [x for x in rec_detail if x["micro_observed"]]
    det = {
        "rule": (f"같은 분 횡단면 imb5 상위 {100 - PCTILE:.0f}% + 스프레드≤{SPR_CAP:.0f}bps "
                 f"+ 최근60초 체결≥{MIN_TR}건 + 1백만원 매수충족률≥{MIN_FB}"),
        "n_alerts": len(det_rows), "n_candidate_rows": n_cand,
        "alerts_per_min": round(len(det_rows) / sess_min, 3),
        "alerts_per_symbol_per_hour": round(len(det_rows) / max(1, len(set(d['sym'] for d in det_rows)))
                                            / (sess_min / 60.0), 2) if det_rows else None,
        "alerts_per_day_extrapolated": int(round(len(det_rows) / sess_min * 1440)),
        "extrapolation_note": "장중 19분 표본의 선형 환산 — 시간대·변동성에 따라 달라진다(상한·하한 아님).",
        "n_evaluable": len(evl),
        "precision_within_15min": None if prec is None else round(prec, 4),
        "false_positive_rate": None if prec is None else round(1 - prec, 4),
        "base_rate_same_filter": None if base_rate is None else round(base_rate, 4),
        "lift_vs_base": (round(prec / base_rate, 2) if (prec is not None and base_rate) else None),
        "note_censoring": "세션 종료 15분 이내 알림은 관측 부족으로 평가 제외(우측 중도절단).",
        "lead_time_min": {
            "n_hit": sum(1 for d in evl if d["hit"]),
            "median": (round(float(np.median([d["lead_min"] for d in evl if d["hit"]])), 1)
                       if any(d["hit"] for d in evl) else None),
            "p25": (round(float(np.percentile([d["lead_min"] for d in evl if d["hit"]], 25)), 1)
                    if any(d["hit"] for d in evl) else None),
            "values": [round(d["lead_min"], 1) for d in evl if d["hit"]][:30]},
        "recall_events": {"n_events": len(rec_detail),
                          "n_events_micro_observed": len(micro),
                          "n_with_alert_30m": sum(1 for x in rec_detail if x["alert_before_30m"]),
                          "n_with_alert_30m_micro": sum(1 for x in micro if x["alert_before_30m"]),
                          "recall": (round(float(np.mean([x["alert_before_30m"] for x in rec_detail])), 3)
                                     if rec_detail else None),
                          "recall_micro_only": (round(float(np.mean([x["alert_before_30m"] for x in micro])), 3)
                                                if micro else None),
                          "detail": rec_detail},
        "first_alert_kst": det_rows[0]["kst"] if det_rows else None,
        "last_alert_kst": det_rows[-1]["kst"] if det_rows else None,
    }
    if det_rows:
        xr = ranks(np.array([d["imb5"] for d in det_rows], float))
        y = np.array([int(d["hit"]) for d in det_rows])
        a = auc_of(xr, y)
        det["auc_alert_score"] = None if math.isnan(a) else round(a, 3)

    # ── 보조 탐지 목표: 이 세션에 5분 +3% 급등이 없어도 탐지 품질을 잴 수 있게 15분 전방 중간가 기준
    def fwd_mid(sym: str, t: int, ms: int = 900_000):
        if not bs.has(sym):
            return None
        b = bs.b(sym)
        i = _snap(b["t"], t, 30_000)
        j = _snap(b["t"], t + ms, 30_000)
        if i < 0 or j < 0:
            return None
        m0 = (float(b["ba"][i]) + float(b["bb"][i])) / 2
        m1 = (float(b["ba"][j]) + float(b["bb"][j])) / 2
        if m0 <= 0 or m1 <= 0:
            return None
        return (m1 / m0 - 1) * 100

    fwd_cache = {}

    def _vals(rows_in):
        out = []
        for r in rows_in:
            k = (r["sym"], int(r["t"]))
            if k not in fwd_cache:
                fwd_cache[k] = fwd_mid(r["sym"], int(r["t"]))
            v = fwd_cache[k]
            if v is not None:
                out.append((v, r))
        return out

    al_v = _vals(det_rows)
    bs_v = _vals(base_rows)
    targets = []
    for thr, name in ((0.3, "15분 중간가 +0.3% 이상"), (0.5, "15분 중간가 +0.5% 이상")):
        ah = [v >= thr for v, _ in al_v]
        bh = [v >= thr for v, _ in bs_v]
        pa = float(np.mean(ah)) if ah else None
        pb = float(np.mean(bh)) if bh else None
        targets.append({"target": name, "alerts_n": len(ah), "alerts_hit": int(sum(ah)),
                        "precision": None if pa is None else round(pa, 4),
                        "false_positive_rate": None if pa is None else round(1 - pa, 4),
                        "base_n": len(bh), "base_rate": None if pb is None else round(pb, 4),
                        "lift": (round(pa / pb, 2) if (pa is not None and pb) else None),
                        "mean_fwd_15m_alert_pct": round(float(np.mean([v for v, _ in al_v])), 4) if al_v else None,
                        "mean_fwd_15m_base_pct": round(float(np.mean([v for v, _ in bs_v])), 4) if bs_v else None})
    net_hit_a = [v > (FEE_RT + (r.get("spr") or 0) / 100.0) for v, r in al_v]
    net_hit_b = [v > (FEE_RT + (r.get("spr") or 0) / 100.0) for v, r in bs_v]
    pa = float(np.mean(net_hit_a)) if net_hit_a else None
    pb = float(np.mean(net_hit_b)) if net_hit_b else None
    targets.append({"target": "15분 비용차감(수수료+당시 스프레드) 순수익 > 0",
                    "alerts_n": len(net_hit_a), "alerts_hit": int(sum(net_hit_a)),
                    "precision": None if pa is None else round(pa, 4),
                    "false_positive_rate": None if pa is None else round(1 - pa, 4),
                    "base_n": len(net_hit_b), "base_rate": None if pb is None else round(pb, 4),
                    "lift": (round(pa / pb, 2) if (pa is not None and pb) else None),
                    "mean_fwd_15m_alert_pct": round(float(np.mean([v for v, _ in al_v])), 4) if al_v else None,
                    "mean_fwd_15m_base_pct": round(float(np.mean([v for v, _ in bs_v])), 4) if bs_v else None})
    det["primary_target_note"] = (f"이 세션 5분 +3% 급등 사건 {len(ev)}건" +
                                  (" — 1차 목표(급등) 정밀도는 측정 불가, 아래 대체 목표로 측정" if not ev else ""))
    det["secondary_targets"] = targets

    # ── 매매: 알림 시각의 '실제 관측 호가'로 진입·청산
    VARS = ["MKT_60", "MKT_180", "MKT_300", "LIM_BID_180", "LIM_BID-0.2%_180",
            "LIM_BID-0.5%_180", "PULLBACK_180"]
    att: list = []
    for d in det_rows:
        s, tsig = d["sym"], int(d["t"])
        if not bs.has(s):
            continue
        b = bs.b(s)
        i = _snap(b["t"], tsig, 30_000)
        if i < 0:
            continue
        mid0 = float((b["ba"][i] + b["bb"][i]) / 2)
        if mid0 <= 0:
            continue
        rec = {"sym": s, "t": tsig, "hit": bool(d["hit"]), "mid0": mid0,
               "spr_bps": float((b["ba"][i] - b["bb"][i]) / mid0 * 1e4),
               "e_mkt": (float(b["vb"][i]) if (b["vb"][i] == b["vb"][i] and b["fb"][i] >= 0.5) else None),
               "fill_frac": {}}
        for hold in (60, 180, 300):
            j = _snap(b["t"], tsig + hold * 1000, 30_000)
            if rec["e_mkt"] is None or j < 0 or not (b["vs"][j] == b["vs"][j]) or b["fs"][j] < 0.5:
                continue
            gross = (float(b["vs"][j]) / rec["e_mkt"] - 1) * 100
            rec[f"MKT_{hold}"] = {"gross": gross, "net": gross - FEE_RT}
        for off, name in ((0.0, "LIM_BID_180"), (0.002, "LIM_BID-0.2%_180"), (0.005, "LIM_BID-0.5%_180")):
            limit_p = float(b["bb"][i]) * (1 - off)
            f = limit_fill(bs, s, i, limit_p, tsig, 180_000)
            rec["fill_frac"][name] = (f["filled"] / f["qty"]) if f["qty"] > 0 else 0.0
            j = _snap(b["t"], tsig + 180_000, 30_000)
            if f["filled"] <= 0 or j < 0 or not (b["vs"][j] == b["vs"][j]):
                continue
            gross = (float(b["vs"][j]) / limit_p - 1) * 100
            rec[name] = {"gross": gross, "net": gross - FEE_RT, "filled": f["filled"],
                         "qty": f["qty"], "queue": f["queue"]}
        # 눌림 진입: 알림 후 120초 내 중간가 −0.2% 이탈 시 시장가 진입, 180초 보유
        j2 = _nxt(b["t"], tsig, 30_000)
        ent, ent_i = None, -1
        while j2 >= 0 and j2 < len(b["t"]) and b["t"][j2] <= tsig + 120_000:
            m2 = (float(b["ba"][j2]) + float(b["bb"][j2])) / 2 if (b["bb"][j2] > 0) else None
            if m2 is not None and m2 <= mid0 * 0.998 and b["vb"][j2] == b["vb"][j2] and b["fb"][j2] >= 0.5:
                ent, ent_i = float(b["vb"][j2]), j2
                break
            j2 += 1
        if ent is not None:
            j3 = _snap(b["t"], int(b["t"][ent_i]) + 180_000, 30_000)
            if j3 >= 0 and (b["vs"][j3] == b["vs"][j3]):
                gross = (float(b["vs"][j3]) / ent - 1) * 100
                rec["PULLBACK_180"] = {"gross": gross, "net": gross - FEE_RT,
                                       "wait_sec": (int(b["t"][ent_i]) - tsig) / 1000.0}
        att.append(rec)

    rng = np.random.default_rng(560211)
    trade = {}
    for v in VARS:
        recs = [{"sym": a["sym"], "net": a.get(v, {}).get("net", float("nan")),
                 "gross": a.get(v, {}).get("gross", float("nan"))} for a in att]
        trade[v] = _trade_stats(recs, v, rng)
    for v in ("LIM_BID_180", "LIM_BID-0.2%_180", "LIM_BID-0.5%_180"):
        fr = [a["fill_frac"].get(v, 0.0) for a in att if v in a["fill_frac"]]
        if fr:
            trade[v]["mean_fill_fraction"] = round(float(np.mean([x for x in fr if x > 0])), 3) if any(fr) else 0.0
            trade[v]["partial_fill_share"] = round(float(np.mean([0 < x < 1 for x in fr])), 3)
            trade[v]["zero_fill_share"] = round(float(np.mean([x == 0 for x in fr])), 3)
    pb = [a["PULLBACK_180"]["wait_sec"] for a in att if "PULLBACK_180" in a]
    if pb:
        trade["PULLBACK_180"]["wait_sec_median"] = round(float(np.median(pb)), 1)
        trade["PULLBACK_180"]["trigger_rate"] = round(len(pb) / max(1, len(att)), 3)

    # 탐지-매매 교차
    cross = {}
    for v in ("MKT_180", "MKT_300", "LIM_BID_180"):
        hit_n = [a[v]["net"] for a in att if a["hit"] and v in a]
        mis_n = [a[v]["net"] for a in att if (not a["hit"]) and v in a]
        cross[v] = {"hit_mean_net": round(float(np.mean(hit_n)), 4) if hit_n else None,
                    "miss_mean_net": round(float(np.mean(mis_n)), 4) if mis_n else None,
                    "n_hit": len(hit_n), "n_miss": len(mis_n)}
    mg = [a["MKT_180"]["gross"] for a in att if "MKT_180" in a]
    gross_ok = bool(mg) and float(np.mean(mg)) < 0
    out = {
        "session": {"start_kst": iso(sess_start), "end_kst": iso(sess_end),
                    "minutes": round(sess_min, 1), "rows60": len(rows60),
                    "n_symbols": len(set(r["sym"] for r in rows60))},
        "detection": det, "trading": trade,
        "timing": {"market_gross_mean_pct_M180": round(float(np.mean(mg)), 4) if mg else None,
                   "market_gross_negative_share_M180": round(float(np.mean([g < 0 for g in mg])), 3) if mg else None,
                   "mean_spread_bps_at_alert": round(float(np.mean([a["spr_bps"] for a in att])), 2) if att else None},
        "detection_vs_trading": cross,
        "note_expected": ("모든 진입 시도당 기대순수익 = 체결분 순수익 합 ÷ 전체 진입 시도 수(미체결 0). "
                          "체결된 거래의 평균 순수익과 다르며, 실제 운용 성과에 가까운 쪽은 시도당 값이다."),
        "note_gross": ("gross 는 수수료 차감 전이며 최우선호가 사다리를 1백만원어치 실제로 소진한 VWAP 기준이라 "
                       "스프레드·호가충격이 이미 포함된다. gross 가 음수면 수수료를 0으로 낮춰도 수익화 불가."),
        "verdict": {
            "cost_reduction_cannot_fix": gross_ok,
            "market_gross_negative": gross_ok,
            "any_variant_positive_ci": any(
                (trade[v].get("net_ci_symbol_cluster") or [None, None])[0] is not None
                and trade[v]["net_ci_symbol_cluster"][0] > 0 for v in VARS),
            "promotable": False,
        },
    }
    jsave(OUT / "p2.json", out)
    print(json.dumps({"alerts": det["n_alerts"], "per_day": det["alerts_per_day_extrapolated"],
                      "precision": det["precision_within_15min"], "base_rate": det["base_rate_same_filter"],
                      "gross_M180": out["timing"]["market_gross_mean_pct_M180"],
                      "attempts": len(att),
                      "trade": {v: (trade[v].get("mean_net_pct"),
                                    trade[v].get("expected_net_per_attempt_pct")) for v in VARS}},
                     ensure_ascii=False))


def _group_by(rows_in: list, key: str) -> list:
    d: dict = {}
    for r in rows_in:
        d.setdefault(r[key], []).append(r)
    return sorted(d.items())


# ════════════════════════════════════════════════════════════ 장기 수집 설계·디스크
def cmd_plan(_a):
    metas = []
    if (LIVE / "runs.jsonl").exists():
        for l in open(LIVE / "runs.jsonl", encoding="utf-8"):
            try:
                m = json.loads(l)
            except Exception:  # noqa: BLE001
                continue
            if m.get("state") == "done" and m.get("n_book"):
                metas.append(m)
    wall = sum(m["wall_sec"] for m in metas) or 1.0
    n_book = sum(m["n_book"] for m in metas)
    n_trade = sum(m["n_trade"] for m in metas)
    n_candle = sum(m["n_candle"] for m in metas)
    bytes_total = sum(m.get("bytes_total") or sum((m.get("bytes") or {}).values()) for m in metas)
    ratio = None
    sample_name = None
    for f in sorted(LIVE.glob("book_R*.jsonl")):
        try:
            raw = f.read_bytes()[:40_000_000]
        except Exception:  # noqa: BLE001
            continue
        if raw:
            ratio = len(gzip.compress(raw, 6)) / len(raw)
            sample_name = f.name
            break
    Bps = bytes_total / wall if wall else 0.0
    per_day_gb = Bps * 86400 / 1e9
    per_min_mb = Bps * 60 / 1e6
    gz = per_day_gb * (ratio or 1.0)
    used = 0
    try:
        t_walk = time.time()
        for root, _dirs, fs in os.walk(RES):
            for fn in fs:
                try:
                    used += os.path.getsize(os.path.join(root, fn))
                except OSError:
                    pass
            if time.time() - t_walk > 20:
                break
    except Exception:  # noqa: BLE001
        used = 0
    used_gb = used / 1e9 if used else None
    me = metas[-1] if metas else {}
    cov = jload(OUT / "coverage.json", {}) or {}
    dep = (jload(OUT / "depletion.json", {}) or {}).get("agg", {})
    plan = {
        "measured": {
            "sessions": len(metas), "wall_sec": round(wall, 1),
            "tags": [m["tag"] for m in metas],
            "n_book": n_book, "n_trade": n_trade, "n_candle": n_candle,
            "bytes_total_mb": round(bytes_total / 1e6, 1),
            "bytes_per_sec": round(Bps, 1), "kb_per_sec": round(Bps / 1024, 1),
            "mb_per_min": round(per_min_mb, 2),
            "gb_per_day_raw": round(per_day_gb, 2),
            "gzip_ratio_measured": round(ratio, 3) if ratio else None,
            "gzip_sample_file": sample_name,
            "gb_per_day_gzip": round(gz, 2),
            "orderbook_msg_per_sec": round(n_book / wall, 1) if wall else None,
            "trade_msg_per_sec": round(n_trade / wall, 1) if wall else None,
            "bytes_per_book_msg": round(sum((m.get("bytes") or {}).get("book", 0) for m in metas)
                                        / max(1, n_book), 1),
        },
        "symbols": me.get("codes"),
        "observed_symbols": cov.get("n_symbols"),
        "design": {
            "sockets": "공개 WS 3소켓(인증·주문 없음): orderbook 300 codes(15단 사다리 원문 저장), trade 300 codes, candle.1m 300 codes",
            "per_message_fields": ("호가: 최우선 5단 가격·잔량 + 15단 합계 + 전체잔량 + 1백만원 VWAP/충족률. "
                                   "체결: 가격·수량·공격방향(ab). 1분봉: OHLC+누적거래대금"),
            "rotation": ("1시간 단위 파일 로테이션 → 직전 시간 gzip(측정 %.2f배) 후 보존. "
                         "미래검증 14일 구간은 gzip 그대로, 72시간 초과분은 일별 parquet/DB 적재" % (ratio or 1.0)),
            "reconnect": "소켓별 0.8초 백오프 재연결, 재연결·오류를 meta에 기록. 5분 무수신 시 경고 로그",
            "restart": "10분 단위 러너 청크로 프로세스 재시작(메모리 누수·핸들 누적 방지), 청크별 meta에 수신량·갭",
            "universe_refresh": "매일 1회 market/all 재조회(신규상장 편입·상폐 제외), 변경 내역 별도 보존",
            "gap_accounting": "종목별 첫/마지막 스냅샷·최대 갭·관측 실패 플래그(coverage.json) 매일 산출",
            "zero_ai_cost": "순수 파이썬 수집·집계. 수집 자체는 AI 호출 0회(무료 한도 소모 없음), 분석만 AI",
            "not_registered": "예약 액션 등록·자동 주문은 이 과제 범위 밖 — 별도 승인 필요(현재 미등록).",
        },
        "capacity": {
            "retention_h": 72,
            "disk_72h_raw_gb": round(per_day_gb * 3, 2),
            "disk_72h_gzip_gb": round(gz * 3, 2),
            "disk_5day_raw_gb": round(per_day_gb * 5, 2),
            "disk_5day_gzip_gb": round(gz * 5, 2),
            "disk_14day_raw_gb": round(per_day_gb * 14, 2),
            "disk_14day_gzip_gb": round(gz * 14, 2),
            "disk_19day_gzip_gb": round(gz * 19, 2),
            "research_used_gb": round(used_gb, 2) if used_gb else None,
            "headroom_14day_vs_research_x": (round(gz * 14 / used_gb, 2) if (used_gb and gz) else None),
            "disk_free_note": ("df가 이 overlay 파일시스템에서 비정상 값(8.0E)을 반환해 여유 용량·여유 배수는 산정하지 않는다. "
                               "대신 현재 research 사용량 대비 14일 gzip 규모를 제시한다."),
            "assumption": "측정 초당 바이트 × 86400. 시간대·급등 국면 활동량 변동으로 ±30% 여유 필요.",
        },
        "validation_plan": {
            "step1_5day_replication": ("5일 연속 300종목 15단 사다리 수집 → 일자별 imb5 IC·Q5−Q1 부호 확인(독립 일자 5개). "
                                       "4/5 이상 같은 부호 & 일자별 CI 하한>0 이어야 후보 유지."),
            "step2_14day_future": ("앞 5일로 규칙 고정(imb5 상위 5% + 스프레드/체결/충족률 필터) → 다음 14일 전진 검증. "
                                   "일 알림수·재현율·오탐률·시도당 기대순수익 매일 기록."),
            "step3_cost_gate": "비용차감 순수익 95% CI 하한 > 0 을 14일 중 10일 이상 만족할 때만 모의 승격 후보(자동활성·주문 없음).",
            "step4_no_go": "하나라도 실패하면 승격 없이 원인(스프레드·유동성·시간대) 분해 보고.",
            "execution": "예약 액션 등록은 별도 승인 필요(이번 과제는 설계·1회 실측만).",
        },
        "storage_math": {
            "book_msgs_per_day": int(round(n_book / wall * 86400)) if wall else None,
            "trade_msgs_per_day": int(round(n_trade / wall * 86400)) if wall else None,
            "per_symbol_book_msgs_per_day": int(round(n_book / wall * 86400 / max(1, me.get("codes") or 300))),
        },
        "depletion_note": {
            "ask_unexplained_share": dep.get("ask", {}).get("unexplained_share"),
            "ask_unexplained_vs_traded": dep.get("ask", {}).get("unexplained_vs_traded"),
            "caveat": "감소분 중 체결로 설명되지 않는 부분은 '취소'로 단정하지 않는다(부분취소·이동·표시 변경 포함).",
        },
        "bound_surge_sample": {"note": "급등 전 수급 검정에는 5일치가 필요. 오늘 세션 급등 사건 수는 events.json 참조."},
    }
    jsave(OUT / "plan.json", plan)
    print(json.dumps(plan["measured"], ensure_ascii=False))


# ════════════════════════════════════════════════════════════ 보고서
def _f(x, d=2, suffix=""):
    if x is None:
        return "—"
    if isinstance(x, str):
        return x
    return f"{x:,.{d}f}{suffix}"


def _pct(x, d=2):
    return "—" if x is None else f"{x * 100:,.{d}f}%"


def _boundary_check() -> dict:
    base = jload(OUT / "boundary_base.json", {}) or {}
    files = base.get("files", {}) or {}
    rows, n_match = [], 0
    for rel, rec in files.items():
        p = WS / rel
        if rec.get("missing"):
            rows.append({"file": rel, "base": "missing", "now": "missing" if not p.exists() else "exists",
                         "match": not p.exists()})
            n_match += int(not p.exists())
            continue
        if not p.exists():
            rows.append({"file": rel, "base": rec.get("sha256", "")[:12], "now": "missing", "match": False})
            continue
        h = sha256_file(p)
        ok = (h == rec.get("sha256"))
        n_match += int(ok)
        rows.append({"file": rel, "base": rec.get("sha256", "")[:12], "now": h[:12], "match": ok})
    cur = cursor_snapshot()
    b429 = (base.get("cursor", {}) or {}).get("http_429_total")
    d429 = (cur["http_429_total"] - b429) if (b429 is not None and cur["http_429_total"] is not None) else None
    return {"n_files": len(files), "n_match": n_match, "all_match": n_match == len(files),
            "files": rows, "http_429_base": b429, "http_429_now": cur["http_429_total"],
            "http_429_delta": d429, "cursor_now": cur}


def _feature_ic(rows60: list, keys) -> list:
    out = []
    for k in keys:
        s = [r for r in rows60 if r.get(k) is not None and r.get("f60") is not None]
        if len(s) < 60:
            continue
        x = np.array([r[k] for r in s], float)
        y = np.array([r["f60"] for r in s], float)
        ic = ic_of(ranks(x), ranks(y))
        out.append({"feature": k, "n": len(s), "mean": round(float(np.mean(x)), 4),
                    "ic_f60_point": None if math.isnan(ic) else round(ic, 4)})
    return out


def cmd_report(a):
    skip_tg = bool(getattr(a, "no_telegram", False))
    ic = jload(OUT / "ic.json", {}) or {}
    p2 = jload(OUT / "p2.json", {}) or {}
    pl = jload(OUT / "plan.json", {}) or {}
    dep = jload(OUT / "depletion.json", {}) or {}
    cov = jload(OUT / "coverage.json", {}) or {}
    evd = jload(OUT / "events.json", {}) or {}
    un = jload(OUT / "unobserved.json", {}) or {}
    bm = jload(OUT / "build_meta.json", {}) or {}
    bd = _boundary_check()
    ver = jload(TEST_JSON, {}) or {}
    rows = [json.loads(l) for l in open(ROWS, encoding="utf-8")] if ROWS.exists() else []
    rows60 = [r for r in rows if r.get("g60") and r.get("imb5") is not None]
    fic = _feature_ic(rows60, ["ofi30", "ofi60", "ofi180", "cvd30", "cvd60", "cvd180",
                               "imb5", "imb15", "imbf", "spr", "slip_bps", "depth",
                               "n60", "big60", "ret60", "ret300", "ret900", "ret1800", "ret3600"])
    P = ic.get("primary", {}) or {}
    q = ic.get("q5_minus_q1", {}) or {}
    var = ic.get("depth_variants", {}) or {}
    st = ic.get("stability", {}) or {}
    det = p2.get("detection", {}) or {}
    trd = p2.get("trading", {}) or {}
    tm = p2.get("timing", {}) or {}
    m = pl.get("measured", {}) or {}
    cap = pl.get("capacity", {}) or {}
    sm = pl.get("storage_math", {}) or {}
    runs = []
    if (LIVE / "runs.jsonl").exists():
        runs = [json.loads(l) for l in open(LIVE / "runs.jsonl", encoding="utf-8") if l.strip()]
    runs = [r for r in runs if r.get("state") == "done"]

    M180 = trd.get("MKT_180", {}) or {}
    M300 = trd.get("MKT_300", {}) or {}
    L0 = trd.get("LIM_BID_180", {}) or {}
    PB = trd.get("PULLBACK_180", {}) or {}
    L = []
    L.append("# GPT 56차 트랙B — 300종목 수급 독립 실측(P1) · 5단 호가불균형 재검증(P3) · 탐지/매매 분리(P2)")
    L.append("")
    L.append(f"생성 {now_kst()} · `p56-trackB/1.0.0` · 실측 데이터 분석(전진 모의 아님) · **승격 0건 / 자동활성 없음 / 주문 0건**")
    L.append("")
    L.append("코드 `research/p56_track_b_orderflow.py` · 회귀검증 `research/verify_p56_track_b.py` · 데이터 `research/.p56_track_b/`")
    L.append("경계: 운영 수집기·예약작업·예산·D70c·동결모델·모의투자·실거래·운영 원장 **무수정**. REST 캔들 호출 0건.")
    L.append("")
    L.append("---")
    L.append("")
    L.append("## 0. 한 줄 판정")
    L.append("")
    L.append(f"**① 5단 호가불균형은 새 독립 세션에서도 부호가 재현됐다 — 그러나 비용을 넘지 못한다.** "
             f"60초 격자 {ic.get('sample', {}).get('rows60', 0):,}행 {P.get('n_sym')}종목에서 imb5 IC "
             f"**{_f(P.get('ic'), 4)}** (분군집 95% CI {P.get('ic_ci_min_cluster')}, 2원 "
             f"{P.get('ic_ci_two_way')}, Fama–MacBeth t {_f(P.get('fm_t'), 2)}, AUC {_f(P.get('auc_f60_pos'), 3)}), "
             f"Q5−Q1 60초 수익차 **{_f(q.get('diff_pctp'), 4)}%p** 대 평균 왕복비용 **{_f(q.get('avg_cost_pct'), 4)}%** "
             f"→ 차감 후 **{_f(q.get('net_pctp'), 4)}%p**, 95% CI 하한 **{_f(q.get('net_ci_lower'), 4)}**. "
             f"**매매 승격 불가(승격 게이트 = 순수익 CI 하한 > 0).**")
    L.append("")
    L.append(f"**①-b 신호는 최우선 5단에만 있다.** 같은 표본에서 15단 불균형 IC **{_f((var.get('imb15') or {}).get('ic'), 4)}** "
             f"(2원 CI {(var.get('imb15') or {}).get('ic_ci_two_way')}), 전체잔량 불균형 "
             f"**{_f((var.get('imb_full') or {}).get('ic'), 4)}** ({(var.get('imb_full') or {}).get('ic_ci_two_way')}) — "
             "둘 다 0을 포함한다. 55차의 '요약(전체깊이) 저장은 신호를 지운다'는 판단이 독립 세션에서 재확인됐다.")
    L.append("")
    L.append(f"**② 탐지와 매매는 또 분리됐다.** 이 세션은 급등이 없어(5분 +3% **0건**) 급등 정밀도는 측정 불가하고, "
             f"15분 전방 목표로 대신 쟀다: 15분 중간가 +0.3% 정밀도 "
             f"{_f((det.get('secondary_targets') or [{}])[0].get('precision'), 3)}"
             f"(동일필터 기준선 {_f((det.get('secondary_targets') or [{}])[0].get('base_rate'), 3)}, "
             f"lift {_f((det.get('secondary_targets') or [{}])[0].get('lift'), 2)}배), 알림 15분 평균 수익 "
             f"{_f((det.get('secondary_targets') or [{}])[0].get('mean_fwd_15m_alert_pct'), 3)}% vs 기준선 "
             f"{_f((det.get('secondary_targets') or [{}])[0].get('mean_fwd_15m_base_pct'), 3)}%. "
             f"그래도 **시장가 3분 보유 체결당 평균 순수익 {_f(M300.get('mean_net_pct'), 3)}%·시도당 기대 "
             f"{_f(M300.get('expected_net_per_attempt_pct'), 3)}%, gross 평균 {_f(M300.get('mean_gross_pct'), 3)}%** — "
             f"**gross 평균이 이미 음수(음수 비중 {_pct(tm.get('market_gross_negative_share_M180'), 1)})이므로 "
             f"수수료·비용 축소로 수익화 불가.**")
    L.append("")
    L.append(f"**③ 매도호가 감소의 {_pct((dep.get('agg', {}).get('ask', {}) or {}).get('unexplained_share'), 1)}는 "
             f"체결로 설명되지 않지만, 이를 '취소 주문'으로 단정하지 않는다**(부분취소·호가 이동·표시잔량 변경 포함).")
    L.append("")
    L.append("---")
    L.append("")
    L.append("## 1. 실측 세션 (제55차 후속 10:33~11:11과 완전히 분리된 새 시간대)")
    L.append("")
    L.append("| 회차 | 시작 | 종료 | 벽시계(s) | 호가 | 체결 | 1분봉 | KB/s | 재연결 | 소켓오류 |")
    L.append("|---|---|---|---|---|---|---|---|---|---|")
    for r in runs:
        L.append(f"| {r['tag']} | {r['start_kst'][11:19]} | {r['end_kst'][11:19]} | {r['wall_sec']:.0f} | "
                 f"{r['n_book']:,} | {r['n_trade']:,} | {r['n_candle']:,} | {r['kbps']} | "
                 f"{r.get('reconnects')} | {len(r.get('socket_errors') or [])} |")
    L.append("")
    tot = sum(r["wall_sec"] for r in runs)
    L.append(f"· 수신 창 **{bm.get('session_start_kst')} ~ {bm.get('session_end_kst')}**, 유니버스 **{pl.get('symbols')}종목**"
             f"(활성 KRW 전체), 누적 벽시계 **{tot:.0f}초({tot / 60:.1f}분)**.")
    L.append(f"· 호가 {sum(r['n_book'] for r in runs):,}건 · 체결 {sum(r['n_trade'] for r in runs):,}건 · "
             f"1분봉 {sum(r['n_candle'] for r in runs):,}건 · 원문 {m.get('bytes_total_mb')}MB "
             f"({m.get('kb_per_sec')}KB/s, gzip {m.get('gzip_ratio_measured')}배).")
    L.append(f"· 결정 격자(30초) {len(rows):,}행 / 60초 격자 {len(rows60):,}행 · 관측 성공 **{cov.get('n_observed')}/"
             f"{cov.get('n_symbols')}종목**(20스냅샷·5분 이상) — `coverage.json`.")
    L.append(f"· REST 캔들 호출 **0건**(공개 WS 3소켓만). 운영 `http_429_total` Δ **{bd.get('http_429_delta')}** "
             f"(보호 {bd.get('n_match')}/{bd.get('n_files')} 파일 sha256 일치).")
    L.append("")
    L.append("## 2. P1 — ①~⑦ 수급 지표 실측")
    L.append("")
    a = (dep.get("agg", {}) or {}).get("ask", {}) or {}
    bq = (dep.get("agg", {}) or {}).get("bid", {}) or {}
    L.append("| ①~⑦ | 측정 정의 | 결과(새 독립 세션) |")
    L.append("|---|---|---|")
    L.append("| ① 적극 매수·매도 체결대금 | `ab=BID` 체결대금 − `ab=ASK` 체결대금 ÷ 합 (30·60·180초) | "
             f"60초 OFI 점추정 IC **{_f((next((x['ic_f60_point'] for x in fic if x['feature'] == 'ofi60'), None)), 4)}** "
             f"(n={next((x['n'] for x in fic if x['feature'] == 'ofi60'), None)}), 30초 "
             f"{_f((next((x['ic_f60_point'] for x in fic if x['feature'] == 'ofi30'), None)), 4)}, 180초 "
             f"{_f((next((x['ic_f60_point'] for x in fic if x['feature'] == 'ofi180'), None)), 4)} |")
    L.append("| ② 30s·1m·3m CVD | (매수−매도 체결대금) ÷ 15단 총깊이 ×100 | "
             f"cvd60 IC {_f((next((x['ic_f60_point'] for x in fic if x['feature'] == 'cvd60'), None)), 4)}, "
             f"cvd30 {_f((next((x['ic_f60_point'] for x in fic if x['feature'] == 'cvd30'), None)), 4)}, "
             f"cvd180 {_f((next((x['ic_f60_point'] for x in fic if x['feature'] == 'cvd180'), None)), 4)} |")
    L.append(f"| ③ 5단 vs 15단 불균형 | (bid−ask) 잔량비: 5단 / 15단 / 전체잔량 | imb5 IC **{_f((var.get('imb5') or {}).get('ic'), 4)}** · "
             f"imb15 **{_f((var.get('imb15') or {}).get('ic'), 4)}** · 전체잔량 **{_f((var.get('imb_full') or {}).get('ic'), 4)}** "
             f"(5단만 0을 배제 — 3-1 결론) |")
    L.append(f"| ④ 매도호가 감소·재충전 | 최우선호가 유지 구간의 가격별 잔량 변화 − 그 가격 체결량 | "
             f"관측 감소 {_f(a.get('observed_decrease'), 0)}원 = 체결설명 {_f(a.get('traded'), 0)}원 + "
             f"**미설명 {_f(a.get('unexplained'), 0)}원({_pct(a.get('unexplained_share'), 1)})** · 재충전 "
             f"{_f(a.get('replenish'), 0)}원 · 매수측 미설명 {_pct(bq.get('unexplained_share'), 1)} "
             f"(구간 {a.get('intervals')}개) |")
    L.append(f"| ⑤ 스프레드·호가충격·유동성 국면 | spr(bps)·1백만원 VWAP−최우선(bps)·5단 총깊이 | "
             f"스프레드 IC {_f((next((x['ic_f60_point'] for x in fic if x['feature'] == 'spr'), None)), 4)}, "
             f"호가충격 IC {_f((next((x['ic_f60_point'] for x in fic if x['feature'] == 'slip_bps'), None)), 4)}, "
             f"깊이 IC {_f((next((x['ic_f60_point'] for x in fic if x['feature'] == 'depth'), None)), 4)} · 구간별 신호/비용은 3-4 |")
    L.append(f"| ⑥ 5·15·30·60분 전 변화 | 중간가 변화(관측 창 내) + 30·60분은 운영 1분봉(읽기전용) 보조 | "
             f"ret60 IC {_f((next((x['ic_f60_point'] for x in fic if x['feature'] == 'ret60'), None)), 4)}, "
             f"ret300 {_f((next((x['ic_f60_point'] for x in fic if x['feature'] == 'ret300'), None)), 4)}, "
             f"ret900 {_f((next((x['ic_f60_point'] for x in fic if x['feature'] == 'ret900'), None)), 4)}, "
             f"ret1800 {_f((next((x['ic_f60_point'] for x in fic if x['feature'] == 'ret1800'), None)), 4)}, "
             f"ret3600 {_f((next((x['ic_f60_point'] for x in fic if x['feature'] == 'ret3600'), None)), 4)} "
             f"— 짧은 창에서 되돌림(−) 방향 |")
    L.append(f"| ⑦ 미관측 급등·관측 실패 | 운영 1분봉으로 세션 창 급등 전수 대조 | 급등 {len(un.get('ops_surges_5m3') or [])}건 중 "
             f"유니버스 밖 **{un.get('n_outside')}건**, 구독했으나 관측 실패 **{un.get('n_failed')}종목** |")
    L.append("")
    L.append("> ①·②·⑤·⑥의 IC는 **점추정**(재표집 CI 없음)이고, ③은 3장의 군집 부트스트랩 CI를 함께 본다. "
             "①은 60초 격자에서 체결이 3건 이상 있는 행만 유효하다.")
    L.append("")
    L.append("### 2-1. 급등 사건과 미시 관측률")
    L.append("")
    L.append(f"· 세션 내 5분 +3% **{evd.get('n_5m3')}건**, 15분 +5% **{evd.get('n_15m5')}건**, "
             f"사건 전 5분 호가·체결이 관측된 것 **{evd.get('n_micro_observed')}건**.")
    if not evd.get("events"):
        L.append("· **이 세션에는 급등 사건이 0건이다**(운영 1분봉으로 세션 창 전체를 대조해도 0건). "
                 "제55차 후속 70.6분에서 5분 +3% 5건(시간당 4.2건)이었으니 19.3분 기대는 1.4건 — 0건은 표본 변동 범위다. "
                 "따라서 **'급등 전 변화'에 대한 결론은 이 세션으로 낼 수 없다**(⑥⑦). ⑥의 30·60분 전 변화 열은 rows에 있지만 "
                 "급등 표본이 없어 급등 대조 분석은 불가하며, 그 빈도를 5일 수집의 첫 이유로 둔다.")
    for e in (evd.get("events") or [])[:15]:
        L.append(f" - {e['sym']} {e['event_kst'][11:16]} · {e['window_min']}분 {e['ret_pct']:+.2f}% · "
                 f"사건 전 5분 호가 {e['book_5m']}건·체결 {e['trade_5m']}건 · 미시관측 {'O' if e['micro_observed'] else 'X'}")
    L.append("")
    L.append("### 2-2. 관측 실패·유니버스 밖 (숨기지 않고 기록)")
    L.append("")
    L.append(f"· 유니버스 밖(WS 미구독) 급등 **{un.get('n_outside')}건**: "
             + (", ".join(f"{x['sym']} {x['event_kst'][11:16]} {x['ret_pct']:+.2f}%" for x in (un.get("outside_universe") or [])[:8]) or "없음"))
    L.append(f"· 구독했으나 관측 실패 종목 **{un.get('n_failed')}개**"
             + (": " + ", ".join((un.get("observed_failed_symbols") or [])[:12]) if un.get("n_failed") else ""))
    L.append(f"· 실패 정의: 스냅샷 20건 미만 또는 수신 구간 5분 미만. 정의에 걸린 종목의 데이터는 분석에서 빼지 않고 "
             f"행 생성 가능한 만큼만 사용한다(격자 {len(rows):,}행).")
    L.append("")
    L.append("## 3. P3 — 5단 호가불균형 독립 재검증 (55차 IC +0.057 [+0.030,+0.087], Q5−Q1 +0.031%p)")
    L.append("")
    L.append("| 대상 | n | IC | 분군집 95% CI | 2원 95% CI | FM 평균 IC (t) | AUC(60s>0) | 다변량 계수 %p (t) |")
    L.append("|---|---|---|---|---|---|---|---|")
    for k in ("imb5", "imb15", "imb_full", "imb5_qty", "imb15_qty"):
        d = var.get(k) or {}
        if not d.get("n"):
            continue
        L.append(f"| {k} | {d['n']:,} | **{_f(d.get('ic'), 4)}** | {d.get('ic_ci_min_cluster')} | "
                 f"{d.get('ic_ci_two_way')} | {_f(d.get('fm_mean_ic'), 4)} ({_f(d.get('fm_t'), 2)}) | "
                 f"{_f(d.get('auc_f60_pos'), 3)} | {_f(d.get('ols_imb5_coef_pctp'), 4)} ({_f(d.get('ols_imb5_t'), 2)}) |")
    L.append("")
    L.append("### 3-1. 5분위와 실제 거래비용(수수료 0.10% + 스프레드)")
    L.append("")
    L.append("| imb5 5분위 | n | 평균 imb5 | 다음 60초 수익 | 평균 스프레드 | 비용 | 차감 후 | 60초 수익>비용 비율 |")
    L.append("|---|---|---|---|---|---|---|---|")
    for b in (ic.get("quintiles") or []):
        if not b:
            continue
        L.append(f"| Q{b['q']} | {b['n']:,} | {b['mean_imb5']:+.2f} | {b['mean_f60_pct']:+.4f}% | "
                 f"{b['mean_spr_bps']:.2f}bps | {b['cost_pct']:.4f}% | **{b['net_pct']:+.4f}%** | {_pct(b['win_rate'], 1)} |")
    L.append("")
    L.append(f"→ Q5−Q1 **{_f(q.get('diff_pctp'), 4)}%p**, 평균비용 {_f(q.get('avg_cost_pct'), 4)}% → "
             f"순수익 **{_f(q.get('net_pctp'), 4)}%p**, 95% CI {q.get('diff_ci_min_cluster')}, "
             f"순수익 CI 하한 **{_f(q.get('net_ci_lower'), 4)}**, 신호/비용 비 **{_f(q.get('ratio_signal_to_cost'), 3)}**.")
    qq = ic.get("quintiles") or []
    if len(qq) == 5 and qq[0] and qq[4]:
        L.append(f"· Q5의 평균 스프레드가 Q1보다 넓다({qq[4]['mean_spr_bps']:.1f}bps vs {qq[0]['mean_spr_bps']:.1f}bps) — "
                 "불균형이 큰 순간은 호가가 한쪽으로 쏠려 반대쪽이 얇아진 상태라 비용도 같이 커진다. "
                 "그래서 비용차감 순수익은 Q1이 가장 덜 나쁘고 Q5가 가장 나쁘다.")
    L.append("")
    L.append("### 3-2. 스프레드 구간별 신호 vs 비용")
    L.append("")
    L.append("| 스프레드 구간(bps) | n | 평균 스프레드 | 신호(Q5−Q1) | 비용 | 순수익 |")
    L.append("|---|---|---|---|---|---|")
    for s in (ic.get("signal_vs_cost") or []):
        lo, hi = s["spread_band_bps"]
        L.append(f"| {lo}~{hi if hi is not None else '∞'} | {s['n']:,} | {s['mean_spr_bps']:.2f}bps | "
                 f"{s['signal_pctp']:+.4f}%p | {s['cost_pct']:.4f}% | **{s['net_pct']:+.4f}%** |")
    L.append("")
    L.append("### 3-3. 안정성 — 시간·종목·거래대금·깊이")
    L.append("")
    L.append("| 구분 | n | IC | 분군집 95% CI |")
    L.append("|---|---|---|---|")
    for lbl, key in (("전반부", "first_half"), ("후반부", "second_half")):
        d = st.get(key) or {}
        L.append(f"| {lbl} | {d.get('n', 0):,} | {_f(d.get('ic'), 4)} | {d.get('ic_ci_min_cluster')} |")
    for d in (st.get("5min_blocks") or []):
        ci = d.get("ic_ci_min_cluster")
        L.append(f"| 5분블록 {d.get('block')} | {d.get('n', 0):,} | {_f(d.get('ic'), 4)} | "
                 f"{'—(소표본: 부트스트랩 생략)' if (not ci or ci[0] is None) else ci} |")
    for name, lab in (("by_spread", "스프레드"), ("by_turnover24", "24h 거래대금"), ("by_depth", "5단 깊이")):
        for d in (st.get(name) or []):
            rng = d.get("edge_range") or [None, None]
            L.append(f"| {lab} Q{d.get('quartile')} ({rng[0]}~{rng[1]}) | {d.get('n', 0):,} | "
                     f"{_f(d.get('ic'), 4)} | {d.get('ic_ci_min_cluster')} |")
    L.append("")
    L.append("> 구간 경계의 `None`은 **하한 없음/상한 없음**(최소·최대 구간)이라는 뜻이다.")
    ps = st.get("per_symbol") or {}
    L.append("")
    L.append(f"· 종목별 IC({ps.get('n_symbols')}종목, 10행 이상): 평균 {_f(ps.get('mean_ic'), 4)}, 중앙값 "
             f"{_f(ps.get('median_ic'), 4)}, **양수 비율 {_pct(ps.get('share_positive'), 1)}**.")
    if ps.get("top"):
        L.append("· 상위: " + ", ".join(f"{x['sym'].replace('KRW-', '')} {x['ic']:+.3f}" for x in ps["top"][:6]))
        L.append("· 하위: " + ", ".join(f"{x['sym'].replace('KRW-', '')} {x['ic']:+.3f}" for x in ps["bottom"][:6]))
    L.append("")
    L.append("### 3-4. P3 판정 게이트")
    v = ic.get("verdict", {}) or {}
    L.append("")
    L.append("| 게이트 | 조건 | 이번 실측 | 판정 |")
    L.append("|---|---|---|---|")
    L.append(f"| G1 재현 | IC > 0 이고 95% CI 하한 > 0 | IC {_f(P.get('ic'), 4)}, 2원 CI {P.get('ic_ci_two_way')} | "
             f"{'PASS' if v.get('replicated_ic_significant') else 'FAIL'} |")
    L.append(f"| G2 비용 | Q5−Q1 순수익 95% CI 하한 > 0 | {_f(q.get('net_ci_lower'), 4)} | "
             f"{'PASS' if not v.get('net_ci_lower_le_0') else 'FAIL'} |")
    L.append(f"| 승격 | G1·G2 모두 PASS | — | **{'승격 가능' if v.get('promotable_to_trading') else '승격 불가'}** |")
    L.append("")
    L.append("## 4. P2 — 탐지와 매매의 분리 평가")
    L.append("")
    L.append(f"### 4-1. 탐지 (예측 시점·점화까지 시간·재현율·일 알림 수·오탐률)")
    L.append("")
    L.append(f"· 규칙: {det.get('rule')}")
    L.append(f"· 알림 구간(예측 시점): {det.get('first_alert_kst')} ~ {det.get('last_alert_kst')} — 알림은 매 60초 격자에서만 생성된다.")
    L.append(f"· 알림 **{det.get('n_alerts')}건** / 후보행 {det.get('n_candidate_rows'):,} → 분당 "
             f"{det.get('alerts_per_min')}건, **일 환산 {det.get('alerts_per_day_extrapolated')}건**"
             f"(종목당 시간당 {det.get('alerts_per_symbol_per_hour')}건). {det.get('extrapolation_note')}")
    L.append(f"· 평가가능 {det.get('n_evaluable')}건(세션 종료 15분 이내 알림 제외) · 15분 내 급등 정밀도 "
             f"**{_f(det.get('precision_within_15min'), 3)}** · 오탐률 **{_f(det.get('false_positive_rate'), 3)}** · "
             f"동일필터 무작위 기준선 {_f(det.get('base_rate_same_filter'), 3)} → lift {_f(det.get('lift_vs_base'), 2)}배"
             + (" — **사건이 0건이므로 이 값은 '급등이 없었다'는 뜻이며 탐지 실패율이 아니다**(아래 대체 목표 참조)."
                if not (p2.get("detection") or {}).get("n_alerts") or det.get("base_rate_same_filter") == 0 else ""))
    lt = det.get("lead_time_min", {}) or {}
    L.append(f"· 점화까지 시간(15분 내 사건까지): n={lt.get('n_hit')}, 중앙 {_f(lt.get('median'), 1)}분, "
             f"p25 {_f(lt.get('p25'), 1)}분 · 값 {lt.get('values')}")
    rc = det.get("recall_events", {}) or {}
    L.append(f"· 재현율: 세션 사건 {rc.get('n_events')}건 중 사건 전 30분 내 알림 "
             f"**{rc.get('n_with_alert_30m')}건({_f(rc.get('recall'), 3)})**, 미시관측 사건만 보면 "
             f"{rc.get('n_with_alert_30m_micro')}/{rc.get('n_events_micro_observed')}({_f(rc.get('recall_micro_only'), 3)})")
    L.append(f"· 알림 점수(imb5)의 사건 적중 AUC **{_f(det.get('auc_alert_score'), 3)}** "
             f"(0.5 = 알림 안에서도 구분력 없음)")
    L.append(f"· **1차 목표 한계**: {det.get('primary_target_note')}")
    L.append("")
    L.append("**대체 목표(15분 전방 중간가)** — 급등이 없는 세션에서도 탐지 품질을 재기 위한 것")
    L.append("")
    L.append("| 목표 | 알림 n | 적중 | 정밀도 | 오탐률 | 동일필터 기준선 | lift | 알림 15분 평균 | 기준선 15분 평균 |")
    L.append("|---|---|---|---|---|---|---|---|---|")
    for t in (det.get("secondary_targets") or []):
        L.append(f"| {t.get('target')} | {t.get('alerts_n')} | {t.get('alerts_hit')} | "
                 f"{_f(t.get('precision'), 3)} | {_pct(t.get('false_positive_rate'), 1)} | "
                 f"{_f(t.get('base_rate'), 3)}(n={t.get('base_n')}) | {_f(t.get('lift'), 2)}배 | "
                 f"{_f(t.get('mean_fwd_15m_alert_pct'), 3)}% | {_f(t.get('mean_fwd_15m_base_pct'), 3)}% |")
    L.append("")
    L.append("> 알림은 그 자체로 기준선보다 15분 수익이 높은 방향이지만(lift 1.3~2.0배), **절대 수익이 "
             "+0.16%로 스프레드(알림 시점 평균 27.7bps)+수수료 0.10%를 넘지 못한다**. 표본 11건이라 구분력 주장도 하지 않는다.")
    L.append("")
    L.append("### 4-2. 매매 (실제 관측 호가·체결로 진입·청산)")
    L.append("")
    L.append("| 진입·청산 | 시도 | 체결 | 체결률 | **체결당 평균 순수익** | **시도당 기대순수익** | gross 평균 | gross<0 비중 | 승률 | 종목군집 CI |")
    L.append("|---|---|---|---|---|---|---|---|---|---|")
    for k in ("MKT_60", "MKT_180", "MKT_300", "LIM_BID_180", "LIM_BID-0.2%_180",
              "LIM_BID-0.5%_180", "PULLBACK_180"):
        d = trd.get(k, {}) or {}
        L.append(f"| {k} | {d.get('attempts', 0):,} | {d.get('filled', 0):,} | {_pct(d.get('fill_rate'), 1)} | "
                 f"**{_f(d.get('mean_net_pct'), 3)}%** | **{_f(d.get('expected_net_per_attempt_pct'), 3)}%** | "
                 f"{_f(d.get('mean_gross_pct'), 3)}% | {_pct(d.get('gross_negative_share'), 1)} | "
                 f"{_pct(d.get('win_rate_net'), 1)} | {d.get('net_ci_symbol_cluster') or d.get('net_ci_normal')} |")
    L.append("")
    L.append(f"· 지정가 대기열 L0: 체결률 {_pct(L0.get('fill_rate'), 1)}, 부분체결 비중 "
             f"{_pct(L0.get('partial_fill_share'), 1)}, 평균 체결비율 {_f(L0.get('mean_fill_fraction'), 3)}, "
             f"미체결 비중 {_pct(L0.get('zero_fill_share'), 1)}. "
             f"눌림 진입 트리거율 {_pct(PB.get('trigger_rate'), 1)}, 평균 대기 {_f(PB.get('wait_sec_median'), 1)}초.")
    L.append(f"· 시장가 3분 gross 평균 **{_f(tm.get('market_gross_mean_pct_M180'), 3)}%**, gross<0 비중 "
             f"{_pct(tm.get('market_gross_negative_share_M180'), 1)} — 수수료 차감 **전**에 이미 음수인 비중이 이만큼이다. "
             f"알림 시점 평균 스프레드 {_f(tm.get('mean_spread_bps_at_alert'), 1)}bps.")
    L.append("")
    L.append("### 4-3. 탐지 × 매매 교차")
    L.append("")
    L.append("| 변형 | 급등 적중 알림 평균 순수익 | 미적중 알림 평균 순수익 | n(적중/미적중) |")
    L.append("|---|---|---|---|")
    for k, d in (p2.get("detection_vs_trading") or {}).items():
        L.append(f"| {k} | {_f(d.get('hit_mean_net'), 4)}% | {_f(d.get('miss_mean_net'), 4)}% | "
                 f"{d.get('n_hit')}/{d.get('n_miss')} |")
    if not any((d.get("n_hit") or 0) > 0 for d in (p2.get("detection_vs_trading") or {}).values()):
        L.append("")
        L.append("> 이 세션에 급등 사건이 0건이라 **적중/미적중 교차는 산출되지 않는다**(적중 0). "
                 "알림의 15분 전방 수익은 4-1 대체 목표 표에 있고, 그 기준선 대비 초과분이 이 세션에서 확인된 유일한 탐지 우위다.")
    L.append("")
    L.append("### 4-4. P2 판정")
    L.append("")
    pv = p2.get("verdict", {}) or {}
    L.append(f"· **탐지**: 알림 {det.get('n_alerts')}건(후보 {det.get('n_candidate_rows'):,}행의 상위 5%) · 일 환산 "
             f"{det.get('alerts_per_day_extrapolated')}건은 장중 19분 선형 환산(상·하한 아님). 급등 0건이라 1차 정밀도는 "
             f"측정 불가, 대체 목표 lift 1.3~2.0배 — 방향은 있으나 절대 수익이 비용 미달."
             f"{' ' if not pv.get('any_variant_positive_ci') else ''}")
    L.append(f"· **매매**: 시장가 gross 평균 음수 여부 = **{pv.get('market_gross_negative')}** → "
             f"{'수수료·비용 축소만으로는 수익화 불가(가격 충격·스프레드가 이미 손실)' if pv.get('cost_reduction_cannot_fix') else 'gross 양수 구간 존재 — 비용 구조에 따라 검토 여지'}.")
    L.append(f"· **체결당 평균 vs 시도당 기대**: 지정가형은 체결된 건만 보면 나아 보일 수 있으나 "
             f"미체결(0)을 포함한 시도당 기대는 {_f(L0.get('expected_net_per_attempt_pct'), 3)}%로 보고한다. "
             f"체결률이 낮을수록 두 값의 격차가 커진다.")
    L.append(f"· 승격: **없음**{' (어느 변형도 순수익 CI 하한 > 0 아님)' if not pv.get('any_variant_positive_ci') else ''}.")
    L.append("")
    L.append("## 5. 장기 수집 설계 — 5일 복제 · 14일 미래검증 · 디스크")
    L.append("")
    L.append("| 항목 | 실측/설계 |")
    L.append("|---|---|")
    L.append(f"| 초당 원문 | {m.get('bytes_per_sec'):,} B/s ({m.get('kb_per_sec')}KB/s) · 호가 {m.get('orderbook_msg_per_sec')}건/s · 체결 {m.get('trade_msg_per_sec')}건/s |")
    L.append(f"| 호가 1건 평균 | {m.get('bytes_per_book_msg')} B (15단 사다리 5단 원문 + 15단 합계) |")
    L.append(f"| 하루 원문 | **{m.get('gb_per_day_raw')}GB** (메시지 {sm.get('book_msgs_per_day'):,}호가·{sm.get('trade_msgs_per_day'):,}체결) |")
    L.append(f"| 하루 gzip | **{m.get('gb_per_day_gzip')}GB** (측정 압축비 {m.get('gzip_ratio_measured')}, 표본 {m.get('gzip_sample_file')}) |")
    L.append(f"| 5일 (복제) | 원문 {cap.get('disk_5day_raw_gb')}GB / gzip **{cap.get('disk_5day_gzip_gb')}GB** |")
    L.append(f"| 14일 (미래검증) | 원문 {cap.get('disk_14day_raw_gb')}GB / gzip **{cap.get('disk_14day_gzip_gb')}GB** |")
    L.append(f"| 작업공간 | research 현재 사용 **{cap.get('research_used_gb')}GB** → 14일 gzip {cap.get('disk_14day_gzip_gb')}GB는 그 {cap.get('headroom_14day_vs_research_x')}배 규모 |")
    L.append("")
    L.append(f"> {cap.get('disk_free_note')}")
    L.append("")
    dsn = pl.get("design", {}) or {}
    L.append(f"· 소켓: {dsn.get('sockets')}")
    L.append(f"· 로테이션: {dsn.get('rotation')}")
    L.append(f"· 재연결: {dsn.get('reconnect')}")
    L.append(f"· 재시작: {dsn.get('restart')}")
    L.append(f"· 유니버스 갱신: {dsn.get('universe_refresh')}")
    L.append(f"· 갭 회계: {dsn.get('gap_accounting')}")
    L.append(f"· 비용: {dsn.get('zero_ai_cost')} · {dsn.get('not_registered')}")
    L.append("")
    vp = pl.get("validation_plan", {}) or {}
    L.append("**검증 단계**")
    L.append("")
    L.append(f"1. {vp.get('step1_5day_replication')}")
    L.append(f"2. {vp.get('step2_14day_future')}")
    L.append(f"3. {vp.get('step3_cost_gate')}")
    L.append(f"4. {vp.get('step4_no_go')}")
    L.append("")
    L.append("## 6. 경계·한계")
    L.append("")
    L.append(f"· 보호 파일 sha256 **{bd.get('n_match')}/{bd.get('n_files')} 일치**"
             + ("" if bd.get("all_match") else " — **불일치 있음**")
             + f", 운영 `http_429_total` {bd.get('http_429_base')} → {bd.get('http_429_now')} (Δ {bd.get('http_429_delta')}), "
             f"REST 캔들 호출 0건, 자동 주문·예약 등록 0건.")
    L.append(f"· 표본 한계: 벽시계 {tot / 60:.1f}분·단일 시간대 표본이다. P3의 CI는 그 세션 안에서의 불확실성만 말하며, "
             f"시간대를 넘는 일반화는 5일 복제 전에는 주장하지 않는다.")
    L.append(f"· 생존·선택 편향: 유니버스는 조회 시점 24시간 거래대금 상위 활성 KRW 전체(300종목)로, 사후 선택이 아니다. "
             f"다만 관측 실패 {un.get('n_failed')}종목·유니버스 밖 급등 {un.get('n_outside')}건은 분석에서 복원되지 않는다.")
    L.append("· '미설명 감소'는 취소로 단정하지 않는다(④). 체결 데이터와 호가 스냅샷의 시각 차이도 섞여 있다.")
    L.append("· 테스트 PASS는 수익성 근거가 아니다. 승격·자동활성·주문은 이 과제에서 0건이다.")
    L.append("")
    if ver:
        L.append("## 7. 회귀검증")
        L.append("")
        L.append(f"`research/verify_p56_track_b.py` → `research/test_results/verify_p56_track_b_20261122.json` : "
                 f"**{ver.get('pass_', '?')}/{ver.get('total', '?')} PASS**"
                 f"{'' if ver.get('passed') else ' — **실패 항목 있음**'}")
        L.append("")
        for c in (ver.get("checks") or []):
            L.append(f"· [{'PASS' if c.get('pass') else 'FAIL'}] {c.get('name')} — {c.get('detail')}")
        L.append("")
    L.append("## 8. 다음 단계(제안)")
    L.append("")
    L.append("1. 5일 연속 수집을 **예약 액션으로 등록할지**는 정욱님 승인 사항이다(현재 미등록). 0원 파이썬 수집이므로 AI 호출 없이 돌 수 있다.")
    L.append("2. 5일 복제에서 imb5 부호가 유지되면 규칙을 고정하고 14일 전진으로 넘긴다. 비용 게이트(순수익 CI 하한 > 0)를 통과하지 못하면 승격하지 않는다.")
    L.append("3. 개선 여지는 **비용 쪽**이 아니라 **신호 크기**다: 신호/비용 비가 "
             f"{_f(q.get('ratio_signal_to_cost'), 3)} 수준이므로, 보유시간을 늘리거나(비용 1회로 여러 분 노출) 스프레드가 좁은 종목·시간대로 한정하는 방향만 남는다.")
    L.append("")
    md = "\n".join(L)
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    REPORT.write_text(md, encoding="utf-8")
    script_sha = sha256_file(Path(__file__))
    report_sha = sha256_file(REPORT)
    summary = {
        "task": "gpt_56th_track_b_orderflow",
        "generated_kst": now_kst(),
        "version": "p56-trackB/1.0.0",
        "code": "research/p56_track_b_orderflow.py",
        "report": str(REPORT.relative_to(WS)),
        "data_dir": str(OUT.relative_to(WS)),
        "session": {"start_kst": bm.get("session_start_kst"), "end_kst": bm.get("session_end_kst"),
                    "wall_sec_total": round(tot, 1), "segments": len(runs),
                    "symbols": m.get("symbols"), "symbols_observed": cov.get("n_observed"),
                    "book_msgs": m.get("n_book"), "trade_msgs": m.get("n_trade"),
                    "candle_msgs": m.get("n_candle"), "kb_per_sec": m.get("kb_per_sec"),
                    "rows_30s": len(rows), "rows_60s": len(rows60),
                    "separation_note": "제55차 후속(10:33~11:11)과 겹치지 않는 새 시간대"},
        "p1": {"feature_ic_point": fic, "events": {"n_5m3": evd.get("n_5m3"), "n_15m5": evd.get("n_15m5"),
                                                   "n_micro_observed": evd.get("n_micro_observed")},
               "coverage": {"n_symbols": cov.get("n_symbols"), "n_observed": cov.get("n_observed"),
                            "n_failed": un.get("n_failed"), "n_outside_universe_surges": un.get("n_outside")},
               "depletion": {"ask_unexplained_share": a.get("unexplained_share"),
                             "bid_unexplained_share": bq.get("unexplained_share"),
                             "note": "취소로 단정하지 않음"}},
        "p3": {"primary": P, "q5_minus_q1": q, "depth_variants": var,
               "stability_summary": {"first_half_ic": (st.get("first_half") or {}).get("ic"),
                                     "second_half_ic": (st.get("second_half") or {}).get("ic"),
                                     "per_symbol": {k: ps.get(k) for k in ("n_symbols", "mean_ic", "median_ic", "share_positive")}},
               "signal_vs_cost": ic.get("signal_vs_cost"), "verdict": v},
        "p2": {"detection": {k: det.get(k) for k in ("rule", "n_alerts", "alerts_per_day_extrapolated",
                                                     "precision_within_15min", "false_positive_rate",
                                                     "base_rate_same_filter", "lift_vs_base",
                                                     "n_evaluable", "auc_alert_score")},
               "detection_detail": {k: det.get(k) for k in ("lead_time_min", "recall_events",
                                                             "secondary_targets", "primary_target_note",
                                                             "alerts_per_symbol_per_hour")},
               "trading": trd, "timing": tm, "detection_vs_trading": p2.get("detection_vs_trading"),
               "verdict": pv},
        "plan": {"measured": m, "capacity": cap, "design": dsn, "validation_plan": vp,
                 "storage_math": sm},
        "boundary": {k: bd.get(k) for k in ("n_files", "n_match", "all_match", "http_429_base",
                                            "http_429_now", "http_429_delta")},
        "verify": ({k: ver.get(k) for k in ("pass_", "total", "passed")} | {"path": str(TEST_JSON.relative_to(WS))}) if ver else None,
        "hashes": {"script_sha256": script_sha, "report_sha256": report_sha},
        "promotions": 0, "auto_enabled": False, "orders_placed": 0,
    }
    jsave(SUMMARY, summary)
    print(json.dumps({"report": str(REPORT), "summary": str(SUMMARY), "md_bytes": len(md.encode()),
                      "ic": P.get("ic"), "net_ci_lower": q.get("net_ci_lower"),
                      "M300_mean_net": M300.get("mean_net_pct"),
                      "L0_expected": L0.get("expected_net_per_attempt_pct")}, ensure_ascii=False))

    if not skip_tg:
        try:
            sys.path.insert(0, str(RES))
            import telegram_reporter as T  # noqa: E402
            msg = "\n".join([
                "<b>[변경적용 · 56차 트랙B(수급재검증·진입분리)]</b>",
                f"· 새 독립 세션 300종목 15단 사다리 <b>{tot / 60:.1f}분</b> 실측(제55차와 다른 시간대) · "
                f"호가 {m.get('n_book'):,}·체결 {m.get('n_trade'):,}건 · REST 0·429 Δ{bd.get('http_429_delta')}",
                f"· <b>P3 5단 불균형</b>: IC <b>{_f(P.get('ic'), 4)}</b> (2원 CI {P.get('ic_ci_two_way')}, "
                f"FM t {_f(P.get('fm_t'), 2)}) · Q5−Q1 {_f(q.get('diff_pctp'), 4)}%p 대 비용 "
                f"{_f(q.get('avg_cost_pct'), 4)}% → 순수익 {_f(q.get('net_pctp'), 4)}%p · "
                f"<b>CI 하한 {_f(q.get('net_ci_lower'), 4)} → 매매 승격 불가</b>",
                f"· <b>P1</b>: 관측 {cov.get('n_observed')}/{cov.get('n_symbols')}종목 · 급등 {evd.get('n_5m3')}건(미시관측 "
                f"{evd.get('n_micro_observed')}) · 매도호가 미설명 감소 {_pct(a.get('unexplained_share'), 1)}"
                "(취소로 단정 안 함)",
                f"· <b>P2 탐지</b>: 알림 {det.get('n_alerts')}건(일 환산 {det.get('alerts_per_day_extrapolated')}) · "
                f"급등 0건이라 15분 대체목표 정밀도 {_f((det.get('secondary_targets') or [{}])[0].get('precision'), 3)}"
                f"(기준선 {_f((det.get('secondary_targets') or [{}])[0].get('base_rate'), 3)}, lift "
                f"{_f((det.get('secondary_targets') or [{}])[0].get('lift'), 2)}배) · 절대 수익은 비용 미달",
                f"· <b>P2 매매</b>: 시장가 3분 체결당 <b>{_f(M300.get('mean_net_pct'), 3)}%</b>·시도당 "
                f"<b>{_f(M300.get('expected_net_per_attempt_pct'), 3)}%</b> · gross "
                f"{_f(M300.get('mean_gross_pct'), 3)}% → <b>gross 음수라 비용축소로 해결 불가</b>",
                f"· <b>장기 설계</b>: {m.get('gb_per_day_raw')}GB/일 원문 → gzip {m.get('gb_per_day_gzip')}GB/일 · "
                f"14일 {cap.get('disk_14day_gzip_gb')}GB(research 현재 {cap.get('research_used_gb')}GB) · 예약 등록은 승인 필요",
                f"· 회귀검증 <b>{ver.get('pass_', '?')}/{ver.get('total', '?')} PASS</b> · 운영 수집기·동결·예산·D70c·실거래 무변경 · "
                "승격 0건",
                "",
                "보고서 research/reports/gpt_56th_track_b_20261122.md",
                "백데이터 research/evaluation_summaries/gpt_56th_track_b_20261122.json",
            ])
            tg = T.Telegram()
            ok = tg.send(msg)
            jsave(OUT / "telegram.json", {"sent": bool(ok), "ready": tg.ready,
                                          "reason": getattr(tg, "reason", None),
                                          "at": now_kst(), "text": msg})
            print(json.dumps({"telegram_sent": bool(ok), "reason": getattr(tg, "reason", None)},
                             ensure_ascii=False))
        except Exception as e:  # noqa: BLE001
            jsave(OUT / "telegram.json", {"sent": False, "error": str(e)[:300], "at": now_kst()})
            print(json.dumps({"telegram_sent": False, "error": str(e)[:200]}, ensure_ascii=False))


# ════════════════════════════════════════════════════════════ main
def main(argv=None):
    ap = argparse.ArgumentParser(description="GPT 56차 트랙B — 300종목 수급 실측·5단 재검증·탐지/매매 분리")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("boundary")
    p.set_defaults(fn=cmd_boundary)
    p = sub.add_parser("capture")
    p.add_argument("--seconds", type=float, default=285.0)
    p.add_argument("--tag", default="R1")
    p.add_argument("--levels", type=int, default=15)
    p.set_defaults(fn=cmd_capture)
    p = sub.add_parser("build")
    p.set_defaults(fn=cmd_build)
    p = sub.add_parser("p3")
    p.set_defaults(fn=cmd_p3)
    p = sub.add_parser("p2")
    p.set_defaults(fn=cmd_p2)
    p = sub.add_parser("plan")
    p.set_defaults(fn=cmd_plan)
    p = sub.add_parser("report")
    p.add_argument("--no-telegram", action="store_true")
    p.set_defaults(fn=cmd_report)
    a = ap.parse_args(argv)
    a.fn(a)


if __name__ == "__main__":
    main()
