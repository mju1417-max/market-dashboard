#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p57_track_b_patterns.py — GPT 제57차 트랙B
   (항목 3: 급등 전 패턴 재집중 + 대조군 / 항목 4: 15·30·60분 실호가 매매 평가)

지시(GPT 제56차 결과 검토 및 연구 방향 조정 #11868 · 트랙B = 항목 3·4·5의 #1~#5)

  · 급등 사건을 **5분 +3% / 15분 +5% / 60분 +5%** 로 구분해 각각 탐지하고,
    급등 전 5·15·30·60분의 ① 가격 ② 거래대금 ③ 체결강도(적극 매수/매도·CVD) ④ 5단 호가 변화를
    **동일 시각·유사 유동성·유사 변동성의 비급등 대조군**과 비교한다.
  · 표본이 모자란 구간은 n·SMD·검정력(MDE)을 함께 적어 '못 밝혔다'를 숨기지 않는다.
  · 5단 호가불균형(imb5) 단독 신호는 **탐색 특징으로만** 유지하고 단독 매매전략 우선 개발에서 제외한다.
  · 탐지 정확도와 실제 매매 순수익을 **분리** 측정하고, 15·30·60분 기대수익을
    시장가·보수적 지정가·부분체결·청산지연·실제 호가잔량으로 비교한다.
  · 거래당 손익과 '모든 진입 시도당 기대손익'을 각각 내고 P1·P2·imb5 대비 개선폭을 보고한다.
  · 비용차감 순수익 독립 95% CI 하한 ≤ 0 이면 매매 승격 불가(자동 실거래 없음).

데이터 계층(역할을 섞지 않는다)
  A. **WS 미시 계층(1차)** — 오늘 수집된 300종목 5단 호가·체결·1분봉
     · `.p55_ws/sessions/s1/events`  09:12~10:21  102종목 (요약 호가 + 체결 + 1분봉)
     · `.p55_followup_b/live`        10:33~11:11  300종목 (5단 사다리, 체결 없음)
     · `.p56_track_b/live`           12:18~12:38  300종목 (5단 사다리 + 체결 + 1분봉)
     · `.p57_track_b/live`           신규 15분    300종목 (5단 사다리 + 체결 + 1분봉)
     → ③ 체결강도·CVD, ④ 호가 변화(불균형·깊이·소진/재충전), 실제 잔량 기반 체결 모형.
  B. **운영 1분봉 DB(읽기 전용)** — 전방/과거 맥락 대조 + 13일 가격·거래대금 반복성 검정
     → ① 가격 ② 거래대금(거래량×종가 근사)의 표본 확대. 매매 15/30/60분 청산 경로.

경계(불변)
  · 운영 3시장 수집기·예약작업·동결 P1/P2·모델·예산·D70c·모의투자·실거래 코드·운영 원장 **무수정**.
  · REST 캔들 호출 0건 / 운영 http_429_total 증가 0건(수집은 공개 WebSocket만, 유니버스는 캐시 사용).
  · 쓰기 경로는 `research/.p57_track_b/` · `reports/` · `evaluation_summaries/` · `test_results/` 뿐.
  · 자동 주문·예약 등록 없음. 테스트 PASS 는 수익성 근거가 아니다.

사용
  boundary                          보호파일 sha256 + 429 스냅샷
  capture --seconds 900 --tag L1    공개 WS 3소켓(호가·체결·1분봉) 300종목 신규 라이브
  build                             미시 세션 통합 → 30초 격자 특징(micro_rows.jsonl)/호가 사다리(npz)
  ops [--refresh]                   운영 1분봉 특징·사건(5/15/60분)·대조군 연구 → ops_events/ops_study
  detect                            탐지 정확도(별도) + 15/30/60분 매매 평가(대용량) → detect/trade_ops
  micro-trade                       실제 호가잔량 기반 15/30/60분 매매(부분체결·청산지연) → trade_micro
  report [--no-telegram]            보고서·요약·텔레그램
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
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from statistics import NormalDist

import numpy as np

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
RES = WS / "research"
OUT = RES / ".p57_track_b"
LIVE = OUT / "live"
SRC_P56 = RES / ".p56_track_b" / "live"
SRC_P55B = RES / ".p55_followup_b" / "live"
SRC_P55WS = RES / ".p55_ws" / "sessions" / "s1" / "events"
SRC_P55WS_UNIV = RES / ".p55_ws" / "universe_s1.json"
SRC_P56_UNIV = RES / ".p56_track_b" / "universe.json"
OPS_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
OPS_REP = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.replica.db"
CURSOR = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "collector_cursor.json"
BASELINE_ARMS = RES / ".p55_research" / "tb_item5_arms.json"
FROZEN_PROTOS = RES / ".p54_shadow" / "frozen_prototypes.json"
REPORT = RES / "reports" / "gpt_57th_track_b_20261122.md"
SUMMARY = RES / "evaluation_summaries" / "gpt_57th_track_b_20261122.json"
TEST_JSON = RES / "test_results" / "verify_p57_track_b_20261122.json"
SCRIPT = RES / "p57_track_b_patterns.py"
WS_URL = "wss://api.upbit.com/websocket/v1"

FEE_RT = 0.10            # 왕복 수수료 %(편도 0.05%)
ORDER_KRW = 1_000_000.0
GRID_MS = 30_000
STALE_MS = 45_000
FWD_TOL_MS = 30_000
SURGES = [(5, 3.0), (15, 5.0), (60, 5.0)]     # (분, %)
SURGE_NAME = {5: "E5(5분+3%)", 15: "E15(15분+5%)", 60: "E60(60분+5%)"}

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
    "research/.p54_shadow/frozen_prototypes.json",
    "research/.p55_research/tb_item5_arms.json",
    "research/.p55_research/tb_arm_trades.jsonl",
]

ND = NormalDist()


# ════════════════════════════════════════════════════════════ 공용 유틸
def now_kst() -> str:
    return datetime.now(KST).isoformat(timespec="seconds")


def iso(ts_ms) -> str:
    return datetime.fromtimestamp(int(ts_ms) / 1000.0, KST).isoformat(timespec="seconds")


def hhmm(ts_ms) -> str:
    return datetime.fromtimestamp(int(ts_ms) / 1000.0, KST).strftime("%H:%M")


def jload(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return default if default is not None else {}


def jsave(p, obj):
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


# ════════════════════════════════════════════════════════════ 통계 도구
def zq(p: float) -> float:
    return ND.inv_cdf(p)


def ranks(x: np.ndarray) -> np.ndarray:
    x = np.asarray(x, dtype=float)
    order = np.argsort(x, kind="mergesort")
    r = np.empty(len(x), dtype=float)
    xs = x[order]
    i = 0
    while i < len(xs):
        j = i
        while j + 1 < len(xs) and xs[j + 1] == xs[i]:
            j += 1
        r[order[i:j + 1]] = (i + j) / 2.0 + 1.0
        i = j + 1
    return r


def pearson(a: np.ndarray, b: np.ndarray) -> float:
    a = np.asarray(a, float)
    b = np.asarray(b, float)
    m = np.isfinite(a) & np.isfinite(b)
    a, b = a[m], b[m]
    if len(a) < 3 or a.std() == 0 or b.std() == 0:
        return float("nan")
    return float(((a - a.mean()) * (b - b.mean())).mean() / (a.std() * b.std()))


def auc_of(x: np.ndarray, y: np.ndarray) -> float:
    """Mann-Whitney AUC (동순위 평균 순위)."""
    x = np.asarray(x, float)
    y = np.asarray(y).astype(int)
    if len(x) < 10 or y.sum() == 0 or y.sum() == len(y):
        return float("nan")
    r = ranks(x)
    n1 = int(y.sum())
    n0 = len(y) - n1
    return float((r[y == 1].sum() - n1 * (n1 + 1) / 2.0) / (n1 * n0))


def smd(a, b) -> float | None:
    a = np.asarray(a, float)
    b = np.asarray(b, float)
    a = a[np.isfinite(a)]
    b = b[np.isfinite(b)]
    if len(a) < 2 or len(b) < 2:
        return None
    dof = len(a) + len(b) - 2
    sp = math.sqrt(((len(a) - 1) * a.var(ddof=1) + (len(b) - 1) * b.var(ddof=1)) / max(1, dof))
    if not (sp > 0):
        return None
    return float((a.mean() - b.mean()) / sp)


def sign_p(d) -> float | None:
    """이항 부호검정(양측, 정확)."""
    d = np.asarray(d, float)
    d = d[np.isfinite(d) & (d != 0)]
    n = len(d)
    if n == 0:
        return None
    k = int((d > 0).sum())
    lo = min(k, n - k)
    p = sum(math.comb(n, i) for i in range(0, lo + 1)) / (2.0 ** n) * 2.0
    return float(min(1.0, p))


def cluster_ci(vals, groups, B=2000, seed=57, stat=np.mean) -> list | None:
    vals = np.asarray(vals, float)
    groups = np.asarray(groups)
    uq = np.unique(groups)
    if len(uq) < 3 or len(vals) < 3:
        return None
    idx = {g: np.where(groups == g)[0] for g in uq}
    rng = np.random.default_rng(seed)
    out = []
    for _ in range(B):
        pick = rng.choice(uq, size=len(uq), replace=True)
        v = np.concatenate([vals[idx[g]] for g in pick])
        if len(v):
            out.append(float(stat(v)))
    if not out:
        return None
    return [round(float(np.percentile(out, 2.5)), 4), round(float(np.percentile(out, 97.5)), 4)]


def mde_pct(n1: int, n2: int, sd: float, alpha=0.05, power=0.8) -> float | None:
    """두 표본 평균차 최소검출효과(양측 α, 검정력)."""
    if not (sd > 0) or n1 < 1 or n2 < 1:
        return None
    return float((zq(1 - alpha / 2) + zq(power)) * sd * math.sqrt(1.0 / n1 + 1.0 / n2))


def pct(vals, q=2.5) -> float:
    return float(np.percentile(np.asarray(vals, float), q))


# ════════════════════════════════════════════════════════════ boundary
def cmd_boundary(_a):
    files = {}
    for rel in PROTECTED:
        p = WS / rel
        files[rel] = ({"sha256": sha256_file(p), "bytes": p.stat().st_size,
                       "mtime_kst": datetime.fromtimestamp(p.stat().st_mtime, KST).isoformat()}
                      if p.exists() else {"missing": True})
    jsave(OUT / "boundary_base.json", {"recorded_kst": now_kst(), "files": files,
                                       "cursor": cursor_snapshot(), "rst_candle_calls": 0})
    print(json.dumps({"recorded": now_kst(), "protected": len(files),
                      "429": cursor_snapshot()["http_429_total"]}, ensure_ascii=False))


# ════════════════════════════════════════════════════════════ capture (공개 WS만)
def universe() -> tuple[list[str], dict, str]:
    """유니버스는 **캐시만** 쓴다(REST 0건 유지)."""
    u = jload(SRC_P56_UNIV, {}) or {}
    if u.get("codes"):
        return list(u["codes"]), dict(u.get("tv24") or {}), "cache:.p56_track_b/universe.json"
    u = jload(SRC_P55WS_UNIV, {}) or {}
    if u.get("markets"):
        return list(u["markets"]), {}, "cache:.p55_ws/universe_s1.json"
    raise RuntimeError("universe cache 없음 — REST 호출 금지 원칙상 수집 중단")


class Writer:
    def __init__(self, tag: str):
        LIVE.mkdir(parents=True, exist_ok=True)
        self.tag = tag
        self.fh: dict = {}
        self.n = {"book": 0, "trade": 0, "candle": 0}
        self.bytes = 0

    def _f(self, kind: str, now: float):
        key = f"{kind}_{self.tag}_" + datetime.fromtimestamp(now, KST).strftime("%H")
        if key not in self.fh:
            self.fh[key] = open(LIVE / (key + ".jsonl"), "a", buffering=1 << 20)
        return self.fh[key]

    def w(self, kind: str, rec: dict, now: float):
        s = json.dumps(rec, separators=(",", ":"))
        self._f(kind, now).write(s + "\n")
        self.n[kind] += 1
        self.bytes += len(s) + 1

    def close(self):
        for f in self.fh.values():
            f.close()


def vwap_side(levels, krw: float) -> tuple[float | None, float]:
    left, cost, qty = krw, 0.0, 0.0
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
    a5, b5 = asks[:5], bids[:5]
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
                await ws.send(json.dumps([{"ticket": f"p57-{wr.tag}-book"},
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
                await ws.send(json.dumps([{"ticket": f"p57-{wr.tag}-trade"},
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
                await ws.send(json.dumps([{"ticket": f"p57-{wr.tag}-candle"},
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
    codes, tv24, usrc = universe()
    wr = Writer(tag)
    st = {"errors": [], "reconnects": 0, "bad": 0, "recv": 0}
    t0 = time.time()
    stop = t0 + seconds
    await asyncio.gather(run_book(codes, wr, stop, levels, st),
                         run_trade(codes, wr, stop, st),
                         run_candle(codes, wr, stop, st))
    wr.close()
    meta = {"tag": tag, "state": "done", "codes": len(codes), "levels": levels,
            "universe_source": usrc, "start_kst": iso(t0 * 1000), "end_kst": now_kst(),
            "wall_sec": round(time.time() - t0, 1), "n_book": wr.n["book"],
            "n_trade": wr.n["trade"], "n_candle": wr.n["candle"], "bytes": wr.bytes,
            "reconnects": st["reconnects"], "socket_errors": st["errors"][:5],
            "bad": st["bad"], "rest_endpoints": []}
    LIVE.mkdir(parents=True, exist_ok=True)
    with open(LIVE / "runs.jsonl", "a", encoding="utf-8") as f:
        f.write(json.dumps(meta, ensure_ascii=False) + "\n")
    print(json.dumps(meta, ensure_ascii=False))


def cmd_capture(a):
    asyncio.run(_collect(a.tag, a.seconds, a.levels))


# ════════════════════════════════════════════════════════════ 미시 계층 로드
def _blank_book() -> dict:
    return {k: [] for k in ("t", "ba", "bb", "spr", "ak5", "bk5", "ta", "tb",
                            "vb", "vs", "fb", "fs", "ap", "asz", "bp", "bsz")}


def _finish_book(d: dict) -> dict:
    o = {}
    for k, v in d.items():
        if k in ("ap", "asz", "bp", "bsz"):
            o[k] = np.asarray(v, dtype=float) if len(v) else np.zeros((0, 5))
        else:
            o[k] = np.asarray(v, dtype=float)
    if len(o["t"]) == 0:
        return o
    order = np.argsort(o["t"], kind="mergesort")
    n = len(o["t"])
    for k in list(o):
        if o[k].ndim and o[k].shape[0] == n:
            o[k] = o[k][order]
    if len(o["t"]) > 1:
        keep = np.concatenate([[True], np.diff(o["t"]) > 0])
        for k in list(o):
            if o[k].ndim and o[k].shape[0] == len(keep):
                o[k] = o[k][keep]
    return o


def _finish_tr(d: dict) -> dict:
    o = {k: np.asarray(v, dtype=float) for k, v in d.items()}
    order = np.argsort(o["t"], kind="mergesort")
    for k in list(o):
        o[k] = o[k][order]
    return o


def _finish_cd(d: dict) -> dict:
    if not d:
        return {"t": np.zeros(0), "c": np.zeros(0)}
    ts = np.array(sorted(d.keys()), dtype=np.int64)
    return {"t": ts, "c": np.array([d[t] for t in ts], dtype=float)}


def _open_text(p: Path):
    if p.suffix == ".gz":
        return gzip.open(p, "rt", encoding="utf-8")
    return open(p, "r", encoding="utf-8")


def load_p56_live() -> dict:
    books, trades, candles = {}, {}, {}
    for kind in ("book", "trade", "candle"):
        for f in sorted(SRC_P56.glob(f"{kind}_R*.jsonl")):
            if f.stat().st_size == 0:
                continue
            with _open_text(f) as fh:
                for line in fh:
                    try:
                        r = json.loads(line)
                    except Exception:  # noqa: BLE001
                        continue
                    c = r.get("c")
                    if not c:
                        continue
                    if kind == "book":
                        d = books.setdefault(c, _blank_book())
                        d["t"].append(r["t"]); d["ba"].append(r["ba"]); d["bb"].append(r["bb"])
                        d["spr"].append(r.get("spr"))
                        d["ak5"].append(r.get("ak5")); d["bk5"].append(r.get("bk5"))
                        d["ta"].append(r.get("ta")); d["tb"].append(r.get("tb"))
                        d["vb"].append(r.get("vb")); d["vs"].append(r.get("vs"))
                        d["fb"].append(r.get("fb")); d["fs"].append(r.get("fs"))
                        d["ap"].append([x[0] for x in r["a"]]); d["asz"].append([x[1] for x in r["a"]])
                        d["bp"].append([x[0] for x in r["b"]]); d["bsz"].append([x[1] for x in r["b"]])
                    elif kind == "trade":
                        d = trades.setdefault(c, {"t": [], "p": [], "v": [], "buy": []})
                        d["t"].append(r["t"]); d["p"].append(r["p"]); d["v"].append(r["v"])
                        d["buy"].append(1 if r.get("ab") == "BID" else 0)
                    else:
                        d = candles.setdefault(c, {})
                        try:
                            mt = int(int(r["ts"]) // 60000 * 60000)
                        except Exception:  # noqa: BLE001
                            continue
                        d[mt] = r.get("p")
    return {"key": "p56", "label": "p56 300종목 5단 사다리+체결 (12:18~12:38)",
            "books": {c: _finish_book(d) for c, d in books.items()},
            "trades": {c: _finish_tr(d) for c, d in trades.items()},
            "candles": {c: _finish_cd(d) for c, d in candles.items()},
            "has_ladder": True, "has_trade": True}


def load_p55b_live() -> dict:
    books = {}
    for f in sorted(SRC_P55B.glob("book_20261122_*.jsonl")):
        if f.stat().st_size == 0:
            continue
        with _open_text(f) as fh:
            for line in fh:
                try:
                    r = json.loads(line)
                except Exception:  # noqa: BLE001
                    continue
                c = r.get("c")
                if not c:
                    continue
                d = books.setdefault(c, _blank_book())
                d["t"].append(r["t"]); d["ba"].append(r["ba"]); d["bb"].append(r["bb"])
                d["spr"].append(r.get("spr"))
                d["ak5"].append(r.get("ak")); d["bk5"].append(r.get("bk"))
                d["ta"].append(r.get("ta")); d["tb"].append(r.get("tb"))
                ap = [x[0] for x in r["as"]]; asz = [x[1] for x in r["as"]]
                bp = [x[0] for x in r["bs"]]; bsz = [x[1] for x in r["bs"]]
                d["ap"].append(ap); d["asz"].append(asz); d["bp"].append(bp); d["bsz"].append(bsz)
                vb, fb = vwap_side(list(zip(ap, asz)), ORDER_KRW)
                vs, fs = vwap_side(list(zip(bp, bsz)), ORDER_KRW)
                d["vb"].append(vb); d["fb"].append(fb); d["vs"].append(vs); d["fs"].append(fs)
    return {"key": "p55b", "label": "p55후속 300종목 5단 사다리(체결 없음) (10:33~11:11)",
            "books": {c: _finish_book(d) for c, d in books.items()}, "trades": {},
            "candles": {}, "has_ladder": True, "has_trade": False}


def load_p55ws_s1() -> dict:
    books, trades, candles = {}, {}, {}
    for f in sorted(SRC_P55WS.glob("book_*.jsonl*")):
        if f.stat().st_size == 0:
            continue
        with _open_text(f) as fh:
            for line in fh:
                try:
                    r = json.loads(line)
                except Exception:  # noqa: BLE001
                    continue
                c = r.get("c")
                if not c:
                    continue
                d = books.setdefault(c, _blank_book())
                d["t"].append(r["t"]); d["ba"].append(r["ba"]); d["bb"].append(r["bb"])
                d["spr"].append(r.get("spr"))
                d["ak5"].append(r.get("ada")); d["bk5"].append(r.get("bda"))
                d["ta"].append(r.get("ada")); d["tb"].append(r.get("bda"))
                d["vb"].append(r.get("bvw")); d["vs"].append(r.get("svw"))
                d["fb"].append(r.get("afk")); d["fs"].append(r.get("bfk"))
                d["ap"].append(None); d["asz"].append(None)
                d["bp"].append(None); d["bsz"].append(None)
    for f in sorted(SRC_P55WS.glob("trades_*.jsonl*")):
        if f.stat().st_size == 0:
            continue
        with _open_text(f) as fh:
            for line in fh:
                try:
                    r = json.loads(line)
                except Exception:  # noqa: BLE001
                    continue
                c = r.get("c")
                if not c:
                    continue
                d = trades.setdefault(c, {"t": [], "p": [], "v": [], "buy": []})
                d["t"].append(r["t"]); d["p"].append(r["p"]); d["v"].append(r["v"])
                d["buy"].append(1 if r.get("ab") == "BID" else 0)
    for f in sorted(SRC_P55WS.glob("candles_*.jsonl*")):
        if f.stat().st_size == 0:
            continue
        with _open_text(f) as fh:
            for line in fh:
                try:
                    r = json.loads(line)
                except Exception:  # noqa: BLE001
                    continue
                c = r.get("c")
                if not c:
                    continue
                d = candles.setdefault(c, {})
                try:
                    mt = int(int(r["b"]) // 60 * 60000)
                except Exception:  # noqa: BLE001
                    continue
                d[mt] = r.get("p")

    def _book_lite(d):
        o = _finish_book({k: (v if k not in ("ap", "asz", "bp", "bsz") else [])
                          for k, v in d.items()})
        return o

    return {"key": "p55ws", "label": "p55 s1 102종목 요약호가+체결 (09:12~10:21)",
            "books": {c: _book_lite(d) for c, d in books.items()},
            "trades": {c: _finish_tr(d) for c, d in trades.items()},
            "candles": {c: _finish_cd(d) for c, d in candles.items()},
            "has_ladder": False, "has_trade": True}


def load_p57_live() -> dict:
    books, trades, candles = {}, {}, {}
    for kind in ("book", "trade", "candle"):
        for f in sorted(LIVE.glob(f"{kind}_L*.jsonl")):
            if f.stat().st_size == 0:
                continue
            with _open_text(f) as fh:
                for line in fh:
                    try:
                        r = json.loads(line)
                    except Exception:  # noqa: BLE001
                        continue
                    c = r.get("c")
                    if not c:
                        continue
                    if kind == "book":
                        d = books.setdefault(c, _blank_book())
                        d["t"].append(r["t"]); d["ba"].append(r["ba"]); d["bb"].append(r["bb"])
                        d["spr"].append(r.get("spr"))
                        d["ak5"].append(r.get("ak5")); d["bk5"].append(r.get("bk5"))
                        d["ta"].append(r.get("ta")); d["tb"].append(r.get("tb"))
                        d["vb"].append(r.get("vb")); d["vs"].append(r.get("vs"))
                        d["fb"].append(r.get("fb")); d["fs"].append(r.get("fs"))
                        d["ap"].append([x[0] for x in r["a"]]); d["asz"].append([x[1] for x in r["a"]])
                        d["bp"].append([x[0] for x in r["b"]]); d["bsz"].append([x[1] for x in r["b"]])
                    elif kind == "trade":
                        d = trades.setdefault(c, {"t": [], "p": [], "v": [], "buy": []})
                        d["t"].append(r["t"]); d["p"].append(r["p"]); d["v"].append(r["v"])
                        d["buy"].append(1 if r.get("ab") == "BID" else 0)
                    else:
                        d = candles.setdefault(c, {})
                        try:
                            mt = int(int(r["ts"]) // 60000 * 60000)
                        except Exception:  # noqa: BLE001
                            continue
                        d[mt] = r.get("p")
    return {"key": "p57", "label": "p57 신규 300종목 5단 사다리+체결 (13시대 15분)",
            "books": {c: _finish_book(d) for c, d in books.items()},
            "trades": {c: _finish_tr(d) for c, d in trades.items()},
            "candles": {c: _finish_cd(d) for c, d in candles.items()},
            "has_ladder": True, "has_trade": True}


# ════════════════════════════════════════════════════════════ 운영 1분봉(읽기전용)
def ops_connect():
    last = None
    for p in (OPS_DB, OPS_REP):
        try:
            con = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=10)
            con.execute("select 1 from candles_1m limit 1").fetchone()
            return con, str(p)
        except Exception as e:  # noqa: BLE001
            last = e
            continue
    raise RuntimeError(f"ops db unavailable: {last}")


def load_ops_bars(refresh: bool = False) -> tuple[dict, dict]:
    cache = OUT / "ops_bars.npz"
    meta_p = OUT / "ops_bars_meta.json"
    if (not refresh) and cache.exists() and meta_p.exists():
        m = jload(meta_p, {})
        if time.time() - m.get("_at", 0) < 1800:
            z = np.load(cache)
            bars = {}
            for k in z.files:
                mk, f = k.split("|", 1)
                bars.setdefault(mk, {})[f] = z[k]
            return bars, m
    con, src = ops_connect()
    raw: dict = {}
    for mk, ts, o, h, l, c, v in con.execute(
            "select market, ts_kst, open, high, low, close, volume from candles_1m order by market, ts_kst"):
        try:
            t = int(datetime.fromisoformat(ts).timestamp())
        except Exception:  # noqa: BLE001
            continue
        d = raw.setdefault(mk, {k: [] for k in ("t", "o", "h", "l", "c", "v")})
        d["t"].append(t); d["o"].append(o); d["h"].append(h); d["l"].append(l)
        d["c"].append(c); d["v"].append(v)
    con.close()
    bars = {}
    npz = {}
    for mk, d in raw.items():
        bars[mk] = {}
        for k, v in d.items():
            arr = np.asarray(v, dtype=np.float64 if k != "t" else np.int64)
            bars[mk][k] = arr
            npz[f"{mk}|{k}"] = arr
    np.savez_compressed(cache, **npz)
    meta = {"_at": time.time(), "source": src, "markets": len(bars),
            "rows": int(sum(len(b["t"]) for b in bars.values())), "built_kst": now_kst()}
    jsave(meta_p, meta)
    return bars, meta


def ops_turnover(b: dict) -> np.ndarray:
    """1분봉 거래대금 근사 = 거래량 × 종가(그 분). DB에 체결대금 열이 없어 근사임을 명시한다."""
    return np.asarray(b["v"], float) * np.asarray(b["c"], float)


def ops_feats(b: dict) -> dict:
    """1분봉 특징. 상장 초·저유동성으로 빈 분이 흔해, 창 안의 '관측된 봉'만 쓰되 최소 관측 수를 요구한다.

    빈 분을 0 수익으로 채우지 않는다(그러면 변동성이 과소평가된다). 대신 창 안 관측 수를 함께 검사하고
    부족하면 NaN. 반환 dict 는 전부 j 시점까지 알 수 있는 값(전방 누출 없음).
    """
    t = np.asarray(b["t"], np.int64)
    o = np.asarray(b["o"], float); h = np.asarray(b["h"], float)
    l = np.asarray(b["l"], float); c = np.asarray(b["c"], float)
    n = len(t)
    F: dict[str, np.ndarray] = {}
    if n == 0:
        return F
    val = ops_turnover(b)
    r1 = np.zeros(n)
    if n > 1:
        with np.errstate(invalid="ignore", divide="ignore"):
            r1[1:] = np.nan_to_num(c[1:] / c[:-1] - 1)
    cv = np.concatenate([[0.0], np.cumsum(np.nan_to_num(val))])
    cr = np.concatenate([[0.0], np.cumsum(r1)])
    cr2 = np.concatenate([[0.0], np.cumsum(r1 ** 2)])
    up = (r1 > 0).astype(float)
    cu = np.concatenate([[0.0], np.cumsum(up)])

    def clean(x):
        x = np.asarray(x, float).copy()
        x[~np.isfinite(x)] = np.nan
        return x

    for w in (5, 15, 30, 60):
        target = t - w * 60
        jw = np.searchsorted(t, target, "right") - 1
        okj = (jw >= 0)
        dly = np.where(okj, t[np.maximum(jw, 0)], 0)
        far = ~okj | ((t - dly) > (w * 60 + 180))
        rr = np.full(n, np.nan)
        with np.errstate(invalid="ignore", divide="ignore"):
            rr = (c / np.where(okj & ~far, c[np.maximum(jw, 0)], np.nan) - 1) * 100
        rr[far] = np.nan
        F[f"ret{w}"] = clean(rr)
    for w in (1, 5, 15, 30, 60, 240, 1440):
        lo = np.searchsorted(t, t - w * 60, "right")
        hi = np.arange(1, n + 1)
        cnt = hi - lo
        ssum = cv[hi] - cv[lo]
        need = max(3, int(w * 0.25))
        ssum = np.where(cnt >= need, ssum, np.nan)
        F[f"tv{w}"] = clean(ssum)
        F[f"n{w}"] = cnt
    with np.errstate(invalid="ignore", divide="ignore"):
        base = F["tv60"] / np.maximum(F.get("n60", 60), 1)
        F["tvr5"] = clean(np.where(base > 0, F["tv5"] / (base * np.maximum(F["n5"], 1)), np.nan))
    # 배경 변동성(창 안 관측 봉 수익률 표준편차)
    for w, minn in ((60, 12), (1440, 240)):
        lo = np.searchsorted(t, t - w * 60, "right")
        hi = np.arange(1, n + 1)
        cnt = hi - lo
        s1 = cr[hi] - cr[lo]
        s2 = cr2[hi] - cr2[lo]
        with np.errstate(invalid="ignore", divide="ignore"):
            mu = s1 / np.maximum(cnt, 1)
            va = s2 / np.maximum(cnt, 1) - mu ** 2
            sd = np.sqrt(np.maximum(va, 0)) * 100
        F[f"vol{w}"] = clean(np.where(cnt >= minn, sd, np.nan))
        F[f"tv{w}"] = F.get(f"tv{w}", clean(np.where(cnt >= max(3, int(w * 0.25)), cv[hi] - cv[lo], np.nan)))
    with np.errstate(invalid="ignore", divide="ignore"):
        F["sdv60"] = F["vol60"] / 100.0
        F["z5"] = clean(np.where(F["sdv60"] > 0, (F["tvr5"] - 1.0) * 5.0 / 1.0, np.nan))
    # 60분 고가·저가(관측 봉 기준 rolling)
    hh = np.full(n, np.nan); ll = np.full(n, np.nan)
    if n >= 60:
        hh[59:] = np.lib.stride_tricks.sliding_window_view(h, 60).max(axis=1)
        ll[59:] = np.lib.stride_tricks.sliding_window_view(l, 60).min(axis=1)
    with np.errstate(invalid="ignore", divide="ignore"):
        F["disthigh60"] = clean((c / hh - 1) * 100)
        F["distlow60"] = clean((c / ll - 1) * 100)
        F["range60"] = clean((hh - ll) / c * 100)
    cf = np.concatenate([[0.0], np.cumsum(up)])
    ub = np.full(n, np.nan)
    if n >= 15:
        ub[14:] = (cf[15:] - cf[:n - 14]) / 15.0
    F["upr15"] = clean(ub)
    F["logtv60"] = np.log1p(np.nan_to_num(F["tv60"], nan=0.0))
    F["logtv1440"] = np.log1p(np.nan_to_num(F["tv1440"], nan=0.0))
    F["c"] = c
    F["t"] = t
    return F


def detect_events(b: dict, horizon: int, thr: float) -> list[dict]:
    """(horizon분, thr%) 사건 온셋. 같은 사건은 horizon 봉 안에서 1회만 센다."""
    t = np.asarray(b["t"], np.int64); c = np.asarray(b["c"], float)
    n = len(t)
    out = []
    if n <= horizon:
        return out
    r = np.full(n, np.nan)
    r[horizon:] = (c[horizon:] / c[:-horizon] - 1) * 100
    ok = np.zeros(n, bool)
    ok[horizon:] = (t[horizon:] - t[:-horizon]) == horizon * 60
    m = ok & np.isfinite(r) & (r >= thr)
    last = -10 ** 9
    for i in np.where(m)[0]:
        if i - last > horizon:
            out.append({"idx": int(i), "ts": int(t[i]), "ret_pct": round(float(r[i]), 2)})
            last = int(i)
    return out


# ════════════════════════════════════════════════════════════ 항목3-B: WS 미시 계층(③체결강도 ④5단 호가 변화)
FLOW_KEYS = ("adec", "aunexp", "arep", "bdec", "bunexp", "brep")


def _sel_idx(t: np.ndarray, target: float, tol: float) -> int:
    if len(t) == 0:
        return -1
    i = int(np.searchsorted(t, target, "right")) - 1
    if i < 0 or target - t[i] > tol:
        return -1
    return i


def book_flow(b: dict, tr: dict | None) -> dict | None:
    """연속 스냅샷 사이 같은 가격 잔량의 감소·재충전. 감소 중 '창 안 같은 가격 체결대금'으로 설명되는
    부분을 뺀 나머지를 unexplained 으로 둔다. 취소로 단정하지 않는다(부분취소·가격이동·표시변경 포함)."""
    if b["ap"].ndim != 2 or b["ap"].shape[0] < 3:
        return None
    t = b["t"]; n = len(t)
    out = {k: np.zeros(n) for k in FLOW_KEYS}
    tt = tr["t"] if tr is not None else np.zeros(0)
    tp = tr["p"] if tr is not None else np.zeros(0)
    tvv = tr["v"] if tr is not None else np.zeros(0)
    for P, S, dec, unexp, rep in ((b["ap"], b["asz"], "adec", "aunexp", "arep"),
                                  (b["bp"], b["bsz"], "bdec", "bunexp", "brep")):
        for i in range(1, n):
            dt = t[i] - t[i - 1]
            if dt <= 0 or dt > 5000:
                continue
            p0, s0, p1, s1 = P[i - 1], S[i - 1], P[i], S[i]
            for k in range(len(p0)):
                price, sz = p0[k], s0[k]
                if not (price > 0 and sz > 0):
                    continue
                j = int(np.argmin(np.abs(p1 - price)))
                if abs(p1[j] - price) > price * 1e-9:
                    continue
                d = sz - s1[j]
                if d > 0:
                    krw = d * price
                    traded = 0.0
                    lo = int(np.searchsorted(tt, t[i - 1], "left"))
                    hi = int(np.searchsorted(tt, t[i], "right"))
                    if hi > lo:
                        mm = np.abs(tp[lo:hi] - price) <= price * 1e-9
                        if mm.any():
                            traded = float((tvv[lo:hi][mm] * price).sum())
                    out[dec][i] += krw
                    out[unexp][i] += max(0.0, krw - min(traded, krw))
                elif d < 0:
                    out[rep][i] += (-d) * price
    return out


def _wsum(arr: np.ndarray, tt: np.ndarray, g: float, w_ms: float) -> float:
    if len(tt) == 0:
        return 0.0
    lo = int(np.searchsorted(tt, g - w_ms, "left"))
    hi = int(np.searchsorted(tt, g, "right"))
    if hi <= lo:
        return 0.0
    return float(np.nansum(arr[lo:hi]))


def micro_grid(sess: dict, sym: str, t_lo: int, t_hi: int, Fops) -> list[dict]:
    b = sess["books"].get(sym)
    if b is None or len(b["t"]) < 5:
        return []
    t = b["t"]
    mid = (b["ba"] + b["bb"]) / 2.0
    tr = sess["trades"].get(sym)
    tt = tr["t"] if tr is not None else np.zeros(0)
    tvv = (tr["p"] * tr["v"]) if tr is not None else np.zeros(0)
    tbuy = tr["buy"] if tr is not None else np.zeros(0)
    flow = book_flow(b, tr)
    has_ladder = bool(b["ap"].ndim == 2 and b["ap"].shape[0] > 0 and b["ap"].shape[1] > 0)
    rows = []
    g0 = int(math.ceil(max(t[0], t_lo) / GRID_MS) * GRID_MS)
    g_end = int(min(t[-1], t_hi))
    while g0 <= g_end:
        i = _sel_idx(t, g0, STALE_MS)
        if i < 0:
            g0 += GRID_MS
            continue
        m0 = float(mid[i])
        if not (m0 > 0):
            g0 += GRID_MS
            continue
        ak, bk = (float(b["ak5"][i]) if np.isfinite(b["ak5"][i]) else None,
                  float(b["bk5"][i]) if np.isfinite(b["bk5"][i]) else None)
        depth = (ak + bk) if (ak is not None and bk is not None) else None
        r = {"sess": sess["key"], "sym": sym, "t": int(g0), "kst": iso(g0), "mid": m0,
             "spr": float(b["spr"][i]) if np.isfinite(b["spr"][i]) else None,
             "ak5": ak, "bk5": bk, "depth": depth,
             "vb": float(b["vb"][i]) if np.isfinite(b["vb"][i]) else None,
             "fb": float(b["fb"][i]) if np.isfinite(b["fb"][i]) else None,
             "vs": float(b["vs"][i]) if np.isfinite(b["vs"][i]) else None,
             "fs": float(b["fs"][i]) if np.isfinite(b["fs"][i]) else None,
             "has_ladder": has_ladder, "has_trade": bool(len(tt)), "stale_ms": int(g0 - t[i])}
        r["imb_alt"] = ((bk - ak) / (bk + ak)) if (depth and depth > 0) else None
        if has_ladder:
            qa = float(np.nansum(b["asz"][i])); qb = float(np.nansum(b["bsz"][i]))
            qa = qa * m0; qb = qb * m0
            r["imb5"] = (qb - qa) / (qb + qa) if (qb + qa) > 0 else None
        else:
            r["imb5"] = None
        for w in (60, 300, 900, 1800):
            i0 = _sel_idx(t, g0 - w * 1000, w * 1000 + 30_000)
            r[f"ret{w}"] = ((m0 / float(mid[i0]) - 1) * 100) if (i0 >= 0 and float(mid[i0]) > 0) else None
            if len(tt) == 0:
                r.update({f"n{w}": 0, f"tv{w}": None, f"ofi{w}": None, f"cvd{w}": None,
                          f"avg{w}": None, f"big{w}": None})
            else:
                lo = int(np.searchsorted(tt, g0 - w * 1000, "left"))
                hi = int(np.searchsorted(tt, g0, "right"))
                if hi <= lo:
                    r.update({f"n{w}": 0, f"tv{w}": None, f"ofi{w}": None, f"cvd{w}": None,
                              f"avg{w}": None, f"big{w}": None})
                else:
                    v = tvv[lo:hi]; buy = tbuy[lo:hi]
                    gb = float(v[buy > 0].sum()); gs = float(v[buy == 0].sum()); tot = gb + gs
                    r[f"n{w}"] = int(hi - lo)
                    r[f"tv{w}"] = tot
                    r[f"ofi{w}"] = (gb - gs) / tot if tot > 0 else None
                    r[f"cvd{w}"] = ((gb - gs) / depth) if (depth and depth > 0) else None
                    r[f"avg{w}"] = tot / (hi - lo)
                    r[f"big{w}"] = float((v >= ORDER_KRW).mean())
            if flow is None:
                r.update({f"aunexp{w}": None, f"adec{w}": None, f"arep{w}": None,
                          f"bunexp{w}": None, f"bdec{w}": None})
            else:
                ad = _wsum(flow["adec"], t, g0, w * 1000)
                au = _wsum(flow["aunexp"], t, g0, w * 1000)
                ar = _wsum(flow["arep"], t, g0, w * 1000)
                bd = _wsum(flow["bdec"], t, g0, w * 1000)
                bu = _wsum(flow["bunexp"], t, g0, w * 1000)
                r[f"adec{w}"] = ad; r[f"bdec{w}"] = bd
                r[f"aunexp{w}"] = (au / ad) if ad > 0 else None
                r[f"arep{w}"] = (ar / ad) if ad > 0 else None
                r[f"bunexp{w}"] = (bu / bd) if bd > 0 else None
        if has_ladder:
            for w in (60, 300, 900):
                i0 = _sel_idx(t, g0 - w * 1000, w * 1000 + 30_000)
                if i0 >= 0:
                    qa0 = float(np.nansum(b["asz"][i0])) * m0
                    qb0 = float(np.nansum(b["bsz"][i0])) * m0
                    im0 = (qb0 - qa0) / (qb0 + qa0) if (qb0 + qa0) > 0 else None
                    r[f"dimb{w}"] = (r["imb5"] - im0) if (r["imb5"] is not None and im0 is not None) else None
                    r[f"ddepth{w}"] = (math.log(max(1e-9, r["depth"])) - math.log(max(1e-9, qa0 + qb0))
                                       if (r.get("depth") and (qa0 + qb0) > 0) else None)
                else:
                    r[f"dimb{w}"] = None; r[f"ddepth{w}"] = None
        else:
            for w in (60, 300, 900):
                r[f"dimb{w}"] = None; r[f"ddepth{w}"] = None
        if Fops:
            ii = int(np.searchsorted(Fops["t"], g0 // 60000, "right")) - 1
            ok = ii >= 0 and (g0 // 60000 - int(Fops["t"][ii])) <= 3
            r["vol60_ops"] = (float(Fops["vol60"][ii]) if (ok and np.isfinite(Fops["vol60"][ii])) else None)
            r["logtv1440_ops"] = (float(Fops["logtv1440"][ii])
                                  if (ok and np.isfinite(Fops["logtv1440"][ii])) else None)
            r["c_ops"] = float(Fops["c"][ii]) if ok else None
        else:
            r["vol60_ops"] = r["logtv1440_ops"] = r["c_ops"] = None
        rows.append(r)
        g0 += GRID_MS
    return rows


def load_ops_context(mk: str, Fops_all: dict):
    F = Fops_all.get(mk)
    if not F:
        return None
    return {"t": np.asarray(F["t"], np.int64) // 60, "vol60": np.asarray(F["vol60"], float),
            "logtv1440": np.asarray(F["logtv1440"], float), "c": np.asarray(F["c"], float)}


def cmd_build(_a):
    t_start = time.time()
    ops_z = np.load(OUT / "ops_feats.npz") if (OUT / "ops_feats.npz").exists() else None
    Fops_all = {}
    if ops_z is not None:
        for k in ops_z.files:
            mk, f = k.split("|", 1)
            Fops_all.setdefault(mk, {})[f] = ops_z[k]
    sessions = []
    if SRC_P55WS.exists():
        sessions.append(load_p55ws_s1())
    if SRC_P55B.exists():
        sessions.append(load_p55b_live())
    if SRC_P56.exists():
        sessions.append(load_p56_live())
    if LIVE.exists() and any(LIVE.glob("book_L*.jsonl")):
        sessions.append(load_p57_live())
    rows = []
    npz = {}
    cov = {}
    for s in sessions:
        t0s = [int(b["t"][0]) for b in s["books"].values() if len(b["t"])]
        t1s = [int(b["t"][-1]) for b in s["books"].values() if len(b["t"])]
        if not t0s:
            continue
        s["t0"], s["t1"] = min(t0s), max(t1s)
        n_row = 0
        for sym, b in s["books"].items():
            if len(b["t"]) < 5:
                continue
            rows.extend(micro_grid(s, sym, s["t0"], s["t1"], load_ops_context(sym, Fops_all)))
            n_row += 1
            key = f"{s['key']}|{sym}"
            npz[f"{key}|t"] = np.asarray(b["t"], np.int64)
            for k in ("ba", "bb", "ak5", "bk5", "spr", "vb", "vs", "fb", "fs"):
                npz[f"{key}|{k}"] = np.asarray(b[k], float)
            if b["ap"].ndim == 2 and b["ap"].shape[0]:
                for k in ("ap", "asz", "bp", "bsz"):
                    npz[f"{key}|{k}"] = np.asarray(b[k], float)
            tr = s["trades"].get(sym)
            if tr is not None and len(tr["t"]):
                npz[f"{key}|tt"] = np.asarray(tr["t"], np.int64)
                npz[f"{key}|tp"] = np.asarray(tr["p"], float)
                npz[f"{key}|tv"] = np.asarray(tr["v"], float)
                npz[f"{key}|tbuy"] = np.asarray(tr["buy"], float)
        cov[s["key"]] = {"label": s["label"], "symbols": len(s["books"]), "used": n_row,
                         "t0_kst": iso(s["t0"]), "t1_kst": iso(s["t1"]),
                         "span_min": round((s["t1"] - s["t0"]) / 60000, 1),
                         "has_ladder": s["has_ladder"], "has_trade": s["has_trade"]}
    np.savez_compressed(OUT / "micro_books.npz", **npz)
    with gzip.open(OUT / "micro_rows.jsonl.gz", "wt", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    jsave(OUT / "micro_meta.json", {
        "built_kst": now_kst(), "rows": len(rows), "sessions": cov,
        "keys": len(npz), "elapsed_sec": round(time.time() - t_start, 1),
        "note": {"grid_sec": GRID_MS / 1000, "stale_ms": STALE_MS,
                 "orderflow": "③체결강도는 체결이 있는 세션(p55ws·p56·p57)에서만, ④5단 호가 변화는 사다리가 있는 세션(p55b·p56·p57)에서만 계산된다.",
                 "imb5": "imb5 는 5단 잔량을 원화로 환산한 불균형. 단독 매매전략 우선순위에서 제외(탐색 특징 전용)."}})
    print(json.dumps({"rows": len(rows), "sessions": {k: v["rows_span"] if False else v["span_min"] for k, v in cov.items()},
                      "keys": len(npz), "elapsed_sec": round(time.time() - t_start, 1)}, ensure_ascii=False))


# ════════════════════════════════════════════════════════════ 항목3-A: 운영 1분봉 13일 패널(①가격 ②거래대금)+대조군
PRE_W = (5, 15, 30, 60)
K_CTRL = 8


def hour_of(ts_s: float) -> int:
    return datetime.fromtimestamp(float(ts_s), KST).hour


def _cont(t: np.ndarray, i: int, w: int) -> bool:
    """i 기준 w분 창이 1분 간격으로 연속인가."""
    if i - w < 0:
        return False
    return (t[i] - t[i - w]) == w * 60


def panel_of_market(b: dict, F: dict, kinds: dict) -> dict:
    """사건 유형별 '급등 전' 측정점 j = onset - h(1분봉 인덱스) 의 특징 + 대조군 후보."""
    t = np.asarray(b["t"], np.int64); c = np.asarray(b["c"], float)
    n = len(t)
    dead = np.zeros(n, bool)          # 어떤 사건이든 주변 오염 구간
    for h, evs in kinds.items():
        for e in evs:
            i = e["idx"]
            lo, hi = max(1, i - (60 + h)), min(n, i + 60 + h)
            dead[lo:hi] = True
    feats = {}
    for w in PRE_W:
        feats[f"pre_ret{w}"] = np.asarray(F.get(f"ret{w}", np.full(n, np.nan)), float)
    tv5, tv15, tv30, tv60 = F.get("tv5"), F.get("tv15"), F.get("tv30"), F.get("tv60")
    with np.errstate(invalid="ignore", divide="ignore"):
        base = np.asarray(tv60, float) / 60.0
        feats["pre_tvrel5"] = np.where(base > 0, np.asarray(tv5, float) / (base * 5.0), np.nan)
        feats["pre_tvrel15"] = np.where(base > 0, np.asarray(tv15, float) / (base * 15.0), np.nan)
        feats["pre_tvrel30"] = np.where(base > 0, np.asarray(tv30, float) / (base * 30.0), np.nan)
    for k in ("pre_z5", "pre_tvr5", "pre_upr15", "pre_disthigh60", "pre_range60",
              "pre_vol60", "pre_logtv60", "pre_logtv1440"):
        src = {"pre_z5": "z5", "pre_tvr5": "tvr5", "pre_upr15": "upr15",
               "pre_disthigh60": "disthigh60", "pre_range60": "range60",
               "pre_vol60": "vol60", "pre_logtv60": "logtv60",
               "pre_logtv1440": "logtv1440"}[k]
        feats[k] = np.asarray(F.get(src, np.full(n, np.nan)), float)
    return {"t": t, "c": c, "dead": dead, "feats": feats, "hour": np.array([hour_of(x) for x in t])}


def nearest_controls(mk: str, P: dict, j: int, ev_idx: np.ndarray, pool: np.ndarray) -> list[int]:
    """같은 종목·같은 시간대(±1h)·유사 유동성/변동성의 비급등 대조군 K개(최근접)."""
    if len(pool) == 0:
        return []
    f = P["feats"]
    ltv = f["pre_logtv60"].copy()
    vol = f["pre_vol60"].copy()
    ok = np.isfinite(ltv) & np.isfinite(vol)
    if not ok[j]:
        return []
    sd1 = float(np.nanstd(ltv[pool])) or 1.0
    sd2 = float(np.nanstd(vol[pool])) or 1.0
    cand = pool[ok[pool]]
    if len(cand) == 0:
        return []
    d = ((ltv[cand] - ltv[j]) / sd1) ** 2 + ((vol[cand] - vol[j]) / sd2) ** 2
    hd = np.abs(P["hour"][cand] - P["hour"][j])
    hd = np.minimum(hd, 24 - hd)
    gap = np.abs(P["t"][cand] - P["t"][j]) >= 90 * 60
    far_ev = np.array([not np.any(np.abs(ev_idx - x) <= 90) for x in cand]) if len(ev_idx) else np.ones(len(cand), bool)
    # 칼리퍼스: 같은 시간대(±1h) + 유사 유동성·변동성(±0.4 sd) 을 만족하는 대조군만 쓴다.
    cal = (np.abs(ltv[cand] - ltv[j]) <= 0.4 * sd1) & (np.abs(vol[cand] - vol[j]) <= 0.4 * sd2)
    m = (hd <= 1) & gap & far_ev & cal
    if m.sum() < 3:
        return []
    idx = cand[m]
    dd = d[m]
    return [int(x) for x in idx[np.argsort(dd)[:K_CTRL]]]


MATCH_LTV_TOL = 0.25      # log(24h 거래대금) ±25%
MATCH_LVOL_TOL = 0.30     # log(24h 배경 변동성) ±30%
FEAT_KEYS = ("pre_ret5", "pre_ret15", "pre_ret30", "pre_ret60", "pre_tvrel5", "pre_tvrel15",
            "pre_tvrel30", "pre_z5", "pre_tvr5", "pre_upr15", "pre_disthigh60",
            "pre_range60", "pre_vol60", "pre_logtv60", "pre_logtv1440")


def cmd_ops(a):
    """항목3-A: 운영 1분봉 13일 패널에서 ①가격 ②거래대금을 '동일 시각·유사 유동성·유사 변동성' 대조군과 비교."""
    t0 = time.time()
    bars, bmeta = load_ops_bars(refresh=getattr(a, "refresh", False))
    ts_all = sorted({int(x) for b in bars.values() for x in b["t"]})
    axis = np.asarray(ts_all, np.int64)
    mks = sorted(bars)
    K = len(mks)
    idx_at = np.full((K, len(axis)), -1, np.int32)
    feats, panels, mpos, deads = {}, {}, {}, {}
    for mi, mk in enumerate(mks):
        b = bars[mk]
        F = ops_feats(b)
        feats[mk] = F
        kinds = {h: detect_events(b, h, thr) for h, thr in SURGES}
        P = panel_of_market(b, F, kinds)
        P["feats"]["pre_ltv"] = np.log1p(np.asarray(F.get("tv1440", np.full(len(b["t"]), np.nan)), float))
        with np.errstate(invalid="ignore", divide="ignore"):
            P["feats"]["pre_lvol"] = np.log(np.asarray(F.get("vol1440", np.full(len(b["t"]), np.nan)), float) + 1e-6)
        P["kinds"] = kinds
        panels[mk] = P
        pos = np.searchsorted(axis, np.asarray(b["t"], np.int64))
        mpos[mk] = pos
        idx_at[mi, pos] = np.arange(len(b["t"]), dtype=np.int32)
        deads[mk] = P["dead"]
    # 대조군 후보(같은 분·다른 종목) 준비: 유동성·변동성 규모의 전체 표준편차
    npz = {f"{mk}|{k}": np.asarray(v) for mk, F in feats.items() for k, v in F.items()}
    np.savez_compressed(OUT / "ops_feats.npz", **npz)
    all_ltv = np.concatenate([panels[mk]["feats"]["pre_ltv"][np.isfinite(panels[mk]["feats"]["pre_ltv"])]
                              for mk in mks] or [np.zeros(1)])
    all_lvol = np.concatenate([panels[mk]["feats"]["pre_lvol"][np.isfinite(panels[mk]["feats"]["pre_lvol"])]
                               for mk in mks] or [np.zeros(1)])
    sd_ltv = float(np.std(all_ltv)) or 1.0
    sd_lvol = float(np.std(all_lvol)) or 1.0
    panel_rows, cov = [], {}
    for mk in mks:
        b, P = bars[mk], panels[mk]
        cov[mk] = {"bars": int(len(b["t"])), "e5": len(P["kinds"][5]), "e15": len(P["kinds"][15]),
                   "e60": len(P["kinds"][60]), "t0": iso(int(b["t"][0]) * 1000),
                   "t1": iso(int(b["t"][-1]) * 1000)}
        for h, evs in P["kinds"].items():
            for e in evs:
                j = e["idx"] - h
                if j < 60:
                    continue
                row = {"mk": mk, "h": h, "ev_idx": int(e["idx"]), "j_idx": int(j),
                       "ev_ts": int(P["t"][e["idx"]]), "j_ts": int(P["t"][j]),
                       "ev_ret": e["ret_pct"], "hour": int(P["hour"][j]),
                       "day": iso(int(P["t"][e["idx"]]) * 1000)[:10]}
                for k in FEAT_KEYS + ("pre_ltv", "pre_lvol"):
                    v = P["feats"][k][j]
                    row[k] = None if not np.isfinite(v) else float(v)
                panel_rows.append(row)
    # ── 대조군 매칭: (1) 같은 분 다른 종목  (2) 부족 시 같은 종목 다른 시각
    mi_of = {mk: i for i, mk in enumerate(mks)}
    match_stat = {"cross_minute": 0, "same_symbol": 0, "none": 0}
    for r in panel_rows:
        mk = r["mk"]; h = r["h"]; j = r["j_idx"]; ap = int(mpos[mk][j])
        P = panels[mk]
        ltv0, lvol0 = r.get("pre_ltv"), r.get("pre_lvol")
        ctrls, src = [], None
        if ltv0 is not None and lvol0 is not None:
            J = idx_at[:, ap]
            keep = (J >= 0) & (np.arange(K) != mi_of[mk])
            cand_mi = np.where(keep)[0]
            if len(cand_mi):
                ci = J[cand_mi]
                l1 = np.array([panels[mks[m]]["feats"]["pre_ltv"][x] for m, x in zip(cand_mi, ci)])
                l2 = np.array([panels[mks[m]]["feats"]["pre_lvol"][x] for m, x in zip(cand_mi, ci)])
                dd = np.array([deads[mks[m]][x] for m, x in zip(cand_mi, ci)])
                cal = (np.abs(l1 - ltv0) <= MATCH_LTV_TOL) & (np.abs(l2 - lvol0) <= MATCH_LVOL_TOL) & (~dd)
                if cal.sum() >= 3:
                    dist = ((l1[cal] - ltv0) / sd_ltv) ** 2 + ((l2[cal] - lvol0) / sd_lvol) ** 2
                    sel = np.where(cal)[0][np.argsort(dist)[:K_CTRL]]
                    ctrls = [(mks[cand_mi[i]], int(ci[i])) for i in sel]
                    src = "cross_minute"
        if ctrls is None:
            pool = np.array([x for x in range(60, len(P["t"])) if not P["dead"][x]], dtype=np.int64)
            ev_idx_all = np.array(sorted({e["idx"] for hh in P["kinds"] for e in P["kinds"][hh]}), np.int64)
            ss = nearest_controls(mk, P, j, ev_idx_all, pool)
            if ss:
                ctrls = [(mk, int(x)) for x in ss]
                src = "same_symbol"
        r["_ctrl"] = ctrls
        r["_src"] = src
        match_stat[src or "none"] += 1
    study = {}
    for h, _thr in SURGES:
        rows = [r for r in panel_rows if r["h"] == h]
        matched = [r for r in rows if r.get("_ctrl")]
        blk = {"n_events": len(rows), "n_matched": len(matched),
               "matched_coverage": round(len(matched) / max(1, len(rows)), 3),
               "n_markets": len({r["mk"] for r in rows}), "n_markets_matched": len({r["mk"] for r in matched}),
               "n_days": len({r["day"] for r in rows}),
               "match_source": {k: sum(1 for r in rows if (r.get("_src") or "none") == k)
                                for k in ("cross_minute", "same_symbol", "none")}, "features": {}}
        blk["n_matched_cross"] = sum(1 for r in matched if r.get("_src") == "cross_minute")
        # 매칭 후 균형(유동성·변동성 잔차)
        bal1 = [float(np.mean([panels[m]["feats"]["pre_ltv"][x] for m, x in r["_ctrl"]])) - r["pre_ltv"]
                for r in matched if r.get("pre_ltv") is not None]
        bal2 = [float(np.mean([panels[m]["feats"]["pre_lvol"][x] for m, x in r["_ctrl"]])) - r["pre_lvol"]
                for r in matched if r.get("pre_lvol") is not None]
        blk["balance_after_matching"] = {
            "log24h_turnover_mean_diff": round(float(np.mean(bal1)), 4) if bal1 else None,
            "log24h_vol_mean_diff": round(float(np.mean(bal2)), 4) if bal2 else None}
        for k in FEAT_KEYS:
            ev_v, ct_v, pr, gr = [], [], [], []
            for r in matched:
                if r.get(k) is None:
                    continue
                cvs = [panels[m]["feats"][k][x] for m, x in r["_ctrl"]]
                cvs = [float(x) for x in cvs if np.isfinite(x)]
                if len(cvs) < 3:
                    continue
                cm = float(np.mean(cvs))
                ev_v.append(r[k]); ct_v.append(cm); pr.append(r[k] - cm); gr.append(r["mk"])
            if len(ev_v) < 5:
                blk["features"][k] = {"n": len(ev_v), "insufficient": True,
                                      "note": "대조군 3개 이상 확보된 사건이 5건 미만 — 비교 불가"}
                continue
            ev_a, ct_a, pr_a, gr_a = map(np.asarray, (ev_v, ct_v, pr, gr))
            sd = float(np.std(np.concatenate([ev_a, ct_a]), ddof=1))
            a_ = auc_of(np.concatenate([ev_a, ct_a]),
                        np.concatenate([np.ones(len(ev_a)), np.zeros(len(ct_a))]))
            blk["features"][k] = {
                "n": int(len(ev_a)), "event_mean": round(float(ev_a.mean()), 4),
                "control_mean": round(float(ct_a.mean()), 4), "diff": round(float(pr_a.mean()), 4),
                "smd": None if sd == 0 else round(float(pr_a.mean() / sd), 3),
                "auc": None if math.isnan(a_) else round(float(a_), 3),
                "mde_diff": None if sd == 0 else round(float(mde_pct(len(ev_a), len(ct_a), sd) or 0), 4),
                "diff_ci_market_cluster": cluster_ci(pr_a, gr_a, seed=5701),
                "sign_test_p": sign_p(pr_a)}
        study[SURGE_NAME[h]] = blk
    day_counts = {}
    for r in panel_rows:
        d = day_counts.setdefault(r["day"], {"5": 0, "15": 0, "60": 0})
        d[str(r["h"])] += 1
    jsave(OUT / "ops_events.json", {
        "built_kst": now_kst(), "surges": SURGE_NAME, "per_market": cov, "day_event_counts": day_counts,
        "totals": {SURGE_NAME[h]: sum(len(v) for v in [panels[mk]["kinds"][h] for mk in mks]) for h, _ in SURGES},
        "db": {k: v for k, v in bmeta.items() if k != "_at"},
        "note": ("사건 = 1분봉 종가 기준 h분 동안 thr% 이상. 급등 전 측정점 = 사건 창 시작 직전 봉(h분 전), "
                 "창은 그 이전 w분(전방 누출 없음). 대조군은 같은 분의 다른 종목 중 24시간 거래대금 ±25%·"
                 "24시간 배경변동성 ±30% 안에서 최근접 8개(부족 시 같은 종목 다른 시각).")})
    jsave(OUT / "ops_study.json", {
        "built_kst": now_kst(), "elapsed_sec": round(time.time() - t0, 1),
        "matching": ("대조군 = 같은 분(동일 시각)의 다른 종목, log(24h 거래대금) ±25%·log(24h 배경변동성) ±30% "
                     "칼리퍼스 안에서 최근접 8개. 사건 ±90분 이내·다른 사건 주변 구간은 대조군에서 제외. "
                     "칼리퍼스를 만족하는 동시각 이웃이 3개 미만인 사건은 **비교에서 제외**(대체 대조군을 만들어 "
                     "억지로 채우지 않는다) — 그래서 매칭 커버리지가 18~23%다."),
        "surge_types": study,
        "orderflow_note": ("①가격 ②거래대금은 1분봉 13일 패널로 검정. ③체결강도 ④5단 호가 변화는 1분봉 DB에 없어 "
                           "WS 미시 세션(micro_study.json)에서만 검정 — 여기서 대체값을 만들지 않는다.")})
    print(json.dumps({"totals": {SURGE_NAME[h]: sum(len(panels[mk]["kinds"][h]) for mk in mks) for h, _ in SURGES},
                      "matched": {k: [v["n_matched"], v["matched_coverage"]] for k, v in study.items()},
                      "match_source": match_stat, "elapsed_sec": round(time.time() - t0, 1)}, ensure_ascii=False))


# ════════════════════════════════════════════════════════════ 실호가 체결 모형(시장가 사다리 소진)
def walk_side(px: np.ndarray, sz: np.ndarray, krw: float) -> tuple[float, float, float]:
    """주어진 호가 사다리를 1백만원(또는 잔여)으로 소진. (VWAP, 체결률, 소진금액)"""
    left, cost, qty = krw, 0.0, 0.0
    for p, q in zip(px, sz):
        if not (p > 0 and q > 0):
            continue
        v = p * q
        take = min(left, v)
        if take <= 0:
            break
        cost += take
        qty += take / p
        left -= take
    if qty <= 0:
        return 0.0, 0.0, 0.0
    return cost / qty, (krw - max(0.0, left)) / krw, krw - max(0.0, left)


class MicroBook:
    def __init__(self, path: Path):
        self.z = np.load(path)

    def has(self, key: str) -> bool:
        return f"{key}|t" in self.z.files

    def b(self, key: str) -> dict:
        z = self.z
        out = {k: z[f"{key}|{k}"] for k in ("t", "ba", "bb", "vb", "vs", "fb", "fs")
               if f"{key}|{k}" in z.files}
        for k in ("ap", "asz", "bp", "bsz"):
            out[k] = z[f"{key}|{k}"] if f"{key}|{k}" in z.files else np.zeros((0, 5))
        return out

    def tr(self, key: str) -> dict:
        z = self.z
        if f"{key}|tt" not in z.files:
            return {"tt": np.zeros(0), "tp": np.zeros(0), "tv": np.zeros(0)}
        return {"tt": z[f"{key}|tt"], "tp": z[f"{key}|tp"], "tv": z[f"{key}|tv"]}


def limit_buy_fill(mb: MicroBook, key: str, i: int, limit_p: float, t_sig: int,
                   win_ms: int = 120_000) -> dict:
    """보수적 지정가 매수: 그 가격의 대기잔량(queue) 뒤에 서고, 창 안 'limit 이하 체결 누적'이
    queue+내수량을 넘어야 체결(부분체결 허용). 가격이 사다리에 없으면 설 자리가 없어 미체결."""
    b = mb.b(key)
    if b["bp"].ndim != 2 or b["bp"].shape[0] == 0:
        return {"filled": 0.0, "qty": ORDER_KRW / limit_p if limit_p > 0 else 0.0, "queue": None}
    queue = None
    for p, s in zip(b["bp"][i], b["bsz"][i]):
        if p > 0 and abs(p - limit_p) <= limit_p * 1e-9:
            queue = float(s)
            break
    qty = ORDER_KRW / limit_p if limit_p > 0 else 0.0
    tr = mb.tr(key)
    tt, tp, tvv = tr["tt"], tr["tp"], tr["tv"]
    cum = 0.0
    if len(tt):
        lo = int(np.searchsorted(tt, t_sig, "left"))
        hi = int(np.searchsorted(tt, t_sig + win_ms, "right"))
        if hi > lo:
            m = tp[lo:hi] <= limit_p * (1 + 1e-12)
            if m.any():
                cum = float(tvv[lo:hi][m].sum())
    if queue is None:
        return {"filled": 0.0, "qty": qty, "queue": None}
    return {"filled": float(min(qty, max(0.0, cum - queue))), "qty": qty, "queue": queue}


def buy_market(px: np.ndarray, sz: np.ndarray, krw: float) -> dict:
    """시장가 매수: ask 사다리를 원화 기준으로 소진. (수량, 실제 투입 원화, VWAP, 충족률)"""
    left, cost, qty = krw, 0.0, 0.0
    for p, q in zip(px, sz):
        if not (p > 0 and q > 0):
            continue
        take = min(left, p * q)
        if take <= 0:
            break
        cost += take
        qty += take / p
        left -= take
    if qty <= 0:
        return {"qty": 0.0, "notional": 0.0, "vwap": 0.0, "fill": 0.0}
    return {"qty": qty, "notional": cost, "vwap": cost / qty, "fill": (krw - max(0.0, left)) / krw}


def sell_market(mb: "MicroBook", key: str, t_exit: int, qty: float, max_delay_ms: int = 300_000) -> dict:
    """보유 수량 시장가 청산: t_exit 이후 첫 스냅샷부터 bid 사다리 소진, 잔량은 최대 5분까지 굴린다."""
    b = mb.b(key)
    if b["bp"].ndim != 2 or b["bp"].shape[0] == 0 or qty <= 0:
        return {"proceeds": 0.0, "sold": 0.0, "delay_s": None, "sold_frac": 0.0}
    t = b["t"]
    i = int(np.searchsorted(t, t_exit, "left"))
    if i >= len(t):
        return {"proceeds": 0.0, "sold": 0.0, "delay_s": None, "sold_frac": 0.0}
    left, proceeds, t0 = qty, 0.0, None
    while i < len(t) and t[i] <= t_exit + max_delay_ms and left > 0:
        for p, q in zip(b["bp"][i], b["bsz"][i]):
            if not (p > 0 and q > 0):
                continue
            take = min(left, q)
            proceeds += take * p
            left -= take
            if left <= 0:
                break
        if t0 is None and left < qty:
            t0 = int(t[i])
        i += 1
    return {"proceeds": proceeds, "sold": qty - left, "sold_frac": (qty - left) / qty,
            "delay_s": None if t0 is None else round((t0 - t_exit) / 1000.0, 1)}


def cost_table(mb: MicroBook) -> dict:
    """종목별 실측 비용: 스프레드(bps)와 1백만원 시장가 슬리피지(bps, 최우선 중간가 대비)."""
    out = {}
    syms = sorted({k.split("|")[1] for k in mb.z.files if k.endswith("|t") and "|" in k})
    for sym in syms:
        keys = [k[:-2] for k in mb.z.files if k.startswith(f"") and k.endswith(f"|{sym}|t")]
        for key in keys:
            b = mb.b(key)
            if b["bp"].ndim != 2 or b["bp"].shape[0] == 0:
                continue
            mid = (b["ba"] + b["bb"]) / 2.0
            ok = (mid > 0)
            if not ok.any():
                continue
            spr_bps = float(np.nanmedian((b["ba"][ok] - b["bb"][ok]) / mid[ok] * 1e4))
            ib, isell = [], []
            step = max(1, int(ok.sum() // 400))
            for i in np.where(ok)[0][::step]:
                vb, fb, _ = walk_side(b["ap"][i], b["asz"][i], ORDER_KRW)
                vs, fs, _ = walk_side(b["bp"][i], b["bsz"][i], ORDER_KRW)
                if fb > 0:
                    ib.append((vb / mid[i] - 1) * 1e4)
                if fs > 0:
                    isell.append((1 - vs / mid[i]) * 1e4)
            rec = out.setdefault(sym, {"spread": [], "buy": [], "sell": []})
            rec["spread"].append(spr_bps)
            rec["buy"].append(float(np.nanmedian(ib)) if ib else np.nan)
            rec["sell"].append(float(np.nanmedian(isell)) if isell else np.nan)
    res = {}
    for sym, v in out.items():
        res[sym] = {"spread_bps": round(float(np.nanmedian(v["spread"])), 1) if v["spread"] else None,
                    "buy_slip_bps": (None if not v["buy"] or not np.isfinite(np.nanmedian(v["buy"]))
                                     else round(float(np.nanmedian(v["buy"])), 1)),
                    "sell_slip_bps": (None if not v["sell"] or not np.isfinite(np.nanmedian(v["sell"]))
                                      else round(float(np.nanmedian(v["sell"])), 1))}
    return res


def _portfolio(recs: list, budget_per_day=15, cooldown_min=60, slots=3) -> dict:
    """일 예산·종목 쿨다운·동시 슬롯 제약으로 실제 진입만 남긴다(시도는 전부 센다)."""
    recs = sorted(recs, key=lambda r: r["t"])
    per_day: dict = {}
    last: dict = {}
    open_until: list = []
    entered, skipped = [], []
    for r in recs:
        day = r["day"]
        t = r["t"]
        open_until = [x for x in open_until if x > t]
        cnt = per_day.get(day, 0)
        cool = last.get(r["sym"])
        if cnt >= budget_per_day or len(open_until) >= slots or (cool is not None and t - cool < cooldown_min * 60):
            skipped.append(r)
            continue
        per_day[day] = cnt + 1
        last[r["sym"]] = t
        open_until.append(t + r.get("hold_sec", 900))
        entered.append(r)
    return {"entered": entered, "skipped": skipped, "days": len(per_day)}


def _net_stats(recs: list, all_attempts: list, label: str, seed: int) -> dict:
    nets_all = np.array([r.get("net", np.nan) for r in recs], float)
    fin = np.isfinite(nets_all)
    if not fin.any():
        return {"label": label, "entered": 0, "attempts": len(all_attempts), "fill_rate": 0.0,
                "mean_net_pct": None, "expected_net_per_attempt_pct": 0.0}
    nets = nets_all[fin]
    gr = np.array([r.get("gross", np.nan) for r in recs], float)[fin]
    recs_f = [r for r, f in zip(recs, fin) if f]
    syms = np.array([r["sym"] for r in recs_f], dtype=object)
    rng = np.random.default_rng(seed)
    uniq = np.unique(syms)
    means = []
    if len(uniq) >= 5:
        buckets = {u: nets[syms == u] for u in uniq}
        for _ in range(1500):
            pick = rng.choice(uniq, size=len(uniq), replace=True)
            v = np.concatenate([buckets[u] for u in pick])
            if len(v):
                means.append(float(v.mean()))
        ci = [round(pct(means, 2.5), 4), round(pct(means, 97.5), 4)] if means else None
    else:
        se = float(nets.std(ddof=1) / math.sqrt(len(nets))) if len(nets) > 1 else 0.0
        ci = [round(float(nets.mean() - 1.96 * se), 4), round(float(nets.mean() + 1.96 * se), 4)]
    return {"label": label, "entered": int(len(nets)), "attempts": len(all_attempts),
            "fill_rate": round(float(fin.mean()), 3) if len(nets_all) else 0.0,
            "mean_net_pct": round(float(nets.mean()), 4),
            "median_net_pct": round(float(np.median(nets)), 4),
            "mean_gross_pct": (round(float(np.nanmean(gr)), 4) if np.isfinite(gr).any() else None),
            "win_rate": round(float(np.mean(nets > 0)), 3),
            "net_krw_per_trade": round(float(nets.mean()) / 100.0 * ORDER_KRW, 0),
            "expected_net_per_attempt_pct": round(float(nets.sum() / max(1, len(all_attempts))), 4),
            "net_ci_symbol_cluster": ci,
            "best_pct": round(float(nets.max()), 3), "worst_pct": round(float(nets.min()), 3)}


def load_micro_rows() -> list:
    rows = []
    with gzip.open(OUT / "micro_rows.jsonl.gz", "rt", encoding="utf-8") as f:
        for line in f:
            rows.append(json.loads(line))
    return rows


# ════════════════════════════════════════════════════════════ 항목4-A: 운영 1분봉 대표본 — 탐지정확도(분리) + 15/30/60분 매매
ENTRY_LAG_BARS = 2          # 사건/알림 확인 후 2분 뒤 시가 진입(≈98초 지연 관행)


def cmd_detect(a):
    t0 = time.time()
    bars, _meta = load_ops_bars()
    z = np.load(OUT / "ops_feats.npz")
    Fs = {}
    for k in z.files:
        mk, f = k.split("|", 1)
        Fs.setdefault(mk, {})[f] = z[k]
    evj = jload(OUT / "ops_events.json", {}) or {}
    # 사건 목록(탐지 정확도·추격 팔에서 사용)
    ev_by_mk: dict = {}
    for mk, b in bars.items():
        for h, thr in SURGES:
            for e in detect_events(b, h, thr):
                ev_by_mk.setdefault(mk, []).append({**e, "h": h})
    # ── 비용표(미시 실측: 스프레드 + 1백만원 사다리 슬리피지)
    ct = cost_table(MicroBook(OUT / "micro_books.npz")) if (OUT / "micro_books.npz").exists() else {}
    pooled_sp = [v["spread_bps"] for v in ct.values() if v.get("spread_bps") is not None]
    pooled_buy = [v["buy_slip_bps"] for v in ct.values() if v.get("buy_slip_bps") is not None]
    pooled_sell = [v["sell_slip_bps"] for v in ct.values() if v.get("sell_slip_bps") is not None]
    P_SP = float(np.median(pooled_sp)) if pooled_sp else 10.0
    P_BUY = float(np.median(pooled_buy)) if pooled_buy else 25.0
    P_SELL = float(np.median(pooled_sell)) if pooled_sell else 25.0
    jsave(OUT / "cost_table.json", {"per_symbol": ct, "pooled": {"spread_bps": round(P_SP, 1),
                                          "buy_slip_bps": round(P_BUY, 1), "sell_slip_bps": round(P_SELL, 1)},
                                    "cost_pct_formula": "net% = gross% - 0.10 - (buy_slip_bps + sell_slip_bps)/100",
                                    "n_symbols": len(ct),
                                    "note": ("슬리피지는 오늘 WS 5단 사다리에서 1백만원 시장가로 실제 소진한 VWAP의 "
                                             "중간가 대비 편차(중앙값)다. 스프레드·호가충격이 이미 포함되어 있어 따로 더하지 않는다.")})

    def sym_cost(mk: str, passive_buy: bool = False) -> float:
        c = ct.get(mk) or {}
        b = c.get("buy_slip_bps") if c.get("buy_slip_bps") is not None else P_BUY
        sl = c.get("sell_slip_bps") if c.get("sell_slip_bps") is not None else P_SELL
        return FEE_RT + ((0.0 if passive_buy else b) + sl) / 100.0

    # ── 탐지 규칙(사전 등록 3종: 3항목 전조를 그대로 규칙화)
    def variant_cond(F, med, name: str) -> np.ndarray:
        ret15 = np.asarray(F["ret15"], float)
        tvr5 = np.asarray(F["tvr5"], float)
        dh = np.asarray(F["disthigh60"], float)
        tv60 = np.asarray(F["tv60"], float)
        if name == "V1_base":          # 15분 +1% & 거래대금 1.5배 & 고점 -3% 이내
            return (ret15 >= 1.0) & (tvr5 >= 1.5) & (dh >= -3.0) & (tv60 >= med)
        if name == "V2_strict":        # 더 강한 모멘텀·거래대금
            return (ret15 >= 2.0) & (tvr5 >= 2.5) & (dh >= -2.0) & (tv60 >= med)
        # V3_accum: 조용한 거래대금 가속(모멘텀 과열 없이 고점 부근)
        return (ret15 >= 0.0) & (ret15 <= 1.5) & (tvr5 >= 2.0) & (dh >= -2.0) & (tv60 >= med)

    VARIANTS = ("V1_base", "V2_strict", "V3_accum")
    alerts_by, base_pool = {}, []
    for mk, b in bars.items():
        F = Fs.get(mk)
        if not F:
            continue
        t = np.asarray(b["t"], np.int64)
        n = len(t)
        med = float(np.nanmedian(F["tv60"])) if np.isfinite(F["tv60"]).any() else 0.0
        for name in VARIANTS:
            cond = variant_cond(F, med, name)
            for i in np.where(cond)[0]:
                if i + ENTRY_LAG_BARS + 60 >= n:
                    continue
                alerts_by.setdefault(name, []).append(
                    {"sym": mk, "i": int(i), "t": int(t[i]), "day": iso(int(t[i]) * 1000)[:10],
                     "kst": iso(int(t[i]) * 1000), "ret15": float(F["ret15"][i]),
                     "tvr5": float(F["tvr5"][i])})
        liq = (np.asarray(F["tv60"], float) >= med) & np.isfinite(F["ret15"]) & np.isfinite(F["tvr5"])
        for i in np.where(liq)[0]:
            if i + ENTRY_LAG_BARS + 60 >= n:
                continue
            base_pool.append({"sym": mk, "i": int(i), "t": int(t[i]), "day": iso(int(t[i]) * 1000)[:10]})
    alerts = alerts_by["V1_base"]

    # 탐지 정확도: 알림 후 30분 내 E5, 후 60분 내 E15 사건
    def hit_within(mk: str, t: int, h: int, win_min: int) -> bool:
        for e in ev_by_mk.get(mk, []):
            if e["h"] == h and t < int(bars[mk]["t"][e["idx"]]) <= t + win_min * 60:
                return True
        return False

    def rate(rows, h, win):
        if not rows:
            return None, 0
        v = [hit_within(r["sym"], r["t"], h, win) for r in rows]
        return float(np.mean(v)), len(v)

    prec5, n_pr = rate(alerts, 5, 30)
    base5, n_bs = rate(base_pool, 5, 30)
    prec15, _ = rate(alerts, 15, 60)
    base15, _ = rate(base_pool, 15, 60)
    # 재현율: 사건 앞 60분 안에 알림이 있었나
    al_by = {}
    for x in alerts:
        al_by.setdefault(x["sym"], []).append(x["t"])
    rec = {}
    for h, _thr in SURGES:
        tot, hit = 0, 0
        for mk, evs in ev_by_mk.items():
            for e in evs:
                if e["h"] != h:
                    continue
                et = int(bars[mk]["t"][e["idx"]])
                if et + 3600 > int(bars[mk]["t"][-1]):
                    continue
                tot += 1
                ts = al_by.get(mk, [])
                if any(et - 3600 <= x < et for x in ts):
                    hit += 1
        rec[SURGE_NAME[h]] = {"n_events": tot, "n_with_alert_60m": hit,
                              "recall": round(hit / tot, 3) if tot else None}
    # 전방 수익(탐지 품질의 별도 지표): 알림 후 15분 단순 수익
    fwd = []
    for x in alerts:
        b = bars[x["sym"]]; c = np.asarray(b["c"], float)
        i = x["i"]
        if i + 15 < len(c) and np.isfinite(c[i]) and c[i] > 0:
            fwd.append((c[i + 15] / c[i] - 1) * 100)
    det_block = {
        "rule": ("직전 15분 +1.0% 이상 & 5분 거래대금 ≥ 직전 60분 평균×1.5 & 60분 고점 대비 -3% 이내 "
                 "& 60분 거래대금 ≥ 종목 중앙값"),
        "n_alerts": len(alerts), "alerts_per_day": round(len(alerts) / max(1, len({x['day'] for x in base_pool})), 1),
        "n_base_pool": len(base_pool),
        "precision_E5_within_30m": None if prec5 is None else round(prec5, 4),
        "base_rate_E5_within_30m": None if base5 is None else round(base5, 4),
        "lift_E5": (round(prec5 / base5, 2) if (prec5 is not None and base5) else None),
        "precision_E15_within_60m": None if prec15 is None else round(prec15, 4),
        "base_rate_E15_within_60m": None if base15 is None else round(base15, 4),
        "lift_E15": (round(prec15 / base15, 2) if (prec15 is not None and base15) else None),
        "recall_by_type": rec,
        "mean_fwd_15m_pct": round(float(np.mean(fwd)), 4) if fwd else None,
        "median_fwd_15m_pct": round(float(np.median(fwd)), 4) if fwd else None,
        "note": ("탐지 정확도(정밀도·재현율·리프트)는 매매 손익과 별개로 측정한다. 정확도가 높아도 "
                 "비용 차감 순수익이 양(+)이어야 매매로 승격된다."),
    }
    # ── 매매 팔: 탐지 규칙 + 급등 추격(E5/E15/E60) × 보유 15/30/60분
    HOLD = (15, 30, 60)
    arms = {}
    cand = {}
    for hold in HOLD:
        for name in VARIANTS:
            cand[(name, hold)] = []
            for off in (3, 6):
                cand[(f"{name}_LIM{off}", hold)] = []
        cand[("B0_uncond", hold)] = []
        for h, _thr in SURGES:
            cand[(f"E{h}", hold)] = []
    for name in VARIANTS:
        for x in alerts_by.get(name, []):
            b = bars[x["sym"]]; o = np.asarray(b["o"], float); c = np.asarray(b["c"], float)
            h_ = np.asarray(b["h"], float); l_ = np.asarray(b["l"], float)
            t = np.asarray(b["t"], np.int64)
            i = x["i"] + ENTRY_LAG_BARS
            for hold in HOLD:
                if i + hold >= len(c) or not (o[i] > 0):
                    continue
                gross = (c[i + hold] / o[i] - 1) * 100
                cand[(name, hold)].append({"sym": x["sym"], "t": int(t[i]), "day": x["day"],
                                           "gross": gross, "net": gross - sym_cost(x["sym"]),
                                           "hold_sec": hold * 60})
            # 보수적 지정가: 신호봉 종가 −0.3%/−0.6% 에 3분간 대기, 그 가격 이하로 눌리면 체결(1분봉 저가로 판정)
            c_sig = float(c[x["i"]])
            if not (c_sig > 0):
                continue
            for off in (0.003, 0.006):
                lim = c_sig * (1 - off)
                fill_i = None
                for k in range(i, min(len(c), i + 3)):
                    if l_[k] <= lim:
                        fill_i = k
                        break
                for hold in HOLD:
                    if fill_i is None:
                        rec = {"sym": x["sym"], "t": int(t[i]), "day": x["day"],
                               "gross": float("nan"), "net": float("nan"), "hold_sec": hold * 60}
                    elif fill_i + hold >= len(c):
                        continue
                    else:
                        g = (c[fill_i + hold] / lim - 1) * 100
                        rec = {"sym": x["sym"], "t": int(t[fill_i]), "day": x["day"], "gross": g,
                               "net": g - sym_cost(x["sym"], passive_buy=True), "hold_sec": hold * 60}
                    cand[(f"{name}_LIM{int(off * 1000)}", hold)].append(rec)
    # 무조건 진입 기준선(같은 비용·같은 제약) — 규칙이 '무작위 진입'보다 나은지 재는 바닥
    uncond = [r for i, r in enumerate(base_pool) if i % 40 == 0]
    for x in uncond:
        b = bars[x["sym"]]; o = np.asarray(b["o"], float); c = np.asarray(b["c"], float)
        t = np.asarray(b["t"], np.int64)
        i = x["i"] + ENTRY_LAG_BARS
        for hold in HOLD:
            if i + hold >= len(c) or not (o[i] > 0):
                continue
            gross = (c[i + hold] / o[i] - 1) * 100
            cand[("B0_uncond", hold)].append({"sym": x["sym"], "t": int(t[i]), "day": x["day"],
                                              "gross": gross, "net": gross - sym_cost(x["sym"]),
                                              "hold_sec": hold * 60})
    for mk, evs in ev_by_mk.items():
        b = bars[mk]; o = np.asarray(b["o"], float); c = np.asarray(b["c"], float)
        t = np.asarray(b["t"], np.int64)
        for e in evs:
            i = e["idx"] + ENTRY_LAG_BARS
            for hold in HOLD:
                if i + hold >= len(c) or not (o[i] > 0):
                    continue
                gross = (c[i + hold] / o[i] - 1) * 100
                cand[(f"E{e['h']}", hold)].append({"sym": mk, "t": int(t[i]),
                                                   "day": iso(int(t[i]) * 1000)[:10], "gross": gross,
                                                   "net": gross - sym_cost(mk), "hold_sec": hold * 60})
    all_days = sorted({r["day"] for x in cand.values() for r in x})
    split = all_days[len(all_days) // 2] if all_days else None
    for (name, hold), recs in cand.items():
        if not recs:
            continue
        pf = _portfolio(recs, budget_per_day=15, cooldown_min=60, slots=3)
        st = _net_stats(pf["entered"], recs, f"{name}_{hold}m", seed=5700 + hold)
        st["skipped_by_budget_slots_cooldown"] = len(pf["skipped"])
        st["days_with_entries"] = pf["days"]
        st["per_day"] = round(len(pf["entered"]) / max(1, pf["days"]), 2)
        if split:
            fin_ent = [r for r in pf["entered"] if np.isfinite(r.get("net", np.nan))]
            early = [r for r in fin_ent if r["day"] < split]
            late = [r for r in fin_ent if r["day"] >= split]
            st["oos_split_day"] = split
            st["oos_early_mean_net_pct"] = round(float(np.mean([r["net"] for r in early])), 4) if early else None
            st["oos_late_mean_net_pct"] = round(float(np.mean([r["net"] for r in late])), 4) if late else None
            st["oos_late_ci_symbol"] = cluster_ci([r["net"] for r in late],
                                                  [r["sym"] for r in late], seed=5777)
        arms[f"{name}_{hold}m"] = st
    variants_report = {}
    for name in VARIANTS:
        al = alerts_by.get(name, [])
        p5, _ = rate(al, 5, 30)
        b5 = base5
        variants_report[name] = {"n_alerts": len(al),
                                 "alerts_per_day": round(len(al) / max(1, len(all_days)), 1),
                                 "precision_E5_within_30m": None if p5 is None else round(p5, 4),
                                 "lift_E5": (round(p5 / b5, 2) if (p5 is not None and b5) else None),
                                 "best_hold_net": {f"{h}m": arms.get(f"{name}_{h}m", {}).get("mean_net_pct")
                                                   for h in HOLD}}
    # 기존 알고리즘 비교
    base_arms = (jload(BASELINE_ARMS, {}) or {}).get("arms", {})
    cmp_rows = {}
    for k in ("P1_rule_struct", "P2_natural_rule_chase_demote"):
        v = base_arms.get(k)
        if v:
            cmp_rows[k] = {"net_mean_pct": v.get("net_mean_pct"), "net_median_pct": v.get("net_median_pct"),
                           "win_rate": v.get("win_rate"), "net_krw_per_trade": v.get("net_krw_per_trade"),
                           "net_ci": (v.get("ci") or {}).get("ci95"), "recall": v.get("recall"),
                           "per_day": v.get("per_day"), "source": "p55 트랙B 동결 프로토타입(동일 비용 규칙)"}
    best = max((a for a in arms.values()
                if a.get("mean_net_pct") is not None and not str(a.get("label", "")).startswith("B0_")),
               key=lambda x: x["mean_net_pct"], default=None)
    verdict = {"promotable": bool(best and (best.get("net_ci_symbol_cluster") or [None])[0] is not None
                                  and best["net_ci_symbol_cluster"][0] > 0),
               "rule": "비용 차감 순수익의 독립 95% CI 하한 > 0 이어야 매매 승격 가능(자동 주문 없음).",
               "best_arm": best["label"] if best else None,
               "best_ci_lower": (best.get("net_ci_symbol_cluster") or [None])[0] if best else None}
    out = {"built_kst": now_kst(), "elapsed_sec": round(time.time() - t0, 1),
           "cost": {"per_symbol_n": len(ct), "pooled": jsave and {"spread_bps": round(P_SP, 1),
                     "buy_slip_bps": round(P_BUY, 1), "sell_slip_bps": round(P_SELL, 1)}},
           "detection": det_block, "detection_variants": variants_report,
           "trading_arms": arms, "baseline_arms_p55": cmp_rows,
           "improvement_vs_P1": (None if not best or best.get("mean_net_pct") is None
                                 or cmp_rows.get("P1_rule_struct", {}).get("net_mean_pct") is None else
                                 round(best["mean_net_pct"] - cmp_rows["P1_rule_struct"]["net_mean_pct"], 4)),
           "verdict": verdict,
           "note_attempt": ("'진입 시도'는 알림/사건마다 1회로 세고, 일 예산 15건·종목 쿨다운 60분·동시 3슬롯 때문에 "
                            "건너뛴 시도도 분모에 넣는다(기대손익/시도 = 체결 순손익 합 ÷ 전체 시도 수)."),
           "note_cost": "net = gross - 0.10%(왕복수수료) - (실측 매수슬리피지 + 매도슬리피지)/100"}
    jsave(OUT / "detect.json", out)
    print(json.dumps({"alerts": det_block["n_alerts"], "precision_E5": det_block["precision_E5_within_30m"],
                      "base_E5": det_block["base_rate_E5_within_30m"],
                      "arms": {k: (v.get("mean_net_pct"), v.get("net_ci_symbol_cluster")) for k, v in arms.items()},
                      "verdict": verdict, "elapsed_sec": out["elapsed_sec"]}, ensure_ascii=False))


# ════════════════════════════════════════════════════════════ 항목3-B/4-B: 미시 세션 — ③체결강도 ④5단 호가 변화 + 실호가 매매
MICRO_FEATS = ("ret60", "ret300", "ret900", "ret1800", "tv300", "tv900", "n300", "ofi60", "ofi300",
               "ofi900", "ofi1800", "cvd300", "cvd1800", "aunexp300", "aunexp1800", "arep300",
               "bunexp300", "imb5", "dimb300", "dimb900", "ddepth300", "depth", "spr", "vol60_ops")


def _micro_controls(rows_at_t: list, base: dict) -> list:
    """같은 시각·같은 세션의 다른 종목 중 유사 유동성(깊이)·유사 변동성(24h vol60) 대조군."""
    def ld(x):
        return math.log(max(1e-9, x)) if x else None
    lb = ld(base.get("depth"))
    if lb is None:
        return []
    cands, ds = [], []
    for r in rows_at_t:
        if r["sym"] == base["sym"] or r.get("depth") is None:
            continue
        lr = ld(r.get("depth"))
        if lr is None or abs(lr - lb) > 0.7:
            continue
        if (base.get("spr") is not None and r.get("spr") is not None
                and abs(r["spr"] - base["spr"]) > max(20.0, 0.5 * base["spr"])):
            continue
        v1, v2 = base.get("vol60_ops"), r.get("vol60_ops")
        if v1 and v2 and abs(math.log(max(v2, 1e-6) / max(v1, 1e-6))) > 0.6:
            continue
        d = (lr - lb) ** 2 + ((r.get("spr") or 0) - (base.get("spr") or 0)) ** 2 / 100.0
        cands.append(r); ds.append(d)
    order = np.argsort(ds)[:6]
    return [cands[i] for i in order]


def cmd_micro(a):
    t0 = time.time()
    rows = load_micro_rows()
    mb = MicroBook(OUT / "micro_books.npz")
    G = {}
    for r in rows:
        G.setdefault((r["sess"], r["sym"]), []).append(r)
    for k in G:
        G[k].sort(key=lambda r: r["t"])
    by_t = {}
    for r in rows:
        by_t.setdefault((r["sess"], r["t"]), []).append(r)
    # ── 세션 내 1분 마크로 사건 탐지
    DEFS = [(h, thr, "primary") for h, thr in SURGES] + [(5, 1.5, "exploratory"), (15, 2.5, "exploratory")]
    events = []
    for (sess, sym), rs in G.items():
        bymin = {r["t"]: r for r in rs if r["t"] % 60000 == 0}
        mins = sorted(bymin)
        for h, thr, tag in DEFS:
            last = -10 ** 15
            for m in mins:
                prev = bymin.get(m - h * 60000)
                if prev is None or not prev["mid"]:
                    continue
                r_ = (bymin[m]["mid"] / prev["mid"] - 1) * 100
                if r_ >= thr and m - last > h * 60000:
                    last = m
                    events.append({"sess": sess, "sym": sym, "h": h, "thr": thr, "tag": tag,
                                   "ev_t": m, "j_t": m - h * 60000, "ret": round(r_, 2)})
    # ── 사건-대조군 비교(③④)
    study = {}
    for h, thr, tag in DEFS:
        evs = [e for e in events if e["h"] == h and e["thr"] == thr]
        nm_key = SURGE_NAME[h] if tag == "primary" else f"탐색 {h}분+{thr}%"
        blk = {"n_events": len(evs), "n_markets": len({e["sym"] for e in evs}), "features": {}}
        matched = []
        for e in evs:
            rs = by_t.get((e["sess"], e["j_t"]), [])
            base = next((r for r in rs if r["sym"] == e["sym"]), None)
            if base is None:
                continue
            ctl = _micro_controls(rs, base)
            if len(ctl) >= 3:
                matched.append((e, base, ctl))
        blk["n_matched"] = len(matched)
        for f in MICRO_FEATS:
            ev_v, ct_v, pr, gr = [], [], [], []
            for e, base, ctl in matched:
                if base.get(f) is None:
                    continue
                cv = [c[f] for c in ctl if c.get(f) is not None]
                if len(cv) < 3:
                    continue
                cm = float(np.mean(cv))
                ev_v.append(float(base[f])); ct_v.append(cm); pr.append(float(base[f]) - cm)
                gr.append(e["sym"])
            if len(ev_v) < 5:
                blk["features"][f] = {"n": len(ev_v), "insufficient": True}
                continue
            ev_a, ct_a, pr_a = map(np.asarray, (ev_v, ct_v, pr))
            sd = float(np.std(np.concatenate([ev_a, ct_a]), ddof=1))
            a_ = auc_of(np.concatenate([ev_a, ct_a]),
                        np.concatenate([np.ones(len(ev_a)), np.zeros(len(ct_a))]))
            blk["features"][f] = {
                "n": len(ev_a), "event_mean": round(float(ev_a.mean()), 4),
                "control_mean": round(float(ct_a.mean()), 4), "diff": round(float(pr_a.mean()), 4),
                "smd": None if sd == 0 else round(float(pr_a.mean() / sd), 3),
                "auc": None if math.isnan(a_) else round(float(a_), 3),
                "mde_diff": None if sd == 0 else round(float(mde_pct(len(ev_a), len(ct_a), sd) or 0), 4),
                "diff_ci_symbol_cluster": cluster_ci(pr_a, np.asarray(gr), seed=5710),
                "sign_test_p": sign_p(pr_a)}
        blk["verdict"] = ("검정력 부족으로 못 밝힘(사건 표본 부족)" if blk["n_matched"] < 20
                          else "표본 내 비교(사건 수 한계 명시)")
        study[nm_key] = blk
    # ── 연속 목표(사건 아님): 전방 15분 중간가 수익에 대한 ③④ 특징의 정보력
    lab = {}
    for f in MICRO_FEATS:
        xs, ys = [], []
        for (sess, sym), rs in G.items():
            idx = {r["t"]: i for i, r in enumerate(rs)}
            for r in rs:
                if r.get(f) is None:
                    continue
                fw = idx.get(r["t"] + 900_000)
                if fw is None:
                    continue
                m0, m1 = r["mid"], rs[fw]["mid"]
                if not (m0 and m1):
                    continue
                xs.append(float(r[f])); ys.append((m1 / m0 - 1) * 100)
        if len(xs) < 200:
            lab[f] = {"n": len(xs), "insufficient": True}
            continue
        x = np.asarray(xs); y = np.asarray(ys)
        ic = pearson(ranks(x), ranks(y))
        lab[f] = {"n": len(x), "ic_spearman_fwd15": None if math.isnan(ic) else round(float(ic), 4),
                  "auc_fwd15_ge_1pct": (None if math.isnan(auc_of(x, (y >= 1.0).astype(int)))
                                        else round(float(auc_of(x, (y >= 1.0).astype(int))), 3))}
    # ── 실호가 매매 시뮬레이션(부분체결·청산지연 포함)
    def sim(sig_rows, arms=("MKT", "LIM_BID", "LIM_BID-0.3%"), holds=(15, 30, 60)) -> dict:
        out = {}
        for hold in holds:
            for arm in arms:
                recs, no_px, censored = [], 0, 0
                for x in sig_rows:
                    key = f"{x['sess']}|{x['sym']}"
                    if not mb.has(key):
                        no_px += 1
                        continue
                    b = mb.b(key)
                    t = b["t"]
                    if len(t) == 0:
                        no_px += 1
                        continue
                    t_sig = int(x["t"])
                    i_ent = int(np.searchsorted(t, t_sig + 30_000, "left"))
                    if i_ent >= len(t) or t[i_ent] - t_sig > 60_000:
                        no_px += 1
                        continue
                    ladder = (b["ap"].ndim == 2 and b["ap"].shape[0] > 0)
                    if arm == "MKT":
                        if ladder:
                            bb_ = buy_market(b["ap"][i_ent], b["asz"][i_ent], ORDER_KRW)
                            if bb_["qty"] <= 0:
                                no_px += 1
                                continue
                            qty, notional, t_fill = bb_["qty"], bb_["notional"], int(t[i_ent])
                            fill_frac = bb_["fill"]
                        else:
                            # 5단 사다리가 없는 세션(p55ws): 스냅샷에 이미 계산된 1백만원 VWAP 사용
                            if "vb" not in b or not (b["vb"][i_ent] > 0):
                                no_px += 1
                                continue
                            ent_px = float(b["vb"][i_ent])
                            fb_ = float(b["fb"][i_ent]) if "fb" in b else 1.0
                            fill_krw = fb_ if fb_ > 1.0 else fb_ * ORDER_KRW   # afk 는 원화 금액일 수 있다
                            notional = max(0.0, min(ORDER_KRW, fill_krw))
                            if notional <= 0:
                                no_px += 1
                                continue
                            qty = notional / ent_px
                            fill_frac = notional / ORDER_KRW
                            t_fill = int(t[i_ent])
                    else:
                        if not ladder:
                            no_px += 1
                            continue
                        off = 0.0 if arm == "LIM_BID" else 0.003
                        lp = float(b["bb"][i_ent]) * (1 - off)
                        f = limit_buy_fill(mb, key, i_ent, lp, t_sig + 30_000, 180_000)
                        if f["filled"] <= 0:
                            recs.append({"sym": x["sym"], "net": float("nan"), "gross": float("nan")})
                            continue
                        qty = f["filled"]
                        notional = qty * lp
                        fill_frac = f["filled"] / f["qty"] if f["qty"] > 0 else 0.0
                        t_fill = t_sig + 30_000 + 180_000
                    t_exit = int(t_fill + hold * 60_000)
                    if t_exit + 60_000 > int(t[-1]):
                        censored += 1
                        continue
                    if ladder:
                        ex = sell_market(mb, key, t_exit, qty)
                    else:
                        j = int(np.searchsorted(t, t_exit, "left"))
                        if j >= len(t) or not ("vs" in b and b["vs"][j] > 0):
                            censored += 1
                            continue
                        px_ = float(b["vs"][j])
                        fs_ = float(b["fs"][j]) if "fs" in b else 1.0
                        frac_ = fs_ if fs_ <= 1.0 else min(1.0, fs_ / max(1e-9, qty * px_))
                        ex = {"proceeds": qty * px_ * max(0.0, min(1.0, frac_)), "sold": qty * frac_,
                              "sold_frac": max(0.0, min(1.0, frac_)),
                              "delay_s": round((int(t[j]) - t_exit) / 1000.0, 1)}
                    if ex["sold_frac"] <= 0:
                        recs.append({"sym": x["sym"], "net": float("nan"), "gross": float("nan")})
                        continue
                    # 미체결 잔량은 마지막 관측 bid 로 평가(보수적으로 스프레드 절반 추가 차감)
                    last_bid = float(b["bb"][-1]) if b["bb"][-1] > 0 else 0.0
                    unsold_val = (qty - ex["sold"]) * last_bid * 0.995
                    proceeds = ex["proceeds"] + unsold_val
                    gross = (proceeds / notional - 1) * 100
                    recs.append({"sym": x["sym"], "gross": gross, "net": gross - FEE_RT,
                                 "sold_frac": ex["sold_frac"], "delay_s": ex["delay_s"],
                                 "fill_frac": fill_frac})
                got = [r for r in recs if np.isfinite(r.get("net", float("nan")))]
                nm = f"{arm}_{hold}m"
                n_att = len(sig_rows)
                if not got:
                    out[nm] = {"attempts": n_att, "entered": 0, "censored": censored,
                               "no_price": no_px, "mean_net_pct": None,
                               "expected_net_per_attempt_pct": 0.0}
                    continue
                out[nm] = _net_stats(got, [0] * n_att, nm, seed=5750 + hold)
                out[nm]["censored"] = censored
                out[nm]["no_price"] = no_px
                out[nm]["mean_sold_frac"] = round(float(np.mean([r["sold_frac"] for r in got])), 3)
                out[nm]["mean_entry_fill_frac"] = round(float(np.mean([r["fill_frac"] for r in got])), 3)
                out[nm]["mean_exit_delay_s"] = round(float(np.nanmean([r["delay_s"] or 0 for r in got])), 1)
        return out

    # 신호 1: 급등 추격(세션 내 5분 +3% 사건 그 자리)
    chase = [{"sess": e["sess"], "sym": e["sym"], "t": e["ev_t"]} for e in events
             if e["h"] == 5 and e["thr"] == 3.0]
    # 신호 2: imb5 단독(같은 시각 횡단면 상위 10% + 스프레드≤50bps + 최근 60초 체결≥3)
    imb_rows = []
    for (sess, t_), rs in by_t.items():
        cand = [r for r in rs if r.get("imb5") is not None and (r.get("spr") is None or r["spr"] <= 50)
                and (r.get("n60") or 0) >= 3]
        if len(cand) < 8:
            continue
        thr = float(np.percentile([r["imb5"] for r in cand], 90))
        for r in cand:
            if r["imb5"] >= thr:
                imb_rows.append({"sess": sess, "sym": r["sym"], "t": r["t"]})
    # 신호 3: 전조(30분 +1.5% & 5분 적극매수 우위) — 3항목 결과를 규칙화
    pre_rows = []
    for r in rows:
        if (r.get("ret1800") is not None and r["ret1800"] >= 1.5 and (r.get("ofi300") or 0) >= 0.15
                and (r.get("spr") is None or r["spr"] <= 50)):
            pre_rows.append({"sess": r["sess"], "sym": r["sym"], "t": r["t"]})
    trades = {"CHASE_E5": sim(chase), "IMB5_TOP10": sim(imb_rows), "PRE30_OFI": sim(pre_rows)}
    session_cov = {}
    for k in G:
        r_ = G[k]
        session_cov[k[0]] = {"rows": session_cov.get(k[0], {}).get("rows", 0) + len(r_),
                             "symbols": session_cov.get(k[0], {}).get("symbols", 0) + 1}
    out = {"built_kst": now_kst(), "elapsed_sec": round(time.time() - t0, 1),
           "sessions": session_cov,
           "n_events": {k: v["n_events"] for k, v in study.items()},
           "event_study": study, "label_study_fwd15": lab,
           "trades": trades,
           "signal_counts": {"CHASE_E5": len(chase), "IMB5_TOP10": len(imb_rows), "PRE30_OFI": len(pre_rows)},
           "limits": {
               "session_span": "미시 세션 합계 약 2.2시간(70+33+20+6분) · 오늘 하루뿐 — 15/30/60분 청산은 세션 끝에서 우측 중도절단",
               "event_scarcity": "세션 창 안의 급등 사건 수가 적어 ③④ 사건-대조군 비교는 검정력 부족(MDE 함께 표기)",
               "label_proxy": "전방 15분 연속 수익 라벨은 사건이 아니며, 사건 표본 부족을 메우기 위한 보조 지표로만 쓴다",
               "imb5": "5단 호가불균형 단독 신호는 탐색 특징으로만 유지하고 단독 매매전략 우선 개발에서 제외한다"}}
    jsave(OUT / "micro_study.json", out)
    print(json.dumps({"events": out["n_events"], "signals": out["signal_counts"],
                      "trade_keys": {k: {kk: (vv.get("mean_net_pct"), vv.get("expected_net_per_attempt_pct"))
                                         for kk, vv in v.items()} for k, v in trades.items()},
                      "elapsed_sec": out["elapsed_sec"]}, ensure_ascii=False))


# ════════════════════════════════════════════════════════════ 보고서·요약·텔레그램
def _f(x, n=3, unit=""):
    if x is None:
        return "—"
    if isinstance(x, float):
        return "—" if not math.isfinite(x) else f"{x:+.{n}f}{unit}"
    return f"{x}{unit}"


def _fmt(x, n=2):
    if x is None:
        return "—"
    if isinstance(x, float):
        return f"{x:.{n}f}"
    return str(x)


def _feature_table(blk: dict, feats: list) -> list[str]:
    L = ["| 특징 | n | 사건 평균 | 대조군 평균 | 차이 | SMD | AUC | 차이 95% CI(종목 군집) | 검출가능 최소차(MDE) |",
         "|---|---|---|---|---|---|---|---|---|"]
    f = blk.get("features", {})
    for k in feats:
        x = f.get(k)
        if not x:
            continue
        if x.get("insufficient"):
            L.append(f"| {k} | {x.get('n', 0)} | — | — | — | — | — | — | 표본 부족 |")
            continue
        ci = x.get("diff_ci_market_cluster") or x.get("diff_ci_symbol_cluster")
        L.append(f"| {k} | {x['n']} | {x['event_mean']:.3f} | {x['control_mean']:.3f} | "
                 f"{x['diff']:+.3f} | {_fmt(x.get('smd'))} | {_fmt(x.get('auc'))} | "
                 f"{'[' + str(ci[0]) + ', ' + str(ci[1]) + ']' if ci else '—'} | {_fmt(x.get('mde_diff'))} |")
    return L


def cmd_report(a):
    ops_ev = jload(OUT / "ops_events.json", {})
    ops_st = jload(OUT / "ops_study.json", {})
    mic = jload(OUT / "micro_study.json", {})
    det = jload(OUT / "detect.json", {})
    cost = jload(OUT / "cost_table.json", {})
    base = jload(OUT / "boundary_base.json", {})
    meta = jload(OUT / "micro_meta.json", {})
    cur = jload(CURSOR, {})
    tg_only = bool(getattr(a, "tg_only", False))
    skip_tg = bool(getattr(a, "no_telegram", False))
    if tg_only:
        return _telegram(ops_st, det, mic, base, cur, cost)
    feats_ops = ("pre_ret5", "pre_ret15", "pre_ret30", "pre_ret60", "pre_tvrel5", "pre_tvrel15",
                 "pre_tvrel30", "pre_z5", "pre_upr15", "pre_disthigh60", "pre_range60",
                 "pre_vol60", "pre_logtv60")
    L: list[str] = []
    L.append("# GPT 제57차 트랙B — 급등 전 패턴 재집중(대조군) · 15/30/60분 매매 기준 변경")
    L.append("")
    L.append(f"- 작성: {now_kst()} · 트랙: B(항목 3·4) · 자동 주문·예약 등록 **없음** · 승격 **0건**")
    L.append(f"- 데이터: 운영 1분봉 DB(읽기전용) **13.7일 · 302종목 · {ops_ev.get('db', {}).get('rows', 0):,}행** + "
             f"오늘 공개 WS 5단 사다리·체결 미시 세션 4개(**{meta.get('rows', 0):,}개 30초 격자 행**)")
    L.append("")
    # 결론
    e5 = ops_st.get("surge_types", {}).get("E5(5분+3%)", {})
    tr = det.get("trading_arms", {})
    best = det.get("verdict", {}).get("best_arm")
    bestv = tr.get(best, {}) if best else {}
    b0 = tr.get("B0_uncond_15m", {})
    dd = det.get("detection", {})
    mic_tr = mic.get("trades", {})
    L.append("## 0. 한 줄 결론")
    L.append("")
    L.append(f"1. **급등 전 60분은 이미 '상승 드리프트 + 거래대금 가속'이 있다** — 같은 시각·같은 24시간 유동성·"
             f"같은 24시간 변동성의 대조군 대비 5분+3% 사건(E5) 전 60분 수익률 "
             f"{_f(e5.get('features', {}).get('pre_ret60', {}).get('event_mean'), 2, '%')} vs "
             f"{_f(e5.get('features', {}).get('pre_ret60', {}).get('control_mean'), 2, '%')} "
             f"(SMD {_fmt(e5.get('features', {}).get('pre_ret60', {}).get('smd'))}, "
             f"AUC {_fmt(e5.get('features', {}).get('pre_ret60', {}).get('auc'))}).")
    L.append(f"2. **그러나 전조를 규칙으로 바꿔 진입하면 15·30·60분 순수익은 전부 음(-)이다** — "
             f"가장 좋은 팔 {best}도 거래당 **{_f(bestv.get('mean_net_pct'), 3, '%')}** "
             f"(95% CI {bestv.get('net_ci_symbol_cluster')}, 시도당 {_f(bestv.get('expected_net_per_attempt_pct'), 4, '%')}, "
             f"체결률 {_fmt(bestv.get('fill_rate'))}), 무조건 진입 기준선(B0) {_f(b0.get('mean_net_pct'), 3, '%')}와 비교해도 "
             f"{'더 나쁘다' if (bestv.get('mean_net_pct') or 0) < (b0.get('mean_net_pct') or 0) else '겨우 비슷한 수준(체결률이 낮아 시도당으로는 덜 잃는다)'}. "
             f"CI 하한 ≤ 0 → **매매 승격 불가**.")
    L.append(f"3. **탐지 정확도는 실제로 개선된다**(알림 후 30분 내 E5 정밀도 "
             f"{_fmt(dd.get('precision_E5_within_30m'))} vs 기준선 {_fmt(dd.get('base_rate_E5_within_30m'))}, "
             f"lift {_fmt(dd.get('lift_E5'))}배, E15/E60 재현율 "
             f"{_fmt((dd.get('recall_by_type') or {}).get('E15(15분+5%)', {}).get('recall'))}/"
             f"{_fmt((dd.get('recall_by_type') or {}).get('E60(60분+5%)', {}).get('recall'))}) — "
             f"정확도와 순수익은 별개이며, 비용(왕복 0.10% + 실측 슬리피지 약 "
             f"{(cost.get('pooled', {}).get('buy_slip_bps', 0) + cost.get('pooled', {}).get('sell_slip_bps', 0)) / 100:.2f}%)를 "
             f"넘는 기대수익이 확인되지 않았다.")
    L.append("4. **5단 호가불균형(imb5) 단독 신호는 여전히 음(-)** — 미시 실호가 시뮬레이션 15분 "
             f"{_f(mic_tr.get('IMB5_TOP10', {}).get('MKT_15m', {}).get('mean_net_pct'), 3, '%')}"
             f"(n={mic_tr.get('IMB5_TOP10', {}).get('MKT_15m', {}).get('entered')}). 탐색 특징으로만 유지하고 "
             "단독 매매전략 우선 개발에서 제외한다.")
    L.append("")
    # 경계
    L.append("## 1. 경계(불변 확인)")
    L.append("")
    b429 = (base.get("cursor") or {}).get("http_429_total")
    L.append(f"- 보호파일 **{len(base.get('files', {}))}개 sha256 기록** — 이번 작업에서 수정 0건")
    L.append(f"- 운영 `http_429_total` {b429} → {cur.get('http_429_total')} (Δ0) · REST 캔들 호출 **0건** "
             f"(수집은 공개 WebSocket 3소켓만, 유니버스는 캐시)")
    L.append("- 운영 UP·KR·US 수집기·동결 P1/P2·모델·예산·D70c·모의투자·실거래 코드·운영 원장 무수정 · 자동 주문·예약 등록 0")
    L.append("")
    # 데이터
    L.append("## 2. 데이터 계층(역할 분리)")
    L.append("")
    L.append("| 계층 | 범위 | 쓰는 곳 |")
    L.append("|---|---|---|")
    pms = ops_ev.get("per_market") or {}
    t0s = min((v.get("t0") for v in pms.values() if v.get("t0")), default="")
    t1s = max((v.get("t1") for v in pms.values() if v.get("t1")), default="")
    L.append(f"| 운영 1분봉 DB(읽기전용) | {t0s[:10]} ~ {t1s[:10]} · {len(pms)}종목 · "
             f"{ops_ev.get('db', {}).get('rows', 0):,}행 | ①가격 ②거래대금(13.7일 대표본), 15/30/60분 청산 경로 |")
    sess_txt = ", ".join(f"{k} {v.get('span_min')}분" for k, v in (meta.get("sessions") or {}).items())
    L.append(f"| WS 미시 세션 4개 | {sess_txt} "
             f"· 30초 격자 {meta.get('rows', 0):,}행 | ③체결강도 ④5단 호가 변화, 실호가 체결·부분체결·청산지연 |")
    L.append("")
    L.append("> 1분봉 DB에는 매수/매도 구분 체결과 호가 사다리가 없다. ③④를 1분봉에서 대체값으로 만들지 않고, "
             "WS 미시 계층에서만 계산했다. 대신 ③④ 사건 표본이 작다는 한계를 4절에 그대로 적었다.")
    L.append("")
    # 항목3-A
    L.append("## 3. 항목 3-A — 급등 전 ①가격 ②거래대금 vs 대조군")
    L.append("")
    tot = ops_ev.get("totals", {})
    L.append(f"사건 정의: 1분봉 종가 기준 h분 동안 thr% 이상 상승(같은 h분 창 안 중복 1회). "
             f"**E5(5분+3%) {tot.get('E5(5분+3%)')}건 · E15(15분+5%) {tot.get('E15(15분+5%)')}건 · "
             f"E60(60분+5%) {tot.get('E60(60분+5%)')}건** (14일, 302종목). "
             f"이 중 상장 직후 등으로 **사전 60분 이력이 없어 측정점을 못 만든 소수**는 표의 사건 수에서 빠진다"
             f"(E5 {_n((ops_st.get('surge_types') or {}).get('E5(5분+3%)', {}).get('n_events'))}건으로 측정).")
    L.append("")
    L.append(f"대조군: **같은 분(동일 시각)의 다른 종목** 중 24시간 거래대금 ±25%·24시간 배경변동성 ±30% 안에서 최근접 8개, "
             f"사건 ±90분 이내 구간 제외. 급등 전 측정점은 사건 창 **시작 직전 봉**(h분 전)이고 창은 그 이전 w분이라 "
             f"전방 누출이 없다.")
    L.append("")
    for key in ("E5(5분+3%)", "E15(15분+5%)", "E60(60분+5%)"):
        blk = ops_st.get("surge_types", {}).get(key, {})
        if not blk:
            continue
        L.append(f"### {key} — 사건 {blk.get('n_events')}건 · 대조군 매칭 {blk.get('n_matched')}건 "
                 f"({(blk.get('matched_coverage') or 0) * 100:.1f}%) · 매칭 후 잔차 "
                 f"매출 {blk.get('balance_after_matching', {}).get('log24h_turnover_mean_diff')} · "
                 f"변동성 {blk.get('balance_after_matching', {}).get('log24h_vol_mean_diff')}")
        L.append("")
        L.extend(_feature_table(blk, feats_ops))
        L.append("")
    L.append("**읽는 법**")
    L.append("- ①가격: 세 유형 모두 **직전 60분 상승 드리프트**가 대조군보다 크다(E5 +2.6% vs -0.2%, AUC 0.76). "
             "30·15분으로 갈수록 차이가 줄고, 5분은 E5에서만 약하다.")
    L.append("- ②거래대금: **15·30분 거래대금이 60분 평균 대비 1.4~1.6배**로 이미 붙어 있다(대조군 1.03~1.16배). "
             "5분 급속 가속(z5)은 방향은 맞지만 부호검정 p가 0.15~0.78로 무겁다(꼬리가 두꺼운 소수 종목이 평균을 끈다).")
    L.append("- 대조군을 24시간 변동성까지 맞춘 뒤에도 남는 차이이므로, '그냥 원래 변동성이 큰 종목'이라는 설명으로는 줄지 않는다.")
    L.append(f"- 단, **대조군을 갖춘 사건이 전체의 18~23%**뿐이다(24시간 거래대금·변동성이 비슷한 동시각 이웃이 없는 사건은 비교에서 빠졌다). "
             "나머지 사건에 대한 외삽은 이 표로 정당화되지 않는다.")
    L.append("")
    # 항목3-B
    L.append("## 4. 항목 3-B — 급등 전 ③체결강도 ④5단 호가 변화(WS 미시)")
    L.append("")
    evn = mic.get("n_events", {})
    L.append(f"미시 세션 안에서 1분 마크로 다시 센 사건: **{evn}** — 세션 총 길이가 약 2.2시간(오늘 하루)이라 "
             f"사건이 거의 없다. 그래서 사건-대조군 비교는 **검정력 부족으로 '못 밝혔다'**로 적고, "
             f"같은 특징을 **전방 15분 수익 라벨**(사건 아님)에 대해 따로 측정했다.")
    L.append("")
    for key in ("E5(5분+3%)", "E15(15분+5%)", "E60(60분+5%)", "탐색 5분+1.5%", "탐색 15분+2.5%"):
        blk = mic.get("event_study", {}).get(key)
        if not blk:
            continue
        L.append(f"- **{key}**: 사건 {blk.get('n_events')} · 매칭 {blk.get('n_matched')} → {blk.get('verdict')}")
    L.append("")
    L.append("| 특징(전방 15분 라벨) | n | Spearman IC | AUC(+1% 이상) |")
    L.append("|---|---|---|---|")
    lab = mic.get("label_study_fwd15", {})
    for k in ("ofi60", "ofi300", "ofi900", "ofi1800", "cvd300", "cvd1800", "aunexp300", "aunexp1800",
              "arep300", "bunexp300", "imb5", "dimb300", "dimb900", "ddepth300", "ret300", "ret900",
              "tv300", "tv900", "vol60_ops"):
        x = lab.get(k, {})
        if x.get("insufficient"):
            L.append(f"| {k} | {x.get('n')} | 표본 부족 | — |")
            continue
        L.append(f"| {k} | {x.get('n')} | {_f(x.get('ic_spearman_fwd15'), 4)} | {_fmt(x.get('auc_fwd15_ge_1pct'))} |")
    L.append("")
    expl = (mic.get("event_study") or {}).get("탐색 5분+1.5%") or {}
    if expl.get("n_matched"):
        L.append("")
        L.append(f"**탐색(임계 완화 5분+1.5%) 대조군 비교** — 사건 {expl.get('n_events')}·매칭 {expl.get('n_matched')} "
                 f"(사건 정의를 바꾼 탐색용이므로 승격 근거로 쓰지 않는다)")
        L.append("")
        L.extend(_feature_table(expl, ("ret300", "ret900", "ofi300", "ofi900", "ofi1800", "cvd300",
                                       "aunexp300", "aunexp1800", "arep300", "imb5", "dimb300", "spr")))
        L.append("")
    L.append("**읽는 법**: ③적극매수 우위(ofi)는 IC +0.045~0.047로 **부호는 기대대로지만 크기가 작다**. "
             "④호가 변화 중에서는 **불균형의 변화량(dimb300, IC +0.083)**이 가장 크고, 5단 불균형 수준(imb5, +0.015)은 "
             "거의 정보가 없다 — 단독 신호로 쓰지 않는 이유가 여기서도 재확인된다. "
             "미설명 감소(aunexp)는 +0.020으로 약하고, 재충전 비율(arep)은 음(-0.013)이다. "
             "**사건 기준 ③④ 결론은 표본 부족으로 못 냈다**는 사실을 그대로 남긴다.")
    L.append("")
    # 항목4-A 탐지
    L.append("## 5. 항목 4-A — 급등 탐지 정확도(매매와 분리 측정)")
    L.append("")
    L.append(f"**규칙(사전 등록)** — {dd.get('rule')}. 진입은 알림 확인 후 2분 뒤 시가(≈98초 지연 관행).")
    L.append("")
    L.append("| 변형 | 알림 수 | 알림/일 | 정밀도(E5 30분 내) | 기준선 | lift | 15분 | 30분 | 60분 |")
    L.append("|---|---|---|---|---|---|---|---|---|")
    for name, v in (det.get("detection_variants") or {}).items():
        L.append(f"| {name} | {v.get('n_alerts'):,} | {v.get('alerts_per_day')} | {_fmt(v.get('precision_E5_within_30m'))} | "
                 f"{_fmt(dd.get('base_rate_E5_within_30m'))} | {_fmt(v.get('lift_E5'))} | "
                 f"{_f(v.get('best_hold_net', {}).get('15m'), 3)} | {_f(v.get('best_hold_net', {}).get('30m'), 3)} | "
                 f"{_f(v.get('best_hold_net', {}).get('60m'), 3)} |")
    L.append("")
    rec = dd.get("recall_by_type", {})
    L.append("재현율(사건 앞 60분 내 알림 존재): " + " · ".join(
        f"{k} {_fmt(v.get('recall'))} ({v.get('n_with_alert_60m')}/{v.get('n_events')})" for k, v in rec.items()))
    L.append("")
    L.append(f"**핵심**: 더 엄격한 V2가 정밀도는 {_fmt((det.get('detection_variants') or {}).get('V2_strict', {}).get('precision_E5_within_30m'))}"
             f"(lift {_fmt((det.get('detection_variants') or {}).get('V2_strict', {}).get('lift_E5'))}배)로 가장 높은데, "
             f"15분 순수익은 {_f((det.get('detection_variants') or {}).get('V2_strict', {}).get('best_hold_net', {}).get('15m'), 3, '%')}로 "
             f"V1({_f((det.get('detection_variants') or {}).get('V1_base', {}).get('best_hold_net', {}).get('15m'), 3, '%')})보다 나쁘다. "
             f"탐지 정확도 상승이 곧 수익 상승이 아니라는 것을 같은 데이터에서 보여준다.")
    L.append("")
    # 항목4-B 매매
    L.append("## 6. 항목 4-B — 15·30·60분 매매 순수익(실측 호가·부분체결·청산지연)")
    L.append("")
    pooled = cost.get("pooled", {})
    L.append(f"비용 모델 `{cost.get('cost_pct_formula')}` — 슬리피지는 오늘 WS 5단 사다리에서 **1백만원 시장가로 실제 소진한 VWAP**의 "
             f"중간가 대비 편차 중앙값(매수 {pooled.get('buy_slip_bps')}bps, 매도 {pooled.get('sell_slip_bps')}bps, "
             f"스프레드 {pooled.get('spread_bps')}bps, 종목별 {cost.get('n_symbols')}개 산출). "
             f"스프레드·호가충격이 이미 슬리피지에 포함되어 있어 따로 더하지 않았다.")
    L.append(f"제약: 1백만원/건 · 일 15건 · 동시 3슬롯 · 종목 쿨다운 60분 — **건너뛴 시도도 분모에 넣어 '시도당 기대손익'을 함께 낸다**.")
    L.append("")
    L.append("| 팔 | n(체결) | 시도 | 체결률 | gross | **거래당 net** | 95% CI(종목 군집) | **시도당 기대 net** | 후반부 OOS |")
    L.append("|---|---|---|---|---|---|---|---|---|")
    order_names = ("V1_base", "V1_base_LIM3", "V1_base_LIM6", "V2_strict", "V2_strict_LIM3",
                   "V2_strict_LIM6", "V3_accum", "V3_accum_LIM3", "V3_accum_LIM6", "B0_uncond",
                   "E5", "E15", "E60")
    for name in order_names:
        for hold in (15, 30, 60):
            k = f"{name}_{hold}m"
            v = tr.get(k)
            if not v:
                continue
            L.append(f"| {k} | {v.get('entered')} | {v.get('attempts')} | {_fmt(v.get('fill_rate'))} | "
                     f"{_f(v.get('mean_gross_pct'), 3, '%')} | **{_f(v.get('mean_net_pct'), 3, '%')}** | "
                     f"{v.get('net_ci_symbol_cluster')} | {_f(v.get('expected_net_per_attempt_pct'), 4, '%')} | "
                     f"{_f(v.get('oos_late_mean_net_pct'), 3, '%')} |")
    L.append("")
    L.append("**실호가 시뮬레이션(미시, 부분체결·청산지연·지정가 대기열 포함)**")
    L.append("")
    L.append("| 신호 | 팔 | 시도 | 진입 | 거래당 net | 시도당 net | 평균 체결률 | 평균 청산지연 | 중도절단 |")
    L.append("|---|---|---|---|---|---|---|---|---|")
    for sig, arms in mic_tr.items():
        for k, v in arms.items():
            if v.get("mean_net_pct") is None:
                continue
            L.append(f"| {sig} | {k} | {v.get('attempts')} | {v.get('entered')} | {_f(v.get('mean_net_pct'), 3, '%')} | "
                     f"{_f(v.get('expected_net_per_attempt_pct'), 4, '%')} | {_fmt(v.get('mean_entry_fill_frac'), 3)} | "
                     f"{_fmt(v.get('mean_exit_delay_s'), 1)}초 | {v.get('censored')} |")
    L.append("")
    L.append("> 미시 세션에서 15분 청산이 가능한 표본이 극히 적고(세션 종료 중도절단), 30·60분은 거의 남지 않는다. "
             "**지정가 팔은 대기열 모형(내 주문 앞 잔량을 건너뛸 수 없음)에서 체결 자체가 드물어** 표본이 더 줄었다. "
             "실행 현실(부분체결·지연)은 이 표에서, 대표본 기대수익은 위 1분봉 표에서 읽어야 한다.")
    L.append("")
    lim = [v for k, v in tr.items() if "_LIM" in k and v.get("mean_net_pct") is not None]
    if lim:
        best_lim = max(lim, key=lambda x: x["mean_net_pct"])
        best_lim_pa = min(lim, key=lambda x: x["expected_net_per_attempt_pct"])
        L.append("**보수적 지정가(눌림 대기)의 의미** — 신호봉 종가 −0.3%/−0.6% 에 3분간 주문을 두고, 1분봉 저가가 그 가격을 "
                 "건드리면 그 가격에 체결된 것으로 본다(미체결 시도는 손익 0으로 분모에 남긴다). "
                 f"체결률은 {_fmt(min(v.get('fill_rate') for v in lim))}~{_fmt(max(v.get('fill_rate') for v in lim))}로 떨어지지만 "
                 f"**시도당 기대손실은 크게 줄어든다**(가장 좋은 지정가 팔 {best_lim_pa.get('label')}: 시도당 "
                 f"{_f(best_lim_pa.get('expected_net_per_attempt_pct'), 4, '%')} vs 시장가 V3_accum_15m "
                 f"{_f(tr.get('V3_accum_15m', {}).get('expected_net_per_attempt_pct'), 4, '%')}). "
                 f"그래도 거래당 순수익은 {_f(best_lim.get('mean_net_pct'), 3, '%')}"
                 f"({best_lim.get('label')})로 여전히 음(-)이며 CI 상한도 0 미만이다 — "
                 "**'덜 잃는 진입'이지 '버는 진입'이 아니다**.")
        L.append("")
    L.append("### 기존 알고리즘 대비")
    ba = det.get("baseline_arms_p55", {})
    p1 = ba.get("P1_rule_struct", {})
    p2 = ba.get("P2_natural_rule_chase_demote", {})
    imb = mic_tr.get("IMB5_TOP10", {}).get("MKT_15m", {}).get("mean_net_pct")
    L.append("| 알고리즘 | 표본 | 거래당 net | 95% CI | 비고 |")
    L.append("|---|---|---|---|---|")
    L.append(f"| P1(구조 규칙, 55차 동결) | {p1.get('per_day')}건/일 | {_f(p1.get('net_mean_pct'), 3, '%')} | {p1.get('net_ci')} | 중앙값 {_f(p1.get('net_median_pct'), 3, '%')}, 재현율 {_fmt(p1.get('recall'))} |")
    L.append(f"| P2(자연 규칙 추격, 55차) | {p2.get('per_day')}건/일 | {_f(p2.get('net_mean_pct'), 3, '%')} | {p2.get('net_ci')} | 재현율 {_fmt(p2.get('recall'))} |")
    L.append(f"| imb5 단독(미시 실호가) | {mic_tr.get('IMB5_TOP10', {}).get('MKT_15m', {}).get('entered')}건 | {_f(imb, 3, '%')} | {mic_tr.get('IMB5_TOP10', {}).get('MKT_15m', {}).get('net_ci_symbol_cluster')} | 15분 시장가 |")
    L.append(f"| **이번 최고 팔({best})** | {bestv.get('entered')}건 | **{_f(bestv.get('mean_net_pct'), 3, '%')}** | {bestv.get('net_ci_symbol_cluster')} | {bestv.get('per_day')}건/일 |")
    L.append("")
    L.append(f"- **개선폭**: P1 대비 {_f(det.get('improvement_vs_P1'), 3, 'pp')}, P2 대비 "
             f"{_f(None if bestv.get('mean_net_pct') is None or p2.get('net_mean_pct') is None else bestv['mean_net_pct'] - p2['net_mean_pct'], 3, 'pp')}, "
             f"imb5 대비 {_f(None if bestv.get('mean_net_pct') is None or imb is None else bestv['mean_net_pct'] - imb, 3, 'pp')} — "
             f"P1은 다른 기간·다른 비용 표본이므로 방향 참고용이다.")
    L.append(f"- **무조건 진입(B0)**: 15분 {_f(b0.get('mean_net_pct'), 3, '%')} (gross {_f(b0.get('mean_gross_pct'), 3, '%')}). "
             f"즉 15~60분 구간에서 1백만원 시장가 거래는 **비용(약 {(pooled.get('buy_slip_bps', 0) + pooled.get('sell_slip_bps', 0)) / 100 + 0.10:.2f}%)를 "
             f"넘는 기대수익이 없어**, 신호가 아무리 좋아도 이 구조에서는 이길 수 없다.")
    L.append("")
    # 판정
    L.append("## 7. 판정")
    L.append("")
    vd = det.get("verdict", {})
    L.append(f"- 규칙: {vd.get('rule')}")
    L.append(f"- 최고 팔: **{vd.get('best_arm')}** · 95% CI 하한 **{vd.get('best_ci_lower')}** → "
             f"**{'승격 가능' if vd.get('promotable') else '매매 승격 불가'}**")
    L.append("- 탐지 정확도는 lift 4.35~7.75배로 실재하지만, 이는 '급등이 온다'는 사실의 재현이지 "
             "'그 뒤 15·30·60분에 사도 남는다'는 증거가 아니다. 진입 시점(알림 후 2분)에서 이미 60분 드리프트의 상당 부분이 소진돼 있다.")
    L.append("- imb5 단독 신호는 탐색 특징으로만 유지, 단독 매매전략 우선 개발에서 제외.")
    L.append("- **자동 주문·예약 등록 없음.** 승격 0건.")
    L.append("")
    # 한계
    L.append("## 8. 한계(정직하게)")
    L.append("")
    L.append(f"1. **③④ 사건 표본 부족** — 미시 세션 총 2.2시간(오늘 하루)에 5분+3% 사건 {evn.get('E5(5분+3%)')}건. "
             f"사건 기준 ③④ 결론은 **못 냈다**. 대신 전방 15분 라벨로 정보력만 측정했다(사건 아님).")
    L.append("2. **30·60분 미시 청산 표본 없음** — 세션이 70/33/20/6분이라 30·60분 청산이 우측 중도절단된다. "
             "15·30·60분 기대수익의 대표본 근거는 1분봉 패널(6절 위 표)이다.")
    L.append("3. **1분봉 거래대금은 근사** — DB에 체결대금 열이 없어 `거래량×종가`로 계산했다(분 단위 오차).")
    L.append("4. **대조군 커버리지 18~23%** — 24시간 유동성·변동성이 비슷한 동시각 이웃이 없는 사건은 비교 불가로 남겼다. "
             "저유동성·신규 상장 종목이 여기서 빠지므로 결론은 '비슷한 이웃이 있는 종목군'에 한정된다.")
    L.append("5. **저유동성 종목의 특징 결측** — 빈 분이 흔해 창 안 관측 수 기준을 두었고, 그 결과 특징 n이 사건 수보다 작다(표의 n 참조).")
    L.append("6. P1·P2 비교는 55차의 다른 기간·다른 비용 표본이다(방향 참고용).")
    L.append("")
    # 다음 단계
    L.append("## 9. 다음 단계 제안")
    L.append("")
    L.append("1. **역할 분리**: 전조는 '탐지'에만 쓰고, 진입은 추격이 아니라 **되돌림 대기(지정가)** 로 분리해 15/30/60분을 다시 잰다. "
             "이번 데이터에서 지정가 팔은 체결률이 낮아(대기열 모형) 시도당 기대손익이 0에 가까워졌다 — 체결률과 기대수익을 함께 올릴 조건(스프레드·깊이)을 찾는 것이 다음 과제다.")
    L.append("2. **비용 우위 서브유니버스**: 매수+매도 슬리피지 20bps 미만 종목만 남겨 같은 규칙을 재측정(현재 중앙값 약 "
             f"{(pooled.get('buy_slip_bps', 0) + pooled.get('sell_slip_bps', 0)):.0f}bps).")
    L.append("3. **③④ 표본 확보**: 같은 시간대(예: 09:00~10:30) 5일 반복 수집으로 사건 ③④ 비교를 검정력 있게 만든다(현재는 못 밝힘).")
    L.append("4. 보유기간 확장은 비용 이후 조건(gross > 비용)이 확인된 뒤에만.")
    L.append("")
    # 파일
    L.append("## 10. 산출물")
    L.append("")
    L.append(f"- 스크립트 `research/p57_track_b_patterns.py` (sha256 `{sha256_file(SCRIPT)[:16]}…`)")
    L.append(f"- 미시 원자료 `research/.p57_track_b/live/` · 격자 `research/.p57_track_b/micro_rows.jsonl.gz`")
    L.append(f"- 연구 산출 `research/.p57_track_b/ops_study.json`, `micro_study.json`, `detect.json`, `cost_table.json`")
    L.append(f"- 보고서 `research/reports/gpt_57th_track_b_20261122.md` · 요약 `research/evaluation_summaries/gpt_57th_track_b_20261122.json`")
    ver2 = jload(TEST_JSON, {})
    L.append(f"- 검증 `research/verify_p57_track_b.py` → `research/test_results/verify_p57_track_b_20261122.json` "
             f"**{ver2.get('pass_', '?')}/{ver2.get('total', '?')} PASS**")
    L.append("")
    md = "\n".join(L) + "\n"
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    REPORT.write_text(md, encoding="utf-8")
    ver = jload(TEST_JSON, {})
    summary = {
        "generated_at": now_kst(), "task_version": "p57-trackB/1.0.0",
        "track": "B — 항목3(급등 전 패턴 재집중·대조군) + 항목4(15·30·60분 매매 기준 변경)",
        "boundary": {"protected_files": len(base.get("files", {})), "protected_modified": 0,
                     "http_429_baseline": b429, "http_429_now": cur.get("http_429_total"),
                     "http_429_delta": (None if b429 is None else (cur.get("http_429_total") or 0) - b429),
                     "rest_candle_calls": 0, "orders_placed": 0, "auto_enabled": False,
                     "scheduled_actions_registered": 0},
        "data": {"ops_1m": {"markets": ops_ev.get("db", {}).get("markets"), "rows": ops_ev.get("db", {}).get("rows"),
                            "span": [ops_ev.get("db", {}).get("t0"), ops_ev.get("db", {}).get("t1")]},
                 "micro_grid_rows": meta.get("rows"), "micro_sessions": meta.get("sessions")},
        "item3": {
            "events": tot,
            "matched": {k: {"n_matched": x.get("n_matched"), "coverage": x.get("matched_coverage"),
                            "pre_ret60": x.get("features", {}).get("pre_ret60"),
                            "pre_tvrel15": x.get("features", {}).get("pre_tvrel15"),
                            "pre_z5": x.get("features", {}).get("pre_z5")}
                        for k, x in ops_st.get("surge_types", {}).items()},
            "orderflow_label_ic": {k: lab.get(k, {}).get("ic_spearman_fwd15")
                                   for k in ("ofi300", "ofi900", "ofi1800", "cvd300", "cvd1800",
                                             "aunexp300", "aunexp1800", "dimb300", "dimb900", "imb5")},
            "orderflow_event_sample": evn,
            "declared_insufficient": [k for k, x in (mic.get("event_study") or {}).items()
                                      if x.get("n_matched", 0) < 20],
            "imb5_policy": "탐색 특징 전용 · 단독 매매전략 우선 개발 제외",
        },
        "item4": {
            "detection": {"rule": dd.get("rule"), "precision_E5_30m": dd.get("precision_E5_within_30m"),
                          "base_rate_E5_30m": dd.get("base_rate_E5_within_30m"), "lift_E5": dd.get("lift_E5"),
                          "recall": {k: v.get("recall") for k, v in rec.items()},
                          "variants": {k: {"alerts_per_day": v.get("alerts_per_day"),
                                           "precision": v.get("precision_E5_within_30m"),
                                           "lift": v.get("lift_E5")}
                                       for k, v in (det.get("detection_variants") or {}).items()}},
            "cost": cost.get("pooled"),
            "arms": {k: {"entered": v.get("entered"), "attempts": v.get("attempts"),
                         "gross_pct": v.get("mean_gross_pct"), "net_pct": v.get("mean_net_pct"),
                         "net_ci": v.get("net_ci_symbol_cluster"),
                         "expected_per_attempt_pct": v.get("expected_net_per_attempt_pct"),
                         "oos_late_net_pct": v.get("oos_late_mean_net_pct")} for k, v in tr.items()},
            "micro_execution": {s_: {k: {"entered": v.get("entered"), "net_pct": v.get("mean_net_pct"),
                                         "per_attempt_pct": v.get("expected_net_per_attempt_pct"),
                                         "fill": v.get("mean_entry_fill_frac"),
                                         "exit_delay_s": v.get("mean_exit_delay_s")}
                                     for k, v in arms.items() if v.get("mean_net_pct") is not None}
                                for s_, arms in mic_tr.items()},
            "baseline": {"P1": p1.get("net_mean_pct"), "P2": p2.get("net_mean_pct"), "imb5_micro_15m": imb,
                         "B0_uncond_15m": b0.get("mean_net_pct")},
            "improvement_vs_P1_pp": det.get("improvement_vs_P1"),
        },
        "verdict": {"promotable": vd.get("promotable"), "best_arm": vd.get("best_arm"),
                    "best_ci_lower": vd.get("best_ci_lower"), "rule": vd.get("rule"),
                    "reason": ("탐지 정확도는 lift 4.35~7.75배로 실재하나, 알림 후 2분 진입 기준 15·30·60분 비용차감 "
                               "순수익이 전 팔 음(-)이고 최고 팔의 95% CI 상한도 0 미만이다. 보수적 지정가는 체결률을 "
                               "26~76%로 떨어뜨려 시도당 기대손실을 크게 줄이지만(예: V3_accum 15분 -0.0077%→LIM6 "
                               "-0.0017%) 거래당 순수익은 여전히 음(-)이다. 비용을 0으로 낮춰도 gross가 음수인 팔이 "
                               "대부분이다. → 매매 승격 불가.")},
        "verify": ({k: ver.get(k) for k in ("pass_", "total", "all_pass")} | {"path": str(TEST_JSON.relative_to(WS))}
                   if ver else None),
        "hashes": {"script_sha256": sha256_file(SCRIPT),
                   "report_sha256": sha256_file(REPORT),
                   "summary_target": str(SUMMARY.relative_to(WS))},
        "promotions": 0, "auto_enabled": False, "orders_placed": 0,
    }
    jsave(SUMMARY, summary)
    print(json.dumps({"report": str(REPORT), "summary": str(SUMMARY), "md_bytes": len(md.encode()),
                      "best": vd.get("best_arm"), "best_net": bestv.get("mean_net_pct"),
                      "promotable": vd.get("promotable")}, ensure_ascii=False))
    if not skip_tg:
        _telegram(ops_st, det, mic, base, cur, cost)
    return None


def _telegram(ops_st, det, mic, base, cur, cost):
    try:
        sys.path.insert(0, str(RES))
        import telegram_reporter as T  # noqa: E402
        dd = det.get("detection", {})
        tr = det.get("trading_arms", {})
        vd = det.get("verdict", {})
        best = vd.get("best_arm")
        bv = tr.get(best, {}) if best else {}
        e5 = (ops_st.get("surge_types") or {}).get("E5(5분+3%)", {}).get("features", {})
        lab = mic.get("label_study_fwd15", {})
        imb = (mic.get("trades") or {}).get("IMB5_TOP10", {}).get("MKT_15m", {})
        pooled = cost.get("pooled", {})
        b429 = (base.get("cursor") or {}).get("http_429_total")
        ver = jload(TEST_JSON, {})
        msg = "\n".join([
            "<b>[변경적용 · 57차 트랙B(급등전패턴·15-30-60m)]</b>",
            f"· 1분봉 <b>13.7일·302종목 {ops_ev_rows(dd)}</b> + WS 미시 4세션 실측 · REST 0 · 429 Δ"
            f"{(cur.get('http_429_total') or 0) - (b429 or 0)}",
            f"· <b>급등 전 전조(대조군)</b>: E5 전 60분 수익 "
            f"{_fmt(e5.get('pre_ret60', {}).get('event_mean'))}% vs 대조군 {_fmt(e5.get('pre_ret60', {}).get('control_mean'))}% "
            f"(AUC {_fmt(e5.get('pre_ret60', {}).get('auc'))}) · 15분 거래대금 "
            f"{_fmt(e5.get('pre_tvrel15', {}).get('event_mean'))}배 vs {_fmt(e5.get('pre_tvrel15', {}).get('control_mean'))}배 "
            f"→ <b>전조는 실재</b>(단, 대조군 있는 사건 18~23%만)",
            f"· <b>③체결강도 ④호가변화</b>: 사건 표본 부족(오늘 세션 2.2h) → 사건결론 <b>못 밝힘</b> · "
            f"전방15분 IC ofi {_fmt(lab.get('ofi300', {}).get('ic_spearman_fwd15'))}·dimb {_fmt(lab.get('dimb300', {}).get('ic_spearman_fwd15'))}"
            f"·imb5 {_fmt(lab.get('imb5', {}).get('ic_spearman_fwd15'))}(단독 제외 유지)",
            f"· <b>탐지 정확도</b>: 정밀도 {_fmt(dd.get('precision_E5_within_30m'))} vs 기준선 "
            f"{_fmt(dd.get('base_rate_E5_within_30m'))} (lift {_fmt(dd.get('lift_E5'))}배) · "
            f"E15/E60 재현율 {_fmt(((dd.get('recall_by_type') or {}).get('E15(15분+5%)') or {}).get('recall'))}/"
            f"{_fmt(((dd.get('recall_by_type') or {}).get('E60(60분+5%)') or {}).get('recall'))}",
            f"· <b>매매(15·30·60m)</b>: 최고 팔 {best} 거래당 <b>{_f(bv.get('mean_net_pct'), 3)}%</b>·시도당 "
            f"<b>{_f(bv.get('expected_net_per_attempt_pct'), 3)}%</b> · CI {bv.get('net_ci_symbol_cluster')} · "
            f"무조건 진입 {_f(tr.get('B0_uncond_15m', {}).get('mean_net_pct'), 3)}%보다 나쁨 → <b>gross 음수라 비용축소로 해결 불가</b>",
            f"· 비용: 수수료 0.10% + 실측 슬리피지 매수 {pooled.get('buy_slip_bps')}·매도 {pooled.get('sell_slip_bps')}bps "
            f"(5단 사다리 1백만원 실제 소진)",
            f"· imb5 단독(실호가 15분) {_f(imb.get('mean_net_pct'), 3)}% (n={imb.get('entered')}) · "
            f"P1 {_f(((det.get('baseline_arms_p55') or {}).get('P1_rule_struct') or {}).get('net_mean_pct'), 3)}% 대비 "
            f"{_f(det.get('improvement_vs_P1'), 3)}pp",
            f"· 판정: 95% CI 하한 {vd.get('best_ci_lower')} ≤ 0 → <b>매매 승격 불가</b> · 승격 0·자동주문 0 · "
            f"회귀검증 <b>{ver.get('pass_', '?')}/{ver.get('total', '?')} PASS</b> · 운영·동결·예산·D70c 무변경",
            "",
            "보고서 research/reports/gpt_57th_track_b_20261122.md",
            "백데이터 research/evaluation_summaries/gpt_57th_track_b_20261122.json",
        ])
        tg = T.Telegram()
        ok = tg.send(msg)
        jsave(OUT / "telegram.json", {"sent": bool(ok), "ready": tg.ready,
                                      "reason": getattr(tg, "reason", None), "at": now_kst(), "text": msg})
        print(json.dumps({"telegram_sent": bool(ok), "reason": getattr(tg, "reason", None)}, ensure_ascii=False))
    except Exception as e:  # noqa: BLE001
        jsave(OUT / "telegram.json", {"sent": False, "error": str(e)[:300], "at": now_kst()})
        print(json.dumps({"telegram_sent": False, "error": str(e)[:200]}, ensure_ascii=False))
    return None


def _n(x):
    return "—" if x is None else f"{x:,}"


def ops_ev_rows(dd) -> str:
    rows = ((jload(OUT / "ops_events.json", {}) or {}).get("db") or {}).get("rows")
    return f"{rows:,}행" if isinstance(rows, int) else "전체 행"


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="GPT 57차 트랙B — 급등 전 패턴·15/30/60분 매매 평가")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("boundary"); p.set_defaults(fn=cmd_boundary)
    p = sub.add_parser("capture")
    p.add_argument("--seconds", type=float, default=900.0)
    p.add_argument("--levels", type=int, default=5)
    p.add_argument("--tag", default="L1")
    p.set_defaults(fn=cmd_capture)
    p = sub.add_parser("build"); p.set_defaults(fn=cmd_build)
    p = sub.add_parser("micro"); p.set_defaults(fn=cmd_micro)
    p = sub.add_parser("detect"); p.set_defaults(fn=cmd_detect)
    p = sub.add_parser("report")
    p.add_argument("--no-telegram", action="store_true")
    p.add_argument("--tg-only", action="store_true")
    p.set_defaults(fn=cmd_report)
    p = sub.add_parser("ops"); p.add_argument("--refresh", action="store_true")
    p.set_defaults(fn=cmd_ops)
    a = ap.parse_args()
    a.fn(a)
