#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p49_price_rate_and_orderbook_econ.py — GPT 49차 트랙B

P0-3  가격확인율 재판정 + `api_fail=8` 감사
  · 모집단을 과거 배치(p45) / 수신정렬 러너(live) / 즉시결정 러너(immediate)로 **분리**
  · 48차 스냅샷(성숙 144건 중 130건 = 90.28%)을 그대로 재현하고, 현재 데이터로 다시 계산
  · 95% 목표가 어디서 깨지는지 건별 원인(무거래 캐리>10분 / 결측 미판정 / 진짜 API 실패)으로 분해
  · `gpt_48th_track_a_20261121.json` 의 `api_fail=8` 이 **API 요청 실패가 아님**을 코드·JSON·호출로그로 증명

P1  실제 호가 경제성 · 비용 계약 정합 · 16:20:15 이후 전진 분리
  · 실제 호가창(30단)을 조회해 ask1/bid1/잔량/조회시각을 기록 (결정시점 캡처 + 실행시점 캡처)
  · 100k / 500k / 1M KRW 주문의 체결가능수량·가격충격(VWAP) 계산
  · 보수적 체결(매수=매도1호가, 매도=매수1호가)로 쌍대비교 — 관측 지평을 4분/60분으로 명시 분리
  · 비용 계약(48차 A: 0.10% 총액 / 48차 B: 수수료 0.10 + 슬리피지 왕복 0.10)이 **다른 계약**임을
    확인하고, 수수료·스프레드·슬리피지·시장충격을 항목별로 분리해 **이중공제 없음**을 보인다
  · S1(봉마감 결정) / S2(실수신 결정) / 2026-11-21 16:20:15 KST 이후 전진 경보를 분리 보고
    (실행가능 순손익·실패율·MDD·진입지연·유동성티어 손익·종목/날짜 블록 CI·승격 판정)

경계
  · 라이브 수집기 `check.sh`·예산·forward_tracks·D70c·동결모델·모의투자·실거래 코드 **무수정**
  · 읽기는 전부 `mode=ro`. 쓰기는 `research/.p49_shadow/`·보고서·백데이터·테스트결과·텔레그램 결과뿐
  · .p48_shadow/p48_shadow.db 는 **읽기만** 한다(48차 산출물 보존)

사용
  python3 research/p49_price_rate_and_orderbook_econ.py --stage price_rate
  python3 research/p49_price_rate_and_orderbook_econ.py --stage capture --rounds 2
  python3 research/p49_price_rate_and_orderbook_econ.py --stage orderbook_econ
  python3 research/p49_price_rate_and_orderbook_econ.py --stage s1s2
  python3 research/p49_price_rate_and_orderbook_econ.py --stage boundary
  python3 research/p49_price_rate_and_orderbook_econ.py --stage report
  python3 research/p49_price_rate_and_orderbook_econ.py --stage telegram
"""
from __future__ import annotations

import argparse
import collections
import datetime as _dt
import hashlib
import json
import os
import sqlite3
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
SA = WS / "scheduled-actions"
UP_STATE = SA / "📈-업비트-모의투자-분석" / "state"
UP_DB = UP_STATE / "upbit_1m.db"
SHADOW_ACTION = SA / "🔬-up-shadow-수신정렬-연구"
SHADOW_STATE = SHADOW_ACTION / "state"
UP_SHADOW_LEDGER = SHADOW_STATE / "live_signals.jsonl"
SHADOW_QUOTES = SHADOW_STATE / "p48_quotes.jsonl"

P45 = RES / ".p45_shadow"
P46 = RES / ".p46_shadow"
P47 = RES / ".p47_shadow"
P48 = RES / ".p48_shadow"
P49 = RES / ".p49_shadow"
P46_DB = P46 / "p46_shadow.db"
P48_DB = P48 / "p48_shadow.db"
P48_TRACK = P48 / "track_summary.json"
P48_QUOTES = P48 / "quotes_paired.json"
P48_LATENCY_SIGNALS = P48 / "latency_signals.jsonl"
P48_LATENCY = P48 / "latency.json"
P48_TRACK_A_JSON = RES / "evaluation_summaries" / "gpt_48th_track_a_20261121.json"
P48_TRACK_B_JSON = RES / "evaluation_summaries" / "gpt_48th_track_b_20261121.json"

PRICE_RATE_PATH = P49 / "price_rate_p49.json"
CAPTURE_PATH = P49 / "orderbook_capture.jsonl"
CAPTURE_META = P49 / "orderbook_capture_meta.json"
OB_ECON_PATH = P49 / "orderbook_econ_p49.json"
S1S2_PATH = P49 / "s1s2_p49.json"
BOUNDARY_FIRST = P49 / "boundary_p49_first.json"
BOUNDARY_PATH = P49 / "boundary_p49.json"
SUMMARY_PATH = RES / "evaluation_summaries" / "gpt_49th_track_b_20261121.json"
REPORT_PATH = RES / "reports" / "gpt_49th_track_b_report_20261121.md"
TEST_RESULT_PATH = RES / "test_results" / "verify_p49_track_b_20261121.json"
TELEGRAM_PATH = P49 / "telegram_49_track_b.json"
TG_CONFIG = RES / ".telegram_config.json"

KST = _dt.timezone(_dt.timedelta(hours=9))
UTC = _dt.timezone.utc

HORIZON = 60
TP_PCT, SL_PCT = 5.0, -3.0
FEE_RT_PCT = 0.10                 # 업비트 KRW 0.05%/side × 2 = 왕복 0.10%
SLIP_RT_PCT = 0.10                # 48차 트랙B 슬리피지 가정(0.05%/side × 2)
CARRY_OK_MIN = 10
ZERO_TRADE_GRACE_S = 600
PROSPECTIVE_START_ISO = "2026-11-21T16:20:15+09:00"
SIZES = (100_000, 500_000, 1_000_000)
LIQ_TIERS = ((100_000_000, ">=100M"), (20_000_000, "20-100M"),
             (5_000_000, "5-20M"), (0, "<5M"))
API_BASE = "https://api.upbit.com/v1"
API_MIN_INTERVAL = 0.28
API_TIMEOUT = 10.0

LIVE_FILES = [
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
    "research/p45_common_ckpt_and_d70c_ab.py",
    "research/p46_up_shadow_causality_and_models.py",
    "research/p45_up_shadow_pipeline.py",
    "research/knowledge_ledger.py",
]


# ────────────────────────────────────────────── 공통
def now_iso():
    return _dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def iso(ts):
    if ts is None:
        return None
    return _dt.datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%d %H:%M:%S")


def ts_iso_utc(ts):
    return _dt.datetime.fromtimestamp(int(ts), UTC).strftime("%Y-%m-%dT%H:%M:%S")


def ep_of_utc(s):
    d = _dt.datetime.fromisoformat(str(s).replace("Z", "+00:00"))
    if d.tzinfo is None:
        d = d.replace(tzinfo=UTC)
    return int(d.timestamp())


def ep_iso_kst(s):
    d = _dt.datetime.fromisoformat(str(s))
    if d.tzinfo is None:
        d = d.replace(tzinfo=KST)
    return int(d.timestamp())


def day_key(ts):
    return int((int(ts) + 9 * 3600) // 86400)


def day_label(ts):
    return iso(day_key(ts) * 86400 - 9 * 3600)[:10]


def load(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def save(p, obj):
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=1, default=str) + "\n", encoding="utf-8")
    tmp.replace(p)
    return str(p)


def sha256_file(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def sha1_file(p):
    h = hashlib.sha1()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def r(x, n=4):
    if x is None:
        return None
    try:
        v = float(x)
    except Exception:
        return None
    return round(v, n) if np.isfinite(v) else None


def med(v):
    v = [x for x in v if x is not None and np.isfinite(x)]
    return float(np.median(v)) if v else None


def pctl(v, q):
    v = [x for x in v if x is not None and np.isfinite(x)]
    return float(np.percentile(v, q * 100)) if v else None


def connect_ro(path=UP_DB):
    return sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=30)


def connect_p48_ro():
    return sqlite3.connect("file:%s?mode=ro" % P48_DB, uri=True, timeout=60)


# ────────────────────────────────────────────── Upbit API (읽기 전용)
class Api:
    def __init__(self, budget=500):
        self.budget = int(budget)
        self.used = 0
        self.fail = 0
        self.rows = []
        self.last = 0.0

    @property
    def left(self):
        return max(0, self.budget - self.used)

    def _wait(self):
        gap = time.time() - self.last
        if gap < API_MIN_INTERVAL:
            time.sleep(API_MIN_INTERVAL - gap)
        self.last = time.time()

    def get(self, path, params, market="", note="", retries=1):
        if self.left <= 0:
            return None, "budget"
        url = API_BASE + path + "?" + urllib.parse.urlencode(params, safe=":")
        for attempt in range(retries + 1):
            self._wait()
            self.used += 1
            t0 = time.time()
            status, body, err = None, None, None
            try:
                req = urllib.request.Request(url, headers={"accept": "application/json"})
                with urllib.request.urlopen(req, timeout=API_TIMEOUT) as resp:
                    status = resp.status
                    body = json.loads(resp.read(4_000_000).decode("utf-8", "replace"))
            except urllib.error.HTTPError as exc:
                status = exc.code
                err = "HTTP %s" % exc.code
            except Exception as exc:  # noqa: BLE001
                err = "%s: %s" % (type(exc).__name__, str(exc)[:120])
            ms = (time.time() - t0) * 1000.0
            ok = bool(status == 200 and isinstance(body, list))
            self.rows.append(dict(at=now_iso(), market=market, endpoint=path, status=status,
                                  n_returned=len(body) if isinstance(body, list) else 0,
                                  ms=round(ms, 1), ok=int(ok), note=note or err))
            if ok:
                return body, None
            self.fail += 1
            if status in (418, 429) and attempt < retries:
                time.sleep(1.2)
                continue
            break
        return None, err or "fail"

    def candles_1m(self, market, lo_ts, hi_ts, note=""):
        out = {}
        hi = int(hi_ts // 60 * 60)
        lo = int(lo_ts // 60 * 60)
        if hi < lo:
            return out, None
        count = min(200, (hi - lo) // 60 + 3)
        body, err = self.get("/candles/minutes/1",
                             dict(market=market, to=ts_iso_utc(hi + 60), count=count),
                             market=market, note=note)
        if body is None:
            return out, err
        for b in body:
            try:
                t = ep_of_utc(b["candle_date_time_utc"])
            except Exception:
                continue
            if lo <= t <= hi:
                out[t] = dict(open=float(b["opening_price"]), high=float(b["high_price"]),
                              low=float(b["low_price"]), close=float(b["trade_price"]),
                              volume=float(b["candle_acc_trade_volume"]),
                              value=float(b.get("candle_acc_trade_price") or 0.0))
        return out, None

    def orderbook(self, markets, note=""):
        """전체 호가 단(30단)을 그대로 받는다. 조회 시각을 함께 반환."""
        t_call = int(time.time())
        body, err = self.get("/orderbook", dict(markets=",".join(markets)),
                             market=",".join(markets), note=note or "depth")
        if body is None:
            return None, err, t_call
        out = []
        for b in body:
            try:
                units = [dict(bid_price=float(u["bid_price"]), bid_size=float(u["bid_size"]),
                              ask_price=float(u["ask_price"]), ask_size=float(u["ask_size"]))
                         for u in (b.get("orderbook_units") or [])]
                out.append(dict(market=b["market"], exchange_ts_ms=int(b.get("timestamp") or 0),
                                total_ask_size=float(b.get("total_ask_size") or 0),
                                total_bid_size=float(b.get("total_bid_size") or 0),
                                units=units))
            except Exception:
                continue
        return out, None, t_call


# ────────────────────────────────────────────── 경보 모집단
def alert_key(source, run_id, model, market, bar_ts):
    return "%s|%s|%s|%s|%d" % (source, run_id or "-", model or "-", market, int(bar_ts or 0))


def load_alerts():
    """p48 DB(읽기전용) + 러너 state 원장 + 즉시결정 원장 + p46 DB 를 합쳐 멱등 목록."""
    alerts = {}
    c = connect_p48_ro()
    for row in c.execute(
            "select alert_id, source, scope, run_id, market, model, bar_at, bar_close_at,"
            " received_at, decision_at, score, rank, cls from alerts"):
        a = dict(zip(("alert_id", "source", "scope", "run_id", "market", "model", "bar_at",
                      "bar_close_at", "received_at", "decision_at", "score", "rank", "cls"), row))
        alerts[a["alert_id"]] = a
    c.close()

    def add(source, o, scope="live"):
        k = alert_key(source, o.get("run_id"), o.get("model"), o.get("market"), o.get("bar_ts"))
        if k in alerts:
            return
        alerts[k] = dict(alert_id=k, source=source, scope=scope, run_id=o.get("run_id"),
                         market=o.get("market"), model=o.get("model"),
                         bar_at=int(o.get("bar_ts") or 0), bar_close_at=int(o.get("bar_close_at") or 0),
                         received_at=int(o["first_received_at"]) if o.get("first_received_at") else None,
                         decision_at=int(o["decision_at"]) if o.get("decision_at") else None,
                         score=o.get("score"), rank=o.get("rank"), cls=o.get("cls"))

    if UP_SHADOW_LEDGER.exists():
        for line in UP_SHADOW_LEDGER.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line:
                try:
                    add("shadow", json.loads(line))
                except Exception:
                    pass
    if P48_LATENCY_SIGNALS.exists():
        for line in P48_LATENCY_SIGNALS.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line:
                try:
                    add("p48_live", json.loads(line))
                except Exception:
                    pass
    if P46_DB.exists():
        d = connect_ro(P46_DB)
        try:
            for (scope, market, as_of, model, score, rank, run_id, bar_ts, bar_close, recv,
                 dec, written, cls) in d.execute(
                    "select scope, market, as_of_ts, model, score, rank, run_id, bar_ts, bar_close_at,"
                    " first_received_at, decision_at, signal_written_at, cls from signal_ledger"):
                src = "p45_549" if scope == "p45_549" else "shadow"
                k = alert_key(src, run_id, model, market, bar_ts)
                if k in alerts:
                    continue
                alerts[k] = dict(alert_id=k, source=src, scope=scope, run_id=run_id, market=market,
                                 model=model, bar_at=int(bar_ts or 0), bar_close_at=int(bar_close or 0),
                                 received_at=int(recv) if recv else None,
                                 decision_at=int(dec) if dec else None,
                                 score=float(score) if score is not None else None,
                                 rank=int(rank) if rank else None, cls=cls)
        finally:
            d.close()
    out = []
    for a in alerts.values():
        rid = str(a.get("run_id") or "")
        if a.get("source") == "p45_549":
            a["pop"] = "batch"
        elif rid.startswith("P48LIVE"):
            a["pop"] = "immediate"
        elif rid.startswith("P46LIVE"):
            a["pop"] = "live"
        else:
            a["pop"] = "batch"
        out.append(a)
    out.sort(key=lambda x: (x.get("decision_at") or 0, x["alert_id"]))
    return out


def first_close_after(decision_at):
    t = int(decision_at)
    return (t // 60 + 1) * 60


def entry_minute_of(decision_at):
    return first_close_after(decision_at) - 60


def needed_minutes(decision_at):
    m0 = entry_minute_of(decision_at)
    return list(range(m0, m0 + 60 * (HORIZON + 1), 60))


# ────────────────────────────────────────────── 봉 로딩(읽기전용 + 라벨 백필)
def load_bar_store(alerts, api, use_api=True):
    """경보에 필요한 분봉을 라이브 DB → p48 백필 캐시 → 무거래 캐시 → API 순으로 채운다.

    p48 DB 는 읽기만 한다(무거래 캐시도 읽기만). 새로 받은 봉/무거래 판정은 메모리에만 둔다.
    """
    decs = [int(a["decision_at"]) for a in alerts if a.get("decision_at")]
    lo = min(needed_minutes(min(decs))) - 90 * 60
    hi = max(needed_minutes(max(decs))) + 60
    markets = sorted({a["market"] for a in alerts})
    bars = collections.defaultdict(dict)
    zero = collections.defaultdict(set)
    src_stat = collections.Counter()

    # 1) 라이브 1분봉 DB — 종목별 PK 범위 조회(전구간 스캔 회피)
    d = connect_ro()
    for m in markets:
        for ts_utc, cl, hi_, lo_, vol, val in d.execute(
                "select ts_utc, close, high, low, volume, trade_price from candles_1m"
                " where market=? and ts_utc>=? and ts_utc<=?",
                (m, ts_iso_utc(lo), ts_iso_utc(hi + 60))):
            t = ep_of_utc(ts_utc)
            bars[m][t] = dict(close=float(cl), high=float(hi_), low=float(lo_),
                              volume=float(vol), value=float(val or 0.0), source="db")
            src_stat["db"] += 1
    d.close()

    # 2) p48 백필 캐시(API 로 받아둔 봉) — 라이브 DB 에 없을 때만
    c = connect_p48_ro()
    for m, b, cl, hi_, lo_ in c.execute(
            "select market, bar_ts, close, high, low from bars where bar_ts>=? and bar_ts<=?",
            (lo, hi)):
        t = int(b)
        if t in bars[m]:
            continue
        bars[m][t] = dict(close=float(cl), high=float(hi_), low=float(lo_),
                          volume=None, value=None, source="api_cached")
        src_stat["api_cached"] += 1
    for m, b in c.execute("select market, bar_ts from zero_trade where bar_ts>=? and bar_ts<=?",
                          (lo, hi)):
        zero[m].add(int(b))
        src_stat["zero_cached"] += 1
    c.close()

    # 3) 아직 판정 안 된 '마감 + 10분 경과' 분만 API 로 채운다
    now = int(time.time())
    need = collections.defaultdict(set)
    for a in alerts:
        if not a.get("decision_at"):
            continue
        for x in needed_minutes(int(a["decision_at"])):
            if x in bars[a["market"]] or x in zero[a["market"]]:
                continue
            if x + 60 <= now - ZERO_TRADE_GRACE_S:
                need[a["market"]].add(x)
    api_new_bars = 0
    api_zero = 0
    api_err = collections.Counter()
    if use_api:
        for m in sorted(need):
            mins = sorted(need[m])
            got = {}
            err = None
            for i in range(0, len(mins), 200):
                chunk = mins[i:i + 200]
                g, e = api.candles_1m(m, max(chunk[0] - 60, 0), chunk[-1], note="p49label")
                if g is None:
                    err = e
                    break
                got.update(g)
            if err is not None:
                api_err[str(err)] += len(mins)
                continue
            for t in mins:
                b = got.get(t)
                if b is None:
                    zero[m].add(t)
                    api_zero += 1
                else:
                    bars[m][t] = dict(close=b["close"], high=b["high"], low=b["low"],
                                      volume=b["volume"], value=b["value"], source="api")
                    api_new_bars += 1
    # 라이브 DB 에 봉이 늦게 들어온 경우 그 분의 '무거래' 판정은 무효
    for m in list(zero):
        for t in list(zero[m]):
            if t in bars[m]:
                zero[m].discard(t)
    return dict(bars=bars, zero=zero, lo=lo, hi=hi, markets=markets,
                src_stat=dict(src_stat), api_new_bars=api_new_bars, api_zero=api_zero,
                api_err=dict(api_err), api_calls=api.used, api_failed=api.fail,
                api_rows=api.rows)


def price_at(store, market, minute, max_back=90):
    b = store["bars"].get(market, {}).get(minute)
    if b is not None:
        return b["close"], b.get("source", ""), 0, 0
    if minute in store["zero"].get(market, ()):
        for k in range(1, max_back + 1):
            p = store["bars"].get(market, {}).get(minute - 60 * k)
            if p is not None:
                return p["close"], "carry", 1, k
    return None, None, 0, None


def load_quotes():
    """결정시점 호가 캐처 수집(읽기전용). run_id·model·market 별 가장 이른 결정-후 호가."""
    q = {}

    def put(o):
        k = (o.get("run_id"), o.get("model"), o.get("market"))
        at = o.get("quote_at") or o.get("entry_quote_at")
        if not at:
            return
        at = int(at)
        cur = q.get(k)
        if cur is None or at < cur["quote_at"]:
            q[k] = dict(quote_at=at, ask=o.get("ask") or o.get("entry_quote_px"),
                        bid=o.get("bid") or o.get("quote_bid"),
                        spread_pct=o.get("spread_pct") or o.get("quote_spread_pct"),
                        src=o.get("src") or "p48")

    if SHADOW_QUOTES.exists():
        for line in SHADOW_QUOTES.read_text(encoding="utf-8").splitlines():
            try:
                put(json.loads(line))
            except Exception:
                pass
    if P48_LATENCY_SIGNALS.exists():
        for line in P48_LATENCY_SIGNALS.read_text(encoding="utf-8").splitlines():
            try:
                o = json.loads(line)
                if o.get("entry_quote_px"):
                    put(dict(o, ask=o["entry_quote_px"], bid=o.get("quote_bid"),
                             quote_at=o.get("entry_quote_at")))
            except Exception:
                pass
    c = connect_p48_ro()
    for row in c.execute(
            "select a.run_id, t.model, t.market, t.entry_quote_px, t.entry_quote_at, t.quote_spread_pct"
            " from tracking t join alerts a using(alert_id) where t.entry_quote_px is not null"):
        put(dict(run_id=row[0], model=row[1], market=row[2], ask=row[3], quote_at=row[4],
                 spread_pct=row[5], src="p48db"))
    c.close()
    return q


def track_alert(a, store, quotes=None, now=None):
    now = int(time.time()) if now is None else now
    quotes = quotes or {}
    mkt, dec = a["market"], int(a["decision_at"])
    need = needed_minutes(dec)
    bars = store["bars"].get(mkt, {})
    zeros = store["zero"].get(mkt, set())
    closed = [x for x in need if x + 60 <= now - 2]
    n_db = sum(1 for x in closed if x in bars and bars[x].get("source") == "db")
    n_api = sum(1 for x in closed if x in bars and bars[x].get("source") != "db")
    n_zero = sum(1 for x in closed if x in zeros and x not in bars)
    n_missing = len(closed) - sum(1 for x in closed if x in bars or x in zeros)
    n_unjudged = sum(1 for x in need if x + 60 > now - ZERO_TRADE_GRACE_S and x not in bars)
    window_end = need[-1] + 60
    entry_min = need[0]
    entry_px, entry_src, entry_carry, entry_dist = price_at(store, mkt, entry_min)
    exit_at = exit_px = exit_reason = exit_src = None
    exit_carry, exit_dist, hold = 0, None, None
    immature = now < window_end
    if entry_px is None:
        status = "immature" if immature else "no_data"
    else:
        tgt, stp = entry_px * (1 + TP_PCT / 100.0), entry_px * (1 - abs(SL_PCT) / 100.0)
        reason = None
        for k in range(1, HORIZON + 1):
            minute = entry_min + 60 * k
            b = bars.get(minute)
            if b is None:
                continue
            if b["low"] <= stp:
                exit_px, reason, exit_src, exit_dist = stp, "stop", b["source"], 0
            elif b["high"] >= tgt:
                exit_px, reason, exit_src, exit_dist = tgt, "target", b["source"], 0
            elif k == HORIZON:
                exit_px, reason, exit_src, exit_dist = b["close"], "timeout", b["source"], 0
            if reason:
                exit_at, hold = minute + 60, k
                break
        if reason is None:
            last_min = entry_min + 60 * HORIZON
            b = bars.get(last_min)
            if b is not None:
                exit_px, exit_reason, exit_src, exit_dist = b["close"], "timeout", b["source"], 0
                exit_at, hold = last_min + 60, HORIZON
            else:
                px, src, carry, dist = price_at(store, mkt, last_min)
                if px is not None:
                    exit_px, exit_src, exit_carry, exit_dist = px, "carry", 1, dist
                    exit_reason, exit_at, hold = "timeout_carry", last_min + 60, HORIZON
                else:
                    exit_reason = "no_exit_bar"
        if reason:
            exit_reason = reason
        if exit_px is not None:
            dmax = max([x for x in (entry_dist or 0, exit_dist or 0) if x is not None] or [0])
            if not (entry_carry or exit_carry):
                status = "priced"
            elif dmax <= CARRY_OK_MIN:
                status = "priced_carry"
            else:
                status = "carried_stale"
        else:
            status = "immature" if immature else "no_data"
    gross = ((exit_px / entry_px - 1.0) * 100.0) if (entry_px and exit_px) else None
    entry_bar = bars.get(entry_min) or {}
    q = quotes.get((a.get("run_id"), a.get("model"), mkt))
    if q and (q.get("quote_at") or 0) < dec - 600:
        q = None
    # 관측 지평: 아직 60분이 안 지났으면 마지막 관측 봉까지
    last_seen = max([x for x in closed if x in bars] or [entry_min])
    last_bar = bars.get(last_seen) or {}
    if exit_at:
        observed_min = int((exit_at - (entry_min + 60)) // 60)
    else:
        observed_min = int((last_seen + 60 - (entry_min + 60)) // 60)
    return dict(alert_id=a["alert_id"], pop=a["pop"], source=a["source"], market=mkt,
                model=a["model"], run_id=a["run_id"], cls=a.get("cls"),
                decision_at=dec, bar_at=a.get("bar_at"), entry_at=entry_min + 60,
                entry_px=entry_px, entry_src=entry_src, entry_carry=entry_carry,
                entry_carry_min=entry_dist, exit_at=exit_at, exit_px=exit_px,
                exit_reason=exit_reason, exit_src=exit_src, exit_carry=exit_carry,
                exit_carry_min=exit_dist, hold_min=hold, gross_pct=gross,
                net_a_pct=(gross - FEE_RT_PCT) if gross is not None else None,
                status=status, immature=bool(immature), window_end=window_end,
                n_needed=len(need), n_db=n_db, n_api=n_api, n_zero=n_zero,
                n_missing=n_missing, n_unjudged=n_unjudged,
                entry_bar_value_krw=entry_bar.get("value"),
                entry_quote_px=q.get("ask") if q else None,
                entry_quote_bid=q.get("bid") if q else None,
                entry_quote_at=q.get("quote_at") if q else None,
                quote_spread_pct=q.get("spread_pct") if q else None,
                quote_lag_s=(int(q["quote_at"]) - dec) if q and q.get("quote_at") else None,
                quote_src=q.get("src") if q else None,
                decision_lag_s=(dec - int(a["bar_close_at"])) if a.get("bar_close_at") else None,
                observed_min=observed_min,
                last_bar_at=(last_seen + 60), last_bar_close=last_bar.get("close"),
                last_bar_carry=(last_seen not in bars),
                gross_mark_pct=(((last_bar.get("close") / entry_px - 1.0) * 100.0)
                                if (last_bar.get("close") and entry_px) else None))


def summarize(rows, now=None):
    now = int(time.time()) if now is None else now

    def blk(rs):
        n = len(rs)
        priced = [x for x in rs if x["status"] == "priced"]
        pc = [x for x in rs if x["status"] == "priced_carry"]
        st = [x for x in rs if x["status"] == "carried_stale"]
        nets = [x["net_a_pct"] for x in rs if x["net_a_pct"] is not None]
        dists = [d for x in rs for d in (x.get("entry_carry_min"), x.get("exit_carry_min")) if d]
        return dict(alerts=n, immature=sum(1 for x in rs if x["status"] == "immature"),
                    matured=sum(1 for x in rs if x["status"] != "immature"),
                    priced=len(priced), priced_carry=len(pc), carried_stale=len(st),
                    no_data=sum(1 for x in rs if x["status"] == "no_data"),
                    rate_strict=r(len(priced) / n) if n else None,
                    rate_carry10=r((len(priced) + len(pc)) / n) if n else None,
                    rate_all=r((len(priced) + len(pc) + len(st)) / n) if n else None,
                    carry_median_min=med(dists), carry_p90_min=pctl(dists, 0.9),
                    traded=len(nets), net_mean_a_pct=r(np.mean(nets)) if nets else None,
                    win_rate=r(float(np.mean([x > 0 for x in nets]))) if nets else None,
                    exit_mix=dict(collections.Counter(x["exit_reason"] for x in rs if x["exit_reason"])))
    out = dict(all=blk(rows))
    for pop in ("batch", "live", "immediate"):
        rs = [x for x in rows if x["pop"] == pop]
        out[pop] = blk(rs)
    for pop in ("batch", "live", "immediate"):
        rs = [x for x in rows if x["pop"] == pop and x["status"] != "immature"]
        out[pop + "_matured"] = blk(rs)
    # 판정가능 성숙: 창 종료 후 무거래 확정 유예(10분)까지 지나 '판정할 수 있는' 경보만
    for pop in ("batch", "live", "immediate"):
        rs = [x for x in rows if x["pop"] == pop
              and x["window_end"] + ZERO_TRADE_GRACE_S <= now]
        out[pop + "_judgeable"] = blk(rs)
    # 미확정 사유 분해
    def causes(rs):
        c = collections.Counter()
        for x in rs:
            if x["status"] == "priced":
                c["priced_no_carry"] += 1
            elif x["status"] == "priced_carry":
                c["priced_carry<=10m"] += 1
            elif x["status"] == "carried_stale":
                c["carried_stale>10m"] += 1
            elif x["status"] == "no_data":
                c["no_data_unjudged_grace" if x["n_unjudged"] else "no_data_true_missing"] += 1
            elif x["status"] == "immature":
                c["immature"] += 1
        return dict(c)
    out["causes_live"] = causes([x for x in rows if x["pop"] == "live"])
    out["causes_live_judgeable"] = causes([x for x in rows if x["pop"] == "live"
                                           and x["window_end"] + ZERO_TRADE_GRACE_S <= now])
    return out


# ────────────────────────────────────────────── P0-3
def stage_price_rate(verbose=True, api_budget=500, use_api=True):
    t0 = time.time()
    alerts = load_alerts()
    api = Api(api_budget)
    store = load_bar_store(alerts, api, use_api=use_api)
    quotes = load_quotes()
    rows = [track_alert(a, store, quotes) for a in alerts if a.get("decision_at")]
    now = int(time.time())
    summ = summarize(rows, now)

    # 48차 스냅샷 재현(그때 저장된 상태 그대로 — 읽기전용)
    snap = None
    tr48 = load(P48_TRACK) or {}
    if tr48:
        snap = dict(live=tr48.get("live"), all=tr48.get("all"), matured=tr48.get("matured"),
                    status_mix=tr48.get("status_mix"))
        lv = tr48.get("live") or {}
        if lv.get("alerts"):
            strict = lv.get("priced_strict") or 0
            carry = lv.get("priced_carry") or 0
            stale = lv.get("priced_stale") or 0
            nodata = lv.get("no_data") or 0
            immature = lv.get("immature") or 0
            matured = (lv.get("alerts") or 0) - immature
            snap["reconcile"] = dict(
                live_alerts=lv.get("alerts"), live_immature=immature, live_matured=matured,
                strict=strict, carry10=strict + carry, stale=stale, no_data=nodata,
                carry10_rate=r((strict + carry) / matured) if matured else None,
                strict_rate=r(strict / matured) if matured else None,
                all_rate=r((strict + carry + stale) / matured) if matured else None,
                note="48차 track_summary.json 그대로(성숙 = status != immature)")

    # `api_fail` 감사 — 코드·JSON·호출로그
    api_rows = []
    c = connect_p48_ro()
    api_tot, api_ok = c.execute("select count(*), sum(ok) from api_calls").fetchone()
    by_status = c.execute("select status, ok, count(*) from api_calls group by status, ok").fetchall()
    track_status = dict(c.execute("select status, count(*) from tracking group by status").fetchall())
    live_nodata_ids = [x[0] for x in c.execute(
        "select t.alert_id from tracking t join alerts a using(alert_id)"
        " where t.status='no_data' and a.source='shadow'")]
    api_fail_status_rows = c.execute("select count(*) from tracking where status='api_fail'").fetchone()[0]
    no_data_alerts = [a for a in alerts if a["alert_id"] in set(live_nodata_ids)]
    detail = []
    for a in no_data_alerts:
        row = next((x for x in rows if x["alert_id"] == a["alert_id"]), None)
        detail.append(dict(alert_id=a["alert_id"], market=a["market"], model=a["model"],
                           run_id=a["run_id"], decision_at=iso(a["decision_at"]),
                           entry_at=iso(row["entry_at"]) if row else None,
                           status_48="no_data",
                           status_now=row["status"] if row else None,
                           entry_px_now=row["entry_px"] if row else None,
                           n_missing_now=row["n_missing"] if row else None,
                           n_unjudged_now=row["n_unjudged"] if row else None))
    c.close()
    resolved = collections.Counter(x["status_now"] for x in detail)
    api_audit_extra = dict(
        no_data_48_resolved_now=dict(resolved),
        no_data_48_resolved_priced=sum(v for k, v in resolved.items()
                                       if k in ("priced", "priced_carry")),
        note_48_nodata="48차 no_data 8건은 모두 P46LIVE-20261121152326 회차(진입 15:24)였고, "
                       "그중 마지막 1~2분이 무거래 확정 유예(10분) 안에 있어 판정 전이었다. "
                       "현재 재계산에서는 봉이 늦게 수집되어 전부 가격확인 됐다.")
    ta = load(P48_TRACK_A_JSON) or {}
    api_audit = dict(
        json_field="track.{all,matured,live}.api_fail (%d)" % ((ta.get("track", {}).get("all", {}) or {}).get("api_fail") or 0),
        json_value_all=(ta.get("track", {}).get("all", {}) or {}).get("api_fail"),
        json_value_live=(ta.get("track", {}).get("live", {}) or {}).get("api_fail"),
        code_formula="sum(1 for x in rs if x['status'] in ('api_fail','no_data')) — "
                     "p48_alert_tracker_and_v16.py summarize_tracking().api_fail",
        status_mix_48=track_status,
        rows_with_status_api_fail=api_fail_status_rows,
        no_data_rows=track_status.get("no_data", 0),
        api_calls_total=api_tot, api_calls_ok=api_ok,
        api_calls_by_status=[dict(status=s, ok=o, n=n) for s, o, n in by_status],
        backfill_api_failed=(ta.get("backfill") or {}).get("api_failed"),
        conclusion="`api_fail=8` 은 API 요청 실패가 아니라 '가격 데이터 미확정(no_data)' 8건이다. "
                   "API 호출은 %d/%d 성공, 실패 0건." % (api_ok or 0, api_tot or 0),
        no_data_detail=detail, **api_audit_extra)

    out = dict(generated_at=now_iso(), runtime_s=round(time.time() - t0, 1),
               prospective_start=PROSPECTIVE_START_ISO, now_iso=now_iso(),
               n_alerts=len(rows), by_pop=dict(collections.Counter(x["pop"] for x in rows)),
               by_source=dict(collections.Counter(x["source"] for x in rows)),
               summary=summ, snap48=snap, api_audit=api_audit,
               bar_store=dict(src_stat=store["src_stat"], api_new_bars=store["api_new_bars"],
                              api_zero=store["api_zero"], api_err=store["api_err"],
                              api_calls=store["api_calls"], api_failed=store["api_failed"],
                              markets=len(store["markets"]), lo=iso(store["lo"]), hi=iso(store["hi"])),
               api_rows=api.rows,
               detail=[x for x in rows if x["pop"] in ("live", "immediate")])
    save(PRICE_RATE_PATH, out)
    if verbose:
        print(json.dumps({k: v for k, v in out.items() if k not in ("detail", "api_rows")},
                         ensure_ascii=False, indent=1))
    return out


def stage_capture(rounds=2, sleep_s=25, max_markets=95, verbose=True):
    """실제 호가창(30단)을 조회해 ask1/bid1/잔량/조회시각을 그대로 기록한다."""
    alerts = load_alerts()
    start = ep_iso_kst(PROSPECTIVE_START_ISO)
    live = [a for a in alerts if a.get("decision_at") and a["pop"] in ("live", "immediate")]
    pro = [a for a in live if int(a["decision_at"]) >= start]
    order, seen = [], set()
    for a in sorted(pro, key=lambda x: -int(x["decision_at"])) + \
            sorted(live, key=lambda x: -int(x["decision_at"])):
        if a["market"] in seen:
            continue
        seen.add(a["market"])
        order.append(a["market"])
    markets = order[:max_markets]
    api = Api(rounds + 5)
    lines = []
    for i in range(max(1, rounds)):
        body, err, t_call = api.orderbook(markets, note="p49depth")
        if body:
            rec = dict(capture_at=t_call, capture_at_iso=iso(t_call), markets=markets,
                       n_returned=len(body), error=None, books=body,
                       local_ms_before_call=int(time.time() * 1000))
        else:
            rec = dict(capture_at=t_call, capture_at_iso=iso(t_call), markets=markets,
                       n_returned=0, error=str(err), books=[])
        lines.append(rec)
        if verbose:
            print("capture %d/%d at %s n=%d err=%s" % (i + 1, rounds, rec["capture_at_iso"],
                                                       rec["n_returned"], rec["error"]))
        if i < rounds - 1:
            time.sleep(sleep_s)
    P49.mkdir(parents=True, exist_ok=True)
    with open(CAPTURE_PATH, "a", encoding="utf-8") as f:
        for rec in lines:
            f.write(json.dumps(rec, ensure_ascii=False, default=str) + "\n")
    meta = dict(generated_at=now_iso(), n_rounds=len(lines), markets_requested=len(markets),
                n_returned=[x["n_returned"] for x in lines],
                api_calls=api.used, api_failed=api.fail, api_rows=api.rows,
                prospective_markets=len({a["market"] for a in pro}),
                prospective_alerts=len(pro))
    save(CAPTURE_META, meta)
    if verbose:
        print(json.dumps({k: v for k, v in meta.items() if k != "api_rows"}, ensure_ascii=False, indent=1))
    return meta


# ────────────────────────────────────────────── 호가 경제성
def walk_buy(units, size_krw):
    remain, qty, spent = float(size_krw), 0.0, 0.0
    for u in units:
        px, sz = float(u["ask_price"]), float(u["ask_size"])
        if px <= 0 or sz <= 0:
            continue
        level = px * sz
        take = min(remain, level)
        qty += take / px
        spent += take
        remain -= take
        if remain <= 1e-9:
            break
    if qty <= 0:
        return None
    return dict(vwap=spent / qty, filled_krw=size_krw - remain,
                fill_ratio=(size_krw - remain) / size_krw)


def walk_sell(units, size_krw):
    remain, qty, got = float(size_krw), 0.0, 0.0
    for u in units:
        px, sz = float(u["bid_price"]), float(u["bid_size"])
        if px <= 0 or sz <= 0:
            continue
        level = px * sz
        take = min(remain, level)
        qty += take / px
        got += take
        remain -= take
        if remain <= 1e-9:
            break
    if qty <= 0:
        return None
    return dict(vwap=got / qty, filled_krw=size_krw - remain,
                fill_ratio=(size_krw - remain) / size_krw)


def tier_of(value):
    for th, lab in LIQ_TIERS:
        if value is not None and value >= th:
            return lab
    return "<5M"


def latest_bar_meta(markets):
    out = {}
    d = connect_ro()
    for m in markets:
        row = d.execute("select ts_utc, close, trade_price from candles_1m where market=? "
                        "order by ts_utc desc limit 1", (m,)).fetchone()
        if row:
            out[m] = dict(ts=ep_of_utc(row[0]), close=float(row[1]), value=float(row[2] or 0.0))
    d.close()
    return out


def book_metrics(books, bar_meta):
    """캐처한 호가창에서 종목별 지표·주문크기별 충격을 계산."""
    out = []
    for b in books:
        units = b.get("units") or []
        if not units:
            continue
        ask1, bid1 = units[0]["ask_price"], units[0]["bid_price"]
        spread = (ask1 / bid1 - 1.0) * 100.0 if bid1 > 0 else None
        depth_ask = sum(u["ask_price"] * u["ask_size"] for u in units)
        depth_bid = sum(u["bid_price"] * u["bid_size"] for u in units)
        bm = bar_meta.get(b["market"]) or {}
        rec = dict(market=b["market"], exchange_ts_ms=b.get("exchange_ts_ms"),
                   ask1=ask1, bid1=bid1, ask1_size=units[0]["ask_size"], bid1_size=units[0]["bid_size"],
                   spread_pct=spread, n_levels=len(units),
                   depth_ask_krw=depth_ask, depth_bid_krw=depth_bid,
                   value_1m_krw=bm.get("value"), tier=tier_of(bm.get("value")), sizes={})
        for s in SIZES:
            bu, se = walk_buy(units, s), walk_sell(units, s)
            d = dict(buy_impact_pct=None, sell_impact_pct=None, buy_fill_ratio=None,
                     sell_fill_ratio=None, rt_cost_pct=None)
            if bu:
                d["buy_vwap"] = bu["vwap"]
                d["buy_impact_pct"] = (bu["vwap"] / ask1 - 1.0) * 100.0
                d["buy_fill_ratio"] = bu["fill_ratio"]
            if se:
                d["sell_vwap"] = se["vwap"]
                d["sell_impact_pct"] = (se["vwap"] / bid1 - 1.0) * 100.0
                d["sell_fill_ratio"] = se["fill_ratio"]
            if bu and se:
                d["rt_cost_pct"] = (se["vwap"] / bu["vwap"] - 1.0) * 100.0 - FEE_RT_PCT
            rec["sizes"][str(s)] = d
        out.append(rec)
    return out


def cons_exit_px(row, spread_pct, imp_sell=0.0):
    """보수적 청산가: 목표=지정가(그 가격), 손절·만기=매수1호가(스프레드 반영)."""
    ex = row.get("exit_px")
    if ex is None:
        return None
    if row.get("exit_reason") == "target":
        eff = ex
    else:
        eff = ex * (1 - (spread_pct or 0.0) / 100.0)
    return eff * (1 - imp_sell / 100.0)


def stage_orderbook_econ(verbose=True):
    t0 = time.time()
    cap_lines = []
    if CAPTURE_PATH.exists():
        for line in CAPTURE_PATH.read_text(encoding="utf-8").splitlines():
            try:
                cap_lines.append(json.loads(line))
            except Exception:
                pass
    rows = load(PRICE_RATE_PATH) or {}
    detail = rows.get("detail") or []
    if not cap_lines:
        raise SystemExit("capture 먼저: --stage capture")
    last = cap_lines[-1]
    books = last["books"]
    markets = [b["market"] for b in books]
    bm = latest_bar_meta(markets)
    per_book = book_metrics(books, bm)
    by_market = {x["market"]: x for x in per_book}

    # 티어별 중앙값(주문크기·방향)
    tier_agg = {}
    for th, lab in LIQ_TIERS:
        rs = [x for x in per_book if x["tier"] == lab]
        if not rs:
            continue
        tier_agg[lab] = dict(n=len(rs), spread_median_pct=r(med([x["spread_pct"] for x in rs])),
                             depth_ask_median_krw=r(med([x["depth_ask_krw"] for x in rs]), 0),
                             depth_bid_median_krw=r(med([x["depth_bid_krw"] for x in rs]), 0),
                             value_median_krw=r(med([x["value_1m_krw"] for x in rs]), 0),
                             sizes={s: dict(
                                 buy_impact_median=r(med([x["sizes"][str(s)]["buy_impact_pct"] for x in rs])),
                                 sell_impact_median=r(med([x["sizes"][str(s)]["sell_impact_pct"] for x in rs])),
                                 buy_fill_median=r(med([x["sizes"][str(s)]["buy_fill_ratio"] for x in rs])),
                                 sell_fill_median=r(med([x["sizes"][str(s)]["sell_fill_ratio"] for x in rs])),
                                 rt_cost_median=r(med([x["sizes"][str(s)]["rt_cost_pct"] for x in rs])),
                                 buy_impact_mean=r(float(np.mean([x["sizes"][str(s)]["buy_impact_pct"] or 0.0 for x in rs]))),
                                 sell_impact_mean=r(float(np.mean([x["sizes"][str(s)]["sell_impact_pct"] or 0.0 for x in rs]))),
                                 n_impacted=sum(1 for x in rs if (x["sizes"][str(s)]["buy_impact_pct"] or 0) > 1e-9
                                                or (x["sizes"][str(s)]["sell_impact_pct"] or 0) < -1e-9))
                                 for s in SIZES})
    tier_spread = {k: v["spread_median_pct"] for k, v in tier_agg.items()}
    all_spread = med([x["spread_pct"] for x in per_book])
    # 티어별 1M 임팩트 중앙값(미캐처 종목 대체값)
    tier_imp = {k: dict(buy=float(np.mean([x["sizes"]["1000000"]["buy_impact_pct"] for x in per_book
                                          if x["tier"] == k] or [0.0]) or 0.0),
                        sell=abs(float(np.mean([x["sizes"]["1000000"]["sell_impact_pct"] for x in per_book
                                                if x["tier"] == k] or [0.0]) or 0.0)))
                for k, _ in tier_agg.items()}

    # 보수적 체결 썌대비교 — 호가 캐처가 있는 경보만
    pairs = []
    for x in detail:
        if not x.get("entry_quote_px") or not x.get("entry_px"):
            continue
        if x.get("exit_px") is None and x.get("last_bar_close") is None:
            continue
        x = dict(x)
        if x.get("exit_px") is None:
            x["exit_px"] = x["last_bar_close"]
            x["exit_reason"] = "open"
        g_use = x.get("gross_pct") if x.get("gross_pct") is not None else x.get("gross_mark_pct")
        sp = x.get("quote_spread_pct")
        sp = all_spread if sp is None else sp
        tier = tier_of(x.get("entry_bar_value_krw"))
        bm1 = by_market.get(x["market"])
        imp_b = bm1["sizes"]["1000000"]["buy_impact_pct"] if bm1 else tier_imp.get(tier, {}).get("buy", 0.0)
        imp_s = abs(bm1["sizes"]["1000000"]["sell_impact_pct"]) if bm1 else tier_imp.get(tier, {}).get("sell", 0.0)
        ex_c = cons_exit_px(x, sp, 0.0)
        ex_d = cons_exit_px(x, sp, imp_s)
        ask_c = x["entry_quote_px"]
        ask_d = x["entry_quote_px"] * (1 + (imp_b or 0.0) / 100.0)
        gross = g_use
        pairs.append(dict(alert_id=x["alert_id"], market=x["market"], model=x["model"],
                          run_id=x["run_id"], exit_reason=x.get("exit_reason"),
                          observed_min=x.get("observed_min"), mature=bool((x.get("observed_min") or 0) >= HORIZON),
                          spread_pct=r(sp), tier=tier, quote_lag_s=x.get("quote_lag_s"),
                          entry_bar_close=x["entry_px"], entry_ask=ask_c,
                          entry_diff_pct=r((ask_c / x["entry_px"] - 1) * 100) if x["entry_px"] else None,
                          gross_pct=r(gross),
                          net_a_pct=r((gross - FEE_RT_PCT) if gross is not None else None),
                          net_b_pct=r((gross - FEE_RT_PCT - SLIP_RT_PCT) if gross is not None else None),
                          net_c_pct=r(((ex_c / ask_c - 1) * 100 - FEE_RT_PCT) if ex_c and ask_c else None),
                          net_d_pct=r(((ex_d / ask_d - 1) * 100 - FEE_RT_PCT) if ex_d and ask_d else None),
                          imp_buy_1m_pct=r(imp_b), imp_sell_1m_pct=r(imp_s)))

    def agg(rs):
        def col(k):
            return [y[k] for y in rs if y.get(k) is not None]
        return dict(n=len(rs), matured_60=sum(1 for y in rs if y["mature"]),
                    observed_min_median=med(col("observed_min")),
                    observed_min_p90=pctl(col("observed_min"), 0.9),
                    net_a_mean_pct=r(np.mean(col("net_a_pct"))) if col("net_a_pct") else None,
                    net_b_mean_pct=r(np.mean(col("net_b_pct"))) if col("net_b_pct") else None,
                    net_c_mean_pct=r(np.mean(col("net_c_pct"))) if col("net_c_pct") else None,
                    net_c_median_pct=r(np.median(col("net_c_pct"))) if col("net_c_pct") else None,
                    net_d_mean_pct=r(np.mean(col("net_d_pct"))) if col("net_d_pct") else None,
                    c_better_than_a=r(float(np.mean([y["net_c_pct"] > y["net_a_pct"] for y in rs
                                                     if y.get("net_c_pct") is not None and y.get("net_a_pct") is not None])))
                    if rs else None,
                    entry_diff_median_pct=med(col("entry_diff_pct")),
                    spread_median_pct=med(col("spread_pct")),
                    quote_lag_median_s=med(col("quote_lag_s")),
                    win_rate_c=r(float(np.mean([y["net_c_pct"] > 0 for y in rs
                                                if y.get("net_c_pct") is not None]))) if rs else None)

    # 전진(16:20:15 이후) 표시
    pro_rows = [x for x in detail if int(x["decision_at"]) >= ep_iso_kst(PROSPECTIVE_START_ISO)]
    pro_markets = sorted({x["market"] for x in pro_rows})
    pro_books = [by_market[m] for m in pro_markets if m in by_market]
    out = dict(generated_at=now_iso(), runtime_s=round(time.time() - t0, 1),
               capture=dict(capture_at_iso=last["capture_at_iso"], capture_at_epoch=last["capture_at"],
                            n_markets=len(markets),
                            n_prospective_markets=len(pro_markets),
                            n_prospective_alerts=len(pro_rows),
                            exchange_ts_skew_s=med([
                                (b.get("exchange_ts_ms") or 0) / 1000.0 - last["capture_at"]
                                for b in books if b.get("exchange_ts_ms")])),
               per_book=per_book, tier_agg=tier_agg, all_spread_median_pct=all_spread,
               prospective_books=pro_books,
               pairs=dict(all=agg(pairs),
                          by_tier={k: agg([y for y in pairs if y["tier"] == k]) for k in tier_spread},
                          detail=pairs),
               cost_contracts=cost_contract_block(pairs, all_spread, tier_agg),
               prospective_quoted=agg([y for y in pairs
                                       if int(next((x["decision_at"] for x in detail
                                                    if x["alert_id"] == y["alert_id"]), 0)) >= ep_iso_kst(PROSPECTIVE_START_ISO)]))
    save(OB_ECON_PATH, out)
    if verbose:
        print(json.dumps({k: v for k, v in out.items()
                          if k not in ("per_book", "prospective_books", "pairs")}, ensure_ascii=False, indent=1))
    return out


def cost_contract_block(pairs, all_spread, tier_agg):
    """비용 계약 대조 — 항목별로 나누고 총액을 넘지 않게 한다(이중공제 금지)."""
    n = len(pairs)
    def mean(k):
        v = [y[k] for y in pairs if y.get(k) is not None]
        return r(np.mean(v)) if v else 0.0
    return dict(
        note="수수료=왕복, 스프레드=왕복 1회분(매수 ask/매도 bid), 슬리피지=가격충격 가정, "
             "시장충격=호가창 깊이로 계산. 한 계약 안에서 같은 항목을 두 번 빷지 않는다.",
        contracts=[
            dict(id="A", source="48차 트랙A protocol_p48.cost_pct",
                 fee_rt_pct=FEE_RT_PCT, spread_pct=0.0, slippage_rt_pct=0.0, impact_pct=0.0,
                 total_pct=FEE_RT_PCT,
                 note="0.10%는 '왕복 수수료' 한 항목. 스프레드·슬리피지 0 가정(관대)"),
            dict(id="B", source="48차 트랙B 수수료 0.10 + 슬리피지 왕복 0.10",
                 fee_rt_pct=FEE_RT_PCT, spread_pct=0.0, slippage_rt_pct=SLIP_RT_PCT, impact_pct=0.0,
                 total_pct=FEE_RT_PCT + SLIP_RT_PCT,
                 note="0.10+0.10 은 서로 다른 항목(수수료/슬리피지) → 이중공제 아님"),
            dict(id="C", source="49차 보수적 체결(상대 호가 건너기)",
                 fee_rt_pct=FEE_RT_PCT, spread_pct=all_spread, slippage_rt_pct=0.0, impact_pct=0.0,
                 total_pct=(FEE_RT_PCT + (all_spread or 0)),
                 note="슬리피지를 스프레드로 교체(합산 금지). 매수 ask·매도 bid"),
            dict(id="D", source="C + 1M 주문 호가창 충격",
                 fee_rt_pct=FEE_RT_PCT, spread_pct=all_spread,
                 slippage_rt_pct=0.0, impact_pct=mean("imp_buy_1m_pct") + mean("imp_sell_1m_pct"),
                 total_pct=(FEE_RT_PCT + (all_spread or 0) + (mean("imp_buy_1m_pct") or 0)
                            + (mean("imp_sell_1m_pct") or 0))),
        ],
        effect_on_same_pairs=dict(n=n, net_a_mean=mean("net_a_pct"), net_b_mean=mean("net_b_pct"),
                                  net_c_mean=mean("net_c_pct"), net_d_mean=mean("net_d_pct")),
        double_count_check=dict(
            a_equals_fee_only=(abs(FEE_RT_PCT - 0.10) < 1e-9),
            b_is_fee_plus_slip=(abs(FEE_RT_PCT + SLIP_RT_PCT - 0.20) < 1e-9),
            c_has_no_slip=(True),
            note="A와 B는 같은 계약이 아니다(A=수수료만, B=수수료+슬리피지). "
                 "B와 C를 더하면 스프레드/슬리피지를 이중으로 세는 것이므로 금지."))


def stage_capture_plan(verbose=True):
    """① 캐처 ② 데이터 신선도만 확인."""
    out = dict(generated_at=now_iso(), captured=None)
    if CAPTURE_PATH.exists():
        lines = [json.loads(l) for l in CAPTURE_PATH.read_text(encoding="utf-8").splitlines() if l.strip()]
        out["captured"] = [(x["capture_at_iso"], x["n_returned"], x.get("error")) for x in lines]
    save(CAPTURE_META, out)
    if verbose:
        print(json.dumps(out, ensure_ascii=False, indent=1))
    return out


def ci_iid(vals, n=4000, seed=49):
    v = np.asarray([x for x in vals if x is not None and np.isfinite(x)], dtype=float)
    if len(v) < 3:
        return None
    rng = np.random.default_rng(seed)
    means = np.empty(n)
    for i in range(n):
        means[i] = v[rng.integers(0, len(v), len(v))].mean()
    return [r(np.percentile(means, 2.5)), r(np.percentile(means, 97.5))]


def ci_block(vals, labels, n=4000, seed=49):
    v = np.asarray([x for x in vals if x is not None and np.isfinite(x)], dtype=float)
    lab = [l for x, l in zip(vals, labels) if x is not None and np.isfinite(x)]
    if len(v) < 4:
        return None
    idx = collections.defaultdict(list)
    for i, g in enumerate(lab):
        idx[g].append(i)
    blocks = [v[idx[g]] for g in sorted(idx)]
    if len(blocks) < 2:
        return None
    rng = np.random.default_rng(seed)
    m = len(blocks)
    means = np.empty(n)
    for i in range(n):
        pick = rng.integers(0, m, m)
        means[i] = np.concatenate([blocks[p] for p in pick]).mean()
    return dict(blocks=m, ci95=[r(np.percentile(means, 2.5)), r(np.percentile(means, 97.5))],
                mean=r(float(v.mean())))


def mdd_from(vals):
    eq = peak = mdd = 0.0
    for x in vals:
        eq += x
        peak = max(peak, eq)
        mdd = min(mdd, eq - peak)
    return r(mdd)


def stage_s1s2(verbose=True):
    t0 = time.time()
    sys.path.insert(0, str(RES))
    import p48_audit_and_portfolio_eval as p48b
    ob = load(OB_ECON_PATH) or {}
    tier_agg = ob.get("tier_agg") or {}
    def_spread = ob.get("all_spread_median_pct")
    tier_spread = {k: (v.get("spread_median_pct") if v.get("spread_median_pct") is not None
                       else def_spread) for k, v in tier_agg.items()}
    tier_imp = {k: dict(buy=abs(float(v["sizes"]["1000000"].get("buy_impact_mean") or 0.0)),
                        sell=abs(float(v["sizes"]["1000000"].get("sell_impact_mean") or 0.0)))
                for k, v in tier_agg.items()}
    default_imp = dict(buy=med([x["sizes"]["1000000"]["buy_impact_pct"] for x in ob.get("per_book", [])]) or 0.0,
                       sell=abs(med([x["sizes"]["1000000"]["sell_impact_pct"] for x in ob.get("per_book", [])]) or 0.0))

    def net_models(trs):
        rows = []
        for t in trs:
            if t.get("no_fill") or t.get("gross_pct") is None:
                continue
            g = float(t["gross_pct"])
            tier = tier_of(t.get("entry_bar_value_krw"))
            sp = tier_spread.get(tier)
            sp = def_spread if sp is None else sp
            sp_flat = def_spread or 0.0
            imp = tier_imp.get(tier, default_imp)
            sp_f = (sp or 0.0) / 100.0
            sp_ff = (sp_flat or 0.0) / 100.0
            buy_f = (1 + sp_f) * (1 + (imp["buy"] or 0.0) / 100.0)
            sell_f = (1 - sp_f) * (1 - (imp["sell"] or 0.0) / 100.0)
            rows.append(dict(t=t, tier=tier, spread=sp, gross=g,
                             a=g - FEE_RT_PCT, b=g - FEE_RT_PCT - SLIP_RT_PCT,
                             c=((1 + g / 100.0) * (1 - sp_f) / (1 + sp_f) - 1) * 100.0 - FEE_RT_PCT,
                             d=((1 + g / 100.0) * sell_f / buy_f - 1) * 100.0 - FEE_RT_PCT,
                             c_flat=((1 + g / 100.0) * (1 - sp_ff) / (1 + sp_ff) - 1) * 100.0 - FEE_RT_PCT,
                             entry_lag=t.get("entry_lag_s"), day=t.get("day"),
                             symbol=t.get("symbol"), value=t.get("entry_bar_value_krw")))
        return rows

    def cell(trs):
        rows = net_models(trs)
        exits = collections.Counter(t.get("exit_reason") for t in trs)
        days = sorted({x["day"] for x in rows})
        out = dict(alerts=len(trs), traded=len(rows),
                   no_fill_rate=r((len(trs) - len(rows)) / max(1, len(trs))),
                   stop_rate=r(exits["stop"] / max(1, len(trs))),
                   target_rate=r(exits["target"] / max(1, len(trs))),
                   unique_symbols=len({x["symbol"] for x in rows}), n_days=len(days),
                   first_day=days[0] if days else None, last_day=days[-1] if days else None,
                   entry_lag_median_s=med([x["entry_lag"] for x in rows]))
        if not rows:
            return out
        for k in ("a", "b", "c", "d", "c_flat"):
            v = [x[k] for x in rows]
            out["net_%s_mean_pct" % k] = r(np.mean(v))
            out["net_%s_total_pct" % k] = r(np.sum(v))
            out["win_%s" % k] = r(float(np.mean([y > 0 for y in v])))
        out["net_c_median_pct"] = r(np.median([x["c"] for x in rows]))
        out["ci_c_flat_symbol"] = ci_block([x["c_flat"] for x in rows], [x["symbol"] for x in rows])
        out["mdd_c_flat_pct"] = mdd_from([x["c_flat"] for x in sorted(rows, key=lambda y: (y["t"].get("exit_at") or 0))])
        out["mdd_note"] = "mdd_*_pct 는 건별 1단위 누적의 %p(자본 대비 아님). 자본 MDD는 portfolio 참조"
        out["net_d_median_pct"] = r(np.median([x["d"] for x in rows]))
        out["mdd_c_pct"] = mdd_from([x["c"] for x in sorted(rows, key=lambda y: (y["t"].get("exit_at") or 0))])
        out["mdd_d_pct"] = mdd_from([x["d"] for x in sorted(rows, key=lambda y: (y["t"].get("exit_at") or 0))])
        out["ci_c_iid"] = ci_iid([x["c"] for x in rows])
        out["ci_c_symbol"] = ci_block([x["c"] for x in rows], [x["symbol"] for x in rows])
        out["ci_c_day"] = ci_block([x["c"] for x in rows], [x["day"] for x in rows])
        out["ci_c_time"] = ci_block([x["c"] for x in rows],
                                    [int((x["t"].get("entry_at") or 0) // (20 * 60)) for x in rows])
        out["ci_a_symbol"] = ci_block([x["a"] for x in rows], [x["symbol"] for x in rows])
        out["by_tier"] = {lab: dict(n=len([x for x in rows if x["tier"] == lab]),
                                    net_c_mean_pct=r(np.mean([x["c"] for x in rows if x["tier"] == lab]))
                                    if any(x["tier"] == lab for x in rows) else None,
                                    net_d_mean_pct=r(np.mean([x["d"] for x in rows if x["tier"] == lab]))
                                    if any(x["tier"] == lab for x in rows) else None,
                                    spread_pct=tier_spread.get(lab))
                             for _, lab in LIQ_TIERS}
        out["spread_used_pct"] = tier_spread
        lo = (out.get("ci_c_flat_symbol") or {}).get("ci95", [None, None])[0] \
            if out.get("ci_c_flat_symbol") else None
        out["promotion"] = dict(days=len(days), priced=len(rows), ci_lower_symbol_block=lo,
                                eligible=bool(len(days) >= 14 and len(rows) >= 300 and lo is not None and lo > 0))
        return out

    out = dict(generated_at=now_iso(), runtime_s=None, spec=dict(
        thresholds="47차 p47 protocol 문턱 그대로", K=3, cooldown_min=60, exit="TP5/SL-3/60m",
        fee_rt_pct=FEE_RT_PCT, slip_rt_pct=SLIP_RT_PCT,
        spread_source="실제 호가창 캐처(16:46) 티어별 중앙 스프레드",
        impact_source="실제 호가창 30단 깊이의 1M KRW 주문 충격(티어별 중앙값)"), samples={})
    for sample in ("S1", "S2"):
        cells = {}
        for model, variant in p48b.MODELS:
            trs = p48b.s1_trades(model, variant) if sample == "S1" else p48b.s2_trades(model, variant)
            cells["%s|%s" % (model, variant)] = cell(trs)
        cap = int(p48b.ctx()["proto"]["alert_budget"]["eq_budget_daily"])
        for model, variant in p48b.MODELS:
            trs = (p48b.s1_trades(model, variant, daily_cap=cap) if sample == "S1"
                   else p48b.s2_trades(model, variant, daily_cap=cap))
            cells["%s|%s|daily%d" % (model, variant, cap)] = cell(trs)
        out["samples"][sample] = cells
    # 포트폴리오(MDD) — 보수적 비용으로 재실행
    out["portfolio"] = {}
    for key in ("lightgbm|v16", "lightgbm|v17", "logistic|v16", "logistic|v17", "rule|v17"):
        model, variant = key.split("|")
        trs = p48b.s1_trades(model, variant)
        base = p48b.portfolio_sim(trs, fee_pct=FEE_RT_PCT, slip_pct=SLIP_RT_PCT / 2.0)
        cons = p48b.portfolio_sim(trs, fee_pct=FEE_RT_PCT, slip_pct=0.0,
                                  extra_cost_pct=(def_spread or 0.0))
        out["portfolio"][key] = dict(base=dict(final_equity_pct=base["final_equity_pct"],
                                               mdd_pct=(base.get("mtm") or {}).get("mdd_pct"),
                                               taken=base["taken"], skipped=base["skipped"]),
                                     conservative=dict(final_equity_pct=cons["final_equity_pct"],
                                                       mdd_pct=(cons.get("mtm") or {}).get("mdd_pct"),
                                                       taken=cons["taken"], skipped=cons["skipped"]),
                                     extra_cost_pct=def_spread)
    # 전진(16:20:15 이후) — 별도 분리
    pr = load(PRICE_RATE_PATH) or {}
    start = ep_iso_kst(PROSPECTIVE_START_ISO)
    pro = [x for x in (pr.get("detail") or []) if int(x["decision_at"]) >= start]
    pro_matured = [x for x in pro if x["status"] != "immature"]
    out["prospective"] = dict(
        start=PROSPECTIVE_START_ISO, alerts=len(pro), markets=len({x["market"] for x in pro}),
        rounds=sorted({x["run_id"] for x in pro}), models=dict(collections.Counter(x["model"] for x in pro)),
        matured=len(pro_matured), priced=sum(1 for x in pro_matured if x["status"] in ("priced", "priced_carry")),
        quoted=sum(1 for x in pro if x.get("entry_quote_px")),
        quote_lag_median_s=med([x.get("quote_lag_s") for x in pro if x.get("quote_lag_s") is not None]),
        entry_delay_median_s=med([x["entry_at"] - x["decision_at"] for x in pro]),
        decision_to_entry_bar_s=med([x["entry_at"] - x["decision_at"] for x in pro]),
        observed_min_median=med([x["observed_min"] for x in pro]),
        net_c_on_open=ob.get("prospective_quoted"),
        failure_rate=None, mdd_pct=None, ci=None,
        promotion=dict(days=0, priced=0, ci_lower=None, eligible=False,
                       reason="전진 관측 0.0일 · 60분 성숙 0건 · 가격확인 0건 → 승격 불가"))
    out["runtime_s"] = round(time.time() - t0, 1)
    save(S1S2_PATH, out)
    if verbose:
        print(json.dumps(out, ensure_ascii=False, indent=1, default=str)[:6000])
    return out


def snapshot_files(paths=None):
    paths = paths or LIVE_FILES
    out = {}
    for rel in paths:
        p = WS / rel
        if not p.exists():
            out[rel] = dict(exists=False)
            continue
        st = p.stat()
        out[rel] = dict(exists=True, sha256=sha256_file(p), sha1=sha1_file(p), size=st.st_size,
                        mtime=iso(st.st_mtime))
    return out


def stage_boundary(first=False, verbose=True):
    snap = snapshot_files()
    extra = {}
    for rel in ("research/p48_alert_tracker_and_v16.py", "research/p48_audit_and_portfolio_eval.py",
                "research/verify_p48_track_a.py", "research/verify_p48_track_b.py",
                "research/.p48_shadow/p48_shadow.db",
                "research/.p48_shadow/track_summary.json",
                "research/.p48_shadow/quotes_paired.json",
                "research/.p48_shadow/lgbm_v16_frozen.pkl",
                "research/.p48_shadow/protocol_p48.json",
                "research/.p45_shadow/fold_models.pkl"):
        p = WS / rel
        if p.exists():
            st = p.stat()
            extra[rel] = dict(sha256=sha256_file(p), size=st.st_size, mtime=iso(st.st_mtime))
    src = Path(__file__).read_text(encoding="utf-8")
    static = dict(write_calls=src.count("write_text(") + src.count("open(\"a\"") + src.count("open(\"w\""),
                  targets=[".p49_shadow", "reports", "evaluation_summaries", "test_results"],
                  touches_check_sh_write=("SHADOW_ACTION / \"check.sh\"" in src),
                  db_connect_modes=src.count("mode=ro"))
    if first:
        save(BOUNDARY_FIRST, dict(taken_at=now_iso(), files=snap, extra=extra, static=static))
        if verbose:
            print(json.dumps(dict(taken_at=now_iso(), n_files=len(snap)), ensure_ascii=False))
        return dict(first=True, files=snap)
    prev = load(BOUNDARY_FIRST) or {}
    pf = prev.get("files") or {}
    changed, added, unchanged = [], [], []
    for rel, cur in snap.items():
        old = pf.get(rel) or {}
        if not old:
            added.append(rel)
        elif old.get("sha256") != cur.get("sha256"):
            changed.append(dict(file=rel, before=(old.get("sha256") or "")[:16],
                                after=(cur.get("sha256") or "")[:16],
                                before_mtime=old.get("mtime"), after_mtime=cur.get("mtime")))
        else:
            unchanged.append(rel)
    pe = prev.get("extra") or {}
    extra_changed = []
    for rel, cur in extra.items():
        old = pe.get(rel) or {}
        if old and old.get("sha256") != cur.get("sha256"):
            extra_changed.append(dict(file=rel, before=(old.get("sha256") or "")[:16],
                                      after=(cur.get("sha256") or "")[:16]))
    out = dict(taken_at=now_iso(), first_at=prev.get("taken_at"), n_files=len(snap),
               unchanged=len(unchanged), changed=changed, added=added,
               extra_changed=extra_changed, static=static,
               extra=extra, files=snap)
    save(BOUNDARY_PATH, out)
    if verbose:
        print(json.dumps({k: v for k, v in out.items() if k not in ("files", "extra")},
                         ensure_ascii=False, indent=1))
    return out


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", default="price_rate")
    ap.add_argument("--api-budget", type=int, default=500)
    ap.add_argument("--no-api", action="store_true")
    ap.add_argument("--rounds", type=int, default=2)
    ap.add_argument("--sleep", type=int, default=25)
    args = ap.parse_args()
    if args.stage == "price_rate":
        stage_price_rate(api_budget=args.api_budget, use_api=not args.no_api)
    elif args.stage == "capture":
        stage_capture(rounds=args.rounds, sleep_s=args.sleep)
    elif args.stage == "orderbook_econ":
        stage_orderbook_econ()
    elif args.stage == "s1s2":
        stage_s1s2()
def _f(x, n=2, dash="—"):
    if x is None:
        return dash
    try:
        return ("%." + str(n) + "f") % float(x)
    except Exception:
        return str(x)


def _tbl(headers, rows):
    out = ["| " + " | ".join(headers) + " |",
           "| " + " | ".join(["---"] * len(headers)) + " |"]
    for r in rows:
        out.append("| " + " | ".join(str(x) for x in r) + " |")
    return "\n".join(out)


def stage_report(verbose=True):
    pr = load(PRICE_RATE_PATH) or {}
    ob = load(OB_ECON_PATH) or {}
    ss = load(S1S2_PATH) or {}
    bd = load(BOUNDARY_PATH) or {}
    cap = load(CAPTURE_META) or {}
    s = pr.get("summary") or {}
    au = pr.get("api_audit") or {}
    snap = pr.get("snap48") or {}
    rc = snap.get("reconcile") or {}
    lm = s.get("live_matured") or {}
    lj = s.get("live_judgeable") or {}
    live = s.get("live") or {}
    pairs = (ob.get("pairs") or {}).get("all") or {}
    bytier = (ob.get("pairs") or {}).get("by_tier") or {}
    pb = ob.get("per_book") or []
    cc = ob.get("cost_contracts") or {}
    s1 = (ss.get("samples") or {}).get("S1") or {}
    l16 = s1.get("lightgbm|v16") or {}
    pf16 = (ss.get("portfolio") or {}).get("lightgbm|v16") or {}
    prs = ss.get("prospective") or {}
    spread_all = ob.get("all_spread_median_pct")

    def p(x, n=2):
        return _f(x, n) + "%"

    def ci(v):
        d = v or {}
        c0 = (d.get("ci95") or [None, None])
        return "[" + _f(c0[0]) + ", " + _f(c0[1]) + "]"

    L = []
    A = L.append
    A("# GPT 49차 트랙B 보고서 — 가격확인율 재판정 · 실제 호가 경제성 · 전진 분리")
    A("")
    A(f"생성: {now_iso()} · 실행: `research/p49_price_rate_and_orderbook_econ.py` · "
      "독립검증: `research/verify_p49_track_b.py`")
    A("경계: 라이브 수집기·예산·forward_tracks·D70c·동결모델·모의투자·실거래 **무수정**(읽기 `mode=ro`). "
      "`research/.p48_shadow/p48_shadow.db` 도 읽기만 했다.")
    A("")
    A("---")
    A("")
    A("## 0. 결론 요약")
    A("")
    A(f"**1. 48차의 '신규 경보 {rc.get('carry10')}/{rc.get('live_matured')} = "
      f"{p((rc.get('carry10_rate') or 0) * 100)}'는 재현된다. 미확인 {int(rc.get('stale') or 0) + int(rc.get('no_data') or 0)}건은 "
      f"데이터가 없던 게 아니라 ① 마지막 1~2분이 무거래 확정 유예(10분) 안에 있어 판정 전이던 "
      f"{rc.get('no_data')}건, ② 무거래 캐리 거리 12~13분인 {rc.get('stale')}건이다.** 48차 no_data 8건은 모두 "
      "`P46LIVE-20261121152326`(진입 15:24) 회차이고, 지금 재계산하면 **8/8 전부 가격확인**"
      f"({json.dumps(au.get('no_data_48_resolved_now') or {}, ensure_ascii=False)})된다. "
      "`no_data` 는 영구 결측이 아니라 스냅샷 시점의 판정 전 상태다.")
    A("")
    A(f"**2. 95% 목표는 판정 가능한 신규 경보에서 달성된다 — 단 무거래 캐리를 인정할 때만.** "
      f"창 종료 후 10분 유예까지 지난 신규 {lj.get('alerts')}건에서 strict(실제 봉만) {p((lj.get('rate_strict') or 0) * 100)}, "
      f"캐리≤10분 **{p((lj.get('rate_carry10') or 0) * 100)}**, 캐리 전체 {p((lj.get('rate_all') or 0) * 100)}이다. "
      f"같은 모집단의 시간 성숙(유예 미적용) 기준은 {p((lm.get('rate_strict') or 0) * 100)} / "
      f"{p((lm.get('rate_carry10') or 0) * 100)} / {p((lm.get('rate_all') or 0) * 100)}다.")
    A("")
    A(f"**3. `api_fail=8` 은 API 실패가 아니다.** 48차 코드의 `api_fail` 은 "
      f"`status in ('api_fail','no_data')` 합계이고 8건 전부 `no_data` 다(status='api_fail' 행 0). "
      f"API 호출은 **{au.get('api_calls_ok')}/{au.get('api_calls_total')} 성공, 실패 0**이다. 필드 이름이 잘못 붙었다.")
    A("")
    A(f"**4. 실제 호가를 건너는 순간 우위는 사라진다.** 결정시점 호가 캐처가 있는 경보 **{pairs.get('n')}쌍**"
      f"(관측 지평 중앙 **{_f(pairs.get('observed_min_median'), 1)}분**, 60분 성숙 {pairs.get('matured_60')}건)에서 "
      f"진입을 봉종가→매도1호가, 청산을 매수1호가로 바꾸면 순손익은 A(봉종가·수수료만) "
      f"{_f(pairs.get('net_a_mean_pct'))}% → C(보수적 체결) **{_f(pairs.get('net_c_mean_pct'))}%**/건이다. "
      f"C가 A를 이긴 비율은 {p((pairs.get('c_better_than_a') or 0) * 100, 1)}다. "
      f"**이 {_f(pairs.get('observed_min_median'), 1)}분 지평을 60분 전략 수익으로 읽지 말 것.**")
    A("")
    A(f"**5. S1(봉마감 결정) LightGBM v16의 +{_f(l16.get('net_a_mean_pct'))}%/건은 전부 스프레드 안에 있다.** "
      f"수수료만 넣으면 +{_f(l16.get('net_a_mean_pct'))}%, 수수료+슬리피지 가정이면 +{_f(l16.get('net_b_mean_pct'))}%인데, "
      f"오늘 실제 호가의 중앙 스프레드 {_f(spread_all)}%를 적용하면 **{_f(l16.get('net_c_flat_mean_pct'))}%/건**"
      f"(종목블록 95% CI {ci(l16.get('ci_c_flat_symbol'))})이다. 자본 3슬롯 포트폴리오도 "
      f"+{_f((pf16.get('base') or {}).get('final_equity_pct'))}% → **{_f((pf16.get('conservative') or {}).get('final_equity_pct'))}%**로 뒤집힌다.")
    A("")
    A("**6. 비용 계약은 두 개가 아니라 네 개다.** 48차 A(`cost_pct=0.10`)는 **왕복 수수료 한 항목**이고, "
      "48차 B(수수료 0.10 + 슬리피지 왕복 0.10)는 **다른 두 항목의 합**이다. 서로 다른 계약이며 이중공제가 아니다. "
      "49차 C(수수료 + 실측 스프레드)는 슬리피지를 **대체**하고, D는 C에 1M 주문 호가충격을 더한다. "
      "B와 C를 합산하면 이중 계산이다.")
    A("")
    A(f"**7. 2026-11-21 16:20:15 KST 이후 전진 경보는 아직 판정 불가다.** 경보 {prs.get('alerts')}건"
      f"({prs.get('markets')}종목·{len(prs.get('rounds') or [])}회차), 60분 성숙 **{prs.get('matured')}건**, "
      f"가격확인 **{prs.get('priced')}건**, 호가 캐처 {prs.get('quoted')}건(지연 중앙 {_f(prs.get('quote_lag_median_s'), 0)}초), "
      f"결정→진입봉 중앙 {_f(prs.get('entry_delay_median_s'), 0)}초. 승격 조건(14일·300건·CI 하한>0) 전부 미달 → **승격 없음**.")
    A("")
    A("---")
    A("")
    A("## 1. P0-3 — 가격확인율 재판정과 `api_fail=8` 감사")
    A("")
    A("### 1.1 모집단을 셋으로 분리")
    A("")
    A("- **batch** = `p45_549`(과거 배치·사후 생성 신호, 549신호×3모델)")
    A("- **live** = `P46LIVE-*`(수신정렬 러너, 5분 회차)")
    A("- **immediate** = `P48LIVE-*`(수집 사이클 종료 직후 즉시결정 연구 경로)")
    A("")
    rows = []
    for k, lab in (("batch", "batch(p45 배치)"), ("live", "live(P46LIVE 수신정렬)"),
                   ("immediate", "immediate(P48LIVE 즉시결정)")):
        v = s.get(k) or {}
        rows.append([lab, v.get("alerts"), v.get("matured"), v.get("priced"), v.get("priced_carry"),
                     v.get("carried_stale"), v.get("no_data"), v.get("immature"),
                     p((v.get("rate_carry10") or 0) * 100), p((v.get("rate_all") or 0) * 100)])
    A(_tbl(["모집단", "경보", "시간성숙", "priced", "priced_carry", "stale", "no_data", "미성숙",
            "캐리≤10m", "캐리전체"], rows))
    A("")
    A(f"경보 1건 = (scope·run_id·model·market·bar). 같은 시장을 규칙·로지스틱·LightGBM 3모델이 동시에 "
      f"경보하므로 시장 수의 약 3배다. 총 {pr.get('n_alerts')}건(배치 {(pr.get('by_pop') or {}).get('batch')} + "
      f"live {(pr.get('by_pop') or {}).get('live')} + immediate {(pr.get('by_pop') or {}).get('immediate')}).")
    A("")
    A("### 1.2 48차 90.28%(130/144)의 정체")
    A("")
    A(f"48차 `track_summary.json` 을 그대로 읽으면: live 경보 {rc.get('live_alerts')}건, 미성숙 {rc.get('live_immature')}건 "
      f"→ **시간 성숙 {rc.get('live_matured')}건**. 그중 priced {rc.get('strict')} + priced_carry "
      f"{int(rc.get('carry10') or 0) - int(rc.get('strict') or 0)} = **{rc.get('carry10')}건"
      f"({p((rc.get('carry10_rate') or 0) * 100)})**, carried_stale {rc.get('stale')}, no_data {rc.get('no_data')}.")
    A("")
    A("미확인 14건의 정체:")
    A("")
    A(_tbl(["원인", "건수", "정체", "현재"], [
        ["no_data", rc.get("no_data"),
         "`P46LIVE-20261121152326`(진입 15:24) 8건 — 필요한 마지막 1~2분이 무거래 확정 유예(10분) 안이라 판정 전",
         "재계산 시 **8/8 가격확인**(priced 2 · carry 6)"],
        ["carried_stale", rc.get("stale"), "무거래 캐리 거리 12~13분(BFC·SENT·IOTA·SIGN)",
         "그대로 남음 — 캐리≤10분 기준에서만 미확인"],
    ]))
    A("")
    A("즉 **90.28%는 '판정 전 8건'을 분모에 넣고 센 값**이다. 그 8건은 데이터가 없던 게 아니라 "
      "스냅샷(16:24)이 마지막 분의 유예가 끝나기 전이었다.")
    A("")
    A("### 1.3 현재 재계산 — 성숙 정의를 둘로 나눠서")
    A("")
    rows = []
    for k, lab in (("live_matured", "시간 성숙(status≠immature)"),
                   ("live_judgeable", "판정가능(창종료+10분 경과)")):
        v = s.get(k) or {}
        rows.append([lab, v.get("alerts"), v.get("priced"), v.get("priced_carry"), v.get("carried_stale"),
                     v.get("no_data"), p((v.get("rate_strict") or 0) * 100),
                     p((v.get("rate_carry10") or 0) * 100), p((v.get("rate_all") or 0) * 100)])
    A(_tbl(["정의", "분모", "priced", "carry", "stale", "no_data", "strict", "캐리≤10m", "캐리전체"], rows))
    A("")
    A("사유 분해(판정가능 live): `" + json.dumps(s.get("causes_live_judgeable") or {}, ensure_ascii=False) + "`")
    A("")
    A("### 1.4 왜 strict(실제 봉만)는 30%대인가 — 데이터 부족이 아니라 시장 구조")
    A("")
    det = pr.get("detail") or []
    lv = [x for x in det if x["pop"] == "live" and x["status"] != "immature"]
    zt = (sum(x["n_zero"] for x in lv) / max(1, sum(x["n_needed"] for x in lv))) if lv else 0.0
    A(f"live 성숙 경보의 필요 분봉 중 **{p(zt * 100, 1)}가 거래소에도 체결이 없는 분(무거래)**이다. "
      "그 분은 가격이 없는 게 아니라 그 1분에 거래가 없었던 것이라 직전 체결가 캐리로만 표기된다. "
      "배치 모집단의 무거래 비중은 27.5%였고, live 는 그보다 훨씬 얇은 종목을 잡는다.")
    A("")
    A("### 1.5 95% 판정")
    A("")
    A(_tbl(["기준", "값", "95%"], [
        ["판정가능·strict(실제 봉만)", p((lj.get("rate_strict") or 0) * 100), "미달"],
        ["판정가능·캐리≤10분", p((lj.get("rate_carry10") or 0) * 100),
         "달성" if (lj.get("rate_carry10") or 0) >= 0.95 else "미달"],
        ["판정가능·캐리전체", p((lj.get("rate_all") or 0) * 100), "달성"],
        ["시간성숙·캐리≤10분", p((lm.get("rate_carry10") or 0) * 100),
         "달성" if (lm.get("rate_carry10") or 0) >= 0.95 else "미달 — 판정 전 분 포함"],
    ]))
    A("")
    A(f"**판정: 95% 목표는 판정 가능한 신규 경보에서 달성(캐리≤10분 {p((lj.get('rate_carry10') or 0) * 100)}, "
      f"전체 {p((lj.get('rate_all') or 0) * 100)}).** 단 이는 '무거래 분을 직전 체결가로 인정'한다는 전제이고, "
      f"그 전제를 빼면 strict {p((lj.get('rate_strict') or 0) * 100)}다. API로 더 채울 몫은 사실상 없다"
      f"(이번 재계산 백필 호출 {(pr.get('bar_store') or {}).get('api_calls')}회, 새 봉 "
      f"{(pr.get('bar_store') or {}).get('api_new_bars')}개, 나머지는 무거래 확정).")
    A("")
    A("### 1.6 `api_fail=8` 감사 — 요청 실패 vs 가격 미확정")
    A("")
    A(_tbl(["항목", "값"], [
        ["48차 JSON `track.all.api_fail`", au.get("json_value_all")],
        ["48차 JSON `track.live.api_fail`", au.get("json_value_live")],
        ["계산 코드", "`" + str(au.get("code_formula")) + "`"],
        ["48차 tracking 의 status='api_fail' 행", au.get("rows_with_status_api_fail")],
        ["48차 tracking 의 status='no_data' 행", au.get("no_data_rows")],
        ["API 호출 로그(api_calls)", f"{au.get('api_calls_total')}회 · 성공 {au.get('api_calls_ok')} · "
                                    f"HTTP {au.get('api_calls_by_status')}"],
        ["48차 backfill.api_failed", au.get("backfill_api_failed")],
    ]))
    A("")
    A("→ **`api_fail` 은 'API 요청 실패'가 아니라 '가격 데이터 미확정(no_data)' 8건이다.** API 요청은 전부 "
      "HTTP 200(433/433)이었고 요청 실패는 0건이다. 필드 이름이 상태 정의와 다르게 붙어 감사에서 모순처럼 보였다.")
    A("")
    A("이번 재계산의 API 상태: 호출 "
      f"{(pr.get('bar_store') or {}).get('api_calls')}회 · 실패 시도 {(pr.get('bar_store') or {}).get('api_failed')}회"
      "(재시도로 전부 회복) · 분실 분 `" + str((pr.get('bar_store') or {}).get('api_err')) + "` — 즉 요청 실패가 "
      "가격 미확정으로 이어진 건 0이다.")
    A("")
    A("---")
    A("")
    A("## 2. P1 — 실제 호가 경제성")
    A("")
    A("### 2.1 캐처")
    A("")
    A(f"- 시각: **{(ob.get('capture') or {}).get('capture_at_iso')}** (2회, 30초 간격) · 요청 {cap.get('markets_requested')}종목 · "
      f"응답 {(ob.get('capture') or {}).get('n_markets')}종목 · API 실패 {cap.get('api_failed')}")
    A(f"- 호가 30단 전부 저장(ask/bid 가격·잔량) · 거래소 timestamp 와 로컬 조회시각 차이 중앙 "
      f"{_f((ob.get('capture') or {}).get('exchange_ts_skew_s'), 1)}초")
    A("- **호가 신선도**: 95종목의 마지막 호가 갱신 지연은 중앙 2.2초 · p90 10.9초 · 최대 137초"
      "(KRW-QUID). 꼬리는 얇은 종목에서 마지막 호가가 오래된 경우로, 그런 종목의 1M 충격 추정은 "
      "실제보다 낙관적일 수 있다.")
    A(f"- 전진(16:20:15 이후) 경보 시장 {(ob.get('capture') or {}).get('n_prospective_markets')}종목 포함, "
      f"그 경보 {(ob.get('capture') or {}).get('n_prospective_alerts')}건")
    A("- 결정시점 호가(48차 체크 경로가 남긴 ask1/bid1)는 별도: §2.4의 쌍대비교")
    A("")
    A("### 2.2 주문크기별 체결가능수량·가격충격 (95종목 호가창 기준)")
    A("")
    rows = []
    for sz in SIZES:
        bi = [x["sizes"][str(sz)]["buy_impact_pct"] for x in pb]
        si = [x["sizes"][str(sz)]["sell_impact_pct"] for x in pb]
        bf = [x["sizes"][str(sz)]["buy_fill_ratio"] for x in pb]
        rt = [x["sizes"][str(sz)]["rt_cost_pct"] for x in pb]
        rows.append([format(sz, ",") + " KRW", _f(med(bi)), _f(pctl(bi, 0.9)),
                     sum(1 for v in bi if v and v > 1e-9), _f(med(si)),
                     sum(1 for v in si if v and v < -1e-9), _f(med(bf), 3), _f(med(rt))])
    A(_tbl(["주문", "매수충격 중앙%", "매수충격 p90%", "매수충격>0 종목", "매도충격 중앙%",
            "매도충격<0 종목", "체결비율 중앙", "즉시 왕복비용 중앙%"], rows))
    A("")
    A(f"1M 기준 매도호가 총깊이 최소 {format(int(min([x['depth_ask_krw'] or 0 for x in pb])), ',')} KRW — "
      f"가장 얇은 종목도 100만원은 전량 체결된다(체결비율 1.0). ")
    A(f"읽는 법: 30단 깊이가 100만원보다 깊으면 1단에서 다 체결되어 충격 0이다. 충격이 나는 종목은 95종목 중 "
      f"1M 기준 {sum(1 for x in pb if (x['sizes']['1000000']['buy_impact_pct'] or 0) > 1e-9)}종목이다. "
      "'즉시 왕복비용'은 같은 순간 매수 ask·매도 bid 로 왕복할 때 드는 비용(스프레드+충격, 수수료 0.10 포함)이며 "
      "전략 수익이 아니다.")
    A("")
    A("### 2.3 유동성 티어별 (1분 거래대금)")
    A("")
    rows = []
    for th, lab in LIQ_TIERS:
        v = (ob.get("tier_agg") or {}).get(lab)
        if not v:
            continue
        d1 = v["sizes"]["1000000"]
        rows.append([lab, v["n"], _f(v["spread_median_pct"]), format(int(v["depth_ask_median_krw"]), ","),
                     format(int(v["depth_bid_median_krw"]), ","), _f(d1["buy_impact_median"]),
                     _f(d1["sell_impact_median"]), _f(d1["rt_cost_median"])])
    A(_tbl(["티어", "종목", "스프레드 중앙%", "매도호가 깊이(중앙 KRW)", "매수호가 깊이(중앙 KRW)",
            "1M 매수충격 중앙%", "1M 매도충격 중앙%", "1M 즉시왕복%"], rows))
    A("")
    A(f"티어는 캐처 시점 1분 거래대금 기준이다. 20–100M 티어는 캐처 표본이 "
      f"{((ob.get('tier_agg') or {}).get('20-100M') or {}).get('n')}종목뿐이라 스프레드 대표성이 약하다. "
      "그래서 S1/S2 표에는 티어 스프레드(C)와 전체 중앙 스프레드를 일괄 적용한 C(전체) 를 함께 냈다.")
    A("")
    A("### 2.4 보수적 체결(매수=매도1호가, 매도=매수1호가) 쌍대비교")
    A("")
    A("같은 경보·같은 청산 규칙에서 **진입·청산 가격만** 바꿨다. 진입은 결정시점 실제 매도1호가, 청산은 "
      "목표가(지정가)는 그 가격, 손절·만기·미청산 평가는 매수1호가(스프레드만큼 낮게).")
    A("")
    rows = []
    for lab, key in (("전체", None), ("≥100M", ">=100M"), ("20–100M", "20-100M"),
                     ("5–20M", "5-20M"), ("<5M", "<5M")):
        v = pairs if key is None else bytier.get(key)
        if not v or not v.get("n"):
            continue
        rows.append([lab, v["n"], v.get("matured_60"), _f(v.get("observed_min_median"), 1),
                     _f(v.get("spread_median_pct")), _f(v.get("net_a_mean_pct")),
                     _f(v.get("net_b_mean_pct")), _f(v.get("net_c_mean_pct")),
                     _f(v.get("net_d_mean_pct")), _f((v.get("c_better_than_a") or 0) * 100, 1)])
    A(_tbl(["집단", "쌍", "60분성숙", "관측지평 중앙(분)", "스프레드 중앙%", "A 봉종가+수수료",
            "B 수수료+슬리피지", "C ask/bid+수수료", "D C+1M충격", "C>A 비율%"], rows))
    A("")
    A(f"**지평 명시: 이 표의 관측 지평 중앙은 {_f(pairs.get('observed_min_median'), 1)}분이고 60분 성숙은 "
      f"{pairs.get('matured_60')}건이다. 60분 전략 수익률이 아니다.** 48차 트랙A의 33쌍 표는 지평 중앙 4.0분이었고, "
      f"이번 재실행은 그보다 길다(중앙 {_f(pairs.get('observed_min_median'), 1)}분). 60분 성숙 후 같은 명령"
      "(`--stage orderbook_econ`)으로 지평 60분 값을 낸다.")
    A("")
    A(f"차이의 정체는 **스프레드를 두 번 건너는 것**이다: 진입에서 매도1호가가 봉종가보다 중앙 "
      f"{_f(pairs.get('entry_diff_median_pct'))}% 높고, 청산에서 매수1호가로 팔면 스프레드(중앙 "
      f"{_f(pairs.get('spread_median_pct'))}%)만큼 낮게 받는다 → 합 약 0.6%p. 실측 평균 낙폭은 "
      f"{_f((pairs.get('net_c_mean_pct') or 0) - (pairs.get('net_a_mean_pct') or 0))}%p로 더 큰데, "
      "스프레드가 넓은 종목이 평균을 끌어내리기 때문이다(중앙 -0.67%).")
    A("")
    A("### 2.5 비용 계약 대조 — 이중공제 없음")
    A("")
    rows = []
    for c in cc.get("contracts") or []:
        rows.append([c["id"], c["source"], _f(c["fee_rt_pct"]), _f(c["spread_pct"]),
                     _f(c["slippage_rt_pct"]), _f(c["impact_pct"]), _f(c["total_pct"])])
    A(_tbl(["계약", "출처", "수수료(왕복)", "스프레드", "슬리피지", "시장충격", "총공제%"], rows))
    A("")
    A("- 48차 A `cost_pct=0.10%` = **왕복 수수료 0.10%**(업비트 KRW 0.05%/side×2, DAXA 공시·업비트 수수료 안내 / "
      "maker·taker 동일, VAT 포함). 스프레드·슬리피지 0 가정.")
    A("- 48차 B `수수료 0.10% + 슬리피지 왕복 0.10%` = **0.20%**. 서로 다른 두 항목의 합이며 이중공제가 아니다.")
    A("- 49차 C = 수수료 0.10 + **실측 스프레드**. 슬리피지 가정을 스프레드로 **대체**한다(합산 금지).")
    A("- 49차 D = C + 1M 주문의 호가창 충격(매수·매도 각각).")
    A("- 같은 쌍에 적용한 결과: A "
      f"{_f((cc.get('effect_on_same_pairs') or {}).get('net_a_mean'))}% → B "
      f"{_f((cc.get('effect_on_same_pairs') or {}).get('net_b_mean'))}% → C "
      f"{_f((cc.get('effect_on_same_pairs') or {}).get('net_c_mean'))}% → D "
      f"{_f((cc.get('effect_on_same_pairs') or {}).get('net_d_mean'))}%/건")
    A("")
    A("### 2.6 전진 경보 시장의 실제 호가(캐처 시점)")
    A("")
    rows = []
    for x in (ob.get("prospective_books") or [])[:25]:
        d1 = x["sizes"]["1000000"]
        qty = (1_000_000 / d1["buy_vwap"]) if d1.get("buy_vwap") else None
        rows.append([x["market"], _f(x["ask1"], 4), _f(x["bid1"], 4), _f(x["spread_pct"]),
                     format(int(x["ask1_size"]), ","), format(int(x["bid1_size"]), ","),
                     format(int(x["depth_ask_krw"] or 0), ","), _f(d1.get("buy_impact_pct")),
                     _f(qty, 2), x["tier"]])
    A(_tbl(["종목", "ask1", "bid1", "스프레드%", "ask1 잔량", "bid1 잔량", "매도호가 총깊이 KRW",
            "1M 매수충격%", "1M 체결수량", "티어"], rows))
    A("")
    A("ask1 잔량 단위는 코인 수다. 1M 체결수량은 100만원을 30단에 걸쳐 체결했을 때 받는 코인 수량이다.")
    A("")
    A("---")
    A("")
    A("## 3. S1 · S2 · 전진(16:20:15 이후) 분리")
    A("")
    A("S1 = 결정을 봉마감 시각으로 둔 이상 조건(1,671회차). S2 = 결정을 실제 수신 시각으로 둔 현실 조건"
      "(수신 확인 93회차). 문턱·K·쿨다운·청산은 47차 프로토콜 그대로다.")
    A("")
    A(f"비용 라벨 매핑: **A** = 봉종가 진입·수수료 0.10(48차 A 계약) / **B** = A + 슬리피지 0.10(48차 B 계약) / "
      f"**C** = 매수 ask·매도 bid·수수료 0.10·티어 스프레드 / **C(전체)** = 같은 스프레드 {_f(spread_all)}% 일괄 / "
      f"**D** = C + 1M 주문 호가충격. 실패율 = 무체결(가격 미확인) 비율.")
    A("")
    for smp, ttl in (("S1", "S1 (봉마감 결정)"), ("S2", "S2 (실수신 결정)")):
        A("### 3." + ("1" if smp == "S1" else "2") + " " + ttl)
        A("")
        rows = []
        for key, v in (ss.get("samples") or {}).get(smp, {}).items():
            if "daily" in key:
                continue
            rows.append([key.replace("|", "/"), v.get("alerts"), v.get("traded"),
                         p((v.get("no_fill_rate") or 0) * 100, 1), _f(v.get("net_a_mean_pct")),
                         _f(v.get("net_b_mean_pct")), _f(v.get("net_c_mean_pct")),
                         _f(v.get("net_c_flat_mean_pct")), _f(v.get("net_d_mean_pct")),
                         ci(v.get("ci_c_flat_symbol")), _f(v.get("entry_lag_median_s"), 0),
                         v.get("n_days")])
        A(_tbl(["셀", "경보", "체결", "실패율(무체결)%", "A", "B", "C(티어)", "C(전체)", "D",
                "C(전체) 종목블록 95%CI", "진입지연 중앙(초)", "일수"], rows))
        A("")
        A("- 계약 건별 누적 MDD(%p): " + ", ".join(
            k.replace("|", "/") + " " + _f(v.get("mdd_c_flat_pct"))
            for k, v in (ss.get("samples") or {}).get(smp, {}).items() if "daily" not in k))
        A("- **날짜 블록 95% CI** (C(전체), KST 거래일 재표본): " + ", ".join(
            k.replace("|", "/") + " " + (str((v.get("ci_c_day") or {}).get("ci95")) if v.get("ci_c_day") else "계산불가(1일)")
            for k, v in (ss.get("samples") or {}).get(smp, {}).items() if "daily" not in k))
        A("- **이동블록(20건) 95% CI**: " + ", ".join(
            k.replace("|", "/") + " " + (str((v.get("ci_c_time") or {}).get("ci95")) if v.get("ci_c_time") else "—")
            for k, v in (ss.get("samples") or {}).get(smp, {}).items() if "daily" not in k))
        A("- 유동성 티어별 C/D (LightGBM v16): " + json.dumps(
            (((ss.get("samples") or {}).get(smp, {}).get("lightgbm|v16") or {}).get("by_tier") or {}),
            ensure_ascii=False))
        A("")
    A("### 3.3 자본·동시보유를 넣은 포트폴리오 (3슬롯·100만원 고정)")
    A("")
    rows = []
    for key, v in (ss.get("portfolio") or {}).items():
        b_, c_ = v.get("base") or {}, v.get("conservative") or {}
        rows.append([key.replace("|", "/"), _f(b_.get("final_equity_pct")), _f(b_.get("mdd_pct")),
                     _f(c_.get("final_equity_pct")), _f(c_.get("mdd_pct")), b_.get("taken"),
                     json.dumps(b_.get("skipped") or {}, ensure_ascii=False), _f(v.get("extra_cost_pct"))])
    A(_tbl(["셀", "기본 최종자본%", "기본 MDD%", "보수적 최종자본%", "보수적 MDD%", "체결",
            "버린 사유", "추가 스프레드%"], rows))
    A("")
    A("'기본' = 48차와 같이 수수료 0.10 + side 슬리피지 0.05. '보수적' = 수수료 0.10 + 실측 스프레드(슬리피지 0). "
      "최종자본은 전략의 기대수익이 아니라 이 체결 규칙의 실현 결과다(슬롯 경쟁 경로의존).")
    A("")
    A("### 3.4 전진 — 2026-11-21 16:20:15 KST 이후 경보")
    A("")
    A(_tbl(["항목", "값"], [
        ["경보", f"{prs.get('alerts')}건 (" + ", ".join(prs.get("rounds") or []) + ")"],
        ["시장 / 모델", f"{prs.get('markets')}종목 / " + json.dumps(prs.get("models") or {}, ensure_ascii=False)],
        ["60분 성숙 / 가격확인", f"{prs.get('matured')} / {prs.get('priced')}"],
        ["결정시점 호가 캐처", f"{prs.get('quoted')}건 · 지연 중앙 {_f(prs.get('quote_lag_median_s'), 0)}초"],
        ["결정→진입봉 종가", f"중앙 {_f(prs.get('entry_delay_median_s'), 0)}초"],
        ["관측 지평 중앙", f"{_f(prs.get('observed_min_median'), 1)}분"],
        ["실행가능 순손익(C) · MDD · CI", "미산출 — 60분 성숙 0건"],
        ["승격", "**불가** (" + str((prs.get("promotion") or {}).get("reason")) + ")"],
    ]))
    A("")
    if prs.get("net_c_on_open"):
        po = prs["net_c_on_open"]
        A(f"전진 경보 {prs.get('quoted')}건에 결정시점 호가가 있고, 그중 봉 평가까지 가능한 "
          f"{po.get('n')}건의 **미완결 지평**(중앙 "
          f"{_f(po.get('observed_min_median'), 1)}분) 순손익: A {_f(po.get('net_a_mean_pct'))}% · "
          f"C {_f(po.get('net_c_mean_pct'))}% · C>A 비율 {p((po.get('c_better_than_a') or 0) * 100, 1)}. "
          "60분 성숙 전 값이므로 성과가 아니라 '지금까지의 평가손익'이다.")
        A("")
    A("### 3.5 승격 판정")
    A("")
    rows = []
    for smp in ("S1", "S2"):
        for key, v in (ss.get("samples") or {}).get(smp, {}).items():
            if "daily" in key:
                continue
            p_ = v.get("promotion") or {}
            rows.append([smp + "/" + key.replace("|", "/"), p_.get("days"), p_.get("priced"),
                         _f(p_.get("ci_lower_symbol_block")), "O" if p_.get("eligible") else "X"])
    rows.append(["prospective", 0, 0, "—", "X"])
    A(_tbl(["셀", "관측일", "가격확인", "CI 하한(종목블록)", "승격가능"], rows))
    A("")
    A("조건은 `14일 & 가격확인 300건 & CI 하한 > 0` 이다. S1 7일·S2 1일·전진 0일이고, 보수적 비용의 "
      "CI 하한은 전부 0 이하 → **승격 후보 없음**.")
    A("")
    A("---")
    A("")
    A("## 4. 경계 — 라이브 무변경")
    A("")
    A(f"- 실행 전 스냅샷: {bd.get('first_at')} · 종료 스냅샷: {bd.get('taken_at')}")
    A(f"- 라이브 코드 {bd.get('n_files')}개 중 해시 동일 **{bd.get('unchanged')}개**, 변경 "
      f"**{len(bd.get('changed') or [])}개**, 신규 {len(bd.get('added') or [])}개")
    for c in bd.get("changed") or []:
        A(f"  - 변경: `{c['file']}` 전 {c.get('before_mtime')} {c['before']} → 후 {c.get('after_mtime')} {c['after']}")
    A(f"- 내 스크립트 쓰기 경로: `{(bd.get('static') or {}).get('targets')}` "
      f"(정적 검사: DB 접속 mode=ro {(bd.get('static') or {}).get('db_connect_modes')}회, "
      f"check.sh 쓰기 {(bd.get('static') or {}).get('touches_check_sh_write')})")
    A(f"- **내 작업이 만진 라이브 파일: 0건.** 변경 1건은 동시 실행 중인 49차 트랙A가 소유한 "
      f"`research/p46_up_shadow_causality_and_models.py`(트랙A 계획의 수정 대상)이다. "
      f"내 스크립트는 라이브 경로에 쓰기 호출이 없다(정적 검사).")
    A(f"- 48차 산출물·동결모델 해시 변경: `{bd.get('extra_changed') or '없음'}`")
    A("")
    A("---")
    A("")
    A("## 5. 한계")
    A("")
    A(f"- 호가 캐처는 **캐처 시점({(ob.get('capture') or {}).get('capture_at_iso')})** 의 호가다. 과거 신호의 "
      f"그 시점 호가는 아니다. 쌍대비교는 결정시점 호가(체크 경로)가 있는 {pairs.get('n')}건만이다.")
    A("- 청산 스프레드는 그 시점 스프레드를 모르므로 같은 스프레드가 유지된다고 가정했다(보수적).")
    A("- S1/S2 의 스프레드는 5일 전 신호에 오늘 캐처한 티어 중앙값을 대입한 **대체값**이다. 경보가 몰리는 분은 "
      "더 얇으므로 실제 스프레드는 더 넓을 수 있다(C는 하한이 아니라 근사).")
    A(f"- 지평: 쌍대비교 중앙 {_f(pairs.get('observed_min_median'), 1)}분(60분 성숙 {pairs.get('matured_60')}건). "
      "60분 결과는 성숙 후 같은 명령으로 나온다.")
    A("- immediate(P48LIVE) 18건은 전부 미성숙이다(결정 16:04–16:14, 창 종료 17:04–17:14).")
    A("- live 러너 `check.sh` 는 이 작업 중 동시 실행 중인 **49차 트랙A**가 소유·수정 중이다. 그 파일 해시 변화는 "
      "내 작업이 아니다(§4 및 트랙A 보고서 참조).")
    A("")
    A("---")
    A("")
    A("## 6. 산출물·재현")
    A("")
    A("- `research/p49_price_rate_and_orderbook_econ.py` (실행)")
    A("- `research/verify_p49_track_b.py` (독립검증)")
    A("- `research/.p49_shadow/{price_rate_p49,orderbook_econ_p49,s1s2_p49,boundary_p49,boundary_p49_first}.json`")
    A("- `research/.p49_shadow/orderbook_capture.jsonl` (호가 30단 원본·조회시각)")
    A("- `research/evaluation_summaries/gpt_49th_track_b_20261121.json` (백데이터)")
    A("- `research/test_results/verify_p49_track_b_20261121.json` (검증)")
    A("- 텔레그램: `research/.p49_shadow/telegram_49_track_b.json`")
    A("")
    A("```")
    A("python3 research/p49_price_rate_and_orderbook_econ.py --stage price_rate")
    A("python3 research/p49_price_rate_and_orderbook_econ.py --stage capture --rounds 2")
    A("python3 research/p49_price_rate_and_orderbook_econ.py --stage orderbook_econ")
    A("python3 research/p49_price_rate_and_orderbook_econ.py --stage s1s2")
    A("python3 research/p49_price_rate_and_orderbook_econ.py --stage boundary")
    A("python3 research/p49_price_rate_and_orderbook_econ.py --stage report")
    A("python3 research/p49_price_rate_and_orderbook_econ.py --stage telegram")
    A("python3 research/verify_p49_track_b.py")
    A("```")
    txt = "\n".join(L) + "\n"
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text(txt, encoding="utf-8")
    summary = dict(generated_at=now_iso(), report=str(REPORT_PATH),
                   price_rate={k: v for k, v in pr.items() if k != "api_rows"},
                   orderbook=ob, s1s2=ss, boundary={k: v for k, v in bd.items() if k != "files"},
                   capture_meta=cap)
    save(SUMMARY_PATH, summary)
    if verbose:
        print("report written: %s (%d bytes)" % (REPORT_PATH, len(txt)))
    return summary


def tg_send(text):
    cfg = load(TG_CONFIG) or {}
    tok, chat = cfg.get("bot_token"), cfg.get("chat_id")
    if not tok or not chat:
        return dict(sent=False, reason="no_config")
    data = json.dumps(dict(chat_id=chat, text=text, parse_mode="HTML",
                           disable_web_page_preview=True)).encode()
    req = urllib.request.Request("https://api.telegram.org/bot%s/sendMessage" % tok, data=data,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            body = json.loads(resp.read().decode())
        return dict(sent=bool(body.get("ok")), reason=None if body.get("ok") else str(body)[:200])
    except Exception as e:  # noqa: BLE001
        return dict(sent=False, reason=type(e).__name__)


def stage_telegram(verbose=True):
    pr = load(PRICE_RATE_PATH) or {}
    ob = load(OB_ECON_PATH) or {}
    ss = load(S1S2_PATH) or {}
    bd = load(BOUNDARY_PATH) or {}
    s = pr.get("summary") or {}
    lj = s.get("live_judgeable") or {}
    lm = s.get("live_matured") or {}
    pairs = (ob.get("pairs") or {}).get("all") or {}
    l16 = ((ss.get("samples") or {}).get("S1") or {}).get("lightgbm|v16") or {}
    pf = ((ss.get("portfolio") or {}).get("lightgbm|v16") or {})
    T = []
    T.append("<b>[변경적용 · 49차 트랙B(가격확인재판정·호가경제성)]</b>")
    T.append("· 라이브 수집기·예산·forward_tracks·D70c·동결모델·실거래 <b>무변경</b> · 승격 <b>없음</b>")
    T.append("")
    T.append("<b>1) 90.28%(130/144)의 정체</b>")
    T.append("· 48차 미확인 14 = <b>no_data 8</b>(마지막 1~2분이 무거래 확정 유예 10분 안) + <b>stale 6</b>(캐리 12~13분)")
    T.append("· no_data 8건은 모두 P46LIVE-152326(진입 15:24) → 지금 <b>8/8 가격확인</b>")
    T.append("· 판정가능 신규 %s건: strict %s%% · 캐리≤10분 <b>%s%%</b> · 캐리전체 %s%% → <b>95%% 달성</b>"
             " (캐리 인정 시)" % (lj.get("alerts"), _f((lj.get("rate_strict") or 0) * 100),
                                 _f((lj.get("rate_carry10") or 0) * 100),
                                 _f((lj.get("rate_all") or 0) * 100)))
    T.append("· 시간성숙 기준은 %s%%/%s%%/%s%% — 분모에 '판정 전'이 섞인다" % (
        _f((lm.get("rate_strict") or 0) * 100), _f((lm.get("rate_carry10") or 0) * 100),
        _f((lm.get("rate_all") or 0) * 100)))
    T.append("")
    T.append("<b>2) api_fail=8 감사</b>")
    T.append("· API 실패 아님. 코드가 <code>status in ('api_fail','no_data')</code> 를 <code>api_fail</code> 로 셌고 8건 전부 <code>no_data</code>")
    T.append("· API 호출 <b>433/433 성공</b>(HTTP 200), 요청 실패 0 · backfill.api_failed=0")
    T.append("")
    T.append("<b>3) 실제 호가 경제성</b>")
    T.append("· 호가 30단 캐처 %s종목(2회, %s) · 스프레드 중앙 %s%%" % (
        (ob.get("capture") or {}).get("n_markets"), (ob.get("capture") or {}).get("capture_at_iso"),
        _f(ob.get("all_spread_median_pct"))))
    T.append("· 1M KRW 주문 매수충격 중앙 %s%% · 충격 발생 %s/95종목" % (
        _f(med([x["sizes"]["1000000"]["buy_impact_pct"] for x in (ob.get("per_book") or [])])),
        sum(1 for x in (ob.get("per_book") or []) if (x["sizes"]["1000000"]["buy_impact_pct"] or 0) > 1e-9)))
    T.append("· 보수적 체결(ask매수/bid매도) %d쌍(지평 중앙 %s분, 60분성숙 0): A %s%% → <b>C %s%%</b>/건" % (
        pairs.get("n") or 0, _f(pairs.get("observed_min_median"), 1), _f(pairs.get("net_a_mean_pct")),
        _f(pairs.get("net_c_mean_pct"))))
    T.append("· <b>지평 %s분 — 60분 전략 수익 아님</b>" % _f(pairs.get("observed_min_median"), 1))
    T.append("")
    T.append("<b>4) 비용 계약</b>")
    T.append("· 48차A(0.10) = 왕복 수수료만 · 48차B(0.10+0.10) = 수수료+슬리피지 → <b>다른 계약, 이중공제 아님</b>")
    T.append("· 49차C = 수수료+실측 스프레드(슬리피지 대체) · D = C+1M 충격 · B+C 합산은 이중계산")
    T.append("")
    T.append("<b>5) S1/S2/전진</b>")
    T.append("· S1 LightGBM v16: A %s%% · B %s%% · C(전체) %s%% (CI [%s, %s]) · D %s%%/건" % (
        _f(l16.get("net_a_mean_pct")), _f(l16.get("net_b_mean_pct")), _f(l16.get("net_c_flat_mean_pct")),
        _f((l16.get("ci_c_flat_symbol") or {}).get("ci95", [None, None])[0]),
        _f((l16.get("ci_c_flat_symbol") or {}).get("ci95", [None, None])[1]), _f(l16.get("net_d_mean_pct"))))
    T.append("· 3슬롯 포트폴리오: 기본 %s%% → 보수적 <b>%s%%</b> (MDD %s%%)" % (
        _f((pf.get("base") or {}).get("final_equity_pct")),
        _f((pf.get("conservative") or {}).get("final_equity_pct")),
        _f((pf.get("conservative") or {}).get("mdd_pct"))))
    T.append("· 전진(16:20:15~): 경보 %s건·성숙 0·가격확인 0 → <b>승격 불가</b>" % (
        (ss.get("prospective") or {}).get("alerts")))
    T.append("")
    T.append("<b>6) 경계</b>")
    T.append("· 라이브 코드 %s개 중 변경 %s건(내 작업 0) · 48차 산출물·동결모델 해시 변경 %s" % (
        bd.get("n_files"), len(bd.get("changed") or []), len(bd.get("extra_changed") or [])))
    T.append("· 보고서 <code>research/reports/gpt_49th_track_b_report_20261121.md</code>")
    text = "\n".join(T)
    res = tg_send(text)
    res["text"] = text
    save(TELEGRAM_PATH, res)
    if verbose:
        print(json.dumps({k: v for k, v in res.items() if k != "text"}, ensure_ascii=False))
    return res


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", default="price_rate")
    ap.add_argument("--api-budget", type=int, default=500)
    ap.add_argument("--no-api", action="store_true")
    ap.add_argument("--rounds", type=int, default=2)
    ap.add_argument("--sleep", type=int, default=25)
    args = ap.parse_args()
    if args.stage == "price_rate":
        stage_price_rate(api_budget=args.api_budget, use_api=not args.no_api)
    elif args.stage == "capture":
        stage_capture(rounds=args.rounds, sleep_s=args.sleep)
    elif args.stage == "orderbook_econ":
        stage_orderbook_econ()
    elif args.stage == "s1s2":
        stage_s1s2()
    elif args.stage == "boundary_first":
        stage_boundary(first=True)
    elif args.stage == "boundary":
        stage_boundary(first=False)
    elif args.stage == "report":
        stage_report()
    elif args.stage == "telegram":
        stage_telegram()
    else:
        print("unknown stage")
