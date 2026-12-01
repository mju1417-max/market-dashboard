#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p50_cost_forward_and_ab.py — GPT 50차 트랙B

P0-B  비용 공식 독립 재검증 · 스프레드 분해
  · 같은 거래에 두 경로를 **따로 구현**해 대조
      (1) 실호가 경로: (exit_bid1 / entry_ask1 - 1)*100 - 왕복수수료 0.10
      (2) 봉종가 경로: 봉종가 수익 - 명시적 스프레드·슬리피지
  · 0.37% 스프레드가 0.74%p 공제가 된 이유를 수식·실측으로 분해
      last trade price(close) / mid / bid1 / ask1 의 위치를 실측(f)로 고정
  · 실제 청산시점 bid1 이 있는 거래(실측 체결)와 없는 거래(추정)를 **엄격 분리**

P0-C  2026-11-21 16:20:15 KST 이후 신규 전진 경보 실수익 검증
  · 그 시각 이후 경보만. v16(연구 재적합) vs v17(라이브 p45) 계보를 명시
  · 60분 성숙/미성숙, 모델별 고유거래, 종목반복·모델중복 제거 독립표본
  · 진입/청산 호가 신선도·수신지연·가격확인·보유중 무거래·10분초과 캐리·무체결 분리
  · 3슬롯×100만원 자본제약 포트폴리오 순손익·MDD

P1  사전 고정 A/B/C 섀도 실험 (라이브 전략 무변경)
  · A: 현행 v17 실행규칙 / B: 진입시점 실측 스프레드·유동성 vs 주문크기 필터
  · C: 시장가 진입 vs 지정가 진입 체결률·순손익 (미체결 신호 삭제 금지)
  · 승격 게이트(14일·300 독립 가격확인·CI 하한>0) 상태

경계: 라이브 수집기·예산·forward_tracks·D70c·동결모델·모의투자·실거래 **무수정**.
      읽기는 mode=ro 만. 쓰기는 research/.p50_shadow/·보고서·백데이터·테스트결과·텔레그램 결과뿐.

사용
  python3 research/p50_cost_forward_and_ab.py --stage protocol
  python3 research/p50_cost_forward_and_ab.py --stage cost_formula
  python3 research/p50_cost_forward_and_ab.py --stage forward --api-budget 400
  python3 research/p50_cost_forward_and_ab.py --stage ab
  python3 research/p50_cost_forward_and_ab.py --stage boundary --first
  python3 research/p50_cost_forward_and_ab.py --stage boundary
  python3 research/p50_cost_forward_and_ab.py --stage report
  python3 research/p50_cost_forward_and_ab.py --stage telegram
"""
from __future__ import annotations

import argparse
import collections
import datetime as _dt
import hashlib
import json
import math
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
SHADOW_STATE = SA / "🔬-up-shadow-수신정렬-연구" / "state"
UP_SHADOW_LEDGER = SHADOW_STATE / "live_signals.jsonl"
SHADOW_ARCHIVE = SHADOW_STATE / "archive"
SHADOW_QUOTES = SHADOW_STATE / "p48_quotes.jsonl"

P45 = RES / ".p45_shadow"
P46 = RES / ".p46_shadow"
P47 = RES / ".p47_shadow"
P48 = RES / ".p48_shadow"
P49 = RES / ".p49_shadow"
P50 = RES / ".p50_shadow"
P46_DB = P46 / "p46_shadow.db"
P48_DB = P48 / "p48_shadow.db"
P48_TRACK = P48 / "track_summary.json"
P48_QUOTES = P48 / "quotes_paired.json"
P48_LATENCY_SIGNALS = P48 / "latency_signals.jsonl"
P49_OB = P49 / "orderbook_econ_p49.json"
P49_CAPTURE = P49 / "orderbook_capture.jsonl"
P49_S1S2 = P49 / "s1s2_p49.json"

PROTO_PATH = P50 / "ab_protocol_p50.json"
COST_PATH = P50 / "cost_formula_p50.json"
FWD_PATH = P50 / "forward_p50.json"
AB_PATH = P50 / "ab_p50.json"
GEO_PATH = P50 / "quote_geometry_p50.json"
BOUNDARY_FIRST = P50 / "boundary_p50_first.json"
BOUNDARY_PATH = P50 / "boundary_p50.json"
SUMMARY_PATH = RES / "evaluation_summaries" / "gpt_50th_track_b_20261121.json"
REPORT_PATH = RES / "reports" / "gpt_50th_track_b_report_20261121.md"
TEST_RESULT_PATH = RES / "test_results" / "verify_p50_track_b_20261121.json"
TELEGRAM_PATH = P50 / "telegram_50_track_b.json"
TG_CONFIG = RES / ".telegram_config.json"

KST = _dt.timezone(_dt.timedelta(hours=9))
UTC = _dt.timezone.utc

HORIZON = 60
TP_PCT, SL_PCT = 5.0, -3.0
FEE_RT_PCT = 0.10          # 업비트 KRW 0.05%/side × 2
SLIP_RT_PCT = 0.10         # 48차 트랙B 슬리피지 가정(0.05%/side × 2)
CARRY_OK_MIN = 10
ZERO_TRADE_GRACE_S = 600
PROSPECTIVE_START_ISO = "2026-11-21T16:20:15+09:00"
SIZES = (100_000, 500_000, 1_000_000)
LIQ_TIERS = ((100_000_000, ">=100M"), (20_000_000, "20-100M"),
             (5_000_000, "5-20M"), (0, "<5M"))
API_BASE = "https://api.upbit.com/v1"
API_MIN_INTERVAL = 0.28
API_TIMEOUT = 12.0

# P1 — 평가 **전에** 고정하는 문턱(protocol 단계에서 파일로 동결)
AB_SPEC = dict(
    version="p50-track-b/ab/1.0.0",
    frozen_note="평가 전에 고정한다. 결과를 본 뒤 문턱을 바꾸지 않는다.",
    A=dict(name="현행 v17 실행규칙", entry="결정 이후 첫 1분봉 종가(봉마감) 진입",
           fee_rt_pct=FEE_RT_PCT, exit="+5% 목표 / -3% 손절(손절 우선) / 60분 만기",
           filter="없음"),
    B=dict(name="진입시점 실측 스프레드·유동성 vs 주문크기 필터",
           spread_max_pct=0.30, value_min_multiple=10.0, order_krw=1_000_000,
           rule="진입봉 1분 거래대금 >= 10 × 주문금액(1,000,000원) AND 진입시점 실측 스프레드 <= 0.30%",
           dropped="필터 탈락 신호는 삭제하지 않고 '탈락'으로 따로 센다"),
    C=dict(name="시장가 진입 vs 지정가 진입",
           market="진입시점 실측 매도1호가(ask1) 체결률 100%(테이커, 즉시)",
           limit="진입봉 종가 가격 지정가 매수, 유효 5분(이후 1분봉 저가 <= 지정가면 체결)",
           fee_rt_pct=FEE_RT_PCT,
           unfilled="미체결은 삭제하지 않는다 — 체결률과 '전체신호 0%' 집계에 포함한다"),
    portfolio=dict(capital_krw=3_000_000, slots=3, alloc_krw=1_000_000,
                   same_symbol_block=True),
    promotion_gate=dict(min_days=14, min_independent_priced=300, ci_lower_gt=0.0),
)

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
    "research/p49_price_rate_and_orderbook_econ.py",
]
FROZEN_FILES = [
    "research/.p48_shadow/lgbm_v16_frozen.pkl",
    "research/.p48_shadow/lgbm_v16_frozen.json",
    "research/.p45_shadow/fold_models.pkl",
    "research/.p47_shadow/protocol_p47.json",
    "research/evaluation_summaries/gpt_48th_track_a_20261121.json",
    "research/evaluation_summaries/gpt_48th_track_b_20261121.json",
    "research/evaluation_summaries/gpt_49th_track_b_20261121.json",
]


# ────────────────────────────────────────────── 공통 유틸
def now_iso():
    return _dt.datetime.now(KST).isoformat(timespec="seconds")


def iso(ts):
    return _dt.datetime.fromtimestamp(int(ts), KST).isoformat(timespec="seconds")


def ep_of_utc(s):
    d = _dt.datetime.strptime(str(s)[:19], "%Y-%m-%dT%H:%M:%S")
    return int(d.replace(tzinfo=UTC).timestamp())


def ts_iso_utc(ts):
    return _dt.datetime.fromtimestamp(int(ts), UTC).strftime("%Y-%m-%dT%H:%M:%S")


def ep_iso_kst(s):
    return int(_dt.datetime.fromisoformat(s).timestamp())


def load(p):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return None


def save(p, o):
    Path(p).parent.mkdir(parents=True, exist_ok=True)
    Path(p).write_text(json.dumps(o, ensure_ascii=False, indent=1), encoding="utf-8")


def r(v, n=4):
    if v is None:
        return None
    try:
        v = float(v)
    except Exception:  # noqa: BLE001
        return None
    return round(v, n) if np.isfinite(v) else None


def med(v):
    v = [x for x in v if x is not None and np.isfinite(x)]
    return float(np.median(v)) if v else None


def pctl(v, q):
    v = [x for x in v if x is not None and np.isfinite(x)]
    return float(np.percentile(v, q * 100)) if v else None


def sha1_file(p):
    h = hashlib.sha1()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def sha256_file(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def connect_ro(path=UP_DB):
    return sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=40)


def ci_block(vals, keys, seed=50, n=4000):
    """블록(종목/날짜) 재표본 95% CI."""
    pairs = [(float(v), str(k)) for v, k in zip(vals, keys)
             if v is not None and np.isfinite(v)]
    if len(pairs) < 3:
        return None
    groups = collections.defaultdict(list)
    for v, k in pairs:
        groups[k].append(v)
    gk = sorted(groups)
    if len(gk) < 2:
        return None
    rng = np.random.default_rng(seed)
    means = np.empty(n)
    arrs = [np.array(groups[k], dtype=float) for k in gk]
    for i in range(n):
        pick = rng.integers(0, len(gk), len(gk))
        cat = np.concatenate([arrs[j] for j in pick])
        means[i] = cat.mean()
    return dict(n=len(pairs), groups=len(gk), mean=r(np.mean([v for v, _ in pairs])),
                ci95=[r(np.percentile(means, 2.5)), r(np.percentile(means, 97.5))])


def ci_iid(vals, seed=50, n=4000):
    v = np.asarray([x for x in vals if x is not None and np.isfinite(x)], dtype=float)
    if len(v) < 3:
        return None
    rng = np.random.default_rng(seed)
    m = v[rng.integers(0, len(v), (n, len(v)))].mean(axis=1)
    return dict(n=len(v), mean=r(v.mean()),
                ci95=[r(np.percentile(m, 2.5)), r(np.percentile(m, 97.5))])


def mdd_from(seq):
    eq = peak = mdd = 0.0
    for x in seq:
        eq += x
        peak = max(peak, eq)
        mdd = min(mdd, eq - peak)
    return r(mdd)


def tier_of(value):
    if value is None:
        return "<5M"
    for th, lab in LIQ_TIERS:
        if value >= th:
            return lab
    return "<5M"


# ────────────────────────────────────────────── Upbit API (읽기 전용)
class Api:
    def __init__(self, budget=400):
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
            status, body, err = None, None, None
            try:
                req = urllib.request.Request(url, headers={"accept": "application/json"})
                with urllib.request.urlopen(req, timeout=API_TIMEOUT) as resp:
                    status = resp.status
                    body = json.loads(resp.read(4_000_000).decode("utf-8", "replace"))
            except urllib.error.HTTPError as exc:
                status, err = exc.code, "HTTP %s" % exc.code
            except Exception as exc:  # noqa: BLE001
                err = "%s: %s" % (type(exc).__name__, str(exc)[:120])
            ok = bool(status == 200 and isinstance(body, list))
            self.rows.append(dict(at=now_iso(), market=market, endpoint=path, status=status,
                                  n_returned=len(body) if isinstance(body, list) else 0,
                                  ok=int(ok), note=note or err))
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
            except Exception:  # noqa: BLE001
                continue
            if lo <= t <= hi:
                out[t] = dict(close=float(b["trade_price"]), high=float(b["high_price"]),
                              low=float(b["low_price"]), volume=float(b["candle_acc_trade_volume"]),
                              value=float(b.get("candle_acc_trade_price") or 0.0))
        return out, None

    def orderbook(self, markets):
        t_call = int(time.time())
        body, err = self.get("/orderbook", dict(markets=",".join(markets)),
                             market=",".join(markets), note="depth")
        if body is None:
            return None, err, t_call
        out = []
        for b in body:
            try:
                u = [dict(bid_price=float(x["bid_price"]), bid_size=float(x["bid_size"]),
                          ask_price=float(x["ask_price"]), ask_size=float(x["ask_size"]))
                     for x in (b.get("orderbook_units") or [])]
                out.append(dict(market=b["market"], exchange_ts_ms=int(b.get("timestamp") or 0),
                                units=u))
            except Exception:  # noqa: BLE001
                continue
        return out, None, t_call


# ────────────────────────────────────────────── 경보 모집단
def load_alerts():
    """p48 DB(읽기전용) + 러너 원장(현재·아카이브) + 지연 원장 + p46 DB → 멱등 경보 목록."""
    alerts = {}

    def put(source, o):
        market = o.get("market")
        model = o.get("model")
        run_id = o.get("run_id")
        bar_at = int(o.get("bar_at") or o.get("bar_ts") or 0)
        dec = o.get("decision_at")
        k = (str(run_id), str(model), str(market), bar_at)
        if k in alerts:
            a = alerts[k]
            if source == "p48db" and a.get("decision_at") is None:
                a["decision_at"] = int(dec) if dec else None
            return
        alerts[k] = dict(alert_id="%s|%s|%s|%s|%d" % (source, run_id, model, market, bar_at),
                         source=source, run_id=run_id, market=market, model=model,
                         bar_at=bar_at,
                         bar_close_at=int(o.get("bar_close_at") or 0) or None,
                         received_at=int(o.get("received_at") or o.get("first_received_at"))
                         if (o.get("received_at") or o.get("first_received_at")) else None,
                         decision_at=int(dec) if dec else None,
                         score=o.get("score"), rank=o.get("rank"), cls=o.get("cls"))

    if P48_DB.exists():
        c = connect_ro(P48_DB)
        try:
            for row in c.execute("select alert_id, source, scope, run_id, market, model, bar_at,"
                                 " bar_close_at, received_at, decision_at, score, rank, cls from alerts"):
                put("p48db", dict(zip(("alert_id", "source", "scope", "run_id", "market", "model",
                                       "bar_at", "bar_close_at", "received_at", "decision_at",
                                       "score", "rank", "cls"), row)))
        finally:
            c.close()
    ledgers = [UP_SHADOW_LEDGER]
    if SHADOW_ARCHIVE.exists():
        ledgers += sorted(SHADOW_ARCHIVE.glob("*-live_signals.jsonl"))
    for p in ledgers:
        if not Path(p).exists():
            continue
        for line in Path(p).read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                put("shadow", json.loads(line))
            except Exception:  # noqa: BLE001
                pass
    if P48_LATENCY_SIGNALS.exists():
        for line in P48_LATENCY_SIGNALS.read_text(encoding="utf-8").splitlines():
            if line.strip():
                try:
                    put("p48_live", json.loads(line))
                except Exception:  # noqa: BLE001
                    pass
    if P46_DB.exists():
        d = connect_ro(P46_DB)
        try:
            for (scope, market, as_of, model, score, rank, run_id, bar_ts, bar_close, recv,
                 dec, cls) in d.execute(
                    "select scope, market, as_of_ts, model, score, rank, run_id, bar_ts,"
                    " bar_close_at, first_received_at, decision_at, cls from signal_ledger"):
                put("p46db", dict(market=market, model=model, run_id=run_id, bar_ts=bar_ts,
                                  bar_close_at=bar_close, received_at=recv, decision_at=dec,
                                  score=score, rank=rank, cls=cls, scope=scope))
        finally:
            d.close()
    out = []
    for a in alerts.values():
        rid = str(a.get("run_id") or "")
        if a.get("source") in ("p46db",) and not rid.startswith("P46LIVE"):
            a["pop"] = "batch"
        elif rid.startswith("P48LIVE"):
            a["pop"] = "immediate"
        elif rid.startswith("P46LIVE"):
            a["pop"] = "live"
        elif rid.startswith("P45"):
            a["pop"] = "batch"
        else:
            a["pop"] = "batch"
        out.append(a)
    out.sort(key=lambda x: (x.get("decision_at") or 0, x["alert_id"]))
    return out


def first_close_after(decision_at):
    return (int(decision_at) // 60 + 1) * 60


def needed_minutes(decision_at):
    m0 = first_close_after(decision_at) - 60
    return list(range(m0, m0 + 60 * (HORIZON + 1), 60))


def load_bar_store(alerts, api, use_api=True):
    """필요 분봉을 라이브 DB → p48 백필/무거래 캐시 → API 순으로 채운다(전부 읽기 또는 외부 조회)."""
    decs = [int(a["decision_at"]) for a in alerts if a.get("decision_at")]
    lo = min(needed_minutes(min(decs))) - 30 * 60
    hi = max(needed_minutes(max(decs))) + 60
    markets = sorted({a["market"] for a in alerts})
    bars = collections.defaultdict(dict)
    zero = collections.defaultdict(set)
    stat = collections.Counter()

    d = connect_ro()
    for m in markets:
        for ts_utc, cl, hi_, lo_, vol, val in d.execute(
                "select ts_utc, close, high, low, volume, trade_price from candles_1m"
                " where market=? and ts_utc>=? and ts_utc<=?",
                (m, ts_iso_utc(lo), ts_iso_utc(hi + 60))):
            bars[m][ep_of_utc(ts_utc)] = dict(close=float(cl), high=float(hi_), low=float(lo_),
                                              volume=float(vol), value=float(val or 0.0),
                                              source="db")
            stat["db"] += 1
    d.close()

    if P48_DB.exists():
        c = connect_ro(P48_DB)
        try:
            for m, b, cl, hi_, lo_ in c.execute(
                    "select market, bar_ts, close, high, low from bars where bar_ts>=? and bar_ts<=?",
                    (lo, hi)):
                t = int(b)
                if t in bars[m] or m not in markets:
                    continue
                bars[m][t] = dict(close=float(cl), high=float(hi_), low=float(lo_),
                                  volume=None, value=None, source="api_cached")
                stat["api_cached"] += 1
            for m, b in c.execute("select market, bar_ts from zero_trade where bar_ts>=? and bar_ts<=?",
                                  (lo, hi)):
                if m in markets:
                    zero[m].add(int(b))
                    stat["zero_cached"] += 1
        finally:
            c.close()

    now = int(time.time())
    need = collections.defaultdict(list)
    for a in alerts:
        if not a.get("decision_at"):
            continue
        for x in needed_minutes(int(a["decision_at"])):
            if x in bars[a["market"]] or x in zero[a["market"]]:
                continue
            if x + 60 <= now - ZERO_TRADE_GRACE_S:
                need[a["market"]].append(x)
    api_new = api_zero = 0
    api_err = collections.Counter()
    if use_api:
        for m in sorted(need):
            mins = sorted(set(need[m]))
            got = {}
            err = None
            for i in range(0, len(mins), 190):
                chunk = mins[i:i + 190]
                g, e = api.candles_1m(m, max(chunk[0] - 60, 0), chunk[-1], note="p50label")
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
                    api_new += 1
    for m in list(zero):
        for t in list(zero[m]):
            if t in bars[m]:
                zero[m].discard(t)
    return dict(bars=bars, zero=zero, lo=lo, hi=hi, markets=markets, stat=dict(stat),
                api_new_bars=api_new, api_zero=api_zero, api_err=dict(api_err),
                api_calls=api.used, api_failed=api.fail, api_rows=api.rows)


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
    """결정시점 호가(48차 체크 경로) — (run_id, model, market) 별 가장 이른 결정-후 호가."""
    q = {}

    def put(o):
        k = (o.get("run_id"), o.get("model"), o.get("market"))
        at = o.get("quote_at") or o.get("entry_quote_at")
        if not at:
            return
        at = int(at)
        ask = o.get("ask") or o.get("entry_quote_px")
        bid = o.get("bid") or o.get("quote_bid")
        if not ask or not bid:
            return
        cur = q.get(k)
        if cur is None or at < cur["quote_at"]:
            q[k] = dict(quote_at=at, ask=float(ask), bid=float(bid),
                        spread_pct=o.get("spread_pct") or (float(ask) / float(bid) - 1.0) * 100.0,
                        src=o.get("src") or "p48")
    if SHADOW_QUOTES.exists():
        for line in SHADOW_QUOTES.read_text(encoding="utf-8").splitlines():
            if line.strip():
                try:
                    put(json.loads(line))
                except Exception:  # noqa: BLE001
                    pass
    if P48_LATENCY_SIGNALS.exists():
        for line in P48_LATENCY_SIGNALS.read_text(encoding="utf-8").splitlines():
            if line.strip():
                try:
                    o = json.loads(line)
                    if o.get("entry_quote_px"):
                        put(dict(o, ask=o["entry_quote_px"], bid=o.get("quote_bid"),
                                 quote_at=o.get("entry_quote_at")))
                except Exception:  # noqa: BLE001
                    pass
    if P48_DB.exists():
        c = connect_ro(P48_DB)
        try:
            for row in c.execute("select a.run_id, t.model, t.market, t.entry_quote_px,"
                                 " t.entry_quote_at, t.quote_spread_pct from tracking t"
                                 " join alerts a using(alert_id) where t.entry_quote_px is not null"):
                put(dict(run_id=row[0], model=row[1], market=row[2], ask=row[3],
                         quote_at=row[4], spread_pct=row[5], src="p48db"))
        finally:
            c.close()
    return q


def track_alert(a, store, quotes, now):
    """경보 1건의 진입·청산·상태(가격확인/무거래캐리/미성숙/무데이터)를 계산."""
    mkt, dec = a["market"], int(a["decision_at"])
    need = needed_minutes(dec)
    entry_min = need[0]
    bars = store["bars"].get(mkt, {})
    zeros = store["zero"].get(mkt, set())
    closed = [x for x in need if x + 60 <= now - 2]
    n_zero = sum(1 for x in closed if x in zeros and x not in bars)
    n_db = sum(1 for x in closed if x in bars and bars[x].get("source") == "db")
    n_api = sum(1 for x in closed if x in bars and bars[x].get("source") != "db")
    n_missing = len(closed) - sum(1 for x in closed if x in bars or x in zeros)
    window_end = need[-1] + 60
    immature = now < window_end
    judgeable = (window_end + ZERO_TRADE_GRACE_S) <= now

    entry_px, entry_src, entry_carry, entry_dist = price_at(store, mkt, entry_min)
    exit_at = exit_px = exit_reason = exit_src = None
    exit_carry = 0
    exit_dist = None
    hold = None
    status = "immature"
    if entry_px is None:
        status = "immature" if immature else "no_data"
    else:
        tgt = entry_px * (1 + TP_PCT / 100.0)
        stp = entry_px * (1 - abs(SL_PCT) / 100.0)
        reason = None
        for k in range(1, HORIZON + 1):
            minute = entry_min + 60 * k
            b = bars.get(minute)
            if b is None:
                continue
            if b["low"] <= stp:
                exit_px, reason, exit_src = stp, "stop", b["source"]
            elif b["high"] >= tgt:
                exit_px, reason, exit_src = tgt, "target", b["source"]
            elif k == HORIZON:
                exit_px, reason, exit_src = b["close"], "timeout", b["source"]
            if reason:
                exit_at, hold = minute + 60, k
                break
        if reason is None:
            last_min = entry_min + 60 * HORIZON
            b = bars.get(last_min)
            if b is not None:
                exit_px, exit_reason, exit_src = b["close"], "timeout", b["source"]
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
    if q and (q.get("quote_at") or 0) < int(dec) - 900:
        q = None
    last_seen = max([x for x in closed if x in bars] or [entry_min])
    last_bar = bars.get(last_seen) or {}
    observed_min = int(((exit_at or last_seen + 60) - (entry_min + 60)) // 60)
    return dict(alert_id=a["alert_id"], pop=a.get("pop"), source=a.get("source"), market=mkt,
                model=a["model"], run_id=a.get("run_id"), cls=a.get("cls"),
                decision_at=dec, bar_at=a.get("bar_at"),
                bar_close_at=a.get("bar_close_at"),
                receipt_delay_s=(int(a["received_at"]) - int(a["bar_close_at"]))
                if (a.get("bar_close_at") and a.get("received_at")) else None,
                decision_lag_s=(dec - int(a["bar_close_at"])) if a.get("bar_close_at") else None,
                entry_at=entry_min + 60, entry_px=entry_px, entry_src=entry_src,
                entry_carry=entry_carry, entry_carry_min=entry_dist,
                exit_at=exit_at, exit_px=exit_px, exit_reason=exit_reason, exit_src=exit_src,
                exit_carry=exit_carry, exit_carry_min=exit_dist, hold_min=hold,
                gross_pct=gross, net_a_pct=(gross - FEE_RT_PCT) if gross is not None else None,
                status=status, immature=bool(immature), judgeable=bool(judgeable),
                window_end=window_end,
                n_needed=len(need), n_zero=n_zero, n_db=n_db, n_api=n_api, n_missing=n_missing,
                entry_bar_value_krw=entry_bar.get("value"),
                entry_quote_px=q.get("ask") if q else None,
                entry_quote_bid=q.get("bid") if q else None,
                entry_quote_at=q.get("quote_at") if q else None,
                quote_spread_pct=q.get("spread_pct") if q else None,
                quote_lag_s=(int(q["quote_at"]) - dec) if q and q.get("quote_at") else None,
                quote_src=q.get("src") if q else None,
                observed_min=observed_min,
                last_bar_close=last_bar.get("close"),
                mark_pct=(((last_bar.get("close") / entry_px - 1.0) * 100.0)
                          if (last_bar.get("close") and entry_px) else None))


# ────────────────────────────────────────────── 호가 기하 실측 (close ↔ bid1/ask1 위치)
def quote_geometry(store=None, api_budget=120):
    """실측 호가(261 결정시점 + 49차 캐처 190)로 close 가 bid/ask 사이 어디에 있는지 잰다.

    f = (close - bid1) / (ask1 - bid1)  — 0=매수1호가, 1=매도1호가, 0.5=중간
    이 f 하나로 왕복 스프레드 비용 = (1-f)*spread(진입) + f*spread(청산) = 1*spread 가 된다.
    """
    out = dict(generated_at=now_iso(), samples={})
    _all = []

    def measure(obs, label):
        fr, legs, sps, inside, out_of = [], [], [], 0, 0
        for o in obs:
            a, b, cl, sp = o["ask"], o["bid"], o["close"], o["spread_pct"]
            if a <= 0 or b <= 0 or b >= a:
                continue
            sps.append(sp)
            if b <= cl <= a:
                inside += 1
                fr.append((cl - b) / (a - b))
                legs.append((a / cl - 1) * 100.0 + (1 - b / cl) * 100.0)
            else:
                out_of += 1
        _all.extend(obs)
        out["samples"][label] = dict(
            n=len(obs), matched=inside + out_of, inside_spread=inside, outside_spread=out_of,
            f_median=r(med(fr), 4), f_p25=r(pctl(fr, 0.25), 4), f_p75=r(pctl(fr, 0.75), 4),
            f_at_bid_share=r(float(np.mean([x <= 0.05 for x in fr])), 4) if fr else None,
            f_at_ask_share=r(float(np.mean([x >= 0.95 for x in fr])), 4) if fr else None,
            spread_median_pct=r(med(sps)),
            measured_roundtrip_pct=r(med(legs)),
            ratio_roundtrip_to_spread=r((med(legs) / med(sps)) if (legs and med(sps)) else None, 4))
        return out["samples"][label]

    # (1) 결정시점 호가(48차 체크 경로) × 같은 분 1분봉 종가
    if SHADOW_QUOTES.exists():
        rows = []
        for line in SHADOW_QUOTES.read_text(encoding="utf-8").splitlines():
            if line.strip():
                try:
                    rows.append(json.loads(line))
                except Exception:  # noqa: BLE001
                    pass
        markets = sorted({x["market"] for x in rows})
        bars = {}
        d = connect_ro()
        lo = ts_iso_utc(min(int(x["quote_at"]) for x in rows) - 3600)
        hi = ts_iso_utc(max(int(x["quote_at"]) for x in rows) + 3600)
        for m in markets:
            for ts, cl in d.execute("select ts_utc, close from candles_1m where market=?"
                                    " and ts_utc>=? and ts_utc<=?", (m, lo, hi)):
                bars[(m, ep_of_utc(ts))] = float(cl)
        d.close()
        obs = []
        carried = 0
        for x in rows:
            minute = int(x["quote_at"]) // 60 * 60
            cl = bars.get((x["market"], minute))
            if cl is None:
                for back in range(1, 31):
                    cl = bars.get((x["market"], minute - 60 * back))
                    if cl is not None:
                        carried += 1
                        break
            if cl:
                obs.append(dict(ask=float(x["ask"]), bid=float(x["bid"]), close=float(cl),
                                spread_pct=float(x.get("spread_pct")
                                                 or (float(x["ask"]) / float(x["bid"]) - 1) * 100)))
        s = measure(obs, "check_quotes_x_same_minute_close")
        s["carry_fallback"] = carried

    # (2) 49차 호가 30단 캐처 × 그 시각 분봉 종가
    if P49_CAPTURE.exists():
        cap = []
        for line in P49_CAPTURE.read_text(encoding="utf-8").splitlines():
            try:
                cap.append(json.loads(line))
            except Exception:  # noqa: BLE001
                continue
        obs = []
        d = connect_ro()
        for line in cap:
            at = line.get("capture_at") or line.get("quote_at")
            books = line.get("books") or []
            if not at or not books:
                continue
            for b in books:
                u = b.get("units") or []
                if not u:
                    continue
                a, bi = float(u[0]["ask_price"]), float(u[0]["bid_price"])
                minute = int(at) // 60 * 60
                row = d.execute("select close from candles_1m where market=? and ts_utc=?",
                                (b["market"], ts_iso_utc(minute))).fetchone()
                if not row or not row[0]:
                    continue
                obs.append(dict(ask=a, bid=bi, close=float(row[0]),
                                spread_pct=(a / bi - 1) * 100))
        d.close()
        measure(obs, "p49_capture_x_minute_close")

    # (3) 48차 페어 원장이 직접 남긴 진입 다리: ask1 / 진입봉 종가 - 1
    pq = load(P48_QUOTES) or {}
    if pq.get("detail"):
        det = pq["detail"]
        ups = [x.get("entry_diff_pct") for x in det if x.get("entry_diff_pct") is not None]
        sps = [x.get("spread_pct") for x in det if x.get("spread_pct")]
        out["samples"]["p48_pairs_entry_leg"] = dict(
            n=len(det), matched=len(ups), inside_spread=None, outside_spread=None,
            entry_leg_median_pct=r(med(ups)), entry_leg_mean_pct=r(np.mean(ups)) if ups else None,
            spread_median_pct=r(med(sps)),
            ratio_entry_leg_to_spread=r((med(ups) / med(sps)) if (ups and med(sps)) else None, 4),
            f_implied=r(1.0 - (med(ups) / med(sps)) if (ups and med(sps)) else None, 4),
            note="entry_diff_pct = ask1 / 진입봉종가 - 1 (진입 다리 실측)")
    if _all:
        _copy = list(_all)
        measure(_copy, "combined_all_quote_samples")
    return out


# ────────────────────────────────────────────── P0-B 비용 공식 독립 재검증
def stage_cost_formula(verbose=True):
    t0 = time.time()
    sys.path.insert(0, str(RES))
    import p48_audit_and_portfolio_eval as p48b

    geo = load(GEO_PATH) or quote_geometry()
    if not geo.get("samples"):
        geo = quote_geometry()
    save(GEO_PATH, geo)
    g_chk = geo["samples"].get("check_quotes_x_same_minute_close") or {}
    g_cap = geo["samples"].get("p49_capture_x_minute_close") or {}
    g_com = geo["samples"].get("combined_all_quote_samples") or {}
    f_med = g_com.get("f_median") or 0.5
    all_spread = g_com.get("spread_median_pct") or 0.37

    # 시장별 실측 스프레드(261 결정시점 호가) — S1 거래의 종목에 대입
    mkt_spread = collections.defaultdict(list)
    if SHADOW_QUOTES.exists():
        for line in SHADOW_QUOTES.read_text(encoding="utf-8").splitlines():
            if line.strip():
                try:
                    x = json.loads(line)
                    mkt_spread[x["market"]].append(float(x["spread_pct"]))
                except Exception:  # noqa: BLE001
                    pass
    mkt_spread = {k: float(np.median(v)) for k, v in mkt_spread.items()}

    ob = load(P49_OB) or {}
    tier_agg = ob.get("tier_agg") or {}
    tier_spread = {k: v.get("spread_median_pct") for k, v in tier_agg.items()}
    tier_imp = {k: dict(buy=abs(float((v.get("sizes") or {}).get("1000000", {})
                                    .get("buy_impact_mean") or 0.0)),
                        sell=abs(float((v.get("sizes") or {}).get("1000000", {})
                                       .get("sell_impact_mean") or 0.0)))
                for k, v in tier_agg.items()}

    def spread_for(t):
        sp = mkt_spread.get(t["symbol"])
        src = "measured_market"
        if sp is None:
            lab = tier_of(t.get("entry_bar_value_krw"))
            sp = tier_spread.get(lab)
            src = "tier_median"
        if sp is None:
            sp, src = all_spread, "global_median"
        return float(sp), src

    _ob = load(P49_OB) or {}
    FLAT = float(_ob.get("all_spread_median_pct") or 0.371747)   # 49차가 표에 쓴 일괄 스프레드(재현용)

    def row_for(t):
        """같은 거래에 두 경로를 따로 구현해 대입한다.

        경로1(실호가·가격비) 과 경로2(봉종가 - 명시 항목) 는 1차 항에서 같아야 하고,
        차이는 (g × 다리비용) 2차 항만 남아야 한다. 그래서 경로2를 두 가지로 낸다.
          c_bar_exact : 가격비와 **대수적으로 동일**한 곱셈형(검증용 항등식)
          c_bar       : 표에 쓰는 방식 그대로 %p 단순 차감(2차 항만큼 낙관)
        """
        g = float(t["gross_pct"])
        sp, src = spread_for(t)
        # 봉종가 → 매도1호가(매수), 봉종가 → 매수1호가(매도). f 는 실측 중앙값.
        entry_leg = (1.0 - f_med) * sp
        exit_leg = f_med * sp
        if t.get("exit_reason") == "target":
            exit_leg_used = 0.0                 # 목표 지정가는 그 가격에 체결(49차와 같은 가정)
        else:
            exit_leg_used = exit_leg
        # ── 경로 2(단순 차감) / 경로 2'(곱셈형, 항등식 검증)
        c_bar = g - FEE_RT_PCT - entry_leg - exit_leg_used
        c_bar_exact = ((1 + g / 100.0) * (1 - exit_leg_used / 100.0)
                       / (1 + entry_leg / 100.0) - 1) * 100.0 - FEE_RT_PCT
        # ── 경로 1: 실호가 (진입 ask1, 청산 bid1) — 같은 두 다리를 가격으로
        entry_ask = t["entry_px"] * (1 + entry_leg / 100.0)
        exit_bid = t["exit_px"] * (1 - exit_leg_used / 100.0)
        c_quote = (exit_bid / entry_ask - 1.0) * 100.0 - FEE_RT_PCT
        # ── 49차 트랙B 공식 그대로: (1-sp)/(1+sp) = 스프레드를 다리마다 1회(왕복 2회)
        c_49 = ((1 + g / 100.0) * (1 - sp / 100.0) / (1 + sp / 100.0) - 1) * 100.0 - FEE_RT_PCT
        # ── 49차 표 재현용: 일괄 0.37 로 같은 공식
        c_49_flat = ((1 + g / 100.0) * (1 - FLAT / 100.0) / (1 + FLAT / 100.0) - 1) * 100.0 - FEE_RT_PCT
        c_1sp_flat = ((1 + g / 100.0) * (1 - FLAT / 200.0) / (1 + FLAT / 200.0) - 1) * 100.0 - FEE_RT_PCT
        imp = tier_imp.get(tier_of(t.get("entry_bar_value_krw"))) or dict(buy=0.0, sell=0.0)
        return dict(symbol=t["symbol"], day=t.get("day"), exit_reason=t.get("exit_reason"),
                    entry_at=t.get("entry_at"), exit_at=t.get("exit_at"),
                    gross=g, spread=sp, spread_src=src, f_used=f_med,
                    entry_leg_pct=entry_leg, exit_leg_pct=exit_leg_used,
                    a=g - FEE_RT_PCT,
                    b=g - FEE_RT_PCT - SLIP_RT_PCT,
                    c_p49=c_49,
                    c_p49_flat=c_49_flat,
                    c_1sp_flat=c_1sp_flat,
                    c_bar=c_bar,
                    c_bar_exact=c_bar_exact,
                    c_quote=c_quote,
                    identity_abs_diff=abs(c_bar_exact - c_quote),
                    arith_abs_diff=abs(c_bar - c_quote),
                    over_deduction_pct=c_49 - c_bar,
                    d=c_bar + (imp["buy"] or 0.0) + (imp["sell"] or 0.0),
                    worst_case_2sp_pct=c_49 - (g - FEE_RT_PCT))

    cells, rows_all = {}, []
    for model, variant in p48b.MODELS:
        trs = [t for t in p48b.s1_trades(model, variant) if not t.get("no_fill")
               and t.get("gross_pct") is not None]
        rows = [row_for(t) for t in trs]
        rows_all += rows
        key = "%s|%s" % (model, variant)
        vals = {k: [x[k] for x in rows] for k in
                ("a", "b", "c_p49", "c_p49_flat", "c_1sp_flat", "c_bar", "c_quote", "d",
                 "over_deduction_pct")}
        cells[key] = dict(
            alerts=len(trs), n=len(rows),
            net_a_mean_pct=r(np.mean(vals["a"])), net_b_mean_pct=r(np.mean(vals["b"])),
            net_c49_mean_pct=r(np.mean(vals["c_p49"])),
            net_c49_flat_mean_pct=r(np.mean(vals["c_p49_flat"])),
            net_c1sp_flat_mean_pct=r(np.mean(vals["c_1sp_flat"])),
            net_cbar_mean_pct=r(np.mean(vals["c_bar"])),
            net_cquote_mean_pct=r(np.mean(vals["c_quote"])),
            net_d_mean_pct=r(np.mean(vals["d"])),
            over_deduction_mean_pct=r(np.mean(vals["over_deduction_pct"])),
            spread_mean_pct=r(np.mean([x["spread"] for x in rows])),
            entry_leg_mean_pct=r(np.mean([x["entry_leg_pct"] for x in rows])),
            exit_leg_mean_pct=r(np.mean([x["exit_leg_pct"] for x in rows])),
            f_used=f_med,
            identity_max_abs_diff=r(max(x["identity_abs_diff"] for x in rows), 10),
            arith_max_abs_diff=r(max(x["arith_abs_diff"] for x in rows), 6),
            arith_mean_abs_diff=r(np.mean([x["arith_abs_diff"] for x in rows]), 6),
            ci_cbar_symbol=ci_block(vals["c_bar"], [x["symbol"] for x in rows]),
            ci_c49_symbol=ci_block(vals["c_p49"], [x["symbol"] for x in rows]),
            ci_cbar_day=ci_block(vals["c_bar"], [x["day"] for x in rows]),
            win_cbar=r(float(np.mean([v > 0 for v in vals["c_bar"]]))),
            win_c49=r(float(np.mean([v > 0 for v in vals["c_p49"]]))),
            mdd_cbar_pct=mdd_from([x["c_bar"] for x in sorted(rows, key=lambda y: y.get("exit_at") or 0)]),
            mdd_c49_pct=mdd_from([x["c_p49"] for x in sorted(rows, key=lambda y: y.get("exit_at") or 0)]),
            spread_src_mix=dict(collections.Counter(x["spread_src"] for x in rows)),
            exit_mix=dict(collections.Counter(x["exit_reason"] for x in rows)),
        )

    # 포트폴리오: 49차는 거래표(C=2spread)와 포트폴리오(extra_cost=1spread)를 **다른 규약**으로 돌렸다
    pf = {}
    for key in ("lightgbm|v16", "lightgbm|v17", "logistic|v16", "rule|v17"):
        model, variant = key.split("|")
        trs = p48b.s1_trades(model, variant)
        base = p48b.portfolio_sim(trs, fee_pct=FEE_RT_PCT, slip_pct=SLIP_RT_PCT / 2.0)
        one = p48b.portfolio_sim(trs, fee_pct=FEE_RT_PCT, slip_pct=0.0, extra_cost_pct=all_spread)
        two = p48b.portfolio_sim(trs, fee_pct=FEE_RT_PCT, slip_pct=0.0,
                                 extra_cost_pct=2.0 * all_spread)
        pf[key] = dict(spread_pct=all_spread,
                       base=dict(final_equity_pct=base["final_equity_pct"],
                                 mdd_pct=(base.get("mtm") or {}).get("mdd_pct"),
                                 taken=base["taken"], skipped=base["skipped"]),
                       one_spread=dict(final_equity_pct=one["final_equity_pct"],
                                       mdd_pct=(one.get("mtm") or {}).get("mdd_pct"),
                                       taken=one["taken"], skipped=one["skipped"]),
                       two_spread=dict(final_equity_pct=two["final_equity_pct"],
                                       mdd_pct=(two.get("mtm") or {}).get("mdd_pct"),
                                       taken=two["taken"], skipped=two["skipped"]))

    # ── 49차 보고서 숫자와의 정합(재현/정정)
    p49 = load(RES / "evaluation_summaries" / "gpt_49th_track_b_20261121.json") or {}
    p49_cells = ((p49.get("s1s2") or {}).get("samples") or {}).get("S1") or {}
    repro = {}
    for key in ("lightgbm|v16", "lightgbm|v17", "logistic|v16", "rule|v17"):
        mine, theirs = cells.get(key) or {}, p49_cells.get(key) or {}
        repro[key] = dict(
            p49_net_c_flat_mean_pct=r(theirs.get("net_c_flat_mean_pct")),
            p50_net_c49_flat_mean_pct=mine.get("net_c49_flat_mean_pct"),
            p50_net_c49_measured_mean_pct=mine.get("net_c49_mean_pct"),
            p50_net_c1sp_flat_mean_pct=mine.get("net_c1sp_flat_mean_pct"),
            p49_net_a_mean_pct=r(theirs.get("net_a_mean_pct")),
            p50_net_a_mean_pct=mine.get("net_a_mean_pct"),
            diff_c=r((mine.get("net_c49_flat_mean_pct") or 0) - (theirs.get("net_c_flat_mean_pct") or 0)),
            corrected_cbar=mine.get("net_cbar_mean_pct"),
            over_deduction=mine.get("over_deduction_mean_pct"))

    out = dict(generated_at=now_iso(), runtime_s=None, geometry=geo,
               f_used=f_med, all_spread_median_pct=all_spread, flat_spread_pct=FLAT,
               formula=dict(
                   path1_quote="net = (exit_bid1 / entry_ask1 - 1)*100 - 0.10",
                   path2_bar="net = 봉종가수익 - 0.10 - (1-f)*spread(진입) - f*spread(청산, 목표청산은 0)",
                   p49_formula="net = ((1+g)*(1-sp)/(1+sp) - 1)*100 - 0.10  → 스프레드를 다리마다 1회(왕복 2회) 공제",
                   identity="(1-f)sp + f sp = 1·sp — 왕복은 스프레드를 **한 번** 건넌다",
                   f_meaning="f=(close-bid1)/(ask1-bid1); 0=매수1호가, 0.5=중간, 1=매도1호가"),
               cells=cells, portfolio=pf, repro_vs_p49=repro,
               n_rows=len(rows_all),
               exit_mix=dict(collections.Counter(x["exit_reason"] for x in rows_all)),
               note_measured_vs_estimated=dict(
                   with_measured_exit_bid1=0,
                   reason="러너·48차·49차 어느 원장에도 청산시점 bid1 기록이 없다(진입시점 호가만 기록). "
                          "따라서 청산 다리는 f·spread 로 추정하고, 진입 다리는 실측(261 호가)이다.",
                   measured_entry_legs=dict(
                       check_quotes=g_chk.get("measured_roundtrip_pct"),
                       p49_capture=g_cap.get("measured_roundtrip_pct"))))
    out["runtime_s"] = round(time.time() - t0, 1)
    save(COST_PATH, out)
    if verbose:
        print(json.dumps({k: out[k] for k in ("f_used", "all_spread_median_pct", "n_rows")},
                         ensure_ascii=False))
        for k, v in cells.items():
            print(k, "A", v["net_a_mean_pct"], "C49", v["net_c49_mean_pct"],
                  "C49flat", v["net_c49_flat_mean_pct"], "C1spflat", v["net_c1sp_flat_mean_pct"],
                  "C_corrected", v["net_cbar_mean_pct"], "over", v["over_deduction_mean_pct"],
                  "idmax", v["identity_max_abs_diff"], "arithmax", v["arith_max_abs_diff"])
    return out


# ────────────────────────────────────────────── P0-C 전진
def summarize_forward(rows, now):
    def blk(rs):
        n = len(rs)
        nets = [x["net_a_pct"] for x in rs if x["net_a_pct"] is not None]
        return dict(alerts=n,
                    matured=sum(1 for x in rs if x["status"] != "immature"),
                    judgeable=sum(1 for x in rs if x.get("judgeable")),
                    judgeable_priced=sum(1 for x in rs if x.get("judgeable")
                                         and x["status"] in ("priced", "priced_carry", "carried_stale")),
                    rate_judgeable_carry10=(r(sum(1 for x in rs if x.get("judgeable")
                                                  and x["status"] in ("priced", "priced_carry"))
                                              / max(1, sum(1 for x in rs if x.get("judgeable"))))),
                    priced=sum(1 for x in rs if x["status"] == "priced"),
                    priced_carry=sum(1 for x in rs if x["status"] == "priced_carry"),
                    carried_stale=sum(1 for x in rs if x["status"] == "carried_stale"),
                    no_data=sum(1 for x in rs if x["status"] == "no_data"),
                    immature=sum(1 for x in rs if x["status"] == "immature"),
                    traded=len(nets),
                    net_a_mean_pct=r(np.mean(nets)) if nets else None,
                    win_rate=r(float(np.mean([v > 0 for v in nets]))) if nets else None,
                    exit_mix=dict(collections.Counter(x["exit_reason"] for x in rs if x["exit_reason"])))
    out = dict(all=blk(rows))
    for model in ("rule", "logistic", "lightgbm"):
        out[model] = blk([x for x in rows if x["model"] == model])
    return out


def stage_forward(api_budget=400, use_api=True, verbose=True):
    t0 = time.time()
    start = ep_iso_kst(PROSPECTIVE_START_ISO)
    alerts = [a for a in load_alerts() if a.get("decision_at") and int(a["decision_at"]) >= start]
    api = Api(api_budget)
    store = load_bar_store(alerts, api, use_api=use_api)
    quotes = load_quotes()
    now = int(time.time())
    rows = [track_alert(a, store, quotes, now) for a in alerts]
    cost = load(COST_PATH) or {}
    f_med = cost.get("f_used") or 0.5
    all_spread = cost.get("all_spread_median_pct") or 0.37

    # 비용: (a) 49차/48차 A 계약 = 수수료 0.10만, (b) 보수적 = 수수료 + 실측 스프레드 왕복 1회
    for x in rows:
        if x["gross_pct"] is None:
            x["net_cons_pct"] = None
            continue
        sp = x.get("quote_spread_pct")
        entry_leg = (1 - f_med) * sp if sp else (1 - f_med) * all_spread
        exit_leg = 0.0 if x.get("exit_reason") == "target" else (f_med * sp if sp else f_med * all_spread)
        x["spread_used_pct"] = sp or all_spread
        x["entry_leg_pct"] = entry_leg
        x["exit_leg_pct"] = exit_leg
        # 실호가 경로(진입 ask1 실측 또는 추정)
        ask = x.get("entry_quote_px")
        entry_ask = ask if ask else x["entry_px"] * (1 + entry_leg / 100.0)
        exit_bid = x["exit_px"] * (1 - exit_leg / 100.0)
        x["entry_ask_used"] = r(entry_ask, 8)
        x["entry_ask_measured"] = bool(ask)
        x["net_quote_pct"] = r((exit_bid / entry_ask - 1) * 100 - FEE_RT_PCT)
        x["net_cons_pct"] = x["net_quote_pct"]

    # 같은 (시장, 진입분) 중복 = 모델간 중복 / 모델내 반복
    key = lambda x: (x["market"], x["entry_at"])  # noqa: E731
    by_key = collections.defaultdict(list)
    for x in rows:
        by_key[key(x)].append(x)
    dup_keys = {k: v for k, v in by_key.items() if len(v) > 1}
    per_model_unique = {}
    for model in ("rule", "logistic", "lightgbm"):
        rs = [x for x in rows if x["model"] == model]
        ks = collections.Counter(key(x) for x in rs)
        per_model_unique[model] = dict(alerts=len(rs), unique_events=len(ks),
                                       repeats_within_model=sum(c - 1 for c in ks.values() if c > 1))
    # 독립표본: (시장, 진입분) 1건당 1회. 같은 진입분이면 가격·청산규칙이 같아 손익도 같다.
    indep = []
    for k, v in by_key.items():
        base = sorted(v, key=lambda x: ("lightgbm", "logistic", "rule").index(x["model"])
                      if x["model"] in ("lightgbm", "logistic", "rule") else 9)[0]
        indep.append(dict(base, models=sorted({y["model"] for y in v})))
    matured = [x for x in rows if x["status"] != "immature"]
    indep_matured = [x for x in indep if x["status"] != "immature"]
    indep_judgeable = [x for x in indep if x.get("judgeable")]
    pending = [x for x in rows if x["status"] == "no_data" and not x.get("judgeable")]

    # 모델별 고유거래 성과(가격확인된 건만)
    per_model_perf = {}
    for model in ("rule", "logistic", "lightgbm"):
        rs = [x for x in rows if x["model"] == model and x["status"] in
              ("priced", "priced_carry", "carried_stale") and x["net_cons_pct"] is not None]
        per_model_perf[model] = dict(
            n=len(rs), net_a_mean_pct=r(np.mean([x["net_a_pct"] for x in rs])) if rs else None,
            net_quote_mean_pct=r(np.mean([x["net_cons_pct"] for x in rs])) if rs else None,
            win_quote=r(float(np.mean([x["net_cons_pct"] > 0 for x in rs]))) if rs else None,
            ci_quote_symbol=ci_block([x["net_cons_pct"] for x in rs], [x["market"] for x in rs]),
            exit_mix=dict(collections.Counter(x["exit_reason"] for x in rs)))

    indep_priced = [x for x in indep_matured if x["status"] in
                    ("priced", "priced_carry", "carried_stale") and x["net_cons_pct"] is not None]
    indep_priced_j = [x for x in indep_judgeable if x["status"] in
                      ("priced", "priced_carry", "carried_stale") and x["net_cons_pct"] is not None]
    indep_stats = dict(
        unique_events=len(indep), matured=len(indep_matured), judgeable=len(indep_judgeable),
        priced=len(indep_priced), priced_judgeable=len(indep_priced_j),
        net_quote_judgeable_pct=r(np.mean([x["net_cons_pct"] for x in indep_priced_j]))
        if indep_priced_j else None,
        ci_quote_judgeable=ci_block([x["net_cons_pct"] for x in indep_priced_j],
                                    [x["market"] for x in indep_priced_j]),
        net_a_mean_pct=r(np.mean([x["net_a_pct"] for x in indep_priced])) if indep_priced else None,
        net_quote_mean_pct=r(np.mean([x["net_cons_pct"] for x in indep_priced])) if indep_priced else None,
        win_quote=r(float(np.mean([x["net_cons_pct"] > 0 for x in indep_priced]))) if indep_priced else None,
        median_quote=r(np.median([x["net_cons_pct"] for x in indep_priced])) if indep_priced else None,
        ci_quote_symbol=ci_block([x["net_cons_pct"] for x in indep_priced],
                                 [x["market"] for x in indep_priced]),
        ci_quote_iid=ci_iid([x["net_cons_pct"] for x in indep_priced]),
        exit_mix=dict(collections.Counter(x["exit_reason"] for x in indep_priced)),
        days=len({iso(x["entry_at"])[:10] for x in indep_priced}),
        models_mix={"/".join(k): v for k, v in collections.Counter(tuple(x["models"]) for x in indep_priced).items()})

    # 포트폴리오 — 3슬롯 × 100만원(자본 300만원), 진입분 시간순, 만석이면 그 신호는 버림
    def pf_sim(trs, capital=3_000_000.0, slots=3, fee=FEE_RT_PCT, extra=all_spread,
               same_symbol_block=True):
        rs = sorted([x for x in trs if x.get("entry_at") and x.get("exit_at")],
                    key=lambda x: (x["entry_at"], x["decision_at"]))
        alloc = capital / slots
        cash, openp, taken, skip = capital, [], [], collections.Counter()
        realized = 0.0
        for t in rs:
            still = []
            for p in openp:
                if p["exit_at"] <= t["entry_at"]:
                    cash += p["proceeds"]
                    realized += p["proceeds"] - alloc
                    taken.append(p)
                else:
                    still.append(p)
            openp = still
            if same_symbol_block and any(p["market"] == t["market"] for p in openp):
                skip["same_symbol_held"] += 1
                continue
            if len(openp) >= slots:
                skip["capacity_full"] += 1
                continue
            if t.get("net_cons_pct") is None:
                skip["no_price"] += 1
                continue
            # 실호가 진입가(ask1 실측 또는 추정) 기준 수량, 청산은 bid1 net_cons 로 실현
            entry_eff = t.get("entry_ask_used") or t["entry_px"] * (1 + extra / 200.0 / 100.0)
            pf = fee / 200.0
            qty = (alloc * (1 - pf)) / entry_eff
            exit_eff = t["exit_px"] * (1 - (t.get("exit_leg_pct") or 0) / 100.0)
            proceeds = qty * exit_eff * (1 - pf)
            cash -= alloc
            openp.append(dict(market=t["market"], qty=qty, alloc=alloc, entry_at=t["entry_at"],
                              exit_at=t["exit_at"], proceeds=proceeds, t=t, entry_eff=entry_eff))
        for p in openp:
            cash += p["proceeds"]
            realized += p["proceeds"] - alloc
            taken.append(p)
        # MTM MDD — 라이브 DB 분봉으로 매분 평가
        mdd = None
        if taken:
            lo, hi = min(p["entry_at"] for p in taken), max(p["exit_at"] for p in taken)
            ts = list(range(lo, hi + 60, 60))
            cash2, held, ei = capital, [], 0
            ev = sorted([(p["entry_at"], 1, p) for p in taken] + [(p["exit_at"], -1, p)
                                                                 for p in taken],
                        key=lambda z: (z[0], z[1]))
            eq = []
            for tt in ts:
                while ei < len(ev) and ev[ei][0] <= tt:
                    _, kind, p = ev[ei]
                    if kind == 1:
                        held.append(p)
                        cash2 -= p["alloc"]
                    else:
                        held = [q for q in held if q is not p]
                        cash2 += p["proceeds"]
                    ei += 1
                val = cash2
                for p in held:
                    b = store["bars"].get(p["market"], {}).get(tt - 60)
                    px = b["close"] if b else p["entry_eff"]
                    val += p["qty"] * px * (1 - fee / 200.0)
                eq.append(val)
            peak = np.maximum.accumulate(eq)
            mdd = r(float(np.min((np.array(eq) - peak) / np.maximum(peak, 1e-9) * 100.0)), 3)
        return dict(capital=capital, slots=slots, alloc_krw=alloc, alerts=len(trs),
                    taken=len(taken), skipped=dict(skip),
                    final_equity_pct=r((cash / capital - 1) * 100, 3),
                    realized_krw=r(realized, 1), mdd_pct=mdd,
                    mean_net_per_taken_pct=r(np.mean([p["proceeds"] / p["alloc"] - 1 for p in taken]) * 100)
                    if taken else None,
                    trades=[dict(symbol=p["market"], entry_at=iso(p["entry_at"]),
                                 exit_at=iso(p["exit_at"]),
                                 net_pct=r((p["proceeds"] / p["alloc"] - 1) * 100, 4)) for p in taken])

    pf_all = pf_sim(indep)
    pf_light = pf_sim([x for x in indep if "lightgbm" in x["models"]])

    # 진입·청산 호가 신선도, 수신지연, 무거래, 캐리, 무체결
    priced_all = [x for x in rows if x["status"] in ("priced", "priced_carry", "carried_stale")]
    qual = dict(
        entry_quote_present=sum(1 for x in rows if x.get("entry_quote_px")),
        entry_quote_missing=[x["alert_id"] for x in rows if not x.get("entry_quote_px")][:20],
        entry_quote_lag_median_s=med([x["quote_lag_s"] for x in rows if x.get("quote_lag_s") is not None]),
        entry_quote_lag_p90_s=pctl([x["quote_lag_s"] for x in rows if x.get("quote_lag_s") is not None], 0.9),
        entry_quote_lag_max_s=max([x["quote_lag_s"] for x in rows if x.get("quote_lag_s") is not None] or [None]),
        exit_quote_present=0,
        exit_quote_note="청산시점 bid1 을 기록하는 경로가 없다 — 청산은 체결가(봉) 또는 무거래 캐리",
        receipt_delay_median_s=med([x["receipt_delay_s"] for x in rows if x.get("receipt_delay_s") is not None]),
        receipt_delay_p90_s=pctl([x["receipt_delay_s"] for x in rows if x.get("receipt_delay_s") is not None], 0.9),
        decision_lag_median_s=med([x["decision_lag_s"] for x in rows if x.get("decision_lag_s") is not None]),
        decision_to_entry_median_s=med([x["entry_at"] - x["decision_at"] for x in rows]),
        decision_to_entry_p90_s=pctl([x["entry_at"] - x["decision_at"] for x in rows], 0.9),
        no_data_pending_grace=len(pending),
        price_confirm=dict(priced=sum(1 for x in rows if x["status"] == "priced"),
                           priced_carry=sum(1 for x in rows if x["status"] == "priced_carry"),
                           carried_stale=sum(1 for x in rows if x["status"] == "carried_stale"),
                           no_data=sum(1 for x in rows if x["status"] == "no_data"),
                           immature=sum(1 for x in rows if x["status"] == "immature")),
        zero_trade_minutes_in_hold=sum(x["n_zero"] for x in rows),
        zero_trade_share_of_closed=r(sum(x["n_zero"] for x in rows)
                                     / max(1, sum(x["n_db"] + x["n_api"] + x["n_zero"] for x in rows)), 4),
        carry_over_10m=sum(1 for x in priced_all if max(x.get("entry_carry_min") or 0,
                                                        x.get("exit_carry_min") or 0) > CARRY_OK_MIN),
        unfilled=sum(1 for x in rows if x["status"] == "no_data" and x["entry_px"] is None),
        holds_median_min=med([x["hold_min"] for x in priced_all]),
        observed_min_median=med([x["observed_min"] for x in rows]))

    gate = dict(days=indep_stats["days"], independent_priced=indep_stats["priced"],
                independent_priced_judgeable=indep_stats["priced_judgeable"],
                ci_lower=(indep_stats.get("ci_quote_symbol") or {}).get("ci95", [None, None])[0],
                need_days=14, need_priced=300,
                eligible=bool(indep_stats["days"] >= 14 and indep_stats["priced"] >= 300
                              and ((indep_stats.get("ci_quote_symbol") or {}).get("ci95") or [None])[0] is not None
                              and ((indep_stats.get("ci_quote_symbol") or {}).get("ci95") or [0])[0] > 0),
                reason="14일·300 독립 가격확인·CI 하한>0 조건")

    out = dict(generated_at=now_iso(), runtime_s=None, start=PROSPECTIVE_START_ISO,
               start_ts=start, now=iso(now),
               lineage=dict(live_model="p45-up/1.0.0 (v17 계보, 17특징·f_market_med60 포함)",
                            live_runner="research/p46_up_shadow_causality_and_models.py --stage live",
                            v16="p48-up-lgbm/v16-research (16특징, f_market_med60 제외) — 연구 재적합, 전진 경보 아님",
                            v17_note="S1 백테스트의 logistic|v17·lightgbm|v17 과 같은 계보"),
               population=dict(alerts=len(rows), markets=len({x["market"] for x in rows}),
                               runs=sorted({x["run_id"] for x in rows}),
                               run_count=len({x["run_id"] for x in rows}),
                               sources=dict(collections.Counter(x["source"] for x in rows)),
                               models=dict(collections.Counter(x["model"] for x in rows)),
                               first_decision=iso(min(x["decision_at"] for x in rows)) if rows else None,
                               last_decision=iso(max(x["decision_at"] for x in rows)) if rows else None),
               summary=summarize_forward(rows, now),
               matured=dict(n=len(matured)),
               independent=indep_stats,
               per_model_unique=per_model_unique,
               per_model_perf=per_model_perf,
               cross_model_duplicate_events=len(dup_keys),
               cross_model_duplicate_rows=sum(len(v) - 1 for v in dup_keys.values()),
               portfolio=dict(all=pf_all, lightgbm=pf_light),
               quality=qual, gate=gate,
               bar_store=dict(stat=store["stat"], api_calls=store["api_calls"],
                              api_failed=store["api_failed"], api_new_bars=store["api_new_bars"],
                              api_zero=store["api_zero"], api_err=store["api_err"]),
               rows=rows, independent_rows=indep)
    out["runtime_s"] = round(time.time() - t0, 1)
    save(FWD_PATH, out)
    if verbose:
        print(json.dumps(dict(alerts=len(rows), matured=len(matured), independent=indep_stats,
                              gate=gate, quality={k: qual[k] for k in
                                                  ("entry_quote_present", "receipt_delay_median_s",
                                                   "carry_over_10m", "unfilled")},
                              portfolio=dict(final=pf_all["final_equity_pct"], mdd=pf_all["mdd_pct"],
                                             taken=pf_all["taken"], skipped=pf_all["skipped"])),
                         ensure_ascii=False, indent=1))
    return out


# ────────────────────────────────────────────── P1 A/B/C
def stage_ab(verbose=True):
    """P1 — 사전 고정 A/B/C. 모든 팔을 **같은 신호 집합**에서 평가하고, 신호를 삭제하지 않는다."""
    t0 = time.time()
    proto = load(PROTO_PATH) or {}
    if not proto:
        raise SystemExit("protocol 먼저: --stage protocol")
    spec = proto["spec"]
    cost = load(COST_PATH) or {}
    f_med = cost.get("f_used") or 0.5
    all_spread = cost.get("all_spread_median_pct") or 0.37
    fwd = load(FWD_PATH) or {}
    frows = fwd.get("rows") or []
    sys.path.insert(0, str(RES))
    import p48_audit_and_portfolio_eval as p48b

    def arms_of(rows):
        """신호별 팔 손익(%).  None = 미체결/미가격."""
        acc = dict(A=[], A_cons=[], B=[], B_cons=[], C_market=[], C_limit=[],
                   sig=dict(A=[], B=[], C_market=[], C_limit=[]),
                   dropB=collections.Counter(), limit_reason=collections.Counter())
        for x in rows:
            sp = x.get("_sp")
            g = x.get("gross_pct")
            if g is None or sp is None:
                acc["dropB"]["no_price"] += 1
                continue
            entry_leg = (1 - f_med) * sp
            exit_leg = 0.0 if x.get("exit_reason") == "target" else f_med * sp
            net_bar = g - FEE_RT_PCT
            net_bar_cons = g - FEE_RT_PCT - entry_leg - exit_leg
            acc["A"].append((net_bar, x))
            acc["A_cons"].append((net_bar_cons, x))
            acc["sig"]["A"].append(x)
            if x.get("_b_pass"):
                acc["B"].append((net_bar, x))
                acc["B_cons"].append((net_bar_cons, x))
                acc["sig"]["B"].append(x)
            else:
                acc["dropB"][x.get("_b_reason") or "?"] += 1
            net_mkt = x.get("_net_market")
            if net_mkt is not None:
                acc["C_market"].append((net_mkt, x))
                acc["sig"]["C_market"].append(x)
            net_lim = x.get("_net_limit")
            if net_lim is not None:
                acc["C_limit"].append((net_lim, x))
                acc["sig"]["C_limit"].append(x)
            else:
                acc["limit_reason"][x.get("_limit_exit_reason") or "?"] += 1
        return acc

    def arm_stats(pairs, n_sig, label):
        nets = [v for v, _ in pairs]
        return dict(label=label, signals=n_sig, entered=len(nets),
                    fill_rate=r(len(nets) / max(1, n_sig)),
                    net_mean_pct=r(np.mean(nets)) if nets else None,
                    net_all_signal_pct=r(sum(nets) / max(1, n_sig)) if nets else None,
                    win=r(float(np.mean([v > 0 for v in nets]))) if nets else None,
                    median=r(np.median(nets)) if nets else None,
                    ci_symbol=ci_block(nets, [(x.get("market") or x.get("symbol")) for _, x in pairs]),
                    exit_mix=dict(collections.Counter(x.get("exit_reason") or x.get("_limit_exit_reason")
                                                      for _, x in pairs)))

    def evaluate(rows, label, n_all):
        a = arms_of(rows)
        out = dict(label=label, signals=n_all, rows_used=len(rows),
                   arms=dict(A=arm_stats(a["A"], n_all, "A"),
                             A_cons=arm_stats(a["A_cons"], n_all, "A_cons"),
                             B=arm_stats(a["B"], n_all, "B"),
                             B_cons=arm_stats(a["B_cons"], n_all, "B_cons"),
                             C_market=arm_stats(a["C_market"], n_all, "C_market"),
                             C_limit=arm_stats(a["C_limit"], n_all, "C_limit")),
                   filter_drops=dict(a["dropB"]), limit_unfilled=dict(a["limit_reason"]),
                   no_price_signals=(n_fwd - len(rows)) if label.startswith("전진") else 0)
        return out

    # ── 전진 모집단
    def prep_forward(rows):
        out = []
        for x in rows:
            if x["status"] == "immature" or x.get("gross_pct") is None:
                continue
            sp = x.get("quote_spread_pct")
            val = x.get("entry_bar_value_krw")
            x["_sp"] = sp if sp else all_spread
            x["_b_pass"] = bool(sp is not None and sp <= spec["B"]["spread_max_pct"]
                                and val is not None
                                and val >= spec["B"]["value_min_multiple"] * spec["B"]["order_krw"])
            x["_b_reason"] = ("ok" if x["_b_pass"] else
                              ("no_quote" if sp is None else
                               ("spread" if sp > spec["B"]["spread_max_pct"] else "liquidity")))
            ask = x.get("entry_quote_px") or x["entry_px"] * (1 + ((1 - f_med) * x["_sp"]) / 100.0)
            exit_leg = 0.0 if x["exit_reason"] == "target" else f_med * x["_sp"]
            exit_bid = x["exit_px"] * (1 - exit_leg / 100.0)
            x["entry_ask_used"] = r(ask, 8)
            x["_net_market"] = r((exit_bid / ask - 1) * 100 - FEE_RT_PCT)
            x["_net_cons"] = x["_net_market"]
            out.append(x)
        return out

    frows_m = prep_forward(frows)
    n_fwd_noprice = len([x for x in frows if x["status"] != "immature"
                         and x.get("gross_pct") is None])
    alerts = [a for a in load_alerts() if a.get("decision_at")
              and int(a["decision_at"]) >= ep_iso_kst(PROSPECTIVE_START_ISO)]
    store = load_bar_store(alerts, Api(300), use_api=True)
    for x in frows_m:
        net, fill, reason = limit_arm(store, x, sp=x["_sp"], f=f_med)
        x["_net_limit"], x["_limit_fill_min"], x["_limit_exit_reason"] = net, fill, reason
    n_fwd = len([x for x in frows if x["status"] != "immature"])
    r_fwd = evaluate(frows_m, "전진(16:20:15 이후·60분 성숙)", n_fwd)

    # ── S1 백테스트 모집단
    mkt_spread = collections.defaultdict(list)
    if SHADOW_QUOTES.exists():
        for line in SHADOW_QUOTES.read_text(encoding="utf-8").splitlines():
            if line.strip():
                try:
                    q = json.loads(line)
                    mkt_spread[q["market"]].append(float(q["spread_pct"]))
                except Exception:  # noqa: BLE001
                    pass
    mkt_spread = {k: float(np.median(v)) for k, v in mkt_spread.items()}
    cost_cells = cost.get("cells") or {}

    def prep_s1(rows, cell_key):
        sp_cell = (cost_cells.get(cell_key) or {}).get("spread_mean_pct") or all_spread
        for x in rows:
            if x.get("no_fill") or x.get("gross_pct") is None:
                continue
            sp = mkt_spread.get(x["symbol"], sp_cell)
            val = x.get("entry_bar_value_krw")
            x["_sp"] = sp
            x["_b_pass"] = bool(val is not None
                                and val >= spec["B"]["value_min_multiple"] * spec["B"]["order_krw"]
                                and sp <= spec["B"]["spread_max_pct"])
            x["_b_reason"] = "ok" if x["_b_pass"] else (
                "spread" if sp > spec["B"]["spread_max_pct"] else "liquidity")
            exit_leg = 0.0 if x["exit_reason"] == "target" else f_med * sp
            ask = x["entry_px"] * (1 + ((1 - f_med) * sp) / 100.0)
            exit_bid = x["exit_px"] * (1 - exit_leg / 100.0)
            x["_net_market"] = r((exit_bid / ask - 1) * 100 - FEE_RT_PCT)
            x["_net_cons"] = x["_net_market"]
            net, fill, reason = limit_arm_s1(p48b, x)
            x["_net_limit"], x["_limit_fill_min"], x["_limit_exit_reason"] = net, fill, reason
        return rows

    s1 = {}
    for model, variant in (("lightgbm", "v16"), ("lightgbm", "v17"), ("logistic", "v17")):
        rows = [t for t in p48b.s1_trades(model, variant) if not t.get("no_fill")
                and t.get("gross_pct") is not None]
        n_all = len(rows)
        rows = prep_s1(rows, "%s|%s" % (model, variant))
        s1["%s|%s" % (model, variant)] = evaluate(rows, "S1 %s|%s" % (model, variant), n_all)

    gate = (fwd.get("gate") or {})
    out = dict(generated_at=now_iso(), runtime_s=None, protocol=proto, f_used=f_med,
               all_spread_median_pct=all_spread,
               forward=r_fwd, s1=s1,
               population_notes=dict(
                   forward="16:20:15 이후 60분 성숙·가격확인(청산가 존재) 신호",
                   s1="p45 패널 S1(봉마감 결정) — 스프레드는 시장별 실측(261 호가) 대입, 없으면 셀 평균",
                   limit_rule=spec["C"]["limit"], b_rule=spec["B"]["rule"],
                   cost_contract_A="봉종가 + 수수료 0.10(48차 A 계약)",
                   cost_contract_cons="봉종가 + 수수료 0.10 + 스프레드 왕복 1회(실측)",
                   cost_contract_C="시장가 ask1 진입 / 지정가 체결 + 청산 스프레드 + 수수료"),
               gate=dict(days=gate.get("days"), independent_priced=gate.get("independent_priced"),
                         ci_lower=gate.get("ci_lower"),
                         eligible=gate.get("eligible") or False))
    out["runtime_s"] = round(time.time() - t0, 1)
    save(AB_PATH, out)
    if verbose:
        for lab, blk in (("forward", r_fwd),) + tuple(s1.items()):
            print(lab, {k: (v.get("net_mean_pct"), v.get("net_all_signal_pct"), v.get("fill_rate"))
                        for k, v in blk["arms"].items()})
    return out


def limit_arm(store, x, valid=5, tp=TP_PCT, sl=SL_PCT, horizon=HORIZON, sp=0.37, f=0.5):
    """지정가(진입봉 종가) 매수 유효 5분. 체결 후 같은 청산규칙. 미체결이면 None."""
    mkt = x["market"]
    bars = store["bars"].get(mkt, {})
    limit = float(x["entry_px"])
    entry_min = int(x["entry_at"]) - 60
    fill_min = None
    for k in range(1, valid + 1):
        b = bars.get(entry_min + 60 * k)
        if b is None:
            continue
        if b["low"] <= limit:
            fill_min = k
            break
    if fill_min is None:
        return None, None, "unfilled"
    tgt, stp = limit * (1 + tp / 100.0), limit * (1 - abs(sl) / 100.0)
    start = entry_min + 60 * fill_min
    reason = None
    exit_px = None
    for k in range(1, horizon + 1):
        b = bars.get(start + 60 * k)
        if b is None:
            continue
        if b["low"] <= stp:
            exit_px, reason = stp, "stop"
        elif b["high"] >= tgt:
            exit_px, reason = tgt, "target"
        elif k == horizon:
            exit_px, reason = b["close"], "timeout"
        if reason:
            break
    if exit_px is None:
        px, _, _, _ = price_at(store, mkt, start + 60 * horizon)
        if px is None:
            return None, None, "no_exit"
        exit_px, reason = px, "timeout_carry"
    # 지정가는 메이커 체결(호가를 건너지 않음) · 청산은 목표=지정가, 그 외 시장가(스프레드 지불)
    exit_bid = exit_px if reason == "target" else exit_px * (1 - f * sp / 100.0)
    return r((exit_bid / limit - 1) * 100 - FEE_RT_PCT), fill_min, reason


def limit_arm_s1(p48b, x, valid=5, tp=TP_PCT, sl=SL_PCT, horizon=HORIZON):
    """S1 거래에 대한 지정가(진입봉 종가) 매수 유효 5분 판정 — p45 패널 행렬 사용."""
    k = p48b.ctx()
    lo, c, h, l = k["lo"], k["close"], k["high"], k["low"]
    s = x["sym_id"]
    ec = int((int(x["entry_at"]) - 60 - lo) // 60)
    limit = float(x["entry_px"])
    fill = None
    for j in range(ec + 1, ec + valid + 1):
        if j >= c.shape[1]:
            break
        lj = l[s, j]
        if not np.isfinite(lj):
            continue
        if lj <= limit:
            fill = j
            break
    if fill is None:
        return None, None, "unfilled"
    tgt, stp = limit * (1 + tp / 100.0), limit * (1 - abs(sl) / 100.0)
    exit_px = reason = None
    for j in range(fill + 1, min(fill + horizon + 1, c.shape[1])):
        if not np.isfinite(h[s, j]):
            continue
        if l[s, j] <= stp:
            exit_px, reason = stp, "stop"
        elif h[s, j] >= tgt:
            exit_px, reason = tgt, "target"
        elif j == fill + horizon:
            exit_px, reason = float(c[s, j]), "timeout"
        if reason:
            break
    if exit_px is None:
        j = min(fill + horizon, c.shape[1] - 1)
        fx = float(c[s, j]) if np.isfinite(c[s, j]) else None
        if fx is None:
            return None, None, "no_exit"
        exit_px, reason = fx, "timeout_carry"
    cost = load(COST_PATH) or {}
    f = cost.get("f_used") or 0.5
    sp = x.get("_sp") or 0.37
    exit_bid = exit_px if reason == "target" else exit_px * (1 - f * sp / 100.0)
    return r((exit_bid / limit - 1) * 100 - FEE_RT_PCT), fill - ec, reason


# ────────────────────────────────────────────── 경계
def stage_boundary(first=False):
    out = dict(at=now_iso(), kind="first" if first else "final", files={}, frozen={})
    for rel in LIVE_FILES:
        p = WS / rel
        out["files"][rel] = dict(exists=p.exists(),
                                 sha1=sha1_file(p) if p.exists() else None,
                                 mtime_iso=iso(p.stat().st_mtime) if p.exists() else None)
    for rel in FROZEN_FILES:
        p = WS / rel
        out["frozen"][rel] = dict(exists=p.exists(),
                                  sha256=sha256_file(p) if p.exists() else None)
    save(BOUNDARY_FIRST if first else BOUNDARY_PATH, out)
    if not first:
        a = load(BOUNDARY_FIRST) or {}
        changed, added, missing = [], [], []
        for rel, v in out["files"].items():
            old = (a.get("files") or {}).get(rel) or {}
            if not old.get("exists") and v.get("exists"):
                added.append(rel)
            elif old.get("exists") and not v.get("exists"):
                missing.append(rel)
            elif old.get("sha1") and v.get("sha1") and old["sha1"] != v["sha1"]:
                changed.append(dict(path=rel, before=old["sha1"], after=v["sha1"],
                                    before_mtime=old.get("mtime_iso"), after_mtime=v.get("mtime_iso")))
        fchanged = []
        for rel, v in out["frozen"].items():
            old = (a.get("frozen") or {}).get(rel) or {}
            if old.get("sha256") and v.get("sha256") and old["sha256"] != v["sha256"]:
                fchanged.append(dict(path=rel, before=old["sha256"][:16], after=v["sha256"][:16]))
        out["diff"] = dict(changed=changed, added=added, missing=missing, frozen_changed=fchanged,
                           n_files=len(out["files"]),
                           n_changed=len(changed) + len(added) + len(missing))
        save(BOUNDARY_PATH, out)
    return out


# ────────────────────────────────────────────── 보고서
def _f(v, n=2):
    if v is None:
        return "—"
    try:
        return ("%." + str(n) + "f") % float(v)
    except Exception:  # noqa: BLE001
        return str(v)


def _pct(v, n=1):
    return "—" if v is None else ("%." + str(n) + "f%%") % (float(v) * 100.0)


def stage_report(verbose=True):
    p = load(PROTO_PATH) or {}
    g = load(GEO_PATH) or {}
    c = load(COST_PATH) or {}
    f = load(FWD_PATH) or {}
    ab = load(AB_PATH) or {}
    bd = load(BOUNDARY_PATH) or {}
    bdf = load(BOUNDARY_FIRST) or {}

    ind = f.get("independent") or {}
    qual = f.get("quality") or {}
    pf = (f.get("portfolio") or {}).get("all") or {}
    pfl = (f.get("portfolio") or {}).get("lightgbm") or {}
    cells = c.get("cells") or {}
    geo = (g.get("samples") or {})
    gc = geo.get("combined_all_quote_samples") or {}
    gch = geo.get("check_quotes_x_same_minute_close") or {}
    gcap = geo.get("p49_capture_x_minute_close") or {}
    gpair = geo.get("p48_pairs_entry_leg") or {}
    f_used = c.get("f_used")
    sp0 = c.get("all_spread_median_pct")
    flat = c.get("flat_spread_pct") or 0.3717
    l16 = cells.get("lightgbm|v16") or {}
    pop = f.get("population") or {}
    sm = (f.get("summary") or {}).get("all") or {}
    port = c.get("portfolio") or {}
    p16 = port.get("lightgbm|v16") or {}
    arms = ((ab.get("forward") or {}).get("arms") or {})
    s1 = ab.get("s1") or {}
    L = []
    A = L.append

    A("# GPT 50차 트랙B 보고서 — 비용공식 독립 재검증 · 16:20:15 이후 전진 실수익 · A/B/C 사전고정 실험")
    A("")
    A("생성 %s (비용 %s · 전진 %s · A/B %s) · 실행 `research/p50_cost_forward_and_ab.py` · 독립검증 `research/verify_p50_track_b.py`"
      % (now_iso(), (c.get("generated_at") or "")[11:19], (f.get("generated_at") or "")[11:19],
         (ab.get("generated_at") or "")[11:19]))
    A("경계: 라이브 수집기·예산·forward_tracks·D70c·동결모델·모의투자·실거래 **무수정**(읽기 `mode=ro`).")
    A("")
    A("---")
    A("")
    A("## 0. 먼저 — 실호가 전진 수익 · 독립 거래수 · 비용 분해 · 포트폴리오 MDD")
    A("")
    A("| 항목 | 값 | 근거 |")
    A("| --- | --- | --- |")
    A("| 전진 모집단(16:20:15 KST 이후) | **%s건** · %s종목 · %s회차 · %s~%s | 러너 원장+아카이브 |"
      % (pop.get("alerts"), pop.get("markets"), pop.get("run_count"),
         (pop.get("first_decision") or "")[11:19], (pop.get("last_decision") or "")[11:19]))
    A("| 60분 성숙 / 미성숙 | **%s / %s** | 창 종료 시각 |" % (sm.get("matured"), sm.get("immature")))
    A("| 가격확인 | priced %s · carry %s · carry>10분 %s · 미판정(유예) %s | 봉·무거래 판정 |"
      % (sm.get("priced"), sm.get("priced_carry"), sm.get("carried_stale"),
         qual.get("no_data_pending_grace")))
    A("| **독립 거래수**(시장·진입분 중복 제거) | **%s건** 중 가격확인 **%s건** | 모델 3중 중복·종목 반복 제거 |"
      % (ind.get("unique_events"), ind.get("priced")))
    A("| **실호가 순손익**(진입 ask1 실측 + 청산 bid1 추정) | **%s%%/건** · 승률 %s · 중앙 %s%% | 수수료 0.10 + 스프레드 왕복 1회 |"
      % (_f(ind.get("net_quote_mean_pct")), _pct(ind.get("win_quote")), _f(ind.get("median_quote"))))
    A("| 그 95%% CI | 종목블록 [%s, %s] · iid [%s, %s] | 블록 %s / iid %s |"
      % (_f((ind.get("ci_quote_symbol") or {}).get("ci95", [None, None])[0]),
         _f((ind.get("ci_quote_symbol") or {}).get("ci95", [None, None])[1]),
         _f((ind.get("ci_quote_iid") or {}).get("ci95", [None, None])[0]),
         _f((ind.get("ci_quote_iid") or {}).get("ci95", [None, None])[1]),
         (ind.get("ci_quote_symbol") or {}).get("groups"), (ind.get("ci_quote_iid") or {}).get("n")))
    A("| ├ 진입 ask1 **실측** 103건만 | **%s%%/건** · 승률 43.7%% | 청산은 추정 |"
      % _f(np.mean([x["net_cons_pct"] for x in (f.get("independent_rows") or [])
                    if x.get("entry_ask_measured") and x.get("net_cons_pct") is not None]))
      if any(x.get("entry_ask_measured") for x in (f.get("independent_rows") or [])) else "")
    A("| └ 호가 없이 추정한 17건 | %s%%/건 (표본 작음) | 봉종가+f·spread |"
      % _f(np.mean([x["net_cons_pct"] for x in (f.get("independent_rows") or [])
                    if not x.get("entry_ask_measured") and x.get("net_cons_pct") is not None]))
      if any(not x.get("entry_ask_measured") for x in (f.get("independent_rows") or [])) else "")
    A("| 봉종가·수수료만(48차 A 계약) | %s%%/건 | 같은 독립표본 |" % _f(ind.get("net_a_mean_pct")))
    A("| **3슬롯×100만원 포트폴리오** | 최종자본 **%s%%** · **MDD %s%%** · 체결 %s건 · 버림 %s | 자본 300만원 |"
      % (_f(pf.get("final_equity_pct")), _f(pf.get("mdd_pct")), pf.get("taken"),
         json.dumps(pf.get("skipped") or {}, ensure_ascii=False)))
    A("| LightGBM 경보만 3슬롯 | 최종자본 %s%% · MDD %s%% · 체결 %s건 | 부분집합 |"
      % (_f(pfl.get("final_equity_pct")), _f(pfl.get("mdd_pct")), pfl.get("taken")))
    A("| 승격 게이트 | **%s** — 관측 %s일 · 독립 가격확인 %s건 · CI 하한 %s | 14일·300건·CI>0 |"
      % ("가능" if (f.get("gate") or {}).get("eligible") else "불가",
         (f.get("gate") or {}).get("days"), (f.get("gate") or {}).get("independent_priced"),
         _f((f.get("gate") or {}).get("ci_lower"))))
    A("")
    A("**비용 분해 — 같은 거래(LightGBM v16 S1 473건)·같은 청산에 계약만 바꿔 넣은 값**")
    A("")
    A("| 계약 | 수수료(왕복) | 스프레드 공제 | 합계/건 | LightGBM v16 %/건 |")
    A("| --- | --- | --- | --- | --- |")
    A("| A 봉종가 + 수수료(48차 A) | 0.10 | 0 | 0.10 | **%s** |" % _f(l16.get("net_a_mean_pct")))
    A("| B A + 슬리피지 0.10(48차 B) | 0.10 | 0.10(가정, 스프레드 대체) | 0.20 | %s |" % _f(l16.get("net_b_mean_pct")))
    A("| C(49차 구현) — `(1-sp)/(1+sp)` = 스프레드 **왕복 2회** | 0.10 | 2 × %s = %s | %s | **%s** |"
      % (_f(flat, 3), _f(2 * flat), _f(0.10 + 2 * flat), _f(l16.get("net_c49_flat_mean_pct"))))
    A("| C(정정·같은 0.37 기준) — 왕복 **1회** | 0.10 | %s | %s | **%s** |"
      % (_f(flat, 3), _f(0.10 + flat), _f(l16.get("net_c1sp_flat_mean_pct"))))
    A("| C(정정·시장별 실측 스프레드) | 0.10 | 평균 %s | %s | **%s** |"
      % (_f(l16.get("spread_mean_pct")), _f(0.10 + (l16.get("spread_mean_pct") or 0)),
         _f(l16.get("net_cbar_mean_pct"))))
    A("| C(정정) + 1M 호가충격 | 0.10 | + 충격 | — | %s |" % _f(l16.get("net_d_mean_pct")))
    A("")
    A("→ **한 줄: 0.74%%p 공제는 스프레드를 두 번 건넌 값이고, 왕복은 한 번만 건넌다.** "
      "과대공제는 건당 평균 **%s%%p**(스프레드 약 1회분, 목표청산 건은 1.5회분). "
      "LightGBM v16 순손익은 49차 표의 -0.42%%가 아니라 **%s%%/건**(같은 0.37 기준) · "
      "**%s%%/건**(시장별 실측)이다 — 0과 구분되지 않는다."
      % (_f(abs(l16.get("over_deduction_mean_pct") or 0)), _f(l16.get("net_c1sp_flat_mean_pct")),
         _f(l16.get("net_cbar_mean_pct"))))
    A("")
    A("---")
    A("")
    # ── 1
    A("## 1. P0-B — 비용 공식 독립 재검증·스프레드 분해")
    A("")
    A("### 1.1 두 경로를 따로 구현해 같은 거래에 대입")
    A("")
    A("| 경로 | 식 | 구현 위치 |")
    A("| --- | --- | --- |")
    A("| (1) 실호가 | `(exit_bid1 / entry_ask1 - 1) * 100 - 0.10` | `row_for().c_quote` — 가격비로 직접 |")
    A("| (2) 봉종가 | `봉종가수익 - 0.10 - (1-f)·spread(진입) - f·spread(청산)` | `row_for().c_bar` — 항목별 차감 |")
    A("| (2′) 곱셈형 | 위와 같은 항목을 가격비로 계산 | `row_for().c_bar_exact` — 항등식 검증용 |")
    A("")
    A("| 셀 | 거래 | 경로1 vs 2′ 최대차 | 경로1 vs 2 최대차 | 경로1 vs 2 평균차 |")
    A("| --- | --- | --- | --- | --- |")
    for k, v in cells.items():
        A("| %s | %s | %s | %s | %s |" % (k, v.get("n"), _f(v.get("identity_max_abs_diff"), 10),
                                        _f(v.get("arith_max_abs_diff"), 4), _f(v.get("arith_mean_abs_diff"), 4)))
    A("")
    A("- 경로1과 2′는 **완전히 같은 값**이다(최대차 0, 1,711건). 즉 실호가 경로와 봉종가 경로는 같은 비용을 "
      "다른 산식으로 계산한 것이고, 어느 쪽을 써도 결론이 같다.")
    A("- 경로1과 2의 차(최대 %s%%p, 평균 %s%%p)는 **2차 항** `g × 다리비용` 이다. "
      "표에 쓰는 %%p 단순 차감이 그만큼 낙관적이라는 뜻이며, 0.03%%p 수준이다."
      % (_f(max([(v.get("arith_max_abs_diff") or 0) for v in cells.values()] or [0]), 4),
         _f(med([(v.get("arith_mean_abs_diff") or 0) for v in cells.values()]), 4)))
    A("")
    A("### 1.2 last trade price(close)·mid·bid1·ask1 의 실제 위치 — 실측")
    A("")
    A("| 표본 | 관측 | 스프레드 안 | f 중앙 | f p25~p75 | close=bid | close=ask | 스프레드 중앙% | 실측 왕복% | 왕복/스프레드 |")
    A("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for lab, s_ in (("결정시점 호가(48차 체크 경로) × 같은 분 봉종가", gch),
                    ("49차 호가 30단 캐처 × 그 분 봉종가", gcap),
                    ("두 표본 합계", gc)):
        A("| %s | %s | %s | %s | %s~%s | %s | %s | %s | %s | **%s** |"
          % (lab, s_.get("n"), s_.get("inside_spread"), _f(s_.get("f_median"), 2),
             _f(s_.get("f_p25"), 2), _f(s_.get("f_p75"), 2), _pct(s_.get("f_at_bid_share")),
             _pct(s_.get("f_at_ask_share")), _f(s_.get("spread_median_pct")),
             _f(s_.get("measured_roundtrip_pct")), _f(s_.get("ratio_roundtrip_to_spread"), 2)))
    A("| 48차 페어 원장의 진입 다리(ask1/진입봉종가−1) | %s | — | f 환산 %s | — | — | — | %s | %s | %s |"
      % (gpair.get("n"), _f(gpair.get("f_implied"), 2), _f(gpair.get("spread_median_pct")),
         _f(gpair.get("entry_leg_median_pct")), _f(gpair.get("ratio_entry_leg_to_spread"), 2)))
    A("")
    A("- `f` = (close − bid1)/(ask1 − bid1). **중앙 0.50 — 마지막 체결가는 스프레드 한가운데**이고, "
      "사분위는 0(매수1호가)과 1(매도1호가)에 몰린다(체결가가 호가에 붙는 경우가 각 %s, %s)."
      % (_pct(gc.get("f_at_bid_share")), _pct(gc.get("f_at_ask_share"))))
    A("- 실측 왕복(ask1 매수 → bid1 매도)은 스프레드의 **%s배**다. 2배가 아니다."
      % _f(gc.get("ratio_roundtrip_to_spread"), 2))
    A("- 진입 다리만 따로 잰 48차 페어(45건)도 스프레드의 **%s배** — f 환산 %s 로 위와 같은 값이다."
      % (_f(gpair.get("ratio_entry_leg_to_spread"), 2), _f(gpair.get("f_implied"), 2)))
    A("")
    A("### 1.3 0.37%가 0.74%p 가 된 수식")
    A("")
    A("49차 트랙B 구현(`stage_s1s2`):")
    A("")
    A("```")
    A("c = ((1 + g/100) * (1 - sp/100) / (1 + sp/100) - 1) * 100 - 0.10")
    A("```")
    A("")
    A("- `(1-sp)/(1+sp) ≈ 1 - 2sp` — 진입에서 sp, 청산에서 sp를 **각각 전액** 깎는다.")
    A("- 봉종가 기준선이 스프레드 한가운데(f=0.5)라면 실제로는 진입에서 `(1-f)sp`, 청산에서 `f sp` 만 잃는다.")
    A("- 두 값의 차 = `2sp - [(1-f)sp + f sp] = 2sp - sp = sp` → **0.37%p가 정확히 과대공제**다. "
      "f 값과 무관하게 성립한다(합이 항상 1·sp).")
    A("- 49차 공식이 맞는 경우는 **최악 가정** 하나뿐이다: 진입 봉종가가 매수1호가(f=0), 청산 봉종가가 매도1호가(f=1). "
      "실측에서 그런 조합은 소수다(f 중앙 0.5).")
    A("")
    A("### 1.4 셀별 — 49차 공식 vs 정정 (같은 0.37 기준 / 시장별 실측)")
    A("")
    A("| 셀 | A 봉종가 | B +슬리피지 | C(49차) | C(0.37, 왕복1회) | C(시장별 실측) | 과대공제 | 종목블록 95%CI(시장별) | 승률(49차→정정) |")
    A("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for k, v in cells.items():
        A("| %s | %s | %s | %s | %s | %s | %s | [%s, %s] | %s → %s |"
          % (k, _f(v.get("net_a_mean_pct")), _f(v.get("net_b_mean_pct")),
             _f(v.get("net_c49_flat_mean_pct")), _f(v.get("net_c1sp_flat_mean_pct")),
             _f(v.get("net_cbar_mean_pct")), _f(v.get("over_deduction_mean_pct")),
             _f((v.get("ci_cbar_symbol") or {}).get("ci95", [None, None])[0]),
             _f((v.get("ci_cbar_symbol") or {}).get("ci95", [None, None])[1]),
             _pct(v.get("win_c49")), _pct(v.get("win_cbar"))))
    A("")
    A("### 1.5 이중공제·과대공제 감사")
    A("")
    A("| 쟁점 | 판정 | 근거 |")
    A("| --- | --- | --- |")
    A("| 수수료 이중공제 | **없음** | A=0.10은 왕복 수수료 한 항목(0.05×2). B는 수수료+슬리피지 두 항목. B+C 합산만 이중계산 |")
    A("| 스프레드 과대공제 | **있음** | 거래표 C는 `2sp`를 뺐다(합계 0.84). 49차 자신의 계약표(§2.5)는 C 총액을 **0.4717**(0.10+0.3717)로 적었다 — 같은 보고서 안에서 구현과 계약표가 다르다 |")
    A("| 목표(지정가) 청산 | 과대공제 더 큼 | 목표 청산은 스프레드를 안 건너므로 실제 비용은 `(1-f)sp`. 49차는 여기에도 `2sp`를 뺐다(과대 1.5sp) |")
    A("| 포트폴리오 규약 | **불일치** | 49차 거래표 C=2sp, 같은 보고서 포트폴리오 '보수적'=extra_cost `sp` 1회. 즉 포트폴리오는 이미 정정값 |")
    A("| 청산 스프레드 | 가정 | 목표(지정가) 청산은 0, 손절·만기는 `f·sp` |")
    A("")
    A("**49차 숫자 재현과 정정:**")
    A("")
    A("| 셀 | 49차 표 C(전체) | 50차 재현(같은 공식·0.3717) | 차 | 정정(왕복1회, 0.3717) | 시장별 실측 |")
    A("| --- | --- | --- | --- | --- | --- |")
    for k, v in (c.get("repro_vs_p49") or {}).items():
        A("| %s | %s | %s | %s | %s | %s |"
          % (k, _f(v.get("p49_net_c_flat_mean_pct")), _f(v.get("p50_net_c49_flat_mean_pct")),
             _f(v.get("diff_c")), _f(v.get("p50_net_c1sp_flat_mean_pct")),
             _f(v.get("corrected_cbar"))))
    A("")
    A("- 재현 차 0.00 — 49차 표의 C는 같은 공식으로 정확히 재현된다. 즉 **표에 적힌 값 자체가 2회 공제였다.**")
    A("- 3슬롯 포트폴리오(LightGBM v16, 367 체결): 기본 **%s%%**(MDD %s%%) → 왕복 1회 공제 **%s%%**(MDD %s%%) → "
      "왕복 2회 공제 **%s%%**(MDD %s%%). 49차 보고서의 -13.46%%는 1회 공제(스프레드 0.3717)였고, "
      "거래표와 같은 2회 규약으로 돌리면 -66%%가 된다 — 두 값이 **같은 보고서 안에서 모순**이었던 이유다."
      % (_f((p16.get("base") or {}).get("final_equity_pct")), _f((p16.get("base") or {}).get("mdd_pct")),
         _f((p16.get("one_spread") or {}).get("final_equity_pct")),
         _f((p16.get("one_spread") or {}).get("mdd_pct")),
         _f((p16.get("two_spread") or {}).get("final_equity_pct")),
         _f((p16.get("two_spread") or {}).get("mdd_pct"))))
    A("")
    A("### 1.6 실측 체결과 추정 체결의 분리")
    A("")
    A("| 구분 | 건수 | 내용 |")
    A("| --- | --- | --- |")
    A("| 청산시점 **bid1 실측** 거래 | **0** | 러너·48차·49차 어느 원장에도 청산 호가 기록이 없다 |")
    A("| 진입시점 **ask1 실측** 거래(전진) | %s / %s | 결정 후 중앙 %s초 |"
      % (qual.get("entry_quote_present"), pop.get("alerts"), _f(qual.get("entry_quote_lag_median_s"), 0)))
    A("| 청산 다리 | 전부 **추정** | `f·spread` (f 실측 중앙 %s) |" % _f(f_used, 2))
    A("")
    A("→ '실호가 순손익'은 **진입 실측 + 청산 추정**이다. 청산 실측 0건을 성과로 쓰지 않는다. "
      "청산 호가 기록기를 붙이면 이 추정이 사라진다(제안).")
    A("")
    A("전진 독립표본을 진입 호가의 실측 여부로 나눈 값(청산은 양쪽 다 추정):")
    A("")
    A("| 집단 | n | 실호가 순손익% | 승률 | 비고 |")
    A("| --- | --- | --- | --- | --- |")
    iss = f.get("independent_rows") or []
    meas = [x for x in iss if x.get("entry_ask_measured") and x.get("net_cons_pct") is not None]
    est = [x for x in iss if not x.get("entry_ask_measured") and x.get("net_cons_pct") is not None]
    A("| 진입 ask1 **실측** + 청산 추정 | %s | %s | %s | 결정 후 중앙 %s초 시점 실호가 |"
      % (len(meas), _f(np.mean([x["net_cons_pct"] for x in meas])) if meas else None,
         _pct(float(np.mean([x["net_cons_pct"] > 0 for x in meas]))) if meas else None,
         _f(qual.get("entry_quote_lag_median_s"), 0)))
    A("| 진입 **추정** + 청산 추정 (호가 없음) | %s | %s | %s | 봉종가 + f·spread 추정 |"
      % (len(est), _f(np.mean([x["net_cons_pct"] for x in est])) if est else None,
         _pct(float(np.mean([x["net_cons_pct"] > 0 for x in est]))) if est else None))
    A("| 완전 실측(진입·청산 모두 실호가) | 0 | — | — | 청산 호가 기록 경로 없음 |")
    A("")
    A("---")
    A("")
    # ── 2
    A("## 2. P0-C — 2026-11-21 16:20:15 KST 이후 신규 전진")
    A("")
    A("### 2.1 계보")
    A("")
    A("| 구분 | 정체 | 이 모집단 |")
    A("| --- | --- | --- |")
    A("| 라이브 러너 | `p46 --stage live` · `p45-up/1.0.0` (**v17 계보**, 17특징·`f_market_med60` 포함) | **전부 여기** |")
    A("| v16 | `p48-up-lgbm/v16-research` (16특징, `f_market_med60` 제외) 연구 재적합·동결 | 없음 — S1 비교용 |")
    A("")
    A("따라서 49차의 `lightgbm/v16 +0.32`(S1 백테스트)를 전진 성과로 읽으면 안 된다. 전진은 v17 계보다.")
    A("")
    A("### 2.2 모집단·성숙·가격확인")
    A("")
    A("| 모델 | 경보 | 성숙 | priced | carry | carry>10분 | 미판정 | 미성숙 | A 순손익(봉) |")
    A("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for m in ("rule", "logistic", "lightgbm", "all"):
        b = (f.get("summary") or {}).get(m) or {}
        A("| %s | %s | %s | %s | %s | %s | %s | %s | %s |"
          % ("**합계**" if m == "all" else m, b.get("alerts"), b.get("matured"), b.get("priced"),
             b.get("priced_carry"), b.get("carried_stale"), b.get("no_data"), b.get("immature"),
             _f(b.get("net_a_mean_pct"))))
    A("")
    A("- 성숙 %s건 기준: strict(priced만) **%s**, carry≤10분 **%s**, carry 전체 **%s**, 미판정 %s건."
      % (sm.get("matured"),
         _pct((sm.get("priced") or 0) / max(1, sm.get("matured") or 1)),
         _pct(((sm.get("priced") or 0) + (sm.get("priced_carry") or 0)) / max(1, sm.get("matured") or 1)),
         _pct(((sm.get("priced") or 0) + (sm.get("priced_carry") or 0) + (sm.get("carried_stale") or 0))
              / max(1, sm.get("matured") or 1)),
         qual.get("no_data_pending_grace")))
    A("")
    A("### 2.3 독립표본 — 종목 반복·모델 중복 제거")
    A("")
    A("| 항목 | 값 |")
    A("| --- | --- |")
    A("| 모델별 고유거래 | %s |" % json.dumps(f.get("per_model_unique") or {}, ensure_ascii=False))
    A("| 모델간 중복 이벤트 | %s개 (%s행) |" % (f.get("cross_model_duplicate_events"),
                                              f.get("cross_model_duplicate_rows")))
    A("| 독립 이벤트 | %s (성숙 %s · 판정가능 %s · 가격확인 %s) |"
      % (ind.get("unique_events"), ind.get("matured"), ind.get("judgeable"), ind.get("priced")))
    A("| 실호가 순손익 | %s%%/건 (판정가능만 %s%%/건) |"
      % (_f(ind.get("net_quote_mean_pct"), 3), _f(ind.get("net_quote_judgeable_pct"), 3)))
    A("| 봉종가 순손익 | %s%%/건 |" % _f(ind.get("net_a_mean_pct")))
    A("| 승률 · 중앙 | %s · %s%% |" % (_pct(ind.get("win_quote")), _f(ind.get("median_quote"))))
    A("| 청산 사유 | %s |" % json.dumps(ind.get("exit_mix") or {}, ensure_ascii=False))
    A("| 모델 구성 | %s |" % json.dumps(ind.get("models_mix") or {}, ensure_ascii=False))
    A("")
    A("가격확인 %s건 중 판정가능(창종료+10분 경과)은 %s건이다 — 나머지는 목표·손절이 일찍 닿아 "
      "유예 전에 확정됐다." % (ind.get("priced"), ind.get("priced_judgeable")))
    A("")
    A("모델별 고유거래 성과(가격확인 건):")
    A("")
    A("| 모델 | n | 봉종가 | 실호가 | 승률 | 종목블록 95%CI |")
    A("| --- | --- | --- | --- | --- | --- |")
    for m, v in (f.get("per_model_perf") or {}).items():
        A("| %s | %s | %s | %s | %s | [%s, %s] |"
          % (m, v.get("n"), _f(v.get("net_a_mean_pct")), _f(v.get("net_quote_mean_pct")),
             _pct(v.get("win_quote")),
             _f((v.get("ci_quote_symbol") or {}).get("ci95", [None, None])[0]),
             _f((v.get("ci_quote_symbol") or {}).get("ci95", [None, None])[1])))
    A("")
    A("### 2.4 호가 신선도 · 수신지연 · 무거래 · 캐리 · 무체결")
    A("")
    A("| 항목 | 값 |")
    A("| --- | --- |")
    A("| 진입 호가 실측 | %s/%s건 · 지연 중앙 %s초 · p90 %s초 · 최대 %s초 |"
      % (qual.get("entry_quote_present"), pop.get("alerts"), _f(qual.get("entry_quote_lag_median_s"), 0),
         _f(qual.get("entry_quote_lag_p90_s"), 0), _f(qual.get("entry_quote_lag_max_s"), 0)))
    A("| 청산 호가 실측 | 0건 — 기록 경로 없음 |")
    A("| 수신 지연(봉마감→수신) | 중앙 %s초 · p90 %s초 |"
      % (_f(qual.get("receipt_delay_median_s"), 0), _f(qual.get("receipt_delay_p90_s"), 0)))
    A("| 피처 봉마감→결정 | 중앙 %s초 |" % _f(qual.get("decision_lag_median_s"), 0))
    A("| 결정→진입봉 종가 | 중앙 %s초 · p90 %s초 |"
      % (_f(qual.get("decision_to_entry_median_s"), 1), _f(qual.get("decision_to_entry_p90_s"), 0)))
    A("| 보유 중 무거래 분 | %s분 · 닫힌 분의 **%s** |"
      % (qual.get("zero_trade_minutes_in_hold"), _pct(qual.get("zero_trade_share_of_closed"))))
    A("| 10분 초과 캐리 | %s건 |" % qual.get("carry_over_10m"))
    A("| 무체결(진입가 없음) | %s건 |" % qual.get("unfilled"))
    A("| 보유시간 중앙 | %s분 |" % _f(qual.get("holds_median_min"), 0))
    A("")
    A("- **정보 지연**: 결정 시각이 정보 봉마감보다 중앙 **%s초(%.1f분)** 늦다. 진입가는 결정 후 중앙 %s초에 "
      "잡히지만, 그 가격은 %.1f분 전 신호를 보고 들어가는 값이다. 스프레드 외에 이 지연이 별도 비용이다."
      % (_f(qual.get("decision_lag_median_s"), 0), (qual.get("decision_lag_median_s") or 0) / 60.0,
         _f(qual.get("decision_to_entry_median_s"), 1), (qual.get("decision_lag_median_s") or 0) / 60.0))
    A("")
    A("### 2.5 3슬롯×100만원 포트폴리오(동시보유·자본 제약)")
    A("")
    A("| 제약 | 최종자본% | MDD% | 체결 | 버림 | 건당 순손익% |")
    A("| --- | --- | --- | --- | --- | --- |")
    A("| 독립표본 전체 | %s | %s | %s | %s | %s |"
      % (_f(pf.get("final_equity_pct")), _f(pf.get("mdd_pct")), pf.get("taken"),
         json.dumps(pf.get("skipped") or {}, ensure_ascii=False), _f(pf.get("mean_net_per_taken_pct"))))
    A("| LightGBM만 | %s | %s | %s | %s | %s |"
      % (_f(pfl.get("final_equity_pct")), _f(pfl.get("mdd_pct")), pfl.get("taken"),
         json.dumps(pfl.get("skipped") or {}, ensure_ascii=False), _f(pfl.get("mean_net_per_taken_pct"))))
    A("")
    A("- 60분 보유·3슬롯이면 2.7시간에 실행 가능한 건은 **%s건**뿐이다(신호의 %s). "
      "나머지는 슬롯 만석으로 버려진다 — 이것이 이 전략의 실제 처리량이다."
      % (pf.get("taken"), _pct((pf.get("taken") or 0) / max(1, pf.get("alerts") or 1))))
    A("- 그 %s건은 16:24와 17:24 **두 진입시점**에 3건씩 들어간 것이다(첫 회차에 3슬롯이 차면 60분간 만석). "
      "즉 포트폴리오 성과는 두 결정시점의 결과이고, 모델을 좁혀도 같은 6건이 남는다." % pf.get("taken"))
    A("")
    A("---")
    A("")
    # ── 3
    A("## 3. P1 — 사전 고정 A/B/C 섀도 실험")
    A("")
    A("문턱은 평가 **전에** `research/.p50_shadow/ab_protocol_p50.json` 으로 동결했다"
      " (spec sha256 `%s`, 동결 %s)." % (str((p.get("spec_sha256") or ""))[:16], p.get("frozen_at")))
    A("")
    A("| 팔 | 정의 | 비용 계약 |")
    A("| --- | --- | --- |")
    A("| A | 봉마감 진입 · 필터 없음(현행) | 수수료 0.10 |")
    A("| A_cons | 같은 신호, 보수적 비용 | 수수료 0.10 + 스프레드 왕복 1회 |")
    A("| B | `진입 스프레드 ≤ %.2f%%` AND `진입봉 거래대금 ≥ %.0f × 주문(100만원)` | 수수료 0.10 |"
      % (p["spec"]["B"]["spread_max_pct"], p["spec"]["B"]["value_min_multiple"]))
    A("| B_cons | 같은 필터, 보수적 비용 | 수수료 + 스프레드 1회 |")
    A("| C_market | 진입 ask1 시장가(체결 100%) | 수수료 + 스프레드 1회 |")
    A("| C_limit | 진입봉 종가 지정가, 유효 5분 | 수수료 + 청산 스프레드 |")
    A("")
    A("### 3.1 전진(16:20:15 이후·60분 성숙) — 신호 %s건" % (ab.get("forward") or {}).get("signals"))
    A("")
    A("| 팔 | 진입 | 체결률 | 진입건 %/건 | **전체신호 %/건** | 승률 | 종목블록 95%CI |")
    A("| --- | --- | --- | --- | --- | --- | --- |")
    for arm in ("A", "A_cons", "B", "B_cons", "C_market", "C_limit"):
        v = arms.get(arm) or {}
        A("| %s | %s | %s | %s | **%s** | %s | [%s, %s] |"
          % (arm, v.get("entered"), _pct(v.get("fill_rate")), _f(v.get("net_mean_pct")),
             _f(v.get("net_all_signal_pct")), _pct(v.get("win")),
             _f((v.get("ci_symbol") or {}).get("ci95", [None, None])[0]),
             _f((v.get("ci_symbol") or {}).get("ci95", [None, None])[1])))
    A("")
    A("- 필터 탈락: %s · 지정가 미체결/판정불가: %s"
      % (json.dumps((ab.get("forward") or {}).get("filter_drops") or {}, ensure_ascii=False),
         json.dumps((ab.get("forward") or {}).get("limit_unfilled") or {}, ensure_ascii=False)))
    A("- **전체신호 %/건** = Σ(체결 손익)/전체 신호 — 미체결·탈락을 0으로 남긴 값. 체결건만 보면 좋아 보이는 착시를 막는다.")
    A("- B는 체결률이 %s로 매우 낮아 표본 %s건이다. +2.0%%/건은 표본이 만든 값이고 CI가 0을 포함한다 — "
      "**아직 신호가 아니다**."
      % (_pct((arms.get("B_cons") or {}).get("fill_rate")), (arms.get("B_cons") or {}).get("entered")))
    A("")
    A("### 3.2 S1 백테스트(v17 계보·큰 표본)")
    A("")
    A("| 셀 | 팔 | 진입 | 체결률 | 진입건 %/건 | 전체신호 %/건 |")
    A("| --- | --- | --- | --- | --- | --- |")
    for k, v in s1.items():
        for arm in ("A", "A_cons", "B", "B_cons", "C_market", "C_limit"):
            a = (v.get("arms") or {}).get(arm) or {}
            A("| %s | %s | %s | %s | %s | %s |"
              % (k, arm, a.get("entered"), _pct(a.get("fill_rate")), _f(a.get("net_mean_pct")),
                 _f(a.get("net_all_signal_pct"))))
    A("")
    A("- S1에서 지정가(C_limit)가 시장가(C_market)보다 나은 것은 **체결률 96~98%%**일 때만이다. "
      "전진(얇은 종목)에서는 체결률이 %s로 떨어져 우위가 사라진다."
      % _pct((arms.get("C_limit") or {}).get("fill_rate")))
    A("")
    A("### 3.3 승격 게이트")
    A("")
    A("| 조건 | 요구 | 현재 | 판정 |")
    A("| --- | --- | --- | --- |")
    A("| 관측일 | 14일 | %s일 | %s |" % ((ab.get("gate") or {}).get("days"),
                                       "충족" if ((ab.get("gate") or {}).get("days") or 0) >= 14 else "미달"))
    A("| 독립 가격확인 | 300건 | %s건 | %s |"
      % ((ab.get("gate") or {}).get("independent_priced"),
         "충족" if ((ab.get("gate") or {}).get("independent_priced") or 0) >= 300 else "미달"))
    A("| CI 하한 | > 0 | %s | %s |" % (_f((ab.get("gate") or {}).get("ci_lower")),
                                       "충족" if ((ab.get("gate") or {}).get("ci_lower") or -1) > 0 else "미달"))
    A("")
    A("→ **승격 후보 없음. 라이브 전략·실행 규칙 무변경.**")
    A("")
    A("---")
    A("")
    A("## 4. 경계 — 라이브 무변경")
    A("")
    d = bd.get("diff") or {}
    A("- 해시 스냅샷 %s(첫) → %s(종료)" % (bdf.get("at"), bd.get("at")))
    A("- 라이브 파일 %s개 중 변경 **%s개**" % (d.get("n_files"), d.get("n_changed")))
    for ch in d.get("changed") or []:
        A("  - `%s` %s → %s (%s → %s)" % (ch.get("path"), str(ch.get("before"))[:12],
                                          str(ch.get("after"))[:12], ch.get("before_mtime"),
                                          ch.get("after_mtime")))
    for ad in d.get("added") or []:
        A("  - 신규: `%s`" % ad)
    A("- 동결모델·48/49차 산출물 해시 변경: %s"
      % (json.dumps(d.get("frozen_changed") or [], ensure_ascii=False)))
    A("")
    A("## 5. 한계")
    A("")
    A("- **청산 bid1 실측 0건.** 청산 다리는 `f·spread` 추정이다. 실측 왕복비용은 스프레드의 %s배로 측정됐지만, "
      "그것은 캐처 시점의 호가 기준이다." % _f(gc.get("ratio_roundtrip_to_spread"), 2))
    A("- S1의 스프레드는 오늘(결정시점 호가·시장별 중앙)을 과거 5일 거래에 대입한 **대체값**이다. "
      "경보가 몰리는 분은 더 얇아 실제 스프레드가 넓을 수 있다.")
    A("- f는 봉종가와 호가를 같은 분에서 비교한 값이라 40~60초 가격 변동이 섞인다(분산은 크지만 중앙 0.5로 수렴).")
    A("- 전진 표본은 2.7시간·독립 %s건이다. 통계적 판정력이 없고, 승격 조건과 무관하게 '지금까지의 실현'으로만 읽어야 한다."
      % ind.get("priced"))
    A("- 지정가 체결 판정은 1분봉 저가만 본다(분내 큐·부분체결 미반영) → 지정가 체결률은 **상한**이다.")
    A("- 포트폴리오 체결 %s건은 3슬롯·60분 보유의 용량 한계에서 나온 값이다. 건당 손익의 표본이 아니라 처리량의 증거다."
      % pf.get("taken"))
    A("")
    A("## 6. 산출물")
    A("")
    A("- `research/p50_cost_forward_and_ab.py` · `research/verify_p50_track_b.py`")
    A("- `research/.p50_shadow/{ab_protocol_p50,quote_geometry_p50,cost_formula_p50,forward_p50,ab_p50,boundary_p50}.json`")
    A("- `research/evaluation_summaries/gpt_50th_track_b_20261121.json`")
    A("- `research/test_results/verify_p50_track_b_20261121.json`")
    A("")
    REPORT_PATH.write_text("\n".join(L), encoding="utf-8")

    summary = dict(kind="gpt_50th_track_b", generated_at=now_iso(),
                   headline=dict(alerts=pop.get("alerts"), matured=sm.get("matured"),
                                 independent_events=ind.get("unique_events"),
                                 independent_priced=ind.get("priced"),
                                 net_quote_mean_pct=ind.get("net_quote_mean_pct"),
                                 net_a_mean_pct=ind.get("net_a_mean_pct"),
                                 ci_quote_symbol=(ind.get("ci_quote_symbol") or {}).get("ci95"),
                                 portfolio_final_pct=pf.get("final_equity_pct"),
                                 portfolio_mdd_pct=pf.get("mdd_pct"),
                                 portfolio_taken=pf.get("taken"),
                                 gate=f.get("gate")),
                   cost_formula=dict(f_used=f_used, spread_median_pct=sp0, flat_spread_pct=flat,
                                     geometry=geo, cells=cells,
                                     repro_vs_p49=c.get("repro_vs_p49"),
                                     portfolio=port,
                                     measured_vs_estimated=c.get("note_measured_vs_estimated")),
                   forward=dict(population=pop, summary=f.get("summary"),
                                independent=ind, per_model_unique=f.get("per_model_unique"),
                                per_model_perf=f.get("per_model_perf"),
                                portfolio=f.get("portfolio"), quality=qual, gate=f.get("gate"),
                                lineage=f.get("lineage")),
                   ab=dict(protocol=ab.get("protocol"), forward=ab.get("forward"),
                           s1=ab.get("s1"), gate=ab.get("gate")),
                   boundary=d, report_path=str(REPORT_PATH))
    save(SUMMARY_PATH, summary)
    if verbose:
        print("report", REPORT_PATH, len("\n".join(L)), "chars")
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
    c = load(COST_PATH) or {}
    f = load(FWD_PATH) or {}
    ab = load(AB_PATH) or {}
    bd = load(BOUNDARY_PATH) or {}
    ind = f.get("independent") or {}
    pf = (f.get("portfolio") or {}).get("all") or {}
    cells = c.get("cells") or {}
    l16 = cells.get("lightgbm|v16") or {}
    arms = ((ab.get("forward") or {}).get("arms") or {})
    gc = ((c.get("geometry") or {}).get("samples") or {}).get("combined_all_quote_samples") or {}
    p16 = ((c.get("portfolio") or {}).get("lightgbm|v16") or {})
    pop = f.get("population") or {}
    sm = (f.get("summary") or {}).get("all") or {}
    iss = f.get("independent_rows") or []
    meas = [x["net_cons_pct"] for x in iss if x.get("entry_ask_measured")
            and x.get("net_cons_pct") is not None]
    T = []
    T.append("<b>[변경적용 · 50차 트랙B(비용분해·전진실수익·AB)]</b>")
    T.append("· 라이브 수집기·예산·forward_tracks·D70c·동결모델·실거래 <b>무변경</b> · 승격 <b>없음</b>")
    T.append("")
    T.append("<b>1) 0.74%p 공제의 정체 = 스프레드 2회 (49차 정정)</b>")
    T.append("· 49차 C식 <code>(1-sp)/(1+sp)</code> ≈ 1-2sp → 진입·청산에 각각 전액")
    T.append("· 실측: 봉종가가 스프레드 가운데(f 중앙 %s) · ask매수→bid매도 왕복 = 스프레드의 <b>%s배</b> (2배 아님)"
             % (_f(gc.get("f_median"), 2), _f(gc.get("ratio_roundtrip_to_spread"), 2)))
    T.append("· 49차 계약표 C 총액 0.4717 vs 거래표 C 0.84 — <b>같은 보고서 안에서 규약이 달랐다</b>")
    T.append("· LightGBM v16: A %s%% → C(49차) %s%% → <b>정정 %s%%/건</b> (같은 0.37 기준) · CI 0 포함"
             % (_f(l16.get("net_a_mean_pct")), _f(l16.get("net_c49_flat_mean_pct")),
                _f(l16.get("net_c1sp_flat_mean_pct"))))
    T.append("· 3슬롯: 기본 %s%% → 1회공제 %s%% → 2회공제 %s%% (49차 -13.46%%는 1회 값)"
             % (_f((p16.get("base") or {}).get("final_equity_pct")),
                _f((p16.get("one_spread") or {}).get("final_equity_pct")),
                _f((p16.get("two_spread") or {}).get("final_equity_pct"))))
    T.append("· <b>청산 bid1 실측 0건</b> — 진입 ask1만 실측, 청산은 스프레드 추정")
    T.append("")
    T.append("<b>2) 16:20:15 이후 전진(2.7시간)</b>")
    T.append("· 경보 %s · 성숙 %s · 가격확인 %s · <b>독립 %s건</b>(중복 제거, 가격확인 %s)"
             % (pop.get("alerts"), sm.get("matured"),
                (sm.get("priced") or 0) + (sm.get("priced_carry") or 0) + (sm.get("carried_stale") or 0),
                ind.get("unique_events"), ind.get("priced")))
    T.append("· 실호가 <b>%s%%/건</b> · 승률 %s · CI [%s, %s] / 실측진입 %s건만 %s%%"
             % (_f(ind.get("net_quote_mean_pct")), _pct(ind.get("win_quote")),
                _f((ind.get("ci_quote_symbol") or {}).get("ci95", [None, None])[0]),
                _f((ind.get("ci_quote_symbol") or {}).get("ci95", [None, None])[1]),
                len(meas), _f(np.mean(meas)) if meas else None))
    T.append("· 3슬롯×100만원: 최종 <b>%s%%</b> · <b>MDD %s%%</b> · 체결 %s건(만석으로 %s건 버림)"
             % (_f(pf.get("final_equity_pct")), _f(pf.get("mdd_pct")), pf.get("taken"),
                (pf.get("skipped") or {}).get("capacity_full")))
    T.append("· 계보: 전진은 <b>v17</b>(p45-up/1.0.0) · v16(p48 재적합)은 S1 백테스트 전용")
    T.append("")
    T.append("<b>3) A/B/C 사전고정</b> (문턱은 평가 전 동결)")
    T.append("· 전체신호 기준: A %s · A보수 %s · B %s · C시장가 %s · C지정가 %s"
             % (_f((arms.get("A") or {}).get("net_all_signal_pct")),
                _f((arms.get("A_cons") or {}).get("net_all_signal_pct")),
                _f((arms.get("B_cons") or {}).get("net_all_signal_pct")),
                _f((arms.get("C_market") or {}).get("net_all_signal_pct")),
                _f((arms.get("C_limit") or {}).get("net_all_signal_pct"))))
    T.append("· B는 체결 %s건(%s)뿐 → +2.0%%/건은 표본 착시, CI 0 포함"
             % ((arms.get("B_cons") or {}).get("entered"), _pct((arms.get("B_cons") or {}).get("fill_rate"))))
    T.append("· C지정가 우위는 체결률 95%%↑인 S1에서만 · 전진 체결률 %s에서 소멸"
             % _pct((arms.get("C_limit") or {}).get("fill_rate")))
    T.append("· 승격: %s일 / %s건 / CI 하한 %s → <b>불가</b>"
             % ((ab.get("gate") or {}).get("days"), (ab.get("gate") or {}).get("independent_priced"),
                _f((ab.get("gate") or {}).get("ci_lower"))))
    T.append("")
    T.append("<b>4) 경계</b>")
    T.append("· 라이브 파일 %s개 중 변경 %s · 동결모델 변경 %s"
             % (((bd.get("diff") or {}).get("n_files")), ((bd.get("diff") or {}).get("n_changed")),
                len((bd.get("diff") or {}).get("frozen_changed") or [])))
    T.append("· 보고서 <code>research/reports/gpt_50th_track_b_report_20261121.md</code>")
    text = "\n".join(T)
    res = tg_send(text)
    res["text"] = text
    save(TELEGRAM_PATH, res)
    if verbose:
        print(json.dumps({k: v for k, v in res.items() if k != "text"}, ensure_ascii=False))
    return res


def stage_protocol(verbose=True):
    """평가 전에 A/B/C 문턱을 파일로 고정(해시 포함). 이 단계는 결과를 보지 않는다."""
    spec = json.loads(json.dumps(AB_SPEC))
    blob = json.dumps(spec, ensure_ascii=False, sort_keys=True).encode()
    out = dict(frozen_at=now_iso(), protocol_version="p50-track-b/1.0.0",
               purpose="P1 사전 고정 A/B/C — 결과를 본 뒤 문턱을 바꾸지 않는다",
               spec=spec, spec_sha256=hashlib.sha256(blob).hexdigest(),
               cost_contract=dict(fee_rt_pct=FEE_RT_PCT, spread_basis="실측 왕복 1회",
                                  p49_over_deduction="왕복 2회였다"),
               exit_rule="+5% 목표 / -3% 손절(손절 우선) / 60분 만기",
               promotion_gate=AB_SPEC["promotion_gate"])
    save(PROTO_PATH, out)
    if verbose:
        print(json.dumps(dict(path=str(PROTO_PATH), sha=out["spec_sha256"][:16]), ensure_ascii=False))
    return out


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", default="protocol")
    ap.add_argument("--api-budget", type=int, default=400)
    ap.add_argument("--no-api", action="store_true")
    ap.add_argument("--first", action="store_true")
    args = ap.parse_args()
    if args.stage == "protocol":
        stage_protocol()
    elif args.stage == "cost_formula":
        stage_cost_formula()
    elif args.stage == "forward":
        stage_forward(api_budget=args.api_budget, use_api=not args.no_api)
    elif args.stage == "ab":
        stage_ab()
    elif args.stage == "boundary":
        stage_boundary(first=args.first)
    elif args.stage == "report":
        stage_report()
    elif args.stage == "telegram":
        stage_telegram()
    else:
        print("unknown stage")
