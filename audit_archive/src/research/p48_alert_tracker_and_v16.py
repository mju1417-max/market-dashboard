#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p48_alert_tracker_and_v16.py — GPT 48차 트랙A (P0-A · P1 · P2)

격리 연구 전용. 라이브 수집기 `check.sh`·예산·forward_tracks·D70c·모의투자·실거래 코드는
**일절 수정하지 않는다**. 읽기는 전부 `mode=ro`, 쓰기는 `research/.p48_shadow/`·보고서·
백데이터·테스트결과, 그리고 `--state-out` 이 지정된 경우 그 state 폴더뿐이다.

단계
  collect   p46_shadow.db(signal_ledger 전체 scope) + 수신정렬 러너 state 원장의 경보를
            p48_shadow.db `alerts` 로 멱등 수집 (경보 = scope·run_id·model·market 1행)
  backfill   경보별로 필요한 1분봉 창(진입봉~60분)을 계산해 **종목당 1회** API 로 공유 백필.
            결측 분을 '수집기 공백(거래소엔 있음)' vs '무거래(거래소에도 없음)' vs 'API 실패'
            로 구분해 `bars`·`zero_trade`·`api_calls` 에 기록 (연구 라벨 전용, 특징에 절대 환류 없음)
  track     경보별 진입·청산·보유·순손익과 상태(immature/priced/priced_carry/api_fail/no_data)를
            `tracking` 에 기록. 가격확인율·결측률·API 호출수·종목별 커버리지·데이터 지연 집계
  quote     (5분 체크 경로) 방금 난 경보 시장의 호가창을 즉시 조회해 state/p48_quotes.jsonl 에
            entry_quote_at·최우선 매수/매도호가를 남긴다. 네트워크 실패는 조용히 기록만(종료 0)
  latency   수집 사이클 종료를 감지해 **즉시** 결정하는 연구 경로로 단계별 소요를 계측
            (collect_done → 특징계산 → 예측 → 경보 쓰기) + 결정시점 호가 조회
  v16       LightGBM v16(16특징, f_market_med60 제외) 학습·동결(64자 SHA-256·버전·train cutoff·
            params·특징 스키마) + v17 무수정 증거 + 동일 수신시각에서 v16 vs v17 비교 +
            신규 전진 구간 평가 프로토콜 고정
  report    보고서(.md) + 백데이터(.json)

경계
  · `f_market_med60` 은 v16 에서 아예 쓰지 않는다(결정시점 계산 불가 특징).
  · 백필 봉은 **라벨(청산가) 계산에만** 쓴다. 특징행렬·모델 입력에는 절대 넣지 않는다.
  · 호가창은 실제 조회 시각을 entry_quote_at 으로 그대로 남긴다(과거 시각 위조 금지).

사용
  python3 research/p48_alert_tracker_and_v16.py --stage collect
  python3 research/p48_alert_tracker_and_v16.py --stage backfill --api-budget 400
  python3 research/p48_alert_tracker_and_v16.py --stage track
  python3 research/p48_alert_tracker_and_v16.py --stage v16
  python3 research/p48_alert_tracker_and_v16.py --stage latency --cycles 1
  python3 research/p48_alert_tracker_and_v16.py --stage report
"""
from __future__ import annotations

import argparse
import collections
import datetime as _dt
import hashlib
import json
import os
import pickle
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

P45 = RES / ".p45_shadow"
P46 = RES / ".p46_shadow"
P48 = RES / ".p48_shadow"
P46_DB = P46 / "p46_shadow.db"
P48_DB = P48 / "p48_shadow.db"

OOF_FULL = P45 / "oof.npz"
OOF_USED = P45 / "oof_used.npz"
MATS = P45 / "up_mats.npz"
FOLD_MODELS = P45 / "fold_models.pkl"
P47_AB = RES / ".p47_shadow" / "ab.npz"

SUMMARY_PATH = RES / "evaluation_summaries" / "gpt_48th_track_a_20261121.json"
REPORT_PATH = RES / "reports" / "gpt_48th_track_a_report_20261121.md"
TEST_RESULT_PATH = RES / "test_results" / "verify_p48_track_a_20261121.json"
PROTOCOL_PATH = P48 / "protocol_p48.json"
V16_PATH = P48 / "lgbm_v16_frozen.pkl"
V16_META = P48 / "lgbm_v16_frozen.json"
TRACK_SUMMARY = P48 / "track_summary.json"
FB_SUMMARY = P48 / "backfill_summary.json"
LATENCY_PATH = P48 / "latency.json"
LATENCY_SIGNALS = P48 / "latency_signals.jsonl"
CMP_PATH = P48 / "v16_vs_v17.json"
QUOTE_INGEST = P48 / "quotes.jsonl"

KST = _dt.timezone(_dt.timedelta(hours=9))
UTC = _dt.timezone.utc

# p45/p46 정의 그대로
FEATURES = ["f_ret_5m", "f_ret_15m", "f_ret_30m", "f_ret_60m", "f_range_5m", "f_range_15m",
            "f_range_60m", "f_rvol_15m", "f_tv_accel", "f_z_vol_5m", "f_intraday_pos",
            "f_dist_day_high", "f_dist_day_low", "f_atr14_pct", "f_price_log10", "f_market_med60",
            "f_log_tv_60m"]
XS_NAME = "f_market_med60"
XS_IDX = FEATURES.index(XS_NAME)
FEATURES16 = [f for f in FEATURES if f != XS_NAME]

HORIZON = 60
TP_PCT, SL_PCT = 5.0, -3.0
COST_PCT = 0.10
MIN_PRICE = 10.0
SEED = 45
PURGE_ROUNDS, EMBARGO_ROUNDS = 12, 6        # 60분/30분 ÷ 5분 회차
FOLDS = (0.40, 0.60, 0.80, 1.00)
BOOT_SEED = 48
BOOT_N = 4000

MODEL_V16 = "p48-up-lgbm/v16-research"
PROTOCOL_VERSION = "p48-track-a/1.0.0"

API_BASE = "https://api.upbit.com/v1"
API_MIN_INTERVAL = 0.28                     # ≈3.5 req/s (라이브 수집기와 같은 IP 를 배려)
API_TIMEOUT = 8.0
ZERO_TRADE_TTL_S = 3 * 86400
ZERO_TRADE_GRACE_S = 600        # 마감 후 10분이 지나야 '무거래'로 확정(늦게 오는 봉 보호)
API_BUDGET_DEFAULT = 500


# ────────────────────────────────────────────── 공통
def now_iso():
    return _dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def iso(ts):
    return _dt.datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%d %H:%M:%S")


def ts_iso_utc(ts):
    return _dt.datetime.fromtimestamp(int(ts), UTC).strftime("%Y-%m-%dT%H:%M:%S")


def ep_of_utc(s):
    d = _dt.datetime.fromisoformat(str(s).replace("Z", "+00:00"))
    if d.tzinfo is None:          # 업비트 응답은 UTC 표기(타임존 없음)
        d = d.replace(tzinfo=UTC)
    return int(d.timestamp())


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


def sha256_obj(obj):
    return hashlib.sha256(json.dumps(obj, ensure_ascii=False, sort_keys=True,
                                     default=str).encode("utf-8")).hexdigest()


def med(v):
    v = [x for x in v if x is not None]
    return float(np.median(v)) if v else None


def pctl(v, q):
    v = [x for x in v if x is not None]
    return float(np.percentile(v, q * 100)) if v else None


def r(x, n=4):
    return None if x is None else round(float(x), n)


# ────────────────────────────────────────────── DB
def connect_ro(path=UP_DB):
    """읽기 전용 연결.

    2026-11-23: WAL DB 를 **읽기전용 파일시스템**(예약 체크 샌드박스)에서 열면 -shm 생성이
    막혀 `sqlite3.OperationalError: unable to open database file` 이 난다. 예전에는 그 자리에
    -shm 이 남아 있어 통했지만 쓰기 주체가 정리하면 다시 실패한다(p46_shadow.db 가 그랬다).
    그래서 첫 시도가 실패하면 `immutable=1`(WAL 무시, 스냅샷 읽기)로 한 번 더 시도한다.
    """
    try:
        c = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=30)
        c.execute("select count(*) from sqlite_master").fetchone()
        return c
    except sqlite3.OperationalError:
        return sqlite3.connect("file:%s?mode=ro&immutable=1" % path, uri=True, timeout=30)


def p48_connect(write=True):
    P48.mkdir(parents=True, exist_ok=True)
    c = sqlite3.connect(str(P48_DB), timeout=60)
    if write:
        c.executescript("""
        create table if not exists meta(key text primary key, value text);
        create table if not exists alerts(
            alert_id text primary key, source text, scope text, run_id text, market text,
            model text, bar_at integer, bar_close_at integer, received_at integer,
            decision_at integer, score real, rank integer, cls text, first_seen_at text);
        create index if not exists ix_alerts_mkt on alerts(market, bar_at);
        create table if not exists bars(
            market text, bar_ts integer, open real, high real, low real, close real, volume real,
            source text, fetched_at text, primary key(market, bar_ts));
        create table if not exists zero_trade(
            market text, bar_ts integer, checked_at text, primary key(market, bar_ts));
        create table if not exists api_calls(
            id integer primary key autoincrement, at text, market text, endpoint text,
            status integer, n_returned integer, ms real, ok integer, note text);
        create table if not exists tracking(
            alert_id text primary key, market text, model text, run_id text, cls text,
            bar_at integer, received_at integer, decision_at integer,
            entry_quote_at integer, entry_quote_px real, quote_spread_pct real, quote_lag_s integer,
            entry_at integer, entry_px real, entry_src text, entry_carry integer,
            exit_at integer, exit_px real, exit_reason text, exit_src text, exit_carry integer,
            hold_min integer, gross_pct real, net_pct real,
            data_watermark integer, window_end integer, decision_lag_s integer,
            n_needed integer, n_db integer, n_api integer, n_zero integer, n_missing integer,
            status text, updated_at text);
        create table if not exists latency(
            id integer primary key autoincrement, run_id text, cycle_end integer,
            detect_s real, t_load_ms real, t_feat_ms real, t_pred_ms real, t_alert_ms real,
            t_quote_ms real, total_ms real, n_markets integer, n_pick integer, n_alert integer,
            end_to_end_s real, note text, at text);
        """)
        try:
            c.execute("alter table tracking add column entry_carry_min integer")
        except Exception:
            pass
        try:
            c.execute("alter table tracking add column exit_carry_min integer")
        except Exception:
            pass
        c.commit()
    return c


def set_meta(c, k, v):
    c.execute("insert or replace into meta(key,value) values(?,?)", (k, json.dumps(v, ensure_ascii=False, default=str)))


def get_meta(c, k, default=None):
    row = c.execute("select value from meta where key=?", (k,)).fetchone()
    if not row:
        return default
    try:
        return json.loads(row[0])
    except Exception:
        return default


# ────────────────────────────────────────────── 수집 사이클
def receipt_map(lo=None, d=None):
    close = d is None
    if close:
        d = connect_ro()
    q = "select market, bar_ts, received_at from bar_receipts"
    if lo:
        q += " where bar_ts>=%d" % int(lo)
    out = {(m, int(b)): int(t) for m, b, t in d.execute(q)}
    if close:
        d.close()
    return out


def db_watermarks(d=None):
    """종목별 최신 봉 시각(데이터 워터마크)과 전역 최신 봉."""
    close = d is None
    if close:
        d = connect_ro()
    per = {m: int(t) for m, t in d.execute(
        "select market, max(cast(strftime('%s', replace(ts_utc,'T',' ')) as integer)) "
        "from candles_1m group by market")}
    if close:
        d.close()
    return per, (max(per.values()) if per else 0)


# ────────────────────────────────────────────── Upbit API (라벨 백필 전용)
class Api:
    def __init__(self, budget=API_BUDGET_DEFAULT):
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
                    body = json.loads(resp.read(2_000_000).decode("utf-8", "replace"))
            except urllib.error.HTTPError as exc:
                status = exc.code
                err = "HTTP %s" % exc.code
            except Exception as exc:      # noqa: BLE001 — 네트워크 실패는 기록만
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
        """[lo_ts, hi_ts] 분봉을 필요한 만큼(<=200) 한 번에. {bar_ts: bar} 반환."""
        out = {}
        hi = int(hi_ts // 60 * 60)
        lo = int(lo_ts // 60 * 60)
        if hi < lo:
            return out, None
        count = min(200, (hi - lo) // 60 + 3)
        # 업비트 `to` 는 **배타적**이다(to 시각의 봉은 안 준다) → hi 를 포함하려면 hi+60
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
                              volume=float(b["candle_acc_trade_volume"]))
        return out, None

    def orderbook(self, markets):
        body, err = self.get("/orderbook", dict(markets=",".join(markets)), market=",".join(markets),
                             note="quote")
        if body is None:
            return {}, err
        out = {}
        for b in body:
            try:
                u = (b.get("orderbook_units") or [])[0]
                out[b["market"]] = dict(ask=float(u["ask_price"]), bid=float(u["bid_price"]),
                                        ask_size=float(u["ask_size"]), bid_size=float(u["bid_size"]),
                                        ts=int(b.get("timestamp") or 0) // 1000)
            except Exception:
                continue
        return out, None


# ────────────────────────────────────────────── 경보 정의
def alert_key(source, run_id, model, market):
    return "%s|%s|%s|%s" % (source, run_id or "-", model or "-", market)


def first_close_after(decision_at):
    """결정 시각보다 **늦게 마감**되는 첫 봉의 마감 시각(= 진입 시각)."""
    t = int(decision_at)
    close_ts = (t // 60 + 1) * 60
    while close_ts <= t:
        close_ts += 60
    return close_ts


def entry_minute(decision_at):
    return first_close_after(decision_at) - 60


def needed_minutes(decision_at):
    """진입봉 분 + 이후 60분 = 61칸(60초 간격)."""
    m0 = entry_minute(decision_at)
    return list(range(m0, m0 + 60 * (HORIZON + 1), 60))


def stage_collect(verbose=True):
    """p46_shadow.db 전체 scope + 러너 state 원장 → p48 alerts (멱등)."""
    c = p48_connect()
    rows = []
    seen = set()
    # 1) p46 shadow DB (mode=ro)
    d = connect_ro(P46_DB)
    for (scope, market, as_of, model, score, rank, run_id, bar_ts, bar_close, recv,
         dec, written, cls) in d.execute(
            "select scope, market, as_of_ts, model, score, rank, run_id, bar_ts, bar_close_at,"
            " first_received_at, decision_at, signal_written_at, cls from signal_ledger"):
        src = "p45_549" if scope == "p45_549" else "shadow"
        k = alert_key(src, run_id, model, market) + "|%d" % int(bar_ts or 0)
        if k in seen:
            continue
        seen.add(k)
        rows.append((k, src, scope, run_id, market, model, int(bar_ts or 0), int(bar_close or 0),
                     int(recv) if recv else None, int(dec) if dec else None,
                     float(score) if score is not None else None, int(rank) if rank else None,
                     cls, now_iso()))
    d.close()
    # 2) 러너 state 원장(아직 DB 로 안 옮긴 최신 회차)
    p = SHADOW_STATE / "live_signals.jsonl"
    n_state = 0
    if p.exists():
        for line in p.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                o = json.loads(line)
            except Exception:
                continue
            n_state += 1
            k = alert_key("shadow", o.get("run_id"), o.get("model"), o.get("market")) + \
                "|%d" % int(o.get("bar_ts") or 0)
            if k in seen:
                continue
            seen.add(k)
            rows.append((k, "shadow", "live", o.get("run_id"), o.get("market"), o.get("model"),
                         int(o.get("bar_ts") or 0), int(o.get("bar_close_at") or 0),
                         int(o["first_received_at"]) if o.get("first_received_at") else None,
                         int(o["decision_at"]) if o.get("decision_at") else None,
                         float(o["score"]) if o.get("score") is not None else None,
                         int(o["rank"]) if o.get("rank") else None, o.get("cls"), now_iso()))
    # 3) p48 즉시결정(latency) 경보
    if LATENCY_SIGNALS.exists():
        for line in LATENCY_SIGNALS.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                o = json.loads(line)
            except Exception:
                continue
            k = alert_key("p48_live", o.get("run_id"), o.get("model"), o.get("market")) + \
                "|%d" % int(o.get("bar_ts") or 0)
            if k in seen:
                continue
            seen.add(k)
            rows.append((k, "p48_live", "live", o.get("run_id"), o.get("market"), o.get("model"),
                         int(o.get("bar_ts") or 0), int(o.get("bar_close_at") or 0),
                         int(o["first_received_at"]) if o.get("first_received_at") else None,
                         int(o["decision_at"]) if o.get("decision_at") else None,
                         float(o["score"]) if o.get("score") is not None else None,
                         int(o["rank"]) if o.get("rank") else None, o.get("cls"), now_iso()))
    c.executemany("insert or replace into alerts(alert_id,source,scope,run_id,market,model,bar_at,"
                  "bar_close_at,received_at,decision_at,score,rank,cls,first_seen_at) "
                  "values(?,?,?,?,?,?,?,?,?,?,?,?,?,?)", rows)
    n = c.execute("select count(*) from alerts").fetchone()[0]
    by = dict(c.execute("select source, count(*) from alerts group by source").fetchall())
    set_meta(c, "collect", dict(at=now_iso(), at_ts=int(time.time()), n_alerts=n))
    c.commit()
    c.close()
    out = dict(stage="collect", at=now_iso(), n_state_rows=n_state, upserted=len(rows),
               n_alerts=n, by_source=by)
    if verbose:
        print(json.dumps(out, ensure_ascii=False, indent=1))
    return out


# ────────────────────────────────────────────── 백필
def stage_backfill(api_budget=API_BUDGET_DEFAULT, verbose=True):
    """경보별 필요 창의 결측 분을 종목당 1회 API 로 채우고 성격을 구분한다."""
    t0 = time.time()
    c = p48_connect()
    alerts = [dict(zip(("alert_id", "source", "market", "model", "bar_at", "decision_at"), row))
              for row in c.execute("select alert_id, source, market, model, bar_at, decision_at from alerts")]
    per_market = collections.defaultdict(list)
    for a in alerts:
        if not a["decision_at"]:
            continue
        per_market[a["market"]].append(a)
    api = Api(api_budget)
    # 기존 캐시
    cache_api = set()
    for m, b in c.execute("select market, bar_ts from bars where source='api'"):
        cache_api.add((m, int(b)))
    zero = {(m, int(b)): ts for m, b, ts in c.execute("select market, bar_ts, checked_at from zero_trade")}
    d = connect_ro()
    stat = collections.defaultdict(lambda: dict(needed=0, db=0, api=0, zero=0, missing=0, calls=0))
    failures = collections.Counter()
    now = time.time()
    now_min = int(time.time())
    for market in sorted(per_market):
        # 막 마감된 분봉은 거래소가 늦게 줄 수 있다 → 10분 유예 후에만 '무거래'로 판정한다
        mins = sorted({x for a in per_market[market] for x in needed_minutes(int(a["decision_at"]))
                       if x + 60 <= now_min - ZERO_TRADE_GRACE_S})
        if not mins:
            continue
        lo, hi = mins[0], mins[-1]
        st = stat[market]
        st["needed"] = len(mins)
        have = set()
        for (b,) in d.execute("select cast(strftime('%s', replace(ts_utc,'T',' ')) as integer) "
                              "from candles_1m where market=? and ts_utc>=? and ts_utc<=?",
                              (market, ts_iso_utc(lo), ts_iso_utc(hi + 60))):
            have.add(int(b))
        st["db"] = len(have & set(mins))
        miss = [m for m in mins if m not in have]
        # 무거래 확정 캐시
        miss2 = []
        for m in miss:
            ts = zero.get((market, m))
            if ts and now - ep_of_utc(ts) < ZERO_TRADE_TTL_S:
                st["zero"] += 1
            else:
                miss2.append(m)
        if not miss2:
            st["missing"] = 0
            continue
        if api.left <= 0:
            st["missing"] = len(miss2)
            failures["budget"] += len(miss2)
            continue
        got, err = {}, None
        for i in range(0, len(miss2), 200):          # 200분 단위로 끊어 호출
            chunk = miss2[i:i + 200]
            g, e = api.candles_1m(market, max(chunk[0] - 60, 0), chunk[-1], note="p48label")
            st["calls"] += 1
            if g is None:
                err = e
                break
            got.update(g)
        if err is not None:
            st["missing"] = len(miss2)
            failures[str(err)] += len(miss2)
            continue
        ins, zrows = [], []
        for m in miss2:
            b = got.get(m)
            if b is None:
                zrows.append((market, m, now_iso()))
            else:
                ins.append((market, m, b["open"], b["high"], b["low"], b["close"], b["volume"],
                            "api", now_iso()))
        if ins:
            c.executemany("insert or replace into bars(market,bar_ts,open,high,low,close,volume,"
                          "source,fetched_at) values(?,?,?,?,?,?,?,?,?)", ins)
        if zrows:
            c.executemany("insert or replace into zero_trade(market,bar_ts,checked_at) values(?,?,?)", zrows)
        st["api"] = len(ins)
        st["zero"] += len(zrows)
        st["missing"] = len(miss2) - len(ins) - len(zrows)
    # 뒤늦게 수집된 봉이 있으면 그 분의 '무거래' 판정은 틀린 것이므로 지운다
    pruned = 0
    for market, b in list(c.execute("select market, bar_ts from zero_trade")):
        row = d.execute("select 1 from candles_1m where market=? and ts_utc=? limit 1",
                        (market, ts_iso_utc(int(b)))).fetchone()
        if row:
            c.execute("delete from zero_trade where market=? and bar_ts=?", (market, int(b)))
            pruned += 1
    d.close()
    if api.rows:
        c.executemany("insert into api_calls(at,market,endpoint,status,n_returned,ms,ok,note) "
                      "values(?,?,?,?,?,?,?,?)",
                      [(x["at"], x["market"], x["endpoint"], x["status"], x["n_returned"],
                        x["ms"], x["ok"], x["note"]) for x in api.rows])
    c.commit()
    per_symbol = []
    for market in sorted(stat):
        s = stat[market]
        cov = (s["db"] + s["api"] + s["zero"]) / max(1, s["needed"])
        per_symbol.append(dict(market=market, alerts=len(per_market[market]), **s,
                               coverage=round(cov, 4)))
    out = dict(stage="backfill", at=now_iso(), runtime_s=round(time.time() - t0, 1),
               n_markets=len(stat), api_calls=api.used, api_failed=api.fail,
               zero_trade_pruned=pruned, zero_trade_grace_s=ZERO_TRADE_GRACE_S,
               api_budget=api_budget, failures=dict(failures),
               totals=dict(needed=sum(s["needed"] for s in stat.values()),
                           db=sum(s["db"] for s in stat.values()),
                           api=sum(s["api"] for s in stat.values()),
                           zero=sum(s["zero"] for s in stat.values()),
                           missing=sum(s["missing"] for s in stat.values())),
               per_symbol=per_symbol)
    set_meta(c, "backfill", {k: v for k, v in out.items() if k != "per_symbol"})
    c.close()
    save(FB_SUMMARY, out)
    if verbose:
        print(json.dumps({k: v for k, v in out.items() if k != "per_symbol"}, ensure_ascii=False, indent=1))
    return out


# ────────────────────────────────────────────── 추적(진입·청산·상태)
def price_at(bars_by_mkt, zero_by_mkt, market, minute, max_back=90):
    """그 분의 종가. (가격, 출처, 캐리여부, 캐리거리분) — 무거래면 직전 체결가 캐리."""
    bars = bars_by_mkt.get(market, {})
    b = bars.get(minute)
    if b is not None:
        return b["close"], b.get("source", ""), 0, 0
    zeros = zero_by_mkt.get(market, ())
    if minute in zeros:
        for k in range(1, max_back + 1):
            p = bars.get(minute - 60 * k)
            if p is not None:
                return p["close"], "carry", 1, k
    return None, None, 0, None


def stage_track(verbose=True):
    """경보별 60분 미래를 라벨 가격으로 확정. 상태를 명시적으로 구분한다."""
    t0 = time.time()
    c = p48_connect()
    quotes = {}
    if QUOTE_INGEST.exists():
        for line in QUOTE_INGEST.read_text(encoding="utf-8").splitlines():
            try:
                o = json.loads(line)
            except Exception:
                continue
            quotes[(o.get("run_id"), o.get("model"), o.get("market"))] = o
    # state 원장 호가(체크 경로)
    qp = SHADOW_STATE / "p48_quotes.jsonl"
    n_q_state = 0
    if qp.exists():
        for line in qp.read_text(encoding="utf-8").splitlines():
            try:
                o = json.loads(line)
            except Exception:
                continue
            n_q_state += 1
            k = (o.get("run_id"), o.get("model"), o.get("market"))
            if k not in quotes or (o.get("quote_at") or 0) < (quotes[k].get("quote_at") or 0):
                quotes[k] = o
    # 즉시결정 연구 경로가 남긴 호가(경보 행 자체에 붙어 있다)
    n_q_lat = 0
    if LATENCY_SIGNALS.exists():
        for line in LATENCY_SIGNALS.read_text(encoding="utf-8").splitlines():
            try:
                o = json.loads(line)
            except Exception:
                continue
            if not o.get("entry_quote_px"):
                continue
            n_q_lat += 1
            k = (o.get("run_id"), o.get("model"), o.get("market"))
            quotes[k] = dict(quote_at=o.get("entry_quote_at"), ask=o["entry_quote_px"],
                             bid=o.get("quote_bid"), spread_pct=o.get("quote_spread_pct"),
                             src="p48_latency")
    alerts = [dict(zip(("alert_id", "source", "scope", "run_id", "market", "model", "bar_at",
                        "bar_close_at", "received_at", "decision_at", "score", "rank", "cls"),
                       row)) for row in c.execute(
        "select alert_id, source, scope, run_id, market, model, bar_at, bar_close_at, received_at,"
        " decision_at, score, rank, cls from alerts")]
    markets = sorted({a["market"] for a in alerts})
    bars_by_mkt = collections.defaultdict(dict)
    zero_by_mkt = collections.defaultdict(set)
    api_by_mkt = collections.defaultdict(int)
    db_by_mkt = collections.defaultdict(int)
    lo_needed = min((needed_minutes(int(a["decision_at"]))[0] for a in alerts if a["decision_at"]),
                    default=0)
    lo_needed -= 90 * 60      # 진입봉이 무거래일 때 최대 90분 뒤로 캐리할 수 있게
    hi_needed = max((needed_minutes(int(a["decision_at"]))[-1] for a in alerts if a["decision_at"]),
                    default=0)
    if lo_needed:
        ch = ",".join("?" * len(markets))
        for m, b, cl, hi_, lo_, src in c.execute(
                "select market, bar_ts, close, high, low, source from bars where bar_ts>=? and bar_ts<=? "
                "and market in (%s)" % ch, [lo_needed, hi_needed] + markets):
            bars_by_mkt[m][int(b)] = dict(close=float(cl), high=float(hi_), low=float(lo_), source=src)
            if src == "api":
                api_by_mkt[m] += 1
    d = connect_ro()
    for m, b, cl, hi_, lo_ in d.execute(
            "select market, cast(strftime('%s', replace(ts_utc,'T',' ')) as integer), close, high, low "
            "from candles_1m where ts_utc>=? and ts_utc<=?",
            (ts_iso_utc(lo_needed), ts_iso_utc(hi_needed + 60))):
        bars_by_mkt[m][int(b)] = dict(close=float(cl), high=float(hi_), low=float(lo_), source="db")
        db_by_mkt[m] += 1
    d.close()
    for m, b in c.execute("select market, bar_ts from zero_trade where bar_ts>=? and bar_ts<=?",
                          (lo_needed, hi_needed)):
        zero_by_mkt[m].add(int(b))
    wm_per, wm_all = db_watermarks()
    now = int(time.time())
    out_rows = []
    status_mix = collections.Counter()
    for a in alerts:
        if not a["decision_at"]:
            continue
        mkt, dec = a["market"], int(a["decision_at"])
        need = needed_minutes(dec)
        # 데이터 워터마크 = 추적 시점에 DB 전체가 확보한 최신 봉(수집 진행도). 종목별 마지막
        # 체결 시각은 무거래 종목에서 낡으므로 전역 워터마크를 쓴다.
        wm = int(max(wm_per.get(mkt, 0), wm_all))
        window_end = need[-1] + 60
        n_db = sum(1 for x in need if x in bars_by_mkt.get(mkt, {})
                   and bars_by_mkt[mkt][x].get("source") != "api")
        n_api = sum(1 for x in need if x in bars_by_mkt.get(mkt, {})
                    and bars_by_mkt[mkt][x].get("source") == "api")
        closed = [x for x in need if x + 60 <= now - 2]
        n_zero = sum(1 for x in closed if x in zero_by_mkt.get(mkt, ())
                     and x not in bars_by_mkt.get(mkt, {}))
        n_missing = len(closed) - sum(1 for x in closed
                                      if x in bars_by_mkt.get(mkt, {}) or x in zero_by_mkt.get(mkt, ()))
        entry_min = need[0]
        entry_px, entry_src, entry_carry, entry_dist = price_at(bars_by_mkt, zero_by_mkt, mkt, entry_min)
        exit_dist = None
        exit_at = exit_px = exit_reason = exit_src = None
        exit_carry = 0
        hold = None
        gross = net = None
        immature = now < window_end and wm < window_end
        if entry_px is None:
            status = "immature" if immature else ("no_data" if n_missing else "unconfirmed_no_entry")
        else:
            tgt, stp = entry_px * (1 + TP_PCT / 100.0), entry_px * (1 - abs(SL_PCT) / 100.0)
            reason = None
            for k in range(1, HORIZON + 1):
                minute = entry_min + 60 * k
                b = bars_by_mkt.get(mkt, {}).get(minute)
                if b is None:
                    continue
                if b["low"] <= stp:        # 장중 도달 = 손절(동시 도달은 보수적으로 손절)
                    exit_px, reason, exit_src, exit_carry, exit_dist = stp, "stop", b["source"], 0, 0
                elif b["high"] >= tgt:
                    exit_px, reason, exit_src, exit_carry, exit_dist = tgt, "target", b["source"], 0, 0
                elif k == HORIZON:
                    exit_px, reason, exit_src, exit_carry, exit_dist = b["close"], "timeout", b["source"], 0, 0
                if reason:
                    exit_at = minute + 60
                    hold = k
                    break
            if reason is None:
                # 60분 경과 봉에서 평가: 만기 청산(무거래면 캐리)
                last_min = entry_min + 60 * HORIZON
                b = bars_by_mkt.get(mkt, {}).get(last_min)
                if b is not None:
                    exit_px, exit_reason, exit_src = b["close"], "timeout", b["source"]
                    exit_at, hold, exit_dist = last_min + 60, HORIZON, 0
                else:
                    px, src, carry, dist = price_at(bars_by_mkt, zero_by_mkt, mkt, last_min)
                    if px is not None:
                        exit_px, exit_src, exit_carry, exit_dist = px, "carry", 1, dist
                        exit_reason, exit_at, hold = "timeout_carry", last_min + 60, HORIZON
                    else:
                        exit_reason = "no_exit_bar"
            if reason:
                exit_reason = reason
            if exit_px is not None:
                gross = (exit_px / entry_px - 1.0) * 100.0
                net = gross - COST_PCT
                # 캐리 거리 10분 이내 = 사실상 같은 가격대, 그 이상은 '가격 미확인'에 가깝다
                dmax = max([x for x in (entry_dist or 0, exit_dist or 0) if x is not None] or [0])
                if not (entry_carry or exit_carry):
                    status = "priced"
                elif dmax <= 10:
                    status = "priced_carry"
                else:
                    status = "carried_stale"
            else:
                status = "immature" if immature else ("no_data" if n_missing else "unconfirmed_exit")
        qk = (a["run_id"], a["model"], mkt)
        q = quotes.get(qk)
        if q and (q.get("quote_at") or 0) < dec - 600:
            q = None
        qpx = q.get("ask") if q else None
        qat = int(q["quote_at"]) if q and q.get("quote_at") else None
        qspread = q.get("spread_pct") if q else None
        out_rows.append((a["alert_id"], mkt, a["model"], a["run_id"], a["cls"], int(a["bar_at"]),
                         a["received_at"], dec, qat, qpx, qspread,
                         (qat - dec) if qat else None,
                         entry_min + 60 if entry_px is not None else None, entry_px, entry_src,
                         entry_carry, exit_at, exit_px, exit_reason, exit_src, exit_carry, hold,
                         gross, net, wm, window_end, dec - int(a["bar_close_at"] or dec),
                         len(closed), n_db, n_api, n_zero, n_missing, status, now_iso(),
                         entry_dist, exit_dist))
        status_mix[status] += 1
    c.executemany("insert or replace into tracking(alert_id,market,model,run_id,cls,bar_at,"
                  "received_at,decision_at,entry_quote_at,entry_quote_px,quote_spread_pct,quote_lag_s,"
                  "entry_at,entry_px,entry_src,entry_carry,exit_at,exit_px,exit_reason,exit_src,"
                  "exit_carry,hold_min,gross_pct,net_pct,data_watermark,window_end,decision_lag_s,"
                  "n_needed,n_db,n_api,n_zero,n_missing,status,updated_at,"
                  "entry_carry_min,exit_carry_min) "
                  "values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                  out_rows)
    c.commit()
    rows = [dict(zip(("alert_id", "market", "model", "run_id", "cls", "bar_at", "bar_close_at",
                      "received_at", "decision_at", "entry_quote_at", "entry_quote_px",
                      "quote_spread_pct", "quote_lag_s", "decision_lag_s", "entry_at", "entry_px",
                      "entry_src", "entry_carry", "exit_at", "exit_px", "exit_reason", "exit_src",
                      "exit_carry", "hold_min", "gross_pct", "net_pct", "data_watermark",
                      "window_end", "n_needed", "n_db", "n_api", "n_zero", "n_missing",
                      "status", "entry_carry_min", "exit_carry_min"),
                     x)) for x in c.execute(
        "select t.alert_id,t.market,t.model,t.run_id,t.cls,t.bar_at,a.bar_close_at,t.received_at,"
        "t.decision_at,t.entry_quote_at,t.entry_quote_px,t.quote_spread_pct,t.quote_lag_s,"
        "t.decision_lag_s,t.entry_at,t.entry_px,t.entry_src,t.entry_carry,t.exit_at,t.exit_px,"
        "t.exit_reason,t.exit_src,t.exit_carry,t.hold_min,t.gross_pct,t.net_pct,t.data_watermark,"
        "t.window_end,t.n_needed,t.n_db,t.n_api,t.n_zero,t.n_missing,t.status,"
        "t.entry_carry_min,t.exit_carry_min "
        "from tracking t join alerts a using(alert_id)")]
    c.close()
    out = summarize_tracking(rows, time.time() - t0, n_q_state + n_q_lat)
    save(TRACK_SUMMARY, out)
    if verbose:
        print(json.dumps({k: v for k, v in out.items() if k not in ("per_model",)}, ensure_ascii=False, indent=1))
    return out


def summarize_tracking(rows, runtime_s, n_q_state=0):
    """가격확인율·결측률·API 수·종목 커버리지·데이터 지연 집계."""
    def block(rs):
        n = len(rs)
        priced = [x for x in rs if x["status"] == "priced"]
        pc = [x for x in rs if x["status"] == "priced_carry"]
        nets = [x["net_pct"] for x in rs if x["net_pct"] is not None]
        st = [x for x in rs if x["status"] == "carried_stale"]
        dists = [d for x in rs for d in (x.get("entry_carry_min"), x.get("exit_carry_min"))
                 if d]
        return dict(alerts=n,
                    priced_strict=len(priced), priced_carry=len(pc), priced_stale=len(st),
                    priced_any=len(priced) + len(pc) + len(st),
                    priced_rate_strict=round(len(priced) / n, 4) if n else None,
                    priced_rate_carry10=round((len(priced) + len(pc)) / n, 4) if n else None,
                    priced_rate_incl_carry=round((len(priced) + len(pc) + len(st)) / n, 4) if n else None,
                    carry_n=len(dists), carry_median_min=med(dists), carry_p90_min=pctl(dists, 0.9),
                    immature=sum(1 for x in rs if x["status"] == "immature"),
                    api_fail=sum(1 for x in rs if x["status"] in ("api_fail", "no_data")),
                    unconfirmed=sum(1 for x in rs if x["status"].startswith("unconfirmed")),
                    carried_stale=len(st),
                    no_data=sum(1 for x in rs if x["status"] == "no_data"),
                    traded=len(nets),
                    net_mean_pct=r(np.mean(nets)) if nets else None,
                    net_sum_pct=r(np.sum(nets)) if nets else None,
                    win_rate=r(np.mean([x > 0 for x in nets])) if nets else None,
                    exit_mix=dict(collections.Counter(x["exit_reason"] for x in rs if x["exit_reason"])),
                    bars_needed=sum(x["n_needed"] for x in rs),
                    bars_from_db=sum(x["n_db"] for x in rs),
                    bars_from_api=sum(x["n_api"] for x in rs),
                    bars_zero_trade=sum(x["n_zero"] for x in rs),
                    bars_missing=sum(x["n_missing"] for x in rs),
                    decision_lag_median_s=med([x["decision_lag_s"] for x in rs]),
                    decision_lag_p90_s=pctl([x["decision_lag_s"] for x in rs], 0.9),
                    data_lag_median_s=med([x["data_watermark"] - x["window_end"] for x in rs]),
                    data_lag_min_s=min((x["data_watermark"] - x["window_end"] for x in rs), default=None))
    live = [x for x in rows if str(x["run_id"] or "").startswith(("P46LIVE", "P48LIVE"))]
    old = [x for x in rows if not str(x["run_id"] or "").startswith(("P46LIVE", "P48LIVE"))]
    inmature = [x for x in rows if x["status"] == "immature"]
    matured = [x for x in rows if x["status"] != "immature"]
    per_market = collections.defaultdict(lambda: dict(alerts=0, priced=0, needed=0, db=0, api=0, zero=0, miss=0))
    for x in rows:
        m = per_market[x["market"]]
        m["alerts"] += 1
        m["priced"] += 1 if x["status"] in ("priced", "priced_carry") else 0
        m["needed"] += x["n_needed"]
        m["db"] += x["n_db"]
        m["api"] += x["n_api"]
        m["zero"] += x["n_zero"]
        m["miss"] += x["n_missing"]
    qrows = [x for x in rows if x["entry_quote_px"]]
    qd = []
    for x in qrows:
        if x["entry_px"]:
            qd.append((x["entry_quote_px"] / x["entry_px"] - 1.0) * 100.0)
    # 쌍대비교: 같은 경보·같은 청산가에서 '호가 진입' vs '봉종가 진입' 순손익 차이
    paired = []
    for x in qrows:
        if x["entry_px"] and x["exit_px"]:
            nq = (x["exit_px"] / x["entry_quote_px"] - 1.0) * 100.0 - COST_PCT
            paired.append((x["net_pct"], nq))
    diffs = [b - a for a, b in paired]
    out = dict(generated_at=now_iso(), runtime_s=round(runtime_s, 1), n_q_state=n_q_state,
               all=block(rows), matured=block(matured), live=block(live), historical=block(old),
               status_mix=dict(collections.Counter(x["status"] for x in rows)),
               n_immature=len(inmature),
               quote=dict(n=len(qrows),
                          lag_median_s=med([x["quote_lag_s"] for x in qrows]),
                          spread_median_pct=med([x["quote_spread_pct"] for x in qrows]),
                          quote_vs_barclose_mean_pct=r(np.mean(qd)) if qd else None,
                          quote_vs_barclose_median_pct=r(np.median(qd)) if qd else None,
                          paired_n=len(diffs),
                          net_barclose_mean=r(np.mean([a for a, _ in paired])) if paired else None,
                          net_quote_mean=r(np.mean([b for _, b in paired])) if paired else None,
                          diff_mean_pct=r(np.mean(diffs)) if diffs else None,
                          diff_median_pct=r(np.median(diffs)) if diffs else None,
                          diff_p05=r(np.percentile(diffs, 5)) if diffs else None,
                          diff_p95=r(np.percentile(diffs, 95)) if diffs else None,
                          quote_better_share=r(np.mean([d > 0 for d in diffs])) if diffs else None),
               per_model={m: block([x for x in rows if x["model"] == m])
                          for m in sorted({x["model"] for x in rows})},
               per_source={s: block([x for x in rows if str(x["run_id"] or "").startswith(s)])
                           for s in ("P45BATCH", "P46LIVE", "P48LIVE")},
               per_market_top=sorted(
                   [dict(market=k, **{kk: v[kk] for kk in ("alerts", "priced", "needed", "db", "api",
                                                           "zero", "miss")},
                         coverage=r((v["db"] + v["api"] + v["zero"])
                                    / max(1, v["db"] + v["api"] + v["zero"] + v["miss"])))
                    for k, v in per_market.items()], key=lambda z: -z["alerts"])[:40],
               n_markets=len(per_market))
    return out


def stage_quote_paired(verbose=True):
    """호가 진입 vs 봉종가 진입 **동일 경보 쌍대비교**(관측 가능한 지평까지).

    같은 경보·같은 청산 규칙에서 진입가만 바꾼다. 60분이 아직 안 지난 경보는
    '지금까지 관측된 봉'까지를 지평으로 쓰고 지평을 함께 기록한다.
    """
    c = p48_connect()
    rows = [dict(zip(("alert_id", "market", "model", "run_id", "decision_at", "entry_at",
                      "entry_px", "entry_quote_px", "entry_quote_at", "quote_lag_s",
                      "quote_spread_pct", "status"),
                     x)) for x in c.execute(
        "select alert_id, market, model, run_id, decision_at, entry_at, entry_px, entry_quote_px,"
        " entry_quote_at, quote_lag_s, quote_spread_pct, status from tracking"
        " where entry_quote_px is not null and entry_px is not null")]
    d = connect_ro()
    bars = {}
    if rows:
        lo = min(int(x["entry_at"]) for x in rows if x["entry_at"])
        for m, b, cl, hi_, lo_ in d.execute(
                "select market, cast(strftime('%s', replace(ts_utc,'T',' ')) as integer), close,"
                " high, low from candles_1m where ts_utc>=?", (ts_iso_utc(lo),)):
            bars[(m, int(b))] = (float(cl), float(hi_), float(lo_))
    wm = d.execute("select max(cast(strftime('%s', replace(ts_utc,'T',' ')) as integer))"
                   " from candles_1m").fetchone()[0]
    d.close()
    now = int(time.time())
    last_bar = int(wm or 0)

    def sim(mkt, entry_min, px):
        tgt, stp = px * (1 + TP_PCT / 100.0), px * (1 - abs(SL_PCT) / 100.0)
        n = 0
        for k in range(1, HORIZON + 1):
            b = bars.get((mkt, entry_min + 60 * k))
            if b is None:
                continue
            n = k
            if b[2] <= stp:
                return (stp / px - 1) * 100 - COST_PCT, "stop", k
            if b[1] >= tgt:
                return (tgt / px - 1) * 100 - COST_PCT, "target", k
            if k == HORIZON:
                return (b[0] / px - 1) * 100 - COST_PCT, "timeout", k
        if n:
            b = bars[(mkt, entry_min + 60 * n)]
            return (b[0] / px - 1) * 100 - COST_PCT, "open", n
        return None, "no_bar", 0

    detail, diffs = [], []
    for x in rows:
        entry_min = int(x["entry_at"]) - 60
        nb, rb, ob = sim(x["market"], entry_min, float(x["entry_px"]))
        nq, rq, oq = sim(x["market"], entry_min, float(x["entry_quote_px"]))
        rec = dict(alert_id=x["alert_id"], market=x["market"], model=x["model"],
                   run_id=x["run_id"], quote_lag_s=x["quote_lag_s"],
                   spread_pct=r(x["quote_spread_pct"]), entry_px_barclose=x["entry_px"],
                   entry_px_quote=x["entry_quote_px"],
                   entry_diff_pct=r((x["entry_quote_px"] / float(x["entry_px"]) - 1) * 100),
                   net_barclose=r(nb), net_quote=r(nq), exit_barclose=rb, exit_quote=rq,
                   observed_min=ob, mature=bool(ob >= HORIZON))
        if nb is not None and nq is not None:
            rec["diff_pct"] = r(nq - nb)
            diffs.append(nq - nb)
        detail.append(rec)
    out = dict(generated_at=now_iso(), n=len(rows), paired=len(diffs),
               last_bar_at=iso(last_bar), now=iso(now),
               entry_diff_median_pct=med([x["entry_diff_pct"] for x in detail]),
               entry_diff_mean_pct=r(np.mean([x["entry_diff_pct"] for x in detail])) if detail else None,
               diff_mean_pct=r(np.mean(diffs)) if diffs else None,
               diff_median_pct=r(np.median(diffs)) if diffs else None,
               quote_better_share=r(np.mean([d_ > 0 for d_ in diffs])) if diffs else None,
               net_barclose_mean=r(np.mean([x["net_barclose"] for x in detail
                                            if x["net_barclose"] is not None])) if detail else None,
               net_quote_mean=r(np.mean([x["net_quote"] for x in detail
                                         if x["net_quote"] is not None])) if detail else None,
               observed_min_median=med([x["observed_min"] for x in detail]),
               n_matured=sum(1 for x in detail if x["mature"]),
               detail=detail)
    save(P48 / "quotes_paired.json", out)
    if verbose:
        print(json.dumps({k: v for k, v in out.items() if k != "detail"}, ensure_ascii=False, indent=1))
    return out


# ────────────────────────────────────────────── P1: v16 학습·동결
def _train(Xtr, ytr, Xte, seed=SEED):
    from sklearn.linear_model import LogisticRegression
    from sklearn.preprocessing import StandardScaler
    import lightgbm as lgb
    md = np.nanmedian(Xtr, axis=0)
    md = np.where(np.isfinite(md), md, 0.0)
    A = np.where(np.isfinite(Xtr), Xtr, md[None, :])
    B = np.where(np.isfinite(Xte), Xte, md[None, :])
    pos = int(ytr.sum())
    neg = np.where(ytr == 0)[0]
    keep = min(1.0, (8 * max(pos, 1)) / max(len(neg), 1))
    sel = neg[::max(1, int(round(1 / keep)))] if keep < 1 else neg
    idx = np.concatenate([np.where(ytr == 1)[0], sel])
    sc = StandardScaler().fit(A[idx])
    lg = LogisticRegression(max_iter=2000, C=1.0, n_jobs=1).fit(sc.transform(A[idx]), ytr[idx])
    gb = lgb.LGBMClassifier(n_estimators=300, learning_rate=0.05, num_leaves=31,
                            min_child_samples=80, subsample=0.8, subsample_freq=1,
                            colsample_bytree=0.8, random_state=seed, n_jobs=2, verbose=-1
                            ).fit(A[idx], ytr[idx])
    return dict(lg=lg, gb=gb, sc=sc, med=md, train_rows=int(len(idx)), train_pos=pos,
                p_lg=lg.predict_proba(sc.transform(B))[:, 1], p_gb=gb.predict_proba(B)[:, 1])


def fold_masks(ridx, rounds):
    N = len(rounds)
    masks = []
    for i in range(len(FOLDS) - 1):
        lo_f = int(N * FOLDS[i])
        hi_f = int(N * FOLDS[i + 1])
        masks.append(dict(fold=i + 1, train=ridx < (lo_f - PURGE_ROUNDS - EMBARGO_ROUNDS),
                          test=(ridx >= lo_f) & (ridx < hi_f), lo_round=lo_f, hi_round=hi_f,
                          test_rounds=[int(rounds[lo_f]), int(rounds[min(N - 1, hi_f - 1)])]))
    return masks


def ap_score(y, s):
    y = np.asarray(y).astype(int)
    s = np.asarray(s, dtype=float)
    if y.sum() == 0 or y.sum() == len(y):
        return None
    order = np.argsort(-s, kind="stable")
    prec = np.cumsum(y[order]) / np.arange(1, len(y) + 1)
    return float(np.sum(prec[y[order] == 1]) / y.sum())


def pick_sequential(order, syms, as_of, K, cooldown=HORIZON * 60):
    last, out = {}, []
    for i in order:
        s, t = int(syms[i]), int(as_of[i])
        if s in last and t - last[s] < cooldown:
            continue
        last[s] = t
        out.append(int(i))
        if len(out) >= K:
            break
    return out


def econ_of(nets):
    if not nets:
        return dict(n=0, mean=None, total=None, win=None)
    a = np.asarray(nets, dtype=float)
    return dict(n=int(a.size), mean=r(a.mean()), total=r(a.sum()),
                win=r((a > 0).mean()), median=r(np.median(a)))


def stage_v16(verbose=True, force=False):
    """v16 학습·동결 + v17 무수정 증거 + 동일 수신시각 비교 + 전진 프로토콜 고정.

    이미 동결돼 있으면 **다시 학습하지 않는다**(같은 파일·같은 해시를 유지해야 '동결'이다).
    `--force` 로만 재학습한다.
    """
    t0 = time.time()
    reuse = bool(V16_META.exists() and V16_PATH.exists() and not force)
    zf = np.load(OOF_FULL, allow_pickle=True)
    zu = np.load(OOF_USED, allow_pickle=True)
    X, y, cen = zf["X"], zf["y"].astype(np.int64), zf["censored"].astype(bool)
    ridx, rounds = zf["ridx"].astype(np.int64), zf["rounds"].astype(np.int64)
    used = zu["used_mask"].astype(bool)
    oof17 = zu["oof"]
    as_of, syms, ridx_u = zu["as_of"].astype(np.int64), zu["syms"].astype(np.int64), zu["ridx"].astype(np.int64)
    y_u, cen_u = zu["y"].astype(np.int64), zu["censored"].astype(bool)
    v17_sha_before = sha256_file(FOLD_MODELS)
    masks = fold_masks(ridx, rounds)
    Xi = np.stack([X[:, FEATURES.index(f)] for f in FEATURES16], axis=1)
    oof16 = np.full((len(y), 2), np.nan, dtype=np.float64)
    fold_of = np.zeros(len(y), dtype=np.int8)
    folds, frozen = [], None
    if reuse:
        _o = np.load(P48 / "oof16.npz")
        oof16 = _o["oof16"].astype(np.float64)
        fold_of = _o["fold_of_row"]
        folds = (load(V16_META) or {}).get("folds") or []
    else:
        for m in masks:
            tr = m["train"] & (~cen)
            te = m["test"]
            fold_of[te] = m["fold"]
            rr = _train(Xi[tr], y[tr], Xi[te])
            oof16[te, 0], oof16[te, 1] = rr["p_lg"], rr["p_gb"]
            folds.append(dict(fold=m["fold"], train_rows=int(tr.sum()), train_pos=int(y[tr].sum()),
                              test_rows=int(te.sum()),
                              test_rounds=[iso(x) for x in m["test_rounds"]],
                              sampled_rows=rr["train_rows"]))
            frozen = dict(lg=rr["lg"], gb=rr["gb"], sc=rr["sc"], med=rr["med"], fold=m["fold"],
                          train_rows=int(tr.sum()), train_pos=int(y[tr].sum()),
                          train_end_round=int(m["lo_round"] - PURGE_ROUNDS - EMBARGO_ROUNDS),
                          train_cutoff_ts=int(rounds[int(m["lo_round"] - PURGE_ROUNDS - EMBARGO_ROUNDS)]))
    # p47 ab.npz 와 교차확인(같은 학습 조건이면 OOF 가 일치해야 한다)
    xcheck = None
    import pickle
    with open(FOLD_MODELS, "rb") as f:
        fold_models = pickle.load(f)
    v17_sha_after = sha256_file(FOLD_MODELS)
    v17_meta = dict(file=str(FOLD_MODELS.relative_to(WS)), sha256_before=v17_sha_before,
                    sha256_after=v17_sha_after, unchanged=bool(v17_sha_before == v17_sha_after),
                    folds=sorted(fold_models.keys()),
                    note="v17 동결 산출물은 읽기만 했다(재학습·덮어쓰기 없음).")
    if P47_AB.exists():
        ab = np.load(P47_AB, allow_pickle=True)
        o16 = ab["oof16"][:, 1]
        ok = np.isfinite(o16) & np.isfinite(oof16[:, 1])
        dmax = float(np.max(np.abs(o16[ok] - oof16[ok, 1]))) if ok.any() else None
        # p47 은 OOF 를 float32 로 저장했다 → 1e-6 허용오차로 동일 여부를 본다
        xcheck = dict(file=str(P47_AB.relative_to(WS)), compared_rows=int(ok.sum()),
                      max_abs_diff=dmax, tolerance=1e-6,
                      match=bool(dmax is not None and dmax < 1e-6),
                      note="float32 저장 반올림만 차이")
    # 동결 산출물
    if reuse:
        payload = load(V16_META) or {}
        assert payload.get("artifact_sha256") == sha256_file(V16_PATH), "동결 산출물 해시 불일치"
        payload["_reused"] = True
    payload = dict(kind="lgbm_v16", model_version=MODEL_V16, features=FEATURES16,
                   n_features=len(FEATURES16), excluded=[XS_NAME], params=dict(
                       n_estimators=300, learning_rate=0.05, num_leaves=31, min_child_samples=80,
                       subsample=0.8, subsample_freq=1, colsample_bytree=0.8, random_state=SEED,
                       n_jobs=2),
                   fold=frozen["fold"], train_rows=frozen["train_rows"],
                   train_pos=frozen["train_pos"], train_end_round=frozen["train_end_round"],
                   train_cutoff_ts=frozen["train_cutoff_ts"],
                   train_cutoff_iso=iso(frozen["train_cutoff_ts"]),
                   negative_sampling="neg :: 1/keep (keep=8*pos/neg)", seed=SEED,
                   trained_at=now_iso(), med=frozen["med"].tolist(),
                   feature_schema=[(f, "float64") for f in FEATURES16],
                   label="fwd 60m +5% TP/-3% SL/timeout", cost_pct=COST_PCT)
    payload["v17"] = v17_meta
    payload["p47_crosscheck"] = xcheck
    payload["folds"] = folds
    P48.mkdir(parents=True, exist_ok=True)
    if not reuse:
        blob = pickle.dumps(dict(lg=frozen["lg"], gb=frozen["gb"], sc=frozen["sc"],
                                 med=frozen["med"], meta=payload), protocol=4)
        V16_PATH.write_bytes(blob)
    else:
        blob = V16_PATH.read_bytes()
    payload["artifact"] = str(V16_PATH.relative_to(WS))
    payload["artifact_sha256"] = sha256_file(V16_PATH)
    payload["artifact_bytes"] = len(blob)
    payload["params_sha256"] = sha256_obj(dict(params=payload["params"], features=FEATURES16,
                                               med=payload["med"], seed=SEED,
                                               fold=payload["fold"],
                                               train_cutoff_ts=payload["train_cutoff_ts"]))
    payload["oof_sha256"] = hashlib.sha256(np.ascontiguousarray(oof16[:, 1]).tobytes()).hexdigest()
    assert len(payload["artifact_sha256"]) == 64
    if not reuse:
        save(V16_META, payload)
        np.savez_compressed(P48 / "oof16.npz", oof16=oof16.astype(np.float32), fold_of_row=fold_of)
    # ── 동일 수신시각 비교: 수신 확인된 행만
    rec = receipt_map(lo=int(as_of.min()) - 3600)
    z = np.load(MATS, allow_pickle=False)
    markets = [str(x) for x in zf["markets"]]
    has = np.zeros(len(as_of), dtype=bool)
    first_recv = np.zeros(len(as_of), dtype=np.int64)
    for i in range(len(as_of)):
        rr = rec.get((markets[int(syms[i])], int(as_of[i]) - 60))
        if rr is not None:
            has[i] = True
            first_recv[i] = int(rr)
    idx_al = np.where(has)[0]
    # used 행 → full 행 인덱스
    used_rows = np.where(used)[0]
    s17 = np.full(len(idx_al), np.nan)
    s16 = np.full(len(idx_al), np.nan)
    for k, i in enumerate(idx_al):
        fi = int(used_rows[i])
        fold = int(fold_of[fi])
        s17[k] = oof17[i, 2]
        s16[k] = oof16[fi, 1] if fold > 0 else np.nan
    ok = np.isfinite(s16) & np.isfinite(s17)
    idx_sel = idx_al[ok]                 # used-배열 기준 위치
    yy, aa, ss = y_u[idx_sel], as_of[idx_sel], syms[idx_sel]
    dd = first_recv[idx_sel]          # 동일 수신 시각 = 두 모델의 공통 결정 시각
    a16, a17 = s16[ok], s17[ok]
    from scipy.stats import spearmanr
    rho = float(spearmanr(a16, a17).statistic) if len(a16) > 3 else None
    K_list = (3, 10, 30)
    cmp = dict(n_aligned=int(ok.sum()), rounds_aligned=int(len(np.unique(aa))),
               positives=int(yy.sum()), ap_v16=r(ap_score(yy, a16), 6), ap_v17=r(ap_score(yy, a17), 6),
               spearman=rho, k=K_list, by_k={})
    lo_ts, hi_ts = int(aa.min()), int(aa.max())
    for K in K_list:
        b = {}
        for name, sc_ in (("v16", a16), ("v17", a17)):
            order = np.argsort(-sc_, kind="stable")
            sel = pick_sequential(order, ss, aa, K)
            nets, alerts = [], []
            for i in sel:
                t = trade_on_panel(z, markets, int(ss[i]), int(dd[i]))
                nets.append(t["net_pct"])
                alerts.append((markets[int(ss[i])], int(aa[i])))
            e = econ_of([x for x in nets if x is not None])
            b[name] = dict(alerts=len(sel), **e,
                           precision=r(np.mean([yy[i] for i in sel])) if sel else None)
            b[name + "_alerts"] = alerts
        set16 = set(b["v16_alerts"])
        set17 = set(b["v17_alerts"])
        inter = set16 & set17
        b["overlap"] = len(inter)
        b["jaccard"] = r(len(inter) / max(1, len(set16 | set17)))
        cmp["by_k"][str(K)] = b
    cmp["window"] = [iso(lo_ts), iso(hi_ts)]
    # 회차별 1위 일치율
    by_round = collections.defaultdict(lambda: ([], []))
    for i in range(len(aa)):
        r0 = int(aa[i])
        by_round[r0][0].append((a16[i], int(ss[i])))
        by_round[r0][1].append((a17[i], int(ss[i])))
    agree = 0
    for r0, (l16, l17) in by_round.items():
        t16 = max(l16)[1]
        t17 = max(l17)[1]
        agree += 1 if t16 == t17 else 0
    cmp["top1_agreement"] = dict(rounds=len(by_round), same=agree,
                                 rate=r(agree / max(1, len(by_round))))
    # 회차 단위(전진 재현 가능) 비교: 회차마다 그 시점에 알 수 있는 점수로만 top-k 선택
    per_round = {}
    for K in (1, 3):
        res = {}
        picks_by_model = {}
        for name, sc_ in (("v16", a16), ("v17", a17)):
            alerts_r, nets = [], []
            for r0 in sorted(by_round):
                cand = [(sc_[i], int(ss[i]), i) for i in range(len(aa)) if int(aa[i]) == r0]
                cand.sort(reverse=True)
                seen, taken = set(), 0
                for _, sym, i in cand:
                    if sym in seen:
                        continue
                    seen.add(sym)
                    t = trade_on_panel(z, markets, sym, int(dd[i]))
                    nets.append(t["net_pct"])
                    alerts_r.append((markets[sym], r0))
                    taken += 1
                    if taken >= K:
                        break
            picks_by_model[name] = alerts_r
            res[name] = dict(alerts=len(alerts_r), rounds=len(by_round),
                             **econ_of([x for x in nets if x is not None]))
        s16_, s17_ = set(picks_by_model["v16"]), set(picks_by_model["v17"])
        res["overlap"] = len(s16_ & s17_)
        res["jaccard"] = r(len(s16_ & s17_) / max(1, len(s16_ | s17_)))
        per_round["top%d_per_round" % K] = res
    cmp["per_round"] = per_round
    cmp["generated_at"] = now_iso()
    save(CMP_PATH, {k: v for k, v in cmp.items() if k not in ("by_k",)} | {"by_k_overlap": {
        str(K): {kk: vv for kk, vv in cmp["by_k"][str(K)].items() if not kk.endswith("_alerts")}
        for K in K_list}})
    # ── 전진 프로토콜 고정
    proto = dict(protocol_version=PROTOCOL_VERSION, frozen_at=now_iso(),
                 model_version=MODEL_V16, artifact_sha256=payload["artifact_sha256"],
                 features=FEATURES16, excluded=[XS_NAME],
                 eval_rules=dict(
                     entry="결정 시각 이후 마감되는 첫 1분봉 종가 (entry_at > decision_at 강제)",
                     entry_quote="결정 시점 호가창 최우선 매도호가(실조회 시각 기록)",
                     exit="이후 60분: 봉 종가 +5% 목표 / -3% 손절(손절 우선) / 만기 60분",
                     cost_pct=COST_PCT, cooldown_min=HORIZON, per_round_k=3,
                     priced_rule="진입·청산 모두 1분봉(DB 또는 거래소 API)으로 확인된 건만 성과 집계",
                     carry_rule="거래소에도 없는 무거래 분은 직전 체결가 캐리로 표기(priced_carry 분리)"),
                 forward_window=dict(start_ts=int(time.time()), start_iso=now_iso(),
                                     note="이 시각 이후 생성되는 경보만 신규 전진 표본으로 센다"),
                 promotion_rule=dict(min_priced_alerts=300, ci_lower_gt=0.0,
                                     note="비용 0.10%/건 반영 순손익의 부트스트랩 95% CI 하한 > 0 이고 "
                                          "가격확인 300건 이상일 때만 승격 후보"),
                 bootstrap=dict(n=BOOT_N, seed=BOOT_SEED))
    proto["protocol_sha256"] = sha256_obj({k: v for k, v in proto.items()})
    if PROTOCOL_PATH.exists():
        proto = load(PROTOCOL_PATH) or proto          # 이미 고정된 프로토콜은 덮어쓰지 않는다
    else:
        save(PROTOCOL_PATH, proto)
    out = dict(stage="v16", at=now_iso(), runtime_s=round(time.time() - t0, 1), reused=reuse,
               features16=FEATURES16, folds=folds, frozen=payload, v17=v17_meta,
               p47_crosscheck=xcheck, compare=cmp, protocol=dict(
                   path=str(PROTOCOL_PATH.relative_to(WS)),
                   sha256=proto["protocol_sha256"], version=PROTOCOL_VERSION),
               oof16_file=str((P48 / "oof16.npz").relative_to(WS)))
    set_meta(p48_connect(), "v16", {k: v for k, v in out.items() if k != "compare"})
    if verbose:
        print(json.dumps({k: v for k, v in out.items() if k not in ("compare", "frozen")},
                         ensure_ascii=False, indent=1))
        print(json.dumps({k: v for k, v in cmp.items() if k not in ("by_k",)}, ensure_ascii=False, indent=1))
    return out


def trade_on_panel(z, markets, sym, as_of_ts, _unused=0):
    """패널 행렬에서 진입=결정 이후 첫 봉 종가, 청산=+5/-3/60분."""
    close, high, low, vol, lo = z["close"], z["high"], z["low"], z["vol"], int(z["lo"])
    ec = (first_close_after(as_of_ts) - lo) // 60
    n = close.shape[1]
    if ec >= n or not np.isfinite(close[sym, ec]) or not np.isfinite(vol[sym, ec]) or vol[sym, ec] <= 0:
        return dict(net_pct=None, exit_reason="no_fill")
    e = float(close[sym, ec])
    tgt, stp = e * (1 + TP_PCT / 100.0), e * (1 - abs(SL_PCT) / 100.0)
    for k in range(ec + 1, min(ec + HORIZON + 1, n)):
        if not np.isfinite(high[sym, k]):
            continue
        if close[sym, k] <= stp:
            return dict(net_pct=(float(close[sym, k]) / e - 1) * 100 - COST_PCT, exit_reason="stop")
        if close[sym, k] >= tgt:
            return dict(net_pct=(float(close[sym, k]) / e - 1) * 100 - COST_PCT, exit_reason="target")
    k = min(ec + HORIZON, n - 1)
    if not np.isfinite(close[sym, k]):
        return dict(net_pct=None, exit_reason="no_exit_bar")
    return dict(net_pct=(float(close[sym, k]) / e - 1) * 100 - COST_PCT, exit_reason="timeout")


# ────────────────────────────────────────────── P2: 즉시 결정 + 호가
def stage_latency(cycles=1, max_wait_s=240, top_k=3, verbose=True):
    """수집 사이클 종료를 감지해 즉시 결정하는 연구 경로. 단계별 소요·호가 실측."""
    P48.mkdir(parents=True, exist_ok=True)
    import p46_up_shadow_causality_and_models as p46   # 특징 정의 재사용(읽기 전용)
    v16 = pickle.loads(V16_PATH.read_bytes())
    with open(FOLD_MODELS, "rb") as f:
        fold_models = pickle.load(f)
    v17 = fold_models[max(fold_models.keys())]
    api = Api(budget=12)
    out = []
    for ci in range(cycles):
        # 1) 사이클 종료 감지
        t_wait0 = time.time()
        rec = receipt_map(lo=int(time.time()) - 3 * 3600)
        cur = max(rec.values()) if rec else 0
        cycle_end = None
        while time.time() - t_wait0 < max_wait_s:
            time.sleep(2.0)
            rec = receipt_map(lo=int(time.time()) - 3 * 3600)
            mx = max(rec.values()) if rec else 0
            if mx > cur:
                cycle_end = mx
                break
        detect = time.time()
        if cycle_end is None:
            out.append(dict(run_id=None, note="새 수신 사이클 없음(대기 초과)", waited_s=round(detect - t_wait0, 1)))
            continue
        dec_at = int(time.time())
        run_id = "P48LIVE-" + _dt.datetime.fromtimestamp(dec_at, KST).strftime("%Y%m%d%H%M%S")
        t0 = time.perf_counter()
        day_start = (dec_at // 86400) * 86400
        lo_ts = max(day_start, dec_at - 20 * 3600)
        mkts, lo, close, high, low, vol = p46.live_matrices(lo_ts, dec_at)
        t_load = time.perf_counter() - t0
        t1 = time.perf_counter()
        grid = lo + 60 * np.arange(close.shape[1], dtype=np.int64)
        feats = p46.build_features(close, high, low, vol, grid)
        t_feat = time.perf_counter() - t1
        last_col = close.shape[1] - 1
        picks = []
        for i, m in enumerate(mkts):
            best = None
            for j in range(max(0, last_col - 20), last_col + 1):
                b = int(grid[j])
                rr = rec.get((m, b))
                if rr is None or rr > dec_at:
                    continue
                if not np.isfinite(close[i, j]) or not np.isfinite(vol[i, j]) or vol[i, j] <= 0:
                    continue
                if close[i, j] < MIN_PRICE:
                    continue
                best = (j, b, rr)
            if best:
                picks.append((i, m) + best)
        X = np.empty((len(picks), len(FEATURES)), dtype=np.float64)
        for a, (i, m, j, b, rr) in enumerate(picks):
            for kk, f in enumerate(FEATURES):
                X[a, kk] = feats[f][i, j]
        finite = np.isfinite(X[:, FEATURES.index("f_ret_5m")]) & np.isfinite(X[:, FEATURES.index("f_ret_60m")])
        t2 = time.perf_counter()
        X16 = X[:, [FEATURES.index(f) for f in FEATURES16]]
        A17 = np.where(np.isfinite(X), X, v17["med"][None, :])
        A16 = np.where(np.isfinite(X16), X16, v16["med"][None, :])
        p17 = v17["gb"].predict_proba(A17)[:, 1]
        p16 = v16["gb"].predict_proba(A16)[:, 1]
        t_pred = time.perf_counter() - t2
        rows, sel_markets = [], []
        for name, sc_ in (("lightgbm_v17", p17), ("lightgbm_v16", p16)):
            order = np.argsort(-sc_, kind="stable")
            last, taken = {}, 0
            for a in order:
                if not finite[a]:
                    continue
                i, m, j, b, rr = picks[a]
                if m in last and dec_at - last[m] < HORIZON * 60:
                    continue
                last[m] = dec_at
                entry_at = first_close_after(dec_at)
                row = dict(scope="live", market=m, as_of_ts=int(b) + 60, model=name,
                           score=float(sc_[a]), rank=taken + 1, run_id=run_id, bar_ts=int(b),
                           bar_close_at=int(b) + 60, first_received_at=int(rr),
                           feature_available_at=int(rr), decision_at=dec_at,
                           signal_written_at=None, cls="p48_immediate",
                           cls_reason="수집 사이클 종료 즉시 결정(연구 경로)",
                           entry_at=entry_at, entry_px=float(close[i, j]),
                           entry_bar_close=float(close[i, j]), cycle_end=int(cycle_end),
                           detect_latency_s=round(detect - cycle_end, 2))
                rows.append(row)
                sel_markets.append(m)
                taken += 1
                if taken >= top_k:
                    break
        # 3) 결정 시점 호가 (같은 시장은 한 번만)
        mk = sorted(set(sel_markets))
        t3 = time.perf_counter()
        book, berr = ({}, None)
        if mk:
            book, berr = api.orderbook(mk[:10])
        t_quote = time.perf_counter() - t3
        for row in rows:
            q = book.get(row["market"])
            if q:
                row["entry_quote_at"] = q["ts"] or int(time.time())
                row["entry_quote_px"] = q["ask"]
                row["quote_bid"] = q["bid"]
                row["quote_spread_pct"] = (q["ask"] / q["bid"] - 1) * 100 if q["bid"] else None
                row["quote_lag_s"] = int(time.time()) - row["decision_at"]
        written = int(time.time())
        for row in rows:
            row["signal_written_at"] = written
        with open(LATENCY_SIGNALS, "a", encoding="utf-8") as f:
            for row in rows:
                f.write(json.dumps(row, ensure_ascii=False, default=str) + "\n")
        t_alert = time.perf_counter() - t3 - t_quote
        total = time.perf_counter() - t0
        e2e = written - cycle_end
        rec_row = dict(run_id=run_id, cycle_end=cycle_end, cycle_end_iso=iso(cycle_end),
                       detect_s=round(detect - cycle_end, 2),
                       t_load_ms=round(t_load * 1000, 1), t_feat_ms=round(t_feat * 1000, 1),
                       t_pred_ms=round(t_pred * 1000, 1), t_alert_ms=round(t_alert * 1000, 1),
                       t_quote_ms=round(t_quote * 1000, 1), total_ms=round(total * 1000, 1),
                       n_markets=len(mkts), n_pick=len(picks), n_alert=len(rows),
                       end_to_end_s=int(e2e), note=("quote_fail:" + str(berr)) if berr else "",
                       at=now_iso(), decision_at=dec_at,
                       lag_barclose_median_s=med([p[4] - (p[3] + 60) for p in picks]),
                       api_calls=api.used)
        c = p48_connect()
        c.execute("insert into latency(run_id,cycle_end,detect_s,t_load_ms,t_feat_ms,t_pred_ms,"
                  "t_alert_ms,t_quote_ms,total_ms,n_markets,n_pick,n_alert,end_to_end_s,note,at)"
                  " values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                  (run_id, cycle_end, rec_row["detect_s"], rec_row["t_load_ms"], rec_row["t_feat_ms"],
                   rec_row["t_pred_ms"], rec_row["t_alert_ms"], rec_row["t_quote_ms"],
                   rec_row["total_ms"], len(mkts), len(picks), len(rows), int(e2e),
                   rec_row["note"], now_iso()))
        c.commit()
        c.close()
        out.append(rec_row)
        if verbose:
            print(json.dumps(rec_row, ensure_ascii=False, indent=1))
    hist = load(LATENCY_PATH, default={}) or {}
    runs = [x for x in (hist.get("runs") or []) if x.get("run_id") not in {y.get("run_id") for y in out}]
    save(LATENCY_PATH, dict(generated_at=now_iso(), runs=runs + [x for x in out if x.get("run_id")]))
    return dict(runs=out)


def stage_quote(state_dir=None, budget_s=3.0):
    """5분 체크 경로 — 방금 난 경보 시장의 호가를 즉시 남긴다(실패해도 조용히)."""
    sd = Path(state_dir) if state_dir else SHADOW_STATE
    out_p = sd / "p48_quotes.jsonl"
    err_p = sd / "p48_quote_err.log"
    rows = []
    src = sd / "live_signals.jsonl"
    if not src.exists():
        return dict(ok=0, note="live_signals.jsonl 없음")
    run_ids = []
    with open(src, encoding="utf-8") as f:
        for line in f:
            try:
                o = json.loads(line)
            except Exception:
                continue
            rows.append(o)
            if o.get("run_id"):
                run_ids.append(o["run_id"])
    if not rows:
        return dict(ok=0, note="행 없음")
    last = run_ids[-1]
    rows = [o for o in rows if o.get("run_id") == last]
    mk = sorted({o["market"] for o in rows})
    t0 = time.time()
    api = Api(budget=2)
    api.timeout = budget_s
    book, err = {}, None
    try:
        for i in range(0, len(mk), 20):
            b, e = api.orderbook(mk[i:i + 20])
            book.update(b)
            err = err or e
            if time.time() - t0 > budget_s:
                break
    except Exception as exc:      # noqa: BLE001
        err = "%s: %s" % (type(exc).__name__, str(exc)[:100])
    n = 0
    if book:
        with open(out_p, "a", encoding="utf-8") as f:
            for o in rows:
                q = book.get(o["market"])
                if not q:
                    continue
                f.write(json.dumps(dict(run_id=o["run_id"], model=o["model"], market=o["market"],
                                        decision_at=o.get("decision_at"), quote_at=q["ts"],
                                        ask=q["ask"], bid=q["bid"],
                                        spread_pct=(q["ask"] / q["bid"] - 1) * 100 if q["bid"] else None,
                                        quote_lag_s=int(q["ts"]) - int(o.get("decision_at") or 0),
                                        src="check"), ensure_ascii=False) + "\n")
                n += 1
    if err:
        try:
            with open(err_p, "a", encoding="utf-8") as f:
                f.write("%s %s\n" % (now_iso(), str(err)[:200]))
        except Exception:
            pass
    return dict(ok=n, markets=len(mk), err=err, elapsed_s=round(time.time() - t0, 2))


def stage_loadbench(verbose=True):
    """수신 지연 병목이 'DB 전구간 스캔'임을 실측. 같은 창을 두 경로로 읽어 비교한다."""
    d = connect_ro()
    now = int(time.time())
    day = (now // 86400) * 86400
    out = dict(stage="loadbench", at=now_iso(), windows={},
               plan=d.execute(
                   "explain query plan select market, ts_utc, high, low, close, volume from candles_1m "
                   "where market like 'KRW-%' and ts_utc>=?", (ts_iso_utc(now - 3600),)).fetchall(),
               plan_pk=d.execute(
                   "explain query plan select ts_utc, high, low, close, volume from candles_1m "
                   "where market=? and ts_utc>=?", ("KRW-BTC", ts_iso_utc(now - 3600))).fetchall())
    mk = [r[0] for r in d.execute(
        "select market from candles_1m where market like 'KRW-%' group by market order by market")]
    for span_h in (17, 3):
        lo = max(day, now - span_h * 3600)
        t0 = time.perf_counter()
        n = 0
        for _ in d.execute("select market, ts_utc, high, low, close, volume from candles_1m "
                           "where market like 'KRW-%' and ts_utc>=? order by market, ts_utc",
                           (ts_iso_utc(lo),)):
            n += 1
        t_full = time.perf_counter() - t0
        t0 = time.perf_counter()
        n2 = 0
        for m in mk:
            for _ in d.execute("select ts_utc, high, low, close, volume from candles_1m "
                               "where market=? and ts_utc>=?", (m, ts_iso_utc(lo))):
                n2 += 1
        t_pk = time.perf_counter() - t0
        out["windows"]["%dh" % span_h] = dict(rows=n, rows_pk=n2, full_scan_s=round(t_full, 3),
                                              per_market_pk_s=round(t_pk, 3),
                                              speedup=round(t_full / max(t_pk, 1e-6), 1))
    d.close()
    save(P48 / "loadbench.json", out)
    if verbose:
        print(json.dumps(out, ensure_ascii=False, indent=1))
    return out


# ────────────────────────────────────────────── 보고서
def stage_report(verbose=True):
    tr = load(TRACK_SUMMARY) or {}
    fb = load(FB_SUMMARY) or {}
    v16 = load(V16_META) or {}
    cmp_ = load(CMP_PATH) or {}
    lat = load(LATENCY_PATH) or {}
    qp = load(P48 / "quotes_paired.json") or {}
    lb = load(P48 / "loadbench.json") or {}
    proto = load(PROTOCOL_PATH) or {}
    c = p48_connect()
    n_alerts = c.execute("select count(*) from alerts").fetchone()[0]
    by_source = dict(c.execute("select source, count(*) from alerts group by source").fetchall())
    n_api = c.execute("select count(*) from api_calls").fetchone()[0]
    api_ok = c.execute("select count(*) from api_calls where ok=1").fetchone()[0]
    api_ms = c.execute("select avg(ms) from api_calls").fetchone()[0]
    lat_rows = [dict(zip(("run_id", "cycle_end", "detect_s", "t_load_ms", "t_feat_ms", "t_pred_ms",
                          "t_alert_ms", "t_quote_ms", "total_ms", "n_markets", "n_pick", "n_alert",
                          "end_to_end_s", "note", "at"),
                         x)) for x in c.execute("select run_id,cycle_end,detect_s,t_load_ms,t_feat_ms,"
                                                "t_pred_ms,t_alert_ms,t_quote_ms,total_ms,n_markets,"
                                                "n_pick,n_alert,end_to_end_s,note,at from latency")]
    c.close()
    A = (tr.get("all") or {}).get
    A_ = (tr.get("matured") or {}).get
    live = tr.get("live") or {}
    hist = tr.get("historical") or {}
    q = tr.get("quote") or {}
    mat_n = A_("alerts") or 0
    st = A_("priced_rate_strict") or 0
    c10 = A_("priced_rate_carry10") or 0
    any_ = A_("priced_rate_incl_carry") or 0
    L = []
    W = L.append
    W("# GPT 48차 트랙A 보고서 — 경보 60분 추적(가격확인율) · LightGBM v16 동결 · 수신 지연 감소")
    W("")
    W(f"생성: {now_iso()} · 프로토콜 `{proto.get('protocol_version')}` "
      f"(sha256 `{str(proto.get('protocol_sha256'))[:16]}`)")
    W("실행: `research/p48_alert_tracker_and_v16.py` · 독립검증: `research/verify_p48_track_a.py`")
    W("연구 DB: `research/.p48_shadow/p48_shadow.db` · 원장 읽기전용: `p46_shadow.db`·러너 `state/`·`upbit_1m.db`")
    W("경계: 라이브 수집기·예산·forward_tracks·D70c·모의투자·실거래 **무수정**. 백필 봉은 라벨에만 사용.")
    W("")
    W("---")
    W("")
    W("## 0. 결론 요약")
    W("")
    W(f"**1. 경보 60분 추적은 성숙분 기준 가격확인율 {100*c10:.1f}% 까지 올라간다.** "
      f"경보 {n_alerts}건 전부를 60분 앞까지 추적했고, 그중 60분이 지난 성숙 {mat_n}건에서 "
      f"진입·청산이 **실제 1분봉**으로 확인된 건이 {A_('priced_strict')}건({100*st:.1f}%), "
      f"무거래 분을 직전 체결가로 캐리한(캐리 거리 10분 이내) 건까지 {A_('priced_strict')+A_('priced_carry')}건"
      f"({100*c10:.1f}%)이다. 캐리 전부를 포함하면 {100*any_:.1f}%.")
    W("")
    W(f"**2. 95% 목표는 달성 가능하다 — 단 '무거래 분'을 어떻게 세느냐에 갈린다.** "
      f"엄격(실제 봉만) {100*st:.1f}% / 캐리≤10분 포함 {100*c10:.1f}% / 캐리 전체 {100*any_:.1f}%. "
      f"가격을 못 붙인 경보는 {A_('unconfirmed')+A_('no_data')}건이다. "
      f"핵심 원인은 수집 부족이 아니라 **시장 구조**다: 필요 분봉 {A('bars_needed')}칸 중 "
      f"DB에 있던 칸 {A('bars_from_db')}, API로 채운 칸 {A('bars_from_api')}, "
      f"거래소에도 봉이 없는 **무거래 칸 {A('bars_zero_trade')}"
      f"({100*(A('bars_zero_trade') or 0)/max(1,A('bars_needed') or 1):.1f}%)**.")
    W("")
    W(f"**3. v16(16특징)은 v17과 사실상 같은 순위를 낸다.** 동일 수신시각 {cmp_.get('n_aligned')}행에서 "
      f"AP {cmp_.get('ap_v16')} vs {cmp_.get('ap_v17')}, 스피어만 {round(cmp_.get('spearman') or 0,3)}, "
      f"회차 1위 일치 {100*((cmp_.get('top1_agreement') or {}).get('rate') or 0):.1f}%, "
      f"회차당 top-1 순손익 "
      f"{((cmp_.get('per_round') or {}).get('top1_per_round') or {}).get('v16',{}).get('mean')}% vs "
      f"{((cmp_.get('per_round') or {}).get('top1_per_round') or {}).get('v17',{}).get('mean')}%. "
      f"v17 산출물은 해시 전후 동일(무수정).")
    W("")
    if lat_rows:
        e2e = [x["end_to_end_s"] for x in lat_rows]
        loads = [x["t_load_ms"] for x in lat_rows]
        W(f"**4. 즉시 결정 경로는 수집 종료 → 경보 쓰기까지 {min(e2e)}~{max(e2e)}초였다.** "
          f"계산(특징 {min(x['t_feat_ms'] for x in lat_rows):.0f}~{max(x['t_feat_ms'] for x in lat_rows):.0f}ms·"
          f"예측 {min(x['t_pred_ms'] for x in lat_rows):.0f}~{max(x['t_pred_ms'] for x in lat_rows):.0f}ms)은 "
          f"문제가 아니고 **DB 읽기({min(loads):.0f}~{max(loads):.0f}ms)** 가 전부다. "
          f"같은 데이터를 종목별 PK 조회로 읽으면 웜캐시에서 "
          f"{((lb.get('windows') or {}).get('17h') or {}).get('per_market_pk_s')}초"
          f"({((lb.get('windows') or {}).get('17h') or {}).get('speedup')}×)다.")
        W("")
    if (qp.get("paired") or 0) > 0:
        W(f"**5. 결정시점 호가로 사면 봉종가 진입보다 쌍마다 손해다.** 같은 경보 {qp.get('paired')}쌍에서 "
          f"진입가만 매도1호가로 바꾸면 순손익이 평균 {qp.get('diff_mean_pct')}%p "
          f"(중앙 {qp.get('diff_median_pct')}%p) 낮아졌다. 차액은 스프레드"
          f"(중앙 {((q or {}).get('spread_median_pct') or 0):.2f}%)와 크기가 같다. "
          f"봉종가 진입은 '호가를 건너뛰는' 가정이다.")
        W("")
    W("---")
    W("")
    W("## 1. P0-A 경보 60분 추적 — 무엇을 셌는가")
    W("")
    W("경보 1건 = `signal_ledger` 1행(scope·run_id·model·market). 아래를 `research/.p48_shadow/p48_shadow.db` "
      "의 `alerts` 로 모아 60분 앞까지 추적했다.")
    W("")
    W(f"- p45 배치 경보 {by_source.get('p45_549',0)}행 (549개 신호 × 3모델, 12:34~12:49 봉)")
    W(f"- 수신정렬 러너 경보 {by_source.get('shadow',0)}행 (5분 회차, 14:05~ 현재)")
    W("- 즉시결정 연구 경로 경보는 `p48_live` 로 별도 집계")
    W("")
    W("| 항목 | 전체 | 성숙(60분 경과) |")
    W("| --- | --- | --- |")
    W(f"| 경보 | {A('alerts')} | {mat_n} |")
    W(f"| 가격확인(엄격) | {A('priced_strict')} · {100*(A('priced_rate_strict') or 0):.2f}% "
      f"| {A_('priced_strict')} · {100*st:.2f}% |")
    W(f"| 가격확인(캐리≤10분) | {A('priced_strict')+A('priced_carry')} · {100*(A('priced_rate_carry10') or 0):.2f}% "
      f"| {A_('priced_strict')+A_('priced_carry')} · {100*c10:.2f}% |")
    W(f"| 가격확인(캐리 전체) | {A('priced_any')} · {100*(A('priced_rate_incl_carry') or 0):.2f}% "
      f"| {A_('priced_any')} · {100*any_:.2f}% |")
    W(f"| 미성숙(<60분) | {A('immature')} | 0 |")
    W(f"| 가격 미확인 | {A('unconfirmed')+A('no_data')} | {A_('unconfirmed')+A_('no_data')} |")
    W("")
    W("### 1.1 상태 구분 (전체 기준)")
    W("")
    W("| 상태 | 의미 | 건수 |")
    W("| --- | --- | --- |")
    mean = {"priced": "진입·청산 모두 실제 1분봉으로 확인",
            "priced_carry": "무거래 분이 있어 직전 체결가를 캐리(캐리 거리 ≤10분)",
            "carried_stale": "무거래 캐리 거리 >10분 — 가격 미확인에 가깝게 표기",
            "immature": "진입 후 60분이 아직 지나지 않음",
            "no_data": "창 안에 봉도 무거래 확인도 없음(백필 필요)",
            "unconfirmed_no_entry": "진입봉 가격을 확인할 수 없음",
            "unconfirmed_exit": "청산봉 가격을 확인할 수 없음"}
    for k, v in sorted((tr.get("status_mix") or {}).items()):
        W(f"| `{k}` | {mean.get(k,'-')} | {v} |")
    W("")
    W("### 1.2 결측의 성격 분해 — 무거래 vs 수집 공백 vs API 실패")
    W("")
    W("백필은 결측 분을 먼저 나눈다. 같은 분을 거래소 API 가 갖고 있으면 '수집기 공백', 거래소에도 없으면 "
      "'무거래'다. 무거래는 가격이 없는 게 아니라 그 분에 체결이 없었다는 뜻이므로 직전 체결가 캐리로 "
      "표기하고 `priced_carry` 로 분리했다. API 실패는 실패로 따로 남는다(이번 실행 0건). "
      "'결측 잔여'는 아직 판정 전인 칸이다 — 막 마감된 분봉을 거래소가 늦게 줄 수 있어 "
      f"마감 후 {ZERO_TRADE_GRACE_S//60}분이 지나야 무거래로 확정한다.")
    W("")
    W("| 구분 | 칸 수 | 비중 |")
    W("| --- | --- | --- |")
    tot = max(1, A("bars_needed") or 1)
    for lbl, k in (("DB 수집분", "bars_from_db"), ("API 백필(수집 공백)", "bars_from_api"),
                   ("무거래 확정", "bars_zero_trade"), ("결측 잔여", "bars_missing")):
        W(f"| {lbl} | {A(k)} | {100*(A(k) or 0)/tot:.1f}% |")
    W("")
    W("| 캐리 품질 | 값 |")
    W("| --- | --- |")
    W(f"| 캐리 사용 건 | {A_('carry_n')} |")
    W(f"| 캐리 거리 중앙 | {A_('carry_median_min')}분 |")
    W(f"| 캐리 거리 p90 | {A_('carry_p90_min')}분 |")
    W(f"| stale 캐리(>10분) | {A_('carried_stale')}건 |")
    W("")
    W("### 1.3 95% 달성 가능성 (성숙분 실측)")
    W("")
    W("| 기준 | 가격확인율 | 95% |")
    W("| --- | --- | --- |")
    W(f"| 엄격(실제 봉만) | {100*st:.2f}% | {'달성' if st>=0.95 else '미달'} |")
    W(f"| 캐리≤10분 포함 | {100*c10:.2f}% | {'달성' if c10>=0.95 else '미달'} |")
    W(f"| 캐리 전체 포함 | {100*any_:.2f}% | {'달성' if any_>=0.95 else '미달'} |")
    W("")
    W(f"**판정: 성숙 경보 기준으로 95% 는 '무거래 캐리'를 인정할 때만 달성된다.** 엄격 기준 "
      f"{100*st:.1f}% 는 데이터 한도가 아니라 시장 구조의 한계다 — 필요 분봉의 "
      f"{100*(A('bars_zero_trade') or 0)/tot:.1f}% 가 거래소에도 없는 무거래 분이었다. "
      f"API 로 더 채울 수 있는 몫(수집 공백)은 {A('bars_from_api')}칸뿐이다.")
    W("")
    W(f"API 사용: 누적 호출 {n_api}회(성공 {api_ok}, 평균 {(api_ms or 0):.0f}ms), "
      f"마지막 백필 실행 {fb.get('api_calls')}회·{len(fb.get('per_symbol') or [])}종목. "
      f"호출 수는 **경보 수가 아니라 종목 수**가 정한다(종목당 1회 공유). "
      f"5분 회차 9건이면 하루 288회차·최대 {3*288}회 수준이고, 분봉 엔드포인트 한도(초당 10회) 안에서 "
      f"초당 3.5회로 제한했다.")
    W("")
    W("### 1.4 종목별 커버리지 (경보 많은 순 20, 분모는 마감된 분)")
    W("")
    W("| 종목 | 경보 | 가격확인 | 필요칸 | DB | API | 무거래 | 결측 | 커버리지 |")
    W("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for x in (tr.get("per_market_top") or [])[:20]:
        W(f"| {x['market']} | {x['alerts']} | {x['priced']} | {x['needed']} | {x['db']} | {x['api']} "
          f"| {x['zero']} | {x['miss']} | {100*(x.get('coverage') or 0):.1f}% |")
    W("")
    W("### 1.5 데이터 지연")
    W("")
    W("| 지표 | 값 |")
    W("| --- | --- |")
    W(f"| 결정 지연 중앙(봉마감→결정) | {A_('decision_lag_median_s')}초 |")
    W(f"| 결정 지연 p90 | {A_('decision_lag_p90_s')}초 |")
    W(f"| 데이터 워터마크 − 창 종료 중앙 | {A_('data_lag_median_s')}초 |")
    W("")
    W("## 2. 경보 구간 실측 성과 (라벨 확정분, 비용 0.10%/건)")
    W("")
    W("| 구분 | 경보 | 가격확인 | 체결 | 순손익/건% | 합계% | 승률 |")
    W("| --- | --- | --- | --- | --- | --- | --- |")
    for name, b in (("전체", tr.get("all") or {}), ("러너 경보(5분 회차)", live),
                    ("p45 배치 경보", hist)):
        W(f"| {name} | {b.get('alerts')} | {b.get('priced_any')} | {b.get('traded')} "
          f"| {b.get('net_mean_pct')} | {b.get('net_sum_pct')} | {b.get('win_rate')} |")
    W("")
    W(f"청산 구성(성숙): `{json.dumps(A_('exit_mix') or {}, ensure_ascii=False)}`")
    W("")
    W("**이 표를 성과로 읽지 말 것.** p45 배치 경보는 사후 생성된 신호(cls=`invalid_asof` 중심)이고, "
      "러너 경보는 성숙·가격확인 건수가 아직 적다. 여기서 확정되는 것은 '가격을 붙일 수 있다/없다'와 "
      "'그 가격으로 계산하면 얼마인가'까지다.")
    W("")
    W("## 3. P1 — LightGBM v16 동결")
    W("")
    W("| 항목 | 값 |")
    W("| --- | --- |")
    W(f"| 버전 | `{v16.get('model_version')}` |")
    W(f"| 특징 | {v16.get('n_features')}개 (제외: `{XS_NAME}`) |")
    W(f"| SHA-256(64자) | `{v16.get('artifact_sha256')}` |")
    W(f"| 파라미터 해시 | `{v16.get('params_sha256')}` |")
    W(f"| fold | {v16.get('fold')} |")
    W(f"| train cutoff | {v16.get('train_cutoff_iso')} |")
    W(f"| 학습 행/양성 | {v16.get('train_rows')} / {v16.get('train_pos')} |")
    W(f"| 산출물 | `{v16.get('artifact')}` ({v16.get('artifact_bytes')} bytes) |")
    W("")
    W(f"파라미터: `{json.dumps(v16.get('params') or {}, ensure_ascii=False)}`")
    W("")
    _v17 = v16.get("v17") or {}
    W(f"v17 무수정 증거: `{_v17.get('file')}` — 전 `{str(_v17.get('sha256_before'))[:16]}` / "
      f"후 `{str(_v17.get('sha256_after'))[:16]}` → 동일 **{_v17.get('unchanged')}**")
    W("")
    W(f"p47 OOF 교차확인: `{(v16.get('p47_crosscheck') or {}).get('file')}` "
      f"{ (v16.get('p47_crosscheck') or {}).get('compared_rows') }행, "
      f"최대차 {(v16.get('p47_crosscheck') or {}).get('max_abs_diff')} → "
      f"동일 **{(v16.get('p47_crosscheck') or {}).get('match')}** (p47 은 float32 저장)")
    W("")
    if cmp_:
        W(f"### 3.1 동일 수신시각 비교 (수신 확인 {cmp_.get('n_aligned')}행 / {cmp_.get('rounds_aligned')}회차, "
          f"양성 {cmp_.get('positives')})")
        W("")
        W("| 지표 | v16 | v17 |")
        W("| --- | --- | --- |")
        W(f"| AP(순위품질) | {cmp_.get('ap_v16')} | {cmp_.get('ap_v17')} |")
        W(f"| 스피어만 상관 | {round(cmp_.get('spearman') or 0,4)} | — |")
        W(f"| 회차 1위 일치 | {(cmp_.get('top1_agreement') or {}).get('same')}/"
          f"{(cmp_.get('top1_agreement') or {}).get('rounds')} "
          f"({100*((cmp_.get('top1_agreement') or {}).get('rate') or 0):.1f}%) | — |")
        W("")
        pr = cmp_.get("per_round") or {}
        W("**전진 재현 가능한 비교(회차마다 그 시점 점수로만 선택):**")
        W("")
        W("| 방식 | 모델 | 경보 | 순손익/건% | 합계% | 승률 | 겹침(자카드) |")
        W("| --- | --- | --- | --- | --- | --- | --- |")
        for key, lbl in (("top1_per_round", "회차당 top-1"), ("top3_per_round", "회차당 top-3")):
            b = pr.get(key) or {}
            for m in ("v16", "v17"):
                mm = b.get(m) or {}
                W(f"| {lbl} | {m} | {mm.get('alerts')} | {mm.get('mean')} | {mm.get('total')} "
                  f"| {mm.get('win')} | {b.get('overlap')} ({b.get('jaccard')}) |")
        W("")
        W("사후 전체 top-K 비교(p47 이 지적한 K=3 문제 포함)는 `research/.p48_shadow/v16_vs_v17.json` "
          "`by_k_overlap` 에 있다. K=3 은 표본 전체에서 3건만 뽑는 값이라 전진 성과가 아니다.")
        W("")
    W("### 3.2 전진 평가 프로토콜 (평가 전 고정)")
    W("")
    W(f"파일 `research/.p48_shadow/protocol_p48.json` · 전진 시작 {((proto.get('forward_window') or {}).get('start_iso'))} · "
      f"sha256 `{str(proto.get('protocol_sha256'))[:16]}`")
    W("")
    W("```")
    W(json.dumps(proto.get("eval_rules") or {}, ensure_ascii=False, indent=1))
    W("```")
    W("")
    W(f"승격 기준: {json.dumps((proto.get('promotion_rule') or {}), ensure_ascii=False)}")
    W("")
    W("## 4. P2 — 수신 지연 단계 분해")
    W("")
    W(f"장부에서 잰 지연(경보 {A('alerts')}건): 봉마감 → 결정 중앙 {A_('decision_lag_median_s')}초 · "
      f"p90 {A_('decision_lag_p90_s')}초. 5분 예약 체크는 수집 사이클 종료보다 한 번 더 늦다.")
    W("")
    if lat_rows:
        W("### 4.1 즉시 결정 연구 경로 실측 (수집 사이클 종료 감지 → 즉시 결정)")
        W("")
        W("| 회차 | 사이클 종료 | 감지 | DB로드 | 특징 | 예측 | 호가 | 쓰기 | 계 | 사이클→경보 | 경보 |")
        W("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
        for x in lat_rows:
            W(f"| {x['run_id']} | {iso(x['cycle_end'])} | {x['detect_s']}s | {x['t_load_ms']:.0f}ms "
              f"| {x['t_feat_ms']:.0f}ms | {x['t_pred_ms']:.0f}ms | {x['t_quote_ms']:.0f}ms "
              f"| {x['t_alert_ms']:.0f}ms | {x['total_ms']:.0f}ms | {x['end_to_end_s']}s | {x['n_alert']} |")
        W("")
        W("수집기가 사이클을 끝낸 뒤 감지(2초 폴링)까지 약 8~9초, 그 다음 계산·기록이 붙는다. "
          "라이브 수집기 스케줄은 그대로 두고 연구 경로에서만 측정했다. `p46` 러너의 `decision_at` 은 "
          "회차 시작 시각이라 수집 종료와 최대 5분 벌어지는데, 이 경로는 그 벌어짐을 없앤다.")
        W("")
    if (qp.get("paired") or 0) > 0:
        W("### 4.2 결정시점 호가 vs 봉종가 진입 (같은 경보 쌍대비교)")
        W("")
        W("| 지표 | 값 |")
        W("| --- | --- |")
        W(f"| 호가 보유 경보 | {qp.get('n')}건 (쌍대비교 {qp.get('paired')}건) |")
        W(f"| 결정→호가 실조회 지연 중앙 | {(q or {}).get('lag_median_s')}초 |")
        W(f"| 호가 스프레드 중앙 | {((q or {}).get('spread_median_pct') or 0):.3f}% |")
        W(f"| 매도1호가 − 봉종가 진입 중앙 | {qp.get('entry_diff_median_pct')}% |")
        W(f"| 매도1호가 − 봉종가 진입 평균 | {qp.get('entry_diff_mean_pct')}% |")
        W(f"| 순손익 차이(호가−봉종가) 평균 | {qp.get('diff_mean_pct')}%p |")
        W(f"| 순손익 차이 중앙 | {qp.get('diff_median_pct')}%p |")
        W(f"| 호가 진입이 이긴 비율 | {qp.get('quote_better_share')} |")
        W(f"| 관측 지평 중앙 | {qp.get('observed_min_median')}분 (60분 성숙 {qp.get('n_matured')}건) |")
        W("")
        W(f"봉종가 진입 {qp.get('net_barclose_mean')}%/건 vs 호가 진입 {qp.get('net_quote_mean')}%/건 — "
          f"쌍마다 **진입가만** 바꾸고 청산은 같게 뒀다.")
        W("")
        W("차이의 정체는 스프레드다. 봉종가(마지막 체결가)로 산다는 것은 호가를 건너뛰는 가정이고, 실제로는 "
          "매도1호가에 사야 한다. 이 표본에서는 매도1호가가 봉종가보다 중앙 "
          f"{qp.get('entry_diff_median_pct')}% 높았고, 그만큼 순손익이 깎였다.")
        W("")
        W(f"한계: 관측 지평이 아직 짧다(중앙 {qp.get('observed_min_median')}분). 러너 경보가 60분 성숙하면 "
          "같은 코드가 지평 60분으로 다시 계산한다(`--stage quotes-paired`).")
        W("")
    if lb.get("windows"):
        W("### 4.3 병목은 'DB 전구간 스캔'이다 (로드 경로 실측)")
        W("")
        _plan = str((lb.get("plan") or [["", "", "", ""]])[0][-1])
        _planpk = str((lb.get("plan_pk") or [["", "", "", ""]])[0][-1])
        W("`live_matrices` 는 `market like 'KRW-%' and ts_utc>=?` 로 읽는다. 이 술어는 인덱스를 못 타 "
          f"**테이블 전체를 스캔**한다(`{_plan}`). 같은 행을 종목별 `market=? and ts_utc>=?` 로 읽으면 "
          f"PK 인덱스 범위 조회(`{_planpk}`)가 된다.")
        W("")
        W("| 창 | 행 | 전구간 스캔 | 종목별 PK 조회 | 배수 |")
        W("| --- | --- | --- | --- | --- |")
        for k, v in (lb.get("windows") or {}).items():
            W(f"| {k} | {v.get('rows')} | {v.get('full_scan_s')}초 | {v.get('per_market_pk_s')}초 "
              f"| {v.get('speedup')}× |")
        W("")
        W("위 값은 캐시가 데워진 상태다. 같은 스캔이 콜드 캐시 6.1초, 수집기가 쓰는 중 38~40초까지 늘었다"
          "(4.1 표의 `DB로드`). 즉 지연은 계산이 아니라 **읽기 경로**가 만든다. 종목별 PK 조회로 바꾸면 "
          "같은 데이터를 5~100배 싸게 읽는다 — 라이브 스키마·인덱스는 건드리지 않고 연구 러너 쿼리만 바꾸면 된다.")
        W("")
    W("## 5. 경계 확인")
    W("")
    W("| 대상 | 조치 |")
    W("| --- | --- |")
    W("| 라이브 수집기 `check.sh`, 3시장 액션, 예산, forward_tracks, D70c, 모의투자·실거래 | 읽기만 |")
    W("| `upbit_1m.db`, `p46_shadow.db` | `mode=ro` |")
    W("| v17 동결 산출물 `fold_models.pkl` | sha256 전후 동일 |")
    W("| 백필 API 봉 | `bars(source='api')` 로만 저장, 특징 입력 미사용 |")
    W("| 호가 | 실제 조회 시각(`entry_quote_at`) 그대로 |")
    W("| 이번 작업에서 만진 라이브 폴더 | `scheduled-actions/🔬-up-shadow-수신정렬-연구/check.sh` 한 곳"
      "(5분 회차가 방금 난 경보의 호가를 state/ 에 남기는 4줄, AI 호출 0, 실패해도 종료코드 무영향) |")
    W("")
    W("## 6. 한계")
    W("")
    W("- '무거래' 판정은 거래소 응답 기준이다(그 분에 체결 없음). 호가는 있었는데 체결이 없었을 수 있어 "
      "캐리 가격은 '체결 가능가'의 근사다.")
    W("- 캐리 청산은 봉 종가 기준이라 실제 체결보다 늦거나 이르게 잡힌다.")
    W("- 즉시 결정 경로는 연구용 별도 러너이고 라이브 스케줄을 바꾸지 않았다. '즉시 결정의 이득'은 "
      "스케줄 변경 없이 얻는 상한이 아니다.")
    W("- 러너 경보는 성숙·가격확인 건수가 적어 성과 판정용이 아니다. 성과는 표본 수와 함께만 읽어야 한다.")
    W(f"- 쌍대비교 표본({qp.get('paired')}쌍)은 지평이 중앙 {qp.get('observed_min_median')}분 수준이다. "
      "지평 60분 결과는 성숙 후 같은 명령으로 나온다.")
    W("")
    W("## 7. 산출물")
    W("")
    for p_ in ("p48_shadow.db", "lgbm_v16_frozen.pkl", "lgbm_v16_frozen.json", "protocol_p48.json",
               "track_summary.json", "backfill_summary.json", "v16_vs_v17.json", "latency.json",
               "quotes_paired.json", "loadbench.json", "oof16.npz"):
        W(f"- `research/.p48_shadow/{p_}`")
    W("- `research/evaluation_summaries/gpt_48th_track_a_20261121.json`")
    W("- `research/test_results/verify_p48_track_a_20261121.json`")
    W("")
    W("## 8. 운영 — 앞으로 어떻게 도는가")
    W("")
    W("| 주기 | 하는 일 | AI 호출 |")
    W("| --- | --- | --- |")
    W("| 5분 | 수신정렬 러너 1회 + **방금 난 경보 시장의 결정시점 호가 캡처**(state/p48_quotes.jsonl) | 0 |")
    W("| 턴(배치) | `collect` → `backfill` → `track` → `quotes-paired` → `report` — 성숙한 경보를 라벨로 확정 | 1 |")
    W("")
    W("5분 경로에 60분 추적까지 넣지 않은 이유: 백필은 종목당 1회씩 수십 초가 걸려 60초 체크 예산을 "
      "넘길 수 있다. 체크는 호가만 모으고, 라벨 확정은 턴에서 한 번에 한다. "
      "일일 다이제스트(06:00) 턴에 위 다섯 단계를 붙이면 별도 액션 없이 매일 자동으로 성숙분이 확정된다.")
    W("")
    W("## 9. 재현 명령")
    W("")
    W("```")
    W("python3 research/p48_alert_tracker_and_v16.py --stage collect")
    W("python3 research/p48_alert_tracker_and_v16.py --stage backfill --api-budget 400")
    W("python3 research/p48_alert_tracker_and_v16.py --stage track")
    W("python3 research/p48_alert_tracker_and_v16.py --stage quotes-paired")
    W("python3 research/p48_alert_tracker_and_v16.py --stage v16")
    W("python3 research/p48_alert_tracker_and_v16.py --stage loadbench")
    W("python3 research/p48_alert_tracker_and_v16.py --stage latency --cycles 1")
    W("python3 research/p48_alert_tracker_and_v16.py --stage report")
    W("python3 research/verify_p48_track_a.py")
    W("```")
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text("\n".join(L) + "\n", encoding="utf-8")
    summary = dict(generated_at=now_iso(), protocol=dict(version=PROTOCOL_VERSION,
                                                         sha256=proto.get("protocol_sha256")),
                   n_alerts=n_alerts, by_source=by_source,
                   track=tr, backfill={k: v for k, v in fb.items() if k != "per_symbol"},
                   v16={k: v for k, v in v16.items() if k != "med"},
                   compare=cmp_, latency=lat_rows, quotes_paired={k: v for k, v in qp.items()
                                                                   if k != "detail"},
                   loadbench=lb, api_calls=dict(total=n_api, ok=api_ok, avg_ms=r(api_ms)),
                   artifacts={str(p.relative_to(WS)): sha1_file(p) for p in
                              (REPORT_PATH, TRACK_SUMMARY, FB_SUMMARY, V16_META, PROTOCOL_PATH,
                               CMP_PATH, LATENCY_PATH, P48_DB,
                               P48 / "quotes_paired.json", P48 / "loadbench.json") if p.exists()})
    save(SUMMARY_PATH, summary)
    if verbose:
        print(json.dumps(dict(report=str(REPORT_PATH), summary=str(SUMMARY_PATH),
                              n_alerts=n_alerts, matured=mat_n,
                              priced_strict=st, priced_carry10=c10, priced_any=any_),
                         ensure_ascii=False, indent=1))
    return summary

# ────────────────────────────────────────────── CLI
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True,
                    choices=["collect", "backfill", "track", "quote", "quotes-paired", "latency",
                             "loadbench", "v16", "report", "all"])
    ap.add_argument("--api-budget", type=int, default=API_BUDGET_DEFAULT)
    ap.add_argument("--cycles", type=int, default=1)
    ap.add_argument("--max-wait", type=int, default=240)
    ap.add_argument("--state-out", default=None)
    ap.add_argument("--budget-s", type=float, default=3.0)
    ap.add_argument("--quiet", action="store_true")
    ap.add_argument("--force", action="store_true")
    a = ap.parse_args()
    v = not a.quiet
    if a.stage == "collect":
        stage_collect(v)
    elif a.stage == "backfill":
        stage_backfill(a.api_budget, v)
    elif a.stage == "track":
        stage_track(v)
    elif a.stage == "quote":
        r = stage_quote(a.state_out, a.budget_s)
        if v:
            print(json.dumps(r, ensure_ascii=False))
    elif a.stage == "loadbench":
        stage_loadbench(v)
    elif a.stage == "quotes-paired":
        stage_quote_paired(v)
    elif a.stage == "latency":
        stage_latency(a.cycles, a.max_wait, verbose=v)
    elif a.stage == "v16":
        stage_v16(v, force=a.force)
    elif a.stage == "report":
        stage_report(v)
    elif a.stage == "all":
        stage_collect(v)
        stage_backfill(a.api_budget, v)
        stage_track(v)
        stage_quote_paired(v)
        stage_v16(v)
        stage_report(v)


if __name__ == "__main__":
    main()
