#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p52_track_b_2stage_pnl.py — GPT 52차 트랙B (P3·P2·P4)

  P3  손실원인 직접분석: 과거 알림을 **결정시점 이전 정보만**으로 5개 범주로 분류하고
      실제 순손익(SL -3% / TP +5% / 60분 고정)을 범주별로 측정. 필터 시 '회피 손실'과
      '놓친 급등이익'을 함께 계산. 사후 사건 존재를 매수 필터로 쓰지 않는다.
  P2  기대순손익 2단계 모델
      1단계: 302종목 전 종목·전 회차 기록(제외 사유 포함) + 규칙/v16/v17/신규 후보를
             **동일 결정시점 가용성**(past_60 as-of, 미래 60분 미사용)으로 비교
      2단계: 스프레드·주문크기 대 호가잔량·직전 마감봉 거래대금·기대순손익·손절위험·
             수집지연·호가 신선도·최근 과열을 게이트로. 호가가 +5초 늦게 오면
             order_decision_at 을 quote_received_at 으로 옮기고 그 이후에만 진입.
      점수 목표를 '급등확률'에서 **거래당 기대순손익**으로 전환(기대순손익 미달 = 무거래).
  P4  전진 섀도 A/B/C/D: 동일 수신데이터·동일 타임스탬프·동일 예산(15/일)·동일 비용식.
      A 동결 전략(기준선) / B 기존 모델 + 실측 호가·유동성 게이트 / C 2단계 모델 /
      D 무거래(0% 수익·0% 비용). 미체결·건너뜀은 삭제하지 않고 따로 집계.
      승격 게이트: >=14일, >=300 독립 가격확인 전진 거래(15/일이면 최소 20일), 95%CI 하한>0.

경계(엄수)
  · 라이브 수집기·예산·D70c·동결모델·forward_tracks·모의투자·실거래 **무수정**.
    upbit_1m.db / p48_shadow.db / p51·p49 산출물은 `mode=ro` 읽기만.
  · 모든 쓰기는 research/.p52_shadow/track_b_* 와 이 작업 소유 산출물(스크립트·보고서·요약·검증결과)뿐.
  · 테스트 PASS 는 수익성 근거가 아니다. 승격·자동활성은 어떤 경우에도 하지 않는다.

단계
  boundary   라이브 파일·DB 해시 스냅샷(start/final)
  panel      302종목 1분봉 → 5분 결정격자 판넬(결정시점 이전 특징만)·라벨·사건·거래결과
  quotes     실측 호가·호가잔량 표(오늘 캡처, 시장별 프록시) — as-of 한계 명시
  protocol   문턱값을 **학습구간만**으로 고정하고 sha256 동결(평가 전)
  train      fold별 인과 학습(purge 60분+embargo 30분): logistic/v16/v17/기대순손익 회귀/손절위험
  loss       P3 손실원인 분류·범주별 순손익·필터 회피손실/놓친이익
  stage12    P2 1단계(전 종목 기록·탐지기 비교) + 2단계 게이트(as-of 진입시각 이동)
  shadow     P4 A/B/C/D 동일조건 비교 + 승격 게이트
  forward    실수신(bar_receipts) as-of 재생 + 라이브 섀도 실적 + 전진 원장 시드
  report     보고서(.md) + 요약(.json)
  telegram   [변경적용 · 52차 트랙B] 전송

사용
  <WORKSPACE>/.venv_research/bin/python research/p52_track_b_2stage_pnl.py --stage all
"""
from __future__ import annotations

import argparse
import collections
import datetime as _dt
import hashlib
import json
import math
import os
import sqlite3
import time
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
UP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
P48_DB = RES / ".p48_shadow" / "p48_shadow.db"
P48_FROZEN = RES / ".p48_shadow" / "lgbm_v16_frozen.pkl"
P51_EVAL = RES / ".p51_shadow" / "eval_p51.json"
P51_SPREAD = RES / ".p51_shadow" / "spread_table_p51.json"
P49_OB = RES / ".p49_shadow" / "orderbook_econ_p49.json"

OUT = RES / ".p52_shadow"
BARS_NPZ = OUT / "track_b_bars.npz"
PANEL_NPZ = OUT / "track_b_panel.npz"
PANEL_JSON = OUT / "track_b_panel.json"
QUOTES_JSON = OUT / "track_b_quotes.json"
PROTOCOL_JSON = OUT / "track_b_protocol.json"
SCORES_NPZ = OUT / "track_b_scores.npz"
LOSS_JSON = OUT / "track_b_loss_causes.json"
STAGE12_JSON = OUT / "track_b_stage12.json"
SHADOW_JSON = OUT / "track_b_abcd_shadow.json"
FORWARD_JSON = OUT / "track_b_forward.json"
FORWARD_JSONL = OUT / "track_b_forward_shadow.jsonl"
BOUNDARY_FIRST = OUT / "track_b_boundary_first.json"
BOUNDARY_JSON = OUT / "track_b_boundary.json"
TG_JSON = OUT / "track_b_telegram.json"

SUMMARY_PATH = RES / "evaluation_summaries" / "gpt_52nd_track_b_20261121.json"
REPORT_PATH = RES / "reports" / "gpt_52nd_track_b_report_20261121.md"
TEST_RESULT_PATH = RES / "test_results" / "verify_p52_track_b_20261121.json"
TG_CONFIG = RES / ".telegram_config.json"

KST = _dt.timezone(_dt.timedelta(hours=9))
UTC = _dt.timezone.utc

MODEL_VERSION = "p52-up-302/2.0.0"
PROTOCOL_VERSION = "p52-trackB-proto/1.0.0"

# ── 사전 고정 상수(프로토콜) ────────────────────────────────────────────────
HORIZON = 60                  # 분
SURGE = 0.05                  # +5%
EVENT_COOLDOWN_MIN = 30
MIN_PRICE = 10.0
MIN_OBS_PAST = 20             # **결정시점 이전** 60분 중 실제 거래(봉) 관측 최소 분 (미래 미사용)
ROUND_MIN = 5
PURGE_MIN, EMBARGO_MIN = 60, 30
FOLDS = (0.40, 0.60, 0.80, 1.00)
RULE_ZVOL, RULE_R5 = 2.5, 0.01
FEE_PCT = 0.10                # 왕복 수수료
TP_PCT, SL_PCT = 5.0, -3.0
SPREAD_MULT_BASE = 1.00
SPREAD_MULT_MEASURED = 1.16
SPREAD_MULT_WORST = 2.00
BUDGET_PER_DAY = 15
COOLDOWN_MIN = 60
ORDER_KRW = 1_000_000.0       # 모의투자 1종목 가상 100만원 (주문크기)
N_BOOT = 4000
SEED = 52

# 수집지연 실측(11-21 bar_receipts): 회차 최신봉 수신 p50 21s/p90 55s + p48 end-to-end p50 47s
LAG_BAR_P50_S, LAG_BAR_P90_S = 21.0, 55.0
LAG_PROC_P50_S, LAG_PROC_P90_S = 47.0, 49.0
DECISION_LAG_S = LAG_BAR_P50_S + LAG_PROC_P50_S      # 68s
DECISION_LAG_P90_S = LAG_BAR_P90_S + LAG_PROC_P90_S  # 104s
QUOTE_EXTRA_S = 5.0           # 2단계 호가가 신호 +5초 뒤 도착하는 경우(as-of 규칙 시험)

BASE_FEATURES = ["f_ret_5m", "f_ret_15m", "f_ret_30m", "f_ret_60m", "f_range_5m", "f_range_15m",
                 "f_range_60m", "f_rvol_15m", "f_tv_accel", "f_z_vol_5m", "f_intraday_pos",
                 "f_dist_day_high", "f_dist_day_low", "f_atr14_pct", "f_price_log10",
                 "f_market_med60", "f_log_tv_60m"]
DERIVED_FEATURES = ["d_range60_z", "d_vol_z", "d_wick_buy", "d_div1560", "d_comp_ratio",
                    "d_quiet_abs", "d_dv_z", "d_rel60"]
ASOF_FEATURES = ["a_obs60", "a_tv60_krw", "a_last_age_min", "a_ret5max30", "a_prior_surge30"]
FEATURES = BASE_FEATURES + DERIVED_FEATURES + ASOF_FEATURES
V16_FEATURES = [f for f in BASE_FEATURES if f != "f_market_med60"]
V17_FEATURES = list(BASE_FEATURES)

# P3 범주 우선순위(사전 선언) — 겹치면 앞 범주가 이긴다. 겹침은 marginal 표로 따로 공개.
CAUSE_PRIORITY = ["post_surge_chasing", "excessive_spread_impact", "low_liquidity_dry",
                  "high_vol_drawdown", "false_ignition", "other"]
CAUSE_LABEL = {
    "post_surge_chasing": "급등 추격 진입(이미 터진 뒤)",
    "excessive_spread_impact": "스프레드·호가충격 과다",
    "low_liquidity_dry": "저유동성·무거래",
    "high_vol_drawdown": "고변동성·낙폭 진입",
    "false_ignition": "점화 전조만 있고 급등 없음",
    "other": "기타(구조적 원인 없음)",
}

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
    "research/p46_up_shadow_causality_and_models.py",
    "research/p48_alert_tracker_and_v16.py",
    "research/.p48_shadow/lgbm_v16_frozen.pkl",
    "research/.p48_shadow/lgbm_v16_frozen.json",
    "research/.p45_shadow/model_freeze.pkl",
    "research/.p45_shadow/up_shadow_research.db",
]


# ── 공통 유틸 ───────────────────────────────────────────────────────────────
def load(p, default=None):
    try:
        with open(p, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:  # noqa: BLE001
        return default


def save(p, obj):
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    with open(p, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1, default=_json_default)


def _json_default(o):
    if isinstance(o, (np.integer,)):
        return int(o)
    if isinstance(o, (np.floating,)):
        return float(o)
    if isinstance(o, np.ndarray):
        return o.tolist()
    return str(o)


def sha256_file(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for ch in iter(lambda: f.read(1 << 20), b""):
            h.update(ch)
    return h.hexdigest()


def sha1_file(p):
    h = hashlib.sha1()
    with open(p, "rb") as f:
        for ch in iter(lambda: f.read(1 << 20), b""):
            h.update(ch)
    return h.hexdigest()


def iso(ts):
    return _dt.datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def now_iso():
    return _dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def _clean(v):
    out = []
    for x in v:
        if x is None:
            continue
        try:
            f = float(x)
        except (TypeError, ValueError):
            continue
        if math.isfinite(f):
            out.append(f)
    return out


def mean(v):
    v = _clean(v)
    return round(float(np.mean(v)), 4) if v else None


def med(v):
    v = _clean(v)
    return round(float(np.median(v)), 4) if v else None


def pctl(v, q):
    v = _clean(v)
    return round(float(np.percentile(v, q * 100)), 4) if v else None


def connect_ro(path=UP_DB):
    c = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=60)
    c.execute("PRAGMA query_only=1")
    return c


def parse_ts_utc(s):
    """'2026-11-15T23:29:00' (UTC) → epoch"""
    d = _dt.datetime(int(s[0:4]), int(s[5:7]), int(s[8:10]), int(s[11:13]), int(s[14:16]),
                     int(s[17:19]) if len(s) > 17 else 0, tzinfo=UTC)
    return int(d.timestamp())


# ── 경계 스냅샷 ─────────────────────────────────────────────────────────────
def snapshot(kind):
    d = dict(at=now_iso(), kind=kind, files={}, db={})
    for rel in LIVE_FILES:
        p = WS / rel
        if p.exists():
            d["files"][rel] = dict(exists=True, sha1=sha1_file(p),
                                   mtime_iso=_dt.datetime.fromtimestamp(p.stat().st_mtime, KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"))
        else:
            d["files"][rel] = dict(exists=False)
    con = connect_ro()
    rows_n, mx = con.execute("select count(*), max(ts_kst) from candles_1m").fetchone()
    probe = con.execute("select market, ts_kst, close from candles_1m where rowid % 8191 = 0 "
                        "order by rowid limit 200").fetchall()
    con.close()
    d["db"] = dict(path=str(UP_DB), sha256=sha256_file(UP_DB), bytes=UP_DB.stat().st_size,
                   rows=int(rows_n), max_ts=mx, probe=[[r[0], r[1], float(r[2])] for r in probe])
    other = {}
    for rel in ("research/.p48_shadow/p48_shadow.db",):
        p = WS / rel
        if p.exists():
            other[rel] = dict(sha1=sha1_file(p), bytes=p.stat().st_size)
    d["readonly_dbs"] = other
    prev = load(RES / ".p51_shadow" / "boundary_p51.json") or {}
    same_as_prev = {}
    for k, v in (prev.get("files") or {}).items():
        if k in d["files"] and d["files"][k].get("exists"):
            same_as_prev[k] = (v.get("sha1") == d["files"][k]["sha1"])
    d["same_as_prev"] = dict(ref=".p51_shadow/boundary_p51.json", checked=len(same_as_prev),
                             all_same=all(same_as_prev.values()) if same_as_prev else None,
                             differing=[k for k, ok in same_as_prev.items() if not ok])
    return d


def boundary_compare():
    a, b = load(BOUNDARY_FIRST), load(BOUNDARY_JSON)
    if not a or not b:
        return dict(ok=False, reason="missing_snapshot")
    changed = [k for k in a["files"] if a["files"][k].get("sha1") != b["files"].get(k, {}).get("sha1")]
    da, db_ = a["db"], b["db"]
    same = da["sha256"] == db_["sha256"]
    probe_bad = []
    if not same:
        try:
            con = connect_ro()
            for m_, t_, c_ in da.get("probe") or []:
                r = con.execute("select close from candles_1m where market=? and ts_kst=?", (m_, t_)).fetchone()
                if r is None or abs(float(r[0]) - float(c_)) > 1e-9:
                    probe_bad.append([m_, t_])
            con.close()
        except Exception as e:  # noqa: BLE001
            probe_bad.append(["query_error", type(e).__name__])
    grew = int(db_.get("rows") or 0) >= int(da.get("rows") or 0)
    append_only = same or (grew and not probe_bad)
    return dict(ok=(not changed) and append_only, changed_files=changed, n_files=len(a["files"]),
                db_unchanged=same, db_append_only=append_only,
                db_rows=[da.get("rows"), db_.get("rows")], db_max_ts=[da.get("max_ts"), db_.get("max_ts")],
                db_probe_checked=len(da.get("probe") or []), db_probe_mismatch=probe_bad[:3],
                readonly_dbs_unchanged={k: (a.get("readonly_dbs", {}).get(k, {}).get("sha1") ==
                                            b.get("readonly_dbs", {}).get(k, {}).get("sha1"))
                                        for k in (a.get("readonly_dbs") or {})},
                prev_ref=(b.get("same_as_prev") or {}).get("ref"),
                prev_checked=(b.get("same_as_prev") or {}).get("checked"),
                prev_all_same=(b.get("same_as_prev") or {}).get("all_same"),
                prev_diff=(b.get("same_as_prev") or {}).get("differing"),
                first_at=a["at"], final_at=b["at"])


# ── 1분봉 로딩(긴 형식, 메모리 절약) ────────────────────────────────────────
def load_bars(force=False):
    """302종목 1분봉을 긴 형식(concat + offsets)으로 캐시. 팬데믹 없음 — 1.7M행 ≈ 50MB."""
    if BARS_NPZ.exists() and not force:
        z = np.load(BARS_NPZ, allow_pickle=True)
        return dict(markets=[str(x) for x in z["markets"]], offsets=z["offsets"],
                    ts=z["ts"], close=z["close"], high=z["high"], low=z["low"], vol=z["vol"])
    t0 = time.time()
    OUT.mkdir(parents=True, exist_ok=True)
    con = connect_ro()
    markets = [r[0] for r in con.execute("select distinct market from candles_1m order by market")]
    mi = {m: i for i, m in enumerate(markets)}
    rows = con.execute("select market, ts_utc, high, low, close, volume from candles_1m "
                       "order by market, ts_utc").fetchall()
    con.close()
    n = len(rows)
    ts = np.empty(n, dtype=np.int64)
    high = np.empty(n, dtype=np.float32)
    low = np.empty(n, dtype=np.float32)
    close = np.empty(n, dtype=np.float32)
    vol = np.empty(n, dtype=np.float32)
    offs = np.zeros(len(markets) + 1, dtype=np.int64)
    k = 0
    cur = None
    for m, t_, h_, l_, c_, v_ in rows:
        if m != cur:
            cur = m
            offs[mi[m]] = k
        ts[k] = parse_ts_utc(t_)
        high[k] = h_
        low[k] = l_
        close[k] = c_
        vol[k] = v_
        k += 1
    offs[len(markets)] = k
    # offsets: 각 종목 시작 위치 (마지막 = n)
    for i in range(len(markets) - 1, -1, -1):
        pass
    np.savez(BARS_NPZ, markets=np.array(markets), offsets=offs, ts=ts, close=close,
             high=high, low=low, vol=vol)
    print("bars", n, "markets", len(markets), "%.1fs" % (time.time() - t0))
    return dict(markets=markets, offsets=offs, ts=ts, close=close, high=high, low=low, vol=vol)


def sym_slice(B, s):
    a, b = int(B["offsets"][s]), int(B["offsets"][s + 1])
    return dict(ts=B["ts"][a:b], close=B["close"][a:b], high=B["high"][a:b],
                low=B["low"][a:b], vol=B["vol"][a:b])


# ── 스파스 테이블(구간 최대·최소 O(1)) ─────────────────────────────────────
def build_sparse(arr, fill, fn):
    n = len(arr)
    if n == 0:
        return [np.empty(0, dtype=np.float64)]
    tabs = [arr.astype(np.float64).copy()]
    k = 1
    while (1 << k) <= n:
        step = 1 << (k - 1)
        prev = tabs[-1]
        cur = np.empty(n - (1 << k) + 1, dtype=np.float64)
        cur = np.concatenate([fn(prev[:-step], prev[step:]), np.empty(0)]) if False else fn(prev[:len(prev) - step], prev[step:])
        tabs.append(cur)
        k += 1
    return tabs


def sparse_query(tabs, lo, hi, fn_default):
    """[lo, hi] 포함 구간 최대/최소. lo>hi → nan."""
    out = np.full(len(lo), np.nan, dtype=np.float64)
    ok = (hi >= lo)
    if not ok.any():
        return out
    ln = (hi[ok] - lo[ok] + 1).astype(np.int64)
    k = np.floor(np.log2(ln)).astype(np.int64)
    res = None
    for kk in np.unique(k):
        sel = k == kk
        a = tabs[int(kk)][lo[ok][sel]]
        b = tabs[int(kk)][hi[ok][sel] - (1 << int(kk)) + 1]
        v = np.fmax(a, b) if fn_default == "max" else np.fmin(a, b)
        if res is None:
            res = np.full(int(ok.sum()), np.nan)
        res[sel] = v
    out[ok] = res
    return out


def roll_dense(a, w, how="mean"):
    """(N,) 배열의 최근 w개 창 통계(NaN 허용)."""
    n = len(a)
    v = np.isfinite(a).astype(np.float64)
    x = np.where(np.isfinite(a), a, 0.0)
    cs = np.concatenate([[0.0], np.cumsum(x)])
    cn = np.concatenate([[0.0], np.cumsum(v)])
    cs2 = np.concatenate([[0.0], np.cumsum(x * x)])
    lo = np.maximum(0, np.arange(n) - w + 1)
    hi = np.arange(n) + 1
    cnt = cn[hi] - cn[lo]
    if how == "mean":
        out = np.where(cnt > 0, (cs[hi] - cs[lo]) / np.maximum(cnt, 1), np.nan)
    elif how == "std":
        m = np.where(cnt > 0, (cs[hi] - cs[lo]) / np.maximum(cnt, 1), np.nan)
        var = np.where(cnt > 1, (cs2[hi] - cs2[lo]) / np.maximum(cnt, 1) - m * m, np.nan)
        out = np.sqrt(np.maximum(var, 0.0))
    else:
        out = None
    return out


# ── 실측 호가·호가잔량 표(오늘 캡처 = 시장별 프록시) ─────────────────────────
def stage_quotes():
    ob = load(P49_OB) or {}
    sp51 = load(P51_SPREAD) or {}
    per = {}
    for b in ob.get("per_book") or []:
        sz = (b.get("sizes") or {}).get("1000000") or {}
        per[b["market"]] = dict(
            spread_pct=float(b.get("spread_pct") or 0.0),
            depth_ask_krw=float(b.get("depth_ask_krw") or 0.0),
            depth_bid_krw=float(b.get("depth_bid_krw") or 0.0),
            impact_1m_pct=max(0.0, float(sz.get("buy_impact_pct") or 0.0)),
            fill_1m=float(sz.get("buy_fill_ratio") or 0.0),
            tier=b.get("tier"), value_1m_krw=float(b.get("value_1m_krw") or 0.0),
            ask1=b.get("ask1"), bid1=b.get("bid1"),
        )
    measured51 = {k: float(v) for k, v in (sp51.get("measured") or {}).items()}
    tiers = collections.defaultdict(list)
    for m, q in per.items():
        tiers[q.get("tier") or "na"].append(q)
    tier_med = {}
    for t, qs in tiers.items():
        tier_med[t] = dict(
            spread_pct=float(np.median([q["spread_pct"] for q in qs])),
            depth_ask_krw=float(np.median([q["depth_ask_krw"] for q in qs])),
            impact_1m_pct=float(np.median([q["impact_1m_pct"] for q in qs])),
            fill_1m=1.0, n=len(qs))
    global_def = dict(spread_pct=float(sp51.get("global_median") or 0.3765),
                      depth_ask_krw=float(np.median([q["depth_ask_krw"] for q in per.values()])) if per else 3.0e7,
                      impact_1m_pct=float(np.median([q["impact_1m_pct"] for q in per.values()])) if per else 0.0,
                      fill_1m=1.0, n=len(per))
    out = dict(generated_at=now_iso(), order_krw=ORDER_KRW,
               sources=dict(p49_capture=ob.get("capture", {}), p49_generated_at=ob.get("generated_at"),
                            p51_spread_generated_at=sp51.get("generated_at"),
                            p51_n_measured=len(measured51),
                            capture_note="호가는 오늘(11-21) 1회 캡처다. 과거 5분 회차의 실제 호가가 아니다 "
                                        "→ 시장별 실측값을 상수 프록시로 쓰고, 스프레드 스트레스(x1.16·x2.0)로 민감도를 본다."),
               measured=per, tier_median=tier_med, default=global_def,
               spread_measured_51=measured51)
    save(QUOTES_JSON, out)
    print(json.dumps(dict(measured_markets=len(per), tiers=list(tier_med), default=global_def),
                     ensure_ascii=False))
    return out


def quote_rows(markets, syms, tv60, Q):
    """행별 스프레드·호가충격 — 실측 > (51차 실측 스프레드) > 거래대금 분위 중앙 > 전체 중앙."""
    per, tm, dflt = Q["measured"], Q["tier_median"], Q["default"]
    sp51 = Q.get("spread_measured_51") or {}
    vals = sorted(q["value_1m_krw"] for q in per.values()) or [0.0]
    q1, q2 = float(np.percentile(vals, 33)), float(np.percentile(vals, 66))
    sp = np.empty(len(syms), dtype=np.float64)
    imp = np.empty(len(syms), dtype=np.float64)
    src = collections.Counter()
    for i, s_ in enumerate(syms):
        mk = markets[int(s_)]
        q = per.get(mk)
        if q:
            sp[i] = sp51.get(mk, q["spread_pct"]); imp[i] = q["impact_1m_pct"]; src["p49_measured"] += 1
        elif mk in sp51:
            sp[i] = sp51[mk]; imp[i] = dflt["impact_1m_pct"]; src["p51_measured"] += 1
        else:
            v = float(tv60[i])
            t = "<5M" if v <= q1 else ("5-20M" if v <= q2 else "20-100M")
            base = tm.get(t) or dflt
            sp[i] = base["spread_pct"]; imp[i] = base["impact_1m_pct"]; src["tier_median"] += 1
    return sp, imp, dict(src), dict(q_cuts=[q1, q2])


# ── 판넬: 결정시점 이전 정보만 ─────────────────────────────────────────────
def stage_panel(force=False):
    if PANEL_NPZ.exists() and not force:
        z = np.load(PANEL_NPZ, allow_pickle=True)
        meta = load(PANEL_JSON) or {}
        return dict(X=z["X"], y=z["y"].astype(np.int64), label_obs=z["label_obs"].astype(bool),
                    as_of=z["as_of"].astype(np.int64), syms=z["syms"].astype(np.int64),
                    ridx=z["ridx"].astype(np.int64), rounds=z["rounds"].astype(np.int64),
                    gross=z["gross"].astype(np.float64), exit_code=z["exit_code"].astype(np.int64),
                    entry_at=z["entry_at"].astype(np.int64), entry_px=z["entry_px"].astype(np.float64),
                    hold_min=z["hold_min"].astype(np.int64), no_fill=z["no_fill"].astype(bool),
                    reason_counts=z["reason_counts"].astype(np.int64), meta=meta,
                    markets=[str(x) for x in z["markets"]],
                    spread=z["spread"].astype(np.float64), impact=z["impact"].astype(np.float64),
                    net_base=z["net_base"].astype(np.float64), net_meas=z["net_meas"].astype(np.float64),
                    net_worst=z["net_worst"].astype(np.float64))
    t0 = time.time()
    OUT.mkdir(parents=True, exist_ok=True)
    B = load_bars()
    markets = B["markets"]
    S = len(markets)
    lo = int(B["ts"].min())
    hi = int(B["ts"].max())
    first = int(math.ceil((lo + 60) / (ROUND_MIN * 60.0)) * ROUND_MIN * 60)
    rounds = np.arange(first, hi + 1, ROUND_MIN * 60, dtype=np.int64)
    N = len(rounds)
    reasons = ["no_bar", "price_floor", "short_history", "low_obs_past", "eligible"]
    reason_counts = np.zeros((N, len(reasons)), dtype=np.int64)

    # 1) 종목별 유효회차 수 → X 할당
    per_sym = []
    for s in range(S):
        sl = sym_slice(B, s)
        ts = sl["ts"]
        if len(ts) == 0:
            per_sym.append(dict(n=0))
            continue
        j = np.searchsorted(ts, rounds - 60, side="right") - 1
        have = j >= 0
        cj = np.where(have, sl["close"][np.clip(j, 0, len(ts) - 1)], np.nan)
        vj = np.where(have, sl["vol"][np.clip(j, 0, len(ts) - 1)], 0.0)
        k60 = np.searchsorted(ts, rounds - 3600, side="left")
        obs60 = np.where(have, j + 1 - k60, 0)
        hist = (rounds - int(ts[0])) >= 3600
        r0 = ~have
        r1 = have & ~(cj >= MIN_PRICE)
        r2 = have & (cj >= MIN_PRICE) & ~hist
        r3 = have & (cj >= MIN_PRICE) & hist & (vj <= 0)
        r4 = have & (cj >= MIN_PRICE) & hist & (vj > 0) & (obs60 < MIN_OBS_PAST)
        r5 = have & (cj >= MIN_PRICE) & hist & (vj > 0) & (obs60 >= MIN_OBS_PAST)
        reason_counts[:, 0] += r0.astype(np.int64)
        reason_counts[:, 1] += r1.astype(np.int64)
        reason_counts[:, 2] += r2.astype(np.int64)
        reason_counts[:, 3] += (r3 | r4).astype(np.int64)
        reason_counts[:, 4] += r5.astype(np.int64)
        per_sym.append(dict(n=int(r5.sum())))
    R = int(sum(p["n"] for p in per_sym))
    F = len(FEATURES)
    X = np.full((R, F), np.nan, dtype=np.float32)
    fi = {f: k for k, f in enumerate(FEATURES)}
    y = np.zeros(R, dtype=np.int8)
    label_obs = np.zeros(R, dtype=bool)
    as_of = np.zeros(R, dtype=np.int64)
    syms = np.zeros(R, dtype=np.int64)
    ridx = np.zeros(R, dtype=np.int64)
    gross = np.full(R, np.nan, dtype=np.float64)
    exit_code = np.full(R, -1, dtype=np.int64)
    entry_at = np.zeros(R, dtype=np.int64)
    entry_px = np.full(R, np.nan, dtype=np.float64)
    hold_min = np.zeros(R, dtype=np.int64)
    no_fill = np.zeros(R, dtype=bool)
    ret60_dense = np.full((S, N), np.nan, dtype=np.float32)
    events = []

    cur = 0
    for s in range(S):
        nrow = per_sym[s]["n"]
        if nrow == 0:
            continue
        sl = sym_slice(B, s)
        ts, c, h, l, v = sl["ts"], sl["close"], sl["high"], sl["low"], sl["vol"]
        n = len(ts)
        j = np.searchsorted(ts, rounds - 60, side="right") - 1
        have = j >= 0
        jc = np.clip(j, 0, n - 1)
        cj = np.where(have, c[jc], np.nan).astype(np.float64)
        k60 = np.searchsorted(ts, rounds - 3600, side="left")
        obs60 = np.where(have, j + 1 - k60, 0)
        hist = (rounds - int(ts[0])) >= 3600
        sel = have & (cj >= MIN_PRICE) & hist & (v[jc] > 0) & (obs60 >= MIN_OBS_PAST)
        idx = np.where(sel)[0]
        r = rounds[idx]
        jj = j[idx]

        def price_at(w, base_r):
            pos = np.searchsorted(ts, base_r - int(w * 60), side="right") - 1
            ok = pos >= 0
            return np.where(ok, c[np.clip(pos, 0, n - 1)], np.nan).astype(np.float64)

        cs_v = np.concatenate([[0.0], np.cumsum(v.astype(np.float64))])
        cs_v2 = np.concatenate([[0.0], np.cumsum(v.astype(np.float64) ** 2)])
        val = c.astype(np.float64) * v.astype(np.float64)
        cs_val = np.concatenate([[0.0], np.cumsum(val)])
        ratio = (h - l) / np.where(c > 0, c, np.nan)
        cs_ratio = np.concatenate([[0.0], np.cumsum(np.nan_to_num(ratio, nan=0.0))])
        n_ratio = np.concatenate([[0.0], np.cumsum(np.isfinite(ratio).astype(np.float64))])
        tab_hi = build_sparse(h, np.nan, np.fmax)
        tab_lo = build_sparse(l, np.nan, np.fmin)

        def rng(w):
            lo_i = np.searchsorted(ts, r - int(w * 60), side="left")
            mx = sparse_query(tab_hi, lo_i, jj, "max")
            mn = sparse_query(tab_lo, lo_i, jj, "min")
            return np.where(cj[idx] > 0, (mx - mn) / cj[idx], np.nan), mx, mn

        def vsum(w):
            lo_i = np.searchsorted(ts, r - int(w * 60), side="left")
            return cs_v[jj + 1] - cs_v[lo_i]

        Xs = {f: np.full(len(idx), np.nan) for f in FEATURES}
        for f, w in (("f_ret_5m", 5), ("f_ret_15m", 15), ("f_ret_30m", 30), ("f_ret_60m", 60)):
            Xs[f] = cj[idx] / price_at(w, r) - 1.0
        r5, mx5, mn5 = rng(5)
        r15, _, _ = rng(15)
        r60, _, _ = rng(60)
        Xs["f_range_5m"], Xs["f_range_15m"], Xs["f_range_60m"] = r5, r15, r60
        v5, v15, v60 = vsum(5), vsum(15), vsum(60)
        Xs["f_rvol_15m"] = v15 / np.where(v60 > 0, v60 / 4.0, np.nan)
        lo5 = np.searchsorted(ts, r - 300, side="left")
        lo60 = np.searchsorted(ts, r - 3600, side="left")
        dv5 = cs_val[jj + 1] - cs_val[lo5]
        dv60 = cs_val[jj + 1] - cs_val[lo60]
        Xs["f_tv_accel"] = dv5 / np.where(dv60 > 0, dv60 / 12.0, np.nan)
        mean60 = v60 / 60.0
        ss60 = cs_v2[jj + 1] - cs_v2[lo60]
        var60 = np.maximum(ss60 / 60.0 - mean60 ** 2, 0.0)
        Xs["f_z_vol_5m"] = np.where(var60 > 1e-12, (v5 / 5.0 - mean60) / np.sqrt(var60), np.nan)
        # 일중 고저(당일 시작~마지막 마감봉)
        day = (ts // 86400).astype(np.int64)
        dh = np.full(n, np.nan); dl = np.full(n, np.nan)
        for d in np.unique(day):
            cc = np.where(day == d)[0]
            dh[cc] = np.fmax.accumulate(h[cc].astype(np.float64))
            dl[cc] = np.fmin.accumulate(l[cc].astype(np.float64))
        dhi = dh[jj]; dlo = dl[jj]
        Xs["f_intraday_pos"] = (cj[idx] - dlo) / np.where(dhi > dlo, dhi - dlo, np.nan)
        Xs["f_dist_day_high"] = cj[idx] / np.where(dhi > 0, dhi, np.nan) - 1.0
        Xs["f_dist_day_low"] = cj[idx] / np.where(dlo > 0, dlo, np.nan) - 1.0
        a0 = np.maximum(0, jj - 13)
        cnt14 = jj + 1 - a0
        atr = np.where(cnt14 > 0, (cs_ratio[jj + 1] - cs_ratio[a0]) / np.maximum(cnt14, 1), np.nan) * 100.0
        Xs["f_atr14_pct"] = atr
        Xs["f_price_log10"] = np.log10(cj[idx])
        Xs["f_log_tv_60m"] = np.log10(np.maximum(cs_val[jj + 1] - cs_val[lo60], 1.0))
        # as-of 확장
        Xs["a_obs60"] = obs60[idx].astype(np.float64)
        Xs["a_tv60_krw"] = cs_val[jj + 1] - cs_val[lo60]
        Xs["a_last_age_min"] = (r - (ts[jj] + 60)) / 60.0
        ret5m = []
        for sft in range(6):
            br = r - 300 * sft
            p_now = price_at(5, br); p_prev = price_at(10, br)
            ret5m.append(p_now / p_prev - 1.0)
        ret5max = np.nanmax(np.vstack(ret5m), axis=0)
        Xs["a_ret5max30"] = ret5max
        Xs["a_prior_surge30"] = (ret5max >= SURGE).astype(np.float64)
        # 파생(최근 24시간 = 288격자)
        def z_of(a):
            m = roll_dense(a, 288, "mean"); s_ = roll_dense(a, 288, "std")
            return np.where(s_ > 1e-12, (a - m) / s_, np.nan)
        Xs["d_range60_z"] = z_of(r60)
        Xs["d_vol_z"] = z_of(Xs["f_rvol_15m"])
        Xs["d_dv_z"] = z_of(Xs["f_tv_accel"])
        Xs["d_div1560"] = Xs["f_ret_15m"] - Xs["f_ret_60m"]
        Xs["d_comp_ratio"] = r60 / np.where(atr > 1e-9, atr / 100.0, np.nan)
        Xs["d_quiet_abs"] = -np.abs(Xs["f_ret_5m"])
        Xs["d_wick_buy"] = (cj[idx] - mn5) / np.where(mx5 > mn5, mx5 - mn5, np.nan)
        ret60_dense[s, idx] = Xs["f_ret_60m"]
        for f in FEATURES:
            X[cur:cur + nrow, fi[f]] = Xs.get(f, np.full(nrow, np.nan))
        y[cur:cur + nrow] = 0
        as_of[cur:cur + nrow] = r
        syms[cur:cur + nrow] = s
        ridx[cur:cur + nrow] = idx
        # 라벨(학습 목표로만 사용): 다음 60분 고가 최대 >= +5%
        flo = np.searchsorted(ts, r, side="left")
        fhi = np.searchsorted(ts, r + 3600, side="left") - 1
        maxhi = sparse_query(tab_hi, flo, fhi, "max")
        lobs = (flo <= fhi) & np.isfinite(maxhi)
        lab = (maxhi / cj[idx] - 1.0) >= SURGE
        y[cur:cur + nrow] = np.where(lobs, lab, False).astype(np.int8)
        label_obs[cur:cur + nrow] = lobs
        # 진입: 결정시각(회차+수집·처리 지연) **이후 마감**되는 첫 1분봉 종가
        target = r + DECISION_LAG_S
        je = np.searchsorted(ts, target - 60, side="right")
        ok_e = je < n
        je_c = np.clip(je, 0, n - 1)
        ent_at = np.where(ok_e, ts[je_c] + 60, 0)
        ent_px = np.where(ok_e, c[je_c], np.nan)
        entry_at[cur:cur + nrow] = ent_at
        entry_px[cur:cur + nrow] = ent_px
        no_fill[cur:cur + nrow] = ~ok_e
        for k in range(nrow):
            if not ok_e[k]:
                continue
            e = float(ent_px[k]); j0 = int(je[k])
            e_at = int(ent_at[k])
            jend = int(np.searchsorted(ts, e_at + HORIZON * 60 - 60, side="right") - 1)
            if jend <= j0:
                exit_code[cur + k] = 4  # no_exit_bar
                continue
            seg_l = l[j0 + 1:jend + 1].astype(np.float64)
            seg_h = h[j0 + 1:jend + 1].astype(np.float64)
            stp, tgt = e * (1 + SL_PCT / 100.0), e * (1 + TP_PCT / 100.0)
            i_stop = np.argmax(seg_l <= stp) if (seg_l <= stp).any() else -1
            i_tgt = np.argmax(seg_h >= tgt) if (seg_h >= tgt).any() else -1
            if i_stop >= 0 and (i_tgt < 0 or i_stop <= i_tgt):
                exit_code[cur + k] = 1; ex = stp; kx = j0 + 1 + i_stop
            elif i_tgt >= 0:
                exit_code[cur + k] = 2; ex = tgt; kx = j0 + 1 + i_tgt
            else:
                exit_code[cur + k] = 0
                kx = int(np.searchsorted(ts, e_at + HORIZON * 60, side="right") - 1)
                kx = min(max(kx, j0 + 1), jend, n - 1)
                ex = float(c[kx])
            gross[cur + k] = round((ex / e - 1.0) * 100.0, 4)
            hold_min[cur + k] = int(max(1, (ts[kx] + 60 - e_at) // 60))
        # 사건(독립): 5분 +5% 최초 돌파 & 30분 쿨다운
        pos5 = np.searchsorted(ts, ts - 300, side="right") - 1
        r5bar = np.where(pos5 >= 0, c / np.where(pos5 >= 0, c[np.clip(pos5, 0, n - 1)], np.nan), np.nan) - 1.0
        prev5 = np.concatenate([[np.nan], r5bar[:-1]])
        onset = (r5bar >= SURGE) & (np.nan_to_num(prev5, nan=-1.0) < SURGE) & (c >= MIN_PRICE) & (v > 0)
        kept = []
        for t_ in np.where(onset)[0].tolist():
            if kept and ts[t_] - ts[kept[-1]] < EVENT_COOLDOWN_MIN * 60:
                continue
            kept.append(t_)
        for t_ in kept:
            seg = h[t_ + 1:t_ + 1 + 60]
            pk = float(np.nanmax(seg)) if len(seg) and np.isfinite(seg).any() else None
            events.append(dict(symbol=markets[s], s=int(s), onset_ts=int(ts[t_]) + 60, col=int(t_),
                               px=float(c[t_]), peak_px=pk))
        cur += nrow
        if s % 60 == 0:
            print("panel sym", s, "/", S, "rows", cur, "%.0fs" % (time.time() - t0), flush=True)

    assert cur == R, (cur, R)
    events.sort(key=lambda e: (e["onset_ts"], e["symbol"]))
    for i, e in enumerate(events):
        e["id"] = "P52EV%04d" % (i + 1)
    # 교차단면 60분 중앙값(그 회차 봉이 모두 도착해야 계산 가능 → 결정 격자) + d_rel60
    med60 = np.nanmedian(ret60_dense, axis=0)
    X[:, fi["f_market_med60"]] = med60[ridx].astype(np.float32)
    X[:, fi["d_rel60"]] = (ret60_dense[syms, ridx] - med60[ridx]).astype(np.float32)
    del ret60_dense
    # 비용(모든 팔 동일식): 수수료 + 스프레드×배수 + 호가충격
    Q = load(QUOTES_JSON) or stage_quotes()
    sp, imp, src, cuts = quote_rows(markets, syms, X[:, fi["a_tv60_krw"]], Q)
    net_base = np.where(np.isfinite(gross), gross - FEE_PCT - sp * SPREAD_MULT_BASE - imp, np.nan)
    net_meas = np.where(np.isfinite(gross), gross - FEE_PCT - sp * SPREAD_MULT_MEASURED - imp, np.nan)
    net_worst = np.where(np.isfinite(gross), gross - FEE_PCT - sp * SPREAD_MULT_WORST - imp, np.nan)
    day_rows = dict(collections.Counter(((as_of + 9 * 3600) // 86400).tolist()).most_common())
    day_rows = {str(_dt.datetime.fromtimestamp(int(d) * 86400 - 9 * 3600 + 43200, KST).strftime("%m-%d")): int(c_)
                for d, c_ in sorted(day_rows.items())}
    meta = dict(generated_at=now_iso(), model_version=MODEL_VERSION, protocol_version=PROTOCOL_VERSION,
                markets=S, symbols=markets, bars=int(len(B["ts"])), rounds=int(N),
                round_span=[iso(int(rounds[0])), iso(int(rounds[-1]))], round_min=ROUND_MIN,
                rows=int(R), positives=int(y.sum()), prevalence=round(float(y.mean()), 6),
                label_observed=int(label_obs.sum()), label_unobserved=int((~label_obs).sum()),
                features=FEATURES, base_features=BASE_FEATURES, v16_features=V16_FEATURES,
                v17_features=V17_FEATURES, price_floor=MIN_PRICE, surge=SURGE, horizon_min=HORIZON,
                eligibility=dict(rule="past_60 관측분 >= %d (미래 60분 미사용)" % MIN_OBS_PAST,
                                 hist_min=60, future_used_for_eligibility=False,
                                 label_note="라벨(다음 60분 +5%)은 **학습 목표로만** 쓴다. 표본 자격에는 쓰지 않는다."),
                reasons=reasons, reason_totals={reasons[i]: int(reason_counts[:, i].sum()) for i in range(len(reasons))},
                reason_total_check=int(reason_counts.sum()), reason_expected=int(S * N),
                rows_per_symbol_p50=float(np.median(np.bincount(syms, minlength=S))) if R else 0,
                rows_per_day=day_rows, events=len(events), event_symbols=len(set(e["symbol"] for e in events)),
                spread_src=src, spread_q_cuts=cuts, spread_mean_pct=round(float(sp.mean()), 4),
                impact_mean_pct=round(float(imp.mean()), 4), decision_lag_s=DECISION_LAG_S,
                build_sec=round(time.time() - t0, 1))
    np.savez(PANEL_NPZ, X=X, y=y, label_obs=label_obs, as_of=as_of, syms=syms, ridx=ridx,
             rounds=rounds, gross=gross, exit_code=exit_code, entry_at=entry_at, entry_px=entry_px,
             hold_min=hold_min, no_fill=no_fill, reason_counts=reason_counts, markets=np.array(markets),
             spread=sp.astype(np.float32), impact=imp.astype(np.float32),
             net_base=net_base, net_meas=net_meas, net_worst=net_worst)
    meta["net_base_mean_pct"] = mean(net_base)
    meta["net_positive_rate"] = round(float(np.mean(net_base[np.isfinite(net_base)] > 0)), 4)
    save(PANEL_JSON, meta)
    save(OUT / "track_b_events.json", dict(generated_at=now_iso(), markets=markets, events=events,
                                            defi=dict(trigger="5분 +5% 최초 돌파 & 직전 < +5% & price>=10 & vol>0",
                                                      cooldown_min=EVENT_COOLDOWN_MIN, horizon_min=HORIZON)))
    print(json.dumps({k: v for k, v in meta.items() if k not in ("symbols", "features")}, ensure_ascii=False, indent=1)[:2500])
    return dict(meta=meta, reason_counts=reason_counts, X=X, y=y, gross=gross, net_base=net_base,
                as_of=as_of, syms=syms, spread=sp, impact=imp)


# ── 프로토콜 고정(평가 전) ─────────────────────────────────────────────────
def stage_protocol(force=False):
    if PROTOCOL_JSON.exists() and not force:
        return load(PROTOCOL_JSON)
    P = stage_panel()
    X, y, as_of, ridx = P["X"], P["y"], P["as_of"], P["ridx"]
    lab = P["label_obs"]
    fm = fold_masks(ridx, P["rounds"])
    tr = fm[0]["train"] & lab
    fi = {f: i for i, f in enumerate(FEATURES)}
    def q(name, p):
        v = X[tr, fi[name]]
        v = v[np.isfinite(v)]
        return round(float(np.quantile(v, p)), 6)
    spec = dict(
        version=PROTOCOL_VERSION, frozen_note="평가 전에 고정. 결과를 본 뒤 문턱을 바꾸지 않는다.",
        train_window=[iso(int(as_of[tr].min())), iso(int(as_of[tr].max()))], train_rows=int(tr.sum()),
        train_positives=int(y[tr].sum()), train_prevalence=round(float(y[tr].mean()), 6),
        eligibility="결정시점 이전 60분 중 실제 거래봉 >= %d분 + 60분 이력 + 가격>=%d원. 미래 60분 관측 조건 없음."
                    % (MIN_OBS_PAST, MIN_PRICE),
        label="다음 60분 고가 최대 >= +5%% (학습 목표로만)",
        exit_rule=dict(tp_pct=TP_PCT, sl_pct=SL_PCT, hold_min=HORIZON, sl_first=True,
                       entry="결정시각(회차+수집·처리 지연) 이후 마감되는 첫 1분봉 종가"),
        cost=dict(fee_rt_pct=FEE_PCT, spread_mult=1.0, spread_stress=[1.16, 2.0],
                  impact="주문 %d원 매수 호가충격(실측 호가잔량 기반, 미측정 시 분위 중앙)" % ORDER_KRW,
                  formula="net = gross - fee - spread*mult - impact",
                  identical_across_arms=True),
        budget=dict(per_day=BUDGET_PER_DAY, cooldown_min=COOLDOWN_MIN, note="전 팔 동일. 상위 점수 순."),
        lag=dict(bar_receipt_p50_s=LAG_BAR_P50_S, bar_receipt_p90_s=LAG_BAR_P90_S,
                 proc_p50_s=LAG_PROC_P50_S, proc_p90_s=LAG_PROC_P90_S, decision_lag_s=DECISION_LAG_S,
                 decision_lag_p90_s=DECISION_LAG_P90_S, quote_extra_s=QUOTE_EXTRA_S,
                 asof_rule="quote_received_at > order_decision_at 이면 order_decision_at := quote_received_at, "
                           "그 이후에만 진입"),
        stage2=dict(spread_max_pct=1.0, impact_max_pct=0.30, depth_min_krw=2.0e7,
                    tv60_min_krw=ORDER_KRW * 10.0, obs60_min=MIN_OBS_PAST, last_age_max_min=2.0,
                    quote_budget_s=120.0, exp_net_min_pct=0.10, pstop_max=0.55,
                    overext=dict(ret30_max=0.06, ret15_max=0.04, pos_min=0.90, prior_surge_reject=True),
                    note="기대순손익 미달이면 예산이 남아도 무거래(no_trade)"),
        loss_causes=dict(priority=CAUSE_PRIORITY,
                         atr_p90=q("f_atr14_pct", 0.90), tv60_p10=q("a_tv60_krw", 0.10),
                         tv60_p50=q("a_tv60_krw", 0.50), ret60_p10=q("f_ret_60m", 0.10),
                         post_surge=dict(prior_ret5_max=0.05, window_min=30, ret15=0.04, pos=0.85),
                         high_vol_drawdown=dict(dist_day_high=-0.06, ret60=-0.04),
                         spread=dict(spread_pct=1.0, impact_pct=0.30), dry=dict(tv60_krw=1.0e7, obs60=40),
                         note="범주는 결정시점 이전 특징만으로 배정. '급등 없음'은 결과 설명에만 쓰고 매수 필터로 쓰지 않는다."),
        candidates=dict(
            new_volexp=dict(atoms=[("f_range_60m", ">=", q("f_range_60m", 0.90)),
                                   ("f_z_vol_5m", ">=", q("f_z_vol_5m", 0.80))],
                            label="변동성·범위 팽창(51차 후보 재산출)"),
            new_dip=dict(atoms=[("f_dist_day_high", "<=", q("f_dist_day_high", 0.10)),
                                ("d_div1560", "<=", q("d_div1560", 0.20))],
                         label="깊은 낙폭 반등(51차 후보 재산출)"),
            new_leadership=dict(atoms=[("d_rel60", ">=", q("d_rel60", 0.90)),
                                       ("f_z_vol_5m", ">=", q("f_z_vol_5m", 0.80))],
                                label="횡단면 주도주(51차 후보 재산출)")),
        promotion_gate=dict(min_days=14, min_priced_forward=300, ci_lower_gt=0.0,
                            note="15/일 상한이면 300건은 최소 20일(300/15). 추가 연구 알림으로 우회 금지, 라이브 자동활성 금지."),
    )
    dumps = json.dumps(spec, ensure_ascii=False, sort_keys=True)
    out = dict(frozen_at=now_iso(), protocol_version=PROTOCOL_VERSION, spec=spec,
               spec_sha256=hashlib.sha256(dumps.encode()).hexdigest())
    save(PROTOCOL_JSON, out)
    print("protocol frozen", out["spec_sha256"][:16], json.dumps(spec["candidates"], ensure_ascii=False)[:400])
    return out


def fold_masks(ridx, rounds):
    N = len(rounds)
    purge = PURGE_MIN // ROUND_MIN
    emb = EMBARGO_MIN // ROUND_MIN
    out = []
    for i in range(len(FOLDS) - 1):
        lo_f = int(N * FOLDS[i])
        hi_f = int(N * FOLDS[i + 1])
        train = ridx < (lo_f - purge - emb)
        test = (ridx >= lo_f) & (ridx < hi_f)
        out.append(dict(fold=i + 2, train=train, test=test, train_end_round=int(lo_f - purge - emb),
                        train_end_ts=int(rounds[max(0, lo_f - purge - emb - 1)]),
                        test_lo_ts=int(rounds[lo_f]), test_hi_ts=int(rounds[min(N - 1, hi_f - 1)]),
                        gap_min=int(PURGE_MIN + EMBARGO_MIN)))
    return out


def _fill_med(X, medians):
    return np.where(np.isfinite(X), X, medians[None, :])


def fit_fold(Xtr, ytr, nettr, stptr, Xte, iv16, iv17, seed=SEED):
    from sklearn.linear_model import LogisticRegression
    from sklearn.preprocessing import StandardScaler
    import lightgbm as lgb
    med = np.nanmedian(Xtr, axis=0)
    med = np.where(np.isfinite(med), med, 0.0)
    A = _fill_med(Xtr, med); B = _fill_med(Xte, med)
    pos = int(ytr.sum()); neg = np.where(ytr == 0)[0]
    keep = min(1.0, (8 * max(pos, 1)) / max(len(neg), 1))
    sel = neg[::max(1, int(round(1 / keep)))] if keep < 1 else neg
    idx = np.concatenate([np.where(ytr == 1)[0], sel])
    sc = StandardScaler().fit(A[idx][:, iv17]); sc16 = StandardScaler().fit(A[idx][:, iv16])
    lg = LogisticRegression(max_iter=2000, C=1.0, n_jobs=1).fit(sc.transform(A[idx][:, iv17]), ytr[idx])
    lg16 = LogisticRegression(max_iter=2000, C=1.0, n_jobs=1).fit(sc16.transform(A[idx][:, iv16]), ytr[idx])
    gb17 = lgb.LGBMClassifier(n_estimators=300, learning_rate=0.05, num_leaves=31, min_child_samples=80,
                              subsample=0.8, subsample_freq=1, colsample_bytree=0.8, random_state=seed,
                              n_jobs=2, verbose=-1).fit(A[idx], ytr[idx])
    gb16 = lgb.LGBMClassifier(n_estimators=300, learning_rate=0.05, num_leaves=31, min_child_samples=80,
                              subsample=0.8, subsample_freq=1, colsample_bytree=0.8, random_state=seed,
                              n_jobs=2, verbose=-1).fit(A[idx][:, iv16], ytr[idx])
    # 기대순손익 회귀(점수 목표 전환) — 라벨 관측 + 체결된 행만
    okr = np.isfinite(nettr)
    reg = lgb.LGBMRegressor(n_estimators=300, learning_rate=0.04, num_leaves=31, min_child_samples=100,
                            subsample=0.8, subsample_freq=1, colsample_bytree=0.8, random_state=seed,
                            objective="huber", n_jobs=2, verbose=-1).fit(A[okr], nettr[okr])
    oks = np.isfinite(stptr)
    clf = lgb.LGBMClassifier(n_estimators=200, learning_rate=0.05, num_leaves=15, min_child_samples=100,
                             subsample=0.8, subsample_freq=1, colsample_bytree=0.8, random_state=seed,
                             n_jobs=2, verbose=-1).fit(A[oks], stptr[oks].astype(int))
    return dict(logistic=lg.predict_proba(sc.transform(B[:, iv17]))[:, 1],
                logistic_v16=lg16.predict_proba(sc16.transform(B[:, iv16]))[:, 1],
                lightgbm_v16=gb16.predict_proba(B[:, iv16])[:, 1],
                lightgbm_v17=gb17.predict_proba(B)[:, 1],
                exp_net=reg.predict(B), pstop=clf.predict_proba(B)[:, 1],
                train_rows=int(len(idx)), train_pos=pos, reg_rows=int(okr.sum()),
                importance=sorted(zip(V17_FEATURES, [float(x) for x in gb17.feature_importances_]), key=lambda x: -x[1]),
                reg_importance=sorted(zip(FEATURES, [float(x) for x in reg.feature_importances_]), key=lambda x: -x[1]))


def stage_train(force=False):
    if SCORES_NPZ.exists() and not force:
        return load_scores()
    t0 = time.time()
    P = stage_panel()
    X, y, ridx, lab = P["X"], P["y"], P["ridx"], P["label_obs"]
    net = P["net_base"]
    stop = np.where(P["exit_code"] == 1, 1.0, np.where(P["exit_code"] >= 0, 0.0, np.nan))
    fm = fold_masks(ridx, P["rounds"])
    iv16 = [FEATURES.index(f) for f in V16_FEATURES]
    iv17 = [FEATURES.index(f) for f in V17_FEATURES]
    store = {}
    metas = []
    for f in fm:
        tr = f["train"] & lab
        te = f["test"]
        r = fit_fold(X[tr], y[tr], net[tr], stop[tr], X[te], iv16, iv17)
        rows = np.where(te)[0]
        store[f["fold"]] = dict(rows=rows, scores=np.stack([r["logistic"], r["lightgbm_v16"],
                                                            r["lightgbm_v17"], r["exp_net"], r["pstop"]], 1),
                                 meta=dict(fold=f["fold"], train_rows=r["train_rows"], train_pos=r["train_pos"],
                                           reg_rows=r["reg_rows"], test_rows=int(len(rows)),
                                           train_end_ts=iso(f["train_end_ts"]), test_lo_ts=iso(f["test_lo_ts"]),
                                           test_hi_ts=iso(f["test_hi_ts"]), importance17=r["importance"][:10],
                                           reg_importance=r["reg_importance"][:10]))
        metas.append(store[f["fold"]]["meta"])
        print("fold", f["fold"], "train", r["train_rows"], "pos", r["train_pos"], "reg", r["reg_rows"],
              "test", len(rows), "%.0fs" % (time.time() - t0), flush=True)
    kw = {}
    for k, v in store.items():
        kw["f%d_rows" % k] = v["rows"].astype(np.int64)
        kw["f%d_scores" % k] = v["scores"].astype(np.float64)
    kw["meta"] = np.array([json.dumps(m, ensure_ascii=False) for m in metas], dtype=object)
    np.savez(SCORES_NPZ, **kw)
    return load_scores()


def load_scores():
    z = np.load(SCORES_NPZ, allow_pickle=True)
    out = {}
    for k in z.files:
        if k.startswith("f") and k.endswith("_rows"):
            f = int(k[1:-5])
            out[f] = dict(rows=z[k].astype(np.int64), scores=z["f%d_scores" % f].astype(np.float64))
    meta = [json.loads(s) for s in z["meta"]] if "meta" in z.files else []
    return out, meta


SCORE_NAMES = ["logistic", "lightgbm_v16", "lightgbm_v17", "exp_net", "pstop"]


def score_matrix(P, detach=True):
    """폴드별 점수를 전체 행 배열로 펼친다. exp_net/pstop는 폴드 학습구간 밖(테스트)만 값이 있다."""
    sc, meta = load_scores()
    n = len(P["y"])
    S = {k: np.full(n, np.nan) for k in SCORE_NAMES}
    covered = np.zeros(n, dtype=bool)
    for f_no, v in sorted(sc.items()):
        rows = v["rows"]
        for j, nm in enumerate(SCORE_NAMES):
            S[nm][rows] = v["scores"][:, j]
        covered[rows] = True
    return S, covered, meta


def select_budget(score, as_of, syms, budget=BUDGET_PER_DAY, cooldown_min=COOLDOWN_MIN):
    """일자별 상위 N건 + 종목 쿨다운. 점수 NaN/미달은 뽑지 않는다(예산을 채우려 끌어오지 않음)."""
    days = (as_of + 9 * 3600) // 86400
    picked = []
    last = {}                      # 종목 쿨다운은 날짜 경계를 넘어 유지한다
    for d in np.unique(days):
        rr = np.where((days == d) & np.isfinite(score))[0]
        if len(rr) == 0:
            continue
        order = rr[np.argsort(-score[rr], kind="stable")]
        got = 0
        for i in order:
            s_ = int(syms[i]); t_ = int(as_of[i])
            if s_ in last and t_ - last[s_] < cooldown_min * 60:
                continue
            last[s_] = t_
            picked.append(int(i)); got += 1
            if got >= budget:
                break
    return np.array(sorted(picked), dtype=np.int64)


def select_natural(mask_ok):
    return np.where(mask_ok)[0].astype(np.int64)


def block_ci(vals, groups, n_boot=N_BOOT, seed=SEED):
    vals = np.asarray(vals, dtype=np.float64)
    groups = np.asarray(groups)
    if len(vals) < 5:
        return dict(n=int(len(vals)), groups=int(len(np.unique(groups))), mean=round(float(vals.mean()), 4) if len(vals) else None,
                    ci95=None, note="표본 5건 미만 — CI 계산 불가")
    uniq = np.unique(groups)
    idx = {g: np.where(groups == g)[0] for g in uniq}
    rng = np.random.default_rng(seed)
    m = []
    for _ in range(n_boot):
        pick = rng.choice(uniq, size=len(uniq), replace=True)
        m.append(vals[np.concatenate([idx[g] for g in pick])].mean())
    return dict(n=int(len(vals)), groups=int(len(uniq)), mean=round(float(vals.mean()), 4),
                ci95=[round(float(np.percentile(m, 2.5)), 4), round(float(np.percentile(m, 97.5)), 4)])


def arm_stats(sel, P, name=""):
    idx = np.asarray(sel, dtype=np.int64)
    nets = P["net_base"][idx]
    costs = np.where(np.isfinite(nets), P["gross"][idx] - nets, np.nan)
    priced = np.isfinite(nets)
    nf = int((~priced).sum())
    v = nets[priced]
    days = {} 
    if len(idx):
        d = (P["as_of"][idx] + 9 * 3600) // 86400
        days = dict(collections.Counter(d.tolist()))
    per_day = round(len(idx) / max(1.0, len(days)), 2) if days else 0.0
    # 사건 포착(점화 전 60분)
    ev = load(OUT / "track_b_events.json") or {}
    ev_by = collections.defaultdict(list)
    for e in ev.get("events") or []:
        ev_by[e["symbol"]].append(e["onset_ts"])
    captured = set()
    for i in idx:
        mk = P["markets"][int(P["syms"][i])]; t_ = int(P["as_of"][i])
        for on in ev_by.get(mk, []):
            if t_ < on <= t_ + HORIZON * 60:
                captured.add((mk, on))
    return dict(arm=name, signals=int(len(idx)), priced=int(priced.sum()), unfilled=nf,
                unfilled_rate=round(nf / len(idx), 4) if len(idx) else None,
                gross_mean_pct=mean(P["gross"][idx][priced]), net_mean_pct=mean(v),
                net_median_pct=med(v), net_sum_pct=round(float(v.sum()), 2) if len(v) else None,
                win_rate=round(float(np.mean(v > 0)), 4) if len(v) else None,
                cost_mean_pct=mean(costs[priced]),
                ci=block_ci(v, P["syms"][idx][priced]) if len(v) else None,
                exit_mix=dict(collections.Counter([EXIT_NAMES[c] for c in P["exit_code"][idx][priced].tolist()])),
                per_day=per_day, days=len(days), events_captured=len(captured))


EXIT_NAMES = {0: "timeout", 1: "stop", 2: "target", 3: "no_fill", 4: "no_exit_bar", -1: "n/a"}


# ── 공통 평가(재현율·FPR·리드·순손익·CI) ─────────────────────────────────
def match_events(sel, P, ev_by_sym, horizon_min=HORIZON):
    got = {}
    for i in sel:
        mk = P["markets"][int(P["syms"][i])]; t_ = int(P["as_of"][i])
        for on in ev_by_sym.get(mk, []):
            if t_ < on <= t_ + horizon_min * 60:
                got.setdefault((mk, on), t_)
    return got


def eval_selection(sel, P, ev_oos, ev_by_sym, name="", gate_skipped=None):
    sel = np.asarray(sel, dtype=np.int64)
    y, as_of, syms = P["y"], P["as_of"], P["syms"]
    cap = match_events(sel, P, ev_by_sym)
    leads = [int(on - cap[(mk, on)]) // 60 for mk, on in cap]
    n_eval = len(ev_oos) if ev_oos is not None else None
    prec = float(y[sel].mean()) if len(sel) else None
    orphan = 0
    for i in sel:
        mk = P["markets"][int(syms[i])]; t_ = int(as_of[i])
        if not any(t_ < on <= t_ + HORIZON * 60 for on in ev_by_sym.get(mk, [])):
            orphan += 1
    nets = P["net_base"][sel] if len(sel) else np.array([])
    priced = np.isfinite(nets)
    v = nets[priced]
    days = collections.Counter(((as_of[sel] + 9 * 3600) // 86400).tolist()) if len(sel) else {}
    span = (int(as_of[sel].max()) - int(as_of[sel].min())) / 86400.0 if len(sel) else 0.0
    out = dict(arm=name, signals=int(len(sel)), priced=int(priced.sum()),
               unfilled=int((~priced).sum()), unfilled_rate=round(float((~priced).mean()), 4) if len(sel) else None,
               per_day=round(len(sel) / max(span, 1e-9), 1) if len(sel) else 0.0,
               days=int(len(days)), precision=round(prec, 4) if prec is not None else None,
               fpr_event=round(orphan / len(sel), 4) if len(sel) else None,
               recall=round(len(cap) / n_eval, 4) if n_eval else None,
               events_captured=int(len(cap)), events_evaluable=int(n_eval) if n_eval else None,
               lead_median_min=med(leads), lead_p25_min=pctl(leads, 0.25), lead_p90_min=pctl(leads, 0.90),
               lead_positive=int(sum(1 for x in leads if x > 0)),
               gross_mean_pct=mean(P["gross"][sel][priced]),
               net_mean_pct=mean(v), net_median_pct=med(v), net_sum_pct=round(float(v.sum()), 2) if len(v) else None,
               win_rate=round(float(np.mean(v > 0)), 4) if len(v) else None,
               net_meas_mean_pct=mean(P["net_meas"][sel][priced]) if len(sel) else None,
               net_worst_mean_pct=mean(P["net_worst"][sel][priced]) if len(sel) else None,
               cost_mean_pct=mean(P["gross"][sel][priced] - v) if len(v) else None,
               ci=block_ci(v, syms[sel][priced]) if len(v) else None,
               exit_mix=dict(collections.Counter([EXIT_NAMES[int(c)] for c in P["exit_code"][sel][priced].tolist()])),
               gate_skipped=gate_skipped)
    return out


# ── P3 손실원인 ────────────────────────────────────────────────────
def rule_score(X):
    kz, kr = FEATURES.index("f_z_vol_5m"), FEATURES.index("f_ret_5m")
    z = np.nan_to_num(X[:, kz], nan=-10.0); r = np.nan_to_num(X[:, kr], nan=-10.0)
    return np.minimum(z / RULE_ZVOL, r / RULE_R5)


def candidate_score(X, atoms):
    marg = None
    for f, op, th in atoms:
        v = X[:, FEATURES.index(f)].astype(np.float64)
        m = (v - th) if op == ">=" else (th - v)
        m = np.where(np.isfinite(m), m, -1e9)
        marg = m if marg is None else np.minimum(marg, m)
    return np.where(marg >= 0, marg, -1e9)


def cause_assign(i, P, proto):
    """결정시점 이전 특징만으로 손실원인 범주 배정(우선순위). 급등 여부(y)는 쓰지 않는다."""
    lc = proto["spec"]["loss_causes"]
    X = P["X"][i]
    g = lambda nm: float(X[FEATURES.index(nm)])
    ret15, ret30, ret60, pos = g("f_ret_15m"), g("f_ret_30m"), g("f_ret_60m"), g("f_intraday_pos")
    ddh, atr, zvol, ret5 = g("f_dist_day_high"), g("f_atr14_pct"), g("f_z_vol_5m"), g("f_ret_5m")
    prior = g("a_prior_surge30") >= 0.5
    tv60, obs60 = g("a_tv60_krw"), g("a_obs60")
    sp_, imp = float(P["spread"][i]), float(P["impact"][i])
    post = prior or (ret15 >= lc["post_surge"]["ret15"] and pos >= lc["post_surge"]["pos"])
    spread_bad = (sp_ >= lc["spread"]["spread_pct"]) or (imp >= lc["spread"]["impact_pct"])
    dry = (tv60 < lc["dry"]["tv60_krw"]) or (obs60 < lc["dry"]["obs60"])
    high_vol = np.isfinite(atr) and (atr >= lc["atr_p90"]) and (ddh <= lc["high_vol_drawdown"]["dist_day_high"]
                                                              or ret60 <= lc["high_vol_drawdown"]["ret60"])
    ignore = (np.isfinite(zvol) and zvol >= RULE_ZVOL and np.isfinite(ret5) and 0.005 <= ret5 < SURGE
              and not prior)
    tags = dict(post_surge_chasing=bool(post), excessive_spread_impact=bool(spread_bad),
                low_liquidity_dry=bool(dry), high_vol_drawdown=bool(high_vol), false_ignition=bool(ignore))
    for c in CAUSE_PRIORITY:
        if c == "other":
            return "other", tags
        if tags.get(c):
            return c, tags
    return "other", tags


def filter_stats(idx_removed, P, pool):
    idx_removed = np.asarray(idx_removed, dtype=np.int64)
    nets = P["net_base"][idx_removed]
    nets = nets[np.isfinite(nets)]
    avoided = round(float(-nets[nets < 0].sum()), 2) if len(nets) else 0.0
    missed = round(float(nets[nets > 0].sum()), 2) if len(nets) else 0.0
    rest = np.setdiff1d(pool, idx_removed)
    rest_net = P["net_base"][rest]; rest_net = rest_net[np.isfinite(rest_net)]
    pool_net = P["net_base"][pool]; pool_net = pool_net[np.isfinite(pool_net)]
    return dict(removed=int(len(idx_removed)), removed_priced=int(len(nets)),
                avoided_loss_pct=avoided, missed_profit_pct=missed, net_gain_pct=round(avoided - missed, 2),
                removed_net_mean_pct=mean(nets), removed_win=round(float(np.mean(nets > 0)), 4) if len(nets) else None,
                kept=int(len(rest)), kept_net_mean_pct=mean(rest_net), kept_net_sum_pct=round(float(rest_net.sum()), 2) if len(rest_net) else None,
                pool_net_mean_pct=mean(pool_net), pool_net_sum_pct=round(float(pool_net.sum()), 2) if len(pool_net) else None,
                missed_surge=int(P["y"][idx_removed].sum()), missed_events=None)


def stage_loss():
    t0 = time.time()
    P = stage_panel()
    proto = load(PROTOCOL_JSON) or stage_protocol()
    S, covered, metas = score_matrix(P)
    fm = fold_masks(P["ridx"], P["rounds"])
    oos = np.zeros(len(P["y"]), dtype=bool)
    for f in fm:
        oos |= f["test"]
    oos &= covered
    data = load(OUT / "track_b_events.json") or {}
    ev = data.get("events") or []
    o_lo = int(P["as_of"][oos].min()); o_hi = int(P["as_of"][oos].max())
    ev_oos = [e for e in ev if o_lo < e["onset_ts"] <= o_hi]
    ev_by = collections.defaultdict(list)
    for e in ev_oos:
        ev_by[e["symbol"]].append(e["onset_ts"])
    n = len(P["y"])
    m_oos = np.where(oos)[0]
    # ── 알림 풀: 기존 4탐지기 일 15건(종목·회차 중복 제거). 51차 725건과 같은 정의.
    det = {}
    rs = rule_score(P["X"])
    det["rule"] = np.where(oos & (rs >= 1.0), rs, np.nan)
    for nm in ("logistic", "lightgbm_v16", "lightgbm_v17"):
        det[nm] = np.where(oos, S[nm], np.nan)
    picks = {}
    for nm, sc in det.items():
        picks[nm] = select_budget(np.nan_to_num(sc, nan=-1e12), P["as_of"], P["syms"])
    pool = sorted(set(int(x) for v in picks.values() for x in v))
    pool = np.array(pool, dtype=np.int64)
    # 분모 정합(전체 = 범주 합 = priced + unfilled)
    cat = {c: [] for c in CAUSE_PRIORITY}
    tags_all = collections.defaultdict(list)
    for i in pool:
        c, tags = cause_assign(i, P, proto)
        cat[c].append(i)
        for k, v in tags.items():
            if v:
                tags_all[k].append(i)
    assign = []
    for c in CAUSE_PRIORITY:
        for i in cat[c]:
            assign.append([P["markets"][int(P["syms"][i])], int(P["as_of"][i]), c])
    assign.sort(key=lambda x: (x[1], x[0]))
    rows = []
    for c in CAUSE_PRIORITY:
        ii = np.array(cat[c], dtype=np.int64)
        if len(ii) == 0:
            rows.append(dict(cause=c, label=CAUSE_LABEL[c], n=0))
            continue
        nets = P["net_base"][ii]; pr = np.isfinite(nets); v = nets[pr]
        fs = filter_stats(ii, P, pool)
        rows.append(dict(cause=c, label=CAUSE_LABEL[c], n=int(len(ii)), share=round(len(ii) / len(pool), 4),
                         priced=int(pr.sum()), unfilled=int((~pr).sum()),
                         net_mean_pct=mean(v), net_median_pct=med(v), net_sum_pct=round(float(v.sum()), 2),
                         win_rate=round(float(np.mean(v > 0)), 4) if len(v) else None,
                         ci=block_ci(v, P["syms"][ii][pr]) if len(v) else None,
                         exit_mix=dict(collections.Counter([EXIT_NAMES[int(x)] for x in P["exit_code"][ii][pr].tolist()])),
                         surge_rate=round(float(P["y"][ii].mean()), 4),
                         events_captured=len(match_events(ii, P, ev_by)),
                         avoided_loss_pct=fs["avoided_loss_pct"], missed_profit_pct=fs["missed_profit_pct"],
                         net_gain_if_skipped_pct=fs["net_gain_pct"], missed_surge_n=fs["missed_surge"],
                         mean_spread_pct=round(float(np.mean(P["spread"][ii])), 4),
                         mean_atr_pct=round(float(np.nanmean(P["X"][ii, FEATURES.index("f_atr14_pct")])), 4)))
    # marginal(조건 하나씩) — 겹침을 숨기지 않는다
    marg = []
    for k, ii in tags_all.items():
        ii = np.array(ii, dtype=np.int64)
        nets = P["net_base"][ii]; v = nets[np.isfinite(nets)]
        fs = filter_stats(ii, P, pool)
        marg.append(dict(condition=k, label=CAUSE_LABEL[k], n=int(len(ii)), share=round(len(ii) / len(pool), 4),
                         net_mean_pct=mean(v), avoided_loss_pct=fs["avoided_loss_pct"],
                         missed_profit_pct=fs["missed_profit_pct"], net_gain_if_skipped_pct=fs["net_gain_pct"],
                         missed_surge_n=fs["missed_surge"], surge_rate=round(float(P["y"][ii].mean()), 4)))
    # 조합 필터 — 구조적 원인 3종 동시 제거, F4+F5(확률 낮은 전조) 제외
    struct = np.array(sorted(set(cat["post_surge_chasing"] + cat["excessive_spread_impact"] + cat["low_liquidity_dry"])), dtype=np.int64)
    combos = {
        "구조 3종 제거(추격·스프레드·저유동성)": struct,
        "구조 3종 + 고변동낙폭 제거": np.array(sorted(set(struct.tolist() + cat["high_vol_drawdown"])), dtype=np.int64),
        "전 알림 제거(무거래 기준선)": pool,
    }
    combo_rows = []
    for k, ii in combos.items():
        ii = np.array(ii, dtype=np.int64)
        fs = filter_stats(ii, P, pool)
        kept = np.array(sorted(set(pool.tolist()) - set(ii.tolist())), dtype=np.int64)
        combo_rows.append(dict(filter=k, removed_n=int(len(ii)), kept_n=len(kept),
                                avoided_loss_pct=fs["avoided_loss_pct"], missed_profit_pct=fs["missed_profit_pct"],
                                net_gain_pct=fs["net_gain_pct"], kept_net_mean_pct=fs["kept_net_mean_pct"],
                                kept_net_sum_pct=fs["kept_net_sum_pct"], missed_surge_n=fs["missed_surge"],
                                kept_events=int(len(match_events(kept, P, ev_by)))))
    # ── 라이브 실수신 알림(p48 섀도 원장) — 실제 수신·실제 호가 기록
    live = loss_live_section(proto)
    out = dict(generated_at=now_iso(), window=[iso(o_lo), iso(o_hi)], oos_days=round((o_hi - o_lo) / 86400.0, 2),
               pool=dict(n=int(len(pool)), by_detector={k: int(len(v)) for k, v in picks.items()},
                         priced=int(np.isfinite(P["net_base"][pool]).sum()),
                         unfilled=int((~np.isfinite(P["net_base"][pool])).sum()),
                         net_mean_pct=mean(P["net_base"][pool]), net_sum_pct=round(float(np.nansum(P["net_base"][pool])), 2),
                         reconciliation=dict(total=int(len(pool)), categories=int(sum(r.get("n", 0) for r in rows)),
                                             priced=int(np.isfinite(P["net_base"][pool]).sum()),
                                             unfilled=int((~np.isfinite(P["net_base"][pool])).sum()))),
               categories=rows, marginal=marg, combos=combo_rows, live=live, assignments=assign,
               protocol_sha256=proto["spec_sha256"],
               runtime_s=round(time.time() - t0, 1))
    save(LOSS_JSON, out)
    print(json.dumps(dict(pool=out["pool"], categories=[{k: r.get(k) for k in ("cause", "n", "net_mean_pct", "avoided_loss_pct", "missed_profit_pct", "net_gain_if_skipped_pct")} for r in rows]), ensure_ascii=False, indent=1))
    return out


def loss_live_section(proto):
    """p48 섀도 원장의 **실수신** 경보(258건) — 실제 수신·실제/캐리 가격."""
    if not P48_DB.exists():
        return dict(available=False)
    con = sqlite3.connect("file:%s?mode=ro" % P48_DB, uri=True)
    con.execute("PRAGMA query_only=1")
    rows = con.execute("""select a.alert_id, a.market, a.model, a.bar_close_at, a.received_at, a.decision_at,
                                 t.net_pct, t.gross_pct, t.status, t.quote_spread_pct, t.quote_lag_s,
                                 t.exit_reason, t.entry_src, t.hold_min
                          from alerts a left join tracking t on t.alert_id=a.alert_id
                          where a.scope='live' order by a.received_at""").fetchall()
    con.close()
    def agg(sel):
        v = [r[6] for r in sel if r[6] is not None]
        direct = [r[6] for r in sel if r[6] is not None and r[8] == "priced"]
        carry = [r[6] for r in sel if r[6] is not None and r[8] == "priced_carry"]
        return dict(alerts=len(sel), priced=len(v), direct_priced=len(direct), carry_priced=len(carry),
                    net_mean_pct=mean(v), net_direct_mean_pct=mean(direct), net_carry_mean_pct=mean(carry),
                    win=round(float(np.mean([x > 0 for x in v])), 4) if v else None,
                    quote_measured=sum(1 for r in sel if r[9] is not None))
    sp_th = proto["spec"]["stage2"]["spread_max_pct"]
    q_ok = [r for r in rows if r[9] is not None and r[9] <= sp_th]
    stats = dict(available=True, source="research/.p48_shadow/p48_shadow.db (mode=ro)",
                 window=[iso(min(r[4] for r in rows)), iso(max(r[4] for r in rows))] if rows else None,
                 observed_days=round((max(r[4] for r in rows) - min(r[4] for r in rows)) / 86400.0, 3) if rows else None,
                 A_all=agg(rows), B_quote=agg(q_ok),
                 note="라이브 섀도 러너의 실제 수신 경보. priced_carry 는 봉 이월 가격이라 직접 체결가와 분리해 표기한다. "
                      "실호가 기록은 45건뿐이라 B 게이트는 그 부분집합에서만 계산된다.")
    return stats


# ── 2단계 게이트 ─────────────────────────────────────────────────────
STAGE2_REASONS = ["spread", "impact", "depth", "tv60", "dry", "stale", "lag", "overext", "exp_net", "sl_risk"]
B_REASONS = {"spread", "impact", "depth", "tv60", "dry", "stale", "lag"}


def gate_arrays(P, proto, Q):
    spec = proto["spec"]["stage2"]
    X = P["X"]
    g = lambda nm: X[:, FEATURES.index(nm)].astype(np.float64)
    ret15, ret30, pos = g("f_ret_15m"), g("f_ret_30m"), g("f_intraday_pos")
    tv60, obs60, age = g("a_tv60_krw"), g("a_obs60"), g("a_last_age_min")
    prior = g("a_prior_surge30") >= 0.5
    sp, imp = P["spread"], P["impact"]
    per = (Q or {}).get("measured") or {}
    dflt = ((Q or {}).get("default") or {}).get("depth_ask_krw", 3.0e7)
    depth = np.array([(per.get(P["markets"][int(s_)]) or {}).get("depth_ask_krw", dflt) for s_ in P["syms"]])
    R = {}
    R["spread"] = sp > spec["spread_max_pct"]
    R["impact"] = imp > spec["impact_max_pct"]
    R["depth"] = depth < spec["depth_min_krw"]
    R["tv60"] = np.nan_to_num(tv60, nan=0.0) < spec["tv60_min_krw"]
    R["dry"] = np.nan_to_num(obs60, nan=0.0) < spec["obs60_min"]
    R["stale"] = np.nan_to_num(age, nan=99.0) > spec["last_age_max_min"]
    R["lag"] = np.full(len(sp), DECISION_LAG_P90_S > spec["quote_budget_s"])
    oe = spec["overext"]
    R["overext"] = (np.nan_to_num(ret30, nan=0.0) >= oe["ret30_max"]) | \
                    ((np.nan_to_num(ret15, nan=0.0) >= oe["ret15_max"]) & (np.nan_to_num(pos, nan=0.0) >= oe["pos_min"])) | \
                    (prior if oe["prior_surge_reject"] else np.zeros(len(sp), bool))
    # 기대순손익·손절위험(모델 출력 필요) — stage12/shadow에서 주입
    return R, depth


def gate_mask(R, S, exp_net, pstop, spec, scope="full"):
    m = np.ones(len(next(iter(R.values()))), dtype=bool)
    allow = B_REASONS | ({"overext"} if scope == "struct" else set())
    for k, v in R.items():
        if k in ("exp_net", "sl_risk"):
            continue
        if scope == "quote" and k not in B_REASONS:
            continue
        if scope == "struct" and k not in allow:
            continue
        m &= ~v
    if scope == "full":
        m &= np.nan_to_num(exp_net, nan=-99.0) >= spec["exp_net_min_pct"]
        m &= np.nan_to_num(pstop, nan=1.0) <= spec["pstop_max"]
    return m


def trade_sim_at(B, s, round_ts, lag_s, markets):
    """독립 재계산용: 결정시각 = round+lag 이후 마감되는 첫 1분봉 종가 진입 → TP/SL/60분."""
    sl = sym_slice(B, s)
    ts, c, h, l, v = sl["ts"], sl["close"], sl["high"], sl["low"], sl["vol"]
    n = len(ts)
    target = round_ts + lag_s
    je = int(np.searchsorted(ts, target - 60, side="right"))
    if je >= n or not (v[je] > 0) or not (c[je] > 0):
        return dict(no_fill=True, entry_at=None, gross_pct=None, exit_reason="no_fill")
    e = float(c[je]); e_at = int(ts[je]) + 60
    tgt, stp = e * (1 + TP_PCT / 100.0), e * (1 + SL_PCT / 100.0)
    jend = int(np.searchsorted(ts, e_at + HORIZON * 60 - 60, side="right") - 1)
    if jend <= je:
        return dict(no_fill=True, entry_at=e_at, entry_px=e, gross_pct=None, exit_reason="no_exit_bar")
    ex, reason, kx = None, None, None
    for k in range(je + 1, jend + 1):
        if l[k] <= stp:
            ex, reason, kx = stp, "stop", k; break
        if h[k] >= tgt:
            ex, reason, kx = tgt, "target", k; break
    if ex is None:
        kx = int(np.searchsorted(ts, e_at + HORIZON * 60, side="right") - 1)
        kx = min(max(kx, je + 1), jend, n - 1)
        ex, reason = float(c[kx]), "timeout"
    return dict(no_fill=False, entry_at=e_at, entry_px=e, gross_pct=round((ex / e - 1.0) * 100.0, 4),
                exit_reason=reason, hold_min=int(max(1, (int(ts[kx]) + 60 - e_at) // 60)))


# ── P2: 1단계(전 종목 기록·탐지기 비교) + 2단계 게이트 ───────────────────
def stage_stage12():
    t0 = time.time()
    P = stage_panel()
    proto = load(PROTOCOL_JSON) or stage_protocol()
    Q = load(QUOTES_JSON) or stage_quotes()
    S, covered, metas = score_matrix(P)
    X = P["X"]
    fm = fold_masks(P["ridx"], P["rounds"])
    oos = np.zeros(len(P["y"]), dtype=bool)
    for f in fm:
        oos |= f["test"]
    oos &= covered
    data = load(OUT / "track_b_events.json") or {}
    ev = data.get("events") or []
    o_lo = int(P["as_of"][oos].min()); o_hi = int(P["as_of"][oos].max())
    ev_oos = [e for e in ev if o_lo < e["onset_ts"] <= o_hi]
    ev_by = collections.defaultdict(list)
    for e in ev_oos:
        ev_by[e["symbol"]].append(e["onset_ts"])
    meta = P["meta"]
    # ── 1단계: 302종목 전 회차 기록(제외 사유 포함)
    rc = P["reason_counts"]
    reasons = meta["reasons"]
    per_cycle = dict(n_cycles=int(rc.shape[0]), n_symbols=meta["markets"], checks=int(rc.shape[0] * meta["markets"]),
                     total=int(rc.sum()), by_reason={reasons[i]: int(rc[:, i].sum()) for i in range(len(reasons))},
                     eligible_per_cycle_mean=round(float(rc[:, reasons.index("eligible")].mean()), 2),
                     eligible_per_cycle_p10=float(np.percentile(rc[:, reasons.index("eligible")], 10)),
                     eligible_per_cycle_p90=float(np.percentile(rc[:, reasons.index("eligible")], 90)),
                     excluded_per_cycle_mean=round(float((meta["markets"] - rc[:, reasons.index("eligible")]).mean()), 2),
                     note="모든 (종목, 회차)를 기록했다. 제외는 전부 **결정시점 이전** 관인이면, 미래 60분 관측은 자격에 쓰지 않았다.")
    uni_rows = [dict(reason=r, n=int(rc[:, i].sum()), share=round(float(rc[:, i].sum() / rc.sum()), 4),
                     label=dict(no_bar="마감봉 없음", price_floor="가격 10원 미만", short_history="이력 60분 미만",
                                low_obs_past="직전 60분 거래봉 20분 미만/마지막 봉 무거래", eligible="적격")[r])
                for i, r in enumerate(reasons)]
    # ── 1단계 탐지기 동일 가용성 비교
    det = {}
    rs = rule_score(X)
    det["rule"] = np.where(oos & (rs >= 1.0), rs, np.nan)
    for nm in ("logistic", "lightgbm_v16", "lightgbm_v17"):
        det[nm] = np.where(oos, S[nm], np.nan)
    det["exp_net(stage1)"] = np.where(oos, S["exp_net"], np.nan)
    for cname, c in proto["spec"]["candidates"].items():
        det[cname] = np.where(oos, candidate_score(X, c["atoms"]), np.nan)
    stage1 = {}
    picks12 = {}
    for nm, sc in det.items():
        sel = select_budget(np.nan_to_num(sc, nan=-1e12), P["as_of"], P["syms"])
        stage1[nm] = eval_selection(sel, P, ev_oos, ev_by, nm)
        picks12[nm] = sel
    # ── 2단계 게이트
    R, depth = gate_arrays(P, proto, Q)
    spec = proto["spec"]["stage2"]
    exp_net, pstop = S["exp_net"], S["pstop"]
    g_full = gate_mask(R, S, exp_net, pstop, spec, "full")
    g_quote = gate_mask(R, S, exp_net, pstop, spec, "quote")
    gate_tab = []
    for k in STAGE2_REASONS:
        if k in ("exp_net", "sl_risk"):
            rej = (np.nan_to_num(exp_net, nan=-99.0) < spec["exp_net_min_pct"]) if k == "exp_net" else \
                  (np.nan_to_num(pstop, nan=1.0) > spec["pstop_max"])
        else:
            rej = R[k]
        rej_o = rej & oos
        ok_o = (~rej) & oos
        nv = P["net_base"][np.where(rej_o)[0]]; nv = nv[np.isfinite(nv)]
        kv = P["net_base"][np.where(ok_o)[0]]; kv = kv[np.isfinite(kv)]
        gate_tab.append(dict(reason=k, label=dict(spread="스프레드 > 1.0%", impact="주문충격 > 0.30%", depth="호가잔량 < 2,000만원",
                                                  tv60="직전 60분 거래대금 < 1,000만원", dry="직전 60분 거래봉 < 20분",
                                                  stale="마지막 거래 2분 초과", lag="결정지연 > 120초", overext="최근 과열/추격",
                                                  exp_net="기대순손익 < +0.10%", sl_risk="손절확률 > 55%")[k],
                            rejected=int(rej_o.sum()), rejected_share=round(float(rej_o.sum() / max(1, oos.sum())), 4),
                            rejected_net_mean_pct=mean(nv), passed_net_mean_pct=mean(kv)))
    gate_summary = dict(quote_gate_pass=int((g_quote & oos).sum()), full_gate_pass=int((g_full & oos).sum()),
                        quote_pass_share=round(float((g_quote & oos).sum() / max(1, oos.sum())), 4),
                        full_pass_share=round(float((g_full & oos).sum() / max(1, oos.sum())), 4),
                        oos_rows=int(oos.sum()),
                        passer_vs_failer=dict(pass_net=mean(P["net_base"][np.where(g_full & oos)[0]]),
                                              fail_net=mean(P["net_base"][np.where((~g_full) & oos)[0]]),
                                              pass_surge_rate=round(float(P["y"][g_full & oos].mean()), 4),
                                              fail_surge_rate=round(float(P["y"][~g_full & oos].mean()), 4)))
    # C: 1단계 점수 + 2단계
    sc_c = np.where(g_full & oos, S["exp_net"], np.nan)
    sel_c = select_budget(np.nan_to_num(sc_c, nan=-1e12), P["as_of"], P["syms"])
    sel_c = sel_c[np.isfinite(sc_c[sel_c])]
    # B: 기존 모델 + 호가·유동성 게이트
    sc_b = np.where(g_quote & oos, S["lightgbm_v17"], np.nan)
    sel_b = select_budget(np.nan_to_num(sc_b, nan=-1e12), P["as_of"], P["syms"])
    sel_b = sel_b[np.isfinite(sc_b[sel_b])]
    skip_b = len([i for i in picks12["lightgbm_v17"] if not g_quote[i]])
    stage2 = dict(C_two_stage=eval_selection(sel_c, P, ev_oos, ev_by, "C_two_stage", gate_skipped=skip_b),
                  B_quote_gate=eval_selection(sel_b, P, ev_oos, ev_by, "B_quote_gate"))
    # ── as-of 이동 규칙 시험(호가 지연)
    B = load_bars()
    asym = []
    for extra in (QUOTE_EXTRA_S, 60.0, 130.0):
        lag = max(DECISION_LAG_S, LAG_BAR_P50_S + extra)
        shifted = 0; gs = []; entries = []
        for i in sel_c:
            base = trade_sim_at(B, int(P["syms"][i]), int(P["as_of"][i]), DECISION_LAG_S, P["markets"])
            alt = trade_sim_at(B, int(P["syms"][i]), int(P["as_of"][i]), lag, P["markets"])
            entries.append(alt)
            if alt["entry_at"] != base["entry_at"]:
                shifted += 1
            if alt["gross_pct"] is not None:
                gs.append(alt["gross_pct"] - FEE_PCT - float(P["spread"][i]) - float(P["impact"][i]))
        asym.append(dict(quote_extra_s=extra, order_lag_s=lag, n=int(len(sel_c)), entry_shifted=shifted,
                         shifted_share=round(shifted / max(1, len(sel_c)), 4), net_mean_pct=mean(gs),
                         note="order_decision_at = max(신호+수집·처리, quote_received_at). 진입은 그 이후 마감봉만"))
    out = dict(generated_at=now_iso(), window=[iso(o_lo), iso(o_hi)], oos_days=round((o_hi - o_lo) / 86400.0, 2),
               universe_scope=per_cycle, universe_rows=uni_rows, stage1=stage1, gate=gate_tab,
               gate_summary=gate_summary, stage2=stage2, asof_quote_shift=asym,
               protocol_sha256=proto["spec_sha256"], runtime_s=round(time.time() - t0, 1))
    save(STAGE12_JSON, out)
    print(json.dumps({k: out[k] for k in ("universe_scope", "gate_summary", "asof_quote_shift")}, ensure_ascii=False, indent=1)[:2200])
    return out


# ── 동결 v16 모델(라이브 선행 동결산출물) 적용 ─────────────────────────
def frozen_v16_scores(P):
    try:
        import pickle
        with open(P48_FROZEN, "rb") as f:
            M = pickle.load(f)
        feats = (M.get("meta") or {}).get("features") or V16_FEATURES
        med = np.asarray(M["med"], dtype=np.float64)
        idx = [FEATURES.index(f) for f in feats]
        A = P["X"][:, idx].astype(np.float64)
        A = np.where(np.isfinite(A), A, med[None, :])
        sc = np.asarray(M["gb"].predict_proba(A)[:, 1], dtype=np.float64)
        meta = dict(kind="p48_frozen_lgbm_v16", features=feats,
                    train_cutoff_iso=(M.get("meta") or {}).get("train_cutoff_iso"),
                    train_cutoff_ts=(M.get("meta") or {}).get("train_cutoff_ts"),
                    model_version=(M.get("meta") or {}).get("model_version"),
                    note="동결모델 그대로. 재적합 없음. 절단 이후 구간만 전진이다.")
        return sc, meta
    except Exception as e:  # noqa: BLE001
        return None, dict(kind="p48_frozen_lgbm_v16", error=type(e).__name__ + ": " + str(e)[:120])


def promotion_gate(arm_rows, oos_days, priced_forward, ci_lower, priced_backtest):
    g = dict(min_days=14, observed_days=round(oos_days, 2), days_ok=oos_days >= 14,
             min_priced_forward=300, priced_forward=int(priced_forward), priced_ok=priced_forward >= 300,
             min_ci_lower=0.0, ci_lower=ci_lower, ci_ok=(ci_lower is not None and ci_lower > 0),
             priced_backtest=int(priced_backtest),
             days_needed_at_budget=int(math.ceil(300 / BUDGET_PER_DAY)),
             note="전진 가격확인 = 라이브 수신 경보의 실제 체결가 기준. 추가 연구 알림으로 300건을 채우는 우회 금지.")
    g["verdict"] = ("승격 가능" if (g["days_ok"] and g["priced_ok"] and g["ci_ok"])
                    else "승격 불가 — " + ", ".join([x for x, ok in (("14일", g["days_ok"]), ("전진 300건", g["priced_ok"]), ("CI 하한>0", g["ci_ok"])) if not ok]) + " 미달")
    g["auto_activation"] = False
    return g


# ── P4: 섀도 A/B/C/D ──────────────────────────────────────────────────
def stage_shadow():
    t0 = time.time()
    P = stage_panel()
    proto = load(PROTOCOL_JSON) or stage_protocol()
    Q = load(QUOTES_JSON) or stage_quotes()
    S, covered, metas = score_matrix(P)
    X = P["X"]
    fm = fold_masks(P["ridx"], P["rounds"])
    oos = np.zeros(len(P["y"]), dtype=bool)
    for f in fm:
        oos |= f["test"]
    oos &= covered
    data = load(OUT / "track_b_events.json") or {}
    ev = data.get("events") or []
    o_lo = int(P["as_of"][oos].min()); o_hi = int(P["as_of"][oos].max())
    ev_oos = [e for e in ev if o_lo < e["onset_ts"] <= o_hi]
    ev_by = collections.defaultdict(list)
    for e in ev_oos:
        ev_by[e["symbol"]].append(e["onset_ts"])
    spec = proto["spec"]["stage2"]
    R, depth = gate_arrays(P, proto, Q)
    g_full = gate_mask(R, S, S["exp_net"], S["pstop"], spec, "full")
    g_quote = gate_mask(R, S, S["exp_net"], S["pstop"], spec, "quote")
    g_struct = gate_mask(R, S, S["exp_net"], S["pstop"], spec, "struct")
    # 팔 정의(사전 고정). C_struct·C_expnet_rank 는 **진단용 추가 팔**(사전 정의 C 아님)
    rs = rule_score(X)
    arms = {}
    arms["A_rule"] = np.where(oos & (rs >= 1.0), rs, np.nan)          # 현행 운영 규칙
    arms["A_v17"] = np.where(oos, S["lightgbm_v17"], np.nan)          # 동결 전략 계보(무게이트)
    arms["B_v17_quote_gate"] = np.where(g_quote & oos, S["lightgbm_v17"], np.nan)
    arms["C_two_stage"] = np.where(g_full & oos, S["exp_net"], np.nan)
    arms["C_struct(진단)"] = np.where(g_struct & oos & (rs >= 1.0), rs, np.nan)
    arms["C_expnet만(진단)"] = np.where(oos, S["exp_net"], np.nan)
    res = {}
    sels = {}
    for nm, sc in arms.items():
        sel = select_budget(np.nan_to_num(sc, nan=-1e12), P["as_of"], P["syms"])
        sel = sel[np.isfinite(sc[sel])]
        sels[nm] = sel
        res[nm] = eval_selection(sel, P, ev_oos, ev_by, nm)
    # D: 무거래 기준선
    res["D_no_trade"] = dict(arm="D_no_trade", signals=0, priced=0, unfilled=0, per_day=0.0, net_mean_pct=0.0,
                             net_sum_pct=0.0, win_rate=None, ci=dict(n=0, mean=0.0, ci95=[0.0, 0.0]),
                             exit_mix={}, events_captured=0, recall=0.0, note="0% 수익 · 0% 비용")
    # 동일 타임스탬프 증거
    by_round = collections.defaultdict(set)
    for nm, sel in sels.items():
        for i in sel:
            by_round[int(P["as_of"][i])].add(nm)
    same_ts = dict(rounds_used=len(by_round), arms_per_round_max=max((len(v) for v in by_round.values()), default=0),
                   decision_at_rule="모든 팔 동일: round + %ds (수신 p50 21s + 처리 p50 47s)" % DECISION_LAG_S,
                   entry_rule="결정시각 이후 마감되는 첫 1분봉 종가(전 팔 동일)",
                   budget="15/일 · 종목 60분 쿨다운 · 전 팔 동일",
                   cost="fee 0.10 + 스프레드×1.0 + 호가충격(전 팔 동일)")
    # 게이트가 건너뛴 신호(삭제하지 않고 따로 집계)
    skip = {}
    for nm, sc in (("B_v17_quote_gate", arms["B_v17_quote_gate"]), ("C_two_stage", arms["C_two_stage"])):
        base = sels["A_v17"]
        rej = [i for i in base if not np.isfinite(sc[i])]
        nets = P["net_base"][rej]; nets = nets[np.isfinite(nets)]
        def _cnt(k):
            if k == "exp_net":
                return int(sum(1 for i in rej if np.nan_to_num(S["exp_net"][i], nan=-99.0) < spec["exp_net_min_pct"]))
            if k == "sl_risk":
                return int(sum(1 for i in rej if np.nan_to_num(S["pstop"][i], nan=1.0) > spec["pstop_max"]))
            return int(sum(1 for i in rej if (R[k][i] if k in R else False)))
        skip[nm] = dict(compared_to="A_v17", rejected_n=int(len(rej)), rejected_priced=int(len(nets)),
                        rejected_net_mean_pct=mean(nets),
                        avoided_loss_pct=round(float(-nets[nets < 0].sum()), 2) if len(nets) else 0.0,
                        missed_profit_pct=round(float(nets[nets > 0].sum()), 2) if len(nets) else 0.0,
                        net_gain_pct=round(float(-nets.sum()), 2) if len(nets) else 0.0,
                        missed_surge_n=int(P["y"][rej].sum()),
                        reason_mix={k: _cnt(k) for k in STAGE2_REASONS})
    # A 대비 개선 분해
    def diff(x, base):
        a, b = set(sels.get(base, [])), set(sels.get(x, []))
        dropped, added = sorted(a - b), sorted(b - a)
        dnets = P["net_base"][dropped]; dnets = dnets[np.isfinite(dnets)]
        anets = P["net_base"][added]; anets = anets[np.isfinite(anets)]
        return dict(dropped=int(len(dropped)), dropped_net_sum_pct=round(float(dnets.sum()), 2) if len(dnets) else 0.0,
                    avoided_loss_pct=round(float(-dnets[dnets < 0].sum()), 2) if len(dnets) else 0.0,
                    missed_profit_pct=round(float(dnets[dnets > 0].sum()), 2) if len(dnets) else 0.0,
                    added=int(len(added)), added_net_sum_pct=round(float(anets.sum()), 2) if len(anets) else 0.0)
    deltas = {nm: diff(nm, "A_v17") for nm in ("A_rule", "B_v17_quote_gate", "C_two_stage", "C_struct(진단)", "C_expnet만(진단)")}
    stale = stage_shadow_staleness(P, S, g_full, sels, ev_oos, ev_by)
    # 무거래일(예산이 남아도 거래 안 함)
    days_oos = sorted(set(((P["as_of"][np.where(oos)[0]] + 9 * 3600) // 86400).tolist()))
    trade_days = collections.Counter(((P["as_of"][sels["C_two_stage"]] + 9 * 3600) // 86400).tolist()) if len(sels["C_two_stage"]) else {}
    no_trade_days = len([d for d in days_oos if trade_days.get(d, 0) == 0])
    # 동결모델 기준 전진 구간(동결 절단 이후)
    fz, fz_meta = frozen_v16_scores(P)
    frozen_block = dict(model=fz_meta)
    if fz is not None and fz_meta.get("train_cutoff_ts"):
        cut = int(fz_meta["train_cutoff_ts"])
        w = oos & (P["as_of"] >= cut)
        det_f = {"A_frozen_v16": np.where(w, fz, np.nan),
                 "B_frozen_quote_gate": np.where(w & g_quote, fz, np.nan),
                 "C_two_stage": np.where(w & g_full, S["exp_net"], np.nan)}
        fb = {}
        for nm, sc in det_f.items():
            sel = select_budget(np.nan_to_num(sc, nan=-1e12), P["as_of"], P["syms"])
            sel = sel[np.isfinite(sc[sel])]
            fb[nm] = eval_selection(sel, P, ev_oos, ev_by, nm)
        fb["D_no_trade"] = res["D_no_trade"]
        frozen_block.update(dict(available=True, window=[iso(cut), iso(int(P["as_of"][np.where(w)[0]].max())) if w.any() else None],
                                 rows=int(w.sum()), arms=fb,
                                 note="동결 p48 v16을 **재적합 없이** 그대로 적용한 구간. 이 구간만 진짜 전진(미래 미사용)이다."
                                      " C는 같은 구간의 2단계 모델(폴드4 학습은 11-19 07:05 이전)."))
    else:
        frozen_block.update(dict(available=False))
    # 승격 게이트
    live = (load(LOSS_JSON) or {}).get("live") or {}
    priced_fwd = int((live.get("A_all") or {}).get("direct_priced") or 0)
    ci_lo = (res["C_two_stage"].get("ci") or {}).get("ci95")
    gate = promotion_gate(res, (o_hi - o_lo) / 86400.0, priced_fwd, ci_lo[0] if ci_lo else None,
                          res["C_two_stage"].get("priced"))
    gate["priced_forward_carry"] = int((live.get("A_all") or {}).get("priced") or 0) - priced_fwd
    gate["priced_forward_note"] = "직접 체결가만 %d건. 이월 가격 %d건은 제외해 쟀다(더 보수적)." % (
        priced_fwd, gate["priced_forward_carry"])
    out = dict(generated_at=now_iso(), window=[iso(o_lo), iso(o_hi)], oos_days=round((o_hi - o_lo) / 86400.0, 2),
               oos_rows=int(oos.sum()), arms=res, skipped=skip, deltas_vs_A=deltas, identical=same_ts,
               selections={nm: [[P["markets"][int(P["syms"][i])], int(P["as_of"][i])] for i in sel] for nm, sel in sels.items()},
               staleness=stale,
               no_trade_days=no_trade_days, trade_days=len(trade_days), days_total=len(days_oos),
               frozen_window=frozen_block, gate=gate, protocol_sha256=proto["spec_sha256"],
               runtime_s=round(time.time() - t0, 1))
    save(SHADOW_JSON, out)
    print(json.dumps({k: v for k, v in out.items() if k not in ("arms", "skipped")}, ensure_ascii=False, indent=1)[:1800])
    print(json.dumps({nm: {kk: v[kk] for kk in ("signals", "priced", "net_mean_pct", "win_rate", "ci")} for nm, v in res.items()}, ensure_ascii=False, indent=1))
    return out


# ── P4 전진: 실수신(bar_receipts) as-of 재생 + 라이브 섀도 실적 + 원장 ─────
def receipt_ok_mask(P, rows_idx):
    """행의 결정시각(회차+68s)까지 **직전 60분 모든 봉이 실제 수신**됐는가(실수신 타임스탬프)."""
    con = connect_ro()
    w0 = int(P["as_of"][rows_idx].min()) - 3600 if len(rows_idx) else 0
    rec = collections.defaultdict(list)
    for m, bt, ra in con.execute("select market, bar_ts, received_at from bar_receipts where bar_ts >= ?", (w0,)):
        rec[m].append((int(bt), int(ra)))
    con.close()
    ok = np.zeros(len(rows_idx), dtype=bool)
    detail = dict(checked=0, ok=0, fail_no_receipt=0, fail_late=0, markets_with_receipts=len(rec))
    for s in np.unique(P["syms"][rows_idx]):
        mk = P["markets"][int(s)]
        r = rec.get(mk)
        sel = np.where(P["syms"][rows_idx] == s)[0]
        detail["checked"] += int(len(sel))
        if not r:
            detail["fail_no_receipt"] += int(len(sel))
            continue
        arr = np.array(sorted(r))
        ts, ra = arr[:, 0], arr[:, 1]
        tab = build_sparse(ra, 0.0, np.fmax)
        rr = P["as_of"][rows_idx][sel]
        j1 = np.searchsorted(ts, rr - 60, side="right") - 1
        j0 = np.searchsorted(ts, rr - 3600, side="left")
        good = j1 >= j0
        mx = np.full(len(rr), np.inf)
        if good.any():
            mx[good] = sparse_query(tab, j0[good], j1[good], "max")
        miss = good & (mx <= (rr + DECISION_LAG_S))
        ok[sel] = miss
        detail["ok"] += int(miss.sum())
        detail["fail_late"] += int((~miss).sum())
    return ok, detail


def freshness_stats(P):
    """실제 수신 타임스탬프로 본 결정시점 신선도 — 시장별 (received_at - 봉마감) 중앙값."""
    con = connect_ro()
    mx = int(con.execute("select max(bar_ts) from bar_receipts").fetchone()[0])
    rows = con.execute("select market, bar_ts, received_at from bar_receipts where bar_ts > ?", (mx - 86400,)).fetchall()
    con.close()
    d = collections.defaultdict(list)
    for m, bt, ra in rows:
        d[m].append(ra - bt - 60)
    per = {m: round(float(np.median(v)), 1) for m, v in d.items() if len(v) >= 20}
    vals = np.array(list(per.values())) if per else np.array([0.0])
    return dict(measured_markets=len(per), window_hours=24,
                p10=float(np.percentile(vals, 10)), p50=float(np.percentile(vals, 50)), p90=float(np.percentile(vals, 90)),
                share_le_decision_lag=round(float((vals <= DECISION_LAG_S).mean()), 4),
                share_le_budget=round(float((vals <= 120.0).mean()), 4),
                per_market_top=sorted(per.items(), key=lambda kv: -kv[1])[:5],
                per_market_fastest=sorted(per.items(), key=lambda kv: kv[1])[:5],
                note="수집기는 회차마다 전 종목을 받지 않고 ~5분 모음으로 받는다 → 결정시점(회차+68초)에 "
                     "마감봉이 이미 도착한 시장은 사실상 없다(중앙 230초). 5분 회차 정밀 게이트의 전제가 아직 없다.")


def stage_shadow_staleness(P, S, g_full, sels, ev_oos, ev_by):
    """데이터가 한 회차(5분) 늦게 도착했을 때: 특징·점수·게이트를 직전 회차 행으로 옮겨 재평가."""
    key = {(int(s), int(r)): i for i, (s, r) in enumerate(zip(P["syms"], P["ridx"]))}
    lag = np.array([key.get((int(s), int(r) - 1), -1) for s, r in zip(P["syms"], P["ridx"])], dtype=np.int64)
    has = lag >= 0
    out = {}
    for nm, arr, gate in (("A_v17", S["lightgbm_v17"], None), ("C_two_stage", S["exp_net"], g_full)):
        sc = np.full(len(arr), np.nan)
        sc[has] = arr[lag[has]]
        if gate is not None:
            gm = np.zeros(len(arr), dtype=bool)
            gm[has] = gate[lag[has]]
            sc = np.where(gm, sc, np.nan)
        sel = select_budget(np.nan_to_num(sc, nan=-1e12), P["as_of"], P["syms"])
        sel = sel[np.isfinite(sc[sel])]
        out[nm] = eval_selection(sel, P, ev_oos, ev_by, nm + "_1round_stale")
    return dict(arms=out, rounds_shifted=int(has.sum()),
                note="한 회차 지연 = 수집기 모음 수신(중앙 230초)을 보수적으로 회차 단위로 모사. "
                     "같은 결정시각·진입·비용, 점수·게이트만 이전 회차 기준.")


def stage_forward():
    t0 = time.time()
    P = stage_panel()
    proto = load(PROTOCOL_JSON) or stage_protocol()
    Q = load(QUOTES_JSON) or stage_quotes()
    S, covered, metas = score_matrix(P)
    spec = proto["spec"]["stage2"]
    R, depth = gate_arrays(P, proto, Q)
    g_full = gate_mask(R, S, S["exp_net"], S["pstop"], spec, "full")
    g_quote = gate_mask(R, S, S["exp_net"], S["pstop"], spec, "quote")
    con = connect_ro()
    t0rec = int(con.execute("select min(received_at) from bar_receipts").fetchone()[0])
    con.close()
    w = np.where(covered & (P["as_of"] >= t0rec - 3600))[0]
    ok, det = receipt_ok_mask(P, w)
    win_rows = w[ok]
    data = load(OUT / "track_b_events.json") or {}
    ev = data.get("events") or []
    ev_oos = [e for e in ev if int(P["as_of"][win_rows].min()) < e["onset_ts"] <= int(P["as_of"][win_rows].max())] if len(win_rows) else []
    ev_by = collections.defaultdict(list)
    for e in ev_oos:
        ev_by[e["symbol"]].append(e["onset_ts"])
    arms = {}
    if len(win_rows):
        sc = {"A_v17": np.where(g_quote | ~g_quote, S["lightgbm_v17"], np.nan),
              "A_rule": np.where(rule_score(P["X"]) >= 1.0, rule_score(P["X"]), np.nan),
              "B_v17_quote_gate": np.where(g_quote, S["lightgbm_v17"], np.nan),
              "C_two_stage": np.where(g_full, S["exp_net"], np.nan)}
        for nm, s_ in sc.items():
            s_ok = np.full(len(P["y"]), np.nan); s_ok[win_rows] = s_[win_rows]
            sel = select_budget(np.nan_to_num(s_ok, nan=-1e12), P["as_of"], P["syms"])
            sel = sel[np.isfinite(s_ok[sel])]
            arms[nm] = eval_selection(sel, P, ev_oos, ev_by, nm)
        arms["D_no_trade"] = dict(arm="D_no_trade", signals=0, priced=0, net_mean_pct=0.0, net_sum_pct=0.0,
                                  win_rate=None, ci=dict(n=0, mean=0.0, ci95=None))
    nat = dict(candidates=int(len(win_rows)), quote_gate_pass=int((g_quote & np.isin(np.arange(len(P["y"])), win_rows)).sum()),
               full_gate_pass=int((g_full & np.isin(np.arange(len(P["y"])), win_rows)).sum()),
               net_all=mean(P["net_base"][win_rows]), net_quote_pass=mean(P["net_base"][win_rows][g_quote[win_rows]]) if len(win_rows) else None,
               net_full_pass=mean(P["net_base"][win_rows][g_full[win_rows]]) if len(win_rows) else None)
    live = ((load(LOSS_JSON) or {}).get("live")) or loss_live_section(proto)
    run = dict(run_at=now_iso(), kind="forward_tick",
               window=[iso(int(P["as_of"][win_rows].min())), iso(int(P["as_of"][win_rows].max()))] if len(win_rows) else None,
               observed_days=round((int(P["as_of"][win_rows].max()) - int(P["as_of"][win_rows].min())) / 86400.0, 3) if len(win_rows) else 0.0,
               receipt_detail=det, natural=nat, arms=arms,
               live_shadow=dict(window=(live or {}).get("window"), A_all=((live or {}).get("A_all") or {}),
                                B_quote=((live or {}).get("B_quote") or {})),
               gate=dict(min_days=14, priced_forward=int(((live or {}).get("A_all") or {}).get("priced") or 0),
                         observed_days=round((int(P["as_of"][win_rows].max()) - int(P["as_of"][win_rows].min())) / 86400.0, 3) if len(win_rows) else 0.0,
                         days_needed=max(14, int(math.ceil(300 / BUDGET_PER_DAY))),
                         verdict="미달 — 전진 누적일 0.x일 수준, 라이브 가격확인도 300건에서 멀다. 자동활성 없음"))
    # ── 실측 수집지연(신선도) — 시장별 bar_receipts 중앙값
    fresh = freshness_stats(P)
    out = dict(generated_at=now_iso(), primary=run, freshness=fresh, protocol_sha256=proto["spec_sha256"], runtime_s=round(time.time() - t0, 1))
    save(FORWARD_JSON, out)
    with open(FORWARD_JSONL, "a", encoding="utf-8") as f:
        f.write(json.dumps(run, ensure_ascii=False, default=_json_default) + "\n")
    print(json.dumps({k: v for k, v in out.items() if k != "primary"}, ensure_ascii=False)[:300])
    print(json.dumps({k: out["primary"][k] for k in ("window", "observed_days", "receipt_detail", "natural")}, ensure_ascii=False, indent=1)[:1500])
    return out


# ── 보고서 ──────────────────────────────────────────────────────────────
def _f(x, nd=2):
    try:
        if x is None or (isinstance(x, float) and not math.isfinite(x)):
            return "—"
        return ("%+." + str(nd) + "f") % float(x)
    except (TypeError, ValueError):
        return "—"


def _n(x):
    try:
        return "—" if x is None else format(int(x), ",")
    except (TypeError, ValueError):
        return "—"


def _ci(c):
    if not c or not c.get("ci95"):
        return "—"
    return "[%+.2f, %+.2f]" % (c["ci95"][0], c["ci95"][1])


def _report_staleness(L, fw, sh):
    L.append("### 4.4 실측 수집지연·신선도 — 이 계열의 가장 큰 숨은 비용\n")
    fr = fw.get("freshness") or {}
    if fr.get("measured_markets"):
        L.append("수집기 실수신 기록(bar_receipts, 최근 24시간)으로 본 **시장별 (수신시각 − 봉마감) 중앙값**: "
                 "p10 %s초 · **p50 %s초** · p90 %s초. 회차+68초에 마감봉을 이미 갖고 있는 시장 비중 **%s**, 120초 예산 안에 드는 시장 **%s**.\n"
                 % (fr.get("p10"), fr.get("p50"), fr.get("p90"), _pct(fr.get("share_le_decision_lag")), _pct(fr.get("share_le_budget"))))
        L.append("> 수집기는 회차마다 전 종목을 받지 않고 약 5분 단위로 묶어 받는다. 그래서 5분 회차 알림은 **실제로는 2.5~5분 지난 봉**으로 결정한다. "
                 "52차 지시가 요구한 '수집지연·호가 신선도' 게이트를 실측값으로 걸으면 전 종목이 탈락한다 — 게이트 결함이 아니라 **수집 주기**의 한계다.\n")
        sl = (sh.get("staleness") or {}).get("arms") or {}
        if sl:
            L.append("| 팔(한 회차 지연) | 신호 | 가격확인 | 순손익%/건 | 승률 | 95%CI |")
            L.append("| --- | --- | --- | --- | --- | --- |")
            for nm, d in sl.items():
                L.append("| %s | %s | %s | %s | %s | %s |" % (nm, _n(d.get("signals")), _n(d.get("priced")),
                                                             _f(d.get("net_mean_pct")), _pct(d.get("win_rate")), _ci(d.get("ci"))))
            L.append("")
            L.append("> %s" % ((sh.get("staleness") or {}).get("note") or ""))
    L.append("")


def stage_report():
    P = stage_panel()
    meta = P["meta"]
    proto = load(PROTOCOL_JSON) or {}
    loss = load(LOSS_JSON) or {}
    s12 = load(STAGE12_JSON) or {}
    sh = load(SHADOW_JSON) or {}
    fw = load(FORWARD_JSON) or {}
    bd = boundary_compare()
    ver = load(TEST_RESULT_PATH) or {}
    arms = sh.get("arms") or {}
    A = arms.get("A_v17") or {}
    AR = arms.get("A_rule") or {}
    B = arms.get("B_v17_quote_gate") or {}
    C = arms.get("C_two_stage") or {}
    D = arms.get("D_no_trade") or {}
    dl = sh.get("deltas_vs_A") or {}
    sk = sh.get("skipped") or {}
    g = sh.get("gate") or {}
    L = []
    L.append("# GPT 52차 트랙B 보고서 — 손실원인 직접분석 · 기대순손익 2단계 게이트 · 섀도 A/B/C/D\n")
    L.append("생성 %s · 실행 `research/p52_track_b_2stage_pnl.py` · 독립검증 `research/verify_p52_track_b.py`  " % now_iso())
    L.append("경계: 라이브 수집기·예산·D70c·동결모델·forward_tracks·실거래·운영원장 **무수정** — `upbit_1m.db`·`p48_shadow.db` 는 `mode=ro`, 라이브 파일 해시 불변. 프로토콜 sha256 `%s` — **평가 전 동결**.\n" % (proto.get("spec_sha256", "")[:16]))
    L.append("---\n")
    L.append("## 0. 한 줄\n")
    imp_v = None; imp_s = None
    if C.get("net_mean_pct") is not None and A.get("net_mean_pct") is not None:
        imp_v = C["net_mean_pct"] - A["net_mean_pct"]
    if C.get("net_sum_pct") is not None and A.get("net_sum_pct") is not None:
        imp_s = C["net_sum_pct"] - A["net_sum_pct"]
    L.append("**기준선 A(동결 전략 계보 v17, 무게이트)는 건당 %s%% / 합 %s%%p, 2단계 C는 건당 %s%% / 합 %s%%p — "
             "건당 %s%%p · 합 %s%%p 개선. 회피한 손실 %s%%p vs 놓친 이익 %s%%p. 승격은 아직 불가(%s).**\n"
             % (_f(A.get("net_mean_pct")), _f(A.get("net_sum_pct")), _f(C.get("net_mean_pct")), _f(C.get("net_sum_pct")),
                _f(imp_v), _f(imp_s), _f((dl.get("C_two_stage") or {}).get("avoided_loss_pct")),
                _f((dl.get("C_two_stage") or {}).get("missed_profit_pct")), g.get("verdict", "—")))
    L.append("| 항목 | A_rule(현행 운영규칙) | A_v17(동결 계보·무게이트) | B(v17+호가·유동성) | C(2단계: 급등전 모델→기대손익) | D(무거래) |")
    L.append("| --- | --- | --- | --- | --- | --- |")
    for k, lab in (("signals", "신호"), ("priced", "가격확인"), ("unfilled", "미체결"), ("per_day", "건/일"),
                   ("net_mean_pct", "순손익%/건"), ("net_sum_pct", "순손익 합%p"), ("win_rate", "승률"),
                   ("recall", "급등 재현율"), ("events_captured", "사건 포착")):
        if k == "win_rate":
            row = [_ci(x) for x in (AR, A, B, C, D)]
            L.append("| %s | %s | %s | %s | %s | %s |" % (lab, *[(f"{_pct(x.get('win_rate'))}") for x in (AR, A, B, C, D)]))
            continue
        if k == "recall":
            L.append("| %s | %s | %s | %s | %s | %s |" % (lab, *[_pct(x.get(k)) for x in (AR, A, B, C, D)]))
            continue
        vals = []
        for x in (AR, A, B, C, D):
            v = x.get(k)
            vals.append(_f(v) if k in ("net_mean_pct", "net_sum_pct") else _n(v))
        L.append("| %s | %s | %s | %s | %s | %s |" % (lab, *vals))
    L.append("| 95%%CI(종목블록) | %s | %s | %s | %s | — |" % (_ci(AR.get("ci")), _ci(A.get("ci")), _ci(B.get("ci")), _ci(C.get("ci"))))
    L.append("")
    L.append("> A_v17 = 동결 전략의 **계보**(v17, 17특징)를 폴드별로 인과 재적합한 기준선이다(51차와 같은 정의). "
             "실제 동결 파일(p48 v16)을 **재적합 없이** 적용한 전진 결과는 §4.1에 따로 분리했다 — 두 계보를 섞지 않는다. "
             "A_rule 은 지금 운영 중인 규칙 알림(현행선)이다.\n")
    L.append("| A 대비 | 제거 신호 | 회피 손실%p | 놓친 이익%p | 순개선%p | 추가 신호 | 추가 손익%p |")
    L.append("| --- | --- | --- | --- | --- | --- | --- |")
    for nm in ("A_rule", "B_v17_quote_gate", "C_two_stage"):
        dd = dl.get(nm) or {}
        netg = round(dd.get("avoided_loss_pct", 0) - dd.get("missed_profit_pct", 0), 2)
        L.append("| %s | %s | %s | %s | %s | %s | %s |" % (nm, _n(dd.get("dropped")), _f(dd.get("avoided_loss_pct")),
                                                          _f(dd.get("missed_profit_pct")), _f(netg), _n(dd.get("added")), _f(dd.get("added_net_sum_pct"))))
    L.append("")
    L.append("- 무거래일(게이트가 전부 막은 날): **%s일 / %s일**, 거래일 %s일 — 예산이 남아도 거래하지 않는 규칙이 실제로 작동했다."
             % (sh.get("no_trade_days"), sh.get("days_total"), sh.get("trade_days")))
    L.append("- 동일조건: %s" % json.dumps(sh.get("identical") or {}, ensure_ascii=False))
    L.append("- 게이트가 A_v17 신호를 건너뛴 몫(삭제 안 함, 별도 집계): B %s건(순 %s%%/건), C %s건(순 %s%%/건)"
             % (sk.get("B_v17_quote_gate", {}).get("rejected_n"), _f(sk.get("B_v17_quote_gate", {}).get("rejected_net_mean_pct")),
                sk.get("C_two_stage", {}).get("rejected_n"), _f(sk.get("C_two_stage", {}).get("rejected_net_mean_pct"))))
    L.append("")
    L.append("---\n")
    # P3
    L.append("## 1. P3 — 손실원인 직접분석 (결정시점 이전 특징만) [↗ 상세: `track_b_loss_causes.json`]\n")
    pool = loss.get("pool") or {}
    L.append("알림 풀: 기존 4탐지기(rule·logistic·v16·v17) 일 15건 예산 → 종목·회차 중복 제거 **%s건**(51차와 같은 정의). "
             "가격확인 %s · 미체결 %s. 분모 정합: 총 %s = 범주 합 %s = priced %s + unfilled %s.\n"
             % (_n(pool.get("n")), _n(pool.get("priced")), _n(pool.get("unfilled")),
                _n((pool.get("reconciliation") or {}).get("total")), _n((pool.get("reconciliation") or {}).get("categories")),
                _n((pool.get("reconciliation") or {}).get("priced")), _n((pool.get("reconciliation") or {}).get("unfilled"))))
    L.append("| 범주(우선순위) | n | 비중 | 순손익%/건 | 중앙 | 승률 | 급등라벨 | 사건포착 | 그 범주를 빼면: 회피손실%p | 놓친이익%p | 순개선%p | 놓친급등 n |")
    L.append("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for r in loss.get("categories") or []:
        L.append("| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |" % (
            r.get("label"), _n(r.get("n")), _pct(r.get("share")), _f(r.get("net_mean_pct")), _f(r.get("net_median_pct")),
            _pct(r.get("win_rate")), _pct(r.get("surge_rate")), _n(r.get("events_captured")),
            _f(r.get("avoided_loss_pct")), _f(r.get("missed_profit_pct")), _f(r.get("net_gain_if_skipped_pct")), _n(r.get("missed_surge_n"))))
    L.append("")
    L.append("### 1.1 조건 하나씩(중첩 허용) — 숨기지 않은 marginal\n")
    L.append("| 조건 | 해당 n | 비중 | 순손익%/건 | 회피손실%p | 놓친이익%p | 순개선%p | 놓친급등 n |")
    L.append("| --- | --- | --- | --- | --- | --- | --- | --- |")
    for r in loss.get("marginal") or []:
        L.append("| %s | %s | %s | %s | %s | %s | %s | %s |" % (r.get("label"), _n(r.get("n")), _pct(r.get("share")),
                                                             _f(r.get("net_mean_pct")), _f(r.get("avoided_loss_pct")),
                                                             _f(r.get("missed_profit_pct")), _f(r.get("net_gain_if_skipped_pct")), _n(r.get("missed_surge_n"))))
    L.append("")
    L.append("### 1.2 조합으로 뺐을 때\n")
    L.append("| 필터 | 제거 n | 남는 n | 회피손실%p | 놓친이익%p | 순개선%p | 남은 순손익%/건 | 남은 사건 |")
    L.append("| --- | --- | --- | --- | --- | --- | --- | --- |")
    for r in loss.get("combos") or []:
        L.append("| %s | %s | %s | %s | %s | %s | %s | %s |" % (r.get("filter"), _n(r.get("removed_n")), _n(r.get("kept_n")),
                                                             _f(r.get("avoided_loss_pct")), _f(r.get("missed_profit_pct")),
                                                             _f(r.get("net_gain_pct")), _f(r.get("kept_net_mean_pct")), _n(r.get("kept_events"))))
    L.append("")
    lv = loss.get("live") or {}
    if lv.get("available"):
        a_, b_ = lv.get("A_all") or {}, lv.get("B_quote") or {}
        L.append("### 1.3 실제 수신 경보(라이브 섀도 원장) 교차확인\n")
        L.append("| 팔 | 경보 | 가격확인 | 직접체결/이월 | 순손익%/건(전체) | 직접만 | 이월만 | 승률 | 호가실측 |")
        L.append("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
        for nm, x in (("A 실수신 전체", a_), ("B 실호가·스프레드≤1%", b_)):
            L.append("| %s | %s | %s | %s/%s | %s | %s | %s | %s | %s |" % (nm, _n(x.get("alerts")), _n(x.get("priced")),
                                                                         _n(x.get("direct_priced")), _n(x.get("carry_priced")),
                                                                         _f(x.get("net_mean_pct")), _f(x.get("net_direct_mean_pct")),
                                                                         _f(x.get("net_carry_mean_pct")), _pct(x.get("win")), _n(x.get("quote_measured"))))
        L.append("")
        L.append("> %s" % (lv.get("note") or ""))
        L.append("")
    L.append("---\n")
    # P2 stage1
    L.append("## 2. P2 1단계 — 302종목 전 회차 기록 + 동일 결정시점 가용성 비교\n")
    us = s12.get("universe_scope") or {}
    L.append("전 종목·전 회차 확인: **%s회차 × %s종목 = %s건** — 합이 정확히 %s건이다(제외 사유 포함 전부 기록).\n"
             % (_n(us.get("n_cycles")), _n(us.get("n_symbols")), _n(us.get("checks")), _n(us.get("total"))))
    L.append("| 제외/적격 사유 | n | 비중 | 의미 |")
    L.append("| --- | --- | --- | --- |")
    for r in s12.get("universe_rows") or []:
        L.append("| %s | %s | %s | %s |" % (r.get("label"), _n(r.get("n")), _pct(r.get("share")), r.get("reason")))
    L.append("")
    L.append("회차당 적격 종목 평균 **%s개**(p10 %s · p90 %s) — 나머지는 거래 자체가 없거나 이력·가격 조건 미달."
             % (us.get("eligible_per_cycle_mean"), us.get("eligible_per_cycle_p10"), us.get("eligible_per_cycle_p90")))
    L.append("**자격 조건에 미래 60분 관측을 쓰지 않았다** — 51차의 '앞·뒤 60분 각 20분' 조건을 '직전 60분 20분'으로 바꾼 결과 "
             "유효행이 142,037 → **%s행**으로 늘었고, 라벨 미관측 행은 %s행뿐이다(51차는 유효 142,037행·OOS 89,104행이었다).\n"
             % (_n(meta.get("rows")), _n(meta.get("label_unobserved"))))
    L.append("| 1단계 탐지기(일 15건) | 신호 | 건/일 | 정밀도 | 재현율 | FPR(사건) | 리드 중앙(분) | 순손익%/건 | 95%CI | 승률 |")
    L.append("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for nm, d in (s12.get("stage1") or {}).items():
        L.append("| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |" % (nm, _n(d.get("signals")), d.get("per_day"),
                                                                       _pct(d.get("precision")), _pct(d.get("recall")),
                                                                       _pct(d.get("fpr_event")), d.get("lead_median_min"),
                                                                       _f(d.get("net_mean_pct")), _ci(d.get("ci")), _pct(d.get("win_rate"))))
    L.append("")
    L.append("---\n")
    # P2 stage2
    L.append("## 3. P2 2단계 — 기대순손익·호가·유동성·신선도 게이트\n")
    gs = s12.get("gate_summary") or {}
    L.append("호가·유동성 게이트 통과 %s · 전체(기대손익·손절위험 포함) 통과 %s (OOS %s행). "
             "통과군 순손익 %s%%/건 vs 탈락군 %s%%/건, 급등라벨 %s vs %s.\n"
             % (_pct(gs.get("quote_pass_share")), _pct(gs.get("full_pass_share")), _n(gs.get("oos_rows")),
                _f((gs.get("passer_vs_failer") or {}).get("pass_net")), _f((gs.get("passer_vs_failer") or {}).get("fail_net")),
                _pct((gs.get("passer_vs_failer") or {}).get("pass_surge_rate")), _pct((gs.get("passer_vs_failer") or {}).get("fail_surge_rate"))))
    L.append("| 거부 사유 | 탈락 n | 비중 | 탈락군 순손익%/건 | 통과군 순손익%/건 |")
    L.append("| --- | --- | --- | --- | --- |")
    for r in s12.get("gate") or []:
        L.append("| %s | %s | %s | %s | %s |" % (r.get("label"), _n(r.get("rejected")), _pct(r.get("rejected_share")),
                                                 _f(r.get("rejected_net_mean_pct")), _f(r.get("passed_net_mean_pct"))))
    L.append("")
    L.append("### 3.1 as-of 진입시각 이동(호가가 늦게 오면 그 뒤에만 진입)\n")
    L.append("| 호가 추가지연 | order_decision_at | 진입봉 이동 | 이동 비중 | 순손익%/건 |")
    L.append("| --- | --- | --- | --- | --- |")
    for r in s12.get("asof_quote_shift") or []:
        L.append("| +%ss | 회차+%ss | %s건 | %s | %s |" % (r.get("quote_extra_s"), r.get("order_lag_s"),
                                                          _n(r.get("entry_shifted")), _pct(r.get("shifted_share")), _f(r.get("net_mean_pct"))))
    st2 = s12.get("stage2") or {}
    L.append("")
    L.append("- C(2단계): 신호 %s · 가격확인 %s · 순손익 %s%%/건 · 승률 %s · CI %s"
             % (_n((st2.get("C_two_stage") or {}).get("signals")), _n((st2.get("C_two_stage") or {}).get("priced")),
                _f((st2.get("C_two_stage") or {}).get("net_mean_pct")), _pct((st2.get("C_two_stage") or {}).get("win_rate")),
                _ci((st2.get("C_two_stage") or {}).get("ci"))))
    L.append("- B(호가·유동성): 신호 %s · 가격확인 %s · 순손익 %s%%/건 · 승률 %s · CI %s"
             % (_n((st2.get("B_quote_gate") or {}).get("signals")), _n((st2.get("B_quote_gate") or {}).get("priced")),
                _f((st2.get("B_quote_gate") or {}).get("net_mean_pct")), _pct((st2.get("B_quote_gate") or {}).get("win_rate")),
                _ci((st2.get("B_quote_gate") or {}).get("ci"))))
    L.append("")
    L.append("---\n")
    # P4
    L.append("## 4. P4 — 전진 섀도 A/B/C/D (동일 수신데이터·동일 타임스탬프·동일 예산·동일 비용)\n")
    fz = sh.get("frozen_window") or {}
    L.append("### 4.1 동결 p48 v16 재적합 없이 적용한 전진 구간(진짜 미래 미사용)\n")
    if fz.get("available"):
        L.append("구간 %s ~ %s · 행 %s · 모델 %s\n" % ((fz.get("window") or ["—", "—"])[0], (fz.get("window") or ["—", "—"])[1],
                                                       _n(fz.get("rows")), (fz.get("model") or {}).get("model_version")))
        L.append("| 팔 | 신호 | 가격확인 | 순손익%/건 | 순손익 합%p | 승률 | 95%CI |")
        L.append("| --- | --- | --- | --- | --- | --- | --- |")
        for nm, d in (fz.get("arms") or {}).items():
            L.append("| %s | %s | %s | %s | %s | %s | %s |" % (nm, _n(d.get("signals")), _n(d.get("priced")),
                                                               _f(d.get("net_mean_pct")), _f(d.get("net_sum_pct")),
                                                               _pct(d.get("win_rate")), _ci(d.get("ci"))))
        L.append("")
        L.append("> %s" % (fz.get("note") or ""))
    else:
        L.append("동결모델 적용 불가: %s" % json.dumps(fz.get("model") or {}, ensure_ascii=False))
    L.append("")
    L.append("### 4.2 실수신(bar_receipts) as-of 재생 — 수신 타임스탬프로 '그 시각에 실제로 갖고 있던 봉'만 사용\n")
    pr = fw.get("primary") or {}
    rd = pr.get("receipt_detail") or {}
    L.append("창 %s ~ %s · 검사 %s행 중 수신확인 %s행(지연/미수신 %s). 자연(예산 무관) 순손익: 전체 %s%% · 호가게이트 통과 %s%% · 전체게이트 통과 %s%%\n"
             % ((pr.get("window") or ["—", "—"])[0], (pr.get("window") or ["—", "—"])[1], _n(rd.get("checked")), _n(rd.get("ok")),
                _n((rd.get("fail_late") or 0) + (rd.get("fail_no_receipt") or 0)),
                _f((pr.get("natural") or {}).get("net_all")), _f((pr.get("natural") or {}).get("net_quote_pass")),
                _f((pr.get("natural") or {}).get("net_full_pass"))))
    L.append("| 팔(일 15건, 이 창에선 하루 상한) | 신호 | 가격확인 | 순손익%/건 | 승률 |")
    L.append("| --- | --- | --- | --- | --- |")
    for nm, d in (pr.get("arms") or {}).items():
        L.append("| %s | %s | %s | %s | %s |" % (nm, _n(d.get("signals")), _n(d.get("priced")),
                                               _f(d.get("net_mean_pct")), _pct(d.get("win_rate"))))
    L.append("")
    L.append("> 이 창은 0.73일이라 하루 예산 15건이 전부다. 규칙은 수신확인이 끝난 행 중 조건 충족이 없어 0건, B는 15건 모두 호가게이트를 통과해 A와 같다 — 이 창에서 호가게이트가 걸러낸 것은 없다. **n=15로는 팔 우열을 말할 수 없다.** 반복 실행은 `track_b_forward_shadow.jsonl` 에 실행별로 1줄씩 쌓이지만, 그것은 누적 일수가 아니다(전진 누적일은 0일).")
    L.append("### 4.3 승격 게이트\n")
    L.append("| 조건 | 요구 | 현재 | 판정 |")
    L.append("| --- | --- | --- | --- |")
    L.append("| 관측일 | 14일 | %s일 | %s |" % (g.get("observed_days"), "충족" if g.get("days_ok") else "미달"))
    L.append("| 전진 가격확인 | 300건 | %s건(직접 체결가만) | %s |" % (g.get("priced_forward"), "충족" if g.get("priced_ok") else "미달"))
    L.append("| 95%%CI 하한 | > 0 | %s | %s |" % (_f(g.get("ci_lower")), "충족" if g.get("ci_ok") else "미달"))
    L.append("| 15/일 예산으로 300건 필요일 | — | **%s일** | — |" % g.get("days_needed_at_budget"))
    L.append("")
    L.append("→ **%s. 라이브 전략·실행 규칙·동결모델 무변경, 자동활성 없음.**\n" % g.get("verdict"))
    L.append("")
    _report_staleness(L, fw, sh)
    L.append("---\n")
    L.append("## 5. 남은 위험\n")
    L.append("- **호가 프록시**: 과거 5분 회차의 실제 호가가 없다. 오늘(11-21) 캡처 95종목 + 51차 실측 134종목을 시장별 상수로 쓰고, 스프레드 ×1.16/×2.0 민감도로 경계를 봤다. 경보가 몰리는 분은 실제 스프레드가 더 넓다.")
    L.append("- **주문크기 100만원 고정**: 호가잔량 대비 충격은 대부분 0이지만(중앙 0, p90 0.24%), 얇은 종목은 실제로 더 나쁘다.")
    L.append("- **TP/SL은 1분봉 경로 가정**: 봉내 경로 미관측, 손절 우선 체결 가정. 목표·손절 동시 터치 봉은 손절로 계산(보수적).")
    L.append("- **생존 편향**: 302종목은 오늘 목록이다. 11-09~11-21 상장폐지·거래정지 종목은 빠졌다.")
    L.append("- **전진 표본 부족**: 실수신 as-of 재생은 %s일, 라이브 경보도 수백 건 수준 — 300건·14일 게이트를 채우려면 20일 이상 누적이 필요하다." % (pr.get("observed_days")))
    L.append("- **기대순손익 회귀의 잡음**: 분포가 두꺼운 손익을 huber로 회귀한 결과라 순위 신호는 약하다. 문턱(+0.10%)은 과거 결과를 보고 바꾸지 않았다.")
    L.append("")
    L.append("### 5.1 이 결과가 지시하는 다음 수\n")
    L.append("1. **기대순손익 '문턱(+0.10%%)'이 잘못된 부품이다** — OOS 행의 99.2%%를 거부하는데, 그 통과군이 탈락군보다 나쁘다(%s vs %s%%/건). 모델은 순위로만 쓰고, 거부는 구조 비용(스프레드·호가충격·잔량·거래대금·과열)으로만 거는 편이 낫다. 진단 팔 '규칙+구조게이트'가 유일하게 손익분기를 넘겼다(순손익 %s%%/건, 신호 %s, 95%%CI %s).\n"
             % (_f((gs.get("passer_vs_failer") or {}).get("pass_net")), _f((gs.get("passer_vs_failer") or {}).get("fail_net")),
                _f((arms.get("C_struct(진단)") or {}).get("net_mean_pct")), _n((arms.get("C_struct(진단)") or {}).get("signals")),
                _ci((arms.get("C_struct(진단)") or {}).get("ci"))))
    L.append("2. **2단계의 두 부품을 분리해야 한다** — 기대순손익 모델은 급등 포착을 0%로 만든다(재현율 0, 사건 0건). 1단계 급등 모델은 유지하고, 기대순손익은 '거래 크기·건너뛰기' 판단에만 쓰는 구조로 바꿔 재측정한다.\n")
    L.append("3. **호가·유동성 게이트(B)는 15/일에서 거의 걸러내지 않는다**(A_v17 120건 중 6건). 게이트가 실제로 거른 것은 과열/추격(%s건)과 기대손익 문턱(%s건)이다.\n"
             % (_n(((sh.get("skipped") or {}).get("C_two_stage") or {}).get("reason_mix", {}).get("overext")),
                _n(((sh.get("skipped") or {}).get("C_two_stage") or {}).get("reason_mix", {}).get("exp_net"))))
    L.append("4. **수집 주기가 1순위 병목이다** — 5분 회차 결정시각에 마감봉이 도착한 시장이 0%다(중앙 237초 지연). 우선 60~80종목을 회차마다 실제로 받는지 확인하고(18차 작업), 그 종목군에서만 5분 정밀 게이트를 다시 잰다.\n")
    L.append("5. **전진 누적** — 프로토콜을 동결한 채 15/일로 20일 이상 쌓아 300건을 채운 뒤에만 승격을 판정한다. 지금은 어떤 팔도 CI 하한이 0을 넘지 못한다.\n")
    L.append("")
    L.append("---\n")
    L.append("## 6. 검증(독립 스크립트)\n")
    if ver.get("summary"):
        s_ = ver["summary"]
        L.append("`research/verify_p52_track_b.py` — 메인 모듈을 import 하지 않고 원천 DB·산출물만으로 재계산: **%s (통과 %s/%s)**\n"
                 % ("ALL PASS" if s_.get("failed", 0) == 0 else "FAIL 있음", s_.get("passed"), s_.get("total")))
        L.append("| 그룹 | 확인 | 결과 |")
        L.append("| --- | --- | --- |")
        for gname, gv in (ver.get("groups") or {}).items():
            L.append("| %s | %s | %s |" % (gname, gv.get("desc"), "PASS" if gv.get("ok") else "FAIL"))
    else:
        L.append("검증 결과 파일 `%s` — 본 보고서 생성 후 실행된다." % TEST_RESULT_PATH)
    L.append("")
    L.append("> **테스트 PASS 는 수익성 근거가 아니다.** 검증은 인과성·계약·경계만 확인한다. 수익성 판정은 §0의 CI와 §4.3 게이트가 한다.")
    L.append("")
    L.append("---\n")
    L.append("## 7. 재현·산출물·해시\n")
    L.append("```")
    L.append("<WORKSPACE>/.venv_research/bin/python research/p52_track_b_2stage_pnl.py --stage all")
    L.append("<WORKSPACE>/.venv_research/bin/python research/verify_p52_track_b.py")
    L.append("```")
    L.append("")
    L.append("| 파일 | sha256 |")
    L.append("| --- | --- |")
    for p in [RES / "p52_track_b_2stage_pnl.py", RES / "verify_p52_track_b.py", PROTOCOL_JSON, PANEL_NPZ,
              PANEL_JSON, QUOTES_JSON, SCORES_NPZ, LOSS_JSON, STAGE12_JSON, SHADOW_JSON, FORWARD_JSON]:
        if Path(p).exists():
            L.append("| `%s` | `%s` |" % (str(Path(p)).replace("<WORKSPACE>/", ""), sha256_file(p)))
    L.append("")
    L.append("**경계**: 라이브 파일 %s개 중 변경 %s개 · upbit_1m.db 해시 동일 %s / 추가만 %s (행 %s → %s) · p48 원장 무수정 %s"
             % (bd.get("n_files"), len(bd.get("changed_files") or []), bd.get("db_unchanged"), bd.get("db_append_only"),
                bd.get("db_rows", [None, None])[0], bd.get("db_rows", [None, None])[1], bd.get("readonly_dbs_unchanged")))
    L.append("  **작업 착수 이전 기준**: 51차 종료 스냅샷(%s)과 대조한 %s개 파일 중 불일치 %s개(%s) — 착수 전 상태에서 바뀐 라이브 파일이 없다."
             % (bd.get("prev_ref"), bd.get("prev_checked"), len(bd.get("prev_diff") or []),
                ", ".join(bd.get("prev_diff") or []) or "없음"))
    L.append("")
    L.append("**새로 만든 파일(이 작업 소유)**: `research/p52_track_b_2stage_pnl.py` · `research/verify_p52_track_b.py` · "
             "`research/.p52_shadow/track_b_*` · `research/reports/gpt_52nd_track_b_report_20261121.md` · "
             "`research/evaluation_summaries/gpt_52nd_track_b_20261121.json` · `research/test_results/verify_p52_track_b_20261121.json`. **수정한 라이브 파일: 없음.**")
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text("\n".join(L) + "\n", encoding="utf-8")
    summary = dict(task="GPT 52차 트랙B", generated_at=now_iso(), protocol_sha256=proto.get("spec_sha256"),
                   window=sh.get("window"), oos_days=sh.get("oos_days"), panel={k: meta.get(k) for k in
                   ("rows", "positives", "prevalence", "markets", "rounds", "events", "label_unobserved")},
                   arms=arms, deltas_vs_A=dl, skipped=sk, gate=g, no_trade_days=sh.get("no_trade_days"),
                   loss=dict(pool=loss.get("pool"), categories=loss.get("categories"), combos=loss.get("combos"), live=loss.get("live")),
                   stage1=s12.get("stage1"), universe=s12.get("universe_scope"), gate_detail=s12.get("gate"),
                   asof_quote_shift=s12.get("asof_quote_shift"), forward=fw.get("primary"),
                   frozen_window=sh.get("frozen_window"), boundary=bd, verification=ver.get("summary"),
                   headline=dict(negative_pnl_improvement_per_trade_pct=imp_v, negative_pnl_improvement_sum_pct=imp_s,
                                 avoided_loss_pct=(dl.get("C_two_stage") or {}).get("avoided_loss_pct"),
                                 missed_profit_pct=(dl.get("C_two_stage") or {}).get("missed_profit_pct"),
                                 promotion_gap=dict(days=g.get("observed_days"), priced_forward=g.get("priced_forward"),
                                                    ci_lower=g.get("ci_lower"), days_needed=g.get("days_needed_at_budget"))),
                   report=str(REPORT_PATH), test_result=str(TEST_RESULT_PATH))
    save(SUMMARY_PATH, summary)
    print("report", REPORT_PATH, len(L), "lines")
    return summary


def _pct(x):
    try:
        return "—" if x is None else "%.1f%%" % (100.0 * float(x))
    except (TypeError, ValueError):
        return "—"


def stage_telegram():
    sh = load(SHADOW_JSON) or {}
    loss = load(LOSS_JSON) or {}
    s12 = load(STAGE12_JSON) or {}
    arms = sh.get("arms") or {}
    dl = (sh.get("deltas_vs_A") or {}).get("C_two_stage") or {}
    g = sh.get("gate") or {}
    A = arms.get("A_v17") or {}; C = arms.get("C_two_stage") or {}
    T = ["<b>[변경적용 · 52차 트랙B(손실원인·2단계손익게이트·ABCD)]</b>",
         "· 라이브 수집기·예산·D70c·동결모델·실거래 <b>무변경</b> · 승격·자동활성 <b>없음</b>",
         "· 302종목 전 회차 %s건 기록 · OOS %s일 · 프로토콜 사전 동결" % (_n((s12.get("universe_scope") or {}).get("checks")), sh.get("oos_days")),
         "", "<b>1) 순손익 개선(A=동결 계보 v17 무게이트 → C=2단계)</b>",
         "· A: %s%%/건 · 합 %s%%p → C: %s%%/건 · 합 %s%%p = <b>%s%%p/건 · %s%%p 개선</b>" % (
             _f(A.get("net_mean_pct")), _f(A.get("net_sum_pct")), _f(C.get("net_mean_pct")), _f(C.get("net_sum_pct")),
             _f((C.get("net_mean_pct") or 0) - (A.get("net_mean_pct") or 0)), _f((C.get("net_sum_pct") or 0) - (A.get("net_sum_pct") or 0))),
         "· 회피 손실 %s%%p vs 놓친 이익 %s%%p (신호 %s건 제거·%s건 추가)" % (_f(dl.get("avoided_loss_pct")), _f(dl.get("missed_profit_pct")),
                                                                       _n(dl.get("dropped")), _n(dl.get("added"))),
         "", "<b>2) 손실원인(상위)</b>"]
    cats = sorted([r for r in (loss.get("categories") or []) if r.get("n")],
                  key=lambda r: -(r.get("net_gain_if_skipped_pct") or 0))
    for r in cats[:3]:
        T.append("· %s: %s건 · %s%%/건 · 빼면 회피 %s vs 놓침 %s" % (r.get("label"), _n(r.get("n")), _f(r.get("net_mean_pct")),
                                                               _f(r.get("avoided_loss_pct")), _f(r.get("missed_profit_pct"))))
    T += ["", "<b>3) 2단계 게이트</b>",
          "· 호가·유동성 통과 %s · 기대손익·손절위험 포함 통과 %s" % (
              _pct((s12.get("gate_summary") or {}).get("quote_pass_share")), _pct((s12.get("gate_summary") or {}).get("full_pass_share"))),
          "· 무거래일 %s일 / %s일 · 순손익 목표로 전환(급등확률 아님)" % (sh.get("no_trade_days"), sh.get("days_total")),
          "", "<b>4) 승격 게이트</b>",
          "· 관측 %s일/14 · 전진 가격확인 %s/300 · CI 하한 %s → <b>미달</b>" % (g.get("observed_days"), g.get("priced_forward"), _f(g.get("ci_lower"))),
          "· 15/일 예산이면 300건은 최소 <b>%s일</b> — 우회·자동활성 없음" % g.get("days_needed_at_budget"),
          "", "보고서: research/reports/gpt_52nd_track_b_report_20261121.md"]
    text = "\n".join(T)
    cfg = load(TG_CONFIG) or {}
    tok, chat = cfg.get("bot_token"), cfg.get("chat_id")
    if not tok or not chat:
        out = dict(sent=False, reason="no_config")
    else:
        import urllib.request
        data = json.dumps(dict(chat_id=chat, text=text, parse_mode="HTML", disable_web_page_preview=True)).encode()
        req = urllib.request.Request("https://api.telegram.org/bot%s/sendMessage" % tok, data=data,
                                     headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                body = json.loads(resp.read().decode())
            out = dict(sent=bool(body.get("ok")), reason=None if body.get("ok") else str(body)[:200])
        except Exception as e:  # noqa: BLE001
            out = dict(sent=False, reason=type(e).__name__ + ": " + str(e)[:160])
    out["text"] = text
    save(TG_JSON, out)
    print(json.dumps({k: v for k, v in out.items() if k != "text"}, ensure_ascii=False))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True,
                    choices=["boundary", "quotes", "panel", "protocol", "train", "loss", "stage12",
                             "shadow", "forward", "report", "telegram", "all"])
    ap.add_argument("--force", action="store_true")
    args = ap.parse_args()
    OUT.mkdir(parents=True, exist_ok=True)
    if args.stage in ("boundary", "all"):
        if not BOUNDARY_FIRST.exists():
            save(BOUNDARY_FIRST, snapshot("start"))
        save(BOUNDARY_JSON, snapshot("final"))
        print(json.dumps(boundary_compare(), ensure_ascii=False))
    if args.stage in ("quotes", "all"):
        stage_quotes()
    if args.stage in ("panel", "all"):
        stage_panel(force=args.force)
    if args.stage in ("protocol", "all"):
        stage_protocol(force=args.force)
    if args.stage in ("train", "all"):
        stage_train(force=args.force)
    if args.stage in ("loss", "all"):
        stage_loss()
    if args.stage in ("stage12", "all"):
        stage_stage12()
    if args.stage in ("shadow", "all"):
        stage_shadow()
    if args.stage in ("forward", "all"):
        stage_forward()
    if args.stage in ("report", "all"):
        stage_report()
    if args.stage in ("telegram", "all"):
        stage_telegram()


if __name__ == "__main__":
    main()

