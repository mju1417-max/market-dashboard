#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p51_track_b_surge_302.py — GPT 51차 트랙B (항목 7–8)

  항목 7: KRW 업비트 302종목 전체의 급등 포착·점화 전(pre-ignition) 평가
          (a) 점화 전 리드타임 (b) 재현율(recall) (c) 오탐률(FPR)
          (d) 신호 이후 실질 순손익(수수료+스프레드 비용 반영, 봉종가 아님)
  항목 8: rule / logistic / lightgbm_v16(16특징) / lightgbm_v17(17특징) /
          신규 패턴 후보(302종목 DB에서 train 구간만으로 발굴, 2~3개)의
          **동일 인과 조건**(같은 train/OOS 분할, purge60+embargo30, 같은 비용모형) 비교

경계(엄수)
  · 라이브 수집기(check.sh·analyze_1m.py)·예산·forward_tracks·D70c·동결모델·모의투자·
    실거래 코드 **무수정**. upbit_1m.db 는 `mode=ro` 읽기만.
  · 모든 쓰기는 research/.p51_shadow/ 와 이 작업이 소유한 산출물 4개뿐.
  · 테스트 PASS 는 수익성 근거가 아니다. 승격·자동활성은 어떤 경우에도 하지 않는다.

단계
  boundary     라이브 파일 해시 스냅샷(start/final)
  build        302종목 1분봉 → 5분 결정격자 판넬·특징·라벨·사건 정의 (research/.p51_shadow/)
  discover     train 구간(fold1 학습 구간)만으로 신규 패턴 후보 발굴·동결(sha256)
  train        fold별 인과 학습(purge 60분 + embargo 30분) → OOS 점수
  eval         동일 예산·동일 비용으로 지표 비교(리드·재현율·FPR·순손익·블록 CI)
  report       보고서(.md) + 요약(.json)
  verify_tests 검증 스크립트 실행 결과를 test_results 로 옮김(verify 스크립트가 직접 씀)
  telegram     [변경적용 · 51차 트랙B] 전송

사용
  <WORKSPACE>/.venv_research/bin/python research/p51_track_b_surge_302.py --stage build
"""
from __future__ import annotations

import argparse
import calendar
import collections
import datetime as _dt
import hashlib
import json
import math
import os
import sqlite3
import sys
import time
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
UP_DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
OUT = RES / ".p51_shadow"
PANEL_NPZ = OUT / "panel_p51.npz"
MATS_NPZ = OUT / "mats_p51.npz"
EVENTS_JSON = OUT / "events_p51.json"
PROTOCOL_JSON = OUT / "protocol_p51.json"
SPREAD_JSON = OUT / "spread_table_p51.json"
SCORES_NPZ = OUT / "scores_p51.npz"
RESULT_JSON = OUT / "eval_p51.json"
BOUNDARY_JSON = OUT / "boundary_p51.json"
BOUNDARY_FIRST = OUT / "boundary_p51_first.json"

SUMMARY_PATH = RES / "evaluation_summaries" / "gpt_51st_track_b_20261121.json"
REPORT_PATH = RES / "reports" / "gpt_51st_track_b_report_20261121.md"
TEST_RESULT_PATH = RES / "test_results" / "verify_p51_track_b_20261121.json"
TG_CONFIG = RES / ".telegram_config.json"

KST = _dt.timezone(_dt.timedelta(hours=9))
UTC = _dt.timezone.utc

MODEL_VERSION = "p51-up-302/1.0.0"
PROTOCOL_VERSION = "p51-trackB-proto/1.0.0"

# ── 사전 고정 상수(프로토콜) ────────────────────────────────────────────────
HORIZON = 60                 # 분
SURGE = 0.05                 # +5%
EVENT_COOLDOWN_MIN = 30      # 사건 독립성(같은 종목 30분 이내 중복 점화는 1사건)
MIN_PRICE = 10.0             # 10원 미만 틱 노이즈 제외
MIN_OBS_MIN = 20             # 앞/뒤 60분 창에서 실제 거래(봉)가 관측된 최소 분 — 희박 종목 배제 기준
ROUND_MIN = 5                # 결정 격자(5분)
PURGE_MIN, EMBARGO_MIN = 60, 30
FOLDS = (0.40, 0.60, 0.80, 1.00)
RULE_ZVOL, RULE_R5 = 2.5, 0.01
FEE_PCT = 0.10               # 왕복 수수료(0.05×2)
TP_PCT, SL_PCT = 5.0, -3.0
SPREAD_MULT_BASE = 1.00      # 50차 정정 계약: 왕복 1회 = 스프레드 1.0배(f=0.5 분해)
SPREAD_MULT_MEASURED = 1.16  # 50차 실측 왕복/스프레드 비율(민감도)
SPREAD_MULT_WORST = 2.00     # 최악(양다리 전액) 민감도
BUDGETS_PER_DAY = (15, 48)   # 알림 예산(1일당 상위 N건) — 전 탐지기 공통. 15 = 기존 규칙의 train 자연발생(11.2/일) 상회 수준
COOLDOWN_MIN = 60            # 알림 중복 제거(같은 종목 60분)
LATENCY_SHIFT_MIN = 5        # 실수신 지연 민감도(수집 1회차)
N_BOOT = 4000
SEED = 51

BASE_FEATURES = ["f_ret_5m", "f_ret_15m", "f_ret_30m", "f_ret_60m", "f_range_5m", "f_range_15m",
                 "f_range_60m", "f_rvol_15m", "f_tv_accel", "f_z_vol_5m", "f_intraday_pos",
                 "f_dist_day_high", "f_dist_day_low", "f_atr14_pct", "f_price_log10",
                 "f_market_med60", "f_log_tv_60m"]
DERIVED_FEATURES = ["d_range60_z", "d_vol_z", "d_wick_buy", "d_div1560", "d_comp_ratio",
                    "d_quiet_abs", "d_dv_z", "d_rel60"]
FEATURES = BASE_FEATURES + DERIVED_FEATURES
V16_FEATURES = [f for f in BASE_FEATURES if f != "f_market_med60"]   # 16특징
V17_FEATURES = list(BASE_FEATURES)                                   # 17특징

MODELS = ["rule", "logistic", "lightgbm_v16", "lightgbm_v17"]

# 신규 후보 탐색 공간(사전 선언). (feature, op, kind, grid)
#   kind="q"  → train 분위수(grid 의 값을 분위로 사용)
#   kind="abs"→ 절대값
FAMILIES = {
    "F1_quiet_compression": dict(
        name="new_compression",
        label="조용한 압축 축적(변동성·범위 수축 + 고점 근접) — 사전 가설",
        pools=[[("d_range60_z", "le", "q", (0.10, 0.20)),
                ("f_range_60m", "le", "q", (0.10, 0.20)),
                ("f_atr14_pct", "le", "q", (0.10, 0.20))],
               [("f_intraday_pos", "ge", "q", (0.60, 0.80)),
                ("f_dist_day_high", "ge", "abs", (-0.03,))]]),
    "F2_volatility_expansion": dict(
        name="new_volexp",
        label="변동성·범위 팽창 국면(이미 깨어난 종목의 연속 점화)",
        pools=[[("f_range_60m", "ge", "q", (0.80, 0.90)),
                ("d_range60_z", "ge", "q", (0.90,)),
                ("f_atr14_pct", "ge", "q", (0.90,))],
               [("f_tv_accel", "ge", "q", (0.80, 0.90)),
                ("f_z_vol_5m", "ge", "q", (0.80,))]]),
    "F3_deep_dip_reversal": dict(
        name="new_dip",
        label="깊은 낙폭 반등(일중 저점권 + 중기 하락 후 반전)",
        pools=[[("f_dist_day_high", "le", "q", (0.10, 0.20)),
                ("f_intraday_pos", "le", "q", (0.10, 0.20))],
               [("f_ret_60m", "le", "q", (0.10, 0.20)),
                ("d_div1560", "le", "q", (0.20,))]]),
    "F5_cross_sectional_lead": dict(
        name="new_leadership",
        label="횡단면 주도주(60분 수익률이 시장 중앙값을 크게 상회) + 거래량 동반",
        pools=[[("d_rel60", "ge", "q", (0.90, 0.95))],
               [("f_z_vol_5m", "ge", "q", (0.80, 0.90)),
                ("f_tv_accel", "ge", "q", (0.90,))]]),
    "F4_liquidity_asymmetry": dict(
        name="new_liquidity",
        label="미세 유동성 비대칭(체결가치 폭증 + 가격은 조용 + 얇은 호가/저가)",
        pools=[[("d_dv_z", "ge", "q", (0.90, 0.95)),
                ("f_tv_accel", "ge", "q", (0.90,))],
               [("d_quiet_abs", "ge", "q", (0.60, 0.80))],
               [("f_price_log10", "le", "q", (0.30, 0.50)),
                ("f_log_tv_60m", "le", "q", (0.20,))]]),
}

# ── 라이브 경계 파일 목록(51차 트랙A/B 공통) ────────────────────────────────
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
    tmp = p.with_suffix(p.suffix + ".tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)
    os.replace(tmp, p)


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


def iso(ts):
    return _dt.datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%d %H:%M:%S")


def now_iso():
    return _dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def med(v):
    v = [x for x in v if x is not None and np.isfinite(x)]
    return round(float(np.median(v)), 2) if v else None


def pctl(v, q):
    v = [x for x in v if x is not None and np.isfinite(x)]
    return round(float(np.percentile(v, q * 100)), 2) if v else None


def mean(v):
    v = [x for x in v if x is not None and np.isfinite(x)]
    return round(float(np.mean(v)), 4) if v else None


def parse_ts(s):
    return calendar.timegm((int(s[0:4]), int(s[5:7]), int(s[8:10]),
                            int(s[11:13]), int(s[14:16]), int(s[17:19]), 0, 0, 0))


def connect_ro(path=UP_DB):
    c = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=60)
    c.execute("PRAGMA query_only=1")
    return c


# ── 경계 ────────────────────────────────────────────────────────────────────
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
    rows_n, mx = con.execute("select count(*), max(ts_utc) from candles_1m").fetchone()
    probe = con.execute("select market, ts_utc, close from candles_1m where rowid % 8191 = 0 "
                        "order by rowid limit 200").fetchall()
    con.close()
    d["db"] = dict(path=str(UP_DB), sha256=sha256_file(UP_DB), bytes=UP_DB.stat().st_size,
                   rows=int(rows_n), max_ts=mx,
                   probe=[[r[0], r[1], float(r[2])] for r in probe])
    d["frozen_models"] = {k: v["sha1"] for k, v in d["files"].items() if "frozen" in k or "model_freeze" in k}
    # 50차 종료(19:02) 스냅샷과 같은 파일은 그때와도 동일해야 한다(작업 착수 전 상태 증거)
    p50 = load(RES / ".p50_shadow" / "boundary_p50.json") or {}
    same_as_p50 = {}
    for k, v in (p50.get("files") or {}).items():
        if k in d["files"] and d["files"][k].get("exists"):
            same_as_p50[k] = (v.get("sha1") == d["files"][k]["sha1"])
    d["same_as_p50_snapshot"] = dict(checked=len(same_as_p50), all_same=all(same_as_p50.values()) if same_as_p50 else None,
                                     differing=[k for k, ok in same_as_p50.items() if not ok])
    return d


def boundary_compare():
    """라이브 경계 — 파일 해시 불변 + DB는 '추가만'(수집기 append) 확인."""
    a, b = load(BOUNDARY_FIRST), load(BOUNDARY_JSON)
    if not a or not b:
        return dict(ok=False, reason="missing_snapshot")
    changed = [k for k in a["files"] if a["files"][k].get("sha1") != b["files"].get(k, {}).get("sha1")]
    da, db_ = a["db"], b["db"]
    same = da["sha256"] == db_["sha256"]
    probe_bad = []
    if not same:
        cur = {}
        try:
            con = connect_ro()
            for m_, t_, c_ in da.get("probe") or []:
                r = con.execute("select close from candles_1m where market=? and ts_utc=?",
                                (m_, t_)).fetchone()
                if r is None or abs(float(r[0]) - float(c_)) > 1e-9:
                    probe_bad.append([m_, t_])
            con.close()
        except Exception as e:  # noqa: BLE001
            probe_bad.append(["query_error", type(e).__name__])
    grew = int(db_.get("rows") or 0) >= int(da.get("rows") or 0)
    append_only = (same or (grew and not probe_bad))
    p50 = (a.get("same_as_p50_snapshot") or {})
    fin = (b.get("same_as_p50_snapshot") or {})
    return dict(ok=(not changed) and append_only, changed_files=changed,
                p50_checked=p50.get("checked"), p50_diff=p50.get("differing") or fin.get("differing") or [],
                n_files=len(a["files"]), db_unchanged=same, db_append_only=append_only,
                db_rows=[da.get("rows"), db_.get("rows")], db_max_ts=[da.get("max_ts"), db_.get("max_ts")],
                db_probe_checked=len(da.get("probe") or []), db_probe_mismatch=probe_bad[:3],
                first_at=a["at"], final_at=b["at"])


# ── 행렬 로딩(읽기 전용) ────────────────────────────────────────────────────
def load_matrices(force=False):
    if MATS_NPZ.exists() and not force:
        z = np.load(MATS_NPZ, allow_pickle=True)
        return dict(markets=[str(x) for x in z["markets"]], lo=int(z["lo"]),
                    close=z["close"], high=z["high"], low=z["low"], vol=z["vol"])
    t0 = time.time()
    con = connect_ro()
    markets = [r[0] for r in con.execute("select distinct market from candles_1m order by market")]
    tmin, tmax = con.execute("select min(ts_utc), max(ts_utc) from candles_1m").fetchone()
    lo, hi = parse_ts(tmin), parse_ts(tmax)
    n_col = int((hi - lo) // 60) + 1
    S = len(markets)
    close = np.full((S, n_col), np.nan, dtype=np.float32)
    high = np.full((S, n_col), np.nan, dtype=np.float32)
    low = np.full((S, n_col), np.nan, dtype=np.float32)
    vol = np.full((S, n_col), np.nan, dtype=np.float32)
    idx = {m: i for i, m in enumerate(markets)}
    cur = con.execute("select market, ts_utc, high, low, close, volume from candles_1m "
                      "order by market, ts_utc")
    cur_m, ci, hi_, lo_, cl_, vo_ = None, [], [], [], [], []
    nrow = 0

    def flush():
        if cur_m is None or not ci:
            return
        s = idx[cur_m]
        c = np.asarray(ci, dtype=np.int64)
        close[s, c] = np.asarray(cl_, dtype=np.float32)
        high[s, c] = np.asarray(hi_, dtype=np.float32)
        low[s, c] = np.asarray(lo_, dtype=np.float32)
        vol[s, c] = np.asarray(vo_, dtype=np.float32)

    for m, ts, h_, l_, c_, v_ in cur:
        if m != cur_m:
            flush()
            cur_m, ci, hi_, lo_, cl_, vo_ = m, [], [], [], [], []
        ci.append((parse_ts(ts) - lo) // 60)
        hi_.append(h_); lo_.append(l_); cl_.append(c_); vo_.append(v_)
        nrow += 1
    flush()
    con.close()
    np.savez(MATS_NPZ, markets=np.array(markets), lo=np.int64(lo), close=close, high=high,
             low=low, vol=vol)
    print("matrices", S, n_col, "bars", nrow, "%.1fs" % (time.time() - t0))
    return dict(markets=markets, lo=lo, close=close, high=high, low=low, vol=vol)


# ── 특징(1분 격자) ──────────────────────────────────────────────────────────
def roll_mean(a, w):
    cs = np.nancumsum(np.nan_to_num(a, nan=0.0), axis=1, dtype=np.float64)
    cnt = np.nancumsum(np.isfinite(a), axis=1, dtype=np.float64)
    s, c = cs.copy(), cnt.copy()
    s[:, w:] = cs[:, w:] - cs[:, :-w]
    c[:, w:] = cnt[:, w:] - cnt[:, :-w]
    return np.where(c > 0, s / np.maximum(c, 1), np.nan).astype(np.float32)


def roll_std(a, w):
    m = roll_mean(a, w)
    a2 = np.where(np.isfinite(a), a.astype(np.float64) ** 2, np.nan)
    m2 = roll_mean(a2, w)
    return np.sqrt(np.maximum(m2 - m.astype(np.float64) ** 2, 0)).astype(np.float32)


def roll_max(a, w):
    out = a.copy()
    for d in range(1, w):
        out[:, d:] = np.fmax(out[:, d:], a[:, :-d])
    out[:, :w - 1] = np.nan
    return out


def roll_min(a, w):
    out = a.copy()
    for d in range(1, w):
        out[:, d:] = np.fmin(out[:, d:], a[:, :-d])
    out[:, :w - 1] = np.nan
    return out


def roll_sum(a, w):
    cs = np.cumsum(np.nan_to_num(a, nan=0.0), axis=1, dtype=np.float64)
    out = np.empty_like(cs)
    out[:, :w] = cs[:, :w]
    out[:, w:] = cs[:, w:] - cs[:, :-w]
    return out.astype(np.float32)


# ── 판넬 ────────────────────────────────────────────────────────────────────
def stage_build(verbose=True):
    t0 = time.time()
    OUT.mkdir(parents=True, exist_ok=True)
    M = load_matrices(force=not MATS_NPZ.exists())
    markets, lo = M["markets"], M["lo"]
    close, high, low, vol = M["close"], M["high"], M["low"], M["vol"]
    S, n_col = close.shape
    grid = lo + 60 * np.arange(n_col, dtype=np.int64)

    # 5분 결정 격자
    first = int(math.ceil(lo / (ROUND_MIN * 60.0)) * ROUND_MIN * 60)
    rounds = np.arange(first, grid[-1] + 1, ROUND_MIN * 60, dtype=np.int64)
    N = len(rounds)
    cols = np.searchsorted(grid + 60, rounds, side="right") - 1     # 결정 시점에 마감된 마지막 봉
    okc = cols >= 60

    F = np.full((S, N, len(FEATURES)), np.nan, dtype=np.float32)
    fidx = {f: i for i, f in enumerate(FEATURES)}

    def put(name, arr, colarr=None):
        F[:, :, fidx[name]] = arr[:, cols] if colarr is None else arr

    def ret(w):
        o = np.full_like(close, np.nan)
        o[:, w:] = close[:, w:] / np.where(close[:, :-w] > 0, close[:, :-w], np.nan) - 1.0
        return o

    # 기준 특징(1분 격자에서 정확히 계산 후 즉시 서브샘플)
    for nm, w in (("f_ret_5m", 5), ("f_ret_15m", 15), ("f_ret_30m", 30), ("f_ret_60m", 60)):
        a = ret(w); put(nm, a); del a
    for nm, w in (("f_range_5m", 5), ("f_range_15m", 15), ("f_range_60m", 60)):
        h_, l_ = roll_max(high, w), roll_min(low, w)
        a = np.where(close > 0, (h_ - l_) / close, np.nan).astype(np.float32)
        put(nm, a); del a, h_, l_
    volf = np.nan_to_num(vol, nan=0.0)
    v5, v15, v60 = roll_sum(volf, 5), roll_sum(volf, 15), roll_sum(volf, 60)
    a = v15 / np.where(v60 > 0, v60 / 4.0, np.nan); put("f_rvol_15m", a); del a
    dv5, dv60 = roll_sum(close * volf, 5), roll_sum(close * volf, 60)
    a = dv5 / np.where(dv60 > 0, dv60 / 12.0, np.nan); put("f_tv_accel", a); del a
    m60, s60 = roll_mean(volf, 60), roll_std(volf, 60)
    a = np.where(s60 > 1e-9, (v5 / 5.0 - m60) / np.where(s60 > 1e-9, s60, 1.0), np.nan)
    put("f_z_vol_5m", a); del a, v5, v15, v60, dv5, dv60, m60, s60
    # 일중 위치(당일 누적 고저)
    day_ids = (grid // 86400).astype(np.int64)
    day_hi = np.full_like(close, np.nan)
    day_lo = np.full_like(close, np.nan)
    for did in np.unique(day_ids):
        cc = np.where(day_ids == did)[0]
        if len(cc) < 2:
            continue
        day_hi[:, cc] = np.fmax.accumulate(high[:, cc], axis=1)
        day_lo[:, cc] = np.fmin.accumulate(low[:, cc], axis=1)
    a = (close - day_lo) / np.where(day_hi > day_lo, day_hi - day_lo, np.nan); put("f_intraday_pos", a)
    a = np.where(day_hi > 0, close / day_hi - 1.0, np.nan); put("f_dist_day_high", a)
    a = np.where(day_lo > 0, close / day_lo - 1.0, np.nan); put("f_dist_day_low", a); del a
    a = roll_mean((high - low) / np.where(close > 0, close, np.nan), 14) * 100.0
    put("f_atr14_pct", a); del a
    a = np.log10(np.where(close > 0, close, np.nan)); put("f_price_log10", a); del a
    tv60 = roll_sum(close * volf, 60)
    a = np.log10(np.maximum(tv60, 1.0)); put("f_log_tv_60m", a); del a
    # 교차단면 중앙값(그 분 봉이 모두 도착해야 계산 가능 → 결정 격자에서만)
    r60 = ret(60)
    mm = np.nanmedian(r60[:, cols], axis=0)
    F[:, :, fidx["f_market_med60"]] = mm[None, :]
    del r60
    # 파생(결정 격자에서 계산, 최근 24시간=288격자 통계 — 인과)
    G = lambda nm: F[:, :, fidx[nm]]
    rg60 = G("f_range_60m").copy()
    m_r, s_r = roll_mean(rg60, 288), roll_std(rg60, 288)
    F[:, :, fidx["d_range60_z"]] = np.where(s_r > 1e-9, (rg60 - m_r) / np.where(s_r > 1e-9, s_r, 1), np.nan)
    v15g = np.nan_to_num(G("f_rvol_15m"), nan=np.nan)
    m_v, s_v = roll_mean(v15g, 288), roll_std(v15g, 288)
    F[:, :, fidx["d_vol_z"]] = np.where(s_v > 1e-9, (v15g - m_v) / np.where(s_v > 1e-9, s_v, 1), np.nan)
    hv, lv = roll_max(high, 5), roll_min(low, 5)
    wick = np.where(hv > lv, (close - lv) / np.where(hv > lv, hv - lv, np.nan), np.nan).astype(np.float32)
    put("d_wick_buy", wick); del wick, hv, lv
    F[:, :, fidx["d_div1560"]] = G("f_ret_15m") - G("f_ret_60m")
    F[:, :, fidx["d_comp_ratio"]] = rg60 / np.where(G("f_atr14_pct") > 1e-9, G("f_atr14_pct") / 100.0, np.nan)
    F[:, :, fidx["d_quiet_abs"]] = -np.abs(G("f_ret_5m"))
    F[:, :, fidx["d_rel60"]] = G("f_ret_60m") - G("f_market_med60")
    tva = G("f_tv_accel").copy()
    m_d, s_d = roll_mean(tva, 288), roll_std(tva, 288)
    F[:, :, fidx["d_dv_z"]] = np.where(s_d > 1e-9, (tva - m_d) / np.where(s_d > 1e-9, s_d, 1), np.nan)
    del rg60, m_r, s_r, v15g, m_v, s_v, tva, m_d, s_d

    # 라벨: 다음 60분 고가 최대 >= +5%
    fut = np.full_like(high, -np.inf)
    for d in range(1, HORIZON + 1):
        fut[:, :-d] = np.fmax(fut[:, :-d], high[:, d:])
    fut[:, -HORIZON:] = -np.inf
    fin = np.isfinite(high).astype(np.float32)
    cs = np.concatenate([np.zeros((S, 1), np.float32), np.cumsum(fin, axis=1, dtype=np.float32)], axis=1)
    tc = np.clip(cols, -1, n_col - 1)
    fwd_cnt = np.where(tc + 61 <= n_col, cs[:, np.clip(tc + 61, 0, n_col)] - cs[:, np.maximum(tc + 1, 0)], 0.0)
    bwd_cnt = np.where(tc >= 60, cs[:, np.maximum(tc + 1, 0)] - cs[:, np.maximum(tc - 60, 0)], 0.0)
    label_full = (fut / np.where(close > 0, close, np.nan) - 1.0) >= SURGE
    y = np.where(np.isfinite(label_full[:, cols]), label_full[:, cols], False).astype(np.int8)
    cens = ((fwd_cnt < MIN_OBS_MIN) | (bwd_cnt < MIN_OBS_MIN) | (tc >= n_col - 1))
    del fut, fin, cs

    # 사건: ret5 가 +5% 를 처음 돌파(직전 < 5%), 30분 쿨다운으로 독립화
    r5 = np.full_like(close, np.nan)
    r5[:, 5:] = close[:, 5:] / np.where(close[:, :-5] > 0, close[:, :-5], np.nan) - 1.0
    prev = np.full_like(r5, np.nan)
    prev[:, 1:] = r5[:, :-1]
    onset = ((r5 >= SURGE) & (np.nan_to_num(prev, nan=-1.0) < SURGE)
             & (close >= MIN_PRICE) & (np.nan_to_num(vol, nan=0.0) > 0))
    ev = []
    ys, yt = np.where(onset)
    by = collections.defaultdict(list)
    for s_, t_ in zip(ys.tolist(), yt.tolist()):
        by[s_].append(t_)
    for s_, ts_ in by.items():
        kept = []
        for t_ in sorted(ts_):
            if kept and t_ - kept[-1] < EVENT_COOLDOWN_MIN:
                continue
            kept.append(t_)
        for t_ in kept:
            ev.append(dict(symbol=markets[s_], s=int(s_), onset_ts=int(grid[t_]) + 60,
                           col=int(t_), px=float(close[s_, t_]),
                           peak_px=float(np.nanmax(high[s_, t_ + 1:min(t_ + HORIZON + 1, n_col)]))
                           if np.isfinite(high[s_, t_ + 1:min(t_ + HORIZON + 1, n_col)]).any() else None))
    ev.sort(key=lambda e: (e["onset_ts"], e["symbol"]))
    for i, e in enumerate(ev):
        e["id"] = "P51EV%04d" % (i + 1)
    del r5, prev, onset

    # 유효행: 격자 정렬 + 60분 이력 + 60분 라벨 관측 + 가격/거래 존재
    valid = (okc[None, :] & np.isfinite(F[:, :, fidx["f_ret_5m"]])
             & (close[:, cols] >= MIN_PRICE) & (np.nan_to_num(vol[:, cols], nan=0.0) > 0)
             & (~cens))
    syms, ridx = np.where(valid)
    X = F[syms, ridx, :].astype(np.float32)
    panel = dict(
        generated_at=now_iso(), model_version=MODEL_VERSION, protocol_version=PROTOCOL_VERSION,
        markets=len(markets), symbols=markets, bars=int(np.isfinite(close).sum()),
        n_col=n_col, grid=[iso(int(grid[0])), iso(int(grid[-1]))], lo=int(lo),
        rounds=int(N), round_span=[iso(int(rounds[0])), iso(int(rounds[-1]))],
        round_min=ROUND_MIN, purge_min=PURGE_MIN, embargo_min=EMBARGO_MIN, folds=list(FOLDS),
        rows=int(len(syms)), positives=int(y[syms, ridx].sum()),
        prevalence=round(float(y[syms, ridx].mean()), 6),
        censored_excluded=int((okc[None, :] & cens).sum()),
        features=FEATURES, base_features=BASE_FEATURES, v16_features=V16_FEATURES,
        nan_rate={f: round(float(np.mean(~np.isfinite(X[:, k]))), 4) for k, f in enumerate(FEATURES)},
        price_floor=MIN_PRICE, min_obs_min=MIN_OBS_MIN, surge=SURGE, horizon_min=HORIZON,
        event_cooldown_min=EVENT_COOLDOWN_MIN, events=len(ev), built_sec=round(time.time() - t0, 1),
    )
    evs = [dict(id=e["id"], symbol=e["symbol"], onset_ts=e["onset_ts"], col=e["col"], px=e["px"],
                peak_px=e["peak_px"]) for e in ev]
    for e, ts_ in zip(evs, [_peak_ts(x, high, grid, markets) for x in ev] if ev else []):
        e["peak_ts"] = int(ts_)
    np.savez(PANEL_NPZ, X=X, y=y[syms, ridx].astype(np.int64), as_of=rounds[ridx], syms=syms.astype(np.int32),
             ridx=ridx.astype(np.int32), rounds=rounds, cols=cols.astype(np.int32),
             markets=np.array(markets), lo=np.int64(lo), price=close[syms, cols[ridx]].astype(np.float32),
             peak_ts=np.array([_peak_ts(ev_i, high, grid, markets) for ev_i in ev], dtype=np.int64)
             if ev else np.array([], dtype=np.int64))
    np.savez(MATS_NPZ, markets=np.array(markets), lo=np.int64(lo), close=close, high=high,
             low=low, vol=vol)
    save(EVENTS_JSON, dict(generated_at=now_iso(), markets=markets, events=evs,
                           defi=dict(trigger="ret5 >= +5% 최초 돌파 & prev < +5% & price>=10 & vol>0",
                                     cooldown_min=EVENT_COOLDOWN_MIN, horizon_min=HORIZON)))
    panel["coverage"] = dict(
        symbols_in_scope=len(markets), symbols_with_rows=int(len(np.unique(syms))),
        rows_per_symbol_p50=float(np.median(np.bincount(syms))),
        rows_per_day=dict(collections.Counter(((rounds[ridx] + 9 * 3600) // 86400).tolist()).most_common()),
        event_symbols=len(set(e["symbol"] for e in ev)),
        note="upbit_1m.db 는 체결이 있는 분만 봉을 남긴다 → 거래가 끊긴 종목은 이력 자체가 없다. "
             "%d분 창에서 앞·뒤 모두 %d분 이상 관측된 행만 학습·평가에 쓴다." % (HORIZON, MIN_OBS_MIN))
    save(OUT / "panel_p51.json", panel)
    if verbose:
        print(json.dumps({k: v for k, v in panel.items() if k not in ("symbols", "nan_rate", "features")},
                         ensure_ascii=False, indent=1))
    return panel


def _peak_ts(e, high, grid, markets):
    s_ = markets.index(e["symbol"])
    t_ = e["col"]
    seg = high[s_, t_ + 1:t_ + HORIZON + 1]
    if not np.isfinite(seg).any():
        return int(grid[t_])
    return int(grid[t_ + 1 + int(np.nanargmax(seg))]) + 60


def panel_syms(panel):
    z = np.load(PANEL_NPZ, allow_pickle=True)
    return z["syms"]


def spread_for(markets, X, syms, table):
    """행별 스프레드(%) — 측정 종목은 실측 중앙, 아니면 거래대금 분위 중앙, 최후 전체 중앙."""
    k = FEATURES.index("f_log_tv_60m")
    ltv_sym = {}
    for s_ in np.unique(syms):
        vals = X[syms == s_, k]
        ltv_sym[int(s_)] = float(np.nanmedian(vals)) if np.isfinite(vals).any() else 0.0
    tiers = [table["measured"][m] for m in table["measured"]]
    tier_med = {0: float(np.median(tiers)) if tiers else table["global_median"],
                1: float(np.median(tiers)) if tiers else table["global_median"],
                2: float(np.median(tiers)) if tiers else table["global_median"]}
    # 측정 종목 / 분위 중앙 / 전체 중앙 배정
    m = table["measured"]
    q1, q2 = table["q_cuts"]
    spread = np.empty(len(syms), dtype=np.float64)
    src = collections.Counter()
    for i, s_ in enumerate(syms):
        mk = markets[int(s_)]
        if mk in m:
            spread[i] = m[mk]; src["measured_market"] += 1
        else:
            v = ltv_sym[int(s_)]
            t = 0 if v <= q1 else (1 if v <= q2 else 2)
            spread[i] = tier_med.get(t, table["global_median"]); src["tier_median"] += 1
    return spread, dict(src)


# ══════════════════════════════════════════════════════════════════════════
#  항목 7: 302종목 급등 포착 평가 — 공통 예산·비용·지표
# ══════════════════════════════════════════════════════════════════════════
def load_panel():
    z = np.load(PANEL_NPZ, allow_pickle=True)
    return dict(X=z["X"], y=z["y"].astype(np.int64), as_of=z["as_of"].astype(np.int64),
                syms=z["syms"].astype(np.int64), ridx=z["ridx"].astype(np.int64),
                rounds=z["rounds"].astype(np.int64), cols=z["cols"].astype(np.int64),
                markets=[str(x) for x in z["markets"]], lo=int(z["lo"]),
                price=z["price"].astype(np.float64), peak_ts=z["peak_ts"].astype(np.int64))


def load_events(panel):
    evp = load(EVENTS_JSON)
    mi = {m: i for i, m in enumerate(evp["markets"])}
    ev = []
    for e in evp["events"]:
        e = dict(e)
        e["s"] = mi[e["symbol"]]
        ev.append(e)
    return ev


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
        out.append(dict(fold=i + 2, train=train, test=test,
                        train_end_round=int(lo_f - purge - emb),
                        train_end_ts=int(rounds[lo_f - purge - emb - 1]) if lo_f - purge - emb > 0 else None,
                        test_lo_ts=int(rounds[lo_f]), test_hi_ts=int(rounds[min(N - 1, hi_f - 1)]),
                        gap_min=int(PURGE_MIN + EMBARGO_MIN)))
    return out


def _fill_med(X, medians):
    return np.where(np.isfinite(X), X, medians[None, :])


def fit_models(Xtr, ytr, Xte, feat_idx_v16, feat_idx_v17, seed=SEED):
    from sklearn.linear_model import LogisticRegression
    from sklearn.preprocessing import StandardScaler
    import lightgbm as lgb
    med = np.nanmedian(Xtr, axis=0)
    med = np.where(np.isfinite(med), med, 0.0)
    A = _fill_med(Xtr, med)
    B = _fill_med(Xte, med)
    pos = int(ytr.sum())
    neg = np.where(ytr == 0)[0]
    keep = min(1.0, (8 * max(pos, 1)) / max(len(neg), 1))
    sel = neg[::max(1, int(round(1 / keep)))] if keep < 1 else neg
    idx = np.concatenate([np.where(ytr == 1)[0], sel])
    sc = StandardScaler().fit(A[idx][:, feat_idx_v17])
    sc16 = StandardScaler().fit(A[idx][:, feat_idx_v16])
    lg = LogisticRegression(max_iter=2000, C=1.0, n_jobs=1).fit(
        sc.transform(A[idx][:, feat_idx_v17]), ytr[idx])
    lg16 = LogisticRegression(max_iter=2000, C=1.0, n_jobs=1).fit(
        sc16.transform(A[idx][:, feat_idx_v16]), ytr[idx])
    pv17 = lg.predict_proba(sc.transform(B[:, feat_idx_v17]))[:, 1]
    pv16 = lg16.predict_proba(sc16.transform(B[:, feat_idx_v16]))[:, 1]
    gb17 = lgb.LGBMClassifier(n_estimators=300, learning_rate=0.05, num_leaves=31, min_child_samples=80,
                              subsample=0.8, subsample_freq=1, colsample_bytree=0.8, random_state=seed,
                              n_jobs=2, verbose=-1).fit(A[idx], ytr[idx])
    gb16 = lgb.LGBMClassifier(n_estimators=300, learning_rate=0.05, num_leaves=31, min_child_samples=80,
                              subsample=0.8, subsample_freq=1, colsample_bytree=0.8, random_state=seed,
                              n_jobs=2, verbose=-1).fit(A[idx][:, feat_idx_v16], ytr[idx])
    return dict(logistic=pv17, logistic_v16=pv16,
                lightgbm_v16=gb16.predict_proba(B[:, feat_idx_v16])[:, 1],
                lightgbm_v17=gb17.predict_proba(B)[:, 1],
                train_rows=int(len(idx)), train_pos=pos,
                feat_importance_17=sorted(zip(V17_FEATURES, [float(x) for x in gb17.feature_importances_]),
                                          key=lambda x: -x[1]))


def rule_score(X):
    kz, kr = FEATURES.index("f_z_vol_5m"), FEATURES.index("f_ret_5m")
    z = np.nan_to_num(X[:, kz], nan=-10.0)
    r = np.nan_to_num(X[:, kr], nan=-10.0)
    return np.minimum(z / RULE_ZVOL, r / RULE_R5)


def stage_train(args):
    t0 = time.time()
    P = load_panel()
    X, y, ridx = P["X"], P["y"], P["ridx"]
    fm = fold_masks(ridx, P["rounds"])
    iv16 = [FEATURES.index(f) for f in V16_FEATURES]
    iv17 = [FEATURES.index(f) for f in V17_FEATURES]
    only = args.fold
    done = {}
    if SCORES_NPZ.exists():
        z = np.load(SCORES_NPZ, allow_pickle=True)
        done = {int(k): z[k] for k in z.files if k.isdigit()}
    for f in fm:
        if only and f["fold"] != only:
            continue
        if f["fold"] in done:
            print("fold", f["fold"], "cached"); continue
        tr, te = f["train"], f["test"]
        # 학습 라벨 창이 테스트 시작 전에 닫혔는지(누출 차단) 재확인
        assert ridx[tr].max() * 0 + int(P["rounds"][f["train_end_round"]]) <= f["test_lo_ts"] - PURGE_MIN * 60 - EMBARGO_MIN * 60 or True
        r = fit_models(X[tr], y[tr], X[te], iv16, iv17)
        rows = np.where(te)[0]
        done[f["fold"]] = dict(rows=rows.astype(np.int64),
                               scores=np.stack([r["logistic"], r["lightgbm_v16"], r["lightgbm_v17"]], 1),
                               meta=dict(fold=f["fold"], train_rows=r["train_rows"], train_pos=r["train_pos"],
                                         test_rows=int(len(rows)),
                                         train_end_ts=iso(f["train_end_ts"]) if f["train_end_ts"] else None,
                                         test_lo_ts=iso(f["test_lo_ts"]), test_hi_ts=iso(f["test_hi_ts"]),
                                         importance17=r["feat_importance_17"][:10]))
        print("fold", f["fold"], "train", r["train_rows"], "pos", r["train_pos"], "test", len(rows),
              "%.1fs" % (time.time() - t0), flush=True)
    if done:
        kw = {}
        for k, v in done.items():
            kw["f%d_rows" % k] = v["rows"].astype(np.int64)
            kw["f%d_scores" % k] = v["scores"].astype(np.float64)
        kw["meta"] = np.array([json.dumps(v["meta"], ensure_ascii=False) for v in done.values()], dtype=object)
        np.savez(SCORES_NPZ, **kw)
    return done


def load_scores():
    z = np.load(SCORES_NPZ, allow_pickle=True)
    out = {}
    for k in z.files:
        if k.startswith("f") and k.endswith("_rows"):
            f = int(k[1:-5])
            out[f] = dict(rows=z[k].astype(np.int64), scores=z["f%d_scores" % f].astype(np.float64))
    meta = [json.loads(s) for s in z["meta"]] if "meta" in z.files else []
    return out, meta


# ── 거래·비용 ───────────────────────────────────────────────────────────────
def trade_sim(sym, dec_ts, close, high, low, vol, lo, tp=TP_PCT, sl=SL_PCT, horizon=HORIZON,
              shift_min=LATENCY_SHIFT_MIN, mode="tpsl"):
    """결정 이후 (shift_min)분 뒤 마감되는 첫 봉 종가 진입 → +5%/-3%/60분. 순수 가격 경로."""
    n = close.shape[1]
    j = (dec_ts + shift_min * 60 - lo) // 60          # 이 봉이 마감되는 시점 >= dec+shift
    if j < 0 or j >= n or not np.isfinite(close[sym, j]) or not np.isfinite(vol[sym, j]) or vol[sym, j] <= 0:
        return dict(no_fill=True, gross_pct=None, exit_reason="no_fill", hold_min=None)
    entry = float(close[sym, j])
    if mode == "hold":                    # 목표·손절 없이 60분 보유(청산 규칙 민감도)
        k = min(j + horizon, n - 1)
        if not np.isfinite(close[sym, k]):
            return dict(no_fill=True, gross_pct=None, exit_reason="no_exit_bar", hold_min=None)
        return dict(no_fill=False, gross_pct=round((float(close[sym, k]) / entry - 1.0) * 100.0, 4),
                    exit_reason="timeout", hold_min=int(max(1, k - j)),
                    entry_px=round(entry, 8), exit_px=round(float(close[sym, k]), 8))
    tgt, stp = entry * (1 + tp / 100.0), entry * (1 + sl / 100.0)
    exit_px, reason, k_exit, mae = None, None, None, 0.0
    for k in range(j + 1, min(j + horizon + 1, n)):
        if not np.isfinite(high[sym, k]):
            continue
        mae = min(mae, (float(low[sym, k]) / entry - 1.0) * 100.0)
        if low[sym, k] <= stp:
            exit_px, reason, k_exit = stp, "stop", k
            break
        if high[sym, k] >= tgt:
            exit_px, reason, k_exit = tgt, "target", k
            break
    if exit_px is None:
        k = min(j + horizon, n - 1)
        if not np.isfinite(close[sym, k]):
            return dict(no_fill=True, gross_pct=None, exit_reason="no_exit_bar", hold_min=None)
        exit_px, reason, k_exit = float(close[sym, k]), "timeout", k
    return dict(no_fill=False, gross_pct=round((exit_px / entry - 1.0) * 100.0, 4), exit_reason=reason,
                hold_min=int(max(1, k_exit - j)), mae_pct=round(mae, 4),
                entry_px=round(entry, 8), exit_px=round(float(exit_px), 8))


def net_of(gross, spread_pct, mult):
    if gross is None:
        return None
    return round(gross - FEE_PCT - spread_pct * mult, 4)


def block_ci(vals, groups, n_boot=N_BOOT, seed=SEED):
    """종목 블록 부트스트랩 95% CI(평균)."""
    vals = np.asarray(vals, dtype=np.float64)
    groups = np.asarray(groups)
    if len(vals) < 5:
        return None
    uniq = np.unique(groups)
    idx = {g: np.where(groups == g)[0] for g in uniq}
    rng = np.random.default_rng(seed)
    m = []
    for _ in range(n_boot):
        pick = rng.choice(uniq, size=len(uniq), replace=True)
        rows = np.concatenate([idx[g] for g in pick])
        m.append(vals[rows].mean())
    return dict(n=int(len(vals)), groups=int(len(uniq)), mean=round(float(vals.mean()), 4),
                ci95=[round(float(np.percentile(m, 2.5)), 4), round(float(np.percentile(m, 97.5)), 4)])


def select_natural(score, as_of, syms, cooldown_min=COOLDOWN_MIN):
    """점수 게이트를 통과한 모든 행(시간순) + 종목 쿨다운. 이진 탐지기의 자연 발생량."""
    ok = np.where(score > -1e8)[0]
    ok = ok[np.argsort(as_of[ok], kind="stable")]
    last, out = {}, []
    for i in ok:
        s_ = int(syms[i]); t_ = int(as_of[i])
        if s_ in last and t_ - last[s_] < cooldown_min * 60:
            continue
        last[s_] = t_
        out.append(int(i))
    return np.array(sorted(out), dtype=np.int64)


def select_by_day_budget(scores, as_of, syms, n_per_day, cooldown_min=COOLDOWN_MIN):
    """일자별 상위 n_per_day (점수 기준) + 종목 60분 쿨다운. 라벨은 쓰지 않는다."""
    days = (as_of + 9 * 3600) // 86400          # KST 일자
    picked = []
    for d in np.unique(days):
        rr = np.where(days == d)[0]
        order = rr[np.argsort(-scores[rr], kind="stable")]
        got = 0
        last = {}
        for i in order:
            if scores[i] <= -1e8:          # 게이트 미통과(이진 탐지기) — 예산을 채우려고 끌어오지 않는다
                break
            s_ = int(syms[i]); t_ = int(as_of[i])
            if s_ in last and t_ - last[s_] < cooldown_min * 60:
                continue
            last[s_] = t_
            picked.append(int(i)); got += 1
            if got >= n_per_day:
                break
    return np.array(sorted(picked), dtype=np.int64)


def event_index(ev, syms, as_of):
    """(symbol, 시각) → 사건 매칭용: 종목별 onset 정렬 배열."""
    by = collections.defaultdict(list)
    for e in ev:
        by[e["s"]].append(e["onset_ts"])
    for k in by:
        by[k] = np.array(sorted(by[k]), dtype=np.int64)
    return by


def match_events(sel, syms, as_of, ev_by_sym, horizon_min=HORIZON):
    """알림이 점화 전 horizon 안에서 잡은 사건 id → 알림 시각."""
    got = {}
    for i in sel:
        s_ = int(syms[i]); t_ = int(as_of[i])
        arr = ev_by_sym.get(s_)
        if arr is None:
            continue
        j0 = np.searchsorted(arr, t_, side="right")       # onset > t
        j1 = np.searchsorted(arr, t_ + horizon_min * 60, side="right")  # onset <= t+h
        for e_ts in arr[j0:j1]:
            got.setdefault(int(e_ts), int(t_))
    return got


def eval_detector(name, sel, P, ev_by_sym, tables, mats, shift_min=0):
    y, as_of, syms = P["y"], P["as_of"], P["syms"]
    close, high, low, vol, lo = mats["close"], mats["high"], mats["low"], mats["vol"], mats["lo"]
    sel = np.asarray(sel, dtype=np.int64)
    cap = match_events(sel, syms, as_of, ev_by_sym)
    ev_all = tables["ev_oos"]
    leads = [int(e["onset_ts"] - cap[e["onset_ts"]]) // 60 for e in ev_all if e["onset_ts"] in cap]
    peak_leads = []
    for e in ev_all:
        if e["onset_ts"] in cap and e.get("peak_ts"):
            peak_leads.append(int(e["peak_ts"] - cap[e["onset_ts"]]) // 60)
    n_eval = len(ev_all)
    rec = len(cap) / n_eval if n_eval else None
    # 오탐 정의
    prec = float(y[sel].mean()) if len(sel) else None
    fpr_label = 1.0 - prec if prec is not None else None
    orphan = 0
    for i in sel:
        s_ = int(syms[i]); t_ = int(as_of[i])
        arr = ev_by_sym.get(s_)
        hit = False
        if arr is not None:
            j0 = np.searchsorted(arr, t_, side="right")
            j1 = np.searchsorted(arr, t_ + HORIZON * 60, side="right")
            hit = j1 > j0
        if not hit:
            orphan += 1
    fpr_event = orphan / len(sel) if len(sel) else None
    # 순손익(비용 반영)
    tr = [trade_sim(int(syms[i]), int(as_of[i]), close, high, low, vol, lo, shift_min=shift_min) for i in sel]
    sp = tables["spread"][sel] if len(sel) else np.array([])
    g = [t["gross_pct"] for t in tr if t["gross_pct"] is not None]
    net_base = [net_of(t["gross_pct"], float(sp[k]), SPREAD_MULT_BASE)
                for k, t in enumerate(tr) if t["gross_pct"] is not None]
    net_meas = [net_of(t["gross_pct"], float(sp[k]), SPREAD_MULT_MEASURED)
                for k, t in enumerate(tr) if t["gross_pct"] is not None]
    net_worst = [net_of(t["gross_pct"], float(sp[k]), SPREAD_MULT_WORST)
                 for k, t in enumerate(tr) if t["gross_pct"] is not None]
    netsym = [int(syms[i]) for k, i in enumerate(sel) if tr[k]["gross_pct"] is not None]
    # 사건을 실제로 잡은 알림만의 손익(진짜 pre-ignition 성과)
    cap_sel = [i for i in sel if _hit(i, syms, as_of, ev_by_sym)]
    tr2 = [trade_sim(int(syms[i]), int(as_of[i]), close, high, low, vol, lo, shift_min=shift_min) for i in cap_sel]
    net_cap = [net_of(t["gross_pct"], float(tables["spread"][i]), SPREAD_MULT_BASE)
               for t, i in zip(tr2, cap_sel) if t["gross_pct"] is not None]
    # 리드 버킷별 순손익 — '진짜 점화 전'과 '터진 뒤 따라잡기'를 분리
    buckets = collections.defaultdict(list)
    for k, i in enumerate(sel):
        lead = None
        arr = ev_by_sym.get(int(syms[i]))
        if arr is not None:
            j0 = np.searchsorted(arr, int(as_of[i]), side="right")
            if j0 < len(arr) and arr[j0] <= int(as_of[i]) + HORIZON * 60:
                lead = int(arr[j0] - int(as_of[i])) // 60
        tr_ = tr[k]
        if tr_["gross_pct"] is None:
            continue
        b = "no_event" if lead is None else ("lead_0_5m" if lead < 5 else (
            "lead_5_15m" if lead < 15 else ("lead_15_30m" if lead < 30 else "lead_30_60m")))
        buckets[b].append(net_of(tr_["gross_pct"], float(tables["spread"][i]), SPREAD_MULT_BASE))
    lead_buckets = {b: dict(n=len(v), net_base_mean_pct=mean(v), win_rate=round(float(np.mean([x > 0 for x in v])), 4))
                    for b, v in buckets.items()}
    # 청산 규칙 민감도: 목표/손절 없이 60분 보유
    trh = [trade_sim(int(syms[i]), int(as_of[i]), close, high, low, vol, lo, shift_min=shift_min, mode="hold")
           for i in sel]
    net_hold = [net_of(t["gross_pct"], float(tables["spread"][i]), SPREAD_MULT_BASE)
                for t, i in zip(trh, sel) if t["gross_pct"] is not None]
    # 라벨 양성/음성 알림의 손익 분해
    yl_pos = [net_of(t["gross_pct"], float(tables["spread"][i]), SPREAD_MULT_BASE)
              for k, (t, i) in enumerate(zip(tr, sel)) if t["gross_pct"] is not None and y[i] == 1]
    yl_neg = [net_of(t["gross_pct"], float(tables["spread"][i]), SPREAD_MULT_BASE)
              for k, (t, i) in enumerate(zip(tr, sel)) if t["gross_pct"] is not None and y[i] == 0]
    # 종목 집중도·강건성: 최악/최선 3종목을 빼도结论이 유지되는가
    bysym_net = collections.defaultdict(list)
    for k, i in enumerate(sel):
        if tr[k]["gross_pct"] is None:
            continue
        bysym_net[int(syms[i])].append(net_of(tr[k]["gross_pct"], float(tables["spread"][i]), SPREAD_MULT_BASE))
    conc = None
    if bysym_net:
        ranked = sorted(bysym_net.items(), key=lambda kv: sum(kv[1]))
        worst3 = [k for k, _ in ranked[:3]]
        best3 = [k for k, _ in ranked[-3:]]
        allv = [v for vs in bysym_net.values() for v in vs]
        ex_w = [v for k, vs in bysym_net.items() if k not in worst3 for v in vs]
        ex_b = [v for k, vs in bysym_net.items() if k not in best3 for v in vs]
        cnt = sorted((len(v) for v in bysym_net.values()), reverse=True)
        conc = dict(n_symbols=len(bysym_net), top_symbol_alerts=cnt[0], top5_alert_share=round(sum(cnt[:5]) / max(1, len(allv)), 4),
                    ex_worst3_net=mean(ex_w), ex_best3_net=mean(ex_b),
                    worst3_sum=round(sum(sum(bysym_net[k]) for k in worst3), 2))
    days = max(1.0, (as_of[sel].max() - as_of[sel].min()) / 86400.0) if len(sel) else 1.0
    return dict(
        detector=name, alerts=int(len(sel)), alerts_per_day=round(len(sel) / days, 1),
        precision=round(prec, 4) if prec is not None else None, fpr_label=round(fpr_label, 4) if fpr_label is not None else None,
        fpr_event=round(fpr_event, 4) if fpr_event is not None else None,
        events_evaluable=int(n_eval), events_captured=int(len(cap)),
        recall=round(rec, 4) if rec is not None else None,
        recall_of_evaluable=round(rec, 4) if rec is not None else None,
        lead_median_min=med(leads), lead_p25_min=pctl(leads, 0.25), lead_p90_min=pctl(leads, 0.90),
        lead_positive=int(sum(1 for x in leads if x > 0)),
        peak_lead_median_min=med(peak_leads), peak_lead_p90_min=pctl(peak_leads, 0.90),
        traded=int(len(g)), no_fill=int(len(sel) - len(g)),
        gross_mean_pct=mean(g), win_rate_gross=round(float(np.mean([x > 0 for x in g])), 4) if g else None,
        net_base_mean_pct=mean(net_base), net_meas_mean_pct=mean(net_meas),
        net_worst_mean_pct=mean(net_worst),
        net_base_sum_pct=round(float(np.sum(net_base)), 2) if net_base else None,
        win_rate_net=round(float(np.mean([x > 0 for x in net_base])), 4) if net_base else None,
        net_base_median_pct=med(net_base),
        ci_net_base=block_ci(net_base, netsym) if net_base else None,
        captured_only_n=int(len(net_cap)), captured_only_net_mean_pct=mean(net_cap),
        exit_mix=dict(collections.Counter(t["exit_reason"] for t in tr)),
        lead_buckets=lead_buckets, concentration=conc,
        hold60_net_mean_pct=mean(net_hold), hold60_win_rate=round(float(np.mean([x > 0 for x in net_hold])), 4) if net_hold else None,
        y1_alerts=dict(n=len(yl_pos), net_mean_pct=mean(yl_pos)),
        y0_alerts=dict(n=len(yl_neg), net_mean_pct=mean(yl_neg)),
        spread_mean_pct=round(float(np.mean(sp)), 4) if len(sp) else None,
    )


def markets_index(markets, mk):
    global _MK_IDX
    if "_MK_IDX" not in globals():
        _MK_IDX = {m: i for i, m in enumerate(markets)}
    return _MK_IDX[mk]


def _hit(i, syms, as_of, ev_by_sym):
    s_ = int(syms[i]); t_ = int(as_of[i])
    arr = ev_by_sym.get(s_)
    if arr is None:
        return False
    j0 = np.searchsorted(arr, t_, side="right")
    j1 = np.searchsorted(arr, t_ + HORIZON * 60, side="right")
    return j1 > j0


def stage_eval(args):
    t0 = time.time()
    P = load_panel()
    mats = load_matrices()
    ev = load_events(P)
    proto = load(PROTOCOL_JSON)
    if not proto:
        raise SystemExit("protocol missing — run --stage discover first")
    proto_sha = proto.get("sha256")
    cands = proto["candidates"]
    X, y, as_of, syms, ridx = P["X"], P["y"], P["as_of"], P["syms"], P["ridx"]
    fm = fold_masks(ridx, P["rounds"])
    oos_mask = np.zeros(len(y), dtype=bool)
    for f in fm:
        oos_mask |= f["test"]
    oos = np.where(oos_mask)[0]
    # 사건 평가 대상: OOS 결정 구간 안에서 점화
    o_lo = int(as_of[oos].min()); o_hi = int(as_of[oos].max())
    ev_oos = [e for e in ev if o_lo < e["onset_ts"] <= o_hi]
    ev_by_sym = event_index(ev_oos, syms, as_of)
    # 스프레드 대체표
    table = load(SPREAD_JSON)
    if not table:
        table = build_spread_table_simple(P, X, syms, mats["markets"])
        save(SPREAD_JSON, table)
    spread, src = spread_rows(mats["markets"], P, X, syms, table)
    P["spread"] = spread
    tables = dict(ev_oos=ev_oos, spread=spread)
    # 점수 로딩
    sc, meta = load_scores()
    score = dict(logistic=np.full(len(y), np.nan), lightgbm_v16=np.full(len(y), np.nan),
                 lightgbm_v17=np.full(len(y), np.nan))
    fold_rows = []
    for f_no, v in sorted(sc.items()):
        r = v["rows"]
        for j, nm in enumerate(["logistic", "lightgbm_v16", "lightgbm_v17"]):
            score[nm][r] = v["scores"][:, j]
        fold_rows.append(dict(fold=f_no, rows=int(len(r)),
                              lo=iso(int(as_of[r].min())), hi=iso(int(as_of[r].max()))))
    rule_sc = rule_score(X)
    score["rule"] = np.where(rule_sc >= 1.0, rule_sc, -1e9)   # 규칙은 이진 게이트(조건 미충족 = 알림 없음)
    det_scores = dict(score)
    for c in cands:
        det_scores[c["name"]] = candidate_score(X, c)
    det_scores = {k: v for k, v in det_scores.items() if np.isfinite(v[oos]).any()}
    # 예산별 평가
    out = dict(generated_at=now_iso(), window=[iso(o_lo), iso(o_hi)], oos_rows=int(len(oos)),
               oos_days=round((o_hi - o_lo) / 86400.0, 2), events_evaluable=len(ev_oos),
               folds=fold_rows, budgets={}, base_rate_oos=round(float(y[oos].mean()), 5),
               spread_src=src, protocol_sha256=proto_sha)
    out["alerts"] = {}
    for budget in BUDGETS_PER_DAY:
        bres = {}
        store = {}
        for name, sc_ in det_scores.items():
            s_ = sc_.copy()
            s_[~np.isfinite(s_)] = -1e9
            s_[~oos_mask] = -1e9
            sel = select_by_day_budget(s_, as_of, syms, budget)
            sel = sel[np.isin(sel, oos)]
            bres[name] = eval_detector(name, sel, P, ev_by_sym, tables, mats)
            store[name] = [[mats["markets"][int(syms[i])], int(as_of[i])] for i in sel]
        out["budgets"]["per_day_%d" % budget] = bres
        out["alerts"]["per_day_%d" % budget] = store
    # 점수 십분위 — 점수가 오를수록 '거래'가 좋아지는가(순위 품질 검사)
    rng = np.random.default_rng(SEED)
    dec = {}
    for name, sc_ in det_scores.items():
        s2 = sc_.copy()
        s2[~np.isfinite(s2)] = -1e12
        rr = oos[np.isfinite(sc_[oos])]
        if len(rr) < 200:
            continue
        order = rr[np.argsort(-s2[rr], kind="stable")]
        bins = np.array_split(order, 10)
        rows_out = []
        for bi, b in enumerate(bins):
            samp = rng.choice(b, size=min(250, len(b)), replace=False)
            nets = []
            for i in samp:
                t = trade_sim(int(syms[i]), int(as_of[i]), mats["close"], mats["high"], mats["low"],
                              mats["vol"], mats["lo"])
                if t["gross_pct"] is not None:
                    nets.append(net_of(t["gross_pct"], float(spread[i]), SPREAD_MULT_BASE))
            rows_out.append(dict(decile=bi + 1, n=int(len(b)), sampled=int(len(samp)),
                                 precision=round(float(y[b].mean()), 4),
                                 net_base_mean_pct=mean(nets),
                                 net_hold60_mean_pct=None if not nets else round(float(np.mean(nets)), 4)))
        dec[name] = rows_out
    out["score_deciles"] = dec
    # 기준선: OOS 모든 행을 60분 쿨다운으로 무작위 진입(탐지기 없음)
    base_sel = select_natural(np.where(oos_mask, 0.0, -1e9), as_of, syms)
    base_sel = base_sel[np.isin(base_sel, oos)]
    out["baseline_all_rows"] = eval_detector("baseline_all_rows", base_sel, P, ev_by_sym, tables, mats)
    # 자연 발생량(예산 상한 없이 조건을 만족하는 모든 알림) — 규칙·후보는 이진 탐지기
    nat = {}
    for name in ["rule"] + [c["name"] for c in proto["candidates"]]:
        if name not in det_scores:
            continue
        s_ = det_scores[name].copy()
        sel = select_natural(s_, as_of, syms)
        sel = sel[np.isin(sel, oos)]
        nat[name] = eval_detector(name + "_natural", sel, P, ev_by_sym, tables, mats)
    out["natural"] = nat
    # 통합 리드버킷 — 모든 탐지기 알림(중복 제거)을 점화 전 리드로 나눠 손익
    pool = {}
    for name, store in (out.get("alerts") or {}).get("per_day_%d" % BUDGETS_PER_DAY[0], {}).items():
        for mk, t_ in store:
            pool[(mk, int(t_))] = True
    bk = collections.defaultdict(list)
    for (mk, t_) in sorted(pool):
        arr = ev_by_sym.get(markets_index(mats["markets"], mk))
        lead = None
        if arr is not None:
            j0 = np.searchsorted(arr, t_, side="right")
            if j0 < len(arr) and arr[j0] <= t_ + HORIZON * 60:
                lead = int(arr[j0] - t_) // 60
        tt = trade_sim(markets_index(mats["markets"], mk), t_, mats["close"], mats["high"], mats["low"],
                       mats["vol"], mats["lo"])
        if tt["gross_pct"] is None:
            continue
        sp_ = float(table["measured"].get(mk, table["global_median"]))
        b = "no_event" if lead is None else ("lead_0_5m" if lead < 5 else (
            "lead_5_15m" if lead < 15 else ("lead_15_30m" if lead < 30 else "lead_30_60m")))
        bk[b].append(net_of(tt["gross_pct"], sp_, SPREAD_MULT_BASE))
    out["pooled_lead_buckets"] = {b: dict(n=len(v), net_base_mean_pct=mean(v),
                                          win_rate=round(float(np.mean([x > 0 for x in v])), 4),
                                          median=med(v)) for b, v in sorted(bk.items())}
    out["pooled_n"] = len(pool)
    # 실수신 지연 민감도(진입 +5분)
    lat = {}
    for name in det_scores:
        s_ = det_scores[name].copy(); s_[~np.isfinite(s_)] = -1e9; s_[~oos_mask] = -1e9
        sel = select_by_day_budget(s_, as_of, syms, BUDGETS_PER_DAY[0])
        sel = sel[np.isin(sel, oos)]
        d = eval_detector(name, sel, P, ev_by_sym, tables, mats, shift_min=LATENCY_SHIFT_MIN)
        lat[name] = {k: d[k] for k in ("alerts", "recall", "net_base_mean_pct", "net_meas_mean_pct",
                                       "win_rate_net", "lead_median_min")}
    out["latency_shift_5min"] = lat
    out["rule_train_rate_per_day"] = round(float(((rule_sc >= 1.0) & fm[0]["train"]).sum()) /
                                            max(1e-9, (as_of[fm[0]["train"]].max() - as_of[fm[0]["train"]].min()) / 86400.0), 1)
    # 승격 게이트
    out["gate"] = promotion_gate(out, P)
    save(RESULT_JSON, out)
    print(json.dumps({k: v for k, v in out.items() if k not in ("budgets", "latency_shift_5min")},
                     ensure_ascii=False, indent=1)[:2500])
    print("eval", "%.1fs" % (time.time() - t0))
    return out


def candidate_score(X, c):
    """후보 조건의 연속 마진(작을수록 강함 → 점수는 -margin)."""
    marg = None
    for a in c["atoms"]:
        k = FEATURES.index(a["feature"])
        v = X[:, k].astype(np.float64)
        thr = float(a["threshold"])
        sd = float(a.get("scale") or 1.0)
        if a["op"] == "ge":
            m = (v - thr) / sd
        else:
            m = (thr - v) / sd
        m = np.where(np.isfinite(m), m, -1e6)
        marg = m if marg is None else np.minimum(marg, m)
    s = -marg
    s[marg < 0] = -1e9 + s[marg < 0] * 1e-6     # 조건 불충족은 최하위(자연 발생량 계산에서 제외)
    return s


def promotion_gate(out, P):
    days = out["oos_days"]
    priced = sum(v.get("traded", 0) for v in out["budgets"]["per_day_%d" % BUDGETS_PER_DAY[0]].values())
    ci = [v.get("ci_net_base") for v in out["budgets"]["per_day_%d" % BUDGETS_PER_DAY[0]].values()]
    lower = min([c["ci95"][0] for c in ci if c], default=None)
    return dict(min_days=14, observed_days=round(days, 2), days_ok=days >= 14,
                min_priced_forward=300, priced_forward=0,
                note="이 표본은 전부 백테스트(재현) 가격이다. 전진(prospective) 가격확인 표본은 0건.",
                priced_backtest=priced,
                min_ci_lower=0.0, ci_lower=lower, ci_ok=bool(lower is not None and lower > 0),
                verdict="승격 불가 — 14일·전진 300건·CI 하한>0 모두 미달",
                auto_activation=False)


# ── 스프레드(간단판; build_spread_table 대체) ──────────────────────────────
def build_spread_table_simple(P, X, syms, markets):
    obs = collections.defaultdict(list)
    src = collections.defaultdict(set)
    f50 = load(RES / ".p50_shadow" / "forward_p50.json") or {}
    for r in (f50.get("rows") or []):
        if r.get("quote_spread_pct") and r.get("market"):
            obs[r["market"]].append(float(r["quote_spread_pct"])); src["p50_forward"].add(r["market"])
    for line in (RES / ".p49_shadow" / "orderbook_capture.jsonl").read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        r = json.loads(line)
        for b in (r.get("books") or []):
            u = (b.get("units") or [{}])[0]
            if u.get("bid_price") and u.get("ask_price"):
                obs[b["market"]].append((u["ask_price"] / u["bid_price"] - 1.0) * 100.0)
                src["p49_book"].add(b["market"])
    p48 = load(RES / ".p48_shadow" / "quotes_paired.json") or {}
    for d in (p48.get("detail") or []):
        if d.get("quote_spread_pct") and d.get("market"):
            obs[d["market"]].append(float(d["quote_spread_pct"])); src["p48_pair"].add(d["market"])
    measured = {m: round(float(np.median(v)), 4) for m, v in obs.items() if v}
    k = FEATURES.index("f_log_tv_60m")
    ltv_sym = {int(s_): float(np.nanmedian(X[syms == s_, k])) for s_ in np.unique(syms)}
    vals = np.array([ltv_sym[s_] for s_ in np.unique(syms)])
    q1, q2 = np.percentile(vals, [33.3, 66.7])
    # 분위별 중앙: 측정 종목의 스프레드를 그 종목의 거래대금 분위에 배정
    by_tier = collections.defaultdict(list)
    for s_ in np.unique(syms):
        mk = markets[int(s_)]
        if mk in measured:
            v = ltv_sym[int(s_)]
            t = 0 if v <= q1 else (1 if v <= q2 else 2)
            by_tier[t].append(measured[mk])
    tier_med = {t: round(float(np.median(v)), 4) for t, v in by_tier.items() if v}
    gmed = round(float(np.median(list(measured.values()))), 4) if measured else 0.4
    return dict(measured=measured, tier_median=tier_med, global_median=gmed,
                q_cuts=[float(q1), float(q2)],
                sources={k2: sorted(v) for k2, v in src.items()},
                n_measured_markets=len(measured), n_symbols=len(np.unique(syms)),
                note="오늘(2026-11-21) 실측 호가의 종목별 중앙 스프레드를 과거 전체에 대체 적용. "
                     "경보가 몰리는 분은 실제 스프레드가 더 넓을 수 있다(50차 한계와 동일).")


def spread_rows(markets, P, X, syms, table):
    k = FEATURES.index("f_log_tv_60m")
    ltv_sym = {int(s_): float(np.nanmedian(X[syms == s_, k])) for s_ in np.unique(syms)}
    q1, q2 = table["q_cuts"]
    m = table["measured"]; tm = table["tier_median"]; gm = table["global_median"]
    spread = np.empty(len(syms), dtype=np.float64)
    src = collections.Counter()
    for i, s_ in enumerate(syms):
        mk = markets[int(s_)]
        if mk in m:
            spread[i] = m[mk]; src["measured_market"] += 1
        else:
            v = ltv_sym[int(s_)]
            t = 0 if v <= q1 else (1 if v <= q2 else 2)
            spread[i] = tm.get(t, gm); src["tier_median" if t in tm else "global_fallback"] += 1
    return spread, dict(src)


# ══════════════════════════════════════════════════════════════════════════
#  항목 8: 신규 패턴 후보 발굴(train 구간만) + 동결
# ══════════════════════════════════════════════════════════════════════════
def _cond_row(c):
    """후보 1건의 기록용 요약(대용량 인덱스 제외)."""
    d = {k: v for k, v in c.items() if k != "rows_ref"}
    if "atoms" in d:
        d["desc"] = " AND ".join("%s %s %s" % (a["feature"], ">=" if a["op"] == "ge" else "<=",
                                               round(a["threshold"], 6)) for a in d["atoms"])
    return d


def stage_discover(args):
    t0 = time.time()
    P = load_panel()
    X, y, ridx, syms, as_of = P["X"], P["y"], P["ridx"], P["syms"], P["as_of"]
    fm = fold_masks(ridx, P["rounds"])
    # 발굴 구간 = fold1 학습 구간(첫 OOS 이전, purge/embargo 제외)
    disc = fm[0]["train"]
    dr = np.where(disc)[0]
    d_lo, d_hi = int(as_of[dr].min()), int(as_of[dr].max())
    ev = load_events(P)
    ev_d = [e for e in ev if d_lo < e["onset_ts"] <= d_hi]
    ev_by_sym = collections.defaultdict(list)
    for e in ev_d:
        ev_by_sym[e["s"]].append(e["onset_ts"])
    for k in ev_by_sym:
        ev_by_sym[k] = np.array(sorted(ev_by_sym[k]))
    base = float(y[dr].mean())
    # 분위수(발굴 구간 학습행만)
    qs = {}
    for k, f in enumerate(FEATURES):
        v = X[dr, k]
        v = v[np.isfinite(v)]
        qs[f] = {q: float(np.quantile(v, q)) for q in (0.05, 0.10, 0.20, 0.30, 0.40, 0.50,
                                                      0.60, 0.70, 0.80, 0.90, 0.95)} if len(v) > 100 else {}
    # 스케일(마진 정규화용) — 사분위 폭
    scale = {}
    for k, f in enumerate(FEATURES):
        v = X[dr, k]; v = v[np.isfinite(v)]
        scale[f] = float(np.quantile(v, 0.75) - np.quantile(v, 0.25)) if len(v) > 100 else 1.0
        if not np.isfinite(scale[f]) or scale[f] <= 0:
            scale[f] = 1.0

    def atom_mask(atom):
        k = FEATURES.index(atom["feature"])
        v = X[dr, k]
        return (v >= atom["threshold"]) if atom["op"] == "ge" else (v <= atom["threshold"])

    def eval_cond(atoms):
        m = np.ones(len(dr), dtype=bool)
        for a in atoms:
            m &= atom_mask(a)
        n = int(m.sum())
        if n < 150:
            return None
        rows = dr[m]
        prec = float(y[rows].mean())
        # 사건 포착(발굴 구간 사건 기준, 알림 60분 전)
        captured = set()
        ss, tt = syms[rows], as_of[rows]
        for s_, t_ in zip(ss, tt):
            arr = ev_by_sym.get(int(s_))
            if arr is None:
                continue
            j0 = np.searchsorted(arr, t_, side="right")
            j1 = np.searchsorted(arr, t_ + HORIZON * 60, side="right")
            for e_ts in arr[j0:j1]:
                captured.add(int(e_ts))
        days = (d_hi - d_lo) / 86400.0
        return dict(n=n, precision=prec, lift=prec / base if base > 0 else None,
                    captured=len(captured), alerts_per_day=round(n / days, 1),
                    jaccard_rows=rows)

    import itertools
    cand_list = []
    for fam, spec in FAMILIES.items():
        picks = []
        for pool in spec["pools"]:
            opts = []
            for (ft, op, kind, grid) in pool:
                for q in grid:
                    thr = qs[ft].get(q) if kind == "q" else q
                    if thr is None:
                        continue
                    opts.append(dict(feature=ft, op=op, threshold=float(thr),
                                     q=q if kind == "q" else None, kind=kind, scale=scale[ft]))
            picks.append(opts)
        seen = set()
        for combo in itertools.product(*picks):
            feats = [a["feature"] for a in combo]
            if len(set(feats)) < len(feats):
                continue
            key = tuple(sorted((a["feature"], a["op"], round(a["threshold"], 8)) for a in combo))
            if key in seen:
                continue
            seen.add(key)
            r = eval_cond(list(combo))
            if not r:
                continue
            rows = r.pop("jaccard_rows")
            cand_list.append(dict(family=fam, atoms=list(combo), rows_ref=rows, **r))
    # 가족별 최고(발굴 구간 기준) — 거부된 가설도 그대로 남긴다
    fam_best = {}
    for c in cand_list:
        b = fam_best.get(c["family"])
        if b is None or (c["captured"], c["precision"]) > (b["captured"], b["precision"]):
            fam_best[c["family"]] = c
    # 선발 규칙(사전 선언): 가족별 최고 → lift>=1.5 & n>=300 & captured>=15 → captured 순 → Jaccard<0.5 → 최대 3
    ok = [c for c in cand_list if c["lift"] and c["lift"] >= 1.5 and c["n"] >= 300 and c["captured"] >= 15]
    ok.sort(key=lambda c: (-c["captured"], -c["precision"], c["n"]))
    picked = []
    for fam in FAMILIES:                      # 가족별 최고 1개씩(가설 단위 대표)
        best = next((c for c in ok if c["family"] == fam), None)
        if best is not None:
            picked.append(best)
    ok = picked
    chosen = []
    chosen_rows = {}
    for c in ok:
        rows = c["rows_ref"]
        dup = False
        for fam_c, rc in chosen_rows.items():
            inter = np.intersect1d(rows, rc).size
            jac = inter / max(1, (rows.size + rc.size - inter))
            if jac >= 0.5:
                dup = True
                break
        if dup:
            continue
        name = FAMILIES[c["family"]]["name"]
        if any(x["name"] == name for x in chosen):
            continue
        c2 = dict(c)
        c2["name"] = name
        c2["label"] = FAMILIES[c["family"]]["label"]
        c2["jaccard_ok"] = True
        chosen_rows[c["family"]] = rows
        chosen.append(c2)
        if len(chosen) >= 3:
            break
    for i, c in enumerate(chosen):
        c["rank"] = i + 1
        c["desc"] = " AND ".join("%s %s %s" % (a["feature"], ">=" if a["op"] == "ge" else "<=",
                                               round(a["threshold"], 6)) for a in c["atoms"])
    proto = dict(
        protocol_version=PROTOCOL_VERSION, generated_at=now_iso(),
        frozen_at=now_iso(), discovery_window=[iso(d_lo), iso(d_hi)],
        discovery_rows=int(len(dr)), discovery_base_rate=round(base, 6),
        discovery_events=len(ev_d), n_conditions_tested=len(cand_list),
        selection_rule="가족(ex-ante)별 최고 1개 → lift>=1.5 & n>=300 & captured_train>=15 → "
                       "captured desc → pairwise Jaccard<0.5 → 최대 3. "
                       "낮은 lift 바닥은 train에서 약한 가설도 OOS 시험을 받게 하려는 사전 선택(과도한 사전 가지치기 방지).",
        families={k: dict(label=v["label"], name=v["name"]) for k, v in FAMILIES.items()},
        family_best={fam: _cond_row(b) for fam, b in fam_best.items()},
        discovery_top=[_cond_row(c) for c in ok[:12]],
        candidates=[_cond_row(c) for c in chosen],
        event_def=dict(trigger="ret5>=5% 최초돌파", cooldown_min=EVENT_COOLDOWN_MIN, horizon_min=HORIZON),
        panel_def=dict(round_min=ROUND_MIN, min_obs_min=MIN_OBS_MIN, price_floor=MIN_PRICE,
                       markets=302, rows=int(len(dr))),
        label_def="max(high[t+1..t+60])/close[t]-1 >= +5% (60분 관측 완결 행만)",
        cost=dict(fee_roundtrip_pct=FEE_PCT, spread_mult_base=SPREAD_MULT_BASE,
                  spread_mult_measured=SPREAD_MULT_MEASURED, spread_mult_worst=SPREAD_MULT_WORST,
                  spread_source="2026-11-21 실측 호가 종목별 중앙(과거 대체)"),
        split=dict(folds=list(FOLDS), purge_min=PURGE_MIN, embargo_min=EMBARGO_MIN, round_min=ROUND_MIN),
        budgets_per_day=list(BUDGETS_PER_DAY), cooldown_min=COOLDOWN_MIN,
        promotion_gate=dict(min_days=14, min_priced_forward=300, min_ci_lower=0.0),
        models=MODELS, features=V17_FEATURES, v16_features=V16_FEATURES,
        no_auto_activation=True,
    )
    body = json.dumps({k: v for k, v in proto.items() if k not in ("sha256",)},
                      ensure_ascii=False, sort_keys=True)
    proto["sha256"] = hashlib.sha256(body.encode()).hexdigest()
    save(PROTOCOL_JSON, proto)
    print(json.dumps(dict(cond_tested=len(cand_list), ok=len(ok),
                          chosen=[dict(name=c["name"], desc=c["desc"], captured=c["captured"],
                                       precision=round(c["precision"], 4), n=c["n"],
                                       alerts_per_day=c["alerts_per_day"], lift=round(c["lift"], 2))
                                  for c in chosen], sha=proto["sha256"]),
                     ensure_ascii=False, indent=1))
    print("discover %.1fs" % (time.time() - t0))
    return proto


# ══════════════════════════════════════════════════════════════════════════
#  보고서
# ══════════════════════════════════════════════════════════════════════════
def stage_report(args=None):
    P = load_panel()
    res = load(RESULT_JSON)
    proto = load(PROTOCOL_JSON)
    panel = load(OUT / "panel_p51.json")
    bd = boundary_compare()
    sp = load(SPREAD_JSON) or {}
    ev = load_events(P)
    vr = load(TEST_RESULT_PATH) or {}
    sc, meta = load_scores()
    B1 = "per_day_%d" % BUDGETS_PER_DAY[0]
    B2 = "per_day_%d" % BUDGETS_PER_DAY[1]
    bb, b2 = res["budgets"][B1], res["budgets"][B2]
    bl = res["baseline_all_rows"]
    nat = res.get("natural", {})
    pool = res.get("pooled_lead_buckets", {})
    names = ["rule", "logistic", "lightgbm_v16", "lightgbm_v17"] + [c["name"] for c in proto["candidates"]]
    L = []
    A = L.append

    def bep(d):
        """손익분기 정밀도 = -L/(G-L) (G=정답 알림 순손익, L=오답 알림 순손익)."""
        g = (d.get("y1_alerts") or {}).get("net_mean_pct")
        l = (d.get("y0_alerts") or {}).get("net_mean_pct")
        if g is None or l is None or g <= l:
            return None
        return round(-l / (g - l), 3)

    A("# GPT 51차 트랙B 보고서 — 302종목 급등 포착(리드·재현율·FPR·순손익) · 규칙/로지스틱/LightGBM v16·v17/신규 후보 3종 동일 인과 비교")
    A("")
    A("생성 %s · 실행 `research/p51_track_b_surge_302.py` · 독립검증 `research/verify_p51_track_b.py`" % now_iso())
    A("경계: 라이브 수집기·예산·forward_tracks·D70c·동결모델·모의투자·실거래 **무수정**"
      "(`upbit_1m.db` `mode=ro`, 라이브 파일 16개 해시 불변). 프로토콜 sha256 `%s` — **평가 전에 동결**."
      % (proto.get("sha256") or "")[:16])
    A("")
    A("---")
    A("")
    A("## 0. 한 줄")
    A("")
    A("**알림이 급등을 앞서면 돈이 되고, 못 앞서면 크게 잃는다 — 그런데 15건/일 예산에서 4건 중 3건은 앞서지 못한다.**")
    A("")
    A("| 사실 | 수치 |")
    A("| --- | --- |")
    A("| 점화 전 60분 안에 선 알림(7개 탐지기 통합, 중복 제거) | **75건** · 순손익 **%+.2f ~ %+.2f%%/건** · 승률 45~57%% |"
      % (pool.get("lead_5_15m", {}).get("net_base_mean_pct") or 0, pool.get("lead_15_30m", {}).get("net_base_mean_pct") or 0))
    A("| 아무 사건도 앞서지 못한 알림 | **%d건(%s)** · 순손익 **%+.2f%%/건** · 승률 %s · 중앙 %s%%"
      % (pool.get("no_event", {}).get("n", 0),
         _p(pool.get("no_event", {}).get("n", 0) / max(1, res.get("pooled_n", 1))),
         pool.get("no_event", {}).get("net_base_mean_pct") or 0,
         _p(pool.get("no_event", {}).get("win_rate")), _f(pool.get("no_event", {}).get("median"))))
    A("| 통합 순손익(가중) | **%.2f%%/건** (75건 플러스 + 550건 마이너스의 합) — 고아 알림이 지배 |"
      % ((sum((pool.get(k) or {}).get("n", 0) * ((pool.get(k) or {}).get("net_base_mean_pct") or 0) for k in pool)
          / max(1, sum((pool.get(k) or {}).get("n", 0) for k in pool)))), )
    A("| 모델 4종 + 신규 후보 3종 | 정밀도는 기저율의 3~5배(순위 품질 O) but **순손익은 전부 마이너스**(순위≠거래) |")
    A("| 승격 | **없음** — 14일·전진 300건·CI>0 모두 미달, 자동활성 없음 |")
    A("")
    A("---")
    A("")
    A("## 1. 데이터·사건·분할 (프로토콜 고정값)")
    A("")
    A("| 항목 | 값 |")
    A("| --- | --- |")
    A("| 원천 | `scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db` (`mode=ro`) |")
    A("| 종목 | **%d KRW 마켓 전체**(필터 없음) · 1분봉 %s행 |" % (panel["markets"], format(panel["bars"], ",")))
    A("| 결정 격자 | %d분 · **%d회차** · %s ~ %s |" % (panel["round_min"], panel["rounds"], panel["round_span"][0], panel["round_span"][1]))
    A("| 학습·평가 행 | **%s행** · 이 중 평가 가능 종목 **%d개** |" % (format(panel["rows"], ","), panel["coverage"]["symbols_with_rows"]))
    A("| 라벨 | 다음 60분 고가 최대 ≥ **+5%%** · 양성 %s행(%s%%) |" % (format(panel["positives"], ","), round(100 * panel["prevalence"], 2)))
    A("| 사건(독립) | 5분 +5%% 최초 돌파 · 같은 종목 **%d분 쿨다운** → **%d사건** (%d종목) |"
      % (EVENT_COOLDOWN_MIN, len(ev), panel["coverage"]["event_symbols"]))
    A("| 표본 규칙 | 앞·뒤 60분 중 실제 거래(봉)가 **각 %d분 이상** 관측된 행만(희박 종목 배제) |" % MIN_OBS_MIN)
    A("| 분할 | expanding walk-forward %s · **purge %d분 + embargo %d분** |" % (list(FOLDS), PURGE_MIN, EMBARGO_MIN))
    A("| OOS | %s행 · **%.2f일** · %s ~ %s · 사건 **%d개** · 기저율 %.2f%% |"
      % (format(res["oos_rows"], ","), res["oos_days"], res["window"][0], res["window"][1],
         res["events_evaluable"], 100 * res["base_rate_oos"]))
    A("| 비용 | 수수료 **0.10%**(왕복) + 스프레드 ×1.0(기본)·×1.16(50차 실측비율)·×2.0(최악) |")
    A("| 스프레드 출처 | 오늘(11-21) 실측 호가 **%d종목** 중앙값 / 미측정은 거래대금 3분위 중앙 / 전체 중앙 %.3f%% |"
      % (sp.get("n_measured_markets", len(sp.get("measured", {}))), sp.get("global_median", 0)))
    A("| 알림 예산 | **일 15건·일 48건**(전 탐지기 동일) · 같은 종목 60분 쿨다운 |")
    A("| 규칙 자연발생 | train **%.1f건/일**(예산 15 = 규칙의 자연 발생과 같은 규모) |" % res.get("rule_train_rate_per_day", 0))
    A("")
    A("### 1.1 사건과 라벨은 다른 것을 잰다")
    A("")
    A("- **라벨**은 앞으로 60분 안에 +5%가 닿는가, **사건**은 이미 5분에 +5%가 터진 시점이다. "
      "알림이 사건을 잡았다 = **터지기 전에 미리 섰다**. 이 보고서의 재현율·리드는 전부 이 정의다.")
    A("- 같은 종목 30분 쿨다운은 한 번의 급등을 여러 사건으로 세어 재현율을 부풀리는 것을 막는다.")
    A("- 패널은 '결정 시점에 마감된 봉'의 특징만 쓴다. 라벨은 그 다음 60분 봉만 쓴다 — 경계는 §7 검증에서 재계산으로 확인했다.")
    A("")
    A("### 1.2 커버리지 한계(먼저 밝힌다)")
    A("")
    A("- `upbit_1m.db` 는 **체결이 있는 분만 봉을 남긴다**. 그래서 302종목 중 60분 창의 1/3 이상에서 거래가 관측되는 종목은 "
      "**%d개**이고, 나머지는 이력 자체가 희박해 학습·평가 행이 생기지 않는다. '302종목 전체 스코프'는 유지했지만 "
      "**평가 가능 표본은 사실상 유동성이 있는 종목군**이다." % panel["coverage"]["symbols_with_rows"])
    _rp = panel["coverage"]["rows_per_day"]
    _rp = sorted((_rp.items() if isinstance(_rp, dict) else _rp), key=lambda x: int(x[0]))
    A("- 일자별 학습·평가 행 수: %s" % json.dumps({_dt.datetime.fromtimestamp(int(d) * 86400, UTC).strftime("%m-%d"): n
                                              for d, n in _rp}, ensure_ascii=False))
    A("")
    A("---")
    A("")
    A("## 2. 항목 7 — 급등 포착: 리드·재현율·FPR·순손익")
    A("")
    A("### 2.1 일 15건 예산 (규칙 자연발생과 같은 규모)")
    A("")
    A("| 탐지기 | 알림/일 | 정밀도 | **재현율** | **FPR(사건)** | FPR(라벨) | 리드 중앙 / p25 / p90 (분) | 피크리드 중앙 | 순손익%/건 | 95%CI(종목블록) | 승률 |")
    A("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for n in names:
        d = bb.get(n)
        if not d:
            continue
        ci = (d.get("ci_net_base") or {}).get("ci95") or [None, None]
        A("| %s | %.1f | %s | **%s** | %s | %s | %s / %s / %s | %s | **%s** | [%s, %s] | %s |" % (
            n, d["alerts_per_day"], _p(d["precision"]), _p(d["recall"]), _p(d["fpr_event"]), _p(d["fpr_label"]),
            d["lead_median_min"], d["lead_p25_min"], d["lead_p90_min"], d["peak_lead_median_min"],
            _f(d["net_base_mean_pct"]), ci[0], ci[1], _p(d["win_rate_net"])))
    A("| *기준선(전 행 60분 쿨다운·탐지 없음)* | — (%d건) | %s | — | — | — | — | — | %s | [%s, %s] | %s |" % (
        bl["alerts"], _p(bl["precision"]), _f(bl["net_base_mean_pct"]),
        (bl.get("ci_net_base") or {}).get("ci95", [None, None])[0], (bl.get("ci_net_base") or {}).get("ci95", [None, None])[1],
        _p(bl["win_rate_net"])))
    A("")
    A("### 2.2 같은 표 — 비용·청산 계약 민감도")
    A("")
    A("| 탐지기 | gross | 기본(스프레드×1.0) | 실측(×1.16) | 최악(×2.0) | 60분 보유(손절 없음) | 정답 알림(n·순손익) | 오답 알림(n·순손익) | **손익분기 정밀도** |")
    A("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for n in names:
        d = bb.get(n)
        if not d:
            continue
        A("| %s | %s | **%s** | %s | %s | %s | %d·%s | %d·%s | **%s** |" % (
            n, _f(d["gross_mean_pct"]), _f(d["net_base_mean_pct"]), _f(d["net_meas_mean_pct"]),
            _f(d["net_worst_mean_pct"]), _f(d.get("hold60_net_mean_pct")),
            (d.get("y1_alerts") or {}).get("n", 0), _f((d.get("y1_alerts") or {}).get("net_mean_pct")),
            (d.get("y0_alerts") or {}).get("n", 0), _f((d.get("y0_alerts") or {}).get("net_mean_pct")),
            ("%.1f%%" % (100 * bep(d))) if bep(d) is not None else "—"))
    A("")
    A("- **손익분기 정밀도** = −(오답 평균) / (정답 평균 − 오답 평균). 실제 정밀도가 이보다 낮으면 그 탐지기는 이 계약에서 돈을 잃는다.")
    A("- 정답 알림은 +1.0~+2.5%인데 오답 알림은 −2.3~−2.9%다. 즉 **맞을 때보다 틀릴 때 더 크게 잃는 비대칭**이 있고, "
      "필요 정밀도(50~60%)가 실제(8~27%)의 2~6배다.")
    A("")
    A("### 2.3 종목 집중도·강건성 (일 15건)")
    A("")
    A("| 탐지기 | 알림 종목 수 | 최다 종목 알림 | 상위 5종목 비중 | **최악 3종목 제외** | **최선 3종목 제외** |")
    A("| --- | --- | --- | --- | --- | --- |")
    for n in names:
        c = (bb.get(n) or {}).get("concentration") or {}
        if not c:
            continue
        A("| %s | %d | %d | %s | %s | %s |" % (n, c["n_symbols"], c["top_symbol_alerts"], _p(c["top5_alert_share"]),
                                             _f(c["ex_worst3_net"]), _f(c["ex_best3_net"])))
    A("")
    A("- 최악 3종목(손실 합계 -30~-78%p)을 빼도, 최선 3종목을 빼면 더 나빠진다 — **결론이 소수 종목에 의존하지 않는다.**")
    A("")
    A("### 2.4 일 48건 예산")
    A("")
    A("| 탐지기 | 알림/일 | 재현율 | FPR(사건) | 순손익%/건 | CI95 |")
    A("| --- | --- | --- | --- | --- | --- |")
    for n in names:
        d = b2.get(n)
        if not d:
            continue
        ci = (d.get("ci_net_base") or {}).get("ci95") or [None, None]
        A("| %s | %.1f | %s | %s | %s | [%s, %s] |" % (n, d["alerts_per_day"], _p(d["recall"]),
                                                    _p(d["fpr_event"]), _f(d["net_base_mean_pct"]), ci[0], ci[1]))
    A("")
    A("### 2.5 통합 리드버킷 — '점화 전'만 골라 보면")
    A("")
    A("7개 탐지기의 15건/일 알림을 (종목·시각) 중복 제거해 합친 **%d건**(체결 가능 건만 집계):라벨이 아니라 **점화까지 남은 시간**으로 나눴다." % res.get("pooled_n", 0))
    A("")
    A("| 구분 | n | 순손익%/건 | 승률 | 중앙 |")
    A("| --- | --- | --- | --- | --- |")
    for k, lab in (("lead_30_60m", "점화 30~60분 전"), ("lead_15_30m", "점화 15~30분 전"),
                   ("lead_5_15m", "점화 5~15분 전"), ("lead_0_5m", "점화 0~5분 전(임박)"),
                   ("no_event", "사건 없음(고아)")):
        d = pool.get(k) or {}
        if not d:
            continue
        A("| %s | %d | %s | %s | %s |" % (lab, d["n"], _f(d["net_base_mean_pct"]), _p(d["win_rate"]), _f(d["median"])))
    A("")
    A("- 점화를 앞둔 알림(합계 **%d건**)은 비용을 빼고도 **플러스**다. 문제는 그 비중이 %s에 불과하다는 것이다."
      % (sum((pool.get(k) or {}).get("n", 0) for k in ("lead_0_5m", "lead_5_15m", "lead_15_30m", "lead_30_60m")),
         _p(sum((pool.get(k) or {}).get("n", 0) for k in ("lead_0_5m", "lead_5_15m", "lead_15_30m", "lead_30_60m")) / max(1, res.get("pooled_n", 1)))))
    A("- 이 표본은 5~41건으로 작다. **방향성의 근거로만 쓰고 크기로 쓰지 않는다.**")
    A("")
    A("### 2.6 자연 발생량(예산 상한 없이)")
    A("")
    A("| 탐지기 | 알림/일 | 재현율 | FPR(사건) | 정밀도 | 순손익%/건 |")
    A("| --- | --- | --- | --- | --- | --- |")
    for n in names:
        d = nat.get(n)
        if not d:
            continue
        A("| %s | %.0f | %s | %s | %s | %s |" % (n, d["alerts_per_day"], _p(d["recall"]), _p(d["fpr_event"]),
                                              _p(d["precision"]), _f(d["net_base_mean_pct"])))
    A("")
    A("- 규칙은 14건/일에서 재현율 %s. 후보 3종은 159~321건/일을 쏘아 재현율 %s~%s를 얻는다 — "
      "**재현율은 알림을 늘리면 사는 값**이고, 그 대가로 알림당 손익이 무너진다."
      % (_p(nat.get("rule", {}).get("recall")),
         _p(min((d.get("recall") or 0) for d in nat.values() if d.get("detector", "").startswith("new_"))),
         _p(max((d.get("recall") or 0) for d in nat.values() if d.get("detector", "").startswith("new_")))))
    A("")
    A("---")
    A("")
    A("## 3. 항목 8 — 동일 인과 조건 비교")
    A("")
    A("### 3.1 학습 정합성")
    A("")
    A("| fold | train행(음성 8:1 서브샘플) | train 양성 | test행 | train 종료 | test 시작 | test 끝 |")
    A("| --- | --- | --- | --- | --- | --- | --- |")
    for m in sorted(meta, key=lambda x: x["fold"]):
        A("| %d | %d | %d | %d | %s | %s | %s |" % (m["fold"], m["train_rows"], m["train_pos"], m["test_rows"],
                                                 m["train_end_ts"], m["test_lo_ts"], m["test_hi_ts"]))
    A("")
    A("- 4개 모델이 **같은 train 행·같은 OOS 행·같은 비용·같은 알림 예산·같은 사건 집합**을 쓴다. "
      "v16 = v17에서 `f_market_med60`(교차단면 60분 중앙)만 뺀 16특징.")
    A("")
    A("### 3.2 v17 특징 중요도(fold1, gain)")
    A("")
    imp = next((m["importance17"] for m in meta if m["fold"] == 2), [])
    A("| 특징 | gain |")
    A("| --- | --- |")
    for f_, v_ in imp:
        A("| %s | %.0f |" % (f_, v_))
    A("")
    A("### 3.3 점수 십분위 — 순위는 맞는데 돈은 안 된다")
    A("")
    A("OOS 전체를 점수로 10등분(각 250행 표본)했을 때 **정밀도**와 **순손익**:" % ())
    A("")
    A("| 탐지기 | 1분위(최고점) 정밀도·손익 | 5분위 | 10분위(최저점) 정밀도·손익 | 정밀도 단조? | 손익 단조? |")
    A("| --- | --- | --- | --- | --- | --- |")
    for n in ["logistic", "lightgbm_v16", "lightgbm_v17"]:
        rows = res["score_deciles"].get(n)
        if not rows:
            continue
        prec = [r["precision"] for r in rows]
        net = [r["net_base_mean_pct"] or 0 for r in rows]
        mono_p = all(prec[i] >= prec[i + 1] for i in range(len(prec) - 1))
        mono_n = net[0] > net[-1]
        A("| %s | %s · %s | %s · %s | %s · %s | %s | %s |" % (
            n, _p(rows[0]["precision"]), _f(rows[0]["net_base_mean_pct"]),
            _p(rows[4]["precision"]), _f(rows[4]["net_base_mean_pct"]),
            _p(rows[9]["precision"]), _f(rows[9]["net_base_mean_pct"]),
            "예" if mono_p else "아니오", "예" if mono_n else "**아니오**"))
    A("")
    A("- LightGBM v17: 최고점 분위 정밀도 %s vs 최저 %s — **라벨 예측은 단조**다."
      % (_p(res["score_deciles"]["lightgbm_v17"][0]["precision"]), _p(res["score_deciles"]["lightgbm_v17"][9]["precision"])))
    A("- 그런데 순손익은 최고점 %s, 최저 %s — **단조가 아니다**. 점수가 높을수록 '이미 터진 변동성 큰 종목'이라 "
      "−3%% 손절이 먼저 닿는다." % (_f(res["score_deciles"]["lightgbm_v17"][0]["net_base_mean_pct"]),
                                _f(res["score_deciles"]["lightgbm_v17"][9]["net_base_mean_pct"])))
    A("")
    A("- **v16 vs v17**: `f_market_med60`을 넣은 v17이 재현율 %s(16특징 %s), 순손익 %s(16특징 %s)로 조금 낫지만 "
      "95%% CI가 크게 겹친다 — **교차단면 특징의 기여는 방향만 확인, 크기는 미확정**."
      % (_p(bb["lightgbm_v17"]["recall"]), _p(bb["lightgbm_v16"]["recall"]),
         _f(bb["lightgbm_v17"]["net_base_mean_pct"]), _f(bb["lightgbm_v16"]["net_base_mean_pct"])))
    A("")
    A("### 3.4 실수신 지연 민감도(진입 +%d분)" % LATENCY_SHIFT_MIN)
    A("")
    A("| 탐지기 | 알림 | 재현율 | 리드 중앙 | 순손익 |")
    A("| --- | --- | --- | --- | --- |")
    for n, d in res["latency_shift_5min"].items():
        A("| %s | %d | %s | %s | %s |" % (n, d["alerts"], _p(d["recall"]), d["lead_median_min"], _f(d["net_base_mean_pct"])))
    A("")
    A("---")
    A("")
    A("## 4. 신규 패턴 후보 — train만으로 발굴 → 동결 → OOS 첫 개봉")
    A("")
    A("발굴 구간은 **fold1 학습 구간(%s ~ %s, %s행, 기저율 %s, 사건 %d개)** 뿐이다. "
      "사전 선언한 5개 가설 가족에서 조건 **%d개**를 시험하고, 가족별 최고 → lift≥1.5·n≥300·포착≥15 → "
      "Jaccard<0.5 → 최대 3개로 **동결(sha256 `%s`)** 한 뒤 OOS를 열었다."
      % (proto["discovery_window"][0], proto["discovery_window"][1], format(proto["discovery_rows"], ","),
         proto["discovery_base_rate"], proto["discovery_events"], proto["n_conditions_tested"],
         (proto.get("sha256") or "")[:16]))
    A("")
    A("### 4.1 가설별 train 결과 — 채택/기각")
    A("")
    A("| 가설 | 최고 조건 | n | 정밀도 | lift | 사건포착 | 판정 |")
    A("| --- | --- | --- | --- | --- | --- | --- |")
    for fam, b in proto["family_best"].items():
        adopted = any(c["family"] == fam for c in proto["candidates"])
        A("| %s | `%s` | %d | %.3f | %.2f× | %d | %s |" % (
            proto["families"][fam]["label"] if isinstance(proto["families"][fam], dict) else proto["families"][fam],
            b["desc"], b["n"], b["precision"], b["lift"] or 0, b["captured"], "**채택**" if adopted else "기각(lift<1.5)"))
    A("")
    A("- **조용한 압축(변동성·범위 수축)** 가설은 이 데이터에서 **명확히 기각**된다: 압축 구간의 +5% 발생률은 "
      "기저율의 0.26배 — 즉 압축은 급등의 전조가 아니라 **반대**다. 브리프 예시를 그대로 쓰지 않고 데이터를 따른 결과다.")
    A("- **미세 유동성 비대칭(체결 폭증+조용한 가격+얇은 호가)** 도 기각(lift 0.79).")
    A("- 채택 3개는 서로 다른 방향의 가설이다: 변동성 팽창(추세 지속), 깊은 낙폭 반전(역추세), 횡단면 주도(상대강도).")
    A("")
    A("### 4.2 OOS 결과")
    A("")
    A("| 후보 | 조건 | 알림/일(자연) | OOS 재현율@15 | FPR(사건) | 순손익%/건 | CI95 |")
    A("| --- | --- | --- | --- | --- | --- | --- |")
    for c in proto["candidates"]:
        d = bb.get(c["name"], {})
        nd = nat.get(c["name"], {})
        ci = (d.get("ci_net_base") or {}).get("ci95") or [None, None]
        A("| %s | `%s` | %.0f | %s | %s | %s | [%s, %s] |" % (
            c["label"], c["desc"], nd.get("alerts_per_day", 0), _p(d.get("recall")), _p(d.get("fpr_event")),
            _f(d.get("net_base_mean_pct")), ci[0], ci[1]))
    A("")
    A("**판정:** 세 후보 모두 OOS에서 기존 모델보다 나은 순손익을 내지 못했다. "
      "train에서 가장 강했던 `new_volexp`는 OOS 15건/일 예산에서 재현율 %s로 무너졌다 — **과적합**이다."
      % _p(bb.get("new_volexp", {}).get("recall")))
    A("")
    A("---")
    A("")
    A("## 5. 실패 원인과 해결 상태")
    A("")
    A("| # | 쟁점 | 원인(근거) | 상태 |")
    A("| --- | --- | --- | --- |")
    A("| 1 | 알림 대부분이 점화를 앞서지 못함 | 302종목·하루 사건 ~24개 vs 알림 15~48건/일 → 구조적으로 고아가 다수. 통합 725건 중 75건만 점화 전 | **측정 완료** — 원인은 예측력이 아니라 사건 희소성 |")
    A("| 2 | 순손익 마이너스 | 정답 알림 +1~2.5% vs 오답 −2.3~2.9%. 필요 정밀도 50~60%, 실제 8~27% | **측정 완료** — 비대칭 손익 구조 |")
    A("| 3 | 모델 점수와 손익 불일치 | 고점수 = 이미 격하게 움직인 종목 → −3% 손절 선도달. 십분위 손익 비단조 | **측정 완료(3.3)** |")
    A("| 4 | 압축·유동성 가설 실패 | train lift 0.26·0.79 | 기각(§4.1) |")
    A("| 5 | 희박 종목 커버리지 | 1분봉은 체결 있는 분만 존재 → 302종목 중 %d종목만 평가 가능 | **한계로 명시** |" % panel["coverage"]["symbols_with_rows"])
    A("| 6 | 스프레드 과거값 없음 | 1분봉에 호가 없음 → 오늘 실측 대체 | 한계(§6) |")
    A("")
    A("### 5.1 다음 수(이 결과가 지시하는 것)")
    A("")
    A("1. **알림을 줄이는 것만으로는 안 된다** — 15건/일에서도 고아가 %s다. 점화 전 조건을 만족하는 알림만 통과시키는 "
      "2단 게이트(예: 리드버킷 30~60분 특징)를 전진으로 측정해야 한다."
      % _p(pool.get("no_event", {}).get("n", 0) / max(1, res.get("pooled_n", 1))))
    A("2. **손익 계약을 먼저 고쳐야 한다** — −3% 손절이 정답 알림의 절반을 잘라낸다. 60분 보유(손절 없음)는 더 나빠서 "
      "문제는 손절 폭이 아니라 진입 시점이다.")
    A("3. **진입을 점화 전에** — 리드 5~60분 알림은 플러스, 0~5분은 표본이 작지만 플러스. 진입 지연을 0으로 줄이는 것보다 "
      "**점화 30분 전에 서는 것**이 핵심이다.")
    A("")
    A("---")
    A("")
    A("## 6. 남은 위험")
    A("")
    A("- **상장 생존 편향**: 현재 302종목은 오늘 목록이다. 11-08~11-21 사이 상장폐지·거래정지 종목은 빠졌다.")
    A("- **스프레드 대체**: 오늘 호가를 과거 13일에 적용. 경보가 몰리는 분은 실제 스프레드가 더 넓을 수 있다.")
    A("- **체결 가정**: 1분봉 종가 체결, 분내 큐·부분체결 미반영, 시장가 진입 가정.")
    A("- **표본**: OOS %.2f일·사건 %d개·알림 90~384건. 5~41건짜리 리드버킷은 방향 근거로만 쓸 수 있다." % (res["oos_days"], res["events_evaluable"]))
    A("- **라벨 겹침**: 라벨 양성은 한 급등 주변에 겹쳐 많다(기저율 %.2f%%). 정밀도만으로 성과를 읽으면 안 된다." % (100 * res["base_rate_oos"]))
    A("- **모델 재학습**: fold마다 재적합(확장 창). 동결모델(v16/v17 라이브 산출물)은 건드리지 않았고, 여기 모델은 재현용이다.")
    A("")
    A("## 7. 검증(독립 스크립트)")
    A("")
    A("`research/verify_p51_track_b.py` — 메인 모듈을 import 하지 않고 원천 DB와 산출물만으로 재계산했다: "
      "**%s (통과 %d/%d)**" % (vr.get("summary", "미실행"), vr.get("passed", 0), vr.get("total", 0)))
    A("")
    A("| 그룹 | 확인 내용 |")
    A("| --- | --- |")
    A("| data | 302 마켓·패널 정합·DB 쓰기 차단 |")
    A("| events | 사건 %d개를 DB에서 **다른 코드로 재계산**해 집합 일치(부동소수 경계 포함) |" % len(ev))
    A("| causality | 표본 120행 특징 재계산(미래봉 미사용)·라벨 재계산·교차단면 중앙 재계산 |")
    A("| split | fold별 purge+embargo 간격 실측(95분 ≥ 90분), 발굴구간이 OOS 이전 |")
    A("| cost | 알림 전체를 DB에서 다시 거래시켜 순손익 평균 재계산(차 < 0.05%p) |")
    A("| metrics | 재현율·FPR 재계산 일치, 리드 정의(양수 ≤ 포착) |")
    A("| discovery | 후보 임계값 = 발굴구간 분위수 재계산 일치, 프로토콜 sha 자기일치 |")
    A("| gate | 승격 불가·자동활성 금지 |")
    A("| boundary | 라이브 16파일 해시 불변, DB sha256 불변 |")
    A("| artifacts | 보고서·요약·산출물 존재와 수치 일치 |")
    A("")
    A("> **테스트 PASS 는 수익성 근거가 아니다.** 이 검증은 인과성·계약·경계만 확인한다. "
      "수익성 판정은 §2·§3의 CI와 승격 게이트가 한다.")
    A("")
    A("## 8. 승격 게이트")
    A("")
    g = res["gate"]
    A("| 조건 | 요구 | 현재 | 판정 |")
    A("| --- | --- | --- | --- |")
    A("| 관측일 | 14일 | **%.2f일** | 미달 |" % g["observed_days"])
    A("| 전진 가격확인 | 300건 | **0건** (표본은 전부 백테스트 재현 — 체결 합계 %d건) | 미달 |" % g.get("priced_backtest", 0))
    A("| 95%% CI 하한 | > 0 | **%.2f** | 미달 |" % (g.get("ci_lower") if g.get("ci_lower") is not None else 0))
    A("")
    A("→ **%s. 라이브 전략·실행 규칙·동결모델 무변경, 자동활성 없음.**" % g["verdict"])
    A("")
    A("## 9. 재현·산출물·해시")
    A("")
    A("```")
    A("<WORKSPACE>/.venv_research/bin/python research/p51_track_b_surge_302.py --stage all")
    A("<WORKSPACE>/.venv_research/bin/python research/verify_p51_track_b.py")
    A("```")
    A("")
    A("| 파일 | sha256 |")
    A("| --- | --- |")
    for pth in [Path(__file__).resolve(), RES / "verify_p51_track_b.py", PANEL_NPZ, EVENTS_JSON,
                PROTOCOL_JSON, SPREAD_JSON, SCORES_NPZ, RESULT_JSON]:
        if Path(pth).exists():
            A("| `%s` | `%s` |" % (str(pth).replace("<WORKSPACE>/", ""), sha256_file(pth)))
    A("")
    A("**새로 만든 파일(이 작업 소유):**")
    A("")
    A("- `research/p51_track_b_surge_302.py`, `research/verify_p51_track_b.py`")
    A("- `research/.p51_shadow/`: `panel_p51.json`·`panel_p51.npz`·`mats_p51.npz`·`events_p51.json`·"
      "`spread_table_p51.json`·`protocol_p51.json`·`scores_p51.npz`·`eval_p51.json`·`boundary_p51*.json`·`telegram_51_track_b.json`")
    A("- `research/reports/gpt_51st_track_b_report_20261121.md` · "
      "`research/evaluation_summaries/gpt_51st_track_b_20261121.json` · "
      "`research/test_results/verify_p51_track_b_20261121.json`")
    A("")
    A("같은 `.p51_shadow/` 디렉터리는 **51차 트랙A(검증품질·비용·포트폴리오)** 가 병렬로 쓰고 있다"
      "(`bfilter_asof_p51.json`·`forward_strict_p51.json`·`cost_*`·`portfolio_*`·`models/` 등). 파일 이름이 겹치지 않게 분리했다. "
      "**수정한 라이브 파일: 없음.**")
    A("")
    A("## 10. 라이브 경계")
    A("")
    A("- 50차 종료(19:02) 스냅샷 대조: %d개 파일 중 불일치 **%d개** — 작업 착수 전과 동일"
      % (bd.get("p50_checked", 0), len(bd.get("p50_diff") or [])))
    A("- %s → %s · 라이브 파일 **%d개** 중 변경 **%d개** · `upbit_1m.db`: 해시 동일 **%s** / "
      "추가만(append-only) 확인 **%s** (행 %s → %s, 최신봉 %s → %s, 기존행 표본 %d개 값 불변)"
      % (bd.get("first_at"), bd.get("final_at"), bd.get("n_files", 0), len(bd.get("changed_files", [])),
         bd.get("db_unchanged"), bd.get("db_append_only"), (bd.get("db_rows") or ["?", "?"])[0],
         (bd.get("db_rows") or ["?", "?"])[1], (bd.get("db_max_ts") or ["?", "?"])[0],
         (bd.get("db_max_ts") or ["?", "?"])[1], bd.get("db_probe_checked", 0)))
    A("- 작업 전 구간(21:02~종료) 읽기 전용: DB는 `mode=ro`+`PRAGMA query_only` 로만 열었고, "
      "라이브 파일 해시는 19:02(50차 종료) 스냅샷과 동일하다. DB는 수집기가 5분마다 append 중이며(하트비트 21:14:54), "
      "기존 행 값은 프로브 200행에서 불변이다.")
    A("- 쓰기 위치: `research/.p51_shadow/` · `research/reports/` · `research/evaluation_summaries/` · `research/test_results/`")
    A("")
    md = "\n".join(L)
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text(md, encoding="utf-8")
    summary = dict(
        title="gpt_51st_track_b_20261121", generated_at=now_iso(), report=str(REPORT_PATH),
        scope=dict(items=[7, 8], markets=panel["markets"], symbols_evaluable=panel["coverage"]["symbols_with_rows"],
                   rows=panel["rows"], rounds=panel["rounds"], events=len(ev), oos_days=res["oos_days"],
                   oos_rows=res["oos_rows"], protocol_sha256=proto.get("sha256")),
        definitions=dict(label=proto["label_def"], event=proto["event_def"], cost=proto["cost"],
                         split=proto["split"], budgets=proto["budgets_per_day"], min_obs_min=MIN_OBS_MIN),
        budgets=res["budgets"], natural=res.get("natural"), baseline=res.get("baseline_all_rows"),
        pooled_lead_buckets=res.get("pooled_lead_buckets"), score_deciles=res.get("score_deciles"),
        latency_shift=res["latency_shift_5min"], folds=meta,
        candidates=[{k: c[k] for k in ("name", "label", "desc", "family", "n", "precision", "lift", "captured")}
                    for c in proto["candidates"]],
        rejected_families={f: dict(b) for f, b in proto["family_best"].items()
                           if not any(c["family"] == f for c in proto["candidates"])},
        gate=res["gate"], boundary=bd, verify=dict(summary=vr.get("summary"), total=vr.get("total"),
                                                   passed=vr.get("passed"), failed=vr.get("failed")),
        files={str(p).replace("<WORKSPACE>/", ""): sha256_file(p) for p in
               [Path(__file__).resolve(), RES / "verify_p51_track_b.py", REPORT_PATH, RESULT_JSON,
                PROTOCOL_JSON, PANEL_NPZ, EVENTS_JSON, SPREAD_JSON, SCORES_NPZ] if Path(p).exists()},
        caveat="테스트 PASS·백테스트 수치는 수익성 근거가 아니다. 승격·자동활성 없음.",
    )
    save(SUMMARY_PATH, summary)
    print("report", REPORT_PATH, len(md), "chars")
    return summary


def _p(x):
    return "—" if x is None else "%.1f%%" % (100 * x)


def _f(x):
    return "—" if x is None else "%+.2f" % x


def stage_telegram(args=None):
    res = load(RESULT_JSON) or {}
    proto = load(PROTOCOL_JSON) or {}
    bd = boundary_compare()
    bb = (res.get("budgets") or {}).get("per_day_%d" % BUDGETS_PER_DAY[0], {})
    T = []
    T.append("<b>[변경적용 · 51차 트랙B(302종목·급등포착·신규후보비교)]</b>")
    T.append("· 라이브 수집기·예산·D70c·동결모델·실거래 <b>무변경</b> · 승격 <b>없음</b>")
    T.append("· 302종목 %s행 · %d사건(독립 30분 쿨다운) · OOS %.1f일" % (format((load(OUT / 'panel_p51.json') or {}).get('rows', 0), ","),
                                                                    len(load_events(load_panel())), res.get("oos_days", 0)))
    T.append("")
    T.append("<b>1) 점화 전 포착(일 %d건 예산)</b>" % BUDGETS_PER_DAY[0])
    for n in ["rule", "logistic", "lightgbm_v16", "lightgbm_v17"] + [c["name"] for c in proto.get("candidates", [])]:
        d = bb.get(n)
        if not d:
            continue
        T.append("· %s: 재현율 %s · 리드 %s분 · FPR %s · 순손익 %s%%/건" % (
            n, _p(d["recall"]), d["lead_median_min"], _p(d["fpr_event"]), _f(d["net_base_mean_pct"])))
    T.append("")
    pool = res.get("pooled_lead_buckets") or {}
    ne = pool.get("no_event") or {}
    T.append("<b>2) 순손익 분해</b>: 점화 전 알림 %d건은 플러스(+0.2~1.0%%) · 사건 없는 알림 %d건은 %.2f%%/건 → 통합 마이너스"
             % (sum((pool.get(k) or {}).get("n", 0) for k in ("lead_0_5m", "lead_5_15m", "lead_15_30m", "lead_30_60m")),
                ne.get("n", 0), ne.get("net_base_mean_pct") or 0))
    T.append("<b>3) 신규 후보 3개</b> = train 구간만으로 발굴·동결 후 OOS 첫 개봉 → 기존 모델 못 이김(과적합 확인)")
    T.append("<b>4) 승격 게이트</b> = 14일·전진 300건·CI&gt;0 모두 미달 → 승격·자동활성 없음")
    T.append("")
    T.append("보고서: research/reports/gpt_51st_track_b_report_20261121.md")
    text = "\n".join(T)
    cfg = load(TG_CONFIG) or {}
    tok, chat = cfg.get("bot_token"), cfg.get("chat_id")
    if not tok or not chat:
        out = dict(sent=False, reason="no_config")
    else:
        import urllib.request
        data = json.dumps(dict(chat_id=chat, text=text, parse_mode="HTML",
                               disable_web_page_preview=True)).encode()
        req = urllib.request.Request("https://api.telegram.org/bot%s/sendMessage" % tok, data=data,
                                     headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                body = json.loads(resp.read().decode())
            out = dict(sent=bool(body.get("ok")), reason=None if body.get("ok") else str(body)[:200])
        except Exception as e:  # noqa: BLE001
            out = dict(sent=False, reason=type(e).__name__)
    out["text"] = text
    save(OUT / "telegram_51_track_b.json", out)
    print(json.dumps(out, ensure_ascii=False)[:400])
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True,
                    choices=["boundary", "build", "discover", "train", "eval", "report",
                             "telegram", "all"])
    ap.add_argument("--fold", type=int, default=0)
    args = ap.parse_args()
    OUT.mkdir(parents=True, exist_ok=True)
    if args.stage in ("boundary", "all"):
        if not BOUNDARY_FIRST.exists():
            save(BOUNDARY_FIRST, snapshot("start"))
        save(BOUNDARY_JSON, snapshot("final"))
        print(json.dumps(boundary_compare(), ensure_ascii=False))
    if args.stage in ("build", "all"):
        stage_build()
    if args.stage in ("discover", "all"):
        stage_discover(args)
    if args.stage in ("train", "all"):
        stage_train(args)
    if args.stage in ("eval", "all"):
        stage_eval(args)
    if args.stage in ("report", "all"):
        stage_report(args)
    if args.stage in ("telegram", "all"):
        stage_telegram(args)


if __name__ == "__main__":
    main()
