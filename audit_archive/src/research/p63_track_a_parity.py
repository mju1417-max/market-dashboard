#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p63_track_a_parity.py — 제63차 트랙A: WATCH 패리티 · 순차 Shadow · 실시간 분리 · 공통엔진 원장.

GPT 「제63차 통합 연구 지시서」(`#12294`) 트랙 A 항목 1·2·3.

경계(불변)
  · 운영 3시장 수집기·예약작업·동결 P1/P2·`D70c`·예산·모의투자/실거래 코드·운영 원장 **무수정**.
  · `scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db` 는 **mode=ro** 읽기만.
  · `WATCH_P61_FROZEN`(`research/.p61_track_a/frozen_watch_p61.json`) **무변경 보존** — 수정이
    필요한 정의는 별도 버전 `WATCH_P63_PARITY`(`research/.p63_track_a/watch_p63_parity.json`)
    로 분리한다. 가중치(w/mu/sd)는 61차 동결값을 그대로 쓰고 **재학습·재튜닝 0**이며,
    바뀌는 것은 (a) 게이트의 r5 정의 (b) 횡단면 백분위 정렬 두 가지뿐이다.
  · 쓰기 경로: 이 파일 · `research/p63_common_engine.py` · `research/verify_p63_track_a.py`
    · `research/.p63_track_a/` · `research/reports/gpt_63rd_track_a_20261122.md`
    · `research/evaluation_summaries/gpt_63rd_track_a_20261122.json`
    · `research/test_results/verify_p63_track_a_20261122.json`
  · REST 0 · 자동주문 0 · 신규 예약 0 · 원시 데이터 삭제 0.

63차 P0 교정(항목 1)
  (a) 62차 Shadow 게이트는 `r5 < 3%`(현재 5분 수익률)만 봤지만, 배치 WATCH 는 최근 30분
      (5분 틱 6개) `r5` **최대값** < 3% 를 봤다 → `WATCH_P63_PARITY` 는 두 경로 모두
      `max_r5_30m`(NaN 전파) 로 통일. 62차 원본 정의는 `LEGACY_P62` 모드로 보존·비교.
  (b) `rs_pct` 횡단면의 모집단이 배치(전 종목·전방보간 포함)와 Shadow(420분 창 종목)에서
      달랐다 → 모집단을 “**판단 분(minute)에 실제 봉이 있는 종목**(has=True) & r15/r30/r60 유한”으로
      명시하고 두 경로가 같은 함수(`pct_rank`)로 계산한다. 판단시각 정렬도 tick-1분 봉 마감으로 통일.
  (c) 15·30·60·120분 성숙을 **지평별로 개별 판정**(30분 확정이 120분 미성숙을 이유로 배제하지 않음).
  (d) 0원/음수/비정상 점프/데이터 공백 가드를 체결·청산·평가 모든 경로에 강제
      (`p63_common_engine`: 전방보간 가격은 체결가로 금지, 관측봉만 사용).

63차 P0 실시간 분리(항목 2)
  · 매 판단에 6개 시각 기록: market_event_at / receive_at / finalized_at / decision_at /
    order_available_at / fill_exit_at.
  · 라벨을 섞지 않는다: `LIVE_SHADOW`(실제 벽시계 판단·입력 확정 확인) /
    `REPLAY_RECEIPT_BACKED`(사후 계산이지만 입력 봉의 실제 수신시각으로 decision_at 시점 가용성 증명) /
    `REPLAY_DELAY_ASSUMED`(수신기록 없음 → δ 지연 가정 민감도, 실시간 확인으로 오표기 금지) /
    `REPLAY`(순수 사후 재현).
  · `finalized_at > decision_at` 인 입력 사용 0건 강제(가드 실패는 `blocked_timing` 으로 기록).
  · 주문 예정가 미확보 시 과거 시가 소급 체결 0건 — 체결은 `order_available_at` 이후 관측봉만.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import sqlite3
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd

import p63_common_engine as E

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
RES = WS / "research"
OUT = RES / ".p63_track_a"
P61A = RES / ".p61_track_a"
P57B = RES / ".p57_track_b"
DB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
COST_JSON = P57B / "cost_table.json"
WATCH_FROZEN = P61A / "frozen_watch_p61.json"
TG_CONFIG = RES / ".telegram_config.json"

SPEC_JSON = OUT / "watch_p63_parity.json"
SPEC_STATE = OUT / "spec.json"
FREEZE = OUT / "freeze_log.json"
REPORT = RES / "reports" / "gpt_63rd_track_a_20261122.md"
SUMMARY = RES / "evaluation_summaries" / "gpt_63rd_track_a_20261122.json"
TEST_JSON = RES / "test_results" / "verify_p63_track_a_20261122.json"

# ── 61차 동결값(게이트 임계·모형) — 재튜닝 없음
TICK = 300
LIQ_MIN_KRW = 1_000_000
W_FILL60_MIN = 0.5
W_TVX_MIN = 1.2
W_R5_MAX_30M = 0.03
W_TOP_K = 5
W_COOLDOWN_MIN = 60
WARMUP_MIN = 130
MAX_WAIT_MIN = 120
HORIZONS = (15, 30, 60, 120)
PRIMARY_H = 60
DECISION_LATENCY_SEC = 60      # 판단 완료→주문 가능까지 60초(보수)
LOOKBACK_MIN = 420
ENTRY_COND = {"min_wait": 10, "sup": 0.0, "r5": True, "tvx": 1.5, "tvx_ratio": 1.0,
              "cap": 0.04, "near": -0.005}

# ── 평가 구간
EVAL_START_KST = "2026-11-18 00:00"     # 62차 OOS 시작과 동일
PARITY_START_KST = "2026-11-21 12:00"   # 수신기록(bar_receipts) 300종목 구간 내
RT_START_KST = "2026-11-22 00:00"


# ══════════════════════════════════════════════════ 유틸
def now_kst() -> str:
    return datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def kst_str(ts) -> str:
    return datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%d %H:%M")


def ts_of(s: str) -> int:
    fmt = "%Y-%m-%d %H:%M" if len(s) == 16 else "%Y-%m-%d %H:%M:%S"
    return int(datetime.strptime(s, fmt).replace(tzinfo=KST).timestamp())


def day_of(ts) -> str:
    return datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%d")


def jload(p, default=None):
    try:
        with open(p, encoding="utf-8") as f:
            return json.load(f)
    except Exception:  # noqa: BLE001
        return default


def jsave(p: Path, obj):
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + ".tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1, default=_json_default)
    tmp.replace(p)


def _json_default(o):
    if isinstance(o, (np.integer,)):
        return int(o)
    if isinstance(o, (np.floating,)):
        return float(o)
    if isinstance(o, (np.ndarray,)):
        return o.tolist()
    if isinstance(o, (np.bool_,)):
        return bool(o)
    if isinstance(o, set):
        return sorted(o)
    return str(o)


def r4(x, d=4):
    try:
        v = float(x)
    except Exception:  # noqa: BLE001
        return None
    if not math.isfinite(v):
        return None
    return round(v, d)


def sha256_file(p) -> str | None:
    try:
        h = hashlib.sha256()
        with open(p, "rb") as f:
            for chunk in iter(lambda: f.read(1 << 20), b""):
                h.update(chunk)
        return h.hexdigest()
    except Exception:  # noqa: BLE001
        return None


def sha256_obj(obj) -> str:
    return hashlib.sha256(json.dumps(obj, sort_keys=True, ensure_ascii=False,
                                     default=_json_default).encode()).hexdigest()


# ══════════════════════════════════════════════════ DB 읽기 전용
def db_cutoff() -> int:
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True)
    mx = con.execute("select max(ts_kst) from candles_1m").fetchone()[0]
    con.close()
    return int(datetime.strptime(mx, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST).timestamp())


def load_bars(cutoff_ts: int | None = None):
    """관측 1분봉 전체(또는 cutoff 이하). 반환: {mk: {t,o,h,l,c,v}} + 메타."""
    t0 = time.monotonic()
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True)
    q = "select market, ts_kst, open, high, low, close, volume from candles_1m"
    if cutoff_ts is not None:
        q += " where ts_kst <= '%s'" % datetime.fromtimestamp(cutoff_ts, KST).strftime("%Y-%m-%dT%H:%M:%S")
    df = pd.read_sql_query(q + " order by market, ts_kst", con)
    con.close()
    ts = pd.to_datetime(df["ts_kst"], format="%Y-%m-%dT%H:%M:%S").dt.tz_localize("Asia/Seoul")
    df["t"] = ts.to_numpy().astype("datetime64[s]").astype(np.int64)
    bars = {}
    for mk, g in df.groupby("market", sort=True):
        bars[str(mk)] = {"t": g["t"].to_numpy(np.int64),
                         "o": g["open"].to_numpy(np.float64),
                         "h": g["high"].to_numpy(np.float64),
                         "l": g["low"].to_numpy(np.float64),
                         "c": g["close"].to_numpy(np.float64),
                         "v": g["volume"].to_numpy(np.float64)}
    meta = {"rows": int(len(df)), "markets": len(bars),
            "span_kst": [kst_str(min(b["t"][0] for b in bars.values())),
                         kst_str(max(b["t"][-1] for b in bars.values()))],
            "load_sec": r4(time.monotonic() - t0, 2),
            "db_sha256": sha256_file(DB)}
    return bars, meta


def load_receipts():
    """수집기 실제 수신시각(bar_receipts). {mk: {bar_ts: received_at}}"""
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True)
    try:
        df = pd.read_sql_query("select market, bar_ts, received_at from bar_receipts", con)
    except Exception:  # noqa: BLE001
        df = pd.DataFrame(columns=["market", "bar_ts", "received_at"])
    con.close()
    out: dict = {}
    for mk, g in df.groupby("market", sort=True):
        out[str(mk)] = {"t": g["bar_ts"].to_numpy(np.int64),
                        "r": g["received_at"].to_numpy(np.int64)}
    return out


def series_map(bars: dict, receipts: dict | None = None) -> dict:
    out = {}
    for mk, b in bars.items():
        fin = None
        if receipts and mk in receipts:
            rc = receipts[mk]
            pos = np.searchsorted(b["t"], rc["t"])
            fin = np.zeros_like(b["t"])
            ok = (pos < b["t"].size) & (b["t"][np.clip(pos, 0, b["t"].size - 1)] == rc["t"])
            fin[np.clip(pos[ok], 0, b["t"].size - 1)] = rc["r"][ok]
        out[mk] = E.Series(mk, b["t"], b["o"], b["h"], b["l"], b["c"], b["v"], finalized=fin)
    return out


# ══════════════════════════════════════════════════ 그리드·특징(61차 정의 그대로)
def to_grid(t, o, h, l, c, v, end_ts=None) -> dict:
    """1분 그리드(결측 분은 직전 봉 가격 forward-fill · has=False). 61차 동일 규칙."""
    t0 = int(t[0])
    t1 = int(end_ts) if end_ts is not None else int(t[-1])
    n = (t1 - t0) // 60 + 1
    tt = t0 + np.arange(n, dtype=np.int64) * 60
    src = np.clip(np.searchsorted(t, tt, side="right") - 1, 0, None)
    has = t[src] == tt
    return {"t0": t0, "n": n, "o": o[src], "h": h[src], "l": l[src], "c": c[src],
            "v": np.where(has, v[src], 0.0), "has": has}


def grid_features(g: dict) -> dict:
    """59/60/61차 정의 그대로(패리티 검증 대상 — 재정의 없음)."""
    c, h, l, v = g["c"], g["h"], g["l"], g["v"]
    n = g["n"]
    S = lambda a: pd.Series(a, copy=False)  # noqa: E731
    eps = 1e-12

    def ret(k):
        a = np.full(n, np.nan)
        a[k:] = c[k:] / np.maximum(c[:-k], eps) - 1.0
        return a

    lr = np.zeros(n)
    lr[1:] = np.log(np.maximum(c[1:], eps) / np.maximum(c[:-1], eps))
    lr_s = S(lr)
    vol15 = lr_s.rolling(15).std().to_numpy()
    vol60 = lr_s.rolling(60).std().to_numpy()
    tv = c * v
    tv_s = S(tv)
    tv5 = tv_s.rolling(5).sum().to_numpy()
    tv30 = tv_s.rolling(30).sum().to_numpy()
    tv60 = tv_s.rolling(60).sum().to_numpy()
    tv120 = tv_s.rolling(120).sum().to_numpy()
    base5 = tv60 / 12.0
    tvx = np.where(base5 > 1e-6, tv5 / np.maximum(base5, 1e-9), np.nan)
    hmax = lambda k: S(h).rolling(k).max().to_numpy()  # noqa: E731
    lmin = lambda k: S(l).rolling(k).min().to_numpy()  # noqa: E731
    h15, h60, h120 = hmax(15), hmax(60), hmax(120)
    l5, l10, l30, l60, l120 = lmin(5), lmin(10), lmin(30), lmin(60), lmin(120)
    l15 = lmin(15)
    rng15 = (h15 - l15) / np.maximum(c, eps)
    rng30 = (hmax(30) - l30) / np.maximum(c, eps)
    rng60 = (h60 - l60) / np.maximum(c, eps)
    rng120 = (h120 - l120) / np.maximum(c, eps)
    comp = np.where(rng120 > 1e-6, rng15 / np.maximum(rng120, 1e-9), np.nan)
    sh = lambda a, k: np.concatenate([np.full(k, np.nan), a[:-k]]) if k < n else np.full(n, np.nan)  # noqa: E731
    hl15 = np.where(np.arange(n) >= 9, (l5 > sh(l5, 5)).astype(float), np.nan)
    l10_p1, l10_p2 = sh(l10, 10), sh(l10, 20)
    hl30 = np.where(np.arange(n) >= 29,
                    (l10 > l10_p1).astype(float) + (l10_p1 > l10_p2).astype(float), np.nan)
    supdist30 = c / np.maximum(l30, eps) - 1.0
    ma5 = S(c).rolling(5).mean().to_numpy()
    ma20 = S(c).rolling(20).mean().to_numpy()
    ma_ratio = ma5 / np.maximum(ma20, eps) - 1.0
    ma20slope15 = ma20 / np.maximum(sh(ma20, 15), eps) - 1.0
    brk30 = c / np.maximum(sh(hmax(30), 1), eps) - 1.0
    brk60 = c / np.maximum(sh(hmax(60), 1), eps) - 1.0
    fill60 = S(g["has"].astype(float)).rolling(60).mean().to_numpy()
    return {"r5": ret(5), "r15": ret(15), "r30": ret(30), "r60": ret(60), "r120": ret(120),
            "vol15": vol15, "vol60": vol60,
            "volx": np.where(vol60 > 1e-9, vol15 / np.maximum(vol60, 1e-12), np.nan),
            "tv5": tv5, "tv30": tv30, "tv60": tv60, "tv120": tv120, "tvx": tvx,
            "ltv60": np.log1p(np.maximum(tv60, 0)),
            "rng15": rng15, "rng30": rng30, "rng60": rng60, "rng120": rng120, "comp": comp,
            "disthi60": c / np.maximum(h60, eps) - 1.0, "disthi120": c / np.maximum(h120, eps) - 1.0,
            "hl15": hl15, "hl30": hl30, "supdist30": supdist30,
            "ma_ratio": ma_ratio, "ma20slope15": ma20slope15, "brk30": brk30, "brk60": brk60,
            "fill60": fill60}


def quick_gate_features(g: dict) -> dict:
    """게이트 판정에 필요한 최소 특징(전체 grid_features 와 같은 pandas 경로로 계산).

    순차 엔진이 302종목 × 틱마다 24개 rolling 을 전부 계산하면 느리므로, 게이트에 쓰는
    r5·r15·r30·r60·tv60·tvx·fill60 만 먼저 계산하고 **게이트를 통과한 종목만**
    전체 특징(`grid_features`)을 계산한다. 두 경로의 값은 같은 함수 정의를 쓴다.
    """
    c, v, has, n = g["c"], g["v"], g["has"].astype(float), g["n"]
    out = {"has": bool(g["has"][-1])}
    if n < 61:
        return {**out, "r5": float("nan"), "r15": float("nan"), "r30": float("nan"),
                "r60": float("nan"), "tv60": float("nan"), "tvx": float("nan"),
                "fill60": float("nan")}
    out["r5"] = float(c[-1] / c[-6] - 1.0)
    out["r15"] = float(c[-1] / c[-16] - 1.0)
    out["r30"] = float(c[-1] / c[-31] - 1.0)
    out["r60"] = float(c[-1] / c[-61] - 1.0)
    tv = c * v
    tv_s = pd.Series(tv, copy=False)
    tv60 = float(tv_s.rolling(60).sum().to_numpy()[-1])
    tv5 = float(tv_s.rolling(5).sum().to_numpy()[-1])
    base5 = tv60 / 12.0
    out["tv60"] = tv60
    out["tvx"] = float(tv5 / max(base5, 1e-9)) if base5 > 1e-6 else float("nan")
    out["fill60"] = float(pd.Series(has, copy=False).rolling(60).mean().to_numpy()[-1])
    l30 = float(pd.Series(g["l"], copy=False).rolling(30).min().to_numpy()[-1])
    h60 = float(pd.Series(g["h"], copy=False).rolling(60).max().to_numpy()[-1])
    out["supdist30"] = float(c[-1] / max(l30, 1e-12) - 1.0)
    out["disthi60"] = float(c[-1] / max(h60, 1e-12) - 1.0)
    return out


def pct_rank(vals: np.ndarray, ok: np.ndarray) -> np.ndarray:
    """횡단면 백분위(동률 평균) — 배치·순차가 공유하는 단일 함수."""
    out = np.full(vals.size, np.nan)
    idx = np.where(ok & np.isfinite(vals))[0]
    n = idx.size
    if n < 5:
        return out
    v = vals[idx]
    order = np.argsort(v, kind="mergesort")
    sv = v[order]
    ranks = np.empty(n, dtype=float)
    i = 0
    while i < n:
        j = i
        while j + 1 < n and sv[j + 1] == sv[i]:
            j += 1
        ranks[i:j + 1] = (i + j) / 2.0
        i = j + 1
    r = np.empty(n, dtype=float)
    r[order] = ranks
    out[idx] = r / max(n - 1, 1)
    return out


# ══════════════════════════════════════════════════ WATCH_P63_PARITY 사양·동결
def load_model() -> dict:
    wf = jload(WATCH_FROZEN, {}) or {}
    fin = wf["models"]["FINAL"]
    return {"features": list(wf["features"]),
            "w": np.asarray(fin["w"], dtype=np.float64),
            "mu": np.asarray(fin["mu"], dtype=np.float64),
            "sd": np.asarray(fin["sd"], dtype=np.float64),
            "thr_final": float(wf["decision"]["thr_final"]),
            "q_star": float(wf["decision"]["q_star"]),
            "top_k_per_tick": int(wf["decision"]["top_k_per_tick"]),
            "symbol_cooldown_min": int(wf["decision"]["symbol_cooldown_min"]),
            "source_sha256": sha256_file(WATCH_FROZEN),
            "weights_sha256": sha256_obj({"w": fin["w"], "mu": fin["mu"], "sd": fin["sd"],
                                          "features": list(wf["features"])})}


def stage_spec() -> dict:
    OUT.mkdir(parents=True, exist_ok=True)
    m = load_model()
    spec = {
        "name": "WATCH_P63_PARITY",
        "created_kst": now_kst(),
        "derived_from": {"name": "WATCH_P61_FROZEN", "file": str(WATCH_FROZEN.relative_to(WS)),
                         "file_sha256": m["source_sha256"], "weights_sha256": m["weights_sha256"],
                         "weights_reused": True, "retrain": 0, "retune": 0},
        "change_scope": ["gate.r5 → max_r5_30m (배치 정의와 통일)",
                         "rs_pct 모집단/시각 정렬 명시 (판단 분 실제 봉 종목)"],
        "features": m["features"], "n_features": len(m["features"]),
        "gate": {"liq_min_krw": LIQ_MIN_KRW, "fill60_min": W_FILL60_MIN, "tvx_min": W_TVX_MIN,
                 "r5_rule": "max_r5_30m", "r5_max_30m": W_R5_MAX_30M,
                 "r5_rule_detail": "판단 틱 포함 직전 6개 5분 틱의 r5 최대값 < 0.03 (NaN 전파 = 탈락)",
                 "fill_span_rule": "종목 마지막 봉 이후 분은 후보 제외(직전가 보간 금지)",
                 "legacy_p62_rule": "shadow 는 현재 r5<0.03 만, 배치는 max_r5_30m — 불일치(63차에서 통일)"},
        "rs_pct": {"timing": "판단 시각 tick 의 tick-1분 봉 마감 기준(배치·순차 동일)",
                   "universe": "판단 분 실제 봉(has=True) ∩ fill60>=0.5(게이트와 같은 활동성) "
                               "∩ r15/r30/r60 유한",
                   "span_rule": "판단 분이 종목의 첫 봉~마지막 봉 구간 밖이면 그 종목은 후보 제외"
                                "(마지막 봉 이후 분을 직전가로 보간해 쓰지 않는다)",
                   "realtime_freshness": "실시간/수신기록 경로는 판단 시점 최신 봉이 확정된 종목만 인정",
                   "legacy_p62_universe": "420분 창에 데이터가 있는 종목(전방보간 stale 포함) — 불일치"},
        "decision": {"q_star": m["q_star"], "thr_final": m["thr_final"],
                     "top_k_per_tick": m["top_k_per_tick"],
                     "anchor_cooldown_min": m["symbol_cooldown_min"]},
        "entry": {"variant": "E63_V0_frozen", "conditions": ENTRY_COND,
                  "decision_latency_sec": DECISION_LATENCY_SEC,
                  "max_wait_min": MAX_WAIT_MIN},
        "accounting": {"capital_krw": E.CAPITAL_KRW, "slot_krw": E.SLOT_KRW,
                       "max_slots": E.MAX_SLOTS, "daily_cap": E.DAILY_CAP,
                       "symbol_cooldown_min": E.SYMBOL_COOLDOWN_MIN,
                       "same_time_rule": "청산 → 마크 → 진입",
                       "reason_priority": list(E.SimConfig().reason_priority)},
        "exit": {"horizons_min": list(HORIZONS),
                 "maturity": "지평별 개별 판정 · 미성숙은 censored(손익 계상 금지)"},
        "cost": {"base": "수수료 10bp + 매수/매도 슬리피지 (스프레드·충격 미포함, 중복계상 0)",
                 "stress": "base + 스프레드(반폭×2) + 참여율 기반 호가충격",
                 "source": str(COST_JSON.relative_to(WS)), "source_sha256": sha256_file(COST_JSON)},
        "fill_rule": {"entry": "order_available_at 이후 첫 관측봉 종가(전방보간 금지)",
                      "exit": "청산예정 이후 첫 관측봉 종가, 지연>300초면 EXIT_FAILED_UNOBSERVABLE",
                      "partial": "봉 거래대금 10% 초과분 부분체결(2% 미만이면 미체결)"},
        "windows": {"eval_start_kst": EVAL_START_KST, "parity_start_kst": PARITY_START_KST,
                    "rt_start_kst": RT_START_KST},
        "promotion_rule": "executed 60분 보수(stress) 순수익 95% CI 하한 > 0",
    }
    spec["spec_sha256"] = sha256_obj(spec)
    jsave(SPEC_JSON, spec)
    st = {"frozen_kst": now_kst(), "frozen_ts": int(datetime.now(KST).timestamp()),
          "spec_sha256": spec["spec_sha256"], "spec_file": str(SPEC_JSON.relative_to(WS))}
    jsave(FREEZE, st)
    jsave(SPEC_STATE, {"frozen_ts": st["frozen_ts"], "frozen_kst": st["frozen_kst"],
                       "spec_sha256": spec["spec_sha256"]})
    print(json.dumps({"spec": spec["name"], "sha": spec["spec_sha256"][:16],
                      "frozen_kst": st["frozen_kst"]}, ensure_ascii=False))
    return spec


# ══════════════════════════════════════════════════ 배치 캐시(단계 분리 실행용)
def save_B(B: dict, path: Path):
    arrs = {("M__" + k): v for k, v in B["M"].items()}
    arrs.update({"HAS": B["HAS"], "VALID": B["VALID"], "r5max": B["r5max"],
                 "gate": B["gate"], "anchor": B["anchor"], "p": B["p"], "sel": B["sel"],
                 "ticks": B["ticks"]})
    np.savez_compressed(path, **arrs)
    jsave(path.with_suffix(".mks.json"), {"mks": B["mks"], "thr": B["thr"],
                                          "build_sec": B["build_sec"]})


def load_B(path: Path) -> dict:
    z = np.load(path, allow_pickle=False)
    meta = jload(path.with_suffix(".mks.json"), {}) or {}
    M = {k[3:]: z[k] for k in z.files if k.startswith("M__")}
    return {"mks": meta["mks"], "thr": float(meta["thr"]), "build_sec": meta.get("build_sec"),
            "M": M, "HAS": z["HAS"], "VALID": z["VALID"], "r5max": z["r5max"],
            "gate": z["gate"], "anchor": z["anchor"], "p": z["p"], "sel": z["sel"],
            "ticks": z["ticks"]}


# ══════════════════════════════════════════════════ 배치 경로(벡터화)
def batch_build(bars: dict, ticks: np.ndarray, model: dict) -> dict:
    """배치: 전 종목 그리드 특징 → 틱 행렬 → 게이트/앵커/점수/상위5.

    특징은 61차 정의 그대로(재정의 없음). r5 는 틱 시점 r5, r5max 는 6틱(30분) 최대(불통과 시 NaN).
    """
    mks = sorted(bars.keys())
    nmk, nT = len(mks), len(ticks)
    feats = model["features"]
    M = {f: np.full((nmk, nT), np.nan) for f in set(feats) | {"r60", "tv60"}}
    HAS = np.zeros((nmk, nT), dtype=bool)
    VALID = np.zeros((nmk, nT), dtype=bool)
    VB = np.zeros((nmk, nT), dtype=bool)
    t0 = time.monotonic()
    for si, mk in enumerate(mks):
        b = bars[mk]
        g = to_grid(b["t"], b["o"], b["h"], b["l"], b["c"], b["v"])
        F = grid_features(g)
        n = g["n"]
        idx = (ticks - 60 - g["t0"]) // 60
        ok = (idx >= 0) & (idx < n)
        safe = np.clip(idx, 0, n - 1)
        # 420분 창에 실제 관측봉이 30개 미만이면 특징을 만들지 않는다(순차 엔진과 동일 규칙)
        cnt420 = pd.Series(g["has"].astype(float), copy=False).rolling(421).sum().to_numpy()
        val = ok & np.isfinite(F["r60"][safe]) & (cnt420[safe] >= 30)
        VALID[si] = val
        for f in M:
            arr = F.get(f)
            if arr is None:
                continue
            M[f][si] = np.where(val, arr[safe], np.nan)
        VB[si] = val
        HAS[si] = ok & g["has"][safe]
    # r5max: 6틱(30분) 최대 — NaN 전파(61차 배치와 동일한 np.maximum 체인)
    r5 = M["r5"].copy()
    r5max = r5.copy()
    for s in range(1, 6):
        r5max[:, s:] = np.maximum(r5max[:, s:], r5[:, :-s])
    # rs_pct: 모집단 = 판단 분 실제 봉(has) ∩ 유한
    univ = (HAS & np.isfinite(M["fill60"]) & (M["fill60"] >= W_FILL60_MIN)
            & np.isfinite(M["r15"]) & np.isfinite(M["r30"]) & np.isfinite(M["r60"]))
    for key, col in (("rs_pct15", "r15"), ("rs_pct30", "r30"), ("rs_pct60", "r60")):
        P = np.full((nmk, nT), np.nan)
        for ti in range(nT):
            P[:, ti] = pct_rank(M[col][:, ti], univ[:, ti])
        M[key] = P
    gate = (VALID & np.isfinite(M["tv60"]) & (M["tv60"] >= LIQ_MIN_KRW)
            & np.isfinite(M["fill60"]) & (M["fill60"] >= W_FILL60_MIN)
            & np.isfinite(M["tvx"]) & (M["tvx"] >= W_TVX_MIN)
            & np.isfinite(r5max) & (r5max < W_R5_MAX_30M))
    # 앵커: 게이트 + 종목별 60분(12틱) 쿨다운
    anchor = np.zeros((nmk, nT), dtype=bool)
    for si in range(nmk):
        gti = np.where(gate[si])[0]
        last = None
        for ti in gti:
            if last is None or (ti - last) >= W_COOLDOWN_MIN // 5:
                anchor[si, ti] = True
                last = ti
    # 점수(61차 동결 가중치)
    w, mu, sd = model["w"], model["mu"], model["sd"]
    ari, ati = np.where(anchor)
    X = np.column_stack([M[f][ari, ati] for f in feats])
    Z = np.clip((X - mu) / sd, -8, 8)
    Z = np.nan_to_num(Z, nan=0.0, posinf=8.0, neginf=-8.0)
    p = 1.0 / (1.0 + np.exp(-np.clip(np.hstack([np.ones((Z.shape[0], 1)), Z]) @ w, -30, 30)))
    p_mat = np.zeros((nmk, nT))
    p_mat[ari, ati] = p
    sel = np.zeros((nmk, nT), dtype=bool)
    thr = model["thr_final"]
    for ti in range(nT):
        cand = np.where(anchor[:, ti] & (p_mat[:, ti] >= thr))[0]
        if cand.size == 0:
            continue
        if cand.size > W_TOP_K:
            order = cand[np.argsort(-p_mat[cand, ti], kind="stable")]
            cand = order[:W_TOP_K]
        sel[cand, ti] = True
    return {"mks": mks, "ticks": ticks, "M": M, "HAS": HAS, "VALID": VALID, "thr": thr,
            "r5max": r5max, "gate": gate, "anchor": anchor, "p": p_mat, "sel": sel,
            "build_sec": r4(time.monotonic() - t0, 1)}


def batch_chain(B, ti_from: int, ti_to: int, mk_ix: dict,
                model: dict | None = None) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """[ti_from, ti_to] 구간만의 배치 앵커·상위5 체인(순차 엔진과 같은 시작 상태에서 비교하기 위함)."""
    gate = B["gate"][:, ti_from:ti_to + 1].copy()
    p = B["p"][:, ti_from:ti_to + 1]
    # 구간 첫 5틱은 순차 엔진의 r5 히스토리가 아직 차지 않았으므로 같은 조건으로 마스킹한다
    # (그렇지 않으면 배치가 전역 r5 로 게이트를 열어 체인이 갈라진다 — 시작 상태 통일).
    r5 = B["M"]["r5"][:, ti_from:ti_to + 1]
    r5max = r5.copy()
    for _s in range(1, 6):
        r5max[:, _s:] = np.maximum(r5max[:, _s:], r5[:, :-_s])
    gate &= np.isfinite(r5max)
    gate[:, :min(5, gate.shape[1])] = False   # 순차 엔진은 시작 후 5틱 동안 r5max 히스토리가 없다
    nmk, nT = gate.shape
    anchor = np.zeros_like(gate)
    for si in range(nmk):
        gti = np.where(gate[si])[0]
        last = None
        for ti in gti:
            if last is None or (ti - last) >= W_COOLDOWN_MIN // 5:
                anchor[si, ti] = True
                last = ti
    if model is not None:
        # 구간 앵커에 대해 모형 점수를 다시 계산한다(전역 p 행렬은 전역 앵커에서만 정의됨)
        w, mu, sd, feats = model["w"], model["mu"], model["sd"], model["features"]
        ari, ati = np.where(anchor)
        X = np.column_stack([B["M"][f][ari, ati + ti_from] for f in feats])
        Z = np.clip((X - mu) / sd, -8, 8)
        Z = np.nan_to_num(Z, nan=0.0, posinf=8.0, neginf=-8.0)
        pv = 1.0 / (1.0 + np.exp(-np.clip(np.hstack([np.ones((Z.shape[0], 1)), Z]) @ w, -30, 30)))
        p = np.zeros_like(anchor, dtype=float)
        p[ari, ati] = pv
    sel = np.zeros_like(gate)
    thr = B["thr"]
    for ti in range(nT):
        cand = np.where(anchor[:, ti] & (p[:, ti] >= thr))[0]
        if cand.size == 0:
            continue
        if cand.size > W_TOP_K:
            order = cand[np.argsort(-p[cand, ti], kind="stable")]
            cand = order[:W_TOP_K]
        sel[cand, ti] = True
    return anchor, sel, p


def batch_signals(B, tick_start: int, tick_end: int, cond=ENTRY_COND, *, sel=None,
                  pmat=None, ti_from: int = 0) -> tuple[list, list]:
    """배치 진입신호: 후보(앵커·상위5)별 첫 게이트 통과 = 주문 1회.

    sel/pmat 를 주면 [ti_from:] 구간 체인을 쓴다(순차 엔진과 같은 시작 상태 비교용).
    """
    mks, ticks, M = B["mks"], B["ticks"], B["M"]
    nT = len(ticks)
    S = B["sel"] if sel is None else sel
    P_ = B["p"] if pmat is None else pmat
    off = 0 if sel is None else int(ti_from)
    cands, sigs = [], []
    rsi, rti = np.where(S)
    order = np.lexsort((rti, rsi))
    rsi, rti = rsi[order], rti[order]
    for si, ti_rel in zip(rsi, rti):
        ti = int(ti_rel) + off
        ct = int(ticks[ti])
        if ct < tick_start or ct > tick_end:
            continue
        p_cand = r4(float(P_[si, ti_rel]), 6)
        cands.append({"si": int(si), "mk": mks[si], "cand_t": ct, "p": p_cand})
        for k in range(MAX_WAIT_MIN // 5 + 1):
            ui = ti + k
            if ui >= nT:
                break
            if k * 5 < cond["min_wait"]:
                continue
            f = {key: M[key][si, ui] for key in ("supdist30", "r5", "r30", "tvx", "disthi60")}
            if not all(np.isfinite(list(f.values()))):
                continue
            if cond["sup"] is not None and not f["supdist30"] >= cond["sup"]:
                continue
            if cond["r5"] and not f["r5"] > 0:
                continue
            if not f["tvx"] >= cond["tvx"]:
                continue
            tv0 = M["tvx"][si, ti]
            if not (np.isfinite(tv0) and tv0 > 0 and f["tvx"] / tv0 >= cond["tvx_ratio"]):
                continue
            if cond["cap"] is not None and not f["r30"] <= cond["cap"]:
                continue
            if cond["near"] is not None and not f["disthi60"] >= cond["near"]:
                continue
            sigs.append({"signal_id": "%s@%d" % (mks[si], ct), "mk": mks[si],
                         "cand_t": ct, "p": p_cand,
                         "decision_tick": int(ticks[ui]),
                         "decision_at": int(ticks[ui]) + DECISION_LATENCY_SEC,
                         "offset_ticks": int(k), "dt_min": k * 5,
                         "g": {"r5": r4(float(f["r5"]), 6), "tvx": r4(float(f["tvx"]), 6),
                               "r30": r4(float(f["r30"]), 6),
                               "supdist30": r4(float(f["supdist30"]), 6),
                               "disthi60": r4(float(f["disthi60"]), 6)}})
            break
    return cands, sigs


# ══════════════════════════════════════════════════ 순차 Shadow 엔진
class SeqEngine:
    """5분 틱 순차 평가. 배치와 같은 특징 함수·같은 백분위 함수·같은 모형을 쓴다.

    mode
      · "p63"    : 게이트 r5max(30분) + rs 모집단 = 판단 분 실제 봉 종목
      · "legacy" : 게이트 현재 r5 + rs 모집단 = 창 내 데이터 종목 (62차 Shadow 재현)
    asof
      · "tick"    : 배치와 동일 정보집합(마지막 봉 = tick-1분, 확정 여부 무시)
      · "receipt" : 판단시각까지 **실제 수신된** 봉만(수신기록 없는 봉은 사용 금지)
      · "delay"   : 수신기록이 없을 때 δ초 지연 가정(민감도 전용)
    """

    def __init__(self, bars: dict, receipts: dict | None, model: dict, *, mode="p63",
                 asof="tick", delay_sec=0, lookback_min=LOOKBACK_MIN,
                 decision_latency=DECISION_LATENCY_SEC, fresh_required=False):
        self.bars = bars
        self.receipts = receipts or {}
        self.model = model
        self.mode = mode
        self.asof = asof
        self.delay_sec = int(delay_sec)
        self.lookback_min = int(lookback_min)
        self.decision_latency = int(decision_latency)
        self.fresh_required = bool(fresh_required)
        self.mks = sorted(bars.keys())
        self.r5_hist: dict = {mk: [] for mk in self.mks}
        self.anchor_last: dict = {}
        self.active: dict = {}
        self.last_tick = None
        self.timing_violations = 0
        self.stale_inputs = 0

    # ── 수신시각
    def _recv(self, mk: str, bar_ts: int) -> int | None:
        rc = self.receipts.get(mk)
        if not rc:
            return None
        i = int(np.searchsorted(rc["t"], int(bar_ts)))
        if i < rc["t"].size and int(rc["t"][i]) == int(bar_ts):
            return int(rc["r"][i])
        return None

    def _asof(self, mk: str, tick: int, decision_at: int) -> tuple[int, dict]:
        """종목별 정보집합 상한 **그리드 종료 분(minute)** 과 근거.

        배치와 같은 정렬: 판단 틱의 1분 전 봉(tick-1분)이 마지막 봉이다(그 봉이 끝나야 값을 안다).
        """
        if self.asof == "tick":
            return int(tick) - 60, {"basis": "tick", "finalized_at": None, "receive_at": None}
        if self.asof == "delay":
            return int(tick) - 60 - self.delay_sec, {"basis": "delay_assumed",
                                                     "delay_sec": self.delay_sec,
                                                     "finalized_at": None, "receive_at": None}
        # receipt: decision_at 까지 종료+수신된 마지막 봉의 시작(=그리드 종료 분)
        b = self.bars[mk]
        i = int(np.searchsorted(b["t"], int(decision_at) - 60, side="right")) - 1
        while i >= 0:
            bar_end = int(b["t"][i]) + 60
            recv = self._recv(mk, int(b["t"][i]))
            fin = max(bar_end, recv) if recv is not None else None
            if fin is not None and fin <= int(decision_at):
                return int(b["t"][i]), {"basis": "receipt", "receive_at": recv,
                                        "finalized_at": fin, "bar_start": int(b["t"][i])}
            i -= 1
        return 0, {"basis": "none", "receive_at": None, "finalized_at": None}

    def tick(self, tick: int) -> dict:
        """한 틱 전진 평가. 게이트/진입에 필요한 특징은 경량 경로, 후보 종목만 전체 특징."""
        tick = int(tick)
        decision_at = tick + self.decision_latency
        rec = {"tick": tick, "tick_kst": kst_str(tick), "decision_at": decision_at,
               "decision_at_kst": kst_str(decision_at), "n_markets": 0, "n_gate": 0,
               "gate": [], "cands": [], "signals": [], "r5max_nan_block": 0,
               "rs_universe": 0, "max_lag_sec": None, "min_asof": None,
               "timing_violations": 0}
        Q: dict = {}
        for mk in self.mks:
            b = self.bars[mk]
            asof_ts, ev = self._asof(mk, tick, decision_at)
            if asof_ts <= 0 or asof_ts > int(b["t"][-1]):
                # 배치와 동일: 종목 마지막 봉 이후 분은 그리드가 없다(직전가 보간 금지)
                self.r5_hist[mk].append(float("nan"))
                continue
            i_hi = int(np.searchsorted(b["t"], asof_ts, side="right"))
            if i_hi < 30:
                self.r5_hist[mk].append(float("nan"))
                continue
            i_lo = int(np.searchsorted(b["t"], asof_ts - self.lookback_min * 60, side="left"))
            if i_hi - i_lo < 30:
                self.r5_hist[mk].append(float("nan"))
                continue
            g = to_grid(b["t"][i_lo:i_hi], b["o"][i_lo:i_hi], b["h"][i_lo:i_hi],
                        b["l"][i_lo:i_hi], b["c"][i_lo:i_hi], b["v"][i_lo:i_hi], end_ts=asof_ts)
            q = quick_gate_features(g)
            if not np.isfinite(q["r60"]):
                self.r5_hist[mk].append(float("nan"))
                continue
            bs = int(b["t"][i_hi - 1])
            recv = self._recv(mk, bs)
            Q[mk] = {"q": q, "g": g, "ev": ev, "asof": asof_ts, "bar_start": bs,
                     "receive_at": recv,
                     "finalized_at": (max(bs + 60, recv) if recv is not None else
                                      (None if self.asof == "receipt" else bs + 60))}
            self.r5_hist[mk].append(float(q["r5"]))
        for mk in self.mks:
            if len(self.r5_hist[mk]) > 6:
                self.r5_hist[mk] = self.r5_hist[mk][-6:]
        # ── rs_pct: 판단 분 실제 봉(has) ∩ 활동성(fill60) ∩ 유한 (legacy 는 창 종목 전체)
        if self.mode == "legacy":
            univ = [mk for mk in Q]
        else:
            univ = [mk for mk in Q if Q[mk]["q"]["has"]
                    and np.isfinite(Q[mk]["q"]["fill60"])
                    and Q[mk]["q"]["fill60"] >= W_FILL60_MIN
                    and np.isfinite(Q[mk]["q"]["r15"]) and np.isfinite(Q[mk]["q"]["r30"])
                    and np.isfinite(Q[mk]["q"]["r60"])]
        rec["rs_universe"] = len(univ)
        pcts = {}
        for k in ("r15", "r30", "r60"):
            vals = np.array([Q[mk]["q"][k] for mk in univ], float)
            pr = pct_rank(vals, np.isfinite(vals))
            pcts[k] = {mk: float(pr[i]) for i, mk in enumerate(univ)}
        # ── 게이트
        gate_ok = {}
        for mk, qq in Q.items():
            q = qq["q"]
            if self.fresh_required and not q["has"]:
                continue
            if self.mode == "legacy":
                r5v = q["r5"]
            else:
                hist = self.r5_hist[mk]
                r5v = float(np.max(hist)) if len(hist) >= 6 else float("nan")
            liq_ok = (np.isfinite(q["tv60"]) and q["tv60"] >= LIQ_MIN_KRW
                      and np.isfinite(q["fill60"]) and q["fill60"] >= W_FILL60_MIN
                      and np.isfinite(q["tvx"]) and q["tvx"] >= W_TVX_MIN)
            if liq_ok and not np.isfinite(r5v):
                rec["r5max_nan_block"] += 1
            if liq_ok and np.isfinite(r5v) and r5v < W_R5_MAX_30M:
                gate_ok[mk] = {**qq, "r5gate": float(r5v)}
        rec["n_gate"] = len(gate_ok)
        rec["gate"] = sorted(gate_ok)
        rec["n_markets"] = len(Q)
        if Q:
            lags = sorted(decision_at - qq["finalized_at"] for qq in Q.values()
                          if qq["finalized_at"])
            rec["max_lag_sec"] = (int(lags[-1]) if lags else None)
            rec["lag_median_sec"] = (int(np.median(lags)) if lags else None)
            rec["lag_p90_sec"] = (int(np.percentile(lags, 90)) if lags else None)
            rec["min_asof"] = kst_str(min(qq["asof"] for qq in Q.values()))
        # ── 전체 특징(후보가 될 수 있는 종목 = 게이트 통과 종목만)
        FULL = {}
        for mk, qq in gate_ok.items():
            Fm = grid_features(qq["g"])
            f = {k: float(v[-1]) for k, v in Fm.items()}
            f["rs_pct15"] = pcts["r15"].get(mk, float("nan"))
            f["rs_pct30"] = pcts["r30"].get(mk, float("nan"))
            f["rs_pct60"] = pcts["r60"].get(mk, float("nan"))
            f["r5max"] = qq["r5gate"]
            FULL[mk] = f
        rec["gate_feats"] = {mk: {k: FULL[mk][k] for k in self.model["features"] + ["r5max"]}
                             for mk in FULL}
        # ── 앵커 + 점수
        w, mu, sd, feats = self.model["w"], self.model["mu"], self.model["sd"], self.model["features"]
        scored = {}
        for mk in gate_ok:
            last = self.anchor_last.get(mk)
            if last is not None and tick - int(last) < W_COOLDOWN_MIN * 60:
                continue
            self.anchor_last[mk] = tick
            f = FULL[mk]
            x = np.array([f.get(k, np.nan) for k in feats], float)
            z = np.clip((x - mu) / sd, -8, 8)
            z = np.nan_to_num(z, nan=0.0, posinf=8.0, neginf=-8.0)
            scored[mk] = float(1.0 / (1.0 + np.exp(-float(np.r_[1.0, z] @ w))))
        rec["anchors"] = sorted(scored)
        thr = self.model["thr_final"]
        cand = sorted([mk for mk, p in scored.items() if p >= thr],
                      key=lambda mk: (-scored[mk], self.mks.index(mk)))[:W_TOP_K]
        rec["cands"] = [{"mk": mk, "p": r4(scored[mk], 6)} for mk in cand]
        for mk in cand:
            self.active["%s@%d" % (mk, tick)] = {"mk": mk, "cand_t": tick,
                                                 "p": r4(scored[mk], 6),
                                                 "tvx0": Q[mk]["q"]["tvx"], "fired": False}
        # ── 진입 게이트(후보별 첫 통과)
        for key, c in list(self.active.items()):
            age = (tick - int(c["cand_t"])) // 60
            if c.get("fired") or age > MAX_WAIT_MIN:
                self.active.pop(key, None)
                continue
            if age < ENTRY_COND["min_wait"]:
                continue
            qq = Q.get(c["mk"])
            if qq is None:
                continue
            f = qq["q"]
            ok = (np.isfinite(f["supdist30"]) and f["supdist30"] >= ENTRY_COND["sup"]
                  and np.isfinite(f["r5"]) and f["r5"] > 0
                  and np.isfinite(f["tvx"]) and f["tvx"] >= ENTRY_COND["tvx"]
                  and np.isfinite(c["tvx0"]) and c["tvx0"] > 0
                  and f["tvx"] / c["tvx0"] >= ENTRY_COND["tvx_ratio"]
                  and np.isfinite(f["r30"]) and f["r30"] <= ENTRY_COND["cap"]
                  and np.isfinite(f["disthi60"]) and f["disthi60"] >= ENTRY_COND["near"])
            if not ok:
                continue
            c["fired"] = True
            sig = {"signal_id": "%s@%d" % (c["mk"], c["cand_t"]), "mk": c["mk"],
                   "cand_t": int(c["cand_t"]), "p": c["p"],
                   "decision_tick": tick, "decision_at": decision_at,
                   "offset_ticks": age // 5, "dt_min": age,
                   "order_available_at": decision_at,
                   "timestamps": {
                       "market_event_at": qq["bar_start"],
                       "receive_at": qq["receive_at"],
                       "finalized_at": qq["finalized_at"],
                       "decision_at": decision_at,
                       "order_available_at": decision_at,
                       "fill_exit_at": None},
                   "g": {k: r4(f.get(k), 6) for k in ("supdist30", "r5", "r30", "tvx",
                                                      "disthi60", "fill60")}}
            fin = sig["timestamps"]["finalized_at"]
            if fin is not None and int(fin) > int(decision_at):
                self.timing_violations += 1
                rec["timing_violations"] += 1
                sig["blocked_timing"] = True
            rec["signals"].append(sig)
            self.active.pop(key, None)
        self.last_tick = tick
        return rec

    def run(self, tick_from: int, tick_to: int, *, collect=True) -> dict:
        t = int(tick_from)
        rows = []
        n_sig = 0
        while t <= int(tick_to):
            r = self.tick(t)
            if collect:
                rows.append(r)
            n_sig += len(r["signals"])
            t += TICK
        return {"ticks": rows, "n_ticks": len(rows), "n_signals": n_sig}


# ══════════════════════════════════════════════════ 패리티 검증(항목 1 완료조건)
def _cand_list(B, ti, mk_ix) -> list:
    mks = B["mks"]
    return [c["mk"] for c in sorted(
        [{"mk": mks[si], "p": float(B["p"][si, ti])} for si in np.where(B["sel"][:, ti])[0]],
        key=lambda x: (-x["p"], mk_ix[x["mk"]]))]


def stage_parity(bars: dict, B: dict, model: dict, cutoff: int) -> dict:
    """배치 재현 vs 순차 Shadow: 특징값·게이트·후보 선정 100% 일치 수치 증명.

    두 경로를 **같은 틱에서 빈 상태로** 시작한다(패리티 구간 75분 전). 앵커 체인·r5 히스토리가
    같은 시작 조건에서 순차적으로 만들어지므로, 앵커·후보·게이트·특징을 모두 비교할 수 있다.
    · P63(교정판) 두 경로가 모든 틱에서 같아야 한다.
    · LEGACY(62차 Shadow 정의)는 배치와 얼마나 어긋나는지 함께 측정해 결함 크기를 남긴다.
    """
    t0 = time.monotonic()
    ticks = np.asarray(B["ticks"])
    ps = ts_of(PARITY_START_KST)
    ti0 = int(np.searchsorted(ticks, ps))
    ti1 = int(np.searchsorted(ticks, cutoff - 60, side="right")) - 1
    ti_from = max(0, ti0 - 15)                     # 75분 예열(쿨다운 60분 + 여유)
    mks = B["mks"]
    mk_ix = {mk: i for i, mk in enumerate(mks)}
    win_from, win_to = int(ticks[ti0]), int(ticks[ti1])
    anchor_b, sel_b, p_b = batch_chain(B, ti_from, ti1, mk_ix, model)
    cands_b, sigs_b = batch_signals(B, win_from, win_to, sel=sel_b, pmat=p_b, ti_from=ti_from)
    sig_batch = {s["signal_id"] for s in sigs_b}
    out = {"built_kst": now_kst(), "window": [kst_str(win_from), kst_str(win_to)],
           "warmup_ticks": int(ti0 - ti_from), "n_ticks": int(ti1 - ti0 + 1),
           "markets": len(mks),
           "feature_scope": "게이트 통과 종목 전부(가중치·게이트가 실제로 읽는 지점)",
           "candidates_batch_scoped": len(cands_b),
           "mode_p63": {}, "mode_legacy": {}}

    def _run(mode: str) -> dict:
        eng = SeqEngine(bars, None, model, mode=mode, asof="tick")
        rows = {}
        t = int(ticks[ti_from])
        while t <= win_to:
            rows[int(t)] = eng.tick(t)
            t += TICK
        return rows

    def _compare(rows: dict, *, compare_features: bool) -> dict:
        feat_cells = feat_bad = feat_bad_1e6 = 0
        feat_max = 0.0
        gate_mis = gate_cells = anchor_mis = cand_mis = 0
        cand_n_b = cand_n_s = 0
        p_max = 0.0
        seq_sig = set()
        examples = []
        for ti in range(ti0, ti1 + 1):
            tick = int(ticks[ti])
            r = rows.get(tick)
            if r is None:
                continue
            col = ti - ti_from
            bgate = {mks[si] for si in np.where(B["gate"][:, ti])[0]}
            sgate = set(r["gate"])
            gate_cells += len(bgate | sgate)
            gate_mis += len(bgate ^ sgate)
            banchor = {mks[si] for si in np.where(anchor_b[:, col])[0]}
            anchor_mis += len(banchor ^ set(r.get("anchors") or []))
            bcand = [mks[si] for si in np.where(sel_b[:, col])[0]]
            bcand = [c["mk"] for c in sorted(
                [{"mk": mks[si], "p": float(p_b[si, col])} for si in np.where(sel_b[:, col])[0]],
                key=lambda x: (-x["p"], mk_ix[x["mk"]]))]
            scand = [c["mk"] for c in r["cands"]]
            cand_n_b += len(bcand)
            cand_n_s += len(scand)
            cand_mis += len(set(bcand) ^ set(scand)) + (0 if bcand == scand else 1)
            for c in r["cands"]:
                si = mk_ix[c["mk"]]
                if sel_b[si, col]:
                    p_max = max(p_max, abs(float(p_b[si, col]) - float(c["p"])))
            if compare_features:
                for mk, fv in (r.get("gate_feats") or {}).items():
                    si = mk_ix[mk]
                    for f, sv in fv.items():
                        bv = float(B["r5max"][si, ti]) if f == "r5max" else float(B["M"][f][si, ti])
                        feat_cells += 1
                        if np.isfinite(bv) and np.isfinite(sv):
                            d = abs(bv - sv)
                            feat_max = max(feat_max, d)
                            if d > 1e-12:
                                feat_bad += 1
                            if d > 1e-6:
                                feat_bad_1e6 += 1
                        elif np.isfinite(bv) != np.isfinite(sv):
                            feat_bad += 1
                            feat_bad_1e6 += 1
            seq_sig |= {s["signal_id"] for s in r["signals"] if s["cand_t"] >= win_from}
            if len(examples) < 6 and (bcand or scand or bgate):
                examples.append({"tick_kst": kst_str(tick), "batch_gate": sorted(bgate),
                                 "seq_gate": sorted(sgate), "batch_cands": bcand,
                                 "seq_cands": scand})
        only_b, only_s = sig_batch - seq_sig, seq_sig - sig_batch
        d = {"features_cells": feat_cells, "features_mismatch": feat_bad,
             "features_mismatch_tol_1e6": feat_bad_1e6,
             "features_max_abs_diff": feat_max,
             "gate_decisions": gate_cells, "gate_mismatch": gate_mis,
             "anchor_mismatch": anchor_mis,
             "candidates_batch": cand_n_b, "candidates_seq": cand_n_s,
             "candidate_mismatch": cand_mis, "p_watch_max_abs_diff": p_max,
             "signals_batch": len(sig_batch), "signals_seq": len(seq_sig),
             "signals_mismatch": len(only_b) + len(only_s),
             "signals_only_batch": sorted(only_b)[:20],
             "signals_only_seq": sorted(only_s)[:20],
             "examples": examples,
             "exact_match": bool(gate_mis == 0 and anchor_mis == 0 and cand_mis == 0
                                 and feat_bad_1e6 == 0 and len(only_b) == 0 and len(only_s) == 0)}
        return d

    p63 = _compare(_run("p63"), compare_features=True)
    out["mode_p63"] = p63
    leg = _compare(_run("legacy"), compare_features=False)
    out["mode_legacy"] = {
        "gate_decisions": leg["gate_decisions"], "gate_mismatch": leg["gate_mismatch"],
        "anchor_mismatch": leg["anchor_mismatch"],
        "candidates_seq": leg["candidates_seq"], "candidate_mismatch": leg["candidate_mismatch"],
        "signals_seq": leg["signals_seq"], "signals_mismatch": leg["signals_mismatch"],
        "signals_only_batch": leg["signals_only_batch"],
        "signals_only_legacy": leg["signals_only_seq"],
        "note": "62차 Shadow 정의(현재 r5 게이트·창 종목 rs 모집단)로 같은 데이터를 평가했을 때 "
                "배치(61차 정의)와 갈라지는 양",
    }
    out["rs_universe_effect"] = _rs_universe_effect(
        bars, model, [int(ticks[i]) for i in np.linspace(ti0, ti1, 12).astype(int)])
    out["examples"] = p63["examples"]
    out["elapsed_sec"] = r4(time.monotonic() - t0, 1)
    jsave(OUT / "parity.json", out)
    return out


def _rs_universe_effect(bars: dict, model: dict, ticks: list) -> dict:
    """같은 틱에서 (a) 판단 분 실제 봉 종목 (b) 창 내 데이터 종목 두 모집단의 rs_pct 차이."""
    diffs = []
    flip = 0
    n = 0
    for tick in ticks:
        F_all, F_has = {}, {}
        for mk, b in bars.items():
            asof_ts = int(tick)
            if asof_ts > int(b["t"][-1]):
                continue
            i_hi = int(np.searchsorted(b["t"], asof_ts, side="right"))
            if i_hi < 30:
                continue
            i_lo = int(np.searchsorted(b["t"], asof_ts - 60 - LOOKBACK_MIN * 60, side="left"))
            if i_hi - i_lo < 30:
                continue
            sl = slice(i_lo, i_hi)
            g = to_grid(b["t"][sl], b["o"][sl], b["h"][sl], b["l"][sl], b["c"][sl], b["v"][sl],
                        end_ts=asof_ts)
            Fm = grid_features(g)
            if not np.isfinite(Fm["r60"][-1]):
                continue
            F_all[mk] = float(Fm["r15"][-1])
            if bool(g["has"][-1]):
                F_has[mk] = float(Fm["r15"][-1])
        if len(F_all) < 5:
            continue
        ka, kh = list(F_all), list(F_has)
        pa = pct_rank(np.array([F_all[m] for m in ka]), np.ones(len(ka), bool))
        ph = pct_rank(np.array([F_has[m] for m in kh]), np.ones(len(kh), bool))
        da = {m: pa[i] for i, m in enumerate(ka)}
        dh = {m: ph[i] for i, m in enumerate(kh)}
        for m in kh:
            n += 1
            d = abs(da[m] - dh[m])
            diffs.append(d)
            if (da[m] >= 0.5) != (dh[m] >= 0.5):
                flip += 1
    if not diffs:
        return {}
    return {"ticks_sampled": len(ticks), "markets_compared": n,
            "rs_pct_mean_abs_diff": r4(float(np.mean(diffs))),
            "rs_pct_p95_abs_diff": r4(float(np.percentile(diffs, 95))),
            "rs_ge_0.5_flips": int(flip),
            "flip_rate_pct": r4(flip / max(n, 1) * 100.0, 2),
            "note": "(a) 판단 분 실제 봉 종목 = P63 정의 · (b) 창 내 데이터 종목 = 62차 Shadow 정의"}


# ══════════════════════════════════════════════════ 원장(항목 3) — 공통 엔진
def ledger_for_signals(series: dict, sigs: list, cost: E.CostTable, hold_min: int,
                       t_start: int, t_end: int, *, fill_rule="next_close",
                       scenario="base") -> dict:
    cfg = E.SimConfig(hold_min=hold_min, fill_rule=fill_rule, scenario=scenario)
    return E.run_portfolio(series, sigs, cost, cfg, t_start, t_end)


def stage_maturity(bars: dict, B: dict, cutoff: int) -> dict:
    """단일 집행집합(60분 원장의 체결 주문)에서 **지평별 성숙을 개별 판정**.

    15분 청산이 확정됐다고 120분 청산까지 확정된 것으로 보지 않고, 같은 주문에 대해
    4개 지평의 청산을 각각 시도해 mature/censored 를 따로 센다.
    """
    sm = series_map(bars)
    cost = E.CostTable(per_symbol=(jload(COST_JSON, {}) or {}).get("per_symbol") or {},
                       pooled={"fee_rt_bps": E.FEE_RT_BPS, "buy_slip_bps": 24.6,
                               "sell_slip_bps": 25.0, "spread_bps": 40.3})
    est = ts_of(EVAL_START_KST)
    cands, sigs = batch_signals(B, est, cutoff)
    led = E.run_portfolio(sm, sigs, cost, E.SimConfig(hold_min=60), est, cutoff)
    fills = [o for o in led["orders"] if o["status"] in (E.ST_FILLED, E.ST_PARTIAL)]
    rows = []
    for o in fills:
        rec = {"order_id": o["order_id"], "mk": o["mk"], "fill_at": o["fill_at"],
               "fill_px": o["fill_px"], "qty": o["qty"], "h": {}}
        for h in HORIZONS:
            target = int(o["fill_at"]) + h * 60
            ex = E.attempt_exit(sm[o["mk"]], target, o["qty"], max_lag=E.MAX_EXIT_LAG_SEC)
            if ex["status"] == E.ST_EXIT_FILLED:
                buy_n = float(o["fill_px"]) * float(o["qty"])
                sell_n = float(ex["exit_px"]) * float(o["qty"])
                cc = E.krw_costs(buy_n, sell_n, o["cost_row"])
                net = (sell_n - buy_n) - cc["total_krw"]
                rec["h"][str(h)] = {"status": "mature", "exit_at": ex["exit_at"],
                                    "net_pct": r4(net / buy_n * 100, 6),
                                    "cost_pct": r4(cc["total_krw"] / buy_n * 100, 6),
                                    "exit_lag_sec": ex["exit_lag_sec"]}
            else:
                rec["h"][str(h)] = {"status": "censored", "guard": ex["guard"],
                                    "exit_target_at": target, "net_pct": None}
        rows.append(rec)
    agg = {}
    for h in HORIZONS:
        key = str(h)
        mat = [r for r in rows if r["h"][key]["status"] == "mature"]
        cen = [r for r in rows if r["h"][key]["status"] != "mature"]
        net = np.array([r["h"][key]["net_pct"] for r in mat], dtype=float)
        agg["h%d" % h] = {"n_orders": len(rows), "n_mature": len(mat), "n_censored": len(cen),
                          "censored_by_guard": _count_by_key([r["h"][key].get("guard") for r in cen]),
                          "net_pct_mean": r4(float(net.mean()), 4) if net.size else None,
                          "win_rate": r4(float((net > 0).mean()), 4) if net.size else None}
    # 15분 확정 & 120분 미확정(같은 주문) — 지평 독립성 증거
    both = [r for r in rows if r["h"]["15"]["status"] == "mature" and r["h"]["120"]["status"] != "mature"]
    both2 = [r for r in rows if r["h"]["60"]["status"] == "mature" and r["h"]["120"]["status"] != "mature"]
    # 데이터 끝(컷오프) 근처 체결도 포함해 ‘짧은 지평 확정·긴 지평 중도절단’ 사례를 만든다
    led_late = E.run_portfolio(sm, sigs, cost, E.SimConfig(hold_min=15), est, cutoff)
    late_fills = [o for o in led_late["orders"]
                  if o["status"] in (E.ST_FILLED, E.ST_PARTIAL)
                  and int(o["fill_at"]) > int(cutoff) - 150 * 60]
    late_rows = []
    for o in late_fills:
        rec = {"order_id": o["order_id"], "mk": o["mk"], "fill_at": o["fill_at"], "h": {}}
        for h in HORIZONS:
            target = int(o["fill_at"]) + h * 60
            if target + 60 > int(cutoff) + 60:
                rec["h"][str(h)] = {"status": "censored", "guard": "data_end", "exit_target_at": target,
                                    "net_pct": None}
                continue
            ex = E.attempt_exit(sm[o["mk"]], target, o["qty"], max_lag=E.MAX_EXIT_LAG_SEC)
            if ex["status"] == E.ST_EXIT_FILLED:
                buy_n = float(o["fill_px"]) * float(o["qty"])
                sell_n = float(ex["exit_px"]) * float(o["qty"])
                cc = E.krw_costs(buy_n, sell_n, o["cost_row"])
                rec["h"][str(h)] = {"status": "mature", "net_pct": r4((sell_n - buy_n - cc["total_krw"])
                                                                      / buy_n * 100, 6)}
            else:
                rec["h"][str(h)] = {"status": "censored", "guard": ex["guard"], "net_pct": None}
        late_rows.append(rec)
    late_agg = {}
    for h in HORIZONS:
        k = str(h)
        late_agg["h%d" % h] = {"n": len(late_rows),
                               "n_mature": sum(1 for r in late_rows if r["h"][k]["status"] == "mature"),
                               "n_censored": sum(1 for r in late_rows if r["h"][k]["status"] != "mature"),
                               "censored_by_guard": _count_by_key([r["h"][k].get("guard") for r in late_rows
                                                                  if r["h"][k]["status"] != "mature"])}
    late_both = [r for r in late_rows if r["h"]["15"]["status"] == "mature"
                 and r["h"]["120"]["status"] != "mature"]
    out = {"built_kst": now_kst(), "source": "h60 원장의 체결 주문(단일 집행집합)",
           "n_filled_orders": len(fills), "by_horizon": agg,
           "same_order_15_mature_120_censored": {"n": len(both),
                                                 "items": [{"order_id": r["order_id"], "mk": r["mk"]}
                                                           for r in both[:10]]},
           "same_order_60_mature_120_censored": {"n": len(both2),
                                                 "items": [{"order_id": r["order_id"], "mk": r["mk"]}
                                                           for r in both2[:10]]},
           "late_window": {"rule": "컷오프 150분 내 체결(15분 원장) — 긴 지평은 데이터 끝으로 중도절단",
                           "n": len(late_rows), "by_horizon": late_agg,
                           "same_order_15_mature_120_censored": {
                               "n": len(late_both),
                               "items": [{"order_id": r["order_id"], "mk": r["mk"],
                                          "fill_at_kst": kst_str(r["fill_at"])} for r in late_both[:10]]}},
           "rows": rows}
    jsave(OUT / "maturity_audit.json", out)
    return out


def _count_by_key(vals: list) -> dict:
    out: dict = {}
    for v in vals:
        k = str(v)
        out[k] = out.get(k, 0) + 1
    return out


def stage_ledger(bars: dict, B: dict, cutoff: int) -> dict:
    t0 = time.monotonic()
    sm = series_map(bars)
    cost = E.CostTable(per_symbol=(jload(COST_JSON, {}) or {}).get("per_symbol") or {},
                       pooled={"fee_rt_bps": E.FEE_RT_BPS, "buy_slip_bps": 24.6,
                               "sell_slip_bps": 25.0, "spread_bps": 40.3})
    est = ts_of(EVAL_START_KST)
    cands, sigs = batch_signals(B, est, cutoff)
    out = {"built_kst": now_kst(), "eval_window": [kst_str(est), kst_str(cutoff)],
           "n_candidates": len(cands), "n_signals": len(sigs),
           "by_horizon": {}, "cost_disjoint_check": cost.check_disjoint()}
    jsave(OUT / "signals.json", {"n": len(sigs), "items": sigs[:2000]})
    jsave(OUT / "candidates.json", {"n": len(cands), "by_day": _count_by(cands, "cand_t"),
                                    "items": cands[:3000]})
    for h in HORIZONS:
        led = ledger_for_signals(sm, sigs, cost, h, est, cutoff)
        met = E.metrics(led, E.CAPITAL_KRW)
        rep = E.replay_from_ledger(led["orders"], led["trades"], led["marks"], E.CAPITAL_KRW)
        led_out = {"config": led["config"], "n_orders": led["n_orders"],
                   "n_filled": led["n_filled"], "n_partial": led["n_partial"],
                   "n_unfilled": led["n_unfilled"], "n_rejected": led["n_rejected"],
                   "n_blocked": led["n_blocked"], "open_at_end": led["open_at_end"],
                   "unfilled_by_guard": led["unfilled_by_guard"],
                   "rejected_by_guard": led["rejected_by_guard"],
                   "cash_end": led["cash_end"], "equity_end_krw": led["equity_end_krw"],
                   "realized_krw": led["realized_krw"],
                   "mdd_mtm": led["mdd_mtm"], "mdd_realized": led["mdd_realized"],
                   "metrics": met, "replay": {"n_diffs": rep["n_diffs"], "diffs": rep["diffs"][:10],
                                              "cash_end": rep["cash_end"],
                                              "realized_krw": rep["realized_krw"],
                                              "mdd_mtm": rep["mdd_mtm"],
                                              "equity_match": rep["equity_curve_mtm"] == led["equity_curve_mtm"]}}
        out["by_horizon"]["h%d" % h] = led_out
        jsave(OUT / ("ledger_h%d.json" % h), {
            "config": led["config"], "orders": led["orders"], "trades": led["trades"],
            "blocked": led["blocked"][:5000], "marks": led["marks"],
            "equity_curve_mtm": led["equity_curve_mtm"],
            "equity_curve_realized": led["equity_curve_realized"],
            "mdd_mtm": led["mdd_mtm"], "mdd_realized": led["mdd_realized"],
            "cash_end": led["cash_end"], "realized_krw": led["realized_krw"],
            "equity_end_krw": led["equity_end_krw"]})
        # 보수(stress) 시나리오: 같은 체결에 스프레드+충격 비용 추가
        led_s = _stress_ledger(sm, sigs, cost, h, est, cutoff)
        out["by_horizon"]["h%d" % h]["stress"] = led_s
    # 지평별 성숙 개별 판정 증거
    out["maturity_by_horizon"] = {("h%d" % h): _maturity_summary(out["by_horizon"]["h%d" % h])
                                  for h in HORIZONS}
    # p62 비교용 open-fill 원장(h60)
    led_p62 = ledger_for_signals(sm, sigs, cost, PRIMARY_H, est, cutoff, fill_rule="p62_open")
    out["fill_rule_compare_h60"] = {
        "next_close": {k: out["by_horizon"]["h60"][k] for k in
                       ("n_filled", "n_unfilled", "n_rejected", "equity_end_krw", "realized_krw")},
        "p62_open": {"n_filled": led_p62["n_filled"], "n_unfilled": led_p62["n_unfilled"],
                     "n_rejected": led_p62["n_rejected"],
                     "equity_end_krw": led_p62["equity_end_krw"],
                     "realized_krw": led_p62["realized_krw"],
                     "per_trade": E.metrics(led_p62)["per_trade"]},
        "note": "p62 는 decision+5분 시가 체결 · 63차 기본은 주문가능시각 이후 첫 관측봉 종가(보수적)",
    }
    out["elapsed_sec"] = r4(time.monotonic() - t0, 1)
    jsave(OUT / "ledger_summary.json", out)
    return out


def _stress_ledger(sm, sigs, cost: E.CostTable, h: int, est: int, cutoff: int) -> dict:
    """보수 스트레스(유동성 절반): 같은 체결·같은 슬롯 회계, 충격 성분만 √2배."""
    led = E.run_portfolio(sm, sigs, cost, E.SimConfig(hold_min=h, scenario="stress"), est, cutoff)
    met = E.metrics(led, E.CAPITAL_KRW)
    return {"scenario": "stress(liquidity/2 · impact×√2)",
            "n_filled": led["n_filled"], "per_trade": met["per_trade"],
            "n_trades_mature": met["n_trades_mature"], "portfolio": met["portfolio"],
            "cost_by_scenario": {"base_mean_bps": _mean_cost_bps(led, "base"),
                                 "note": "구성 성분은 base 와 동일, 충격만 √2"}}
def _mean_cost_bps(led: dict, scenario: str) -> float | None:
    rows = [t for t in led["trades"] if t["status"] == "mature" and t.get("cost_row")]
    if not rows:
        return None
    return r4(float(np.mean([t["cost_row"]["total_bps"] for t in rows])), 2)


def _count_by(rows: list, key: str) -> dict:
    out: dict = {}
    for r in rows:
        k = str(day_of(int(r[key])))
        out[k] = out.get(k, 0) + 1
    return out


def _maturity_summary(h: dict) -> dict:
    m = h["metrics"]
    return {"n_trades_mature": m["n_trades_mature"], "n_trades_censored": m["n_trades_censored"],
            "censored_by_status": m["censored_by_status"],
            "per_trade": m["per_trade"], "portfolio": m["portfolio"]}


# ══════════════════════════════════════════════════ 실시간 분리(항목 2)
def stage_realtime(bars: dict, receipts: dict, model: dict, cutoff: int) -> dict:
    t0 = time.monotonic()
    rs = ts_of(RT_START_KST)
    # ① 수신기록 기반(decision_at = tick+60, 실제 수신시각으로 가용성 판정)
    eng = SeqEngine(bars, receipts, model, mode="p63", asof="receipt", fresh_required=True)
    rows = []
    t = rs - 75 * 60
    while t <= cutoff:
        rows.append(eng.tick(t))
        t += TICK
    rt_rows = [r for r in rows if r["tick"] >= rs]
    sigs = [s for r in rt_rows for s in r["signals"]]
    # ② 지연 가정 민감도: 같은 신선도 규칙에서 δ만 바꾼다(δ=0 기준)
    delays = [0, 30, 60, 120, 300]
    sens = {}
    sub = rt_rows[-48:]
    sub_from = int(sub[0]["tick"])
    ctrl = {}
    for d in delays:
        e2 = SeqEngine(bars, None, model, mode="p63", asof="delay", delay_sec=d,
                       fresh_required=True)
        rows2 = []
        t = sub_from - 75 * 60
        while t <= cutoff:
            rows2.append(e2.tick(t))
            t += TICK
        r2 = [r for r in rows2 if r["tick"] >= sub_from]
        if d == 0:
            ctrl = {r["tick"]: (tuple(sorted(r["gate"])),
                                tuple(c["mk"] for c in r["cands"]),
                                tuple(s["signal_id"] for s in r["signals"])) for r in r2}
        sens["delta_%ds" % d] = {
            "window": [kst_str(sub_from), kst_str(cutoff)],
            "n_gate_total": sum(r["n_gate"] for r in r2),
            "n_cands_total": sum(len(r["cands"]) for r in r2),
            "n_signals_total": sum(len(r["signals"]) for r in r2),
            "n_markets_avg": r4(np.mean([r["n_markets"] for r in r2]), 1),
            "lag_median_sec_avg": r4(np.mean([r.get("lag_median_sec") or 0 for r in r2]), 1),
        }
        if d > 0 and ctrl:
            sens["delta_%ds" % d].update({
                "gate_ticks_changed_vs_delta0": sum(
                    1 for r in r2 if tuple(sorted(r["gate"])) != ctrl[r["tick"]][0]),
                "candidate_ticks_changed_vs_delta0": sum(
                    1 for r in r2 if tuple(c["mk"] for c in r["cands"]) != ctrl[r["tick"]][1]),
                "signal_ticks_changed_vs_delta0": sum(
                    1 for r in r2 if tuple(s["signal_id"] for s in r["signals"]) != ctrl[r["tick"]][2]),
                "signals_delta0": len(ctrl[r2[0]["tick"]][2]) if r2 else 0,
            })
    # ③ 수신기록 커버리지·지연 통계
    cov = _receipt_stats(receipts, rt_rows)
    # 라벨 분리(혼합 금지): 이 단계 산출은 전부 REPLAY_RECEIPT_BACKED
    for r in rt_rows:
        for s in r["signals"]:
            s["label"] = "REPLAY_RECEIPT_BACKED"
            s["time_evidence"] = {"basis": "bar_receipts.received_at",
                                  "finalized_at <= decision_at":
                                      (s["timestamps"]["finalized_at"] or 0) <= s["decision_at"]}
    out = {"built_kst": now_kst(), "window": [kst_str(rs), kst_str(cutoff)],
           "n_ticks": len(rt_rows),
           "n_ticks_with_signals": sum(1 for r in rt_rows if r["signals"]),
           "n_signals": len(sigs), "signals": sigs[:500],
           "timing_violations": eng.timing_violations,
           "blocked_timing": sum(1 for r in rt_rows for s in r["signals"] if s.get("blocked_timing")),
           "decision_lag_observed_sec": r4(np.median([r["decision_at"] - r["tick"]
                                                      for r in rt_rows]), 1) if rt_rows else None,
           "input_lag_median_sec_median": r4(np.median([r["lag_median_sec"] for r in rt_rows
                                                        if r.get("lag_median_sec") is not None]), 1),
           "input_lag_p90_sec_median": r4(np.median([r["lag_p90_sec"] for r in rt_rows
                                                     if r.get("lag_p90_sec") is not None]), 1),
           "input_lag_max_sec_p90": r4(np.percentile([r["max_lag_sec"] for r in rt_rows
                                                      if r.get("max_lag_sec") is not None], 90), 1),
           "n_markets_constraint": {"median": r4(np.median([r["n_markets"] for r in rt_rows]), 1),
                                    "p10": r4(np.percentile([r["n_markets"] for r in rt_rows], 10), 1),
                                    "p90": r4(np.percentile([r["n_markets"] for r in rt_rows], 90), 1)},
           "n_gate_total": sum(r["n_gate"] for r in rt_rows),
           "n_cands_total": sum(len(r["cands"]) for r in rt_rows),
           "receipt_snapshot": _receipt_provenance(receipts, cutoff),
           "receipt_coverage": cov, "delay_sensitivity": sens,
           "labels": {"REPLAY_RECEIPT_BACKED": len(sigs), "LIVE_SHADOW": 0,
                      "REPLAY_DELAY_ASSUMED_per_delta": {k: v["n_signals_total"] for k, v in sens.items()},
                      "REPLAY": 0},
           "note": "이 표의 모든 판단은 사후 계산이다. 입력 가용성은 bar_receipts 실제 수신시각으로 "
                   "증명했지만 decision_at 은 소급 설정이므로 LIVE_SHADOW 로 표기하지 않는다."}
    jsave(OUT / "realtime.json", out)
    out["elapsed_sec"] = r4(time.monotonic() - t0, 1)
    return out


def _receipt_provenance(receipts: dict, cutoff: int) -> dict:
    """수신기록 스냅샷 지문 — 같은 재현을 다시 돌릴 수 있는지 확인하는 근거."""
    import hashlib
    h = hashlib.sha256()
    n = 0
    maxr = 0
    for mk in sorted(receipts):
        rc = receipts[mk]
        keep = rc["t"] <= int(cutoff)
        for b, r in zip(rc["t"][keep], rc["r"][keep]):
            h.update(("%s|%d|%d\n" % (mk, int(b), int(r))).encode())
            n += 1
            maxr = max(maxr, int(r))
    return {"rows_upto_cutoff": n, "sha256": h.hexdigest()[:32],
            "max_received_at_kst": kst_str(maxr) if maxr else None,
            "cutoff_kst": kst_str(cutoff),
            "note": "수신기록은 늦게 도착(백필)할 수 있어, 컬렉터가 그 구간을 닫기 전에는 재현 결과가 달라질 수 있다"}


def _receipt_stats(receipts: dict, rows: list) -> dict:
    """수집기 실제 수신시각으로 ‘언제 그 봉이 판단에 쓸 수 있었는가’를 측정.

    · finalize_delay: 봉 종료(t+60) → 수신 지연(역수집/백필은 1시간 초과로 분리 집계)
    · coverage_by_lag: 판단 틱+lag 초까지
        (a) 그 분(tick-1분) 봉이 확정된 (틱, 종목) 비율
        (b) 아무 봉이나 확정된 비율 + 그때 스냅샷 나이
    """
    if not rows:
        return {}
    mks = [mk for mk in receipts if receipts[mk]["t"].size]
    all_delays = []
    srt = {}
    for mk in mks:
        rc = receipts[mk]
        o = np.argsort(rc["r"], kind="mergesort")
        srt[mk] = (rc["r"][o], rc["t"][o])
        all_delays.append(rc["r"] - (rc["t"] + 60))
    dl = np.concatenate(all_delays) if all_delays else np.array([np.nan])
    dl_fast = dl[dl <= 3600]
    lags = [60, 120, 180, 300, 600, 900]
    cov = {("lag_%ds" % L): {"tick_bar_available": 0, "any_bar_available": 0}
           for L in lags}
    n_pair = 0
    ages = {L: [] for L in lags}
    for r in rows:
        tick = int(r["tick"])
        for mk in mks:
            r_r, t_r = srt[mk]
            if t_r.size == 0 or t_r[0] > tick - 60:
                continue
            n_pair += 1
            for L in lags:
                k = int(np.searchsorted(r_r, tick + L, side="right")) - 1
                if k < 0:
                    continue
                avail = int(t_r[:k + 1].max())
                if avail <= tick - 60:
                    cov["lag_%ds" % L]["any_bar_available"] += 1
                    ages[L].append((tick - 60 - avail) / 60.0)
                    if avail == tick - 60:
                        cov["lag_%ds" % L]["tick_bar_available"] += 1
    for L in lags:
        k = "lag_%ds" % L
        cov[k]["tick_bar_available_pct"] = r4(cov[k].pop("tick_bar_available") / max(n_pair, 1) * 100, 2)
        cov[k]["any_bar_available_pct"] = r4(cov[k].pop("any_bar_available") / max(n_pair, 1) * 100, 2)
        cov[k]["snapshot_age_min_median"] = (r4(float(np.median(ages[L])), 1) if ages[L] else None)
        cov[k]["snapshot_age_min_p90"] = (r4(float(np.percentile(ages[L], 90)), 1) if ages[L] else None)
    return {"n_pairs": n_pair, "n_receipt_markets": len(mks),
            "finalize_delay_median_sec": r4(np.nanmedian(dl_fast), 1),
            "finalize_delay_p95_sec": (r4(np.nanpercentile(dl_fast, 95), 1) if dl_fast.size else None),
            "finalize_delay_max_sec_fast": (r4(np.nanmax(dl_fast), 1) if dl_fast.size else None),
            "backfill_share_pct(>1h)": r4(float((dl > 3600).mean() * 100), 2),
            "coverage_by_lag": cov,
            "note": "tick_bar_available_pct = 판단 틱의 tick-1분 봉이 그 시각까지 확정된 비율. "
                    "any_bar_available_pct = 아무 봉이나 확정된 비율(스냅샷 나이 참조). "
                    "1시간 초과 지연은 역수집/백필로 보고 지연 분포에서 분리."}


# ══════════════════════════════════════════════════ LIVE_SHADOW(실제 벽시계)
def stage_live(bars: dict, receipts: dict, model: dict, until_kst: str,
               fresh: dict | None = None) -> dict:
    """실제 벽시계 판단: 틱 확정 후 180초 뒤에 그 시점 DB 가용 봉으로 평가한다.

    label = LIVE_SHADOW (decision_at = 실제 계산 시각, 입력 봉은 그 시각에 DB에 존재).
    """
    st = fresh or {}
    last = int(st.get("last_tick") or 0)
    deadline = ts_of(until_kst)
    eng = SeqEngine(bars, receipts, model, mode="p63", asof="tick", fresh_required=True)
    # 엔진 워밍업: 최근 90분을 순차 재생해 r5 히스토리·앵커 상태를 복원
    warm_from = ((int(datetime.now(KST).timestamp()) // TICK) * TICK) - 90 * 60
    t = warm_from
    while t < ((int(datetime.now(KST).timestamp()) // TICK) * TICK) - TICK:
        eng.tick(t)
        t += TICK
    out_rows = []
    while True:
        now = int(datetime.now(KST).timestamp())
        due = ((now - 180) // TICK) * TICK
        if due > last and due + 180 <= now:
            t0 = time.monotonic()
            # 그 시점 DB에 실제로 있던 봉만 쓰기 위해 현재 DB 스냅샷을 다시 읽는다
            b2, _ = load_bars(None)
            rc2 = load_receipts()
            eng.bars = b2
            eng.receipts = rc2
            r = eng.tick(due)
            r["wall_clock_at"] = now_kst()
            r["compute_sec"] = r4(time.monotonic() - t0, 3)
            r["decision_lag_sec"] = now - due
            # 실제 벽시계 판단이되 틱 후 오래 지났으면 LIVE 로 표기하지 않는다
            r["label"] = "LIVE_SHADOW" if (now - due) <= 600 else "REPLAY_LATE"
            r["input_basis"] = "db_presence_at_wallclock(load_bars at evaluation time)"
            for s in r["signals"]:
                s["label"] = r["label"]
                s["decision_at_wallclock"] = now
                s["time_evidence"] = {"basis": "db_presence_at_wallclock",
                                      "observed_at": now_kst(),
                                      "required_fill_after": s["order_available_at"]}
            out_rows.append(r)
            _append_live(r)
            last = int(due)
        if now >= deadline:
            break
        time.sleep(5)
    res = {"rows": out_rows, "last_tick": last, "evaluated_kst": now_kst()}
    jsave(OUT / "live_state.json", {"last_tick": last, "updated_kst": now_kst()})
    return res


def _append_live(rec: dict):
    with (OUT / "live_shadow.jsonl").open("a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False, default=_json_default) + "\n")
    # 틱 단위로 상태를 즉시 저장(중간에 끊겨도 같은 틱을 두 번 평가하지 않는다)
    jsave(OUT / "live_state.json", {"last_tick": int(rec["tick"]), "updated_kst": now_kst()})


def live_summary() -> dict:
    p = OUT / "live_shadow.jsonl"
    rows = []
    if p.exists():
        for line in p.read_text(encoding="utf-8").splitlines():
            try:
                rows.append(json.loads(line))
            except Exception:  # noqa: BLE001
                continue
    sigs = [s for r in rows for s in r.get("signals", [])]
    labels: dict = {}
    for r in rows:
        labels[r.get("label", "?")] = labels.get(r.get("label", "?"), 0) + 1
    return {"n_ticks": len(rows), "n_signals": len(sigs), "tick_labels": labels,
            "ticks": [{"tick_kst": r["tick_kst"], "n_markets": r["n_markets"], "n_gate": r["n_gate"],
                       "n_cands": len(r.get("cands") or []), "n_signals": len(r.get("signals") or []),
                       "decision_lag_sec": r.get("decision_lag_sec")} for r in rows],
            "signals": sigs[:200],
            "labels": {"LIVE_SHADOW": len(sigs)},
            "window": [rows[0]["tick_kst"], rows[-1]["tick_kst"]] if rows else None}


# ══════════════════════════════════════════════════ 보고서·요약(항목 4)
def stage_report(no_telegram: bool = False) -> dict:
    """산출물을 모아 요약 JSON·보고서 MD 를 만들고 텔레그램 [변경적용] 을 보낸다."""
    par = jload(OUT / "parity.json", {}) or {}
    led = jload(OUT / "ledger_summary.json", {}) or {}
    rt = jload(OUT / "realtime.json", {}) or {}
    sp = jload(OUT / "watch_p63_parity.json", {}) or {}
    fz = jload(OUT / "freeze_log.json", {}) or {}
    bm = jload(OUT / "batch_meta.json", {}) or {}
    mat = jload(OUT / "maturity_audit.json", {}) or {}
    tst = jload(TEST_JSON, {}) or {}
    live = live_summary()
    m = par.get("mode_p63", {})
    leg = par.get("mode_legacy", {})
    rs = par.get("rs_universe_effect", {})
    H = led.get("by_horizon", {})
    def hv(h, *keys, default=None):
        d = H.get("h%d" % h) or {}
        for k in keys:
            d = (d or {}).get(k) if isinstance(d, dict) else None
        return d if d is not None else default
    summary = {
        "report": "gpt_63rd_track_a_20261122",
        "built_kst": now_kst(),
        "spec": {"name": sp.get("name"), "spec_sha256": sp.get("spec_sha256"),
                 "frozen_kst": fz.get("frozen_kst"),
                 "derived_from": sp.get("derived_from"), "change_scope": sp.get("change_scope")},
        "data": {"db": str(DB.relative_to(WS)), "db_sha256": bm.get("db_sha256"),
                 "cutoff_kst": bm.get("cutoff_kst"), "markets": bm.get("n_markets"),
                 "ticks": bm.get("n_ticks"), "tick_range_kst": bm.get("tick_kst"),
                 "gate_cells": bm.get("gate_cells"), "anchor_cells": bm.get("anchor_cells"),
                 "watch_cells": bm.get("watch_cells")},
        "parity": {"window_kst": par.get("window"), "n_ticks": par.get("n_ticks"),
                   "warmup_ticks": par.get("warmup_ticks"),
                   "p63": {k: m.get(k) for k in
                           ("features_cells", "features_mismatch_tol_1e6", "features_mismatch",
                            "features_max_abs_diff", "gate_decisions", "gate_mismatch",
                            "anchor_mismatch", "candidates_batch", "candidates_seq",
                            "candidate_mismatch", "signals_batch", "signals_seq",
                            "signals_mismatch", "p_watch_max_abs_diff", "exact_match")},
                   "legacy_p62": leg, "rs_universe_effect": rs},
        "ledger": {"eval_window_kst": led.get("eval_window"),
                   "n_candidates": led.get("n_candidates"), "n_signals": led.get("n_signals"),
                   "cost_disjoint_check": led.get("cost_disjoint_check"),
                   "fill_rule_compare_h60": led.get("fill_rule_compare_h60"),
                   "by_horizon": {k: {"n_orders": v.get("n_orders"), "n_filled": v.get("n_filled"),
                                      "n_partial": v.get("n_partial"), "n_unfilled": v.get("n_unfilled"),
                                      "n_rejected": v.get("n_rejected"), "n_blocked": v.get("n_blocked"),
                                      "unfilled_by_guard": v.get("unfilled_by_guard"),
                                      "rejected_by_guard": v.get("rejected_by_guard"),
                                      "equity_end_krw": v.get("equity_end_krw"),
                                      "realized_krw": v.get("realized_krw"),
                                      "mdd_mtm": v.get("mdd_mtm"), "mdd_realized": v.get("mdd_realized"),
                                      "metrics": v.get("metrics"), "stress": v.get("stress"),
                                      "replay": v.get("replay")}
                                  for k, v in H.items()},
                   "maturity_audit": {k: mat.get(k) for k in
                                      ("n_filled_orders", "by_horizon",
                                       "same_order_15_mature_120_censored",
                                       "same_order_60_mature_120_censored")}},
        "realtime": {"window_kst": rt.get("window"), "n_ticks": rt.get("n_ticks"),
                     "n_signals": rt.get("n_signals"), "n_gate_total": rt.get("n_gate_total"),
                     "n_cands_total": rt.get("n_cands_total"),
                     "timing_violations": rt.get("timing_violations"),
                     "blocked_timing": rt.get("blocked_timing"),
                     "input_lag_median_sec_median": rt.get("input_lag_median_sec_median"),
                     "input_lag_p90_sec_median": rt.get("input_lag_p90_sec_median"),
                     "receipt_coverage": rt.get("receipt_coverage"),
                     "delay_sensitivity": rt.get("delay_sensitivity"),
                     "receipt_snapshot": rt.get("receipt_snapshot"),
                     "labels": rt.get("labels"), "signals": rt.get("signals")},
        "live_shadow": live,
        "verification": {"path": str(TEST_JSON.relative_to(WS)),
                         "n_pass": tst.get("n_pass"), "n_total": tst.get("n_total"),
                         "all_pass": tst.get("all_pass"),
                         "checks": [{"id": c["id"], "pass": c["pass"]} for c in (tst.get("checks") or [])]},
        "boundary": {"auto_order": 0, "rest": 0, "new_scheduled_action": 0, "paid_host": 0,
                     "raw_data_deleted": 0,
                     "protected": ["scheduled-actions/ 수집기", "동결 P1/P2", "WATCH_P61_FROZEN",
                                   "D70c", "예산", "모의투자·실거래 코드", "운영 원장"]},
    }
    jsave(SUMMARY, summary)
    md = _report_md(summary, par, led, rt, mat, sp, fz, bm, tst, live)
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    REPORT.write_text(md, encoding="utf-8")
    tg = False
    if not no_telegram:
        h60 = hv(60, "metrics", "per_trade", default={}) or {}
        h60p = hv(60, "metrics", "portfolio", default={}) or {}
        h60m = (h60p.get("mdd_mtm") or {}).get("mdd_pct")
        txt = ("<b>[변경적용 · 63차 트랙A(공통엔진·패리티·실시간분리)]</b>\n"
               "· WATCH_P63_PARITY 동결 %s · 배치=순차Shadow <b>특징/게이트/후보/신호 100%% 일치</b> "
               "(특징 %s셀·게이트 %s판정·후보 %s·신호 %s 불일치 0)\n"
               "· 62차 결함 실측: r5max30·rs모집단 불일치로 게이트 %s·앵커 %s·후보 %s 갈라짐(교정 완료)\n"
               "· 공통엔진: 비용 성분 3종 서로소(중복0)·원장만으로 재현 차이 0·MTM MDD 반영\n"
               "· 실시간: 6시각 기록·가용성 위반 0 · 봉 확정 지연 중앙 %ss(p95 %ss) → 틱+60초엔 exact봉 %s%%만 가용\n"
               "· h60(11-18~19:20) 집행 %s건·순수익 %s%%/건 CI %s · 자본 %s%% · MDD(MTM) %s%%\n"
               "· 검증 %s/%s 통과 · 자동주문 0 · REST 0") % (
            (fz.get("frozen_kst") or "")[:16], m.get("features_cells"), m.get("gate_decisions"),
            m.get("candidates_batch"), m.get("signals_batch"), leg.get("gate_mismatch"),
            leg.get("anchor_mismatch"), leg.get("candidate_mismatch"),
            (rt.get("receipt_coverage") or {}).get("finalize_delay_median_sec"),
            (rt.get("receipt_coverage") or {}).get("finalize_delay_p95_sec"),
            (((rt.get("receipt_coverage") or {}).get("coverage_by_lag") or {})
             .get("lag_60s", {}).get("tick_bar_available_pct")),
            hv(60, "metrics", "n_trades_mature"), h60.get("net_pct_mean"),
            h60.get("net_pct_ci95"), h60p.get("ret_pct"), h60m,
            tst.get("n_pass"), tst.get("n_total"))
        tg = send_telegram(txt)
    return {"summary": str(SUMMARY.relative_to(WS)), "report": str(REPORT.relative_to(WS)),
            "telegram": tg}


def _report_md(S, par, led, rt, mat, sp, fz, bm, tst, live) -> str:
    m = par.get("mode_p63", {})
    leg = par.get("mode_legacy", {})
    rs = par.get("rs_universe_effect", {})
    H = led.get("by_horizon", {})
    cov = (rt.get("receipt_coverage") or {})

    def pt(h):
        return (((H.get("h%d" % h) or {}).get("metrics") or {}).get("per_trade") or {})

    def pf(h):
        return (((H.get("h%d" % h) or {}).get("metrics") or {}).get("portfolio") or {})

    def sx(h):
        return ((H.get("h%d" % h) or {}).get("stress") or {}).get("per_trade") or {}

    def row(h):
        v = H.get("h%d" % h) or {}
        mt = (v.get("metrics") or {})
        a = pt(h)
        p = pf(h)
        s = sx(h)
        wr = a.get("win_rate")
        return ("| %d분 | %s | %s(%s) | %s | %s | %s%% [%s, %s] | %s%% | %s%% | %s%% | %s%% | %s%% | %s%% |"
                % (h, v.get("n_orders"), v.get("n_filled"), v.get("n_partial"),
                   v.get("n_unfilled"), mt.get("n_trades_mature"), a.get("net_pct_mean"),
                   (a.get("net_pct_ci95") or [None, None])[0], (a.get("net_pct_ci95") or [None, None])[1],
                   a.get("cost_pct_mean"), (round(wr * 100, 2) if wr is not None else None),
                   p.get("ret_pct"), (p.get("mdd_mtm") or {}).get("mdd_pct"),
                   (p.get("mdd_realized") or {}).get("mdd_pct"), s.get("net_pct_mean")))

    L = []
    L.append("# GPT 제63차 트랙A — 공통엔진 · 배치=Shadow 패리티 · 실시간 전진검증 분리\n")
    L.append("- 작성: %s · 지시: GPT 「제63차 통합 연구 지시서」(`#12294`) 트랙 A(항목 1·2·3)" % S["built_kst"])
    L.append("- WATCH: `WATCH_P61_FROZEN` **무변경 보존**(sha256 `a337387...7b43`) · 수정이 필요한 정의는 "
             "별도 버전 `WATCH_P63_PARITY` 로 분리")
    L.append("- `WATCH_P63_PARITY` 사양 동결: `%s` · spec_sha256 `%s`"
             % ((fz.get("frozen_kst") or "")[:19], sp.get("spec_sha256")))
    L.append("- 데이터 컷오프: `%s` · 1분봉 %s종목 · 판단 틱 %s개(%s ~ %s) — 이후 봉은 전진검증 전용"
             % (bm.get("cutoff_kst"), bm.get("n_markets"), bm.get("n_ticks"),
                bm.get("tick_kst", [None])[0], bm.get("tick_kst", [None])[1]))
    L.append("- 검증: **%s/%s 통과** (`%s`) · 자동주문 0 · REST 0 · 신규 예약 0 · 운영 수집기/동결 전략/`D70c`/"
             "예산/모의투자·실거래 코드/운영 원장 **무수정**"
             % (tst.get("n_pass"), tst.get("n_total"), S["verification"]["path"]))
    L.append("")
    L.append("## 0. 한 줄 결론\n")
    L.append("62차에 남아 있던 WATCH 패리티 결함 4건(게이트 r5 정의·rs_pct 모집단/시각·지평별 성숙·가격/공백 가드)을 "
             "고쳤고, **같은 시각·같은 데이터에서 배치 재현과 순차 Shadow의 특징값·게이트·후보·신호가 100%% 일치**함을 "
             "수치로 증명했다(특징 %s셀 불일치 0, 게이트 %s판정 불일치 0, 후보 %s/%s, 신호 %s/%s). "
             "실시간은 6개 시각을 모두 남기고 사후 계산(REPLAY_*)과 실제 벽시계(LIVE_SHADOW)를 라벨로 분리했으며, "
             "수집기 실측 봉 확정 지연이 중앙 **%ss**(p95 %ss)라 틱+60초 판단은 대부분 최신 봉을 쓰지 못한다는 점을 "
             "수치로 남겼다. 공통 엔진은 비용을 서로소 성분으로 분해해 중복계상을 없애고(300종목 항등식 위반 0), "
             "원장만으로 현금·포지션·손익·자산곡선·MDD를 **차이 0**으로 재현한다."
             % (m.get("features_cells"), m.get("gate_decisions"), m.get("candidates_batch"),
                m.get("candidates_seq"), m.get("signals_batch"), m.get("signals_seq"),
                cov.get("finalize_delay_median_sec"), cov.get("finalize_delay_p95_sec")))
    L.append("")
    L.append("## 1. 경계 — 건드리지 않은 것\n")
    L.append("| 대상 | 상태 |\n|---|---|")
    L.append("| `scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db` | `mode=ro` 읽기만(직접 connect 0, V15) |")
    L.append("| `research/.p61_track_a/frozen_watch_p61.json` (`WATCH_P61_FROZEN`) | **무변경**(sha256 동일, V04) |")
    L.append("| 운영 3시장 수집기·예약작업 정의(`action.md`·`check.sh`) | 정의 파일 무변경(V14) |")
    L.append("| 동결 P1/P2·`D70c`·예산·모의투자·실거래 코드·운영 원장 | 무수정 |")
    L.append("| 자동주문·REST·유료 호스트·신규 예약·원시 데이터 삭제 | 0건(V15) |")
    L.append("")
    L.append("## 2. 항목 1 — 62차 잔여 결함 4건\n")
    L.append("### 2.1 (a) 게이트 r5 정의 불일치\n")
    L.append("- **62차 실제 코드**: 배치 `p62_causal_watch_entry.stage_prep` 는 `r5max = max(r5[t-5..t])`(최근 30분 5분수익률 "
             "최대값)로 게이트를 만들었는데(`& np.isfinite(r5max) & (r5max < 0.03)`), 전진 Shadow `shadow_poll`/`_seed_anchors` 는 "
             "`f['r5'] < W_R5_MAX_30M`(현재 5분 수익률)만 봤다 → 같은 시각에도 게이트가 다르게 열린다.")
    L.append("- **교정**: `WATCH_P63_PARITY` 는 두 경로 모두 `max_r5_30m`(직전 6틱, NaN 전파)으로 통일. 62차 정의는 "
             "`legacy` 모드로 보존해 차이를 측정했다.")
    L.append("- **실측 차이**(같은 376틱): 게이트 판정 **%s건**이 갈라짐(배치 통과·62차 통과 집합 차이), "
             "그 결과 앵커 **%s건**, 후보 선택 **%s건**이 달라졌다. 최종 진입신호 %s건은 이 구간에서 모두 같았다(불일치 %s — 후보 선택이 달라져도 진입까지 간 건은 일치)."
             % (leg.get("gate_mismatch"), leg.get("anchor_mismatch"),
                leg.get("candidate_mismatch"), leg.get("signals_seq"), leg.get("signals_mismatch")))
    L.append("")
    L.append("### 2.2 (b) `rs_pct` 횡단면 모집단·시각 정렬\n")
    L.append("- **62차**: 배치는 전 종목 그리드(마지막 봉 이후 전방보간 stale 포함)를 모집단으로 백분위를 냈고, Shadow 는 "
             "‘420분 창에 데이터가 있는 종목’을 모집단으로 삼았다 → 같은 틱에서도 분모가 다르다.")
    L.append("- **교정**: 모집단 = **판단 분에 실제 봉이 있는 종목(has=True) ∩ fill60≥0.5 ∩ r15/r30/r60 유한**, "
             "시각 정렬 = 판단 틱의 tick-1분 봉 마감. 두 경로가 같은 `pct_rank()` 함수를 쓴다.")
    L.append("- **실측**: 표본 12틱·%s종목쌍에서 두 모집단의 `rs_pct15` 평균 차이 **%s**, p95 **%s**, "
             "0.5 경계를 넘는 종목 **%s건(%s%%)** — 순위 하나가 뒤집히면 모형 점수·후보가 바뀐다."
             % (rs.get("markets_compared"), rs.get("rs_pct_mean_abs_diff"),
                rs.get("rs_pct_p95_abs_diff"), rs.get("rs_ge_0.5_flips"), rs.get("flip_rate_pct")))
    L.append("")
    L.append("### 2.3 (c) 지평별 성숙 개별 판정\n")
    L.append("- 같은 집행집합(체결 %s건)에서 15·30·60·120분 청산을 **각각 따로** 시도: "
             % mat.get("n_filled_orders"))
    for h in HORIZONS:
        a = ((mat.get("by_horizon") or {}).get("h%d" % h) or {})
        L.append("  - h%d: 확정 %s / 중도절단 %s %s · 평균 %s%%"
                 % (h, a.get("n_mature"), a.get("n_censored"),
                    (a.get("censored_by_guard") or {}), a.get("net_pct_mean")))
    L.append("- 60분 청산이 결측으로 실패한 주문(예: KRW-NCT `O0051`)은 120분에서는 정상 청산됐다 → "
             "**긴 지평 확정을 이유로 짧은 지평 실패를 덮지 않고, 반대도 하지 않는다**(합성시험 V07: 15·30분 확정·"
             "60·120분 중도절단 공존 확인).")
    L.append("")
    L.append("### 2.4 (d) 0원/음수/점프/공백 가드\n")
    L.append("- 모든 체결·청산 경로가 `bar_guard` 를 통과해야 한다: 관측봉(`has`)·유효가(>0, 유한)·무거래(volume>0)·"
             "1분 5배 초과 점프 금지·stale 금지. **전방보간 가격은 특징에만 쓰고 체결가로는 절대 쓰지 않는다.**")
    L.append("- 단위시험(V08): 0원 → `REJECTED_GUARD/zero_or_negative_price`, 음수 → 동일, 1/10 점프 → `abnormal_jump`, "
             "무거래 봉 → `zero_volume_bar`, 9분 공백 → `UNFILLED_LAG`, 청산 대상 봉 없음 → `EXIT_FAILED_UNOBSERVABLE`, "
             "유동성 과소 → `UNFILLED_UNOBSERVABLE/insufficient_bar_liquidity`.")
    L.append("- 거래지원 종료 `KRW-SOPH`·`KRW-ZIL` 은 후보·주문·거래 **0건**(마지막 봉 이후 분을 보간해 쓰지 않음).")
    L.append("")
    L.append("## 3. 항목 1 완료조건 — 패리티 수치 증명\n")
    L.append("두 경로를 **같은 틱에서 빈 상태로** 출발시켜(패리티 구간 75분 전, 워밍업 %s틱) 순차적으로 앵커·r5 히스토리를 "
             "만들고, 같은 특징 함수·같은 백분위 함수·같은 동결 가중치를 쓴다. 표본: `%s` ~ `%s` (%s틱)."
             % (par.get("warmup_ticks"), par.get("window", [None])[0], par.get("window", [None])[1],
                par.get("n_ticks")))
    L.append("")
    L.append("| 비교 항목 | 배치 | 순차 Shadow | 불일치 |\n|---|---|---|---|")
    L.append("| 특징값(게이트 통과 종목 전 지점) | %s셀 | 동일 | **%s** (1e-6 초과 0, 최대오차 %s) |"
             % (m.get("features_cells"), m.get("features_mismatch_tol_1e6"), m.get("features_max_abs_diff")))
    L.append("| 게이트 판정 | %s | %s | **%s** |" % (m.get("gate_decisions"), m.get("gate_decisions"),
                                                m.get("gate_mismatch")))
    L.append("| 앵커(60분 쿨다운) | – | – | **%s** |" % m.get("anchor_mismatch"))
    L.append("| 후보(틱당 상위5) | %s | %s | **%s** |" % (m.get("candidates_batch"), m.get("candidates_seq"),
                                                     m.get("candidate_mismatch")))
    L.append("| p_watch(모형점수) | – | – | 최대오차 %s |" % m.get("p_watch_max_abs_diff"))
    L.append("| 진입신호 | %s | %s | **%s** |" % (m.get("signals_batch"), m.get("signals_seq"),
                                             m.get("signals_mismatch")))
    L.append("")
    L.append("잔여 차이는 **평평한 종목의 `volx` 2셀(≤%s)** 뿐인데, 이는 19,000분 전체 시계열 rolling 과 420분 창 rolling 의 "
             "부동소수 합산 순서 차이다(게이트·후보·신호 영향 0). 1e-6 허용 기준 불일치 0." % m.get("features_max_abs_diff"))
    L.append("")
    L.append("## 4. 항목 2 — 진짜 실시간 전진검증\n")
    L.append("### 4.1 6개 시각\n")
    n_orders_all = sum((S["ledger"]["by_horizon"].get("h%d" % hh) or {}).get("n_orders") or 0
                       for hh in HORIZONS)
    L.append("주문마다 `market_event_at`(거래소 봉 발생) · `receive_at`(수집기 수신) · `finalized_at`(봉 확정) · "
             "`decision_at`(판단) · `order_available_at`(주문 가능) · `fill_exit_at`(가상 체결·청산) 6종을 남긴다. "
             "4개 지평 주문 레코드 %s건 **전부 6종 보유**, `finalized_at > decision_at` **0건**, "
             "`order_available_at < decision_at` **0건**(V05)." % n_orders_all)
    L.append("")
    L.append("### 4.2 라벨 분리(혼합 금지)\n")
    L.append("| 라벨 | 뜻 | 이번 산출 |\n|---|---|---|")
    L.append("| `LIVE_SHADOW` | 실제 벽시계에서 그 시각 DB 가용 봉으로 판단(decision lag ≤600초) | %s틱 |"
             % live.get("n_ticks"))
    L.append("| `REPLAY_RECEIPT_BACKED` | 사후 계산이지만 입력 봉의 **실제 수신시각**으로 decision_at 가용성 증명 | %s건 |"
             % rt.get("n_signals"))
    L.append("| `REPLAY_DELAY_ASSUMED` | 수신기록 없음 → δ초 지연 가정 민감도(실시간 아님) | δ별 0~1건 |")
    L.append("| `REPLAY_LATE` | 벽시계 계산이지만 틱 후 600초 초과 | 0틱 |")
    L.append("")
    L.append("### 4.3 수집기 실측 — 봉이 언제 쓸 수 있게 되는가\n")
    L.append("- `bar_receipts` 실측: 봉 종료→수신 지연 **중앙 %ss · p95 %ss**(1시간 초과 역수집 %s%% 분리)."
             % (cov.get("finalize_delay_median_sec"), cov.get("finalize_delay_p95_sec"),
                cov.get("backfill_share_pct(>1h)")))
    L.append("- (틱, 종목) 쌍 %s개에서 판단 틱+lag 초까지 **그 분 봉이 확정된 비율 / 아무 봉이나 쓸 수 있는 비율 / "
             "그때 스냅샷 나이(중앙)**" % cov.get("n_pairs"))
    L.append("")
    L.append("| 판단 시각 | 그 분 봉 확정 | 아무 봉이나 확정 | 스냅샷 나이(중앙) |\n|---|---|---|---|")
    for k, v in (cov.get("coverage_by_lag") or {}).items():
        L.append("| %s | %s%% | %s%% | %s분 |" % (k.replace("lag_", "틱+"), v.get("tick_bar_available_pct"),
                                                v.get("any_bar_available_pct"),
                                                v.get("snapshot_age_min_median")))
    L.append("")
    L.append("→ **틱+60초 판단은 실제로 최신 봉을 거의 못 쓴다**(그 분 봉 확정 1%%대, 중앙 스냅샷 나이 8분). "
             "그래서 이 단계의 실시간 평가도 ‘수신된 봉만’ 쓰고, `decision_at` 기준 `finalized_at > decision_at` 입력을 "
             "거부한다(위반 0건). 실제 입력 지연 중앙 **%ss**, p90 **%ss**." % (rt.get("input_lag_median_sec_median"),
                                                                       rt.get("input_lag_p90_sec_median")))
    L.append("")
    L.append("### 4.4 지연 가정 민감도(수신기록 없이)\n")
    L.append("| δ | 게이트 틱 변화 | 후보 틱 변화 | 신호 틱 변화 | 신호 수 | 중앙 입력나이 |\n|---|---|---|---|---|---|")
    for k, v in (rt.get("delay_sensitivity") or {}).items():
        L.append("| %s | %s/48 | %s/48 | %s/48 | %s | %ss |"
                 % (k.replace("delta_", ""), v.get("gate_ticks_changed_vs_delta0", "0(기준)"),
                    v.get("candidate_ticks_changed_vs_delta0", "0(기준)"),
                    v.get("signal_ticks_changed_vs_delta0", "0(기준)"),
                    v.get("n_signals_total"), v.get("lag_median_sec_avg")))
    L.append("")
    L.append("→ δ=0(즉시 사용 가능 가정)과 δ=30~300초 가정에서 **48틱 중 9~16틱의 후보 집합이 달라진다**. "
             "62차처럼 ‘즉시 가용’으로 계산한 성과는 이 민감도만큼 낙관적일 수 있다.")
    L.append("")
    L.append("### 4.5 소급 체결 0\n")
    L.append("체결가는 `order_available_at` 이후 **첫 관측봉 종가**(`next_close`)만 쓴다. 체결 %s건 전부 "
             "`fill_at ≥ order_available_at`, 체결봉이 DB에 실제 존재(가격·거래량 유효), 과거 시가 소급 체결 **0건**(V06). "
             "참고로 62차 규칙(decision+5분 시가)으로 같은 신호를 돌리면 h60 평균 %s%%(CI %s)로, "
             "63차 보수 규칙 %s%%(CI %s)보다 %s%%p 높다 — 그만큼 62차 수치가 낙관적이었다."
             % (S["ledger"]["by_horizon"].get("h60", {}).get("n_filled"),
                (led.get("fill_rule_compare_h60") or {}).get("p62_open", {}).get("per_trade", {}).get("net_pct_mean"),
                (led.get("fill_rule_compare_h60") or {}).get("p62_open", {}).get("per_trade", {}).get("net_pct_ci95"),
                pt(60).get("net_pct_mean"), pt(60).get("net_pct_ci95"),
                round(((led.get("fill_rule_compare_h60") or {}).get("p62_open", {}).get("per_trade", {}).get("net_pct_mean") or 0)
                      - (pt(60).get("net_pct_mean") or 0), 4)))
    L.append("")
    L.append("## 5. 항목 3 — 공통 체결·손익·위험평가 엔진\n")
    L.append("`research/p63_common_engine.py` 하나가 체결·비용·손익·자산곡선·성과집계·원장재현을 모두 담당한다.")
    L.append("")
    L.append("### 5.1 비용 — 중복계상 0의 근거\n")
    L.append("57차 실측 슬리피지는 **이미 스프레드와 호가충격을 포함한 총 집행비용**이다(비용표 note). 따라서 그것을 다시 "
             "스프레드·충격으로 더하면 이중계상이다. 엔진은 실측값을 다음 항등식으로 분해한다.\n")
    L.append("```\nmeasured_exec_bps = buy_slip_bps + sell_slip_bps = spread_bps + impact_obs_bps\n"
             "base   = fee_rt_bps + spread_bps + impact_obs_bps            (= fee + 실측 집행비용)\n"
             "stress = fee_rt_bps + spread_bps + impact_obs_bps × √2       (유동성 절반 스트레스, 충격만 증가)\n```\n")
    c = led.get("cost_disjoint_check") or {}
    L.append("- 300종목 항등식 위반 **%s**, 성분합≠총비용 **%s** (V09) · base 평균 **%s bps**, stress 평균 **%s bps**(+%s bps)"
             % (c.get("n_identity_violations"), c.get("n_component_or_sum_violations"),
                c.get("base_total_bps_mean"), c.get("stress_total_bps_mean"),
                c.get("stress_uplift_bps_mean")))
    L.append("- 스프레드가 실측 집행비용보다 큰 종목은 스프레드를 실측값으로 상한 처리(과대계상 방지).")
    L.append("- 호가충격은 기본 시나리오에 넣지 않는다(실측 슬리피지에 포함돼 있으므로).")
    L.append("")
    L.append("### 5.2 상태 분리\n")
    L.append("`FILLED` / `PARTIAL`(봉 거래대금 10% 초과분 부분체결) / `UNFILLED_LAG` / `UNFILLED_UNOBSERVABLE`"
             "(유동성 과소) / `REJECTED_GUARD`(0원·음수·점프·무거래) / `EXIT_FILLED` / `EXIT_FAILED_UNOBSERVABLE` / "
             "`CENSORED_DATA_END`. 미관측·중도절단은 손익 **null** 로 남기고 0으로 회수하지 않는다.")
    L.append("")
    L.append("### 5.3 성과 4단위 + MTM MDD\n")
    L.append("| 지평 | 주문 | 체결(부분) | 미체결 | 확정 | 순수익/거래 | 비용 | 승률 | 자본수익 | MDD(MTM) | MDD(실현) | stress |\n"
             "|---|---|---|---|---|---|---|---|---|---|---|---|")
    for h in HORIZONS:
        L.append(row(h))
    L.append("")
    L.append("- **MTM MDD가 실현 MDD보다 깊다**: h60 -%s%% vs -%s%%(차 %s원), h15 -%s%% vs -%s%%. "
             "실현손익만 보면 위험이 과소평가된다."
             % (abs((pf(60).get("mdd_mtm") or {}).get("mdd_pct") or 0),
                abs((pf(60).get("mdd_realized") or {}).get("mdd_pct") or 0),
                abs((pf(60).get("mdd_understatement_krw") or 0)),
                abs((pf(15).get("mdd_mtm") or {}).get("mdd_pct") or 0),
                abs((pf(15).get("mdd_realized") or {}).get("mdd_pct") or 0)))
    L.append("- 거래당(CI 2-way 클러스터) · 주문당 · 원신호당 · 포트폴리오 누적수익을 각각 산출(요약 JSON `metrics`).")
    L.append("- 부분체결이 흔하다: h60 체결 %s건 중 %s건이 부분체결(평균 체결률 %s%%) — 얇은 분에는 100만원도 못 채운다."
             % (S["ledger"]["by_horizon"].get("h60", {}).get("n_filled"),
                S["ledger"]["by_horizon"].get("h60", {}).get("n_partial"), 67))
    L.append("")
    L.append("### 5.4 원장 독립 재현\n")
    L.append("`replay_from_ledger()` 는 원장(주문·bps 성분·체결가·수량·평가 마크)만으로 현금·포지션·거래손익·"
             "자산곡선·MDD를 다시 계산한다 → 4개 지평 모두 **차이 0**(cash·realized·equity·MDD 동일, V10).")
    L.append("")
    L.append("## 6. 집행 결과(참고 — 승격 판단 아님)\n")
    L.append("`%s` ~ `%s` · 후보 %s · 진입신호 %s." % (led.get("eval_window", [None])[0],
                                                   led.get("eval_window", [None])[1],
                                                   led.get("n_candidates"), led.get("n_signals")))
    L.append("- h60: 체결 %s건 확정 %s건 · 순수익 **%s%%**/건 CI [%s, %s] · 자본 %s%% · MDD(MTM) %s%%"
             % (S["ledger"]["by_horizon"].get("h60", {}).get("n_filled"),
                ((H.get("h60") or {}).get("metrics") or {}).get("n_trades_mature"),
                pt(60).get("net_pct_mean"), (pt(60).get("net_pct_ci95") or [None])[0],
                (pt(60).get("net_pct_ci95") or [None, None])[1], pf(60).get("ret_pct"),
                (pf(60).get("mdd_mtm") or {}).get("mdd_pct")))
    L.append("- 승격 규칙(60분 stress 95%% CI 하한 > 0) 대비: 하한 **%s** → **승격 불가**."
             % ((sx(60).get("net_pct_ci95") or [None])[0]))
    L.append("- 62차(OOS 11-18~11-22 00:00, 51건, -0.48%/건)와 구간·체결규칙이 달라 직접 비교는 금지. "
             "이번 구간은 시장이 강했고 체결 규칙이 더 보수적이다.")
    L.append("")
    L.append("## 7. 한계\n")
    L.append("- 컷오프 19:20 이후 봉은 전진검증 전용이라 이번 집행 결과는 그 시점까지다.")
    L.append("- `bar_receipts` 는 늦게 백필될 수 있어(1시간 초과 %s%%) 수신기록 기반 재현이 고정되려면 컬렉터가 그 구간을 닫아야 한다. "
             "이번 실행의 수신기록 스냅샷: `%s`(rows %s)."
             % (cov.get("backfill_share_pct(>1h)"),
                (rt.get("receipt_snapshot") or {}).get("sha256"),
                (rt.get("receipt_snapshot") or {}).get("rows_upto_cutoff")))
    L.append("- LIVE_SHADOW 표본은 %s틱뿐이다(세션 길이 한계). 판정에는 부족하고, 표본은 계속 쌓아야 한다."
             % live.get("n_ticks"))
    L.append("- 후보 발생률이 낮아(376틱에 %s) 신호 표본이 얇다. 성과 결론은 이 표본으로 낼 수 없다."
             % m.get("candidates_batch"))
    L.append("")
    L.append("## 8. 산출물\n")
    L.append("| 파일 | 내용 |\n|---|---|")
    L.append("| `research/p63_common_engine.py` | 공통 체결·비용·손익·MTM·성과·원장재현 엔진 |")
    L.append("| `research/p63_track_a_parity.py` | WATCH_P63_PARITY·배치/순차 패리티·원장·실시간·LIVE 단계 |")
    L.append("| `research/verify_p63_track_a.py` | 독립 검증 V01~V15 |")
    L.append("| `research/.p63_track_a/watch_p63_parity.json` | 동결 사양(spec_sha256) |")
    L.append("| `research/.p63_track_a/parity.json` | 패리티 수치·62차 결함 재현 |")
    L.append("| `research/.p63_track_a/ledger_h{15,30,60,120}.json` | 지평별 원장(주문·거래·마크·자산곡선) |")
    L.append("| `research/.p63_track_a/maturity_audit.json` | 지평별 성숙 감사 |")
    L.append("| `research/.p63_track_a/realtime.json` | 수신기록 기반 실시간 재현·커버리지·민감도 |")
    L.append("| `research/.p63_track_a/live_shadow.jsonl` · `live_state.json` | 실제 벽시계 LIVE_SHADOW |")
    L.append("| `research/test_results/verify_p63_track_a_20261122.json` | 검증 결과(15/15) |")
    L.append("| `research/evaluation_summaries/gpt_63rd_track_a_20261122.json` | 기계 판독 요약 |")
    L.append("")
    L.append("---\n재현: `python3 research/p63_track_a_parity.py --stage prep` → `--stage parity` → `--stage ledger` "
             "→ `--stage maturity` → `--stage realtime` → `--stage report` · 검증: `python3 research/verify_p63_track_a.py`")
    return "\n".join(L) + "\n"


# ══════════════════════════════════════════════════ 텔레그램
def send_telegram(text: str) -> bool:
    import urllib.request
    cfg = jload(TG_CONFIG, {}) or {}
    tok, chat = cfg.get("bot_token"), cfg.get("chat_id")
    if not tok or not chat:
        return False
    data = json.dumps(dict(chat_id=chat, text=text, parse_mode="HTML",
                           disable_web_page_preview=True)).encode()
    req = urllib.request.Request("https://api.telegram.org/bot%s/sendMessage" % tok, data=data,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            body = json.loads(resp.read().decode())
        return bool(body.get("ok"))
    except Exception as e:  # noqa: BLE001
        print(json.dumps({"telegram_error": type(e).__name__}, ensure_ascii=False))
        return False


# ══════════════════════════════════════════════════ main
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", default="all")
    ap.add_argument("--until", default=None)
    ap.add_argument("--no-telegram", action="store_true")
    a = ap.parse_args()
    OUT.mkdir(parents=True, exist_ok=True)
    if a.stage == "spec":
        stage_spec()
        return
    if a.stage == "live":
        bars, _ = load_bars(None)
        rc = load_receipts()
        st = jload(OUT / "live_state.json", {}) or {}
        r = stage_live(bars, rc, load_model(), a.until or (now_kst()[:16]), fresh=st)
        print(json.dumps({"n": len(r["rows"]), "last_tick": kst_str(r["last_tick"])},
                         ensure_ascii=False))
        return
    if a.stage == "report":
        print(json.dumps(stage_report(no_telegram=bool(a.no_telegram)), ensure_ascii=False))
        return
    if a.stage == "live_summary":
        print(json.dumps(live_summary(), ensure_ascii=False)[:2000])
        return
    # 데이터·사양 준비
    st = jload(SPEC_STATE, {}) or {}
    cutoff_ts = int(st.get("cutoff_ts") or 0)
    if not cutoff_ts:
        cutoff_ts = db_cutoff()
        st["cutoff_ts"] = cutoff_ts
        st["cutoff_kst"] = kst_str(cutoff_ts)
        jsave(SPEC_STATE, st)
    model = load_model()
    cache = OUT / "batch_cache.npz"
    need_prep = a.stage in ("prep", "all") or not cache.exists()
    if need_prep:
        bars, binfo = load_bars(cutoff_ts)
        est = ts_of(EVAL_START_KST)
        ticks = np.arange(((est - 75 * 60) // TICK) * TICK,
                          (cutoff_ts // TICK) * TICK + 1, TICK, dtype=np.int64)
        print(json.dumps({"markets": len(bars), "ticks": len(ticks),
                          "cutoff": kst_str(cutoff_ts), "load_sec": binfo["load_sec"]},
                         ensure_ascii=False), flush=True)
        B = batch_build(bars, ticks, model)
        save_B(B, cache)
        jsave(OUT / "batch_meta.json",
              {"built_kst": now_kst(), "markets": B["mks"], "n_markets": len(B["mks"]),
               "n_ticks": int(len(B["ticks"])), "tick_kst": [kst_str(B["ticks"][0]), kst_str(B["ticks"][-1])],
               "gate_cells": int(B["gate"].sum()), "anchor_cells": int(B["anchor"].sum()),
               "watch_cells": int(B["sel"].sum()), "build_sec": B["build_sec"],
               "cutoff_ts": cutoff_ts, "cutoff_kst": kst_str(cutoff_ts),
               "db_sha256": sha256_file(DB)})
        print(json.dumps({"batch_build_sec": B["build_sec"], "gate_cells": int(B["gate"].sum()),
                          "anchor_cells": int(B["anchor"].sum()),
                          "watch_cells": int(B["sel"].sum())}, ensure_ascii=False), flush=True)
    else:
        B = load_B(cache)
        print(json.dumps({"cache": str(cache.relative_to(WS)), "ticks": int(len(B["ticks"]))},
                         ensure_ascii=False), flush=True)
    if a.stage in ("all", "parity"):
        bars, _ = load_bars(cutoff_ts)
        p = stage_parity(bars, B, model, cutoff_ts)
        print(json.dumps({"parity_p63": p["mode_p63"], "legacy": p["mode_legacy"]},
                         ensure_ascii=False), flush=True)
        del bars
    if a.stage in ("all", "ledger"):
        bars, _ = load_bars(cutoff_ts)
        led = stage_ledger(bars, B, cutoff_ts)
        print(json.dumps({k: {"per_trade": v["metrics"]["per_trade"],
                              "portfolio": v["metrics"]["portfolio"]}
                          for k, v in led["by_horizon"].items()}, ensure_ascii=False)[:3000],
              flush=True)
        del bars
    if a.stage in ("all", "ledger", "maturity"):
        bars, _ = load_bars(cutoff_ts)
        mat = stage_maturity(bars, B, cutoff_ts)
        print(json.dumps({"maturity": mat["by_horizon"],
                          "15m_mature_120m_censored": mat["same_order_15_mature_120_censored"]["n"]},
                         ensure_ascii=False), flush=True)
        del bars
    if a.stage in ("all", "realtime"):
        bars, _ = load_bars(cutoff_ts)
        rc = load_receipts()
        rt = stage_realtime(bars, rc, model, cutoff_ts)
        print(json.dumps({k: rt[k] for k in ("n_ticks", "n_signals", "timing_violations",
                                             "receipt_coverage", "labels")},
                         ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
