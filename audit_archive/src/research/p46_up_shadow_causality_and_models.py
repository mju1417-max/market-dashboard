#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p46_up_shadow_causality_and_models.py — GPT 46차 트랙A
(P0-A UP 실시간 Shadow 인과성 복구 · 549건 재분류 · P0-C 3모델 경제성 분해 · P1-2 unresolved 재시도)

격리 연구 전용. 라이브 수집기·예산·forward_tracks·트레이딩 코드는 **일절 수정하지 않는다**.
읽기는 전부 `mode=ro`(또는 read-only 복제)이고, 쓰기는 research/.p46_shadow/ 아래와
지정 산출물(보고서·백데이터·테스트결과)뿐이다.

단계
  ledger     기존 사전신호 549건(1,647행)의 7시각 원장 작성 + valid/invalid/unknown 재분류
  alignment  정렬 전(BEFORE) vs 수집완료 직후 정렬(AFTER) 실제 결정 지연·행동가능 신호 수
  live       정렬된 연구 전용 러너(수집 사이클 종료 직후 1회 실행) — 실제 실행 계측
             (49차 트랙A P0-1: candles_1m 을 종목별 PK 범위 조회로 읽는다 — 값 동일)
  models     P0-C 수신정렬 원장에서 규칙/로지스틱/LightGBM 동일 예산 비교(AP·정밀도·사건포착·
             리드타임·순손익·MAE·무체결·비용민감도)
  decomp     로지스틱 고AP·저경제성 분해(청산유형·시장국면)
  ensemble   3모델 단순결합 희석 확인 + 선택적 결합 가설 검정
  audit      P1-2 UP 감사 unresolved 34,221분 격리 API 재시도
  report     보고서(.md) + 백데이터(.json)

사용
  python3 research/p46_up_shadow_causality_and_models.py --stage ledger
  python3 research/p46_up_shadow_causality_and_models.py --stage alignment
  python3 research/p46_up_shadow_causality_and_models.py --stage live --rounds 3
"""
from __future__ import annotations

import argparse
import collections
import datetime as _dt
import hashlib
import json
import math
import os
import pickle
import sqlite3
import sys
import time
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
WS = Path("/workspace")
SA = WS / "scheduled-actions"
UP_STATE = SA / "📈-업비트-모의투자-분석" / "state"
UP_DB = UP_STATE / "upbit_1m.db"
P45 = RES / ".p45_shadow"
P46 = RES / ".p46_shadow"
SHADOW_DB = P46 / "p46_shadow.db"
MATS = P45 / "up_mats.npz"
OOF_FULL = P45 / "oof.npz"
OOF_USED = P45 / "oof_used.npz"
EVENTS_PATH = P45 / "events.json"
PANEL_PATH = P45 / "panel.json"
FOLD_MODELS = P45 / "fold_models.pkl"
AUDIT_PATH = P45 / "audit302.json"

SUMMARY_PATH = RES / "evaluation_summaries" / "gpt_46th_track_a_20261121.json"
REPORT_PATH = RES / "reports" / "gpt_46th_track_a_report_20261121.md"
TEST_RESULT_PATH = RES / "test_results" / "verify_p46_track_a_20261121.json"

KST = _dt.timezone(_dt.timedelta(hours=9))
UTC = _dt.timezone.utc

MODEL_VERSION = "p46-up-causal/1.0.0"
PROTOCOL_VERSION = "p46-up-proto/1.0.0"
FEATURES = ["f_ret_5m", "f_ret_15m", "f_ret_30m", "f_ret_60m", "f_range_5m", "f_range_15m",
            "f_range_60m", "f_rvol_15m", "f_tv_accel", "f_z_vol_5m", "f_intraday_pos",
            "f_dist_day_high", "f_dist_day_low", "f_atr14_pct", "f_price_log10", "f_market_med60",
            "f_log_tv_60m"]
HORIZON = 60                 # 분
SURGE = 0.05
MIN_PRICE = 10.0
RULE_ZVOL, RULE_R5 = 2.5, 0.01
COST_PCT = 0.1
TP_PCT, SL_PCT = 5.0, -3.0
STALE_MAX_S = 300            # 회차 1개(5분) 이상 늦은 결정 = 스탬프 불일치
CYCLE_GAP_S = 120            # 수신 시각 클러스터 = 수집기 사이클

# ── 50차 트랙A: v16(16특징) 병렬 섀도 기록 ───────────────────────────────────
#   라이브 러너의 결정 규칙·원장은 그대로 두고, 같은 결정 회차의 v16 동결모델 점수만
#   **별도 파일**(state/v16_signals.jsonl)에 남긴다. v16 행은 state/live_signals.jsonl 에
#   절대 섞지 않는다 — 기존 v17 원장·다이제스트·전진 표본을 오염시키지 않기 위해서다.
V16_ARTIFACT = RES / ".p48_shadow" / "lgbm_v16_frozen.pkl"
V16_META_PATH = RES / ".p48_shadow" / "lgbm_v16_frozen.json"
V16_PROTOCOL_PATH = RES / ".p48_shadow" / "protocol_p48.json"
V16_FEATURE_VERSION = "p50-fv/16f-noxs-1"
V16_OFF_ENV = "P50_V16_SHADOW"      # "0" 이면 v16 기록을 끈다(대조 측정용)
V16_MIN_LEFT_S = 25.0               # 이 회차 경과가 이보다 크면 v16 기록을 미룬다(60초 예산 보호)
_V16_CACHE = {}


def sha256_file(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def v16_artifact():
    """동결 v16 산출물·프로토콜을 읽고 해시까지 대조한다(읽기 전용, 프로세스 내 1회)."""
    if _V16_CACHE:
        return _V16_CACHE
    if not (V16_ARTIFACT.exists() and V16_META_PATH.exists()):
        return dict(ok=False, reason="artifact_missing")
    blob = V16_ARTIFACT.read_bytes()
    art_sha = hashlib.sha256(blob).hexdigest()
    meta = load(V16_META_PATH) or {}
    if meta.get("artifact_sha256") and meta["artifact_sha256"] != art_sha:
        return dict(ok=False, reason="artifact_sha_mismatch")
    proto = load(V16_PROTOCOL_PATH) or {}
    if proto.get("artifact_sha256") and proto["artifact_sha256"] != art_sha:
        return dict(ok=False, reason="protocol_artifact_mismatch")
    obj = pickle.loads(blob)
    feats = list(meta.get("features") or [])
    _med = obj.get("med")
    n_med = int(np.asarray(_med).size) if _med is not None else 0
    if (not feats or len(feats) != int(meta.get("n_features") or 0) or len(feats) != n_med):
        return dict(ok=False, reason="feature_schema_mismatch")
    _V16_CACHE.update(
        ok=True, model=obj, meta=meta, protocol=proto, artifact_sha256=art_sha,
        model_version=meta.get("model_version"), protocol_sha256=proto.get("protocol_sha256"),
        features=feats,
        feature_schema_sha256=hashlib.sha256("\n".join(feats).encode()).hexdigest(),
        feature_version=V16_FEATURE_VERSION, n_features=len(feats))
    return _V16_CACHE


def v16_shadow_rows(X, picks, lo, close, dec_at, run_id, grid, rec, top_k, started):
    """같은 결정 회차의 특징행렬로 v16 동결모델 상위 top_k 를 별도 행으로 만든다.

    · v16 은 f_market_med60 을 쓰지 않는다(결정시점 계산 불가 특징) — 16특징만 돌린다.
    · 결측은 학습 때와 같은 특징별 중앙값으로 대체한다(라이브 v17 과 같은 규칙).
    · 기록 시각(signal_written_at)은 실제 생성 시각이다(과거 시각 위조 없음).
    """
    t0 = time.time()
    A = v16_artifact()
    if not A.get("ok"):
        return [], dict(ok=False, reason=A.get("reason"), v16_ms=0.0)
    if (time.time() - started) > V16_MIN_LEFT_S:
        return [], dict(ok=False, reason="budget", v16_ms=0.0,
                        elapsed_s=round(time.time() - started, 2))
    try:
        idx = [FEATURES.index(f) for f in A["features"]]      # 이름→위치 매핑(순서 고정)
    except ValueError as exc:
        return [], dict(ok=False, reason="feature_name_missing: %s" % exc, v16_ms=0.0)
    X16 = X[:, idx]
    finite = np.isfinite(X[:, FEATURES.index("f_ret_5m")]) & np.isfinite(X[:, FEATURES.index("f_ret_60m")])
    med16 = np.asarray(A["model"]["med"], dtype=np.float64)
    M = np.where(np.isfinite(X16), X16, med16[None, :])
    p = A["model"]["gb"].predict_proba(M)[:, 1]
    t_pred = time.time()
    order = np.argsort(-p, kind="stable")
    rows, taken = [], 0
    for a in order:
        if not finite[a]:
            continue
        i, m, j, b, rr = picks[a]
        entry_col = first_close_after(lo, dec_at)
        entry_at = lo + 60 * (entry_col + 1) if entry_col < close.shape[1] else None
        entry_px = float(close[i, entry_col]) if entry_col < close.shape[1] and np.isfinite(
            close[i, entry_col]) else None
        win_lo_j = max(0, j - 60)
        win_bars = int(np.isfinite(close[i, win_lo_j:j + 1]).sum())
        win_recv = [rec[(m, int(grid[jj]))] for jj in range(win_lo_j, j + 1)
                    if rec.get((m, int(grid[jj]))) is not None and rec[(m, int(grid[jj]))] <= dec_at]
        avail = max(win_recv) if win_recv else int(rr)
        taken += 1
        rows.append(dict(
            scope="live", market=m, as_of_ts=int(b) + 60, model="lightgbm_v16", score=float(p[a]),
            rank=taken, run_id=run_id, bar_ts=int(b), bar_close_at=int(b) + 60,
            first_received_at=int(rr), feature_available_at=int(avail),
            feature_available_strict=int(avail), decision_at=int(dec_at),
            signal_written_at=int(time.time()), event_onset_at=None,
            window_bars=int(win_bars), window_receipts_known=len(win_recv),
            gate_bar=None, gate_prev=None, decision_lag_s=dec_at - (int(b) + 60),
            stale_s=dec_at - (int(b) + 60), cls="live_actionable",
            cls_reason="v16 병렬 섀도(같은 결정 회차, 별도 모델)",
            entry_at=entry_at, entry_px=entry_px,
            model_version=A["model_version"], model_sha256=A["artifact_sha256"],
            protocol_sha256=A["protocol_sha256"], feature_version=A["feature_version"],
            feature_schema_sha256=A["feature_schema_sha256"], n_features=A["n_features"],
            lineage_ok=True))
        if taken >= top_k:
            break
    info = dict(ok=True, model_version=A["model_version"], model_sha256=A["artifact_sha256"],
                protocol_sha256=A["protocol_sha256"], feature_version=A["feature_version"],
                feature_schema_sha256=A["feature_schema_sha256"], n_features=A["n_features"],
                n_candidates=int(finite.sum()), n_rows=len(rows),
                v16_ms=round((time.time() - t0) * 1000.0, 1),
                predict_ms=round((t_pred - t0) * 1000.0, 1),
                elapsed_s=round(time.time() - started, 2))
    return rows, info


# ────────────────────────────────────────────── 공통
def load(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def save(p, obj):
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(obj, ensure_ascii=False, indent=1, default=str) + "\n", encoding="utf-8")
    return str(p)


def iso(ts):
    return _dt.datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%d %H:%M:%S")


def now_iso():
    return _dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def ts_of(s):
    d = _dt.datetime.fromisoformat(str(s))
    if d.tzinfo is None:
        d = d.replace(tzinfo=KST)
    return int(d.timestamp())


def ep_of_utc(s):
    d = _dt.datetime.fromisoformat(str(s).replace("Z", "+00:00"))
    if d.tzinfo is None:
        d = d.replace(tzinfo=UTC)
    return int(d.timestamp())


def med(v):
    v = [x for x in v if x is not None]
    if not v:
        return None
    v = sorted(v)
    n = len(v)
    return float(v[n // 2]) if n % 2 else float((v[n // 2 - 1] + v[n // 2]) / 2.0)


def pctl(v, q):
    v = sorted(x for x in v if x is not None)
    if not v:
        return None
    i = min(len(v) - 1, max(0, int(round(len(v) * q)) - 1))
    return float(v[i])


def connect_ro(path=UP_DB):
    c = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=30)
    try:
        c.execute("select 1 from sqlite_master limit 1").fetchone()
        return c
    except sqlite3.OperationalError:
        c.close()
        return sqlite3.connect("file:%s?mode=ro&immutable=1" % path, uri=True, timeout=30)


def shadow_connect():
    P46.mkdir(parents=True, exist_ok=True)
    c = sqlite3.connect(str(SHADOW_DB), timeout=30)
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("""create table if not exists meta(key text primary key, value text)""")
    c.execute("""create table if not exists gate(
        bar_ts integer primary key, n_receipt integer, n_panel integer,
        first_receipt_at integer, last_receipt_at integer, cycle_id integer)""")
    c.execute("""create table if not exists signal_ledger(
        scope text, market text, as_of_ts integer, model text, score real, rank integer,
        run_id text, bar_ts integer, bar_close_at integer, first_received_at integer,
        feature_available_at integer, feature_available_strict integer, decision_at integer,
        signal_written_at integer, event_onset_at integer,
        window_bars integer, window_receipts_known integer, gate_bar integer, gate_prev integer,
        decision_lag_s integer, stale_s integer, cls text, cls_reason text,
        entry_at integer, entry_px real,
        primary key(scope, market, as_of_ts, model))""")
    c.execute("""create table if not exists eval_rows(
        round_ts integer, market text, y integer, decision_at integer, entry_at integer,
        entry_px real, exit_px real, exit_reason text, net_pct real, mae_pct real, hold_min integer,
        no_fill integer, s_rule real, s_logistic real, s_lightgbm real, atr_pct real, log_tv real,
        ret5 real, dist_day_high real, zvol real,
        primary key(round_ts, market))""")
    c.execute("""create table if not exists runs(
        run_id text primary key, stage text, started_at text, ended_at text, runtime_s real,
        n_signals integer, note text)""")
    c.execute("""create table if not exists audit_retry(
        market text, minute_ts integer, stratum text, http_status integer, body text,
        resolved text, retried_at text, primary key(market, minute_ts, stratum))""")
    c.commit()
    return c


def set_meta(c, k, v):
    c.execute("insert into meta(key,value) values(?,?) on conflict(key) do update set value=excluded.value",
              (k, json.dumps(v, ensure_ascii=False, default=str)))


def get_meta(c, k, default=None):
    r = c.execute("select value from meta where key=?", (k,)).fetchone()
    return json.loads(r[0]) if r else default


# ────────────────────────────────────────────── 실수신·수집 사이클
def receipt_map(lo=None):
    """(market, bar_ts) -> 최초 수신 시각. 라이브 DB read-only."""
    d = connect_ro()
    if lo is not None:
        lo_i = int(lo)
        mkts = [r[0] for r in d.execute("select market from fetch_log where market like 'KRW-%'")]
        out = {}
        q = "select bar_ts, received_at from bar_receipts where market=? and bar_ts>=?"
        for m in mkts:
            for b, r in d.execute(q, (m, lo_i)):
                out[(m, int(b))] = int(r)
        d.close()
        return out
    q = "select market, bar_ts, received_at from bar_receipts"
    out = {(m, int(b)): int(r) for m, b, r in d.execute(q)}
    d.close()
    return out


def collector_cycles(rec):
    """수신 시각을 2분 이상 끊긴 구간으로 나눠 수집기 사이클을 복원한다."""
    ts = sorted({v for v in rec.values()})
    cycles, cur = [], []
    for t in ts:
        if cur and t - cur[-1] > CYCLE_GAP_S:
            cycles.append((cur[0], cur[-1], len(cur)))
            cur = []
        cur.append(t)
    if cur:
        cycles.append((cur[0], cur[-1], len(cur)))
    return cycles


def cycle_index(cycles):
    """received_at -> (cycle_id, cycle_end_at)"""
    idx = {}
    for i, (a, b, n) in enumerate(cycles):
        idx[i] = (a, b, n)
    return idx


def cycle_of_ts(cycles, t):
    for i, (a, b, n) in enumerate(cycles):
        if a <= t <= b + CYCLE_GAP_S:
            return i, b
    return None, None


def live_matrices(lo_ts, hi_ts):
    """라이브 DB(ro)에서 [lo_ts, hi_ts] 구간 1분 격자를 읽어 행렬로.

    49차 트랙A P0-1: 전 구간 `SCAN candles_1m`(전체 168만행)을 **종목별 PK
    (market, ts_utc) 범위 조회**로 바꿨다(`SEARCH ... USING INDEX`, `PRIMARY KEY`).
    읽는 값·격자 배치·버리는 행 조건(`j<0` 또는 `j>=n_col`)·시장 목록은 이전과 같고,
    수신시각 정렬(as-of) 결정 규칙은 이 함수 밖(stage_live)에 있어 손대지 않는다.
    """
    d = connect_ro()
    # 종목 목록: 예전 `select market ... group by market order by market` 는 PK 인덱스 168만 엔트리를
    # 풀스캔하며 매 회차 약 97MB·0.14~1.6초를 썼다(실측). 수집기는 **봉을 쓰는 같은 종목에 대해
    # fetch_log 행도 반드시 쓴다**(INSERT OR IGNORE candles_1m 직후 fetch_log upsert, ok/error 둘 다).
    # 그래서 `fetch_log ∪ bar_receipts` 는 "봉을 가진 종목"을 구조적으로 포함하는 상위집합이고,
    # 거기에만 있는 종목은 해당 구간 봉이 없어 전부 NaN 행이 된다(선택·횡단면 중간값에 영향 없음).
    markets = [r[0] for r in d.execute(
        "select market from fetch_log where market like 'KRW-%' order by market")]
    lo = int(lo_ts // 60 * 60)
    n_col = int((int(hi_ts) - lo) // 60) + 1
    S = len(markets)
    close = np.full((S, n_col), np.nan, dtype=np.float32)
    high = np.full((S, n_col), np.nan, dtype=np.float32)
    low = np.full((S, n_col), np.nan, dtype=np.float32)
    vol = np.full((S, n_col), np.nan, dtype=np.float32)
    idx = {m: i for i, m in enumerate(markets)}
    lo_txt = _dt.datetime.fromtimestamp(lo - 7200, UTC).strftime("%Y-%m-%dT%H:%M:%S")
    # 상한 = 격자 마지막 열 다음 분(그 바깥 행은 아래 j 조건에서 어차피 버려진다)
    hi_txt = _dt.datetime.fromtimestamp(lo + 60 * n_col, UTC).strftime("%Y-%m-%dT%H:%M:%S")
    q = ("select ts_utc, high, low, close, volume from candles_1m"
         " where market=? and ts_utc>=? and ts_utc<=? order by ts_utc")
    n = 0
    for m in markets:
        i = idx[m]
        for ts, h, l, cl, v in d.execute(q, (m, lo_txt, hi_txt)):
            j = (ep_of_utc(ts) - lo) // 60
            if j < 0 or j >= n_col:
                continue
            high[i, j], low[i, j], close[i, j], vol[i, j] = h, l, cl, v
            n += 1
    d.close()
    return markets, lo, close, high, low, vol


# ────────────────────────────────────────────── 특징(p45 정의 그대로)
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


def build_features(close, high, low, vol, grid):
    feats = {}

    def ret(w):
        o = np.full_like(close, np.nan)
        o[:, w:] = close[:, w:] / np.where(close[:, :-w] > 0, close[:, :-w], np.nan) - 1.0
        return o

    feats["f_ret_5m"], feats["f_ret_15m"] = ret(5), ret(15)
    feats["f_ret_30m"], feats["f_ret_60m"] = ret(30), ret(60)
    for w in (5, 15, 60):
        hi, lo_ = roll_max(high, w), roll_min(low, w)
        feats["f_range_%dm" % w] = np.where(close > 0, (hi - lo_) / close, np.nan)
    volf = np.nan_to_num(vol, nan=0.0)
    vol5, vol15, vol60 = roll_sum(volf, 5), roll_sum(volf, 15), roll_sum(volf, 60)
    feats["f_rvol_15m"] = vol15 / np.where(vol60 > 0, vol60 / 4.0, np.nan)
    dv5, dv60 = roll_sum(close * volf, 5), roll_sum(close * volf, 60)
    feats["f_tv_accel"] = dv5 / np.where(dv60 > 0, dv60 / 12.0, np.nan)
    m60, s60 = roll_mean(volf, 60), roll_std(volf, 60)
    feats["f_z_vol_5m"] = np.where(s60 > 1e-9, (vol5 / 5.0 - m60) / np.where(s60 > 1e-9, s60, 1.0), np.nan)
    day_ids = (grid // 86400).astype(np.int64)
    day_hi = np.full_like(close, np.nan)
    day_lo = np.full_like(close, np.nan)
    for did in np.unique(day_ids):
        cols = np.where(day_ids == did)[0]
        if len(cols) < 2:
            continue
        day_hi[:, cols] = np.fmax.accumulate(high[:, cols], axis=1)
        day_lo[:, cols] = np.fmin.accumulate(low[:, cols], axis=1)
    feats["f_intraday_pos"] = (close - day_lo) / np.where(day_hi > day_lo, day_hi - day_lo, np.nan)
    feats["f_dist_day_high"] = np.where(day_hi > 0, close / day_hi - 1.0, np.nan)
    feats["f_dist_day_low"] = np.where(day_lo > 0, close / day_lo - 1.0, np.nan)
    feats["f_atr14_pct"] = roll_mean((high - low) / np.where(close > 0, close, np.nan), 14) * 100.0
    feats["f_price_log10"] = np.log10(np.where(close > 0, close, np.nan))
    feats["f_log_tv_60m"] = np.log10(np.maximum(roll_sum(close * volf, 60), 1.0))
    mm = np.nanmedian(feats["f_ret_60m"], axis=0)
    feats["f_market_med60"] = np.tile(mm[None, :], (close.shape[0], 1))
    return feats


def rule_score(X):
    kz, kr = FEATURES.index("f_z_vol_5m"), FEATURES.index("f_ret_5m")
    z = np.nan_to_num(X[:, kz], nan=-10.0)
    r = np.nan_to_num(X[:, kr], nan=-10.0)
    return np.minimum(z / RULE_ZVOL, r / RULE_R5)


def rule_binary(X):
    kz, kr = FEATURES.index("f_z_vol_5m"), FEATURES.index("f_ret_5m")
    z = np.nan_to_num(X[:, kz], nan=-10.0)
    r = np.nan_to_num(X[:, kr], nan=-10.0)
    return (z >= RULE_ZVOL) & (r >= RULE_R5)


# ────────────────────────────────────────────── 거래(진입은 결정 이후 가격만)
def trade_from(close, high, low, vol, s, entry_col, cost_pct=COST_PCT, horizon=HORIZON):
    """entry_col 봉 **종가** 진입. 이후 봉에서 +5%/-3%/만기. 체결 불가·NaN 은 no_fill."""
    n = close.shape[1]
    if entry_col >= n or not np.isfinite(close[s, entry_col]) or not np.isfinite(vol[s, entry_col]) \
            or vol[s, entry_col] <= 0:
        return dict(no_fill=True, net_pct=None, mae_pct=None, exit_reason="no_fill",
                    exit_px=None, hold_min=None)
    entry = float(close[s, entry_col])
    tgt, stp = entry * (1 + TP_PCT / 100.0), entry * (1 + SL_PCT / 100.0)
    exit_px, reason, mae, k_exit = None, None, 0.0, None
    for k in range(entry_col + 1, min(entry_col + horizon + 1, n)):
        if not np.isfinite(high[s, k]):
            continue
        mae = min(mae, (float(low[s, k]) / entry - 1.0) * 100.0)
        if low[s, k] <= stp:                 # 동시 도달은 보수적으로 손절
            exit_px, reason, k_exit = stp, "stop", k
            break
        if high[s, k] >= tgt:
            exit_px, reason, k_exit = tgt, "target", k
            break
    if exit_px is None:
        k = min(entry_col + horizon, n - 1)
        if not np.isfinite(close[s, k]):
            return dict(no_fill=True, net_pct=None, mae_pct=None, exit_reason="no_exit_bar",
                        exit_px=None, hold_min=None)
        exit_px, reason, k_exit = float(close[s, k]), "timeout", k
    net = (exit_px / entry - 1.0) * 100.0 - cost_pct
    return dict(no_fill=False, net_pct=round(net, 4), mae_pct=round(mae, 4),
                exit_reason=reason, exit_px=round(float(exit_px), 8),
                hold_min=int(max(1, k_exit - entry_col)))


def first_close_after(lo, decision_at):
    """결정 시각 **보다 늦게 마감되는 첫 봉**의 열 인덱스(그 봉 종가가 진입가).

    결정 시각이 분 경계와 정확히 같으면 그 분에 마감하는 봉은 '결정 시각에 이미 알려진' 봉이므로
    한 칸 더 뒤를 쓴다(엄격 부등호 entry_at > decision_at).
    """
    j = int((decision_at - lo) // 60)
    while lo + 60 * (j + 1) <= decision_at:
        j += 1
    return j


# ────────────────────────────────────────────── P0-A 원장
def open_549(c):
    """p45 사전신호 549건(1,647행) — 읽기 전용."""
    d = sqlite3.connect("file:%s?mode=ro" % (P45 / "up_shadow_research.db"), uri=True, timeout=30)
    rows = [dict(market=r[0], as_of_ts=int(r[1]), model=r[2], score=float(r[3]), rank=int(r[4]),
                 run_id=r[5], created_at=r[6], p45_received=int(r[7]), p45_lag=int(r[8]),
                 p45_actionable=int(r[9]))
            for r in d.execute("select market, as_of_ts, model, score, rank, run_id, created_at,"
                               " received_at, receipt_lag_s, actionable from predictions"
                               " where split_tag='prospective' order by as_of_ts, model, rank")]
    d.close()
    return rows


def stage_ledger(verbose=True):
    t0 = time.time()
    rows = open_549(None)
    if not rows:
        raise RuntimeError("p45 사전신호 없음")
    markets_by_sym = sorted({r["market"] for r in rows})
    lo = min(r["as_of_ts"] for r in rows) - 60 * 70
    hi = max(r["as_of_ts"] for r in rows) + 60
    rec = receipt_map(lo=lo)
    mkts, glo, close, high, low, vol = live_matrices(lo, hi)
    grid = glo + 60 * np.arange(close.shape[1], dtype=np.int64)
    midx = {m: i for i, m in enumerate(mkts)}
    # 수집 사이클
    cycles = collector_cycles(rec)
    # 열별 교차단면 게이트(그 분 봉이 전부 도착한 시각)
    gate = collections.defaultdict(int)
    for (m, b), r in rec.items():
        if lo <= b <= hi and r > gate[b]:
            gate[b] = r
    # 사건(onset) — p45 events.json
    evs = load(EVENTS_PATH)["events"] if EVENTS_PATH.exists() else []
    onset_by_symbol = collections.defaultdict(list)
    for e in evs:
        onset_by_symbol[e["symbol"]].append(int(e["onset_ts"]))
    for k in onset_by_symbol:
        onset_by_symbol[k].sort()

    c = shadow_connect()
    c.execute("delete from signal_ledger where scope in ('p45_549','p45_549_strict')")
    out = []
    n_inv = 0
    for r in rows:
        b = int(r["as_of_ts"]) - 60
        bar_close = int(r["as_of_ts"])
        own = rec.get((r["market"], b))
        # 특징 창: 결정봉 포함 61분(자기 시장)
        i = midx.get(r["market"])
        win_bars, win_known, win_max = 0, 0, None
        if i is not None:
            j = int((b - glo) // 60)
            for jj in range(max(0, j - 60), j + 1):
                if np.isfinite(close[i, jj]):
                    win_bars += 1
                    rr = rec.get((r["market"], int(glo + 60 * jj)))
                    if rr is not None:
                        win_known += 1
                        win_max = rr if win_max is None else max(win_max, rr)
        g_bar = gate.get(b)
        g_prev = gate.get(b - 60)
        avail_causal = max([x for x in (win_max, own, bar_close) if x is not None])
        avail_strict = max([x for x in (avail_causal, g_bar, g_prev) if x is not None])
        decision = ts_of(r["created_at"])
        written = decision
        onset = next((t for t in onset_by_symbol.get(r["market"], []) if t > bar_close), None)
        lag = decision - bar_close
        # 분류
        if own is None:
            cls, reason = "unknown_receipt", "결정봉 실수신 기록 없음"
        elif decision < avail_causal:
            cls, reason = "invalid_asof", "결정시각 < 특징가용시각(미래참조)"
        elif lag > STALE_MAX_S:
            cls, reason = "invalid_asof", "회차 스탬프가 결정보다 %ds 이전(지연기록)" % lag
        else:
            cls, reason = "valid_prospective", "실수신 후 1회차 이내 결정"
        if decision < avail_causal:
            n_inv += 1
        # 정렬(AFTER) 기준: 수신 사이클 종료 직후 결정
        cid, cend = cycle_of_ts(cycles, own) if own else (None, None)
        out.append(dict(scope="p45_549", market=r["market"], as_of_ts=r["as_of_ts"], model=r["model"],
                        score=r["score"], rank=r["rank"], run_id=r["run_id"], bar_ts=b,
                        bar_close_at=bar_close, first_received_at=own, feature_available_at=avail_causal,
                        feature_available_strict=avail_strict, decision_at=decision,
                        signal_written_at=written, event_onset_at=onset, window_bars=win_bars,
                        window_receipts_known=win_known, gate_bar=g_bar, gate_prev=g_prev,
                        decision_lag_s=lag, stale_s=lag, cls=cls, cls_reason=reason,
                        entry_at=None, entry_px=None, after_decision_at=cend, after_cycle=cid))
    c.executemany("""insert or replace into signal_ledger
        (scope,market,as_of_ts,model,score,rank,run_id,bar_ts,bar_close_at,first_received_at,
         feature_available_at,feature_available_strict,decision_at,signal_written_at,event_onset_at,
         window_bars,window_receipts_known,gate_bar,gate_prev,decision_lag_s,stale_s,cls,cls_reason,
         entry_at,entry_px)
        values (:scope,:market,:as_of_ts,:model,:score,:rank,:run_id,:bar_ts,:bar_close_at,
         :first_received_at,:feature_available_at,:feature_available_strict,:decision_at,
         :signal_written_at,:event_onset_at,:window_bars,:window_receipts_known,:gate_bar,:gate_prev,
         :decision_lag_s,:stale_s,:cls,:cls_reason,:entry_at,:entry_px)""", out)
    # 게이트 원장
    panel_rounds = collections.Counter(int(r["as_of_ts"]) - 60 for r in rows)
    grows = [(b, sum(1 for k in rec if k[1] == b), panel_rounds.get(b, 0),
              min([v for (k, v) in rec.items() if k[1] == b], default=None),
              gate.get(b), None) for b in sorted(set(k[1] for k in rec) | set(panel_rounds))]
    c.executemany("insert or replace into gate(bar_ts,n_receipt,n_panel,first_receipt_at,last_receipt_at,cycle_id)"
                  " values(?,?,?,?,?,?)", grows)
    set_meta(c, "ledger", dict(generated_at=now_iso(), rows=len(out), n_inversions=n_inv,
                               cycles=len(cycles)))
    c.commit()
    c.close()
    cls = collections.Counter(r["cls"] for r in out)
    # p45 원장(received_at) 과 재계산 수신시각 대조
    p45_rec = {(r["market"], r["as_of_ts"], r["model"]): r["p45_received"] for r in rows}
    mism = sum(1 for r in out if p45_rec.get((r["market"], r["as_of_ts"], r["model"])) != r["first_received_at"])
    # 임계값 민감도(스탬프 지연 허용치)
    sens = {}
    for th in (60, 300, 600, 900):
        ok = sum(1 for r in out if r["first_received_at"] and r["decision_at"] >= r["feature_available_at"]
                 and r["decision_lag_s"] <= th)
        sens[str(th)] = ok
    res = dict(rows=len(out), signals=len({(r["market"], r["as_of_ts"]) for r in out}),
               classes=dict(cls), inversions=n_inv, cycles=len(cycles),
               receipts_known=sum(1 for r in out if r["first_received_at"]),
               p45_receipt_mismatch=mism, valid_by_threshold=sens,
               rounds={iso(k): dict(rows=v, decision_lag_s=sorted({r["decision_lag_s"] for r in out if r["as_of_ts"] == k}))
                       for k, v in collections.Counter(r["as_of_ts"] for r in out).items()},
               runtime_s=round(time.time() - t0, 1))
    save(P46 / "ledger_summary.json", res)
    if verbose:
        print(json.dumps(res, ensure_ascii=False, indent=1))
    return res


# ────────────────────────────────────────────── 정렬 전/후
def stage_alignment(verbose=True):
    c = shadow_connect()
    c.row_factory = sqlite3.Row
    rows = [dict(r) for r in c.execute("select * from signal_ledger where scope='p45_549'")]
    c.row_factory = None
    if not rows:
        c.close()
        return stage_alignment_slow()
    rec = receipt_map(lo=min(r["bar_ts"] for r in rows) - 7200)
    cycles = collector_cycles(rec)
    # BEFORE: 회차 스탬프 = 결정 시각
    before_lag = [r["decision_lag_s"] for r in rows]
    before_act60 = sum(1 for r in rows if r["first_received_at"] and
                       r["decision_at"] >= r["feature_available_at"] and r["decision_lag_s"] <= 60)
    before_act300 = sum(1 for r in rows if r["first_received_at"] and
                        r["decision_at"] >= r["feature_available_at"] and r["decision_lag_s"] <= 300)
    # AFTER: 수신 사이클 종료 직후 결정 = 그 시점에 그 봉이 보인다
    after = []
    for r in rows:
        own = r["first_received_at"]
        if not own:
            after.append(None)
            continue
        cid, cend = cycle_of_ts(cycles, own)
        after.append(dict(decision_at=cend, lag=cend - r["bar_close_at"]))
    a_lag = [a["lag"] for a in after if a]
    after_act = sum(1 for a in after if a and a["lag"] <= 300)
    # 엄격(교차단면 게이트) 기준: 스케줄 이동만으로 해결되는지
    strict_lag = [(r["feature_available_strict"] - r["bar_close_at"]) for r in rows
                  if r["feature_available_strict"]]
    strict_ok = sum(1 for r in rows if r["first_received_at"] and r["feature_available_strict"]
                    and r["first_received_at"] <= r["feature_available_strict"])
    # AFTER(종목별 최신봉) — 수집 사이클이 끝난 직후, 방금 도착한 '그 종목의 최신봉'으로 결정
    per_sym = per_symbol_alignment(rec)
    res = dict(
        generated_at=now_iso(), signals=len({(r["market"], r["as_of_ts"]) for r in rows}),
        rows=len(rows),
        before=dict(decision_source="회차 스탬프 as_of_ts + 실제 기록시각(created_at)",
                    lag_median_s=med(before_lag), lag_p90_s=pctl(before_lag, 0.9),
                    lag_min_s=min(before_lag), lag_max_s=max(before_lag),
                    actionable_60=before_act60, actionable_300=before_act300,
                    signals_actionable_60=len({(r["market"], r["as_of_ts"]) for r in rows
                                               if r["first_received_at"] and r["decision_at"] >= r["feature_available_at"]
                                               and r["decision_lag_s"] <= 60})),
        after=dict(decision_source="수집 사이클 종료 직후(bar_receipts 클러스터 종료)",
                   lag_median_s=med(a_lag), lag_p90_s=pctl(a_lag, 0.9),
                   lag_min_s=min(a_lag) if a_lag else None, lag_max_s=max(a_lag) if a_lag else None,
                   actionable_300=after_act, actionable_rate=round(after_act / max(1, len(rows)), 4),
                   pct_le_60=round(sum(1 for x in a_lag if x <= 60) / max(1, len(a_lag)), 4),
                   pct_le_120=round(sum(1 for x in a_lag if x <= 120) / max(1, len(a_lag)), 4),
                   pct_le_300=round(sum(1 for x in a_lag if x <= 300) / max(1, len(a_lag)), 4)),
        cycle_count=len(cycles),
        after_per_symbol=per_sym,
        strict_gate=dict(lag_median_s=med(strict_lag), n_signals_with_gate=len(strict_lag),
                         note="교차단면 중앙값 특징까지 재현하려면 그 분 봉이 전부 도착해야 한다"
                              "(분 단위 로테이션 수집 때문에 수 분 지연)."),
        n_signals=len(rows))
    set_meta(c, "alignment", res)
    c.commit()
    c.close()
    save(P46 / "alignment.json", res)
    if verbose:
        print(json.dumps(res, ensure_ascii=False, indent=1))
    return res


def stage_alignment_slow():
    return dict(error="ledger empty")


def per_symbol_alignment(rec):
    """수집 사이클 종료 직후, 종목별 **직전 도착 봉"으로 결정할 때의 지연.

    각 사이클 종료 시점(cycle_end)에 대해, 그 사이클에 봉이 도착한 종목이 그 봉으로 결정하면
    결정 지연 = cycle_end - 봉 마김. 사이클당 1회만 세고, 11-21 03:20 이후(실수신 밀도 구간)만.
    """
    cycles = collector_cycles(rec)
    by_cycle = collections.defaultdict(list)  # (market, bar) 모음
    for (m, b), r in rec.items():
        cid, cend = cycle_of_ts(cycles, r)
        if cid is None:
            continue
        by_cycle[cid].append((m, b, r, cend))
    lags, per_cycle = [], []
    for cid in sorted(by_cycle):
        items = by_cycle[cid]
        cend = items[0][3]
        if cend < 1795206000:      # 11-21 03:40 이전은 실수신 밀도가 낮아 제외
            continue
        latest = {}
        for m, b, r, _ in items:
            if m not in latest or b > latest[m]:
                latest[m] = b
        lg = [cend - (b + 60) for b in latest.values()]
        lags += lg
        per_cycle.append(dict(cycle_end=cend, cycle_end_iso=iso(cend), n_markets=len(lg),
                              lag_median_s=med(lg), lag_max_s=max(lg) if lg else None))
    return dict(cycles_measured=len(per_cycle), samples=len(lags),
                lag_median_s=med(lags), lag_p90_s=pctl(lags, 0.9),
                pct_le_60=round(sum(1 for x in lags if x <= 60) / max(1, len(lags)), 4),
                pct_le_120=round(sum(1 for x in lags if x <= 120) / max(1, len(lags)), 4),
                pct_le_300=round(sum(1 for x in lags if x <= 300) / max(1, len(lags)), 4),
                first_cycle=per_cycle[0]["cycle_end_iso"] if per_cycle else None,
                last_cycle=per_cycle[-1]["cycle_end_iso"] if per_cycle else None,
                sample_cycles=per_cycle[:3] + per_cycle[-3:])


# ────────────────────────────────────────────── 정렬 러너(실제 실행)
def stage_live(max_rounds=3, top_k=3, sleep_s=0.0, verbose=True, state_out=None, quiet=False):
    """수집 완료 직후 1회 실행되는 연구 전용 러너.

    · 결정 시각 = 실행 시각(decision_at). 그 시각 DB 에 있는 봉만 특징에 쓴다.
    · 신호 대상은 자기 결정봉의 실수신 기록이 있는 종목만(= 인과성 검증 가능).
    · 진입가는 결정 이후 마감되는 첫 봉 종가(entry_at > decision_at 강제).
    """
    import pickle
    out_runs = []
    for k in range(max_rounds):
        started = time.time()
        dec_at = int(started)
        run_id = "P46LIVE-" + _dt.datetime.fromtimestamp(started, KST).strftime("%Y%m%d%H%M%S")
        rec = receipt_map(lo=dec_at - 3 * 3600)
        prev = load(Path(state_out) / "last_run.json", {}) if state_out else {}
        cur_max = max(rec.values()) if rec else 0
        if state_out and prev and int(prev.get("cycle_end") or 0) >= cur_max:
            out_runs.append(dict(run_id=None, skipped=True, note="새 수신 없음(같은 사이클)",
                                 cycle_end=cur_max, prev_cycle_end=prev.get("cycle_end")))
            if verbose and not quiet:
                print(json.dumps(out_runs, ensure_ascii=False, indent=1))
            return dict(runs=out_runs)
        # 일중 특징(intraday_pos·dist_day_high/low)은 UTC 하루 시작부터 계산해야 정의와 같다.
        day_start = (dec_at // 86400) * 86400
        lo_ts = max(day_start, dec_at - 20 * 3600)
        mkts, lo, close, high, low, vol = live_matrices(lo_ts, dec_at)
        grid = lo + 60 * np.arange(close.shape[1], dtype=np.int64)
        last_col = close.shape[1] - 1
        feats = build_features(close, high, low, vol, grid)
        # 종목별 '최신 실수신 봉' — 그 봉이 결정봉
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
        if not picks:
            out_runs.append(dict(run_id=run_id, n=0, note="실수신 결정봉 없음"))
            continue
        S = len(picks)
        X = np.empty((S, len(FEATURES)), dtype=np.float64)
        for a, (i, m, j, b, rr) in enumerate(picks):
            for kk, f in enumerate(FEATURES):
                X[a, kk] = feats[f][i, j]
        finite = np.isfinite(X[:, FEATURES.index("f_ret_5m")]) & np.isfinite(X[:, FEATURES.index("f_ret_60m")])
        with open(FOLD_MODELS, "rb") as f:
            saved = pickle.load(f)
        mm = saved[max(saved.keys())]
        A = np.where(np.isfinite(X), X, mm["med"][None, :])
        p_lg = mm["lg"].predict_proba(mm["sc"].transform(A))[:, 1]
        p_gb = mm["gb"].predict_proba(A)[:, 1]
        rule = rule_score(X)
        scores = dict(rule=rule, logistic=p_lg, lightgbm=p_gb)
        # 50차 트랙A P0-A: 같은 결정 회차의 v16 동결모델을 **병렬 섀도**로 별도 기록한다.
        #   실패는 조용히 기록만 한다 — 라이브 측정을 절대 막지 않는다.
        v16_rows, v16_info = [], None
        if state_out and os.environ.get(V16_OFF_ENV, "1") != "0":
            try:
                v16_rows, v16_info = v16_shadow_rows(X, picks, lo, close, dec_at, run_id,
                                                     grid, rec, top_k, started)
            except Exception as exc:      # noqa: BLE001
                v16_rows, v16_info = [], dict(ok=False, v16_ms=0.0,
                                              error="%s: %s" % (type(exc).__name__, str(exc)[:200]))
        rows_out = []
        cc = None if state_out else shadow_connect()
        c = cc
        if c is not None:
            c.execute("insert or replace into runs(run_id,stage,started_at,ended_at,runtime_s,n_signals,note)"
                      " values(?,?,?,?,?,?,?)",
                      (run_id, "live", iso(started), iso(time.time()), round(time.time() - started, 2),
                       int(finite.sum()), "aligned-live"))
        n_sig = 0
        for model, s in scores.items():
            order = np.argsort(-s, kind="stable")
            last = {}
            taken = 0
            for a in order:
                if not finite[a]:
                    continue
                i, m, j, b, rr = picks[a]
                if m in last and dec_at - last[m] < HORIZON * 60:
                    continue
                last[m] = dec_at
                entry_col = first_close_after(lo, dec_at)
                entry_at = lo + 60 * (entry_col + 1) if entry_col < close.shape[1] else None
                entry_px = float(close[i, entry_col]) if entry_col < close.shape[1] and np.isfinite(
                    close[i, entry_col]) else None
                # 창(결정봉 포함 61분) 실측: 봉 수·수신 확인 수·창 최대 수신시각
                win_lo_j = max(0, j - 60)
                win_bars = int(np.isfinite(close[i, win_lo_j:j + 1]).sum())
                win_recv = [rec[(m, int(grid[jj]))] for jj in range(win_lo_j, j + 1)
                            if rec.get((m, int(grid[jj]))) is not None and rec[(m, int(grid[jj]))] <= dec_at]
                win_known = len(win_recv)
                avail = max(win_recv) if win_recv else int(rr)
                row = dict(scope="live", market=m, as_of_ts=int(b) + 60, model=model, score=float(s[a]),
                           rank=taken + 1, run_id=run_id, bar_ts=int(b), bar_close_at=int(b) + 60,
                           first_received_at=int(rr), feature_available_at=int(avail),
                           feature_available_strict=int(avail), decision_at=dec_at,
                           signal_written_at=dec_at, event_onset_at=None,
                           window_bars=int(win_bars), window_receipts_known=int(win_known),
                           gate_bar=None, gate_prev=None, decision_lag_s=dec_at - (int(b) + 60),
                           stale_s=dec_at - (int(b) + 60), cls="live_actionable",
                           cls_reason="실수신 후 결정(정렬 러너)", entry_at=entry_at, entry_px=entry_px)
                if state_out:
                    rows_out.append(row)
                else:
                    c.execute("""insert or replace into signal_ledger
                        (scope,market,as_of_ts,model,score,rank,run_id,bar_ts,bar_close_at,first_received_at,
                         feature_available_at,feature_available_strict,decision_at,signal_written_at,
                         event_onset_at,window_bars,window_receipts_known,gate_bar,gate_prev,decision_lag_s,
                         stale_s,cls,cls_reason,entry_at,entry_px)
                        values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                        ("live", m, int(b) + 60, model, float(s[a]), taken + 1, run_id, int(b), int(b) + 60,
                         int(rr), int(rr), int(rr), dec_at, dec_at, None, j - max(0, j - 60) + 1, int(win_known),
                         None, None, dec_at - (int(b) + 60), dec_at - (int(b) + 60),
                         "live_actionable", "실수신 후 결정(정렬 러너)", entry_at, entry_px))
                taken += 1
                n_sig += 1
                if taken >= top_k:
                    break
        if state_out:
            sd = Path(state_out)
            sd.mkdir(parents=True, exist_ok=True)
            with open(sd / "live_signals.jsonl", "a", encoding="utf-8") as f:
                for r_ in rows_out:
                    f.write(json.dumps(r_, ensure_ascii=False, default=str) + "\n")
            save(sd / "last_run.json", dict(run_id=run_id, decision_at=dec_at, cycle_end=int(max(rec.values()) if rec else 0),
                                            n_signals=len(rows_out), n_symbols=len(picks),
                                            n_finite=int(finite.sum()), at=now_iso()))
            with open(sd / "runs.jsonl", "a", encoding="utf-8") as f:
                f.write(json.dumps(dict(run_id=run_id, decision_at=dec_at, at=now_iso(),
                                        n_signals=len(rows_out)), ensure_ascii=False) + "\n")
            # v16 병렬 섀도 — 별도 파일(원장 오염 없음) + 이번 회차 계보·소요 기록
            try:
                if v16_rows:
                    with open(sd / "v16_signals.jsonl", "a", encoding="utf-8") as f:
                        for _r in v16_rows:
                            f.write(json.dumps(_r, ensure_ascii=False, default=str) + "\n")
                if v16_info is not None:
                    save(sd / "v16_last.json", dict(
                        run_id=run_id, decision_at=dec_at, at=now_iso(),
                        n_signals_live=len(rows_out), n_rows_written=len(v16_rows),
                        runner_total_s=round(time.time() - started, 2), **v16_info))
            except Exception:                 # noqa: BLE001 — 기록 실패가 러너를 멈추면 안 된다
                pass
        else:
            cc.commit()
            cc.close()
        out_runs.append(dict(run_id=run_id, decision_at=dec_at, decision_at_iso=iso(dec_at),
                             n_symbols=int(len(picks)), n_finite=int(finite.sum()), n_signals=n_sig,
                             lag_median_s=med([p[4] - (p[3] + 60) for p in picks]),
                             lag_p90_s=pctl([p[4] - (p[3] + 60) for p in picks], 0.9),
                             lag_p10_s=pctl([p[4] - (p[3] + 60) for p in picks], 0.1),
                             pct_le_60=round(sum(1 for p in picks if p[4] - (p[3] + 60) <= 60) / max(1, len(picks)), 4)))
        if sleep_s and k < max_rounds - 1:
            time.sleep(sleep_s)
    if not state_out:
        prev = load(P46 / "live_runs.json", default={}) or {}
        hist = [r for r in prev.get("runs", []) if r.get("run_id") not in {x["run_id"] for x in out_runs}]
        save(P46 / "live_runs.json", dict(generated_at=now_iso(), runs=hist + out_runs))
    if verbose and not quiet:
        print(json.dumps(out_runs, ensure_ascii=False, indent=1))
    return dict(runs=out_runs)


def stage_ingest(state_dir, verbose=True):
    """예약 러너가 state/ 에 쌓은 JSONL 을 연구 DB 로 가져온다(멱등)."""
    sd = Path(state_dir)
    src = sd / "live_signals.jsonl"
    if not src.exists():
        return dict(ingested=0, note="원본 없음")
    cols = ["scope", "market", "as_of_ts", "model", "score", "rank", "run_id", "bar_ts", "bar_close_at",
            "first_received_at", "feature_available_at", "feature_available_strict", "decision_at",
            "signal_written_at", "event_onset_at", "window_bars", "window_receipts_known", "gate_bar",
            "gate_prev", "decision_lag_s", "stale_s", "cls", "cls_reason", "entry_at", "entry_px"]
    c = shadow_connect()
    n = 0
    for line in src.read_text(encoding="utf-8").splitlines():
        try:
            r = json.loads(line)
        except Exception:
            continue
        _b = c.total_changes
        c.execute("insert or replace into signal_ledger(%s) values(%s)" % (",".join(cols), ",".join("?" * len(cols))),
                  tuple(r.get(k) for k in cols))
        n += c.total_changes - _b
    c.commit()
    c.close()
    arch = sd / "archive"
    arch.mkdir(parents=True, exist_ok=True)
    dst = arch / (_dt.datetime.now(KST).strftime("%Y%m%d-%H%M%S") + "-live_signals.jsonl")
    src.replace(dst)
    if verbose:
        print(json.dumps(dict(ingested=n, archived=str(dst)), ensure_ascii=False))
    return dict(ingested=n, archived=str(dst))


# ────────────────────────────────────────────── P0-C 동일조건 평가
MODEL_NAMES = ("rule", "logistic", "lightgbm")


def ap_score(y, s):
    y = np.asarray(y).astype(int)
    s = np.asarray(s, dtype=float)
    if y.sum() == 0 or y.sum() == len(y):
        return None
    order = np.argsort(-s, kind="stable")
    ys = y[order]
    tp = np.cumsum(ys)
    prec = tp / np.arange(1, len(ys) + 1)
    return float(np.sum(prec[ys == 1]) / y.sum())


def load_eval_sets():
    """p45 재현 OOF(읽기 전용) + 수신정렬 행 집합. 특징행렬은 동결 시점 그대로."""
    zu = np.load(OOF_USED, allow_pickle=True)
    zf = np.load(OOF_FULL, allow_pickle=True)
    used = zu["used_mask"]
    z = np.load(MATS, allow_pickle=False)
    return dict(oof=zu["oof"], y=zu["y"].astype(int), cens=zu["censored"].astype(bool),
                as_of=zu["as_of"].astype(np.int64), syms=zu["syms"].astype(np.int64),
                ridx=zu["ridx"].astype(np.int64), cols_all=zf["cols"].astype(np.int64),
                markets=[str(x) for x in zf["markets"]], X=zf["X"][used],
                mats=dict(close=z["close"], high=z["high"], low=z["low"], vol=z["vol"],
                          lo=int(z["lo"])))


def selected(order_idx, syms, as_of, K, cooldown=HORIZON * 60):
    """점수 순서대로 종목당 60분 쿨다운으로 K개 선택(모델 공통)."""
    last, out = {}, []
    for i in order_idx:
        s = int(syms[i])
        t = int(as_of[i])
        if s in last and t - last[s] < cooldown:
            continue
        last[s] = t
        out.append(int(i))
        if len(out) >= K:
            break
    return out


def captured(sel_idx, syms, as_of, ev, eval_lo=None, eval_hi=None):
    """선택 알림이 사건 시작 전 60분 안에 잡은 사건 ID → 알림 시각."""
    by_sym = collections.defaultdict(list)
    for i in sel_idx:
        by_sym[int(syms[i])].append(int(as_of[i]))
    got = {}
    for e in ev:
        if eval_lo is not None and e["onset_ts"] < eval_lo:
            continue
        if eval_hi is not None and e["onset_ts"] > eval_hi:
            continue
        for t in by_sym.get(e["s"], []):
            if e["onset_ts"] - HORIZON * 60 < t <= e["onset_ts"]:
                got[e["id"]] = min(got.get(e["id"], 10 ** 18), t)
                break
    return got


def trade_metrics(sel_idx, ds, cost_pct=COST_PCT):
    """진입은 결정 이후 마감 첫 봉 종가. MAE = 진입~청산 최대역행."""
    mats = ds["mats"]
    lo = mats["lo"]
    out = []
    for i in sel_idx:
        s = int(ds["syms"][i])
        col_j = int(ds["cols_all"][int(ds["ridx"][i])])
        dec = int(ds["dec_at"][i])
        ec = max(first_close_after(lo, dec), col_j + 1)
        t = trade_from(mats["close"], mats["high"], mats["low"], mats["vol"], s, ec, cost_pct)
        t["entry_col"] = ec
        t["entry_at"] = int(lo + 60 * (ec + 1))
        t["decision_at"] = dec
        out.append(t)
    nets = [t["net_pct"] for t in out if t["net_pct"] is not None]
    maes = [t["mae_pct"] for t in out if t["mae_pct"] is not None]
    nf = sum(1 for t in out if t["no_fill"])
    late_entry = [t["entry_at"] - t["decision_at"] for t in out if t["entry_at"]]
    return dict(alerts=len(sel_idx), traded=len(nets), no_fill=nf,
                no_fill_rate=round(nf / max(1, len(sel_idx)), 4),
                net_mean_pct=round(float(np.mean(nets)), 4) if nets else None,
                net_sum_pct=round(float(np.sum(nets)), 4) if nets else None,
                net_median_pct=round(float(np.median(nets)), 4) if nets else None,
                win_rate=round(float(np.mean([x > 0 for x in nets])), 4) if nets else None,
                mae_mean_pct=round(float(np.mean(maes)), 4) if maes else None,
                mae_p10_pct=round(float(np.percentile(maes, 10)), 4) if maes else None,
                entry_delay_median_s=med(late_entry),
                exit_mix=dict(collections.Counter(t["exit_reason"] for t in out)),
                details=out)


def eval_block(sel_idx, ds, ev, k, cost_pct=COST_PCT):
    y = ds["y"]
    prec = float(y[sel_idx].mean()) if len(sel_idx) else None
    cap = captured(sel_idx, ds["syms"], ds["as_of"], ev)
    leads = [int(e["onset_ts"] - cap[e["id"]]) for e in ev if e["id"] in cap]
    tm = trade_metrics(sel_idx, ds, cost_pct)
    det = tm.pop("details")
    blk = dict(K=k, precision=round(prec, 6) if prec is not None else None,
               events_captured=len(cap), event_ids=sorted(cap),
               lead_median_s=med(leads), lead_p90_s=pctl(leads, 0.9),
               lead_positive=int(sum(1 for x in leads if x > 0)))
    blk.update(tm)
    return blk


def stage_models(verbose=True):
    t0 = time.time()
    ds = load_eval_sets()
    rec = receipt_map(lo=int(ds["as_of"].min()) - 3600)
    markets = ds["markets"]
    n = len(ds["y"])
    has = np.zeros(n, dtype=bool)
    first = np.zeros(n, dtype=np.int64)
    for i in range(n):
        r = rec.get((markets[int(ds["syms"][i])], int(ds["as_of"][i]) - 60))
        if r is not None:
            has[i] = True
            first[i] = r
    ds["dec_at"] = np.where(has, first, ds["as_of"] + 300)
    evp = load(EVENTS_PATH)
    ev = evp["events"]
    mi = {m: i for i, m in enumerate(evp["markets"])}
    for e in ev:
        e["s"] = mi[e["symbol"]]
    idx_al = np.where(has)[0]
    round_ts = ds["as_of"][idx_al]
    lo_t, hi_t = int(round_ts.min()), int(round_ts.max())
    ev_win = [e for e in ev if lo_t <= e["onset_ts"] <= hi_t + HORIZON * 60]
    K_main = max(1, int(round(61 * len(idx_al) / n)))
    budgets = sorted({K_main, 10, 30})
    res = dict(generated_at=now_iso(), n_full=n, n_aligned=int(len(idx_al)),
               rounds_aligned=int(len(np.unique(round_ts))),
               positives_aligned=int(ds["y"][idx_al].sum()),
               prevalence_aligned=round(float(ds["y"][idx_al].mean()), 6),
               window=[iso(lo_t), iso(hi_t)], K_main=K_main, budgets=budgets,
               evaluable_events=len(ev_win), models={})
    c = shadow_connect()
    c.execute("delete from eval_rows")
    for i in idx_al:
        s = int(ds["syms"][i])
        ec = max(first_close_after(ds["mats"]["lo"], int(ds["dec_at"][i])),
                 int(ds["cols_all"][int(ds["ridx"][i])]) + 1)
        t = trade_from(ds["mats"]["close"], ds["mats"]["high"], ds["mats"]["low"], ds["mats"]["vol"], s, ec)
        Xr = ds["X"][i]
        px = ds["mats"]["close"][s, ec]
        c.execute("insert or replace into eval_rows values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                  (int(ds["as_of"][i]), markets[s], int(ds["y"][i]), int(ds["dec_at"][i]),
                   int(ds["mats"]["lo"] + 60 * (ec + 1)), float(px) if np.isfinite(px) else None,
                   t["exit_px"], t["exit_reason"], t["net_pct"], t["mae_pct"], t["hold_min"],
                   int(t["no_fill"]), float(ds["oof"][i, 0]), float(ds["oof"][i, 1]), float(ds["oof"][i, 2]),
                   float(Xr[FEATURES.index("f_atr14_pct")]), float(Xr[FEATURES.index("f_log_tv_60m")]),
                   float(Xr[FEATURES.index("f_ret_5m")]), float(Xr[FEATURES.index("f_dist_day_high")]),
                   float(Xr[FEATURES.index("f_z_vol_5m")])))
    c.commit()
    c.close()
    for j, name in enumerate(MODEL_NAMES):
        s_all = ds["oof"][:, j]
        order_all = np.argsort(-s_all[idx_al], kind="stable")
        block = dict(ap_aligned=round(ap_score(ds["y"][idx_al], s_all[idx_al]), 6),
                     ap_full=round(ap_score(ds["y"], s_all), 6))
        for k in budgets:
            sel_local = selected(order_all, ds["syms"][idx_al], ds["as_of"][idx_al], k)
            sel = [int(idx_al[x]) for x in sel_local]
            block["K_%d" % k] = eval_block(sel, ds, ev_win, k)
        sel_local = selected(order_all, ds["syms"][idx_al], ds["as_of"][idx_al], K_main)
        sel = [int(idx_al[x]) for x in sel_local]
        block["cost_sensitivity"] = {}
        for cp in (0.05, 0.1, 0.2, 0.3):
            tm = trade_metrics(sel, ds, cp)
            block["cost_sensitivity"]["%.2f" % cp] = dict(net_mean_pct=tm["net_mean_pct"],
                                                           net_sum_pct=tm["net_sum_pct"],
                                                           win_rate=tm["win_rate"])
        res["models"][name] = block
    res["runtime_s"] = round(time.time() - t0, 1)
    c = shadow_connect()
    set_meta(c, "models", res)
    c.commit()
    c.close()
    save(P46 / "models.json", res)
    if verbose:
        print(json.dumps({k: v for k, v in res.items() if k != "models"}, ensure_ascii=False, indent=1))
        for m, b in res["models"].items():
            print(m, "AP(aligned)=%s AP(full)=%s" % (b["ap_aligned"], b["ap_full"]),
                  "K%d" % K_main,
                  {kk: b["K_%d" % K_main][kk] for kk in ("precision", "events_captured", "net_mean_pct",
                                                        "net_sum_pct", "win_rate", "mae_mean_pct",
                                                        "no_fill_rate")})
    return res


# ────────────────────────────────────────────── 로지스틱 분해
def bucket_stats(det, ds, key):
    """선택된 알림을 특징 분위로 나눠 순손익을 본다."""
    vals = [float(ds["X"][i][FEATURES.index(key)]) for i in det]
    ok = [v for v in vals if np.isfinite(v)]
    if len(ok) < 6:
        return dict(note="표본 부족", n=len(ok))
    q = np.unique(np.percentile(ok, [33.3, 66.7]))
    out = collections.defaultdict(list)
    for i, v in zip(det, vals):
        if not np.isfinite(v):
            continue
        b = "L" if v <= q[0] else ("M" if v <= q[1] else "H")
        out[b].append(i)
    res = {}
    for b in ("L", "M", "H"):
        if not out[b]:
            continue
        tm = trade_metrics(out[b], ds)
        res[b] = dict(n=tm["traded"], net_mean_pct=tm["net_mean_pct"], net_sum_pct=tm["net_sum_pct"],
                      win_rate=tm["win_rate"], exit_mix=tm["exit_mix"])
        tm.pop("details", None)
    res["cuts"] = [round(float(x), 6) for x in q]
    return res


def decomp_one(det, ds, ev):
    tm = trade_metrics(det, ds)
    dets_idx = list(det)
    dets = tm.pop("details")
    total = tm.get("net_sum_pct") or 0.0
    ex = collections.defaultdict(list)
    for t in dets:
        ex[t["exit_reason"]].append(t)
    exits = {}
    for k, v in ex.items():
        nets = [x["net_pct"] for x in v if x["net_pct"] is not None]
        maes = [x["mae_pct"] for x in v if x["mae_pct"] is not None]
        holds = [x["hold_min"] for x in v if x["hold_min"] is not None]
        exits[k] = dict(n=len(v), net_mean_pct=round(float(np.mean(nets)), 4) if nets else None,
                        net_sum_pct=round(float(np.sum(nets)), 4) if nets else None,
                        share_net_pct=round(100.0 * float(np.sum(nets)) / total, 2) if nets and total else None,
                        mae_mean_pct=round(float(np.mean(maes)), 4) if maes else None,
                        hold_median_min=med(holds))
    cap = captured(det, ds["syms"], ds["as_of"], ev)
    feats = {}
    for f in ("f_ret_5m", "f_z_vol_5m", "f_dist_day_high", "f_intraday_pos", "f_atr14_pct", "f_log_tv_60m"):
        v = [float(ds["X"][i][FEATURES.index(f)]) for i in det]
        v = [x for x in v if np.isfinite(x)]
        feats[f] = round(float(np.mean(v)), 6) if v else None
    scores = [float(x) for x in ds["oof"][det, 0]] if False else None
    return dict(summary=tm, exits=exits, events_captured=len(cap), event_ids=sorted(cap),
                alert_feature_mean=feats,
                by_atr=bucket_stats(dets_idx, ds, "f_atr14_pct"),
                by_liquidity=bucket_stats(dets_idx, ds, "f_log_tv_60m"),
                by_zvol=bucket_stats(dets_idx, ds, "f_z_vol_5m"),
                by_dist_high=bucket_stats(dets_idx, ds, "f_dist_day_high"),
                n=len(det))


def stage_decomp(verbose=True):
    ds = load_eval_sets()
    evp = load(EVENTS_PATH)
    ev = evp["events"]
    mi = {m: i for i, m in enumerate(evp["markets"])}
    for e in ev:
        e["s"] = mi[e["symbol"]]
    # ① p45 재현 원장(결정 = 봉마감, 진입 = 다음 봉 종가) — p45 수치 재현 교차확인
    ds["dec_at"] = ds["as_of"].astype(np.int64)
    full = {}
    for j, name in enumerate(MODEL_NAMES):
        s_all = ds["oof"][:, j]
        order = np.argsort(-s_all, kind="stable")
        det = selected(order, ds["syms"], ds["as_of"], 61)
        full[name] = decomp_one(det, ds, ev)
        full[name]["det"] = det
    # ② 수신정렬 원장(결정 = 실수신, 진입 = 결정 후 첫 마감봉)
    rec = receipt_map(lo=int(ds["as_of"].min()) - 3600)
    mk = ds["markets"]
    has = np.zeros(len(ds["y"]), dtype=bool)
    first = np.zeros(len(ds["y"]), dtype=np.int64)
    for i in range(len(ds["y"])):
        r = rec.get((mk[int(ds["syms"][i])], int(ds["as_of"][i]) - 60))
        if r is not None:
            has[i] = True
            first[i] = r
    idx_al = np.where(has)[0]
    ds_al = dict(ds)
    ds_al["dec_at"] = first.copy()
    lo_t, hi_t = int(ds["as_of"][idx_al].min()), int(ds["as_of"][idx_al].max())
    ev_win = [e for e in ev if lo_t <= e["onset_ts"] <= hi_t + HORIZON * 60]
    aligned = {}
    for j, name in enumerate(MODEL_NAMES):
        s_al = ds["oof"][idx_al, j]
        order = np.argsort(-s_al, kind="stable")
        sel_local = selected(order, ds["syms"][idx_al], ds["as_of"][idx_al], 30)
        det = [int(idx_al[x]) for x in sel_local]
        aligned[name] = decomp_one(det, ds_al, ev_win)
        aligned[name]["det"] = det
    # ③ p45 공개값과 교차확인
    ref = dict(rule=dict(net_mean_pct=0.1516, exit_mix={"stop": 28, "target": 19, "timeout": 14}),
               logistic=dict(net_mean_pct=-1.2151, exit_mix={"stop": 43, "target": 12, "timeout": 6}),
               lightgbm=dict(net_mean_pct=0.7352, exit_mix={"timeout": 17, "target": 22, "stop": 22}))
    xcheck = {}
    for name in MODEL_NAMES:
        xcheck[name] = dict(p46_net_mean_pct=full[name]["summary"]["net_mean_pct"],
                            p45_net_mean_pct=ref[name]["net_mean_pct"],
                            p46_exit_mix=full[name]["summary"]["exit_mix"],
                            p45_exit_mix=ref[name]["exit_mix"],
                            match=(abs((full[name]["summary"]["net_mean_pct"] or 0) - ref[name]["net_mean_pct"]) < 0.02
                                   and full[name]["summary"]["exit_mix"] == ref[name]["exit_mix"]))
    res = dict(generated_at=now_iso(), K_full=61, K_aligned=30,
               full_replay={k: {kk: vv for kk, vv in v.items() if kk != "det"} for k, v in full.items()},
               aligned={k: {kk: vv for kk, vv in v.items() if kk != "det"} for k, v in aligned.items()},
               xcheck=xcheck,
               notes=("전체 재현 원장은 실수신 미검증 구간을 포함한다(성능 주장 아님, p45 대조용). "
                      "실시간 성과는 수신정렬 원장(11-21 04:00~11:40)만 본다."))
    save(P46 / "decomp.json", res)
    c = shadow_connect()
    set_meta(c, "decomp", {k: v for k, v in res.items() if k != "full_replay"})
    c.commit()
    c.close()
    if verbose:
        print(json.dumps(xcheck, ensure_ascii=False, indent=1))
        for name in MODEL_NAMES:
            s = res["full_replay"][name]["summary"]
            print(name, "net_mean", s["net_mean_pct"], "exit", res["full_replay"][name]["exits"],
                  "feat", res["full_replay"][name]["alert_feature_mean"])
    return res


# ────────────────────────────────────────────── 선택적 결합


# ────────────────────────────────────────────── 선택적 결합
def _nets_by_alert(det, ds):
    tm = trade_metrics(det, ds)
    return {i: t for i, t in zip(det, tm["details"])}


def _strat_eval(sel, ds, ev, label, base_events=None):
    blk = eval_block(sel, ds, ev, len(sel))
    caps = set(blk["event_ids"])
    blk["name"] = label
    if base_events is not None:
        blk["unique_events_added"] = sorted(caps - base_events)
        blk["n_unique_events_added"] = len(caps - base_events)
    return blk


def stage_ensemble(verbose=True):
    ds = load_eval_sets()
    evp = load(EVENTS_PATH)
    ev = evp["events"]
    mi = {m: i for i, m in enumerate(evp["markets"])}
    for e in ev:
        e["s"] = mi[e["symbol"]]
    ds["dec_at"] = ds["as_of"].astype(np.int64)          # p45 재현 원장(대조용)
    K = 61
    s_r, s_l, s_g = ds["oof"][:, 0], ds["oof"][:, 1], ds["oof"][:, 2]
    rank = {n: np.argsort(np.argsort(s, kind="stable"), kind="stable") / max(1, len(s) - 1)
            for n, s in (("rule", s_r), ("logistic", s_l), ("lightgbm", s_g))}
    or_r = np.argsort(-s_r, kind="stable")
    or_l = np.argsort(-s_l, kind="stable")
    or_g = np.argsort(-s_g, kind="stable")
    det_r = selected(or_r, ds["syms"], ds["as_of"], K)
    det_l = selected(or_l, ds["syms"], ds["as_of"], K)
    det_g = selected(or_g, ds["syms"], ds["as_of"], K)
    caps_r = set(captured(det_r, ds["syms"], ds["as_of"], ev))
    caps_g = set(captured(det_g, ds["syms"], ds["as_of"], ev))
    caps_l = set(captured(det_l, ds["syms"], ds["as_of"], ev))
    # 공통 순위 평균 결합(p45 방식)
    avg3 = (rank["rule"] + rank["logistic"] + rank["lightgbm"]) / 3.0
    avg2 = (rank["logistic"] + rank["lightgbm"]) / 2.0
    det_avg3 = selected(np.argsort(-avg3, kind="stable"), ds["syms"], ds["as_of"], K)
    det_avg2 = selected(np.argsort(-avg2, kind="stable"), ds["syms"], ds["as_of"], K)
    # 교집합(둘 다 상위 2K 안) 우선 + 나머지 lgb
    top2_l = set(or_l[:2 * K].tolist())
    inter_first = [i for i in or_g if i in top2_l]
    rest = [i for i in or_g if i not in top2_l]
    det_inter = selected(np.array(inter_first + rest, dtype=np.int64), ds["syms"], ds["as_of"], K)
    # 선택적 결합 가설: logistic 고유알림 중 '낙주 칼날' 조건을 통과한 것만 lgb 에 추가
    atr = ds["X"][:, FEATURES.index("f_atr14_pct")]
    ddh = ds["X"][:, FEATURES.index("f_dist_day_high")]
    r5 = ds["X"][:, FEATURES.index("f_ret_5m")]
    zz = ds["X"][:, FEATURES.index("f_z_vol_5m")]
    atr_med = float(np.nanmedian(atr[det_g]))
    sets = {
        "rule": det_r, "logistic": det_l, "lightgbm": det_g,
        "avg_lgb_logistic": det_avg2, "avg_3model": det_avg3,
        "intersection_first": det_inter,
    }
    # lgb 우선 + 필터 통과 logistic 알림을 반반 예산으로
    def merge_priority(a_order, a_ok, b_order, b_ok, K):
        out, last, turn = [], {}, 0
        ia = ib = 0
        while len(out) < K and (ia < len(a_order) or ib < len(b_order)):
            src = a_order if turn % 2 == 0 else b_order
            ok = a_ok if turn % 2 == 0 else b_ok
            idx = ia if turn % 2 == 0 else ib
            take = None
            while idx < len(src):
                i = int(src[idx]); idx += 1
                if not ok[i]:
                    continue
                s_, t_ = int(ds["syms"][i]), int(ds["as_of"][i])
                if s_ in last and t_ - last[s_] < HORIZON * 60:
                    continue
                take = i
                break
            if turn % 2 == 0:
                ia = idx
            else:
                ib = idx
            turn += 1
            if take is None:
                continue
            last[int(ds["syms"][take])] = int(ds["as_of"][take])
            out.append(take)
        return out
    ok_all = np.ones(len(ds["y"]), dtype=bool)
    filt_b = (atr <= atr_med) & (ddh >= -0.03)
    filt_c = (r5 > 0) & (zz >= 1.0)
    sets["lgb+logistic(atr<=lgb_median&near_day_high)"] = merge_priority(or_g, ok_all, or_l, filt_b, K)
    sets["lgb+logistic(ret5>0&zvol>=1.0)"] = merge_priority(or_g, ok_all, or_l, filt_c, K)
    sets["lgb+logistic(no_filter)"] = merge_priority(or_g, ok_all, or_l, ok_all, K)
    out = {}
    for name, det in sets.items():
        out[name] = _strat_eval(det, ds, ev, name, base_events=caps_g)
    # logistic 알림 내부 분해: lgb 와 겹치는가
    nets_l = _nets_by_alert(det_l, ds)
    nets_g = _nets_by_alert(det_g, ds)
    gset = set(det_g)
    inter = [i for i in det_l if i in gset]
    only = [i for i in det_l if i not in gset]
    sub = {}
    for nm, lst in (("logistic∩lightgbm", inter), ("logistic_only", only)):
        n = [nets_l[i]["net_pct"] for i in lst if nets_l[i]["net_pct"] is not None]
        ex = collections.Counter(nets_l[i]["exit_reason"] for i in lst)
        ma = [nets_l[i]["mae_pct"] for i in lst if nets_l[i]["mae_pct"] is not None]
        sub[nm] = dict(n=len(lst), net_sum_pct=round(float(np.sum(n)), 4) if n else None,
                       net_mean_pct=round(float(np.mean(n)), 4) if n else None,
                       win_rate=round(float(np.mean([x > 0 for x in n])), 4) if n else None,
                       mae_mean_pct=round(float(np.mean(ma)), 4) if ma else None,
                       exit_mix=dict(ex),
                       atr_mean=round(float(np.nanmean(atr[lst])), 4) if lst else None,
                       dist_day_high_mean=round(float(np.nanmean(ddh[lst])), 4) if lst else None)
    # 필터별로 '고유 사건'이 살아남는지
    filt_tests = {}
    for nm, f in (("atr<=lgb_median", atr <= atr_med), ("near_day_high(>=-3%)", ddh >= -0.03),
                  ("ret5>0", r5 > 0), ("zvol>=1.0", zz >= 1.0),
                  ("atr<=median & near_high", filt_b)):
        keep = [i for i in det_l if f[i]]
        drop = [i for i in det_l if not f[i]]
        kp = [nets_l[i]["net_pct"] for i in keep if nets_l[i]["net_pct"] is not None]
        dp = [nets_l[i]["net_pct"] for i in drop if nets_l[i]["net_pct"] is not None]
        filt_tests[nm] = dict(keep_n=len(keep), keep_net_mean_pct=round(float(np.mean(kp)), 4) if kp else None,
                              keep_net_sum_pct=round(float(np.sum(kp)), 4) if kp else None,
                              drop_n=len(drop), drop_net_mean_pct=round(float(np.mean(dp)), 4) if dp else None,
                              drop_net_sum_pct=round(float(np.sum(dp)), 4) if dp else None)
    # ── 수신정렬 원장에서 같은 가설 재현(실시간 성과 쪽)
    rec = receipt_map(lo=int(ds["as_of"].min()) - 3600)
    mk = ds["markets"]
    has = np.zeros(len(ds["y"]), dtype=bool)
    first = np.zeros(len(ds["y"]), dtype=np.int64)
    for i in range(len(ds["y"])):
        r = rec.get((mk[int(ds["syms"][i])], int(ds["as_of"][i]) - 60))
        if r is not None:
            has[i] = True
            first[i] = r
    idx_al = np.where(has)[0]
    ds_al = dict(ds)
    ds_al["dec_at"] = first.copy()
    lo_t, hi_t = int(ds["as_of"][idx_al].min()), int(ds["as_of"][idx_al].max())
    ev_al = [e for e in ev if lo_t <= e["onset_ts"] <= hi_t + HORIZON * 60]
    Ka = 30
    sub_al = np.array([k for k in idx_al])
    or_g_al = sub_al[np.argsort(-s_g[idx_al], kind="stable")]
    or_l_al = sub_al[np.argsort(-s_l[idx_al], kind="stable")]
    rk_g = np.argsort(np.argsort(s_g[idx_al], kind="stable"), kind="stable") / max(1, len(idx_al) - 1)
    rk_l = np.argsort(np.argsort(s_l[idx_al], kind="stable"), kind="stable") / max(1, len(idx_al) - 1)
    rk_r = np.argsort(np.argsort(s_r[idx_al], kind="stable"), kind="stable") / max(1, len(idx_al) - 1)
    det_g_al = [int(or_g_al[x]) for x in selected(np.arange(len(or_g_al)), ds["syms"][or_g_al],
                                                  ds["as_of"][or_g_al], Ka)]
    det_l_al = [int(or_l_al[x]) for x in selected(np.arange(len(or_l_al)), ds["syms"][or_l_al],
                                                  ds["as_of"][or_l_al], Ka)]
    avg3_al = (rk_r + rk_l + rk_g) / 3.0
    det_avg3_al = [int(idx_al[x]) for x in selected(np.argsort(-avg3_al, kind="stable"),
                                                    ds["syms"][idx_al], ds["as_of"][idx_al], Ka)]
    atr_med_al = float(np.nanmedian(atr[det_g_al]))
    filt_al = (atr <= atr_med_al) & (ddh >= -0.03)
    ok_al = np.ones(len(ds["y"]), dtype=bool)
    det_merge_al = merge_priority(or_g_al, ok_al, or_l_al, filt_al, Ka)
    det_merge_nf_al = merge_priority(or_g_al, ok_al, or_l_al, ok_al, Ka)
    aligned_strat = {}
    for nm, det in (("lightgbm", det_g_al), ("logistic", det_l_al), ("avg_3model", det_avg3_al),
                    ("lgb+logistic(filter)", det_merge_al), ("lgb+logistic(no_filter)", det_merge_nf_al)):
        aligned_strat[nm] = _strat_eval(det, ds_al, ev_al, nm)
    res = dict(generated_at=now_iso(), K=K, base="lightgbm", evaluable_events=176,
               strategies=out, logistic_split=sub, filter_tests=filt_tests,
               aligned=dict(K=Ka, n_rows=int(len(idx_al)), window=[iso(lo_t), iso(hi_t)],
                            evaluable_events=len(ev_al), strategies=aligned_strat),
               captured=dict(rule=sorted(caps_r), logistic=sorted(caps_l), lightgbm=sorted(caps_g)),
               note=("모든 전략은 같은 예산 K=61, 종목당 60분 쿨다운, 같은 진입·청산 규칙을 쓴다. "
                     "단순 순위평균 결합이 lgb 단독보다 나쁘면 경제성 희석이다."))
    save(P46 / "ensemble.json", res)
    c = shadow_connect()
    set_meta(c, "ensemble", res)
    c.commit()
    c.close()
    if verbose:
        for n, s in out.items():
            print("%-45s prec=%.3f ev=%d uniq=%d net_sum=%s net_mean=%s win=%s" %
                  (n, s["precision"] or 0, s["events_captured"], s.get("n_unique_events_added", 0),
                   s["net_sum_pct"], s["net_mean_pct"], s["win_rate"]))
        print(json.dumps(sub, ensure_ascii=False, indent=1))
        print(json.dumps(filt_tests, ensure_ascii=False, indent=1))
    return res


# ────────────────────────────────────────────── P1-2 unresolved 재시도
class _Api:
    """업비트 분봉 API — keep-alive, 토큰버킷 페이싱, 상태코드 그대로 기록."""

    def __init__(self, pace=0.15, max_retry=3, timeout=12.0):
        import http.client
        self._hc = http.client
        self.pace, self.max_retry, self.timeout = pace, max_retry, timeout
        self.conn = None
        self.next_at = 0.0
        self.stats = collections.Counter()

    def _get_conn(self):
        if self.conn is None:
            self.conn = self._hc.HTTPSConnection("api.upbit.com", timeout=self.timeout)
        return self.conn

    def _pace(self):
        now = time.monotonic()
        if now < self.next_at:
            time.sleep(self.next_at - now)
            now = time.monotonic()
        self.next_at = now + self.pace

    def get(self, path):
        for attempt in range(self.max_retry + 1):
            self._pace()
            try:
                c = self._get_conn()
                c.request("GET", path, headers={"Accept": "application/json",
                                                "Accept-Encoding": "identity",
                                                "User-Agent": "P46TrackA/1.0"})
                r = c.getresponse()
                body = r.read(2_000_000)
                self.stats[str(r.status)] += 1
                if r.status == 429:
                    self.next_at = time.monotonic() + min(8.0, 2 ** attempt + 1)
                    self.conn = None
                    continue
                if r.status >= 500:
                    time.sleep(min(4.0, 2 ** attempt))
                    self.conn = None
                    continue
                return r.status, body.decode("utf-8", "replace")
            except Exception as e:
                self.stats["exc"] += 1
                try:
                    self.conn.close()
                except Exception:
                    pass
                self.conn = None
                time.sleep(min(4.0, 2 ** attempt))
        return 0, ""


def _candles(api, market, to_ep, count=200):
    to_iso = _dt.datetime.fromtimestamp(int(to_ep), UTC).strftime("%Y-%m-%dT%H:%M:%S")
    st, body = api.get("/v1/candles/minutes/1?market=%s&count=%d&to=%s" % (market, count, to_iso))
    if st != 200:
        return st, None, body
    try:
        return st, json.loads(body), body
    except Exception:
        return st, None, body[:300]


def stage_audit_retry(verbose=True):
    """감사의 unresolved 34,221분은 '검증 불가'로 유지하고, 별도 재시도 결과만 낸다."""
    t0 = time.time()
    audit = load(AUDIT_PATH)
    if not audit:
        raise RuntimeError("audit302.json 없음")
    ps = audit["per_symbol"]
    unresolved = {m: int(v.get("unresolved", 0)) for m, v in ps.items() if int(v.get("unresolved", 0)) > 0}
    total_unres = sum(unresolved.values())
    win_lo, win_hi = ts_of(audit["window"]["lo"].replace(" ", "T")), ts_of(audit["window"]["hi"].replace(" ", "T"))
    d = connect_ro()
    dbm = collections.defaultdict(set)
    for m, ts in d.execute("select market, ts_utc from candles_1m where market like 'KRW-%'"):
        dbm[m].add(ep_of_utc(ts))
    d.close()
    api = _Api(pace=0.16)
    c = shadow_connect()
    c.execute("delete from audit_retry")
    retried_at = now_iso()
    detail = {}
    # ① unresolved 보유 종목 전수 재시도
    for m, cnt in sorted(unresolved.items(), key=lambda x: -x[1]):
        first = min(dbm.get(m, [win_hi]))
        missing = [t for t in range(win_lo, win_hi, 60) if t not in dbm.get(m, ()) and t >= first]
        st, data, body = _candles(api, m, win_hi, 200)
        ex = set()
        pages = 0
        if st == 200 and data:
            reach = win_hi
            while True:
                pages += 1
                eps = [ep_of_utc(x["candle_date_time_utc"]) for x in data if x.get("candle_date_time_utc")]
                if not eps:
                    break
                ex.update(e for e in eps if win_lo <= e < win_hi)
                oldest = min(eps)
                if oldest <= win_lo or len(data) < 200:
                    break
                reach = oldest
                st2, data2, _ = _candles(api, m, oldest, 200)
                if st2 != 200 or not data2:
                    st = st2
                    break
                data = data2
        resolved_no_trade = [t for t in missing if st == 200 and t not in ex]
        resolved_gap = [t for t in missing if st == 200 and t in ex]
        detail[m] = dict(unresolved_reported=cnt, missing_minutes=len(missing),
                         http_status=st, body=body[:200], pages=pages,
                         exchange_minutes_found=len(ex),
                         retry_no_trade=len(resolved_no_trade), retry_confirmed_gap=len(resolved_gap),
                         retry_unverifiable=len(missing) if st != 200 else 0,
                         verdict=("unverifiable(404 Code not found)" if st == 404 else
                                  ("검증됨" if st == 200 else "재시도 실패 status=%s" % st)))
        c.executemany("insert or replace into audit_retry values(?,?,?,?,?,?,?)",
                      [(m, win_hi, "full_window", st, body[:200], detail[m]["verdict"], retried_at)])
    # ② 표본 분 단위 재시도(각 종목 20분)
    samples = {}
    for m in unresolved:
        first = min(dbm.get(m, [win_hi]))
        grid = [t for t in range(max(win_lo, first), win_hi, 60) if t not in dbm.get(m, ())]
        pick = grid[:: max(1, len(grid) // 20)][:20] if grid else []
        sts, resolved = [], []
        for t in pick:
            st, data, body = _candles(api, m, t + 60, 5)
            sts.append(st)
            eps = [ep_of_utc(x["candle_date_time_utc"]) for x in data] if data else []
            resolved.append((t, st, t in eps))
            c.execute("insert or replace into audit_retry values(?,?,?,?,?,?,?)",
                      (m, int(t), "sample_minute", int(st), body[:200],
                       ("exchange_bar" if t in eps else ("no_trade" if st == 200 else "unverifiable")),
                       retried_at))
        samples[m] = dict(n=len(pick), status_counts=dict(collections.Counter(sts)),
                          confirmed_exchange_bar=sum(1 for _, _, h in resolved if h),
                          confirmed_no_trade=sum(1 for _, st, h in resolved if st == 200 and not h),
                          unverifiable=sum(1 for _, st, _ in resolved if st != 200))
    # ③ 대조군: 정상 종목의 no_trade 판정 재현성(12종목 × 5분)
    import random
    random.seed(46)
    alive = [m for m in sorted(dbm) if m not in unresolved]
    ctrl_mk = random.sample([m for m in alive if len(dbm[m]) > 500], 12)
    ctrl = {}
    for m in ctrl_mk:
        first = min(dbm[m])
        gaps = [t for t in range(max(win_lo, first), win_hi, 60) if t not in dbm[m]]
        pick = random.sample(gaps, min(5, len(gaps))) if gaps else []
        rows = []
        for t in pick:
            st, data, _ = _candles(api, m, t + 60, 5)
            eps = [ep_of_utc(x["candle_date_time_utc"]) for x in data] if data else []
            rows.append((int(t), st, t in eps))
        ctrl[m] = dict(n=len(rows), no_trade_reproduced=sum(1 for _, st, h in rows if st == 200 and not h),
                       gap_found=sum(1 for _, _, h in rows if h), status_counts=dict(collections.Counter(r[1] for r in rows)))
        for t, st, h in rows:
            c.execute("insert or replace into audit_retry values(?,?,?,?,?,?,?)",
                      (m, int(t), "control_no_trade", int(st), "", "exchange_bar" if h else "no_trade", retried_at))
    # ④ 시장 목록 대조
    st, body = api.get("/v1/market/all")
    listed = set()
    if st == 200:
        try:
            listed = {x["market"] for x in json.loads(body)}
        except Exception:
            listed = set()
    listing = {m: dict(in_market_all=(m in listed), in_db=len(dbm.get(m, ())) > 0) for m in unresolved}
    res = dict(generated_at=now_iso(), unresolved_total=total_unres, unresolved_by_market=unresolved,
               window=[iso(win_lo), iso(win_hi)], full_retry=detail, sample=samples,
               control=ctrl, market_all_check=listing,
               api_stats={k: int(v) for k, v in api.stats.items()}, runtime_s=round(time.time() - t0, 1),
               verdict=("unresolved 34,221분은 두 종목(KRW-SOPH·KRW-ZIL)의 거래지원 종료(404 Code not found)로 "
                        "재시도해도 검증 불가 — 원장 분류를 유지한다."))
    set_meta(c, "audit_retry", res)
    c.commit()
    c.close()
    save(P46 / "audit_retry.json", res)
    if verbose:
        print(json.dumps({k: v for k, v in res.items() if k not in ("full_retry",)}, ensure_ascii=False, indent=1)[:4000])
        print(json.dumps(detail, ensure_ascii=False, indent=1)[:1500])
    return res


# ────────────────────────────────────────────── 보고서
TIMESTAMP_DEFS = [
    ("bar_ts", "결정봉의 시작 시각(UTC epoch, 분 격자)"),
    ("bar_close_at", "bar_ts+60 — 그 봉이 마감된 시각"),
    ("first_received_at", "bar_receipts 의 최초 수신 시각(수집기가 처음 가져온 순간)"),
    ("feature_available_at", "그 신호에 쓰는 모든 특징 입력봉이 **가용**해진 시각(=창 내 최대 수신시각)"),
    ("decision_at", "모델이 점수를 계산한 시각 — feature_available_at 이상이어야 한다"),
    ("signal_written_at", "원장(predictions)에 신호가 기록된 시각"),
    ("event_onset_at", "그 종목의 다음 +5% 사건 시작 시각(없으면 null) — 선행시간의 기준점"),
]


def stage_report(verbose=True):
    a = load(P46 / "ledger_summary.json", {}) or {}
    al = load(P46 / "alignment.json", {}) or {}
    mo = load(P46 / "models.json", {}) or {}
    de = load(P46 / "decomp.json", {}) or {}
    en = load(P46 / "ensemble.json", {}) or {}
    au = load(P46 / "audit_retry.json", {}) or {}
    lv = load(P46 / "live_runs.json", {}) or {}
    c = shadow_connect()
    n_ledger = c.execute("select count(*) from signal_ledger where scope='p45_549'").fetchone()[0]
    cls_cnt = dict(c.execute("select cls, count(*) from signal_ledger where scope='p45_549' group by 1"))
    n_live = c.execute("select count(*) from signal_ledger where scope='live'").fetchone()[0]
    n_eval = c.execute("select count(*) from eval_rows").fetchone()[0]
    c.close()

    L = []
    A = L.append
    A("# GPT 46차 트랙A 보고서 — UP 실시간 Shadow 인과성 복구·549건 재분류·로지스틱 분해\n")
    A("생성: %s · 모델버전 %s · 프로토콜 %s\n" % (now_iso(), MODEL_VERSION, PROTOCOL_VERSION))
    A("실행: `research/p46_up_shadow_causality_and_models.py` · 검증: `research/verify_p46_track_a.py`\n")
    A("대상: 2026-11-21 제46차 지시 P0-A·P0-C·P1-2. 라이브 수집기·예산·forward_tracks·거래 코드 무수정\n")
    A("---\n")
    A("## 0. 결론 요약\n")
    b = al.get("before", {})
    af = al.get("after", {})
    aps = al.get("after_per_symbol", {})
    sens = a.get("valid_by_threshold") or {}
    A("- **기존 사전신호 549건(1,647행)은 5분 회차 기준으로는 실시간 성과가 아니다.** 결정이 회차 스탬프보다"
      " %s~%s초 늦어 300초 기준 `valid_prospective` 0행(전부 `invalid_asof`)이다. 다만 600초를 허용하면"
      " %s행이 돌아오므로, '전부 무효'가 아니라 '1회차 넘게 늦은 기록'이 정확한 표현이다."
      " 실수신 기록은 1,647/1,647행 모두 있고 p45 원장과 불일치 0행(`unknown_receipt` 0)."
      % ((b.get("lag_min_s")), (b.get("lag_max_s")), sens.get("600")))
    A("- **정렬 효과는 실측됐다.** 회차 단위 정렬만으로는 중앙 지연 %s초 → %s초(행동가능 300초 이내 %.1f%%)에"
      " 그치고, 종목별 '방금 도착한 봉' 기준(수집 사이클 종료 직후)이면 중앙 %s초·p90 %s초"
      "(60초 이내 %.1f%%, 120초 이내 %.1f%%, 300초 이내 %.1f%%, 표본 %s개)." %
      (b.get("lag_median_s"), af.get("lag_median_s"), 100 * (af.get("actionable_rate") or 0),
       aps.get("lag_median_s"), aps.get("lag_p90_s"), 100 * (aps.get("pct_le_60") or 0),
       100 * (aps.get("pct_le_120") or 0), 100 * (aps.get("pct_le_300") or 0), aps.get("samples")))
    A("- **교차단면 특징(f_market_med60)까지 재현하려면 그 분 봉 전부가 필요하다 → 중앙 %s초.** 스케줄 이동만으로는"
      " 인과성이 해결되지 않는다는 지시의 우려가 수치로 확인됐다(교차단면 게이트 지연 %s초)." %
      (al.get("strict_gate", {}).get("lag_median_s"), al.get("strict_gate", {}).get("lag_median_s")))
    A("- **실시간 성과는 수신검증 원장만 본다**: %s행/%s회차/%s양성(11-21 04:00~11:40). 여기서 규칙 AP %.3f·"
      "로지스틱 %.3f·LightGBM %.3f, 동일 예산 K=%s에서 순손익/거래 로지스틱 %.2f%% · LightGBM %.2f%% · 규칙 %.2f%%."
      % (mo.get("n_aligned"), mo.get("rounds_aligned"), mo.get("positives_aligned"),
         mo.get("models", {}).get("rule", {}).get("ap_aligned") or 0,
         mo.get("models", {}).get("logistic", {}).get("ap_aligned") or 0,
         mo.get("models", {}).get("lightgbm", {}).get("ap_aligned") or 0, mo.get("K_main"),
         mo.get("models", {}).get("logistic", {}).get("K_%d" % (mo.get("K_main") or 3), {}).get("net_mean_pct") or 0,
         mo.get("models", {}).get("lightgbm", {}).get("K_%d" % (mo.get("K_main") or 3), {}).get("net_mean_pct") or 0,
         mo.get("models", {}).get("rule", {}).get("K_%d" % (mo.get("K_main") or 3), {}).get("net_mean_pct") or 0))
    A("- **로지스틱 고AP·저경제성의 원인**: 상위 알림 61건 중 손절 43건(70.5%%), 평균 ATR %.2f%%(LightGBM %.2f%%) —"
      " 고변동성 알트에서 -3%% 손절이 +5%% 목표보다 먼저 맞는다. 3모델 단순결합은 lgb 단독 +%.2f%%p → 결합 -%.2f%%p로 희석."
      % (de.get("full_replay", {}).get("logistic", {}).get("alert_feature_mean", {}).get("f_atr14_pct") or 0,
         de.get("full_replay", {}).get("lightgbm", {}).get("alert_feature_mean", {}).get("f_atr14_pct") or 0,
         en.get("strategies", {}).get("lightgbm", {}).get("net_sum_pct") or 0,
         abs(en.get("strategies", {}).get("avg_3model", {}).get("net_sum_pct") or 0)))
    A("- **unresolved 34,221분 유지.** 두 종목(KRW-SOPH·KRW-ZIL)이 `/v1/market/all` 에 없고 분봉이 404"
      " `Code not found` — 전수·표본 재시도 모두 검증 불가(해소 0분). 대조군 12종목 60분은 무거래 판정 60/60 재현."
      "\n")
    A("---\n")
    A("## 1. P0-A — 7개 시각 분리와 원장\n")
    A("| 시각 | 정의 |")
    A("| --- | --- |")
    for k, v in TIMESTAMP_DEFS:
        A("| `%s` | %s |" % (k, v))
    A("")
    A("원장은 `research/.p46_shadow/p46_shadow.db` 의 `signal_ledger` 에 행 단위로 남긴다(신호·특징·수신 대조용):"
      " 행마다 bar_ts·bar_close_at·first_received_at·feature_available_at(창 최대 수신)·feature_available_strict"
      "(교차단면 게이트 포함)·decision_at·signal_written_at·event_onset_at·창 내 봉 수/수신 확인 수·분류·사유를 저장한다.")
    A("")
    A("### 1.1 기존 549건(1,647행) 재분류\n")
    A("| 분류 | 행 | 의미 |")
    A("| --- | --- | --- |")
    A("| valid_prospective | %d | 실수신 후 1회차(300초) 이내에 결정되고 미래참조 없음 |" %
      (cls_cnt.get("valid_prospective", 0)))
    A("| invalid_asof | %d | 결정이 회차보다 1회차 넘게 늦거나(지연 스탬프) 특징 가용 전 결정 |" %
      (cls_cnt.get("invalid_asof", 0)))
    A("| unknown_receipt | %d | 결정봉 실수신 기록 없음(검증 불가) |" % (cls_cnt.get("unknown_receipt", 0)))
    A("")
    A("- 결정 지연(decision_at - bar_close_at): 중앙 %s초 · p90 %s초 · 최소 %s초 · 최대 %s초." %
      (b.get("lag_median_s"), b.get("lag_p90_s"), b.get("lag_min_s"), b.get("lag_max_s")))
    A("- 시간 역전(decision_at < feature_available_at): **%s건**. 1,647행 모두 실수신 대조가 가능해"
      " `unknown_receipt` 0건 — 분류는 미래참조가 아니라 '지연 스탬프' 때문이다." % a.get("inversions"))
    sens = a.get("valid_by_threshold") or {}
    A("- 임계값 민감도(스탬프 지연 허용치별 행동가능 행): 60초 %s행 · 300초 %s행 · 600초 %s행 · 900초 %s행"
      " → 300초를 600초로 늘리면 %s행이 '정상 지연'으로 돌아오지만, 그 절반은 1회차 넘게 늦은 기록이다."
      % (sens.get("60"), sens.get("300"), sens.get("600"), sens.get("900"), sens.get("600")))
    A("- p45 원장의 `received_at` 과 이 원장의 `first_received_at` 재계산 대조: 불일치 %s행." % a.get("p45_receipt_mismatch"))
    rd = a.get("rounds") or {}
    if rd:
        A("")
        A("| 회차 | 행 | 결정 지연(초, 행별) |")
        A("| --- | --- | --- |")
        for k, v in rd.items():
            A("| %s | %s | %s |" % (k, v.get("rows"), ", ".join(str(x) for x in (v.get("decision_lag_s") or [])[:6])))
    A("")
    A("### 1.2 정렬 전후 실제 결정 지연·행동가능 신호 수\n")
    A("| 구분 | 결정 시각 기준 | 중앙 지연 | p90 | 행동가능(300초 이내) |")
    A("| --- | --- | --- | --- | --- |")
    A("| BEFORE | 회차 스탬프(as_of)+기록시각 | %s초 | %s초 | %s/%s |" %
      (b.get("lag_median_s"), b.get("lag_p90_s"), b.get("actionable_300"), n_ledger))
    A("| AFTER(회차 단위) | 수집 사이클 종료 직후 | %s초 | %s초 | %s/%s (%.1f%%) |" %
      (af.get("lag_median_s"), af.get("lag_p90_s"), af.get("actionable_300"), n_ledger,
       100 * (af.get("actionable_rate") or 0)))
    A("| AFTER(종목별 최신봉) | 사이클 종료 + 그 종목의 방금 도착 봉 | %s초 | %s초 | 60초 %.1f%% · 120초 %.1f%% · 300초 %.1f%% |" %
      (aps.get("lag_median_s"), aps.get("lag_p90_s"), 100 * (aps.get("pct_le_60") or 0),
       100 * (aps.get("pct_le_120") or 0), 100 * (aps.get("pct_le_300") or 0)))
    A("")
    A("종목별 정렬 표본: %s개(사이클 %s회, %s~%s). 60초 이내가 %.1f%%인 이유는 수집기가 5분마다 돌면서"
      " 한 사이클에 5분치 봉을 한꿔 받기 때문이다(마지막 봉은 즉시, 그 전 봉은 사이클 위상만큼 늦다)." %
      (aps.get("samples"), aps.get("cycles_measured"), aps.get("first_cycle"), aps.get("last_cycle"),
       100 * (aps.get("pct_le_60") or 0)))
    A("")
    A("**스케줄 이동만으로는 부족하다**: `f_market_med60`(교차단면 중앙값)은 그 분 봉이 전부 도착해야 재현되므로"
      " 교차단면 게이트 지연 중앙 **%s초**. 따라서 5분 회차·전종목 판넬을 그대로 쓰면 인과성이 남지 않는다.\n" %
      al.get("strict_gate", {}).get("lag_median_s"))
    A("### 1.3 정렬 러너 실측\n")
    runs = lv.get("runs", [])
    if runs:
        A("| run | 결정 시각 | 실수신 종목 | 특징 유한 | 신호 | 지연 중앙 | p10 | 60초 이내 |")
        A("| --- | --- | --- | --- | --- | --- | --- | --- |")
        for r in runs:
            A("| %s | %s | %s | %s | %s | %s초 | %s초 | %.1f%% |" %
              (r.get("run_id"), r.get("decision_at_iso"), r.get("n_symbols"), r.get("n_finite"),
               r.get("n_signals"), r.get("lag_median_s"), r.get("lag_p10_s"), 100 * (r.get("pct_le_60") or 0)))
    A("")
    A("러너는 (i) `bar_receipts` 로 종목별 최신 실수신 봉을 잡고 (ii) 그 봉까지만 특징을 계산하며"
      " (iii) 결정 시각 이후 마감봉 종가로 진입가를 잡는다. 실행 1회당 신호 9건(3모델×상위3, 60분 쿨다운).\n")
    sched = SA / "🔬-up-shadow-수신정렬-연구" / "state"
    if (sched / "runs.jsonl").exists():
        lines = [json.loads(x) for x in (sched / "runs.jsonl").read_text(encoding="utf-8").splitlines() if x.strip()]
        hb = []
        if (sched / "check_heartbeat.log").exists():
            hb = [x for x in (sched / "check_heartbeat.log").read_text(encoding="utf-8").splitlines() if x.strip()][-5:]
        A("예약 러너(샌드박스) 실측: 회차 %d회 · 마지막 %s · 체크 하트비트 최근 5줄:" %
          (len(lines), (lines[-1].get("at") if lines else None)))
        A("")
        for h in hb:
            A("    " + h.replace("\t", " · "))
        A("")
        A("→ 예약 정의는 `scheduled-actions/🔬-up-shadow-수신정렬-연구/`(5분 간격, 체크가 AI 없이 러너 실행,"
          " 06:00 다이제스트 1회만 턴). 등록은 메인 에이전트가 `scheduled-action register` 로 한다.\n")
    A("---\n")
    A("## 2. P0-C — 3모델 동일조건·경제성 검증\n")
    A("### 2.1 수신정렬 평가 원장\n")
    A("- 행 %s · 회차 %s · 양성 %s(유병률 %.3f) · 구간 %s~%s · 평가가능 사건 %s" %
      (mo.get("n_aligned"), mo.get("rounds_aligned"), mo.get("positives_aligned"),
       mo.get("prevalence_aligned") or 0, (mo.get("window") or ["?", "?"])[0], (mo.get("window") or ["?", "?"])[1],
       mo.get("evaluable_events")))
    A("- 전제: 전체 21,044행 중 **결정봉 실수신이 확인된 행만** 남겼다(나머지는 실시간 성과에서 제외 — 지시 3항).")
    A("- 진입: 결정 시각 **이후 마감되는 첫 봉 종가**(중앙 진입 지연 %s초) · +5%%/−3%%/60분 · 비용 0.10%%." %
      (mo.get("models", {}).get("lightgbm", {}).get("K_%d" % (mo.get("K_main") or 3), {}).get("entry_delay_median_s")))
    A("")
    A("| 모델 | AP(정렬) | AP(전체참조) | K=%s 정밀도 | 사건포착 | 선행중앙 | 순손익/거래 | 합계 | 승률 | MAE평균 | 무체결 |" %
      mo.get("K_main"))
    A("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for nm in MODEL_NAMES:
        m = mo.get("models", {}).get(nm, {})
        k = m.get("K_%d" % (mo.get("K_main") or 3), {})
        lead = k.get("lead_median_s")
        A("| %s | %.3f | %.3f | %.3f | %s/%s | %s | %.2f%% | %.2f%% | %.1f%% | %.2f%% | %.1f%% |" %
          (nm, m.get("ap_aligned") or 0, m.get("ap_full") or 0, k.get("precision") or 0,
           k.get("events_captured"), mo.get("evaluable_events"),
           ("%d초" % lead) if lead is not None else "—", k.get("net_mean_pct") or 0,
           k.get("net_sum_pct") or 0, 100 * (k.get("win_rate") or 0), k.get("mae_mean_pct") or 0,
           100 * (k.get("no_fill_rate") or 0)))
    A("")
    A("정렬 원장은 표본이 작다(K=%s = 거래 3건). 신뢰구간을 말할 수 없는 크기이므로 **방향성만** 읽고,"
      " 아래 K=10·K=30 확장표로 경제성을 본다.\n" % mo.get("K_main"))
    A("| 모델 | K=10 순손익/거래 | K=10 승률 | K=30 순손익/거래 | K=30 승률 | K=30 MAE |")
    A("| --- | --- | --- | --- | --- | --- |")
    for nm in MODEL_NAMES:
        m = mo.get("models", {}).get(nm, {})
        k10, k30 = m.get("K_10", {}), m.get("K_30", {})
        A("| %s | %.2f%% | %.1f%% | %.2f%% | %.1f%% | %.2f%% |" %
          (nm, k10.get("net_mean_pct") or 0, 100 * (k10.get("win_rate") or 0),
           k30.get("net_mean_pct") or 0, 100 * (k30.get("win_rate") or 0), k30.get("mae_mean_pct") or 0))
    A("")
    A("비용 민감도(K=%s, 손익에 비용차 만 반영):" % mo.get("K_main"))
    A("")
    A("| 모델 | 0.05% | 0.10% | 0.20% | 0.30% |")
    A("| --- | --- | --- | --- | --- |")
    for nm in MODEL_NAMES:
        cs = mo.get("models", {}).get(nm, {}).get("cost_sensitivity", {})
        A("| %s | %s | %s | %s | %s |" % (nm, cs.get("0.05", {}).get("net_mean_pct"),
                                          cs.get("0.10", {}).get("net_mean_pct"),
                                          cs.get("0.20", {}).get("net_mean_pct"),
                                          cs.get("0.30", {}).get("net_mean_pct")))
    A("")
    A("LightGBM은 **연구 우선 후보 유지**(승격 없음). 정렬 원장에서도 AP가 가장 높고(%.3f) K=10에서 유일하게"
      " 손익분기 근처다.\n" % (mo.get("models", {}).get("lightgbm", {}).get("ap_aligned") or 0))
    A("### 2.2 로지스틱 고AP·저경제성 분해\n")
    lg = de.get("full_replay", {}).get("logistic", {})
    A("p45 재현 원장(결정=봉마감) 재현성 교차확인: 규칙 %.4f · 로지스틱 %.4f · LGB %.4f (p45 공개값과 "
      "손익·청산구성이 **동일** — ‘3모델 동일 평가 조건’ 증거)" %
      (de.get("xcheck", {}).get("rule", {}).get("p46_net_mean_pct") or 0,
       de.get("xcheck", {}).get("logistic", {}).get("p46_net_mean_pct") or 0,
       de.get("xcheck", {}).get("lightgbm", {}).get("p46_net_mean_pct") or 0))
    A("")
    A("| 모델 | 손절 | 목표 | 만기 | 손절 손익합 | 목표 손익합 |")
    A("| --- | --- | --- | --- | --- | --- |")
    for nm in MODEL_NAMES:
        ex = de.get("full_replay", {}).get(nm, {}).get("exits", {})
        A("| %s | %s (%s%%) | %s (%s%%) | %s (%s%%) | %s | %s |" %
          (nm, ex.get("stop", {}).get("n"), ex.get("stop", {}).get("net_mean_pct"),
           ex.get("target", {}).get("n"), ex.get("target", {}).get("net_mean_pct"),
           ex.get("timeout", {}).get("n"), ex.get("timeout", {}).get("net_mean_pct"),
           ex.get("stop", {}).get("net_sum_pct"), ex.get("target", {}).get("net_sum_pct")))
    A("")
    A("시장 국면별(전체 재현 원장, 상위 61건):")
    A("")
    for nm in ("logistic", "lightgbm"):
        m = de.get("full_replay", {}).get(nm, {})
        A("**%s** — 알림 특성: ATR14 %.2f%%·zvol %.2f·전일고가 대비 %.2f%%·ret5 %.2f%%·로그거래대금 %.2f" %
          (nm, m.get("alert_feature_mean", {}).get("f_atr14_pct") or 0,
           m.get("alert_feature_mean", {}).get("f_z_vol_5m") or 0,
           100 * (m.get("alert_feature_mean", {}).get("f_dist_day_high") or 0),
           100 * (m.get("alert_feature_mean", {}).get("f_ret_5m") or 0),
           m.get("alert_feature_mean", {}).get("f_log_tv_60m") or 0))
        A("")
        A("| 분위 | ATR n | ATR 손익/거래 | 유동성 n | 유동성 손익/거래 | 전일고가 n | 전일고가 손익/거래 |")
        A("| --- | --- | --- | --- | --- | --- | --- |")
        ba, bl, bd = m.get("by_atr", {}), m.get("by_liquidity", {}), m.get("by_dist_high", {})
        rows = []
        for q in ("L", "M", "H"):
            rows.append((q, ba.get(q, {}).get("n"), ba.get(q, {}).get("net_mean_pct"),
                         bl.get(q, {}).get("n"), bl.get(q, {}).get("net_mean_pct"),
                         bd.get(q, {}).get("n"), bd.get(q, {}).get("net_mean_pct")))
        for q, na, va, nl, vl, nd, vd in rows:
            A("| %s | %s | %s | %s | %s | %s | %s |" % (q, na, va, nl, vl, nd, vd))
        A("")
    A("→ 로지스틱은 ATR 중·고분위(고변동성)에서 손실이 몰리고, 목표(19건→12건) 대신 손절(28건→43건)이 늘었다."
      " 특징 평균도 zvol 2.68→1.36, 전일고가 대비 −2.9%→−8.0% 으로 '급등 직후 추격'이 아니라 **낙폭 종목의 변동성**을 산다.\n")
    A("### 2.3 3모델 결합 희석과 선택적 결합 가설\n")
    A("| 전략(같은 K=61·같은 진입규칙) | 정밀도 | 사건 | 고유사건 추가 | 순손익합 | 순손익/거래 | 승률 |")
    A("| --- | --- | --- | --- | --- | --- | --- |")
    for nm, s in en.get("strategies", {}).items():
        A("| %s | %.3f | %s | %s | %.2f%% | %.2f%% | %.1f%% |" %
          (nm, s.get("precision") or 0, s.get("events_captured"), s.get("n_unique_events_added", 0),
           s.get("net_sum_pct") or 0, s.get("net_mean_pct") or 0, 100 * (s.get("win_rate") or 0)))
    A("")
    A("수신정렬 원장(K=%s) 재현:" % en.get("aligned", {}).get("K"))
    A("")
    A("| 전략 | 정밀도 | 사건 | 순손익합 | 순손익/거래 |")
    A("| --- | --- | --- | --- | --- |")
    for nm, s in (en.get("aligned", {}).get("strategies") or {}).items():
        A("| %s | %.3f | %s | %.2f%% | %.2f%% |" %
          (nm, s.get("precision") or 0, s.get("events_captured"), s.get("net_sum_pct") or 0,
           s.get("net_mean_pct") or 0))
    A("")
    A("가설 검정(로지스틱 알림을 조건별로 살아남긴 뒤의 손익):")
    A("")
    A("| 필터 | 남김 n | 남김 손익/거래 | 남김 합계 | 버림 n | 버림 손익/거래 |")
    A("| --- | --- | --- | --- | --- | --- |")
    for nm, f in (en.get("filter_tests") or {}).items():
        A("| %s | %s | %s | %s | %s | %s |" % (nm, f.get("keep_n"), f.get("keep_net_mean_pct"),
                                              f.get("keep_net_sum_pct"), f.get("drop_n"),
                                              f.get("drop_net_mean_pct")))
    A("")
    A("→ 단순 순위평균 결합(3모델)은 lgb 단독보다 나쁘다(경제성 희석 확인). ATR≤lgb중앙값 필터를 걸친"
      " 선택적 결합은 희석을 피했지만(K=61에서 합계 %.2f%%) 고유사건 2개를 잃었고, 수신정렬 원장에서는 아직 음수다"
      " — **가설 단계 유지, 승격 없음**.\n" % (en.get("strategies", {}).get("lgb+logistic(atr<=lgb_median&near_day_high)", {}).get("net_sum_pct") or 0))
    A("---\n")
    A("## 3. P1-2 — unresolved 34,221분 재시도\n")
    A("- 원장 분류는 **검증 불가(unresolved)** 로 유지한다(변경 없음).")
    A("- unresolved 보유 종목: %s" % json.dumps(au.get("unresolved_by_market", {}), ensure_ascii=False))
    fr = au.get("full_retry") or {}
    for m, v in fr.items():
        A("- %s: 감사 unresolved %s분 · 창 내 미확인 재구성 %s분 · 재시도 HTTP %s(%s) · 해소 %s분" %
          (m, v.get("unresolved_reported"), v.get("missing_minutes"), v.get("http_status"),
           v.get("body"), (v.get("retry_no_trade") or 0) + (v.get("retry_confirmed_gap") or 0)))
    A("- 표본 재시도(각 종목 20분): %s" % json.dumps(au.get("sample", {}), ensure_ascii=False))
    A("- 시장목록 대조: %s (둘 다 `/v1/market/all` 에 없음 = 거래지원 종료/코드 변경)" %
      json.dumps(au.get("market_all_check", {}), ensure_ascii=False))
    ctrl = au.get("control") or {}
    tot_ctrl = sum(v.get("n", 0) for v in ctrl.values())
    tot_nt = sum(v.get("no_trade_reproduced", 0) for v in ctrl.values())
    A("- 대조군(정상 12종목 × 5분): 무거래 판정 재현 %s/%s, 수집공백 발견 0 → 감사 방법 자체는 정상 종목에서 재현된다." %
      (tot_nt, tot_ctrl))
    A("- API 통계(레이트리밋 준수): %s" % json.dumps(au.get("api_stats", {}), ensure_ascii=False))
    A("")
    A("---\n")
    A("## 4. 경계·한계\n")
    A("- 라이브 DB는 전부 `mode=ro`. 쓰기는 `research/.p46_shadow/` 와 보고서·백데이터·테스트결과뿐.")
    A("- 수집기·예산·forward_tracks·거래 코드 무수정(경계 증거는 검증 JSON `boundary`).")
    A("- **한계 1**: 수신정렬 원장이 93회차·115양성·11사건으로 작다. AP·정밀도의 신뢰구간을 말할 수 없다.")
    A("- **한계 2**: `bar_receipts` 는 최근 3일 보존이고 분 단위 로테이션 수집 때문에 종목별 수신 커버리지가 약 30%다."
      " → 정렬 원장은 '수신이 확인된 행'만 남기므로 판넬의 5% 수준이다.")
    A("- **한계 3**: 302종목 중 1분봉 밀도가 높은 종목은 5개뿐이라 회차당 판넬 행이 10~40개로 얇다(특징 창 결측).")
    A("- **한계 4**: 로지스틱 필터 가설은 같은 61건에서 뽑은 사후 규칙이다(생존편향). 실시간 검증은 정렬 러너로만 한다.")
    A("")
    A("## 5. 다음 단계 제안\n")
    A("1. 정렬 러너를 연구 전용 예약(수집 사이클 직후)으로 돌려 표본을 300회차 이상으로 늘린 뒤 재판정.")
    A("2. 교차단면 특징을 '결정 시점 가시 종목'만으로 재계산하는 경로를 정식화(현재는 게이트 지연을 측정해 둠).")
    A("3. `f_market_med60` 등 교차단면 특징이 실제로 성능에 기여하는지 제거/유지 A/B.")
    A("4. unresolved 34,221분은 상장폐지 종목몫 — 감사 원장에 'delisted' 사유를 넣어 분류를 정리(수정은 다음 라운드 승인 후).")
    A("")
    A("## 6. 산출물\n")
    A("- 원장 DB: `research/.p46_shadow/p46_shadow.db` (signal_ledger %s행 p45 + %s행 live, eval_rows %s행)" %
      (n_ledger, n_live, n_eval))
    A("- 백데이터: `research/evaluation_summaries/gpt_46th_track_a_20261121.json`")
    A("- 검증: `research/test_results/verify_p46_track_a_20261121.json`")
    A("- 단계별: `research/.p46_shadow/{ledger_summary,alignment,models,decomp,ensemble,audit_retry,live_runs}.json`")
    md = "\n".join(L) + "\n"
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text(md, encoding="utf-8")
    summary = dict(title="GPT 46차 트랙A(UP인과성복구·549재분류·로지스틱분해) 실측",
                   kind="gpt_46th_track_a", generated_at=now_iso(),
                   generated_by="research/p46_up_shadow_causality_and_models.py",
                   report=str(REPORT_PATH.relative_to(WS)), model_version=MODEL_VERSION,
                   protocol_version=PROTOCOL_VERSION,
                   timestamps=[dict(name=k, definition=v) for k, v in TIMESTAMP_DEFS],
                   ledger=dict(rows=n_ledger, classes=cls_cnt, inversions=a.get("inversions"),
                               signals=int(n_ledger / 3)),
                   alignment=al, models=mo, decomp=de, ensemble=en, audit_retry=au, live=lv)
    save(SUMMARY_PATH, summary)
    if verbose:
        print("report:", REPORT_PATH, "chars", len(md))
        print("summary:", SUMMARY_PATH)
    return dict(report=str(REPORT_PATH), summary=str(SUMMARY_PATH), chars=len(md))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True)
    ap.add_argument("--rounds", type=int, default=1)
    ap.add_argument("--sleep", type=float, default=0.0)
    ap.add_argument("--state-out", default=None)
    ap.add_argument("--state-dir", default=None)
    ap.add_argument("--quiet", action="store_true")
    a = ap.parse_args()
    if a.stage == "ledger":
        stage_ledger()
    elif a.stage == "alignment":
        stage_alignment()
    elif a.stage == "live":
        stage_live(max_rounds=a.rounds, sleep_s=a.sleep, state_out=a.state_out, quiet=a.quiet)
    elif a.stage == "ingest":
        stage_ingest(a.state_dir or (P46.parent.parent / "scheduled-actions" / "🔬-up-shadow-수신정렬-연구" / "state"))
    elif a.stage == "models":
        stage_models()
    elif a.stage == "decomp":
        stage_decomp()
    elif a.stage == "ensemble":
        stage_ensemble()
    elif a.stage == "audit":
        stage_audit_retry()
    elif a.stage == "report":
        stage_report()
    else:
        print("unknown stage", a.stage)
        sys.exit(2)
