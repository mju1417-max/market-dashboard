#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p70_track_b_common.py — 제70차 트랙B 공용(증분 LIVE·자동 확정·경쟁 규칙 고정).

경계(절대)
  · 운영 수집기·동결전략·예산·모의투자/실거래·운영 원장: **읽기 전용**.
  · p68/p69 산출물(`research/.p68_track_b/`, `research/.p69_track_b/`, `research/p6*_track_b_*.py`):
    읽기 전용 참고(임포트·SELECT 만). p69 원장은 `mode=ro` 로만 연다.
  · 쓰기: `research/.p70_track_b/` + p70 보고서·백데이터·검증 JSON 경로뿐.
  · 자동주문 0 · 유료 0 · 신규 예약 0 · GitHub push 0 · 원본 삭제 0 · 운영 변경 0.

제70차 트랙B 축(지시서 #13441 5·6·8항)
  5) 증분 LIVE 예측: 상태 캐시(원시 5분 격자) + 신규봉만 반영 + 사전학습 모델/특징 버전 고정
     + 종목별 5개 1분봉 완결·수신 증거 + 파일 락 + 결정적 pred_id.
  6) 결과 원장 자동 확정: 6상태(NOT_MATURED·READY_UNPROCESSED·CONFIRMED·NO_DATA·NO_FILL·DATA_STALE),
     휴장 공백과 무거래 구분, 5분봉 5개 1분봉 완결 검증, 생성시각 이전 체결 금지.
  8) 3시장 경쟁 규칙 사전 고정: C1(승격 불가 기준선)·P1/P2(동결) 유지, C/G/E 개별·결합 사전 고정.
"""
from __future__ import annotations

import fcntl
import hashlib
import json
import os
import sqlite3
import sys
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import p68_track_b_common as C68          # noqa: E402  읽기 전용 공용(경로·해시·텔레그램)
import p68_track_b_multimarket as M68     # noqa: E402  읽기 전용 순수 함수·설정
import p69_track_b_common as C69          # noqa: E402  읽기 전용(p69 경로·receipt_map)

ROOT = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
OUT70 = Path(__file__).resolve().parent.parent / "state70"   # 72차 격리 스모크: 샌드박스
STATE70 = OUT70 / "state"
LEDGER70 = OUT70 / "p70_multimarket_ledger.db"
LOCK70 = OUT70 / "live.lock"
FROZEN_RULES = OUT70 / "competing_rules_frozen.json"
P69_LEDGER = C69.LEDGER69                 # 읽기 전용

REPORT = ROOT / "reports" / "gpt_70th_track_b_20261123.md"
BACKDATA = ROOT / "evaluation_summaries" / "gpt_70th_track_b_20261123.json"
VERIFY = ROOT / "test_results" / "verify_p70_track_b_20261123.json"

KST = C68.KST
UTC = C68.UTC
TICK = M68.TICK
HORIZ = M68.HORIZ
HB = M68.HB
MARKETS = M68.MARKETS
FEATS = M68.FEATS
NF = M68.NF
LI = M68.LI
LKEYS = M68.LKEYS
WINDOWS = M68.WINDOWS

FEATURE_VERSION = "p69-mm-purged-v1-features-frozen"
MODEL_VARIANT = "purged"
RECEIPT = C69.RECEIPT

now_kst = C68.now_kst
kst = C68.kst
r_ = C68.r_
jsave = C68.jsave
jload = C68.jload
sha = C68.sha
sha_obj = C68.sha_obj
ro = C68.ro
in_session = M68.in_session
data_end = M68.data_end
send_telegram = C68.send_telegram

HORIZON_KEYS = ("2h", "6h", "24h", "72h")
STATE_NAMES = ("NOT_MATURED", "READY_UNPROCESSED", "CONFIRMED", "NO_DATA", "NO_FILL", "DATA_STALE")

# 상태 판정 파라미터(사전 고정)
STALE_FEED_S = 900          # 시장 개장 중 피드가 이만큼 밀리면 DATA_STALE(재시도)
CLOSE_TOL_S = 600           # 휴장 직전 마지막 봉 허용 간격
MAX_FILL_WAIT_S = 3600      # 생성 후 체결 대기 상한
COVER_HORIZON_S = 190 * 60  # 수집기 1회 요청 상한 200분 − 안전 10분(무거래 증거 창)

# p68/p69와 동일한 비용·기준선(재사용, 재최적화 없음)
CUT_C1 = C68.CUT            # 0.861486
COOLDOWN_MIN_C1 = C68.COOLDOWN_MIN   # 360


def utcnow() -> int:
    return int(datetime.now(UTC).timestamp())


def log_stage(msg: str) -> None:
    """실행 로그(단계·실측) — 연구 경로에만 쓴다."""
    p = OUT70 / "logs" / "stages.log"
    p.parent.mkdir(parents=True, exist_ok=True)
    with open(p, "a", encoding="utf-8") as f:
        f.write(f"{now_kst()} {msg}\n")


def ts_iso(s: str) -> int:
    return M68.ts_iso(s)


def hz_seconds(hz: str) -> int:
    return HORIZ[hz]


def horizon_bins(hz: str) -> int:
    return HB[hz]


# ─────────────────────────────────────────────────────────────── 원장
HZCOLS = list(C69.HZCOLS)

DDL = f"""
CREATE TABLE IF NOT EXISTS predictions(
 pred_id TEXT PRIMARY KEY,
 record_type TEXT NOT NULL,
 source TEXT NOT NULL,                    -- p70_live_fast / p69_live_import
 src_pred_id TEXT,
 market TEXT NOT NULL, symbol TEXT NOT NULL,
 decision_ts INTEGER NOT NULL,            -- 수신정렬 결정시각 = max(봉마감+lag, 5개 1분봉 최종 수신)
 round_ts INTEGER,                        -- 판단 5분봉 시작
 bar_close_ts INTEGER,                    -- 판단 5분봉 마감
 actual_created_utc INTEGER NOT NULL,     -- 실제 생성 시스템 UTC
 lag_s REAL,
 minutes_present INTEGER,                 -- 5개 1분봉 중 봉 존재 수(0..5)
 minutes_no_trade INTEGER,                -- 봉 없음이 '무거래'로 증명된 수
 minutes_not_collected INTEGER,           -- 봉 없음이 '미수집'인 수
 last1m_received_at INTEGER,              -- 마지막 1분봉 실측 수신시각(NULL 허용)
 receipt_proven INTEGER NOT NULL,         -- 1=5개 1분봉 완결 검증 + 수신≤결정
 feature_version TEXT, feature_sha256 TEXT, n_features INTEGER,
 model_version TEXT, model_sha256 TEXT,
 model_trained_at INTEGER, model_label_cutoff_ts INTEGER,
 session TEXT, tick_id TEXT, load_condition TEXT,
 price_last REAL, rank_in_market INTEGER, n_market_rows INTEGER, burst_size INTEGER,
 {" ,".join(f"{c} REAL" for c in HZCOLS)},
 feat_json TEXT, prov TEXT, source_ref TEXT);
CREATE INDEX IF NOT EXISTS ix70_pred_mk ON predictions(market, decision_ts);
CREATE INDEX IF NOT EXISTS ix70_pred_src ON predictions(source, market);

CREATE TABLE IF NOT EXISTS outcomes(
 pred_id TEXT, horizon TEXT, market TEXT, symbol TEXT,
 decision_ts INTEGER, fill_ts INTEGER, fill_bar_ts INTEGER, fill_price REAL,
 fill_rule TEXT, entry_delay_s REAL, window_end_ts INTEGER,
 end_bar_ts INTEGER, end_price REAL, end_rule TEXT, label_end_ts INTEGER,
 session_closed_min REAL, observed_min REAL,
 n_bars INTEGER, n_bars_checked INTEGER, n_bars_incomplete_excluded INTEGER,
 hit5 INTEGER, hit10 INTEGER, hit20 INTEGER, mfe REAL, mae REAL, t5_min REAL,
 tp_first INTEGER, sl_first INTEGER, r_close REAL, net_pct REAL,
 confirmed_at INTEGER, note TEXT,
 PRIMARY KEY(pred_id, horizon));
CREATE INDEX IF NOT EXISTS ix70_out_hz ON outcomes(horizon, market);

CREATE TABLE IF NOT EXISTS prediction_status(
 pred_id TEXT, horizon TEXT, market TEXT, symbol TEXT,
 status TEXT NOT NULL, reason TEXT, detail TEXT,
 fill_ts INTEGER, window_end_ts INTEGER, label_end_ts INTEGER,
 evaluated_at INTEGER, run_id TEXT,
 PRIMARY KEY(pred_id, horizon));
CREATE INDEX IF NOT EXISTS ix70_st ON prediction_status(status, market, horizon);

CREATE TABLE IF NOT EXISTS status_history(
 pred_id TEXT, horizon TEXT, status TEXT, reason TEXT, detail TEXT, at INTEGER, run_id TEXT);
CREATE INDEX IF NOT EXISTS ix70_hist ON status_history(pred_id, horizon, at);

CREATE TABLE IF NOT EXISTS ticks(
 tick_id TEXT PRIMARY KEY, market TEXT, status TEXT,
 started_at INTEGER, ended_at INTEGER,
 n_universe INTEGER, n_symbols_bar INTEGER, n_eligible INTEGER, n_pred INTEGER, n_dup INTEGER,
 n_blocked_minutes INTEGER, n_blocked_receipt INTEGER, n_blocked_stale INTEGER,
 t_load_ms REAL, t_update_ms REAL, t_feat_ms REAL, t_pred_ms REAL, t_write_ms REAL, total_ms REAL,
 rss_mb REAL, load_condition TEXT, note TEXT, detail_json TEXT);

CREATE TABLE IF NOT EXISTS symbol_receipts(
 tick_id TEXT, market TEXT, symbol TEXT, bar_ts INTEGER,
 minutes_present INTEGER, minutes_no_trade INTEGER, minutes_not_collected INTEGER,
 last1m_received_at INTEGER, in_session INTEGER, age_s REAL,
 verdict TEXT, blocked_reason TEXT, PRIMARY KEY(tick_id, market, symbol));

CREATE TABLE IF NOT EXISTS confirm_runs(
 run_id TEXT PRIMARY KEY, started_at INTEGER, ended_at INTEGER,
 n_targets INTEGER, n_ready INTEGER, n_confirmed_this_run INTEGER,
 counts_json TEXT, note TEXT);

CREATE TABLE IF NOT EXISTS run_meta(key TEXT PRIMARY KEY, value TEXT);

CREATE TRIGGER IF NOT EXISTS trg70_pred_no_update BEFORE UPDATE ON predictions
BEGIN SELECT RAISE(ABORT,'predictions immutable'); END;
CREATE TRIGGER IF NOT EXISTS trg70_pred_no_delete BEFORE DELETE ON predictions
BEGIN SELECT RAISE(ABORT,'predictions immutable'); END;
CREATE TRIGGER IF NOT EXISTS trg70_out_no_update BEFORE UPDATE ON outcomes
BEGIN SELECT RAISE(ABORT,'outcomes immutable'); END;
CREATE TRIGGER IF NOT EXISTS trg70_out_no_delete BEFORE DELETE ON outcomes
BEGIN SELECT RAISE(ABORT,'outcomes immutable'); END;
"""


def db_open(path=LEDGER70, fresh=False) -> sqlite3.Connection:
    OUT70.mkdir(parents=True, exist_ok=True)
    if fresh and Path(path).exists():
        Path(path).unlink()
    con = sqlite3.connect(str(path), timeout=30)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA synchronous=NORMAL")
    con.execute("PRAGMA temp_store=MEMORY")
    con.executescript(DDL)
    con.commit()
    return con


@contextmanager
def file_lock(path=LOCK70, timeout=120.0):
    """회차 중복 실행 방지 — 배타 flock(블로킹, timeout 초과 시 예외)."""
    OUT70.mkdir(parents=True, exist_ok=True)
    f = open(path, "w")
    t0 = time.monotonic()
    got = False
    try:
        while True:
            try:
                fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                got = True
                break
            except BlockingIOError:
                if time.monotonic() - t0 > timeout:
                    raise TimeoutError(f"lock busy > {timeout}s: {path}")
                time.sleep(0.2)
        yield f
    finally:
        if got:
            try:
                fcntl.flock(f.fileno(), fcntl.LOCK_UN)
            except Exception:                    # noqa: BLE001
                pass
        f.close()


def model_path(mk):
    return OUT70.parent / ".p69_track_b" / "mm" / f"models_{MODEL_VARIANT}" / f"{mk}.pkl"


def model_meta(mk):
    return jload(OUT70.parent / ".p69_track_b" / "mm" / f"models_{MODEL_VARIANT}" / f"{mk}_meta.json") or {}


def load_model(mk):
    import pickle
    with open(model_path(mk), "rb") as f:
        return pickle.load(f)


def pred_id(mk: str, sym: str, last_bar_ts: int, model_version: str, feature_sha: str) -> str:
    """결정적 pred_id — 생성시각·회차를 넣지 않는다(재실행·재시도·동시 실행 중복 0)."""
    return "p70-" + sha_obj([mk, sym, int(last_bar_ts), model_version or "", feature_sha or ""])[:28]


def rss_mb():
    try:
        with open("/proc/self/statm") as f:
            v = int(f.read().split()[1])
        return round(v * os.sysconf("SC_PAGE_SIZE") / 1e6, 1)
    except Exception:                            # noqa: BLE001
        return None


# ─────────────────────────────────────────────────────────────── 수집기 원천(읽기 전용)
def candles_1m(mk, syms, t_from, t_to, chunk=300):
    """1분봉 → {sym: {ts,open,high,low,close,volume,price}} (UTC epoch int). 텍스트/정수 ts 둘 다."""
    cfg = MARKETS[mk]
    con = ro(cfg["db"])
    ttype = con.execute("select typeof(ts_utc) from candles_1m limit 1").fetchone()[0]
    is_txt = (ttype == "text")
    a = datetime.fromtimestamp(int(t_from), UTC).strftime("%Y-%m-%dT%H:%M:%S") if is_txt else int(t_from)
    b = datetime.fromtimestamp(int(t_to), UTC).strftime("%Y-%m-%dT%H:%M:%S") if is_txt else int(t_to)
    out = {}
    want = sorted(set(map(str, syms)))
    for i in range(0, len(want), chunk):
        part = want[i:i + chunk]
        marks = ",".join("?" * len(part))
        rows = con.execute(
            f"select {cfg['key']}, ts_utc, open, high, low, close, volume from candles_1m "
            f"where {cfg['key']} in ({marks}) and ts_utc>=? and ts_utc<=? order by {cfg['key']}, ts_utc",
            (*part, a, b)).fetchall()
        for k, ts, o, h, l, c, v in rows:
            d = out.setdefault(str(k), {"ts": [], "open": [], "high": [], "low": [], "close": [], "volume": []})
            if is_txt:
                d["ts"].append(int(np.datetime64(str(ts)[:19], "s").astype(np.int64)))
            else:
                d["ts"].append(int(ts))
            d["open"].append(o); d["high"].append(h); d["low"].append(l)
            d["close"].append(c); d["volume"].append(v)
    con.close()
    for d in out.values():
        for k in d:
            d[k] = np.asarray(d[k], dtype=np.float64)
    return out


def fetch_log(mk, syms=None):
    """수집기 fetch_log → {sym: (last_fetched_ts, status)}. '무거래 증거'의 근거로만 쓴다."""
    cfg = MARKETS[mk]
    con = ro(cfg["db"])
    cols = [r[1] for r in con.execute("PRAGMA table_info(fetch_log)")]
    out = {}
    if syms is None:
        for k, lf, st in con.execute(f"select {cfg['key']}, last_fetched_at, status from fetch_log"):
            out[str(k)] = (_parse_ts(lf), str(st))
    else:
        want = sorted(set(map(str, syms)))
        for i in range(0, len(want), 300):
            part = want[i:i + 300]
            marks = ",".join("?" * len(part))
            for k, lf, st in con.execute(
                    f"select {cfg['key']}, last_fetched_at, status from fetch_log where {cfg['key']} in ({marks})",
                    tuple(part)):
                out[str(k)] = (_parse_ts(lf), str(st))
    con.close()
    return out


def _parse_ts(v):
    if v is None:
        return None
    if isinstance(v, (int, float)):
        return int(v)
    s = str(v)
    try:
        return int(datetime.fromisoformat(s).timestamp())
    except Exception:                            # noqa: BLE001
        try:
            return int(np.datetime64(s[:19], "s").astype(np.int64))
        except Exception:                        # noqa: BLE001
            return None


def receipts(mk, syms, t_from, t_to, chunk=300):
    """bar_receipts → {(sym, bar_ts): received_at} (해당 창)."""
    cfg = RECEIPT[mk]
    con = ro(cfg["db"])
    out = {}
    want = sorted(set(map(str, syms)))
    for i in range(0, len(want), chunk):
        part = want[i:i + chunk]
        marks = ",".join("?" * len(part))
        for k, bt, ra in con.execute(
                f"select {cfg['key']}, bar_ts, received_at from bar_receipts "
                f"where {cfg['key']} in ({marks}) and bar_ts>=? and bar_ts<=?",
                (*part, int(t_from), int(t_to))):
            out[(str(k), int(bt))] = int(ra)
    con.close()
    return out


def universe(mk):
    return sorted(set(map(str, M68.market_universe(mk))))
