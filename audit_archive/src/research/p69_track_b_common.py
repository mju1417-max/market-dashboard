#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p69_track_b_common.py — 제69차 트랙B 공용(교정 원장·누수 감사·LIVE 전용).

경계(절대)
  · 운영 수집기·동결전략·예산·모의투자/실거래·운영 원장: **읽기 전용**.
  · p68 산출물(`research/.p68_track_b/`, `research/p68_track_b_*.py`): 읽기 전용 참고(순수 함수 임포트만).
  · 쓰기: `research/.p69_track_b/` 및 p69 보고서·백데이터·검증 JSON 경로뿐.
  · 자동주문 0 · 유료 0 · 신규 예약 0 · GitHub push 0 · 원본 삭제 0 · 운영 변경 0.

제69차 교정 축
  1) 원장 분리: `record_type` ∈ {HISTORICAL_REPLAY, LIVE_PROSPECTIVE_SHADOW} + `actual_created_utc`
  2) 상태 분리: CONFIRMED / NOT_MATURED / READY_UNPROCESSED / NO_DATA (단일 PENDING 금지)
  3) 영수증: 5분봉 완결은 **마지막 1분봉(bar_ts+240) 영수증**으로만 인정.
     없으면 RECEIPT_MISSING(수신시각 임의 생성 금지), KR/US 가정값은 ASSUMED_120S_NOT_PROVEN.
  4) 누수 감사: 라벨 종료(label_end) ≤ 컷오프 purge + embargo, 모델 정보시점 ≤ 결정시각.
"""
from __future__ import annotations

import json
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import p68_track_b_common as C68          # noqa: E402  읽기 전용 공용 도우미
import p68_track_b_multimarket as M68     # noqa: E402  읽기 전용 순수 함수·설정

ROOT = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
OUT69 = ROOT / ".p69_track_b"
MM69 = OUT69 / "mm"
LEDGER69 = OUT69 / "p69_multimarket_ledger.db"
P68OUT = ROOT / ".p68_track_b"
P68_LEDGER = P68OUT / "multi_market_ledger.db"

REPORT = ROOT / "reports" / "gpt_69th_track_b_20261123.md"
BACKDATA = ROOT / "evaluation_summaries" / "gpt_69th_track_b_20261123.json"
VERIFY = ROOT / "test_results" / "verify_p69_track_b_20261123.json"

KST = C68.KST
UTC = C68.UTC
TICK = M68.TICK
HORIZ = M68.HORIZ
HB = M68.HB
MARKETS = M68.MARKETS
FEATS = M68.FEATS
NF = M68.NF
LKEYS = M68.LKEYS
LI = M68.LI
WINDOWS = M68.WINDOWS

# 시장별 영수증 원천(운영 수집기 DB, 읽기 전용)
RECEIPT = {
    "UP": dict(db=C68.UP_DB, key="market"),
    "KR": dict(db=C68.KR_DB, key="symbol"),
    "US": dict(db=C68.US_DB, key="symbol"),
}

# ── 제69차 누수 교정 창(사전 고정, p68 창에서 파생)
# p68: train 11-14~11-19 / val 11-20 / replay 11-21~ (UP), train 11-11~11-17 / val 11-18 / replay 11-19~20 (KR·US)
# p69: fit  = train 전체 중 **라벨 종료 ≤ calib 시작 - embargo**
#      calib= val 전체 중 **라벨 종료 ≤ replay 시작 - embargo**
#      test = replay (p68과 동일 구간) — 라벨 종료가 test 시작 이전인 학습·보정만 사용
PURGE = {
    "UP": dict(fit=("2026-11-14", "2026-11-19"), calib=("2026-11-20", "2026-11-20"),
               test_start="2026-11-21T00:00:00+09:00", embargo_s=7200),
    "KR": dict(fit=("2026-11-11", "2026-11-17"), calib=("2026-11-18", "2026-11-18"),
               test_start="2026-11-19T00:00:00+09:00", embargo_s=7200),
    "US": dict(fit=("2026-11-11", "2026-11-17"), calib=("2026-11-18", "2026-11-18"),
               test_start="2026-11-19T00:00:00+09:00", embargo_s=7200),
}

now_kst = C68.now_kst
kst = C68.kst
r_ = C68.r_
jsave = C68.jsave
jload = C68.jload
sha = C68.sha
sha_obj = C68.sha_obj
ro = C68.ro
auc = C68.auc
ece = C68.ece
send_telegram = C68.send_telegram


def ts_iso(s: str) -> int:
    return M68.ts_iso(s)


def data_end(mk) -> int:
    return M68.data_end(mk)


def in_session(mk, ts: int) -> bool:
    return M68.in_session(mk, ts)


def db_open(path=LEDGER69, fresh=False) -> sqlite3.Connection:
    OUT69.mkdir(parents=True, exist_ok=True)
    if fresh and Path(path).exists():
        Path(path).unlink()
    con = sqlite3.connect(str(path), timeout=30)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA synchronous=NORMAL")
    con.execute("PRAGMA temp_store=MEMORY")
    con.executescript(DDL)
    con.commit()
    return con


# 4기간 × (p5,p10,p20,mfe,mae,t5,ptp,psl,pne,expnet)
HZCOLS = []
for _hz in ("2h", "6h", "24h", "72h"):
    for _k in ("p5", "p10", "p20", "mfe", "mae", "t5", "ptp", "psl", "pne", "expnet"):
        HZCOLS.append(f"{_k}_{_hz}")

DDL = f"""
CREATE TABLE IF NOT EXISTS predictions(
 pred_id TEXT PRIMARY KEY,
 record_type TEXT NOT NULL CHECK(record_type IN ('HISTORICAL_REPLAY','LIVE_PROSPECTIVE_SHADOW')),
 market TEXT NOT NULL, symbol TEXT NOT NULL,
 decision_ts INTEGER NOT NULL,            -- 시장 판단시각(봉마감+지연). 재생이면 과거 시각
 round_ts INTEGER, last_bar_ts INTEGER,   -- 판단봉(5분) 마감 / 시작
 last_bar_received_at INTEGER,            -- 실측 영수증(마지막 1분봉) 또는 NULL. 가정값 금지
 receipt_source TEXT NOT NULL,            -- BAR_RECEIPT_LAST1M / RECEIPT_MISSING / ASSUMED_120S_NOT_PROVEN
 receipt_proven INTEGER NOT NULL,         -- 1=영수증으로 완결·수신시각 ≤ 결정시각 증명
 data_age_s REAL,                         -- 초 단위(p68은 분 단위를 _s로 저장)
 actual_created_utc INTEGER NOT NULL,     -- **실제 예측 생성 시스템 UTC 시각**
 created_at_legacy INTEGER,               -- p68의 created_at(=decision_ts) 보존(감사용)
 model_version TEXT, model_sha256 TEXT, feature_sha256 TEXT,
 model_trained_at INTEGER, model_label_cutoff_ts INTEGER,
 session TEXT,
 {",".join(f"{c} REAL" for c in HZCOLS)},
 tradeable INTEGER, rank_24h INTEGER, rank_prev INTEGER, p5_24h_prev REAL,
 dp5_24h REAL, drank_24h INTEGER, price REAL, prov TEXT, source_ref TEXT);
CREATE INDEX IF NOT EXISTS ix69_pred_round ON predictions(market, decision_ts);
CREATE INDEX IF NOT EXISTS ix69_pred_type ON predictions(record_type, market);
CREATE TABLE IF NOT EXISTS outcomes(
 pred_id TEXT, horizon TEXT, decision_ts INTEGER, window_end_ts INTEGER, label_end_ts INTEGER,
 confirmed_at INTEGER, hit5 INTEGER, hit10 INTEGER, hit20 INTEGER, mfe REAL, mae REAL,
 t5_min REAL, tp_first INTEGER, sl_first INTEGER, r_close REAL, net_pct REAL,
 receipt_proven INTEGER, PRIMARY KEY(pred_id,horizon));
CREATE TABLE IF NOT EXISTS prediction_status(
 pred_id TEXT, horizon TEXT, market TEXT, decision_ts INTEGER, declared_end_ts INTEGER,
 label_end_ts INTEGER, status TEXT NOT NULL, reason TEXT, evaluated_at INTEGER,
 PRIMARY KEY(pred_id,horizon));
CREATE INDEX IF NOT EXISTS ix69_st ON prediction_status(status, market, horizon);
CREATE TABLE IF NOT EXISTS run_meta(key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS receipts_audit(
 market TEXT, n_rows INTEGER, receipt_missing INTEGER, received_after_decision INTEGER,
 proven INTEGER, assumed_unproven INTEGER, partial_minutes INTEGER, audited_at INTEGER,
 PRIMARY KEY(market, audited_at));
CREATE TABLE IF NOT EXISTS ticks(
 tick_id TEXT PRIMARY KEY, market TEXT, round_ts INTEGER, decision_ts INTEGER,
 n_rows INTEGER, n_pred INTEGER, n_blocked_receipt INTEGER, n_not_matured INTEGER,
 elapsed_ms REAL, rss_mb REAL, status TEXT, note TEXT, at INTEGER);
CREATE TABLE IF NOT EXISTS live_proof(
 check_id TEXT PRIMARY KEY, market TEXT, tick_id TEXT, n_rows INTEGER,
 actual_created_utc INTEGER, latest_bar_ts INTEGER, decision_ts INTEGER,
 window_end_2h INTEGER, created_after_bar INTEGER, created_before_window_end INTEGER,
 model_trained_at INTEGER, model_label_cutoff_ts INTEGER, note TEXT, at INTEGER);
CREATE TRIGGER IF NOT EXISTS trg69_pred_no_update BEFORE UPDATE ON predictions
BEGIN SELECT RAISE(ABORT,'predictions immutable'); END;
CREATE TRIGGER IF NOT EXISTS trg69_pred_no_delete BEFORE DELETE ON predictions
BEGIN SELECT RAISE(ABORT,'predictions immutable'); END;
CREATE TRIGGER IF NOT EXISTS trg69_out_no_update BEFORE UPDATE ON outcomes
BEGIN SELECT RAISE(ABORT,'outcomes immutable'); END;
CREATE TRIGGER IF NOT EXISTS trg69_out_no_delete BEFORE DELETE ON outcomes
BEGIN SELECT RAISE(ABORT,'outcomes immutable'); END;
CREATE VIEW IF NOT EXISTS status_counts AS
 SELECT record_type, market, horizon, status, count(*) AS n
 FROM prediction_status s JOIN predictions p USING(pred_id)
 GROUP BY record_type, market, horizon, status;
"""


def utcnow() -> int:
    return int(datetime.now(UTC).timestamp())


def receipt_map(mk, pairs, pad=900):
    """5분봉 완결 영수증: (sym, bar5_start) → 마지막 1분봉(bar5+240) received_at 또는 None.

    반환: (last1m: dict, minutes_present: dict[(sym,bar5)] → 0..5)
    """
    cfg = RECEIPT[mk]
    key = cfg["key"]
    syms = sorted({s for s, _ in pairs})
    lo = min(b for _, b in pairs)
    hi = max(b for _, b in pairs) + 300
    con = ro(cfg["db"])
    last1m = {}
    minutes = {}
    CH = 300
    for i in range(0, len(syms), CH):
        chunk = syms[i:i + CH]
        marks = ",".join("?" * len(chunk))
        for k, bt, ra in con.execute(
                f"select {key}, bar_ts, received_at from bar_receipts "
                f"where {key} in ({marks}) and bar_ts>=? and bar_ts<=?",
                (*chunk, lo, hi)):
            bt = int(bt)
            b5 = (bt // 300) * 300
            minutes[(str(k), b5)] = minutes.get((str(k), b5), 0) + 1
            if bt == b5 + 240:
                last1m[(str(k), b5)] = int(ra)
    con.close()
    return last1m, minutes
