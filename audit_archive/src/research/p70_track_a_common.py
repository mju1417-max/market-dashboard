#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p70_track_a_common.py — 제70차 트랙A 공용(진입 인과성·중복방지·운영복구 점검).

절대 경계
  · 운영 원본·DB·예약·GitHub push·자동매매는 **읽기 전용**. 승인 전 어떤 운영 파일도 바꾸지 않는다.
  · p69·p68 산출물(`research/p69_track_b_*.py`, `research/.p69_track_b/`, `research/.p69_track_a/`,
    `research/.p68_track_b/`, `research/.p66_track_a/`)은 읽기 전용 참고(순수 함수·상수 임포트만).
  · 쓰기는 아래 p70 전용 경로뿐.
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import p69_track_b_common as C69      # noqa: E402  (읽기 전용)
import p68_track_b_multimarket as M68  # noqa: E402  (읽기 전용)
import p71_ledger_ext as EX_P71         # noqa: E402  (제71차: pred_id 단일 규약)

ROOT = Path("<WORKSPACE>/research")
WS = Path("<WORKSPACE>")
OUT70 = ROOT / ".p70_track_a"
MM70 = OUT70 / "mm"
LIVE70 = OUT70 / "p70_live_ledger.db"
LOGS = OUT70 / "logs"
DIFFS = OUT70 / "diffs"

REPORT = ROOT / "reports" / "gpt_70th_track_a_20261123.md"
BACKDATA = ROOT / "evaluation_summaries" / "gpt_70th_track_a_20261123.json"
VERIFY = ROOT / "test_results" / "verify_p70_track_a_20261123.json"

KST = C69.KST
UTC = C69.UTC
TICK = C69.TICK
HORIZ = C69.HORIZ
HB = C69.HB
MARKETS = C69.MARKETS
FEATS = C69.FEATS
NF = C69.NF
LKEYS = C69.LKEYS
LI = C69.LI
WINDOWS = C69.WINDOWS
PURGE = C69.PURGE
LEDGER69 = C69.LEDGER69
MM69 = C69.MM69

now_kst = C69.now_kst
kst = C69.kst
r_ = C69.r_
jsave = C69.jsave
jload = C69.jload
sha = C69.sha
sha_obj = C69.sha_obj
ro = C69.ro
auc = C69.auc
ece = C69.ece
send_telegram = C69.send_telegram
ts_iso = C69.ts_iso
data_end = C69.data_end
in_session = C69.in_session
utcnow = C69.utcnow


# ─────────────────────────────────────────────────────────── 결정적 pred_id (3항)
def make_pred_id(market: str, symbol: str, decision_bar_ts: int, model_version: str) -> str:
    """(market, symbol, decision_bar_ts, model_version) 만으로 결정되는 예측 ID.

    생성시각(created_at)은 **입력에서 제외**한다 — 같은 입력이면 몇 번을 다시 만들어도 같은 ID.
    제71차 3항: 트랙A·트랙B가 같은 구현(`p71_ledger_ext.canonical_pred_id`)을 쓴다.
    (제70차 트랙A 식과 비트 단위로 동일 — 기존 ID 불변)
    """
    return EX_P71.canonical_pred_id(market, symbol, decision_bar_ts, model_version)


# ─────────────────────────────────────────────────────────── LIVE 원장 DDL
LIVE_DDL = """
-- 최초 예측: 불변 원장(생성시각 포함 '예측 내용'은 여기서 바뀌지 않는다)
CREATE TABLE IF NOT EXISTS predictions(
 pred_id TEXT PRIMARY KEY,
 record_type TEXT NOT NULL CHECK(record_type IN ('LIVE_PROSPECTIVE_SHADOW')),
 market TEXT NOT NULL,
 symbol TEXT NOT NULL,
 decision_bar_ts INTEGER NOT NULL,      -- 판단 5분봉 시작(epoch, 초)
 decision_ts INTEGER NOT NULL,          -- 판단시각 = 봉마감 + 지연(수신정렬 반영)
 model_version TEXT NOT NULL,
 model_sha256 TEXT,
 feature_sha256 TEXT,
 model_trained_at INTEGER,
 model_label_cutoff_ts INTEGER,
 receipt_at INTEGER,                    -- 마지막 1분봉 영수증 수신시각(실측). 없으면 NULL
 first_created_at INTEGER NOT NULL,     -- 최초 예측 생성시각(이후 재시도에도 불변)
 first_run_id TEXT,
 entry_plan_ts INTEGER NOT NULL,        -- 인과 진입 시각 = max(created, receipt) 이상인 첫 5분봉 시작
 entry_plan_kind TEXT NOT NULL,         -- NEXT_5M_OPEN_AFTER_DECISION
 entry_causal_ok INTEGER NOT NULL,      -- entry_plan_ts >= max(first_created_at, receipt_at)
 price REAL,
 rank_24h INTEGER,
 probs TEXT NOT NULL,                   -- 4기간 × 9항목 예측(JSON, 키 정렬)
 probs_sha256 TEXT NOT NULL,            -- probs JSON 의 SHA-256(변경 감지)
 note TEXT
);
CREATE INDEX IF NOT EXISTS ix_p70_pred_bar ON predictions(market, decision_bar_ts);

-- 확률 변경분: 별도 append-only 테이블(최초 예측은 건드리지 않는다)
CREATE TABLE IF NOT EXISTS prediction_revisions(
 rev_id INTEGER PRIMARY KEY AUTOINCREMENT,
 pred_id TEXT NOT NULL,
 created_at INTEGER NOT NULL,
 run_id TEXT,
 reason TEXT NOT NULL,                  -- PROBABILITY_CHANGED / MODEL_CHANGED / PROBABILITY_SAME
 probs TEXT NOT NULL,
 probs_sha256 TEXT NOT NULL,
 prev_sha256 TEXT,
 p5_24h REAL,
 p5_24h_prev REAL,
 UNIQUE(pred_id, created_at, probs_sha256)
);
CREATE INDEX IF NOT EXISTS ix_p70_rev_pred ON prediction_revisions(pred_id);

-- 재시도·중복 관측용 가변 카운터(불변 원장과 분리)
CREATE TABLE IF NOT EXISTS prediction_touch(
 pred_id TEXT PRIMARY KEY,
 n_seen INTEGER NOT NULL,
 n_dup INTEGER NOT NULL,
 first_seen_at INTEGER NOT NULL,
 last_seen_at INTEGER NOT NULL
);

-- 진입 봉이 실제로 생긴 뒤 1회 기록(append-only)
CREATE TABLE IF NOT EXISTS entry_fills(
 pred_id TEXT PRIMARY KEY,
 entry_ts INTEGER NOT NULL,
 entry_px REAL,
 filled_at INTEGER NOT NULL,
 source TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS live_runs(
 run_id TEXT PRIMARY KEY,
 market TEXT,
 started_at INTEGER, ended_at INTEGER,
 n_input INTEGER, n_new INTEGER, n_dup INTEGER, n_rev INTEGER, n_error INTEGER,
 status TEXT, note TEXT
);

CREATE TRIGGER IF NOT EXISTS trg_p70_pred_no_update BEFORE UPDATE ON predictions
BEGIN SELECT RAISE(ABORT,'predictions immutable'); END;
CREATE TRIGGER IF NOT EXISTS trg_p70_pred_no_delete BEFORE DELETE ON predictions
BEGIN SELECT RAISE(ABORT,'predictions immutable'); END;
CREATE TRIGGER IF NOT EXISTS trg_p70_rev_no_update BEFORE UPDATE ON prediction_revisions
BEGIN SELECT RAISE(ABORT,'prediction_revisions append-only'); END;
CREATE TRIGGER IF NOT EXISTS trg_p70_rev_no_delete BEFORE DELETE ON prediction_revisions
BEGIN SELECT RAISE(ABORT,'prediction_revisions append-only'); END;
CREATE TRIGGER IF NOT EXISTS trg_p70_fill_no_update BEFORE UPDATE ON entry_fills
BEGIN SELECT RAISE(ABORT,'entry_fills append-only'); END;

CREATE VIEW IF NOT EXISTS v_dedup_counts AS
 SELECT market, count(*) AS n_rows, count(DISTINCT pred_id) AS n_unique
 FROM predictions GROUP BY market;
"""


def live_open(path=None, fresh=False) -> sqlite3.Connection:
    path = Path(path or LIVE70)
    OUT70.mkdir(parents=True, exist_ok=True)
    if fresh and path.exists():
        for p in (path, Path(str(path) + "-wal"), Path(str(path) + "-shm")):
            if p.exists():
                p.unlink()
    con = sqlite3.connect(str(path), timeout=30, isolation_level=None)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA synchronous=NORMAL")
    con.execute("PRAGMA busy_timeout=30000")
    con.executescript(LIVE_DDL)
    return con


def probs_json(probs: dict) -> str:
    return json.dumps(probs, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def ceil5(ts: int) -> int:
    """ts 이상인 첫 5분 경계(epoch)."""
    return int((int(ts) + TICK - 1) // TICK * TICK)
