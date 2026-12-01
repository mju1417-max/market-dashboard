#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
p55_prospective_shadow_runner.py — GPT 「제55차 독립검증 결과에 따른 긴급 수정 지시」 P0~P3 실행기

하는 일
  · 54차에서 2026-11-22 08:24:02 KST 에 동결된 두 원형(P1_rule_struct, P2_natural_rule_chase_demote)을
    **동결된 규칙·게이트·예산·쿨다운 그대로** 평가한다. 규칙도 게이트도 완화하지 않는다.
  · 5분 주기 1회 실행(=1 tick). Upbit Public WebSocket(30단 호가 + 1분봉)을 8~10초만 구독해
    **실제 판단시각에 실제로 관측된 호가**로 진입 ask VWAP·청산 bid VWAP·호가 시각·호가 나이·
    100만원 체결가능 금액을 기록한다. REST 캔들 호출은 0건, REST 호출 자체가 0건이다.
  · 인과성 강제: 정상 신호는 모두 `first_received_at <= decision_at` 이고
    `feature_available_at <= decision_at` 이어야 한다. 위반은 신호가 아니라 `rejections` 원장에
    사유·지연초와 함께 보존된다. (KRW-POD 592초, KRW-PUFFER 586초 후착이 실측 회귀 케이스)
  · 원장은 append-only. `event_id = sha256(market|symbol|strategy_id|decision_at|feature_cutoff)[:24]`
    로 실행(run_id)과 분리해 결정론적으로 만든다. INSERT OR IGNORE + 삭제/덮어쓰기 차단 트리거.
  · `event_onset_at` 은 실제 독립 급등 사건의 시작시각만 기록한다(미확인 null, 평가 기준 봉 시각 금지).
  · 실측 전진 원장과 테스트/재생성 원장은 **물리적으로 다른 경로**에 둔다(mode=live / mode=test).

경계 (절대 제약)
  · 운영 수집기·모델·예산·D70c·실거래 코드·운영 원장은 쓰지 않는다(수집기 DB 는 mode=ro 읽기만).
  · 자동 주문 없음. 실거래 활성화 없음. 동결 전략 파라미터 변경 없음.
  · 예약 액션 등록은 하지 않는다(메인이 등록). 이 파일은 등록 전 검증용 실행기다.

실행
  python3 research/p55_prospective_shadow_runner.py --tick --db <state/prospective_shadow.db> --state-dir <state>
  python3 research/p55_prospective_shadow_runner.py --status      --db <...>
  python3 research/p55_prospective_shadow_runner.py --regression  # research/.p55_diag 쪽 테스트 원장
  python3 research/p55_prospective_shadow_runner.py --resolve-events --db <...>
  python3 research/p55_prospective_shadow_runner.py --snapshot    # 실측 원장 → .p55_prospective 미러
"""
from __future__ import annotations

import argparse
import collections
import datetime as _dt
import hashlib
import importlib.util
import json
import math
import os
import re
import signal
import sqlite3
import sys
import time
import urllib.request
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
WS_DIR = Path("<WORKSPACE>")
DIAG = RES / ".p55_diag"
PROSP = RES / ".p55_prospective"
P54_PY = RES / "p54_track_b_precursor_chasing.py"
P54_DIR = RES / ".p54_shadow"
P54_FROZEN = P54_DIR / "frozen_prototypes.json"
R1_REQ2 = P54_DIR / "r1_req2_patterns.json"
P52_PANEL = RES / ".p52_shadow" / "track_b_panel.json"
P52_QUOTES = RES / ".p52_shadow" / "track_b_quotes.json"
UP_DB = WS_DIR / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
UP_CURSOR = WS_DIR / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "collector_cursor.json"

ACTION_DIR = WS_DIR / "scheduled-actions" / "🔬-p1-p2-독립-shadow-전진"
ACTION_STATE = ACTION_DIR / "state"
LIVE_DB = ACTION_STATE / "prospective_shadow.db"
MIRROR_DB = PROSP / "prospective_shadow.db"
MIRROR_MANIFEST = PROSP / "mirror_manifest.json"

TEST_DIR = DIAG / "prospective_test"
TEST_DB = TEST_DIR / "prospective_shadow_test.db"
REGRESSION_JSON = DIAG / "p55_prospective_regression.json"
DIAG_LEDGER = DIAG / "independent_ledger.db"
TG_CONFIG = RES / ".telegram_config.json"

KST = _dt.timezone(_dt.timedelta(hours=9))
RUN_TAG = "p55-prospective-shadow/1.0.0"
SCHEMA_VERSION = "p55-prospective-ledger/1.0.0"
PROV = "prospective_shadow"

ROUND_S = 300
DECISION_LAG_S = 98.1           # fast(T+30.1s) + 처리 68s — 54차 동결 원형의 판단시각
QUOTE_BUDGET_S = 120.0          # 동결 STRUCT.quote_budget_s — 이 안의 지연은 동결 진입과 정합(frozen_consistent)
ENTRY_MAX_DELAY_S = 900.0       # 5분 폴러·수집기 지연 때문에 불가피한 최대 진입 지연(초과 시 미체결로 남긴다)
LOOKBACK_ROUNDS = 2             # 판단봉이 아직 수집기에 없으면 최대 2회차(10분)까지 되짚는다
TP_PCT, SL_PCT, HOLD_MIN = 5.0, -3.0, 60
FEE_PCT = 0.10                  # 왕복 수수료(0.05%×2). VWAP 체결가가 스프레드·임팩트를 이미 포함
ORDER_KRW = 1_000_000.0
BUDGET_PER_DAY, COOLDOWN_MIN = 15, 60
WS_URL = "wss://api.upbit.com/websocket/v1"
WS_WINDOW_S = 9.0
EXIT_WS_WINDOW_S = 4.0          # 미청산 포지션 청산 평가용 짧은 호가 창(호가는 초당 갱신)
MAX_TICK_SEC = 24.0
STALE_ALERT_MIN = 15.0
BAR_LOOKBACK_S = 2 * 86400      # 54차 폴러와 동일한 특징 창(2일)

# ── 신뢰성 4·5항: 봉 품질·호가 품질·호가잔량 한계 ────────────────────────────
QUOTE_MAX_AGE_S = 5.0           # 허용 호가 나이(초). 초과하면 stale_quote 로 차단/보류
PARTIAL_FILL_MIN_RATIO = 0.10   # 100만원 대비 이 비율 미만이면 미체결(unfilled_insufficient_depth)
BARQ_LAST_BARS = 5              # as_of 봉 직전 5봉 누락 검사(5분 특징 창과 동일 범위)
TICK_GAP_ALERT_MIN = 12.0       # 실행 누락 판정(직전 tick 과의 간격)
DIAG_JSONL_MAX = 2000

LEDGER_FIELDS = [
    "event_id", "market", "symbol", "strategy_id", "signal_id", "decision_at", "first_received_at",
    "feature_available_at", "feature_cutoff", "model_version", "model_sha256", "predicted_probability",
    "prediction_target", "prediction_horizon", "predicted_return", "event_onset_at", "entry_decision_at",
    "entry_quote_received_at", "entry_price", "entry_price_source", "exit_decision_at",
    "exit_quote_received_at", "exit_price", "exit_price_source", "realized_return", "fees", "spread_cost",
    "slippage", "net_return", "fill_status", "exit_reason", "maturity_status", "data_provenance",
]

# ── 원장 DDL (append-only: 삭제·핵심필드 변경을 트리거로 차단) ─────────────────
LEDGER_DDL = """
CREATE TABLE IF NOT EXISTS ledger(
  ledger_id               INTEGER PRIMARY KEY AUTOINCREMENT,
  event_id                TEXT NOT NULL UNIQUE,
  market                  TEXT NOT NULL CHECK(market IN ('UP','KR','US')),
  symbol                  TEXT NOT NULL,
  strategy_id             TEXT NOT NULL,
  signal_id               TEXT,
  decision_at             TEXT,
  first_received_at       TEXT,
  feature_available_at    TEXT,
  feature_cutoff          TEXT,
  model_version           TEXT,
  model_sha256            TEXT,
  predicted_probability   REAL,
  prediction_target       TEXT,
  prediction_horizon      TEXT,
  predicted_return        REAL,
  event_onset_at          TEXT,
  entry_decision_at       TEXT,
  entry_quote_received_at TEXT,
  entry_price             REAL,
  entry_price_source      TEXT,
  exit_decision_at        TEXT,
  exit_quote_received_at  TEXT,
  exit_price              REAL,
  exit_price_source       TEXT,
  realized_return         REAL,
  fees                    REAL,
  spread_cost             REAL,
  slippage                REAL,
  net_return              REAL,
  fill_status             TEXT NOT NULL,
  exit_reason             TEXT,
  maturity_status         TEXT NOT NULL,
  data_provenance         TEXT NOT NULL CHECK(data_provenance IN
        ('historical_backtest','replay','synthetic','prospective_shadow','actual_execution')),
  -- 아래부터 이 원장의 부가 필드(측정 근거)
  round_at                TEXT,
  entry_policy            TEXT,
  exit_policy             TEXT,
  decision_lag_s          REAL,
  decision_mode           TEXT,
  entry_quote_ts          TEXT,
  entry_quote_age_s       REAL,
  entry_quote_delay_s     REAL,
  entry_fillable_krw      REAL,
  entry_fillable_1m       INTEGER,
  entry_best_ask          REAL,
  entry_best_bid          REAL,
  entry_spread_pct        REAL,
  entry_book_levels       INTEGER,
  exit_quote_ts           TEXT,
  exit_quote_age_s        REAL,
  exit_quote_delay_s      REAL,
  exit_fillable_krw       REAL,
  exit_fillable_1m        INTEGER,
  exit_best_bid           REAL,
  exit_best_ask           REAL,
  exit_spread_pct         REAL,
  exit_book_levels        INTEGER,
  -- 신뢰성 4·5항: 봉 품질·잔량 부분체결
  bar_quality_json        TEXT,
  entry_filled_krw        REAL,
  entry_fill_ratio        REAL,
  exit_filled_krw         REAL,
  exit_fill_ratio         REAL,
  exit_fill_status        TEXT,
  rule_score              REAL,
  rank_score              REAL,
  chase_prob              REAL,
  gate_frozen_pass        INTEGER,
  gate_live_pass          INTEGER,
  run_id                  TEXT,
  tick_id                 TEXT,
  aux_json                TEXT,
  created_at              TEXT NOT NULL,
  -- 무결성: 가격은 실호가만 / 실현손익은 양쪽 가격이 다 있을 때만 / 사건시작≠평가봉
  CHECK(entry_price IS NULL OR entry_price_source IS NOT NULL),
  CHECK(exit_price IS NULL OR exit_price_source IS NOT NULL),
  CHECK(realized_return IS NULL OR (entry_price IS NOT NULL AND exit_price IS NOT NULL)),
  CHECK(net_return IS NULL OR realized_return IS NOT NULL),
  CHECK(entry_price IS NULL OR entry_price_source LIKE 'ws_orderbook%'),
  CHECK(exit_price IS NULL OR exit_price_source LIKE 'ws_orderbook%'),
  CHECK(event_onset_at IS NULL OR event_onset_at <> feature_cutoff)
);
CREATE INDEX IF NOT EXISTS ix_led_open   ON ledger(strategy_id, maturity_status);
CREATE INDEX IF NOT EXISTS ix_led_market ON ledger(market, symbol);

CREATE TABLE IF NOT EXISTS rejections(
  rej_id     INTEGER PRIMARY KEY AUTOINCREMENT,
  run_id     TEXT, tick_id TEXT, market TEXT NOT NULL, symbol TEXT NOT NULL, round_at TEXT,
  strategy_id TEXT, stage TEXT NOT NULL, reason TEXT NOT NULL, rule_score REAL,
  decision_at TEXT, first_received_at TEXT, feature_available_at TEXT, lag_s REAL,
  detail_json TEXT, data_provenance TEXT NOT NULL, created_at TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_rej ON rejections(round_at, symbol, strategy_id, stage, reason);

CREATE TABLE IF NOT EXISTS ticks(
  tick_id TEXT PRIMARY KEY, run_at TEXT NOT NULL, mode TEXT, db_path TEXT, round_at TEXT,
  decision_at TEXT, decision_age_s REAL, universe INTEGER, bars_at_round INTEGER, rows_built INTEGER,
  rule_candidates INTEGER, gate_pass_frozen INTEGER, causality_checked INTEGER, causality_violations INTEGER,
  budget_blocked INTEGER, cooldown_blocked INTEGER, duplicate_blocked INTEGER, entry_window_expired INTEGER,
  live_quote_symbols INTEGER, signals_emitted INTEGER, entries_filled INTEGER, exits_checked INTEGER,
  exits_filled INTEGER, ws_messages INTEGER, ws_orderbooks INTEGER, ws_candles INTEGER, rest_calls INTEGER,
  ops_429_total INTEGER, ops_429_delta INTEGER, latest_bar_age_min REAL, errors TEXT, blocking_reason TEXT,
  elapsed_ms REAL, data_provenance TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS events(
  seq INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT, kind TEXT NOT NULL, at TEXT NOT NULL,
  payload_sha256 TEXT, payload_json TEXT
);

CREATE TABLE IF NOT EXISTS rounds(
  round_at TEXT PRIMARY KEY, evaluated_at TEXT NOT NULL, decision_at TEXT, rows INTEGER,
  candidates INTEGER, signals INTEGER, note TEXT
);

CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT);

-- 수량 기반 회계 엔진(qty_v2)의 청산 체결 원장 — append-only, 부분청산도 한 행씩 남긴다.
-- 대표 손익(ledger.realized_return 등)은 이 표의 합으로 재계산 가능해야 한다(덮어쓰기 대신 누적).
CREATE TABLE IF NOT EXISTS exit_fills(
  fill_id                INTEGER PRIMARY KEY AUTOINCREMENT,
  event_id               TEXT NOT NULL,
  symbol                 TEXT NOT NULL,
  strategy_id            TEXT,
  filled_at              TEXT NOT NULL,
  tick_id                TEXT, run_id TEXT,
  exit_reason            TEXT,
  fill_kind              TEXT NOT NULL,          -- full / partial / partial_then_deferred
  entry_price            REAL NOT NULL,
  entry_qty              REAL NOT NULL,
  entry_cost_krw         REAL NOT NULL,
  exit_price             REAL NOT NULL,          -- 이 체결의 VWAP
  exit_qty               REAL NOT NULL,          -- 이 체결에서 실제로 매도한 코인 수량
  exit_krw               REAL NOT NULL,          -- 이 체결의 매도가액(수량×가격)
  qty_before             REAL NOT NULL,
  qty_after              REAL NOT NULL,
  proceeds_before_krw    REAL NOT NULL DEFAULT 0,
  cum_qty_sold           REAL NOT NULL,
  cum_proceeds_krw       REAL NOT NULL,
  leg_pnl_krw            REAL NOT NULL,
  cum_realized_pnl_krw   REAL NOT NULL,
  realized_return_pct    REAL,
  remaining_value_krw    REAL,
  quote_age_s            REAL,
  bid_levels_used        INTEGER,
  book_json              TEXT,
  accounting_version     TEXT NOT NULL DEFAULT 'qty_v2',
  data_provenance        TEXT NOT NULL,
  created_at             TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_exitfills_event ON exit_fills(event_id);
CREATE TRIGGER IF NOT EXISTS trg_exitfills_no_delete BEFORE DELETE ON exit_fills
BEGIN SELECT RAISE(ABORT, 'append_only:delete_forbidden'); END;
CREATE TRIGGER IF NOT EXISTS trg_exitfills_no_update BEFORE UPDATE ON exit_fills
BEGIN SELECT RAISE(ABORT, 'append_only:update_forbidden'); END;

CREATE TRIGGER IF NOT EXISTS trg_led_no_delete BEFORE DELETE ON ledger
BEGIN SELECT RAISE(ABORT, 'append_only:delete_forbidden'); END;
CREATE TRIGGER IF NOT EXISTS trg_led_core_immutable BEFORE UPDATE ON ledger
WHEN NEW.event_id IS NOT OLD.event_id OR NEW.decision_at IS NOT OLD.decision_at
  OR NEW.feature_cutoff IS NOT OLD.feature_cutoff OR NEW.first_received_at IS NOT OLD.first_received_at
  OR NEW.feature_available_at IS NOT OLD.feature_available_at OR NEW.symbol IS NOT OLD.symbol
  OR NEW.strategy_id IS NOT OLD.strategy_id OR NEW.data_provenance IS NOT OLD.data_provenance
  OR NEW.created_at IS NOT OLD.created_at OR NEW.entry_price IS NOT OLD.entry_price
  OR NEW.entry_quote_received_at IS NOT OLD.entry_quote_received_at
  OR NEW.entry_price_source IS NOT OLD.entry_price_source
BEGIN SELECT RAISE(ABORT, 'append_only:core_immutable'); END;
CREATE TRIGGER IF NOT EXISTS trg_led_write_once BEFORE UPDATE ON ledger
WHEN (OLD.exit_price IS NOT NULL AND NEW.exit_price IS NOT OLD.exit_price)
  OR (OLD.realized_return IS NOT NULL AND NEW.realized_return IS NOT OLD.realized_return)
  OR (OLD.net_return IS NOT NULL AND NEW.net_return IS NOT OLD.net_return)
  OR (OLD.exit_quote_received_at IS NOT NULL AND NEW.exit_quote_received_at IS NOT OLD.exit_quote_received_at)
  OR (OLD.event_onset_at IS NOT NULL AND NEW.event_onset_at IS NOT OLD.event_onset_at)
BEGIN SELECT RAISE(ABORT, 'append_only:write_once'); END;
CREATE TRIGGER IF NOT EXISTS trg_rej_no_delete BEFORE DELETE ON rejections
BEGIN SELECT RAISE(ABORT, 'append_only:delete_forbidden'); END;
CREATE TRIGGER IF NOT EXISTS trg_rej_no_update BEFORE UPDATE ON rejections
BEGIN SELECT RAISE(ABORT, 'append_only:update_forbidden'); END;
CREATE TRIGGER IF NOT EXISTS trg_ticks_no_delete BEFORE DELETE ON ticks
BEGIN SELECT RAISE(ABORT, 'append_only:delete_forbidden'); END;
CREATE TRIGGER IF NOT EXISTS trg_ticks_no_update BEFORE UPDATE ON ticks
BEGIN SELECT RAISE(ABORT, 'append_only:update_forbidden'); END;
CREATE TRIGGER IF NOT EXISTS trg_events_no_delete BEFORE DELETE ON events
BEGIN SELECT RAISE(ABORT, 'append_only:delete_forbidden'); END;
CREATE TRIGGER IF NOT EXISTS trg_events_no_update BEFORE UPDATE ON events
BEGIN SELECT RAISE(ABORT, 'append_only:update_forbidden'); END;
CREATE TRIGGER IF NOT EXISTS trg_rounds_no_delete BEFORE DELETE ON rounds
BEGIN SELECT RAISE(ABORT, 'append_only:delete_forbidden'); END;
"""


# ── 공통 유틸 ────────────────────────────────────────────────────────────────
def iso(ts) -> str:
    return _dt.datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def parse_iso(s) -> int:
    if not s:
        return 0
    return int(_dt.datetime.strptime(str(s)[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST).timestamp())


def now_iso() -> str:
    return _dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def r4(v, nd=4):
    try:
        if v is None or (isinstance(v, float) and not math.isfinite(v)):
            return None
        return round(float(v), nd)
    except (TypeError, ValueError):
        return None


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
        json.dump(obj, f, ensure_ascii=False, indent=1, default=str)
    os.replace(tmp, p)


def sha256_file(p) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


# ── P68 P0-1: 활성 WAL DB 읽기 계층 — `immutable=1` 폐기 ─────────────────────
# 제67차 실측(실운영 크기 306MB·188만행, writer 가 302종목/분 커밋 중):
#   `mode=ro&immutable=1` 은 ⑴ 체크포인트 이전 스냅숏(최대 604봉 = 2분 지연) 또는
#   ⑵ `database disk image is malformed`(8회 중 2회)를 냈다. 조용한 지연·손상이므로 폴백에서 제거한다.
# 대신 검증된 순서만 쓴다:
#   ① 수집기가 게시한 일관성 복제본(manifest status=ok · cutoff gate 통과 · 신선도 이내)
#   ② 일반 `mode=ro` + 제한 백오프(0.2/0.5/1.0초) — safe_ro.open_ro 재사용
#   ③ SQLite `Connection.backup()` 온라인 스냅숏 — **시간 상한**을 두고, 넘으면 중단한다
#      (활성 writer 아래 307MB DB 의 backup 은 재시작 때문에 60초가 걸릴 수 있다 — 실측).
# 모든 경로에서 **판단봉이 실제로 들어 있는지**(max(ts_kst) >= 요구 봉) 확인하고, 어떤 경로도 그 봉을
# 주지 못하면 오래된 값으로 대신 예측하지 않고 `DBReadError` 로 이번 tick 을 차단한다(fail-closed).
_UNIVERSE = []                      # 302종목 패널 로드(읽기 실패 시 빈 목록 → bar∪receipt 기준)
try:
    _UNIVERSE = list((json.loads((RES / ".p52_shadow" / "track_b_panel.json")
                                  .read_text(encoding="utf-8")).get("symbols")) or [])
except Exception:  # noqa: BLE001
    _UNIVERSE = []
REPLICA_MAX_AGE_S = 420.0        # 복제본 **발행 후** 허용 나이(초). 5분 게시 주기 + 여유 2분
SNAPSHOT_BUDGET_S = 15.0         # backup() 스냅숏 시간 상한(초). 넘으면 중단 → fail-closed
DB_OPEN_RETRIES = 2              # mode=ro 시도 횟수(최초 1 + 일시 오류 1회 재시도) — #17871 2순위
ROUND_RESERVE_S = 3.0            # 진행상태 저장·종료에 미리 확보하는 시간(초)
SNAPSHOT_MIN_REMAIN_S = 8.0      # 남은 예산이 이보다 적으면 새 스냅숏을 시작하지 않는다

# 이번 회차 예산 시계 — DB 열기·조회·스냅숏·재시도가 모두 이 예산 안에서 돈다(2순위 지시).
# tick() 이 시작 시 채우고, 진행 상태 저장·종료 여유(ROUND_RESERVE_S)를 뺀 만큼만 쓴다.
_ROUND = {"started": None, "max_sec": float(MAX_TICK_SEC)}


def _budget_left():
    """남은 회차 예산(초). 시계가 없으면 None(단위 시험 등)."""
    if not _ROUND.get("started"):
        return None
    return float(_ROUND["max_sec"]) - (time.time() - float(_ROUND["started"])) - ROUND_RESERVE_S


class BudgetStop(BaseException):
    """회차 하드 마감(워치독) — **`Exception` 이 아니라 `BaseException`** 이다.

    코드 곳곳의 `except Exception`(진단 오류 삼킴)이 이 신호를 잡아버리면 watchdog 이 한 번 불린 뒤
    사라져 회차가 계속 달리고, 셸 timeout 52초에 잘려 tick 기록도 stdout 도 남지 않는다.
    """
    pass


def _budget_stop_handler(_s, _f):
    raise BudgetStop("p55 round budget")


def _arm_budget(seconds_left):
    """지금부터 N초 뒤 BudgetStop 을 올린다(가능하면)."""
    try:
        signal.signal(signal.SIGALRM, _budget_stop_handler)
        signal.alarm(max(1, int(seconds_left)))
        return True
    except Exception:  # noqa: BLE001
        return False


_FINAL = {"out": None, "printed": False}


def _final_handler(_s, _f):
    """기록·출력 단계의 마지막 보루: stdout 이 비었으면 지금 찍고 끝난다.

    종전에는 이 단계가 느려지면(원장 쓰기·WAL 체크포인트) 셸 timeout 에 잘려 stdout 이 통째로
    사라졌다(check.sh 는 tick_id 를 못 찾아 watchdog 경보 → AI 복구 호출 = 사용량 소모).
    """
    try:
        if not _FINAL.get("printed"):
            _FINAL["printed"] = True
            sys.stdout.write(json.dumps(_FINAL.get("out") or {}, ensure_ascii=False, default=str) + "\n")
            sys.stdout.flush()
    except Exception:  # noqa: BLE001
        pass
    finally:
        os._exit(0)


def _arm_final(seconds_left):
    try:
        signal.signal(signal.SIGALRM, _final_handler)
        signal.alarm(max(1, int(seconds_left)))
    except Exception:  # noqa: BLE001
        pass


def _disarm_budget():
    try:
        signal.alarm(0)
    except Exception:  # noqa: BLE001
        pass


def _query_deadline(conn, seconds):
    """SQLite 진행 콜백으로 느린 질의를 끊는다(SIGALRM 은 C 질의 중에는 늦게 실행된다)."""
    try:
        if seconds is None:
            conn.set_progress_handler(None, 0)
        else:
            dl = time.monotonic() + max(0.3, float(seconds))
            conn.set_progress_handler(lambda: 1 if time.monotonic() > dl else 0, 20000)
    except Exception:  # noqa: BLE001
        pass
_STATE_DIR = ACTION_STATE
_VIEW = None                     # 회차 평가 동안 고정하는 단일 읽기 스냅숏
_LAST_READ = {}


class DBReadError(sqlite3.OperationalError):
    """어떤 읽기 경로도 판단봉을 담은 일관된 스냅숏을 주지 못했다 — 이번 tick 은 예측하지 않는다."""

    def __init__(self, msg, attempts=None):
        super().__init__(msg)
        self.attempts = list(attempts or [])


def _set_state_dir(state_dir):
    """스냅숏·건강기록을 쓸 자기 state 디렉터리(샌드박스는 자기 state/ 밖 쓰기를 막는다)."""
    global _STATE_DIR
    if state_dir:
        _STATE_DIR = Path(state_dir)


def _db_paths(path):
    return dict(snap_dir=Path(_STATE_DIR) / "db_snapshots",
                health_path=Path(_STATE_DIR) / "db_read_health.json")


def _research_import(name):
    """research/ 모듈을 어느 cwd 에서 실행해도 찾는다(러너 사본이 하위 폴더에 있어도)."""
    import importlib
    try:
        return importlib.import_module(name)
    except ModuleNotFoundError:
        sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
        return importlib.import_module(name)


def _pk_markets_list(conn):
    try:
        rows = conn.execute("select market from fetch_log").fetchall()
        if rows:
            return [r[0] for r in rows]
    except sqlite3.Error:
        pass
    return None


def _pk_max_bar_kst(conn):
    mkts = _pk_markets_list(conn)
    if mkts:
        best = None
        for m in mkts:
            r = conn.execute("select max(ts_utc) from candles_1m where market=?", (m,)).fetchone()
            if r and r[0] and (best is None or r[0] > best):
                best = r[0]
        if best is not None:
            return (_dt.datetime.fromisoformat(best).replace(tzinfo=_dt.timezone.utc)
                    + _dt.timedelta(hours=9)).strftime("%Y-%m-%dT%H:%M:%S")
        return None
    row = conn.execute("select max(ts_kst) from candles_1m").fetchone()
    return row[0] if row else None


def _pk_markets_at(conn, bar_ts):
    mkts = _pk_markets_list(conn)
    if mkts:
        need_utc = _dt.datetime.fromtimestamp(int(bar_ts), _dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
        return [m for m in mkts if conn.execute(
            "select 1 from candles_1m where market=? and ts_utc=?", (m, need_utc)).fetchone()]
    need_kst = _dt.datetime.fromtimestamp(int(bar_ts), KST).strftime("%Y-%m-%dT%H:%M:%S")
    return [r[0] for r in conn.execute("select distinct market from candles_1m where ts_kst=?", (need_kst,))]


def _bar_max_epoch(conn):
    s = _pk_max_bar_kst(conn)
    return parse_iso(s) if s else None


def _replica_manifest(path):
    """복제본 manifest 상태 — **발행시각(generated_at, KST)** 과 **내부 마지막 봉(watermark, ts_utc)**
    을 구분해 남긴다. watermark 는 UTC 표기이므로 KST 로 환산한 값도 함께 보존한다."""
    try:
        wal_replica = _research_import("wal_replica")
        _rep, info = wal_replica.resolve_reader(Path(path), max_age_s=REPLICA_MAX_AGE_S)
    except Exception as exc:  # noqa: BLE001
        return {"resolver_error": type(exc).__name__}
    out = dict(used=info.get("used"), reason=info.get("reason"),
               manifest_at=info.get("manifest_at"), age_s=info.get("age_s"),
               watermark_utc=info.get("watermark"))
    if info.get("watermark"):
        try:
            out["watermark_kst"] = iso(parse_iso(str(info["watermark"])[:19]) + 9 * 3600)
        except Exception:  # noqa: BLE001
            out["watermark_kst"] = None
    out["cutoff_gate"] = (info.get("gate") or {}).get("state")
    return out


class SnapshotTimeout(sqlite3.OperationalError):
    """`backup()` 스냅숏이 시간 상한을 넘었다 — 부분 파일을 남기지 않고 이번 tick 을 차단한다."""


def _tmp_cleanup(tmp):
    """tmp 본체와 SQLite 가 만들 수 있는 부속 파일(`-wal`,`-shm`,`-journal`)을 모두 지운다."""
    for suf in ("", "-wal", "-shm", "-journal"):
        try:
            Path(str(tmp) + suf).unlink(missing_ok=True)
        except OSError:
            pass


def _snapshot_bounded(path, snap_dir, budget_s=SNAPSHOT_BUDGET_S):
    """SQLite backup() 스냅숏 — **시간 상한**을 두고, 상한 초과 시 **예외로 중단**한다.

    제68차 수정안은 `progress` 콜백에서 `return 1` 로 중단한다고 가정했으나, 실측(CPython 3.12.16 ·
    sqlite3 3.46.1)에서 콜백 반환값(0/1/2/True)은 **무시**되고 백업이 전량 진행됐다. 그래서 중단은
    반환값이 아니라 **콜백에서 던지는 예외**(SnapshotTimeout)로만 한다.
    임시 파일은 성공 시 `os.replace` 로 승격하고, 실패·중단·예외 어느 경로든 finally 에서 지운다
    (SIGKILL 은 finally 를 못 돌리므로 다음 회차 시작 때 한 번 더 청소한다).
    """
    path, snap_dir = Path(path), Path(snap_dir)
    snap_dir.mkdir(parents=True, exist_ok=True)
    dst = snap_dir / (path.stem + ".snapshot.db")
    tmp = snap_dir / (path.stem + ".snapshot.building")
    _tmp_cleanup(tmp)                       # 지난 회차(SIGKILL·전원단절) 잔여물
    t0 = time.monotonic()
    budget = max(0.5, float(budget_s))
    deadline = t0 + budget
    st = {"calls": 0, "remaining": None, "total": None, "aborted": False, "promoted": False}

    def _progress(_status, remaining, total):
        st["calls"] += 1
        st["remaining"], st["total"] = int(remaining), int(total)
        if time.monotonic() > deadline:
            st["aborted"] = True
            # 반환값이 아니라 예외로만 중단된다(실측).
            raise SnapshotTimeout("snapshot_deadline_exceeded(call=%d, %.2fs>%.2fs)"
                                  % (st["calls"], time.monotonic() - t0, budget))
        return 0

    src = tgt = None
    try:
        src = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=3)
        tgt = sqlite3.connect(str(tmp))
        tgt.execute("PRAGMA synchronous=FULL")
        src.backup(tgt, pages=256, progress=_progress, sleep=0.02)
        if time.monotonic() > deadline:      # 콜백이 한 번도 호출되지 않은 극단(빈 DB)
            st["aborted"] = True
            raise SnapshotTimeout("snapshot_deadline_exceeded(post, %.2fs>%.2fs)"
                                  % (time.monotonic() - t0, budget))
        try:
            tgt.execute("PRAGMA journal_mode=DELETE")
        except sqlite3.Error:
            pass
        tgt.execute("select count(*) from sqlite_master").fetchone()
        fd = os.open(str(tmp), os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(tmp, dst)
        st["promoted"] = True
    except SnapshotTimeout:
        raise
    except sqlite3.Error as exc:
        raise sqlite3.OperationalError("snapshot_failed:%s: %s"
                                       % (type(exc).__name__, str(exc)[:120])) from exc
    finally:
        for con in (tgt, src):
            try:
                if con is not None:
                    con.close()
            except Exception:  # noqa: BLE001
                pass
        if not st["promoted"]:
            _tmp_cleanup(tmp)               # 중단·실패·예외: 부분 파일 즉시 제거
        else:
            for suf in ("-wal", "-shm", "-journal"):
                try:
                    Path(str(dst) + suf).unlink(missing_ok=True)
                except OSError:
                    pass
    return dst, round(time.monotonic() - t0, 3)


RECEIPT_COVER_MIN = 0.5      # 판단봉을 가진 종목 중 영수증을 가진 비율의 최소(원본 실측 1.000, 복제본 0.000)
RECEIPT_COVER_WARN = 0.98    # 이 아래면 부분 결손으로 경고 기록(신호는 종목별 인과성 게이트가 개별 차단)
_COVER_SAMPLE = 12           # 진단에 남길 종목 표본 수


def _symbol_coverage(conn, bar_ts, universe=None, decision_at=None, deep_budget_s=3.0):
    """302종목별로 ⑴ 판단봉 존재 ⑵ 그 봉의 `bar_receipts` 영수증 존재를 **각각** 검사한다.

    `MAX(bar_ts)` 만 보면 302종목 중 200종목이 뒤처져 있어도 전체 최대값은 1로 보인다(제68차 실측:
    같은 시점 원본 대비 164/302종목 지연·최대 62분). 그래서 판단봉 기준으로 종목을 하나씩 분류한다.

    분류: both(판단봉+영수증) · bar_no_receipt · receipt_no_bar · missing(둘 다 없음=그 분에 거래 없음)
    반환 `ok` 는 **소스 수용** 판정이다(`bars>0` 이고 `ratio>=RECEIPT_COVER_MIN`).
    종목별 신호 차단은 기존 인과성 게이트(causality)가 계속 맡는다(영수증 없으면 그 종목만 제외).
    """
    out = dict(need_bar=(_dt.datetime.fromtimestamp(int(bar_ts), KST).strftime("%Y-%m-%dT%H:%M:%S")
                         if bar_ts is not None else None), ok=False, reason=None,
               bars=0, receipts=0, both=0, bar_no_receipt=0, receipt_no_bar=0, missing=0,
               ratio=None, late_receipts=None, stale_symbols=None, max_bar_kst=None,
               max_receipt_bar=None, samples={}, deep=None, sec=None)
    t0 = time.monotonic()
    if conn is None:
        out.update(reason="no_connection")
        return out
    try:
        if bar_ts is None:
            out["max_bar_kst"] = _pk_max_bar_kst(conn)
            mkts = _pk_markets_list(conn)
            if mkts:
                best_rb = None
                for m in mkts:
                    rb = conn.execute("select max(bar_ts) from bar_receipts where market=?", (m,)).fetchone()
                    if rb and rb[0] and (best_rb is None or rb[0] > best_rb):
                        best_rb = int(rb[0])
                out.update(max_receipt_bar=(iso(best_rb) if best_rb else None), receipts=None)
            else:
                r = conn.execute("select max(bar_ts), count(*) from bar_receipts").fetchone()
                out.update(max_receipt_bar=(iso(r[0]) if r and r[0] else None), receipts=(int(r[1]) if r else 0))
            out.update(ok=True, reason=None, sec=round(time.monotonic() - t0, 3))
            return out
        need = int(bar_ts)
        need_kst = _dt.datetime.fromtimestamp(need, KST).strftime("%Y-%m-%dT%H:%M:%S")
        # PK(market, ts_utc) 조회로 130만 행 ts_kst 풀스캔 회피(2026-12-01).
        bar_set = set(_pk_markets_at(conn, need))
        mkts = _pk_markets_list(conn)
        if mkts:
            rec = {}
            best_rb = None
            for m in mkts:
                rr = conn.execute(
                    "select received_at from bar_receipts where market=? and bar_ts=?", (m, need)).fetchone()
                if rr is not None:
                    rec[m] = int(rr[0])
                rb = conn.execute("select max(bar_ts) from bar_receipts where market=?", (m,)).fetchone()
                if rb and rb[0] and (best_rb is None or rb[0] > best_rb):
                    best_rb = int(rb[0])
            out["max_receipt_bar"] = iso(best_rb) if best_rb else None
        else:
            rec = {r[0]: int(r[1]) for r in conn.execute(
                "select market, received_at from bar_receipts where bar_ts=?", (need,))}
            rmax = conn.execute("select max(bar_ts) from bar_receipts").fetchone()
            out["max_receipt_bar"] = iso(rmax[0]) if rmax and rmax[0] else None
        uni = list(universe) if universe else sorted(bar_set | set(rec))
        on_bar = [m for m in uni if m in bar_set]
        both = [m for m in on_bar if m in rec]
        bar_no_rec = [m for m in on_bar if m not in rec]
        rec_no_bar = [m for m in uni if m in rec and m not in bar_set]
        silent = [m for m in uni if m not in bar_set and m not in rec]
        ratio = (len(both) / len(on_bar)) if on_bar else 0.0
        out.update(bars=len(on_bar), receipts=len([m for m in uni if m in rec]), both=len(both),
                   bar_no_receipt=len(bar_no_rec), receipt_no_bar=len(rec_no_bar),
                   missing=len(silent), ratio=round(ratio, 4))
        out["samples"] = dict(bar_no_receipt=bar_no_rec[:_COVER_SAMPLE],
                              receipt_no_bar=rec_no_bar[:_COVER_SAMPLE],
                              missing=silent[:_COVER_SAMPLE])
        if decision_at is not None:
            late = [m for m in both if rec[m] > float(decision_at)]
            out["late_receipts"] = len(late)
            out["samples"]["late"] = late[:_COVER_SAMPLE]
        # ── 종목별 '마지막 봉' 지연(깊은 검사, 시간 예산 안에서만) ───────────────────
        d0 = time.monotonic()
        if time.monotonic() - t0 < deep_budget_s:
            try:
                # 깊은 검사는 진단용이다. 캐시가 식은 회차에 전수 집계가 5초를 넘어가므로,
                # **이 질의에만** progress-handler 기한을 걸어 끊는다(실패해도 얕은 커버리지는 남는다).
                _dq = time.monotonic() + max(0.5, float(deep_budget_s))
                try:
                    conn.set_progress_handler(lambda: 1 if time.monotonic() > _dq else 0, 20000)
                except Exception:  # noqa: BLE001
                    pass
                try:
                    rows = conn.execute("select market, max(ts_kst) from candles_1m group by market").fetchall()
                finally:
                    try:
                        conn.set_progress_handler(None, 0)
                    except Exception:  # noqa: BLE001
                        pass
                last = {m: t for m, t in rows if m}
                behind = {m: int(parse_iso(need_kst) - parse_iso(t)) for m, t in last.items()
                          if m in uni and t and parse_iso(t) < need}
                out["stale_symbols"] = len(behind)
                if behind:
                    top = sorted(behind.items(), key=lambda kv: -kv[1])[:_COVER_SAMPLE]
                    out["samples"]["most_behind"] = [dict(symbol=m, lag_s=int(v)) for m, v in top]
                lags = sorted(behind.values())
                p50 = lags[len(lags) // 2] if lags else 0
                out["deep"] = dict(symbols_with_bar_last=len(last), behind=len(behind),
                                   lag_p50_s=int(p50),
                                   lag_max_s=int(lags[-1]) if lags else 0,
                                   sec=round(time.monotonic() - d0, 3))
            except sqlite3.Error as exc:
                out["deep"] = dict(error="%s: %s" % (type(exc).__name__, str(exc)[:120]))
        else:
            out["deep"] = dict(skipped="budget")
        # ── 소스 수용 판정 ─────────────────────────────────────────────────
        if not on_bar:
            out.update(reason="no_bars_at_need_bar")
        elif ratio < RECEIPT_COVER_MIN:
            out.update(reason="receipts_cover_low(%.3f < %.2f, %d/%d)"
                              % (ratio, RECEIPT_COVER_MIN, len(both), len(on_bar)))
        else:
            out["ok"] = True
            if ratio < RECEIPT_COVER_WARN:
                out["reason"] = "receipts_cover_partial(%.3f)" % ratio
    except sqlite3.Error as exc:
        out.update(ok=False, reason="coverage_query_error:%s: %s"
                   % (type(exc).__name__, str(exc)[:120]))
    out["sec"] = round(time.monotonic() - t0, 3)
    return out


def _receipts_cover(conn, bar_ts=None, tol_s=300):
    """호환용 얇은 래퍼 — 종목별 커버리지(`_symbol_coverage`)로 위임한다."""
    cov = _symbol_coverage(conn, bar_ts)
    cov["rows"] = cov.get("receipts")
    cov["max_receipt_bar"] = cov.get("max_receipt_bar")
    return cov


def _open_source(path, need_bar_ts=None):
    """검증된 순서로 열고, `need_bar_ts` 봉(과 그 봉의 영수증)이 있는 연결만 돌려준다.

    ① 원본 `mode=ro` + 제한 백오프(현행과 같은 1순위 — 원본이 가장 신선하고 영수증이 완전하다)
    ② `Connection.backup()` 온라인 스냅숏(시간 상한) — 쓰기 권한이 없어도 읽기만으로 만든다
    ③ 수집기 복제본 — **bar_receipts 가 요구 봉을 덮을 때만**(아니면 fail-closed)
    어떤 경로도 조건을 못 채우면 DBReadError.
    """
    safe_ro = _research_import("safe_ro")
    path = Path(path)
    p = _db_paths(path)
    attempts = []

    def _check(conn, info, route, require_receipts=False, extra=None):
        mx = _bar_max_epoch(conn)
        cov = _symbol_coverage(conn, need_bar_ts, _UNIVERSE, decision_at=None)
        ok = bool(need_bar_ts is None or (mx is not None and mx >= int(need_bar_ts)))
        if ok and need_bar_ts is not None and not cov.get("ok"):
            ok = False                       # 종목별 판단봉+영수증 커버리지 미달
        if require_receipts and not cov.get("ok"):
            ok = False
        attempts.append(dict(route=route, mode=info.get("mode"), snapshot=info.get("snapshot"),
                             max_bar_kst=(iso(mx) if mx else None), accepted=ok,
                             replica_reject=info.get("replica_reject"),
                             coverage=dict(ok=cov.get("ok"), reason=cov.get("reason"),
                                           bars=cov.get("bars"), both=cov.get("both"),
                                           ratio=cov.get("ratio"),
                                           bar_no_receipt=cov.get("bar_no_receipt"),
                                           stale_symbols=cov.get("stale_symbols"),
                                           max_receipt_bar=cov.get("max_receipt_bar"),
                                           sec=cov.get("sec")),
                             **(extra or {})))
        if ok:
            read = dict(mode=info.get("mode"), snapshot=info.get("snapshot"),
                        max_bar_kst=(iso(mx) if mx else None),
                        need_bar_kst=(iso(need_bar_ts) if need_bar_ts else None),
                        receipts_coverage=cov, attempts=attempts,
                        replica_manifest=_replica_manifest(path), at=now_iso())
            _LAST_READ.clear()
            _LAST_READ.update(read)
            return read
        conn.close()
        return None

    # ① 원본 mode=ro + 제한 백오프 (safe_ro.open_ro 재사용, 복제본·스냅숏 제외)
    try:
        conn, info = safe_ro.open_ro(path, timeout=3.0, retries=DB_OPEN_RETRIES,
                                     snap_dir=None, health_path=p["health_path"],
                                     label="p55_tick", snapshot_ttl=0,
                                     prefer_replica=False, replica_max_age=REPLICA_MAX_AGE_S)
        read = _check(conn, info, "source_ro")
        if read is not None:
            return conn, read
    except sqlite3.Error as exc:
        attempts.append(dict(route="source_ro", mode="failed",
                             error="%s: %s" % (type(exc).__name__, str(exc)[:200])))
    # ② backup() 스냅숏 — 시간 상한
    remain = _budget_left()
    if remain is not None and remain < SNAPSHOT_MIN_REMAIN_S:
        attempts.append(dict(route="snapshot", mode="skipped",
                             error="snapshot_skipped:budget(remain=%.1fs)" % remain))
    else:
        try:
            snap_budget = SNAPSHOT_BUDGET_S if remain is None else min(SNAPSHOT_BUDGET_S, max(1.0, remain - 1.0))
            dst, sec = _snapshot_bounded(path, p["snap_dir"], snap_budget)
            conn = sqlite3.connect("file:%s?mode=ro" % dst, uri=True, timeout=3)
            conn.execute("PRAGMA query_only=1")
            info = dict(mode="snapshot_backup", snapshot=str(dst))
            read = _check(conn, info, "snapshot", extra=dict(snapshot_sec=sec))
            if read is not None:
                return conn, read
        except sqlite3.Error as exc:
            attempts.append(dict(route="snapshot", mode="failed",
                                 error="%s: %s" % (type(exc).__name__, str(exc)[:200])))
    # ③ 수집기 복제본 — 영수증이 요구 봉을 덮을 때만
    try:
        conn, info = safe_ro.open_ro(path, timeout=3.0, retries=1,
                                     snap_dir=None, health_path=p["health_path"],
                                     label="p55_tick_replica", snapshot_ttl=0,
                                     prefer_replica=True, replica_max_age=REPLICA_MAX_AGE_S)
        if info.get("mode") != "replica_ro":
            conn.close()
            attempts.append(dict(route="replica", mode=info.get("mode"),
                                 replica_reject=info.get("replica_reject"),
                                 error="replica_not_selected"))
        else:
            read = _check(conn, info, "replica", require_receipts=True)
            if read is not None:
                return conn, read
    except sqlite3.Error as exc:
        attempts.append(dict(route="replica", mode="failed",
                             error="%s: %s" % (type(exc).__name__, str(exc)[:200])))
    # ④ 최후 폴백: 읽기 전용 샌드박스에서 WAL/-shm 부재로 mode=ro 전부 실패 시
    #    신선도·영수증 검사(_check) 통과 조건부로 immutable=1 허용
    try:
        conn = sqlite3.connect("file:%s?mode=ro&immutable=1" % path, uri=True, timeout=3)
        conn.execute("PRAGMA query_only=1")
        info = dict(mode="immutable_ro_fallback")
        read = _check(conn, info, "immutable_ro")
        if read is not None:
            return conn, read
    except sqlite3.Error as exc:
        attempts.append(dict(route="immutable_ro", mode="failed",
                             error="%s: %s" % (type(exc).__name__, str(exc)[:200])))
    err = DBReadError("no_consistent_source:need=%s:attempts=%s"
                      % (iso(need_bar_ts) if need_bar_ts else "-", attempts[-2:]), attempts)
    _LAST_READ.clear()
    _LAST_READ.update(dict(mode="failed", error=str(err)[:300], attempts=attempts,
                           replica_manifest=_replica_manifest(path), at=now_iso()))
    raise err


def connect_ro(path=UP_DB, need_bar_ts=None) -> sqlite3.Connection:
    """읽기 전용 연결 — `immutable=1` 폴백 없음(제68차 P0-1)."""
    conn, _info = _open_source(path, need_bar_ts)
    return conn


def _view_conn():
    """회차 평가 읽기는 하나의 스냅숏을 공유한다(여러 쿼리가 서로 다른 시점을 보지 않게)."""
    if _VIEW is not None:
        return _VIEW["conn"], False
    return _open_source(UP_DB, None)[0], True


def _open_view(need_bar_ts=None):
    """새 스냅숏을 먼저 얻고 성공했을 때만 교체한다(승격 실패가 기존 보기를 잃지 않게)."""
    global _VIEW
    conn, read = _open_source(UP_DB, need_bar_ts)
    conn.execute("BEGIN")          # 첫 SELECT 에서 읽기 스냅숏 고정(WAL: 이후 커밋과 분리)
    conn.execute("select market from candles_1m limit 1").fetchone()
    old, _VIEW = _VIEW, dict(conn=conn, read=read)
    if old is not None:
        try:
            old["conn"].rollback()
        except Exception:  # noqa: BLE001
            pass
        try:
            old["conn"].close()
        except Exception:  # noqa: BLE001
            pass
    return _VIEW


def _close_view():
    global _VIEW
    view, _VIEW = _VIEW, None
    if view is None:
        return
    try:
        view["conn"].rollback()
    except Exception:  # noqa: BLE001
        pass
    try:
        view["conn"].close()
    except Exception:  # noqa: BLE001
        pass


def event_id_for(market: str, symbol: str, strategy_id: str, decision_at: str, feature_cutoff: str) -> str:
    """run_id 와 무관한 결정론적 사건 ID (요구 정의 그대로)."""
    raw = "%s|%s|%s|%s|%s" % (market, symbol, strategy_id, decision_at, feature_cutoff)
    return hashlib.sha256(raw.encode()).hexdigest()[:24]


# ── 54차 원본 로더(순수 함수 재사용: 특징·게이트 정의 불일치 배제) ─────────────
_P54 = None
_PREC = None


def p54():
    global _P54
    if _P54 is not None:
        return _P54
    if not P54_PY.exists():
        raise SystemExit("54차 원본이 없다: %s" % P54_PY)
    os.environ["P54TB_REEXEC"] = "1"
    spec = importlib.util.spec_from_file_location("p54_ref", P54_PY)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    _P54 = m
    return m


def prec_params():
    global _PREC
    if _PREC is not None:
        return _PREC
    r2 = load(R1_REQ2) or {}
    t15 = ((r2.get("per_horizon") or {}).get("15") or {}).get("composite") or {}
    _PREC = dict(prec_params=t15.get("z_params") or [], threshold=t15.get("threshold"))
    return _PREC


def frozen():
    fz = load(P54_FROZEN) or {}
    protos = {p["id"]: p for p in (fz.get("prototypes") or [])}
    f = fz.get("frozen") or {}
    return dict(
        generated_at=fz.get("generated_at"), task_version=fz.get("task_version"),
        code_sha256=fz.get("code_sha256"), p54_py_sha256=sha256_file(P54_PY),
        code_matches=bool(fz.get("code_sha256") == sha256_file(P54_PY)),
        evaluation_start=f.get("evaluation_start"), evaluation_start_epoch=f.get("evaluation_start_epoch"),
        protos=protos,
        param_sha={k: (protos.get(k) or {}).get("param_sha256") for k in protos},
        exit_rule={k: (protos.get(k) or {}).get("exit_rule") for k in protos},
    )


# ── 데이터 적재(수집기 DB 읽기 전용 → 54차 특징 함수에 주입) ──────────────────
def bulk_bars(markets, from_ts):
    """수집기 1분봉을 한 번에 읽어 market별 배열로 만든다(요청당 1쿼리). REST 호출 0건.

    P68: tick 회차 평가 동안 `_open_view` 의 단일 스냅숏을 공유한다(쿼리마다 다른 시점을 보지 않게).
    """
    con, own = _view_conn()
    bf_utc = _dt.datetime.fromtimestamp(int(from_ts), _dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    marks = ",".join("?" * len(markets))
    try:
        rows = con.execute(
            "select market, ts_kst, open, high, low, close, volume from candles_1m "
            "where ts_utc>=? and market in (%s) order by market, ts_utc" % marks, [bf_utc, *markets]).fetchall()
    finally:
        if own:
            con.close()
    cache = {}
    for mk, ts, o, h, l, c, v in rows:
        cache.setdefault(mk, []).append((ts, o, h, l, c, v))
    return cache


def _kst_epoch_array(vals):
    """`"YYYY-MM-DDTHH:MM:SS"`(KST 문자열) 배열 → epoch 초(int64).

    2026-12-01: 종전에는 행마다 `datetime.strptime` 을 돌려 한 회차에 137,394 회 = 3.6초를
    순수 파싱에 썼다(프로파일 실측). numpy 의 datetime64 파싱은 같은 값을 100배 빠르게 낸다.
    """
    arr = np.array([str(v)[:19] for v in vals], dtype="datetime64[s]")
    return arr.astype(np.int64) - 9 * 3600


def patched_db_bars(cache):
    """54차 fresh_rows 가 쓰는 _db_bars 를 배치 적재본으로 대체(특징 계산 코드는 원본 그대로)."""
    def _db_bars(market, from_kst):
        rr = cache.get(market)
        if not rr:
            return None
        ts = _kst_epoch_array([r[0] for r in rr]).astype(np.int64)
        return dict(ts=ts, open=np.array([r[1] for r in rr], dtype=np.float64),
                    high=np.array([r[2] for r in rr], dtype=np.float64),
                    low=np.array([r[3] for r in rr], dtype=np.float64),
                    close=np.array([r[4] for r in rr], dtype=np.float64),
                    vol=np.array([r[5] for r in rr], dtype=np.float64))
    return _db_bars


def receipts_map(from_ts):
    """(market, bar_ts) -> 최초 수신시각. 수집기가 그 봉을 처음 받은 시각(선행정보 판정 근거)."""
    con, own = _view_conn()
    try:
        rows = con.execute("select market, bar_ts, received_at from bar_receipts where bar_ts>=?",
                           (int(from_ts),)).fetchall()
    finally:
        if own:
            con.close()
    return {(mk, int(bt)): int(ra) for mk, bt, ra in rows}


def latest_bar_ts():
    con, own = _view_conn()
    try:
        return _pk_max_bar_kst(con)
    finally:
        if own:
            con.close()


def markets_with_bar(bar_ts) -> list:
    con, own = _view_conn()
    try:
        return _pk_markets_at(con, bar_ts)
    finally:
        if own:
            con.close()


def ops_429_total():
    c = load(UP_CURSOR) or {}
    for k in ("http_429_total", "last_http_429_count"):
        if k in c and c.get(k) is not None:
            try:
                return int(c[k])
            except (TypeError, ValueError):
                pass
    return None


def round_availability(rounds) -> dict:
    """후보 회차별 '판단봉(as_of 직전 봉)을 가진 종목 수'. 수집기 지연을 회차 선택에 반영한다."""
    if not rounds:
        return {}
    con, own = _view_conn()
    try:
        mkts = _pk_markets_list(con)
        if mkts:
            uts = [_dt.datetime.fromtimestamp(int(c) - 60, _dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
                   for c in rounds]
            umarks = ",".join("?" * len(uts))
            counts = {u: 0 for u in uts}
            q = "select ts_utc from candles_1m where market=? and ts_utc in (%s)" % umarks
            for m in mkts:
                for r in con.execute(q, [m, *uts]):
                    counts[r[0]] = counts.get(r[0], 0) + 1
            return {int(c): counts.get(u, 0) for c, u in zip(rounds, uts)}
        ts = [_dt.datetime.fromtimestamp(int(c) - 60, KST).strftime("%Y-%m-%dT%H:%M:%S") for c in rounds]
        marks = ",".join("?" * len(ts))
        rows = con.execute("select ts_kst, count(distinct market) from candles_1m where ts_kst in (%s) "
                           "group by ts_kst" % marks, ts).fetchall()
    finally:
        if own:
            con.close()
    have = {r[0]: int(r[1]) for r in rows}
    return {int(c): have.get(t, 0) for c, t in zip(rounds, ts)}


def choose_round(now: float, prov_start: float, forced: int | None = None):
    """판단시각이 지났고, 판단봉이 실제로 수집기에 도착한 가장 최근 회차.

    decision_at = 회차마감 + 98.1초(54차 동결 fast lag). 진입 호가는 그 뒤 첫 실호가를 쓰되
    지연(초)을 원장에 그대로 남기고 동결 정합(≤120초)과 지연 진입(≤900초)을 분리 집계한다.
    """
    if forced is not None:
        dec = int(forced) + DECISION_LAG_S
        return int(forced), dec, now - dec, {"forced": True}
    C0 = int(math.floor((now - DECISION_LAG_S) / ROUND_S) * ROUND_S)
    cands = [C0 - k * ROUND_S for k in range(LOOKBACK_ROUNDS + 1)]
    cands = [c for c in cands if now - (c + DECISION_LAG_S) <= ENTRY_MAX_DELAY_S]
    avail = round_availability(cands)
    for c in cands:
        if int(avail.get(c, 0)) > 0 and c + DECISION_LAG_S >= prov_start - ROUND_S:
            return c, c + DECISION_LAG_S, now - (c + DECISION_LAG_S), avail
    return (cands[0] if cands else C0), (cands[0] + DECISION_LAG_S if cands else C0 + DECISION_LAG_S), \
        now - ((cands[0] if cands else C0) + DECISION_LAG_S), avail


# ── 호가 사다리·잔량 체결 헬퍼(신뢰성 5항) ──────────────────────────────────
def walk_levels(levels, budget=ORDER_KRW):
    """[(가격, 잔량)] 사다리에서 budget 원 상당을 순차 체결했을 때의 VWAP·체결액·사용레벨.

    잔량이 모자라면 예산 전액을 채우지 못한 사실(filled_krw/ratio)을 그대로 돌려존다.
    """
    spent = qty = 0.0
    used = 0
    for px, sz in levels or []:
        try:
            px, sz = float(px), float(sz)
        except (TypeError, ValueError):
            continue
        if px <= 0 or sz <= 0:
            continue
        take = min(px * sz, budget - spent)
        if take <= 0:
            break
        qty += take / px
        spent += take
        used += 1
        if spent >= budget - 1e-9:
            break
    return dict(vwap=(spent / qty if qty > 0 else None), filled_krw=round(spent, 2), levels_used=used,
                ratio=(spent / budget if budget > 0 else 0.0), unfilled_krw=round(max(0.0, budget - spent), 2))


def walk_levels_qty(levels, qty):
    """[(가격, 잔량)] 사다리에서 **코인 수량 qty** 를 순차 소진했을 때의 VWAP·체결수량·체결액·잔여수량.

    P0-1 수량 기반 회계의 핵심 헬퍼. 기존 walk_levels(budget=원화)는 가격이 움직이면 같은 원화로
    더 적은 수량만 사고팔게 되어(매수 1,000,000원 → 110원 매도 시 9,090코인만 매도) 손익이 왜곡됐다.
    여기서는 보유 수량을 그대로 소진하므로 잔여 수량이 정확히 남는다.
    """
    qty = float(qty or 0.0)
    filled = krw = 0.0
    used = 0
    for px, sz in levels or []:
        try:
            px, sz = float(px), float(sz)
        except (TypeError, ValueError):
            continue
        if px <= 0 or sz <= 0:
            continue
        take = min(sz, qty - filled)
        if take <= 0:
            break
        filled += take
        krw += take * px
        used += 1
        if filled >= qty - 1e-12:
            break
    return dict(vwap=(krw / filled if filled > 0 else None), filled_qty=filled, filled_krw=krw,
                remaining_qty=max(0.0, qty - filled), levels_used=used,
                ratio=(filled / qty if qty > 0 else 0.0))


# ── 웹소켓: 30단 호가 + 1분봉 실시간 수신(짧게) ───────────────────────────────
async def ws_collect(symbols, seconds=WS_WINDOW_S, deadline=None):
    """지정 심볼의 30단 호가 스냅샷과 1분봉을 짧게 받아 관측시각과 함께 반환한다."""
    out = {"books": {}, "candles": {}, "messages": 0, "errors": []}
    if not symbols:
        return out
    codes = sorted(set(symbols))[:40]
    t_end = min(time.time() + seconds, deadline if deadline else 1e18)
    try:
        from websockets.asyncio.client import connect
    except Exception as e:  # noqa: BLE001
        out["errors"].append("websockets_import:" + type(e).__name__)
        return out
    sub = [{"ticket": "p55-prospective-shadow"},
           {"type": "orderbook", "codes": codes},
           {"type": "candle.1m", "codes": codes},
           {"format": "DEFAULT"}]
    try:
        async with connect(WS_URL, open_timeout=6, close_timeout=2, max_size=None) as ws:
            await ws.send(json.dumps(sub))
            while time.time() < t_end:
                try:
                    raw = await __import__("asyncio").wait_for(ws.recv(), timeout=0.6)
                except __import__("asyncio").TimeoutError:
                    continue
                except Exception as e:  # noqa: BLE001
                    out["errors"].append("recv:" + type(e).__name__)
                    break
                recv = time.time()
                out["messages"] += 1
                try:
                    m = json.loads(raw)
                except Exception:  # noqa: BLE001
                    continue
                if "error" in m:
                    out["errors"].append(str(m.get("error"))[:160])
                    continue
                t = m.get("type")
                code = m.get("code")
                if not code:
                    continue
                if t == "orderbook":
                    units = m.get("orderbook_units") or []
                    if not units:
                        continue
                    ts_ms = m.get("timestamp") or 0
                    ask1, bid1 = float(units[0]["ask_price"]), float(units[0]["bid_price"])
                    asks = [(float(u["ask_price"]), float(u["ask_size"])) for u in units]
                    bids = [(float(u["bid_price"]), float(u["bid_size"])) for u in units]
                    aw = walk_levels(asks, ORDER_KRW)
                    bw = walk_levels(bids, ORDER_KRW)
                    out["books"][code] = dict(
                        observed_ms=int(ts_ms), observed_at=(int(ts_ms / 1000) if ts_ms else None),
                        received_at=recv, best_ask=ask1, best_bid=bid1, levels=len(units),
                        spread_pct=(ask1 / bid1 - 1.0) * 100.0 if bid1 > 0 else None,
                        ask_vwap=aw["vwap"], bid_vwap=bw["vwap"],
                        ask_fill_krw=aw["filled_krw"], bid_fill_krw=bw["filled_krw"],
                        ask_fill_ratio=aw["ratio"], bid_fill_ratio=bw["ratio"],
                        ask_fillable_1m=bool(aw["ratio"] >= 1.0 - 1e-9),
                        bid_fillable_1m=bool(bw["ratio"] >= 1.0 - 1e-9),
                        asks=asks, bids=bids,
                        depth_ask_krw=sum(p * s for p, s in asks if p > 0 and s > 0),
                        depth_bid_krw=sum(p * s for p, s in bids if p > 0 and s > 0),
                        source="upbit_public_ws_orderbook30")
                elif t == "candle.1m":
                    bar_kst = m.get("candle_date_time_kst")
                    out["candles"][code] = dict(
                        bar_start=bar_kst, price=m.get("trade_price"),
                        open=m.get("opening_price"), high=m.get("high_price"), low=m.get("low_price"),
                        close=m.get("trade_price"), volume=m.get("candle_acc_trade_volume"),
                        trade_price_acc=m.get("candle_acc_trade_price"),
                        bar_ts=(int(parse_iso(str(bar_kst)) ) if bar_kst else None),
                        received_at=recv, timestamp_ms=m.get("timestamp"))
    except Exception as e:  # noqa: BLE001
        out["errors"].append("ws:" + type(e).__name__ + ":" + str(e)[:120])
    return out


def ws_collect_sync(symbols, seconds=WS_WINDOW_S, deadline=None):
    import asyncio
    try:
        return asyncio.run(ws_collect(symbols, seconds, deadline))
    except Exception as e:  # noqa: BLE001
        return {"books": {}, "candles": {}, "messages": 0, "errors": ["asyncio:" + type(e).__name__]}


def entry_fill_decision(book, decision_at):
    """진입 호가 → 체결 상태 판정(순수 함수). 신뢰성 4·5항의 판정을 한 곳에 모은다.

    반환 status
      filled_ws_ask_vwap                : 100만원 전액 체결 가능
      partial_fill_insufficient_depth   : 잔량이 100만원에 못 미치지만 하한(10%) 이상 → 실제 체결한 금액만 기록
      unfilled_insufficient_depth       : 잔량이 하한 미만 → 가상 전량체결 금지(미체결)
      unfilled_stale_quote              : 호가 나이 초과(오래된 호가)
      unfilled_quote_window_expired     : 진입 허용지연(900초) 초과
      unfilled_no_ws_quote              : 호가 미수신
    """
    if not book or not book.get("ask_vwap"):
        return dict(status="unfilled_no_ws_quote", reason=None)
    delay = book["received_at"] - decision_at
    age = book["received_at"] - (book.get("observed_at") or book["received_at"])
    fill_krw = float(book.get("ask_fill_krw") or 0.0)
    ratio = float(book.get("ask_fill_ratio") if book.get("ask_fill_ratio") is not None else fill_krw / ORDER_KRW)
    base = dict(delay_s=r4(delay, 2), quote_age_s=r4(age, 3), ask_fill_krw=r4(fill_krw, 0), fill_ratio=r4(ratio, 4))
    if delay > ENTRY_MAX_DELAY_S:
        return dict(status="unfilled_quote_window_expired", reason=None, **base)
    if age > QUOTE_MAX_AGE_S:
        return dict(status="unfilled_stale_quote", reason="stale_quote", **base)
    if ratio < PARTIAL_FILL_MIN_RATIO:
        return dict(status="unfilled_insufficient_depth", reason="insufficient_depth", **base)
    return dict(status=("filled_ws_ask_vwap" if ratio >= 1.0 - 1e-9 else "partial_fill_insufficient_depth"),
                reason=None, price=r4(book["ask_vwap"], 8), filled_krw=r4(min(fill_krw, ORDER_KRW), 2),
                policy=("frozen_consistent" if delay <= QUOTE_BUDGET_S else "delayed_entry"), **base)


# ── DB 헬퍼 ─────────────────────────────────────────────────────────────────
def open_db(path, mode="live"):
    path = Path(path).resolve()
    if mode == "test":
        if DIAG not in path.parents:
            raise SystemExit("테스트 원장은 %s 아래에만 만들 수 있다: %s" % (DIAG, path))
    else:
        if DIAG in path.parents:
            raise SystemExit("실측 원장을 테스트 경로(.p55_diag)에 만들 수 없다: %s" % path)
        if ACTION_STATE not in path.parents and PROSP not in path.parents:
            raise SystemExit("실측 원장 경로가 허용 범위 밖이다: %s" % path)
    path.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(path, timeout=20)
    con.executescript(LEDGER_DDL)
    ensure_columns(con)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA synchronous=NORMAL")
    return con


# 신뢰성 2·4·5·7항 진단 필드(기존 원장에도 ADD COLUMN — 행 삭제·수정 없음)
EXTRA_COLUMNS = {
    "ledger": [("bar_quality_json", "TEXT"), ("entry_filled_krw", "REAL"), ("entry_fill_ratio", "REAL"),
               ("exit_filled_krw", "REAL"), ("exit_fill_ratio", "REAL"), ("exit_fill_status", "TEXT"),
               # ── qty_v2: 가상 매수·매도를 원화가 아니라 '코인 수량'으로 회계한다
               ("entry_filled_qty", "REAL"), ("exit_filled_qty", "REAL"), ("remaining_qty", "REAL"),
               ("remaining_value_krw", "REAL"), ("partial_exit_krw", "REAL"),
               ("cum_exit_qty", "REAL"), ("cum_exit_proceeds_krw", "REAL"), ("cum_realized_pnl_krw", "REAL"),
               ("accounting_version", "TEXT"),
               # ── 87차 트랙C: decision_lag_s 는 **실측**(decision_at − first_received_at)을 적는다.
               #   98.1초는 설계 상수(동결 fast lag)이므로 별도 열에 둔다(과거 행은 그대로 둔다).
               ("decision_lag_planned_s", "REAL"), ("decision_lag_source", "TEXT")],
    "ticks": [("open_positions", "INTEGER"), ("exit_eval_at", "TEXT"), ("exit_eval_independent", "INTEGER"),
              ("exit_no_quote", "INTEGER"), ("exit_stale_quote", "INTEGER"), ("exit_insufficient_depth", "INTEGER"),
              ("missing_bar_universe", "INTEGER"), ("incomplete_bar_universe", "INTEGER"),
              ("missing_bar_blocked", "INTEGER"), ("incomplete_bar_blocked", "INTEGER"),
              ("stale_quote_blocked", "INTEGER"), ("insufficient_depth_blocked", "INTEGER"),
              ("partial_fill_entries", "INTEGER"), ("tick_gap_min", "REAL"),
              # ── P0-2·P1-1: 실행 출처·tick 저장 검증·청산 오류 전파
              ("run_source", "TEXT"), ("tick_persisted", "INTEGER"), ("exit_error", "TEXT"),
              ("partial_exits", "INTEGER"), ("remaining_positions", "INTEGER"),
              ("exit_new_tick_verified", "INTEGER"), ("accounting_version", "TEXT"),
              # ── 제56차 P0-1: 포지션별 SAVEPOINT 후 반환 수 ↔ 실제 영속 완전청산 수 대조
              ("exits_filled_persisted", "INTEGER"), ("exit_count_match", "INTEGER")],
}


def ensure_columns(con):
    """기존 원장에만 없는 진단 열을 추가한다(ADD COLUMN 만 수행, 기존 행 무변경)."""
    for table, cols in EXTRA_COLUMNS.items():
        have = {c[1] for c in con.execute("pragma table_info(%s)" % table)}
        for name, typ in cols:
            if name not in have:
                con.execute("alter table %s add column %s %s" % (table, name, typ))
    con.commit()


def meta_get(con, key, default=None):
    row = con.execute("select value from meta where key=?", (key,)).fetchone()
    return row[0] if row else default


def meta_set(con, key, value):
    con.execute("insert or replace into meta(key,value) values(?,?)", (key, str(value)))


def add_event(con, event_id, kind, payload):
    js = json.dumps(payload, ensure_ascii=False, default=str, sort_keys=True)
    con.execute("insert into events(event_id,kind,at,payload_sha256,payload_json) values(?,?,?,?,?)",
                (event_id, kind, now_iso(), hashlib.sha256(js.encode()).hexdigest()[:24], js))


# ── 인과성 ───────────────────────────────────────────────────────────────────
def causality(mk: str, C: int, receipts: dict, decision_at: float):
    """판단시각에 실제로 관측 가능했는지 판정한다.

    first_received_at  = 판단 입력봉(as_of 봉)을 수집기가 처음 받은 시각
    feature_available_at = 특징 계산에 쓰인 모든 봉이 도착한 시각(가장 늦은 수신)
    둘 다 decision_at 이하여야 정상 신호다.
    """
    bar_ts = C - 60
    first = receipts.get((mk, bar_ts))
    day_start = int((C + 9 * 3600) // 86400 * 86400 - 9 * 3600)
    lo = max(bar_ts - 4 * 3600, day_start, bar_ts - 240 * 60)
    span = [lo + 60 * k for k in range(int((bar_ts - lo) // 60) + 1)]
    have = [receipts[(mk, t)] for t in span if (mk, t) in receipts]
    missing = [t for t in span if (mk, t) not in receipts]
    feat = max(have) if have else None
    ok = first is not None and feat is not None and first <= decision_at and feat <= decision_at
    return dict(
        first_received_at=(iso(first) if first else None),
        feature_available_at=(iso(feat) if feat else None),
        bar_lag_s=(first - decision_at) if first else None,      # 판단시각 대비 후착 초(592 = POD 사례)
        bar_receipt_lag_s=(first - bar_ts) if first else None,   # 봉 마감 대비 수신 지연 초
        first_after_decision_s=(first - decision_at) if first else None,
        feature_after_decision_s=(feat - decision_at) if feat else None,
        receipts_missing=len(missing), window_bars=len(span),
        ok=bool(ok),
    )


# ── 봉 품질(신뢰성 4항): 누락 봉 · 불완전 봉 ──────────────────────────────────
def bar_quality(mk: str, C: int, receipts: dict, last_bars: int = BARQ_LAST_BARS):
    """판단 입력봉(bar_ts=C-60)과 직전 봉들의 품질을 따로 판정한다.

    · missing_bar    : as_of 봉이 없거나, 직전 5분(5봉) 중 빠진 봉이 있으면(=5분 특징이 공백을 건너뛰어 계산됨)
    · incomplete_bar : as_of 봉을 그 봉 마감 전(bar_ts+60 이전)에 처음 받아 부분 값일 가능성
    두 사유는 causality_violation(후착)과 별도 코드로 기록된다.
    """
    bar_ts = C - 60
    q = dict(symbol=mk, bar_ts=iso(bar_ts), checked_bars=last_bars, missing_bar=False, incomplete_bar=False,
             missing_bars=0, missing_at=[], first_received_at=None, early_by_s=None, reason=None)
    first = receipts.get((mk, bar_ts))
    if first is None:
        q.update(missing_bar=True, missing_bars=last_bars, reason="missing_bar")
        return q
    q["first_received_at"] = iso(first)
    if first < bar_ts + 60:
        q.update(incomplete_bar=True, early_by_s=r4(bar_ts + 60 - first, 1))
    span = [bar_ts - 60 * k for k in range(1, last_bars)]
    miss = [t for t in span if (mk, t) not in receipts]
    if miss:
        q.update(missing_bar=True, missing_bars=len(miss), missing_at=[iso(t) for t in miss[:4]])
    q["reason"] = ("missing_bar" if q["missing_bar"] else ("incomplete_bar" if q["incomplete_bar"] else None))
    return q


# ── 신호·탈락 기록 ──────────────────────────────────────────────────────────
def insert_signal(con, rec: dict, run_id: str, tick_id: str, prov_start: float):
    """append-only 삽입. 같은 event_id 는 무시(중복 방지), 그 밖의 제약 위반은 그대로 드러낸다."""
    dec = parse_iso(rec["decision_at"])
    if dec < prov_start - ROUND_S:
        raise ValueError("prospective_start 이전 회차는 신호로 기록할 수 없다: %s" % rec["decision_at"])
    cols = list(rec.keys())
    try:
        con.execute("insert into ledger(%s) values(%s)" % (",".join(cols), ",".join("?" * len(cols))),
                    [rec[c] for c in cols])
        return True
    except sqlite3.IntegrityError as e:
        msg = str(e)
        if "UNIQUE" in msg and "event_id" in msg:
            return False
        raise


def insert_rejection(con, run_id, tick_id, mk, round_at, strategy_id, stage, reason, rule_score,
                     decision_at, caus, detail, created):
    con.execute(
        "insert or ignore into rejections(run_id,tick_id,market,symbol,round_at,strategy_id,stage,reason,"
        "rule_score,decision_at,first_received_at,feature_available_at,lag_s,detail_json,data_provenance,created_at)"
        " values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (run_id, tick_id, "UP", mk, round_at, strategy_id, stage, reason, rule_score, decision_at,
         (caus or {}).get("first_received_at"), (caus or {}).get("feature_available_at"),
         (caus or {}).get("bar_lag_s"), json.dumps(detail or {}, ensure_ascii=False, default=str),
         PROV, created))


def day_bounds(ts: int):
    d0 = int((ts + 9 * 3600) // 86400 * 86400 - 9 * 3600)
    return d0, d0 + 86400


# ── 한 회차 평가 (핵심 tick) ─────────────────────────────────────────────────
def evaluate_round(con, C, decision_at, now, run_id, tick_id, prov_start, max_sec, started,
                   want_ws=True, round_note=None):
    """회차 C 의 후보를 동결 규칙으로 평가하고, 통과분만 실호가로 진입시킨다."""
    fz = frozen()
    m = p54()
    prm = prec_params()
    diag = dict(universe=0, bars_at_round=0, rows_built=0, rule_candidates=0, gate_pass_frozen=0,
                causality_checked=0, causality_violations=0, budget_blocked=0, cooldown_blocked=0,
                duplicate_blocked=0, entry_window_expired=0, live_quote_symbols=0, signals_emitted=0,
                entries_filled=0, exits_checked=0, exits_filled=0, ws_messages=0, ws_orderbooks=0,
                ws_candles=0, rest_calls=0, errors=[], blocking_reason=None,
                bar_quality_checked=0, missing_bar_universe=0, incomplete_bar_universe=0,
                missing_bar_blocked=0, incomplete_bar_blocked=0, stale_quote_blocked=0,
                insufficient_depth_blocked=0, partial_fill_entries=0, stage_counts={})
    round_iso = iso(C)
    dec_iso = iso(decision_at)

    # 이미 평가한 회차는 다시 하지 않는다(중복 방지)
    if con.execute("select 1 from rounds where round_at=?", (round_iso,)).fetchone():
        diag["blocking_reason"] = "round_already_evaluated"
        return diag

    panel = load(P52_PANEL) or {}
    universe = panel.get("symbols") or []
    diag["universe"] = len(universe)

    bar_ts = C - 60
    present = markets_with_bar(bar_ts)
    diag["bars_at_round"] = len(present)
    if not present:
        diag["blocking_reason"] = "no_bars_at_round:collector_lag_or_market_quiet"
        return diag

    cache = bulk_bars(present, C - BAR_LOOKBACK_S)
    orig = m._db_bars
    m._db_bars = patched_db_bars(cache)
    try:
        rows = m.fresh_rows(present, np.array([C], dtype=np.int64),
                            _dt.datetime.fromtimestamp(C - BAR_LOOKBACK_S, KST).strftime("%Y-%m-%dT%H:%M:%S"))
        sc = m.score_fresh(rows, prm) if rows else None
    finally:
        m._db_bars = orig
    diag["rows_built"] = len(rows)
    if not rows:
        diag["blocking_reason"] = "no_feature_rows"
        return diag

    receipts = receipts_map(max(C - 4 * 3600, day_bounds(C)[0]))
    # 봉 품질 현장 통계(차단과 별도로 전 종목 상태를 tick 진단에 남긴다)
    for row in rows:
        bq = bar_quality(row["market"], C, receipts)
        diag["missing_bar_universe"] += int(bq["missing_bar"])
        diag["incomplete_bar_universe"] += int(bq["incomplete_bar"])
    gate_ok_count = 0
    cands = []
    rule = sc["rule"]
    for k, row in enumerate(rows):
        rs = float(rule[k]) if np.isfinite(rule[k]) else -9.0
        gate_frozen = bool(sc["gate"][k])
        gate_ok_count += int(gate_frozen)
        if rs < 1.0:
            continue
        cands.append(dict(k=k, row=row, rule=rs, gate_frozen=gate_frozen,
                          chase=float(sc["chase"][k]) if np.isfinite(sc["chase"][k]) else None,
                          spread=float(sc["spread"][k]), impact=float(sc["impact"][k]),
                          depth=float(sc["depth"][k])))
    diag["rule_candidates"] = len(cands)
    diag["gate_pass_frozen"] = int(gate_ok_count)

    # 원형별 예산·쿨다운 상태
    d0, d1 = day_bounds(decision_at)
    taken = collections.defaultdict(list)
    for sym, st, dt_ in con.execute("select symbol, strategy_id, decision_at from ledger "
                                    "where data_provenance=? and decision_at>=? and decision_at<?",
                                    (PROV, iso(d0), iso(d1))):
        taken[st].append((sym, parse_iso(dt_)))

    to_emit = []
    for pid, pdef in fz["protos"].items():
        is_p1 = pid.startswith("P1")
        lam = 0.0 if is_p1 else 1.0
        pool = [c for c in cands if (c["gate_frozen"] or not is_p1)]
        pool.sort(key=lambda c: -(c["rule"] - lam * (c["chase"] or 0.0)))
        used = list(taken.get(pid, []))
        for c in pool:
            mk = c["row"]["market"]
            rank = c["rule"] - lam * (c["chase"] or 0.0)
            # ── 신뢰성 4항: 누락 봉·불완전 봉을 후착(causality)과 별도 사유로 먼저 차단
            bq = bar_quality(mk, C, receipts)
            diag["bar_quality_checked"] += 1
            if bq["missing_bar"] or bq["incomplete_bar"]:
                reason = "missing_bar" if bq["missing_bar"] else "incomplete_bar"
                diag[reason + "_blocked"] += 1
                insert_rejection(con, run_id, tick_id, mk, round_iso, pid, "bar_quality", reason,
                                 r4(c["rule"]), dec_iso, None,
                                 dict(bar_quality=bq, rule_score=r4(c["rule"]), gate_frozen=c["gate_frozen"],
                                      would_have_emitted=True,
                                      note=("직전 5분 봉 공백으로 5분 특징이 공백을 건너뛰어 계산됨" if bq["missing_bar"]
                                            else "봉 마감 전에 처음 받은 값이라 부분 봉일 수 있음")), now_iso())
                continue
            caus = causality(mk, C, receipts, decision_at)
            diag["causality_checked"] += 1
            if not caus["ok"]:
                diag["causality_violations"] += 1
                insert_rejection(con, run_id, tick_id, mk, round_iso, pid, "causality",
                                 "causality_violation:first_received_or_feature_after_decision",
                                 r4(c["rule"]), dec_iso, caus,
                                 dict(bar_lag_s=caus["bar_lag_s"], first_after_decision_s=caus["first_after_decision_s"],
                                      feature_after_decision_s=caus["feature_after_decision_s"],
                                      rule_score=r4(c["rule"]), gate_frozen=c["gate_frozen"],
                                      would_have_emitted=True,
                                      note="판단시각 이후에 도착한 봉으로 만든 신호 — 선행정보 사용이므로 차단",
                                      first_received_at=caus["first_received_at"],
                                      feature_available_at=caus["feature_available_at"],
                                      decision_at=dec_iso), now_iso())
                continue
            # 같은 종목 중복
            if any(s == mk and t == decision_at for s, t in used):
                diag["duplicate_blocked"] += 1
                insert_rejection(con, run_id, tick_id, mk, round_iso, pid, "duplicate",
                                 "duplicate:same_symbol_same_round", r4(c["rule"]), dec_iso, caus, {}, now_iso())
                continue
            # 쿨다운(종목 단위 60분, 날짜 경계 넘어 유지)
            last = max([t for s, t in used if s == mk], default=None)
            if last is not None and 0 <= (decision_at - last) < COOLDOWN_MIN * 60:
                diag["cooldown_blocked"] += 1
                insert_rejection(con, run_id, tick_id, mk, round_iso, pid, "cooldown",
                                 "cooldown:%dmin" % COOLDOWN_MIN, r4(c["rule"]), dec_iso, caus,
                                 dict(last_decision_at=iso(last)), now_iso())
                continue
            # 하루 예산
            if len(used) >= BUDGET_PER_DAY:
                diag["budget_blocked"] += 1
                insert_rejection(con, run_id, tick_id, mk, round_iso, pid, "budget",
                                 "budget:%d/day" % BUDGET_PER_DAY, r4(c["rule"]), dec_iso, caus,
                                 dict(used_today=len(used)), now_iso())
                continue
            used.append((mk, decision_at))
            to_emit.append(dict(pid=pid, pdef=pdef, c=c, caus=caus, rank=rank))

    if not to_emit:
        # 동시 실행(예약 회차 + 수동 점검 등)이 같은 round_at 을 동시에 쓰면 종전 `insert` 는
        # UNIQUE 제약으로 터져 tick 전체가 실패했다(2026-12-01 11:48 실측: runner_rc=3 경보).
        # 회차 기록은 멱등이 맞다 — 이미 기록된 회차라면 이번 tick 은 평가 결과만 남기고 넘긴다.
        con.execute("insert or ignore into rounds(round_at,evaluated_at,decision_at,rows,candidates,signals,note)"
                    " values(?,?,?,?,?,?,?)", (round_iso, now_iso(), dec_iso, len(rows), len(cands), 0,
                                               round_note or "no_eligible_signal"))
        return diag

    # ── WS 실호가: 진입 후보만(청산은 tick 진입점에서 미청산 포지션만 따로 평가한다) ─────
    syms = [e["c"]["row"]["market"] for e in to_emit]
    ws = dict(books={}, candles={}, messages=0, errors=[])
    if want_ws and syms and (time.time() - started) < max_sec - 6:
        ws = ws_collect_sync(sorted(set(syms)), seconds=WS_WINDOW_S, deadline=started + max_sec - 2)
    diag["ws_messages"] = ws.get("messages", 0)
    diag["ws_orderbooks"] = len(ws.get("books") or {})
    diag["ws_candles"] = len(ws.get("candles") or {})
    diag["live_quote_symbols"] = len(ws.get("books") or {})
    if ws.get("errors"):
        diag["errors"].extend(ws["errors"][:5])

    # ── 신호 삽입(진입 호가 포함) ──────────────────────────────────────────
    for e in to_emit:
        row, pid, pdef, caus = e["c"]["row"], e["pid"], e["pdef"], e["caus"]
        mk = row["market"]
        book = (ws.get("books") or {}).get(mk)
        eid = event_id_for("UP", mk, pid, dec_iso, round_iso)
        entry = dict(entry_price=None, entry_price_source=None, entry_quote_received_at=None,
                     entry_quote_ts=None, entry_quote_age_s=None, entry_quote_delay_s=None,
                     entry_fillable_krw=None, entry_fillable_1m=None, entry_best_ask=None,
                     entry_best_bid=None, entry_spread_pct=None, entry_book_levels=None,
                     entry_filled_krw=None, entry_fill_ratio=None, entry_filled_qty=None,
                     accounting_version=QTY_ACCOUNTING_VERSION)
        fill_status = "unfilled_no_ws_quote"
        maturity = "unfilled"
        gate_live = None
        entry_policy = None
        if book is not None:
            dec_fill = entry_fill_decision(book, decision_at)
            fill_status = dec_fill["status"]
            if dec_fill.get("reason") == "stale_quote":
                diag["stale_quote_blocked"] += 1
                insert_rejection(con, run_id, tick_id, mk, round_iso, pid, "quote", "stale_quote",
                                 r4(e["c"]["rule"]), dec_iso, caus,
                                 dict(quote_age_s=dec_fill["quote_age_s"], max_age_s=QUOTE_MAX_AGE_S,
                                      delay_s=dec_fill["delay_s"], would_have_emitted=True), now_iso())
            elif dec_fill.get("reason") == "insufficient_depth":
                diag["insufficient_depth_blocked"] += 1
                insert_rejection(con, run_id, tick_id, mk, round_iso, pid, "depth", "insufficient_depth",
                                 r4(e["c"]["rule"]), dec_iso, caus,
                                 dict(ask_fill_krw=dec_fill["ask_fill_krw"], order_krw=ORDER_KRW,
                                      fill_ratio=dec_fill["fill_ratio"], min_ratio=PARTIAL_FILL_MIN_RATIO,
                                      book_levels=book.get("levels"), would_have_emitted=True), now_iso())
            elif dec_fill["status"] == "unfilled_quote_window_expired":
                diag["entry_window_expired"] += 1
            elif dec_fill["status"] in ("filled_ws_ask_vwap", "partial_fill_insufficient_depth"):
                entry_policy = dec_fill["policy"]
                entry.update(entry_price=dec_fill["price"], entry_price_source="ws_orderbook:ask_vwap_1m",
                             entry_quote_received_at=iso(book["received_at"]),
                             entry_quote_ts=iso(book["observed_at"]) if book.get("observed_at") else None,
                             entry_quote_age_s=dec_fill["quote_age_s"],
                             entry_quote_delay_s=dec_fill["delay_s"],
                             entry_fillable_krw=dec_fill["ask_fill_krw"],
                             entry_fillable_1m=int(bool(book["ask_fillable_1m"])),
                             entry_best_ask=book["best_ask"], entry_best_bid=book["best_bid"],
                             entry_spread_pct=r4(book["spread_pct"], 4), entry_book_levels=book["levels"],
                             entry_filled_krw=dec_fill["filled_krw"], entry_fill_ratio=dec_fill["fill_ratio"],
                             entry_filled_qty=r4(dec_fill["filled_krw"] / dec_fill["price"], 12))
                maturity = "immature"
                if dec_fill["status"] == "partial_fill_insufficient_depth":
                    diag["partial_fill_entries"] += 1
                # 실호가 기준 구조 점검(기록만; 동결 규칙을 완화하지 않는다)
                gate_live = bool(book["spread_pct"] is not None and book["spread_pct"] <= 1.0
                                 and book["depth_ask_krw"] >= 2.0e7 and book["ask_fillable_1m"])
        # 87차 트랙C: decision_lag_s = **실측** 판단 지연(decision_at − first_received_at).
        #   98.1초는 설계 상수이므로 decision_lag_planned_s 에 따로 남긴다(과거 행은 무변경).
        _dlag = None
        try:
            if caus.get("first_received_at"):
                _dlag = r4(parse_iso(dec_iso) - parse_iso(caus["first_received_at"]), 1)
        except Exception:
            _dlag = None
        rec = dict(event_id=eid, market="UP", symbol=mk, strategy_id=pid,
                   signal_id="prospective:%s:%s:%s" % (pid, mk, round_iso),
                   decision_at=dec_iso, first_received_at=caus["first_received_at"],
                   feature_available_at=caus["feature_available_at"], feature_cutoff=iso(C),
                   model_version="%s frozen %s (규칙 원형·확률모델 없음)" % (fz["task_version"], fz["generated_at"]),
                   model_sha256=fz["param_sha"].get(pid), predicted_probability=None,
                   prediction_target="tp+%.1f%%/sl%.1f%%/hold%dmin" % (TP_PCT, SL_PCT, HOLD_MIN),
                   prediction_horizon="PT%dM" % HOLD_MIN, predicted_return=None,
                   event_onset_at=None, entry_decision_at=dec_iso if entry["entry_price"] else None,
                   **entry,
                   exit_decision_at=None, exit_quote_received_at=None, exit_price=None, exit_price_source=None,
                   realized_return=None, fees=None, spread_cost=None, slippage=None, net_return=None,
                   fill_status=fill_status, exit_reason=("pending_maturity" if entry["entry_price"] else "no_entry_fill"),
                   maturity_status=maturity, data_provenance=PROV,
                   round_at=round_iso, entry_policy=entry_policy, exit_policy=None,
                   decision_lag_s=_dlag, decision_lag_planned_s=r4(DECISION_LAG_S, 1),
                   decision_lag_source=("measured" if _dlag is not None else "planned_not_observed"),
                   decision_mode="frozen_fast_lag",
                   exit_quote_ts=None, exit_quote_age_s=None, exit_quote_delay_s=None,
                   exit_fillable_krw=None, exit_fillable_1m=None, exit_best_bid=None, exit_best_ask=None,
                   exit_spread_pct=None, exit_book_levels=None,
                   bar_quality_json=json.dumps(bar_quality(mk, C, receipts), ensure_ascii=False, default=str),
                   exit_filled_krw=None, exit_fill_ratio=None, exit_fill_status=None,
                   rule_score=r4(e["c"]["rule"]), rank_score=r4(e["rank"]), chase_prob=r4(e["c"]["chase"], 6),
                   gate_frozen_pass=int(bool(e["c"]["gate_frozen"])),
                   gate_live_pass=(None if gate_live is None else int(gate_live)),
                   run_id=run_id, tick_id=tick_id,
                   aux_json=json.dumps(dict(
                       proto_id=pid, proto_role=pdef.get("role"),
                       frozen_param_sha256=pdef.get("param_sha256"),
                       bar_receipt_lag_s=caus["bar_lag_s"], feature_lag_s=caus["feature_after_decision_s"],
                       gate_frozen=dict(pass_=bool(e["c"]["gate_frozen"]), spread_proxy_pct=r4(e["c"]["spread"]),
                                        impact_proxy_pct=r4(e["c"]["impact"], 6), depth_proxy_krw=r4(e["c"]["depth"], 0)),
                       gate_live=dict(pass_=gate_live, spread_pct=entry["entry_spread_pct"],
                                      depth_ask_krw=r4(book["depth_ask_krw"], 0) if book else None,
                                      ask_fillable_1m=entry["entry_fillable_1m"]),
                       entry_book=(None if not book else dict(best_ask=book["best_ask"], best_bid=book["best_bid"],
                                                              ask_vwap=r4(book["ask_vwap"], 8), bid_vwap=r4(book["bid_vwap"], 8),
                                                              levels=book["levels"], source=book["source"],
                                                              observed_at=iso(book["observed_at"]) if book.get("observed_at") else None,
                                                              received_at=iso(book["received_at"]))),
                       ws_candle=(ws.get("candles") or {}).get(mk),
                       live_vs_proxy_spread_ratio=(r4(book["spread_pct"] / e["c"]["spread"], 3)
                                                   if book and e["c"]["spread"] else None),
                       cost_note="VWAP 체결가가 스프레드·임팩트를 포함하므로 net = gross - 수수료 0.10%만. 이중계산 금지",
                       ws_rest_calls=0), ensure_ascii=False, default=str),
                   created_at=now_iso())
        if insert_signal(con, rec, run_id, tick_id, prov_start):
            diag["signals_emitted"] += 1
            diag["entries_filled"] += int(bool(entry["entry_price"]))
            add_event(con, eid, "signal", dict(strategy_id=pid, symbol=mk, decision_at=dec_iso,
                                               filled=bool(entry["entry_price"]), fill_status=fill_status))
        else:
            diag["duplicate_blocked"] += 1

    # ── 미청산 포지션 청산 판정은 tick 최우선 단계에서 끝냈다(tickify 참조) ──
    con.execute("insert or ignore into rounds(round_at,evaluated_at,decision_at,rows,candidates,signals,note)"
                " values(?,?,?,?,?,?,?)",
                (round_iso, now_iso(), dec_iso, len(rows), len(cands), diag["signals_emitted"],
                 round_note or ("ok" if diag["signals_emitted"] else "no_eligible_signal")))
    return diag


def _open_positions(con):
    """미청산 포지션과 **보유 코인 수량**을 돌려준다(qty_v2).

    remaining_qty = entry_filled_qty - 누적 매도수량. 옛 행(qty_v2 이전)은
    entry_filled_krw / entry_price 로 수량을 유도해 같은 회계로 이어서 평가한다(행 수정 없음).
    """
    rows = con.execute("select event_id, symbol, strategy_id, entry_price, entry_quote_received_at, decision_at,"
                       " coalesce(entry_filled_krw, ?), entry_filled_qty, coalesce(cum_exit_qty, 0),"
                       " coalesce(exit_filled_qty, 0), exit_filled_krw, accounting_version, cum_realized_pnl_krw,"
                       " coalesce(cum_exit_proceeds_krw, 0)"
                       " from ledger where data_provenance=?"
                       " and entry_price is not null and exit_price is null"
                       " order by entry_quote_received_at", (ORDER_KRW, PROV)).fetchall()
    out = []
    for (eid, sym, sid, px, ent_at, dec_at, filled_krw, filled_qty, cum_qty, ex_filled_qty,
         ex_filled_krw, acct, cum_pnl, cum_proceeds) in rows:
        px = float(px)
        cost_krw = float(filled_krw or ORDER_KRW)
        qty = (float(filled_qty) if filled_qty is not None else cost_krw / px)
        if not qty or qty <= 0:
            continue
        sold = float(cum_qty or 0.0) or float(ex_filled_qty or 0.0)
        remaining = qty - sold
        if remaining <= _dust_qty(qty):
            continue
        out.append(dict(event_id=eid, symbol=sym, strategy_id=sid, entry_price=px, entry_at=parse_iso(ent_at),
                        decision_at=dec_at, filled_krw=cost_krw, entry_qty=qty, remaining_qty=remaining,
                        sold_qty=sold, cum_proceeds_krw=float(cum_proceeds or 0.0),
                        cum_realized_pnl_krw=float(cum_pnl or 0.0),
                        accounting_version=(acct or "qty_v1_legacy")))
    return out


def _dust_qty(entry_qty):
    """이 미만으로 남으면 먼지로 보고 전량청산으로 처리한다(최소 1사토시, 매수수량의 100만분의 1)."""
    try:
        return max(1e-8, float(entry_qty) * 1e-6)
    except (TypeError, ValueError):
        return 1e-8


QTY_ACCOUNTING_VERSION = "qty_v2"


def _record_exit_fill(con, p, b, now, run_id, tick_id, reason, fills, cost_of_sold, leg_pnl, qty_after,
                      cum_qty, cum_proceeds, cum_pnl, realized_pct, remaining_value, kind):
    """부분·전량 청산 체결을 append-only `exit_fills` 에 남긴다(기존 손익 기록 덮어쓰기 없음)."""
    con.execute(
        "insert into exit_fills(event_id,symbol,strategy_id,filled_at,tick_id,run_id,exit_reason,fill_kind,"
        "entry_price,entry_qty,entry_cost_krw,exit_price,exit_qty,exit_krw,qty_before,qty_after,"
        "proceeds_before_krw,cum_qty_sold,cum_proceeds_krw,leg_pnl_krw,cum_realized_pnl_krw,"
        "realized_return_pct,remaining_value_krw,quote_age_s,bid_levels_used,book_json,"
        "accounting_version,data_provenance,created_at)"
        " values(" + ",".join("?" * 29) + ")",
        (p["event_id"], p["symbol"], p["strategy_id"], iso(now), tick_id, run_id, reason, kind,
         p["entry_price"], p["entry_qty"], p["filled_krw"], r4(fills["vwap"], 10), float(fills["filled_qty"]),
         r4(fills["filled_krw"], 4), p["remaining_qty"], r4(qty_after, 12), p["cum_proceeds_krw"],
         r4(cum_qty, 12), r4(cum_proceeds, 4), r4(leg_pnl, 4), r4(cum_pnl, 4), r4(realized_pct, 6),
         r4(remaining_value, 4), r4(b["received_at"] - (b.get("observed_at") or b["received_at"]), 3),
         fills.get("levels_used"),
         json.dumps(dict(best_bid=b["best_bid"], best_ask=b["best_ask"], bid_vwap=r4(b.get("bid_vwap"), 8),
                         levels=b["levels"], source=b["source"], cost_of_sold_krw=r4(cost_of_sold, 4)),
                    ensure_ascii=False, default=str),
         QTY_ACCOUNTING_VERSION, PROV, now_iso()))


def _process_exits(con, positions, books, now, run_id, tick_id, round_iso=None, diag=None):
    """미청산 포지션 청산 평가 — **보유 수량(remaining_qty)** 기준(qty_v2).

    이전 구현의 결함(제55차 코드감사 P0): 진입 원화금액을 예산으로 bid 사다리를 소진해서
    ① 가격이 오르면 보유보다 적은 수량만 팔고, ② 잔량이 모자라면 아무것도 팔지 않고 영구 보류했다.
    지금은 remaining_qty 만큼만 매도하고, 잔량이 모자라면 **부분 청산액·누적 실현손익·잔여 수량**을
    기록한 뒤 포지션을 유지한다(가상 전량체결 금지).

    반환: 완전 청산된 포지션 수(=exits_filled). 부분 청산은 diag['partial_exits'] 로 따로 센다.

    제56차 P0-1: 포지션별 SQLite SAVEPOINT 로 격리한다. 이전 구현은 한 포지션에서 예외가 나면
    `con.rollback()` 으로 **직전 포지션의 미커밋 청산 기록까지** 되돌렸는데 반환값에는 그 성공이
    남아, 반환 성공 수와 원장 영속 건수가 어긋났다. 지금은 성공한 포지션은 RELEASE(바깥 트랜잭션이
    없으면 그 시점에 커밋), 실패한 포지션만 ROLLBACK TO 로 그 포지션의 변경만 되돌린다.
    실제 영속 건수는 tick() 이 커밋 후 ledger 를 재조회해 대조한다(exits_filled_persisted).
    """
    n = 0
    diag = diag if diag is not None else {}
    round_iso = round_iso or iso(int(now // ROUND_S * ROUND_S))
    diag.setdefault("partial_exits", 0)
    diag.setdefault("exit_errors", [])
    diag.setdefault("exit_savepoint_ok", 0)
    diag.setdefault("exit_savepoint_rolled_back", 0)
    diag.setdefault("exits_closed_event_ids", [])
    for i, p in enumerate(positions):
        sp = "exit_sp_%d" % i
        try:
            con.execute("SAVEPOINT " + sp)
        except Exception as e:  # noqa: BLE001 — 세이브포인트 자체를 못 열면 그 포지션은 건드리지 않는다
            msg = "exit_savepoint_open:%s:%s:%s" % (p.get("symbol"), p.get("event_id"),
                                                    type(e).__name__ + ":" + str(e)[:140])
            diag["exit_errors"].append(msg)
            diag["error"] = msg
            continue
        try:
            got = _process_one_exit(con, p, books, now, run_id, tick_id, round_iso, diag)
            con.execute("RELEASE " + sp)
            diag["exit_savepoint_ok"] += 1
            n += got
            if got:
                diag["exits_closed_event_ids"].append(p.get("event_id"))
        except Exception as e:  # noqa: BLE001  — 한 포지션 오류가 다른 포지션 청산을 막지 않게 격리
            msg = "exit_position:%s:%s:%s" % (p.get("symbol"), p.get("event_id"),
                                              type(e).__name__ + ":" + str(e)[:140])
            diag["exit_errors"].append(msg)
            diag["error"] = msg
            try:
                con.execute("ROLLBACK TO " + sp)
                con.execute("RELEASE " + sp)
                diag["exit_savepoint_rolled_back"] += 1
            except Exception as e2:  # noqa: BLE001 — 세이브포인트 되돌리기 불가 = 연결/트랜잭션 손상
                diag["exit_errors"].append("exit_savepoint_rollback_failed:%s:%s" % (
                    type(e2).__name__, str(e2)[:120]))
                diag["exit_txn_broken"] = 1
                try:
                    con.rollback()
                except Exception:  # noqa: BLE001
                    pass
    return n


def _process_one_exit(con, p, books, now, run_id, tick_id, round_iso, diag):
    b = books.get(p["symbol"])
    if not b or not b.get("bid_vwap"):
        diag["exit_no_quote"] = diag.get("exit_no_quote", 0) + 1
        return 0
    age = b["received_at"] - (b.get("observed_at") or b["received_at"])
    if age > QUOTE_MAX_AGE_S:
        diag["exit_stale_quote"] = diag.get("exit_stale_quote", 0) + 1
        insert_rejection(con, run_id, tick_id, p["symbol"], round_iso, p["strategy_id"], "exit",
                         "stale_quote", None, iso(now), None,
                         dict(quote_age_s=r4(age, 3), max_age_s=QUOTE_MAX_AGE_S, open_position=True,
                              remaining_qty=p["remaining_qty"],
                              note="오래된 호가로 청산을 기록하지 않는다(포지션 유지)"), now_iso())
        return 0
    held_s = now - p["entry_at"]
    need_qty = float(p["remaining_qty"])
    fills = walk_levels_qty(b.get("bids") or [], need_qty) if b.get("bids") else None
    if not fills or fills["filled_qty"] <= 0:
        # 사다리 정보가 없거나 최우선 bid 잔량이 0 → 이번 tick 은 청산 불가(사유만 남긴다)
        diag["exit_insufficient_depth"] = diag.get("exit_insufficient_depth", 0) + 1
        insert_rejection(con, run_id, tick_id, p["symbol"], round_iso, p["strategy_id"], "exit",
                         "insufficient_depth", None, iso(now), None,
                         dict(needed_qty=r4(need_qty, 12), bid_fill_qty=0.0,
                              bid_fill_krw=r4(b.get("bid_fill_krw") or 0, 0), open_position=True,
                              note="청산 bid 잔량 0 — 다음 tick 재평가"), now_iso())
        return 0
    px = float(fills["vwap"])
    chg = (px / p["entry_price"] - 1.0) * 100.0
    reason = None
    if held_s >= HOLD_MIN * 60:
        reason = "timeout"
    elif chg <= SL_PCT:
        reason = "stop"
    elif chg >= TP_PCT:
        reason = "target"
    if not reason:
        return 0

    qty_sold = float(fills["filled_qty"])
    proceeds = float(fills["filled_krw"])
    qty_after = max(0.0, need_qty - qty_sold)
    cost_of_sold = qty_sold * p["entry_price"]
    leg_pnl = proceeds - cost_of_sold
    cum_qty = p["sold_qty"] + qty_sold
    cum_proceeds = p["cum_proceeds_krw"] + proceeds
    cum_pnl = p["cum_realized_pnl_krw"] + leg_pnl
    realized_pct = (cum_pnl / (p["entry_price"] * cum_qty) * 100.0) if cum_qty > 0 else None
    best_bid = float(b.get("best_bid") or px)
    remaining_value = qty_after * best_bid
    full = qty_after <= _dust_qty(p["entry_qty"]) or remaining_value < 1.0
    kind = "full" if full else ("partial" if p["sold_qty"] <= 0 else "partial")
    _record_exit_fill(con, p, b, now, run_id, tick_id, reason, fills, cost_of_sold, leg_pnl, qty_after,
                      cum_qty, cum_proceeds, cum_pnl, realized_pct, remaining_value, kind)
    delay = b["received_at"] - now  # 청산 판단시각과 호가 수신시각 차이
    row_aux = con.execute("select aux_json from ledger where event_id=?", (p["event_id"],)).fetchone()
    try:
        aux = json.loads((row_aux or [None])[0] or "{}")
    except Exception:  # noqa: BLE001
        aux = {}
    exit_meta = dict(exit_reason=reason, held_s=r4(held_s, 1), change_pct=r4(realized_pct, 6),
                     this_leg=dict(exit_price=r4(px, 10), exit_qty=r4(qty_sold, 12), exit_krw=r4(proceeds, 4),
                                   leg_pnl_krw=r4(leg_pnl, 4), fill_kind=kind),
                     cum=dict(qty=r4(cum_qty, 12), proceeds_krw=r4(cum_proceeds, 4),
                              realized_pnl_krw=r4(cum_pnl, 4), realized_return_pct=r4(realized_pct, 6)),
                     remaining=dict(qty=r4(qty_after, 12), value_krw=r4(remaining_value, 4),
                                    cost_krw=r4(qty_after * p["entry_price"], 4)),
                     exit_book=dict(best_bid=b["best_bid"], best_ask=b["best_ask"], bid_vwap=r4(b.get("bid_vwap"), 8),
                                    levels=b["levels"], source=b["source"], quote_age_s=r4(age, 3)),
                     accounting_version=QTY_ACCOUNTING_VERSION,
                     note=("청산은 tick 시점 실호가(bid 사다리)를 보유 수량만큼만 소진한다. "
                           "부분 청산은 exit_fills 에 누적되고 포지션은 유지된다."))
    prev_exits = aux.get("exits") or []
    prev_exits.append(exit_meta)
    aux["exits"] = prev_exits[-20:]
    aux["exit"] = dict(exit_reason=reason, held_s=r4(held_s, 1), change_pct=r4(realized_pct, 6),
                       notional_krw=r4(p["filled_krw"], 0), bid_fill_krw=r4(proceeds, 0),
                       remaining_qty=r4(qty_after, 12), remaining_value_krw=r4(remaining_value, 4),
                       accounting_version=QTY_ACCOUNTING_VERSION)
    aux_json = json.dumps(aux, ensure_ascii=False, default=str)
    if not full:
        # 부분 청산: exit_price/realized_return 은 비워 두고(포지션 유지) 누적 상태만 갱신한다
        con.execute(
            "update ledger set partial_exit_krw=?, remaining_qty=?, remaining_value_krw=?, cum_exit_qty=?,"
            " cum_exit_proceeds_krw=?, cum_realized_pnl_krw=?, exit_fill_status=?, exit_filled_qty=?,"
            " exit_filled_krw=?, accounting_version=?, aux_json=? "
            "where event_id=? and exit_price is null",
            (r4(cum_proceeds, 4), r4(qty_after, 12), r4(remaining_value, 4), r4(cum_qty, 12),
             r4(cum_proceeds, 4), r4(cum_pnl, 4), "partial_" + reason, r4(cum_qty, 12), r4(cum_proceeds, 4),
             QTY_ACCOUNTING_VERSION, aux_json, p["event_id"]))
        diag["partial_exits"] = diag.get("partial_exits", 0) + 1
        add_event(con, p["event_id"], "exit_partial",
                  dict(reason=reason, exit_qty=r4(qty_sold, 12), exit_krw=r4(proceeds, 4),
                       remaining_qty=r4(qty_after, 12), tick_id=tick_id, run_id=run_id,
                       accounting_version=QTY_ACCOUNTING_VERSION))
        return 0
    cur = con.execute(
        "update ledger set exit_decision_at=?, exit_quote_received_at=?, exit_quote_ts=?, exit_quote_age_s=?,"
        " exit_quote_delay_s=?, exit_price=?, exit_price_source=?, exit_fillable_krw=?, exit_fillable_1m=?,"
        " exit_best_bid=?, exit_best_ask=?, exit_spread_pct=?, exit_book_levels=?, realized_return=?, fees=?,"
        " spread_cost=?, slippage=?, net_return=?, exit_reason=?, maturity_status='matured',"
        " exit_policy=?, aux_json=?, exit_filled_krw=?, exit_fill_ratio=?, exit_fill_status=?,"
        " exit_filled_qty=?, remaining_qty=0, remaining_value_krw=0, cum_exit_qty=?, cum_exit_proceeds_krw=?,"
        " cum_realized_pnl_krw=?, partial_exit_krw=?, accounting_version=?"
        " where event_id=? and exit_price is null",
        (iso(b["received_at"]), iso(b["received_at"]),
         iso(b["observed_at"]) if b.get("observed_at") else None,
         r4(age, 3), r4(delay, 2),
         r4(px, 10), "ws_orderbook:bid_qty_walk", r4(b.get("bid_fill_krw") or 0, 0),
         int(bool(b.get("bid_fillable_1m"))),
         b["best_bid"], b["best_ask"], r4(b["spread_pct"], 4), b["levels"],
         r4(realized_pct, 6), FEE_PCT,
         r4((best_bid / p["entry_price"] - 1.0) * 100.0 - chg, 4),   # 스프레드 성분(측정치)
         r4((px / best_bid - 1.0) * 100.0, 4),                       # 임팩트 성분(측정치)
         r4(realized_pct - FEE_PCT, 6), reason,
         "tick_observed_" + str(reason), aux_json,
         r4(cum_proceeds, 4), r4(min(1.0, cum_qty / p["entry_qty"]), 6),
         ("filled_full" if p["sold_qty"] <= 0 else "filled_full_after_partial"),
         r4(cum_qty, 12), r4(cum_qty, 12), r4(cum_proceeds, 4), r4(cum_pnl, 4),
         r4(cum_proceeds - proceeds, 4), QTY_ACCOUNTING_VERSION,
         p["event_id"]))
    if cur.rowcount == 1:
        add_event(con, p["event_id"], "exit_fill",
                  dict(reason=reason, realized=realized_pct, exit_qty=r4(cum_qty, 12),
                       exit_krw=r4(cum_proceeds, 4), realized_pnl_krw=r4(cum_pnl, 4),
                       tick_id=tick_id, run_id=run_id, accounting_version=QTY_ACCOUNTING_VERSION))
        return 1
    return 0


# ── 사건 시작시각 해석(event_onset_at) ──────────────────────────────────────
def resolve_events(con, limit=200):
    """실제 독립 급등 사건(5분 +5% 이상)의 시작시각만 기록한다. 미확인이면 null 유지."""
    rows = con.execute("select event_id, symbol, decision_at, feature_cutoff from ledger "
                       "where data_provenance=? and event_onset_at is null and exit_price is not null "
                       "order by decision_at desc limit ?", (PROV, limit)).fetchall()
    m = p54()
    n = 0
    done = []
    for eid, mk, dec, cut in rows:
        d = parse_iso(dec)
        bars = m._db_bars(mk, iso(d - 3600)[:19])
        if bars is None or len(bars["ts"]) < 10:
            continue
        ts, c = bars["ts"], bars["close"]
        lo = int(np.searchsorted(ts, d, side="left"))
        hi = int(np.searchsorted(ts, d + HOLD_MIN * 60, side="right"))
        if hi - lo < 6:
            continue                                  # 사건 창이 아직 다 차지 않음
        onset = None
        for j in range(lo + 5, hi):
            prev = c[j - 5]
            if prev > 0 and c[j] / prev - 1.0 >= 0.05:
                onset = int(ts[j - 5]) + 60           # 급등이 시작된 5분 창의 시작 봉 마감
                break
        if onset is None:
            continue
        if iso(onset) == cut:                         # 평가 기준 봉 시각은 절대 쓰지 않는다
            continue
        con.execute("update ledger set event_onset_at=? where event_id=? and event_onset_at is null",
                    (iso(onset), eid))
        add_event(con, eid, "onset_resolve", dict(event_onset_at=iso(onset), source="post_hoc_5m_surge>=5%"))
        n += 1
        done.append(dict(event_id=eid, symbol=mk, event_onset_at=iso(onset)))
    return dict(resolved=n, items=done)


# ── tick ────────────────────────────────────────────────────────────────────
def append_jsonl(path, obj, keep=DIAG_JSONL_MAX):
    """append-only JSONL 한 줄 추가 + 오래된 줄만 잘라내기(기존 기록 수정 없음)."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(obj, ensure_ascii=False, default=str) + "\n")
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
        if len(lines) > keep:
            tmp = path.with_suffix(path.suffix + ".tmp")
            tmp.write_text("\n".join(lines[-keep:]) + "\n", encoding="utf-8")
            os.replace(tmp, path)
    except Exception:  # noqa: BLE001
        pass


def pipeline_diagnostics(out, diag, exit_diag, tick_id, at):
    """한 tick 의 단계별 통과·차단 수치와 사유별 카운트(4항의 분리 기록)."""
    return dict(
        tick_id=tick_id, at=at, mode=out.get("mode"), round_at=out.get("round_at"),
        decision_at=out.get("decision_at"),
        stages=dict(universe=diag.get("universe", 0), bars_at_round=diag.get("bars_at_round", 0),
                    rows_built=diag.get("rows_built", 0), rule_candidates=diag.get("rule_candidates", 0),
                    gate_pass_frozen=diag.get("gate_pass_frozen", 0), bar_quality_checked=diag.get("bar_quality_checked", 0),
                    causality_checked=diag.get("causality_checked", 0), signals_emitted=diag.get("signals_emitted", 0),
                    entries_filled=diag.get("entries_filled", 0), partial_fill_entries=diag.get("partial_fill_entries", 0)),
        blocks=dict(causality_violation=diag.get("causality_violations", 0),
                    missing_bar=diag.get("missing_bar_blocked", 0),
                    incomplete_bar=diag.get("incomplete_bar_blocked", 0),
                    stale_quote=diag.get("stale_quote_blocked", 0),
                    insufficient_depth=diag.get("insufficient_depth_blocked", 0),
                    budget=diag.get("budget_blocked", 0), cooldown=diag.get("cooldown_blocked", 0),
                    duplicate=diag.get("duplicate_blocked", 0),
                    entry_window_expired=diag.get("entry_window_expired", 0)),
        bar_quality=dict(missing_bar_symbols=diag.get("missing_bar_universe", 0),
                        incomplete_bar_symbols=diag.get("incomplete_bar_universe", 0)),
        exits=dict(open_positions=exit_diag.get("open_positions", 0), checked=exit_diag.get("exits_checked", 0),
                   filled=exit_diag.get("exits_filled", 0), no_quote=exit_diag.get("exit_no_quote", 0),
                   stale_quote=exit_diag.get("exit_stale_quote", 0),
                   insufficient_depth=exit_diag.get("exit_insufficient_depth", 0),
                   independent=exit_diag.get("exit_eval_independent", 0)),
        blockers=dict(blocking_reason=diag.get("blocking_reason"), analysis_blocked=bool(diag.get("blocking_reason")),
                      exit_eval_ran=bool(exit_diag.get("exit_eval_independent"))),
        timings_ms=out.get("timings_ms") or {},
        rest_calls=0, errors=[str(e)[:200] for e in (diag.get("errors") or [])][:5])


def tick(db_path, state_dir, mode="live", max_sec=MAX_TICK_SEC, now=None, forced_round=None, want_ws=True,
         run_source=None):
    started = time.time()
    _ROUND.update(started=started, max_sec=float(max_sec))
    now = float(now if now is not None else time.time())
    run_stamp = _dt.datetime.fromtimestamp(now, KST).strftime("%Y%m%dT%H%M%S")
    tick_id = "tk-%s-%s" % (run_stamp, hashlib.sha256(("%.3f" % now).encode()).hexdigest()[:6])
    run_id = "run-" + run_stamp
    run_source = run_source or ("test" if mode == "test" else "manual")
    con = open_db(db_path, mode)
    out = dict(tick_id=tick_id, run_id=run_id, mode=mode, run_source=run_source, db=str(db_path), run_at=iso(now),
               errors=[])
    # 단계별 소요(ms) — 어느 구간이 52초 상한을 잦아먹는지 회차 기록만으로 알 수 있게 한다(2026-12-01).
    _lap_t = [time.time()]

    def _lap(name):
        _now = time.time()
        out.setdefault("timings_ms", {})[name] = round((_now - _lap_t[0]) * 1000)
        _lap_t[0] = _now

    prov_start = meta_get(con, "prospective_start_at")
    if prov_start is None:
        meta_set(con, "prospective_start_at", now_iso())
        meta_set(con, "schema_version", SCHEMA_VERSION)
        meta_set(con, "live_db_path", str(db_path))
        fz0 = frozen()
        meta_set(con, "frozen_param_sha256", json.dumps(fz0["param_sha"], sort_keys=True))
        meta_set(con, "frozen_code_sha256", str(fz0["code_sha256"]))
        prov_start = meta_get(con, "prospective_start_at")
    prov_start_ts = float(parse_iso(prov_start))

    # 데이터 신선도 — P68: 읽기 경로가 실패하면 오래된 값으로 대신 예측하지 않고 이번 tick 을 차단한다.
    _set_state_dir(state_dir)
    db_read = dict(failed=False, error=None)
    out["db_read"] = db_read
    try:
        _open_view(None)                    # 1차: 복제본 → mode=ro(백오프) → backup 스냅숏
        lb = latest_bar_ts()
        db_read.update(_LAST_READ)
    except DBReadError as exc:
        lb = None
        db_read.update(dict(_LAST_READ, failed=True))
        db_read["error"] = str(exc)[:300]
        out["errors"].append("db_read_failed:" + str(exc)[:300])
    lb_age = (now - (parse_iso(lb) + 60)) / 60.0 if lb else None
    out["latest_bar"] = lb
    out["latest_bar_age_min"] = r4(lb_age, 2)
    _lap("db_open")

    if db_read.get("failed"):
        # DB 를 못 읽으면 회차 가용성(round_availability)을 조회할 수 없다 — 읽기 없이 시각만으로 회차를
        # 정하고, 아래 diag 에서 명시적으로 차단한다(오래된 값으로 대신 채우지 않는다).
        C0 = int(math.floor((now - DECISION_LAG_S) / ROUND_S) * ROUND_S)
        C, dec, age, avail = C0, C0 + DECISION_LAG_S, now - (C0 + DECISION_LAG_S), {}
    else:
        C, dec, age, avail = choose_round(now, prov_start_ts, forced_round)
    out.update(round_at=iso(C), decision_at=iso(dec), decision_age_s=r4(age, 1),
               round_availability=avail if len(avail) < 8 else dict(list(avail.items())[:8]))

    # P68 ③: 지금 읽고 있는 소스에 **판단봉이 실제로 있는지** 확인한다. 없으면 더 신선한 경로로
    #   한 번만 승격(복제본→ro→새 스냅숏)하고, 그래도 없으면 오래된 값으로 신호를 만들지 않는다.
    # P68 ⑤: 인과성에 쓰는 영수증이 요구 봉을 덮는지도 확인한다(복제본 영수증 정지 사고).
    if not db_read.get("failed"):
        _cov_con = _VIEW["conn"] if _VIEW else None
        # 종목별 커버리지의 **얕은 부분**(판단봉·영수증 대조)은 반드시 돌린다 — 인과성 게이트의 근거다.
        # 느린 것지는 진단용 **깊은 검사**(종목별 마지막 봉 전수 집계)뿐이므로, 그 질의에만 기한을 건다.
        if _cov_con is not None:
            db_read["receipts_coverage"] = _symbol_coverage(
                _cov_con, C - 60, universe=_UNIVERSE, decision_at=dec,
                deep_budget_s=(2.0 if (_budget_left() or 99) > 10 else 0.0))
        else:
            db_read["receipts_coverage"] = {}
    _lap("coverage")
    if not db_read.get("failed"):
        need = C - 60
        have = parse_iso(db_read.get("max_bar_kst")) if db_read.get("max_bar_kst") else None
        if have is None or have < need:
            try:
                db_read["escalated_from"] = db_read.get("max_bar_kst")
                _open_view(need)
                db_read.update(_LAST_READ)
                out["db_read"] = db_read
            except DBReadError as exc:
                # 승격 실패 → 지금 보기(판단봉을 가진 더 이른 회차)를 그대로 쓴다. 오래된 값으로
                # 새 봉을 만들지 않고, 실제 수신 지연은 decision_age_s 로 남는다.
                db_read["escalation_failed"] = str(exc)[:200]
                db_read["escalation_attempts"] = getattr(exc, "attempts", [])
    _lap("escalate")

    # ── 신뢰성 2항: 미청산 포지션은 회차중복·수집지연·신규후보 0건과 무관하게 매 tick 최우선 평가
    # 하드 마감(워치독) — 여기서부터가 무거운 구간(청산 호가·특징 계산). 예산을 넘기면 BudgetStop 으로
    # 끊고 **기록은 그대로 남긴다**(2026-12-01: 종전엔 이 구간이 52초 상한에 걸려 tick 자체가 사라졌다).
    _arm_budget(float(max_sec) - (time.time() - started) + 2.0)
    positions0 = _open_positions(con)
    round_iso_now = iso(int(now // ROUND_S * ROUND_S))
    exit_diag = dict(exits_checked=0, exits_filled=0, exit_no_quote=0, exit_stale_quote=0,
                     exit_insufficient_depth=0, exit_eval_independent=0, exit_eval_at=None,
                     open_positions=len(positions0), live_quote_symbols_exit=0)
    if positions0:
        exit_diag.update(exit_eval_independent=1, exit_eval_at=iso(now), exits_checked=len(positions0))
        try:
            ws_e = dict(books={}, candles={}, messages=0, errors=[])
            left = max_sec - (time.time() - started) - 14.0     # 회차 특징계산(약 9초)+여유 확보
            if want_ws and left > 2.0:
                ws_e = ws_collect_sync(sorted({p["symbol"] for p in positions0}),
                                       seconds=min(EXIT_WS_WINDOW_S, left), deadline=started + max_sec - 8)
            exit_diag["live_quote_symbols_exit"] = len(ws_e.get("books") or {})
            if ws_e.get("errors"):
                out["errors"].extend(["exit_ws:" + str(x)[:120] for x in ws_e["errors"][:3]])
            exit_diag["exits_filled"] = _process_exits(con, positions0, ws_e.get("books") or {}, now,
                                                       run_id, tick_id, round_iso=round_iso_now, diag=exit_diag)
            con.commit()
            # P0-1: 반환 성공 수 == **커밋 후 원장에 실제 영속된 신규 완전 청산 수** 를 재조회로 대조한다.
            closed_ids = [x for x in (exit_diag.get("exits_closed_event_ids") or []) if x]
            persisted = 0
            if closed_ids:
                persisted = int(con.execute(
                    "select count(*) from ledger where event_id in (%s) and exit_price is not null"
                    % ",".join("?" * len(closed_ids)), closed_ids).fetchone()[0])
            exit_diag["exits_filled_persisted"] = persisted
            exit_diag["exits_filled_count_match"] = 1 if persisted == int(exit_diag["exits_filled"]) else 0
            if persisted != int(exit_diag["exits_filled"]):
                out["errors"].append("exit_count_mismatch:returned=%d:persisted=%d"
                                     % (int(exit_diag["exits_filled"]), persisted))
        except BudgetStop:
            # 청산 평가 도중 하드 마감 — 이번 tick 은 부분 완료로 남기고 기록 단계로 넘어간다.
            # **오류로 세지 않는다**(rc=3 → watchdog runner_failed → AI 복구 = 사용량 낭비).
            exit_diag["error"] = None
            exit_diag["exit_budget_stop"] = 1
            out["budget_stop"] = "exits"
            try:
                con.rollback()
            except Exception:  # noqa: BLE001
                pass
        except Exception as e:  # noqa: BLE001
            # P0-2: 청산 오류를 조용히 삼키지 않는다 — 최상위 errors·diag.errors·ticks.errors·watchdog 로 전파
            exit_diag["error"] = type(e).__name__ + ":" + str(e)[:160]
            con.rollback()
            out["errors"].append("exit_eval:" + exit_diag["error"])
    if exit_diag.get("exit_errors"):
        out["errors"].extend(["exit_eval:" + str(x)[:160] for x in exit_diag["exit_errors"][:3]])
    out["exit_eval"] = exit_diag
    _lap("exits")

    diag = dict(errors=[], blocking_reason=None)
    try:
        if db_read.get("failed"):
            diag["blocking_reason"] = "data_unavailable:db_read_failed"
            diag["errors"] = ["db_read_failed:" + str(db_read.get("error") or "")[:200]]
        elif (((db_read.get("receipts_coverage") or {}).get("bars") or 0) > 0
              and not (db_read.get("receipts_coverage") or {}).get("ok", True)):
            # 봉은 있는데 그 봉의 영수증이 없을 때만 '영수증 결손'이다.
            # 봉 자체가 없으면 아래 data_stale 로 떨어져 사유가 뒤섞이지 않는다.
            diag["blocking_reason"] = "data_incomplete:receipts_missing"
            diag["errors"] = ["receipts_missing:" + str((db_read.get("receipts_coverage") or {}).get("reason"))[:180]]
        elif lb is None or parse_iso(lb) < C - 60:
            diag["blocking_reason"] = "data_stale:decision_bar_not_in_collector_db"
        elif lb_age is not None and lb_age > STALE_ALERT_MIN:
            diag["blocking_reason"] = "data_stale:collector_gap_%.1fmin" % lb_age
        elif prov_start_ts and dec < prov_start_ts - ROUND_S:
            diag["blocking_reason"] = "before_prospective_start"
        else:
            diag = evaluate_round(con, C, dec, now, run_id, tick_id, prov_start_ts, max_sec, started,
                                  want_ws=want_ws)
    except BudgetStop:
        # 회차 예산 소진은 **정상적인 부분 완료**다. blocking_reason 과 budget.state 에만 남기고
        # errors/rc 로 승격하지 않는다(종전엔 셸 timeout·rc=124 → 경보 2회마다 AI 복구 호출이었다).
        diag["blocking_reason"] = diag.get("blocking_reason") or "budget_stop:round_deadline"
        out["budget_stop"] = "evaluate"
        try:
            con.rollback()
        except Exception:  # noqa: BLE001
            pass
    except Exception as e:  # noqa: BLE001
        import traceback
        diag["errors"] = [type(e).__name__ + ":" + str(e)[:200]] + diag.get("errors", [])
        diag["blocking_reason"] = "exception:" + type(e).__name__
        out["errors"].append(traceback.format_exc()[-1500:])
    finally:
        _close_view()          # P68: 회차 평가용 읽기 스냅숏 해제
        _disarm_budget()       # 이 뒤는 기록·출력만 남긴다(별도 마지막 알람으로 보호)
    # 이제부터는 기록·저장만 — 셸 timeout 전에 stdout 을 반드시 내도록 마지막 알람을 건다.
    _FINAL["out"] = out
    _arm_final((started + float(max_sec) + 8.0) - time.time())
    _lap("evaluate")

    # 진단 카운터 기본값 보장(차단된 tick 도 같은 모양으로 보고되게)
    for _k in ("universe", "bars_at_round", "rows_built", "rule_candidates", "gate_pass_frozen",
               "causality_checked", "causality_violations", "budget_blocked", "cooldown_blocked",
               "duplicate_blocked", "entry_window_expired", "live_quote_symbols", "signals_emitted",
               "entries_filled", "ws_messages", "ws_orderbooks", "ws_candles", "missing_bar_universe",
               "incomplete_bar_universe", "missing_bar_blocked", "incomplete_bar_blocked",
               "stale_quote_blocked", "insufficient_depth_blocked", "partial_fill_entries"):
        diag.setdefault(_k, 0)
    # P0-2: 청산 평가 오류는 이번 tick 의 실행 오류로 합산한다(오류 tick 은 watchdog 연속오류에 잡힌다)
    if exit_diag.get("error"):
        diag.setdefault("errors", []).insert(0, "exit_eval:" + str(exit_diag["error"])[:200])
    for _x in (exit_diag.get("exit_errors") or [])[:3]:
        diag.setdefault("errors", []).append("exit_eval:" + str(_x)[:200])

    # 진단 원장(append-only) 1행 — 컬럼명 기반 삽입(개수 오류 방지)
    elapsed = (time.time() - started) * 1000.0
    o429 = ops_429_total()
    prev = con.execute("select run_at, ops_429_total from ticks order by run_at desc limit 1").fetchone()
    delta429 = (o429 - prev[1]) if (o429 is not None and prev and prev[1] is not None) else None
    gap_min = r4((now - parse_iso(prev[0])) / 60.0, 2) if prev and prev[0] else None
    tick_row = dict(tick_id=tick_id, run_at=iso(now), mode=mode, db_path=str(db_path), round_at=iso(C),
                    decision_at=iso(dec), decision_age_s=r4(age, 1), universe=diag.get("universe", 0),
                    bars_at_round=diag.get("bars_at_round", 0), rows_built=diag.get("rows_built", 0),
                    rule_candidates=diag.get("rule_candidates", 0),
                    gate_pass_frozen=diag.get("gate_pass_frozen", 0),
                    causality_checked=diag.get("causality_checked", 0),
                    causality_violations=diag.get("causality_violations", 0),
                    budget_blocked=diag.get("budget_blocked", 0), cooldown_blocked=diag.get("cooldown_blocked", 0),
                    duplicate_blocked=diag.get("duplicate_blocked", 0),
                    entry_window_expired=diag.get("entry_window_expired", 0),
                    live_quote_symbols=diag.get("live_quote_symbols", 0),
                    signals_emitted=diag.get("signals_emitted", 0), entries_filled=diag.get("entries_filled", 0),
                    exits_checked=exit_diag.get("exits_checked", 0), exits_filled=exit_diag.get("exits_filled", 0),
                    ws_messages=diag.get("ws_messages", 0), ws_orderbooks=diag.get("ws_orderbooks", 0),
                    ws_candles=diag.get("ws_candles", 0), rest_calls=0, ops_429_total=o429,
                    ops_429_delta=delta429, latest_bar_age_min=r4(lb_age, 2),
                    errors=json.dumps(diag.get("errors") or [], ensure_ascii=False),
                    blocking_reason=diag.get("blocking_reason"), elapsed_ms=r4(elapsed, 0), data_provenance=PROV,
                    open_positions=exit_diag.get("open_positions", 0), exit_eval_at=exit_diag.get("exit_eval_at"),
                    exit_eval_independent=exit_diag.get("exit_eval_independent", 0),
                    exit_no_quote=exit_diag.get("exit_no_quote", 0),
                    exit_stale_quote=exit_diag.get("exit_stale_quote", 0),
                    exit_insufficient_depth=exit_diag.get("exit_insufficient_depth", 0),
                    missing_bar_universe=diag.get("missing_bar_universe", 0),
                    incomplete_bar_universe=diag.get("incomplete_bar_universe", 0),
                    missing_bar_blocked=diag.get("missing_bar_blocked", 0),
                    incomplete_bar_blocked=diag.get("incomplete_bar_blocked", 0),
                    stale_quote_blocked=diag.get("stale_quote_blocked", 0),
                    insufficient_depth_blocked=diag.get("insufficient_depth_blocked", 0),
                    partial_fill_entries=diag.get("partial_fill_entries", 0), tick_gap_min=gap_min,
                    run_source=run_source, exit_error=exit_diag.get("error"),
                    partial_exits=exit_diag.get("partial_exits", 0),
                    exits_filled_persisted=exit_diag.get("exits_filled_persisted"),
                    exit_count_match=exit_diag.get("exits_filled_count_match"),
                    remaining_positions=max(0, exit_diag.get("open_positions", 0) - exit_diag.get("exits_filled", 0)),
                    accounting_version=QTY_ACCOUNTING_VERSION)
    # P0-2: 신규 tick_id 판정은 삽입 **전에** 한다(같은 tick_id가 이미 있으면 이번 실행은 새 tick이 아니다).
    pre_exists = con.execute("select 1 from ticks where tick_id=?", (tick_id,)).fetchone() is not None
    tick_row["tick_persisted"] = 0 if pre_exists else 1
    tick_row["exit_new_tick_verified"] = 0 if pre_exists else 1
    con.execute("insert or ignore into ticks(%s) values(%s)" % (
        ",".join(tick_row), ",".join("?" * len(tick_row))), list(tick_row.values()))
    con.commit()

    # 저장 후 재조회로 실제 기록을 검증한다(직전 tick 이 최근에 있다는 사실은 성공 근거가 될 수 없다)
    saved = con.execute("select run_at from ticks where tick_id=?", (tick_id,)).fetchone()
    tick_persisted = bool(saved) and str(saved[0]) == iso(now) and not pre_exists
    out["tick_persisted"] = tick_persisted
    out["tick_new"] = not pre_exists
    if not tick_persisted:
        out["errors"].append("tick_not_persisted:" + tick_id + (":duplicate_tick_id" if pre_exists else ""))
        diag.setdefault("errors", []).append("tick_not_persisted:" + tick_id)
    out["errors"] = list(dict.fromkeys(out["errors"]))

    counts = dict(
        rows=con.execute("select count(*) from ledger where data_provenance=?", (PROV,)).fetchone()[0],
        priced=con.execute("select count(*) from ledger where data_provenance=? and entry_price is not null",
                           (PROV,)).fetchone()[0],
        exited=con.execute("select count(*) from ledger where data_provenance=? and exit_price is not null",
                           (PROV,)).fetchone()[0],
        rejections=con.execute("select count(*) from rejections").fetchone()[0],
        causality=con.execute("select count(*) from rejections where stage='causality'").fetchone()[0],
        ticks=con.execute("select count(*) from ticks").fetchone()[0])
    con.close()

    out.update(diag)
    out["counts"] = counts
    out["elapsed_ms"] = r4(elapsed, 0)
    # 2순위(#17871): 회차 예산 기록 — DB 열기·조회·스냅숏·재시도를 포함한 전체 35초 예산 대비
    #   실제 소요와 '부분 완료·재개 대기' 여부를 남긴다. 다음 회차는 마지막 처리 확정 지점(회차)부터 잇는다.
    _el = elapsed / 1000.0
    out["budget"] = dict(max_sec=float(max_sec), elapsed_s=r4(_el, 2), reserve_s=ROUND_RESERVE_S,
                         partial=bool(_el >= float(max_sec) - 2.0),
                         state=("partial_deferred" if _el >= float(max_sec) - 2.0 else "complete"),
                         note=("시간 예산 소진 — 남은 처리는 다음 회차에서 재개"
                               if _el >= float(max_sec) - 2.0 else None))
    out["prospective_start_at"] = prov_start
    out["frozen_code_matches"] = frozen()["code_matches"]
    out["pipeline_diagnostics"] = pipeline_diagnostics(out, diag, exit_diag, tick_id, iso(now))

    if state_dir:
        sd = Path(state_dir)
        sd.mkdir(parents=True, exist_ok=True)
        save(sd / "last_tick.json", out)
        try:
            _rb = dict(at=iso(now), tick_id=tick_id, **(out.get("budget") or {}))
            _tmp = sd / "round_budget.json.tmp"
            _tmp.write_text(json.dumps(_rb, ensure_ascii=False, indent=1), encoding="utf-8")
            os.replace(_tmp, sd / "round_budget.json")
        except Exception:
            pass
        append_jsonl(sd / "pipeline_diagnostics.jsonl", out["pipeline_diagnostics"])
        line = json.dumps(dict(run_at=out["run_at"], tick_id=tick_id, mode=mode, run_source=run_source,
                               tick_persisted=out.get("tick_persisted"), outcome=(
            "ok" if not out["errors"] else "error"), round_at=out["round_at"], decision_at=out["decision_at"],
            blockers=out["blocking_reason"], candidates=out.get("rule_candidates"),
            causality_violations=out.get("causality_violations"), signals=out.get("signals_emitted"),
            filled=out.get("entries_filled"), exits=out.get("exits_filled"),
            partial_exits=(out.get("exit_eval") or {}).get("partial_exits", 0),
            ws_msgs=out.get("ws_messages"), rest_calls=0, elapsed_ms=out["elapsed_ms"],
            errors=out["errors"][:1], budget=out.get("budget")), ensure_ascii=False) + "\n"
        with open(sd / "ticks.jsonl", "a", encoding="utf-8") as f:
            f.write(line)
        try:
            lines = open(sd / "ticks.jsonl", encoding="utf-8").read().splitlines()
            if len(lines) > 600:
                tmp = sd / "ticks.jsonl.tmp"
                with open(tmp, "w", encoding="utf-8") as f:
                    f.write("\n".join(lines[-400:]) + "\n")
                os.replace(tmp, sd / "ticks.jsonl")
        except Exception:  # noqa: BLE001
            pass
    return out


# ── 미러(연구측 읽기전용 사본) ───────────────────────────────────────────────
def snapshot(src=LIVE_DB, dst=MIRROR_DB):
    src, dst = Path(src).resolve(), Path(dst).resolve()
    if not src.exists():
        return dict(ok=False, reason="live_db_missing", src=str(src))
    dst.parent.mkdir(parents=True, exist_ok=True)
    prev = load(MIRROR_MANIFEST) or {}
    s = sqlite3.connect("file:%s?mode=ro" % src, uri=True)
    d = sqlite3.connect(dst)
    s.backup(d)
    d.close()
    s.close()
    con = sqlite3.connect("file:%s?mode=ro" % dst, uri=True)
    cnt = {t: con.execute("select count(*) from %s" % t).fetchone()[0]
           for t in ("ledger", "rejections", "ticks", "events", "rounds")}
    ids = [r[0] for r in con.execute("select event_id from ledger order by ledger_id")]
    con.close()
    prev_ids = set(prev.get("event_ids") or [])
    lost = sorted(prev_ids - set(ids))
    out = dict(ok=not lost, at=now_iso(), src=str(src), dst=str(dst), src_sha256=sha256_file(src),
               dst_sha256=sha256_file(dst), counts=cnt, event_ids=ids, lost_ids=lost,
               note="실측 원장(액션 state/)의 append-only 사본. 사본에서 행이 줄면 ok=false.")
    save(MIRROR_MANIFEST, out)
    return out


# ── P4 공유 패키지 ─────────────────────────────────────────────────────────
PKG_MEMBERS = [
    "research/p54_track_b_precursor_chasing.py",
    "research/p55_independent_diag.py",
    "research/p55_prospective_shadow_runner.py",
    "research/verify_p55_prospective_shadow.py",
    "research/verify_p55_independent_diag.py",
    "research/p55_ws_feature_bridge.py",
    "research/p55_ws_feature_bridge_v2.py",
    "research/p55_ledger_audit.py",
    "research/p55_shadow_watchdog.py",
    "research/.p54_shadow/frozen_prototypes.json",
    "research/.p55_diag/p0_shadow_diagnosis.json",
    "research/.p55_diag/p1_source_inventory.json",
    "research/.p55_diag/p2_ledger_build.json",
    "research/.p55_diag/p3_diagnostics_last.json",
    "research/.p55_diag/p55_prospective_regression.json",
    "research/.p55_diag/p55_ws_feature_bridge_20261122.json",
    "research/.p55_diag/p55_ws_feature_bridge_v2_20261122.json",
    "research/.p55_diag/p55_ledger_audit_20261122.json",
    "research/.p55_diag/independent_ledger.db",
    "research/.p55_diag/pipeline_diagnostics.db",
    "research/.p55_diag/pipeline_diagnostics.jsonl",
    "research/.p55_prospective/prospective_shadow.db",
    "research/.p55_prospective/mirror_manifest.json",
    "scheduled-actions/🔬-p1-p2-독립-shadow-전진/action.md",
    "scheduled-actions/🔬-p1-p2-독립-shadow-전진/check.sh",
]
PKG_README = """# P1·P2 독립 Shadow 검증 패키지 (2026-11-22 · 제55차 코드감사 후속판: 수량청산·오류전파·WS300비교)

독립 실행에 필요한 **핵심 알고리즘 소스와 실측 산출물**을 담았다. ZIP 안의 모든 파일은 원본과
**바이트 단위로 동일**하다(압축 내 변형 사본 없음).

## 이번 판의 변경(제55차 코드감사 P0·P1)
- `_process_exits()` 를 **보유 코인 수량(remaining_qty)** 기반으로 교체. 진입 `entry_filled_qty` 저장,
  부분 청산은 `exit_fills`(append-only)에 누적하고 포지션 유지, 대표 손익은 `accounting_version="qty_v2"`.
- 청산 오류(`exit_diag["error"]`)를 최상위 errors·`ticks.errors`·watchdog 으로 전파.
- 이번 실행의 신규 `tick_id` 가 state·DB 에 실제 저장됐는지 검증(과거 tick 최근성으로 통과 금지).
- `check.sh`: watchdog 비정상 종료를 `exit 1` 로 삼키지 않고 `exit 2` 로 전파, `run_source`(scheduled/manual_check) 기록.
- `p55_ledger_audit.py`: 예약/수동 실행 분리 집계, 중복 회차 원인, 실측 vs 미러 DB 대조(스냅샷 전/후).
- `p55_ws_feature_bridge_v2.py`: 활성 300종목 WS 마감봉 → 같은 회차·같은 특징·같은 신호 비교 +
  특징별 사용 봉 전수 가용성 증명(수신시각 기준) + 미수신 봉 제거 재계산 검증. 별도 원장(ws_300_v2).

## 구성
- `research/p54_track_b_precursor_chasing.py` — 54차 동결 원형의 특징·규칙·게이트·청산 코드(동결 code_sha256 대상)
- `research/p55_prospective_shadow_runner.py` — 5분 tick 실행기(수량 회계·인과성·봉품질·잔량·독립청산·오류전파)
- `research/p55_ws_feature_bridge.py` / `p55_ws_feature_bridge_v2.py` — WS 1분봉 → 54차 특징 연결 실측기(v1 24종목, v2 300종목)
- `research/p55_ledger_audit.py` — 예약/수동 실행·중복·미러 대조 감사
- `research/p55_shadow_watchdog.py` — 무과금 오류·실행누락·tick 미저장 감시(check.sh exit 2 조건)
- `research/p55_independent_diag.py` / `research/verify_p55_independent_diag.py` — 독립검증 진단·회귀
- `research/verify_p55_prospective_shadow.py` — 회귀검증(A~U 묶음)
- `frozen_prototypes.json` — 동결 파라미터·해시(평가시작 2026-11-22T08:25:00 KST)
- 원장: `independent_ledger.db`(진단 33필드), `prospective_shadow.db`(실측 전진 원장의 사본)
- `p55_ws_feature_bridge_v2_20261122.json` — 300종목 WS 특징·신호 일치, 봉 가용시각 전수 판정
- `p55_ledger_audit_20261122.json` — 실행 출처 분리(예약/수동), 중복 회차 원인, 미러 갱신 시차

## 해시 규칙
보고서 본문은 ZIP 자기참조를 피하려고 **압축 안에 넣지 않는다**. 압축 내부 `MANIFEST.json` 은
파일별 SHA-256 만 담고, ZIP 자체 SHA-256 은 **외부** `research/.p55_diag/package_manifest_20261122.json`
과 외부 보고서·요약에 기록한다. 압축 안의 모든 멤버 해시는 외부 원본 파일과 같다.

## 재현
```
python3 research/p55_prospective_shadow_runner.py --regression     # 수량회계·인과성·append-only·잔량 회귀
python3 research/verify_p55_prospective_shadow.py                  # 회귀검증(오류주입·watchdog 포함)
python3 research/p55_shadow_watchdog.py --state-dir <state> --expect-tick-id <tk-id> --db <state/prospective_shadow.db>
python3 research/p55_ledger_audit.py --no-snapshot                 # 실행출처·중복·미러 감사
python3 research/p55_ws_feature_bridge_v2.py --seconds 150 --top 300 --analyze-only
```

## 경계
운영 수집기·모델·예산·실거래 코드·운영 원장은 포함하지 않는다(수집기 DB는 읽기 전용 접근만).
개인정보·계정·토큰·사용자 식별자 0건(자동 스캔). 자동 주문 없음.
"""


def build_package(zip_path=DIAG / "p55_independent_verification_package_20261122.zip",
                  manifest_path=DIAG / "package_manifest_20261122.json"):
    """공유 패키지 재빌드(신뢰성 수정판).

    · 압축 안의 모든 파일은 원본과 바이트 단위로 동일하다(이전 판의 변형 사본을 없앴다).
    · 압축 자체의 SHA-256 은 자기참조라 내부에 넣을 수 없다 → 외부 package_manifest·보고서·요약에 기록.
    · 이전 회차 요약(gpt_p55_prospective_fix_20261122.json)의 runner/verify 해시는 마지막 수정 전 값이다.
      삭제하지 않고 MANIFEST.superseded 에 '왜 다른지'를 함께 기록한다.
    """
    import zipfile
    zip_path, manifest_path = Path(zip_path), Path(manifest_path)
    blobs = {}
    for rel in PKG_MEMBERS:
        p = WS_DIR / rel
        if not p.exists():
            return dict(ok=False, reason="missing:" + rel)
        blobs[rel] = p.read_bytes()
    blobs["README.md"] = PKG_README.encode("utf-8")
    members = {rel: dict(sha256=hashlib.sha256(b).hexdigest(), bytes=len(b)) for rel, b in blobs.items()}
    prev_sum = "research/evaluation_summaries/gpt_p55_prospective_fix_20261122.json"
    superseded = {}
    if (WS_DIR / prev_sum).exists():
        try:
            old = json.loads((WS_DIR / prev_sum).read_text(encoding="utf-8"))
            superseded[prev_sum] = dict(
                status="superseded",
                recorded_runner_sha256=(old.get("runner") or {}).get("sha256"),
                actual_runner_sha256=members["research/p55_prospective_shadow_runner.py"]["sha256"],
                recorded_verify_sha256=(old.get("runner") or {}).get("verify_sha256"),
                actual_verify_sha256=members["research/verify_p55_prospective_shadow.py"]["sha256"],
                reason=("이전 요약은 해시를 채집한 뒤(기록 시각 18:58:52+09:00 = 실제 09:58:52 KST) runner·verify 를 "
                        "10:00~10:01 에 추가 수정하고 10:03 에 패키지만 다시 만들어, 요약의 해시가 ZIP 내부 사본과 "
                        "달라졌다. 이번 판은 최종 파일에서 해시를 계산해 파일·ZIP내부·MANIFEST·보고서·요약을 일치시켰다."),
                fixed_in="gpt_p55_shadow_reliability_fix_20261122")
        except Exception:  # noqa: BLE001
            pass
    man = dict(package="p55-independent-verification/3.0.0", built_at=now_iso(),
               frozen_code_sha256=frozen()["code_sha256"], members=members, n_members=len(members),
               core_sources=[m for m in PKG_MEMBERS if m.endswith(".py")],
               members_byte_identical_to_source=True, superseded=superseded,
               note=("zip 자체 해시는 자기참조가 되므로 내부에 넣지 않는다(외부 package_manifest·보고서·요약에 기록). "
                     "압축 내 모든 파일은 외부 원본과 바이트 단위로 동일하다."))
    tmp = zip_path.with_suffix(".zip.tmp")
    with zipfile.ZipFile(tmp, "w", zipfile.ZIP_DEFLATED) as z:
        for rel, b in blobs.items():
            z.writestr(rel, b)
        z.writestr("MANIFEST.json", json.dumps(man, ensure_ascii=False, indent=1))
    os.replace(tmp, zip_path)
    out = dict(ok=True, path=str(zip_path), sha256=sha256_file(zip_path), bytes=zip_path.stat().st_size,
               members=members, n_members=len(members), built_at=man["built_at"], superseded=list(superseded))
    save(manifest_path, dict(path=str(zip_path), sha256=out["sha256"], bytes=out["bytes"],
                             members=members, n_members=len(members), built_at=man["built_at"],
                             superseded=superseded, note=man["note"]))
    return out


def regression():
    """인과성·event_id·append-only·양쪽 호가·물리 분리 회귀. 결과: research/.p55_diag/p55_prospective_regression.json"""
    m = p54()
    prm = prec_params()
    TEST_DIR.mkdir(parents=True, exist_ok=True)
    if TEST_DB.exists():
        TEST_DB.unlink()
    con = open_db(TEST_DB, "test")
    tests = []

    def rec(name, ok, **kw):
        tests.append(dict(test=name, pass_=bool(ok), **kw))

    fz = frozen()
    C = 1795305900                        # 2026-11-22 09:05:00 KST — POD/PUFFER 후착 사례의 회차
    dec = C + DECISION_LAG_S
    bar_ts = C - 60
    cases = [("KRW-POD", 592), ("KRW-PUFFER", 586)]

    # 1) POD/PUFFER 후착 → 인과성 차단
    cache = bulk_bars([c[0] for c in cases], C - BAR_LOOKBACK_S)
    orig = m._db_bars
    m._db_bars = patched_db_bars(cache)
    try:
        rows = m.fresh_rows([c[0] for c in cases], np.array([C], dtype=np.int64),
                            _dt.datetime.fromtimestamp(C - BAR_LOOKBACK_S, KST).strftime("%Y-%m-%dT%H:%M:%S"))
        sc = m.score_fresh(rows, prm) if rows else None
    finally:
        m._db_bars = orig
    receipts = receipts_map(C - 24 * 3600)
    for mk, exp_lag in cases:
        k = next((i for i, r in enumerate(rows) if r["market"] == mk), None)
        if k is None:
            rec("late_arrival_%s" % mk, False, error="row_missing")
            continue
        caus = causality(mk, C, receipts, dec)
        rs = float(sc["rule"][k])
        rec("late_arrival_%s" % mk, (not caus["ok"]) and abs(caus["bar_lag_s"] - exp_lag) <= 2 and rs >= 1.0,
            symbol=mk, expected_lag_s=exp_lag, measured_lag_s=caus["bar_lag_s"],
            first_received_at=caus["first_received_at"], decision_at=iso(dec),
            gate_frozen=bool(sc["gate"][k]), rule_score=r4(rs),
            would_have_emitted_without_check=bool(rs >= 1.0),
            note="후착 봉으로 판단시각 신호를 만들면 선행정보 사용 — 인과성 게이트가 차단해야 한다")

    # 2) event_id 결정론·run 무관
    eid1 = event_id_for("UP", "KRW-POD", "P1_rule_struct", iso(dec), iso(C))
    eid2 = event_id_for("UP", "KRW-POD", "P1_rule_struct", iso(dec), iso(C))
    eid3 = event_id_for("UP", "KRW-POD", "P1_rule_struct", iso(dec), iso(C + 300))
    rec("event_id_deterministic", eid1 == eid2 and eid1 != eid3 and len(eid1) == 24,
        event_id=eid1, stable=eid1 == eid2, distinct_on_round=eid1 != eid3)

    # 3) append-only 삽입·중복 방지
    base = dict(market="UP", symbol="KRW-POD", strategy_id="P1_rule_struct",
                signal_id="prospective:P1_rule_struct:KRW-POD:%s" % iso(C), decision_at=iso(dec),
                first_received_at=iso(bar_ts + 592), feature_available_at=iso(bar_ts + 592),
                feature_cutoff=iso(C), model_version="test", model_sha256="0" * 64,
                prediction_target="tp+5.0%/sl-3.0%/hold60min", prediction_horizon="PT60M",
                fill_status="unfilled_no_ws_quote", exit_reason="no_entry_fill", maturity_status="unfilled",
                data_provenance=PROV, event_id=eid1, round_at=iso(C), decision_lag_s=98.1,
                decision_mode="frozen_fast_lag", created_at=now_iso(), run_id="run-test-1", tick_id="tk-test")
    ins1 = insert_signal(con, dict(base), "run-test-1", "tk-test", dec - ROUND_S)
    ins2 = insert_signal(con, dict(base), "run-test-2", "tk-test", dec - ROUND_S)
    con.commit()
    n = con.execute("select count(*) from ledger where event_id=?", (eid1,)).fetchone()[0]
    rec("append_only_insert_or_ignore", ins1 and not ins2 and n == 1, first_insert=ins1, second_insert=ins2, rows=n)

    # 4) 삭제·핵심필드 변경 차단
    def blocked(sql, args=()):
        try:
            con.execute(sql, args)
            con.rollback()
            return False
        except sqlite3.IntegrityError:
            con.rollback()
            return True
    rec("append_only_delete_blocked", blocked("delete from ledger where event_id=?", (eid1,)))
    rec("append_only_decision_immutable", blocked("update ledger set decision_at='2000-01-01T00:00:00+09:00' "
                                                  "where event_id=?", (eid1,)))
    insert_rejection(con, "run-test-1", "tk-test", "KRW-POD", iso(C), "P1_rule_struct", "causality",
                     "causality_violation:first_received_or_feature_after_decision", 1.0097, iso(dec),
                     dict(first_received_at=iso(bar_ts + 750), feature_available_at=iso(bar_ts + 750),
                          bar_lag_s=592.0), dict(unit_test=True), now_iso())
    con.commit()
    rec("append_only_no_rejection_delete", blocked("delete from rejections where symbol='KRW-POD'"))
    rec("append_only_rejection_immutable", blocked("update rejections set reason='tampered' where symbol='KRW-POD'"))

    # 5) event_onset_at: 삽입 시 null, 평가봉 시각 금지
    onset = con.execute("select event_onset_at from ledger where event_id=?", (eid1,)).fetchone()[0]
    rec("event_onset_null_at_insert", onset is None, event_onset_at=onset)
    bad = blocked("update ledger set event_onset_at=? where event_id=?", (iso(C), eid1))
    rec("event_onset_equals_cutoff_blocked", bad, attempted="%s (feature_cutoff 와 동일)" % iso(C))

    # 6) 양쪽 호가 없으면 실현손익 null / 봉가격 대체 금지
    b2 = dict(base)
    b2["event_id"] = event_id_for("UP", "KRW-ENTRYONLY", "P1_rule_struct", iso(dec), iso(C))
    b2["symbol"] = "KRW-ENTRYONLY"
    b2.update(entry_price=100.0, entry_price_source="ws_orderbook:ask_vwap_1m",
              entry_quote_received_at=iso(dec + 20), entry_decision_at=iso(dec),
              fill_status="filled_ws_ask_vwap", maturity_status="immature", exit_reason="pending_maturity")
    insert_signal(con, dict(b2), "run-test-1", "tk-test", dec - ROUND_S)
    con.commit()
    rec("realized_requires_both_prices",
        blocked("update ledger set realized_return=1.0 where event_id=?", (b2["event_id"],)))
    rec("net_requires_realized", blocked("update ledger set net_return=1.0 where event_id=?", (b2["event_id"],)))
    b3 = dict(base)
    b3["event_id"] = event_id_for("UP", "KRW-BARPRICE", "P1_rule_struct", iso(dec), iso(C))
    b3["symbol"] = "KRW-BARPRICE"
    b3.update(entry_price=100.0, entry_price_source="bar_close")
    try:
        insert_signal(con, dict(b3), "run-test-1", "tk-test", dec - ROUND_S)
        con.rollback()
        bar_price_blocked = False
    except sqlite3.IntegrityError:
        con.rollback()
        bar_price_blocked = True
    rec("bar_price_source_forbidden", bar_price_blocked)

    # 7) 물리 분리
    rec("physical_separation", (DIAG in Path(TEST_DB).parents) and (DIAG not in Path(LIVE_DB).parents),
        test_db=str(TEST_DB), live_db=str(LIVE_DB),
        live_db_under_diag=DIAG in Path(LIVE_DB).parents)

    # 8) 과거 replay 승격 금지 (prospective_start 이전 회차는 삽입 거부)
    old = dict(base)
    old["event_id"] = event_id_for("UP", "KRW-OLD", "P1_rule_struct", iso(C - 3600), iso(C))
    old["symbol"] = "KRW-OLD"
    old["decision_at"] = iso(C - 3600)
    try:
        insert_signal(con, old, "run-test-3", "tk-test", dec - ROUND_S)
        promoted = True
    except ValueError:
        promoted = False
    rec("no_replay_promotion", not promoted, note="prospective_start 300초 이전 회차는 신호로 승격되지 않는다")

    # 9) 신뢰성 5항: 100만원 잔량 부족 시 가상 전량체결 금지(진입 판정·청산 보류)
    def bk(fill, age=1.0):
        t = time.time()
        return dict(ask_vwap=100.0, ask_fill_krw=fill, ask_fill_ratio=fill / ORDER_KRW,
                    ask_fillable_1m=fill >= ORDER_KRW, observed_at=int(t - age), received_at=t,
                    best_ask=100.0, best_bid=99.9, levels=30, spread_pct=0.1, depth_ask_krw=3e7)
    d_full = entry_fill_decision(bk(1_000_000), time.time() - 30)
    d_part = entry_fill_decision(bk(400_000), time.time() - 30)
    d_none = entry_fill_decision(bk(40_000), time.time() - 30)
    d_stale = entry_fill_decision(bk(1_000_000, age=30), time.time() - 30)
    rec("depth_full_fill", d_full["status"] == "filled_ws_ask_vwap" and d_full["filled_krw"] == ORDER_KRW, detail=d_full)
    rec("depth_partial_fill_amount", d_part["status"] == "partial_fill_insufficient_depth"
        and abs(d_part["filled_krw"] - 400_000) < 1 and abs(d_part["fill_ratio"] - 0.4) < 1e-6, detail=d_part)
    rec("depth_unfilled_below_floor", d_none["status"] == "unfilled_insufficient_depth"
        and d_none.get("price") is None, detail=d_none)
    rec("stale_quote_blocks_entry", d_stale["status"] == "unfilled_stale_quote"
        and d_stale["quote_age_s"] > QUOTE_MAX_AGE_S, detail=d_stale)

    # 10) 신뢰성 4항: 누락 봉·불완전 봉 사유 분리
    bar = C - 60
    good = {("KRW-Z", bar): bar + 200, ("KRW-Z", bar - 60): bar - 60 + 200,
            ("KRW-Z", bar - 120): bar - 120 + 200, ("KRW-Z", bar - 180): bar - 180 + 200,
            ("KRW-Z", bar - 240): bar - 240 + 200}
    q1 = bar_quality("KRW-Z", C, good)
    q2 = bar_quality("KRW-Z", C, {k: v for k, v in good.items() if k[1] != bar - 60})
    early_good = dict(good)
    early_good[("KRW-Z", bar)] = bar + 20
    q3 = bar_quality("KRW-Z", C, early_good)
    rec("bar_quality_clean", q1["reason"] is None, detail=q1)
    rec("bar_quality_missing_bar", q2["reason"] == "missing_bar" and q2["missing_bars"] == 1, detail=q2)
    rec("bar_quality_incomplete_bar", q3["reason"] == "incomplete_bar" and q3["early_by_s"] is not None, detail=q3)

    # 11) 청산 잔량 부족 → 가상 청산 금지(포지션 유지·실현손익 null)
    eid_ex = event_id_for("UP", "KRW-SHALLOW", "P1_rule_struct", iso(dec), iso(C))
    shallow = dict(base)
    shallow.update(event_id=eid_ex, symbol="KRW-SHALLOW", entry_price=100.0,
                   entry_price_source="ws_orderbook:ask_vwap_1m", entry_quote_received_at=iso(dec - 3600),
                   entry_filled_krw=ORDER_KRW, entry_fill_ratio=1.0, entry_decision_at=iso(dec),
                   fill_status="filled_ws_ask_vwap", maturity_status="immature", exit_reason="pending_maturity")
    insert_signal(con, shallow, "run-test-9", "tk-test", dec - ROUND_S)
    con.commit()
    now9 = dec + 3700
    thin = dict(best_bid=105.0, best_ask=105.1, bid_vwap=105.0, ask_vwap=105.1, bid_fill_krw=300_000.0,
                ask_fill_krw=ORDER_KRW, bid_fillable_1m=False, ask_fillable_1m=True, spread_pct=0.1,
                levels=30, bids=[(105.0, 300_000.0 / 105.0)], observed_at=int(now9 - 1), received_at=now9,
                source="upbit_public_ws_orderbook30")
    diag9 = {}
    n9 = _process_exits(con, _open_positions(con), {"KRW-SHALLOW": thin}, now9, "run-test-9", "tk-test", diag=diag9)
    con.commit()
    row9 = con.execute("select exit_price, realized_return, net_return, maturity_status from ledger"
                       " where event_id=?", (eid_ex,)).fetchone()
    rec("exit_depth_shortfall_no_fake_fill", n9 == 0 and row9[0] is None and row9[1] is None and row9[2] is None,
        detail=dict(n=n9, row=row9, diag=diag9))
    thick = dict(thin, bids=[(105.0, 20_000.0)], bid_fill_krw=2_000_000.0, bid_fillable_1m=True)
    n9b = _process_exits(con, _open_positions(con), {"KRW-SHALLOW": thick}, now9 + 5, "run-test-9", "tk-test")
    con.commit()
    row9b = con.execute("select exit_price, realized_return, exit_fill_status, exit_filled_krw"
                        " from ledger where event_id=?", (eid_ex,)).fetchone()
    rec("exit_fills_when_depth_sufficient", n9b == 1 and row9b[2] in ("filled_full", "filled_full_after_partial")
        and abs((row9b[3] or 0) - 1_050_000.0) < 1.0, detail=dict(n=n9b, row=row9b,
        note="qty_v2: 1,000,000원 매수(100원·10,000코인) 잔량을 105원에 전량 매도 → 매도가액 1,050,000원"))
    part9 = con.execute("select exit_qty, exit_krw, qty_after, fill_kind from exit_fills where event_id=?"
                        " order by fill_id", (eid_ex,)).fetchall()
    rec("exit_partial_then_full_ledger_rows", len(part9) == 2 and part9[0][3] == "partial"
        and part9[1][3] == "full" and abs(part9[0][2] - 7_142.857142857143) < 1e-6,
        detail=dict(rows=part9))

    # 12) P0-1 독립 회귀: 매수 100원 → 매도 110원 (수량 보존·전량 청산)
    C12 = C + 3600
    dec12 = C12 + DECISION_LAG_S

    def add_pos(sym, entry=100.0, krw=ORDER_KRW, qty=None, age_s=3700):
        eid = event_id_for("UP", sym, "P1_rule_struct", iso(dec12), iso(C12))
        rec_ = dict(base)
        rec_.update(event_id=eid, symbol=sym, decision_at=iso(dec12), feature_cutoff=iso(C12),
                    entry_decision_at=iso(dec12), entry_price=entry, entry_price_source="ws_orderbook:ask_vwap_1m",
                    entry_quote_received_at=iso(now9 - age_s), entry_filled_krw=krw,
                    entry_fill_ratio=krw / ORDER_KRW, entry_filled_qty=(qty if qty is not None else krw / entry),
                    fill_status="filled_ws_ask_vwap", maturity_status="immature", exit_reason="pending_maturity",
                    accounting_version=QTY_ACCOUNTING_VERSION)
        insert_signal(con, rec_, "run-q", "tk-q", dec12 - ROUND_S)
        con.commit()
        return eid

    def qbook(prices, age=1.0, at=None):
        """prices: [(가격, 코인수량)] — 잔량은 수량 단위로 준다."""
        at = float(at if at is not None else now9)
        krw = sum(p * s for p, s in prices)
        top = prices[0][0]
        return dict(best_bid=top, best_ask=top * 1.001, bid_vwap=top, ask_vwap=top * 1.001, bid_fill_krw=krw,
                    ask_fill_krw=krw, bid_fillable_1m=krw >= ORDER_KRW, ask_fillable_1m=krw >= ORDER_KRW,
                    bid_fill_ratio=min(1.0, krw / ORDER_KRW), ask_fill_ratio=min(1.0, krw / ORDER_KRW),
                    spread_pct=0.1, levels=len(prices), bids=list(prices), asks=[(top * 1.001, 1e9)],
                    observed_at=int(at - age), received_at=at, source="upbit_public_ws_orderbook30")

    eid_up = add_pos("KRW-QTY110", entry=100.0, krw=1_000_000.0)
    bk_up = qbook([(110.0, 20_000.0)])
    d12 = {}
    n_up = _process_exits(con, [p for p in _open_positions(con) if p["symbol"] == "KRW-QTY110"],
                          {"KRW-QTY110": bk_up}, now9 + 1, "run-q", "tk-q", diag=d12)
    con.commit()
    leg = con.execute("select exit_qty, exit_price, exit_krw, leg_pnl_krw, qty_after, fill_kind,"
                      " realized_return_pct, accounting_version from exit_fills where event_id=?", (eid_up,)).fetchone()
    led = con.execute("select exit_price, realized_return, net_return, exit_filled_qty, remaining_qty,"
                      " cum_realized_pnl_krw, accounting_version, maturity_status, exit_fill_status"
                      " from ledger where event_id=?", (eid_up,)).fetchone()
    rec("qty_v2_buy100_sell110_qty_preserved", n_up == 1 and leg and abs(leg[0] - 10_000.0) < 1e-9
        and abs(leg[1] - 110.0) < 1e-9 and abs(leg[2] - 1_100_000.0) < 1e-6, detail=dict(n=n_up, leg=leg))
    rec("qty_v2_buy100_sell110_pnl_10pct", led and abs(led[1] - 10.0) < 1e-9 and abs(led[2] - 9.9) < 1e-9
        and abs((led[5] or 0) - 100_000.0) < 1e-6 and (led[4] or 0) == 0.0 and led[3] == 10_000.0,
        detail=dict(ledger=led))
    old_style = walk_levels([(110.0, 20_000.0)], 1_000_000.0)
    rec("qty_v2_old_krw_budget_would_undersell", abs(old_style["filled_krw"] - 1_000_000.0) < 1e-6
        and abs((1_000_000.0 / 110.0) - 9_090.90909090909) < 1e-6,
        detail=dict(note="이전 코드(원화예산)는 110원에서 9,090.9코인만 팔아 909코인을 잔량으로 남겼다",
                    krw_budget=1_000_000.0, qty_under_krw_budget=round(1_000_000.0 / 110.0, 6), qty_held=10_000.0))
    rec("qty_v2_accounting_version_recorded", bool(led and led[6] == QTY_ACCOUNTING_VERSION)
        and bool(leg and leg[7] == QTY_ACCOUNTING_VERSION), detail=dict(ledger=led[6] if led else None))

    # 13) P0-1 독립 회귀: 매수 100원 → 매도 95원 (부분 청산 후 잔여 유지 → 다음 tick 전량)
    eid_dn = add_pos("KRW-QTY95", entry=100.0, krw=1_000_000.0)
    d13 = {}
    n_dn = _process_exits(con, [p for p in _open_positions(con) if p["symbol"] == "KRW-QTY95"],
                          {"KRW-QTY95": qbook([(95.0, 3_000.0)])}, now9 + 2, "run-q", "tk-q", diag=d13)
    con.commit()
    led13 = con.execute("select exit_price, realized_return, net_return, partial_exit_krw, remaining_qty,"
                        " remaining_value_krw, cum_realized_pnl_krw, cum_exit_qty, exit_fill_status,"
                        " maturity_status from ledger where event_id=?", (eid_dn,)).fetchone()
    leg13 = con.execute("select exit_qty, exit_price, exit_krw, leg_pnl_krw, qty_after, fill_kind"
                        " from exit_fills where event_id=? order by fill_id", (eid_dn,)).fetchall()
    rec("qty_v2_buy100_sell95_partial_keeps_position", n_dn == 0 and len(leg13) == 1 and leg13[0][5] == "partial"
        and led13[0] is None and led13[1] is None and led13[2] is None and led13[9] == "immature",
        detail=dict(n=n_dn, leg=leg13, ledger=led13, diag=d13))
    rec("qty_v2_partial_amounts_separated", led13 and abs(leg13[0][0] - 3_000.0) < 1e-9
        and abs(leg13[0][2] - 285_000.0) < 1e-6 and abs(leg13[0][3] + 15_000.0) < 1e-6
        and abs((led13[3] or 0) - 285_000.0) < 1e-6 and abs((led13[4] or 0) - 7_000.0) < 1e-9
        and abs((led13[5] or 0) - 665_000.0) < 1e-6 and abs((led13[6] or 0) + 15_000.0) < 1e-6,
        detail=dict(ledger=led13, note="부분 청산액 285,000 / 잔여 7,000코인 평가 665,000 / 누적 실현 -15,000"))
    open13 = [p for p in _open_positions(con) if p["symbol"] == "KRW-QTY95"]
    rec("qty_v2_remaining_qty_carried_to_next_tick", len(open13) == 1
        and abs(open13[0]["remaining_qty"] - 7_000.0) < 1e-9 and abs(open13[0]["sold_qty"] - 3_000.0) < 1e-9,
        detail=dict(positions=open13))
    n_dn2 = _process_exits(con, open13, {"KRW-QTY95": qbook([(96.0, 8_000.0)])}, now9 + 3, "run-q", "tk-q", diag=d13)
    con.commit()
    led13b = con.execute("select exit_price, realized_return, net_return, exit_filled_qty, remaining_qty,"
                         " cum_realized_pnl_krw, exit_fill_status, exit_filled_krw from ledger where event_id=?",
                         (eid_dn,)).fetchone()
    legs13 = con.execute("select count(*), sum(exit_qty), sum(exit_krw) from exit_fills where event_id=?",
                         (eid_dn,)).fetchone()
    rec("qty_v2_partial_then_full_close_consistent", n_dn2 == 1 and led13b[0] is not None
        and abs((led13b[1] or 0) - (-4.3)) < 1e-6 and abs((led13b[5] or 0) + 43_000.0) < 1e-6
        and legs13[0] == 2 and abs(legs13[1] - 10_000.0) < 1e-9 and abs(legs13[2] - 957_000.0) < 1e-6
        and led13b[6] == "filled_full_after_partial" and abs((led13b[7] or 0) - 957_000.0) < 1e-6,
        detail=dict(n=n_dn2, ledger=led13b, fills=legs13,
                    note="3,000코인@95 + 7,000코인@96 = 10,000코인, 누적 실현 -43,000원(-4.3%)"))
    rec("qty_v2_exit_fills_append_only", blocked("delete from exit_fills where event_id=?", (eid_dn,))
        and blocked("update exit_fills set exit_price=1.0 where event_id=?", (eid_dn,)),
        detail=dict(note="청산 체결 원장은 삭제·수정 불가(append-only 트리거)"))
    rec("qty_v2_fill_quantities_sum_to_entry_qty",
        abs((legs13[1] or 0) - (led13b[3] or 0)) < 1e-9, detail=dict(fills_qty=legs13[1], entry_qty=led13b[3]))

    con.commit()
    counts = dict(ledger=con.execute("select count(*) from ledger").fetchone()[0],
                  rejections=con.execute("select count(*) from rejections").fetchone()[0])
    con.close()
    out = dict(at=now_iso(), run_tag=RUN_TAG, db=str(TEST_DB), db_sha256=sha256_file(TEST_DB),
               frozen_code_matches=fz["code_matches"], tests=tests,
               pass_=sum(1 for t in tests if t["pass_"]), fail=sum(1 for t in tests if not t["pass_"]),
               counts=counts, round_at=iso(C), decision_at=iso(dec))
    save(REGRESSION_JSON, out)
    return out


def status(db_path):
    p = Path(db_path).resolve()
    if not p.exists():
        return dict(ok=False, reason="db_missing", db=str(p))
    con = sqlite3.connect("file:%s?mode=ro" % p, uri=True)
    out = dict(ok=True, db=str(p), sha256=sha256_file(p), bytes=p.stat().st_size,
               meta={k: v for k, v in con.execute("select key,value from meta")},
               counts={t: con.execute("select count(*) from %s" % t).fetchone()[0]
                       for t in ("ledger", "rejections", "ticks", "events", "rounds")})
    out["by_strategy"] = {r[0]: r[1] for r in con.execute(
        "select strategy_id, count(*) from ledger group by 1")}
    out["by_fill"] = {r[0]: r[1] for r in con.execute("select fill_status, count(*) from ledger group by 1")}
    out["causality_rejections"] = con.execute("select count(*) from rejections where stage='causality'").fetchone()[0]
    out["open_positions"] = con.execute(
        "select count(*) from ledger where entry_price is not null and exit_price is null").fetchone()[0]
    out["last_ticks"] = [dict(zip([d[0] for d in cur.description], row))
                         for cur in [con.execute("select tick_id,run_at,round_at,rule_candidates,"
                                                 "causality_violations,signals_emitted,entries_filled,"
                                                 "exits_filled,blocking_reason,elapsed_ms,errors "
                                                 "from ticks order by run_at desc limit 5")] for row in cur]
    con.close()
    return out


def report_live(db_path=LIVE_DB):
    """등록 이후 신규 미래 Shadow의 실제 실행 기록을 원장에서 그대로 뽑는다(6항).

    추정·기대치를 쓰지 않는다. 비어 있으면 0 이라고 그대로 보고한다.
    """
    p = Path(db_path).resolve()
    if not p.exists():
        return dict(ok=False, reason="db_missing", db=str(p))
    con = sqlite3.connect("file:%s?mode=ro" % p, uri=True)
    con.execute("PRAGMA query_only=1")
    meta = {k: v for k, v in con.execute("select key,value from meta")}
    ticks = [dict(zip([d[0] for d in cur.description], r)) for cur in [con.execute(
        "select tick_id,run_at,round_at,decision_at,decision_age_s,universe,bars_at_round,rows_built,"
        "rule_candidates,gate_pass_frozen,causality_checked,causality_violations,missing_bar_blocked,"
        "incomplete_bar_blocked,stale_quote_blocked,insufficient_depth_blocked,partial_fill_entries,"
        "signals_emitted,entries_filled,exits_checked,exits_filled,open_positions,exit_eval_independent,"
        "blocking_reason,errors,elapsed_ms,tick_gap_min from ticks order by run_at")] for r in cur]
    runs = [parse_iso(t["run_at"]) for t in ticks if t.get("run_at")]
    gaps = [round((runs[i] - runs[i - 1]) / 60.0, 2) for i in range(1, len(runs))]
    errs = [t for t in ticks if json.loads(t.get("errors") or "[]")]
    normal = [t for t in ticks if not json.loads(t.get("errors") or "[]") and not t.get("blocking_reason")]
    ledger = con.execute(
        "select count(*), sum(entry_price is not null), sum(exit_price is not null),"
        " sum(realized_return), avg(realized_return), sum(net_return), avg(net_return),"
        " sum(case when net_return>0 then 1 else 0 end), sum(coalesce(entry_filled_krw,0)),"
        " sum(case when fill_status='partial_fill_insufficient_depth' then 1 else 0 end),"
        " sum(case when exit_fill_status='filled_full' then 1 else 0 end)"
        " from ledger where data_provenance=?", (PROV,)).fetchone()
    rej = {f"{a}/{b}": c for a, b, c in con.execute(
        "select stage, reason, count(*) from rejections group by 1,2 order by 3 desc")}
    rounds = con.execute("select count(*) from rounds").fetchone()[0]
    by_fill = {a: b for a, b in con.execute("select fill_status, count(*) from ledger group by 1")}
    by_exit = {a: b for a, b in con.execute("select exit_reason, count(*) from ledger group by 1")}
    con.close()
    return dict(
        ok=True, db=str(p), db_sha256=sha256_file(p), bytes=p.stat().st_size,
        registered_at=meta.get("created_at"), prospective_start_at=meta.get("prospective_start_at"),
        frozen_code_sha256=meta.get("frozen_code_sha256"), schema_version=meta.get("schema_version"),
        ticks=dict(n=len(ticks), first_run_at=(ticks[0]["run_at"] if ticks else None),
                   last_run_at=(ticks[-1]["run_at"] if ticks else None),
                   normal_rounds=len(normal), error_ticks=len(errs),
                   gap_min=dict(n=len(gaps), p50=(sorted(gaps)[len(gaps) // 2] if gaps else None),
                                max=(max(gaps) if gaps else None),
                                gaps_over_12min=sum(1 for g in gaps if g > TICK_GAP_ALERT_MIN)),
                   blocking_reason_counts={r: sum(1 for t in ticks if t.get("blocking_reason") == r)
                                           for r in {t.get("blocking_reason") for t in ticks if t.get("blocking_reason")}},
                   exit_eval_independent_ticks=sum(1 for t in ticks if t.get("exit_eval_independent")),
                   last_5=ticks[-5:]),
        rounds_evaluated=rounds,
        ledger=dict(rows=ledger[0] or 0, priced=int(ledger[1] or 0), exited=int(ledger[2] or 0),
                    realized_sum=r4(ledger[3], 4), realized_avg=r4(ledger[4], 4),
                    net_sum=r4(ledger[5], 4), net_avg=r4(ledger[6], 4), winners=int(ledger[7] or 0),
                    notional_sum_krw=r4(ledger[8], 0), partial_fill_entries=int(ledger[9] or 0),
                    by_fill_status=by_fill, by_exit_reason=by_exit),
        rejections=rej, rejects_total=sum(rej.values()),
        note=("실측 원장의 raw 집계. 표본이 0이면 0으로 보고하며 어떤 기대치도 넣지 않는다."))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tick", action="store_true")
    ap.add_argument("--init", action="store_true")
    ap.add_argument("--status", action="store_true")
    ap.add_argument("--report", action="store_true")
    ap.add_argument("--regression", action="store_true")
    ap.add_argument("--resolve-events", action="store_true")
    ap.add_argument("--snapshot", action="store_true")
    ap.add_argument("--package", action="store_true")
    ap.add_argument("--db", default=None)
    ap.add_argument("--mode", default="live", choices=["live", "test"])
    ap.add_argument("--state-dir", default=None)
    ap.add_argument("--max-sec", type=float, default=MAX_TICK_SEC)
    ap.add_argument("--now", type=float, default=None)
    ap.add_argument("--round", type=int, default=None)
    ap.add_argument("--no-ws", action="store_true")
    ap.add_argument("--run-source", default=None,
                    choices=["scheduled", "manual", "manual_check", "test", "verify"])
    a = ap.parse_args()

    if a.regression:
        out = regression()
        print(json.dumps({k: out[k] for k in ("pass_", "fail", "counts", "db_sha256")}, ensure_ascii=False))
        return 0 if out["fail"] == 0 else 2
    if a.package:
        out = build_package()
        print(json.dumps({k: v for k, v in out.items() if k != "members"}, ensure_ascii=False))
        return 0 if out.get("ok") else 2
    if a.snapshot:
        print(json.dumps({k: v for k, v in snapshot().items() if k != "event_ids"}, ensure_ascii=False))
        return 0
    db = a.db or (TEST_DB if a.mode == "test" else LIVE_DB)
    if a.init:
        con = open_db(db, a.mode)
        meta_set(con, "schema_version", SCHEMA_VERSION)
        meta_set(con, "live_db_path", str(Path(db).resolve()))
        fz0 = frozen()
        meta_set(con, "frozen_param_sha256", json.dumps(fz0["param_sha"], sort_keys=True))
        meta_set(con, "frozen_code_sha256", str(fz0["code_sha256"]))
        meta_set(con, "created_at", now_iso())
        meta_set(con, "note", "등록 시 첫 tick 이 prospective_start_at 을 정한다(그 이전 회차는 승격 금지)")
        con.commit()
        con.close()
        print(json.dumps(dict(init=str(Path(db).resolve()), schema=SCHEMA_VERSION,
                              prospective_start_at=meta_get(sqlite3.connect(str(Path(db).resolve())),
                                                            "prospective_start_at")),
                         ensure_ascii=False))
        return 0
    if a.status:
        print(json.dumps(status(db), ensure_ascii=False, indent=1, default=str))
        return 0
    if a.report:
        print(json.dumps(report_live(db), ensure_ascii=False, indent=1, default=str))
        return 0
    if a.resolve_events:
        con = open_db(db, a.mode)
        out = resolve_events(con)
        con.commit()
        con.close()
        print(json.dumps(out, ensure_ascii=False))
        return 0
    if a.tick:
        out = tick(db, a.state_dir, mode=a.mode, max_sec=a.max_sec, now=a.now,
                   forced_round=a.round, want_ws=not a.no_ws, run_source=a.run_source)
        keys = ("tick_id", "round_at", "decision_at", "decision_age_s", "latest_bar_age_min",
                "rule_candidates", "gate_pass_frozen", "causality_violations", "signals_emitted",
                "entries_filled", "exits_filled", "ws_messages", "blocking_reason", "counts",
                "elapsed_ms", "run_source", "tick_persisted", "errors", "budget")
        _FINAL["printed"] = True
        _disarm_budget()
        print(json.dumps({k: out.get(k) for k in keys}, ensure_ascii=False, default=str))
        return 0 if not out.get("errors") else 3
    ap.error("no action: use --tick/--status/--regression/--resolve-events/--snapshot")


if __name__ == "__main__":
    sys.exit(main())
