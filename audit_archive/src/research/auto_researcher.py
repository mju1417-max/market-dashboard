#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/auto_researcher.py — 자가발전 자동 패턴 발견·반증 엔진 (4순위)

목적
  사람이 임계값을 주지 않아도, 운영 1분봉 DB의 **신규 봉만 증분으로** 읽어
  급등 표본과 비급등 대조군을 함께 쌓고(research_panel), 제한된 2~3조건 가설 격자를
  `online_evaluator.py`와 **동일한 온라인 FIFO/쿨다운** 기준으로 기존 기준선
  (`ACCEL`, `ZVOL2.5`)과 공정 비교한 뒤, 모든 시험 후보와 실패 사유를
  `research/knowledge.db`에 append-only로 남긴다. 통과 후보만 `candidate`로 동결한다.

핵심 계약 (GPT 12차 합의 §4·§7)
  1) 증분·체크포인트: `ingest_checkpoint`(dataset='auto_researcher/panel')의 last_bar_ts 이후만 처리.
     `MAX_BUDGET_SEC=38.0` 타임가드로 45초 안에 안전 중단하고 다음 회차에 이어서 재개.
     라벨(전방 60분)이 확정된 봉만 처리한다(watermark-3600초) → 미래 누출 0.
  2) 특징: `online_evaluator.compute_feats`(= surge_miner 2세대 특징의 트레일링 재현:
     모멘텀·거래대금·변동성수축·레인지 위치) 재사용. 급등(lab=1)과 비급등(lab=0) 대조군을
     같은 패널에 함께 적재해 선택편향을 막는다.
  3) 가설: 고정 격자(2~3조건 272개, GRID_VERSION)만 사용. 다중비교는 Bonferroni
     (0.05/시험수) **정확 단측 이항검정**으로 억제하고, 기준선 대비 정밀도·순손익 우위를 함께
     요구한다. (2026-11-19 P0-1: 정규근사 → 정확검정. 구 방법 값은 binom_p_normal로 병기 보존)
  4) 기록: 모든 후보를 `candidate_trials`(DEV 데이터 서명당 1행) + `strategy_registry`
     (candidate|rejected) + `failure_patterns`(dimension='gate')에 남긴다. 유효 후보가 없으면 0개.
  5) 동결: 통과 시 rule_id·code_hash·first_found_at·dev_period_start/end를 고정하고
     홀드아웃(OOS)은 `holdout_ledger`에 **1회만** 평가한다(동일 OOS 반복 오염 금지).
     DEV 는 **확장(롤링) 창**이다 — 홀드아웃 종료 이후 완결된 거래일이 쌓이면
     `maybe_roll_split` 이 자동으로 DEV 를 넓히고 새 HOLD(본 적 없는 날만)를 잡는다.
     `--new-cycle` 은 수동 강제 재분할. 홀드아웃으로 쓴 구간은 `holdout_history` 에 남긴다.
  6) 중복 억제: `run_key` 는 **DEV 데이터 서명**이다. 같은 DEV 면 재검색·재적재하지 않는다
     (`no_new_data`). DEV 가 늘거나(국면 갱신·재패널) 규칙/격자/게이트가 바뀔 때만 재평가.

읽기 전용: 운영 DB는 `mode=ro`로만 연다(쓰기 0건). 기존 수집/채점/리포터 코드는 건드리지 않는다.
쓰기 대상은 `--db`(기본 research/knowledge.db) 하나뿐이다. WAL + busy_timeout=15000.

사용
  python3 research/auto_researcher.py --market upbit --budget 35
  python3 research/auto_researcher.py --market upbit --stats
  python3 research/auto_researcher.py --market upbit --new-cycle      # 국면 강제 재분할(수동)
  python3 research/auto_researcher.py --market upbit --db /tmp/x.db   # 사본 검증용

종료코드: 0 완료(신규 없음 포함) / 2 예산 중단(다음 회차 재개) / 1 오류
"""
from __future__ import annotations

import argparse
import collections
import datetime as _dt
import hashlib
import itertools
import json
import math
import os
import resource
import sqlite3
import sys
import time
import tracemalloc
from pathlib import Path

import numpy as np
from numpy.lib.stride_tricks import sliding_window_view as swv

WS = Path("/workspace")
RESEARCH = WS / "research"
sys.path.insert(0, str(RESEARCH))

import online_evaluator as OE          # noqa: E402  (표준 온라인 평가기: 선택·시뮬·설정 재사용)
import knowledge_ledger as KL          # noqa: E402  (영구 지식 원장 스키마 재사용)
import knowledge_parts as KP           # noqa: E402  (2026-12-13 지식 원장 패널 파트 분할)

# 2026-12-13 지식 원장 패널 분할(500MiB 언더 연속 보관). 파트가 있으면 connect() 가
# `research_panel` 이름의 TEMP VIEW 로 라이브+파트를 합친다 → 기존 SELECT 는 무수정으로 전체
# 이력을 읽는다. 쓰기는 반드시 아래 PANEL_SRC(=라이브 테이블)로 한다(뷰 쓰기는 즉시 오류).
PANEL_SRC = "main.research_panel"

ENGINE_VERSION = "auto_researcher/1.0.0"
PANEL_VERSION = "panel/1.0.0"
GRID_VERSION = "grid/1.0.0"
SPLIT_VERSION = "split/2.0.0"          # 2.0.0: 완결 거래일이 쌓이면 DEV를 확장(롤링)해 학습 순환을 연다
ROLL_MIN_NEW_DAYS = 1                  # 홀드아웃 종료 이후 '완결'된 새 거래일이 이만큼 쌓이면 국면을 연다
MAX_BUDGET_SEC = 38.0                  # 절대 상한(45초 셸 타임아웃 안전 여유 7초)
DEFAULT_BUDGET = 35.0
DEFAULT_DB = RESEARCH / "knowledge.db"

BUDGET_PER_DAY = 10                    # online_evaluator 주 설정과 동일
COOLDOWN_SEC = 1800
INGEST_CHUNK_SEC = int(os.environ.get("AR_INGEST_CHUNK_SEC") or 240)
# 92차 #19791: 600→240초. 워터마크를 fetch_log 기반으로 고친 뒤 적재 1청크는 0.5초 미만이라
#   청크 크기가 처리량을 좌우하지 않는다. 대신 회차가 중간에 끊겨도 체크포인트가 4분 단위로
#   전진해 "중간부터 재개"가 실제로 된다(원복: AR_INGEST_CHUNK_SEC=600).
TP_PCT, SL_PCT = OE.TP * 100.0, -OE.SL * 100.0   # +5 / -3
HOLD = OE.HOLD                         # 60분
LOOKBACK_BARS = 60                     # 특징 최대 창(60봉) — 청크 조회 여유
FWD_BARS = HOLD + 5                    # 라벨 확정 여유
MIN_DEV_DAYS = 2
HOLD_DAYS_PREF = 2                    # 데이터가 5일 이상이면 홀드아웃 2일, 그 전에는 1일
MIN_DAY_ROWS = 300                     # '실제 거래일'로 인정하는 패널 최소 행
MIN_SEL, MIN_SEL_ABS, MIN_PER_DAY = 30, 10, 3.0
MIN_PREC_EDGE, MIN_NET_EDGE = 0.05, 0.3
ALPHA = 0.05
MAX_FREEZE_PER_RUN = 2
CYCLE_DUE_NEW_DAYS = 3
MIN_EVAL_SEC = float(os.environ.get("AR_MIN_EVAL_SEC") or 27.0)
# 92차 #19791: 6.0→27.0. 실측 272 격자 평가가 23.3초 + 입력 해시 3.8초인데 6초만 남아도 시작해
#   회차 가드(예산+1.2초)에 SIGKILL 됐다(08:09 실측 55초 timeout_guard). 모자라면 시작하지 않고
#   budget_stop으로 남겨 다음 평가 우선 회차(46초)가 이어한다. 원복: AR_MIN_EVAL_SEC=6

# ── A183(2026-12-07): 데이터 적재와 평가 단계의 **분리·재개** ────────────────────────────
#   증상(실측): 12-07 05:12 UP 국면이 굴러 dev_end 2026-12-05 로 바뀌자 재평가가 필요해졌는데,
#     유지보수 회차의 엔진 예산이 26초로 MIN_EVAL_SEC(27초)보다 작아 **272 격자를 시작조차 못 했다**.
#     그래서 06:38 회차도 budget_stop 이었고, 실제 새 평가는 12-06 01:22 이후 0건이었다.
#     격자 평가는 후보 1건마다 candidate_trials 에 커밋되므로 회차를 넘겨 이어할 수 있는데,
#     "어느 회차도 시작하지 않음" 때문에 진행이 0이었다(재개 실마리는 체크포인트에 남았지만
#     감시자가 run_key 를 비워 덮어써 다음 회차가 무엇을 이어할지도 몰랐다).
#   수리: ① 재평가 대기 상태를 원장(research_meta.ar_eval_phase)에 **원자적으로** 남긴다.
#         ② 다음 회차는 적재를 건너뛰고 **평가만** 먼저 한다(eval-first resume) — 회차 예산 전부를 평가에 쓴다.
#         ③ 예산 게이트는 고정 27초가 아니라 **실측 평가 소요**(research_meta.ar_eval_sec_est)를 쓴다.
EVAL_PHASE_KEY = "ar_eval_phase"
EVAL_SEC_EST_KEY = "ar_eval_sec_est"
EVAL_RESUME_MIN_SEC = float(os.environ.get("AR_EVAL_RESUME_MIN_SEC") or 15.0)
EVAL_SEC_EST_DEFAULT = 20.0


def read_eval_phase(c, code):
    """이 시장에 남아 있는 '평가 대기' 원자 체크포인트(없으면 None)."""
    try:
        raw = meta_get(c, code, EVAL_PHASE_KEY)
        d = json.loads(raw) if raw else None
        return d if isinstance(d, dict) and d.get("data_sig") else None
    except Exception:
        return None


def write_eval_phase(c, code, rec):
    """평가 대기 상태를 원장에 남긴다. 한 행 update+commit 이라 **원자적**이고, 회차가 SIGKILL 돼도 남는다."""
    try:
        rec = dict(rec)
        rec.setdefault("at", now_s())
        rec["market"] = code
        meta_set(c, code, EVAL_PHASE_KEY, json.dumps(_json_sane(rec), ensure_ascii=False))
        c.commit()
        return True
    except Exception:
        return False


def clear_eval_phase(c, code, reason=None):
    """평가가 끝났거나(또는 무효화됐으면) 대기 표시를 지운다. 지운 사유는 meta 에 남긴다."""
    try:
        c.execute("delete from research_meta where market=? and key=?", (code, EVAL_PHASE_KEY))
        if reason:
            meta_set(c, code, EVAL_PHASE_KEY + "_last_clear", json.dumps(
                dict(reason=reason, at=now_s()), ensure_ascii=False))
        c.commit()
        return True
    except Exception:
        return False


def eval_need_sec(c, code):
    """이 시장의 272 격자 평가에 필요한 시간 추정 — 최근 완료 평가 실측의 1.15배 + 2초(하한/상한 클램프).

    고정 27초 게이트는 26초 예산 회차에서 평가를 영원히 시작하지 못하게 했다. 실측치를 쓰면
    예산 26초 회차에서도 시작할 수 있고, 모자라면 search() 가 후보 단위로 끊어 다음 회차가 잇는다.
    """
    try:
        est = float(meta_get(c, code, EVAL_SEC_EST_KEY) or EVAL_SEC_EST_DEFAULT)
    except Exception:
        est = EVAL_SEC_EST_DEFAULT
    return round(max(EVAL_RESUME_MIN_SEC, min(MIN_EVAL_SEC, est * 1.15 + 2.0)), 2)


def eval_start_threshold(c, code, budget):
    """이 회차에서 평가를 **시작해도 되는** 최소 잔여 시간.

    고정 MIN_EVAL_SEC(27초)는 26초 예산 회차에서 영원히 시작하지 못하게 했다(06:38 실측).
    실측 추정치(need)를 쓰되 회차 예산의 65% 를 넘지 않게 캡을 둔다 — 그래야 26초 회차에서도
    평가가 시작되고, 중간에 끊겨도 candidate_trials 커서로 다음 회차가 잇는다.
    """
    need = eval_need_sec(c, code)
    return round(max(EVAL_RESUME_MIN_SEC, min(need, max(EVAL_RESUME_MIN_SEC, float(budget) * 0.65))), 2)


def _json_sane(d):
    """JSON 직렬화 불가 값을 문자열로 낮춘다(원장 기록용)."""
    out = {}
    for k, v in (d or {}).items():
        if isinstance(v, (str, int, float, bool)) or v is None:
            out[k] = v
        elif isinstance(v, (list, tuple)):
            out[k] = [x if isinstance(x, (str, int, float, bool)) or x is None else str(x) for x in v]
        elif isinstance(v, dict):
            out[k] = _json_sane(v)
        else:
            out[k] = str(v)
    return out


class _PhaseResumeDone(Exception):
    """eval-first 재개 회차가 끝났다 — 적재 단계를 건너뛰고 run_one 마무리로 간다."""


class _BudgetStopOut(Exception):
    """A183: 예산으로 이번 회차를 정직하게 멈춘다(부분 진행은 이미 원장에 커밋됨)."""

# 검색 게이트(개발기간이 짧으면 표본 상한도 작다 → 일수에 비례해 낮춘다)
GATE = dict(min_sel=MIN_SEL, min_sel_abs=MIN_SEL_ABS, min_per_day=MIN_PER_DAY,
            prec_edge=MIN_PREC_EDGE, net_edge=MIN_NET_EDGE, alpha=ALPHA,
            max_freeze=MAX_FREEZE_PER_RUN, relaxed=False)
RELAXED_GATE = dict(min_sel=5, min_sel_abs=5, min_per_day=0.0, prec_edge=-9.0,
                    net_edge=-9.0, alpha=10 ** 6, relaxed=True)

MARKETS = {
    "UP": dict(label="업비트", alias="upbit", code="UP",
               db=WS / "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db",
               key="market", ts_text=True),
    "KR": dict(label="한국주식", alias="kr", code="KR",
               db=WS / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db",
               key="symbol", ts_text=False),
    "US": dict(label="미국주식", alias="us", code="US",
               db=WS / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db",
               key="symbol", ts_text=False),
}
ALIAS = {k.lower(): k for k in MARKETS}
ALIAS.update({"upbit": "UP", "kr": "KR", "us": "US", "up": "UP"})
for _k, _v in MARKETS.items():
    ALIAS[_k] = _k
    ALIAS[_v["alias"]] = _k

# ─────────────────────────────────────────────── DB (지식 원장)
LOCK_SCHEMA = """
CREATE TABLE IF NOT EXISTS lock_events(
  id            INTEGER PRIMARY KEY AUTOINCREMENT,
  at            TEXT NOT NULL,
  market        TEXT,
  phase         TEXT NOT NULL,
  kind          TEXT,
  attempts      INTEGER,
  retries       INTEGER,
  wait_ms_total INTEGER,
  wait_ms_max   INTEGER,
  errorcode     INTEGER,
  error_text    TEXT,
  wal_json      TEXT,
  checkpoint_json TEXT,
  note          TEXT
);
"""

EXTRA_SCHEMA = """
CREATE TABLE IF NOT EXISTS research_panel(
  market      TEXT NOT NULL,
  symbol      TEXT NOT NULL,
  bar_ts      INTEGER NOT NULL,
  day         TEXT NOT NULL,
  day_i       INTEGER NOT NULL,
  tod         INTEGER NOT NULL,
  price       REAL NOT NULL,
  f0 REAL, f1 REAL, f2 REAL, f3 REAL, f4 REAL, f5 REAL, f6 REAL, f7 REAL, f8 REAL,
  f9 REAL, f10 REAL, f11 REAL, f12 REAL, f13 REAL, f14 REAL, f15 REAL, f16 REAL, f17 REAL,
  lab         INTEGER NOT NULL,      -- 1 = 전방 60분 내 +5% 급등, 0 = 비급등 대조군
  net_d0      REAL,                  -- 신호봉 종가 진입(d=0), +5% 익절/-3% 손절/60분, 비용 차감(%)
  code_d0     TEXT,                  -- tp | sl | time
  fwd_max     REAL,                  -- 전방 60봉 최고가 상승률
  panel_version TEXT NOT NULL,
  inserted_at TEXT NOT NULL,
  PRIMARY KEY(market, symbol, bar_ts)
);
CREATE INDEX IF NOT EXISTS ix_panel_day ON research_panel(market, day_i, bar_ts);
CREATE INDEX IF NOT EXISTS ix_panel_ts  ON research_panel(market, bar_ts);

CREATE TABLE IF NOT EXISTS research_runs(
  run_key      TEXT PRIMARY KEY,
  market       TEXT NOT NULL,
  engine_version TEXT NOT NULL,
  grid_hash    TEXT,
  split_version TEXT,
  started_at   TEXT NOT NULL,
  finished_at  TEXT,
  from_bar_ts  INTEGER,
  to_bar_ts    INTEGER,
  watermark_ts INTEGER,
  n_new_rows   INTEGER NOT NULL DEFAULT 0,
  n_panel_total INTEGER NOT NULL DEFAULT 0,
  n_dev_rows   INTEGER,
  n_dev_days   INTEGER,
  base_rate    REAL,
  n_tested     INTEGER NOT NULL DEFAULT 0,
  n_passed     INTEGER NOT NULL DEFAULT 0,
  n_rejected   INTEGER NOT NULL DEFAULT 0,
  status       TEXT NOT NULL,
  note         TEXT,
  baselines_json TEXT,
  sec          REAL,
  peak_rss_mb  REAL
);

CREATE TABLE IF NOT EXISTS candidate_trials(
  trial_id     TEXT PRIMARY KEY,
  run_key      TEXT NOT NULL,
  market       TEXT NOT NULL,
  candidate_key TEXT NOT NULL,
  rule_id      TEXT NOT NULL,
  conditions_json TEXT NOT NULL,
  n_sig        INTEGER,
  n_sel        INTEGER,
  per_day      REAL,
  precision    REAL,
  mean_net     REAL,
  median_net   REAL,
  win          REAL,
  n_days_sel   INTEGER,
  n_days_pos   INTEGER,
  base_rate    REAL,
  binom_p      REAL,
  p_threshold  REAL,
  base_precision_best REAL,
  base_net_best REAL,
  verdict      TEXT NOT NULL,
  reason       TEXT,
  created_at   TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_trials_market ON candidate_trials(market, created_at);

CREATE TABLE IF NOT EXISTS holdout_ledger(
  rule_id     TEXT NOT NULL,
  market      TEXT NOT NULL,
  oos_start   TEXT,
  oos_end     TEXT,
  evaluated_at TEXT NOT NULL,
  metrics_json TEXT,
  PRIMARY KEY(rule_id, market, oos_start, oos_end)
);

CREATE TABLE IF NOT EXISTS research_meta(
  market     TEXT NOT NULL,
  key        TEXT NOT NULL,
  value      TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  PRIMARY KEY(market, key)
);

-- 2026-11-20 19차: 세대 보존 — 백필·재패널로 패널을 다시 만들어도 이전 세대 패널을 지우지 않고
-- 여기에 그대로 남긴다(원본 이력 보존, 세대 간 비교). PK는 (gen, market, symbol, bar_ts).
CREATE TABLE IF NOT EXISTS research_panel_archive(
  gen         TEXT NOT NULL,
  market      TEXT NOT NULL,
  symbol      TEXT NOT NULL,
  bar_ts      INTEGER NOT NULL,
  day         TEXT NOT NULL,
  day_i       INTEGER NOT NULL,
  tod         INTEGER NOT NULL,
  price       REAL NOT NULL,
  f0 REAL, f1 REAL, f2 REAL, f3 REAL, f4 REAL, f5 REAL, f6 REAL, f7 REAL, f8 REAL,
  f9 REAL, f10 REAL, f11 REAL, f12 REAL, f13 REAL, f14 REAL, f15 REAL, f16 REAL, f17 REAL,
  lab         INTEGER NOT NULL,
  net_d0      REAL,
  code_d0     TEXT,
  fwd_max     REAL,
  panel_version TEXT NOT NULL,
  inserted_at TEXT NOT NULL,
  archived_at TEXT NOT NULL,
  PRIMARY KEY(gen, market, symbol, bar_ts)
);

-- 세대별 요약 — 이전 세대와 나란히 비교하는 표.
-- 2026-11-20 21차(§2-2): GPT가 요구한 계보 항목을 **열로** 남긴다. 기존 열은 그대로 두고
-- 아래 migrate_research_generations()가 없는 열만 ADD COLUMN 으로 붙인다(기존 값 보존).
CREATE TABLE IF NOT EXISTS research_generations(
  market      TEXT NOT NULL,
  gen         INTEGER NOT NULL,
  panel_version TEXT NOT NULL,
  data_sig    TEXT NOT NULL,
  dev_start   TEXT, dev_end TEXT, hold_start TEXT, hold_end TEXT,
  n_dev_rows  INTEGER, n_dev_symbols INTEGER,
  n_trials    INTEGER, n_passed INTEGER, n_frozen INTEGER,
  note        TEXT, created_at TEXT NOT NULL,
  PRIMARY KEY(market, gen)
);
"""

# §2-2 계보 열 — (열 이름, DDL). 없으면 ADD COLUMN, 있으면 그대로 둔다.
GEN_LEDGER_COLS = (
    ("generation_id", "TEXT"),
    ("panel_gen", "INTEGER"),
    ("run_key", "TEXT"),
    ("data_cutoff_ts", "INTEGER"),
    ("watermark_ts", "INTEGER"),
    ("universe_n", "INTEGER"),
    ("universe_hash", "TEXT"),
    ("n_panel_rows", "INTEGER"),
    ("panel_content_hash", "TEXT"),
    ("feature_version", "TEXT"),
    ("feature_def", "TEXT"),
    ("label_version", "TEXT"),
    ("label_def", "TEXT"),
    ("grid_version", "TEXT"),
    ("grid_hash", "TEXT"),
    ("engine_version", "TEXT"),
    ("cost_json", "TEXT"),
    ("gate_json", "TEXT"),
    ("n_generated", "INTEGER"),
    ("n_rejected", "INTEGER"),
    ("passed_json", "TEXT"),
    ("failure_json", "TEXT"),
    ("holdout_history", "TEXT"),
    ("source", "TEXT"),
)

DS_PANEL = "auto_researcher/panel"


def now_s():
    return _dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def ensure_schema(c):
    """knowledge_ledger 스키마(+status 'rejected')와 연구 전용 테이블을 보장한다."""
    base = KL.SCHEMA.replace(
        "CHECK(status IN ('candidate','shadow','active','retired'))",
        "CHECK(status IN ('candidate','shadow','active','retired','rejected'))")
    c.executescript(base)
    row = c.execute("select sql from sqlite_master where type='table' and name='strategy_registry'").fetchone()
    if row and "rejected" not in (row[0] or ""):
        # 기존 CHECK 제약에는 'rejected'가 없다 → 원장 9행을 보존하며 1회 마이그레이션.
        c.execute("BEGIN IMMEDIATE")
        try:
            c.execute("""CREATE TABLE strategy_registry__new(
              rule_id TEXT NOT NULL, market TEXT NOT NULL, params_json TEXT NOT NULL,
              code_hash TEXT NOT NULL, first_found_at TEXT NOT NULL,
              design_period_start TEXT, design_period_end TEXT,
              status TEXT NOT NULL CHECK(status IN ('candidate','shadow','active','retired','rejected')),
              evaluator_version TEXT, evidence_json TEXT, updated_at TEXT NOT NULL,
              PRIMARY KEY(rule_id, market))""")
            c.execute("""INSERT INTO strategy_registry__new
              (rule_id, market, params_json, code_hash, first_found_at, design_period_start,
               design_period_end, status, evaluator_version, evidence_json, updated_at)
              SELECT rule_id, market, params_json, code_hash, first_found_at, design_period_start,
                     design_period_end, status, evaluator_version, evidence_json, updated_at
              FROM strategy_registry""")
            c.execute("DROP TABLE strategy_registry")
            c.execute("ALTER TABLE strategy_registry__new RENAME TO strategy_registry")
            c.execute("COMMIT")
        except Exception:
            c.execute("ROLLBACK")
            raise
    c.executescript(EXTRA_SCHEMA)
    c.executescript(LOCK_SCHEMA)
    migrate_candidate_trials(c)
    migrate_research_runs(c)
    migrate_research_generations(c)
    c.commit()


def migrate_candidate_trials(c):
    """candidate_trials에 P0-1 감사 열을 **추가만** 한다(기존 행·값 보존, 파괴 없음).

    binom_p_normal : 정규근사 값(수정 전 방법) — 같은 행에서 정확값과 나란히 비교하기 위해
    binom_method   : 그 행의 binom_p가 어떤 방법인지('exact_onesided').
    과거 행은 NULL 로 남긴다(값을 지어내지 않는다). 추가 전후 행 수·PK 불변.
    """
    cols = {r[1] for r in c.execute("PRAGMA table_info(candidate_trials)")}
    added = []
    for name, ddl in (("binom_p_normal", "REAL"), ("binom_method", "TEXT")):
        if name not in cols:
            c.execute("ALTER TABLE candidate_trials ADD COLUMN %s %s" % (name, ddl))
            added.append(name)
    return added


def migrate_research_generations(c):
    """research_generations 에 §2-2 계보 열을 **추가만** 한다(기존 행·값 보존).

    추가 전 세대 행은 없던 항목이 NULL 로 남는다 — 값을 지어내지 않는다(재구성은
    sync_generations()가 근거가 있는 항목만 채우고 source='reconstructed_from_archive'로 표시).
    """
    cols = {r[1] for r in c.execute("PRAGMA table_info(research_generations)")}
    added = []
    for name, ddl in GEN_LEDGER_COLS:
        if name not in cols:
            c.execute("ALTER TABLE research_generations ADD COLUMN %s %s" % (name, ddl))
            added.append(name)
    return added


def migrate_research_runs(c):
    """research_runs 에 입력 식별자 열을 **추가만** 한다(기존 행·값 보존, 파괴 없음).

    data_sig      : DEV **내용** 해시 기반 입력 식별자(행 수가 같아도 내용이 다르면 달라지다).
    panel_gen     : 이 회차가 평가한 패널 세대(`research_meta.panel_generation`).
    panel_version : 패널 스키마·특징 정의 버전.
    과거 행은 NULL 로 남긴다(값을 지어내지 않는다).
    """
    cols = {r[1] for r in c.execute("PRAGMA table_info(research_runs)")}
    added = []
    for name, ddl in (("data_sig", "TEXT"), ("panel_gen", "INTEGER"), ("panel_version", "TEXT")):
        if name not in cols:
            c.execute("ALTER TABLE research_runs ADD COLUMN %s %s" % (name, ddl))
            added.append(name)
    return added


def connect(db, init=True):
    os.makedirs(os.path.dirname(str(db)), exist_ok=True)
    c = sqlite3.connect(str(db), timeout=30)
    c.execute("PRAGMA journal_mode=WAL")
    # P0-3: 15초에서 30초로. 15초는 회차 하나를 통째로 잃는 경계와 정확히 겹쳤다.
    c.execute("PRAGMA busy_timeout=30000")
    c.execute("PRAGMA synchronous=NORMAL")
    # 41차 P1-A: 예약 샌드박스의 TMPDIR(tmpfs 128MB)이 작아 정렬·GROUP BY 의 **임시파일**이
    #   `unable to open database file`(SQLITE_CANTOPEN 14)로 터진다(2026-11-21 06:08 실측: TMPDIR 128MB,
    #   원장 181MB). 임시 저장소를 메모리로 두어 디스크 의존을 없앤다(전용 메모리 ~1GB 가용).
    try:
        c.execute("PRAGMA temp_store=MEMORY")
    except sqlite3.Error:
        pass
    if init:
        ensure_schema(c)
    # 2026-12-13: 파트가 있으면 `research_panel` 이름을 라이브+파트 합성뷰로 덮는다.
    #   파트가 없으면 no-op(동작 무변경). 파트가 있는데 실패하면 조용히 넘기지 않는다.
    KP.install_panel_shadow(c, KP.state_dir_of_conn(c))
    return c


BUSY_CODES = (5, 6)          # SQLITE_BUSY / SQLITE_LOCKED
BUSY_RETRY_MAX = 3           # 30차 P0-C: 재시도 횟수 상한
BUSY_BUDGET_S = 6.0          # 재시도 전체 대기 상한


def _wal_json(db_path):
    out = {}
    for suf in ("", "-wal", "-shm"):
        try:
            f = Path(str(db_path) + suf)
            if f.exists():
                out[suf or "db"] = f.stat().st_size
        except OSError:
            continue
    return out


def _ckpt_json(c):
    try:
        row = c.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()
        return {"busy": int(row[0]), "log_pages": int(row[1]), "checkpointed": int(row[2])}
    except sqlite3.Error as exc:
        return {"error": "%s: %s" % (type(exc).__name__, str(exc)[:120])}


def record_lock_event(c, *, phase, kind, market=None, attempts=None, waits_ms=None,
                      errorcode=None, error_text=None, note=None, db_path=None):
    """SQLITE_BUSY 계측 1건을 lock_events 에 append(원장이 잠겨 있으면 파일로 폴백)."""
    waits = waits_ms or []
    total = int(sum(waits))
    try:
        c.execute("""insert into lock_events(at,market,phase,kind,attempts,retries,wait_ms_total,
                     wait_ms_max,errorcode,error_text,wal_json,checkpoint_json,note)
                     values(?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                  (now_s(), market, phase, kind, attempts, max(0, (attempts or 1) - 1), total,
                   (int(max(waits)) if waits else 0), errorcode,
                   (error_text or "")[:1000],
                   json.dumps(_wal_json(db_path or db_path_of(c)), ensure_ascii=False),
                   json.dumps(_ckpt_json(c), ensure_ascii=False), (note or "")[:400]))
        c.commit()
        return True
    except Exception:
        try:
            c.rollback()
        except Exception:
            pass
        try:
            fb = Path(str(db_path or db_path_of(c) or ".")).parent
            with open(fb / "lock_events_fallback.jsonl", "a", encoding="utf-8") as fh:
                fh.write(json.dumps(dict(at=now_s(), phase=phase, kind=kind, market=market,
                                         attempts=attempts, waits=waits, error_text=error_text,
                                         vars=error_text, note=note),
                                    ensure_ascii=False) + "\n")
        except Exception:
            pass
        return False


def db_path_of(c):
    try:
        for row in c.execute("PRAGMA database_list"):
            if row[1] == "main" and row[2]:
                return row[2]
    except sqlite3.Error:
        pass
    return None


def commit_retry(c, phase="commit", market=None, tries=BUSY_RETRY_MAX, budget=BUSY_BUDGET_S):
    """커밋 재시도 — BUSY 로 적재 회차를 통째로 잃지 않게 하고, 시도·대기를 계측한다."""
    waits = []
    t0 = time.monotonic()
    last = None
    for i in range(max(1, tries)):
        try:
            c.commit()
            if i > 0:
                record_lock_event(c, phase=phase, kind="busy_retry", market=market,
                                  attempts=i + 1, waits_ms=waits)
            return i
        except sqlite3.OperationalError as exc:
            last = exc
            code = getattr(exc, "sqlite_errorcode", None)
            if code not in BUSY_CODES + (None,):
                raise
            backoff = 0.4 * (i + 1)
            time.sleep(backoff)
            waits.append(int(backoff * 1000))
            if (time.monotonic() - t0) > budget:
                break
    if last is not None:
        record_lock_event(c, phase=phase, kind="busy_exhausted", market=market,
                          attempts=len(waits), waits_ms=waits,
                          errorcode=getattr(last, "sqlite_errorcode", None),
                          error_text="%s: %s" % (type(last).__name__, str(last)[:300]),
                          note="commit 재시도 상한 소진")
        raise last
    return 0


def counts(c):
    out = {}
    for t in ("strategy_registry", "signal_ledger", "event_outcome_ledger", "failure_patterns",
              "event_capture", "ingest_checkpoint", "research_panel", "research_runs",
              "candidate_trials", "holdout_ledger", "research_meta"):
        try:
            out[t] = c.execute(f"select count(*) from {t}").fetchone()[0]
        except sqlite3.Error:
            out[t] = None
    return out


def get_ckpt(c, code, rule_id):
    r = c.execute("select last_bar_ts, n_signal, run_hash from ingest_checkpoint"
                  " where dataset=? and market=? and rule_id=?", (DS_PANEL, code, rule_id)).fetchone()
    return dict(last_bar_ts=r[0], n_signal=r[1], run_hash=r[2]) if r else None


def set_ckpt(c, code, rule_id, last_bar_ts, n_signal, run_hash):
    c.execute("""INSERT INTO ingest_checkpoint(dataset,market,rule_id,last_bar_ts,n_signal,n_event,run_hash,updated_at)
                 VALUES(?,?,?,?,?,?,?,?)
                 ON CONFLICT(dataset,market,rule_id) DO UPDATE SET
                   last_bar_ts=excluded.last_bar_ts, n_signal=excluded.n_signal,
                   run_hash=excluded.run_hash, updated_at=excluded.updated_at""",
              (DS_PANEL, code, rule_id, int(last_bar_ts) if last_bar_ts is not None else None,
               int(n_signal), 0, run_hash, now_s()))


def meta_get(c, code, key, default=None):
    r = c.execute("select value from research_meta where market=? and key=?", (code, key)).fetchone()
    return r[0] if r else default


def meta_set(c, code, key, value):
    c.execute("""INSERT INTO research_meta(market,key,value,updated_at) VALUES(?,?,?,?)
                 ON CONFLICT(market,key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at""",
              (code, key, str(value), now_s()))


# ─────────────────────────────────────────────── 운영 DB (읽기 전용)
def op_conn(code):
    p = MARKETS[code]["db"]
    if not Path(p).exists():
        raise SystemExit(f"DB 없음: {p}")
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=30)
    c.execute("pragma temp_store=MEMORY")
    c.execute("pragma cache_size=-30000")
    return c


def ts_expr(code):
    return "CAST(strftime('%s', ts_utc) AS INTEGER)" if MARKETS[code]["ts_text"] else "ts_utc"


# 2026-11-30 P122(D2): `ts_utc` 단독 인덱스(운영 kr_1m/us_1m 에 생성).
#   인덱스가 있으면 `min/max(ts_utc)` 가 O(log n) 이라 "그 구간에 봉이 있는가"를 0.001초에 알 수 있다.
TS_INDEX_NAME = "ix_candles_1m_ts"


def _ts_index_ready(conn) -> bool:
    """`ts_utc` 단독 인덱스가 있는가. 없으면(업비트 TEXT 시각) 빈 구간 건너뛰기를 쓰지 않는다."""
    try:
        return any(str(r[1]) == TS_INDEX_NAME for r in conn.execute("pragma index_list(candles_1m)"))
    except Exception:
        return False


def next_bar_ts(conn, code, after_sec):
    """after_sec 이후 첫 봉 시각(epoch) — 없으면 None. 인덱스 seek 1회(전수 스캔 금지)."""
    q = f"select min({ts_expr(code)}) from candles_1m where {ts_expr(code)} >= ?"
    # ts_expr returns epoch integers even for TEXT storage.
    row = conn.execute(q, (int(after_sec),)).fetchone()
    return int(row[0]) if row and row[0] is not None else None


def fmt_ts(code, sec):
    if MARKETS[code]["ts_text"]:
        return _dt.datetime.fromtimestamp(int(sec), _dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    return int(sec)


def _to_epoch(value):
    """source watermark 값 → epoch 초. TEXT('YYYY-MM-DD?HH:MM:SS')와 INTEGER를 모두 받는다."""
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return int(value)
    s = str(value).strip().replace(" ", "T")
    return int(_dt.datetime.strptime(s, "%Y-%m-%dT%H:%M:%S")
               .replace(tzinfo=_dt.timezone.utc).timestamp())


_TS_GLOB = "[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]?[0-9][0-9]:[0-9][0-9]:[0-9][0-9]"


def _wm_fast_enabled():
    return str(os.environ.get("AR_WM_FAST", "1")).lower() not in ("0", "false", "no", "off")


def _kst_txt_to_epoch(value):
    """fetch_log 의 KST 텍스트('2026-11-27T07:32:00' / '...+09:00') → epoch."""
    if not value:
        return None
    s = str(value).strip().replace(" ", "T")
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        dt = _dt.datetime.fromisoformat(s)
    except ValueError:
        try:
            dt = _dt.datetime.strptime(s[:19], "%Y-%m-%dT%H:%M:%S")
        except ValueError:
            return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=_dt.timezone(_dt.timedelta(hours=9)))
    return int(dt.timestamp())


def _market_list(conn, limit=400):
    """마켓 목록 — fetch_log(작은 표) 우선, 없으면 candles_1m 의 최근 행에서 얻는다."""
    try:
        rows = [r[0] for r in conn.execute(
            "select market from fetch_log order by market limit ?", (limit,))]
        return rows
    except sqlite3.Error:
        pass
    try:
        rows = [r[0] for r in conn.execute(
            "select distinct market from candles_1m limit ?", (limit,))]
        return rows
    except sqlite3.Error:
        return []


def _market_watermark(conn, market, kind="max"):
    fn = "max" if kind == "max" else "min"
    try:
        row = conn.execute("select %s(ts_utc) from candles_1m where market=?" % fn,
                           (market,)).fetchone()
    except sqlite3.Error:
        return None
    return _to_epoch(row[0]) if row and row[0] else None


def _fast_watermarks(conn, code, cache=None, sample=6):
    """fetch_log(마켓별 최신·최초 봉 시각, 303행)으로 워터마크를 구하고 표본 마켓으로 검증한다.

    왜 필요한가(92차 #19791 실측): `select max(ts_utc) from candles_1m` 은 PK가
    (market, ts_utc)라 **인덱스 전체 스캔**이 되어 2.4M행에서 33.6초, min 은 4.0초가 걸렸다.
    `_ts_layout_bad`의 `max(ts_utc)`·8.1초 전역 형식검사까지 합치면 회차마다 50초 이상이
    메타데이터에만 쓰여 적재·평가가 시작도 못 했다.
      · fetch_log 는 수집기가 마켓별로 기록하는 최신/최초 봉 시각이다(303행, 조회 0.00초).
      · 값이 실제 데이터와 어긋날 수 있으므로 **상위·하위 3개 + 회전 표본 6개 마켓**은
        `max(ts_utc)` per-market(PK 인덱스 seek, 0.00초)으로 **정확히 대조**한다.
      · 표본에서 fetch_log 가 실제보다 뒤처지거나 앞서면 그 정확값을 쓰고 불일치를
        research_meta(`wm_fast:CODE`)에 남긴다(틀린 워터마크로 적재를 건너뛰지 않는다).
    실패하면 None을 돌려주고 호출자는 기존 정확 경로로 폴백한다.
    """
    if not _wm_fast_enabled():
        return None
    try:
        row = conn.execute("select max(latest_kst), min(earliest_kst) from fetch_log").fetchone()
    except sqlite3.Error:
        return None
    if not row:
        return None
    mx_f, mn_f = _kst_txt_to_epoch(row[0]), _kst_txt_to_epoch(row[1])
    if mx_f is None or mn_f is None:
        return None
    try:
        tops = [r[0] for r in conn.execute(
            "select market from fetch_log order by latest_kst desc limit 3")]
        bots = [r[0] for r in conn.execute(
            "select market from fetch_log order by earliest_kst asc limit 3")]
    except sqlite3.Error:
        return None
    markets = _market_list(conn)
    rot = []
    if markets:
        off = int(_dt.datetime.now(_dt.timezone.utc).timestamp() // 60) % len(markets)
        rot = [markets[(off + i * 7) % len(markets)] for i in range(max(0, sample))]
    checked, mismatch = [], []
    ex_max, ex_min = [], []
    for m in list(dict.fromkeys(tops + rot)):
        v = _market_watermark(conn, m, "max")
        if v is not None:
            ex_max.append(v)
            checked.append(m)
            try:
                latest = conn.execute("select latest_kst from fetch_log where market=?", (m,)).fetchone()
                cand = _kst_txt_to_epoch(latest[0]) if latest else None
                if cand is not None and abs(cand - v) > 0:
                    mismatch.append({"market": m, "kind": "max", "fetch_log": cand, "db": v})
            except sqlite3.Error:
                pass
    for m in list(dict.fromkeys(bots)):
        v = _market_watermark(conn, m, "min")
        if v is not None:
            ex_min.append(v)
    mx = max([mx_f] + ex_max)
    mn = min([mn_f] + ex_min)
    if mx < mn:
        return None
    if cache is not None:
        try:
            cache.set("wm_fast:%s" % code, json.dumps({
                "method": "fetch_log+sample", "mx": mx, "mn": mn,
                "fetch_log_mx": mx_f, "fetch_log_mn": mn_f,
                "checked_markets": checked[:12], "mismatch": mismatch[:12],
                "at": _dt.datetime.now(_dt.timezone.utc).isoformat(timespec="seconds"),
            }, ensure_ascii=False))
        except Exception:
            pass
    return mn, mx


def _ts_layout_bad(conn, code, cache=None):
    """시각 문자가 '사전순 = 시간순'을 보장하는 고정 형식인지 확인한다.

    82차 트랙B #10: TEXT min/max 는 두 경우 틀린다.
      ① 형식이 섞임('T' / 공백 구분자 등) — '2026-11-24 23:00' < '2026-11-24T01:00'(공백 0x20 < 'T')
         이므로 사전순 max 가 실제보다 이르다.
      ② 파싱 불가한 값이 섞임.
    그래서 사전순을 쓰기 전에 (a) 두 끝점 파싱·순서, (b) 표의 시각 형식 검사를 한다.
      · cache(get/set) 를 주면 **전체 검사 결과를 research_meta 에 캐시**하고 이후에는
        캐시된 최대 시각 이후의 신규 봉만 검사한다(새 데이터의 형식 변경을 잡는다).
      · cache 가 없으면(읽기전용 원본 연결) 최근 3일 구간만 검사한다 — 작업 비용 상한.
    조금이라도 이상하면 True(→ 호출자는 기존 CAST 경로로 폴백)를 돌려준다. 틀린 워터마크를 만들지 않는다.
    """
    key = "wm_layout:%s" % code
    since_txt = None
    if cache is not None:
        try:
            blob = json.loads(cache.get(key) or "null") or {}
            if int(blob.get("bad") or 0) > 0:
                return True
            since_txt = blob.get("upto")
        except Exception:
            since_txt = None
    # 92차 #19791: 전역 ts 스캔(2.4M행, 8.1초 + max 33.6초)을 **마켓별 표본 검사**로 바꿈.
    #   PK가 (market, ts_utc)라 마켓을 지정하면 인덱스 seek(0.00초)이고, 형식은 수집기 한 곳이
    #   쓰므로 회전 표본으로 충분히 잡힌다. 표본에서 이상이 보이면 True(→ 기존 CAST 경로).
    bad = 0
    sample_n = 6
    markets = _market_list(conn)
    if since_txt and markets:
        off = int(_dt.datetime.now(_dt.timezone.utc).timestamp() // 60) % len(markets)
        picks = [markets[(off + i * 11) % len(markets)] for i in range(sample_n)]
        try:
            for m in picks:
                bad += int(conn.execute(
                    "select count(*) from candles_1m where market=? and ts_utc > ? and ts_utc not glob ?",
                    (m, since_txt, _TS_GLOB)).fetchone()[0] or 0)
        except sqlite3.Error:
            return True
    elif markets:
        # 캐시가 없을 때: 같은 표본 마켓의 최근 3일만 검사(마켓별 인덱스 범위).
        try:
            wm = _fast_watermarks(conn, code, None) or None
            if wm:
                mx_ep = int(wm[1])
            else:
                mx_row = conn.execute("select max(ts_utc) from candles_1m").fetchone()[0]
                mx_ep = _to_epoch(mx_row)
                if mx_ep is None:
                    return True
        except Exception:
            return True
        since_ep = int(mx_ep) - 3 * 86400
        since_s = _dt.datetime.fromtimestamp(since_ep, _dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
        try:
            for m in markets[:sample_n]:
                bad += int(conn.execute(
                    "select count(*) from candles_1m where market=? and ts_utc > ? and ts_utc not glob ?",
                    (m, since_s, _TS_GLOB)).fetchone()[0] or 0)
        except sqlite3.Error:
            return True
    else:
        return True
    if cache is not None and bad == 0:
        try:
            wm = _fast_watermarks(conn, code, cache) or None
            mx_txt = None
            if wm:
                mx_txt = _dt.datetime.fromtimestamp(wm[1], _dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
            cache.set(key, json.dumps(dict(bad=0, upto=mx_txt), ensure_ascii=False))
        except Exception:
            pass
    return bad > 0


def watermarks(conn, code, cache=None):
    """소스 1분봉의 첫/마지막 시각(epoch).

    PATCH(82차 트랙B #10): 예전에는 `CAST(strftime('%s', ts_utc) AS INTEGER)`로
    **행마다** strftime 을 호출해 200만 행을 두 번 스캔했다(콜드 6.3초/회, 회당 2회).
    ts_utc 가 TEXT 이고 형식이 고정(사전순=시간순)이면 캐스트 없이 min/max 만 읽는다.
      · 형식이 섞였거나 검사가 실패하면 **기존 CAST 경로로 폴백**한다(틀린 워터마크를 만들지 않는다).
      · 파싱한 두 값의 순서도 확인해(parse(min) ≤ parse(max)) 뒤집힘을 잡는다.
    """
    if not MARKETS[code]["ts_text"]:
        mn, mx = conn.execute("select min(ts_utc), max(ts_utc) from candles_1m").fetchone()
        return int(mn), int(mx)
    fast = _fast_watermarks(conn, code, cache)
    if fast is not None and not _ts_layout_bad(conn, code, cache):
        return int(fast[0]), int(fast[1])
    if not _ts_layout_bad(conn, code, cache):
        mn_s, mx_s = conn.execute("select min(ts_utc), max(ts_utc) from candles_1m").fetchone()
        try:
            mn_e, mx_e = _to_epoch(mn_s), _to_epoch(mx_s)
            if mn_e is not None and mx_e is not None and mn_e <= mx_e:
                return mn_e, mx_e
        except (TypeError, ValueError):
            pass
    mn, mx = conn.execute(f"select min({ts_expr(code)}), max({ts_expr(code)}) from candles_1m").fetchone()
    return int(mn), int(mx)


# 30차 P1-E: 운영 스케줄에서 KR·US 자기발전을 돌릴 때 **연구 유니버스로 적재를 제한**한다.
#   기본값은 빈 dict(전 종목)이라 기존 UP 경로는 한 글자도 바뀌지 않는다.
#   환경변수 AR_UNIVERSE_FILE = {"KR": ["005930", ...], "US": [...]} 형식의 JSON 경로.
UNIVERSE = {}


def set_universe(mapping):
    global UNIVERSE
    UNIVERSE = {str(k): set(map(str, v)) for k, v in (mapping or {}).items()}


def _load_universe_env():
    p = os.environ.get("AR_UNIVERSE_FILE")
    if not p:
        return
    try:
        with open(p, encoding="utf-8") as fh:
            set_universe(json.load(fh))
    except Exception:
        set_universe({})


_load_universe_env()


def symbols_of(conn, code):
    syms = [r[0] for r in conn.execute(f"select distinct {MARKETS[code]['key']} from candles_1m"
                                       f" order by {MARKETS[code]['key']}")]
    keep = UNIVERSE.get(code)
    return [s for s in syms if s in keep] if keep else syms


def read_rows(conn, code, key=None, lo=None, hi=None):
    """한 종목(또는 전체) 1분봉을 (dict of arrays) 로 읽는다."""
    k = MARKETS[code]["key"]
    q = f"select {k},{ts_expr(code)},open,high,low,close,volume from candles_1m"
    cond, params = [], []
    if key is not None:
        cond.append(f"{k}=?")
        params.append(key)
    if lo is not None:
        cond.append("ts_utc>=?")
        params.append(fmt_ts(code, lo))
    if hi is not None:
        cond.append("ts_utc<=?")
        params.append(fmt_ts(code, hi))
    if cond:
        q += " where " + " and ".join(cond)
    q += f" order by {k}, {ts_expr(code)}"
    rows = conn.execute(q, params).fetchall()
    if not rows:
        return {}
    keep = UNIVERSE.get(code)
    if keep and key is None:
        rows = [r for r in rows if r[0] in keep]
        if not rows:
            return {}
    a = np.array(rows, dtype=object)
    return a


def to_arrays(a):
    ts = np.array([int(x) for x in a[:, 1]], dtype=np.int64)
    o = a[:, 2].astype(np.float64)
    h = a[:, 3].astype(np.float64)
    l = a[:, 4].astype(np.float64)
    c = a[:, 5].astype(np.float64)
    v = a[:, 6].astype(np.float64)
    return dict(ts=ts, o=o, h=h, l=l, c=c, v=v, tv=c * v)


# ─────────────────────────────────────────────── 패널 적재
FEAT_COLS = 18
_DAY_OPEN_MEMO = {}     # 40차 P0-1: (code, day_i) → [(symbol, first_close)] — 청크 간 재집계 방지


def day_start_ts(code, di):
    """online_evaluator.day_tod 의 일(day_i) 경계 시각(초)."""
    return int(di) * 86400 - 32400 if code != "US" else int(di) * 86400 + 32400


def day_open_map(conn, code, lo_ts, hi_ts):
    """(종목, day_i) → 그 날 첫 봉 종가. 창 밖에서 시작한 날의 '당일 시가' 기준을 정확히 맞춘다.

    40차 P0-1: 회차 안에서 같은 날짜를 청크마다 다시 집계하지 않도록 프로세스 메모를 쓴다
    (그 날의 첫 봉은 바뀌지 않는다).
    """
    k = MARKETS[code]["key"]
    d0 = int(OE.day_tod(code, np.array([lo_ts]))[0][0])
    d1 = int(OE.day_tod(code, np.array([hi_ts]))[0][0])
    out = {}
    for di in range(d0, d1 + 1):
        memo = _DAY_OPEN_MEMO.get((code, di))
        if memo is None:
            a, b = fmt_ts(code, day_start_ts(code, di)), fmt_ts(code, day_start_ts(code, di + 1))
            memo = [(sym, float(cl)) for sym, _m, cl in conn.execute(
                f"select {k}, min(ts_utc), close from candles_1m where ts_utc>=? and ts_utc<? group by {k}",
                (a, b))]
            _DAY_OPEN_MEMO[(code, di)] = memo
        for sym, cl in memo:
            out[(sym, di)] = cl
    return out


def panel_rows(code, sym, A, lo, hi, dopen=None):
    """종목 1개의 배열에서 [lo,hi] 구간·라벨 확정 봉의 패널 행을 만든다.

    특징은 t까지의 값만(트레일링), 라벨은 t+1..t+60 (전방 60봉) → 미래 누출 없음.
    """
    cfg = OE.CFG[code]
    ts, o, h, l, c, v, tv = A["ts"], A["o"], A["h"], A["l"], A["c"], A["v"], A["tv"]
    if len(ts) < 61 + HOLD:
        return []
    out = []
    for s0, e0 in OE.segments(ts):
        Ls = e0 - s0
        # 2026-11-20 19차 수리: 122봉(60전방+60후방+1)을 넘는지가 아니라 **위치 조건**으로 판단한다.
        #   Ls=121 이면 first=60·last=60 으로 딱 1봉이 정상 계산되는데, 122 미만을 통째로 버리면
        #   그 봉이 사라졌다(실측: 청크 경계 1봉 = ADA 11-15 12:02 · CAP 11-14 23:32 · IRYS 11-11 17:02,
        #   감사 재계산 15,055 vs 적재 15,054 의 원인). 아래 first/last 로 이미 충분하다.
        if Ls < 61 + HOLD:
            continue
        lt = ts[s0:e0]
        first = 60
        last = Ls - 1 - HOLD
        if last < first:
            continue
        # [lo,hi] 교집합
        first = max(first, int(np.searchsorted(lt, lo, "left")))
        last = min(last, int(np.searchsorted(lt, hi, "right")) - 1)
        if last < first:
            continue
        ii = np.arange(first, last + 1, dtype=np.int64)
        so, sh_ = o[s0:e0], h[s0:e0]
        sl, sc, sv, stv = l[s0:e0], c[s0:e0], v[s0:e0], tv[s0:e0]
        feats, _shape = OE.compute_feats(code, lt, so, sh_, sl, sc, sv, stv, ii)
        dint, tod = OE.day_tod(code, lt[ii])
        sess = OE.sess_of(code, tod)
        base = ((sc[ii] >= cfg["noise"]) & (feats[:, 12] >= np.log1p(cfg["floor"]))
                & np.isin(sess, cfg["sess"]))
        if not base.any():
            continue
        kb = np.flatnonzero(base)
        jj = ii[kb]
        fb = feats[kb]
        ent = sc[jj]
        # 당일 시가 기준(ret_from_open, f13)은 창 시작이 하루 중간이면 어긋난다 → 정확한 날 시가로 덮어쓴다.
        if dopen:
            op = np.array([dopen.get((sym, int(d)), np.nan) for d in dint[kb]])
            ok = np.isfinite(op) & (op > 0)
            fb[ok, 13] = (ent[ok] / op[ok] - 1.0).astype(np.float32)
        hw = swv(sh_, HOLD)[jj + 1]              # h[t+1 .. t+60]
        lw = swv(sl, HOLD)[jj + 1]
        fmax = hw.max(1) / ent - 1.0
        lab = (fmax >= OE.TP).astype(np.int64)
        kt = np.where((hw >= (ent * (1 + OE.TP))[:, None]).any(1),
                      (hw >= (ent * (1 + OE.TP))[:, None]).argmax(1), 10 ** 6)
        ks = np.where((lw <= (ent * (1 - OE.SL))[:, None]).any(1),
                      (lw <= (ent * (1 - OE.SL))[:, None]).argmax(1), 10 ** 6)
        close_ret = (sc[jj + HOLD] / ent - 1.0) * 100.0
        gross = np.where(kt < ks, TP_PCT, np.where(ks < kt, SL_PCT, close_ret))
        code_d0 = np.where(kt < ks, "tp", np.where(ks < kt, "sl", "time"))
        net = gross - OE.FEE[code] * 100.0
        days = [OE.day_label(int(d)) for d in dint[kb]]
        now = now_s()
        for n, k in enumerate(kb):
            out.append((code, sym, int(ts[s0:e0][jj[n]]), days[n], int(dint[kb][n]),
                        int(tod[kb][n]), float(ent[n]),
                        *[float(x) for x in fb[n]],
                        int(lab[n]), float(net[n]), code_d0[n], float(fmax[n]),
                        PANEL_VERSION, now))
    return out


INSERT_PANEL = ("insert or ignore into " + PANEL_SRC
                + "(market,symbol,bar_ts,day,day_i,tod,price,"
                + ",".join(f"f{i}" for i in range(FEAT_COLS))
                + ",lab,net_d0,code_d0,fwd_max,panel_version,inserted_at)"
                + " values(" + ",".join("?" * (7 + FEAT_COLS + 6)) + ")")


def insert_panel(c, rows):
    if not rows:
        return 0
    before = c.total_changes
    c.executemany(INSERT_PANEL, rows)
    return c.total_changes - before


def ingest_backfill(c, conn, code, matured, deadline, log):
    """최초 1회: 종목 단위로 전 구간 패널을 만들고, 종목 진행을 체크포인트에 남긴다."""
    syms = symbols_of(conn, code)
    ck = get_ckpt(c, code, "backfill")
    start_si = int(ck["n_signal"]) if ck and ck["n_signal"] is not None else 0
    if start_si < 0 or start_si > len(syms):
        start_si = 0
    mn, _mx = watermarks(conn, code)
    dopen = day_open_map(conn, code, mn, matured)
    ins = 0
    si = start_si
    while si < len(syms):
        if time.monotonic() > deadline:
            break
        sym = syms[si]
        a = read_rows(conn, code, key=sym, lo=mn, hi=matured + FWD_BARS * 60)
        rows = panel_rows(code, sym, to_arrays(a), mn, matured, dopen) if len(a) else []
        ins += insert_panel(c, rows)
        set_ckpt(c, code, "backfill", matured, si + 1,
                 hashlib.sha1(f"{code}|bf|{si + 1}".encode()).hexdigest()[:16])
        commit_retry(c, phase="ingest", market=code)
        si += 1
        if si % 50 == 0:
            log(f"    backfill {code} {si}/{len(syms)} +{ins} {time.time() - T0:.1f}s")
    done = si >= len(syms)
    return dict(done=done, next_si=si, n_sym=len(syms), inserted=ins)


def ingest_chunk(c, conn, code, c0, c1, matured, log):
    """[c0,c1] 구간의 라벨 확정 봉을 전 종목에 대해 적재한다(원자적 커밋)."""
    lo = c0 - LOOKBACK_BARS * 60
    hi = min(c1, matured) + FWD_BARS * 60
    a = read_rows(conn, code, lo=lo, hi=hi)
    if len(a) == 0:
        return 0
    dopen = day_open_map(conn, code, c0, min(c1, matured))
    ins = 0
    keycol = [r[0] for r in a]
    pos = 0
    n = len(a)
    while pos < n:
        sym = keycol[pos]
        end = pos + 1
        while end < n and keycol[end] == sym:
            end += 1
        A = to_arrays(a[pos:end])
        ins += insert_panel(c, panel_rows(code, sym, A, c0, min(c1, matured), dopen))
        pos = end
    return ins


def ingest(c, conn, code, deadline, log):
    """체크포인트 이후 신규 봉을 적재. 반환: (완료 여부, 신규 행, 워터마크)."""
    # 82차: 워터마크 형식 검사 결과를 연구 원장(research_meta)에 캐시한다(이후 신규 봉만 검사).
    class _MetaCache:
        def get(self, k):
            return meta_get(c, code, k)

        def set(self, k, v):
            meta_set(c, code, k, v)
            c.commit()
    _mn, mx = watermarks(conn, code, cache=_MetaCache())
    matured = (mx - 3600) // 60 * 60            # 전방 60분 라벨이 확정된 마지막 봉
    if matured <= 0:
        return dict(done=True, new=0, matured=0, mx=mx)
    pck = get_ckpt(c, code, "panel")
    last = pck["last_bar_ts"] if pck and pck["last_bar_ts"] is not None else None
    total_new = 0
    if last is None:
        r = ingest_backfill(c, conn, code, matured, deadline, log)
        total_new += r["inserted"]
        if not r["done"]:
            return dict(done=False, new=total_new, matured=matured, mx=mx,
                        next_si=r["next_si"], n_sym=r["n_sym"])
        set_ckpt(c, code, "panel", matured,
                 c.execute("select count(*) from research_panel where market=?", (code,)).fetchone()[0],
                 hashlib.sha1(f"{code}|p|{matured}".encode()).hexdigest()[:16])
        set_ckpt(c, code, "backfill", matured, r["n_sym"], hashlib.sha1(f"{code}|bd".encode()).hexdigest()[:16])
        commit_retry(c, phase="ingest", market=code)
        last = matured
        log(f"    backfill 완료 {code}: 신규 {total_new}행 → panel 체크포인트 {matured}")
    if matured <= last:
        ck = get_ckpt(c, code, "panel")
        ntot = c.execute("select count(*) from research_panel where market=?", (code,)).fetchone()[0]
        if not ck or ck["last_bar_ts"] != last or ck["n_signal"] != ntot:
            set_ckpt(c, code, "panel", last, ntot,
                     hashlib.sha1(f"{code}|p|{last}|{ntot}".encode()).hexdigest()[:16])
            commit_retry(c, phase="ingest", market=code)
        return dict(done=True, new=total_new, matured=matured, mx=mx)
    cur0 = last + 60
    # 40차 P0-1: 청크마다 count(*) (1.6초) 를 다시 돌리지 않는다 — 삽입 건수를 누적한다.
    ntot = c.execute("select count(*) from research_panel where market=?", (code,)).fetchone()[0]
    # 2026-11-30 P122(D2): 주말·휴장처럼 **봉이 아예 없는 구간**을 3분 청크로 한 칸씩 기어가면
    #   빈 청크당 1.5~2.6초(조회+커밋)가 들어 68시간 공백 하나가 1,300청크·40분이 된다.
    #   인덱스가 있으면 `min(ts_utc)` 로 다음 봉을 0.001초에 알아 그 앞까지 커서를 건너뛴다
    #   (적재 의미는 같다: 그 구간에 넣을 봉이 없다).
    # TEXT timestamps: do not infer empty ranges or advance the cursor by
    # index name alone. Keep normal chunk ingest until native layout parity
    # and indexed/unindexed whole-panel replay are established.
    skip_ready = not MARKETS[code]["ts_text"] and _ts_index_ready(conn)
    gaps = []
    while cur0 <= matured:
        if time.monotonic() > deadline:
            return dict(done=False, new=total_new, matured=matured, mx=mx, resume_at=cur0,
                        gaps_skipped=gaps)
        # 제88차 통합: 적재 청크 30분 → 10분. 실측상 30분 청크는 55초가 걸려 엔진 예산(30초·상한 38초)을
        #   넘겨 매 회차 partial 로 끝나고 체크포인트가 전진하지 못했다(09:08 이후 평가 정지의 원인).
        #   10분 청크는 약 18초로 끝나 회차마다 최소 1청크가 전진한다. 로직·기준·임계값은 그대로다.
        cur1 = min(cur0 + INGEST_CHUNK_SEC - 60, matured)
        if skip_ready:
            nb = next_bar_ts(conn, code, cur0)
            if nb is None:
                jump = matured
            elif int(nb) - 60 > cur1:
                jump = min(matured, ((int(nb) - 60) // 60) * 60)
            else:
                jump = cur1
            if jump > cur1:
                set_ckpt(c, code, "panel", jump, ntot,
                         hashlib.sha1(f"{code}|p|{jump}|{ntot}".encode()).hexdigest()[:16])
                commit_retry(c, phase="ingest_gap", market=code)
                if len(gaps) < 20:
                    gaps.append(dict(from_ts=cur0, to_ts=jump, sec=int(jump - cur0), rows=0,
                                     how="no_bar_in_range(min_ts)"))
                cur0 = jump + 60
                continue
        n = ingest_chunk(c, conn, code, cur0, cur1, matured, log)
        total_new += n
        ntot += n
        set_ckpt(c, code, "panel", cur1, ntot,
                 hashlib.sha1(f"{code}|p|{cur1}|{ntot}".encode()).hexdigest()[:16])
        commit_retry(c, phase="ingest", market=code)
        cur0 = cur1 + 60
    return dict(done=True, new=total_new, matured=matured, mx=mx, gaps_skipped=gaps)


# ─────────────────────────────────────────────── 개발기간/홀드아웃 고정
def day_stats(c, code):
    # 40차 P0-1: 회차(프로세스) 안에서 패널은 ingest 이후 변하지 않는다 — 같은 집계를 3번(6.6초×3)
    # 다시 돌리지 않도록 프로세스 수준 메모를 쓴다. run_one 시작에서 clear 한다.
    memo = _DAY_STATS_MEMO.get(code)
    if memo is not None:
        return memo
    rows = c.execute("select day_i, day, count(*) from research_panel where market=?"
                     " group by day_i, day order by day_i", (code,)).fetchall()
    _DAY_STATS_MEMO[code] = rows
    return rows


def day_stats_clear(code=None):
    """패널을 바꿔 쓰는 작업 뒤에는 반드시 호출한다(캐시 무효화)."""
    if code is None:
        _DAY_STATS_MEMO.clear()
    else:
        _DAY_STATS_MEMO.pop(code, None)


def matured_days(c, code):
    """라벨(전방 60분)이 확정된 거래일만 [(day_i, day, rows)].

    진행 중인 마지막 날(수집 중)은 제외하고, **패널 체크포인트가 그 날의 끝(다음 날 00:00)을
    이미 지난 날**만 인정한다 — 재패널 도중 반쯤 적재된 날을 DEV/HOLD로 잡는 사고를 막는다.
    """
    days = [d for d in day_stats(c, code) if d[2] >= MIN_DAY_ROWS]
    if days:
        _mn, mx = watermarks(op_conn(code), code)
        cur_day = int(OE.day_tod(code, np.array([mx]))[0][0])
        days = [d for d in days if d[0] < cur_day]
    ck = get_ckpt(c, code, "panel")
    if ck and ck["last_bar_ts"]:
        ck_ts = int(ck["last_bar_ts"])
        days = [d for d in days if day_start_ts(code, d[0]) + 86400 <= ck_ts]
    return days


def _record_holdout_cycle(c, code, hold_days, previous=None):
    """홀드아웃으로 쓴 구간을 research_meta 에 남긴다(같은 날을 두 번 OOS 로 쓰지 않기 위한 장부)."""
    hist = []
    raw = meta_get(c, code, "holdout_history")
    if raw:
        try:
            hist = json.loads(raw)
        except Exception:
            hist = []
    wins = []
    if previous and previous[0] and previous[1]:
        wins.append([previous[0], previous[1]])
    wins.append([hold_days[0][1], hold_days[-1][1]])
    for win in wins:
        if win not in hist:
            hist.append(win)
    meta_set(c, code, "holdout_history", json.dumps(hist, ensure_ascii=False))
    return hist


def _write_split(c, code, dev_days, hold_days, cycle, previous_hold=None):
    meta_set(c, code, "split_version", SPLIT_VERSION)
    meta_set(c, code, "dev_start", dev_days[0][1])
    meta_set(c, code, "dev_end", dev_days[-1][1])
    meta_set(c, code, "hold_start", hold_days[0][1])
    meta_set(c, code, "hold_end", hold_days[-1][1])
    meta_set(c, code, "split_frozen_at", now_s())
    meta_set(c, code, "dev_day_i_start", dev_days[0][0])
    meta_set(c, code, "dev_day_i_end", dev_days[-1][0])
    meta_set(c, code, "hold_day_i_start", hold_days[0][0])
    meta_set(c, code, "hold_day_i_end", hold_days[-1][0])
    meta_set(c, code, "split_cycle", cycle)
    return _record_holdout_cycle(c, code, hold_days, previous=previous_hold)


def init_split(c, code, log, force=False, days=None):
    """개발기간/홀드아웃을 고정한다(최초 1회 + `--new-cycle` 강제 재분할)."""
    if not force and meta_get(c, code, "split_version"):
        return dict(dev_start=meta_get(c, code, "dev_start"), dev_end=meta_get(c, code, "dev_end"),
                    hold_start=meta_get(c, code, "hold_start"), hold_end=meta_get(c, code, "hold_end"),
                    frozen_at=meta_get(c, code, "split_frozen_at"),
                    split_version=meta_get(c, code, "split_version"),
                    dev_day_i_start=int(meta_get(c, code, "dev_day_i_start", 0)),
                    dev_day_i_end=int(meta_get(c, code, "dev_day_i_end", 0)),
                    hold_day_i_start=int(meta_get(c, code, "hold_day_i_start", 0)),
                    hold_day_i_end=int(meta_get(c, code, "hold_day_i_end", 0)),
                    split_cycle=int(meta_get(c, code, "split_cycle", 0) or 0))
    days = days if days is not None else matured_days(c, code)
    if len(days) < MIN_DEV_DAYS + 1:
        return None
    n = len(days)
    n_hold = HOLD_DAYS_PREF if n >= 5 else 1
    dev_days, hold_days = days[:n - n_hold], days[n - n_hold:]
    if len(dev_days) < MIN_DEV_DAYS:
        return None
    cycle = int(meta_get(c, code, "split_cycle") or 0) + 1
    prev_hold = [meta_get(c, code, "hold_start"), meta_get(c, code, "hold_end")]
    # 홀드아웃으로 **실제 평가된 적 없는** 구간은 이력에 남기지 않는다(빈 장부를 '사용됨'으로 오해하지 않게).
    if not c.execute("select count(*) from holdout_ledger where market=?", (code,)).fetchone()[0]:
        prev_hold = None
    c.execute("BEGIN IMMEDIATE")
    try:
        _write_split(c, code, dev_days, hold_days, cycle, previous_hold=prev_hold)
        commit_retry(c, phase="ingest", market=code)
    except Exception:
        c.execute("ROLLBACK")
        raise
    out = dict(dev_start=dev_days[0][1], dev_end=dev_days[-1][1],
               hold_start=hold_days[0][1], hold_end=hold_days[-1][1],
               dev_day_i_start=dev_days[0][0], dev_day_i_end=dev_days[-1][0],
               hold_day_i_start=hold_days[0][0], hold_day_i_end=hold_days[-1][0],
               split_cycle=cycle,
               split_version=SPLIT_VERSION, frozen_at=now_s(), forced=force)
    log(f"    분할 고정 {code}: DEV {out['dev_start']}~{out['dev_end']} ({len(dev_days)}일) / "
        f"HOLD {out['hold_start']}~{out['hold_end']} ({len(hold_days)}일)")
    return out


# ─────────────────────────────────────────────── 국면 자동 갱신(학습 순환 개방)
def maybe_roll_split(c, code, log):
    """완결 거래일이 쌓이면 DEV/HOLD 국면을 **자동으로** 연다(2026-11-20 18차).

    왜: 분할을 한 번 고정하면 그 뒤로 쌓이는 표본이 DEV 에 들어오지 않아 매 회차 같은 272개를
    같은 데이터로 다시 재고 같은 결론만 남겼다(실측: 5회차 지표 서명 동일, 7,617분 백필도 미반영).

    어떻게(엄격성은 그대로)
      · DEV = **확장 창**: 처음 시작일 ~ 새 홀드아웃 직전일까지 전부. 오래된 표본을 버리지 않는다.
      · 새 HOLD = **이전 홀드아웃 종료일 이후에 완결된 날만**(최근 1~2일) → 평가 시점에 한 번도
        본 적 없는 OOS. 겹치는 날은 홀드아웃으로 다시 쓰지 않는다(`holdout_history`).
      · 게이트(GATE)·Bonferroni·'규칙당 홀드아웃 1회 평가' 규칙은 손대지 않는다.
      · 한 번 DEV 로 편입된 날은 나중에 HOLD 로 돌아가지 않는다(미래→과거 누출 금지).
    """
    if not meta_get(c, code, "split_version"):
        return None
    h1 = int(meta_get(c, code, "hold_day_i_end", 0) or 0)
    days = matured_days(c, code)
    if not days:
        return None
    new_days = [d for d in days if d[0] > h1]
    if len(new_days) < ROLL_MIN_NEW_DAYS:
        return None
    n = len(days)
    n_hold = max(1, min(HOLD_DAYS_PREF, len(new_days))) if n >= 5 else 1
    dev_days, hold_days = days[:n - n_hold], days[n - n_hold:]
    if len(dev_days) < MIN_DEV_DAYS or hold_days[0][0] <= h1:
        return None
    cycle = int(meta_get(c, code, "split_cycle") or 0) + 1
    prev_hold = [meta_get(c, code, "hold_start"), meta_get(c, code, "hold_end")]
    c.execute("BEGIN IMMEDIATE")
    try:
        _write_split(c, code, dev_days, hold_days, cycle, previous_hold=prev_hold)
        commit_retry(c, phase="ingest", market=code)
    except Exception:
        c.execute("ROLLBACK")
        raise
    out = dict(dev_start=dev_days[0][1], dev_end=dev_days[-1][1],
               hold_start=hold_days[0][1], hold_end=hold_days[-1][1],
               dev_days=len(dev_days), hold_days=len(hold_days), split_cycle=cycle,
               new_days=[d[1] for d in new_days])
    log(f"    국면 자동 갱신 {code}: DEV {out['dev_start']}~{out['dev_end']} ({len(dev_days)}일) / "
        f"HOLD {out['hold_start']}~{out['hold_end']} ({len(hold_days)}일) ← 새 완결일 {out['new_days']}")
    return out


# ─────────────────────────────────────────────── 가설 격자
ANCHORS = ["ret5_1", "ret5_2", "zret5_2", "zvol_25", "volr_3", "pct_917"]
CONTEXTS = ["vcon_10", "vcon_12", "dh_1", "dh_2", "upf_7", "tv5_10", "tv5_20",
            "prior15_0", "prior15_pos", "ret60_3", "rfo_10", "rp_8", "zret15_1", "ret15_05"]
STRUCTURAL = ["vcon_10", "dh_1", "upf_7", "tv5_10", "prior15_0", "ret60_3", "rfo_10", "rp_8"]

COND = {
    # 모멘텀(1차) — compute_feats 열: 0 ret5, 1 ret15, 3 ret60, 4 z_ret5, 5 z_ret15,
    # 6 pct(5분수익 12개 중 순위), 7 vol_ratio(거래대금/중앙값), 8 z_vol
    "ret5_1": (0, ">=", 0.01, "5분 +1%"),
    "ret5_2": (0, ">=", 0.02, "5분 +2%"),
    "zret5_2": (4, ">=", 2.0, "5분수익 Z≥2"),
    "zvol_25": (8, ">=", 2.5, "거래대금 Z≥2.5"),
    "volr_3": (7, ">=", 3.0, "거래대금 3배"),
    "pct_917": (6, ">=", 0.917, "5분수익 상위 1/12"),
    # 변동성·위치·유동성 문맥(2차)
    "vcon_10": (9, "<=", 1.0, "변동성 수축(ATR5/60≤1.0)"),
    "vcon_12": (9, "<=", 1.2, "변동성 수축(≤1.2)"),
    "dh_1": (11, ">=", -0.01, "60분 고점 -1% 이내"),
    "dh_2": (11, ">=", -0.02, "60분 고점 -2% 이내"),
    "upf_7": (14, ">=", 0.7, "10봉 중 양봉 70%"),
    "tv5_10": (15, ">=", 0.10, "5분 거래대금 비중≥10%"),
    "tv5_20": (15, ">=", 0.20, "5분 거래대금 비중≥20%"),
    "prior15_0": (16, "<=", 0.0, "직전 15분 횡보(≤0)"),
    "prior15_pos": (16, ">=", 0.0, "직전 15분 상승"),
    "ret60_3": (3, "<=", 0.03, "60분 선행상승 ≤3%"),
    "rfo_10": (13, "<=", 0.10, "당일 상승 ≤10%"),
    "rp_8": (10, ">=", 0.8, "60분 레인지 상단 20%"),
    "zret15_1": (5, ">=", 1.0, "15분수익 Z≥1"),
    "ret15_05": (1, ">=", 0.005, "15분 +0.5%"),
}


def build_grid():
    g = [[a] for a in ANCHORS] + [[c] for c in CONTEXTS]
    g += [[a, c] for a in ANCHORS for c in CONTEXTS]
    g += [[a, c1, c2] for a in ANCHORS for c1, c2 in itertools.combinations(STRUCTURAL, 2)]
    return [sorted(x) for x in g]


GRID = build_grid()
GRID_HASH = hashlib.sha1(json.dumps(GRID, sort_keys=True).encode()).hexdigest()[:16]


def cond_mask(cname, F):
    col, op, thr, _ = COND[cname]
    x = F[:, col]
    return (x >= thr) if op == ">=" else (x <= thr)      # NaN 비교는 False → 자동 제외


# ─────────────────────────────────────────────── 온라인 FIFO/쿨다운 선택(평가기와 동일)
def fifo_select(rows, day, ts, sym, budget=BUDGET_PER_DAY, cd=COOLDOWN_SEC):
    out, hist, cur, used = [], {}, None, 0
    for i in rows:
        d = day[i]
        if d != cur:
            cur, used = d, 0
        if used >= budget:
            continue
        s, t = sym[i], ts[i]
        h = hist.get(s)
        if h is not None and t - h[-1] < cd:
            continue
        if h is None:
            hist[s] = [t]
        else:
            h.append(t)
        out.append(i)
        used += 1
    return out


def metrics(sel, lab, net, day, n_days):
    n = len(sel)
    if n == 0:
        return dict(n_sel=0, per_day=0.0, precision=None, mean_net=None, median_net=None,
                    win=None, n_days_sel=0, n_days_pos=0, tp=0)
    s = np.asarray(sel)
    ls, ns, ds = lab[s], net[s], day[s]
    dsel, dnet = np.unique(ds, return_inverse=True)
    per_day_means = np.array([ns[dnet == k].mean() for k in range(len(dsel))])
    return dict(n_sel=int(n), per_day=round(n / max(n_days, 1), 2),
                tp=int(ls.sum()), precision=round(float(ls.mean()), 4),
                mean_net=round(float(ns.mean()), 4),
                median_net=round(float(np.median(ns)), 4),
                win=round(float((ns > 0).mean()), 4),
                n_days_sel=int(len(dsel)),
                n_days_pos=int((per_day_means > 0).sum()))


BINOM_METHOD = "exact_onesided"      # 2026-11-19 P0-1 수정 후 방법 태그(원장에 남긴다)


def binom_p_normal(k, n, p0):
    """(구현 보존) 정규근사 단측 p값 — 2026-11-19 P0-1 이전 auto_researcher가 쓰던 식.

    z = (k/n - p0) / sqrt(p0(1-p0)/n), p = 0.5*erfc(z/sqrt2).
    기대건수 n*p0가 작은 꼬리에서는 p값을 실제보다 수백 배 작게 만든다 → 비교·감사용으로만 남긴다.
    """
    if n <= 0:
        return 1.0
    p = k / n
    se = math.sqrt(max(p0 * (1 - p0) / n, 1e-12))
    z = (p - p0) / se
    return 0.5 * math.erfc(z / math.sqrt(2))


def _log_binom_pmf(j, n, p0):
    return (math.lgamma(n + 1) - math.lgamma(j + 1) - math.lgamma(n - j + 1)
            + j * math.log(p0) + (n - j) * math.log1p(-p0))


def binom_p(k, n, p0):
    """단측 **정확** 이항검정 p값 = P(X >= k | n, p0) = sum_{j=k}^{n} C(n,j) p0^j (1-p0)^(n-j).

    2026-11-19 GPT 15차 P0-1 수정: 이전 함수는 정규근사였다. p0=4.66%, n=14(기대 양성
    0.65건)에서는 정규근사 꼬리가 실제보다 극단적으로 작아진다(CFECAB 5/14: 근사
    1.77e-8 vs 정확 3.09e-4). 자동연구의 표본은 일 수십 건 규모이므로 근사를 쓰지 않는다.
    log 공간 합(overflow 방지)으로 계산하고 0~1로 자른다.
    """
    try:
        k = int(k)
        n = int(n)
        p0 = float(p0)
    except (TypeError, ValueError):
        return 1.0
    if n <= 0 or k <= 0:
        return 1.0                      # k<=0 이면 전체 확률
    if k > n:
        return 0.0
    if not math.isfinite(p0) or p0 <= 0.0:
        return 0.0                      # p0=0 이면 양성이 나올 수 없다
    if p0 >= 1.0:
        return 1.0
    mx = max(_log_binom_pmf(j, n, p0) for j in range(k, n + 1))
    acc = math.fsum(math.exp(_log_binom_pmf(j, n, p0) - mx) for j in range(k, n + 1))
    return min(1.0, max(0.0, math.exp(mx) * acc))


# ── A183: DEV 내용 해시의 **일 단위 증분** ────────────────────────────────────────────
#   증상(실측): 12-07 05:12 국면이 굴러 DEV 구간이 바뀌자 `dev_content_hash` 가 새 캐시 키로
#   DEV 251,384행을 **전부 파이썬으로 가져와** numpy 배열 + sha1 을 만들었다. 격리 사본에서 이 한
#   단계가 44.1초(찬 캐시)였고, 유지보수 회차 엔진 예산 26초를 혼자 넘겨 감시자가 회차를 끊었다.
#   캐시는 해시가 **끝난 뒤에만** 저장되므로, 끊긴 회차는 다음 회차에도 같은 44초를 다시 썼다
#   (06:38 이 그 상태 — run_key·stages 조차 남지 않은 'invisible round'의 정체).
#   수리: 해시를 (시장, 날) 단위 digest 로 나눠 계산하고 **날마다 커밋**한다. 다음 회차는 끝난 날을
#   건너뛰고 남은 날만 계산한다(증분 cursor). 값 변화 감지는 날별 지문(fp)으로 유지한다.
DEVHASH_SCHEMA = """
CREATE TABLE IF NOT EXISTS dev_day_hash(
  market        TEXT NOT NULL,
  day_i         INTEGER NOT NULL,
  panel_version TEXT NOT NULL,
  day           TEXT,
  n_rows        INTEGER,
  fp            TEXT,             -- 그 날의 SQL 지문(행수·합계) — 값 변화 감지
  content       TEXT,             -- 그 날 행 내용 sha1(정렬 고정)
  symbols_json  TEXT,             -- 그 날 종목 목록(합집합으로 전체 symbols 계산)
  n_symbols     INTEGER,
  computed_at   TEXT,
  PRIMARY KEY(market, day_i, panel_version)
)
"""


class DevHashPartial(Exception):
    """A183: 예산 안에 DEV 전 날짜 해시를 끝내지 못했다 — 끝난 날은 저장됐고 다음 회차가 이어한다."""

    def __init__(self, done, total, sec):
        super().__init__("dev_hash_partial %d/%d (%.1fs)" % (done, total, sec))
        self.done = int(done)
        self.total = int(total)
        self.sec = float(sec)


def _devhash_tables(c):
    try:
        c.execute(DEVHASH_SCHEMA)
        c.commit()
    except sqlite3.Error:
        pass


def _day_fp(c, code, day_i):
    sums = ", ".join("coalesce(round(sum(f%d),3),0)" % i for i in range(FEAT_COLS))
    row = c.execute(
        "select count(*), coalesce(max(bar_ts),0), coalesce(sum(bar_ts),0), coalesce(sum(lab),0),"
        " coalesce(round(sum(net_d0),3),0), " + sums + " from research_panel"
        " where market=? and day_i=? and lab>=0", (code, day_i)).fetchone()
    return "|".join(str(x) for x in row), int(row[0] or 0)


def _day_content(c, code, day_i):
    cols = ",".join("f%d" % i for i in range(FEAT_COLS))
    rows = c.execute("select bar_ts," + cols + ",lab,net_d0,symbol from research_panel"
                     " where market=? and day_i=? and lab>=0 order by bar_ts, symbol",
                     (code, day_i)).fetchall()
    h = hashlib.sha1()
    syms = set()
    if rows:
        num = np.array([r[:21] for r in rows], dtype=np.float64)
        h.update(num.tobytes())
        syms = {str(r[21]) for r in rows}
        h.update("|".join(str(r[21]) for r in rows).encode())
    return (hashlib.sha1(h.digest()).hexdigest()[:16], sorted(syms), len(rows))


def dev_content_hash(c, code, d0, d1, deadline=None):
    """DEV 패널 **내용** 해시 — 행 수가 같아도 값이 달라지면 달라진다(입력 식별자).

    A183: (시장, 날) 단위 digest 표(`dev_day_hash`)를 쓴다. 날마다 커밋하므로 회차가 예산에
    끊겨도 끝난 날은 남고, 다음 회차는 남은 날만 계산한다. `deadline` 을 주면 그 시각을 넘기기
    전에 멈추고 `DevHashPartial` 로 알린다(부분 해시를 run_key 로 쓰지 않는다).
    """
    _devhash_tables(c)
    t0 = time.monotonic()
    days = c.execute("select day_i, day, count(*) from research_panel"
                     " where market=? and day_i>=? and day_i<=? and lab>=0"
                     " group by day_i order by day_i", (code, d0, d1)).fetchall()
    parts, syms, n_total, done = [], set(), 0, 0
    max_day = 0.0
    for day_i, day, n_rows in days:
        # A183: 날 하나가 오래 걸릴 수 있으므로 **다음 날을 시작해도 마감 전에 끝날지**를 먼저 본다.
        #   (12-07 06:38 실측: 이 검사가 없어 회차 전체 예산을 넘긴 채 끝났다.)
        if deadline is not None and time.monotonic() + max_day * 1.15 > deadline:
            raise DevHashPartial(done, len(days), time.monotonic() - t0)
        _t_day = time.monotonic()
        fp, n = _day_fp(c, code, day_i)
        row = c.execute("select n_rows, fp, content, symbols_json, n_symbols from dev_day_hash"
                        " where market=? and day_i=? and panel_version=?",
                        (code, day_i, PANEL_VERSION)).fetchone()
        if row and int(row[0] or 0) == n and row[1] == fp and row[2]:
            content = row[2]
            try:
                syms.update(json.loads(row[3]) if row[3] else [])
            except Exception:
                pass
        else:
            if deadline is not None and time.monotonic() > deadline:
                raise DevHashPartial(done, len(days), time.monotonic() - t0)
            content, dsyms, _n = _day_content(c, code, day_i)
            syms.update(dsyms)
            try:
                c.execute("insert into dev_day_hash(market,day_i,panel_version,day,n_rows,fp,content,"
                          "symbols_json,n_symbols,computed_at) values(?,?,?,?,?,?,?,?,?,?)"
                          " on conflict(market,day_i,panel_version) do update set day=excluded.day,"
                          " n_rows=excluded.n_rows, fp=excluded.fp, content=excluded.content,"
                          " symbols_json=excluded.symbols_json, n_symbols=excluded.n_symbols,"
                          " computed_at=excluded.computed_at",
                          (code, day_i, PANEL_VERSION, day, n, fp, content,
                           json.dumps(dsyms, ensure_ascii=False), len(dsyms), now_s()))
                c.commit()          # 날마다 확정 — 강제중단에도 이 날은 다시 계산하지 않는다
            except sqlite3.Error:
                pass
        n_total += n
        done += 1
        max_day = max(max_day, time.monotonic() - _t_day)
        parts.append("%s:%s:%s" % (day_i, n, content))
    content_all = hashlib.sha1("|".join(parts).encode()).hexdigest()[:16]
    return dict(n_rows=n_total, n_symbols=len(syms), content=content_all,
                symbols=hashlib.sha1(",".join(sorted(syms)).encode()).hexdigest()[:8],
                cached=False, days=len(days), day_parts=len(parts),
                sec=round(time.monotonic() - t0, 2))


# ── 41차 P1-B: 입력 지문 **2계층** ─────────────────────────────────────────────
#   Layer 1(빠른 지문, 매 회차): `dev_content_hash` 의 SQL 지문(행수·시각합·라벨·특징합) — 0.07초.
#     합계 기반이라 **총합이 같고 개별 값이 다른 변형**은 원리적으로 놓칠 수 있다(41차 실측 확인).
#   Layer 2(전 행 지문, 매 회차): `dev_digest` — DEV 구간 **모든 행**의 64bit 혼합값을 행 단위로
#     계산해 XOR·합으로 묶는다. PK(market,symbol,bar_ts)가 유일하므로 다중집합 손실이 없고,
#     순서와 무관해 ORDER BY 없이 0.35~0.5초에 끝난다(실측 95,516행 0.48초).
#   정책: Layer 2 는 매 회차 계산한다(캐시를 신뢰하지 않는다). 저장된 지문과 다르면 그 입력은
#     **변형된 것**으로 보고 `dev_hash` 캐시를 무효화한 뒤 전 행 해시로 run_key 를 다시 만든다.
_DIGEST_CONST = None
INPUT_DIGEST_LOCK = "input_digest"
DIGEST_ALGO = "rowmix64/2"      # 알고리즘 버전 — 다르면 비교 대신 교체(업그레이드 직후 거짓 경보 금지)


def _digest_const():
    global _DIGEST_CONST
    if _DIGEST_CONST is None:
        vals = [0x9E3779B97F4A7C15, 0xC2B2AE3D27D4EB4F, 0x165667B19E3779F9, 0x85EBCA77C2B2AE63,
                0x9E3779B185EBCA87, 0xC2B2AE3D27D4EB4F, 0x27D4EB2F165667C5, 0x165667B19E3779F9,
                0xD6E8FEB86659FD93, 0xA0761D6478BD642F, 0xE7037ED1A0B428DB, 0x8EBC6AF09C88C6E3,
                0x589965CC75374CC3, 0x1D8E4E27C47D124F, 0xEB44ACCAB455D165, 0x2545F4914F6CDD1D,
                0x9E3779B97F4A7C15, 0xC2B2AE3D27D4EB4F, 0x165667B19E3779F9, 0x85EBCA77C2B2AE63,
                0x9E3779B185EBCA87]
        _DIGEST_CONST = np.array(vals, dtype=np.uint64)
    return _DIGEST_CONST


def dev_digest(c, code, d0, d1):
    """DEV 구간 **전 행** 지문(41차 P1-B Layer 2) — 행 교체·값 변형·총합 보존 변형까지 잡는다.

    · 대상: `lab>=0` (라벨 확정) DEV 행 전체 — bar_ts·특징18·라벨·비용후순익·종목.
    · 행 혼합: float 비트패턴 × 열별 홀수 상수 → xor-shift → 곱 → xor-shift.
    · 결합: 행 혼합값의 XOR 과 64bit 합, 그리고 행 수(다중집합 손실 방지).
    · 정렬을 쓰지 않는다(순서 무관) — 110k행에서도 0.4~0.5초.
    """
    t0 = time.monotonic()
    cols = ",".join(f"f{i}" for i in range(FEAT_COLS))
    rows = c.execute(f"select bar_ts,{cols},lab,net_d0,symbol from research_panel"
                     f" where market=? and day_i>=? and day_i<=? and lab>=0",
                     (code, int(d0), int(d1))).fetchall()
    n = len(rows)
    if n == 0:
        return dict(n_rows=0, n_symbols=0, digest="0000000000000000", sec=round(time.monotonic() - t0, 3),
                    mode="full_all_rows", basis="lab>=0 DEV 전 행")
    num = np.array([r[:21] for r in rows], dtype=np.float64)
    syms = np.array([r[21] for r in rows], dtype=object)
    uniq, inv = np.unique(syms, return_inverse=True)
    bits = np.ascontiguousarray(num).view(np.uint64)
    # 행 해시 = 종목에서 출발해 21개 값열을 **순차적으로** 섞는다(비선형 F(sym, ts, 값)).
    #   XOR/합 집계는 행 순열에 무관하므로, 종목을 행 밖에서 XOR 하면 '두 행의 값 맞바꿈'이
    #   사라진다(41차 실측). 종목을 섞기 **안**에 두어야 F 가 (종목)·(값)으로 분리되지 않는다.
    const = _digest_const()
    h = ((inv.astype(np.uint64) + np.uint64(1)) * np.uint64(0x9E3779B97F4A7C15)
         ^ np.uint64(0xCBF29CE484222325))
    for _c in range(bits.shape[1]):
        h ^= bits[:, _c] * const[_c]
        h *= np.uint64(0x100000001B3)
        h ^= h >> np.uint64(27)
    rowh = h
    d = int(np.bitwise_xor.reduce(rowh)) ^ int(rowh.sum(dtype=np.uint64))
    return dict(n_rows=n, n_symbols=int(len(uniq)), digest="%016x" % d,
                sec=round(time.monotonic() - t0, 3), mode="full_all_rows", basis="lab>=0 DEV 전 행")


def _input_digest_key(code, d0, d1):
    return "%s:%s:%s:%s" % (INPUT_DIGEST_LOCK, code, d0, d1)


def input_digest_stored(c, code, d0, d1):
    raw = meta_get(c, code, _input_digest_key(code, d0, d1))
    if not raw:
        return None
    try:
        d = json.loads(raw)
        return d if isinstance(d, dict) else None
    except Exception:
        return None


def input_digest_store(c, code, d0, d1, digest, run_key, n_rows, extra=None):
    rec = dict(digest=digest, run_key=run_key, n_rows=n_rows, at=now_s(), algo=DIGEST_ALGO,
               basis="lab>=0 DEV 전 행(행별 비선형 혼합 → XOR+64bit 합+행수)")
    if extra:
        rec.update(extra)
    try:
        meta_set(c, code, _input_digest_key(code, d0, d1), json.dumps(rec, ensure_ascii=False))
        c.commit()
    except sqlite3.Error:
        pass
    return rec


def invalidate_dev_hash_cache(c, code, d0, d1):
    """빠른 지문 캐시(dev_hash)를 지운다 — 전 행 지문 불일치가 확인됐을 때만 부른다."""
    try:
        c.execute("delete from research_meta where market=? and key=?",
                  (code, "dev_hash:%s:%s:%s:%s" % (code, d0, d1, PANEL_VERSION)))
        c.commit()
        return True
    except sqlite3.Error:
        return False


def dev_sig_of(c, code, split, use_cache=True, deadline=None):
    """이번 DEV 의 입력 식별자(run_key)를 **싸게** 계산한다 — dev_content_hash SQL 지문.

    94차 #20171 2항: 예전에는 이 계산이 `MIN_EVAL_SEC` 예산 게이트 **뒤**에 있어서,
    DEV 입력이 지난 회차와 같은(= 재평가가 필요 없는) 회차도 예산이 모자라면 `budget_stop` 으로
    남았다. 그러면 ① `no_new_data`(정상 대기)와 `budget_stop`(평가 미완)이 기록에서 섞이고
    ② 회차마다 30~50초를 다시 쓰며 ③ 어떤 회차는 timeout_guard 로 체크포인트를 run_key 없이
    덮었다. 그래서 서명을 먼저 재고 **재평가가 필요한 회차만** 예산을 요구한다.

    비용(실측): 지문 SQL 이 따뜻한 페이지 캐시에서 2~4초, 찬 캐시에서 7~14초였다.
    그래서 결과를 `research_meta` 에 캐시하되 **DEV 구간(day_i 범위)에 새 행이 들어오지 않았을 때만**
    재사용한다(`bar_ts > 직전 DEV 최대 bar_ts` 건수 = 0, 인덱스 조회라 수 ms).
    DEV 구간 밖(홀드아웃·당일) 적재로는 서명이 바뀌지 않으므로 이 조건으로 충분하다.
    """
    d0 = int(split.get("dev_day_i_start") or meta_get(c, code, "dev_day_i_start", 0))
    d1 = int(split.get("dev_day_i_end") or meta_get(c, code, "dev_day_i_end", 0))
    ckey = "dev_sig_precheck:%s:%s:%s:%s" % (code, d0, d1, PANEL_VERSION)
    if use_cache:
        try:
            prev = json.loads(meta_get(c, code, ckey) or "null")
        except Exception:
            prev = None
        if isinstance(prev, dict) and prev.get("data_sig") and prev.get("dh"):
            try:
                new_dev_rows = int(c.execute(
                    "select count(*) from research_panel where market=? and day_i>=? and day_i<=? and bar_ts>?",
                    (code, d0, d1, int(prev.get("dev_max_ts") or 0))).fetchone()[0])
            except sqlite3.Error:
                new_dev_rows = 1                      # 확인 불가면 재사용하지 않는다(안전)
            if new_dev_rows == 0:
                return dict(d0=d0, d1=d1, dh=prev["dh"], data_sig=prev["data_sig"],
                            input_snapshot_id=prev["snap"], cached_precheck=True,
                            eval_pending=_sig_eval_pending(c, prev["data_sig"]),
                            prev_status=_sig_prev_status(c, prev["data_sig"]))
    dh = dev_content_hash(c, code, d0, d1, deadline=deadline)
    label_def = f"lab=+{TP_PCT:.0f}%/-{abs(SL_PCT):.0f}%|hold={HOLD}min|net_d0"
    sig = hashlib.sha1("|".join([
        PANEL_VERSION, GRID_VERSION, ENGINE_VERSION, label_def,
        f"{split['dev_start']}~{split['dev_end']}", f"rows={dh['n_rows']}",
        f"content={dh['content']}", f"syms={dh['symbols']}({dh['n_symbols']})",
        f"budget={BUDGET_PER_DAY}|cd={COOLDOWN_SEC}",
        json.dumps(GATE, sort_keys=True)]).encode()).hexdigest()[:16]
    snap = hashlib.sha1("|".join([sig, f"{d0}~{d1}", f"n={dh['n_rows']}"]).encode()).hexdigest()[:16]
    try:
        dev_max = int(c.execute("select coalesce(max(bar_ts),0) from research_panel"
                                " where market=? and day_i>=? and day_i<=?", (code, d0, d1)).fetchone()[0])
    except sqlite3.Error:
        dev_max = None
    try:
        meta_set(c, code, ckey, json.dumps(dict(data_sig=sig, snap=snap, dh=dh, dev_max_ts=dev_max,
                                                at=now_s(), basis="dev_content_hash(fingerprint)"),
                                           ensure_ascii=False))
        c.commit()
    except sqlite3.Error:
        pass
    return dict(d0=d0, d1=d1, dh=dh, data_sig=sig, input_snapshot_id=snap, cached_precheck=False,
                eval_pending=_sig_eval_pending(c, sig), prev_status=_sig_prev_status(c, sig))


def _sig_prev_status(c, run_key):
    try:
        r = c.execute("select status from research_runs where run_key=?", (run_key,)).fetchone()
        return r[0] if r else None
    except sqlite3.Error:
        return None


def _sig_eval_pending(c, run_key):
    """이 run_key 의 평가가 아직 안 끝났는가 — 재평가 필요 여부(True = 272 격자를 돌려야 함)."""
    return _sig_prev_status(c, run_key) not in ("completed", "no_dev_change")


def publish_rotation_progress(c, code, *, run_key, data_sig, snapshot=None, eval_needed=None,
                             note=None):
    """진행 중인 회차(rotation_runs)에 run_key 를 **미리** 남긴다(94차 #20171 2항).

    왜: 이 값은 지금까지 회차 마지막 UPDATE 에서만 쓰였다. 그래서 예산 감시자가 회차를 끊으면
    (timeout_guard) 체크포인트·원장 모두 run_key=null 이 돼, 다음 회차가 무엇을 이어할지 몰랐다.
    실패해도 무해하다(관측 기록용 쓰기).
    """
    try:
        c.execute("update rotation_runs set run_key=?, data_sig=?, input_snapshot_id=?"
                  " where status='running' and market=? and owner_pid=?",
                  (run_key, data_sig, snapshot, code, os.getpid()))
        c.commit()
    except sqlite3.Error:
        try:
            c.rollback()
        except sqlite3.Error:
            pass


def source_check(code, path=None):
    """입력 원본(운영 1분봉 DB)의 워터마크·WAL 상태 — WAL 복제본/원본 불일치 탐지용(41차 P1-B ⑤)."""
    p = Path(path) if path else Path(MARKETS[code]["db"])
    out = dict(file=p.name, exists=p.exists(), wal_present=Path(str(p) + "-wal").exists())
    try:
        st = p.stat()
        out.update(size=st.st_size, mtime=int(st.st_mtime))
    except OSError as exc:
        out["stat_error"] = type(exc).__name__
    try:
        conn = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=10)
        try:
            out["journal_mode"] = conn.execute("pragma journal_mode").fetchone()[0]
            out["data_version"] = conn.execute("pragma data_version").fetchone()[0]
            mx = conn.execute(f"select max({ts_expr(code)}) from candles_1m").fetchone()[0]
            out["watermark"] = int(mx) if mx is not None else None
            out["watermark_iso"] = (_bar_iso(mx) if mx is not None else None)
        finally:
            conn.close()
    except sqlite3.Error as exc:
        out["error"] = "%s: %s" % (type(exc).__name__, str(exc)[:160])
    return out


def _bar_iso(ts):
    try:
        return _dt.datetime.fromtimestamp(int(ts), _dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    except Exception:
        return None


def compare_input_sources(code, a_path, b_path):
    """두 입력 원본(원본 vs 복제본)의 워터마크 일치 여부 — 다르면 복제본을 입력으로 쓰면 안 된다."""
    a = source_check(code, a_path)
    b = source_check(code, b_path)
    wa, wb = a.get("watermark"), b.get("watermark")
    return dict(a=a, b=b, match=(wa == wb), watermark_diff_sec=(None if wa is None or wb is None else int(wa) - int(wb)),
                verdict=("동일" if wa == wb else "불일치 — 복제본 입력 금지"),
                note="WAL 모드 DB 를 -wal 없이 복사하면 최신 커밋이 빠져 워터마크가 뒤처진다")


FEATURE_DEF = ("OE.compute_feats(panel/1.0.0) f0..f17 = ret5,ret15,ret30,ret60,z_ret5,z_ret15,"
               "pct5,z_volratio,z_vol15,vcontract,range_pos60,dist_high60,log_tv60,ret_from_open,"
               "up_frac10,tv5_share,prior15,ret1_sum5 — 모두 t까지 트레일링")
LABEL_VERSION = "label/1.0.0"
LABEL_DEF = "lab=+5%/-3% (TP/SL), hold=60분, 전방 60봉 고가/저가 기준(연속 122봉 경로)"


def generation_lineage(c, code, split, dh, data_sig, panel_gen, out):
    """§2-2 계보 열 값 — 실행된 사실만 계산한다(모르는 값은 None)."""
    wm = c.execute("select max(bar_ts) from research_panel where market=?", (code,)).fetchone()[0]
    cutoff = c.execute("select max(bar_ts) from research_panel where market=? and day_i<=?",
                       (code, int(split.get("dev_day_i_end") or 0))).fetchone()[0]
    n_panel = c.execute("select count(*) from research_panel where market=?", (code,)).fetchone()[0]
    reasons = {}
    if out.get("run_key"):
        for r, n in c.execute("select reason, count(*) from candidate_trials where run_key=?"
                              " group by reason", (out["run_key"],)):
            reasons[str(r)] = int(n)
    passed = []
    for fr in (out.get("frozen") or []):
        if isinstance(fr, dict):
            passed.append(fr.get("rule_id") or fr.get("rule") or "?")
        else:
            passed.append(str(fr))
    return dict(
        generation_id=f"{code}-G{panel_gen:03d}",
        panel_gen=int(panel_gen),
        run_key=out.get("run_key"),
        data_cutoff_ts=int(cutoff) if cutoff is not None else None,
        watermark_ts=int(wm) if wm is not None else None,
        universe_n=int(dh["n_symbols"]), universe_hash=dh["symbols"],
        n_panel_rows=int(n_panel), panel_content_hash=dh["content"],
        feature_version=PANEL_VERSION, feature_def=FEATURE_DEF,
        label_version=LABEL_VERSION, label_def=LABEL_DEF,
        grid_version=GRID_VERSION, grid_hash=GRID_HASH, engine_version=ENGINE_VERSION,
        cost_json=json.dumps(dict(fee_round_trip_pct=round(OE.FEE[code] * 100, 3),
                                  tp_pct=TP_PCT, sl_pct=SL_PCT, hold_min=HOLD,
                                  budget_per_day=BUDGET_PER_DAY, cooldown_sec=COOLDOWN_SEC,
                                  binom_method=BINOM_METHOD), sort_keys=True),
        gate_json=json.dumps(GATE, sort_keys=True),
        n_generated=len(GRID), n_rejected=int(out.get("rejected", 0) or 0),
        passed_json=json.dumps(passed, ensure_ascii=False),
        failure_json=json.dumps(reasons, ensure_ascii=False, sort_keys=True),
        holdout_history=meta_get(c, code, "holdout_history"),
        source="live",
    )


def register_generation(c, code, split, dh, data_sig, panel_gen, out):
    """세대 표에 이 입력을 남긴다 — 같은 data_sig 면 같은 gen, 새 입력이면 gen+1.

    §2-2: 생성시각·데이터 컷오프, 시장·종목 집합, DEV/HOLD, 특징·레이블 정의, 패널 내용 해시,
    GRID/평가기 버전, 비용 가정, 후보 생성·통과·실패 내역을 함께 남긴다.
    """
    row = c.execute("select gen from research_generations where market=? and data_sig=?",
                    (code, data_sig)).fetchone()
    if row:
        gen = int(row[0])
    else:
        mx = c.execute("select max(gen) from research_generations where market=?", (code,)).fetchone()[0]
        gen = int(mx or 0) + 1
    lin = generation_lineage(c, code, split, dh, data_sig, panel_gen, out)
    c.execute("""insert into research_generations
      (market,gen,panel_version,data_sig,dev_start,dev_end,hold_start,hold_end,n_dev_rows,n_dev_symbols,
       n_trials,n_passed,n_frozen,note,created_at,
       generation_id,panel_gen,run_key,data_cutoff_ts,watermark_ts,universe_n,universe_hash,
       n_panel_rows,panel_content_hash,feature_version,feature_def,label_version,label_def,
       grid_version,grid_hash,engine_version,cost_json,gate_json,n_generated,n_rejected,
       passed_json,failure_json,holdout_history,source)
      values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
      on conflict(market,gen) do update set data_sig=excluded.data_sig, dev_start=excluded.dev_start,
        dev_end=excluded.dev_end, hold_start=excluded.hold_start, hold_end=excluded.hold_end,
        n_dev_rows=excluded.n_dev_rows, n_dev_symbols=excluded.n_dev_symbols,
        n_trials=excluded.n_trials, n_passed=excluded.n_passed, n_frozen=excluded.n_frozen,
        note=excluded.note, created_at=excluded.created_at,
        generation_id=excluded.generation_id, panel_gen=excluded.panel_gen, run_key=excluded.run_key,
        data_cutoff_ts=excluded.data_cutoff_ts, watermark_ts=excluded.watermark_ts,
        universe_n=excluded.universe_n, universe_hash=excluded.universe_hash,
        n_panel_rows=excluded.n_panel_rows, panel_content_hash=excluded.panel_content_hash,
        feature_version=excluded.feature_version, feature_def=excluded.feature_def,
        label_version=excluded.label_version, label_def=excluded.label_def,
        grid_version=excluded.grid_version, grid_hash=excluded.grid_hash,
        engine_version=excluded.engine_version, cost_json=excluded.cost_json,
        gate_json=excluded.gate_json, n_generated=excluded.n_generated,
        n_rejected=excluded.n_rejected, passed_json=excluded.passed_json,
        failure_json=excluded.failure_json, holdout_history=excluded.holdout_history,
        source=excluded.source""",
              (code, gen, PANEL_VERSION, data_sig, split["dev_start"], split["dev_end"],
               split["hold_start"], split["hold_end"], dh["n_rows"], dh["n_symbols"],
               out.get("tested", 0), out.get("passed", 0), len(out.get("frozen") or []),
               f"panel_gen={panel_gen}", now_s(),
               lin["generation_id"], lin["panel_gen"], lin["run_key"], lin["data_cutoff_ts"],
               lin["watermark_ts"], lin["universe_n"], lin["universe_hash"],
               lin["n_panel_rows"], lin["panel_content_hash"], lin["feature_version"],
               lin["feature_def"], lin["label_version"], lin["label_def"],
               lin["grid_version"], lin["grid_hash"], lin["engine_version"],
               lin["cost_json"], lin["gate_json"], lin["n_generated"], lin["n_rejected"],
               lin["passed_json"], lin["failure_json"], lin["holdout_history"], lin["source"]))
    c.commit()
    return gen


def _archive_content_hash(c, gen_label, code):
    """아카이브 한 세대의 패널 내용 해시 — DEV 패널과 같은 방식(숫자 열 + 종목열)."""
    rows = c.execute("select bar_ts," + ",".join(f"f{i}" for i in range(FEAT_COLS))
                     + ",lab,net_d0,symbol from research_panel_archive where gen=? and market=?"
                     " order by bar_ts, symbol", (gen_label, code)).fetchall()
    if not rows:
        return None, 0, 0
    num = np.array([r[:21] for r in rows], dtype=np.float64)
    h = hashlib.sha1(num.tobytes())
    h.update("|".join(str(r[21]) for r in rows).encode())
    syms = {str(r[21]) for r in rows}
    return hashlib.sha1(h.digest()).hexdigest()[:16], len(rows), len(syms)


def _panel_stats(c, code, lab):
    """한 세대 패널의 (내용 해시, 행수, 종목수, 종목 해시, 마지막 봉, DEV 컷오프 후보)."""
    if lab:
        where, args = "gen=? and market=?", (lab, code)
        tbl = "research_panel_archive"
    else:
        where, args = "market=?", (code,)
        tbl = "research_panel"
    rows = c.execute(f"select bar_ts," + ",".join(f"f{i}" for i in range(FEAT_COLS))
                     + f",lab,net_d0,symbol,day from {tbl} where {where} order by bar_ts, symbol",
                     args).fetchall()
    if not rows:
        return dict(content=None, n_rows=0, n_sym=0, sym_hash=None, max_bar=None, days=[])
    num = np.array([r[:21] for r in rows], dtype=np.float64)
    h = hashlib.sha1(num.tobytes())
    h.update("|".join(str(r[21]) for r in rows).encode())
    syms = sorted({str(r[21]) for r in rows})
    days = sorted({str(r[22]) for r in rows})
    return dict(content=hashlib.sha1(h.digest()).hexdigest()[:16], n_rows=len(rows),
                n_sym=len(syms), sym_hash=hashlib.sha1(",".join(syms).encode()).hexdigest()[:8],
                max_bar=int(max(r[0] for r in rows)), days=days)


def _has_live_run(c, run_key):
    """이 data_sig 가 실제 연구 run 으로 실행된 적이 있는가(= register_generation 이 기록한 세대)."""
    if not run_key or run_key.startswith(("archive:", "current_panel")):
        return False
    return c.execute("select 1 from research_runs where run_key=?", (run_key,)).fetchone() is not None


def _generation_row(c, code, pg, lab, prev, meta_hist):
    """한 세대(panel_gen=pg)의 계보 행을 **근거가 있는 값만** 채워 만든다.

    우선순위: 이미 기록된 값(prev) → 아카이브/현 패널 실측 → 그 세대를 평가한 run 기록 →
    남는 항목은 NULL(=[unmeasured]). 값을 지어내지 않는다.
    """
    st = _panel_stats(c, code, lab)
    d = dict(prev or {})
    dev_start, dev_end = d.get("dev_start"), d.get("dev_end")
    hold_start, hold_end = d.get("hold_start"), d.get("hold_end")
    run_key = d.get("run_key")
    n_dev_rows, n_dev_syms = d.get("n_dev_rows"), d.get("n_dev_symbols")
    n_tested, n_passed, n_rej = d.get("n_trials"), d.get("n_passed"), d.get("n_rejected")
    note_bits = []
    if d.get("note"):
        note_bits.append(str(d["note"]))
    # 그 세대를 실제로 평가한 run 찾기: run_key → data_sig → (1세대) split/1.0.0 최후 실행
    run = None
    if run_key:
        run = c.execute("select run_key,status,n_tested,n_passed,from_bar_ts,to_bar_ts,n_dev_rows,"
                        "n_dev_days,started_at from research_runs where run_key=?", (run_key,)).fetchone()
    if not run and d.get("data_sig"):
        run = c.execute("select run_key,status,n_tested,n_passed,from_bar_ts,to_bar_ts,n_dev_rows,"
                        "n_dev_days,started_at from research_runs where run_key=?", (d["data_sig"],)).fetchone()
    if not run:
        run = c.execute("select run_key,status,n_tested,n_passed,from_bar_ts,to_bar_ts,n_dev_rows,"
                        "n_dev_days,started_at from research_runs where market=? and panel_gen is null"
                        " order by started_at desc limit 1", (code,)).fetchone()
    if run:
        run_key = run_key or run[0]
        n_tested = n_tested if n_tested is not None else run[2]
        n_passed = n_passed if n_passed is not None else run[3]
        n_rej = n_rej if n_rej is not None else (run[2] - run[3] if run[2] is not None else None)
        n_dev_rows = n_dev_rows if n_dev_rows is not None else run[6]
        if not dev_start and run[4]:
            dev_start = str(run[4])[:10]
            note_bits.append("DEV 시작은 research_runs.from_bar_ts 기록")
        if not dev_end:
            n_days_run = run[7]
            if dev_start and n_days_run:
                dev_end = (_dt.date.fromisoformat(dev_start)
                           + _dt.timedelta(days=int(n_days_run) - 1)).isoformat()
                note_bits.append(f"DEV 끝은 n_dev_days={int(n_days_run)} 역산")
            elif run[5]:
                try:
                    dev_end = _dt.datetime.fromtimestamp(
                        int(run[5]), _dt.timezone(_dt.timedelta(hours=9))).strftime("%Y-%m-%d")
                except (TypeError, ValueError):
                    dev_end = str(run[5])[:10]
                note_bits.append("DEV 끝은 research_runs.to_bar_ts 기록(KST)")
    # HOLD: 기록이 없으면 holdout_history 에서 DEV 밖의 날을 근거로만 채택
    hist = json.loads(meta_hist) if meta_hist else []
    hist_days = [x for pair in hist for x in pair]
    if not hold_start and dev_end and hist_days:
        cands = [x for x in hist_days if x > dev_end]
        if cands:
            hold_start = min(cands)
            hold_end = hold_end or hold_start
            note_bits.append("HOLD 범위는 research_meta.holdout_history 근거(직접 기록 없음·1일 가정)")
    # DEV 행·종목 수는 그 세대 패널에서 직접 센다(기록값과 교차검증).
    if dev_start and dev_end:
        tbl = "research_panel_archive" if lab else "research_panel"
        where = ("gen=? and " if lab else "") + "market=? and day>=? and day<=?"
        args = ((lab, code, dev_start, dev_end) if lab else (code, dev_start, dev_end))
        r2 = c.execute(f"select count(*), count(distinct symbol) from {tbl} where {where}", args).fetchone()
        if r2 and r2[0]:
            n_dev_rows, n_dev_syms = int(r2[0]), int(r2[1])
    rk_local = run_key
    failures = None
    if run_key:
        rs = {str(r): int(n) for r, n in c.execute(
            "select reason, count(*) from candidate_trials where run_key=? group by reason", (run_key,))}
        failures = json.dumps(rs, ensure_ascii=False, sort_keys=True) if rs else None
    passed = None
    if run_key:
        pr = [r[0] for r in c.execute(
            "select distinct rule_id from strategy_registry where market=? and status in"
            " ('candidate','shadow','active')", (code,))]
        passed = json.dumps(sorted(pr), ensure_ascii=False)
    cutoff = None
    if st["max_bar"] is not None and dev_end:
        row = c.execute(
            f"select max(bar_ts) from {'research_panel_archive' if lab else 'research_panel'}"
            f" where {'gen=? and ' if lab else ''}market=? and day<=?",
            ((lab, code, dev_end) if lab else (code, dev_end))).fetchone()
        cutoff = int(row[0]) if row and row[0] is not None else None
    return dict(
        gen=pg, panel_gen=pg, generation_id=f"{code}-G{pg:03d}",
        panel_version=d.get("panel_version") or PANEL_VERSION,
        data_sig=d.get("data_sig") or (f"archive:{lab}" if lab else "current_panel"),
        dev_start=dev_start, dev_end=dev_end, hold_start=hold_start, hold_end=hold_end,
        n_dev_rows=n_dev_rows, n_dev_symbols=n_dev_syms,
        n_trials=n_tested, n_passed=n_passed, n_frozen=d.get("n_frozen"),
        n_rejected=n_rej, n_generated=len(GRID),
        n_panel_rows=st["n_rows"] or d.get("n_panel_rows"),
        panel_content_hash=st["content"] or d.get("panel_content_hash"),
        universe_n=st["n_sym"] or d.get("universe_n"),
        universe_hash=st["sym_hash"] or d.get("universe_hash"),
        data_cutoff_ts=cutoff, watermark_ts=st["max_bar"],
        run_key=run_key, failure_json=failures or d.get("failure_json"),
        passed_json=passed or d.get("passed_json"),
        holdout_history=meta_hist if pg > 1 else d.get("holdout_history"),
        note=" | ".join([x for x in note_bits if x]) or None,
        created_at=d.get("created_at") or now_s(),
        # live = 실행 중 register_generation 이 data_sig(run_key)와 함께 기록한 세대.
        # archive:* / current_panel 처럼 대응 run 이 없는 행은 reconstructed 로 표시한다(과장 금지).
        source=("live" if _has_live_run(c, rk_local) else "reconstructed_from_archive"),
    )


def sync_generations(c, code, log=print):
    """research_generations 를 **패널 세대(panel_generation) 1..N 과 1:1로 맞춘다** (§2-2).

    왜: 18차까지 세대 표는 연구 실행 순서(gen 1,2)로만 번호가 붙어, 패널 세대 1(백필 전
    26,987행)의 계보 행이 아예 없었고 표와 아카이브의 번호가 어긋났다. 여기서
      · 아카이브 세대(시간순) → panel_gen 1..k, 현재 패널 → meta.panel_generation
      · 기존 행의 값을 보존한 채 gen 을 panel_gen 과 같게 재번호(이전 번호는 note 에 남김)
      · 없는 항목은 아카이브·run 기록·holdout_history 로 재구성하고, 근거가 없으면 NULL
    로 맞춘다. 삭제·덮어쓰기는 세대 표의 **재번호 목적**에만 쓰고, 원본 값은 새 행으로 옮긴다.
    """
    migrate_research_generations(c)
    meta_pg = int(meta_get(c, code, "panel_generation", 1) or 1)
    meta_hist = meta_get(c, code, "holdout_history")
    arch = [r[0] for r in c.execute("select gen, min(archived_at) as a from research_panel_archive"
                                    " where market=? group by gen order by a", (code,))]
    _cols = [d[1] for d in c.execute("pragma table_info(research_generations)")]
    old = {int(r[_cols.index("gen")]): dict(zip(_cols, r))
           for r in c.execute("select * from research_generations where market=?", (code,))}
    before = {k: dict(gen=v["gen"], panel_gen=v["panel_gen"], n_dev_rows=v["n_dev_rows"],
                      data_sig=v["data_sig"], n_trials=v["n_trials"]) for k, v in old.items()}
    targets = [(i + 1, lab) for i, lab in enumerate(arch)]
    if not targets or targets[-1][0] != meta_pg:
        targets.append((meta_pg, None))
    by_pg = {}
    for k in sorted(old):
        v = old[k]
        pg = v.get("panel_gen")
        if pg is None:
            pg = min(k + 1, meta_pg)
        pg = int(pg)
        if pg in by_pg:
            # 같은 패널 세대에서 입력(data_sig)이 달라 세대 행이 둘 이상인 경우 → 재번호하면
            # 한 행이 사라진다. 이때는 아무것도 바꾸지 않는다(삭제 금지).
            log(f"    sync_generations: panel_gen {pg} 에 세대 행이 2개 이상 → 재번호 생략(삭제 방지)")
            return dict(before=before, after_gen=sorted(old), panel_gens=None, rows=list(old.values()),
                        skipped="duplicate_panel_gen")
        by_pg[pg] = v
    log(f"    sync_generations: archive={arch} meta_pg={meta_pg} existing={sorted(by_pg)}")
    rows = []
    for pg, lab in targets:
        prev = by_pg.get(pg)
        row = _generation_row(c, code, pg, lab, prev, meta_hist)
        if prev and prev.get("gen") not in (None, pg):
            row["note"] = ((row.get("note") or "") + f" | 21차 재번호: 이전 gen {prev.get('gen')} → {pg}").strip(" |")
        if not prev:
            row["note"] = ((row.get("note") or "") + " | 패널 세대 1은 원장 도입 전이라 재구성"
                           if pg == 1 else (row.get("note") or "") + " | 재구성").strip(" |")
        rows.append(row)
    c.execute("BEGIN IMMEDIATE")
    try:
        c.execute("update research_generations set gen = -gen - 1 where market=?", (code,))
        for r in rows:
            c.execute("""insert or replace into research_generations
              (market,gen,panel_version,data_sig,dev_start,dev_end,hold_start,hold_end,
               n_dev_rows,n_dev_symbols,n_trials,n_passed,n_frozen,note,created_at,
               generation_id,panel_gen,run_key,data_cutoff_ts,watermark_ts,universe_n,universe_hash,
               n_panel_rows,panel_content_hash,feature_version,feature_def,label_version,label_def,
               grid_version,grid_hash,engine_version,cost_json,gate_json,n_generated,n_rejected,
               passed_json,failure_json,holdout_history,source)
              values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                      (code, r["gen"], r["panel_version"], r["data_sig"], r["dev_start"], r["dev_end"],
                       r["hold_start"], r["hold_end"], r["n_dev_rows"], r["n_dev_symbols"],
                       r["n_trials"], r["n_passed"], r["n_frozen"], r["note"], r["created_at"],
                       r["generation_id"], r["panel_gen"], r["run_key"], r["data_cutoff_ts"],
                       r["watermark_ts"], r["universe_n"], r["universe_hash"], r["n_panel_rows"],
                       r["panel_content_hash"], PANEL_VERSION, FEATURE_DEF, LABEL_VERSION, LABEL_DEF,
                       GRID_VERSION, GRID_HASH, ENGINE_VERSION,
                       json.dumps(dict(fee_round_trip_pct=round(OE.FEE[code] * 100, 3), tp_pct=TP_PCT,
                                       sl_pct=SL_PCT, hold_min=HOLD, budget_per_day=BUDGET_PER_DAY,
                                       cooldown_sec=COOLDOWN_SEC, binom_method=BINOM_METHOD),
                                  sort_keys=True),
                       json.dumps(GATE, sort_keys=True), r["n_generated"], r["n_rejected"],
                       r["passed_json"], r["failure_json"], r["holdout_history"], r["source"]))
        c.execute("delete from research_generations where market=? and gen<0", (code,))
        c.execute("COMMIT")
    except Exception:
        c.execute("ROLLBACK")
        raise
    after = [dict(zip(_cols, r))
             for r in c.execute("select * from research_generations where market=? order by gen", (code,))]
    return dict(before=before, after_gen=[r["gen"] for r in after],
                panel_gens=[r["panel_gen"] for r in after], rows=after)


def archive_panel(c, code, gen_label=None):
    """현재 research_panel 을 research_panel_archive 에 **복사**한다(삭제 전 필수).

    세대 보존 원칙: 백필·재패널로 패널을 다시 만들어도 이전 세대 패널·평가 이력을 지우지 않는다.
    """
    gen = gen_label or f"{PANEL_VERSION}@{now_s().replace(' ', 'T')}"
    n = c.execute("select count(*) from research_panel where market=?", (code,)).fetchone()[0]
    if not n:
        return dict(gen=gen, rows=0, archived=0)
    cols = ("market,symbol,bar_ts,day,day_i,tod,price," + ",".join(f"f{i}" for i in range(FEAT_COLS))
            + ",lab,net_d0,code_d0,fwd_max,panel_version,inserted_at")
    c.execute(f"insert or ignore into research_panel_archive(gen,{cols},archived_at)"
              f" select ?,{cols},? from research_panel where market=?", (gen, now_s(), code))
    c.commit()
    got = c.execute("select count(*) from research_panel_archive where gen=? and market=?",
                    (gen, code)).fetchone()[0]
    return dict(gen=gen, rows=n, archived=got)


def repanel(c, code, log, gen_label=None, start="db"):
    """패널 세대 갱신 — 현 패널을 아카이브한 뒤 체크포인트를 되감아 다시 적재한다.

    왜: 패널은 체크포인트 이후 봉만 append 하므로, 나중에 백필로 메꾼 과거 봉은 영원히 패널에
    들어오지 않는다(18차 실측: 백필 7,617분 복원 후에도 DEV 14,053행 그대로, 후보 272 동일).

    start='db' 는 **운영 DB의 첫 봉부터** 다시 적재한다(전체 기간 백필을 연구에 편입).
    합성봉은 만들지 않는다 — 원본 DB 봉만 다시 읽는다. 기존 candidate_trials·strategy_registry·
    holdout_ledger 는 건드리지 않고, 패널만 새 세대로 만든다(현 패널은 research_panel_archive 로 보존).
    """
    arch = archive_panel(c, code, gen_label)
    if start == "db":
        mn, _mx = watermarks(op_conn(code), code)
        lo = int(mn) - 60
        first_day = int(OE.day_tod(code, np.array([mn]))[0][0])
    else:
        first = c.execute("select min(day_i) from research_panel where market=?", (code,)).fetchone()[0]
        if first is None:
            first = c.execute("select min(day_i) from research_panel_archive where market=?",
                              (code,)).fetchone()[0]
        if first is None:
            log(f"    재패널 생략: {code} 패널·아카이브가 비어 있다")
            return dict(archived=arch, deleted=0)
        _floor = None
        try:
            _floor = KP.split_floor_day_i(KP.state_dir_of_conn(c) or Path("."))
        except Exception:
            _floor = None
        if _floor is not None and int(first) <= int(_floor):
            # 2026-12-13 분할 패치: 파트에 있는 날(day_i<=floor)은 라이브로 다시 적재하지 않는다.
            #   (파트는 그 세대의 원자료로 보존되고, 읽기는 research_panel 뷰가 합친다)
            log(f"    재패널 하한: day_i {first} → {int(_floor) + 1} (파트 보존 구간)")
            first = int(_floor) + 1
        lo = day_start_ts(code, int(first)) - 60
        first_day = int(first)
    n_del = c.execute("delete from " + PANEL_SRC + " where market=?", (code,)).rowcount
    set_ckpt(c, code, "panel", lo, 0, hashlib.sha1(f"repanel|{now_s()}".encode()).hexdigest()[:16])
    prev_gen = int(meta_get(c, code, "panel_generation", 1) or 1)
    meta_set(c, code, "panel_generation", prev_gen + 1)
    meta_set(c, code, "panel_archived_gen", arch["gen"])
    meta_set(c, code, "panel_repanel_at", now_s())
    meta_set(c, code, "panel_repanel_from", f"{start}:{lo}")
    c.commit()
    log(f"    재패널 {code}: 세대 {prev_gen}→{prev_gen + 1}, 아카이브 {arch['archived']}행 "
        f"({arch['gen']}), 삭제 {n_del}행, 체크포인트 → {lo} (day_i {first_day} 시작, start={start})")
    return dict(archived=arch, deleted=n_del, panel_generation=prev_gen + 1, ckpt_ts=lo)


def load_panel(c, code, d0, d1):
    cols = ",".join(f"f{i}" for i in range(FEAT_COLS))
    q = (f"select bar_ts,day_i,tod,{cols},lab,net_d0,symbol from research_panel"
         f" where market=? and day_i>=? and day_i<=? and lab>=0 order by bar_ts, symbol")
    rows = c.execute(q, (code, d0, d1)).fetchall()
    if not rows:
        return None
    num = np.array([r[:23] for r in rows], dtype=np.float64)
    syms = [r[23] for r in rows]
    return dict(num=num, syms=syms, ts=num[:, 0].astype(np.int64), day=num[:, 1].astype(np.int32),
                tod=num[:, 2].astype(np.int32), F=num[:, 3:21].astype(np.float32),
                lab=num[:, 21], net=num[:, 22])
# 숫자 열: 0 bar_ts, 1 day_i, 2 tod, 3..20 f0..f17, 21 lab, 22 net


def _panel_cache_path(c, code, run_key):
    """A183: 평가 패널 캐시 경로 — run_key(=DEV 내용 해시)가 바뀌면 자동으로 새 파일이다."""
    try:
        dbp = c.execute("pragma database_list").fetchone()[2]
        base = Path(str(dbp)).parent
    except Exception:
        base = Path(".")
    return base / ("ar_panel_%s_%s.npz" % (code, str(run_key)[:16]))


def load_panel_cached(c, code, d0, d1, run_key):
    """load_panel + **원자적 npz 캐시**.

    실측: DEV 251,384행 load_panel 이 따뜻한 캐시 13초, 찬 캐시 20초였다. 유지보수 회차 엔진 예산
    26초에서 이 로드가 평가를 통째로 먹어(회차 35.8초) 감시자에게 잘렸다. npz 캐시는 같은 행을
    0.5~2초에 올린다. run_key 가 DEV 내용 해시라서 내용이 바뀌면 캐시도 자동으로 달라진다(오염 없음).
    """
    path = _panel_cache_path(c, code, run_key) if run_key else None
    if path is not None and path.exists():
        try:
            z = np.load(str(path), allow_pickle=False)
            num = z["num"]
            syms = z["syms"].item().split("\x1f") if z["syms"].shape == () else list(z["syms"])
            if len(syms) == int(num.shape[0]) and num.shape[0] > 0:
                return dict(num=num, syms=syms, ts=num[:, 0].astype(np.int64),
                            day=num[:, 1].astype(np.int32), tod=num[:, 2].astype(np.int32),
                            F=num[:, 3:21].astype(np.float32), lab=num[:, 21], net=num[:, 22],
                            cached=True)
        except Exception:
            pass
    P = load_panel(c, code, d0, d1)
    if P is None:
        return None
    if path is not None:
        try:
            tmp = Path(str(path) + ".tmp.npz")
            np.savez(tmp, num=P["num"], syms=np.array("\x1f".join(str(x) for x in P["syms"])))
            os.replace(str(tmp), str(path))
            # 같은 시장의 옛 캐시는 2개까지만 남긴다(용량 40MB/개).
            olds = sorted(path.parent.glob("ar_panel_%s_*.npz" % code),
                          key=lambda q: q.stat().st_mtime)
            for q in olds[:-2]:
                try:
                    q.unlink()
                except OSError:
                    pass
        except Exception:
            pass
    return P


def rule_masks(F):
    """기준선 ACCEL·ZVOL2.5 — online_evaluator.rule_accel / rule_zvol25 와 동일 식."""
    r5 = F[:, 0]
    p15 = F[:, 16]
    accel = (r5 >= 0.02) & (r5 >= 2 * p15)
    zvol = (F[:, 8] >= 2.5) & (r5 >= 0.01)
    return {"ACCEL": accel, "ZVOL2.5": zvol}


def eval_mask(mask, P, order, n_days):
    rows = order[np.flatnonzero(mask[order])]
    sel = fifo_select(rows, P["day"], P["ts"], P["sym"])
    m = metrics(sel, P["lab"], P["net"], P["day"], n_days)
    m["n_sig"] = int(mask.sum())
    return m, sel


def holdout_eval(c, code, rule_id, conds, split, log):
    """홀드아웃은 규칙당 1회만 평가한다(원장에 이미 있으면 재평가 금지)."""
    hs, he = split["hold_start"], split["hold_end"]
    row = c.execute("select metrics_json, evaluated_at from holdout_ledger"
                    " where rule_id=? and market=? and oos_start=? and oos_end=?",
                    (rule_id, code, hs, he)).fetchone()
    if row:
        return dict(metrics=json.loads(row[0]) if row[0] else None, reused=True,
                    evaluated_at=row[1])
    h0 = int(meta_get(c, code, "hold_day_i_start", 0))
    h1 = int(meta_get(c, code, "hold_day_i_end", 0))
    P = load_panel(c, code, h0, h1)
    if P is None:
        return dict(metrics=None, reused=False, error="no_holdout_rows")
    P["sym"] = np.unique(P["syms"], return_inverse=True)[1]
    order = np.lexsort((P["ts"], P["day"]))
    m = np.ones(len(P["ts"]), bool)
    for cn in conds:
        m &= cond_mask(cn, P["F"])
    n_days = int(len(np.unique(P["day"])))
    met, _sel = eval_mask(m, P, order, n_days)
    c.execute("""insert or ignore into holdout_ledger
                 (rule_id,market,oos_start,oos_end,evaluated_at,metrics_json)
                 values(?,?,?,?,?,?)""",
              (rule_id, code, hs, he, now_s(), json.dumps(met, ensure_ascii=False)))
    c.commit()
    log(f"    홀드아웃 1회 평가 {rule_id}: n={met['n_sel']} prec={met['precision']} net={met['mean_net']}")
    return dict(metrics=met, reused=False, evaluated_at=now_s())


# ─────────────────────────────────────────────── 검색·원장 기록
def search(c, code, split, run_key, deadline, log):
    d0 = int(meta_get(c, code, "dev_day_i_start", 0))
    d1 = int(meta_get(c, code, "dev_day_i_end", 0))
    P = load_panel_cached(c, code, d0, d1, run_key)
    if P is None:
        return dict(status="no_dev_rows", tested=0, passed=0, rejected=0, baselines={}, frozen=[])
    if time.monotonic() > deadline:
        # A183: 패널 로드만으로 평가 시한을 넘겼다 — 후보를 시작하지 않고 정직하게 예산 중단으로 돌린다.
        return dict(status="budget_stop", tested=0, passed=0, rejected=0, baselines={}, frozen=[],
                    load_over_deadline=True)
    P["sym"] = np.unique(P["syms"], return_inverse=True)[1]
    n_days = int(len(np.unique(P["day"])))
    order = np.lexsort((P["ts"], P["day"]))
    p0 = float(P["lab"].mean())
    p_thr = GATE["alpha"] / len(GRID)
    min_sel = max(GATE["min_sel_abs"], min(GATE["min_sel"], int(BUDGET_PER_DAY * n_days * 0.5)))

    # 기준선(같은 DEV·같은 온라인 FIFO) — 반드시 공정 비교
    base = {}
    for bn, bm in rule_masks(P["F"]).items():
        met, _ = eval_mask(bm, P, order, n_days)
        base[bn] = met
    bprec = max([v["precision"] or 0 for v in base.values()])
    bnet = max([v["mean_net"] if v["mean_net"] is not None else -9e9 for v in base.values()])
    log(f"    기준선 DEV {code}: ACCEL prec={base['ACCEL']['precision']} net={base['ACCEL']['mean_net']} n={base['ACCEL']['n_sel']}"
        f" | ZVOL2.5 prec={base['ZVOL2.5']['precision']} net={base['ZVOL2.5']['mean_net']} n={base['ZVOL2.5']['n_sel']}"
        f" | 기저율 p0={p0:.4f}")

    # 조건별 마스크는 1회만 계산
    cm = {k: cond_mask(k, P["F"]) for k in COND}
    tested = passed = rejected = 0
    frozen = []
    for conds in GRID:
        if time.monotonic() > deadline:
            return dict(status="budget_stop", tested=tested, passed=passed, rejected=rejected,
                        baselines=base, base_rate=p0, n_dev_rows=int(len(P["lab"])),
                        n_dev_days=n_days, frozen=frozen, resume_from=tested)
        ckey = "+".join(conds)
        trial_id = hashlib.sha1(f"{run_key}|{code}|{ckey}".encode()).hexdigest()[:16]
        prev_t = c.execute("select verdict from candidate_trials where trial_id=?", (trial_id,)).fetchone()
        if prev_t:
            tested += 1                      # 이미 이 run에서 시험됨(재개) → 건너뛴다
            if prev_t[0] == "candidate":
                passed += 1
            else:
                rejected += 1
            continue
        rule_id = f"AR_{code}_{hashlib.sha1(ckey.encode()).hexdigest()[:6].upper()}"
        mask = np.ones(len(P["ts"]), bool)
        for cn in conds:
            mask &= cm[cn]
        met, sel = eval_mask(mask, P, order, n_days)
        n = met["n_sel"]
        prec = met["precision"]
        netv = met["mean_net"]
        pv = binom_p(met["tp"], n, p0) if n else 1.0
        pv_normal = binom_p_normal(met["tp"], n, p0) if n else 1.0        # 비교 보존(구 방법)
        day_need = math.ceil(0.6 * met["n_days_sel"]) if met["n_days_sel"] else 1

        reason = None
        if n < min_sel or met["per_day"] < GATE["min_per_day"]:
            reason = "too_few_selected"
        elif prec is None or prec < bprec + GATE["prec_edge"]:
            reason = "precision_not_above_baseline"
        elif netv is None or netv < bnet + GATE["net_edge"]:
            reason = "net_not_above_baseline"
        elif pv >= p_thr:
            reason = "multiple_comparison_fail"
        elif met["n_days_pos"] < day_need:
            reason = "unstable_days"
        if reason is None:
            reg = c.execute("select status, design_period_start, design_period_end from strategy_registry"
                            " where rule_id=? and market=?", (rule_id, code)).fetchone()
            if reg and reg[0] in ("candidate", "shadow", "active"):
                reason = "already_frozen"
            elif reg and reg[1] == split["dev_start"] and reg[2] == split["dev_end"]:
                reason = "same_dev_already_judged"
            elif len(frozen) >= GATE["max_freeze"]:
                reason = "freeze_quota_reached"      # 1회차 동결 상한(다음 회차 재판정)
        verdict = "candidate" if reason is None else "rejected"
        tested += 1
        if reason:
            rejected += 1
            # 반려 후보도 레지스트리에 남긴다(candidate|rejected) — 단 동결된 규칙은 강등하지 않는다.
            c.execute("""insert into strategy_registry
              (rule_id,market,params_json,code_hash,first_found_at,design_period_start,design_period_end,
               status,evaluator_version,evidence_json,updated_at)
              values(?,?,?,?,?,?,?,'rejected',?,?,?)
              on conflict(rule_id,market) do update set
                params_json=excluded.params_json, code_hash=excluded.code_hash,
                design_period_start=excluded.design_period_start,
                design_period_end=excluded.design_period_end,
                status='rejected', evaluator_version=excluded.evaluator_version,
                evidence_json=excluded.evidence_json, updated_at=excluded.updated_at
              where strategy_registry.status='rejected'""",
                      (rule_id, code, json.dumps([{"cond": cn, "col": COND[cn][0], "op": COND[cn][1],
                                                   "thr": COND[cn][2]} for cn in conds],
                                                 ensure_ascii=False),
                       hashlib.sha1((ckey + ENGINE_VERSION).encode()).hexdigest()[:16], now_s(),
                       split["dev_start"], split["dev_end"], ENGINE_VERSION,
                       json.dumps(dict(reason=reason, dev=met, baselines=base, base_rate=p0,
                                       binom_p=pv, binom_p_normal=pv_normal,
                                       binom_method=BINOM_METHOD, p_threshold=p_thr,
                                       dev_period=[split["dev_start"], split["dev_end"]]),
                                  ensure_ascii=False), now_s()))
        c.execute("""insert or ignore into candidate_trials
          (trial_id,run_key,market,candidate_key,rule_id,conditions_json,n_sig,n_sel,per_day,precision,
           mean_net,median_net,win,n_days_sel,n_days_pos,base_rate,binom_p,p_threshold,
           base_precision_best,base_net_best,verdict,reason,created_at,
           binom_p_normal,binom_method)
          values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                  (trial_id, run_key, code, ckey, rule_id,
                   json.dumps([{"cond": cn, "col": COND[cn][0], "op": COND[cn][1], "thr": COND[cn][2],
                                "desc": COND[cn][3]} for cn in conds], ensure_ascii=False),
                   met["n_sig"], n, met["per_day"], prec, netv, met["median_net"], met["win"],
                   met["n_days_sel"], met["n_days_pos"], p0, pv, p_thr, bprec, bnet,
                   verdict, reason, now_s(), pv_normal, BINOM_METHOD))
        # 실패 사유도 반드시 남긴다(후보 1건 = 1행). 이미 동결된 규칙은 덮어쓰지 않는다.
        if reason != "already_frozen":
            c.execute("""insert or replace into failure_patterns
                         (market,rule_id,dimension,bucket,n_signals,n_fail,fail_rate,top_code,updated_at)
                         values(?,?,?,?,?,?,?,?,?)""",
                      (code, rule_id, "gate", verdict if reason is None else reason, n,
                       0 if reason is None else 1, 0.0 if reason is None else 1.0,
                       reason or "passed", now_s()))
        if reason is None:
            passed += 1
            fr = freeze(c, code, rule_id, conds, met, base, p0, pv, split, log)
            if fr:
                frozen.append(fr)
        commit_retry(c, phase="ingest", market=code)

    return dict(status="completed", tested=tested, passed=passed, rejected=rejected,
                baselines=base, base_rate=p0, n_dev_rows=int(len(P["lab"])), n_dev_days=n_days,
                frozen=frozen, p_threshold=p_thr)


def freeze(c, code, rule_id, conds, met, base, p0, pv, split, log):
    specs = [{"cond": cn, "col": COND[cn][0], "op": COND[cn][1], "thr": COND[cn][2]} for cn in conds]
    code_hash = hashlib.sha1(json.dumps(
        dict(engine=ENGINE_VERSION, specs=specs, budget=BUDGET_PER_DAY, cd=COOLDOWN_SEC,
             tp=TP_PCT, sl=SL_PCT, hold=HOLD, panel=PANEL_VERSION),
        sort_keys=True).encode()).hexdigest()[:16]
    dev_s, dev_e = split["dev_start"], split["dev_end"]
    old = c.execute("select status, design_period_start, design_period_end from strategy_registry"
                    " where rule_id=? and market=?", (rule_id, code)).fetchone()
    if old and old[0] in ("candidate", "shadow", "active"):
        return None
    if old and (old[1] != dev_s or old[2] != dev_e):
        log(f"    기존 반려 후보가 새 국면(DEV {dev_s}~{dev_e})에서 통과 → 승격: {rule_id}")
    elif old and old[1] == dev_s and old[2] == dev_e:
        return None                       # 같은 개발기간에서 이미 반려 → 재판정 금지(오염 방지)
    ho = holdout_eval(c, code, rule_id, conds, split, log)
    ev = dict(conditions=specs, dev=met, baselines=base, base_rate=p0, binom_p=pv,
              binom_method=BINOM_METHOD,
              dev_period=[dev_s, dev_e], holdout=ho.get("metrics"),
              holdout_period=[split["hold_start"], split["hold_end"]],
              holdout_reused=ho.get("reused"), gate=dict(GATE))
    c.execute("""insert into strategy_registry
      (rule_id,market,params_json,code_hash,first_found_at,design_period_start,design_period_end,
       status,evaluator_version,evidence_json,updated_at)
      values(?,?,?,?,?,?,?,'candidate',?,?,?)
      on conflict(rule_id,market) do update set
        params_json=excluded.params_json, code_hash=excluded.code_hash,
        first_found_at=excluded.first_found_at, design_period_start=excluded.design_period_start,
        design_period_end=excluded.design_period_end, status='candidate',
        evaluator_version=excluded.evaluator_version, evidence_json=excluded.evidence_json,
        updated_at=excluded.updated_at""",
              (rule_id, code, json.dumps(specs, ensure_ascii=False), code_hash, now_s(),
               dev_s, dev_e, ENGINE_VERSION, json.dumps(ev, ensure_ascii=False), now_s()))
    log(f"    ★ 후보 동결 {rule_id} prec={met['precision']} net={met['mean_net']} "
        f"holdout={ho.get('metrics', {}).get('precision') if ho.get('metrics') else None}")
    return dict(rule_id=rule_id, code_hash=code_hash, first_found_at=now_s(),
                dev_period=[dev_s, dev_e], holdout=ho.get("metrics"), holdout_reused=ho.get("reused"))


# ─────────────────────────────────────────────── main
T0 = time.time()
_DAY_STATS_MEMO = {}      # 40차 P0-1: 회차(프로세스) 안의 day_stats 재계산 방지


def _eval_only_round(c, code, split, ph, budget, deadline, log, out):
    """A183: 적재를 건너뛰고 **이전 회차가 남긴 272 격자 평가만** 이어하는 회차(eval-first resume).

    반환: run_one 이 그대로 쓸 out 갱신 dict. 평가가 예산 안에 끝나면 대기 표시를 지우고
    research_runs 를 completed 로 마감해, 다음 회차는 `no_new_data` 로 정상 대기한다.
    """
    rk = ph["data_sig"]
    d0 = int(split.get("dev_day_i_start") or 0)
    d1 = int(split.get("dev_day_i_end") or 0)
    t_eval = time.monotonic()
    remain = deadline - t_eval
    need = eval_start_threshold(c, code, budget)
    attempts = int(ph.get("attempts") or 0) + 1
    base = dict(ingest_done=True, new_rows=0, resumed_eval=True, sec_ingest=0.0,
                run_key=rk, data_sig=rk, input_snapshot_id=ph.get("input_snapshot_id"),
                panel_total=c.execute("select count(*) from research_panel where market=?",
                                      (code,)).fetchone()[0],
                dev_rows_at_start=ph.get("n_dev_rows"), eval_attempts=attempts)
    if remain < need:
        # 시작하면 감시자에게 잘릴 수 있다 — 이번 회차는 정직하게 '예산 대기'로 끝내고 다음이 잇는다.
        out.update(base)
        out.update(status="budget_stop", tested=int(ph.get("tested") or 0),
                   passed=int(ph.get("passed") or 0), rejected=int(ph.get("rejected") or 0),
                   frozen=[], eval_needed=True, eval_gate="eval_resume_budget",
                   note=("재개할 평가가 있으나 남은 예산 %.1fs < 필요 추정 %.1fs — 다음 회차가 이어한다"
                         % (remain, need)))
        write_eval_phase(c, code, dict(ph, attempts=attempts, last_stop="eval_resume_budget",
                                       last_remain_s=round(remain, 2), need_s=need,
                                       tested=out["tested"], passed=out["passed"]))
        return out
    _t_s = time.monotonic()
    r = search(c, code, split, rk, deadline - 0.8, log)
    _search_el = round(time.monotonic() - _t_s, 2)
    status = ("completed" if r["status"] == "completed" else
              ("budget_stop" if r["status"] == "budget_stop" else r["status"]))
    el = round(time.monotonic() - t_eval, 2)
    out.update(base)
    out.update(status=status, tested=r["tested"], passed=r["passed"], rejected=r["rejected"],
               frozen=r["frozen"], baselines=r.get("baselines"), base_rate=r.get("base_rate"),
               n_dev_rows=r.get("n_dev_rows"), n_dev_days=r.get("n_dev_days"),
               p_threshold=r.get("p_threshold"), eval_gate=("eval_resume_done" if status == "completed"
                                                             else "eval_resume_partial"),
               eval_needed=(status != "completed"), sec_eval=el, sec_search=_search_el)
    # research_runs 마감/갱신 — 없으면 만들고(감시자가 insert 전에 끊긴 경우), 있으면 덮어쓴다.
    try:
        c.execute("""insert into research_runs
          (run_key,market,engine_version,grid_hash,split_version,started_at,from_bar_ts,to_bar_ts,
           watermark_ts,n_new_rows,n_panel_total,status,note,data_sig,panel_gen,panel_version)
          values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) on conflict(run_key) do nothing""",
                  (rk, code, ENGINE_VERSION, GRID_HASH, split["split_version"], now_s(),
                   split["dev_start"], ph.get("data_cutoff"), ph.get("data_cutoff"),
                   0, out["panel_total"], "running", ph.get("note"), rk,
                   int(meta_get(c, code, "panel_generation", 1) or 1), PANEL_VERSION))
        c.execute("""update research_runs set finished_at=?, status=?, n_tested=?, n_passed=?,
                     n_rejected=?, n_dev_rows=?, n_dev_days=?, base_rate=?, baselines_json=?
                     where run_key=?""",
                  (now_s(), status, r["tested"], r["passed"], r["rejected"], r.get("n_dev_rows"),
                   r.get("n_dev_days"), r.get("base_rate"),
                   json.dumps(r.get("baselines") or {}, ensure_ascii=False), rk))
        commit_retry(c, phase="ingest", market=code)
    except sqlite3.Error as exc:
        out["run_row_error"] = str(exc)[:160]
    if status == "completed":
        clear_eval_phase(c, code, reason="completed")
        try:
            meta_set(c, code, EVAL_SEC_EST_KEY, str(_search_el))
            c.commit()
        except sqlite3.Error:
            pass
        try:
            out["gen"] = register_generation(c, code, split, dict(
                n_rows=r.get("n_dev_rows") or ph.get("n_dev_rows"),
                n_symbols=ph.get("n_dev_symbols") or 0,
                symbols=ph.get("dev_symbols") or "",
                content=ph.get("dev_content") or ""), rk,
                int(meta_get(c, code, "panel_generation", 1) or 1), out)
        except sqlite3.Error as ge:
            out["gen_error"] = str(ge)[:200]
        out["note"] = ("적재를 건너뛰고 이전 회차의 평가를 이어 완료했다(eval-first resume, run_key %s, "
                       "추정 %.1fs / 실측 %.1fs, 시도 %d회)" % (rk, need, el, attempts))
    else:
        write_eval_phase(c, code, dict(ph, attempts=attempts, last_stop="eval_partial",
                                       tested=r["tested"], passed=r["passed"],
                                       rejected=r["rejected"], sec_eval=el))
        out["note"] = ("적재를 건너뛰고 평가를 이어했으나 예산으로 중단(tested %d, 이번 %.1fs) — "
                       "후보 단위 커서(candidate_trials)로 다음 회차가 이어한다" % (r["tested"], el))
    return out


def _try_eval_resume(c, code, budget, deadline, log, out):
    """이번 회차를 eval-first 로 돌릴지 판단하고, 돌릴 수 있으면 실행한다.

    조건(모두 만족): ① 원장에 평가 대기 체크포인트가 있다 ② DEV 구간이 그때와 같다
    ③ 그 이후 DEV 구간에 새 행이 없다(= run_key 가 그대로다) ④ 남은 예산이 필요 추정치 이상이다.
    조건이 깨지면 None 을 돌려주어 정상 경로(적재 → 서명 → 평가)로 간다.
    """
    ph = read_eval_phase(c, code)
    if not ph:
        return None
    try:
        split = init_split(c, code, log)
    except Exception:
        return None
    if split is None:
        return None
    d0 = int(split.get("dev_day_i_start") or 0)
    d1 = int(split.get("dev_day_i_end") or 0)
    try:
        if (int(ph.get("dev_day_i_start")) != d0) or (int(ph.get("dev_day_i_end")) != d1):
            clear_eval_phase(c, code, reason="dev_range_changed")
            return None
        newer = int(c.execute(
            "select count(*) from research_panel where market=? and day_i>=? and day_i<=? and bar_ts>?",
            (code, d0, d1, int(ph.get("dev_max_ts") or 0))).fetchone()[0])
    except Exception:
        return None
    if newer:
        # DEV 에 새 행이 들어왔다 → run_key 가 달라진다. 옛 대기 항목은 의미가 없으니 지우고 정상 경로로.
        clear_eval_phase(c, code, reason="dev_rows_arrived:%d" % newer)
        return None
    out["eval_resume"] = dict(data_sig=ph["data_sig"], attempts=int(ph.get("attempts") or 0),
                              tested_at_save=ph.get("tested"), last_stop=ph.get("last_stop"))
    return _eval_only_round(c, code, split, ph, budget, deadline, log, out)


def run_one(code, db, budget, new_cycle=False, log=print):
    t_start = time.monotonic()
    deadline = t_start + min(float(budget), MAX_BUDGET_SEC)
    _trace_alloc = os.environ.get("AR_TRACE_ALLOC", "1") != "0"
    if _trace_alloc:
        tracemalloc.start()
    day_stats_clear(code)                 # 40차: 매 회차(프로세스) 새로 집계
    c = connect(db)
    conn = op_conn(code)
    out = dict(market=code, engine=ENGINE_VERSION, status="unknown", new_rows=0,
               panel_total=0, tested=0, passed=0, rejected=0, frozen=[],
               gate=dict(GATE), sec=0.0,
               eval_needed=None, eval_gate=None, prior_status_of_run_key=None)
    try:
        # ── A183: 적재와 평가의 분리·재개 — 이전 회차가 남긴 평가가 있으면 적재를 건너뛰고 그것부터 한다.
        if not new_cycle:
            _resumed = _try_eval_resume(c, code, budget, deadline, log, out)
            if _resumed is not None:
                out.update(_resumed)
                raise _PhaseResumeDone()
        t_ing = time.monotonic()
        ing = ingest(c, conn, code, deadline - 1.5, log)     # 커밋 여유 1.5초
        day_stats_clear(code)             # 적재 뒤 집계는 새로
        # 40차 P0-1: 단계별 실측 시간(수집/입력확인 vs 특징·가설·평가) — 꾸며내지 않고 엔진이 직접 잰다.
        out["sec_ingest"] = round(time.monotonic() - t_ing, 2)
        out["new_rows"] = ing["new"]
        out["matured_ts"] = ing.get("matured")
        out["ingest_done"] = ing["done"]
        # 41차 P1-B ⑤: 입력 원본의 워터마크·WAL 존재를 회차에 남긴다(WAL 복제본/원본 불일치 탐지의 기준값).
        out["source_watermark"] = ing.get("mx")
        try:
            _sp = Path(MARKETS[code]["db"])
            out["source"] = dict(file=_sp.name, wal_present=Path(str(_sp) + "-wal").exists(),
                                 size=(_sp.stat().st_size if _sp.exists() else None))
        except Exception:
            out["source"] = None
        if ing.get("resume_at"):
            out["resume_at"] = ing["resume_at"]
        if ing.get("gaps_skipped"):
            # P122: 봉이 아예 없던 구간을 커서만 전진시켜 건너뛴 기록(주말·휴장). 숨기지 않고 남긴다.
            out["gaps_skipped"] = ing["gaps_skipped"][-5:]
            out["gap_skipped_sec"] = sum(int(g.get("sec") or 0) for g in ing["gaps_skipped"])
        if ing.get("next_si") is not None:
            out["backfill_next_si"] = ing["next_si"]
            out["backfill_symbols"] = ing.get("n_sym")
        out["panel_total"] = c.execute("select count(*) from research_panel where market=?",
                                       (code,)).fetchone()[0]
        if new_cycle:
            init_split(c, code, log, force=True)
        elif ing["done"]:
            # 완결 거래일이 쌓였으면 국면을 자동으로 연다(적재가 끝난 회차에서만 — 반쯤 채워진 날을 OOS 로 잡지 않는다).
            # 40차 P0-1: 남은 예산이 없으면 국면 갱신을 건너뛰고 다음 회차가 이어간다(셸 timeout 방지).
            if deadline - time.monotonic() >= 4.0:
                rolled = maybe_roll_split(c, code, log)
                if rolled:
                    out["split_rolled"] = rolled
            else:
                out["split_roll_skipped"] = "budget"
        split = init_split(c, code, log)
        out["split"] = split
        if not ing["done"]:
            out["status"] = "ingest_partial"
            out["eval_gate"] = "ingest_partial"
        elif split is None:
            out["status"] = "waiting_for_days"
            out["eval_gate"] = "waiting_for_days"
        else:
            # 94차 #20171 2항: **서명을 먼저 재고** 재평가 필요 여부를 가른다.
            #   예산이 없어도 ① DEV 입력이 같으면 `no_new_data`(정상 대기)로 정직하게 끝낼 수 있고,
            #   ② 재평가가 필요할 때만 `budget_stop` + run_key 를 남겨 다음 회차가 체크포인트에서 잇는다.
            try:
                _sg = dev_sig_of(c, code, split, deadline=deadline - 2.5)
            except DevHashPartial as _hp:
                # A183: DEV 해시가 예산을 넘었다 — 끝난 날짜는 커밋됐고 다음 회차가 남은 날만 계산한다.
                _sg = None
                out["status"] = "budget_stop"
                out["eval_needed"] = True
                out["eval_gate"] = "dev_hash_partial"
                out["dev_hash_partial"] = dict(done=_hp.done, total=_hp.total, sec=round(_hp.sec, 2))
                out["note"] = ("DEV 내용 해시가 예산에 걸렸다(%d/%d일, %.1fs) — 끝난 날은 원장(dev_day_hash)에"
                               " 커밋됐고 다음 회차가 남은 날만 계산해 이어한다(평가는 그 다음)."
                               % (_hp.done, _hp.total, _hp.sec))
                raise _BudgetStopOut() from None
            except Exception as _exc:                       # 서명 실패는 예산 중단으로 오해하지 않는다
                _sg = None
                out["sig_error"] = "%s: %s" % (type(_exc).__name__, str(_exc)[:120])
            if _sg is not None:
                # 진행 중 회차에 run_key 를 미리 남긴다 — 감시자(timeout_guard)가 끊어도 재개 실마리가 남는다.
                publish_rotation_progress(c, code, run_key=_sg["data_sig"], data_sig=_sg["data_sig"],
                                          snapshot=_sg["input_snapshot_id"],
                                          eval_needed=bool(_sg["eval_pending"]))
            _need = eval_start_threshold(c, code, budget) if _sg is not None else MIN_EVAL_SEC
            if _sg is not None and _sg["eval_pending"] and deadline - time.monotonic() < _need:
                # 남은 예산이 입력 확인·272 격자 평가에 부족 + 실제로 재평가가 필요하다 → 중단·인계
                out["status"] = "budget_stop"
                out["budget_skipped_eval"] = True
                out["eval_needed"] = True
                out["eval_gate"] = "budget_stop_eval_pending"
                out["run_key"] = _sg["data_sig"]
                out["data_sig"] = _sg["data_sig"]
                out["input_snapshot_id"] = _sg["input_snapshot_id"]
                out["dev_rows_at_start"] = _sg["dh"]["n_rows"]
                out["dev_symbols_at_start"] = _sg["dh"]["n_symbols"]
                out["dev_content"] = _sg["dh"]["content"]
                out["prior_status_of_run_key"] = _sg["prev_status"]
                # A183: 다음 회차가 **적재 없이 평가만** 이어할 수 있도록 대기 상태를 원장에 원자적으로 남긴다.
                try:
                    _devmax = int(c.execute(
                        "select coalesce(max(bar_ts),0) from research_panel"
                        " where market=? and day_i>=? and day_i<=?",
                        (code, int(split.get("dev_day_i_start") or 0),
                         int(split.get("dev_day_i_end") or 0))).fetchone()[0])
                except sqlite3.Error:
                    _devmax = None
                _ph_prev = read_eval_phase(c, code) or {}
                write_eval_phase(c, code, dict(
                    data_sig=_sg["data_sig"], input_snapshot_id=_sg["input_snapshot_id"],
                    dev_day_i_start=int(split.get("dev_day_i_start") or 0),
                    dev_day_i_end=int(split.get("dev_day_i_end") or 0),
                    dev_start=split.get("dev_start"), dev_end=split.get("dev_end"),
                    dev_max_ts=_devmax, n_dev_rows=_sg["dh"]["n_rows"],
                    n_dev_symbols=_sg["dh"]["n_symbols"], dev_content=_sg["dh"]["content"],
                    dev_symbols=_sg["dh"].get("symbols"),
                    data_cutoff=ing.get("matured"),
                    attempts=int((_ph_prev or {}).get("attempts") or 0),
                    tested=0, passed=0, last_stop="budget_before_eval",
                    need_s=_need, remain_s=round(deadline - time.monotonic(), 2),
                    phase="eval_pending"))
                out["eval_phase_saved"] = True
                out["note"] = ("예산 부족(%.1fs 남음 < 필요 %.1fs) — 재평가가 필요한 입력(run_key %s)인데 격자를 "
                               "시작하지 않았다. 대기 상태를 원장에 남겼으니 다음 회차가 적재 없이 평가만 "
                               "이어한다(eval-first)."
                               % (deadline - time.monotonic(), _need, _sg["data_sig"]))
                # A183: 게이트는 **말만 하고 평가를 시작하던** 결함이 있었다(라벨만 budget_stop, 실제로는
                #   272 격자를 시작해 회차 가드에 잘림). 이제는 정말로 멈춘다 — 대기 상태는 위에서 저장됐다.
                raise _BudgetStopOut()
            else:
                if _sg is not None:
                    out["eval_needed"] = bool(_sg["eval_pending"])
                    out["eval_gate"] = "eval_needed" if _sg["eval_pending"] else "same_dev_signature"
                    out["prior_status_of_run_key"] = _sg["prev_status"]
            # 입력 식별자 = **DEV 내용 해시** + 대상 종목 집합 + 특징/레이블/격자/평가·비용 버전 + 게이트.
            #   행 수가 같아도 값이 하나라도 다르면 재평가하고, 입력이 **완전히 같을 때만** 건너뛴다
            #   (2026-11-20 19차: panel_total 만 보던 방식 → 내용 기반으로 교체).
            d0 = int(split.get("dev_day_i_start") or meta_get(c, code, "dev_day_i_start", 0))
            d1 = int(split.get("dev_day_i_end") or meta_get(c, code, "dev_day_i_end", 0))
            try:
                dh = dev_content_hash(c, code, d0, d1, deadline=deadline - 1.5)
            except DevHashPartial as _hp:
                out["status"] = "budget_stop"
                out["eval_needed"] = True
                out["eval_gate"] = "dev_hash_partial"
                out["dev_hash_partial"] = dict(done=_hp.done, total=_hp.total, sec=round(_hp.sec, 2))
                out["note"] = ("DEV 내용 해시가 예산에 걸렸다(%d/%d일, %.1fs) — 끝난 날은 원장(dev_day_hash)에"
                               " 커밋됐고 다음 회차가 남은 날만 계산해 이어한다(평가는 그 다음)."
                               % (_hp.done, _hp.total, _hp.sec))
                raise _BudgetStopOut() from None
            label_def = f"lab=+{TP_PCT:.0f}%/-{abs(SL_PCT):.0f}%|hold={HOLD}min|net_d0"

            def _data_sig(dh_):
                return hashlib.sha1("|".join([
                    PANEL_VERSION, GRID_VERSION, ENGINE_VERSION, label_def,
                    f"{split['dev_start']}~{split['dev_end']}", f"rows={dh_['n_rows']}",
                    f"content={dh_['content']}", f"syms={dh_['symbols']}({dh_['n_symbols']})",
                    f"budget={BUDGET_PER_DAY}|cd={COOLDOWN_SEC}",
                    json.dumps(GATE, sort_keys=True)]).encode()).hexdigest()[:16]

            data_sig = _data_sig(dh)
            # ── 41차 P1-B: 입력 지문 **2계층**.
            #   Layer 1(SQL 합계 지문)은 매 회차 0.07초지만 "총합은 같고 개별 값이 다른" 변형을 못 본다.
            #   Layer 2(전 행 지문)는 0.5~2초라 **재사용 판단이 걸리는 순간에만** 돌린다:
            #     저장된 지문의 run_key 가 이번 data_sig 와 같을 때(= 평가를 재사용할 수 있는 순간).
            #   불일치면 dev_hash 캐시를 무효화하고 전 행 지문 기반 run_key 를 다시 만든다(섞지 않는다).
            #   새 run_key(=평가가 필요한) 회차는 평가 뒤 남은 예산으로 지문을 저장하고, 예산이 없으면
            #   다음 회차(짧은 no_new_data 회차)가 검증한다(input_digest_pending=true).
            prev_dg = input_digest_stored(c, code, d0, d1)
            integrity = dict(layer1=dict(n_rows=dh["n_rows"], content=dh["content"],
                                         cached=bool(dh.get("cached"))),
                             prev_digest=(prev_dg or {}).get("digest"),
                             prev_run_key=(prev_dg or {}).get("run_key"),
                             action="none", checked=False)
            dg = None
            try:
                _prev_done = c.execute("select 1 from research_runs where run_key=? and status in"
                                       " ('completed','no_dev_change')", (data_sig,)).fetchone() is not None
            except sqlite3.Error:
                _prev_done = False
            if _prev_done and not (prev_dg and prev_dg.get("run_key") == data_sig
                                   and prev_dg.get("digest") and prev_dg.get("algo") == DIGEST_ALGO):
                # 이 입력은 이미 평가된 적이 있다(이번 회차는 짧은 no_new_data 회차) → 전 행 지문을
                #   계산해 **기준값으로 저장**한다. 비교할 이전 지문이 없을 뿐(업그레이드·첫 저장).
                dg = dev_digest(c, code, d0, d1)
                integrity.update(layer2=dict(n_rows=dg["n_rows"], digest=dg["digest"], sec=dg["sec"]),
                                 checked=False, stored_baseline=True, action="stored_baseline")
            if (prev_dg and prev_dg.get("run_key") == data_sig and prev_dg.get("digest")
                    and prev_dg.get("algo") == DIGEST_ALGO and dg is None):
                dg = dev_digest(c, code, d0, d1)
                integrity.update(layer2=dict(n_rows=dg["n_rows"], digest=dg["digest"], sec=dg["sec"]),
                                 same_as_prev=(prev_dg.get("digest") == dg["digest"]),
                                 checked=True)
                if prev_dg["digest"] != dg["digest"]:
                    invalidate_dev_hash_cache(c, code, d0, d1)
                    dh2 = dev_content_hash(c, code, d0, d1)
                    sig2 = _data_sig(dh2)
                    integrity.update(action=("recomputed_input_changed" if sig2 != data_sig
                                             else "integrity_violation_same_key"),
                                     after=dict(n_rows=dh2["n_rows"], content=dh2["content"],
                                                run_key=sig2))
                    out["superseded_run_key"] = prev_dg.get("run_key")
                    dh, data_sig = dh2, sig2
            panel_gen = int(meta_get(c, code, "panel_generation", 1) or 1)
            run_key = data_sig
            # 입력 스냅숏 = **내용 식별자**(run_key + DEV 구간 + 행수). 데이터 끝(data_cutoff)은 따로 둔다.
            snap = hashlib.sha1("|".join([run_key, f"{d0}~{d1}", f"n={dh['n_rows']}"]).encode()).hexdigest()[:16]
            out["input_snapshot_id"] = snap
            out["input_digest"] = dg
            out["input_integrity"] = integrity
            out["data_cutoff"] = ing.get("matured")
            if dg is not None:
                input_digest_store(c, code, d0, d1, dg["digest"], run_key, dg["n_rows"],
                                   extra=dict(input_snapshot_id=snap,
                                              data_cutoff=ing.get("matured"),
                                              integrity_action=integrity["action"]))
            else:
                out["input_digest_pending"] = True
            out["run_key"] = run_key
            out["data_sig"] = data_sig
            out["panel_gen"] = panel_gen
            out["dev_rows_at_start"] = dh["n_rows"]
            out["dev_symbols_at_start"] = dh["n_symbols"]
            out["dev_content"] = dh["content"]
            prev = c.execute("select status, finished_at from research_runs where run_key=?",
                             (run_key,)).fetchone()
            if prev and prev[0] in ("completed", "no_dev_change"):
                out["status"] = "no_new_data"
                out["eval_needed"] = False
                out["eval_gate"] = "same_dev_signature"
                out["prior_status_of_run_key"] = prev[0]
                out["note"] = (f"DEV 입력 동일({dh['n_rows']}행·내용 {dh['content']}) — 기존 run {run_key} "
                               f"상태 {prev[0]}, 재평가/중복 적재 생략")
            else:
                c.execute("""insert into research_runs
                  (run_key,market,engine_version,grid_hash,split_version,started_at,from_bar_ts,to_bar_ts,
                   watermark_ts,n_new_rows,n_panel_total,status,note,data_sig,panel_gen,panel_version)
                  values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                  on conflict(run_key) do update set started_at=excluded.started_at,
                    n_new_rows=excluded.n_new_rows, n_panel_total=excluded.n_panel_total,
                    data_sig=excluded.data_sig, panel_gen=excluded.panel_gen,
                    panel_version=excluded.panel_version""",
                          (run_key, code, ENGINE_VERSION, GRID_HASH, split["split_version"], now_s(),
                           split["dev_start"], ing.get("matured"), ing.get("matured"),
                           out["new_rows"], out["panel_total"], "running", None,
                           data_sig, panel_gen, PANEL_VERSION))
                commit_retry(c, phase="ingest", market=code)
                _t_search = time.monotonic()
                r = search(c, code, split, run_key, deadline - 0.5, log)
                out["sec_search"] = round(time.monotonic() - _t_search, 2)
                out.update(tested=r["tested"], passed=r["passed"], rejected=r["rejected"],
                           frozen=r["frozen"], baselines=r.get("baselines"),
                           base_rate=r.get("base_rate"), n_dev_rows=r.get("n_dev_rows"),
                           n_dev_days=r.get("n_dev_days"), p_threshold=r.get("p_threshold"))
                status = "completed" if r["status"] == "completed" else (
                    "budget_stop" if r["status"] == "budget_stop" else r["status"])
                out["status"] = status
                # A183: 평가가 끝났으면 대기 표시를 지우고 실측 소요를 저장, 못 끝냈으면 이어할 상태를 남긴다.
                if status == "completed":
                    clear_eval_phase(c, code, reason="completed")
                    try:
                        # 추정치는 **search() 자체** 소요만 쓴다(적재·해시·보존은 별도 단계라 섞으면 과대추정).
                        meta_set(c, code, EVAL_SEC_EST_KEY, str(out.get("sec_search") or
                                                               round(time.monotonic() - t_ing, 2)))
                        c.commit()
                    except sqlite3.Error:
                        pass
                elif status == "budget_stop":
                    try:
                        _devmax2 = int(c.execute(
                            "select coalesce(max(bar_ts),0) from research_panel"
                            " where market=? and day_i>=? and day_i<=?", (code, d0, d1)).fetchone()[0])
                    except sqlite3.Error:
                        _devmax2 = None
                    write_eval_phase(c, code, dict(
                        data_sig=run_key, input_snapshot_id=snap,
                        dev_day_i_start=d0, dev_day_i_end=d1,
                        dev_start=split.get("dev_start"), dev_end=split.get("dev_end"),
                        dev_max_ts=_devmax2, n_dev_rows=dh["n_rows"],
                        n_dev_symbols=dh["n_symbols"], dev_content=dh["content"],
                        dev_symbols=dh.get("symbols"),
                        data_cutoff=ing.get("matured"), attempts=1,
                        tested=r["tested"], passed=r["passed"], rejected=r["rejected"],
                        last_stop="eval_partial", need_s=eval_need_sec(c, code),
                        phase="eval_pending"))
                    out["eval_phase_saved"] = True
                # 41차 P1-B: 새 입력을 평가한 뒤 여유가 있으면 전 행 지문을 저장한다(다음 회차가 변형 검증에 쓴다).
                if dg is None and (deadline - time.monotonic()) >= 1.2:
                    try:
                        dg2 = dev_digest(c, code, d0, d1)
                        input_digest_store(c, code, d0, d1, dg2["digest"], run_key, dg2["n_rows"],
                                           extra=dict(input_snapshot_id=snap,
                                                      data_cutoff=ing.get("matured"),
                                                      integrity_action="stored_after_eval"))
                        out["input_digest"] = dg2
                        out["input_digest_pending"] = False
                    except Exception:
                        out["input_digest_pending"] = True
                c.execute("""update research_runs set finished_at=?, status=?, n_tested=?, n_passed=?,
                             n_rejected=?, n_dev_rows=?, n_dev_days=?, base_rate=?, baselines_json=?
                             where run_key=?""",
                          (now_s(), status, r["tested"], r["passed"], r["rejected"],
                           r.get("n_dev_rows"), r.get("n_dev_days"), r.get("base_rate"),
                           json.dumps(r.get("baselines") or {}, ensure_ascii=False), run_key))
                commit_retry(c, phase="ingest", market=code)
                # 세대 표에 이 입력을 남긴다(이전 세대와 나란히 비교할 수 있게).
                try:
                    out["gen"] = register_generation(c, code, split, dh, data_sig, panel_gen, out)
                except sqlite3.Error as ge:
                    out["gen_error"] = str(ge)[:200]
        # 국면 갱신 필요 신호(자동 실행은 하지 않는다 — OOS 재사용 방지)
        if split:
            h_end = int(meta_get(c, code, "hold_day_i_end", 0))
            newer = [d for d in day_stats(c, code) if d[0] > h_end and d[2] >= MIN_DAY_ROWS]
            out["days_since_holdout"] = len(newer)
            out["cycle_due"] = len(newer) >= CYCLE_DUE_NEW_DAYS
    except (_PhaseResumeDone, _BudgetStopOut):
        pass
    finally:
        try:
            conn.close()
        except Exception:
            pass
    out["sec"] = round(time.monotonic() - t_start, 2)
    out["sec_eval"] = round(max(0.0, out["sec"] - float(out.get("sec_ingest") or 0.0)), 2)
    if _trace_alloc:
        _cur, _peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        out["peak_tracemalloc_mb"] = round(_peak / 1048576, 2)
    else:
        out["peak_tracemalloc_mb"] = None  # RSS metric below remains enabled.
    out["peak_rss_mb"] = round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1)
    out["counts"] = counts(c) if time.monotonic() < deadline - 2.0 else None   # 40차: 여유 있을 때만(진단용)
    c.close()
    return out


def main(argv=None):
    ap = argparse.ArgumentParser(description="자가발전 자동 패턴 발견·반증 엔진")
    ap.add_argument("--market", default="upbit", help="upbit|kr|us (또는 UP/KR/US)")
    ap.add_argument("--budget", type=float, default=DEFAULT_BUDGET, help="내부 예산 초(최대 38)")
    ap.add_argument("--db", default=str(DEFAULT_DB), help="지식 원장 경로(기본 research/knowledge.db)")
    ap.add_argument("--source-db", default=None,
                    help="운영 1분봉 DB 경로 재정의(읽기 전용). 검증·스냅숏 재생용. 기본은 시장별 운영 경로")
    ap.add_argument("--new-cycle", action="store_true",
                    help="개발/홀드아웃 국면을 지금 데이터로 강제 재분할(평소에는 완결일이 쌓이면 자동 갱신)")
    ap.add_argument("--stats", action="store_true", help="원장 현황만 출력")
    ap.add_argument("--repanel", action="store_true",
                    help="패널 세대 갱신: 현 패널을 research_panel_archive 에 보존한 뒤 체크포인트를 되감아 다시 적재")
    ap.add_argument("--repanel-from", default="db", choices=["db", "panel"],
                    help="재패널 시작점: db=운영 DB 첫 봉(전체 기간 백필 편입, 기본) / panel=기존 패널 첫 날")
    ap.add_argument("--archive-panel", action="store_true", help="현 패널을 아카이브만 하고 끝낸다(삭제 없음)")
    ap.add_argument("--sync-generations", action="store_true",
                    help="§2-2 계보 표 보강: research_generations 를 패널 세대 1..N 과 맞추고 누락 세대를 재구성")
    ap.add_argument("--generations-table", action="store_true", help="research_generations 비교표를 JSON 으로 출력")
    ap.add_argument("--quiet", action="store_true", help="진행 로그 억제(요약 1줄만)")
    ap.add_argument("--relaxed-gate", action="store_true",
                    help="[검증 전용] 게이트를 느슨히 해 동결 경로를 시험한다. 운영 check.sh 는 쓰지 않는다.")
    a = ap.parse_args(argv)
    code = ALIAS.get(str(a.market).lower())
    if not code:
        print(json.dumps(dict(error=f"unknown market {a.market}"), ensure_ascii=False))
        return 1
    if a.source_db:
        MARKETS[code]["db"] = Path(a.source_db)
    if a.relaxed_gate:
        GATE.update(RELAXED_GATE)
    log = (lambda *x: None) if a.quiet else (lambda m: print(m, flush=True))

    if a.archive_panel or a.repanel:
        c = connect(a.db)
        try:
            if a.archive_panel:
                r = archive_panel(c, code)
            else:
                r = repanel(c, code, log, start=a.repanel_from)
        finally:
            c.close()
        print(json.dumps(r, ensure_ascii=False))
        return 0

    if a.sync_generations or a.generations_table:
        c = connect(a.db)
        try:
            if a.sync_generations:
                r = sync_generations(c, code, log)
                print(json.dumps(dict(sync=dict(before=r["before"], after_gen=r["after_gen"],
                                                panel_gens=r["panel_gens"])), ensure_ascii=False))
            if a.generations_table:
                cols = [d[1] for d in c.execute("pragma table_info(research_generations)")]
                rows = [dict(zip(cols, r)) for r in c.execute(
                    "select * from research_generations where market=? order by gen", (code,))]
                print(json.dumps(dict(market=code, generations=rows), ensure_ascii=False, indent=1))
        finally:
            c.close()
        return 0

    if a.stats:
        c = connect(a.db)
        st = dict(market=code, counts=counts(c),
                  registry=[list(r) for r in c.execute(
                      "select status, count(*) from strategy_registry where market=? group by status", (code,))],
                  runs=[list(r) for r in c.execute(
                      "select run_key,status,n_tested,n_passed,n_new_rows,n_panel_total,sec,finished_at"
                      " from research_runs where market=? order by started_at desc limit 5", (code,))],
                  split={k: meta_get(c, code, k) for k in
                         ("dev_start", "dev_end", "hold_start", "hold_end", "split_frozen_at")},
                  panel_days=[list(r) for r in c.execute(
                      "select day, count(*), sum(lab) from research_panel where market=?"
                      " group by day order by day", (code,))])
        c.close()
        print(json.dumps(st, ensure_ascii=False, indent=1))
        return 0

    res = run_one(code, a.db, a.budget, new_cycle=a.new_cycle, log=log)
    print(json.dumps(res, ensure_ascii=False))
    return 0 if res["status"] in ("completed", "no_new_data", "no_dev_change") else 2


if __name__ == "__main__":
    sys.exit(main())
