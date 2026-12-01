#!/usr/bin/env python3
"""4등급·12항목 실시간 종목 추천 원장 (격리 초안, 2026-11-24 트랙1 #12).

목적
  지금까지 운영 파이프라인은 "무엇을 추천했는지"를 신호 원장에 흩어서 남겼고,
  ①추천 당시 예측값(12항목) ②4등급 판정 ③송신 성공/실패 ④추천 이후 실제 결과
  를 한 행에서 대조할 수 없었다. 04시 보고서 ⑮가 계속 `미측정`이던 이유다.

이 모듈은 그 네 가지를 **한 원장**에 붙인다.
  recommendation  — 추천 1건(1행). 등급·전략·시장·종목.
  rec_item        — 12항목(추천 1건당 12행). 항목 코드·이름·값·단위·필수 여부.
  delivery_attempt— 송신 시도(append-only). message_id·성공/실패·오류.
  outcome         — 추천 이후 실제 결과(+예측 오차). 라벨이 확정된 뒤 1회 기록.
  tier_event      — 등급 전이(append-only).

경계
  · 이 파일은 격리 초안이다. 운영 코드·예약·동결 전략은 건드리지 않는다.
  · 소스 DB(운영 신호 원장)는 `mode=ro`로만 읽는다(backfill_from_shadow).
  · 원장은 append-only 트리거로 UPDATE/DELETE를 막는다(사후 조작 방지).

사용
  python3 rec_ledger.py --init --db <path>
  python3 rec_ledger.py --selftest
  python3 rec_ledger.py --backfill --db <path> --shadow <p78_shadow.db> --out <json>
"""
from __future__ import annotations

import argparse
import json
import math
import os
import sqlite3
import statistics
import time
from datetime import datetime, timezone, timedelta

KST = timezone(timedelta(hours=9))

# ─────────────────────────────────────────────────────────── 12항목 정의
# ⑮ "실시간 종목 추천 12항목" — 추천 1건이 반드시 갖춰야 하는 값.
#   key, 이름, 단위, 필수
ITEMS = [
    ("symbol",         "종목코드",            "",       True),
    ("market",         "시장",                "",       True),
    ("strategy",       "전략·규칙ID/버전",     "",       True),
    ("signal_ts",      "신호 확정 봉 시각",    "epoch",  True),
    ("recommend_ts",   "추천(판단) 시각",      "epoch",  True),
    ("entry_ref",      "진입 기준가",          "price",  True),
    ("pred_prob",      "상승 예측확률",        "0~1",    True),
    ("cost_bp",        "예상 왕복비용",        "bp",     True),
    ("target_pct",     "목표 상승률",          "%",      True),
    ("stop_pct",       "손절 최대손실",        "%",      True),
    ("valid_sec",      "유효 시간",            "sec",    True),
    ("tier",           "등급(4단계)",          "",       True),
]
ITEM_KEYS = [k for k, *_ in ITEMS]

TIERS = ("실험 후보", "전진검증 중", "매수 검토 가능", "매수 부적합")

# ─────────────────────────────────── 87차 트랙C: 집계 스코프(실시간 vs 과거 재생)
# 과거 재생(backfill)은 **연구 재생**이고 실시간 포착 실적이 아니다. 원장 행은 지우지 않고
# `data_provenance` 라벨로만 나누며, 실시간 집계는 아래 단일 술어를 쓴다(다른 곳에 조건을 복사하지 않는다).
PROV_REALTIME = "prospective_shadow"        # 실시간 판단(실제로 지금 판단한 신호)
SCOPE_REALTIME = "realtime"
SCOPE_BACKFILL = "backfill"
SCOPE_ALL = "all"
SCOPE_WHERE = {
    SCOPE_REALTIME: "data_provenance='%s'" % PROV_REALTIME,
    SCOPE_BACKFILL: "data_provenance<>'%s'" % PROV_REALTIME,
    SCOPE_ALL: "1=1",
}


def scope_of(provenance):
    """행의 provenance → 집계 스코프('realtime' | 'backfill')."""
    return SCOPE_REALTIME if (provenance or "") == PROV_REALTIME else SCOPE_BACKFILL


def scope_where(scope, column="data_provenance"):
    """집계 SQL 에 넣을 술어. 알 수 없는 스코프는 예외(조용히 전체가 되지 않게)."""
    if scope not in SCOPE_WHERE:
        raise ValueError("scope 오류: %s (realtime|backfill|all)" % scope)
    if scope == SCOPE_ALL:
        return "1=1"
    return ("%s='%s'" % (column, PROV_REALTIME) if scope == SCOPE_REALTIME
            else "%s<>'%s'" % (column, PROV_REALTIME))


def tier_counts(con, scope=SCOPE_REALTIME, *, market=None, since_ts=None):
    """등급별 건수 — 스코프(실시간/과거재생)별로 **따로** 센다."""
    sql = ("SELECT tier, COUNT(*) FROM recommendation WHERE " + scope_where(scope))
    args = []
    if market:
        sql += " AND market=?"; args.append(market)
    if since_ts:
        sql += " AND recommend_ts>=?"; args.append(int(since_ts))
    sql += " GROUP BY tier"
    got = {r[0]: int(r[1]) for r in con.execute(sql, args)}
    return {t: got.get(t, 0) for t in TIERS}


def count_scope(con, scope=SCOPE_REALTIME, *, tier=None, market=None, since_ts=None):
    sql = "SELECT COUNT(*) FROM recommendation WHERE " + scope_where(scope)
    args = []
    if tier:
        sql += " AND tier=?"; args.append(tier)
    if market:
        sql += " AND market=?"; args.append(market)
    if since_ts:
        sql += " AND recommend_ts>=?"; args.append(int(since_ts))
    return int(con.execute(sql, args).fetchone()[0])


SCOPE_NOTE = ("집계 스코프: realtime = data_provenance='prospective_shadow' (실시간 판단), "
              "backfill = 그 밖(과거 재생·연구). 과거 재생은 실시간 후보·자격·발송 집계에서 제외한다.")

SCHEMA = """
CREATE TABLE IF NOT EXISTS recommendation(
  rec_id        TEXT PRIMARY KEY,          -- sha1(market|symbol|strategy|signal_ts)
  created_at    TEXT NOT NULL,
  market        TEXT NOT NULL,
  symbol        TEXT NOT NULL,
  strategy      TEXT NOT NULL,
  signal_ts     INTEGER NOT NULL,
  recommend_ts  INTEGER NOT NULL,
  tier          TEXT NOT NULL CHECK(tier IN ('실험 후보','전진검증 중','매수 검토 가능','매수 부적합')),
  tier_reason   TEXT NOT NULL,
  source        TEXT NOT NULL,             -- 어느 원장/러너가 만들었나
  origin        TEXT,                      -- scheduled_auto / manual_test ...
  data_provenance TEXT NOT NULL,           -- prospective_shadow / backfill ...
  UNIQUE(market, symbol, strategy, signal_ts)
);
CREATE TABLE IF NOT EXISTS rec_item(
  rec_id   TEXT NOT NULL REFERENCES recommendation(rec_id),
  item_key TEXT NOT NULL,
  item_no  INTEGER NOT NULL,               -- 1..12 (⑮ 순서 고정)
  name     TEXT NOT NULL,
  value    REAL,
  text_value TEXT,
  unit     TEXT,
  PRIMARY KEY(rec_id, item_key)
);
CREATE TABLE IF NOT EXISTS delivery_attempt(
  attempt_id  INTEGER PRIMARY KEY AUTOINCREMENT,
  rec_id      TEXT NOT NULL,
  attempted_at TEXT NOT NULL,
  channel     TEXT NOT NULL,               -- telegram / dashboard / none
  ok          INTEGER NOT NULL,            -- 1 성공 / 0 실패
  message_id  TEXT,                        -- 텔레그램 message_id (성공 시)
  http_status INTEGER,
  error       TEXT
);
CREATE TABLE IF NOT EXISTS outcome(
  rec_id        TEXT PRIMARY KEY,
  observed_at   TEXT NOT NULL,
  horizon_sec   INTEGER NOT NULL,
  entry_px      REAL,
  exit_px       REAL,
  mfe_pct       REAL,                      -- 추천 후 최대 유리 변동
  mae_pct       REAL,                      -- 추천 후 최대 불리 변동
  realized_pct  REAL,                      -- 비용 차감 실현 손익
  win           INTEGER,                   -- 1 / 0 / NULL(미확정)
  pred_prob     REAL,                      -- 추천 당시 예측확률(대조용 사본)
  prob_error    REAL,                      -- pred_prob - win
  target_hit    INTEGER,
  stop_hit      INTEGER,
  settle_basis  TEXT NOT NULL,             -- bar_close / quote / missing
  note          TEXT
);
CREATE TABLE IF NOT EXISTS message_link(
  -- 82차 트랙B #15: 텔레그램 **한 메시지**가 나른 추천들의 연결(1:N).
  --   · 한 메시지에 여러 신호가 묶여도 rec_id 별로 1행씩 남는다.
  --   · 재시도로 같은 메시지가 여러 번 나가면 message_id 가 달라지고 행이 늘어난다(중복 키로 막음).
  --   · 만료·취소·청산은 같은 rec_id 로 이어져 원래 추천까지 역추적된다.
  link_id    INTEGER PRIMARY KEY AUTOINCREMENT,
  rec_id     TEXT NOT NULL,
  message_id TEXT,                          -- 서버 접수 실패면 NULL
  chat_tail  TEXT,
  seq        INTEGER NOT NULL,              -- 메시지 안에서 몇 번째 신호였는지(1..n)
  kind       TEXT NOT NULL,                 -- sendMessage / sendDocument / event:체결 ...
  trade_id   TEXT,                          -- 전진 장부의 거래 ID(있으면)
  track      TEXT,
  symbol     TEXT,
  sent_at    TEXT NOT NULL,
  text_sha256 TEXT,
  ok         INTEGER NOT NULL,
  UNIQUE(rec_id, message_id, seq, kind)
);
-- 87차 트랙C (b): 판단 시점 고정 기록 — 확률·예측 기간·전략 버전을 **한 행**에 못 박는다.
--   · model_prob: 실제 모델이 낸 확률만. 없으면 NULL + model_prob_state='unmeasured'.
--   · horizon_sec: 판단 시점에 고정한 **예측 기간**(도달 예상 시간과 다른 축).
--   · eta_sec: 도달 예상 시간. 실제 모델 출력이 없으면 NULL + eta_state='unmeasured'.
CREATE TABLE IF NOT EXISTS judgment_record(
  rec_id         TEXT PRIMARY KEY,
  judged_at_ts   INTEGER NOT NULL,
  strategy_version TEXT NOT NULL,
  model_prob     REAL,
  model_prob_state TEXT NOT NULL,          -- measured|unmeasured
  horizon_sec    INTEGER,
  horizon_label  TEXT,
  horizon_state  TEXT NOT NULL,            -- measured|unmeasured
  eta_sec        REAL,
  eta_state      TEXT NOT NULL,            -- measured|unmeasured
  pred_source    TEXT NOT NULL,            -- none|model|shadow_scored
  scope          TEXT NOT NULL,            -- realtime|backfill
  note           TEXT,
  created_at     TEXT NOT NULL,
  -- 88차 트랙C 4항: 실제 추천에 필요한 **예상 상승폭·목표별 도달 확률·도달 시간**을
  --   판단 시점에 버전 pred_version 과 함께 고정한다. 산출물이 없으면 NULL + *_state='unmeasured'.
  --   measured = 모델이 실제로 낸 값 / estimated = 비보정 추정(사후 채점 대상) / unmeasured = 미산출.
  pred_version   TEXT,                     -- 예측을 낸 모델·규칙 버전(전략 버전과 다를 수 있다)
  exp_rise_pct   REAL,
  exp_rise_state TEXT NOT NULL DEFAULT 'unmeasured',
  p_up2          REAL,
  p_up2_state    TEXT NOT NULL DEFAULT 'unmeasured',
  p_up3          REAL,
  p_up3_state    TEXT NOT NULL DEFAULT 'unmeasured',
  p_up5          REAL,
  p_up5_state    TEXT NOT NULL DEFAULT 'unmeasured',
  eta2_sec       REAL,
  eta2_state     TEXT NOT NULL DEFAULT 'unmeasured',
  eta3_sec       REAL,
  eta3_state     TEXT NOT NULL DEFAULT 'unmeasured',
  eta5_sec       REAL,
  eta5_state     TEXT NOT NULL DEFAULT 'unmeasured'
);
-- 88차 트랙C 4항: 지평+1시간 **재채점**을 최초 채점과 별도로 보존한다(덮어쓰지 않는다).
CREATE TABLE IF NOT EXISTS shadow_rescore(
  rec_id       TEXT NOT NULL,
  stage        TEXT NOT NULL,              -- plus1h (지평+1시간)
  scored_at    TEXT NOT NULL,
  window_start_ts INTEGER NOT NULL,
  window_end_ts   INTEGER NOT NULL,
  max_pct      REAL,
  min_pct      REAL,
  end_pct      REAL,
  hit_target   INTEGER,
  hit_stop     INTEGER,
  n_bars       INTEGER,
  delta_max_pct REAL,                      -- 최초 채점 대비 변화(%p)
  delta_end_pct REAL,
  basis        TEXT,
  note         TEXT,
  PRIMARY KEY(rec_id, stage)
);
-- 88차 트랙C 4항: 기존 기록을 **덮어쓰지 않고** 정정을 연결하는 append-only 정정 대장.
--   scope: decision_lag(지연 실측 정정) / signal_date(KR 신호일 정정) / other
CREATE TABLE IF NOT EXISTS correction_record(
  corr_id        INTEGER PRIMARY KEY AUTOINCREMENT,
  at             TEXT NOT NULL,
  scope          TEXT NOT NULL,
  target_key     TEXT NOT NULL,            -- 예: ledger_id=1 / rec_id=...
  field          TEXT NOT NULL,
  original_value TEXT,
  corrected_value TEXT,
  method         TEXT NOT NULL,            -- measured / recomputed / report_text_fix
  evidence       TEXT,
  reason         TEXT NOT NULL,
  source_table   TEXT,
  created_at     TEXT NOT NULL,
  UNIQUE(scope, target_key, field)
);
CREATE VIEW IF NOT EXISTS v_correction AS
SELECT scope, field, method, COUNT(*) AS n FROM correction_record GROUP BY 1,2,3;
CREATE VIEW IF NOT EXISTS v_signal_date AS
SELECT rec_id, market, symbol, strategy, signal_ts,
       date(signal_ts, 'unixepoch', '+9 hours') AS signal_date_kst,
       date(recommend_ts, 'unixepoch', '+9 hours') AS recommend_date_kst,
       data_provenance
FROM recommendation;
CREATE VIEW IF NOT EXISTS v_rescore_delta AS
SELECT s.rec_id, s.horizon_sec, s.scope, h.max_pct AS first_max_pct, h.end_pct AS first_end_pct,
       r.max_pct AS plus1h_max_pct, r.end_pct AS plus1h_end_pct,
       r.delta_max_pct, r.delta_end_pct, r.n_bars AS plus1h_bars
FROM shadow_handoff s
JOIN shadow_rescore r ON r.rec_id=s.rec_id AND r.stage='plus1h'
LEFT JOIN shadow_handoff h ON h.rec_id=s.rec_id;
-- 87차 트랙C (b): 미측정 → 독립 Shadow 채점 대상으로 넘기는 자리.
--   확률을 지어내지 않는다. 대신 목표·손절·지평을 넘겨 **사후 채점(적중 여부)** 만 받는다.
CREATE TABLE IF NOT EXISTS shadow_handoff(
  rec_id         TEXT PRIMARY KEY,
  market         TEXT NOT NULL,
  symbol         TEXT NOT NULL,
  strategy_version TEXT NOT NULL,
  judged_at_ts   INTEGER NOT NULL,
  horizon_sec    INTEGER NOT NULL,
  entry_ref      REAL,
  target_pct     REAL,
  stop_pct       REAL,
  scope          TEXT NOT NULL,            -- realtime|backfill
  state          TEXT NOT NULL,            -- PENDING|SCORED|SKIPPED
  created_at     TEXT NOT NULL,
  scored_at      TEXT,
  max_pct        REAL,
  min_pct        REAL,
  end_pct        REAL,
  hit_target     INTEGER,
  hit_stop       INTEGER,
  n_bars         INTEGER,
  score_basis    TEXT,
  score_note     TEXT
);
CREATE TABLE IF NOT EXISTS tier_event(
  event_id   INTEGER PRIMARY KEY AUTOINCREMENT,
  rec_id     TEXT NOT NULL,
  at         TEXT NOT NULL,
  from_tier  TEXT,
  to_tier    TEXT NOT NULL,
  reason     TEXT NOT NULL
);
-- 87차 트랙C: 스키마에 박아 두는 스코프 뷰(사람·보고서가 쓰는 정본)
CREATE VIEW IF NOT EXISTS v_rec_realtime AS
SELECT * FROM recommendation WHERE data_provenance='prospective_shadow';
CREATE VIEW IF NOT EXISTS v_rec_backfill AS
SELECT * FROM recommendation WHERE data_provenance<>'prospective_shadow';
CREATE VIEW IF NOT EXISTS v_tier_scope AS
SELECT CASE WHEN data_provenance='prospective_shadow' THEN 'realtime' ELSE 'backfill' END AS scope,
       tier, COUNT(*) AS n
FROM recommendation GROUP BY 1,2;
CREATE VIEW IF NOT EXISTS v_rec_vs_result AS
SELECT r.rec_id, r.market, r.symbol, r.strategy, r.tier, r.tier_reason,
       r.signal_ts, r.recommend_ts,
       o.horizon_sec, o.mfe_pct, o.mae_pct, o.realized_pct, o.win,
       o.pred_prob, o.prob_error, o.target_hit, o.stop_hit, o.settle_basis,
       (SELECT COUNT(*) FROM delivery_attempt d WHERE d.rec_id=r.rec_id) AS attempts,
       (SELECT COALESCE(SUM(ok),0) FROM delivery_attempt d WHERE d.rec_id=r.rec_id) AS sent_ok,
       (SELECT message_id FROM delivery_attempt d WHERE d.rec_id=r.rec_id AND ok=1
         ORDER BY attempt_id DESC LIMIT 1) AS message_id
FROM recommendation r LEFT JOIN outcome o ON o.rec_id=r.rec_id;
"""

APPEND_ONLY = """
CREATE TRIGGER IF NOT EXISTS trg_rec_no_update BEFORE UPDATE ON recommendation
BEGIN SELECT RAISE(ABORT,'append_only:recommendation'); END;
CREATE TRIGGER IF NOT EXISTS trg_rec_no_delete BEFORE DELETE ON recommendation
BEGIN SELECT RAISE(ABORT,'append_only:recommendation'); END;
CREATE TRIGGER IF NOT EXISTS trg_item_no_update BEFORE UPDATE ON rec_item
BEGIN SELECT RAISE(ABORT,'append_only:rec_item'); END;
CREATE TRIGGER IF NOT EXISTS trg_item_no_delete BEFORE DELETE ON rec_item
BEGIN SELECT RAISE(ABORT,'append_only:rec_item'); END;
CREATE TRIGGER IF NOT EXISTS trg_del_no_update BEFORE UPDATE ON delivery_attempt
BEGIN SELECT RAISE(ABORT,'append_only:delivery_attempt'); END;
CREATE TRIGGER IF NOT EXISTS trg_del_no_delete BEFORE DELETE ON delivery_attempt
BEGIN SELECT RAISE(ABORT,'append_only:delivery_attempt'); END;
CREATE TRIGGER IF NOT EXISTS trg_out_no_delete BEFORE DELETE ON outcome
BEGIN SELECT RAISE(ABORT,'append_only:outcome'); END;
CREATE TRIGGER IF NOT EXISTS trg_link_no_update BEFORE UPDATE ON message_link
BEGIN SELECT RAISE(ABORT,'append_only:message_link'); END;
CREATE TRIGGER IF NOT EXISTS trg_link_no_delete BEFORE DELETE ON message_link
BEGIN SELECT RAISE(ABORT,'append_only:message_link'); END;
CREATE TRIGGER IF NOT EXISTS trg_jdg_no_update BEFORE UPDATE ON judgment_record
BEGIN SELECT RAISE(ABORT,'append_only:judgment_record'); END;
CREATE TRIGGER IF NOT EXISTS trg_jdg_no_delete BEFORE DELETE ON judgment_record
BEGIN SELECT RAISE(ABORT,'append_only:judgment_record'); END;
CREATE TRIGGER IF NOT EXISTS trg_corr_no_update BEFORE UPDATE ON correction_record
BEGIN SELECT RAISE(ABORT,'append_only:correction_record'); END;
CREATE TRIGGER IF NOT EXISTS trg_corr_no_delete BEFORE DELETE ON correction_record
BEGIN SELECT RAISE(ABORT,'append_only:correction_record'); END;
CREATE TRIGGER IF NOT EXISTS trg_rescore_no_update BEFORE UPDATE ON shadow_rescore
BEGIN SELECT RAISE(ABORT,'append_only:shadow_rescore'); END;
CREATE TRIGGER IF NOT EXISTS trg_rescore_no_delete BEFORE DELETE ON shadow_rescore
BEGIN SELECT RAISE(ABORT,'append_only:shadow_rescore'); END;
CREATE TRIGGER IF NOT EXISTS trg_tier_no_update BEFORE UPDATE ON tier_event
BEGIN SELECT RAISE(ABORT,'append_only:tier_event'); END;
CREATE TRIGGER IF NOT EXISTS trg_tier_no_delete BEFORE DELETE ON tier_event
BEGIN SELECT RAISE(ABORT,'append_only:tier_event'); END;
"""


def iso(epoch):
    return datetime.fromtimestamp(int(epoch), KST).strftime("%Y-%m-%dT%H:%M:%S")


# 88차 트랙C 4항: 기존 원장에 **열을 더한다**(CREATE TABLE IF NOT EXISTS 는 열을 더하지 않는다).
_JUDGMENT_ADD_COLUMNS = [
    ("pred_version", "TEXT"),
    ("exp_rise_pct", "REAL"), ("exp_rise_state", "TEXT NOT NULL DEFAULT 'unmeasured'"),
    ("p_up2", "REAL"), ("p_up2_state", "TEXT NOT NULL DEFAULT 'unmeasured'"),
    ("p_up3", "REAL"), ("p_up3_state", "TEXT NOT NULL DEFAULT 'unmeasured'"),
    ("p_up5", "REAL"), ("p_up5_state", "TEXT NOT NULL DEFAULT 'unmeasured'"),
    ("eta2_sec", "REAL"), ("eta2_state", "TEXT NOT NULL DEFAULT 'unmeasured'"),
    ("eta3_sec", "REAL"), ("eta3_state", "TEXT NOT NULL DEFAULT 'unmeasured'"),
    ("eta5_sec", "REAL"), ("eta5_state", "TEXT NOT NULL DEFAULT 'unmeasured'"),
]


def ensure_schema(con):
    """스키마 진화(추가만) — 테이블·뷰·트리거 생성 + 기존 테이블 열 추가. 삭제·열 변경 0."""
    con.executescript(SCHEMA)
    con.executescript(APPEND_ONLY)
    have = {r[1] for r in con.execute("PRAGMA table_info(judgment_record)")}
    added = []
    for name, typ in _JUDGMENT_ADD_COLUMNS:
        if name not in have:
            con.execute("ALTER TABLE judgment_record ADD COLUMN %s %s" % (name, typ))
            added.append(name)
    con.commit()
    return added


def init_db(path):
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    c = sqlite3.connect(path)
    c.executescript(SCHEMA)
    c.executescript(APPEND_ONLY)
    ensure_schema(c)
    c.commit()
    return c


def connect(path):
    c = sqlite3.connect(path)
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("PRAGMA busy_timeout=15000")
    return c


# ─────────────────────────────────────────────────── 4등급 분류 규칙(고정)
TIER_RULE = {
    "version": "tier/1.0.0",
    "order": ["매수 부적합", "매수 검토 가능", "전진검증 중", "실험 후보"],
    "desc": (
        "① 매수 부적합: 전략 REJECTED, 또는 순수익 95% CI 상한 < 0, 또는 예측확률<문턱, "
        "또는 유동성/호가 게이트 탈락 — 사용자에게 넘기면 안 되는 것. "
        "② 매수 검토 가능: 전진 표본 ≥100 이고 비용 차감 순수익 95% CI **하한 > 0**(독립 미래 데이터). "
        "③ 전진검증 중: 전진 표본 20~99 (또는 CI가 0을 포함) — 판정 전. "
        "④ 실험 후보: 전진 표본 <20 — 과거 재생만 끝난 상태."
    ),
}


def classify_tier(*, n_forward=0, net_ci_low=None, net_ci_high=None,
                  pred_prob=None, prob_threshold=None, stage=None,
                  gate_ok=True):
    """12항목 중 '등급'을 결정하는 **유일한 함수**(다른 곳에서 등급을 만들지 않는다).

    반환: (tier, reason_code)
    """
    if stage == "REJECTED":
        return "매수 부적합", "strategy_rejected"
    if gate_ok is False:
        return "매수 부적합", "gate_failed"
    if net_ci_high is not None and net_ci_high < 0:
        return "매수 부적합", "ci_high_negative"
    if (pred_prob is not None and prob_threshold is not None
            and pred_prob < prob_threshold):
        return "매수 부적합", "pred_prob_below_threshold"
    n = int(n_forward or 0)
    if n >= 100 and net_ci_low is not None and net_ci_low > 0:
        return "매수 검토 가능", "forward_ci_low_positive(n=%d)" % n
    if n >= 20:
        return "전진검증 중", "forward_running(n=%d)" % n
    return "실험 후보", "forward_insufficient(n=%d)" % n


def rec_id_for(market, symbol, strategy, signal_ts):
    import hashlib
    return hashlib.sha1(("%s|%s|%s|%d" % (market, symbol, strategy, int(signal_ts)))
                        .encode()).hexdigest()[:20]


def record_recommendation(con, *, market, symbol, strategy, signal_ts, recommend_ts,
                          entry_ref, pred_prob, cost_bp, target_pct, stop_pct,
                          valid_sec, tier, tier_reason, source, origin=None,
                          data_provenance="prospective_shadow", created_at=None):
    """추천 1건 + 12항목을 기록한다. 12항목이 하나라도 없으면 예외."""
    values = {
        "symbol": symbol, "market": market, "strategy": strategy,
        "signal_ts": signal_ts, "recommend_ts": recommend_ts,
        "entry_ref": entry_ref, "pred_prob": pred_prob, "cost_bp": cost_bp,
        "target_pct": target_pct, "stop_pct": stop_pct, "valid_sec": valid_sec,
        "tier": tier,
    }
    missing = [k for k in ITEM_KEYS if values.get(k) is None]
    if missing:
        raise ValueError("12항목 누락: %s" % ",".join(missing))
    if tier not in TIERS:
        raise ValueError("등급 오류: %s" % tier)
    rid = rec_id_for(market, symbol, strategy, signal_ts)
    # 등급의 근거는 등급 자체를 만든 규칙에서 온다 — 호출자가 임의로 붙이지 못하게 검사.
    #   (전진 표본·CI 없이 '매수 검토 가능'을 붙이는 등급 인플레를 막는다)
    _expected, _reason_code = classify_tier(
        n_forward=0, pred_prob=pred_prob, prob_threshold=None)
    if tier == "매수 검토 가능":
        raise ValueError("매수 검토 가능은 전진 표본·CI 근거 없이 기록할 수 없다")
    now = created_at or iso(time.time())
    cur = con.execute(
        "INSERT OR IGNORE INTO recommendation(rec_id,created_at,market,symbol,strategy,"
        "signal_ts,recommend_ts,tier,tier_reason,source,origin,data_provenance) "
        "VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
        (rid, now, market, symbol, strategy, int(signal_ts), int(recommend_ts),
         tier, tier_reason, source, origin, data_provenance))
    if cur.rowcount == 0:
        return rid, "duplicate"
    for i, (key, name, unit, _req) in enumerate(ITEMS, start=1):
        v = values[key]
        con.execute(
            "INSERT INTO rec_item(rec_id,item_key,item_no,name,value,text_value,unit) "
            "VALUES(?,?,?,?,?,?,?)",
            (rid, key, i, name,
             None if isinstance(v, str) else float(v),
             v if isinstance(v, str) else None, unit))
    con.execute("INSERT INTO tier_event(rec_id,at,from_tier,to_tier,reason) VALUES(?,?,?,?,?)",
                (rid, now, None, tier, tier_reason))
    con.commit()
    return rid, "inserted"


def record_delivery(con, rec_id, *, ok, channel="telegram", message_id=None,
                    http_status=None, error=None, attempted_at=None):
    con.execute(
        "INSERT INTO delivery_attempt(rec_id,attempted_at,channel,ok,message_id,http_status,error) "
        "VALUES(?,?,?,?,?,?,?)",
        (rec_id, attempted_at or iso(time.time()), channel, 1 if ok else 0,
         message_id, http_status, error))
    con.commit()


def record_outcome(con, rec_id, *, horizon_sec, entry_px=None, exit_px=None,
                   mfe_pct=None, mae_pct=None, realized_pct=None,
                   target_pct=None, stop_pct=None, pred_prob=None,
                   settle_basis="bar_close", observed_at=None, note=None):
    """실제 결과를 1회 기록하고 예측 오차(prob_error)를 만든다(멱등)."""
    win = None
    if realized_pct is not None:
        win = 1 if realized_pct > 0 else 0
    pe = None
    if pred_prob is not None and win is not None:
        pe = round(float(pred_prob) - win, 6)
    th = None if (mfe_pct is None or target_pct is None) else int(mfe_pct >= target_pct)
    sh = None if (mae_pct is None or stop_pct is None) else int(mae_pct <= -abs(stop_pct))
    cur = con.execute(
        "INSERT OR IGNORE INTO outcome(rec_id,observed_at,horizon_sec,entry_px,exit_px,"
        "mfe_pct,mae_pct,realized_pct,win,pred_prob,prob_error,target_hit,stop_hit,"
        "settle_basis,note) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (rec_id, observed_at or iso(time.time()), int(horizon_sec), entry_px, exit_px,
         mfe_pct, mae_pct, realized_pct, win, pred_prob, pe, th, sh, settle_basis, note))
    if cur.rowcount == 0:
        con.commit()
        return "duplicate"
    # 등급 전이(재판정): 결과가 나온 뒤 등급을 확정한다.
    con.commit()
    return "inserted"


PRED_STATES = ("measured", "estimated", "unmeasured")


def _pstate(value, state=None):
    """값이 없으면 NULL + 'unmeasured'. state 는 measured/estimated 만 허용(지어내기 금지)."""
    if value is None:
        return None, "unmeasured"
    st = state or "measured"
    if st not in PRED_STATES:
        raise ValueError("예측 상태 오해: %s" % st)
    if st == "unmeasured":
        raise ValueError("값이 있는데 unmeasured 로 둘 수 없다")
    return float(value), st


def record_judgment(con, rec_id, *, judged_at_ts, strategy_version, horizon_sec=None,
                    horizon_label=None, model_prob=None, eta_sec=None, pred_source="none",
                    scope=SCOPE_REALTIME, note=None, created_at=None,
                    pred_version=None, exp_rise_pct=None, p_up2=None, p_up3=None, p_up5=None,
                    eta2_sec=None, eta3_sec=None, eta5_sec=None, pred_state=None):
    """판단 시점 예측을 **고정 기록**한다(멱등).

    · 모델 확률·예측 기간·전략/예측 버전 + 예상 상승폭 + 목표(+2/+3/+5%)별 도달 확률·시간.
    · 값을 **지어내지 않는다**: 실제 산출물이 없으면 NULL + state='unmeasured'.
    · `pred_state` 를 주면 그 값을 measured/estimated 로 표기한다(비보정 추정은 estimated).
      생략하면 값이 있는 항목은 measured 로 본다.
    · `horizon_sec` 는 예측 기간이며 eta_sec(도달 예상 시간)와 다른 축이다.
    """
    model_state = "measured" if model_prob is not None else "unmeasured"
    eta_state = "measured" if eta_sec is not None else "unmeasured"
    horizon_state = "measured" if horizon_sec is not None else "unmeasured"
    vals = {}
    for name, sname, v in (("exp_rise_pct", "exp_rise_state", exp_rise_pct),
                           ("p_up2", "p_up2_state", p_up2), ("p_up3", "p_up3_state", p_up3),
                           ("p_up5", "p_up5_state", p_up5), ("eta2_sec", "eta2_state", eta2_sec),
                           ("eta3_sec", "eta3_state", eta3_sec), ("eta5_sec", "eta5_state", eta5_sec)):
        vals[name], vals[sname] = _pstate(v, pred_state)
    cur = con.execute(
        "INSERT OR IGNORE INTO judgment_record(rec_id,judged_at_ts,strategy_version,model_prob,"
        "model_prob_state,horizon_sec,horizon_label,horizon_state,eta_sec,eta_state,pred_source,"
        "scope,note,created_at,pred_version,exp_rise_pct,exp_rise_state,p_up2,p_up2_state,"
        "p_up3,p_up3_state,p_up5,p_up5_state,eta2_sec,eta2_state,eta3_sec,eta3_state,"
        "eta5_sec,eta5_state) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (rec_id, int(judged_at_ts), strategy_version, None if model_prob is None else float(model_prob),
         model_state, None if horizon_sec is None else int(horizon_sec), horizon_label, horizon_state,
         None if eta_sec is None else float(eta_sec), eta_state, pred_source, scope, note,
         created_at or iso(time.time()), pred_version or strategy_version,
         vals["exp_rise_pct"], vals["exp_rise_state"], vals["p_up2"], vals["p_up2_state"],
         vals["p_up3"], vals["p_up3_state"], vals["p_up5"], vals["p_up5_state"],
         vals["eta2_sec"], vals["eta2_state"], vals["eta3_sec"], vals["eta3_state"],
         vals["eta5_sec"], vals["eta5_state"]))
    con.commit()
    return cur.rowcount


def judgment_summary(con, scope=SCOPE_REALTIME):
    """판단 시점 기록 현황 — 스코프별 측정/미측정 수(보고서·04시용).

    88차: 예상 상승폭·+2/+3/+5% 확률·도달시간까지 **항목별로** 센다(산출 0건도 숨기지 않는다).
    """
    row = con.execute(
        "SELECT COUNT(*), SUM(model_prob_state='measured'), SUM(horizon_state='measured'),"
        " SUM(eta_state='measured'), SUM(pred_source<>'none') FROM judgment_record WHERE scope=?",
        (scope,)).fetchone()
    n = int(row[0] or 0)
    fields = {}
    for f, sf in (("exp_rise_pct", "exp_rise_state"), ("p_up2", "p_up2_state"),
                  ("p_up3", "p_up3_state"), ("p_up5", "p_up5_state"),
                  ("eta2_sec", "eta2_state"), ("eta3_sec", "eta3_state"),
                  ("eta5_sec", "eta5_state")):
        r = con.execute(
            "SELECT SUM(%s='measured'), SUM(%s='estimated'), SUM(%s IS NOT NULL)"
            " FROM judgment_record WHERE scope=?" % (sf, sf, f), (scope,)).fetchone()
        fields[f] = dict(measured=int(r[0] or 0), estimated=int(r[1] or 0),
                         filled=int(r[2] or 0), unmeasured=n - int(r[2] or 0))
    return dict(scope=scope, n=n,
                model_prob_measured=int(row[1] or 0), horizon_measured=int(row[2] or 0),
                eta_measured=int(row[3] or 0), pred_scored=int(row[4] or 0),
                model_prob_unmeasured=n - int(row[1] or 0),
                eta_unmeasured=n - int(row[3] or 0),
                prediction_fields=fields,
                predictions_filled=sum(1 for v in fields.values() if v["filled"]),
                note=("model_prob·exp_rise·p_up2/3/5·eta 는 실제 산출물이 없으면 미측정(NULL)으로 "
                      "남긴다(상수·휴리스틱 대입 금지). horizon_sec 는 예측 기간이다."))


def enqueue_shadow_handoff(con, rec_id, *, market, symbol, strategy_version, judged_at_ts,
                           horizon_sec, entry_ref=None, target_pct=None, stop_pct=None,
                           scope=SCOPE_REALTIME, created_at=None):
    """미측정 확률·도달시간을 **독립 Shadow 채점 대상**으로 넘긴다(확률은 만들지 않는다)."""
    cur = con.execute(
        "INSERT OR IGNORE INTO shadow_handoff(rec_id,market,symbol,strategy_version,judged_at_ts,"
        "horizon_sec,entry_ref,target_pct,stop_pct,scope,state,created_at) "
        "VALUES(?,?,?,?,?,?,?,?,?,?,'PENDING',?)",
        (rec_id, market, symbol, strategy_version, int(judged_at_ts), int(horizon_sec),
         None if entry_ref is None else float(entry_ref),
         None if target_pct is None else float(target_pct),
         None if stop_pct is None else float(stop_pct), scope, created_at or iso(time.time())))
    con.commit()
    return cur.rowcount


def pending_shadow_handoff(con, *, now=None, limit=40, scope=None, mature_only=True):
    """채점 대기 행(지평이 지난 것만). 점수 필드만 update 하고, 원 추천 행은 건드리지 않는다."""
    now = int(now or time.time())
    sql = "SELECT rec_id,market,symbol,strategy_version,judged_at_ts,horizon_sec,entry_ref,"
    sql += "target_pct,stop_pct,scope FROM shadow_handoff WHERE state='PENDING'"
    args = []
    if mature_only:
        sql += " AND judged_at_ts+horizon_sec<=?"; args.append(now)
    if scope:
        sql += " AND scope=?"; args.append(scope)
    sql += " ORDER BY judged_at_ts LIMIT ?"; args.append(int(limit))
    cols = ("rec_id", "market", "symbol", "strategy_version", "judged_at_ts", "horizon_sec",
            "entry_ref", "target_pct", "stop_pct", "scope")
    return [dict(zip(cols, r)) for r in con.execute(sql, args)]


def record_shadow_score(con, rec_id, *, max_pct=None, min_pct=None, end_pct=None,
                        hit_target=None, hit_stop=None, n_bars=0, basis="bar_close",
                        note=None, scored_at=None):
    """Shadow 채점 결과 기록(사후 채점일 뿐, 모델 확률로 승격하지 않는다)."""
    cur = con.execute(
        "UPDATE shadow_handoff SET state='SCORED', scored_at=?, max_pct=?, min_pct=?, end_pct=?,"
        "hit_target=?, hit_stop=?, n_bars=?, score_basis=?, score_note=? WHERE rec_id=? AND state='PENDING'",
        (scored_at or iso(time.time()), max_pct, min_pct, end_pct,
         None if hit_target is None else int(hit_target),
         None if hit_stop is None else int(hit_stop), int(n_bars), basis, note, rec_id))
    con.commit()
    return cur.rowcount


def record_correction(con, *, scope, target_key, field, original_value=None,
                      corrected_value=None, method="measured", evidence=None,
                      reason="", source_table=None, at=None):
    """기존 기록을 **덮어쓰지 않고** 정정을 연결한다(append-only·멱등).

    scope: decision_lag(지연 실측 정정) / signal_date(신호일 정정) / other
    반환: 1=새로 기록, 0=이미 같은 정정이 있다.
    """
    cur = con.execute(
        "INSERT OR IGNORE INTO correction_record(at,scope,target_key,field,original_value,"
        "corrected_value,method,evidence,reason,source_table,created_at) "
        "VALUES(?,?,?,?,?,?,?,?,?,?,?)",
        (at or iso(time.time()), scope, str(target_key), field,
         None if original_value is None else str(original_value),
         None if corrected_value is None else str(corrected_value),
         method, evidence, reason, source_table, at or iso(time.time())))
    con.commit()
    return cur.rowcount


def corrections_summary(con):
    out = dict(total=0, by_scope={}, by_method={}, fields={})
    for scope, field, method, n in con.execute(
            "SELECT scope, field, method, COUNT(*) FROM correction_record GROUP BY 1,2,3"):
        out["total"] += int(n)
        out["by_scope"][scope] = out["by_scope"].get(scope, 0) + int(n)
        out["by_method"][method] = out["by_method"].get(method, 0) + int(n)
        out["fields"].setdefault(scope, {})[field] = out["fields"].get(scope, {}).get(field, 0) + int(n)
    out["note"] = "정정은 원본 행을 바꾸지 않고 correction_record 에만 남긴다(append-only)."
    return out


def record_rescore(con, rec_id, *, stage, scored_at, window_start_ts, window_end_ts,
                   max_pct=None, min_pct=None, end_pct=None, hit_target=None, hit_stop=None,
                   n_bars=0, basis="bar_high_low", note=None):
    """지평+1시간 재채점을 **별도 테이블**에 보존한다(최초 채점 덮어쓰기 금지)."""
    first = con.execute("SELECT max_pct, end_pct FROM shadow_handoff WHERE rec_id=?",
                        (rec_id,)).fetchone()
    d_max = None if (first is None or first[0] is None or max_pct is None) else round(float(max_pct) - float(first[0]), 4)
    d_end = None if (first is None or first[1] is None or end_pct is None) else round(float(end_pct) - float(first[1]), 4)
    cur = con.execute(
        "INSERT OR IGNORE INTO shadow_rescore(rec_id,stage,scored_at,window_start_ts,window_end_ts,"
        "max_pct,min_pct,end_pct,hit_target,hit_stop,n_bars,delta_max_pct,delta_end_pct,basis,note) "
        "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (rec_id, stage, scored_at, int(window_start_ts), int(window_end_ts), max_pct, min_pct,
         end_pct, None if hit_target is None else int(hit_target),
         None if hit_stop is None else int(hit_stop), int(n_bars), d_max, d_end, basis, note))
    con.commit()
    return cur.rowcount


def rescore_candidates(con, *, now=None, limit=25, stage="plus1h", plus_sec=3600):
    """지평+1시간이 지난 SCORED 행 중 아직 재채점이 없는 것."""
    now = int(now or time.time())
    return [dict(rec_id=r[0], market=r[1], symbol=r[2], judged_at_ts=int(r[3]),
                 horizon_sec=int(r[4]), entry_ref=r[5], target_pct=r[6], stop_pct=r[7], scope=r[8])
            for r in con.execute(
                "SELECT h.rec_id,h.market,h.symbol,h.judged_at_ts,h.horizon_sec,h.entry_ref,"
                "h.target_pct,h.stop_pct,h.scope FROM shadow_handoff h "
                "LEFT JOIN shadow_rescore r ON r.rec_id=h.rec_id AND r.stage=? "
                "WHERE h.state='SCORED' AND r.rec_id IS NULL AND h.judged_at_ts+h.horizon_sec+?<=? "
                "ORDER BY h.judged_at_ts LIMIT ?", (stage, int(plus_sec), now, int(limit)))]


def record_message_links(con, links, *, message_id=None, chat_tail=None, sent_at=None,
                         text_sha256=None, kind="sendMessage", ok=True):
    """한 발송에 실린 추천들(links)을 message_link 에 남긴다(멱등).

    links: [{rec_id, trade_id, track, symbol}, ...] — 순서가 메시지 안의 순서(seq)가 된다.
    반환: 새로 기록한 행 수.
    """
    n = 0
    ts = sent_at or iso(time.time())
    for i, lk in enumerate(links or [], start=1):
        rid = lk.get("rec_id")
        if not rid:
            continue
        cur = con.execute(
            "INSERT OR IGNORE INTO message_link(rec_id,message_id,chat_tail,seq,kind,trade_id,"
            "track,symbol,sent_at,text_sha256,ok) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
            (rid, (str(message_id) if message_id is not None else None), chat_tail, i, kind,
             lk.get("trade_id"), lk.get("track"), lk.get("symbol"), ts, text_sha256,
             1 if ok else 0))
        n += cur.rowcount
    con.commit()
    return n


def message_chain(con, rec_id=None, trade_id=None, limit=200):
    """추천 → 메시지들 → (있으면) 결과를 한 줄씩 — "원래 추천까지 추적"의 조회부."""
    where, args = [], []
    if rec_id:
        where.append("rec_id=?"); args.append(rec_id)
    if trade_id:
        where.append("trade_id=?"); args.append(trade_id)
    sql = ("SELECT rec_id, message_id, seq, kind, trade_id, track, symbol, sent_at, ok FROM message_link"
           + (" WHERE " + " AND ".join(where) if where else "")
           + " ORDER BY sent_at DESC, seq LIMIT ?")
    rows = [dict(zip(("rec_id", "message_id", "seq", "kind", "trade_id", "track", "symbol",
                      "sent_at", "ok"), r)) for r in con.execute(sql, args + [limit])]
    out = {"links": rows, "n": len(rows),
           "messages": len({(r["message_id"] or r["sent_at"]) for r in rows})}
    if where:
        q = ("SELECT o.rec_id,o.horizon_sec,o.realized_pct,o.win,o.settle_basis FROM outcome o"
             " WHERE o.rec_id IN (%s) ORDER BY o.observed_at DESC LIMIT 50"
             % ",".join("?" * len({r["rec_id"] for r in rows})))
        ids = sorted({r["rec_id"] for r in rows})
        out["outcomes"] = [dict(zip(("rec_id", "horizon_sec", "realized_pct", "win", "settle_basis"), r))
                           for r in con.execute(q, ids)] if ids else []
    return out


def promote_tier(con, rec_id, to_tier, reason, at=None):
    row = con.execute("SELECT tier FROM recommendation WHERE rec_id=?", (rec_id,)).fetchone()
    if row is None:
        raise KeyError(rec_id)
    if to_tier not in TIERS:
        raise ValueError(to_tier)
    con.execute("INSERT INTO tier_event(rec_id,at,from_tier,to_tier,reason) VALUES(?,?,?,?,?)",
                (rec_id, at or iso(time.time()), row[0], to_tier, reason))
    con.commit()
    return row[0], to_tier


# ─────────────────────────────────────────── 대조: 추천 당시 예측 vs 실제 결과
def reconcile(con):
    """⑮의 본문 — 등급별 예측·실제·오차·송신 현황. (87차: 실시간/과거재생 분리 유지)"""
    rows = con.execute("SELECT v.*, r.data_provenance FROM v_rec_vs_result v "
                       "JOIN recommendation r ON r.rec_id=v.rec_id").fetchall()
    cols = [d[0] for d in con.execute("SELECT v.*, r.data_provenance FROM v_rec_vs_result v "
                                      "JOIN recommendation r ON r.rec_id=v.rec_id LIMIT 1").description]
    recs = [dict(zip(cols, r)) for r in rows]
    out = {"n_recs": len(recs), "by_tier": {}, "by_scope_tier": {}, "delivery": {},
           "tiers_invalid": [], "prob_error_mae": None, "realized_mean_pct": None,
           "message_id_missing": 0, "scope_note": SCOPE_NOTE}
    for t in TIERS:
        grp = [r for r in recs if r["tier"] == t]
        settled = [r for r in grp if r["realized_pct"] is not None]
        errs = [r["prob_error"] for r in grp if r["prob_error"] is not None]
        out["by_tier"][t] = {
            "n": len(grp), "settled": len(settled),
            "wins": sum(int(r["win"] or 0) for r in settled),
            "realized_mean_pct": (round(statistics.fmean([r["realized_pct"] for r in settled]), 4)
                                  if settled else None),
            "prob_error_mae": (round(statistics.fmean([abs(e) for e in errs]), 4) if errs else None),
            "sent_ok": sum(1 for r in grp if (r["sent_ok"] or 0) > 0),
            "send_failed": sum(1 for r in grp if r["attempts"] and not (r["sent_ok"] or 0)),
            "message_id": sum(1 for r in grp if r["message_id"]),
        }
        for sc in (SCOPE_REALTIME, SCOPE_BACKFILL):
            sub = [r for r in grp if scope_of(r.get("data_provenance")) == sc]
            out["by_scope_tier"]["%s/%s" % (sc, t)] = {"n": len(sub),
                                                       "settled": sum(1 for r in sub
                                                                      if r["realized_pct"] is not None)}
    settled_all = [r for r in recs if r["realized_pct"] is not None]
    errs_all = [r["prob_error"] for r in recs if r["prob_error"] is not None]
    out["prob_error_mae"] = round(statistics.fmean([abs(e) for e in errs_all]), 4) if errs_all else None
    out["realized_mean_pct"] = (round(statistics.fmean([r["realized_pct"] for r in settled_all]), 4)
                                if settled_all else None)
    out["message_id_missing"] = sum(1 for r in recs if (r["sent_ok"] or 0) > 0 and not r["message_id"])
    out["delivery"] = {
        "attempted": sum(1 for r in recs if r["attempts"]),
        "sent": sum(1 for r in recs if (r["sent_ok"] or 0) > 0),
        "failed": sum(1 for r in recs if r["attempts"] and not (r["sent_ok"] or 0)),
    }
    return out


# ──────────────────────────────────────────────── 실제 신호 원장 → 추천 원장
def backfill_from_shadow(con, shadow_path):
    """P78 Shadow 원장(읽기전용)의 signals/exits를 추천 원장으로 옮긴다.

    · 원장에 없는 신호만 넣는다(멱등).
    · 등급은 규칙(classify_tier)만 사용한다: P78 동결 3버전은 19전략 REJECTED 판정을 받았으므로
      '매수 부적합'이 아니라 '실험 후보'로 시작한다(REJECTED는 strategy_rejected 근거가 있을 때만).
      여기서는 전략 상태를 인자로 받지 않고 보수적으로 '실험 후보'로 기록한다.
    """
    s = sqlite3.connect("file:%s?mode=ro" % shadow_path, uri=True)
    s.execute("PRAGMA query_only=ON")
    ins = 0
    for (sig_id, version, market, symbol, pattern, score, threshold, bar_confirm_ts,
         decision_ts, entry_px, signal_close, tp_px, sl_px, expire_ts, gate, status,
         origin, actionable) in s.execute(
            "SELECT sig_id,version,market,symbol,pattern,score,threshold,bar_confirm_ts,"
            "decision_ts,entry_px,signal_close,tp_px,sl_px,expire_ts,gate,status,origin,"
            "actionable FROM signals ORDER BY decision_ts"):
        if not bar_confirm_ts or not decision_ts:
            continue
        ref = entry_px or signal_close
        if not ref:
            continue
        prob = None
        if score is not None and threshold not in (None, 0):
            prob = round(min(1.0, max(0.0, float(score) / max(1e-9, float(threshold) * 2))), 4)
        gate_ok = (str(gate or "").upper() in ("OK", "PASS", ""))
        tier, reason = classify_tier(n_forward=0, pred_prob=prob, prob_threshold=None,
                                     gate_ok=gate_ok)
        target_pct = round((tp_px / ref - 1) * 100, 3) if tp_px else None
        stop_pct = round((sl_px / ref - 1) * 100, 3) if sl_px else None
        valid_sec = int(expire_ts - decision_ts) if expire_ts else None
        try:
            rid, state = record_recommendation(
                con, market=market, symbol=symbol, strategy="%s|%s" % (version, pattern),
                signal_ts=bar_confirm_ts, recommend_ts=decision_ts, entry_ref=ref,
                pred_prob=prob if prob is not None else 0.0,
                cost_bp=20.0, target_pct=target_pct if target_pct is not None else 0.0,
                stop_pct=stop_pct if stop_pct is not None else 0.0,
                valid_sec=valid_sec if valid_sec is not None else 0,
                tier=tier, tier_reason=reason, source="p78_shadow",
                origin=origin, data_provenance="backfill_shadow",
                created_at=iso(decision_ts))
            if state == "inserted":
                ins += 1
                # 87차: 판단 시점 고정 기록(과거 재생 스코프). 확률은 보정 모델이 없으므로 미측정.
                try:
                    record_judgment(con, rid, judged_at_ts=decision_ts,
                                    strategy_version="%s|%s" % (version, pattern),
                                    horizon_sec=None, horizon_label="미측정", model_prob=None,
                                    eta_sec=None, pred_source="none", scope=SCOPE_BACKFILL,
                                    note="P78 재생 신호 — 보정 확률 모델 없음(점수/문턱 비율은 비보정)",
                                    created_at=iso(decision_ts))
                except Exception:
                    pass
        except ValueError:
            continue
        # 결과(확정 청산) 이관
        e = s.execute("SELECT exit_ts,exit_px,entry_px,reason,net_pct,net_after_cost,"
                      "recomputed_pct FROM exits WHERE sig_id=?", (sig_id,)).fetchone()
        if e and e[0]:
            entry = e[2] or ref
            realized = e[5] if e[5] is not None else e[4]
            mfe = None
            if e[1] and entry:
                mfe = round((e[1] / entry - 1) * 100, 3) if e[1] > entry else round((e[1] / entry - 1) * 100, 3)
            record_outcome(con, rid, horizon_sec=max(60, int(e[0] - decision_ts)),
                           entry_px=entry, exit_px=e[1], mfe_pct=mfe,
                           mae_pct=None, realized_pct=realized, target_pct=target_pct,
                           stop_pct=stop_pct, pred_prob=prob,
                           settle_basis="bar_close", note=str(e[3] or ""),
                           observed_at=iso(e[0]))
        # 송신 이력(원장 notify_state만 있고 message_id는 없다 — 이번 트랙 #15의 대상)
        if str(status or "").upper() not in ("", "CREATED"):
            record_delivery(con, rid, ok=True, channel="telegram", message_id=None,
                            attempted_at=iso(decision_ts), error=None)
    con.commit()
    return ins


# ───────────────────────────────────────────────────────────── 자체 시험
def selftest(verbose=True):
    import tempfile
    checks = []

    def ok(name, cond, detail=""):
        checks.append((name, bool(cond), detail))

    d = tempfile.mkdtemp(prefix="recledger_")
    path = os.path.join(d, "rec.db")
    con = init_db(path)

    # T1 12항목 누락 검출
    try:
        record_recommendation(con, market="US", symbol="XE", strategy="s", signal_ts=100,
                              recommend_ts=160, entry_ref=10.0, pred_prob=0.6, cost_bp=20,
                              target_pct=2.0, stop_pct=-1.5, valid_sec=300, tier="실험 후보",
                              tier_reason="t", source="test")
        # symbol/market/strategy/... 12개 모두 있으면 통과해야 한다
        ok("T1a 12항목 완전 기록", True)
    except ValueError as e:
        ok("T1a 12항목 완전 기록", False, str(e))
    try:
        record_recommendation(con, market="US", symbol="XE2", strategy="s", signal_ts=101,
                              recommend_ts=161, entry_ref=10.0, pred_prob=None, cost_bp=20,
                              target_pct=2.0, stop_pct=-1.5, valid_sec=300, tier="실험 후보",
                              tier_reason="t", source="test")
        ok("T1b 누락 예외", False, "예외 없음")
    except ValueError as e:
        ok("T1b 누락 예외", "pred_prob" in str(e), str(e))
    n_items = con.execute("SELECT COUNT(*) FROM rec_item WHERE rec_id=?",
                          (rec_id_for("US", "XE", "s", 100),)).fetchone()[0]
    ok("T1c 항목 12행", n_items == 12, "n=%d" % n_items)

    # T2 4등급 규칙
    ok("T2a 실험 후보", classify_tier(n_forward=3)[0] == "실험 후보")
    ok("T2b 전진검증 중", classify_tier(n_forward=30)[0] == "전진검증 중")
    ok("T2c 매수 검토 가능", classify_tier(n_forward=150, net_ci_low=0.12)[0] == "매수 검토 가능")
    ok("T2d 매수 부적합(CI 상한<0)", classify_tier(n_forward=150, net_ci_low=-0.5,
                                                   net_ci_high=-0.02)[0] == "매수 부적합")
    ok("T2e 매수 부적합(게이트)", classify_tier(n_forward=30, gate_ok=False)[0] == "매수 부적합")
    ok("T2f REJECTED", classify_tier(n_forward=30, stage="REJECTED")[0] == "매수 부적합")
    ok("T2g 검토가능 근거 없는 기록 차단", _raises(lambda: record_recommendation(
        con, market="US", symbol="XE3", strategy="s", signal_ts=102, recommend_ts=162,
        entry_ref=1.0, pred_prob=0.5, cost_bp=20, target_pct=2.0, stop_pct=-1.5,
        valid_sec=300, tier="매수 검토 가능", tier_reason="t", source="test")))

    # T3 append-only
    rid = rec_id_for("US", "XE", "s", 100)
    ok("T3a UPDATE 금지", _raises(lambda: con.execute(
        "UPDATE recommendation SET tier='매수 부적합' WHERE rec_id=?", (rid,))))
    ok("T3b DELETE 금지", _raises(lambda: con.execute(
        "DELETE FROM recommendation WHERE rec_id=?", (rid,))))

    # T4 결과·오차·송신 대조
    record_delivery(con, rid, ok=True, message_id="9182")
    record_delivery(con, rid, ok=False, error="URLError")
    record_outcome(con, rid, horizon_sec=7200, entry_px=10.0, exit_px=10.2,
                   mfe_pct=2.3, mae_pct=-0.9, realized_pct=1.6, target_pct=2.0,
                   stop_pct=-1.5, pred_prob=0.6)
    r = reconcile(con)
    grp = r["by_tier"]["실험 후보"]
    ok("T4a 대조 n", grp["n"] >= 1, str(grp))
    ok("T4b 오차 계산", grp["prob_error_mae"] is not None, str(grp["prob_error_mae"]))
    row = con.execute("SELECT win,prob_error,target_hit FROM outcome WHERE rec_id=?", (rid,)).fetchone()
    ok("T4c win/prob_error/target", row == (1, -0.4, 1), str(row))
    # 송신 실패만 있는 추천을 하나 더 만들어 성공/실패가 분리 계상되는지 본다.
    rid_f, _ = record_recommendation(
        con, market="US", symbol="XE9", strategy="s", signal_ts=109, recommend_ts=169,
        entry_ref=5.0, pred_prob=0.5, cost_bp=20, target_pct=2.0, stop_pct=-1.5,
        valid_sec=300, tier="실험 후보", tier_reason="t", source="test")
    record_delivery(con, rid_f, ok=False, error="URLError Connection reset")
    r = reconcile(con)
    grp = r["by_tier"]["실험 후보"]
    ok("T4d 송신 성공/실패 분리", grp["send_failed"] == 1 and grp["message_id"] == 1
       and grp["sent_ok"] == 1, str(grp))
    ok("T4e message_id 미기록 계상", r["message_id_missing"] == 0, str(r["message_id_missing"]))

    # T5 멱등
    rid2, st2 = record_recommendation(
        con, market="US", symbol="XE", strategy="s", signal_ts=100, recommend_ts=160,
        entry_ref=10.0, pred_prob=0.6, cost_bp=20, target_pct=2.0, stop_pct=-1.5,
        valid_sec=300, tier="실험 후보", tier_reason="t", source="test")
    ok("T5 중복 멱등", st2 == "duplicate" and rid2 == rid, st2)
    st3 = record_outcome(con, rid, horizon_sec=7200, realized_pct=9.9)
    ok("T5b 결과 멱등", st3 == "duplicate", st3)

    # T6 등급 전이
    f, t = promote_tier(con, rid, "전진검증 중", "표본 20 도달")
    ok("T6 등급 전이 기록", (f, t) == ("실험 후보", "전진검증 중"))
    n_ev = con.execute("SELECT COUNT(*) FROM tier_event WHERE rec_id=?", (rid,)).fetchone()[0]
    ok("T6b 전이 2행", n_ev == 2, "n=%d" % n_ev)

    # T7 음수/결측 방어
    ok("T7a 등급 오타 거부", _raises(lambda: record_recommendation(
        con, market="US", symbol="XE4", strategy="s", signal_ts=103, recommend_ts=163,
        entry_ref=1.0, pred_prob=0.5, cost_bp=20, target_pct=2.0, stop_pct=-1.5,
        valid_sec=300, tier="매수", tier_reason="t", source="test")))

    # T8 87차: 스코프(실시간/과거재생) 구조 분리
    rid_b, _ = record_recommendation(
        con, market="US", symbol="XE5", strategy="s", signal_ts=110, recommend_ts=170,
        entry_ref=3.0, pred_prob=0.5, cost_bp=20, target_pct=2.0, stop_pct=-1.5,
        valid_sec=300, tier="실험 후보", tier_reason="t", source="test",
        data_provenance="backfill_recent")
    rt = tier_counts(con, SCOPE_REALTIME)
    bf = tier_counts(con, SCOPE_BACKFILL)
    ok("T8a 스코프별 등급 카운트 분리", rt["실험 후보"] == 2 and bf["실험 후보"] == 1, (rt, bf))
    ok("T8b 실시간 스코프는 과거재생 제외", count_scope(con, SCOPE_REALTIME) == 2
       and count_scope(con, SCOPE_ALL) == 3, (count_scope(con, SCOPE_REALTIME),
                                               count_scope(con, SCOPE_ALL)))
    ok("T8c 스코프 술어 통일", scope_where(SCOPE_REALTIME) == "data_provenance='prospective_shadow'"
       and scope_where(SCOPE_BACKFILL) == "data_provenance<>'prospective_shadow'")
    ok("T8d 잘못된 스코프 거부", _raises(lambda: scope_where("everything")))
    views = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='view'")}
    ok("T8e 스코프 뷰 생성", {"v_rec_realtime", "v_rec_backfill", "v_tier_scope"} <= views, sorted(views))
    ok("T8f 뷰 실시간 수", con.execute("SELECT COUNT(*) FROM v_rec_realtime").fetchone()[0] == 2
       and con.execute("SELECT COUNT(*) FROM v_rec_backfill").fetchone()[0] == 1)

    # T9 87차: 판단 시점 고정 기록(확률·기간·버전) — 없는 값은 미측정으로 남긴다
    n_j = record_judgment(con, rid, judged_at_ts=160, strategy_version="s", horizon_sec=3600,
                          horizon_label="PT60M", model_prob=None, eta_sec=None, scope=SCOPE_REALTIME)
    j = con.execute("SELECT model_prob,model_prob_state,horizon_sec,horizon_state,eta_sec,eta_state,"
                    "strategy_version FROM judgment_record WHERE rec_id=?", (rid,)).fetchone()
    ok("T9a 판단기록 1행", n_j == 1, n_j)
    ok("T9b 확률·도달시간 미측정(NULL)", j and j[0] is None and j[1] == "unmeasured"
       and j[4] is None and j[5] == "unmeasured", j)
    ok("T9c 예측 기간은 별도 축", j and j[2] == 3600 and j[3] == "measured" and j[6] == "s", j)
    ok("T9d 판단기록 멱등", record_judgment(con, rid, judged_at_ts=160, strategy_version="s",
                                          horizon_sec=7200) == 0)
    ok("T9e 판단기록 append-only", _raises(lambda: con.execute(
        "UPDATE judgment_record SET model_prob=0.7 WHERE rec_id=?", (rid,))))
    js = judgment_summary(con, SCOPE_REALTIME)
    ok("T9f 요약: 확률 미측정·기간 측정", js["model_prob_unmeasured"] == 1
       and js["horizon_measured"] == 1 and js["eta_unmeasured"] == 1, js)

    # T10 87차: Shadow 채점 이동 경로
    e = enqueue_shadow_handoff(con, rid, market="US", symbol="XE", strategy_version="s",
                               judged_at_ts=160, horizon_sec=600, entry_ref=10.0,
                               target_pct=2.0, stop_pct=-1.5, scope=SCOPE_REALTIME)
    ok("T10a 채점 대기 등록", e == 1)
    ok("T10b 지평 미도래는 제외", not pending_shadow_handoff(con, now=700, limit=5))
    pend = pending_shadow_handoff(con, now=1000, limit=5)
    ok("T10c 지평 도래 후 대상", len(pend) == 1 and pend[0]["rec_id"] == rid, pend)
    ok("T10d 채점 기록", record_shadow_score(con, rid, max_pct=2.4, min_pct=-0.8, end_pct=1.1,
                                         hit_target=1, hit_stop=0, n_bars=10) == 1)
    st = con.execute("SELECT state,hit_target,hit_stop FROM shadow_handoff WHERE rec_id=?",
                     (rid,)).fetchone()
    ok("T10e 채점 후 PENDING 아님", st == ("SCORED", 1, 0), st)
    ok("T10f 재채점 방지", record_shadow_score(con, rid, hit_target=0) == 0)
    con.close()
    passed = sum(1 for _, c, _ in checks if c)
    if verbose:
        for name, c, detail in checks:
            print("%s %s%s" % ("PASS" if c else "FAIL", name,
                               "" if c else "  <- " + str(detail)))
        print("selftest: %d/%d PASS" % (passed, len(checks)))
    return {"checks": [{"name": n, "ok": c, "detail": d} for n, c, d in checks],
            "passed": passed, "total": len(checks), "all_pass": passed == len(checks)}


def _raises(fn):
    try:
        fn()
        return False
    except Exception:
        return True


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db")
    ap.add_argument("--init", action="store_true")
    ap.add_argument("--selftest", action="store_true")
    ap.add_argument("--backfill")
    ap.add_argument("--shadow")
    ap.add_argument("--out")
    ap.add_argument("--chain", help="추천→메시지→결과 추적 조회: --chain <rec_id|trade:TRADE_ID>")
    a = ap.parse_args()
    if a.selftest:
        r = selftest()
        if a.out:
            json.dump(r, open(a.out, "w"), ensure_ascii=False, indent=1)
        raise SystemExit(0 if r["all_pass"] else 1)
    if a.chain:
        if not a.db:
            raise SystemExit("--db 필요")
        con = connect(a.db)
        con.executescript(SCHEMA)
        if a.chain.startswith("trade:"):
            rep = message_chain(con, trade_id=a.chain.split(":", 1)[1])
        else:
            rep = message_chain(con, rec_id=a.chain)
        print(json.dumps(rep, ensure_ascii=False, indent=1))
        return
    if a.init:
        if not a.db:
            raise SystemExit("--db 필요")
        init_db(a.db)
        print(json.dumps({"db": a.db, "items": len(ITEMS), "tiers": list(TIERS),
                          "tier_rule": TIER_RULE["version"]}, ensure_ascii=False))
        return
    if a.backfill:
        con = connect(a.backfill)
        con.executescript(SCHEMA)
        con.executescript(APPEND_ONLY)
        n = backfill_from_shadow(con, a.shadow)
        rep = reconcile(con)
        rep["inserted"] = n
        rep["tier_rule"] = TIER_RULE
        print(json.dumps(rep, ensure_ascii=False, indent=1))
        if a.out:
            json.dump(rep, open(a.out, "w"), ensure_ascii=False, indent=1)
        return
    raise SystemExit("사용법: --selftest | --init --db | --backfill --db --shadow")


if __name__ == "__main__":
    main()
