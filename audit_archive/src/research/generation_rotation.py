#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/generation_rotation.py — 25차 3순위-A: **자동 세대교체 스케줄 연결**.

GPT 제25차 §5-1 요구의 구현. `auto_researcher.py`(평가 엔진)를 그대로 쓰되, 그 앞뒤에
세대교체 7단계를 **자동으로 이어 붙이고 단계별 증거를 원장에 남긴다**.

7단계 (한 회차 = rotation_id)
  ① 이전 세대 평가 종료·보존   : 이전 세대 행 고정 + 패널 부분(그 세대 컷오프까지) 내용 해시 불변 확인
  ② 신규 세대 데이터 범위 확정 : DEV/HOLD 구간, data_cutoff, watermark (엔진이 자동 롤링한 결과)
  ③ 버전·해시 기록             : engine/grid/panel/feature/label/grid_hash/data_sig
  ④ 후보 생성·검증             : auto_researcher 고정 GRID 272개 (동일 게이트·Bonferroni)
  ⑤ 통과·실패 저장             : strategy_registry(candidate|rejected)·candidate_trials·failure_patterns
  ⑥ 동결 후보 Shadow 등록      : shadow_engine (후보 0건이면 0건 그대로)
  ⑦ 이전 실패 원장과 연결      : failure_hypothesis.link (실패 유형별 큐 + 가설 id 연결)

정상 대기 (no_new_data)
  DEV 입력(데이터 내용·구간·게이트)이 이전 회차와 같으면 엔진이 재평가를 생략한다. 이때 회차 상태는
  `no_new_data` 이고 ④~⑦은 `skipped_no_new_data` 로 남긴다 — **기간이 지났다는 이유만으로 후보를
  만들거나 승격하지 않는다**.

경계
  · 운영 1분봉 DB는 `mode=ro` (auto_researcher.op_conn). 쓰기는 --db 원장 하나.
  · 실거래 승격·운영 알림 없음. Shadow 는 자동 기각만.
  · check.sh 샌드박스에서 돌 수 있도록 state/ 밖은 읽기만 한다(shadow 는 격리 없이 원장 안에서만).

사용
  python3 research/generation_rotation.py --db scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db
  python3 research/generation_rotation.py --db <사본> --source-db <스냅숏> --budget 30
  python3 research/generation_rotation.py --db <원장> --status
"""
from __future__ import annotations

import argparse
import datetime as _dt
import fcntl
import hashlib
import json
import os
import sqlite3
import sys
import threading
import time
from pathlib import Path

import numpy as np

WS = Path("/workspace")
RESEARCH = WS / "research"
sys.path.insert(0, str(RESEARCH))

import auto_researcher as AR          # noqa: E402  (평가 엔진 그대로 사용)
import shadow_engine as SE            # noqa: E402
import sqlite_diag as SD              # noqa: E402  (41차 P1-A 진단 수집)

ENGINE_VERSION = "generation_rotation/1.1.0"
STEPS = ("preserve_prev", "new_range", "versions_hashes", "evaluate_candidates",
         "store_pass_fail", "shadow_register", "failure_link")

# 제31차 P0-6: 회차 상태를 5종으로 고정하고(그 외는 하위 분류), 재수집 시각을 세 가지로 나눈다.
RUN_STATUS = ("completed", "no_new_data", "partial", "error", "busy_skip")
ENGINE_TO_RUN = {"completed": "completed", "no_new_data": "no_new_data",
                 "budget_stop": "partial", "ingest_partial": "partial",
                 "waiting_for_days": "partial", "error": "error", "unknown": "error"}

# ── 40차 P0-1: 회차 전체를 **재개 가능한 단계**로 나누고 단계별 시간 예산·체크포인트를 둔다.
#   `status`(엔진 원문)·`run_status`(5종 정규화)와 별개로, 회차 전체의 진행 상태를
#   `checkpoint_status`(ok | partial_checkpoint | error)로 남긴다. 셋을 섞지 않는다.
#   · 총 예산 안에서 끝나면 check.sh 의 `timeout 38` 에 잘리지 않고 **반드시 JSON 을 출력**한다
#     (예전에는 엔진 28초 + 7단계 후처리가 38초를 넘겨 SIGKILL → no-json 으로 원인이 사라졌다).
#   · 예산이 모자란 단계는 `deferred` 로 정직하게 기록하고, 체크포인트 파일
#     `<state>/rotation_checkpoint.json` 에 남겨 **다음 30분 회차가 이어서** 수행한다.
CHECKPOINT_STATUS = ("ok", "partial_checkpoint", "error")
TOTAL_BUDGET_SEC = 34.0      # rotate 전체 상한(호출 셸 timeout 38초보다 4초 여유)
ENGINE_RESERVE_SEC = 6.0     # 엔진 뒤 ⑤~⑦·기록·recollection 에 남겨 둘 시간
MIN_STEP_SEC = 0.30          # 단계 하나를 시작할 최소 잔여 시간
CKPT_FILENAME = "rotation_checkpoint.json"
CKPT_SCHEMA = 2
PENDING_TTL_SEC = 6 * 3600          # 미완료(5~7단계) 항목을 이어받을 수 있는 최대 보존 시간

# ── 41차 P0-A: 실행 회차의 **출처(run_origin)** 를 명시적으로 나눈다.
#   scheduled = 정규 30분 예약 회차 · test = 수동 `scheduled-action check`(검증)
#   manual    = AI 턴에서 직접 돌린 회차 · unknown = 판별 실패(정규 집계에서 제외하고 따로 센다)
RUN_ORIGINS = ("scheduled", "test", "manual", "unknown")

# ── 41차 P0-B-D: 상태 어큐이의 **정확한 의미와 상호관계**(코드·보고서 공통 정의).
STATE_SEMANTICS = {
    "new_rows": "이번 회차에 research_panel 에 **새로 적재된** 행 수. 평가 수행 여부와 무관하다.",
    "no_new_data": "DEV 입력(run_key=데이터 서명)이 이전 평가와 같아 272 격자를 **재평가하지 않았다**. "
                   "new_rows>0 일 수 있다(새 봉이 들어왔지만 DEV 구간 밖·미성숙라벨). 이는 정상이며 "
                   "'데이터가 없다'는 뜻이 아니다.",
    "ingest_partial": "적재가 회차 예산 안에 끝나지 않았다. 이번 회차에는 평가를 하지 않는다. "
                      "ingest_checkpoint.last_bar_ts 가 진행 위치를 가지며 다음 회차가 이어 적재한다.",
    "budget_stop": "적재는 끝났지만 남은 예산이 MIN_EVAL_SEC(6초) 미만이라 입력 해시·272 평가를 "
                   "시작하지 않았다. 다음 회차가 ①~⑤를 수행한다.",
    "checkpoint_status": "회차 **전체의 진행 상태**. ok = 모든 단계가 ok/skipped(정상) 이고 deferred 가 "
                         "없다. partial_checkpoint = deferred 가 있거나 엔진이 미완(ingest_partial·"
                         "budget_stop)이다. error = 단계 수행 중 예외.",
    "run_status": "5종 정규화(completed·no_new_data·partial·error·busy_skip). partial 은 "
                  "budget_stop·ingest_partial·waiting_for_days 를 묶은 운영 분류다.",
    "deferred_steps": "예산 부족으로 '지금은 안 했지만 다음 회차가 이어할' 단계 번호(5·6·7·8). "
                      "미수행(skipped) 와 다르다 — skipped 는 할 필요가 없었음, deferred 는 할 일이 있다.",
    "resume_decision": "이번 회차가 이전 회차의 평가를 이어받았는지의 결정과 이유. "
                       "resume_checkpoint = 체크포인트의 같은 run_key·같은 입력 스냅숏으로 이어함. "
                       "resume_ledger = 체크포인트 파일이 없어 원장(research_runs)에서 미수행 단계를 "
                       "재구성해 이어함(강제중단 복구). stale_input = 같은 run_key 인데 입력 스냅숏이 "
                       "달라 이전 평가를 버리고 재계산함. no_pending = 이어할 작업 없음.",
    "input_snapshot_id": "평가 입력의 내용 식별자(DEV 구간·행수·전행 지문·run_key). 데이터 끝(data_cutoff)이 "
                         "늘어나도 DEV 내용이 같으면 그대로다 — DEV 라벨은 이미 확정됐기 때문이다.",
    "data_cutoff": "평가 시점에 라벨이 확정된 마지막 봉(워터마크-60분). 늘어날 수 있으나 위 스냅숏과 "
                   "다르면 안 되는 것은 **내용**이다.",
}

# 단계 이름(수집/입력확인 → 특징 계산 → 가설 생성·평가 → 원장 반영)
STAGE_PLAN = ("connect", "preserve", "ingest_confirm", "features_eval",
              "store_pass_fail", "shadow_register", "failure_link", "recollection")

SCHEMA = """
CREATE TABLE IF NOT EXISTS rotation_runs(
  rotation_id   TEXT PRIMARY KEY,
  market        TEXT NOT NULL,
  status        TEXT NOT NULL,          -- completed | no_new_data | partial | waiting_for_days | error
  trigger       TEXT NOT NULL,          -- auto | forced
  started_at    TEXT NOT NULL,
  finished_at   TEXT,
  prev_gen      INTEGER,
  new_gen       INTEGER,
  prev_preserved INTEGER,
  run_key       TEXT,
  data_sig      TEXT,
  tested        INTEGER,
  passed        INTEGER,
  rejected      INTEGER,
  shadow_registered INTEGER,
  hypothesis_id TEXT,
  sec           REAL,
  note          TEXT,
  steps_json    TEXT
);
CREATE TABLE IF NOT EXISTS rotation_steps(
  rotation_id   TEXT NOT NULL,
  step_no       INTEGER NOT NULL,
  step_name     TEXT NOT NULL,
  status        TEXT NOT NULL,          -- ok | skipped | skipped_no_new_data | error
  detail_json   TEXT,
  at            TEXT NOT NULL,
  PRIMARY KEY(rotation_id, step_no)
);
-- P0-6(31차): 재수집 시각 분리 원장. 늦게 도착한 봉(late arrival)은 관측 시각만 기록하고
--   이미 지나간 구간의 채점에는 쓰지 않는다(소급 채점 금지).
CREATE TABLE IF NOT EXISTS recollection_ledger(
  rotation_id   TEXT PRIMARY KEY,
  market        TEXT NOT NULL,
  observed_at   TEXT,                   -- 우리가 데이터를 처음 본 시각(회차 시작)
  available_at  TEXT,                   -- 데이터 자체가 시장에서 확정된 시각(라벨 확정 워터마크)
  evaluated_at  TEXT,                   -- 그 데이터로 평가를 마친 시각
  prev_cutoff   TEXT,
  new_cutoff    TEXT,
  new_rows      INTEGER,
  late_sample_symbols INTEGER,
  late_rows     INTEGER,
  late_rate     REAL,
  retroactive_grading INTEGER,          -- 1 = 소급 채점했다(금지) / 0 = 안 했다
  note          TEXT,
  at            TEXT NOT NULL
);
-- P0-3: 실패 원문을 덮어쓰지 않고 남기는 append-only 원장.
--   기존에는 단계 4 를 'error' 로 쓴 뒤 아래 분기에서 'skipped' 로 덮어써서
--   예외 원문·단계·시각이 사라졌다(17:29·18:59·19:29·19:59 15초 실패의 원인 추적 불가).
CREATE TABLE IF NOT EXISTS rotation_errors(
  id            INTEGER PRIMARY KEY AUTOINCREMENT,
  rotation_id   TEXT,
  market        TEXT NOT NULL,
  phase         TEXT NOT NULL,          -- connect | engine | step:1..7 | finish
  step_no       INTEGER,
  step_name     TEXT,
  exc_type      TEXT,
  exc_message   TEXT,
  sqlite_errorcode INTEGER,
  sqlite_errorname TEXT,
  db_role       TEXT,                   -- ledger | source
  db_path       TEXT,
  started_at    TEXT,
  failed_at     TEXT,
  elapsed_s     REAL,
  write_begin_at TEXT,
  write_end_at  TEXT,
  note          TEXT,
  created_at    TEXT NOT NULL,
  -- 30차 P0-C: SQLITE_BUSY 계측(로그 원문·보유자 단서·대기시간·재시도 상한·checkpoint 상태)
  busy_wait_ms_total INTEGER,
  busy_wait_ms_max   INTEGER,
  busy_attempts      INTEGER,
  busy_retries       INTEGER,
  busy_detail_json   TEXT
);
-- 30차 P0-C: 잠금 이벤트 저널(append-only). busy_skip·쓰기 재시도·checkpoint 실패를 한 곳에 남긴다.
CREATE TABLE IF NOT EXISTS rotation_busy(
  id            INTEGER PRIMARY KEY AUTOINCREMENT,
  at            TEXT NOT NULL,
  rotation_id   TEXT,
  market        TEXT,
  phase         TEXT NOT NULL,          -- file_lock | write | checkpoint | connect
  kind          TEXT,                   -- busy_skip | busy_retry | busy_exhausted | checkpoint_busy
  attempts      INTEGER,
  retries       INTEGER,
  wait_ms_total INTEGER,
  wait_ms_max   INTEGER,
  holder_json   TEXT,                   -- 잠금 보유자 단서(파일락 pid/rid, /proc 프로세스)
  wal_json      TEXT,                   -- db/-wal/-shm 크기 (장기 트랜잭션 단서)
  checkpoint_json TEXT,                 -- PRAGMA wal_checkpoint(PASSIVE) 결과
  error_text    TEXT,                   -- sqlite 오류 원문(그대로)
  note          TEXT
);
CREATE TABLE IF NOT EXISTS rotation_failure_links(
  link_id       TEXT PRIMARY KEY,
  rotation_id   TEXT,
  market        TEXT NOT NULL,
  run_key       TEXT,
  source_bucket TEXT NOT NULL,
  n_failures    INTEGER NOT NULL,
  sample_rules_json TEXT,
  hypothesis_id TEXT,
  note          TEXT,
  updated_at    TEXT NOT NULL
);
"""


def now_s():
    return _dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")


LEDGER_BUSY_MS = 30000    # P0-3: 원장 쓰기 대기는 30초(기존 15초) — 회차를 통째로 버리지 않는다
WRITE_TRIES = 3


def _ensure_busy_cols(c):
    """기존 원장(운영 중 knowledge.db)에 busy 계측 열을 **추가만** 한다(값 보존)."""
    try:
        cols = {r[1] for r in c.execute("PRAGMA table_info(rotation_errors)")}
        for name, ddl in (("busy_wait_ms_total", "INTEGER"), ("busy_wait_ms_max", "INTEGER"),
                          ("busy_attempts", "INTEGER"), ("busy_retries", "INTEGER"),
                          ("busy_detail_json", "TEXT"),
                          # 41차 P1-A: 실패 순간의 SQLite·파일·환경 진단 붚음
                          ("diag_json", "TEXT"), ("failure_sql", "TEXT")):
            if name not in cols:
                c.execute("ALTER TABLE rotation_errors ADD COLUMN %s %s" % (name, ddl))
        c.commit()
    except sqlite3.Error:
        try:
            c.rollback()
        except sqlite3.Error:
            pass


def connect(db, busy_ms=None):
    os.makedirs(str(Path(db).parent), exist_ok=True)
    c = sqlite3.connect(str(db), timeout=30)
    c.execute("PRAGMA journal_mode=WAL")
    # 40차 P0-1: 잠금 대기를 회차 예산 안으로 제한한다(예전 15초 고정 대기가 회차를 통째로 먹었다).
    c.execute("PRAGMA busy_timeout=%d" % (int(busy_ms) if busy_ms else LEDGER_BUSY_MS))
    c.execute("PRAGMA temp_store=MEMORY")   # 40차: 임시파일 불가 환경(샌드박스)에서 SQLITE_CANTOPEN 방지
    # 40차 P0-1: day_stats(GROUP BY day_i, day) 가 110k행에서 6~8초 걸려 회차 예산을 먹었다.
    #   (market, day_i, day) 인덱스로 집계를 인덱스 스캔으로 바꾼다(있으면 통과).
    try:
        c.execute("CREATE INDEX IF NOT EXISTS ix_panel_market_day ON research_panel(market, day_i, day)")
        c.commit()
    except sqlite3.Error:
        try:
            c.rollback()
        except sqlite3.Error:
            pass
    c.execute("PRAGMA synchronous=NORMAL")
    c.executescript(SCHEMA)
    c.commit()
    _ensure_busy_cols(c)
    _ensure_recollection_cols(c)
    # 2026-12-13 지식 원장 패널 분할: 파트가 있으면 `research_panel` 이름을
    #   라이브+파트 합성뷰로 덮는다(읽기 문장 무수정 · 전체 이력). 파트가 없으면 no-op.
    try:
        import knowledge_parts as _kp
        _kp.install_panel_shadow(c, _kp.state_dir_of_conn(c))
    except ImportError:
        pass
    return c


def _ensure_recollection_cols(c):
    """P0-6: rotation_runs 에 관측·가용·평가 시각과 정규화 상태 열을 더한다(있으면 통과)."""
    try:
        cols = {r[1] for r in c.execute("PRAGMA table_info(rotation_runs)")}
        for name, typ in (("observed_at", "TEXT"), ("available_at", "TEXT"),
                          ("evaluated_at", "TEXT"), ("run_status", "TEXT"),
                          # 40차 P0-1: 회차 전체 진행 상태·미완료 단계·단계별 시간 예산
                          ("checkpoint_status", "TEXT"), ("deferred_steps", "TEXT"),
                          ("stages_json", "TEXT"), ("total_budget_s", "REAL"),
                          ("resume_of", "TEXT"),
                          # 41차 P0-A: 실행 출처(정규 예약/테스트/수동)와 판별 근거
                          ("run_origin", "TEXT"), ("origin_evidence", "TEXT"),
                          # 41차 P0-B: 입력 스냅숏·데이터 끝·재개 결정·마감 가드 흔적
                          ("input_snapshot_id", "TEXT"), ("data_cutoff_ts", "INTEGER"),
                          ("resume_decision", "TEXT"), ("owner_pid", "INTEGER"),
                          ("guarded", "INTEGER")):
            if name not in cols:
                c.execute("ALTER TABLE rotation_runs ADD COLUMN %s %s" % (name, typ))
        c.commit()
    except Exception:
        try:
            c.rollback()
        except Exception:
            pass


BUSY_RETRY_BUDGET_S = 8.0     # 30차 P0-C: 재시도 전체 대기 상한(회차 예산을 잠금에 다 쓰지 않는다)
BUSY_RETRY_MAX = WRITE_TRIES  # 재시도 횟수 상한(원장 쓰기 3회)
BUSY_CODES = (5, 6)           # 5=SQLITE_BUSY, 6=SQLITE_LOCKED


def _wal_state(db_path=None):
    """db·-wal·-shm 파일 크기 — 장기 트랜잭션·체크포인트 지연의 단서(30차 P0-C)."""
    out = {}
    if not db_path:
        return out
    for suf in ("", "-wal", "-shm"):
        f = Path(str(db_path) + suf)
        try:
            if f.exists():
                st = f.stat()
                out[suf or "db"] = {"bytes": st.st_size, "mtime": int(st.st_mtime)}
        except OSError:
            continue
    return out


def _checkpoint_state(c):
    """PRAGMA wal_checkpoint(PASSIVE) — (busy, log, checkpointed). busy>0 이면 체크포인트가 막힌 것."""
    try:
        row = c.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()
        return {"busy": int(row[0]), "log_pages": int(row[1]), "checkpointed": int(row[2])}
    except sqlite3.Error as exc:
        return {"error": "%s: %s" % (type(exc).__name__, str(exc)[:160])}


def _ledger_path(c):
    try:
        for row in c.execute("PRAGMA database_list"):
            if row[1] == "main" and row[2]:
                return row[2]
    except sqlite3.Error:
        pass
    return None


def _busy_detail(c, *, phase, attempts, waits_ms, errors, note=None):
    """SQLITE_BUSY 1건의 계측 묶음 — 재시도 횟수·평균/최대 대기·WAL·checkpoint·보유자 단서."""
    dbp = _ledger_path(c)
    total = int(sum(waits_ms))
    return dict(phase=phase, attempts=int(attempts), retries=max(0, int(attempts) - 1),
                waits_ms=[int(w) for w in waits_ms],
                wait_ms_total=total,
                wait_ms_avg=(round(total / len(waits_ms), 1) if waits_ms else None),
                wait_ms_max=(int(max(waits_ms)) if waits_ms else None),
                retry_cap=BUSY_RETRY_MAX, retry_budget_s=BUSY_RETRY_BUDGET_S,
                busy_timeout_ms=LEDGER_BUSY_MS,
                wal=_wal_state(dbp), checkpoint=_checkpoint_state(c),
                procs=_proc_snapshot(), errors=errors[:6], note=note,
                at=now_s())


def record_busy(c, *, phase, kind, rid=None, market=None, detail=None, holder=None,
                error_text=None, note=None, ckpt=None, wal=None):
    """잠금 이벤트를 rotation_busy 에 append. 원장 쓰기도 잠겨 있으면 파일로 떨어뜨린다."""
    d = detail or {}
    try:
        c.execute("""insert into rotation_busy(at,rotation_id,market,phase,kind,attempts,retries,
                     wait_ms_total,wait_ms_max,holder_json,wal_json,checkpoint_json,error_text,note)
                     values(?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                  (now_s(), rid, market, phase, kind, d.get("attempts"), d.get("retries"),
                   d.get("wait_ms_total"), d.get("wait_ms_max"),
                   json.dumps(_sane(holder or d.get("procs")), ensure_ascii=False)[:2000],
                   json.dumps(_sane(wal or d.get("wal")), ensure_ascii=False)[:1000],
                   json.dumps(_sane(ckpt if ckpt is not None else d.get("checkpoint")),
                              ensure_ascii=False)[:1000],
                   (error_text or "|".join(d.get("errors") or []))[:1500],
                   (note or d.get("note") or "")[:500]))
        c.commit()
        return True
    except Exception:
        try:
            c.rollback()
        except Exception:
            pass
        rec = dict(at=now_s(), rotation_id=rid, market=market, phase=phase, kind=kind,
                   detail=d, holder=holder, error_text=error_text, note=note)
        try:
            fb = Path(_ledger_path(c) or ".").parent
            with open(fb / "rotation_busy_fallback.jsonl", "a", encoding="utf-8") as fh:
                fh.write(json.dumps(_sane(rec), ensure_ascii=False) + "\n")
        except Exception:
            pass
        return False


def exec_retry(c, sql, args=(), tries=WRITE_TRIES, note=None, phase="write", rid=None,
               market=None):
    """짧은 트랜잭션 + 백오프 재시도 — 일시적 lock(SQLITE_BUSY)로 회차를 버리지 않는다.

    30차 P0-C: 재시도 횟수 상한(`tries`)과 전체 대기 상한(`BUSY_RETRY_BUDGET_S`)을 둘 다 지키고,
    실패 시 로그 원문·대기시간·WAL 크기·checkpoint 상태·보유자 단서를 rotation_busy/rotation_errors
    에 남긴다. 최종 실패 예외에는 `busy_detail` 을 붙여 `_record_error` 가 같은 값을 원장 열로 남긴다.
    """
    last = None
    waits = []
    errors = []
    t0 = time.monotonic()
    for i in range(max(1, tries)):
        try:
            c.execute(sql, args)
            c.commit()
            if i > 0:
                d = _busy_detail(c, phase=phase, attempts=i + 1, waits_ms=waits,
                                 errors=errors, note=note)
                record_busy(c, phase=phase, kind="busy_retry", rid=rid, market=market, detail=d)
            return i
        except sqlite3.OperationalError as exc:
            last = exc
            code = getattr(exc, "sqlite_errorcode", None)
            errors.append("%s: %s" % (type(exc).__name__, str(exc)[:300]))
            try:
                c.rollback()
            except Exception:
                pass
            if code not in BUSY_CODES + (None,):
                raise
            backoff = 0.4 * (i + 1)
            time.sleep(backoff)
            waits.append(int(backoff * 1000))
            if (time.monotonic() - t0) > BUSY_RETRY_BUDGET_S:
                errors.append("retry_budget_exceeded(%.1fs)" % (time.monotonic() - t0))
                break
    if last is not None:
        d = _busy_detail(c, phase=phase, attempts=len(errors), waits_ms=waits,
                         errors=errors, note=note or sql[:120])
        try:
            last.busy_detail = d
        except Exception:
            pass
        record_busy(c, phase=phase, kind="busy_exhausted", rid=rid, market=market, detail=d,
                    error_text=errors[-1] if errors else None,
                    note="재시도 상한(%d회) 소진" % tries)
    raise last if last else sqlite3.OperationalError("exec_retry_failed")


def _sane(o):
    """JSON 직렬화 안전화 — None 키/혼합 키로 sort_keys 가 깨지지 않게 문자열 키로 바꾼다."""
    if isinstance(o, dict):
        return {str(k): _sane(v) for k, v in o.items()}
    if isinstance(o, (list, tuple)):
        return [_sane(x) for x in o]
    if isinstance(o, (str, int, float, bool)) or o is None:
        return o
    return str(o)


def _db_ident(c):
    """연결이 가리키는 DB 식별자(경로만, 민감정보 없음)."""
    try:
        row = c.execute("pragma database_list").fetchall()
        return ",".join(str(r[2]) for r in row if r[2])
    except Exception:
        return None


def _sqlite_err(exc):
    code = getattr(exc, "sqlite_errorcode", None)
    name = getattr(exc, "sqlite_errorname", None)
    return code, name


def _proc_snapshot():
    """실패 시점의 다른 파이썬 프로세스(중첩 조사용) — 명령·PID만, 민감정보 없음."""
    out = []
    me = os.getpid()
    try:
        for d in Path("/proc").iterdir():
            if not d.name.isdigit() or int(d.name) == me:
                continue
            try:
                cmd = (d / "cmdline").read_bytes().replace(b"\x00", b" ").decode("utf-8", "replace")
            except Exception:
                continue
            if "python" not in cmd:
                continue
            keep = [t for t in cmd.split() if t.endswith(".py") or t in ("python3", "python")]
            out.append({"pid": int(d.name), "cmd": " ".join(keep)[:200]})
    except Exception:
        pass
    return out[:12]


def _db_files(db_path):
    """WAL/-shm 상태(실패 시점의 잠금 단서)."""
    out = {}
    try:
        for suf in ("", "-wal", "-shm"):
            f = Path(str(db_path) + suf)
            if f.exists():
                st = f.stat()
                out[suf or "db"] = {"size": st.st_size, "mtime": int(st.st_mtime)}
    except Exception:
        pass
    return out


def _record_error(c, rid, code_market, phase, exc, *, step_no=None, step_name=None,
                  db_role=None, db_path=None, started_at=None, write_begin_at=None,
                  write_end_at=None, note=None, sql=None):
    """예외 원문·sqlite_errorcode·단계·시각을 append-only 로 남긴다(민감정보 없음).

    41차 P1-A: `sqlite_diag.diagnose()` 의 진단 붚음을 같은 행의 note(`ctx=`)와 별도 JSON 열에 넣는다 —
    SQLite 기본/확장 코드, DB·WAL·SHM 접근권한/크기, 연결 모드·PRAGMA, 실패 SQL, 경합 프로세스,
    디스크·메모리·TMPDIR·fd 가 한 번에 남는다. 어떤 값이 없으면 `null`로 정직하게 남긴다.
    """
    code, name = _sqlite_err(exc) if exc is not None else (None, None)
    msg = None
    if exc is not None:
        msg = ("%s: %s" % (type(exc).__name__, str(exc)))[:600]
    ctx = dict(procs=_proc_snapshot(), db_files=_db_files(db_path) if db_path else None)
    diag = SD.diagnose(exc, db_path=db_path, conn=c, sql=sql, phase=phase, note=note) if exc is not None else None
    if diag is not None:
        try:
            diag["errorcode"] = diag["codes"].get("errorcode")
        except Exception:
            pass
    # 30차 P0-C: exec_retry 가 붙인 busy 계측(대기시간·재시도·WAL·checkpoint)을 원장 열로 옮긴다.
    bd = getattr(exc, "busy_detail", None) if exc is not None else None
    try:
        c.execute("""insert into rotation_errors(rotation_id,market,phase,step_no,step_name,
                     exc_type,exc_message,sqlite_errorcode,sqlite_errorname,db_role,db_path,
                     started_at,failed_at,elapsed_s,write_begin_at,write_end_at,note,created_at,
                     busy_wait_ms_total,busy_wait_ms_max,busy_attempts,busy_retries,busy_detail_json,
                     diag_json,failure_sql)
                     values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                  (rid, code_market, phase, step_no, step_name,
                   type(exc).__name__ if exc is not None else None, msg, code, name,
                   db_role or "ledger", db_path or _db_ident(c),
                   started_at, now_s(),
                   round(time.monotonic() - started_at_monotonic.get(rid, time.monotonic()), 3)
                   if started_at else None,
                   write_begin_at, write_end_at,
                   ((note or "") + " | ctx=" + json.dumps(_sane(ctx), ensure_ascii=False))[:4000],
                   now_s(),                   (bd or {}).get("wait_ms_total"), (bd or {}).get("wait_ms_max"),
                   (bd or {}).get("attempts"), (bd or {}).get("retries"),
                   (json.dumps(_sane(bd), ensure_ascii=False)[:4000] if bd else None),
                   (json.dumps(_sane(diag), ensure_ascii=False, default=str)[:6000] if diag else None),
                   (str(sql)[:200] if sql else None)))
        c.commit()
        if bd:
            # 잠금이 풀린 이 시점에 잠금 저널도 남긴다(exec_retry 안에서는 원장이 잠겨 있어 파일로 갔다).
            record_busy(c, phase=phase, kind="busy_exhausted", rid=rid, market=code_market,
                        detail=bd, error_text=msg,
                        note="rotation_errors 와 같은 잠금 계측(재시도 소진)")
    except Exception:
        # 원장에 못 쓰는 상황(그 자체가 lock)에서는 파일로 떨어뜨린다 — 실패가 조용히 사라지면 안 된다.
        rec = dict(rotation_id=rid, market=code_market, phase=phase, step_no=step_no,
                   step_name=step_name, exc_type=(type(exc).__name__ if exc else None),
                   exc_message=msg, sqlite_errorcode=code, sqlite_errorname=name,
                   db_role=db_role, db_path=db_path, started_at=started_at, failed_at=now_s(),
                   write_begin_at=write_begin_at, write_end_at=write_end_at, note=note, ctx=ctx,
                   diag=diag, failure_sql=(str(sql)[:200] if sql else None))
        try:
            fb = Path(str(db_path or c and _db_ident(c) or ".").split(",")[0]).parent
            fb.mkdir(parents=True, exist_ok=True)
            with open(fb / "rotation_errors_fallback.jsonl", "a", encoding="utf-8") as fh:
                fh.write(json.dumps(_sane(rec), ensure_ascii=False) + "\n")
        except Exception:
            pass
        try:
            print("[rotation_error] %s %s %s" % (phase, type(exc).__name__ if exc else "-",
                                                 (str(exc) if exc else "")[:300]), file=sys.stderr)
        except Exception:
            pass


started_at_monotonic = {}


def _step(c, rid, no, name, status, detail):
    exec_retry(c, "insert or replace into rotation_steps(rotation_id,step_no,step_name,status,"
                  "detail_json,at) values(?,?,?,?,?,?)",
               (rid, no, name, status,
                json.dumps(_sane(detail), ensure_ascii=False, sort_keys=True, default=str), now_s()))


def _panel_content(c, code, upto_ts, sample=1500):
    """이전 세대 보존 증거 — 컷오프 이하 패널의 행 수·전체 키 해시·표본 내용 해시.

    세대교체 중에는 **새 행이 추가**될 수 있다(적재). 그래서 '추가'는 허용하고
    '기존 행의 변형·삭제'만 검출한다: 컷오프 이하 기존 행 표본(1,500개)의 내용 해시를
    회차 전후로 비교하고, 행 수가 줄지 않았는지 확인한다.
    """
    rows = c.execute("select symbol,bar_ts," + ",".join(f"f{i}" for i in range(18)) + ",lab,net_d0"
                     " from research_panel where market=? and bar_ts<=? order by bar_ts,symbol",
                     (code, int(upto_ts))).fetchall()
    if not rows:
        return dict(rows=0, keys=None, sample=0, max_bar_ts=int(upto_ts))
    keys = hashlib.sha1("|".join(f"{r[0]}:{r[1]}" for r in rows).encode()).hexdigest()[:16]
    step = max(1, len(rows) // sample)
    pick = rows[::step][:sample]
    h = hashlib.sha1()
    for r in pick:
        h.update(repr(r).encode())
    return dict(rows=len(rows), keys=keys, sample=len(pick),
                content=hashlib.sha1(h.digest()).hexdigest()[:16], max_bar_ts=int(upto_ts))


def _panel_probe_rows(c, code, upto_ts, sample=1500):
    rows = c.execute("select symbol,bar_ts," + ",".join(f"f{i}" for i in range(18)) + ",lab,net_d0"
                     " from research_panel where market=? and bar_ts<=? order by bar_ts,symbol",
                     (code, int(upto_ts))).fetchall()
    step = max(1, len(rows) // sample) if rows else 1
    return rows[::step][:sample]


def _gen_row(c, code, gen=None):
    cols = [d[1] for d in c.execute("pragma table_info(research_generations)")]
    q = "select * from research_generations where market=?"
    args = [code]
    if gen is not None:
        q += " and gen=?"
        args.append(gen)
    else:
        q += " order by gen desc limit 1"
    r = c.execute(q, args).fetchone()
    return dict(zip(cols, r)) if r else None


def _panel_fingerprint(c, code, upto_ts):
    """컷오프 이하 패널의 **싼 지문** — 행 수·최대/합계 bar_ts(인덱스만으로 계산, 110k행 해시 불필요)."""
    row = c.execute("select count(*), coalesce(max(bar_ts),0), coalesce(sum(bar_ts),0)"
                    " from research_panel where market=? and bar_ts<=?",
                    (code, int(upto_ts))).fetchone()
    a, b, d = (row + (0, 0, 0))[:3] if row else (0, 0, 0)
    return dict(rows=int(a or 0), max_bar_ts=int(b or 0), bar_ts_sum=int(d or 0))


BASELINE_SAMPLE = 300


def _preserve_baseline(c, code, upto_ts, refresh=False):
    """①단계 기준선 — 한 번만 계산해 research_meta 에 고정한다(매 회차 110k행 재해시 금지).

    기준선 상징: 컷오프 이하 **행 수** + 최신순 표본 300행의 (키·내용) 해시.
    이 기준선은 세대 컷오프마다 불변이다 — 행이 늘어나는 것은 허용(추가 적재),
    행이 줄거나 표본 내용이 바뀌면 위반이다.
    """
    key = "preserve_baseline:%d" % int(upto_ts)
    if not refresh:
        raw = AR.meta_get(c, code, key)
        if raw:
            try:
                b = json.loads(raw)
                if isinstance(b, dict) and "sample" in b:
                    b["cached"] = True
                    return b
            except Exception:
                pass
    fp = _panel_fingerprint(c, code, upto_ts)
    cols = ",".join(f"f{i}" for i in range(18))
    sample = []
    if fp["rows"] > 0:
        rows = c.execute("select symbol,bar_ts," + cols + ",lab,net_d0 from research_panel"
                         " where market=? and bar_ts<=? order by bar_ts desc, symbol limit ?",
                         (code, int(upto_ts), BASELINE_SAMPLE)).fetchall()
        sample = [dict(s=r[0], t=int(r[1]),
                       h=hashlib.sha1(repr(r).encode()).hexdigest()[:16]) for r in rows]
    keys = hashlib.sha1("|".join(f"{s['s']}:{s['t']}" for s in sample).encode()).hexdigest()[:16]
    b = dict(cut=int(upto_ts), rows=fp["rows"], keys=keys, sample=sample, fingerprint=fp,
             created_at=now_s(), cached=False,
             rule="컷오프 이하 행 수 + 최신순 표본 300행 내용. 행 추가는 허용, 감소·변형은 위반")
    AR.meta_set(c, code, key, json.dumps(b, ensure_ascii=False))
    try:
        c.commit()
    except sqlite3.Error:
        pass
    return b


def _check_preserve(c, code, upto_ts, baseline):
    """①단계 검사 — 지문(행 수) + 기준선 표본 300행을 인덱스로 하나씩 읽어 대조(전체 스캔 없음)."""
    if not baseline:
        return dict(ok=None, reason="이전 세대 기록 없음(첫 세대)", rows_before=0, rows_after=None,
                    sample_checked=0, sample_missing=0, sample_changed=0, keys=None)
    fp = _panel_fingerprint(c, code, upto_ts)
    cols = ",".join(f"f{i}" for i in range(18))
    miss = changed = checked = 0
    for s in baseline.get("sample") or []:
        r = c.execute("select symbol,bar_ts," + cols + ",lab,net_d0 from research_panel"
                      " where market=? and symbol=? and bar_ts=?",
                      (code, s["s"], int(s["t"]))).fetchone()
        checked += 1
        if r is None:
            miss += 1
        elif hashlib.sha1(repr(r).encode()).hexdigest()[:16] != s["h"]:
            changed += 1
    intact = (miss == 0 and changed == 0 and fp["rows"] >= int(baseline.get("rows") or 0))
    return dict(ok=bool(intact), rows_before=int(baseline.get("rows") or 0), rows_after=fp["rows"],
                sample_checked=checked, sample_missing=miss, sample_changed=changed,
                keys=baseline.get("keys"), fingerprint=fp, baseline_created=baseline.get("created_at") or baseline.get("baseline_created"))


def _ckpt_path(state_dir):
    if not state_dir:
        return None
    return Path(state_dir) / CKPT_FILENAME


def _ckpt_load_all(state_dir):
    """체크포인트 파일 전체(시장별 + pending 목록). 없거나 깨졌으면 빈 구조."""
    p = _ckpt_path(state_dir)
    if p is None:
        return {"markets": {}, "schema": CKPT_SCHEMA}
    try:
        d = json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return {"markets": {}, "schema": CKPT_SCHEMA}
    if not isinstance(d, dict) or not isinstance(d.get("markets"), dict):
        # 40차 형식({"markets":{...}}) 이 아닌 단일 시장 문서도 읽는다.
        if isinstance(d, dict) and d.get("market"):
            return {"markets": {d["market"]: d}, "updated_at": d.get("at"), "schema": 1}
        return {"markets": {}, "schema": CKPT_SCHEMA}
    return d


def load_checkpoint(state_dir, market=None):
    """이전 회차 체크포인트(미완료 단계 포함) — 없거나 깨졌으면 None.

    파일 구조: {"markets": {"UP": {...}}, "updated_at": ...} — 시장별로 보존한다.
    """
    rec = (_ckpt_load_all(state_dir).get("markets") or {}).get(market)
    return rec if isinstance(rec, dict) else None


def load_pending(state_dir, market):
    rec = load_checkpoint(state_dir, market) or {}
    out = rec.get("pending")
    return [e for e in out if isinstance(e, dict)] if isinstance(out, list) else []


def select_pending(pending, run_key, input_snapshot_id=None):
    """이번 run_key 에 이어할 작업이 있는지 — **입력 스냅숏까지 같아야** 이어한다.

    반환 (entry|None, decision). decision ∈ {resume_checkpoint, stale_input, no_pending}
    · stale_input: 같은 run_key 인데 입력 내용 식별자가 다르다 → 이전 평가를 섞지 않고 버린다.
    """
    if not run_key:
        return None, dict(decision="no_pending", reason="run_key_absent")
    for e in pending or []:
        if e.get("run_key") != run_key:
            continue
        snap = e.get("input_snapshot_id")
        if input_snapshot_id and snap and snap != input_snapshot_id:
            return None, dict(decision="stale_input", entry_snapshot=snap,
                             current_snapshot=input_snapshot_id,
                             at=e.get("at"), rotation_id=e.get("rotation_id"),
                             reason="같은 run_key 이나 입력 스냅숏이 다름 — 이전 평가/단계 결과를 버리고 재계산")
        return e, dict(decision="resume_checkpoint", rotation_id=e.get("rotation_id"),
                       deferred_steps=e.get("deferred_steps") or [], at=e.get("at"),
                       same_snapshot=bool(snap and snap == input_snapshot_id))
    return None, dict(decision="no_pending")


def _pending_from_ledger(c, code, run_key, exclude_rid=None):
    """원장에서 미수행 5~7단계를 재구성한다(강제중단으로 체크포인트를 못 남긴 경우의 복구).

    조건: research_runs에 이 run_key 의 **completed** 평가가 있고, 어느 회차에서도 5·6·7단계가
    ok/skipped 로 끝나지 않았다. 반환은 체크포인트 pending 항목과 같은 모양.
    """
    if not run_key:
        return None
    try:
        run = c.execute("select run_key,status,n_tested,n_passed,n_rejected,n_dev_rows,n_dev_days,"
                        "base_rate,baselines_json,finished_at from research_runs where run_key=?",
                        (run_key,)).fetchone()
    except sqlite3.Error:
        return None
    if not run or run[1] != "completed":
        return None
    try:
        rows = c.execute("select rotation_id,started_at,checkpoint_status,deferred_steps from rotation_runs"
                         " where market=? and run_key=? order by started_at desc limit 6", (code, run_key)).fetchall()
    except sqlite3.Error:
        rows = []
    if not rows:
        # 41차 P0-B(E): 평가 직후 강제중단이면 research_runs 에는 completed 가 있는데
        #   rotation_runs.run_key 는 아직 NULL 이다(마지막 UPDATE 를 못 했으므로). 이 경우도 복구 대상이다.
        return dict(run_key=run_key, input_snapshot_id=None, deferred_steps=[5, 6, 7],
                    rotation_id=None, at=run[9], source="ledger_scan_no_run_row",
                    engine=dict(status="completed", tested=run[2], passed=run[3], rejected=run[4],
                                n_dev_rows=run[5], n_dev_days=run[6], base_rate=run[7],
                                baselines=(json.loads(run[8]) if run[8] else {}),
                                frozen=[r[0] for r in c.execute(
                                    "select rule_id from candidate_trials where run_key=?"
                                    " and verdict='candidate' order by rule_id", (run_key,)).fetchall()],
                                run_key=run_key, evaluated_at=run[9]))
    for rid, started, ckst, defs in rows:
        if rid == exclude_rid:
            continue
        try:
            st = dict(c.execute("select step_no,status from rotation_steps where rotation_id=?", (rid,)).fetchall())
        except sqlite3.Error:
            st = {}
        missing = [n for n in (5, 6, 7) if st.get(n) not in ("ok", "skipped", "skipped_no_new_data")]
        if not missing:
            continue
        try:
            frozen = [r[0] for r in c.execute(
                "select rule_id from candidate_trials where run_key=? and verdict='candidate'"
                " order by rule_id", (run_key,)).fetchall()]
        except sqlite3.Error:
            frozen = []
        try:
            base = json.loads(run[8]) if run[8] else {}
        except Exception:
            base = {}
        return dict(run_key=run_key, input_snapshot_id=None, deferred_steps=missing,
                    rotation_id=rid, at=started, source="ledger_scan",
                    engine=dict(status="completed", tested=run[2], passed=run[3], rejected=run[4],
                                n_dev_rows=run[5], n_dev_days=run[6], base_rate=run[7],
                                baselines=base, frozen=frozen, run_key=run_key,
                                evaluated_at=run[9]))
    return None


def save_checkpoint(state_dir, data, *, pending_entry=None, resolve_run_keys=(), supersede_run_keys=()):
    """체크포인트 원자적 쓰기(tmp → replace) + **pending 병합**.

    · 시장별 마지막 회차 상태를 보존하고(다른 시장 덮어쓰기 금지),
    · 미완료 5~7단계는 `pending` 목록으로 **회차를 건너 보존**한다(다음 회차가 중간 회차의
      예산정지에 막혀 일을 잃지 않도록),
    · 이번에 끝낸 run_key 는 목록에서 지우고, 6시간이 지난 항목은 `dropped` 로 이유와 함께 남긴다.
    """
    p = _ckpt_path(state_dir)
    if p is None:
        return False
    try:
        cur = _ckpt_load_all(state_dir)
        markets = cur.get("markets") if isinstance(cur.get("markets"), dict) else {}
        market = data.get("market")
        old = markets.get(market) if isinstance(markets.get(market), dict) else {}
        pend = [e for e in (old.get("pending") or []) if isinstance(e, dict)]
        now_ts = time.time()
        dropped = list(old.get("dropped") or [])[-20:]
        keep = []
        sup = set(supersede_run_keys or ())
        for e in pend:
            if e.get("run_key") in set(resolve_run_keys or ()):
                continue
            if e.get("run_key") in sup:
                dropped.append(dict(run_key=e.get("run_key"), reason="superseded_by_new_input",
                                    at=e.get("at"), rotation_id=e.get("rotation_id")))
                continue
            try:
                age = now_ts - float(e.get("at_epoch") or now_ts)
            except (TypeError, ValueError):
                age = 0.0
            if age > PENDING_TTL_SEC:
                dropped.append(dict(run_key=e.get("run_key"), reason="ttl_expired",
                                    at=e.get("at"), age_s=round(age, 1)))
                continue
            keep.append(e)
        if pending_entry:
            keep = [e for e in keep if e.get("run_key") != pending_entry.get("run_key")]
            keep.append(pending_entry)
        data = dict(data)
        data["pending"] = keep[-8:]
        data["dropped"] = dropped[-20:]
        data["schema"] = CKPT_SCHEMA
        markets[market] = data
        cur["markets"] = markets
        cur["schema"] = CKPT_SCHEMA
        cur["updated_at"] = data.get("at")
        tmp = Path(str(p) + ".tmp")
        tmp.write_text(json.dumps(cur, ensure_ascii=False, default=str), encoding="utf-8")
        os.replace(str(tmp), str(p))
        return True
    except OSError:
        return False


def rotate(db, market="UP", budget=30.0, source_db=None, force_cycle=False, quiet=False,
           do_hypothesis=False, total_budget=None, state_dir=None, run_origin=None,
           origin_evidence=None):
    """do_hypothesis=True 는 **가설 생성까지** 한다(수십 초 소요 → 예약 45초 회차에서는 쓰지 않는다).
    예약 회차의 ⑦단계는 실패 원장 **연결**만 하고, 생성은 별도 실행(일일/AI 턴)에서 한다."""
    """세대교체 1회차. 반환 dict 는 auto_researcher 요약 + rotation 증거.

    40차 P0-1: `total_budget`(기본 34초) 안에서
    connect → preserve(이전 세대 보존) → ingest_confirm(수집/입력확인) → features_eval(특징·가설·평가)
    → store_pass_fail → shadow_register → failure_link → recollection 단계를 돌고,
    시간이 모자란 단계는 `deferred` 로 정직하게 남긴 뒤 체크포인트에 저장해 다음 회차가 이어간다.

    41차: 회차 출처(`run_origin`: scheduled|test|manual|unknown)와 입력 스냅숏·데이터 끝·
    재개 결정(`resume_decision`)을 같은 행에 남긴다. 미완료 ⑤~⑦은 체크포인트 `pending` 목록과
    원장 스캔 두 곳에서 복구한다(강제중단으로 파일을 못 쓴 경우에도 일을 잃지 않는다).
    """
    code = AR.ALIAS.get(str(market).lower(), market)
    t0 = time.monotonic()
    total_budget = float(total_budget if total_budget else TOTAL_BUDGET_SEC)
    run_origin = (run_origin or os.environ.get("ROT_RUN_ORIGIN") or "manual").strip().lower()
    if run_origin not in RUN_ORIGINS:
        run_origin = "unknown"
    origin_evidence = origin_evidence or "api_default"
    hard_deadline = t0 + total_budget
    stage_log = []

    def _remaining():
        return hard_deadline - time.monotonic()

    # A183(2026-12-07): 단계 진행을 **회차 원장에 즉시** 남긴다.
    #   증상: 12-07 06:38 감시자(timeout_guard)가 끊은 회차는 rotation_runs.stages_json='[]',
    #   run_key/tested=NULL 로 남아 **무엇이 시간을 썼는지 사후에 알 수 없었다**("invisible round").
    #   이제 단계가 끝날 때마다 stages_json 을 커밋하므로 강제중단에도 증거가 남는다.
    persist = {"c": None, "rid": None}

    def _flush_progress():
        cc, rr = persist.get("c"), persist.get("rid")
        if cc is None or not rr:
            return
        try:
            cc.execute("update rotation_runs set stages_json=? where rotation_id=?",
                       (json.dumps(_sane(stage_log), ensure_ascii=False), rr))
            cc.commit()
        except Exception:
            pass

    def _stage(name, status, t_start, budget_s, **kw):
        el = kw.pop("_elapsed", None)
        rec = dict(name=name, status=status, budget_s=round(float(budget_s), 2),
                   elapsed_s=round(float(el) if el is not None else (time.monotonic() - t_start), 2))
        for k, v in kw.items():
            rec[k] = round(v, 3) if isinstance(v, float) else v
        stage_log.append(rec)
        _flush_progress()
        return rec
    # P0-3: 같은 원장에 두 회차가 겹치면 서로의 쓰기 락을 15~30초 기다린다(그 자체가 실패 원인).
    # 비차단 파일 락으로 직렬화하고, 이미 돌고 있으면 이번 회차는 조용히 넘긴다(다음 30분 회차가 한다).
    lock_path = Path(str(db) + ".rotation.lock")
    try:
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        lock_fh = open(lock_path, "a+")
    except Exception:
        lock_fh = None
    if lock_fh is not None:
        try:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            # 30차 P0-C: 잠금 보유자 단서(pid·시작시각·회차)를 읽어 저널에 남긴다.
            holder = {}
            try:
                lock_fh.seek(0)
                holder = json.loads(lock_fh.read() or "{}")
            except Exception:
                holder = {}
            try:
                lock_fh.close()
            except Exception:
                pass
            detail = dict(phase="file_lock", attempts=1, retries=0, waits_ms=[0],
                          wait_ms_total=0, wait_ms_max=0, holder=holder,
                          wal=_wal_state(db), procs=_proc_snapshot(),
                          note="flock 경합 — 이번 회차 busy_skip")
            try:
                cL = connect(db)
                try:
                    record_busy(cL, phase="file_lock", kind="busy_skip", rid=None, market=code,
                                detail=detail, holder=holder,
                                note="다른 회차가 원장을 쓰는 중(잠금 대기 대신 이번 회차 건너뜀)")
                finally:
                    cL.close()
            except Exception:
                pass
            return dict(rotation_id=None, market=code, status="busy_skip", prev_gen=None,
                        note="다른 회차가 원장을 쓰는 중(잠금 대기 대신 이번 회차 건너뜀)",
                        lock_holder=holder, engine=None, sec=0.0, checkpoint_status="ok",
                        deferred_steps=[], run_status="busy_skip")
        else:
            try:
                lock_fh.seek(0)
                lock_fh.truncate()
                lock_fh.write(json.dumps({"pid": os.getpid(), "market": code,
                                          "at": now_s(), "trigger":
                                          "forced" if force_cycle else "auto"},
                                         ensure_ascii=False))
                lock_fh.flush()
            except Exception:
                pass
    log = (lambda *x: None) if quiet else (lambda m: print(m, flush=True))
    t_connect = time.monotonic()
    rid = "ROT_" + hashlib.sha1(f"{code}|{now_s()}|{time.time()}".encode()).hexdigest()[:12]
    started_mono_iso = now_s()
    started_at_monotonic[rid] = t_connect
    try:
        c = connect(db, busy_ms=int(max(2000.0, min(float(LEDGER_BUSY_MS),
                                                    max(2.0, _remaining() * 0.5) * 1000))))
        _stage("connect", "ok", t_connect, 2.0)
    except Exception as exc:
        # 원장 연결 자체가 실패하면 원장에 쓸 수 없다 — stderr + 별도 파일로 남긴다.
        _record_error(None, rid, code, "connect", exc, db_role="ledger", db_path=str(db),
                      started_at=now_s(), note="ledger_connect_failed")
        raise
    # 이전에 SIGKILL/timeout 으로 끝난 회차가 'running' 으로 남아 있으면 interrupted 로 정리한다
    # (중복 실행·상태 오독 방지). 원장 행은 지우지 않는다.
    try:
        c.execute("update rotation_runs set status='interrupted', finished_at=? where status='running'",
                  (now_s(),))
        c.commit()
    except Exception:
        try:
            c.rollback()
        except Exception:
            pass
    prev = _gen_row(c, code)
    prev_gen = int(prev["gen"]) if prev else None
    prev_cut = (prev or {}).get("watermark_ts") or (prev or {}).get("data_cutoff_ts")
    t_pres = time.monotonic()
    baseline = _preserve_baseline(c, code, prev_cut) if prev_cut else None
    _stage("preserve_baseline", "ok" if baseline is not None else "skipped", t_pres, 1.0,
           rows=(baseline or {}).get("rows"), cached=(baseline or {}).get("cached"))
    try:
        exec_retry(c, """insert into rotation_runs(rotation_id,market,status,trigger,started_at,
                       prev_gen,prev_preserved,steps_json,run_origin,origin_evidence,owner_pid)
                       values(?,?,?,?,?,?,?,?,?,?,?)""",
                   (rid, code, "running", "forced" if force_cycle else "auto", now_s(), prev_gen,
                    0, "[]", run_origin, origin_evidence, os.getpid()))
    except Exception as exc:
        _record_error(c, rid, code, "insert_run", exc, step_no=0, step_name="insert_run",
                      db_role="ledger", db_path=str(db), started_at=now_s(),
                      note="rotation_runs insert 실패")
        raise
    out = dict(rotation_id=rid, market=code, prev_gen=prev_gen, status="running",
               run_origin=run_origin, origin_evidence=origin_evidence)
    persist["c"], persist["rid"] = c, rid
    # ── 이전 회차 체크포인트 — 미완료 단계(deferred)가 있으면 이번 회차가 **이어서** 한다.
    #  41차: 마지막 회차만 보지 않고 pending 목록(회차를 건너 보존)과 원장 스캔을 함께 본다.
    prev_ck = load_checkpoint(state_dir, code) if state_dir else None
    resume_from = None
    if prev_ck and prev_ck.get("market") == code and (prev_ck.get("deferred_steps") or []):
        resume_from = prev_ck    # ── 평가 엔진 1회(수집/입력확인 → 특징 계산 → 가설 생성·평가를 내부에서 수행)
    t_engine = time.monotonic()
    eng_budget = max(4.0, min(float(budget), _remaining() - ENGINE_RESERVE_SEC))
    try:
        # 41차 P1-A: SQLITE_CANTOPEN(14)은 환경(작은 TMPDIR·임시파일 불가) 때문에 **일시적으로** 난다.
        #   남은 예산이 있으면 한 번 다시 시도한다(원인은 rotation_errors.diag_json 에 그대로 남는다).
        try:
            eng = AR.run_one(code, db, eng_budget, new_cycle=force_cycle, log=log)
        except sqlite3.OperationalError as e1:
            if getattr(e1, "sqlite_errorcode", None) == 14 and _remaining() > 8.0:
                _stage("engine_retry", "retry", time.monotonic(), 0.0,
                       reason="SQLITE_CANTOPEN(임시파일 불가) — 환경 조정 후 1회 재시도")
                _record_error(c, rid, code, "engine", e1, step_no=4, step_name="evaluate_candidates",
                              db_role="ledger", db_path=str(db), started_at=now_s(),
                              note="CANTOPEN 1차 실패 — 재시도", sql="run_one(ingest|features|search)")
                eng_budget = max(4.0, min(float(budget), _remaining() - ENGINE_RESERVE_SEC))
                eng = AR.run_one(code, db, eng_budget, new_cycle=force_cycle, log=log)
            else:
                raise
        engine_sec = float(eng.get("sec") or (time.monotonic() - t_engine))
        _stage("ingest_confirm", "ok" if eng.get("ingest_done") else "partial", t_engine, eng_budget,
               _elapsed=eng.get("sec_ingest"),
               engine_status=eng.get("status"), new_rows=eng.get("new_rows"),
               ingest_done=eng.get("ingest_done"), resume_at=eng.get("resume_at"))
        _stage("features_eval", "ok" if eng.get("status") in ("completed", "no_new_data")
               else ("partial" if eng.get("status") in ("ingest_partial", "budget_stop", "waiting_for_days")
                     else "error"), t_engine, eng_budget, _elapsed=eng.get("sec_eval"),
               tested=eng.get("tested"), passed=eng.get("passed"), engine_status=eng.get("status"))
    except Exception as e:                      # 엔진 예외도 원장에 남기고 올린다
        eng = dict(market=code, status="error", error=f"{type(e).__name__}: {e}", new_rows=0,
                   tested=0, passed=0, rejected=0, frozen=[])
        _stage("features_eval", "error", t_engine, eng_budget, error=eng["error"])
        _record_error(c, rid, code, "engine", e, step_no=4, step_name="evaluate_candidates",
                      db_role="ledger", db_path=str(db), started_at=now_s(),
                      note="auto_researcher.run_one 예외", sql="run_one(ingest|features|search)")
        _step(c, rid, 4, "evaluate_candidates", "error", dict(error=eng["error"]))
    out["engine"] = {k: eng.get(k) for k in
                     ("status", "new_rows", "panel_total", "tested", "passed", "rejected",
                      "frozen", "run_key", "data_sig", "panel_gen", "split", "cycle_due",
                      "sec", "sec_ingest", "sec_eval", "ingest_done", "note",
                      "budget_skipped_eval", "eval_needed", "eval_gate", "prior_status_of_run_key",
                      "resumed_eval", "eval_phase_saved", "eval_attempts")}
    out["engine_status"] = eng.get("status")
    # A183: 엔진 결과를 회차 원장에 **즉시** 커밋한다(감시자가 끊어도 run_key·tested·단계가 남는다).
    try:
        c.execute("update rotation_runs set run_key=?, data_sig=?, tested=?, passed=?, rejected=?,"
                  " stages_json=?, sec=? where rotation_id=?",
                  (eng.get("run_key"), eng.get("data_sig"), eng.get("tested"), eng.get("passed"),
                   eng.get("rejected"), json.dumps(_sane(stage_log), ensure_ascii=False),
                   round(time.monotonic() - t0, 2), rid))
        c.commit()
    except sqlite3.Error:
        pass

    status = str(eng.get("status") or "error")
    # 94차 #20171 2항: `budget_stop` 은 **재평가가 필요한데 예산이 모자란** 회차만 가리킨다.
    #   DEV 서명이 그대로인 회차는 budget_stop 이 아니라 `no_new_data`(정상 대기)로 끝난다(엔진 수정).
    #   재평가 대기 회차는 run_key 가 있으므로 다음 회차가 **같은 입력으로 272 격자를 이어** 시험한다.
    pending_eval = bool(status == "budget_stop" and eng.get("run_key"))
    # P0-6: 엔진 상태를 회차 상태 5종으로 정규화한다(원문은 engine_status 로 보존).
    run_status = ENGINE_TO_RUN.get(status, "error")
    ok = status in ("completed", "no_new_data")
    # 40차 P0-1: 단계별 예산 판정·미완료(deferred) 목록·재개(resume)
    deferred = []

    def _budget_ok(need=MIN_STEP_SEC):
        return _remaining() >= float(need)

    # 이전 회차가 ⑤~⑦을 못 끝냈고 이번 엔진 결과가 **같은 실행(run_key)** 이면 그 결과로 이어서 쓴다.
    step_eng = eng
    resumed = None
    # 41차 P0-B: 재개 결정 — ① pending 목록(체크포인트) → ② 원장 스캔(체크포인트 유실 복구)
    cur_snap = eng.get("input_snapshot_id")
    cur_run_key = eng.get("run_key")
    pend = load_pending(state_dir, code) if state_dir else []
    if resume_from and resume_from.get("run_key") and not any(
            e.get("run_key") == resume_from.get("run_key") for e in pend):
        pend = pend + [dict(run_key=resume_from.get("run_key"),
                            input_snapshot_id=resume_from.get("input_snapshot_id"),
                            deferred_steps=resume_from.get("deferred_steps"),
                            engine=resume_from.get("engine") or {},
                            rotation_id=resume_from.get("rotation_id"),
                            at=resume_from.get("at"), source="checkpoint_last")]
    pending_entry, resume_decision = select_pending(pend, cur_run_key, cur_snap)
    if status == "no_new_data" and cur_run_key and pending_entry is None:
        # stale_input 은 이전 평가를 그대로 쓰지 않는다는 뜻이지만, run_key 가 같다면 DEV 내용은 같다.
        #   안전한 기본값은 **원장(research_runs)에 기록된 그 run_key 의 평가**로 ⑤~⑦만 마치는 것이다.
        if resume_decision.get("decision") == "stale_input":
            resume_decision["reset"] = True
            resume_decision["reset_note"] = ("입력 스냅숏이 달라 체크포인트 항목을 버렸다. 평가를 재사용하지 않고 "
                                             "원장의 해당 run_key 평가(내용 동일)로만 ⑤~⑦을 마저한다.")
        led = _pending_from_ledger(c, code, cur_run_key, exclude_rid=rid)
        if led:
            pending_entry = led
            resume_decision = dict(decision="resume_ledger", rotation_id=led.get("rotation_id"),
                                   deferred_steps=led.get("deferred_steps"),
                                   reason=("체크포인트에 미완료 기록이 없어 원장(research_runs·rotation_steps)"
                                           "에서 미수행 5~7단계를 재구성해 이어함(강제중단 복구)"))
    if pending_entry:
        pe = pending_entry.get("engine") or {}
        step_eng = dict(eng)
        for k in ("tested", "passed", "rejected", "frozen", "baselines", "n_dev_rows",
                  "n_dev_days", "base_rate", "p_threshold", "run_key", "data_sig"):
            # 94차 #20171 2항: 이전 회차 값은 **이번 엔진 결과가 비어 있을 때만** 채운다.
            #   종전에는 덮어써서, 이번 회차가 272 격자를 완료해도(test status=completed, tested=272)
            #   이전 budget_stop 항목의 tested=0 이 보고·하트비트에 찍혔다(run6 실측).
            if step_eng.get(k) in (None, [], {}, 0) and pe.get(k) not in (None, [], {}):
                step_eng[k] = pe[k]
        resumed = dict(from_rotation_id=pending_entry.get("rotation_id"),
                       deferred_steps=pending_entry.get("deferred_steps") or [],
                       run_key=pending_entry.get("run_key"),
                       source=pending_entry.get("source") or resume_decision.get("decision"),
                       at=pending_entry.get("at"))
    do_ledger_steps = (status == "completed") or bool(resumed)
    # ① 이전 세대 보존: 기준선(행 수 + 최신 표본 300행) 대조 — 110k행 전체 스캔 없이 인덱스 조회(40차 P0-1)
    t_p1 = time.monotonic()
    if prev_cut is None or baseline is None:
        _step(c, rid, 1, "preserve_prev", "skipped", dict(reason="이전 세대 기록 없음(첫 세대)"))
        preserved = None
        _stage("preserve", "skipped", t_p1, 3.0)
    else:
        chk = _check_preserve(c, code, prev_cut, baseline)
        arc = c.execute("select count(*) from research_panel_archive where market=?", (code,)).fetchone()[0]
        intact = chk.get("ok")
        _step(c, rid, 1, "preserve_prev",
              "ok" if intact else ("error" if intact is not None else "skipped"),
              dict(prev_gen=prev_gen, prev_cutoff=int(prev_cut),
                   rows_before=chk["rows_before"], rows_after=chk["rows_after"],
                   sample_checked=chk["sample_checked"], sample_missing=chk["sample_missing"],
                   sample_changed=chk["sample_changed"], keys_hash=chk["keys"],
                   archive_rows=int(arc), unchanged=(None if intact is None else bool(intact)),
                   rule="컷오프 이하 기존 행은 변형·삭제되지 않는다(추가 적재는 허용). "
                        "행 수 + 최신 300행 표본 내용으로 확인(40차: 전체 스캔 제거)"))
        preserved = None if intact is None else bool(intact)
        _stage("preserve", "ok" if intact else "error", t_p1, 3.0,
               rows_before=chk["rows_before"], rows_after=chk["rows_after"],
               sample_checked=chk["sample_checked"], sample_missing=chk["sample_missing"],
               sample_changed=chk["sample_changed"])
    # ②③ 신규 세대 범위·버전
    new = _gen_row(c, code)
    new_gen = int(new["gen"]) if new else None
    if status == "completed" and new and new.get("run_key") not in (None, eng.get("run_key")):
        # 세대 표에 이 회차가 기록되지 않았다(예: INSERT 실패) → 조용히 넘기지 않고 단계에 남긴다.
        _step(c, rid, 2, "new_range", "error",
              dict(error="generation_not_registered", gen=new_gen, gen_run_key=new.get("run_key"),
                   engine_run_key=eng.get("run_key"), engine_gen_error=eng.get("gen_error")))
        new = None
    if status == "completed" and new:
        _step(c, rid, 2, "new_range", "ok", dict(
            gen=new_gen, generation_id=new.get("generation_id"), dev_start=new.get("dev_start"),
            dev_end=new.get("dev_end"), hold_start=new.get("hold_start"), hold_end=new.get("hold_end"),
            data_cutoff_ts=new.get("data_cutoff_ts"), watermark_ts=new.get("watermark_ts"),
            n_dev_rows=new.get("n_dev_rows"), n_dev_symbols=new.get("n_dev_symbols"),
            n_panel_rows=new.get("n_panel_rows")))
        _step(c, rid, 3, "versions_hashes", "ok", dict(
            generation_id=new.get("generation_id"), panel_version=new.get("panel_version"),
            engine_version=new.get("engine_version"), grid_version=new.get("grid_version"),
            grid_hash=new.get("grid_hash"), feature_version=new.get("feature_version"),
            feature_def=new.get("feature_def"), label_version=new.get("label_version"),
            label_def=new.get("label_def"), panel_content_hash=new.get("panel_content_hash"),
            universe_n=new.get("universe_n"), universe_hash=new.get("universe_hash"),
            data_sig=new.get("data_sig"), cost_json=new.get("cost_json"),
            gate_json=new.get("gate_json"), run_key=new.get("run_key")))
    else:
        for no, name in ((2, "new_range"), (3, "versions_hashes")):
            _step(c, rid, no, name, "skipped_no_new_data" if status == "no_new_data" else "skipped",
                  dict(engine_status=status, note=(eng.get("note") or "신규 데이터 미성숙 — 정상 대기")))
    # ④ 후보 평가 결과
    if status == "completed":
        _step(c, rid, 4, "evaluate_candidates", "ok", dict(
            tested=eng.get("tested"), passed=eng.get("passed"), rejected=eng.get("rejected"),
            n_dev_rows=eng.get("n_dev_rows"), n_dev_days=eng.get("n_dev_days"),
            base_rate=eng.get("base_rate"), p_threshold=eng.get("p_threshold"),
            baselines=eng.get("baselines"), grid_version=AR.GRID_VERSION,
            n_generated=len(AR.GRID), gate=AR.GATE, budget=dict(per_day=AR.BUDGET_PER_DAY,
                                                              cooldown_sec=AR.COOLDOWN_SEC,
                                                              unit="market")))
    elif pending_eval:
        # 재평가가 필요한데 예산이 모자랐다 — 4단계를 deferred 로 남겨 다음 회차가 이어한다.
        if 4 not in deferred:
            deferred.insert(0, 4)
        _step(c, rid, 4, "evaluate_candidates", "deferred", dict(
            reason="budget", run_key=eng.get("run_key"), engine_status=status,
            note=("DEV 서명은 새 입력인데 남은 예산이 MIN_EVAL_SEC 보다 작다. run_key 를 남겼으니 다음 회차가 "
                  "같은 run_key 로 272 격자를 이어 시험한다(이전 회차에서 시험한 후보는 candidate_trials 로 건너뜀)")))
    elif status != "no_new_data":
        prev4 = c.execute("select status from rotation_steps where rotation_id=? and step_no=4",
                          (rid,)).fetchone()
        if not (prev4 and prev4[0] == "error"):
            _step(c, rid, 4, "evaluate_candidates", "skipped", dict(engine_status=status))
    # ⑤ 통과·실패 저장 (40차: 남은 예산이 없으면 deferred 로 남기고 다음 회차가 이어간다)
    t_s5 = time.monotonic()
    if pending_eval:
        deferred.append(5)
        _step(c, rid, 5, "store_pass_fail", "deferred",
              dict(reason="eval_pending", run_key=eng.get("run_key"),
                   note="평가(4단계)가 아직 끝나지 않아 저장할 통과·실패가 없다 — 다음 회차가 평가 후 수행"))
        _stage("store_pass_fail", "deferred", t_s5, 1.0, reason="eval_pending")
    elif do_ledger_steps and step_eng.get("run_key") and _budget_ok(0.6):
        rk = step_eng["run_key"]
        regc = dict(c.execute("select status, count(*) from strategy_registry where market=?"
                              " group by status", (code,)).fetchall())
        reasons = dict(c.execute("select coalesce(reason,'passed'), count(*) from candidate_trials"
                                 " where run_key=? group by 1 order by 1", (rk,)).fetchall())
        fails = c.execute("select count(*) from failure_patterns where market=?", (code,)).fetchone()[0]
        _step(c, rid, 5, "store_pass_fail", "ok", dict(
            run_key=rk, registry=regc, trial_reasons=reasons, failure_pattern_rows=int(fails),
            resumed_from=(resumed or {}).get("from_rotation_id"),
            frozen=[f.get("rule_id") if isinstance(f, dict) else f
                    for f in (step_eng.get("frozen") or [])],
            note="통과=candidate(동결), 실패=rejected+reason. 통과 0건도 그대로 기록"))
        _stage("store_pass_fail", "ok", t_s5, 1.0, run_key=rk)
    elif do_ledger_steps and step_eng.get("run_key"):
        deferred.append(5)
        _step(c, rid, 5, "store_pass_fail", "deferred",
              dict(reason="budget", remaining_s=round(_remaining(), 2),
                   run_key=step_eng.get("run_key"), note="다음 회차가 체크포인트에서 이어서 수행"))
        _stage("store_pass_fail", "deferred", t_s5, 0.6, reason="budget")
    else:
        _step(c, rid, 5, "store_pass_fail", "skipped_no_new_data" if status == "no_new_data" else "skipped",
              dict(engine_status=status))
    # ⑥ Shadow 등록 (실제 후보가 있을 때만. 없으면 0건)
    shadow = None
    t_s6 = time.monotonic()
    if pending_eval or not _budget_ok(0.8):
        deferred.append(6)
        _step(c, rid, 6, "shadow_register", "deferred",
              dict(reason=("eval_pending" if pending_eval else "budget"),
                   remaining_s=round(_remaining(), 2)))
        _stage("shadow_register", "deferred", t_s6, 0.8,
               reason=("eval_pending" if pending_eval else "budget"))
    else:
        try:
            sc = SE.connect(db)
            try:
                shadow = SE.sync(sc, code)
                if shadow.get("registered"):
                    sc2 = SE.scan(sc, code)
                    shadow["scan"] = sc2
            finally:
                sc.close()
            _step(c, rid, 6, "shadow_register", "ok", shadow)
            _stage("shadow_register", "ok", t_s6, 2.0, registered=shadow.get("registered"))
        except Exception as e:
            _step(c, rid, 6, "shadow_register", "error", dict(error=f"{type(e).__name__}: {e}"))
            _stage("shadow_register", "error", t_s6, 2.0, error=f"{type(e).__name__}")
    # ⑦ 실패 원장 연결 (신규 실패 → 가설 큐)
    link = None
    t_s7 = time.monotonic()
    if pending_eval or not _budget_ok(0.6):
        deferred.append(7)
        _step(c, rid, 7, "failure_link", "deferred",
              dict(reason=("eval_pending" if pending_eval else "budget"),
                   remaining_s=round(_remaining(), 2)))
        _stage("failure_link", "deferred", t_s7, 0.6,
               reason=("eval_pending" if pending_eval else "budget"))
    else:
        try:
            import failure_hypothesis as FH
            link = FH.link_rotation(c, code, rid, step_eng.get("run_key"),
                                    generate_hyp=bool(do_hypothesis and status == "completed"))
            _step(c, rid, 7, "failure_link", "ok", link)
            _stage("failure_link", "ok", t_s7, 1.0)
        except Exception as e:
            _step(c, rid, 7, "failure_link", "error", dict(error=f"{type(e).__name__}: {e}"))
            _stage("failure_link", "error", t_s7, 1.0, error=f"{type(e).__name__}")
    sec = round(time.monotonic() - t0, 2)
    # ── P0-6: observed_at / available_at / evaluated_at 분리 + 늦은 도착 표본 계측 ──
    rec = None
    t_s8 = time.monotonic()
    if not _budget_ok(0.8):
        deferred.append(8)
        _stage("recollection", "deferred", t_s8, 0.8, reason="budget")
    else:
        try:
            rec = record_recollection(c, rid, code, eng, started_at=started_mono_iso, finished_at=now_s(),
                                      elapsed_s=time.monotonic() - t_connect, budget_s=budget)
            _stage("recollection", "ok", t_s8, 2.0)
        except Exception as e:
            rec = {"error": f"{type(e).__name__}: {e}"}
            _stage("recollection", "error", t_s8, 2.0, error=f"{type(e).__name__}")

    # ── 40차 P0-1: 회차 전체 진행 상태(checkpoint_status) — 엔진 원문 status·run_status 와 구분한다.
    errors = [s for s in stage_log if s["status"] == "error"]
    # 엔진이 끝까지 못 간 회차(ingest_partial·budget_stop)도 '진행 중 체크포인트'다 — ok 로 보이면 안 된다.
    unfinished = status not in ("completed", "no_new_data")
    checkpoint_status = ("partial_checkpoint" if (deferred or unfinished)
                         else ("error" if errors else "ok"))
    ckpt_engine = {k: (step_eng.get(k) if k in step_eng else eng.get(k)) for k in
                   ("run_key", "data_sig", "status", "tested", "passed", "rejected", "frozen",
                    "baselines", "n_dev_rows", "n_dev_days", "base_rate", "p_threshold",
                    "new_rows", "panel_total", "sec", "sec_ingest", "sec_eval")}
    # 94차 #20171 2항: 중단 사유를 한 필드로 분리한다 — `no_new_data`(정상 대기)와
    #   `budget_stop`(재평가 대기·예산 부족)을 로그·게시에서 바로 구분하기 위해서다.
    stop_reason = ("completed" if status == "completed" else
                   "no_new_data" if status == "no_new_data" else
                   "budget_stop_eval_pending" if pending_eval else
                   ("ingest_partial" if status == "ingest_partial" else status))
    checkpoint = dict(market=code, rotation_id=rid, at=now_s(), checkpoint_status=checkpoint_status,
                      status=status, run_status=run_status, deferred_steps=deferred,
                      stop_reason=stop_reason, eval_pending=pending_eval,
                      eval_gate=eng.get("eval_gate"),
                      run_key=(step_eng.get("run_key") or eng.get("run_key")),
                      input_snapshot_id=(eng.get("input_snapshot_id") or (pending_entry or {}).get("input_snapshot_id")),
                      data_cutoff=eng.get("matured_ts"), resume_decision=resume_decision,
                      run_origin=run_origin, origin_evidence=origin_evidence,
                      engine=ckpt_engine, resumed=resumed, sec=sec,
                      total_budget_s=round(total_budget, 2), remaining_s=round(_remaining(), 2),
                      stages=stage_log)
    # 41차 P0-B: 미완료 5~7단계는 pending 목록으로 보존한다. 이번에 끝낸 run_key 는 목록에서 지운다.
    cur_key = (step_eng.get("run_key") or eng.get("run_key"))
    prev_pending = pending_entry
    pending_entry = None
    if deferred and cur_key:
        pending_entry = dict(run_key=cur_key,
                             input_snapshot_id=checkpoint.get("input_snapshot_id"),
                             data_cutoff=eng.get("matured_ts"),
                             deferred_steps=list(deferred), engine=ckpt_engine,
                             rotation_id=rid, at=now_s(), at_epoch=time.time(),
                             attempts=1 + int(((prev_pending or {}) or {}).get("attempts") or 0),
                             source="checkpoint")
    resolve_keys = []
    supersede_keys = []
    if cur_key and not deferred:
        resolve_keys = [cur_key]
    if status == "completed" and cur_key:
        # 입력이 진행되어 새 평가가 완료되면, 다른 run_key 의 미완료 항목은 다시 재개할 수 없다(그 입력은 사라졌다).
        supersede_keys = [e.get("run_key") for e in (pend or [])
                          if e.get("run_key") and e.get("run_key") != cur_key]
    if eng.get("superseded_run_key"):
        # 41차 P1-B: 입력 변형으로 run_key 가 바뀌었으면 옛 run_key 의 미완료 항목은 영원히 재개할 수 없다.
        resolve_keys = list(dict.fromkeys(resolve_keys + [eng.get("superseded_run_key")]))
        resume_decision = dict(resume_decision or {})
        resume_decision["superseded"] = dict(old_run_key=eng.get("superseded_run_key"),
                                            new_run_key=cur_key,
                                            reason="전 행 지문 불일치 — 이전 평가/미완료 항목 폐기 후 재계산")
    ckpt_written = (save_checkpoint(state_dir, checkpoint, pending_entry=pending_entry,
                                    resolve_run_keys=resolve_keys,
                                    supersede_run_keys=supersede_keys) if state_dir else False)
    steps = [dict(zip(("step_no", "step_name", "status"), r))
             for r in c.execute("select step_no, step_name, status from rotation_steps"
                                " where rotation_id=? order by step_no", (rid,))]
    exec_retry(c, """update rotation_runs set status=?, finished_at=?, new_gen=?, prev_preserved=?,
                 run_key=?, data_sig=?, tested=?, passed=?, rejected=?, shadow_registered=?,
                 hypothesis_id=?, sec=?, note=?, steps_json=?
                 , observed_at=?, available_at=?, evaluated_at=?, run_status=?
                 , checkpoint_status=?, deferred_steps=?, stages_json=?, total_budget_s=?, resume_of=?
                 , input_snapshot_id=?, data_cutoff_ts=?, resume_decision=?
                 where rotation_id=?""",
              (status if status in ("completed", "no_new_data") else status,
               now_s(), new_gen, int(bool(preserved)) if preserved is not None else None,
               step_eng.get("run_key"), eng.get("data_sig"), step_eng.get("tested"),
               step_eng.get("passed"), step_eng.get("rejected"), (shadow or {}).get("registered"),
               (link or {}).get("hypothesis_id"), sec, eng.get("note"),
               json.dumps(steps, ensure_ascii=False),
               (rec or {}).get("observed_at"), (rec or {}).get("available_at"),
               (rec or {}).get("evaluated_at"), run_status,
               checkpoint_status, json.dumps(deferred), json.dumps(_sane(stage_log), ensure_ascii=False),
               round(total_budget, 2), (resumed or {}).get("from_rotation_id"),
               checkpoint.get("input_snapshot_id"), (eng.get("matured_ts") if eng.get("matured_ts") is not None else None),
               json.dumps(_sane(resume_decision), ensure_ascii=False), rid))
    out.update(status=status, run_status=run_status, new_gen=new_gen, prev_preserved=preserved,
               shadow=shadow, failure_link=link, steps=steps, sec=sec, recollection=rec,
               tested=step_eng.get("tested"), passed=step_eng.get("passed"),
               rejected=step_eng.get("rejected"),
               stop_reason=stop_reason, eval_pending=pending_eval,
               eval_gate=eng.get("eval_gate"),
               checkpoint_status=checkpoint_status, deferred_steps=deferred,
               stages=stage_log, resumed=resumed, checkpoint_written=ckpt_written,
               input_snapshot_id=checkpoint.get("input_snapshot_id"),
               data_cutoff=eng.get("matured_ts"), resume_decision=resume_decision,
               input_integrity=eng.get("input_integrity"),
               budget=dict(total_s=round(total_budget, 2), engine_s=round(eng_budget, 2),
                           used_s=round(time.monotonic() - t0, 2),
                           remaining_s=round(_remaining(), 2)))
    c.close()
    try:
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)
        lock_fh.close()
    except Exception:
        pass
    return out


def _bar_ts_to_iso(v):
    """분 epoch(초) → KST ISO 문자열. 실패하면 원문 문자열."""
    if v is None:
        return None
    try:
        kst = _dt.timezone(_dt.timedelta(hours=9))
        return _dt.datetime.fromtimestamp(int(v), _dt.timezone.utc).astimezone(kst).strftime(
            "%Y-%m-%dT%H:%M:%S+09:00")
    except Exception:
        return str(v)


def record_recollection(c, rid, code, eng, *, started_at=None, finished_at=None,
                        elapsed_s=None, budget_s=None):
    """P0-6: 재수집 시각 3분리 + 늦은 도착(late arrival) 표본 계측 + 소급 채점 금지 기록.

    · observed_at  = 회차 시작(우리가 처음 본 시각)
    · available_at = 라벨이 확정된 마지막 봉(`eng['matured_ts']`) — 데이터 자신이 시장에서 확정된 시각
    · evaluated_at = 회차 종료(평가를 마친 시각)
    · 적재 커서(`ingest`)는 **앞으로만** 간다. 과거 구간에 뒤늦게 들어온 봉은 표본으로 세기만 하고
      평가 패널에는 들어가지 않는다(소급 채점 금지).
    """
    cp = c.execute("SELECT last_bar_ts FROM ingest_checkpoint WHERE market=? AND rule_id='panel'",
                   (code,)).fetchone()
    new_cut = cp[0] if cp else eng.get("matured_ts")
    prev_cut = None
    try:
        row = c.execute("SELECT new_cutoff FROM recollection_ledger WHERE market=?"
                        " ORDER BY at DESC LIMIT 1", (code,)).fetchone()
        prev_cut = row[0] if row else None
    except sqlite3.Error:
        prev_cut = None
    if prev_cut is None:
        prev_cut = eng.get("prev_matured")
    late = {"sample_symbols": 0, "late_rows": 0, "late_rate": None, "seconds": None}
    try:
        if elapsed_s is not None and budget_s and elapsed_s > 0.72 * float(budget_s):
            late = {"sample_symbols": 0, "late_rows": 0, "late_rate": None,
                    "skipped": "budget", "elapsed_s": elapsed_s, "budget_s": budget_s}
        else:
            late = _late_arrivals(c, code, prev_cut, new_cut)
    except Exception as exc:
        late["error"] = "%s: %s" % (type(exc).__name__, str(exc)[:120])
    rec = dict(
        rotation_id=rid, market=code, observed_at=started_at, finished_at=finished_at,
        observed_iso=started_at, available_at=_bar_ts_to_iso(eng.get("matured_ts")),
        evaluated_at=finished_at, prev_cutoff=_bar_ts_to_iso(prev_cut),
        new_cutoff=_bar_ts_to_iso(new_cut), new_rows=eng.get("new_rows"),
        late_sample_symbols=late.get("sample_symbols"), late_rows=late.get("late_rows"),
        late_rate=late.get("late_rate"), late_seconds=late.get("seconds"),
        retroactive_grading=0,
        note=("적재 커서 이후만 평가에 들어간다. 늦게 도착한 과거 봉은 표본 집계만 하고 채점하지 않는다."),
        at=now_s())
    try:
        c.execute("""insert or replace into recollection_ledger
                     (rotation_id,market,observed_at,available_at,evaluated_at,prev_cutoff,new_cutoff,
                      new_rows,late_sample_symbols,late_rows,late_rate,retroactive_grading,note,at)
                     values(?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                  (rid, code, rec["observed_iso"], rec["available_at"], rec["evaluated_at"],
                   rec["prev_cutoff"], rec["new_cutoff"], rec["new_rows"],
                   rec["late_sample_symbols"], rec["late_rows"], rec["late_rate"], 0,
                   rec["note"], rec["at"]))
        c.commit()
    except sqlite3.Error as exc:
        rec["insert_error"] = str(exc)[:160]
    return rec


def _late_arrivals(led_conn, code, prev_cut, new_cut, sample=4, deadline_s: float = 3.0):
    """늦게 도착한 과거 봉의 규모 — **정직한 측정 한계**를 같이 남긴다.

    원본(운영 1분봉)과 연구 패널의 행수 차이는 늦은 도착의 증거가 **아니다**: 패널은 가격·거래대금·
    세션 필터로 일부 봉만 담기 때문에 구조적으로 작다(실측: DEV 302마켓 중 24종목만 통과).
    그래서 ① 패널 커버리지(표본)를 실측해 맥락으로 싣고, ② 늦은 도착 건수는 `null`(미측정)로 두되
    ③ 공식 API 백필로 **나중에 복원된 누락 봉**의 실측 원장(`upbit_gap_class_*.json`)을 근거로 붙인다.
    적재 커서가 앞으로만 가므로 이 봉들은 채점에 쓰이지 않는다(retroactive_grading=0, 구조적).
    """
    if prev_cut is None:
        return {"sample_symbols": 0, "late_rows": None, "late_rate": None,
                "late_rows_measurable": False, "note": "이전 컷오프 기록 없음(첫 회차)"}
    t0 = time.monotonic()
    try:
        import auto_researcher as AR
        db = AR.op_conn(code)
    except Exception:
        db = None
    lo = int(prev_cut) - 6 * 3600
    hi = int(prev_cut)
    out = {"sample_symbols": 0, "source_rows": 0, "panel_rows": 0, "panel_coverage": None,
           "late_rows": None, "late_rate": None, "late_rows_measurable": False,
           "window": [_bar_ts_to_iso(lo), _bar_ts_to_iso(hi)],
           "seconds": None, "extrapolated": False,
           "note": ("원본-패널 행수 차이는 패널의 가격·거래대금·세션 필터 때문에 늦은 도착의 증거가 될 수 없다"
                    " → 늦은 도착 건수는 null(미측정). 적재 커서가 앞으로만 가므로 채점에는 들어가지 않는다.")}
    if db is None:
        out["note"] = "운영 DB 연결 불가 — 표본 계측 생략"
        return out
    try:
        ts_text = bool(AR.MARKETS[code].get("ts_text"))
    except Exception:
        ts_text = False
    lo_q = AR.fmt_ts(code, lo) if ts_text else lo
    hi_q = AR.fmt_ts(code, hi) if ts_text else hi
    try:
        syms = [r[0] for r in led_conn.execute(
            "SELECT symbol, COUNT(*) c FROM research_panel WHERE market=? AND bar_ts>=? AND bar_ts<?"
            " GROUP BY symbol HAVING c>0 ORDER BY symbol", (code, lo, hi))]
    except Exception:
        syms = []
    if syms:
        step = max(1, len(syms) // sample)
        picked = syms[::step][:sample]
        src = panel = 0
        used = 0
        for s in picked:
            if time.monotonic() - t0 > deadline_s:
                break
            try:
                a = db.execute("SELECT COUNT(*) FROM candles_1m WHERE market=? AND ts_utc>=?"
                               " AND ts_utc<?", (s, lo_q, hi_q)).fetchone()[0]
                b = led_conn.execute("SELECT COUNT(*) FROM research_panel WHERE market=? AND symbol=?"
                                     " AND bar_ts>=? AND bar_ts<?", (code, s, lo, hi)).fetchone()[0]
            except Exception:
                continue
            src += int(a or 0)
            panel += int(b or 0)
            used += 1
        out.update(sample_symbols=used, source_rows=src, panel_rows=panel,
                   panel_coverage=(round(panel / src, 6) if src else None), symbols_pool=len(syms))
    # ③ 실측 원장: 과거 구간에서 뒤늦게(공식 API 백필로) 복원된 누락 봉
    try:
        gap = Path("<WORKSPACE>/research/upbit_gap_class_20261120.json")
        d = json.loads(gap.read_text(encoding="utf-8"))
        t = d.get("totals") or {}
        out["backfill_gap_class"] = dict(
            file=gap.name, window=d.get("window"), minutes_in_window=d.get("minutes_in_window"),
            missing_fetch=t.get("missing_fetch"), missing_fetch_symbols=(d.get("symbol_counts") or {}).get("missing_fetch"),
            no_trade=t.get("no_trade"), unresolved=t.get("unresolved"),
            restored_by="공식 분봉 API 백필(upbit_backfill) — 수집 누락분을 나중에 채운 봉",
            note="패널 적재 커서는 앞으로만 가므로 이 봉들은 채점에 쓰이지 않는다(소급 채점 금지).")
    except Exception:
        out["backfill_gap_class"] = None
    out["seconds"] = round(time.monotonic() - t0, 2)
    return out


def busy_metrics(db, market=None, days=7):
    """30차 P0-C: 잠금 계측 요약 — busy_skip 과 no_new_data 를 통계적으로 분리한다.

    반환: 상태별 회차 수, 잠금 이벤트 종류별 수·평균/최대 대기·재시도, 마지막 WAL/checkpoint 상태,
    busy_skip 뒤 다음 회차가 데이터를 이어 적재했는지(체크포인트 전진) 확인할 재료.
    """
    out = {"db": Path(db).name, "window_days": days, "ok": True}
    try:
        c = sqlite3.connect("file:%s?mode=ro" % db, uri=True, timeout=10)
    except sqlite3.Error as exc:
        return {"ok": False, "error": "%s: %s" % (type(exc).__name__, str(exc)[:120])}
    try:
        where = "where started_at >= datetime('now','-%d days')" % int(days)
        args = []
        if market:
            where += " and market=?"
            args.append(market)
        try:
            out["runs_by_status"] = dict(c.execute(
                "select status, count(*) from rotation_runs %s group by status" % where,
                args).fetchall())
        except sqlite3.Error as exc:
            out["runs_by_status"] = {"error": str(exc)[:120]}
        # P0-6: 정규화된 상태(completed·no_new_data·partial·error)와 busy_skip(저널 전용)을 따로 센다.
        try:
            cols = {r[1] for r in c.execute("PRAGMA table_info(rotation_runs)")}
            if "run_status" in cols:
                cls = dict(c.execute(
                    "select coalesce(run_status,status), count(*) from rotation_runs %s"
                    " group by 1" % where, args).fetchall())
            else:
                cls = dict(out.get("runs_by_status") or {})
            bs = c.execute("select count(*) from rotation_busy where kind='busy_skip'").fetchone()[0]
            cls["busy_skip"] = int(bs or 0)
            out["status_classes"] = {k: int(cls.get(k) or 0) for k in RUN_STATUS}
            out["status_classes"]["waiting_for_days"] = int(cls.get("waiting_for_days") or 0)
            out["status_classes"]["interrupted"] = int(cls.get("interrupted") or 0)
            out["status_classes_note"] = (
                "busy_skip 은 회차 행을 만들지 않는다(원장 잠금 대신 건너뜀) — 저널(rotation_busy)에서 센다."
                " partial = budget_stop/ingest_partial/waiting_for_days 를 묶은 운영 분류.")
        except sqlite3.Error:
            out["status_classes"] = None
        try:
            rows = c.execute(
                "select kind, count(*), avg(wait_ms_total), max(wait_ms_max), max(retries) "
                "from rotation_busy group by kind").fetchall()
            out["busy_by_kind"] = {r[0]: dict(count=r[1], wait_ms_avg=round(r[2] or 0, 1),
                                              wait_ms_max=r[3], retries_max=r[4]) for r in rows}
        except sqlite3.Error:
            out["busy_by_kind"] = {}
        try:
            last = c.execute("select at,phase,kind,attempts,wait_ms_total,wal_json,"
                             "checkpoint_json,error_text,holder_json from rotation_busy "
                             "order by id desc limit 1").fetchone()
            if last:
                out["last_busy_event"] = dict(zip(("at", "phase", "kind", "attempts",
                                                   "wait_ms_total", "wal", "checkpoint",
                                                   "error_text", "holder"), last))
        except sqlite3.Error:
            out["last_busy_event"] = None
        try:
            row = c.execute("select count(*), coalesce(sum(busy_wait_ms_total),0),"
                            " coalesce(max(busy_wait_ms_max),0), coalesce(sum(busy_retries),0)"
                            " from rotation_errors where sqlite_errorcode in (5,6)").fetchone()
            out["busy_errors"] = {"count": row[0], "wait_ms_total": row[1],
                                  "wait_ms_max": row[2], "retries_total": row[3]}
        except sqlite3.Error:
            out["busy_errors"] = {}
        # busy_skip 뒤 다음 회차 적재 — 회차 표에는 안 남으므로(busy_skip 은 run row 없음)
        #   rotation_busy 의 busy_skip 시각 이후 첫 완료 회차를 짝지어 new_rows 를 본다.
        try:
            skips = [r[0] for r in c.execute(
                "select at from rotation_busy where kind='busy_skip' order by id desc limit 10")]
            follow = []
            for at in reversed(skips):
                r = c.execute("select rotation_id,status,started_at,run_key from rotation_runs"
                              " where started_at >= ? order by started_at limit 1", (at,)).fetchone()
                if not r:
                    follow.append({"busy_skip_at": at, "next_status": None})
                    continue
                nrows = None
                if r[3]:
                    try:
                        nrows = c.execute("select n_new_rows from research_runs where run_key=?",
                                          (r[3],)).fetchone()
                        nrows = int(nrows[0]) if nrows else None
                    except sqlite3.Error:
                        nrows = None
                follow.append({"busy_skip_at": at, "next_status": r[1], "next_started_at": r[2],
                               "next_run_key": r[3], "next_new_rows": nrows})
            out["busy_skip_followups"] = follow[-10:]
        except sqlite3.Error:
            out["busy_skip_followups"] = []
    finally:
        c.close()
    return out


# ── 41차 P0-B: 회차 마감 감시자 ────────────────────────────────────────────────
#   셸 `timeout 26` 에 SIGKILL 되면 예외·체크포인트·JSON 이 모두 사라진다(2026-11-21 05:21 실측:
#   `timeout no-json 40s`). 예산+1.2초에 **감시 스레드**가 JSON 한 줄을 남기고 종료해
#   `no-json` 이 다시는 원인을 삼키지 않게 한다(스레드는 sqlite 가 GIL 을 놓는 동안에도 돈다).
class _DeadlineGuard:
    def __init__(self, seconds, ctx):
        self.deadline = time.monotonic() + max(0.5, float(seconds))
        self.ctx = dict(ctx)
        self.fired = False
        self._stop = threading.Event()
        self._t = threading.Thread(target=self._run, name="rotation-deadline-guard", daemon=True)

    def start(self):
        self._t.start()
        return self

    def stop(self):
        self._stop.set()

    def _run(self):
        while not self._stop.wait(0.05):
            if time.monotonic() >= self.deadline:
                self.fired = True
                _emergency_finish(self.ctx)
                return


def _emergency_finish(ctx):
    """하드 마감 도달 — 원장·체크포인트에 '예산으로 중단됨'을 남기고 JSON 을 출력한 뒤 종료.

    94차 #20171 2항 보완: 예전에는 이 경로가 체크포인트의 `run_key`·`input_snapshot_id`·`engine` 을
    **None/빈 값으로 덮어써** 다음 회차가 무엇을 이어할지 몰랐다(12:08 실측: def=[5,6,7,8], run_key=null).

    A183(2026-12-07) 보완 — 12-07 06:38 실측 결함 세 가지:
      ① 회차 원장의 `run_key`·`tested`·`stages_json` 이 마지막 UPDATE 에서만 쓰여 감시자 시점에는 NULL/`[]`
         ⇒ 무엇이 시간을 썼는지·무엇을 이어할지 **사후에도 알 수 없었다**(invisible round).
         → 이제 rotate 가 단계·엔진 결과를 즉시 커밋하므로 감시자는 그 값을 그대로 읽는다.
      ② `deferred_steps` 를 **[5,6,7,8] 로 고정**해, 엔진이 `no_new_data`(정상 대기)로 끝난 회차도
         "할 일이 남았다"고 잘못 적었다(다음 회차가 쓸데없는 재개를 시도).
         → 이제 실제 `rotation_steps` 를 읽어 **끝나지 않은 단계만** 적는다(없으면 `[]`).
      ③ 재평가 대기가 원장(`research_meta.ar_eval_phase`)에 있는지는 보지 않고 추정만 했다.
         → 이제 원자 체크포인트를 직접 읽어 `eval_pending`·`stop_reason` 을 분리한다.
    """
    out = dict(market=ctx.get("market"), status="budget_stop", run_status="partial",
               engine_status="budget_stop", checkpoint_status="partial_checkpoint",
               deferred_steps=[], rotation_id=None, stop_reason="timeout_guard",
               run_origin=ctx.get("run_origin"), origin_evidence=ctx.get("origin_evidence"),
               error="timeout_guard", guarded=True,
               note=("하드 마감(예산+%.1fs) 도달 — 셸 timeout 으로 SIGKILL 되기 전에 JSON 을 남겼다. "
                     "미수행 단계는 다음 회차가 체크포인트/원장에서 이어한다."
                     % float(ctx.get("guard_s") or 0.0)))
    carry = {}
    steps = {}
    phase = None
    try:
        c = sqlite3.connect(str(ctx.get("db")), timeout=0.5)
        try:
            c.execute("pragma busy_timeout=500")
            row = c.execute("select rotation_id, run_key, data_sig, tested, passed, input_snapshot_id,"
                            " deferred_steps, stages_json from rotation_runs where status='running'"
                            " and owner_pid=? order by started_at desc limit 1", (os.getpid(),)).fetchone()
            if row:
                out["rotation_id"] = row[0]
                carry = dict(run_key=row[1], data_sig=row[2], tested=row[3], passed=row[4],
                             input_snapshot_id=row[5])
                try:
                    stg = json.loads(row[7]) if row[7] else []
                except Exception:
                    stg = []
                # 이번 회차에 실제로 무엇을 했는지(단계 요약)를 남긴다 — run_key 가 비어 있어도 흔적은 보존.
                carry["stages"] = stg if isinstance(stg, list) else []
                try:
                    steps = dict(c.execute("select step_no,status from rotation_steps"
                                           " where rotation_id=?", (row[0],)).fetchall())
                except sqlite3.Error:
                    steps = {}
            # A183: 재평가 대기 상태는 원장의 원자 체크포인트가 진실이다.
            try:
                v = c.execute("select value from research_meta where market=? and key=?",
                              (ctx.get("market"), "ar_eval_phase")).fetchone()
                phase = json.loads(v[0]) if (v and v[0]) else None
            except Exception:
                phase = None
            if not row and phase:
                carry = dict(run_key=phase.get("data_sig"), data_sig=phase.get("data_sig"),
                             tested=phase.get("tested"), passed=phase.get("passed"),
                             input_snapshot_id=phase.get("input_snapshot_id"), stages=[])
        finally:
            c.close()
    except Exception as exc:
        out["ledger_error"] = "%s: %s" % (type(exc).__name__, str(exc)[:120])
    done_states = ("ok", "skipped", "skipped_no_new_data")
    eval_pending = bool(phase and phase.get("data_sig") and
                        phase.get("data_sig") in (carry.get("run_key"), None))
    deferred = [n for n in (4, 5, 6, 7, 8) if steps.get(n) not in done_states]
    if eval_pending and 4 not in deferred:
        deferred.insert(0, 4)
    if not steps and not phase and not carry.get("tested"):
        # 단계 기록조차 없고 평가 대기도 없다 → 연결·보존 단계에서 끊겼다. 다음 회차의 정상 경로가 처리한다.
        deferred = []
    out["deferred_steps"] = deferred
    out["eval_pending"] = eval_pending
    out["stop_reason"] = ("timeout_guard_eval_pending" if eval_pending else "timeout_guard")
    if carry.get("run_key"):
        out["run_key"] = carry["run_key"]
        out["data_sig"] = carry.get("data_sig")
        out["input_snapshot_id"] = carry.get("input_snapshot_id")
    try:
        c2 = sqlite3.connect(str(ctx.get("db")), timeout=0.5)
        try:
            c2.execute("pragma busy_timeout=500")
            if out.get("rotation_id"):
                c2.execute("update rotation_runs set status='budget_stop', finished_at=?, run_status='partial',"
                           " checkpoint_status='partial_checkpoint', deferred_steps=?, note=?, guarded=1"
                           " where rotation_id=?",
                           (now_s(), json.dumps(deferred), out["note"], out["rotation_id"]))
                c2.commit()
        finally:
            c2.close()
    except Exception:
        pass
    try:
        if ctx.get("state_dir"):
            prev = load_checkpoint(ctx["state_dir"], ctx.get("market")) or {}
            prev_engine = prev.get("engine") if isinstance(prev.get("engine"), dict) else {}
            eng_keep = dict(prev_engine)
            for k_ in ("run_key", "data_sig", "tested", "passed"):
                if carry.get(k_) not in (None, [], {}):
                    eng_keep[k_] = carry[k_]
            # 진행 중 행에서 못 얻었으면(감시자가 서명 계산 전에 끊긴 경우) 직전 체크포인트의
            #   run_key 를 그대로 둔다 — 예전에는 None 으로 덮어 재개 실마리가 사라졌다.
            rk = carry.get("run_key") or prev.get("run_key") or prev_engine.get("run_key")
            rk_src = ("running_row" if carry.get("run_key") else
                      ("prev_checkpoint" if rk else None))
            if rk:
                out["run_key"] = rk
                out["run_key_source"] = rk_src
            snap = carry.get("input_snapshot_id") or prev.get("input_snapshot_id")
            stage_out = list(carry.get("stages") or [])
            stage_out.append(dict(name="timeout_guard", status="deferred",
                                  budget_s=ctx.get("guard_s"), elapsed_s=ctx.get("guard_s"),
                                  deferred_steps=deferred, eval_pending=eval_pending))
            save_checkpoint(ctx["state_dir"], dict(
                market=ctx.get("market"), rotation_id=out.get("rotation_id"), at=now_s(),
                checkpoint_status="partial_checkpoint", status="budget_stop", run_status="partial",
                deferred_steps=deferred,
                stop_reason=out["stop_reason"], eval_pending=eval_pending,
                run_key=rk, run_key_source=rk_src, input_snapshot_id=snap,
                data_cutoff=prev.get("data_cutoff"),
                resume_decision=dict(decision="timeout_guard",
                                     note="체크포인트의 run_key·엔진 요약은 보존된다(덮어쓰지 않음)"),
                run_origin=ctx.get("run_origin"), origin_evidence=ctx.get("origin_evidence"),
                engine=eng_keep, sec=ctx.get("guard_s"), total_budget_s=ctx.get("budget_s"),
                stages=stage_out))
    except Exception:
        pass
    try:
        sys.stdout.write(json.dumps(out, ensure_ascii=False, default=str) + "\n")
        sys.stdout.flush()
        sys.stderr.write("[deadline_guard] budget exceeded — JSON emitted, exit 2\n")
        sys.stderr.flush()
    except Exception:
        pass
    os._exit(2)


def status(db, market="UP", limit=5):
    c = connect(db)
    try:
        cols = [d[1] for d in c.execute("pragma table_info(rotation_runs)")]
        runs = [dict(zip(cols, r)) for r in c.execute(
            "select * from rotation_runs where market=? order by started_at desc limit ?",
            (market, limit))]
        for r in runs:
            r.pop("steps_json", None)
        gens = c.execute("select count(*) from research_generations where market=?", (market,)).fetchone()[0]
        steps = {}
        for rid, in c.execute("select rotation_id from rotation_runs where market=?"
                              " order by started_at desc limit 1", (market,)):
            steps = {r[0]: r[1] for r in c.execute(
                "select step_name, status from rotation_steps where rotation_id=?", (rid,))}
    finally:
        c.close()
    return dict(engine=ENGINE_VERSION, generations=int(gens), runs=runs, last_steps=steps)


def main(argv=None):
    ap = argparse.ArgumentParser(description="자동 세대교체 스케줄 연결")
    ap.add_argument("--db", default=None, help="지식 원장(state/knowledge.db)")
    ap.add_argument("--market", default="UP")
    ap.add_argument("--budget", type=float, default=30.0)
    ap.add_argument("--total-budget", type=float, default=None,
                    help="회차 전체(엔진+7단계+기록) 시간 상한 — 기본 %s초" % TOTAL_BUDGET_SEC)
    ap.add_argument("--state-dir", default=None,
                    help="체크포인트 위치(rotation_checkpoint.json). 기본=원장 폴더")
    ap.add_argument("--source-db", default=None, help="[격리 전용] 운영 1분봉 스냅숏 경로")
    ap.add_argument("--force-cycle", action="store_true", help="국면 강제 재분할(검증용)")
    ap.add_argument("--hypothesis", action="store_true",
                    help="⑦단계에서 실패 원장 기반 가설 **생성**까지 수행(수십 초, 예약 회차에는 쓰지 않음)")
    ap.add_argument("--quiet", action="store_true")
    ap.add_argument("--status", action="store_true")
    ap.add_argument("--busy-metrics", action="store_true",
                    help="잠금 계측 요약(busy_skip vs no_new_data, 대기·재시도·WAL/checkpoint)")
    ap.add_argument("--days", type=int, default=7)
    ap.add_argument("--run-origin", default=None, choices=list(RUN_ORIGINS),
                    help="회차 출처: scheduled(정규 예약) | test(수동 check 검증) | manual(AI 턴) | unknown")
    ap.add_argument("--origin-evidence", default=None,
                    help="출처 판별 근거(예: env·force_file·slot±180s·off_slot)")
    a = ap.parse_args(argv)
    db = a.db or str(RESEARCH / "knowledge.db")
    if a.busy_metrics:
        print(json.dumps(busy_metrics(db, AR.ALIAS.get(a.market.lower(), a.market), a.days),
                         ensure_ascii=False, indent=1, default=str))
        return 0
    if a.status:
        print(json.dumps(status(db, AR.ALIAS.get(a.market.lower(), a.market)), ensure_ascii=False,
                         default=str))
        return 0
    if a.source_db:
        code = AR.ALIAS.get(a.market.lower(), a.market)
        AR.MARKETS[code]["db"] = Path(a.source_db)
    state_dir = a.state_dir or (str(Path(db).parent)
                                if Path(db).name == "knowledge.db" else str(Path(db).parent))
    budget_s = float(a.total_budget if a.total_budget else TOTAL_BUDGET_SEC)
    # 41차 P0-B: 예산+1.2초에 JSON 을 보장하는 마감 감시자(셸 timeout 26초보다 먼저).
    guard = _DeadlineGuard(budget_s + 1.2, dict(market=AR.ALIAS.get(a.market.lower(), a.market),
                                                db=db, state_dir=state_dir,
                                                run_origin=(a.run_origin or os.environ.get("ROT_RUN_ORIGIN")
                                                            or "manual"),
                                                origin_evidence=(a.origin_evidence or "cli"),
                                                guard_s=round(budget_s + 1.2, 2), budget_s=budget_s))
    try:
        guard.start()
        out = rotate(db, a.market, a.budget, force_cycle=a.force_cycle, quiet=a.quiet,
                     do_hypothesis=a.hypothesis, total_budget=a.total_budget, state_dir=state_dir,
                     run_origin=a.run_origin, origin_evidence=(a.origin_evidence or "cli"))
    except Exception as exc:
        # 40차 P0-1: 예외로 죽어도 **JSON 한 줄은 반드시 출력**한다(no-json 이 원인을 숨기지 않도록).
        out = dict(market=a.market, status="error", engine_status="error",
                   checkpoint_status="error",
                   error="%s: %s" % (type(exc).__name__, str(exc)[:300]),
                   note="rotate 예외 — 원인을 원장·stdout 에 그대로 남긴다")
    finally:
        guard.stop()
    print(json.dumps(out, ensure_ascii=False, default=str))
    return 0 if out["status"] in ("completed", "no_new_data") else 2

if __name__ == "__main__":
    sys.exit(main())
