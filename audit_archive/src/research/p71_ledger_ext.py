#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p71_ledger_ext.py — 제71차 트랙B 결함수정용 **원장 확장**(신규 테이블·식별규약·이력 중복 방지).

경계
  · 기존 원장 스키마(`p70_track_b_common.py` DDL)는 **건드리지 않는다**. p70 원장은
    `predictions`/`outcomes` 불변 트리거를 걸어 두었으므로, 제71차의 새 필드(TP/SL 경로·재시도 카운터)는
    **별도 테이블**로만 쓴다. 기존 299행을 UPDATE/DELETE 하지 않는다(불변 원장 보존).
  · 쓰기 경로는 `research/.p70_track_b/` 원장뿐이다(운영 수집기·예약·실거래·동결전략 무관).

3개 테이블
  outcomes_tsl   : 확정 결과 1행당 TP/SL 경로 재계산 결과(P0-A·P1-C) + 기존값 대조(legacy_) + 변경여부.
  pred_touch     : pred_id 별 처리(재시도) 횟수 — 상태 이력 중복 없이 재시도만 계수(P1-A).
  status_change  : 상태 변경 전이만 기록(재시도로 같은 상태를 다시 쓰지 않는다).

pred_id 통일 규약(3항)
  canonical_pred_id = "p70-" + sha256("market|symbol|decision_bar_ts|model_version")[:24]
  트랙A(`p70_track_a_common.make_pred_id`)와 트랙B(live_fast)가 **같은 함수**를 쓴다.
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
import time
from pathlib import Path

# predictions 컬럼 순서(p70_track_b_common.DDL) — 튜플 행을 이름으로 읽기 위한 표.
PRED_COLS = [
    "pred_id", "record_type", "source", "src_pred_id", "market", "symbol", "decision_ts",
    "round_ts", "bar_close_ts", "actual_created_utc", "lag_s", "minutes_present",
    "minutes_no_trade", "minutes_not_collected", "last1m_received_at", "receipt_proven",
    "feature_version", "feature_sha256", "n_features", "model_version", "model_sha256",
    "model_trained_at", "model_label_cutoff_ts", "session", "tick_id", "load_condition",
    "price_last", "rank_in_market", "n_market_rows", "burst_size",
    "p5_2h", "p10_2h", "p20_2h", "mfe_2h", "mae_2h", "t5_2h", "ptp_2h", "psl_2h", "pne_2h", "expnet_2h",
    "p5_6h", "p10_6h", "p20_6h", "mfe_6h", "mae_6h", "t5_6h", "ptp_6h", "psl_6h", "pne_6h", "expnet_6h",
    "p5_24h", "p10_24h", "p20_24h", "mfe_24h", "mae_24h", "t5_24h", "ptp_24h", "psl_24h", "pne_24h", "expnet_24h",
    "p5_72h", "p10_72h", "p20_72h", "mfe_72h", "mae_72h", "t5_72h", "ptp_72h", "psl_72h", "pne_72h", "expnet_72h",
    "feat_json", "prov", "source_ref",
]
IX = {c: i for i, c in enumerate(PRED_COLS)}

DDL_EXT = """
CREATE TABLE IF NOT EXISTS outcomes_tsl(
  pred_id TEXT NOT NULL, horizon TEXT NOT NULL, market TEXT, symbol TEXT,
  fill_ts INTEGER, fill_price REAL, window_end_ts INTEGER,
  tp_pct REAL, sl_pct REAL, tp_thr REAL, sl_thr REAL,
  tp_bar_ts INTEGER, sl_bar_ts INTEGER, tp_ts INTEGER, sl_ts INTEGER,
  tp_min REAL, sl_min REAL,
  touch_class TEXT,              -- TP_FIRST / SL_FIRST / AMBIGUOUS_BOTH / NEITHER / UNKNOWN_PATH
  ambiguous INTEGER,             -- 1 = 같은 5분봉에서 TP·SL 동시 발생
  first_touch_ts INTEGER, first_touch_min REAL,
  conservative_first TEXT,       -- 보수적(SL 우선) 청산 규칙상 첫 이벤트
  optimistic_first TEXT,         -- 낙관적(TP 우선) 청산 규칙상 첫 이벤트
  hit5 INTEGER, hit10 INTEGER, hit20 INTEGER,   -- 1/0/NULL(NULL=경로 미관측)
  mfe REAL, mae REAL,
  path_status TEXT,              -- COMPLETE_PATH / UNKNOWN_PATH
  n_path_bins INTEGER, n_observed_bins INTEGER, n_no_trade_bins INTEGER, n_gap_bins INTEGER,
  gap_bins TEXT, gap_min REAL,
  return_status TEXT,            -- CONFIRMED_END / CENSORED_GAP / NO_PATH
  end_bar_ts INTEGER, end_price REAL, r_close REAL, net_pct_close REAL,
  tsl_exit_rule TEXT, tsl_exit_ts INTEGER, tsl_exit_price REAL,
  net_pct_tsl_cons REAL, net_pct_tsl_opt REAL,
  legacy_tp_first INTEGER, legacy_sl_first INTEGER, legacy_hit5 INTEGER, legacy_note TEXT,
  changed_touch INTEGER,         -- 1 = 기존(tp_first/sl_first) 분류와 달라짐
  changed_hit INTEGER,           -- 1 = hit5 값이 달라짐(0↔NULL 포함은 changed_censor)
  changed_censor INTEGER,        -- 1 = 0(미도달) → NULL(미관측)으로 바뀐 건
  recomputed_at INTEGER, note TEXT,
  PRIMARY KEY(pred_id, horizon));

CREATE TABLE IF NOT EXISTS pred_touch(
  pred_id TEXT PRIMARY KEY,
  canonical_pred_id TEXT,
  touch_count INTEGER NOT NULL DEFAULT 0,     -- 처리(재시도 포함) 횟수
  retry_count INTEGER NOT NULL DEFAULT 0,     -- 최초 삽입 이후 재처리 횟수
  first_touch_at INTEGER, last_touch_at INTEGER, last_tick_id TEXT,
  n_status_rows INTEGER NOT NULL DEFAULT 0, n_history_rows INTEGER NOT NULL DEFAULT 0,
  last_status TEXT, last_reason TEXT, note TEXT);

CREATE TABLE IF NOT EXISTS status_change(
  pred_id TEXT NOT NULL, horizon TEXT NOT NULL, from_status TEXT, to_status TEXT,
  from_reason TEXT, to_reason TEXT, at INTEGER, run_id TEXT, source TEXT,
  PRIMARY KEY(pred_id, horizon, at, to_status));
CREATE TABLE IF NOT EXISTS pred_status_seed(
  pred_id TEXT NOT NULL, horizon TEXT NOT NULL, seeded_at INTEGER, tick_id TEXT,
  PRIMARY KEY(pred_id, horizon));
CREATE INDEX IF NOT EXISTS ix71_tsl_mk ON outcomes_tsl(market, horizon, touch_class);
CREATE INDEX IF NOT EXISTS ix71_touch_canon ON pred_touch(canonical_pred_id);
"""


# ─────────────────────────────────────────────────────────────── pred_id 통일 규약
def canonical_pred_id(market: str, symbol: str, decision_bar_ts: int, model_version: str) -> str:
    """(market, symbol, 판단봉, 모델버전)만으로 결정되는 단일 예측 ID. 생성시각·특성해시는 넣지 않는다.

    트랙A 규약(sha256("market|symbol|bar|model")[:24])을 그대로 표준으로 삼는다.
    """
    key = f"{market}|{symbol}|{int(decision_bar_ts)}|{model_version if model_version is not None else ''}"
    return "p70-" + hashlib.sha256(key.encode("utf-8")).hexdigest()[:24]


def pred_id(*args, **kw) -> str:                       # 하위 호환 별칭
    return canonical_pred_id(*args, **kw)


def ensure_schema(con: sqlite3.Connection) -> None:
    con.executescript(DDL_EXT)
    con.commit()


# ─────────────────────────────────────────────────────────────── outcomes_tsl 쓰기
TSL_COLS = ["pred_id", "horizon", "market", "symbol", "fill_ts", "fill_price", "window_end_ts",
            "tp_pct", "sl_pct", "tp_thr", "sl_thr", "tp_bar_ts", "sl_bar_ts", "tp_ts", "sl_ts",
            "tp_min", "sl_min", "touch_class", "ambiguous", "first_touch_ts", "first_touch_min",
            "conservative_first", "optimistic_first", "hit5", "hit10", "hit20", "mfe", "mae",
            "path_status", "n_path_bins", "n_observed_bins", "n_no_trade_bins", "n_gap_bins",
            "gap_bins", "gap_min", "return_status", "end_bar_ts", "end_price", "r_close",
            "net_pct_close", "tsl_exit_rule", "tsl_exit_ts", "tsl_exit_price", "net_pct_tsl_cons",
            "net_pct_tsl_opt", "legacy_tp_first", "legacy_sl_first", "legacy_hit5", "legacy_note",
            "changed_touch", "changed_hit", "changed_censor", "recomputed_at", "note"]


def insert_tsl(con, rows) -> int:
    """outcomes_tsl 행(dict) 저장. 파생 테이블이므로 재계산 시 replace 허용(outcomes 는 불변 유지)."""
    ensure_schema(con)
    if not rows:
        return 0
    marks = ",".join("?" * len(TSL_COLS))
    con.executemany(f"insert or replace into outcomes_tsl ({','.join(TSL_COLS)}) values ({marks})",
                    [tuple(r.get(c) for c in TSL_COLS) for r in rows])
    con.commit()
    return len(rows)


# ─────────────────────────────────────────────────────────────── 공용
def sha256_file(p, chunk: int = 1 << 20) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        while True:                                    # noqa: SIM115
            b = f.read(chunk)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


def _chunks(xs, n=400):
    xs = list(xs)
    for i in range(0, len(xs), n):
        yield xs[i:i + n]


def _rowdict(r) -> dict:
    if isinstance(r, dict):
        return r
    return dict(zip(PRED_COLS, r))


# ─────────────────────────────────────────────────────────────── P1-A: 예측 등록(이력 중복 0)
def register_predictions(con, rows, hz_keys, tick_id, now, status="NOT_MATURED",
                         reason="WINDOW_OPEN", detail="새 예측(결과창 열림)") -> dict:
    """예측 튜플 행들을 등록한다.

    · 최초 삽입된 pred_id 에만 상태행(기간 수)과 최초 상태이력(기간 수)을 쓴다.
    · 이미 있는 예측(=재시도·재실행·복구·동시실행)은 이력을 **추가하지 않고** pred_touch 카운터만 올린다.
    · (market,symbol,round_ts,model_version) 자연키가 이미 있으면(제70차 이전 ID 규약으로 만들어진 행)
      새 행을 만들지 않고 그 기존 행의 재시도로 계수한다(중복 예측 0).
    """
    ensure_schema(con)
    if not rows:
        return {"seen": 0, "new": 0, "dup": 0, "status": 0, "history": 0, "retry": 0,
                "alias": 0, "new_pids": []}
    pids = [r[0] for r in rows]
    existing = {}
    for ch in _chunks(pids):
        marks = ",".join("?" * len(ch))
        for (p,) in con.execute(f"select pred_id from predictions where pred_id in ({marks})", ch):
            existing[str(p)] = str(p)
    # 자연키 중복(구 ID 규칙으로 이미 원장에 있는 예측)
    nk = {}
    miss = [r for r in rows if str(r[0]) not in existing]
    if miss:
        by_mk = {}
        for r in miss:
            d = _rowdict(r)
            by_mk.setdefault(d["market"], set()).add(int(d["round_ts"]))
        for mk, bars in by_mk.items():
            bars = sorted(bars)
            lo, hi = bars[0], bars[-1]
            for pid, mk2, sym, rts, mv in con.execute(
                    "select pred_id, market, symbol, round_ts, model_version from predictions "
                    "where market=? and round_ts between ? and ?", (mk, lo, hi)):
                nk[(mk2, str(sym), int(rts), str(mv) if mv is not None else "")] = str(pid)
    new_rows, dup = [], []
    n_alias = 0
    for r in rows:
        d = _rowdict(r)
        pid = str(r[0])
        if pid in existing:
            dup.append((pid, existing[pid]))
            continue
        k = (d["market"], str(d["symbol"]), int(d["round_ts"]),
             str(d["model_version"]) if d["model_version"] is not None else "")
        if k in nk:
            dup.append((pid, nk[k]))
            n_alias += 1
            continue
        new_rows.append(r)
    # 삽입(동시 실행 대비: 삽입 결과를 원장에서 다시 확인한다)
    if new_rows:
        marks = ",".join("?" * len(PRED_COLS))
        con.executemany(f"insert or ignore into predictions values ({marks})",
                        [tuple(r) if not isinstance(r, dict) else tuple(r[c] for c in PRED_COLS)
                         for r in new_rows])
        con.commit()
        want = {str(r[0]) for r in new_rows}
        got = set()
        for ch in _chunks(want):
            marks2 = ",".join("?" * len(ch))
            for (p,) in con.execute(f"select pred_id from predictions where pred_id in ({marks2})", ch):
                got.add(str(p))
        really_new = [r for r in new_rows if str(r[0]) in got]
        won_by_other = [(str(r[0]), str(r[0])) for r in new_rows if str(r[0]) not in got]
        dup.extend(won_by_other)
    else:
        really_new = []
    # 상태행: 신규는 당연히, 재시도·중단 복구에서도 **빠진 (pred,hz) 만** 채운다 → 이력 중복 0
    effective = {}                                   # real_pid -> (market, symbol)
    for r in really_new:
        d = _rowdict(r)
        effective[str(d["pred_id"])] = (d["market"], str(d["symbol"]))
    dup_ids = [real for _pid, real in dup]
    if dup_ids:
        for ch in _chunks(set(dup_ids)):
            marks = ",".join("?" * len(ch))
            for pid, mkx, symx in con.execute(
                    f"select pred_id, market, symbol from predictions where pred_id in ({marks})", ch):
                effective.setdefault(str(pid), (mkx, str(symx)))
    have = set()
    if effective:
        for ch in _chunks(effective):
            marks = ",".join("?" * len(ch))
            for pid, hz in con.execute(
                    f"select pred_id, horizon from prediction_status where pred_id in ({marks})", ch):
                have.add((str(pid), str(hz)))
    stat, hist = [], []
    n_claimed = 0
    seeded = set()
    for pid, (mkx, symx) in effective.items():
        for hz in hz_keys:
            if (pid, hz) in have:
                continue
            # 최초 상태 이력 1건을 원자적으로 선점한다(동시 프로세스 경합 → 이력 중복 0).
            cur = con.execute("insert or ignore into pred_status_seed(pred_id,horizon,seeded_at,tick_id) "
                              "values (?,?,?,?)", (pid, hz, int(now), tick_id))
            if cur.rowcount != 1:
                seeded.add((pid, hz))          # 이미 선점됨(이력 존재 추정) → 상태행만 보수적으로 복구
                continue
            n_claimed += 1
            stat.append((pid, hz, mkx, symx, status, reason, detail, None, None, None, int(now), tick_id))
            hist.append((pid, hz, status, reason, detail, int(now), tick_id))
    if stat:
        con.executemany("insert or ignore into prediction_status values (?,?,?,?,?,?,?,?,?,?,?,?)", stat)
        con.executemany("insert into status_history values (?,?,?,?,?,?,?)", hist)
    # 선점은 있으나 상태행이 사라진 경우(외부 삭제·불완전 복제) → 이력 없이 상태행만 복구
    n_repaired = 0
    for pid, hz in seeded:
        if (pid, hz) in have:
            continue
        mkx, symx = effective.get(pid, (None, None))
        cur = con.execute("insert or ignore into prediction_status values (?,?,?,?,?,?,?,?,?,?,?,?)",
                          (pid, hz, mkx, symx, status, "REPAIRED_NO_HISTORY", detail, None, None, None,
                           int(now), tick_id))
        n_repaired += int(cur.rowcount or 0)
    n_st = len(stat)
    n_hi = len(hist)
    # 재시도/처리 카운터 — 이력은 늘리지 않는다
    now_i = int(now)
    touch_rows = []
    for r in really_new:
        d = _rowdict(r)
        touch_rows.append((str(d["pred_id"]), str(d["pred_id"]), 1, 0, now_i, now_i, tick_id, 1, 1, status, reason, "inserted"))
    for pid, real in dup:
        touch_rows.append((real, pid, 1, 1, now_i, now_i, tick_id, 0, 0, None, None, "retry"))
    if touch_rows:
        con.executemany(
            "insert into pred_touch(pred_id,canonical_pred_id,touch_count,retry_count,first_touch_at,"
            "last_touch_at,last_tick_id,n_status_rows,n_history_rows,last_status,last_reason,note) "
            "values (?,?,?,?,?,?,?,?,?,?,?,?) "
            "on conflict(pred_id) do update set touch_count=pred_touch.touch_count+1, "
            "retry_count=pred_touch.retry_count+1, last_touch_at=excluded.last_touch_at, "
            "last_tick_id=excluded.last_tick_id, "
            "canonical_pred_id=coalesce(pred_touch.canonical_pred_id, excluded.canonical_pred_id)",
            touch_rows)
    con.commit()
    return {"seen": len(rows), "new": len(really_new), "dup": len(dup), "status": n_st,
            "history": n_hi, "retry": len(dup), "alias": n_alias, "repaired": n_repaired,
            "new_pids": [str(r[0]) for r in really_new]}


# ─────────────────────────────────────────────────────────────── 상태 전이(변경 시에만 이력)
def record_status(con, pred_id, horizon, market, symbol, status, reason, detail=None,
                  at=None, run_id=None, source="p71") -> bool:
    """상태를 쓰고, (status, reason) 이 실제로 바뀐 경우에만 이력을 1건 추가한다."""
    ensure_schema(con)
    at = int(at or time.time())
    det = detail if isinstance(detail, str) else json.dumps(detail or {}, ensure_ascii=False, default=str)[:800]
    cur = con.execute("select status, reason from prediction_status where pred_id=? and horizon=?",
                      (pred_id, horizon)).fetchone()
    con.execute(
        "insert into prediction_status(pred_id,horizon,market,symbol,status,reason,detail,"
        "fill_ts,window_end_ts,label_end_ts,evaluated_at,run_id) values (?,?,?,?,?,?,?,?,?,?,?,?) "
        "on conflict(pred_id,horizon) do update set status=excluded.status, reason=excluded.reason, "
        "detail=excluded.detail, evaluated_at=excluded.evaluated_at, run_id=excluded.run_id",
        (pred_id, horizon, market, symbol, status, reason, det, None, None, None, at, run_id))
    if cur is not None and cur[0] == status and cur[1] == reason:
        con.commit()
        return False
    con.execute("insert into status_history values (?,?,?,?,?,?,?)",
                (pred_id, horizon, status, reason, det, at, run_id))
    con.execute("insert or ignore into status_change values (?,?,?,?,?,?,?,?,?)",
                (pred_id, horizon, (cur[0] if cur else None), status, (cur[1] if cur else None),
                 reason, at, run_id, source))
    con.commit()
    return True


def counts(con, table="status_history"):
    return con.execute(f"select count(*) from {table}").fetchone()[0]
