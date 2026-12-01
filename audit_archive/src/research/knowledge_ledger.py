#!/usr/bin/env python3
"""지식 원장 — research/knowledge_ledger.py (+ research/knowledge.db, SQLite WAL)

목적: 자가발전의 3·5·6·10 기준(실패 저장 / 사용기간 / 규칙 해시 / 변화 이유)을 채우는
장기 누적 연구 DB. 평가기(`research/online_evaluator.py`)의 산출 JSON을 적재한다.

테이블
- strategy_registry  : 규칙 1건 = (rule_id, market). params_json·code_hash·발견일·설계기간·status
- signal_ledger      : 신호 1건 = (rule_id, market, symbol, bar_ts) 유니크.
                       bar_ts(데이터 발생 시각) / first_received_at(트래커가 그 봉을 처음 본 시각)
                       / confirmed_at(신호 확정 시각) / first_received_exact(최초 수신이 그 봉의
                       "최신 관측봉"으로 입증됐는지) / first_recv_lag_sec(봉 마감 후 수신 지연)
                       / is_online_selected /
                       eval_label(verified_live | delayed_observation | replay | censored | unverified)
                       (2026-11-19 P0-1: first_received_exact=True + 지연 ≤ LIVE_MAX_LAG_SEC 일 때만
                        verified_live. 그 밖의 실시간 관측은 delayed_observation 으로 엄격 분리하고
                        실시간 예측 성과 집계에서 제외한다.)
- event_outcome_ledger: 급등사건 1건 = (market, symbol, event_ts) 유니크. 성공·실패,
                       0/1/3/5/10분 지연 순손익, 실패 원인 코드(chase_high|low_liq|sl_first|censored|no_surge)
- failure_patterns   : (market, rule_id, dimension, bucket) 반복 실패 패턴·반례 집계
- event_capture      : (market, symbol, event_ts, rule_id, budget, cooldown_sec) 사건 포착 여부·선행분
- ingest_checkpoint  : 재개용 체크포인트(dataset, market, rule_id → 마지막 bar_ts·건수·run_hash)

특성
- `journal_mode=WAL`, `busy_timeout=15000` — 운영 수집(다른 프로세스)과 동시 접근 대비.
- 모든 적재는 `INSERT OR IGNORE`(신호·사건) / `INSERT OR REPLACE`(집계·레지스트리·체크포인트).
  같은 입력을 두 번 넣어도 행 수가 늘지 않는다(멱등). 체크포인트로 중단·재개 시 이미 넣은 구간은 건너뛴다.
- 쓰기 대상은 knowledge.db 하나뿐이다. 운영 DB는 열지 않는다.

사용
  python3 research/knowledge_ledger.py --init
  python3 research/knowledge_ledger.py --ingest research/online_eval_20261119.json
  python3 research/knowledge_ledger.py --stats
  python3 research/knowledge_ledger.py --verify research/online_eval_20261119.json   # 멱등 검증(2회 적재)
"""
import sys, json, os, sqlite3, hashlib, argparse, datetime, time
from collections import Counter

DB_PATH = "<WORKSPACE>/research/knowledge.db"
SCHEMA = """
CREATE TABLE IF NOT EXISTS strategy_registry(
  rule_id            TEXT NOT NULL,
  market             TEXT NOT NULL,
  params_json        TEXT NOT NULL,
  code_hash          TEXT NOT NULL,
  first_found_at     TEXT NOT NULL,
  design_period_start TEXT,
  design_period_end   TEXT,
  status             TEXT NOT NULL CHECK(status IN ('candidate','shadow','active','retired')),
  evaluator_version  TEXT,
  evidence_json      TEXT,
  updated_at         TEXT NOT NULL,
  PRIMARY KEY(rule_id, market)
);

CREATE TABLE IF NOT EXISTS signal_ledger(
  rule_id           TEXT NOT NULL,
  market            TEXT NOT NULL,
  symbol            TEXT NOT NULL,
  bar_ts            INTEGER NOT NULL,
  first_received_at INTEGER,
  confirmed_at      INTEGER,
  first_received_exact INTEGER,
  first_recv_lag_sec   INTEGER,
  is_online_selected INTEGER NOT NULL DEFAULT 0,
  eval_label        TEXT NOT NULL CHECK(eval_label IN ('verified_live','delayed_observation','replay','censored','unverified')),
  eval_note         TEXT,
  score             REAL,
  trade_day         TEXT,
  source_dataset    TEXT,
  inserted_at       TEXT NOT NULL,
  PRIMARY KEY(rule_id, market, symbol, bar_ts)
);
CREATE INDEX IF NOT EXISTS ix_signal_market_ts ON signal_ledger(market, bar_ts);
CREATE INDEX IF NOT EXISTS ix_signal_rule_ts   ON signal_ledger(rule_id, market, bar_ts);
CREATE INDEX IF NOT EXISTS ix_signal_label     ON signal_ledger(eval_label);

CREATE TABLE IF NOT EXISTS event_outcome_ledger(
  market        TEXT NOT NULL,
  symbol        TEXT NOT NULL,
  event_ts      INTEGER NOT NULL,
  event_day     TEXT,
  move_pct      REAL,
  is_surge      INTEGER NOT NULL DEFAULT 1,
  detectable    INTEGER NOT NULL DEFAULT 0,
  censored      INTEGER NOT NULL DEFAULT 0,
  captured      INTEGER NOT NULL DEFAULT 0,
  lead_min      INTEGER,
  outcome       TEXT CHECK(outcome IN ('success','fail','not_captured','censored')),
  failure_code  TEXT,
  net_pnl_d0    REAL,
  net_pnl_d1    REAL,
  net_pnl_d3    REAL,
  net_pnl_d5    REAL,
  net_pnl_d10   REAL,
  updated_at    TEXT NOT NULL,
  PRIMARY KEY(market, symbol, event_ts)
);
CREATE INDEX IF NOT EXISTS ix_event_day ON event_outcome_ledger(market, event_day);

CREATE TABLE IF NOT EXISTS failure_patterns(
  market      TEXT NOT NULL,
  rule_id     TEXT NOT NULL,
  dimension   TEXT NOT NULL,
  bucket      TEXT NOT NULL,
  n_signals   INTEGER NOT NULL,
  n_fail      INTEGER NOT NULL,
  fail_rate   REAL,
  top_code    TEXT,
  updated_at  TEXT NOT NULL,
  PRIMARY KEY(market, rule_id, dimension, bucket)
);

CREATE TABLE IF NOT EXISTS event_capture(
  market       TEXT NOT NULL,
  symbol       TEXT NOT NULL,
  event_ts     INTEGER NOT NULL,
  rule_id      TEXT NOT NULL,
  budget       INTEGER NOT NULL,
  cooldown_sec INTEGER NOT NULL,
  captured     INTEGER NOT NULL,
  lead_min     INTEGER,
  updated_at   TEXT NOT NULL,
  PRIMARY KEY(market, symbol, event_ts, rule_id, budget, cooldown_sec)
);

CREATE TABLE IF NOT EXISTS ingest_checkpoint(
  dataset    TEXT NOT NULL,
  market     TEXT NOT NULL,
  rule_id    TEXT NOT NULL,
  last_bar_ts INTEGER,
  n_signal   INTEGER NOT NULL DEFAULT 0,
  n_event    INTEGER NOT NULL DEFAULT 0,
  run_hash   TEXT,
  updated_at TEXT NOT NULL,
  PRIMARY KEY(dataset, market, rule_id)
);
"""

EVAL_LABEL = {-1: "censored", 0: "replay", 1: "replay"}
PRIMARY_BUDGET, PRIMARY_CD = 10, 1800

# 실시간 관측 인정 상한(초). 전진검증은 5분 주기로 돌므로 봉 마감(bar_ts+60) 뒤
#   한 주기(300s) + 여유(60s) 안에 처음 관측된 봉만 '실시간'으로 본다. 이보다 늦게
#   처음 본 봉(수집 공백·지연)은 delayed_observation이며 실시간 성과에 쓰지 않는다.
LIVE_MAX_LAG_SEC = 360
SIGNAL_LEDGER_COLS = ["rule_id", "market", "symbol", "bar_ts", "first_received_at",
                      "confirmed_at", "first_received_exact", "first_recv_lag_sec",
                      "is_online_selected", "eval_label", "eval_note", "score",
                      "trade_day", "source_dataset", "inserted_at"]
LABELS_LIVE = ("verified_live", "delayed_observation")


def now():
    return datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def connect(path=DB_PATH, init=False):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    c = sqlite3.connect(path, timeout=15)
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("PRAGMA busy_timeout=15000")
    c.execute("PRAGMA synchronous=NORMAL")
    c.execute("PRAGMA foreign_keys=ON")
    if init:
        c.executescript(SCHEMA)
        migrate_signal_ledger(c)
        c.commit()
    return c


def migrate_signal_ledger(c):
    """signal_ledger의 eval_label CHECK에 'delayed_observation'을 추가(구 DB 승계).

    SQLite는 CHECK 제약을 바꾸지 못하므로, 구 정의(4개 라벨)를 찾으면 테이블을 새로
    만들어 행을 그대로 옮긴다. 행·PK는 그대로이고, 없던 열(first_received_exact·
    first_recv_lag_sec·eval_note)은 NULL로 채운다(과거 행의 관측 시각을 지어내지 않는다).
    반환: True(마이그레이션 수행) / False(이미 새 정의)
    """
    row = c.execute("select sql from sqlite_master where type='table' and name='signal_ledger'").fetchone()
    if not row or not row[0] or "delayed_observation" in row[0]:
        return False
    old_cols = [r[1] for r in c.execute("PRAGMA table_info(signal_ledger)")]
    new_tbl = "signal_ledger_new"
    c.execute("DROP TABLE IF EXISTS %s" % new_tbl)
    c.execute("""CREATE TABLE %s(
      rule_id TEXT NOT NULL, market TEXT NOT NULL, symbol TEXT NOT NULL, bar_ts INTEGER NOT NULL,
      first_received_at INTEGER, confirmed_at INTEGER, first_received_exact INTEGER,
      first_recv_lag_sec INTEGER, is_online_selected INTEGER NOT NULL DEFAULT 0,
      eval_label TEXT NOT NULL CHECK(eval_label IN ('verified_live','delayed_observation','replay','censored','unverified')),
      eval_note TEXT, score REAL, trade_day TEXT, source_dataset TEXT, inserted_at TEXT NOT NULL,
      PRIMARY KEY(rule_id, market, symbol, bar_ts))""" % new_tbl)
    keep = [x for x in SIGNAL_LEDGER_COLS if x in old_cols]
    c.execute("INSERT INTO %s (%s) SELECT %s FROM signal_ledger" %
              (new_tbl, ",".join(keep), ",".join(keep)))
    c.execute("DROP TABLE signal_ledger")
    c.execute("ALTER TABLE %s RENAME TO signal_ledger" % new_tbl)
    c.executescript("""
      CREATE INDEX IF NOT EXISTS ix_signal_market_ts ON signal_ledger(market, bar_ts);
      CREATE INDEX IF NOT EXISTS ix_signal_rule_ts   ON signal_ledger(rule_id, market, bar_ts);
      CREATE INDEX IF NOT EXISTS ix_signal_label     ON signal_ledger(eval_label);""")
    c.commit()
    return True


def table_counts(c):
    out = {}
    for t in ("strategy_registry", "signal_ledger", "event_outcome_ledger", "failure_patterns",
              "event_capture", "ingest_checkpoint"):
        try:
            out[t] = c.execute(f"select count(*) from {t}").fetchone()[0]
        except sqlite3.Error:
            out[t] = None
    return out


def run_hash(payload):
    return hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()[:16]


# ───────────────────────────────────────────── 적재
def ingest(path, db=DB_PATH, verbose=True):
    data = json.load(open(path))
    meta = data["meta"]
    c = connect(db, init=True)
    ts_now = now()
    stats = Counter()
    dataset = os.path.basename(path)
    for mkt, M in data["markets"].items():
        cfg = meta["cfg"][mkt]
        is_days = cfg["IS"]
        dp0, dp1 = min(is_days), max(is_days)
        for rn, R in M["rules"].items():
            if "error" in R:
                continue
            # 1) 전략 레지스트리
            c.execute("""INSERT INTO strategy_registry
                (rule_id, market, params_json, code_hash, first_found_at, design_period_start,
                 design_period_end, status, evaluator_version, evidence_json, updated_at)
                VALUES (?,?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(rule_id, market) DO UPDATE SET
                  params_json=excluded.params_json, code_hash=excluded.code_hash,
                  design_period_start=excluded.design_period_start,
                  design_period_end=excluded.design_period_end,
                  evaluator_version=excluded.evaluator_version,
                  evidence_json=excluded.evidence_json, updated_at=excluded.updated_at""",
                        (rn, mkt, json.dumps(R["params"], ensure_ascii=False, sort_keys=True),
                         R["code_hash"], meta["generated_at"], dp0, dp1, "candidate", meta["version"],
                         json.dumps({k: R["configs"][k] for k in R["configs"]
                                     if k in ("OOS|fifo|B10|cd30m", "IS|fifo|B10|cd30m")},
                                    ensure_ascii=False), ts_now))
            # 2) 신호 원장(체크포인트 이후만)
            ck = c.execute("select last_bar_ts from ingest_checkpoint where dataset=? and market=? and rule_id=?",
                           (dataset, mkt, rn)).fetchone()
            last_ts = ck[0] if ck and ck[0] is not None else None
            rows = M.get("signals", {}).get(rn, [])
            new = [(rn, mkt, r[0], int(r[1]), 1 if r[3] else 0, EVAL_LABEL.get(int(r[2]), "unverified"),
                    r[4], r[5], dataset, ts_now)
                   for r in rows if last_ts is None or int(r[1]) >= last_ts]
            before = c.total_changes
            c.executemany("""INSERT OR IGNORE INTO signal_ledger
                (rule_id, market, symbol, bar_ts, is_online_selected, eval_label, score, trade_day,
                 source_dataset, inserted_at) VALUES (?,?,?,?,?,?,?,?,?,?)""", new)
            stats[f"signal_rows_considered_{mkt}"] += len(new)
            stats[f"signal_rows_inserted_{mkt}"] += c.total_changes - before
            max_ts = max([int(r[1]) for r in rows], default=None)
            # 3) 사건 포착(규칙별)
            cap = R.get("event_capture")
            if cap:
                c.executemany("""INSERT OR REPLACE INTO event_capture
                    (market, symbol, event_ts, rule_id, budget, cooldown_sec, captured, lead_min, updated_at)
                    VALUES (?,?,?,?,?,?,?,?,?)""",
                              [(mkt, s_, int(t_), rn, PRIMARY_BUDGET, PRIMARY_CD, int(cap_), ld, ts_now)
                               for (s_, t_, cap_, ld) in cap])
                stats[f"event_capture_{mkt}"] += len(cap)
            # 4) 실패 패턴
            F = R.get("failures") or {}
            pat = []
            for k, v in (F.get("dims") or {}).items():
                dim, _, bucket = k.partition("|")
                pat.append((mkt, rn, dim, bucket, v["n"], v["fail"], v["rate"], None, ts_now))
            for code, n in (F.get("codes") or {}).items():
                tot = F.get("n_labeled") or 0
                pat.append((mkt, rn, "code", code, tot, n, round(n / tot, 4) if tot else None, code, ts_now))
            if pat:
                c.executemany("""INSERT OR REPLACE INTO failure_patterns
                    (market, rule_id, dimension, bucket, n_signals, n_fail, fail_rate, top_code, updated_at)
                    VALUES (?,?,?,?,?,?,?,?,?)""", pat)
                stats[f"failure_patterns_{mkt}"] += len(pat)
            # 5) 체크포인트
            c.execute("""INSERT OR REPLACE INTO ingest_checkpoint
                (dataset, market, rule_id, last_bar_ts, n_signal, n_event, run_hash, updated_at)
                VALUES (?,?,?,?,?,?,?,?)""",
                      (dataset, mkt, rn, max_ts, len(rows), len(R.get("event_capture") or []),
                       run_hash({"mkt": mkt, "rule": rn, "n": len(rows), "max": max_ts}), ts_now))
        # 6) 사건 결과 원장(ACCEL 주 설정 기준)
        ev_rows = M.get("event_rows") or []
        ev_payload = []
        for e in ev_rows:
            net = e.get("net") or {}
            n0 = net.get("d0")
            if not e.get("captured"):
                outcome = "not_captured"
            elif n0 is None:
                outcome = "censored"
            else:
                outcome = "success" if n0 > 0 else "fail"
            code = e.get("code")
            if outcome == "censored":
                code = "censored"
            elif outcome == "fail" and not code:
                code = "sl_first" if (n0 is not None and n0 <= -2.0) else "no_surge"
            ev_payload.append((mkt, e["symbol"], int(e["event_ts"]), e.get("day"), e.get("move"),
                               1, int(bool(e.get("detectable"))), 0, int(bool(e.get("captured"))),
                               e.get("lead_min"), outcome, code,
                               n0, net.get("d1"), net.get("d3"), net.get("d5"), net.get("d10"), ts_now))
        if ev_payload:
            c.executemany("""INSERT OR IGNORE INTO event_outcome_ledger
                (market, symbol, event_ts, event_day, move_pct, is_surge, detectable, censored,
                 captured, lead_min, outcome, failure_code, net_pnl_d0, net_pnl_d1, net_pnl_d3,
                 net_pnl_d5, net_pnl_d10, updated_at)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""", ev_payload)
            stats[f"event_rows_{mkt}"] += len(ev_payload)
    # 사건 원장의 NULL 채우기(재적재 시 손익이 나중에 확정된 경우)
    for mkt, M in data["markets"].items():
        for e in (M.get("event_rows") or []):
            net = e.get("net") or {}
            if e.get("captured") and net.get("d0") is not None:
                c.execute("""UPDATE event_outcome_ledger SET
                    net_pnl_d0=coalesce(net_pnl_d0,?), net_pnl_d1=coalesce(net_pnl_d1,?),
                    net_pnl_d3=coalesce(net_pnl_d3,?), net_pnl_d5=coalesce(net_pnl_d5,?),
                    net_pnl_d10=coalesce(net_pnl_d10,?), captured=1, updated_at=?
                    WHERE market=? AND symbol=? AND event_ts=?""",
                          (net.get("d0"), net.get("d1"), net.get("d3"), net.get("d5"), net.get("d10"),
                           now(), mkt, e["symbol"], int(e["event_ts"])))
    c.commit()
    counts = table_counts(c)
    c.close()
    if verbose:
        print(json.dumps(dict(inserted=dict(stats), counts=counts), ensure_ascii=False, indent=1))
    return dict(inserted=dict(stats), counts=counts)


LIVE_INSERT = """INSERT OR IGNORE INTO signal_ledger
    (rule_id, market, symbol, bar_ts, first_received_at, confirmed_at,
     first_received_exact, first_recv_lag_sec, is_online_selected, eval_label, eval_note,
     score, trade_day, source_dataset, inserted_at)
    VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"""


def classify_live(bar_ts, first_received_at, confirmed_at, first_received_exact=None,
                  max_lag_sec=LIVE_MAX_LAG_SEC):
    """신호 1건을 (eval_label, eval_note)로 분류한다.

    verified_live의 조건(모두 만족해야 함)
      1) first_received_exact=True — 그 봉이 처음 관측될 때 그 종목의 **최신 관측봉**이었다
         (과거 봉을 뒤늦게 주워 담은 재구성이 아니다).
      2) first_received_at이 있다 — 관측 시각이 실제로 기록됐다.
      3) first_received_at >= bar_ts — 봉이 시작되기 전에 받을 수는 없다(데이터 오류 차단).
      4) 봉 마감(bar_ts+60) 후 수신 지연 <= max_lag_sec — 수집 공백으로 오래된 봉을
         지금 처음 본 경우는 실시간이 아니다.
      5) confirmed_at이 있다 — 신호 확정 시각이 기록됐다.
    그 밖은 delayed_observation(실시간 예측 성과 집계에서 제외).
    """
    try:
        bar_ts = int(bar_ts)
    except (TypeError, ValueError):
        return "unverified", "bad_bar_ts"
    if first_received_at is None:
        return "delayed_observation", "first_received_at_unknown"
    try:
        first_received_at = int(first_received_at)
    except (TypeError, ValueError):
        return "delayed_observation", "first_received_at_unparseable"
    lag = first_received_at - (bar_ts + 60)
    if first_received_exact is not None and not int(first_received_exact):
        return "delayed_observation", "bar_not_newest_at_first_observation"
    if first_received_at < bar_ts:
        return "delayed_observation", "first_received_before_bar_open"
    if lag > int(max_lag_sec):
        return "delayed_observation", "recv_lag_%ds_over_%ds" % (lag, int(max_lag_sec))
    if confirmed_at is None:
        return "delayed_observation", "confirmed_at_unknown"
    return "verified_live", "ok(lag=%ds)" % lag


def append_live_signal(rule_id, market, symbol, bar_ts, first_received_at=None,
                       confirmed_at=None, is_online_selected=1, score=None,
                       trade_day=None, source_dataset="forward_tracker",
                       db=DB_PATH, timeout=0.4, first_received_exact=None,
                       max_lag_sec=LIVE_MAX_LAG_SEC, detail=None):
    """실시간 전진검증 신호 1건을 signal_ledger에 append.

    라벨은 `classify_live()`가 정한다 — first_received_exact=True이고 수신 지연이
    상한 안일 때만 'verified_live', 그 밖은 'delayed_observation'. (GPT 13차 P0-1:
    수신 시각 필드가 있다는 이유만으로 실시간 예측으로 인정하지 않는다.)

    왜 별도 함수인가
      * `ingest()`는 연구 JSON 묶음 단위(과거 재생)다. 이 함수는 `forward_tracker`가
        5분 check 안에서 실시간으로 잡은 신호 1건을 **그 자리에서** 넣는다.
      * 과거 재생 행(eval_label='replay')과 같은 (rule_id, market, symbol, bar_ts)면
        INSERT OR IGNORE로 라이브 행을 먼저 넣은 쪽이 남는다 — 라이브 관측이 더 강한 증거다.

    안전장치(호출자 장부를 절대 망가뜨리지 않는다)
      * 예산 `timeout`초: 접속 timeout + `set_progress_handler` 데드라인(쓰기 락 대기 포함).
      * 어떤 예외도 밖으로 던지지 않고 False를 돌려준다. 호출자는 실패를 무시하고 계속한다.
      * 행이 없으면 스키마를 1회 생성하고 다시 시도한다(처음 쓰는 DB여도 동작).
      * 구 스키마(4개 라벨) DB면 1회 마이그레이션 후 다시 쓴다.
      * 같은 입력을 두 번 넣어도 행 수가 늘지 않는다(멱등).

    `detail`(dict)을 주면 {ok, label, note, error, bar_ts, lag}를 채워 준다(P1-5 관측성).
    반환: True(넣었거나 이미 있음) / False(실패·시간 초과)
    """
    label, note = classify_live(bar_ts, first_received_at, confirmed_at,
                                first_received_exact, max_lag_sec)
    lag = None
    try:
        if first_received_at is not None and bar_ts is not None:
            lag = int(first_received_at) - (int(bar_ts) + 60)
    except (TypeError, ValueError):
        lag = None
    if isinstance(detail, dict):
        detail.update(dict(ok=False, label=label, note=note, error=None,
                           bar_ts=None if bar_ts is None else int(bar_ts), lag=lag))
    budget = max(0.05, float(timeout))
    deadline = time.monotonic() + budget
    row = (str(rule_id), str(market), str(symbol), int(bar_ts),
           None if first_received_at is None else int(first_received_at),
           None if confirmed_at is None else int(confirmed_at),
           None if first_received_exact is None else (1 if first_received_exact else 0),
           lag,
           1 if is_online_selected else 0, label, note,
           None if score is None else float(score),
           None if trade_day is None else str(trade_day),
           str(source_dataset), now())

    def _watchdog():
        return 1 if time.monotonic() > deadline else 0

    def _write(mode):
        """mode: 'plain' | 'init'(스키마 생성) | 'migrate'(구 스키마 승계)"""
        con = sqlite3.connect(str(db), timeout=budget)
        try:
            con.execute("PRAGMA busy_timeout=%d" % int(budget * 1000))
            con.set_progress_handler(_watchdog, 2000)
            if mode == "init":
                con.executescript(SCHEMA)
            if mode in ("init", "migrate"):
                migrate_signal_ledger(con)
            con.execute(LIVE_INSERT, row)
            con.commit()
        finally:
            try:
                con.close()
            except sqlite3.Error:
                pass

    try:
        try:
            _write("plain")
        except sqlite3.OperationalError as exc:
            if time.monotonic() > deadline:
                if isinstance(detail, dict):
                    detail["error"] = "timeout: %s" % exc
                return False
            if "no such table" in str(exc).lower():
                _write("init")          # 스키마가 없는 DB면 한 번만 만든다
            elif "no column named" in str(exc).lower():
                _write("migrate")       # 구 스키마(4개 라벨·구 열)
            else:
                if isinstance(detail, dict):
                    detail["error"] = repr(exc)
                return False
        except sqlite3.IntegrityError as exc:   # 구 CHECK 제약(label)
            _write("migrate")
        if isinstance(detail, dict):
            detail["ok"] = True
        return True
    except (sqlite3.Error, OSError, ValueError, TypeError) as exc:
        if isinstance(detail, dict):
            detail["error"] = repr(exc)
        return False
    except Exception as exc:             # noqa: BLE001 - 호출자(check.sh)를 절대 깨지 않는다
        if isinstance(detail, dict):
            detail["error"] = repr(exc)
        return False


def live_stats(db=DB_PATH, source_like="forward_tracker%"):
    """실시간 신호 적재 상태 요약(검수용): 라벨·트랙별 건수와 비널 비율."""
    out = {"ok": False}
    try:
        c = connect(db)
        try:
            out["labels"] = [list(r) for r in c.execute(
                "select eval_label, count(*) from signal_ledger group by eval_label")]
            out["live_by_rule"] = [list(r) for r in c.execute(
                "select market, rule_id, count(*), sum(first_received_at is not null),"
                " sum(confirmed_at is not null), max(bar_ts)"
                " from signal_ledger where eval_label='verified_live'"
                " group by market, rule_id order by market, rule_id")]
            out["live_from_tracks"] = [list(r) for r in c.execute(
                "select source_dataset, count(*) from signal_ledger"
                " where source_dataset like ? group by source_dataset", (source_like,))]
            out["ok"] = True
        finally:
            c.close()
    except sqlite3.Error as exc:
        out["error"] = str(exc)
    return out


def stats(db=DB_PATH):
    c = connect(db)
    out = dict(counts=table_counts(c))
    try:
        out["registry"] = [list(r) for r in c.execute(
            "select rule_id, market, code_hash, first_found_at, status from strategy_registry order by market, rule_id")]
        out["labels"] = [list(r) for r in c.execute(
            "select eval_label, count(*) from signal_ledger group by eval_label")]
        out["by_market"] = [list(r) for r in c.execute(
            "select market, count(*), sum(is_online_selected) from signal_ledger group by market")]
        out["events"] = [list(r) for r in c.execute(
            "select market, outcome, count(*), round(avg(net_pnl_d0),3) from event_outcome_ledger group by market, outcome")]
        out["top_failures"] = [list(r) for r in c.execute(
            "select market, rule_id, dimension, bucket, n_signals, n_fail, fail_rate from failure_patterns "
            "where dimension='code' order by n_fail desc limit 12")]
        out["pragma"] = dict(journal_mode=c.execute("pragma journal_mode").fetchone()[0],
                             busy_timeout=c.execute("pragma busy_timeout").fetchone()[0])
    except sqlite3.Error as e:
        out["error"] = str(e)
    c.close()
    print(json.dumps(out, ensure_ascii=False, indent=1))
    return out


def verify(path, db=DB_PATH):
    """멱등 검증: 적재 → 적재 → 테이블별 행 수가 늘지 않으면 통과."""
    r1 = ingest(path, db, verbose=False)
    r2 = ingest(path, db, verbose=False)
    same = r1["counts"] == r2["counts"]
    delta = {k: (r1["counts"].get(k), r2["counts"].get(k)) for k in r1["counts"]
             if r1["counts"].get(k) != r2["counts"].get(k)}
    res = dict(pass_idempotent=bool(same), counts_after_first=r1["counts"], counts_after_second=r2["counts"],
               delta=delta, inserted_second_run=r2["inserted"])
    print(json.dumps(res, ensure_ascii=False, indent=1))
    return res


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=DB_PATH)
    ap.add_argument("--init", action="store_true")
    ap.add_argument("--ingest", default=None)
    ap.add_argument("--stats", action="store_true")
    ap.add_argument("--verify", default=None)
    ap.add_argument("--live-stats", action="store_true",
                    help="실시간(verified_live) 적재 현황만 출력")
    a = ap.parse_args()
    if a.init:
        c = connect(a.db, init=True)
        print("initialized", a.db, table_counts(c))
        c.close()
    if a.ingest:
        ingest(a.ingest, a.db)
    if a.stats:
        stats(a.db)
    if a.verify:
        verify(a.verify, a.db)
    if a.live_stats:
        print(json.dumps(live_stats(a.db), ensure_ascii=False, indent=1))
