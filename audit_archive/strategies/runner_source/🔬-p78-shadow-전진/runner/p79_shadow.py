#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P79 Track A — P78 Shadow 결함 수정판 러너 (비거래·연구용, AI 호출 0원).

제78차 초안(`research/.p78_work/p78_shadow.py`)의 결함 3종(2항 A·B·C)을 수정한 판.

2-A 만기·미확정
  · 매 tick 마다 OPEN 포지션을 다시 평가한다(PENDING_ENTRY 만 조회하던 버그 제거).
  · TP/SL 도달, 유효한 세션 종료, 120분 만기에서만 SETTLED 로 확정한다.
    NOT_MATURED(자료 말단·미도달)에 유한 손익을 만들어 SETTLED 로 닫던 버그 제거.
  · exits.exit_px 에 **실제 모의 청산가**(TP가격/SL가격/관측 종가)를 기록하고
    손익은 그 값에서 다시 계산한다(net == (exit_px/entry_px-1)*100).
  · 동일 봉 TP·SL 동시 접촉은 AMBIGUOUS_ORDER + 보수 SL(대안 TP는 net_alt).

2-B 신호 시계·진입 인과성
  · bar_start_ts / bar_confirm_ts / first_received_ts / calc_done_ts / sim_entry_ts 5개 시각 기록.
  · 진입은 **계산 완료 이후 처음 관측 가능한 봉의 시가**만 쓴다(이미 지나간 시가 금지).
    entry_ts = ceil(calc_done/60)*60 이후 첫 봉, 유효시간 300초를 넘으면 EXPIRED_NO_FILL.
  · 시장별 세션 필터를 통과한 봉만 평가하고, 마지막 적격 봉의 신선도를 확인한다.
    미국 정규장 밖(프리/애프터)에 전일 정규장 봉으로 신규 신호가 생기지 않는다
    (커서가 이미 처리한 봉은 다시 평가하지 않고, 세션 밖 봉은 store 단계에서 제거).

2-C 5분 연속 반복 실행
  · 원장 경로를 인자로 **명시적으로** 받아 쓰는 원장과 검사하는 원장을 일치시킨다
    (구버전: --state 가 기본 인자에 묶여 실제로는 다른 DB에 썼다).
  · 시장별 커서(cursors) 이후의 신규 확정 봉을 **순차** 처리한다(중간 신호 누락 없음).
    계산 시각이 봉 확정보다 300초 넘게 늦으면 delayed_recovery 로 표기한다.
  · 시장·전략별 3슬롯 + 종목 60분 쿨다운을 적용하고, 중복 실행·재시작 시
    sig_id 결정키 + 커서 트랜잭션으로 신호·정산 부풀림 0 을 보장한다.

경계
  · 실주문·실거래·예산 없음. 시장 1분봉 DB는 mode=ro + PRAGMA query_only=ON 읽기만.
  · 쓰기는 --state 폴더 안에서만. 운영 수집기·동결 전략·knowledge.db 무수정.
"""
from __future__ import annotations

import argparse
import json
import math
import os
import sqlite3
import sys
import time
from datetime import datetime, timezone, timedelta

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)                                    # 동봉 p78_common·p79_feat
if not os.path.exists(os.path.join(HERE, "p78_common.py")):
    sys.path.insert(0, "<WORKSPACE>/research/.p78_work")     # 연구 폴더 실행 시 폴백
import p78_common as C          # 접속·시장·세션 정의 재사용(읽기 전용)
import p79_feat as FE

KST = timezone(timedelta(hours=9))
BASE = "<WORKSPACE>/research/.p79_track_a"
# 동결 버전은 러너 옆 versions/ 를 우선(자기완결), 없으면 연구 폴더
VER_DIR = (f"{HERE}/versions" if os.path.isdir(f"{HERE}/versions") else f"{BASE}/shadow/versions")
MARKET_MODE = {"UP": "full", "KR": "full", "US": "regular"}
LOOKBACK = {"UP": 1700, "KR": 520, "US": 520}     # UP은 하루(1,440봉)+여유, KR/US는 하루(390)+여유
ENTRY_VALID_SEC = 300          # 계산 완료 후 진입 유효시간
MAX_HOLD_SEC = 7200            # TP2/SL1.5/120분 (사전 고정)
TP_PCT, SL_PCT = 2.0, 1.5
MAX_SCAN_DELAY = 7200          # 마지막 봉이 2시간보다 낡으면 새 봉 스캔을 하지 않는다(복구 한계)
DELAYED_RECOVERY_SEC = 300     # 봉 확정 후 이 시간 넘게 늦게 계산되면 delayed_recovery
SLOTS = 3
COOLDOWN_SEC = 3600

# ── 제81차 트랙A: 직전 유효 거래 세션까지 거슬러 확보(P81-LOOKBACK-V1)
#   구버전은 `since = now - 26h` 로 고정했다. 월요일·연휴 다음 날에는 직전 세션이 26시간 밖에
#   있어 정규장 봉이 (미국 실측) 61~73개만 남고, 최소 이력 240봉 검사에서 **전 종목이 탈락**해
#   US 는 평가 0봉이 됐다(2026-11-24 00:14~00:49 실측). 이제 시장 단위로 '최소 240봉을 채우는
#   가장 가까운 세션의 시작'까지 거슬러 올라가 조회하고, 세션 필터를 **자르기(cap)보다 먼저**
#   적용한다(구버전은 시간외 봉을 포함한 원시 봉을 먼저 잘라 정규장 봉이 모자랐다).
LOOKBACK_MAX_DAYS = 14         # 최대 소급일(장기 휴장 대비 상한)
PROBE_SYMBOLS = 3              # 시장 단위 소급 시작을 재는 표본 종목 수
MIN_PROGRESS_SYMBOLS = 8       # 회차가 통째로 비지 않도록 보장하는 최소 종목 수(진행 보장)
UNIVERSE_MAX_SCAN = 8000       # 이보다 큰 유니버스만 영수증 띄우기로 줄인다
HARD_OVERSHOOT_SEC = 3.0       # 진행 보장을 위한 시장 마감시한 초과 허용(초)

# ── 제81차 트랙A: 실시간 매수 기회 판정(P81-ACTIONABLE-V1, 사전 고정)
#   오래된 봉을 뒤늦게 재계산하면 구버전은 진입 유효시간을 **재계산 시각**부터 새로 시작했다
#   (expire_ts = calc_done + 300). 그래서 78분 밀린 봉도 5분짜리 새 기회가 됐다. 이제 유효시간은
#   **신호가 확정된 봉**에 고정한다: signal_expire = bar_confirm + 300초. 계산이 그 뒤면
#   LATE_RECOVERY(연구 원장 기록만, 진입·발송 없음, 실시간 기회 집계 제외).
#   가격 상한: 신호 종가 대비 +2.0%(=동결 TP2.0) 넘게 이미 오른 가격으로는 진입하지 않고,
#   -1.5%(=동결 SL1.5) 아래로 이미 빠진 가격도 기회로 세지 않는다 → PRICE_ESCAPED.
SIGNAL_TTL_SEC = 300           # 신호 유효시간(봉 확정 기준)
PRICE_CAP_UP_PCT = 2.0         # 신호 종가 대비 상단 상한(동결 TP)
PRICE_CAP_DOWN_PCT = 1.5       # 신호 종가 대비 하단(동결 SL)

# origin(기원) — 생성부터 청산까지 승계한다. CLI 로 주입되며 기본은 manual_test.
ORIGINS = ("manual_test", "scheduled_auto", "verify_direct")
DEFAULT_ORIGIN = "manual_test"

# ── 제80차 트랙B: 분 중간 만기 경계 정책(사전 고정, 코드·보고서 동일 문구)
# 만기가 분 중간(예: 43초 진입 → 7,243초 만기)이면 만기를 걸친 1분봉(7,200~7,260초)의
# 전체 고가·저가로 TP/SL 을 확정하지 않는다. 그 분의 틱/세부 체결이 있으면 실제 순서를
# 쓰고, 없으면 경계 불명(BOUNDARY_AMBIGUOUS)으로 분리해 아래 보수 평가를 적용한다.
BOUNDARY_POLICY = "P80-BOUNDARY-V1"
BOUNDARY_POLICY_DOC = (
    "만기(진입+7200초)가 1분봉 내부를 가르면 그 봉은 '경계 봉'이며 틱 자료 없이는 봉 내부 "
    "순서를 알 수 없다. ①TP·SL 동시 접촉→SL(보수) ②SL만 접촉→SL(보수) "
    "③TP만 접촉→TP 확정 불가, 경계 직전 봉 종가로 확정(TP 손익은 net_alt_pct 참고) "
    "④아무 접촉 없음→경계 직전 봉 종가로 만기 확정. 경계 봉이 아직 완성되지 않았으면 "
    "확정하지 않고 OPEN 유지(boundary_bar_incomplete). 진입 시각이 분에 정렬된 경우 "
    "만기도 분에 정렬되므로 경계 봉이 생기지 않는다.")
FILL_BASIS = "BAR_MOCK"        # 분봉 OHLC 기반 모의체결(실제 호가·체결 대응가격 미확인)
FILL_BASIS_DOC = "분봉 기반 모의체결 · 실제 호가/체결 대응가격 미확인"


# ───────────────────────────────────────────────────────────── 상태 원장
def open_state(path):
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    con = sqlite3.connect(path, timeout=15.0)
    con.execute("PRAGMA busy_timeout=15000")
    con.execute("PRAGMA journal_mode=WAL")
    con.executescript("""
    CREATE TABLE IF NOT EXISTS ticks(
      tick_id TEXT PRIMARY KEY, run_at TEXT, market TEXT, round_no INTEGER, mode TEXT,
      session_state TEXT, n_symbols INTEGER, n_symbols_loaded INTEGER, n_symbols_scanned INTEGER, n_bars INTEGER,
      n_pattern_candidates INTEGER, n_scored INTEGER, n_signals INTEGER,
      n_blocked_receipt INTEGER, n_blocked_cooldown INTEGER, n_blocked_slot INTEGER,
      n_stale_skipped INTEGER, n_open_evaluated INTEGER, n_settled INTEGER,
      n_open_remaining INTEGER, n_expired INTEGER, n_pending INTEGER,
      cursor_before INTEGER, cursor_after INTEGER, baseline_init INTEGER,
      truncated INTEGER, delayed_recovery INTEGER, elapsed_ms REAL, mock_ts INTEGER,
      errors TEXT, note TEXT);
    CREATE TABLE IF NOT EXISTS signals(
      sig_id TEXT PRIMARY KEY, version TEXT, market TEXT, symbol TEXT, pattern TEXT,
      score REAL, threshold REAL, bar_start_ts INTEGER, bar_confirm_ts INTEGER,
      first_received_ts INTEGER, calc_done_ts INTEGER, decision_ts INTEGER,
      entry_plan_ts INTEGER, sim_entry_ts INTEGER, entry_receipt_ts INTEGER, entry_px REAL,
      signal_close REAL, entry_vs_signal_pct REAL, entry_delay_sec INTEGER,
      tp_px REAL, sl_px REAL, expire_ts INTEGER, delayed_recovery INTEGER,
      gate TEXT, status TEXT, status_note TEXT, created_at TEXT);
    CREATE TABLE IF NOT EXISTS exits(
      sig_id TEXT PRIMARY KEY, exit_ts INTEGER, exit_px REAL, entry_px REAL,
      reason TEXT, hold_min REAL, obs_bars INTEGER, net_pct REAL, net_after_cost REAL,
      recomputed_pct REAL, net_alt_pct REAL, ambiguous INTEGER, settle_seq INTEGER,
      settled_at TEXT);
    CREATE TABLE IF NOT EXISTS cursors(
      market TEXT, symbol TEXT, last_bar_ts INTEGER, updated_at TEXT,
      PRIMARY KEY(market, symbol));
    CREATE TABLE IF NOT EXISTS scan_state(
      market TEXT PRIMARY KEY, next_index INTEGER, updated_at TEXT);
    CREATE TABLE IF NOT EXISTS notified(
      id TEXT PRIMARY KEY, kind TEXT, market TEXT, sent_at TEXT, attempts INTEGER DEFAULT 0);
    CREATE TABLE IF NOT EXISTS notify_log(
      msg_id TEXT PRIMARY KEY, ts TEXT, n_signals INTEGER, n_exits INTEGER, n_expired INTEGER,
      ids TEXT DEFAULT '', api_ok INTEGER, err TEXT);
    CREATE TABLE IF NOT EXISTS eval_sym(
      market TEXT, session_day INTEGER, symbol TEXT, first_bar_ts INTEGER, last_bar_ts INTEGER,
      n_bars INTEGER DEFAULT 0, n_rounds INTEGER DEFAULT 0, first_round INTEGER, last_round INTEGER,
      first_calc_ts INTEGER, updated_at TEXT, PRIMARY KEY(market, session_day, symbol));
    CREATE INDEX IF NOT EXISTS ix_sig_ms ON signals(market, status);
    CREATE INDEX IF NOT EXISTS ix_sig_sym ON signals(market, symbol, sim_entry_ts);
    CREATE INDEX IF NOT EXISTS ix_evalsym ON eval_sym(market, session_day);
    CREATE TABLE IF NOT EXISTS db_read_state(
      market TEXT PRIMARY KEY, consecutive_fail INTEGER DEFAULT 0, last_fail_at TEXT,
      last_error TEXT, last_ok_at TEXT, first_ok_after_fail_at TEXT, last_mode TEXT,
      last_snapshot_at TEXT, fallback_count INTEGER DEFAULT 0, deferred_count INTEGER DEFAULT 0,
      updated_at TEXT);
    """)
    _migrate(con)
    con.commit()
    return con


# 기존 원장(연속성 유지)에 컬럼만 덧붙인다. 테이블 재작성·행 삭제 없음.
_MIGRATE = {
    "signals": [("fill_basis", "TEXT DEFAULT 'BAR_MOCK'"), ("notify_state", "TEXT"),
                # 제81차: 기원·실시간 기회 판정
                ("origin", "TEXT"), ("signal_expire_ts", "INTEGER"),
                ("actionable", "INTEGER"), ("actionable_reason", "TEXT"),
                ("late_sec", "INTEGER")],
    "exits": [("boundary", "INTEGER DEFAULT 0"), ("boundary_policy", "TEXT"),
              ("boundary_src", "TEXT"), ("exit_basis", "TEXT DEFAULT 'BAR_MOCK'"),
              ("origin", "TEXT")],
    "ticks": [("origin", "TEXT"), ("n_universe", "INTEGER"), ("n_queried", "INTEGER"),
              ("n_eval_symbols", "INTEGER"), ("n_short_history", "INTEGER"),
              ("n_load_none", "INTEGER"), ("load_ms", "REAL"), ("listing_ms", "REAL"),
              ("since_ts", "INTEGER"), ("scan_status", "TEXT"), ("lookback_hours", "REAL"),
              ("n_late", "INTEGER"), ("floor_applied", "INTEGER")],
}


def _migrate(con):
    for table, cols in _MIGRATE.items():
        have = {r[1] for r in con.execute(f"PRAGMA table_info({table})")}
        for name, decl in cols:
            if name not in have:
                con.execute(f"ALTER TABLE {table} ADD COLUMN {name} {decl}")


def now_kst_str():
    return datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S")


# ───────────────────────────────────────── 시장 접속/로드 (P82-READPATH-V1, 2026-11-26)
# GPT #17871 최우선 지시 반영.
#  · 원본 라이브 DB 는 **일반 읽기 전용(mode=ro)** 으로만 연다. 수집 중인 DB 에 immutable=1 금지.
#    2026-12-03 DOT01 예외: `-wal` 이 없거나 0바이트인(체크포인트 완료) 상태에서 `-shm` 을 만들 수 없는
#    읽기전용 샌드박스일 때만 immutable 폴백을 쓴다. `-wal` 에 프레임이 남아 있으면 폴백 금지(fail-closed).
#  · 일시 오류(CANTOPEN "unable to open database file"·"database is locked")는 회차 예산 안에서
#    **최대 1회**만 재시도한다(총 2회 시도).
#  · 그래도 안 되면 **생성 완료·최신성이 검증된 고정 스냅숏**만 폴백으로 쓴다.
#    ② 수집기가 게시한 복제본(<db>.replica.db + manifest, 신선도·게이트 검증)
#    ③ 우리 state/ 에 backup() 으로 **완결 생성**한 스냅숏(TTL 안, 생성 기록 있음)
#    immutable=1 은 이 고정 스냅숏에만 쓴다(라이브 DB 에는 절대 쓰지 않는다).
#  · 쓸 수 있는 스냅숏이 없으면 DBReadError → 'DB 읽기 실패·검증 이월'
#    (원장 커서·스캔 위치를 건드리지 않으므로 마지막 확정 위치에서 그대로 재개된다).
READ_ATTEMPTS = 2            # mode=ro: 최초 1회 + 일시 오류 1회 재시도
READ_BACKOFF_S = 0.35
SNAP_TTL_S = 900.0           # 완결 스냅숏 재사용 상한(15분). 넘으면 새로 만든다
SNAP_BUDGET_S = 26.0         # backup() 스냅숏 시간 상한(회차 예산 안에서 더 줄인다)
SNAP_MIN_REMAIN_S = 6.0      # 남은 예산이 이보다 적으면 스냅숏을 새로 시작하지 않는다
SNAP_RATE_BPS = 15.0e6       # 스냅숏 생성 속도 실측 기본값(한 번 생성하면 그 실측을 쓴다)
SNAP_FAIL_COOLDOWN_S = 1800.0  # 생성 실패 뒤 재시도 간격 — 같은 회차 예산을 반복해 태우지 않는다
REPLICA_MAX_AGE_S = 1800.0   # 게시 복제본 허용 나이(수집 주기 5분 + 여유)
DB_FAIL_ALARM_AFTER = 3      # 같은 시장 연속 이월이 이만큼이면 기존 장애 경보(exit 2) 유지

_READ_STATE_DIR = None       # tick() 이 자기 state/ 로 설정(스냅숏·로그는 여기에만 쓴다)
_ROUND_DEADLINE = None       # 이번 회차 전체 마감(스냅숏 생성은 시장 몫이 아니라 회차 예산을 본다)
_DB_READ = {}                # market -> 이번 회차 읽기 경로 진단


class DBReadError(sqlite3.OperationalError):
    """어떤 읽기 경로(원본 ro·게시 복제본·완결 스냅숏)도 이번 회차에 쓸 수 없었다."""

    def __init__(self, msg, market=None, attempts=None, diag=None):
        super().__init__(msg)
        self.market = market
        self.attempts = list(attempts or [])
        self.diag = dict(diag or {})


class _SnapTimeout(sqlite3.OperationalError):
    """backup() 스냅숏이 시간 상한을 넘었다 — 부분 파일을 남기지 않고 중단한다."""


def _errinfo(exc):
    """SQLite 오류를 확장코드까지 남긴다(CANTOPEN 과 BUSY 를 구분하는 유일한 근거)."""
    return dict(type=type(exc).__name__, msg=str(exc)[:180],
                code=getattr(exc, "sqlite_errorcode", None),
                name=getattr(exc, "sqlite_errorname", None))


def _path_state(p):
    try:
        st = os.stat(p)
        return dict(exists=True, bytes=int(st.st_size), mtime=int(st.st_mtime),
                    readable=os.access(p, os.R_OK), writable=os.access(p, os.W_OK))
    except OSError as e:
        return dict(exists=False, errno=e.errno, readable=False, writable=False)


def _fs_diag(db):
    """파일 열기 실패 시 **경로 접근 상태**를 그대로 남긴다(원인 구분용)."""
    import tempfile
    d = os.path.dirname(db) or "."
    tmp = tempfile.gettempdir()
    try:
        nfd = len(os.listdir("/proc/self/fd"))
    except OSError:
        nfd = None
    return dict(db=_path_state(db), wal=_path_state(db + "-wal"), shm=_path_state(db + "-shm"),
                dir=_path_state(d), dir_writable=os.access(d, os.W_OK),
                tmp_dir=tmp, tmp_writable=os.access(tmp, os.W_OK), open_fds=nfd,
                uid=os.getuid(), pid=os.getpid())


def _remaining(deadline):
    return None if deadline is None else max(0.0, float(deadline) - time.time())


class _RoConn(sqlite3.Connection):
    """속성을 붙일 수 있는 연결 — `sqlite3.Connection` 은 C 형이라 `__dict__` 가 없어
    `conn._p82_immutable = True` 가 **AttributeError** 로 터진다(2026-12-03 실측)."""


def _open_live(db, timeout=6.0):
    """원본 라이브 DB — 일반 읽기 전용. connect 은 지연 실행이라 **첫 조회까지** 확인한다.

    2026-12-03 DOT01 (WAL 전환 대비): 1분봉 DB 가 WAL 이면, 예약 check 샌드박스는 자기 state/ 밖이
    읽기전용이라 `-shm` 을 만들 수 없다. 그래서 **정상 종료 직후**(-wal/-shm 삭제 = 장 마감 후 100%,
    장중 회차 사이 대부분)에는 `attempt to write a readonly database` 로 첫 조회가 실패한다.
    **`-wal` 이 깨끗(없음/0바이트)할 때만** immutable=1 로 폴백한다 — 그 상태는 체크포인트가 끝나
    파일만으로 완전하다. `-wal` 에 프레임이 남아 있으면(크래시·미체크포인트) immutable 은 그 프레임을
    무시해 **오래된 값**을 읽으므로 폴백하지 않고 예외를 그대로 올린다(fail-closed).
    """
    conn = None
    try:
        conn = sqlite3.connect("file:%s?mode=ro" % db, uri=True, timeout=timeout, factory=_RoConn)
        conn.execute("PRAGMA query_only=ON")
        conn.execute("SELECT count(*) FROM sqlite_master").fetchone()
        return conn
    except sqlite3.Error as exc:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
        low = str(exc).lower()
        if not _clean_wal(db) or ("unable to open" not in low and "readonly" not in low):
            raise
        conn = sqlite3.connect("file:%s?mode=ro&immutable=1" % db, uri=True, timeout=timeout,
                               factory=_RoConn)
        conn.execute("PRAGMA query_only=ON")
        conn.execute("SELECT count(*) FROM sqlite_master").fetchone()
        conn._p82_immutable = True          # 고정 파일에만 쓰는 표시(_open_fixed 와 같은 의미)
        conn._wal_immutable_fallback = True  # -wal 이 없어(체크포인트 완료) immutable 로 연 연결
        return conn


def _clean_wal(db):
    """`-wal` 이 없거나 0바이트 = 체크포인트 완료(파일만으로 완전) 상태."""
    try:
        st = os.stat(str(db) + "-wal")
    except OSError:
        return True
    return int(st.st_size) == 0


def _db_watermark(conn):
    """신선도 표본 — 단일 시장 PK 조회라 전체 스캔이 아니다(전체 MAX 는 11초 걸린다)."""
    for m in ("KRW-BTC", "KRW-ETH"):
        try:
            r = conn.execute("SELECT MAX(ts_utc) FROM candles_1m WHERE market=?", (m,)).fetchone()
        except sqlite3.Error:
            return None, None
        if r and r[0]:
            try:
                return int(datetime.strptime(str(r[0])[:19], "%Y-%m-%dT%H:%M:%S")
                           .replace(tzinfo=timezone.utc).timestamp()), m
            except ValueError:
                return None, m
    try:
        r = conn.execute("SELECT MAX(last_fetched_at) FROM fetch_log").fetchone()
        return None, (r[0] if r else None)
    except sqlite3.Error:
        return None, None


def _snap_paths(db, state_dir):
    stem = os.path.splitext(os.path.basename(db))[0]
    d = os.path.join(state_dir or _READ_STATE_DIR or ".", "db_snapshots")
    return d, os.path.join(d, stem + ".snapshot.db"), os.path.join(d, stem + ".snapshot.json")


def _build_snapshot(db, state_dir, budget_s):
    """backup() 로 **한 시점**의 사본을 만들어 tmp→fsync→replace 로 승격한다.

    파일 복사가 아니므로 writer 와 겹쳐도 일관된 사본이 나온다. 완결(승격)된 파일만
    폴백으로 쓰고, 부분 파일(.building)은 어떤 경로에서도 남기지 않는다.
    """
    d, dst, sidecar = _snap_paths(db, state_dir)
    os.makedirs(d, exist_ok=True)
    tmp = dst[:-3] + ".building"
    for suf in ("", "-wal", "-shm", "-journal"):
        try:
            os.unlink(tmp + suf)
        except OSError:
            pass
    t0, promoted = time.monotonic(), False
    deadline = t0 + max(1.0, float(budget_s))
    copied = [0]
    src = tgt = None
    try:
        src = _open_live(db, timeout=3.0)   # 원본이 안 열리면(깨끗한 WAL 한정 immutable 폴백) 같은 연결로 사본을 뜬다
        tgt = sqlite3.connect(tmp)
        tgt.execute("PRAGMA synchronous=FULL")
        ps = int(tgt.execute("PRAGMA page_size").fetchone()[0] or 4096)

        def _prog(_st, _rem, _tot):
            copied[0] = max(0, int(_tot) - int(_rem)) * ps
            if time.monotonic() > deadline:
                raise _SnapTimeout("snapshot_deadline_exceeded")
            return 0

        src.backup(tgt, pages=256, progress=_prog, sleep=0.02)
        try:
            tgt.execute("PRAGMA journal_mode=DELETE")
        except sqlite3.Error:
            pass
        tgt.execute("SELECT count(*) FROM sqlite_master").fetchone()
        tgt.close()
        tgt = None
        fd = os.open(tmp, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(tmp, dst)
        promoted = True
    finally:
        for c in (tgt, src):
            try:
                if c is not None:
                    c.close()
            except Exception:
                pass
        if not promoted:
            for suf in ("", "-wal", "-shm", "-journal"):
                try:
                    os.unlink(tmp + suf)
                except OSError:
                    pass
    sec = round(time.monotonic() - t0, 3)
    meta = dict(built_at=int(time.time()), built_at_kst=now_kst_str(), source=db,
                seconds=sec, builder="P82-READPATH-V1", status="ok" if promoted else "failed",
                bytes=(os.path.getsize(dst) if promoted else copied[0]))
    if not promoted:
        meta["failed_at"] = int(time.time())
    try:
        with open(sidecar + ".tmp", "w", encoding="utf-8") as fh:
            json.dump(meta, fh, ensure_ascii=False)
        os.replace(sidecar + ".tmp", sidecar)
    except OSError:
        pass
    return dst, meta


def _estimate_snapshot_sec(db, state_dir):
    """스냅숏 생성 소요 추정 — 지난 생성 실측(바이트/초)이 있으면 그걸 쓴다.

    실측(2026-11-26): kr_1m.db 276MB 30.4초, us_1m.db 365MB 14.7초. 예산보다 오래 걸릴
    생성은 시작하지 않는다(회차 예산을 통째로 태우는 10초 타임아웃을 피한다).
    """
    d, dst, sidecar = _snap_paths(db, state_dir)
    try:
        size = os.path.getsize(db)
    except OSError:
        return 0.0
    rate = SNAP_RATE_BPS
    try:
        with open(sidecar, encoding="utf-8") as fh:
            m = json.load(fh)
        prev_bytes = os.path.getsize(dst)
        sec = float(m.get("seconds") or 0)
        if sec > 0.5 and prev_bytes > 0:
            rate = prev_bytes / sec
    except (OSError, ValueError):
        pass
    return size / max(rate, 1.0e6)


def _open_snapshot(db, market, state_dir, deadline):
    """완결·최신 스냅숏만 연다. 없으면 예산 안에서 새로 만들고, 예산이 모자라면 포기한다."""
    d, dst, sidecar = _snap_paths(db, state_dir)
    meta = None
    try:
        with open(sidecar, encoding="utf-8") as fh:
            meta = json.load(fh)
    except (OSError, ValueError):
        meta = None
    if meta and meta.get("status") == "failed":
        age_f = time.time() - float(meta.get("failed_at") or 0)
        if age_f < SNAP_FAIL_COOLDOWN_S:
            raise sqlite3.OperationalError("snapshot_skipped:recent_failure(%.0fs)" % age_f)
    if os.path.exists(dst):
        age = (time.time() - os.stat(dst).st_mtime) if os.path.exists(dst) else None
        complete = bool(meta) and meta.get("builder") == "P82-READPATH-V1" and age is not None \
            and meta.get("status") != "failed"
        if complete and age <= SNAP_TTL_S:
            conn = _open_fixed(dst, timeout=6.0)
            wm, wm_sym = _db_watermark(conn)
            return conn, dict(mode="snapshot_cached", path=dst, snapshot_at=meta.get("built_at"),
                              snapshot_sec=meta.get("seconds"), age_s=round(age, 1),
                              verified="complete+ttl", watermark=wm, watermark_sym=wm_sym)
    rem = _remaining(deadline)
    if rem is not None and rem < SNAP_MIN_REMAIN_S:
        raise sqlite3.OperationalError("snapshot_skipped:budget(remain=%.1fs)" % rem)
    budget = SNAP_BUDGET_S if rem is None else min(SNAP_BUDGET_S, max(1.0, rem - 2.0))
    est = _estimate_snapshot_sec(db, state_dir)
    if est > budget:
        raise sqlite3.OperationalError("snapshot_skipped:estimate=%.1fs>budget=%.1fs" % (est, budget))
    dst2, meta2 = _build_snapshot(db, state_dir, budget)
    conn = _open_fixed(dst2, timeout=6.0)
    wm, wm_sym = _db_watermark(conn)
    return conn, dict(mode="snapshot_backup", path=dst2, snapshot_at=meta2.get("built_at"),
                      snapshot_sec=meta2.get("seconds"), age_s=0.0, verified="just_built",
                      watermark=wm, watermark_sym=wm_sym)


def _open_fixed(path, timeout=6.0):
    """**고정 스냅숏**(복제본·완결 스냅숏) 전용 개방. 읽는 동안 바뀌지 않는 파일이다.

    복제본은 os.replace 로 교체되므로 열린 fd 의 inode 는 바뀌지 않는다. mode=ro 가
    실패할 때만 immutable=1 을 쓰고, 라이브 DB 에는 이 함수를 절대 쓰지 않는다.
    """
    try:
        return _open_live(path, timeout=timeout)
    except sqlite3.Error:
        conn = sqlite3.connect("file:%s?mode=ro&immutable=1" % path, uri=True, timeout=timeout,
                               factory=_RoConn)
        conn.execute("PRAGMA query_only=ON")
        conn.execute("SELECT count(*) FROM sqlite_master").fetchone()
        conn._p82_immutable = True
        return conn


def _open_replica(db, market, now_ts=None):
    """수집기가 게시한 완성 복제본 — manifest 로 생성 완료·최신성·게이트를 검증한 뒤 연다.

    경로 규약은 research/wal_replica.py 와 같다: 복제본 `<stem>.replica.db`,
    manifest `<db name>.replica.json`.
    """
    stem, d = os.path.splitext(db)
    rep, man = stem + ".replica.db", db + ".replica.json"
    if not (os.path.exists(rep) and os.path.exists(man)):
        raise sqlite3.OperationalError("replica_reject:file_or_manifest_missing")
    with open(man, encoding="utf-8") as fh:
        m = json.load(fh)
    if m.get("status") != "ok":
        raise sqlite3.OperationalError("replica_reject:status=%s" % m.get("status"))
    gate = (m.get("cutoff_gate") or {}).get("state")
    if gate != "open":
        raise sqlite3.OperationalError("replica_reject:gate=%s" % gate)
    gen = str(m.get("generated_at") or "")[:19]
    try:
        gen_ts = int(datetime.strptime(gen, "%Y-%m-%dT%H:%M:%S")
                     .replace(tzinfo=KST).timestamp())
    except ValueError:
        raise sqlite3.OperationalError("replica_reject:generated_at=%r" % gen)
    age = (time.time() if now_ts is None else float(now_ts)) - gen_ts
    if age > REPLICA_MAX_AGE_S:
        raise sqlite3.OperationalError("replica_reject:age=%.0fs" % age)
    if not os.path.exists(rep):
        raise sqlite3.OperationalError("replica_reject:file_missing")
    if abs(os.stat(rep).st_mtime - gen_ts) > 900:
        raise sqlite3.OperationalError("replica_reject:file_manifest_mismatch")
    conn = _open_fixed(rep, timeout=6.0)
    wm = (m.get("watermark") or {}).get("max_ts")
    wm_ts = None
    if wm:
        try:
            wm_ts = int(datetime.strptime(str(wm)[:19], "%Y-%m-%dT%H:%M:%S")
                        .replace(tzinfo=timezone.utc).timestamp())
        except ValueError:
            wm_ts = None
    return conn, dict(mode="replica_ro", path=rep, snapshot_at=gen_ts, age_s=round(age, 1),
                      verified="manifest_ok+gate_open", watermark=wm_ts,
                      watermark_raw=wm, journal_mode=(m.get("replica") or {}).get("journal_mode"),
                      immutable=bool(getattr(conn, "_p82_immutable", False)))


def open_source(db, market=None, state_dir=None, deadline=None, snap_deadline=None, now_ts=None):
    """(conn, info) — ①원본 mode=ro(+1회 재시도) → ②게시 복제본 → ③완결 스냅숏.

    라이브 DB 에 immutable 을 쓰지 않는다. 셋 다 실패하면 DBReadError(검증 이월).
    재시도는 이 시장의 몫(deadline) 안에서, 스냅숏 생성은 회차 전체(snap_deadline) 안에서 한다.
    """
    attempts = []
    diag = {}
    for i in range(READ_ATTEMPTS):
        try:
            conn = _open_live(db)
            wm, wm_sym = _db_watermark(conn)
            info = dict(mode="source_ro", path=db, tries=i + 1, fallback=False,
                        snapshot_at=None, watermark=wm, watermark_sym=wm_sym, attempts=attempts,
                        immutable=bool(getattr(conn, "_wal_immutable_fallback", False)))
            _DB_READ[market or db] = info
            return conn, info
        except sqlite3.Error as exc:
            attempts.append(dict(route="source_ro", try_no=i + 1, **_errinfo(exc)))
            diag = _fs_diag(db)
            if i + 1 < READ_ATTEMPTS:
                rem = _remaining(deadline)
                if rem is not None and rem < READ_BACKOFF_S + 2.0:
                    break          # 예산이 없으면 재시도도 하지 않는다
                time.sleep(READ_BACKOFF_S)
    for route, fn in (("replica", lambda: _open_replica(db, market, now_ts)),
                      ("snapshot", lambda: _open_snapshot(db, market, state_dir,
                                                          snap_deadline or deadline))):
        try:
            conn, info = fn()
            info.update(fallback=True, attempts=attempts, diag=diag)
            _DB_READ[market or db] = info
            return conn, info
        except sqlite3.Error as exc:
            attempts.append(dict(route=route, **_errinfo(exc)))
        except OSError as exc:
            attempts.append(dict(route=route, type=type(exc).__name__, msg=str(exc)[:160],
                                 code=None, name=None))
    _DB_READ[market or db] = dict(mode="failed", fallback=True, attempts=attempts, diag=diag)
    raise DBReadError("no_usable_source:market=%s:attempts=%s" % (market, attempts[-3:]),
                      market=market, attempts=attempts, diag=diag)


_DAYCACHE = {}


def log_db_read(market, info, now_ts):
    """읽기 경로·폴백·스냅샷 시각을 state/db_read.log 에 남긴다(증거 수집용, 400줄 유지)."""
    d = _READ_STATE_DIR or "."
    p = os.path.join(d, "db_read.log")
    rec = dict(at=now_kst_str(), ts=int(now_ts), market=market,
               mode=info.get("mode"), fallback=info.get("fallback", False),
               snapshot_at=info.get("snapshot_at"), age_s=info.get("age_s"),
               watermark=info.get("watermark"), immutable=info.get("immutable", False),
               tries=info.get("tries"), attempts=info.get("attempts") or [])
    try:
        with open(p, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
        if os.stat(p).st_size > 200000:
            with open(p, encoding="utf-8", errors="replace") as fh:
                lines = fh.readlines()[-400:]
            with open(p + ".tmp", "w", encoding="utf-8") as fh:
                fh.writelines(lines)
            os.replace(p + ".tmp", p)
    except OSError:
        pass


def record_db_ok(con, market, info, now_ts, dry_run=False):
    """정상 읽기 1회 — 연속 실패를 풀고, **이월 뒤 첫 정상 회차**를 기록한다."""
    log_db_read(market, info, now_ts)
    if dry_run:
        return
    row = con.execute("SELECT consecutive_fail FROM db_read_state WHERE market=?",
                      (market,)).fetchone()
    prev = int(row[0] or 0) if row else 0
    now_s = now_kst_str()
    first_ok = now_s if prev > 0 else None
    fb = 1 if info.get("fallback") else 0
    snap_at = str(info.get("snapshot_at")) if info.get("snapshot_at") else None
    con.execute(
        "INSERT INTO db_read_state(market,consecutive_fail,last_ok_at,first_ok_after_fail_at,"
        "last_mode,last_snapshot_at,fallback_count,deferred_count,updated_at) "
        "VALUES(?,0,?,?,?,?,?,0,?) ON CONFLICT(market) DO UPDATE SET "
        "consecutive_fail=0, last_ok_at=excluded.last_ok_at, "
        "first_ok_after_fail_at=COALESCE(excluded.first_ok_after_fail_at, db_read_state.first_ok_after_fail_at), "
        "last_mode=excluded.last_mode, "
        "last_snapshot_at=COALESCE(excluded.last_snapshot_at, db_read_state.last_snapshot_at), "
        "fallback_count=COALESCE(db_read_state.fallback_count,0)+excluded.fallback_count, "
        "updated_at=excluded.updated_at",
        (market, now_s, first_ok, info.get("mode"), snap_at, fb, now_s))
    con.commit()


def record_db_deferred(con, market, exc, now_ts, dry_run=False):
    """'DB 읽기 실패·검증 이월' 1건 — 커서·스캔 위치를 건드리지 않으므로 다음 회차가
    마지막 확정 위치에서 그대로 재개한다. 같은 시장 연속 이월이 DB_FAIL_ALARM_AFTER 회에
    도달하면 기존 장애 경보(exit 2)로 올린다."""
    row = con.execute("SELECT consecutive_fail FROM db_read_state WHERE market=?",
                      (market,)).fetchone()
    n = (int(row[0] or 0) if row else 0) + 1
    alarm = n >= DB_FAIL_ALARM_AFTER
    cur = con.execute("SELECT MIN(last_bar_ts) FROM cursors WHERE market=?", (market,)).fetchone()[0]
    nx = con.execute("SELECT next_index FROM scan_state WHERE market=?", (market,)).fetchone()
    nxt = int(nx[0]) if nx and nx[0] is not None else None
    att = (exc.attempts or [])[-1] if getattr(exc, "attempts", None) else {}
    dg = getattr(exc, "diag", {}) or {}
    compact = {k: dg.get(k) for k in ("db", "wal", "shm", "dir_writable", "tmp_writable",
                                     "open_fds", "uid") if k in dg}
    note = "db_read_deferred:consec=%d:last=%s:cursor=%s:next_idx=%s" % (
        n, (att.get("name") or att.get("type") or "?"), cur, nxt)
    tick_id = "tk-%s-%d-DEF%d" % (market, int(now_ts), n)
    rec = dict(tick_id=tick_id, market=market, round_no=-1, mode=MARKET_MODE[market],
               session_state=session_state(market, now_ts), scan_status="DB_READ_DEFERRED",
               consecutive_fail=n, note=note,
               db_read=dict(state="deferred", attempts=getattr(exc, "attempts", [])[-3:],
                            fs=compact),
               resume=dict(cursor=cur, next_index=nxt), at=now_kst_str())
    if alarm:
        rec["error"] = "DB_READ_DEFERRED:consec=%d" % n
        rec["note"] = note + ":alarm"
    if not dry_run:
        con.execute("INSERT OR REPLACE INTO ticks(tick_id,run_at,market,round_no,mode,session_state,"
                    "errors,note,scan_status,cursor_before) VALUES(?,?,?,?,?,?,?,?,?,?)",
                    (tick_id, now_kst_str(), market, -1, MARKET_MODE[market], rec["session_state"],
                     rec.get("error") or "", rec["note"][:800], "DB_READ_DEFERRED", cur))
        con.execute("INSERT INTO db_read_state(market,consecutive_fail,last_fail_at,last_error,"
                    "deferred_count,updated_at) VALUES(?,?,?,?,1,?) ON CONFLICT(market) DO UPDATE SET "
                    "consecutive_fail=excluded.consecutive_fail, last_fail_at=excluded.last_fail_at, "
                    "last_error=excluded.last_error, "
                    "deferred_count=COALESCE(db_read_state.deferred_count,0)+1, "
                    "updated_at=excluded.updated_at",
                    (market, n, now_kst_str(), (att.get("msg") or "")[:300], now_kst_str()))
        con.commit()
    return rec


def fast_ts(v, kind):
    """'YYYY-MM-DD HH:MM:SS'(UTC) → epoch. strptime(6µs) 대신 날짜부 캐시(0.4µs)."""
    if kind == "int":
        return int(v)
    s = str(v)
    d = s[:10]
    b = _DAYCACHE.get(d)
    if b is None:
        b = int(datetime(int(d[0:4]), int(d[5:7]), int(d[8:10]), tzinfo=timezone.utc).timestamp())
        _DAYCACHE[d] = b
    return b + int(s[11:13]) * 3600 + int(s[14:16]) * 60 + int(s[17:19])


def day_bounds(market, ts):
    off = C.MARKETS[market]["offset"]
    day = (int(ts) + off) // 86400
    start = day * 86400 - off
    if market == "KR":
        return start + 540 * 60, start + 930 * 60
    if market == "US":
        return start + 570 * 60, start + 960 * 60
    return start, start + 86400


def session_state(market, ts):
    if market == "UP":
        return "OPEN_24H"
    ds, de = day_bounds(market, ts)
    if ds <= ts < de:
        return "IN_SESSION"
    if ts < ds:
        return "PRE_SESSION"
    return "CLOSED"


def _arrays(rows, kind):
    ts = np.fromiter((fast_ts(r[0], kind) for r in rows), dtype=np.int64, count=len(rows))
    o = np.array([r[1] for r in rows], dtype=np.float64)
    h = np.array([r[2] for r in rows], dtype=np.float64)
    l = np.array([r[3] for r in rows], dtype=np.float64)
    c = np.array([r[4] for r in rows], dtype=np.float64)
    v = np.array([r[5] for r in rows], dtype=np.float64)
    order = np.argsort(ts, kind="stable")
    return ts[order], o[order], h[order], l[order], c[order], v[order]


def _session_filtered(ts, o, h, l, c, v, market, mode):
    sm, mins = C.session_mask(ts, market, mode)
    ts, o, h, l, c, v = ts[sm], o[sm], h[sm], l[sm], c[sm], v[sm]
    return ts, o, h, l, c, v, mins[sm]


def probe_recent_symbols(con, market, now_ts, n=PROBE_SYMBOLS):
    """시장 소급 시작을 재는 표본 종목(최근 봉 영수증이 있는 종목 중)."""
    key = "market" if market == "UP" else "symbol"
    try:
        rows = [r[0] for r in con.execute(
            f"SELECT {key} FROM bar_receipts WHERE received_at>=? GROUP BY {key} LIMIT ?",
            (int(now_ts) - 3600, int(n)))]
        if rows:
            return rows
    except sqlite3.Error:
        pass
    try:
        return [r[0] for r in con.execute(
            f"SELECT {key} FROM bar_receipts GROUP BY {key} LIMIT ?", (int(n),))]
    except sqlite3.Error:
        return []


def session_lookback_window(con, market, mode, now_ts):
    """직전 유효 거래 세션까지 거슬러 **최소 이력(MIN_HIST+2)을 채우는 세션 시작**을 돌려준다.

    고정 26시간 창으로는 월요일·연휴 다음 날 직전 세션이 창 밖으로 나가 정규장 봉이
    MIN_HIST 에 못 미친다(US 실측 61~73봉). 표본 종목을 최대 14일까지 조회해 정규장 봉을
    뒤에서부터 세어 242봉이 차는 세션의 첫 봉 시각을 구한다.

    두 단계로 준다:
      light — 표본 중 **가장 얕은**(유동성 높은) 요구: 대부분 종목을 이 창으로 처리(빠름)
      deep  — 표본 중 **가장 깊은** 요구: light 로 이력이 모자란 스파스 종목만 한 번 더 조회
    KR 은 봉이 성긴 종목이 많아(실측 56~117봉/일) 단일 창으로는 30% 가 잘린다. 두 단계면
    유동성 종목은 2세션만 읽고(빠름), 스파스 종목만 깊게 읽어 커버리지를 지킨다.
    """
    need = C.MIN_HIST + 2
    fallback = int(now_ts) - 26 * 3600
    reqs = []
    for sym in probe_recent_symbols(con, market, now_ts):
        got = symbol_bars(con, market, sym, since=int(now_ts) - LOOKBACK_MAX_DAYS * 86400,
                          cap=None, upto=now_ts)
        if got is None:
            continue
        ts_f = _session_filtered(*got, market, mode)[0]
        if ts_f.size < need:
            continue
        days = C.day_index(ts_f, market)
        # 뒤에서부터 세션일별 봉 수를 누적해 242봉이 차는 세션의 첫 봉을 찾는다.
        start_ts = int(ts_f[0])
        cnt = 0
        cur_day = int(days[-1])
        for k in range(ts_f.size - 1, -1, -1):
            if int(days[k]) != cur_day:
                if cnt >= need:
                    break
                cur_day = int(days[k])
            cnt += 1
            start_ts = int(ts_f[k])
        reqs.append(start_ts)
    if not reqs:
        return fallback, fallback, 26.0 / 24.0, "fallback_26h"
    light = max(reqs)
    deep = min(reqs)
    if light > fallback and deep <= fallback:
        # light 가 26시간보다 최근이면 그대로 쓰고(정상일), 아니면 26시간을 상한으로 둔다
        light = min(light, int(now_ts) - 3600)
    return min(fallback, light), min(fallback, deep), round((int(now_ts) - min(fallback, deep)) / 86400.0, 3), "probe"


def symbol_bars(con, market, sym, since=None, cap=None, upto=None):
    """한 종목 봉(시각 범위 조회). ORDER BY ts DESC LIMIT 은 인덱스 역방향+랜덤조회로
    100배 느리므로(UP 실측 76ms 대 범위조회 0.6ms) **범위 조회**만 쓴다.

    UP의 ts_utc TEXT는 '2026-11-23 10:00:00'과 '2026-11-23T10:00:00' **두 형식이 섞여**
    있으므로 문자열 대소비교로 상·하한을 잡으면 하루가 통째로 잘린다(실측 사고).
    그래서 TEXT는 **날짜 경계로만** SQL 필터하고 경계는 파싱 후 수치로 정확히 자른다.
    """
    cfg = C.MARKETS[market]
    key = cfg["key"]
    if since is None:
        since = int(time.time()) - 72 * 3600
    since = int(since)
    if cfg["ts_kind"] == "text":
        d0 = datetime.fromtimestamp(since, timezone.utc).strftime("%Y-%m-%d 00:00:00")
        d1 = datetime.fromtimestamp((since if upto is None else int(upto)) + 86400,
                                   timezone.utc).strftime("%Y-%m-%d 00:00:00")
        rows = con.execute(
            f"SELECT ts_utc,open,high,low,close,volume FROM candles_1m "
            f"WHERE {key}=? AND ts_utc>=? AND ts_utc<? ORDER BY ts_utc", (sym, d0, d1)).fetchall()
    else:
        rows = con.execute(f"SELECT ts_utc,open,high,low,close,volume FROM candles_1m "
                           f"WHERE {key}=? AND ts_utc>=?" + (" AND ts_utc<=?" if upto is not None else "")
                           + " ORDER BY ts_utc",
                           (sym, since) if upto is None else (sym, since, int(upto))).fetchall()
    if len(rows) < 2:
        return None
    out = _arrays(rows, cfg["ts_kind"])
    ts = out[0]
    m = ts >= since
    if upto is not None:
        m &= ts <= int(upto)
    if not m.all():
        out = tuple(a[m] for a in out)
        if out[0].size < 2:
            return None
    if cap is not None and out[0].size > cap:
        out = tuple(a[-cap:] for a in out)
    return out


def symbol_receipts(con, market, sym, since, until=None, recv_until=None):
    """봉별 수신 영수증. recv_until 은 **수신 시각** 상한이다(당시 미수신 봉 차단)."""
    cfg = C.MARKETS[market]
    key = "market" if market == "UP" else "symbol"
    q = f"SELECT bar_ts,received_at FROM bar_receipts WHERE {key}=? AND bar_ts>=?"
    args = [sym, int(since)]
    if until is not None:
        q += " AND bar_ts<=?"
        args.append(int(until))
    if recv_until is not None:
        q += " AND received_at<=?"
        args.append(int(recv_until))
    return {int(r[0]): int(r[1]) for r in con.execute(q, tuple(args))}


def list_symbols(con, market):
    cfg = C.MARKETS[market]
    try:
        rows = [r[0] for r in con.execute(
            f"SELECT {cfg['key']} FROM fetch_log WHERE {cfg['key']} IS NOT NULL")]
        if len(rows) >= 20:
            return sorted(rows)
    except sqlite3.Error:
        pass
    return sorted(r[0] for r in con.execute(f"SELECT DISTINCT {cfg['key']} FROM candles_1m"))


def market_last_bar_by_day(store, market):
    """거래일별 시장 전체 마지막 봉 시각(조기폐장 관측용)."""
    out = {}
    for d in store.values():
        for t, dy in zip(d["ts"], d["days"]):
            k = int(dy)
            if t > out.get(k, 0):
                out[k] = int(t)
    return out


def last_bar_map(con, market):
    """종목별 마지막 봉 시각(1회 GROUP BY 스캔, 0.3~0.5초). 활성 종목 사전 필터용."""
    cfg = C.MARKETS[market]
    out = {}
    for r in con.execute(f"SELECT {cfg['key']}, MAX(ts_utc) FROM candles_1m GROUP BY {cfg['key']}"):
        out[r[0]] = fast_ts(r[1], cfg["ts_kind"]) if r[1] is not None else 0
    return out


def market_scan_possible(market, now_ts):
    """지금 새 봉 스캔이 의미 있는가(시장 수준 게이트). 휴장 중에는 종목 조회를 아예 하지 않는다."""
    if market == "UP":
        return True, "OPEN_24H"
    ds, de = day_bounds(market, now_ts)
    if ds <= now_ts < de:
        return True, "IN_SESSION"
    if now_ts < ds:
        last_end = de - 86400
        state = "PRE_SESSION"
    else:
        last_end = de
        state = "CLOSED"
    return (now_ts - last_end <= MAX_SCAN_DELAY), state


def load_bundle(market, mode, now_ts, symbols=None, fresh=True, deadline=None, active_sec=600,
                start_index=0, min_progress=MIN_PROGRESS_SYMBOLS, hard_deadline=None,
                since_override=None, cap_override=None):
    """시장 봉 묶음 로드(읽기 전용).

    fresh=True: ①시장 수준 세션 게이트(휴장이면 종목 조회 0) ②**봉 수신 영수증(bar_receipts,
    received_at 인덱스)**으로 최근 active_sec 안에 봉을 받은 종목만 후보로 삼는다. 영수증이
    없는 봉은 신호로 확정하지 않으므로(2-C) 이 필터는 신호를 잃지 않는다.
    deadline 까지 못 끝내면 start_index 기준 순환 순서로 끊고 next_index 를 남겨 다음 tick 이
    이어서 처리한다(중간 신호 누락 없음).
    """
    cfg = C.MARKETS[market]
    key = "market" if market == "UP" else "symbol"
    t0 = time.time()
    con, read_info = open_source(cfg["db"], market=market, state_dir=_READ_STATE_DIR,
                                 deadline=(deadline if deadline is not None
                                           else (None if hard_deadline is None
                                                 else hard_deadline - HARD_OVERSHOOT_SEC)),
                                 snap_deadline=_ROUND_DEADLINE, now_ts=now_ts)
    try:
        if fresh and symbols is None:
            ok, state = market_scan_possible(market, now_ts)
            if not ok:
                return {}, {}, dict(n_symbols=0, n_loaded=0, n_stale=0, truncated=0,
                                    n_universe=0, n_queried=0, n_load_none=0, n_short=0,
                                    listing_ms=0.0, session_state=state, gate="session_closed",
                                    db_read=read_info,
                                    next_index=0, since_ts=None, lookback_days=None,
                                    lookback_src="session_closed", load_ms=0.0, floor_applied=0)
        if symbols is not None:
            syms = list(symbols)
        elif fresh:
            # 후보 종목 목록: fetch_log(작은 표) 기반 전체 유니버스가 기본이다(UP 302·KR 3,206·US 2,213).
            # 구버전은 `received_at` 보조 인덱스 + 행마다 PK 되짚기(랜덤 조회)로 UP 328MB DB 에서
            # 첫 회차 7.7~11.7초가 걸렸고, 그 시간이 시간 배분을 다 먹으면 0종목으로 회차가 비었다
            # (제80차 6·11~21회차). 영수증 띄우기는 유니버스가 비정상적으로 클 때(<UNIVERSE_MAX_SCAN)
            # 만 쓰는 안전판으로 내려 둔다.
            syms_all = list_symbols(con, market)
            if 0 < len(syms_all) <= UNIVERSE_MAX_SCAN:
                syms = syms_all
            else:
                cand = set()
                for win in (int(active_sec), max(int(active_sec), 3600)):
                    try:
                        cand = {r[0] for r in con.execute(
                            f"SELECT {key} FROM bar_receipts WHERE bar_ts>=? GROUP BY {key}",
                            (int(now_ts) - win,))}
                    except sqlite3.Error:
                        cand = set()
                    if len(cand) >= 20:
                        break
                syms = sorted(cand) if cand else syms_all
        else:
            syms = list_symbols(con, market)
        listing_ms = (time.time() - t0) * 1000.0
        n_universe = len(syms)
        day_start = day_bounds(market, now_ts)[0]
        cap = int(cap_override or LOOKBACK[market])
        since_deep = None
        if since_override is not None:
            since = int(since_override)
            look_days, look_src = round((int(now_ts) - since) / 86400.0, 3), "override"
        elif market == "UP":
            # 24시간 시장 — 히스토리는 **굴러가는 24시간**이다. 구버전은 `당일 00:00 - 5시간` 이라
            # 자정 직후에는 창이 5시간으로 좁아져 240봉을 못 못은 종목이 대부분 탈락했다
            # (실측 01:15 로드 64/302, 24시간 창으로 196/302).
            since = int(now_ts) - 24 * 3600
            look_days, look_src = 1.0, "up_24h"
        else:
            # P81-LOOKBACK-V1: 직전 유효 거래 세션까지 거슬러 최소 이력을 확보한다(2단계 창).
            since, since_deep, look_days, look_src = session_lookback_window(con, market, mode, now_ts)
        store, rc, stale = {}, {}, 0
        n_short = n_none = n_queried = 0
        # 정산·진입용 **지정 종목** 로드는 특징을 계산하지 않는다 → 최소 이력(240봉)을 요구하면
        # 월요일·연휴 뒤에 진입봉조차 못 찾아 대기·보유가 영원히 남는다(실측: 26h 창 91봉).
        # 그래서 지정 로드만 3봉으로 낮춘다(스캔 로드는 242봉 그대로).
        min_bars = (C.MIN_HIST + 2) if symbols is None else 3
        n = len(syms)
        next_index = start_index
        floor_applied = 0
        hard = hard_deadline if hard_deadline is not None else (
            None if deadline is None else deadline + HARD_OVERSHOOT_SEC)
        order = (syms[start_index:] + syms[:start_index]) if (start_index and symbols is None) else syms
        for i, s in enumerate(order):
            over_soft = deadline is not None and time.time() > deadline
            over_hard = hard is not None and time.time() > hard
            # 진행 보장: 소프트 마감을 넘겨도 이번 회차에 최소 min_progress 종목은 처리한다
            #  (구버전은 소프트 마감만 넘기면 0종목으로 끝나 회차가 통째로 비었고 커서가 멈췄다).
            if over_soft and (len(store) >= int(min_progress) or over_hard):
                next_index = (start_index + i) % max(n, 1)
                if len(store) < int(min_progress):
                    floor_applied = 0
                break
            if over_soft:
                floor_applied = 1
            n_queried += 1
            # 세션 필터를 먼저 적용한 뒤에 자른다(cap). 구버전은 시간외 봉을 포함한 원시 봉을
            # 먼저 잘라 정규장 봉이 모자랐다.
            got = symbol_bars(con, market, s, since=since, cap=None, upto=now_ts)
            if got is None:
                n_none += 1
                continue
            ts, o, h, l, c, v = got
            ts, o, h, l, c, v, mins = _session_filtered(ts, o, h, l, c, v, market, mode)
            if ts.size > cap:
                ts, o, h, l, c, v, mins = (a[-cap:] for a in (ts, o, h, l, c, v, mins))
            if ts.size < min_bars:
                # 2단계: 스파스 종목만 깊은 창으로 한 번 더 (KR 실측: 56~117봉/일)
                if since_deep is not None and since_deep < since:
                    got2 = symbol_bars(con, market, s, since=since_deep, cap=None, upto=now_ts)
                    if got2 is not None:
                        ts2, o2, h2, l2, c2, v2 = got2
                        ts2, o2, h2, l2, c2, v2, mins2 = _session_filtered(
                            ts2, o2, h2, l2, c2, v2, market, mode)
                        if ts2.size > cap:
                            ts2, o2, h2, l2, c2, v2, mins2 = (a[-cap:] for a in (ts2, o2, h2, l2, c2, v2, mins2))
                        if ts2.size >= min_bars:
                            ts, o, h, l, c, v, mins = ts2, o2, h2, l2, c2, v2, mins2
                if ts.size < min_bars:
                    n_short += 1
                    continue
            days = C.day_index(ts, market)
            if fresh:
                if now_ts - (int(ts[-1]) + 60) > MAX_SCAN_DELAY:
                    stale += 1
                    continue
            store[s] = dict(ts=ts, o=o, h=h, l=l, c=c, v=v, mins=mins, days=days)
            since_rc = int(ts[max(0, ts.size - 120)])
            # 당시 미수신 봉 차단: 영수증은 **이번 tick 이전에** 받은 것만 인정한다.
            rc[s] = symbol_receipts(con, market, s, since_rc, recv_until=int(now_ts))
        else:
            next_index = start_index if n == 0 else (start_index + len(order)) % n
        return store, rc, dict(n_symbols=n, n_loaded=len(store), n_stale=stale, truncated=0,
                               n_universe=n_universe, n_queried=n_queried, n_load_none=n_none,
                               n_short=n_short, listing_ms=round(listing_ms, 1), gate="ok",
                               next_index=next_index, since_ts=int(since),
                               lookback_days=look_days, lookback_src=look_src,
                               floor_applied=floor_applied, db_read=read_info,
                               load_ms=round((time.time() - t0) * 1000.0, 1))
    finally:
        con.close()


# ───────────────────────────────────────────────────────────── 동결 버전
def load_version(market, version_dir=VER_DIR):
    fs = sorted(f for f in os.listdir(version_dir) if f.startswith(f"P78_{market}_") and f.endswith(".json"))
    if not fs:
        raise SystemExit(f"동결 버전 없음: {market} in {version_dir}")
    return json.load(open(f"{version_dir}/{fs[-1]}", encoding="utf-8"))


def score_one(ver, feats):
    w = np.asarray(ver["coef"], float)
    mu = np.asarray(ver["mean"], float)
    sd = np.asarray(ver["scale"], float)
    imp = np.asarray(ver["impute"], float)
    x = np.array([np.nan if feats.get(c) is None else float(feats[c]) for c in ver["features"]], float)
    z = np.where(np.isfinite(x), x, imp)
    return float(1.0 / (1.0 + math.exp(-(float(np.dot(w, (z - mu) / sd)) + float(ver.get("intercept", 0.0))))))


# ───────────────────────────────────────────────────────────── 2-A 정산
def settle_one(d, e_ts, e_px, tp_px, sl_px, now_ts, sess_end, ticks=None):
    """포지션 1건 정산. OPEN 이면 아직 확정하지 않는다(미성숙·자료 말단).
    반환: status('SETTLED'|'OPEN'), reason, exit_ts, exit_px, hold_min, obs_bars, net_pct, net_alt, ambiguous, note
         (+ boundary, boundary_src, boundary_policy — 경계 봉 판정 시)

    P80-BOUNDARY-V1: 만기(또는 세션 종료)가 1분봉 **내부**를 지르면 그 봉은 경계 봉이며,
    틱/세부 체결이 없는 한 봉 전체의 고가·저가로 TP/SL 을 확정하지 않는다(보수 평가).
    """
    ts, h, l, c = d["ts"], d["h"], d["l"], d["c"]
    e_ts = int(e_ts)
    now_ts = int(now_ts)
    # 진입 시각 e_ts 가 봉 시작과 정확히 일치하지 않을 수 있다(수신시각 종가 진입 = 중간 진입).
    # e_ts 를 포함하는 봉을 찾고, 봉 중간 진입이면 그 봉의 고저는 진입 전 움직임도 담고 있으므로
    # 그 봉은 청산 판정에서 제외한다(정직한 보수).
    j0 = int(np.searchsorted(ts, e_ts, side="right")) - 1
    if j0 < 0 or int(ts[j0]) > e_ts or e_ts >= int(ts[j0]) + 60:
        return dict(status="OPEN", reason=None, note="entry_bar_missing", obs_bars=0)
    start = j0 if e_ts == int(ts[j0]) else j0 + 1
    deadline = e_ts + MAX_HOLD_SEC
    hard_end = deadline if sess_end is None else min(deadline, int(sess_end))
    cutoff = now_ts if sess_end is None else min(now_ts, int(sess_end))
    k_last = -1
    obs = 0
    prev_close = None          # 경계 봉 직전의 완결 봉 종가(경계 보수 평가용)
    src = "ticks" if ticks else "none"
    for i in range(start, ts.size):
        t = int(ts[i])
        if t >= hard_end:
            break
        partial = (t + 60 > hard_end)          # 만기/세션종료를 걸친 봉
        if t + 60 > cutoff:
            if partial and now_ts >= hard_end:
                # 경계 봉이 아직 완성되지 않았다 → 그 분 안에서 TP/SL 이 닿았는지 알 수 없다.
                return dict(status="OPEN", reason=None, note="boundary_bar_incomplete", obs_bars=obs)
            break
        obs += 1
        k_last = i
        s_hit = float(l[i]) <= sl_px
        t_hit = float(h[i]) >= tp_px
        if not partial:
            if s_hit and t_hit:
                return dict(status="SETTLED", reason="AMBIGUOUS_ORDER", exit_ts=t + 60, exit_px=float(sl_px),
                            hold_min=(t + 60 - e_ts) / 60.0, obs_bars=obs,
                            net_pct=(float(sl_px) / e_px - 1.0) * 100.0,
                            net_alt=(float(tp_px) / e_px - 1.0) * 100.0, ambiguous=1, note="same_bar_tp_sl_sl_conservative")
            if s_hit:
                return dict(status="SETTLED", reason="SL", exit_ts=t + 60, exit_px=float(sl_px),
                            hold_min=(t + 60 - e_ts) / 60.0, obs_bars=obs,
                            net_pct=(float(sl_px) / e_px - 1.0) * 100.0, net_alt=None, ambiguous=0, note="")
            if t_hit:
                return dict(status="SETTLED", reason="TP", exit_ts=t + 60, exit_px=float(tp_px),
                            hold_min=(t + 60 - e_ts) / 60.0, obs_bars=obs,
                            net_pct=(float(tp_px) / e_px - 1.0) * 100.0, net_alt=None, ambiguous=0, note="")
            prev_close = float(c[i])
            continue
        # ── 경계 봉: 분 내부 순서 불명 → 사전 고정 보수 평가
        base = dict(obs_bars=obs, hold_min=(hard_end - e_ts) / 60.0, boundary=1,
                    boundary_src=src, boundary_policy=BOUNDARY_POLICY)
        anchor = prev_close if prev_close is not None else float(d["o"][i])
        if s_hit and t_hit:
            return dict(status="SETTLED", reason="BOUNDARY_AMBIGUOUS", exit_ts=hard_end, exit_px=float(sl_px),
                        net_pct=(float(sl_px) / e_px - 1.0) * 100.0,
                        net_alt=(float(tp_px) / e_px - 1.0) * 100.0, ambiguous=1,
                        note="boundary_tp_sl_same_bar_sl_conservative", **base)
        if s_hit:
            return dict(status="SETTLED", reason="BOUNDARY_AMBIGUOUS", exit_ts=hard_end, exit_px=float(sl_px),
                        net_pct=(float(sl_px) / e_px - 1.0) * 100.0, net_alt=None, ambiguous=1,
                        note="boundary_sl_only_sl_conservative", **base)
        if t_hit:
            # 목표가는 만기 이후에 난 것일 수 있다 → TP 확정 금지, 경계 직전 종가로 보수 확정
            return dict(status="SETTLED", reason="BOUNDARY_AMBIGUOUS", exit_ts=hard_end, exit_px=float(anchor),
                        net_pct=(float(anchor) / e_px - 1.0) * 100.0,
                        net_alt=(float(tp_px) / e_px - 1.0) * 100.0, ambiguous=1,
                        note="boundary_tp_only_prev_close_conservative", **base)
        # 아무 접촉도 없었음 → 만기 시각 종가 미관측: 경계 직전 종가로 확정
        return dict(status="SETTLED",
                    reason=("TIME" if sess_end is None else "SESSION_END"),
                    exit_ts=hard_end, exit_px=float(anchor),
                    net_pct=(float(anchor) / e_px - 1.0) * 100.0, net_alt=None, ambiguous=0,
                    note="boundary_no_touch_prev_close", **base)
    session_over = (sess_end is not None and int(sess_end) < deadline and now_ts >= int(sess_end))
    if session_over:
        if k_last < 0:
            return dict(status="OPEN", reason=None, note="no_bar_before_session_end", obs_bars=0)
        return dict(status="SETTLED", reason="SESSION_END", exit_ts=int(ts[k_last]) + 60,
                    exit_px=float(c[k_last]), hold_min=(int(ts[k_last]) + 60 - e_ts) / 60.0,
                    obs_bars=obs, net_pct=(float(c[k_last]) / e_px - 1.0) * 100.0,
                    net_alt=None, ambiguous=0, note="session_closed")
    if now_ts >= deadline:
        if k_last < 0:
            return dict(status="OPEN", reason=None, note="no_complete_bar_in_window", obs_bars=0)
        note = "" if int(ts[k_last]) + 60 >= deadline - 60 else "gap_before_deadline"
        return dict(status="SETTLED", reason="TIME", exit_ts=int(ts[k_last]) + 60,
                    exit_px=float(c[k_last]), hold_min=(int(ts[k_last]) + 60 - e_ts) / 60.0,
                    obs_bars=obs, net_pct=(float(c[k_last]) / e_px - 1.0) * 100.0,
                    net_alt=None, ambiguous=0, note=note)
    return dict(status="OPEN", reason=None, note="not_matured", obs_bars=obs)


def effective_session_end(market, entry_ts, now_ts, last_by_day):
    if market == "UP":
        return None
    ds, de = day_bounds(market, entry_ts)
    dy = C.day_index(np.array([int(entry_ts)], np.int64), market)[0]
    if int(now_ts) >= de:
        last = int(last_by_day.get(int(dy), 0))
        if last and last + 60 < de - 60:        # 조기폐장 관측(반일장)
            return last + 60
        return de
    return de


def record_exit(con, sig_id, e_px, res, cost_pct, seq):
    recomputed = (float(res["exit_px"]) / float(e_px) - 1.0) * 100.0
    # origin 승계: 생성 시 기록된 기원을 청산까지 그대로 가져간다(재계산·추정 없음).
    org = con.execute("SELECT origin FROM signals WHERE sig_id=?", (sig_id,)).fetchone()
    origin = org[0] if org else None
    con.execute(
        "INSERT OR REPLACE INTO exits(sig_id,exit_ts,exit_px,entry_px,reason,hold_min,obs_bars,"
        "net_pct,net_after_cost,recomputed_pct,net_alt_pct,ambiguous,settle_seq,settled_at,"
        "boundary,boundary_policy,boundary_src,exit_basis,origin) "
        "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (sig_id, int(res["exit_ts"]), float(res["exit_px"]), float(e_px), res["reason"],
         float(res["hold_min"]), int(res.get("obs_bars", 0)), float(res["net_pct"]),
         float(res["net_pct"]) - float(cost_pct), round(recomputed, 12),
         (None if res.get("net_alt") is None else float(res["net_alt"])),
         int(res.get("ambiguous", 0)), int(seq), now_kst_str(),
         int(res.get("boundary", 0)),
         (res.get("boundary_policy") if res.get("boundary") else None),
         (res.get("boundary_src") if res.get("boundary") else None), FILL_BASIS, origin))
    con.execute("UPDATE signals SET status='SETTLED', status_note=? WHERE sig_id=? AND status='OPEN'",
                (res.get("note") or "", sig_id))


# ───────────────────────────────────────────────────────────── tick
def ceil_minute(ts):
    ts = int(ts)
    return ts if ts % 60 == 0 else (ts // 60 + 1) * 60


def run_market(market, con, now_ts, ver, deadline, dry_run=False, loader=load_bundle,
               verbose=True, settle_only=False, origin=DEFAULT_ORIGIN):
    if origin not in ORIGINS:
        raise ValueError(f"unknown origin: {origin}")
    t0 = time.time()
    mode = MARKET_MODE[market]
    cfg = C.MARKETS[market]
    cost_pct = float(ver.get("cost_pct", cfg["cost"] * 100.0))
    round_no = (con.execute("SELECT COALESCE(MAX(round_no),0) FROM ticks WHERE market=?", (market,)).fetchone()[0] or 0) + 1
    tick_id = f"tk-{market}-{int(now_ts)}-{round_no}"
    stat = dict(tick_id=tick_id, market=market, round_no=round_no, mode=mode,
                session_state=session_state(market, now_ts),
                n_symbols=0, n_symbols_scanned=0, n_bars=0, n_pattern_candidates=0, n_scored=0,
                n_signals=0, n_blocked_receipt=0, n_blocked_cooldown=0, n_blocked_slot=0,
                n_stale_skipped=0, n_open_evaluated=0, n_settled=0, n_open_remaining=0,
                n_expired=0, n_pending=0, cursor_before=None, cursor_after=None,
                baseline_init=0, truncated=0, delayed_recovery=0, elapsed_ms=0.0,
                mock_ts=int(now_ts), errors="", note="", signals=[], origin=origin,
                n_universe=0, n_queried=0, n_eval_symbols=0, n_short_history=0,
                n_load_none=0, load_ms=0.0, listing_ms=0.0, since_ts=None, scan_status=None,
                lookback_hours=None, n_late=0, floor_applied=0)
    # ── 열린/대기 포지션 정산에 쓸 종목 봉 로드(신선도 무관)
    pos = con.execute("SELECT sig_id,symbol,sim_entry_ts,entry_px,tp_px,sl_px,calc_done_ts,"
                      "status,delayed_recovery,version FROM signals WHERE market=? AND status IN ('OPEN','PENDING_ENTRY')",
                      (market,)).fetchall()
    need = sorted({r[1] for r in pos})
    settle_store = {}
    if need:
        # 정산은 (a) 진입봉부터의 봉과 (b) 시장 전체 마지막 봉(조기폐장 관측)을 필요로 한다.
        # 진입이 휴장·주말을 건넜을 수 있어 진입 시각 -2시간까지 거슬러 읽고,
        # cap 은 세션 필터 뒤에 적용된다(세션봉 520개 = 2세션 유지).
        e_min = min(int(r[2]) for r in pos if r[2] is not None) if any(r[2] is not None for r in pos) else int(now_ts)
        settle_store, settle_rc, settle_info = loader(
            market, mode, now_ts, symbols=need, fresh=False, deadline=deadline,
            since_override=min(int(now_ts) - 26 * 3600, e_min - 7200),
            cap_override=10 ** 9)
    else:
        settle_info = {}
    last_by_day = market_last_bar_by_day(settle_store, market) if settle_store else {}
    # (a) 정산 — OPEN 은 매 tick 재평가
    seq = (con.execute("SELECT COALESCE(MAX(settle_seq),0) FROM exits").fetchone()[0] or 0)
    for (sig_id, sym, e_ts, e_px, tp_px, sl_px, cdone, st, drec, _v) in pos:
        if st != "OPEN":
            continue
        stat["n_open_evaluated"] += 1
        d = settle_store.get(sym)
        if d is None:
            stat["n_open_remaining"] += 1
            continue
        sess_end = effective_session_end(market, e_ts, now_ts, last_by_day)
        res = settle_one(d, int(e_ts), float(e_px), float(tp_px), float(sl_px), now_ts, sess_end)
        if res["status"] == "SETTLED" and not dry_run:
            seq += 1
            record_exit(con, sig_id, float(e_px), res, cost_pct, seq)
            stat["n_settled"] += 1
            stat.setdefault("_settled_ids", []).append(sig_id)
            queue_notice(con, "exit:" + sig_id, "exit", market)
        elif res["status"] == "SETTLED":
            stat["n_settled"] += 1
        else:
            stat["n_open_remaining"] += 1
            if not dry_run:
                con.execute("UPDATE signals SET status_note=? WHERE sig_id=? AND status='OPEN'",
                            (f"open:{res.get('note')}", sig_id))
    # (b) 진입 — PENDING_ENTRY 를 관측 가능한 첫 봉 시가로 체결/만료
    #   P81-ACTIONABLE-V1: 진입 유효시간은 **봉 확정**에 고정한다(재계산 시각이 아니다).
    #   계산이 유예시간을 넘긴 신호는 LATE_RECOVERY 로 닫고 진입·발송·기회집계에서 뺀다
    #   (구버전: 78분 밀린 봉도 재계산 시각부터 5분짜리 새 기회가 됐다 — 유효시간 리셋 결함).
    pend = con.execute("SELECT sig_id,symbol,calc_done_ts,bar_confirm_ts,signal_close,signal_expire_ts "
                       "FROM signals WHERE market=? AND status='PENDING_ENTRY'", (market,)).fetchall()
    for (sig_id, sym, cdone, bconf, sclose, sig_exp) in pend:
        if sig_exp is None:
            sig_exp = int(bconf) + SIGNAL_TTL_SEC if bconf is not None else int(cdone) + SIGNAL_TTL_SEC
        late = int(cdone) - int(sig_exp)
        if late > 0:
            if not dry_run:
                con.execute("UPDATE signals SET status='LATE_RECOVERY', status_note=?, actionable=0, "
                            "actionable_reason=?, late_sec=? WHERE sig_id=? AND status='PENDING_ENTRY'",
                            ("late_beyond_signal_ttl", "LATE_RECOVERY", int(late), sig_id))
            stat["n_late"] = stat.get("n_late", 0) + 1
            stat.setdefault("_late_ids", []).append(sig_id)
            continue
        d = settle_store.get(sym)
        if d is None:
            d = loader(market, mode, now_ts, symbols=[sym], fresh=False, deadline=deadline,
                       since_override=min(int(now_ts) - 26 * 3600, int(cdone) - 7200),
                       cap_override=10 ** 9)[0].get(sym)
        if d is None:
            stat["n_pending"] += 1
            continue
        rcs = settle_rc.get(sym) or {}
        # 판단·수신 전에 이미 지나간 가격은 쓰지 않는다.
        # 규칙: receipt 가 (calc_done, calc_done+300] 안인 **첫 봉**을 쓴다.
        #   ① 그 봉이 calc_done 이후에 시작됐으면 → 봉 시가(진입시각 = 봉 시작)
        #   ② 이미 시작돼 있던 봉이면 → 봉 종가(진입시각 = 수신시각: 그때 관측 가능한 가격)
        cands = sorted((int(r), int(t)) for t, r in rcs.items()
                       if int(r) > int(cdone) and int(r) <= int(cdone) + ENTRY_VALID_SEC)
        j = -1
        e_ts = e_px = rcp_used = None
        if cands:
            rcp, t = cands[0]
            j = int(np.searchsorted(d["ts"], t, side="left"))
            if j >= d["ts"].size or int(d["ts"][j]) != t:
                j = -1
            else:
                rcp_used = rcp
                if t > int(cdone):
                    e_ts, e_px = t, float(d["o"][j])
                else:
                    e_ts, e_px = rcp, float(d["c"][j])
        if j < 0:
            if int(now_ts) > int(cdone) + ENTRY_VALID_SEC:
                if not dry_run:
                    con.execute("UPDATE signals SET status='EXPIRED_NO_FILL', status_note=? WHERE sig_id=?",
                                ("no_observable_price_in_validity", sig_id))
                    queue_notice(con, "expired:" + sig_id, "expired", market)
                stat["n_expired"] += 1
                stat.setdefault("_expired_ids", []).append(sig_id)
            else:
                stat["n_pending"] += 1
            continue
        delay = e_ts - int(cdone)
        # P81-ACTIONABLE-V1: 가격 상한(동결 TP/SL) 밖으로 이미 벌어진 가격은 실시간 기회로
        #   세지 않는다. 연구 원장에는 관측 가격만 남기고 모의 진입은 하지 않는다.
        vs = (e_px / float(sclose) - 1.0) * 100.0 if sclose else None
        escaped = None
        if vs is not None and vs > PRICE_CAP_UP_PCT:
            escaped = "PRICE_CAP_UP"
        elif vs is not None and vs < -PRICE_CAP_DOWN_PCT:
            escaped = "PRICE_CAP_DOWN"
        if escaped:
            if not dry_run:
                con.execute("UPDATE signals SET status='PRICE_ESCAPED', status_note=?, actionable=0, "
                            "actionable_reason=?, entry_px=?, entry_receipt_ts=?, sim_entry_ts=?, "
                            "entry_vs_signal_pct=?, entry_delay_sec=?, expire_ts=? "
                            "WHERE sig_id=? AND status='PENDING_ENTRY'",
                            (escaped.lower(), escaped, e_px, rcp_used, e_ts, round(vs, 6), delay,
                             int(e_ts), sig_id))
            stat["n_escaped"] = stat.get("n_escaped", 0) + 1
            continue
        tp_px = round(e_px * (1.0 + TP_PCT / 100.0), 10)
        sl_px = round(e_px * (1.0 - SL_PCT / 100.0), 10)
        drec = 1 if int(bconf) and (int(now_ts) - int(bconf)) > DELAYED_RECOVERY_SEC else 0
        if not dry_run:
            con.execute("UPDATE signals SET sim_entry_ts=?, entry_receipt_ts=?, entry_px=?, tp_px=?, sl_px=?, "
                        "expire_ts=?, entry_delay_sec=?, entry_vs_signal_pct=?, delayed_recovery=?, "
                        "actionable=1, actionable_reason='OK', origin=COALESCE(origin,?), "
                        "status='OPEN', status_note='entered' WHERE sig_id=? AND status='PENDING_ENTRY'",
                        (e_ts, rcp_used, e_px, tp_px, sl_px, int(e_ts) + MAX_HOLD_SEC, delay,
                         round(vs, 6) if vs is not None else None,
                         drec, origin, sig_id))
        stat["n_open_remaining"] += 1
    if not dry_run:
        con.commit()
    # (c) 신규 봉 스캔
    linfo = {}
    if not settle_only:
        cur = {r[0]: int(r[1]) for r in con.execute(
            "SELECT symbol,last_bar_ts FROM cursors WHERE market=?", (market,))}
        ss0 = con.execute("SELECT next_index FROM scan_state WHERE market=?", (market,)).fetchone()
        start_index = int(ss0[0]) if ss0 and ss0[0] is not None else 0
        min_cur = min(cur.values()) if cur else None
        # 종목 사전 필터 임계: 커서보다 새 봉이 있을 수 없는 종목은 조회하지 않는다(정확성 유지)
        active_sec = 600 if min_cur is None else max(600, int(now_ts) - (int(min_cur) + 60))
        scan_store, rc, linfo = loader(market, mode, now_ts, fresh=True, deadline=deadline,
                                       active_sec=active_sec, start_index=start_index)
        stat["n_symbols"] = linfo.get("n_symbols", len(scan_store))
        stat["n_stale_skipped"] = linfo.get("n_stale", 0)
        stat["n_symbols_loaded"] = linfo.get("n_loaded", len(scan_store))
        stat["n_universe"] = linfo.get("n_universe", 0)
        stat["n_queried"] = linfo.get("n_queried", 0)
        stat["n_load_none"] = linfo.get("n_load_none", 0)
        stat["n_short_history"] = linfo.get("n_short", 0)
        stat["listing_ms"] = linfo.get("listing_ms")
        stat["load_ms"] = linfo.get("load_ms")
        stat["since_ts"] = linfo.get("since_ts")
        stat["lookback_hours"] = (None if linfo.get("lookback_days") is None
                                  else round(float(linfo["lookback_days"]) * 24.0, 2))
        stat["floor_applied"] = linfo.get("floor_applied", 0)
        new_idx = int(linfo.get("next_index", start_index) or 0)
        if linfo.get("gate") == "session_closed":
            stat["scan_status"] = "SESSION_GATE_CLOSED"
            stat["note"] = f"session_gate_closed:{stat['session_state']}"
        elif not scan_store:
            # 평가 0건의 사유를 구분한다(정상 평가 후 신호 0건과 다른 상태 코드).
            if stat["n_symbols"] == 0:
                stat["scan_status"] = "NO_RECEIPT_CANDIDATES"
            elif stat["n_queried"] > 0 and stat["n_symbols_loaded"] == 0 and stat["n_stale_skipped"] > 0:
                stat["scan_status"] = "ALL_STALE"
            elif stat["n_queried"] > 0 and stat["n_symbols_loaded"] == 0 and (
                    stat["n_short_history"] > 0 or stat["n_load_none"] > 0):
                stat["scan_status"] = "HISTORY_INSUFFICIENT_ALL"
            else:
                stat["scan_status"] = "LOAD_EMPTY"
            stat["note"] = f"{stat['scan_status'].lower()}:{stat['session_state']}"
        else:
            idx = C.market_index(scan_store)
            look = C.MktLookup(idx)
            floor = C.MARKETS[market]["turnover_floor"]
            sy = list(scan_store.items())
            stat["cursor_before"] = (min(cur.values()) if cur else None)
            nscanned = 0
            new_sigs = []
            for sym, d in sy:
                if time.time() > deadline:
                    stat["truncated"] = 1
                    break
                nscanned += 1
                last = int(d["ts"][-1])
                c0 = cur.get(sym)
                if c0 is None:
                    # 첫 회차: **마지막 확정봉 1개만** 평가한다(과거 재생 금지).
                    conf = d["ts"][d["ts"] + 60 <= now_ts]
                    c0 = int(conf[-1]) - 60 if conf.size else last
                    stat["baseline_init"] += 1
                m30a, m60a = look.at(d["ts"])
                idxs = np.flatnonzero((d["ts"] > c0) & (d["ts"] + 60 <= now_ts))
                if idxs.size == 0:
                    continue
                stat["n_eval_symbols"] += 1
                n_sym_bars = 0
                for i in idxs:
                    i = int(i)
                    bar_ts = int(d["ts"][i])
                    bconf = bar_ts + 60
                    if int(now_ts) - bconf > MAX_SCAN_DELAY:
                        stat["n_stale_skipped"] += 1
                        continue
                    stat["n_bars"] += 1
                    n_sym_bars += 1
                    # 조기 탈락: turnover_60 게이트(패턴 공통 조건)를 먼저 확인
                    if i >= 59:
                        tv60 = float(np.sum(d["c"][i - 59:i + 1] * d["v"][i - 59:i + 1]))
                        if np.isfinite(tv60) and tv60 < floor:
                            continue
                    fv = FE.features_at(d, i, float(m30a[i]), float(m60a[i]))
                    if not np.isfinite(fv["turnover_60"]):
                        continue
                    flags = FE.pattern_flags_at(fv, float(d["c"][i]), floor)
                    hit = [p for p in FE.PATTERNS if flags[p]]
                    if not hit:
                        continue
                    stat["n_pattern_candidates"] += 1
                    p = score_one(ver, fv)
                    stat["n_scored"] += 1
                    if p < float(ver["threshold"]):
                        continue
                    ra = (rc.get(sym) or {}).get(bar_ts)
                    if ra is None:
                        stat["n_blocked_receipt"] += 1
                        continue
                    # 게이트: 슬롯·쿨다운(실시간 기회로 센 것만 슬롯을 점유한다)
                    n_open = con.execute("SELECT COUNT(*) FROM signals WHERE market=? AND version=? "
                                         "AND status IN ('OPEN','PENDING_ENTRY') "
                                         "AND COALESCE(actionable,1)=1", (market, ver["version"])).fetchone()[0]
                    last_sig = con.execute("SELECT COALESCE(MAX(COALESCE(sim_entry_ts,calc_done_ts)),0) "
                                           "FROM signals WHERE market=? AND symbol=?", (market, sym)).fetchone()[0]
                    gate = "OK"
                    if last_sig and int(bar_ts) - int(last_sig) < COOLDOWN_SEC:
                        gate = "COOLDOWN"
                        stat["n_blocked_cooldown"] += 1
                    elif n_open >= SLOTS:
                        gate = "SLOT_FULL"
                        stat["n_blocked_slot"] += 1
                    drec = 1 if (int(now_ts) - bconf) > DELAYED_RECOVERY_SEC else 0
                    if drec:
                        stat["delayed_recovery"] += 1
                    # P81-ACTIONABLE-V1: 신호 유효시간은 봉 확정에 고정( 재계산 시각 아님 ).
                    sig_exp = bconf + SIGNAL_TTL_SEC
                    late = int(now_ts) - sig_exp
                    sig_id = f"{ver['version']}|{market}|{sym}|{bar_ts}"
                    if late > 0:
                        status, actionable, areason = "LATE_RECOVERY", 0, "LATE_RECOVERY"
                        stat["n_late"] = stat.get("n_late", 0) + 1
                    elif gate == "OK":
                        status, actionable, areason = "PENDING_ENTRY", 1, "PENDING"
                    else:
                        status, actionable, areason = "SKIPPED_GATE", 1, gate
                    if not dry_run:
                        con.execute(
                            "INSERT OR IGNORE INTO signals(sig_id,version,market,symbol,pattern,score,threshold,"
                            "bar_start_ts,bar_confirm_ts,first_received_ts,calc_done_ts,decision_ts,entry_plan_ts,"
                            "sim_entry_ts,entry_px,signal_close,entry_vs_signal_pct,entry_delay_sec,tp_px,sl_px,"
                            "expire_ts,delayed_recovery,gate,status,status_note,created_at,"
                            "origin,signal_expire_ts,actionable,actionable_reason,late_sec) VALUES("
                            "?,?,?,?,?,?,?,?,?,?,?,?,?,"          # 1-13
                            "NULL,NULL,?,NULL,NULL,NULL,NULL,NULL,"  # 14-21 (sim_entry..expire)
                            "?,?,?,?,'created',?,?,?,?,?)",          # 22-31
                            (sig_id, ver["version"], market, sym, hit[0], round(p, 6), float(ver["threshold"]),
                             bar_ts, bconf, int(ra), int(now_ts), int(now_ts), ceil_minute(now_ts),
                             float(d["c"][i]), drec, gate, status, "",
                             origin, int(sig_exp), int(actionable), areason,
                             (int(late) if late > 0 else 0)))
                    stat["n_signals"] += 1
                    if status == "PENDING_ENTRY":
                        stat.setdefault("_new_ids", []).append(sig_id)
                        # 발송 큐(원장)에 먼저 넣는다 → 발송 실패·프로세스 중단에도 다음 회차가 재시도한다
                        queue_notice(con, sig_id, "signal", market)
                    new_sigs.append(dict(sym=sym, bar_start_ts=bar_ts, score=round(p, 6), pattern=hit[0],
                                         gate=gate, status=status, delayed_recovery=drec,
                                         first_received_ts=int(ra)))
                if not dry_run and idxs.size:
                    con.execute("INSERT OR REPLACE INTO cursors(market,symbol,last_bar_ts,updated_at) "
                                "VALUES(?,?,?,?)",
                                (market, sym, int(d["ts"][idxs[-1]]), now_kst_str()))
                    # 개장 후 경과별 고유 평가 종목 수(퍼널 ③→④)의 원장
                    day = int(d["days"][idxs[-1]])
                    con.execute(
                        "INSERT INTO eval_sym(market,session_day,symbol,first_bar_ts,last_bar_ts,n_bars,"
                        "n_rounds,first_round,last_round,first_calc_ts,updated_at) "
                        "VALUES(?,?,?,?,?,?,1,?,?,?,?) "
                        "ON CONFLICT(market,session_day,symbol) DO UPDATE SET "
                        "last_bar_ts=excluded.last_bar_ts, n_bars=n_bars+excluded.n_bars, "
                        "n_rounds=n_rounds+1, last_round=excluded.last_round, updated_at=excluded.updated_at",
                        (market, day, sym, int(d["ts"][idxs[0]]), int(d["ts"][idxs[-1]]), int(n_sym_bars),
                         round_no, round_no, int(now_ts), now_kst_str()))
            stat["n_symbols_scanned"] = nscanned
            stat["signals"] = new_sigs[:10]
            if not dry_run:
                stat["cursor_after"] = (con.execute("SELECT MIN(last_bar_ts) FROM cursors WHERE market=?",
                                                    (market,)).fetchone()[0])
                con.execute("INSERT OR REPLACE INTO scan_state(market,next_index,updated_at) VALUES(?,?,?)",
                            (market, new_idx, now_kst_str()))
                con.commit()
            # 상태 코드: 정상 평가 후 신호 0건 vs 평가 자체 0건 vs 게이트 대기
            if stat["n_signals"] > 0:
                stat["scan_status"] = "SIGNAL"
            elif stat["n_bars"] > 0:
                stat["scan_status"] = "EVALUATED_NO_SIGNAL"
            elif stat["n_eval_symbols"] == 0:
                stat["scan_status"] = "NO_NEW_BARS"
            else:
                stat["scan_status"] = "EVALUATED_NO_SIGNAL"
    stat["elapsed_ms"] = round((time.time() - t0) * 1000, 1)
    # P82-READPATH-V1: 이번 회차 읽기 경로(원본 ro / 폴백 스냅숏)와 이월 뒤 첫 정상 회차를 기록
    db_info = (linfo or {}).get("db_read") or (settle_info or {}).get("db_read")
    if db_info:
        stat["db_read"] = db_info
        if db_info.get("fallback"):
            nm = "db_fallback:%s" % db_info.get("mode")
            stat["note"] = ((stat.get("note") + ";") if stat.get("note") else "") + nm
        record_db_ok(con, market, db_info, now_ts, dry_run=dry_run)
    if not dry_run:
        stat["n_open_remaining"] = con.execute(
            "SELECT COUNT(*) FROM signals WHERE market=? AND status='OPEN'", (market,)).fetchone()[0]
        stat["n_pending"] = con.execute(
            "SELECT COUNT(*) FROM signals WHERE market=? AND status='PENDING_ENTRY'", (market,)).fetchone()[0]
        con.execute(
            "INSERT OR REPLACE INTO ticks(tick_id,run_at,market,round_no,mode,session_state,n_symbols,"
            "n_symbols_loaded,n_symbols_scanned,n_bars,n_pattern_candidates,n_scored,n_signals,n_blocked_receipt,"
            "n_blocked_cooldown,n_blocked_slot,n_stale_skipped,n_open_evaluated,n_settled,n_open_remaining,"
            "n_expired,n_pending,cursor_before,cursor_after,baseline_init,truncated,delayed_recovery,"
            "elapsed_ms,mock_ts,errors,note,origin,n_universe,n_queried,n_eval_symbols,n_short_history,"
            "n_load_none,load_ms,listing_ms,since_ts,scan_status,lookback_hours,n_late,floor_applied) "
            "VALUES(" + ",".join(["?"]*44) + ")",
            (stat["tick_id"], now_kst_str(), market, round_no, mode, stat["session_state"],
             stat["n_symbols"], stat.get("n_symbols_loaded", 0), stat["n_symbols_scanned"],
             stat["n_bars"], stat["n_pattern_candidates"],
             stat["n_scored"], stat["n_signals"], stat["n_blocked_receipt"], stat["n_blocked_cooldown"],
             stat["n_blocked_slot"], stat["n_stale_skipped"], stat["n_open_evaluated"], stat["n_settled"],
             stat["n_open_remaining"], stat["n_expired"], stat["n_pending"], stat["cursor_before"],
             stat["cursor_after"], stat["baseline_init"], stat["truncated"], stat["delayed_recovery"],
             stat["elapsed_ms"], stat["mock_ts"], stat["errors"], stat["note"], stat.get("origin"),
             stat.get("n_universe"), stat.get("n_queried"), stat.get("n_eval_symbols"),
             stat.get("n_short_history"), stat.get("n_load_none"), stat.get("load_ms"),
             stat.get("listing_ms"), stat.get("since_ts"), stat.get("scan_status"),
             stat.get("lookback_hours"), stat.get("n_late"), stat.get("floor_applied")))
        con.commit()
    if verbose:
        print(json.dumps({k: v for k, v in stat.items() if k != "signals" and not k.startswith("_")},
                         ensure_ascii=False), flush=True)
    return stat


def _fmt_kst(ts, with_date=False):
    try:
        d = datetime.fromtimestamp(int(ts), KST)
        return d.strftime("%m-%d %H:%M") if with_date else d.strftime("%H:%M:%S")
    except Exception:
        return "-"


NOTIFY_HEADER = "[전진검증 중 · 실험 후보 (비거래)]"


def queue_notice(con, nid, kind, market=""):
    """발송 큐(원장 notified)에 미발송 1건을 적재한다.

    같은 id 는 PK 로 한 번만 들어가고(중복 가드), 이미 발송된(sent_at NOT NULL) id 는
    그대로 둔다 → 재발송·중복 발송 없음. 발송 전에 큐에 넣으므로 발송 실패나 프로세스
    중단에도 다음 회차가 이어서 재시도한다.
    """
    con.execute("INSERT OR IGNORE INTO notified(id,kind,market,sent_at,attempts) VALUES(?,?,?,NULL,0)",
                (nid, kind, market))


_KIND_ORDER = {"signal": 0, "expired": 1, "exit": 2}


def notify_pending(con, stats, now_ts, dry_run=False, max_lines=(8, 5), sender=None):
    """미발송 큐(원장 notified.sent_at IS NULL)를 점검해 텔레그램으로 한 메시지를 보낸다.

    이번 회차 신규 신호·만료·확정 청산이 0건이어도 **미발송 큐가 남아 있으면 재시도**한다
    (제80차 지시 3항: 발송 실패 → 다음 회차 신규 0건 → 미발송 기존 ID 재시도 → 성공 1회).
    중복 가드: notified(id) PK · 발송 성공 시에만 sent_at 기록.
    AI 호출 0원(러너 내부 직송). sender 인자는 독립시험용 stub 주입구.
    """
    # 이번 회차 경로(방어적 보충: run_market 큐 삽입이 빠졌어도 여기서 매칭)
    for s in stats:
        mk = s.get("market", "")
        for x in s.get("_new_ids", []):
            queue_notice(con, x, "signal", mk)
        for x in s.get("_expired_ids", []):
            queue_notice(con, "expired:" + x, "expired", mk)
        for x in s.get("_settled_ids", []):
            queue_notice(con, "exit:" + x, "exit", mk)
    if not dry_run:
        con.commit()
    rows = con.execute("SELECT id,kind,market,attempts FROM notified WHERE sent_at IS NULL").fetchall()
    if not rows:
        return dict(sent=False, reason="nothing_new", n_new_signals=0, n_new_exits=0, n_expired=0)
    rows = sorted(rows, key=lambda r: (_KIND_ORDER.get(r[1], 3), r[0]))
    # 메시지에 실제로 개별 표기되는 수만큼만 꺼낸다 → 표기되지 않은 ID 를 '발송됨'으로
    # 마킹해 잃는 일이 없다. 남은 큐는 다음 회차로 이어진다.
    caps = {"signal": max_lines[0], "expired": max_lines[1], "exit": max_lines[1]}
    taken, batch = {}, []
    for r in rows:
        k = r[1]
        if taken.get(k, 0) < caps.get(k, 5):
            batch.append(r)
            taken[k] = taken.get(k, 0) + 1
    rest = rows[len(batch):]
    sig_ids = [r[0] for r in batch if r[1] == "signal"]
    exp_ids = [r[0][len("expired:"):] for r in batch if r[1] == "expired"]
    exit_ids = [r[0][len("exit:"):] for r in batch if r[1] == "exit"]
    rows_s, rows_e, rows_x = [], [], []
    for x in sig_ids:
        r = con.execute("SELECT market,symbol,pattern,score,threshold,bar_confirm_ts,first_received_ts,"
                        "calc_done_ts,delayed_recovery,status FROM signals WHERE sig_id=?", (x,)).fetchone()
        if r:
            rows_s.append(r)
    for x in exp_ids:
        r = con.execute("SELECT market,symbol,signal_close,calc_done_ts,expire_ts FROM signals WHERE sig_id=?",
                        (x,)).fetchone()
        if r:
            rows_e.append(r)
    for x in exit_ids:
        r = con.execute("SELECT s.market,s.symbol,e.reason,e.net_pct,e.net_after_cost,e.hold_min,e.ambiguous,"
                        "e.boundary FROM exits e JOIN signals s ON s.sig_id=e.sig_id WHERE e.sig_id=?",
                        (x,)).fetchone()
        if r:
            rows_x.append(r)
    lines = [f"<b>{NOTIFY_HEADER}</b>",
             f"P78 Shadow(동결 3버전) 자동 tick · {datetime.fromtimestamp(int(now_ts), KST).strftime('%Y-%m-%d %H:%M')} KST",
             ""]
    if rows_s:
        lines.append(f"<b>신규 예측 {len(rows_s)}건</b>(모의 진입 대기)")
        for (mk, sym, pat, sc, th, bconf, rcv, cdone, drec, st) in rows_s[:max_lines[0]]:
            lines.append(f"· {mk} {sym} {pat} p={sc:.3f}≥{th:.3f} · 확정 {_fmt_kst(bconf)} · "
                         f"수신 {_fmt_kst(rcv)} · 지연 {int(cdone) - int(bconf)}초"
                         + (" (지연복구)" if drec else "")
                         + ("" if st in ("PENDING_ENTRY", "OPEN") else f" · 상태 {st}"))
        if len(rows_s) > max_lines[0]:
            lines.append(f"· 외 {len(rows_s) - max_lines[0]}건")
    if rows_e:
        if rows_s:
            lines.append("")
        lines.append(f"<b>만료 {len(rows_e)}건</b>(유효시간 {ENTRY_VALID_SEC}초 내 관측 체결가 없음 · 미체결 종료)")
        for (mk, sym, sclose, cdone, _exp) in rows_e[:max_lines[1]]:
            px = (f"{float(sclose):g}" if sclose is not None else "-")
            lines.append(f"· {mk} {sym} EXPIRED_NO_FILL · 신호 종가 {px} · 판단 {_fmt_kst(cdone)}"
                         f" · 대기 {ENTRY_VALID_SEC}초 초과")
        if len(rows_e) > max_lines[1]:
            lines.append(f"· 외 {len(rows_e) - max_lines[1]}건")
    if rows_x:
        if rows_s or rows_e:
            lines.append("")
        lines.append(f"<b>확정 청산 {len(rows_x)}건</b>(모의)")
        for (mk, sym, reason, net, netc, hold, amb, bnd) in rows_x[:max_lines[1]]:
            tag = "·동일봉TP/SL" if amb and not bnd else ("·만기경계불명" if bnd else "")
            lines.append(f"· {mk} {sym} {reason}{tag} "
                         f"원 {net:+.2f}% → 순 {netc:+.2f}% · 보유 {hold:.0f}분")
        if len(rows_x) > max_lines[1]:
            lines.append(f"· 외 {len(rows_x) - max_lines[1]}건")
    if rest:
        lines.append(f"· 미발송 잔여 {len(rest)}건 · 다음 회차 계속")
    lines += ["", f"⚠ 체결기준: {FILL_BASIS_DOC}",
              "⚠ 실전 매수 추천 아님 · 실주문·실거래 0 · 동결 후 전진 관측 중",
              "과거 검증 평균 순손익 음수 · 이 알림은 AI 호출 없는 자동 직송입니다."]
    body = "\n".join(lines)
    out = dict(sent=False, reason=None, n_new_signals=len(rows_s), n_new_exits=len(rows_x),
               n_expired=len(rows_e), n_queued=len(rows), n_rest=len(rest))
    if dry_run:
        out.update(reason="dry_run", body=body)
        return out
    if sender is None:
        def sender(b):                       # 기본 경로: telegram_reporter(토큰은 그 모듈만 읽는다)
            try:
                sys.path.insert(0, "<WORKSPACE>/research")
                import telegram_reporter as T     # noqa: E402
                tg = T.Telegram()
                sent_ok = bool(tg.send(b))
                return sent_ok, (None if sent_ok else (tg.reason or "send_failed"))
            except Exception as e:                     # 텔레그램 실패가 tick 을 죽이지 않는다
                return False, f"{type(e).__name__}:{e}"
    try:
        ok, reason = sender(body)
    except Exception as e:
        ok, reason = False, f"{type(e).__name__}:{e}"
    ok = bool(ok)
    ids_txt = ",".join(r[0] for r in batch)
    seq = (con.execute("SELECT COUNT(*) FROM notify_log").fetchone()[0] or 0) + 1
    msg_id = f"msg-{int(now_ts)}-{seq}"
    if ok:
        for (nid, _k, mk, _a) in batch:
            con.execute("UPDATE notified SET sent_at=?, attempts=attempts+1 WHERE id=?", (now_kst_str(), nid))
    else:
        for (nid, _k, _m, _a) in batch:
            con.execute("UPDATE notified SET attempts=attempts+1 WHERE id=?", (nid,))
    con.execute("INSERT OR REPLACE INTO notify_log(msg_id,ts,n_signals,n_exits,n_expired,ids,api_ok,err) "
                "VALUES(?,?,?,?,?,?,?,?)",
                (msg_id, now_kst_str(), len(rows_s), len(rows_x), len(rows_e), ids_txt,
                 1 if ok else 0, (reason or "")[:300]))
    con.commit()
    out.update(sent=ok, reason=reason, msg_id=msg_id)
    return out


def tick(markets, state_path, now_ts=None, max_sec=45.0, dry_run=False, loader=load_bundle,
         version_dir=VER_DIR, version_override=None, settle_only=False, verbose=True, sender=None,
         origin=DEFAULT_ORIGIN):
    if origin not in ORIGINS:
        raise SystemExit(f"origin must be one of {ORIGINS}")
    now_ts = int(time.time()) if now_ts is None else int(now_ts)
    global _READ_STATE_DIR
    _READ_STATE_DIR = os.path.dirname(os.path.abspath(state_path))
    _DB_READ.clear()
    global _ROUND_DEADLINE
    global_deadline = time.time() + float(max_sec)
    _ROUND_DEADLINE = global_deadline
    con = open_state(state_path)
    out = []
    weights = {"UP": 0.28, "KR": 0.30, "US": 0.42}
    # 닫힌 시장(스캔 불가)은 정산·기록만 하면 되므로 가중치를 1/10 로 낮춰, 실제로 스캔하는
    # 시장에 시간을 넘긴다. (실측: KR 휴장 중에도 37% 를 배정해 UP 이 6.8초로 밀려
    #  10회 연속 0봉 스캔이 발생했다. 데이터 손실은 아니지만 관측 공백이 길어졌다.)
    scan_ok = {}
    for _m in markets:
        try:
            scan_ok[_m] = bool(market_scan_possible(_m, now_ts)[0])
        except Exception:
            scan_ok[_m] = True
    w = {_m: weights.get(_m, 0.25) * (1.0 if scan_ok.get(_m, True) else 0.1) for _m in markets}
    try:
        for j, m in enumerate(markets):
            ver = (version_override or {}).get(m) or load_version(m, version_dir)
            rem_t = max(2.0, global_deadline - time.time())
            rem_w = sum(w.get(x, 0.25) for x in markets[j:]) or 1.0
            mdeadline = min(global_deadline, time.time() + rem_t * w.get(m, 0.25) / rem_w)
            try:
                out.append(run_market(m, con, now_ts, ver, mdeadline, dry_run=dry_run, loader=loader,
                                      verbose=verbose, settle_only=settle_only, origin=origin))
            except Exception as e:      # 시장 단위 격리 — 한 시장 실패가 다른 시장 tick 을 막지 않는다
                if isinstance(e, DBReadError):
                    # P82-READPATH-V1: 어떤 읽기 경로도 쓸 수 없음 → 'DB 읽기 실패·검증 이월'.
                    #   커서·스캔 위치를 그대로 두므로 다음 회차가 마지막 확정 위치에서 재개한다.
                    rec = record_db_deferred(con, m, e, now_ts, dry_run=dry_run)
                    out.append(rec)
                    if verbose:
                        print(json.dumps(rec, ensure_ascii=False), flush=True)
                    continue
                err = f"{m}:{type(e).__name__}:{e}"
                if not dry_run:
                    con.execute("INSERT OR REPLACE INTO ticks(tick_id,run_at,market,round_no,mode,errors) "
                                "VALUES(?,?,?,?,?,?)",
                                (f"tk-{m}-{now_ts}-ERR", now_kst_str(), m, -1, MARKET_MODE[m], err[:500]))
                    con.commit()
                out.append(dict(market=m, error=err))
                if verbose:
                    print(json.dumps(dict(market=m, error=err), ensure_ascii=False), flush=True)
        note = None
        if not dry_run:
            note = notify_pending(con, out, now_ts, sender=sender)
            if verbose:
                print(json.dumps(dict(notify=note), ensure_ascii=False), flush=True)
    finally:
        con.close()
    return out


def status(state_path, verbose=True):
    con = open_state(state_path)
    q = lambda s, a=(): con.execute(s, a).fetchall()
    d = dict(
        ticks_by_market=[dict(market=r[0], rounds=r[1], last_run=r[2]) for r in
                         q("SELECT market,COUNT(*),MAX(run_at) FROM ticks GROUP BY market")],
        signals_by_status=[dict(market=r[0], status=r[1], n=r[2]) for r in
                           q("SELECT market,status,COUNT(*) FROM signals GROUP BY market,status")],
        exits=[dict(market=r[1], reason=r[2], n=r[0], mean_net=round(r[3], 4) if r[3] is not None else None)
               for r in q("SELECT COUNT(*),s.market,e.reason,AVG(e.net_pct) FROM exits e "
                          "JOIN signals s ON s.sig_id=e.sig_id GROUP BY s.market,e.reason")],
        exit_arith_max_abs_diff=None,
        cursors=[dict(market=r[0], n=r[1], min_ts=r[2], max_ts=r[3]) for r in
                 q("SELECT market,COUNT(*),MIN(last_bar_ts),MAX(last_bar_ts) FROM cursors GROUP BY market")],
    )
    r = q("SELECT MAX(ABS(net_pct-recomputed_pct)) FROM exits")
    d["exit_arith_max_abs_diff"] = r[0][0] if r and r[0][0] is not None else None
    con.close()
    if verbose:
        print(json.dumps(d, ensure_ascii=False, indent=1))
    return d


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["tick", "status"])
    ap.add_argument("--markets", default="UP,KR,US")
    ap.add_argument("--state", required=True, help="원장 폴더(쓰기·검사 동일 경로)")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--max-sec", type=float, default=45.0)
    ap.add_argument("--now", type=int, default=None, help="모의 기준시각(epoch, 테스트용)")
    ap.add_argument("--origin", default=DEFAULT_ORIGIN, choices=list(ORIGINS),
                    help="신호 기원(manual_test|scheduled_auto|verify_direct) — 생성→청산 승계")
    ap.add_argument("--version-dir", default=VER_DIR)
    a = ap.parse_args()
    state = a.state
    db = os.path.join(os.path.abspath(state), "p78_shadow.db")
    if a.cmd == "tick":
        mk = [x.strip() for x in a.markets.split(",") if x.strip()]
        tick(mk, db, now_ts=a.now, max_sec=a.max_sec, dry_run=a.dry_run, version_dir=a.version_dir,
             origin=a.origin)
    else:
        status(db)
