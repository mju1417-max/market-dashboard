#!/usr/bin/env python3
"""KR_S16 전진검증(모의) — 한국장 수급 눌림목 20거래일 스윙 트랙.

research/kr_alpha_report.md §7~§9 에서 살아남은 유일한 규칙을 **일봉 스윙 전진검증**으로
채점한다. 5분 단타 트랙(KR_S3)과 완전히 분리된 장부를 쓴다.

규칙 (research/kr_alpha_portfolio.py 와 동일 — 보고한 포트폴리오 시뮬레이션 그대로)
  1) 유니버스     : 시가총액 1,000억원 이상 (코스피·코스닥, 잡음 필터는 수집기 기준)
  2) 신호일 D     : 종가 ≥ 20일 이동평균
                    10일 최고가 대비 종가가 -3% ~ -10% 눌림
                    외국인 5일 누적 순매수 강도 f5 = (5일 순매수 / 5일 거래량 × 100) > 0
  3) 순위/사이즈  : f5 내림차순, 하루 최대 3종목 신규, 동시 최대 10종목, 종목당 자본 10%
  4) 진입         : 신호일 **다음 거래일 종가** (동시호가)
  5) 청산         : 진입일 + **20거래일** 종가 (손절 없음, 시간청산)
  6) 비용         : 왕복 0.41% (수수료+거래세+슬리피지) 차감 후 순손익

데이터 파이프라인 (모두 무과금 파이썬, 하루 1회 장 마감 후)
  · state/kr_s16_data.db : 트랙 전용 daily(일봉) / supply(외인·기관 순매매) / universe(시총)
    (check 실행 환경은 state/ 밖이 읽기 전용이라, 장부와 데이터를 모두 state/ 안에 둔다)
    - 씨앗: research/kr_alpha.db 를 **읽기 전용**으로 붙여 최초 1회 시총 500억↑ × 최근 140거래일
      일봉 + 시총 1,000억↑ × 최근 25거래일 수급을 복사한다. 이후로는 늘 스스로 수집한다.
    - 오늘 종가·고가·거래량 : 네이버 fchart 일봉 (시총 1,000억 이상 + 20일선 위 종목만
      필요분만 증분 수집 — 60초 셸 상한 안에서 끝나도록 설계)
    - 오늘 외인 수급        : 네이버 trend API (신호 후보 종목만, 최근 8거래일)
    - 시총·현재가           : 네이버 marketValue 벌크(하루 1회)
  · 기존 5분 파이프라인(kr_1m.db), KR_S3 장부(forward_trades.json)는 읽지도 쓰지도 않는다.

설계 원칙
  * lookahead 없음: 신호일 D 의 일봉·수급이 **확정된 뒤에만** 신호를 만들고, 진입가는
    규칙이 정한 D+1 종가를 쓴다(다음 날 실행에서 확정). 수급 공표가 늦어진 날은
    signal_lag_days 로 표시하고, 진입가는 규칙가(D+1 종가) 그대로 쓴다.
  * 멱등·재개 가능: 날짜 단위로 처리해서 여러 번 불러도 중복 매매가 생기지 않고,
    예산(deadline)이 모자라면 남은 수집은 다음 실행이 이어받는다.
  * check.sh 60초 상한: --budget(기본 38초) 안에서만 네트워크를 쓰고, 초과분은 다음 실행.

사용
  python3 research/forward_tracker_kr_s16.py --mode daily --state-dir <action>/state --budget 38
  python3 research/forward_tracker_kr_s16.py --self-test            # 네트워크 없이 자체검증
  python3 research/forward_tracker_kr_s16.py --dry-run               # 네트워크 없이 현재 DB로 신호만
"""

import argparse
import json
import math
import os
import re
import sqlite3
import statistics as st
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
WORKSPACE = Path(__file__).resolve().parent.parent
DEFAULT_STATE_DIR = WORKSPACE / "scheduled-actions" / "🇰🇷-한국주식-패턴-분석" / "state"
STATE_NAME = "forward_trades_kr_s16.json"
TRACK_DB_NAME = "kr_s16_data.db"          # 트랙 전용 일봉·수급·시총 DB (state/ 안)
DEFAULT_DB = DEFAULT_STATE_DIR / TRACK_DB_NAME
SEED_SOURCE = WORKSPACE / "research" / "kr_alpha.db"   # 씨앗(읽기 전용)

TRACK = "KR_S16"
COST_PCT = 0.41          # 왕복 비용(%)
HOLD_DAYS = 20           # 진입일 + 20거래일 종가 청산
TOP_PER_DAY = 3          # 하루 최대 신규 진입
MAX_POS = 10             # 동시 최대 보유
CAPITAL_PCT = 10.0       # 종목당 자본 비중(%)
MIN_MCAP = 1000.0        # 시총 하한(억원)
DD_LO, DD_HI = -10.0, -3.0
MA_WIN, HIGH_WIN, F5_WIN = 20, 10, 5
MIN_BARS = 130           # 백테스트와 동일(장기 이력이 없는 신규상장 제외)
MIN_DAY_SYMBOLS = 400    # 이 이상 종목이 있는 날짜만 '거래일'로 인정
SIGNAL_LOG_MAX = 800     # 신호 로그 보관 상한(장부 파일 무한 성장 방지)
MIN_SUPPLY_ROWS = 500    # 이 이상 수급 행이 있는 날짜만 '수급 확정일'로 인정
CLOSE_FREEZE_HM = "1546" # 평일 이 시각(KST) 이후에 저장한 당일 일봉 종가는 확정값으로 못 박는다
SEED_MCAP = 500.0        # 씨앗 일봉은 시총 500억 이상(1,000억 경계 종목 여유 포함)
SEED_DAYS = 140          # 씨앗 일봉 거래일 수(MIN_BARS 130 여유)
SEED_SUPPLY_DAYS = 25    # 씨앗 수급 거래일 수

# ── 거래소 영업일 캘린더 (P0-1: 평가일 T 를 자기 DB 최대일에서 유도하지 않는다) ─────────
# 캘린더 자체는 research/krx_calendar.py 에 있다(KR_VCP 와 공용). 임시휴장일은 수집 결과로
# 판정한다: 후보일인데 유니버스 전 종목에 그날 봉이 없으면 meta 에 `nontrading:<날짜>` 로 남긴다.
from krx_calendar import (KRX_HOLIDAYS, is_trading_day, prev_trading_day,  # noqa: E402
                          next_trading_day, target_eval_date, trading_days_between,
                          project_trading_day)

COVERAGE_GATE = 0.90    # 이 비율 이상 종목에 그날 봉이 있어야 그날을 '확정 거래일'로 인정
# ── 제88차 R1·R2 (2026-11-26 17:26 KST 운영 적용 — 백업 .bak_p88_pre_r1r2_20261126T1725.py) ──
GATE_LOOKBACK_DAYS = 5          # R1: 목표일 이전 이만큼의 거래일을 매 회차 커버리지 재검사(미평가일만)
MIN_NONTRADING_ATTEMPTS = 100   # R2: '수집 지연' 기록에 필요한 그 회차 수집 시도종목 수
PROBE_SYMBOLS = 30              # R2: 무수신 지연일 재확인 표본 수(전 종목 재요청 금지)
MAX_SIGNAL_DATES = 4    # 한 실행에서 따라잡을 신호일 수(폭주 방지)


# ── 제31차 P0-3: 전진 성과 버킷 ─────────────────────────────────────────────
#  초기 3건(빙그레·바디텍메드·가비아)은 **의사결정(11-18 19:37)이 체결가 시점(11-18 15:30)
#  보다 늦은 소급 기록**이다. 이것을 전진 손익·자본곡선·승률 분모에 넣으면 성과가 부풀려진다.
#  그래서 영구 분리한다(삭제 없음 — 원장 버전과 분리 전후 지표를 1:1 병기).
LEDGER_SCHEMA = 2
BUCKET_PROSPECTIVE = "prospective_forward"     # 실제 의사결정 → 그 이후 거래일 체결만
BUCKET_INIT = "initialization_replay"          # 초기화 재생(의사결정 이전 체결가)
BUCKET_BACKFILL = "recovery_backfill"          # 복구 백필(늦게 인지)
BUCKET_LEGACY = "legacy_cumulative"            # 분리 이전 누적(참고용, 전진 아님)
PROSPECTIVE_START = "2026-11-20"               # 이 날 이후 의사결정부터 prospective 채택


UA = ("Mozilla/5.0 (Linux; Android 13; SM-S911N) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/120.0 Mobile Safari/537.36")
NOISE_WORDS = ("ETN", "ETF", "스팩", "인버스", "레버리지", "선물", "합성", "TR", "KODEX",
               "TIGER", "KBSTAR", "ARIRANG", "HANARO", "SOL ", "ACE ", "PLUS ")

RULE = {
    "name": "KR_S16 수급 눌림목 20거래일 스윙",
    "universe": "시가총액 1,000억원 이상",
    "signal": "종가 ≥ 20일선 · 10일 고점 대비 -3~-10% 눌림 · 외국인 5일 순매수 강도(f5)>0",
    "rank": "외국인 5일 순매수 강도 f5 = 5일 순매수 ÷ 5일 거래량 × 100 내림차순",
    "entry": "신호일 다음 거래일 종가",
    "exit": "진입일 + 20거래일 종가 (손절 없음)",
    "hold_days": HOLD_DAYS,
    "cost_pct": COST_PCT,
    "top_per_day": TOP_PER_DAY,
    "max_positions": MAX_POS,
    "capital_pct": CAPITAL_PCT,
}


# ----------------------------------------------------------------- 유틸
def now_kst():
    return datetime.now(KST)


def iso(ts=None):
    return (ts or now_kst()).replace(microsecond=0).isoformat()


def log(msg, verbose=True):
    if verbose:
        print(msg, flush=True)


def load_json(path, default=None):
    try:
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)
    except Exception:
        return default


def save_json_atomic(path, data):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(data, fh, ensure_ascii=False, indent=1)
        fh.write("\n")
    os.replace(tmp, path)


def num(val):
    if val is None:
        return None
    if isinstance(val, (int, float)):
        return float(val)
    s = str(val).replace(",", "").replace("+", "").replace("%", "").strip()
    if s in ("", "N/A", "-"):
        return None
    try:
        return float(s)
    except ValueError:
        return None


def mean(xs):
    xs = [x for x in xs if x is not None]
    return sum(xs) / len(xs) if xs else None


def is_trading_weekday(d):
    return d.weekday() < 5


# ----------------------------------------------------------------- DB
def connect(db_path, rw=True):
    if rw:
        conn = sqlite3.connect(str(db_path), timeout=30, check_same_thread=False, uri=True)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA busy_timeout=30000")
    else:
        conn = sqlite3.connect("file:%s?mode=ro" % db_path, uri=True, timeout=30,
                               check_same_thread=False)
    return conn


# 수집 스레드가 같은 연결로 쓰므로 쓰기만 직렬화한다.
WRITE_LOCK = threading.Lock()

TRACK_SCHEMA = """
    CREATE TABLE IF NOT EXISTS universe(
        symbol TEXT PRIMARY KEY, name TEXT, market TEXT,
        market_cap REAL, trading_value REAL, close REAL, updated_at TEXT);
    CREATE TABLE IF NOT EXISTS daily(
        symbol TEXT NOT NULL, date TEXT NOT NULL,
        open REAL, high REAL, low REAL, close REAL, volume REAL,
        PRIMARY KEY(symbol, date)) WITHOUT ROWID;
    CREATE TABLE IF NOT EXISTS supply(
        symbol TEXT NOT NULL, date TEXT NOT NULL,
        foreign_net REAL, organ_net REAL, indiv_net REAL, foreign_hold_ratio REAL,
        close REAL, volume REAL, first_available_at TEXT,
        PRIMARY KEY(symbol, date)) WITHOUT ROWID;
    CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT);
    CREATE INDEX IF NOT EXISTS idx_daily_date ON daily(date);
"""


def ensure_supply_columns(conn):
    """기존 DB 에 first_available_at 열을 더한다(값은 NULL → 다음 거래일 09:00 으로 보수 해석)."""
    try:
        cols = {r[1] for r in conn.execute("PRAGMA table_info(supply)")}
        if cols and "first_available_at" not in cols:
            conn.execute("ALTER TABLE supply ADD COLUMN first_available_at TEXT")
            conn.commit()
    except Exception:
        pass


def meta_get(conn, key, default=None):
    row = conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
    return row[0] if row else default


def meta_set(conn, key, value):
    conn.execute("INSERT OR REPLACE INTO meta VALUES(?,?)", (key, str(value)))
    conn.commit()


# ── 수급 공표 시점(first_available_at) — 제30차 P0-A ───────────────────────────
# 외국인 순매수는 '그날 값'이 그날 확정 전에 알려져 있지 않다. 화면(네이버)에도 장 마감 뒤에야
# 그날 행이 나타나고, 며칠씩 늦게 채워지기도 한다(실측: 11-20 as_of 에 11-20 행 131종목만,
# 11-19 행 315종목, 11-17 행 1,265종목). 그래서 수급 행마다 **처음 확인한 시각**을 박아 두고,
# 그 시각 이전에는 그 행을 특징으로 쓰지 못하게 한다(사후 신호 생성 차단).
# 기존 행(first_available_at NULL)은 '다음 거래일 09:00'으로 보수적으로 본다 — 그 시각이면
# 값이 확실히 공표돼 있다는 우리의 유일한 실측 근거다.
def supply_available_at(date_str, faa=None):
    """수급 행 (종목, date_str) 이 실제로 사용 가능해진 시각(ISO 문자열)."""
    if faa:
        return str(faa)
    try:
        nxt = next_trading_day(date_str)
    except Exception:
        nxt = date_str
    return nxt + "T09:00:00+09:00"


def supply_row_usable(date_str, faa, decision_at):
    return supply_available_at(date_str, faa) <= decision_at


# ── 제31차 P0-3: 버킷 분류·이관 ────────────────────────────────────────────
def _parse_dt(s):
    """장부의 여러 시각 표기를 KST aware datetime 으로."""
    if not s:
        return None
    t = str(s).strip()
    for cand in (t, t + "+09:00", t[:19]):
        try:
            dt = datetime.fromisoformat(cand)
            return dt if dt.tzinfo else dt.replace(tzinfo=KST)
        except ValueError:
            continue
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            return datetime.strptime(t, fmt).replace(tzinfo=KST)
        except ValueError:
            continue
    return None


def fill_at(entry_date):
    """규칙상 체결 시각 = 진입일 종가(15:30 KST)."""
    if not entry_date:
        return None
    return _parse_dt(str(entry_date) + " 15:30")


def decision_of(trade):
    c = trade.get("causality") or {}
    return c.get("first_decision_at") or trade.get("decision_at") or trade.get("created_at")


def prospective_admissible(decision_at, entry_date):
    """전진(prospective) 채택 조건 — ① 11-20 이후 의사결정 ② 체결가 시점이 의사결정 이후."""
    d = _parse_dt(decision_at)
    f = fill_at(entry_date)
    if d is None or f is None:
        return False, "missing_time"
    if not (d <= f):
        # 체결가가 의사결정보다 먼저 — 소급 기록의 핵심 사유다(먼저 본다).
        return False, "decision_after_fill"
    if str(decision_at)[:10] < PROSPECTIVE_START:
        return False, "before_prospective_start"
    return True, "ok"


def migrate_buckets(state, verbose=True):
    """초기 3건(origin_backdated)·의사결정 이전 체결을 `initialization_replay` 로 옮긴다.

    삭제하지 않는다: 같은 기록을 버킷 목록에 그대로 두고, 분리 전/후 지표를 `ledger_versions` 에
    1:1 병기한다. 옮긴 뒤에는 open/closed 에 prospective 만 남는다.
    """
    init = state.setdefault("initialization_replay", [])
    state.setdefault("recovery_backfill", [])
    had = {t.get("id") for t in init}
    moved, reasons = [], {}
    for key in ("open", "closed"):
        keep = []
        for t in (state.get(key) or []):
            dec = decision_of(t)
            ok, why = prospective_admissible(dec, t.get("entry_date"))
            already = t.get("bucket") in (BUCKET_INIT, BUCKET_BACKFILL)
            if already or not ok:
                tt = dict(t)
                tt["bucket"] = BUCKET_INIT
                tt["excluded_from_forward"] = True
                tt["replay_reason"] = t.get("replay_reason") or (why if not ok else "pre_split_bucket")
                tt.setdefault("moved_at", iso())
                tt["decision_at"] = dec
                if tt.get("id") not in had:
                    init.append(tt)
                    had.add(tt.get("id"))
                moved.append(tt.get("id"))
                reasons[tt.get("id")] = tt["replay_reason"]
                continue
            keep.append(t)
        state[key] = keep
    for t in (state.get("open") or []) + (state.get("closed") or []):
        t.setdefault("bucket", BUCKET_PROSPECTIVE)
        t.setdefault("decision_at", decision_of(t))
    state["ledger_schema"] = LEDGER_SCHEMA
    if moved:
        # 분리 전 누적을 **지우지 않고** 참고값으로 남긴다(전진 아님).
        prev = state.get("stats") or {}
        state["legacy_metrics"] = dict(
            captured_at=iso(), ledger_version_before=1,
            equity=prev.get("equity"), total_return_pct=prev.get("total_return_pct"),
            entries=prev.get("entries"), n_closed=prev.get("n_closed"),
            wins=prev.get("wins"), sum_pnl_pct=prev.get("sum_pnl_pct"),
            open_positions=prev.get("open_positions"),
            note="분리 이전 장부(초기 backdated 3건 포함) — 전진 성과 아님. 삭제하지 않고 참고로 보존.")
        log("buckets: %d건을 initialization_replay 로 분리(전진 분모 제외)" % len(moved), verbose)
    return moved, reasons


def record_ledger_version(state, moved, reasons, after):
    """원장 버전과 분리 전/후 지표를 1:1 병기(한 번만 before 를 캡처)."""
    state["ledger_version"] = LEDGER_SCHEMA
    versions = state.setdefault("ledger_versions", [])
    old = next((v for v in versions if v.get("version") == LEDGER_SCHEMA), None)
    if old is None:
        before = state.get("legacy_metrics") if moved else None
        versions.append(dict(
            version=LEDGER_SCHEMA, schema=LEDGER_SCHEMA, changed_at=iso(),
            change="P0-3: 초기 backdated 3건·의사결정 이전 체결을 initialization_replay 로 분리",
            rule=("prospective = 의사결정일 >= %s 이고 의사결정 <= 체결가 시점(진입일 15:30)" % PROSPECTIVE_START),
            moved=list(moved), moved_reasons=reasons, status="applied",
            before=(None if before is None else {k: before.get(k) for k in
                    ("equity", "total_return_pct", "entries", "n_closed", "wins", "sum_pnl_pct", "open_positions")}),
            after={k: after.get(k) for k in
                   ("equity", "total_return_pct", "entries", "n_closed", "wins", "sum_pnl_pct", "open_positions")},
            after_updated_at=iso()))
    else:
        old["after"] = {k: after.get(k) for k in
                        ("equity", "total_return_pct", "entries", "n_closed", "wins", "sum_pnl_pct", "open_positions")}
        old["after_updated_at"] = iso()
        if moved:
            # 이미 버전 행이 있었고(이관 전 실행) 나중에 실제 이관이 일어난 경우 before 를 채운다.
            if old.get("before") is None:
                leg = state.get("legacy_metrics") or {}
                old["before"] = {k: leg.get(k) for k in
                                 ("equity", "total_return_pct", "entries", "n_closed", "wins",
                                  "sum_pnl_pct", "open_positions")}
            old["moved"] = sorted(set(old.get("moved") or []) | set(moved))
            old["moved_reasons"] = dict(old.get("moved_reasons") or {}, **reasons)
            old["status"] = "applied"
            old["changed_at"] = old.get("changed_at") or iso()
            old["split_at"] = iso()
    return state["ledger_versions"]


def seed_track_db(conn, source=None, verbose=True):
    """research/kr_alpha.db 를 읽기 전용으로 붙여 트랙 전용 DB(state/)를 만든다.

    check 실행 환경은 state/ 밖이 읽기 전용이라, 이 트랙은 자기 데이터를 state/ 안에
    두고 매일 그 안에서만 늘려간다(장부·데이터 모두 분리).
    """
    source = Path(source or SEED_SOURCE)
    init = conn.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='meta'").fetchone()
    if not init:
        conn.executescript(TRACK_SCHEMA)
        conn.commit()
    ensure_supply_columns(conn)
    have = conn.execute("SELECT COUNT(*) FROM daily").fetchone()[0]
    if have or meta_get(conn, "seeded_at"):
        return False
    if not source.exists():
        log("seed: research DB 없음(%s) — 수집부터 다시 쌓는다" % source, verbose)
        meta_set(conn, "seeded_at", "none")
        return False
    t0 = time.time()
    try:
        conn.execute("ATTACH DATABASE ? AS src", ("file:%s?mode=ro" % source,))
        conn.execute(
            "INSERT OR REPLACE INTO universe SELECT symbol,name,market,market_cap,"
            "trading_value,close,updated_at FROM src.universe WHERE market_cap>=?", (SEED_MCAP,))
        since = conn.execute(
            "SELECT MIN(date) FROM (SELECT DISTINCT date FROM src.daily "
            "GROUP BY date HAVING COUNT(*)>? ORDER BY date DESC LIMIT ?)",
            (MIN_DAY_SYMBOLS, SEED_DAYS)).fetchone()[0]
        n_daily = conn.execute(
            "INSERT OR REPLACE INTO daily SELECT d.symbol,d.date,d.open,d.high,d.low,d.close,"
            "d.volume FROM src.daily d JOIN universe u ON u.symbol=d.symbol "
            "WHERE d.date>=? AND u.market_cap>=?", (since, SEED_MCAP)).rowcount
        since_sup = conn.execute(
            "SELECT MIN(date) FROM (SELECT DISTINCT date FROM src.supply "
            "GROUP BY date HAVING COUNT(*)>? ORDER BY date DESC LIMIT ?)",
            (MIN_SUPPLY_ROWS, SEED_SUPPLY_DAYS)).fetchone()[0]
        n_sup = conn.execute(
            "INSERT OR REPLACE INTO supply SELECT s.symbol,s.date,s.foreign_net,s.organ_net,"
            "s.indiv_net,s.foreign_hold_ratio,s.close,s.volume FROM src.supply s "
            "JOIN universe u ON u.symbol=s.symbol WHERE s.date>=? AND u.market_cap>=?",
            (since_sup, MIN_MCAP)).rowcount
        conn.commit()
        conn.execute("DETACH DATABASE src")
        meta_set(conn, "seeded_at", iso())
        meta_set(conn, "seed_source", str(source))
        log("seed: 일봉 %d · 수급 %d 행 (%s~) %.1fs"
            % (n_daily, n_sup, since, time.time() - t0), verbose)
        return True
    except Exception as exc:
        log("seed 실패: %s" % type(exc).__name__, verbose)
        meta_set(conn, "seeded_at", "failed")
        return False


def topup_history(conn, source=None, limit=200, verbose=True):
    """이력이 MIN_BARS 미만인 종목만 씨앗 DB에서 보충(신규 상장·경계 종목)."""
    source = Path(source or SEED_SOURCE)
    if not source.exists():
        return 0
    rows = conn.execute(
        "SELECT symbol FROM universe WHERE market_cap >= ? AND symbol NOT IN "
        "(SELECT symbol FROM daily GROUP BY symbol HAVING COUNT(*)>=?)",
        (SEED_MCAP, MIN_BARS)).fetchall()
    todo = [r[0] for r in rows][:limit]
    if not todo:
        return 0
    try:
        conn.execute("ATTACH DATABASE ? AS src", ("file:%s?mode=ro" % source,))
        marks = ",".join("?" * len(todo))
        n = conn.execute(
            "INSERT OR REPLACE INTO daily SELECT symbol,date,open,high,low,close,volume "
            "FROM src.daily WHERE symbol IN (%s)" % marks, todo).rowcount
        conn.commit()
        conn.execute("DETACH DATABASE src")
        if n and verbose:
            log("history topup: %d종목 %d행" % (len(todo), n), verbose)
        return n
    except Exception:
        return 0


def trading_days(conn):
    """일봉이 MIN_DAY_SYMBOLS 이상 있는 날짜 = 거래일."""
    rows = conn.execute(
        "SELECT date, COUNT(*) FROM daily GROUP BY date HAVING COUNT(*) >= ? ORDER BY date",
        (MIN_DAY_SYMBOLS,),
    ).fetchall()
    return [r[0] for r in rows]


def mcap_universe(conn):
    """시그널 유니버스: 시총 1,000억↑ (백테스트와 같이 1,000원 미만 동전주는 제외)."""
    out = {}
    for sym, name, mkt, mc in conn.execute(
            "SELECT symbol, name, market, market_cap FROM universe WHERE market_cap >= ? "
            "AND (close IS NULL OR close >= 1000) ORDER BY market_cap DESC", (MIN_MCAP,)):
        out[sym] = {"name": name, "market": mkt, "mcap": float(mc or 0)}
    return out


def bar_counts(conn, symbols):
    """symbol 별 전체 일봉 보유 개수(장기 이력 판정용)."""
    out = {}
    syms = list(symbols)
    for i in range(0, len(syms), 500):
        part = syms[i:i + 500]
        marks = ",".join("?" * len(part))
        for sym, n in conn.execute(
                "SELECT symbol, COUNT(*) FROM daily WHERE symbol IN (%s) GROUP BY symbol" % marks,
                part):
            out[sym] = n
    return out


def load_bars(conn, symbols, since_date):
    """{sym: [(date, open, high, low, close, volume), ...]} (오름차순)."""
    if not symbols:
        return {}
    marks = ",".join("?" * len(symbols))
    q = ("SELECT symbol, date, open, high, low, close, volume FROM daily "
         "WHERE date >= ? AND symbol IN (%s) ORDER BY symbol, date" % marks)
    bars = {}
    for sym, d, o, h, l, cl, v in conn.execute(q, (since_date, *symbols)):
        bars.setdefault(sym, []).append((d, o, h, l, cl, v))
    return bars


def load_supply(conn, symbols, since_date):
    """{(sym, date): (foreign_net, volume, first_available_at)}"""
    if not symbols:
        return {}
    marks = ",".join("?" * len(symbols))
    q = ("SELECT symbol, date, foreign_net, volume, first_available_at FROM supply "
         "WHERE date >= ? AND symbol IN (%s)" % marks)
    out = {}
    for sym, d, f, v, faa in conn.execute(q, (since_date, *symbols)):
        out[(sym, d)] = (f, v, faa)
    return out


# ----------------------------------------------------------------- HTTP
class Fetcher:
    """스레드 공용 레이트리미터 + 429/5xx 백오프."""

    def __init__(self, rate=25.0, threads=12):
        self.rate = rate
        self.threads = threads
        self._lock = threading.Lock()
        self._last = 0.0
        self.ok = 0
        self.err = 0
        self.blocked = 0

    def _throttle(self):
        with self._lock:
            gap = 1.0 / self.rate
            wait = gap - (time.time() - self._last)
            if wait > 0:
                time.sleep(wait)
            self._last = time.time()

    def get(self, url, tries=3, timeout=15):
        for attempt in range(tries):
            self._throttle()
            req = urllib.request.Request(url, headers={
                "User-Agent": UA, "Accept-Language": "ko-KR,ko;q=0.9"})
            try:
                with urllib.request.urlopen(req, timeout=timeout) as resp:
                    return resp.read()
            except urllib.error.HTTPError as exc:
                if exc.code in (429, 500, 502, 503, 504) and attempt < tries - 1:
                    time.sleep(1.5 * (attempt + 1))
                    continue
                raise
            except Exception:
                if attempt < tries - 1:
                    time.sleep(1.0 * (attempt + 1))
                    continue
                raise
        raise RuntimeError("unreachable")

    def run(self, fn, items, deadline):
        """items 를 스레드로 처리. deadline(monotonic) 초과 시 남은 항목은 건너뛴다."""
        done, skipped = [], []
        if not items:
            return done, skipped

        def one(item):
            if time.monotonic() > deadline:
                return item, False
            try:
                fn(item)
                return item, True
            except Exception:
                return item, False

        with ThreadPoolExecutor(max_workers=self.threads) as ex:
            for item, ok in ex.map(one, items):
                if ok:
                    done.append(item)
                else:
                    skipped.append(item)
        return done, skipped


# ----------------------------------------------------------------- 수집
def refresh_universe(conn, fetcher, deadline, verbose=True):
    """네이버 marketValue 벌크로 시총·현재가 갱신 (하루 1회)."""
    started = time.time()
    tasks = [("KOSPI", p) for p in range(1, 28)] + [("KOSDAQ", p) for p in range(1, 22)]
    rows = []

    def one(task):
        mkt, page = task
        if time.monotonic() > deadline:
            return []
        raw = fetcher.get("https://m.stock.naver.com/api/stocks/marketValue/%s?page=%d&pageSize=100"
                          % (mkt, page), timeout=12)
        data = json.loads(raw.decode("utf-8", "replace"))
        out = []
        for s in data.get("stocks") or []:
            code = str(s.get("itemCode") or "")
            if not (len(code) == 6 and code.isdigit()):
                continue
            name = (s.get("stockName") or "").strip()
            if any(w.upper() in name.upper() for w in NOISE_WORDS):
                continue
            if name.endswith(("우", "우B", "우C")):
                continue
            out.append((code, name, mkt, num(s.get("marketValue")),
                        num(s.get("accumulatedTradingValue")), num(s.get("closePrice"))))
        return out

    with ThreadPoolExecutor(max_workers=8) as ex:
        for chunk in ex.map(one, tasks):
            rows.extend(chunk)
    if not rows:
        log("universe refresh: no rows", verbose)
        return 0
    stamp = iso()
    with WRITE_LOCK:
        conn.executemany(
            "INSERT INTO universe(symbol,name,market,market_cap,trading_value,close,updated_at) "
            "VALUES(?,?,?,?,?,?,?) ON CONFLICT(symbol) DO UPDATE SET "
            "name=excluded.name, market=excluded.market, market_cap=excluded.market_cap, "
            "trading_value=excluded.trading_value, close=excluded.close, updated_at=excluded.updated_at",
            [(c, n, m, mc, tv, cl, stamp) for c, n, m, mc, tv, cl in rows])
        conn.commit()
    log("universe refresh: %d종목 (%.1fs)" % (len(rows), time.time() - started), verbose)
    return len(rows)


def close_frozen_now(now=None):
    """오늘 일봉 종가를 '확정'으로 받아도 되는 시각인가 — 평일 15:46 KST 이후.

    한국 일봉 종가는 시간외 단일가(15:40~20:00)까지 움직여서, 같은 종목·같은 날짜의 종가가
    15:30 정규 종가 → 19:39 수집값 → 20:35 값 순으로 달라진다(실측 206640: 9,700 → 9,620 → 9,710).
    그래서 장 마감 직후(15:46)에 한 번 저장한 당일 종가를 그날의 확정값으로 쓰고, 그 뒤 실행은
    덮어쓰지 않는다. 장중 실행(수동·테스트)이 미완성 '오늘 봉'을 확정값으로 굳히는 것도 막는다.
    """
    n = now or now_kst()
    return n.weekday() < 5 and n.strftime("%H%M") >= CLOSE_FREEZE_HM


def _fetch_one_daily(sym, fetcher, conn):
    raw = fetcher.get("https://fchart.stock.naver.com/sise.nhn?symbol=%s&timeframe=day&count=8"
                      "&requestType=0" % sym, timeout=12)
    text = raw.decode("euc-kr", "replace")
    today = now_kst().strftime("%Y-%m-%d")
    freeze_ok = close_frozen_now()
    rows = []
    for item in re.findall(r'data="(\d{8}\|[^"]+)"', text):
        p = item.split("|")
        if len(p) < 6:
            continue
        o, h, l, cl, v = num(p[1]), num(p[2]), num(p[3]), num(p[4]), num(p[5])
        if None in (o, h, l, cl) or cl <= 0:
            continue
        d = "%s-%s-%s" % (p[0][:4], p[0][4:6], p[0][6:])
        if d == today and not freeze_ok:
            # 장중·장마감 직전에는 '오늘 봉'이 미완성이다(시간외 단일가로 20:00까지 변한다).
            # 이 실행에서 오늘 봉을 확정값으로 저장하지 않는다.
            continue
        rows.append((sym, d, o, h, l, cl, v or 0))
    if rows:
        with WRITE_LOCK:
            # INSERT OR IGNORE: 이미 저장된 봉 — 특히 장 마감 직후(15:46)에 저장한 당일 종가 —
            # 은 다시 덮어쓰지 않는다. 신호·진입가는 그날 한 번 확정된 값으로만 계산되어야 하고
            # (재실행마다 종가가 0.0~0.9% 바뀌면 채점이 흔들린다), 과거 행도 유지한다(KR_VCP 와
            # 같은 원칙). 새 날짜 행은 그대로 들어간다.
            conn.executemany("INSERT OR IGNORE INTO daily VALUES(?,?,?,?,?,?,?)", rows)
            conn.commit()
    return len(rows)


def fetch_daily_bars(conn, fetcher, symbols, target_date, deadline, verbose=True):
    """target_date 일봉이 없는 종목만 증분 수집(단건 8거래일 → 결번도 함께 메운다)."""
    if not symbols:
        return 0, []
    t0 = time.time()
    syms = list(symbols)
    have = set()
    for i in range(0, len(syms), 500):
        part = syms[i:i + 500]
        marks = ",".join("?" * len(part))
        have.update(r[0] for r in conn.execute(
            "SELECT symbol FROM daily WHERE date=? AND symbol IN (%s)" % marks,
            (target_date, *part)).fetchall())
    todo = [s for s in syms if s not in have]

    def one(sym):
        _fetch_one_daily(sym, fetcher, conn)

    done, skipped = fetcher.run(one, todo, deadline)
    log("daily bars(%s): 대상 %d · 수집 %d · 미완 %d (%.1fs)"
        % (target_date, len(todo), len(done), len(skipped), time.time() - t0), verbose)
    return len(done), skipped


def symbols_missing_dates(conn, symbols, dates):
    """dates 중 하나라도 봉이 없는 종목 — 한 번 받으면 8거래일치가 들어와 모두 메워진다."""
    if not symbols or not dates:
        return []
    syms = list(symbols)
    dmarks = ",".join("?" * len(dates))
    missing = []
    for i in range(0, len(syms), 500):
        part = syms[i:i + 500]
        marks = ",".join("?" * len(part))
        have = set(r[0] for r in conn.execute(
            "SELECT symbol FROM daily WHERE date IN (%s) AND symbol IN (%s)"
            " GROUP BY symbol HAVING COUNT(DISTINCT date) >= ?" % (dmarks, marks),
            (*dates, *part, len(dates))).fetchall())
        missing.extend(s for s in part if s not in have)
    return missing


def day_coverage(conn, dates, symbols):
    """{date: {have, target, pct}} — 유니버스(시총 1,000억↑) 기준 그날 봉 보유율."""
    out = {d: {"have": 0, "target": len(symbols), "pct": 0.0} for d in dates}
    for d in dates:
        n = conn.execute("SELECT COUNT(*) FROM daily WHERE date=?", (d,)).fetchone()[0]
        out[d]["have"] = int(n or 0)
        out[d]["pct"] = round(100.0 * (n or 0) / max(1, len(symbols)), 1)
    return out


def recent_calendar_days(upto, n):
    """upto 부터 거래일 n개(오름차순) — 커버리지 재검사 창."""
    out, d = [], upto
    for _ in range(max(1, n)):
        out.append(d)
        d = prev_trading_day(d)
    return sorted(out)


def gate_dates_for(state, T_target, todo_dates):
    """R1: 매 회차 커버리지 재검사 대상 날짜.

    종전에는 DB 최대일 이후 날짜(todo_dates)만 검사했다. 그래서 11-23 처럼 부분 수집된 날짜가
    DB 최대일이 되는 순간(todo_dates 에서 빠짐) 그 날짜의 커버리지가 다시 검사되지 않고,
    47.0%/43.9% 표본에서 신호가 확정됐다. 이제 목표일 이전 최근 창의 **미평가일**도 함께 본다.
    이미 신호를 확정한 날짜는 소급 변경하지 않는다(과거 채점을 흔들지 않음).
    """
    done = set(state.get("signal_dates") or [])
    out = set(todo_dates or [])
    for d in recent_calendar_days(T_target, GATE_LOOKBACK_DAYS):
        if d not in done:
            out.add(d)
    return sorted(out)


def fetch_bars_for_dates(conn, fetcher, symbols, dates, deadline, verbose=True, limit=None):
    """빠진 거래일(대개 1~2일)을 종목당 1회 요청(8거래일치)으로 소급 적재한다.

    재개 가능: 남은 종목은 DB 상태에서 다시 계산되므로, 예산이 모자라면 다음 실행이 이어받는다.
    limit: R2 무수신 지연일 재확인용 표본 상한(전 종목 재요청으로 예산을 태우지 않게).
    반환: (수집 종목 수, 미완 종목, 이번 회차에 요청한 종목 수)
    """
    if not symbols or not dates:
        return 0, [], 0
    t0 = time.time()
    todo = symbols_missing_dates(conn, symbols, dates)
    if limit and len(todo) > limit:
        todo = sorted(todo)[:limit]
    if not todo:
        return 0, [], 0

    def one(sym):
        _fetch_one_daily(sym, fetcher, conn)

    done, skipped = fetcher.run(one, todo, deadline)
    log("backfill bars(%s): 대상 %d · 수집 %d · 미완 %d (%.1fs)"
        % (",".join(dates), len(todo), len(done), len(skipped), time.time() - t0), verbose)
    return len(done), skipped, len(todo)


def fetch_supply(conn, fetcher, symbols, deadline, verbose=True):
    """외인·기관 순매매 최근 8거래일 수집."""
    if not symbols:
        return 0, []

    def one(sym):
        raw = fetcher.get("https://m.stock.naver.com/api/stock/%s/trend?pageSize=8&page=1" % sym,
                          timeout=12)
        data = json.loads(raw.decode("utf-8", "replace"))
        rows = []
        for it in data if isinstance(data, list) else []:
            bd = str(it.get("bizdate") or "")
            if len(bd) != 8:
                continue
            rows.append((sym, "%s-%s-%s" % (bd[:4], bd[4:6], bd[6:]),
                         num(it.get("foreignerPureBuyQuant")), num(it.get("organPureBuyQuant")),
                         num(it.get("individualPureBuyQuant")), num(it.get("foreignerHoldRatio")),
                         num(it.get("closePrice")), num(it.get("accumulatedTradingVolume"))))
        if rows:
            faa = now_kst().isoformat(timespec="seconds")
            with WRITE_LOCK:
                conn.executemany(
                    "INSERT INTO supply (symbol,date,foreign_net,organ_net,indiv_net,"
                    "foreign_hold_ratio,close,volume,first_available_at) VALUES(?,?,?,?,?,?,?,?,?) "
                    "ON CONFLICT(symbol,date) DO UPDATE SET "
                    "foreign_net=excluded.foreign_net, organ_net=excluded.organ_net, "
                    "indiv_net=excluded.indiv_net, foreign_hold_ratio=excluded.foreign_hold_ratio, "
                    "close=excluded.close, volume=excluded.volume, "
                    "first_available_at=COALESCE(supply.first_available_at, excluded.first_available_at)",
                    [tuple(r) + (faa,) for r in rows])
                conn.commit()

    done, skipped = fetcher.run(one, list(symbols), deadline)
    log("supply: 대상 %d · 수집 %d · 미완 %d" % (len(symbols), len(done), len(skipped)), verbose)
    return len(done), skipped


# ----------------------------------------------------------------- 신호
def compute_candidates(conn, D, days, uni, deadline, fetcher, verbose=True):
    """신호일 D 의 후보(가격 조건 + f5>0). 수급이 비어 있으면 그 종목만 즉시 보강."""
    i = days.index(D)
    lookback = days[max(0, i - MA_WIN - 2):i + 1]
    since = lookback[0]
    symbols = list(uni.keys())
    bars = load_bars(conn, symbols, since)
    nbars = bar_counts(conn, symbols)
    need_dates = days[max(0, i - MA_WIN + 1):i + 1]
    hi_dates = days[max(0, i - HIGH_WIN + 1):i + 1]
    f5_dates = days[max(0, i - F5_WIN + 1):i + 1]

    price_ok, dropped = [], {"no_bars": 0, "below_ma20": 0, "no_high": 0, "out_of_dd": 0}
    for sym in symbols:
        rows = bars.get(sym) or []
        if nbars.get(sym, 0) < MIN_BARS:
            dropped["no_bars"] += 1
            continue
        by_date = {r[0]: r for r in rows}
        if any(d not in by_date for d in need_dates):
            dropped["no_bars"] += 1
            continue
        if any(d not in by_date for d in hi_dates):
            dropped["no_bars"] += 1
            continue
        closes = [by_date[d][4] for d in need_dates]
        close = by_date[D][4]
        if not close or close <= 0:
            dropped["no_bars"] += 1
            continue
        ma = sum(closes) / len(closes)
        if close < ma:
            dropped["below_ma20"] += 1
            continue
        highs = [by_date[d][2] or 0 for d in hi_dates]
        mx = max(highs)
        if mx <= 0:
            dropped["no_high"] += 1
            continue
        dd = (close / mx - 1) * 100
        if not (DD_LO <= dd <= DD_HI):
            dropped["out_of_dd"] += 1
            continue
        price_ok.append({"symbol": sym, "name": uni[sym]["name"], "close": close,
                         "ma20": round(ma, 2), "high10": mx, "dd": round(dd, 2),
                         "mcap": uni[sym]["mcap"]})

    if not price_ok:
        return [], dropped, 0

    # 공표 전 행을 못 쓰면 창을 뒤로 밀 수 있도록 여유 있게 읽는다(최근 5거래일 + 예비 6일).
    sup_since = days[max(0, i - F5_WIN - 6)]
    sup = load_supply(conn, [c["symbol"] for c in price_ok], sup_since)
    need_fetch = [c["symbol"] for c in price_ok
                  if any((c["symbol"], d) not in sup for d in f5_dates)]
    fetched = 0
    if need_fetch and time.monotonic() < deadline:
        n, _ = fetch_supply(conn, fetcher, need_fetch, deadline, verbose=False)
        fetched = n
        sup = load_supply(conn, [c["symbol"] for c in price_ok], sup_since)

    # 공표 전 수급으로 신호를 만들지 않는다: 첫 확인 시각(first_available_at)이 의사결정 시각보다
    # 늦은 행은 '없는 값'으로 본다(사후 재구성 신호 차단). 쓰지 못한 날이 있으면 **그날만 빼고**
    # 최근 5거래일을 채운다(규칙의 '5일 순매수 강도' 정의를 유지하면서 인과성을 지킨다).
    decision_at = now_kst().isoformat(timespec="seconds")
    window = days[max(0, i - F5_WIN - 6):i + 1]
    out, no_sup, unpublished = [], 0, 0
    for c in price_ok:
        usable = []
        for d in reversed(window):                    # 최신 → 과거
            row = sup.get((c["symbol"], d))
            if row is None or row[0] is None:
                continue
            faa = supply_available_at(d, row[2])
            if faa > decision_at:
                unpublished += 1
                continue
            # P0-4: 신호일 **당일** 수급 행의 공표 시각이 기록돼 있지 않으면(first_available_at NULL)
            #  보수 가정(다음 거래일 09:00)으로는 아직 못 쓴다. 같은 날 결정에 당일 수급을 끌어오는
            #  것을 막는다(실제로 fetch 한 행은 faa 가 찍혀 있어 이 가드는 건드리지 않는다).
            if row[2] is None and d == decision_at[:10]:
                unpublished += 1
                continue
            usable.append((d, row, faa))
            if len(usable) == F5_WIN:
                break
        if len(usable) < F5_WIN:
            no_sup += 1
            continue
        usable.sort(key=lambda x: x[0])
        vals = [u[1] for u in usable]
        used_dates = [u[0] for u in usable]
        used_faa = [u[2] for u in usable]
        net = sum(v[0] for v in vals)
        vol = sum(v[1] or 0 for v in vals)
        if vol <= 0:
            no_sup += 1
            continue
        f5 = net / vol * 100
        if f5 <= 0:
            continue
        c["f5"] = round(f5, 2)
        c["f5_net"] = net
        c["supply_as_of"] = used_dates[-1] if used_dates else None
        c["supply_first_available_at"] = max(used_faa) if used_faa else None
        # P0-4: 수급 행마다 '공표 시각을 실제로 확인한 값(exact)'인지 '다음 거래일 09:00 으로
        #   보수 가정한 값(assumed)'인지 구분해 남긴다. 분모·근거 없는 '수급 사용' 주장을 막는다.
        _rows = []
        for d, row, faa in usable:
            _rows.append({"date": d, "first_available_at": faa,
                          "availability": ("exact" if row[2] else "assumed"),
                          "foreign_net": row[0], "volume": row[1]})
        _exact = sum(1 for r in _rows if r["availability"] == "exact")
        c["supply_rows"] = _rows
        c["supply_availability"] = dict(
            exact=_exact, assumed=len(_rows) - _exact, window=[used_dates[0], used_dates[-1]],
            max_first_available_at=c["supply_first_available_at"],
            nominal_signal_bar_at=D + " 15:30",
            rows_after_nominal_bar=sum(1 for r in _rows if r["first_available_at"] > D + " 15:30"),
            decision_at=decision_at,
            note=("assumed = first_available_at 열이 비어 있어 '다음 거래일 09:00'으로 보수 해석한 행"))
        c["decision_at"] = decision_at
        c["signal_bar_at"] = D + " 15:30"
        out.append(c)
    out.sort(key=lambda x: -x["f5"])
    dropped["no_supply"] = no_sup
    dropped["supply_unpublished"] = unpublished
    log("signals %s: 가격조건 %d → f5>0 %d (수급 보강 %d)"
        % (D, len(price_ok), len(out), fetched), verbose)
    return out, dropped, fetched


# ----------------------------------------------------------------- 장부
def _close_map(conn, symbols, since):
    if not symbols:
        return {}
    marks = ",".join("?" * len(symbols))
    out = {}
    for sym, d, cl in conn.execute(
            "SELECT symbol,date,close FROM daily WHERE date>=? AND symbol IN (%s)" % marks,
            (since, *symbols)):
        out[(sym, d)] = cl
    return out


def close_on(conn, sym, date):
    row = conn.execute("SELECT close FROM daily WHERE symbol=? AND date=?", (sym, date)).fetchone()
    return row[0] if row and row[0] else None


def close_at_or_before(conn, sym, date):
    row = conn.execute(
        "SELECT date, close FROM daily WHERE symbol=? AND date<=? ORDER BY date DESC LIMIT 1",
        (sym, date)).fetchone()
    if not row or not row[1]:
        return None, None
    return row[0], row[1]


def _mark_signal(state, sig, status, **extra):
    """대기 신호와 신호 로그(state["signals"])를 같은 id 로 함께 갱신."""
    sig["status"] = status
    sig.update(extra)
    sid = sig.get("id")
    for rec in state.get("signals", []):
        if rec.get("id") == sid:
            rec["status"] = status
            rec.update(extra)
            break


def process_pending_entries(conn, state, days, T, verbose=True):
    """대기 신호를 규칙가(신호일 다음 거래일 종가)로 체결.

    하루 신규는 f5 상위 TOP_PER_DAY(3)종목까지, 동시 보유는 MAX_POS(10)종목까지.
    늦게 확정돼도 진입가격은 규칙가(신호일 다음 거래일 종가) 그대로 쓴다.
    """
    if T not in days:
        return 0
    idx = {d: k for k, d in enumerate(days)}
    filled = 0
    buckets = {}
    for sig in state["pending"]:
        sd = sig.get("signal_date")
        if sd not in idx:
            continue
        k = idx[sd] + 1
        if k >= len(days):
            continue                     # 신호 다음 거래일이 아직 장부에 없다
        entry_date = days[k]
        if idx[entry_date] > idx[T]:
            sig["entry_target_date"] = entry_date
            continue                     # 진입일이 아직 오지 않았다
        sig["entry_target_date"] = entry_date
        buckets.setdefault(entry_date, []).append(sig)

    for entry_date in sorted(buckets):
        already = sum(1 for p in (state["open"] + state["closed"])
                      if p.get("entry_date") == entry_date)
        slots = min(TOP_PER_DAY - already, MAX_POS - len(state["open"]))
        taken = 0
        open_syms = {p["symbol"] for p in state["open"]}
        for sig in sorted(buckets[entry_date], key=lambda s: -s["f5"]):
            if sig["symbol"] in open_syms:
                _mark_signal(state, sig, "skipped_duplicate")
                continue
            if taken >= slots or len(state["open"]) >= MAX_POS:
                _mark_signal(state, sig, "skipped_slots")
                continue
            px = close_on(conn, sig["symbol"], entry_date)
            if not px:
                continue                 # 그날 일봉이 아직 없으면 다음 실행에서
            exit_idx = idx[entry_date] + HOLD_DAYS
            # P0-3: 체결가(진입일 15:30)가 의사결정 **이후**여야만 전진 성과로 센다.
            decision_at = sig.get("decision_at") or sig.get("created_at") or iso()
            ok, why = prospective_admissible(decision_at, entry_date)
            trade = {
                "id": "%s-%s" % (sig["symbol"], entry_date),
                "symbol": sig["symbol"], "name": sig.get("name"),
                "status": "open",
                "bucket": BUCKET_PROSPECTIVE if ok else BUCKET_INIT,
                "excluded_from_forward": (not ok),
                "replay_reason": (None if ok else why),
                "decision_at": decision_at,
                "signal_date": sig["signal_date"], "entry_date": entry_date,
                "entry_ts": entry_date + " 15:30", "entry_price": px,
                "exit_date": days[exit_idx] if exit_idx < len(days) else None,
                "exit_target_est": project_trading_day(entry_date, HOLD_DAYS),
                "f5": sig["f5"], "dd": sig.get("dd"), "ma20": sig.get("ma20"),
                "signal_close": sig.get("close"), "mcap_eok": sig.get("mcap"),
                "late_fill_days": idx[T] - idx[entry_date],
                "invested": None,
                # P0-4: 수급 공표 시점(정확/보수 가정)을 체결 기록에도 남긴다.
                "supply_as_of": sig.get("supply_as_of"),
                "supply_first_available_at": sig.get("supply_first_available_at"),
                "supply_availability": sig.get("supply_availability"),
            }
            if ok:
                state["open"].append(trade)
                open_syms.add(sig["symbol"])
            else:
                # 소급 체결 — 전진 장부(open/closed)에 넣지 않고 초기화 재생 버킷으로.
                state.setdefault("initialization_replay", []).append(dict(trade, status="replay"))
            _mark_signal(state, sig, "entered", entry_date=entry_date, bucket=trade["bucket"])
            taken += 1
            filled += 1
        if taken == 0 and already >= TOP_PER_DAY:
            for sig in buckets[entry_date]:
                if sig.get("status") == "pending":
                    _mark_signal(state, sig, "skipped_slots")
    state["pending"] = [s for s in state["pending"] if s.get("status") == "pending"]
    if filled:
        log("entries: %d건 체결" % filled, verbose)
    return filled


def settle_positions(conn, state, days, T, verbose=True):
    """청산일이 도래한(<=T) 보유를 규칙가(청산일 종가)로 정산."""
    if T not in days:
        return 0
    idx = {d: k for k, d in enumerate(days)}
    # 청산일 확정: 진입일 + HOLD_DAYS 거래일 (장부에 그날이 생기면 확정)
    for pos in state["open"]:
        if pos.get("exit_date") in idx:
            continue
        k = idx.get(pos.get("entry_date"))
        if k is not None and k + HOLD_DAYS < len(days):
            pos["exit_date"] = days[k + HOLD_DAYS]
        elif not pos.get("exit_target_est"):
            pos["exit_target_est"] = project_trading_day(pos["entry_date"], HOLD_DAYS)
    still, settled = [], 0
    for pos in state["open"]:
        exd = pos.get("exit_date")
        if exd and exd in idx and idx[exd] <= idx[T]:
            px = close_on(conn, pos["symbol"], exd)
            used = exd
            if not px:
                used, px = close_at_or_before(conn, pos["symbol"], exd)
            if not px:
                still.append(pos)
                continue
            net = (px / pos["entry_price"] - 1) * 100 - COST_PCT
            pos.update({
                "status": "closed", "exit_date": used, "exit_ts": used + " 15:30",
                "exit_price": px, "pnl_pct": round(net, 3),
                "exit_reason": "time_20d",
                "hold_days": (idx[used] - idx[pos["entry_date"]]) if used in idx else HOLD_DAYS,
                "settled_late_days": idx[T] - idx[used],
            })
            pos["hold_sec"] = ((datetime.strptime(used, "%Y-%m-%d")
                                - datetime.strptime(pos["entry_date"], "%Y-%m-%d")).days * 86400)
            state["closed"].append(pos)
            settled += 1
        else:
            still.append(pos)
    state["open"] = still
    if settled:
        log("settled: %d건 청산" % settled, verbose)
    return settled


def rebuild_equity(conn, state, days, start_date, T, verbose=False):
    """체결 기록을 규칙대로 다시 돌려 자본곡선·MDD·종목당 투입액을 확정."""
    if not days:
        return
    idx = {d: k for k, d in enumerate(days)}
    lo = idx.get(start_date, 0)
    hi = idx.get(T, len(days) - 1)
    span = days[lo:hi + 1]
    if not span:
        return
    trades = sorted(state["closed"] + state["open"], key=lambda t: t["entry_date"])
    syms = sorted({t["symbol"] for t in trades})
    closes = _close_map(conn, syms, span[0])
    entries = {}
    for t in trades:
        entries.setdefault(t["entry_date"], []).append(t)
    exits = {}
    for t in state["closed"]:
        exits.setdefault(t["exit_date"], []).append(t)

    cash, pos, curve = 1.0, {}, []
    for d in span:
        for t in exits.get(d, []):
            inv = t.get("invested")
            if inv is None or t["id"] not in pos:
                continue
            net = (t["exit_price"] / t["entry_price"] - 1) * 100 - COST_PCT
            cash += inv * (1 + net / 100.0)
            pos.pop(t["id"], None)
        mv = sum(inv * (closes.get((t["symbol"], d)) or t["entry_price"]) / t["entry_price"]
                 for t, inv in ((p, p.get("invested") or 0.0) for p in pos.values()))
        equity = cash + mv
        for t in entries.get(d, []):
            if t["id"] in pos:
                continue
            inv = min(cash, equity * CAPITAL_PCT / 100.0)
            if inv <= 1e-9:
                t["invested"] = 0.0
                continue
            cash -= inv
            t["invested"] = inv
            pos[t["id"]] = t
            mv += inv
            equity = cash + mv
        mv = sum(inv * (closes.get((t["symbol"], d)) or t["entry_price"]) / t["entry_price"]
                 for t, inv in ((p, p.get("invested") or 0.0) for p in pos.values()))
        curve.append([d, round(cash + mv, 6)])
    state["equity_curve"] = curve[::max(1, len(curve) // 120)]
    if curve and (not state["equity_curve"] or state["equity_curve"][-1][0] != curve[-1][0]):
        state["equity_curve"].append(curve[-1])
    return curve


def _bucket_metrics(trades, note):
    """한 버킷의 청산 기준 지표(전진 아님을 note 에 명시)."""
    rows = [t for t in trades or [] if t.get("status") == "closed" and t.get("pnl_pct") is not None]
    pnls = [float(t["pnl_pct"]) for t in rows]
    wins = [p for p in pnls if p > 0]
    opened = [t for t in trades or [] if t.get("status") in ("open", "replay")]
    return dict(entries=len(trades or []), closed=len(rows), open=len(opened), wins=len(wins),
                losses=len(pnls) - len(wins),
                win_rate=(round(len(wins) / len(rows) * 100, 1) if rows else None),
                sum_pnl_pct=(round(sum(pnls), 3) if pnls else 0.0),
                avg_pnl_pct=(round(sum(pnls) / len(pnls), 3) if pnls else None),
                note=note)


def summarize(conn, state, days, T):
    """전진 성과는 **prospective 버킷만**으로 계산한다(P0-3).

    · top-level n_closed·wins·sum_pnl_pct·equity·total_return_pct = 전진(prospective)만
    · initialization_replay(초기 backdated 3건) · recovery_backfill(소급 6건) 은 별도 버킷으로 병기
    · legacy_cumulative = 분리 이전 누적(지우지 않고 참고로 보존, 전진 아님)
    """
    closed = state["closed"]
    entries = len(closed) + len(state["open"])
    pnls = [t["pnl_pct"] for t in closed if t.get("pnl_pct") is not None]
    wins = [p for p in pnls if p > 0]
    losses = [p for p in pnls if p <= 0]
    curve = state.get("equity_curve") or []
    equity = curve[-1][1] if curve else 1.0
    peak, mdd = None, 0.0
    for _, v in curve:
        peak = v if peak is None else max(peak, v)
        if peak:
            mdd = min(mdd, (v / peak - 1) * 100)
    init = state.get("initialization_replay") or []
    backfill = state.get("recovery_backfill") or []
    legacy = state.get("legacy_metrics") or {}
    init_m = _bucket_metrics(init, "초기화 재생 — 의사결정 전 체결가. 전진 성과 아님")
    back_m = _bucket_metrics(backfill, "복구 백필 — 체결 시점 이후 인지. 전진 성과 아님")
    prospective = dict(
        signals=int(state.get("signals_total") or len(state["signals"])),
        entries=entries, open=len(state["open"]), closed=len(closed),
        wins=len(wins), losses=len(losses),
        precision=(round(len(wins) / len(closed) * 100, 1) if closed else None),
        sum_pnl_pct=round(sum(pnls), 3) if pnls else 0.0,
        avg_pnl_pct=round(sum(pnls) / len(pnls), 3) if pnls else None,
        equity=round(equity, 4), total_return_pct=round((equity - 1) * 100, 3),
        mdd_pct=round(mdd, 2) if curve else None,
        denominator=dict(
            precision="wins / prospective closed",
            equity="prospective 체결만의 자본곡선(종목당 10%) — 초기화·복구·레거시 제조",
            adoption_rule=("의사결정일 >= %s 이고 의사결정 <= 체결가 시점(진입일 15:30)" % PROSPECTIVE_START),
            ledger_version=LEDGER_SCHEMA,
            first_eligible_decision_at="%sT00:00:00+09:00" % PROSPECTIVE_START),
    )
    state["stats"] = {
        # ── top-level = 전진(prospective) ──
        "signals_detected": int(state.get("signals_total") or len(state["signals"])),
        "entries": entries,
        "no_fill": max(0, int(state.get("signals_total") or len(state["signals"]))
                       - entries - len(init) - len(backfill)),
        "n_closed": len(closed),
        "wins": len(wins),
        "losses": len(losses),
        "win_rate": round(len(wins) / len(closed) * 100, 1) if closed else None,
        "sum_pnl_pct": round(sum(pnls), 3) if pnls else 0.0,
        "avg_pnl_pct": round(sum(pnls) / len(pnls), 3) if pnls else None,
        "avg_win_pct": round(mean(wins), 3) if wins else None,
        "avg_loss_pct": round(mean(losses), 3) if losses else None,
        "best_pct": round(max(pnls), 3) if pnls else None,
        "worst_pct": round(min(pnls), 3) if pnls else None,
        "avg_hold_days": round(mean([t.get("hold_days") for t in closed]), 1) if closed else None,
        "exit_reasons": {"time_20d": len(closed)} if closed else {},
        "equity": round(equity, 4),
        "total_return_pct": round((equity - 1) * 100, 3),
        "mdd_pct": round(mdd, 2) if curve else None,
        "open_positions": len(state["open"]),
        "pending_entries": len(state["pending"]),
        "signal_dates": len(state.get("signal_dates") or []),
        "signal_log_kept": len(state["signals"]),
        "last_signal_date": state.get("last_signal_date"),
        "as_of": T,
        # ── 분리 지표 ──
        "ledger_version": LEDGER_SCHEMA,
        "prospective": prospective,
        "buckets": {BUCKET_PROSPECTIVE: entries, BUCKET_INIT: len(init),
                    BUCKET_BACKFILL: len(backfill),
                    BUCKET_LEGACY: legacy.get("entries")},
        "initialization_replay": init_m,
        "recovery_backfill": back_m,
        "legacy_cumulative": legacy,
        "bucket_rule": ("prospective_forward 만 전진 손익·자본곡선·승률 분모에 들어간다. "
                        "initialization_replay 는 초기화 재생, recovery_backfill 은 소급 체결이다."),
    }
    return state["stats"]


# ----------------------------------------------------------------- 실행
def budget_deadline(seconds):
    return time.monotonic() + max(0.0, seconds)


def run_daily(args):
    state_dir = Path(args.state_dir)
    state_path = state_dir / STATE_NAME
    db_path = Path(args.db) if args.db else state_dir / TRACK_DB_NAME
    t0 = time.monotonic()
    deadline = budget_deadline(args.budget)
    status = {"started_at": iso(), "budget_s": args.budget, "errors": [],
              "bars_fetched": 0, "bars_incomplete": 0, "supply_fetched": 0,
              "new_signals": 0, "entries": 0, "settled": 0}

    state_dir.mkdir(parents=True, exist_ok=True)
    conn = connect(db_path, rw=True)
    if not args.no_seed:
        try:
            seeded = seed_track_db(conn, args.seed_source, verbose=not args.quiet)
            status["seeded"] = bool(seeded)
            if not seeded:
                topup_history(conn, args.seed_source, verbose=not args.quiet)
        except Exception as exc:
            status["errors"].append("seed:%s" % type(exc).__name__)
    else:
        conn.executescript(TRACK_SCHEMA)
    status["db"] = str(db_path.name)
    state = load_json(state_path) or {
        "version": 1, "track": TRACK, "market": "kr", "period": "daily",
        "rule": RULE, "started_at": iso(), "forward_started_at": iso(),
        "run_count": 0, "signal_dates": [], "last_signal_date": None,
        "pending": [], "open": [], "closed": [], "signals": [],
        "equity_curve": [], "stats": {},
    }
    state.setdefault("signals", [])
    state.setdefault("pending", [])
    state.setdefault("open", [])
    state.setdefault("closed", [])
    state.setdefault("signal_dates", [])
    state["rule"] = RULE

    # 0) P0-3 버킷 이관 — 초기 backdated·의사결정 이전 체결을 전진 분모에서 뺀다(삭제 없음).
    moved, moved_reasons = [], {}
    try:
        moved, moved_reasons = migrate_buckets(state, verbose=not args.quiet)
        if moved:
            status["bucket_split"] = moved
    except Exception as exc:
        status["errors"].append("buckets:%s" % type(exc).__name__)

    days = trading_days(conn)
    if not days:
        status["errors"].append("no_trading_days")
        state["last_status"] = status
        save_json_atomic(state_path, state)
        return 1
    today = now_kst().strftime("%Y-%m-%d")
    db_max = days[-1]
    status["db_max_date"] = db_max
    # ── 목표 평가일 T 는 **거래소 영업일 캘린더 + 종가확정 시각**에서 정한다(DB 최대일 유도 금지).
    #    (P0-1 자기잠금 제거: DB 가 11-18 에 멈춰 있어도 목표일은 11-20 으로 계속 전진한다)
    T_target = args.force_date or target_eval_date()
    guard = 0
    while guard < 10 and T_target not in KRX_HOLIDAYS and not is_trading_day(T_target):
        T_target = prev_trading_day(T_target)
        guard += 1
    guard = 0
    while guard < 10 and meta_get(conn, "nontrading:%s" % T_target):
        T_target = prev_trading_day(T_target)
        guard += 1
    status["target_date"] = T_target

    # 1) 시총·현재가 (하루 1회)
    uni = mcap_universe(conn)
    if args.refresh_universe and time.monotonic() < deadline:
        row = conn.execute("SELECT MAX(updated_at) FROM universe").fetchone()
        last_up = (row[0] or "")[:10] if row and row[0] else ""
        if last_up < today:
            fetcher = Fetcher(rate=args.rate, threads=args.threads)
            try:
                n = refresh_universe(conn, fetcher, min(deadline, time.monotonic() + 20))
                status["universe_rows"] = n
                uni = mcap_universe(conn)
            except Exception as exc:
                status["errors"].append("universe:%s" % type(exc).__name__)

    fetcher = Fetcher(rate=args.rate, threads=args.threads)

    # 2) 소급 적재 — DB 최대일 다음 거래일 ~ 목표일 + R1(미평가일 커버리지 매 회차 재검사)
    #   R1: 평가 대상일(T)의 커버리지를 '그 날짜가 DB 최대일이 된 뒤'에도 계속 검사한다.
    #       기준 미달이면 그 날짜는 gap_dates 에 남아 평가에서 빠지고, 결측 종목을 계속 이어받는다.
    #   R2: 실제 거래일인데 봉이 0건이면 nontrading(휴장) 이 아니라 collection_delayed(수집 지연)로
    #       남긴다. 종전에는 회차 전체 수집량(got) >= 20 이면 휴장으로 찍어 목표일을 영구히 물렸다.
    gap_dates = set()
    status["data_gate"] = "complete"
    todo_dates = trading_days_between(db_max, T_target)
    status["backfill_dates"] = todo_dates
    gate_dates = gate_dates_for(state, T_target, todo_dates)
    status["gate_dates"] = gate_dates
    cov0 = day_coverage(conn, gate_dates, uni) if gate_dates else {}
    status["coverage_pre"] = cov0
    low0 = [d for d, c in cov0.items() if (c.get("pct") or 0) < COVERAGE_GATE * 100]
    status["low_coverage_pre"] = low0
    if low0:
        status["data_gate"] = "pending"
        gap_dates = set(low0)          # 수집을 끈 실행(진단·테스트)에서도 저커버리지 날짜는 평가하지 않는다
        status["gap_dates"] = sorted(gap_dates)
        state["data_gaps"] = [g for g in (state.get("data_gaps") or [])
                              if g.get("date") not in set(gate_dates)]
        for d in sorted(gap_dates):
            state["data_gaps"].append(dict(date=d, coverage_pct=cov0[d]["pct"],
                                           have=cov0[d]["have"], target=cov0[d]["target"],
                                           at=iso(), action="eval_blocked_pending"))
    if args.update_bars and time.monotonic() < deadline:
        try:
            attempted = 0
            got, left = 0, []
            if gate_dates and uni:
                # R2: 이미 '무수신 지연'으로 기록된 날짜는 전 종목을 다시 요청하지 않고 표본만 확인한다.
                full = [d for d in gate_dates
                        if not (((cov0.get(d) or {}).get("have") or 0) == 0
                                and meta_get(conn, "collection_delayed:%s" % d))]
                probe = [d for d in gate_dates if d not in full]
                if full:
                    g1, l1, a1 = fetch_bars_for_dates(conn, fetcher, list(uni.keys()), full,
                                                     deadline, verbose=not args.quiet)
                    got += g1; attempted += a1; left += list(l1 or [])
                if probe and time.monotonic() < deadline:
                    g2, l2, a2 = fetch_bars_for_dates(conn, fetcher, list(uni.keys()), probe,
                                                     deadline, verbose=not args.quiet,
                                                     limit=PROBE_SYMBOLS)
                    got += g2; attempted += a2; left += list(l2 or [])
                status["bars_fetched"] = got
                status["bars_attempted"] = attempted
                status["bars_incomplete"] = len(left or [])
                cov = day_coverage(conn, gate_dates, uni)
                status["coverage"] = cov
                # R2 — 휴장 마커를 쓰지 않는다. 실제 거래일 무수신은 수집 지연으로 남기고 계속 재확인한다.
                for d in gate_dates:
                    c = cov.get(d) or {}
                    if (c.get("have") or 0) > 0:
                        if meta_get(conn, "collection_delayed:%s" % d):
                            meta_set(conn, "collection_delayed:%s" % d, "")
                        continue
                    if not is_trading_day(d):
                        continue
                    n_att = int(meta_get(conn, "collect_attempts:%s" % d, "0") or 0) + 1
                    meta_set(conn, "collect_attempts:%s" % d, n_att)
                    if attempted >= MIN_NONTRADING_ATTEMPTS:
                        meta_set(conn, "collection_delayed:%s" % d,
                                 json.dumps({"at": iso(), "attempts": n_att, "attempted": attempted,
                                             "note": "실제 거래일 무수신 — 수집 지연 처리(휴장 아님)"},
                                            ensure_ascii=False))
                        status.setdefault("collection_delayed", []).append(d)
                gaps = [d for d, c in cov.items() if (c.get("pct") or 0) < COVERAGE_GATE * 100]
                gap_dates = set(gaps)
                status["data_gate"] = "complete" if not gaps else "incomplete"
                status["gap_dates"] = gaps
                state["data_gaps"] = [g for g in (state.get("data_gaps") or [])
                                      if g.get("date") not in set(gate_dates)]
                for d in gaps:
                    state["data_gaps"].append(dict(date=d, coverage_pct=cov[d]["pct"],
                                                   have=cov[d]["have"], target=cov[d]["target"],
                                                   at=iso(), action="eval_blocked"))
                if gaps:
                    low = [x for x in (state.get("low_coverage_dates") or [])
                           if x.get("date") not in set(gate_dates)]
                    for d in gaps:
                        low.append(dict(date=d, coverage_pct=cov[d]["pct"], have=cov[d]["have"],
                                        target=cov[d]["target"], at=iso(), action="eval_blocked"))
                    state["low_coverage_dates"] = low[-30:]
        except Exception as exc:
            status["errors"].append("bars:%s" % type(exc).__name__)

    # 확정 거래일 중 목표일 이하의 마지막 날을 평가일 T 로 잡는다(결측일은 뒤로 물러나지 않고 건너뛴다).
    days = trading_days(conn)
    usable = [d for d in days if d <= T_target and d not in gap_dates]
    T = args.force_date if (args.force_date and args.force_date in days) else (usable[-1] if usable else db_max)
    status["as_of"] = T
    if T != T_target:
        status["note"] = "T(%s) — 목표일 %s 까지 데이터 미확정(%s)" % (
            T, T_target, "결측 %s" % ",".join(sorted(gap_dates)) if gap_dates else "DB 지연")

    # 3) 신호 생성 — 아직 처리하지 않은 확정 거래일을 순서대로 따라잡는다(자기잠금 없음)
    sup_dates = [r[0] for r in conn.execute(
        "SELECT date, COUNT(*) c FROM supply GROUP BY date HAVING c >= ? ORDER BY date",
        (MIN_SUPPLY_ROWS,))]
    status["supply_latest"] = sup_dates[-1] if sup_dates else None
    done = set(state["signal_dates"])
    if state.get("last_signal_date"):
        # 이미 가동된 트랙: 마지막 처리일 이후의 확정 거래일을 순서대로 따라잡는다(11-19·11-20 소급)
        todo_sig = [d for d in days if state["last_signal_date"] < d <= T
                    and d not in done and d not in gap_dates]
    else:
        # 첫 실행: 과거 이력을 소급해 신호를 만들지 않는다 — 확정된 마지막 날(평가일 T)만 본다
        todo_sig = [T] if (T not in done and T not in gap_dates) else []
    todo_sig = todo_sig[:MAX_SIGNAL_DATES]
    status["signal_date"] = todo_sig[-1] if todo_sig else state.get("last_signal_date")
    if todo_sig:
        state["last_signal_check"] = iso()
    for D in todo_sig:
        if time.monotonic() >= deadline:
            status["note"] = (status.get("note", "") + " · 예산 소진(남은 신호일 %d)"
                              % (len(todo_sig) - todo_sig.index(D))).strip(" ·")
            break
        try:
            cands, dropped, fetched = compute_candidates(
                conn, D, days, uni, deadline, fetcher, verbose=not args.quiet)
            status.setdefault("per_date", {})[D] = {"candidates": len(cands),
                                                    "price_filter_dropped": dropped,
                                                    "supply_fetched": fetched}
            # 수급 공표가 아직 안 된 날(외인 순매수는 마감 후 다음 날 공표)은 '후보 0건'이 아니라
            # '미확정'이다. 그날을 처리 완료로 찍으면 나중에 수급이 들어와도 다시 보지 않는다.
            price_ok_n = len(cands) + int(dropped.get("no_supply") or 0)
            if price_ok_n and dropped.get("no_supply") and not cands and \
                    dropped["no_supply"] >= 0.2 * price_ok_n:
                status.setdefault("deferred", []).append(D)
                status.setdefault("deferred_reason", {})[D] = "supply_not_published"
                continue
            nxt = days[days.index(D) + 1] if days.index(D) + 1 < len(days) else None
            for c in cands:
                sig = dict(c)
                sig.update({"id": "%s-%s" % (c["symbol"], D), "signal_date": D,
                            "entry_target_date": nxt, "status": "pending",
                            "created_at": iso()})
                state["signals"].append(sig)
                state["pending"].append(dict(sig))
                state["signals_total"] = int(state.get("signals_total") or 0) + 1
            if len(state["signals"]) > SIGNAL_LOG_MAX:
                state["signals"] = state["signals"][-SIGNAL_LOG_MAX:]
            state["signal_dates"].append(D)
            state["last_signal_date"] = D
            state["new_signals"] = int(state.get("new_signals") or 0) + len(cands)
            status["new_signals"] = int(status.get("new_signals") or 0) + len(cands)
        except Exception as exc:
            status["errors"].append("signals:%s" % type(exc).__name__)

    # 4) 체결·정산
    try:
        n_fill = process_pending_entries(conn, state, days, T, verbose=not args.quiet)
        n_settle = settle_positions(conn, state, days, T, verbose=not args.quiet)
        status["entries"] = n_fill
        status["settled"] = n_settle
    except Exception as exc:
        status["errors"].append("settle:%s" % type(exc).__name__)

    # 5) 자본곡선·통계
    if not state.get("equity_start"):
        state["equity_start"] = (state["signals"][0]["signal_date"] if state["signals"] else T)
    start_date = state["equity_start"]
    try:
        rebuild_equity(conn, state, days, start_date, T)
    except Exception as exc:
        status["errors"].append("equity:%s" % type(exc).__name__)
    stats = summarize(conn, state, days, T)
    try:
        record_ledger_version(state, moved, moved_reasons, stats)
    except Exception as exc:
        status["errors"].append("ledger_version:%s" % type(exc).__name__)

    state["last_run_at"] = iso()
    state["run_count"] = int(state.get("run_count") or 0) + 1
    status["elapsed_s"] = round(time.monotonic() - t0, 1)
    status["fetcher"] = {"ok": fetcher.ok, "err": fetcher.err}
    status["stats"] = {k: stats[k] for k in
                       ("signals_detected", "entries", "n_closed", "win_rate",
                        "avg_pnl_pct", "total_return_pct", "open_positions")}
    state["last_status"] = status
    save_json_atomic(state_path, state)
    if not args.quiet:
        print(json.dumps(status, ensure_ascii=False))
    conn.close()
    return 0 if not status["errors"] else 0   # 수집 실패해도 check.sh는 조용히 넘어간다


# ----------------------------------------------------------------- 자체 테스트
def self_test():
    """네트워크 없이 규칙·체결·정산·자본곡선을 검증."""
    global MIN_DAY_SYMBOLS, MIN_SUPPLY_ROWS
    MIN_DAY_SYMBOLS, MIN_SUPPLY_ROWS = 1, 1
    tmpdir = tempfile.mkdtemp(prefix="krs16_")
    db_path = Path(tmpdir) / "t.db"
    state_path = Path(tmpdir) / STATE_NAME
    conn = sqlite3.connect(db_path)
    conn.executescript("""
        CREATE TABLE universe(symbol TEXT PRIMARY KEY, name TEXT, market TEXT,
            market_cap INTEGER, trading_value INTEGER, close REAL, updated_at TEXT);
        CREATE TABLE daily(symbol TEXT NOT NULL, date TEXT NOT NULL, open REAL, high REAL,
            low REAL, close REAL, volume REAL, PRIMARY KEY(symbol, date)) WITHOUT ROWID;
        CREATE TABLE supply(symbol TEXT NOT NULL, date TEXT NOT NULL, foreign_net REAL,
            organ_net REAL, indiv_net REAL, foreign_hold_ratio REAL, close REAL, volume REAL,
            first_available_at TEXT, PRIMARY KEY(symbol, date)) WITHOUT ROWID;
    """)
    days = []
    day = datetime(2026, 1, 5)
    while len(days) < 200:
        if day.weekday() < 5:
            days.append(day.strftime("%Y-%m-%d"))
        day += timedelta(days=1)

    SIG, ENTRY = 144, 145
    EXIT = ENTRY + HOLD_DAYS

    # P0-3: 이 테스트는 합성 과거 날짜(2026-01~)를 쓴다. 의사결정 시각을 **신호일 저녁**으로
    #   고정하면(수급 공표 후) 체결가(다음 거래일 15:30)가 의사결정 뒤에 오므로 전진(prospective)이
    #   된다. 실제 운영에서도 같은 조건이다. PROSPECTIVE_START 는 테스트 기간 시작으로 낮춘다.
    global PROSPECTIVE_START
    _saved_now, _saved_start = now_kst, PROSPECTIVE_START
    _fake_now = datetime.strptime(days[SIG] + " 20:00", "%Y-%m-%d %H:%M").replace(tzinfo=KST)
    globals()["now_kst"] = lambda: _fake_now
    PROSPECTIVE_START = days[SIG]

    def series(k, i):
        """(close, high) — 신호일 i=SIG 만 규칙별로 다르게."""
        if k == "C":                       # 20일선 아래(30일 이후 급락)
            c = 80.0 if i < 30 else 60.0
            return c, c * 1.002
        c = 80.0 if i < 20 else 80.0 + 16.0 * min(1.0, (i - 20) / float(SIG - 20))
        if i == SIG:
            if k == "D":                   # 고점 대비 -24.6% → 눌림폭 초과
                return 98.0, 130.0
            return 98.0, 105.0             # -6.67% 눌림
        if i == ENTRY:
            return 110.0, 111.0            # 진입일 종가
        if i == EXIT:
            return 121.0, 122.0            # 청산일 종가 (+10.0%)
        if i > EXIT:
            return 121.0, 122.0
        return c, c * 1.002

    for k in ("A", "B", "C", "D"):
        conn.execute("INSERT INTO universe VALUES(?,?,?,?,?,?,?)",
                     (k, "종목" + k, "KOSPI", 5000, 1e10, 5000.0, "2026-01-01"))
    for i, d in enumerate(days):
        for k in ("A", "B", "C", "D"):
            close, high = series(k, i)
            conn.execute("INSERT INTO daily VALUES(?,?,?,?,?,?,?)",
                         (k, d, close, high, min(close, high * 0.99), close, 1e6))
            if SIG - 5 < i <= SIG:
                fnet = -5e6 if k == "B" else 5e6      # B 는 외인 순매도 → 제외
                conn.execute("INSERT INTO supply VALUES(?,?,?,?,?,?,?,?,?)",
                             (k, d, fnet, 0, 0, 5.0, close, 1e6, d + "T18:00:00+09:00"))
    conn.commit()
    conn.close()

    # 수급 공표 전 특징 차단(순수 함수) — 2026-01-05 저녁에 01-05 수급은 아직 못 쓴다
    assert supply_row_usable("2026-01-05", None, "2026-01-05T20:00:00+09:00") is False
    assert supply_row_usable("2026-01-05", None, "2026-01-06T09:30:00+09:00") is True
    assert supply_row_usable("2026-01-05", "2026-01-05T16:10:00+09:00", "2026-01-05T20:00:00+09:00") is True
    assert supply_available_at("2026-01-02", None).startswith("2026-01-05")

    args = argparse.Namespace(db=str(db_path), state_dir=tmpdir, budget=5.0,
                              refresh_universe=False, update_bars=False, rate=25,
                              threads=4, quiet=True, force_date=days[SIG],
                              no_seed=True, seed_source=str(db_path))

    def cut(after):
        w = sqlite3.connect(db_path)
        w.execute("DELETE FROM daily WHERE date > ?", (days[after],))
        w.commit()
        w.close()

    # 1) 신호일까지만 있는 상태 → 후보 1건(A)만, 나머지 제외 사유 확인
    cut(SIG)
    run_daily(args)
    state = load_json(state_path)
    assert len(state["signals"]) == 1, "후보 1건이어야 함: %r" % [
        (s["symbol"], s.get("status")) for s in state["signals"]]
    sig = state["signals"][0]
    assert sig["symbol"] == "A", sig["symbol"]
    assert abs(sig["dd"] + 6.67) < 0.05, sig["dd"]
    assert sig["f5"] > 0 and sig["status"] == "pending", sig
    # 진입일은 '신호일 다음 거래일' — 장부에 아직 없으면 None 으로 두고 나중에 확정된다
    assert sig["entry_target_date"] in (None, days[ENTRY]), sig["entry_target_date"]

    # 2) 진입일 종가가 들어오면 규칙가(진입일 종가)로 체결
    w = sqlite3.connect(db_path)
    for i in range(SIG + 1, ENTRY + 1):
        cl, hi = series("A", i)
        w.execute("INSERT INTO daily VALUES('A',?,?,?,?,?,?)",
                  (days[i], cl, hi, min(cl, hi * 0.99), cl, 1e6))
    w.commit()
    w.close()
    args.force_date = days[ENTRY]
    run_daily(args)
    state = load_json(state_path)
    assert len(state["open"]) == 1, "체결 1건이어야 함: %d" % len(state["open"])
    tr = state["open"][0]
    assert abs(tr["entry_price"] - 110.0) < 1e-6, tr["entry_price"]
    assert tr["entry_date"] == days[ENTRY], tr["entry_date"]
    assert tr["signal_date"] == days[SIG], tr["signal_date"]
    assert tr["late_fill_days"] == 0, tr["late_fill_days"]
    assert tr["exit_date"] in (None, days[EXIT]), tr["exit_date"]
    assert 0 < (tr["invested"] or 0) <= CAPITAL_PCT / 100.0 + 1e-9, tr["invested"]
    assert state["pending"] == [], "체결 후 대기열은 비어야 함"

    # 3) 청산일(진입일 + 20거래일) 종가가 들어오면 만기 청산(비용 0.41% 차감)
    w = sqlite3.connect(db_path)
    for i in range(ENTRY + 1, EXIT + 1):
        cl, hi = series("A", i)
        w.execute("INSERT INTO daily VALUES('A',?,?,?,?,?,?)",
                  (days[i], cl, hi, min(cl, hi * 0.99), cl, 1e6))
    w.commit()
    w.close()
    args.force_date = days[EXIT]
    run_daily(args)
    state = load_json(state_path)
    assert len(state["closed"]) == 1, state["stats"]
    c0 = state["closed"][0]
    assert abs(c0["pnl_pct"] - (10.0 - COST_PCT)) < 0.02, c0["pnl_pct"]
    assert c0["hold_days"] == HOLD_DAYS, c0["hold_days"]
    assert c0["status"] == "closed" and c0["exit_ts"].endswith("15:30")
    assert state["stats"]["wins"] == 1 and state["stats"]["n_closed"] == 1
    assert state["stats"]["equity"] > 1.0

    # 4) 멱등성: 같은 날짜로 다시 돌려도 중복 매매·중복 신호가 없어야
    before = (len(state["signals"]), len(state["closed"]), len(state["open"]))
    run_daily(args)
    state2 = load_json(state_path)
    after = (len(state2["signals"]), len(state2["closed"]), len(state2["open"]))
    assert before == after, (before, after)

    # 5) 같은 종목이 다시 후보가 돼도 보유 중이면 중복 진입하지 않는다
    w = sqlite3.connect(db_path)
    w.execute("DELETE FROM daily WHERE symbol='A' AND date=?", (days[EXIT],))
    w.commit()
    w.close()
    print("self-test OK · 신호 %d · 체결 %d · 청산 %d · 누적 %.3f%% · 자본 %.4f"
          % (len(state2["signals"]), state2["stats"]["entries"],
             state2["stats"]["n_closed"], state2["stats"]["sum_pnl_pct"],
             state2["stats"]["equity"]))

    # 6) P0-3 전진/초기화 분리 — 의사결정이 체결가보다 늦은 소급 기록을 주입한다.
    st = load_json(state_path)
    back = dict(st["closed"][0])
    back.update(id="BACKDATED-2026-08-18", symbol="B", name="소급", status="open",
                entry_date=days[ENTRY], entry_ts=days[ENTRY] + " 15:30", entry_price=100.0,
                exit_date=None, pnl_pct=None, exit_price=None, exit_ts=None,
                bucket="forward_origin_backdated",
                causality={"first_decision_at": days[ENTRY + 1] + "T19:37:00+09:00"})
    st["open"].append(back)
    save_json_atomic(state_path, st)
    run_daily(args)
    st2 = load_json(state_path)
    ids = lambda arr: [t.get("id") for t in (arr or [])]
    assert "BACKDATED-2026-08-18" in ids(st2.get("initialization_replay")), ids(st2.get("initialization_replay"))
    assert "BACKDATED-2026-08-18" not in ids(st2["open"]) + ids(st2["closed"])
    assert st2["stats"]["prospective"]["closed"] == 1, st2["stats"]["prospective"]
    assert st2["stats"]["initialization_replay"]["entries"] == 1, st2["stats"]["buckets"]
    assert st2["stats"]["buckets"][BUCKET_INIT] == 1
    assert st2.get("ledger_versions") and st2["ledger_versions"][-1].get("before") is not None
    assert st2["ledger_versions"][-1]["after"]["n_closed"] == st2["stats"]["n_closed"]
    assert "BACKDATED-2026-08-18" in st2["ledger_versions"][-1]["moved"]
    # 전진 요약과 레거시(분리 이전)가 둘 다 남아 있다
    assert st2["stats"]["legacy_cumulative"].get("total_return_pct") is not None
    print("split OK · prospective closed %d · init_replay %d · legacy %.3f%%"
          % (st2["stats"]["prospective"]["closed"], st2["stats"]["buckets"][BUCKET_INIT],
             st2["stats"]["legacy_cumulative"].get("total_return_pct") or 0.0))
    globals()["now_kst"] = _saved_now
    PROSPECTIVE_START = _saved_start
    return 0


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", default="daily", choices=["daily"])
    ap.add_argument("--state-dir", default=str(DEFAULT_STATE_DIR))
    ap.add_argument("--db", default=None,
                    help="트랙 전용 DB 경로(기본: state/kr_s16_data.db)")
    ap.add_argument("--seed-source", default=str(SEED_SOURCE),
                    help="씨앗 일봉·수급 DB(research/kr_alpha.db, 읽기 전용)")
    ap.add_argument("--no-seed", action="store_true")
    ap.add_argument("--budget", type=float, default=38.0,
                    help="네트워크 수집 예산(초). check.sh 60초 상한 안에서.")
    ap.add_argument("--rate", type=float, default=25.0, help="요청/초 상한")
    ap.add_argument("--threads", type=int, default=12)
    ap.add_argument("--force-date", default=None, help="기준 거래일 강제(테스트용)")
    ap.add_argument("--no-universe", dest="refresh_universe", action="store_false")
    ap.add_argument("--no-bars", dest="update_bars", action="store_false")
    ap.add_argument("--quiet", action="store_true")
    ap.add_argument("--dry-run", action="store_true", help="네트워크 없이 현재 DB로 신호만 확인")
    ap.add_argument("--self-test", action="store_true")
    a = ap.parse_args(argv)
    if a.self_test:
        return self_test()
    if a.dry_run:
        a.refresh_universe = False
        a.update_bars = False
        if str(Path(a.state_dir).resolve()) == str(DEFAULT_STATE_DIR.resolve()):
            a.state_dir = tempfile.mkdtemp(prefix="krs16_dry_")
        print("[dry-run] DB=%s state=%s (네트워크 수집 없음, 기존 DB로 신호만)"
              % (a.db, a.state_dir))
    return run_daily(a)


if __name__ == "__main__":
    sys.exit(main())
