#!/usr/bin/env python3
"""KR_VCP 전진검증(모의) — 한국장 Minervini VCP 일봉 스윙 트랙.

research/history_report.md §5 후보 1 의 규칙을 **그대로 고정**해 매일 장 마감 후
신호를 만들고, 다음 거래일 시가에 진입하는 전진(paper) 검증을 무과금으로 채점한다.
5분 단타 트랙(KR_S3, forward_trades.json)과 S16 스윙 트랙(forward_trades_kr_s16.json)과
완전히 분리된 장부(state/forward_trades_kr_vcp.json)를 쓴다.

규칙 (research/history_daily_lab.py 의 VCP 와 동일 — 백테스트 n=454 · 비용후 +3.59%/거래 · OOS +4.32%)
  1) 유니버스   : KOSPI·KOSDAQ 일봉 260봉 이상 · 종가 중앙값 1,000원 이상 · 우선주 제외
                 (연구 DB 의 KOSPI·KOSDAQ 전 종목 = 백테스트와 같은 모집단)
  2) 신호일 D   : ① 추세 템플릿  종가 > 50일선 > 150일선 > 200일선, 200일선 20일 전보다 상승,
                                종가 ≥ 52주고점×0.75, 52주저점 대비 +25% 이상
                 ② 수축       20일 변동폭 표준편차 / 60일 ≤ 0.80,  5일 평균거래량 / 50일 ≤ 0.95
                 ③ 돌파       종가 > 직전 20일 최고가,  거래량 ≥ 20일 평균 × 1.5
  3) 진입       : 신호일 **다음 거래일 시가** (백테스트 simulate 와 동일)
  4) 청산       : 2.5×ATR14 초기 손절 + 2.5×ATR14 트레일링, 최대 60거래일(보유 봉 종가), 갭은 시가 체결
  5) 비용       : 왕복 0.41% (수수료+거래세+슬리피지) 차감 후 순손익
  6) 포지션     : 종목당 동시 1포지션(백테스트와 동일). 자본·동시보유 제한은 모델링하지 않는다.

데이터 (모두 무과금 파이썬, 하루 1회 장 마감 후)
  · state/kr_vcp_data.db : 트랙 전용 일봉 DB. 최초 1회 research/history_data.db(연구 DB,
    읽기 전용)의 KOSPI·KOSDAQ 일봉을 그대로 복사해 씨앗으로 쓰고(백테스트와 같은 계열),
    이후 매일 네이버 fchart 일봉으로 '아직 없는 종목'만 증분 수집한다.
  · 기존 5분 파이프라인(kr_1m.db)·forward_trades.json·forward_trades_kr_s16.json 은
    읽지도 쓰지도 않는다.

설계 원칙
  * lookahead 없음: 신호일 D 의 일봉이 **확정된 뒤에만** 신호를 만들고, 진입은 규칙이 정한
    D+1 시가를 쓴다. 신호 계산에 D 이후 봉은 절대 쓰지 않는다.
  * 멱등: 날짜 단위로 처리하고 평가일(last_evaluated_date)을 남겨 여러 번 불러도 중복 매매가
    생기지 않는다. 보유 포지션은 매번 entry_date~as_of 봉으로 처음부터 재계산한다.
  * 60초 셸 상한: 네트워크는 --budget(기본 30초) 안에서만 쓰고, 남은 종목은 다음 실행이 이어받는다.
  * 하루 1회 가드: 새 일봉이 없으면 DB 조회 몇 번으로 즉시 끝난다(네트워크 0회).

사용
  python3 research/forward_tracker_kr_vcp.py --mode daily --state-dir <action>/state --budget 30
  python3 research/forward_tracker_kr_vcp.py --mode daily --state-dir <dir> --dry-run   # 네트워크 없이
  python3 research/forward_tracker_kr_vcp.py --self-test                                # 네트워크 없이 자체검증
"""

import argparse
import json
import os
import re
import sqlite3
import sys
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
from numpy.lib.stride_tricks import sliding_window_view

from krx_calendar import (is_trading_day, prev_trading_day, target_eval_date,  # noqa: E402
                          trading_days_between)

KST = timezone(timedelta(hours=9))
WORKSPACE = Path(__file__).resolve().parent.parent
DEFAULT_STATE_DIR = WORKSPACE / "scheduled-actions" / "🇰🇷-한국주식-패턴-분석" / "state"
STATE_NAME = "forward_trades_kr_vcp.json"
TRACK_DB_NAME = "kr_vcp_data.db"
SEED_DB = WORKSPACE / "research" / "history_data.db"

TRACK = "KR_VCP"
COST_PCT = 0.41          # 왕복 비용(%)
HOLD_BARS = 60           # 진입일 포함 최대 60거래일
TRAIL_ATR = 2.5          # 트레일링 폭(ATR14 배수)
STOP_ATR = 2.5           # 초기 손절 폭(ATR14 배수)
MIN_BARS = 260           # 백테스트와 동일(장기 이력이 없는 신규상장 제외)
MIN_PRICE = 1000.0       # 동전주 제외(종가 중앙값 기준)
MIN_DAY_SYMBOLS = 400    # 이 이상 종목이 있는 날짜만 '거래일'로 인정
MIN_COVERAGE = 0.90      # 이 비율 이상 종목에 그날 봉이 있어야 그날을 평가한다
MAX_EVAL_DATES = 10      # 한 실행에서 최대 며칠치 신호를 따라잡을지
CHUNK_SYMBOLS = 200      # 한 시도가 다루는 종목 수(체크포인트 단위)
MAX_ATTEMPTS_PER_DAY = 24  # 같은 날 수집 시도 상한(5분 회차 2시간) — '4회 소진 뒤 대기만' 결함 수정
STALL_ATTEMPTS = 3       # 진전 없이 이 횟수만큼 시도하면 상태를 stalled 로 명시(휴장·응답불능 구분)

UA = ("Mozilla/5.0 (Linux; Android 13; SM-S911N) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/120.0 Mobile Safari/537.36")
NOISE_WORDS = ("ETN", "ETF", "스팩", "인버스", "레버리지", "선물", "합성", "TR", "KODEX",
               "TIGER", "KBSTAR", "ARIRANG", "HANARO", "SOL ", "ACE ", "PLUS ")
PREF_CODE = re.compile(r"\d?우[BC]?$")      # 우선주 제외(load_market 과 동일)

RULE = {
    "name": "KR_VCP 변동성 축소 돌파 (Minervini VCP)",
    "universe": "KOSPI·KOSDAQ 일봉 260봉 이상 · 종가 중앙값 1,000원 이상 · 우선주 제외",
    "signal": ("추세 템플릿(종가>50>150>200일선·200일선 상승·52주고점 75% 이상·52주저점 +25% 이상) "
               "+ 변동성/거래량 수축(20일 변동폭 표준편차/60일 ≤0.80·5일/50일 거래량 ≤0.95) "
               "+ 20일 고점 돌파(종가>직전 20일 최고가·거래량 ≥ 20일평균×1.5)"),
    "entry": "신호일 다음 거래일 시가",
    "exit": "2.5×ATR14 트레일링 손절 · 최대 60거래일",
    "cost_pct": COST_PCT,
    "hold_days": HOLD_BARS,
    "stop_atr": STOP_ATR,
    "trail_atr": TRAIL_ATR,
    "backtest": {"n": 454, "avg_pct": 3.59, "oos_pct": 4.32, "vs_market_pp": 3.85},
}


# ----------------------------------------------------------------- 유틸
def now_kst():
    return datetime.now(KST)


def iso(ts=None):
    return (ts or now_kst()).replace(microsecond=0).isoformat()


def log(msg, verbose=True):
    if verbose:
        print(msg, flush=True)


def num(v):
    try:
        s = str(v).replace(",", "").replace("%", "").strip()
        if s in ("", "N/A", "None", "null", "-"):
            return None
        return float(s)
    except Exception:
        return None


def load_json(path, default=None):
    try:
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)
    except Exception:
        return default


def save_json(path, data):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(data, fh, ensure_ascii=False, indent=2)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)


def est_exit_date(entry_date):
    """진입일부터 60거래일(주말 제외 근사) 뒤 날짜 — 표시용 추정."""
    try:
        d = datetime.strptime(entry_date, "%Y-%m-%d")
    except Exception:
        return None
    n = 0
    while n < HOLD_BARS:
        d += timedelta(days=1)
        if d.weekday() < 5:
            n += 1
    return d.strftime("%Y-%m-%d")


# ----------------------------------------------------------------- DB
SCHEMA = """
CREATE TABLE IF NOT EXISTS daily (
    symbol TEXT NOT NULL,
    date   TEXT NOT NULL,
    open REAL, high REAL, low REAL, close REAL, volume REAL,
    PRIMARY KEY (symbol, date)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS symbols (
    symbol TEXT PRIMARY KEY,
    name TEXT,
    market TEXT,
    note TEXT
);
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT
);
"""


WRITE_LOCK = threading.Lock()   # 수집 스레드가 같은 연결로 쓰므로 쓰기만 직렬화한다


def db_open(path):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    # P0-2 원인 둘: 수집은 워커 스레드가 하는데 연결이 check_same_thread=True 였다.
    # 모든 INSERT 가 ProgrammingError 로 죽어 '완료 0 / 남음 980' 이 반복됐다(예외는 조용히 삼켜짐).
    conn = sqlite3.connect(str(path), timeout=30, check_same_thread=False)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.executescript(SCHEMA)
    conn.commit()
    return conn


def meta_get(conn, key, default=None):
    try:
        row = conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return row[0] if row else default
    except sqlite3.Error:
        return default


def meta_set(conn, key, value):
    conn.execute("INSERT INTO meta(key, value) VALUES(?, ?) "
                 "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, str(value)))
    conn.commit()


def seed_from_research(conn, verbose=True):
    """연구 DB(research/history_data.db)의 KOSPI·KOSDAQ 일봉을 트랙 DB 로 1회 복사한다.

    백테스트와 **같은 데이터 계열**에서 출발해야 전진검증이 의미를 가진다. 읽기 전용.
    """
    if not SEED_DB.exists():
        return {"seeded": False, "error": "seed_db_missing"}
    t0 = time.time()
    try:
        conn.execute("ATTACH DATABASE ? AS r", ("file:%s?mode=ro" % SEED_DB,))
        conn.execute(
            "INSERT OR IGNORE INTO daily(symbol,date,open,high,low,close,volume) "
            "SELECT symbol,date,open,high,low,close,volume FROM r.daily "
            "WHERE market IN ('KOSPI','KOSDAQ') ORDER BY symbol,date"
        )
        conn.execute(
            "INSERT OR REPLACE INTO symbols(symbol,name,market,note) "
            "SELECT symbol, MAX(name), MAX(market), 'seed' FROM r.daily "
            "WHERE market IN ('KOSPI','KOSDAQ') GROUP BY symbol"
        )
        conn.commit()
        conn.execute("DETACH DATABASE r")
    except Exception as exc:
        try:
            conn.execute("DETACH DATABASE r")
        except Exception:
            pass
        return {"seeded": False, "error": "%s: %s" % (type(exc).__name__, str(exc)[:160])}
    n, d = conn.execute("SELECT COUNT(*), COUNT(DISTINCT symbol) FROM daily").fetchone()
    last = conn.execute("SELECT MAX(date) FROM daily").fetchone()[0]
    meta_set(conn, "seeded_at", iso())
    meta_set(conn, "seed_source", str(SEED_DB))
    log("seed: %d행 %d종목 (마지막 %s, %.1fs)" % (n, d, last, time.time() - t0), verbose)
    return {"seeded": True, "rows": n, "symbols": d, "last_date": last,
            "seconds": round(time.time() - t0, 1)}


# ----------------------------------------------------------------- 수집
class Fetcher:
    """fchart 일봉 수집용 초경량 병렬 GET(재시도·데드라인)."""

    def __init__(self, workers=10, tries=2, timeout=10):
        self.workers = workers
        self.tries = tries
        self.timeout = timeout
        self.errs = []            # 실패 원문 표본(최대 5건) — '0건'이 침묵하지 않게
        self.n_err = 0
        self._err_lock = threading.Lock()

    def get(self, url):
        last = None
        for _ in range(self.tries):
            try:
                req = urllib.request.Request(url, headers={"User-Agent": UA,
                                                           "Referer": "https://finance.naver.com/"})
                with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                    return resp.read()
            except Exception as exc:  # noqa: BLE001
                last = exc
                time.sleep(0.15)
        raise last

    def run(self, fn, items, deadline):
        """fn(item) → bool. deadline 을 넘으면 남은 항목은 다음 실행으로 넘긴다."""
        items = list(items)
        if not items:
            return [], []
        done, lock, cursor = [], threading.Lock(), {"i": 0}

        def worker():
            while True:
                with lock:
                    i = cursor["i"]
                    cursor["i"] = i + 1
                if i >= len(items) or time.monotonic() > deadline:
                    return
                try:
                    ok = bool(fn(items[i]))
                except Exception as exc:      # noqa: BLE001
                    ok = False
                    with self._err_lock:
                        self.n_err += 1
                        if len(self.errs) < 5:
                            self.errs.append("%s: %s" % (type(exc).__name__, str(exc)[:120]))
                if ok:
                    with lock:
                        done.append(items[i])

        with ThreadPoolExecutor(max_workers=self.workers) as ex:
            for _ in range(self.workers):
                ex.submit(worker)
        got = set(done)
        return done, [s for s in items if s not in got]


BAR_RE = re.compile(r'data="(\d{8})\|([^|]*)\|([^|]*)\|([^|]*)\|([^|]*)\|([^|"]*)"')


def naver_code(symbol):
    """DB 심볼은 야후식 '000020.KS' — 네이버 fchart 는 6자리 코드만 받는다.

    P0-2 원인 하나: 씨앗(research/history_data.db) 심볼에는 .KS/.KQ 접미사가 붙어 있는데
    수집 URL 에 그대로 넣어서 모든 종목 요청이 실패했다(2026-11-20 11-19·11-20 커버리지 1종목).
    저장은 DB 심볼 그대로 해서 기존 시계열과 이어진다.
    """
    return str(symbol).split(".")[0]


def fetch_one_daily(conn, fetcher, symbol, count=8):
    """네이버 fchart 일봉 count개 → (symbol, date, o,h,l,c,v) 행으로 저장."""
    raw = fetcher.get("https://fchart.stock.naver.com/sise.nhn?symbol=%s&timeframe=day"
                      "&count=%d&requestType=0" % (naver_code(symbol), count))
    text = raw.decode("euc-kr", "replace")
    rows = []
    for m in BAR_RE.finditer(text):
        d = m.group(1)
        o, h, l, c = (num(m.group(2)), num(m.group(3)), num(m.group(4)), num(m.group(5)))
        v = num(m.group(6))
        if None in (o, h, l, c):
            continue
        rows.append((symbol, "%s-%s-%s" % (d[:4], d[4:6], d[6:]), o, h, l, c, v or 0.0))
    if rows:
        # 이미 있는 봉은 덮어쓰지 않는다 — 과거 구간은 연구 DB(백테스트와 같은 계열)를 그대로 두고
        # 이후 날짜만 채운다(수정주가 기준이 조금씩 다른 두 피드를 섞어 과거를 다시 쓰지 않도록).
        with WRITE_LOCK:
            conn.executemany("INSERT OR IGNORE INTO daily(symbol,date,open,high,low,close,volume) "
                             "VALUES(?,?,?,?,?,?,?)", rows)
            conn.commit()
    return len(rows)


def latest_date(conn):
    return conn.execute("SELECT MAX(date) FROM daily").fetchone()[0]


def day_symbol_count(conn, date):
    return conn.execute("SELECT COUNT(*) FROM daily WHERE date=?", (date,)).fetchone()[0]


def complete_dates(conn, symbols_n, min_cov=MIN_COVERAGE):
    """커버리지 게이트를 넘긴 '확정 거래일' 목록 — as_of 를 종목 1개짜리 날에서 잡지 않게 한다.

    P0-2 사고: 005930 한 종목만 11-19 봉이 들어와 `latest_date`=11-19 가 되자 as_of 가
    미완결 날로 옮겨가고, 정작 11-18 까지의 채점도 멈췄다(11-19·11-20 커버리지 1종목).
    """
    rows = conn.execute(
        "SELECT date, COUNT(*) FROM daily GROUP BY date HAVING COUNT(*) >= ? ORDER BY date",
        (max(MIN_DAY_SYMBOLS, int(max(1, symbols_n) * min_cov)),)).fetchall()
    return [r[0] for r in rows]


def last_complete_date(conn, symbols_n=None):
    n = symbols_n if symbols_n is not None else len(universe_symbols(conn))
    ds = complete_dates(conn, n)
    return ds[-1] if ds else latest_date(conn)


def coverage_of(conn, date, symbols_n):
    return round(day_symbol_count(conn, date) / max(1, symbols_n), 4)


def universe_symbols(conn):
    rows = conn.execute(
        "SELECT symbol FROM daily GROUP BY symbol HAVING COUNT(*) >= ?", (MIN_BARS,)
    ).fetchall()
    return {r[0] for r in rows}


def _chunks(seq, n):
    for i in range(0, len(seq), n):
        yield seq[i:i + n]


def fetch_missing_bars(conn, fetcher, deadline, target_date, symbols, verbose=True):
    """target_date 봉이 없는 종목만 증분 수집(단건 8거래일 → 결번도 함께 메운다)."""
    if not symbols:
        return 0, 0
    have = set()
    for chunk in _chunks(sorted(symbols), 400):
        marks = ",".join("?" * len(chunk))
        have.update(r[0] for r in conn.execute(
            "SELECT symbol FROM daily WHERE date=? AND symbol IN (%s)" % marks,
            (target_date, *chunk)).fetchall())
    todo = [s for s in symbols if s not in have]
    if not todo:
        return 0, 0

    def one(sym):
        return fetch_one_daily(conn, fetcher, sym) > 0

    done, left = fetcher.run(one, todo, deadline)
    log("daily bars(%s): 대상 %d · 완료 %d · 남음 %d%s"
        % (target_date, len(todo), len(done), len(left),
           (" · 오류 %d건(%s)" % (fetcher.n_err, fetcher.errs[0])) if getattr(fetcher, "n_err", 0) else ""),
        verbose)
    return len(done), len(left)


# ----------------------------------------------------------------- 신호 계산
def _rmean(a, k):
    n = len(a)
    out = np.full(n, np.nan)
    if n >= k:
        cs = np.concatenate(([0.0], np.cumsum(a)))
        out[k - 1:] = (cs[k:] - cs[:-k]) / k
    return out


def _rstd(a, k):
    n = len(a)
    out = np.full(n, np.nan)
    if n >= k:
        cs = np.concatenate(([0.0], np.cumsum(a)))
        cs2 = np.concatenate(([0.0], np.cumsum(a * a)))
        s = cs[k:] - cs[:-k]
        s2 = cs2[k:] - cs2[:-k]
        out[k - 1:] = np.sqrt(np.maximum(s2 / k - (s / k) ** 2, 0))
    return out


def _rmax_prev(a, k):
    """직전 k일 최대(오늘 제외) = max(a[t-k .. t-1])"""
    n = len(a)
    out = np.full(n, np.nan)
    if n > k:
        out[k:] = sliding_window_view(a, k).max(axis=1)[:n - k]
    return out


def _rmin_prev(a, k):
    n = len(a)
    out = np.full(n, np.nan)
    if n > k:
        out[k:] = sliding_window_view(a, k).min(axis=1)[:n - k]
    return out


def compute_features(o, h, l, c, v):
    """history_daily_lab.features 중 VCP 판정에 쓰이는 값만 (수식 동일)."""
    n = len(c)
    F = {}
    F["sma50"] = _rmean(c, 50)
    F["sma150"] = _rmean(c, 150)
    F["sma200"] = _rmean(c, 200)
    F["sma200_20"] = np.r_[np.full(20, np.nan), F["sma200"][:-20]] if n > 20 else np.full(n, np.nan)
    F["hi20"] = _rmax_prev(h, 20)
    F["hi252"] = _rmax_prev(h, 252)
    F["lo252"] = _rmin_prev(l, 252)
    tr = np.full(n, np.nan)
    if n > 1:
        tr[1:] = np.maximum(h[1:] - l[1:],
                            np.maximum(np.abs(h[1:] - c[:-1]), np.abs(l[1:] - c[:-1])))
        tr[0] = h[0] - l[0]
    F["atr14"] = _rmean(tr, 14)
    F["v5"] = _rmean(v, 5)
    F["v20"] = _rmean(v, 20)
    F["v50"] = _rmean(v, 50)
    with np.errstate(divide="ignore", invalid="ignore"):
        F["vratio"] = v / np.maximum(F["v20"], 1e-12)
        F["dry"] = F["v5"] / np.maximum(F["v50"], 1e-12)
        F["rng"] = (h - l) / np.maximum(c, 1e-12) * 100.0
        F["rng20"] = _rstd(F["rng"], 20)
        F["rng60"] = _rstd(F["rng"], 60)
        F["contract"] = F["rng20"] / np.maximum(F["rng60"], 1e-12)
        F["dist_lo252"] = (c / F["lo252"] - 1.0) * 100.0
    return F


def vcp_at(F, c, v, i):
    """i번째 봉(신호일)에서 VCP 조건을 만족하는지 — i 이후 봉은 보지 않는다."""
    fin = np.isfinite
    try:
        trend = (fin(F["sma200"][i]) and c[i] > F["sma50"][i] > F["sma150"][i] > F["sma200"][i]
                 and F["sma200"][i] > F["sma200_20"][i]
                 and c[i] >= F["hi252"][i] * 0.75
                 and F["dist_lo252"][i] >= 25.0)
        contract = (fin(F["contract"][i]) and F["contract"][i] <= 0.80
                    and fin(F["dry"][i]) and F["dry"][i] <= 0.95)
        breakout = (fin(F["hi20"][i]) and c[i] > F["hi20"][i]
                    and fin(F["vratio"][i]) and F["vratio"][i] >= 1.5)
    except (IndexError, TypeError):
        return False
    return bool(trend and contract and breakout)


def load_series(conn, symbols):
    """symbol → dict(d=[], o=[], h=[], l=[], c=[], v=[]) 로 읽는다."""
    out = {}
    symbols = list(symbols)
    for chunk in _chunks(symbols, 500):
        q = ("SELECT symbol, date, open, high, low, close, volume FROM daily "
             "WHERE symbol IN (%s) ORDER BY symbol, date" % ",".join("?" * len(chunk)))
        for sym, d, o, h, l, c, v in conn.execute(q, chunk):
            s = out.get(sym)
            if s is None:
                s = out[sym] = {"d": [], "o": [], "h": [], "l": [], "c": [], "v": []}
            if None in (o, h, l, c, v):
                continue
            s["d"].append(d)
            s["o"].append(o)
            s["h"].append(h)
            s["l"].append(l)
            s["c"].append(c)
            s["v"].append(v)
    return out


def to_arrays(s):
    for k in ("o", "h", "l", "c", "v"):
        if not isinstance(s[k], np.ndarray):
            s[k] = np.asarray(s[k], dtype=np.float64)
    return s


def eligible(sym, s, names):
    """백테스트 load_market 과 같은 종목 필터."""
    if len(s["c"]) < MIN_BARS:
        return False
    name = (names.get(sym) or "").strip()
    if any(w.upper() in name.upper() for w in NOISE_WORDS):
        return False
    if PREF_CODE.search(name):
        return False
    if float(np.median(s["c"])) < MIN_PRICE:
        return False
    return True


def trading_dates(conn):
    rows = conn.execute(
        "SELECT date FROM daily GROUP BY date HAVING COUNT(*) >= ? ORDER BY date",
        (MIN_DAY_SYMBOLS,)).fetchall()
    return [r[0] for r in rows]


def scan_signals(conn, date, verbose=True, series=None):
    """date 종가 기준 VCP 신호 목록(그날까지의 봉만 사용)."""
    names = {r[0]: r[1] for r in conn.execute("SELECT symbol, name FROM symbols")}
    if series is None:
        series = load_series(conn, sorted(universe_symbols(conn)))
    hits = []
    t0 = time.time()
    for sym, s in series.items():
        if date not in s["d"]:
            continue
        i = s["d"].index(date)
        if i + 1 < MIN_BARS:
            continue
        s = to_arrays(s)
        if not eligible(sym, s, names):
            continue
        c, h, l, v = s["c"], s["h"], s["l"], s["v"]
        # 값싼 선행 필터: 직전 20일 최고가 돌파 + 거래량 1.5배 (VCP 의 필수 조건)
        prev_hi = h[max(0, i - 20):i]
        if len(prev_hi) < 20 or not (c[i] > prev_hi.max()):
            continue
        v20 = v[max(0, i - 19):i + 1].mean()
        if not (v20 > 0 and v[i] >= v20 * 1.5):
            continue
        F = compute_features(s["o"], h, l, c, v)
        if not vcp_at(F, c, v, i):
            continue
        atr = float(F["atr14"][i])
        hits.append({
            "symbol": sym,
            "name": names.get(sym) or sym,
            "signal_date": date,
            "close": round(float(c[i]), 2),
            "high20": round(float(F["hi20"][i]), 2),
            "atr14": round(atr, 2),
            "atrp_pct": round(atr / float(c[i]) * 100.0, 2),
            "vol_ratio": round(float(F["vratio"][i]), 2),
            "contract": round(float(F["contract"][i]), 2),
            "dry": round(float(F["dry"][i]), 2),
            "dist_hi252_pct": round(float((c[i] / F["hi252"][i] - 1.0) * 100.0), 1),
            "stop_2_5atr": round(float(c[i] - STOP_ATR * atr), 2),
        })
    log("scan %s: %d종목 중 VCP %d건 (%.1fs)" % (date, len(series), len(hits), time.time() - t0),
        verbose)
    return hits


# ----------------------------------------------------------------- 체결·청산
def simulate_exit(o, h, l, c, entry_idx, entry_price, atr_ref, as_of_i=None):
    """백테스트 simulate(exit_kind='trail', stop_atr=2.5, trail_atr=2.5, max_hold=60) 재현.

    반환: dict(exit_idx, exit_price, reason, stop, max_close, bars) — 미청산이면 exit_idx=None
    """
    stop = entry_price - STOP_ATR * atr_ref
    max_close = entry_price
    full_last = entry_idx + HOLD_BARS - 1          # 만기 봉(진입일 포함 60번째)
    data_last = len(c) - 1
    last = min(full_last, data_last if as_of_i is None else min(as_of_i, data_last))
    exit_idx = exit_price = reason = None
    for j in range(entry_idx, last + 1):
        if j > entry_idx:
            stop = max(stop, max_close - TRAIL_ATR * atr_ref)
        oj, lj = float(o[j]), float(l[j])
        if oj <= stop:                      # 갭하락 → 시가 체결
            exit_idx, exit_price, reason = j, oj, "손절(갭)"
            break
        if lj <= stop:                      # 장중 손절
            exit_idx, exit_price, reason = j, stop, "손절"
            break
        max_close = max(max_close, float(c[j]))
        if j == full_last:                  # 최대 보유 도달 → 그날 종가
            exit_idx, exit_price, reason = j, float(c[j]), "%d거래일 만기" % HOLD_BARS
            break
    return {"exit_idx": exit_idx, "exit_price": exit_price, "reason": reason,
            "stop": stop, "max_close": max_close, "last_idx": last}


def settle_position(pos, s, as_of):
    """보유 포지션을 entry_date~as_of 봉으로 처음부터 재계산(멱등)."""
    dates = s["d"]
    if pos["entry_date"] not in dates:
        return pos, None
    ei = dates.index(pos["entry_date"])
    atr_ref = float(pos.get("atr_ref") or 0) or float(pos["entry_price"]) * 0.03
    r = simulate_exit(s["o"], s["h"], s["l"], s["c"], ei, float(pos["entry_price"]), atr_ref)
    pos["trail_stop"] = round(r["stop"], 2)
    pos["max_close"] = round(r["max_close"], 2)
    pos["bars_held"] = r["last_idx"] - ei + 1
    pos["last_close"] = round(float(s["c"][r["last_idx"]]), 2)
    pos["unrealized_pct"] = round((pos["last_close"] / float(pos["entry_price"]) - 1) * 100.0, 3)
    if r["exit_idx"] is None:
        return pos, None
    pnl = (r["exit_price"] / float(pos["entry_price"]) - 1) * 100.0 - COST_PCT
    return pos, {
        "exit_date": dates[r["exit_idx"]],
        "exit_ts": dates[r["exit_idx"]] + " 15:30",
        "exit_price": round(r["exit_price"], 2),
        "pnl_pct": round(pnl, 3),
        "exit_reason": r["reason"],
        "hold_days": r["exit_idx"] - ei + 1,
    }


# ----------------------------------------------------------------- 상태
def new_state():
    return {
        "version": 1,
        "track": TRACK,
        "market": "kr",
        "period": "daily",
        "strategy": "VCP",
        "rule": RULE,
        "forward_started_date": None,
        "forward_started_at": None,
        "run_count": 0,
        "last_evaluated_date": None,
        "signal_dates": [],
        "pending": [],
        "open": [],
        "closed": [],
        "signals": [],
        "stats": {},
        "last_run_at": None,
        "last_status": {},
    }


def recompute_stats(state, as_of):
    # 88차 마무리 1항: 판단 시각이 체결보다 늦은 건(decision_after_fill)은 **실시간 분모에서 제외**한다.
    #   장부에서 지우지 않고 bucket/excluded_from_forward 로 표시만 하며, 여기서 집계만 뺀다.
    closed_all = [t for t in state["closed"] if t.get("status") == "closed" and t.get("exit_ts")]
    open_ex = [t for t in (state.get("open") or []) if t.get("excluded_from_forward")]
    closed_ex = [t for t in closed_all if t.get("excluded_from_forward")]
    closed = [t for t in closed_all if not t.get("excluded_from_forward")]
    pnls = [float(t.get("pnl_pct") or 0.0) for t in closed]
    wins = [p for p in pnls if p > 0]
    losses = [p for p in pnls if p <= 0]
    reasons = {}
    for t in closed:
        r = t.get("exit_reason") or "기타"
        reasons[r] = reasons.get(r, 0) + 1
    sigs = state["signals"]
    filled = [t for t in sigs if t.get("status") in ("open", "closed")]
    stats = {
        "signals_detected": len(sigs),
        "entries": len(filled),
        "no_fill": len([t for t in sigs if t.get("status") == "skipped"]),
        "n_closed": len(closed),
        "wins": len(wins),
        "losses": len(losses),
        "win_rate": round(len(wins) / len(closed) * 100.0, 1) if closed else None,
        "sum_pnl_pct": round(sum(pnls), 3),
        "avg_pnl_pct": round(sum(pnls) / len(pnls), 3) if pnls else None,
        "avg_win_pct": round(sum(wins) / len(wins), 3) if wins else None,
        "avg_loss_pct": round(sum(losses) / len(losses), 3) if losses else None,
        "best_pct": round(max(pnls), 3) if pnls else None,
        "worst_pct": round(min(pnls), 3) if pnls else None,
        "avg_hold_days": round(sum(float(t.get("hold_days") or 0) for t in closed) / len(closed), 1)
        if closed else None,
        "exit_reasons": reasons,
        "open_positions": len(state["open"]),
        "open_positions_realtime": len(state["open"]) - len(open_ex),
        "excluded_from_forward": len(open_ex) + len(closed_ex),
        "excluded_ids": [t.get("id") for t in (open_ex + closed_ex)],
        "realtime_entries": len(filled) - (len(open_ex) + len(closed_ex)),
        "realtime_rule": ("entries·n_closed·승률은 전진만. 판단>체결 건은 excluded_from_forward 로 "
                          "장부에 보존하고 분모에서 뺀다(삭제 없음)."),
        "pending_entries": len(state["pending"]),
        "signal_dates": len(state["signal_dates"]),
        "last_signal_date": sigs[-1]["signal_date"] if sigs else None,
        "as_of": as_of,
    }
    state["stats"] = stats
    return stats


# ----------------------------------------------------------------- 본체
def run_daily(state_dir, budget=30.0, dry_run=False, verbose=True):
    started_wall = now_kst()
    t0 = time.monotonic()
    deadline = t0 + max(3.0, budget)
    state_dir = Path(state_dir)
    state_dir.mkdir(parents=True, exist_ok=True)
    state_path = state_dir / STATE_NAME
    db_path = state_dir / TRACK_DB_NAME

    state = load_json(state_path, None) or new_state()
    prev_sig = json.dumps({k: state.get(k) for k in (
        "forward_started_date", "last_evaluated_date", "signal_dates", "pending", "open",
        "closed", "signals")}, sort_keys=True, ensure_ascii=False)
    out = {"ok": True, "track": TRACK, "budget_s": round(budget, 1), "errors": [],
           "new_signals": 0, "fills": 0, "settled": 0, "fill_detail": [], "settle_detail": []}

    conn = db_open(db_path)
    try:
        # 1) 최초 1회 씨앗(연구 DB) 복사
        if not meta_get(conn, "seeded_at") or not conn.execute(
                "SELECT COUNT(*) FROM daily").fetchone()[0]:
            if dry_run:
                out["seed"] = {"seeded": False, "skipped": "dry_run"}
            else:
                out["seed"] = seed_from_research(conn, verbose)
                if not out["seed"].get("seeded"):
                    raise RuntimeError("seed failed: %s" % out["seed"].get("error"))

        now = now_kst()
        today = now.strftime("%Y-%m-%d")
        uni_all = sorted(universe_symbols(conn) | {"005930"})
        as_of = last_complete_date(conn, len(uni_all))
        if as_of is None:
            raise RuntimeError("no daily bars")

        # 2) 일봉 수집 — 증분·청크·체크포인트 분열 및 자동 재개 (P0-2)
        #    · 목표일은 거래소 영업일 캘린더에서 정한다(DB 최대일 유도 금지 — 자기잠금 방지)
        #    · 빠진 날짜는 모두 대상으로 잡고, 종목은 CHUNK_SYMBOLS 단위로 나누어 회차 안에서 소진
        #    · 진행 상황은 meta.collect:<날짜> 에 남기고, 남은 종목은 다음 회차가 DB 에서 다시 계산해 이어받는다
        #    · 진전이 없는 시도가 STALL_ATTEMPTS 회 연속이면 상태를 stalled 로 남긴다(휴장·응답불능 구분)
        net = {"attempted": False, "fetched": 0, "left": 0, "target": None, "note": None,
               "dates": {}, "chunk": None}
        after_close = ((now.weekday() < 5) and (now.hour, now.minute) >= (15, 45)) or dry_run
        attempts_key = "attempts:%s" % today
        attempts = int(meta_get(conn, attempts_key, "0") or 0)
        T_target = target_eval_date(now)
        guard = 0
        while guard < 10 and meta_get(conn, "nontrading:%s" % T_target):
            T_target = prev_trading_day(T_target)
            guard += 1
        net["target"] = T_target
        todo_dates = [d for d in trading_days_between(as_of, T_target)
                      if not meta_get(conn, "nontrading:%s" % d)]
        need_fetch = bool(todo_dates)
        fetch_deadline = deadline - 6.0 if not dry_run else deadline   # 마지막 6초는 평가·정산용
        if (not dry_run) and after_close and need_fetch and attempts < MAX_ATTEMPTS_PER_DAY:
            net["attempted"] = True
            meta_set(conn, attempts_key, attempts + 1)
            fetcher = Fetcher(workers=10)
            # 기준 종목으로 오늘 응답성이 있는지 먼저 확인(막힌 응답을 휴장으로 오판하지 않게)
            ref_ok, ref_err = False, None
            try:
                fetch_one_daily(conn, fetcher, "005930", count=3)
                ref_ok = conn.execute("SELECT 1 FROM daily WHERE symbol='005930' AND date=?",
                                      (T_target,)).fetchone() is not None
            except Exception as exc:
                ref_err = type(exc).__name__
                out["errors"].append("ref:%s" % ref_err)
            if ref_ok:
                for d in todo_dates:
                    if time.monotonic() >= fetch_deadline:
                        break
                    ck = json.loads(meta_get(conn, "collect:%s" % d, "{}") or "{}")
                    have0 = day_symbol_count(conn, d)
                    got, left = fetch_missing_bars(conn, fetcher, fetch_deadline, d, uni_all, verbose)
                    have1 = day_symbol_count(conn, d)
                    net["dates"][d] = {"have": have1, "target": len(uni_all),
                                       "coverage": coverage_of(conn, d, len(uni_all)),
                                       "fetched": got, "left": left}
                    net["fetched"] += got
                    net["left"] = left
                    if have1 == 0 and got == 0 and have0 == 0:
                        # 수집을 시도했는데 그날 봉이 전혀 없다 → 임시휴장일로 간주(하루만 물러난다)
                        meta_set(conn, "nontrading:%s" % d, iso())
                        ck.update(status="nontrading", at=iso(), have=0, target=len(uni_all))
                    else:
                        stalled = ck.get("attempts", 0) + 1 if have1 <= ck.get("have", -1) else 0
                        ck.update(attempts=ck.get("attempts", 0) + 1, have=have1,
                                  target=len(uni_all), coverage=coverage_of(conn, d, len(uni_all)),
                                  stall=stalled, at=iso(),
                                  status=("stalled" if stalled >= STALL_ATTEMPTS else
                                          ("complete" if coverage_of(conn, d, len(uni_all)) >= MIN_COVERAGE
                                           else "collecting")))
                    meta_set(conn, "collect:%s" % d, json.dumps(ck, ensure_ascii=False))
                    # 한 종목 요창이 8거래일치를 가져오므로 다음 날짜는 대개 이미 메워진다.
                    # 그래도 남아 있으면 계속 배치를 돈다(예산이 남은 한).
                if net["fetched"] == 0:
                    net["note"] = net["note"] or "봉 수집 0건(응답 지연/예산/이미 확보)"
            else:
                net["note"] = (("기준 종목 조회 실패(%s)" % ref_err) if ref_err
                               else "기준일(%s) 일봉 없음 → 휴장/응답불능" % T_target)
            as_of = last_complete_date(conn, len(uni_all))
            attempts = int(meta_get(conn, attempts_key, "0") or 0)

        # 3) 새로 확정된 날짜의 신호 만들기 — 커버리지 게이트를 통과한 날만 평가한다
        if not state.get("forward_started_date"):
            # 트랙 가동일 = 확정된 마지막 거래일(첫 실행에서 그날 신호부터 기록)
            state["forward_started_date"] = as_of
            state["forward_started_at"] = iso()
        start = state["forward_started_date"]
        last_eval = state.get("last_evaluated_date")
        uni_now = universe_symbols(conn)
        complete = set(complete_dates(conn, len(uni_all)))
        dates = [d for d in trading_dates(conn) if d >= start]
        todo_dates_eval = [d for d in dates if (last_eval is None or d > last_eval)]
        ready = [d for d in todo_dates_eval if d in complete]
        new_signals = []
        if ready:
            series = load_series(conn, sorted(uni_now))
            for d in ready[:MAX_EVAL_DATES]:
                for hit in scan_signals(conn, d, verbose, series=series):
                    new_signals.append(hit)
                state["last_evaluated_date"] = d
                if d not in state["signal_dates"]:
                    state["signal_dates"].append(d)
            if len(ready) > MAX_EVAL_DATES:
                out["note"] = "%d일 남음(다음 실행에서 이어감)" % (len(ready) - MAX_EVAL_DATES)
        blocked = [d for d in todo_dates_eval if d not in complete]
        if blocked:
            out["gate_blocked_dates"] = blocked
            low = state.setdefault("low_coverage_dates", [])
            low.append({"date": blocked[0],
                        "coverage_pct": round(coverage_of(conn, blocked[0], len(uni_all)) * 100, 1),
                        "have": day_symbol_count(conn, blocked[0]), "target": len(uni_all),
                        "at": iso(), "action": "waiting_for_bars"})
            state["low_coverage_dates"] = low[-30:]
            out["note"] = (out.get("note") or "") or (
                "미완결 일봉(%s 커버리지 %.0f%%) — 신규 진입 판정 보류"
                % (blocked[0], coverage_of(conn, blocked[0], len(uni_all)) * 100))

        # 4) 신호 등록 (종목당 1포지션)
        held = {p["symbol"] for p in state["open"]} | {p["symbol"] for p in state["pending"]}
        seen = {(t["symbol"], t["signal_date"]) for t in state["signals"]}
        for hit in new_signals:
            if (hit["symbol"], hit["signal_date"]) in seen:
                continue
            seen.add((hit["symbol"], hit["signal_date"]))
            rec = dict(hit)
            rec["id"] = "%s-%s" % (hit["symbol"], hit["signal_date"])
            rec["strategy"] = "VCP"
            rec["created_at"] = iso()
            if hit["symbol"] in held:
                rec["status"] = "skipped"
                rec["skip_reason"] = "이미 보유/대기 중"
            else:
                rec["status"] = "pending"
                held.add(hit["symbol"])
                state["pending"].append({
                    "id": rec["id"], "symbol": hit["symbol"], "name": hit["name"],
                    "strategy": "VCP", "status": "pending",
                    "signal_date": hit["signal_date"], "signal_close": hit["close"],
                    "atr14": hit["atr14"], "atrp_pct": hit["atrp_pct"],
                    "stop_2_5atr": hit["stop_2_5atr"], "high20": hit["high20"],
                    "vol_ratio": hit["vol_ratio"], "contract": hit["contract"],
                    "dry": hit["dry"], "created_at": iso(),
                })
            state["signals"].append(rec)
        out["new_signals"] = len(new_signals)

        # 5) 대기 → 다음 거래일 시가 체결
        pending_left = []
        if state["pending"]:
            series = load_series(conn, [p["symbol"] for p in state["pending"]])
            for p in state["pending"]:
                s = series.get(p["symbol"])
                if not s:
                    pending_left.append(p)
                    continue
                s = to_arrays(s)
                after = [d for d in s["d"] if p["signal_date"] < d <= as_of]
                if not after:
                    pending_left.append(p)
                    continue
                ed = after[0]
                ei = s["d"].index(ed)
                entry_price = float(s["o"][ei])
                if not entry_price > 0:
                    pending_left.append(p)
                    continue
                atr_ref = float(p.get("atr14") or 0) or entry_price * 0.03
                pos = {
                    "id": p["id"], "symbol": p["symbol"], "name": p["name"], "strategy": "VCP",
                    "status": "open",
                    "signal_date": p["signal_date"], "signal_close": p["signal_close"],
                    "entry_date": ed, "entry_ts": ed + " 09:00",
                    "entry_price": round(entry_price, 2),
                    "atr_ref": round(atr_ref, 2),
                    "initial_stop": round(entry_price - STOP_ATR * atr_ref, 2),
                    "trail_stop": round(entry_price - STOP_ATR * atr_ref, 2),
                    "exit_target_est": est_exit_date(ed),
                    "high20": p.get("high20"),
                }
                state["open"].append(pos)
                out["fills"] += 1
                out["fill_detail"].append({"symbol": p["symbol"], "name": p["name"],
                                           "entry_date": ed, "entry_price": pos["entry_price"],
                                           "stop": pos["initial_stop"]})
                for t in state["signals"]:
                    if t.get("id") == p["id"]:
                        t["status"] = "open"
                        t["entry_date"] = ed
                        t["entry_price"] = pos["entry_price"]
        state["pending"] = pending_left

        # 6) 보유 포지션 정산
        if state["open"]:
            series = load_series(conn, [p["symbol"] for p in state["open"]])
            still = []
            for pos in state["open"]:
                s = series.get(pos["symbol"])
                if not s:
                    still.append(pos)
                    continue
                s = to_arrays(s)
                pos, ex = settle_position(pos, s, as_of)
                if ex is None:
                    still.append(pos)
                    continue
                rec = dict(pos)
                rec.update(ex)
                rec["status"] = "closed"
                state["closed"].append(rec)
                out["settled"] += 1
                out["settle_detail"].append({"symbol": pos["symbol"], "name": pos["name"],
                                             "pnl_pct": ex["pnl_pct"],
                                             "reason": ex["exit_reason"],
                                             "exit_date": ex["exit_date"]})
                for t in state["signals"]:
                    if t.get("id") == pos["id"]:
                        t["status"] = "closed"
                        t["pnl_pct"] = ex["pnl_pct"]
                        t["exit_reason"] = ex["exit_reason"]
            state["open"] = still

        # 7) 상태 저장 — 바뀐 게 없으면 쓰지 않는다(5분 실행이 장부를 훼손하지 않도록)
        stats = recompute_stats(state, as_of)
        new_sig = json.dumps({k: state.get(k) for k in (
            "forward_started_date", "last_evaluated_date", "signal_dates", "pending", "open",
            "closed", "signals")}, sort_keys=True, ensure_ascii=False)
        material = (new_sig != prev_sig) or not state_path.exists()
        if material:
            state["run_count"] = int(state.get("run_count") or 0) + 1
            state["last_run_at"] = iso()
        state["as_of"] = as_of
        state["last_status"] = {
            "started_at": iso(started_wall),
            "budget_s": round(budget, 1),
            "elapsed_s": round(time.monotonic() - t0, 1),
            "as_of": as_of,
            "last_evaluated_date": state.get("last_evaluated_date"),
            "new_signals": out["new_signals"],
            "fills": out["fills"],
            "settled": out["settled"],
            "pending": len(state["pending"]),
            "open": len(state["open"]),
            "note": out.get("note"),
            "net": net,
            "errors": out["errors"],
        }
        if not dry_run:
            save_json(state_path, state)   # last_status 는 매 실행 최신으로(변경 없으면 run_count 는 그대로)
        out["noop"] = not material

        out.update({
            "ok": True,
            "as_of": as_of,
            "last_evaluated_date": state.get("last_evaluated_date"),
            "pending": len(state["pending"]),
            "pending_symbols": [p["symbol"] for p in state["pending"]],
            "open": len(state["open"]),
            "open_symbols": [p["symbol"] for p in state["open"]],
            "closed": len(state["closed"]),
            "stats": {k: stats.get(k) for k in ("signals_detected", "entries", "n_closed", "wins",
                                                "losses", "win_rate", "sum_pnl_pct", "avg_pnl_pct")},
            "net": net,
            "state_file": str(state_path),
            "elapsed_s": round(time.monotonic() - t0, 1),
        })
        log("KR_VCP: as_of %s · 신호 %d · 체결 %d · 청산 %d · 대기 %d · 보유 %d (%.1fs)"
            % (as_of, out["new_signals"], out["fills"], out["settled"], len(state["pending"]),
               len(state["open"]), time.monotonic() - t0), verbose)
        return out
    finally:
        conn.close()


# ----------------------------------------------------------------- 자체검증
def self_test(verbose=True):
    """네트워크 없이 ① 신호 계산이 연구 모듈과 일치 ② 청산 규칙 ③ 멱등성 을 확인."""
    ok = True
    msgs = []
    # ① 연구 모듈과 VCP 판정 일치
    try:
        sys.path.insert(0, str(WORKSPACE / "research"))
        import history_daily_lab as hl
        uni = hl.load_market("KR")
        checked = agree = 0
        for sym, s in list(uni.items()):
            hl.features(s)
            sig = hl.signals(s)
            i = len(s["c"]) - 1
            mine = vcp_at(compute_features(s["o"], s["h"], s["l"], s["c"], s["v"]),
                          s["c"], s["v"], i)
            checked += 1
            agree += int(bool(mine) == bool(sig["VCP"][i]))
            if checked >= 300:
                break
        msgs.append("신호 일치: %d/%d 종목의 마지막 봉 VCP 판정이 연구 모듈과 동일" % (agree, checked))
        ok &= (agree == checked)
    except Exception as exc:
        msgs.append("신호 검증 실패: %s: %s" % (type(exc).__name__, str(exc)[:120]))
        ok = False

    # ② 청산 규칙: 장중 손절 / 갭 손절 / 최대 보유
    o = np.array([100.0, 100.0, 100.0, 100.0, 100.0, 70.0])
    h = np.array([101.0, 101.0, 101.0, 101.0, 101.0, 72.0])
    l = np.array([99.0, 99.0, 99.0, 99.0, 90.0, 69.0])
    c = np.array([100.0, 100.0, 100.0, 100.0, 100.0, 70.0])
    r = simulate_exit(o, h, l, c, 0, 100.0, 4.0)          # stop=90
    good = r["exit_price"] == 90.0 and r["reason"] == "손절"
    ok &= good
    msgs.append("장중 손절: %s @ %.1f (%s)" % (r["reason"], r["exit_price"] or 0, "ok" if good else "fail"))
    r = simulate_exit(np.array([100.0, 88.0]), np.array([101.0, 89.0]), np.array([99.0, 87.0]),
                      np.array([100.0, 88.0]), 0, 100.0, 4.0)
    good = r["exit_price"] == 88.0 and r["reason"] == "손절(갭)"
    ok &= good
    msgs.append("갭 손절: %s @ %.1f (%s)" % (r["reason"], r["exit_price"], "ok" if good else "fail"))
    flat = np.full(HOLD_BARS + 2, 100.0)
    r = simulate_exit(flat, flat * 1.001, flat * 0.999, flat, 0, 100.0, 4.0)
    good = r["exit_idx"] == HOLD_BARS - 1 and (r["reason"] or "").endswith("만기")
    ok &= good
    msgs.append("최대 보유 만기: %d번째 봉 종가 (%s)" % ((r["exit_idx"] or 0) + 1, "ok" if good else "fail"))
    # 데이터가 60봉보다 짧으면 만기 청산하지 않고 보유로 남아야 한다
    short = np.full(3, 100.0)
    r = simulate_exit(short, short * 1.001, short * 0.999, short, 0, 100.0, 4.0)
    good = r["exit_idx"] is None
    ok &= good
    msgs.append("짧은 데이터는 미청산(보유 유지): %s" % ("ok" if good else "fail"))

    # ③ 트레일링 상승 후 되돌림: 120까지 오른 뒤 100까지 밀리면 110에서 청산
    o = np.array([100.0, 100.0, 110.0, 120.0, 100.0])
    h = np.array([101.0, 111.0, 121.0, 121.0, 101.0])
    l = np.array([99.0, 99.0, 109.0, 99.0, 99.0])
    c = np.array([100.0, 110.0, 120.0, 100.0, 100.0])
    r = simulate_exit(o, h, l, c, 0, 100.0, 4.0)
    good = abs((r["exit_price"] or 0) - 110.0) < 1e-9
    ok &= good
    msgs.append("트레일링: @ %.1f (기대 110.0, %s)" % (r["exit_price"] or 0, "ok" if good else "fail"))

    for m in msgs:
        log("  " + m, verbose)
    log("self-test: %s" % ("PASS" if ok else "FAIL"), verbose)
    return ok


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", default="daily")
    ap.add_argument("--state-dir", default=str(DEFAULT_STATE_DIR))
    ap.add_argument("--budget", type=float, default=30.0)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--quiet", action="store_true")
    ap.add_argument("--self-test", action="store_true")
    a = ap.parse_args(argv)
    if a.self_test:
        return 0 if self_test(not a.quiet) else 1
    out = run_daily(a.state_dir, a.budget, a.dry_run, not a.quiet)
    print(json.dumps(out, ensure_ascii=False))
    return 0 if out.get("ok") else 1


if __name__ == "__main__":
    sys.exit(main())
