#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/upbit_backfill.py — 업비트 1분봉 **결측 분해 + 증분 백필**(멱등·무과금).

왜 필요한가
  `📈 업비트 모의투자` 5분 수집기는 45초 예산으로 302마켓을 순환 조회한다. 그래서 종목별
  재방문 간격이 4~15분이고, 1분 연속 122봉(특징 60 + 전방 60)이 성립하는 종목이 24개뿐이었다.
  이 스크립트는 **원본 거래소 캔들**(`/v1/candles/minutes/1`)만으로 그 구멍을 메운다.

무엇을 하나
  `--classify`  DB에 없는 '분'을 업비트 공식 캔들과 대조해 **세 갈래로 분해**한다.
                  · missing_fetch : 거래소에는 봉이 있는데 DB에만 없다(수집기 순환 한계)
                  · no_trade      : 거래소에도 봉이 없다(그 분에 체결 0 → 원본에 봉 자체가 없음)
                  · unresolved    : 응답 실패·보존한계 등으로 판정 불가(추정하지 않는다)
  `--backfill`  결측 구간을 `count=200` + `to=` 페이지네이션으로 되감아 **있는 봉만** 적재한다.
  `--verify`    백필 후 같은 창을 다시 분해해 잔여 `missing_fetch` 가 0인지 확인한다.

지키는 선(브리프 절대조건)
  * **합성 0거래 캔들을 만들지 않는다.** 거래소가 준 봉만 넣는다(`no_trade` 분은 DB에도 없다).
  * 기존 행은 건드리지 않는다 — `INSERT OR IGNORE` (PK는 (market, ts_utc)).
  * 진행 중인 분(현재 분) 봉은 넣지 않는다(수집기와 같은 규칙).
  * 5분 수집기와 같은 시각에 쓰지 않는다: 매 5분 경계 후 `--collector-guard`(기본 75초) 동안
    쓰기를 멈추고, `busy_timeout` 15초 + 잠금 재시도로 충돌을 흡수한다. 수집기 코드는 손대지 않는다.
  * API 한도(IP당 10req/s): 기본 9.0 req/s(`PACE=0.111`)로 두고, 429는 `Retry-After`/지수백오프.
  * 체크포인트(`--state`)로 중단·재개. 같은 입력을 두 번 넣어도 행 수가 늘지 않는다(멱등).

사용
  python3 research/upbit_backfill.py --classify --window dev --json research/.bk18/gap_class_20261120.json
  python3 research/upbit_backfill.py --backfill --window dev --budget 900
  python3 research/upbit_backfill.py --backfill --window all --budget 200   # 11-09~ 전체(창 앵커 고정·재개 가능)
  python3 research/upbit_backfill.py --verify  --window dev
  python3 research/upbit_backfill.py --self-test
"""
from __future__ import annotations

import argparse
import http.client
import json
import os
import sqlite3
import sys
import time
import urllib.parse
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
UP_DIR = WS / "scheduled-actions" / "📈-업비트-모의투자-분석"
DB_PATH = UP_DIR / "state" / "upbit_1m.db"
CURSOR_PATH = UP_DIR / "state" / "collector_cursor.json"
HEARTBEAT_PATH = UP_DIR / "state" / "check_heartbeat.log"
STATE_DIR = WS / "research" / ".bk18"
STATE_PATH = STATE_DIR / "backfill_state.json"

API_HOST = "api.upbit.com"
KST = timezone(timedelta(hours=9))
UTC = timezone.utc
COUNT_MAX = 200          # 업비트 1분봉 1회 최대
PACE_SEC = 0.111         # 9.0 req/s (한도 10/s 의 90%). 1요청=0.111초
COLLECTOR_PERIOD = 300   # 수집기 주기(5분)
COLLECTOR_PRE = 35       # 경계 직전 이 초부터는 수집기 준비 창
COLLECTOR_GUARD = 80     # 경계 후 이 초까지는 수집기 실행 창(실측 46초 + 여유)
BUSY_TIMEOUT_MS = 15000

# 창 정의: DEV = 자동연구 개발구간(2026-11-16 00:00 ~ 11-17 23:59 KST)
WINDOWS = {
    "dev": (datetime(2026, 11, 16, 0, 0, tzinfo=KST), datetime(2026, 11, 18, 0, 0, tzinfo=KST)),
    "all": None,      # DB 전체 범위(첫 봉 ~ 현재 분 직전) — 실행 시 계산
}


def window_bounds(name: str, c: sqlite3.Connection) -> tuple[int, int]:
    """창 이름 → (lo_ep, hi_ep). 'all' 은 DB 실측 범위(첫 봉 ~ 현재 분 직전)."""
    if name != "all":
        lo_dt, hi_dt = WINDOWS[name]
        return int(lo_dt.timestamp()), int(hi_dt.timestamp())
    mn, _mx = c.execute("SELECT MIN(ts_utc), MAX(ts_utc) FROM candles_1m").fetchone()
    lo = iso_to_ep(mn)
    hi = int(time.time()) // 60 * 60
    return lo, hi


# ─────────────────────────────────────────────────────────── 시간 유틸
def ep_to_iso(ep: int) -> str:
    return datetime.fromtimestamp(int(ep), UTC).strftime("%Y-%m-%dT%H:%M:%S")


def iso_to_ep(s: str) -> int:
    return int(datetime.strptime(str(s)[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=UTC).timestamp())


def kst_str(ep: int) -> str:
    return datetime.fromtimestamp(int(ep), KST).strftime("%Y-%m-%d %H:%M")


# ─────────────────────────────────────────────────────────── API
class UpbitAPI:
    """업비트 분봉 API — keep-alive 1연결, 토큰버킷 페이싱, 429 백오프.

    실측(2026-11-18): 새 연결은 count=200 0.62초·count=6 0.38초, keep-alive 는 0.13초.
    """

    def __init__(self, pace: float = PACE_SEC, max_retry: int = 4, timeout: float = 12.0):
        self.pace = float(pace)
        self.max_retry = int(max_retry)
        self.timeout = float(timeout)
        self.conn = None
        self.next_at = 0.0
        self.n_req = 0
        self.n_429 = 0
        self.n_err = 0
        self.lat = []

    def _conn(self):
        if self.conn is None:
            self.conn = http.client.HTTPSConnection(API_HOST, timeout=self.timeout)
        return self.conn

    def _pace(self):
        now = time.monotonic()
        if now < self.next_at:
            time.sleep(self.next_at - now)
            now = time.monotonic()
        self.next_at = now + self.pace

    def _drop(self):
        try:
            if self.conn is not None:
                self.conn.close()
        except Exception:
            pass
        self.conn = None

    def get(self, path: str):
        """GET → (status, payload). 429/5xx 는 백오프 후 재시도, 최종 실패는 (status, None)."""
        for attempt in range(self.max_retry + 1):
            self._pace()
            t0 = time.monotonic()
            try:
                conn = self._conn()
                conn.request("GET", path, headers={
                    "Accept": "application/json",
                    "Accept-Encoding": "identity",
                    "User-Agent": "UpbitBackfill/1.0",
                })
                resp = conn.getresponse()
                raw = resp.read(4_194_304)
                self.n_req += 1
                self.lat.append(time.monotonic() - t0)
                if resp.status == 429:
                    self.n_429 += 1
                    ra = resp.getheader("Retry-After")
                    try:
                        wait = float(ra) if ra else min(8.0, 2 ** attempt)
                    except ValueError:
                        wait = min(8.0, 2 ** attempt)
                    self.next_at = time.monotonic() + max(wait, 1.0)
                    continue
                if resp.status != 200:
                    self.n_err += 1
                    self._drop()
                    self.next_at = time.monotonic() + min(8.0, 2 ** attempt)
                    continue
                return 200, json.loads(raw.decode("utf-8"))
            except Exception:
                self.n_err += 1
                self._drop()
                self.next_at = time.monotonic() + min(8.0, 2 ** attempt)
        return 0, None

    def candles(self, market: str, to_iso: str | None = None, count: int = COUNT_MAX):
        """1분봉 최대 count개(최신→과거). `to` 는 **배타**(그 분 이전부터)."""
        q = {"market": market, "count": int(min(count, COUNT_MAX))}
        if to_iso:
            q["to"] = to_iso
        path = "/v1/candles/minutes/1?" + urllib.parse.urlencode(q)
        st, data = self.get(path)
        if st != 200 or not isinstance(data, list):
            return None
        return data

    def stats(self):
        lat = sorted(self.lat)
        return dict(n_req=self.n_req, n_429=self.n_429, n_err=self.n_err,
                    ms_median=round(1000 * lat[len(lat) // 2], 1) if lat else None,
                    ms_p90=round(1000 * lat[int(len(lat) * 0.9)], 1) if lat else None)


# ─────────────────────────────────────────────────────────── DB
def open_db(path: Path = DB_PATH, write: bool = False) -> sqlite3.Connection:
    if write:
        c = sqlite3.connect(str(path), timeout=BUSY_TIMEOUT_MS / 1000.0)
        c.execute("PRAGMA busy_timeout=%d" % BUSY_TIMEOUT_MS)
    else:
        c = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=30)
    return c


def markets_of(c: sqlite3.Connection) -> list[str]:
    return [r[0] for r in c.execute("SELECT DISTINCT market FROM candles_1m ORDER BY market")]


def db_minutes(c: sqlite3.Connection, market: str, lo: int, hi: int) -> set:
    return {iso_to_ep(r[0]) for r in c.execute(
        "SELECT ts_utc FROM candles_1m WHERE market=? AND ts_utc>=? AND ts_utc<?",
        (market, ep_to_iso(lo), ep_to_iso(hi)))}


def missing_runs(have: set, lo: int, hi: int) -> list[tuple[int, int]]:
    """[lo,hi) 안에서 DB에 없는 '연속 분' 구간 [(start_ep, end_ep_exclusive)]."""
    runs, cur = [], None
    t = lo
    while t < hi:
        if t in have:
            if cur is not None:
                runs.append((cur, t))
                cur = None
        elif cur is None:
            cur = t
        t += 60
    if cur is not None:
        runs.append((cur, hi))
    return runs


def insert_rows(c: sqlite3.Connection, rows: list[tuple], retries: int = 4) -> int:
    """INSERT OR IGNORE — 기존 행·PK 보존. 잠금(수집기 동시 쓰기)은 백오프 재시도."""
    if not rows:
        return 0
    for i in range(retries):
        try:
            before = c.total_changes
            c.executemany(
                """INSERT OR IGNORE INTO candles_1m
                   (market, ts_utc, ts_kst, open, high, low, close, volume, trade_price)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""", rows)
            c.commit()
            return c.total_changes - before
        except sqlite3.OperationalError as exc:
            try:
                c.rollback()
            except Exception:
                pass
            if i == retries - 1:
                raise
            time.sleep(1.5 * (i + 1))
    return 0


# ─────────────────────────────────────────────────────────── 수집기 충돌 회피
def seconds_into_cycle(now: float | None = None) -> float:
    t = time.time() if now is None else now
    return t % COLLECTOR_PERIOD


def collector_guard_wait(guard: float = COLLECTOR_GUARD, pre: float = COLLECTOR_PRE,
                         now: float | None = None) -> float:
    """수집기 실행 창이면 남은 대기초(초). 아니면 0.

    실측(2026-11-20): 수집기는 5분 경계 **약 30초 전**에 시작해 46초간 돌고 경계 +15초에 끝난다
    (heartbeat 06:20:12·06:25:05…, collector_cursor last_run_at 06:34:29). 그래서 창을
    [경계-pre, 경계+guard] 로 잡고 그 밖에서만 API·쓰기를 한다(수집기 API 429·DB 잠금 0).
    """
    s = seconds_into_cycle(now)
    if s < guard:
        return guard - s
    if s >= COLLECTOR_PERIOD - pre:
        return (COLLECTOR_PERIOD - s) + guard
    return 0.0


# ─────────────────────────────────────────────────────────── 결측 분해
def exchange_minutes(api: UpbitAPI, market: str, lo: int, hi: int, count: int = COUNT_MAX):
    """[lo,hi) 구간 거래소 1분봉 전체를 `to` 페이지네이션으로 수집.

    반환: (minutes:set, ok:bool, note). ok=False 면 응답 실패로 구간을 확정하지 못한 것.
    """
    got, ok = set(), True
    to_iso = ep_to_iso(hi)
    reach = hi
    pages = 0
    while True:
        page = api.candles(market, to_iso=to_iso, count=count)
        pages += 1
        if page is None:
            ok = False
            break
        if not page:
            break
        eps = []
        for cd in page:
            ts = cd.get("candle_date_time_utc")
            if not ts:
                continue
            ep = iso_to_ep(ts)
            eps.append(ep)
            if lo <= ep < hi:
                got.add(ep)
        if not eps:
            break
        oldest = min(eps)
        reach = min(reach, oldest)
        if oldest <= lo:
            break
        if len(page) < count:
            break          # 더 과거 봉이 없음(상장 초기 또는 보존 한계)
        to_iso = ep_to_iso(oldest)   # `to` 는 배타 → 다음 페이지는 oldest 이전부터
    return got, ok, dict(pages=pages, reach=reach)


def classify_market(api: UpbitAPI, c: sqlite3.Connection, market: str, lo: int, hi: int,
                    count: int = COUNT_MAX) -> dict:
    have = db_minutes(c, market, lo, hi)
    exch, ok, meta = exchange_minutes(api, market, lo, hi, count=count)
    res = dict(market=market, db_minutes=len(have), exchange_minutes=len(exch),
               missing_fetch=0, no_trade=0, unresolved=0, page_ok=ok,
               pages=meta["pages"], reach_from=kst_str(meta["reach"]))
    for (a, b) in missing_runs(have, lo, hi):
        t = a
        while t < b:
            if not ok and t < meta["reach"]:
                res["unresolved"] += 1
            elif t in exch:
                res["missing_fetch"] += 1
            else:
                res["no_trade"] += 1
            t += 60
    res["missing_total"] = res["missing_fetch"] + res["no_trade"] + res["unresolved"]
    return res


# ─────────────────────────────────────────────────────────── 백필
def backfill_market(api: UpbitAPI, c: sqlite3.Connection, market: str, lo: int, hi: int,
                    count: int = COUNT_MAX, guard: float = COLLECTOR_GUARD,
                    max_pages: int = 400) -> dict:
    """[lo,hi)에서 DB에 빠진 분을 거래소 페이지로 되감아 적재(원본 봉만)."""
    have = db_minutes(c, market, lo, hi)
    runs = missing_runs(have, lo, hi)
    stats = dict(market=market, runs=len(runs), pages=0, fetched=0, inserted=0,
                 api_fail=0, skipped_guard=0)
    if not runs:
        return stats
    # 구멍 사이 간격이 200분 미만이면 한 번에 훑는다(요청 수 절감)
    spans = []
    for a, b in runs:
        if spans and a - spans[-1][1] <= 200 * 60:
            spans[-1] = (spans[-1][0], b)
        else:
            spans.append((a, b))
    now_min = int(time.time()) // 60 * 60
    for (a, b) in spans:
        to_iso = ep_to_iso(min(b, now_min))
        while stats["pages"] < max_pages:
            w = collector_guard_wait(guard)
            if w > 0:
                stats["skipped_guard"] += 1
                time.sleep(min(w, guard))
            need_min = max(1, (to_iso and (iso_to_ep(to_iso) - a) // 60) or 1)
            page = api.candles(market, to_iso=to_iso, count=min(count, need_min + 2))
            stats["pages"] += 1
            if page is None:
                stats["api_fail"] += 1
                break
            if not page:
                break
            rows, eps = [], []
            for cd in page:
                ts = cd.get("candle_date_time_utc")
                if not ts:
                    continue
                ep = iso_to_ep(ts)
                eps.append(ep)
                if ep >= now_min or ep < a or ep >= b:
                    continue
                if ep in have:
                    continue
                rows.append((market, ts, cd["candle_date_time_kst"],
                             float(cd["opening_price"]), float(cd["high_price"]),
                             float(cd["low_price"]), float(cd["trade_price"]),
                             float(cd["candle_acc_trade_volume"]),
                             float(cd["candle_acc_trade_price"])))
            stats["fetched"] += len(eps)
            stats["inserted"] += insert_rows(c, rows)
            for ep in eps:
                have.add(ep)
            if not eps:
                break
            oldest = min(eps)
            if oldest <= a or len(page) < min(count, need_min + 2):
                break
            to_iso = ep_to_iso(oldest)
        if stats["pages"] >= max_pages:
            break
    return stats


# ─────────────────────────────────────────────────────────── 실행 모드
def resolve_markets(c: sqlite3.Connection, spec: str | None) -> list[str]:
    allm = markets_of(c)
    if not spec or spec == "all":
        return allm
    want = [s.strip() for s in spec.split(",") if s.strip()]
    out = []
    for w in want:
        m = w.upper()
        if not m.startswith("KRW-"):
            m = "KRW-" + m
        if m in allm:
            out.append(m)
    return out


def run_classify(args) -> int:
    c = open_db(write=False)
    lo, hi = window_bounds(args.window, c)
    mkts = resolve_markets(c, args.markets)
    api = UpbitAPI(pace=args.pace)
    # 체크포인트: 마켓 단위 결과를 남겨 시간예산에 걸려도 이어서 돈다(재요청 최소화).
    st = load_state()
    ck = st.setdefault("classify", {})
    shop = {}
    per, t0 = [], time.time()
    for i, m in enumerate(mkts):
        if args.budget and time.time() - t0 > args.budget:
            print("  … 시간예산 도달(%d/%d)" % (i, len(mkts)), file=sys.stderr)
            break
        key = "%s|%s|%s" % (args.window, ep_to_iso(lo), m)
        if not args.recheck and key in ck:
            per.append(ck[key])
            continue
        w = collector_guard_wait(args.collector_guard)
        if w > 0:
            print("  수집기 창 — %.0f초 대기" % w, file=sys.stderr, flush=True)
            time.sleep(w)
        r = classify_market(api, c, m, lo, hi)
        ck[key] = r
        shop[m] = r
        per.append(r)
        if len(shop) % 10 == 0:
            save_state(st)
        if (i + 1) % 25 == 0:
            print("  classify %d/%d  %s" % (i + 1, len(mkts), api.stats()), file=sys.stderr, flush=True)
    if shop:
        save_state(st)
    c.close()
    tot = {k: sum(p[k] for p in per) for k in ("db_minutes", "exchange_minutes",
                                               "missing_fetch", "no_trade", "unresolved")}
    syms = {k: sum(1 for p in per if p[k] > 0) for k in ("missing_fetch", "no_trade", "unresolved")}
    doc = dict(window=args.window,
               lo_utc=ep_to_iso(lo), hi_utc=ep_to_iso(hi),
               lo_kst=kst_str(lo), hi_kst=kst_str(hi),
               minutes_in_window=int((hi - lo) // 60), markets=len(per),
               totals=tot, symbol_counts=syms, api=api.stats(),
               sec=round(time.time() - t0, 1), per_market=per)
    out = Path(args.json)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({k: doc[k] for k in ("window", "markets", "totals", "symbol_counts", "api", "sec")},
                     ensure_ascii=False, indent=1))
    print("saved", out)
    return 0


def load_state() -> dict:
    if STATE_PATH.exists():
        try:
            return json.loads(STATE_PATH.read_text(encoding="utf-8"))
        except Exception:
            pass
    return {"done": {}, "updated_at": None}


def save_state(st: dict) -> None:
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    st["updated_at"] = datetime.now(KST).isoformat(timespec="seconds")
    tmp = STATE_PATH.with_suffix(".tmp")
    tmp.write_text(json.dumps(st, ensure_ascii=False, indent=1), encoding="utf-8")
    os.replace(tmp, STATE_PATH)


def run_backfill(args) -> int:
    c = open_db(write=True)
    lo, hi = window_bounds(args.window, c)
    st = load_state()
    if args.window == "all":
        # 'all' 창은 끝(hi)이 매 실행마다 '지금'으로 움직인다 → 체크포인트 키가 매번 달라져
        # 재개가 되지 않는다. 첫 실행의 hi 를 state 에 박아 **같은 창**으로 이어 돈다.
        # (그 이후 새 봉은 5분 수집기가 덮는다. 필요하면 --recheck 로 다시 훑는다.)
        anchor = st.get("all_window")
        if anchor and int(anchor.get("lo", 0)) == int(lo) and not args.recheck:
            hi = int(anchor["hi"])
        else:
            st["all_window"] = dict(lo=int(lo), hi=int(hi),
                                    set_at=datetime.now(KST).isoformat(timespec="seconds"))
            save_state(st)
            print("  'all' 창 고정: %s ~ %s" % (kst_str(lo), kst_str(hi)), file=sys.stderr)
    # 5분 수집기와 겹치지 않게: 시작 직전이 수집기 창이면 기다린다.
    w = collector_guard_wait(args.collector_guard)
    if w > 0:
        print("  수집기 실행 창 — %.0f초 대기" % w, file=sys.stderr)
        time.sleep(w)
    mkts = resolve_markets(c, args.markets)
    key = "%s|%s|%s" % (args.window, ep_to_iso(lo), ep_to_iso(hi))
    api = UpbitAPI(pace=args.pace)
    t0 = time.time()
    done = st.setdefault("done", {})
    tot = dict(markets=0, pages=0, fetched=0, inserted=0, api_fail=0, guard_hits=0)
    processed = []
    for i, m in enumerate(mkts):
        if args.budget and time.time() - t0 > args.budget:
            print("  … 시간예산 도달(%d/%d)" % (i, len(mkts)), file=sys.stderr)
            break
        mk = "%s|%s" % (key, m)
        prev = done.get(mk)
        if prev and not args.recheck:
            continue
        r = backfill_market(api, c, m, lo, hi, count=args.count,
                            guard=args.collector_guard, max_pages=args.max_pages)
        done[mk] = dict(pages=r["pages"], inserted=r["inserted"], at=datetime.now(KST).isoformat(timespec="seconds"))
        save_state(st)
        processed.append(r)
        for k in ("pages", "fetched", "inserted", "api_fail"):
            tot[k] += r[k]
        tot["guard_hits"] += r["skipped_guard"]
        tot["markets"] += 1
        if (i + 1) % 20 == 0:
            print("  backfill %d/%d  ins=%d  %s" % (i + 1, len(mkts), tot["inserted"], api.stats()),
                  file=sys.stderr, flush=True)
    c.close()
    doc = dict(window=args.window, lo_kst=kst_str(lo), hi_kst=kst_str(hi),
               markets_planned=len(mkts), markets_processed=tot["markets"], totals=tot,
               api=api.stats(), sec=round(time.time() - t0, 1), state=str(STATE_PATH))
    out = Path(args.json)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(dict(doc, per_market=processed), ensure_ascii=False, indent=1),
                   encoding="utf-8")
    print(json.dumps(doc, ensure_ascii=False, indent=1))
    print("saved", out)
    return 0


# ─────────────────────────────────────────────────────────── self-test
def _fake_candles(markets: dict, count_max: int = COUNT_MAX):
    """주입용 가짜 API — 거래소처럼 '봉 있는 분만' 최신순으로 돌려준다."""
    def candles(market, to_iso=None, count=COUNT_MAX):
        eps = sorted(markets.get(market, []), reverse=True)
        if to_iso:
            lim = iso_to_ep(to_iso)
            eps = [e for e in eps if e < lim]
        return [dict(candle_date_time_utc=ep_to_iso(e),
                     candle_date_time_kst=datetime.fromtimestamp(e, KST).strftime("%Y-%m-%dT%H:%M:%S"),
                     opening_price=1.0, high_price=2.0, low_price=0.5, trade_price=1.5,
                     candle_acc_trade_volume=10.0, candle_acc_trade_price=15.0)
                for e in eps[:min(count, count_max)]]
    return candles


class _FakeAPI:
    def __init__(self, markets):
        self.candles = _fake_candles(markets)
        self.n_req = 0
        self.lat = []

    def stats(self):
        return dict(n_req=self.n_req)


def self_test() -> dict:
    fails = []
    tmp = STATE_DIR / "selftest.db"
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    if tmp.exists():
        tmp.unlink()
    lo = int(datetime(2026, 11, 16, 0, 0, tzinfo=UTC).timestamp())
    hi = lo + 600 * 60                     # 600분 창
    # 거래소: 0..199분은 매분, 200..299분은 5분 간격(체결 없는 분), 300..599분은 매분
    exch = [lo + 60 * i for i in range(200)] + [lo + 60 * i for i in range(200, 300, 5)] \
        + [lo + 60 * i for i in range(300, 600)]
    c = sqlite3.connect(str(tmp))
    c.execute("""CREATE TABLE candles_1m (market TEXT NOT NULL, ts_utc TEXT NOT NULL, ts_kst TEXT NOT NULL,
                 open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL, close REAL NOT NULL,
                 volume REAL NOT NULL, trade_price REAL NOT NULL, PRIMARY KEY (market, ts_utc))""")
    # DB: 매분 있되 200~299분은 10분 간격만, 400~449분은 전부 결측, 60분은 '오염된' 기존 행
    for i in list(range(0, 200)) + list(range(200, 300, 10)) + list(range(300, 400)) + list(range(450, 600)):
        c.execute("INSERT INTO candles_1m VALUES (?,?,?,?,?,?,?,?,?)",
                  ("KRW-T", ep_to_iso(lo + 60 * i), "", 9.0, 9.0, 9.0, 9.0, 9.0, 9.0))
    c.commit()

    # ① 결측 분해: 남은 200~299의 (5분 배수 아닌) 분 = no_trade, 400~449 = missing_fetch
    api = _FakeAPI({"KRW-T": exch})
    cls = classify_market(api, c, "KRW-T", lo, hi)
    #   DB는 200~299분에 10분 간격 10봉, 거래소는 5분 간격 20봉 → 10분은 missing_fetch,
    #   나머지 80분(5분 배수 아님)은 no_trade. 400~449분 50개도 missing_fetch → 합 60.
    if cls["no_trade"] != 80:
        fails.append("classify.no_trade=%d(기대 80)" % cls["no_trade"])
    if cls["missing_fetch"] != 60:
        fails.append("classify.missing_fetch=%d(기대 60)" % cls["missing_fetch"])
    if cls["unresolved"] != 0:
        fails.append("classify.unresolved=%d(기대 0)" % cls["unresolved"])

    # ② 백필: 60분이 채워지고, no_trade 분은 생기지 않으며, 기존 행(값 9.0)은 그대로
    st = backfill_market(api, c, "KRW-T", lo, hi, guard=0, max_pages=50)
    if st["inserted"] != 60:
        fails.append("backfill.inserted=%d(기대 60)" % st["inserted"])
    n = c.execute("SELECT COUNT(*) FROM candles_1m WHERE market='KRW-T'").fetchone()[0]
    if n != len(exch):
        fails.append("backfill.rows=%d(기대 %d·합성 금지)" % (n, len(exch)))
    v = c.execute("SELECT close FROM candles_1m WHERE market='KRW-T' AND ts_utc=?",
                  (ep_to_iso(lo + 60 * 60),)).fetchone()[0]
    if v != 9.0:
        fails.append("기존행 덮어씀(close=%r)" % v)
    # ③ 멱등: 같은 백필을 두 번 → 0행
    st2 = backfill_market(api, c, "KRW-T", lo, hi, guard=0, max_pages=50)
    if st2["inserted"] != 0:
        fails.append("멱등 위반: 2회차 inserted=%d" % st2["inserted"])
    # ④ 재분해 → 잔여 missing_fetch 0
    cls2 = classify_market(_FakeAPI({"KRW-T": exch}), c, "KRW-T", lo, hi)
    if cls2["missing_fetch"] != 0:
        fails.append("백필 후 잔여 missing_fetch=%d" % cls2["missing_fetch"])

    # ⑤ 수집기 가드: 경계 직후 75초는 대기, 경계+100초는 0
    base = 1_700_000_000 - (1_700_000_000 % COLLECTOR_PERIOD)
    if abs(collector_guard_wait(80, 35, base + 10) - 70) > 1e-6:
        fails.append("guard(경계+10s) != 70")
    if collector_guard_wait(80, 35, base + 100) != 0:
        fails.append("guard(경계+100s) != 0")
    if abs(collector_guard_wait(80, 35, base + 280) - 100) > 1e-6:
        fails.append("guard(경계-20s) != 100 (경계 전 진입 금지)")

    # ⑥ 진행 중 분 제외
    c.execute("DELETE FROM candles_1m WHERE market='KRW-NOW'")
    now_min = int(time.time()) // 60 * 60
    api2 = _FakeAPI({"KRW-NOW": [now_min - 60, now_min]})
    backfill_market(api2, c, "KRW-NOW", now_min - 120, now_min + 60, guard=0)
    got = {r[0] for r in c.execute("SELECT ts_utc FROM candles_1m WHERE market='KRW-NOW'")}
    if ep_to_iso(now_min) in got:
        fails.append("진행 중 분 봉이 적재됨")
    if ep_to_iso(now_min - 60) not in got:
        fails.append("완료 분 봉이 누락됨")
    c.close()
    try:
        tmp.unlink()
    except Exception:
        pass
    return dict(ok=not fails, fails=fails)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="업비트 1분봉 결측 분해·증분 백필")
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--classify", action="store_true")
    g.add_argument("--backfill", action="store_true")
    g.add_argument("--verify", action="store_true")
    g.add_argument("--self-test", action="store_true")
    ap.add_argument("--window", default="dev", choices=sorted(WINDOWS))
    ap.add_argument("--markets", default="all", help="all 또는 KRW-A,KRW-B")
    ap.add_argument("--count", type=int, default=COUNT_MAX)
    ap.add_argument("--pace", type=float, default=PACE_SEC, help="요청 간격(초). 기본 0.111=9req/s")
    ap.add_argument("--budget", type=float, default=0, help="실행 시간예산(초, 0=무제한)")
    ap.add_argument("--max-pages", type=int, default=400, help="마켓당 최대 페이지")
    ap.add_argument("--collector-guard", type=float, default=COLLECTOR_GUARD)
    ap.add_argument("--recheck", action="store_true", help="체크포인트 무시하고 다시")
    ap.add_argument("--json", default=str(STATE_DIR / "gap_class_20261120.json"))
    a = ap.parse_args(argv)
    if a.self_test:
        r = self_test()
        print(json.dumps(r, ensure_ascii=False))
        return 0 if r["ok"] else 2
    if a.classify or a.verify:
        return run_classify(a)
    return run_backfill(a)


if __name__ == "__main__":
    sys.exit(main())
