#!/usr/bin/env python3
"""
한국장 수급·공시·일봉 수집기 (무료 네이버 소스, python stdlib만 사용).

기존 5분 파이프라인(🇰🇷-한국주식-패턴-분석)과 완전 분리된 연구용 DB를 쓴다.
- kr_1m.db 는 읽지도 쓰지도 않는다(수집 대상 아님).
- 네이버 요청 간 0.15초 간격(초당 ~6.6회), UA 지정, 429/5xx는 지수 백오프.

태스크
  universe : KOSPI/KOSDAQ 시총순 목록 → 종목 메타(시총·거래대금·종가)
  daily    : fchart 일봉 500거래일 (EUC-KR XML)
  supply   : m.stock trend 60거래일 (외국인/기관/개인 순매매, 외인보유율)
  disc     : m.stock disclosure 2페이지(100건, 약 1년)

사용:
  python3 research/kr_alpha_collect.py --task universe --budget 50
  python3 research/kr_alpha_collect.py --task daily --budget 250
  python3 research/kr_alpha_collect.py --task supply --budget 250
  python3 research/kr_alpha_collect.py --task disc --budget 250 --only top
"""
import argparse
import json
import os
import re
import sqlite3
import sys
import threading
import time
import urllib.error
import urllib.request

DB = "research/kr_alpha.db"
UA = "Mozilla/5.0 (Linux; Android 13; SM-S911N) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Mobile Safari/537.36"
SLEEP = 0.15
NOISE_WORDS = ("ETN", "ETF", "스팩", "인버스", "레버리지", "선물", "합성", "TR", "KODEX", "TIGER", "KBSTAR", "ARIRANG", "HANARO", "SOL ", "ACE ", "PLUS ")


# ------------------------------------------------------------------ db
def connect():
    c = sqlite3.connect(DB, timeout=30, check_same_thread=False)
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("PRAGMA synchronous=NORMAL")
    c.executescript("""
    CREATE TABLE IF NOT EXISTS universe(
        symbol TEXT PRIMARY KEY, name TEXT, market TEXT,
        market_cap INTEGER, trading_value INTEGER, close INTEGER, updated_at TEXT);
    CREATE TABLE IF NOT EXISTS daily(
        symbol TEXT NOT NULL, date TEXT NOT NULL,
        open REAL, high REAL, low REAL, close REAL, volume REAL,
        PRIMARY KEY(symbol, date)) WITHOUT ROWID;
    CREATE TABLE IF NOT EXISTS supply(
        symbol TEXT NOT NULL, date TEXT NOT NULL,
        foreign_net REAL, organ_net REAL, indiv_net REAL, foreign_hold_ratio REAL,
        close REAL, volume REAL,
        PRIMARY KEY(symbol, date)) WITHOUT ROWID;
    CREATE TABLE IF NOT EXISTS disc(
        symbol TEXT NOT NULL, dt TEXT NOT NULL, title TEXT,
        PRIMARY KEY(symbol, dt, title)) WITHOUT ROWID;
    CREATE TABLE IF NOT EXISTS progress(
        task TEXT NOT NULL, key TEXT NOT NULL, status TEXT, rows INTEGER,
        err TEXT, updated_at TEXT, PRIMARY KEY(task, key)) WITHOUT ROWID;
    """)
    return c


def now():
    return time.strftime("%Y-%m-%dT%H:%M:%S+09:00", time.localtime())


# ------------------------------------------------------------------ http
_last = [0.0]
_rate_lock = threading.Lock()
RATE_PER_SEC = [6.0]


def throttle():
    """전역 요청 레이트 제한(스레드 공용)."""
    with _rate_lock:
        gap = 1.0 / RATE_PER_SEC[0]
        wait = gap - (time.time() - _last[0])
        if wait > 0:
            time.sleep(wait)
        _last[0] = time.time()


def fetch(url, tries=3, timeout=20):
    """레이트리밋 지키며 GET. bytes 반환. 실패 시 예외."""
    for attempt in range(tries):
        throttle()
        req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept-Language": "ko-KR,ko;q=0.9"})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read()
        except urllib.error.HTTPError as e:
            if e.code in (429, 500, 502, 503, 504) and attempt < tries - 1:
                time.sleep(2.0 * (attempt + 1))
                continue
            raise
        except Exception:
            if attempt < tries - 1:
                time.sleep(1.5 * (attempt + 1))
                continue
            raise


def fetch_json(url, **kw):
    return json.loads(fetch(url, **kw).decode("utf-8", "replace"))


def num(s):
    if s is None:
        return None
    if isinstance(s, (int, float)):
        return float(s)
    s = str(s).replace(",", "").replace("+", "").replace("%", "").strip()
    if s in ("", "N/A", "-"):
        return None
    try:
        return float(s)
    except ValueError:
        return None


# ------------------------------------------------------------------ tasks
def is_noise(name, code):
    n = name or ""
    up = n.upper()
    for w in NOISE_WORDS:
        if w.upper() in up:
            return True
    if len(code) != 6 or not code.isdigit():
        return True
    if n.endswith("우") or n.endswith("우B") or n.endswith("우C"):
        return True
    if re.match(r"^\d", n) and "우" in n:
        return True
    return False


def task_universe(c):
    for mkt in ("KOSPI", "KOSDAQ"):
        page = 1
        total = None
        while True:
            d = fetch_json(f"https://m.stock.naver.com/api/stocks/marketValue/{mkt}?page={page}&pageSize=100")
            if total is None:
                total = d.get("totalCount") or 0
            stocks = d.get("stocks") or []
            if not stocks:
                break
            for s in stocks:
                code = str(s.get("itemCode") or "")
                name = s.get("stockName") or ""
                if is_noise(name, code):
                    continue
                close = num(s.get("closePrice"))
                if close is None or close < 1000:
                    continue
                c.execute(
                    "INSERT OR REPLACE INTO universe(symbol,name,market,market_cap,trading_value,close,updated_at)"
                    " VALUES(?,?,?,?,?,?,?)",
                    (code, name, mkt, num(s.get("marketValue")), num(s.get("accumulatedTradingValue")), close, now()),
                )
            c.commit()
            page += 1
            if page * 100 >= total or page > 60:
                break
        c.execute("INSERT OR REPLACE INTO progress VALUES('universe',?,'done',?,NULL,?)",
                  (mkt, c.execute("SELECT count(*) FROM universe WHERE market=?", (mkt,)).fetchone()[0], now()))
        c.commit()
    print("universe", c.execute("SELECT market,count(*) FROM universe GROUP BY market").fetchall())


def symbols(c, only=None, limit=None):
    if only == "surge":
        codes = []
        try:
            sp = json.load(open("scheduled-actions/🇰🇷-한국주식-패턴-분석/state/surge_patterns.json"))
            seen = set()
            for s in sp.get("surges", []):
                cd = s.get("code")
                if cd and cd not in seen:
                    seen.add(cd)
                    codes.append(cd)
        except Exception as e:
            print("surge load err", e)
        return codes
    rows = [r[0] for r in c.execute("SELECT symbol FROM universe ORDER BY market_cap DESC")]
    if limit:
        rows = rows[:limit]
    return rows


def pending(c, task, keys):
    done = {r[0] for r in c.execute("SELECT key FROM progress WHERE task=? AND status IN ('done','empty')", (task,))}
    return [k for k in keys if k not in done]


def run_parallel(c, items, task, fetch_one, budget, threads):
    import concurrent.futures as cf
    t0 = time.time()
    wlock = threading.Lock()
    stats = {"ok": 0, "err": 0}

    def one(code):
        with wlock:
            if time.time() - t0 > budget:
                return
        try:
            rows, status = fetch_one(code)
            with wlock:
                if rows:
                    if task == "daily":
                        c.executemany("INSERT OR REPLACE INTO daily VALUES(?,?,?,?,?,?,?)", rows)
                    elif task.startswith("supply"):
                        c.executemany("INSERT OR REPLACE INTO supply VALUES(?,?,?,?,?,?,?,?)", rows)
                    else:
                        c.executemany("INSERT OR REPLACE INTO disc VALUES(?,?,?)", rows)
                c.execute("INSERT OR REPLACE INTO progress VALUES(?,?,?,?,NULL,?)",
                          (task, code, status, len(rows), now()))
                c.commit()
                stats["ok"] += 1
        except Exception as e:
            with wlock:
                stats["err"] += 1
                c.execute("INSERT OR REPLACE INTO progress VALUES(?,?,'error',0,?,?)",
                          (task, code, repr(e)[:200], now()))
                c.commit()

    with cf.ThreadPoolExecutor(max_workers=threads) as ex:
        list(ex.map(one, items))
    print(f"{task}: {stats['ok']} ok, {stats['err']} err, remaining {len(items) - stats['ok']}")


def one_daily(code):
    b = fetch(f"https://fchart.stock.naver.com/sise.nhn?symbol={code}&timeframe=day&count=520&requestType=0")
    txt = b.decode("euc-kr", "replace")
    rows = []
    for it in re.findall(r'data="(\d{8}\|[^"]+)"', txt):
        p = it.split("|")
        if len(p) < 6:
            continue
        d = p[0]
        o, h, l, cl = num(p[1]), num(p[2]), num(p[3]), num(p[4])
        v = num(p[5])
        if None in (o, h, l, cl):
            continue
        rows.append((code, f"{d[:4]}-{d[4:6]}-{d[6:]}", o, h, l, cl, v or 0))
    return rows, ("done" if rows else "empty")


def one_supply(code):
    d = fetch_json(f"https://m.stock.naver.com/api/stock/{code}/trend?pageSize=60&page=1")
    rows = []
    for it in d:
        bd = str(it.get("bizdate") or "")
        if len(bd) != 8:
            continue
        rows.append((
            code, f"{bd[:4]}-{bd[4:6]}-{bd[6:]}",
            num(it.get("foreignerPureBuyQuant")), num(it.get("organPureBuyQuant")),
            num(it.get("individualPureBuyQuant")), num(it.get("foreignerHoldRatio")),
            num(it.get("closePrice")), num(it.get("accumulatedTradingVolume")),
        ))
    return rows, ("done" if rows else "empty")


def one_disc(code):
    rows = []
    for page in (1, 2):
        d = fetch_json(f"https://m.stock.naver.com/api/stock/{code}/disclosure?pageSize=50&page={page}")
        if not isinstance(d, list) or not d:
            break
        for it in d:
            dt = str(it.get("datetime") or "")
            title = str(it.get("title") or "")
            if dt and title:
                rows.append((code, dt, title))
        if len(d) < 50:
            break
    return rows, ("done" if rows else "empty")


def task_daily(c, budget, limit=None, threads=6):
    keys = pending(c, "daily", symbols(c, limit=limit))
    run_parallel(c, keys, "daily", one_daily, budget, threads)


def task_supply(c, budget, limit=None, threads=6):
    keys = pending(c, "supply", symbols(c, limit=limit))
    run_parallel(c, keys, "supply", one_supply, budget, threads)


def one_supply_deep(code):
    """현재 최소일 이전으로 bizdate 커서를 밀며 target_days까지 거슬러 수집."""
    TARGET = 320
    cur = fetch_json(f"https://m.stock.naver.com/api/stock/{code}/trend?pageSize=60&page=1")
    rows = []
    got = 0
    while cur:
        parsed = []
        for it in cur:
            bd = str(it.get("bizdate") or "")
            if len(bd) != 8:
                continue
            parsed.append((
                code, f"{bd[:4]}-{bd[4:6]}-{bd[6:]}",
                num(it.get("foreignerPureBuyQuant")), num(it.get("organPureBuyQuant")),
                num(it.get("individualPureBuyQuant")), num(it.get("foreignerHoldRatio")),
                num(it.get("closePrice")), num(it.get("accumulatedTradingVolume")),
            ))
        rows.extend(parsed)
        got += len(parsed)
        if not parsed or got >= TARGET:
            break
        oldest = parsed[-1][1].replace("-", "")
        try:
            cur = fetch_json(f"https://m.stock.naver.com/api/stock/{code}/trend?pageSize=60&bizdate={oldest}")
        except Exception:
            break
    return rows, ("done" if rows else "empty")


def supply_deep_set(c, min_events=4, cap=750):
    """일봉 +10% 이벤트가 많은 종목 = 수급 검증 대상. 급등 표본 코드는 항상 포함."""
    rows = c.execute("SELECT symbol,date,close FROM daily ORDER BY symbol,date").fetchall()
    prev = {}
    ev = {}
    for sym, d, cl in rows:
        p = prev.get(sym)
        if p and p > 0 and (cl / p - 1) * 100 >= 10:
            ev[sym] = ev.get(sym, 0) + 1
        prev[sym] = cl
    surge = set(symbols(c, only="surge"))
    mcap = dict(c.execute("SELECT symbol,market_cap FROM universe"))
    pool = [s for s in ev if ev[s] >= min_events]
    pool.sort(key=lambda s: -(mcap.get(s) or 0))
    picks = pool[:cap]
    for s in surge:
        if s not in picks and s in mcap:
            picks.append(s)
    return picks


def task_supply_deep(c, budget, threads=5):
    keys = supply_deep_set(c)
    done = {r[0] for r in c.execute("SELECT key FROM progress WHERE task='supply_deep' AND status IN ('done','empty')")}
    keys = [k for k in keys if k not in done]
    print("supply_deep targets", len(keys))
    run_parallel(c, keys, "supply_deep", one_supply_deep, budget, threads)


def task_disc(c, budget, only=None, threads=6):
    keys0 = symbols(c, only="surge")
    if only != "surge":
        seen = set(keys0)
        for r in c.execute("SELECT symbol FROM universe ORDER BY market_cap DESC LIMIT 900"):
            if r[0] not in seen:
                seen.add(r[0]); keys0.append(r[0])
        for r in c.execute("SELECT symbol FROM universe ORDER BY trading_value DESC LIMIT 300"):
            if r[0] not in seen:
                seen.add(r[0]); keys0.append(r[0])
    keys = pending(c, "disc", keys0)
    print("disc target", len(keys))
    run_parallel(c, keys, "disc", one_disc, budget, threads)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--task", required=True, choices=["universe", "daily", "supply", "supply_deep", "disc"])
    ap.add_argument("--budget", type=float, default=240)
    ap.add_argument("--limit", type=int, default=None)
    ap.add_argument("--only", default=None)
    ap.add_argument("--threads", type=int, default=6)
    ap.add_argument("--rate", type=float, default=6.0)
    a = ap.parse_args()
    RATE_PER_SEC[0] = a.rate
    c = connect()
    c.execute("PRAGMA busy_timeout=30000")
    if a.task == "universe":
        task_universe(c)
    elif a.task == "daily":
        task_daily(c, a.budget, a.limit, a.threads)
    elif a.task == "supply":
        task_supply(c, a.budget, a.limit, a.threads)
    elif a.task == "supply_deep":
        task_supply_deep(c, a.budget, a.threads)
    else:
        task_disc(c, a.budget, a.only, a.threads)
    for t in ("daily", "supply", "disc"):
        q = c.execute("SELECT status,count(*) FROM progress WHERE task=? GROUP BY status", (t,)).fetchall()
        print(t, q)
    c.close()


if __name__ == "__main__":
    main()
