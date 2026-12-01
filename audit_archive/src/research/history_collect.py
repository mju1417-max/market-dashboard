#!/usr/bin/env python3
"""history_collect.py — 과거 대용량 데이터 수집기 (연구 전용, 무료 API)

기존 5분 check.sh 파이프라인의 DB(state/*.db)와 완전히 분리된 research/history_data.db 에만 쓴다.
기존 DB는 절대 열지 않는다(읽기도 안 함).

수집
  1) upbit  : 업비트 KRW 마켓 유동성 상위 N종목의 과거 1분봉 D일치
              GET /v1/candles/minutes/1?market=..&to=..&count=200 (뉴스→과거 페이징)
              초당 요청 상한 UPRATE(기본 4.5/s) + 429 백오프. check.sh(≈7.7/s)와 겹치지 않게 보수적으로.
  2) daily  : 미국 us_universe.json 종목 + 한국 코스피/코스닥 시총 상위 종목의 일봉 2년치(yfinance)
              yf.download(threads=False, 배치 단위) + 배치간 sleep.

재개 가능
  progress 테이블에 (task, key) 별 상태를 남긴다. --budget 초를 넘기면 안전하게 중단하고 남은 개수를 출력한다.
  같은 명령을 다시 실행하면 이어서 받는다.

사용
  python3 research/history_collect.py --task upbit --days 30 --symbols 60 --budget 240
  python3 research/history_collect.py --task daily --us-limit 1400 --kr-limit 1000 --budget 240
  python3 research/history_collect.py --status
"""
from __future__ import annotations

import argparse
import json
import os
import random
import sqlite3
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DB_PATH = Path(os.environ.get("HIST_DB", str(ROOT / "research" / "history_data.db")))
KST = timezone(timedelta(hours=9))
UA = ("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/120.0 Safari/537.36")
UP = "https://api.upbit.com/v1"
STABLE = {"KRW-USDT", "KRW-USDC", "KRW-BUSD", "KRW-DAI", "KRW-TUSD", "KRW-USDE", "KRW-PYUSD",
          "KRW-RLUSD", "KRW-FDUSD", "KRW-USD1", "KRW-EUR", "KRW-JPY", "KRW-GBP", "KRW-CNY"}


# ─────────────────────────────── db ───────────────────────────────
SCHEMA = """
CREATE TABLE IF NOT EXISTS upbit_1m (
  market TEXT NOT NULL, ts INTEGER NOT NULL,           -- ts: unix seconds (UTC)
  open REAL, high REAL, low REAL, close REAL,
  volume REAL, trade_value REAL,
  PRIMARY KEY (market, ts)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS daily (
  symbol TEXT NOT NULL, date TEXT NOT NULL,
  open REAL, high REAL, low REAL, close REAL, volume REAL,
  market TEXT, currency TEXT, name TEXT,
  PRIMARY KEY (symbol, date)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS progress (
  task TEXT NOT NULL, key TEXT NOT NULL,
  status TEXT NOT NULL,          -- done | partial | error
  rows INTEGER DEFAULT 0,
  cursor TEXT,                   -- 진행 커서(ISO)
  err TEXT, updated_at TEXT,
  PRIMARY KEY (task, key)
);
CREATE INDEX IF NOT EXISTS ix_upbit_market ON upbit_1m(market, ts);
CREATE INDEX IF NOT EXISTS ix_daily_symbol ON daily(symbol, date);
"""


def db_open():
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(DB_PATH), timeout=30)
    conn.executescript(SCHEMA)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.commit()
    return conn


def now_iso():
    return datetime.now(KST).isoformat(timespec="seconds")


# ─────────────────────────── http ───────────────────────────
class Rate:
    """토큰버킷: rate(회/초) 상한 + 지터. 스레드 공유(전체 프로세스 합계가 상한을 넘지 않는다)."""
    def __init__(self, rate: float):
        self.rate = rate
        self.next_t = time.monotonic()
        self.lock = threading.Lock()

    def wait(self):
        with self.lock:
            now = time.monotonic()
            slot = max(self.next_t, now)
            self.next_t = slot + 1.0 / self.rate + random.uniform(0, 0.02)
        d = slot - time.monotonic()
        if d > 0:
            time.sleep(d)

    def punish(self, sec=3.0):
        with self.lock:
            self.next_t = max(self.next_t, time.monotonic() + sec)


def http_json(url, tries=4, rl: Rate | None = None, timeout=25):
    last = None
    for k in range(tries):
        if rl:
            rl.wait()
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read().decode())
        except urllib.error.HTTPError as e:
            last = e
            if e.code == 429:
                if rl:
                    rl.punish(3.0 + 2.0 * k)
                else:
                    time.sleep(2.0 + 2.0 * k)
                continue
            if 500 <= e.code < 600:
                time.sleep(1.0 + k)
                continue
            raise
        except Exception as e:  # timeout, reset
            last = e
            time.sleep(1.0 + 1.5 * k)
    raise last if last else RuntimeError("http failed")


# ─────────────────────────── upbit ───────────────────────────
def upbit_universe(n: int):
    mk = http_json(f"{UP}/market/all?isDetails=false")
    names = [m["market"] for m in mk]
    tk = []
    for i in range(0, len(names), 90):          # /ticker 는 1회 100마켓 제한
        tk += http_json(f"{UP}/ticker?markets=" + ",".join(names[i:i + 90]))
        time.sleep(0.2)
    rows = []
    for t in tk:
        m = t["market"]
        if not m.startswith("KRW-"):
            continue
        if m in STABLE:
            continue
        price = float(t["trade_price"])
        tv = float(t["acc_trade_price_24h"])
        if price < 10:            # 10원 미만 틱 노이즈 제외(사용자 기준)
            continue
        rows.append((m, tv, price))
    rows.sort(key=lambda x: -x[1])
    picked = rows[:n]
    return [(r[0], r[1]) for r in picked]


def _fetch_upbit_symbol(market, cutoff, to0, rl, page_cap=400):
    """한 종목을 cutoff까지 과거로 페이징. DB는 건드리지 않고 행만 돌려준다(쓰기는 메인 스레드)."""
    rows, err, pages, to = [], None, 0, to0
    stop = False
    while not stop and pages < page_cap:
        url = f"{UP}/candles/minutes/1?market={market}&count=200"
        if to:
            url += f"&to={to}"
        try:
            data = http_json(url, rl=rl)
        except urllib.error.HTTPError as e:
            err = f"HTTP {e.code}"
            break
        except Exception as e:
            err = repr(e)[:120]
            break
        if not data:
            stop = True
            break
        pages += 1
        for c in data:
            ts = int(datetime.strptime(c["candle_date_time_utc"], "%Y-%m-%dT%H:%M:%S")
                     .replace(tzinfo=timezone.utc).timestamp())
            if ts < cutoff:
                continue
            rows.append((market, ts, float(c["opening_price"]), float(c["high_price"]),
                         float(c["low_price"]), float(c["trade_price"]),
                         float(c["candle_acc_trade_volume"]), float(c["candle_acc_trade_price"])))
        oldest_ts = min(int(datetime.strptime(c["candle_date_time_utc"], "%Y-%m-%dT%H:%M:%S")
                            .replace(tzinfo=timezone.utc).timestamp()) for c in data)
        if oldest_ts <= cutoff or len(data) < 200 or pages >= page_cap:
            stop = True
        else:
            to = datetime.fromtimestamp(oldest_ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    status = "done" if (stop and err is None and pages < page_cap) else ("error" if err else "partial")
    return market, rows, to, status, err, pages


def collect_upbit(days: int, symbols: int, budget: float, rate: float, workers: int = 4):
    conn = db_open()
    rl = Rate(rate)
    uni = upbit_universe(symbols)
    conn.execute("INSERT OR REPLACE INTO progress(task,key,status,rows,cursor,updated_at) VALUES(?,?,?,?,?,?)",
                 ("upbit_universe", "list", "done", len(uni), json.dumps([u[0] for u in uni]), now_iso()))
    conn.commit()
    print(f"[upbit] universe {len(uni)}종목 (24h 거래대금 상위): {', '.join(m for m, _ in uni[:8])} ...", flush=True)

    cutoff = int((datetime.now(timezone.utc) - timedelta(days=days)).timestamp())
    t0 = time.monotonic()
    jobs = []
    done_cnt = 0
    for market, tv24 in uni:
        pr = conn.execute("SELECT status, rows, cursor FROM progress WHERE task='upbit_1m' AND key=?",
                          (market,)).fetchone()
        if pr and pr[0] == "done":
            done_cnt += 1
            continue
        to = None
        if pr and pr[2]:
            to = pr[2]
        else:
            oldest = conn.execute("SELECT MIN(ts) FROM upbit_1m WHERE market=?", (market,)).fetchone()[0]
            if oldest and oldest <= cutoff + 86400:
                to = datetime.fromtimestamp(oldest, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
        jobs.append((market, to))
    print(f"[upbit] 이미 완료 {done_cnt} / 이번 대상 {len(jobs)}종목 / {days}일 / {rate}/s×{workers}thread", flush=True)

    total_new = 0
    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = {ex.submit(_fetch_upbit_symbol, m, cutoff, to, rl): m for m, to in jobs}
        finished = 0
        for fu in as_completed(futs, timeout=None):
            market, rows, to, status, err, pages = fu.result()
            finished += 1
            if rows:
                conn.executemany("INSERT OR IGNORE INTO upbit_1m VALUES(?,?,?,?,?,?,?,?)", rows)
                conn.commit()
                total_new += len(rows)
            full = conn.execute("SELECT COUNT(*), MIN(ts), MAX(ts) FROM upbit_1m WHERE market=?",
                                (market,)).fetchone()
            span_ok = full[1] is not None and full[1] <= cutoff + 3600
            if status == "partial" and span_ok:
                status = "done"
            conn.execute("INSERT OR REPLACE INTO progress(task,key,status,rows,cursor,err,updated_at) "
                         "VALUES(?,?,?,?,?,?,?)",
                         ("upbit_1m", market, status, full[0], None if status == "done" else to, err, now_iso()))
            conn.commit()
            if status == "done":
                done_cnt += 1
            el = time.monotonic() - t0
            print(f"[upbit] {finished}/{len(jobs)} {market} +{len(rows)} pages={pages} 누적={full[0]} "
                  f"{datetime.fromtimestamp(full[1], KST):%m-%d %H:%M}~{datetime.fromtimestamp(full[2], KST):%m-%d %H:%M} "
                  f"{status} {err or ''} ({el:.0f}s, {total_new/max(el,1):.0f}봉/s)", flush=True)
            if time.monotonic() - t0 > budget:
                break
    remaining = conn.execute("SELECT COUNT(*) FROM progress WHERE task='upbit_1m' AND status!='done'").fetchone()[0]
    tot = conn.execute("SELECT COUNT(*) FROM upbit_1m").fetchone()[0]
    conn.close()
    print(f"[upbit] 이번 실행 +{total_new:,}봉 / DB 누적 {tot:,}봉 / 완료 {done_cnt}종목 / 남은 {remaining}종목 "
          f"({time.monotonic()-t0:.0f}s)", flush=True)
    return remaining


# ─────────────────────────── daily ───────────────────────────
def naver_universe(limit_kospi: int, limit_kosdaq: int):
    out = []
    for mkt, lim in (("KOSPI", limit_kospi), ("KOSDAQ", limit_kosdaq)):
        page = 1
        got = 0
        while got < lim:
            url = f"https://m.stock.naver.com/api/stocks/marketValue/{mkt}?page={page}&pageSize=100"
            try:
                d = http_json(url)
            except Exception as e:
                print(f"[daily] naver {mkt} page{page} err {repr(e)[:100]}", flush=True)
                break
            st = d.get("stocks") or []
            if not st:
                break
            for s in st:
                if s.get("stockEndType") != "stock":      # ETF/ETN/리츠 제외
                    continue
                code = s["itemCode"]
                suf = ".KS" if mkt == "KOSPI" else ".KQ"
                out.append(dict(symbol=code + suf, code=code, name=s.get("stockName"),
                                market=mkt, currency="KRW",
                                mv=float(s.get("marketValueRaw") or 0)))
                got += 1
            page += 1
            if page > 30:
                break
            time.sleep(0.25)
        print(f"[daily] naver {mkt} {got}종목", flush=True)
    return out[: limit_kospi + limit_kosdaq]


def us_universe(limit: int):
    p = ROOT / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_universe.json"
    d = json.loads(p.read_text())
    syms = d.get("symbols") or []
    return [dict(symbol=s, code=s, name=s, market="US", currency="USD", mv=0.0) for s in syms[:limit]]


def collect_daily(us_limit: int, kr_limit: int, budget: float, years: int = 2, refresh: bool = False):
    import yfinance as yf
    conn = db_open()
    t0 = time.monotonic()
    if refresh:
        conn.execute("DELETE FROM progress WHERE task='daily'")
        conn.commit()
    uni = us_universe(us_limit) + naver_universe(int(kr_limit * 0.6), int(kr_limit * 0.4))
    have = {r[0] for r in conn.execute("SELECT key FROM progress WHERE task='daily' AND status='done'")}
    info = {u["symbol"]: u for u in uni}
    todo = [u for u in uni if u["symbol"] not in have]
    print(f"[daily] 대상 {len(uni)}종목 (이미 완료 {len(have)}) → 이번 {len(todo)}종목", flush=True)
    B = 40
    total_new = 0
    i = 0
    while i < len(todo):
        if time.monotonic() - t0 > budget:
            break
        chunk = todo[i:i + B]
        i += B
        syms = [c["symbol"] for c in chunk]
        try:
            df = yf.download(syms, period=f"{years}y", interval="1d", group_by="ticker",
                             auto_adjust=True, threads=False, progress=False, actions=False)
        except Exception as e:
            print(f"[daily] batch err {repr(e)[:150]} → 3s 후 개별 재시도", flush=True)
            time.sleep(3)
            df = None
        ok = 0
        for s in syms:
            rows = []
            try:
                if df is not None and len(syms) > 1 and s in df.columns.get_level_values(0):
                    sub = df[s]
                elif df is not None and len(syms) == 1:
                    sub = df
                else:
                    sub = yf.download(s, period=f"{years}y", interval="1d", auto_adjust=True,
                                      threads=False, progress=False, actions=False)
                sub = sub.dropna(subset=["Close"])
                for dt, r in sub.iterrows():
                    if any(float(r[k]) != float(r[k]) for k in ("Open", "High", "Low", "Close", "Volume")):
                        continue
                    rows.append((s, dt.strftime("%Y-%m-%d"), float(r["Open"]), float(r["High"]),
                                 float(r["Low"]), float(r["Close"]), float(r["Volume"]),
                                 info[s]["market"], info[s]["currency"], info[s]["name"]))
            except Exception:
                rows = []
            if rows:
                conn.executemany("INSERT OR REPLACE INTO daily VALUES(?,?,?,?,?,?,?,?,?,?)", rows)
                total_new += len(rows)
                ok += 1
                conn.execute("INSERT OR REPLACE INTO progress(task,key,status,rows,err,updated_at) VALUES(?,?,?,?,?,?)",
                             ("daily", s, "done", len(rows), None, now_iso()))
            else:
                conn.execute("INSERT OR REPLACE INTO progress(task,key,status,rows,err,updated_at) VALUES(?,?,?,?,?,?)",
                             ("daily", s, "error", 0, "no data", now_iso()))
        conn.commit()
        el = time.monotonic() - t0
        print(f"[daily] {i}/{len(todo)} 배치 ok {ok}/{len(syms)} +{total_new:,}건 ({el:.0f}s)", flush=True)
        time.sleep(0.8)
    done = conn.execute("SELECT COUNT(*) FROM progress WHERE task='daily' AND status='done'").fetchone()[0]
    errn = conn.execute("SELECT COUNT(*) FROM progress WHERE task='daily' AND status='error'").fetchone()[0]
    tot = conn.execute("SELECT COUNT(*), COUNT(DISTINCT symbol) FROM daily").fetchone()
    conn.close()
    print(f"[daily] 이번 +{total_new:,}건 / DB 누적 {tot[0]:,}건 {tot[1]}종목 / 완료 {done}·실패 {errn} "
          f"({time.monotonic()-t0:.0f}s)", flush=True)
    return len(uni) - done


def status():
    conn = db_open()
    print("DB:", DB_PATH, f"({DB_PATH.stat().st_size/1e6:.0f} MB)")
    for r in conn.execute("SELECT task, status, COUNT(*), SUM(rows) FROM progress GROUP BY task, status"):
        print("  progress", r)
    u = conn.execute("SELECT COUNT(*), COUNT(DISTINCT market), MIN(ts), MAX(ts) FROM upbit_1m").fetchone()
    if u[0]:
        print(f"  upbit_1m {u[0]:,}봉 {u[1]}종목 "
              f"{datetime.fromtimestamp(u[2], KST):%Y-%m-%d %H:%M} ~ {datetime.fromtimestamp(u[3], KST):%Y-%m-%d %H:%M}")
    d = conn.execute("SELECT COUNT(*), COUNT(DISTINCT symbol), MIN(date), MAX(date) FROM daily").fetchone()
    if d[0]:
        print(f"  daily {d[0]:,}행 {d[1]}종목 {d[2]} ~ {d[3]}")
    for r in conn.execute("SELECT market, COUNT(*), COUNT(*) FROM daily GROUP BY market"):
        print("   ", r[0], r[1])
    conn.close()


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--task", choices=["upbit", "daily", "status"], default="status")
    ap.add_argument("--days", type=int, default=30)
    ap.add_argument("--symbols", type=int, default=60)
    ap.add_argument("--rate", type=float, default=5.0)
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--us-limit", type=int, default=1400)
    ap.add_argument("--kr-limit", type=int, default=1000)
    ap.add_argument("--years", type=int, default=2)
    ap.add_argument("--refresh", action="store_true")
    ap.add_argument("--budget", type=float, default=240.0)
    a = ap.parse_args(argv)
    if a.task == "status":
        status()
    elif a.task == "upbit":
        collect_upbit(a.days, a.symbols, a.budget, a.rate, a.workers)
    else:
        collect_daily(a.us_limit, a.kr_limit, a.budget, a.years, a.refresh)


if __name__ == "__main__":
    main()
