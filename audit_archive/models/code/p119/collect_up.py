#!/usr/bin/env python3
"""P119 — 업비트 전 원화마켓 장기 15m/1h/4h 수집 → research/.p119/bars.db

- 대상: KRW 마켓 전체(302). BTC 포함(지수 기준봉 역할).
- 1h : 최대 9,000봉(약 1년), 4h : 최대 2,200봉(약 1년), 15m : 최대 5,800봉(약 60일)
- 업비트 공개 REST candles/minutes/{15,60,240}, 200봉/페이지, 초당 8회 제한 준수.
- 기존 운영 DB 접근 없음(신규 전용 DB만 사용).
"""
import calendar
import json
import os
import sqlite3
import sys
import threading
import time

import requests

BASE = os.path.dirname(os.path.abspath(__file__)) + "/"
DB = BASE + "bars.db"
LIMIT = {"15m": 11520, "1h": 15000, "4h": 6000}
UNIT = {"15m": 15, "1h": 60, "4h": 240}


def log(*a):
    print(*a, flush=True)


def init_db():
    con = sqlite3.connect(DB, timeout=120)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA synchronous=NORMAL")
    con.executescript("""
    CREATE TABLE IF NOT EXISTS bars(
      market TEXT NOT NULL, symbol TEXT NOT NULL, interval TEXT NOT NULL,
      ts INTEGER NOT NULL,
      open REAL, high REAL, low REAL, close REAL, volume REAL, value REAL,
      PRIMARY KEY(market, symbol, interval, ts)) WITHOUT ROWID;
    CREATE TABLE IF NOT EXISTS symbols(
      market TEXT NOT NULL, symbol TEXT NOT NULL, interval TEXT NOT NULL,
      name TEXT, n_bars INTEGER, first_ts INTEGER, last_ts INTEGER,
      source TEXT, status TEXT, note TEXT,
      PRIMARY KEY(market, symbol, interval));
    CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT);
    """)
    con.commit()
    return con


def set_meta(con, k, v):
    con.execute("insert or replace into meta(key,value) values(?,?)",
                (k, json.dumps(v, ensure_ascii=False)))
    con.commit()


class Limiter:
    def __init__(self, rate=8.0):
        self.rate = rate
        self.lock = threading.Lock()
        self.next = time.time()

    def wait(self):
        with self.lock:
            now = time.time()
            self.next = max(self.next, now)
            self.next += 1.0 / self.rate
            d = self.next - now
        if d > 0:
            time.sleep(d)


LIM = Limiter(8.0)
# 5개 스레드가 하나의 9/s 예산을 나눠 쓴다(업비트 공개 API 초당 제한 준수)


def up_markets():
    for _ in range(4):
        try:
            r = requests.get("https://api.upbit.com/v1/market/all", timeout=20)
            r.raise_for_status()
            return [(m["market"], m.get("korean_name", "")) for m in r.json()
                    if m["market"].startswith("KRW-")]
        except Exception:
            time.sleep(1.0)
    raise RuntimeError("market/all failed")


def ranked_markets():
    """24시간 거래대금 순위 (업비트 ticker 1회 호출)."""
    names = dict(up_markets())
    mk = [m for m in names if m.startswith("KRW-")]
    rows = []
    for j in range(0, len(mk), 80):
        r = requests.get("https://api.upbit.com/v1/ticker",
                         params={"markets": ",".join(mk[j:j + 80])}, timeout=20)
        r.raise_for_status()
        rows += [(t["market"], t.get("acc_trade_price_24h", 0) or 0) for t in r.json()]
    rows.sort(key=lambda x: -x[1])
    return [(m, names.get(m, ""), v) for m, v in rows if m.startswith("KRW-")]


def epoch(utc_str):
    # 2026-11-29T09:00:00 (UTC)
    return int(calendar.timegm(time.strptime(utc_str, "%Y-%m-%dT%H:%M:%S")))


def fetch(market, interval):
    limit = LIMIT[interval]
    unit = UNIT[interval]
    out = {}
    to = None
    to_epoch = None
    pages = 0
    while len(out) < limit:
        params = {"market": market, "count": 200}
        if to:
            params["to"] = to
        js = None
        for attempt in range(10):
            try:
                LIM.wait()
                r = requests.get(f"https://api.upbit.com/v1/candles/minutes/{unit}",
                                 params=params, timeout=20)
                if r.status_code == 429:
                    time.sleep(0.15 + 0.1 * attempt)
                    continue
                r.raise_for_status()
                js = r.json()
                break
            except Exception:
                time.sleep(0.6 * (attempt + 1))
        if not js:
            break
        page_min = None
        page_min_str = None
        for c in js:
            ts = epoch(c["candle_date_time_utc"])
            if page_min is None or ts < page_min:
                page_min, page_min_str = ts, c["candle_date_time_utc"]
            out[ts] = (float(c["opening_price"]), float(c["high_price"]), float(c["low_price"]),
                       float(c["trade_price"]), float(c["candle_acc_trade_volume"]),
                       float(c["candle_acc_trade_price"]))
        pages += 1
        if len(js) < 200 or page_min is None or (to is not None and page_min >= to_epoch):
            break
        to, to_epoch = page_min_str, page_min
    return out, pages


def main():
    interval = sys.argv[1] if len(sys.argv) > 1 else "1h"
    topn = int(sys.argv[2]) if len(sys.argv) > 2 else 302
    budget = float(sys.argv[3]) if len(sys.argv) > 3 else 1e9
    con = init_db()
    done = {r[0] for r in con.execute(
        "select symbol from symbols where market='UP' and interval=? and status='ok'", (interval,))}
    rk = ranked_markets()
    set_meta(con, "UP_rank_" + interval, {"n": len(rk), "top": [(m, round(v)) for m, n, v in rk[:topn]]})
    allm = [(m, n) for m, n, v in rk[:topn]]
    mks = [(m, n) for m, n in allm if m not in done]
    log(f"resume: {len(done)} already ok, {len(mks)} pending of {len(allm)} (top {topn})")
    con.execute("delete from symbols where market='UP' and interval=? and status!='ok'", (interval,))
    con.commit()
    log(f"UP {interval}: {len(mks)} markets pending (top {topn})")
    t0 = time.time()
    ok = fail = 0
    import threading as _th
    from concurrent.futures import ThreadPoolExecutor, as_completed

    def work(item):
        mk, nm = item
        try:
            return mk, nm, fetch(mk, interval), None
        except Exception as e:
            return mk, nm, None, e

    ex = ThreadPoolExecutor(max_workers=5)
    futs = [ex.submit(work, it) for it in mks]
    results = []
    for f in as_completed(futs):
        if time.time() - t0 > budget:
            break
        results.append(f.result())
        log(f"  done {len(results)} at {time.time()-t0:.0f}s")
    ex.shutdown(wait=False, cancel_futures=True)
    for i, (mk, nm, res, err) in enumerate(results):
        try:
            if err is not None:
                raise err
            d, pages = res
            if not d:
                con.execute("insert or replace into symbols(market,symbol,interval,name,status,note) "
                            "values(?,?,?,?,?,?)", ("UP", mk, interval, nm, "empty", "no candles"))
                fail += 1
            else:
                rows = [("UP", mk, interval, ts) + v for ts, v in sorted(d.items())]
                con.executemany("insert or replace into bars(market,symbol,interval,ts,open,high,low,close,volume,value) "
                                "values(?,?,?,?,?,?,?,?,?,?)", rows)
                ks = sorted(d)
                con.execute("insert or replace into symbols(market,symbol,interval,name,n_bars,first_ts,last_ts,source,status,note) "
                            "values(?,?,?,?,?,?,?,?,?,?)",
                            ("UP", mk, interval, nm, len(ks), ks[0], ks[-1],
                             f"upbit_rest_minutes_{UNIT[interval]}", "ok", f"pages={pages}"))
                ok += 1
        except Exception as e:
            fail += 1
            con.execute("insert or replace into symbols(market,symbol,interval,name,status,note) "
                        "values(?,?,?,?,?,?)", ("UP", mk, interval, nm, "error", str(e)[:300]))
            log("ERR", mk, repr(e)[:200])
        if i % 10 == 0:
            con.commit()
            log(f"UP {interval} {i}/{len(mks)} ok={ok} fail={fail} {time.time()-t0:.0f}s")
    con.commit()
    done = con.execute("select count(*),count(distinct symbol) from symbols where market='UP' and interval=? and status='ok'",
                       (interval,)).fetchone()
    set_meta(con, f"UP_{interval}", {"ok": ok, "fail": fail, "symbols_ok_total": done,
                                     "seconds": round(time.time() - t0)})
    log(f"UP {interval} DONE ok={ok} fail={fail} {time.time()-t0:.0f}s",
        con.execute("select count(*) from bars where market='UP' and interval=?", (interval,)).fetchone())
    con.close()


if __name__ == "__main__":
    main()
