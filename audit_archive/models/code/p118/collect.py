#!/usr/bin/env python3
"""P118 1단계 — 3시장 1~3년치 일봉 수집 → research/.p118/daily_bars.db

- UP  : 업비트 공개 REST candles/days (전 원화마켓, 최대 730일)
- KR  : 유동성 상위 (기존 감시풀 거래대금 상위) 최대 300종목, yfinance 3년
- US  : 유동성 상위 최대 300종목, yfinance 3년
기존 라이브 DB는 mode=ro 로만 읽는다.
"""
import json
import os
import sqlite3
import sys
import time
import traceback
from datetime import datetime, timedelta, timezone

import threading

import numpy as np
import requests

BASE = "<WORKSPACE>/research/.p118/"
DB = BASE + "daily_bars.db"
KR_DB = "<WORKSPACE>/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db"
US_DB = "<WORKSPACE>/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db"
KST = timezone(timedelta(hours=9))

UNIV_N_KR = 300
UNIV_N_US = 300
UP_DAYS = 730
YF_YEARS = 3


def log(*a):
    print(*a, flush=True)


def init_db():
    con = sqlite3.connect(DB)
    con.executescript("""
    PRAGMA journal_mode=WAL;
    CREATE TABLE IF NOT EXISTS bars(
      market TEXT NOT NULL, symbol TEXT NOT NULL, date TEXT NOT NULL,
      open REAL, high REAL, low REAL, close REAL, volume REAL, value REAL,
      PRIMARY KEY(market, symbol, date));
    CREATE TABLE IF NOT EXISTS symbols(
      market TEXT NOT NULL, symbol TEXT NOT NULL, name TEXT,
      n_bars INTEGER, first_date TEXT, last_date TEXT, source TEXT,
      status TEXT, note TEXT, PRIMARY KEY(market, symbol));
    CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT);
    """)
    con.commit()
    return con


def set_meta(con, k, v):
    con.execute("insert or replace into meta(key,value) values(?,?)", (k, json.dumps(v, ensure_ascii=False)))
    con.commit()


# ---------------------------------------------------------------- universe
def kr_universe():
    con = sqlite3.connect(f"file:{KR_DB}?mode=ro", uri=True)
    con.execute("pragma busy_timeout=8000")
    lo = con.execute("select max(ts_utc)-86400*30 from candles_1m").fetchone()[0]
    rows = con.execute("select symbol, sum(close*volume) tv, max(ts_utc) from candles_1m "
                       "where ts_utc>=? group by symbol order by tv desc", (lo,)).fetchall()
    last = {}
    for s, c in con.execute("select symbol, close from candles_1m where ts_utc>=(select max(ts_utc)-3600*6 from candles_1m)"):
        last[s] = c
    names = dict(con.execute("select symbol,name from fetch_log").fetchall())
    con.close()
    etf_pref = ("KODEX", "TIGER", "ARIRANG", "KBSTAR", "HANARO", "SOL", "RISE", "ACE", "PLUS",
                "KOSEF", "TIMEFOLIO", "마이다스", "파워", "히어로즈", "BNK", "삼성KODEX")
    picked, excl = [], {"price": 0, "preferred": 0, "etf": 0}
    for s, tv, _ in rows:
        nm = names.get(s, "") or ""
        px = last.get(s)
        if px is None or px < 1000.0:
            excl["price"] += 1
            continue
        if nm and (nm.endswith("우") or nm.endswith("우B") or nm.endswith("우C")):
            excl["preferred"] += 1
            continue
        if nm.startswith(etf_pref):
            excl["etf"] += 1
            continue
        picked.append((s, nm))
        if len(picked) >= UNIV_N_KR:
            break
    return picked, {"pool": len(rows), "excluded": excl, "window_start_epoch": lo}


def us_universe():
    con = sqlite3.connect(f"file:{US_DB}?mode=ro", uri=True)
    con.execute("pragma busy_timeout=8000")
    lo = con.execute("select max(ts_utc)-86400*30 from candles_1m").fetchone()[0]
    rows = con.execute("select symbol, sum(close*volume) tv from candles_1m "
                       "where ts_utc>=? group by symbol order by tv desc", (lo,)).fetchall()
    last = {}
    for s, c in con.execute("select symbol, close from candles_1m where ts_utc>=(select max(ts_utc)-3600*24 from candles_1m)"):
        last[s] = c
    con.close()
    picked, excl = [], {"price": 0}
    for s, tv in rows:
        px = last.get(s)
        if px is None or px < 1.0:
            excl["price"] += 1
            continue
        picked.append((s, ""))
        if len(picked) >= UNIV_N_US:
            break
    return picked, {"pool": len(rows), "excluded": excl, "window_start_epoch": lo}


# ---------------------------------------------------------------- upbit
def up_markets():
    r = requests.get("https://api.upbit.com/v1/market/all", params={"isDetails": "false"}, timeout=20)
    r.raise_for_status()
    return [(m["market"], m.get("korean_name", "")) for m in r.json() if m["market"].startswith("KRW-")]


def up_fetch(market, days=UP_DAYS):
    out = {}
    to = None
    for _ in range(int(days / 200) + 3):
        params = {"market": market, "count": 200}
        if to:
            params["to"] = to
        for attempt in range(5):
            try:
                r = requests.get("https://api.upbit.com/v1/candles/days", params=params, timeout=20)
                if r.status_code == 429:
                    time.sleep(1.2)
                    continue
                r.raise_for_status()
                js = r.json()
                break
            except Exception:
                if attempt == 4:
                    raise
                time.sleep(0.8 * (attempt + 1))
        if not js:
            break
        for c in js:
            d = c["candle_date_time_kst"][:10]
            out[d] = (float(c["opening_price"]), float(c["high_price"]), float(c["low_price"]),
                      float(c["trade_price"]), float(c["candle_acc_trade_volume"]),
                      float(c["candle_acc_trade_price"]))
        oldest = min(c["candle_date_time_utc"] for c in js)
        to = oldest
        if len(js) < 200:
            break
        time.sleep(0.12)
    return out


class Limiter:
    def __init__(self, rate=8.0):
        self.rate = rate; self.lock = threading.Lock(); self.next = time.time()
    def wait(self):
        with self.lock:
            now = time.time()
            self.next = max(self.next, now)
            self.next += 1.0 / self.rate
            d = self.next - now
        if d > 0:
            time.sleep(d)


LIM = Limiter(8.0)
_orig_get = requests.get


def collect_up(con, lo_i=0, hi_i=None):
    mks = up_markets()
    hi_i = len(mks) if hi_i is None else min(hi_i, len(mks))
    mks = mks[lo_i:hi_i]
    log("UP markets", len(mks), "range", lo_i, hi_i)
    set_meta(con, "UP_markets", len(mks))
    t0 = time.time()
    ok = fail = 0
    from concurrent.futures import ThreadPoolExecutor
    def work(item):
        mk, nm = item
        LIM.wait()
        try:
            return mk, nm, up_fetch(mk), None
        except Exception as e:
            return mk, nm, None, e
    with ThreadPoolExecutor(max_workers=4) as ex:
        for i, (mk, nm, d, err) in enumerate(ex.map(work, mks)):
            try:
                if err is not None or not d:
                    con.execute("insert or replace into symbols(market,symbol,name,status,note) values(?,?,?,?,?)",
                                ("UP", mk, nm, "error" if err else "empty", str(err)[:300] if err else "no candles"))
                    fail += 1
                    continue
                rows = [("UP", mk, day) + v for day, v in sorted(d.items())]
                con.executemany("insert or replace into bars(market,symbol,date,open,high,low,close,volume,value) "
                                "values(?,?,?,?,?,?,?,?,?)", rows)
                ks = sorted(d)
                con.execute("insert or replace into symbols(market,symbol,name,n_bars,first_date,last_date,source,status) "
                            "values(?,?,?,?,?,?,?,?)", ("UP", mk, nm, len(ks), ks[0], ks[-1], "upbit_rest_candles_days", "ok"))
                ok += 1
            except Exception as e:
                fail += 1
                log("UP DBERR", mk, e)
            if i % 20 == 0:
                con.commit()
                log(f"UP {i}/{len(mks)} ok={ok} fail={fail} {time.time()-t0:.0f}s")
    con.commit()
    log("UP done", ok, fail, f"{time.time()-t0:.0f}s")
    set_meta(con, f"UP_collect_{lo_i}_{hi_i}", {"ok": ok, "fail": fail, "seconds": round(time.time() - t0)})


def _unused_collect_up(con):
    mks = up_markets()
    t0 = time.time()
    ok = fail = 0
    for i, (mk, nm) in enumerate(mks):
        try:
            d = up_fetch(mk)
            if not d:
                con.execute("insert or replace into symbols(market,symbol,name,status,note) values(?,?,?,?,?)",
                            ("UP", mk, nm, "empty", "no candles"))
                fail += 1
                continue
            rows = [(("UP"), mk, day) + v for day, v in sorted(d.items())]
            con.executemany("insert or replace into bars(market,symbol,date,open,high,low,close,volume,value) "
                            "values(?,?,?,?,?,?,?,?,?)", rows)
            ks = sorted(d)
            con.execute("insert or replace into symbols(market,symbol,name,n_bars,first_date,last_date,source,status) "
                        "values(?,?,?,?,?,?,?,?)", ("UP", mk, nm, len(ks), ks[0], ks[-1], "upbit_rest_candles_days", "ok"))
            ok += 1
        except Exception as e:
            con.execute("insert or replace into symbols(market,symbol,name,status,note) values(?,?,?,?,?)",
                        ("UP", mk, nm, "error", str(e)[:300]))
            fail += 1
            log("UP ERR", mk, e)
        if i % 20 == 0:
            con.commit()
            log(f"UP {i}/{len(mks)} ok={ok} fail={fail} {time.time()-t0:.0f}s")
    con.commit()
    log("UP done", ok, fail, f"{time.time()-t0:.0f}s")
    set_meta(con, "UP_collect", {"ok": ok, "fail": fail, "seconds": round(time.time() - t0)})


# ---------------------------------------------------------------- yahoo
def collect_yf(con, market, tickers):
    import yfinance as yf
    ok = fail = 0
    missing = []
    t0 = time.time()
    B = 40
    for j in range(0, len(tickers), B):
        batch = tickers[j:j + B]
        syms = [t for t, _ in batch]
        names = {t: n for t, n in batch}
        try:
            df = yf.download(tickers=syms, period=f"{YF_YEARS}y", interval="1d", auto_adjust=True,
                             threads=8, progress=False, group_by="column", actions=False)
        except Exception as e:
            log(market, "batch err", e)
            df = None
        for s in syms:
            try:
                if df is None:
                    raise RuntimeError("download_failed")
                sub = df.xs(s, axis=1, level=1) if getattr(df.columns, "nlevels", 1) > 1 else df
                sub = sub.dropna(how="all")
                sub = sub[sub["Close"].notna()]
                if sub is None or len(sub) < 20:
                    missing.append((s, "no_data" if sub is None else f"short:{0 if sub is None else len(sub)}"))
                    con.execute("insert or replace into symbols(market,symbol,name,status,note) values(?,?,?,?,?)",
                                (market, s, names[s], "empty", f"yfinance rows={0 if sub is None else len(sub)}"))
                    fail += 1
                    continue
                rows = []
                for idx, r in sub.iterrows():
                    d = idx.strftime("%Y-%m-%d")
                    o, h, l, c, v = (float(r["Open"]), float(r["High"]), float(r["Low"]),
                                     float(r["Close"]), float(r.get("Volume", 0) or 0))
                    if not (np.isfinite(o) and np.isfinite(c)) or c <= 0 or o <= 0:
                        continue
                    rows.append((market, s, d, o, h, l, c, v, c * v))
                if len(rows) < 20:
                    missing.append((s, f"clean_short:{len(rows)}"))
                    con.execute("insert or replace into symbols(market,symbol,name,status,note) values(?,?,?,?,?)",
                                (market, s, names[s], "empty", f"clean rows={len(rows)}"))
                    fail += 1
                    continue
                con.executemany("insert or replace into bars(market,symbol,date,open,high,low,close,volume,value) "
                                "values(?,?,?,?,?,?,?,?,?)", rows)
                con.execute("insert or replace into symbols(market,symbol,name,n_bars,first_date,last_date,source,status) "
                            "values(?,?,?,?,?,?,?,?)",
                            (market, s, names[s], len(rows), rows[0][2], rows[-1][2], "yfinance_1d_autoadjust", "ok"))
                ok += 1
            except Exception as e:
                missing.append((s, str(e)[:120]))
                con.execute("insert or replace into symbols(market,symbol,name,status,note) values(?,?,?,?,?)",
                            (market, s, names[s], "error", str(e)[:300]))
                fail += 1
        con.commit()
        log(f"{market} {min(j+B,len(tickers))}/{len(tickers)} ok={ok} fail={fail} {time.time()-t0:.0f}s")
    set_meta(con, f"{market}_collect", {"ok": ok, "fail": fail, "missing": missing,
                                        "seconds": round(time.time() - t0)})
    log(market, "done", ok, fail)


def main():
    os.makedirs(BASE, exist_ok=True)
    con = init_db()
    what = sys.argv[1] if len(sys.argv) > 1 else "all"
    a = int(sys.argv[2]) if len(sys.argv) > 2 else 0
    b = int(sys.argv[3]) if len(sys.argv) > 3 else None
    if what in ("all", "up"):
        collect_up(con, a, b)
    if what in ("all", "univ"):
        kr, krmeta = kr_universe()
        us, usmeta = us_universe()
        json.dump({"KR": kr, "US": us}, open(BASE + "universe.json", "w"), ensure_ascii=False, indent=1)
        set_meta(con, "universe_KR", krmeta)
        set_meta(con, "universe_US", usmeta)
        log("universe KR", len(kr), krmeta, "US", len(us), usmeta)
    if what in ("all", "kr"):
        kr = json.load(open(BASE + "universe.json"))["KR"]
        collect_yf(con, "KR", [(s, n) for s, n in kr[a:b]])
    if what in ("all", "us"):
        us = json.load(open(BASE + "universe.json"))["US"]
        collect_yf(con, "US", [(s, n) for s, n in us[a:b]])
    # 인덱스 (상대강도 기준선)
    if what in ("all", "idx"):
        import yfinance as yf
        for mk, tk in [("REF", "^KS11"), ("REF", "^KQ11"), ("REF", "^GSPC"), ("REF", "^IXIC")]:
            try:
                df = yf.download(tk, period=f"{YF_YEARS}y", interval="1d", auto_adjust=True, progress=False)
                df = df.dropna(how="all")
                rows = []
                for idx, r in df.iterrows():
                    c = float(r["Close"].iloc[0] if hasattr(r["Close"], "iloc") else r["Close"])
                    o = float(r["Open"].iloc[0] if hasattr(r["Open"], "iloc") else r["Open"])
                    v = float(r["Volume"].iloc[0] if hasattr(r["Volume"], "iloc") else r["Volume"] or 0)
                    if c > 0:
                        rows.append(("REF", tk, idx.strftime("%Y-%m-%d"), o, c, c, c, v, c * v))
                con.executemany("insert or replace into bars(market,symbol,date,open,high,low,close,volume,value) "
                                "values(?,?,?,?,?,?,?,?,?)", rows)
                con.execute("insert or replace into symbols(market,symbol,name,n_bars,first_date,last_date,source,status) "
                            "values(?,?,?,?,?,?,?,?)", ("REF", tk, tk, len(rows), rows[0][2], rows[-1][2], "yfinance_index", "ok"))
                log("REF", tk, len(rows))
            except Exception as e:
                log("REF ERR", tk, e)
        con.commit()
    con.close()
    log("ALL DONE")


if __name__ == "__main__":
    main()
