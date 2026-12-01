#!/usr/bin/env python3
"""P119 — KR/US 1h(730일) + 15m(60일) 수집 → research/.p119/bars.db

- 유니버스: P118에서 라이브 DB(mode=ro) 거래대금 상위로 뽑은 296(KR)/299(US) 재사용.
- yfinance interval=1h period=730d(최대 지원), interval=15m period=60d(최대 지원).
- 지수 기준봉: ^KS11, ^KQ11, ^GSPC, ^IXIC (market='REF').
- 실패·결측은 symbols.note 에 그대로 남긴다.
"""
import json
import os
import sqlite3
import sys
import time
from datetime import timezone

BASE = os.path.dirname(os.path.abspath(__file__)) + "/"
DB = BASE + "bars.db"
P118_UNIV = "<WORKSPACE>/research/.p118/universe.json"
IDX = ["^KS11", "^KQ11", "^GSPC", "^IXIC", "^SOX"]
KEEP = ["Open", "High", "Low", "Close", "Volume"]


def log(*a, **kw):
    kw.pop("flush", None)
    print(*a, flush=True, **kw)


def init_db():
    con = sqlite3.connect(DB, timeout=180)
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


def flatten(df, sym):
    """(Price,Ticker) 멀티인덱스에서 한 종목의 OHLCV를 꺼낸다."""
    try:
        sub = df.xs(sym, axis=1, level=1) if getattr(df.columns, "nlevels", 1) > 1 else df
    except Exception:
        return None
    sub = sub[[c for c in KEEP if c in sub.columns]].copy()
    sub = sub.dropna(subset=["Close"])
    if len(sub) == 0:
        return None
    idx = sub.index
    if getattr(idx, "tz", None) is not None:
        idx = idx.tz_convert("UTC")
    else:
        idx = idx.tz_localize("UTC")
    idx = idx.tz_localize(None)
    ep = idx.astype("datetime64[s]").astype("int64")
    sub.index = ep
    sub = sub[~sub.index.duplicated(keep="last")]
    return sub


def store(con, market, df, syms, names, interval, fails):
    import numpy as np
    ok = 0
    for s in syms:
        sub = flatten(df, s)
        if sub is None or len(sub) < 50:
            fails.append((s, "no_data" if sub is None else f"short:{len(sub)}"))
            con.execute("insert or replace into symbols(market,symbol,interval,name,status,note) "
                        "values(?,?,?,?,?,?)",
                        (market, s, interval, names.get(s, ""), "empty",
                         "no_data" if sub is None else f"rows={len(sub)}"))
            continue
        rows = []
        for ts, r in sub.iterrows():
            o, h, l, c = float(r["Open"]), float(r["High"]), float(r["Low"]), float(r["Close"])
            v = float(r["Volume"]) if "Volume" in r and np.isfinite(r["Volume"]) else 0.0
            if not (np.isfinite(o) and np.isfinite(c)) or o <= 0 or c <= 0:
                continue
            rows.append((market, s, interval, int(ts), o, h, l, c, v, c * v))
        if len(rows) < 50:
            fails.append((s, f"clean_short:{len(rows)}"))
            con.execute("insert or replace into symbols(market,symbol,interval,name,status,note) "
                        "values(?,?,?,?,?,?)", (market, s, interval, names.get(s, ""), "empty",
                                                f"clean={len(rows)}"))
            continue
        con.executemany("insert or replace into bars(market,symbol,interval,ts,open,high,low,close,volume,value) "
                        "values(?,?,?,?,?,?,?,?,?,?)", rows)
        con.execute("insert or replace into symbols(market,symbol,interval,name,n_bars,first_ts,last_ts,source,status,note) "
                    "values(?,?,?,?,?,?,?,?,?,?)",
                    (market, s, interval, names.get(s, ""), len(rows), rows[0][3], rows[-1][3],
                     f"yfinance_{interval}_autoadjust", "ok", ""))
        ok += 1
    return ok


def run(con, market, tickers, interval, period, batch=30):
    import yfinance as yf
    t0 = time.time()
    ok = 0
    fails = []
    for j in range(0, len(tickers), batch):
        chunk = tickers[j:j + batch]
        syms = [t for t, _ in chunk] if isinstance(chunk[0], (list, tuple)) else chunk
        names = {t: n for t, n in chunk} if isinstance(chunk[0], (list, tuple)) else {}
        df = None
        for attempt in range(3):
            try:
                df = yf.download(tickers=syms, period=period, interval=interval, auto_adjust=True,
                                 progress=False, group_by="column", threads=8, actions=False)
                if df is not None and len(df) > 0:
                    break
            except Exception as e:
                log(market, interval, "batch err", repr(e)[:150])
            time.sleep(2.0 * (attempt + 1))
        n = 0
        if df is not None and len(df):
            n = store(con, market, df, syms, names, interval, fails)
        else:
            for s in syms:
                fails.append((s, "batch_failed"))
        ok += n
        con.commit()
        log(f"{market} {interval} {min(j+batch,len(tickers))}/{len(tickers)} ok={ok} fails={len(fails)} "
            f"{time.time()-t0:.0f}s", flush=True)
    set_meta(con, f"{market}_{interval}", {"ok": ok, "fails": fails, "n_req": len(tickers),
                                          "seconds": round(time.time() - t0)})
    log(market, interval, "DONE", ok, "fails", len(fails), f"{time.time()-t0:.0f}s")


def main():
    what = sys.argv[1] if len(sys.argv) > 1 else "all"
    con = init_db()
    univ = json.load(open(P118_UNIV))
    kr = [(s, n) for s, n in univ["KR"]]
    us = [(s, n) for s, n in univ["US"]]
    if what in ("all", "kr"):
        run(con, "KR", kr, "1h", "730d")
        run(con, "KR", kr, "15m", "60d")
    if what in ("all", "us"):
        run(con, "US", us, "1h", "730d")
        run(con, "US", us, "15m", "60d")
    if what in ("all", "idx"):
        for interval, period in [("1h", "730d"), ("15m", "60d")]:
            run(con, "REF", [(t, t) for t in IDX], interval, period, batch=5)
    con.close()
    log("ALL DONE")


if __name__ == "__main__":
    main()
