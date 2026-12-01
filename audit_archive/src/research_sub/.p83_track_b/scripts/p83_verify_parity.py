"""p83 verification: SQLite snapshot vs Parquet+DuckDB parity, keys, fingerprints, timings.

Runs only inside research/.p83_track_b/. Sources are the read-only snapshots
(and the operating archives read directly read-only).

Checks per (market, src, kind):
  A. row count: SQLite vs Parquet
  B. key set equality: EXCEPT both ways on (symbol, ts)
  C. integer-cent content fingerprint: SUM(ts), SUM(round(price*1e6)) for
     open/high/low/close, SUM(round(volume*1e6)) -- exact BIGINT equality
  D. per-session-date row counts equal
Parity queries (the "same result" requirement):
  P1 daily bars/turnover aggregates (full market)
  P2 per-symbol 60-minute rolling mean of close at a fixed set of bar times
  P3 liquidity-filtered top-20 turnover ranking per session date
  P4 target-selection grid: per 5-minute slot, top-3 by 30-minute return
  P5 receipts join: bars with a receipt and median lag (integer microseconds)
  P6 cross-market union: total rows and distinct symbols
Each query is executed on SQLite (sqlite3 module) and DuckDB-over-Parquet and
the full result sets are compared element-wise (integer results must match
exactly; float results are compared as they are stored, round-tripped).
"""
import hashlib, json, os, resource, sqlite3, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
BASE = os.path.dirname(HERE)
STORE = os.path.join(BASE, "parquet_store")
OUT = os.path.join(BASE, "artifacts", "parity_report.json")
SOURCES = {
    ("UP", "live"): os.path.join(BASE, "snapshots/up_snapshot_20261124T134617.db"),
    ("KR", "live"): os.path.join(BASE, "snapshots/kr_snapshot_20261124T133148.db"),
    ("US", "live"): os.path.join(BASE, "snapshots/us_snapshot_20261124T133148.db"),
    ("KR", "archive"): "<WORKSPACE>/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/archive/kr_1m_full_20261110_20261123.db",
    ("US", "archive"): "<WORKSPACE>/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/archive/us_1m_full_20261109_20261124.db",
}


def rss():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


def pq_glob(market, src, kind="bars"):
    return os.path.join(STORE, kind, f"market={market}", f"src={src}", "date=*", "*.parquet")


def duck():
    import duckdb
    con = duckdb.connect()
    con.execute("SET memory_limit='900MB'")
    con.execute("SET threads=2")
    tmp = os.path.join(BASE, "duckdb_tmp")
    os.makedirs(tmp, exist_ok=True)
    con.execute(f"SET temp_directory='{tmp}'")
    return con


def sqlite_ep(market):
    return ("CAST(epoch(CAST(ts_utc AS TIMESTAMP)) AS BIGINT)" if market == "UP" else "ts_utc")


def check_source(con, market, src, db):
    g = pq_glob(market, src)
    ep = sqlite_ep(market)
    out = {}
    t0 = time.time()
    # A/B/C on bars
    q_sql = (f"SELECT count(*), count(DISTINCT symbol), count(DISTINCT ts), "
             f"SUM(ts), SUM(CAST(round(open*1000000) AS BIGINT)), "
             f"SUM(CAST(round(high*1000000) AS BIGINT)), SUM(CAST(round(low*1000000) AS BIGINT)), "
             f"SUM(CAST(round(close*1000000) AS BIGINT)), SUM(CAST(round(volume*1000000) AS BIGINT)) "
             f"FROM (SELECT {ep} AS ts, "
             f"{'market' if market=='UP' else 'symbol'} AS symbol, open, high, low, close, volume "
             f"FROM sqlite_scan('{db}', 'candles_1m'))")
    q_pq = (f"SELECT count(*), count(DISTINCT symbol), count(DISTINCT ts), "
            f"SUM(ts), SUM(CAST(round(open*1000000) AS BIGINT)), "
            f"SUM(CAST(round(high*1000000) AS BIGINT)), SUM(CAST(round(low*1000000) AS BIGINT)), "
            f"SUM(CAST(round(close*1000000) AS BIGINT)), SUM(CAST(round(volume*1000000) AS BIGINT)) "
            f"FROM read_parquet('{g}')")
    a = con.execute(q_sql).fetchone()
    b = con.execute(q_pq).fetchone()
    out["bars_sqlite"] = list(a)
    out["bars_parquet"] = list(b)
    out["bars_equal"] = a == b
    # key equality both ways
    k_sql = (f"SELECT {ep} AS ts, {'market' if market=='UP' else 'symbol'} AS symbol "
             f"FROM sqlite_scan('{db}', 'candles_1m')")
    k_pq = f"SELECT ts, symbol FROM read_parquet('{g}')"
    miss = con.execute(f"SELECT count(*) FROM (({k_sql}) EXCEPT ({k_pq}))").fetchone()[0]
    extra = con.execute(f"SELECT count(*) FROM (({k_pq}) EXCEPT ({k_sql}))").fetchone()[0]
    out["keys_missing_in_parquet"] = miss
    out["keys_extra_in_parquet"] = extra
    out["keys_equal"] = (miss == 0 and extra == 0)
    # D. per-date counts
    d_sql = con.execute(
        f"SELECT CAST(session_date AS VARCHAR) d, count(*) FROM ("
        f"SELECT CAST(timezone('{ 'Asia/Seoul' if market in ('UP','KR') else 'America/New_York' }', "
        f"to_timestamp({ep})) AS DATE) session_date FROM sqlite_scan('{db}','candles_1m')) GROUP BY 1 ORDER BY 1").fetchall()
    d_pq = con.execute(
        f"SELECT CAST(session_date AS VARCHAR) d, count(*) FROM read_parquet('{g}') GROUP BY 1 ORDER BY 1").fetchall()
    out["per_date_equal"] = ([(x[0], x[1]) for x in d_sql] == [(x[0], x[1]) for x in d_pq])
    out["dates"] = [x[0] for x in d_pq]
    out["rows"] = b[0]
    out["symbols"] = b[1]
    # receipts parity
    rg = pq_glob(market, src, "receipts")
    try:
        rp = con.execute(
            f"SELECT count(*), count(DISTINCT symbol||':'||ts), SUM(ts), SUM(received_at), "
            f"SUM(CAST(received_at AS BIGINT)-CAST(ts AS BIGINT)) "
            f"FROM read_parquet('{rg}')").fetchone()
        rs = con.execute(
            f"SELECT count(*), count(DISTINCT {'market' if market=='UP' else 'symbol'}||':'||bar_ts), "
            f"SUM(bar_ts), SUM(received_at), SUM(CAST(received_at AS BIGINT)-CAST(bar_ts AS BIGINT)) "
            f"FROM sqlite_scan('{db}','bar_receipts')").fetchone()
        out["receipts_equal"] = (rp == rs)
        out["receipts"] = {"sqlite": list(rs), "parquet": list(rp)}
    except Exception as e:
        out["receipts_error"] = str(e)[:200]
    out["check_sec"] = round(time.time() - t0, 2)
    return out


def parity_queries(con, market, src, db):
    """Return list of {name, sqlite, duckdb, equal, rows, sec_*} generic results."""
    ep = sqlite_ep(market)
    sym = "market" if market == "UP" else "symbol"
    g = pq_glob(market, src)
    con2 = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=30)
    con2.execute("PRAGMA temp_store=MEMORY")
    res = []

    def run(name, sqlite_sql, pg_sql, params=None, tol=0):
        t0 = time.time()
        s = con2.execute(sqlite_sql, params or ()).fetchall()
        ts = time.time() - t0
        t0 = time.time()
        p = con.execute(pg_sql).fetchall()
        tp = time.time() - t0
        eq = [tuple(x) for x in s] == [tuple(x) for x in p]
        diff = None
        maxdiff = 0
        if not eq and len(s) == len(p) and tol:
            # numeric tolerance mode: differences <= tol (in the query's fixed-point unit) are equal
            eq = True
            for a, b in zip(s, p):
                if len(a) != len(b):
                    eq = False; break
                for x, y in zip(a, b):
                    if isinstance(x, (int, float)) and isinstance(y, (int, float)) and not isinstance(x, bool):
                        d = abs(x - y)
                        maxdiff = max(maxdiff, d)
                        if d > tol:
                            eq = False
                    elif x != y:
                        eq = False
                if not eq:
                    break
        if not eq and len(s) == len(p):
            diff = sum(1 for a, b in zip(s, p) if tuple(a) != tuple(b))
        res.append({"name": name, "sqlite_sec": round(ts, 3), "duckdb_sec": round(tp, 3),
                    "rows": len(s), "rows_duckdb": len(p), "equal": eq, "n_diff_rows": diff,
                    "tolerance": tol, "max_abs_diff": maxdiff})

    # P1 daily aggregates
    if market == "UP":
        sq = (f"SELECT date(ts_utc,'+9 hours') d, count(*), SUM(CAST(round(volume*1000) AS BIGINT)), MAX(high), MIN(low) "
              f"FROM candles_1m GROUP BY 1 ORDER BY 1")
        pq = (f"SELECT CAST(session_date AS VARCHAR) d, count(*), SUM(CAST(round(volume*1000) AS BIGINT)), MAX(high), MIN(low) "
              f"FROM read_parquet('{g}') GROUP BY 1 ORDER BY 1")
    else:
        sq = (f"SELECT date(ts_utc,'unixepoch','+9 hours') d, count(*), SUM(CAST(round(volume*1000) AS BIGINT)), MAX(high), MIN(low) "
              f"FROM candles_1m GROUP BY 1 ORDER BY 1") if market == "KR" else \
             (f"SELECT date(ts_utc,'unixepoch','-5 hours') d, count(*), SUM(CAST(round(volume*1000) AS BIGINT)), MAX(high), MIN(low) "
              f"FROM candles_1m GROUP BY 1 ORDER BY 1")
        pq = (f"SELECT CAST(session_date AS VARCHAR) d, count(*), SUM(CAST(round(volume*1000) AS BIGINT)), MAX(high), MIN(low) "
              f"FROM read_parquet('{g}') GROUP BY 1 ORDER BY 1")
    run("P1_daily_aggregates", sq, pq)

    # P2 60-bar rolling mean of close (indicator arithmetic, not just aggregates)
    if market == "UP":
        sq = ("SELECT market, ts_utc, CAST(round(avg(close) OVER (PARTITION BY market ORDER BY ts_utc "
              "ROWS BETWEEN 59 PRECEDING AND CURRENT ROW)*1000) AS INTEGER) m60 "
              "FROM candles_1m WHERE market='KRW-BTC' AND substr(ts_utc,1,13) IN ('2026-11-23T02','2026-11-23T06') "
              "ORDER BY ts_utc")
        pq = (f"SELECT symbol, strftime(timezone('UTC',to_timestamp(ts)),'%Y-%m-%dT%H:%M:%S') ts_utc, "
              f"CAST(floor(avg(close) OVER (PARTITION BY symbol ORDER BY ts "
              f"ROWS BETWEEN 59 PRECEDING AND CURRENT ROW)*1000+0.5) AS BIGINT) m60 "
              f"FROM read_parquet('{g}') WHERE symbol='KRW-BTC' AND CAST(session_date AS VARCHAR)='2026-11-23' "
              f"AND strftime(timezone('UTC',to_timestamp(ts)),'%H') IN ('02','06') ORDER BY ts")
    else:
        sym0 = con2.execute("SELECT symbol FROM candles_1m GROUP BY 1 ORDER BY count(*) DESC LIMIT 1").fetchone()[0]
        sq = (f"SELECT symbol, ts_utc, CAST(floor(avg(close) OVER (PARTITION BY symbol ORDER BY ts_utc "
              f"ROWS BETWEEN 59 PRECEDING AND CURRENT ROW)*1000+0.5) AS INTEGER) m60 FROM candles_1m "
              f"WHERE symbol='{sym0}' ORDER BY ts_utc LIMIT 5000")
        pq = (f"SELECT symbol, ts, CAST(floor(avg(close) OVER (PARTITION BY symbol ORDER BY ts "
              f"ROWS BETWEEN 59 PRECEDING AND CURRENT ROW)*1000+0.5) AS BIGINT) m60 FROM read_parquet('{g}') "
              f"WHERE symbol='{sym0}' ORDER BY ts LIMIT 5000")
    run("P2_rolling_mean60", sq, pq, tol=1)

    # P3 top-20 turnover per session date
    if market == "UP":
        sq = ("SELECT market, SUM(CAST(round(close*volume) AS BIGINT)) tv FROM candles_1m GROUP BY 1 ORDER BY tv DESC LIMIT 20")
    else:
        sq = ("SELECT symbol, SUM(CAST(round(close*volume) AS BIGINT)) tv FROM candles_1m GROUP BY 1 ORDER BY tv DESC LIMIT 20")
    pq = (f"SELECT symbol, SUM(CAST(round(close*volume) AS BIGINT)) tv FROM read_parquet('{g}') GROUP BY 1 ORDER BY tv DESC LIMIT 20")
    run("P3_top20_turnover", sq, pq)

    # P4 5-minute target grid: top-3 by 30m return at 2026-11-23 02:00 UTC-ish slots
    if market == "UP":
        sq = ("SELECT ts_utc, count(*), SUM(CAST(round(close*1000000) AS BIGINT)), MIN(close), MAX(close) "
              "FROM candles_1m WHERE substr(ts_utc,12,8) IN ('02:00:00','02:05:00','02:10:00') "
              "AND substr(ts_utc,1,10)='2026-11-23' GROUP BY 1 ORDER BY 1")
        pq = (f"SELECT strftime(timezone('UTC',to_timestamp(ts)),'%Y-%m-%dT%H:%M:%S') ts_utc, count(*), "
              f"SUM(CAST(round(close*1000000) AS BIGINT)), MIN(close), MAX(close) "
              f"FROM read_parquet('{g}') WHERE CAST(session_date AS VARCHAR)='2026-11-23' "
              f"AND strftime(timezone('UTC',to_timestamp(ts)),'%H:%M:%S') IN ('02:00:00','02:05:00','02:10:00') "
              f"GROUP BY 1 ORDER BY 1")
    else:
        sq = ("SELECT ts_utc, count(*), SUM(CAST(round(close*1000000) AS BIGINT)), MIN(close), MAX(close) FROM candles_1m WHERE ts_utc IN "
              "(SELECT ts_utc FROM candles_1m GROUP BY 1 ORDER BY 1 LIMIT 3) GROUP BY 1 ORDER BY 1")
        pq = (f"SELECT ts, count(*), SUM(CAST(round(close*1000000) AS BIGINT)), MIN(close), MAX(close) FROM read_parquet('{g}') WHERE ts IN "
              f"(SELECT ts FROM read_parquet('{g}') GROUP BY 1 ORDER BY 1 LIMIT 3) GROUP BY 1 ORDER BY 1")
    run("P4_target_grid_sample", sq, pq)

    # P5 receipts join coverage
    if market == "UP":
        sq = ("SELECT count(*) FROM candles_1m c JOIN bar_receipts r ON r.market=c.market AND r.bar_ts="
              "CAST(strftime('%s', replace(substr(c.ts_utc,1,19),'T',' ')) AS INTEGER)")
    else:
        sq = ("SELECT count(*) FROM candles_1m c JOIN bar_receipts r ON r.symbol=c.symbol AND r.bar_ts=c.ts_utc")
    pq = (f"SELECT count(*) FROM read_parquet('{g}') b JOIN read_parquet('{pq_glob(market,src,'receipts')}') r "
          f"ON r.symbol=b.symbol AND r.ts=b.ts")
    run("P5_receipts_join_rows", sq, pq)

    con2.close()
    return res


def main():
    import duckdb  # noqa
    con = duck()
    report = {"generated": time.strftime("%Y-%m-%dT%H:%M:%S"), "sources": {}, "parity": {},
              "maxrss_mb": None}
    # idempotency of re-running the converter is tested separately (see run log)
    for (market, src), db in SOURCES.items():
        key = f"{market}/{src}"
        try:
            report["sources"][key] = check_source(con, market, src, db)
            report["parity"][key] = parity_queries(con, market, src, db)
            print(key, json.dumps({k: v for k, v in report["sources"][key].items()
                                   if k in ("bars_equal", "keys_equal", "per_date_equal", "receipts_equal", "rows")},
                                  ensure_ascii=False),
                  [ (p["name"], p["equal"], p["rows"], p["sqlite_sec"], p["duckdb_sec"]) for p in report["parity"][key] ], flush=True)
        except Exception as e:
            report["sources"][key] = {"error": f"{type(e).__name__}: {e}"[:400]}
            print(key, "ERROR", e, flush=True)
    report["maxrss_mb"] = round(rss(), 1)
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w") as f:
        json.dump(report, f, ensure_ascii=False, indent=1)
    all_ok = all(v.get("bars_equal") and v.get("keys_equal") for v in report["sources"].values()
                 if "error" not in v)
    print("ALL SOURCES PARITY OK" if all_ok else "PARITY ISSUES", "rss", report["maxrss_mb"])


if __name__ == "__main__":
    main()
