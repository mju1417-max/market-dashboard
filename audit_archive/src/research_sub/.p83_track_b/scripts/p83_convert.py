"""p83 Parquet converter: operating SQLite snapshot -> partitioned PyArrow/Zstd Parquet.

Isolated under research/.p83_track_b/. Never writes to the operating DBs.

Layout (per source so provenance survives):
  parquet_store/bars/market=UP/src=live/date=2026-11-24/part.parquet
  parquet_store/receipts/market=UP/src=live/date=2026-11-24/part.parquet

Incremental model
  * `stage` copies the whole source table once into a zstd parquet staging file
    (single streaming pass, no table materialisation).
  * partitions are written date by date; the checkpoint (JSON) records which
    dates are complete with row count + sha256, so a killed run resumes at the
    next date and an already-complete date is never rewritten.
  * `inc` runs after a newer snapshot: only rows with ts > last_ts are written
    into an `inc-<run>.parquet` file inside the same date partition.

Usage:
  python3 p83_convert.py --market UP --src live --db <db> [--max-dates N] \
      [--max-seconds N] [--keep-stage]
"""
import argparse, glob, hashlib, json, os, resource, shutil, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
BASE = os.path.dirname(HERE)
STORE = os.path.join(BASE, "parquet_store")
CKPT_DIR = os.path.join(BASE, "parquet_store")
LOG = os.path.join(BASE, "logs", "convert.jsonl")

MARKET_CFG = {
    # session date used for the partition key
    "UP": {"ts": "text", "sym": "market", "date_expr": "CAST(timezone('Asia/Seoul', to_timestamp(ep)) AS DATE)",
           "tz": "Asia/Seoul", "trade_price": True},
    "KR": {"ts": "int", "sym": "symbol", "date_expr": "CAST(timezone('Asia/Seoul', to_timestamp(ts_utc)) AS DATE)",
           "tz": "Asia/Seoul", "trade_price": False},
    "US": {"ts": "int", "sym": "symbol", "date_expr": "CAST(timezone('America/New_York', to_timestamp(ts_utc)) AS DATE)",
           "tz": "America/New_York", "trade_price": False},
}


def rss_mb():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(4 << 20), b""):
            h.update(b)
    return h.hexdigest()


def atomic_json(path, obj):
    tmp = path + ".tmp.%d" % os.getpid()
    with open(tmp, "w") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def ckpt_path(market):
    return os.path.join(CKPT_DIR, f"checkpoint_{market}.json")


def load_ckpt(market):
    p = ckpt_path(market)
    if os.path.exists(p):
        with open(p) as f:
            return json.load(f)
    return {"schema": 1, "sources": {}}


def append_log(rec):
    os.makedirs(os.path.dirname(LOG), exist_ok=True)
    with open(LOG, "a") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")
        f.flush()
        os.fsync(f.fileno())


def connect():
    import duckdb
    con = duckdb.connect()
    con.execute("SET memory_limit='1000MB'")
    con.execute("SET threads=2")
    con.execute("SET preserve_insertion_order=true")
    tmp = os.path.join(BASE, "duckdb_tmp")
    os.makedirs(tmp, exist_ok=True)
    con.execute(f"SET temp_directory='{tmp}'")
    return con


def sel_sql(market, table, db, extra_where=""):
    cfg = MARKET_CFG[market]
    if market == "UP":
        ep = "CAST(epoch(CAST(ts_utc AS TIMESTAMP)) AS BIGINT)"
        cols = f"{ep} AS ts, market AS symbol, open, high, low, close, volume, trade_price"
        dexp = f"CAST(timezone('Asia/Seoul', to_timestamp({ep})) AS DATE)"
    else:
        cols = f"ts_utc AS ts, symbol, open, high, low, close, volume, CAST(NULL AS DOUBLE) AS trade_price"
        dexp = cfg["date_expr"]
    where = f" WHERE {extra_where}" if extra_where else ""
    return (f"SELECT {cols}, {dexp} AS session_date "
            f"FROM sqlite_scan('{db}', '{table}'){where}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--market", required=True, choices=list(MARKET_CFG))
    ap.add_argument("--src", default="live")
    ap.add_argument("--db", required=True)
    ap.add_argument("--table", action="append", default=None,
                    help="tables to convert (default candles_1m + bar_receipts)")
    ap.add_argument("--max-dates", type=int, default=10**6)
    ap.add_argument("--max-seconds", type=float, default=260.0)
    ap.add_argument("--stage-only", action="store_true")
    ap.add_argument("--keep-stage", action="store_true")
    args = ap.parse_args()
    t_start = time.time()
    tables = args.table or ["candles_1m", "bar_receipts"]
    os.makedirs(os.path.join(STORE, "bars"), exist_ok=True)
    os.makedirs(os.path.join(STORE, "receipts"), exist_ok=True)
    ck = load_ckpt(args.market)
    con = connect()

    # --- staging: one streaming pass over the source table -------------------
    stages = {}
    for table in tables:
        kind = "bars" if table == "candles_1m" else "receipts"
        sdir = os.path.join(BASE, "stage")
        os.makedirs(sdir, exist_ok=True)
        stage = os.path.join(sdir, f"{args.market}_{args.src}_{kind}.parquet")
        dbstat = os.stat(args.db)
        key = {"db": args.db, "db_bytes": dbstat.st_size, "db_mtime": int(dbstat.st_mtime), "table": table}
        meta_path = stage + ".meta.json"
        reuse = False
        if os.path.exists(stage) and os.path.exists(meta_path):
            with open(meta_path) as f:
                meta = json.load(f)
            reuse = (meta.get("key") == key and os.path.getsize(stage) == meta.get("bytes"))
        if reuse:
            stages[kind] = {"path": stage, "meta": meta, "reused": True}
            print(f"[stage] reuse {stage}", flush=True)
            continue
        t0 = time.time()
        if table == "candles_1m":
            q = sel_sql(args.market, table, args.db)
        else:
            sym = MARKET_CFG[args.market]["sym"]
            tz = MARKET_CFG[args.market]["tz"]
            # receipts are keyed by the bar timestamp (epoch seconds UTC)
            q = (f"SELECT bar_ts AS ts, {sym} AS symbol, received_at, "
                 f"CAST(timezone('{tz}', to_timestamp(bar_ts)) AS DATE) AS session_date "
                 f"FROM sqlite_scan('{args.db}', 'bar_receipts')")
        con.execute(f"COPY ({q}) TO '{stage}.tmp' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 100000)")
        os.replace(stage + ".tmp", stage)
        meta = {"key": key, "bytes": os.path.getsize(stage), "sec": round(time.time() - t0, 2),
                "sha256": sha256_file(stage), "maxrss_mb": round(rss_mb(), 1)}
        atomic_json(meta_path, meta)
        stages[kind] = {"path": stage, "meta": meta, "reused": False}
        print(f"[stage] {table} -> {stage} rows-pass done in {meta['sec']}s rss={meta['maxrss_mb']}MB", flush=True)
        if args.stage_only:
            continue

    if args.stage_only:
        print(json.dumps({"stages": {k: v["meta"] for k, v in stages.items()}}, ensure_ascii=False))
        return 0

    # --- partition writing ----------------------------------------------------
    report = {"market": args.market, "src": args.src, "db": args.db, "started": time.strftime("%Y-%m-%dT%H:%M:%S"),
              "partitions_written": [], "skipped": 0, "stopped_for_time": False}
    n_written = 0
    for kind, st in stages.items():
        stage = st["path"]
        ckey = f"{args.market}/{args.src}/{kind}"
        src_ck = ck["sources"].setdefault(ckey, {"dates": {}, "last_ts": None, "runs": []})
        run_id = time.strftime("%Y%m%dT%H%M%S")
        rows_total = con.execute(f"SELECT count(*) FROM read_parquet('{stage}')").fetchone()[0]
        rows_meta = con.execute(
            f"SELECT count(*), min(ts), max(ts), count(DISTINCT symbol), count(DISTINCT session_date) "
            f"FROM read_parquet('{stage}')").fetchone()
        dates = [r[0] for r in con.execute(
            f"SELECT DISTINCT session_date FROM read_parquet('{stage}') ORDER BY 1").fetchall()]
        new_dates = [d for d in dates if str(d) not in src_ck["dates"]]
        print(f"[{ckey}] rows={rows_total} sym={rows_meta[3]} dates={len(dates)} new_dates={len(new_dates)}", flush=True)
        for d in new_dates:
            if n_written >= args.max_dates or time.time() - t_start > args.max_seconds:
                report["stopped_for_time"] = True
                break
            ds = str(d)
            outdir = os.path.join(STORE, kind, f"market={args.market}", f"src={args.src}", f"date={ds}")
            os.makedirs(outdir, exist_ok=True)
            out = os.path.join(outdir, "part.parquet")
            t0 = time.time()
            con.execute(f"COPY (SELECT * FROM read_parquet('{stage}') WHERE session_date = DATE '{ds}') "
                        f"TO '{out}.tmp' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 100000)")
            os.replace(out + ".tmp", out)
            stats = con.execute(
                f"SELECT count(*), min(ts), max(ts), count(DISTINCT symbol) FROM read_parquet('{out}')").fetchone()
            sha = sha256_file(out)
            src_ck["dates"][ds] = {"rows": stats[0], "min_ts": stats[1], "max_ts": stats[2],
                                   "symbols": stats[3], "bytes": os.path.getsize(out),
                                   "sha256": sha, "sec": round(time.time() - t0, 2)}
            mx = con.execute(f"SELECT max(ts) FROM read_parquet('{out}')").fetchone()[0]
            src_ck["last_ts"] = max(src_ck["last_ts"] or 0, mx)
            atomic_json(ckpt_path(args.market), ck)   # checkpoint per partition -> resume point
            n_written += 1
            report["partitions_written"].append({"kind": kind, "date": ds, "rows": stats[0], "sec": src_ck["dates"][ds]["sec"]})
            print(f"  [{ckey}] date={ds} rows={stats[0]} {src_ck['dates'][ds]['sec']}s", flush=True)
        # incremental tail: rows in a date partition that the checkpoint does not
        # yet account for (new live minutes on the open date, or late backfill on
        # an older date). Anti-join against what is already stored.
        dates_now = con.execute(
            f"SELECT CAST(session_date AS VARCHAR), count(*), max(ts) FROM read_parquet('{stage}') "
            f"GROUP BY 1 ORDER BY 1").fetchall()
        tail_total = 0
        for dnow, cnt_now, mx_now in dates_now:
            stored = src_ck["dates"].get(str(dnow))
            if not stored:
                continue          # date not written yet (run stopped earlier); next run writes it
            if stored["rows"] == cnt_now:
                continue
            ds = str(dnow)
            outdir = os.path.join(STORE, kind, f"market={args.market}", f"src={args.src}", f"date={ds}")
            os.makedirs(outdir, exist_ok=True)
            existing = sorted(glob.glob(os.path.join(outdir, "*.parquet")))
            ex_sql = ("(SELECT symbol, ts FROM read_parquet(" + str(existing).replace('"', "'") + "))"
                      if existing else "(SELECT NULL::VARCHAR symbol, NULL::BIGINT ts WHERE false)")
            n_new = con.execute(
                f"SELECT count(*) FROM read_parquet('{stage}') s WHERE session_date = DATE '{ds}' "
                f"AND NOT EXISTS (SELECT 1 FROM {ex_sql} p WHERE p.symbol=s.symbol AND p.ts=s.ts)").fetchone()[0]
            if n_new == 0:
                continue
            out = os.path.join(outdir, f"inc-{run_id}.parquet")
            con.execute(
                f"COPY (SELECT * FROM read_parquet('{stage}') s WHERE session_date = DATE '{ds}' "
                f"AND NOT EXISTS (SELECT 1 FROM {ex_sql} p WHERE p.symbol=s.symbol AND p.ts=s.ts)) "
                f"TO '{out}.tmp' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 100000)")
            os.replace(out + ".tmp", out)
            st2 = con.execute(f"SELECT count(*), max(ts) FROM read_parquet('{out}')").fetchone()
            src_ck.setdefault("incs", []).append({"file": out, "rows": st2[0], "max_ts": st2[1],
                                                  "sha256": sha256_file(out), "at": run_id})
            src_ck["dates"][ds]["rows"] = cnt_now
            src_ck["dates"][ds]["max_ts"] = max(src_ck["dates"][ds]["max_ts"], mx_now)
            src_ck["last_ts"] = max(src_ck["last_ts"] or 0, mx_now)
            tail_total += n_new
            atomic_json(ckpt_path(args.market), ck)
            report.setdefault("inc_written", []).append({"kind": kind, "date": ds, "file": out, "rows": st2[0]})
            print(f"  [{ckey}] inc date={ds} rows={st2[0]} -> {out}", flush=True)
        report.setdefault("tail_rows", {})[kind] = tail_total
        src_ck.setdefault("runs", []).append({"run": run_id, "stage_rows": rows_total,
                                              "stage_sec": st["meta"]["sec"], "stage_sha256": st["meta"]["sha256"],
                                              "maxrss_mb": st["meta"]["maxrss_mb"], "reused_stage": st["reused"]})
        atomic_json(ckpt_path(args.market), ck)
        if report["stopped_for_time"]:
            break

    report.update({"elapsed_sec": round(time.time() - t_start, 2), "maxrss_mb": round(rss_mb(), 1),
                   "partitions_total": n_written, "finished": time.strftime("%Y-%m-%dT%H:%M:%S")})
    append_log(report)
    print(json.dumps(report, ensure_ascii=False)[:2000])
    # exit 3 signals "more dates remain" so a caller can loop
    remaining = 0
    for kind in stages:
        ckey = f"{args.market}/{args.src}/{kind}"
        c = ck["sources"].get(ckey, {})
        remaining += 1 if report["stopped_for_time"] else 0
    return 3 if report["stopped_for_time"] else 0


if __name__ == "__main__":
    sys.exit(main())
