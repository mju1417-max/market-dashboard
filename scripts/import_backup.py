#!/usr/bin/env python3
"""백업 산출물을 로컬 SQLite(candles_1m)로 병합한다 — 기존 스키마 그대로, 새 봉만 넣는다.

    python3 scripts/import_backup.py --market upbit --db /path/upbit_1m.db --src backup-2026-12-05
    python3 scripts/import_backup.py --market kr    --db /path/kr_1m.db    --src kr.tar.gz

규칙
  · 원본 로컬 수집이 우선이다 — 같은 (종목, 봉시각) 행이 이미 있으면 **덮어쓰지 않는다**
    (INSERT OR IGNORE). 백업은 '비어 있는 구간'을 메우는 용도다.
  · fetch_log / bar_receipts 는 건드리지 않는다. 로컬 수집기의 LRU·지연 통계를 오염시키지 않기 위해서다.
  · --dry-run 은 읽기 전용으로 열어 몇 행이 새로 들어갈지 센다(쓰기 0).

스키마 차이
  · upbit : candles_1m(market, ts_utc TEXT 'YYYY-MM-DDTHH:MM:SS', ts_kst TEXT, ..., trade_price)
  · kr/us : candles_1m(symbol, ts_utc INTEGER epoch, ts_kst TEXT, ...)
"""
import argparse
import csv
import gzip
import io
import re
import sqlite3
import sys
import tarfile
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

KST = ZoneInfo("Asia/Seoul")


def iter_csv_bytes(src):
    """디렉터리·tar.gz 어느 쪽이든 bars.csv.gz 바이트를 하나씩 낸다."""
    src = Path(src)
    if src.is_dir():
        for f in sorted(src.rglob("bars*.csv.gz")):
            with f.open("rb") as fh:
                yield str(f), fh.read()
        return
    if src.suffix == ".gz" and src.name.endswith(".csv.gz"):
        yield str(src), src.read_bytes()
        return
    with tarfile.open(src, "r:*") as tar:
        for member in tar.getmembers():
            if member.isfile() and re.search(r"bars[^/]*\.csv\.gz$", member.name):
                yield member.name, tar.extractfile(member).read()


def rows_of(raw, date_filter=None):
    with gzip.GzipFile(fileobj=io.BytesIO(raw)) as gz:
        text = io.TextIOWrapper(gz, encoding="utf-8")
        for row in csv.DictReader(text):
            ts = int(float(row["ts_epoch"]))
            if date_filter and datetime.fromtimestamp(ts, KST).strftime("%Y-%m-%d") != date_filter:
                continue
            yield (row["symbol"], ts, row["ts_utc_iso"], row["ts_kst"],
                   float(row["open"]), float(row["high"]), float(row["low"]),
                   float(row["close"]), float(row["volume"]))


def count_existing(conn, batch, is_upbit, chunk=400):
    key = "market" if is_upbit else "symbol"
    n = 0
    for i in range(0, len(batch), chunk):
        part = batch[i:i + chunk]
        vals = ",".join(["(?,?)"] * len(part))
        n += conn.execute(
            f"SELECT COUNT(*) FROM candles_1m WHERE ({key}, ts_utc) IN (VALUES {vals})",
            [x for b in part for x in (b[0], b[1])]).fetchone()[0]
    return n


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--market", required=True, choices=("upbit", "kr", "us"))
    ap.add_argument("--db", required=True)
    ap.add_argument("--src", required=True)
    ap.add_argument("--date", default="", help="이 KST 날짜의 봉만 병합(비우면 전부)")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--batch", type=int, default=20000)
    args = ap.parse_args()

    conn = sqlite3.connect(f"file:{args.db}?mode={'ro' if args.dry_run else 'rw'}",
                           uri=True, timeout=30)
    if not args.dry_run:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA busy_timeout=30000")

    cols = {r[1] for r in conn.execute("PRAGMA table_info(candles_1m)")}
    if not cols:
        raise SystemExit("candles_1m 테이블이 없는 DB 입니다.")
    need = {"ts_utc", "ts_kst", "open", "high", "low", "close", "volume"} | {
        "market" if args.market == "upbit" else "symbol"}
    missing = sorted(need - cols)
    if missing:
        raise SystemExit(f"candles_1m 스키마가 --market {args.market} 와 맞지 않습니다(없는 열: {missing}). "
                         f"현재 열: {sorted(cols)}")
    has_trade_price = "trade_price" in cols
    is_upbit = args.market == "upbit"
    sql = ("INSERT OR IGNORE INTO candles_1m "
           f"({'market' if is_upbit else 'symbol'}, ts_utc, ts_kst, open, high, low, close, volume"
           + (", trade_price" if has_trade_price else "") + ") VALUES ("
           + ",".join(["?"] * (9 if has_trade_price else 8)) + ")")

    total = new = 0
    for name, raw in iter_csv_bytes(args.src):
        file_total = file_new = 0
        batch = []
        for sym, ts, utc_iso, kst_iso, o, h, lo, c, v in rows_of(raw, args.date or None):
            row = ((sym, utc_iso, kst_iso, o, h, lo, c, v, c) if is_upbit
                   else (sym, ts, kst_iso, o, h, lo, c, v))
            batch.append(row)
            file_total += 1
            if len(batch) >= args.batch:
                if args.dry_run:
                    file_new += len(batch) - count_existing(conn, batch, is_upbit)
                else:
                    before = conn.total_changes
                    conn.executemany(sql, batch)
                    file_new += conn.total_changes - before
                batch = []
        if batch:
            if args.dry_run:
                file_new += len(batch) - count_existing(conn, batch, is_upbit)
            else:
                before = conn.total_changes
                conn.executemany(sql, batch)
                file_new += conn.total_changes - before
        total += file_total
        new += file_new
        print(f"  {name}: read={file_total} new={file_new}")

    if not args.dry_run:
        conn.commit()
    conn.close()
    print(f"market={args.market} db={args.db} read={total} new={new} "
          f"existing={total - new} dry_run={args.dry_run}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
