#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""95차 절체 후 복구 — 512 MiB 상한 구간(15:20~15:29) 누락 1분봉을 네이버 분봉으로 백필.

경계
  · 대상은 **15:19까지 봉이 있던 종목**으로 한정하고, 채우는 구간도 15:20:00~15:29:59 만이다.
  · `INSERT OR IGNORE` + `busy_timeout 30초` — 기존 행은 절대 덮지 않는다.
  · 실행 전 건수를 세어 `--dry-run` 으로 먼저 확인할 수 있다.
"""
from __future__ import annotations

import json
import sqlite3
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
DB = WS / "scheduled-actions" / "🇰🇷-한국주식-패턴-분석" / "state" / "kr_1m.db"
OUT = WS / "research" / ".p95_kr_split" / "backfill_1520_1529.json"
DAY = "2026-11-27"
LO = f"{DAY}T15:20:00"
HI = f"{DAY}T15:30:00"
UA = {"User-Agent": "Mozilla/5.0"}


def ts_of(kst_str):
    return int(datetime.strptime(kst_str, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST).timestamp())


def ro():
    c = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=30)
    c.execute("pragma busy_timeout=30000")
    return c


def candidates():
    c = ro()
    rows = c.execute("""select symbol from candles_1m
                        where ts_kst between ? and ?
                        group by symbol having count(*) >= 5""",
                     (f"{DAY}T15:00:00", f"{DAY}T15:19:00")).fetchall()
    have = c.execute("""select count(*) from candles_1m where ts_kst >= ? and ts_kst < ?""",
                     (LO, HI)).fetchone()[0]
    c.close()
    return [r[0] for r in rows], have


def fetch(sym):
    code = sym.split(".")[0]
    url = f"https://api.stock.naver.com/chart/domestic/item/{code}/minute?timeframe=minute"
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=15) as r:
        data = json.load(r)
    out = []
    if not isinstance(data, list):
        return sym, out
    for b in data:
        ldt = b.get("localDateTime") or ""
        if len(ldt) != 14 or not ldt.startswith(DAY.replace("-", "") + "152"):
            continue
        kst = f"{ldt[:4]}-{ldt[4:6]}-{ldt[6:8]}T{ldt[8:10]}:{ldt[10:12]}:{ldt[12:14]}"
        if not (LO <= kst < HI):
            continue
        o, h, l, cl = b.get("openPrice"), b.get("highPrice"), b.get("lowPrice"), b.get("currentPrice")
        if None in (o, h, l, cl):
            continue
        out.append((sym, ts_of(kst), kst, float(o), float(h), float(l), float(cl),
                    float(b.get("accumulatedTradingVolume") or 0)))
    return sym, out


def main():
    dry = "--dry-run" in sys.argv
    syms, have = candidates()
    print(f"candidates={len(syms)} existing_bars_in_window={have}", flush=True)
    t0 = time.monotonic()
    got, errs = {}, []
    with ThreadPoolExecutor(max_workers=8) as ex:
        for sym, rows in ex.map(fetch, syms):
            if rows:
                got[sym] = rows
            else:
                errs.append(sym)
    n_bars = sum(len(v) for v in got.values())
    print(f"fetched symbols_with_bars={len(got)} bars={n_bars} empty/err={len(errs)} "
          f"seconds={round(time.monotonic()-t0,1)}", flush=True)
    if dry:
        json.dump(dict(dry_run=True, candidates=len(syms), symbols_with_bars=len(got),
                       bars=n_bars, empty=errs[:20]),
                  open(OUT, "w"), ensure_ascii=False, indent=1)
        print("dry-run — 쓰기 없음")
        return 0
    c = sqlite3.connect(DB, timeout=30)
    c.execute("pragma busy_timeout=30000")
    ins = rc = 0
    now = int(time.time())
    for i, (sym, rows) in enumerate(got.items(), 1):
        before = c.total_changes
        c.executemany("""INSERT OR IGNORE INTO candles_1m
                         (symbol, ts_utc, ts_kst, open, high, low, close, volume)
                         VALUES (?,?,?,?,?,?,?,?)""", rows)
        ins += c.total_changes - before
        before = c.total_changes
        c.executemany("""INSERT OR IGNORE INTO bar_receipts(symbol, bar_ts, received_at)
                         VALUES (?,?,?)""", [(r[0], r[1], now) for r in rows])
        rc += c.total_changes - before
        if i % 20 == 0:
            c.commit()
            print(f"  {i}/{len(got)} inserted={ins} receipts={rc}", flush=True)
    c.commit()
    c.close()
    res = dict(at_kst=datetime.now(KST).isoformat(timespec="seconds"), window=[LO, HI],
               candidates=len(syms), symbols_with_bars=len(got), bars_fetched=n_bars,
               inserted_rows=ins, inserted_receipts=rc, empty_symbols=len(errs),
               empty_sample=errs[:20], seconds=round(time.monotonic() - t0, 1))
    json.dump(res, open(OUT, "w"), ensure_ascii=False, indent=1)
    print(json.dumps(res, ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
