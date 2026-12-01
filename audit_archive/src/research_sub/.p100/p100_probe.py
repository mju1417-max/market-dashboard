#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""p100 사전 탐침 — 시장별 종목·일 거래대금 분포(읽기 전용)."""
import os, sys, json, sqlite3, time
os.environ["TMPDIR"] = "<WORKSPACE>/.sqltmp"
os.environ["SQLITE_TMPDIR"] = "<WORKSPACE>/.sqltmp"
import numpy as np, pandas as pd

WS = "<WORKSPACE>"
sys.path.insert(0, os.path.join(WS, "research"))

def up_conn():
    c = sqlite3.connect(f"file:{WS}/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db?mode=ro", uri=True)
    c.execute("pragma temp_store=MEMORY")
    man = json.load(open(f"{WS}/scheduled-actions/📈-업비트-모의투자-분석/state/archive/up_history_manifest.json"))
    for i, p in enumerate(man["parts"]):
        c.execute(f"ATTACH DATABASE ? AS h{i}", (f"file:{WS}/scheduled-actions/📈-업비트-모의투자-분석/state/archive/{p}?mode=ro",))
    parts = ["SELECT market AS symbol, CAST(strftime('%s', ts_utc) AS INTEGER) AS ts, close, volume FROM main.candles_1m"]
    for i in range(len(man["parts"])):
        parts.append(f"SELECT market AS symbol, CAST(strftime('%s', ts_utc) AS INTEGER) AS ts, close, volume FROM h{i}.candles_1m c WHERE NOT EXISTS (SELECT 1 FROM main.candles_1m d WHERE d.market=c.market AND d.ts_utc=c.ts_utc)")
    c.execute("CREATE TEMP VIEW all_up AS " + "\nUNION ALL\n".join(parts))
    return c

def kr_conn():
    import kr_history as KH
    c = KH.connect_kr(); c.execute("pragma temp_store=MEMORY"); return c

def us_conn():
    import us_history as UH
    c = UH.connect_us(); c.execute("pragma temp_store=MEMORY"); return c

for mkt, mk in (("UP", up_conn), ("KR", kr_conn), ("US", us_conn)):
    t0 = time.time()
    con = mk()
    tbl = "all_up" if mkt == "UP" else "candles_1m_all"
    tsc = "ts" if mkt == "UP" else "ts_utc"
    qq = (f"select symbol, {tsc}/86400 as day, sum(close*volume) as tv, count(*) as n, "
          f"min(close) as pmin, avg(close) as pavg from {tbl} group by symbol, day")
    df = pd.read_sql_query(qq, con)
    con.close()
    med = df.groupby("symbol")["tv"].median()
    qs = np.quantile(med.values, [0.5, 0.7, 0.8, 0.9, 0.95, 0.98, 0.99])
    print(f"[{mkt}] rows {len(df)} symbols {df.symbol.nunique()} days {df.day.nunique()} "
          f"range {df.day.min()}~{df.day.max()} ({time.time()-t0:.1f}s)", flush=True)
    print("   median-daily-TV quantiles 50/70/80/90/95/98/99:", [f"{x:,.0f}" for x in qs], flush=True)
    grid = ([1e8, 5e8, 1e9, 3e9, 1e10] if mkt == "UP" else ([1e8, 5e8, 1e9, 3e9, 5e9, 1e10] if mkt == "KR" else [1e5, 5e5, 1e6, 3e6, 1e7]))
    for thr in grid:
        n = int((med >= thr).sum())
        print(f"   thr {thr:,.0f}: symbols {n}", flush=True)
    d = pd.to_datetime(sorted(set(df.day.tolist()))*86400, unit="s", utc=True).tz_convert("Asia/Seoul").strftime("%m-%d").tolist()
    print("   days:", d, flush=True)
