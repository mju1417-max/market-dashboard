#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""3시장(UP/KR/US) 실측 수집 — 2026-11-20 보고서용. 읽기 전용."""
import json, sqlite3, subprocess, sys
from pathlib import Path

SA = Path("<WORKSPACE>/scheduled-actions")
M = {
    "UP": SA / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db",
    "KR": SA / "🇰🇷-한국주식-패턴-분석" / "state" / "kr_1m.db",
    "US": SA / "🇺🇸-미국주식-패턴-분석" / "state" / "us_1m.db",
}
out = {}


def ro(p):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=20)
    c.execute("PRAGMA busy_timeout=20000")
    return c


for mk, p in M.items():
    d = {"path_name": p.name, "size_bytes": p.stat().st_size}
    c = ro(p)
    tabs = [r[0] for r in c.execute("select name from sqlite_master where type='table'")]
    d["tables"] = tabs
    tbl = "candles_1m" if "candles_1m" in tabs else tabs[0]
    d["table"] = tbl
    d["bars"] = c.execute(f"select count(*) from {tbl}").fetchone()[0]
    col = "market" if mk == "UP" else "symbol"
    d["symbol_col"] = col
    d["symbols"] = c.execute(f"select count(distinct {col}) from {tbl}").fetchone()[0]
    d["min_kst"], d["max_kst"] = c.execute(f"select min(ts_kst), max(ts_kst) from {tbl}").fetchone()
    d["symbols_last_24h"] = c.execute(
        f"select count(distinct {col}) from {tbl} where ts_kst >= datetime((select max(ts_kst) from {tbl}), '-1 day')"
    ).fetchone()[0]
    d["days"] = [
        {"day": r[0], "bars": r[1], "symbols": r[2]}
        for r in c.execute(
            f"select substr(ts_kst,1,10) d, count(*), count(distinct {col}) from {tbl} group by d order by d"
        )
    ]
    # 최근 1시간 봉
    d["bars_last_hour"] = c.execute(
        f"select count(*) from {tbl} where ts_kst >= datetime((select max(ts_kst) from {tbl}), '-1 hour')"
    ).fetchone()[0]
    try:
        d["fetch_log"] = [dict(zip([x[0] for x in c.execute("select * from fetch_log limit 1").description], r))
                          for r in c.execute("select * from fetch_log")]
    except Exception as e:
        d["fetch_log_error"] = str(e)
    c.close()
    out[mk] = d

json.dump(out, open("<WORKSPACE>/research/three_market_measure_20261120.json", "w"), ensure_ascii=False, indent=1, default=str)
for mk, d in out.items():
    print(mk, d["bars"], d["symbols"], d["min_kst"], d["max_kst"], d["symbols_last_24h"], d["bars_last_hour"], d["size_bytes"])
    print("  days:", len(d["days"]), d["days"][:2], "...", d["days"][-2:])
