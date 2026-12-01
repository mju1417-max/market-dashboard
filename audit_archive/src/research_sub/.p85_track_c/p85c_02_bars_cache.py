#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""UP 1분봉 캐시 빌더 — symbol별 (epoch, open, high, low, close, volume) 배열을 npz로 저장."""
import sqlite3, numpy as np, datetime as dt, os, json

UPDB = "<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
OUT = "<WORKSPACE>/research/.p85_track_c/artifacts/bars_cache.npz"
KST = dt.timezone(dt.timedelta(hours=9))

con = sqlite3.connect("file:" + UPDB + "?mode=ro", uri=True)
con.execute("PRAGMA query_only=1")
syms = [r[0] for r in con.execute("select distinct market from candles_1m")]
out = {}
for s in syms:
    rows = con.execute("select ts_utc,open,high,low,close,volume from candles_1m where market=? order by ts_utc", (s,)).fetchall()
    if not rows:
        continue
    arr = np.empty((len(rows), 6), dtype=np.float64)
    for i, r in enumerate(rows):
        e = int(dt.datetime.strptime(r[0], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=dt.timezone.utc).timestamp())
        arr[i] = (e, r[1], r[2], r[3], r[4], r[5])
    out[s] = arr
np.savez_compressed(OUT, **out)
meta = {"symbols": len(out), "rows": int(sum(len(v) for v in out.values())),
        "min_ts": int(min(v[0, 0] for v in out.values())), "max_ts": int(max(v[-1, 0] for v in out.values())),
        "built_at": dt.datetime.now(KST).isoformat()}
json.dump(meta, open(OUT + ".json", "w"), ensure_ascii=False, indent=1)
print(meta)
