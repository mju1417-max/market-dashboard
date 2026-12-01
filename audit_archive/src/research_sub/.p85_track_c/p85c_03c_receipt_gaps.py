#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""수신(영수증) 공백 구간 — 1분봉이 '도착한' 시각 기준. 고·저 집계 장애 구간 특정."""
import sqlite3, collections, json, datetime as dt

UPDB = "<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
OUT = "<WORKSPACE>/research/.p85_track_c/artifacts/receipt_gaps.json"
KST = dt.timezone(dt.timedelta(hours=9))
iso = lambda e: dt.datetime.fromtimestamp(int(e), KST).strftime("%Y-%m-%d %H:%M:%S")

con = sqlite3.connect("file:" + UPDB + "?mode=ro", uri=True)
rows = con.execute("select market,bar_ts,received_at from bar_receipts").fetchall()
deliv = collections.Counter(r - r % 60 for _m, _b, r in rows)
dm = sorted(deliv)
allm = list(range(dm[0], dm[-1] + 60, 60))
runs, s, p = [], None, None
for m in allm:
    if deliv.get(m, 0) == 0:
        if s is None: s = m
        p = m
    else:
        if s is not None: runs.append((s, p)); s = None
if s: runs.append((s, p))
out = [{"start": iso(a), "end": iso(b + 60), "minutes": int((b - a) / 60 + 1)} for a, b in runs if (b - a) / 60 + 1 >= 5]
lag = sorted(r - b for _m, b, r in rows)
doc = {"definition": "1분봉이 하나도 도착하지 않은 분이 5분 이상 연속", "first_receipt_kst": iso(dm[0]), "last_receipt_kst": iso(dm[-1]),
       "outages_ge5min": out, "n_receipts": len(rows),
       "lag_sec": {"p50": lag[len(lag) // 2], "p90": lag[int(.9 * len(lag))], "p99": lag[int(.99 * len(lag))], "max": lag[-1]},
       "note": "백필된 봉은 bar_ts가 과거지만 received_at이 04:0x다. 따라서 '봉 존재'와 '그때 알 수 있었음'은 다르다."}
json.dump(doc, open(OUT, "w"), ensure_ascii=False, indent=1)
print(json.dumps(doc, ensure_ascii=False, indent=1))
