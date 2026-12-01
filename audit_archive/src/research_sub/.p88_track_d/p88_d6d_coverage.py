#!/usr/bin/env python3
"""88차 트랙D — US 후보 커버리지 + KR 리허설 사본 포함관계 실측."""
from __future__ import annotations

import json
import os
import sqlite3
import time
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
os.environ.setdefault("SQLITE_TMPDIR", "<WORKSPACE>/.sqltmp")
US = "<WORKSPACE>/scheduled-actions/🇺🇸-미국주식-패턴-분석/state"
KR = "<WORKSPACE>/scheduled-actions/🇰🇷-한국주식-패턴-분석/state"
OUT = "<WORKSPACE>/research/.p88_track_d/d6d_coverage.json"


def ro(p):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=300)
    c.execute("pragma busy_timeout=300000")
    c.execute("pragma temp_store=memory")
    c.execute("pragma cache_size=-400000")
    return c


def per_day_us(p):
    c = ro(p)
    d = {r[0]: r[1] for r in c.execute(
        "select date(ts_utc-5*3600,'unixepoch') d, count(*) from candles_1m group by d order by d")}
    c.close(); return d


man = json.load(open(f"{US}/archive/us_history_manifest.json"))
parts = [p for p in man["history_files"] if os.path.exists(p)]
tot = {}
for p in [f"{US}/us_1m.db"] + parts:
    for k, v in per_day_us(p).items():
        tot[k] = tot.get(k, 0) + v
print("US union per-day (naive)", json.dumps({k: v for k, v in sorted(tot.items())}), flush=True)
res = {"kind": "p88_coverage", "at_kst": datetime.now(KST).isoformat(timespec="seconds"),
       "us_union_per_day": dict(sorted(tot.items())), "us_union_rows_naive": sum(tot.values()),
       "us_manifest_union_rows": man.get("union_rows_total")}

cands = ["us_1m_full_20261109_20261124.db", "us_1m_full_20261124T132638.db",
         "us_1m_full_20261124T143553.db", "us_1m_precutover_20261124T145052.db",
         "us_1m_precutover_20261125T1020.db", "us_1m_precutover_20261126T103000.db",
         "us_1m_precutover_20261126T103958.db"]
res["us"] = []
for n in cands:
    p = f"{US}/archive/{n}"
    pd = per_day_us(p)
    res["us"].append({"name": n, "per_day": pd,
                      "days_exceed_union": {k: [v, tot.get(k, 0)] for k, v in pd.items()
                                            if v > tot.get(k, 0)},
                      "days_only_in_candidate": [k for k in pd if k not in tot]})
    print(n, "exceed:", res["us"][-1]["days_exceed_union"],
          "only:", res["us"][-1]["days_only_in_candidate"], flush=True)

# KR 리허설 사본 1개 포함관계 실측
kfile = f"{KR}/archive/kr_1m_hist_20261110_20261116.db"
kman = json.load(open(f"{KR}/archive/kr_history_manifest.json"))
kparts = [f"{KR}/archive/{x}" for x in kman["parts"]]
c = ro(f"{KR}/kr_1m.db")
c.execute("ATTACH DATABASE ? AS b", (f"file:{kfile}?mode=ro",))
for i, p in enumerate(kparts):
    c.execute(f"ATTACH DATABASE ? AS k{i}", (f"file:{p}?mode=ro",))
cond = " AND ".join(
    ["(SELECT 1 FROM main.candles_1m m WHERE m.symbol=b.symbol AND m.ts_utc=b.ts_utc) IS NULL"]
    + [f"(SELECT 1 FROM k{i}.candles_1m k WHERE k.symbol=b.symbol AND k.ts_utc=b.ts_utc) IS NULL"
       for i in range(len(kparts))])
t0 = time.time()
missing = c.execute(f"select count(*) from b.candles_1m b where {cond}").fetchone()[0]
total = c.execute("select count(*) from b.candles_1m").fetchone()[0]
print("KR rehearsal missing from union:", missing, "/", total, round(time.time() - t0, 1), flush=True)
# 값 비교: 공통 키의 close/volume 지문
h1 = c.execute("SELECT count(*) FROM b.candles_1m")
import hashlib
def sha(rows):
    h = hashlib.sha256(); n = 0
    for sym, ts, o, hi, lo, cl, v in rows:
        h.update(f"{sym}|{ts}|{o:.6f}|{hi:.6f}|{lo:.6f}|{cl:.6f}|{v:.4f}\n".encode()); n += 1
    return h.hexdigest(), n
s1, n1 = sha(c.execute("select symbol,ts_utc,open,high,low,close,volume from b.candles_1m order by symbol,ts_utc"))
# union restricted to the same date range
sub = ["select symbol,ts_utc,open,high,low,close,volume,1 pri from main.candles_1m "
       "where ts_kst>='2026-11-10' and ts_kst<'2026-11-17'"]
for i in range(len(kparts)):
    sub.append(f"select symbol,ts_utc,open,high,low,close,volume,{i+2} pri from k{i}.candles_1m "
               f"where ts_kst>='2026-11-10' and ts_kst<'2026-11-17'")
sql = ("select symbol,ts_utc,open,high,low,close,volume from (" + " union all ".join(sub) + ") x "
       "where not exists (select 1 from b.candles_1m b where b.symbol=x.symbol and b.ts_utc=x.ts_utc "
       "and x.pri>1) order by symbol,ts_utc")
s2, n2 = sha(c.execute(sql))
c.close()
res["kr_rehearsal"] = {"file": os.path.basename(kfile), "rows": total,
                       "missing_from_union": missing,
                       "content_sha_file": s1, "rows_file": n1,
                       "content_sha_union_restricted": s2, "rows_union_restricted": n2,
                       "equal": s1 == s2 and n1 == n2}
print("KR rehearsal equal:", res["kr_rehearsal"]["equal"], n1, n2, flush=True)
json.dump(res, open(OUT, "w"), ensure_ascii=False, indent=1)
