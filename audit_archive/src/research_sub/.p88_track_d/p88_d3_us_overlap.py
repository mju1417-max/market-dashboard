#!/usr/bin/env python3
"""88차 트랙D — US 라이브·아카이브 부품 전체 중복 재검증 (읽기 전용).

확인
 1) 라이브 행수·부품별 행수
 2) 라이브 ∩ 부품, 부품 ∩ 부품 모든 쌍의 중복 키 수 + 값 동일 여부
 3) 통합 고유행수(us_history 규칙: 라이브 우선, 매니페스트 뒤(최신) 부품 우선)
 4) 오늘 10:52 절체로 넘어간 731,930행 부품의 (a) 라이브 비중복 (b) 절체 전 백업과의 내용 일치
산출: research/.p88_track_d/d3_us_overlap.json
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import time
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
STATE = "<WORKSPACE>/scheduled-actions/🇺🇸-미국주식-패턴-분석/state"
LIVE = f"{STATE}/us_1m.db"
MAN = f"{STATE}/archive/us_history_manifest.json"
OUT = "<WORKSPACE>/research/.p88_track_d/d3_us_overlap.json"
PRE = f"{STATE}/archive/us_1m_precutover_20261126T103958.db"   # 731,930행이 빠져나간 직전 라이브


def ro(p):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=300)
    c.execute("pragma busy_timeout=300000")
    c.execute("pragma temp_store=memory")
    c.execute("pragma cache_size=-400000")
    return c


def csha(rows):
    h = hashlib.sha256(); n = 0
    for sym, ts, o, hi, lo, cl, v in rows:
        h.update(f"{sym}|{ts}|{o:.6f}|{hi:.6f}|{lo:.6f}|{cl:.6f}|{v:.4f}\n".encode()); n += 1
    return h.hexdigest(), n


t_all = time.time()
man = json.load(open(MAN))
parts = [p for p in man["history_files"] if os.path.exists(p)]
out = {"at_kst": datetime.now(KST).isoformat(timespec="seconds"), "live": LIVE,
       "manifest_union_rows_total": man.get("union_rows_total"),
       "manifest_union_content_sha256": man.get("union_content_sha256"),
       "manifest_cutovers": man.get("cutovers")}

live = ro(LIVE)
out["live"] = {"bytes": os.path.getsize(LIVE), "mib": round(os.path.getsize(LIVE) / 1048576, 2),
               "rows": live.execute("select count(*) from candles_1m").fetchone()[0],
               "symbols": live.execute("select count(distinct symbol) from candles_1m").fetchone()[0],
               "receipts": live.execute("select count(*) from bar_receipts").fetchone()[0],
               "min": live.execute("select min(ts_utc) from candles_1m").fetchone()[0],
               "max": live.execute("select max(ts_utc) from candles_1m").fetchone()[0],
               "per_et_date": {r[0]: r[1] for r in live.execute(
                   "select date(ts_utc-5*3600,'unixepoch') d, count(*) from candles_1m group by d")}}
out["parts"] = []
for p in parts:
    c = ro(p)
    out["parts"].append({
        "path": os.path.basename(p), "bytes": os.path.getsize(p),
        "mib": round(os.path.getsize(p) / 1048576, 2),
        "rows": c.execute("select count(*) from candles_1m").fetchone()[0],
        "symbols": c.execute("select count(distinct symbol) from candles_1m").fetchone()[0],
        "receipts": c.execute("select count(*) from bar_receipts").fetchone()[0],
        "min": c.execute("select min(ts_utc) from candles_1m").fetchone()[0],
        "max": c.execute("select max(ts_utc) from candles_1m").fetchone()[0],
        "per_et_date": {r[0]: r[1] for r in c.execute(
            "select date(ts_utc-5*3600,'unixepoch') d, count(*) from candles_1m group by d")}})
    c.close()

# 라이브 ∩ 부품(모든 부품을 한 연결로)
al = [f"h{i}" for i in range(len(parts))]
live_att = []
for i, p in enumerate(parts):
    live.execute(f"ATTACH DATABASE ? AS h{i}", (f"file:{p}?mode=ro",))
    r = live.execute(
        f"select count(*), sum(case when x.close=y.close then 1 else 0 end), "
        f"sum(case when x.close<>y.close then 1 else 0 end) "
        f"from main.candles_1m x join h{i}.candles_1m y on y.symbol=x.symbol and y.ts_utc=x.ts_utc"
    ).fetchone()
    live_att.append({"part": os.path.basename(p), "keys": r[0], "close_equal": r[1], "close_diff": r[2]})
out["live_x_parts"] = live_att

# 부품 ∩ 부품 (모든 쌍)
pair = []
for i in range(len(parts)):
    for j in range(i + 1, len(parts)):
        r = live.execute(
            f"select count(*), sum(case when x.close=y.close then 1 else 0 end), "
            f"sum(case when x.close<>y.close then 1 else 0 end) "
            f"from h{i}.candles_1m x join h{j}.candles_1m y on y.symbol=x.symbol and y.ts_utc=x.ts_utc"
        ).fetchone()
        pair.append({"a": os.path.basename(parts[i]), "b": os.path.basename(parts[j]),
                     "keys": r[0], "close_equal": r[1], "close_diff": r[2]})
out["parts_x_parts"] = pair

# 통합 고유행수 + 지문 (us_history 와 같은 규칙)
n = len(parts)
def newer(i):
    return "".join(f" AND NOT EXISTS (SELECT 1 FROM h{j}.candles_1m d "
                   f"WHERE d.symbol=h.symbol AND d.ts_utc=h.ts_utc)" for j in range(i + 1, n))
parts_sql = " UNION ALL ".join(
    f"SELECT symbol,ts_utc,open,high,low,close,volume FROM h{i}.candles_1m h WHERE 1{newer(i)}"
    for i in range(n))
t0 = time.time()
live.execute("CREATE TEMP VIEW u AS SELECT symbol,ts_utc,open,high,low,close,volume FROM main.candles_1m "
             f"UNION ALL SELECT h.symbol,h.ts_utc,h.open,h.high,h.low,h.close,h.volume FROM ({parts_sql}) h "
             "WHERE NOT EXISTS (SELECT 1 FROM main.candles_1m m WHERE m.symbol=h.symbol AND m.ts_utc=h.ts_utc)")
urows = live.execute("select count(*) from u").fetchone()[0]
sha, nrows = csha(live.execute("select symbol,ts_utc,open,high,low,close,volume from u order by symbol,ts_utc"))
out["union"] = {"rows": urows, "hashed": nrows, "content_sha256": sha,
                "symbols": live.execute("select count(distinct symbol) from u").fetchone()[0],
                "symbols_240plus": live.execute(
                    "select count(*) from (select symbol from u group by symbol having count(*)>=240)").fetchone()[0],
                "receipts": live.execute(
                    "select count(*) from main.bar_receipts").fetchone()[0],
                "seconds": round(time.time() - t0, 1)}
out["union"]["matches_manifest_rows"] = urows == man.get("union_rows_total")
out["union"]["matches_manifest_sha"] = sha == man.get("union_content_sha256")

# 731,930행 부품 상세
hp = [p for p in parts if "pre20261123_20261126T103958" in p]
if hp:
    p = hp[0]
    hname = f"h{parts.index(p)}"
    out["cutover_part"] = {"path": os.path.basename(p),
                           "rows": live.execute(f"select count(*) from {hname}.candles_1m").fetchone()[0],
                           "keys_in_live": live.execute(
                               f"select count(*) from {hname}.candles_1m y join main.candles_1m x "
                               f"on x.symbol=y.symbol and x.ts_utc=y.ts_utc").fetchone()[0],
                           "keys_in_any_other_part": sum(
                               live.execute(f"select count(*) from {hname}.candles_1m y join h{j}.candles_1m x "
                                            f"on x.symbol=y.symbol and x.ts_utc=y.ts_utc").fetchone()[0]
                               for j in range(n) if j != parts.index(p)),
                           "per_et_date": {r[0]: r[1] for r in live.execute(
                               f"select date(ts_utc-5*3600,'unixepoch') d, count(*) from {hname}.candles_1m group by d")}}
    if os.path.exists(PRE):
        live.execute("ATTACH DATABASE ? AS pre", (f"file:{PRE}?mode=ro",))
        out["cutover_part"]["backup_path"] = os.path.basename(PRE)
        out["cutover_part"]["keys_absent_in_precutover_backup"] = live.execute(
            f"select count(*) from {hname}.candles_1m y where not exists "
            f"(select 1 from pre.candles_1m z where z.symbol=y.symbol and z.ts_utc=y.ts_utc)").fetchone()[0]
        # 부품 내용 == 절체 전 백업 내용 (731,930행 전량)
        h1, n1 = csha(live.execute(f"select symbol,ts_utc,open,high,low,close,volume from {hname}.candles_1m "
                                   f"order by symbol,ts_utc"))
        h2, n2 = csha(live.execute(
            f"select z.symbol,z.ts_utc,z.open,z.high,z.low,z.close,z.volume from pre.candles_1m z "
            f"where exists (select 1 from {hname}.candles_1m y where y.symbol=z.symbol and y.ts_utc=z.ts_utc) "
            f"order by z.symbol,z.ts_utc"))
        out["cutover_part"]["content_sha_part"] = h1
        out["cutover_part"]["content_sha_matching_backup_rows"] = h2
        out["cutover_part"]["content_equal_backup"] = (h1 == h2 and n1 == n2)
        out["cutover_part"]["rows_hashed"] = n1
live.close()
out["seconds"] = round(time.time() - t_all, 1)
json.dump(out, open(OUT, "w"), ensure_ascii=False, indent=1)
print(json.dumps({k: out[k] for k in ("live", "parts", "live_x_parts", "parts_x_parts", "union",
                                     "cutover_part", "seconds") if k in out}, ensure_ascii=False, indent=1)[:6000])
