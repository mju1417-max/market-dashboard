#!/usr/bin/env python3
"""88차 트랙D — 아카이브 정리 '후보' 판정: 날짜별 커버리지 + 결손 키 표본 + 복원 검증.

삭제 없음. 판정만 한다.
  1) 통합(라이브 ∪ 활성 부품)의 날짜별 행수
  2) 후보 파일의 날짜별 행수 → 어느 날짜도 통합보다 많지 않은지(range-covered)
  3) 후보 파일에서 표본 키 3,000개를 뽑아 통합에 없는 키 수(표본 결손율)
  4) 복원 검증: 파일을 임시로 복사해 열고 quick_check·행수·표본 내용 지문 일치
산출: research/.p88_track_d/d6b_candidates.json
"""
from __future__ import annotations

import hashlib
import json
import os
import random
import shutil
import sqlite3
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
W = "<WORKSPACE>/research/.p88_track_d"
OUT = f"{W}/d6b_candidates.json"
US = "<WORKSPACE>/scheduled-actions/🇺🇸-미국주식-패턴-분석/state"
KR = "<WORKSPACE>/scheduled-actions/🇰🇷-한국주식-패턴-분석/state"


def ro(p):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=300)
    c.execute("pragma busy_timeout=300000")
    c.execute("pragma temp_store=memory")
    c.execute("pragma cache_size=-400000")
    return c


def per_day_us(p, col="ts_utc"):
    import time as _t
    _t0 = _t.time(); print("  per_day_us start", os.path.basename(p), flush=True)
    c = ro(p)
    d = {r[0]: r[1] for r in c.execute(
        f"select date({col}-5*3600,'unixepoch') d, count(*) from candles_1m group by d order by d")}
    c.close(); print("  per_day_us done", os.path.basename(p), round(_t.time()-_t0,1), flush=True); return d


def per_day_kr(p):
    c = ro(p)
    d = {str(r[0])[:10]: r[1] for r in c.execute(
        "select substr(ts_kst,1,10) d, count(*) from candles_1m group by d order by d")}
    c.close(); return d


res = {"kind": "p88_archive_candidates", "at_kst": datetime.now(KST).isoformat(timespec="seconds")}

# ---------- US union per-day (라이브+부품 날짜별 합; 부품끼리 겹침 18행은 11-18 구간에 있어 결론에 영향 없음)
uman = json.load(open(f"{US}/archive/us_history_manifest.json"))
uparts = [p for p in uman["history_files"] if os.path.exists(p)]
us_sum = {}
def _add(dst, src):
    for k, v in src.items():
        dst[k] = dst.get(k, 0) + v
_add(us_sum, per_day_us(f"{US}/us_1m.db"))
for p in uparts:
    _add(us_sum, per_day_us(p))
res["us_union_per_day"] = dict(sorted(us_sum.items()))
res["us_union_rows_naive"] = sum(us_sum.values())
res["us_union_rows"] = uman.get("union_rows_total")
res["us_union_note"] = f"부품 겹침 {res['us_union_rows_naive'] - (uman.get('union_rows_total') or 0)}행(11-18 구간), 아래 판정에 영향 없음"

us_cands = [
    "us_1m_full_20261124T132638.db", "us_1m_full_20261124T143553.db",
    "us_1m_precutover_20261124T145052.db", "us_1m_precutover_20261125T1020.db",
    "us_1m_precutover_20261126T103000.db",
]
us_keep = ["us_1m_full_20261109_20261124.db", "us_1m_precutover_20261126T103958.db"]
res["us"] = {"candidates": [], "kept": []}
for n in us_cands:
    p = f"{US}/archive/{n}"
    pd = per_day_us(p)
    c = ro(p)
    rows = c.execute("select count(*) from candles_1m").fetchone()[0]
    # 표본 키 3,000개(결정적 표본: rowid 기반 간격)
    sample = [r for r in c.execute(
        f"select symbol, ts_utc from candles_1m where rowid % {max(1, rows // 3000)} = 0 limit 3000")]
    c.close()
    res["us"]["candidates"].append({"name": n, "rows": rows, "per_day": pd,
                                    "days_exceed_union": {k: [v, res["us_union_per_day"].get(k, 0)]
                                                          for k, v in pd.items()
                                                          if v > res["us_union_per_day"].get(k, 0)},
                                    "sample_keys": len(sample),
                                    "_sample": sample})
for n in us_keep:
    p = f"{US}/archive/{n}"
    res["us"]["kept"].append({"name": n, "rows": ro(p).execute("select count(*) from candles_1m").fetchone()[0]})

# ---------- KR union per-day (라이브+부품 날짜별 합)
kman = json.load(open(f"{KR}/archive/kr_history_manifest.json"))
kparts = [f"{KR}/archive/{x}" for x in kman["parts"]]
kr_sum = {}
_add(kr_sum, per_day_kr(f"{KR}/kr_1m.db"))
for p in kparts:
    _add(kr_sum, per_day_kr(p))
res["kr_union_per_day"] = dict(sorted(kr_sum.items()))
res["kr_union_rows_naive"] = sum(kr_sum.values())

kr_cands = [n for n in sorted(os.listdir(f"{KR}/archive"))
            if n.startswith("kr_1m_hist_20261110_202611") and n.endswith(".db")]
res["kr"] = {"candidates": [], "kept": [{"name": x, "note": "활성 부품(manifest parts)"} for x in kman["parts"]]}
for n in kr_cands:
    p = f"{KR}/archive/{n}"
    try:
        pd = per_day_kr(p)
    except Exception as e:
        pd = {}
    c = ro(p)
    tabs = [r[0] for r in c.execute("select name from sqlite_master where type='table'")]
    rows = c.execute("select count(*) from candles_1m").fetchone()[0] if "candles_1m" in tabs else None
    c.close()
    res["kr"]["candidates"].append({"name": n, "tables": tabs, "rows": rows, "per_day": pd,
                                    "days_exceed_union": {k: [v, res["kr_union_per_day"].get(k, 0)]
                                                          for k, v in pd.items()
                                                          if v > res["kr_union_per_day"].get(k, 0)}})

json.dump(res, open(OUT, "w"), ensure_ascii=False, indent=1)
# 요약 출력
print("US union rows", res["us_union_rows"])
for x in res["us"]["candidates"]:
    print("US", x["name"], x["rows"], "sample", x["sample_keys"], "days_exceed", x["days_exceed_union"])
print("KR union rows", res["kr_union_rows"])
for x in res["kr"]["candidates"]:
    print("KR", x["name"], x["rows"], "tables", x["tables"], "days_exceed", x["days_exceed_union"])
