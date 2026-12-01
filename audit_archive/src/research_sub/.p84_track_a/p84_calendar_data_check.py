#!/usr/bin/env python3
"""달력 분류를 실제 저장 봉에 적용해 검증 (11-23 ET 세션).
정규장 종료 바(16:00 ET)와 장외(에프터) 데이터의 분류가 맞는지, 프리/정규/에프터 봉 수가
세션 정의(프리 5.5h·정규 6.5h·에프터 4h)와 맞는지 본다. 읽기 전용.
"""
import json, os, sqlite3, sys
from collections import Counter
from datetime import datetime, timezone, timedelta

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from us_market_calendar import classify, session_bounds, KST, ET

FULL = "<WORKSPACE>/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/archive/us_1m_full_20261124T143553.db"
OUT = "<WORKSPACE>/research/.p84_track_a/calendar_partial"
os.makedirs(OUT, exist_ok=True)

c = sqlite3.connect(f"file:{FULL}?mode=ro", uri=True)
c.execute("pragma temp_store=memory")
# 11-23 ET 세션 전체(04:00~20:00 ET) 봉만 — 분 키로 정규화
b = session_bounds(datetime(2026, 11, 23).date())
rows = list(c.execute("""select ts_utc/60*60 m, count(*) n, sum(volume) v
    from candles_1m where ts_utc between ? and ? group by m order by m""", (b["pre_open"], b["extended_close"])))
kinds = Counter()
per_kind_minutes = Counter()
close_bar = None
for m, n, v in rows:
    k = classify(m)
    kinds[k["kind"]] += 1
    per_kind_minutes[k["kind"]] += 1
    if k["is_close_bar"]:
        close_bar = {"minute_utc": m, "kst": k["kst"], "symbols": n, "volume": v}
# 부분봉이 섞인 분 수
partial = c.execute("""select count(*) from (select distinct symbol, ts_utc/60 from candles_1m
    where ts_utc between ? and ? and ts_utc%60<>0)""", (b["pre_open"], b["extended_close"])).fetchone()[0]
dupmin = c.execute("""select count(*) from (select symbol, ts_utc/60 m, count(*) n from candles_1m
    where ts_utc between ? and ? group by symbol, ts_utc/60 having n>1)""", (b["pre_open"], b["extended_close"])).fetchone()[0]
out = {"kind": "p84_calendar_data_check", "at": datetime.now(KST).isoformat(), "date_et": "2026-11-23",
       "session": b, "minutes_by_kind": dict(per_kind_minutes),
       "expected_minutes": {"pre": 330, "regular": 391, "after": 240},
       "close_bar": close_bar,
       "minutes_with_partial_only": partial, "minutes_with_two_rows": dupmin,
       "note": "정규장 09:30~16:00 은 390분이지만 16:00 종가봉이 별도로 있어 391분이 된다."}
p = f"{OUT}/calendar_data_{datetime.now(KST).strftime('%Y%m%dT%H%M%S')}.json"
json.dump(out, open(p, "w"), ensure_ascii=False, indent=1)
print(json.dumps(out, ensure_ascii=False, indent=1))
print("WROTE", p)
