#!/usr/bin/env python3
"""제85차 트랙B — 실데이터로 달력 구간 대조 (정규장·종가·장외).

라이브 US DB의 봉 시각을 America/New_York 달력으로 분류해 ET 세션별로 집계한다.
읽기 전용(mode=ro)이며 아무것도 쓰지 않는다.

실행: python3 research/.p85_track_b/p85_calendar_data_check.py
"""
from __future__ import annotations

import json
import sqlite3
import sys
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path("<WORKSPACE>")
sys.path.insert(0, str(ROOT / "research"))
import us_market_calendar as cal  # noqa: E402

DB = ROOT / "scheduled-actions" / "🇺🇸-미국주식-패턴-분석" / "state" / "us_1m.db"


def main():
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=60)
    rows = con.execute(
        "SELECT ts_utc, COUNT(DISTINCT symbol) FROM candles_1m "
        "WHERE ts_utc >= ? GROUP BY ts_utc", (1795000000,)).fetchall()
    con.close()
    per_day = defaultdict(Counter)
    per_day_minutes = defaultdict(set)
    per_day_syms = defaultdict(dict)
    for ts, nsym in rows:
        c = cal.classify(ts)
        per_day[c["date_et"]][c["kind"]] += 1
        if c["aligned"]:
            per_day_minutes[c["date_et"]].add((c["minute_ts_utc"], c["kind"]))
        per_day_syms[c["date_et"]][c["minute_ts_utc"]] = nsym
    out = {}
    for d in sorted(per_day):
        kinds = per_day[d]
        mins = per_day_minutes[d]
        by_kind = Counter(k for _, k in mins)
        b = cal.session_bounds(__import__("datetime").date.fromisoformat(d))
        close_ts = b["regular_close"]
        entry = {
            "date_et": d,
            "trading_day": b["trading_day"],
            "early_close": b["early_close"],
            "bars": dict(kinds),
            "distinct_minutes": dict(by_kind),
            "regular_minutes": by_kind.get("regular", 0),
            "close_bar_symbols": per_day_syms[d].get(close_ts),
            "first_minute": min(mins)[0] if mins else None,
            "last_minute": max(mins)[0] if mins else None,
            "first_et": __import__("datetime").datetime.fromtimestamp(min(mins)[0], tz=cal.ET).strftime("%H:%M") if mins else None,
            "last_et": __import__("datetime").datetime.fromtimestamp(max(mins)[0], tz=cal.ET).strftime("%H:%M") if mins else None,
        }
        out[d] = entry
        print(d, "trading_day=%s early=%s" % (b["trading_day"], b["early_close"]),
              "bars=%s" % dict(kinds), "distinct_minutes=%s" % dict(by_kind),
              "close_bar_syms=%s" % entry["close_bar_symbols"],
              "range_ET=%s~%s" % (entry["first_et"], entry["last_et"]))
    p = ROOT / "research" / ".p85_track_b" / "calendar_data_check.json"
    p.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print("saved", p)


if __name__ == "__main__":
    main()
