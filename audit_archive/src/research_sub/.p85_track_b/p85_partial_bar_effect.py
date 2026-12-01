#!/usr/bin/env python3
"""제85차 트랙B — US 부분봉 정규화 효과 실측 (원본 DB 는 읽기만).

RAW(행=봉) vs NORM(분 키·확정봉 우선) 두 정책으로 같은 구간을 다시 세어
  · 6행 lookback 5분 +5% 신호 수와 가짜 5분(경과 300초 미만) 건수
  · 마지막 관측가 차이
  · 종가봉(16:00 ET) 종목 수
를 비교한다. 어떤 행도 수정하지 않는다.

실행: python3 research/.p85_track_b/p85_partial_bar_effect.py [--days 2]
"""
from __future__ import annotations

import json
import sqlite3
import sys
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path("<WORKSPACE>")
sys.path.insert(0, str(ROOT / "research"))
import us_market_calendar as cal  # noqa: E402

DB = ROOT / "scheduled-actions" / "🇺🇸-미국주식-패턴-분석" / "state" / "us_1m.db"
OUT = ROOT / "research" / ".p85_track_b" / "partial_bar_effect.json"


def main(days=2):
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=60)
    con.execute("PRAGMA query_only=ON")
    last = con.execute("SELECT MAX(ts_utc) FROM candles_1m").fetchone()[0]
    since = last - days * 86400
    cur = con.execute(
        "SELECT symbol, ts_utc, open, high, low, close, volume FROM candles_1m "
        "WHERE ts_utc >= ? ORDER BY symbol, ts_utc", (since,))
    by_sym = defaultdict(list)
    partial_rows = 0
    total = 0
    for sym, ts, o, h, l, c, v in cur:
        total += 1
        if ts % 60:
            partial_rows += 1
        by_sym[sym].append((ts, o, h, l, c, v))
    con.close()

    res = {"window": {"from": since, "to": last, "days": days}, "raw_rows": total,
           "partial_rows": partial_rows, "symbols": len(by_sym)}
    raw_sig = norm_sig = 0
    raw_fake = norm_fake = 0
    span_raw, span_norm = defaultdict(int), defaultdict(int)
    lastprice_diff = []
    dup_minutes = 0

    for sym, rows in by_sym.items():
        # RAW: 행 순서 그대로
        seen_minutes = set()
        for i in range(5, len(rows)):
            span = rows[i][0] - rows[i - 5][0]
            if 240 <= span <= 600 and rows[i - 5][4] >= 1.0 and rows[i][4] >= 1.0:  # close 기준
                if (rows[i][4] / rows[i - 5][4] - 1.0) * 100 >= 5.0:
                    raw_sig += 1
                    span_raw[span] += 1
                    if span < 295:
                        raw_fake += 1
        # NORM: 분 키로 묶고 확정봉 우선
        by_min = {}
        for r in rows:
            m = r[0] - r[0] % 60
            if r[0] % 60 == 0:
                by_min[m] = r
            elif m not in by_min:
                by_min[m] = (m, r[1], r[2], r[3], r[4], r[5])
        mrows = [by_min[k] for k in sorted(by_min)]
        for r in rows:
            m = r[0] - r[0] % 60
            if m in seen_minutes:
                dup_minutes += 1
            seen_minutes.add(m)
        for i in range(5, len(mrows)):
            span = mrows[i][0] - mrows[i - 5][0]
            if 240 <= span <= 600 and mrows[i - 5][4] >= 1.0 and mrows[i][4] >= 1.0:
                if (mrows[i][4] / mrows[i - 5][4] - 1.0) * 100 >= 5.0:
                    norm_sig += 1
                    span_norm[span] += 1
                    if span < 295:
                        norm_fake += 1
        if rows and mrows and rows[-1][0] % 60 and rows[-1][4] != mrows[-1][4]:
            lastprice_diff.append({"symbol": sym, "raw_close": rows[-1][4], "norm_close": mrows[-1][4],
                                   "diff_pct": round((rows[-1][4] / mrows[-1][4] - 1) * 100, 4)})

    res.update({
        "signals_raw": raw_sig, "signals_norm": norm_sig,
        "signals_raw_only": None, "span_raw_lt295": raw_fake, "span_norm_lt295": norm_fake,
        "span_raw_top": dict(sorted(span_raw.items(), key=lambda kv: -kv[1])[:8]),
        "span_norm_top": dict(sorted(span_norm.items(), key=lambda kv: -kv[1])[:8]),
        "duplicate_minute_rows": dup_minutes,
        "last_price_partial_symbols": len(lastprice_diff),
        "last_price_diff_max_pct": max([abs(x["diff_pct"]) for x in lastprice_diff], default=0),
        "last_price_diff_over_0_1": sum(1 for x in lastprice_diff if abs(x["diff_pct"]) > 0.1),
    })
    OUT.write_text(json.dumps(res, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(res, ensure_ascii=False, indent=1))
    print("saved", OUT)


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv) > 1 and sys.argv[1].isdigit() else 2)
