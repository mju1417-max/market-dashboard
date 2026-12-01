#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/.p73_work/p73_collector_probe.py — 제73차: 업비트 수집기 1분봉 **실 DB** 신선도 독립 확인.

왜 따로 필요한가
  `p73_ops_preflight.py` 의 `--collector-db` 프로브는 `SELECT MAX(ts_utc) FROM candles_1m` 를
  2.5초 시한으로 던진다. 실제 `upbit_1m.db` 의 `candles_1m` 에는 ts_utc 단독 인덱스가 없고
  PK autoindex 가 (market, ts_utc) 선두라 **단독 MAX 는 194만행 전표 스캔**이 된다.
  콜드 페이지캐시에서는 23.3초가 걸려 2.5초 시한을 넘고 `OperationalError: interrupted` →
  `UNVERIFIED` 가 된다(수집이 멈춘 것이 아니다). 그래서 판정과 원인을 분리해 기록한다.

여기서 하는 일(모두 mode=ro·query_only)
  1) 도구와 같은 전표 MAX 를 넉넉한 시한(기본 60초)으로 재측정 → 실측 소요·최신 봉·나이
  2) 시장별 MAX(GROUP BY market, 인덱스 사용 가능) → 시장별 최신 봉/나이
  3) `bar_receipts` 최근 수신 1건(있으면) → 수집기가 실제로 쓰고 있는지
  4) 도구의 2.5초 시한 프로브를 그대로 다시 호출해 verdict 를 병기
"""
from __future__ import annotations

import datetime as dt
import json
import sqlite3
import sys
import time
from pathlib import Path

WS = Path("<WORKSPACE>")
KST = dt.timezone(dt.timedelta(hours=9))
SRC = WS / "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
REP = WS / "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.replica.db"
OUT = WS / "research/.p73_work/p73_collector_probe.json"
sys.path.insert(0, str(WS / "research/.p73_inbox"))
import p73_ops_preflight as P  # noqa: E402


def ro(p):
    c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=30)
    c.execute("pragma query_only=1")
    return c


def main() -> int:
    now = dt.datetime.now(KST)
    out = {"at_kst": now.strftime("%Y-%m-%dT%H:%M:%S+09:00"), "db": str(SRC)}
    out["tool_probe_2_5s"] = P.probe_collector_db(SRC, now=now)

    c = ro(SRC)
    t = time.monotonic()
    mx = c.execute("select max(ts_utc) from candles_1m").fetchone()[0]
    out["table_max_full_scan"] = {
        "max_ts_utc": mx, "sec": round(time.monotonic() - t, 3),
        "note": "ts_utc 단독 인덱스 없음 → (market, ts_utc) PK 선두 불일치로 전표 스캔",
    }
    t = time.monotonic()
    per = c.execute("select market,max(ts_utc),count(*) from candles_1m group by market "
                    "order by 2 desc limit 5").fetchall()
    per_sec = round(time.monotonic() - t, 3)
    rows = []
    for m, ts, n in per:
        d = dt.datetime.strptime(ts, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=dt.timezone.utc)
        rows.append({"market": m, "max_ts_utc": ts, "max_ts_kst": d.astimezone(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
                     "age_s": round((now - d.astimezone(KST)).total_seconds(), 1), "rows": n})
    out["per_market_max"] = {"sec": per_sec, "top": rows}
    out["table_total_rows"] = c.execute("select count(*) from candles_1m").fetchone()[0]
    out["schema_indexes"] = [r[0] for r in c.execute("select name from sqlite_master where type='index'")]
    try:
        out["bar_receipts_last"] = c.execute(
            "select max(received_at) from bar_receipts").fetchone()[0]
    except sqlite3.Error as e:
        out["bar_receipts_last"] = f"ERR {type(e).__name__}"
    c.close()

    if REP.exists():
        try:
            r = ro(REP)
            t = time.monotonic()
            out["replica"] = {"max_ts_utc": r.execute("select max(ts_utc) from candles_1m").fetchone()[0],
                              "sec": round(time.monotonic() - t, 3)}
            r.close()
        except sqlite3.Error as e:
            out["replica"] = {"error": f"{type(e).__name__}: {e}"}

    newest = max(rows, key=lambda x: x["max_ts_utc"])["max_ts_utc"] if rows else None
    if newest:
        d = dt.datetime.strptime(newest, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=dt.timezone.utc)
        age = (now - d.astimezone(KST)).total_seconds()
        out["verified"] = {"verdict": "VERIFIED_FRESH" if -120 <= age <= 900 else "VERIFIED_STALE",
                           "latest_kst": d.astimezone(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
                           "age_s": round(age, 1),
                           "method": "per-market MAX(시장별 인덱스 사용) 최댓값"}
    out["interpretation"] = (
        "도구의 UNVERIFIED 는 2.5초 시한 초과(OperationalError: interrupted)일 수 있고, "
        "그것은 '수집 중단'의 증거가 아니다. 실제 신선도는 시장별 MAX 로 판정한다.")
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
