#!/usr/bin/env python3
"""P74 P1 — 수집기 DB 최신봉 조회 성능 벤치마크 (읽기 전용).

`SELECT MAX(ts_utc)` vs `SELECT market, MAX(ts_utc) ... GROUP BY market` 를
콜드(새 연결·작은 페이지 캐시)와 웜(같은 연결/재연결) 조건에서 각 5회 측정하고,
두 값이 동일한지(동등성) 확인한다. 업비트 `upbit_1m.db`는 mode=ro + query_only.

출력: research/.p74_work/p74_collector_bench.json
"""
from __future__ import annotations

import json
import sqlite3
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path
from urllib.parse import quote

WS = Path("<WORKSPACE>")
KST = timezone(timedelta(hours=9))
DB = WS / "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
OUT = WS / "research/.p74_work/p74_collector_bench.json"


def connect(cache_kib: int = -2000, timeout: float = 1.0) -> sqlite3.Connection:
    uri = "file:" + quote(str(DB.resolve()), safe="/") + "?mode=ro"
    c = sqlite3.connect(uri, uri=True, timeout=timeout)
    c.execute("PRAGMA query_only=ON")
    c.execute(f"PRAGMA cache_size={cache_kib}")
    return c


def timed(fn):
    t0 = time.monotonic()
    val = fn()
    return round((time.monotonic() - t0) * 1000, 1), val


def main() -> int:
    starts = time.perf_counter()
    now = datetime.now(KST)
    plan = {}
    c = connect()
    for name, sql in (("global_max", "SELECT MAX(ts_utc) FROM candles_1m"),
                      ("group_by", "SELECT market, MAX(ts_utc) FROM candles_1m GROUP BY market")):
        plan[name] = [r[3] for r in c.execute("EXPLAIN QUERY PLAN " + sql)]
    n_rows = c.execute("SELECT count(*) FROM candles_1m").fetchone()[0]
    c.close()

    runs = {"cold": {"global_max": [], "group_by": []}, "warm": {"global_max": [], "group_by": []}}
    values = {"global_max": [], "group_by": []}
    for i in range(5):
        # 콜드: 매 회 새 연결 + 작은 페이지 캐시(운영 프로세스가 처음 여는 상황 근사)
        c = connect(cache_kib=-200, timeout=1.0)
        for name, sql in (("global_max", "SELECT MAX(ts_utc) FROM candles_1m"),
                          ("group_by", "SELECT market, MAX(ts_utc) FROM candles_1m GROUP BY market")):
            ms, val = timed(lambda s=sql: c.execute(s).fetchall())
            runs["cold"][name].append(ms)
            values[name].append(val if name == "group_by" else val[0][0])
        c.close()
        # 웜: 같은 프로세스에서 곧바로 재연결(페이지 캐시 데움)
        c = connect(cache_kib=-2000, timeout=1.0)
        for name, sql in (("global_max", "SELECT MAX(ts_utc) FROM candles_1m"),
                          ("group_by", "SELECT market, MAX(ts_utc) FROM candles_1m GROUP BY market")):
            ms, val = timed(lambda s=sql: c.execute(s).fetchall())
            runs["warm"][name].append(ms)
        c.close()

    g = [v for v in values["global_max"]]
    grp_last = values["group_by"][-1]
    group_max = max(r[1] for r in grp_last)
    equivalent = all(v == group_max for v in g)
    warnings = []
    if max(runs["cold"]["group_by"]) > 2500:
        warnings.append("group_by_cold_exceeded_2500ms_probe_budget")
    if max(runs["cold"]["global_max"]) > 2500:
        warnings.append("global_max_cold_exceeded_2500ms_probe_budget")

    doc = dict(
        generated_at=now.isoformat(timespec="seconds"),
        db=str(DB.relative_to(WS)), db_size_mb=round(DB.stat().st_size / 1e6, 1),
        candles_rows=n_rows, journal_mode="wal",
        query_plan=plan,
        cold_note=("OS 페이지 캐시는 root 없이 비울 수 없어 '콜드'는 새 연결 + cache_size=-200KiB 로 근사했다. "
                   "19:05:22 실제 p74_ops_preflight 실행에서 global 경로가 2.5초 progress-handler 로 중단된 관측이 있다."),
        runs_ms=runs,
        summary={k: dict(min=min(v), median=sorted(v)[len(v)//2], max=max(v),
                         mean=round(sum(v)/len(v), 1)) for k, v in
                 {("cold_global_max"): runs["cold"]["global_max"],
                  ("cold_group_by"): runs["cold"]["group_by"],
                  ("warm_global_max"): runs["warm"]["global_max"],
                  ("warm_group_by"): runs["warm"]["group_by"]}.items()},
        verdict_equivalence=dict(global_max_utc=g[0], group_max_utc=group_max, equivalent=equivalent,
                                 latest_kst=datetime.fromtimestamp(
                                     int(datetime.fromisoformat(
                                         group_max if ('+' in group_max or group_max.endswith('Z'))
                                         else group_max + '+00:00').timestamp()), KST
                                 ).isoformat()),
        warnings=warnings,
        read_only=True,
    )
    OUT.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(dict(summary=doc["summary"], equivalence=doc["verdict_equivalence"],
                          warnings=warnings, plan=plan), ensure_ascii=False, indent=1))
    print("total_s", round(time.perf_counter() - starts, 1), "saved", OUT)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
