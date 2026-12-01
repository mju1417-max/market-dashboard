#!/usr/bin/env python3
"""복구 검증 — API가 실제로 제공한 봉을 DB가 하나도 빠뜨리지 않았는지 직접 대조.

분당 슬롯 결측은 '거래가 없어 봉이 없는 분'(업비트는 체결 없는 분의 1분봉을 만들지 않는다)과
구분되지 않는다. 그래서 복구 판정은 **API 응답 대비**로 한다.

  대상: research/.bench5_20261118/upbit_bench/state (격리 복사본, 시나리오 실행 직후 상태)
  방법: 각 마켓에 count=35 요청 → run_current_minute 이전 봉만 → 복구 창(20/30분) 안의
        API 봉 집합 vs DB 봉 집합 비교. 7req/s.
"""
import http.client
import json
import sqlite3
import statistics
import threading
import time
from datetime import datetime, timedelta
from pathlib import Path

HERE = Path(__file__).resolve().parent
DB = HERE / "upbit_bench/state/upbit_1m.db"
RATE = 7.0
_local = threading.local()


def conn():
    c = getattr(_local, "c", None)
    if c is None:
        c = http.client.HTTPSConnection("api.upbit.com", timeout=15)
        _local.c = c
    return c


def get(path):
    for attempt in range(2):
        try:
            c = conn()
            c.request("GET", path, headers={"Accept": "application/json",
                                            "Accept-Encoding": "identity",
                                            "User-Agent": "UpbitBench5-verify/1.0"})
            r = c.getresponse()
            return r.status, r.read()
        except Exception:
            try:
                conn().close()
            except Exception:
                pass
            _local.c = None
            time.sleep(0.3 * (attempt + 1))
    return None, b""


def main():
    scen = json.loads((HERE / "bench_kill60.json").read_text(encoding="utf-8"))
    rec = scen["passes"][1]
    base = datetime.strptime(rec["run_current_minute_utc"], "%Y-%m-%dT%H:%M:%S")
    window = [(base - timedelta(minutes=k)).strftime("%Y-%m-%dT%H:%M:%S") for k in range(1, 31)]
    wset = set(window)
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True)
    con.execute("PRAGMA query_only=1")
    markets = [r[0] for r in con.execute("SELECT DISTINCT market FROM candles_1m ORDER BY 1")]

    def job(i):
        m = markets[i]
        st, raw = get("/v1/candles/minutes/1?market=%s&count=35" % m)
        if st != 200:
            return {"market": m, "status": st}
        api = {c["candle_date_time_utc"] for c in json.loads(raw.decode())
               if c["candle_date_time_utc"] < rec["run_current_minute_utc"]}
        api_win = api & wset
        return {"market": m, "status": 200, "api_in_window": len(api_win),
                "api_win": sorted(api_win)}

    t0 = time.monotonic()
    rows = []
    for i in range(len(markets)):
        target = t0 + i / RATE
        d = target - time.monotonic()
        if d > 0:
            time.sleep(d)
        rows.append(job(i))
    ok = []
    for r in rows:
        if r.get("status") != 200:
            continue
        have = {x[0] for x in con.execute(
            "SELECT ts_utc FROM candles_1m WHERE market = ? AND ts_utc >= ?",
            (r["market"], window[-1]))}
        missing = [t for t in r["api_win"] if t not in have]
        ok.append({"market": r["market"], "api_in_window": r["api_in_window"],
                   "missing_in_db": len(missing), "missing_samples": missing[:3]})
    con.close()
    miss = [r for r in ok if r["missing_in_db"]]
    out = {
        "base_minute_utc": rec["run_current_minute_utc"],
        "window_minutes": 30,
        "markets_checked": len(ok),
        "api_bars_in_window_total": sum(r["api_in_window"] for r in ok),
        "markets_with_missing": len(miss),
        "missing_bars_total": sum(r["missing_in_db"] for r in miss),
        "missing_samples": miss[:8],
        "elapsed_s": round(time.monotonic() - t0, 1),
    }
    (HERE / "verify_recovery.json").write_text(json.dumps(out, ensure_ascii=False, indent=1),
                                               encoding="utf-8")
    print(json.dumps(out, ensure_ascii=False))


if __name__ == "__main__":
    main()
