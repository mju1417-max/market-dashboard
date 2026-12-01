#!/usr/bin/env python3
"""7차 — '거래 없는 분 = 캔들 없음' vs '실제 수집 실패' 구분 (읽기 전용 + 공개 API 조회).

방법: 최근 HOLD 창(11-18 23:16~11-19 05:00 KST) 전체 302마켓에 대해 업비트 공개 API
      `/v1/candles/minutes/1`을 `to` 페이징으로 끝까지 받아, DB에 없는 분이 API에도 없는지
      (거래 0 → 캔들 미생성) / API에는 있는지(수집 실패)를 분 단위로 대조한다.
운영 코드·DB 쓰기 없음. 읽기 전용.
"""
import json
import time
import sqlite3
import urllib.parse
import http.client
from datetime import datetime, timezone, timedelta
from pathlib import Path

KST = timezone(timedelta(hours=9))
WS = "<WORKSPACE>"
OP_DB = WS + "/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
OUT = Path(__file__).resolve().parent
WS_S = int(datetime(2026, 11, 18, 23, 16, tzinfo=KST).timestamp())
WS_E = int(datetime(2026, 11, 19, 5, 0, tzinfo=KST).timestamp())

_conn = {"c": None}


def api(path):
    for attempt in (0, 1, 2):
        try:
            c = _conn["c"]
            if c is None:
                c = http.client.HTTPSConnection("api.upbit.com", timeout=12)
                _conn["c"] = c
            c.request("GET", path, headers={"Accept": "application/json",
                                            "Accept-Encoding": "identity",
                                            "User-Agent": "UpbitResearch7/1.0"})
            r = c.getresponse()
            if r.status == 429:
                time.sleep(3.0)
                raise ValueError("HTTP 429")
            if r.status != 200:
                raise ValueError("HTTP %s" % r.status)
            return json.loads(r.read(2_097_153).decode("utf-8"))
        except Exception:
            try:
                if _conn["c"]:
                    _conn["c"].close()
            except Exception:
                pass
            _conn["c"] = None
            if attempt == 2:
                raise
            time.sleep(0.6)


def iso(ts):
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


con = sqlite3.connect("file:%s?mode=ro" % OP_DB, uri=True)
con.execute("PRAGMA query_only=1")
markets = [r[0] for r in con.execute("SELECT DISTINCT market FROM candles_1m ORDER BY market")]
db_min = {m: set() for m in markets}
for m, ts in con.execute(
        "SELECT market, CAST(strftime('%s', substr(ts_utc,1,19)) AS INTEGER) FROM candles_1m"):
    if m in db_min and WS_S <= ts <= WS_E:
        db_min[m].add(int(ts))
last_fetch = dict(con.execute("SELECT market, last_fetched_at FROM fetch_log"))
con.close()

t0 = time.monotonic()
rows = []
tot_api = tot_db = tot_both = tot_api_only = tot_db_only = 0
for n, mk in enumerate(markets):
    seen = set()
    to = None
    for _ in range(5):
        q = "/v1/candles/minutes/1?market=%s&count=200" % urllib.parse.quote(mk)
        if to:
            q += "&to=" + urllib.parse.quote(to)
        try:
            data = api(q)
        except Exception as e:
            data = None
            err = str(e)
        if not data:
            break
        for c in data:
            ts = int(datetime.strptime(c["candle_date_time_utc"][:19],
                                       "%Y-%m-%dT%H:%M:%S").replace(
                tzinfo=timezone.utc).timestamp())
            seen.add(ts)
        earliest = min(int(datetime.strptime(c["candle_date_time_utc"][:19],
                                             "%Y-%m-%dT%H:%M:%S").replace(
            tzinfo=timezone.utc).timestamp()) for c in data)
        if earliest <= WS_S or len(data) < 200:
            break
        to = iso(earliest)
    api_set = {t for t in seen if WS_S <= t <= WS_E}
    db_set = db_min[mk]
    both = api_set & db_set
    api_only = api_set - db_set
    db_only = db_set - api_set
    tot_api += len(api_set)
    tot_db += len(db_set)
    tot_both += len(both)
    tot_api_only += len(api_only)
    tot_db_only += len(db_only)
    rows.append({"market": mk, "api_minutes": len(api_set), "db_minutes": len(db_set),
                 "both": len(both), "api_only": len(api_only), "db_only": len(db_only),
                 "first_api_kst": datetime.fromtimestamp(min(api_set), KST).strftime("%H:%M") if api_set else None,
                 "last_fetched_at": last_fetch.get(mk)})
    # 7 req/s 이하 유지
    time.sleep(0.40)   # 2.5 req/s: 운영 수집기(7/s)와 합쳐도 공개 한도 10/s 이하
    if n % 40 == 0:
        print("%d/%d  api=%d db=%d both=%d api_only=%d db_only=%d  %.0fs" % (
            n, len(markets), tot_api, tot_db, tot_both, tot_api_only, tot_db_only,
            time.monotonic() - t0), flush=True)

minute_window = (WS_E - WS_S) // 60 + 1
active = [r for r in rows if r["api_minutes"] or r["db_minutes"]]
res = {
    "window_kst": {"start": datetime.fromtimestamp(WS_S, KST).strftime("%Y-%m-%d %H:%M"),
                   "end": datetime.fromtimestamp(WS_E, KST).strftime("%Y-%m-%d %H:%M"),
                   "minutes": minute_window},
    "markets": len(markets),
    "api_minutes_total": tot_api, "db_minutes_total": tot_db,
    "both": tot_both, "api_only": tot_api_only, "db_only": tot_db_only,
    "db_missing_of_api_pct": round(100.0 * tot_api_only / tot_api, 3) if tot_api else None,
    "db_extra_of_db_pct": round(100.0 * tot_db_only / tot_db, 3) if tot_db else None,
    "api_coverage_of_expected_pct": round(100.0 * tot_api / (len(markets) * minute_window), 2),
    "db_coverage_of_expected_pct": round(100.0 * tot_db / (len(markets) * minute_window), 2),
    "markets_with_api_only_gt0": sum(1 for r in rows if r["api_only"] > 0),
    "markets_with_api_lt10pct": sum(1 for r in active if r["api_minutes"] < 0.1 * minute_window),
    "top_api_only": sorted(rows, key=lambda r: -r["api_only"])[:20],
    "top_sparse": sorted(active, key=lambda r: r["api_minutes"])[:20],
    "elapsed_s": round(time.monotonic() - t0, 1),
    "rows": rows,
}
(OUT / "api_gap.json").write_text(json.dumps(res, ensure_ascii=False), encoding="utf-8")
print(json.dumps({k: v for k, v in res.items() if k not in ("rows", "top_api_only", "top_sparse")},
                 ensure_ascii=False, indent=1))
