#!/usr/bin/env python3
"""7차 — '거래 없는 분 = 캔들 없음' vs '수집 실패' 구분 (경량판).

표본: HOLD 창에서 DB 봉이 가장 적은 40마켓(저유동 의심) + 가장 많은 20마켓(대조군).
API 호출은 1.2 req/s 이하로 제한(운영 수집기 7/s와 합쳐도 한도 이하). 429는 기록.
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
MIN_W = (WS_E - WS_S) // 60 + 1

_conn = {"c": None}
stats = {"calls": 0, "http_429": 0, "errors": 0}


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
            stats["calls"] += 1
            if r.status == 429:
                stats["http_429"] += 1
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
                stats["errors"] += 1
                return None
            time.sleep(2.0)


def iso(ts):
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


con = sqlite3.connect("file:%s?mode=ro" % OP_DB, uri=True)
con.execute("PRAGMA query_only=1")
db_min = {}
for m, ts in con.execute(
        "SELECT market, CAST(strftime('%s', substr(ts_utc,1,19)) AS INTEGER) FROM candles_1m"):
    ts = int(ts)
    if WS_S <= ts <= WS_E:
        db_min.setdefault(m, set()).add(ts)
allc = dict(con.execute("SELECT market, COUNT(*) FROM candles_1m GROUP BY market"))
last_fetch = dict(con.execute("SELECT market, last_fetched_at FROM fetch_log"))
con.close()
for m in allc:
    db_min.setdefault(m, set())
rank = sorted(allc, key=lambda m: len(db_min.get(m, ())))
sample = rank[:40] + rank[-20:]

t0 = time.monotonic()
rows = []
for n, mk in enumerate(sample):
    seen, to, calls = set(), None, 0
    for _ in range(6):
        q = "/v1/candles/minutes/1?market=%s&count=200" % urllib.parse.quote(mk)
        if to:
            q += "&to=" + urllib.parse.quote(to)
        data = api(q)
        calls += 1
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
        time.sleep(1.2)
    api_set = {t for t in seen if WS_S <= t <= WS_E}
    dbs = db_min.get(mk, set())
    rows.append({"market": mk, "db_minutes": len(dbs), "api_minutes": len(api_set),
                 "both": len(api_set & dbs), "api_only": len(api_set - dbs),
                 "db_only": len(dbs - api_set), "calls": calls,
                 "last_fetched_at": last_fetch.get(mk),
                 "api_range_kst": [datetime.fromtimestamp(min(api_set), KST).strftime("%m-%d %H:%M"),
                                   datetime.fromtimestamp(max(api_set), KST).strftime("%m-%d %H:%M")] if api_set else None})
    time.sleep(0.85)
    if n % 10 == 0:
        print("%d/%d %s db=%d api=%d api_only=%d" % (n, len(sample), mk, len(dbs),
                                                     len(api_set), len(api_set - dbs)), flush=True)

sparse = [r for r in rows if r["market"] in rank[:40]]
dense = [r for r in rows if r["market"] in rank[-20:]]


def agg(g):
    a = sum(r["api_minutes"] for r in g)
    d = sum(r["db_minutes"] for r in g)
    ao = sum(r["api_only"] for r in g)
    do = sum(r["db_only"] for r in g)
    return {"markets": len(g), "api_minutes": a, "db_minutes": d, "both": sum(r["both"] for r in g),
            "api_only": ao, "db_only": do,
            "db_missing_of_api_pct": round(100.0 * ao / a, 3) if a else None,
            "db_extra_of_db_pct": round(100.0 * do / d, 3) if d else None,
            "api_coverage_of_window_pct": round(100.0 * a / (len(g) * MIN_W), 1),
            "db_coverage_of_window_pct": round(100.0 * d / (len(g) * MIN_W), 1)}


res = {"window_kst": [datetime.fromtimestamp(WS_S, KST).strftime("%Y-%m-%d %H:%M"),
                      datetime.fromtimestamp(WS_E, KST).strftime("%Y-%m-%d %H:%M")],
       "window_minutes": MIN_W, "universe_markets": len(allc),
       "sample": len(sample), "api_stats": stats,
       "sparse40": agg(sparse), "dense20": agg(dense), "all": agg(rows),
       "interpretation_keys": {
           "api_only": "API에는 있는데 DB에 없는 분 = 수집 실패",
           "neither": "DB·API 모두 없음 = 거래 0 → 캔들 미생성(정상)"},
       "elapsed_s": round(time.monotonic() - t0, 1), "rows": rows,
       "sample_list": sample}
(OUT / "api_gap.json").write_text(json.dumps(res, ensure_ascii=False), encoding="utf-8")
print(json.dumps({k: res[k] for k in ("api_stats", "sparse40", "dense20", "all", "elapsed_s")},
                 ensure_ascii=False, indent=1))
