#!/usr/bin/env python3
"""실시간 피드 지연 프로브(읽기 전용, 외부 GET만) + US 세션별 피드 지연 분해."""
import json
import sqlite3
import time
import urllib.request
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
NOW = datetime.now(KST)
UA = {"User-Agent": "Mozilla/5.0 (read-only-reliability-probe)"}


def get(url):
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=15) as r:
        return json.loads(r.read().decode("utf-8"))


def feed_lag(sym, prepost=False):
    url = ("https://query1.finance.yahoo.com/v8/finance/chart/%s?range=1d&interval=1m%s"
           % (sym, "&includePrePost=true" if prepost else ""))
    d = get(url)
    res = (d.get("chart") or {}).get("result") or []
    if not res:
        return None
    res = res[0]
    ts = [t for t in (res.get("timestamp") or []) if t]
    meta = res.get("meta") or {}
    now_utc = datetime.now(timezone.utc).timestamp()
    complete = [t for t in ts if t < now_utc - 60]
    if not complete:
        return None
    last = datetime.fromtimestamp(max(complete), tz=KST)
    return {
        "symbol": sym,
        "last_complete_bar_kst": last.strftime("%Y-%m-%dT%H:%M"),
        "lag_min": round((NOW - last).total_seconds() / 60.0, 1),
        "bars": len(ts),
        "regularMarketTime": datetime.fromtimestamp(meta["regularMarketTime"], tz=KST).strftime("%H:%M")
        if meta.get("regularMarketTime") else None,
    }


out = {"probe_at_kst": NOW.isoformat(), "us": [], "kr": []}
for s in ["AAPL", "MSFT", "NVDA", "TSLA", "SPY", "AMD", "PLTR", "SOFI", "RIVN", "MSTR"]:
    try:
        out["us"].append(feed_lag(s, prepost=True))
    except Exception as e:
        out["us"].append({"symbol": s, "error": "%s: %s" % (type(e).__name__, e)})
    time.sleep(0.4)
for s in ["005930.KS", "000660.KS", "069500.KS"]:
    try:
        out["kr"].append(feed_lag(s, prepost=False))
    except Exception as e:
        out["kr"].append({"symbol": s, "error": "%s: %s" % (type(e).__name__, e)})
    time.sleep(0.4)

# US 세션별 피드 지연 분해
c = sqlite3.connect("file:scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db?mode=ro", uri=True)
c.execute("PRAGMA query_only=1")


def parse(t):
    return (datetime.fromisoformat(t).replace(tzinfo=KST) if datetime.fromisoformat(t).tzinfo is None else datetime.fromisoformat(t)) if t else None


segs = {"premarket_live(18:00~)": [], "regular_last_night": [], "off_hours_other": []}
pre = NOW.replace(hour=18, minute=0, second=0, microsecond=0)
reg_lo = (NOW - timedelta(days=1)).replace(hour=23, minute=30, second=0, microsecond=0)
reg_hi = NOW.replace(hour=6, minute=0, second=0, microsecond=0)
for sym, ft in c.execute("SELECT symbol, last_fetched_at FROM fetch_log"):
    f = parse(ft)
    if not f:
        continue
    lb = c.execute("SELECT MAX(ts_kst) FROM candles_1m WHERE symbol=?", (sym,)).fetchone()[0]
    if not lb:
        continue
    lag = (f - parse(lb)).total_seconds() / 60.0
    if not (-5 < lag < 600):
        continue
    if f >= pre:
        segs["premarket_live(18:00~)"].append(lag)
    elif reg_lo <= f <= reg_hi:
        segs["regular_last_night"].append(lag)
    else:
        segs["off_hours_other"].append(lag)


def d(v):
    v = sorted(v)
    if not v:
        return None
    n = len(v)
    return {"n": n, "p50": round(v[n // 2], 1), "p90": round(v[int(n * .9)], 1),
            "le5_pct": round(100.0 * sum(1 for x in v if x <= 5) / n, 1),
            "le15_pct": round(100.0 * sum(1 for x in v if x <= 15) / n, 1),
            "le30_pct": round(100.0 * sum(1 for x in v if x <= 30) / n, 1)}


out["us_feed_lag_by_segment"] = {k: d(v) for k, v in segs.items()}
# 풀 안/밖 구분 (us_universe.json)
uni = json.load(open("scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_universe.json"))
pool = set(uni if isinstance(uni, list) else uni.get("symbols") or [])
print(json.dumps(out, ensure_ascii=False, indent=2, default=str))
