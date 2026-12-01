#!/usr/bin/env python3
"""2단계 개선 전/후 요청 비용 실측 (읽기 전용 GET만).

1) 네이버 분봉 API 동시성별 처리량 (보강 47→190 확대 가능성)
2) 야후 한국 1분봉 range=5d vs period1/period2 증분 창
3) 업비트 1분봉 count=200 vs count=5
네트워크 쓰기·상태 변경 없음. 결과는 stdout(JSON)로만.
"""
import json
import statistics as st
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta

KST = timezone(timedelta(hours=9))
UA = "Mozilla/5.0 (Linux; Android 13; SM-S911N) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Mobile Safari/537.36"


def get(url, timeout=10, ua=UA):
    req = urllib.request.Request(url, headers={"Accept": "application/json", "User-Agent": ua})
    t0 = time.monotonic()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read(2_097_152)
        return time.monotonic() - t0, raw, None
    except urllib.error.HTTPError as he:
        return time.monotonic() - t0, b"", "HTTP %s" % he.code
    except Exception as exc:
        return time.monotonic() - t0, b"", type(exc).__name__


def naver_universe(pages=3):
    """거래대금 상위 후보 코드(측정용 표본)."""
    codes = []
    tasks = [("KOSPI", p) for p in range(1, pages + 1)] + [("KOSDAQ", p) for p in range(1, pages + 1)]
    def one(a):
        mkt, page = a
        dt, raw, err = get("https://m.stock.naver.com/api/stocks/marketValue/%s?page=%d&pageSize=100" % (mkt, page))
        if err:
            return []
        try:
            data = json.loads(raw.decode("utf-8"))
        except Exception:
            return []
        out = []
        for s in data.get("stocks") or []:
            c = str(s.get("itemCode") or "")
            if len(c) == 6 and c.isdigit():
                out.append((c, s.get("stockName")))
        return out
    with ThreadPoolExecutor(max_workers=6) as ex:
        for chunk in ex.map(one, tasks):
            codes.extend(chunk)
    seen, out = set(), []
    for c, n in codes:
        if c not in seen:
            seen.add(c)
            out.append(c)
    return out


def naver_batch(codes, workers, timeout=6):
    def one(c):
        return get("https://api.stock.naver.com/chart/domestic/item/%s/minute?timeframe=minute" % c,
                   timeout=timeout)
    t0 = time.monotonic()
    lat, errs = [], {}
    with ThreadPoolExecutor(max_workers=workers) as ex:
        for dt, raw, err in ex.map(one, codes):
            lat.append(dt)
            if err:
                errs[err] = errs.get(err, 0) + 1
            elif not raw.startswith(b"["):
                errs["bad_body"] = errs.get("bad_body", 0) + 1
    el = time.monotonic() - t0
    lat.sort()
    n = len(lat)
    return {
        "symbols": n, "workers": workers, "seconds": round(el, 2),
        "ok": n - sum(errs.values()), "errors": errs,
        "per_sec": round(n / el, 1),
        "lat_p50": round(lat[n // 2], 2), "lat_p90": round(lat[int(n * 0.9)], 2),
        "lat_max": round(lat[-1], 2),
    }


def yahoo_test(symbols, db_last):
    """range=5d vs period 창. db_last: {ysym: last_ts_epoch}."""
    now_ep = int(datetime.now(timezone.utc).replace(second=0, microsecond=0).timestamp())
    rows = {"range5d": [], "window": [], "range5d_bytes": [], "window_bytes": []}
    for sym in symbols:
        dt, raw, err = get("https://query1.finance.yahoo.com/v8/finance/chart/%s?range=5d&interval=1m" % sym, timeout=10)
        rows["range5d"].append(dt)
        rows["range5d_bytes"].append(len(raw))
        if err:
            rows.setdefault("err", {}).setdefault(err, 0)
            rows["err"][err] = rows["err"][err] + 1 if isinstance(rows.get("err"), dict) else 1
        last = db_last.get(sym)
        if last:
            p1 = max(int(last) - 120, now_ep - 21600)
            dt2, raw2, err2 = get(
                "https://query1.finance.yahoo.com/v8/finance/chart/%s?interval=1m&period1=%d&period2=%d"
                % (sym, p1, now_ep), timeout=10)
            rows["window"].append(dt2)
            rows["window_bytes"].append(len(raw2))
        time.sleep(0.35)
    def s(v):
        v = sorted(v)
        return {"n": len(v), "p50": round(v[len(v) // 2], 3), "mean": round(st.mean(v), 3),
                "max": round(v[-1], 3)} if v else {}
    return {
        "range5d": s(rows["range5d"]), "window": s(rows["window"]),
        "range5d_bytes_p50": sorted(rows["range5d_bytes"])[len(rows["range5d_bytes"]) // 2] if rows["range5d_bytes"] else 0,
        "window_bytes_p50": sorted(rows["window_bytes"])[len(rows["window_bytes"]) // 2] if rows["window_bytes"] else 0,
    }


def upbit_test(markets):
    out = {"count200": [], "count5": [], "bytes200": [], "bytes5": []}
    for m in markets:
        dt, raw, err = get("https://api.upbit.com/v1/candles/minutes/1?market=%s&count=200" % m, timeout=12,
                           ua="UpbitPaperCheck/2.0")
        out["count200"].append(dt)
        out["bytes200"].append(len(raw))
        dt2, raw2, err2 = get("https://api.upbit.com/v1/candles/minutes/1?market=%s&count=5" % m, timeout=12,
                              ua="UpbitPaperCheck/2.0")
        out["count5"].append(dt2)
        out["bytes5"].append(len(raw2))
        time.sleep(0.15)
    def s(v):
        v = sorted(v)
        return {"n": len(v), "p50": round(v[len(v) // 2], 3), "mean": round(st.mean(v), 3), "max": round(v[-1], 3)}
    return {"count200": s(out["count200"]), "count5": s(out["count5"]),
            "bytes200_p50": sorted(out["bytes200"])[len(out["bytes200"]) // 2],
            "bytes5_p50": sorted(out["bytes5"])[len(out["bytes5"]) // 2]}


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "all"
    res = {}
    if mode in ("all", "naver"):
        codes = naver_universe(3)
        res["naver_pool"] = len(codes)
        res["naver"] = [naver_batch(codes[:160], w) for w in (8, 16, 24)]
    if mode in ("all", "yahoo"):
        import sqlite3
        db = "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db"
        conn = sqlite3.connect("file:%s?mode=ro" % db, uri=True)
        conn.execute("PRAGMA query_only=1")
        known = [r[0] for r in conn.execute(
            "SELECT symbol FROM fetch_log WHERE candles_saved>0 ORDER BY last_fetched_at DESC LIMIT 24")]
        last = {s: conn.execute("SELECT MAX(ts_utc) FROM candles_1m WHERE symbol=?", (s,)).fetchone()[0]
                for s in known}
        conn.close()
        res["yahoo_symbols"] = len(known)
        res["yahoo"] = yahoo_test(known[:12], last)
        res["yahoo_last_age_min"] = {s: round((time.time() - last[s]) / 60, 1) for s in known[:12]}
    if mode in ("all", "upbit"):
        dt, raw, err = get("https://api.upbit.com/v1/market/all?isDetails=true", timeout=12, ua="UpbitPaperCheck/2.0")
        markets = [m["market"] for m in json.loads(raw.decode()) if m["market"].startswith("KRW-")]
        res["upbit_markets"] = len(markets)
        res["upbit"] = upbit_test(markets[10:18])
    print(json.dumps(res, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
