#!/usr/bin/env python3
"""P99 파일럿 A: 업비트 공개 API 배치 효율 실측 (읽기 전용, 주문 없음)."""
import json, time, urllib.request, urllib.error, statistics

BASE = "https://api.upbit.com"
OUT = "<WORKSPACE>/research/.p99_up_micro/probe_api.json"


def get(path, params=None, timeout=20):
    url = BASE + path
    if params:
        q = "&".join(f"{k}={v}" for k, v in params.items())
        url += "?" + q
    req = urllib.request.Request(url, headers={"accept": "application/json"})
    t0 = time.time()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            body = r.read()
            hdrs = {k.lower(): v for k, v in r.headers.items()}
            return {"ok": True, "code": r.status, "sec": round(time.time() - t0, 3),
                    "n": len(json.loads(body)), "bytes": len(body),
                    "remaining": hdrs.get("remaining-req"), "body": body}
    except urllib.error.HTTPError as e:
        body = e.read()
        return {"ok": False, "code": e.code, "sec": round(time.time() - t0, 3),
                "err": body[:300].decode("utf-8", "ignore"),
                "remaining": e.headers.get("Remaining-Req") if e.headers else None}
    except Exception as e:
        return {"ok": False, "code": None, "sec": round(time.time() - t0, 3), "err": repr(e)[:300]}


def main():
    res = {}
    mk = get("/v1/market/all", {"isDetails": "false"})
    markets = [m["market"] for m in json.loads(mk["body"])]
    krw = [m for m in markets if m.startswith("KRW-")]
    btc = [m for m in markets if m.startswith("BTC-")]
    usdt = [m for m in markets if m.startswith("USDT-")]
    res["market_universe"] = {"all": len(markets), "krw": len(krw), "btc": len(btc),
                             "usdt": len(usdt), "market_all_sec": mk["sec"],
                             "market_all_remaining": mk["remaining"]}

    # 1) orderbook 배치 크기 한계 탐색
    batch_tests = []
    for size in (1, 10, 50, 100, 101, 150):
        r = get("/v1/orderbook", {"markets": ",".join(krw[:size])})
        batch_tests.append({"size": size, "ok": r["ok"], "code": r["code"], "sec": r["sec"],
                            "n": r.get("n"), "bytes": r.get("bytes"),
                            "err": r.get("err"), "remaining": r.get("remaining")})
        time.sleep(0.35)
    res["orderbook_batch_limit"] = batch_tests

    # 2) ticker 배치 크기 한계 (상위 N 필터용)
    ticker_tests = []
    for size in (100, 101):
        r = get("/v1/ticker", {"markets": ",".join(krw[:size])})
        ticker_tests.append({"size": size, "ok": r["ok"], "code": r["code"], "sec": r["sec"],
                             "n": r.get("n"), "bytes": r.get("bytes"), "err": r.get("err")})
        time.sleep(0.35)
    res["ticker_batch_limit"] = ticker_tests

    # 3) 전종목(304) orderbook: 100개 배치 4회 연속(간격 없음) 시 소요·rate limit
    t0 = time.time()
    runs = []
    cur = 0
    while cur < len(krw):
        chunk = krw[cur:cur + 100]
        r = get("/v1/orderbook", {"markets": ",".join(chunk)})
        runs.append({"from": cur, "size": len(chunk), "ok": r["ok"], "code": r["code"],
                     "sec": r["sec"], "n": r.get("n"), "bytes": r.get("bytes"),
                     "remaining": r.get("remaining"), "err": r.get("err")})
        cur += 100
    res["orderbook_full_scan_no_delay"] = {
        "markets": len(krw), "requests": len(runs), "total_sec": round(time.time() - t0, 3),
        "bytes_total": sum(x.get("bytes") or 0 for x in runs), "runs": runs}

    # 4) 전종목 ticker 1회전(거래대금 필터 원천)
    t0 = time.time()
    tk = 0
    tk_runs = []
    cur = 0
    while cur < len(krw):
        chunk = krw[cur:cur + 100]
        r = get("/v1/ticker", {"markets": ",".join(chunk)})
        tk_runs.append({"ok": r["ok"], "code": r["code"], "sec": r["sec"], "n": r.get("n")})
        tk += r.get("bytes") or 0
        cur += 100
    res["ticker_full_scan"] = {"markets": len(krw), "requests": len(tk_runs),
                              "total_sec": round(time.time() - t0, 3), "bytes_total": tk,
                              "runs": tk_runs}

    # 5) trades/ticks: count=100, 전종목(304) vs 상위 60 근사
    def ticks_scan(subset, label):
        t0 = time.time()
        out = []
        for m in subset:
            r = get("/v1/trades/ticks", {"market": m, "count": 100})
            out.append({"ok": r["ok"], "code": r["code"], "sec": r["sec"],
                        "n": r.get("n"), "bytes": r.get("bytes"), "err": r.get("err")})
            time.sleep(0.12)  # 보수적 간격
        okc = [x for x in out if x["ok"]]
        return {"label": label, "markets": len(subset), "requests": len(subset),
                "total_sec": round(time.time() - t0, 3),
                "ok": len(okc), "fail": len(subset) - len(okc),
                "bytes_total": sum(x.get("bytes") or 0 for x in okc),
                "secs": [x["sec"] for x in okc],
                "median_sec": round(statistics.median([x["sec"] for x in okc]), 3) if okc else None,
                "errors": [x.get("err") for x in out if not x["ok"]][:5]}

    res["trades_ticks_top60"] = ticks_scan(krw[:60], "top60")
    res["trades_ticks_all"] = ticks_scan(krw, "all")

    # 6) rate limit 헤더 관찰: 짧은 버스트
    burst = []
    for i in range(12):
        r = get("/v1/orderbook", {"markets": "KRW-BTC"})
        burst.append({"i": i, "ok": r["ok"], "code": r["code"], "sec": r["sec"],
                      "remaining": r.get("remaining")})
    res["burst_12_no_delay"] = burst

    with open(OUT, "w") as f:
        json.dump(res, f, ensure_ascii=False, indent=1)
    print(json.dumps({k: (v if k in ("market_universe",) else "...") for k, v in res.items()},
                     ensure_ascii=False, indent=1))
    print("saved", OUT)


if __name__ == "__main__":
    main()
