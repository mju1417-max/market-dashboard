#!/usr/bin/env python3
"""P99 파일럿 A-2: 전종목 단일 호출 한계, 체결틱 커버리지, 동시성+레이트리밋 하 실측."""
import json, time, urllib.request, urllib.error, threading, statistics
from concurrent.futures import ThreadPoolExecutor

BASE = "https://api.upbit.com"
OUT = "<WORKSPACE>/research/.p99_up_micro/probe_api2.json"
RPS = 8.0  # 보수적 상한 (헤더 기준 group당 10/s)


def get(path, params=None, timeout=20):
    url = BASE + path
    if params:
        url += "?" + "&".join(f"{k}={v}" for k, v in params.items())
    req = urllib.request.Request(url, headers={"accept": "application/json"})
    t0 = time.time()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            body = r.read()
            hdrs = {k.lower(): v for k, v in r.headers.items()}
            return {"ok": True, "code": r.status, "sec": time.time() - t0,
                    "remaining": hdrs.get("remaining-req"), "bytes": len(body), "body": body}
    except urllib.error.HTTPError as e:
        return {"ok": False, "code": e.code, "sec": time.time() - t0,
                "remaining": e.headers.get("Remaining-Req") if e.headers else None,
                "err": e.read()[:200].decode("utf-8", "ignore")}
    except Exception as e:
        return {"ok": False, "code": None, "sec": time.time() - t0, "err": repr(e)[:200]}


class Bucket:
    def __init__(self, rps):
        self.rps, self.lock, self.next_t = rps, threading.Lock(), time.time()

    def take(self):
        with self.lock:
            now = time.time()
            t = max(now, self.next_t)
            self.next_t = t + 1.0 / self.rps
            wait = t - now
        if wait > 0:
            time.sleep(wait)


def main():
    res = {}
    krw = [m["market"] for m in json.loads(get("/v1/market/all").get("body") or b"[]") ]
    krw = [m for m in krw if m.startswith("KRW-")]
    res["krw_markets"] = len(krw)

    # 1) orderbook 302개 단일 요청 가능 여부
    r = get("/v1/orderbook", {"markets": ",".join(krw)})
    res["orderbook_single_call_all"] = {"ok": r["ok"], "code": r["code"], "sec": round(r["sec"], 3),
                                        "n": len(json.loads(r["body"])) if r["ok"] else None,
                                        "bytes": r.get("bytes"), "err": r.get("err"),
                                        "remaining": r.get("remaining")}
    time.sleep(0.5)

    # 2) orderbook 동시 4워커 전종목 (배치 100)
    def ob_chunk(chunk):
        return get("/v1/orderbook", {"markets": ",".join(chunk)})
    chunks = [krw[i:i + 100] for i in range(0, len(krw), 100)]
    t0 = time.time()
    with ThreadPoolExecutor(4) as ex:
        obr = list(ex.map(ob_chunk, chunks))
    res["orderbook_parallel4"] = {"requests": len(obr), "elapsed_sec": round(time.time() - t0, 3),
                                  "ok": sum(1 for x in obr if x["ok"]),
                                  "bytes": sum(x.get("bytes") or 0 for x in obr)}

    # 3) 체결틱 전종목: 동시 8 + 8rps 버킷
    bucket = Bucket(RPS)
    t0 = time.time()

    def tick_job(m):
        bucket.take()
        r = get("/v1/trades/ticks", {"market": m, "count": 100})
        if not r["ok"]:
            return {"market": m, "ok": False, "err": r.get("err"), "remaining": r.get("remaining")}
        arr = json.loads(r["body"])
        # 최신→과거 정렬
        ts = [x["timestamp"] for x in arr]
        last = ts[0] if ts else None
        oldest = ts[-1] if ts else None
        span = (last - oldest) / 1000.0 if ts else None
        now_ms = time.time() * 1000
        in60 = [x for x in arr if now_ms - x["timestamp"] <= 60_000]
        bv60 = sum(x["trade_volume"] for x in in60 if x["ask_bid"] == "BID")
        sv60 = sum(x["trade_volume"] for x in in60 if x["ask_bid"] == "ASK")
        return {"market": m, "ok": True, "n": len(arr), "span_sec": round(span, 1) if span else None,
                "lag_sec": round((now_ms - last) / 1000.0, 1) if last else None,
                "n60": len(in60), "buy_krw60": bv60 * (arr[0]["trade_price"] if arr else 0),
                "sell_krw60": sv60 * (arr[0]["trade_price"] if arr else 0),
                "remaining": r["remaining"], "bytes": r["bytes"], "sec": round(r["sec"], 3)}

    with ThreadPoolExecutor(8) as ex:
        tickres = list(ex.map(tick_job, krw))
    elapsed = time.time() - t0
    okr = [x for x in tickres if x["ok"]]
    spans = sorted([x["span_sec"] for x in okr if x["span_sec"] is not None])
    trunc60 = [x["market"] for x in okr if (x["span_sec"] or 0) < 60]
    res["ticks_all_parallel8"] = {
        "markets": len(krw), "ok": len(okr), "fail": len(krw) - len(okr),
        "elapsed_sec": round(elapsed, 3), "eff_rps": round(len(krw) / elapsed, 2),
        "bytes_total": sum(x.get("bytes") or 0 for x in okr),
        "span_sec_p10": spans[int(len(spans) * .1)] if spans else None,
        "span_sec_median": statistics.median(spans) if spans else None,
        "span_sec_p90": spans[int(len(spans) * .9)] if spans else None,
        "span_sec_min": spans[0] if spans else None,
        "span_sec_max": spans[-1] if spans else None,
        "markets_span_under_60s": len(trunc60),
        "under60_sample": trunc60[:10],
        "errors": [x.get("err") for x in tickres if not x["ok"]][:5],
        "sample_remaining": [x.get("remaining") for x in okr[:5]],
        "per_market": okr,
    }

    # 4) count=500 확장 시 커버리지 (span<60s 종목 재확인)
    probe = (trunc60[:5] or krw[:5])
    ext = []
    for m in probe:
        bucket.take()
        r = get("/v1/trades/ticks", {"market": m, "count": 500})
        if r["ok"]:
            arr = json.loads(r["body"])
            ts = [x["timestamp"] for x in arr]
            ext.append({"market": m, "n": len(arr),
                        "span_sec": round((ts[0] - ts[-1]) / 1000.0, 1) if ts else None})
    res["ticks_count500_probe"] = ext

    with open(OUT, "w") as f:
        json.dump(res, f, ensure_ascii=False, indent=1)
    slim = {k: v for k, v in res.items() if k != "ticks_all_parallel8"}
    slim["ticks_all_parallel8"] = {k: v for k, v in res["ticks_all_parallel8"].items()
                                   if k != "per_market"}
    print(json.dumps(slim, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
