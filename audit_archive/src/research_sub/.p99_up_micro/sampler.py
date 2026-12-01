#!/usr/bin/env python3
"""P99 파일럿 C: 실시간 스냅숏 3회(0/6/12분) — 호가·체결강도 특징 + 기존 1분봉 특징 대조용 원자료."""
import json, time, sqlite3, urllib.request, urllib.error, threading, datetime as dt
from concurrent.futures import ThreadPoolExecutor

BASE = "https://api.upbit.com"
OUT = "<WORKSPACE>/research/.p99_up_micro/snapshots.json"
RPS = 8.0
DB = "<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
KST = dt.timezone(dt.timedelta(hours=9))


def get(path, params=None, timeout=20):
    url = BASE + path
    if params:
        url += "?" + "&".join(f"{k}={v}" for k, v in params.items())
    req = urllib.request.Request(url, headers={"accept": "application/json"})
    key = "orderbook" if "orderbook" in path else "ticks"
    for attempt in range(3):
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                raw = r.read()
                BCOUNT[key] = BCOUNT.get(key, 0) + len(raw)
                return json.loads(raw)
        except Exception as e:
            if attempt == 2:
                return {"__err__": repr(e)[:200]}
            time.sleep(1.0)


BCOUNT = {}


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


def orderbook_features(markets):
    """단일 호출(전종목) → 시장별 호가 특징."""
    ob = get("/v1/orderbook", {"markets": ",".join(markets)})
    if isinstance(ob, dict) and "__err__" in ob:
        return {"__err__": ob["__err__"]}, None
    ts = max(x["timestamp"] for x in ob) / 1000.0
    out = {}
    for x in ob:
        u = x["orderbook_units"]
        b5 = sum(d["bid_size"] for d in u[:5])
        a5 = sum(d["ask_size"] for d in u[:5])
        ball = x.get("total_bid_size") or sum(d["bid_size"] for d in u)
        aall = x.get("total_ask_size") or sum(d["ask_size"] for d in u)
        b1, a1 = u[0]["bid_price"], u[0]["ask_price"]
        mid = (b1 + a1) / 2.0
        out[x["market"]] = {
            "bar_top5": b5 / a5 if a5 > 0 else None,
            "bar_all": ball / aall if aall > 0 else None,
            "spread_bps": (a1 - b1) / mid * 1e4 if mid > 0 else None,
            "bid_depth_krw5": sum(d["bid_price"] * d["bid_size"] for d in u[:5]),
            "ask_depth_krw5": sum(d["ask_price"] * d["ask_size"] for d in u[:5]),
            "bid_conc5": b5 / ball if ball > 0 else None,
            "ask_conc5": a5 / aall if aall > 0 else None,
            "best_bid": b1, "best_ask": a1,
            "n_units": len(u),
        }
    return out, ts


def tick_features(markets, anchor_ms=None):
    bucket = Bucket(RPS)
    anchor_ms = anchor_ms or time.time() * 1000

    def job(m):
        bucket.take()
        arr = get("/v1/trades/ticks", {"market": m, "count": 200})
        if isinstance(arr, dict) and "__err__" in arr:
            return m, {"__err__": arr["__err__"]}
        if not isinstance(arr, list) or not arr:
            return m, {}
        last_ms = arr[0]["timestamp"]
        price = arr[0]["trade_price"]
        r = {"last_ms": last_ms, "last_price": price, "n_ticks": len(arr),
             "lag_sec": round((anchor_ms - last_ms) / 1000.0, 1),
             "oldest_lag_sec": round((anchor_ms - arr[-1]["timestamp"]) / 1000.0, 1)}
        for w, key in ((60, "60s"), (300, "300s"), (900, "900s")):
            # 스냅숏 시각(anchor) 기준 창. 무거래 종목은 0건이 된다.
            sel = [t for t in arr if anchor_ms - t["timestamp"] <= w * 1000]
            bv = sum(t["trade_volume"] for t in sel if t["ask_bid"] == "BID")
            sv = sum(t["trade_volume"] for t in sel if t["ask_bid"] == "ASK")
            bkrw = sum(t["trade_volume"] * t["trade_price"] for t in sel if t["ask_bid"] == "BID")
            skrw = sum(t["trade_volume"] * t["trade_price"] for t in sel if t["ask_bid"] == "ASK")
            r[f"n_{key}"] = len(sel)
            r[f"buy_krw_{key}"] = bkrw
            r[f"sell_krw_{key}"] = skrw
            r[f"trade_krw_{key}"] = bkrw + skrw
            r[f"buy_ratio_{key}"] = (bkrw / (bkrw + skrw)) if (bkrw + skrw) > 0 else None
            r[f"net_buy_krw_{key}"] = bkrw - skrw
            # VWAP(매수/매도) 대비 현재가: 체결 압력의 가격 방향
            if bv + sv > 0:
                r[f"vwap_{key}"] = (sum(t["trade_volume"] * t["trade_price"] for t in sel) /
                                    (bv + sv))
        return m, r

    with ThreadPoolExecutor(8) as ex:
        return dict(ex.map(job, markets))


def snapshot(tag):
    t0 = time.time()
    anchor_ms = t0 * 1000
    markets = [x["market"] for x in get("/v1/market/all") if x["market"].startswith("KRW-")]
    ob, ob_ts = orderbook_features(markets)
    tf = tick_features(markets, anchor_ms)
    rec = {"tag": tag, "t_start_epoch": round(t0, 1),
           "t_done": round(time.time(), 1),
           "t_kst": dt.datetime.fromtimestamp(time.time(), KST).isoformat(timespec="seconds"),
           "orderbook_ts": ob_ts, "n_markets": len(markets),
           "bytes": dict(BCOUNT),
           "elapsed_sec": round(time.time() - t0, 1), "orderbook": ob, "ticks": tf}
    BCOUNT.clear()
    with open(OUT.replace(".json", f"_{tag}.json"), "w") as f:
        json.dump(rec, f, ensure_ascii=False)
    print(f"[{tag}] {rec['t_kst']} markets={len(markets)} elapsed={rec['elapsed_sec']}s", flush=True)
    return rec


def main():
    import sys
    tag = sys.argv[1] if len(sys.argv) > 1 else "s0"
    snapshot(tag)
    # 기존 스냅숏을 모아 snapshots.json 갱신
    snaps = []
    import glob
    for p in glob.glob(OUT.replace(".json", "_s*.json")):
        try:
            snaps.append(json.load(open(p)))
        except Exception:
            pass
    snaps.sort(key=lambda x: x["t_start_epoch"])
    with open(OUT, "w") as f:
        json.dump(snaps, f, ensure_ascii=False)
    print("snapshots now:", [s["tag"] for s in snaps], flush=True)


if __name__ == "__main__":
    main()
