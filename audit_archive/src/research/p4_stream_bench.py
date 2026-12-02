#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P4-B — 호가 스트리밍 대안 실측 벤치 (2026-12-02).

무엇을 재나
  ① **원본 미저장 메모리 집계 스트리밍**: WebSocket orderbook 을 받아 메모리에서 5분 집계만 만들고
     원본 메시지는 버린다 → 수신율(msg/s)·대역(MB/s)·메시지당 CPU·상주 메모리(RSS)·집계 지연.
  ② **선별 감시 종목 스트리밍**: 같은 집계를 상위 N종목만 구독 → 저장량·수신율 비교.
  ③ REST 폴링(현행)과의 정량 비교: 일 저장량·지연·해상도·상주 실행 가능성.

경계
  · 업비트 공개 WS 읽기만 한다. 주문·계정 API 없음. 수집 액션·예산·실거래 무수정.
  · 결과는 research/.p234/stage_p4.json 에 병합 저장된다.

사용
  python3 research/p4_stream_bench.py --seconds 20 --markets 60
  python3 research/p4_stream_bench.py --seconds 6 --markets 0     # 0 = 전 종목(301)
"""
from __future__ import annotations

import argparse
import json
import os
import resource
import sys
import time
from collections import defaultdict, deque

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p234_common as C

WS_URL = "wss://api.upbit.com/websocket/v1"
OUT = os.path.join(C.STAGE, "stage_p4_stream.json")
LEVELS = 5


def top_markets(n):
    """최근 1시간 거래대금 상위 n 종목(없으면 전체)."""
    conn, _ = C.ro("upbit_1m")
    rows = conn.execute(
        "select market, sum(trade_price) tv from candles_1m"
        " where ts_utc >= strftime('%Y-%m-%dT%H:%M:%S', ?, 'unixepoch') group by market"
        " order by tv desc", (int(time.time()) - 3600,)).fetchall()
    conn.close()
    return [r[0] for r in rows]


class Agg:
    """원본을 저장하지 않는 메모리 집계기 — 시장별 최근 K스냅숏 + 5분 누적."""

    def __init__(self, keep=4, bucket=300):
        self.keep = keep
        self.bucket = bucket
        self.ring = defaultdict(lambda: deque(maxlen=keep))
        self.acc = {}          # market -> [bucket_ts, n, sum_imb, sum_spread, last_imb, last_depth]

    def on_message(self, m):
        mk = m.get("code")
        if not mk:
            return 0
        units = m.get("orderbook_units") or []
        if not units:
            return 0
        bid = sum(u["bid_size"] * u["bid_price"] for u in units[:LEVELS])
        ask = sum(u["ask_size"] * u["ask_price"] for u in units[:LEVELS])
        imb = (bid - ask) / max(bid + ask, 1e-9) * 1e4
        sp = (units[0]["ask_price"] - units[0]["bid_price"]) / max(units[0]["bid_price"], 1e-9) * 1e4
        ts = m.get("timestamp", 0) / 1000.0
        self.ring[mk].append((ts, imb, sp, bid + ask))
        b = int(ts // self.bucket) * self.bucket
        a = self.acc.get(mk)
        if a is None or a[0] != b:
            self.acc[mk] = [b, 1, imb, sp, imb, bid + ask]
        else:
            a[1] += 1
            a[2] += imb
            a[3] += sp
            a[4] = imb
            a[5] = bid + ask
        return 1

    def flush(self):
        """5분 버킷 집계 → 저장 행(원본 대신 이것만 남긴다)."""
        rows = []
        for mk, (b, n, si, ss, li, ld) in self.acc.items():
            pre = list(self.ring[mk])
            d_imb = li - pre[0][1] if len(pre) > 1 else 0.0
            rows.append(dict(market=mk, bucket_ts=int(b), n_snap=int(n), imb_mean_bp=round(si / max(n, 1), 1),
                             imb_last_bp=round(li, 1), spread_mean_bp=round(ss / max(n, 1), 1),
                             depth_krw_last=round(ld, 1), imb_change_bp=round(d_imb, 1)))
        return rows


def run(seconds=20, markets=60):
    from websockets.sync.client import connect
    all_mk = top_markets(markets or 400)
    codes = all_mk[:markets] if markets else all_mk
    req = [{"ticket": "p4bench-%d" % int(time.time())},
           {"type": "orderbook", "codes": codes}, {"format": "DEFAULT"}]
    agg = Agg()
    n_msg = n_ok = 0
    n_bytes = 0
    cpu0 = time.process_time()
    rss0 = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    lat = []
    t_conn = None
    err = None
    try:
        with connect(WS_URL, open_timeout=10, close_timeout=2, max_size=16 << 20) as ws:
            t_conn = time.time()
            ws.send(json.dumps(req))
            deadline = t_conn + seconds
            while True:
                left = deadline - time.time()
                if left <= 0:
                    break
                try:
                    raw = ws.recv(timeout=min(2.0, max(left, 0.05)))
                except Exception:
                    break
                t1 = time.perf_counter()
                n_msg += 1
                n_bytes += len(raw)
                m = json.loads(raw)
                n_ok += agg.on_message(m)
                lat.append(time.perf_counter() - t1)
    except Exception as exc:                     # 네트워크 실패도 기록한다(0 으로 채우지 않는다)
        err = "%s: %s" % (type(exc).__name__, exc)
    wall = time.time() - t_conn if t_conn else 0.0
    cpu = time.process_time() - cpu0
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    rows = agg.flush()
    out_bytes = len(json.dumps(rows, ensure_ascii=False).encode())
    day_rows = len(codes) * 288
    res = {
        "mode": "all_markets" if not markets else "selected_%d" % markets,
        "markets": len(codes), "requested": markets or "all",
        "seconds": round(wall, 2), "error": err,
        "messages": n_msg, "orderbook_messages_used": n_ok,
        "msgs_per_s": round(n_msg / wall, 1) if wall else None,
        "mb_per_s": round(n_bytes / wall / 1e6, 3) if wall else None,
        "bytes_per_msg": round(n_bytes / max(n_msg, 1), 1),
        "avg_parse_ms": round(float(sum(lat) / len(lat) * 1000), 3) if lat else None,
        "p95_parse_ms": round(float(sorted(lat)[int(len(lat) * 0.95)] * 1000), 3) if len(lat) > 20 else None,
        "cpu_s": round(cpu, 3), "cpu_per_msg_ms": round(cpu / max(n_msg, 1) * 1000, 4),
        "rss_peak_kb": rss, "rss_delta_kb": rss - rss0,
        "state_bytes_estimate": len(agg.ring) * agg.keep * LEVELS * 2 * 8 + len(agg.acc) * 64,
        "aggregate_rows_5min": len(rows),
        "aggregate_json_bytes_current_window": out_bytes,
        "projected_daily": {
            "aggregate_rows": day_rows,
            "aggregate_bytes": round(day_rows * (out_bytes / max(len(rows), 1))),
            "raw_ws_bytes_if_stored": round((n_bytes / wall) * 86400) if wall else None,
        },
        "sample_rows": rows[:3],
    }
    return res


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seconds", type=float, default=20)
    ap.add_argument("--markets", type=int, default=60)
    ap.add_argument("--out", default=OUT)
    a = ap.parse_args()
    r_sel = run(a.seconds, a.markets)
    print(json.dumps(r_sel, ensure_ascii=False, indent=1)[:2500])
    C.jwrite(a.out, r_sel)


if __name__ == "__main__":
    main()
