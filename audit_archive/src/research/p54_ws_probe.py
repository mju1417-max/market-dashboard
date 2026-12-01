#!/usr/bin/env python3
"""GPT 54차 트랙A — 업비트 Public WebSocket 스펙·한도 실측 프로브.

경계(불변)
  · 라이브 수집기(`scheduled-actions/📈-업비트-모의투자-분석` 등)·예산·D70c·동결모델·forward_*·실거래 **무수정**.
  · 쓰기는 `research/.p54_ws/` 격리 경로에만.
  · 주문·결제·예약 액션 등록 없음. 운영 REST 호출 없음(429 무영향).

서브커맨드
  spec     candle.1m / trade / ticker / orderbook 각 1종목 구독 → 실제 수신 필드·스펙 기록
  errors   잘못된 마켓·잘못된 타입 구독 → 오류 응답 형식 기록
  limits   한 요청당 코드 개수 한도(15/50/100/302) 실측
  conns    동시 연결 수 한도 실측
  all      위 4개 순차 실행
"""
from __future__ import annotations

import argparse
import json
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path

from websockets.sync.client import connect

WS_URL = "wss://api.upbit.com/websocket/v1"
RES = Path("<WORKSPACE>/research")
OUT = RES / ".p54_ws"
OUT.mkdir(parents=True, exist_ok=True)
KST = timezone(timedelta(hours=9))


def now_kst() -> str:
    return datetime.now(KST).isoformat(timespec="milliseconds")


def save(name: str, obj) -> Path:
    p = OUT / name
    p.write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding="utf-8")
    return p


def subscribe(types: dict[str, list[str]], read_sec: float = 10.0):
    """types: {"candle.1m": [codes], ...}. Returns (messages, errors, close_info)."""
    msgs: list[dict] = []
    req = [{"ticket": f"p54probe-{int(time.time()*1000)}"}]
    for t, codes in types.items():
        req.append({"type": t, "codes": codes})
    req.append({"format": "DEFAULT"})
    t_conn = time.time()
    try:
        with connect(WS_URL, open_timeout=10, close_timeout=2, max_size=8 << 20) as ws:
            ws.send(json.dumps(req))
            deadline = time.time() + read_sec
            while time.time() < deadline:
                left = deadline - time.time()
                if left <= 0:
                    break
                try:
                    raw = ws.recv(timeout=min(2.0, left))
                except TimeoutError:
                    continue
                if isinstance(raw, bytes):
                    try:
                        msgs.append(json.loads(raw))
                    except Exception:
                        msgs.append({"__raw_bytes_len": len(raw)})
                else:
                    try:
                        msgs.append(json.loads(raw))
                    except Exception:
                        msgs.append({"__raw_text": raw[:500]})
    except Exception as e:  # noqa: BLE001
        return msgs, {"exception": f"{type(e).__name__}: {e}"}, {"connect_sec": round(time.time() - t_conn, 3)}
    return msgs, {}, {"connect_sec": round(time.time() - t_conn, 3)}


def cmd_spec(read_sec: float = 12.0) -> dict:
    out = {"ts_kst": now_kst(), "ws_url": WS_URL, "types": {}}
    for typ in ("candle.1m", "trade", "ticker", "orderbook"):
        msgs, err, info = subscribe({typ: ["KRW-BTC"]}, read_sec=read_sec)
        keys = sorted({k for m in msgs if isinstance(m, dict) for k in m})
        stream_types = sorted({m.get("stream_type") for m in msgs if "stream_type" in m})
        out["types"][typ] = {
            "count": len(msgs),
            "error": err,
            "info": info,
            "fields_union": keys,
            "sample": msgs[:2],
            "last": msgs[-1] if msgs else None,
            "stream_types": stream_types,
        }
        print(f"[spec] {typ}: msgs={len(msgs)} fields={len(keys)} err={err}")
    save("probe_spec.json", out)
    return out


def cmd_errors(read_sec: float = 6.0) -> dict:
    out = {"ts_kst": now_kst(), "cases": {}}
    cases = {
        "bad_market": {"ticker": ["KRW-NOSUCHCOIN"]},
        "bad_type": {"ticker_typo": ["KRW-BTC"]},
        "empty_codes": {"ticker": []},
    }
    for name, types in cases.items():
        msgs, err, info = subscribe(types, read_sec=read_sec)
        out["cases"][name] = {"type": types, "msgs": msgs[:5], "error": err, "info": info, "count": len(msgs)}
        print(f"[errors] {name}: msgs={len(msgs)} err={err} first={msgs[:2]}")
    # 비정상 요청 형식(타입 키가 없는 메시지)
    try:
        with connect(WS_URL, open_timeout=10, close_timeout=2) as ws:
            ws.send(json.dumps([{"ticket": "p54probe-bad"}, {"type": "nosuchtype", "codes": ["KRW-BTC"]}]))
            try:
                raw = ws.recv(timeout=read_sec)
                val = raw.decode() if isinstance(raw, bytes) else raw
            except TimeoutError:
                val = {"timeout": True}
        out["cases"]["bad_type_name"] = {"response": val}
    except Exception as e:  # noqa: BLE001
        out["cases"]["bad_type_name"] = {"exception": f"{type(e).__name__}: {e}"}
    print(f"[errors] bad_type_name -> {out['cases']['bad_type_name']}")
    save("probe_errors.json", out)
    return out


def _load_markets(n: int) -> list[str]:
    import urllib.request

    url = "https://api.upbit.com/v1/market/all?is_details=false"
    with urllib.request.urlopen(url, timeout=10) as r:
        data = json.loads(r.read().decode())
    krw = [d["market"] for d in data if d["market"].startswith("KRW-")]
    return krw[:n]


def cmd_limits(read_sec: float = 25.0, nmax: int = 302) -> dict:
    out = {"ts_kst": now_kst(), "cases": {}}
    markets = _load_markets(nmax)
    out["krw_market_count"] = len(markets)
    cases_n = sorted({15, 50, 100, 200, min(nmax, len(markets))})
    for n in cases_n:
        if n > len(markets):
            continue
        codes = markets[:n]
        msgs, err, info = subscribe({"ticker": codes}, read_sec=read_sec)
        seen = {m.get("code") for m in msgs if isinstance(m, dict) and m.get("code")}
        out["cases"][str(n)] = {
            "requested": n,
            "distinct_codes_seen": len(seen),
            "msgs": len(msgs),
            "error": err,
            "info": info,
            "error_samples": [m for m in msgs if "error" in m or "code" not in m][:3],
            "missing_sample": sorted(set(codes) - seen)[:10],
        }
        print(f"[limits] n={n}: seen={len(seen)} msgs={len(msgs)} err={err}")
    save("probe_limits.json", out)
    return out


def cmd_capacity(read_sec: float = 40.0) -> dict:
    """유형별 코드 용량: candle.1m·orderbook 단일 연결 300종목, 그리고 복합 구독."""
    out = {"ts_kst": now_kst(), "cases": {}}
    markets = _load_markets(1000)
    out["krw_market_count"] = len(markets)
    maxn = len(markets)
    plans = {
        "candle_1m_max": {"candle.1m": markets[:maxn]},
        "orderbook_max": {"orderbook": markets[:maxn]},
        "candle_plus_orderbook_max": {"candle.1m": markets[:maxn], "orderbook": markets[:maxn]},
        "all_types_100": {"candle.1m": markets[:100], "trade": markets[:100], "ticker": markets[:100], "orderbook": markets[:100]},
    }
    for name, types in plans.items():
        msgs, err, info = subscribe(types, read_sec=read_sec)
        per_type: dict[str, dict] = {}
        for t in types:
            sub = [m for m in msgs if isinstance(m, dict) and m.get("type") == t]
            per_type[t] = {
                "msgs": len(sub),
                "distinct_codes": len({m.get("code") for m in sub if m.get("code")}),
            }
        out["cases"][name] = {
            "codes_requested": len(types[next(iter(types))]),
            "msgs": len(msgs),
            "error": err,
            "info": info,
            "per_type": per_type,
            "error_msgs": [m for m in msgs if isinstance(m, dict) and "error" in m][:3],
        }
        print(f"[capacity] {name}: msgs={len(msgs)} per_type={per_type} err={err}")
    save("probe_capacity.json", out)
    return out


def cmd_conns(nconn: int = 8, codes_per: int = 15, read_sec: float = 15.0) -> dict:
    import threading

    markets = _load_markets(nconn * codes_per)
    res: list[dict] = []

    def worker(i: int):
        codes = markets[i * codes_per:(i + 1) * codes_per]
        msgs, err, info = subscribe({"ticker": codes}, read_sec=read_sec)
        seen = {m.get("code") for m in msgs if isinstance(m, dict) and m.get("code")}
        res.append({"conn": i, "codes": len(codes), "seen": len(seen), "msgs": len(msgs), "error": err, "info": info})

    ts = [threading.Thread(target=worker, args=(i,)) for i in range(nconn)]
    t0 = time.time()
    for t in ts:
        t.start()
        time.sleep(0.25)
    for t in ts:
        t.join()
    out = {"ts_kst": now_kst(), "nconn": nconn, "codes_per": codes_per, "elapsed": round(time.time() - t0, 2), "conns": sorted(res, key=lambda x: x["conn"])}
    print(f"[conns] {nconn} conns: ok={sum(1 for r in res if r['msgs']>0)}/{nconn}")
    save("probe_conns.json", out)
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["spec", "errors", "limits", "capacity", "conns", "all"])
    ap.add_argument("--read-sec", type=float, default=None)
    ap.add_argument("--nconn", type=int, default=8)
    args = ap.parse_args()
    if args.cmd in ("spec", "all"):
        cmd_spec(read_sec=args.read_sec or 12.0)
    if args.cmd in ("errors", "all"):
        cmd_errors(read_sec=min(args.read_sec or 6.0, 8.0))
    if args.cmd in ("limits", "all"):
        cmd_limits(read_sec=args.read_sec or 25.0)
    if args.cmd in ("capacity", "all"):
        cmd_capacity(read_sec=args.read_sec or 40.0)
    if args.cmd in ("conns", "all"):
        cmd_conns(nconn=args.nconn, read_sec=min(args.read_sec or 15.0, 20.0))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
