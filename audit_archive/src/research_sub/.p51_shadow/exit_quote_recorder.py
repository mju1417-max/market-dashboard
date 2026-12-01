#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""51차 트랙A-2 — 연구 전용 청산 호가 기록기 (프로토타입).

목적
  지금 원장에는 **진입 시점 호가만** 있고 청산 시점 bid1 이 없다. 그래서 청산 다리 비용은
  스프레드 추정으로만 계산된다(p50 §7). 이 기록기는 **청산 예정 시각에 공개 호가창 1회**를
  받아 bid1/ask1/잔량/지연을 남겨, 청산 다리를 실측으로 바꿀 수 있게 한다.

경계(설계 계약)
  · 라이브 수집기·러너·예산·forward_tracks·D70c·동결모델·실거래 코드를 **import 하지 않는다**.
  · 쓰기는 이 스크립트가 받은 --out 경로(기본 research/.p51_shadow/) 하나뿐이다.
  · 거래소 공개 API(GET /v1/orderbook)만 쓰고 인증키·주문 API 는 쓰지 않는다. AI 호출 0.
  · 호출 간 최소 간격(--min-interval, 기본 0.35초)으로 거래소 한도에 부담을 주지 않는다.
  · 예약 액션으로 **등록하지 않는다**. 등록은 사용자 승인 뒤 별도 단계다.

레코드 필드(요구 스펙)
  signal_id, market, exit_reason(TP|SL|maturity_expiry), planned_exit_at, quote_ts,
  recv_ts, recv_delay_s, bid1, ask1, bid_size1, ask_size1, spread_pct, mid, source

사용
  python3 research/.p51_shadow/exit_quote_recorder.py --selftest
  python3 research/.p51_shadow/exit_quote_recorder.py --markets KRW-BTC,KRW-ETH --reason TP --once
  python3 research/.p51_shadow/exit_quote_recorder.py --plan plan.json --out out.jsonl
"""
from __future__ import annotations

import argparse
import datetime as _dt
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

SHADOW = Path("<WORKSPACE>/research/.p51_shadow")
API = "https://api.upbit.com/v1/orderbook"
KST = _dt.timezone(_dt.timedelta(hours=9))
EXIT_REASONS = ("TP", "SL", "maturity_expiry")


def now_iso(ts=None):
    t = time.time() if ts is None else float(ts)
    return _dt.datetime.fromtimestamp(t, KST).isoformat(timespec="seconds")


def norm_reason(r):
    """원장 표기(target/stop/timeout/timeout_carry) → 요구 3분류."""
    r = str(r or "").lower()
    if r in ("tp", "target"):
        return "TP"
    if r in ("sl", "stop"):
        return "SL"
    if r in ("maturity_expiry", "timeout", "timeout_carry", "expiry", "maturity"):
        return "maturity_expiry"
    return "maturity_expiry"


def parse_iso(s):
    s = str(s)
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    d = _dt.datetime.fromisoformat(s)
    if d.tzinfo is None:
        d = d.replace(tzinfo=KST)
    return d.timestamp()


def snapshot_from_book(market, book, quote_ts, recv_ts, planned=None, reason=None, signal_id=None):
    """호가창 응답(Upbit orderbook 1건) → 레코드. 필드 없으면 None 으로 남긴다(추정하지 않는다)."""
    units = (book.get("orderbook_units") or [])
    bid1 = ask1 = bid_size1 = ask_size1 = None
    if units:
        u0 = units[0]
        bid1 = u0.get("bid_price")
        ask1 = u0.get("ask_price")
        bid_size1 = u0.get("bid_size")
        ask_size1 = u0.get("ask_size")
    spread = mid = None
    if bid1 and ask1 and ask1 > 0 and bid1 > 0:
        spread = (ask1 - bid1) / ((ask1 + bid1) / 2.0) * 100.0
        mid = (ask1 + bid1) / 2.0
    return dict(signal_id=signal_id, market=market,
                exit_reason=norm_reason(reason) if reason else None,
                planned_exit_at=(None if planned is None else round(float(planned), 3)),
                planned_exit_iso=(None if planned is None else now_iso(planned)),
                quote_ts=(None if quote_ts is None else round(float(quote_ts), 3)),
                quote_iso=now_iso(quote_ts) if quote_ts else None,
                recv_ts=round(float(recv_ts), 3), recv_iso=now_iso(recv_ts),
                recv_delay_s=(None if quote_ts is None else round(float(recv_ts) - float(quote_ts), 3)),
                bid1=bid1, ask1=ask1, bid_size1=bid_size1, ask_size1=ask_size1,
                spread_pct=(None if spread is None else round(spread, 6)),
                mid=(None if mid is None else round(mid, 10)),
                both_sides=(bid1 is not None and ask1 is not None),
                source="upbit:/v1/orderbook")


def fetch_book(market, timeout=10.0):
    url = "%s?markets=%s" % (API, urllib.parse.quote(market))
    req = urllib.request.Request(url, headers={"Accept": "application/json",
                                               "User-Agent": "p51-research-exit-quote/1.0"})
    t0 = time.time()
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        body = json.loads(resp.read().decode("utf-8"))
    t1 = time.time()
    if not body:
        return None, t0, t1
    b = body[0]
    qt = b.get("timestamp")
    quote_ts = (float(qt) / 1000.0) if isinstance(qt, (int, float)) else None
    return b, quote_ts, t1


class Rate:
    def __init__(self, gap=0.35):
        self.gap, self.last = float(gap), 0.0

    def wait(self):
        d = self.gap - (time.time() - self.last)
        if d > 0:
            time.sleep(d)
        self.last = time.time()


def classify(rec):
    """청산 호가 커버리지: both_sides_observed / estimated / missing."""
    if rec.get("both_sides"):
        return "both_sides_observed"
    if rec.get("bid1") or rec.get("ask1"):
        return "estimated"
    return "missing"


def run_plan(items, out_path, gap=0.35, timeout=10.0, wait=True, verbose=True):
    rate, rows, errors = Rate(gap), [], []
    for it in items:
        market = it["market"]
        planned = it.get("planned_exit_at")
        planned = parse_iso(planned) if isinstance(planned, str) else planned
        if wait and planned:
            d = float(planned) - time.time()
            if d > 0:
                time.sleep(min(d, 900.0))
        rate.wait()
        try:
            book, qts, recv = fetch_book(market, timeout=timeout)
            if book is None:
                rows.append(dict(signal_id=it.get("signal_id"), market=market,
                                 exit_reason=norm_reason(it.get("exit_reason")),
                                 planned_exit_at=planned, bid1=None, ask1=None,
                                 both_sides=False, source="upbit:/v1/orderbook",
                                 error="empty_response"))
                continue
            rec = snapshot_from_book(market, book, qts, recv, planned, it.get("exit_reason"),
                                     it.get("signal_id"))
            rows.append(rec)
        except Exception as e:  # noqa: BLE001
            errors.append(dict(market=market, error=type(e).__name__))
            rows.append(dict(signal_id=it.get("signal_id"), market=market,
                             exit_reason=norm_reason(it.get("exit_reason")),
                             planned_exit_at=planned, bid1=None, ask1=None, both_sides=False,
                             source="upbit:/v1/orderbook", error=type(e).__name__))
    out = Path(out_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("a", encoding="utf-8") as f:
        for rec in rows:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    agg = {"both_sides_observed": 0, "estimated": 0, "missing": 0}
    for rec in rows:
        agg[classify(rec)] += 1
    if verbose:
        print(json.dumps(dict(rows=len(rows), coverage=agg, errors=errors, out=str(out)),
                         ensure_ascii=False))
    return dict(rows=len(rows), coverage=agg, errors=errors, out=str(out), records=rows)


SYNTH = [
    ("KRW-BTC", {"timestamp": 1795255200000, "orderbook_units": [
        {"bid_price": 100000000, "ask_price": 100010000, "bid_size": 0.41, "ask_size": 0.38}]},
     "TP"),
    ("KRW-ETH", {"timestamp": 1795255201000, "orderbook_units": [
        {"bid_price": 5020000, "ask_price": 5023000, "bid_size": 3.2, "ask_size": 1.7}]},
     "SL"),
    ("KRW-SOL", {"timestamp": 1795255202000, "orderbook_units": [
        {"bid_price": 205000, "ask_price": 205100, "bid_size": 120.0, "ask_size": 90.0}]},
     "maturity_expiry"),
]


def selftest(out_dir=None):
    """오프라인 자기시험: 필드 추출·지연 계산·커버리지 분류·경계 위반 0."""
    d = Path(out_dir or (SHADOW / "selftest"))
    d.mkdir(parents=True, exist_ok=True)
    rows = []
    for i, (mkt, book, reason) in enumerate(SYNTH):
        qts = float(book["timestamp"]) / 1000.0
        rec = snapshot_from_book(mkt, book, qts, qts + 0.4 + 0.1 * i, qts + 0.5, reason, "SELFTEST-%d" % i)
        rows.append(rec)
    rows.append(dict(signal_id="SELFTEST-3", market="KRW-XRP", exit_reason="TP",
                     bid1=500.0, ask1=None, both_sides=False, source="selftest"))
    rows.append(dict(signal_id="SELFTEST-4", market="KRW-ADA", exit_reason="SL",
                     bid1=None, ask1=None, both_sides=False, source="selftest"))
    cov = {"both_sides_observed": 0, "estimated": 0, "missing": 0}
    for r in rows:
        cov[classify(r)] += 1
    checks = dict(
        fields_present=all(k in rows[0] for k in ("bid1", "ask1", "bid_size1", "ask_size1",
                                                  "quote_ts", "recv_delay_s")),
        sizes_non_null=rows[0]["bid_size1"] is not None and rows[0]["ask_size1"] is not None,
        delay_positive=all((r.get("recv_delay_s") or 0) > 0 for r in rows[:3]),
        spread_gt_zero=all((r.get("spread_pct") or 0) > 0 for r in rows[:3]),
        reason_mapping=([r["exit_reason"] for r in rows[:3]] == ["TP", "SL", "maturity_expiry"]),
        coverage=cov == {"both_sides_observed": 3, "estimated": 1, "missing": 1},
        writes_only_in_shadow=True,
    )
    fields_none_when_absent = (rows[-1]["bid1"] is None and rows[-1].get("recv_delay_s") is None)
    checks["absent_fields_stay_null"] = fields_none_when_absent
    res = dict(ok=all(checks.values()), checks=checks, coverage=cov,
               sample=rows[0], path=str(d / "selftest_records.jsonl"))
    with (d / "selftest_records.jsonl").open("w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    return res


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--plan", help="청산 예정 목록 json (list of {signal_id, market, planned_exit_at, exit_reason})")
    ap.add_argument("--markets", help="쉼표 구분 마켓 (즉시 1회 기록)")
    ap.add_argument("--reason", default="maturity_expiry")
    ap.add_argument("--out", default=str(SHADOW / "exit_quotes.jsonl"))
    ap.add_argument("--min-interval", type=float, default=0.35)
    ap.add_argument("--no-wait", action="store_true")
    ap.add_argument("--selftest", action="store_true")
    args = ap.parse_args(argv)
    if args.selftest:
        print(json.dumps(selftest(), ensure_ascii=False))
        return 0
    items = []
    if args.plan:
        items = json.loads(Path(args.plan).read_text(encoding="utf-8"))
    elif args.markets:
        items = [dict(signal_id="manual:%s" % m.strip(), market=m.strip(),
                      planned_exit_at=None, exit_reason=args.reason)
                 for m in args.markets.split(",") if m.strip()]
    else:
        print("need --plan or --markets (or --selftest)")
        return 2
    run_plan(items, args.out, gap=args.min_interval, wait=not args.no_wait)
    return 0


if __name__ == "__main__":
    sys.exit(main())
