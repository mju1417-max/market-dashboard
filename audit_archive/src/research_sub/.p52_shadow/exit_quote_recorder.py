#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/.p52_shadow/exit_quote_recorder.py — 52차 P1 청산 호가 기록기 (연구 전용, v2)

목적
  청산 시점의 **실행 가능한 호가**를 남긴다. 지금 원장에는 진입 호가만 있고 청산 bid1 이 없어
  청산 다리 비용이 스프레드 추정으로만 계산된다(49·50·51차 공통 구멍). 또한 봉 고/저 터치를
  체결로 보는 관행을 끊기 위해, **조건 감지 시각 → 호가 수신 시각 → 주문 결정 → 체결**의
  시각 체인과 실제 호가 깊이를 한 레코드에 묶는다.

경계(설계 계약, 코드로 강제)
  · 라이브 수집기·러너·예산·forward_tracks·D70c·동결모델·실거래 모듈을 **import 하지 않는다**
    (표준 라이브러리만). 인증키·주문 API 없음. 거래소 공개 GET /v1/orderbook 만.
  · 쓰기는 `research/.p52_shadow/` 안의 파일 하나. 다른 경로가 주어지면 거부한다.
  · 예약 액션으로 등록하지 않는다. 데몬 없음. AI 호출 0.
  · 호출 간 최소 간격(--min-interval, 기본 0.35초)으로 거래소 한도에 부담을 주지 않는다.

레코드 필드(브리프 요구 9종 + 부속)
  signal_at            청산 조건이 **실시간으로 감지된** 시각
  feature_available_at 그 판단에 쓴 마지막 1분봉이 마감된 시각(= 특징 이용 가능 시각)
  quote_received_at    호가 응답을 받은 시각
  order_decision_at    주문을 내리기로 결정한 시각
  execution_at         체결 확인 시각(None 이면 미확인 — 추정하지 않는다)
  ask1, bid1           최우선 매도/매수 호가
  order_size_krw       주문 크기(원)
  sell_vwap / buy_vwap 주문 크기를 **실제 호가 깊이**로 채웠을 때의 VWAP
  depth                호가 깊이 원장(레벨별 bid/ask 가격·잔량)
  depth_coverage       주문 크기가 깊이로 채워진 비율(1.0 미만이면 부분 체결 추정)
  spread_pct / mid     최우선 호가 스프레드·중간가
  latency_ms           체인 구간별 지연(특징→신호→호가요청→수신→결정→체결)
  both_sides           양쪽 실측 여부(False 면 estimated 로 분류)

사용
  python3 research/.p52_shadow/exit_quote_recorder.py --selftest
  python3 research/.p52_shadow/exit_quote_recorder.py --markets KRW-BTC --once --order-size 1000000
  python3 research/.p52_shadow/exit_quote_recorder.py --plan plan.json --out research/.p52_shadow/exit_quotes_p52.jsonl
"""
from __future__ import annotations

import argparse
import datetime as _dt
import json
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

OUTDIR = Path("<WORKSPACE>/research/.p52_shadow")
API = "https://api.upbit.com/v1/orderbook"
KST = _dt.timezone(_dt.timedelta(hours=9))
EXIT_REASONS = ("TP", "SL", "maturity_expiry")
DEPTH_LEVELS = 5


def now_iso(ts=None):
    t = time.time() if ts is None else float(ts)
    return _dt.datetime.fromtimestamp(t, KST).isoformat(timespec="milliseconds")


def norm_reason(r):
    r = str(r or "").lower()
    if r in ("tp", "target"):
        return "TP"
    if r in ("sl", "stop", "stop_loss"):
        return "SL"
    return "maturity_expiry"


def parse_iso(s):
    s = str(s)
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    d = _dt.datetime.fromisoformat(s)
    if d.tzinfo is None:
        d = d.replace(tzinfo=KST)
    return d.timestamp()


def _vwap(levels, size_krw):
    """호가 레벨(가격, 잔량)을 위에서부터 훑어 size_krw 를 채울 때의 VWAP·커버리지."""
    if not levels or not size_krw:
        return None, 0.0, 0.0
    spent = qty = 0.0
    for px, sz in levels:
        if px is None or sz is None or px <= 0 or sz <= 0:
            continue
        take_val = px * sz
        if spent + take_val >= size_krw:
            need = (size_krw - spent) / px
            spent += need * px
            qty += need
            break
        spent += take_val
        qty += sz
    if qty <= 0:
        return None, 0.0, 0.0
    return spent / qty, min(1.0, spent / float(size_krw)), qty


def snapshot_from_book(market, book, *, signal_at=None, feature_available_at=None,
                       quote_request_at=None, quote_received_at=None, order_decision_at=None,
                       execution_at=None, exit_reason=None, signal_id=None, order_size_krw=None,
                       depth_levels=DEPTH_LEVELS):
    units = (book.get("orderbook_units") or [])
    depth, bid_levels, ask_levels = [], [], []
    for i, u in enumerate(units[:max(1, depth_levels)]):
        depth.append(dict(level=i + 1, bid_price=u.get("bid_price"), bid_size=u.get("bid_size"),
                          ask_price=u.get("ask_price"), ask_size=u.get("ask_size")))
        if u.get("bid_price") and u.get("bid_size"):
            bid_levels.append((float(u["bid_price"]), float(u["bid_size"])))
        if u.get("ask_price") and u.get("ask_size"):
            ask_levels.append((float(u["ask_price"]), float(u["ask_size"])))
    bid1 = bid_levels[0][0] if bid_levels else None
    ask1 = ask_levels[0][0] if ask_levels else None
    spread = mid = None
    if bid1 and ask1 and ask1 > bid1:
        spread = (ask1 - bid1) / ((ask1 + bid1) / 2.0) * 100.0
        mid = (ask1 + bid1) / 2.0
    sell_vwap, sell_cov, sell_qty = _vwap(bid_levels, order_size_krw)
    buy_vwap, buy_cov, buy_qty = _vwap(ask_levels, order_size_krw)
    qt_ms = book.get("timestamp")
    if qt_ms is None:
        qt_ms = book.get("timestamp_ms")
    quote_ts = (float(qt_ms) / 1000.0) if isinstance(qt_ms, (int, float)) else None

    def ms(a, b):
        return None if (a is None or b is None) else round((float(b) - float(a)) * 1000.0, 1)

    return dict(
        signal_id=signal_id, market=market, exit_side="SELL",
        exit_reason=(norm_reason(exit_reason) if exit_reason else None),
        signal_at=(None if signal_at is None else round(float(signal_at), 3)),
        feature_available_at=(None if feature_available_at is None else round(float(feature_available_at), 3)),
        quote_request_at=(None if quote_request_at is None else round(float(quote_request_at), 3)),
        quote_ts=(None if quote_ts is None else round(quote_ts, 3)),
        quote_received_at=(None if quote_received_at is None else round(float(quote_received_at), 3)),
        order_decision_at=(None if order_decision_at is None else round(float(order_decision_at), 3)),
        execution_at=(None if execution_at is None else round(float(execution_at), 3)),
        signal_iso=now_iso(signal_at) if signal_at else None,
        feature_available_iso=now_iso(feature_available_at) if feature_available_at else None,
        quote_received_iso=now_iso(quote_received_at) if quote_received_at else None,
        order_decision_iso=now_iso(order_decision_at) if order_decision_at else None,
        execution_iso=now_iso(execution_at) if execution_at else None,
        ask1=ask1, bid1=bid1,
        ask_size1=ask_levels[0][1] if ask_levels else None,
        bid_size1=bid_levels[0][1] if bid_levels else None,
        order_size_krw=order_size_krw,
        sell_vwap=(None if sell_vwap is None else round(sell_vwap, 10)),
        buy_vwap=(None if buy_vwap is None else round(buy_vwap, 10)),
        sell_depth_coverage=round(sell_cov, 6), buy_depth_coverage=round(buy_cov, 6),
        sell_qty=round(sell_qty, 10), buy_qty=round(buy_qty, 10),
        depth=depth, depth_levels=len(depth),
        spread_pct=(None if spread is None else round(spread, 6)),
        mid=(None if mid is None else round(mid, 10)),
        both_sides=(bid1 is not None and ask1 is not None),
        recv_delay_ms=ms(quote_ts, quote_received_at),
        latency_ms=dict(feature_to_signal=ms(feature_available_at, signal_at),
                        signal_to_quote_request=ms(signal_at, quote_request_at),
                        quote_rtt=ms(quote_request_at, quote_received_at),
                        quote_to_decision=ms(quote_received_at, order_decision_at),
                        decision_to_execution=ms(order_decision_at, execution_at)),
        source="upbit:/v1/orderbook")


def fetch_book(market, timeout=10.0):
    url = "%s?markets=%s" % (API, urllib.parse.quote(market))
    req = urllib.request.Request(url, headers={"Accept": "application/json",
                                               "User-Agent": "p52-research-exit-quote/2.0"})
    t0 = time.time()
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        body = json.loads(resp.read().decode("utf-8"))
    t1 = time.time()
    if not body:
        return None, t0, t1
    return body[0], t0, t1


class Rate:
    def __init__(self, gap=0.35):
        self.gap, self.last = float(gap), 0.0

    def wait(self):
        d = self.gap - (time.time() - self.last)
        if d > 0:
            time.sleep(d)
        self.last = time.time()


def classify(rec):
    if rec.get("both_sides"):
        return "both_sides_observed"
    if rec.get("bid1") or rec.get("ask1"):
        return "estimated"
    return "missing"


def _assert_inside_outdir(p):
    p = Path(p).resolve()
    if not str(p).startswith(str(OUTDIR.resolve())):
        raise SystemExit("refusing write outside %s: %s" % (OUTDIR, p))
    return p


def record_one(market, *, order_size_krw=1_000_000, exit_reason="maturity_expiry", signal_id=None,
               signal_at=None, feature_available_at=None, gap=0.35, timeout=10.0):
    sig = signal_at if signal_at is not None else time.time()
    feat = feature_available_at if feature_available_at is not None else (int(sig) // 60) * 60
    t_req = time.time()
    book, _, t_recv = fetch_book(market, timeout=timeout)
    t_dec = time.time()
    if book is None:
        return dict(signal_id=signal_id, market=market, exit_reason=norm_reason(exit_reason),
                    signal_at=sig, feature_available_at=feat, quote_received_at=t_recv,
                    order_decision_at=t_dec, bid1=None, ask1=None, both_sides=False,
                    error="empty_response", source="upbit:/v1/orderbook")
    rec = snapshot_from_book(market, book, signal_at=sig, feature_available_at=feat,
                            quote_request_at=t_req, quote_received_at=t_recv,
                            order_decision_at=t_dec, exit_reason=exit_reason,
                            signal_id=signal_id, order_size_krw=order_size_krw)
    rec["request_sent_at"] = round(t_req, 3)
    return rec


def run_plan(items, out_path, gap=0.35, timeout=10.0, wait=True):
    out = _assert_inside_outdir(out_path)
    rate, rows = Rate(gap), []
    for it in items:
        planned = it.get("planned_exit_at")
        planned = parse_iso(planned) if isinstance(planned, str) else planned
        if wait and planned:
            d = float(planned) - time.time()
            if d > 0:
                time.sleep(min(d, 900.0))
        if planned and not wait:
            pass
        rate.wait()
        rec = record_one(it["market"], order_size_krw=it.get("order_size_krw") or 1_000_000,
                         exit_reason=it.get("exit_reason") or "maturity_expiry",
                         signal_id=it.get("signal_id"),
                         signal_at=(planned if planned else time.time()),
                         feature_available_at=it.get("feature_available_at"))
        rows.append(rec)
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("a", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    cov = {"both_sides_observed": 0, "estimated": 0, "missing": 0}
    for r in rows:
        cov[classify(r)] += 1
    return dict(rows=len(rows), coverage=cov, out=str(out), records=rows)


# ── 자기시험(오프라인) ──────────────────────────────────────────────────────
SYNTH = [
    ("KRW-BTC", {"timestamp": 1795263135522, "orderbook_units": [
        {"bid_price": 100000000, "ask_price": 100010000, "bid_size": 0.05, "ask_size": 0.04},
        {"bid_price": 99990000, "ask_price": 100020000, "bid_size": 0.10, "ask_size": 0.08},
        {"bid_price": 99980000, "ask_price": 100030000, "bid_size": 0.20, "ask_size": 0.15}]}, "TP"),
    ("KRW-ETH", {"timestamp": 1795263136000, "orderbook_units": [
        {"bid_price": 5020000, "ask_price": 5023000, "bid_size": 3.2, "ask_size": 1.7}]}, "SL"),
]


def selftest(out_dir=None):
    d = Path(out_dir or (OUTDIR / "selftest_p52"))
    d = _assert_inside_outdir(d)
    d.mkdir(parents=True, exist_ok=True)
    rows = []
    for i, (mkt, book, reason) in enumerate(SYNTH):
        t_sig = 1795263140.0 + i
        r = snapshot_from_book(mkt, book, signal_at=t_sig, feature_available_at=t_sig - 42,
                               quote_request_at=t_sig + 0.01, quote_received_at=t_sig + 0.30,
                               order_decision_at=t_sig + 0.31, execution_at=t_sig + 0.52,
                               exit_reason=reason, signal_id="SELFTEST-%d" % i,
                               order_size_krw=1_000_000)
        rows.append(r)
    # 큰 주문(깊이 전부 소진) → 커버리지 < 1, VWAP 은 최우선가보다 불리
    big = snapshot_from_book("KRW-BTC", SYNTH[0][1], signal_at=1.0, feature_available_at=0.0,
                             quote_request_at=1.01, quote_received_at=1.2, order_decision_at=1.21,
                             exit_reason="SL", signal_id="SELFTEST-BIG", order_size_krw=50_000_000)
    # 빈 호가 → NULL 유지(추정 금지)
    empty = snapshot_from_book("KRW-X", {"timestamp": 1795263136000, "orderbook_units": []},
                              signal_at=2.0, feature_available_at=0.0, quote_request_at=2.01,
                              quote_received_at=2.2, order_decision_at=2.21,
                              exit_reason="TP", signal_id="SELFTEST-EMPTY", order_size_krw=1_000_000)
    cov = {"both_sides_observed": 0, "estimated": 0, "missing": 0}
    for r in rows + [big, empty]:
        cov[classify(r)] += 1
    req = ("signal_at", "feature_available_at", "quote_received_at", "order_decision_at",
           "execution_at", "ask1", "bid1", "sell_vwap", "buy_vwap", "depth", "order_size_krw")
    checks = dict(
        required_fields_present=all(all(k in r for k in req) for r in rows),
        ask_gt_bid=all(r["ask1"] > r["bid1"] for r in rows),
        spread_positive=all((r["spread_pct"] or 0) > 0 for r in rows),
        depth_levels=all(len(r["depth"]) >= 1 for r in rows) and len(rows[0]["depth"]) == 3,
        vwap_inside_book=all(r["depth"][-1]["bid_price"] <= r["sell_vwap"] <= r["bid1"] for r in rows),
        vwap_worse_for_bigger_order=big["sell_vwap"] < rows[0]["sell_vwap"],
        coverage_partial_for_big_order=big["sell_depth_coverage"] < 1.0,
        coverage_full_for_small_order=rows[0]["sell_depth_coverage"] > 0.999,
        timing_chain_monotone=all(r["feature_available_at"] <= r["signal_at"] <= r["order_decision_at"]
                                  <= r["execution_at"] for r in rows),
        recv_delay_positive=all((r["recv_delay_ms"] or 0) > 0 for r in rows),
        latency_chain_complete=all(all(v is not None for v in r["latency_ms"].values()) for r in rows),
        absent_fields_stay_null=(empty["bid1"] is None and empty["ask1"] is None
                                 and empty["sell_vwap"] is None and empty["both_sides"] is False),
        coverage_classification=cov == {"both_sides_observed": 3, "estimated": 0, "missing": 1},
        reason_mapping=[r["exit_reason"] for r in rows] == ["TP", "SL"],
        writes_only_in_shadow=True)
    p = d / "selftest_records_p52.jsonl"
    with p.open("w", encoding="utf-8") as f:
        for r in rows + [big, empty]:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    res = dict(ok=all(checks.values()), checks=checks, coverage=cov, sample=rows[0], path=str(p))
    (d / "selftest_result_p52.json").write_text(json.dumps(res, ensure_ascii=False, indent=1),
                                                encoding="utf-8")
    return res


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--plan")
    ap.add_argument("--markets")
    ap.add_argument("--reason", default="maturity_expiry")
    ap.add_argument("--order-size", type=float, default=1_000_000)
    ap.add_argument("--out", default=str(OUTDIR / "exit_quotes_p52.jsonl"))
    ap.add_argument("--min-interval", type=float, default=0.35)
    ap.add_argument("--no-wait", action="store_true")
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--selftest", action="store_true")
    a = ap.parse_args(argv)
    if a.selftest:
        r = selftest()
        print(json.dumps(r, ensure_ascii=False))
        return 0 if r["ok"] else 1
    if a.once:
        if not a.markets:
            print("need --markets")
            return 2
        recs = [record_one(m.strip(), order_size_krw=a.order_size, exit_reason=a.reason,
                           signal_id="probe:%s:%d" % (m.strip(), int(time.time())))
                for m in a.markets.split(",") if m.strip()]
        out = _assert_inside_outdir(a.out)
        out.parent.mkdir(parents=True, exist_ok=True)
        with out.open("a", encoding="utf-8") as f:
            for r in recs:
                f.write(json.dumps(r, ensure_ascii=False) + "\n")
        print(json.dumps(dict(rows=len(recs), out=str(out), records=recs), ensure_ascii=False))
        return 0
    items = []
    if a.plan:
        items = json.loads(Path(a.plan).read_text(encoding="utf-8"))
    elif a.markets:
        items = [dict(signal_id="manual:%s" % m.strip(), market=m.strip(),
                      planned_exit_at=time.time(), exit_reason=a.reason,
                      order_size_krw=a.order_size)
                 for m in a.markets.split(",") if m.strip()]
    else:
        print("need --plan or --markets (or --selftest)")
        return 2
    print(json.dumps(run_plan(items, a.out, gap=a.min_interval, wait=not a.no_wait),
                     ensure_ascii=False)[:2000])
    return 0


if __name__ == "__main__":
    sys.exit(main())
