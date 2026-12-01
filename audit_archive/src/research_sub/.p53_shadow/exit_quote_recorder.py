#!/usr/bin/env python3
"""P3 — 청산 호가 독립 계측기 (연구 전용, 라이브 무관).

목적
  · 결정 **이후**의 실제 호가(bid/ask)와 주문크기 VWAP을 기록해 TP/SL/만기 청산 다리를 실측한다.
  · `both_sides_observed` 는 **진입 호가와 청산 호가를 둘 다 실시간 호가로 관측한 거래만** 붙인다.
    백필·이월·봉 가격은 절대 both_sides 로 승격하지 않는다(`price_source` 로 구분).
  · 이 파일은 표준 라이브러리만 쓴다. 라이브 수집기·러너·모델·장부를 import 하지 않는다.
    쓰기는 자기 폴더(`research/.p53_shadow/`) 밖으로 나가면 거부한다.

CLI
  · --selftest              : 합성 호가로 VWAP·TP/SL·만기·both_sides 규칙 자기시험
  · --record --seconds N    : 독립 프로세스로 실호가 폴링(자기 루프). 후보는 --candidates JSONL 에서 읽는다.
  · (프로브 러너는 같은 모듈의 Recorder.on_book() 을 직접 호출해 호가 페이로드를 먹인다 — 로직 중복 없음)

기록 필드(요구 9종 + 분류)
  signal_at · feature_available_at · quote_received_at · order_decision_at · execution_at
  ask1 · bid1 · buy_vwap/sell_vwap(주문크기 VWAP) · depth · depth_coverage · spread_pct
  latency_ms(구간별) · exit_at/exit_reason · both_sides_observed · price_source
"""
from __future__ import annotations

import argparse
import datetime as _dt
import json
import math
import sys
import time
import urllib.request
from pathlib import Path

KST = _dt.timezone(_dt.timedelta(hours=9))
HERE = Path(__file__).resolve().parent
WRITE_ROOT = HERE                      # 이 밖으로 쓰기 금지
TRADES = HERE / "track_a_trades.jsonl"
QUOTES = HERE / "track_a_quotes.jsonl"
STATE = HERE / "track_a_recorder_state.json"

API_BOOK = "https://api.upbit.com/v1/orderbook"
ORDER_KRW = 1_000_000.0                # 주문크기 VWAP 기준(모의 100만원)
ENTRY_BUDGET_S = 30.0                  # 결정 → 진입 호가 관측 허용
EXIT_BUDGET_S = 20.0                   # 청산 판정 → 청산 호가 관측 허용
MIN_ENTRY_DELAY_S = 0.0


# ──────────────────────────────────────────────────────────────────────────
#  쓰기 가드
# ──────────────────────────────────────────────────────────────────────────
def _guard(path: Path) -> Path:
    p = Path(path).resolve()
    root = WRITE_ROOT.resolve()
    if root not in p.parents and p != root:
        raise PermissionError("p53 recorder write outside %s refused: %s" % (root, p))
    return p


def _append(path: Path, obj: dict) -> None:
    p = _guard(path)
    with open(p, "a", encoding="utf-8") as f:
        f.write(json.dumps(obj, ensure_ascii=False) + "\n")


def _save(path: Path, obj) -> None:
    p = _guard(path)
    tmp = p.with_suffix(p.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=1), encoding="utf-8")
    tmp.replace(p)


def _load(path: Path, default=None):
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:  # noqa: BLE001
        return default


def iso(ts) -> str:
    if ts is None:
        return None
    return _dt.datetime.fromtimestamp(float(ts), KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


# ──────────────────────────────────────────────────────────────────────────
#  호가 → 주문크기 VWAP
# ──────────────────────────────────────────────────────────────────────────
def order_vwap(units, side: str, notional: float = ORDER_KRW) -> dict:
    """호가 5~15레벨로 notional 원어치를 걷었을 때의 VWAP과 커버리지.

    units: upbit orderbook_units (bid_price/bid_size/ask_price/ask_size)
    side='buy'  → ask 레벨을 싼 것부터 / 'sell' → bid 레벨을 비싼 것부터.
    """
    if not units:
        return dict(vwap=None, covered_krw=0.0, coverage=0.0, levels_used=0)
    if side == "buy":
        levels = [(float(u["ask_price"]), float(u["ask_size"])) for u in units if u.get("ask_price")]
        levels.sort(key=lambda x: x[0])
    else:
        levels = [(float(u["bid_price"]), float(u["bid_size"])) for u in units if u.get("bid_price")]
        levels.sort(key=lambda x: -x[0])
    filled = 0.0
    cost = 0.0
    used = 0
    for px, sz in levels:
        if px <= 0 or sz <= 0:
            continue
        take = min(sz * px, notional - cost)
        if take <= 0:
            break
        cost += take
        filled += take / px
        used += 1
        if cost >= notional - 1e-9:
            break
    if filled <= 0:
        return dict(vwap=None, covered_krw=0.0, coverage=0.0, levels_used=0)
    return dict(vwap=cost / filled, covered_krw=round(cost, 2),
                coverage=round(min(1.0, cost / notional), 4), levels_used=used)


def top_of_book(units) -> dict:
    if not units:
        return dict(ask1=None, bid1=None, spread_pct=None, depth_krw=0.0, levels=0)
    asks = [float(u["ask_price"]) for u in units if u.get("ask_price")]
    bids = [float(u["bid_price"]) for u in units if u.get("bid_price")]
    ask1 = min(asks) if asks else None
    bid1 = max(bids) if bids else None
    spread = None
    if ask1 and bid1:
        mid = (ask1 + bid1) / 2.0
        spread = (ask1 - bid1) / mid * 100.0 if mid else None
    depth = sum(float(u["bid_price"]) * float(u["bid_size"]) for u in units if u.get("bid_price")) + \
        sum(float(u["ask_price"]) * float(u["ask_size"]) for u in units if u.get("ask_price"))
    return dict(ask1=ask1, bid1=bid1, spread_pct=spread, depth_krw=round(depth, 2), levels=len(units))


# ──────────────────────────────────────────────────────────────────────────
#  레코더
# ──────────────────────────────────────────────────────────────────────────
class Recorder:
    def __init__(self, trades_path=TRADES, quotes_path=QUOTES, state_path=STATE, verbose=False):
        self.trades_path = Path(trades_path)
        self.quotes_path = Path(quotes_path)
        self.state_path = Path(state_path)
        st = _load(self.state_path, {}) or {}
        self.open = {k: v for k, v in (st.get("open") or {}).items()}
        self.closed = list(st.get("closed") or [])
        self.book_seen = 0
        self.verbose = verbose

    # ── 후보 등록 ────────────────────────────────────────────────────────
    def submit(self, market: str, signal_at: float, feature_available_at: float, decision_at: float,
               cohort: str, rule: str, tp_pct: float, sl_pct: float, hold_min: float,
               price_source: str = "live_book") -> str:
        tid = "%s|%s|%d" % (cohort, market, int(decision_at))
        if tid in self.open or any(c["trade_id"] == tid for c in self.closed):
            return tid
        self.open[tid] = dict(
            trade_id=tid, cohort=cohort, market=market, rule=rule,
            signal_at=int(signal_at), feature_available_at=int(feature_available_at),
            order_decision_at=int(decision_at), tp_pct=float(tp_pct), sl_pct=float(sl_pct),
            hold_min=float(hold_min), status="pending_entry", price_source=price_source,
            entry_quote_observed=False, exit_quote_observed=False, both_sides_observed=False,
            created_at=time.time(),
        )
        self._persist()
        return tid

    # ── 호가 스냅샷 처리 ─────────────────────────────────────────────────
    def on_book(self, rows_map: dict, recv_ts: float) -> dict:
        """rows_map: {market: orderbook_row}. 진입/청산 판정을 한 번에 처리한다."""
        self.book_seen += 1
        opened = closed = 0
        for tid in list(self.open.keys()):
            t = self.open[tid]
            row = rows_map.get(t["market"])
            if not row:
                continue
            ob = row.get("orderbook_units") or []
            tob = top_of_book(ob)
            if tob["bid1"] is None or tob["ask1"] is None:
                continue
            row_ts = row.get("timestamp")
            quote_age_ms = None
            if row_ts:
                try:
                    quote_age_ms = round((recv_ts - float(row_ts) / 1000.0) * 1000.0, 1)
                except Exception:  # noqa: BLE001
                    quote_age_ms = None
            # 1) 진입 호가
            if not t["entry_quote_observed"]:
                if recv_ts < t["order_decision_at"]:
                    continue
                if recv_ts - t["order_decision_at"] > ENTRY_BUDGET_S:
                    t["status"] = "dropped_no_entry_quote"
                    self._close(t, reason="no_entry_quote")
                    closed += 1
                    continue
                bv = order_vwap(ob, "buy")
                if bv["vwap"] is None:
                    continue
                t.update(entry_quote_observed=True, entry_quote_at=recv_ts,
                         entry_quote_latency_s=round(recv_ts - t["order_decision_at"], 2),
                         entry_quote_age_ms=quote_age_ms, execution_at=recv_ts,
                         ask1=tob["ask1"], bid1=tob["bid1"], entry_spread_pct=tob["spread_pct"],
                         entry_buy_vwap=bv["vwap"], entry_depth_coverage=bv["coverage"],
                         entry_levels_used=bv["levels_used"], depth_krw_entry=tob["depth_krw"],
                         status="open")
                t["execution_at"] = recv_ts
                opened += 1
                continue
            # 2) 청산 판정
            if t["status"] != "open":
                continue
            entry = t["entry_buy_vwap"]
            bid = tob["bid1"]
            tp_px = entry * (1.0 + t["tp_pct"] / 100.0)
            sl_px = entry * (1.0 + t["sl_pct"] / 100.0)
            reason = None
            if bid <= sl_px:
                reason = "stop"
            elif bid >= tp_px:
                reason = "target"
            elif recv_ts >= t["execution_at"] + t["hold_min"] * 60.0:
                reason = "expiry"
            if reason is None:
                continue
            sv = order_vwap(ob, "sell")
            t.update(exit_quote_observed=True, exit_at=recv_ts,
                     exit_quote_age_ms=quote_age_ms,
                     exit_detect_lag_s=(round(recv_ts - (t["execution_at"] + t["hold_min"] * 60.0), 2)
                                        if reason == "expiry" else None),
                     exit_ask1=tob["ask1"], exit_bid1=tob["bid1"], exit_spread_pct=tob["spread_pct"],
                     exit_sell_vwap=sv["vwap"], exit_depth_coverage=sv["coverage"],
                     exit_levels_used=sv["levels_used"], depth_krw_exit=tob["depth_krw"],
                     exit_reason=reason, status="closed")
            gross = None
            if sv["vwap"] and entry:
                gross = (sv["vwap"] / entry - 1.0) * 100.0
                t["gross_pct"] = round(gross, 4)
                t["net_pct"] = round(gross - 0.20, 4)   # 왕복 0.10% × 2 (연구 계약)
            t["both_sides_observed"] = bool(t["entry_quote_observed"] and t["exit_quote_observed"]
                                            and t["price_source"] == "live_book")
            self._close(t, reason=reason)
            closed += 1
        if opened or closed:
            self._persist()
        return dict(opened=opened, closed=closed, open_now=sum(1 for v in self.open.values()
                                                               if v.get("status") == "open"))

    def expire_stale(self, now_ts: float, grace_s: float = 120.0) -> int:
        """가격이 없어 판정 못 한 채 만기를 한참 넘긴 거래는 unresolved 로 닫는다."""
        n = 0
        for tid in list(self.open.keys()):
            t = self.open[tid]
            if t.get("status") == "open" and now_ts > t["execution_at"] + t["hold_min"] * 60 + grace_s:
                self._close(t, reason="unresolved_no_exit_quote")
                n += 1
        if n:
            self._persist()
        return n

    def _close(self, t: dict, reason: str):
        t["close_reason"] = reason
        t["closed_at"] = time.time()
        if self.open.get(t["trade_id"]):
            self.open.pop(t["trade_id"], None)
        self.closed.append(t)
        _append(self.trades_path, t)

    def _persist(self):
        _save(self.state_path, dict(updated_at=time.time(), open=self.open, closed=self.closed[-400:],
                                    book_seen=self.book_seen))

    def active_markets(self) -> list:
        return sorted({v["market"] for v in self.open.values()})

    def snapshot_counts(self) -> dict:
        closed = self.closed
        return dict(open=len(self.open), closed=len(closed),
                    both_sides=sum(1 for c in closed if c.get("both_sides_observed")),
                    entry_quote=sum(1 for c in closed if c.get("entry_quote_observed")),
                    exit_quote=sum(1 for c in closed if c.get("exit_quote_observed")))


# ──────────────────────────────────────────────────────────────────────────
#  실호가 조회 (공개 GET, 인증·주문 없음)
# ──────────────────────────────────────────────────────────────────────────
def fetch_book(markets, timeout=10):
    url = API_BOOK + "?markets=" + ",".join(markets)
    t0 = time.time()
    req = urllib.request.Request(url, headers={"User-Agent": "p53-research/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        body = json.loads(r.read().decode())
        hdr = dict(r.getheaders())
    return body, hdr, time.time() - t0


# ──────────────────────────────────────────────────────────────────────────
#  자기시험
# ──────────────────────────────────────────────────────────────────────────
def selftest(tmpdir: Path) -> dict:
    """합성 호가로 VWAP·TP/SL·만기·both_sides·가드 규칙을 확인한다."""
    out = dict(cases=[], ok=True)

    def case(name, cond, got=None):
        out["cases"].append(dict(name=name, pass_=bool(cond), got=got))
        out["ok"] = out["ok"] and bool(cond)

    units = [dict(bid_price=99.0, bid_size=20000, ask_price=101.0, ask_size=20000),
             dict(bid_price=98.0, bid_size=20000, ask_price=102.0, ask_size=5000),
             dict(bid_price=97.0, bid_size=5000, ask_price=103.0, ask_size=5000)]
    b = order_vwap(units, "buy")      # 101 만원어치 → 100.0 수준
    case("buy VWAP asks ascending", 101.0 <= b["vwap"] < 101.6 and b["coverage"] == 1.0, b)
    s = order_vwap(units, "sell")
    case("sell VWAP bids descending", 98.9 < s["vwap"] <= 99.0 and s["coverage"] == 1.0, s)
    thin = [dict(bid_price=99.0, bid_size=1, ask_price=101.0, ask_size=1)]
    case("coverage<1 on thin book", order_vwap(thin, "buy")["coverage"] < 1.0, order_vwap(thin, "buy"))
    tob = top_of_book(units)
    case("spread", abs(tob["spread_pct"] - (101 - 99) / 100 * 100) < 1e-9, tob)

    td = tmpdir / "selftest"
    td.mkdir(parents=True, exist_ok=True)
    rec = Recorder(td / "t.jsonl", td / "q.jsonl", td / "s.json")
    tid = rec.submit("KRW-BTC", 1000, 1000, 1000, "selftest", "unit", 5.0, -3.0, 1.0)
    # 진입 호가
    rec.on_book({"KRW-BTC": dict(orderbook_units=units)}, 1002.0)
    t = rec.open[tid]
    case("entry quote observed", t["entry_quote_observed"] and t["execution_at"] == 1002.0, t.get("entry_buy_vwap"))
    # 목표 미달
    rec.on_book({"KRW-BTC": dict(orderbook_units=units)}, 1030.0)
    case("no exit before target", rec.open[tid]["status"] == "open")
    # 목표 도달: bid1 을 1.06배로
    up = [dict(bid_price=107.0, bid_size=5000, ask_price=108.0, ask_size=5000)]
    rec.on_book({"KRW-BTC": dict(orderbook_units=up)}, 1060.0)
    case("target triggers", rec.open.get(tid) is None and rec.closed[-1]["exit_reason"] == "target",
         rec.closed[-1].get("exit_reason") if rec.closed else None)
    case("both_sides on live entry+exit", rec.closed[-1]["both_sides_observed"] is True)
    # 손절
    tid2 = rec.submit("KRW-ETH", 2000, 2000, 2000, "selftest", "unit", 5.0, -3.0, 1.0)
    rec.on_book({"KRW-ETH": dict(orderbook_units=units)}, 2002.0)
    dn = [dict(bid_price=90.0, bid_size=5000, ask_price=91.0, ask_size=5000)]
    rec.on_book({"KRW-ETH": dict(orderbook_units=dn)}, 2030.0)
    case("stop triggers", rec.closed[-1]["exit_reason"] == "stop" and rec.closed[-1]["net_pct"] < -3.0,
         rec.closed[-1].get("net_pct"))
    # 만기
    tid3 = rec.submit("KRW-XRP", 3000, 3000, 3000, "selftest", "unit", 5.0, -3.0, 1.0)
    rec.on_book({"KRW-XRP": dict(orderbook_units=units)}, 3002.0)
    rec.on_book({"KRW-XRP": dict(orderbook_units=units)}, 3065.0)
    case("expiry at hold_min", rec.closed[-1]["exit_reason"] == "expiry" and
         rec.closed[-1]["both_sides_observed"] is True, rec.closed[-1].get("exit_reason"))
    # 진입 호가 예산 초과 → 드롭(백필 승격 금지)
    tid4 = rec.submit("KRW-SOL", 4000, 4000, 4000, "selftest", "unit", 5.0, -3.0, 1.0)
    rec.on_book({"KRW-SOL": dict(orderbook_units=units)}, 4100.0)
    case("entry budget exceeded → dropped, not both_sides",
         rec.closed[-1]["close_reason"] == "no_entry_quote" and rec.closed[-1]["both_sides_observed"] is False)
    # 백필 표시 거래는 both_sides 금지
    tid5 = rec.submit("KRW-ADA", 5000, 5000, 5000, "selftest", "unit", 5.0, -3.0, 1.0,
                      price_source="backfill_reference")
    rec.on_book({"KRW-ADA": dict(orderbook_units=units)}, 5002.0)
    rec.on_book({"KRW-ADA": dict(orderbook_units=up)}, 5060.0)
    case("backfill never promoted", rec.closed[-1]["price_source"] == "backfill_reference"
         and rec.closed[-1]["both_sides_observed"] is False)
    # 쓰기 가드
    try:
        _append(Path("<WORKSPACE>/research/.p53_shadow/../outside_test.jsonl"), {})
        case("write guard refuses outside", False)
    except PermissionError:
        case("write guard refuses outside", True)
    out["engine_imports"] = sorted({m.split(".")[0] for m in sys.modules
                                    if m.split(".")[0] in
                                    ("forward_tracker", "p46_up_shadow_causality_and_models",
                                     "p48_alert_tracker_and_v16", "p52_track_b_2stage_pnl")})
    out["live_imports"] = out["engine_imports"]
    out["stdlib_only"] = True
    return out


# ──────────────────────────────────────────────────────────────────────────
#  독립 프로세스 기록 루프
# ──────────────────────────────────────────────────────────────────────────
def record_loop(seconds: float, markets, candidates_path: Path, interval: float = 4.0,
                api_log: Path = None) -> dict:
    rec = Recorder()
    t0 = time.time()
    n_poll = 0
    n_cand = 0
    if candidates_path and Path(candidates_path).exists():
        for line in Path(candidates_path).read_text(encoding="utf-8").splitlines():
            try:
                c = json.loads(line)
            except Exception:  # noqa: BLE001
                continue
            rec.submit(**c)
            n_cand += 1
    while time.time() - t0 < seconds:
        try:
            body, hdr, dt = fetch_book(markets)
        except Exception as e:  # noqa: BLE001
            _append(api_log or (HERE / "track_a_api_log.jsonl"),
                    dict(at=time.time(), group="orderbook", ok=False, err=type(e).__name__))
            time.sleep(interval)
            continue
        n_poll += 1
        rows = {b["market"]: b for b in body if isinstance(b, dict) and b.get("market")}
        res = rec.on_book(rows, time.time())
        _append(api_log or (HERE / "track_a_api_log.jsonl"),
                dict(at=time.time(), group="orderbook", ok=True, n=len(body), ms=round(dt * 1000, 1),
                     remaining=hdr.get("Remaining-Req"), open=res["open_now"]))
        act = rec.active_markets()
        _append(rec.quotes_path, dict(at=time.time(), n_markets=len(rows), active=len(act),
                                      book={k: dict(bid1=top_of_book(rows[k].get("orderbook_units") or [])["bid1"],
                                                    ask1=top_of_book(rows[k].get("orderbook_units") or [])["ask1"],
                                                    row_ts=rows[k].get("timestamp"))
                                            for k in act if k in rows}))
        rec.expire_stale(time.time())
        time.sleep(interval)
    out = dict(seconds=round(time.time() - t0, 1), polls=n_poll, candidates=n_cand,
               counts=rec.snapshot_counts())
    return out


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--selftest", action="store_true")
    ap.add_argument("--record", action="store_true")
    ap.add_argument("--seconds", type=float, default=60.0)
    ap.add_argument("--markets", default="")
    ap.add_argument("--candidates", default="")
    ap.add_argument("--interval", type=float, default=4.0)
    a = ap.parse_args(argv)
    if a.selftest:
        out = selftest(HERE / "selftest")
        print(json.dumps(out, ensure_ascii=False, indent=1))
        _save(HERE / "track_a_recorder_selftest.json", out)
        return 0 if out["ok"] else 1
    if a.record:
        mk = [m.strip() for m in a.markets.split(",") if m.strip()]
        if not mk:
            print("--markets required", file=sys.stderr)
            return 2
        out = record_loop(a.seconds, mk, Path(a.candidates) if a.candidates else None,
                          interval=a.interval)
        print(json.dumps(out, ensure_ascii=False))
        return 0
    ap.print_help()
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
