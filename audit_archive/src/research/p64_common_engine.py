#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p64_common_engine.py — 제64차 트랙A P0-1·P0-2 교정 엔진: **엄격한 시간순 상태전이**.

지시: GPT 「제64차 핵심 연구 지시」(`#12468`) 트랙 A P0-1(체결과 자본 상태의 시간순 정합),
      P0-2(청산 실패 포지션 보존).

63차 엔진(`p63_common_engine.run_portfolio`)의 결함 2건
  (a) **미래 체결 결과의 현재 반영**: 판단시각 t 에 `attempt_entry(t)` 를 호출해
      t 이후 첫 관측봉(t+60초 종가)의 체결 결과를 즉시 현금·슬롯·일일건수에 반영했다.
      청산도 `exit_target_at` 에 청산봉(t+60초 종가) 결과를 먼저 반영해, 실제 체결 전에
      매도대금을 현금으로 되돌려 놓았다.
  (b) **청산 실패 포지션 삭제**: `positions.remove(pos)` 를 청산 성공 여부와 무관하게 호출해,
      청산 실패(EXIT_FAILED_UNOBSERVABLE) 포지션이 보유목록에서 사라졌다. 매수 현금은 이미
      나갔고 평가자산도 사라져 자본곡선에서 그만큼이 손실처럼 보였다
      (63차 h60: 실현손익 177,609.27원 vs 자본증가 77,311.97원 → 차이 100,297.30원이
       KRW-NCT 미청산 포지션의 삭제분이었다).

이 엔진이 바꾸는 것 (그리고 바꾸지 않는 것)
  1) **사건시각 기준 상태전이**. 시뮬레이터는 60초 격자를 시간순으로 전진하며, 어떤 사실도
     그 사실이 **관측 가능해진 시각** 이전에 상태에 반영하지 않는다.
        SIGNAL → ORDER_PENDING → FILLED/PARTIAL/UNFILLED → POSITION_OPEN
               → EXIT_PENDING → EXIT_FILLED/EXIT_FILLED_LATE/UNRESOLVED_POSITION
     · 현금 감소 = 체결시각(fill_at), 현금 증가 = 청산 체결시각(exit_at) 에만 발생한다.
     · 주문 접수 시 매수 여력은 **예약(reserved)** 되지만 현금에서 빼지 않는다(예약은 자기 주문
       의도이지 미래 체결 결과가 아니다). 슬롯은 주문 접수 시 점유한다(63차가 체결 즉시
       점유한 것과 같은 의도이지만, 이제 시각이 정확하다).
     · 동일 시각 이벤트 순서: **청산 체결 → 진입 체결 → 신규 신호 → 평가 마크**. 원장의
       `event_seq` 로 순서를 보존하고, 모든 현금 사건이 체결시각 이후임을 검증한다(V01).
  2) **청산 실패 = 포지션 보존**. 청산 예정봉이 관측되지 않으면 포지션을 지우지 않고
     `EXIT_PENDING` 으로 남긴다. `exit_mode`:
       · `hold`(기본): 재시도 없이 보유 유지 → 데이터 종료 시 `UNRESOLVED_POSITION`
       · `retry`: 다음 관측봉마다 재시도(최대 `exit_retry_max_sec`) → 늦은 청산 `EXIT_FILLED_LATE`
     두 모드 모두 수량·평가가치(마지막 관측 종가)를 유지하고, 미해결 포지션은 위험 시나리오
     (MTM / 유동성 스트레스 / 전액 상각)로 따로 보고한다. 실현손익으로 확정하지 않는다.
  3) **체결 프록시 분류**. 1분봉 종가 체결은 ‘실행 가능 가격’이 아니라 프록시다.
       · `next_close`: 주문가능 이후 첫 관측봉 **종가**, 체결시각 = 봉 종료(보수 지연)
       · `next_open` : 같은 봉 **시가**(주문 직후 실행 가능 가격 프록시)
       · `touch_worst`: 매수=봉 고가·매도=봉 저가(왕복 최악 실행 상한)
     `extra_slip_bps` 로 실행 프록시에 추가 슬리피지를 더해 비교한다.
  4) **비용은 63차와 동일 표·동일 분해**를 그대로 쓴다(`p63_common_engine.CostTable`,
     `krw_costs`). 63차 대비 차이는 회계(시각·포지션 보존)에서만 나오고 비용 정의에서는
     나오지 않는다 — 같은 체결의 비용이 두 엔진에서 동일함을 검증(V05)한다.
  5) **수신시각 제약(선택)**. `require_finalized=True` 이면 봉 확정시각(`finalized_at`)이
     봉 종료보다 늦은 경우 그 시각까지 체결을 미룬다. 수신기록이 없는 봉은 지연을
     **가정하지 않고** 봉 종료시각을 쓴다(`receipt_basis='none'` 으로 라벨).

경계
  · 이 파일은 DB·네트워크를 읽지 않는다(순수 계산). `p63_common_engine` 은 읽기만 한다.
  · 운영 수집기·예약작업·동결 P1/P2·`WATCH_P61_FROZEN`·`D70c`·예산·모의투자/실거래 코드·
    운영 원장 무수정. 자동주문 0 · REST 0 · 신규 예약 0.
"""
from __future__ import annotations

import math
from dataclasses import dataclass

import numpy as np

import p63_common_engine as E63

# ── 자본·주문 상수(63차와 동일 — 회계만 교정)
CAPITAL_KRW = E63.CAPITAL_KRW
SLOT_KRW = E63.SLOT_KRW
MAX_SLOTS = E63.MAX_SLOTS
DAILY_CAP = E63.DAILY_CAP
SYMBOL_COOLDOWN_MIN = E63.SYMBOL_COOLDOWN_MIN
MAX_FILL_LAG_SEC = E63.MAX_FILL_LAG_SEC        # 180
MAX_EXIT_FIRST_SEC = E63.MAX_EXIT_LAG_SEC      # 300 (첫 청산 시도 허용 지연)
STALE_MAX_SEC = E63.STALE_MAX_SEC

# ── 상태 코드(문자열 고정 — 원장·리포트·검증이 같은 코드를 쓴다)
ST_SIGNAL = "SIGNAL"
ST_ORDER_PENDING = "ORDER_PENDING"
ST_FILLED = "FILLED"
ST_PARTIAL = "PARTIAL"
ST_UNFILLED_LAG = "UNFILLED_LAG"
ST_UNFILLED_UNOBS = "UNFILLED_UNOBSERVABLE"
ST_REJECTED = "REJECTED_GUARD"
ST_POSITION_OPEN = "POSITION_OPEN"
ST_EXIT_PENDING = "EXIT_PENDING"
ST_EXIT_FILLED = "EXIT_FILLED"
ST_EXIT_FILLED_LATE = "EXIT_FILLED_LATE"
ST_UNRESOLVED = "UNRESOLVED_POSITION"
ST_OPEN_AT_END = "OPEN_AT_DATA_END"

# 체결 프록시 라벨
PROXY_NEXT_CLOSE = "NEXT_CLOSE_BAR_CLOSE"
PROXY_NEXT_OPEN = "NEXT_BAR_OPEN"
PROXY_TOUCH_WORST = "BAR_HIGH_BUY_LOW_SELL"

PROXY_META = {
    PROXY_NEXT_CLOSE: {"executable": False,
                       "note": "1분봉 종가를 체결가로 쓰는 사후 프록시. 그 봉이 끝나야 가격을 안다"
                               "(체결시각=봉종료, 보수 지연). 실행 가능 가격이 아니다."},
    PROXY_NEXT_OPEN: {"executable": True,
                      "note": "주문 직후 관측봉 시가 = 즉시 도달 가능한 실행 가격 프록시"
                              "(호가 스프레드·충격은 비용 성분으로 따로 계상)."},
    PROXY_TOUCH_WORST: {"executable": True, "executable_bias": "worst_case",
                        "note": "매수=봉 고가, 매도=봉 저가. 왕복 최악 실행 상한(비관 경계)."},
}


def proxy_desc(name: str) -> dict:
    d = dict(PROXY_META.get(name) or {})
    d["name"] = name
    return d


# ══════════════════════════════════════════════════ 설정
@dataclass
class SimConfig:
    capital_krw: float = CAPITAL_KRW
    slot_krw: float = SLOT_KRW
    max_slots: int = MAX_SLOTS
    daily_cap: int = DAILY_CAP
    symbol_cooldown_min: int = SYMBOL_COOLDOWN_MIN
    hold_min: int = 60
    scenario: str = "base"                 # base | stress (비용 시나리오 — 63차와 동일 정의)
    fill_proxy: str = PROXY_NEXT_CLOSE     # 체결 프록시
    extra_slip_bps: float = 0.0            # 실행 프록시 추가 슬리피지(편도)
    exit_mode: str = "hold"                # hold | retry
    exit_retry_max_sec: int = 86_400
    require_finalized: bool = False        # 수신기록 확정시각까지 체결 지연
    max_fill_lag_sec: int = MAX_FILL_LAG_SEC
    max_exit_first_sec: int = MAX_EXIT_FIRST_SEC
    mark_every_sec: int = 60

    def public(self) -> dict:
        return {"capital_krw": self.capital_krw, "slot_krw": self.slot_krw,
                "max_slots": self.max_slots, "daily_cap": self.daily_cap,
                "symbol_cooldown_min": self.symbol_cooldown_min, "hold_min": self.hold_min,
                "scenario": self.scenario, "fill_proxy": self.fill_proxy,
                "extra_slip_bps": self.extra_slip_bps, "exit_mode": self.exit_mode,
                "exit_retry_max_sec": self.exit_retry_max_sec,
                "require_finalized": self.require_finalized,
                "max_fill_lag_sec": self.max_fill_lag_sec,
                "max_exit_first_sec": self.max_exit_first_sec,
                "same_time_rule": "청산체결 → 진입체결 → 신규신호 → 평가마크",
                "cash_rule": "현금 변동은 체결시각(fill_at/exit_at)에만. 주문 접수는 예약만",
                "slot_rule": "슬롯 점유 = 체결 포지션 + 미종결 주문(자기 주문 의도, 미래 결과 아님)",
                "daily_cap_rule": "일일 건수·종목 쿨다운은 **체결시각**에 반영(63차와 같은 의미, 시각만 정확)",
                "duplicate_rule": "같은 종목의 미종결 주문이 있으면 새 주문 거부(63차는 동시각 중복 주문 허용)"}


def day_kst(t: int) -> str:
    from datetime import datetime, timedelta, timezone
    kst = timezone(timedelta(hours=9))
    return datetime.fromtimestamp(int(t), kst).strftime("%Y-%m-%d")


def kst_of(t) -> str | None:
    from datetime import datetime, timedelta, timezone
    if t is None:
        return None
    kst = timezone(timedelta(hours=9))
    return datetime.fromtimestamp(int(t), kst).strftime("%Y-%m-%dT%H:%M:%S+09:00")


# ══════════════════════════════════════════════════ 봉 탐색(관측봉만)
def first_bar_after(series, ts: int) -> int | None:
    """bar_start >= ts 인 첫 관측봉 인덱스(지연 제한 없음 — 제한은 호출자가 시각으로 판정)."""
    if series.t.size == 0:
        return None
    i = int(np.searchsorted(series.t, int(ts), side="left"))
    return i if i < series.t.size else None


def fill_px_for(series, i: int, side: str, proxy: str, extra_slip_bps: float) -> float | None:
    """프록시별 체결가(추가 슬리피지는 불리한 방향으로만)."""
    if proxy == PROXY_NEXT_OPEN:
        px = float(series.o[i])
    elif proxy == PROXY_TOUCH_WORST:
        px = float(series.h[i]) if side == "buy" else float(series.l[i])
    else:
        px = float(series.c[i])
    if not math.isfinite(px) or px <= 0:
        return None
    adj = float(extra_slip_bps) / 1e4
    if side == "buy":
        return px * (1.0 + adj)
    return px * (1.0 - adj)


def fill_ready_at(series, i: int, proxy: str, require_finalized: bool) -> tuple[int, str]:
    """그 봉의 체결가가 **관측 가능해지는 시각**(있으면 확정시각까지 지연)."""
    bar_end_or_start = int(series.t[i]) if proxy == PROXY_NEXT_OPEN else int(series.t[i]) + 60
    at = bar_end_or_start
    basis = "bar_close" if proxy != PROXY_NEXT_OPEN else "bar_open"
    if require_finalized:
        fin = series.finalized_at(i)          # 수신기록 없으면 None → 지연 가정 금지
        if fin is not None and int(fin) > at:
            at = int(fin)
            basis = "bar_close+receipt"
    return at, basis


# ══════════════════════════════════════════════════ 포트폴리오 시뮬레이터(시간순)
def run_portfolio(series_map: dict, signals: list, cost: E63.CostTable, cfg: SimConfig,
                  t_start: int, t_end: int) -> dict:
    """시간순 단일 거래집합 회계 + MTM 자산곡선. 미래 체결 결과로 현재 상태를 바꾸지 않는다.

    signals: [{signal_id, mk, cand_t, p, decision_at, ...}] — `decision_at` 순 평가.
    """
    sigs = sorted(signals, key=lambda s: (int(s["decision_at"]), -float(s.get("p") or 0.0),
                                          s["mk"], int(s.get("cand_t") or 0)))
    by_decision: dict = {}
    for s in sigs:
        by_decision.setdefault(int(s["decision_at"]), []).append(s)

    cash = float(cfg.capital_krw)
    reserved = 0.0
    orders: list = []
    trades: list = []
    blocked: list = []
    marks: list = []
    events: list = []
    cash_events: list = []
    day_count: dict = {}
    last_order_at: dict = {}
    realized = 0.0
    seq = 0

    live_orders: list = []      # ORDER_PENDING (미종결)
    positions: list = []        # POSITION_OPEN / EXIT_PENDING (미청산)
    closed_positions: list = []

    def emit(t: int, kind: str, **kw) -> int:
        nonlocal seq
        events.append({"event_seq": int(seq), "t": int(t), "event": kind, **kw})
        seq += 1
        return seq - 1

    def money(t: int, kind: str, amount: float, order_id: str, note: str = "") -> None:
        nonlocal cash
        cash += float(amount)
        cash_events.append({"t": int(t), "event_seq": int(seq), "kind": kind,
                            "amount_krw": round(float(amount), 6), "order_id": order_id,
                            "cash_after_krw": round(cash, 6), "note": note})

    def mtm(t: int) -> tuple[float, list]:
        rows, val = [], 0.0
        for p in positions:
            mp = E63.mark_price(series_map[p["mk"]], t)
            px = mp["px"] if mp["px"] is not None else p["entry_px"]
            v = float(px) * float(p["qty_remaining"])
            val += v
            rows.append({"mk": p["mk"], "order_id": p["order_id"], "qty": p["qty_remaining"],
                         "px": mp["px"], "bar_start": mp["bar_start"], "age_sec": mp["age_sec"],
                         "stale": mp["stale"], "valuable": mp["px"] is not None,
                         "value_krw": round(v, 6)})
        return val, rows

    horizon_end = int(t_end)
    t = int(t_start) - (int(t_start) % 60)
    oid = 0
    def fail_exit(pos, at: int, why: str) -> None:
        """청산 실패 1회 기록 — 포지션은 지우지 않는다(P0-2)."""
        pos["exit_attempts"].append({"at": int(at), "guard": why, "accepted": False})
        pos["exit_failed_at"] = int(at)
        pos["unresolved_reason"] = why
        pos["state_history"].append({"state": ST_EXIT_PENDING, "at": int(at),
                                     "detail": "청산 실패(%s) — 보유 유지" % why})
        emit(int(at), "EXIT_FAILED", order_id=pos["order_id"], mk=pos["mk"], guard=why)

    while t <= horizon_end:
        # ── (1) 청산 체결: 청산 예정시각이 지난 포지션의 관측봉이 **지금** 보이면 체결
        for pos in list(positions):
            target = int(pos["exit_target_at"])
            if target > t:
                continue
            if pos["state"] == ST_POSITION_OPEN:
                pos["state"] = ST_EXIT_PENDING
                pos["state_history"].append({"state": ST_EXIT_PENDING, "at": target,
                                             "detail": "청산 예정시각 도달"})
                emit(target, "EXIT_DUE", order_id=pos["order_id"], mk=pos["mk"])
            if cfg.exit_mode == "hold" and pos.get("exit_failed_at") is not None:
                continue          # 보존 모드: 첫 시도 실패 후 재시도하지 않는다(보유 유지)
            s = series_map[pos["mk"]]
            search_from = int(pos.get("retry_from") or target) if cfg.exit_mode == "retry" else target
            i = first_bar_after(s, search_from)
            if cfg.exit_mode == "hold":
                if i is not None and int(s.t[i]) - target > cfg.max_exit_first_sec:
                    i = None      # 허용 지연(300s) 밖의 봉은 첫 청산 시도 대상이 아니다
            elif i is not None and int(s.t[i]) - target > cfg.exit_retry_max_sec:
                i = None
            if i is None:
                if cfg.exit_mode == "hold":
                    if t >= target + cfg.max_exit_first_sec:
                        fail_exit(pos, t, "missing_bar")
                elif t >= target + cfg.exit_retry_max_sec:
                    pos["state"] = ST_UNRESOLVED
                    pos["state_history"].append({"state": ST_UNRESOLVED, "at": int(t),
                                                 "detail": "청산 재시도 소진(관측봉 없음)"})
                    emit(int(t), "EXIT_UNRESOLVED", order_id=pos["order_id"], mk=pos["mk"],
                         reason="no_observation")
                continue
            at, basis = fill_ready_at(s, i, cfg.fill_proxy, cfg.require_finalized)
            if at > t:
                # 이 봉은 아직 관측 불가 → 다음 분에 다시 본다(미래 결과 선반영 금지)
                continue
            lag_first = int(s.t[i]) - target
            ok, why = s.bar_guard(i, target)
            px = fill_px_for(s, i, "sell", cfg.fill_proxy, cfg.extra_slip_bps) if ok else None
            if not ok or px is None:
                if cfg.exit_mode == "hold":
                    fail_exit(pos, at, why)
                else:
                    pos["exit_attempts"].append({"at_bar": int(s.t[i]), "guard": why,
                                                 "lag_sec": int(lag_first), "accepted": False})
                    emit(int(at), "EXIT_ATTEMPT_REJECTED", order_id=pos["order_id"],
                         mk=pos["mk"], guard=why, bar_start=int(s.t[i]))
                    pos["retry_from"] = int(s.t[i]) + 60      # 이 봉은 포기, 다음 봉부터 재시도
                    if t >= target + cfg.exit_retry_max_sec:
                        pos["state"] = ST_UNRESOLVED
                        pos["state_history"].append({"state": ST_UNRESOLVED, "at": int(at),
                                                     "detail": "청산 재시도 소진(가드 %s)" % why})
                continue
            late = bool(lag_first > cfg.max_exit_first_sec)
            if late and cfg.exit_mode != "retry":
                fail_exit(pos, at, "late_beyond_first_window")
                continue
            qty = float(pos["qty_remaining"])
            sell_notional = px * qty
            buy_notional = float(pos["entry_px"]) * qty
            rt = pos["cost_row"]
            buy_side = E63.side_cost_krw(buy_notional, rt, "buy")
            sell_side = E63.side_cost_krw(sell_notional, rt, "sell")
            total_cost = buy_side["total_krw"] + sell_side["total_krw"]
            net = (sell_notional - buy_notional) - total_cost
            proceeds = sell_notional - sell_side["total_krw"]
            emit(int(at), "EXIT_FILLED", order_id=pos["order_id"], mk=pos["mk"],
                 px=round(px, 10), qty=round(qty, 10))
            money(int(at), "sell_proceeds", proceeds, pos["order_id"],
                  note="EXIT_FILLED_LATE" if late else "EXIT_FILLED")
            realized += net
            pos["state"] = ST_EXIT_FILLED_LATE if late else ST_EXIT_FILLED
            pos["state_history"].append({"state": pos["state"], "at": int(at),
                                         "detail": "체결가 %s · 지연 %ds" % (px, lag_first)})
            pos["exit_px"] = px
            pos["exit_at"] = int(at)
            pos["exit_basis"] = basis
            pos["exit_bar_start"] = int(s.t[i])
            pos["exit_lag_sec"] = int(lag_first)
            pos["sell_notional_krw"] = round(sell_notional, 6)
            pos["sell_costs"] = sell_side
            pos["buy_costs_used"] = buy_side
            pos["cost_total_krw"] = round(total_cost, 6)
            pos["net_krw"] = round(net, 6)
            pos["net_pct"] = round(net / buy_notional * 100.0, 6)
            pos["timestamps"].update({"market_event_at": int(s.t[i]),
                                      "receive_at": s.received_at(i),
                                      "finalized_at": s.finalized_at(i),
                                      "fill_exit_at": int(at),
                                      "observation_basis": basis})
            trades.append(_trade_row(pos, cfg, len(trades)))
            positions.remove(pos)
            closed_positions.append(pos)

        # ── (2) 진입 체결: 주문가능시각 이후 첫 관측봉이 **지금** 보이고 가드 통과 시 체결
        for o in list(live_orders):
            s = series_map[o["mk"]]
            i = first_bar_after(s, int(o["order_available_at"]))
            if i is None:
                if t >= int(o["order_available_at"]) + cfg.max_fill_lag_sec:
                    o["status"] = ST_UNFILLED_LAG
                    o["guard"] = E63.G_MISSING
                    o["state_history"].append({"state": ST_UNFILLED_LAG, "at": int(t),
                                               "detail": "주문가능 +%ds 내 관측봉 없음"
                                                         % cfg.max_fill_lag_sec})
                    emit(int(t), "ORDER_UNFILLED", order_id=o["order_id"], mk=o["mk"],
                         reason="lag")
                    reserved -= o["reserved_krw"]
                    o["reserved_krw"] = 0.0
                    live_orders.remove(o)
                continue
            lag = int(s.t[i]) - int(o["order_available_at"])
            if lag > cfg.max_fill_lag_sec:
                o["status"] = ST_UNFILLED_LAG
                o["guard"] = E63.G_MISSING
                o["state_history"].append({"state": ST_UNFILLED_LAG, "at": int(s.t[i]),
                                           "detail": "첫 관측봉 지연 %ds > %ds"
                                                     % (lag, cfg.max_fill_lag_sec)})
                emit(int(s.t[i]), "ORDER_UNFILLED", order_id=o["order_id"], mk=o["mk"], reason="lag")
                reserved -= o["reserved_krw"]
                o["reserved_krw"] = 0.0
                live_orders.remove(o)
                continue
            at, basis = fill_ready_at(s, i, cfg.fill_proxy, cfg.require_finalized)
            if at > t:
                continue
            ok, why = s.bar_guard(i, int(o["order_available_at"]))
            px = fill_px_for(s, i, "buy", cfg.fill_proxy, cfg.extra_slip_bps) if ok else None
            if not ok or px is None:
                o["status"] = ST_REJECTED
                o["guard"] = why
                o["bar_start"] = int(s.t[i])
                o["state_history"].append({"state": ST_REJECTED, "at": int(at),
                                           "detail": "가드 %s · 봉 %s" % (why, kst_of(int(s.t[i])))})
                emit(int(at), "ORDER_REJECTED", order_id=o["order_id"], mk=o["mk"], guard=why)
                reserved -= o["reserved_krw"]
                o["reserved_krw"] = 0.0
                live_orders.remove(o)
                continue
            bar_notional = px * float(s.v[i])
            cap = E63.PARTICIPATION_CAP * bar_notional
            want = float(o["notional_target_krw"])
            if cap <= 0 or (want > cap and cap < want * E63.MIN_NOTIONAL_FRAC):
                o["status"] = ST_UNFILLED_UNOBS
                o["guard"] = E63.G_NOVOL if bar_notional <= 0 else E63.G_LIQUIDITY
                o["bar_start"] = int(s.t[i])
                o["state_history"].append({"state": ST_UNFILLED_UNOBS, "at": int(at),
                                           "detail": "봉 유동성 부족(참여율 10퍼센트 상한 %.0f원)" % cap})
                emit(int(at), "ORDER_UNFILLED", order_id=o["order_id"], mk=o["mk"],
                     reason=o["guard"])
                reserved -= o["reserved_krw"]
                o["reserved_krw"] = 0.0
                live_orders.remove(o)
                continue
            filled = min(want, cap) if cap > 0 else 0.0
            partial = bool(filled < want)
            qty = filled / px
            if not math.isfinite(qty) or qty <= 0:
                o["status"] = ST_UNFILLED_UNOBS
                o["guard"] = E63.G_QTY
                o["state_history"].append({"state": ST_UNFILLED_UNOBS, "at": int(at),
                                           "detail": "수량 계산 실패"})
                emit(int(at), "ORDER_UNFILLED", order_id=o["order_id"], mk=o["mk"], reason="qty")
                reserved -= o["reserved_krw"]
                o["reserved_krw"] = 0.0
                live_orders.remove(o)
                continue
            buy_costs = E63.side_cost_krw(filled, o["cost_row"], "buy")
            emit(int(at), "ORDER_FILLED", order_id=o["order_id"], mk=o["mk"],
                 px=round(px, 10), qty=round(qty, 10), partial=partial)
            money(int(at), "buy_principal", -filled, o["order_id"], note="체결 대금")
            money(int(at), "buy_cost", -buy_costs["total_krw"], o["order_id"], note="수수료+스프레드+충격")
            reserved -= o["reserved_krw"]
            o["reserved_krw"] = 0.0
            o["status"] = ST_PARTIAL if partial else ST_FILLED
            o["guard"] = E63.G_OK
            o["bar_start"] = int(s.t[i])
            o["fill_at"] = int(at)
            o["fill_px"] = px
            o["qty"] = qty
            o["filled_krw"] = round(filled, 6)
            o["unfilled_krw"] = round(want - filled, 6)
            o["fill_lag_sec"] = int(at) - int(o["order_available_at"])
            o["partial"] = partial
            o["fill_basis"] = basis
            o["state_history"].append({"state": o["status"], "at": int(at),
                                       "detail": "체결가 %s · 지연 %ds · %s"
                                                 % (px, o["fill_lag_sec"], basis)})
            o["state_history"].append({"state": ST_POSITION_OPEN, "at": int(at),
                                       "detail": "보유 시작"})
            o["timestamps"].update({"market_event_at": int(s.t[i]),
                                    "receive_at": s.received_at(i),
                                    "finalized_at": s.finalized_at(i),
                                    "fill_exit_at": int(at),
                                    "observation_basis": basis})
            live_orders.remove(o)
            day_count[day_kst(int(at))] = day_count.get(day_kst(int(at)), 0) + 1
            last_order_at[o["mk"]] = int(at)
            pos = {"order_id": o["order_id"], "signal_id": o["signal_id"], "mk": o["mk"],
                   "entry_px": px, "fill_at": int(at), "qty": qty, "qty_remaining": qty,
                   "entry_krw": round(filled, 6), "buy_costs": buy_costs,
                   "exit_target_at": int(at) + cfg.hold_min * 60,
                   "decision_at": int(o["decision_at"]),
                   "order_available_at": int(o["order_available_at"]),
                   "cost_row": o["cost_row"], "state": ST_POSITION_OPEN,
                   "state_history": list(o["state_history"]),
                   "exit_attempts": [],
                   "timestamps": dict(o["timestamps"])}
            positions.append(pos)
            o["position_id"] = o["order_id"]

        # ── (3) 신규 신호(판단시각 == t): 주문 접수만. 현금은 예약만 하고 빼지 않는다
        for s in by_decision.get(t, []):
            mk = s["mk"]
            d = day_kst(t)
            occupied = len(positions) + len(live_orders)
            reason = None
            if day_count.get(d, 0) >= cfg.daily_cap:
                reason = "daily_cap_%d" % cfg.daily_cap
            elif any(p["mk"] == mk for p in positions) or any(o["mk"] == mk for o in live_orders):
                reason = "already_holding"
            elif mk in last_order_at and t - int(last_order_at[mk]) < cfg.symbol_cooldown_min * 60:
                reason = "symbol_cooldown"
            elif occupied >= cfg.max_slots:
                reason = "slot_full" if len(positions) >= cfg.max_slots else "slot_pending"
            elif cash - reserved < cfg.slot_krw - 1e-9:
                reason = "insufficient_cash"
            if reason:
                blocked.append({"signal_id": s["signal_id"], "mk": mk, "decision_at": int(t),
                                "cand_t": s.get("cand_t"), "p": s.get("p"), "reason": reason,
                                "n_open": len(positions), "n_pending": len(live_orders),
                                "cash_krw": round(cash, 6), "reserved_krw": round(reserved, 6)})
                emit(int(t), "SIGNAL_BLOCKED", signal_id=s["signal_id"], mk=mk, reason=reason)
                continue
            oid += 1
            notional = min(cfg.slot_krw, cash - reserved)
            rt = cost.round_trip(mk, cfg.scenario)
            est_cost = E63.side_cost_krw(notional, rt, "buy")["total_krw"]
            order = {"order_id": "O%04d" % oid, "signal_id": s["signal_id"], "mk": mk,
                     "side": "buy", "type": "market", "decision_at": int(t),
                     "cand_t": s.get("cand_t"), "p": s.get("p"),
                     "order_available_at": int(t),
                     "notional_target_krw": round(notional, 6),
                     "status": ST_ORDER_PENDING, "guard": E63.G_OK,
                     "fill_at": None, "fill_px": None, "qty": 0.0,
                     "filled_krw": None, "unfilled_krw": None, "fill_lag_sec": None,
                     "partial": False, "fill_proxy": cfg.fill_proxy,
                     "bar_start": None, "reserved_krw": round(notional + est_cost, 6),
                     "cost_row": rt,
                     "state_history": [{"state": ST_SIGNAL, "at": int(t), "detail": "후보 p=%s"
                                        % str(s.get("p"))},
                                       {"state": ST_ORDER_PENDING, "at": int(t),
                                        "detail": "주문가능 %s · 예약 %.0f원"
                                                  % (kst_of(int(t)), notional + est_cost)}],
                     "timestamps": {"market_event_at": None, "receive_at": None,
                                    "finalized_at": None, "decision_at": int(t),
                                    "order_available_at": int(t), "fill_exit_at": None}}
            reserved += order["reserved_krw"]
            orders.append(order)
            live_orders.append(order)
            emit(int(t), "ORDER_PLACED", order_id=order["order_id"], mk=mk,
                 notional=round(notional, 6), reserved_after=round(reserved, 6))

        # ── (4) 평가 마크(청산·진입 체결이 모두 반영된 뒤)
        if t % cfg.mark_every_sec == 0:
            open_val, rows = mtm(t)
            marks.append({"t": int(t), "event": "equity_snapshot", "cash_krw": round(cash, 6),
                          "reserved_krw": round(reserved, 6),
                          "open_value_krw": round(open_val, 6),
                          "equity_krw": round(cash + open_val, 6),
                          "n_open": len(positions), "n_pending": len(live_orders)})
            for r in rows:
                marks.append({"t": int(t), "event": "mark", **r})
        t += cfg.mark_every_sec

    # ── 데이터 종료: 남은 포지션은 삭제하지 않는다
    for pos in positions:
        s = series_map[pos["mk"]]
        mp = E63.mark_price(s, t_end)
        px = mp["px"]
        pos["state"] = ST_UNRESOLVED if (pos["state"] == ST_EXIT_PENDING or pos["state"] == ST_UNRESOLVED) \
            else ST_OPEN_AT_END
        pos["state_history"].append({"state": pos["state"], "at": int(t_end),
                                     "detail": "데이터 종료 시점 보유 유지"})
        pos["mtm_px_at_end"] = px
        pos["mtm_value_krw"] = round(float(px or pos["entry_px"]) * pos["qty_remaining"], 6)
        pos["mtm_valuable"] = px is not None
        if px is not None:
            bc = E63.side_cost_krw(float(pos["entry_px"]) * pos["qty_remaining"],
                                   pos["cost_row"], "buy")
            pos["unrealized_krw"] = round(float(px) * pos["qty_remaining"]
                                          - pos["entry_krw"] - bc["total_krw"], 6)
            pos["unrealized_pct"] = round(pos["unrealized_krw"] / pos["entry_krw"] * 100.0, 6)
        else:
            pos["unrealized_krw"] = None
            pos["unrealized_pct"] = None
        trades.append(_open_trade_row(pos, cfg, t_end, len(trades)))

    # ── 미종결 주문(체결도 미체결도 아닌 상태로 끝난 경우 — 시간 안에 판정 못함)
    for o in live_orders:
        o["status"] = "PENDING_AT_DATA_END"
        o["state_history"].append({"state": "PENDING_AT_DATA_END", "at": int(t_end),
                                   "detail": "데이터 종료까지 관측봉 없음(미래 미사용)"})
        reserved -= o["reserved_krw"]
        o["reserved_krw"] = 0.0

    eq_curve = [(m["t"], float(m["equity_krw"])) for m in marks if m["event"] == "equity_snapshot"]
    eq_curve.sort(key=lambda x: x[0])
    if not eq_curve:
        eq_curve = [(int(t_end), float(cash))]
    mdd_mtm = E63.compute_mdd(eq_curve, cfg.capital_krw)
    real_curve = [(int(t_start), float(cfg.capital_krw))]
    run = float(cfg.capital_krw)
    for tr in sorted([x for x in trades if x["status"] in (ST_EXIT_FILLED, ST_EXIT_FILLED_LATE)],
                     key=lambda x: x["exit_at"]):
        run += float(tr["net_krw"])
        real_curve.append((int(tr["exit_at"]), run))
    real_curve.append((max(int(t_end), real_curve[-1][0] + 1), run))
    mdd_real = E63.compute_mdd(real_curve, cfg.capital_krw)

    open_val_end = sum(float(p.get("mtm_value_krw") or 0.0) for p in positions)
    equity_end = float(cash) + open_val_end
    return {"orders": orders, "trades": trades, "blocked": blocked, "marks": marks,
            "events": events, "cash_events": cash_events,
            "cash_end": round(cash, 6), "reserved_end": round(reserved, 6),
            "open_value_end_krw": round(open_val_end, 6),
            "equity_end_krw": round(equity_end, 6),
            "realized_krw": round(realized, 6),
            "n_signals": len(sigs), "n_orders": len(orders),
            "n_filled": sum(1 for o in orders if o["status"] in (ST_FILLED, ST_PARTIAL)),
            "n_partial": sum(1 for o in orders if o["status"] == ST_PARTIAL),
            "n_unfilled": sum(1 for o in orders if o["status"] in (ST_UNFILLED_LAG, ST_UNFILLED_UNOBS)),
            "n_rejected": sum(1 for o in orders if o["status"] == ST_REJECTED),
            "n_blocked": len(blocked),
            "n_exit_late": sum(1 for p in closed_positions if p["state"] == ST_EXIT_FILLED_LATE),
            "n_unresolved": sum(1 for p in positions if p["state"] == ST_UNRESOLVED),
            "n_open_at_end": sum(1 for p in positions if p["state"] == ST_OPEN_AT_END),
            "unresolved": [{k: p.get(k) for k in
                            ("order_id", "mk", "qty_remaining", "entry_px", "entry_krw",
                             "fill_at", "exit_target_at", "state", "mtm_px_at_end",
                             "mtm_value_krw", "mtm_valuable", "unrealized_krw", "unrealized_pct",
                             "exit_attempts", "cost_row")} for p in positions],
            "unfilled_by_guard": _count(orders, "guard", exclude_status=(ST_FILLED, ST_PARTIAL)
                                        + (ST_REJECTED,)),
            "rejected_by_guard": _count([o for o in orders if o["status"] == ST_REJECTED], "guard"),
            "equity_curve_mtm": [{"t": a, "equity_krw": round(b, 6)} for a, b in eq_curve],
            "equity_curve_realized": [{"t": a, "equity_krw": round(b, 6)} for a, b in real_curve],
            "mdd_mtm": mdd_mtm, "mdd_realized": mdd_real,
            "config": cfg.public(),
            "hold_min": int(cfg.hold_min)}


def _count(rows: list, key: str, exclude_status: tuple = ()) -> dict:
    out: dict = {}
    for r in rows:
        if r.get("status") in exclude_status:
            continue
        k = str(r.get(key))
        out[k] = out.get(k, 0) + 1
    return out


def _trade_row(pos: dict, cfg: SimConfig, n: int) -> dict:
    buy_notional = float(pos["entry_px"]) * float(pos["qty_remaining"])
    costs = pos["sell_costs"]
    bc = pos["buy_costs_used"]
    total_cost = bc["total_krw"] + costs["total_krw"]
    gross = float(pos["sell_notional_krw"]) - buy_notional
    return {"trade_id": "T64_%04d" % int(n),
            "signal_id": pos["signal_id"], "order_id": pos["order_id"], "mk": pos["mk"],
            "entry_at": int(pos["fill_at"]), "exit_at": int(pos["exit_at"]),
            "entry_px": float(pos["entry_px"]), "exit_px": float(pos["exit_px"]),
            "qty": float(pos["qty_remaining"]), "hold_min": cfg.hold_min,
            "gross_krw": round(gross, 6), "cost_krw": round(total_cost, 6),
            "net_krw": round(gross - total_cost, 6),
            "gross_pct": round(gross / buy_notional * 100.0, 6),
            "net_pct": round((gross - total_cost) / buy_notional * 100.0, 6),
            "cost_pct": round(total_cost / buy_notional * 100.0, 6),
            "cost_components": {"buy_fee_krw": bc["fee_krw"], "buy_spread_krw": bc["spread_krw"],
                                "buy_impact_krw": bc["impact_krw"],
                                "sell_fee_krw": costs["fee_krw"],
                                "sell_spread_krw": costs["spread_krw"],
                                "sell_impact_krw": costs["impact_krw"],
                                "total_krw": round(total_cost, 6)},
            "cost_scenario": pos["cost_row"]["scenario"],
            "cost_row": pos["cost_row"],
            "status": pos["state"], "exit_lag_sec": int(pos["exit_lag_sec"]),
            "exit_target_at": int(pos["exit_target_at"]),
            "fill_proxy": cfg.fill_proxy,
            "timestamps": pos["timestamps"]}


def _open_trade_row(pos: dict, cfg: SimConfig, t_end: int, n: int) -> dict:
    return {"trade_id": "T64_%04d" % int(n),
            "signal_id": pos["signal_id"], "order_id": pos["order_id"], "mk": pos["mk"],
            "entry_at": int(pos["fill_at"]), "exit_at": None,
            "entry_px": float(pos["entry_px"]), "exit_px": None,
            "qty": float(pos["qty_remaining"]), "hold_min": cfg.hold_min,
            "gross_krw": None, "cost_krw": None, "net_krw": None,
            "gross_pct": None, "net_pct": None, "cost_pct": None,
            "cost_components": None, "cost_scenario": pos["cost_row"]["scenario"],
            "cost_row": pos["cost_row"], "status": pos["state"],
            "exit_target_at": int(pos["exit_target_at"]),
            "mtm_px_at_end": pos.get("mtm_px_at_end"),
            "mtm_value_krw": pos.get("mtm_value_krw"),
            "unrealized_krw": pos.get("unrealized_krw"),
            "unrealized_pct": pos.get("unrealized_pct"),
            "fill_proxy": cfg.fill_proxy,
            "timestamps": pos["timestamps"]}


# ══════════════════════════════════════════════════ 성과 집계
def metrics(led: dict, capital: float = CAPITAL_KRW) -> dict:
    tr = led["trades"]
    mat = [t for t in tr if t["status"] in (ST_EXIT_FILLED, ST_EXIT_FILLED_LATE)]
    open_rows = [t for t in tr if t["status"] in (ST_UNRESOLVED, ST_OPEN_AT_END)]
    n_sig = max(int(led.get("n_signals") or 0), 1)
    out = {"n_signals": int(led.get("n_signals") or 0), "n_orders": led["n_orders"],
           "n_filled": led["n_filled"], "n_partial": led["n_partial"],
           "n_unfilled": led["n_unfilled"], "n_rejected": led["n_rejected"],
           "n_blocked": led["n_blocked"],
           "n_trades_mature": len(mat),
           "n_exit_late": int(led.get("n_exit_late") or 0),
           "n_trades_open_at_end": len(open_rows),
           "open_by_status": _count(open_rows, "status", ()),
           "fill_rate_pct": round(len(mat) / max(led["n_orders"], 1) * 100.0, 2),
           "signal_to_fill_pct": round(len(mat) / n_sig * 100.0, 2),
           "blocked_reasons": _count(led["blocked"], "reason", ()),
           "fill_guard_reasons": led.get("unfilled_by_guard") or {},
           "reject_guard_reasons": led.get("rejected_by_guard") or {}}
    if mat:
        net = np.array([t["net_pct"] for t in mat], dtype=float)
        gross = np.array([t["gross_pct"] for t in mat], dtype=float)
        days = [day_kst(int(t["exit_at"])) for t in mat]
        syms = [t["mk"] for t in mat]
        lo, hi, mean = E63.boot_ci_2way(net, days, syms)
        out["per_trade"] = {"net_pct_mean": mean, "net_pct_ci95": [lo, hi],
                            "net_pct_median": round(float(np.median(net)), 4),
                            "gross_pct_mean": round(float(gross.mean()), 4),
                            "cost_pct_mean": round(float(np.mean([t["cost_pct"] for t in mat])), 4),
                            "win_rate": round(float((net > 0).mean()), 4),
                            "net_krw_total": round(float(sum(t["net_krw"] for t in mat)), 1),
                            "net_pct_sum": round(float(net.sum()), 4),
                            "exit_lag_median_sec": int(np.median([t["exit_lag_sec"] for t in mat]))}
        out["per_order"] = {"n_orders": led["n_orders"],
                            "net_krw_per_order": round(float(sum(t["net_krw"] for t in mat))
                                                       / max(led["n_orders"], 1), 1)}
        out["per_signal"] = {"n_signals": int(led.get("n_signals") or 0),
                             "net_krw_per_signal": round(float(sum(t["net_krw"] for t in mat)) / n_sig, 1),
                             "executed_pct": round(len(mat) / n_sig * 100.0, 2)}
    else:
        out["per_trade"] = {"n": 0}
        out["per_order"] = {"n_orders": led["n_orders"]}
        out["per_signal"] = {"n_signals": int(led.get("n_signals") or 0)}
    unreal = sum(float(r.get("unrealized_krw") or 0.0) for r in open_rows)
    out["portfolio"] = {"start_krw": capital, "end_krw": led["equity_end_krw"],
                        "cash_end_krw": led["cash_end"],
                        "open_value_end_krw": led["open_value_end_krw"],
                        "ret_pct": round((led["equity_end_krw"] / capital - 1.0) * 100.0, 4),
                        "realized_krw": led["realized_krw"],
                        "unrealized_krw": round(unreal, 6),
                        "reconciliation_gap_krw":
                            round(led["equity_end_krw"] - capital - led["realized_krw"] - unreal, 6),
                        "n_open_at_end": led["n_open_at_end"] + led["n_unresolved"],
                        "mdd_mtm": led["mdd_mtm"], "mdd_realized": led["mdd_realized"],
                        "mdd_understatement_krw":
                            round((led["mdd_realized"].get("mdd_krw") or 0.0)
                                  - (led["mdd_mtm"].get("mdd_krw") or 0.0), 6)}
    return out


# ══════════════════════════════════════════════════ 시간순 정합 검증(원장 기준)
def audit_ledger_causality(led: dict) -> dict:
    """원장만으로 (a) 현금 사건 시각 (b) 상태전이 순서를 검증."""
    viol_cash = []
    for ce in led["cash_events"]:
        oid = ce["order_id"]
        o = next((x for x in led["orders"] if x["order_id"] == oid), None)
        if o is None:
            viol_cash.append({"order_id": oid, "why": "unknown_order"})
            continue
        if ce["kind"] == "buy_principal" or ce["kind"] == "buy_cost":
            if o.get("fill_at") is None or int(ce["t"]) < int(o["fill_at"]):
                viol_cash.append({"order_id": oid, "kind": ce["kind"], "t": ce["t"],
                                  "fill_at": o.get("fill_at")})
        else:
            tr = next((x for x in led["trades"] if x["order_id"] == oid
                       and x["status"] in (ST_EXIT_FILLED, ST_EXIT_FILLED_LATE)), None)
            if tr is None or int(ce["t"]) < int(tr["exit_at"]):
                viol_cash.append({"order_id": oid, "kind": ce["kind"], "t": ce["t"],
                                  "exit_at": (tr or {}).get("exit_at")})
    viol_seq = []
    for o in led["orders"]:
        hist = o.get("state_history") or []
        times = [h["at"] for h in hist]
        if any(times[i] > times[i + 1] for i in range(len(times) - 1)):
            viol_seq.append({"order_id": o["order_id"], "why": "state_time_not_monotone",
                             "history": hist})
        names = [h["state"] for h in hist]
        if ST_ORDER_PENDING in names and o["status"] in (ST_FILLED, ST_PARTIAL):
            i_sig = names.index(ST_SIGNAL) if ST_SIGNAL in names else -1
            i_pen = names.index(ST_ORDER_PENDING)
            if not (i_sig < i_pen):
                viol_seq.append({"order_id": o["order_id"], "why": "signal_after_pending"})
            if o.get("fill_at") is not None and o["fill_at"] < o["decision_at"]:
                viol_seq.append({"order_id": o["order_id"], "why": "fill_before_decision"})
    buy_events = [e for e in led["events"] if e["event"] == "ORDER_FILLED"]
    pre_fill_cash = []
    for e in buy_events:
        o = next((x for x in led["orders"] if x["order_id"] == e["order_id"]), None)
        if o and o.get("fill_at") is not None and int(e["t"]) != int(o["fill_at"]):
            pre_fill_cash.append({"order_id": e["order_id"], "event_t": e["t"],
                                  "fill_at": o["fill_at"]})
    return {"n_cash_events": len(led["cash_events"]), "n_cash_time_violations": len(viol_cash),
            "cash_violations": viol_cash[:10],
            "n_state_order_violations": len(viol_seq), "state_violations": viol_seq[:10],
            "n_fill_event_time_mismatch": len(pre_fill_cash), "fill_mismatch": pre_fill_cash[:10],
            "event_seq_monotone": bool(all(led["events"][i]["event_seq"] < led["events"][i + 1]["event_seq"]
                                           for i in range(len(led["events"]) - 1))),
            "time_monotone": bool(all(led["events"][i]["t"] <= led["events"][i + 1]["t"]
                                      for i in range(len(led["events"]) - 1))),
            "ok": bool(not viol_cash and not viol_seq and not pre_fill_cash)}


# ══════════════════════════════════════════════════ 원장 독립 재현
def replay_from_ledger(led: dict, capital: float = CAPITAL_KRW) -> dict:
    """주문·거래·마크만으로 현금·보유·손익·자산곡선 재계산(엔진 계산과 독립 경로)."""
    cash = float(capital)
    realized = 0.0
    diffs = []
    pos = {}
    for o in sorted([x for x in led["orders"] if x["status"] in (ST_FILLED, ST_PARTIAL)],
                    key=lambda x: (x["fill_at"], x["order_id"])):
        buy_n = float(o["fill_px"]) * float(o["qty"])
        sc = E63.side_cost_krw(buy_n, o["cost_row"], "buy")
        if abs((buy_n + sc["total_krw"]) - (float(o["filled_krw"]) + sc["total_krw"])) > 1e-5:
            diffs.append({"order_id": o["order_id"], "field": "filled_krw",
                          "engine": o["filled_krw"], "replay": round(buy_n, 6)})
        cash -= buy_n + sc["total_krw"]
        pos[o["order_id"]] = {"buy_n": buy_n, "cost_row": o["cost_row"], "qty": float(o["qty"])}
    for tr in sorted([x for x in led["trades"]
                      if x["status"] in (ST_EXIT_FILLED, ST_EXIT_FILLED_LATE)],
                     key=lambda x: x["exit_at"]):
        p = pos.pop(tr["order_id"], None)
        if p is None:
            diffs.append({"trade_id": tr["trade_id"], "field": "position_missing"})
            continue
        sell_n = float(tr["exit_px"]) * float(tr["qty"])
        sc_s = E63.side_cost_krw(sell_n, p["cost_row"], "sell")
        sc_b = E63.side_cost_krw(p["buy_n"], p["cost_row"], "buy")
        net = (sell_n - p["buy_n"]) - sc_b["total_krw"] - sc_s["total_krw"]
        if abs(round(net, 2) - float(tr["net_krw"])) > 1e-2:
            diffs.append({"trade_id": tr["trade_id"], "field": "net_krw",
                          "engine": tr["net_krw"], "replay": round(net, 4)})
        cash += sell_n - sc_s["total_krw"]
        realized += net
    # 미청산 포지션 평가액(원장의 mtm 값)
    open_val = 0.0
    for oid, p in pos.items():
        row = next((x for x in led["trades"] if x["order_id"] == oid
                    and x["status"] in (ST_UNRESOLVED, ST_OPEN_AT_END)), None)
        if row is None:
            diffs.append({"order_id": oid, "field": "open_row_missing"})
            continue
        open_val += float(row.get("mtm_value_krw") or 0.0)
    curve = [(int(m["t"]), float(m["equity_krw"])) for m in led["marks"]
             if m.get("event") == "equity_snapshot"]
    curve.sort(key=lambda x: x[0])
    if not curve:
        curve = [(0, cash + open_val)]
    mdd = E63.compute_mdd(curve, capital)
    return {"cash_end": round(cash, 6), "realized_krw": round(realized, 6),
            "open_positions_after_replay": len(pos), "open_value_krw": round(open_val, 6),
            "equity_end_krw": round(cash + open_val, 6),
            "mdd_mtm": mdd, "diffs": diffs, "n_diffs": len(diffs),
            "matches_engine": bool(len(diffs) == 0
                                   and abs(cash - float(led["cash_end"])) <= 1e-4
                                   and abs(realized - float(led["realized_krw"])) <= 1e-2
                                   and abs((cash + open_val) - float(led["equity_end_krw"])) <= 1e-3)}
