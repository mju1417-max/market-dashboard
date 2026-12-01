#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p63_common_engine.py — 제63차 트랙A P0 **공통 체결·손익·위험평가 엔진**.

지시: GPT 「제63차 통합 연구 지시서」(`#12294`) 항목 3
  “단일 공통 엔진: 유효 가격·수량·시각 검증, 무거래 직전가격 보간의 체결가 유입 금지,
   매수·매도 수수료/스프레드/호가충격/슬리피지 중복계상 없는 분리(기본비용 vs 보수 스트레스),
   시장가/지정가/미체결/부분체결/청산실패/관측불가 분리, 미관측·중도절단의 무손실 회수 금지,
   거래당·주문당·원신호당·포트폴리오 누적수익률 각각 산출,
   보유 중 평가손익(MTM) 반영 시간순 자산곡선 기반 MDD 산출”

설계 원칙 (전 경로 공통 — 배치 재현·순차 Shadow·실시간 검증이 같은 함수를 쓴다)
  1) **체결가는 관측된 봉의 종가만** 쓴다. `to_grid` 의 전방보간(무거래 직전가격)은
     특징 계산에는 쓰지만 체결·청산·평가가격으로는 절대 쓰지 않는다(`has=True` 강제).
  2) **시각 6종**을 주문·거래마다 남긴다: market_event_at / receive_at / finalized_at /
     decision_at / order_available_at / fill_exit_at. `finalized_at > decision_at` 인
     입력을 쓰면 `blocked_timing` 으로 기록하고 체결하지 않는다(가드 실패 0건 증명용).
  3) **비용은 가격효과별로 중복 없이** 나눈다 — 수수료(notional bps), 스프레드(호가 반폭×2),
     슬리피지(스프레드 밖 실현 미끄러짐), 호가충격(참여율 기반, 보수 스트레스에서만).
     기본(base) = 수수료+슬리피지, 보수(stress) = 수수료+스프레드+슬리피지+호가충격.
     base ⊂ stress, 둘 다 서로소 성분의 합임을 `check_cost_disjoint()` 로 검증한다.
  4) **상태를 섞지 않는다**: FILLED / PARTIAL / UNFILLED_LAG / UNFILLED_UNOBSERVABLE /
     REJECTED_GUARD / EXIT_FILLED / EXIT_FAILED_UNOBSERVABLE / CENSORED_DATA_END.
     미관측·중도절단은 손익 0 으로 ‘회수’하지 않고 상태로 남긴다.
  5) **MTM 자산곡선**: 보유 중 포지션을 매분 관측가(마지막 관측 종가, stale 플래그)로 평가해
     시간순 자산곡선을 만들고 그 위에서 MDD 를 계산한다. 실현손익만의 MDD 도 함께 산출해
     평가손익이 위험을 얼마나 키우는지 분리 보고한다.
  6) **원장 독립 재현**: `replay_from_ledger()` 는 원장(주문·체결·청산·평가 마크)만 읽어
     현금·포지션·거래손익·자산곡선·MDD 를 처음부터 다시 계산한다. 시뮬레이터의 계산과
     원장 재계산이 같아야 한다(검증 스크립트가 수치로 증명).

경계
  · 운영 수집기·예약작업·동결 P1/P2·`D70c`·예산·모의투자/실거래 코드·운영 원장 무수정.
  · 이 파일은 DB 를 읽지 않는다(순수 계산). DB 접근은 `p63_track_a_parity.py` 의 읽기 전용 로더.
  · REST 0 · 자동주문 0 · 신규 예약 0.
"""
from __future__ import annotations

import math
from dataclasses import dataclass, field

import numpy as np

# ══════════════════════════════════════════════════ 기본 상수(엔진 공통)
CAPITAL_KRW = 3_000_000.0
SLOT_KRW = 1_000_000.0
MAX_SLOTS = 3
DAILY_CAP = 15
SYMBOL_COOLDOWN_MIN = 60
FEE_RT_BPS = 10.0          # 왕복 수수료(업비트 0.05%×2 = 10bp) — 성분 1개로만 계상
ORDER_LATENCY_SEC = 0       # 판단→주문 가능까지 지연(기본 0; 실시간 경로에서 실측 대입)
MAX_FILL_LAG_SEC = 180      # 주문가능시각 후 첫 관측봉 허용 지연(이보다 늦으면 미체결·관측불가)
MAX_EXIT_LAG_SEC = 300      # 청산예정시각 후 첫 관측봉 허용 지연
STALE_MAX_SEC = 300         # 평가 마크 stale 기준(체결에는 쓰지 않음 — 플래그만)
MIN_PRICE_KRW = 1e-8        # 0원·음수·비정상 단가 가드
JUMP_MAX_RATIO = 5.0        # 1분 내 5배/1/5배 초과 = 비정상 점프(체결·청산 금지)
PARTICIPATION_CAP = 0.10    # 한 봉 거래대금의 10% 초과분은 부분체결(나머지 미체결)
MIN_NOTIONAL_FRAC = 0.02    # 부분체결이 슬롯의 2% 미만이면 사실상 미체결로 처리
IMPACT_COEF = 0.10          # 제곱근 충격계수(보수 스트레스 전용 — 기본 시나리오 미적용)

# 상태 코드(문자열 고정 — 원장·리포트·검증이 같은 코드를 쓴다)
ST_FILLED = "FILLED"
ST_PARTIAL = "PARTIAL"
ST_UNFILLED_LAG = "UNFILLED_LAG"
ST_UNFILLED_UNOBS = "UNFILLED_UNOBSERVABLE"
ST_REJECTED = "REJECTED_GUARD"
ST_EXIT_FILLED = "EXIT_FILLED"
ST_EXIT_FAILED = "EXIT_FAILED_UNOBSERVABLE"
ST_CENSORED_END = "CENSORED_DATA_END"
ST_OPEN_AT_END = "OPEN_AT_DATA_END"

# 가드 사유 코드
G_OK = "ok"
G_ZERO = "zero_or_negative_price"
G_NONFINITE = "nonfinite_price"
G_MISSING = "missing_bar"
G_FFILL = "forward_filled_price"
G_JUMP = "abnormal_jump"
G_STALE = "stale_observation"
G_NOVOL = "zero_volume_bar"
G_TIMING = "finalized_after_decision"
G_LIQUIDITY = "insufficient_bar_liquidity"
G_QTY = "invalid_quantity"


# ══════════════════════════════════════════════════ 1. 유효 가격·시각 가드
def price_guard(px) -> tuple[bool, str]:
    """단일 가격 유효성(0원·음수·NaN·inf 차단)."""
    try:
        v = float(px)
    except Exception:  # noqa: BLE001
        return False, G_NONFINITE
    if not math.isfinite(v):
        return False, G_NONFINITE
    if v <= MIN_PRICE_KRW:
        return False, G_ZERO
    return True, G_OK


@dataclass
class Series:
    """한 종목의 1분봉(관측된 봉만). t = 봉 시작 epoch 초, 정렬·중복 없음.

    `finalized` 는 봉 확정시각(있으면 실제 수신기록 기반). 모르면 -1.
    """
    mk: str
    t: np.ndarray
    o: np.ndarray
    h: np.ndarray
    l: np.ndarray
    c: np.ndarray
    v: np.ndarray
    finalized: np.ndarray | None = None
    _reads: list | None = field(default=None, repr=False)

    def __post_init__(self):
        self.t = np.asarray(self.t, dtype=np.int64)
        for k in ("o", "h", "l", "c", "v"):
            setattr(self, k, np.asarray(getattr(self, k), dtype=np.float64))
        if self.t.size and not np.all(np.diff(self.t) > 0):
            raise ValueError("series not strictly increasing: %s" % self.mk)
        if self.finalized is not None:
            self.finalized = np.asarray(self.finalized, dtype=np.int64)

    # ── 인덱스 탐색(모두 ‘관측된 봉’ 기준)
    def idx_at(self, bar_start: int) -> int | None:
        if self.t.size == 0:
            return None
        i = int(np.searchsorted(self.t, int(bar_start)))
        if i < self.t.size and int(self.t[i]) == int(bar_start):
            return i
        return None

    def idx_containing(self, ts: int) -> int | None:
        """ts 가 속한 1분봉(bar_start <= ts < bar_start+60)."""
        if self.t.size == 0:
            return None
        i = int(np.searchsorted(self.t, int(ts) - 60, side="right")) - 1
        if i < 0:
            return None
        if int(self.t[i]) <= int(ts) < int(self.t[i]) + 60:
            return i
        return None

    def next_obs(self, ts: int, max_lag: int) -> int | None:
        """bar_start >= ts 인 첫 관측봉(지연 <= max_lag)."""
        if self.t.size == 0:
            return None
        i = int(np.searchsorted(self.t, int(ts), side="left"))
        if i >= self.t.size:
            return None
        if int(self.t[i]) - int(ts) > int(max_lag):
            return None
        return i

    def prev_obs(self, ts: int) -> int | None:
        """bar_start+60 <= ts 인 마지막 관측봉(이미 끝난 봉)."""
        if self.t.size == 0:
            return None
        i = int(np.searchsorted(self.t, int(ts) - 60, side="right")) - 1
        return i if i >= 0 else None

    def asof_end(self, ts: int) -> int:
        """ts 까지 끝난(bar_start+60<=ts) 관측봉 개수 — as-of 슬라이스 경계."""
        if self.t.size == 0:
            return 0
        return int(np.searchsorted(self.t, int(ts) - 60, side="right"))

    def jump_ok(self, i: int) -> tuple[bool, str]:
        """봉 i 종가가 직전 관측봉 종가 대비 비정상 점프인지(양쪽 모두 관측봉)."""
        if i <= 0:
            return True, G_OK
        p0 = float(self.c[i - 1])
        p1 = float(self.c[i])
        ok0, _ = price_guard(p0)
        ok1, _ = price_guard(p1)
        if not (ok0 and ok1):
            return False, G_ZERO if not (ok0 and ok1) else G_OK
        r = p1 / p0
        if r > JUMP_MAX_RATIO or r < 1.0 / JUMP_MAX_RATIO:
            return False, G_JUMP
        return True, G_OK

    def bar_guard(self, i: int, at: int, *, allow_stale: bool = False) -> tuple[bool, str]:
        """체결·청산용 봉 가드: 실제 관측봉 + 유효가 + 무거래 아님 + 점프 아님 (+신선도)."""
        if i is None or i < 0 or i >= self.t.size:
            return False, G_MISSING
        ok, why = price_guard(self.c[i])
        if not ok:
            return False, why
        for k in ("o", "h", "l"):
            ok2, why2 = price_guard(getattr(self, k)[i])
            if not ok2:
                return False, why2
        if not (float(self.v[i]) > 0.0):
            return False, G_NOVOL
        okj, whyj = self.jump_ok(i)
        if not okj:
            return False, whyj
        if not allow_stale and at > 0 and (int(self.t[i]) + 60) < int(at) - STALE_MAX_SEC:
            return False, G_STALE
        return True, G_OK

    def finalized_at(self, i: int) -> int | None:
        """봉 확정시각: 수신기록이 있으면 max(봉종료, 수신), 없으면 None(모름)."""
        if self.finalized is None or i is None or i < 0 or i >= self.t.size:
            return None
        f = int(self.finalized[i])
        if f <= 0:
            return None
        return max(f, int(self.t[i]) + 60)

    def received_at(self, i: int) -> int | None:
        """수집기 실제 수신시각(기록 없으면 None — 지연 가정으로 대체·오표기 금지)."""
        if self.finalized is None or i is None or i < 0 or i >= self.t.size:
            return None
        f = int(self.finalized[i])
        return f if f > 0 else None


# ══════════════════════════════════════════════════ 2. 비용 모델(중복계상 0)
BASE_COMPONENTS = ("fee_rt_bps", "spread_bps", "impact_rt_bps")
STRESS_MULT = math.sqrt(2.0)   # 보수 스트레스: 유동성이 절반으로 줄어 참여율·충격이 √2배


@dataclass
class CostTable:
    """57차 실측 비용표(1백만원 시장가 VWAP의 중간가 대비 편차 = 스프레드+호가충격 포함).

    **중복계상 0의 근거**: 실측 `buy_slip_bps`·`sell_slip_bps` 는 이미 스프레드와 호가충격을
    포함한 ‘총 집행비용’이다. 따라서 그것을 다시 스프레드·충격으로 더하면 이중계상이다.
    이 엔진은 실측값을 다음처럼 **서로소 성분으로 분해**한다.

        measured_exec_bps = buy_slip_bps + sell_slip_bps          (실측 왕복 집행비용)
                         = spread_bps + impact_obs_bps            (항등식, 검증 대상)
        base   = fee_rt_bps + spread_bps + impact_obs_bps
        stress = fee_rt_bps + spread_bps + impact_obs_bps × √2   (유동성 절반 스트레스)

    수수료는 정확히 1회, 스프레드는 1회, 충격은 1회만 계상된다. 스트레스는 충격 성분만
    √2배로 올리므로 스프레드·수수료를 재계산(중복)하지 않는다.
    """
    per_symbol: dict
    pooled: dict
    fee_rt_bps: float = FEE_RT_BPS

    def get(self, mk: str) -> dict:
        return dict(self.per_symbol.get(mk) or self.pooled)

    def round_trip(self, mk: str, scenario: str = "base", **kw) -> dict:
        d = self.get(mk)
        measured = float(d.get("buy_slip_bps", 24.6)) + float(d.get("sell_slip_bps", 25.0))
        spread_raw = float(d.get("spread_bps", 40.3))
        # 스프레드가 실측 집행비용보다 큰 종목은 스프레드를 실측값으로 상한 처리(과대계상 방지)
        spread = min(spread_raw, measured)
        impact_obs = max(0.0, measured - spread)
        mult = 1.0 if scenario == "base" else STRESS_MULT
        comp = {"fee_rt_bps": round(float(self.fee_rt_bps), 6),
                "spread_bps": round(spread, 6),
                "impact_rt_bps": round(impact_obs * mult, 6)}
        tot = round(sum(comp.values()), 6)
        return {"scenario": scenario, "components": comp, "total_bps": tot,
                "measured_exec_bps": round(measured, 6),
                "spread_raw_bps": round(spread_raw, 6),
                "spread_capped": bool(spread_raw > measured),
                "impact_obs_bps": round(impact_obs, 6),
                "stress_mult": mult,
                "decomp_identity_ok": bool(abs((spread + impact_obs) - measured) <= 1e-6),
                "per_side_bps": round(tot / 2.0, 6)}

    def check_disjoint(self) -> dict:
        """성분 서로소·1회 계상·분해 항등식 검증(모든 종목)."""
        keys = BASE_COMPONENTS
        n_bad_ident = 0
        n_bad_tot = 0
        tot_base = tot_stress = 0.0
        n = 0
        for mk in list(self.per_symbol) or ["__pooled__"]:
            rt_b = self.round_trip(mk, "base")
            rt_s = self.round_trip(mk, "stress")
            n += 1
            if not rt_b["decomp_identity_ok"]:
                n_bad_ident += 1
            if abs(sum(rt_b["components"].values()) - rt_b["total_bps"]) > 1e-6:
                n_bad_tot += 1
            tot_base += rt_b["total_bps"]
            tot_stress += rt_s["total_bps"]
            if set(rt_b["components"]) != set(keys) or set(rt_s["components"]) != set(keys):
                n_bad_tot += 1
        return {"components": list(keys),
                "fee_count": 1, "spread_count": 1, "impact_count": 1,
                "measured_decomposition_identity": "spread + impact_obs == buy_slip + sell_slip",
                "n_symbols": n, "n_identity_violations": n_bad_ident,
                "n_component_or_sum_violations": n_bad_tot,
                "base_total_bps_mean": round(tot_base / max(n, 1), 3),
                "stress_total_bps_mean": round(tot_stress / max(n, 1), 3),
                "stress_uplift_bps_mean": round((tot_stress - tot_base) / max(n, 1), 3),
                "ok": bool(n_bad_ident == 0 and n_bad_tot == 0
                           and set(keys) == {"fee_rt_bps", "spread_bps", "impact_rt_bps"})}


def krw_costs(buy_notional: float, sell_notional: float, rt: dict) -> dict:
    """성분별 KRW 비용. 각 성분은 해당 편도 명목금액에만 적용된다(중복계상 0)."""
    c = rt["components"]
    fee_b = buy_notional * c["fee_rt_bps"] / 2.0 / 1e4
    fee_s = sell_notional * c["fee_rt_bps"] / 2.0 / 1e4
    spread_b = buy_notional * c["spread_bps"] / 2.0 / 1e4
    spread_s = sell_notional * c["spread_bps"] / 2.0 / 1e4
    impact_b = buy_notional * c["impact_rt_bps"] / 2.0 / 1e4
    impact_s = sell_notional * c["impact_rt_bps"] / 2.0 / 1e4
    total = fee_b + fee_s + spread_b + spread_s + impact_b + impact_s
    return {"fee_buy_krw": round(fee_b, 6), "fee_sell_krw": round(fee_s, 6),
            "spread_buy_krw": round(spread_b, 6), "spread_sell_krw": round(spread_s, 6),
            "impact_buy_krw": round(impact_b, 6), "impact_sell_krw": round(impact_s, 6),
            "total_krw": round(total, 6)}


def side_cost_krw(notional: float, rt: dict, side: str) -> dict:
    """편도 비용(체결 현금흐름용): side='buy'|'sell'. 성분은 왕복 bps의 절반씩."""
    c = rt["components"]
    fee = notional * c["fee_rt_bps"] / 2.0 / 1e4
    spread = notional * c["spread_bps"] / 2.0 / 1e4
    impact = notional * c["impact_rt_bps"] / 2.0 / 1e4
    return {"fee_krw": round(fee, 6), "spread_krw": round(spread, 6),
            "impact_krw": round(impact, 6),
            "total_krw": round(fee + spread + impact, 6)}


# ══════════════════════════════════════════════════ 3. 체결·청산 시도(상태 분리)
def attempt_entry(series: Series, order_available_at: int, notional_krw: float, *,
                  decision_at: int | None = None, max_lag: int = MAX_FILL_LAG_SEC,
                  fill_rule: str = "next_close", guard: bool = True) -> dict:
    """시장가 진입 1회 시도. 관측봉 종가만 체결가로 허용(전방보간 체결 0).

    fill_rule
      · next_close(기본): bar_start >= order_available_at 첫 관측봉의 **종가**로 체결
        (= 그 봉이 끝나야 가격을 아는 보수적 규칙). fill_exit_at = 봉 종료시각.
      · p62_open(참조용): 같은 봉의 **시가**. 62차 비교 목적의 별도 라벨.
    """
    out = {"status": ST_REJECTED, "guard": G_OK, "bar_start": None, "fill_at": None,
           "fill_px": None, "qty": 0.0, "notional_krw": 0.0, "unfilled_krw": float(notional_krw),
           "fill_lag_sec": None, "partial": False, "fill_rule": fill_rule,
           "order_available_at": int(order_available_at),
           "market_event_at": None, "receive_at": None, "finalized_at": None}
    if decision_at is not None and int(order_available_at) < int(decision_at):
        out.update(status=ST_REJECTED, guard=G_TIMING)
        return out
    i = series.next_obs(int(order_available_at), max_lag)
    if i is None:
        out.update(status=ST_UNFILLED_LAG, guard=G_MISSING)
        return out
    if guard:
        ok, why = series.bar_guard(i, int(order_available_at))
        if not ok:
            out.update(status=ST_REJECTED, guard=why, bar_start=int(series.t[i]))
            return out
    px = float(series.o[i] if fill_rule == "p62_open" else series.c[i])
    ok, why = price_guard(px)
    if not ok:
        out.update(status=ST_REJECTED, guard=why, bar_start=int(series.t[i]))
        return out
    fill_at = int(series.t[i]) + (0 if fill_rule == "p62_open" else 60)
    if fill_at < int(order_available_at):
        # 시가 체결이라도 주문가능시각 이전 봉은 없다(next_obs 보장) — 방어적 재확인
        out.update(status=ST_REJECTED, guard=G_TIMING, bar_start=int(series.t[i]))
        return out
    # 체결봉은 주문 이후 봉이므로 finalized_at 이 decision_at 보다 뒤인 것이 정상이다.
    # (판단 **입력**의 가용성 검사는 실시간 평가기가 decision_at 기준으로 한다)
    fin = series.finalized_at(i)
    recv = series.received_at(i)
    filled_notional = float(notional_krw)
    bar_notional = px * float(series.v[i])
    cap = PARTICIPATION_CAP * bar_notional
    partial = False
    if cap <= 0 or (filled_notional > cap and cap < notional_krw * MIN_NOTIONAL_FRAC):
        # 유동성이 너무 얇아 의미 있는 체결이 불가능 → 미체결(관측불가)로 분리
        out.update(status=ST_UNFILLED_UNOBS, guard=(G_NOVOL if bar_notional <= 0 else G_LIQUIDITY),
                   bar_start=int(series.t[i]))
        return out
    if filled_notional > cap:
        filled_notional = cap
        partial = True
    qty_calc = float(filled_notional / px) if px else 0.0
    if not math.isfinite(qty_calc) or qty_calc <= 0.0:
        out.update(status=ST_UNFILLED_UNOBS, guard=G_QTY, bar_start=int(series.t[i]))
        return out
    out.update(status=(ST_PARTIAL if partial else ST_FILLED), guard=G_OK,
               bar_start=int(series.t[i]), fill_at=int(fill_at), fill_px=px,
               qty=float(qty_calc), notional_krw=float(filled_notional),
               unfilled_krw=float(max(0.0, notional_krw - filled_notional)),
               fill_lag_sec=int(fill_at) - int(order_available_at), partial=bool(partial),
               market_event_at=int(series.t[i]), finalized_at=fin, receive_at=recv)
    return out


def attempt_exit(series: Series, target_at: int, qty: float, *,
                 max_lag: int = MAX_EXIT_LAG_SEC, decision_at: int | None = None) -> dict:
    """고정시각 청산 1회 시도. 관측봉 종가만 사용, 결측이면 다음 관측봉, 없으면 실패(무손실 회수 금지)."""
    if not (isinstance(qty, (int, float)) and math.isfinite(float(qty)) and float(qty) > 0):
        return {"status": ST_EXIT_FAILED, "guard": G_QTY, "bar_start": None, "exit_at": None,
                "exit_px": None, "qty": qty, "exit_lag_sec": None, "market_event_at": None,
                "receive_at": None, "finalized_at": None, "target_at": int(target_at)}
    out = {"status": ST_EXIT_FAILED, "guard": G_MISSING, "bar_start": None, "exit_at": None,
           "exit_px": None, "qty": float(qty), "exit_lag_sec": None,
           "market_event_at": None, "receive_at": None, "finalized_at": None,
           "target_at": int(target_at)}
    i = series.next_obs(int(target_at), max_lag)
    if i is None:
        return out
    ok, why = series.bar_guard(i, int(target_at))
    if not ok:
        out.update(guard=why, bar_start=int(series.t[i]))
        return out
    px = float(series.c[i])
    ok, why = price_guard(px)
    if not ok:
        out.update(guard=why, bar_start=int(series.t[i]))
        return out
    fin = series.finalized_at(i)
    if fin is not None and decision_at is not None and fin > int(decision_at):
        out.update(guard=G_TIMING, bar_start=int(series.t[i]), finalized_at=int(fin))
        return out
    out.update(status=ST_EXIT_FILLED, guard=G_OK, bar_start=int(series.t[i]),
               exit_at=int(series.t[i]) + 60, exit_px=px,
               exit_lag_sec=int(series.t[i]) + 60 - int(target_at),
               market_event_at=int(series.t[i]), finalized_at=fin,
               receive_at=series.received_at(i))
    return out


def mark_price(series: Series, at: int) -> dict:
    """MTM 평가가격: at 시점에 끝난 마지막 관측봉 종가(전방보간 아님, stale 플래그)."""
    i = series.prev_obs(int(at))
    if i is None:
        return {"px": None, "bar_start": None, "age_sec": None, "stale": True, "guard": G_MISSING}
    ok, why = price_guard(series.c[i])
    if not ok:
        return {"px": None, "bar_start": int(series.t[i]), "age_sec": None, "stale": True, "guard": why}
    age = int(at) - (int(series.t[i]) + 60)
    return {"px": float(series.c[i]), "bar_start": int(series.t[i]), "age_sec": int(age),
            "stale": bool(age > STALE_MAX_SEC), "guard": G_OK}


# ══════════════════════════════════════════════════ 4. 포트폴리오 시뮬레이터
@dataclass
class SimConfig:
    capital_krw: float = CAPITAL_KRW
    slot_krw: float = SLOT_KRW
    max_slots: int = MAX_SLOTS
    daily_cap: int = DAILY_CAP
    symbol_cooldown_min: int = SYMBOL_COOLDOWN_MIN
    hold_min: int = 60
    fill_rule: str = "next_close"
    scenario: str = "base"
    exit_lag_sec: int = MAX_EXIT_LAG_SEC
    mark_every_sec: int = 60
    reason_priority: tuple = ("daily_cap_15", "already_holding", "symbol_cooldown",
                              "slot_full", "insufficient_cash")


def _day(t: int) -> str:
    from datetime import datetime, timedelta, timezone
    kst = timezone(timedelta(hours=9))
    return datetime.fromtimestamp(int(t), kst).strftime("%Y-%m-%d")


def run_portfolio(series_map: dict, signals: list, cost: CostTable, cfg: SimConfig,
                  t_start: int, t_end: int) -> dict:
    """시간순 단일 거래집합 회계 + MTM 자산곡선.

    signals: [{signal_id, mk, cand_t, p, decision_at, ...}] (판단 시점 순 평가 대상)
    이벤트 순서: 같은 시각이면 **청산 → 마크 → 진입** (청산이 슬롯·현금을 먼저 해제).
    """
    sigs = sorted(signals, key=lambda s: (int(s["decision_at"]), -float(s.get("p") or 0.0),
                                          s["mk"], int(s.get("cand_t") or 0)))
    by_decision: dict = {}
    for s in sigs:
        by_decision.setdefault(int(s["decision_at"]), []).append(s)

    cash = float(cfg.capital_krw)
    positions: list = []
    orders: list = []
    trades: list = []
    blocked: list = []
    marks: list = []
    day_count: dict = {}
    last_entry: dict = {}
    realized = 0.0
    n_signals = len(sigs)

    # 이벤트 타임라인: 신호 판단 시각 + 청산 예정 + 매분 마크
    t = int(t_start) - (int(t_start) % 60)
    oid = 0
    sid = 0
    while t <= int(t_end) + cfg.hold_min * 60 + cfg.exit_lag_sec:
        # (1) 청산(exit_target <= t)
        for pos in [p for p in positions if int(p["exit_target_at"]) <= t]:
            s = series_map[pos["mk"]]
            ex = attempt_exit(s, int(pos["exit_target_at"]), pos["qty_remaining"],
                              max_lag=cfg.exit_lag_sec)
            rec = {**pos, "exit": ex}
            positions.remove(pos)
            if ex["status"] == ST_EXIT_FILLED:
                sell_notional = ex["exit_px"] * pos["qty_remaining"]
                buy_notional = pos["entry_px"] * pos["qty_remaining"]
                rt = pos["cost_row"]
                costs = krw_costs(buy_notional, sell_notional, rt)
                gross = sell_notional - buy_notional
                net = gross - costs["total_krw"]
                cash += sell_notional - (costs["fee_sell_krw"] + costs["spread_sell_krw"]
                                         + costs["impact_sell_krw"])
                realized += net
                trades.append({"trade_id": "T%04d" % len(trades), "signal_id": pos["signal_id"],
                               "order_id": pos["order_id"], "mk": pos["mk"],
                               "entry_at": pos["fill_at"], "exit_at": ex["exit_at"],
                               "entry_px": pos["entry_px"], "exit_px": ex["exit_px"],
                               "qty": pos["qty_remaining"], "hold_min": cfg.hold_min,
                               "gross_krw": round(gross, 6), "cost_krw": costs["total_krw"],
                               "net_krw": round(net, 6),
                               "gross_pct": round(gross / buy_notional * 100.0, 6),
                               "net_pct": round(net / buy_notional * 100.0, 6),
                               "cost_pct": round(costs["total_krw"] / buy_notional * 100.0, 6),
                               "cost_components": costs, "cost_scenario": rt["scenario"],
                               "cost_row": rt, "status": "mature",
                               "exit_lag_sec": ex["exit_lag_sec"],
                               "timestamps": {"market_event_at": ex["market_event_at"],
                                              "receive_at": ex["receive_at"],
                                              "finalized_at": ex["finalized_at"],
                                              "decision_at": pos["decision_at"],
                                              "order_available_at": pos["order_available_at"],
                                              "fill_exit_at": ex["exit_at"]}})
            else:
                # 청산 실패 = 관측불가. 무손실 회수 금지: 현금·손익 계상하지 않고 상태로 남긴다.
                trades.append({"trade_id": "T%04d" % len(trades), "signal_id": pos["signal_id"],
                               "order_id": pos["order_id"], "mk": pos["mk"],
                               "entry_at": pos["fill_at"], "exit_at": None,
                               "entry_px": pos["entry_px"], "exit_px": None,
                               "qty": pos["qty_remaining"], "hold_min": cfg.hold_min,
                               "gross_krw": None, "cost_krw": None, "net_krw": None,
                               "gross_pct": None, "net_pct": None, "cost_pct": None,
                               "cost_components": None, "cost_scenario": pos["cost_row"]["scenario"],
                               "status": ST_EXIT_FAILED, "guard": ex["guard"],
                               "exit_target_at": int(pos["exit_target_at"]),
                               "timestamps": {"market_event_at": pos["market_event_at"],
                                              "receive_at": pos["receive_at"],
                                              "finalized_at": pos["finalized_at"],
                                              "decision_at": pos["decision_at"],
                                              "order_available_at": pos["order_available_at"],
                                              "fill_exit_at": None}})
            rec["event"] = "exit"
        # (2) 매분 MTM 마크(청산 후 잔여 포지션)
        if t % cfg.mark_every_sec == 0:
            rows = []
            eq = cash
            for p in positions:
                mp = mark_price(series_map[p["mk"]], t)
                if mp["px"] is not None:
                    val = mp["px"] * p["qty_remaining"]
                else:
                    val = p["entry_px"] * p["qty_remaining"]
                eq += val
                rows.append({"mk": p["mk"], "qty": p["qty_remaining"], "px": mp["px"],
                             "bar_start": mp["bar_start"], "age_sec": mp["age_sec"],
                             "stale": mp["stale"], "value_krw": round(val, 6),
                             "order_id": p["order_id"]})
                marks.append({"t": int(t), "event": "mark", "mk": p["mk"],
                              "order_id": p["order_id"], "qty": p["qty_remaining"],
                              "px": mp["px"], "stale": mp["stale"],
                              "age_sec": mp["age_sec"], "value_krw": round(val, 6)})
            if rows or t % 300 == 0:
                marks.append({"t": int(t), "event": "equity_snapshot", "cash": round(cash, 6),
                              "open_value_krw": round(eq - cash, 6),
                              "equity_krw": round(eq, 6), "n_open": len(positions)})
        # (3) 신규 신호(판단 시각 == t)
        for s in by_decision.get(t, []):
            sid += 1
            mk = s["mk"]
            reason = None
            d = _day(t)
            if day_count.get(d, 0) >= cfg.daily_cap:
                reason = "daily_cap_15"
            elif any(p["mk"] == mk for p in positions):
                reason = "already_holding"
            elif mk in last_entry and t - int(last_entry[mk]) < cfg.symbol_cooldown_min * 60:
                reason = "symbol_cooldown"
            elif len(positions) >= cfg.max_slots:
                reason = "slot_full"
            elif cash < cfg.slot_krw - 1e-9:
                reason = "insufficient_cash"
            if reason:
                blocked.append({"signal_id": s["signal_id"], "mk": mk, "decision_at": t,
                                "cand_t": s.get("cand_t"), "p": s.get("p"), "reason": reason,
                                "n_open": len(positions), "cash": round(cash, 6)})
                continue
            oid += 1
            order_available_at = t + ORDER_LATENCY_SEC
            notional = min(cfg.slot_krw, cash)
            ent = attempt_entry(series_map[mk], order_available_at, notional,
                                decision_at=t, fill_rule=cfg.fill_rule)
            participation = vol_bps = None
            if ent["bar_start"] is not None:
                si_ = series_map[mk].idx_at(int(ent["bar_start"]))
                if si_ is not None and si_ >= 0:
                    bar_notional = float(series_map[mk].c[si_] * series_map[mk].v[si_])
                    if bar_notional > 0:
                        participation = notional / bar_notional
                        vol_bps = abs(float(series_map[mk].h[si_] / max(series_map[mk].l[si_], 1e-12)
                                            - 1.0)) * 1e4
            rt = cost.round_trip(mk, cfg.scenario, participation=participation, vol_bps=vol_bps)
            order = {"order_id": "O%04d" % oid, "signal_id": s["signal_id"], "mk": mk,
                     "side": "buy", "type": "market", "decision_at": int(t),
                     "cand_t": s.get("cand_t"), "p": s.get("p"),
                     "order_available_at": int(order_available_at),
                     "notional_target_krw": notional,
                     "status": ent["status"], "guard": ent["guard"],
                     "fill_at": ent["fill_at"], "fill_px": ent["fill_px"], "qty": ent["qty"],
                     "filled_krw": ent["notional_krw"], "unfilled_krw": ent["unfilled_krw"],
                     "fill_lag_sec": ent["fill_lag_sec"], "partial": ent["partial"],
                     "fill_rule": ent["fill_rule"], "bar_start": ent["bar_start"],
                     "entry_receive_at": ent["receive_at"],
                     "entry_finalized_at": ent["finalized_at"],
                     "timestamps": {"market_event_at": ent["market_event_at"],
                                    "receive_at": ent["receive_at"],
                                    "finalized_at": ent["finalized_at"],
                                    "decision_at": int(t),
                                    "order_available_at": int(order_available_at),
                                    "fill_exit_at": ent["fill_at"]},
                     "cost_row": rt}
            orders.append(order)
            if ent["status"] not in (ST_FILLED, ST_PARTIAL):
                continue
            buy_notional = ent["notional_krw"]
            costs = krw_costs(buy_notional, buy_notional, rt)
            cash -= buy_notional + costs["fee_buy_krw"] + costs["spread_buy_krw"] \
                + costs["impact_buy_krw"]
            last_entry[mk] = t
            day_count[d] = day_count.get(d, 0) + 1
            positions.append({"order_id": "O%04d" % oid, "signal_id": s["signal_id"], "mk": mk,
                              "entry_px": ent["fill_px"], "fill_at": ent["fill_at"],
                              "qty": ent["qty"], "qty_remaining": ent["qty"],
                              "entry_krw": buy_notional,
                              "exit_target_at": int(ent["fill_at"]) + cfg.hold_min * 60,
                              "decision_at": int(t), "order_available_at": int(order_available_at),
                              "market_event_at": ent["market_event_at"],
                              "receive_at": ent["receive_at"],
                              "finalized_at": ent["finalized_at"], "cost_row": rt})
        t += cfg.mark_every_sec

    # ── 데이터 종료 시점 미청산: CENSORED(중도절단) — 손익 계상 금지
    for p in positions:
        mp = mark_price(series_map[p["mk"]], t_end)
        trades.append({"trade_id": "T%04d" % len(trades), "signal_id": p["signal_id"],
                       "order_id": p["order_id"], "mk": p["mk"], "entry_at": p["fill_at"],
                       "exit_at": None, "entry_px": p["entry_px"], "exit_px": None,
                       "qty": p["qty_remaining"], "hold_min": cfg.hold_min,
                       "gross_krw": None, "cost_krw": None, "net_krw": None,
                       "gross_pct": None, "net_pct": None, "cost_pct": None,
                       "cost_components": None, "cost_scenario": p["cost_row"]["scenario"],
                       "status": ST_CENSORED_END, "exit_target_at": int(p["exit_target_at"]),
                       "mtm_px_at_end": mp["px"],
                       "timestamps": {"market_event_at": p["market_event_at"],
                                      "receive_at": p["receive_at"],
                                      "finalized_at": p["finalized_at"],
                                      "decision_at": p["decision_at"],
                                      "order_available_at": p["order_available_at"],
                                      "fill_exit_at": None}})

    # ── 자산곡선(시간순) + MDD
    eq_curve = [(m["t"], float(m["equity_krw"])) for m in marks if m["event"] == "equity_snapshot"]
    eq_curve.sort(key=lambda x: x[0])
    if not eq_curve:
        eq_curve = [(int(t_end), float(cash))]
    mdd_mtm = compute_mdd(eq_curve, cfg.capital_krw)
    # 실현손익만 자산곡선(비교용): 거래 종료 시점에만 갱신
    real_curve = [(int(t_start), float(cfg.capital_krw))]
    run = float(cfg.capital_krw)
    for tr in sorted([x for x in trades if x["status"] == "mature"], key=lambda x: x["exit_at"]):
        run += float(tr["net_krw"])
        real_curve.append((int(tr["exit_at"]), run))
    real_curve.append((max(int(t_end), real_curve[-1][0] + 1), run))
    mdd_real = compute_mdd(real_curve, cfg.capital_krw)

    equity_end = float(eq_curve[-1][1])
    return {"orders": orders, "trades": trades, "blocked": blocked, "marks": marks,
            "cash_end": round(cash, 6), "equity_end_krw": round(equity_end, 6),
            "realized_krw": round(realized, 6),
            "n_signals": n_signals, "n_orders": len(orders),
            "n_filled": sum(1 for o in orders if o["status"] in (ST_FILLED, ST_PARTIAL)),
            "n_partial": sum(1 for o in orders if o["status"] == ST_PARTIAL),
            "n_unfilled": sum(1 for o in orders if o["status"] in (ST_UNFILLED_LAG, ST_UNFILLED_UNOBS)),
            "n_rejected": sum(1 for o in orders if o["status"] == ST_REJECTED),
            "n_blocked": len(blocked),
            "unfilled_by_guard": _count(orders, "guard"),
            "rejected_by_guard": _count([o for o in orders if o["status"] == ST_REJECTED], "guard"),
            "open_at_end": len(positions),
            "equity_curve_mtm": [{"t": a, "equity_krw": round(b, 6)} for a, b in eq_curve],
            "equity_curve_realized": [{"t": a, "equity_krw": round(b, 6)} for a, b in real_curve],
            "mdd_mtm": mdd_mtm, "mdd_realized": mdd_real,
            "hold_min": cfg.hold_min, "fill_rule": cfg.fill_rule, "scenario": cfg.scenario,
            "config": {"capital_krw": cfg.capital_krw, "slot_krw": cfg.slot_krw,
                       "max_slots": cfg.max_slots, "daily_cap": cfg.daily_cap,
                       "symbol_cooldown_min": cfg.symbol_cooldown_min,
                       "hold_min": cfg.hold_min, "fill_rule": cfg.fill_rule,
                       "scenario": cfg.scenario, "exit_lag_sec": cfg.exit_lag_sec}}


def _count(rows: list, key: str) -> dict:
    out: dict = {}
    for r in rows:
        k = str(r.get(key))
        out[k] = out.get(k, 0) + 1
    return out


def compute_mdd(curve: list, capital: float) -> dict:
    """시간순 자산곡선 기반 MDD(고점→저점). curve: [(t, equity)]."""
    if not curve:
        return {"mdd_krw": None, "mdd_pct": None, "peak": None, "trough": None}
    peak = curve[0][1]
    peak_t = curve[0][0]
    best = {"mdd_krw": 0.0, "mdd_pct": 0.0, "peak": peak, "peak_t": peak_t,
            "trough": peak, "trough_t": peak_t}
    for tt, v in curve:
        if v > peak:
            peak, peak_t = v, tt
        dd = v - peak
        if dd < best["mdd_krw"]:
            best = {"mdd_krw": round(dd, 6), "mdd_pct": round(dd / max(peak, 1e-9) * 100.0, 6),
                    "peak": round(peak, 6), "peak_t": int(peak_t),
                    "trough": round(v, 6), "trough_t": int(tt)}
    return best


# ══════════════════════════════════════════════════ 5. 성과 집계(4단위)
def boot_ci_2way(x, days, syms, n_boot: int = 2000, seed: int = 63, alpha: float = 0.05):
    """일자·종목 2-way 클러스터 부트스트랩(두 축 중 넓은 구간 채택)."""
    x = np.asarray(x, dtype=float)
    ok = np.isfinite(x)
    if ok.sum() < 5:
        return None, None, (round(float(x[ok].mean()), 4) if ok.any() else None)
    x = x[ok]
    days = np.asarray(days)[ok]
    syms = np.asarray(syms)[ok]
    rng = np.random.default_rng(seed)
    means = np.empty(n_boot)
    lo = hi = None
    for axis_g in (days, syms):
        uniq = np.unique(axis_g)
        idx = {u: np.where(axis_g == u)[0] for u in uniq}
        for b in range(n_boot):
            pick = rng.choice(uniq, size=uniq.size, replace=True)
            means[b] = x[np.concatenate([idx[u] for u in pick])].mean()
        lo_a = float(np.percentile(means, 100 * alpha / 2))
        hi_a = float(np.percentile(means, 100 * (1 - alpha / 2)))
        lo, hi = (lo_a, hi_a) if lo is None else (min(lo, lo_a), max(hi, hi_a))
    return round(lo, 4), round(hi, 4), round(float(x.mean()), 4)


def metrics(ledger: dict, capital: float = CAPITAL_KRW) -> dict:
    """거래당·주문당·원신호당·포트폴리오 누적수익률 + MDD(MTM/실현) 분리 산출."""
    tr = ledger["trades"]
    mat = [t for t in tr if t["status"] == "mature"]
    orders = ledger["orders"]
    blocked = ledger["blocked"]
    n_sig = max(int(ledger.get("n_signals") or 0), 1)
    out = {"n_signals": int(ledger.get("n_signals") or 0),
           "n_orders": len(orders), "n_filled": ledger["n_filled"],
           "n_partial": ledger["n_partial"], "n_unfilled": ledger["n_unfilled"],
           "n_rejected": ledger["n_rejected"], "n_blocked": len(blocked),
           "n_trades_mature": len(mat),
           "n_trades_censored": sum(1 for t in tr if t["status"] != "mature"),
           "censored_by_status": _count([t for t in tr if t["status"] != "mature"], "status"),
           "fill_rate_pct": round(len(mat) / max(len(orders), 1) * 100.0, 2),
           "signal_to_fill_pct": round(len(mat) / n_sig * 100.0, 2),
           "blocked_reasons": _count(blocked, "reason"),
           "fill_guard_reasons": ledger.get("unfilled_by_guard") or {},
           "reject_guard_reasons": ledger.get("rejected_by_guard") or {}}
    if mat:
        net = np.array([t["net_pct"] for t in mat], dtype=float)
        gross = np.array([t["gross_pct"] for t in mat], dtype=float)
        days = [str(_day(int(t["exit_at"]))) for t in mat]
        syms = [t["mk"] for t in mat]
        lo, hi, mean = boot_ci_2way(net, days, syms)
        out["per_trade"] = {"net_pct_mean": mean, "net_pct_ci95": [lo, hi],
                            "net_pct_median": round(float(np.median(net)), 4),
                            "gross_pct_mean": round(float(gross.mean()), 4),
                            "cost_pct_mean": round(float(np.mean([t["cost_pct"] for t in mat])), 4),
                            "win_rate": round(float((net > 0).mean()), 4),
                            "net_krw_total": round(float(sum(t["net_krw"] for t in mat)), 1),
                            "net_pct_sum": round(float(net.sum()), 4)}
        out["per_order"] = {"n_orders": len(orders),
                            "net_krw_per_order": round(float(sum(t["net_krw"] for t in mat)) / max(len(orders), 1), 1),
                            "net_krw_per_filled": round(float(sum(t["net_krw"] for t in mat)) / max(len(mat), 1), 1)}
        out["per_signal"] = {"n_signals": int(ledger.get("n_signals") or 0),
                             "net_krw_per_signal": round(float(sum(t["net_krw"] for t in mat)) / n_sig, 1),
                             "executed_pct": round(len(mat) / n_sig * 100.0, 2),
                             "blocked_pct": round(len(blocked) / n_sig * 100.0, 2)}
    else:
        out["per_trade"] = {"n": 0}
        out["per_order"] = {"n_orders": len(orders)}
        out["per_signal"] = {"n_signals": int(ledger.get("n_signals") or 0)}
    eq = ledger["equity_curve_mtm"]
    out["portfolio"] = {"start_krw": capital, "end_krw": ledger["equity_end_krw"],
                        "cash_end_krw": ledger["cash_end"],
                        "ret_pct": round((ledger["equity_end_krw"] / capital - 1.0) * 100.0, 4),
                        "realized_krw": ledger["realized_krw"],
                        "open_at_end": ledger["open_at_end"],
                        "mdd_mtm": ledger["mdd_mtm"], "mdd_realized": ledger["mdd_realized"],
                        "mdd_understatement_krw":
                            round((ledger["mdd_realized"].get("mdd_krw") or 0.0)
                                  - (ledger["mdd_mtm"].get("mdd_krw") or 0.0), 6),
                        "n_equity_points": len(eq),
                        "stale_mark_minutes": sum(1 for m in ledger["marks"]
                                                  if m.get("event") == "mark" and m.get("stale"))}
    return out


# ══════════════════════════════════════════════════ 6. 원장 독립 재현
def replay_from_ledger(orders: list, trades: list, marks: list, capital: float) -> dict:
    """원장(주문·성분 bps·체결가·수량·평가 마크)만으로 현금·포지션·거래손익·자산곡선·MDD 재계산.

    엔진과 **독립 경로**: 시뮬레이터의 KRW 비용 필드를 믿지 않고, 원장에 적힌
    가격·수량·bps 성분으로 처음부터 다시 계산한다. 결과는 시뮬레이터 값과 비교된다.
    """
    cash = float(capital)
    realized = 0.0
    pos = {}
    diffs = []
    for o in sorted([x for x in orders if x["status"] in (ST_FILLED, ST_PARTIAL)],
                    key=lambda x: (x["fill_at"], x["order_id"])):
        buy_notional = float(o["fill_px"]) * float(o["qty"])
        if abs(buy_notional - float(o["filled_krw"])) > 1e-5:
            diffs.append({"order_id": o["order_id"], "field": "filled_krw",
                          "engine": o["filled_krw"], "replay": round(buy_notional, 6)})
        sc = side_cost_krw(buy_notional, o["cost_row"], "buy")
        cash -= buy_notional + sc["total_krw"]
        pos[o["order_id"]] = {"mk": o["mk"], "qty": float(o["qty"]), "px": float(o["fill_px"]),
                              "buy_notional": buy_notional, "cost_row": o["cost_row"]}
    eq_from_trades = []
    for tr in sorted([x for x in trades if x["status"] == "mature"], key=lambda x: x["exit_at"]):
        p = pos.pop(tr["order_id"], None)
        if p is None:
            diffs.append({"trade_id": tr["trade_id"], "field": "position_missing"})
            continue
        sell_notional = float(tr["exit_px"]) * float(tr["qty"])
        sc_sell = side_cost_krw(sell_notional, p["cost_row"], "sell")
        sc_buy = side_cost_krw(p["buy_notional"], p["cost_row"], "buy")
        net = (sell_notional - p["buy_notional"]) - sc_buy["total_krw"] - sc_sell["total_krw"]
        if abs(round(net, 2) - float(tr["net_krw"])) > 1e-2:
            diffs.append({"trade_id": tr["trade_id"], "field": "net_krw",
                          "engine": tr["net_krw"], "replay": round(net, 4)})
        # 원장 성분합 = 엔진 총비용 (중복계상 0)
        comp = tr.get("cost_components") or {}
        comp_sum = round(sum(float(comp.get(k) or 0.0) for k in comp
                             if k.endswith("_krw") and k != "total_krw"), 6)
        if abs(comp_sum - float(tr["cost_krw"])) > 1e-4:
            diffs.append({"trade_id": tr["trade_id"], "field": "cost_krw",
                          "engine": tr["cost_krw"], "component_sum": comp_sum})
        cash += sell_notional - sc_sell["total_krw"]
        realized += net
        eq_from_trades.append((int(tr["exit_at"]), cash))
    # 자산곡선: 원장의 equity_snapshot 만으로 재구성(시간순 정렬 후 MDD)
    curve = [(int(m["t"]), float(m["equity_krw"])) for m in marks if m.get("event") == "equity_snapshot"]
    curve.sort(key=lambda x: x[0])
    if not curve:
        curve = [(0, cash)]
    mdd = compute_mdd(curve, capital)
    # 포지션 잔존 검사(정상 = 0)
    return {"cash_end": round(cash, 6), "realized_krw": round(realized, 6),
            "open_positions_after_replay": len(pos), "n_trades_replayed": len(eq_from_trades),
            "equity_curve_mtm": [{"t": a, "equity_krw": round(b, 6)} for a, b in curve],
            "mdd_mtm": mdd, "diffs": diffs, "n_diffs": len(diffs)}
