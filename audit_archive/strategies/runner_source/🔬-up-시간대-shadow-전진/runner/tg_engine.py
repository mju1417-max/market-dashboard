#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""제82차 트랙C — UP 진입 시간대 게이트 Shadow 공통 엔진 (동결 규칙 v1).

이 모듈은 **과거 재생과 실시간이 같은 코드**를 쓰도록 만든 순수 계산 엔진이다.
파일·DB·텔레그램 I/O는 하지 않는다(호출자가 준다).

동결 규칙(2026-11-24 07:3x KST, 실행 전 고정 — `RULE_v1.json`)
  · 신호 원천: GEN3(UP_MR120) 신호 스트림 (당일 레인지 하단 15% & 60분 −1.5% & 60분 거래대금 1천만원)
  · A팔 = 기존 정책(시간대 제한 없음) / B팔 = 매일 KST 09:00:00 이상 ~ 13:00:00 미만 **진입 배제**
  · 게이트 기준 시각 = `entry_gate_ts` = **실제로 진입이 가능한 첫 1분봉의 시작 시각**
      = max(ceil_minute(decision_epoch), decision_epoch)
      · 08:59 발생 → 다음 실행 가능 봉이 09:01 이면 **B는 차단**(경계 시험 T-B2)
      · 12:59:30 발생 → 실행 가능 봉 13:00 → **B는 허용**
  · 진입: decision_epoch 이후 **시작하는** 첫 1분봉의 시가. 300초 안에 그 봉이 없으면 EXPIRED_NO_FILL
  · 청산: 진입+7,200초(120분) **만기 시점에 실제로 이용 가능한 마지막 봉 종가**. 없으면 데이터 공백 표기
  · 비용: 편도 수수료 0.05% + 편도 슬리피지 0.05% → 왕복 0.20% (GEN3 원장과 동일)
  · 두 팔 독립: 3슬롯 · 현금 100 · 종목별 30분 쿨다운 · 신호 중복 방지
  · 표기: 신규 성과 입증 전까지 항상 `전진검증 중 · 비거래`
"""
from __future__ import annotations

import hashlib
import json
import math

import numpy as np

KST_OFF = 9 * 3600
DAY = 86400

# ── 동결 규칙 ────────────────────────────────────────────────────────────────
RULE = {
    "version": "UP_TIME_GATE_SHADOW_V1",
    "frozen_at_kst": "2026-11-24T07:40:00",
    "signal": "GEN3_UP_MR120",
    "arm_a": "baseline_no_gate",
    "arm_b": "entry_block_0900_1300_kst",
    "gate_basis": "entry_gate_ts=first_executable_bar_start(ceil_minute(decision))",
    "gate_block_from": "09:00:00",
    "gate_block_to": "13:00:00",
    "gate_hours_kst": [9, 10, 11, 12],
    "entry": "open of first bar starting at/after decision_epoch (max 300s wait)",
    "expiry_sec": 300,
    "hold_sec": 7200,
    "exit": "close of last observable bar with ts <= entry_ts+hold_sec",
    "fee_entry": 0.0005,
    "fee_exit": 0.0005,
    "slip_entry": 0.0005,
    "slip_exit": 0.0005,
    "roundtrip_cost_pct": 0.20,
    "slots": 3,
    "equity0": 100.0,
    "cooldown_sec": 1800,
    "notional_rule": "min(cash_at_entry, equity_cost/slots), fixed until exit",
    "stress": {"cost_x2_add_pct": 0.20, "slip20bp_add_pct": 0.20},
    "label": "전진검증 중 · 비거래",
}


def rule_hash() -> str:
    blob = json.dumps({k: RULE[k] for k in sorted(RULE)}, ensure_ascii=False, sort_keys=True)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()[:16]


# ── 시각 ────────────────────────────────────────────────────────────────────
def kst_day(epoch: int) -> str:
    import datetime
    return datetime.datetime.fromtimestamp(int(epoch), datetime.timezone(datetime.timedelta(seconds=KST_OFF))).strftime("%Y-%m-%d")


def kst_hour(epoch: int) -> int:
    return int(((int(epoch) + KST_OFF) % DAY) // 3600)


def kst_minute_of_day(epoch: int) -> int:
    return int(((int(epoch) + KST_OFF) % DAY) // 60)


def kst_midnight(epoch: int) -> int:
    return ((int(epoch) + KST_OFF) // DAY) * DAY - KST_OFF


def ceil_minute(epoch: int) -> int:
    e = int(epoch)
    return e if e % 60 == 0 else ((e // 60) + 1) * 60


def entry_gate_ts(decision_epoch: int) -> int:
    """동결 규칙: 실제 진입이 가능한 첫 1분봉 시작 시각."""
    return max(ceil_minute(decision_epoch), int(decision_epoch))


def in_block_window(gate_ts: int) -> bool:
    """B팔 차단: KST 09:00:00 이상 ~ 13:00:00 미만."""
    m = kst_minute_of_day(gate_ts)
    return 9 * 60 <= m < 13 * 60


def gate_decision(gate_ts: int):
    """returns (allow, reason). reason in {'OK','TIME_GATE_OPEN_WINDOW'}"""
    if in_block_window(gate_ts):
        return False, "TIME_GATE_OPEN_WINDOW"
    return True, "OK"


# ── 비용 ────────────────────────────────────────────────────────────────────
def net_entry_price(px: float, fee=RULE["fee_entry"], slip=RULE["slip_entry"]) -> float:
    return px * (1.0 + fee) * (1.0 + slip)


def net_exit_price(px: float, fee=RULE["fee_exit"], slip=RULE["slip_exit"]) -> float:
    return px * (1.0 - fee) * (1.0 - slip)


def net_pnl_pct(entry_px: float, exit_px: float) -> float:
    return (net_exit_price(exit_px) / net_entry_price(entry_px) - 1.0) * 100.0


# ── GEN3 신호 판정(전 구간 벡터) — 실시간 eval_upbit_gen3와 같은 정의 ─────────
def gen3_signals(ts: np.ndarray, o: np.ndarray, h: np.ndarray, l: np.ndarray,
                 c: np.ndarray, tv: np.ndarray, pos_max=0.15, ret60_max=-1.5,
                 turnover_min=1e7):
    """관측봉 배열(시간 오름차순)에서 GEN3 조건을 만족하는 봉 인덱스.

    실시간 `eval_upbit_gen3`(research/forward_tracker.py)와 같은 정의:
      ① (close - 당일누적저가)/(당일누적고가-당일누적저가) <= 0.15 (관측봉 기준, KST 자정부터)
      ② 60분 수익률 <= -1.5% (t-3600 이하 마지막 **같은 KST 일자** 관측봉 종가)
      ③ [t-59분, t] 관측봉 close×turnover 합 >= 1,000만원, 당일 60분 슬롯 충족
      ④ 당일 60분 전 기준봉이 존재(minute_of_day >= 60)
    """
    n = ts.size
    if n < 3:
        return np.zeros(0, np.int64)
    day0 = ((ts + KST_OFF) // DAY) * DAY - KST_OFF
    # ① 당일 누적 고/저 (그룹 경계에서 리셋)
    newday = np.empty(n, bool)
    newday[0] = True
    newday[1:] = day0[1:] != day0[:-1]
    idx = np.arange(n)
    grp_start = np.maximum.accumulate(np.where(newday, idx, 0))
    # 그룹별 running max/min: numpy accumulate 는 리셋을 못 하므로 그룹 오프셋으로 보정
    gno = np.cumsum(newday) - 1
    out_hi = np.empty(n, float)
    out_lo = np.empty(n, float)
    starts = np.flatnonzero(newday)
    ends = np.r_[starts[1:], n]
    for s, e in zip(starts, ends):
        out_hi[s:e] = np.maximum.accumulate(h[s:e])
        out_lo[s:e] = np.minimum.accumulate(l[s:e])
    rng = out_hi - out_lo
    with np.errstate(divide="ignore", invalid="ignore"):
        pos = np.where(rng > 0, (c - out_lo) / rng, np.nan)
    ok1 = np.isfinite(pos) & (pos <= pos_max + 1e-12) & (out_hi > 0) & (out_lo > 0)

    # ② 60분 수익률
    ref_idx = np.searchsorted(ts, ts - 3600, side="right") - 1
    ok2 = np.zeros(n, bool)
    valid = ref_idx >= 0
    if valid.any():
        ri = ref_idx[valid]
        same_day = day0[ri] == day0[valid]
        cc = c[ri]
        rr = np.where(cc > 0, (c[valid] / np.where(cc > 0, cc, 1.0) - 1.0) * 100.0, np.nan)
        ok2[valid] = same_day & np.isfinite(rr) & (rr <= ret60_max)

    # ③ 60분 거래대금
    lo_idx = np.searchsorted(ts, ts - 59 * 60, side="left")
    cum = np.concatenate([[0.0], np.cumsum(tv)])
    to60 = cum[idx + 1] - cum[lo_idx]
    ok3 = (to60 >= turnover_min) & ((ts - 59 * 60) >= day0)

    # ④ 당일 60분 슬롯
    mod = ((ts + KST_OFF) % DAY) // 60
    ok4 = mod >= 60

    return np.flatnonzero(ok1 & ok2 & ok3 & ok4)


def space_signals(sig_ts: np.ndarray, cooldown=RULE["cooldown_sec"]):
    """신호 수준 30분 간격(실시간 track의 종목별 last_signal 30분 쿨다운과 동일)."""
    keep = []
    last = None
    for t in sig_ts:
        if last is None or (int(t) - last) >= cooldown:
            keep.append(int(t))
            last = int(t)
    return keep


def fill_from_bars(ts: np.ndarray, o: np.ndarray, c: np.ndarray, decision_epoch: int,
                   expiry_sec=RULE["expiry_sec"]):
    """decision 이후 시작하는 첫 봉 시가 체결. 없으면 (None, None, 'EXPIRED_NO_FILL').

    봉 완성 조건(ts+60 <= now)은 호출자가 ts 범위로 보장한다.
    """
    need = max(ceil_minute(decision_epoch), int(decision_epoch))
    j = int(np.searchsorted(ts, need, side="left"))
    if j >= ts.size:
        return None, None, "EXPIRED_NO_FILL"
    bar_ts = int(ts[j])
    if bar_ts > int(decision_epoch) + expiry_sec:
        return None, None, "EXPIRED_NO_FILL"
    px = float(o[j])
    if not (px > 0):
        px = float(c[j])
    if not (px > 0):
        return None, None, "EXPIRED_NO_FILL"
    return bar_ts, px, "FILLED"


def exit_from_bars(ts: np.ndarray, c: np.ndarray, entry_ts: int, hold_sec=RULE["hold_sec"]):
    """만기 시점에 실제 이용 가능했던 마지막 봉 종가로 청산(사후 복원 금지)."""
    end = int(entry_ts) + int(hold_sec)
    j = int(np.searchsorted(ts, end, side="right")) - 1
    if j < 0 or int(ts[j]) < int(entry_ts):
        return None, None, "NO_PRICE"
    gap = end - int(ts[j])
    reason = "120분 만기" if gap <= 300 else "120분 만기(데이터 공백 %dm)" % (gap // 60)
    return int(ts[j]), float(c[j]), reason


# ── 포트폴리오 팔(arm) — 과거 재생·실시간 공용 ───────────────────────────────
class ArmSim:
    """한 팔의 3슬롯·현금·쿨다운 회계. 진입 수량은 진입 시점에 고정(p79 수정 회계).

    * `consider()`: 신호 1건을 시간순으로 받아 ENTER / SKIP_* 을 돌려준다.
    * `settle()`: 만기가 지난 포지션을 (심볼, 청산)으로 닫는다. 청산가는 bars_fn이 준다.
    * 청산이 슬롯·현금을 되돌려주므로 **뒤 신호가 새로 들어오는 구성 변화**가 재현된다.
      (기존 체결분을 삭제하는 방식이 아니다.)
    """

    def __init__(self, name="A", slots=RULE["slots"], equity0=RULE["equity0"],
                 cooldown=RULE["cooldown_sec"], hold_sec=RULE["hold_sec"],
                 cost_add_pct=0.0, exclude=()):
        self.name = name
        self.slots = slots
        self.e0 = float(equity0)
        self.cash = float(equity0)
        self.cooldown = cooldown
        self.hold_sec = hold_sec
        self.cost_add_pct = float(cost_add_pct)   # 스트레스: 손익에서 %p 차감
        self.exclude = set(exclude)               # (symbol, entry_ts) 제외(상위 K건 등)
        self.open = []                            # dict(symbol, entry_ts, exit_ts, notional, qty, entry_px, net)
        self.closed = []
        self.last_entry = {}                      # symbol -> entry_ts
        self.gates = dict(slot=0, cooldown=0, no_cash=0)
        self.n_considered = 0

    # -- 내부 ---------------------------------------------------------------
    def _settle_until(self, t, bars_fn=None, rows=None):
        keep = []
        for p in sorted(self.open, key=lambda x: (x["exit_ts"], x["symbol"])):
            if p["exit_ts"] <= t:
                pnl = p["notional"] * p["net"] / 100.0
                self.cash += p["notional"] + pnl
                p["pnl_abs"] = pnl
                p["cash_after"] = self.cash
                self.closed.append(p)
            else:
                keep.append(p)
        self.open = keep

    def equity_cost(self):
        return self.cash + sum(p["notional"] for p in self.open)

    # -- 공개 ---------------------------------------------------------------
    def settle(self, t):
        """t 이전에 만기가 끝난 포지션 정산(청산가는 consider 시 확정 규칙으로 미리 계산돼 있음)."""
        self._settle_until(t)

    def consider(self, symbol, entry_ts, exit_ts, entry_px, exit_px, reason="120분 만기",
                 signal_ts=None, decision_epoch=None, counterfactual_only=False):
        """신호 1건 → dict(event, ...). counterfactual_only=True면 회계 변화 없이 결과만 낸다."""
        self.n_considered += 1
        self.settle(entry_ts)
        net = net_pnl_pct(entry_px, exit_px) - self.cost_add_pct
        base = dict(symbol=symbol, entry_ts=int(entry_ts), exit_ts=int(exit_ts),
                    entry_px=float(entry_px), exit_px=float(exit_px), net=round(net, 4),
                    exit_reason=reason, signal_ts=(None if signal_ts is None else int(signal_ts)),
                    decision_epoch=(None if decision_epoch is None else int(decision_epoch)))
        if counterfactual_only:
            base["event"] = "COUNTERFACTUAL"
            return base
        if (symbol, int(entry_ts)) in self.exclude:
            base["event"] = "EXCLUDED_TOPK"
            return base
        last = self.last_entry.get(symbol)
        if last is not None and int(entry_ts) - last < self.cooldown:
            self.gates["cooldown"] += 1
            base["event"] = "SKIP_COOLDOWN"
            return base
        if len(self.open) >= self.slots:
            self.gates["slot"] += 1
            base["event"] = "SKIP_SLOT"
            return base
        target = self.equity_cost() / self.slots
        notional = min(self.cash, target)
        if notional <= 1e-9:
            self.gates["no_cash"] += 1
            base["event"] = "SKIP_NO_CASH"
            return base
        qty = notional / float(entry_px)
        pos = dict(symbol=symbol, entry_ts=int(entry_ts), exit_ts=int(exit_ts),
                   notional=notional, qty=qty, entry_px=float(entry_px), net=net,
                   exit_px=float(exit_px), exit_reason=reason, signal_ts=base["signal_ts"])
        self.open.append(pos)
        self.cash -= notional
        self.last_entry[symbol] = int(entry_ts)
        base.update(event="ENTER", notional=round(notional, 8), qty=qty,
                    open_after=len(self.open), cash_after=round(self.cash, 8))
        return base

    def finish(self, t=None):
        """마지막 정산: 남은 포지션 전부 닫는다(재생 종료 시)."""
        end = t if t is not None else max([p["exit_ts"] for p in self.open], default=0)
        self._settle_until(end + 10 ** 9)

    # -- 지표 ---------------------------------------------------------------
    def metrics(self):
        n = len(self.closed)
        nets = np.array([p["net"] for p in self.closed], float)
        pnl = np.array([p.get("pnl_abs", p["notional"] * p["net"] / 100.0) for p in self.closed], float)
        eq = self.cash + sum(p["notional"] for p in self.open)
        out = dict(
            arm=self.name, n_fills=n, gates=dict(self.gates),
            n_considered=self.n_considered,
            equity_end=round(eq, 4),
            portfolio_return_pct=round((eq / self.e0 - 1.0) * 100.0, 4),
            total_pnl=round(float(pnl.sum()), 4) if n else 0.0,
            mean_net=round(float(nets.mean()), 4) if n else None,
            sum_net=round(float(nets.sum()), 4) if n else None,
            win_rate=round(float((nets > 0).mean()), 4) if n else None,
            avg_notional=round(float(np.mean([p["notional"] for p in self.closed])), 4) if n else None,
            realized_mdd_pct=round(_mdd(self.closed, self.e0), 4) if n else 0.0,
        )
        return out


def _mdd(closed, e0):
    eq = float(e0)
    peak = float(e0)
    mdd = 0.0
    for p in sorted(closed, key=lambda x: (x["exit_ts"], x["symbol"])):
        eq += p.get("pnl_abs", p["notional"] * p["net"] / 100.0)
        peak = max(peak, eq)
        if peak > 0:
            mdd = max(mdd, (peak - eq) / peak * 100.0)
    return mdd


# ── 통계 유틸 ───────────────────────────────────────────────────────────────
def bootstrap_ci(vals, B=4000, seed=82, stat=np.mean):
    vals = np.asarray([v for v in vals if v is not None and np.isfinite(v)], float)
    if vals.size < 2:
        return None
    rng = np.random.default_rng(seed)
    m = np.empty(B, float)
    chunk = max(1, min(B, int(4_000_000 // max(vals.size, 1))))
    for s in range(0, B, chunk):
        e = min(B, s + chunk)
        idx = rng.integers(0, vals.size, size=(e - s, vals.size))
        m[s:e] = vals[idx].mean(axis=1)
    lo, hi = np.percentile(m, [2.5, 97.5])
    return [round(float(lo), 6), round(float(hi), 6)]


def day_cluster_ci(items, key="day", B=4000, seed=82, stat=np.mean):
    """items: [{'v':x,'day':d}] — 거래일 클러스터 부트스트랩 95% CI."""
    by = {}
    for it in items:
        by.setdefault(it[key], []).append(it["v"])
    days = list(by)
    if len(days) < 2:
        return None
    rng = np.random.default_rng(seed)
    arr = {d: np.array(v, float) for d, v in by.items()}
    out = []
    for _ in range(B):
        pick = rng.choice(len(days), size=len(days), replace=True)
        out.append(stat(np.concatenate([arr[days[i]] for i in pick])))
    lo, hi = np.percentile(out, [2.5, 97.5])
    return [round(float(lo), 6), round(float(hi), 6)]
