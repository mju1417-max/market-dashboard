#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""GEN3 2×2(−15%·24h) Shadow 와 3시장 공통 회귀시험이 **같은** 특징·신호 ID·시각 규약을 쓰기 위한
공용 원시 함수 모음(순수 numpy, DB 접근 없음).

동결한 규약 (2026-11-28 사용자님 지시 3·4항)
  1) GEN3 후보(UP_MR120) — `research/forward_tracker.py: eval_upbit_gen3` 와 같은 정의.
       · 당일 레인지 하단 15% 이내: (close − day_low)/(day_high − day_low) ≤ 0.15
         (day_high/low = KST 00:00 부터 신호봉까지 관측봉 누적)
       · 같은 KST 일자 60분 수익률 ≤ −1.5% (t−60분 이하 마지막 관측봉 종가)
       · 60분 거래대금 ≥ 1,000만원 (Σ close×volume, [t−59분, t] 60 슬롯)
  2) 24h 고점(인과) — 판단 시각 `t` 까지 **마감**된 봉(bar_ts + 60 ≤ t)이면서 **최초 수신**된 봉
     (bar_receipts.received_at ≤ t)만 쓴다. 신호봉은 제외하고 직전 1,440분(24시간) 고가 최대값.
     → `disc_pct = close / hi24 − 1`(%).  −15.0% 이하가 필터군(C·D).
  3) 신호 ID = `G3X2-{market}-{bar_epoch}`  (bar_epoch = 신호봉 시작 UTC epoch 초).
     연구 코드와 Shadow 가 **같은 수신 로그**에서 같은 ID·특징값·시각을 내야 한다(공통 회귀시험).
  4) 비용 = 업비트 수수료 편도 0.05% + 슬리피지 편도 0.05%(왕복 ≈ 0.20%). GEN3 원장과 동일.
     호가가 관측되면 슬리피지 대신 **실제 스프레드 절반**을 쓰되 둘을 더하지 않는다(중복 차감 금지).

이 파일은 읽기 전용 원시 함수만 담는다. 상태·원장·DB 쓰기는 각 실행기(Shadow runner)의 몫이다.
"""
from __future__ import annotations

import calendar
import time

import numpy as np

# ---------------------------------------------------------------- 상수(동결)
KST_OFF = 9 * 3600
RULE_ID = "GEN3_2X2_D15_H24"

GEN3_POS_MAX = 0.15
GEN3_RET60_MAX = -1.5          # %
GEN3_TURNOVER_MIN = 1e7        # 원
GEN3_COOLDOWN_SEC = 1800       # 종목별 30분 쿨다운(운영 GEN3와 동일)

DISC_THR_PCT = -15.0           # 이번 비교에서 고정(−10/−20·R2 결합 제외)
WIN24_MIN = 1440
MIN_BARS_24H = 120             # 24h 고점 신뢰 최소 관측봉수(수집 커버리지 가드)
MIN_BARS_60M = 6

HOLD_A_MIN = 120               # A·C: 120분 고정 청산
HOLD_B_MIN = 1440              # B·D: 24시간 고정 청산
HORIZONS = {"a": HOLD_A_MIN, "b": HOLD_B_MIN}

FEE_PER_SIDE = 0.0005          # 업비트 0.05%
SLIP_PER_SIDE = 0.0005         # 편도 0.05% → 왕복 0.20%
COST_PCT_ROUNDTRIP = 0.20      # 표기용(왕복 ≈ 0.20%p)

ORDER_KRW = 1_000_000.0        # 호가 잔량 대비 참여율 산정용 가정 주문금액
BOOK_MAX_AGE_SEC = 300         # 호가 관측 유효 나이(5분)
BOOK_STALE_SEC = 3600          # 이보다 오래되면 미관측으로 본다

RID_PREFIX = "G3X2"


# ---------------------------------------------------------------- 시간
def parse_utc(s: str) -> int:
    """'YYYY-MM-DDTHH:MM:SS'(UTC) → epoch. strptime 보다 빠른 정수 파싱."""
    return calendar.timegm((int(s[0:4]), int(s[5:7]), int(s[8:10]),
                            int(s[11:13]), int(s[14:16]), int(s[17:19]), 0, 0, 0))


def utc_str(ep: int) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(int(ep)))


def iso_kst(ep: int | None = None) -> str:
    t = int(time.time()) if ep is None else int(ep)
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(t + KST_OFF))


def kst_day(ep: int) -> str:
    return time.strftime("%Y-%m-%d", time.gmtime(int(ep) + KST_OFF))


def kst_midnight(ep: int) -> int:
    """그 epoch 가 속한 KST 자정(epoch)."""
    e = int(ep) + KST_OFF
    return e - (e % 86400) - KST_OFF


def ceil_minute(ep: int) -> int:
    e = int(ep)
    return e if e % 60 == 0 else e + (60 - e % 60)


def signal_id(market: str, bar_epoch: int) -> str:
    return f"{RID_PREFIX}-{market}-{int(bar_epoch)}"


# ---------------------------------------------------------------- GEN3 후보
def gen3_features(ts: np.ndarray, high: np.ndarray, low: np.ndarray,
                  close: np.ndarray, volume: np.ndarray, i: int) -> dict | None:
    """신호봉 i 의 GEN3(UP_MR120) 특징. 후보가 아니면 None.

    `research/forward_tracker.py: eval_upbit_gen3` 와 동일한 정의·순서로 판정한다
    (당일 레인지 → 60분 수익률 → 60분 거래대금). 반올림은 저장 단계에서만 한다.
    """
    n = len(ts)
    i = int(i)
    if i < 0 or i >= n:
        return None
    t = int(ts[i])
    c = float(close[i])
    if c <= 0 or t <= 0:
        return None
    day0 = kst_midnight(t)
    col = (t - day0) // 60
    if col < 60:
        return None                     # 당일 60분 전 종가가 존재할 수 없는 구간

    # 0) 싼 조건부터(같은 논리곱 — 거절이 훨씬 빠르고 결과는 동일)
    #    60분 수익률(같은 KST 일자)
    ref_cap = t - 3600
    k = i
    while k >= 0 and int(ts[k]) > ref_cap:
        k -= 1
    if k < 0:
        return None
    if kst_midnight(int(ts[k])) != day0:
        return None
    c60 = float(close[k])
    ref_ts = int(ts[k])
    if c60 <= 0:
        return None
    ret60 = (c / c60 - 1.0) * 100.0
    if ret60 > GEN3_RET60_MAX:
        return None
    #    60분 거래대금
    t_from = t - 59 * 60
    if t_from < day0:
        return None
    to60 = 0.0
    k = i
    while k >= 0 and int(ts[k]) >= t_from:
        to60 += float(close[k]) * float(volume[k])
        k -= 1
    if to60 < GEN3_TURNOVER_MIN:
        return None

    # 1) 당일 레인지 하단 15% ------------------------------------------------
    j = i
    while j > 0 and int(ts[j - 1]) >= day0:
        j -= 1
    hi = -np.inf
    lo = np.inf
    for k in range(j, i + 1):
        hk = float(high[k])
        lk = float(low[k])
        if hk > hi:
            hi = hk
        if 0 < lk < lo:
            lo = lk
    if not (hi > 0 and lo > 0 and hi >= lo):
        return None
    pos = (c - lo) / max(hi - lo, 1e-9)
    if pos > GEN3_POS_MAX + 1e-12:
        return None

    return dict(intraday_pos=pos, day_high=hi, day_low=lo,
                day_range_pct=((hi / lo - 1.0) * 100.0) if lo > 0 else None,
                ret_60m_pct=ret60, ret60_ref_gap_min=int(round((t - ref_ts) / 60.0)),
                turnover_60m_krw=to60, kst_minute_of_day=int(col))


# ---------------------------------------------------------------- 24h 고점(인과)
def hi24_series(ts: np.ndarray, high: np.ndarray, eligible: np.ndarray | None = None,
                window_min: int = WIN24_MIN) -> tuple[np.ndarray, np.ndarray]:
    """전 구간용 직전 24h 고점 시계열(벡터·단조 덱). 신호봉 제외, eligible=False 봉은 제외.

    반환 (hi24, n_bars). `causal_hi24` 의 스칼라 경로와 같은 정의를 O(n) 으로 훑는다
    (두 구현의 일치 여부는 공통 회귀시험이 실데이터로 대조한다).
    """
    ts = np.asarray(ts, np.int64)
    high = np.asarray(high, np.float64)
    n = len(ts)
    hi = np.full(n, np.nan)
    cnt = np.zeros(n, np.int32)
    if n == 0:
        return hi, cnt
    ok = np.ones(n, bool) if eligible is None else np.asarray(eligible, bool)
    pref = np.concatenate([[0], np.cumsum(ok.astype(np.int64))])
    j_lo = np.searchsorted(ts, ts - int(window_min) * 60, side="left")
    cnt = (pref[np.arange(n)] - pref[j_lo]).astype(np.int32)
    dq: list[int] = []
    head = 0                     # dq 의 유효 시작(앞에서 잘라낸 쓰레기)
    lo_bound = ts - int(window_min) * 60
    for i in range(n):
        lb = lo_bound[i]
        while head < len(dq) and ts[dq[head]] < lb:
            head += 1
        if head > 4096:          # 메모리 유지(가끔 압축)
            dq = dq[head:]
            head = 0
        if head < len(dq):
            hi[i] = high[dq[head]]
        if not ok[i]:
            continue
        v = high[i]
        while len(dq) > head and high[dq[-1]] <= v:
            dq.pop()
        dq.append(i)
    return hi, cnt


def causal_hi24(ts: np.ndarray, high: np.ndarray, recv: np.ndarray, i: int, t_dec: int,
                window_min: int = WIN24_MIN, use_receipts: bool = True) -> dict:
    """신호봉 i 시점의 **직전 24시간 고점**을 판단 시각 t_dec 기준 인과로 계산한다.

    자격:  ts ≥ ts[i] − window_min*60  AND  ts ≤ ts[i] − 60 (신호봉 제외·직전 봉까지)
           AND ts + 60 ≤ t_dec          (판단 시각까지 마감)
           AND (recv < 0 인 봉은 그대로, 그 외에는) recv ≤ t_dec  (최초 수신 ≤ 판단 시각)

    recv 원소가 음수(−1)면 "그 봉의 최초 수신 시각을 모른다"는 뜻이고,
    이때는 마감 조건만 적용하고 `n_unknown_receipts` 로 센다(미래 정보를 쓰지는 않는다).

    반환: dict(hi24, n_bars, n_unknown_receipts, basis)
    """
    ts = np.asarray(ts)
    high = np.asarray(high, dtype=np.float64)
    recv = np.asarray(recv, dtype=np.int64)
    i = int(i)
    t = int(ts[i])
    lo = t - int(window_min) * 60
    hi_lim = t - 60
    m = (ts >= lo) & (ts <= hi_lim) & (ts + 60 <= int(t_dec))
    if use_receipts:
        known = recv >= 0
        m &= (~known) | (recv <= int(t_dec))
    sel = np.flatnonzero(m)
    if len(sel) == 0:
        return dict(hi24=None, n_bars=0, n_unknown_receipts=0, basis="empty")
    hi = float(np.max(high[sel]))
    n_unknown = int(np.sum(recv[sel] < 0)) if use_receipts else int(len(sel))
    basis = "received_bar" if n_unknown == 0 else "completed_bar_partial"
    return dict(hi24=hi, n_bars=int(len(sel)), n_unknown_receipts=n_unknown, basis=basis)


def disc_pct(close_px: float, hi24: float | None) -> float | None:
    if hi24 is None or hi24 <= 0:
        return None
    return (float(close_px) / float(hi24) - 1.0) * 100.0


def is_filtered(disc: float | None, thr: float = DISC_THR_PCT) -> bool:
    """−15.0% 이하 필터군(C·D) 여부. disc 없으면 False."""
    return disc is not None and disc <= thr + 1e-12


# ---------------------------------------------------------------- 비용·손익
def slip_used(spread_bp: float | None, base: float = SLIP_PER_SIDE) -> float:
    """편도 슬리피지(비율). 호가 스프레드가 관측되면 **둘 중 큰 값**(더하지 않는다)."""
    if spread_bp is None or spread_bp <= 0:
        return base
    half = (float(spread_bp) / 2.0) / 1e4
    return max(base, min(half, 0.02))       # 2% 상한(이상치 방어)


def net_entry_price(px: float, slip: float = SLIP_PER_SIDE, fee: float = FEE_PER_SIDE) -> float:
    return float(px) * (1.0 + fee) * (1.0 + slip)


def net_exit_price(px: float, slip: float = SLIP_PER_SIDE, fee: float = FEE_PER_SIDE) -> float:
    return float(px) * (1.0 - fee) * (1.0 - slip)


def pnl_pct(entry_px: float, exit_px: float, slip_entry: float = SLIP_PER_SIDE,
            slip_exit: float = SLIP_PER_SIDE, fee: float = FEE_PER_SIDE) -> float:
    """GEN3 원장과 같은 방식(편도 fee+slip 곱)의 비용 차감 손익(%)."""
    ne = net_entry_price(entry_px, slip_entry, fee)
    nx = net_exit_price(exit_px, slip_exit, fee)
    return (nx / ne - 1.0) * 100.0


# ---------------------------------------------------------------- 빠른 사전 여과
DAY_SEC = 86400


def day_ids(ts: np.ndarray) -> np.ndarray:
    """봉별 KST 일 번호(자정 기준)."""
    return (np.asarray(ts, np.int64) + KST_OFF) // DAY_SEC


def candidate_prefilter(ts: np.ndarray, high: np.ndarray, low: np.ndarray,
                        close: np.ndarray, volume: np.ndarray,
                        margin: float = 0.002) -> np.ndarray:
    """`gen3_features` 를 호출할 후보만 남기는 벡터 사전 여과(여유 있게 느슨하게).

    정확 판정은 언제나 `gen3_features` 가 한다. 이 함수는 전 구간 재계산(replay)에서
    봉 수십만 개를 스칼라로 훑지 않기 위한 것이고, 문턱을 margin 만큼 느슨하게 잡아
    진짜 후보를 떨어뜨리지 않는다(빠뜨림 0 을 우선).
    """
    ts = np.asarray(ts, np.int64)
    high = np.asarray(high, float)
    low = np.asarray(low, float)
    close = np.asarray(close, float)
    volume = np.asarray(volume, float)
    n = len(ts)
    if n == 0:
        return np.zeros(0, bool)
    did = day_ids(ts)
    # 일자별 누적 고/저
    hi = np.empty(n)
    lo = np.empty(n)
    start = 0
    for i in range(1, n + 1):
        if i == n or did[i] != did[start]:
            hi[start:i] = np.maximum.accumulate(high[start:i])
            seg = np.where(low[start:i] > 0, low[start:i], np.inf)
            lo[start:i] = np.minimum.accumulate(seg)
            start = i
    rng = np.where((hi > 0) & (lo > 0) & np.isfinite(lo), hi - lo, np.nan)
    with np.errstate(invalid="ignore", divide="ignore"):
        pos = np.where(rng > 0, (close - lo) / rng, np.nan)
    m_pos = pos <= GEN3_POS_MAX + margin
    # 같은 KST 일자 60분 전 종가
    j60 = np.searchsorted(ts, ts - 3600, side="right") - 1
    ok60 = j60 >= 0
    j60c = np.where(ok60, j60, 0)
    same_day = ok60 & (did[j60c] == did)
    with np.errstate(invalid="ignore", divide="ignore"):
        ret = np.where(same_day & (close[j60c] > 0), close / close[j60c] - 1.0, np.nan) * 100.0
    m_ret = ret <= GEN3_RET60_MAX + margin * 100.0
    # 60분 거래대금
    cum = np.concatenate([[0.0], np.cumsum(close * volume)])
    jto = np.searchsorted(ts, ts - 59 * 60, side="left")
    to60 = cum[np.arange(n) + 1] - cum[jto]
    m_to = to60 >= GEN3_TURNOVER_MIN * (1.0 - margin)
    # 당일 60분 슬롯
    day0 = did * DAY_SEC - KST_OFF
    col = (ts - day0) // 60
    m_col = (col >= 60) & (ts - 59 * 60 >= day0)
    return m_pos & m_ret & m_to & m_col


# ---------------------------------------------------------------- 쿨다운
def cooldown_keep(epochs: list[int], cooldown_sec: int = GEN3_COOLDOWN_SEC) -> list[int]:
    """오름차순 신호 epoch 목록에서 종목별 쿨다운을 적용한 부분집합(운영 GEN3와 같은 규칙)."""
    out: list[int] = []
    last = -10 ** 12
    for e in sorted(int(x) for x in epochs):
        if e - last < cooldown_sec:
            continue
        last = e
        out.append(e)
    return out


# ---------------------------------------------------------------- 연구 경로(전 구간 재계산)
def evaluate_gen3_signals(ts: np.ndarray, open_: np.ndarray, high: np.ndarray,
                          low: np.ndarray, close: np.ndarray, volume: np.ndarray,
                          recv: np.ndarray | None, t_dec: int,
                          window_min: int = WIN24_MIN,
                          cooldown_sec: int = GEN3_COOLDOWN_SEC,
                          market: str = "") -> list[dict]:
    """한 종목의 전 구간에서 GEN3 후보를 뽑아 인과 24h 고점·disc 를 붙여 돌려준다.

    연구 코드 경로(전 구간 일괄). Shadow 는 증분 루프에서 `gen3_features`+`causal_hi24` 를
    하나씩 호출한다 — 두 경로가 같은 원시 함수를 쓰되 창·정렬·ID 규약을 각자 조립하므로
    공통 회귀시험이 두 산출을 직접 대조할 수 있다.

    `recv`: 봉별 최초 수신 epoch(모르면 −1). None 이면 전부 미상으로 본다.
    """
    n = len(ts)
    if n < 62:
        return []
    if recv is None:
        recv = np.full(n, -1, np.int64)
    pre = candidate_prefilter(ts, high, low, close, volume)
    feats = {}
    idx = []
    for i in np.flatnonzero(pre):
        i = int(i)
        f = gen3_features(ts, high, low, close, volume, i)
        if f is not None:
            idx.append(i)
            feats[i] = f
    keep = set(cooldown_keep([int(ts[i]) for i in idx], cooldown_sec))
    out = []
    for i in idx:
        if int(ts[i]) not in keep:
            continue
        f = feats[i]
        h = causal_hi24(ts, high, recv, i, t_dec, window_min)
        d = disc_pct(float(close[i]), h["hi24"])
        out.append(dict(
            id=signal_id(market, int(ts[i])), market=market,
            signal_bar_ts=utc_str(int(ts[i])), signal_epoch=int(ts[i]),
            bar_close_epoch=int(ts[i]) + 60,
            feat_basis=h["basis"], hi24=h["hi24"], n_bars_24h=h["n_bars"],
            n_unknown_receipts=h["n_unknown_receipts"], disc_pct=d,
            filtered=is_filtered(d), **f))
    return out
