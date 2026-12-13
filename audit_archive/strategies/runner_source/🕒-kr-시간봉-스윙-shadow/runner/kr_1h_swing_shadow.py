#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""🕒 KR 1시간봉 스윙 통합 Shadow — P119 통과 3공식 + P120 A + F2 DEEP5 전진 관측 엔진 (비거래 · AI 호출 0).

고정 규칙 (research/.p119/finalists.json · lib119.py 와 같은 수식 · 이 파일에서 바꾸지 않는다)
  KR_INDEXDIP_RANGE  idx_r24 <= -0.035364 & rng24 >= 0.21448 & idx_ma60 <= 0 → 72h · +10% · 0.25%   [주력]
                     2026-12-13 11:14 KST 에 H1 필터(idx_ma60 <= 0 = 지수 ≤ 60일선)를 추가했다.
                     정의 변경 시각·이전 조건은 원장 `rule_changes`·`spec.<rule>.conds` 에 남고,
                     변경 전 신호는 `def_epoch` 없이 그대로 보존된다(stats.rules.<rule>.legacy).
  KR_BREAK_VR25      hh120  >= -0.005    & vr6_24 >= 2.5              → 72h · +10% · 0.25%             [후보]
  KR_PARAB_H72       rng24  >=  0.21448  & hh24  >= -0.0046083        → 72h · +10% · 0.25%             [후보]
  KR_INDEXDIP_MLP_A  위 KR_INDEXDIP_RANGE ∩ P120 MLP알파 횡단면 상위 1%  → 72h · +10% · 0.25%       [P120 A · 전진검증]
                     (research/.p120/models/p120_kr1h_mlp_alpha.joblib · 피처 34개 ↔ lib119.compute 동일)
  KR_INDEXDIP_DEEP5  KR_INDEXDIP_RANGE 조건 ∩ idx_r24 <= -0.05          → 72h · +10% · 0.25%       [F2 · 전진검증 · 최우선 태그]
                     (= idx_r24 <= -0.05 & rng24 >= 0.21448 & idx_ma60 <= 0 — H1 필터를 RANGE 와 똑같이 상속)
                     (work_kr_1h_f2/KR_1H_F2_RESULT.md §4 · §10 — 기존 5슬롯·72h 락을 공유하는 태그일 뿐,
                      별도 계좌·추가 슬롯 없음. 같은 봉에서 RANGE 와 겹치면 rank 최소(=우선)인 DEEP5 로 남는다)

특징 정의 (lib119.compute KR 1h · 봉 오프셋 = 거래시간 봉 수, float32 비교)
  rng24   = (max(high,24) - min(low,24)) / close
  hh24    = close / max(high,24) - 1
  hh120   = close / max(high,120) - 1
  vr6_24  = mean(volume,6) / mean(volume,24)
  idx_r24 = KOSPI(^KS11) 봉 종가 / 24봉 전 값 - 1     (봉 시각 기준 as-of 정렬)
  idx_ma60 = KOSPI(^KS11) 봉 종가 / 지수 360봉(≈60거래일) 단순평균 - 1  (H1 필터 · 특성 2026-12-13 실측 확인)

체결 (§10 명세)
  진입  = 신호봉 다음 봉 시가 (spec)  /  실제 관측은 판단 시각 J 의 최신가(장중일 때) — 둘 다 기록한다.
  필터  = 진입가가 신호봉 종가 대비 +5% 초과면 미체결 · 진입봉 가격고정(시=고=저) 미체결 ·
          진입봉 거래량 < 신호봉의 20% 미체결 · 신호봉 몸통 +25% 이상 제외 · 진입가 1,000원 미만 제외
  청산  = +10% 지정가(봉 고가 터치 시 max(시가, 목표)) · 손절 없음 · 신호봉 시각 +72시간 봉 종가
  슬롯  = 시장 1개 · 5슬롯 · 종목당 자본 1/5 · 진입 시 거래대금 우선 · 결정은 최초 1회 고정

경계: 실주문·자동주문·예산 집행·추천 발송·텔레그램 없음. 기존 DB 는 mode=ro. 쓰기는 state/ 뿐.
"""
import argparse
import json
import os
import sqlite3
import sys
import time
import traceback
from datetime import date, datetime, time as dtime, timedelta, timezone
from pathlib import Path

import numpy as np

KST = timezone(timedelta(hours=9))
ROOT = Path("/workspace")
P119 = ROOT / "research" / ".p119"
BASE_DB = P119 / "bars.db"
FINALISTS = P119 / "finalists.json"
P119_FEAT = P119 / "feat_KR.npz"          # 셀프테스트 피처 대조용(읽기 전용)
P120 = ROOT / "research" / ".p120"
P120_MODELS = P120 / "models"
P120_FEAT = P119_FEAT

VERSION = "kr_1h_swing_shadow/v1"
# H1 필터 — 지수(^KS11)가 60일선(360봉 단순평균) 이하인 봉에서만 급락을 산다.
# 근거: work_kr_1h_f2b/KR_1H_F2B_RESULT.md §8-1 A안(유일한 실효안 — 태그는 부분집합이라 효과 0),
#       2026-12-13 정욱님 승인. idx_ma60 은 feats() 가 이미 계산하므로 신규 특징 코드가 없다.
H1_FILTER = ("idx_ma60", "<=", 0.0)
H1_EPOCH = "2026-12-13"          # 정의 변경일(KST) — 이 날 이후 신호에 def_epoch 로 표시한다
H1_NOTE = ("H1 필터 적용: idx_ma60 <= 0 (지수 ≤ 60일선) — "
           "work_kr_1h_f2b KR_1H_F2B_RESULT.md §8-1 A안 · 2026-12-13 승인")
TIER = "전진검증 중 · 비거래"
MARKET = "KR"
IDX_TICKER = "^KS11"

# P119 표본 동결 — 2026-11-27 05:00 UTC (마지막 KR 1h 봉). 이후 봉은 전진 몫.
PARITY_LAST_TS = 1795755600

RULES = {
    "KR_INDEXDIP_RANGE": dict(
        label="KR 주력 시장급락+레인지", role="주력", H=72, tp=0.10, cost=0.0025, rank=0,
        conds=[("idx_r24", "<=", -0.035364), ("rng24", ">=", 0.21448), H1_FILTER],
        parity_conds=[("idx_r24", "<=", -0.035364), ("rng24", ">=", 0.21448)],
        epoch=H1_EPOCH, epoch_note=H1_NOTE, h1=True,
        p119="research/reports/p119_intraday_swing_long_discovery_20261129.md §6.1",
        p119_oos="+2.02%/건 (CI +0.48~+3.38, 3,917건/83일, 승률 62%, 5슬롯 +80% MDD −17%)"),
    "KR_BREAK_VR25": dict(
        label="KR 돌파+거래량", role="후보(전진검증)", H=72, tp=0.10, cost=0.0025, rank=1,
        conds=[("hh120", ">=", -0.005), ("vr6_24", ">=", 2.5)],
        p119="research/reports/p119_intraday_swing_long_discovery_20261129.md §6.3",
        p119_oos="+2.37%/건 (CI +0.57~+4.08, 133건/93일, 승률 60%, 5슬롯 +82% MDD −10%)"),
    "KR_PARAB_H72": dict(
        label="KR 파라볼릭 모멘텀", role="후보(전진검증)", H=72, tp=0.10, cost=0.0025, rank=2,
        conds=[("rng24", ">=", 0.21448), ("hh24", ">=", -0.0046083)],
        p119="research/reports/p119_intraday_swing_long_discovery_20261129.md §6.4",
        p119_oos="+1.36%/건 (CI +0.18~+2.46, 660건/184일, 승률 57%, 5슬롯 +143% MDD −40%)"),
    # P120 방안 A — 시장 급락 규칙(P119 KR_INDEXDIP_RANGE 와 같은 문턱) ∩ MLP알파 횡단면 상위 1%.
    # 절대 점수 문턱을 쓰지 않는다(봉 단위 횡단면 백분위 순위 고정 — P120 §2.2 선택방식 ①).
    "KR_INDEXDIP_MLP_A": dict(
        label="KR 급락∩MLP알파 상위1%", role="P120 A(전진검증)", H=72, tp=0.10, cost=0.0025, rank=3,
        conds=[("idx_r24", "<=", -0.035364), ("rng24", ">=", 0.21448)],
        model=dict(key="p120_kr1h_mlp_alpha", kind="mlp_alpha", pct=1.0, lookback_bars=520,
                   target="day_neutral_payoff", label=dict(H=72, TP=0.10)),
        p120="research/reports/p120_long_horizon_mlp_swing_20261129.md §7 A · §10",
        p120_oos="+3.39%/건 (CI +1.74~+4.89, 406건/74일, 승률 67.2%, 상위5일 제외 +2.23%, 5슬롯 +144% MDD −20.7%) · 규칙 단독 +1.99% 대비 +1.40%p"),
    # 2026-12-13 F2 재검증 통과분 — KR_INDEXDIP_RANGE 의 **부분집합**(더 깊은 지수급락)에 붙이는 5번째 규칙(태그).
    # 별도 계좌·슬롯을 만들지 않고 같은 5슬롯·종목당 1/5·비복리·72h 락을 그대로 공유한다(결과 문서 §10).
    # 청산은 RANGE 와 동일(72h · +10% 지정가 · 무손절)이고 rank 를 가장 낮춰(최우선) 태그 경쟁에서 이긴다.
    # 근거: work_kr_1h_f2/KR_1H_F2_RESULT.md §4(C1~C6 전부 통과) · §9(위험) · §10(부착 방식) · §7-2(전진 기대치는 A3).
    "KR_INDEXDIP_DEEP5": dict(
        label="KR 깊은급락+레인지", role="F2(전진검증)", H=72, tp=0.10, cost=0.0025, rank=-1,
        conds=[("idx_r24", "<=", -0.05), ("rng24", ">=", 0.21448), H1_FILTER],
        epoch=H1_EPOCH, epoch_note=H1_NOTE, h1=True,
        f2="work_kr_1h_f2/KR_1H_F2_RESULT.md §4 · §10",
        f2_oos="+3.70%/건 (CI +2.38~+4.77, 2,736건/71일, 승률 71.2%, 상위5일 제외 +2.54%, 5슬롯 +123.3% MDD −15.4%) · 전진 기대 +2.3%/건·승률 64%(A3) · 월 2.4일 희소"),
}

SLOTS = 5
WEIGHT = 1.0 / SLOTS
MODEL_RULES = tuple(k for k, v in RULES.items() if v.get("model"))
P120_LOOKBACK_BARS = 520   # 피처 최장 창 480봉 + 여유(lib119 과 같은 창을 덮는다)
P120_MAX_BARS = 4          # 한 회차에 채점하는 봉 수 상한(3시간 이내 봉만 채점하므로 실질 1~3개)
MIN_PX = 1000.0
MAXGAP = 0.05
MAXBAR = 0.25
VOLFRAC = 0.2
LOOKBACK_DAYS = 240
MATURITY_CLOSED = 25
MATURITY_DAYS = 21
LATE_HOURS = 3.0            # 신호봉 마감 후 이보다 늦게 판단하면 소급 진입하지 않는다
FETCH_BATCH = 35
FETCH_MAX_BATCHES = 3
FETCH_BUDGET_S = 10.0

# ---- 지수 봉 결측 감시(2026-12-13 수리) -------------------------------------------------
# 위험: RANGE·DEEP5·MLP_A 는 지수(^KS11) 봉이 없거나 뒤처지면 idx_r24·idx_ma60 이
#       NaN(또는 낡은 값)이 되어 신호가 0건이 되는데, 기존 경로는 그대로 quiet(rc=1)로
#       지나가 "신호 없음"과 "지수 데이터 없음"이 구별되지 않았다(조용한 침묵).
# 수리: (a) 결측/지연을 매 회차 측정해 `idx_guard`·`state/idx_health.txt`·`tick.log` 에 남기고,
#       (b) 결측봉이 아직 살 수 있는 시간(LATE_HOURS) 안이면 **커서를 붙잡아** 지수 봉이 늦게 와도
#           그 봉의 신호를 잃지 않게 하고(지수 봉 도착 뒤 재평가),
#       (c) 장중 실제 결측이 연속 확인되면 rc=2(수리 턴)로 명시 경보한다.
IDX_GUARD_RECENT_BARS = 30   # 결측을 훑는 최근 확정 종목봉 수(하루 6봉 → ≈5거래일)
IDX_GUARD_TICKS_ALERT = 2    # 연속 2회차(15분×2 = 30분) 확인되면 수리 턴
IDX_GUARD_HOLD_HOURS = LATE_HOURS   # 이 시간 안의 결측만 커서를 붙잡는다(그 뒤엔 소급 진입 불가)

OPS = {"<=": np.less_equal, ">=": np.greater_equal, ">": np.greater, "<": np.less}


# ------------------------------------------------------------------ 시간
def now_kst():
    return datetime.now(KST)


def kst(ts):
    return datetime.fromtimestamp(int(ts), KST)


def hhmm(ts):
    return kst(ts).strftime("%m-%d %H:%M")


def today_str(d=None):
    return (d or now_kst()).date().isoformat()


def bar_close_ts(ts):
    """1h 봉 마감 시각(UTC epoch). KR 정규장 마지막 봉(14:00 KST 시작)만 15:30 마감."""
    d = kst(ts)
    if d.hour == 14:
        return int(ts) + 90 * 60
    return int(ts) + 60 * 60


def is_complete(ts, now):
    """봉이 확정됐는가 — 마감 +60초 유예(yfinance 반영 지연)."""
    return (now.timestamp() if hasattr(now, "timestamp") else float(now)) >= bar_close_ts(ts) + 60


def in_session(dt):
    """KR 정규장(평일 09:00~15:30 KST)."""
    if dt.weekday() >= 5:
        return False
    m = dt.hour * 60 + dt.minute
    return 9 * 60 <= m <= 15 * 60 + 30


def in_fetch_window(dt):
    if dt.weekday() >= 5:
        return False
    m = dt.hour * 60 + dt.minute
    return 9 * 60 + 2 <= m <= 16 * 60 + 10


def bar_key(dt):
    """지금 '진행 중'인(or 마지막으로 마감된) 1h 봉의 시작 시각 — 회차당 1번만 받는다."""
    d = dt.date()
    m = dt.hour * 60 + dt.minute
    if m < 9 * 60:
        back = 1
        while True:
            d2 = d - timedelta(days=back)
            if d2.weekday() < 5:
                return datetime.combine(d2, dtime(14, 0), KST).timestamp()
            back += 1
    hr = min(max(9, dt.hour), 14)
    return datetime.combine(d, dtime(hr, 0), KST).timestamp()


def state_paths(state_dir):
    s = Path(state_dir)
    return dict(dir=s, ledger=s / "kr_1h_swing_shadow.json", overlay=s / "overlay.db",
                log=s / "tick.log", err=s / "runner.err", verdict=s / "verdict_pending.json",
                selftest=s / "selftest.json", lock=s / "tick.lock",
                idx_txt=s / "idx_health.txt")


def atomic_json(path, obj):
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(p.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    os.replace(tmp, p)


def jload(path, default=None):
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except Exception:
        return default


# ------------------------------------------------------------------ DB
def open_overlay(state_dir):
    s = state_paths(state_dir)
    s["dir"].mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(str(s["overlay"]), timeout=20)
    con.execute("PRAGMA journal_mode=WAL")
    con.executescript("""
    CREATE TABLE IF NOT EXISTS bars(
      market TEXT NOT NULL, symbol TEXT NOT NULL, ts INTEGER NOT NULL,
      open REAL, high REAL, low REAL, close REAL, volume REAL, value REAL,
      fetched_at TEXT, PRIMARY KEY(market, symbol, ts));
    CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT);
    """)
    con.commit()
    return con


def base_con():
    return sqlite3.connect("file:%s?mode=ro" % BASE_DB, uri=True, timeout=15)


def _empty_overlay():
    """overlay 없이 병합하는 빈 대역 — 동결 기준 DB 만으로 재현·검증할 때 쓴다."""
    con = sqlite3.connect(":memory:")
    con.execute("CREATE TABLE bars(market TEXT, symbol TEXT, ts INTEGER, open REAL, high REAL, "
                "low REAL, close REAL, volume REAL, value REAL, fetched_at TEXT)")
    return con


def base_universe():
    con = base_con()
    try:
        rows = con.execute(
            "select symbol, name from symbols where market=? and interval='1h' and n_bars>0 "
            "order by symbol", (MARKET,)).fetchall()
        last = con.execute("select max(ts) from bars where market=? and interval='1h'", (MARKET,)).fetchone()[0]
    finally:
        con.close()
    return [(s, nm or "") for s, nm in rows], int(last or 0)


def load_series(overlay, now, lookback_days=LOOKBACK_DAYS, upto=None):
    """기준 DB(mode=ro) + overlay 병합 → {symbol: dict(ts,o,h,l,c,v,val,ts_src)}. overlay 가 덮는다."""
    lo = int((now - timedelta(days=lookback_days)).timestamp())
    hi = int(upto if upto is not None else now.timestamp()) + 3 * 86400
    acc = {}
    con = base_con()
    try:
        for sym, ts, o, h, l, c, v, val in con.execute(
                "select symbol, ts, open, high, low, close, volume, value from bars "
                "where market=? and interval='1h' and ts>=? and ts<=? order by symbol, ts",
                (MARKET, lo, hi)):
            acc.setdefault(sym, {})[int(ts)] = (o, h, l, c, v, val if val is not None else c * v)
    finally:
        con.close()
    for sym, ts, o, h, l, c, v, val in overlay.execute(
            "select symbol, ts, open, high, low, close, volume, value from bars "
            "where market=? and ts>=? order by symbol, ts", (MARKET, lo)):
        acc.setdefault(sym, {})[int(ts)] = (o, h, l, c, v, val if val is not None else c * v)
    return _pack(acc)


def _pack(acc):
    out = {}
    for sym, mp in acc.items():
        if len(mp) < 3:
            continue
        ts = np.array(sorted(mp), np.int64)
        arr = np.array([mp[t] for t in ts], float)
        ok = np.isfinite(arr).all(axis=1) & (arr[:, 3] > 0)
        if not ok.all():
            ts, arr = ts[ok], arr[ok]
        if len(ts) < 3:
            continue
        out[sym] = dict(ts=ts, o=arr[:, 0], h=arr[:, 1], l=arr[:, 2], c=arr[:, 3],
                        v=arr[:, 4], val=arr[:, 5])
    return out


def load_index(overlay, now, lookback_days=LOOKBACK_DAYS):
    lo = int((now - timedelta(days=lookback_days)).timestamp())
    mp = {}
    con = base_con()
    try:
        for ts, c in con.execute(
                "select ts, close from bars where market='REF' and interval='1h' and symbol=? and ts>=? order by ts",
                (IDX_TICKER, lo)):
            mp[int(ts)] = float(c)
    finally:
        con.close()
    for ts, c in overlay.execute(
            "select ts, close from bars where market='REF' and symbol=? and ts>=? order by ts",
            (IDX_TICKER, lo)):
        mp[int(ts)] = float(c)
    if not mp:
        return np.array([], np.int64), np.array([], float)
    ks = np.array(sorted(mp), np.int64)
    return ks, np.array([mp[k] for k in ks], float)


# ------------------------------------------------------------------ 지수 봉 결측 감시
def index_health(series, ikeys, now, n_recent=IDX_GUARD_RECENT_BARS):
    """지수(^KS11) 봉이 종목 봉과 같은 시각에 있는지 매 회차 확인한다(네트워크 0).

    종목 봉 시각 집합은 **정각 봉을 2종목 이상이 본 시각**만 쓴다(꼬리 종목의
    들쭉날쭉한 봉 때문에 없는 결측을 만들지 않는다). 판정
      · OK      — 최근 확정 종목봉마다 지수 봉이 있다
      · MISSING — 지수 봉이 뒤처졌거나(lag_bars>0) 최근 창에 빠진 봉이 있다
      · EMPTY   — 종목 봉은 있는데 지수 봉이 **하나도** 없다(idx 특징 전부 NaN → 지수 규칙 0건)
      · NO_DATA — 비교할 종목 봉이 아직 없다(첫 회차 등) — 경보 아님
    `hold_ts` 는 커서를 붙잡을 종목봉 시각(결측 첫 봉의 **직전** 종목봉)이다. 결측봉이
    아직 살 수 있는 시간(IDX_GUARD_HOLD_HOURS) 안일 때만 채운다 — 그 뒤엔 소급 진입이
    불가능하므로 커서를 붙잡아 봐야 신호를 못 살리고 다른 규칙만 늦어진다.
    """
    h = dict(status="NO_DATA", at=now.isoformat(timespec="seconds"),
             last_idx_ts=None, last_stock_ts=None, lag_bars=0, missing_n=0, missing=[])
    if not series:
        return h
    lo = now.timestamp() - 15 * 86400
    cnt = {}
    for s in series.values():
        for t in s["ts"]:
            if t >= lo:
                t = int(t)
                cnt[t] = cnt.get(t, 0) + 1
    # 정각 봉 + **2종목 이상**이 본 시각만 기준으로 삼는다(한 종목짜리 이상치 시각 배제).
    # 실측 2026-10~12: 1h 종목봉 시각 299개 전부 정각이고 최소 커버리지 277/281종목 —
    # 2종목 기준은 한 종목의 늦은/이상 봉으로 없는 결측을 만들지 않는다.
    need = 2
    stock_ts = [t for t in sorted(cnt)
                if cnt[t] >= need and is_complete(t, now) and kst(t).minute == 0]
    if stock_ts:
        h["last_stock_ts"] = stock_ts[-1]
        h["last_stock_kst"] = hhmm(stock_ts[-1])
    if not ikeys.size:
        h["status"] = "EMPTY" if stock_ts else "NO_DATA"
        return h
    last_idx = int(ikeys[-1])
    h["last_idx_ts"] = last_idx
    h["last_idx_kst"] = hhmm(last_idx)
    if not stock_ts:
        return h
    idx_set = set(int(x) for x in ikeys)
    recent = stock_ts[-int(max(1, n_recent)):]
    miss = [t for t in recent if t not in idx_set]
    lag = sum(1 for t in stock_ts if t > last_idx)
    h["lag_bars"] = int(lag)
    h["missing_n"] = len(miss)
    h["missing"] = [hhmm(t) for t in miss[-6:]]
    h["checked"] = len(recent)
    h["status"] = "OK"
    if miss or lag:
        h["status"] = "MISSING"
        first = miss[0] if miss else min(t for t in stock_ts if t > last_idx)
        h["first_missing_kst"] = hhmm(first)
        prev = [t for t in stock_ts if t < first]
        fresh = (now.timestamp() - bar_close_ts(first)) <= IDX_GUARD_HOLD_HOURS * 3600
        h["hold_ts"] = (prev[-1] if (prev and fresh) else None)
    return h


def _idx_tag(ih):
    """tick.log·state 한 줄 표기."""
    st = ih.get("status")
    if st == "EMPTY":
        return "idx_empty"
    if st == "MISSING":
        return "idx_missing(lag=%d,miss=%d%s)" % (
            int(ih.get("lag_bars") or 0), int(ih.get("missing_n") or 0),
            (",last_idx=%s" % ih.get("last_idx_kst")) if ih.get("last_idx_kst") else "")
    return "idx_ok"


# ------------------------------------------------------------------ 특징 (lib119 동일 · float32 비교)
def rmean(a, n):
    ok = ~np.isnan(a)
    x = np.where(ok, a, 0.0)
    out = np.full(len(a), np.nan)
    if len(a) < n:
        return out
    cs = np.concatenate([[0.0], np.cumsum(x)])
    cc = np.concatenate([[0.0], np.cumsum(ok.astype(float))])
    s = cs[n:] - cs[:-n]
    k = cc[n:] - cc[:-n]
    out[n - 1:] = np.where(k >= max(2, n // 2), s / np.maximum(k, 1), np.nan)
    return out


def rstd(a, n):
    ok = ~np.isnan(a)
    x = np.where(ok, a, 0.0)
    out = np.full(len(a), np.nan)
    if len(a) < n:
        return out
    cs = np.concatenate([[0.0], np.cumsum(x)])
    cs2 = np.concatenate([[0.0], np.cumsum(x * x)])
    cc = np.concatenate([[0.0], np.cumsum(ok.astype(float))])
    s = cs[n:] - cs[:-n]
    s2 = cs2[n:] - cs2[:-n]
    k = np.maximum(cc[n:] - cc[:-n], 1)
    mean = s / k
    var = s2 / k - mean * mean
    out[n - 1:] = np.where(k >= max(3, n // 2), np.sqrt(np.maximum(var, 0)), np.nan)
    return out


def rmax(a, n):
    out = np.full(len(a), np.nan)
    if len(a) < n:
        return out
    out[n - 1:] = np.max(np.lib.stride_tricks.sliding_window_view(a, n), axis=1)
    return out


def rmin(a, n):
    out = np.full(len(a), np.nan)
    if len(a) < n:
        return out
    out[n - 1:] = np.min(np.lib.stride_tricks.sliding_window_view(a, n), axis=1)
    return out


def feats(s, ikeys, ivals):
    """종목 1개 특징. 모든 값은 i번째 봉(그 봉 종가)까지의 정보만. lib119 와 같은 식·같은 float32."""
    c, o, h, l, v = s["c"], s["o"], s["h"], s["l"], s["v"]
    n = len(c)
    f = {}
    r1 = np.full(n, np.nan)
    if n > 1:
        r1[1:] = c[1:] / c[:-1] - 1
    r1[0] = 0.0
    for k, nm in ((3, "r3"), (6, "r6"), (12, "r12"), (24, "r24"), (72, "r72")):
        x = np.full(n, np.nan)
        if n > k:
            x[k:] = c[k:] / c[:-k] - 1
        f[nm] = x
    f["vol24"] = rstd(r1, 24)
    tr = np.full(n, np.nan)
    tr[1:] = np.maximum(h[1:] - l[1:], np.maximum(np.abs(h[1:] - c[:-1]), np.abs(l[1:] - c[:-1])))
    tr[0] = h[0] - l[0]
    f["atr24"] = rmean(tr, 24) / c
    rmax24, rmin24 = rmax(h, 24), rmin(l, 24)
    f["rng24"] = (rmax24 - rmin24) / c
    with np.errstate(divide="ignore", invalid="ignore"):
        f["vr6_24"] = rmean(v, 6) / rmean(v, 24)
        f["hh24"] = c / rmax24 - 1
        f["hh120"] = c / rmax(h, 120) - 1
        f["c_ma24"] = c / rmean(c, 24) - 1
        f["c_ma120"] = c / rmean(c, 120) - 1
        f["ma24_120"] = rmean(c, 24) / rmean(c, 120) - 1
        f["pos24"] = (c - rmin24) / (rmax24 - rmin24)
    up = (r1 > 0).astype(float)
    up[0] = 0.0
    f["upfrac24"] = rmean(up, 24)
    f["liq24"] = np.log10(rmean(s["val"], 24) + 1.0)
    # 지수 국면 — 봉 시각 as-of
    tt = s["ts"]
    if len(ikeys):
        pos = np.searchsorted(ikeys, tt, side="right") - 1
        ic = np.where(pos >= 0, ivals[np.maximum(pos, 0)], np.nan)
        icf = ic.copy()
        lastv = np.nan
        for k in range(n):
            if np.isnan(icf[k]):
                icf[k] = lastv
            else:
                lastv = icf[k]
        back = np.full(n, np.nan)
        if n > 24:
            back[24:] = ic[:-24]
        with np.errstate(divide="ignore", invalid="ignore"):
            f["idx_r24"] = ic / back - 1
            f["idx_ma60"] = icf / rmean(icf, 360) - 1
    else:
        f["idx_r24"] = np.full(n, np.nan)
        f["idx_ma60"] = np.full(n, np.nan)
    return {k: np.asarray(x, np.float32) for k, x in f.items()}


def sig_mask(f, conds, n):
    m = np.ones(n, bool)
    for nm, op, th in conds:
        col = f.get(nm)
        if col is None:
            return np.zeros(n, bool)
        m &= np.isfinite(col) & OPS[op](col, th)
    return m


def epoch_tag(rv):
    """정의 에포크 표시 — 정의가 바뀐 규칙(RANGE·DEEP5)의 신호에만 붙는다.

    변경 전에 쌓인 신호는 이 필드가 없으므로, 통계·성숙 판정에서 `legacy` 로 갈린다.
    """
    ep = rv.get("epoch")
    return {"def_epoch": ep} if ep else {}


# ------------------------------------------------------------------ P120 (MLP알파) 재현
# research/.p119/lib119.py 의 compute() 종목 1개 블록과 **같은 식·같은 float32** 다(셀프테스트
# `p120_feat_parity` 가 feat_KR.npz 원행렬과 오차 0 을 확인한다). 봉 오프셋 = 거래시간 봉 수.
def p120_feats_hourly(ts, o, h, l, c, v, val, ikeys, ivals):
    n = len(c)
    F = np.full((n, 34), np.nan, np.float32)
    if n < 30:
        return F
    r1 = np.full(n, np.nan)
    r1[1:] = c[1:] / c[:-1] - 1
    r1[0] = 0.0
    F[:, 0] = r1
    for k, col in ((3, 1), (6, 2), (12, 3), (24, 4), (72, 5)):
        x = np.full(n, np.nan)
        if n > k:
            x[k:] = c[k:] / c[:-k] - 1
        F[:, col] = x
    F[:, 6] = rstd(r1, 24)
    tr = np.full(n, np.nan)
    tr[1:] = np.maximum(h[1:] - l[1:], np.maximum(np.abs(h[1:] - c[:-1]), np.abs(l[1:] - c[:-1])))
    tr[0] = h[0] - l[0]
    F[:, 7] = rmean(tr, 24) / c
    rmax24, rmin24 = rmax(h, 24), rmin(l, 24)
    F[:, 8] = (rmax24 - rmin24) / c
    vm6, vm24, vm120 = rmean(v, 6), rmean(v, 24), rmean(v, 120)
    with np.errstate(divide="ignore", invalid="ignore"):
        F[:, 9] = vm6 / vm24
        F[:, 10] = vm24 / vm120
        F[:, 11] = c / rmax(h, 24) - 1
        F[:, 12] = c / rmax(h, 120) - 1
        ma24, ma120 = rmean(c, 24), rmean(c, 120)
        F[:, 13] = c / ma24 - 1
        F[:, 14] = c / ma120 - 1
        F[:, 15] = ma24 / ma120 - 1
        F[:, 16] = (c - rmin24) / (rmax24 - rmin24)
    up = (r1 > 0).astype(float)
    up[0] = 0.0
    F[:, 17] = rmean(up, 24)
    # 일봉 문맥 — UTC 날짜로 리샘플, '전일까지'만 사용(lib119 동일)
    uday, inv = np.unique(ts // 86400, return_inverse=True)
    if len(uday) >= 3:
        nd = len(uday)
        dclose = np.full(nd, np.nan)
        dopen = np.full(nd, np.nan)
        dhigh = np.full(nd, np.nan)
        dval = np.full(nd, np.nan)
        for k in range(nd):
            sel = inv == k
            dopen[k] = o[sel][0]
            dclose[k] = c[sel][-1]
            dhigh[k] = h[sel].max()
            dval[k] = val[sel].sum()
        dr = np.full(nd, np.nan)
        dr[1:] = dclose[1:] / dclose[:-1] - 1
        dmax20, dmax60 = rmax(dhigh, 20), rmax(dhigh, 60)
        dstd5, dstd20 = rstd(dr, 5), rstd(dr, 20)
        dup = (dr > 0).astype(float)
        dup[0] = 0.0
        dret5 = np.full(nd, np.nan)
        dret5[5:] = dclose[5:] / dclose[:-5] - 1
        dret20 = np.full(nd, np.nan)
        dret20[20:] = dclose[20:] / dclose[:-20] - 1
        pv = inv - 1
        okp = pv >= 0

        def prev(x):
            out = np.full(n, np.nan)
            out[okp] = x[np.maximum(pv[okp], 0)]
            return out

        F[:, 18] = prev(dr)
        F[:, 19] = prev(dret5)
        F[:, 20] = prev(dret20)
        with np.errstate(divide="ignore", invalid="ignore"):
            F[:, 21] = np.where(okp, dopen[inv] / np.where(okp, dclose[np.maximum(pv, 0)], np.nan) - 1, np.nan)
            F[:, 22] = prev(dclose / dmax20 - 1)
            F[:, 23] = prev(dclose / dmax60 - 1)
            F[:, 25] = prev(np.log10(rmean(dval, 20) + 1))
            F[:, 26] = prev(dstd5 / dstd20)
        F[:, 27] = prev(rmean(dup, 10))
        if len(ikeys):
            dts = uday * 86400 + 12 * 3600
            pos = np.searchsorted(ikeys, dts, side="right") - 1
            ic = np.where(pos >= 0, ivals[np.maximum(pos, 0)], np.nan)
            ic2 = ic.copy()
            last = np.nan
            for k in range(nd):
                if np.isnan(ic2[k]):
                    ic2[k] = last
                else:
                    last = ic2[k]
            ir5 = np.full(nd, np.nan)
            if nd > 5:
                ir5[5:] = ic2[5:] / ic2[:-5] - 1
            F[:, 24] = prev(dret5 - ir5)
    # 시장 국면 — 봉 시각 기준 지수(lib119 동일)
    if len(ikeys):
        pos = np.searchsorted(ikeys, ts, side="right") - 1
        ic = ivals[np.maximum(pos, 0)].astype(float)
        ic = np.where(pos >= 0, ic, np.nan)

        def back(k):
            out = np.full(n, np.nan)
            if n > k:
                out[k:] = ic[:-k]
            return out

        with np.errstate(divide="ignore", invalid="ignore"):
            F[:, 28] = ic / back(24) - 1
            F[:, 29] = ic / back(120) - 1
        icf = ic.copy()
        lastv = np.nan
        for k in range(n):
            if np.isnan(icf[k]):
                icf[k] = lastv
            else:
                lastv = icf[k]
        ma20, ma60 = rmean(icf, 120), rmean(icf, 360)
        with np.errstate(divide="ignore", invalid="ignore"):
            F[:, 30] = ma20 / ma60 - 1
            F[:, 31] = icf / ma60 - 1
            F[:, 32] = icf / rmax(icf, 480) - 1
    F[:, 33] = (ts % 86400) / 86400.0
    return F


_MODELS = {}


def p120_model(key):
    """직렬화 모델(deploy.py 산출) — 프로세스 안에서 1회만 읽는다."""
    m = _MODELS.get(key)
    if m is None:
        import warnings
        os.environ.setdefault("LOKY_MAX_CPU_COUNT", "1")
        with warnings.catch_warnings():      # loky 의 'physical cores' 경고가 runner.err 를 더럽히지 않게
            warnings.simplefilter("ignore")
            import joblib
            m = joblib.load(str(P120_MODELS / (key + ".joblib")))
        _MODELS[key] = m
    return m


def p120_score(key, F):
    """deploy.py 와 같은 전처리: x=(f−median)/iqr, clip[−8,8], NaN→0 → predict × target_scale."""
    m = p120_model(key)
    X = F.astype(np.float32) - m["med"]
    X = X / m["iqr"].astype(np.float32)
    X = np.clip(np.nan_to_num(X, nan=0.0, posinf=8, neginf=-8), -8, 8)
    return m["model"].predict(X) * float(m["target_scale"])


def p120_rank_pct(sc, keys):
    """같은 봉(keys 동일) 안에서 유효 점수만 백분위 0~1 — eval120.rank_pct 와 같은 규칙
    (최소 5종목, pct = r/(N−1), 동점은 안정 정렬 순서). 절대 점수 문턱을 쓰지 않는다."""
    sc = np.asarray(sc, float)
    keys = np.asarray(keys, np.int64)
    out = np.full(len(sc), np.nan, np.float32)
    o = np.argsort(keys, kind="stable")
    ks = keys[o]
    bnd = np.r_[0, np.flatnonzero(np.diff(ks)) + 1, len(ks)]
    sub = sc[o]
    for a, b in zip(bnd[:-1], bnd[1:]):
        v = sub[a:b]
        v = v[np.isfinite(v)]
        if len(v) < 5:
            continue
        r = np.argsort(np.argsort(v, kind="stable"), kind="stable").astype(np.float32)
        fin = np.isfinite(sub[a:b])
        tmp = np.full(b - a, np.nan, np.float32)
        tmp[np.flatnonzero(fin)] = r / max(len(v) - 1, 1)
        out[o[a:b]] = tmp
    return out


def _slice_anchor(s, t, bars=None):
    """채점 봉 t 에 앵커한 창 — t 까지의 마지막 N봉만 쓴다(피처 창 최대 480봉 + 여유).

    t 이후 봉이 몇 개 붙든 이 창은 달라지지 않으므로 같은 봉의 피처·점수가 비트 동일하다.
    """
    i1 = int(np.searchsorted(s["ts"], int(t), side="right"))
    i0 = max(0, i1 - int(bars or P120_LOOKBACK_BARS))
    return i0, i1


# ------------------------------------------------------------------ 수집
def fetch_yf(symbols, period="5d"):
    import yfinance as yf
    if not symbols:
        return {}
    t0 = time.time()
    try:
        df = yf.download(tickers=list(symbols), period=period, interval="1h", auto_adjust=True,
                         threads=8, progress=False, group_by="column", actions=False, timeout=10)
    except Exception:
        return {}
    if df is None or len(df) == 0:
        return {}
    out = {}
    multi = getattr(df.columns, "nlevels", 1) > 1
    for sym in symbols:
        try:
            sub = df.xs(sym, axis=1, level=1) if multi else df
            sub = sub.dropna(how="all")
            rows = []
            for idx, r in sub.iterrows():
                o, h, l, c = float(r["Open"]), float(r["High"]), float(r["Low"]), float(r["Close"])
                v = float(r.get("Volume", 0) or 0)
                if not all(np.isfinite(x) for x in (o, h, l, c)) or c <= 0 or o <= 0:
                    continue
                ts = int(idx.timestamp())
                rows.append((ts, o, h, l, c, v, c * v))
            if rows:
                out[sym] = rows
        except Exception:
            continue
    return out


def write_rows(overlay, market, data, fetched_at):
    rows = [(market, sym, ts, o, h, l, c, v, val, fetched_at)
            for sym, bars in data.items() for (ts, o, h, l, c, v, val) in bars]
    if rows:
        overlay.executemany(
            "insert or replace into bars(market,symbol,ts,open,high,low,close,volume,value,fetched_at) "
            "values(?,?,?,?,?,?,?,?,?,?)", rows)
        overlay.commit()
    return len(rows)


def refresh(led, overlay, now, notes, verbose=False):
    """KR 1h 증분 수집 — 봉 키(시간)당 최대 3패스 · 패스 간 7분 간격.

    1패스: 그 시간의 봉을 처음 받는다. 2~3패스: yfinance 반영 지연으로 빠진 봉과
    진행 중 봉의 현재가(진입가·평가손익)를 갱신한다. 배치 커서로 회차 예산을 지킨다.
    """
    rg = led["refresh"]
    key = bar_key(now)
    if rg.get("key") != key:
        rg.update(key=key, key_iso=datetime.fromtimestamp(key, KST).isoformat(timespec="minutes"),
                  next_idx=0, fetched=0, errors=0, batches=0, complete=False, passes=0)
    if not in_fetch_window(now):
        return 0
    last = rg.get("last_fetch_at")
    gap_ok = True
    if last:
        try:
            gap_ok = (now - datetime.fromisoformat(last)).total_seconds() >= 420
        except Exception:
            gap_ok = True
    if rg.get("complete"):
        if int(rg.get("passes") or 0) >= 3 or not gap_ok:
            return 0
        rg.update(complete=False, next_idx=0)
    syms = list(led["universe"])
    # 하루 1회는 3개월치를 받아 overlay 가 특징 창(120봉)을 통째로 덮게 한다 —
    # 기준 DB 와의 가격 기준(수정주가) 경계가 신호 계산에 끼지 않게 하는 장치다.
    deep = rg.get("deep_day") != now.date().isoformat()
    period = "2mo" if deep else "5d"
    got_total = 0
    t0 = time.time()
    for _ in range(FETCH_MAX_BATCHES):
        if time.time() - t0 > FETCH_BUDGET_S:
            break
        i0 = int(rg.get("next_idx") or 0)
        if i0 >= len(syms):
            rg["complete"] = True
            break
        chunk = syms[i0:i0 + FETCH_BATCH]
        fetched_at = now.isoformat(timespec="seconds")
        data = fetch_yf(chunk, period=period)
        got_total += write_rows(overlay, MARKET, data, fetched_at)
        miss = [x for x in chunk if x not in data]
        rg["next_idx"] = i0 + len(chunk)
        rg["fetched"] = int(rg.get("fetched") or 0) + len(data)
        rg["errors"] = int(rg.get("errors") or 0) + len(miss)
        rg["batches"] = int(rg.get("batches") or 0) + 1
        if miss:
            rg["last_miss"] = len(miss)
        if rg["next_idx"] >= len(syms):
            rg["complete"] = True
        if verbose:
            print("chunk %d..%d got=%d miss=%d %.1fs" % (i0, i0 + len(chunk), len(data), len(miss),
                                                        time.time() - t0))
    # 지수(^KS11) — 같은 패스에서 1번
    if rg.get("ref_key") != key or (rg.get("complete") and int(rg.get("passes") or 0) < 3):
        try:
            got = write_rows(overlay, "REF", fetch_yf([IDX_TICKER], period="5d"),
                             now.isoformat(timespec="seconds"))
            rg["ref_key"] = key
            rg["ref_fetched"] = int(rg.get("ref_fetched") or 0) + got
        except Exception as exc:
            rg["last_error"] = "ref:%s:%s" % (type(exc).__name__, str(exc)[:120])
    if got_total:
        notes.append("fetch+%d" % got_total)
    rg["last_fetch_at"] = now.isoformat(timespec="seconds")
    if rg.get("complete"):
        rg["passes"] = int(rg.get("passes") or 0) + 1
        rg["deep_day"] = now.date().isoformat() if deep else rg.get("deep_day")
    return got_total


# ------------------------------------------------------------------ 원장
def _rule_spec(v):
    out = dict(label=v["label"], role=v["role"], H=v["H"], tp=v["tp"], cost=v["cost"],
               conds=[list(c) for c in v["conds"]],
               p119=v.get("p119"), p119_oos=v.get("p119_oos"),
               p120=v.get("p120"), p120_oos=v.get("p120_oos"),
               model=(dict(v["model"]) if v.get("model") else None))
    if "rank" in v:
        out["rank"] = v["rank"]
    if v.get("f2"):
        out["f2"] = v["f2"]
        out["f2_oos"] = v.get("f2_oos")
    if v.get("parity_conds"):
        out["parity_conds"] = [list(c) for c in v["parity_conds"]]
    if v.get("epoch"):
        out["epoch"] = v["epoch"]
        out["epoch_note"] = v.get("epoch_note")
    return out


def _conds_of(x):
    return [list(c) for c in (x or [])]


def sync_spec(led):
    """룰 사양을 원장에 반영한다 — 기존 항목·신호·커서는 건드리지 않고 빠진 항목만 더한다.

    정의(`conds`)가 바뀌었으면 **이전 조건을 지우지 않고** `rule_changes` 에
    (적용 시각 · 이전 조건 · 새 조건)을 1회 기록하고, 원장의 spec 만 새 정의로 맞춘다.
    이미 기록된 신호는 손대지 않는다 — 그 신호의 `def_epoch` 가 변경 전후를 가른다.
    """
    sp = led.get("spec")
    if not isinstance(sp, dict):
        sp = led["spec"] = {}
    added, changed = [], []
    for rk, v in RULES.items():
        new_sp = _rule_spec(v)
        if rk not in sp:
            sp[rk] = new_sp
            added.append(rk)
            continue
        cur = sp[rk] if isinstance(sp[rk], dict) else {}
        if _conds_of(cur.get("conds")) != _conds_of(new_sp["conds"]):
            hist = led.get("rule_changes")
            if not isinstance(hist, list):
                hist = led["rule_changes"] = []
            if not any(h.get("rule") == rk and h.get("conds_after") == new_sp["conds"] for h in hist):
                hist.append(dict(at=now_kst().isoformat(timespec="seconds"), rule=rk,
                                 defined_from=v.get("epoch") or today_str(),
                                 conds_before=_conds_of(cur.get("conds")),
                                 conds_after=_conds_of(new_sp["conds"]),
                                 note=v.get("epoch_note") or "정의 변경"))
            sp[rk] = dict(cur, **new_sp)
            changed.append(rk)
        elif v.get("model") and cur.get("model") != dict(v["model"]):
            sp[rk]["model"] = dict(v["model"])
            sp[rk]["p120"] = v.get("p120")
            sp[rk]["p120_oos"] = v.get("p120_oos")
        else:
            # 신호 채점에 쓰지 않는 표기(근거 문구·에포크 표시)만 맞춘다
            for k_ in ("label", "role", "rank", "parity_conds", "epoch", "epoch_note",
                       "p119", "p119_oos", "p120", "p120_oos", "f2", "f2_oos"):
                if k_ in new_sp and cur.get(k_) != new_sp[k_]:
                    sp[rk][k_] = new_sp[k_]
    led["spec_synced_at"] = now_kst().isoformat(timespec="seconds")
    return added, changed


def new_ledger(now, series=None):
    syms, base_last = base_universe()
    cursor = base_last
    if series:
        latest = None
        for s in series.values():
            lc = _last_complete(s["ts"], now)
            if lc is not None and (latest is None or lc > latest):
                latest = lc
        cursor = max(cursor, latest or 0)
    return dict(
        version=VERSION, created_at=now.isoformat(timespec="seconds"), tier=TIER, market=MARKET,
        spec={k: _rule_spec(v) for k, v in RULES.items()},
        slots=SLOTS, weight=round(WEIGHT, 6), min_px=MIN_PX, max_gap=MAXGAP, max_bar=MAXBAR,
        universe=[s for s, _ in syms], names={s: nm for s, nm in syms},
        base_last_ts=base_last, detected_through_ts=cursor, latest_confirmed_ts=cursor,
        refresh=dict(key=None, key_iso=None, next_idx=0, fetched=0, errors=0, batches=0,
                     complete=False, ref_key=None, last_error=None, last_fetch_at=None),
        signals=[], verdict_marker={}, verdict_created_at=None,
        last_tick_at=None, last_status=dict(code=1, note="init"),
        started_note="첫 회차 시점까지의 과거 봉은 신호로 채우지 않는다(소급 진입 금지).")


def _idx_of(ts_arr, ts):
    """정확한 봉 인덱스(없으면 -1)."""
    j = int(np.searchsorted(ts_arr, ts))
    if j < len(ts_arr) and int(ts_arr[j]) == int(ts):
        return j
    return -1


def _prior_block(led, sym, sig_ts):
    """같은 종목 72h 내 기존 신호(미체결·제외 아님) → 중복 억제."""
    for s in led["signals"]:
        if s["symbol"] != sym:
            continue
        if str(s.get("status", "")).startswith("no_fill"):
            continue
        if abs(int(s["sig_ts"]) - int(sig_ts)) < 72 * 3600:
            return True
    return False


def _last_complete(ts, now):
    for j in range(len(ts) - 1, -1, -1):
        if is_complete(int(ts[j]), now):
            return int(ts[j])
    return None


def _rules_by_priority():
    """규칙을 **우선순위(rank 오름차순)** 로 돌려준다 — 태그 경쟁의 순서다.

    같은 종목·같은 봉이 여러 규칙에 걸리면 먼저 평가된 규칙이 신호를 가져가고,
    나머지는 `_prior_block`(같은 종목 72h)에 걸려 원장에 남지 않는다. 즉 이 순서가
    곧 "어떤 규칙의 태그로 남는가"이고, 포지션·슬롯·청산은 어느 쪽이든 같은 경로다.
    DEEP5(rank −1)가 RANGE(0)보다 앞이라, 깊은 급락 봉은 DEEP5 태그가 된다.
    """
    return sorted(RULES.items(), key=lambda kv: (int(kv[1].get("rank", 99)), kv[0]))


def detect(led, series, ikeys, ivals, now, notes, hold_ts=None):
    """신호 탐지 — 확정 봉만, 커서 이후만. 멱등(id 중복 금지) · 에피소드 억제.

    `hold_ts` 가 주어지면(지수 봉 결측·지연) 커서를 그 봉에서 멈춘다 — 지수 봉이 늦게
    와도 그 봉의 지수 규칙 신호를 재평가해 잃지 않게 한다(살 수 있는 시간 안일 때만).
    """
    cursor = int(led.get("detected_through_ts") or 0)
    known = {s["id"] for s in led["signals"]}
    latest = None
    n_ver = 0
    hits = 0
    for sym, s in series.items():
        ts = s["ts"]
        last_done = _last_complete(ts, now)
        if last_done is None:
            continue
        if latest is None or last_done > latest:
            latest = last_done
        # 지수 봉 결측 구간은 아예 평가하지 않는다 — 지수 규칙이 0건이 된 상태에서
        # 를 지수 조건이 없는 규칙(PARAB·BREAK)이 먼저 태그를 가져가면, 지수 봉이 늦게 와도
        # 72h 락에 막혀 정작 지수 규칙 신호를 잃는다. 지수 봉이 온 뒤 그 봉을 처음부터
        # 평가해야 우선순위(DEEP5 → RANGE → PARAB)가 제대로 동작한다.
        stop = last_done if (hold_ts is None or int(hold_ts) >= last_done) else int(hold_ts)
        if last_done > cursor and stop > cursor:
            i_from = int(np.searchsorted(ts, cursor, side="right"))
            if i_from < len(ts):
                f = feats(s, ikeys, ivals)
                for rk, rv in _rules_by_priority():
                    if rv.get("model"):          # 모델 규칙(A)은 detect_model_a 가 따로 처리한다
                        continue
                    m = sig_mask(f, rv["conds"], len(ts))
                    for i in np.flatnonzero(m):
                        i = int(i)
                        if ts[i] <= cursor or ts[i] > stop:
                            continue
                        sid = "%s|%s|%d" % (rk, sym, int(ts[i]))
                        if sid in known:
                            continue
                        body = s["c"][i] / s["o"][i] - 1 if s["o"][i] > 0 else 0.0
                        if body >= MAXBAR:      # 신호봉 +25%↑ — P119 exec_filter 와 동일하게 제외
                            continue
                        if tradable_elapsed(int(ts[i]), now) > LATE_HOURS * 3600:
                            led["late_skipped"] = int(led.get("late_skipped") or 0) + 1
                            continue            # 살 수 있는 시간이 지난 신호는 기록하지 않는다
                        if _prior_block(led, sym, ts[i]):
                            continue
                        led["signals"].append(dict(
                            id=sid, rule=rk, symbol=sym,
                            name=(led["names"] or {}).get(sym, ""), sig_ts=int(ts[i]),
                            sig_kst=kst(int(ts[i])).isoformat(timespec="minutes"),
                            sig_close=round(float(s["c"][i]), 4), status="pending_entry",
                            judge_at=None, **epoch_tag(rv),
                            feat={k: round(float(f[k][i]), 5) for k in
                                  ("rng24", "hh24", "hh120", "vr6_24", "idx_r24", "idx_ma60", "liq24")
                                  if np.isfinite(f[k][i])},
                            liq24=round(float(f["liq24"][i]), 3) if np.isfinite(f["liq24"][i]) else None))
                        known.add(sid)
                        hits += 1
    # 최신 확정 봉에 데이터가 있는 종목 비율 — 충분할 때만 커서를 넘긴다(늦게 온 봉을 놓치지 않는다)
    if latest is not None:
        for sym, s in series.items():
            if _last_complete(s["ts"], now) == latest:
                n_ver += 1
        nuni = max(1, len(led["universe"]))
        led["coverage"] = dict(bar_kst=hhmm(latest), verified=n_ver, universe=nuni,
                               ratio=round(n_ver / nuni, 4))
        led["latest_confirmed_ts"] = latest
        if n_ver / nuni >= 0.90 or (now.timestamp() - bar_close_ts(latest)) > 2 * 86400:
            adv = latest
            if hold_ts is not None and int(hold_ts) < latest:
                adv = max(cursor, int(hold_ts))      # 지수 봉 없는 구간 — 재평가할 수 있게 멈춘다
            led["detected_through_ts"] = max(cursor, adv)
    if hits:
        notes.append("sig+%d" % hits)
    return hits


def _session_open(dt):
    return datetime.combine(dt.date(), dtime(9, 0), KST)


def _session_close(dt):
    return datetime.combine(dt.date(), dtime(15, 30), KST)


def detect_model_a(led, series, ikeys, ivals, now, notes, hold_ts=None):
    """P120 방안 A — KR_INDEXDIP_RANGE 조건 ∩ MLP알파 **봉 단위 횡단면 상위 1%**.

    순위는 그 봉 시각에 유효 점수가 있는 전 유니버스(기본 마스크 통과 종목) 안에서만 매긴다
    (절대 점수 문턱 금지 — P120 §2.2 선택방식 ①). 진입·청산·필터·슬롯·에피소드는 기존 3규칙과
    같은 경로(process_positions·assign_slots)를 그대로 쓴다.
    """
    rk = "KR_INDEXDIP_MLP_A"
    rv = RULES[rk]
    mdl = rv["model"]
    cursor = int(led.get("detected_through_ts") or 0)
    win = int(mdl.get("lookback_bars") or P120_LOOKBACK_BARS)
    # ① 아직 살 수 있는 시간이 남은 봉만 채점 대상(늦은 봉은 다른 규칙처럼 소급 진입하지 않는다)
    cand = set()
    stop_all = None if hold_ts is None else int(hold_ts)
    for sym, s in series.items():
        ts = s["ts"]
        ld = _last_complete(ts, now)
        if ld is None or ld <= cursor:
            continue
        if stop_all is not None:
            ld = min(int(ld), stop_all)      # 지수 결측 구간은 채점하지 않는다(detect 와 같은 이유)
            if ld <= cursor:
                continue
        i0 = int(np.searchsorted(ts, cursor, side="right"))
        i1 = int(np.searchsorted(ts, ld, side="right"))
        cand.update(int(t) for t in ts[i0:i1])
    if not cand:
        return 0
    cand = sorted(t for t in cand if tradable_elapsed(t, now) <= LATE_HOURS * 3600)
    if not cand:
        return 0
    if len(cand) > P120_MAX_BARS:
        led["p120_skip"] = int(led.get("p120_skip") or 0) + len(cand) - P120_MAX_BARS
        cand = cand[-P120_MAX_BARS:]
    # ② 종목별 채점 — 채점 봉 t 에 앵커한 창(미래 봉이 붙어도 같은 봉의 값·점수가 비트 동일하다)
    rows = []                      # (t, sym, i_global, Frow)
    for sym, s in series.items():
        ts = s["ts"]
        i_start = int(np.searchsorted(ts, cursor, side="right"))
        have = {int(x) for x in ts[i_start:]}
        mine = [t for t in cand if t in have]
        for t in mine:
            i0, i1 = _slice_anchor(s, t, win)
            if i1 <= i0:
                continue
            j = int(np.searchsorted(ts[i0:i1], t, side="left"))
            if j < 0 or i0 + j >= len(ts) or int(ts[i0 + j]) != int(t):
                continue
            sub = {k: s[k][i0:i1] for k in ("ts", "o", "h", "l", "c", "v", "val")}
            F = p120_feats_hourly(sub["ts"], sub["o"], sub["h"], sub["l"], sub["c"],
                                  sub["v"], sub["val"], ikeys, ivals)
            rows.append((int(t), sym, i0 + int(j), F[int(j)]))
    if not rows:
        return 0
    # ③ 점수 → 봉 단위 횡단면 백분위(기본 마스크 = 유한 피처 20개 이상, P120 base 와 같다)
    base = np.array([np.isfinite(r[3]).sum() >= int(0.6 * 34) for r in rows], bool)
    sc = np.full(len(rows), np.nan, float)
    if base.any():
        sc[base] = p120_score(mdl["key"], np.vstack([r[3] for r in rows])[base])
    keys = np.array([r[0] for r in rows], np.int64)
    rp = p120_rank_pct(sc, keys)
    n_by_t = {}
    for k in range(len(rows)):
        if np.isfinite(sc[k]):
            n_by_t[int(rows[k][0])] = n_by_t.get(int(rows[k][0]), 0) + 1
    known = {x["id"] for x in led["signals"]}
    hits = 0
    for k, (t, sym, i, Frow) in enumerate(rows):
        if not base[k] or not np.isfinite(rp[k]) or not (rp[k] >= 1 - mdl["pct"] / 100.0):
            continue
        if not (np.isfinite(Frow[28]) and Frow[28] <= rv["conds"][0][2]):
            continue
        if not (np.isfinite(Frow[8]) and Frow[8] >= rv["conds"][1][2]):
            continue
        s = series[sym]
        if s["o"][i] <= 0 or s["c"][i] / s["o"][i] - 1 >= MAXBAR:
            continue
        sid = "%s|%s|%d" % (rk, sym, int(t))
        if sid in known:
            continue
        if _prior_block(led, sym, t):
            continue
        led["signals"].append(dict(
            id=sid, rule=rk, symbol=sym, name=(led["names"] or {}).get(sym, ""), sig_ts=int(t),
            sig_kst=kst(int(t)).isoformat(timespec="minutes"), sig_close=round(float(s["c"][i]), 4),
            status="pending_entry", judge_at=None, **epoch_tag(rv),
            model=dict(key=mdl["key"], score=round(float(sc[k]), 6), rank_pct=round(float(rp[k]), 5),
                       n_rank=n_by_t.get(int(t), 0), pct=mdl["pct"]),
            feat={nm: round(float(Frow[idx]), 5) for nm, idx in
                  (("idx_r24", 28), ("rng24", 8), ("r24", 4), ("hh120", 12), ("vr6_24", 9))
                  if np.isfinite(Frow[idx])},
            liq24=(round(float(Frow[25]), 3) if np.isfinite(Frow[25]) else None)))
        known.add(sid)
        hits += 1
    return hits


def sig_entry_window_start(sig_ts):
    """신호봉이 마감된 뒤 '처음으로 살 수 있는 순간'.
    장중 봉이면 그 봉 마감, 당일 마지막 봉(14:00, 15:30 마감)이면 다음 거래일 09:00."""
    close_dt = datetime.fromtimestamp(bar_close_ts(sig_ts), KST)
    if close_dt.hour * 60 + close_dt.minute >= 15 * 60 + 30:
        d = close_dt.date() + timedelta(days=1)
        while d.weekday() >= 5:
            d += timedelta(days=1)
        return datetime.combine(d, dtime(9, 0), KST)
    return close_dt


def tradable_elapsed(sig_ts, now):
    """신호가 살 수 있게 된 뒤 '장중'으로 흘러간 초 — 주말·장외는 세지 않는다."""
    start = sig_entry_window_start(sig_ts)
    if now <= start:
        return 0.0
    total, d = 0.0, start.date()
    while d <= now.date():
        if d.weekday() < 5:
            a = max(start, _session_open(datetime.combine(d, dtime(0, 0), KST)))
            b = min(now, _session_close(datetime.combine(d, dtime(0, 0), KST)))
            if b > a:
                total += (b - a).total_seconds()
        d += timedelta(days=1)
    return total


def entry_index_live(s, sig_ts, now):
    """실제 진입: 장중이고 신호봉 이후 봉이 있으면 그 봉(진행 중)의 최신가. 아니면 None(대기)."""
    if not in_session(now):
        return None, None
    ts = s["ts"]
    j = int(np.searchsorted(ts, int(now.timestamp()), side="right")) - 1
    if j < 0:
        return None, None
    if int(ts[j]) <= int(sig_ts):          # 신호봉 이전(=다음 봉이 아직 없음)
        return None, None
    return j, float(s["c"][j])             # 진행 중 봉의 최신가(yfinance partial close)


def filter_fill(s, i_sig, j, entry_px, now):
    """P119 exec_filter 를 진입봉 j 로 옮긴 것. (ok, reason)"""
    if entry_px is None or not np.isfinite(entry_px) or entry_px <= 0:
        return False, "no_price"
    if entry_px < MIN_PX:
        return False, "price_lt_1000"
    c0 = float(s["c"][i_sig])
    if c0 > 0 and entry_px / c0 - 1 > MAXGAP:
        return False, "gap_gt_5pct"
    if not is_complete(int(s["ts"][j]), now):
        return True, "pending_lock_check"     # 락·거래량 필터는 진입봉 마감 뒤 확정
    if s["o"][j] == s["h"][j] and s["h"][j] == s["l"][j]:
        return False, "locked_price"
    if s["v"][j] < VOLFRAC * s["v"][i_sig]:
        return False, "thin_volume"
    if not s["v"][j] > 0:
        return False, "no_volume"
    return True, "ok"


def resolve_exit(s, j_entry, entry_px, sig_ts, tp, now, skip_entry_bar=False):
    """+10% 지정가 → 봉 고가 터치 시 max(시가, 목표). 손절 없음. 신호 +72h 봉 종가.
    반환 dict(exit_ts, exit, reason, hit, open=True/False).

    skip_entry_bar: 장중에 진입했을 때(진입가 = 그 봉의 현재가) 진입봉의 고가에는
    '내가 사기 전' 가격도 섞여 있다. 보수적으로 그 봉은 목표 판정에서 뺀다.
    """
    ts, o, h, c = s["ts"], s["o"], s["h"], s["c"]
    deadline = int(sig_ts) + 72 * 3600
    tgt = entry_px * (1.0 + tp)
    last = int(np.searchsorted(ts, deadline, side="right")) - 1
    k0 = j_entry + 1 if skip_entry_bar else j_entry
    if last < k0:
        return dict(open=True, tgt=tgt, deadline=deadline)
    for k in range(k0, last + 1):
        if float(h[k]) >= tgt:
            px = float(o[k]) if float(o[k]) > tgt else tgt
            return dict(exit_ts=int(ts[k]), exit=px, reason="tp", hit=True, tgt=tgt,
                        deadline=deadline, open=False, partial=not is_complete(int(ts[k]), now))
        if not is_complete(int(ts[k]), now):
            return dict(open=True, tgt=tgt, deadline=deadline)
    if now.timestamp() >= deadline and is_complete(int(ts[last]), now):
        return dict(exit_ts=int(ts[last]), exit=float(c[last]), reason="timeout", hit=False,
                    tgt=tgt, deadline=deadline, open=False)
    return dict(open=True, tgt=tgt, deadline=deadline)


def process_positions(led, series, now, notes):
    """진입·청산 해석 (live = 판단 시각 최신가 / spec = 다음 봉 시가). 멱등 재계산."""
    n_new = n_closed = n_void = 0
    for sg in led["signals"]:
        if sg.get("status") == "closed" or str(sg.get("status", "")).startswith("no_fill"):
            continue
        s = series.get(sg["symbol"])
        if s is None:
            continue
        i_sig = _idx_of(s["ts"], sg["sig_ts"])
        if i_sig < 0:
            continue
        rv = RULES[sg["rule"]]
        # ---- spec(명세): 신호봉 다음 봉 시가 — 정보용 대조(주문·판정에 쓰지 않는다)
        sp = sg.get("spec")
        if sp is None:
            j = i_sig + 1
            if j < len(s["ts"]) and is_complete(int(s["ts"][j]), now):
                ok, why = filter_fill(s, i_sig, j, float(s["o"][j]), now)
                if ok:
                    ex = resolve_exit(s, j, float(s["o"][j]), sg["sig_ts"], rv["tp"], now)
                    sp = dict(entry_ts=int(s["ts"][j]), entry=round(float(s["o"][j]), 4),
                              entry_kst=kst(int(s["ts"][j])).isoformat(timespec="minutes"))
                    sp.update(_r6(ex))
                    if not ex.get("open"):
                        sp["gross"] = round(ex["exit"] / float(s["o"][j]) - 1, 6)
                        sp["net"] = round(sp["gross"] - rv["cost"], 6)
                    sg["spec"] = sp
                elif why != "pending_lock_check":
                    sg["spec"] = dict(void=True, reason=why)
        elif sp and sp.get("open") and not sp.get("void"):
            j = _idx_of(s["ts"], sp["entry_ts"])
            if j >= 0:
                ex = resolve_exit(s, j, sp["entry"], sg["sig_ts"], rv["tp"], now)
                sp.update(_r6(ex))
                if not ex.get("open"):
                    sp["gross"] = round(ex["exit"] / sp["entry"] - 1, 6)
                    sp["net"] = round(sp["gross"] - rv["cost"], 6)

        # ---- live(실제): 판단 시각 최신가로 시장가 진입
        if sg.get("live") is None:
            late = tradable_elapsed(sg["sig_ts"], now)
            if late > LATE_HOURS * 3600:
                sg.update(status="no_fill_late", judge_at=now.isoformat(timespec="seconds"),
                          note="신호 후 장중 %.1f시간 경과 — 소급 진입 안 함" % (late / 3600.0))
                n_void += 1
                continue
            j, px = entry_index_live(s, sg["sig_ts"], now)
            if j is None:
                continue
            ok, why = filter_fill(s, i_sig, j, px, now)
            if not ok:
                sg.update(status="no_fill_" + why, judge_at=now.isoformat(timespec="seconds"),
                          note="체결 필터 %s" % why)
                n_void += 1
                continue
            ex = resolve_exit(s, j, px, sg["sig_ts"], rv["tp"], now, skip_entry_bar=True)
            lv = dict(judge_at=now.isoformat(timespec="seconds"), entry_ts=int(s["ts"][j]),
                      entry_kst=kst(int(s["ts"][j])).isoformat(timespec="minutes"),
                      entry=round(px, 4), entry_bar_partial=not is_complete(int(s["ts"][j]), now),
                      lag_min=round(late / 60.0, 1),
                      gap_vs_sig_close=round(px / float(sg["sig_close"]) - 1, 6), open=True)
            lv.update({k: v for k, v in _r6(ex).items() if k in ("tgt", "deadline")})
            sg["live"] = lv
            n_new += 1

        # ---- 보유 중이면 매 회차 경로를 다시 본다(멱등 · 확정 봉/부분 봉 규칙 동일)
        lv = sg.get("live")
        if lv is None:
            continue
        j = _idx_of(s["ts"], lv["entry_ts"])
        if j < 0:
            continue
        # 진입봉 마감 뒤 락·거래량 재확인(미체결 확정)
        if lv.get("open") and not lv.get("settled_lock") and is_complete(int(s["ts"][j]), now):
            if s["o"][j] == s["h"][j] and s["h"][j] == s["l"][j]:
                sg.update(status="no_fill_locked_price", note="진입봉 가격고정(상한가·정지 락)")
                sg.pop("slot_status", None)
                n_void += 1
                continue
            if s["v"][j] < VOLFRAC * s["v"][i_sig]:
                sg.update(status="no_fill_thin_volume", note="진입봉 거래량 < 신호봉 20%")
                sg.pop("slot_status", None)
                n_void += 1
                continue
            lv["settled_lock"] = True
        if lv.get("open"):
            ex = resolve_exit(s, j, lv["entry"], sg["sig_ts"], rv["tp"], now, skip_entry_bar=True)
            lv.update(_r6(ex))
            if not ex.get("open"):
                gross = ex["exit"] / lv["entry"] - 1.0
                sg.update(status="closed", closed_at=now.isoformat(timespec="seconds"),
                          exit_ts=ex["exit_ts"], exit_px=round(ex["exit"], 4), reason=ex["reason"],
                          hit=bool(ex["hit"]), gross=round(gross, 6),
                          net=round(gross - rv["cost"], 6),
                          days_hours=round((ex["exit_ts"] - lv["entry_ts"]) / 3600.0, 2))
                sg.pop("mtm", None)
                n_closed += 1
                continue
            sg["status"] = "open"
            lastj = len(s["c"]) - 1
            sg["mtm"] = round(float(s["c"][lastj]) / lv["entry"] - 1.0, 6)
    if n_new:
        notes.append("fill+%d" % n_new)
    if n_closed:
        notes.append("close+%d" % n_closed)
    if n_void:
        notes.append("void+%d" % n_void)


def _r6(ex):
    return {k: (round(v, 6) if isinstance(v, float) else v) for k, v in ex.items()}


# ------------------------------------------------------------------ 5슬롯
def assign_slots(led):
    """시장 1개 · 5슬롯 · 종목당 1포지션 · 진입 시 거래대금 우선. 결정은 최초 1회 고정."""
    rows = [s for s in led["signals"] if s.get("status") in ("open", "closed") and s.get("live")
            and s["live"].get("entry_ts")]
    reps = {}
    for s in rows:
        key = (s["symbol"], s["live"]["entry_ts"])
        prev = reps.get(key)
        if prev is None or RULES[s["rule"]]["rank"] < RULES[prev["rule"]]["rank"]:
            reps[key] = s
    for s in rows:
        if not s.get("slot_status") and reps.get((s["symbol"], s["live"]["entry_ts"])) is not s:
            s["slot_status"] = "dup_symbol"
    open_pos = []
    for s in rows:
        if s.get("slot_status") == "filled":
            xd = s.get("exit_ts") or s["live"].get("deadline") or s["live"]["entry_ts"]
            open_pos.append((s["symbol"], int(xd)))
    todo = sorted((s for s in reps.values() if not s.get("slot_status")),
                  key=lambda r: (r["live"]["entry_ts"], -float(r.get("liq24") or 0), r["symbol"]))
    for s in todo:
        d = int(s["live"]["entry_ts"])
        xd = s.get("exit_ts") or s["live"].get("deadline") or d
        open_pos = [(sym, e) for (sym, e) in open_pos if e >= d]
        occupied = {sym for sym, _ in open_pos}
        if s["symbol"] in occupied:
            s["slot_status"] = "dup_symbol"
            continue
        if len(open_pos) >= SLOTS:
            s["slot_status"] = "skipped_slot"
            continue
        s["slot_status"] = "filled"
        s["hold_until"] = int(xd)
        open_pos.append((s["symbol"], int(xd)))


# ------------------------------------------------------------------ 통계
def boot_ci(x, days, n_boot=1200, seed=7):
    x = np.asarray(x, float)
    ok = ~np.isnan(x)
    x, days = x[ok], np.asarray(days)[ok]
    if len(x) < 5:
        return (float(np.mean(x)) if len(x) else None, None, None)
    uniq, inv = np.unique(np.asarray(days, np.int64) // 86400, return_inverse=True)
    sums = np.zeros(len(uniq))
    cnts = np.zeros(len(uniq))
    np.add.at(sums, inv, x)
    np.add.at(cnts, inv, 1)
    rng = np.random.default_rng(seed)
    m = len(uniq)
    means = np.empty(n_boot)
    for b in range(n_boot):
        sel = rng.integers(0, m, m)
        cc = cnts[sel].sum()
        means[b] = sums[sel].sum() / cc if cc else np.nan
    lo, hi = np.nanpercentile(means, [2.5, 97.5])
    return float(np.mean(x)), float(lo), float(hi)


def summarize(rows, key="net"):
    if not rows:
        return dict(n=0)
    net = np.array([float(r[key]) for r in rows if r.get(key) is not None], float)
    if len(net) == 0:
        return dict(n=0)
    days = np.array([int(r["sig_ts"]) for r in rows], np.int64)
    mean, lo, hi = boot_ci(net, days)
    uniq, inv = np.unique(days // 86400, return_inverse=True)
    contrib = np.zeros(len(uniq))
    np.add.at(contrib, inv, net)
    if len(uniq) > 5:
        drop = set(np.argsort(contrib)[-5:].tolist())
        keep = ~np.isin(inv, list(drop))
        ex5 = float(np.mean(net[keep])) if keep.sum() else float(np.mean(net))
    else:
        ex5 = float(np.mean(net))
    gains = float(net[net > 0].sum())
    losses = float(-net[net < 0].sum())
    return dict(n=int(len(net)), mean=mean, median=float(np.median(net)),
                win=float((net > 0).mean()), ci_lo=lo, ci_hi=hi, sum=float(net.sum()),
                mean_ex_top5=ex5, pf=(float(gains / losses) if losses > 0 else None),
                tp_hit=float(np.mean([bool(r.get("hit")) for r in rows])),
                avg_hours=float(np.mean([r.get("days_hours") or 0 for r in rows])),
                worst=float(net.min()), best=float(net.max()), days=int(len(uniq)),
                per_day=float(len(net) / max(len(uniq), 1)),
                first_sig=hhmm(int(days.min())), last_sig=hhmm(int(days.max())))


def compute_stats(led, now):
    rules_out = {}
    for rk in RULES:
        rv = RULES[rk]
        sigs = [s for s in led["signals"] if s["rule"] == rk]
        st = _rule_block(sigs)
        ep = rv.get("epoch")
        if ep:
            # 정의 변경 규칙 — 전체(승계)와 분리해 **변경 이후** 표본을 따로 낸다.
            # 판정(4기준)·성숙도 이 `epoch` 쪽을 본다(`_eff`). `legacy` 는 지우지 않고 보존한다.
            cur = [s for s in sigs if s.get("def_epoch") == ep]
            pre = [s for s in sigs if s.get("def_epoch") != ep]
            st["def_epoch"] = ep
            st["epoch"] = dict(_rule_block(cur), scope="%s 이후 신호만" % ep)
            st["legacy"] = dict(_rule_block(pre), scope="%s 이전(정의 변경 전)" % ep)
        rules_out[rk] = st

    filled = [s for s in led["signals"] if s.get("slot_status") == "filled" and s.get("live")
              and s.get("status") in ("open", "closed")]
    port = dict(slots=SLOTS, n_filled=len(filled), n_closed=0, max_concurrent=0,
                return_pct=0.0, mdd_pct=0.0, n_skip=len([s for s in led["signals"]
                                                         if s.get("slot_status") == "skipped_slot"]),
                capital_model="초기자본 100 · 슬롯5 · 종목당 20% · 비복리 · 실현+보유평가",
                def_epochs={rk: v.get("def_epoch") for rk, v in rules_out.items() if v.get("def_epoch")},
                def_epoch_note="H1 적용(2026-12-13) 전에 청산된 포지션도 이 연속 계좌에 포함된다 "
                               "(규칙 판정은 stats.rules.<rule>.epoch 참조).")
    if filled:
        pts = sorted({int(s["live"]["entry_ts"]) for s in filled} |
                     {int(s.get("exit_ts") or s["live"]["entry_ts"]) for s in filled})
        maxc = 0
        for d in pts:
            live = [s for s in filled if s["live"]["entry_ts"] <= d and
                    int(s.get("exit_ts") or 9 * 10 ** 9) >= d]
            maxc = max(maxc, len(live))
        curve = []
        for d in pts:
            eq = 100.0
            for s in filled:
                if s["live"]["entry_ts"] > d:
                    continue
                if s.get("exit_ts") and int(s["exit_ts"]) <= d:
                    eq += 100.0 * WEIGHT * float(s.get("net") or 0)
                else:
                    eq += 100.0 * WEIGHT * float(s.get("mtm") or 0)
            curve.append(eq)
        peak, mdd = -1e18, 0.0
        for eq in curve:
            peak = max(peak, eq)
            mdd = max(mdd, (peak - eq) / peak) if peak > 0 else mdd
        closed = [s for s in filled if s.get("status") == "closed"]
        realized = sum(float(s["net"]) for s in closed)
        span = max(1, (max(int(s.get("exit_ts") or s["live"]["entry_ts"]) for s in filled) -
                       min(int(s["live"]["entry_ts"]) for s in filled)) // 86400)
        port.update(n_closed=len(closed), max_concurrent=maxc,
                    return_pct=round(100.0 * WEIGHT * realized, 3), mdd_pct=round(100.0 * mdd, 3),
                    trades_per_day=round(len(closed) / span, 3), days=span)

    # 커버리지·정체
    cov = led.get("coverage") or {}
    stale = _stale_days(led.get("latest_confirmed_ts"), now)
    closed_all = [s for s in led["signals"] if s.get("status") == "closed"]
    return dict(stats=dict(rules=rules_out,
                           total=dict(n_closed=len(closed_all),
                                      mean=(float(np.mean([s["net"] for s in closed_all])) if closed_all else None),
                                      n_sig=len(led["signals"])),
                           maturity=maturity_state(led, rules_out, now),
                           coverage=cov, stale_days=stale,
                           latest_confirmed=led.get("latest_confirmed_ts"),
                           latest_confirmed_kst=(hhmm(led["latest_confirmed_ts"])
                                                 if led.get("latest_confirmed_ts") else None),
                           detected_through=led.get("detected_through_ts"),
                           started_at=led["created_at"],
                           forward_days=(now.date() - date.fromisoformat(led["created_at"][:10])).days,
                           refresh=led.get("refresh")),
                portfolio=port)


def _rule_block(sigs):
    """규칙 1개의 원장 요약 — compute_stats 가 전체/에포크/레거시에 같은 식으로 쓴다."""
    closed = [s for s in sigs if s.get("status") == "closed"]
    opened = [s for s in sigs if s.get("status") == "open"]
    void = [s for s in sigs if str(s.get("status", "")).startswith("no_fill")]
    st = summarize(closed) if closed else dict(n=0)
    st.update(n_sig=len(sigs), n_open=len(opened), n_closed=len(closed), n_void=len(void),
              n_filled=len([s for s in sigs if s.get("slot_status") == "filled"
                            and s.get("status") in ("open", "closed")]),
              n_skip_slot=len([s for s in sigs if s.get("slot_status") == "skipped_slot"
                               and s.get("status") in ("open", "closed")]),
              n_spec_closed=len([s for s in sigs if (s.get("spec") or {}).get("net") is not None]),
              void_reasons={})
    for s in void:
        st["void_reasons"][s["status"]] = st["void_reasons"].get(s["status"], 0) + 1
    spec_closed = [s for s in sigs if (s.get("spec") or {}).get("net") is not None]
    if spec_closed:
        sb = [dict(sig_ts=s["sig_ts"], net=s["spec"]["net"], hit=s["spec"].get("hit"),
                   days_hours=(s["spec"].get("exit_ts", 0) - s["spec"]["entry_ts"]) / 3600.0)
              for s in spec_closed]
        st["spec"] = summarize(sb)
    if closed:
        fc = [s for s in closed if s.get("slot_status") == "filled"]
        st["slot5"] = summarize(fc) if fc else dict(n=0)
    return st


def _eff(st):
    """판정에 실제로 쓸 블록 — 정의가 바뀐 규칙은 변경 이후(`epoch`) 표본만 본다."""
    ep = (st or {}).get("epoch")
    return ep if isinstance(ep, dict) else (st or {})


def _stale_days(last_ts, now):
    if not last_ts:
        return None
    d0 = kst(last_ts).date()
    today = now.date()
    if today <= d0:
        return 0
    n, d = 0, d0
    while d < today:
        d += timedelta(days=1)
        if d.weekday() < 5:
            n += 1
    return n


def maturity_state(led, rules_out, now):
    days = (now.date() - date.fromisoformat(led["created_at"][:10])).days
    # 정의가 바뀐 규칙(RANGE·DEEP5)은 **변경 이후 표본**으로만 성숙을 센다(`_eff`).
    per = {rk: _eff(v).get("n_closed", 0) for rk, v in rules_out.items()}
    need = "청산 %d건 · %d일" % (MATURITY_CLOSED, MATURITY_DAYS)
    ready = [rk for rk, v in rules_out.items() if _eff(v).get("n_closed", 0) >= MATURITY_CLOSED]
    ready = [rk for rk in ready if v_ok(rules_out[rk])]
    epoch_rules = {rk: v.get("def_epoch") for rk, v in rules_out.items() if v.get("def_epoch")}
    if days < MATURITY_DAYS or not ready:
        return dict(state="미성숙", need=need, days=days, per_rule=per, def_epoch_rules=epoch_rules)
    return dict(state="판정 가능", need=need, days=days, ready_rules=ready, per_rule=per,
                def_epoch_rules=epoch_rules)


def v_ok(st):
    """사전 고정 4기준(비용차감 평균>0 · 일블록 CI 하한>0 · 상위5일 제외>0 · 슬롯5>0).

    정의가 바뀐 규칙은 변경 이후(`epoch`) 표본으로만 판정한다.
    """
    st = _eff(st)
    if not st or not st.get("n"):
        return False
    slot = (st.get("slot5") or {})
    return bool((st.get("mean") or -1) > 0 and (st.get("ci_lo") or -1) > 0
                and (st.get("mean_ex_top5") or -1) > 0 and (slot.get("n") and (slot.get("sum") or 0) > 0))


def maybe_verdict(led, now):
    mat = (led.get("stats") or {}).get("maturity") or {}
    if mat.get("state") != "판정 가능":
        return None
    marker = led.setdefault("verdict_marker", {})
    fired = []
    for rk in mat.get("ready_rules") or []:
        n = _eff(led["stats"]["rules"].get(rk)).get("n_closed", 0)
        prev = marker.get(rk)
        if prev is None or n >= int(prev) + MATURITY_CLOSED:
            fired.append(rk)
    if not fired:
        return None
    for rk in mat.get("ready_rules") or []:
        marker[rk] = _eff(led["stats"]["rules"].get(rk)).get("n_closed", 0)
    led["verdict_created_at"] = now.isoformat(timespec="seconds")
    return dict(kind="verdict", at=now.isoformat(timespec="seconds"), fired_for=fired, maturity=mat,
                stats=led["stats"], portfolio=led["portfolio"],
                note="전진 표본 성숙 — 규칙별 4기준 충족 여부를 04시 보고 형식으로 정리한다(승격·실거래 없음).")


# ------------------------------------------------------------------ tick
def cmd_tick(state_dir, verbose=False):
    s = state_paths(state_dir)
    now = now_kst()
    overlay = open_overlay(state_dir)
    led = jload(s["ledger"], None)
    if not isinstance(led, dict) or led.get("version") != VERSION:
        series0 = load_series(overlay, now)
        led = new_ledger(now, series0)
    lock = s["lock"]
    try:
        if lock.exists() and time.time() - lock.stat().st_mtime < 120:
            return 1
    except Exception:
        pass
    try:
        lock.write_text(str(os.getpid()), encoding="utf-8")
    except Exception:
        pass
    notes = []

    added, changed = sync_spec(led)
    if added:
        notes.append("spec+%d" % len(added))
    if changed:
        # 정의가 바뀐 회차 — 원장 rule_changes 에 시각·이전/새 조건이 남는다(신호는 보존)
        notes.append("spec_changed=%s" % ",".join(r.replace("KR_", "") for r in changed))
    refresh(led, overlay, now, notes, verbose)
    series = load_series(overlay, now)
    ikeys, ivals = load_index(overlay, now)

    # ---- 지수 봉 결측·지연 감시(2026-12-13 수리) — 신호 0건이 "데이터 없음"인지 구분한다
    ih = index_health(series, ikeys, now)
    guard = led.get("idx_guard") if isinstance(led.get("idx_guard"), dict) else {}
    if ih["status"] in ("OK", "NO_DATA"):
        if guard.get("status") not in (None, "OK", "NO_DATA"):
            notes.append("idx_recovered")
        guard = dict(status=ih["status"], consecutive=0, since=None,
                     last_ok_at=now.isoformat(timespec="seconds"))
    else:
        since = guard.get("since") if guard.get("status") not in (None, "OK", "NO_DATA") \
            else now.isoformat(timespec="seconds")
        consecutive = int(guard.get("consecutive") or 0) + 1 \
            if guard.get("status") not in (None, "OK", "NO_DATA") else 1
        guard = dict(status=ih["status"], consecutive=consecutive, since=since,
                     last_alert_at=now.isoformat(timespec="seconds"))
        notes.append(_idx_tag(ih))
    guard["last"] = ih
    led["idx_guard"] = guard

    # ---- 기존 3규칙 신호 탐지(확정 봉·멱등·에피소드 · 지수 결측이면 커서 유지)
    if series and ikeys.size:
        detect(led, series, ikeys, ivals, now, notes, hold_ts=ih.get("hold_ts"))
    # ---- 방안 A(P120): 규칙 ∩ MLP알파 횡단면 상위 1% — 모델 규칙은 별도 패스에서 처리한다
    if series and ikeys.size:
        try:
            n_a = detect_model_a(led, series, ikeys, ivals, now, notes, hold_ts=ih.get("hold_ts"))
            if n_a:
                notes.append("sigA+%d" % n_a)
        except Exception as exc:
            led["p120"] = dict(led.get("p120") or {},
                               last_error="%s:%s" % (type(exc).__name__, str(exc)[:160]),
                               last_error_at=now.isoformat(timespec="seconds"))
            notes.append("p120_a_err")
            led["p120_fail"] = True
        else:
            led["p120"] = dict(led.get("p120") or {}, last_ok_at=now.isoformat(timespec="seconds"),
                               last_error=None)
            led.pop("p120_fail", None)
            if led.get("p120_skip"):
                notes.append("p120_skip=%d" % led.pop("p120_skip"))

        process_positions(led, series, now, notes)
        assign_slots(led)
    elif not ikeys.size:
        notes.append("no_index")        # 종목 봉은 있는데 지수 봉이 없다 — idx_guard 가 경보한다
    else:
        notes.append("no_series")

    st = compute_stats(led, now)
    led["stats"] = st["stats"]
    led["portfolio"] = st["portfolio"]
    overlay.close()

    rc = 1
    verdict = maybe_verdict(led, now)
    if verdict:
        atomic_json(s["verdict"], verdict)
        rc = 0
    stale = st["stats"].get("stale_days")
    if stale is not None and stale > 2:
        notes.append("stale=%s" % stale)
        if not verdict:
            rc = 2
    rg = led.get("refresh") or {}
    if rg.get("last_error"):
        notes.append("fetch_err")
    if in_fetch_window(now) and int(rg.get("passes") or 0) >= 1 and int(rg.get("fetched") or 0) == 0:
        notes.append("fetch_empty")      # 이번 봉 키에서 한 종목도 못 받았다 = 수집 실패
        if not verdict:
            rc = 2
    if led.get("p120_fail"):            # 신경망 규칙이 채점에 실패하면 수리 턴을 연다
        if not verdict:
            rc = 2
    # 지수 봉 결측 — 장중 실제 결측이 확인될 때만(연속 2회차, EMPTY 는 즉시)
    if guard.get("status") in ("MISSING", "EMPTY") and not verdict:
        need = 1 if guard.get("status") == "EMPTY" else IDX_GUARD_TICKS_ALERT
        if int(guard.get("consecutive") or 0) >= need:
            rc = 2
    led["last_tick_at"] = now.isoformat(timespec="seconds")
    led["last_status"] = dict(code=rc, note=" ".join(notes)[:400])
    atomic_json(s["ledger"], led)
    _trim(s)
    # check.sh·사람이 바로 볼 수 있는 1줄(결측일 때만 남는다 · 정상이면 지운다)
    try:
        if guard.get("status") in ("MISSING", "EMPTY"):
            txt = "%s %s %s consecutive=%d since=%s last_idx=%s last_stock=%s\n" % (
                now.strftime("%Y-%m-%dT%H:%M"), guard.get("status"), _idx_tag(ih),
                int(guard.get("consecutive") or 0), guard.get("since") or "-",
                ih.get("last_idx_kst") or "-", ih.get("last_stock_kst") or "-")
            s["idx_txt"].write_text(txt, encoding="utf-8")
        elif s["idx_txt"].exists():
            s["idx_txt"].unlink()
    except Exception:
        pass
    with open(s["log"], "a", encoding="utf-8") as fh:
        fh.write("%s rc=%d %s | %s\n" % (now.strftime("%Y-%m-%dT%H:%M"), rc, _short(led),
                                         " ".join(notes)[:180]))
    if rc == 0 and verdict:
        print(json.dumps(dict(kind="verdict", at=verdict["at"], fired_for=verdict["fired_for"],
                              maturity=verdict["maturity"],
                              rules={k: {kk: v.get(kk) for kk in
                                         ("n_closed", "mean", "win", "ci_lo", "ci_hi", "mean_ex_top5")}
                                     for k, v in (st["stats"].get("rules") or {}).items()},
                              portfolio=st["portfolio"]), ensure_ascii=False))
    elif rc == 2:
        print("problem: " + " ".join(notes)[:400], file=sys.stderr)
    return rc


def _short(led):
    rs = (led.get("stats") or {}).get("rules") or {}
    bits = ["%s:%d/%d" % (k.replace("KR_", ""), v.get("n_closed", 0), v.get("n_sig", 0))
            for k, v in rs.items()]
    return "sig/closed[" + " ".join(bits) + "]"


def _trim(s):
    try:
        p = s["err"]
        if p.exists() and p.stat().st_size > 1_000_000:
            lines = p.read_text(encoding="utf-8", errors="replace").splitlines()[-400:]
            p.write_text("\n".join(lines) + "\n", encoding="utf-8")
    except Exception:
        pass


def cmd_summary(state_dir):
    led = jload(state_paths(state_dir)["ledger"], {}) or {}
    print(json.dumps(dict(last_tick_at=led.get("last_tick_at"), tier=led.get("tier"),
                          stats=led.get("stats"), portfolio=led.get("portfolio"),
                          refresh=led.get("refresh"), last_status=led.get("last_status")),
                     ensure_ascii=False, indent=1))
    return 0


# ------------------------------------------------------------------ 자체 검증
def _replay(series, ikeys, ivals, rv, cut, delay=0, upto=PARITY_LAST_TS, conds=None):
    """P119 final.py 경로 재현 — exec_filter → episodes → exact(delay). OOS(ts>=cut)만.

    conds 를 주면 그 조건으로 평가한다(파리티는 H1 필터 이전의 동결 조건 `parity_conds` 로 본다).
    """
    rows = []
    cd = [tuple(c) for c in (conds if conds is not None else rv["conds"])]
    for sym, s in series.items():
        ts = s["ts"]
        keep = np.flatnonzero(ts <= upto)
        if keep.size == 0:
            continue
        s2 = dict(ts=ts[keep], o=s["o"][keep], h=s["h"][keep], l=s["l"][keep],
                  c=s["c"][keep], v=s["v"][keep], val=s["val"][keep])
        f = feats(s2, ikeys, ivals)
        m = sig_mask(f, cd, len(s2["ts"]))
        ent = np.full(len(s2["ts"]), np.nan)
        ent[:-1] = s2["o"][1:]
        valid = m & np.isfinite(ent) & (ent >= MIN_PX) & (s2["ts"] >= cut) & (s2["c"] > 0)
        cand = []
        for i in np.flatnonzero(valid):
            i = int(i)
            j = i + 1
            if j >= len(s2["ts"]):
                continue
            if s2["o"][j] / s2["c"][i] - 1 > MAXGAP:
                continue
            if s2["o"][j] == s2["h"][j] and s2["h"][j] == s2["l"][j]:
                continue
            if s2["v"][j] < VOLFRAC * s2["v"][i]:
                continue
            if s2["c"][i] / s2["o"][i] - 1 >= MAXBAR:
                continue
            if not s2["v"][j] > 0:
                continue
            cand.append(i)
        last = -10 ** 18
        for i in cand:
            if s2["ts"][i] - last >= rv["H"] * 3600:
                last = int(s2["ts"][i])
                tr = _exact(s2, i, rv["H"], rv["tp"], rv["cost"], delay)
                if tr is None:
                    continue
                rows.append(dict(sig_ts=int(s2["ts"][i]), net=tr["net"], hit=tr["hit"],
                                 days_hours=tr["hours"], entry_ts=tr["entry_ts"],
                                 exit_ts=tr["exit_ts"]))
    rows.sort(key=lambda r: r["sig_ts"])
    return rows


def _exact(s, i, H, tp, cost, delay=0):
    ts, o, h, c = s["ts"], s["o"], s["h"], s["c"]
    j0 = i + 1 + delay
    if j0 >= len(ts):
        return None
    e = float(o[j0])
    if not np.isfinite(e) or e <= 0:
        return None
    deadline = int(ts[i]) + H * 3600
    last = int(np.searchsorted(ts, deadline, side="right")) - 1
    if last < j0:
        return None
    tgt = e * (1 + tp)
    for k in range(j0, last + 1):
        if float(h[k]) >= tgt:
            px = float(o[k]) if float(o[k]) > tgt else tgt
            return dict(net=px / e - 1 - cost, hit=True,
                        entry_ts=int(ts[j0]), exit_ts=int(ts[k]),
                        hours=(int(ts[k]) - int(ts[j0])) / 3600.0)
    px = float(c[last])
    return dict(net=px / e - 1 - cost, hit=False, entry_ts=int(ts[j0]),
                exit_ts=int(ts[last]), hours=(int(ts[last]) - int(ts[j0])) / 3600.0)


def _p119_portfolio(rows, slots=5):
    """P119 final.py portfolio() — 복리·진입시각 순 5슬롯."""
    order = sorted(rows, key=lambda r: r["entry_ts"])
    free = [-10 ** 18] * slots
    eq, peak, mdd, taken = 1.0, 1.0, 0.0, 0
    for r in order:
        f = int(np.argmin(free))
        if free[f] <= r["entry_ts"]:
            eq *= (1 + r["net"] / slots)
            free[f] = r["exit_ts"]
            taken += 1
            peak = max(peak, eq)
            mdd = min(mdd, eq / peak - 1)
    return dict(trades=taken, ret=round(eq - 1, 4), mdd=round(mdd, 4))


def cmd_selftest(state_dir):
    now = now_kst()
    res = dict(at=now.isoformat(timespec="seconds"), checks={}, pass_=False)
    # ---- 1) P119 수식 재현 (동결 OOS 창)
    con = base_con()
    try:
        row = con.execute("select min(ts), max(ts) from bars where market=? and interval='1h'",
                          (MARKET,)).fetchone()
    finally:
        con.close()
    t0, t1 = int(row[0]), min(int(row[1]), PARITY_LAST_TS)
    cut = int(t0 + 0.65 * (t1 - t0))
    # 파리티는 **동결 기준 DB만**으로 본다. overlay 는 수정주가를 오늘 기준으로 다시 받은 값이라
    # 같은 봉의 가격 기준이 달라져 OOS 창에 겹치면 ±3건 흔들린다(2026-12-13 실측: overlay 포함
    # BREAK 130·PARAB 657 vs 기준 DB만 134·660). 수식 재현 검사는 P119 원자료로 해야 의미가 있다.
    overlay_only = _empty_overlay()
    series = load_series(overlay_only, now, lookback_days=4000, upto=t1)
    ikeys, ivals = load_index(overlay_only, now, lookback_days=4000)
    overlay_only.close()
    ref = {r["id"]: r for r in (jload(FINALISTS, {}) or {}).get("KR", [])}
    parity = {}
    for rk, rv in RULES.items():
        if rv.get("model"):          # 신경망 규칙은 아래 5) p120 검사에서 따로 검증한다
            continue
        if rk not in ref:            # P119 finalists 에 없는 규칙(DEEP5)은 아래 6) deep5 검사에서 따로 본다
            continue
        rows = _replay(series, ikeys, ivals, rv, cut, conds=rv.get("parity_conds"))
        got = summarize(rows)
        rf = (ref.get(rk) or {}).get("oos") or {}
        ok = bool(got.get("n") and rf.get("n")
                  and abs(got["n"] - rf["n"]) <= 2
                  and abs(got["mean"] - rf["mean"]) <= 0.002
                  and abs(got["win"] - rf["win_rate"]) <= 0.01)
        d1 = summarize(_replay(series, ikeys, ivals, rv, cut, delay=1, conds=rv.get("parity_conds")))
        d2 = summarize(_replay(series, ikeys, ivals, rv, cut, delay=2, conds=rv.get("parity_conds")))
        parity[rk] = dict(
            cut_kst=kst(cut).isoformat(timespec="minutes"),
            conds_used=[list(c) for c in (rv.get("parity_conds") or rv["conds"])],
            got={k: got.get(k) for k in ("n", "mean", "win", "ci_lo", "ci_hi", "mean_ex_top5", "pf")},
            ref=dict(n=rf.get("n"), mean=rf.get("mean"), win=rf.get("win_rate"),
                     ci_lo=rf.get("ci_lo"), ci_hi=rf.get("ci_hi"), mean_ex_top5=rf.get("mean_ex_top5"),
                     portfolio=rf.get("portfolio")),
            p119_portfolio=_p119_portfolio(rows) if rows else None,
            delay1_mean=(d1.get("mean") if d1.get("n") else None),
            delay2_mean=(d2.get("mean") if d2.get("n") else None),
            pass_=ok)
    res["checks"]["parity"] = parity

    # ---- 2) 미래봉 절단 불변성
    causal = {}
    rng = np.random.default_rng(11)
    overlay2 = open_overlay(state_dir)
    series_now = load_series(overlay2, now)
    ikeys2, ivals2 = load_index(overlay2, now)
    overlay2.close()
    for rk, rv in RULES.items():
        if rv.get("model"):          # 신경망 규칙은 점수 비트 불변성으로 따로 본다(아래 5)
            continue
        diffs = checked = 0
        syms = [x for x in sorted(series_now) if len(series_now[x]["ts"]) > 200]
        pick = list(rng.choice(syms, size=min(5, len(syms)), replace=False)) if syms else []
        for sym in pick:
            s = series_now[sym]
            n = len(s["ts"])
            full = sig_mask(feats(s, ikeys2, ivals2), rv["conds"], n)
            for c_ in rng.integers(150, n - 2, size=3):
                c_ = int(c_)
                sub = {k: s[k][:c_ + 1] for k in ("ts", "o", "h", "l", "c", "v", "val")}
                part = sig_mask(feats(sub, ikeys2, ivals2), rv["conds"], c_ + 1)
                checked += 1
                if not np.array_equal(full[:c_ + 1], part):
                    diffs += 1
        causal[rk] = dict(checked=checked, diffs=int(diffs), pass_=diffs == 0)
    res["checks"]["causality"] = causal

    # ---- 3) 5슬롯 회계
    res["checks"]["slots"] = _slot_selftest()
    # ---- 4) 체결 필터 동작(합성)
    res["checks"]["filters"] = _filter_selftest()
    # ---- 5) P120 방안 A — 피처·모델 추론 재현 · 순위 규칙 · 점수 비트 불변성
    res["checks"]["p120"] = _p120_selftest()
    res["checks"]["p120_rank"] = _rank_selftest()
    # ---- 6) DEEP5(F2 5번째 규칙) — RANGE 부분집합 · 더 깊은 문턱 · 최우선 태그
    res["checks"]["deep5"] = _deep5_selftest(series_now, ikeys2, ivals2)
    # ---- 7) H1 필터(2026-12-13 적용) — 식·마스크 포함관계·60일선 위 0건
    res["checks"]["h1"] = _h1_selftest(series_now, ikeys2, ivals2)
    # ---- 8) 지수 봉 결측 감시(2026-12-13 수리) — 상태 판정·커서 유지·신호 복구
    res["checks"]["idx_guard"] = _idx_guard_selftest()
    res["pass_"] = (all(v["pass_"] for v in parity.values())
                    and all(v["pass_"] for v in causal.values())
                    and res["checks"]["slots"]["pass_"] and res["checks"]["filters"]["pass_"]) \
        and res["checks"]["p120"]["pass_"] and res["checks"]["p120_rank"]["pass_"] \
        and res["checks"]["deep5"]["pass_"] and res["checks"]["h1"]["pass_"] \
        and res["checks"]["idx_guard"]["pass_"]
    atomic_json(state_paths(state_dir)["selftest"], res)
    print(json.dumps(dict(parity={k: dict(n=v["got"]["n"], mean=v["got"]["mean"], ref_n=v["ref"]["n"],
                                          ref_mean=v["ref"]["mean"], win=v["got"]["win"],
                                          ref_win=v["ref"]["win"], pass_=v["pass_"])
                                    for k, v in parity.items()},
                          delay1={k: v["delay1_mean"] for k, v in parity.items()},
                          delay2={k: v["delay2_mean"] for k, v in parity.items()},
                          causality=causal, slots=res["checks"]["slots"],
                          filters=res["checks"]["filters"], p120=res["checks"]["p120"],
                          p120_rank=res["checks"]["p120_rank"], deep5=res["checks"]["deep5"],
                          h1=res["checks"]["h1"], idx_guard=res["checks"]["idx_guard"],
                          pass_=res["pass_"]),
                     ensure_ascii=False, indent=1))
    return 0 if res["pass_"] else 3


def _h1_selftest(series, ikeys, ivals, n_sym=25):
    """H1 필터(2026-12-13 적용) 검사 — 네트워크 0.

    · 식: `idx_ma60` 이 지수 / 지수 360봉 단순평균 − 1 인가(러너 feats 와 독립 재계산, 오차 ≤ 1e-6)
    · 포함관계: RANGE·DEEP5 의 새 마스크 == (H1 이전 조건 마스크) & (idx_ma60 ≤ 0) — 봉 단위 완전 일치
    · 60일선 위: 새 마스크에서 idx_ma60 > 0 인 봉이 정확히 0건
    · 정의: 두 규칙 conds 에 H1 필터가 실제로 들어 있는가 + DEEP5 가 새 RANGE 의 부분집합인가
    """
    R, D = RULES["KR_INDEXDIP_RANGE"], RULES["KR_INDEXDIP_DEEP5"]
    h1 = tuple(H1_FILTER)
    rng = np.random.default_rng(29)
    syms = [x for x in sorted(series) if len(series[x]["ts"]) > 400]
    pick = [syms[i] for i in rng.permutation(len(syms))[:n_sym]] if syms else []
    formula_diff = 0.0
    nan_mis = mask_bad = above_hits = deep_not_sub = checked = 0
    n_new = n_old = 0
    for sym in pick:
        s = series[sym]
        f = feats(s, ikeys, ivals)
        # 1) 식 — 지수 as-of 정렬 뒤 마지막 360봉 평균으로 직접 재계산
        pos = np.searchsorted(ikeys, s["ts"], side="right") - 1
        ic = np.where(pos >= 0, ivals[np.maximum(pos, 0)], np.nan)
        icf = ic.copy()
        lastv = np.nan
        for k in range(len(icf)):
            if np.isnan(icf[k]):
                icf[k] = lastv
            else:
                lastv = icf[k]
        man = np.full(len(icf), np.nan)
        fin_i = np.flatnonzero(~np.isnan(icf))
        if len(fin_i):
            first = int(fin_i[0])
            sums = np.concatenate([[0.0], np.cumsum(np.nan_to_num(icf))])
            idx_ = np.arange(len(icf))
            okw = (idx_ >= 359) & ((idx_ - 359) >= first)
            man[okw] = icf[okw] / ((sums[idx_[okw] + 1] - sums[idx_[okw] - 359]) / 360.0) - 1
        got = f["idx_ma60"].astype(float)
        formula_diff = max(formula_diff, float(np.abs(np.nan_to_num(got - man, nan=0.0)).max()))
        nan_mis += int((np.isnan(got) != np.isnan(man)).sum())
        # 2) 포함관계·60일선 위 0건
        base = R.get("parity_conds") or [c for c in R["conds"] if tuple(c) != h1]
        m_old = sig_mask(f, base, len(s["ts"]))
        m_new = sig_mask(f, R["conds"], len(s["ts"]))
        fin = np.isfinite(got)
        want = m_old & fin & (got <= 0)
        mask_bad += int((m_new != want).sum())
        above_hits += int((m_new & fin & (got > 0)).sum())
        n_new += int(m_new.sum())
        n_old += int(m_old.sum())
        m_deep = sig_mask(f, D["conds"], len(s["ts"]))
        deep_not_sub += int((m_deep & ~m_new).sum())
        checked += len(s["ts"])
    conds_ok = bool(h1 in [tuple(c) for c in R["conds"]] and h1 in [tuple(c) for c in D["conds"]])
    out = dict(h1=list(h1), epoch=H1_EPOCH, symbols=len(pick), bars=checked,
               formula_max_abs_diff=formula_diff, formula_nan_mismatch=nan_mis,
               mask_mismatch=mask_bad, above_ma60_hits=above_hits,
               bars_old_signal=n_old, bars_new_signal=n_new, deep5_outside_range=deep_not_sub,
               conds_applied=conds_ok)
    out["pass_"] = bool(pick and conds_ok and formula_diff <= 1e-6 and nan_mis == 0
                        and mask_bad == 0 and above_hits == 0 and deep_not_sub == 0
                        and n_new > 0 and n_new < n_old)
    return out


def _p120_selftest():
    """방안 A 의 피처 34개·전처리·모델 추론을 P120 원 계산(feat_KR.npz + 직렬화 모델)과 대조한다.

    · 피처: base DB 에서 다시 계산한 마지막 봉 행 ↔ feat_KR.npz 원행렬 (오차 0 요구, 상한 1e-6)
    · 추론: 같은 모델·같은 전처리로 npz 행과 재계산 행의 점수가 비트 동일한가
    · 절단 불변성: 같은 봉에서 미래 봉을 붙였을 때 점수가 비트 동일한가
    """
    rv = RULES["KR_INDEXDIP_MLP_A"]
    mdl = rv["model"]
    out = dict(key=mdl["key"], pct=mdl["pct"], lookback_bars=mdl.get("lookback_bars"))
    mp = P120_MODELS / (mdl["key"] + ".joblib")
    miss = [str(p) for p in (P119_FEAT, mp) if not p.exists()]
    if miss:
        out.update(pass_=False, missing=miss)
        return out
    z = np.load(P119_FEAT, allow_pickle=True)
    Fref, tsref, symref, names = z["F"], z["ts"], z["sym"], z["names"]
    st = np.flatnonzero(np.r_[True, symref[1:] != symref[:-1]])
    en = np.r_[st[1:], len(symref)]
    rng_of = {str(names[symref[a]]): (int(a), int(b)) for a, b in zip(st, en)}
    con = base_con()
    try:
        icon = con.execute("select ts, close from bars where market='REF' and interval='1h' "
                           "and symbol=? order by ts", (IDX_TICKER,)).fetchall()
        ikeys = np.array([r[0] for r in icon], np.int64)
        ivals = np.array([r[1] for r in icon], float)
        win = int(mdl.get("lookback_bars") or P120_LOOKBACK_BARS)
        rng = np.random.default_rng(17)
        syms = sorted(rng_of)
        pick = [syms[i] for i in rng.permutation(len(syms))[:10]]
        feat_max, nan_mis, sc_max = 0.0, 0, 0.0
        worst = None
        n_feat = n_sc = 0
        caus = dict(checked=0, diffs=0)
        for sym in pick:
            a, b = rng_of[sym]
            rows = con.execute("select ts, open, high, low, close, volume, value from bars "
                               "where market=? and interval='1h' and symbol=? order by ts",
                               (MARKET, sym)).fetchall()
            if len(rows) < 200:
                continue
            arr = np.array([(r[0], r[1], r[2], r[3], r[4], r[5],
                             (r[6] if r[6] is not None else r[4] * r[5])) for r in rows], float)
            ts = arr[:, 0].astype(np.int64)
            o, h, l, c, v, val = arr[:, 1], arr[:, 2], arr[:, 3], arr[:, 4], arr[:, 5], arr[:, 6]
            t_last = int(tsref[b - 1])
            i0, i1 = _slice_anchor(dict(ts=ts), t_last, win)
            if i1 <= i0 or int(ts[i1 - 1]) != t_last:
                continue
            F = p120_feats_hourly(ts[i0:i1], o[i0:i1], h[i0:i1], l[i0:i1], c[i0:i1],
                                  v[i0:i1], val[i0:i1], ikeys, ivals)
            got, want = F[-1], Fref[b - 1]
            d = float(np.abs(np.nan_to_num(got - want, nan=0.0)).max())
            nan_mis += int((np.isnan(got) != np.isnan(want)).sum())
            if d > feat_max:
                feat_max = d
                worst = (sym, int(np.argmax(np.abs(np.nan_to_num(got - want, nan=0.0)))))
            n_feat += 1
            sl = float(p120_score(mdl["key"], got[None, :])[0])
            sr = float(p120_score(mdl["key"], want[None, :])[0])
            sc_max = max(sc_max, abs(sl - sr))
            n_sc += 1
            # 절단 불변성 — 같은 시작·끝 t_mid vs 끝 t_last
            t_mid = int(ts[int(len(ts) * 0.8)])
            j0, j1 = _slice_anchor(dict(ts=ts), t_mid, win)
            if j1 - j0 < 200:
                continue
            Fa = p120_feats_hourly(ts[j0:j1], o[j0:j1], h[j0:j1], l[j0:j1], c[j0:j1],
                                   v[j0:j1], val[j0:j1], ikeys, ivals)
            j2 = int(np.searchsorted(ts, t_last, side="right"))
            Fb = p120_feats_hourly(ts[j0:j2], o[j0:j2], h[j0:j2], l[j0:j2], c[j0:j2],
                                   v[j0:j2], val[j0:j2], ikeys, ivals)
            pos = int(np.searchsorted(ts[j0:j2], t_mid))
            sa = float(p120_score(mdl["key"], Fa[-1][None, :])[0])
            sb = float(p120_score(mdl["key"], Fb[pos][None, :])[0])
            ma = bool((Fa[-1][28] <= rv["conds"][0][2]) and (Fa[-1][8] >= rv["conds"][1][2]))
            mb = bool((Fb[pos][28] <= rv["conds"][0][2]) and (Fb[pos][8] >= rv["conds"][1][2]))
            caus["checked"] += 1
            if not (sa == sb and ma == mb and np.array_equal(np.nan_to_num(Fa[-1], nan=-9),
                                                             np.nan_to_num(Fb[pos], nan=-9))):
                caus["diffs"] += 1
    finally:
        con.close()
    out.update(feat_max_abs_diff=feat_max, feat_nan_mismatch=nan_mis, feat_rows=n_feat,
               feature_worst=worst, score_max_abs_diff=sc_max, score_rows=n_sc,
               causality=caus)
    out["pass_"] = bool(n_feat >= 5 and feat_max <= 1e-6 and nan_mis == 0 and sc_max <= 1e-6
                        and caus["checked"] >= 3 and caus["diffs"] == 0)
    return out


def _deep5_selftest(series, ikeys, ivals, n_sym=30):
    """KR_INDEXDIP_DEEP5(F2 5번째 규칙) — RANGE 부분집합·더 깊은 문턱·최우선 태그(네트워크 0).

    · 정의: `idx_r24 <= -0.05`(문턱 그대로 · float32 비교) `&` `rng24 >= 0.21448`(RANGE 와 같은 문턱)
    · 포함관계: 표본 종목 전 봉에서 DEEP5 마스크 == (RANGE 마스크 & `idx_r24 <= -0.05`)
    · 우선순위: 태그 경쟁 순서 첫 규칙이 DEEP5(rank 최소) — 같은 봉에서 RANGE 를 이긴다
    · 부분집합: DEEP5 봉이 존재하고 RANGE 봉보다 적다(별도 계좌 없이 같은 슬롯을 쓰는 근거)
    """
    rv, base = RULES["KR_INDEXDIP_DEEP5"], RULES["KR_INDEXDIP_RANGE"]
    order = [rk for rk, _ in _rules_by_priority()]
    ok_thr = bool(rv["conds"][0][0] == "idx_r24" and rv["conds"][0][1] == "<="
                  and float(rv["conds"][0][2]) == -0.05
                  and rv["conds"][1][0] == base["conds"][1][0] and rv["conds"][1][1] == base["conds"][1][1]
                  and float(rv["conds"][1][2]) == float(base["conds"][1][2])
                  and tuple(H1_FILTER) in [tuple(c) for c in rv["conds"]]
                  and tuple(H1_FILTER) in [tuple(c) for c in base["conds"]]
                  and int(rv.get("rank", 99)) < min(int(RULES[k].get("rank", 99)) for k in RULES if k != "KR_INDEXDIP_DEEP5"))
    syms = [x for x in sorted(series) if len(series[x]["ts"]) > 200]
    rng = np.random.default_rng(23)
    pick = [syms[i] for i in rng.permutation(len(syms))[:n_sym]] if syms else []
    n_deep = n_base = n_bad = 0
    for sym in pick:
        s = series[sym]
        f = feats(s, ikeys, ivals)
        m_base = sig_mask(f, base["conds"], len(s["ts"]))
        m_deep = sig_mask(f, rv["conds"], len(s["ts"]))
        want = m_base & np.isfinite(f["idx_r24"]) & OPS["<="](f["idx_r24"], -0.05)
        n_bad += int((m_deep != want).sum())
        n_deep += int(m_deep.sum())
        n_base += int(m_base.sum())
    out = dict(conds=[list(c) for c in rv["conds"]], rank=rv.get("rank"),
               priority_order=order, threshold_ok=ok_thr, symbols=len(pick),
               bars_deep5=n_deep, bars_range=n_base, mask_mismatch=n_bad)
    out["pass_"] = bool(ok_thr and pick and n_deep > 0 and n_deep < n_base and n_bad == 0
                        and order and order[0] == "KR_INDEXDIP_DEEP5")
    return out


def _rank_selftest():
    """순위 규칙 — pct=r/(N−1)·최소 5종목·절대 점수 문턱 없음(점수를 10배 해도 선택 동일)."""
    sc = np.array([0.1, 0.2, 0.3, 0.4, 0.5, 0.6], float)
    keys = np.zeros(6, np.int64)
    rp = p120_rank_pct(sc, keys)
    ok_form = bool(np.allclose(rp, np.arange(6) / 5.0, atol=1e-6))
    ok_sel = bool(np.flatnonzero(rp >= 0.99).tolist() == [5])
    ok_min = bool(np.all(~np.isfinite(p120_rank_pct(sc[:4], keys[:4]))))
    ok_scale = bool(np.array_equal(p120_rank_pct(sc * 10.0, keys) >= 0.99, rp >= 0.99))
    # 봉 단위로 나뉘는가 — 두 번째 봉의 점수가 낮아도 그 봉 안에서 순위를 매긴다
    sc2 = np.array([0.1, 0.2, 0.3, 0.4, 0.5, 0.9], float)
    k2 = np.array([0, 0, 0, 0, 0, 1], np.int64)
    rp2 = p120_rank_pct(sc2, k2)
    ok_key = bool(np.isnan(rp2[5]) and np.isfinite(rp2[4]))
    return dict(formula=ok_form, select=ok_sel, min5=ok_min, scale_free=ok_scale,
                per_bar=ok_key, pass_=bool(ok_form and ok_sel and ok_min and ok_scale and ok_key))


def _slot_selftest():
    led = dict(signals=[])
    base_ts = int(datetime(2026, 12, 7, 9, 0, tzinfo=KST).timestamp())
    for i in range(7):
        led["signals"].append(dict(rule="KR_PARAB_H72", symbol="S%02d" % i, sig_ts=base_ts,
                                   status="closed", net=0.01 * (i + 1), liq24=2.0 + i * 0.01,
                                   slot_status=None,
                                   live=dict(entry_ts=base_ts, deadline=base_ts + 72 * 3600),
                                   exit_ts=base_ts + 3600))
    led["signals"].append(dict(rule="KR_INDEXDIP_RANGE", symbol="S06", sig_ts=base_ts,
                               status="closed", net=0.02, liq24=2.10, slot_status=None,
                               live=dict(entry_ts=base_ts, deadline=base_ts + 72 * 3600),
                               exit_ts=base_ts + 3600))
    assign_slots(led)
    filled = [s for s in led["signals"] if s.get("slot_status") == "filled"]
    skipped = [s for s in led["signals"] if s.get("slot_status") == "skipped_slot"]
    ok_n = len(filled) == SLOTS and len(skipped) == 2
    ok_rank = {s["symbol"] for s in filled} == {"S06", "S05", "S04", "S03", "S02"}
    realized = sum(float(s["net"]) for s in filled)
    ok_pnl = abs(100 * WEIGHT * realized - 20.0 * realized) < 1e-9
    before = {s["symbol"]: s["slot_status"] for s in led["signals"]}
    assign_slots(led)
    ok_stable = before == {s["symbol"]: s["slot_status"] for s in led["signals"]}
    return dict(filled=len(filled), skipped=len(skipped), symbols=sorted(s["symbol"] for s in filled),
                pass_=bool(ok_n and ok_rank and ok_pnl and ok_stable))


def _filter_selftest():
    """갭 · 락 · 얇은 거래량 · 신호봉 몸통 필터가 명세대로 막는가."""
    now = now_kst()
    base = int(datetime(2026, 12, 7, 9, 0, tzinfo=KST).timestamp())
    ts = np.array([base, base + 3600, base + 7200], np.int64)
    s = dict(ts=ts, o=np.array([1000.0, 1060.0, 1070.0]), h=np.array([1010.0, 1070.0, 1080.0]),
             l=np.array([990.0, 1050.0, 1060.0]), c=np.array([1000.0, 1070.0, 1075.0]),
             v=np.array([1000.0, 500.0, 400.0]), val=np.array([1e9, 5e8, 4e8]))
    now2 = datetime(2026, 12, 7, 12, 30, tzinfo=KST)
    ok_gap = filter_fill(s, 0, 1, 1060.0, now2)[1] == "gap_gt_5pct"
    s2 = dict(ts=ts, o=np.array([1000.0, 1000.0, 1000.0]), h=np.array([1010.0, 1000.0, 1010.0]),
              l=np.array([990.0, 1000.0, 990.0]), c=np.array([1000.0, 1000.0, 1005.0]),
              v=np.array([1000.0, 600.0, 400.0]), val=np.array([1e9, 5e8, 4e8]))
    ok_lock = filter_fill(s2, 0, 1, 1000.0, now2)[1] == "locked_price"
    s3 = dict(ts=ts, o=np.array([1000.0, 1010.0, 1000.0]), h=np.array([1010.0, 1015.0, 1010.0]),
              l=np.array([990.0, 1005.0, 990.0]), c=np.array([1000.0, 1012.0, 1005.0]),
              v=np.array([1000.0, 100.0, 400.0]), val=np.array([1e9, 5e8, 4e8]))
    ok_thin = filter_fill(s3, 0, 1, 1005.0, now2)[1] == "thin_volume"
    s6 = dict(ts=ts, o=np.array([1000.0, 1005.0, 1000.0]), h=np.array([1010.0, 1015.0, 1010.0]),
              l=np.array([990.0, 1002.0, 990.0]), c=np.array([1000.0, 1012.0, 1005.0]),
              v=np.array([1000.0, 500.0, 400.0]), val=np.array([1e9, 5e8, 4e8]))
    ok_ok = filter_fill(s6, 0, 1, 1005.0, now2)[0] is True
    # 청산: +10% 목표 터치 → 목표가, 미터치 → 72h 봉 종가
    s4 = dict(ts=np.array([base, base + 3600, base + 7200], np.int64),
              o=np.array([100.0, 100.0, 100.0]), h=np.array([101.0, 111.0, 102.0]),
              l=np.array([99.0, 100.0, 100.0]), c=np.array([100.0, 110.5, 101.0]),
              v=np.array([1e3, 1e3, 1e3]), val=np.array([1e9, 1e9, 1e9]))
    ex = resolve_exit(s4, 1, 100.0, base, 0.10, datetime(2026, 12, 7, 23, 0, tzinfo=KST))
    ok_tp = (ex.get("reason") == "tp" and abs(ex["exit"] - 110.0) < 1e-9)
    # 손절 없음: -30% 봉이어도 손절 청산하지 않는다
    s5 = dict(ts=np.array([base, base + 3600, base + 7200], np.int64),
              o=np.array([100.0, 100.0, 100.0]), h=np.array([101.0, 101.0, 102.0]),
              l=np.array([99.0, 70.0, 100.0]), c=np.array([100.0, 72.0, 101.0]),
              v=np.array([1e3, 1e3, 1e3]), val=np.array([1e9, 1e9, 1e9]))
    ex5 = resolve_exit(s5, 1, 100.0, base, 0.10, datetime(2026, 12, 7, 23, 0, tzinfo=KST))
    ok_nosl = ex5.get("open") is True
    return dict(gap=ok_gap, lock=ok_lock, thin=ok_thin, accept=ok_ok, tp=ok_tp, no_stop=ok_nosl,
                pass_=all([ok_gap, ok_lock, ok_thin, ok_ok, ok_tp, ok_nosl]))


def _idx_guard_selftest():
    """지수 봉 결측 감시 검사(합성 봉 · 네트워크 0) — 2026-12-13 수리.

    · 정렬(지수·종목 봉 시각 일치) → OK
    · 마지막 지수 봉만 빠짐 → MISSING(lag=1) · hold_ts = 직전 종목봉
    · 지수 봉이 아예 없음 → EMPTY
    · 결측이 오래됨(>3h) → MISSING 이지만 hold_ts 없음(소급 진입 불가)
    · 끝에서 끝까지: 지수 봉 결측 상태로 커서를 붙잡아 두면, 지수 봉이 늦게 왔을 때
      그 봉의 급락 신호가 살아나고 — 커서를 넘겨 버린 경로(수리 전)에서는 같은 신호가 사라진다.
    """
    out = dict(pass_=False)
    try:
        KST_ = KST
        d0 = datetime(2026, 12, 10, 14, 0, tzinfo=KST_)      # 목요일 마지막 봉
        now0 = datetime(2026, 12, 10, 15, 40, tzinfo=KST_)   # 장 마감 뒤(확정 봉만)

        def prev_slot(dt):
            if dt.hour > 9:
                return dt - timedelta(hours=1)
            dd = dt.date() - timedelta(days=1)
            while dd.weekday() >= 5:
                dd -= timedelta(days=1)
            return datetime(dd.year, dd.month, dd.day, 14, 0, tzinfo=KST_)

        slots, dcur = [], d0
        while len(slots) < 400:
            if dcur.weekday() < 5 and 9 <= dcur.hour <= 14:
                slots.append(dcur)
            dcur = prev_slot(dcur)
        slots.reverse()
        n = len(slots)

        def bars_spike():
            ts = np.array([int(dt.timestamp()) for dt in slots], np.int64)
            last = n - 1
            return dict(ts=ts,
                        o=np.array([10000.0 if i == last else 9849.0 for i in range(n)], float),
                        h=np.array([12420.0 if i == last else 9996.0 for i in range(n)], float),
                        l=np.array([10010.0 if i == last else 9604.0 for i in range(n)], float),
                        c=np.array([12400.0 if i == last else 9800.0 for i in range(n)], float),
                        v=np.array([9000.0 if i == last else 8000.0 for i in range(n)], float),
                        val=np.array([12400.0 * 9000.0 if i == last else 9800.0 * 8000.0
                                      for i in range(n)], float))

        series = {"A.KS": bars_spike(), "B.KS": bars_spike(), "C.KS": bars_spike()}

        def idx_arr(dip=-0.04, upto=None):
            ts = np.array([int(dt.timestamp()) for dt in slots if upto is None or dt <= upto], np.int64)
            vals = np.array([2500.0] * len(ts), float)
            vals[-1] = 2500.0 * (1.0 + dip)
            return ts, vals

        ikeys_full, ivals_full = idx_arr()
        ih_ok = index_health(series, ikeys_full, now0)
        ih_miss = index_health(series, ikeys_full[:-1], now0)
        ih_empty = index_health(series, np.array([], np.int64), now0)
        # 결측이 오래된 경우(마지막 8봉 빠짐 · 7시간 뒤) → hold 없음
        ih_old = index_health(series, ikeys_full[:-8], now0 + timedelta(hours=7))

        # 끝에서 끝까지 — 같은 신호봉에 지수 봉이 늦게 도착
        led = new_ledger(now0)
        led["universe"] = ["A.KS", "B.KS", "C.KS"]
        led["names"] = {}
        led["detected_through_ts"] = int(slots[-2].timestamp())
        notes = []
        n_hold = detect(led, series, ikeys_full[:-1], ivals_full[:-1], now0, notes,
                        hold_ts=ih_miss.get("hold_ts"))
        held = led["detected_through_ts"]
        # 같은 봉을 커서 너머로 넘겼던(수리 전) 경로를 그대로 재현
        led_old = new_ledger(now0)
        led_old["universe"] = ["A.KS", "B.KS", "C.KS"]
        led_old["names"] = {}
        led_old["detected_through_ts"] = int(slots[-1].timestamp())
        n_lost = detect(led_old, series, ikeys_full, ivals_full, now0, [])
        # 지수 봉이 도착한 다음 회차 — 커서를 붙잡았으면 그 봉의 신호가 살아난다
        n_recover = detect(led, series, ikeys_full, ivals_full, now0, [], hold_ts=None)
        rules_hit = sorted({s["rule"] for s in led["signals"]})

        checks = dict(
            ok_status=(ih_ok["status"] == "OK" and ih_ok["lag_bars"] == 0),
            missing=(ih_miss["status"] == "MISSING" and ih_miss["lag_bars"] == 1
                     and ih_miss.get("first_missing_kst") == hhmm(int(slots[-1].timestamp()))),
            hold_ts=(ih_miss.get("hold_ts") == int(slots[-2].timestamp())),
            empty=(ih_empty["status"] == "EMPTY"),
            stale_no_hold=(ih_old["status"] == "MISSING" and ih_old.get("hold_ts") is None),
            detect_holds=(n_hold == 0 and held == int(slots[-2].timestamp())),
            old_path_loses_signal=(n_lost == 0),
            signal_recovers=(n_recover > 0 and "KR_INDEXDIP_RANGE" in rules_hit),
        )
        out.update(checks)
        out["detail"] = dict(ok=_idx_tag(ih_ok), miss=_idx_tag(ih_miss), empty=_idx_tag(ih_empty),
                             old=_idx_tag(ih_old),
                             n_hold=n_hold, held_kst=hhmm(held) if held else None,
                             n_lost=n_lost, n_recover=n_recover, rules=rules_hit)
        out["pass_"] = all(checks.values())
    except Exception as exc:
        out["error"] = "%s:%s" % (type(exc).__name__, str(exc)[:200])
        out["pass_"] = False
    return out


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=("tick", "selftest", "summary", "init"))
    ap.add_argument("--state", default=None)
    ap.add_argument("--verbose", action="store_true")
    a = ap.parse_args(argv)
    state_dir = a.state or str(Path(__file__).resolve().parents[1] / "state")
    Path(state_dir).mkdir(parents=True, exist_ok=True)
    if a.cmd == "tick":
        lock = state_paths(state_dir)["lock"]
        try:
            return cmd_tick(state_dir, a.verbose)
        except Exception:
            traceback.print_exc()
            return 2
        finally:
            try:
                if lock.read_text(encoding="utf-8").strip() == str(os.getpid()):
                    lock.unlink()
            except Exception:
                pass
    if a.cmd == "selftest":
        return cmd_selftest(state_dir)
    if a.cmd == "summary":
        return cmd_summary(state_dir)
    led = new_ledger(now_kst())
    atomic_json(state_paths(state_dir)["ledger"], led)
    print(json.dumps({k: led[k] for k in ("version", "base_last_ts", "detected_through_ts",
                                          "universe")} | {"n_universe": len(led["universe"])},
                     ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
