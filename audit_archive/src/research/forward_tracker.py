#!/usr/bin/env python3
"""Forward paper-trading tracker (전진 모의검증).

가동 트랙(2026-11-19 3순위 개편 후)
  · 대조군: US_GEN16, KR_S16, KR_VCP, UPBIT_GEN2, UPBIT_GEN3(알림 Off Shadow)
  · 신규 독립 Shadow: UP_ZVOL_GATE(업비트 거래대금 Z≥2.5 & 5분 +1%,
    일 10건 FIFO), US_WAVE_RANK(미국 ACCEL×동결 파형 템플릿 문턱, 일 5건)
  · 아카이브(기록만): UPBIT_S1, KR_S3, US_S3 — state/archive/로 옮긴 옛 장부,
    check.sh에서 호출하지 않는다.

Design constraints honoured here:
  * READ-ONLY on every baseline artifact: upbit_1m.db, kr_1m.db, us_1m.db,
    surge_patterns.json, portfolio.json, research/backtest_strategies.py.
    Only the track's own state file (forward_trades.json, and for the
    generation-16 track forward_trades_gen16.json) is written, by atomic
    replace. Tracks never share a state file.
  * No real orders, no external accounts.
  * Fast: designed to finish a check-time pass in well under 2 seconds.

Rules implemented (from the handoff brief):
  1. No backfill bias. On first run forward_started_at is stamped and each
     symbol's first observation is recorded. Only bars with
     bar_ts >= forward_started_at AND bar_ts inside the last 15 minutes are
     eligible to fire a signal. Historical bars are never replayed as signals.
  2. Signals mirror the baseline strategies in research/backtest_strategies.py.
       S3 (US/KR): ret_60m >= +3.0%, 10m pullback <= -0.5%, 2m rebound >= +0.6%,
                   vol_2m >= 2.5 x avg_vol_60m
       S1 (Upbit): vol_5m >= 3.0 x avg_vol_60m, ret_5m >= +0.5%,
                   >= 3 green candles in the last 5 bars
       GEN16 (US, surge_miner generation-16 winner rule): ATR60/price >= 0.60%,
                   60m turnover >= the previous 60m (and >= $1,000,000), and the
                   market's 60m median return <= -0.38% (reverse-dip buy).
                   Exit +5.0% / -3.0% / 60-minute hold.
       GEN2 (Upbit, 2세대 후보): ret_60m <= -2.0%, 60m turnover 1천만~1억원.
                   Exit 120-minute time exit only.
       GEN3 (Upbit, 3세대 후보 research/strategy_lab_gen3_report.md §3.1/UP_MR120):
                   intraday_pos <= 0.15 (KST 00:00부터의 누적 고가/저가 기준),
                   ret_60m <= -1.5% (같은 KST 일자 안의 60분 전 종가),
                   60m turnover >= 10,000,000원. Exit 120-minute time exit only,
                   roundtrip cost 0.20%.
  3. Delayed, costed entry. The entry is never the signal bar's close: it fills
     at the OPEN of the first bar that starts at/after signal_confirmed_at,
     i.e. after the 5-minute check delay. Conservative cost is applied per side
     (fee + slippage, plus KR transaction tax on exit).
  4. Conservative settlement. Trades are held 30 minutes of wall-clock time
     from entry_ts (not 30 bars). Inside every bar the stop-loss is tested
     BEFORE the take-profit. A trade that neither hits SL nor TP closes at the
     last available price at/before entry_ts + 30m.
  5. Hot-first scan order. A full sweep of 1,700-3,200 symbols does not always
     finish inside the 2-second check budget, so the symbols most likely to
     fire are walked first: open/pending trades, then the biggest 15-minute
     movers and turnover from the candle DB (one read-only GROUP BY), then the
     symbols the collector touched most recently, then fresh entries in
     surge_patterns.json. Only after that does the old rotating cursor continue
     over the rest of the universe, so nothing is permanently starved.

The US_GEN16 market median is rebuilt from the candle DB on every pass (one
read-only scan of the last 135 minutes, forward-filled exactly like
surge_miner.market_regime) for the same 15-minute signal window, and the
result is cached per minute in the track's state so a run that runs out of
budget still uses the values it already computed.

Usage (inside a scheduled action's check.sh):
    python3 research/forward_tracker.py --track UPBIT_S1 \
        --state-dir scheduled-actions/📈-업비트-모의투자-분석/state
    python3 research/forward_tracker.py --track US_GEN16 \
        --state-dir scheduled-actions/🇺🇸-미국주식-패턴-분석/state --max-runtime 3

Verification helpers:
    --self-test                       synthetic unit checks, no DB touched
    --dry-run                         evaluate but do not write state
    --replay-start/--replay-end       walk historical clock in --step-min steps
"""

import argparse
import bisect
import json
import math
import os
import sqlite3
import sys
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path

KST = timezone(timedelta(hours=9))

try:  # US regular-session detection
    from zoneinfo import ZoneInfo

    ET = ZoneInfo("America/New_York")
except Exception:  # pragma: no cover - very old python
    ET = None

STATE_VERSION = 1
STATE_FILE = "forward_trades.json"     # per-track override lives in TRACKS

SIGNAL_WINDOW_SEC = 900          # only the last 15 minutes are signal-eligible
COOLDOWN_SEC = 1800              # 30-minute per-symbol cooldown (baseline parity)
HOLD_SEC = 1800                  # 30-minute hold, wall clock
SL_PCT = 2.0                     # stop-loss, from net entry
TP_PCT = 5.0                     # take-profit, from net entry
PENDING_MAX_SEC = 900            # give up on an unfilled signal after 15 min
LOOKBACK_MAX_SEC = 3900          # 60-bar lookback must really span <= 65 min
MAX_NEW_SIGNALS_PER_RUN = 6
DEFAULT_MAX_RUNTIME_SEC = 2.0    # soft budget for one check-time pass
CLOSED_KEEP = 600                # closed trades retained for inspection
# PATCH(82차 트랙B #1): 절단으로 사라지는 확정 거래를 **버리지 않고** append-only 원장에 남기고,
#   stats 에 "버려진 확정 건수·합계"를 명시한다. 그러면 stats(lifetime) ↔ records(600건 창)
#   두 범위가 항등식으로 닫힌다(2026-11-24 04시 보고의 −19건/+14.975%p 괴리 원인).
#   아카이브 레코드는 **고유 ID(trade id)** 로 영구 보존되며, 재시작 시 중복 기록을 막는다.
CLOSED_ARCHIVE_FILE = "forward_trades_closed_archive.jsonl"
ARCHIVE_DIR = None               # main() 이 --state-dir 로 설정(테스트에서는 임시 폴더)
CHECK_ELAPSED_LIMIT = 48.0       # skip when check.sh is already this slow

# 실시간 신호 원장(knowledge.db) — research/knowledge_ledger.py
#   신호 1건을 eval_label='verified_live' 또는 'delayed_observation'으로 append한다
#   (P0-1: first_received_exact=True + 수신 지연 ≤ LIVE_MAX_LAG_SEC 일 때만 verified_live).
#   이 기록은 트랙 장부(JSON)와 별개이며, 실패·시간초과는 트랙 동작에 영향을 주지 않는다.
#   P1-5: 성공/실패 카운터·실패 원인·미적재 큐(state/pending_ledger.jsonl)를
#   state/ledger_health.json 에 남겨 누락을 은폐하지 않는다.
LEDGER_ENABLED = True            # main()에서 --no-ledger/--dry-run/replay 시 끈다
LEDGER_TIMEOUT = 0.4             # 초 — check 예산(60s) 보호
LEDGER_DB = Path(__file__).resolve().parent / "knowledge.db"
LEDGER_HEALTH_FILE = "ledger_health.json"
LEDGER_PENDING_FILE = "pending_ledger.jsonl"
LEDGER_MAX_LAG_SEC = 360         # knowledge_ledger.LIVE_MAX_LAG_SEC와 같은 값(5분 주기+60s)
LEDGER_PENDING_MAX = 500         # 큐 상한(넘으면 오래된 것부터 **버리지 않고** state/archive/에 옮긴다)
LEDGER_RETRY_PER_RUN = 4         # 실행 1회에 재처리할 최대 건수(예산 보호)
LEDGER_RETRY_TIMEOUT = 0.25      # 재처리 1건당 예산
LEDGER_WARN_AFTER = 3            # 연속 실패 경고 임계

# US_WAVE_RANK 동결 템플릿(P0-2: 2026-11-19 수리된 패널로 다시 동결한 v2, build_wave_template_us.py)
#   v1(오염 패널 시절 동결본)은 research/wave_template_us_v1.json에 보존하고 비교에만 쓴다.
WAVE_TEMPLATE_PATH = Path(__file__).resolve().parent / "wave_template_us_v2.json"
WAVE_TEMPLATE_V1_PATH = Path(__file__).resolve().parent / "wave_template_us_v1.json"
_WAVE_TPL = None                 # module cache: {"f":[[...]], "s":[[...]], ...} 정규화 포함

# Market-direction (regime) rebuild for the generation-16 US rule. The numbers
# mirror research/surge_miner.py so a forward signal means the same thing as a
# backtested one: population = symbols with 60m turnover >= 10% of the market's
# min_turnover, forward-filled closes with at most 60 minutes of staleness, and
# at least 20 valid symbols per minute.
REGIME_WINDOW_MIN = 15           # the same span as SIGNAL_WINDOW_SEC
REGIME_LOOKBACK_MIN = 135        # t-60 close + signal window + 60m fill allowance
REGIME_MIN_SYMS = 20             # surge_miner REG_MIN_SYMS
REGIME_TURN_FRAC = 0.10          # surge_miner REG_TURN_FRAC
REGIME_MAX_SEC = 1.2             # hard cap on the extra scan (check budget)
REGIME_KEEP_MIN = 720            # minutes of med60 kept in the state file

# Hot-symbol priority scan (see detect_signals / hot_symbols)
HOT_WINDOW_SEC = 900             # "now" window: last 15 minutes
HOT_RANGE60_SEC = 3600           # the strategies look 60 bars back, so rank there too
HOT_RANGE15_N = 30               # top-N by 15-minute high/low span
HOT_RANGE60_N = 70               # top-N by 60-minute high/low span (S3 prerequisite)
HOT_TURNOVER_N = 30              # top-N by 15-minute turnover
HOT_FETCH_LIMIT = 15             # symbols the collector updated most recently
HOT_SURGE_SEC = 3600             # surge_patterns.json entries this fresh
HOT_LIMIT = 130                  # hard cap on the priority vector
HOT_GRACE_SEC = 0.8              # hot symbols may overrun the soft budget a little

DAY_SEED_CHUNK_SEC = 900           # 66차 트랙A: 당일 고/저 시드를 15분 창으로 나눠 집계한다
DAY_SEED_FIRST_CHUNK_BUDGET = 2.4  # 콜드 캐시 첫 창 상한(실측 종목별 seek 콜드 1.85~2.18초)
DAY_SEED_CHUNK_BUDGET = 0.8        # 이후 창 상한(같은 종목 페이지가 이미 캐시에 있다)
DAY_SEED_TOTAL_BUDGET = 3.0        # 한 회차가 시드에 쓰는 총 상한 — 스캔 예산을 다 먹지 않게
HOT_LIST_MAX_AGE_SEC = 1200      # check.sh's real-time hot list is used when this fresh
HOT_QUERY_MAX_SEC = 1.5          # hard cap on the ranking scan (it is a full table pass)
HOT_QUERY_SHARE = 0.45           # ... and never more than this share of what is left

TRACKS = {
    "UPBIT_GEN2": {
        # 낙폭 되돌림 매수(업비트 2세대 후보). 장부는 forward_trades_gen2.json 으로 분리.
        "track": "UPBIT_GEN2",
        "db": "upbit_1m.db",
        "sym_col": "market",
        "ts_text": True,
        "has_trade_price": True,
        "strategy": "GEN2",
        "fee_entry": 0.0005,      # 업비트 수수료 0.05%/편도
        "fee_exit": 0.0005,
        "tax_exit": 0.0,
        "slip": 0.0005,           # 편도 0.05% → 왕복 0.20% (백테스트 0.10%보다 보수적)
        "liquidity_min": 1e7,     # 60분 거래대금 1천만원 이상
        "liquidity_mode": "trade_price",
        "session": "24h",
        "state_file": "forward_trades_gen2.json",
        "ledger_market": "UP",
        "sl_pct": 50.0,           # 시간 청산만(익절·손절 미사용)
        "tp_pct": 50.0,
        "hold_sec": 7200,         # 120분 고정
        "min_bars": 65,
        "history_sec": 4000,
        "drop_pct": -2.0,
        "turnover_min": 1e7,
        "turnover_max": 1e8,
    },
    "UPBIT_GEN3": {
        # 3세대 후보 UP_MR120 (research/strategy_lab_gen3_report.md §3.1).
        # 장부는 forward_trades_gen3.json 으로 완전 분리. 조건·비용·청산은 랩/독립검증
        # (verify_gen3.py UP_MR120)과 100% 같은 정의를 쓴다:
        #   pos≤0.15 (KST 00:00부터 누적 고/저) & ret60≤−1.5% (같은 KST 일자) &
        #   60분 거래대금 ≥1,000만원  → 120분 고정청산, 종목별 30분 쿨다운, 왕복 0.20%
        "track": "UPBIT_GEN3",
        "db": "upbit_1m.db",
        "sym_col": "market",
        "ts_text": True,
        "has_trade_price": True,
        "strategy": "GEN3",
        "fee_entry": 0.0005,      # 업비트 수수료 0.05%/편도
        "fee_exit": 0.0005,
        "tax_exit": 0.0,
        "slip": 0.0005,           # 편도 0.05% → 왕복 0.20% (백테스트 비용과 동일)
        "liquidity_min": 0.0,     # 유동성 게이트는 eval_upbit_gen3 안에서 랩과 동일하게 판정
        "liquidity_mode": "trade_price",
        "session": "24h",
        "state_file": "forward_trades_gen3.json",
        "ledger_market": "UP",
        "sl_pct": 50.0,           # 시간 청산만(익절·손절 미사용, UPBIT_GEN2와 동일)
        "tp_pct": 50.0,
        "hold_sec": 7200,         # 120분 고정
        "min_bars": 2,            # 조회 구간이 짧아도 평가기가 60분 확보 여부를 직접 판정
        "scan_min_idx": 2,        # 봉 인덱스 대신 시간 기준으로 검사하는 규칙
        "history_sec": 4200,      # 신호봉보다 60분 앞 종가까지 필요한 봉
        "pos_max": 0.15,          # 당일 레인지 하단 15% 이내
        "ret60_max": -1.5,        # 60분 수익률 ≤ -1.5%
        "turnover_min": 1e7,      # 60분 거래대금 ≥ 1,000만원
        "day_seed": True,         # 당일 고/저를 KST 자정부터 시드로 받아 pos 계산
        # 2026-11-30 P122(D4): 왕복비용을 **실측**으로. 판단 시각에 실제로 받아 둔 호가 버킷의
        #   스프레드 + 수수료 0.10%. 마이크로 원장이 없는 구간은 실측 중앙값 0.4782% 로 표기한다.
        #   (기존 0.20%는 실측의 1/3이었다 — 감사 D4.) 슬리피지·청산 규칙·진입 규칙은 그대로다.
        "cost_mode": "measured",
        "cost_benchmark_pct": 0.4782,   # P110 실측 동결값(수수료 0.10% + 스프레드 0.3782%)
    },
    "UPBIT_S1": {
        "track": "UPBIT_S1",
        "db": "upbit_1m.db",
        "sym_col": "market",
        "ts_text": True,          # ts_utc stored as 'YYYY-MM-DDTHH:MM:SS' (UTC)
        "has_trade_price": True,
        "strategy": "S1",
        "fee_entry": 0.0005,
        "fee_exit": 0.0005,
        "tax_exit": 0.0,
        "slip": 0.0010,
        "liquidity_min": 5e7,     # KRW turnover over the last 60 bars
        "liquidity_mode": "trade_price",
        "session": "24h",
        "state_file": "forward_trades.json",
        "ledger_market": "UP",
        "sl_pct": 2.0,
        "tp_pct": 5.0,
        "hold_sec": 1800,
    },
    "KR_S3": {
        "track": "KR_S3",
        "db": "kr_1m.db",
        "sym_col": "symbol",
        "ts_text": False,
        "has_trade_price": False,
        "strategy": "S3",
        "fee_entry": 0.00015,
        "fee_exit": 0.00015,
        "tax_exit": 0.0018,
        "slip": 0.0010,
        "liquidity_min": 5e7,     # KRW turnover over the last 60 bars
        "liquidity_mode": "price_volume",
        "session": "kr",
        "state_file": "forward_trades.json",
        "ledger_market": "KR",
        "sl_pct": 2.0,
        "tp_pct": 5.0,
        "hold_sec": 1800,
    },
    "US_S3": {
        "track": "US_S3",
        "db": "us_1m.db",
        "sym_col": "symbol",
        "ts_text": False,
        "has_trade_price": False,
        "strategy": "S3",
        "fee_entry": 0.0,
        "fee_exit": 0.0,
        "tax_exit": 0.0,
        "slip": 0.0010,
        "liquidity_min": 1e5,     # USD turnover over the last 60 bars
        "liquidity_mode": "price_volume",
        "session": "us",
        "state_file": "forward_trades.json",
        "ledger_market": "US",
        "sl_pct": 2.0,
        "tp_pct": 5.0,
        "hold_sec": 1800,
    },
    # ── 2026-11-19 3순위: 신규 독립 Shadow 트랙 ──────────────────────────
    "UP_ZVOL_GATE": {
        # 업비트 거래대금 Z 게이트 (online_evaluator.py `ZVOL2.5`와 같은 정의).
        #   거래대금 5분 Z ≥ 2.5 & 5분 수익률 ≥ +1% & 60분 거래대금 ≥ 10억원 & 가격 ≥ 10원
        #   → 다음 봉 시가 진입, 종목당 30분 쿨다운, 하루 10건 FIFO, +5%/-3%/60분.
        "track": "UP_ZVOL_GATE",
        "db": "upbit_1m.db",
        "sym_col": "market",
        "ts_text": True,
        "has_trade_price": True,
        "strategy": "ZVOL",
        "fee_entry": 0.0005,      # 업비트 수수료 0.05%/편도
        "fee_exit": 0.0005,
        "tax_exit": 0.0,
        "slip": 0.0010,           # 편도 0.10% → 왕복 0.30%(연구 가정 0.20%보다 보수적)
        "liquidity_min": 0.0,     # 유동성 게이트는 eval_upbit_zvol 안에서 랩과 동일하게 판정
        "liquidity_mode": "trade_price",
        "session": "24h",
        "state_file": "forward_trades_zvol.json",
        "sl_pct": 3.0,
        "tp_pct": 5.0,
        "hold_sec": 3600,
        "min_bars": 70,
        "history_sec": 4200,
        "z_vol_min": 2.5,
        "ret5_min": 1.0,
        "price_floor": 10.0,
        "tv_floor": 1e9,
        "max_per_day": 10,
        "ledger_rule": "ZVOL2.5",
        "ledger_market": "UP",
    },
    "US_WAVE_RANK": {
        # 미국 ACCEL×WAVE — 동결 템플릿 문턱(v2: 수리 패널 재동결, 2026-11-19 08:35).
        #   ACCEL(5분 +2% & 직전 15분 대비 2배 가속) & 정규장 & 60분 $100k↑ 위에서
        #   파형 유사도 점수(IS 템플릿 k=5) ≥ 동결 문턱 → 하루 5건 예산, 다음 봉 시가,
        #   종목당 30분 쿨다운, +5%/-3%/60분. 템플릿은 재학습하지 않는다.
        "track": "US_WAVE_RANK",
        "db": "us_1m.db",
        "sym_col": "symbol",
        "ts_text": False,
        "has_trade_price": False,
        "strategy": "WAVE",
        "fee_entry": 0.0,
        "fee_exit": 0.0,
        "tax_exit": 0.0,
        "slip": 0.0010,
        "liquidity_min": 0.0,     # 랩과 같이 eval 안에서 60분 거래대금 $100k를 판정
        "liquidity_mode": "price_volume",
        "session": "us",
        "session_gate": True,     # 연구 규칙이 정규장만 후보로 둔다
        "state_file": "forward_trades_wave.json",
        "sl_pct": 3.0,
        "tp_pct": 5.0,
        "hold_sec": 3600,
        "min_bars": 70,
        "history_sec": 4200,
        "r5_min": 2.0,
        "accel_ratio": 2.0,
        "price_floor": 1.0,
        "tv_floor": 1e5,
        "max_per_day": 5,
        "wave_threshold": "threshold_b5",
        "day_open_seed": True,
        # 30차 P1-C: 신호 판단 시점의 데이터 지연 상한(사전 동결). US_WAVE_RANK 실측 지연 466초 사례가
        # '사전포착'이 아니라 '늦은 관측'이었음을 제도로 막는다. 초과하면 신호 대신 expired 로 남긴다.
        "stale_max_sec": 420,
        "ledger_rule": "ACCELxWAVE",
        "ledger_market": "US",
    },
    # surge_miner generation-16 US winner rule (research/surge_miner_gen16_report.md).
    # Separate state file so the US_S3 ledger is never touched by this track.
    "US_GEN16": {
        "track": "US_GEN16",
        "db": "us_1m.db",
        "sym_col": "symbol",
        "ts_text": False,
        "has_trade_price": False,
        "strategy": "GEN16",
        "fee_entry": 0.0,
        "fee_exit": 0.0,
        "tax_exit": 0.0,
        "slip": 0.0010,           # 편도 0.10% (왕복 0.20%, surge_miner US와 동일)
        "liquidity_min": 1e6,     # USD turnover over the last 60 bars (surge_miner US)
        "liquidity_mode": "price_volume",
        "session": "us",
        "state_file": "forward_trades_gen16.json",
        "sl_pct": 3.0,            # 손절 -3.0%
        "tp_pct": 5.0,            # 익절 +5.0%
        "hold_sec": 3600,         # 최대 보유 60분
        "min_bars": 120,          # ATR60(60) + 직전 60분 거래대금 비교(60)
        "history_sec": 7800,      # 신호봉보다 최대 130분 앞까지 필요한 봉
        "atr_min_pct": 0.60,      # ATR60/가격 >= 0.60%
        "tacc_min": 1.0,          # 최근 60분 거래대금 >= 직전 60분
        "turnover_min": 1e6,      # 최소 60분 거래대금 $1,000,000
        "med60_max": -0.38,       # 시장 60분 중앙 수익률 <= -0.38%
        "regime": True,           # 시장 방향(med60) 재계산 필요
        "stale_max_sec": 420,     # 30차 P1-C: 판단 시점 지연 상한(사전 동결, 관측 중 변경 금지)
        "ledger_market": "US",
    },
}


# ---------------------------------------------------------------- small utils

def iso(ts):
    """Epoch seconds -> KST ISO string (second precision)."""
    return datetime.fromtimestamp(ts, KST).strftime("%Y-%m-%dT%H:%M:%S")


def ceil_minute(ts):
    """Smallest minute boundary >= ts."""
    return int(-(-int(ts) // 60)) * 60


def parse_dt(text):
    """Parse 'YYYY-MM-DDTHH:MM:SS' (KST when naive) into epoch seconds."""
    s = str(text).strip()
    if s.endswith("Z"):
        s = s[:-1]
    dt = datetime.fromisoformat(s)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=KST)
    return int(dt.timestamp())


def parse_utc(text):
    """Parse a UTC 'YYYY-MM-DDTHH:MM:SS' column value into epoch seconds."""
    s = str(text).strip()
    if s.endswith("Z"):
        s = s[:-1]
    dt = datetime.fromisoformat(s)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp())


def now_kst():
    return datetime.now(KST).replace(microsecond=0)


def kst_midnight(ts):
    """Epoch seconds -> the epoch of KST midnight of that bar's date."""
    dt = datetime.fromtimestamp(int(ts), KST)
    return int(dt.replace(hour=0, minute=0, second=0, microsecond=0).timestamp())


def load_json(path, default):
    try:
        if path.exists():
            return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        pass
    return default


def save_json_atomic(path, data):
    """Atomic replace inside the same directory (never leaves a partial file)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(data, fh, ensure_ascii=False, indent=1)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)


# ───────────────────────── 2026-12-01 장부 초기화 사고(P0) 재발 방지 가드 ──────────
# 사고: 2026-11-30 18:17:54 회차가 state 파일을 '없는 파일'로 보고 빈 장부를 새로 써서
#   2,464청산·−1,131.2412%p 가 0이 됐다. 코드에는 삭제 경로가 없었고(== --reset 미호출),
#   공유 state 마운트에서 디렉터리 엔트리가 일시적으로 사라진 것이 방아쇠였다.
#   그래서 ① "파일이 없다"를 "신규 트랙"과 구분하지 않던 load_state 를 고치고
#   ② 저장 직전에 기존 장부와 비교해 급감·시작시각 리셋을 막고
#   ③ 매 저장 전 정상본을 `.lastgood` 로 남겨, 파일이 사라져도 5분 전 상태로 스스로 돌아온다.
GUARD_LOG_FILE = "ledger_guard.jsonl"
GUARD_MIN_CLOSED = 10           # 이만큼 쌓인 장부는 0건/급감 저장을 --reset 없이 막는다
GUARD_BACKUP_KEEP = 5


def lastgood_path(path):
    """직전 정상본 경로: forward_trades_gen3.json → forward_trades_gen3.lastgood.json"""
    path = Path(path)
    return path.with_name(path.stem + ".lastgood.json")


def _guard_log(state_dir, rec):
    """가드 판정을 append-only 로 남긴다(경보·사후 추적용). 실패해도 트랙을 막지 않는다."""
    try:
        base = Path(state_dir) if state_dir else Path(".")
        base.mkdir(parents=True, exist_ok=True)
        with open(base / GUARD_LOG_FILE, "a", encoding="utf-8") as fh:
            rec = dict(rec)
            rec.setdefault("at", iso(time.time()))
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
            fh.flush()
            try:
                os.fsync(fh.fileno())
            except OSError:
                pass
    except OSError:
        pass


def read_state_file(path, track=None, tries=4, delay=0.2):
    """장부를 읽는다. → (state|None, 이유)

    마운트 캐시 문제로 방금 쓴 파일이 잠깐 안 보이는 경우가 있어 몇 번 재시도한다.
    ⇒ 호출자는 'missing'(진짜 없음)과 그 밖의 이유(읽기/파싱/트랙불일치)를 구분해야 한다:
      · missing 이면 기존에 없던 파일이므로 새로 쓰는 것이 손실은 아니다(단 .lastgood 확인).
      · 그 밖의 이유면 **내용을 모르는 채 덮어쓰지 않는다**(지우면 되돌릴 수 없다).
    """
    path = Path(path)
    why = "missing"
    for i in range(max(1, int(tries))):
        try:
            if path.exists():
                state = json.loads(path.read_text(encoding="utf-8"))
                if not isinstance(state, dict):
                    why = "not_dict"
                elif track and state.get("track") != track:
                    why = "track_mismatch(%s)" % state.get("track")
                else:
                    return state, None
            else:
                why = "missing"
        except OSError as exc:
            why = "io:%s" % str(exc)[:120]
        except ValueError as exc:
            why = "parse:%s" % str(exc)[:120]
        if i + 1 < tries:
            time.sleep(delay)
    return None, why


def ledger_key(state):
    st = (state or {}).get("stats") or {}
    return {
        "track": (state or {}).get("track"),
        "forward_started_at": (state or {}).get("forward_started_at"),
        "n_closed": int(st.get("n_closed") or 0),
        "sum_pnl_pct": float(st.get("sum_pnl_pct") or 0.0),
        "signals": int(st.get("signals_detected") or 0),
        "records": len((state or {}).get("closed") or []),
        "open": len((state or {}).get("open") or []),
    }


def save_allowed(prev, state, allow_reset=False, allow_shrink=False):
    """저장 직전 판정 → (ok, verdict). prev=None 은 '디스크에 없다'는 뜻."""
    if allow_reset:
        return True, "reset_requested"
    if prev is None:
        return True, "no_previous_file"
    pk, nk = ledger_key(prev), ledger_key(state)
    if nk["track"] and pk["track"] and nk["track"] != pk["track"]:
        return False, "track_changed(%s->%s)" % (pk["track"], nk["track"])
    if not allow_shrink:
        if pk["n_closed"] >= GUARD_MIN_CLOSED and nk["n_closed"] == 0:
            return False, "closed_zeroed(%d->0)" % pk["n_closed"]
        if nk["n_closed"] < pk["n_closed"]:
            return False, "closed_shrank(%d->%d)" % (pk["n_closed"], nk["n_closed"])
        if (pk["n_closed"] >= GUARD_MIN_CLOSED and pk["forward_started_at"]
                and nk["forward_started_at"]
                and str(nk["forward_started_at"]) > str(pk["forward_started_at"])):
            return False, "forward_started_at_reset(%s->%s)" % (
                pk["forward_started_at"], nk["forward_started_at"])
    return True, "ok"


def history_evidence(state_dir, track, stem=None):
    """'이 트랙은 원래부터 있던 트랙'이라는 흔적을 찾는다 — 빈 장부로 새로 시작하면 안 되는 근거.

    상태 파일이 사라졌고 `.lastgood` 도 없을 때, **같은 장부의** 백업본·가드백업·corrupt 사본이나
    절단 아카이브의 이 트랙 행이 있으면 '신규 트랙'이 아니다. 그런데도 0건으로 저장하려 하면
    막고 사람이 보게 한다(다른 트랙의 백업은 근거로 세지 않는다).
    """
    out = []
    d = Path(state_dir) if state_dir else Path(".")
    if stem:
        for pat in ("%s.*bak*" % stem, "%s.guard-backup-*.json" % stem,
                    "%s.corrupt-*.json" % stem):
            try:
                for p in d.glob(pat):
                    out.append(p.name)
                    break
            except OSError:
                pass
    arch = _archive_path()
    try:
        if arch.exists():
            with open(arch, encoding="utf-8") as fh:
                for line in fh:
                    try:
                        if json.loads(line).get("track") == track:
                            out.append("archive:%s" % arch.name)
                            break
                    except ValueError:
                        continue
    except OSError:
        pass
    return out


def _guard_backup(path):
    """차단된 저장 직전의 디스크 상태를 따로 남긴다(증거·수동 복구용). 최근 몇 개만 유지."""
    path = Path(path)
    try:
        stamp = datetime.now(KST).strftime("%Y%m%dT%H%M%S")
        dst = path.with_name("%s.guard-backup-%s.json" % (path.stem, stamp))
        with open(path, "rb") as src, open(dst, "wb") as out:
            out.write(src.read())
        olds = sorted(path.parent.glob("%s.guard-backup-*.json" % path.stem))
        for old in olds[:-GUARD_BACKUP_KEEP]:
            try:
                old.unlink()
            except OSError:
                pass
        return dst.name
    except OSError:
        return None


def guarded_save(path, state, allow_reset=False, allow_shrink=False):
    """가드 통과 시에만 장부를 쓴다 → (ok, verdict)

    순서: ① 기존 파일 읽기(재시도) ② 내용을 모르면 덮어쓰지 않음 ③ 급감·시작시각 리셋 차단
          ④ 정상본을 .lastgood 으로 보존 ⑤ 원자적 저장 ⑥ 다시 읽어 n_closed 일치 확인
          ⑦ 확인 실패 시 직전 정상본으로 되돌린다.
    """
    path = Path(path)
    state_dir = path.parent
    newk = ledger_key(state)
    prev, why = read_state_file(path, state.get("track"))
    if prev is None and why != "missing":
        _guard_log(state_dir, {"event": "save_blocked", "why": "prev_unreadable:%s" % why,
                               "file": path.name, "new": newk})
        print("forward_tracker: ledger save blocked — existing state unreadable (%s). "
              "기존 파일을 보존했다." % why, file=sys.stderr)
        return False, "prev_unreadable:%s" % why
    if prev is None and newk["n_closed"] == 0 and not allow_reset:
        ev = history_evidence(state_dir, state.get("track"), path.stem)
        if ev:
            _guard_log(state_dir, {"event": "save_blocked",
                                   "why": "fresh_start_over_existing_history",
                                   "file": path.name, "evidence": ev[:6], "new": newk})
            print("forward_tracker: ledger save BLOCKED (빈 장부로 새로 시작하려 했지만 "
                  "과거 흔적이 있다: %s) — 정말 처음부터면 --reset." % ", ".join(ev[:3]),
                  file=sys.stderr)
            return False, "fresh_start_over_existing_history"
    ok, verdict = save_allowed(prev, state, allow_reset=allow_reset,
                               allow_shrink=allow_shrink)
    if not ok:
        backup = _guard_backup(path)
        _guard_log(state_dir, {"event": "save_blocked", "why": verdict, "file": path.name,
                               "prev": ledger_key(prev), "new": newk, "backup": backup})
        print("forward_tracker: ledger save BLOCKED (%s) — 기존 장부를 유지했다. "
              "정말 초기화하려면 --reset, 의도적 축소는 --allow-shrink." % verdict,
              file=sys.stderr)
        return False, verdict
    if prev is not None:
        try:
            with open(path, "rb") as src, open(lastgood_path(path), "wb") as out:
                out.write(src.read())
        except OSError:
            pass
    try:
        save_json_atomic(path, state)
    except OSError as exc:
        print("forward_tracker: cannot save state: %s" % exc, file=sys.stderr)
        return False, "write_failed:%s" % str(exc)[:120]
    back, why2 = read_state_file(path, state.get("track"), tries=3)
    got = ledger_key(back)["n_closed"] if back is not None else None
    if got != newk["n_closed"]:
        _guard_log(state_dir, {"event": "verify_failed", "why": why2, "file": path.name,
                               "expected": newk["n_closed"], "read_back": got})
        if prev is not None and ledger_key(prev)["n_closed"]:
            try:
                save_json_atomic(path, prev)      # 직전 정상본으로 되돌린다
            except OSError:
                pass
        print("forward_tracker: ledger read-back mismatch (expected %s, got %s, %s)" % (
            newk["n_closed"], got, why2), file=sys.stderr)
        return False, "verify_failed"
    if verdict not in ("ok", "no_previous_file"):
        _guard_log(state_dir, {"event": "save_ok", "why": verdict, "file": path.name,
                               "new": newk})
    return True, verdict


# ------------------------------------------------------------------ candle db

class CandleDB:
    """Read-only access to one pipeline's 1-minute candle SQLite file."""

    def __init__(self, path, cfg, state_dir=None):
        self.path = Path(path)
        self.sym_col = cfg["sym_col"]
        self.ts_text = cfg["ts_text"]
        self.has_trade_price = cfg["has_trade_price"]
        # P0-4: 활성 WAL DB 는 -shm/체크포인트 경합으로 mode=ro 가 실패할 수 있다.
        # 재시도 → (그래도 실패하면) 바이트 사본으로 읽는다. immutable=1 우회는 쓰지 않는다.
        import safe_ro
        snap = (Path(state_dir) / "db_snapshots") if state_dir else (self.path.parent / ".snapshots")
        health = (Path(state_dir) / "db_read_health.json") if state_dir else None
        self.conn, self.open_info = safe_ro.open_ro(
            self.path, timeout=3.0, snap_dir=snap, health_path=health,
            label=self.path.stem)
        self.conn.execute("PRAGMA query_only=1")
        cols = ["ts_utc", "open", "high", "low", "close", "volume"]
        if self.has_trade_price:
            cols.append("trade_price")
        self._cols = ", ".join(cols)

    def close(self):
        try:
            self.conn.close()
        except Exception:
            pass

    def symbols(self):
        """Cheap symbol universe: fetch_log is one row per symbol."""
        try:
            rows = self.conn.execute(
                "SELECT %s FROM fetch_log" % self.sym_col
            ).fetchall()
            out = [r[0] for r in rows if r and r[0]]
            if out:
                return sorted(set(out))
        except sqlite3.Error:
            pass
        # Fallback: distinct from the candle table itself.
        try:
            rows = self.conn.execute(
                "SELECT DISTINCT %s FROM candles_1m" % self.sym_col
            ).fetchall()
            return sorted({r[0] for r in rows if r and r[0]})
        except sqlite3.Error:
            return []

    def _since_text(self, since_epoch):
        return datetime.fromtimestamp(since_epoch, timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%S"
        )

    def bars(self, sym, since_epoch):
        """Bars with ts >= since_epoch, ascending. Tuple: (ts, o, h, l, c, v, tp)."""
        since = self._since_text(since_epoch) if self.ts_text else int(since_epoch)
        sql = (
            "SELECT %s FROM candles_1m WHERE %s = ? AND ts_utc >= ? ORDER BY ts_utc"
            % (self._cols, self.sym_col)
        )
        out = []
        for row in self.conn.execute(sql, (sym, since)):
            if self.ts_text:
                try:
                    ts = parse_utc(row[0])
                except Exception:
                    continue
                vals = row[1:]
            else:
                ts = int(row[0])
                vals = row[1:]
            o, h, l, c, v = (float(vals[0]), float(vals[1]), float(vals[2]),
                             float(vals[3]), float(vals[4]))
            tp = float(vals[5]) if self.has_trade_price and len(vals) > 5 else None
            if c <= 0 or o <= 0:
                continue
            out.append((ts, o, h, l, c, v, tp))
        return out

    def _ts_value(self, epoch):
        """Bind value for the ts_utc column (text UTC for Upbit, epoch elsewhere)."""
        if self.ts_text:
            return datetime.fromtimestamp(int(epoch), timezone.utc).strftime(
                "%Y-%m-%dT%H:%M:%S"
            )
        return int(epoch)

    def turnover_sql(self, legacy_trade_price_mult=False):
        """한 봉의 거래대금 SQL 식.

        업비트 `candles_1m.trade_price`는 이름과 달리 **그 분의 누적 거래대금(KRW)**이다
        (수집기가 `candle_acc_trade_price`를 넣는다). 그래서 거래대금은 그 열을 그대로
        더해야 하고, `trade_price*volume`은 가격처럼 다시 거래량을 곱하는 오용이 된다
        (GPT 13차 P1-6). `legacy_trade_price_mult=True`는 그 옛 식을 재현해 수정 전후
        영향(순위 변화)을 재는 감사용이다 — 운영 경로는 절대 쓰지 않는다.
        """
        if self.has_trade_price:
            return "trade_price*volume" if legacy_trade_price_mult else "trade_price"
        return "close*volume"

    def hot_movers(self, now_ep, limit15=HOT_RANGE15_N, limit60=HOT_RANGE60_N,
                   limit_turn=HOT_TURNOVER_N, max_sec=HOT_QUERY_MAX_SEC,
                   legacy_trade_price_mult=False):
        """One read-only GROUP BY over the last hour, ranked three ways.

        Returns {"range15": [...], "range60": [...], "turnover": [...]}, each
        item (symbol, metric, turnover, bars). The 60-minute high/low span is the
        strongest cheap proxy for the S1/S3 prerequisite ("already up a few
        percent in the last hour"); the 15-minute span and turnover catch what is
        moving right now. Everything comes from a single table pass, because a
        full scan of a 3M-row candle table is the only real cost here.
        """
        w15 = int(now_ep) - HOT_WINDOW_SEC
        w60 = int(now_ep) - HOT_RANGE60_SEC
        mult = self.turnover_sql(legacy_trade_price_mult)
        sql = (
            "SELECT %s, COUNT(*), MAX(high), MIN(low), SUM(%s),"
            " SUM(CASE WHEN ts_utc >= ? THEN %s ELSE 0 END),"
            " MAX(CASE WHEN ts_utc >= ? THEN high END),"
            " MIN(CASE WHEN ts_utc >= ? THEN low END)"
            " FROM candles_1m WHERE ts_utc >= ? GROUP BY %s"
            % (self.sym_col, mult, mult, self.sym_col)
        )
        empty = {"range15": [], "range60": [], "turnover": []}
        # The ranking is a full pass over the candle table with no index to help
        # it, so it gets a hard wall-clock cap: on a cold page cache we would
        # otherwise spend the whole check budget here and scan nothing at all.
        stop_at = time.monotonic() + max(0.05, float(max_sec))

        def _watchdog():
            return 1 if time.monotonic() > stop_at else 0

        try:
            self.conn.set_progress_handler(_watchdog, 4000)
            try:
                rows = self.conn.execute(sql, (
                    self._ts_value(w15), self._ts_value(w15), self._ts_value(w15),
                    self._ts_value(w60),
                )).fetchall()
            finally:
                self.conn.set_progress_handler(None, 0)
        except sqlite3.Error:
            return empty
        r15, r60, turn = [], [], []
        for sym, n, hi, lo, turnover60, turnover15, hi15, lo15 in rows:
            if not sym or not n:
                continue
            try:
                hi = float(hi or 0.0)
                lo = float(lo or 0.0)
                turnover15 = float(turnover15 or 0.0)
            except (TypeError, ValueError):
                continue
            if lo > 0 and math.isfinite(hi) and math.isfinite(lo):
                r60.append((sym, (hi / lo - 1.0) * 100.0, turnover15, int(n)))
            if hi15 and lo15 and lo15 > 0:
                r15.append((sym, (hi15 / lo15 - 1.0) * 100.0, turnover15, int(n)))
            if turnover15 > 0:
                turn.append((sym, turnover15, hi15 or 0.0, int(n)))
        r15.sort(key=lambda r: (-r[1], -r[2]))
        r60.sort(key=lambda r: (-r[1], -r[2]))
        turn.sort(key=lambda r: (-r[1], -r[2]))
        return {"range15": r15[:limit15], "range60": r60[:limit60],
                "turnover": turn[:limit_turn]}
    def recent_fetched(self, limit=HOT_FETCH_LIMIT):
        """Symbols whose fetch_log row is the most recent (collector activity)."""
        try:
            rows = self.conn.execute(
                "SELECT %s FROM fetch_log WHERE last_fetched_at IS NOT NULL "
                "ORDER BY last_fetched_at DESC LIMIT ?" % self.sym_col,
                (int(limit),),
            ).fetchall()
        except sqlite3.Error:
            return []
        return [r[0] for r in rows if r and r[0]]

    def recent_rows(self, since_epoch, max_sec=REGIME_MAX_SEC):
        """(symbol, ts, close, turnover) for bars at/after since_epoch.

        One read-only pass over the candle table, hard-capped in wall-clock time
        so the market-regime rebuild can never eat the check budget. Returns []
        when the pass is interrupted; the caller keeps its cached values.
        """
        sql = (
            "SELECT %s, ts_utc, close, close*volume FROM candles_1m"
            " WHERE ts_utc >= ?" % self.sym_col
        )
        stop_at = time.monotonic() + max(0.05, float(max_sec))

        def _watchdog():
            return 1 if time.monotonic() > stop_at else 0

        try:
            self.conn.set_progress_handler(_watchdog, 8000)
            try:
                raw = self.conn.execute(sql, (self._ts_value(since_epoch),)).fetchall()
            finally:
                self.conn.set_progress_handler(None, 0)
        except sqlite3.Error:
            return []
        out = []
        for sym, ts, close, turnover in raw:
            if not sym:
                continue
            try:
                if self.ts_text:
                    ts = parse_utc(ts)
                else:
                    ts = int(ts)
                close = float(close)
                turnover = float(turnover or 0.0)
            except (TypeError, ValueError):
                continue
            if close <= 0:
                continue
            out.append((sym, ts, close, turnover))
        return out

    def day_extremes(self, start_epoch, end_epoch, max_sec=1.6):
        """Per-symbol MAX(high)/MIN(low) over [start, end) — one indexed pass.

        The generation-3 rule needs the intraday high/low measured from KST
        midnight up to the signal bar, but the scan only reads a short slice
        around the signal window. Seeding the running extremes with this
        aggregate keeps the position exactly the one the backtest scored
        (`(close - day_low) / (day_high - day_low)`), with no look-ahead: the
        window ends where the signal window starts. Hard-capped in wall-clock
        time; a failure returns None (the caller must then skip the rule this
        run rather than score the position off a partial day).
        """
        sql = ("SELECT %s, MAX(high), MIN(low) FROM candles_1m"
               " WHERE ts_utc >= ? AND ts_utc < ? GROUP BY %s"
               % (self.sym_col, self.sym_col))
        out = {}
        stop_at = time.monotonic() + max(0.05, float(max_sec))

        def _watchdog():
            return 1 if time.monotonic() > stop_at else 0

        try:
            self.conn.set_progress_handler(_watchdog, 8000)
            try:
                rows = self.conn.execute(
                    sql, (self._ts_value(start_epoch), self._ts_value(end_epoch))
                ).fetchall()
            finally:
                self.conn.set_progress_handler(None, 0)
        except sqlite3.Error:
            return None
        for sym, hi, lo in rows:
            if not sym or hi is None or lo is None:
                continue
            try:
                hi = float(hi)
                lo = float(lo)
            except (TypeError, ValueError):
                continue
            if hi > 0 and lo > 0:
                out[sym] = (hi, lo)
        return out

    def day_extremes_by_symbol(self, start_epoch, end_epoch, max_sec=2.4):
        """종목별 MAX(high)/MIN(low) — PK(market, ts_utc) seek 만 쓴다 (66차 트랙A).

        기존 `day_extremes` 의 `GROUP BY market` + 시각 범위는 PK 앞자리를 못 묶어
        **인덱스 전체 스캔**이 된다(EXPLAIN: `SCAN candles_1m USING INDEX ...`).
        실측(콜드 사본): 4시간 창 집계가 30초 상한에서도 미완료, 웜 0.13초 —
        운영 코드의 1.6초 진행핸들러 상한에서는 콜드일 때 **항상** 중단됐다.
        종목별 seek 는 하루치가 시장별로 연속 페이지에 모여 있어 콜드 1.85~2.18초,
        두 번째 회차부터 0.03~0.4초다(같은 302페이지가 캐시에 남는다).
        예산을 넘으면 부분 결과를 돌려주지 않고 None — 부분 시드로 pos를 느슨하게
        만들지 않는다는 원칙은 그대로다.
        """
        sql = ("SELECT MAX(high), MIN(low) FROM candles_1m"
               " WHERE %s = ? AND ts_utc >= ? AND ts_utc < ?" % self.sym_col)
        start = self._ts_value(start_epoch)
        end = self._ts_value(end_epoch)
        stop_at = time.monotonic() + max(0.05, float(max_sec))
        out = {}
        for sym in self.symbols():
            if time.monotonic() > stop_at:
                return None
            try:
                row = self.conn.execute(sql, (sym, start, end)).fetchone()
            except sqlite3.Error:
                return None
            if not row or row[0] is None or row[1] is None:
                continue
            try:
                hi = float(row[0])
                lo = float(row[1])
            except (TypeError, ValueError):
                continue
            if hi > 0 and lo > 0:
                out[sym] = (hi, lo)
        return out

    def session_open_map(self, start_epoch, end_epoch, max_sec=0.8):
        """세션일 첫 봉의 종가(종목별) — 패널 `ret_from_open`의 기준값.

        `[start, end)` 안에서 종목별 최소 ts 봉의 종가를 한 번의 GROUP BY로 가져온다.
        SQLite는 MIN()/MAX() 집계와 bare column을 같은 행에서 읽는 것을 보장하므로
        (sym, ts_utc) 기본키 인덱스만 쓴다. 실패·시간초과는 None(그 실행은 기준값 없이 계산).
        """
        sql = ("SELECT %s, close, MIN(ts_utc) FROM candles_1m"
               " WHERE ts_utc >= ? AND ts_utc < ? GROUP BY %s"
               % (self.sym_col, self.sym_col))
        out = {}
        stop_at = time.monotonic() + max(0.05, float(max_sec))

        def _watchdog():
            return 1 if time.monotonic() > stop_at else 0

        try:
            self.conn.set_progress_handler(_watchdog, 4000)
            try:
                rows = self.conn.execute(
                    sql, (self._ts_value(start_epoch), self._ts_value(end_epoch))
                ).fetchall()
            finally:
                self.conn.set_progress_handler(None, 0)
        except sqlite3.Error:
            return None
        for sym, close, _ts in rows:
            try:
                close = float(close)
            except (TypeError, ValueError):
                continue
            if sym and close > 0:
                out[sym] = close
        return out

    def last_closes_before(self, cutoff_epoch, max_sec=1.2):
        """Per-symbol last (ts, close) strictly before cutoff — 302 index seeks.

        The generation-3 rule takes its 60-minute return against the last
        observed close at or before t-60m (the lab's forward-filled grid and
        verify_gen3's searchsorted reference are both this value), which for a
        sparsely collected symbol can sit just before the signal slice. Reading
        it here means the scan keeps its short slice and still matches the
        backtest exactly. One seek per symbol instead of a full-table GROUP BY
        (which cannot use the (symbol, ts) primary key and ran over the wall-clock
        cap on a busy pass). A partial map only makes the rule stricter.
        """
        sql = ("SELECT ts_utc, close FROM candles_1m WHERE %s = ? AND ts_utc < ?"
               " ORDER BY ts_utc DESC LIMIT 1" % self.sym_col)
        cut = self._ts_value(cutoff_epoch)
        out = {}
        stop_at = time.monotonic() + max(0.05, float(max_sec))
        for sym in self.symbols():
            if time.monotonic() > stop_at:
                break
            try:
                row = self.conn.execute(sql, (sym, cut)).fetchone()
            except sqlite3.Error:
                break
            if not row or row[1] is None:
                continue
            try:
                ts = parse_utc(row[0]) if self.ts_text else int(row[0])
                close = float(row[1])
            except (TypeError, ValueError):
                continue
            if close > 0:
                out[sym] = (ts, close)
        return out

    def last_bar(self, sym, not_after_epoch):
        """Latest completed bar at/before not_after_epoch (fallback pricing)."""
        bars = self.bars(sym, int(not_after_epoch) - 86400 * 4)
        keep = [b for b in bars if b[0] <= not_after_epoch]
        return keep[-1] if keep else None


# ------------------------------------------------------------- signal logic

def eval_s3(bars, i, ctx=None):
    """Baseline S3 (pullback re-break) at bar index i. None when not matching."""
    if i < 61:
        return None
    ts, o, h, l, c, v, _tp = bars[i]
    if ts - bars[i - 60][0] > LOOKBACK_MAX_SEC:
        return None  # 60-bar window spans a session gap; refuse to fire
    vol_60 = sum(b[5] for b in bars[i - 60:i]) / 60.0
    if vol_60 <= 0:
        return None
    c60 = bars[i - 60][4]
    c12 = bars[i - 12][4]
    c2 = bars[i - 2][4]
    if c60 <= 0 or c12 <= 0 or c2 <= 0:
        return None
    ret_60 = (c / c60 - 1.0) * 100.0
    ret_pull = (bars[i - 2][4] / c12 - 1.0) * 100.0
    ret_2 = (c / c2 - 1.0) * 100.0
    vol_2 = (bars[i - 1][5] + bars[i][5]) / 2.0
    if ret_60 < 3.0 or ret_pull > -0.5 or ret_2 < 0.6 or vol_2 < 2.5 * vol_60:
        return None
    return {
        "ret_60m_pct": round(ret_60, 3),
        "pullback_10m_pct": round(ret_pull, 3),
        "rebound_2m_pct": round(ret_2, 3),
        "vol_2m_x_60m": round(vol_2 / vol_60, 2),
    }


def eval_s1(bars, i, ctx=None):
    """Baseline S1 (volume spike + bullish) at bar index i."""
    if i < 61:
        return None
    ts, o, h, l, c, v, _tp = bars[i]
    if ts - bars[i - 60][0] > LOOKBACK_MAX_SEC:
        return None
    vol_60 = sum(b[5] for b in bars[i - 60:i]) / 60.0
    if vol_60 <= 0:
        return None
    c5 = bars[i - 5][4]
    if c5 <= 0:
        return None
    ret_5 = (c / c5 - 1.0) * 100.0
    vol_5 = sum(b[5] for b in bars[i - 4:i + 1]) / 5.0
    greens = sum(1 for b in bars[i - 4:i + 1] if b[4] > b[1])
    if vol_5 < 3.0 * vol_60 or ret_5 < 0.5 or greens < 3:
        return None
    return {
        "ret_5m_pct": round(ret_5, 3),
        "vol_5m_x_60m": round(vol_5 / vol_60, 2),
        "green_candles_5m": greens,
    }


def eval_us_gen16(bars, i, ctx=None):
    """surge_miner generation-16 US winner rule (1단#1) at bar index i.

    Conditions on the signal bar t:
      1) ATR60 / price >= 0.60%  — mean of (high-low)/close over the last 60 bars
      2) 60m dollar turnover >= the previous 60m turnover (t-120m..t-60m) and
         >= $1,000,000
      3) the market's 60m median return at t <= -0.38%  (reverse-dip buy)
    `ctx` carries the market map (minute -> med60) and the rule thresholds taken
    from the track config. Without a market value for t the bar cannot fire: a
    missing regime is never guessed as a pass.
    """
    if i < 119:
        return None
    ts, o, h, l, c, v, _tp = bars[i]
    if c <= 0:
        return None
    # both 60-bar windows must sit inside ~65 real minutes (no session-gap fires)
    if ts - bars[i - 59][0] > LOOKBACK_MAX_SEC:
        return None
    if bars[i - 59][0] - bars[i - 119][0] > LOOKBACK_MAX_SEC:
        return None

    ctx = ctx or {}
    atr_min = float(ctx.get("atr_min_pct", 0.60))
    tacc_min = float(ctx.get("tacc_min", 1.0))
    turn_min = float(ctx.get("turnover_min", 1e6))
    med_max = float(ctx.get("med60_max", -0.38))
    med_map = ctx.get("med60") or {}

    win = bars[i - 59:i + 1]
    ranges = [(b[2] - b[3]) / b[4] for b in win if b[4] > 0]
    if len(ranges) < 60:
        return None
    atr_pct = sum(ranges) / len(ranges) * 100.0
    if atr_pct < atr_min:
        return None

    to_now = sum(b[4] * b[5] for b in win)
    to_prev = sum(b[4] * b[5] for b in bars[i - 119:i - 60])
    if to_now < turn_min or to_prev <= 0:
        return None
    tacc = to_now / to_prev
    if tacc < tacc_min:
        return None

    minute = int(ts) - int(ts) % 60
    med = med_map.get(minute)
    if med is None:
        return None
    med = float(med)
    if med > med_max:
        return None

    c60 = bars[i - 60][4]
    return {
        "atr_pct_60": round(atr_pct, 3),
        "turnover_acc_60v120": round(tacc, 3),
        "turnover_60m_usd": round(to_now, 0),
        "turnover_prev_60m_usd": round(to_prev, 0),
        "market_med60_pct": round(med, 3),
        "ret_60m_pct": round((c / c60 - 1.0) * 100.0, 3) if c60 > 0 else None,
    }


def eval_upbit_gen2(bars, i, ctx=None):
    """업비트 2세대 후보(research/upbit_gen2_candidate.json) — 낙폭 되돌림 매수.

    신호봉 t에서:
      1) ret_60m <= -2.0%       — 60분에 2% 이상 빠진 알트코인
      2) 60분 거래대금 <= 1억원  — 저유동(급등 추격이 아니라 '팔려서 빠진' 쪽)
      3) 60분 거래대금 >= 1천만원 — 호가 공백 종목 제외
    청산은 120분 고정(A·B·Test 세 구간 모두 플러스였던 정책). 시장 방향 필터는
    넣지 않는다: 3구간 검증에서 필터를 넣으면 독립 표본(30분 버킷)이 152→42로
    줄고 기대값도 개선되지 않았다.
    """
    if i < 61:
        return None
    ts, o, h, l, c, v, _tp = bars[i]
    if c <= 0:
        return None
    if ts - bars[i - 60][0] > LOOKBACK_MAX_SEC:
        return None  # 60분 창이 세션 갭을 넘음
    ctx = ctx or {}
    drop = float(ctx.get("drop_pct", -2.0))
    to_max = float(ctx.get("turnover_max", 1e8))
    to_min = float(ctx.get("turnover_min", 1e7))
    c60 = bars[i - 60][4]
    if c60 <= 0:
        return None
    ret60 = (c / c60 - 1.0) * 100.0
    if ret60 > drop:
        return None
    to60 = sum(b[4] * b[5] for b in bars[i - 59:i + 1])
    if to60 > to_max or to60 < to_min:
        return None
    return {
        "ret_60m_pct": round(ret60, 3),
        "turnover_60m_krw": round(to60, 0),
        "log_turnover_60m": round(math.log10(to60 + 1.0), 3),
    }


def eval_upbit_gen3(bars, i, ctx=None):
    """업비트 3세대 후보 `UP_MR120` (research/strategy_lab_gen3_report.md §3.1).

    `verify_gen3.py`(독립 재계산)와 **같은 정의**로 신호봉 t를 판정한다
    (research/gen3_forward_parity.py가 두 구현의 판정을 실제 데이터로 대조한다):
      1) 당일 레인지 하단 15% 이내
         `(close - day_low) / (day_high - day_low) <= 0.15`
         day_high/day_low = KST 00:00부터 t까지의 **누적** 고가/저가(관측 1분봉 기준).
         자정 이전 봉은 쓰지 않고, t가 자정을 넘는 날이면 그 날 자정부터만 센다.
         조회 구간 앞부분(자정~since)의 고/저는 ctx['day_seed'](SQL 집계)로 보태므로
         미래 정보 없이 백테스트와 같은 값이 된다.
      2) 60분 수익률 `<= -1.5%` — 기준봉은 t보다 60분 이상 앞선 **같은 KST 일자**
         관측봉 중 마지막 봉 (verify_gen3의 searchsorted(col-60)와 동일).
         슬라이스에 그 봉이 없으면 ctx['day_ref'](구간 직전 마지막 종가)를 쓰고,
         일자가 다르면 신호 없음.
      3) 60분 거래대금 `>= 10,000,000원` — `[t-59분, t]` 60개 분 슬롯의
         close×volume 합(관측봉 합, verify_gen3와 동일).
    종목별 30분 쿨다운과 120분 고정청산, 왕복 0.20%는 트랙 설정/공통 코드가 처리한다.
    """
    if i < 0 or i >= len(bars):
        return None
    ts, o, h, l, c, v, _tp = bars[i]
    if c <= 0 or ts <= 0:
        return None
    ctx = ctx or {}
    pos_max = float(ctx.get("pos_max", 0.15))
    ret60_max = float(ctx.get("ret60_max", -1.5))
    turn_min = float(ctx.get("turnover_min", 1e7))
    day0 = kst_midnight(ts)
    col = int((ts - day0) // 60)
    if col < 60:
        return None          # 당일 60분 전 종가가 존재할 수 없는 구간

    # --- 1) 당일 레인지 하단 15% ------------------------------------------
    j = i
    while j > 0 and bars[j - 1][0] >= day0:
        j -= 1               # 이 날의 첫 관툭봉
    hi = -float("inf")
    lo = float("inf")
    for k in range(j, i + 1):
        if bars[k][2] > hi:
            hi = bars[k][2]
        if 0 < bars[k][3] < lo:
            lo = bars[k][3]
    seed = ctx.get("day_seed") or {}
    pair = seed.get(ctx.get("symbol"))
    if pair and int(ctx.get("day_start") or 0) == day0:
        if pair[0] > hi:
            hi = pair[0]
        if pair[1] < lo:
            lo = pair[1]
    if not (hi > 0 and lo > 0 and hi >= lo):
        return None
    pos = (c - lo) / max(hi - lo, 1e-9)
    if pos > pos_max + 1e-12:
        return None

    # --- 2) 60분 수익률 (같은 KST 일자) -----------------------------------
    ref_cap = ts - 3600
    k = i
    while k >= 0 and bars[k][0] > ref_cap:
        k -= 1
    c60 = None
    ref_ts = None
    if k >= 0:
        if kst_midnight(bars[k][0]) != day0:
            return None      # 슬라이스 안의 기준봉이 전일 → 이 날 자정 이후 관툭봉이 없음
        c60, ref_ts = bars[k][4], bars[k][0]
    else:
        # 슬라이스가 짧으면(성긴 수집 종목) 시드의 "기준시각 이전 마지막 종가"를 쓴다
        pair = (ctx.get("day_ref") or {}).get(ctx.get("symbol"))
        if not pair:
            return None
        ref_ts, c60 = pair
        if ref_ts > ref_cap or kst_midnight(ref_ts) != day0:
            return None
    if c60 is None or c60 <= 0:
        return None
    ret60 = (c / c60 - 1.0) * 100.0
    if ret60 > ret60_max:
        return None

    # --- 3) 60분 거래대금 -------------------------------------------------
    t_from = ts - 59 * 60
    if t_from < day0:
        return None          # 당일 60분 슬롯이 채워졌을 때만 거래대금 비교
    to60 = 0.0
    k = i
    while k >= 0 and bars[k][0] >= t_from:
        to60 += bars[k][4] * bars[k][5]
        k -= 1
    if to60 < turn_min:
        return None

    return {
        "intraday_pos": round(pos, 4),
        "day_high": round(hi, 8),
        "day_low": round(lo, 8),
        "day_range_pct": round((hi / lo - 1.0) * 100.0, 3) if lo > 0 else None,
        "ret_60m_pct": round(ret60, 3),
        "ret60_ref_gap_min": int(round((ts - int(ref_ts)) / 60.0)),
        "turnover_60m_krw": round(to60, 0),
        "kst_minute_of_day": col,
    }



def eval_upbit_zvol(bars, i, ctx=None):
    """업비트 `ZVOL2.5` 게이트 (research/online_evaluator.py rule_zvol25와 같은 정의).

    신호봉 t에서:
      1) 거래대금 5분 Z ≥ 2.5 — `(tv5(t) - mean(직전 11개 5분 tv5)) / std`
      2) 5분 수익률 ≥ +1%      — close(t)/close(t-5)-1
      3) 60분 거래대금 ≥ 10억원 & 가격 ≥ 10원 (랩 base 게이트)
    60분 창은 실제로 65분 이내에 들어야 한다(세션 갭 봉으로 신호를 만들지 않는다).
    """
    if i < 61:
        return None
    ts, o, h, l, c, v, _tp = bars[i]
    if c <= 0:
        return None
    if ts - bars[i - 60][0] > LOOKBACK_MAX_SEC:
        return None
    ctx = ctx or {}
    if c < float(ctx.get("price_floor", 10.0)):
        return None
    frame = feature_frame(bars, i, "trade_price", panel_range_pos=False)
    if not frame:
        return None
    feats, _shape = frame
    z_vol = feats[8]
    ret5 = feats[0] * 100.0
    tv60 = sum(bar_turnover(b, "trade_price") for b in bars[i - 59:i + 1])
    if z_vol < float(ctx.get("z_vol_min", 2.5)):
        return None
    if ret5 < float(ctx.get("ret5_min", 1.0)):
        return None
    if tv60 < float(ctx.get("tv_floor", 1e9)):
        return None
    return {
        "z_vol_5m": round(z_vol, 4),
        "ret_5m_pct": round(ret5, 3),
        "tv_5m_krw": round(feats[15] * tv60, 0),
        "vol_ratio_5m": round(feats[7], 3),
        "turnover_60m_krw": round(tv60, 0),
        "rule": "ZVOL2.5",
    }


def eval_us_wave(bars, i, ctx=None):
    """미국 ACCEL×WAVE 동결 템플록 문턱 규칙 (online_evaluator.py ACCELxWAVE).

    신호봉 t에서:
      1) ACCEL: 5분 수익률 ≥ +2% 그리고 ≥ 2× (t-20→t-5 구간 수익률)
      2) 정규장 & 60분 거래대금 ≥ $100,000 & 가격 ≥ $1
      3) 파형 점수(동결 템플록 k=5 코사인 평균) ≥ 동결 문턱
    60봉 창이 65분을 넘으면(수집 갭) 신호 없음 — 랩의 연속구간 후보와 같게 둔다.
    """
    if i < 61:
        return None
    ts, o, h, l, c, v, _tp = bars[i]
    if c <= 0:
        return None
    if ts - bars[i - 60][0] > LOOKBACK_MAX_SEC:
        return None
    ctx = ctx or {}
    tpl = ctx.get("template")
    if not tpl:
        return None                      # 템플록 없이 점수를 추정하지 않는다
    if float(c) < float(ctx.get("price_floor", 1.0)):
        return None
    if ctx.get("session_gate", True):
        ok, _why = session_state(ts, "us")
        if not ok:
            return None
    day_open = None            # 아래 게이트를 통과한 뒤에만 조회·계산한다
    open_for = ctx.get("open_for")
    # 1) 세션 시가 없이 싼 게이트부터(ACCEL·거래대금) → 후보만 세션 시가 조회
    #    range_pos의 60봉 저가창 정의는 템플릿이 선언한 것을 따른다(v2=min, v1=max).
    prp = bool(tpl.get("legacy_range_pos"))
    frame = feature_frame(bars, i, "close", panel_range_pos=prp)
    if not frame:
        return None
    feats, shape = frame
    ret5 = feats[0] * 100.0
    prior15 = feats[16] * 100.0
    tv60 = sum(bar_turnover(b, "close") for b in bars[i - 59:i + 1])
    r5_min = float(ctx.get("r5_min", 2.0))
    ratio = float(ctx.get("accel_ratio", 2.0))
    if ret5 < r5_min or ret5 < ratio * prior15:
        return None
    if tv60 < float(ctx.get("tv_floor", 1e5)):
        return None
    if feats[12] < math.log1p(float(ctx.get("tv_floor", 1e5))):
        return None
    # 2) 파형 점수용 세션 시가(패널 ret_from_open 기준) — 게이트를 통과한 봉만 조회
    if open_for is not None:
        try:
            day_open = open_for(ctx.get("symbol"), ts)
        except Exception:
            day_open = None
    if not day_open:
        day_open = ctx.get("day_open") or session_day_open(bars, i, ctx.get("day_start"))
    if day_open:
        frame = feature_frame(bars, i, "close", panel_range_pos=prp, day_open=day_open)
        if frame:
            feats, shape = frame
    score = wave_score(feats, shape, tpl)
    if score < float(tpl["threshold"]):
        return None
    return {
        "wave_score": round(score, 4),
        "wave_threshold": round(float(tpl["threshold"]), 4),
        "template_hash": tpl.get("hash"),
        "template_version": tpl.get("template_version"),
        "range_pos_definition": tpl.get("range_pos_definition"),
        "ret_5m_pct": round(ret5, 3),
        "prior_15m_pct": round(prior15, 3),
        "turnover_60m_usd": round(tv60, 0),
        "z_vol_5m": round(feats[8], 3),
        "rule": "ACCELxWAVE",
    }


EVALUATORS = {"S1": eval_s1, "S3": eval_s3, "GEN16": eval_us_gen16,
              "GEN2": eval_upbit_gen2, "GEN3": eval_upbit_gen3,
              "ZVOL": eval_upbit_zvol, "WAVE": eval_us_wave}


# ------------------------------------------------------- hot-symbol selection

def recent_surge_symbols(state_dir, cfg, now_ep, within_sec=HOT_SURGE_SEC):
    """Symbols from surge_patterns.json detected inside the last `within_sec`."""
    if not state_dir:
        return []
    data = load_json(Path(state_dir) / "surge_patterns.json", {}) or {}
    out = []
    for item in data.get("surges", []) or []:
        if not isinstance(item, dict):
            continue
        try:
            ep = parse_dt(item.get("detected_at"))
        except Exception:
            continue
        if ep > now_ep + 120 or now_ep - ep > within_sec:
            continue
        if cfg["track"] == "KR_S3":
            code = str(item.get("code") or "").strip()
            if not code:
                continue
            if "." in code:
                out.append(code)
            else:
                mkt = str(item.get("market") or "").upper()
                out.append(code + (".KQ" if "KOSDAQ" in mkt else ".KS"))
                out.append(code + ".KS")
                out.append(code + ".KQ")
        elif cfg["track"].startswith("UPBIT"):
            mk = item.get("market")
            if mk:
                out.append(str(mk))
        else:
            sym = item.get("symbol")
            if sym:
                out.append(str(sym))
    return out


def hot_symbols(state, db, cfg, now_ep, symset, state_dir=None,
                limit=HOT_LIMIT, verbose=False, budget_sec=None):
    """Priority scan order: live positions first, then whatever is moving now.

    Every symbol is pushed at most once, and only symbols that exist in the
    DB's universe survive, so the caller can concatenate this in front of the
    rotating remainder without duplicates.
    """
    out = []
    seen = set()

    def push(sym, why):
        if not sym or sym in seen or sym not in symset:
            return False
        seen.add(sym)
        out.append((sym, why))
        return len(out) >= limit

    for tr in list(state.get("open", [])) + list(state.get("pending", [])):
        if push(tr.get("symbol"), "보유·대기"):
            return out

    # check.sh가 네이버 실시간 분봉으로 보강한 핫종목 목록(KR). 315만 봉 풀스캔(hot_movers)이
    # 예산 안에 끝나지 않아도, 지금 실제로 움직이는 종목부터는 항상 먼저 본다.
    hotfile = (Path(state_dir) / "hot_symbols.json") if state_dir is not None else None
    if hotfile is not None and hotfile.exists():
        data = load_json(hotfile, {}) or {}
        try:
            gen = parse_dt(data.get("generated_at")) if data.get("generated_at") else None
        except Exception:
            gen = None
        if gen is not None and 0 <= now_ep - gen <= HOT_LIST_MAX_AGE_SEC:
            for sym in data.get("symbols") or []:
                if push(str(sym), "실시간 핫"):
                    return out

    max_sec = HOT_QUERY_MAX_SEC
    if budget_sec is not None:
        max_sec = min(HOT_QUERY_MAX_SEC, max(0.1, budget_sec * HOT_QUERY_SHARE))
    try:
        movers = db.hot_movers(now_ep, max_sec=max_sec)
    except TypeError:
        movers = db.hot_movers(now_ep)
    except Exception:
        movers = {}
    for sym, rng, _turn, _n in movers.get("range60", []):
        if push(sym, "60분 변동 %.2f%%" % rng):
            return out
    for sym, rng, _turn, _n in movers.get("range15", []):
        if push(sym, "15분 변동 %.2f%%" % rng):
            return out
    for sym, turnover, _hi, _n in movers.get("turnover", []):
        if push(sym, "15분 거래대금 %.2f억" % (turnover / 1e8)):
            return out

    for sym in db.recent_fetched():
        if push(sym, "최근 수집"):
            return out
    for sym in recent_surge_symbols(state_dir, cfg, now_ep):
        if push(sym, "최근 급등 감지"):
            return out
    if verbose and out:
        print("  hot %d: %s" % (len(out), ", ".join(
            "%s(%s)" % (s, w) for s, w in out[:8])))
    return out


# ------------------------------------------------- session / liquidity gates

def day_seed_maps(state, db, day0, since, deadline=None, clock=None):
    """당일 고/저 시드 — (seed, cache) 또는 (None, cache).

    KST 자정부터 쿼리구간 시작(`since`) 직전까지의 종목별 고/저를 돌려준다.
    66차 트랙A 수정 두 가지:
      1) 집계를 `day_extremes`(전체 인덱스 스캔) 대신 `day_extremes_by_symbol`(PK seek)로
         바꿨다. 콜드 캐시에서 전체 스캔은 1.6초 상한을 크게 넘겨(실측 30초+ 미완료)
         매 회차 중단됐고, 종목별 seek 는 1.85~2.18초로 끝난 뒤 다음 회차부터 0.03초다.
      2) 15분 창으로 나눠 집계하고, **완료한 창까지를 `until` 로 매 회차 저장**한다.
         예전에는 실패하면 진척을 아무것도 남기지 않아 다음 회차가 같은(더 큰) 구간을
         처음부터 다시 집계했고, 그래서 한 번 걸리면 0종목 스캔이 오래 이어졌다.
    전체를 다 덮기 전에는 seed 를 None 으로 돌려 탐지를 건너뛴다(부분 시드로 pos를
    느슨하게 만들지 않는 원칙 유지 — 달라진 것은 '진척을 잃지 않는다'는 점뿐이다).
    """
    now_m = clock or time.monotonic
    cache = state.get("day_seed") or {}
    ok = (isinstance(cache, dict) and cache.get("day") == iso(day0)
          and cache.get("until"))
    hi_map, lo_map = {}, {}
    prev = day0
    if ok:
        try:
            prev = parse_dt(cache["until"])
        except Exception:
            ok = False
        if ok and not (day0 <= prev <= since):
            ok = False
    if ok:
        try:
            hi_map = {k: float(v) for k, v in (cache.get("hi") or {}).items()}
            lo_map = {k: float(v) for k, v in (cache.get("lo") or {}).items()}
        except (TypeError, ValueError):
            return None, None
    else:
        prev = day0
        hi_map, lo_map = {}, {}
    started = now_m()
    cur = prev
    while cur < since:
        if deadline is not None and now_m() > deadline:
            break
        if now_m() - started > DAY_SEED_TOTAL_BUDGET:
            break
        end = min(cur + DAY_SEED_CHUNK_SEC, since)
        budget = (DAY_SEED_FIRST_CHUNK_BUDGET if cur == day0
                  else DAY_SEED_CHUNK_BUDGET)
        fresh = db.day_extremes_by_symbol(cur, end, max_sec=budget)
        if fresh is None:
            fresh = db.day_extremes_by_symbol(cur, end, max_sec=budget)
        if fresh is None:
            break                      # 완료한 창까지만 저장하고 이번 회차는 건너뛴다
        for sym, pair in fresh.items():
            hi, lo = pair
            if sym not in hi_map or hi > hi_map[sym]:
                hi_map[sym] = hi
            if sym not in lo_map or lo < lo_map[sym]:
                lo_map[sym] = lo
        cur = end
    new_cache = {"day": iso(day0), "until": iso(cur), "hi": hi_map, "lo": lo_map}
    if cur < since:
        return None, (new_cache if cur > day0 else None)
    seed = {s: (hi_map[s], lo_map[s]) for s in hi_map if s in lo_map}
    return seed, new_cache


def day_open_map(state, db, day_start, since, max_sec=0.8):
    """세션일 첫 봉 종가 시드 — (open_map, cache) 또는 (None, None).

    참고: 현재 `US_WAVE_RANK`는 이 대량 시드 대신 게이트를 통과한 후보만 `open_for()`로
    조회한다(실패에 강하고 빠름). 이 함수·`CandleDB.session_open_map`은 종목 수가 많아
    개별 조회가 느려질 때 쓸 수 있는 대안으로 남겨 둔다.

    `day_seed_maps`(GEN3 당일 고/저)와 같은 증분 방식: 하루 첫 실행은 day_start~since를,
    이후 실행은 지난번까지 이후 구간만 더해 캐시를 늘린다. 집계가 중단되면 (None, None)을
    돌려주고 호출자는 그 실행의 파형 점수를 계산하지 않는다(기준값 없이 점수를 추정하지 않음).
    """
    prev = day_start
    opens = {}
    cache = state.get("wave_day_open") or {}
    ok = (isinstance(cache, dict) and cache.get("day") == iso(day_start)
          and cache.get("until"))
    if ok:
        try:
            prev = parse_dt(cache["until"])
            opens = {k: float(v) for k, v in (cache.get("open") or {}).items()}
        except (TypeError, ValueError):
            return None, None
        if not (day_start <= prev <= since):
            ok = False
    if not ok:
        prev = day_start
        opens = {}
    if since > prev:
        fresh = db.session_open_map(prev, since, max_sec=max_sec)
        if fresh is None:
            return None, None
        for sym, px in fresh.items():
            opens.setdefault(sym, px)      # 그날 첫 관측 봉만 유지
    return opens, {"day": iso(day_start), "until": iso(max(prev, since)), "open": opens}


def session_state(ts, session):
    """(ok, reason) for the bar timestamp - is a real order plausible here?"""
    if session == "24h":
        return True, None
    try:
        if session == "kr":
            dt = datetime.fromtimestamp(ts, KST)
            if dt.weekday() >= 5:
                return False, "주말(휴장)"
            minutes = dt.hour * 60 + dt.minute
            if 9 * 60 <= minutes <= 15 * 60 + 30:
                return True, None
            return False, "한국장 외 시간"
        if session == "us":
            if ET is not None:
                dt = datetime.fromtimestamp(ts, ET)
                if dt.weekday() >= 5:
                    return False, "주말(휴장)"
                minutes = dt.hour * 60 + dt.minute
                if 9 * 60 + 30 <= minutes <= 16 * 60:
                    return True, None
                return False, "미국 정규장 외(프리/애프터)"
            kst = datetime.fromtimestamp(ts, KST)
            hm = kst.hour * 60 + kst.minute
            if kst.weekday() <= 4 and (hm >= 23 * 60 + 30 or hm <= 6 * 60):
                return True, None
            return False, "미국 정규장 외(프리/애프터)"
    except Exception:
        return False, "시간 판정 불가"
    return True, None


def liquidity_value(bars, i, cfg):
    """Turnover over the 60 bars preceding the signal bar."""
    window = bars[max(0, i - 60):i]
    if cfg["liquidity_mode"] == "trade_price":
        return sum((b[6] or 0.0) for b in window)
    return sum(b[4] * b[5] for b in window)


def roundtrip_cost_pct(cfg):
    entry = (1.0 + cfg["fee_entry"]) * (1.0 + cfg["slip"]) - 1.0
    exit_ = 1.0 - (1.0 - cfg["fee_exit"]) * (1.0 - cfg["slip"]) * (1.0 - cfg["tax_exit"])
    return (entry + exit_) * 100.0


# ─── 2026-11-30 P122(D4): 실측 왕복비용(수수료 + 호가 스프레드) ─────────────────────
#   종전 GEN3 원장은 0.20% 고정(수수료 0.10% + 가정한 슬리피지 0.10%)을 썼다. 실측 왕복은
#   P110 0.4782%(11-28 테이커 실측 중앙 0.506%)로 **2.4~2.5배**다. 같은 손실이 1/3로 보였다.
#   이제 GEN3 는 거래마다 판단 시각에 실제로 받아 둔 호가 버킷의 스프레드를 쓴다(미래 버킷 금지).
#   마이크로 원장이 없는 구간(11-27 20:47 이전)은 **실측 중앙값 benchmark** 로 표기하고 출처를 남긴다.
MICRO_DB = (Path(__file__).resolve().parent.parent / "scheduled-actions"
            / "📈-업비트-모의투자-분석" / "state" / "upbit_micro.db")
COST_BENCHMARK_PCT = 0.4782      # P110 동결 실측값(수수료 0.10% + 실측 스프레드 0.3782%)
COST_FEE_RT_PCT = 0.10           # 업비트 왕복 수수료(편도 0.05%)


def measured_spread_bp(market, decision_ep, db_path=None):
    """판단 시각에 **실제로 받아 둔** 5분 호가 버킷의 왕복 스프레드(bp). (bp|None, src)."""
    p = Path(db_path) if db_path else MICRO_DB
    if not market or not p.exists():
        return None, "micro_db_missing"
    try:
        c = sqlite3.connect("file:%s?mode=ro" % p, uri=True, timeout=1.0)
        c.execute("PRAGMA query_only=1")
    except sqlite3.Error as exc:
        return None, "micro_open_failed:%s" % type(exc).__name__
    try:
        rows = c.execute(
            "select m.ts, m.spread_bp10, r.run_ts, r.elapsed_ms from micro_5m m "
            "left join micro_runs r on r.bucket_ts = m.ts "
            "where m.market=? and m.ts<=? order by m.ts desc limit 3",
            (market, int(decision_ep))).fetchall()
    except sqlite3.Error as exc:
        return None, "micro_query_failed:%s" % type(exc).__name__
    finally:
        try:
            c.close()
        except Exception:
            pass
    for ts, bp10, run_ts, el in rows:
        if bp10 is None or run_ts is None:
            continue
        avail = int(run_ts) + (int(el or 0) + 999) // 1000 + 5
        if avail <= int(decision_ep):
            return float(bp10) / 10.0, "measured:micro_5m@%d" % int(ts)
    if rows:
        return None, "micro_not_available_at_decision"
    return None, "micro_no_bucket_before_decision"


def trade_cost_pct(cfg, market, decision_ep, db_path=None):
    """거래 1건의 왕복비용(%)·출처·스프레드(bp).

    `cost_mode='measured'` 트랙만 실측을 쓴다(그 외 트랙은 기존 설정값 그대로 — 정의 불변).
    실측이 없으면 benchmark 실측 중앙값으로 **표기**하고 사유를 남긴다(0.20%로 되돌리지 않는다).
    """
    base = roundtrip_cost_pct(cfg)
    if cfg.get("cost_mode") != "measured" or decision_ep is None:
        return base, "config:%.4f" % base, None
    bench = float(cfg.get("cost_benchmark_pct") or COST_BENCHMARK_PCT)
    bp, src = measured_spread_bp(market, decision_ep, db_path=db_path)
    if bp is None:
        return bench, "benchmark_measured_median(%.4f%%):%s" % (bench, src), None
    return bp / 100.0 + COST_FEE_RT_PCT, src, bp


def slip_from_cost(cfg, cost_pct):
    """왕복비용(%) → 편도 슬리피지 비율(수수료·거래세를 뺀 스프레드 몫만)."""
    fee_rt = (cfg["fee_entry"] + cfg["fee_exit"] + float(cfg.get("tax_exit") or 0.0)) * 100.0
    return max(0.0, (float(cost_pct) - fee_rt) / 2.0) / 100.0


def pnl_with_cost_pct(entry_price, exit_price, cost_pct, fee_pct=None, tax_pct=0.0):
    """진입·청산 가격과 **왕복비용(%)** 으로 순손익(%).

    기존 장부의 곱셈 구조를 그대로 쓴다:
      net_entry = entry×(1+수수료/2)×(1+스프레드/2),  exit_net = exit×(1-수수료/2)×(1-스프레드/2)×(1-세금)
      왕복비용 C = 수수료 + 세금 + 스프레드 → 양쪽에 절반씩 배분.
    따라서 C=0.20% 로 계산하면 장부의 `pnl_pct` 와 사실상 같다(검증용 기준).
    """
    try:
        e, x = float(entry_price), float(exit_price)
    except (TypeError, ValueError):
        return None
    if e <= 0 or x <= 0:
        return None
    fee = COST_FEE_RT_PCT if fee_pct is None else float(fee_pct)
    tax = float(tax_pct or 0.0)
    half_fee = fee / 2.0 / 100.0
    slip = max(0.0, (float(cost_pct) - fee - tax) / 2.0) / 100.0
    net_entry = e * (1.0 + half_fee) * (1.0 + slip)
    net_exit = x * (1.0 - half_fee) * (1.0 - slip) * (1.0 - tax / 100.0)
    if net_entry <= 0:
        return None
    return (net_exit / net_entry - 1.0) * 100.0


# ---------------------------------------------- 라이브 피처·파형(랩과 같은 식)

def bar_turnover(bar, mode):
    """거래대금 한 봉.

    업비트 DB의 `trade_price` 열은 이름과 달리 **분당 누적 거래대금(KRW)**을 담는다
    (수집기가 `candle_acc_trade_price`를 넣는다). 그래서 업비트는 그 값을 그대로,
    미국은 close×volume을 쓴다. (기존 `liquidity_value(..., "trade_price")`도 합계를 쓴다)
    """
    if mode == "trade_price":
        return float(bar[6] or 0.0)
    return float(bar[4]) * float(bar[5])


def _mean(vals):
    return sum(vals) / len(vals) if vals else 0.0


def _pstd(vals):
    """모집단 표준편차(numpy std, ddof=0)."""
    if not vals:
        return 0.0
    m = _mean(vals)
    return math.sqrt(max(sum((v - m) ** 2 for v in vals) / len(vals), 0.0))


def feature_frame(bars, i, tv_mode="close", panel_range_pos=False, day_open=None):
    """pd_build.build_segment / online_evaluator.compute_feats와 같은 18피처 + 31봉 파형.

    왜 직접 계산하나: 전진 트랙의 신호가 백테스트와 **같은 뜻**이 되려면 피처 정의가
    글자 그대로 같아야 한다. 그래서 오프라인 패널의 식(창 길이·모집단 표준편차·
    forward-fill 없는 관측봉 기준)을 그대로 옮겼다.

    panel_range_pos=True 이면 피처 10(range_pos)을 패널과 같은 정의로 계산한다 —
    `pd_build.py`의 60봉 저가 버그(chunk_max) 시절 패널로 만든 동결 템플릿과 짝을 맞추기
    위한 것이며, 패널을 재빌드하면 이 플래그도 꺼야 한다(wave_template_us.json 참고).
    `day_open`은 세션일 첫 봉 종가(패널의 ret_from_open 기준). 없으면 조회구간 첫 봉을 쓴다.

    반환: (feats18, shape31) 또는 None(봉이 부족하거나 값이 정의되지 않음)
    """
    if i < 60:
        return None
    c = [b[4] for b in bars]
    h = [b[2] for b in bars]
    l = [b[3] for b in bars]
    tv = [bar_turnover(b, tv_mode) for b in bars]

    def ret(k):
        base = c[i - k]
        if base <= 0:
            return None
        return c[i] / base - 1.0

    ret5, ret15, ret30, ret60 = ret(5), ret(15), ret(30), ret(60)
    if None in (ret5, ret15, ret30, ret60) or c[i - 20] <= 0 or c[i - 5] <= 0:
        return None
    prior15 = c[i - 5] / c[i - 20] - 1.0

    # 5분 수익률 12개(현재 + 직전 11개) → z_ret5, pct
    r5m = []
    for k in range(12):
        j = i - 5 * k
        if c[j - 5] <= 0:
            return None
        r5m.append(c[j] / c[j - 5] - 1.0)
    b5 = r5m[1:]
    z_ret5 = (r5m[0] - _mean(b5)) / max(_pstd(b5), 1e-4)
    pct = sum(1 for v in r5m if v < r5m[0]) / 12.0

    # 15분 수익률 4개 → z_ret15
    r15m = []
    for k in range(4):
        j = i - 15 * k
        if c[j - 15] <= 0:
            return None
        r15m.append(c[j] / c[j - 15] - 1.0)
    b15 = r15m[1:]
    z_ret15 = (r15m[0] - _mean(b15)) / max(_pstd(b15), 1e-3)

    # 5분 거래대금 12개 → vol_ratio, z_vol
    tv5m = [sum(tv[i - 5 * k - 4:i - 5 * k + 1]) for k in range(12)]
    bt = tv5m[1:]
    vol_ratio = tv5m[0] / max(_median(bt), 1e-9)
    z_vol = (tv5m[0] - _mean(bt)) / max(_pstd(bt), 1e-9)

    # 1분 로그수익률의 15분/60분 변동성 비
    r1 = []
    for t in range(max(i - 60, 0), i):
        if c[t] <= 0 or c[t + 1] <= 0:
            return None
        r1.append(math.log(c[t + 1] / c[t]))

    def stdw(w):
        a = max(i - w, 0)
        vals = r1[a - max(i - 60, 0): i - max(i - 60, 0)]
        if not vals:
            return 0.0
        m = _mean(vals)
        return math.sqrt(max(_mean([(x - m) ** 2 for x in vals]), 0.0))

    vcontract = stdw(15) / max(stdw(60), 1e-6)

    win_h = h[i - 59:i + 1]
    win_l = l[i - 59:i + 1]
    maxh60 = max(win_h)
    minl60 = max(win_l) if panel_range_pos else min(win_l)
    if minl60 <= 0 or maxh60 <= 0:
        return None
    range_pos = (c[i] - minl60) / max(maxh60 - minl60, 1e-9)
    dist_high60 = c[i] / max(maxh60, 1e-12) - 1.0
    log_tv60 = math.log1p(sum(tv[i - 59:i + 1]))

    base_open = day_open if (day_open and day_open > 0) else c[max(i - 59, 0)]
    ret_from_open = c[i] / max(base_open, 1e-12) - 1.0
    lo = max(i - 10, 0)
    up_frac = sum(1 for x in r1[lo - max(i - 60, 0): i - max(i - 60, 0)] if x > 0) \
        / max(i - lo, 1)
    tv5_share = tv5m[0] / max(sum(tv[i - 59:i + 1]), 1e-9)
    ret1_sum5 = sum(r1[i - 5 - max(i - 60, 0): i - max(i - 60, 0)])

    feats = [ret5, ret15, ret30, ret60, z_ret5, z_ret15, pct, vol_ratio, z_vol, vcontract,
             range_pos, dist_high60, log_tv60, ret_from_open, up_frac, tv5_share, prior15,
             ret1_sum5]
    lp = [math.log(max(c[i - k], 1e-12)) for k in range(30, -1, -1)]
    m = _mean(lp)
    s = max(_pstd(lp), 1e-9)
    shape = [(x - m) / s for x in lp]
    return feats, shape


def prepare_template(doc):
    """동결 템플릿 문서(dict)를 채점 가능한 형태로 — 행 정규화·문턱 추출."""
    tf = [[float(x) for x in row] for row in doc["templates"]["f"]]
    ts = [[float(x) for x in row] for row in doc["templates"]["s"]]
    if len(tf) < 5:
        raise ValueError("templates too few")
    norm = lambda row: math.sqrt(sum(x * x for x in row)) or 1e-9
    doc["_f"] = [(row, norm(row)) for row in tf]
    doc["_s"] = [(row, norm(row)) for row in ts]
    doc["threshold"] = float(doc[doc.get("use_threshold") or "threshold_b5"])
    doc.setdefault("hash", "unknown")
    # v1 문서에는 이 필드가 없다(오염 패널 시절) → 보수적으로 legacy(max)로 본다.
    doc.setdefault("legacy_range_pos", doc.get("range_pos_definition", "max") != "min")
    doc["legacy_range_pos"] = bool(doc.get("legacy_range_pos"))
    return doc


def load_wave_template(path=None):
    """동결 템플릿 로드(최초 1회) — 실패하면 None(파형 트랙은 그 실행에서 신호 없음)."""
    global _WAVE_TPL
    if _WAVE_TPL is not None:
        return _WAVE_TPL or None
    try:
        doc = json.loads(Path(path or WAVE_TEMPLATE_PATH).read_text(encoding="utf-8"))
        _WAVE_TPL = prepare_template(doc)
    except Exception:
        _WAVE_TPL = {}
    return _WAVE_TPL or None


def wave_score(feats, shape, tpl, k=5):
    """ACCEL×WAVE 점수: z-정규화 피처·파형 각각의 코사인 상위 k 평균(랩과 같은 식)."""
    mu, sd = tpl["mu"], tpl["sd"]
    z = [max(-5.0, min(5.0, (float(x) - float(mu[j])) / float(sd[j]))) for j, x in enumerate(feats)]
    zn = math.sqrt(sum(x * x for x in z)) or 1e-9
    sn = math.sqrt(sum(x * x for x in shape)) or 1e-9
    comb = []
    for j, (tf, tfn) in enumerate(tpl["_f"]):
        ts_row, tsn = tpl["_s"][j]
        a = sum(x * y for x, y in zip(z, tf)) / (zn * tfn)
        b = sum(x * y for x, y in zip(shape, ts_row)) / (sn * tsn)
        comb.append(0.5 * a + 0.5 * b)
    comb.sort(reverse=True)
    kk = max(1, min(int(k), len(comb)))
    return sum(comb[:kk]) / kk


def day_key(cfg, ts):
    """신호일 키(일일 예산 단위). 미국은 ET 날짜, 그 외는 KST 날짜."""
    try:
        if cfg.get("session") == "us" and ET is not None:
            return datetime.fromtimestamp(int(ts), ET).strftime("%Y-%m-%d")
    except Exception:
        pass
    return datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%d")


def us_session_start(ts):
    """미국 세션일 시작 epoch — 패널 day_tod와 같은 04:00 EST 경계."""
    x = int(ts) - 5 * 3600
    start = (x // 86400) * 86400 + 5 * 3600 + 4 * 3600
    if int(ts) < start:
        start -= 86400
    return start


def session_day_open(bars, i, day_start, cached=None):
    """세션일 시가(패널 `ret_from_open` 기준) — 패널과 같은 '연속구간 안의 당일 첫 봉'.

    패널은 연속구간(90초 이내 봉) 단위로 day_start 인덱스를 잡으므로, 그날 이전에 데이터
    공백이 있으면 '그 공백 뒤 첫 봉'이 시가가 된다. 라이브도 같은 방식으로 현재 연속구간을
    거슬러 올라가 당일 첫 봉을 찾고, 구간이 조회슬라이스 밖까지 이어지면(알 수 없음)
    SQL로 모아둔 세션 시가(cached)를 쓴다. 둘 다 없으면 슬라이스 첫 봉. — 값은 한 피처
    (ret_from_open)에만 쓰이고, 이 차이는 파리티 보고서에 크기와 함께 적는다.
    """
    if not bars or day_start is None:
        return None
    j = i
    while j > 0 and bars[j][0] - bars[j - 1][0] <= 90:
        j -= 1
    if j > 0:
        # 연속구간 시작(공백 뒤 첫 봉)이 슬라이스 안에서 확인된다 → 패널의 dstart와 같다
        for k in range(j, i + 1):
            if bars[k][0] >= day_start:
                return bars[k][4]
        # 구간이 당일보다 앞에서 시작했는데 슬라이스에 당일 봉이 없다(자정 경계 밖)
        if cached and cached > 0:
            return cached
        return bars[j][4]
    # 구간이 조회슬라이스 밖까지 이어진다 → SQL로 모은 세션 시가를 쓴다
    if cached and cached > 0:
        return cached
    for k in range(0, i + 1):
        if bars[k][0] >= day_start:
            return bars[k][4]
    return bars[0][4]


def _ledger_health_path(state_dir):
    return (Path(state_dir) / LEDGER_HEALTH_FILE) if state_dir else None


def load_ledger_health(state_dir):
    p = _ledger_health_path(state_dir)
    doc = load_json(p, {}) if p else {}
    if not isinstance(doc, dict):
        doc = {}
    doc.setdefault("version", 1)
    doc.setdefault("tracks", {})
    return doc


def save_ledger_health(state_dir, doc):
    p = _ledger_health_path(state_dir)
    if not p:
        return False
    try:
        doc["updated_at"] = iso(int(time.time()))
        save_json_atomic(p, doc)
        return True
    except Exception:
        return False


def ledger_pending_path(state_dir):
    return (Path(state_dir) / LEDGER_PENDING_FILE) if state_dir else None


def _archive_queue_lines(state_dir, lines):
    """큐 상한을 넘긴 **오래된 줄을 폐기하지 않고** state/archive/pending_ledger_YYYYMM.jsonl 에 append.

    반환: (옮긴 건수, 아카이브 경로) / 실패 시 예외를 올린다(호출자가 기록).
    같은 줄이 두 번 들어가도 재처리 적재는 멱등(INSERT OR IGNORE)이라 손실이 없다.
    """
    if not lines:
        return 0, None
    adir = Path(state_dir) / "archive"
    adir.mkdir(parents=True, exist_ok=True)
    path = adir / ("pending_ledger_%s.jsonl" % time.strftime("%Y%m"))
    with open(path, "a", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    return len(lines), str(path)


def _queue_ledger_signal(state_dir, rec):
    """적재 실패 신호를 큐에 넣는다(한 줄 1건 JSONL).

    반환: (큐에 남은 건수, 아카이브로 옮긴 건수, 아카이브 경로) 또는 None.
    상한 초과분은 **버리지 않는다** — P0-1(2026-11-19) 이전에는 `queue_dropped`로 세고
    버렸으나, 실시간 증거를 잃지 않도록 무손실 아카이브로 바꿨다.
    """
    p = ledger_pending_path(state_dir)
    if not p:
        return None
    try:
        p.parent.mkdir(parents=True, exist_ok=True)
        lines = []
        if p.exists():
            lines = [ln for ln in p.read_text(encoding="utf-8").splitlines() if ln.strip()]
        lines.append(json.dumps(rec, ensure_ascii=False, sort_keys=True))
        archived, apath = 0, None
        if len(lines) > LEDGER_PENDING_MAX:
            n_over = len(lines) - LEDGER_PENDING_MAX
            archived, apath = _archive_queue_lines(state_dir, lines[:n_over])
            lines = lines[n_over:]
        tmp = Path(str(p) + ".tmp")
        tmp.write_text("\n".join(lines) + "\n", encoding="utf-8")
        os.replace(str(tmp), str(p))
        return len(lines), archived, apath
    except Exception:
        return None


def _read_queue(state_dir):
    p = ledger_pending_path(state_dir)
    if not p or not p.exists():
        return []
    out = []
    try:
        for ln in p.read_text(encoding="utf-8").splitlines():
            ln = ln.strip()
            if not ln:
                continue
            try:
                rec = json.loads(ln)
            except Exception:
                continue
            if isinstance(rec, dict):
                out.append(rec)
    except Exception:
        return []
    return out


def _write_queue(state_dir, recs):
    p = ledger_pending_path(state_dir)
    if not p:
        return False
    try:
        tmp = Path(str(p) + ".tmp")
        tmp.write_text("".join(json.dumps(r, ensure_ascii=False, sort_keys=True) + "\n"
                               for r in recs), encoding="utf-8")
        os.replace(str(tmp), str(p))
        return True
    except Exception:
        return False


def _ledger_row_from_trade(cfg, tr):
    metrics = tr.get("metrics") or {}
    score = metrics.get("wave_score")
    if score is None:
        score = metrics.get("z_vol")
    if score is None:
        score = metrics.get("z_vol_5m")
    exact = tr.get("first_received_exact")
    return dict(
        rule_id=str(cfg.get("ledger_rule") or cfg["track"]),
        market=str(cfg.get("ledger_market") or "US"),
        symbol=tr.get("symbol"),
        bar_ts=int(tr["signal_bar_epoch"]),
        first_received_at=tr.get("first_received_epoch"),
        confirmed_at=tr.get("signal_confirmed_epoch"),
        first_received_exact=None if exact is None else bool(exact),
        is_online_selected=1 if tr.get("recommendable") else 0,
        score=None if score is None else float(score),
        trade_day=day_key(cfg, tr["signal_bar_epoch"]),
        source_dataset="forward_tracker:%s" % cfg["track"],
    )


def _ledger_push(row, db=None, timeout=None):
    """행 1건을 knowledge_ledger.append_live_signal로 밀어넣고 결과 dict를 돌려준다."""
    detail = {}
    try:
        sys.path.insert(0, str(Path(__file__).resolve().parent))
        import knowledge_ledger as KL  # noqa: E402 - 순환·비용 회피용 지연 import
        ok = KL.append_live_signal(db=db or LEDGER_DB,
                                   timeout=LEDGER_TIMEOUT if timeout is None else timeout,
                                   max_lag_sec=LEDGER_MAX_LAG_SEC, detail=detail, **row)
    except Exception as exc:          # noqa: BLE001 - 원장은 부가 기록이다
        return dict(ok=False, label=None, note=None, error=repr(exc), lag=None)
    detail["ok"] = bool(ok)
    return detail


def ledger_append(cfg, tr, state_dir=None):
    """실시간 신호 1건을 knowledge.db signal_ledger에 append하고 적재 상태를 기록한다.

    이 함수는 **어떤 경우에도 예외를 밖으로 내보내지 않는다**: check.sh의 트랙 장부
    기록이 원장 쓰기 실패 때문에 막히면 안 되기 때문이다(원장은 부가 기록).
    대신 실패를 숨기지 않는다(P1-5):
      * 성공/실패 카운터·연속 실패·마지막 성공시각·실패 원인 → state/ledger_health.json
      * 실패한 신호 → state/pending_ledger.jsonl (다음 실행이 재처리)
    반환: True(적재) / False(실패·비활성) — 기존 호출 계약 유지.
    """
    if not LEDGER_ENABLED:
        return None
    row = _ledger_row_from_trade(cfg, tr)
    detail = _ledger_push(row)
    tr["ledger_label"] = detail.get("label")
    tr["ledger_note"] = detail.get("note")
    tr["ledger_lag_sec"] = detail.get("lag")
    if state_dir:
        doc = load_ledger_health(state_dir)
        h = doc["tracks"].setdefault(cfg["track"], {})
        now_s = iso(int(time.time()))
        h["ledger_db"] = str(LEDGER_DB)
        h["last_run_at"] = now_s
        if detail.get("ok"):
            h["ok_total"] = int(h.get("ok_total") or 0) + 1
            h["last_ok_at"] = now_s
            h["consecutive_fail"] = 0
            lab = detail.get("label") or "unknown"
            labels = h.setdefault("labels", {})
            labels[lab] = int(labels.get(lab) or 0) + 1
        else:
            h["fail_total"] = int(h.get("fail_total") or 0) + 1
            h["last_fail_at"] = now_s
            h["last_error"] = (detail.get("error") or detail.get("note") or "unknown")[:300]
            h["consecutive_fail"] = int(h.get("consecutive_fail") or 0) + 1
            q = _queue_ledger_signal(state_dir, dict(row, queued_at=now_s,
                                                    track=cfg["track"],
                                                    reason=detail.get("error")))
            if isinstance(q, tuple):
                h["queued"] = q[0]
                if q[1]:
                    # 상한 초과분은 폐기가 아니라 아카이브(무손실) — 건수·경로를 남긴다.
                    h["queue_archived"] = int(h.get("queue_archived") or 0) + int(q[1])
                    h["queue_archive_path"] = q[2]
                    h["queue_overflow_warn"] = (
                        "큐 상한 %d건 초과 — 오래된 %d건을 %s 로 아카이브(폐기 0건)"
                        % (LEDGER_PENDING_MAX, int(q[1]), q[2]))
        h["warn"] = int(h.get("consecutive_fail") or 0) >= LEDGER_WARN_AFTER
        if h["warn"]:
            h["warn_reason"] = ("연속 적재 실패 %d회 — 마지막 오류: %s"
                               % (int(h.get("consecutive_fail") or 0),
                                  h.get("last_error")))
        save_ledger_health(state_dir, doc)
    return True if detail.get("ok") else False


def flush_pending_ledger(state_dir, cfg=None, limit=LEDGER_RETRY_PER_RUN):
    """state/pending_ledger.jsonl의 미적재 신호를 재처리한다(P1-5).

    성공한 행은 큐에서 빼고, 실패한 행은 큐에 남겨 다음 실행이 또 시도한다.
    반환: dict(tried, ok, fail, left) / 큐가 없으면 None.
    """
    recs = _read_queue(state_dir)
    if not recs:
        return None
    tried = ok = fail = 0
    left = list(recs)
    for rec in recs[:max(0, int(limit))]:
        tried += 1
        payload = {k: rec.get(k) for k in ("rule_id", "market", "symbol", "bar_ts",
                                           "first_received_at", "confirmed_at",
                                           "first_received_exact", "is_online_selected",
                                           "score", "trade_day", "source_dataset")}
        if not payload.get("symbol") or payload.get("bar_ts") is None:
            left.remove(rec)
            fail += 1
            continue
        detail = _ledger_push(payload, timeout=LEDGER_RETRY_TIMEOUT)
        if detail.get("ok"):
            ok += 1
            try:
                left.remove(rec)
            except ValueError:
                pass
        else:
            fail += 1
    if ok or fail:
        _write_queue(state_dir, left)
    doc = load_ledger_health(state_dir)
    key = (cfg or {}).get("track")
    h = doc["tracks"].get(key) if key else None
    if h is None:
        h = doc["tracks"].setdefault(key or "_queue", {})
    h["queued"] = len(left)
    h["retry_ok"] = int(h.get("retry_ok") or 0) + ok
    h["retry_fail"] = int(h.get("retry_fail") or 0) + fail
    h["last_retry_at"] = iso(int(time.time()))
    if ok:
        h["consecutive_fail"] = 0      # 재처리 성공 = 원장이 다시 살아났다는 증거
        h["warn"] = False
        h.pop("warn_reason", None)
    save_ledger_health(state_dir, doc)
    return dict(tried=tried, ok=ok, fail=fail, left=len(left))


# ------------------------------------------------ market direction (regime)

def _median(values):
    vals = sorted(values)
    n = len(vals)
    if not n:
        return None
    mid = n // 2
    if n % 2:
        return vals[mid]
    return (vals[mid - 1] + vals[mid]) / 2.0


def _regime_tail(merged, fresh_minutes):
    """Fill the info block's last-value / source fields from a merged map."""
    fresh_minutes = fresh_minutes or set()
    newest = max(merged) if merged else None
    out = {
        "ok": bool(fresh_minutes) and newest in fresh_minutes,
        "source": "fresh" if fresh_minutes else ("cache" if merged else "none"),
        "n_last": merged[newest].get("n") if newest is not None else None,
        "med60_last": merged[newest].get("med60") if newest is not None else None,
    }
    return out


def market_regime60(db, now_ep, cfg, budget_sec=REGIME_MAX_SEC, cache=None,
                    minutes=REGIME_WINDOW_MIN, verbose=False):
    """Rebuild surge_miner's market 60m median return for the signal window.

    For every minute t in [now-15m, now] take each symbol whose last observed
    close is at most 60 minutes old and whose 60-minute dollar turnover reaches
    10% of the track's liquidity floor, then take the median of
    close(t)/close(t-60) - 1 across those symbols (>= REGIME_MIN_SYMS of them).

    Only information up to t is used (the last observation at/before t and the
    bars inside (t-60m, t]), so a signal at t is never scored with a later
    price. `cache` is the previous minute -> value map from the state file; it is
    returned (with the fresh minutes merged in) even when this pass has to bail
    out on time, so a slow run loses freshness, not the ability to detect.
    """
    merged = {}
    for key, val in (cache or {}).items():
        try:
            minute = int(key)
        except (TypeError, ValueError):
            continue
        if isinstance(val, dict):
            merged[minute] = val
        elif val is not None:
            merged[minute] = {"med60": float(val), "n": None}
    info = {"ok": False, "fresh": 0, "minutes": 0, "n_last": None,
            "med60_last": None, "elapsed_ms": 0, "reason": None,
            "source": "none"}
    t0 = time.monotonic()
    if budget_sec is not None and budget_sec < 0.15:
        info["reason"] = "예산 부족(계산 생략)"
        info["minutes"] = len(merged)
        info.update(_regime_tail(merged, None))
        return merged, info

    end_m = (int(now_ep) // 60) * 60
    since = end_m - REGIME_LOOKBACK_MIN * 60
    try:
        rows = db.recent_rows(since, max_sec=budget_sec or REGIME_MAX_SEC)
    except Exception as exc:  # pragma: no cover - defensive
        info["reason"] = "DB 조회 실패: %s" % str(exc)[:80]
        return merged, info
    if not rows:
        info["reason"] = "최근 봉 없음(또는 스캔 중단)"
        info["minutes"] = len(merged)
        info["elapsed_ms"] = int((time.monotonic() - t0) * 1000)
        info.update(_regime_tail(merged, None))
        return merged, info

    series = {}
    for sym, ts, close, turnover in rows:
        series.setdefault(sym, []).append((ts, close, turnover))
    packed = {}
    for sym, ser in series.items():
        ser.sort()
        pref = [0.0] * (len(ser) + 1)
        acc = 0.0
        for idx in range(len(ser)):
            acc += ser[idx][2]
            pref[idx + 1] = acc
        packed[sym] = (ser, [b[0] for b in ser], pref)

    thr = float(cfg["liquidity_min"]) * REGIME_TURN_FRAC
    fresh_minutes = set()
    for step in range(minutes + 1):
        t = end_m - step * 60
        back = t - 3600
        rets = []
        for ser, ts_list, pref in packed.values():
            j = bisect.bisect_right(ts_list, t) - 1
            if j < 0 or t - ts_list[j] > 3600:
                continue
            k = bisect.bisect_right(ts_list, back) - 1
            if k < 0 or back - ts_list[k] > 3600:
                continue
            a = bisect.bisect_right(ts_list, back)
            if pref[j + 1] - pref[a] < thr:
                continue
            c0 = ser[k][1]
            c1 = ser[j][1]
            if c0 <= 0 or c1 <= 0:
                continue
            rets.append((c1 / c0 - 1.0) * 100.0)
        if len(rets) >= REGIME_MIN_SYMS:
            merged[t] = {"med60": round(_median(rets), 4), "n": len(rets)}
            fresh_minutes.add(t)
            info["fresh"] += 1

    cutoff = end_m - REGIME_KEEP_MIN * 60
    merged = {m: v for m, v in merged.items() if m >= cutoff}
    newest = max(merged) if merged else None
    info["ok"] = end_m in fresh_minutes
    info["source"] = "fresh" if fresh_minutes else ("cache" if merged else "none")
    info["minutes"] = len(merged)
    if newest is not None:
        info["n_last"] = merged[newest].get("n")
        info["med60_last"] = merged[newest].get("med60")
    info["elapsed_ms"] = int((time.monotonic() - t0) * 1000)
    if verbose:
        print("  regime med60=%s (n=%s, fresh=%d, %dms)" % (
            info["med60_last"], info["n_last"], info["fresh"], info["elapsed_ms"]))
    return merged, info


# ------------------------------------------------------------------- state

def empty_state(track, started_iso):
    return {
        "version": STATE_VERSION,
        "track": track,
        "forward_started_at": started_iso,
        "last_run_at": None,
        "run_count": 0,
        "symbol_first_seen": {},
        "last_signal_ts": {},
        "bar_seen": {},
        "day_signals": {},
        "pending": [],
        "open": [],
        "closed": [],
        "expired": [],
        "stats": {
            "signals_detected": 0,
            "entries": 0,
            "no_fill": 0,
            "n_closed": 0,
            "wins": 0,
            "losses": 0,
            "sum_pnl_pct": 0.0,
            "recommended_n": 0,
            "recommended_sum_pnl_pct": 0.0,
            "exit_reasons": {},
            # PATCH(#1): 범위 회계 — stats 는 lifetime, closed 배열은 마지막 CLOSED_KEEP 창.
            "records_kept": 0,
            "settled_dropped_n": 0,
            "settled_dropped_sum_pnl_pct": 0.0,
            "no_fill_dropped_n": 0,
        },
        "last_status": None,
        "trade_seq": 0,
    }


def load_state(path, track, started_iso):
    """장부를 읽는다 → (state, recovered)

    2026-12-01 사고 수정: 종전에는 "파일 없음"과 "첫 시작"을 구분하지 않아, 공유 마운트에서
    엔트리가 잠깐 사라진 회차가 2,464청산 장부를 0건으로 덮어썼다. 지금은
      ① 파일이 없으면 `.lastgood`(직전 정상본)을 먼저 살린다 — 5분 전 상태로 자동 복구
      ② 내용이 깨졌으면 원본을 corrupt 로 옮겨 보존(종전과 동일) — 빈 값으로 덮어쓰지 않는다.
    """
    path = Path(path)
    state, why = read_state_file(path, track)
    if state is not None:
        base = empty_state(track, state.get("forward_started_at") or started_iso)
        for k, v in base.items():
            state.setdefault(k, v)
        for k, v in base["stats"].items():
            state["stats"].setdefault(k, v)
        return state, False
    if why == "missing":
        lg, _why_lg = read_state_file(lastgood_path(path), track, tries=1)
        if lg is not None and ledger_key(lg)["n_closed"] > 0:
            base = empty_state(track, lg.get("forward_started_at") or started_iso)
            for k, v in base.items():
                lg.setdefault(k, v)
            for k, v in base["stats"].items():
                lg["stats"].setdefault(k, v)
            _guard_log(path.parent, {"event": "lastgood_restore", "file": path.name,
                                     "why": "state file missing",
                                     "restored": ledger_key(lg)})
            print("forward_tracker: state 파일이 없다 — .lastgood 에서 %d청산 장부로 복구(%s)"
                  % (ledger_key(lg)["n_closed"], path.name), file=sys.stderr)
            return lg, True
        # .lastgood 도 없으면 정말 처음 시작하는 트랙이다
        return empty_state(track, started_iso), False
    # 내용을 읽을 수 없다(파싱/트랙불일치/IO) — 원본은 옮겨 보존하고 새 상태로 출발한다.
    #   이 새 상태를 저장할지는 guarded_save 가 따로 판단한다(급감이면 저장 자체를 막는다).
    try:
        dst = path.with_name("%s.corrupt-%s.json" % (
            path.stem, datetime.now(KST).strftime("%Y%m%d%H%M%S")))
        path.replace(dst)
        kept = dst.name
    except Exception:
        kept = None
    _guard_log(path.parent, {"event": "corrupt_state", "file": path.name, "why": why,
                             "kept_as": kept})
    print("forward_tracker: state 파일을 읽을 수 없다(%s) — %s" % (why, kept), file=sys.stderr)
    return empty_state(track, started_iso), True


# --------------------------------------------------------------- core steps

# ────────────────────────────────────── PATCH(82차 트랙B #1): 확정 원장 보존
ARCHIVE_FIELDS = ("id", "track", "strategy", "symbol", "signal_bar_ts", "entry_ts",
                  "entry_price", "exit_ts", "exit_price", "exit_reason", "pnl_pct",
                  "hold_sec", "status", "settled_at")


def _archive_path():
    base = Path(ARCHIVE_DIR) if ARCHIVE_DIR else Path(".")
    return base / CLOSED_ARCHIVE_FILE


def _archive_ids():
    """아카이브에 이미 기록된 고유 ID 집합(+행수). 재시작 중복 기록을 막는 근거."""
    ids, n = set(), 0
    try:
        with open(_archive_path(), encoding="utf-8") as fh:
            for line in fh:
                n += 1
                try:
                    rec = json.loads(line)
                except ValueError:
                    continue
                tid = rec.get("id")
                if tid:
                    ids.add(tid)
    except OSError:
        pass
    return ids, n


def _archive_dropped(dropped):
    """절단으로 창 밖으로 밀려난 closed 레코드를 append-only JSONL 에 남긴다.

    · **고유 ID(trade id)** 를 보존 단위로 쓴다. 이미 아카이브에 있는 ID 는 다시 쓰지 않는다
      (아카이브 기록 후 state 저장 전에 죽어 재시작해도 중복이 생기지 않는다).
    · flush + fsync 후 반환 — write 도중 중단에서 줄이 깨지지 않게 한다(깨진 줄은 읽을 때 건너뛴다).
    · 실패해도 트랙 동작을 막지 않는다(원장은 보조). 다만 기록 건수를 stats 에 남긴다.
    """
    if not dropped:
        return 0, 0
    try:
        path = _archive_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        known, _n = _archive_ids()
        new = [r for r in dropped if r.get("id") and r.get("id") not in known]
        skipped = len(dropped) - len(new)
        if new:
            need_nl = False
            try:
                if path.exists() and path.stat().st_size > 0:
                    with open(path, "rb") as rf:
                        rf.seek(-1, 2)
                        need_nl = rf.read(1) != b"\n"
            except OSError:
                need_nl = False
            with open(path, "a", encoding="utf-8") as fh:
                if need_nl:            # 부분 write 로 끊긴 마지막 줄과 새 레코드가 붙지 않게
                    fh.write("\n")
                for rec in new:
                    rec = dict(rec)
                    rec["archived_at"] = iso(time.time())
                    rec["archive_reason"] = "closed_keep_rotation"
                    fh.write(json.dumps(rec, ensure_ascii=False, sort_keys=False) + "\n")
                fh.flush()
                try:
                    os.fsync(fh.fileno())
                except OSError:
                    pass
        return len(new), skipped
    except OSError:
        return 0, 0


def truncate_closed(state):
    """`state['closed']` 를 CLOSED_KEEP 창으로 자르면서 **버려진 양을 회계**한다.

    PATCH(#1) 단일화: 이 함수가 유일한 절단 지점이다. 절단 전에
      ① 확정(pnl 있음)/no_fill 을 구분해 합계·건수를 stats 에 누적하고
      ② 버려진 레코드를 append-only 아카이브에(ID 기준 중복 없이) 쓴다.
    따라서 `stats.n_closed == (창 안 확정) + stats.settled_dropped_n` 이 항상 성립하고,
    `stats.n_closed == 600건 창 확정 + 아카이브 확정 + 이관 전 미복원` 으로 닫힌다.
    """
    closed = state.get("closed") or []
    st = state.setdefault("stats", {})
    for key, default in (("records_kept", 0), ("settled_dropped_n", 0),
                         ("settled_dropped_sum_pnl_pct", 0.0), ("no_fill_dropped_n", 0),
                         ("archive_rows_written", 0), ("archive_dup_skipped", 0)):
        st.setdefault(key, default)
    if len(closed) <= CLOSED_KEEP:
        st["records_kept"] = len(closed)
        return 0
    dropped = closed[:-CLOSED_KEEP]
    settled = [t for t in dropped if t.get("pnl_pct") is not None]
    st["settled_dropped_n"] = int(st["settled_dropped_n"]) + len(settled)
    st["settled_dropped_sum_pnl_pct"] = round(
        float(st["settled_dropped_sum_pnl_pct"])
        + sum(float(t["pnl_pct"]) for t in settled), 4)
    st["no_fill_dropped_n"] = int(st["no_fill_dropped_n"]) + (len(dropped) - len(settled))
    written, skipped = _archive_dropped(dropped)
    st["archive_rows_written"] = int(st["archive_rows_written"]) + written
    st["archive_dup_skipped"] = int(st["archive_dup_skipped"]) + skipped
    state["closed"] = closed[-CLOSED_KEEP:]
    st["records_kept"] = len(state["closed"])
    return len(dropped)


# ─── 2026-11-30 P122(D4): 과거 확정 거래의 비용 기준 소급 교정 ────────────────────
def recompute_cost_basis(state, cfg, archive_path=None, dry_run=False, micro_db=None,
                         only_track=None):
    """확정 거래의 순손익을 **실측 왕복비용** 기준으로 다시 계산해 장부를 맞춘다.

    왜 소급하나: GEN3 원장은 0.20% 고정비용으로 청산해 왔고, 그것은 실측(0.478~0.506%)의
    절반 이하였다. 이미 쌓인 2,400여 건을 그대로 두면 "전략이 얼마나 지는가"가 계속 낙관적으로
    보인다(감사 D4). 종전 값은 각 행의 `pnl_pct_cost0p20` 에 그대로 보존한다(지우지 않는다).

    범위·기준(보고에 그대로 적는다)
      · 보존 창(state['closed'])과 절단 아카이브(forward_trades_closed_archive.jsonl)의 **같은 트랙 전부**
      · 거래별 비용 = 판단 시각에 받아 둔 5분 호가 버킷 스프레드 + 수수료 0.10%; 없으면 실측 중앙값 0.4782%
      · 검증: 구 0.20% 로 재계산한 값이 저장된 pnl_pct 와 0.01%p 안에서 같아야만 그 행을 교정한다
        (진입·청산 가격이 비정상인 행은 손대지 않고 `cost_recompute_skipped` 로 남긴다)
    반환: 요약 dict(건수·합계·변경 전/후).
    """
    track = only_track or state.get("track") or cfg.get("track")
    old_cost = roundtrip_cost_pct(cfg)
    out = dict(track=track, old_cost_pct=round(old_cost, 4), rows_kept=0, rows_archive=0,
               changed=0, skipped=0, sum_before=0.0, sum_after=0.0,
               changed_kept=0, changed_archive=0, sum_before_kept=0.0, sum_after_kept=0.0,
               sum_before_archive=0.0, sum_after_archive=0.0,
               measured=0, benchmark=0, wins_before=0, wins_after=0, dry_run=bool(dry_run))
    st = state.setdefault("stats", {})

    def _one(tr):
        """한 레코드 교정. (changed, before, after)

        `before` 는 **구 0.20%% 기준값** 이다 — 이미 소급된 행은 `pnl_pct_cost0p20` 에 보존된 값을
        기준으로 삼아 재실행해도 같은 결과가 나오게 한다(idempotent).
        """
        if tr.get("status") != "closed" or tr.get("pnl_pct") is None:
            return False, None, None
        legacy = tr.get("pnl_pct_cost0p20")
        stored = float(tr["pnl_pct"])
        ent, ext = tr.get("entry_price"), tr.get("exit_price")
        pre_cost = None
        if legacy is not None:
            before = float(legacy)                      # 구 0.20% 기준값
            chk = pnl_with_cost_pct(ent, ext, old_cost)
        elif tr.get("cost_pct") is not None:
            # 이관 후 실측으로 계산된 신규 거래 — 자기 비용으로만 재검증한다(구 값 없음).
            before = stored
            pre_cost = float(tr["cost_pct"])
            chk = pnl_with_cost_pct(ent, ext, pre_cost)
        else:
            before = stored
            chk = pnl_with_cost_pct(ent, ext, old_cost)
        if chk is None or abs(chk - before) > 0.01:
            out["skipped"] += 1
            tr["cost_recompute_skipped"] = "entry/exit 불일치(old=%.3f, calc=%s)" % (
                before, ("%.3f" % chk) if chk is not None else "None")
            return False, before, before
        dec = tr.get("decision_epoch") or tr.get("entry_ts_epoch")
        if pre_cost is not None:
            cost, src, bp = (pre_cost, tr.get("cost_src") or "stored:cost_pct",
                             tr.get("cost_spread_bp"))
        else:
            cost, src, bp = trade_cost_pct(cfg, tr.get("symbol"), dec, db_path=micro_db)
        after = pnl_with_cost_pct(ent, ext, cost)
        if after is None:
            out["skipped"] += 1
            return False, before, before
        if pre_cost is None:
            tr.setdefault("pnl_pct_cost0p20", round(before, 3))
        tr["pnl_pct"] = round(after, 3)
        tr["cost_pct"] = round(float(cost), 4)
        tr["cost_src"] = src
        tr["cost_spread_bp"] = (round(float(bp), 3) if bp is not None else None)
        if src.startswith("measured"):
            out["measured"] += 1
        else:
            out["benchmark"] += 1
        return True, before, after

    for tr in state.get("closed") or []:
        if tr.get("pnl_pct") is None or tr.get("status") != "closed":
            continue
        out["rows_kept"] += 1
        ch, b, a = _one(tr)
        if b is not None:
            out["sum_before_kept"] += b
            out["sum_after_kept"] += a
            out["wins_before"] += 1 if b > 0 else 0
            out["wins_after"] += 1 if a > 0 else 0
        if ch:
            out["changed"] += 1
            out["changed_kept"] += 1

    # ── 절단 아카이브도 같은 기준으로 맞춘다(04시 보고·이력 집계가 이 파일을 직접 읽는다).
    arch_rows = []
    if archive_path:
        try:
            with open(archive_path, encoding="utf-8", errors="replace") as fh:
                for line in fh:
                    raw = line.rstrip("\n")
                    if not raw.strip():
                        continue
                    try:
                        arch_rows.append([raw, json.loads(raw)])
                    except Exception:
                        arch_rows.append([raw, None])
        except OSError:
            arch_rows = []
    for pair in arch_rows:
        tr = pair[1]
        if not isinstance(tr, dict) or tr.get("track") != track:
            continue
        if tr.get("status") != "closed" or tr.get("pnl_pct") is None:
            continue
        out["rows_archive"] += 1
        ch, b, a = _one(tr)
        if b is not None:
            out["sum_before_archive"] += b
            out["sum_after_archive"] += a
            out["wins_before"] += 1 if b > 0 else 0
            out["wins_after"] += 1 if a > 0 else 0
        if ch:
            out["changed"] += 1
            out["changed_archive"] += 1
            pair[0] = json.dumps(tr, ensure_ascii=False)
    out["sum_before"] = round(out["sum_before_kept"] + out["sum_before_archive"], 4)
    out["sum_after"] = round(out["sum_after_kept"] + out["sum_after_archive"], 4)
    out["sum_before_kept"] = round(out["sum_before_kept"], 4)
    out["sum_after_kept"] = round(out["sum_after_kept"], 4)
    out["sum_before_archive"] = round(out["sum_before_archive"], 4)
    out["sum_after_archive"] = round(out["sum_after_archive"], 4)

    if not dry_run:
        # stats 재계산 — 항등식(stats.sum = 창 + 아카이브)을 유지한다.
        st["settled_dropped_sum_pnl_pct"] = out["sum_after_archive"]
        st["sum_pnl_pct"] = round(out["sum_after"], 4)
        st["recommended_sum_pnl_pct"] = round(out["sum_after"], 4)
        st["wins"] = int(out["wins_after"])
        st["losses"] = int(out["rows_kept"] + out["rows_archive"] - out["wins_after"])
        st["cost_model"] = dict(
            version="measured_cost/1.0.0", applies_to=track,
            basis="판단 시각에 받아 둔 5분 호가 버킷 스프레드 + 수수료 0.10%(왕복)",
            benchmark_pct=float(cfg.get("cost_benchmark_pct") or COST_BENCHMARK_PCT),
            benchmark_note=("마이크로 원장(11-27 20:47~) 이전 구간은 실측 중앙값으로 표기"
                            "(11-28 테이커 실측 왕복 중앙 0.506%)"),
            legacy_field="pnl_pct_cost0p20",
            previous_cost_pct=round(old_cost, 4),
            recomputed_at=iso(int(time.time())),
            scope=("보존 창 %d건 + 절단 아카이브 %d건(같은 트랙 전부)"
                   % (out["rows_kept"], out["rows_archive"])),
            n_changed=out["changed"], n_skipped=out["skipped"],
            n_measured=out["measured"], n_benchmark=out["benchmark"],
            sum_before_pct=out["sum_before"], sum_after_pct=out["sum_after"],
            note=("청산 규칙·진입 규칙은 건드리지 않았다. 비용만 실측으로 바꾼 재계산이다."))
        # 아카이브 재작성(백업은 호출자가 먼저 뜼는다).
        if archive_path and out["changed_archive"]:
            tmp = str(archive_path) + ".tmp"
            with open(tmp, "w", encoding="utf-8") as fh:
                for raw, _obj in arch_rows:
                    fh.write(raw + "\n")
            os.replace(tmp, archive_path)
    return out


def reconcile_state(state, archive_ids=None):
    """stats(lifetime) ↔ 창 ↔ 아카이브를 항등식으로 검사한다(PATCH #1 근거).

    archive_ids 를 주면 "떨어진 모든 확정 레코드가 아카이브에 있는가"까지 본다.
    """
    st = state.get("stats") or {}
    closed = state.get("closed") or []
    settled = [t for t in closed if t.get("pnl_pct") is not None]
    retained_sum = round(sum(float(t["pnl_pct"]) for t in settled), 4)
    retained_wins = sum(1 for t in settled if t["pnl_pct"] > 0)
    retained_losses = sum(1 for t in settled if t["pnl_pct"] <= 0)
    d_n = int(st.get("settled_dropped_n") or 0)
    d_sum = float(st.get("settled_dropped_sum_pnl_pct") or 0.0)
    n = int(st.get("n_closed") or 0)
    checks = {
        "n_closed_eq_retained_plus_dropped": n == len(settled) + d_n,
        "sum_eq_retained_plus_dropped": abs(float(st.get("sum_pnl_pct") or 0.0)
                                            - (retained_sum + d_sum)) < 0.02,
        "exit_reasons_sum_eq_n_closed": sum(int(v) for v in (st.get("exit_reasons") or {}).values()) == n,
        "record_window_not_over_cap": len(closed) <= CLOSED_KEEP,
        "wins_losses_eq_n_closed": int(st.get("wins") or 0) + int(st.get("losses") or 0) == n,
        "window_ids_unique": len({t.get("id") for t in closed}) == len(closed),
    }
    if archive_ids is not None:
        checks["dropped_ids_all_archived"] = d_n <= len(archive_ids)
    return {"track": state.get("track"),
            "lifetime": {"n_closed": n, "sum_pnl_pct": st.get("sum_pnl_pct"),
                         "wins": st.get("wins"), "losses": st.get("losses")},
            "window": {"records": len(closed), "settled": len(settled),
                       "settled_sum_pnl_pct": retained_sum, "settled_wins": retained_wins,
                       "settled_losses": retained_losses},
            "dropped": {"settled_dropped_n": d_n, "settled_dropped_sum_pnl_pct": d_sum,
                        "no_fill_dropped_n": int(st.get("no_fill_dropped_n") or 0)},
            "migration": st.get("migration"),
            "checks": checks, "ok": all(checks.values())}


def settle_open(state, db, now_ep, verbose=False):
    """Settle open trades on bars inside (entry_ts, entry_ts + hold]."""
    cfg = TRACKS[state["track"]]
    hold_sec = int(cfg.get("hold_sec", HOLD_SEC))
    hold_label = "%d분 만기" % max(1, hold_sec // 60)
    still_open = []
    closed_now = []
    for tr in state["open"]:
        entry_ep = tr["entry_ts_epoch"]
        entry_px = tr["entry_price"]
        sl_price = tr["sl_price"]
        tp_price = tr["tp_price"]
        window_end = entry_ep + hold_sec
        bars = [b for b in db.bars(tr["symbol"], entry_ep) if entry_ep < b[0] <= window_end]

        exit_price = None
        exit_ep = None
        reason = None
        mfe = 0.0
        mae = 0.0

        for b in bars:
            ts, o, h, l, c, _v, _tp = b
            up = (h / entry_px - 1.0) * 100.0
            down = (l / entry_px - 1.0) * 100.0
            if up > mfe:
                mfe = up
            if down < mae:
                mae = down
            # stop-loss first: never assume the optimistic branch
            if o <= sl_price:
                exit_price, exit_ep, reason = o, ts, "SL(갭)"
                break
            if l <= sl_price:
                exit_price, exit_ep, reason = sl_price, ts, "SL"
                break
            if o >= tp_price:
                exit_price, exit_ep, reason = o, ts, "TP(갭)"
                break
            if h >= tp_price:
                exit_price, exit_ep, reason = tp_price, ts, "TP"
                break

        if exit_price is None:
            if now_ep >= window_end:
                if bars:
                    exit_price, exit_ep, reason = bars[-1][4], bars[-1][0], hold_label
                else:
                    fallback = db.last_bar(tr["symbol"], min(now_ep, window_end))
                    if fallback is None:
                        # no pricing at all: keep it open, retried next run
                        still_open.append(tr)
                        continue
                    exit_price, exit_ep, reason = fallback[4], fallback[0], hold_label + "(데이터 공백)"
            else:
                # window still open; refresh mark-to-market only
                last = bars[-1][4] if bars else tr.get("entry_price")
                tr["last_price"] = last
                tr["unrealized_pct"] = round(
                    net_pnl_pct(tr, last) if last else 0.0, 3
                )
                tr["mfe_pct"] = round(mfe, 3)
                tr["mae_pct"] = round(mae, 3)
                still_open.append(tr)
                continue

        net_entry = tr["net_entry_price"]
        # P122(D4): 체결 때 확정한 이 거래의 편도 슬리피지(실측 스프레드)를 쓴다.
        #   없다면(도입 전 체결·구장부) 이제 계산해 넣는다. 비용 기준이 달라졌으면 net_entry 도 다시 만든다
        #   (GEN3 의 TP/SL 은 ±50% 로 실질 미발동이라 포지션 판정이 바뀌지 않는다).
        slip_used = tr.get("slip_used")
        if slip_used is None:
            if cfg.get("cost_mode") == "measured":
                cost_pct, cost_src, sp_bp = trade_cost_pct(
                    cfg, tr.get("symbol"), tr.get("decision_epoch") or tr.get("entry_ts_epoch"))
                slip_used = slip_from_cost(cfg, cost_pct)
                tr["cost_pct"], tr["cost_src"] = round(float(cost_pct), 4), cost_src
                if sp_bp is not None:
                    tr["cost_spread_bp"] = round(float(sp_bp), 3)
                tr["slip_used"] = round(slip_used, 8)
                tr["net_entry_price"] = round(
                    float(entry_px) * (1.0 + cfg["fee_entry"]) * (1.0 + slip_used), 8)
                net_entry = tr["net_entry_price"]
            else:
                slip_used = cfg["slip"]
        slip_used = float(slip_used)
        exit_net = (
            exit_price
            * (1.0 - cfg["fee_exit"])
            * (1.0 - slip_used)
            * (1.0 - cfg["tax_exit"])
        )
        pnl = (exit_net / net_entry - 1.0) * 100.0
        tr.update({
            "status": "closed",
            "exit_ts": iso(exit_ep),
            "exit_ts_epoch": exit_ep,
            "exit_price": round(exit_price, 8),
            "exit_reason": reason,
            "pnl_pct": round(pnl, 3),
            "hold_sec": int(exit_ep - entry_ep),
            "mfe_pct": round(mfe, 3),
            "mae_pct": round(mae, 3),
            "settled_at": iso(now_ep),
        })
        stats = state["stats"]
        stats["n_closed"] += 1
        if pnl > 0:
            stats["wins"] += 1
        else:
            stats["losses"] += 1
        stats["sum_pnl_pct"] = round(stats["sum_pnl_pct"] + pnl, 4)
        if tr.get("recommendable"):
            stats["recommended_n"] += 1
            stats["recommended_sum_pnl_pct"] = round(
                stats["recommended_sum_pnl_pct"] + pnl, 4
            )
        stats["exit_reasons"][reason] = stats["exit_reasons"].get(reason, 0) + 1
        state["closed"].append(tr)
        closed_now.append(tr)
        if verbose:
            print("  closed %s %s %s %.3f%% (%s)" % (
                tr["symbol"], tr["entry_ts"], tr["exit_ts"], pnl, reason))

    state["open"] = still_open
    truncate_closed(state)          # PATCH(#1): 절단 + 버려진 확정 회계/아카이브
    return closed_now


def net_pnl_pct(tr, price):
    net_entry = tr["net_entry_price"]
    if not net_entry:
        return 0.0
    return (price / net_entry - 1.0) * 100.0


def trade_decision_epoch(tr):
    """그 신호를 **실제로 확정한 시각**(decision_at) — 없으면 구 필드(signal_confirmed_epoch)."""
    v = tr.get("decision_epoch")
    if v is None:
        v = tr.get("signal_confirmed_epoch")
    return int(v) if v is not None else None


def causal_violations(tr, entry_epoch=None):
    """인과 순서(bar_close_at ≤ first_received_at ≤ decision_at ≤ executable_entry_at) 위반 목록.

    각 값이 없으면 그 비교는 건너뛴다(값을 지어내지 않는다). 반환: 위반 문자열 리스트.
    """
    out = []
    bar_close = tr.get("bar_close_epoch")
    if bar_close is None and tr.get("signal_bar_epoch") is not None:
        bar_close = int(tr["signal_bar_epoch"]) + 60
    first = tr.get("first_received_epoch")
    dec = trade_decision_epoch(tr)
    ent = entry_epoch if entry_epoch is not None else tr.get("entry_ts_epoch")
    if bar_close is not None and first is not None and int(first) < int(bar_close):
        out.append("first_received_at < bar_close_at")
    if first is not None and dec is not None and int(dec) < int(first):
        out.append("decision_at < first_received_at")
    if dec is not None and ent is not None and int(ent) < int(dec):
        out.append("entry_bar_ts < decision_at")
    return out


def pre_capture_ok(signal_epoch, decision_epoch, event_epoch):
    """사전 포착 성공의 인과 조건.

    사건이 **확정(decision) 이후에 시작**해야 '사전 포착'이다. 사건이 이미 진행 중인데
    그 봉에서 신호가 확정된 경우(decision ≥ event_ts)는 사후 추격이므로 성공으로 세지 않는다.
    """
    if signal_epoch is None or decision_epoch is None or event_epoch is None:
        return False
    return int(decision_epoch) < int(event_epoch)


def _stamp_decision_fields(tr, decision_ep):
    """체결된 거래에도 signal_id·decision_ts·expire_ts 를 남긴다(2026-11-26 #19217 기록 필드).

    신규 신호는 생성 시점에 이미 갖고 있다. 이 패치 이전에 생성되어 pending 이던 거래가
    체결되는 경우에도 같은 키로 장부를 읽을 수 있도록, 기록된 decision_at 에서만 채운다
    (추정한 시각을 만들지 않는다). no_fill_reason 은 무체결일 때만 쓴다(체결결과는 None).
    """
    backfilled = False
    if not tr.get("signal_id"):
        tr["signal_id"] = tr.get("id")
        backfilled = True
    if not tr.get("decision_ts"):
        tr["decision_ts"] = tr.get("decision_at") or (iso(decision_ep) if decision_ep is not None else None)
        backfilled = True
    if not tr.get("expire_ts"):
        tr["expire_ts"] = (iso(int(decision_ep) + PENDING_MAX_SEC)
                           if decision_ep is not None else None)
        backfilled = True
    if "no_fill_reason" not in tr:
        tr["no_fill_reason"] = None
    if backfilled:
        tr["record_fields_backfilled"] = True
    return tr


def _stamp_no_fill_fields(tr, reason, decision_ep):
    """무체결로 종결되는 거래에 4개 기록 필드를 **빠짐없이** 남긴다(2026-11-26 #19217).

    신규 신호는 생성 시점(_scan_symbol)에 이미 4개 필드를 갖는다. 이 함수는
    ① 신규 신호에도 사유를 확정하고 ② 이 패치 **이전에** 생성되어 아직 pending 이던
    거래(장부에 decision_at·id 가 있다)에도 기록 필드를 채운다. 후자의 경우에는
    기록을 분명히 구분하기 위해 `no_fill_fields_backfilled=true` 를 함께 남긴다.
    ※ 기존 누적 76건 중 세부가 없어 아카이브로 밀려난 63건은 **건드리지 않는다**(미확인 유지).
    """
    backfilled = False
    if not tr.get("signal_id"):
        tr["signal_id"] = tr.get("id")
        backfilled = True
    if not tr.get("decision_ts"):
        tr["decision_ts"] = tr.get("decision_at") or (iso(decision_ep) if decision_ep is not None else None)
        backfilled = True
    if not tr.get("expire_ts"):
        tr["expire_ts"] = (iso(int(decision_ep) + PENDING_MAX_SEC)
                           if decision_ep is not None else None)
        backfilled = True
    tr["no_fill_reason"] = reason
    if backfilled:
        tr["no_fill_fields_backfilled"] = True
    return tr


def fill_pending(state, db, now_ep, cfg, verbose=False):
    """Entry = OPEN of the first bar starting at/after **decision_at**(신호 확정 시각).

    P0-3(2026-11-19): 체결 봉은 `decision_at` 이후에 **시작하는** 봉만 쓴다. 봉 마감·최초
    수신·확정보다 앞선 봉 시가로 체결하는 일은 없어야 하며, 그 위반은 `causal_violations`
    로 남긴다(추정으로 고치지 않고 기록한다).
    """
    sl_pct = float(cfg.get("sl_pct", SL_PCT))
    tp_pct = float(cfg.get("tp_pct", TP_PCT))
    hold_sec = int(cfg.get("hold_sec", HOLD_SEC))
    still_pending = []
    filled = []
    for tr in state["pending"]:
        decision_ep = trade_decision_epoch(tr)
        if decision_ep is None:                      # 결정 시각이 없는 장부는 체결하지 않고 종결
            tr["status"] = "no_fill"
            _stamp_no_fill_fields(tr, "decision_at(확정 시각)이 없어 체결 시점을 정할 수 없음", None)
            tr["resolved_at"] = iso(now_ep)
            state["stats"]["no_fill"] += 1
            state["closed"].append(tr)
            continue
        # decision_at 이후에 시작하는 가장 이른 1분봉 = ceil_minute(decision) (동시각 허용)
        fill_after = max(ceil_minute(decision_ep), decision_ep)
        bars = [b for b in db.bars(tr["symbol"], fill_after) if b[0] >= fill_after]
        bars = [b for b in bars if b[0] + 60 <= now_ep]
        if bars:
            bar = bars[0]
            _stamp_decision_fields(tr, decision_ep)
            entry_price = bar[1] if bar[1] > 0 else bar[4]
            # P122(D4): 이 거래의 왕복비용을 **지금** 확정해 둔다(청산 때까지 값이 변하지 않는다).
            #   실측 미가용 구간은 benchmark 로 표기되고 `cost_src` 에 사유가 남는다.
            cost_pct, cost_src, spread_bp = trade_cost_pct(cfg, tr.get("symbol"), decision_ep)
            slip_used = slip_from_cost(cfg, cost_pct)
            net_entry = (
                entry_price
                * (1.0 + cfg["fee_entry"])
                * (1.0 + slip_used)
            )
            tr.update({
                "status": "open",
                "entry_ts": iso(bar[0]),
                "entry_ts_epoch": bar[0],
                "entry_price": round(entry_price, 8),
                "net_entry_price": round(net_entry, 8),
                "slip_used": round(slip_used, 8),
                "cost_pct": round(float(cost_pct), 4),
                "cost_src": cost_src,
                "cost_spread_bp": (round(float(spread_bp), 3) if spread_bp is not None else None),
                "sl_price": round(net_entry * (1.0 - sl_pct / 100.0), 8),
                "tp_price": round(net_entry * (1.0 + tp_pct / 100.0), 8),
                "entry_delay_sec": int(bar[0] - tr["signal_bar_epoch"]),
                "entry_after_decision_sec": int(bar[0] - decision_ep),
                "entry_causal_ok": not causal_violations(tr, bar[0]),
                "causal_violations": causal_violations(tr, bar[0]),
                "timeout_at": iso(bar[0] + hold_sec),
                # recv_ts(체결 기록): 주문확정과 체결관측을 같은 키로 남긴다.
                "fill_first_received_at": tr.get("first_received_at"),
                "fill_confirmed_at": iso(now_ep),
                "fill_confirmed_epoch": int(now_ep),
                "fill_lag_sec": int(now_ep - (bar[0] + 60)),
            })
            state["stats"]["entries"] += 1
            state["open"].append(tr)
            filled.append(tr)
            if verbose:
                print("  filled %s at %s (delay %ss)" % (
                    tr["symbol"], tr["entry_ts"], tr["entry_delay_sec"]))
            continue
        # nothing tradable yet
        if now_ep - decision_ep > PENDING_MAX_SEC:
            tr["status"] = "no_fill"
            _stamp_no_fill_fields(tr, "확정 후 %d초 안에 체결할 새 봉이 없음" % PENDING_MAX_SEC,
                                  decision_ep)
            tr["resolved_at"] = iso(now_ep)
            state["stats"]["no_fill"] += 1
            state["closed"].append(tr)
            if verbose:
                print("  no_fill %s" % tr["symbol"])
            continue
        still_pending.append(tr)
    state["pending"] = still_pending
    truncate_closed(state)          # PATCH(#1)
    return filled


def _scan_symbol(state, db, cfg, sym, now_ep, window_start, since, evaluator,
                 open_syms, pending_syms, ctx=None, verbose=False):
    """Walk one symbol. Returns (scanned, dense, new_trade_or_None)."""
    # first observation of this symbol (proves no backfill bias)
    if sym not in state["symbol_first_seen"]:
        state["symbol_first_seen"][sym] = iso(now_ep)
    if sym in open_syms or sym in pending_syms:
        return False, False, None
    if sym.startswith("KRW-USDT") or sym.startswith("KRW-USDC"):
        return False, False, None
    bars = db.bars(sym, since)
    if len(bars) < cfg.get("min_bars", 62):
        return True, False, None
    if cfg.get("day_seed"):
        ctx = dict(ctx or {}, symbol=sym)
    if cfg.get("strategy") == "WAVE" and ctx is not None:
        ctx = dict(ctx, symbol=sym,
                   day_open=(ctx.get("open_map") or {}).get(sym))
    last_sig = state["last_signal_ts"].get(sym)
    last_sig_ep = parse_dt(last_sig) if last_sig else None
    seen = state.setdefault("bar_seen", {})
    cap = int(cfg.get("max_per_day") or 0)
    # newest eligible bar last, so pick the freshest match
    for i in range(len(bars) - 1, int(cfg.get("scan_min_idx", 60)), -1):
        ts = bars[i][0]
        if ts < window_start:
            break        # bars are ascending: everything earlier is outside the window too
        if ts + 60 > now_ep:
            continue     # in-progress bar
        # 봉 최초 관측 시각(recv_ts). 이 종목에서 가장 새 봉을 처음 본 실행을 기억한다.
        ent = seen.get(sym)
        if ent is None or ts > ent[0]:
            seen[sym] = [ts, int(now_ep)]
            ent = seen[sym]
        if last_sig_ep is not None and ts - last_sig_ep < COOLDOWN_SEC:
            break
        if cap and int((state.get("day_signals") or {}).get(day_key(cfg, ts), 0)) >= cap:
            break        # 일일 예산 소진 — 그날은 더 만들지 않는다(FIFO)
        metrics = evaluator(bars, i, ctx)
        if not metrics:
            continue
        ok_session, sess_reason = session_state(ts, cfg["session"])
        liq = liquidity_value(bars, i, cfg)
        ok_liq = liq >= cfg["liquidity_min"]
        notes = []
        if not ok_session:
            notes.append(sess_reason)
        if not ok_liq:
            notes.append("유동성 부족(%.2f억)" % (liq / 1e8))
        # 30차 P1-C: 데이터 지연 게이트. 봉 마감 → 이 신호를 실제로 판단한 지금까지의 초를 잰다.
        #   상한을 넘으면 **신호를 만들지 않고** expired 로 남긴다(누락 수치는 별도 보존 — 사후에
        #   '얼마를 놓쳤는지'를 셀 수 있지만, 사전포착 적중률 분자에는 절대 넣지 않는다).
        stale_max = cfg.get("stale_max_sec")
        staleness = int(now_ep - (ts + 60))
        if stale_max is not None and staleness > int(stale_max):
            exp = state.setdefault("expired", [])
            exp.append({
                "track": cfg["track"], "symbol": sym, "signal_bar_ts": iso(ts),
                "signal_bar_epoch": ts, "bar_close_epoch": ts + 60,
                "first_received_epoch": int(now_ep), "decision_epoch": int(now_ep),
                "staleness_sec": staleness, "stale_max_sec": int(stale_max),
                "would_be": dict(metrics=metrics, signal_bar_close=round(bars[i][4], 8),
                                 ref_price=round(bars[i][4], 8)),
                "reason": "stale_gate: 판단 시점 데이터 지연이 상한을 넘음(신호 아님)",
            })
            if len(exp) > 500:
                del exp[:-500]
            st = state.setdefault("stats", {})
            st["expired_stale"] = int(st.get("expired_stale") or 0) + 1
            state["last_expired"] = {"at": iso(now_ep), "symbol": sym, "signal_bar": iso(ts),
                                     "staleness_sec": staleness}
            # 더 오래된 봉은 더 stale 하므로 이 종목 스캔을 끝낸다.
            break
        state["trade_seq"] += 1
        bar_close_ep = ts + 60
        exact = bool(ent and ent[0] == ts)
        first_recv = int(ent[1]) if exact else int(now_ep)
        _trade_id = "%s-%05d" % (cfg["track"], state["trade_seq"])
        return True, True, {
            "id": _trade_id,
            # 2026-11-26 #19217: no_fill 사유 보존 — 신규 신호부터 4개 필드를 **항상** 남긴다.
            #   signal_id = 원장 고유 신호 ID(= id), decision_ts = 판단 확정 시각,
            #   expire_ts = 체결 대기 만료 시각(확정 + PENDING_MAX_SEC), no_fill_reason = 결과 사유(무체결일 때).
            #   ※ 기록 필드 전용 — 체결·매매·신호 생성 로직은 바꾸지 않는다.
            "signal_id": _trade_id,
            "track": cfg["track"],
            "strategy": cfg["strategy"],
            "symbol": sym,
            "first_seen_at": state["symbol_first_seen"].get(sym, iso(now_ep)),
            "signal_bar_ts": iso(ts),
            "signal_bar_epoch": ts,
            "bar_close_at": iso(bar_close_ep),
            "bar_close_epoch": bar_close_ep,
            "signal_bar_close": round(bars[i][4], 8),
            "api_recv_ts": iso(now_ep),
            "signal_confirmed_at": iso(now_ep),
            "signal_confirmed_epoch": now_ep,
            # recv_ts(2026-11-19): 그 봉을 tracker가 처음 본 시각과 확정 시각.
            #   first_received_exact=False면 그 봉이 그 종목의 최신 관측봉이 아니어서
            #   보수적으로 이번 실행 시각을 썼다는 뜻(지연을 낙관적으로 줄이지 않는다).
            "first_received_at": iso(first_recv),
            "first_received_epoch": first_recv,
            "first_received_exact": exact,
            "confirmed_at": iso(now_ep),
            "confirmed_epoch": now_ep,
            # decision_at: 이 신호를 실제로 확정한 시각(체결 가능 시점의 기준).
            "decision_at": iso(now_ep),
            "decision_epoch": now_ep,
            "decision_ts": iso(now_ep),
            "expire_ts": iso(now_ep + PENDING_MAX_SEC),
            "no_fill_reason": None,
            "recv_lag_sec": int(now_ep - bar_close_ep),
            "first_recv_lag_sec": int(first_recv - bar_close_ep),
            # 30차 P1-C: 봉 종료 → 최초 수신 → 분석 가능(특징·판단) → 진입 가능 시각을 모두 보존.
            "analysis_available_epoch": int(now_ep),
            "entry_available_epoch": int((int(now_ep) // 60 + 1) * 60),
            "staleness_sec": int(now_ep - bar_close_ep),
            "stale_max_sec": cfg.get("stale_max_sec"),
            "metrics": metrics,
            "liquidity_turnover_60m": round(liq, 2),
            "recommendable": bool(ok_session and ok_liq),
            "recommend_note": "; ".join(notes) if notes else None,
            "roundtrip_cost_pct": roundtrip_cost_pct(cfg),
            "status": "pending",
        }
    return True, True, None


def detect_signals(state, db, now_ep, cfg, deadline, verbose=False,
                   state_dir=None, clock=None):
    """New signals only from bars inside the forward window and last 15 minutes.

    Scan order is hot-first: open/pending trades, then the 15-minute movers and
    turnover leaders, then recently collected symbols and fresh surge hits.
    Only after that does the rotating cursor walk the rest of the universe, so a
    run that hits its time budget still covers what can fire now, while the tail
    keeps advancing a slice per run instead of starving.
    """
    now_m = clock or time.monotonic
    started_ep = parse_dt(state["forward_started_at"])
    window_start = max(started_ep, now_ep - SIGNAL_WINDOW_SEC)
    info = {"scanned": 0, "dense": 0, "truncated": False, "universe": 0,
            "hot": 0, "hot_scanned": 0, "hot_signals": 0, "hot_order": []}
    if window_start >= now_ep:
        return [], info
    since = window_start - int(cfg.get("history_sec", LOOKBACK_MAX_SEC + 60))
    evaluator = EVALUATORS[cfg["strategy"]]
    open_syms = {t["symbol"] for t in state["open"]}
    pending_syms = {t["symbol"] for t in state["pending"]}
    ctx = {}
    if cfg.get("strategy") == "GEN2":
        ctx = {"drop_pct": cfg.get("drop_pct", -2.0),
               "turnover_max": cfg.get("turnover_max", 1e8),
               "turnover_min": cfg.get("turnover_min", 1e7)}
    if cfg.get("strategy") == "ZVOL":
        ctx = {"z_vol_min": cfg.get("z_vol_min", 2.5),
               "ret5_min": cfg.get("ret5_min", 1.0),
               "price_floor": cfg.get("price_floor", 10.0),
               "tv_floor": cfg.get("tv_floor", 1e9)}
    if cfg.get("session_gate"):
        # 정규장 전용 트랙(US_WAVE_RANK): 장외에는 새 봉이 후보가 될 수 없다.
        #   템플록·DB 스캔을 하지 않고 바로 끝내 check 예산을 아킨다.
        ok_now, why = session_state(now_ep, cfg["session"])
        if not ok_now:
            info["session"] = {"ok": False, "reason": why}
            return [], info
        info["session"] = {"ok": True}
    if cfg.get("strategy") == "WAVE":
        tpl = load_wave_template()
        if tpl is None:
            info["wave_template"] = {"ok": False,
                                     "reason": "동결 템플릿 없음(이번 실행 신호 없음)"}
            return [], info
        day_start = us_session_start(window_start)
        opens = {}             # 세션 시가는 후보 종목에만 open_for()로 조회한다(빠르고 실패에 강함)
        exact = {}

        def open_for(sym, ts, _opens=opens, _cache=exact):
            """패널과 같은 '연속구간 안의 세션 첫 봉' 시가 — 후보 종목에만 조회한다."""
            if not sym:
                return None
            start = us_session_start(ts)
            key = (sym, start)
            if key in _cache:
                return _cache[key]
            val = None
            try:
                bars_sym = [b for b in db.bars(sym, start) if b[0] <= ts]
            except Exception:
                bars_sym = []
            if bars_sym:
                j = len(bars_sym) - 1
                while j > 0 and bars_sym[j][0] - bars_sym[j - 1][0] <= 90:
                    j -= 1
                if bars_sym[j][0] >= start:
                    val = bars_sym[j][4]
                else:
                    val = next((b[4] for b in bars_sym if b[0] >= start), bars_sym[0][4])
            if not val:
                val = _opens.get(sym)
            _cache[key] = val
            return val

        ctx = {"template": tpl,
               "session_gate": bool(cfg.get("session_gate")),
               "r5_min": cfg.get("r5_min", 2.0),
               "accel_ratio": cfg.get("accel_ratio", 2.0),
               "price_floor": cfg.get("price_floor", 1.0),
               "tv_floor": cfg.get("tv_floor", 1e5),
               "day_start": day_start,
               "open_map": opens,
               "open_for": open_for}
        info["wave_template"] = {"ok": True, "template_hash": tpl.get("hash"),
                                 "threshold": tpl.get("threshold"),
                                 "n_templates": tpl.get("n_templates"),
                                 "day_open_symbols": len(opens)}
    if cfg.get("day_seed"):
        # GEN3: 당일 고/저와 "신호 조회구간 이전 마지막 종가"를 시드로 준다.
        # 랩(누적 고/저·전방채움 60분 전 종가)과 verify_gen3의 정의를 그대로 옮기기 위한 것.
        day0 = kst_midnight(window_start)
        seed, seed_cache = day_seed_maps(state, db, day0, since, deadline=deadline)
        if seed is None:
            if seed_cache:
                # 66차 트랙A: 완료한 창까지의 진척을 보존한다(다음 회차가 이어받는다).
                state["day_seed"] = seed_cache
            info["day_seed"] = {"day_start": iso(day0), "ok": False,
                                "covered_until": (seed_cache or {}).get("until"),
                                "reason": "당일 고/저 집계 실패(이번 실행 GEN3 탐지 생략)"}
            return [], info
        state["day_seed"] = seed_cache
        refs = db.last_closes_before(since)
        ctx = {
            "day_seed": seed,
            "day_ref": refs,
            "day_start": day0,
            "pos_max": cfg.get("pos_max", 0.15),
            "ret60_max": cfg.get("ret60_max", -1.5),
            "turnover_min": cfg.get("turnover_min", 1e7),
        }
        info["day_seed"] = {"day_start": iso(day0), "ok": True,
                            "symbols": len(seed), "refs": len(refs)}
    if cfg.get("regime"):
        budget = min(REGIME_MAX_SEC, max(0.0, deadline - now_m()))
        merged, rinfo = market_regime60(
            db, now_ep, cfg, budget_sec=budget,
            cache=state.get("market_regime") or {}, verbose=verbose)
        state["market_regime"] = {str(m): v for m, v in sorted(merged.items())}
        ctx = {
            "med60": {m: v.get("med60") for m, v in merged.items()
                      if v.get("med60") is not None},
            "atr_min_pct": cfg.get("atr_min_pct", 0.60),
            "tacc_min": cfg.get("tacc_min", 1.0),
            "turnover_min": cfg.get("turnover_min", 1e6),
            "med60_max": cfg.get("med60_max", -0.38),
        }
        info["regime"] = rinfo
        info["regime_minutes"] = len(ctx["med60"])
    new = []
    symbols = db.symbols()
    info["universe"] = len(symbols)
    if not symbols:
        return [], info

    hot = hot_symbols(state, db, cfg, now_ep, set(symbols), state_dir,
                      verbose=verbose, budget_sec=max(0.0, deadline - now_m()))
    hot_syms = [h[0] for h in hot]
    hotset = set(hot_syms)
    info["hot"] = len(hot_syms)
    info["hot_order"] = [[s, w] for s, w in hot[:12]]

    def take(sym):
        scanned, dense, tr = _scan_symbol(
            state, db, cfg, sym, now_ep, window_start, since, evaluator,
            open_syms, pending_syms, ctx=ctx)
        if scanned:
            info["scanned"] += 1
        if dense:
            info["dense"] += 1
        if tr is None:
            return None
        state["pending"].append(tr)
        state["last_signal_ts"][sym] = iso(tr["signal_bar_epoch"])
        state["stats"]["signals_detected"] += 1
        cap = int(cfg.get("max_per_day") or 0)
        if cap:
            dk = day_key(cfg, tr["signal_bar_epoch"])
            used = state.setdefault("day_signals", {})
            used[dk] = int(used.get(dk, 0)) + 1
        # 실시간 신호 원장(verified_live/delayed_observation) — 실패해도 트랙 장부는 그대로 남는다.
        tr["ledger_ok"] = ledger_append(cfg, tr, state_dir=state_dir)
        new.append(tr)
        if verbose:
            print("  signal %s %s %s %s" % (
                sym, iso(tr["signal_bar_epoch"]), tr["metrics"],
                tr["recommend_note"] or "ok"))
        return tr

    truncated = False
    # 1) hot symbols first, with a small grace over the soft budget
    hot_deadline = deadline + HOT_GRACE_SEC
    for sym in hot_syms:
        if now_m() > hot_deadline:
            truncated = True
            break
        if take(sym) is not None:
            info["hot_signals"] += 1
        info["hot_scanned"] += 1
        if len(new) >= MAX_NEW_SIGNALS_PER_RUN:
            truncated = True
            break

    # 2) the rest of the universe, from the rotating cursor
    start_idx = state.get("scan_cursor", 0) % len(symbols)
    rotated = symbols[start_idx:] + symbols[:start_idx]
    stopped_at = 0
    if not truncated:
        full_sweep = True
        for rel, sym in enumerate(rotated):
            if sym in hotset:
                continue
            if now_m() > deadline:
                truncated = True
                stopped_at = (start_idx + rel) % len(symbols)
                full_sweep = False
                break
            take(sym)
            stopped_at = (start_idx + rel + 1) % len(symbols)
            if len(new) >= MAX_NEW_SIGNALS_PER_RUN:
                truncated = True
                full_sweep = False
                break
        if full_sweep:
            stopped_at = 0  # the whole universe was covered this run
    state["scan_cursor"] = stopped_at % len(symbols)
    info["truncated"] = truncated
    # keep the cooldown map small
    cutoff = now_ep - 172800
    state["last_signal_ts"] = {
        k: v for k, v in state["last_signal_ts"].items() if parse_dt(v) >= cutoff
    }
    state["bar_seen"] = {
        k: v for k, v in state.get("bar_seen", {}).items() if int(v[0]) >= cutoff
    }
    today = day_key(cfg, now_ep)
    prev_day = day_key(cfg, now_ep - 86400)
    state["day_signals"] = {
        k: int(v) for k, v in (state.get("day_signals") or {}).items()
        if k in (today, prev_day)
    }
    return new, info
# -------------------------------------------------------------------- driver

def run_once(cfg, state, db, now_ep, deadline, verbose=False, state_dir=None):
    t0 = time.monotonic()
    closed = settle_open(state, db, now_ep, verbose)
    t1 = time.monotonic()
    filled = fill_pending(state, db, now_ep, cfg, verbose)
    t2 = time.monotonic()
    new, info = detect_signals(state, db, now_ep, cfg, deadline, verbose,
                               state_dir=state_dir)
    t3 = time.monotonic()
    if verbose:
        print("  scan universe=%d scanned=%d dense=%d hot=%d hot_scanned=%d truncated=%s"
              % (info["universe"], info["scanned"], info["dense"],
                 info.get("hot", 0), info.get("hot_scanned", 0),
                 info["truncated"]))
        if info.get("hot_order"):
            print("  hot_order %s" % info["hot_order"][:6])
    state["last_scan"] = {
        "universe": info["universe"],
        "scanned": info["scanned"],
        "dense": info["dense"],
        "truncated": info["truncated"],
        "hot": info.get("hot"),
        "hot_scanned": info.get("hot_scanned"),
        "hot_signals": info.get("hot_signals"),
        "hot_order": info.get("hot_order"),
        "settle_ms": int((t1 - t0) * 1000),
        "fill_ms": int((t2 - t1) * 1000),
        "signal_ms": int((t3 - t2) * 1000),
        "new_signals": len(new),
        "filled": len(filled),
        "closed": len(closed),
        "regime": info.get("regime"),
        "regime_minutes": info.get("regime_minutes"),
        "day_seed": info.get("day_seed"),
        "wave_template": info.get("wave_template"),
        "session": info.get("session"),
        "day_signals": dict(state.get("day_signals") or {}),
        "exit_policy": {
            "sl_pct": cfg.get("sl_pct", SL_PCT),
            "tp_pct": cfg.get("tp_pct", TP_PCT),
            "hold_sec": cfg.get("hold_sec", HOLD_SEC),
        },
    }
    state["run_count"] += 1
    state["last_run_at"] = iso(now_ep)
    return state


def summarize(state):
    stats = state["stats"]
    n = stats["n_closed"]
    cfg = TRACKS.get(state["track"], {})
    return {
        "track": state["track"],
        "forward_started_at": state["forward_started_at"],
        "exit_policy": "TP +%.1f%% / SL -%.1f%% / %d분" % (
            float(cfg.get("tp_pct", TP_PCT)), float(cfg.get("sl_pct", SL_PCT)),
            int(cfg.get("hold_sec", HOLD_SEC)) // 60),
        "signals_detected": stats["signals_detected"],
        "entries": stats["entries"],
        "no_fill": stats["no_fill"],
        "pending": len(state["pending"]),
        "open": len(state["open"]),
        "closed": n,
        # PATCH(#1): 창(records)과 lifetime(stats)을 같은 dict 에서 구분해 노출한다.
        "closed_scope": "lifetime",
        "records_kept": len(state.get("closed") or []),
        "records_settled": sum(1 for t in (state.get("closed") or [])
                               if t.get("pnl_pct") is not None),
        "settled_dropped_n": int(stats.get("settled_dropped_n") or 0),
        "settled_dropped_sum_pnl_pct": float(stats.get("settled_dropped_sum_pnl_pct") or 0.0),
        "no_fill_dropped_n": int(stats.get("no_fill_dropped_n") or 0),
        "wins": stats["wins"],
        "losses": stats["losses"],
        "win_rate_pct": round(stats["wins"] / n * 100.0, 1) if n else None,
        "avg_pnl_pct": round(stats["sum_pnl_pct"] / n, 3) if n else None,
        "recommended_closed": stats["recommended_n"],
        "recommended_avg_pnl_pct": (
            round(stats["recommended_sum_pnl_pct"] / stats["recommended_n"], 3)
            if stats["recommended_n"] else None
        ),
        "exit_reasons": stats["exit_reasons"],
        "symbols_seen": len(state["symbol_first_seen"]),
    }


# ------------------------------------------------------------------ self test

def self_test():
    """Deterministic checks of the signal and settlement maths (no DB)."""
    fails = []
    # 자기검증은 실시간 신호 원장(knowledge.db)을 건드리지 않는다(마지막 원장 테스트만 임시 DB).
    _g = globals()
    _ledger_was = _g.get("LEDGER_ENABLED", True)
    _g["LEDGER_ENABLED"] = False

    def bars_from(closes, vols, start=1794800000):
        out = []
        for i, (c, v) in enumerate(zip(closes, vols)):
            out.append((start + i * 60, c, c * 1.0005, c * 0.9995, c, v, None))
        return out

    # S3: flat -> ramp to +4% -> -0.5% pullback -> +0.6% rebound, volume spike
    closes = [100.0] * 60                                   # idx 0..59
    closes += [100.0 + 4.0 * k / 22 for k in range(1, 23)]   # idx 60..81 -> 104.0
    closes += [104.0 - 1.15 * k / 10 for k in range(1, 11)]  # idx 82..91 -> 102.85
    closes += [103.5, 103.5]                                 # idx 92..93 rebound
    vols = [100.0] * 60 + [400.0] * 32 + [900.0, 900.0]
    b = bars_from(closes, vols)
    res = eval_s3(b, len(b) - 1)
    if not res:
        fails.append("S3 positive case did not fire")

    # S3 negative: monotone rise, no pullback
    closes2 = [100.0] * 60 + [100.0 + 3.5 * k / 34 for k in range(1, 35)]
    b2 = bars_from(closes2, [100.0] * 60 + [400.0] * 34)
    if eval_s3(b2, len(b2) - 1):
        fails.append("S3 fired without a pullback")

    # S1 positive: +0.6% in 5m, 5m volume 5x the 60m average, all green
    c3 = [100.0] * 61 + [100.6]
    v3 = [100.0] * 57 + [400.0] * 4 + [900.0]
    b3 = []
    for i, (c, v) in enumerate(zip(c3, v3)):
        b3.append((1794800000 + i * 60, c * 0.999, c * 1.0005, c * 0.9985, c, v, None))
    if not eval_s1(b3, len(b3) - 1):
        fails.append("S1 positive case did not fire")

    # SL-before-TP: a bar that touches both must settle as SL
    state = empty_state("KR_S3", iso(1794800000))
    cfg = TRACKS["KR_S3"]

    class FakeDB:
        def bars(self, sym, since):
            return [(1794800060, 100.0, 108.0, 90.0, 100.0, 1.0, None)]

        def last_bar(self, sym, t):
            return None

    net = 100.0 * (1 + cfg["fee_entry"]) * (1 + cfg["slip"])
    state["open"].append({
        "symbol": "X", "entry_ts_epoch": 1794800000, "entry_price": 100.0,
        "net_entry_price": net,
        "sl_price": net * 0.98, "tp_price": net * 1.05,
        "recommendable": True, "track": "KR_S3",
    })
    settle_open(state, FakeDB(), 1794800000 + HOLD_SEC + 60)
    if state["closed"][0]["exit_reason"] != "SL":
        fails.append("SL was not checked before TP")

    # cost model magnitudes
    for track, expect in (("UPBIT_S1", 0.30), ("KR_S3", 0.41), ("US_S3", 0.20),
                          ("US_GEN16", 0.20), ("UPBIT_GEN2", 0.20),
                          ("UPBIT_GEN3", 0.20)):
        got = roundtrip_cost_pct(TRACKS[track])
        if abs(got - expect) > 0.02:
            fails.append("%s cost %.3f%% != %.2f%%" % (track, got, expect))

    # tracks keep their own ledger and their own exit policy
    if TRACKS["US_GEN16"]["state_file"] == TRACKS["US_S3"]["state_file"]:
        fails.append("US_GEN16 shares the US_S3 state file")
    if TRACKS["US_GEN16"]["state_file"] != "forward_trades_gen16.json":
        fails.append("US_GEN16 state file name wrong")
    if TRACKS["UPBIT_GEN3"]["state_file"] != "forward_trades_gen3.json":
        fails.append("UPBIT_GEN3 state file name wrong")
    for other in ("forward_trades.json", "forward_trades_gen2.json",
                  "forward_trades_gen16.json"):
        if TRACKS["UPBIT_GEN3"]["state_file"] == other:
            fails.append("UPBIT_GEN3 must not share %s" % other)
    if (TRACKS["UPBIT_GEN3"]["sl_pct"], TRACKS["UPBIT_GEN3"]["tp_pct"],
            TRACKS["UPBIT_GEN3"]["hold_sec"]) != (50.0, 50.0, 7200):
        fails.append("UPBIT_GEN3 exit policy is not a 120-minute time exit only")
    for track in ("UPBIT_S1", "KR_S3", "US_S3"):
        c = TRACKS[track]
        if (c["sl_pct"], c["tp_pct"], c["hold_sec"]) != (2.0, 5.0, 1800):
            fails.append("%s exit policy changed" % track)
    if (TRACKS["US_GEN16"]["sl_pct"], TRACKS["US_GEN16"]["tp_pct"],
            TRACKS["US_GEN16"]["hold_sec"]) != (3.0, 5.0, 3600):
        fails.append("US_GEN16 exit policy is not +5/-3/60m")

    # timestamp helpers
    if iso(0) != "1970-01-01T09:00:00":
        fails.append("iso() timezone wrong")
    if ceil_minute(60) != 60 or ceil_minute(61) != 120:
        fails.append("ceil_minute wrong")

    # ---------------- US_GEN16 (surge_miner generation-16 winner rule) -------
    def gen_bars(n=125, atr=0.008, vol_hi=1000.0, vol_lo=500.0, start=1794800000):
        """1-minute bars at a fixed price; the last 60 bars get vol_hi."""
        out = []
        for i in range(n):
            c = 100.0
            vol = vol_hi if i >= n - 60 else vol_lo
            out.append((start + i * 60, c, c * (1 + atr / 2), c * (1 - atr / 2),
                        c, vol, None))
        return out

    g = gen_bars()
    g_minute = (g[-1][0] // 60) * 60
    g_ctx = {"med60": {g_minute: -0.5}, "atr_min_pct": 0.60, "tacc_min": 1.0,
             "turnover_min": 1e6, "med60_max": -0.38}
    res16 = eval_us_gen16(g, len(g) - 1, g_ctx)
    if not res16:
        fails.append("GEN16 positive case did not fire")
    elif abs(res16["market_med60_pct"] + 0.5) > 1e-6:
        fails.append("GEN16 metrics lost the market median: %s" % res16)
    if eval_us_gen16(g, len(g) - 1, {"med60": {g_minute: -0.2}, "med60_max": -0.38}):
        fails.append("GEN16 fired with a market median above the gate")
    if eval_us_gen16(g, len(g) - 1, {"med60": {}}):
        fails.append("GEN16 fired without a market value for the bar")
    g_down = gen_bars(vol_hi=400.0, vol_lo=1000.0)
    if eval_us_gen16(g_down, len(g_down) - 1, g_ctx):
        fails.append("GEN16 fired while 60m turnover fell below the previous 60m")
    g_flat = gen_bars(atr=0.0002)
    if eval_us_gen16(g_flat, len(g_flat) - 1, g_ctx):
        fails.append("GEN16 fired without the 0.60% ATR floor")
    g_thin = gen_bars(vol_hi=5.0, vol_lo=1.0)
    if eval_us_gen16(g_thin, len(g_thin) - 1, g_ctx):
        fails.append("GEN16 fired below the $1,000,000 turnover floor")
    g_short = g[-119:]
    if eval_us_gen16(g_short, len(g_short) - 1, g_ctx):
        fails.append("GEN16 fired with fewer than 120 bars")
    # a session gap inside the two 60-minute windows must not fire
    g_gap = []
    for k in range(60):                       # previous window: 100s spacing
        c = 100.0
        g_gap.append((1794800000 + k * 100, c, c * 1.004, c * 0.996, c, 500.0, None))
    for k in range(60):                       # signal window: 60s spacing
        c = 100.0
        g_gap.append((1794800000 + 6000 + k * 60, c, c * 1.004, c * 0.996, c,
                      1000.0, None))
    g_gap_minute = (g_gap[-1][0] // 60) * 60
    if eval_us_gen16(g_gap, len(g_gap) - 1, {"med60": {g_gap_minute: -0.5}}):
        fails.append("GEN16 fired across a session gap")

    # market regime: median of liquid symbols' 60m returns, >= 20 symbols
    class RegimeDB:
        def __init__(self, rows):
            self._rows = rows

        def recent_rows(self, since_epoch, max_sec=0.5):
            return [r for r in self._rows if r[1] >= since_epoch]

    def regime_rows(n=25, dip=13, drop_turnover=False):
        t = 1794800000 - (1794800000 % 60)
        rows = []
        for k in range(n):
            sym = "R%02d" % k
            c0 = 100.0
            c1 = 99.5 if k < dip else 100.2
            tv = 0.0 if drop_turnover else c1 * 2000.0
            rows.append((sym, t - 3600, c0, 0.0))
            rows.append((sym, t, c1, tv))
        return rows, t

    r_rows, r_t = regime_rows()
    r_map, r_info = market_regime60(RegimeDB(r_rows), r_t + 30, TRACKS["US_GEN16"],
                                    budget_sec=1.0)
    r_hit = r_map.get(r_t)
    if not r_hit or abs(r_hit["med60"] + 0.5) > 0.05 or r_hit["n"] != 25:
        fails.append("market regime median wrong: %s" % r_hit)
    if not r_info.get("ok") or r_info.get("source") != "fresh":
        fails.append("market regime did not report a fresh pass: %s" % r_info)
    r_rows2, r_t2 = regime_rows(n=19)
    r_map2, _ = market_regime60(RegimeDB(r_rows2), r_t2 + 30, TRACKS["US_GEN16"],
                                budget_sec=1.0)
    if r_map2.get(r_t2):
        fails.append("market regime accepted fewer than 20 symbols")
    r_rows3, r_t3 = regime_rows(drop_turnover=True)
    r_map3, _ = market_regime60(RegimeDB(r_rows3), r_t3 + 30, TRACKS["US_GEN16"],
                                budget_sec=1.0)
    if r_map3.get(r_t3):
        fails.append("market regime kept symbols below the turnover floor")
    r_map4, r_info4 = market_regime60(
        RegimeDB([]), r_t + 30, TRACKS["US_GEN16"], budget_sec=1.0,
        cache={str(r_t): {"med60": -0.42, "n": 30}})
    if r_info4.get("ok") or r_info4.get("source") != "cache":
        fails.append("market regime did not flag the cached fallback: %s" % r_info4)
    if abs((r_map4.get(r_t) or {}).get("med60", 0.0) + 0.42) > 1e-9:
        fails.append("market regime lost the cached value")

    # GEN16 settlement: -3% stop, +5% target, 60-minute hold
    class Gen16DB:
        def __init__(self, bars):
            self._bars = bars

        def bars(self, sym, since):
            return [b for b in self._bars if b[0] > since]

        def last_bar(self, sym, t):
            return None

    cfg16 = TRACKS["US_GEN16"]
    net16 = 100.0 * (1 + cfg16["fee_entry"]) * (1 + cfg16["slip"])

    def gen16_open_trade(state):
        state["open"].append({
            "symbol": "X", "entry_ts_epoch": 1794800000, "entry_price": 100.0,
            "net_entry_price": net16, "sl_price": net16 * 0.97,
            "tp_price": net16 * 1.05, "recommendable": True, "track": "US_GEN16",
        })

    st_sl = empty_state("US_GEN16", iso(1794800000))
    gen16_open_trade(st_sl)
    settle_open(st_sl, Gen16DB([(1794800600, 100.0, 100.5, 96.0, 96.5, 1.0, None)]),
                1794800000 + 1800)
    if not st_sl["closed"] or st_sl["closed"][0]["exit_reason"] != "SL":
        fails.append("GEN16 did not settle a -4% bar as SL: %s" % st_sl["closed"][:1])
    elif st_sl["closed"][0]["exit_price"] > 97.1:
        fails.append("GEN16 SL filled above the stop line")

    st_hold = empty_state("US_GEN16", iso(1794800000))
    gen16_open_trade(st_hold)
    settle_open(st_hold, Gen16DB([(1794802400, 100.0, 100.4, 99.8, 100.2, 1.0, None)]),
                1794800000 + 1800)
    if st_hold["closed"] or not st_hold["open"]:
        fails.append("GEN16 closed a trade before its 60-minute hold was over")
    settle_open(st_hold, Gen16DB([(1794802400, 100.0, 100.4, 99.8, 100.2, 1.0, None)]),
                1794800000 + 3600 + 60)
    if not st_hold["closed"] or st_hold["closed"][0]["exit_reason"] != "60분 만기":
        fails.append("GEN16 hold expiry label wrong: %s" % st_hold["closed"][:1])

    st_tp = empty_state("US_GEN16", iso(1794800000))
    gen16_open_trade(st_tp)
    settle_open(st_tp, Gen16DB([(1794800600, 100.0, 106.0, 99.0, 105.5, 1.0, None)]),
                1794800000 + 1200)
    if not st_tp["closed"] or st_tp["closed"][0]["exit_reason"] != "TP":
        fails.append("GEN16 did not take the +5% target: %s" % st_tp["closed"][:1])

    # ---------------- UPBIT_GEN3 (업비트 3세대 UP_MR120) ------------------
    def up_bars(prices, vols, start_ts, step=60, skip=()):
        """(ts, o, h, l, c, v, tp) 봉 목록. skip=건너뛸 인덱스(데이터 공백 재현)."""
        out = []
        for idx, (c, v) in enumerate(zip(prices, vols)):
            if idx in skip:
                continue
            o = prices[idx - 1] if idx else c
            h = max(o, c) * 1.0005
            l = min(o, c) * 0.9995
            out.append((start_ts + idx * step, o, h, l, c, v, None))
        return out

    up_day0 = kst_midnight(1794800000)
    up_start = up_day0 + 8 * 3600            # 08:00 KST
    flat = [100.0] * 15
    dip16 = [100.0 - 1.6 * k / 60.0 for k in range(1, 61)]   # 60분 −1.6%
    vol_hi = [200000.0] * 75

    g3 = up_bars(flat + dip16, vol_hi, up_start)
    g3_ts = g3[-1][0]
    g3_ctx = {"symbol": "KRW-T", "day_seed": {}, "day_start": kst_midnight(g3_ts),
              "pos_max": 0.15, "ret60_max": -1.5, "turnover_min": 1e7}
    r3 = eval_upbit_gen3(g3, len(g3) - 1, g3_ctx)
    if not r3:
        fails.append("GEN3 positive case did not fire")
    else:
        if abs(r3["ret_60m_pct"] + 1.6) > 0.02:
            fails.append("GEN3 ret60 wrong: %s" % r3)
        if r3["intraday_pos"] > 0.15:
            fails.append("GEN3 pos above the gate: %s" % r3)
        if r3["turnover_60m_krw"] < 1e7:
            fails.append("GEN3 turnover not measured: %s" % r3)

    # −1.5% 미달(완만한 하락) → 신호 없음
    g3_slow = up_bars(flat + [100.0 - 0.9 * k / 60.0 for k in range(1, 61)], vol_hi, up_start)
    if eval_upbit_gen3(g3_slow, len(g3_slow) - 1, g3_ctx):
        fails.append("GEN3 fired on a shallower than -1.5% pullback")

    # 당일 고점 근처(pos 0.82)에서의 −1.6% 하락 → 신호 없음
    up_hi = [100.0 + 10.0 * k / 30.0 for k in range(1, 31)]
    g3_high = up_bars([100.0] * 15 + up_hi + [110.0 - 1.76 * k / 30.0 for k in range(1, 31)],
                      vol_hi, up_start)
    if eval_upbit_gen3(g3_high, len(g3_high) - 1, g3_ctx):
        fails.append("GEN3 fired with the close near the day high")

    # 60분 거래대금 1,000만원 미달 → 신호 없음
    g3_thin = up_bars(flat + dip16, [100.0] * 75, up_start)
    if eval_upbit_gen3(g3_thin, len(g3_thin) - 1, g3_ctx):
        fails.append("GEN3 fired below the 10,000,000원 turnover floor")

    # 당일 고/저는 KST 자정부터만: 자정 이전 급락 저점(50)을 섮으면 pos 0.97로 탈락한다
    pre_prices = [200.0] * 20 + [50.0] * 20
    pre = up_bars(pre_prices, [200000.0] * 40, up_day0 - 60 * 60)
    post = up_bars([100.0] * 6 + [100.0 - 1.6 * k / 60.0 for k in range(1, 61)],
                   [200000.0] * 66, up_day0 + 5 * 60)
    g3_mid = pre + post
    g3_mid_ctx = dict(g3_ctx, day_start=kst_midnight(post[-1][0]), symbol="KRW-T")
    r3_mid = eval_upbit_gen3(g3_mid, len(g3_mid) - 1, g3_mid_ctx)
    if not r3_mid:
        fails.append("GEN3 lost the day-scoped range across midnight: %s" % r3_mid)

    # 자정 넘는 데이터 공백: 60분 전 봉이 전일이면 신호 없음
    gap_pre = up_bars([100.0] * 30, [200000.0] * 30, up_day0 - 30 * 60)
    gap_post = up_bars([100.0 - 1.6 * k / 10.0 for k in range(1, 11)],
                       [200000.0] * 10, up_day0 + 70 * 60)
    g3_gap = gap_pre + gap_post
    if eval_upbit_gen3(g3_gap, len(g3_gap) - 1, g3_ctx):
        fails.append("GEN3 fired across a midnight data gap")

    # day_seed: 신호원 이전 당일 저점이 더 낮으면 pos가 올라 탈락해야 한다
    if eval_upbit_gen3(g3, len(g3) - 1,
                       dict(g3_ctx, day_seed={"KRW-T": (100.05, 55.0)})):
        fails.append("GEN3 ignored the day_seed low (pos must use the whole day)")
    if not eval_upbit_gen3(g3, len(g3) - 1,
                           dict(g3_ctx, day_seed={"KRW-T": (100.05, 98.3)})):
        fails.append("GEN3 rejected the series with a consistent day_seed")
    # 다른 KST 일자의 시드는 쓰지 않는다
    if not eval_upbit_gen3(g3, len(g3) - 1,
                           dict(g3_ctx, day_start=kst_midnight(g3_ts) - 86400,
                                day_seed={"KRW-T": (100.05, 55.0)})):
        fails.append("GEN3 applied a previous-day seed")

    # 60분 전 봉이 정확히 60분 전에 없으면(2분 간격 데이터) 시간 기준으로 기준봉을 찾아야 한다
    sp_prices = [100.0] * 15 + [100.0 - 1.6 * (2 * k) / 60.0 for k in range(1, 31)]
    sparse = up_bars(sp_prices, [200000.0] * 45, up_start, step=120)
    if not eval_upbit_gen3(sparse, len(sparse) - 1, g3_ctx):
        fails.append("GEN3 lost the 60-minute reference on a sparse series")

    # 슬라이스가 짧아 기준봉이 밖에 있으면 ctx['day_ref'](SQL 집계)로 보충해야 한다
    tail = g3[-10:]           # 10분짜리 슬라이스: 60분 전 봉이 없음
    ref_close = g3[len(g3) - 70][4]
    ref_ts = g3[len(g3) - 70][0]
    if eval_upbit_gen3(tail, len(tail) - 1, g3_ctx):
        fails.append("GEN3 fired from a short slice with no reference bar")
    if not eval_upbit_gen3(tail, len(tail) - 1,
                           dict(g3_ctx, day_ref={"KRW-T": (ref_ts, ref_close)})):
        fails.append("GEN3 ignored the day_ref fallback")
    if eval_upbit_gen3(tail, len(tail) - 1,
                       dict(g3_ctx, day_ref={"KRW-T": (ref_ts - 86400, ref_close)})):
        fails.append("GEN3 used a previous-day day_ref")

    # GEN3 당일 고/저 시드 캐시: 하루 첫 실행만 전구간, 이후에는 증분만 더한다
    class SeedDB:
        def __init__(self, reply):
            self.reply = reply
            self.calls = []

        def day_extremes(self, start, end, max_sec=1.6):
            self.calls.append((start, end))
            return self.reply

        def day_extremes_by_symbol(self, start, end, max_sec=2.4):
            # 82차: day_seed 가 day_extremes_by_symbol 을 쓰도록 바뀐 뒤(66차 트랙A)
            #   가짜 DB 에 이 메서드가 없어 --self-test 가 통째로 죽던 결함을 고쳤다.
            return self.day_extremes(start, end, max_sec=min(float(max_sec), 1.6))

    day0 = kst_midnight(1794800000)
    # 82차: 66차 트랙A에서 시드 집계가 900초(15분) 창으로 나뉘었다(진척 저장). 시험 기대값을
    #   그 동작(4창)에 맞춘다 — 종전 기대값(한 번에 3600초)은 코드와 어긒나 있었다.
    chunks_3600 = [(day0 + 900 * i, day0 + 900 * (i + 1)) for i in range(4)]
    sdb = SeedDB({"A": (10.0, 5.0), "B": (4.0, 2.0)})
    seed, cache = day_seed_maps({}, sdb, day0, day0 + 3600)
    if seed != {"A": (10.0, 5.0), "B": (4.0, 2.0)} or sdb.calls != chunks_3600:
        fails.append("GEN3 day seed first pass wrong: %s %s" % (seed, sdb.calls))
    if not cache or cache.get("until") != iso(day0 + 3600):
        fails.append("GEN3 day seed cache not stamped: %s" % cache)
    sdb2 = SeedDB({"A": (9.0, 3.0), "C": (7.0, 1.0)})
    seed2, cache2 = day_seed_maps({"day_seed": cache}, sdb2, day0, day0 + 3900)
    if sdb2.calls != [(day0 + 3600, day0 + 3900)]:
        fails.append("GEN3 day seed did not continue incrementally: %s" % sdb2.calls)
    if seed2.get("A") != (10.0, 3.0) or seed2.get("B") != (4.0, 2.0) \
            or seed2.get("C") != (7.0, 1.0):
        fails.append("GEN3 day seed merge wrong: %s" % seed2)
    # 66차 동작상 실패해도 '완료한 창까지의 진척(cache)'은 남긴다 — seed 만 None 이면 된다.
    _seed_f, _cache_f = day_seed_maps({"day_seed": cache}, SeedDB(None), day0, day0 + 3900)
    if _seed_f is not None or (_cache_f or {}).get("until") != iso(day0 + 3600):
        fails.append("GEN3 day seed failure was not fatal: %s %s" % (_seed_f, _cache_f))
    sdb3 = SeedDB({"D": (1.0, 0.5)})
    day_seed_maps({"day_seed": dict(cache, day=iso(day0 - 86400))}, sdb3, day0, day0 + 3900)
    if sdb3.calls != [(day0 + 900 * i, min(day0 + 900 * (i + 1), day0 + 3900)) for i in range(5)]:
        fails.append("GEN3 day seed kept a previous day's cache: %s" % sdb3.calls)

    # GEN3 정산: 120분 만기 청산 (익절·손절 없음)
    class Gen3DB:
        def __init__(self, bars):
            self._bars = bars

        def bars(self, sym, since):
            return [b for b in self._bars if b[0] > since]

        def last_bar(self, sym, t):
            return None

    cfg3 = TRACKS["UPBIT_GEN3"]
    net3 = 100.0 * (1 + cfg3["fee_entry"]) * (1 + cfg3["slip"])
    st3 = empty_state("UPBIT_GEN3", iso(1794800000))
    st3["open"].append({
        "symbol": "X", "entry_ts_epoch": 1794800000, "entry_price": 100.0,
        "net_entry_price": net3, "sl_price": net3 * 0.5, "tp_price": net3 * 1.5,
        "recommendable": True, "track": "UPBIT_GEN3",
    })
    settle_open(st3, Gen3DB([(1794802400, 100.0, 100.5, 99.0, 99.4, 1.0, None)]),
                1794800000 + 3600)
    if st3["closed"] or not st3["open"]:
        fails.append("GEN3 closed a trade before its 120-minute hold was over")
    settle_open(st3, Gen3DB([(1794802400, 100.0, 100.5, 99.0, 99.4, 1.0, None)]),
                1794800000 + 7200 + 60)
    if not st3["closed"] or st3["closed"][0]["exit_reason"] != "120분 만기":
        fails.append("GEN3 hold expiry label wrong: %s" % st3["closed"][:1])

    # ---------------- hot-symbol priority scan -------------------------------
    # hot order: live positions, 15m movers, turnover, recent fetches, surges
    class FakeHotDB:
        def __init__(self, syms, surge_dir=None, hot_signal=None):
            self._syms = syms
            self.surge_dir = surge_dir
            self.hot_signal = hot_signal
            self.bar_calls = []

        def symbols(self):
            return list(self._syms)

        def hot_movers(self, now_ep, **kw):
            return {"range60": [("D", 5.5, 9e7, 60), ("B", 3.1, 1e7, 60)],
                    "range15": [("B", 2.1, 1e7, 15)],
                    "turnover": [("E", 8e8, 0.0, 15)]}

        def recent_fetched(self, limit=HOT_FETCH_LIMIT):
            return ["C", "D"]

        def bars(self, sym, since):
            self.bar_calls.append(sym)
            if self.hot_signal and sym == self.hot_signal:
                return b  # the S3 positive series built above
            return []

        def last_bar(self, sym, t):
            return None

    hs = empty_state("KR_S3", iso(1794800000))
    hs["open"].append({"symbol": "A", "entry_ts_epoch": 1794800000,
                       "entry_price": 100.0, "net_entry_price": 100.0,
                       "sl_price": 98.0, "tp_price": 105.0})
    hdb = FakeHotDB(["A", "B", "C", "D", "E"])
    order = [s for s, _w in hot_symbols(hs, hdb, TRACKS["KR_S3"], 1794800000,
                                        set(hdb.symbols()))]
    if order != ["A", "D", "B", "E", "C"]:  # live, range60, range15, turnover, fetch
        fails.append("hot symbol order wrong: %s" % order)
    if len(order) != len(set(order)):
        fails.append("hot symbol list has duplicates")
    # symbols outside the DB universe are dropped
    if "ZZZ" in [s for s, _w in hot_symbols(hs, hdb, TRACKS["KR_S3"], 1794800000,
                                            set(hdb.symbols()).union({"ZZZ"}))]:
        fails.append("hot symbol list kept a symbol outside the universe")

    # --- P1-6: 업비트 trade_price는 '분당 거래대금'이다 — hot_movers가 거래량을 다시 곱하면 안 된다
    import tempfile as _tf6
    import os as _os6
    _d6 = _tf6.mkdtemp(prefix="ft-hot6-")
    try:
        _p6 = _os6.path.join(_d6, "up.db")
        _c6 = sqlite3.connect(_p6)
        _c6.execute("create table candles_1m(market text, ts_utc text, open real, high real,"
                    " low real, close real, volume real, trade_price real,"
                    " primary key(market, ts_utc))")
        _c6.execute("create table fetch_log(market text, last_fetched_at text)")
        _base6 = 1794800000
        # A: 3분간 거래대금 100+200+300=600원 / B: 3분간 900원(가격 900원 × 1개)
        _rows6 = [("KRW-A", 1000.0, 1000.0), ("KRW-A", 2000.0, 1000.0), ("KRW-A", 3000.0, 1000.0),
                  ("KRW-B", 900.0, 100.0), ("KRW-B", 900.0, 100.0), ("KRW-B", 900.0, 100.0)]
        for k, (sym6, tp6, vol6) in enumerate(_rows6):
            _c6.execute("insert into candles_1m values(?,?,?,?,?,?,?,?)",
                        (sym6, iso(_base6 + k * 60)[:19], 1.0, 1.0, 1.0, 1.0, vol6, tp6))
        _c6.commit()
        _c6.close()
        _db6 = CandleDB(_p6, TRACKS["UP_ZVOL_GATE"])
        _m6 = _db6.hot_movers(_base6 + 300, max_sec=5)
        _db6.close()
        _t6 = dict((r[0], round(r[1], 6)) for r in _m6["turnover"])
        if _t6.get("KRW-A") != 6000.0 or _t6.get("KRW-B") != 2700.0:
            fails.append("hot_movers turnover is not the per-minute traded value: %s" % _t6)
        _db6b = CandleDB(_p6, TRACKS["UP_ZVOL_GATE"])
        _leg = dict((r[0], round(r[1], 6))
                    for r in _db6b.hot_movers(_base6 + 300, max_sec=5,
                                              legacy_trade_price_mult=True)["turnover"])
        _db6b.close()
        if _leg.get("KRW-A") != 6000000.0:
            fails.append("legacy turnover expression not reproducible for the audit: %s" % _leg)
        if CandleDB(_p6, TRACKS["KR_S3"]).turnover_sql() != "close*volume":
            fails.append("price_volume markets must keep close*volume turnover")
    finally:
        import shutil as _sh6
        _sh6.rmtree(_d6, ignore_errors=True)

    # KR surge entries are 6-digit codes; they must map onto the DB's suffix
    import tempfile
    tmp_dir = tempfile.mkdtemp(prefix="ft-selftest-")
    try:
        Path(tmp_dir, "surge_patterns.json").write_text(json.dumps({"surges": [
            {"code": "123456", "market": "KOSDAQ", "detected_at": iso(1794800000)},
            {"code": "654321.KS", "market": "KOSPI", "detected_at": iso(1794799000)},
        ]}), encoding="utf-8")
        mapped = recent_surge_symbols(tmp_dir, TRACKS["KR_S3"], 1794800000)
        if "123456.KQ" not in mapped:
            fails.append("KR surge code did not map to .KQ: %s" % mapped)
        if "654321.KS" not in mapped:
            fails.append("KR surge code with suffix lost: %s" % mapped)
        if "654321.KS" in recent_surge_symbols(tmp_dir, TRACKS["KR_S3"], 1794800000,
                                               within_sec=60):
            fails.append("stale surge entry kept past within_sec")
    finally:
        import shutil
        shutil.rmtree(tmp_dir, ignore_errors=True)

    # hot-first detection: the only firing symbol sits at the tail of the
    # universe, and the budget only allows a couple of symbols
    many = ["S%03d" % k for k in range(40)] + ["HOT"]
    hdb2 = FakeHotDB(many, hot_signal="HOT")
    hdb2.hot_movers = lambda now_ep, **kw: {
        "range60": [("HOT", 4.0, 5e8, 15)], "range15": [], "turnover": []}
    hs2 = empty_state("KR_S3", iso(1794700000))
    def fake_clock(step=0.1):
        tick = {"t": 0.0}

        def clk():
            tick["t"] += step
            return tick["t"]
        return clk
    now_hot = 1794800000 + 100 * 60
    got, hinfo = detect_signals(hs2, hdb2, now_hot, TRACKS["KR_S3"],
                                deadline=0.35, clock=fake_clock())
    if not got or got[0]["symbol"] != "HOT":
        fails.append("hot-first scan missed the tail symbol: %s" % [t.get("symbol") for t in got])
    if hinfo.get("hot_signals") != 1:
        fails.append("hot_signals counter wrong: %s" % hinfo.get("hot_signals"))
    if not hinfo.get("truncated"):
        fails.append("truncated flag not set under a tiny budget")
    if hs2["scan_cursor"] <= 0:
        fails.append("rotating cursor did not advance: %s" % hs2["scan_cursor"])
    # the tail symbols were genuinely not reached by the rotating phase
    if "HOT" not in hdb2.bar_calls:
        fails.append("HOT was never scanned")

    # a ranking scan that gets interrupted must not starve the pass
    class SlowHotDB(FakeHotDB):
        def hot_movers(self, now_ep, **kw):
            raise sqlite3.OperationalError("interrupted")

    hdb3 = SlowHotDB(["A", "B", "C", "D"])
    hs3 = empty_state("KR_S3", iso(1794700000))
    got3, hinfo3 = detect_signals(hs3, hdb3, now_hot, TRACKS["KR_S3"],
                                  deadline=0.55, clock=fake_clock())
    if hinfo3.get("hot", 0) != 2:
        fails.append("hot list lost the fallback symbols: %s" % hinfo3.get("hot"))
    if hinfo3.get("scanned", 0) < 3:
        fails.append("interrupted ranking starved the scan: %s" % hinfo3.get("scanned"))

    # ---------------- UP_ZVOL_GATE / US_WAVE_RANK (2026-11-19 3순위) -------
    cfg_z = TRACKS["UP_ZVOL_GATE"]
    cfg_w = TRACKS["US_WAVE_RANK"]
    if (cfg_z["sl_pct"], cfg_z["tp_pct"], cfg_z["hold_sec"]) != (3.0, 5.0, 3600):
        fails.append("UP_ZVOL_GATE exit policy is not +5/-3/60m")
    if (cfg_w["sl_pct"], cfg_w["tp_pct"], cfg_w["hold_sec"]) != (3.0, 5.0, 3600):
        fails.append("US_WAVE_RANK exit policy is not +5/-3/60m")
    if cfg_z["max_per_day"] != 10 or cfg_w["max_per_day"] != 5:
        fails.append("new track daily budgets wrong")
    if cfg_z["state_file"] == cfg_w["state_file"]:
        fails.append("new tracks share a state file")
    if cfg_z["ledger_rule"] != "ZVOL2.5" or cfg_w["ledger_rule"] != "ACCELxWAVE":
        fails.append("new track ledger rule ids wrong")
    z_cost, w_cost = roundtrip_cost_pct(cfg_z), roundtrip_cost_pct(cfg_w)
    if abs(z_cost - 0.30) > 0.02 or abs(w_cost - 0.20) > 0.02:
        fails.append("new track roundtrip cost wrong: %.3f/%.3f" % (z_cost, w_cost))

    def zvol_bars(spike_vol=200000.0, ret5=0.012, n=80, price=100.0, start=1794800000):
        """n봉 중 마지막 5봉만 거래대금이 큰 업비트 1분봉(대금=trade_price 열)."""
        out = []
        rise = [price] * (n - 5) + [price * (1.0 + ret5 * k / 5.0) for k in range(1, 6)]
        for k, px in enumerate(rise):
            # 기준 구간은 block마다 조금씩 다르게(표준편차 0이면 z가 폭발해 의미가 없다)
            vol = spike_vol if k >= n - 5 else 20000.0 + 400.0 * (k % 7)
            out.append((start + k * 60, px, px * 1.0005, px * 0.9995, px, 100.0,
                        px * vol))          # trade_price 열 = 분당 거래대금
        return out

    zb = zvol_bars()
    z_res = eval_upbit_zvol(zb, len(zb) - 1,
                            {"z_vol_min": 2.5, "ret5_min": 1.0, "price_floor": 10.0,
                             "tv_floor": 1e7})
    if not z_res:
        fails.append("ZVOL positive case did not fire")
    elif z_res["ret_5m_pct"] < 1.0 or z_res["z_vol_5m"] < 2.5:
        fails.append("ZVOL metrics wrong: %s" % z_res)
    if eval_upbit_zvol(zvol_bars(ret5=0.004), len(zb) - 1,
                       {"z_vol_min": 2.5, "ret5_min": 1.0, "price_floor": 10.0,
                        "tv_floor": 1e7}):
        fails.append("ZVOL fired below the +1% 5m gate")
    if eval_upbit_zvol(zvol_bars(), len(zb) - 1,
                       {"z_vol_min": 2.5, "ret5_min": 1.0, "price_floor": 10.0,
                        "tv_floor": 1e12}):
        fails.append("ZVOL fired below the turnover floor")
    if eval_upbit_zvol(zvol_bars(spike_vol=21000.0), len(zb) - 1,
                       {"z_vol_min": 2.5, "ret5_min": 1.0, "price_floor": 10.0,
                        "tv_floor": 1e7}):
        fails.append("ZVOL fired without a turnover Z spike")
    if eval_upbit_zvol(zb[:61], 60, {}) is not None:
        fails.append("ZVOL evaluated on a 61-bar slice without history")

    # --- US_WAVE_RANK: 합성 동결 템플릿(코사인 1.0 방향)으로 게이트만 검증
    tpl_doc = {"mu": [0.0] * 18, "sd": [1.0] * 18,
               "templates": {"f": [[1.0] + [0.0] * 17 for _ in range(6)],
                             "s": [[1.0] + [0.0] * 30 for _ in range(6)]},
               "threshold_b5": -1.0, "use_threshold": "threshold_b5",
               "n_templates": 6, "hash": "selftest"}
    tpl = prepare_template(tpl_doc)

    def wave_bars(ret5=0.03, n=80, price=100.0, start=1794800000, tv_mult=1.0):
        out = []
        rise = [price] * (n - 5) + [price * (1.0 + ret5 * k / 5.0) for k in range(1, 6)]
        for k, px in enumerate(rise):
            out.append((start + k * 60, px, px * 1.0008, px * 0.9992, px,
                        2000.0 * tv_mult, None))
        return out

    wb = wave_bars()
    w_ctx = {"template": tpl, "session_gate": False, "r5_min": 2.0, "accel_ratio": 2.0,
             "price_floor": 1.0, "tv_floor": 1e5, "day_open": 100.0}
    w_res = eval_us_wave(wb, len(wb) - 1, w_ctx)
    if not w_res:
        fails.append("WAVE positive case did not fire")
    elif "wave_score" not in w_res or w_res["template_hash"] != "selftest":
        fails.append("WAVE metrics wrong: %s" % w_res)
    # P0-2: 템플릿이 선언한 range_pos 정의(v1=max / v2=min)를 라이브 계산이 그대로 따른다
    real = load_wave_template()
    if not real:
        fails.append("frozen v2 wave template did not load")
    else:
        if real.get("template_version") != "v2" or real.get("legacy_range_pos"):
            fails.append("live wave template is not the v2 (clean range_pos) build: %s/%s"
                         % (real.get("template_version"), real.get("legacy_range_pos")))
        if abs(float(real.get("threshold")) - 0.75198007) > 1e-6:
            fails.append("v2 threshold drifted: %s" % real.get("threshold"))
    _tpl_base = {k: v for k, v in tpl_doc.items()
                 if not k.startswith("_") and k not in ("legacy_range_pos", "threshold")}
    tpl_legacy = prepare_template(dict(_tpl_base, range_pos_definition="max",
                                       template_version="v1"))
    tpl_clean = prepare_template(dict(_tpl_base, range_pos_definition="min",
                                      template_version="v2"))
    if not tpl_legacy.get("legacy_range_pos") or tpl_clean.get("legacy_range_pos"):
        fails.append("range_pos definition flag not applied from the template")
    # 저가가 들쭉날쭉한 계열에서 두 정의는 다른 range_pos를 낸다 → 점수도 달라야 한다
    mixed = wave_bars()
    mixed = [(t, o, h, (l * (1.0 - 0.004 * (k % 3))), c, v, tp)
             for k, (t, o, h, l, c, v, tp) in enumerate(mixed)]
    f_leg, s_leg = feature_frame(mixed, len(mixed) - 1, panel_range_pos=True)
    f_clean, s_clean = feature_frame(mixed, len(mixed) - 1, panel_range_pos=False)
    if abs(f_leg[10] - f_clean[10]) < 1e-6:
        fails.append("range_pos definitions produced the same value (test is blind)")
    if eval_us_wave(mixed, len(mixed) - 1, dict(w_ctx, template=tpl_legacy)) == \
            eval_us_wave(mixed, len(mixed) - 1, dict(w_ctx, template=tpl_clean)):
        fails.append("legacy/clean template produced identical signal decisions")
    tpl_hi = prepare_template(dict(tpl_doc, threshold_b5=1.01))
    if eval_us_wave(wb, len(wb) - 1, dict(w_ctx, template=tpl_hi)):
        fails.append("WAVE fired below the frozen threshold")
    if eval_us_wave(wb, len(wb) - 1, dict(w_ctx, template=None)):
        fails.append("WAVE fired without a frozen template")
    if eval_us_wave(wave_bars(ret5=0.012), len(wb) - 1, w_ctx):
        fails.append("WAVE fired below the ACCEL +2% gate")
    if eval_us_wave(wave_bars(tv_mult=0.0005), len(wb) - 1, w_ctx):
        fails.append("WAVE fired below the $100k turnover gate")
    # 정규장 게이트: 주말 봉은 후보가 아니다
    wb_wk = wave_bars(start=1794724800)      # 2026-11-15 (일) 06:00 KST
    if eval_us_wave(wb_wk, len(wb_wk) - 1, dict(w_ctx, session_gate=True)):
        fails.append("WAVE fired outside the US regular session")

    # --- 일일 예산(FIFO): 상한을 채우면 그날 신호를 더 만들지 않는다
    now_sig = 1794800000 + 97 * 60        # 마지막 봉(93분)이 15분 창 안, 수신 지연 240초
    cap_cfg = dict(TRACKS["KR_S3"], max_per_day=1)
    cap_state = empty_state("KR_S3", iso(1794740000))
    cap_state["day_signals"] = {day_key(cap_cfg, now_sig): 1}
    if _scan_symbol(cap_state, FakeHotDB(["HOT"], hot_signal="HOT"), cap_cfg,
                    "HOT", now_sig, now_sig - 900,
                    now_sig - 4200, eval_s3, set(), set())[2] is not None:
        fails.append("daily budget did not block a new signal")
    # 예산 상한이 없으면 같은 봉이 신호로 잡힌다
    free_state = empty_state("KR_S3", iso(1794740000))
    got_free = _scan_symbol(free_state, FakeHotDB(["HOT"], hot_signal="HOT"), TRACKS["KR_S3"],
                            "HOT", now_sig, now_sig - 900,
                            now_sig - 4200, eval_s3, set(), set())[2]
    if got_free is None:
        fails.append("control case did not fire (budget test is meaningless)")
    else:
        for key in ("first_received_at", "first_received_epoch", "confirmed_at",
                    "confirmed_epoch", "first_received_exact"):
            if got_free.get(key) is None:
                fails.append("new signal record lost recv_ts field %s" % key)
        if not got_free.get("first_received_exact"):
            fails.append("first observation was not stamped exact")
        if got_free.get("first_recv_lag_sec") is None or got_free.get("recv_lag_sec") is None:
            fails.append("recv lag metrics missing")
        # 2026-11-26 #19217: 신규 신호는 no_fill 사유 4필드(signal_id·decision_ts·expire_ts·no_fill_reason)를
        #   생성 시점에 반드시 갖는다(기록 필드 전용 — 로직 변경 아님).
        for key in ("signal_id", "decision_ts", "expire_ts"):
            if got_free.get(key) is None:
                fails.append("new signal record lost no_fill field %s" % key)
        if "no_fill_reason" not in got_free:
            fails.append("new signal record has no no_fill_reason slot")
        if got_free.get("signal_id") != got_free.get("id"):
            fails.append("signal_id does not equal the ledger id")
        if got_free.get("expire_ts") != iso(int(got_free["decision_epoch"]) + PENDING_MAX_SEC):
            fails.append("expire_ts is not decision_ts + PENDING_MAX_SEC")

    # 2026-11-26 #19217: 패치 이전에 생성된 pending(4필드 없음)이 무체결로 끝날 때도 4필드가 남는다.
    class EmptyDB:
        def bars(self, sym, since):
            return []

        def last_bar(self, sym, t):
            return None

    nf_state = empty_state("UP_ZVOL_GATE", iso(now_sig - 7200))
    nf_dec = now_sig - 600
    nf_state["pending"].append({"id": "NF-1", "symbol": "X", "track": "UP_ZVOL_GATE",
                                "signal_bar_epoch": nf_dec - 120, "decision_epoch": nf_dec,
                                "decision_at": iso(nf_dec), "status": "pending"})
    fill_pending(nf_state, EmptyDB(), nf_dec + PENDING_MAX_SEC + 120, TRACKS["UP_ZVOL_GATE"])
    if not nf_state["closed"]:
        fails.append("no_fill fixture did not close the pending trade")
    else:
        _nf = nf_state["closed"][0]
        if _nf.get("status") != "no_fill":
            fails.append("no_fill fixture status is %r" % _nf.get("status"))
        for key in ("signal_id", "decision_ts", "expire_ts", "no_fill_reason"):
            if not _nf.get(key):
                fails.append("no_fill record lost field %s" % key)
        if _nf.get("decision_ts") != iso(nf_dec):
            fails.append("no_fill decision_ts != recorded decision_at")
        if _nf.get("expire_ts") != iso(nf_dec + PENDING_MAX_SEC):
            fails.append("no_fill expire_ts != decision + PENDING_MAX_SEC")
        if not _nf.get("no_fill_fields_backfilled"):
            fails.append("pre-patch record was not flagged as backfilled")
    if nf_state["stats"]["no_fill"] != 1:
        fails.append("no_fill counter did not move: %s" % nf_state["stats"]["no_fill"])

    # 재관측: 다음 실행에서 같은 봉을 다시 보면 first_received_at은 그대로, confirmed_at만 새로
    reuse = empty_state("KR_S3", iso(1794740000))
    db_reuse = FakeHotDB(["HOT"], hot_signal="HOT")
    t1 = _scan_symbol(reuse, db_reuse, TRACKS["KR_S3"], "HOT", now_sig,
                      now_sig - 900, now_sig - 4200, eval_s3, set(), set())[2]
    reuse["pending"] = []
    reuse["last_signal_ts"] = {}
    t2 = _scan_symbol(reuse, db_reuse, TRACKS["KR_S3"], "HOT", now_sig + 300,
                      now_sig + 300 - 900, now_sig + 300 - 4200, eval_s3, set(), set())[2]
    if not t1 or not t2:
        fails.append("re-observation case did not produce two signals")
    elif t1["first_received_at"] != t2["first_received_at"]:
        fails.append("first_received_at moved on re-observation: %s vs %s"
                     % (t1["first_received_at"], t2["first_received_at"]))
    elif t2["confirmed_at"] == t1["confirmed_at"]:
        fails.append("confirmed_at did not follow the new run")

    # ---------------- P0-3 신호→체결 인과 순서(2026-11-19) ------------------
    class CausalDB:
        def __init__(self, bars):
            self._b = list(bars)

        def bars(self, sym, since):
            return [b for b in self._b if b[0] >= since]

        def last_bar(self, sym, t):
            c = [b for b in self._b if b[0] <= t]
            return c[-1] if c else None

    b0 = 1794800040                      # 분 경계(60의 배수)

    def mk_pending(decision_off, first_off=None, bar_off=0):
        first = b0 + (first_off if first_off is not None else 157)
        return {
            # 봉 마감(b0+60) → 최초 수신(+157) → 확정(decision) 순서의 실제 신호 1건
            "id": "causal", "symbol": "X", "track": "UP_ZVOL_GATE",
            "signal_bar_epoch": b0 + bar_off, "bar_close_epoch": b0 + bar_off + 60,
            "first_received_epoch": first, "first_received_at": iso(first),
            "first_received_exact": True,
            "decision_epoch": b0 + decision_off, "decision_at": iso(b0 + decision_off),
            "signal_confirmed_epoch": b0 + decision_off,
            "status": "pending",
        }

    # (1) 확정이 분 중간(+217초) → 확정 전에 시작한 봉(b0+180)이 아니라 다음 봉(b0+240) 시가
    st_c = empty_state("UP_ZVOL_GATE", iso(b0))
    st_c["pending"].append(mk_pending(217))
    cdb = CausalDB([(b0 + 180, 111.0, 112.0, 110.0, 111.5, 1.0, None),
                    (b0 + 240, 222.0, 223.0, 221.0, 222.5, 1.0, None)])
    filled = fill_pending(st_c, cdb, b0 + 240 + 60, TRACKS["UP_ZVOL_GATE"])
    if len(filled) != 1:
        fails.append("P0-3 causal fill did not fill: %s" % len(filled))
    else:
        tr_c = filled[0]
        if tr_c["entry_ts_epoch"] != b0 + 240:
            fails.append("P0-3 entry bar is not the first bar starting after decision_at: %s"
                         % tr_c["entry_ts"])
        if abs(float(tr_c["entry_price"]) - 222.0) > 1e-9:
            fails.append("P0-3 entry price is not that bar's open: %s" % tr_c["entry_price"])
        if not tr_c.get("entry_causal_ok") or tr_c.get("causal_violations"):
            fails.append("P0-3 causal chain flags its own clean fill: %s"
                         % tr_c.get("causal_violations"))
        if int(tr_c["entry_after_decision_sec"]) <= 0:
            fails.append("P0-3 entry did not start after decision: %s"
                         % tr_c.get("entry_after_decision_sec"))
    # (2) 확정이 정각(+240)이면 같은 봉 시가 허용(동시각)
    st_e = empty_state("UP_ZVOL_GATE", iso(b0))
    st_e["pending"].append(mk_pending(240))
    fe = fill_pending(st_e, cdb, b0 + 300, TRACKS["UP_ZVOL_GATE"])
    if not fe or fe[0]["entry_ts_epoch"] != b0 + 240 or fe[0]["entry_after_decision_sec"] != 0:
        fails.append("P0-3 exact-minute decision did not allow the same bar open: %s"
                     % (fe[0].get("entry_ts") if fe else None))
    # (3) 확정 이후 봉이 아직 없으면 체결하지 않고 pending 유지(지나간 봉 시가 사용 금지)
    st_n = empty_state("UP_ZVOL_GATE", iso(b0))
    st_n["pending"].append(mk_pending(217))
    fn = fill_pending(st_n, CausalDB([(b0 + 180, 111.0, 112.0, 110.0, 111.5, 1.0, None)]),
                      b0 + 400, TRACKS["UP_ZVOL_GATE"])
    if fn:
        fails.append("P0-3 filled on a bar that started before decision_at: %s" % fn[:1])
    if not st_n["pending"]:
        fails.append("P0-3 dropped the pending trade instead of waiting")
    # (4) 순서 위반은 숨기지 않고 목록으로 남긴다
    bad = mk_pending(217, first_off=30)          # 봉 마감 전에 수신했다고 주장
    if "first_received_at < bar_close_at" not in causal_violations(bad, b0 + 240):
        fails.append("P0-3 did not flag first_received before bar close")
    if "entry_bar_ts < decision_at" not in causal_violations(mk_pending(217), b0 + 180):
        fails.append("P0-3 did not flag an entry before decision")
    # (5) 사전 포착 성공은 '확정 이후에 시작한 사건'만 인정
    if not pre_capture_ok(b0, b0 + 217, b0 + 217 + 60):
        fails.append("P0-3 pre_capture rejected an event after the decision")
    if pre_capture_ok(b0, b0 + 217, b0 + 200):
        fails.append("P0-3 pre_capture accepted an event that began before the decision")

    # (6) 여러 확정 시각(봉 마감~+5분)에서 체결된 **모든** 거래의 인과 순서 위반 0건
    sweep_bars = [(b0 + 60 * k, 100.0 + k, 101.0 + k, 99.0 + k, 100.5 + k, 1.0, None)
                  for k in range(1, 8)]
    n_filled = n_viol = 0
    for off in (60, 61, 120, 157, 217, 240, 300):
        st_s = empty_state("UP_ZVOL_GATE", iso(b0))
        st_s["pending"].append(mk_pending(off, first_off=60))
        got_s = fill_pending(st_s, CausalDB(sweep_bars), b0 + 400, TRACKS["UP_ZVOL_GATE"])
        for t_s in got_s:
            n_filled += 1
            n_viol += len(causal_violations(t_s))
            if int(t_s["entry_ts_epoch"]) < int(t_s["decision_epoch"]):
                n_viol += 1
    if n_viol != 0:
        fails.append("P0-3 causal violations in sweep: %d" % n_viol)
    if n_filled != 7:
        fails.append("P0-3 sweep did not fill every case: %d/7" % n_filled)

    # (7) 원장 큐 상한 초과 → 폐기 0건·무손실 아카이브(P1-2, 2026-11-19)
    import tempfile as _tf_q
    from pathlib import Path as _P_q
    qdir = _P_q(_tf_q.mkdtemp(prefix="ft-queue-"))
    try:
        old_max = _g["LEDGER_PENDING_MAX"]
        _g["LEDGER_PENDING_MAX"] = 3
        try:
            for i in range(5):
                _queue_ledger_signal(str(qdir), {"bar_ts": b0 + 60 * i, "symbol": "X"})
        finally:
            _g["LEDGER_PENDING_MAX"] = old_max
        kept = [ln for ln in (qdir / LEDGER_PENDING_FILE).read_text().splitlines() if ln.strip()]
        arch = list((qdir / "archive").glob("pending_ledger_*.jsonl")) if (qdir / "archive").exists() else []
        arch_lines = []
        for ap in arch:
            arch_lines += [ln for ln in ap.read_text().splitlines() if ln.strip()]
        if len(kept) != 3:
            fails.append("queue cap did not keep exactly the newest lines: %s" % len(kept))
        if len(arch_lines) != 2:
            fails.append("queue overflow was not archived losslessly: %s" % len(arch_lines))
        if len(kept) + len(arch_lines) != 5:
            fails.append("queue overflow lost lines: %s + %s" % (len(kept), len(arch_lines)))
        else:
            ts_kept = sorted(json.loads(x)["bar_ts"] for x in kept)
            ts_arch = sorted(json.loads(x)["bar_ts"] for x in arch_lines)
            if ts_arch != [b0, b0 + 60] or ts_kept != [b0 + 120, b0 + 180, b0 + 240]:
                fails.append("queue archive kept the wrong lines: %s / %s" % (ts_arch, ts_kept))
    finally:
        import shutil as _sh_q
        _sh_q.rmtree(qdir, ignore_errors=True)

    # --- knowledge.db 실시간 원장 append(임시 DB) — P0-1 두 케이스 분리 + P1-5 관측성
    import tempfile as _tf
    from pathlib import Path as _P
    tmp2 = _P(_tf.mkdtemp(prefix="ft-ledger-"))
    try:
        import knowledge_ledger as KL
        ldb = tmp2 / "k.db"
        sdir = tmp2 / "state"
        sdir.mkdir(parents=True, exist_ok=True)
        old_db, old_on = _g["LEDGER_DB"], _g["LEDGER_ENABLED"]
        _g["LEDGER_DB"], _g["LEDGER_ENABLED"] = ldb, True
        try:
            tr = dict(got_free or {}, metrics={"z_vol": 2.61})
            if ledger_append(TRACKS["UP_ZVOL_GATE"], tr, state_dir=str(sdir)) is not True:
                fails.append("ledger append failed")
            if ledger_append(TRACKS["UP_ZVOL_GATE"], tr, state_dir=str(sdir)) is not True:
                fails.append("ledger re-append reported failure")
            con = sqlite3.connect(str(ldb))
            rows = con.execute("select rule_id, market, eval_label, first_received_at,"
                               " confirmed_at, score, source_dataset, first_received_exact,"
                               " first_recv_lag_sec from signal_ledger").fetchall()
            con.close()
            if len(rows) != 1:
                fails.append("ledger append is not idempotent: %s rows" % len(rows))
            elif rows[0][0] != "ZVOL2.5" or rows[0][1] != "UP" or rows[0][2] != "verified_live":
                fails.append("ledger row wrong: %s" % (rows[0],))
            elif rows[0][3] is None or rows[0][4] is None:
                fails.append("ledger row lost recv_ts")
            elif rows[0][7] != 1 or rows[0][8] != (int(tr["first_received_epoch"])
                                                  - int(tr["signal_bar_epoch"]) - 60):
                fails.append("ledger row lost exact/lag evidence: %s" % (rows[0],))

            # P0-1 두 케이스 분리: exact=False / 수신지연 초과 → delayed_observation
            b1 = int(tr["signal_bar_epoch"])
            d_false = dict(tr, signal_bar_epoch=b1 - 600, first_received_epoch=b1 - 600 + 120,
                           signal_confirmed_epoch=b1 - 300,
                           first_received_at=iso(b1 - 480), first_received_exact=False)
            if ledger_append(TRACKS["UP_ZVOL_GATE"], d_false, state_dir=str(sdir)) is not True:
                fails.append("delayed (exact=False) signal was not stored at all")
            d_late = dict(tr, signal_bar_epoch=b1 - 1200, first_received_epoch=b1 - 300,
                          signal_confirmed_epoch=b1 - 290,
                          first_received_at=iso(b1 - 300), first_received_exact=True)
            if ledger_append(TRACKS["UP_ZVOL_GATE"], d_late, state_dir=str(sdir)) is not True:
                fails.append("late-collected signal was not stored at all")
            con = sqlite3.connect(str(ldb))
            lab = dict((r[0], (r[1], r[2])) for r in con.execute(
                "select bar_ts, eval_label, eval_note from signal_ledger"))
            con.close()
            if lab.get(b1 - 600, (None,))[0] != "delayed_observation":
                fails.append("exact=False label wrong: %s" % (lab.get(b1 - 600),))
            if lab.get(b1 - 1200, (None,))[0] != "delayed_observation":
                fails.append("late label wrong: %s" % (lab.get(b1 - 1200),))
            elif not str(lab.get(b1 - 1200)[1] or "").startswith("recv_lag_"):
                fails.append("late label note missing: %s" % (lab.get(b1 - 1200),))
            if lab.get(b1, (None,))[0] != "verified_live":
                fails.append("verified case label wrong: %s" % (lab.get(b1),))

            # P1-5: 적재 실패 → 실패 카운터 + 큐 + 재처리
            _g["LEDGER_DB"] = tmp2 / "missing" / "k.db"
            if ledger_append(TRACKS["UP_ZVOL_GATE"], tr, state_dir=str(sdir)):
                fails.append("ledger append did not fail soft on a bad path")
            hp = json.loads((sdir / LEDGER_HEALTH_FILE).read_text())
            h = (hp.get("tracks") or {}).get("UP_ZVOL_GATE") or {}
            if int(h.get("fail_total") or 0) != 1 or int(h.get("queued") or 0) != 1:
                fails.append("ledger health did not record the failure: %s" % h)
            pend = (sdir / LEDGER_PENDING_FILE)
            if not pend.exists() or len(pend.read_text().strip().splitlines()) != 1:
                fails.append("pending ledger queue missing the failed signal")
            # 연속 실패 3회 → 경고
            for _k in range(2):
                ledger_append(TRACKS["UP_ZVOL_GATE"], dict(tr, signal_bar_epoch=b1 - 60 * (_k + 3)),
                              state_dir=str(sdir))
            h = (json.loads((sdir / LEDGER_HEALTH_FILE).read_text()).get("tracks") or {}).get(
                "UP_ZVOL_GATE") or {}
            if not h.get("warn") or int(h.get("consecutive_fail") or 0) < LEDGER_WARN_AFTER:
                fails.append("consecutive ledger failures did not raise a warning: %s" % h)
            # 원장이 돌아오면 큐를 재처리하고 경고를 내린다
            _g["LEDGER_DB"] = ldb
            flushed = flush_pending_ledger(str(sdir), TRACKS["UP_ZVOL_GATE"])
            if not flushed or flushed.get("ok") != 3 or flushed.get("left") != 0:
                fails.append("pending ledger was not retried: %s" % (flushed,))
            h = (json.loads((sdir / LEDGER_HEALTH_FILE).read_text()).get("tracks") or {}).get(
                "UP_ZVOL_GATE") or {}
            if h.get("warn") or int(h.get("retry_ok") or 0) < 1:
                fails.append("ledger health did not clear after a successful retry: %s" % h)
            con = sqlite3.connect(str(ldb))
            n_all = con.execute("select count(*) from signal_ledger").fetchone()[0]
            con.close()
            if n_all != 5:      # 1(verified) + 2(delayed) + 2(재처리로 채워진 다른 봉) — tr 재삽입은 멱등
                fails.append("ledger rows after retry wrong: %s" % n_all)
        finally:
            _g["LEDGER_DB"], _g["LEDGER_ENABLED"] = old_db, old_on
    finally:
        import shutil as _sh
        _sh.rmtree(tmp2, ignore_errors=True)

    _g["LEDGER_ENABLED"] = _ledger_was
    print(json.dumps({"ok": not fails, "fails": fails}, ensure_ascii=False))
    return 0 if not fails else 1


# ---------------------------------------------------------------------- main

def main(argv=None):
    ap = argparse.ArgumentParser(description="Forward paper-trading tracker")
    ap.add_argument("--track", choices=sorted(TRACKS), required=False)
    ap.add_argument("--state-dir", required=False,
                    help="the scheduled action's state/ directory")
    ap.add_argument("--state-file", required=False, default=None,
                    help="state file name inside --state-dir (default: the "
                         "track's own file, e.g. forward_trades_gen16.json)")
    ap.add_argument("--db", required=False, help="override the candle DB path")
    ap.add_argument("--check-elapsed", type=float, default=None,
                    help="seconds check.sh already spent; skip when >= 48")
    ap.add_argument("--max-runtime", type=float, default=DEFAULT_MAX_RUNTIME_SEC)
    ap.add_argument("--now", default=None, help="ISO timestamp override (testing)")
    ap.add_argument("--replay-start", default=None)
    ap.add_argument("--replay-end", default=None)
    ap.add_argument("--step-min", type=int, default=5)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--reset", action="store_true", help="start a fresh state file")
    ap.add_argument("--allow-shrink", action="store_true",
                    help="장부 가드가 막는 '청산 건수 감소'를 의도적 유지보수로 허용")
    ap.add_argument("--no-ledger", action="store_true",
                    help="do not append new signals to knowledge.db (replay/debug)")
    ap.add_argument("--ledger-db", default=None,
                    help="실시간 원장 경로(기본: <state-dir>/knowledge.db — 예약 실행은 "
                         "자기 state/ 밖이 읽기전용이라 여기에 쓴다)")
    ap.add_argument("--self-test", action="store_true")
    ap.add_argument("--reconcile", action="store_true",
                    help="PATCH(#1): stats(lifetime) ↔ closed 창 ↔ 아카이브 항등식 검사만 하고 끝낸다")
    ap.add_argument("--recompute-cost", action="store_true",
                    help="P122(D4): 확정 거래의 순손익을 실측 왕복비용 기준으로 소급 재계산한다"
                         "(--dry-run 이면 계산만 하고 장부를 쓰지 않는다)")
    ap.add_argument("--micro-db", default=None, help="호가 마이크로 DB 경로(기본 upbit_micro.db)")
    ap.add_argument("--verbose", action="store_true")
    args = ap.parse_args(argv)

    if args.self_test:
        return self_test()

    if not args.track or not args.state_dir:
        ap.error("--track and --state-dir are required")

    global LEDGER_ENABLED, LEDGER_DB
    if args.no_ledger or args.dry_run or args.replay_start:
        # 과거 재생·드라이런은 라이브 관측이 아니다 → 원장에 verified_live로 넣지 않는다.
        LEDGER_ENABLED = False

    # 실시간 원장 위치(P1-5): 예약 실행의 check 샌드박스에서는 research/가 읽기전용이다.
    #   그래서 기본값은 트랙 상태파일과 같은 디렉터리의 knowledge.db 이고,
    #   state-dir 없이 도는 진단·연구 실행만 research/knowledge.db를 쓴다.
    if args.ledger_db:
        LEDGER_DB = Path(args.ledger_db)
    elif args.state_dir:
        LEDGER_DB = Path(args.state_dir) / "knowledge.db"

    if args.check_elapsed is not None and args.check_elapsed >= CHECK_ELAPSED_LIMIT:
        return 0  # check.sh is already slow; stay out of its way

    t_start = time.monotonic()
    deadline = t_start + max(0.2, float(args.max_runtime))
    cfg = TRACKS[args.track]
    state_dir = Path(args.state_dir)
    state_file = args.state_file or cfg.get("state_file") or STATE_FILE
    state_path = state_dir / state_file
    global ARCHIVE_DIR              # PATCH(#1): 절단 아카이브 위치 = 이 액션의 state/
    ARCHIVE_DIR = str(state_dir)
    db_path = Path(args.db) if args.db else state_dir / cfg["db"]

    if getattr(args, "recompute_cost", False):
        # P122(D4): 소급 재계산 — 봉 DB 가 없어도 된다(진입·청산 가격과 호가 원장만 쓴다).
        #   쓰기 전에 장부·아카이브 백업을 뜼는다(원본 보존).
        import shutil as _sh
        micro = args.micro_db or str(MICRO_DB)
        now_ep0 = int(parse_dt(args.now)) if args.now else int(time.time())
        if not args.dry_run:
            stamp = datetime.now(KST).strftime("%Y%m%dT%H%M%S")
            for p in (state_path, _archive_path()):
                if Path(p).exists():
                    _sh.copy2(str(p), "%s.bak_p122cost_%s" % (p, stamp))
        state0, _rec0 = load_state(state_path, args.track, iso(now_ep0))
        rep = recompute_cost_basis(state0, cfg, archive_path=str(_archive_path()),
                                   dry_run=bool(args.dry_run), micro_db=micro)
        rep["state_file"] = str(state_path)
        rep["archive"] = str(_archive_path())
        if not args.dry_run:
            rep["reconcile"] = reconcile_state(state0, archive_ids=_archive_ids()[0])
            rep["save"], rep["save_verdict"] = guarded_save(
                state_path, state0, allow_reset=bool(args.reset), allow_shrink=True)
            if not rep["save"]:
                return 2
        print(json.dumps(rep, ensure_ascii=False, default=str))
        return 0

    if not db_path.exists():
        print("forward_tracker: missing DB %s" % db_path, file=sys.stderr)
        return 0  # nothing to track yet; never fail the parent check

    now_ep = int(parse_dt(args.now)) if args.now else int(time.time())
    if args.reset:
        # --reset 은 '정말 처음부터' — 자동복구용 .lastgood 까지 지워야 새 장부가 시작된다.
        for _p in (state_path, lastgood_path(state_path)):
            try:
                _p.unlink()
            except FileNotFoundError:
                pass
        _guard_log(state_dir, {"event": "reset_requested", "file": state_file,
                               "track": args.track})

    state, recovered = load_state(state_path, args.track, iso(now_ep))
    if recovered and args.verbose:
        print("state file was missing/unreadable; continued from lastgood or a fresh state")

    if getattr(args, "reconcile", False):
        ids, rows = _archive_ids()
        rep = reconcile_state(state, archive_ids=ids)
        rep["archive"] = {"path": str(_archive_path()), "rows": rows, "ids": len(ids)}
        print(json.dumps(rep, ensure_ascii=False))
        return 0 if rep["ok"] else 3

    try:
        db = CandleDB(db_path, cfg, state_dir=args.state_dir)
    except sqlite3.Error as exc:
        # P0-4: 열기 실패는 조용히 0(정상)으로 끝내지 않는다 — health 파일에 사유가 남는다.
        print("forward_tracker: cannot open DB: %s" % exc, file=sys.stderr)
        return 2

    try:
        if args.replay_start:
            replay(state, db, cfg, args, deadline)
        else:
            # 미적재 큐 재처리(지난 실행이 원장에 못 넣은 신호). 예산을 조금만 쓴다.
            if LEDGER_ENABLED and not args.dry_run:
                try:
                    flushed = flush_pending_ledger(str(state_dir), cfg)
                    if flushed and args.verbose:
                        print("  ledger retry %s" % json.dumps(flushed, ensure_ascii=False))
                except Exception:
                    pass
            if args.verbose:
                print("[%s] now=%s window=%ds ledger=%s" % (
                    args.track, iso(now_ep), SIGNAL_WINDOW_SEC, LEDGER_DB))
            run_once(cfg, state, db, now_ep, deadline, args.verbose,
                     state_dir=str(state_dir))
    except Exception as exc:  # never let the tracker disturb the parent check
        state["last_status"] = {"ok": False, "error": str(exc)[:300],
                                "at": iso(now_ep)}
        if not args.dry_run:
            ok_save, verdict = guarded_save(state_path, state, allow_reset=bool(args.reset),
                                            allow_shrink=bool(args.allow_shrink))
            if not ok_save:
                print("forward_tracker: save blocked in error path: %s" % verdict, file=sys.stderr)
        print("forward_tracker: %s" % exc, file=sys.stderr)
        return 0
    finally:
        db.close()

    state["last_status"] = {
        "ok": True,
        "at": iso(now_ep),
        "track": args.track,
        "state_file": state_path.name,
        "runtime_ms": int((time.monotonic() - t_start) * 1000),
        "check_elapsed_s": args.check_elapsed,
        "budget_exceeded": time.monotonic() > deadline,
    }
    if LEDGER_ENABLED and not args.dry_run:
        # 원장 적재 상태(P1-5) — 실패·큐·경고가 장부에도 보이게 한다.
        try:
            h = (load_ledger_health(str(state_dir)).get("tracks") or {}).get(args.track) or {}
            state["last_status"]["ledger"] = {
                "db": str(LEDGER_DB), "ok_total": h.get("ok_total"),
                "fail_total": h.get("fail_total"), "queued": h.get("queued"),
                "retry_ok": h.get("retry_ok"), "retry_fail": h.get("retry_fail"),
                "consecutive_fail": h.get("consecutive_fail"),
                "warn": bool(h.get("warn")), "last_error": h.get("last_error"),
            }
        except Exception:
            pass
    if not args.dry_run:
        ok_save, verdict = guarded_save(state_path, state, allow_reset=bool(args.reset),
                                       allow_shrink=bool(args.allow_shrink))
        if not ok_save:
            # 저장을 막았다 = 장부 손실 위험 → 조용한 정상(1)이 아니라 오류(2)로 알린다.
            print("forward_tracker: ledger save guard blocked the write (%s)" % verdict,
                  file=sys.stderr)
            return 2
        if verdict not in ("ok", "no_previous_file"):
            print("forward_tracker: ledger save guard verdict: %s" % verdict, file=sys.stderr)

    if args.verbose or args.replay_start:
        print(json.dumps(summarize(state), ensure_ascii=False))
    return 0


def replay(state, db, cfg, args, deadline):
    """Walk a historical clock in --step-min steps (verification only)."""
    start = int(parse_dt(args.replay_start))
    end = int(parse_dt(args.replay_end)) if args.replay_end else int(time.time())
    state["forward_started_at"] = iso(start)
    state["symbol_first_seen"] = {}
    state["last_signal_ts"] = {}
    t = start
    while t <= end:
        run_once(cfg, state, db, t, time.monotonic() + 20.0, args.verbose,
                 state_dir=args.state_dir)
        t += args.step_min * 60
    print(json.dumps(summarize(state), ensure_ascii=False))


if __name__ == "__main__":
    sys.exit(main())
