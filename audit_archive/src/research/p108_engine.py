#!/usr/bin/env python3
"""P108 — 자가발전 패턴 연구 엔진 (0원 파이썬 · AI 호출 0).

왜 만들었나 (2026-11-29 108차)
  기존 `auto_researcher.py` 는 **DEV 입력 서명이 바뀔 때만** 272 격자를 돌렸다. DEV 창은
  완결 거래일이 쌓여야 넓어지므로 하루 대부분의 30분 회차가 `eval=same_dev_signature`,
  `tested=0` 으로 끝났고, 하루 한 번 서명이 바뀐 회차는 적재(16초) + 격자(21초)가 예산을 넘겨
  `budget_stop` 으로 미뤄졌다(11-23~11-29 실측). 즉 "매 회차 새 데이터를 파는" 엔진이 아니었다.

이 엔진이 바꾸는 것
  1) **게이트를 데이터 증가로 바꾼다.** 날짜 서명이 아니라 `이번 창의 표본이 늘었는가` 로
     재평가한다. 회차마다 (a) 아직 안 본 후보 배치 1개 + (b) 새 표본이 쌓인 watch/상위 후보
     재평가 배치 1개를 시간 예산 안에서 돌린다. 완료 조합은 `p108_trials` 에 체크포인트로 남아
     같은 데이터 버전에서 두 번 계산하지 않는다.
  2) **100% 데이터 우선 역추출.** 미리 정한 기법 격자가 아니라, +3%/+5% 급등 사건과 비급등
     대조군을 창 전체에서 뽑아 **어떤 특징이 어느 문턱에서 갈라지는지** 센서스(census)를 만들고,
     그 상위 특징에서만 조건 후보를 생성한다. 반려된 2조건 후보는 다음 순위 특징으로 확장(beam)해
     새 후보를 만든다.
  3) **새 재료.** 1분봉 18피처에 더해 `upbit_micro.db`(호가 스프레드·양방향 5단 잔량·체결강도)를
     판단 시각에 실제로 **수신 가능했던** 버킷만 붙인다. 원장(`knowledge.db`)의 연구 큐
     (P103-A 바이낸스 동반 / P103-C 추격 금지)는 `p108_queue` 로 연결해, 지금 데이터로 평가
     가능한 것은 후보로 넣고 불가능한 것은 사유와 함께 남긴다.
  4) **엄격 검증.** 판단 시각 = 그 봉의 **실수신 시각**(bar_receipts.received_at), 진입 = 수신
     이후 첫 봉 시가 → 미래 봉·미래 스냅숏을 쓰지 않는다. 비용은 0.20% 고정이 아니라
     **실측 호가 스프레드 + 왕복 수수료 0.10%**. OOS 는 시간 순서 마지막 구간, 95% CI 는
     **일(day) 블록 부트스트랩**. CI 하한 > 0 + 정밀도 우위 + 다중비교 보정을 모두 넘어야
     승격(`p108_promotions`)이고, 아니면 `tested>0, passed=0` 으로 정직하게 남긴다.
  5) **청산 틀 교체(p108/1.2.0 · P113).** 구 `TP5/SL3/60분` 단일 틀은 +5% 전에 -3% 를 먼저
     맞는 비율(67~70%) 때문에 예측력이 높은 신호까지 전부 적자로 만들었다(P112 실측). 그래서
     청산 규격을 **`TP4/120분`·`TP5/120분`·`TP6/120분` (손절 없음, 120분 시간청산)** 3개로
     바꾸고, 손익비가 걸린 세 규격을 **모두** 평가한다(사전 등록 — 결과를 보고 고르지 않는다).
     선택은 **종목당 동시 3슬롯 FIFO**(120분 보유 → 같은 종목 3계좌까지), 검증은
     **에피소드 단위(같은 종목의 겹치는 보유를 1건으로 묶음) 95% CI 하한 > 0**. 거래 단위 일
     블록 CI 도 함께 요구한다 — 겹치는 보유를 거래 수로 세면 표본이 부풀어 CI 가 좁아지는
     착시(거짓 양성)를 막기 위해서다.
  6) **표본 커버리지(p108/1.2.0).** 수집기가 종목을 순환 조회하므로 1분봉에는 1~3분 공백이
     흔하다. 종전에는 90초 넘는 공백마다 세그먼트를 끊어 121연속봉이 있는 65~74종목만 썼다.
     이제 **3분 이하 공백은 같은 세션으로 병합**하되, 판단 조건을 함께 조인다 — 60봉 직전
     창의 실제 시간 폭 ≤ 65분, 진입봉은 판단 후 3분 이내, 전방 120분 관측 비율 ≥ 75%,
     120분 종가봉이 지평 10분 이내. 값은 채워 넣지 않는다(관측된 봉만 쓴다).

  7) **2-lane 분리(p108/1.4.0, 2026-12-05).** 종전 `full`(24시간 주기 전 구간 훑기)이 회차 읽기 창을
     20종목 × 10일로 고정해 **최신 lane 을 막았다**(12-04 04:48 이후 38시간 신규 표본 0행, 17:45 회차
     read_done=4·new=0). 이제 매 회차 ① latest(최근 mature 판단, 종목별 원자 frontier)를 먼저 돌리고
     ② bounded backfill(독립 frontier, 회차당 1~2종목·남은 예산만큼)을 뒤에 둔다. `full` 은 전역
     모드가 아니며, `last_full_load` 는 모든 종목이 실제 창 깊이까지 덮였을 때만 갱신한다. 24시간 지난
     pending 은 삭제하지 않고 `p108_unresolved` 에 격리한다. read/compute/commit 은 예산을 나누고
     (symbol,bar_ts) 유니크 인덱스로 중복을 막는다. f13 은 정의를 바꾸지 않고 `p108_dayopen` 캐시
     (그 KST 날 첫 관측봉 종가)로 계산해, 자정까지 거슬러 읽던 18시간 읽기를 없앴다.

읽기 전용: 운영 DB(`upbit_1m.db`, `upbit_micro.db`)는 mode=ro 만. 쓰기는 이 액션의 state/ 안
(`p108_engine.db`, `p108_status.json`)뿐이다(예약 샌드박스에서 research/ 는 읽기 전용).

사용
  python3 research/p108_engine.py --state <액션 state 디렉터리> [--budget 20] [--rebuild-days 10]
                                  [--batch 24] [--batches 2] [--quiet] [--json-out path]
"""
from __future__ import annotations

import argparse
import faulthandler
import hashlib
import signal
import json
import math
import os
import stat
import pickle
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
import p108_hf_orderbook_feed as HFF          # 15초 호가 변화량 피드(P111)

WS = Path("/workspace")
UP_STATE = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state"
# 시험(동결 스냅숏·임시 state)에서만 환경변수로 바꾼다. 운영 기본값은 수집 액션 state 그대로.
BARS_DB = Path(os.environ.get("P108_BARS_DB") or (UP_STATE / "upbit_1m.db"))
MICRO_DB = Path(os.environ.get("P108_MICRO_DB") or (UP_STATE / "upbit_micro.db"))

ENGINE_VERSION = "p108/1.6.0"
FEATURE_VERSION = "feat/1m18+micro12+hf16"
EXIT_VERSION = "exit/tp456-nostop-120m-slots3-ep"

# ── 고정 사양(바꾸면 버전을 올린다)
HOLD = 120                     # 청산 전방 창(분) — P113: 120분 시간청산(손절 없음)
HOLD_LEGACY = 60               # 구 청산 틀(TP5/SL3/60분) — 비교 기록 전용
TP, SL = 0.05, 0.03            # 구 청산 틀 익절/손절(legacy 라벨·비교용)
TP3 = 0.03                     # 사건 정의 2(+3%)
# 청산 규격 3개(사전 등록). 손절 없음 + 120분 시간청산. `x{4,5,6}_gross` 열이 이 셋의 gross%.
EXITS = (("x4", 4.0), ("x5", 5.0), ("x6", 6.0))
PRIMARY_EXIT = "x5"            # 대표 지표(정렬·보고용). 승격은 셋 중 하나라도 통과하면 된다.
SLOTS = 3                      # 종목당 동시 보유 슬롯(120분 보유를 실제 계좌처럼 센다)
CENSUS_EVENT = "lab5_120"      # 센서스 사건 = +5% 도달(120분 지평, 청산 틀과 일치)
# 표본 커버리지(공백 허용) — 값은 채우지 않고, 조건으로만 받아들인다.
GAP_MAX_MIN = 3                # 3분 이하 공백은 같은 세션(관측 1~2봉 결번)
LOOK_SPAN_MAX_MIN = 65         # 60봉 직전 창의 실제 시간 폭 상한(결번 누적 방지)
FWD_COV_MIN = 0.75             # 전방 120분 중 관측봉 비율 하한
FWD_TAIL_MAX_MIN = 10          # 120분 종가봉이 지평에서 이내여야 한다
# ── 2026-12-05 P108-EVAL-BOTTLENECK 개선(격리 사본 전용 상수) ────────────
MATURE_GATE_MIN = HOLD + FWD_TAIL_MAX_MIN + 2      # 132분 = 엔진 만기 게이트(now − 132분)
WINDOW_CACHE_VERSION = 3       # 증분 창 캐시 스키마(복합 워터마크 created_at+mut_seq)
WCACHE_MIN_FREE_BYTES = 300 * 1024 * 1024   # 캐시(~75MB) 쓰기 전 최소 여유(4배)
WCACHE_MAX_BYTES = 180 * 1024 * 1024        # 읽기 허용 최대 크기(손상/거대 파일 거부)
WCACHE_MAX_LOAD_S = 1.5        # 캐시 unpickle 시간 상한(넘으면 전량 SQL 폴백)
CENSUS_MIN_ROWS = 600          # 센서스 재계산 최소 신규 표본(그 아래는 캐시 재사용)
CENSUS_MAX_AGE_S = 1800        # 센서스 캐시 최대 수명(30분)
EVAL_FLOOR_S = 2.0             # 평가 시작 전 반드시 남겨 둘 시간(하드 마감 기준)
REINFORCE_CAP_S = 1.0          # 소급·보강(HF/바이낸스) 단계 1회 상한
TAIL_CAP_S = 0.8               # 꼬리 단계(지표·계보·원장) 1회 상한
ENTRY_MAX_LAG_SEC = 180        # 진입봉은 판단 시각 +3분 이내
MIN_EP = 6                     # 에피소드 단위 CI 를 신뢰하는 최소 에피소드 수
MAKER_RT_PCT = 0.10            # 참고용 지정가 왕복 수수료(%). 승격 게이트에는 쓰지 않는다
FEE_ROUND_TRIP = 0.0010        # 왕복 수수료 0.10% (업비트 0.05%×2)
BUDGET_PER_DAY = 10            # 온라인 FIFO 일 예산(기존 평가기와 동일)
COOLDOWN_SEC = 1800            # 종목 쿨다운 30분
MIN_PRICE = 10.0               # KRW 노이즈 컷
MIN_TV60 = 1e8                 # 60분 거래대금 하한(1억원) — 유동성 최소선
STALE_MAX_SEC = 600            # 수신 지연이 10분을 넘으면 그 봉은 판단 불가(stale)
FEAT_MAX_AGE_S = 900           # 마이크로·바이낸스 스냅숏이 판단 시각보다 15분 넘게 낡으면 쓰지 않는다
MAX_DAYS = 10                  # 분석 창 최대 일수
FULL_LOAD_EVERY = 24 * 3600    # 전 구간 훑기 주기(예산 때문에 종목 20개씩 나누어 진행)
FULL_CHUNK = 20                # 전 구간 훑기 1회차 종목 수
# 읽기 프리롤(2026-12-05): 판단봉 t 의 60봉 창은 `span60 <= 65분` 이라, 워터마크 앞 67분만 읽어도
#   받아들여지는 판단봉의 60봉 룩백이 전부 창 안에 들어온다(그보다 긴 창은 어차피 span_skip).
PREROLL_SEC = (LOOK_SPAN_MAX_MIN + 2) * 60
OOS_FRAC = 0.30                # 창의 마지막 30%를 OOS(최소 3일)
MIN_OOS_DAYS = 3
MIN_OOS_SEL = 20
MIN_TOTAL_SIG = 30
MIN_OOS_EP = 6
MIN_EDGE_PREC = 0.05
ALPHA = 0.05
BOOT_B = 1000
REFRESH_MIN_NEW = 900          # 재평가를 허용하는 최소 신규 표본 수(≈20분)
# 2026-12-05 증분 창 캐시: 이번 회차 적재가 **재작성(delete→insert)** 한 종목·구간.
#   캐시는 delta 만 이어 붙이므로, 삭제된 행(재계산에서 빠진 봉)을 캐시에서 먼저 지워야
#   전량 읽기와 같은 프레임이 된다(패리티 시험 R2 에서 잡힌 실제 불일치).
_WINDOW_MUT = {}
# 이번 회차 15초 호가 소급이 **값을 바꾼 종목**. 표본 행의 created_at 은 그대로라 delta 로는
#   잡히지 않는다 — 다음 회차 캐시 적재 때 이 종목들의 h* 열만 DB 에서 다시 읽어 덮는다.
_HF_DIRTY = set()
STABLE = {"KRW-USDT", "KRW-USDC", "KRW-USDS", "KRW-USDE", "KRW-USDG", "KRW-PYUSD",
          "KRW-EURC", "KRW-JPYC", "KRW-BUSD", "KRW-DAI"}

F1M = ["ret5", "ret15", "ret30", "ret60", "z_ret5", "z_ret15", "pct", "vol_ratio",
       "z_vol", "vcontract", "range_pos", "dist_high60", "log_tv60", "ret_from_open",
       "up_frac", "tv5_share", "prior15", "ret1_sum5"]
FMX = ["spread_bp", "log_bid_depth", "log_ask_depth", "depth_imb", "conc_diff",
       "size5_imb", "size1_imb", "buy_ratio", "netbuy_norm", "log_n_trades",
       "bar5_imb", "z_buy", "bn_ret3", "bn_ret15"]
FMX_LOCAL = [f for f in FMX if not f.startswith("bn_")]   # micro_5m 에 실제로 있는 12개
# P111 — 15초 호가 변화량(upbit_ob_hf.db). 레벨이 아니라 변화량이고, 지평은 버스트 구조에 맞춘 15/45/300초.
FHF = list(HFF.FHF)
HF_MAX_AGE_S = HFF.HF_MAX_AGE_S
HF_LOOKBACK_S = HFF.DEFAULT_LOOKBACK_S

FCOL = {name: f"f{i}" for i, name in enumerate(F1M)}
FCOL.update({name: f"m{i}" for i, name in enumerate(FMX)})
FCOL.update({name: f"h{i}" for i, name in enumerate(FHF)})

T0 = time.monotonic()
# 셸 `timeout` 이 SIGABRT 를 보내면 현재 스택을 p108_err.log 에 남긴다(다음 진단용).
try:
    faulthandler.enable()
    faulthandler.register(signal.SIGABRT, all_threads=True)
except Exception:
    pass

# 셸 `timeout` 은 **프로세스 시작**(파이썬 인터프리터 포함)부터 센다. 모듈 T0 는 import 가 끝난
# 시점이므로, 둘의 차이(import 에 쓴 시간, 실측 4~5초)를 빼지 않으면 우리 내부 마감이 셸 상한보다
# 늦어져 SIGKILL(rc=124·stdout 없음)로 회차 기록이 사라진다(2026-12-01 실측: 11:18·11:32 등
# 4회 연속 p108=no-json(rc=124)).
def proc_age_s() -> float:
    """이 프로세스가 시작된 뒤 흐른 초(/proc 기반). 실패하면 0."""
    try:
        with open("/proc/self/stat", "r") as f:
            start_ticks = int(f.read().split()[21])
        hz = float(os.sysconf("SC_CLK_TCK") or 100)
        with open("/proc/uptime", "r") as f:
            up = float(f.read().split()[0])
        return max(0.0, up - start_ticks / hz)
    except Exception:
        return 0.0


def install_deadline(conn, deadline) -> None:
    """SQLite 진행 콜백으로 **한 질의의 폭주**를 deadline 에서 끊는다.

    SIGALRM 은 C 함수(SQLite 질의)가 도는 동안 핸들러가 실행되지 않아 watchdog 이 늦는다.
    질의 자체를 중단시키려면 progress handler 가 유일하다(반환 1 = interrupt).
    callback 은 VM 명령 2만 개마다 불리므로, 오버헤드는 무시할 수준이다.
    """
    try:
        if deadline is None:
            conn.set_progress_handler(None, 0)
        else:
            conn.set_progress_handler(lambda: 1 if time.monotonic() > deadline else 0, 20000)
    except Exception:
        pass


# 회차 도중 watchdog 이 걷어가도 **여기까지의 진척**은 보고에 남긴다(부분 완료 보고).
_PROGRESS: dict = {}


def now_kst() -> str:
    return datetime.now(timezone(timedelta(hours=9))).strftime("%Y-%m-%d %H:%M:%S")


def log(msg: str, quiet=False):
    if not quiet:
        print(msg, flush=True)


# ─────────────────────────────────────────────────────────── DB
SCHEMA = """
CREATE TABLE IF NOT EXISTS p108_meta(key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS p108_ckpt(market TEXT PRIMARY KEY, last_bar_ts INTEGER, updated_at TEXT);
-- 2026-12-05 읽기 워터마크 수리: 읽기 워터마크. ckpt 는 '표본이 생긴 마지막 봉'이라 표본 0인 종목은
--   전진하지 않아 매 전 구간 회차가 10일치를 다시 읽었다. scan 은 **읽고 판정을 끝낸 봉**을 따로
--   기록해 다음 읽기의 하한으로 쓴다(라벨 확정 여유 120분은 남긴다).
CREATE TABLE IF NOT EXISTS p108_scan(market TEXT PRIMARY KEY, last_scan_ts INTEGER, updated_at TEXT);
-- 2026-12-05 2-lane: backfill lane 의 **독립 frontier**. covered_from = 이 종목에서 가장 오래된
--   '덮은' 봉. now-days 까지 내려가면 그 종목은 cycle 완료다(latest lane 과 커서를 공유하지 않는다).
CREATE TABLE IF NOT EXISTS p108_backfill(market TEXT PRIMARY KEY, covered_from INTEGER, updated_at TEXT);
-- 2026-12-05 pending 영구 큐: 24시간 지난 미성숙 판단봉을 **삭제하지 않고** 격리한다(소급 판단 금지).
CREATE TABLE IF NOT EXISTS p108_unresolved(market TEXT NOT NULL, bar_ts INTEGER NOT NULL, reason TEXT,
  first_seen TEXT, last_seen TEXT, attempts INTEGER DEFAULT 1, PRIMARY KEY(market, bar_ts));
CREATE INDEX IF NOT EXISTS ix_p108_unresolved_reason ON p108_unresolved(reason, bar_ts);
-- f13(그 날 시가 대비) 캐시: KST 날짜별 첫 관측봉 종가. 자정까지 거슬러 읽지 않기 위한 것.
CREATE TABLE IF NOT EXISTS p108_dayopen(market TEXT NOT NULL, day_i INTEGER NOT NULL, ts INTEGER,
  price REAL, PRIMARY KEY(market, day_i));
-- latest lane 이 **읽기 시작한 가장 이른 자리**(floor). backfill 은 이 자리부터 아래로 덮는다 —
--   두 lane 사이에 표본이 비는 띠(첫 창의 앞 60봉)가 생기지 않게 하는 경계다(12-05 T3 실측).
CREATE TABLE IF NOT EXISTS p108_latest(market TEXT PRIMARY KEY, floor_ts INTEGER, updated_at TEXT);
-- 2026-12-05 pending: 읽고 판정했지만 **성숙 창보다 오래된 미성숙** 판단봉. scan 워터마크는 이 봉을
--   이미 지나갔을 수 있으므로, 이 표가 그 봉의 feature context(전일 포함)를 다시 읽게 한다.
CREATE TABLE IF NOT EXISTS p108_pending(market TEXT PRIMARY KEY, oldest_ts INTEGER, updated_at TEXT);
CREATE TABLE IF NOT EXISTS p108_samples(
  market TEXT NOT NULL, symbol TEXT NOT NULL, bar_ts INTEGER NOT NULL,
  day TEXT, day_i INTEGER, tod INTEGER, price REAL, entry_ts INTEGER, delay_s REAL,
  f0 REAL, f1 REAL, f2 REAL, f3 REAL, f4 REAL, f5 REAL, f6 REAL, f7 REAL, f8 REAL,
  f9 REAL, f10 REAL, f11 REAL, f12 REAL, f13 REAL, f14 REAL, f15 REAL, f16 REAL, f17 REAL,
  m0 REAL, m1 REAL, m2 REAL, m3 REAL, m4 REAL, m5 REAL, m6 REAL, m7 REAL, m8 REAL,
  m9 REAL, m10 REAL, m11 REAL, m12 REAL, m13 REAL, micro_ts INTEGER, spread_bp REAL, cost_pct REAL,
  h0 REAL, h1 REAL, h2 REAL, h3 REAL, h4 REAL, h5 REAL, h6 REAL, h7 REAL,
  h8 REAL, h9 REAL, h10 REAL, h11 REAL, h12 REAL, h13 REAL, h14 REAL, h15 REAL,
  hf_ts INTEGER, hf_lag_s REAL,
  cost_src TEXT, fwd_max REAL, lab3 INTEGER, lab5 INTEGER, gross_pct REAL, net_pct REAL,
  hold_pct REAL, lead_min REAL, created_at TEXT,
  x4_gross REAL, x5_gross REAL, x6_gross REAL, lead4 REAL, lead5 REAL, lead6 REAL,
  lab5_120 INTEGER, fmax120 REAL, mae120 REAL, c120_pct REAL, cov120 REAL, span60 REAL,
  bn_ts INTEGER, mut_seq INTEGER);
CREATE INDEX IF NOT EXISTS ix_p108_samples_day ON p108_samples(day_i, market);
CREATE INDEX IF NOT EXISTS ix_p108_samples_sym ON p108_samples(symbol, bar_ts);
CREATE INDEX IF NOT EXISTS ix_p108_samples_mkt ON p108_samples(market);
-- 소급 작업(바이낸스·15초 호가)은 '아직 안 채운 행'만 본다. 부분 인덱스가 없으면 141k행(100MB)
-- 전체 스캔+정렬이 매 회차 10~16초를 먹는다(2026-11-29 실측).
CREATE INDEX IF NOT EXISTS ix_p108_samples_bn_null ON p108_samples(bar_ts) WHERE bn_ts IS NULL;
CREATE INDEX IF NOT EXISTS ix_p108_samples_hf_null ON p108_samples(symbol, bar_ts) WHERE hf_ts IS NULL;
CREATE TABLE IF NOT EXISTS p108_census(
  window_id TEXT, family TEXT, feature TEXT, n_event INTEGER, n_control INTEGER,
  mean_event REAL, mean_control REAL, auc REAL, thr REAL, direction TEXT,
  lift REAL, event_hit INTEGER, all_hit INTEGER, score REAL, created_at TEXT,
  PRIMARY KEY(window_id, family, feature));
CREATE TABLE IF NOT EXISTS p108_candidates(
  cand_id TEXT PRIMARY KEY, window_id TEXT, family TEXT, conds_json TEXT, source TEXT,
  rank REAL, created_at TEXT);
CREATE TABLE IF NOT EXISTS p108_trials(
  trial_id TEXT PRIMARY KEY, cand_id TEXT, window_id TEXT, family TEXT, conds_json TEXT,
  data_version TEXT, n_rows INTEGER, n_sig INTEGER, n_sel INTEGER, per_day REAL,
  prec3 REAL, prec5 REAL, base5 REAL, mean_net REAL, median_net REAL, win REAL,
  n_days INTEGER, n_days_pos INTEGER, dev_json TEXT, oos_json TEXT,
  ci_lo REAL, ci_hi REAL, hold_net REAL, hold_ci_lo REAL, hold_ci_hi REAL, lead_med REAL,
  oos_start INTEGER, oos_end INTEGER, n_oos_days INTEGER,
  boot_B INTEGER, p_value REAL, alpha_eff REAL,
  verdict TEXT, reason TEXT, source TEXT, evaluated_at TEXT,
  specs_json TEXT, spec TEXT, ep_mean REAL, ep_ci_lo REAL, ep_ci_hi REAL, n_ep INTEGER,
  spec_pass TEXT, exit_hold INTEGER, slots INTEGER);
CREATE INDEX IF NOT EXISTS ix_p108_trials_cand ON p108_trials(cand_id, data_version);
CREATE TABLE IF NOT EXISTS p108_oos_ledger(
  cand_id TEXT, oos_start TEXT, oos_end TEXT, decision TEXT, at TEXT,
  PRIMARY KEY(cand_id, oos_start, oos_end));
CREATE TABLE IF NOT EXISTS p108_promotions(
  cand_id TEXT PRIMARY KEY, window_id TEXT, family TEXT, conds_json TEXT, metrics_json TEXT,
  status TEXT, promoted_at TEXT);
CREATE TABLE IF NOT EXISTS p108_queue(
  hypothesis_id TEXT PRIMARY KEY, market TEXT, status TEXT, reason TEXT, detail_json TEXT,
  checked_at TEXT);
CREATE TABLE IF NOT EXISTS p108_rounds(
  round_id TEXT PRIMARY KEY, at TEXT, window_id TEXT, budget_s REAL, sec REAL,
  tested INTEGER, promoted INTEGER, watch INTEGER, rej INTEGER, tested_new INTEGER,
  tested_refresh INTEGER, feed TEXT, note TEXT, json TEXT);
CREATE TABLE IF NOT EXISTS p108_holds(
  cand_id TEXT PRIMARY KEY, family TEXT, spec TEXT, status TEXT NOT NULL, reason TEXT NOT NULL,
  dev_mean_net REAL, dev_n INTEGER, dev_days INTEGER, oos_mean_net REAL, oos_n INTEGER,
  oos_days INTEGER, conds_json TEXT, detail_json TEXT, registered_at TEXT, updated_at TEXT,
  released_at TEXT, release_note TEXT);
CREATE VIEW IF NOT EXISTS p108_promotion_status_v AS
SELECT p.cand_id, p.promoted_at, p.status AS status_raw,
       CASE WHEN h.status = 'hold_pending_oos' THEN 'hold_pending_oos'
            WHEN h.status = 'released' THEN 'promoted_released'
            ELSE p.status END AS status_effective,
       h.reason AS hold_reason, h.dev_mean_net, h.oos_mean_net, h.registered_at, h.released_at
FROM p108_promotions p
LEFT JOIN p108_holds h ON h.cand_id = p.cand_id;
"""


def db_open(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    # 잠금 대기는 C 안에서 돌아 SIGALRM 핸들러가 늦게 실행된다 — 8초까지 잡으면 회차가 통째로
    # 셸 timeout 에 잘린다(2026-12-01 12:23 실측). 짧게 잡고 다음 회차가 이어받는다.
    # uri=True: 아카이브 파트를 `file:...?mode=ro` 로 ATTACH 하기 위한 것(p108_history).
    c = sqlite3.connect(str(path), timeout=3, uri=True)
    c.execute("pragma journal_mode=WAL")
    c.execute("pragma temp_store=MEMORY")
    c.execute("pragma synchronous=NORMAL")
    c.executescript(SCHEMA)
    # 기존 원장에는 m12/m13(바이낸스 선행) 열이 없다 → 조용히 추가한다.
    try:
        have = {r[1] for r in c.execute("pragma table_info(p108_samples)")}
        for col in ("m12", "m13"):
            if col not in have:
                c.execute(f"alter table p108_samples add column {col} REAL")
        # P111 — 15초 호가 변화량 피처(h0..h15) + 스냅숏 시각/노후
        for i in range(len(FHF)):
            if f"h{i}" not in have:
                c.execute(f"alter table p108_samples add column h{i} REAL")
        for col in ("hf_ts",):
            if col not in have:
                c.execute(f"alter table p108_samples add column {col} INTEGER")
        if "hf_lag_s" not in have:
            c.execute("alter table p108_samples add column hf_lag_s REAL")
        # P113 — 120분 청산 틀(TP4/5/6 · 손절없음) 라벨 열
        for col in ("x4_gross", "x5_gross", "x6_gross", "lead4", "lead5", "lead6",
                    "fmax120", "mae120", "c120_pct", "cov120", "span60"):
            if col not in have:
                c.execute(f"alter table p108_samples add column {col} REAL")
        if "lab5_120" not in have:
            c.execute("alter table p108_samples add column lab5_120 INTEGER")
        if "bn_ts" not in have:
            c.execute("alter table p108_samples add column bn_ts INTEGER")
        # p108/1.5.1 — 같은 created_at(초) tie 와 delete→insert 재적재를 delta 에서 놓치지 않기
        #   위한 단조 변이 순서. 기존 행은 NULL 이며 복합 워터마크에서 0 으로 읽는다.
        if "mut_seq" not in have:
            c.execute("alter table p108_samples add column mut_seq INTEGER")
        # P113 — 시험 원장: 청산 규격별 지표·에피소드 CI 열
        have_t = {r[1] for r in c.execute("pragma table_info(p108_trials)")}
        for col, typ in (("specs_json", "TEXT"), ("spec", "TEXT"), ("spec_pass", "TEXT"),
                         ("ep_mean", "REAL"), ("ep_ci_lo", "REAL"), ("ep_ci_hi", "REAL"),
                         ("n_ep", "INTEGER"), ("exit_hold", "INTEGER"), ("slots", "INTEGER")):
            if col not in have_t:
                c.execute(f"alter table p108_trials add column {col} {typ}")
        # 2026-12-05 2-lane: (symbol, bar_ts) 중복 금지 — 두 lane 이 같은 봉을 덮어도 ID 는 하나다.
        #   기존 원장에 중복이 있으면(과거 버그) 만들지 않고 delete→insert 경로로 계속한다.
        try:
            c.execute("create unique index if not exists ux_p108_samples_sym_ts"
                      " on p108_samples(symbol, bar_ts)")
        except sqlite3.Error:
            pass
        c.commit()
    except Exception:
        pass
    return c


def hf_db_path() -> Path:
    """HF 원천 DB 경로 — 시험에서 사본으로 돌릴 때만 `P108_HF_DB` 로 바꾼다(운영 기본값은 수집 액션 state)."""
    return Path(os.environ.get("P108_HF_DB") or HFF.HF_DB)


def ro(path: Path, timeout=10) -> sqlite3.Connection:
    """운영 DB 읽기 전용. 예약 샌드박스는 workspace 가 읽기전용이라 WAL 의 -shm 을 못 만들어
    `unable to open database file(SQLITE_CANTOPEN)` 이 간헐적으로 난다(2026-11-29 실측).
    먼저 정상 ro, 실패하면 `immutable=1`(WAL 무시)로 폴백한다 — 판단봉은 60분 이상 지난 봉이라
    WAL 몇 분 차이는 라벨 확정에 영향이 없다."""
    last = None
    for uri in (f"file:{path}?mode=ro", f"file:{path}?mode=ro&immutable=1"):
        try:
            c = sqlite3.connect(uri, uri=True, timeout=timeout)
            c.execute("pragma temp_store=MEMORY")
            try:
                c.execute("pragma mmap_size=268435456")      # 큰 표본 스캔(74MB)에서 페이지 복사 절감
                c.execute("pragma cache_size=-131072")
            except sqlite3.Error:
                pass
            c.execute("select 1 from sqlite_master limit 1")
            return c
        except sqlite3.Error as exc:
            last = exc
            try:
                c.close()
            except Exception:
                pass
    raise last


def meta_get(c, k, default=None):
    r = c.execute("select value from p108_meta where key=?", (k,)).fetchone()
    return r[0] if r else default


def meta_set(c, k, v):
    c.execute("insert into p108_meta(key,value) values(?,?) on conflict(key) do update set value=excluded.value",
              (k, str(v)))


# ─────────────────────────────────────────────────────────── 1. 표본 적재
def _kst_day(ts: np.ndarray):
    """epoch → (KST day_i, KST day 문자열, tod 분)."""
    x = ts + 9 * 3600
    d = x // 86400
    tod = ((x % 86400) // 60).astype(np.int32)
    return d.astype(np.int64), tod


def load_micro_frame(deadline=None, since_ts=None, until_ts=None, markets=None):
    """micro_5m + 버킷별 실제 가용 시각(run_ts+elapsed) + 마이크로 피처.

    `since_ts` 를 주면 그 이후 버킷만 읽는다(2026-12-02). 종전에는 28MB 전체(34만행)를 늘 읽었는데,
    콜드 I/O 에서는 1.8초 기한을 넘겨 SQL 이 중단되고 `return None` → 새 표본이 전부
    `cost_src=fallback`(0.50% 보수 비용) 이 됐다(12-01 저녁부터 12-02 전 표본, 실측).
    지금은 적재가 실제로 보는 구간(보통 6시간)만 읽어 0.1~0.3초에 끝난다.
    """
    if not MICRO_DB.exists():
        return None
    try:
        c = ro(MICRO_DB)
        install_deadline(c, deadline)
        mq = ("select market, ts, bar_top5_bp, spread_bp10, bid_depth5_krw, bid_conc5_bp,"
              " ask_depth5_krw, ask_conc5_bp, bid_size5, ask_size5, bid_size1, ask_size1,"
              " buy_ratio_bp, net_buy_krw, n_trades from micro_5m")
        wh, par = [], []
        if since_ts is not None:
            wh.append("ts >= ?")
            par.append(int(since_ts))
        if until_ts is not None:
            wh.append("ts < ?")
            par.append(int(until_ts))
        if markets:
            wh.append("market in (%s)" % ",".join("?" * len(markets)))
            par.extend(list(markets))
        m = pd.read_sql_query(mq + (" where " + " and ".join(wh) if wh else ""), c, params=tuple(par))
        aw, ap = [], []
        if since_ts is not None:
            aw.append("bucket_ts >= ?")
            ap.append(int(since_ts) - 1800)
        if until_ts is not None:
            aw.append("bucket_ts < ?")
            ap.append(int(until_ts))
        av = pd.read_sql_query("select bucket_ts, max(run_ts) as run_ts,"
                               " max(coalesce(elapsed_ms,0)) as el from micro_runs"
                               + (" where " + " and ".join(aw) if aw else "")
                               + " group by bucket_ts", c, params=tuple(ap))
        c.close()
    except Exception:
        return None
    if m.empty:
        return None
    m = m[~m.market.isin(STABLE)].copy()
    av["avail"] = av.run_ts + np.ceil(av.el / 1000.0).astype(np.int64) + 5
    m = m.merge(av[["bucket_ts", "avail"]], left_on="ts", right_on="bucket_ts", how="left")
    m["avail"] = m["avail"].fillna(m.ts + 60).astype(np.int64)   # run 기록 없으면 보수적으로 ts+60
    m = m.sort_values(["market", "ts"]).reset_index(drop=True)
    m["spread_bp"] = m.spread_bp10 / 10.0
    m["log_bid_depth"] = np.log(np.clip(m.bid_depth5_krw, 1, None))
    m["log_ask_depth"] = np.log(np.clip(m.ask_depth5_krw, 1, None))
    m["depth_imb"] = m.log_bid_depth - m.log_ask_depth
    m["conc_diff"] = (m.bid_conc5_bp - m.ask_conc5_bp) / 1e4
    m["size5_imb"] = np.log((m.bid_size5.fillna(0) + 1e-3) / (m.ask_size5.fillna(0) + 1e-3))
    m["size1_imb"] = np.log((m.bid_size1.fillna(0) + 1e-3) / (m.ask_size1.fillna(0) + 1e-3))
    m["buy_ratio"] = m.buy_ratio_bp / 1e4
    m["netbuy_norm"] = m.net_buy_krw / (m.bid_depth5_krw.fillna(1) + m.ask_depth5_krw.fillna(0) + 1)
    m["log_n_trades"] = np.log1p(m.n_trades.fillna(0))
    m["bar5_imb"] = m.bar_top5_bp / 1e4
    m["dt"] = pd.to_datetime(m.ts, unit="s")
    r = m.groupby("market", sort=False).rolling("1800s", on="dt")["buy_ratio"]
    m["_rm"] = r.mean().values
    m["_rs"] = r.std().values
    m["z_buy"] = (m.buy_ratio - m._rm) / m._rs.replace(0, np.nan)
    cols = ["market", "ts", "avail"] + FMX_LOCAL      # bn_ret3/15 은 바이낸스 피드에서 따로 붙는다
    return m[cols]


def load_binance_frame(state_dir: Path, deadline=None):
    """`p108_binance.db` 1분봉 → 판단 시각에 **닫혀 있던** 바이낸스 봉의 선행 수익률.

    avail = 봉 마감(ts+60). 업비트 판단 시각 J 에 대해 ts+60 <= J 인 마지막 봉만 쓴다(미래 없음).
    """
    p = Path(state_dir) / "p108_binance.db"
    if not p.exists():
        return None
    try:
        c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=5)
        install_deadline(c, deadline)
        df = pd.read_sql_query("select market, ts, close from bn_bars order by market, ts", c)
        c.close()
    except Exception:
        return None
    if df.empty or len(df) < 100:
        return None
    df["avail"] = df.ts + 60
    g = df.groupby("market", sort=False)["close"]
    df["bn_ret3"] = df["close"] / g.shift(3) - 1.0
    df["bn_ret15"] = df["close"] / g.shift(15) - 1.0
    return df[["market", "ts", "avail", "bn_ret3", "bn_ret15"]]


def _asof_bn(sym: str, judge: np.ndarray, bnf: pd.DataFrame):
    """judge 시각까지 닫혀 있던 바이낸스 봉의 (ret3, ret15) — 없으면 NaN."""
    n = len(judge)
    if bnf is None or len(bnf) == 0:
        return np.full((n, 2), np.nan), None
    mm = bnf[bnf.market == sym]
    if len(mm) == 0:
        return np.full((n, 2), np.nan), None
    av = mm.avail.values
    pos = np.searchsorted(av, judge, side="right") - 1
    ok = pos >= 0
    if ok.any():
        ok &= (judge - av[np.clip(pos, 0, None)]) <= FEAT_MAX_AGE_S
    idx = np.where(ok, pos, 0)
    vals = np.full((n, 2), np.nan)
    vals[ok, 0] = mm.bn_ret3.values[idx[ok]]
    vals[ok, 1] = mm.bn_ret15.values[idx[ok]]
    ts = np.where(ok, mm.ts.values[idx], 0)
    return vals, ts


def _asof_micro(sym: str, judge: np.ndarray, mm: pd.DataFrame):
    """judge 시각에 **실제로 수신 가능했던**(avail ≤ judge) 마지막 버킷의 피처."""
    if mm is None or len(mm) == 0:
        return None, None
    av = mm.avail.values
    pos = np.searchsorted(av, judge, side="right") - 1
    ok = pos >= 0
    if ok.any():
        # 15분 넘게 낡은 스냅숏은 '현재 상태'로 쓰지 않는다(수집 공백을 값으로 메우지 않음).
        ok &= (judge - av[np.clip(pos, 0, None)]) <= FEAT_MAX_AGE_S
    if not ok.any():
        return None, None
    idx = np.where(ok, pos, 0)
    out = mm[FMX_LOCAL].values[idx].astype(np.float64)
    out[~ok] = np.nan
    ts = np.where(ok, mm.ts.values[idx], 0)
    return out, ts


HF_PAD_S = 400 + STALE_MAX_SEC + 60   # 판단시각 − (가장 긴 지평 400초 + 최대 수신지연 600초 + 여유)
#   표본의 bar_ts = 판단시각 − 60 − delay_s 이고 delay 는 최대 STALE_MAX_SEC(600초)까지 있다.
#   여유가 480초뿐이면 backfill_hf 의 `bar_ts between raw.ts.min() .. ` 하한에 걸려
#   정작 소급할 표본이 빠진다(12-02 실측: 316 NULL 중 96건만 붙음).


def hf_target_spec(c, limit=4000):
    """`hf_ts` 가 NULL 인 표본이 **실제로 필요로 하는** (종목, 시각 범위) — 최신 표본 우선.

    `ob_hf` 는 PK(market, ts) 라 종목을 지정해야 구간 검색이 된다.
    판단시각 J = bar_ts + 60 + delay_s (엔진의 수신시각 정의와 동일).
    """
    rows = c.execute("select symbol, bar_ts, delay_s from p108_samples where hf_ts is null"
                     " order by bar_ts desc limit ?", (int(limit),)).fetchall()
    if not rows:
        return None
    mk = sorted({r[0] for r in rows if r[0]})
    js = [int(r[1]) + 60 + int(round(r[2] or 0)) for r in rows]
    return mk, min(js) - HF_PAD_S, max(js) + 60, len(rows)


def attach_hf(c, deadline=None, limit=4000, mark=None):
    """NULL 인 표본에 15초 호가 변화량을 **필요한 종목·구간만 읽어** 붙인다(2026-12-02 수리).

    종전 경로는 6/12/24/168시간 창을 `where ts >= ?` 로 읽었는데, 이 테이블은 PK 가
    (market, ts) 인 WITHOUT ROWID 라 **전 테이블 스캔**이다(68MB · 캐시가 식으면 9.7~16.2초,
    진단용 min/max 질의까지 두 번 스캔). 그 비용이 P108 회차 예산을 먼저 먹어 적재를 죽였다.
    지금은 표본이 필요한 종목·시각 범위만 PK 구간으로 읽고(0.05~0.3초), 값은 채워 넣지 않는다.

    `mark`(이번 회차 표본의 `created_at`)를 주면 **이번 회차 신표본 결합률**을 함께 센다
    (`new_rows`·`new_attached`) — #28584 3항의 회차 지표.
    """
    out = dict(null_rows=0, attached=0)
    if deadline is not None and time.monotonic() > deadline:
        return dict(out, skipped="deadline")
    spec = hf_target_spec(c, limit=limit)
    if spec is None:
        return dict(out, skipped="no_null_rows")
    mk, lo, hi, n = spec
    out.update(null_rows=int(n), markets=len(mk), span_s=int(hi - lo))
    try:
        raw, meta = HFF.load_hf_frame(lookback_s=None, db=hf_db_path(), keep_raw=True,
                                      markets=mk, ts_from=lo, ts_to=hi, diag=False,
                                      retry_no_deadline=False, deadline=deadline)
    except Exception as exc:
        return dict(out, error=f"{type(exc).__name__}: {exc}")
    out.update(read_rows=int(meta.get("rows") or 0), read_sec=meta.get("read_sec"),
               read_error=meta.get("error"))
    if raw is None or len(raw) == 0:
        return out
    try:
        det = backfill_hf(c, raw_frame=raw, limit=limit, deadline=deadline, mark=mark, detail=True)
        out.update(det if isinstance(det, dict) else dict(attached=int(det or 0)))
    except Exception as exc:
        out["attach_error"] = f"{type(exc).__name__}: {exc}"
    return out


def backfill_hf(c, hfdb: Path = None, limit=8000, deadline=None, raw_frame=None,
                mark=None, detail=False):
    """이미 쌓인 표본에 15초 호가 변화량을 소급해 붙인다(판단 시각 J 이전 스냅숏만).

    왜 필요한가: HF 수집을 켜기 전(2026-11-29 06:22)에 적재된 표본과, 엔진 재적재 전에
    쌓인 표본은 h0..h15 가 비어 있다. 다음 회차부터 새 피처가 실제로 평가되도록 따라잡는다.
    `hf_ts = 0` 은 "그 구간에 스냅숏이 없었다"는 표시다(0 은 데이터가 아니라 '확인됨·없음').
    J = 판단봉 bar_ts + 60 + delay_s (엔진의 수신시각 정의와 동일).
    """
    hfdb = Path(hfdb or hf_db_path())
    if raw_frame is not None:
        raw = raw_frame
    elif not Path(hfdb).exists():
        return 0
    else:
        try:
            raw, meta = HFF.load_hf_frame(lookback_s=7 * 86400, db=Path(hfdb), keep_raw=True,
                                          deadline=deadline)
        except Exception:
            return 0
    if raw is None:
        return 0
    lo = int(raw.ts.min())
    hi = int(raw.ts.max())
    hcols = ",".join(f"h{i}=?" for i in range(len(FHF)))
    total = 0
    n_new = n_new_att = 0
    for mk, g in raw.groupby("market", sort=False):
        if deadline is not None and time.monotonic() > deadline:
            break
        rows = c.execute("select rowid, bar_ts, delay_s, created_at from p108_samples"
                         " where symbol=? and bar_ts between ? and ? and hf_ts is null"
                         " order by bar_ts", (mk, lo, hi)).fetchall()
        if not rows:
            continue
        ts = g.ts.values.astype(np.int64)
        mat = HFF._features_one(ts, g.bid5_krw.values.astype(np.float64),
                                g.ask5_krw.values.astype(np.float64),
                                g.imb_all_bp.values.astype(np.float64),
                                g.spread_bp10.values.astype(np.float64) / 10.0,
                                (g.ask1.values.astype(np.float64) + g.bid1.values.astype(np.float64)) / 2.0)
        judge = np.array([int(r[1]) + 60 + int(round(r[2] or 0)) for r in rows], dtype=np.int64)
        pos = np.searchsorted(ts, judge, side="right") - 1
        ok = pos >= 0
        idx = np.clip(pos, 0, len(ts) - 1)
        snap = np.where(ok, ts[idx], 0).astype(np.int64)
        lag = np.where(ok, judge - snap, np.nan).astype(np.float64)
        ok &= np.isfinite(lag) & (lag >= 0) & (lag <= HF_MAX_AGE_S)
        upd = []
        for n, (rid, _bts, _d, cat) in enumerate(rows):
            if time.monotonic() > deadline if deadline is not None else False:
                break
            is_new = bool(mark) and cat == mark
            if is_new:
                n_new += 1
            if not ok[n]:
                upd.append((None,) * len(FHF) + (None, 0, rid))
                continue
            vals = tuple(None if not np.isfinite(v) else float(v) for v in mat[idx[n]])
            upd.append(vals + (float(lag[n]), int(snap[n]), rid))
            if is_new:
                n_new_att += 1
        c.executemany(f"update p108_samples set {hcols}, hf_lag_s=?, hf_ts=? where rowid=?", upd)
        if upd:
            _HF_DIRTY.add(mk)
        total += len(upd)
        if total >= limit:
            break
    if total:
        c.commit()
    if detail:
        return dict(attached=int(total), new_rows=int(n_new), new_attached=int(n_new_att))
    return total


def backfill_binance(c, bnf, limit=400, deadline=None):
    """이미 쌓인 표본에 바이낸스 선행 피처를 소급해 붙인다(판단 시각에 닫혀 있던 봉만).

    2026-11-29 실측: `m12 is null` 만 보고 매 회차 다시 훑으면, 바이낸스 피드에 없는 종목
    (대부분)이 영원히 null 로 남아 회차마다 5초를 쓴다. 그래서 `bn_ts` 로 **확인했다**를 남긴다
    (`0` = 확인됨·없음, `>0` = 사용한 바이낸스 봉 시각). 판단 시각보다 뒤 봉은 쓰지 않는다.
    """
    if bnf is None or len(bnf) == 0:
        return 0
    t_min = int(bnf.ts.min())
    rows = c.execute("select rowid, symbol, bar_ts from p108_samples"
                     " where bn_ts is null and bar_ts>=? order by bar_ts desc limit ?",
                     (t_min - 3600, limit)).fetchall()
    if not rows:
        return 0
    bmap = {m: (g.avail.values, g.bn_ret3.values, g.bn_ret15.values) for m, g in bnf.groupby("market", sort=False)}
    upd = []
    for _n, (rid, sym, bts) in enumerate(rows):
        if deadline is not None and (_n % 50 == 0) and time.monotonic() > deadline:
            break
        got = bmap.get(sym)
        if got is None:
            upd.append((None, None, 0, rid))
            continue
        av, r3, r15 = got
        pos = int(np.searchsorted(av, bts, side="right") - 1)
        if pos < 0 or (int(bts) - int(av[pos])) > FEAT_MAX_AGE_S:
            upd.append((None, None, 0, rid))
            continue
        v3, v15 = float(r3[pos]), float(r15[pos])
        if not np.isfinite(v3) and not np.isfinite(v15):
            upd.append((None, None, 0, rid))
            continue
        upd.append((v3 if np.isfinite(v3) else None, v15 if np.isfinite(v15) else None,
                    int(av[pos]), rid))
    if upd:
        c.executemany("update p108_samples set m12=?, m13=?, bn_ts=? where rowid=?", upd)
        c.commit()
    return len(upd)


class _Range:
    """구간 최대/최소 질의(구간 길이 가변) — 120분 전방 고가·저가를 O(log n) 으로 낸다.

    표본 적재는 회차마다 수만 행을 다루므로, 행마다 파이썬 루프로 창을 훑는 방식은 예산(14초)을
    넘긴다. 세그먼트마다 한 번 sparse table 을 만들어 두고, 벡터화된 질의만 한다.
    """

    def __init__(self, arr, op="max"):
        self.a = np.asarray(arr, dtype=np.float64)
        self.n = len(self.a)
        self.op = np.maximum if op == "max" else np.minimum
        st = [self.a]
        k = 1
        while (1 << k) <= self.n:
            half = 1 << (k - 1)
            prev = st[-1]
            st.append(self.op(prev[:len(prev) - half], prev[half:]))   # 길이 n-2^k+1
            k += 1
        self.st = st
        lg = np.zeros(self.n + 2, dtype=np.int64)
        for i in range(2, self.n + 1):
            lg[i] = lg[i // 2] + 1
        self._log = lg

    def query(self, l, r):
        """l..r(포함) 구간의 최대/최소 — l ≤ r 인 위치만 넘긴다."""
        l = np.asarray(l, dtype=np.int64)
        r = np.asarray(r, dtype=np.int64)
        ln = r - l + 1
        k = self._log[np.clip(ln, 1, self.n)]
        out = np.empty(len(l), dtype=np.float64)
        for kk in np.unique(k):
            m = k == kk
            span = (1 << int(kk)) - 1
            seg = self.st[int(kk)]
            out[m] = self.op(seg[l[m]], seg[r[m] - span])
        return out


def _first_cross(rg, ql, qr, thr, values, max_step=128):
    """ql..qr(포함) 안에서 values ≥ thr 인 **첫 인덱스**(없으면 -1).

    이분 탐색(구간 최대 질의) — 120분 창은 최대 121봉이라 128스텝이면 충분하다.
    """
    pos = np.minimum(ql, qr) - 1          # 여기까지는 전부 미달이라는 불변식
    step = max_step // 2
    while step >= 1:
        nxt = pos + step
        ok = nxt <= qr
        l = pos + 1
        l = np.clip(l, 0, None)
        r = np.maximum(np.minimum(nxt, qr), l)
        ok = ok & (r >= l)
        if ok.any():
            mx = np.full(len(pos), -np.inf)
            mx[ok] = rg.query(l[ok], r[ok])
            ok = ok & (mx < thr)
        pos = np.where(ok, np.minimum(nxt, qr), pos)
        step //= 2
    k = np.where(pos + 1 <= qr, pos + 1, -1)
    kk = np.clip(k, 0, len(values) - 1)
    good = (k >= 0) & (values[kk] >= thr)
    return np.where(good, k, -1)


def _exit_labels(seg_ts, high, low, close, jj, ci, entry):
    """진입봉 jj(시가=entry) → 120분 지평 ci 까지의 청산 규격별 결과.

    손절 없음: 재고 +4/5/6% 에 닿으면 그 가격에 익절(지정가 체결 가정), 못 닿으면 120분 종가.
    반환: dict(spec_key → gross%, lead 분) + fmax120/mae120/c120/lab5_120.
    """
    n = len(jj)
    rg_hi = _Range(high, "max")
    rg_lo = _Range(low, "min")
    fmax = rg_hi.query(jj, ci) / entry - 1.0
    fmin = rg_lo.query(jj, ci) / entry - 1.0
    c120 = close[ci] / entry - 1.0
    out = dict(fmax120=fmax * 100.0, mae120=fmin * 100.0, c120_pct=c120 * 100.0)
    for key, tp in EXITS:
        thr = entry * (1.0 + tp / 100.0)
        k = _first_cross(rg_hi, jj, ci, thr, high)
        hit = k >= 0
        gross = np.where(hit, tp, c120 * 100.0)
        lead = np.full(n, np.nan)
        if hit.any():
            lead[hit] = (seg_ts[k[hit]] - seg_ts[jj[hit]]) / 60.0
        out[key] = dict(gross=gross, lead=lead, hit=hit.astype(np.int8))
    out["lab5_120"] = out["x5"]["hit"].copy()
    return out


BAR_SUB_MARKETS = 10      # 한 질의로 읽는 종목 수 — candles_1m 유일 인덱스 (market, ts_utc) 를 탄다


def _read_bars_chunked(b, markets, start_iso, start_ts, budget_end=None, sub=BAR_SUB_MARKETS, floors=None,
                       reserve=0.0):
    """1분봉·수신기록을 **종목 묶음 단위**로 읽는다 → (bars, rec, budget_hit, done).

    왜: `candles_1m` 의 유일 인덱스는 (market, ts_utc) 라서 전 종목 스캔(`where ts_utc >= ?`)은
    1.45M행 전수(0.6~1.2초+), 종목 묶음 조회는 인덱스 구간(0.01~0.05초)이다. 종전 한 질의로
    전 종목(6시간)이나 20종목×10일을 읽다가 예산 콜백이 질의를 끊으면 **읽은 것 전부를 잃고**
    `OperationalError: interrupted` 만 남았다(15:55·16:11·16:40 실측). 지금은 묶음마다 읽어
    예산을 넘기면 그때까지 읽은 묶음을 그대로 돌려준다 — 진척 0 이 되지 않는다.

    2026-12-05 읽기 워터마크 수리: `floors`(종목별 읽기 하한 epoch)를 주면 **하한을 묶어서** 읽는다. 콜드
    전 구간 회차가 20종목×10일 한 질의(콜드 29.5초)로 예산에 잘려 0행이 되던 것을, 하한이 같은
    종목끼리 묶어(워터마크 없음 = 2종목씩) 읽어 끝난 만큼 남긴다. `done` 은 **완전히 읽은 종목**
    목록이다(커서·워터마크 전진용).
    """
    bars_parts, rec_parts = [], []
    hit = False
    done = []
    if floors is None:
        groups = [(list(markets[i:i + sub]), start_iso, start_ts - 3600)
                  for i in range(0, len(markets), sub)]
    else:
        # 30분 버킷으로 하한을 묶는다(버킷 안 최소 하한 사용 → 최대 30분 더 읽을 뿐, 결과는 같다).
        #   워터마크가 없는 종목(처음 보는 종목·rebuild)은 10일치라 2종목씩만 읽는다.
        buckets = {}
        for mk in markets:
            lo = int(floors.get(mk, start_ts))
            key = -1 if lo <= start_ts else lo // 1800
            buckets.setdefault(key, []).append(mk)
        groups = []
        # **최근 워터마크부터** 읽는다(워터마크 없는 종목은 맨 뒤). 2026-12-05 실측: 워터마크 없는
        #   10일치 묶음이 앞에 오면 콜드에서 예산을 다 먹어 읽기만 하고 표본을 하나도 못 만든다.
        for key in sorted(buckets, key=lambda k: (k != -1, -k)):
            ms = buckets[key]
            # 2026-12-05 2-lane: latest 창이 4시간으로 고정돼 워터마크 없는 묶음도 sub(10종목)로
            #   읽어도 2.4k행 수준이다(종전 10일치 × 1종목).
            step = sub
            for i in range(0, len(ms), step):
                part = ms[i:i + step]
                lo = min(int(floors.get(m, start_ts)) for m in part)
                lo = max(start_ts, lo)
                groups.append((part, datetime.fromtimestamp(lo, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S"),
                               lo - 3600))
    stop_at = None if budget_end is None else budget_end - max(0.0, reserve)
    for part, lo_iso, rec_lo in groups:
        if stop_at is not None and time.monotonic() > stop_at:
            hit = True
            break
        if not part:
            continue
        q = ",".join("?" * len(part))
        try:
            bars_parts.append(pd.read_sql_query(
                "select market, ts_utc, open, high, low, close, volume, trade_price"
                f" from candles_1m where market in ({q}) and ts_utc >= ?", b,
                params=tuple(part) + (lo_iso,)))
            rec_parts.append(pd.read_sql_query(
                f"select market, bar_ts, received_at from bar_receipts where market in ({q})"
                " and bar_ts >= ?", b, params=tuple(part) + (rec_lo,)))
        except sqlite3.OperationalError as exc:
            # 하드 마감(회차가 곧 죽는 시점)에서만 여기로 온다 — 계획된 중단이므로 오류로 세지 않는다.
            hit = True
            if "interrupt" not in str(exc).lower():
                raise
            break
        done.extend(part)
    bars = pd.concat(bars_parts, ignore_index=True) if bars_parts else pd.DataFrame(
        columns=["market", "ts_utc", "open", "high", "low", "close", "volume", "trade_price"])
    rec = pd.concat(rec_parts, ignore_index=True) if rec_parts else pd.DataFrame(
        columns=["market", "bar_ts", "received_at"])
    return bars, rec, hit, done


# ─────────────────────────────────────────────────────────── 1-b. 2-lane (p108/1.4.0)
# 2026-12-05 GPT-PICKLE-DECISION-EXECUTION-20261205-01 결정 1번.
#   증상(실측): `full` 모드가 회차 전체를 20종목 × 10일 창으로 고정해 **최신 lane 을 막았다**. 12-04 04:48
#   이후 38시간 신규 표본 0행이었고, 17:45 회차는 `read_done=4, new=0, budget_hit=true` 로 끝났다
#   (`full_cursor=KRW-ORBS` 고정 — 콜드 10일치 읽기가 예산을 다 먹어 처리 전에 끊긴다).
#   수리: ① `latest` lane(최근 mature 판단 최우선, 종목별 원자 frontier) 과 ② `bounded backfill`
#   lane(독립 frontier·최소 진척) 으로 분리한다. `full` 은 더 이상 전역 모드가 아니다.
#   `last_full_load` 는 **모든 종목이 실제로 창 깊이까지 덮였을 때만** 갱신한다(현재로 속여 쓰지 않는다).
LATEST_MAX_WINDOW_S = 4 * 3600        # latest lane 이 되돌아보는 최대 폭(그보다 오래된 것은 backfill 몫)
LATEST_BUDGET_SHARE = 0.55            # ingest 예산 중 latest lane 몫(최소 LATEST_MIN_S 보장)
LATEST_MIN_S = 1.1
LATEST_MAX_MARKETS = 110              # 한 회차에 읽는 종목 상한(콜드 I/O 에서 110종목 ≈ 1.5초)
LATEST_MAX_SAMPLES = 3500             # 한 회차에 쓰는 표본 상한(콜드 백로그가 회차를 먹지 않게)
BACKFILL_CHUNK_S = 2 * 86400          # backfill 1청크 = 종목당 2일
BACKFILL_MIN_S = 0.7                  # backfill 최소 진척 보장(남은 예산이 이보다 적으면 건너뛴다)
BACKFILL_MAX_MARKETS = 2
BACKFILL_MAX_SAMPLES = 3200
PENDING_MAX_AGE_S = 24 * 3600         # pending → 영속 unresolved 로 격리하는 나이
MAX_WORK_S = 12.5                     # 본작업 상한(셸 21초 − 꼬리 여유). 꼬리가 길어 JSON 이 잘리는 것 방지
DAYOPEN_MAX_NEW_Q = 420               # 회차당 새 (종목,날짜) 시가 조회 상한(110종목×2일 여유)


COLS_SAMPLES = ("market,symbol,bar_ts,day,day_i,tod,price,entry_ts,delay_s,"
                + ",".join(f"f{i}" for i in range(18)) + ","
                + ",".join(f"m{i}" for i in range(14)) + ","
                + ",".join(f"h{i}" for i in range(len(FHF))) + ","
                + "micro_ts,spread_bp,cost_pct,cost_src,fwd_max,lab3,lab5,gross_pct,net_pct,"
                + "hold_pct,lead_min,hf_ts,hf_lag_s,created_at,"
                + "x4_gross,x5_gross,x6_gross,lead4,lead5,lead6,lab5_120,fmax120,mae120,"
                + "c120_pct,cov120,span60,bn_ts,mut_seq")
PH_SAMPLES = ",".join("?" * (9 + 18 + 14 + len(FHF) + 14 + 13 + 1))


def _read_market_range(b, mk, ts_from, ts_to):
    """한 종목의 **구간 한정** 봉·수신기록 읽기(backfill 전용)."""
    lo_iso = datetime.fromtimestamp(int(ts_from), timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    hi_iso = datetime.fromtimestamp(int(ts_to) + 60, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    try:
        bars = pd.read_sql_query(
            "select market, ts_utc, open, high, low, close, volume, trade_price from candles_1m"
            " where market=? and ts_utc>=? and ts_utc<? order by ts_utc", b,
            params=(mk, lo_iso, hi_iso))
        rec = pd.read_sql_query(
            "select market, bar_ts, received_at from bar_receipts"
            " where market=? and bar_ts>=? and bar_ts<?", b,
            params=(mk, int(ts_from) - 3600, int(ts_to) + 7200))
    except sqlite3.OperationalError:
        return None, None
    if bars.empty:
        return bars, rec
    bars["ts"] = ((pd.to_datetime(bars.ts_utc) - pd.Timestamp("1970-01-01")) // pd.Timedelta("1s")).astype("int64")
    return bars, rec


def _expire_pending(c, stats, end_ts) -> None:
    """24시간 지난 pending 을 **삭제하지 않고** 영속 `p108_unresolved` 큐로 옮긴다.

    종전에는 `delete from p108_pending where oldest_ts < now-24h` 로 조용히 버렸다. 그 봉은 다시
    판단되지 않고 사라져 "몇 건을 왜 놓쳤는지"를 셀 수 없었다. 이제 격리만 하고, 소급 판단은 하지
    않는다(학습·센서스에 다시 넣지 않는다). 나중에 사람이 사유별로 셀 수 있게 attempts 를 남긴다.
    """
    moved = 0
    try:
        rows = c.execute("select market, oldest_ts, updated_at from p108_pending where oldest_ts < ?",
                         (int(end_ts - PENDING_MAX_AGE_S),)).fetchall()
        if rows:
            now = now_kst()
            for mk, ts0, upd in rows:
                try:
                    c.execute("insert into p108_unresolved(market,bar_ts,reason,first_seen,last_seen,attempts)"
                              " values(?,?,?,?,?,1) on conflict(market,bar_ts) do update set"
                              " last_seen=excluded.last_seen, attempts=p108_unresolved.attempts+1",
                              (mk, int(ts0), "pending_expired_24h", upd or now, now))
                except sqlite3.Error:
                    continue
                c.execute("delete from p108_pending where market=?", (mk,))
                moved += 1
            c.commit()
    except sqlite3.Error:
        pass
    stats["pending_moved"] = moved
    try:
        stats["unresolved_total"] = int(c.execute("select count(*) from p108_unresolved").fetchone()[0])
    except sqlite3.Error:
        pass


def _day_opens(c, b, markets, day_lo, day_hi, limit=DAYOPEN_MAX_NEW_Q) -> dict:
    """f13(ret_from_open)의 **그 KST 날 첫 봉 종가** — `p108_dayopen` 캐시 우선.

    종전에는 읽기 하한을 KST 자정으로 내려 그 날 첫 봉을 창 안에 넣었다. 그러면 18시 회차가 자정부터
    (18시간)를 다시 읽어 latest lane 이 예산을 다 쓴다(실측 300종목 × 자정~현재 = 33만행). 날짜별
    첫 봉 하나만 따로 캐시하면 같은 값(그 날 첫 관측봉 종가)을 유지하면서 읽기가 상수로 줄어든다.
    값이 없는 날(상장 전·휴장)은 `ts=0, price=NULL` 로 남겨 매 회차 재조회하지 않는다.
    """
    out = {}
    if not markets:
        return out
    q = ",".join("?" * len(markets))
    try:
        for mk, d, p, ts0 in c.execute(
                "select market, day_i, price, ts from p108_dayopen where day_i between ? and ?"
                f" and market in ({q})", (int(day_lo), int(day_hi), *markets)):
            out[(mk, int(d))] = (None if p is None else float(p))
    except sqlite3.Error:
        pass
    need = [(mk, d) for mk in markets for d in range(int(day_lo), int(day_hi) + 1)
            if (mk, d) not in out]
    n_new = 0
    for mk, d in need:
        if n_new >= limit:
            break
        ds = datetime.fromtimestamp(d * 86400 - 9 * 3600, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
        try:
            r = b.execute("select close from candles_1m where market=? and ts_utc>=?"
                          " order by ts_utc limit 1", (mk, ds)).fetchone()
        except sqlite3.Error:
            break
        n_new += 1
        price = None if r is None else float(r[0])
        out[(mk, d)] = price
        try:
            c.execute("insert into p108_dayopen(market,day_i,ts,price) values(?,?,?,?)"
                      " on conflict(market,day_i) do update set ts=excluded.ts, price=excluded.price",
                      (mk, int(d), 0, price))
        except sqlite3.Error:
            pass
    if n_new:
        try:
            c.commit()
        except sqlite3.Error:
            pass
    return out


def _ingest_market(c, mk, g, rmap, *, micro, hfidx, bnf, stats, now,
                   prev_last=0, mature_cut=None, allow_pending=True,
                   budget_end=None, lane="latest", day_open_map=None,
                   require_receipt=True, receipt_required_after=0, max_bar_ts=None) -> dict:
    """한 종목의 세그먼트를 훑어 새 (수신·라벨 확정) 표본을 쓴다. **원자 단위 = 종목**.

    `build_samples` 의 종전 루프 본문을 그대로 옮겼다(계산·행 구성 동일). 두 lane 이 같은 함수를
    쓰되 다음만 다르다.
      · latest   : `mature_cut = now-132분`(그보다 젊은 봉은 다음 회차가 본다), 미성숙은 pending.
      · backfill : `prev_last = 청크 시작`, `mature_cut = 청크 끝`(이미 성숙한 역사 구간만), 미성숙은
                   "아직 못 덮음"으로 표시해 frontier 를 밀지 않는다.
    반환: new/low_ts/new_last/max_seen/pending_min/complete/immature/cap_hit.
    """
    out = dict(new=0, low_ts=None, new_last=0, max_seen=0, pending_min=None,
               complete=True, immature=0, cap_hit=False)
    if g is None or len(g) == 0:
        return out
    g = g.sort_values("ts")
    ts = g.ts.values.astype(np.int64)
    out["max_seen"] = int(ts.max())
    o = g.open.values.astype(np.float64)
    h = g.high.values.astype(np.float64)
    lo = g.low.values.astype(np.float64)
    cl = g.close.values.astype(np.float64)
    v = g.volume.values.astype(np.float64)
    tv = g.trade_price.values.astype(np.float64)
    recv = np.array([rmap.get((mk, int(t)), 0) for t in ts], dtype=np.int64)
    fb = recv == 0
    recv[fb] = ts[fb] + 150                      # 수신 기록 없는 봉은 보수적 fallback
    # 세션 = GAP_MAX_MIN 분을 넘는 공백으로 분리(그 이하 결번은 같은 세션으로 본다)
    brk = np.where(np.diff(ts) > GAP_MAX_MIN * 60)[0]
    bounds = np.concatenate([[-1], brk, [len(ts) - 1]])
    stats["gap_merged"] += len(brk)
    mkt_rows = []
    for k in range(len(bounds) - 1):
        if budget_end is not None and time.monotonic() > budget_end:
            stats["budget_hit"] = True
            out["complete"] = False
            break
        s0, e0 = int(bounds[k] + 1), int(bounds[k + 1] + 1)
        if e0 - s0 < 62:
            continue
        seg_ts = ts[s0:e0]
        cand = np.arange(60, len(seg_ts), dtype=np.int64)   # 60봉 직전 창
        if prev_last:
            cand = cand[seg_ts[cand] > prev_last]
        if mature_cut is not None:
            cand = cand[seg_ts[cand] <= int(mature_cut)]
        if len(cand) == 0:
            continue
        # 직전 60봉 창이 실제로 65분 안에 끝나는가(결번 누적 방지)
        span_ok = (seg_ts[cand] - seg_ts[cand - 60]) <= LOOK_SPAN_MAX_MIN * 60
        stats["span_skip"] += int((~span_ok).sum())
        cand = cand[span_ok]
        if len(cand) == 0:
            continue
        fbc = fb[s0:e0][cand]                            # 후보별 '수신기록 없음'
        J = recv[s0:e0][cand]
        j = np.searchsorted(seg_ts, J, side="left")     # 진입봉 = 수신 이후 첫 봉
        delay = J - (seg_ts[cand] + 60)
        # 2026-12-05 GPT 지적 반영: 수신 시각이 봉 마감보다 **이른**(delay<0) 판단봉은 그 봉의
        #   종가·고저가 확정 전이므로 쓰지 않는다(현 데이터 min delay=60초 → 영향 0).
        _neg = delay < 0
        if _neg.any():
            stats["neg_delay_skip"] = stats.get("neg_delay_skip", 0) + int(_neg.sum())
        okj = (j < len(seg_ts)) & (delay <= STALE_MAX_SEC) & (~_neg)
        jj0 = np.clip(j, 0, len(seg_ts) - 1)
        lag_ok = (seg_ts[jj0] - J) <= ENTRY_MAX_LAG_SEC      # 체결 현실성: 3분 이내 봉
        okj &= lag_ok
        stats["entry_lag_skip"] += int((~lag_ok).sum())
        okj &= (seg_ts[jj0] > seg_ts[cand])                  # 진입봉은 판단봉 다음 분
        stats["stale"] += int((~okj).sum())
        # 2026-12-05 late receipt: 수신기록이 **아직 없는** 봉은 판단하지 않고 기다린다.
        #   종전에는 `ts+150` fallback 으로 진입봉을 정해, 나중에 도착한 수신(예: +400초)과 다른
        #   체결을 라벨로 굳혔다. 기다리면 frontier 가 그 봉 앞에서 멈추고(pending), 24시간이 지나면
        #   `p108_unresolved` 로 격리된다. historical(backfill)은 기록 자체가 없는 구간이라 예외.
        if require_receipt:
            _unsettled = okj & fbc
            _young = _unsettled & (seg_ts[cand] >= int(receipt_required_after))
            if _young.any():
                _tu = int(seg_ts[cand][_young].min())
                out["pending_min"] = _tu if out["pending_min"] is None else min(out["pending_min"], _tu)
                stats["unsettled_receipt"] = stats.get("unsettled_receipt", 0) + int(_young.sum())
                if not allow_pending:
                    # backfill: 24시간 안쪽의 미도착 수신은 기다린다(frontier 를 밀지 않는다).
                    out["complete"] = False
                    out.setdefault("unresolved_bars", [])
                    out["unresolved_bars"].extend([int(x) for x in seg_ts[cand][_young][:20]])
            _old = _unsettled & ~(seg_ts[cand] >= int(receipt_required_after))
            if _old.any() and not allow_pending:
                # 24시간이 지나도 수신기록이 없는 역사 구간 — 격리하고 넘어간다.
                out.setdefault("unresolved_bars", [])
                out["unresolved_bars"].extend([int(x) for x in seg_ts[cand][_old][:20]])
            okj = okj & (~fbc)
        if not okj.any():
            continue
        # 전방 120분 관측: 마지막 관측봉이 지평 10분 이내 + 관측 비율 75% 이상
        e_ts = seg_ts[jj0]
        hor = e_ts + HOLD * 60
        ci0 = np.searchsorted(seg_ts, hor, side="right") - 1
        cov = (ci0 - jj0) / float(HOLD)
        mature = (ci0 > jj0) & (seg_ts[ci0] >= hor - FWD_TAIL_MAX_MIN * 60) & (cov >= FWD_COV_MIN)
        stats["immature"] += int((okj & ~mature).sum())
        stats["cov_skip"] += int((okj & ~mature).sum())
        _imm = okj & ~mature
        if _imm.any():
            out["immature"] += int(_imm.sum())
            _t = int(seg_ts[cand][_imm].min())
            if allow_pending:
                out["pending_min"] = _t if out["pending_min"] is None else min(out["pending_min"], _t)
            else:
                # backfill: 역사 구간의 전방 공백(자료 없음)은 frontier 를 막지 않는다 —
                #   영속 unresolved 에 남겨 '왜 이 봉은 표본이 없는지'를 셀 수 있게 한다.
                out.setdefault("unresolved_bars", [])
                if len(out["unresolved_bars"]) < 40:
                    out["unresolved_bars"].extend(
                        [int(x) for x in seg_ts[cand][_imm][:40 - len(out["unresolved_bars"])]])
        sel = np.flatnonzero(okj & mature)
        if len(sel):
            # 2026-12-05 GPT 지적 반영: 60봉 특징창에는 판단봉 **이전 59봉**이 들어간다. 그 봉들의
            #   실수신 시각이 J 보다 늦으면(= 나중에 도착한 봉으로 과거를 판단) 특징에 미래 정보가
            #   섞인다. 이전 59봉 수신 최댓값 > J 인 후보를 버린다(실측 누출 0건).
            _rv = recv[s0:e0]
            _ii = cand[sel]
            _prevmax = _rv[_ii[:, None] - np.arange(59, 0, -1)[None, :]].max(1)
            _leak = _prevmax > J[sel]
            if _leak.any():
                stats["receipt_leak_skip"] = stats.get("receipt_leak_skip", 0) + int(_leak.sum())
                sel = sel[~_leak]
        if len(sel) == 0:
            continue
        ii, jj, ci = cand[sel], jj0[sel], ci0[sel]
        day_i, tod = _kst_day(seg_ts[ii])
        if day_open_map:
            _vals = [day_open_map.get((mk, int(d))) for d in day_i]
            _do = np.array([(np.nan if v is None else float(v)) for v in _vals], dtype=np.float64)
        else:
            _do = None
        try:
            feats, _ = _feats_1m(seg_ts, o[s0:e0], h[s0:e0], lo[s0:e0], cl[s0:e0], v[s0:e0],
                                 tv[s0:e0], ii, day_open=_do)
        except Exception:
            continue
        entry = o[s0:e0][jj]
        good = np.isfinite(entry) & (entry > 0)
        if not good.any():
            continue
        ii, jj, ci, feats, entry = ii[good], jj[good], ci[good], feats[good], entry[good]
        J = J[sel][good]
        delay = delay[sel][good]
        day_i, tod = day_i[good], tod[good]
        lab = _exit_labels(seg_ts, h[s0:e0], lo[s0:e0], cl[s0:e0], jj, ci, entry)
        # 구 청산 틀(TP5/SL3/60분) — 비교 기록용. 60봉이 없으면 NULL.
        n = len(ii)
        g_leg = np.full(n, np.nan)
        h_leg = np.full(n, np.nan)
        l5 = np.full(n, -1, dtype=np.int64)
        l3 = np.full(n, -1, dtype=np.int64)
        lm = np.full(n, np.nan)
        fw = np.full(n, np.nan)
        ok60 = (jj + HOLD_LEGACY - 1) < len(seg_ts)
        if ok60.any():
            j60 = jj[ok60]
            hw = np.lib.stride_tricks.sliding_window_view(h[s0:e0], HOLD_LEGACY)[j60]
            lw = np.lib.stride_tricks.sliding_window_view(lo[s0:e0], HOLD_LEGACY)[j60]
            cw = cl[s0:e0][j60 + HOLD_LEGACY - 1]
            en = entry[ok60]
            fmax6 = hw.max(1) / en - 1.0
            kt = np.where((hw >= (en * (1 + TP))[:, None]).any(1),
                          (hw >= (en * (1 + TP))[:, None]).argmax(1), 10 ** 6)
            ks = np.where((lw <= (en * (1 - SL))[:, None]).any(1),
                          (lw <= (en * (1 - SL))[:, None]).argmax(1), 10 ** 6)
            g60 = np.where(kt < ks, TP * 100.0,
                           np.where(ks < kt, -SL * 100.0, (cw / en - 1.0) * 100.0))
            g_leg[ok60] = g60
            h_leg[ok60] = (cw / en - 1.0) * 100.0
            l5[ok60] = (fmax6 >= TP).astype(np.int64)
            l3[ok60] = (fmax6 >= TP3).astype(np.int64)
            fw[ok60] = fmax6 * 100.0
            for q in np.flatnonzero(ok60):
                if kt[q] < 10 ** 6:
                    lm[q] = (seg_ts[j60[q] + int(kt[q])] - seg_ts[j60[q]]) / 60.0
        # 마이크로: 판단 시각에 수신 가능한 버킷만
        mx, mts = (None, None)
        if micro is not None:
            mm = micro[micro.market == mk]
            mx, mts = _asof_micro(mk, J, mm)
        # 15초 호가 변화량: 판단 시각 J 에 이미 관측된 마지막 스냅숏만(look-ahead 0)
        hx, hsnap, hlag = (np.full((len(J), len(FHF)), np.nan), np.zeros(len(J), dtype=np.int64),
                           np.full(len(J), np.nan))
        if hfidx is not None:
            hx, hsnap, hlag = hfidx.asof(mk, J)
        if np.isfinite(hx[:, 0]).any() or np.isfinite(hx[:, -1]).any():
            stats["hf_rows"] += int((hsnap > 0).sum())
        # hf_ts 의 세 가지 뜻: >0 사용한 스냅숏 시각 · 0 **확인된 결석** · NULL 아직 확인 못함.
        if hfidx is not None and hfidx.min_ts is not None:
            hf_covered = J >= hfidx.min_ts
        else:
            hf_covered = np.zeros(len(J), dtype=bool)
        hfts = np.where(hsnap > 0, hsnap, np.where(hf_covered, 0, -1)).astype(np.int64)
        bnv, bts = _asof_bn(mk, J, bnf)
        nb = len(J)
        m_all = np.concatenate([(mx if mx is not None else np.full((nb, len(FMX) - 2), np.nan)), bnv], 1)
        sp = np.full(len(ii), np.nan)
        if mx is not None:
            sp = np.where(np.isfinite(mx[:, 0]), mx[:, 0], np.nan)
        span60 = (seg_ts[ii] - seg_ts[ii - 60]) / 60.0
        cov_sel = cov[sel][good]
        for q in range(len(ii)):
            spread = float(sp[q]) if np.isfinite(sp[q]) else None
            if spread is None:
                src = "fallback"
                cost = 0.50 + FEE_ROUND_TRIP * 100          # 마이크로 없으면 보수적 0.50%
            else:
                src = "measured"
                cost = spread / 100.0 + FEE_ROUND_TRIP * 100
            _round_quality(stats, src, int(hsnap[q]), bool(fb[s0 + ii[q]]), 1)
            mrow = m_all[q].tolist()
            hrow = hx[q].tolist()
            lead_leg = lm[q] if np.isfinite(lm[q]) else None
            mkt_rows.append((
                "UP", mk, int(seg_ts[ii[q]]),
                datetime(1970, 1, 1, tzinfo=timezone.utc).__add__(timedelta(days=int(day_i[q]))).strftime("%Y-%m-%d"),
                int(day_i[q]), int(tod[q]), float(cl[s0:e0][ii[q]]),
                int(seg_ts[jj[q]]), round(float(delay[q]), 1),
                *[float(x) for x in feats[q]],
                *[(float(x) if x is not None and np.isfinite(x) else None) for x in mrow],
                *[(float(x) if x is not None and np.isfinite(x) else None) for x in hrow],
                (int(mts[q]) if mts is not None and int(mts[q]) > 0 else None),
                (round(spread, 3) if spread is not None else None),
                round(cost, 4), src,
                (round(float(fw[q]), 4) if np.isfinite(fw[q]) else None),
                (int(l3[q]) if l3[q] >= 0 else None),
                (int(l5[q]) if l5[q] >= 0 else None),
                (round(float(g_leg[q]), 4) if np.isfinite(g_leg[q]) else None),
                (round(float(g_leg[q]) - cost, 4) if np.isfinite(g_leg[q]) else None),
                (round(float(h_leg[q]) - cost, 4) if np.isfinite(h_leg[q]) else None),
                (round(float(lead_leg), 1) if lead_leg is not None else None),
                (int(hfts[q]) if hfts[q] >= 0 else None),
                (round(float(hlag[q]), 1) if np.isfinite(hlag[q]) else None), now,
                round(float(lab["x4"]["gross"][q]), 4),
                round(float(lab["x5"]["gross"][q]), 4),
                round(float(lab["x6"]["gross"][q]), 4),
                (round(float(lab["x4"]["lead"][q]), 1) if np.isfinite(lab["x4"]["lead"][q]) else None),
                (round(float(lab["x5"]["lead"][q]), 1) if np.isfinite(lab["x5"]["lead"][q]) else None),
                (round(float(lab["x6"]["lead"][q]), 1) if np.isfinite(lab["x6"]["lead"][q]) else None),
                int(lab["lab5_120"][q]),
                round(float(lab["fmax120"][q]), 4),
                round(float(lab["mae120"][q]), 4),
                round(float(lab["c120_pct"][q]), 4),
                round(float(cov_sel[q]), 4),
                round(float(span60[q]), 2),
                (int(bts[q]) if bts is not None else 0)))
        out["new_last"] = max(out["new_last"], int(seg_ts[ii].max()))
        _mn = int(seg_ts[ii].min())
        out["low_ts"] = _mn if out["low_ts"] is None else min(out["low_ts"], _mn)
    if mkt_rows:
        # 한 종목 = 한 트랜잭션. delete→insert 가 원자적이라 중복 ID 가 생기지 않는다.
        #   삭제 범위는 **이 lane 이 판단한 구간**으로 한정한다. 종전에는 무한 상한(`bar_ts>=low`) 이라
        #   backfill 이 자기 청크를 쓰면서 latest 가 방금 쓴 더 새로운 표본까지 지웠다(12-05 실측).
        # p108/1.5.1: 이 트랜잭션에 단조 증가하는 mut_seq 를 붙인다. 같은 초의 created_at tie 와
        #   같은 봉 delete→insert 도 다음 회차 캐시 delta 에서 정확히 잡힌다.
        _seq0 = int(meta_get(c, "mut_seq_last", 0) or 0)
        mkt_rows = [tuple(r) + (_seq0 + 1 + _i,) for _i, r in enumerate(mkt_rows)]
        meta_set(c, "mut_seq_last", str(_seq0 + len(mkt_rows)))
        _hi = int(max_bar_ts) if max_bar_ts is not None else 10 ** 12
        c.execute("delete from p108_samples where symbol=? and bar_ts>=? and bar_ts<=?",
                  (mk, int(out["low_ts"]), _hi))
        _pv = _WINDOW_MUT.get(mk)
        _WINDOW_MUT[mk] = (min(int(out["low_ts"]), _pv[0]) if _pv else int(out["low_ts"]),
                           max(int(_hi), _pv[1]) if _pv else int(_hi))
        before = c.total_changes
        c.executemany(f"insert into p108_samples({COLS_SAMPLES}) values({PH_SAMPLES})", mkt_rows)
        out["new"] = c.total_changes - before
        c.commit()
    return out


def _market_dirty(b, markets):
    """수집기 원장(`market_visit`)으로 '새 봉이 있는 종목'을 가른다. 없으면 전부 dirty 로 본다."""
    try:
        d = dict(b.execute("select market, last_bar_ts from market_visit").fetchall())
        return {m: int(d.get(m) or 0) for m in markets}
    except sqlite3.Error:
        return {m: 1 for m in markets}


def _run_lane_latest(c, b, mk_all, *, micro, hfidx, bnf, ck, scan_ck, pend, stats,
                     end_ts, start_ts, lane_end, quiet=True, now=None) -> dict:
    """latest mature incremental lane — 이번 회차의 **최우선**. 종목별 원자 frontier(`p108_scan`).

    순서: ① 새 봉이 있는 종목(dirty) ② scan 워터마크가 가장 오래된 종목. 상한(종목·표본·예산)에
    닿으면 그 종목까지만 처리하고 멈춘다 — 처리 못 한 종목은 다음 회차가 같은 자리에서 잇는다.
    """
    lane = dict(markets_listed=0, markets_read=0, markets_processed=0, new=0,
                max_bar_ts=0, min_bar_ts=0, budget_hit=False, sample_cap=False,
                read_sec=0.0, sec=0.0, pending_set=0, pending_cleared=0, never_scanned=0)
    t0 = time.monotonic()
    mature_cut = int(end_ts - (HOLD + FWD_TAIL_MAX_MIN + 2) * 60)
    dirty = _market_dirty(b, mk_all)
    # 새 봉이 있는 종목(수집기 원장 기준)과 아직 한 번도 안 본 종목만 읽는다. 새 봉이 없는 종목은
    #   판단할 것이 없으므로 질의를 쓰지 않는다(콜드 I/O 예산 절약). 순서는 scan 워터마크 오래된 순.
    order = sorted([m for m in mk_all
                    if int(scan_ck.get(m, 0) or 0) == 0
                    or dirty.get(m, 0) > int(scan_ck.get(m, 0) or 0)],
                   key=lambda m: (0 if dirty.get(m, 0) > int(scan_ck.get(m, 0) or 0) else 1,
                                  int(scan_ck.get(m, 0) or 0), m))
    markets = order[:LATEST_MAX_MARKETS]
    lane["markets_listed"] = len(markets)
    lane["markets_dirty_total"] = len(order)
    floors = {}
    for mk in markets:
        wm = max(int(ck.get(mk, 0) or 0), int(scan_ck.get(mk, 0) or 0))
        p = int(pend.get(mk, 0) or 0)
        if p and (wm <= 0 or p < wm):
            wm = p                      # 미해결 판단봉이 워터마크보다 먼저다 — 그 봉의 문맥을 다시 읽는다
        if wm <= 0:
            floors[mk] = int(start_ts)
            lane["never_scanned"] += 1
        else:
            floors[mk] = max(int(wm - PREROLL_SEC), int(start_ts))
    try:
        c.executemany("insert into p108_latest(market,floor_ts,updated_at) values(?,?,?)"
                      " on conflict(market) do update set floor_ts=min(floor_ts,excluded.floor_ts),"
                      " updated_at=excluded.updated_at",
                      [(mk, int(floors[mk]), now_kst()) for mk in markets])
        c.commit()
    except sqlite3.Error:
        pass
    # 읽기에 예산을 다 쓰지 않는다 — 방금 읽은 종목을 처리할 몫을 떼어 둔다.
    _left = max(0.0, lane_end - time.monotonic())
    _reserve = min(1.4, max(0.4, 0.28 * _left))
    t_r = time.monotonic()
    # 질의 하나가 lane 예산을 크게 넘기지 않게 한다(+0.8초). 넘기면 그 묶음은 다음 회차가 다시 읽는다.
    install_deadline(b, min(lane_end + 0.8, (lane_end + 0.8)))
    bars, rec, budget_hit, read_done = _read_bars_chunked(
        b, markets, datetime.fromtimestamp(start_ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S"),
        start_ts, lane_end, floors=floors, reserve=_reserve)
    lane["read_sec"] = round(time.monotonic() - t_r, 2)
    lane["markets_read"] = len(read_done)
    lane["budget_hit"] = bool(budget_hit)
    if bars.empty:
        lane["sec"] = round(time.monotonic() - t0, 2)
        return lane
    bars = bars[~bars.market.isin(STABLE)]
    if bars.empty:
        lane["sec"] = round(time.monotonic() - t0, 2)
        return lane
    bars["ts"] = ((pd.to_datetime(bars.ts_utc) - pd.Timestamp("1970-01-01")) // pd.Timedelta("1s")).astype("int64")
    rmap = {}
    for mk, bt, rt in rec.itertuples(index=False):
        rmap[(mk, int(bt))] = int(rt)
    now = now or now_kst()
    by_mkt = {k: v for k, v in bars.groupby("market", sort=False)}
    # f13 캐시: 이번에 읽은 종목·그 창의 KST 날짜만 채운다(종목당 날짜 1회).
    day_lo, day_hi = _kst_day(np.array([int(bars.ts.min()), int(bars.ts.max())]))[0]
    day_map = _day_opens(c, b, list(by_mkt.keys()), min(day_lo, day_hi), max(day_lo, day_hi))
    done = []
    for mk, g in by_mkt.items():
        if lane["new"] >= LATEST_MAX_SAMPLES:
            lane["sample_cap"] = True
            break
        prev_last = max(int(ck.get(mk, 0) or 0), int(scan_ck.get(mk, 0) or 0))
        p_old = int(pend.get(mk, 0) or 0)
        if p_old > 0:
            prev_last = min(prev_last, p_old - 1) if prev_last else p_old - 1
        if time.monotonic() > lane_end:
            lane["budget_hit"] = True
            break
        res = _ingest_market(c, mk, g, rmap, micro=micro, hfidx=hfidx, bnf=bnf, stats=stats,
                             now=now, prev_last=prev_last, mature_cut=mature_cut,
                             allow_pending=True, budget_end=lane_end, lane="latest",
                             day_open_map=day_map, max_bar_ts=mature_cut)
        lane["new"] += res["new"]
        lane["markets_processed"] += 1
        done.append(mk)
        if res["new"]:
            lane["max_bar_ts"] = max(lane["max_bar_ts"], int(res["new_last"]))
            lane["min_bar_ts"] = (int(res["low_ts"]) if not lane["min_bar_ts"]
                                  else min(lane["min_bar_ts"], int(res["low_ts"])))
            c.execute("insert into p108_ckpt(market,last_bar_ts,updated_at) values(?,?,?)"
                      " on conflict(market) do update set last_bar_ts=max(last_bar_ts,excluded.last_bar_ts),"
                      " updated_at=excluded.updated_at", (mk, int(res["new_last"]), now))
        # frontier: 판단을 끝낸 마지막 봉. 예산에 잘렸으면 쓴 표본까지만 전진한다.
        judged = mature_cut if res["complete"] else int(res["new_last"] or prev_last)
        judged = min(int(judged), int(res["max_seen"] or judged))
        c.execute("insert into p108_scan(market,last_scan_ts,updated_at) values(?,?,?)"
                  " on conflict(market) do update set last_scan_ts=max(last_scan_ts,excluded.last_scan_ts),"
                  " updated_at=excluded.updated_at", (mk, int(judged), now))
        # pending: 미성숙(성숙 창 이전) 판단봉
        if res["pending_min"] is not None:
            _pnew = min(p_old, int(res["pending_min"])) if p_old > 0 else int(res["pending_min"])
            c.execute("insert into p108_pending(market,oldest_ts,updated_at) values(?,?,?)"
                      " on conflict(market) do update set oldest_ts=min(oldest_ts,excluded.oldest_ts),"
                      " updated_at=excluded.updated_at", (mk, int(_pnew), now))
            lane["pending_set"] += 1
        elif p_old > 0 and res["complete"]:
            # 예산에 잘린 회차는 pending 을 지우지 않는다(아직 못 본 구간이 남아 있다).
            c.execute("delete from p108_pending where market=?", (mk,))
            lane["pending_cleared"] += 1
        if res["cap_hit"] or not res["complete"]:
            lane["budget_hit"] = True
            break
    try:
        c.commit()
    except sqlite3.Error:
        pass
    lane["sec"] = round(time.monotonic() - t0, 2)
    lane["markets_done_n"] = len(done)
    return lane


def _run_lane_backfill(c, b, mk_all, *, stats, end_ts, days, lane_end, now=None, scan_ck=None,
                       ck=None) -> dict:
    """bounded historical backfill lane — 독립 frontier(`p108_backfill.covered_from`).

    각 종목은 `covered_from`(가장 오래된 '덮은' 봉)에서 뒤로 `BACKFILL_CHUNK_S`(2일)씩 내려간다.
    창의 바닥(`now-days`)에 닿으면 그 종목은 이번 cycle 완료다. 한 회차에 1~2종목만, 예산이
    남을 때만 진행한다 — latest lane 을 절대 막지 않는다. 청크는 **이미 성숙한 구간**만 쓴다
    (`mature_cut = covered_from`), 그래서 이 lane 은 pending 을 만들지 않는다.
    """
    lane = dict(markets_pending=0, markets_processed=0, new=0, covered_to=0,
                budget_hit=False, cycle_done=False, sec=0.0, immature=0)
    t0 = time.monotonic()
    cutoff = int(end_ts - days * 86400)
    mature_cut = int(end_ts - (HOLD + FWD_TAIL_MAX_MIN + 2) * 60)
    try:
        bf = dict(c.execute("select market, covered_from from p108_backfill").fetchall())
    except sqlite3.Error:
        bf = {}
    try:
        mins = dict(c.execute("select symbol, min(bar_ts) from p108_samples group by symbol").fetchall())
    except sqlite3.Error:
        mins = {}
    # 2026-12-13 분할: 21일보다 오래된 표본은 파트로 옮겨졌다. 종목별 최초 봉을 파트에서 이어받지
    #   않으면 backfill 이 '처음 보는 구간'으로 착각해 옛 구간을 다시 적재한다(라이브 재비대).
    try:
        _fl = json.loads(meta_get(c, "archive_floor", "{}") or "{}")
        for _k, _v in (((_fl.get("p108_samples") or {}).get("min_ts_by_symbol")) or {}).items():
            if _v and (_k not in mins or int(_v) < int(mins[_k])):
                mins[_k] = int(_v)
    except Exception:
        pass
    try:
        latf = dict(c.execute("select market, floor_ts from p108_latest").fetchall())
    except sqlite3.Error:
        latf = {}
    work = []
    for mk in mk_all:
        cf = int(bf.get(mk) or 0)
        if cf <= 0:
            # 첫 접촉: 이미 가진 표본의 가장 오래된 봉에서 이어서 내려간다(있으면).
            m0 = int(mins.get(mk) or 0)
            # 덮어야 할 위쪽 경계 = latest lane 이 **읽기 시작하는 자리**. 워터마크가 없으면 latest
            #   창의 시작(now-4h)이다. 이 경계를 min 으로 잡지 않으면 latest 첫 창의 앞 60봉
            #   (룩백이라 표본이 안 되는 구간)이 두 lane 사이에서 비어 버린다(12-05 T3 실측 19봉).
            s0mk = min(int((scan_ck or {}).get(mk) or 0), int((ck or {}).get(mk) or 0))
            _edges = [x for x in ((s0mk - PREROLL_SEC) if s0mk > 0 else 0,
                                  int(latf.get(mk) or 0)) if x > 0]
            _edge = min(_edges) if _edges else (int(end_ts) - LATEST_MAX_WINDOW_S)
            cf = min([x for x in (m0, mature_cut, _edge) if x] or [mature_cut])
            cf = min(int(cf), int(mature_cut))
            try:
                c.execute("insert into p108_backfill(market,covered_from,updated_at) values(?,?,?)"
                          " on conflict(market) do update set covered_from=excluded.covered_from,"
                          " updated_at=excluded.updated_at", (mk, int(cf), now_kst()))
            except sqlite3.Error:
                pass
        if cf > cutoff:
            work.append((cf, mk))
    lane["markets_pending"] = len(work)
    work.sort()
    now = now or now_kst()
    processed = 0
    for cf, mk in work:
        if time.monotonic() > lane_end or lane["new"] >= BACKFILL_MAX_SAMPLES:
            lane["budget_hit"] = True
            break
        if processed >= BACKFILL_MAX_MARKETS:
            lane["budget_hit"] = True
            break
        # 청크 크기를 **남은 예산**에 맞춘다(한 종목 처리 ~0.7ms/행 실측). 2일치(2,880행)를 그대로
        #   돌리면 회차 예산을 1~2초 넘겨 평가 몫을 먹는다(12-05 실측 ingest 5.4s).
        _left = max(0.0, lane_end - time.monotonic())
        want_bars = max(240, int(_left * 1100))
        chunk_from = max(cutoff, cf - BACKFILL_CHUNK_S)
        read_end = min(int(end_ts), cf + (HOLD * 60 + FWD_TAIL_MAX_MIN * 60))
        if chunk_from >= cf:
            break
        bars, rec = _read_market_range(b, mk, chunk_from - PREROLL_SEC, read_end)
        if bars is not None and len(bars):
            _in = bars[(bars.ts > chunk_from) & (bars.ts <= cf)]
            if len(_in) > want_bars:
                chunk_from = int(_in.ts.values[-want_bars])
        if bars is None or bars.empty:
            # 이 구간에 봉이 없다(상장 전·휴장) — 커서만 내린다.
            try:
                c.execute("update p108_backfill set covered_from=?, updated_at=? where market=?",
                          (int(chunk_from), now, mk))
                c.commit()
            except sqlite3.Error:
                pass
            processed += 1
            continue
        # 이 청크 구간의 마이크로만 읽는다(전체 28MB 를 다시 읽지 않는다).
        micro = None
        try:
            micro = load_micro_frame(deadline=min(time.monotonic() + 0.6, lane_end),
                                     since_ts=chunk_from - 1800, until_ts=read_end, markets=[mk])
        except Exception:
            micro = None
        rmap = {}
        for m2, bt, rt in rec.itertuples(index=False):
            rmap[(m2, int(bt))] = int(rt)
        day_lo, day_hi = _kst_day(np.array([int(bars.ts.min()), int(bars.ts.max())]))[0]
        day_map = _day_opens(c, b, [mk], min(day_lo, day_hi), max(day_lo, day_hi))
        res = _ingest_market(c, mk, bars, rmap, micro=micro, hfidx=None, bnf=None, stats=stats,
                             now=now, prev_last=int(chunk_from), mature_cut=int(cf),
                             allow_pending=False, budget_end=lane_end, lane="backfill",
                             day_open_map=day_map, require_receipt=True,
                             receipt_required_after=end_ts - PENDING_MAX_AGE_S,
                             max_bar_ts=int(cf))
        lane["new"] += res["new"]
        lane["immature"] += int(res.get("immature") or 0)
        lane["markets_processed"] += 1
        processed += 1
        for _ts in (res.get("unresolved_bars") or []):
            try:
                c.execute("insert into p108_unresolved(market,bar_ts,reason,first_seen,last_seen,attempts)"
                          " values(?,?,?,?,?,1) on conflict(market,bar_ts) do update set"
                          " last_seen=excluded.last_seen, attempts=p108_unresolved.attempts+1",
                          (mk, int(_ts), "forward_gap_backfill", now, now))
            except sqlite3.Error:
                pass
        if not res["complete"]:
            lane["budget_hit"] = True
            break
        try:
            c.execute("update p108_backfill set covered_from=?, updated_at=? where market=?",
                      (int(chunk_from), now, mk))
            if res["new"]:
                c.execute("insert into p108_ckpt(market,last_bar_ts,updated_at) values(?,?,?)"
                          " on conflict(market) do update set last_bar_ts=max(last_bar_ts,excluded.last_bar_ts),"
                          " updated_at=excluded.updated_at", (mk, int(res["new_last"]), now))
            c.commit()
        except sqlite3.Error:
            pass
        lane["covered_to"] = int(chunk_from)
    # cycle 완료: 모든 종목이 창 바닥까지 덮였는가(없는 종목 포함).
    try:
        n_have = int(c.execute("select count(*) from p108_backfill where covered_from <= ?",
                               (cutoff,)).fetchone()[0])
        lane["cycle_done"] = bool(n_have >= len(mk_all))
    except sqlite3.Error:
        pass
    lane["sec"] = round(time.monotonic() - t0, 2)
    return lane


def build_samples(c, prod_bars: Path, micro: pd.DataFrame, days: int, rebuild: bool, budget_end: float,
                  quiet=False, bnf=None, hfidx=None, hard_end=None):
    """새 (수신·라벨 확정) 봉만 표본으로 쌓는다. look-ahead 없음. **2-lane (p108/1.4.0)**.

    판단 시각 J = 그 봉의 **실수신 시각**(bar_receipts). 진입 = J 이후 첫 봉(3분 이내)의 시가.
    특징 = 판단봉까지 60봉(실제 시간 폭 ≤ 65분, 모두 J 이전 수신). f13(그 날 시가 대비)은
    `p108_dayopen` 캐시의 **그 KST 날 첫 관측봉 종가**로 계산한다(읽기 하한을 자정으로 내리지 않는다).
    청산 라벨 = 진입봉부터 **120분**(TP4/5/6 · 손절 없음 · 시간청산).

    lane 분리(2026-12-05 결정 1번):
      ① latest   — 최근 mature 판단·라벨. 매 회차 최우선, 종목별 원자 frontier(`p108_scan`).
      ② backfill — 역사 창을 독립 frontier(`p108_backfill.covered_from`)로 2일씩. 최소 진척 보장.
    `full` 플래그는 더 이상 전역 모드가 아니다 — full 이 latest 를 막지 않는다.
    """
    stats = dict(new=0, stale=0, immature=0, markets=0, sec=0.0, to_ts=None, hf_rows=0,
                 cov_skip=0, span_skip=0, entry_lag_skip=0, gap_merged=0, budget_stop=0,
                 lanes={})
    t_start = time.monotonic()
    if not prod_bars.exists():
        stats["error"] = "bars_db_missing"
        return stats
    if rebuild:
        # 전 구간 재적재는 파생 표본을 비우고 다시 만든다(원천 봉은 보존). 첫 호출에서만 비운다.
        rb_active = bool(int(meta_get(c, "rebuild_active", 0) or 0))
        if not rb_active:
            c.execute("delete from p108_samples")
            c.execute("delete from p108_ckpt")
            c.execute("delete from p108_scan")
            c.execute("delete from p108_backfill")
            meta_set(c, "rebuild_active", "1")
            meta_set(c, "full_cursor", "")
            c.commit()
            stats["truncated"] = True
    ck = dict(c.execute("select market, last_bar_ts from p108_ckpt").fetchall())
    try:
        scan_ck = dict(c.execute("select market, last_scan_ts from p108_scan").fetchall())
    except Exception:
        scan_ck = {}
    # 2026-12-05: 격리 시험에서만 시계를 고정한다(`P108_NOW_TS`). 운영은 설정하지 않는다.
    end_ts = int(float(os.environ.get("P108_NOW_TS") or 0) or datetime.now(timezone.utc).timestamp())
    _expire_pending(c, stats, end_ts)
    try:
        pend = dict(c.execute("select market, oldest_ts from p108_pending").fetchall())
    except Exception:
        pend = {}
    start_ts = end_ts - LATEST_MAX_WINDOW_S
    start_iso = datetime.fromtimestamp(start_ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    b = ro(prod_bars)
    # latest 처리는 '최근 mature' 만 보므로 창은 LATEST_MAX_WINDOW_S 로 고정한다. 질의 폭주는
    #   progress handler 로 하드 마감에서 끊는다(계획된 중단은 오류로 세지 않는다).
    _qdl = hard_end - 2.0 if hard_end is not None else None
    if budget_end is not None:
        _qdl = budget_end + 1.5 if _qdl is None else min(_qdl, budget_end + 1.5)
    try:
        install_deadline(b, _qdl)
    except Exception:
        pass
    try:
        # 종목 목록 — 캐시(6시간) 유지. 실패해도 적재를 막지 않는다(있으면 계속).
        mk_all = None
        try:
            mk_all = json.loads(meta_get(c, "market_list") or "null")
        except Exception:
            mk_all = None
        age_s = time.time() - float(meta_get(c, "market_list_at", 0) or 0)
        if not mk_all or age_s > 6 * 3600:
            spare = None if hard_end is None else (hard_end - time.monotonic() - 6.0)
            if mk_all and (spare is None or spare <= 0):
                stats["market_list_age_s"] = round(age_s, 1)
                stats["market_list_refresh"] = "skipped_low_budget"
            else:
                recent_iso = datetime.fromtimestamp(end_ts - 14 * 86400, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
                mk_new = None
                try:
                    install_deadline(b, time.monotonic() + 4.0)
                    try:
                        mk_new = [r[0] for r in b.execute(
                            "select market from market_visit where last_bar_ts >= ? order by market",
                            (int(end_ts - 14 * 86400),)) if r[0] not in STABLE]
                    except sqlite3.OperationalError:
                        mk_new = []
                    if not mk_new:
                        mk_new = [r[0] for r in b.execute(
                            "select market from (select market, max(ts_utc) m from candles_1m group by market)"
                            " where m >= ? order by market", (recent_iso,))
                            if r[0] not in STABLE]
                except sqlite3.OperationalError as exc:
                    mk_new = None
                    stats["market_list_stale"] = True
                    stats["note"] = "market_list_fallback:%s" % exc
                finally:
                    try:
                        install_deadline(b, _qdl)
                    except Exception:
                        pass
                if mk_new:
                    mk_all = mk_new
                    meta_set(c, "market_list", json.dumps(mk_all))
                    meta_set(c, "market_list_at", time.time())
                    c.commit()
                elif not mk_all:
                    stats["budget_stop"] = True
                    return stats
        mk_all = [m for m in (mk_all or []) if m not in STABLE]
        if not mk_all:
            stats["budget_stop"] = True
            stats["note"] = "empty_market_list"
            return stats
        now_str = now_kst()
        stats["now"] = now_str
        s0 = time.monotonic()
        span = max(0.0, budget_end - s0) if budget_end is not None else LATEST_MIN_S + BACKFILL_MIN_S
        latest_end = s0 + min(span, max(LATEST_MIN_S, span * LATEST_BUDGET_SHARE))
        latest_end = min(latest_end, budget_end) if budget_end is not None else latest_end
        # ① latest — 최우선. 종목·표본 상한에 먼저 닿으면 그만큼 backfill 이 더 쓴다.
        lane_a = _run_lane_latest(c, b, mk_all, micro=micro, hfidx=hfidx, bnf=bnf,
                                  ck=ck, scan_ck=scan_ck, pend=pend, stats=stats,
                                  end_ts=end_ts, start_ts=start_ts, lane_end=latest_end,
                                  quiet=quiet, now=now_str)
        stats["lanes"]["latest"] = lane_a
        stats["new"] += int(lane_a.get("new") or 0)
        stats["markets"] += int(lane_a.get("markets_processed") or 0)
        # ② backfill — 남은 예산이 최소 진척분 이상일 때만.
        left = (budget_end - time.monotonic()) if budget_end is not None else 0.0
        bf_end = budget_end
        if left >= BACKFILL_MIN_S:
            lane_b = _run_lane_backfill(c, b, mk_all, stats=stats, end_ts=end_ts, days=days,
                                        lane_end=bf_end, now=now_str, scan_ck=scan_ck, ck=ck)
        else:
            lane_b = dict(skipped="budget", markets_pending=None, markets_processed=0, new=0,
                          cycle_done=False, budget_hit=True)
        stats["lanes"]["backfill"] = lane_b
        # 종전 계약 유지: 예산에 잘린 회차는 `budget_hit` 로 표시한다(`_streak_update` 가 정체로
        #   세지 않게 하는 신호이기도 하다).
        if lane_a.get("budget_hit") or lane_b.get("budget_hit") or span < LATEST_MIN_S:
            stats["budget_hit"] = True
        stats["new"] += int(lane_b.get("new") or 0)
        stats["markets"] += int(lane_b.get("markets_processed") or 0)
        if lane_b.get("cycle_done") and not rebuild:
            # **모든 종목이 실제로 창 깊이까지 덮였을 때만** 갱신한다(현재로 속여 쓰지 않는다).
            meta_set(c, "last_full_load", time.time())
            meta_set(c, "full_cursor", "")
            stats["full_cycle_done"] = True
        if rebuild:
            rb_done = bool(lane_b.get("cycle_done"))
            if rb_done:
                meta_set(c, "rebuild_active", "0")
                meta_set(c, "last_full_load", time.time())
            meta_set(c, "full_cursor", "")
            stats["rebuild_done"] = rb_done
        c.commit()
    finally:
        try:
            install_deadline(b, None)
        except Exception:
            pass
        b.close()
    # ── 만기 검증(2026-12-05): 새 표본이 만기 불변식을 지켰는지 **회차마다** 센다.
    #   `bar_ts <= now−132분`, `entry_ts >= bar_ts+60`, `cov120 >= 0.75` 가 위반이면 0 이어야 한다.
    try:
        _nowstr = stats.get("now") or now_kst()
        viol = c.execute("select count(*) from p108_samples where created_at=? and "
                         "(bar_ts > ? or entry_ts < bar_ts+60 or coalesce(cov120,0) < ?)",
                         (_nowstr, int(end_ts - MATURE_GATE_MIN * 60),
                          float(FWD_COV_MIN) - 1e-9)).fetchone()[0]
        stats["maturity_violations"] = int(viol or 0)
        # 132분 bar gate 외 실제 성숙 3조건 — entry>=receipt, entry+120분<=채점시각, 진입 지연<=180s.
        #   (outcome receipt<=채점시각은 표본 단위 bars 조회가 필요해 04시 감사 스크립트가 전수로 센다.)
        viol2 = c.execute("select count(*) from p108_samples where created_at=? and "
                          "(entry_ts < bar_ts+60+cast(round(coalesce(delay_s,0)) as integer) "
                          " or entry_ts + ? > ? "
                          " or entry_ts > bar_ts+60+cast(round(coalesce(delay_s,0)) as integer)+?)",
                          (_nowstr, int(HOLD * 60), int(end_ts), int(ENTRY_MAX_LAG_SEC))).fetchone()[0]
        stats["maturity_violations_strict"] = int(viol2 or 0)
    except Exception:
        pass
    try:
        stats["maturity"] = maturity_snapshot(b, c, end_ts, state_dir=None)
    except Exception as exc:
        stats["maturity"] = dict(error=f"{type(exc).__name__}: {exc}")
    # ── 회차 요약(측정용): 신규 mature 표본·최신 bar·지연·오늘/과거 분할
    try:
        stats["new_latest_ts"] = int(max(int((stats["lanes"].get("latest") or {}).get("max_bar_ts") or 0),
                                         int((stats["lanes"].get("backfill") or {}).get("max_bar_ts") or 0)))
        stats["new_min_ts"] = int(min([x for x in (int((stats["lanes"].get("latest") or {}).get("min_bar_ts") or 0),
                                                   int((stats["lanes"].get("backfill") or {}).get("min_bar_ts") or 0)) if x] or [0]))
        stats["new_latency_s"] = (end_ts - stats["new_latest_ts"]) if stats["new_latest_ts"] else None
        _mid = ((int(time.time()) + 9 * 3600) // 86400) * 86400 - 9 * 3600
        row = c.execute("select count(*), coalesce(sum(bar_ts>=?),0) from p108_samples where created_at=?",
                        (int(_mid), stats.get("now") or now_kst())).fetchone()
        stats["new_today"] = int(row[1] or 0)
        stats["new_rows_check"] = int(row[0] or 0)
        stats["new_old"] = int((row[0] or 0) - (row[1] or 0))
    except Exception:
        pass
    stats["to_ts"] = int(stats.get("new_latest_ts") or 0) or None
    stats["sec"] = round(time.monotonic() - t_start, 2)
    return stats


def _feats_1m(ts, o, h, l, c_, v, tv, ii, day_open=None):
    """online_evaluator.compute_feats 와 동일한 18개 트레일링 특징(t 까지의 값만)."""
    i = np.asarray(ii, dtype=np.int64)
    r1 = np.diff(np.log(np.maximum(c_, 1e-12)))
    pv = np.concatenate([[0.0], np.cumsum(tv)])
    pv1 = np.concatenate([[0.0], np.cumsum(r1)])
    pv2 = np.concatenate([[0.0], np.cumsum(r1 * r1)])
    ret = lambda k: c_[i] / np.maximum(c_[i - k], 1e-12) - 1.0
    ret5, ret15, ret30, ret60 = ret(5), ret(15), ret(30), ret(60)
    prior15 = c_[i - 5] / np.maximum(c_[i - 20], 1e-12) - 1.0
    idx5 = i[:, None] - 5 * np.arange(0, 12)[None, :]
    r5m = c_[idx5] / np.maximum(c_[idx5 - 5], 1e-12) - 1.0
    b5 = r5m[:, 1:]
    z_ret5 = (r5m[:, 0] - b5.mean(1)) / np.maximum(b5.std(1), 1e-4)
    pct = (r5m < r5m[:, [0]]).sum(1) / 12.0
    r15m = np.stack([c_[i - 15 * k] / np.maximum(c_[i - 15 * k - 15], 1e-12) - 1.0 for k in range(4)], 1)
    b15 = r15m[:, 1:]
    z_ret15 = (r15m[:, 0] - b15.mean(1)) / np.maximum(b15.std(1), 1e-3)
    tv5m = pv[idx5 + 1] - pv[idx5 - 4]
    bt = tv5m[:, 1:]
    vol_ratio = tv5m[:, 0] / np.maximum(np.median(bt, 1), 1e-9)
    z_vol = (tv5m[:, 0] - bt.mean(1)) / np.maximum(bt.std(1), 1e-9)

    def stdw(w):
        a = np.maximum(i - w, 0)
        n = np.maximum(i - a, 1)
        m = (pv1[i] - pv1[a]) / n
        return np.sqrt(np.maximum((pv2[i] - pv2[a]) / n - m * m, 0.0))
    vcontract = stdw(15) / np.maximum(stdw(60), 1e-6)
    Wh = np.lib.stride_tricks.sliding_window_view(h, 60)[i - 59].max(1)
    Wl = np.lib.stride_tricks.sliding_window_view(l, 60)[i - 59].min(1)
    range_pos = (c_[i] - Wl) / np.maximum(Wh - Wl, 1e-9)
    dist_high60 = c_[i] / np.maximum(Wh, 1e-12) - 1.0
    log_tv60 = np.log1p(pv[i + 1] - pv[i - 59])
    if day_open is None:
        dint_seg = (ts + 9 * 3600) // 86400
        starts = np.where(np.concatenate([[True], dint_seg[1:] != dint_seg[:-1]]))[0]
        dsys = starts[np.searchsorted(starts, i, "right") - 1]     # 그 날의 첫 봉(세그먼트 기준)
        _open = c_[dsys]
    else:
        # 2026-12-05 2-lane: 읽기 창을 자정으로 늘리지 않기 위해 그 날 첫 봉 종가를 캐시에서 받는다.
        #   정의는 종전과 같다(그 KST 날의 첫 관측봉). 값이 없으면 NaN(그 날 판단봉도 없다).
        _open = np.asarray(day_open, dtype=np.float64)
    ret_from_open = c_[i] / np.maximum(_open, 1e-12) - 1.0
    cs_up = np.concatenate([[0.0], np.cumsum((r1 > 0).astype(float))])
    lo_ = np.maximum(i - 10, 0)
    up_frac = (cs_up[i] - cs_up[lo_]) / np.maximum(i - lo_, 1)
    tv5_share = tv5m[:, 0] / np.maximum(pv[i + 1] - pv[i - 59], 1e-9)
    ret1_sum5 = pv1[i] - pv1[i - 5]
    feats = np.stack([ret5, ret15, ret30, ret60, z_ret5, z_ret15, pct, vol_ratio, z_vol,
                      vcontract, range_pos, dist_high60, log_tv60, ret_from_open,
                      up_frac, tv5_share, prior15, ret1_sum5], 1).astype(np.float32)
    return feats, None


# ─────────────────────────────────────────────────────────── 2. 창·센서스
SAMPLE_COLS = (["symbol", "bar_ts", "day_i", "tod", "price", "entry_ts", "spread_bp", "cost_pct",
                "micro_ts", "hf_ts", "fwd_max", "lab3", "lab5", "gross_pct", "net_pct", "hold_pct", "lead_min",
                "c120_pct", "fmax120", "mae120", "cov120", "span60", "lab5_120",
                "x4_gross", "x5_gross", "x6_gross", "lead4", "lead5", "lead6"]
               + [f"f{i}" for i in range(18)] + [f"m{i}" for i in range(14)]
               + [f"h{i}" for i in range(len(FHF))])


def load_window(c, day_lo, day_hi, family: str):
    # ORDER BY 는 두지 않는다 — 정렬은 `_prep` 의 lexsort 가 이미 하고, SQL ORDER BY 는
    # (day_i, tod, symbol) 임시 B-tree 정렬로 141k행에서 10초를 더 쓴다(2026-11-29 실측).
    q = ("select " + ",".join(SAMPLE_COLS) + " from p108_samples"
         " where day_i>=? and day_i<=?")
    df = pd.read_sql_query(q, c, params=(int(day_lo), int(day_hi)))
    if df.empty:
        return df
    # 120분 청산 라벨이 계산된 표본만 쓴다(구 버전 표본은 다음 재적재에서 채워진다).
    if "x5_gross" in df.columns:
        df = df[df.x5_gross.notna()].copy()
    for key, _tp in EXITS:
        if f"{key}_gross" in df.columns:
            df[f"{key}_net"] = df[f"{key}_gross"].astype(float) - df["cost_pct"].astype(float)
    if family == "mx":
        df = df[df.micro_ts.notna()].copy()
    return df


def _wc_path(state_dir, family: str) -> Path:
    return Path(state_dir) / f"p108_wcache_{family}.pkl"


def _fsync_dir(d) -> None:
    """디렉터리 엔트리(os.replace)까지 디스크에 내린다. 지원 안 하는 FS 는 조용히 넘어간다."""
    try:
        fd = os.open(str(d), os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except Exception:
        pass


def _wc_write(path: Path, df: pd.DataFrame, day_lo: int, day_hi: int, wm: str, wm_seq: int = 0) -> None:
    """창 캐시 **원자** 쓰기. 40만행 초과·여유 부족·실패 시에는 쓰지 않고 기존 캐시를 보존한다.

    순서: 임시파일(같은 디렉터리) → flush → fsync(file) → os.replace → fsync(dir).
    중간에 죽어도 최종 경로에는 항상 이전 버전의 완전한 파일이 남는다.
    """
    tmp = str(path) + ".%d.tmp" % os.getpid()
    try:
        if df is None or len(df) > 400000:
            return
        # 75MB 캐시를 쓰기 전에 여유를 확인한다. 여유가 없으면 다음 회차로 미룬다
        #   (디스크가 가득 차면 os.replace 후 파일이 0바이트가 되는 사고를 막는다).
        try:
            st = os.statvfs(str(path.parent))
            free = int(st.f_bavail) * int(st.f_frsize)
            if free < WCACHE_MIN_FREE_BYTES:
                return
        except Exception:
            pass
        with open(tmp, "wb") as f:
            pickle.dump(dict(v=WINDOW_CACHE_VERSION, day_lo=int(day_lo), day_hi=int(day_hi),
                             created_at=str(wm or ""), mut_seq=int(wm_seq or 0),
                             n=int(len(df)), df=df), f,
                        protocol=pickle.HIGHEST_PROTOCOL)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, str(path))
        _fsync_dir(path.parent)
    except Exception:
        try:
            if os.path.exists(tmp):
                os.unlink(tmp)
        except Exception:
            pass


def _wc_load(path: Path):
    """**신뢰 로컬 파일만** 읽는다.

    · state/ 밖 경로·심볼릭 링크·다른 소유자 파일은 역직렬화하지 않는다(외부 pickle 금지).
    · 크기 상한(WCACHE_MAX_BYTES)과 unpickle 시간 상한(WCACHE_MAX_LOAD_S)을 넘으면 버린다.
    · 잘린/손상 pickle 은 예외로 잡아 호출자가 전량 SQL 로 폴백한다.
    """
    try:
        stp = os.lstat(str(path))
        if not stat.S_ISREG(stp.st_mode):
            return None
        if hasattr(os, "getuid") and stp.st_uid != os.getuid():
            return None
        if stp.st_size <= 0 or stp.st_size > WCACHE_MAX_BYTES:
            return None
        t0 = time.monotonic()
        with open(path, "rb") as f:
            cand = pickle.load(f)
        if time.monotonic() - t0 > WCACHE_MAX_LOAD_S:
            return None
        if not isinstance(cand, dict) or cand.get("v") != WINDOW_CACHE_VERSION:
            return None
        if not isinstance(cand.get("df"), pd.DataFrame):
            return None
        return cand
    except Exception:
        return None


_IDX_READY = [False]


def _ensure_created_index(c) -> None:
    """`created_at` 워터마크 질의용 인덱스(엔진 자기 원장에만 만든다. 117k행 1회 ≈0.2초).

    없으면 delta 질의가 day 범위 117k행을 훑어 0.68초, 있으면 0.01초대다.
    """
    if _IDX_READY[0]:
        return
    try:
        c.execute("create index if not exists ix_p108_samples_created on p108_samples(created_at)")
        c.commit()
        _IDX_READY[0] = True
    except Exception:
        pass


def load_window_incr(c, day_lo, day_hi, family: str, state_dir=None, quiet=True):
    """워터마크 증분 창 — `load_window` 와 **같은 DataFrame** 을 돌려준다.

    종전 `load_window` 는 매 회차 116~123k행 × 80열을 SQL 로 다시 읽어 2.7~4.2초를 썼다.
    창(일자)이 같으면 직전 프레임을 pickle(≈0.05초)로 열고, `created_at` 워터마크 이후
    새로 쓰인 행(신규·재적재 모두)만 delta 로 읽어 (symbol,bar_ts) 기준으로 이어 붙인다.
    표본은 엔진만 쓰므로 `created_at` 은 단조 증가하고, 재적재(같은 봉의 delete→insert)도
    새 `created_at` 을 받으므로 delta 에 잡힌다. 실패하면 종전 경로로 되돌아간다.
    """
    if state_dir is None:
        return load_window(c, day_lo, day_hi, family)
    path = _wc_path(state_dir, family)
    t0 = time.monotonic()
    base = _wc_load(path)
    if base is None or int(base.get("day_lo") or -1) != int(day_lo) \
            or int(base.get("day_hi") or -1) != int(day_hi):
        wm0 = now_kst()
        df = load_window(c, day_lo, day_hi, family)
        _wc_write(path, df, day_lo, day_hi, wm0, int(meta_get(c, "mut_seq_last", 0) or 0))
        return df
    wm0 = now_kst()
    bdf = base.get("df")
    _ensure_created_index(c)
    # (a) 직전 회차 호가 소급이 바꾼 종목의 h* 열을 DB 값으로 덮는다(원자 갱신).
    try:
        _raw = meta_get(c, "cache_hf_dirty")
        _dirty = set(json.loads(_raw)) if _raw else set()
    except Exception:
        _dirty = set()
    if _dirty and bdf is not None and len(bdf):
        try:
            _hk = ["symbol", "bar_ts", "hf_ts", "hf_lag_s"] + [f"h{i}" for i in range(len(FHF))]
            _q = ("select " + ",".join(_hk) + " from p108_samples where day_i>=? and day_i<=?"
                  " and symbol in (" + ",".join("?" * len(_dirty)) + ") and hf_ts is not null")
            _hf = pd.read_sql_query(_q, c, params=(int(day_lo), int(day_hi), *sorted(_dirty)))
            if len(_hf):
                _a = bdf.set_index(["symbol", "bar_ts"])
                _b = _hf.set_index(["symbol", "bar_ts"])
                _a.update(_b)
                bdf = _a.reset_index()
        except Exception:
            pass
        base["n"] = -10 ** 9        # 강제 재기록(패치 반영)
        base["_hf_patch"] = 1
    wm = str(base.get("created_at") or "")
    wm_seq = int(base.get("mut_seq") or 0)
    nd = None
    try:
        # `indexed by` 로 created_at 인덱스를 강제한다 — 두면 플래너가 day_i 인덱스를 골라
        #   117k행을 훑는다(실측 0.85초 → 0.001초).
        # **복합 워터마크**: 같은 초(created_at tie)에 쓰인 행과 같은 봉의 delete→insert 는
        #   created_at 이 같을 수 있으므로 mut_seq 로 가른다. NULL(구 버전 행)은 0 으로 본다.
        _cols = ",".join(SAMPLE_COLS)
        q1 = ("select " + _cols + " from p108_samples indexed by ix_p108_samples_created"
              " where created_at>? and day_i>=? and day_i<=?")
        q2 = ("select " + _cols + " from p108_samples indexed by ix_p108_samples_created"
              " where created_at=? and coalesce(mut_seq,0)>? and day_i>=? and day_i<=?")
        nd1 = pd.read_sql_query(q1, c, params=(wm, int(day_lo), int(day_hi)))
        nd2 = pd.read_sql_query(q2, c, params=(wm, int(wm_seq), int(day_lo), int(day_hi)))
        nd = pd.concat([nd1, nd2], ignore_index=True) if len(nd2) else nd1
    except Exception:
        nd = None
    if nd is None:
        # delta 읽기 실패 → 캐시를 버리고 정확한 전량 읽기로 되돌아간다.
        df = load_window(c, day_lo, day_hi, family)
        _wc_write(path, df, day_lo, day_hi, wm0, int(meta_get(c, "mut_seq_last", 0) or 0))
        return df
    if len(nd):
        if "x5_gross" in nd.columns:
            nd = nd[nd.x5_gross.notna()]
        for key, _tp in EXITS:
            if f"{key}_gross" in nd.columns:
                nd[f"{key}_net"] = nd[f"{key}_gross"].astype(float) - nd["cost_pct"].astype(float)
        if len(nd):
            df = pd.concat([bdf, nd], ignore_index=True)
            df = df.drop_duplicates(subset=["symbol", "bar_ts"], keep="last")
        else:
            df = bdf
    else:
        df = bdf
    # 이번 회차 적재가 재작성한 (종목, 구간) 은 캐시에서 먼저 지운다 — DB 에서 삭제된 행이
    # 캐시에 유령으로 남으면 전량 읽기와 값이 갈린다(패리티 R2 실측). delta 에 다시 들어온
    # 행은 방금 DB 에서 읽은 것이므로 남긴다.
    if _WINDOW_MUT and len(df):
        _sym = df.symbol.values
        _bts = df.bar_ts.values
        _mut = np.zeros(len(df), dtype=bool)
        for _mk, (_lo, _hi) in _WINDOW_MUT.items():
            _mut |= (_sym == _mk) & (_bts >= _lo) & (_bts <= _hi)
        if _mut.any():
            _fresh = np.zeros(len(df), dtype=bool)
            if len(nd):
                _keys = set(zip(nd.symbol.values, nd.bar_ts.values))
                _fresh = np.fromiter(((s, b) in _keys for s, b in zip(_sym, _bts)),
                                     dtype=bool, count=len(df))
            _keep = ~_mut | _fresh
            if not _keep.all():
                df = df[_keep].copy()
    if family == "mx":
        df = df[df.micro_ts.notna()].copy()
    # 600행 이상 늘었거나 창이 바뀌었거나 HF 패치가 있을 때만 다시 쓴다.
    #   매 회차 75MB 쓰기는 0.76초 — 3~4회에 한 번으로 줄인다(그 사이 delta 는 인덱스로 0.01초).
    if len(df) - int(base.get("n") or 0) >= 1500 or base.get("_hf_patch"):
        _wc_write(path, df, day_lo, day_hi, wm0, int(meta_get(c, "mut_seq_last", 0) or 0))
    if _dirty:
        try:
            meta_set(c, "cache_hf_dirty", "[]")
            c.commit()
        except Exception:
            pass
    return df


def maturity_snapshot(b, c, end_ts, state_dir=None) -> dict:
    """만기 검증용 스냅숏 — **서로 다른 네 시각을 분리해서** 남긴다.

    · source_max_ts   : 입력(수집기 1분봉) 최신 bar
    · sample_max_bar_ts / sample_max_entry_ts : 표본(=판단) 최신 bar·진입봉
    · mature_cut      : 엔진 만기 게이트(now − 132분)
    · next_mature_eta : 입력 최신 bar 가 게이트를 통과하는 시각(= bar + 132분)
    """
    out = dict(now_ts=int(end_ts), now_kst=now_kst(),
               mature_cut=int(end_ts - MATURE_GATE_MIN * 60),
               gate_min=MATURE_GATE_MIN, hold_min=HOLD, tail_max_min=FWD_TAIL_MAX_MIN)
    src = None
    try:
        bb = ro(BARS_DB)
        try:
            install_deadline(bb, time.monotonic() + 0.8)
            src = bb.execute("select max(last_bar_ts) from market_visit").fetchone()[0]
        finally:
            try:
                install_deadline(bb, None)
            except Exception:
                pass
            bb.close()
    except Exception:
        src = None
    out["source_max_ts"] = int(src) if src else None
    try:
        r = c.execute("select max(bar_ts), max(entry_ts), max(cov120), count(*) from p108_samples").fetchone()
        out["sample_max_bar_ts"] = int(r[0]) if r[0] else None
        out["sample_max_entry_ts"] = int(r[1]) if r[1] else None
        out["samples_total"] = int(r[3] or 0)
    except Exception:
        pass
    smp = out.get("source_max_ts")
    if smp:
        out["source_lag_s"] = int(end_ts - smp)
        out["source_is_mature"] = bool(smp <= out["mature_cut"])
        out["next_mature_eta_ts"] = int(smp + MATURE_GATE_MIN * 60)
        out["next_mature_eta_kst"] = datetime.fromtimestamp(
            out["next_mature_eta_ts"], timezone(timedelta(hours=9))).strftime("%Y-%m-%d %H:%M:%S")
        out["next_mature_in_s"] = int(max(0, out["next_mature_eta_ts"] - end_ts))
    mb = out.get("sample_max_bar_ts")
    if mb:
        out["sample_lag_s"] = int(end_ts - mb)
    return out


def choose_window(c, family: str):
    """최근 MAX_DAYS 일 중 표본이 있는 일자들로 창을 만든다.

    주의: `where market='UP'` 으로 거르면 (market) 단일 인덱스로 141k행을 랜덤 조회해 11초가 걸린다
    (2026-11-29 실측). (day_i, market) 커버링 인덱스만 쓰는 질의로 바꾼다.
    """
    rows = c.execute("select day_i, count(*) from p108_samples group by day_i"
                     " having count(*)>=200 order by day_i desc limit ?",
                     (MAX_DAYS,)).fetchall()
    if not rows:
        return None
    days = sorted([int(r[0]) for r in rows])
    return dict(day_lo=days[0], day_hi=days[-1], days=days)


def window_id_of(family, days, n_rows):
    key = f"{family}|{days[0]}|{days[-1]}|{n_rows // 2500}|{FEATURE_VERSION}|{EXIT_VERSION}"
    return hashlib.sha1(key.encode()).hexdigest()[:12]


def _auc(x, y):
    """Mann-Whitney AUC (y=1 이벤트)."""
    n1 = int(y.sum())
    n0 = len(y) - n1
    if n1 == 0 or n0 == 0:
        return None
    order = np.argsort(x, kind="mergesort")
    xs = x[order]
    ranks = np.empty(len(x), dtype=np.float64)
    ranks[order] = np.arange(1, len(x) + 1)
    # 동점 평균 순위
    _, inv, cnt = np.unique(xs, return_inverse=True, return_counts=True)
    if (cnt > 1).any():
        sums = np.bincount(inv, weights=ranks[order])
        ranks[order] = (sums / cnt)[inv]
    return float((ranks[y == 1].sum() - n1 * (n1 + 1) / 2.0) / (n1 * n0))


def census(df: pd.DataFrame, family: str, window_id: str, quiet=True, event_col=None):
    """사건(120분 안 +5% 도달 — 청산 틀과 같은 지평) vs 대조군에서 **어떤 특징이 어느 문턱에서
    갈라지는가** 를 센다.

    반환: 특징별 최적 문턱 3개(variants). 이 목록만이 후보 생성의 재료가 된다(손으로 고른 기법 없음).
    """
    feats = F1M + (FMX if family == "mx" else []) + FHF
    ev = event_col or CENSUS_EVENT
    if ev not in df.columns or df[ev].isna().all():
        ev = "lab5"
    y = df[ev].fillna(0).values.astype(np.int8)
    n_e = int(y.sum())
    out = []
    if n_e < 20:
        return out
    for f in feats:
        x = df[FCOL[f]].values.astype(np.float64)
        ok = np.isfinite(x)
        if ok.sum() < 100 or y[ok].sum() < 10:
            continue
        xo, yo = x[ok], y[ok]
        auc = _auc(xo, yo)
        if auc is None:
            continue
        me, mc = float(xo[yo == 1].mean()), float(xo[yo == 0].mean())
        direction = ">=" if me >= mc else "<="
        xev = xo[yo == 1] if direction == ">=" else -xo[yo == 1]
        xall = xo if direction == ">=" else -xo
        # 기저율은 **그 피처가 관측된 행 안에서** 센다. 15초 호가 피처(커버 구간만 유효)·바이낸스
        # 선행 피처처럼 결측이 많은 피처를 창 전체 기저율로 나누면 lift 가 0.x%로 흘려져
        # 후보 생성 점수가 0 에 가까워지고, 데이터에 신호가 있어도 영원히 선택되지 않는다.
        n_e_ok = int(yo.sum())
        n_ok = int(len(yo))
        cand = []
        for q in (0.15, 0.30, 0.45, 0.55, 0.70, 0.85):
            thr = float(np.quantile(xev, q))
            m = xall >= thr
            hit_e = int((m & (yo == 1)).sum())
            hit_a = int(m.sum())
            if hit_e < 10 or hit_a < 30:
                continue
            lift = (hit_e / max(n_e_ok, 1)) / max(hit_a / max(n_ok, 1), 1e-9)
            cand.append(dict(thr=(thr if direction == ">=" else -thr), direction=direction,
                             lift=round(lift, 4), event_hit=hit_e, all_hit=hit_a,
                             n_event=n_e_ok, n_control=n_ok - n_e_ok, base=n_e_ok / max(n_ok, 1),
                             score=round(lift * math.sqrt(hit_e), 4), auc=round(auc, 4),
                             mean_event=round(me, 6), mean_control=round(mc, 6)))
        # 문턱이 겹치지 않는 상위 3개를 남긴다
        cand.sort(key=lambda d: -d["score"])
        picked, seen = [], set()
        for cd in cand:
            key = round(cd["thr"], 10)
            if any(abs(key - k) <= abs(k) * 0.02 if k else key == 0 for k in seen):
                continue
            seen.add(key)
            picked.append(cd)
            if len(picked) >= 3:
                break
        if not picked:
            continue
        best = picked[0]
        out.append(dict(feature=f, auc=best["auc"], mean_event=best["mean_event"],
                        mean_control=best["mean_control"], base=best["base"],
                        n_event=best["n_event"], n_control=best["n_control"],
                        n_obs=int(ok.sum()), base_obs=round(int(yo.sum()) / max(len(yo), 1), 4),
                        thr=best["thr"], direction=best["direction"], lift=best["lift"],
                        event_hit=best["event_hit"], all_hit=best["all_hit"],
                        score=best["score"], variants=picked))
    out.sort(key=lambda d: -d["score"])
    return out


# ─────────────────────────────────────────────────────────── 3. 후보 생성
def _cond_key(conds):
    # 문턱은 4유효숫자로 반올림해 id 를 만든다 — 데이터가 조금 늘 때 생기는 '거의 같은' 후보의
    # 중복 시험(다중비교 낭비)을 막는다.
    return "&".join(f"{c['feature']}{c['op']}{float(c['thr']):.4g}" for c in conds)


def _cand_id(family, conds):
    return hashlib.sha1((family + "|" + _cond_key(conds)).encode()).hexdigest()[:16]


def gen_candidates(cen, family, window_id, c, limit=600, hf_atoms=0):
    """센서스 상위 특징의 문턱 변형에서만 후보를 만든다(데이터 우선). 반려 2조건은 3조건으로 확장(beam).

    `limit` 은 **실제로 새로 들어간 후보 수**다. 이미 있는 후보는 세지 않고 계속 열거한다
    (2026-11-29 실측: 시도만 세면 재호출이 매번 같은 앞부분에서 멈춰 큐가 마르지 않는데도 비어 보였다).
    """
    atoms = []
    for x in cen[:18]:
        for v in (x.get("variants") or [x])[:3]:
            atoms.append(dict(feature=x["feature"], op=v["direction"], thr=v["thr"],
                              _score=float(v.get("score") or 0.0),
                              _lift=float(v.get("lift") or 0.0)))
    atoms.sort(key=lambda d: -d["_score"])
    made = 0
    tried = 0

    def put(conds, source, rank):
        nonlocal made
        if _queue_cand(c, _cand_id(family, conds), window_id, family, conds, source, rank):
            made += 1
        return made

    for a in atoms:
        put([a], "census-single", a["_score"])
        if made >= limit:
            break
    top = atoms[:36]
    if hf_atoms:
        # 15초 호가 변화량은 커버 구간(하루 4~5시간)만 관측돼 창 전체 점수가 1분봉 피처보다 낮다.
        # 점수만으로 자르면 "HF 단독 후보"만 생기고 **1분봉 × HF 결합**은 영원히 안 만들어진다.
        have = {a["feature"] for a in top}
        extra = [a for a in atoms if a["feature"] in set(FHF) and a["feature"] not in have][:hf_atoms]
        top = top + extra
    if made < limit:
        for i in range(len(top)):
            for j in range(i + 1, len(top)):
                if top[i]["feature"] == top[j]["feature"]:
                    continue
                put([top[i], top[j]], "census-pair", top[i]["_score"] + top[j]["_score"])
                tried += 1
                if made >= limit or tried > 4000:
                    break
            if made >= limit or tried > 4000:
                break
    t3 = atoms[:20]
    if made < limit and len(t3) >= 3:
        stop = False
        for i in range(len(t3)):
            for j in range(i + 1, len(t3)):
                for k in range(j + 1, len(t3)):
                    if len({t3[i]["feature"], t3[j]["feature"], t3[k]["feature"]}) < 3:
                        continue
                    put([t3[i], t3[j], t3[k]], "census-triple",
                        t3[i]["_score"] + t3[j]["_score"] + t3[k]["_score"])
                    if made >= limit:
                        stop = True
                        break
                if stop:
                    break
            if stop:
                break
    # beam: 반려된 2조건 + 아직 안 쓴 상위 원자
    if made < limit:
        rej = c.execute("select conds_json from p108_trials where family=? and verdict='rejected'"
                        " and window_id=? order by evaluated_at desc limit 30", (family, window_id)).fetchall()
        for (cj,) in rej:
            try:
                base = json.loads(cj)
            except Exception:
                continue
            if len(base) != 2:
                continue
            used = {b["feature"] for b in base}
            for a in atoms:
                if a["feature"] in used:
                    continue
                conds = base + [dict(feature=a["feature"], op=a["op"], thr=a["thr"])]
                put(conds, "beam3", a["_score"])
                break
            if made >= limit:
                break
    c.commit()
    return made


def gen_neighbors(c, cen, family, window_id, limit=16):
    """진화 탐색 — 이 창의 상위 후보의 **문턱 이웃**을 만들어 새 후보로 넣는다.

    왜: 새 표본이 적게 들어오는 회차에도 탐색이 멈추지 않게 한다. 같은 특징의 문턱을
    데이터 분포(센서스 변형 문턱) 사이로 옮기거나 다른 상위 특징으로 바꾼 조합을 평가한다.
    """
    make = 0
    rows = c.execute(
        "select t.cand_id, t.conds_json, t.prec5, t.base5, t.hold_net, t.mean_net, t.n_sel"
        "  from p108_trials t"
        " where t.rowid=(select rowid from p108_trials u where u.cand_id=t.cand_id"
        "                order by u.evaluated_at desc, u.rowid desc limit 1)"
        "   and t.window_id=? and t.family=? and coalesce(t.n_sel,0)>=20"
        " order by (coalesce(t.prec5,0)-coalesce(t.base5,0)) desc, coalesce(t.hold_net, t.mean_net, 0) desc"
        " limit 6", (window_id, family)).fetchall()
    alt = {x["feature"]: x.get("variants") or [] for x in cen[:18]}
    for cand_id, cj, p5, b5, hn, mn, ns in rows:
        try:
            conds = json.loads(cj)
        except Exception:
            continue
        for idx, cd in enumerate(conds):
            vs = alt.get(cd["feature"]) or []
            for v in vs:
                if abs(float(v["thr"]) - float(cd["thr"])) <= 1e-12:
                    continue
                new = [dict(x) for x in conds]
                new[idx] = dict(feature=cd["feature"], op=v["direction"], thr=v["thr"])
                nid = _cand_id(family, new)
                if c.execute("select 1 from p108_candidates where cand_id=?", (nid,)).fetchone():
                    continue
                if c.execute("select 1 from p108_trials where cand_id=? and window_id=?",
                             (nid, window_id)).fetchone():
                    continue
                _queue_cand(c, nid, window_id, family, new, "neighbor", float(v.get("score") or 0))
                make += 1
                if make >= limit:
                    c.commit()
                    return make
    c.commit()
    return make


def _queue_cand(c, cand_id, window_id, family, conds, source, rank=0):
    clean = [{k: v for k, v in d.items() if not k.startswith("_")} for d in conds]
    before = c.total_changes
    c.execute("insert or ignore into p108_candidates(cand_id,window_id,family,conds_json,source,rank,created_at)"
              " values(?,?,?,?,?,?,?)",
              (cand_id, window_id, family, json.dumps(clean, ensure_ascii=False),
               source, float(rank), now_kst()))
    return c.total_changes > before


# ─────────────────────────────────────────────────────────── 4. 평가
def _mask(df, conds):
    m = np.ones(len(df), dtype=bool)
    for cd in conds:
        x = df[FCOL[cd["feature"]]].values.astype(np.float64)
        m &= np.isfinite(x)
        m &= (x >= cd["thr"]) if cd["op"] == ">=" else (x <= cd["thr"])
    return m


def _fifo(idx, day, ts, sym, budget=BUDGET_PER_DAY, cd=COOLDOWN_SEC):
    out, hist, cur, used = [], {}, None, 0
    for i in idx:
        d = day[i]
        if d != cur:
            cur, used = d, 0
        if used >= budget:
            continue
        s = sym[i]
        h = hist.get(s)
        if h is not None and ts[i] - h < cd:
            continue
        hist[s] = ts[i]
        out.append(i)
        used += 1
    return np.array(out, dtype=np.int64)


def _metrics(sel, hit, net, day, lead=None, extra=None):
    if len(sel) == 0:
        return dict(n=0, prec=None, mean_net=None, median=None, win=None,
                    n_days=0, n_days_pos=0, per_day=0.0, lead_med=None, mean_extra=None)
    hh, nn, dd = hit[sel], net[sel], day[sel]
    ud, inv = np.unique(dd, return_inverse=True)
    dm = np.array([nn[inv == k].mean() for k in range(len(ud))])
    lm = float(np.nanmedian(lead[sel])) if lead is not None and np.isfinite(lead[sel]).any() else None
    me = float(np.nanmean(extra[sel])) if extra is not None and np.isfinite(extra[sel]).any() else None
    return dict(n=int(len(sel)), prec=round(float(np.nanmean(hh)), 4),
                mean_net=round(float(np.nanmean(nn)), 4), median=round(float(np.nanmedian(nn)), 4),
                win=round(float((nn > 0).mean()), 4), n_days=int(len(ud)),
                n_days_pos=int((dm > 0).sum()), per_day=round(len(sel) / max(len(ud), 1), 2),
                lead_med=(round(lm, 1) if lm is not None else None),
                mean_extra=(round(me, 4) if me is not None else None))


def _fifo_slots(idx, day, ts, sym, budget=BUDGET_PER_DAY, cd=COOLDOWN_SEC,
                hold_s=HOLD * 60, slots=SLOTS):
    """온라인 FIFO 선택 — 일 10건 예산 · 종목 30분 쿨다운 · **종목당 동시 3슬롯**.

    120분 보유(손절 없음)를 실제 계좌처럼 센다: 같은 종목에 이미 3건이 열려 있으면 새 신호는
    건너뛴다. 슬롯이 없어도 되는 표본(쿨다운 30분 · 120분 보유)에서는 4번째 신호부터 걸린다.
    """
    out, cur, used = [], None, 0
    opens, last_sig = {}, {}
    for i in idx:
        d = day[i]
        if d != cur:
            cur, used = d, 0
            opens, last_sig = {}, {}
        if used >= budget:
            continue
        s = sym[i]
        t = ts[i]
        op = opens.get(s)
        if op:
            op[:] = [e for e in op if e + hold_s > t]      # 청산된 슬롯 반환
            if len(op) >= slots:
                continue
        h = last_sig.get(s)
        if h is not None and t - h < cd:
            continue
        last_sig[s] = t
        opens.setdefault(s, []).append(t)
        out.append(i)
        used += 1
    return np.array(out, dtype=np.int64)


def _binom_p(k, n, p0):
    """단측 정확 이항검정 P(X>=k)."""
    if n <= 0 or k <= 0:
        return 1.0
    if k > n:
        return 0.0
    if not (0 < p0 < 1):
        return 1.0 if p0 >= 1 else 0.0
    mx = max(math.lgamma(n + 1) - math.lgamma(j + 1) - math.lgamma(n - j + 1)
             + j * math.log(p0) + (n - j) * math.log1p(-p0) for j in range(k, n + 1))
    acc = math.fsum(math.exp(math.lgamma(n + 1) - math.lgamma(j + 1) - math.lgamma(n - j + 1)
                             + j * math.log(p0) + (n - j) * math.log1p(-p0) - mx)
                    for j in range(k, n + 1))
    return min(1.0, max(0.0, math.exp(mx) * acc))


def _block_boot(day, net, B=BOOT_B, seed=108):
    """일(day) 블록 부트스트랩 — 거래가 하루에 몰린 상관을 보존한 95% CI."""
    ud, inv = np.unique(day, return_inverse=True)
    if len(ud) < 2 or len(net) < 5:
        return None, None
    sums = np.bincount(inv, weights=net)
    cnts = np.bincount(inv)
    rng = np.random.default_rng(seed)
    k = len(ud)
    # 벡터화 — B(1000) × k(일수) 표본을 한 번에 뽑는다(행 단위 파이썬 루프 대비 30배 이상 빠름).
    idx = rng.integers(0, k, (B, k))
    den = cnts[idx].sum(1)
    means = np.where(den > 0, sums[idx].sum(1) / np.maximum(den, 1), np.nan)
    means = means[np.isfinite(means)]
    if len(means) < 100:
        return None, None
    return float(np.percentile(means, 2.5)), float(np.percentile(means, 97.5))


def _prep(df):
    sym = np.unique(df.symbol.values, return_inverse=True)[1].astype(np.int64)
    day = df.day_i.values.astype(np.int64)
    ts = df.bar_ts.values.astype(np.int64)
    order = np.lexsort((ts, day))
    return sym, day, ts, order


def _episode_stats(day, ts, sym, net, hold_s=HOLD * 60, B=BOOT_B, seed=108):
    """에피소드 단위 95% CI — 같은 종목의 **겹치는 보유**를 1건으로 묶는다.

    왜: 손절 없이 120분을 들고 있으면 같은 급등 구간에서 30분 간격으로 여러 신호가 나온다.
    거래 수로 CI 를 내면 표본이 3~4배로 부풀어 CI 가 좁아지고, 실제로는 한 번의 사건에 건
    돈인데 여러 번 이긴 것처럼 보인다(거짓 양성). 에피소드(겹치는 보유의 사슬) 평균으로
    일(day) 블록 부트스트랩을 돌려 이 착시를 막는다.
    """
    n = len(net)
    if n == 0:
        return dict(n=0, mean=None, ci_lo=None, ci_hi=None, per_ep_day=None)
    order = np.lexsort((ts, sym))
    eid = np.empty(n, dtype=np.int64)
    cur, last_sym, last_end = -1, None, -1
    for i in order:
        if sym[i] != last_sym or ts[i] > last_end:
            cur += 1
            last_sym = sym[i]
            last_end = ts[i] + hold_s
        elif ts[i] + hold_s > last_end:
            last_end = ts[i] + hold_s
        eid[i] = cur
    nep = cur + 1
    cnts = np.bincount(eid, minlength=nep)
    sums = np.bincount(eid, weights=net, minlength=nep)
    em = sums / np.maximum(cnts, 1)
    first = np.zeros(nep, dtype=np.int64)
    seen = np.zeros(nep, dtype=bool)
    for i in order:
        e = int(eid[i])
        if not seen[e]:
            seen[e] = True
            first[e] = day[i]
    lo, hi = _block_boot(first, em, B=B, seed=seed)
    return dict(n=int(nep), mean=round(float(em.mean()), 4), ci_lo=lo, ci_hi=hi,
                per_ep_day=round(nep / max(len(np.unique(first)), 1), 2))


def _spec_eval(df, sel, s_dev, s_oos, day, ts, sym, pop_oos, n_oos, alpha_eff, n_sig,
               hit, net, lead, extra, tp, gross=None):
    """청산 규격 1개를 같은 선택 집합에서 평가한다(선택은 규격과 무관 — FIFO 는 보유 시간만 본다)."""
    met = _metrics(sel, hit, net, day, lead, extra)
    dev = _metrics(s_dev, hit, net, day, lead, extra)
    oos = _metrics(s_oos, hit, net, day, lead, extra)
    base_pop = float(np.nanmean(hit[pop_oos])) if pop_oos.any() else float(np.nanmean(hit))
    ci_lo, ci_hi = _block_boot(day[s_oos], net[s_oos]) if len(s_oos) else (None, None)
    ep = _episode_stats(day[s_oos], ts[s_oos], sym[s_oos], net[s_oos]) if len(s_oos) else \
        dict(n=0, mean=None, ci_lo=None, ci_hi=None, per_ep_day=None)
    # 참고용: 지정가(메이커) 진입·청산 가정의 왕복 수수료 0.10% 만 차감한 순손익(스프레드 0).
    #   승격 게이트는 실측(스프레드+수수료) 기준만 쓴다 — 이 값은 "스프레드가 얼마나 깎는가" 를 보기 위한 기록.
    net_maker = (gross if gross is not None else net) - MAKER_RT_PCT
    oos_maker = (round(float(np.nanmean(net_maker[s_oos])), 4) if len(s_oos) else None)
    pv = (_binom_p(int(round((oos["prec"] or 0) * oos["n"])), oos["n"], max(base_pop, 1e-6))
          if oos["n"] else 1.0)
    prec_ok = (oos["prec"] or 0) >= base_pop + MIN_EDGE_PREC
    verdict, reason = "rejected", None
    if n_sig < MIN_TOTAL_SIG:
        reason = "too_few_signals"
    elif met["n"] < MIN_OOS_SEL:
        reason = "too_few_selected"
    elif dev["n"] < 10:
        reason = "dev_sample_too_small"
    elif oos["n"] < MIN_OOS_SEL:
        reason = "oos_sample_too_small"
    elif n_oos < MIN_OOS_DAYS:
        reason = "oos_days_insufficient"
    elif not prec_ok:
        reason = "precision_not_above_base"
    elif pv >= alpha_eff:
        reason = "multiple_comparison_fail"
    elif ci_lo is None or ci_lo <= 0:
        reason = "net_ci_not_positive"
    elif ep["n"] < MIN_OOS_EP:
        reason = "too_few_episodes"
    elif ep["ci_lo"] is None or ep["ci_lo"] <= 0:
        reason = "episode_ci_not_positive"
    elif dev["mean_net"] is None or dev["mean_net"] <= 0:
        # P2(2026-12-02): 개발구간 평균이 0 이하인 후보는 '검증된 것'이 아니다 —
        # OOS 3일 양수만으로 승격되지 않도록 hold_pending_oos 로 분리한다(자동 승격 차단).
        verdict, reason = "hold_pending_oos", "dev_mean_not_positive"
    else:
        verdict = "promoted"
    if verdict != "promoted" and prec_ok and oos["n"] >= MIN_OOS_SEL \
            and reason in ("net_ci_not_positive", "episode_ci_not_positive", "too_few_episodes") \
            and ((oos["mean_net"] or -9) > 0 or (ep["mean"] or -9) > 0):
        verdict = "watch"
    return dict(tp=tp, met=met, dev=dev, oos=oos, base=round(base_pop, 4), ci_lo=ci_lo, ci_hi=ci_hi,
                ep=ep, p_value=pv, prec_ok=bool(prec_ok), verdict=verdict,
                oos_maker=oos_maker, reason=reason or "passed_all_gates")


def evaluate(c, cand_id, window_id, family, conds, df, prep, data_version, alpha_eff, quiet=True):
    """후보 1건을 창 전체에서 평가한다 — 선택은 온라인 FIFO(일 10건·종목 30분·동시 3슬롯),
    검증은 **시간 순서 마지막 구간(OOS)** 만. 비용은 표본별 실측 스프레드 + 왕복 0.10%.

    청산 규격은 **TP4/120분 · TP5/120분 · TP6/120분 (손절 없음)** 셋을 모두 낸다. 셋 중 하나라도
    모든 게이트(정밀도·이항검정·거래 CI>0·**에피소드 CI>0**)를 넘으면 승격이다. 규격을 결과를
    보고 고르지 않도록 다중비교 보정에 규격 수(3)를 곱해 둔다.
    """
    sym, day, ts, order = prep
    cost = df.cost_pct.values.astype(np.float64)
    lab3 = df.lab3.fillna(0).values.astype(np.int8) if "lab3" in df.columns else np.zeros(len(df), np.int8)
    m = _mask(df, conds)
    n_sig = int(m.sum())
    idx = order[m[order]]
    sel = _fifo_slots(idx, day, ts, sym)
    days = np.unique(day)
    n_oos = max(MIN_OOS_DAYS, int(round(len(days) * OOS_FRAC))) if len(days) >= MIN_OOS_DAYS else len(days)
    if len(days) > 2:
        n_oos = min(n_oos, len(days) - 1)
    oos_list = days[-n_oos:].tolist() if n_oos > 0 else []
    oos_days = set(oos_list)

    def _split(s):
        if len(s) == 0:
            return s, s
        mo = np.array([int(d) in oos_days for d in day[s]])
        return s[~mo], s[mo]

    s_dev, s_oos = _split(sel)
    pop_oos = np.isin(day, list(oos_days))
    lead_key = {"x4": "lead4", "x5": "lead5", "x6": "lead6"}
    c120 = df.c120_pct.values.astype(np.float64) - cost if "c120_pct" in df.columns else None
    per = {}
    for key, tp in EXITS:
        gross = df[f"{key}_gross"].values.astype(np.float64)
        net = gross - cost
        hit = np.where(np.isfinite(gross), (gross >= tp).astype(np.float64), 0.0)
        lead = df[lead_key[key]].values.astype(np.float64) if lead_key[key] in df.columns else None
        per[key] = _spec_eval(df, sel, s_dev, s_oos, day, ts, sym, pop_oos, n_oos, alpha_eff,
                              n_sig, hit, net, lead, c120, tp, gross=gross)
        per[key]["key"] = key
    # 구 청산 틀(TP5/SL3/60분) — 비교 참고용. 게이트에는 쓰지 않는다.
    legacy = None
    if "gross_pct" in df.columns:
        g = df.gross_pct.values.astype(np.float64)
        net_l = df.net_pct.values.astype(np.float64)
        hit_l = np.where(np.isfinite(g), (g >= TP * 100.0).astype(np.float64), 0.0)
        lead_l = df.lead_min.values.astype(np.float64) if "lead_min" in df.columns else None
        legacy = _metrics(sel, hit_l, net_l, day, lead_l)
        oos_l = _metrics(s_oos, hit_l, net_l, day, lead_l)
        legacy["oos"] = oos_l
        legacy["base_pop"] = round(float(np.nanmean(hit_l[pop_oos])), 4) if pop_oos.any() else None
        legacy["ci"] = _block_boot(day[s_oos], net_l[s_oos]) if len(s_oos) else (None, None)
        # 기준선: 같은 창·같은 FIFO(구 틀) 로 ACCEL / ZVOL2.5 — 구 보고와의 연속성용
        F = {k: df[k].values.astype(np.float64) for k in ("f0", "f16", "f8")}
        base = {}
        for bn, bm in (("ACCEL", (F["f0"] >= 0.02) & (F["f0"] >= 2 * F["f16"])),
                       ("ZVOL2.5", (F["f8"] >= 2.5) & (F["f0"] >= 0.01))):
            bi = order[bm[order]]
            bs = _fifo_slots(bi, day, ts, sym)
            _bd, _bo = _split(bs)
            base[bn] = _metrics(_bo, hit_l, net_l, day, lead_l)
        legacy["baselines"] = base
    passed = [k for k, v in per.items() if v["verdict"] == "promoted"]
    held = [k for k, v in per.items() if v["verdict"] == "hold_pending_oos"]
    watched = [k for k, v in per.items() if v["verdict"] == "watch"]
    verdict = ("promoted" if passed else ("hold_pending_oos" if held else ("watch" if watched else "rejected")))
    pool = passed or held or watched or list(per)
    best = max(pool, key=lambda k: (per[k]["ep"]["ci_lo"] if per[k]["ep"]["ci_lo"] is not None else -9,
                                    per[k]["oos"]["mean_net"] if per[k]["oos"]["mean_net"] is not None else -9))
    b = per[best]
    p5 = per[PRIMARY_EXIT]
    prec3 = round(float(lab3[sel].mean()), 4) if len(sel) else None
    trial_id = hashlib.sha1(f"{cand_id}|{window_id}|{data_version}".encode()).hexdigest()[:16]
    rec = dict(cand_id=cand_id, window_id=window_id, family=family, conds=conds,
               data_version=data_version, n_rows=len(df), n_sig=n_sig, n_sel=b["met"]["n"],
               per_day=b["met"]["per_day"], prec3=prec3, prec5=b["met"]["prec"],
               base5=b["base"], mean_net=b["oos"]["mean_net"], median_net=b["oos"]["median"],
               win=b["oos"]["win"], n_days=b["oos"]["n_days"], n_days_pos=b["oos"]["n_days_pos"],
               dev=b["dev"], oos=b["oos"], ci_lo=b["ci_lo"], ci_hi=b["ci_hi"],
               hold_net=(b["oos"]["mean_extra"] if b["oos"]["mean_extra"] is not None else None),
               hold_ci_lo=None, hold_ci_hi=None, lead_med=b["oos"]["lead_med"],
               p_value=b["p_value"], alpha_eff=alpha_eff, verdict=verdict,
               reason=b["reason"], trial_id=trial_id, baselines=(legacy or {}).get("baselines", {}),
               n_oos_days=int(n_oos), oos_start=int(oos_list[0]) if oos_list else None,
               oos_end=int(oos_list[-1]) if oos_list else None,
               spec=best, spec_pass=(",".join(passed) if passed else None),
               ep_mean=b["ep"]["mean"], ep_ci_lo=b["ep"]["ci_lo"], ep_ci_hi=b["ep"]["ci_hi"],
               n_ep=b["ep"]["n"], exit_hold=HOLD, slots=SLOTS,
               specs={k: dict(tp=v["tp"], met=v["met"], dev=v["dev"], oos=v["oos"], base=v["base"],
                              ci_lo=v["ci_lo"], ci_hi=v["ci_hi"], ep=v["ep"], p_value=v["p_value"],
                              prec_ok=v["prec_ok"], verdict=v["verdict"], reason=v["reason"],
                              oos_maker=v.get("oos_maker"))
                      for k, v in per.items()},
               legacy=legacy, primary=dict(spec=PRIMARY_EXIT, met=p5["met"], oos=p5["oos"],
                                           base=p5["base"], ci_lo=p5["ci_lo"], ci_hi=p5["ci_hi"],
                                           ep=p5["ep"], reason=p5["reason"]))
    return rec, sel, s_oos


def store_trial(c, rec, source):
    c.execute("""insert or replace into p108_trials(
      trial_id,cand_id,window_id,family,conds_json,data_version,n_rows,n_sig,n_sel,per_day,
      prec3,prec5,base5,mean_net,median_net,win,n_days,n_days_pos,dev_json,oos_json,
      ci_lo,ci_hi,hold_net,hold_ci_lo,hold_ci_hi,lead_med,oos_start,oos_end,n_oos_days,
      boot_B,p_value,alpha_eff,verdict,reason,source,evaluated_at,
      specs_json,spec,ep_mean,ep_ci_lo,ep_ci_hi,n_ep,spec_pass,exit_hold,slots)
      values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
              (rec["trial_id"], rec["cand_id"], rec["window_id"], rec["family"],
               json.dumps(rec["conds"], ensure_ascii=False), rec["data_version"], rec["n_rows"],
               rec["n_sig"], rec["n_sel"], rec["per_day"], rec["prec3"], rec["prec5"], rec["base5"],
               rec["mean_net"], rec["median_net"], rec["win"], rec["n_days"], rec["n_days_pos"],
               json.dumps(rec["dev"], ensure_ascii=False), json.dumps(rec["oos"], ensure_ascii=False),
               rec["ci_lo"], rec["ci_hi"], rec["hold_net"], rec["hold_ci_lo"], rec["hold_ci_hi"],
               rec["lead_med"], rec["oos_start"], rec["oos_end"], rec["n_oos_days"],
               BOOT_B, rec["p_value"], rec["alpha_eff"],
               rec["verdict"], rec["reason"], source, now_kst(),
               json.dumps(rec.get("specs"), ensure_ascii=False, default=str), rec.get("spec"),
               rec.get("ep_mean"), rec.get("ep_ci_lo"), rec.get("ep_ci_hi"), rec.get("n_ep"),
               rec.get("spec_pass"), rec.get("exit_hold"), rec.get("slots")))


def promote(c, rec):
    """승격 — 같은 후보가 같은 OOS **일 구간**에서 두 번째 판정을 받지 못하게 한다(오염 방지)."""
    if rec.get("verdict") == "hold_pending_oos":
        return False, "hold_pending_oos"
    if rec.get("spec_pass") is None:
        # 청산 규격 중 승격 통과가 없으면(hold 포함) 승격 원장에 쓰지 않는다.
        return False, None
    try:
        hr = c.execute("select status from p108_holds where cand_id=?", (rec["cand_id"],)).fetchone()
        if hr and hr[0] == "hold_pending_oos":
            return False, "hold_registry"
    except sqlite3.OperationalError:
        pass
    oos_start = str(rec.get("oos_start"))
    oos_end = str(rec.get("oos_end"))
    prev = c.execute("select decision from p108_oos_ledger where cand_id=? and oos_start=? and oos_end=?",
                     (rec["cand_id"], oos_start, oos_end)).fetchone()
    if prev:
        return False, "oos_already_judged"
    c.execute("insert into p108_oos_ledger(cand_id,oos_start,oos_end,decision,at) values(?,?,?,?,?)",
              (rec["cand_id"], oos_start, oos_end, rec["verdict"], now_kst()))
    if rec["verdict"] != "promoted":
        return False, None
    c.execute("insert or replace into p108_promotions(cand_id,window_id,family,conds_json,metrics_json,status,promoted_at)"
              " values(?,?,?,?,?,'promoted',?)",
              (rec["cand_id"], rec["window_id"], rec["family"],
               json.dumps(rec["conds"], ensure_ascii=False), json.dumps(rec, ensure_ascii=False, default=str),
               now_kst()))
    return True, None


# ─────────────────────────────────────────────────────────── 5. 연구 큐 연결
def sync_queue(c, ledger_path: Path, state_dir: Path = None, deadline=None):
    """원장(knowledge.db)의 hypotheses 를 평가 루프에 연결한다. 지금 데이터로 못 재는 것은 사유를 남긴다.

    2026-12-01: 원장(279MB) 조회와 `count(distinct market)`(36만행)가 캐시가 식은 회차에 수 초씩
    걸려 회차 꼬리에서 셸 timeout 에 잘렸다(ABRT 스택 실측). 기한을 걸고 바이낸스 집계를 가볍게 바꿨다.
    """
    out = dict(linked=0, blocked=0, items=[])
    if not ledger_path.exists():
        return out
    try:
        k = ro(ledger_path)
        install_deadline(k, deadline)
        rows = k.execute("select hypothesis_id, market, status, spec_json from hypotheses"
                         " where market in ('UP','upbit') order by created_at desc limit 40").fetchall()
        k.close()
    except Exception as exc:
        out["error"] = f"{type(exc).__name__}: {exc}"
        return out
    # 바이낸스 1분봉이 실제로 쌓였는지 — 쌓였으면 P103 큐를 '평가 가능'으로 바꾼다.
    bn = dict(rows=0, markets=0, hours=0.0)
    try:
        bp = Path(state_dir or ".") / "p108_binance.db"
        if bp.exists():
            bc = sqlite3.connect(f"file:{bp}?mode=ro", uri=True, timeout=3)
            install_deadline(bc, deadline)
            # count(distinct market)는 36만행 전수 집계다 — 종목 수는 bn_map(79행)에서 센다.
            r = bc.execute("select count(*), min(ts), max(ts) from bn_bars").fetchone()
            nmk = bc.execute("select count(*) from bn_map where ok=1").fetchone()[0]
            bc.close()
            if r and r[0]:
                bn = dict(rows=int(r[0]), markets=int(nmk or 0),
                          hours=round(((int(r[2]) - int(r[1])) / 3600.0), 1) if r[1] and r[2] else 0.0)
    except Exception:
        pass
    for hid, mkt, st, spec in rows:
        s = spec or ""
        if "바이낸스" in s or "binance" in s.lower():
            if bn["rows"] >= 5000 and bn["hours"] >= 6:
                status = "linked"
                reason = ("평가 재료 있음: 바이낸스 1분봉 %d행·%d종목·%.1f시간 — mx 센서스에 편입"
                          % (bn["rows"], bn["markets"], bn["hours"]))
            else:
                status, reason = "blocked", ("missing_source:binance_1m(수집 %d행·%.1f시간 — 6시간 이상 필요)"
                                             % (bn["rows"], bn["hours"]))
        elif "kind" in s and "avoid_rule" in s:
            status, reason = "linked", "avoid-rule(진입 금지) — 후보 조건으로는 쓰지 않고 필터 검증 대상"
        else:
            status, reason = "linked", "조건 후보로 평가 가능"
        c.execute("insert into p108_queue(hypothesis_id,market,status,reason,detail_json,checked_at)"
                  " values(?,?,?,?,?,?) on conflict(hypothesis_id) do update set"
                  " status=excluded.status, reason=excluded.reason, detail_json=excluded.detail_json,"
                  " checked_at=excluded.checked_at",
                  (hid, mkt, status, reason, s[:4000], now_kst()))
        out["linked" if status == "linked" else "blocked"] += 1
        out["items"].append(dict(hypothesis_id=hid, status=status, reason=reason))
    c.commit()
    return out


# ─────────────────────────────────────────────────────────── 6. 회차
def carryover_candidates(c, wid):
    """새 분석 창으로 넘어갈 때 직전 창의 **watch·승격 후보를 새 창 큐로 옮긴다**.

    후보 ID 는 조건의 해시라 창이 바뀌어도 같다. 소속 창만 새 창으로 바꾸면 다음 회차에
    같은 조건이 새 청산 틀(TP4/5/6 · 120분)로 다시 평가된다 — 틀 교체 전후 비교가 끊기지 않는다.
    """
    rows = c.execute(
        "select cand_id, max(rowid) from p108_trials where verdict in ('watch','promoted')"
        " and rowid in (select max(rowid) from p108_trials where verdict in ('watch','promoted')"
        "               group by cand_id)"
        " and window_id<>? group by cand_id limit 60", (wid,)).fetchall()
    n = 0
    for cid, _rid in rows:
        n += c.execute("update p108_candidates set window_id=?, rank=1e9 where cand_id=? and window_id<>?",
                       (wid, cid, wid)).rowcount
    c.commit()
    return n


def _family_pass(c, family, df, st, deadline, batch, batches, refresh_batch=True, quiet=True, hf_first=0):
    """한 재료 계열(1분봉 m1 / 1분봉+마이크로 mx / 호가 HF hf)에서 센서스 → 후보 → 배치 평가.

    `hf_first` > 0 이면 센서스 상위의 15초 호가 변화량 피처를 후보 생성 앞자리에 끼워 넣는다.
    15초 HF 는 커버 구간(2026-11-29 06:22 이후)만 유효해서 표본 수가 적고, 창 전체 점수로는
    1분봉 피처에 밀려 후보 생성 상위 18위 안에 못 들어올 수 있다 — 그러면 연결이 '장식'이 된다.
    """
    if df is None or len(df) < 500:
        return dict(status="too_few_rows", rows=0)
    days = sorted(int(x) for x in np.unique(df.day_i.values))
    wid = window_id_of(family, days, len(df))
    dv = f"{wid}:{len(df)//50}"
    s1 = time.monotonic()
    cen_key = f"census3:{wid}:{len(df)//2000}"
    wm_key = f"census4:last:{family}"
    cen = None
    cen_note = None
    last = None
    try:
        _raw = meta_get(c, wm_key)
        last = json.loads(_raw) if _raw else None
    except Exception:
        last = None
    # (1) 워터마크 증분 캐시 — 같은 창에서 표본이 CENSUS_MIN_ROWS 미만으로 늘었고 30분이 안 지났으면
    #     직전 센서스를 그대로 쓴다. 표본이 매 회차 100~300행 늘어도 센서스 값을 바꾸는 변화는
    #     작다(문턱 3개·상위 18개만 쓰인다). 새 표본이 600행 이상 늘면 다시 센다.
    try:
        if last and last.get("window") == wid and last.get("cen"):
            _age = time.time() - float(last.get("at") or 0)
            _drift = int(len(df)) - int(last.get("rows") or 0)
            if _drift < CENSUS_MIN_ROWS and _age < CENSUS_MAX_AGE_S:
                cen = last["cen"]
                cen_note = "reuse_wm(drift=%d,age=%ds)" % (_drift, int(_age))
    except Exception:
        pass
    # (2) 같은 표본 수 버킷의 종전 캐시(정확히 같은 크기 구간).
    if not cen:
        try:
            if meta_get(c, cen_key):
                cen = json.loads(meta_get(c, cen_key))
                cen_note = "reuse_bucket"
        except Exception:
            cen = None
    if not cen:
        _tleft = (deadline - time.monotonic()) if deadline is not None else 99.0
        if last and last.get("cen") and _tleft < 1.2:
            # 예산이 바닥이면 센서스를 새로 세지 않고 직전 값을 쓴다(있는 후보를 평가하는 게 우선).
            cen = last["cen"]
            cen_note = "stale_low_budget(left=%.2fs)" % _tleft
        else:
            cen = census(df, family, wid)
            cen_note = "refresh"
            try:
                meta_set(c, wm_key, json.dumps(dict(window=wid, rows=int(len(df)),
                                                    at=time.time(), cen=cen), ensure_ascii=False))
            except Exception:
                pass
            meta_set(c, cen_key, json.dumps(cen, ensure_ascii=False))
            try:
                c.execute("delete from p108_census where window_id=? and family=?", (wid, family))
                c.executemany(
                    "insert or replace into p108_census(window_id,family,feature,n_event,n_control,"
                    "mean_event,mean_control,auc,thr,direction,lift,event_hit,all_hit,score,created_at)"
                    " values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    [(wid, family, x["feature"], x.get("n_event"), x.get("n_control"),
                      x.get("mean_event"), x.get("mean_control"), x.get("auc"), x.get("thr"),
                      x.get("direction"), x.get("lift"), x.get("event_hit"), x.get("all_hit"),
                      x.get("score"), now_kst()) for x in cen])
            except Exception:
                pass
            c.commit()
    cen_gen = cen
    if hf_first:
        head = [x for x in cen if x.get("feature") in FHF][:hf_first]
        if head:
            cen_gen = head + [x for x in cen if x not in head]
    out = dict(status="ok", window=wid, rows=int(len(df)), days=len(days), data_version=dv,
               features=len(cen), census_sec=round(time.monotonic() - s1, 2),
               census_note=cen_note,
               events5=int(df.lab5.fillna(0).sum()) if "lab5" in df else 0,
               events3=int(df.lab3.fillna(0).sum()) if "lab3" in df else 0,
               events5_120=int(df.lab5_120.fillna(0).sum()) if "lab5_120" in df else 0,
               micro_rows=int(df.micro_ts.notna().sum()) if "micro_ts" in df else 0,
               hf_rows=int((df.hf_ts.fillna(0) > 0).sum()) if "hf_ts" in df else 0,
               hf_top=[{k: x.get(k) for k in ("feature", "auc", "thr", "direction", "lift", "event_hit")}
                       for x in cen if x.get("feature") in FHF][:5],
               top=[{k: x.get(k) for k in ("feature", "auc", "thr", "direction", "lift", "event_hit")}
                    for x in cen[:6]],
               tested_new=0, tested_refresh=0, watch=0, promoted=0, rejected=0)
    if not c.execute("select 1 from p108_candidates where window_id=? limit 1", (wid,)).fetchone():
        # 새 창으로 넘어가면 직전 창의 watch/승격 후보를 먼저 옮겨 온다(청산 틀 교체 전후 비교).
        out["carryover"] = carryover_candidates(c, wid)
        gen_candidates(cen_gen, family, wid, c)
    n_cands = int(c.execute("select count(distinct cand_id) from p108_trials where window_id=?",
                            (wid,)).fetchone()[0])
    # 청산 규격 3개를 모두 시험하므로 다중비교 보정에 규격 수를 곱한다(사전 등록).
    alpha_eff = ALPHA / max(40, (n_cands + batch * batches) * len(EXITS))
    prep = _prep(df)

    def _left():
        return c.execute("select count(*) from p108_candidates cc where cc.window_id=? and cc.family=?"
                         " and not exists (select 1 from p108_trials t where t.cand_id=cc.cand_id"
                         " and t.window_id=?)", (wid, family, wid)).fetchone()[0]

    def _run_batch(refresh=False, limit=None, hf_slots=0):
        limit = limit or batch
        done = 0
        if refresh:
            rows = c.execute(
                "select t.cand_id, t.conds_json from p108_trials t"
                " where t.rowid=(select rowid from p108_trials u where u.cand_id=t.cand_id"
                "               order by u.evaluated_at desc, u.rowid desc limit 1)"
                "   and t.window_id=? and t.family=? and t.verdict in ('watch','rejected')"
                "   and not exists (select 1 from p108_trials v where v.cand_id=t.cand_id and v.data_version=?)"
                " order by case t.verdict when 'watch' then 0 else 1 end,"
                "          (t.mean_net is null), coalesce(t.hold_net, t.mean_net, 0) desc limit ?",
                (wid, family, dv, limit)).fetchall()
        else:
            rows = c.execute(
                "select cc.cand_id, cc.conds_json from p108_candidates cc where cc.window_id=? and cc.family=?"
                " and not exists (select 1 from p108_trials t where t.cand_id=cc.cand_id and t.window_id=?)"
                " order by cc.rank desc, cc.created_at limit ?", (wid, family, wid, limit)).fetchall()
            if hf_slots:
                hr = c.execute(
                    "select cc.cand_id, cc.conds_json from p108_candidates cc where cc.window_id=? and cc.family=?"
                    " and cc.conds_json like '%\"hf_%'"
                    " and not exists (select 1 from p108_trials t where t.cand_id=cc.cand_id and t.window_id=?)"
                    " order by cc.rank desc, cc.created_at limit ?", (wid, family, wid, hf_slots)).fetchall()
                if hr:
                    have = {x[0] for x in hr}
                    rows = hr + [x for x in rows if x[0] not in have][:max(0, limit - len(hr))]
        for cand_id, cj in rows:
            if time.monotonic() > deadline - 1.0:
                break
            try:
                conds = json.loads(cj)
            except Exception:
                continue
            rec, sel, oos_sel = evaluate(c, cand_id, wid, family, conds, df, prep, dv, alpha_eff)
            store_trial(c, rec, "p108_refresh" if refresh else "p108_new")
            c.commit()
            st["tested"] += 1
            st["tested_refresh" if refresh else "tested_new"] += 1
            out["tested_refresh" if refresh else "tested_new"] += 1
            if rec["verdict"] == "promoted":
                ok, why = promote(c, rec)
                if ok:
                    st["promoted"] += 1
                    out["promoted"] += 1
                    out.setdefault("promotions", []).append(
                        dict(cand_id=cand_id, spec=rec.get("spec"), ep_ci_lo=rec.get("ep_ci_lo"),
                             mean_net=rec.get("mean_net")))
                elif why:
                    st.setdefault("promote_blocked", []).append(why)
            elif rec["verdict"] == "hold_pending_oos":
                st["hold"] = st.get("hold", 0) + 1
                out["hold"] = out.get("hold", 0) + 1
                out.setdefault("holds", []).append(
                    dict(cand_id=cand_id, spec=rec.get("spec"), reason=rec.get("reason"),
                         dev_mean=(rec.get("dev") or {}).get("mean_net"),
                         oos_mean=rec.get("mean_net")))
            elif rec["verdict"] == "watch":
                st["watch"] += 1
                out["watch"] += 1
                out.setdefault("watches", []).append(
                    dict(cand_id=cand_id, spec=rec.get("spec"), ep_ci_lo=rec.get("ep_ci_lo"),
                         mean_net=rec.get("mean_net"), reason=rec.get("reason")))
            else:
                st["rejected"] += 1
                out["rejected"] += 1
            for _k, _v in (rec.get("specs") or {}).items():
                ex = out.setdefault("exits", {}).setdefault(_k, dict(tested=0, promoted=0, watch=0,
                                                                    net_sum=0.0, ep_lo_best=None))
                ex["tested"] += 1
                if _v.get("verdict") == "promoted":
                    ex["promoted"] += 1
                elif _v.get("verdict") == "watch":
                    ex["watch"] += 1
                mn = (_v.get("oos") or {}).get("mean_net")
                if mn is not None:
                    ex["net_sum"] = round(ex["net_sum"] + mn, 4)
                el = (_v.get("ep") or {}).get("ci_lo")
                if el is not None and (ex["ep_lo_best"] is None or el > ex["ep_lo_best"]):
                    ex["ep_lo_best"] = el
            done += 1
        c.commit()
        return done

    nA = nB = 0
    for _b in range(max(1, batches)):
        if _left() < batch:
            # 이 창의 후보 공간(상위 원자의 single/pair/triple)을 **한 번에** 채운다.
            #   gen_candidates 는 결정적 열거라 limit 이 작으면 매번 같은 앞부분만 재시도해
            #   큐가 영영 비어 보인다(2026-11-29 실측).
            gen_candidates(cen_gen, family, wid, c, limit=600, hf_atoms=4 if hf_first else 0)
        if _left() < batch:
            gen_neighbors(c, cen_gen, family, wid, limit=batch * 2)
        nA += _run_batch(refresh=False, hf_slots=hf_first)
        if time.monotonic() > deadline - 1.5:
            break
    if refresh_batch and time.monotonic() < deadline - 1.5:
        # 같은 데이터 버전에서 재평가를 반복하지 않는다(증분 재평가는 새 표본이 쌓였을 때만).
        key = f"last_refresh_dv:{family}"
        last_dv = meta_get(c, key)
        if last_dv != dv:
            nB = _run_batch(refresh=True)
            meta_set(c, key, dv)
            c.commit()
    out["tested"] = nA + nB
    out["queue_left"] = _left()
    return out


def _round_quality(stats, src, hsnap, fb, n) -> None:
    """이번 회차 **새 표본**의 품질 카운터를 적재 통계에 누적한다(질의 0회).

    `p108/1.3.0`(2026-12-02 #28584 3항): 매 회차 `신규 표본 · HF 결합률 · 실측 비용 적용률`을
    남기기 위해, 적재 루프가 이미 가진 값에서 센다.
    """
    if not n:
        return
    stats["new_measured"] = int(stats.get("new_measured", 0)) + int(src == "measured")
    stats["new_hf"] = int(stats.get("new_hf", 0)) + int(hsnap > 0)
    stats["new_no_receipt"] = int(stats.get("new_no_receipt", 0)) + int(bool(fb))


def _streak_update(c, st) -> None:
    """적재 0행·시험 0건 **연속 회차**를 세고, 3회부터 자동 복구를 걸어 둔다.

    복구는 새 예약 슬롯 없이 이 엔진 안에서만 한다:
      · 적재 0행 3회 → `full_cursor` 를 비우고 `last_full_load=0` 으로 만들어 다음 회차가 전 구간을 훑게 한다.
        (2026-12-02 실측: 적재 정지의 실제 원인이 "같은 6시간 창만 읽기" 였다.)
      · 시험 0건 3회 → 창 센서스·재평가 서명을 지워 후보 생성·재평가를 강제한다.
    6회가 넘으면 `p108_alerts.jsonl` 에 경보를 남긴다(사람이 보는 곳은 04시 보고·감사 아카이브).
    """
    ing = st.get("ingest") or {}
    new = int(ing.get("new") or 0)
    budget_stop = bool(ing.get("budget_stop") or ing.get("budget_hit"))
    tested = int(st.get("tested") or 0)
    try:
        zs = int(meta_get(c, "zero_new_streak", 0) or 0)
        ts_ = int(meta_get(c, "zero_test_streak", 0) or 0)
    except Exception:
        zs = ts_ = 0
    zs = 0 if (new > 0 or budget_stop) else zs + 1
    # 예산에 잘린 회차는 "엔진 정체"가 아니다 — 캐시를 지우는 복구 대상에서는 뺀다(2026-12-02 20:04 실측).
    #   다만 "예산에 계속 먹혀 시험이 0건"도 연구 정체다. 그건 따로 세어 6회에 **경보만** 낸다
    #   (engine 고장과 시간 배분 문제를 구분한다 — 지금 창 123k행에서 m1_pass 가 3.5초만 받는 실측).
    ts_ = 0 if (tested > 0 or budget_stop) else ts_ + 1
    ztb = int(meta_get(c, "zero_test_budget_streak", 0) or 0)
    ztb = ztb + 1 if (tested == 0 and budget_stop) else 0
    meta_set(c, "zero_new_streak", str(zs))
    meta_set(c, "zero_test_streak", str(ts_))
    meta_set(c, "zero_test_budget_streak", str(ztb))
    st["streaks"] = dict(zero_new=zs, zero_test=ts_, zero_test_budget=ztb, budget_stop=budget_stop)
    rec = []
    if zs == 3:
        try:
            meta_set(c, "last_full_load", "0")
            meta_set(c, "full_cursor", "")
            rec.append("full_scan_armed")
        except Exception:
            pass
    if ts_ == 3:
        try:
            for k in ("census3", "last_refresh_dv"):
                for (key,) in c.execute("select key from p108_meta where key like ?", (k + "%",)).fetchall():
                    c.execute("delete from p108_meta where key=?", (key,))
            rec.append("census_refresh_armed")
        except Exception:
            pass
    if rec:
        st["stagnation"] = dict(detected_at=now_kst(), zero_new_streak=zs, zero_test_streak=ts_,
                                recovery=rec)
    if zs >= 6 or ts_ >= 6 or ztb >= 6:
        alert = "ingest_zero" if zs >= 6 else ("tested_zero" if ts_ >= 6 else "tested_zero_budget")
        st["stagnation"] = dict(detected_at=now_kst(), zero_new_streak=zs, zero_test_streak=ts_,
                                zero_test_budget_streak=ztb, recovery=rec, alert=alert)
    try:
        c.commit()
    except Exception:
        pass


def _append_jsonl(path: Path, obj, fsync: bool = True) -> None:
    """꼬리 jsonl 추가 — 중간에 잘린 마지막 줄이 다음 줄과 **붙지 않게** 한다.

    이전 실행이 쓰다 죽어 파일이 `\n` 없이 끝났다면 먼저 줄바꿈을 쓰고, 새 레코드를 쓴 뒤
    flush+fsync 한다. 실패해도 회차를 죽이지 않는다.
    """
    try:
        need_nl = False
        try:
            if path.exists() and path.stat().st_size:
                with open(path, "rb") as f:
                    f.seek(-1, os.SEEK_END)
                    need_nl = f.read(1) != b"\n"
        except Exception:
            need_nl = False
        with open(path, "a", encoding="utf-8") as f:
            if need_nl:
                f.write("\n")
            f.write(json.dumps(obj, ensure_ascii=False, default=str) + "\n")
            f.flush()
            if fsync:
                os.fsync(f.fileno())
    except Exception:
        pass


def _atomic_write_json(path: Path, obj, indent=1) -> None:
    """tmp → flush+fsync → os.replace → dir fsync. 실패하면 기존 파일을 보존한다."""
    tmp = str(path) + ".%d.tmp" % os.getpid()
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(obj, f, ensure_ascii=False, indent=indent, default=str)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, str(path))
        _fsync_dir(path.parent)
    except Exception:
        try:
            if os.path.exists(tmp):
                os.unlink(tmp)
        except Exception:
            pass


def _round_metrics_write(state: Path, c, st) -> None:
    """매 회차 지표를 `p108_round_metrics.json`(공개 상태) + `.jsonl`(원장)에 남긴다.

    적재 건수·HF 결합률·실측 비용 적용률은 이번 회차 값과 누적(1시간 캐시)을 함께 둔다.
    `scheduled-actions/*/state/*.json` 은 감사 아카이브가 그대로 게시하므로 이 파일이 곧 공개 기록이다.
    """
    ing = st.get("ingest") or {}
    new = int(ing.get("new") or 0)
    nm = int(ing.get("new_measured") or 0)
    nh = int(ing.get("new_hf") or 0)
    now = datetime.now(timezone(timedelta(hours=9)))
    ent = dict(at=now.strftime("%Y-%m-%d %H:%M:%S"), engine=ENGINE_VERSION,
               window=(st.get("window") or {}).get("id"), tested=int(st.get("tested") or 0),
               promoted=int(st.get("promoted") or 0),
               new=new, new_hf=nh, new_measured=nm,
               hf_join_rate_new=(round(nh / new, 4) if new else None),
               cost_measured_rate_new=(round(nm / new, 4) if new else None),
               hf_join_rate_attach=(round(float((st.get("hf_attach") or {}).get("attached") or 0)
                                          / max(int((st.get("hf_attach") or {}).get("null_rows") or 0), 1), 4)
                                    if (st.get("hf_attach") or {}).get("null_rows") else None),
               streaks=st.get("streaks"), stagnation=st.get("stagnation"),
               note=st.get("note"), error=st.get("error"))
    path_j = state / "p108_round_metrics.jsonl"
    try:
        _append_jsonl(path_j, ent)
    except Exception:
        return
    # 최근 24시간 집계 — 파일 꼬리만 읽는다(전체를 다시 쓰지 않는다).
    try:
        lines = path_j.read_text(encoding="utf-8").splitlines()[-240:]
    except Exception:
        lines = []
    rows = []
    for ln in lines:
        try:
            rows.append(json.loads(ln))
        except Exception:
            pass
    cut = (now - timedelta(hours=24)).strftime("%Y-%m-%d %H:%M:%S")
    last24 = [r for r in rows if str(r.get("at", "")) >= cut]
    today = [r for r in last24 if str(r.get("at", "")).startswith(now.strftime("%Y-%m-%d"))]

    def _agg(rs):
        n_new = sum(int(r.get("new") or 0) for r in rs)
        n_hf = sum(int(r.get("new_hf") or 0) for r in rs)
        n_m = sum(int(r.get("new_measured") or 0) for r in rs)
        return dict(rounds=len(rs), new=n_new, new_hf=n_hf, new_measured=n_m,
                    hf_join_rate=(round(n_hf / n_new, 4) if n_new else None),
                    cost_measured_rate=(round(n_m / n_new, 4) if n_new else None),
                    zero_new_rounds=sum(1 for r in rs if int(r.get("new") or 0) == 0),
                    zero_test_rounds=sum(1 for r in rs if int(r.get("tested") or 0) == 0),
                    tested=sum(int(r.get("tested") or 0) for r in rs),
                    promoted=sum(int(r.get("promoted") or 0) for r in rs))

    # 누적(원장 전체) — 1시간에 한 번만 센다(full scan 16만행).
    cum = None
    try:
        at = float(meta_get(c, "rates_cum_at", 0) or 0)
        cached = meta_get(c, "rates_cum")
        if cached and (time.time() - at) < 3600:
            cum = json.loads(cached)
        else:
            install_deadline(c, time.monotonic() + 0.9)
            r = c.execute("select count(*), sum(micro_ts is not null), sum(hf_ts>0),"
                          " sum(case when cost_src='measured' then 1 else 0 end) from p108_samples").fetchone()
            cum = dict(rows=int(r[0] or 0), micro=int(r[1] or 0), hf=int(r[2] or 0), measured=int(r[3] or 0),
                       hf_join_rate=round((r[2] or 0) / max(r[0] or 1, 1), 4),
                       cost_measured_rate=round((r[3] or 0) / max(r[0] or 1, 1), 4),
                       micro_rate=round((r[1] or 0) / max(r[0] or 1, 1), 4))
            meta_set(c, "rates_cum", json.dumps(cum))
            meta_set(c, "rates_cum_at", time.time())
    except Exception:
        install_deadline(c, None)
    finally:
        install_deadline(c, None)
    doc = dict(schema="p108_round_metrics/1.0.0", generated_at=now.strftime("%Y-%m-%d %H:%M:%S"),
               engine=ENGINE_VERSION, latest=ent, last24h=_agg(last24), today=_agg(today),
               cumulative=cum,
               definition=dict(new="이번 회차 새로 적재된 라벨 확정 표본 수",
                               hf_join_rate_new="이번 회차 새 표본 중 15초 호가 스냅숏이 붙은 비율",
                               cost_measured_rate_new="이번 회차 새 표본 중 실측 스프레드 비용을 쓴 비율",
                               hf_join_rate_attach="이번 회차 HF 부착 대상(NULL) 중 실제로 붙인 비율"))
    _atomic_write_json(state / "p108_round_metrics.json", doc)
    # 경보는 별도 파일(공개 아카이브에 그대로 게시된다). 같은 사유가 6시간 안에 겹치지 않게 한다.
    stg = st.get("stagnation") or {}
    if stg.get("alert"):
        try:
            path_a = state / "p108_alerts.jsonl"
            last = ""
            if path_a.exists():
                tail = path_a.read_text(encoding="utf-8").splitlines()[-1:]
                last = tail[0] if tail else ""
            dup = False
            if last:
                try:
                    d = json.loads(last)
                    naive_now = now.replace(tzinfo=None)      # 파싱값은 naive 다(aware-naive 는 TypeError)
                    dup = (d.get("alert") == stg.get("alert") and
                           (naive_now - datetime.strptime(d.get("at", "1970-01-01 00:00:00"),
                                                          "%Y-%m-%d %H:%M:%S")).total_seconds() < 6 * 3600)
                except Exception:
                    dup = False
            if not dup:
                _append_jsonl(path_a, dict(at=now.strftime("%Y-%m-%d %H:%M:%S"), **stg,
                                           new=new, tested=ent["tested"], window=ent["window"]))
        except Exception:
            pass


def _lineage_write(state: Path, c, st) -> None:
    """#28582 9항 — 새 공식·기존 공식 개선·독립 검증·다음 연구 방향을 **자동으로 연결**한다.

    매 회차 원장(승격·보류·시험)을 읽어 `p108_lineage.json` 한 장으로 묶는다(질의 3회, 0.05초).
    04시 종합 보고와 감사 아카이브가 이 파일 하나로 "무엇이 새로 발견되고 무엇이 뒤집혔는가"를 본다.
    """
    out = dict(schema="p108_lineage/1.0.0", at=now_kst(), engine=ENGINE_VERSION, promotions=[],
               holds=[], recent_trials=[], next_direction=[], sources=[])
    try:
        for cid, cj, mj, at in c.execute(
                "select cand_id, conds_json, metrics_json, promoted_at from p108_promotions"
                " order by promoted_at desc limit 12"):
            m = json.loads(mj or "{}")
            out["promotions"].append(dict(cand_id=cid, promoted_at=at, conds=json.loads(cj),
                                          spec=m.get("spec"), oos_net=m.get("mean_net"),
                                          oos_days=[m.get("oos_start"), m.get("oos_end")],
                                          ep_ci_lo=m.get("ep_ci_lo")))
        for cid, spec, cj, dm, om, reason, reg in c.execute(
                "select cand_id, spec, conds_json, dev_mean_net, oos_mean_net, reason, registered_at"
                " from p108_holds where status='hold_pending_oos' order by registered_at desc limit 12"):
            out["holds"].append(dict(cand_id=cid, spec=spec, conds=json.loads(cj), dev_net=dm,
                                     oos_net=om, reason=reason, registered_at=reg))
        for row in c.execute("select cand_id, verdict, reason, mean_net, ep_ci_lo, evaluated_at"
                             " from p108_trials where verdict in ('promoted','hold_pending_oos','watch')"
                             " order by evaluated_at desc limit 8"):
            out["recent_trials"].append(dict(cand_id=row[0], verdict=row[1], reason=row[2],
                                             mean_net=row[3], ep_ci_lo=row[4], at=row[5]))
    except Exception as exc:
        out["error"] = f"{type(exc).__name__}: {exc}"
    # 다음 방향은 지금 상태에서 기계적으로 정한다(사람/AI 판단 아님).
    try:
        n_p = len(out["promotions"])
        n_h = len(out["holds"])
        w = st.get("window") or {}
        if n_p:
            out["next_direction"].append(
                "승격 공식 %d건을 최신 표본에서 재검증한다(independent future): research/p108_focus_20261202.py" % n_p)
        if n_h:
            out["next_direction"].append(
                "hold_pending_oos %d건은 DEV 비용 기준(추정 0.60 vs 실측)을 통일해 재판정한다" % n_h)
        if (st.get("ingest") or {}).get("new", 0) == 0 and not (st.get("ingest") or {}).get("budget_hit"):
            out["next_direction"].append("적재 0행 — 전 구간 훑기/수집기 지연을 우선 확인한다")
        if w.get("days", 0) and w.get("days", 0) < 6:
            out["next_direction"].append("분석 창이 %d일로 얇다 — 표본이 쌓이는 대로 같은 창을 다시 판정한다" % w["days"])
        out["sources"].append("state/p108_engine.db")
        if (state / "p108_round_metrics.json").exists():
            out["sources"].append("state/p108_round_metrics.json")
    except Exception:
        pass
    _atomic_write_json(state / "p108_lineage.json", out)


def run_round(c, budget, batch, batches, rebuild_days, quiet=False, rebuild=False, feed_json=None,
              hard_end=None, ingest_only=False):
    """한 회차. `hard_end`(monotonic)까지 **반드시** 끝내고 JSON 을 낸다(셸 timeout 보다 먼저).

    단계 우선순위(2026-12-01 수리 · 2026-12-02 P108 적재 정지 재수리)
      ① 마이크로 적재(표본에 m피처를 넣는 유일한 경로) — 짧은 상한
      ② 표본 적재(새 데이터)  ← **항상 첫 번째 본작업. 여기서 0행이면 연구가 멈춘다**
      ②-b 새 표본이 필요로 하는 15초 호가만 종목·구간 한정으로 읽어 붙인다(0.05~0.3초)
      ③ 분석 창 적재 + 1분봉 계열 평가  ← 연구 성과의 본체
      ④ 보강(바이낸스·오래된 HF NULL 소급) — 남는 시간에만. 기한을 넘기면 다음 회차에 잇는다
      ⑤ mx/hf 계열 평가(이미 쌓인 피처로 돈다), 정리·큐

    2026-12-02 실측: 종전에는 `hf_index` 가 15초 호가 색인을 6시간 창 전 테이블 스캔으로 먼저 읽어
    (9.7~16.2초) 적재의 `t_start+7` 마감을 이미 지나게 했고, 적재가 `bars.empty`·`new=0` 으로
    끝났다(12-01 23:32~12-02 17:26 표본 0행). 지금은 적재가 먼저고, HF 는 적재가 끝난 뒤
    필요한 종목·시각만 읽는다. 그래서 HF 가 느린 회차에도 표본은 쌓이고 평가가 돈다.
    """
    t_start = time.monotonic()
    if hard_end is None:
        hard_end = T0 + budget + 1.0
    # 2026-12-05: 4.5 → 6.5. 콜드 첫 사이클(워터마크 없는 종목의 10일치 읽기)이 적재를 길게 쓰면
    #   창 적재(123k행, 콜드 4~5초)와 평가가 밀려 watchdog 으로 끝났다(실측 16:46·17:0x).
    EVAL_RESERVE = 6.5          # 창 적재 + 최소 1배치를 남기는 하한
    deadline = hard_end - 0.6   # family pass 용 마감

    def _left():
        return hard_end - time.monotonic()

    st = dict(ok=False, engine=ENGINE_VERSION,
              budget_plan=dict(eval_floor_s=EVAL_FLOOR_S, eval_reserve_s=EVAL_RESERVE,
                               reinforce_cap_s=REINFORCE_CAP_S, tail_cap_s=TAIL_CAP_S,
                               census_min_rows=CENSUS_MIN_ROWS, window_cache=WINDOW_CACHE_VERSION),
              exit=dict(version=EXIT_VERSION, hold=HOLD, slots=SLOTS,
                                                        specs=[k for k, _ in EXITS], primary=PRIMARY_EXIT,
                                                        stop=None, gap_max_min=GAP_MAX_MIN,
                                                        look_span_max_min=LOOK_SPAN_MAX_MIN,
                                                        fwd_cov_min=FWD_COV_MIN),
              at=now_kst(), steps=[], tested=0, tested_new=0,
              tested_refresh=0, promoted=0, watch=0, rejected=0, hold=0, budget=budget, families={})
    micro = None
    bnf = None
    ph = {}
    st["phases"] = ph
    st["hard_end_left_s"] = round(_left(), 2)
    # ① 마이크로 — 새 표본에 m0..m11 을 붙이는 유일한 경로다. 기한이 모자라면 이번 회차는 건너뛴다.
    #   2026-12-02: 적재가 볼 구간(보통 6시간, 전 구간 훑기 회차는 `days`일)만 읽는다. 전체 28MB 는
    #   콜드에서 기한을 넘겨 `None` 이 됐고, 그 회차 표본은 전부 `cost_src=fallback`(0.50%) 이 됐다.
    _tp = time.monotonic()
    try:
        if _left() > 2.6:
            # 2-lane: micro 는 latest 창(6시간)만 미리 읽는다. backfill 은 자기 청크 구간만 따로 읽는다
            #   (전체 28MB·579k행을 매 회차 읽으면 예산을 다 쓴다).
            _full_ld = False
            _since = time.time() - 4 * 3600 - 3600
            micro = load_micro_frame(deadline=min(time.monotonic() + 1.2,
                                                 hard_end - EVAL_FLOOR_S - 0.5),
                                     since_ts=_since)
            st["micro"] = dict(rows=(0 if micro is None else int(len(micro))),
                               markets=(0 if micro is None else int(micro.market.nunique())),
                               last_ts=(None if micro is None or micro.empty else int(micro.ts.max())),
                               since_h=round((time.time() - _since) / 3600.0, 1),
                               full=bool(_full_ld))
        else:
            st["micro"] = dict(skipped="budget")
    except Exception as exc:
        st["micro"] = dict(error=f"{type(exc).__name__}: {exc}")
    ph["micro"] = round(time.monotonic() - _tp, 2)
    _PROGRESS.update(micro=st.get("micro"), phases=ph)
    # ①-b (2026-12-02 수리) 15초 호가 색인을 **적재보다 먼저 읽지 않는다**.
    #   종전에는 `hf_index`(6시간 창 전 테이블 스캔: 928,382행·68MB, 캐시가 식으면 9.7~16.2초)가
    #   먼저 돌고, 적재는 `t_start + budget*0.5`(=7초) 마감을 이미 지나 `bars.empty` 로 끝났다.
    #   → 12-01 23:32 ~ 12-02 17:26 신규 표본 **0행**(회차는 계속 돌며 같은 10일 창만 재평가).
    #   지금은 적재가 먼저 끝나고, 새 표본이 실제로 필요로 하는 종목·시각만 읽어 붙인다(②-b).
    ph["hf_index"] = 0.0
    _tp = time.monotonic()
    # ② 표본 적재(수신 시각 기준 · look-ahead 없음)
    #   예산 마감은 **적재를 시작한 시점**부터 센다. 종전 `t_start + budget*0.5` 는 앞 단계가
    #   조금만 늦어도 이미 과거여서, 읽기 루프가 첫 종목도 못 읽고 0행으로 끝났다(12-02 실측).
    #   상한은 하드 마감(평가 몫 EVAL_RESERVE 를 남김)과 `budget*0.45` 중 짧은 쪽.
    s0 = time.monotonic()
    # 2026-12-05: 0.45 → 0.30. 콜드 첫 사이클에서 적재가 6.3초를 다 쓰면 창 적재(4.5초)+평가가
    #   들어갈 자리가 없어 회차마다 watchdog/무평가로 끝났다. 적재를 4.2초로 줄여 평가를 보장한다.
    ing_end = min(hard_end - EVAL_RESERVE, s0 + max(2.2, budget * 0.30))
    try:
        ing = build_samples(c, BARS_DB, micro, rebuild_days, rebuild=rebuild,
                            budget_end=ing_end, quiet=quiet, bnf=None, hfidx=None, hard_end=hard_end)
    except Exception as exc:
        ing = dict(new=0, error=f"{type(exc).__name__}: {exc}")
    st["ingest"] = ing
    st["ingest"]["budget_s"] = round(ing_end - s0, 2)
    # 적재 0행·시험 0건 연속 회차 감지+자동 복구(#28584 8항) — 새 예약 슬롯 없이 이 엔진 안에서만.
    try:
        _streak_update(c, st)
    except Exception as exc:
        st["streaks"] = dict(error=f"{type(exc).__name__}: {exc}")
    st["steps"].append(dict(name="samples", sec=round(time.monotonic() - s0, 2),
                            **{k: ing.get(k) for k in ("new", "markets", "stale", "immature",
                                                       "new_today", "new_old", "new_latest_ts",
                                                       "new_latency_s", "pending_moved",
                                                       "unresolved_total")}))
    # 2-lane 실측치(공개 상태 파일에 그대로 남긴다).
    st["lanes"] = ing.get("lanes")
    ph["ingest"] = round(time.monotonic() - _tp, 2)
    _PROGRESS.update(ingest=ing, steps=st["steps"], phases=ph)
    # ②-b(2026-12-05 개선) 15초 호가 부착은 **평가 뒤로 미룬다**.
    #   종전 순서(적재→HF 부착 2.5초→창 적재 3~4초→평가)에서는 HF 부착이 0건을 붙이면서
    #   평가 몫(EVAL_RESERVE)을 2.5초까지 먹어 `tested=0` 이 됐다(12-05 19:49·20:46 실측:
    #   hf_attach 2.62초 attached=0 read_error=interrupted, m1_pass 진입 시 남은 시간 0.94초).
    #   이제 평가가 먼저 끝난 뒤 남는 시간에만 부착한다(회당 1.0초 상한, EVAL_FLOOR 보존).
    st["hf_attach"] = dict(deferred="eval_first")
    ph["hf_attach"] = 0.0
    if ingest_only:
        st["note"] = "ingest_only"
        st["ok"] = True
        st["sec"] = round(time.monotonic() - t_start, 2)
        return st
    _tp = time.monotonic()
    # ③ 분석 창
    #   콜드 적재가 예산을 거의 다 쓴 회차는 창 적재·평가를 시작하면 watchdog 으로 죽는다.
    #   그때는 **여기서 정상 종료**하고(note=ingest_only) 적재 진척·워터마크를 남긴다 — 다음 회차가
    #   이미 데워진 페이지로 읽어 평가까지 간다. 예외로 끝내면 회차 기록이 error 로 남는다.
    if _left() < 5.0:
        st["note"] = "ingest_only"
        st["sec"] = round(time.monotonic() - t_start, 2)
        st["ok"] = True
        return st
    win = choose_window(c, "m1")
    if not win:
        st["note"] = "no_samples"
        st["sec"] = round(time.monotonic() - t_start, 2)
        return st
    install_deadline(c, max(time.monotonic() + 0.5, hard_end - 1.2))
    try:
        _wst = Path(os.environ.get("P108_STATE") or ".")
        _t_ld = time.monotonic()
        df = load_window_incr(c, win["day_lo"], win["day_hi"], "m1", state_dir=_wst)
        st["window_cached_sec"] = round(time.monotonic() - _t_ld, 3)
        _wst_path = _wc_path(_wst, "m1")
        st["window_cache"] = dict(path=str(_wst_path), exists=bool(_wst_path.exists()),
                                 size_mb=round((_wst_path.stat().st_size / 1e6), 1) if _wst_path.exists() else 0)
        df_fresh = None
        if os.environ.get("P108_WINDOW_PARITY") == "1":
            # 패리티 검증용: 증분 창과 전량 읽기의 결과가 같은지 해시로 남긴다(운영 기본값 아님).
            df_fresh = load_window(c, win["day_lo"], win["day_hi"], "m1")
            def _cmp(a, b):
                """(symbol,bar_ts) 정렬 후 값 단위 비교 — dtype 차이는 무시하고 실값만 본다."""
                keys = ["symbol", "bar_ts"]
                a = a.sort_values(keys).reset_index(drop=True)
                b = b.sort_values(keys).reset_index(drop=True)
                out = dict(cached=int(len(a)), fresh=int(len(b)))
                if len(a) != len(b) or not (a[keys].values == b[keys].values).all():
                    ka = set(zip(a.symbol, a.bar_ts)); kb = set(zip(b.symbol, b.bar_ts))
                    out["only_cached"] = len(ka - kb); out["only_db"] = len(kb - ka)
                    out["equal"] = False
                    return out
                bad = {}
                for col in a.columns:
                    if col in keys:
                        continue
                    try:
                        x = a[col].astype(float).values; y = b[col].astype(float).values
                    except Exception:
                        continue
                    d = np.nanmax(np.abs(np.nan_to_num(x, nan=-9e9) - np.nan_to_num(y, nan=-9e9))) \
                        if len(x) else 0.0
                    nm = int(np.sum((np.isnan(x) != np.isnan(y)) |
                                    (np.nan_to_num(x) != np.nan_to_num(y))))
                    if nm:
                        bad[col] = dict(cells=nm, max_abs=float(d))
                out["diff_cols"] = dict(sorted(bad.items(), key=lambda kv: -kv[1]["cells"])[:6])
                out["diff_total_cells"] = int(sum(v["cells"] for v in bad.values()))
                out["equal"] = bool(out["diff_total_cells"] == 0)
                return out
            st["window_parity"] = _cmp(df, df_fresh)
    except Exception as exc:
        df = pd.DataFrame()
        st["window_error"] = f"{type(exc).__name__}: {exc}"
    finally:
        install_deadline(c, None)
    if df.empty:
        st["note"] = "no_window_rows"
        st["sec"] = round(time.monotonic() - t_start, 2)
        return st
    if _left() < 1.5:
        # 창을 읽고도 평가 배치를 시작할 시간이 없으면 watchdog 대신 정상 종료한다.
        st["note"] = "window_loaded_no_time"
        st["ok"] = True
        st["sec"] = round(time.monotonic() - t_start, 2)
        return st
    ph["window_load"] = round(time.monotonic() - _tp, 2)
    _tp = time.monotonic()
    # ④ 1분봉 계열 본 탐색 — 센서스 상위에 15초 호가 변화량이 있으면 후보 생성 앞자리에 올리고,
    #    배치 자리 2개를 HF 조건 평가에 미리 떼어 둔다(hf_first=2 → 사선 2 + 결합 후보).
    r1 = _family_pass(c, "m1", df, st, deadline, batch, batches, quiet=quiet, hf_first=2)
    st["families"]["m1"] = r1
    if r1.get("window"):
        st["window"] = dict(id=r1["window"], days=r1["days"], rows=r1["rows"], events5=r1["events5"],
                            events3=r1["events3"], events5_120=r1.get("events5_120"),
                            micro_rows=r1["micro_rows"],
                            hf_rows=r1.get("hf_rows"), day_lo=int(win["day_lo"]), day_hi=int(win["day_hi"]))
        st["data_version"] = r1["data_version"]
        st["census_top"] = r1["top"]
        st["hf_census_top"] = r1.get("hf_top")
    ph["m1_pass"] = round(time.monotonic() - _tp, 2)
    # ④-b (연기했던) 15초 호가 부착 — 평가가 끝난 뒤, 남는 시간에서만 1.0초 상한으로.
    _tp = time.monotonic()
    try:
        if _left() > EVAL_FLOOR_S + 0.8:
            st["hf_attach"] = attach_hf(c, deadline=min(time.monotonic() + REINFORCE_CAP_S,
                                                       hard_end - EVAL_FLOOR_S), limit=4000,
                                        mark=(st.get("ingest") or {}).get("now"))
            if st["hf_attach"].get("new_attached") is not None:
                st["ingest"]["new_hf"] = int(st["hf_attach"]["new_attached"])
                st["ingest"]["new_hf_null"] = int(st["hf_attach"].get("new_rows") or 0)
            if st["hf_attach"].get("attached") or st["hf_attach"].get("null_rows"):
                st["hf"] = dict(phase="attach", rows=st["hf_attach"].get("read_rows"),
                                markets=st["hf_attach"].get("markets"),
                                read_sec=st["hf_attach"].get("read_sec"),
                                error=st["hf_attach"].get("error"))
        else:
            st["hf_attach"] = dict(skipped="budget_after_eval")
    except Exception as exc:
        st["hf_attach"] = dict(error=f"{type(exc).__name__}: {exc}")
    ph["hf_attach"] = round(time.monotonic() - _tp, 2)
    _PROGRESS.update(tested=st["tested"], tested_new=st["tested_new"], promoted=st["promoted"],
                     watch=st["watch"], rejected=st["rejected"], window=st.get("window"),
                     data_version=st.get("data_version"), phases=ph)
    # ⑤ 보강 재료(바이낸스·15초 호가) — 평가를 확보한 뒤 남는 시간에만 읽고 소급한다.
    #    여기서 중단된 소급은 다음 회차가 이어서 한다(부분 인덱스 ix_p108_samples_*_null).
    _tp = time.monotonic()
    if _left() > REINFORCE_CAP_S + 0.6:
        try:
            bnf = load_binance_frame(Path(os.environ.get("P108_STATE") or "."),
                                     deadline=min(time.monotonic() + REINFORCE_CAP_S,
                                                  hard_end - TAIL_CAP_S - 0.2))
            if bnf is not None:
                st["binance"] = dict(rows=int(len(bnf)), markets=int(bnf.market.nunique()),
                                     last_ts=int(bnf.ts.max()))
        except Exception as exc:
            st["binance"] = dict(error=f"{type(exc).__name__}: {exc}")
        ph["binance"] = round(time.monotonic() - _tp, 2)
        _tp = time.monotonic()
        if bnf is not None and _left() > REINFORCE_CAP_S + 0.4:
            try:
                st["binance_backfill"] = backfill_binance(
                    c, bnf, deadline=min(time.monotonic() + REINFORCE_CAP_S,
                                         hard_end - TAIL_CAP_S - 0.2))
            except Exception as exc:
                st["binance_backfill"] = f"{type(exc).__name__}: {exc}"
    else:
        st["binance"] = dict(skipped="budget")
    ph["backfill"] = round(time.monotonic() - _tp, 2)
    _tp = time.monotonic()
    if _left() > REINFORCE_CAP_S + 0.4:
        # ⑤-b 오래된 미확인 표본(hf_ts IS NULL) 소급 — ②-b 와 같은 **종목·구간 한정** 읽기다.
        #   전 테이블 스캔(6~12시간 창)을 다시 하던 종전 경로는 늘 기한에 끊겨
        #   `OperationalError: interrupted` 만 남기고 예산을 버렸다(12-01 85% 결측의 원인).
        try:
            st["hf_backfill"] = attach_hf(c, deadline=min(time.monotonic() + REINFORCE_CAP_S,
                                                          hard_end - TAIL_CAP_S - 0.2),
                                          limit=8000)
        except Exception as exc:
            st["hf_backfill"] = dict(error=f"{type(exc).__name__}: {exc}")
    elif not st.get("hf"):
        st["hf"] = dict(skipped="budget")
    ph["hf_backfill"] = round(time.monotonic() - _tp, 2)
    # 다음 회차 창 캐시가 h* 열을 다시 읽도록 이번 회차 HF 변경 종목을 남긴다.
    try:
        if _HF_DIRTY:
            meta_set(c, "cache_hf_dirty", json.dumps(sorted(_HF_DIRTY)))
            c.commit()
            st["hf_dirty_markets"] = len(_HF_DIRTY)
    except Exception:
        pass
    _tp = time.monotonic()
    # ④ 마이크로 계열(호가·체결강도) — 표본이 쌓였을 때만. 지금은 OOS 일수가 모자라 승격은 못 한다.
    try:
        dfm = df[df.micro_ts.notna()]
        if len(dfm) >= 1500 and time.monotonic() < deadline - 4.0:
            r2 = _family_pass(c, "mx", dfm, st, deadline, max(6, batch // 2), 1,
                              refresh_batch=False, quiet=quiet)
            st["families"]["mx"] = r2
    except Exception as exc:
        st["families"]["mx"] = dict(status="error", error=f"{type(exc).__name__}: {exc}")
    # ⑤ 15초 호가 변화량 계열 — 스냅숏이 있는 표본만. 일수가 모자라면 승격은 자동으로 막힌다
    #    (too_few_signals / oos_days_insufficient) — 그게 정직한 상태다.
    try:
        dfh = df[df.hf_ts.fillna(0) > 0]
        if len(dfh) >= 500 and time.monotonic() < deadline - 3.0:
            r3 = _family_pass(c, "hf", dfh, st, deadline, 6, 1, refresh_batch=False, quiet=quiet, hf_first=4)
            st["families"]["hf"] = r3
        else:
            st["families"]["hf"] = dict(status="too_few_rows", rows=int(len(dfh)))
    except Exception as exc:
        st["families"]["hf"] = dict(status="error", error=f"{type(exc).__name__}: {exc}")
    ph["mx_hf"] = round(time.monotonic() - _tp, 2)
    _tp = time.monotonic()
    # ⑦ 오래된 시험 기록 — **삭제하지 않는다**(2026-12-13 정욱님: 원자료는 지우지 않고 500MiB 언더로
    #    쪼개서 연속 보관). 21일보다 오래된 행은 `research/p108_split.py` 가
    #    `state/p108_archive/` 파트로 무손실 이동한다(🗄️-3시장-db-자동분할 이 실행).
    #    여기서는 남은 시간이 있으면 '넘길 양'만 세어 상태에 남긴다(0원, 즉시).
    if _left() > 0.7:
        try:
            cut = (datetime.now(timezone(timedelta(hours=9))) - timedelta(days=21)).strftime("%Y-%m-%d %H:%M:%S")
            cutd = cut[:10]
            st["cleanup"] = dict(mode="archive_delegated", keep_days=21, cutoff=cut,
                                 trials_older=int(c.execute(
                                     "select count(*) from p108_trials where evaluated_at < ?",
                                     (cut,)).fetchone()[0]),
                                 candidates_older=int(c.execute(
                                     "select count(*) from p108_candidates where created_at < ?",
                                     (cut,)).fetchone()[0]),
                                 census_older=int(c.execute(
                                     "select count(*) from p108_census where created_at < ?",
                                     (cut,)).fetchone()[0]),
                                 rounds_older=int(c.execute(
                                     "select count(*) from p108_rounds where at < ?",
                                     (cut,)).fetchone()[0]),
                                 samples_older=int(c.execute(
                                     "select count(*) from p108_samples where day < ?",
                                     (cutd,)).fetchone()[0]))
        except Exception:
            pass
    ph["cleanup"] = round(time.monotonic() - _tp, 2)
    _tp = time.monotonic()
    # ⑧ 연구 큐 연결
    if _left() > 2.5:
        try:
            lp = os.environ.get("P108_LEDGER") or ""
            st["queue"] = sync_queue(c, Path(lp) if lp else Path("/nonexistent"),
                                     Path(os.environ.get("P108_STATE") or "."),
                                     deadline=min(time.monotonic() + 2.0, hard_end - 0.5))
        except Exception as exc:
            st["queue"] = dict(error=f"{type(exc).__name__}: {exc}")
    else:
        st["queue"] = dict(skipped="budget")
    ph["queue"] = round(time.monotonic() - _tp, 2)
    st["ok"] = True
    st["sec"] = round(time.monotonic() - t_start, 2)
    return st


class _Watchdog(BaseException):
    """회차 중단 신호.

    `Exception` 이 아니라 **`BaseException`** 인 것이 핵심이다(2026-12-01 실측). 회차 곳곳의
    `except Exception` (단계별 오류 기록)이 이 신호를 삼키면 watchdog 이 한 번 불린 뒤 사라져,
    회차가 계속 달려 셸 timeout 에 잘리고 stdout 이 비었다(`p108=no-json(rc=124)`).
    """
    pass


def _watchdog_handler(signum, frame):
    raise _Watchdog("p108 watchdog")


# 마지막 한 줄 출력을 보장하는 장치(상태 하나만 공유).
_LIVE: dict = {"st": None}
_EMITTED = {"done": False}


def _emit_line(st):
    """stdout 에 **정확히 한 번** 결과 한 줄을 낸다(check.sh 가 파싱하는 유일한 경로)."""
    if _EMITTED["done"]:
        return
    _EMITTED["done"] = True
    try:
        fam = (st.get("families") or {}).get("m1") or {}
        line = dict(status="ok" if st.get("ok") else "error", tested=st.get("tested", 0),
                    new=st.get("tested_new", 0), ref=st.get("tested_refresh", 0),
                    pass_=st.get("promoted", 0), watch=st.get("watch", 0), hold=st.get("hold", 0),
                    sec=st.get("sec"), win=(st.get("window") or {}).get("id"),
                    rows=(st.get("window") or {}).get("rows"), ev=(st.get("window") or {}).get("events5"),
                    ev120=(st.get("window") or {}).get("events5_120"),
                    samples=st.get("samples_total"), ingest=(st.get("ingest") or {}).get("new"),
                    hf=(st.get("ingest") or {}).get("new_hf"),
                    meas=(st.get("ingest") or {}).get("new_measured"),
                    stag=(st.get("stagnation") or {}).get("alert"),
                    note=st.get("note"), error=st.get("error"), wall_s=round(proc_age_s(), 2),
                    specs=fam.get("exits"))
        sys.stdout.write(json.dumps(line, ensure_ascii=False) + "\n")
        sys.stdout.flush()
    except Exception:
        try:
            sys.stdout.write('{"status": "error", "tested": 0}\n')
            sys.stdout.flush()
        except Exception:
            pass


def _final_alarm(_s, _f):
    """꼬리(집계·상태파일·원장 쓰기)가 기한을 넘었을 때: 한 줄만 내고 즉시 끝난다."""
    try:
        if _LIVE.get("st"):
            _emit_line(_LIVE["st"])
    finally:
        os._exit(0)


def _split_lock_info(state: Path) -> dict:
    """아카이브 분할이 진행 중인지(`research/p108_split.py` 협조 잠금).

    잠금 파일은 TTL(기본 900초)을 넘으면 무시한다 — 분할 프로세스가 죽어도 15분 뒤 자동 재개.
    """
    lk = state / ".p108_split.lock"
    try:
        age = time.time() - lk.stat().st_mtime
    except OSError:
        return {"active": False}
    if age > 900:
        return {"active": False, "stale_s": round(age, 1)}
    info = {}
    try:
        info = json.loads(lk.read_text(encoding="utf-8"))
    except Exception:
        pass
    info.update(active=True, age_s=round(age, 1))
    return info


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--state", required=True)
    ap.add_argument("--ledger", default=None, help="연구 원장 knowledge.db (연구 큐 연결용, mode=ro)")
    ap.add_argument("--budget", type=float, default=20.0)
    ap.add_argument("--batch", type=int, default=24)
    ap.add_argument("--batches", type=int, default=2)
    ap.add_argument("--rebuild-days", type=int, default=MAX_DAYS)
    ap.add_argument("--rebuild", action="store_true", help="처음/강제 전 구간 재적재")
    ap.add_argument("--quiet", action="store_true")
    ap.add_argument("--json-out", default=None)
    ap.add_argument("--ingest-only", action="store_true",
                    help="표본 적재(latest+backfill)까지만 하고 끝낸다(격리 실측용)")
    ap.add_argument("--shell-budget", type=float,
                    default=float(os.environ.get("P108_SHELL_BUDGET_S", "17") or 17),
                    help="셸 timeout 보다 1초 작은 값(프로세스 시작 기준). 이 안에 JSON 을 낸다")
    a = ap.parse_args(argv)
    # 셸 timeout 은 **프로세스 시작**(import 포함)부터 센다. 우리 마감도 같은 기준으로 잡아야
    # 셸에 잘리지 않는다(종전 T0 기준이라 늘 4~5초 늦었다 — 2026-12-01 rc=124 의 직접 원인).
    hard_end = T0 + max(3.0, float(a.shell_budget) - proc_age_s() - 1.0)
    try:
        wd = max(2.0, (hard_end - time.monotonic()) - 0.5)
        signal.signal(signal.SIGALRM, _watchdog_handler)
        signal.alarm(int(wd) + 1)
    except Exception:
        pass
    state = Path(a.state)
    os.environ["P108_STATE"] = str(state)
    # 2026-12-13: 아카이브 분할 중에는 DB 를 열지 않고 이번 회차를 건너뛴다(잃는 행 0).
    _split = _split_lock_info(state)
    if _split.get("active"):
        st = dict(ok=True, engine=ENGINE_VERSION, at=now_kst(), note="split_lock",
                  skip_reason="archive_split_running", split_lock=_split,
                  sec=round(time.monotonic() - T0, 2))
        _emit_line(st)
        if a.json_out:
            try:
                with open(a.json_out, "w", encoding="utf-8") as f:
                    json.dump(st, f, ensure_ascii=False, default=str, indent=1)
            except Exception:
                pass
        return 0
    c = db_open(state / "p108_engine.db")
    # 아카이브 파트를 붙여 `*_all` TEMP VIEW 를 만든다(라이브 표 이름·쓰기 경로는 그대로).
    _arch = None
    try:
        sys.path.insert(0, str(Path(__file__).resolve().parent))
        import p108_history as _PH
        _arch = _PH.attach_parts(c, state_dir=state, uri_ok=True)
    except Exception as _e:
        _arch = {"error": "%s: %s" % (type(_e).__name__, _e)}
    if a.ledger:
        os.environ["P108_LEDGER"] = a.ledger
    try:
        st = run_round(c, a.budget, a.batch, a.batches, a.rebuild_days, a.quiet, rebuild=a.rebuild,
                       feed_json=(state / "p108_feed.json"),
                       hard_end=min(hard_end, time.monotonic() + MAX_WORK_S),
                       ingest_only=bool(a.ingest_only))
    except BaseException as exc:
        import traceback
        st = dict(ok=False, error=f"{type(exc).__name__}: {exc}", engine=ENGINE_VERSION,
                  at=now_kst(), sec=round(time.monotonic() - T0, 2))
        # watchdog·기한 중단이어도 **여기까지의 진척**(적재·평가 건수·창)은 남긴다.
        st.update({k: v for k, v in _PROGRESS.items() if v is not None})
        st["ok"] = False
        st["error"] = f"{type(exc).__name__}: {exc}"
        if isinstance(exc, _Watchdog):
            st["note"] = "watchdog_stop"
        elif not a.quiet:
            traceback.print_exc()
    try:
        signal.alarm(0)
    except Exception:
        pass
    st["total_sec"] = round(time.monotonic() - T0, 2)
    if _arch:
        st["archive"] = _arch
    # ── 꼬리 단계도 기한을 둔다. 여기서 한 번 더 늦으면(실측: 큐 동기화 2.7초 + 원장 쓰기 3.5초)
    #    셸 timeout 에 잘려 stdout 이 비었다. 마지막 알람은 **무조건 한 줄을 내고 끝난다**.
    _LIVE["st"] = st
    try:
        signal.signal(signal.SIGALRM, _final_alarm)
        signal.alarm(max(1, int(max(0.3, (hard_end + 0.2) - time.monotonic()))))
    except Exception:
        pass
    _emit_line(st)
    if a.json_out:
        try:
            with open(a.json_out, "w", encoding="utf-8") as f:
                json.dump(st, f, ensure_ascii=False, default=str, indent=1)
        except Exception:
            pass
    install_deadline(c, time.monotonic() + 1.0)
    # 누적 수치는 **라이브+파트 통합 뷰**로 센다(2026-12-13 분할). 뷰가 없으면 라이브만.
    _tbl_t, _tbl_s = "p108_trials", "p108_samples"
    try:
        if c.execute("select 1 from temp.sqlite_master where type='view' and name='p108_trials_all'").fetchone():
            _tbl_t = "p108_trials_all"
        if c.execute("select 1 from temp.sqlite_master where type='view' and name='p108_samples_all'").fetchone():
            _tbl_s = "p108_samples_all"
    except Exception:
        pass
    try:
        tot = c.execute("select count(*), coalesce(sum(verdict='promoted'),0), coalesce(sum(verdict='watch'),0)"
                        " from %s" % _tbl_t).fetchone()
        st["lifetime"] = dict(trials=int(tot[0]), promoted=int(tot[1]), watch=int(tot[2]),
                              source=_tbl_t)
        # 표본 누적 = 라이브 + 파트(매니페스트 rows 합). 통합 뷰 count 는 27만 행에서 1초 예산을
        #   넘겨 꼬리 단계에서 잘리므로(2026-12-13 실측) 라이브 count + 파트 기재값으로 센다.
        n_live_s = int(c.execute("select count(*) from p108_samples").fetchone()[0])
        n_arch_s = 0
        try:
            _mp = state / "p108_archive" / "p108_history_manifest.json"
            _mm = json.loads(_mp.read_text(encoding="utf-8"))
            n_arch_s = sum(int((x.get("rows") or {}).get("p108_samples", 0))
                           for x in (_mm.get("parts") or []))
        except Exception:
            n_arch_s = 0
        st["samples_total"] = int(n_live_s) + int(n_arch_s)
        st["samples_live"] = int(n_live_s)
        st["samples_archived"] = int(n_arch_s)
    except Exception:
        pass
    finally:
        install_deadline(c, None)
    # ── 회차 지표·계보를 공개 상태 파일로 남긴다(#28584 3항 · #28582 9항).
    #    실패해도 회차를 죽이지 않는다(모두 try/except).
    try:
        install_deadline(c, time.monotonic() + TAIL_CAP_S)  # 꼬리 폭주 방지(회차 JSON 보존이 우선)
        _round_metrics_write(state, c, st)
        try:
            rm = json.loads((state / "p108_round_metrics.json").read_text(encoding="utf-8"))
            st["round_metrics"] = dict(latest=rm.get("latest"), last24h=rm.get("last24h"),
                                       cumulative=rm.get("cumulative"))
        except Exception:
            pass
    except Exception as exc:
        st["round_metrics_error"] = f"{type(exc).__name__}: {exc}"
    try:
        # 계보는 매 회차는 무겁고(질의 3회) 변하지 않으므로 4회차마다 쓴다. 회차가 watchdog 으로
        #   끝난 경우엔 쓰지 않는다(기한에 쫓기는 꼬리에서 3질의는 사치다).
        n_lin = int(meta_get(c, "lineage_round_no", 0) or 0) + 1
        meta_set(c, "lineage_round_no", str(n_lin))
        if (n_lin % 4 == 1 or st.get("promoted")) and st.get("ok"):
            install_deadline(c, time.monotonic() + TAIL_CAP_S - 0.2)  # 꼬리 질의 3회 — 기한을 건다
            try:
                _lineage_write(state, c, st)
            finally:
                install_deadline(c, None)
        st["lineage"] = str(state / "p108_lineage.json")
    except Exception as exc:
        st["lineage_error"] = f"{type(exc).__name__}: {exc}"
    out = state / "p108_status.json"
    _atomic_write_json(out, st)
    if a.json_out:
        try:
            with open(a.json_out, "w", encoding="utf-8") as f:
                json.dump(st, f, ensure_ascii=False, default=str, indent=1)
        except Exception:
            pass
    # 원장에 회차 기록 — 기한을 꼭 지킨다(늦으면 다음 회차가 이어받는다).
    try:
        install_deadline(c, time.monotonic() + TAIL_CAP_S - 0.2)
        c.execute("insert or replace into p108_rounds(round_id,at,window_id,budget_s,sec,tested,promoted,"
                  "watch,rej,tested_new,tested_refresh,feed,note,json) values(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                  (hashlib.sha1(f"{st.get('at')}|{st.get('data_version')}".encode()).hexdigest()[:16],
                   st.get("at"), (st.get("window") or {}).get("id"), a.budget, st.get("sec"),
                   st.get("tested", 0), st.get("promoted", 0), st.get("watch", 0), st.get("rejected", 0),
                   st.get("tested_new", 0), st.get("tested_refresh", 0),
                   json.dumps(st.get("feed"), ensure_ascii=False), st.get("note"),
                   json.dumps(st, ensure_ascii=False, default=str)))
        c.commit()
    except Exception:
        pass
    finally:
        install_deadline(c, None)
    try:
        signal.alarm(0)
        c.close()
    except Exception:
        pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
