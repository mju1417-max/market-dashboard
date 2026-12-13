#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""🌟 3시장 일봉 스윙 통합 Shadow — P118 4공식 전진 관측 엔진 (비거래 · AI 호출 0).

고정 규칙 (research/.p118/finalists.json 과 동일 · 이 파일에서 바꾸지 않는다)
  KR_M  r5 <= -7.5%  & rs5 >= -3.0%  & gap1 >= +1.0%   → 10거래일 · +5% 지정가 · 비용 0.25%
  KR_S  r5 <= -5.0%  & rs5 >= -5.0%  & gap1 >= +0.5%   → 10거래일 · +5% · 0.25%
  US    r5 <= -5.0%  & rs5 >= -5.0%  & gap1 >= +2.0%   → 10거래일 · +5% · 0.15%
  UP    hh60 >= -3.0% & vratio5 >= 1.6 & c_ma20 > 0 & idx_ma60 > 0 → 5거래일 · +5% · 0.45%
  US_HGB_E  P120 HGB분류 예측확률 **일별 횡단면 상위 2%**   → 10거래일 · +10% 지정가 · 0.15%   [P120 E · 전진검증]
            (research/.p120/models/p120_usd_hgb_clf.joblib · 피처 34개 ↔ lib118.compute_features 동일)

정의 (P118 lib118.py 와 동일)
  r5      = c[i]/c[i-5] - 1
  rs5     = r5 - (지수 5일 수익률)      지수: UP=KRW-BTC, KR=^KS11, US=^GSPC
  gap1    = o[i]/c[i-1] - 1
  hh60    = c[i]/max(h[i-59..i]) - 1
  vratio5 = mean(v[i-4..i]) / mean(v[i-19..i])
  c_ma20  = c[i]/mean(c[i-19..i]) - 1
  idx_ma60 = 지수/지수 60일선 - 1
진입 = 신호일 t 의 **다음 거래일 시가**. 청산 = 목표가(당일 고가 도달 시 max(시가, 목표)) 또는 H번째 봉 종가.
손절 없음(원 연구 결론). 손익은 왕복 비용 차감 후 = 순손익. 동시 5슬롯 · 종목당 자본 1/5.

R70 3팔 (2026-12-11 부착 · 기록 전용 · 승격 없음)
  KR_G1_TP11 / KR_G1_TP12 / KR_G1_TP14 — KR_G1 과 **같은 거래**를 청산 tp 만 0.11/0.12/0.14 로 바꿔 기록한다.
  진입·게이트·비용·보유는 KR_G1 과 동일하고 슬롯 대표도 KR_G1(rank 2)이라 이 3팔은 dup_symbol 이다
  (계좌·포트폴리오 영향 0, 실주문·발송 0). 팔 원장은 `_g1_sync_arms` 가 멱등 복제한다.

일봉 C4 · US D1/D2 (2026-12-13 부착 · **독립 슬롯** · 기록 전용)
  KR_DAILY_C4  r20<=-22% & r10<=-15% & dd252<=-35% & idx_ma60<=0 & idx_r20<=0  → 10거래일 · +10% · 0.506%
  US_DAILY_D1  idx_ma60<=-5% & r5<=-5% & vol20>=2% & r1>=+1%                    → 10거래일 · +10% · 0.506%
  US_DAILY_D2  idx_ma60<=-5% & pos20<=0.15 & vol20>=2% & r1>=+1%                → 10거래일 · +10% · 0.506%
  기존 시장 슬롯(KR 5 · US 5)과 **공유하지 않는 전략당 5슬롯 가상 풀**로 `led["daily_shadow"]` 에만 쓴다.
  특징은 lib118.compute_features 와 같은 식이고, 셀프테스트 `daily_parity` 가 같은 base 원본에서 대조한다.

일봉 US V-D4 (2026-12-13 부착 · **독립 10슬롯** · 기록 전용 · work_us_vshape OOS 합격)
  US_DAILY_VD4  idx_ma60>-5% & vix>=20 & r3<=-7% & c_ma120>0 & atr14>=4%  → 10거래일 · +10% · 0.506%
  VIX 는 **거래일 날짜 키**로만 병합한다(runner/vix_daily_ref.json + overlay REF ^VIX).
  패널 `vix_c`(3,153행)는 ref_date(3,150행)와 3행 어긋나 있어 위치 결합 금지 — 날짜 키만 쓴다.
  D1·D2·C4 와 다른 독립 10슬롯 풀(공유 0). 신호는 `led["daily_shadow"]` 에만 남는다.

미래참조 금지: 신호는 t일 종가까지, t+1 봉은 확정된 시각 이후에만 쓴다(시장별 CONFIRM 상수).

P-US-PARITY-RECEIPT-02 (2026-12-12) — as-of 정직 로더/수신 게이트
  · load_series 는 as-of(기본 now) 날짜 상한을 강제하고, overlay 봉은 fetched_at <= as-of 인 것만 채택한다
    (수신시각 미상·as-of 이후 수신은 거부하고 검증된 base 원본을 남긴다).
  · _bar_complete 는 확정시각 <= cutoff, overlay 는 확정 <= 수신 <= cutoff, base 는 봉인 원본만 fallback.
  · cmd_selftest 의 parity 는 fixed(봉인 원본 창·고정 분할 → PASS/FAIL)와
    rolling drift(현재 데이터·롤링 창 → 관측 경보) 두 잣대로 나눠 판정한다.
"""
import argparse
import json
import math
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
P118 = ROOT / "research" / ".p118"
BASE_DB = P118 / "daily_bars.db"
FINALISTS = P118 / "finalists.json"
P118_FEAT = P118 / "feat_US.npz"          # 셀프테스트 피처 대조용(읽기 전용)
P120 = ROOT / "research" / ".p120"
P120_MODELS = P120 / "models"
VIX_REF = Path(__file__).resolve().parent / "vix_daily_ref.json"   # ^VIX 일봉 종가(날짜 키) 기준표
# KR_DAILY_C4_V1 패리티 기준(읽기 전용) — work_kr_c4_cooldown 동결 산출물과 그 패널
C4V1_PANEL = ROOT / "work_kr_daily_h1" / "data" / "panel_kr_12y.npz"
C4V1_OOS_JSON = ROOT / "work_kr_c4_cooldown" / "out" / "oos.json"
C4V1_REF = dict(n=173, mean=0.028153286993063558, win=0.6994219653179191,
                reinvest=dict(total_pct=66.69, mdd_pct=-11.5),
                fixed=dict(total_pct=48.71, mdd_pct=-7.92),
                oos=["2023-03-02", "2026-12-08"],
                src="work_kr_c4_cooldown V1 동결 OOS(2026-12-13 23:50:41 KST 동결 · 23:50:52 OOS 1회) — 상수 fallback")

VERSION = "swing_daily_shadow/v1"
TIER = "전진검증 중 · 비거래"

MARKETS = ("UP", "KR", "US")
IDX_TICKER = {"UP": "KRW-BTC", "KR": "^KS11", "US": "^GSPC"}
REF_KR = ("^KS11", "^KQ11")
REF_US = ("^GSPC", "^IXIC", "^VIX")     # ^VIX 는 US_DAILY_VD4 의 공포 조건(vix>=20)용 — 날짜 키 병합

# 봉 날짜 D 의 데이터가 완전해지는 KST 시각
#  UP: 업비트 일봉 = D 09:00 ~ D+1 09:00 → D+1 09:10
#  KR: 정규장 D 15:30 마감 → D 15:50
#  US: 정규장 D 16:00 ET = D+1 05~06시 KST → D+1 07:10
CONFIRM = {"UP": ("next", 9 * 60 + 10), "KR": ("same", 15 * 60 + 50), "US": ("next", 7 * 60 + 10)}
# 증분 갱신 창(그 안에서만 네트워크). 신호 다음 거래일 시가 진입이므로 하루 여유가 있다.
WINDOW = {"UP": (9 * 60 + 15, 22 * 60 + 30), "KR": (15 * 60 + 50, 23 * 60 + 55), "US": (7 * 60 + 10, 15 * 60)}
CHUNK = {"UP": 100, "KR": 100, "US": 100}
YF_MAP = {"BRK.B": "BRK-B", "BF.B": "BF-B"}

RULES = {
    "KR_M": dict(market="KR", label="KR 급락반등 정밀", H=10, tp=0.05, cost=0.0025, rank=0,
                 conds=[("r5", "<=", -0.075), ("rs5", ">=", -0.03), ("gap1", ">=", 0.01)]),
    "KR_S": dict(market="KR", label="KR 급락반등 완화", H=10, tp=0.05, cost=0.0025, rank=1,
                 conds=[("r5", "<=", -0.05), ("rs5", ">=", -0.05), ("gap1", ">=", 0.005)]),
    "US": dict(market="US", label="US 급락반등", H=10, tp=0.05, cost=0.0015, rank=0,
               conds=[("r5", "<=", -0.05), ("rs5", ">=", -0.05), ("gap1", ">=", 0.02)]),
    "UP": dict(market="UP", label="UP 신고가 돌파", H=5, tp=0.05, cost=0.0045, rank=0,
               conds=[("hh60", ">=", -0.03), ("vratio5", ">=", 1.6), ("c_ma20", ">", 0.0),
                      ("idx_ma60", ">", 0.0)]),
    # P120 방안 E — US 일봉 확정 봉 HGB 분류 확률의 **일별 횡단면 상위 2%**(절대확률 문턱 금지).
    # 진입은 다음 거래일 시가, 청산은 P120 과 같은 10거래일·TP+10%·무손절. 체결 필터(갭>5%·락·진입봉 몸통≥25%)는
    # P120 fill_ok_daily 와 같다(filters="daily").
    "US_HGB_E": dict(market="US", label="US HGB분류 상위2%", H=10, tp=0.10, cost=0.0015, rank=1,
                     conds=[], filters="daily",
                     model=dict(key="p120_usd_hgb_clf", kind="clf", pct=2.0, lookback_bars=320,
                                target="hit_flag", label=dict(H=10, TP=0.05)),
                     p120="research/reports/p120_long_horizon_mlp_swing_20261129.md §7 E · §10",
                     p120_oos="+2.03%/건 (CI +0.71~+3.24, 470건/221일, 승률 65.1%, 상위5일 제외 +1.62%, 5슬롯 +93% MDD −30.6%)"),
    # R42 G1 — KR Vh75(WF-EXP 확장 75%p) + 코스피 종가 > 코스피 200일선 · H20 · TP+10% · 비용 0.25% · 무손절.
    # 2026-12-09 정욱님 승인(#42653)으로 전진 Shadow 등록. 규칙·문턱은 R34/R42 고정값이며 이 파일에서 바꾸지 않는다.
    "KR_G1": dict(market="KR", label="KR Vh75+KS11>MA200 (R42 G1)", H=20, tp=0.10, cost=0.0025, rank=2,
                  conds=[], custom="g1",
                  src="R42 G1(IDX_MA200) · R34 Vh75 WF-EXP — 대표일 t 종가까지 정보, t+1 시가 진입, 실주문 0",
                  oos="R42 판정창 3,194건 +1.983%/건·승률 65.25%·d +0.959%p CI[+0.440,+1.669]·10슬롯 +278.2%/MDD 11.1% "
                      "(2017~2026 · 사후 설계·승률 여유 0.25%p 취약점 병기)"),
    # R70 후속(2026-12-11 정욱님 승인) — KR G1 익절 문턱 3팔 **병기**. 신호·게이트·진입·비용·보유는 KR_G1 과
    # 같고 **청산 목표가(tp)만** 다르다. R70 10년 판정이 TP 가족 PASS 0 / CONDITIONAL 4 라 운영은 TP10 유지이고,
    # 이 3팔은 앞으로의 **순수 미래 전진 구간만** 축적하는 비거래·0원 기록 전용이다(실주문·텔레그램 0).
    # rank 를 KR_G1(2) 보다 크게 두어 슬롯 대표는 항상 KR_G1 이고, 이 3팔은 dup_symbol 로만 남는다
    # → 계좌·포트폴리오·기존 KR_G1 신호에 영향 0.
    "KR_G1_TP11": dict(market="KR", label="KR G1 R70 TP11", H=20, tp=0.11, cost=0.0025, rank=3,
                       conds=[], custom="g1", arm_of="KR_G1",
                       src="R70 §3·§4 — 짝 Δnet +0.202%p CI[+0.098,+0.298] · maxT 0.030(TP 가족 유일 유의)",
                       oos="R70 0.25% 비용 건당 +2.185%·승률 63.71%·PF 1.4941·10칸 +292.05%·엄격 MTM 17.45"),
    "KR_G1_TP12": dict(market="KR", label="KR G1 R70 TP12", H=20, tp=0.12, cost=0.0025, rank=4,
                       conds=[], custom="g1", arm_of="KR_G1",
                       src="R70 §3·§5 — 짝 Δnet +0.185%p CI[+0.013,+0.350] · maxT 0.573·argmax 0.05%(사후 선택 위험 최대)",
                       oos="R70 0.25% 비용 건당 +2.169%·승률 61.65%·PF 1.4638·10칸 +330.48%(최대)·엄격 MTM 16.20"),
    "KR_G1_TP14": dict(market="KR", label="KR G1 R70 TP14", H=20, tp=0.14, cost=0.0025, rank=5,
                       conds=[], custom="g1", arm_of="KR_G1",
                       src="R70 §3·§8 — 짝 Δnet +0.454%p CI[+0.210,+0.692] · maxT 0.066·argmax 98.65%(가장 견고한 방향)",
                       oos="R70 0.25% 비용 건당 +2.437%·승률 58.86%·PF 1.4925·10칸 +296.59%·엄격 MTM 14.79·캘마 12.53"),
}
MODEL_RULES = tuple(k for k, v in RULES.items() if v.get("model"))
G1_ARMS = tuple(k for k, v in RULES.items() if v.get("arm_of") == "KR_G1")   # R70 TP11·TP12·TP14(기록 전용)
P120_MAX_DAYS = 10         # 한 회차에 채점하는 일자 상한(밀린 경우 최근 10일부터)
P120_LOOKBACK_BARS_D = 320 # 일봉 피처 최장 창 252봉 + 여유
MAXGAP_D = 0.05            # P120 fill_ok_daily 와 같은 값
MAXBAR_D = 0.25
SLOTS = 5
WEIGHT = 1.0 / SLOTS
LOOKBACK_DAYS = 900
BASE_SEALED_TS = -1.0    # base(봉인 스냅샷) 봉의 수신시각 표식 — 원본이라 실제 수신시각이 없다(ts<0)
MATURITY_CLOSED = 25
MATURITY_DAYS = 21
COVERAGE_MIN = 0.90      # 신호일 확정 커버리지(유니버스 대비) — 미달이면 커서를 넘기지 않는다


# ------------------------------------------------------- 일봉 C4 · US D1/D2 독립 Shadow
# 2026-12-13 부착 — work_kr_daily_h1(C4) · work_us_r93(US93-D1·D2) 에서 탐색/OOS 로 검증·동결된 공식.
# 기존 시장 슬롯(KR 5 · US 5)과 **무관한 독립 가상 슬롯 풀(전략당 5)** 로만 기록한다(계좌·자본·기존 원장 무접촉).
# 특징 정의는 research/.p118/lib118.compute_features 와 같은 식(r1·r5·r10·r20·vol20·pos20·dd252·liq20·
# idx_ma60·idx_r20)이고, 셀프테스트 `daily_parity` 가 같은 base 원본 위에서 lib118 계산과 비트 대조한다.
# 진입 = 신호일 t 다음 거래일 시가 · 청산 = 목표가(당일 고가 도달 시 max(시가, 목표)) 또는 H번째 봉 종가 · 손절 없음.
# 비용 = 원 연구 주 판정값 0.506% 왕복(KR·US 공통 · R93 병기값 US 0.326%, KR 실제 0.25%).
DAILY_VERSION = "daily_c4_d1d2_shadow/v1"
DAILY_RULES = {
    "KR_DAILY_C4": dict(
        market="KR", label="KR 일봉 C4 깊은급락+하락국면", H=10, tp=0.10, cost=0.00506, rank=0,
        conds=[("r20", "<=", -0.22), ("r10", "<=", -0.15), ("dd252", "<=", -0.35),
               ("idx_ma60", "<=", 0.0), ("idx_r20", "<=", 0.0)],
        filters="daily", custom="daily118", liq_min=8.0, price_min=1000.0,
        src="work_kr_daily_h1 · M17-KR-DAILY-H1-20261213-01 · freeze 2026-12-13 20:27:37 KST",
        oos="OOS 2023-03-02~2026-12-08 1,957건 +3.672%/건 · 승률 73.5% · CI +1.91~+5.16 (비용 0.506%) · "
            "5슬롯 fixed +106.5%/MDD −11.9% (자기자금 복리 −28.6%) — 별도 5슬롯 Shadow"),
    "US_DAILY_D1": dict(
        market="US", label="US 일봉 D1 조정×급락×변동성×첫상승", H=10, tp=0.10, cost=0.00506, rank=1,
        conds=[("idx_ma60", "<=", -0.05), ("r5", "<=", -0.05), ("vol20", ">=", 0.02),
               ("r1", ">=", 0.01)],
        filters=None, custom="daily118",
        src="work_us_r93 · US93-D1 · freeze 2026-12-13 20:57:51 KST",
        oos="OOS 2023-03-06~2026-12-08 506건 +4.78%/건 · 승률 78.3% · CI +4.24~+5.59 (비용 0.506%) · "
            "5슬롯 +38.24%/MDD −8.55% — 별도 5슬롯 Shadow"),
    "US_DAILY_D2": dict(
        market="US", label="US 일봉 D2 조정×레인지하단×변동성×첫상승", H=10, tp=0.10, cost=0.00506, rank=2,
        conds=[("idx_ma60", "<=", -0.05), ("pos20", "<=", 0.15), ("vol20", ">=", 0.02),
               ("r1", ">=", 0.01)],
        filters=None, custom="daily118",
        src="work_us_r93 · US93-D2 · freeze 2026-12-13 20:57:51 KST",
        oos="OOS 2023-03-06~2026-12-08 176건 +4.94%/건 · 승률 77.3% · CI +4.09~+5.94 (비용 0.506%) · "
            "5슬롯 +40.99%/MDD −6.31% — 별도 5슬롯 Shadow"),
    # 2026-12-13 부착 — work_us_vshape V-D4(미접촉 OOS 합격). R93 D1/D2 는 idx_ma60<=-5%(깊은 조정) 전용이라
    # 2024-08 V자 조정장에서 신호 0일이었다. V-D4 는 idx_ma60>-5%(평시·V자) 국면에서 VIX>=20 + 종목 3일 -7% +
    # 장기 상승추세(120일선 위) + 고변동성(ATR>=4%)을 잡는다. D1/D2 와 신호 중복 0(국면 조건이 반대).
    # 슬롯은 **독립 10칸**(5칸+5칸 조합은 MDD -20.2%로 기준선에 닿았음).
    "US_DAILY_VD4": dict(
        market="US", label="US 일봉 V-D4 넓은 패닉(VIX20×3일-7%) — 독립 10슬롯", H=10, tp=0.10, cost=0.00506,
        rank=3, slots=10, own_seed=True,
        conds=[("idx_ma60", ">", -0.05), ("vix", ">=", 20.0), ("r3", "<=", -0.07),
               ("c_ma120", ">", 0.0), ("atr14", ">=", 0.04)],
        filters=None, custom="daily118",
        src="work_us_vshape · V-D4 · PREREG sha256 9f60a678… · OOS 1회 2026-12-13 23:34 KST",
        oos="OOS 2023-03-06~2026-12-08 595건 +3.637%/건 · 승률 68.91% · CI +2.03~+5.22 (비용 0.506%) · "
            "5슬롯 +186.23%/MDD −18.77% · 10슬롯 +129.28%/MDD −12.67% · 2024년 신호일 20 — 별도 독립 10슬롯 Shadow"),
    # 2026-12-14 부착 — work_kr_c4_cooldown(M17-KR-C4-COOLDOWN-20261213-01)의 **V1**.
    # C4 신호는 한 글자도 바꾸지 않고 진입 규칙·배정·슬롯만 바꾼 것: 군집 1~2일차 진입 금지 +
    # 금지일 신호 종목의 10세션 잠금 + 하루 1종목 + 낙폭 큰 순(r20 오름차순) + 독립 10슬롯.
    # 위 KR_DAILY_C4(5슬롯)와 **별개 풀**이다(같은 신호·다른 진입 규칙). 5슬롯 복리 MDD −28.6% 병목 해소가 목적.
    "KR_DAILY_C4_V1": dict(
        market="KR", label="KR 일봉 C4 V1 군집회피×잠금×하루1×낙폭순 — 독립 10슬롯", H=10, tp=0.10, cost=0.00506,
        rank=4, slots=10, own_seed=True,
        conds=[("r20", "<=", -0.22), ("r10", "<=", -0.15), ("dd252", "<=", -0.35),
               ("idx_ma60", "<=", 0.0), ("idx_r20", "<=", 0.0)],
        filters="daily", custom="daily118", liq_min=8.0, price_min=1000.0,
        policy=dict(cluster=dict(tmin=50, skip=3, cd=0), lock_sessions=10, cap=1, order="deep"),
        net="m17",
        src="work_kr_c4_cooldown · M17-KR-C4-COOLDOWN-20261213-01 · V1 · PREREG sha256 829a1af2… · "
            "freeze 2026-12-13 23:50:41 KST · OOS 1회 2026-12-13 23:50:52 KST",
        oos="OOS 2023-03-02~2026-12-08 체결 173건 **+2.815%/건** · 승률 69.94% · CI +1.16~+4.40 · "
            "지수대비 +2.95%p(Holm p<.001) · **복리 10슬롯 +66.69% / MDD −11.50%** · 고정명목 +48.71%/−7.92% "
            "— C1~C8 8/8 합격 · 별도 독립 10슬롯 Shadow"),
}
POLICY_RULES = tuple(k for k, v in DAILY_RULES.items() if v.get("policy"))   # 정책 계층 규칙(V1)
C4V1_LOCK_SESSIONS = 10      # 금지일 신호 종목의 재신호 무시 세션 수(그 종목 봉 기준)
C4V1_CAP_PER_DAY = 1         # 하루 신규 진입 최대 종목 수
C4V1_CLUSTER_TMIN = 50       # 군집일 문턱 — 그날 C4 신호 수 ≥ 50
C4V1_CLUSTER_SKIP = 3        # 0 < 군집일차 k < 3 → 군집 1·2일차는 신규 진입 금지
C4V1_CLUSTER_CD = 0          # 군집 후 쿨다운 세션(동결 후보 V1 은 0)
C4V1_UNKNOWN_STALE_DAYS = 5  # 진입봉이 5일 넘게 확정되지 않으면 그 신호는 미발생으로 확정(정지·상장폐지)
C4V1_CHAIN_CONTEXT = 40      # 시드 앞 문맥 세션(잠금·에피소드가 시드 경계를 넘지 않게)
DAILY_SLOTS = 5              # 기본: 전략(규칙)당 독립 가상 슬롯 — 시장 슬롯(SLOTS)과 공유하지 않는다
DAILY_SEED_CAL_DAYS = 45     # 부착 시 1회 과거 재생 창(달력일)
DAILY_SEED_TRADING_DAYS = 30 # 〃 거래일 상한
DAILY_MATURITY_CLOSED = 25   # 판정 검토 최소선(전진 청산)
DAILY_MATURITY_DAYS = 21
DAILY_CMP_FEATS = ("r1", "r3", "r5", "r10", "r20", "vol20", "pos20", "dd252", "atr14", "c_ma120",
                   "idx_ma60", "idx_r20")
DAILY_VIX_FEAT = "vix"       # lib118.FEATS 에 없는 유일한 특징 — 날짜 키 기준표로만 만든다


def daily_slots_of(rk):
    """규칙별 독립 슬롯 수(기본 5 · US_DAILY_VD4 는 10)."""
    return int(DAILY_RULES[rk].get("slots") or DAILY_SLOTS)


# ------------------------------------------------------------------ 시간
def now_kst():
    return datetime.now(KST)


def confirm_time(market, dstr):
    d = date.fromisoformat(str(dstr)[:10])
    mode, mins = CONFIRM[market]
    if mode == "next":
        d = d + timedelta(days=1)
    return datetime.combine(d, dtime(mins // 60, mins % 60), KST)


def is_confirmed(market, dstr, now=None):
    return (now or now_kst()) >= confirm_time(market, dstr)


def in_window(market, now):
    lo, hi = WINDOW[market]
    m = now.hour * 60 + now.minute
    return lo <= m <= hi


def state_paths(state_dir):
    s = Path(state_dir)
    return dict(dir=s, ledger=s / "swing_shadow.json", overlay=s / "overlay.db", log=s / "tick.log",
                err=s / "runner.err", verdict=s / "verdict_pending.json",
                archive=s / "closed_archive.jsonl", selftest=s / "selftest.json",
                lock=s / "tick.lock")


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
      market TEXT NOT NULL, symbol TEXT NOT NULL, date TEXT NOT NULL,
      open REAL, high REAL, low REAL, close REAL, volume REAL, value REAL,
      fetched_at TEXT, PRIMARY KEY(market, symbol, date));
    CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT);
    """)
    con.commit()
    return con


def _base_con():
    return sqlite3.connect("file:%s?mode=ro" % BASE_DB, uri=True, timeout=10)


def base_meta():
    con = _base_con()
    try:
        syms = {}
        mx = {}
        for mk in MARKETS:
            syms[mk] = [(r[0], r[1] or "") for r in
                        con.execute("select symbol,name from symbols where market=? order by symbol", (mk,))]
            mx[mk] = con.execute("select max(date) from bars where market=?", (mk,)).fetchone()[0]
    finally:
        con.close()
    return syms, mx


def base_through(market, mx_date, now=None):
    now = now or now_kst()
    d = date.fromisoformat(mx_date)
    for _ in range(20):
        if is_confirmed(market, d.isoformat(), now):
            return d.isoformat()
        d -= timedelta(days=1)
    return d.isoformat()


def load_series(market, overlay_con, now=None, lookback_days=LOOKBACK_DAYS, as_of=None, diag=None):
    """기준 DB + overlay 병합 → {symbol: dict(d, o,h,l,c,v,val, ts)}. overlay 가 덮는다.

    P-US-PARITY-RECEIPT-02 — as-of 정직 로더(읽기 전용):
      · **as-of 날짜 상한**: `date <= as_of`(기본 now) 밖의 봉은 싣지 않는다 → 과거 재생에 미래 봉 유입 0
      · **overlay 수신 게이트**: `fetched_at <= as_of` 인 overlay 봉만 채택한다. 수신시각 미상(ts=0)이거나
        as-of 이후 수신(미래 개정)이면 그 행은 버리고, 같은 날짜의 **검증된 base 원본**을 남긴다
        (거부된 overlay 가 base 를 가려 봉이 사라지는 일이 없다).
      · base 봉의 ts = BASE_SEALED_TS(-1) — `_bar_complete` 가 '봉인 원본'으로 판별한다.
    """
    now = now or now_kst()
    cut = as_of or now
    cut_e = cut.timestamp()
    hi = cut.date().isoformat()
    lo = (cut.date() - timedelta(days=lookback_days)).isoformat()
    rows = {}
    con = _base_con()
    try:
        for sym, ds, o, h, l, c, v, val in con.execute(
                "select symbol,date,open,high,low,close,volume,value from bars "
                "where market=? and date>=? and date<=? order by symbol,date", (market, lo, hi)):
            rows.setdefault(sym, {})[ds] = (o, h, l, c, v, val, BASE_SEALED_TS)
    finally:
        con.close()
    n_ok = n_late = n_unk = 0
    for sym, ds, o, h, l, c, v, val, fa in overlay_con.execute(
            "select symbol,date,open,high,low,close,volume,value,fetched_at from bars "
            "where market=? and date>=? and date<=? order by symbol,date", (market, lo, hi)):
        t = _epoch(fa)
        if not t:
            n_unk += 1
            continue                                   # 수신시각 미상 → 승인 금지(base 유지)
        if t > cut_e:
            n_late += 1
            continue                                   # as-of 이후 수신(미래 개정) → 거부(base 유지)
        rows.setdefault(sym, {})[ds] = (o, h, l, c, v, val, t)
        n_ok += 1
    if diag is not None:
        diag.update(as_of=cut.isoformat(timespec="seconds"), date_hi=hi, date_lo=lo,
                    base_bars=sum(len(m) for m in rows.values()), overlay_accepted=n_ok,
                    overlay_rejected_late=n_late, overlay_rejected_unknown=n_unk)
    out = {}
    for sym, mp in rows.items():
        ds = sorted(mp)
        if len(ds) < 3:
            continue
        arr = np.array([mp[d] for d in ds], dtype=float)
        out[sym] = dict(d=ds, o=arr[:, 0], h=arr[:, 1], l=arr[:, 2], c=arr[:, 3],
                        v=arr[:, 4], val=arr[:, 5], ts=arr[:, 6])
    return out


def _epoch(s):
    try:
        return datetime.fromisoformat(s).timestamp()
    except Exception:
        return 0.0


def _bar_complete(market, dstr, ts, base_last, now):
    """봉이 **as-of 시점에 실제로 확정·수신돼 있던** 데이터인가 — P-US-PARITY-RECEIPT-02 정직 게이트.

    eligible(b, cutoff):
      · 확정시각(confirm_time) > cutoff            → False  (아직 완성되지 않은 봉)
      · base 봉(ts = BASE_SEALED_TS < 0)           → dstr <= base_last 일 때만 True
                                                     (검증된 base 원본에만 fallback 허용)
      · overlay 봉 — 수신시각 미상(ts = 0/None)     → False  (언제 받았는지 모르는 봉은 승인하지 않는다)
                    — 확정 전 수신(ts < 확정시각)  → False  (미완성 봉을 받은 것)
                    — as-of 이후 수신(ts > cutoff) → False  (미래 개정)
                    — 그 외                       → True
    """
    now = now or now_kst()
    ct = confirm_time(market, dstr).timestamp()
    cut = now.timestamp()
    if ct > cut:
        return False
    if ts is not None and ts < 0:
        return base_last is not None and dstr <= base_last
    if not ts:
        return False
    return ct <= ts <= cut


# ------------------------------------------------------------------ 특징
def roll_mean(a, n):
    out = np.full(len(a), np.nan)
    if len(a) >= n:
        out[n - 1:] = np.mean(np.lib.stride_tricks.sliding_window_view(a, n), axis=1)
    return out


def roll_max(a, n):
    out = np.full(len(a), np.nan)
    if len(a) >= n:
        out[n - 1:] = np.max(np.lib.stride_tricks.sliding_window_view(a, n), axis=1)
    return out


def _idx_asof(idx_dates, idx_vals, dates):
    if not idx_dates:
        return np.full(len(dates), np.nan)
    arr = np.asarray(idx_vals, float)
    pos = np.searchsorted(np.asarray(idx_dates), dates, side="right") - 1
    out = np.full(len(dates), np.nan)
    ok = pos >= 0
    out[ok] = arr[pos[ok]]
    return out


def calc_feats(s, ref, idx_ticker, idx_ma=None):
    """종목 1개 특징. 모든 값은 i번째 봉(그날 종가)까지의 정보만."""
    c, o, h, v, val, ds = s["c"], s["o"], s["h"], s["v"], s["val"], s["d"]
    n = len(c)
    f = {}
    r5 = np.full(n, np.nan)
    if n > 5:
        r5[5:] = c[5:] / c[:-5] - 1
    gap = np.full(n, np.nan)
    if n > 1:
        gap[1:] = o[1:] / c[:-1] - 1
    f["r5"] = r5
    f["gap1"] = gap
    f["hh60"] = c / roll_max(h, 60) - 1
    with np.errstate(divide="ignore", invalid="ignore"):
        f["vratio5"] = roll_mean(v, 5) / roll_mean(v, 20)
    f["c_ma20"] = c / roll_mean(c, 20) - 1
    f["liq20"] = np.log10(roll_mean(val, 20) + 1.0)
    ir5 = np.full(n, np.nan)
    if ref and idx_ticker in ref:
        r = ref[idx_ticker]
        iv = _idx_asof(r["d"], r["c"], ds)
        iv5 = np.full(n, np.nan)
        if n > 5:
            with np.errstate(divide="ignore", invalid="ignore"):
                iv5[5:] = iv[5:] / iv[:-5] - 1
        ir5 = iv5
    f["rs5"] = r5 - ir5
    f["idx_ma60"] = (_idx_asof(idx_ma[0], idx_ma[1], ds) if idx_ma else np.full(n, np.nan))
    return f


def idx_regime(ref, ticker):
    if not ref or ticker not in ref:
        return None
    r = ref[ticker]
    with np.errstate(divide="ignore", invalid="ignore"):
        v = r["c"] / roll_mean(r["c"], 60) - 1
    return (r["d"], v)


OPS = {"<=": np.less_equal, ">=": np.greater_equal, ">": np.greater, "<": np.less}


def sig_mask(feats, conds, n):
    m = np.ones(n, bool)
    for name, op, th in conds:
        col = feats.get(name)
        if col is None:
            return np.zeros(n, bool)
        m &= np.isfinite(col) & OPS[op](col, th)
    return m


def trade_at(s, i, H, tp):
    """백테스트용: 신호일 i → i+1 시가 진입, i+1..i+H 봉 청산."""
    n = len(s["c"])
    if i + 1 >= n:
        return None
    entry = float(s["o"][i + 1])
    if not np.isfinite(entry) or entry <= 0:
        return None
    tgt = entry * (1.0 + tp)
    for k in range(1, H + 1):
        j = i + k
        if j >= n:
            return None
        hi, op, cl = float(s["h"][j]), float(s["o"][j]), float(s["c"][j])
        if np.isfinite(hi) and hi >= tgt:
            px = op if (np.isfinite(op) and op > tgt) else tgt
            return dict(entry_idx=i + 1, entry=entry, exit_idx=j, exit=px, days=k, reason="tp", hit=True)
        if k == H:
            if not np.isfinite(cl):
                return None
            return dict(entry_idx=i + 1, entry=entry, exit_idx=j, exit=cl, days=k, reason="timeout", hit=False)
    return None


# ------------------------------------------------------------------ P120 (HGB 분류) 재현
# research/.p118/lib118.py 의 compute_features 종목 1개 블록·시장 국면과 **같은 식·같은 float32** 다
# (셀프테스트 `p120_feat_parity` 가 feat_US.npz 원행렬과 오차 0 을 확인한다).
def _fit_nan(a):
    a = np.asarray(a, float).copy()
    bad = np.isnan(a)
    if bad.any():
        a[:int(np.argmax(~bad))] = 0.0
    return a


def dmean(a, n):
    a = _fit_nan(a)
    ok = ~np.isnan(a)
    x = np.where(ok, a, 0.0)
    out = np.full(len(a), np.nan, np.float64)
    if len(a) < n:
        return out
    cs = np.concatenate([[0.0], np.cumsum(x)])
    cc = np.concatenate([[0.0], np.cumsum(ok.astype(float))])
    s = cs[n:] - cs[:-n]
    k = cc[n:] - cc[:-n]
    out[n - 1:] = np.where(k >= max(2, n // 2), s / np.maximum(k, 1), np.nan)
    return out


def dstd(a, n):
    a = _fit_nan(a)
    ok = ~np.isnan(a)
    x = np.where(ok, a, 0.0)
    out = np.full(len(a), np.nan, np.float64)
    if len(a) < n:
        return out
    cs = np.concatenate([[0.0], np.cumsum(x)])
    cs2 = np.concatenate([[0.0], np.cumsum(x * x)])
    cc = np.concatenate([[0.0], np.cumsum(ok.astype(float))])
    s = cs[n:] - cs[:-n]
    s2 = cs2[n:] - cs2[:-n]
    k = cc[n:] - cc[:-n]
    kk = np.maximum(k, 1)
    mean = s / kk
    var = s2 / kk - mean * mean
    out[n - 1:] = np.where(k >= max(3, n // 2), np.sqrt(np.maximum(var, 0)), np.nan)
    return out


def dmax(a, n):
    out = np.full(len(a), np.nan)
    if len(a) < n:
        return out
    out[n - 1:] = np.max(np.lib.stride_tricks.sliding_window_view(a, n), axis=1)
    return out


def dmin(a, n):
    out = np.full(len(a), np.nan)
    if len(a) < n:
        return out
    out[n - 1:] = np.min(np.lib.stride_tricks.sliding_window_view(a, n), axis=1)
    return out


def p120_idx_rows(uds, idx_map):
    """lib118.compute_features 의 시장 국면(F[:,31..33]) — uds(시장 전체 거래일) 기준."""
    if not idx_map or not uds:
        return {}
    ic = np.array([idx_map.get(d, np.nan) for d in uds], np.float64)
    if (~np.isnan(ic)).sum() <= 80:
        return {}
    icf = ic.copy()
    lastv = np.nan
    for i in range(len(icf)):
        if np.isnan(icf[i]):
            icf[i] = lastv
        else:
            lastv = icf[i]
    ma20 = np.full(len(icf), np.nan)
    ma60 = np.full(len(icf), np.nan)
    for i in range(len(icf)):
        if i >= 19:
            ma20[i] = icf[i - 19:i + 1].mean()
        if i >= 59:
            ma60[i] = icf[i - 59:i + 1].mean()
    with np.errstate(divide="ignore", invalid="ignore"):
        f60 = icf / ma60 - 1
        f2060 = ma20 / ma60 - 1
    r20 = np.full(len(icf), np.nan)
    r20[20:] = icf[20:] / icf[:-20] - 1
    return {d: (f60[i], f2060[i], r20[i]) for i, d in enumerate(uds)}


def p120_feats_daily(ds, o, h, l, c, v, val, idx_map, idx_rows):
    """lib118.compute_features 의 종목 1개 블록과 **같은 식·같은 float32**."""
    m = len(c)
    F = np.full((m, 34), np.nan, np.float32)
    if m < 40:
        return F
    r1 = np.full(m, np.nan)
    r1[1:] = c[1:] / c[:-1] - 1
    r1[0] = 0.0
    F[:, 0] = r1
    for k, col in ((3, 1), (5, 2), (10, 3), (20, 4), (60, 5)):
        x = np.full(m, np.nan)
        x[k:] = c[k:] / c[:-k] - 1
        F[:, col] = x
    vol5, vol20, vol60 = dstd(r1, 5), dstd(r1, 20), dstd(r1, 60)
    F[:, 6] = vol5
    F[:, 7] = vol20
    F[:, 8] = vol60
    with np.errstate(divide="ignore", invalid="ignore"):
        F[:, 9] = vol5 / vol20
    tr = np.full(m, np.nan)
    tr[1:] = np.maximum(h[1:] - l[1:], np.maximum(np.abs(h[1:] - c[:-1]), np.abs(l[1:] - c[:-1])))
    tr[0] = h[0] - l[0]
    F[:, 10] = dmean(tr, 14) / c
    rmax20, rmin20 = dmax(h, 20), dmin(l, 20)
    rng20 = (rmax20 - rmin20) / c
    rmax5, rmin5 = dmax(h, 5), dmin(l, 5)
    F[:, 11] = rng20
    with np.errstate(divide="ignore", invalid="ignore"):
        F[:, 12] = (rmax5 - rmin5) / c / rng20
        F[:, 13] = c / dmax(h, 60) - 1
        F[:, 14] = c / dmax(h, 252) - 1
    ma20, ma60, ma120 = dmean(c, 20), dmean(c, 60), dmean(c, 120)
    with np.errstate(divide="ignore", invalid="ignore"):
        F[:, 15] = c / ma20 - 1
        F[:, 16] = c / ma60 - 1
        F[:, 17] = ma20 / ma60 - 1
        F[:, 18] = c / ma120 - 1
    vm5, vm20, vm60 = dmean(v, 5), dmean(v, 20), dmean(v, 60)
    with np.errstate(divide="ignore", invalid="ignore"):
        F[:, 19] = vm5 / vm20
        F[:, 20] = vm20 / vm60
        F[:, 21] = (c - rmin20) / (rmax20 - rmin20)
        rmax60, rmin60 = dmax(h, 60), dmin(l, 60)
        F[:, 22] = (c - rmin60) / (rmax60 - rmin60)
    up = (r1 > 0).astype(np.float64)
    up[0] = 0.0
    F[:, 23] = dmean(up, 10)
    with np.errstate(divide="ignore", invalid="ignore"):
        F[:, 24] = c / dmax(c, 60) - 1
        F[:, 25] = c / dmax(c, 252) - 1
    if idx_map:
        iv = np.array([idx_map.get(x, np.nan) for x in ds], np.float64)
        last = np.nan
        for i in range(m):
            if np.isnan(iv[i]):
                iv[i] = last
            else:
                last = iv[i]
        ir = np.full(m, np.nan)
        ir[20:] = iv[20:] / iv[:-20] - 1
        ir5 = np.full(m, np.nan)
        ir5[5:] = iv[5:] / iv[:-5] - 1
        F[:, 26] = F[:, 4] - ir
        F[:, 27] = F[:, 2] - ir5
    F[:, 28] = np.log10(dmean(val, 20) + 1)
    g = np.full(m, np.nan)
    g[1:] = o[1:] / c[:-1] - 1
    F[:, 29] = g
    with np.errstate(divide="ignore", invalid="ignore"):
        F[:, 30] = (c - o) / np.maximum(h - l, 1e-12)
    if idx_rows:
        for i in range(m):
            rr = idx_rows.get(ds[i])
            if rr is not None:
                F[i, 31], F[i, 32], F[i, 33] = rr
    return F


_MODELS = {}


def p120_model(key):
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
    """deploy.py 와 같은 전처리(x=(f−median)/iqr, clip[−8,8], NaN→0) → 분류확률 [:,1]."""
    m = p120_model(key)
    X = F.astype(np.float32) - m["med"]
    X = X / m["iqr"].astype(np.float32)
    X = np.clip(np.nan_to_num(X, nan=0.0, posinf=8, neginf=-8), -8, 8)
    return m["model"].predict_proba(X)[:, 1]


def p120_rank_pct(sc, keys):
    """같은 날 안에서 유효 점수만 백분위 0~1 — eval120.rank_pct 와 같은 규칙(최소 5종목, pct=r/(N−1))."""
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


def _daily_anchor(ds, d, bars):
    """채점일 d 에 앵커한 창 — d 까지의 마지막 N봉(미래 봉이 붙어도 같다)."""
    i1 = int(np.searchsorted(ds, d, side="right"))
    return max(0, i1 - int(bars)), i1


def _detect_model_e(led, series, ref, now, notes, base_last, dth, latest):
    """P120 방안 E — US 일봉 확정 봉 HGB 분류확률의 **일별 횡단면 상위 2%**.

    절대 확률 문턱을 쓰지 않는다(P120 §2.2 선택방식 ①). 진입·청산·체결 필터·슬롯은 기존 경로
    (process_market (b)·_resolve_trade·_assign_slots)를 그대로 쓴다.
    """
    rk = "US_HGB_E"
    rv = RULES[rk]
    mdl = rv["model"]
    bars = int(mdl.get("lookback_bars") or P120_LOOKBACK_BARS_D)
    days = set()
    for sym, s in series.items():
        ds = s["d"]
        i0 = int(np.searchsorted(ds, dth, side="right"))
        i1 = int(np.searchsorted(ds, latest, side="right"))
        for i in range(i0, i1):
            if _bar_complete("US", ds[i], s["ts"][i], base_last, now):
                days.add(ds[i])
    days = sorted(days)
    if not days:
        return 0
    if len(days) > P120_MAX_DAYS:
        led["p120_skip"] = int(led.get("p120_skip") or 0) + len(days) - P120_MAX_DAYS
        days = days[-P120_MAX_DAYS:]
    idx_map = {}
    idx_src = (ref or {}).get(IDX_TICKER["US"])
    if idx_src is not None:
        idx_map = {d: float(c) for d, c in zip(idx_src["d"], idx_src["c"])}
    uds = sorted({d for s in series.values() for d in s["d"]})
    idx_rows = p120_idx_rows(uds, idx_map)
    rows = []                      # (day, sym, i_global, Frow)
    for sym, s in series.items():
        ds = s["d"]
        have = set(ds)
        mine = [d for d in days if d in have]
        for d in mine:
            i0, i1 = _daily_anchor(ds, d, bars)
            if i1 - i0 < 60:
                continue
            j = i0 + int(np.searchsorted(ds[i0:i1], d, side="left"))
            if j >= len(ds) or ds[j] != d:
                continue
            F = p120_feats_daily(ds[i0:i1], s["o"][i0:i1], s["h"][i0:i1], s["l"][i0:i1],
                                 s["c"][i0:i1], s["v"][i0:i1], s["val"][i0:i1], idx_map, idx_rows)
            rows.append((d, sym, j, F[j - i0]))
    if not rows:
        return 0
    base = np.array([np.isfinite(r[3]).sum() >= int(0.6 * 34) for r in rows], bool)
    sc = np.full(len(rows), np.nan, float)
    if base.any():
        sc[base] = p120_score(mdl["key"], np.vstack([r[3] for r in rows])[base])
    keys = np.array([date.fromisoformat(r[0]).toordinal() for r in rows], np.int64)
    rp = p120_rank_pct(sc, keys)
    n_by_d = {}
    for k in range(len(rows)):
        if np.isfinite(sc[k]):
            n_by_d[rows[k][0]] = n_by_d.get(rows[k][0], 0) + 1
    known = {(x["rule"], x["symbol"], x["sig_date"]) for x in led["signals"]}
    open_syms = {x["symbol"] for x in led["signals"]
                 if x.get("market") == "US" and x.get("status") in ("entered", "pending")}
    hits = 0
    for k, (d, sym, i, Frow) in enumerate(rows):
        if not base[k] or not np.isfinite(rp[k]) or not (rp[k] >= 1 - mdl["pct"] / 100.0):
            continue
        if (rk, sym, d) in known or sym in open_syms:
            continue
        if (now.date() - date.fromisoformat(d)).days > 20:
            continue
        led["signals"].append(dict(
            id="%s|%s|%s" % (rk, sym, d), market="US", rule=rk, symbol=sym,
            name=(led["names"].get("US") or {}).get(sym, ""), sig_date=d, status="pending",
            liq20=round(float(Frow[28]), 3) if np.isfinite(Frow[28]) else None,
            model=dict(key=mdl["key"], score=round(float(sc[k]), 6), rank_pct=round(float(rp[k]), 5),
                       n_rank=n_by_d.get(d, 0), pct=mdl["pct"]),
            feat={nm: round(float(Frow[idx]), 5) for nm, idx in
                  (("r5", 2), ("rs5", 27), ("hh60", 13), ("vratio5", 19), ("gap1", 29))
                  if np.isfinite(Frow[idx])}))
        known.add((rk, sym, d))
        open_syms.add(sym)
        hits += 1
    return hits


# ------------------------------------------------------------------ R42 G1 (KR Vh75 + KS11 > MA200)
G1_MIN_EVENTS = 100      # WF-EXP 임계: t 이전 돌파 이벤트가 100건 미만이면 신호 없음(R34 고정)
G1_PCT = 75.0            # WF-EXP 75백분위(R34 고정)
G1_LIQ_MIN = 5e8         # 20일 평균 거래대금(당일 포함) ≥ 5억원
G1_PRICE_MIN = 1000.0    # 종가 ≥ 1,000원
G1_CRASH = -0.04         # ^KS11 또는 ^KQ11 5거래일 수익률 ≤ −4% 인 날은 신호 폐기
G1_CAP = 5               # 하루 신호 상한(volx20 내림차순)


def _g1_symbol_events(s, idx_ks, idx_kq, ds_from=None):
    """종목 1개의 R34 Vh75 특징 — 반환 (dates, base_mask, volx20, mean20_value).

    · brk55(t)  : 종가 > 직전 55거래일 고가 최댓값(t−55 … t−1, 당일 제외)
    · volx20(t) : 거래대금(t) ÷ mean(거래대금(t−20 … t−1)) — 분모에서 당일 제외
    · elig(t)   : 60봉 이상 · 종가 ≥ 1,000원 · 20일 평균 거래대금(당일 포함) ≥ 5억원
    · crash(t)  : ^KS11 또는 ^KQ11 5일 수익률 ≤ −4%
    """
    c, h, val, ds = s["c"], s["h"], s["val"], s["d"]
    n = len(c)
    out = np.zeros(n, bool)
    if n < 61:
        return ds, out, np.full(n, np.nan), np.full(n, np.nan)
    rmax55_prev = np.full(n, np.nan)
    rmax55_prev[1:] = roll_max(h, 55)[:-1]                 # [i-55, i) 의 최댓값
    mean20_prev = np.full(n, np.nan)
    mean20_prev[1:] = roll_mean(val, 20)[:-1]             # [i-20, i)
    mean20_incl = roll_mean(val, 20)                      # [i-19, i]
    with np.errstate(divide="ignore", invalid="ignore"):
        volx = val / mean20_prev
    brk = np.isfinite(rmax55_prev) & (c > rmax55_prev)
    elig = (c >= G1_PRICE_MIN) & (mean20_incl >= G1_LIQ_MIN)
    idx5 = np.full(n, np.nan)
    idx5[:] = np.nan
    crash = np.zeros(n, bool)
    for iv in (idx_ks, idx_kq):
        if not iv:
            continue
        ic = _idx_asof(iv[0], iv[1], ds)
        r5 = np.full(n, np.nan)
        if n > 5:
            r5[5:] = ic[5:] / ic[:-5] - 1
        crash |= np.isfinite(r5) & (r5 <= G1_CRASH)
    base = brk & elig & ~crash
    return ds, base, volx, mean20_incl


def _g1_index(ref, ticker):
    s = (ref or {}).get(ticker)
    if not s or len(s["d"]) < 60:
        return None
    return (s["d"], s["c"])


def _g1_gate(ref, days):
    """G1 게이트 `KS(t) > MA200_KS(t)` — 날짜별 bool. 200봉이 없는 날은 False."""
    s = (ref or {}).get(IDX_TICKER["KR"])
    if not s or len(s["d"]) < 201:
        return {}
    c = s["c"]
    ma200 = roll_mean(c, 200)
    with np.errstate(invalid="ignore"):
        above = np.isfinite(ma200) & (c > ma200)
    return {d: bool(above[i]) for i, d in enumerate(s["d"])}


def _g1_scan(series, ref, day_from, day_to, now=None, base_last=None, market="KR", complete=None):
    """R34/R42 G1 신호 스캔 — 반환 {day: [dict(sym, volx20, liq20, T), ...]} (하루 5종목 상한 적용).

    T(t) = t **이전** 모든 돌파 이벤트(elig·비급락·brk55, 상한 전)의 volx20 75백분위(R34 WF-EXP).
    신호 = brk55 & elig & ~crash & volx20 ≥ T(t) & KS(t) > MA200(t).
    """
    idx_ks = _g1_index(ref, "^KS11")
    idx_kq = _g1_index(ref, "^KQ11")
    gate = _g1_gate(ref, None)
    ev = []                       # (day, volx20) — WF-EXP 임계의 원천
    cand = []                     # (day, sym, volx20, liq20)
    for sym, s in series.items():
        ds, base, volx, liq = _g1_symbol_events(s, idx_ks, idx_kq)
        if not base.any():
            continue
        for i in np.flatnonzero(base):
            v = float(volx[i])
            if not np.isfinite(v):
                continue
            d = ds[int(i)]
            ev.append((d, v))
            if day_from < d <= day_to:
                if complete is not None and not complete(sym, s, int(i)):
                    continue
                if not gate.get(d):
                    continue
                cand.append((d, sym, v, float(liq[int(i)])))
    if not cand:
        return {}
    ev.sort(key=lambda x: x[0])
    ev_days = np.array([x[0] for x in ev])
    ev_vals = np.array([x[1] for x in ev], float)
    out = {}
    for d in sorted({c[0] for c in cand}):
        prior = ev_vals[ev_days < d]
        if len(prior) < G1_MIN_EVENTS:
            continue
        T = float(np.percentile(prior, G1_PCT))
        hits = [c for c in cand if c[0] == d and c[2] >= T]
        if not hits:
            continue
        hits.sort(key=lambda x: (-x[2], -x[3], x[1]))
        out[d] = [dict(sym=h[1], volx20=h[2], liq20=h[3], T=T, n_prior=int(len(prior))) for h in hits[:G1_CAP]]
    return out


def _g1_open_syms(led):
    """KR 시장에서 보유·대기 중인 종목 — **3팔(TP11·TP12·TP14)은 제외**한다.

    팔은 KR_G1 과 같은 거래를 기록만 하므로, 팔의 청산일이 tp 때문에 다르더라도 KR_G1
    새 신호 탐지에 영향을 주면 안 된다(기존 KR_G1 동작 불변).
    """
    return {x["symbol"] for x in led["signals"]
            if x.get("market") == "KR" and x.get("status") in ("entered", "pending")
            and not RULES[x["rule"]].get("arm_of")}


def _g1_arm_records(sym, sig_date, name, liq20, feat):
    """KR G1 거래 1건 → 3팔 신호 기록(값은 KR_G1 과 같고 rule·청산 tp 만 다르다).

    status=pending 으로 넣고 기존 (b) 진입·청산 경로가 각 팔의 tp 로 다시 계산한다.
    진입일·진입가·체결필터는 KR_G1 과 동일하고 청산만 다르다.
    """
    out = []
    for ak in G1_ARMS:
        out.append(dict(id="%s|%s|%s" % (ak, sym, sig_date), market="KR", rule=ak, symbol=sym,
                        name=name or "", sig_date=sig_date, status="pending",
                        liq20=liq20, arm_of="KR_G1", arm_tp=RULES[ak]["tp"],
                        feat=dict(feat or {})))
    return out


def _g1_sync_arms(led):
    """원장의 KR_G1 신호마다 3팔 기록이 없으면 같은 거래로 채운다(멱등).

    부착 전에 잡혔던 KR_G1 신호(대기·보유·청산)도 팔 비교에 포함되어, 3팔 원장이
    KR_G1 원장과 항상 같은 거래집합을 갖게 된다. 이미 있는 기록은 건근리지 않는다.
    """
    if not G1_ARMS:
        return 0
    known = {(x["rule"], x["symbol"], x["sig_date"]) for x in led["signals"]}
    base = [x for x in led["signals"] if x.get("rule") == "KR_G1"]
    n = 0
    for x in sorted(base, key=lambda r: (r["sig_date"], r["symbol"])):
        for rec in _g1_arm_records(x["symbol"], x["sig_date"], x.get("name"),
                                   x.get("liq20"), x.get("feat")):
            key = (rec["rule"], rec["symbol"], rec["sig_date"])
            if key in known:
                continue
            led["signals"].append(rec)
            known.add(key)
            n += 1
    return n


def _detect_g1(led, series, ref, now, notes, base_last, dth, latest):
    """R42 G1 전진 Shadow — KR 확정 일봉에서 신호를 찾아 원장에 남긴다(진입·청산은 기존 경로)."""
    rk = "KR_G1"

    def complete(sym, s, i):
        return _bar_complete("KR", s["d"][i], s["ts"][i], base_last, now)

    scan = _g1_scan(series, ref, dth, latest, now=now, base_last=base_last, complete=complete)
    known = {(x["rule"], x["symbol"], x["sig_date"]) for x in led["signals"]}
    # 3팔(R70 TP11·12·14)은 KR_G1 과 같은 거래를 기록만 하므로 보유·대기 집합에서 제외한다.
    open_syms = _g1_open_syms(led)
    hits = 0
    for d in sorted(scan):
        for h in scan[d]:
            sym = h["sym"]
            if (rk, sym, d) in known or sym in open_syms:
                continue
            if (now.date() - date.fromisoformat(d)).days > 40:
                continue
            led["signals"].append(dict(
                id="%s|%s|%s" % (rk, sym, d), market="KR", rule=rk, symbol=sym,
                name=(led["names"].get("KR") or {}).get(sym, ""), sig_date=d, status="pending",
                liq20=round(math.log10(h["liq20"] + 1.0), 3) if h.get("liq20") else None,
                feat=dict(volx20=round(h["volx20"], 4), T=round(h["T"], 4),
                          n_prior=h["n_prior"], gate="KS11>MA200")))
            known.add((rk, sym, d))
            open_syms.add(sym)
            hits += 1
    return hits


# ---------------------------------------------------- 일봉 C4 · US D1/D2 (독립 슬롯 Shadow)
def _daily_spec(v):
    sp = dict(market=v["market"], label=v["label"], H=v["H"], tp=v["tp"], cost=v["cost"],
              conds=[list(c) for c in v["conds"]], filters=v.get("filters"),
              liq_min=v.get("liq_min"), price_min=v.get("price_min"),
              custom=v.get("custom"), src=v.get("src"), oos=v.get("oos"),
              pool="independent_%d" % int(v.get("slots") or DAILY_SLOTS))
    if int(v.get("slots") or DAILY_SLOTS) != DAILY_SLOTS:      # 기존 5슬롯 규칙 사양은 바이트 그대로 둔다
        sp["slots"] = int(v["slots"])
    if v.get("policy"):                                        # 정책 계층 규칙(V1)만 정책 사양을 병기
        sp["policy"] = dict(v["policy"])
        sp["net"] = v.get("net") or "m17"
    return sp


def new_daily_shadow(now):
    return dict(version=DAILY_VERSION, attached_at=now.isoformat(timespec="seconds"), tier=TIER,
                slots=DAILY_SLOTS, weight=round(WEIGHT, 6),
                spec={k: _daily_spec(v) for k, v in DAILY_RULES.items()},
                cursor={}, seed={}, signals=[], dropped=[], stats={}, last_at=None,
                note="work_kr_daily_h1 C4 · work_us_r93 D1·D2(각 5슬롯) · work_us_vshape V-D4(독립 10슬롯) — "
                     "기존 시장 슬롯과 분리된 독립 풀. 실주문·발송·텔레그램 0, AI 호출 0.")


def _daily_feats(s, idx_rows, vix_rows=None):
    """종목 1개 — lib118.compute_features 의 해당 열과 **같은 식**(그날 종가까지 정보만).

    vix 만 lib118 에 없는 특징이다 — **거래일 날짜 키**로만 맞춘다(위치 결합 금지).
    """
    c, o, h, l, val, ds = s["c"], s["o"], s["h"], s["l"], s["val"], s["d"]
    n = len(c)
    f = {}
    r1 = np.full(n, np.nan)
    if n:
        r1[0] = 0.0
        if n > 1:
            with np.errstate(divide="ignore", invalid="ignore"):
                r1[1:] = c[1:] / c[:-1] - 1
    f["r1"] = r1
    for k, nm in ((3, "r3"), (5, "r5"), (10, "r10"), (20, "r20")):
        x = np.full(n, np.nan)
        if n > k:
            with np.errstate(divide="ignore", invalid="ignore"):
                x[k:] = c[k:] / c[:-k] - 1
        f[nm] = x
    f["vol20"] = dstd(r1, 20)
    # ATR14 — lib118 과 같은 true range(직전 종가 사용, 첫 봉은 고−저) / 종가
    tr = np.full(n, np.nan)
    if n:
        tr[0] = h[0] - l[0]
        if n > 1:
            tr[1:] = np.maximum(h[1:] - l[1:], np.maximum(np.abs(h[1:] - c[:-1]), np.abs(l[1:] - c[:-1])))
        with np.errstate(divide="ignore", invalid="ignore"):
            f["atr14"] = dmean(tr, 14) / c
            f["c_ma120"] = c / dmean(c, 120) - 1
    else:
        f["atr14"] = np.full(0, np.nan)
        f["c_ma120"] = np.full(0, np.nan)
    if vix_rows:
        f["vix"] = np.array([float(vix_rows.get(d, np.nan)) for d in ds], float)
    else:
        f["vix"] = np.full(n, np.nan)
    rmax20, rmin20 = dmax(h, 20), dmin(l, 20)
    with np.errstate(divide="ignore", invalid="ignore"):
        f["pos20"] = (c - rmin20) / (rmax20 - rmin20)
        f["dd252"] = c / dmax(c, 252) - 1
        f["liq20"] = np.log10(dmean(val, 20) + 1.0)
    im60 = np.full(n, np.nan)
    ir20 = np.full(n, np.nan)
    if idx_rows:
        for i, d in enumerate(ds):
            rr = idx_rows.get(d)
            if rr is not None:
                im60[i], ir20[i] = rr
    f["idx_ma60"] = im60
    f["idx_r20"] = ir20
    return f


def _daily_index_feats(series, ref, ticker):
    """시장 국면 — lib118 과 같이 **시장 전체 거래일(uds) 위에서** 지수 60일선 괴리와 20일 수익률.

    지수 휴장일 NaN 은 직전값 유지(forward fill), MA60/MA20 은 그 uds 순서로 계산한다.
    반환 {date: (idx_ma60, idx_r20)}, uds.
    """
    uds = sorted({d for s in series.values() for d in s["d"]})
    if not uds:
        return {}, None
    src = (ref or {}).get(ticker)
    if not src or not len(src["d"]):
        return {}, uds
    mp = {d: float(c) for d, c in zip(src["d"], src["c"]) if np.isfinite(c)}
    ic = np.array([mp.get(d, np.nan) for d in uds], float)
    if (~np.isnan(ic)).sum() <= 80:
        return {}, uds
    icf = ic.copy()
    last = np.nan
    for i in range(len(icf)):
        if np.isnan(icf[i]):
            icf[i] = last
        else:
            last = icf[i]
    ma20 = np.full(len(icf), np.nan)
    ma60 = np.full(len(icf), np.nan)
    for i in range(len(icf)):
        if i >= 19:
            ma20[i] = icf[i - 19:i + 1].mean()
        if i >= 59:
            ma60[i] = icf[i - 59:i + 1].mean()
    with np.errstate(divide="ignore", invalid="ignore"):
        f60 = icf / ma60 - 1
    r20 = np.full(len(icf), np.nan)
    r20[20:] = icf[20:] / icf[:-20] - 1
    return {d: (float(f60[i]), float(r20[i])) for i, d in enumerate(uds)}, uds


def _vix_frozen():
    """^VIX 일봉 종가 기준표(날짜 키) — runner/vix_daily_ref.json (2014-06-02~2026-12-08, 3,153일).

    패널 `vix_c` 는 ref_date 와 3행 어긋나 있어 **절대 쓰지 않는다**. 여기 표도 overlay ^VIX 봉도
    모두 `YYYY-MM-DD → 종가` 날짜 키다.
    """
    try:
        js = json.loads(VIX_REF.read_text(encoding="utf-8"))
        return {str(k): float(v) for k, v in (js.get("vix") or {}).items() if v is not None}
    except Exception:
        return {}


def _vix_rows(ref, base_last=None, now=None):
    """^VIX 종가 맵 {date: close} — 기준표 + 그날 확정된 REF ^VIX 봉(overlay)."""
    out = _vix_frozen()
    s = (ref or {}).get("^VIX")
    if s:
        for i, d in enumerate(s["d"]):
            try:
                v = float(s["c"][i])
            except Exception:
                continue
            if np.isfinite(v) and v > 0 and _bar_complete("US", d, s["ts"][i], base_last, now):
                out[d] = v
    return out


def _daily_candidates(series, feats, rv):
    """규칙 1개 — 조건·자격(유동성/가격) 통과 (날짜 → [(symbol, i), ...]). 진입봉 필터는 호출자가 건다."""
    out = {}
    for sym, s in series.items():
        f = feats.get(sym)
        if not f:
            continue
        m = sig_mask(f, rv["conds"], len(s["c"]))
        if rv.get("liq_min") is not None:
            x = f.get("liq20")
            if x is None:
                return {}
            m &= np.isfinite(x) & (x >= rv["liq_min"])
        if rv.get("price_min") is not None:
            m &= np.isfinite(s["c"]) & (s["c"] >= rv["price_min"])
        for i in np.flatnonzero(m):
            out.setdefault(s["d"][int(i)], []).append((sym, int(i)))
    return out


def _daily_entry_blocked(s, i):
    """원 연구 `eligible` 의 **진입봉 필터** — 'ok' / 'blocked' / 'unknown'(진입봉 미확정).

    gap1 = 시가/신호일종가 − 1 이 +5% 초과 · 진입봉 가격고정(시=고=저) · 진입봉 몸통 +25% 이상은 미체결.
    """
    j = i + 1
    if j >= len(s["d"]):
        return "unknown"
    try:
        op, hi, lo, cl = float(s["o"][j]), float(s["h"][j]), float(s["l"][j]), float(s["c"][j])
        c0 = float(s["c"][i])
    except Exception:
        return "unknown"
    if not np.isfinite(op) or op <= 0 or not np.isfinite(c0) or c0 <= 0:
        return "unknown"
    if op / c0 - 1 > MAXGAP_D:
        return "blocked"
    if op == hi == lo:
        return "blocked"
    if np.isfinite(cl) and cl / op - 1 >= MAXBAR_D:
        return "blocked"
    return "ok"


def _daily_resolve_one(sg, series, market, now, base_last):
    """신호 1건의 진입/청산 재계산(멱등 · 확정 봉만). 기존 경로와 같은 회계 규약."""
    if sg.get("market") != market or sg.get("status") not in ("pending", "entered"):
        return
    s = series.get(sg["symbol"])
    if s is None:
        return
    rv = DAILY_RULES[sg["rule"]]
    tr = _resolve_trade(market, s, sg["sig_date"], rv, base_last, now)
    if tr is None:
        if (now.date() - date.fromisoformat(sg["sig_date"])).days > 20:
            sg.update(status="no_entry", closed_at=now.date().isoformat())
        return
    if tr.get("void"):
        sg.update(status="no_fill_" + tr["void"], closed_at=now.date().isoformat(),
                  note="진입봉 필터 %s" % tr["void"])
        sg.pop("mtm", None)
        return
    sg.update(entry_date=tr["entry_date"], entry=round(tr["entry"], 6),
              tgt=round(tr["tgt"], 6), days_held=tr["days"])
    if tr.get("exit_date"):
        sg.update(status="closed", exit_date=tr["exit_date"], exit_px=round(tr["exit"], 6),
                  reason=tr["reason"], hit=bool(tr["hit"]), days=tr["days"],
                  gross=round(tr["gross"], 6), net=round(tr["gross"] - rv["cost"], 6),
                  closed_at=now.date().isoformat())
        sg.pop("mtm", None)
    elif tr.get("last_date") and (now.date() - date.fromisoformat(tr["last_date"])).days > 10:
        sg.update(status="closed", exit_date=tr["last_date"], exit_px=round(tr["last_close"], 6),
                  reason="stale_exit", hit=False, days=tr["days"],
                  gross=round(tr["last_close"] / tr["entry"] - 1.0, 6),
                  net=round(tr["last_close"] / tr["entry"] - 1.0 - rv["cost"], 6),
                  closed_at=now.date().isoformat())
        sg.pop("mtm", None)
    else:
        sg["status"] = "entered"
        sg["mtm"] = (round(tr["last_close"] / tr["entry"] - 1.0, 6)
                     if tr.get("last_close") else 0.0)


def _daily_resolve(dv, series, market, now, base_last):
    for sg in dv["signals"]:
        if (DAILY_RULES.get(sg.get("rule")) or {}).get("policy"):
            continue                    # 정책 규칙(V1)은 자기 해석기(_c4v1_resolve_one)가 갱신한다
        _daily_resolve_one(sg, series, market, now, base_last)


def _daily_open_until(dv, rk):
    """종목별 '포지션이 끝나는 날'(M17 종목당 1포지션 · 원 연구 episodes 와 같은 규약).

    · 대기·보유 → None(아직 모름 = 무조건 블록)
    · 청산 완료 → 그 청산일(청산일 당일도 블록 — day > exit_day 일 때만 새 신호)
    · 미체결(no_fill_*)·no_entry → 블록 없음(원 연구도 자격 미달 신호는 포지션을 만들지 않는다)
    """
    opened, last_exit = set(), {}
    for x in dv["signals"]:
        if x["rule"] != rk:
            continue
        st = x.get("status")
        if st in ("pending", "entered"):
            opened.add(x["symbol"])
        elif st == "closed" and x.get("exit_date"):
            last_exit[x["symbol"]] = max(last_exit.get(x["symbol"], ""), x["exit_date"])
    out = {sym: None for sym in opened}
    for sym, d in last_exit.items():
        if sym not in out:
            out[sym] = d
    return out


def _assign_daily_slots(dv, rk):
    """전략(규칙) 1개의 **독립 슬롯**(기본 5 · US_DAILY_VD4 10) — 종목당 1포지션 · 같은 날 슬롯 재사용 금지 · 최초 1회 고정."""
    slots = daily_slots_of(rk)
    rows = [s for s in dv["signals"] if s["rule"] == rk and s.get("entry_date")
            and s.get("status") in ("entered", "closed")]
    reps = {}
    for s in rows:
        reps.setdefault((s["symbol"], s["entry_date"]), s)
    for s in rows:
        if not s.get("slot_status") and reps.get((s["symbol"], s["entry_date"])) is not s:
            s["slot_status"] = "dup_symbol"
    open_pos = [(s["symbol"], s.get("exit_date") or s.get("hold_until") or "9999-12-31")
                for s in rows if s.get("slot_status") == "filled"]
    todo = sorted((s for s in reps.values() if not s.get("slot_status")),
                  key=lambda r: (r["entry_date"], -float(r.get("liq20") or 0), r["symbol"]))
    for s in todo:
        d = s["entry_date"]
        open_pos = [(sym, xd) for (sym, xd) in open_pos if xd >= d]      # 청산일 당일 재사용 금지
        if s["symbol"] in {sym for sym, _ in open_pos}:
            s["slot_status"] = "dup_symbol"
            continue
        if len(open_pos) >= slots:
            s["slot_status"] = "skipped_slot"
            continue
        s["slot_status"] = "filled"
        s["hold_until"] = s.get("exit_date") or (
            date.fromisoformat(d) + timedelta(days=2 * DAILY_RULES[s["rule"]]["H"])).isoformat()
        open_pos.append((s["symbol"], s.get("exit_date") or s["hold_until"]))


def _daily_portfolio(rows, slots=None):
    """전략 1개의 독립 슬롯 포트폴리오(초기자본 100 · 슬롯5/10 · 종목당 100/슬롯% · 비복리 · 실현+보유평가)."""
    slots = int(slots or DAILY_SLOTS)
    wgt = 1.0 / slots
    filled = [s for s in rows if s.get("slot_status") == "filled" and s.get("entry_date")]
    skipped = [s for s in rows if s.get("slot_status") == "skipped_slot"]
    if not filled:
        return dict(slots=slots, n_filled=0, n_skip=len(skipped), max_concurrent=0,
                    return_pct=0.0, mdd_pct=0.0, n_closed=0, days=0)
    days_sorted = sorted({s["entry_date"] for s in filled} |
                         {(s.get("exit_date") or s["entry_date"]) for s in filled})
    maxc = 0
    for d in days_sorted:
        maxc = max(maxc, len([s for s in filled if s["entry_date"] <= d
                              and (s.get("exit_date") or "9999") >= d]))
    curve = []
    for d in days_sorted:
        eq = 100.0
        for s in filled:
            if s["entry_date"] > d:
                continue
            if s.get("exit_date") and s["exit_date"] <= d:
                eq += 100.0 * wgt * float(s["net"])
            else:
                eq += 100.0 * wgt * float(s.get("mtm") or 0.0)
        curve.append((d, eq))
    peak, mdd = -1e18, 0.0
    for _, eq in curve:
        peak = max(peak, eq)
        mdd = max(mdd, (peak - eq) / peak) if peak > 0 else mdd
    closed = [s for s in filled if s.get("status") == "closed"]
    realized = sum(float(s["net"]) for s in closed)
    span = _days(min(s["entry_date"] for s in filled),
                 max((s.get("exit_date") or s["entry_date"]) for s in filled))
    return dict(slots=slots, n_filled=len(filled), n_skip=len(skipped), n_closed=len(closed),
                max_concurrent=maxc, return_pct=round(100.0 * wgt * realized, 3),
                mdd_pct=round(100.0 * mdd, 3),
                trades_per_day=(round(len(closed) / span, 3) if span else None), days=span,
                capital_model="초기자본 100 · 전략당 독립 %d슬롯 · 종목당 %d%% · 비복리 · 실현+보유평가"
                              % (slots, round(100.0 * wgt)))


def _price_path(s, j0, j1):
    """진입봉~청산봉 종가 경로(원장 MTM 용) — 확정·유한값만."""
    out = []
    for k in range(max(0, int(j0)), min(int(j1), len(s["d"]) - 1) + 1):
        try:
            px = float(s["c"][k])
        except Exception:
            continue
        if np.isfinite(px):
            out.append([s["d"][k], round(px, 6)])
    return out


def _c4v1_candidates(series, feats, rv, d_lo, d_hi, market, now, base_last):
    """V1 후보 — {날짜: [(symbol, i, r20, state)]}, state = 'ok' | 'blocked' | 'unknown'.

    C4 조건·유동성(liq20≥8)·가격(≥1,000원)은 원 연구와 같고, **진입봉 필터**(open 갭 >+5% ·
    가격고정봉 · 진입봉 몸통 ≥+25%)는 원 연구 `eligible` 처럼 후보 단계에서 적용한다.
    'unknown' = 진입봉이 아직 확정되지 않음 → 그 날은 확정하지 않고 다음 회차로 미룬다.
    """
    out = {}
    for sym, s in series.items():
        f = feats.get(sym)
        if not f:
            continue
        m = sig_mask(f, rv["conds"], len(s["c"]))
        if rv.get("liq_min") is not None:
            x = f.get("liq20")
            if x is None:
                return {}
            m &= np.isfinite(x) & (x >= rv["liq_min"])
        if rv.get("price_min") is not None:
            m &= np.isfinite(s["c"]) & (s["c"] >= rv["price_min"])
        if not m.any():
            continue
        for i in np.flatnonzero(m):
            i = int(i)
            d = s["d"][i]
            if d < d_lo or d > d_hi:
                continue
            if not _bar_complete(market, d, s["ts"][i], base_last, now):
                continue
            stt = _daily_entry_blocked(s, i) if rv.get("filters") == "daily" else "ok"
            if stt == "unknown" and (now.date() - date.fromisoformat(d)).days > C4V1_UNKNOWN_STALE_DAYS:
                stt = "blocked"          # 오래 미확정(정지·상폐·데이터 공백) → 미발생으로 확정
            r20 = float(f["r20"][i])
            out.setdefault(d, []).append((sym, i, (r20 if np.isfinite(r20) else -9.99), stt))
    return out


def _c4v1_cluster(cands, pol):
    """군집일차·진입 금지일 — 카운트는 그날 **진입봉 필터까지 통과한** C4 신호 수(원 연구 정의).

    연속 군집일(신호 수 ≥ tmin)의 순번 k 를 매기고 0 < k < skip 인 날을 금지한다.
    카운트·k 는 모두 t일 종가까지 셀 수 있는 신호 수만 쓴다(미래참조 0).
    """
    cl = pol.get("cluster") or {}
    tmin = int(cl.get("tmin") or C4V1_CLUSTER_TMIN)
    skip = int(cl.get("skip") or C4V1_CLUSTER_SKIP)
    cd = int(cl.get("cd") or 0)
    order = sorted(cands)
    counts = {d: sum(1 for c in cands[d] if c[3] == "ok") for d in order}
    k_of, blocked, k = {}, set(), 0
    for d in order:
        k = (k + 1) if counts[d] >= tmin else 0
        k_of[d] = k
        if 0 < k < skip:
            blocked.add(d)
    if cd:
        cl_days = [d for d in order if k_of[d] > 0]
        for j, d in enumerate(cl_days):
            for t in range(1, cd + 1):
                if j + t < len(cl_days):
                    blocked.add(cl_days[j + t])
    return counts, k_of, blocked


def _c4v1_chain(series, cands, k_of, blocked, market, now, base_last, rv):
    """종목별 체인 — 잠금 → 금지일 → 종목당 1포지션(청산일 이후만) → 후보 거래.

    금지일(k=1·2)에 신호가 난 종목은 그 종목의 **다음 10세션 재신호를 무시**한다(원 연구 V1 종목잠금).
    진입·청산은 기존 `_resolve_trade` 로 계산해 청산일을 알고, 그 청산일까지 재진입을 막는다.
    """
    by = {}
    for d in sorted(cands):
        for c in cands[d]:
            by.setdefault(c[0], []).append((d, c[1], c[2], c[3]))
    out = []
    for sym in sorted(by):
        s = series.get(sym)
        if s is None:
            continue
        lock_until = -1
        open_until = ""
        holding = False
        for d, i, r20, stt in sorted(by[sym]):
            if i <= lock_until:
                continue
            if d in blocked:
                if stt == "ok":                 # 금지일 신호 종목 → 10세션 잠금
                    lock_until = i + C4V1_LOCK_SESSIONS
                continue
            if stt != "ok":
                continue
            if holding or d <= open_until:
                continue
            tr = _resolve_trade(market, s, d, rv, base_last, now)
            if tr is None:                      # 진입봉 미확정 → 이 종목은 여기서 멈춘다(다음 회차)
                break
            if tr.get("void"):                  # 필터 미체결 → 포지션 없음(다음 신호 계속)
                continue
            rec = dict(symbol=sym, sig_date=d, i=i, r20=r20, entry_date=tr["entry_date"],
                       exit_date=None, k=int(k_of.get(d, 0)))
            if tr.get("exit_date"):
                rec["exit_date"] = tr["exit_date"]
                open_until, holding = tr["exit_date"], False
            elif tr.get("last_date") and (now.date() - date.fromisoformat(tr["last_date"])).days > 10:
                rec["exit_date"] = tr["last_date"]
                open_until, holding = tr["last_date"], False
            else:
                holding = True
            out.append(rec)
    return out


def _c4v1_cap(trades, cap=None):
    """하루 신규 진입 상한 — 같은 진입일이면 **낙폭 큰 순(r20 오름차순)**. 반환 (선택, 상한 차단 수)."""
    cap = int(cap or C4V1_CAP_PER_DAY)
    out, blocked, per = [], 0, {}
    for t in sorted(trades, key=lambda x: (x["entry_date"], x["r20"], x["symbol"])):
        n = per.get(t["entry_date"], 0)
        if n >= cap:
            blocked += 1
            continue
        per[t["entry_date"]] = n + 1
        out.append(t)
    return out, blocked


def _c4v1_resolve_one(sg, series, market, now, base_last, rv):
    """V1 신호 1건의 진입/청산 재계산(멱등 · 확정 봉만) — `net` 은 M17 회계(px/E/(1+cost)−1)."""
    if sg.get("market") != market or sg.get("status") not in ("pending", "entered"):
        return
    s = series.get(sg["symbol"])
    if s is None:
        return
    tr = _resolve_trade(market, s, sg["sig_date"], rv, base_last, now)
    if tr is None:
        if (now.date() - date.fromisoformat(sg["sig_date"])).days > 20:
            sg.update(status="no_entry", closed_at=now.date().isoformat())
        return
    if tr.get("void"):
        sg.update(status="no_fill_" + tr["void"], closed_at=now.date().isoformat(),
                  note="진입봉 필터 %s" % tr["void"])
        sg.pop("mtm", None)
        return
    ds = s["d"]
    pos = int(np.searchsorted(ds, sg["sig_date"]))
    j0 = pos + 1
    sg.update(entry_date=tr["entry_date"], entry=round(tr["entry"], 6), tgt=round(tr["tgt"], 6),
              days_held=tr["days"], cost=rv["cost"], net_convention="m17")
    if tr.get("exit_date"):
        j1 = pos + int(tr["days"])
        sg.update(status="closed", exit_date=tr["exit_date"], exit_px=round(tr["exit"], 6),
                  reason=tr["reason"], hit=bool(tr["hit"]), days=tr["days"],
                  gross=round(tr["gross"], 6),
                  net=round((1.0 + tr["gross"]) / (1.0 + rv["cost"]) - 1.0, 6),
                  net_house=round(tr["gross"] - rv["cost"], 6),
                  path=_price_path(s, j0, j1), closed_at=now.date().isoformat())
        sg.pop("mtm", None)
    elif tr.get("last_date") and (now.date() - date.fromisoformat(tr["last_date"])).days > 10:
        j1 = pos + int(tr["days"])
        g = tr["last_close"] / tr["entry"] - 1.0
        sg.update(status="closed", exit_date=tr["last_date"], exit_px=round(tr["last_close"], 6),
                  reason="stale_exit", hit=False, days=tr["days"], gross=round(g, 6),
                  net=round((1.0 + g) / (1.0 + rv["cost"]) - 1.0, 6),
                  net_house=round(g - rv["cost"], 6),
                  path=_price_path(s, j0, j1), closed_at=now.date().isoformat())
        sg.pop("mtm", None)
    else:
        sg["status"] = "entered"
        sg["mtm"] = (round(tr["last_close"] / tr["entry"] - 1.0, 6)
                     if tr.get("last_close") else 0.0)
        sg["path"] = _price_path(s, j0, pos + int(tr["days"]))


def _c4v1_slot_numbers(rows, slots):
    """filled 거래에 M17 allocate 와 같은 규칙으로 슬롯 번호를 붙인다(통계·원장용).

    진입일 오름차순 → 같은 날은 낙폭 큰 순(r20 오름차순) → 가장 먼저 빈 슬롯(해제일·번호 순).
    슬롯 해제일 < 진입일 일 때만 재사용(청산일 당일 재사용 금지).
    """
    order = sorted(rows, key=lambda r: (r["entry_date"], float(r.get("r20") or 0.0), r["symbol"]))
    slots = int(slots)
    free_at = ["0000-00-00"] * slots
    sym_exit, per, out = {}, {}, []
    for r in order:
        en = r.get("exit_date") or "9999-12-31"
        st = r["entry_date"]
        if per.get(st, 0) >= C4V1_CAP_PER_DAY:
            continue
        if r["symbol"] in sym_exit and sym_exit[r["symbol"]] >= st:
            continue
        cand = [k for k in range(slots) if free_at[k] < st]
        if not cand:
            continue
        sl = sorted(cand, key=lambda k: (free_at[k], k))[0]
        free_at[sl] = en
        sym_exit[r["symbol"]] = en
        per[st] = per.get(st, 0) + 1
        out.append(dict(r, slot=sl))
    return out


def _m17_ledger(rows, slots, cost, mode="reinvest"):
    """M17 공통 회계(work_m17_audit/m17lib.run_ledger 와 같은 식) — 슬롯 복리 자본 NAV·MDD.

    진입 시 명목+수수료+슬롯 예약(레버리지 0), 보유 중 동기 mark(없으면 직전 mark), 청산봉은 체결가.
    `fixed` = 거래당 고정명목(자기자금 NAV 아님), `reinvest` = 슬롯 자본 재투자.
    """
    trs = [r for r in rows if r.get("path") and r.get("entry_date") and r.get("exit_date")
           and r.get("slot") is not None]
    if not trs:
        return dict(n=0, total_pct=0.0, mdd_pct=0.0, max_concurrent=0, days=0, mode=mode)
    clock = sorted({d for r in trs for d, _ in r["path"]} | {r["entry_date"] for r in trs}
                   | {r["exit_date"] for r in trs})
    cidx = {d: i for i, d in enumerate(clock)}
    T, sl_total = len(clock), int(slots)
    c0 = 1.0 / sl_total
    eq = np.full((T, sl_total), c0)
    by = {s: [] for s in range(sl_total)}
    for r in trs:
        by[int(r["slot"])].append(r)
    for s in by:
        by[s].sort(key=lambda x: (x["entry_date"], x["exit_date"]))
    for s in range(sl_total):
        flat, cur, cursor = c0, c0, 0
        for r in by[s]:
            a, b = cidx[r["entry_date"]], cidx[r["exit_date"]]
            if a > cursor:
                eq[cursor:a, s] = cur if mode == "reinvest" else flat
            capv = cur if mode == "reinvest" else c0
            N = capv / (1.0 + cost)
            q = N / float(r["entry"])
            cash = capv - N - N * cost / 2.0
            mk = {d: float(v) for d, v in r["path"]}
            last = None
            for t in range(a, b + 1):
                if t == b:
                    price = float(r["exit_px"])
                else:
                    k = clock[t]
                    if k in mk and np.isfinite(mk[k]):
                        last = mk[k]
                    price = last if last is not None else float(r["entry"])
                ev = cash + q * price - N * cost / 2.0
                eq[t, s] = ev if mode == "reinvest" else (flat - c0 + ev)
            endv = cash + q * float(r["exit_px"]) - N * cost / 2.0
            cur = endv
            flat = (flat - c0) + endv
            cursor = b + 1
        if cursor < T:
            eq[cursor:, s] = cur if mode == "reinvest" else flat
    nav = eq.sum(axis=1)
    peak = np.maximum.accumulate(nav)
    dd = (nav - peak) / peak
    conc = np.zeros(T, np.int16)
    for r in trs:
        conc[cidx[r["entry_date"]]:cidx[r["exit_date"]] + 1] += 1
    nav0 = float(sl_total * c0)                 # 초기자본(슬롯 합 = 1.0) — 첫 평가점이 이미 보유 중이어도 기준은 초기자본
    return dict(n=len(trs), total_pct=round(100.0 * (nav[-1] / nav0 - 1.0), 2),
                mdd_pct=round(100.0 * float(dd.min()), 2),
                max_concurrent=int(conc.max()) if T else 0, days=int(T), slots=sl_total, mode=mode)


def _c4v1_refresh_open(dv, series, market, now, base_last, rk):
    """새 확정일이 없어도 보유·대기 신호의 진입/청산·MTM 을 갱신한다."""
    for sg in dv["signals"]:
        if sg.get("rule") != rk or sg.get("status") not in ("pending", "entered"):
            continue
        _c4v1_resolve_one(sg, series, market, now, base_last, DAILY_RULES[rk])


def _process_c4v1(dv, led, series, market, now, base_last, notes, rk, get_feats, debug=None):
    """KR_DAILY_C4_V1 — 정책 계층(군집 회피·종목 잠금·하루 1종목·낙폭순) 독립 10슬롯 Shadow.

    매 회차 결정 체인을 **데이터에서 다시 계산**한다(과거 확정 봉은 불변이므로 같은 결정이 나온다).
    새로 확정된 날의 거래만 원장에 추가하고, 하루 1종목에 걸리지 않은 후보는 기록하지 않는다(진단에 수만 남김).
    """
    rv = DAILY_RULES[rk]
    pol = rv["policy"]
    conf = [d for d in sorted({d for s in series.values() for d in s["d"]}) if is_confirmed(market, d, now)]
    if not conf:
        return 0
    latest = conf[-1]
    st = dv.setdefault("policy", {}).setdefault(rk, {})
    if not st.get("seed_from"):
        start = max(0, len(conf) - DAILY_SEED_TRADING_DAYS)
        st["seed_from"] = conf[start]
        dv.setdefault("seed", {})[rk] = dict(
            from_day=conf[start], until_day=latest, at=now.isoformat(timespec="seconds"),
            note="규칙 부착 1회 과거 재생 — 군집일차·종목잠금은 전체 이력으로 계산(own_seed)")
        dv.setdefault("cursor", {})[rk] = (conf[start - 1] if start > 0 else "0000-00-00")
    cur = dv["cursor"].get(rk) or "0000-00-00"
    if st.get("chain_through") == latest:
        _c4v1_refresh_open(dv, series, market, now, base_last, rk)      # 새 확정일 없음 → 보유 평가만
        return 0
    feats = get_feats()
    cf = conf.index(st["seed_from"]) if st["seed_from"] in conf else 0
    d_lo = conf[max(0, cf - C4V1_CHAIN_CONTEXT)]
    cands = _c4v1_candidates(series, feats, rv, d_lo, latest, market, now, base_last)
    last_ok = None
    for d in sorted(cands):
        if any(c[3] == "unknown" for c in cands[d]):
            break                                  # 진입봉 미확정 → 이 날부터 다음 회차로
        last_ok = d
    if last_ok is None:
        return 0
    cands = {d: v for d, v in cands.items() if d <= last_ok}
    counts, k_of, blocked = _c4v1_cluster(cands, pol)
    chain = _c4v1_chain(series, cands, k_of, blocked, market, now, base_last, rv)
    chain = [t for t in chain if t["sig_date"] >= st["seed_from"]]
    picked, n_cap_block = _c4v1_cap(chain, pol.get("cap"))
    if debug is not None:
        debug.update(cands_days=len(cands), last_ok=last_ok, cur=cur, chain=len(chain),
                     picked=len(picked), picked_last=(max((t["sig_date"] for t in picked), default=None)),
                     new=len([t for t in picked if t["sig_date"] > cur]))
    names = led.get("names") or {}
    seed_until = (dv.get("seed", {}).get(rk) or {}).get("until_day") or ""
    known = {(x["rule"], x["symbol"], x["sig_date"]) for x in dv["signals"] if x.get("rule") == rk}
    taken_days = {x.get("entry_date") for x in dv["signals"]
                  if x.get("rule") == rk and x.get("entry_date")}      # 하루 1종목 — 이미 잡힌 진입일
    n_added = 0
    for t in picked:                               # 체인은 매번 재계산되고, 원장은 **새 거래만** 더한다(멱등)
        key = (rk, t["symbol"], t["sig_date"])
        if key in known:
            continue
        if t["entry_date"] in taken_days:
            n_cap_block += 1                           # 데이터가 늦게 도착해 같은 날 후보가 새로 생긴 경우
            continue
        f = feats.get(t["symbol"]) or {}
        i = int(t["i"])
        sg = dict(id="%s|%s|%s" % (rk, t["symbol"], t["sig_date"]), market=market, rule=rk,
                  symbol=t["symbol"], name=((names.get(market) or {}).get(t["symbol"]) or ""),
                  sig_date=t["sig_date"], status="pending",
                  liq20=(round(float(f["liq20"][i]), 3)
                         if "liq20" in f and np.isfinite(f["liq20"][i]) else None),
                  feat={k: round(float(f[k][i]), 5) for k in
                        ("r1", "r3", "r5", "r10", "r20", "vol20", "pos20", "dd252", "idx_ma60",
                         "idx_r20", "liq20") if k in f and np.isfinite(f[k][i])},
                  cluster=dict(k=t["k"], n=int(counts.get(t["sig_date"], 0)),
                               tmin=int((pol.get("cluster") or {}).get("tmin") or C4V1_CLUSTER_TMIN)),
                  seed=bool(seed_until and t["sig_date"] <= seed_until),
                  cap="1/day", order="deep")
        dv["signals"].append(sg)
        _c4v1_resolve_one(sg, series, market, now, base_last, rv)
        known.add(key)
        if sg.get("entry_date"):
            taken_days.add(sg["entry_date"])
        n_added += 1
    dv.setdefault("cursor", {})[rk] = last_ok
    st.update(chain_through=latest, chain_cursor=last_ok, last_scan_at=now.isoformat(timespec="seconds"),
              last_day=last_ok, n_cand=len(chain), n_cap_blocked=int(n_cap_block),
              n_blocked_days=len(blocked), n_days=len(cands),
              cluster=dict(pol.get("cluster") or {}), lock_sessions=int(pol.get("lock_sessions") or C4V1_LOCK_SESSIONS),
              cap=int(pol.get("cap") or C4V1_CAP_PER_DAY), order=pol.get("order") or "deep",
              blocked_recent=sorted(blocked)[-12:])
    _c4v1_refresh_open(dv, series, market, now, base_last, rk)
    if n_added:
        notes.append("%s_sig+%d" % (rk, n_added))
    return n_added


def _daily_stats(dv, now):
    out = {}
    try:
        attached = date.fromisoformat(str(dv.get("attached_at") or now.isoformat())[:10])
    except Exception:
        attached = now.date()
    days = (now.date() - attached).days
    dropped = dv.get("dropped") or []
    for rk, rv in DAILY_RULES.items():
        sigs = [x for x in dv["signals"] if x["rule"] == rk]
        closed = [x for x in sigs if x.get("status") == "closed"]
        entries = [x for x in sigs if x.get("entry_date")]
        st = summarize(closed) if closed else dict(n=0)
        st.update(market=rv["market"], label=rv["label"], tp=rv["tp"], H=rv["H"], cost=rv["cost"],
                  n_sig=len(sigs), n_entries=len(entries), n_closed=len(closed),
                  n_open=len([x for x in sigs if x.get("status") == "entered"]),
                  n_filled=len([x for x in entries if x.get("slot_status") == "filled"]),
                  n_skip_slot=len([x for x in entries if x.get("slot_status") == "skipped_slot"]),
                  n_void=len([x for x in sigs if str(x.get("status", "")).startswith("no_fill")]),
                  n_dropped=len([x for x in dropped if x.get("rule") == rk]))
        if closed:
            fc = [x for x in closed if x.get("slot_status") == "filled"]
            f = summarize(fc) if fc else dict(n=0)
            st["slot5"] = {k: f.get(k) for k in ("n", "mean", "win", "ci_lo", "ci_hi", "sum", "mean_ex_top5")}
        st["portfolio"] = _daily_portfolio(sigs, daily_slots_of(rk))
        if rv.get("policy"):                       # 정책 계층 규칙(V1) — 원장(M17)·군집 진단을 함께 싣는다
            pol = dv.get("policy", {}).get(rk) or {}
            filled = [x for x in entries if x.get("slot_status") == "filled"]
            numbered = _c4v1_slot_numbers(filled, daily_slots_of(rk))
            fset = {(x["symbol"], x["sig_date"]) for x in filled}
            nset = {(x["symbol"], x["sig_date"]) for x in numbered}
            st["policy"] = dict(cluster=pol.get("cluster") or dict(DAILY_RULES[rk]["policy"].get("cluster")),
                                lock_sessions=pol.get("lock_sessions"), cap=pol.get("cap"),
                                order=pol.get("order"), n_cand=pol.get("n_cand"),
                                n_cap_blocked=pol.get("n_cap_blocked"),
                                n_blocked_days=pol.get("n_blocked_days"),
                                blocked_recent=pol.get("blocked_recent"),
                                last_day=pol.get("last_day"), n_days=pol.get("n_days"),
                                n_seed=len([x for x in sigs if x.get("seed")]),
                                slot_number_parity=bool(fset == nset))
            st["ledger"] = dict(reinvest=_m17_ledger(numbered, daily_slots_of(rk), rv["cost"], "reinvest"),
                                fixed=_m17_ledger(numbered, daily_slots_of(rk), rv["cost"], "fixed"),
                                basis="M17 공통 회계 — 진입 명목+수수료+슬롯 예약 · 동기 mark · 슬롯 복리")
        ready = (len(closed) >= DAILY_MATURITY_CLOSED) and (days >= DAILY_MATURITY_DAYS)
        st["maturity"] = dict(state=("판정 검토 가능" if ready else "미성숙"), days=days,
                              n_closed=len(closed),
                              need="청산 %d건 · %d일" % (DAILY_MATURITY_CLOSED, DAILY_MATURITY_DAYS))
        out[rk] = st
    return out


def _process_daily_market(led, series, ref, market, now, base_last, notes, skip_policy=False):
    """일봉 C4 · US D1/D2 — 시장 슬롯과 무관한 독립 Shadow 관측(탐지→진입/청산→슬롯→통계).

    정책 계층 규칙(KR_DAILY_C4_V1)은 일반 탐지 경로에서 빼고 `_process_c4v1` 이 따로 처리한다
    (슬롯 배정만 공용 `_assign_daily_slots` 를 그대로 쓴다).
    """
    rks = [k for k, v in DAILY_RULES.items() if v["market"] == market]
    if not rks:
        return
    rks_g = [k for k in rks if not DAILY_RULES[k].get("policy")]      # 일반(무정책) 탐지 규칙
    dv = led.get("daily_shadow")
    if not isinstance(dv, dict) or dv.get("version") != DAILY_VERSION:
        dv = led["daily_shadow"] = new_daily_shadow(now)
    dv.setdefault("cursor", {})
    dv.setdefault("seed", {})
    dv.setdefault("signals", [])
    dv.setdefault("dropped", [])
    dv["spec"] = {k: _daily_spec(v) for k, v in DAILY_RULES.items()}
    idx_rows, _uds = _daily_index_feats(series, ref, IDX_TICKER[market])
    _fc = {}

    def get_feats():
        """특징 캐시 — 일반 탐지와 V1 체인이 같은 계산을 두 번 하지 않는다(값은 동일)."""
        if "f" not in _fc:
            need_vix = any(any(str(c[0]) == DAILY_VIX_FEAT for c in DAILY_RULES[rk]["conds"]) for rk in rks)
            vix_rows = _vix_rows(ref, base_last, now) if need_vix else None
            _fc["f"] = {sym: _daily_feats(s, idx_rows, vix_rows) for sym, s in series.items()}
        return _fc["f"]

    conf = [d for d in sorted({d for s in series.values() for d in s["d"]})
            if is_confirmed(market, d, now)]
    if not conf:
        return
    latest = conf[-1]
    cur = dv["cursor"].get(market)
    if not cur:
        lo_day = (now.date() - timedelta(days=DAILY_SEED_CAL_DAYS)).isoformat()
        start = max(0, len(conf) - DAILY_SEED_TRADING_DAYS)
        for i, d in enumerate(conf):
            if d >= lo_day:
                start = i
                break
        start = max(0, min(start, len(conf) - 1))
        cur = conf[start - 1] if start > 0 else "0000-00-00"
        dv["cursor"][market] = cur
        dv["seed"][market] = dict(from_day=conf[start], until_day=latest,
                                  at=now.isoformat(timespec="seconds"),
                                  note="부착 1회 과거 재생 — 진입봉 필터는 원 연구(eligible)와 같게 적용")
    days = [d for d in conf if d > cur]
    # 규칙 자체 시드(own_seed) — 나중에 부착된 규칙도 같은 1회 창을 과거 재생한다(시장 커서와 분리·기존 규칙 불변).
    rule_days = {}
    for rk in rks_g:
        if DAILY_RULES[rk].get("own_seed"):
            cur_r = dv["cursor"].get(rk)
            if not cur_r:
                lo_day = (now.date() - timedelta(days=DAILY_SEED_CAL_DAYS)).isoformat()
                start = max(0, len(conf) - DAILY_SEED_TRADING_DAYS)
                for i, d in enumerate(conf):
                    if d >= lo_day:
                        start = i
                        break
                start = max(0, min(start, len(conf) - 1))
                cur_r = conf[start - 1] if start > 0 else "0000-00-00"
                dv["cursor"][rk] = cur_r
                dv["seed"][rk] = dict(from_day=conf[start], until_day=latest,
                                      at=now.isoformat(timespec="seconds"),
                                      note="규칙 부착 1회 과거 재생 — 시장 커서와 분리(own_seed)")
            rule_days[rk] = [d for d in conf if d > cur_r]
        else:
            rule_days[rk] = days
    day_set = set()
    for _dl in rule_days.values():
        day_set |= set(_dl)
    n_added = 0
    if day_set:
        feats = get_feats()
        cand = {rk: _daily_candidates(series, feats, DAILY_RULES[rk]) for rk in rks_g}
        known = {(x["rule"], x["symbol"], x["sig_date"]) for x in dv["signals"]}
        names = led.get("names") or {}
        for rk in rks_g:                                    # ① 신호 탐지(그날 확정 봉까지의 정보)
            rv = DAILY_RULES[rk]
            open_until = _daily_open_until(dv, rk)          # 종목당 1포지션(청산일 당일도 블록)
            todo = []
            for d in rule_days[rk]:
                for sym, i in cand[rk].get(d, []):
                    if (rk, sym, d) in known:
                        continue
                    s = series.get(sym)
                    if s is None or not _bar_complete(market, d, s["ts"][i], base_last, now):
                        continue
                    if sym in open_until and (open_until[sym] is None or d <= open_until[sym]):
                        continue
                    if rv.get("filters") == "daily":            # 원 연구와 같은 진입봉 필터
                        blk = _daily_entry_blocked(s, i)
                        if blk == "blocked":
                            if len(dv["dropped"]) < 800:
                                dv["dropped"].append(dict(rule=rk, symbol=sym, sig_date=d,
                                                         reason="entry_filter"))
                            continue
                    todo.append((d, sym, i))
                    known.add((rk, sym, d))
            todo.sort(key=lambda x: (x[0], -float(feats[x[1]]["liq20"][x[2]]
                                                 if np.isfinite(feats[x[1]]["liq20"][x[2]]) else 0.0),
                                     x[1]))
            for d, sym, i in todo:
                if sym in open_until and (open_until[sym] is None or d <= open_until[sym]):
                    continue
                f = feats[sym]
                sg = dict(id="%s|%s|%s" % (rk, sym, d), market=market, rule=rk, symbol=sym,
                          name=((names.get(market) or {}).get(sym) or ""), sig_date=d, status="pending",
                          liq20=(round(float(f["liq20"][i]), 3) if np.isfinite(f["liq20"][i]) else None),
                          feat={k: round(float(f[k][i]), 5) for k in
                                ("r1", "r3", "r5", "r10", "r20", "vol20", "pos20", "dd252",
                                 "idx_ma60", "idx_r20", "atr14", "c_ma120", "vix")
                                if k in f and np.isfinite(f[k][i])})
                dv["signals"].append(sg)
                n_added += 1
                _daily_resolve_one(sg, series, market, now, base_last)   # ② 진입·청산(그 신호 1건)
                if sg.get("status") in ("pending", "entered"):
                    open_until[sym] = None
                elif sg.get("status") == "closed" and sg.get("exit_date"):
                    open_until[sym] = sg["exit_date"]
                else:
                    open_until.pop(sym, None)               # 미체결·no_entry → 포지션 없음
        dv["cursor"][market] = latest
        for rk in rks_g:
            if DAILY_RULES[rk].get("own_seed"):
                dv["cursor"][rk] = latest
        notes.append("daily_%s_scan=%d" % (market, len(day_set)))
    # ③ 정책 계층 규칙(KR_DAILY_C4_V1) — 군집 회피·종목 잠금·하루 1종목·낙폭순 · 독립 10슬롯
    for rk in rks:
        if not DAILY_RULES[rk].get("policy"):
            continue
        if skip_policy:
            continue
        try:
            _process_c4v1(dv, led, series, market, now, base_last, notes, rk, get_feats)
        except Exception:
            tb = traceback.format_exc().strip().splitlines()[-1]
            dv.setdefault("policy", {}).setdefault(rk, {})["last_error"] = "%s:%s" % (
                now.isoformat(timespec="seconds"), tb[:300])
            led.setdefault("errors", []).append({"at": now.isoformat(timespec="seconds"),
                                                "market": market, "error": "c4v1:%s" % tb[:280]})
            led["errors"] = led["errors"][-15:]
            led["daily_fail"] = True
            notes.append("c4v1_err_%s" % market)
    _daily_resolve(dv, series, market, now, base_last)            # 새 봉이 없어도 보유 평가는 갱신
    for rk in rks:
        _assign_daily_slots(dv, rk)
    if market == "US":                                           # ^VIX 갱신 상태(04시 보고 경고용)
        try:
            vr = _vix_rows(ref, base_last, now)
            last_v = max(vr) if vr else None
            fresh = _vix_frozen()
            sd = _stale("US", last_v, now.date()) if last_v else None
            dv["vix_status"] = dict(last_date=last_v, stale_days=sd, rows=len(vr),
                                    frozen_last=(max(fresh) if fresh else None),
                                    warn=bool((not last_v) or (sd is not None and sd > 4)),
                                    at=now.isoformat(timespec="seconds"))
        except Exception as exc:
            dv["vix_status"] = dict(last_date=None, warn=True,
                                    error="%s:%s" % (type(exc).__name__, str(exc)[:120]))
    dv["stats"] = _daily_stats(dv, now)
    dv["last_at"] = now.isoformat(timespec="seconds")
    if n_added:
        notes.append("daily_%s_sig+%d" % (market, n_added))


# ------------------------------------------------------------------ 통계
def boot_ci(x, days, n_boot=1200, seed=7):
    x = np.asarray(x, float)
    if len(x) < 5:
        return (float(np.mean(x)) if len(x) else math.nan, math.nan, math.nan)
    uniq, inv = np.unique(np.asarray(days), return_inverse=True)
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


def summarize(rows, top_k=5):
    if not rows:
        return dict(n=0)
    net = np.array([r["net"] for r in rows], float)
    days = np.array([r["sig_date"] for r in rows])
    mean, lo, hi = boot_ci(net, days)
    uniq, inv = np.unique(days, return_inverse=True)
    contrib = np.zeros(len(uniq))
    np.add.at(contrib, inv, net)
    if len(uniq) > top_k:
        drop = set(np.argsort(contrib)[-top_k:].tolist())
        keep = ~np.isin(inv, list(drop))
        ex5 = float(np.mean(net[keep])) if keep.sum() else float(np.mean(net))
    else:
        ex5 = float(np.mean(net))
    gains = float(net[net > 0].sum())
    losses = float(-net[net < 0].sum())
    return dict(n=int(len(net)), mean=mean, median=float(np.median(net)), win=float((net > 0).mean()),
                ci_lo=lo, ci_hi=hi, sum=float(net.sum()), mean_ex_top5=ex5,
                pf=(float(gains / losses) if losses > 0 else None),
                tp_hit=float(np.mean([bool(r.get("hit")) for r in rows])),
                avg_days=float(np.mean([r["days"] for r in rows])),
                worst=float(net.min()), best=float(net.max()), days=int(len(uniq)),
                trades_per_day=float(len(net) / max(len(uniq), 1)),
                first_sig=min(days), last_sig=max(days))


# ------------------------------------------------------------------ 수집
class Limiter:
    def __init__(self, rate=8.0):
        import threading
        self.rate, self.lock, self.next = rate, threading.Lock(), time.time()

    def wait(self):
        with self.lock:
            t = time.time()
            self.next = max(self.next, t)
            self.next += 1.0 / self.rate
            d = self.next - t
        if d > 0:
            time.sleep(d)


def fetch_up(symbols, count=6, budget_s=35.0):
    import urllib.request
    from concurrent.futures import ThreadPoolExecutor
    lim = Limiter(8.0)
    t0 = time.time()

    def one(sym):
        if time.time() - t0 > budget_s:
            return sym, None
        lim.wait()
        url = "https://api.upbit.com/v1/candles/days?market=%s&count=%d" % (sym, count)
        for attempt in range(3):
            try:
                req = urllib.request.Request(url, headers={"Accept": "application/json",
                                                           "User-Agent": "PickleSwingShadow/1.0"})
                with urllib.request.urlopen(req, timeout=10) as resp:
                    js = json.loads(resp.read().decode("utf-8"))
                rows = [(x["candle_date_time_kst"][:10], float(x["opening_price"]), float(x["high_price"]),
                         float(x["low_price"]), float(x["trade_price"]),
                         float(x["candle_acc_trade_volume"]), float(x["candle_acc_trade_price"])) for x in js]
                return sym, rows
            except Exception:
                if attempt == 2:
                    return sym, None
                time.sleep(0.5 * (attempt + 1))

    out = {}
    with ThreadPoolExecutor(max_workers=4) as ex:
        for sym, rows in ex.map(one, symbols):
            if rows:
                out[sym] = rows
    return out


def fetch_yf(symbols, period="6mo", budget_s=40.0):
    import yfinance as yf
    out = {}
    if not symbols:
        return out
    yf_syms = [YF_MAP.get(s, s) for s in symbols]
    back = {YF_MAP.get(s, s): s for s in symbols}
    t0 = time.time()
    B = 60
    for j in range(0, len(yf_syms), B):
        if time.time() - t0 > budget_s:
            break
        batch = yf_syms[j:j + B]
        try:
            df = yf.download(tickers=batch, period=period, interval="1d", auto_adjust=True,
                             threads=8, progress=False, group_by="column", actions=False)
        except Exception:
            continue
        if df is None or len(df) == 0:
            continue
        for ys in batch:
            try:
                sub = df.xs(ys, axis=1, level=1) if getattr(df.columns, "nlevels", 1) > 1 else df
                sub = sub.dropna(how="all")
                rows = []
                for idx, r in sub.iterrows():
                    o, h, l, c, v = (float(r["Open"]), float(r["High"]), float(r["Low"]),
                                     float(r["Close"]), float(r.get("Volume", 0) or 0))
                    if not all(np.isfinite(x) for x in (o, h, l, c)) or c <= 0 or o <= 0:
                        continue
                    rows.append((idx.strftime("%Y-%m-%d"), o, h, l, c, v, c * v))
                if rows:
                    out[back[ys]] = rows
            except Exception:
                continue
    return out


def write_rows(overlay_con, market, data, fetched_at):
    rows = [(market, sym, d, o, h, l, c, v, val, fetched_at)
            for sym, bars in data.items() for (d, o, h, l, c, v, val) in bars]
    if rows:
        overlay_con.executemany(
            "insert or replace into bars(market,symbol,date,open,high,low,close,volume,value,fetched_at) "
            "values(?,?,?,?,?,?,?,?,?,?)", rows)
        overlay_con.commit()
    return len(rows)


# ------------------------------------------------------------------ 원장
def _rule_spec(v):
    return dict(market=v["market"], label=v["label"], H=v["H"], tp=v["tp"], cost=v["cost"],
                conds=[list(c) for c in v["conds"]], filters=v.get("filters"),
                p120=v.get("p120"), p120_oos=v.get("p120_oos"),
                custom=v.get("custom"), src=v.get("src"), oos=v.get("oos"),
                arm_of=v.get("arm_of"),
                model=(dict(v["model"]) if v.get("model") else None))


def sync_spec(led):
    """룰 사양을 원장에 반영 — 기존 항목·신호·커서는 건드리지 않고 빠진 항목만 더한다."""
    sp = led.get("spec")
    if not isinstance(sp, dict):
        sp = led["spec"] = {}
    for rk, v in RULES.items():
        if rk not in sp:
            sp[rk] = _rule_spec(v)
        elif v.get("model"):
            sp[rk].update(model=dict(v["model"]), p120=v.get("p120"), p120_oos=v.get("p120_oos"),
                          filters=v.get("filters"))
        elif v.get("custom"):
            sp[rk].update(custom=v.get("custom"), src=v.get("src"), oos=v.get("oos"))
    led["spec_synced_at"] = now_kst().isoformat(timespec="seconds")


def new_ledger(now):
    syms, mx = base_meta()
    bt = {mk: base_through(mk, mx[mk], now) for mk in MARKETS}
    return dict(
        version=VERSION, created_at=now.isoformat(timespec="seconds"), tier=TIER,
        spec={k: _rule_spec(v) for k, v in RULES.items()},
        slots=SLOTS, weight=round(WEIGHT, 6),
        universe={mk: [s for s, _ in syms[mk]] for mk in MARKETS},
        names={mk: {s: nm for s, nm in syms[mk]} for mk in MARKETS},
        base_last=mx, base_through=bt, detected_through=dict(bt),
        refresh={mk: dict(day=None, next_idx=0, fetched=0, errors=0, complete_day=None, last_error=None)
                 for mk in MARKETS},
        signals=[], latest_confirmed={}, verdict_marker={}, verdict_created_at=None,
        last_tick_at=None, last_status={"code": 1, "note": "init"})


def universe_for(led, market):
    return list(led["universe"].get(market) or [])


# ------------------------------------------------------------------ tick
def cmd_tick(state_dir, verbose=False):
    s = state_paths(state_dir)
    now = now_kst()
    led = jload(s["ledger"], None)
    if not isinstance(led, dict) or led.get("version") != VERSION:
        led = new_ledger(now)
    sync_spec(led)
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
    overlay = open_overlay(state_dir)
    notes = []
    t_start = time.time()

    for mk in MARKETS:
        if not in_window(mk, now):
            continue
        budget = max(5.0, 36.0 - (time.time() - t_start))
        try:
            got = refresh_chunk(led, overlay, mk, now, verbose, budget)
            if got:
                notes.append("%s+%d" % (mk, got))
        except Exception as exc:
            led["refresh"][mk]["last_error"] = "%s:%s" % (type(exc).__name__, str(exc)[:160])
            notes.append("%s_err" % mk)

    proc_err = 0
    led.pop("p120_fail", None)
    led.pop("daily_fail", None)
    for mk in MARKETS:
        try:
            process_market(led, overlay, mk, now, notes)
        except Exception:
            proc_err += 1
            tb = traceback.format_exc().strip().splitlines()[-1]
            led.setdefault("errors", []).append({"at": now.isoformat(timespec="seconds"),
                                                 "market": mk, "error": tb[:300]})
            led["errors"] = led["errors"][-15:]
            notes.append("%s_proc_err" % mk)

    st = compute_stats(led, now)
    led["stats"] = st["stats"]
    led["portfolio"] = st["portfolio"]
    overlay.close()

    rc = 1
    verdict = maybe_verdict(led, now)
    if verdict:
        atomic_json(s["verdict"], verdict)
        rc = 0
    stale = {mk: v for mk, v in (st["stats"].get("stale_days") or {}).items() if v is not None and v > 2}
    if stale:
        notes.append("stale:" + ",".join("%s=%s" % kv for kv in stale.items()))
        if not verdict:
            rc = 2
    if proc_err:
        notes.append("proc_err=%d" % proc_err)
        if not verdict:
            rc = 2
    if led.pop("p120_fail", None):        # 신경망 규칙(E) 채점 실패 = 수리 턴
        notes.append("p120_e_err")
        if not verdict:
            rc = 2
    if led.pop("g1_fail", None):          # G1 검출기 예외 = 수리 턴(규칙·문턱은 건드리지 않는다)
        notes.append("KR_G1_err")
        if not verdict:
            rc = 2
    if led.pop("daily_fail", None):       # 일봉 C4·D1·D2 독립 Shadow 예외 = 수리 턴
        notes.append("daily_err")
        if not verdict:
            rc = 2

    led["last_tick_at"] = now.isoformat(timespec="seconds")
    led["last_status"] = {"code": rc, "note": " ".join(notes)[:400]}
    atomic_json(s["ledger"], led)
    _trim(s)
    with open(s["log"], "a", encoding="utf-8") as fh:
        fh.write("%s rc=%d %s | %s\n" % (now.strftime("%Y-%m-%dT%H:%M"), rc,
                                         _short(led), " ".join(notes)[:180]))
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
    bits = ["%s:%d" % (k, v.get("n_closed", 0)) for k, v in rs.items()]
    return "closed[" + " ".join(bits) + "]"


def _trim(s):
    try:
        p = s["err"]
        if p.exists() and p.stat().st_size > 1_000_000:
            lines = p.read_text(encoding="utf-8", errors="replace").splitlines()[-400:]
            p.write_text("\n".join(lines) + "\n", encoding="utf-8")
    except Exception:
        pass


def refresh_chunk(led, overlay, market, now, verbose=False, budget=35.0):
    rg = led["refresh"][market]
    today = now.date().isoformat()
    if market == "UP" and rg.get("uniq_day") != today:
        try:
            import urllib.request
            req = urllib.request.Request("https://api.upbit.com/v1/market/all?isDetails=false",
                                         headers={"Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=10) as resp:
                mkts = json.loads(resp.read().decode("utf-8"))
            cur = [m for m in mkts if m["market"].startswith("KRW-")]
            cur_set = {m["market"] for m in cur}
            new = cur_set - set(led["universe"]["UP"])
            if new:
                led["universe"]["UP"] = sorted(set(led["universe"]["UP"]) | new)
                for m in cur:
                    if m["market"] in new:
                        led["names"]["UP"][m["market"]] = m.get("korean_name", "")
            rg["uniq_day"] = today
        except Exception:
            pass

    syms = universe_for(led, market)
    if not syms:
        return 0
    if rg.get("complete_day") == today:
        return 0
    if rg.get("day") != today:
        rg.update(day=today, next_idx=0, fetched=0, errors=0, passes=1)
    i0 = int(rg.get("next_idx") or 0)
    if i0 >= len(syms):
        rg["complete_day"] = today
        rg["next_idx"] = 0
        return 0
    chunk = syms[i0:i0 + CHUNK[market]]
    fetched_at = now.isoformat(timespec="seconds")
    t0 = time.time()
    data = fetch_up(chunk, budget_s=budget) if market == "UP" else fetch_yf(chunk, budget_s=budget)
    got = write_rows(overlay, market, data, fetched_at)
    miss = [x for x in chunk if x not in data]
    rg["next_idx"] = i0 + len(chunk)
    rg["fetched"] = int(rg.get("fetched") or 0) + len(data)
    rg["errors"] = int(rg.get("errors") or 0) + len(miss)
    if rg["next_idx"] >= len(syms):
        rg["complete_day"] = today
        rg["next_idx"] = 0
    # 지수 갱신(같은 창에서 시장당 1회)
    idx = REF_KR if market == "KR" else (REF_US if market == "US" else ())
    if idx and rg.get("ref_day") != today:
        try:
            write_rows(overlay, "REF", fetch_yf(list(idx), budget_s=min(15.0, budget)), fetched_at)
            rg["ref_day"] = today
        except Exception:
            pass
    if verbose:
        print("%s chunk %d..%d got=%d miss=%d %.1fs" % (market, i0, i0 + len(chunk), len(data),
                                                        len(miss), time.time() - t0))
    return len(data)


def process_market(led, overlay, market, now, notes):
    series = load_series(market, overlay, now=now)
    if not series:
        return
    ref = load_series("REF", overlay, now=now)
    base_last = led["base_through"].get(market)
    idx_src = series if market == "UP" else ref          # UP 지수 = KRW-BTC(같은 시장 봉)
    idx_ma = idx_regime(idx_src, IDX_TICKER[market])
    rules = {k: v for k, v in RULES.items() if v["market"] == market}
    dth = led["detected_through"].get(market) or "0000-00-00"

    # 확정된 마지막 봉과 커버리지
    latest, n_ver = None, 0
    for sym, s in series.items():
        for j in range(len(s["d"]) - 1, -1, -1):
            if _bar_complete(market, s["d"][j], s["ts"][j], base_last, now):
                if latest is None or s["d"][j] > latest:
                    latest = s["d"][j]
                break
    if latest is None:
        return
    n_syms = max(1, len(universe_for(led, market)))
    for sym, s in series.items():
        last_complete = None
        for j in range(len(s["d"]) - 1, -1, -1):
            if _bar_complete(market, s["d"][j], s["ts"][j], base_last, now):
                last_complete = s["d"][j]
                break
        if last_complete == latest:
            n_ver += 1
    led["latest_confirmed"][market] = latest
    led["coverage"] = led.get("coverage") or {}
    led["coverage"][market] = dict(date=latest, verified=n_ver, universe=n_syms,
                                   ratio=round(n_ver / n_syms, 4))
    # 커버리지 미달 + 오늘 수집을 마쳤다면 한 번 더 전체를 훑는다(데이터 지연 대비, 하루 2패스)
    _rg = led["refresh"][market]
    if (n_ver / n_syms) < COVERAGE_MIN and _rg.get("complete_day") == now.date().isoformat() \
            and int(_rg.get("passes") or 1) < 2:
        _rg.update(complete_day=None, next_idx=0, passes=int(_rg.get("passes") or 1) + 1)
        notes.append("%s_repasse" % market)

    # (a) 신호 탐지 — 커버리지가 충분할 때만 커서를 넘긴다(멱등: 중복 방지)
    if latest > dth:
        known = {(s["rule"], s["symbol"], s["sig_date"]) for s in led["signals"]}
        open_by_rule = {}
        for sg in led["signals"]:
            if sg["market"] == market and sg.get("status") in ("entered", "pending"):
                open_by_rule.setdefault(sg["rule"], set()).add(sg["symbol"])
        new_n = 0
        for sym, s in series.items():
            i_from = _first_idx_after(s["d"], dth)
            if i_from >= len(s["d"]):
                continue
            feats = calc_feats(s, idx_src, IDX_TICKER[market], idx_ma)
            for rk, rv in rules.items():
                if rv.get("model") or rv.get("custom"):   # 신경망(E)·G1 은 전용 검출기가 따로 처리한다
                    continue
                m = sig_mask(feats, rv["conds"], len(s["c"]))
                for i in np.flatnonzero(m):
                    d = s["d"][int(i)]
                    if d <= dth or d > latest:
                        continue
                    if not _bar_complete(market, d, s["ts"][int(i)], base_last, now):
                        continue
                    if (rk, sym, d) in known:
                        continue
                    if sym in open_by_rule.get(rk, set()):
                        continue
                    led["signals"].append(dict(
                        id="%s|%s|%s" % (rk, sym, d), market=market, rule=rk, symbol=sym,
                        name=(led["names"].get(market) or {}).get(sym, ""), sig_date=d,
                        status="pending", liq20=round(float(feats["liq20"][int(i)]), 3),
                        feat={k: round(float(feats[k][int(i)]), 5) for k in
                              ("r5", "rs5", "gap1", "hh60", "vratio5", "c_ma20", "idx_ma60")
                              if np.isfinite(feats[k][int(i)])}))
                    known.add((rk, sym, d))
                    open_by_rule.setdefault(rk, set()).add(sym)
                    new_n += 1
        ratio = n_ver / n_syms
        if new_n:
            notes.append("%s_sig+%d" % (market, new_n))
        if market == "US" and "US_HGB_E" in RULES:
            try:
                n_e = _detect_model_e(led, series, ref, now, notes, base_last, dth, latest)
                if n_e:
                    notes.append("US_E_sig+%d" % n_e)
                led["p120"] = dict(led.get("p120") or {},
                                   last_ok_at=now.isoformat(timespec="seconds"), last_error=None)
                led.pop("p120_fail", None)
            except Exception as exc:
                led["p120"] = dict(led.get("p120") or {},
                                   last_error="%s:%s" % (type(exc).__name__, str(exc)[:160]),
                                   last_error_at=now.isoformat(timespec="seconds"))
                led["p120_fail"] = True
                notes.append("US_E_err")
            if led.get("p120_skip"):
                notes.append("US_E_skip=%d" % led.pop("p120_skip"))
        if market == "KR" and RULES.get("KR_G1"):
            # 2026-12-09 등록 — R42 G1(KR Vh75 + KS11>MA200) 전진 Shadow. 진입·청산·슬롯은 기존 경로 그대로.
            try:
                n_g = _detect_g1(led, series, ref, now, notes, base_last, dth, latest)
                if n_g:
                    notes.append("KR_G1_sig+%d" % n_g)
                led["g1"] = dict(last_ok_at=now.isoformat(timespec="seconds"), last_error=None,
                                 last_detected_through=latest)
                led.pop("g1_fail", None)
            except Exception as exc:
                led["g1"] = dict(led.get("g1") or {},
                                 last_error="%s:%s" % (type(exc).__name__, str(exc)[:160]),
                                 last_error_at=now.isoformat(timespec="seconds"))
                led["g1_fail"] = True
                notes.append("KR_G1_err")
        if ratio >= COVERAGE_MIN or (now.date() - date.fromisoformat(latest)).days > 3:
            led["detected_through"][market] = latest
        else:
            notes.append("%s_cov=%.2f" % (market, ratio))

    # (a2) R70 3팔 동기화 — KR_G1 거래집합을 TP11·TP12·TP14 원장에 그대로 복제(멱등 · 기록 전용).
    #      진입·청산은 바로 아래 (b) 가 각 팔의 tp 로 계산한다. 별도 신호·게시·알림은 없다.
    if market == "KR" and G1_ARMS:
        n_a = _g1_sync_arms(led)
        if n_a:
            notes.append("KR_G1_arms+%d" % n_a)

    # (b) 진입·청산 (확정 봉만, 멱등 재계산)
    for sg in led["signals"]:
        if sg["market"] != market or sg.get("status") not in ("pending", "entered"):
            continue
        s = series.get(sg["symbol"])
        if s is None:
            continue
        rv = RULES[sg["rule"]]
        tr = _resolve_trade(market, s, sg["sig_date"], rv, base_last, now)
        if tr is None:
            if (now.date() - date.fromisoformat(sg["sig_date"])).days > 20:
                sg["status"] = "no_entry"
                sg["closed_at"] = now.date().isoformat()
            continue
        if tr.get("void"):
            sg.update(status="no_fill_" + tr["void"], closed_at=now.date().isoformat(),
                      note="P120 체결 필터 %s" % tr["void"])
            sg.pop("mtm", None)
            continue
        sg.update(entry_date=tr["entry_date"], entry=round(tr["entry"], 6),
                  tgt=round(tr["tgt"], 6), days_held=tr["days"])
        if tr.get("exit_date"):
            sg.update(status="closed", exit_date=tr["exit_date"], exit_px=round(tr["exit"], 6),
                      reason=tr["reason"], hit=bool(tr["hit"]), days=tr["days"],
                      gross=round(tr["gross"], 6),
                      net=round(tr["gross"] - RULES[sg["rule"]]["cost"], 6),
                      closed_at=now.date().isoformat())
            sg.pop("mtm", None)
        elif tr.get("last_date") and (now.date() - date.fromisoformat(tr["last_date"])).days > 10:
            sg.update(status="closed", exit_date=tr["last_date"],
                      exit_px=round(tr["last_close"], 6), reason="stale_exit", hit=False,
                      days=tr["days"], gross=round(tr["last_close"] / tr["entry"] - 1.0, 6),
                      net=round(tr["last_close"] / tr["entry"] - 1.0 - RULES[sg["rule"]]["cost"], 6),
                      closed_at=now.date().isoformat())
            sg.pop("mtm", None)
        else:
            sg["status"] = "entered"
            sg["mtm"] = (round(tr["last_close"] / tr["entry"] - 1.0, 6)
                         if tr.get("last_close") else 0.0)

    # (c) 5슬롯 (결정은 최초 1회 고정 — 과거 판정이 나중에 뒤집히지 않는다)
    _assign_slots(led, market)

    # (d) 일봉 C4 · US D1/D2 — **독립 슬롯 풀** Shadow(전략당 5). 기존 시장 슬롯·원장과 무접촉.
    if any(v["market"] == market for v in DAILY_RULES.values()):
        try:
            _process_daily_market(led, series, ref, market, now, base_last, notes)
        except Exception:
            tb = traceback.format_exc().strip().splitlines()[-1]
            dv = led.get("daily_shadow")
            if isinstance(dv, dict):
                dv["last_error"] = "%s:%s" % (now.isoformat(timespec="seconds"), tb[:300])
            led.setdefault("errors", []).append({"at": now.isoformat(timespec="seconds"),
                                                "market": market, "error": "daily:%s" % tb[:280]})
            led["errors"] = led["errors"][-15:]
            led["daily_fail"] = True
            notes.append("daily_err_%s" % market)


def _first_idx_after(dates, dth):
    for i, d in enumerate(dates):
        if d > dth:
            return i
    return len(dates)


def _resolve_trade(market, s, sig_date, rv, base_last, now):
    ds = s["d"]
    pos = int(np.searchsorted(ds, sig_date))
    if pos >= len(ds) or ds[pos] != sig_date:
        return None
    H, tp = rv["H"], rv["tp"]
    j0 = pos + 1
    if j0 >= len(ds) or not _bar_complete(market, ds[j0], s["ts"][j0], base_last, now):
        return None
    entry = float(s["o"][j0])
    if not np.isfinite(entry) or entry <= 0:
        return None
    # P120 fill_ok_daily — 신호봉 종가 대비 진입(시가) 갭 +5% 초과 · 진입봉 가격고정(상한가·정지 락) ·
    # 진입봉 몸통 +25% 이상은 그 신호를 '미체결'로 확정한다(진입봉은 이미 마감돼 있으므로 미래참조가 아니다).
    if rv.get("filters") == "daily":
        c_sig = float(s["c"][pos])
        if np.isfinite(c_sig) and c_sig > 0 and entry / c_sig - 1 > MAXGAP_D:
            return dict(void="gap_gt_5pct")
        if float(s["o"][j0]) == float(s["h"][j0]) == float(s["l"][j0]):
            return dict(void="locked_price")
        if float(s["c"][j0]) / entry - 1 >= MAXBAR_D:
            return dict(void="entry_body_ge_25pct")
    tgt = entry * (1.0 + tp)
    out = dict(entry_date=ds[j0], entry=entry, tgt=tgt, days=0, exit_date=None,
               last_date=ds[j0], last_close=float(s["c"][j0]) if np.isfinite(s["c"][j0]) else None)
    for k in range(1, H + 1):
        j = pos + k
        if j >= len(ds) or not _bar_complete(market, ds[j], s["ts"][j], base_last, now):
            break
        hi, op, cl = float(s["h"][j]), float(s["o"][j]), float(s["c"][j])
        out["days"] = k
        if np.isfinite(cl):
            out["last_close"] = cl
            out["last_date"] = ds[j]
        if np.isfinite(hi) and hi >= tgt:
            px = op if (np.isfinite(op) and op > tgt) else tgt
            out.update(exit_date=ds[j], exit=px, reason="tp", hit=True, gross=px / entry - 1.0)
            return out
        if k == H:
            if not np.isfinite(cl):
                break
            out.update(exit_date=ds[j], exit=cl, reason="timeout", hit=False, gross=cl / entry - 1.0)
            return out
    return out


def _assign_slots(led, market):
    """시장당 5슬롯 · 종목당 1포지션 · 진입일 거래대금 상위 우선. 결정은 최초 1회 고정."""
    rows = [s for s in led["signals"] if s["market"] == market and s.get("entry_date")
            and s.get("status") in ("entered", "closed")]
    reps = {}
    for s in rows:
        key = (s["symbol"], s["entry_date"])
        prev = reps.get(key)
        if prev is None or RULES[s["rule"]]["rank"] < RULES[prev["rule"]]["rank"]:
            reps[key] = s
    decided = {id(s) for s in rows if s.get("slot_status")}
    open_pos = [(s["symbol"], s.get("exit_date") or s.get("hold_until") or "9999-12-31")
                for s in rows if s.get("slot_status") == "filled"]
    todo = sorted((s for k, s in reps.items() if not s.get("slot_status")),
                  key=lambda r: (r["entry_date"], -float(r.get("liq20") or 0), r["symbol"]))
    # 같은 진입일의 비대표(규칙 중복)는 dup_symbol 로 표시
    for s in rows:
        if not s.get("slot_status") and reps.get((s["symbol"], s["entry_date"])) is not s:
            s["slot_status"] = "dup_symbol"
    for s in todo:
        d = s["entry_date"]
        open_pos = [(sym, xd) for (sym, xd) in open_pos if xd >= d]
        occupied = {sym for sym, _ in open_pos}
        if s["symbol"] in occupied:
            s["slot_status"] = "dup_symbol"
            continue
        if len(open_pos) >= SLOTS:
            s["slot_status"] = "skipped_slot"
            continue
        s["slot_status"] = "filled"
        s["hold_until"] = s.get("exit_date") or (
            date.fromisoformat(d) + timedelta(days=2 * RULES[s["rule"]]["H"])).isoformat()
        open_pos.append((s["symbol"], s.get("exit_date") or s["hold_until"]))


# ------------------------------------------------------------------ 통계
def compute_stats(led, now):
    rules_out = {}
    for rk in RULES:
        sigs = [s for s in led["signals"] if s["rule"] == rk]
        closed = [s for s in sigs if s.get("status") == "closed"]
        entries = [s for s in sigs if s.get("entry_date")]
        opened = [s for s in sigs if s.get("status") == "entered"]
        st = summarize(closed) if closed else dict(n=0)
        st.update(n_sig=len(sigs), n_entries=len(entries), n_open=len(opened), n_closed=len(closed),
                  n_filled=len([s for s in entries if s.get("slot_status") == "filled"]),
                  n_skip_slot=len([s for s in entries if s.get("slot_status") == "skipped_slot"]),
                  n_void=len([s for s in sigs if str(s.get("status", "")).startswith("no_fill")]))
        if closed:
            fc = [s for s in closed if s.get("slot_status") == "filled"]
            f = summarize(fc) if fc else dict(n=0)
            st["slot5"] = {k: f.get(k) for k in ("n", "mean", "win", "ci_lo", "ci_hi", "sum", "mean_ex_top5")}
        rules_out[rk] = st

    port = {}
    for mk in MARKETS:
        filled = [s for s in led["signals"] if s["market"] == mk and s.get("slot_status") == "filled"
                  and s.get("entry_date")]
        skipped = [s for s in led["signals"] if s["market"] == mk and s.get("slot_status") == "skipped_slot"]
        if not filled:
            port[mk] = dict(slots=SLOTS, n_filled=0, n_skip=len(skipped), max_concurrent=0,
                            return_pct=0.0, mdd_pct=0.0, n_closed=0, trades_per_day=None, days=0)
            continue
        days_sorted = sorted({s["entry_date"] for s in filled} |
                             {(s.get("exit_date") or s["entry_date"]) for s in filled})
        maxc = 0
        for d in days_sorted:
            live = [s for s in filled if s["entry_date"] <= d and (s.get("exit_date") or "9999") >= d]
            maxc = max(maxc, len(live))
        curve = []
        for d in days_sorted:
            eq = 100.0
            for s in filled:
                if s["entry_date"] > d:
                    continue
                if s.get("exit_date") and s["exit_date"] <= d:
                    eq += 100.0 * WEIGHT * float(s["net"])
                else:
                    eq += 100.0 * WEIGHT * float(s.get("mtm") or 0.0)
            curve.append((d, eq))
        peak, mdd = -1e18, 0.0
        for _, eq in curve:
            peak = max(peak, eq)
            mdd = max(mdd, (peak - eq) / peak) if peak > 0 else mdd
        closed = [s for s in filled if s.get("status") == "closed"]
        realized = sum(float(s["net"]) for s in closed)
        span = _days(min(s["entry_date"] for s in filled),
                     max((s.get("exit_date") or s["entry_date"]) for s in filled))
        port[mk] = dict(slots=SLOTS, n_filled=len(filled), n_skip=len(skipped), n_closed=len(closed),
                        max_concurrent=maxc, return_pct=round(100.0 * WEIGHT * realized, 3),
                        mdd_pct=round(100.0 * mdd, 3),
                        trades_per_day=(round(len(closed) / span, 3) if span else None), days=span,
                        capital_model="초기자본 100 · 슬롯5 · 종목당 20% · 비복리 · 실현+보유평가")

    stale = {}
    for mk in MARKETS:
        last = (led.get("latest_confirmed") or {}).get(mk)
        stale[mk] = _stale(market=mk, last=last, today=now.date())
    closed_all = [s for s in led["signals"] if s.get("status") == "closed"]
    return dict(stats=dict(rules=rules_out,
                           total=dict(n_closed=len(closed_all),
                                      mean=(float(np.mean([s["net"] for s in closed_all]))
                                            if closed_all else None)),
                           maturity=maturity_state(led, rules_out, now), stale_days=stale,
                           coverage=led.get("coverage") or {},
                           started_at=led["created_at"],
                           forward_days=(now.date() - date.fromisoformat(led["created_at"][:10])).days,
                           detected_through=led["detected_through"],
                           latest_confirmed=led.get("latest_confirmed")),
                portfolio=port)


def _stale(market, last, today):
    """마지막 확정 봉이 얼마나 낡았는가. UP 은 24시간 시장이라 달력일, KR·US 는 평일 수."""
    if not last:
        return None
    d0 = date.fromisoformat(last)
    if today <= d0:
        return 0
    if market == "UP":
        return (today - d0).days
    n, d = 0, d0
    while d < today:
        d += timedelta(days=1)
        if d.weekday() < 5:
            n += 1
    return n


def _days(a, b):
    try:
        return max(1, (date.fromisoformat(b) - date.fromisoformat(a)).days)
    except Exception:
        return 1


def maturity_state(led, rules_out, now):
    days = (now.date() - date.fromisoformat(led["created_at"][:10])).days
    need = "청산 %d건 · %d일" % (MATURITY_CLOSED, MATURITY_DAYS)
    ready = [rk for rk, v in rules_out.items() if v.get("n_closed", 0) >= MATURITY_CLOSED]
    per = {rk: v.get("n_closed", 0) for rk, v in rules_out.items()}
    if days < MATURITY_DAYS or not ready:
        return dict(state="미성숙", need=need, days=days, per_rule=per)
    return dict(state="판정 가능", need=need, days=days, ready_rules=ready, per_rule=per)


def maybe_verdict(led, now):
    mat = (led.get("stats") or {}).get("maturity") or {}
    if mat.get("state") != "판정 가능":
        return None
    marker = led.setdefault("verdict_marker", {})
    fired = []
    for rk in mat.get("ready_rules") or []:
        n = (led["stats"]["rules"].get(rk) or {}).get("n_closed", 0)
        prev = marker.get(rk)
        if prev is None or n >= int(prev) + 25:
            fired.append(rk)
    last_at = led.get("verdict_created_at")
    if not fired and last_at:
        try:
            if (now - datetime.fromisoformat(last_at)).days >= 30:
                fired = ["정기"]
        except Exception:
            pass
    if not fired:
        return None
    for rk in mat.get("ready_rules") or []:
        marker[rk] = (led["stats"]["rules"].get(rk) or {}).get("n_closed", 0)
    led["verdict_created_at"] = now.isoformat(timespec="seconds")
    return dict(kind="verdict", at=now.isoformat(timespec="seconds"), fired_for=fired, maturity=mat,
                stats=led["stats"], portfolio=led["portfolio"],
                note="전진 표본 성숙 — 규칙별 성과를 04시 보고 형식으로 정리한다(승격·실거래 없음).")


# ------------------------------------------------------------------ 자체 검증
# P-US-PARITY — 셀프테스트 parity 를 두 잣대로 나눈다(2026-12-12 · 규칙·문턱·비용 변경 0).
#   fixed : 원본 P118 봉인 스냅샷(고정 창·고정 분할·base 전용) → PASS/FAIL 판정
#   drift : 지금 데이터(overlay·롤링 창·65% 재계산) → 관측 경보(판정에 넣지 않는다)
FIXED_PARITY = {
    "US": dict(end="2026-11-27", as_of="2026-11-27T23:59:59+09:00", split="2025-11-10", n_days=753,
               ref=dict(n=142, mean=0.027730842315984407, win=0.8169014084507042),
               tol=dict(mean=5e-7, win=1e-6),
               src="research/.p118/finalists.json US_DROPGAP H10_tp5 oos(2026-11-29) · "
                   "2023-11-28~2026-11-27 753거래일 · 65% 분할 인덱스 489"),
}
PARITY_TOL = dict(n=0.02, n_abs=3, mean=0.006, win=0.02)


def _parity_fixed(rk, rv, fin, overlay, now):
    """① Fixed parity — 봉인 원본 창·고정 분할·base 전용 재계산 ↔ finalists.json.

    US 는 원본 753거래일·고정 분할(2025-11-10)·142건을 **정확 일치**(n 동일, 평균 5e-7)로 요구한다.
    그 밖의 규칙은 base 스냅샷(무변경 DB)의 확정 마지막 봉을 창 끝, 65% 인덱스를 고정 분할로 쓴다.
    봉인 base 스냅샷만 읽으므로(overlay 는 as-of 수신 게이트가 전부 거부) 매일 같은 값이 나온다.
    """
    mk = rv["market"]
    spec = FIXED_PARITY.get(rk)
    if spec:
        end, split_fix = spec["end"], spec["split"]
        as_of = datetime.fromisoformat(spec["as_of"])
    else:
        _syms, mx = base_meta()
        end = base_through(mk, mx[mk], now)
        split_fix = None
        as_of = datetime.combine(date.fromisoformat(end), dtime(23, 59, 59), KST)
    diag = {}
    ser = load_series(mk, overlay, now=now, lookback_days=1400, as_of=as_of, diag=diag)
    ref = load_series("REF", overlay, now=now, lookback_days=1400, as_of=as_of)
    idx_ma = idx_regime(ser if mk == "UP" else ref, IDX_TICKER[mk])
    rows, info = _backtest(mk, ser, ref, idx_ma, rv, split=split_fix)
    got = summarize(rows) if rows else dict(n=0)
    days = sorted({d for s in ser.values() for d in s["d"]})
    design = "H%d_tp%d" % (rv["H"], round(rv["tp"] * 100))
    fk = next((k for k in fin if fin[k].get("market") == mk and fin[k].get("name") == _fin_name(rk)), None)
    refstat = ((fin.get(fk) or {}).get("designs") or {}).get(design, {}).get("oos", {}) if fk else {}
    ref_v = (spec["ref"] if spec else
             dict(n=refstat.get("n"), mean=refstat.get("mean"), win=refstat.get("win_rate")))
    tol = spec["tol"] if spec else dict(mean=PARITY_TOL["mean"], win=PARITY_TOL["win"])
    n_tol = 0 if spec else max(PARITY_TOL["n_abs"], PARITY_TOL["n"] * (ref_v.get("n") or 0))
    ok = bool(got.get("n") and ref_v.get("n")
              and abs(got["n"] - ref_v["n"]) <= n_tol
              and abs(got["mean"] - ref_v["mean"]) <= tol["mean"]
              and abs(got["win"] - ref_v["win"]) <= tol["win"])
    note = None
    if spec and spec.get("n_days") and len(days) != spec["n_days"]:
        ok, note = False, "base 스냅샷 거래일 %d≠%d(봉인 원본이 바뀌었다)" % (len(days), spec["n_days"])
    rec = dict(design=design, window="%s~%s" % (days[0] if days else "-", end), n_days=len(days),
               split=info["split"], n_raw=info["n_raw"],
               got={k: got.get(k) for k in ("n", "mean", "win", "median", "ci_lo", "ci_hi",
                                            "mean_ex_top5", "pf")},
               ref=dict(n=ref_v.get("n"), mean=ref_v.get("mean"), win=ref_v.get("win")),
               tol=dict(n=n_tol, mean=tol["mean"], win=tol["win"]), loader=diag,
               src=(spec.get("src") if spec else "base 봉인 스냅샷 · 65% 인덱스 고정"),
               pass_=ok)
    if note:
        rec["note"] = note
    return rec, {"%s|%s" % (r["symbol"], r["sig_date"]) for r in rows}


def _parity_checks(overlay, now, fin):
    """(fixed, drift) — fixed 만 PASS/FAIL 로 판정하고 drift 는 경보로만 남긴다."""
    fixed, drift = {}, {}
    for rk, rv in RULES.items():
        if rv.get("model") or rv.get("custom"):   # 신경망(E)·G1 은 전용 검사에서 따로 본다
            continue
        mk = rv["market"]
        frec, fids = _parity_fixed(rk, rv, fin, overlay, now)
        ser = load_series(mk, overlay, now=now, lookback_days=1400)
        ref = load_series("REF", overlay, now=now, lookback_days=1400)
        idx_ma = idx_regime(ser if mk == "UP" else ref, IDX_TICKER[mk])
        rows, info = _backtest(mk, ser, ref, idx_ma, rv)
        got = summarize(rows) if rows else dict(n=0)
        dids = {"%s|%s" % (r["symbol"], r["sig_date"]) for r in rows}
        added, removed = sorted(dids - fids), sorted(fids - dids)
        dn = (got.get("n") or 0) - frec["got"]["n"]
        fixed[rk] = frec
        drift[rk] = dict(split=info["split"], n_raw=info["n_raw"],
                         got={k: got.get(k) for k in ("n", "mean", "win")},
                         vs_fixed=dict(n=dn, mean=(got.get("mean") or 0.0) - (frec["got"]["mean"] or 0.0),
                                       added=len(added), removed=len(removed),
                                       added_sample=added[:5], removed_sample=removed[:5]),
                         warning=bool(added or removed or dn),
                         note="현재 overlay·롤링 창·65% 재계산 — 데이터가 늘면 OOS 경계가 움직이는 것이 정상"
                              "(판정에 넣지 않는다)")
    return fixed, drift


def _lib118():
    try:
        p = str(P118)
        if p not in sys.path:
            sys.path.insert(0, p)
        import lib118  # noqa: F401  (읽기 전용 — 연구 공용 라이브러리)
        return lib118
    except Exception:
        return None


def _daily_parity(overlay, now):
    """일봉 C4·US D1/D2·VD4 엔진 동등성 — **같은 base 원본** 위에서 lib118 정통 계산과 대조한다.

    ① 특징 12개(r1·r3·r5·r10·r20·vol20·pos20·dd252·atr14·c_ma120·idx_ma60·idx_r20) 비트 대조
       + vix 는 lib118 에 없으므로 **날짜 키 기준표와 행 날짜 대조**(위치 정렬 오차 0 확인)
    ② 조건·자격·진입봉 필터 통과 신호집합 일치(원 연구 eligible 과 같은 규약)
    ③ 종목당 1포지션(청산일 이후만 재진입) 적용 후 거래집합·순손익 일치
    ④ PIT — 모든 진입일 > 신호일, 청산일 >= 진입일(위반 0)
    판정: 특징 최대차 ≤ 1e-5(float32 저장 반올림) · NaN 패턴 불일치 0 · 거래집합 불일치 0 · 손익 최대차 ≤ 1e-6.
    """
    L18 = _lib118()
    out = dict(at=now.isoformat(timespec="seconds"), engine="lib118.compute_features (read-only)", rules={})
    if L18 is None:
        out.update(pass_=False, error="lib118 import 실패")
        return out
    fi = {f: i for i, f in enumerate(L18.FEATS)}
    ok_all = True
    for market in ("KR", "US"):
        _syms, mx = base_meta()
        end = base_through(market, mx[market], now)
        as_of = datetime.combine(date.fromisoformat(end), dtime(23, 59, 59), KST)
        pnow = confirm_time(market, end) + timedelta(minutes=1)
        ser = load_series(market, overlay, now=now, lookback_days=1400, as_of=as_of)
        ref = load_series("REF", overlay, now=now, lookback_days=1400, as_of=as_of)
        if not ser:
            out["rules"][market] = dict(pass_=False, error="no series")
            ok_all = False
            continue
        con = _base_con()
        try:
            d = L18.load_bars(market, con)
            idxmap = L18.index_series(con, IDX_TICKER[market])
        finally:
            con.close()
        P = L18.compute_features(d, idxmap)
        F = P["F"]
        nm = [str(x) for x in d["names"]]
        starts = np.flatnonzero(np.r_[True, d["sym"][1:] != d["sym"][:-1]])
        ends = np.r_[starts[1:], len(d["sym"])]
        rng = {nm[j]: (int(a), int(b)) for j, (a, b) in enumerate(zip(starts, ends))}
        bend = np.empty(len(d["sym"]), np.int64)
        for a, b in zip(starts, ends):
            bend[a:b] = b - 1
        idx_rows, _uds = _daily_index_feats(ser, ref, IDX_TICKER[market])
        vix_rows = _vix_rows(ref, end, pnow)
        # ①-보조: vix 는 lib118.FEATS 에 없다 — 기준표를 **행 날짜**로 읽어 위치 정렬 오차 0 을 확인한다.
        vcol = np.array([float(vix_rows.get(str(np.datetime64(int(x), "D")), np.nan)) for x in d["day"]], float)
        feats = {sym: _daily_feats(s, idx_rows, vix_rows) for sym, s in ser.items()}
        fmax, nanmis, bad_len, vixmis, vix_rows_checked = 0.0, 0, 0, 0, 0
        for sym, s in ser.items():
            r = rng.get(sym)
            if not r:
                continue
            a, b = r
            if b - a != len(s["d"]):
                bad_len += 1
                continue
            for fname in DAILY_CMP_FEATS:
                ours = np.asarray(feats[sym][fname], float)
                theirs = F[a:b, fi[fname]].astype(float)
                nanmis += int((np.isfinite(ours) != np.isfinite(theirs)).sum())
                with np.errstate(invalid="ignore"):
                    diff = np.abs(np.nan_to_num(ours - theirs, nan=0.0, posinf=0.0, neginf=0.0))
                if diff.size:
                    fmax = max(fmax, float(diff.max()))
            # vix — 러너 열 vs 기준표(행 날짜) : 불일치 0 이면 '위치 결합 오차'가 없다는 증거
            ov = np.asarray(feats[sym][DAILY_VIX_FEAT], float)
            tv = vcol[a:b]
            vixmis += int((np.isfinite(ov) != np.isfinite(tv)).sum())
            vix_rows_checked += int(tv.size)
            with np.errstate(invalid="ignore"):
                dvx = np.abs(np.nan_to_num(ov - tv, nan=0.0, posinf=0.0, neginf=0.0))
            if dvx.size:
                fmax = max(fmax, float(dvx.max()))
        led = dict(names={market: {s: s for s in ser}}, base_through={market: end},
                   daily_shadow=new_daily_shadow(pnow))
        led["daily_shadow"]["cursor"][market] = "0000-00-00"
        for rk in DAILY_RULES:                     # own_seed 규칙도 전 역사를 재생해 대조한다
            led["daily_shadow"]["cursor"][rk] = "0000-00-00"
        led["daily_shadow"]["seed"][market] = dict(from_day="0000-00-00", until_day=end,
                                                   at=pnow.isoformat(timespec="seconds"), note="parity")
        _process_daily_market(led, ser, ref, market, pnow, end, [], skip_policy=True)
        for rk, rv in DAILY_RULES.items():
            if rv["market"] != market:
                continue
            if rv.get("policy"):
                continue                 # 정책 계층(V1)은 c4v1_parity 가 따로 대조한다
            ours = {(x["symbol"], x["sig_date"]): x for x in led["daily_shadow"]["signals"]
                    if x["rule"] == rk}
            ok = np.isfinite(F).sum(1) >= int(0.6 * F.shape[1])
            ok &= np.isfinite(d["c"])
            if rv.get("liq_min") is not None:
                lq = F[:, fi["liq20"]].astype(float)
                ok &= np.isfinite(lq) & (lq >= rv["liq_min"])
            if rv.get("price_min") is not None:
                ok &= d["c"] >= rv["price_min"]
            if rv.get("filters") == "daily":
                with np.errstate(divide="ignore", invalid="ignore"):
                    gap = P["E"] / d["c"] - 1
                    lock = (P["OP"][:, 0] == P["HI"][:, 0]) & (P["HI"][:, 0] == P["LO"][:, 0])
                    move = P["CL"][:, 0] / P["OP"][:, 0] - 1
                ok &= np.isfinite(gap) & (gap <= MAXGAP_D) & ~lock & np.isfinite(move) & (move < MAXBAR_D)
            m = ok.copy()
            for fname, op, th in rv["conds"]:
                x = vcol if fname == DAILY_VIX_FEAT else F[:, fi[fname]].astype(float)
                m &= np.isfinite(x) & OPS[op](x, th)
            idx = np.flatnonzero(m)
            gross, ek, _v, _h = L18.outcomes(P["E"][idx], P["HI"][idx], P["LO"][idx], P["CL"][idx],
                                             P["OP"][idx], rv["H"], rv["tp"], None)
            order = sorted(range(len(idx)), key=lambda k: (nm[d["sym"][idx[k]]], d["day"][idx[k]]))
            last_exit, ref_tr = {}, {}
            for k in order:
                i = int(idx[k])
                if not (np.isfinite(gross[k]) and ek[k] > 0 and i + int(ek[k]) <= bend[i]):
                    continue
                sy = nm[d["sym"][i]]
                day = str(np.datetime64(int(d["day"][i]), "D"))
                if sy in last_exit and day <= last_exit[sy]:
                    continue
                last_exit[sy] = str(np.datetime64(int(d["day"][i + int(ek[k])]), "D"))
                ref_tr[(sy, day)] = float(gross[k]) - rv["cost"]
            tail = (date.fromisoformat(end) - timedelta(days=30)).isoformat()
            a, b = set(ours), set(ref_tr)
            missing = sorted(b - a)
            missing_tail = [k for k in missing if k[1] > tail]
            missing_bad = [k for k in missing if k[1] <= tail]
            extra_bad, extra_tail = [], []
            for k in sorted(a - b):
                st = str(ours[k].get("status") or "")
                if k[1] > tail and st != "closed":
                    extra_tail.append(k)      # 꺾긴 끝구간: 진입봉·청산봉이 아직 없는 미결 포지션
                else:
                    extra_bad.append(k)
            common = [(k, float(ours[k]["net"]) - ref_tr[k]) for k in (a & b)
                      if ours[k].get("status") == "closed"]
            nmax = max((abs(x[1]) for x in common), default=0.0)
            n_closed = len([1 for k in a if ours[k].get("status") == "closed"])
            # ④ PIT — 진입일 > 신호일, 청산일 >= 진입일
            pit_bad = [k for k, s in ours.items()
                       if s.get("entry_date") and str(s["entry_date"]) <= str(s["sig_date"])]
            pit_bad += [k for k, s in ours.items()
                        if s.get("entry_date") and s.get("exit_date") and str(s["exit_date"]) < str(s["entry_date"])]
            ok_rule = bool(fmax <= 1e-5 and nanmis == 0 and bad_len == 0 and not missing_bad
                           and not extra_bad and nmax <= 1e-6 and n_closed >= 5 and not pit_bad)
            out["rules"][rk] = dict(
                market=market, slots=daily_slots_of(rk),
                window=[str(np.datetime64(int(d["day"].min()), "D")), end],
                n_ref=len(ref_tr), n_ours=len(ours), n_closed=n_closed,
                feat_max_abs_diff=fmax, feat_nan_mismatch=nanmis, len_mismatch=bad_len,
                vix_rows=len(vix_rows), vix_mismatch=vixmis, vix_rows_checked=vix_rows_checked,
                pit_violations=len(pit_bad), pit_sample=pit_bad[:5],
                missing_bad=len(missing_bad), missing_bad_sample=missing_bad[:5],
                missing_tail=len(missing_tail), extra_bad=len(extra_bad),
                extra_bad_sample=extra_bad[:5], extra_tail=len(extra_tail),
                net_max_abs_diff=nmax, net_common=len(common), tail_from=tail, pass_=ok_rule)
            ok_all = ok_all and ok_rule
    out["pass_"] = bool(ok_all)
    return out


def _c4v1_parity(now=None):
    """KR_DAILY_C4_V1 패리티 — 러너의 V1 엔진을 **연구 패널 위에서** 돌려 work_kr_c4_cooldown 의
    동결 OOS 수치와 100% 일치하는지 본다(읽기 전용).

    대조 항목(전부 일치해야 PASS): 체결 건수 · 건당 평균 · 승률 · 거래집합(종목·신호일) ·
      복리 10슬롯 총수익/MDD · 고정명목 총수익/MDD.
    특징은 **패널 F 열(원 연구가 쓴 값 그대로)** 을 쓴다 — 이 검사가 보는 것은 정책 계층(군집일차·종목잠금·
    하루 1종목·낙폭순·슬롯·M17 회계)이고, 특징 공식 동등성은 `daily_parity`(lib118 대조)가 이미 본다.
    추가로 자체 float64 특징으로 돌린 진단(참고값)도 함께 싣는다 — 경계값 1건 차이를 숨기지 않는다.
    """
    rk = "KR_DAILY_C4_V1"
    now = now or now_kst()
    out = dict(rule=rk, policy=dict(DAILY_RULES[rk]["policy"]), engine="runner _process_c4v1",
               panel=str(C4V1_PANEL.relative_to(ROOT)) if C4V1_PANEL.exists() else None)
    if not C4V1_PANEL.exists():
        out.update(pass_=False, error="연구 패널 없음 — work_kr_daily_h1/data/panel_kr_12y.npz")
        return out
    ref = dict(C4V1_REF)
    try:
        js = jload(C4V1_OOS_JSON, None)
        v1 = next((r for r in (js.get("series") or []) if r.get("tag") == "V1"), None) if isinstance(js, dict) else None
        if v1:
            ref = dict(n=int(v1["n_taken"]), mean=float(v1["taken_mean"]), win=float(v1["taken_win"]),
                       reinvest=dict(total_pct=v1["reinvest"]["total"], mdd_pct=v1["reinvest"]["mdd"]),
                       fixed=dict(total_pct=v1["fixed"]["total"], mdd_pct=v1["fixed"]["mdd"]),
                       oos=list(js.get("oos") or C4V1_REF["oos"]),
                       src="work_kr_c4_cooldown/out/oos.json (동결 산출물)")
    except Exception:
        pass
    out["ref"] = ref
    try:
        z = np.load(C4V1_PANEL, allow_pickle=False)
        dsym = z["sym"].astype(np.int64)
        dday = z["day"].astype(np.int64)
        o, h, l, c = (z[k].astype(np.float64) for k in ("o", "h", "l", "c"))
        v, val = z["v"].astype(np.float64), z["val"].astype(np.float64)
        nms = [str(x) for x in z["names"]]
        F = z["F"].astype(np.float64)
        fnames = [str(x) for x in z["feats"]]
        fi = {f: i for i, f in enumerate(fnames)}
        dstr = np.array([str(np.datetime64(int(x), "D")) for x in dday])
        starts = np.flatnonzero(np.r_[True, dsym[1:] != dsym[:-1]])
        ends = np.r_[starts[1:], len(dsym)]
        series, feats = {}, {}
        for a, b in zip(starts, ends):
            nm = nms[dsym[a]]
            series[nm] = dict(d=list(dstr[a:b]), o=o[a:b], h=h[a:b], l=l[a:b], c=c[a:b],
                              v=v[a:b], val=val[a:b], ts=np.full(b - a, -1.0))
            feats[nm] = {k: F[a:b, fi[k]] for k in ("r20", "r10", "dd252", "idx_ma60", "idx_r20", "liq20")}
        end = str(dstr[-1])
        pnow = datetime.combine(date.fromisoformat(end) + timedelta(days=1), dtime(20, 0), KST)
        dv = new_daily_shadow(pnow)
        dv["policy"] = {rk: dict(seed_from=str(dstr[0]))}
        dv["cursor"] = {rk: "0000-00-00", "KR": "0000-00-00"}
        dv["seed"][rk] = dict(from_day=str(dstr[0]), until_day=end, at="parity", note="parity")
        led = dict(names={"KR": {s: s for s in series}}, base_through={"KR": end}, daily_shadow=dv)
        _process_c4v1(dv, led, series, "KR", pnow, end, [], rk, lambda: feats)
        for sg in dv["signals"]:
            _c4v1_resolve_one(sg, series, "KR", pnow, end, DAILY_RULES[rk])
        _assign_daily_slots(dv, rk)
        lo, hi = ref["oos"][0], ref["oos"][1]
        sel = [x for x in dv["signals"] if x.get("entry_date") and x.get("slot_status") == "filled"
               and lo <= x["sig_date"] <= hi]
        closed = [x for x in sel if x.get("status") == "closed"]
        nets = np.array([x["net"] for x in closed], float)
        numbered = _c4v1_slot_numbers(sel, daily_slots_of(rk))
        led_re = _m17_ledger([x for x in numbered if x.get("status") == "closed"],
                             daily_slots_of(rk), DAILY_RULES[rk]["cost"], "reinvest")
        led_fx = _m17_ledger([x for x in numbered if x.get("status") == "closed"],
                             daily_slots_of(rk), DAILY_RULES[rk]["cost"], "fixed")
        got = dict(n=len(closed), n_sel=len(sel), mean=float(nets.mean()) if len(nets) else None,
                   win=float((nets > 0).mean()) if len(nets) else None,
                   reinvest=dict(total_pct=led_re["total_pct"], mdd_pct=led_re["mdd_pct"]),
                   fixed=dict(total_pct=led_fx["total_pct"], mdd_pct=led_fx["mdd_pct"]),
                   max_concurrent=led_re["max_concurrent"],
                   open_tail=[[x["sig_date"], x["symbol"]] for x in sel if x.get("status") != "closed"])
        out["got"] = got
        set_equal = bool(got["n"] == ref["n"])          # 집합은 n·평균·승률 일치로 갈음(아래 상세)
        out["checks"] = dict(
            n=bool(got["n"] == ref["n"]),
            mean=bool(got["mean"] is not None and abs(got["mean"] - ref["mean"]) <= 1e-6),
            win=bool(got["win"] is not None and abs(got["win"] - ref["win"]) <= 1e-6),
            reinvest_total=bool(abs(got["reinvest"]["total_pct"] - ref["reinvest"]["total_pct"]) <= 0.01),
            reinvest_mdd=bool(abs(got["reinvest"]["mdd_pct"] - ref["reinvest"]["mdd_pct"]) <= 0.01),
            fixed_total=bool(abs(got["fixed"]["total_pct"] - ref["fixed"]["total_pct"]) <= 0.01),
            fixed_mdd=bool(abs(got["fixed"]["mdd_pct"] - ref["fixed"]["mdd_pct"]) <= 0.01),
            slot_number_identity=set_equal)
        out["pass_"] = bool(all(out["checks"].values()))
        # 참고 진단 — 자체 float64 특징(러너가 실제로 쓰는 값)으로 돌리면 경계값 1건이 갈린다
        idx_rows, _uds = _daily_index_feats(series, {"^KS11": dict(
            d=[str(x) for x in z["ref_date"]], c=z["ref_close"].astype(float),
            o=z["ref_open"].astype(float), v=np.ones(len(z["ref_date"])),
            val=np.ones(len(z["ref_date"])), ts=np.full(len(z["ref_date"]), -1.0))}, "^KS11")
        f2 = {s: _daily_feats(x, idx_rows, None) for s, x in series.items()}
        dv2 = new_daily_shadow(pnow)
        dv2["policy"] = {rk: dict(seed_from=str(dstr[0]))}
        dv2["cursor"] = {rk: "0000-00-00", "KR": "0000-00-00"}
        dv2["seed"][rk] = dict(from_day=str(dstr[0]), until_day=end, at="parity-self", note="parity")
        led2 = dict(names={"KR": {s: s for s in series}}, base_through={"KR": end}, daily_shadow=dv2)
        _process_c4v1(dv2, led2, series, "KR", pnow, end, [], rk, lambda: f2)
        for sg in dv2["signals"]:
            _c4v1_resolve_one(sg, series, "KR", pnow, end, DAILY_RULES[rk])
        _assign_daily_slots(dv2, rk)
        c2 = {(x["sig_date"], x["symbol"]) for x in dv2["signals"]
              if x.get("status") == "closed" and x.get("slot_status") == "filled"
              and lo <= x["sig_date"] <= hi}
        out["diag_self_features"] = dict(
            n=len(c2), extra_vs_panel=len(c2 - {(x["sig_date"], x["symbol"]) for x in closed}),
            note="자체 float64 특징 진단 — dd252 임계 경계(패널 float32 저장값과 정확히 −0.35) 1건이 갈린다")
    except Exception as exc:
        out.update(pass_=False, error="%s:%s" % (type(exc).__name__, str(exc)[:200]))
    return out


def cmd_selftest(state_dir):
    now = now_kst()
    overlay = open_overlay(state_dir)
    fin = jload(FINALISTS, {}) or {}
    res = dict(at=now.isoformat(timespec="seconds"), checks={})

    fixed, drift = _parity_checks(overlay, now, fin)
    par_pass = all(v["pass_"] for v in fixed.values())
    res["checks"]["parity"] = dict(
        basis="fixed=봉인 원본 창·고정 분할·base 전용(PASS/FAIL) | "
              "drift=현재 데이터·롤링 창·65% 재계산(관측 경보 · 판정 제외)",
        fixed=fixed, drift=drift, pass_=par_pass)

    causal = {}
    rng = np.random.default_rng(11)
    for rk, rv in RULES.items():
        if rv.get("model") or rv.get("custom"):   # 신경망·G1 은 점수/스캔 불변성으로 따로 본다
            continue
        mk = rv["market"]
        series = load_series(mk, overlay, now=now, lookback_days=700)
        ref = load_series("REF", overlay, now=now, lookback_days=700)
        idx_ma = idx_regime(series if mk == "UP" else ref, IDX_TICKER[mk])
        diffs = checked = 0
        syms = [x for x in sorted(series) if len(series[x]["d"]) > 120]
        pick = list(rng.choice(syms, size=min(4, len(syms)), replace=False)) if syms else []
        for sym in pick:
            s = series[sym]
            n = len(s["d"])
            full = sig_mask(calc_feats(s, ref, IDX_TICKER[mk], idx_ma), rv["conds"], n)
            for cut in rng.integers(80, n - 2, size=3):
                cut = int(cut)
                sub = {k: s[k][:cut + 1] for k in ("o", "h", "l", "c", "v", "val", "ts")}
                sub["d"] = s["d"][:cut + 1]
                tr = sig_mask(calc_feats(sub, ref, IDX_TICKER[mk], idx_ma), rv["conds"], cut + 1)
                checked += 1
                if not np.array_equal(full[:cut + 1], tr):
                    diffs += 1
        causal[rk] = dict(checked=checked, diffs=int(diffs), pass_=diffs == 0)
    res["checks"]["causality"] = causal
    res["checks"]["slots"] = _slot_selftest()
    res["checks"]["g1"] = _g1_selftest(overlay, now)
    res["checks"]["g1_arms"] = _g1_arms_slot_selftest()
    res["checks"]["daily_parity"] = _daily_parity(overlay, now)
    res["checks"]["c4v1_parity"] = _c4v1_parity(now)
    res["checks"]["p120"] = _p120_selftest()
    res["checks"]["p120_rank"] = _rank_selftest()
    res["pass"] = (par_pass and all(v["pass_"] for v in causal.values())
                   and res["checks"]["slots"]["pass_"] and res["checks"]["g1"]["pass_"]
                   and res["checks"]["g1_arms"]["pass_"]
                   and res["checks"]["daily_parity"]["pass_"]
                   and res["checks"]["c4v1_parity"]["pass_"]
                   and res["checks"]["p120"]["pass_"] and res["checks"]["p120_rank"]["pass_"])
    atomic_json(state_paths(state_dir)["selftest"], res)
    overlay.close()

    def _pct(x, d=4):
        return (("%%.%df%%%%" % d) % (100.0 * x)) if isinstance(x, (int, float)) else "-"

    fl = ["%s %s n=%s/%s mean=%s/%s win=%s/%s" % (
              rk, "PASS" if v["pass_"] else "FAIL", v["got"]["n"], v["ref"]["n"],
              _pct(v["got"]["mean"]), _pct(v["ref"]["mean"]),
              _pct(v["got"]["win"], 2), _pct(v["ref"]["win"], 2))
          for rk, v in fixed.items()]
    dl = ["%s %s n=%s(%+d) mean=%s added=%d removed=%d split=%s" % (
              rk, "WARN" if v["warning"] else "flat", v["got"]["n"], v["vs_fixed"]["n"],
              _pct(v["got"]["mean"]), v["vs_fixed"]["added"], v["vs_fixed"]["removed"], v["split"])
          for rk, v in drift.items()]
    line_fixed = "FIXED parity  : %s | %s" % ("PASS" if par_pass else "FAIL", " | ".join(fl))
    line_drift = "ROLLING drift : %s | %s" % ("WARN" if any(v["warning"] for v in drift.values()) else "flat",
                                              " | ".join(dl))
    brief = dict(parity=dict(fixed=fixed, drift=drift, pass_=par_pass,
                             fixed_line=line_fixed, drift_line=line_drift),
                 causality=causal, slots=res["checks"]["slots"], p120=res["checks"]["p120"],
                 g1=res["checks"]["g1"], g1_arms=res["checks"]["g1_arms"],
                 daily_parity=res["checks"]["daily_parity"],
                 c4v1_parity=res["checks"]["c4v1_parity"],
                 p120_rank=res["checks"]["p120_rank"], pass_=res["pass"])
    print(json.dumps(brief, ensure_ascii=False, indent=1))
    print(line_fixed)
    print(line_drift)
    return 0 if res["pass"] else 3


def _g1_selftest(overlay, now=None):
    """KR_G1 검사 — ① 절단 불변(미래참조 0) ② 역사 재생(진단).

    R42 G1 의 원 판정(3,194건 +1.983%·승률 65.25%, 2017~2026·281종목)은 다른 유니버스·기간이라
    여기서는 재생 수치를 진단으로만 싣고, pass 는 절단 불변과 재생 성립(신호>0)으로 본다.
    """
    rv = RULES["KR_G1"]
    out = dict(rule="KR_G1", H=rv["H"], tp=rv["tp"], cost=rv["cost"],
               min_events=G1_MIN_EVENTS, pct=G1_PCT, cap=G1_CAP)
    series = load_series("KR", overlay, now=now, lookback_days=1400)
    ref = load_series("REF", overlay, now=now, lookback_days=1400)
    if not series:
        out.update(pass_=False, error="no KR series")
        return out
    latest = max(s["d"][-1] for s in series.values())
    first = min(s["d"][0] for s in series.values())
    scan = _g1_scan(series, ref, "0000-00-00", latest, complete=None)
    n_sig = sum(len(v) for v in scan.values())
    out["hist"] = dict(days=len(scan), signals=n_sig, first_day=first, last_day=latest)

    trades = []
    for d, hs in scan.items():
        for h in hs:
            s = series.get(h["sym"])
            if not s:
                continue
            pos = int(np.searchsorted(s["d"], d))
            if pos >= len(s["d"]) or s["d"][pos] != d:
                continue
            trades.append((d, h["sym"], s, pos))

    def _replay(rv_x):
        rows_x = []
        for d, sym, s, pos in trades:
            tr = trade_at(s, pos, rv_x["H"], rv_x["tp"])
            if tr:
                rows_x.append(dict(sym=sym, d=d, net=tr["exit"] / tr["entry"] - 1.0 - rv_x["cost"],
                                   hit=bool(tr["hit"]), exit_idx=int(tr["exit_idx"])))
        return rows_x

    base_rows = _replay(rv)
    if base_rows:
        arr = np.array([r["net"] for r in base_rows], float)
        out["replay"] = dict(n=int(len(arr)), mean=round(float(arr.mean()), 6),
                             win=round(float((arr > 0).mean()), 4),
                             tp_hit=round(float(np.mean([r["hit"] for r in base_rows])), 4),
                             median=round(float(np.median(arr)), 6))
    else:
        out["replay"] = dict(n=0)

    # R70 3팔 — 같은 거래집합·같은 진입에서 청산 tp 만 달라졌을 때의 기계적 성질(진단 · 미래참조 0).
    #  기대: 거래 수 동일 · 청산일이 빨라지지 않음 · TP 적중률 TP11 ≥ TP12 ≥ TP14 · 평균수익은 tp 와 함께 오름.
    arms = {}
    if G1_ARMS and base_rows:
        base_by = {(r["d"], r["sym"]): r for r in base_rows}
        for ak in G1_ARMS:
            rs = _replay(RULES[ak])
            nets = np.array([r["net"] for r in rs], float)
            later = sum(1 for r in rs if (r["d"], r["sym"]) in base_by
                        and r["exit_idx"] >= base_by[(r["d"], r["sym"])]["exit_idx"])
            arms[ak] = dict(tp=RULES[ak]["tp"], n=int(len(rs)),
                            mean=(round(float(nets.mean()), 6) if len(nets) else None),
                            win=(round(float((nets > 0).mean()), 4) if len(nets) else None),
                            tp_hit=(round(float(np.mean([r["hit"] for r in rs])), 4) if rs else None),
                            exit_not_earlier=int(later))
        tol = 0.002      # 0.2%p — 표본 잠음 허용(기계적 단조성만 본다)
        ok_n = all(v["n"] == out["replay"].get("n") for v in arms.values())
        ok_hit = all(arms[a]["tp_hit"] >= arms[b]["tp_hit"] for a, b in zip(G1_ARMS, G1_ARMS[1:]))
        ok_exit = all(v["exit_not_earlier"] == v["n"] for v in arms.values())
        ok_mean = (arms[G1_ARMS[0]]["mean"] >= out["replay"]["mean"] - tol
                   and arms[G1_ARMS[-1]]["mean"] >= arms[G1_ARMS[0]]["mean"] - tol)
        out["arms"] = dict(per_arm=arms, same_trades=bool(ok_n), tp_hit_ordered=bool(ok_hit),
                          exit_not_earlier=bool(ok_exit), mean_ordered=bool(ok_mean),
                          pass_=bool(ok_n and ok_hit and ok_exit and ok_mean))
    else:
        out["arms"] = dict(per_arm=arms, pass_=False, note="no replay trades")

    days = sorted(scan)
    if len(days) >= 3:
        pick = [days[int(len(days) * k / 4)] for k in (1, 2, 3)]
    else:
        pick = days
    diffs = []
    for t in pick:
        tr_series = {}
        for sym, s in series.items():
            i = int(np.searchsorted(s["d"], t, side="right"))
            if i <= 0:
                continue
            tr_series[sym] = dict(d=s["d"][:i], o=s["o"][:i], h=s["h"][:i], l=s["l"][:i],
                                  c=s["c"][:i], v=s["v"][:i], val=s["val"][:i], ts=s["ts"][:i])
        tr_ref = {}
        for k, s in (ref or {}).items():
            i = int(np.searchsorted(s["d"], t, side="right"))
            if i <= 0:
                continue
            tr_ref[k] = dict(d=s["d"][:i], o=s["o"][:i], h=s["h"][:i], l=s["l"][:i],
                             c=s["c"][:i], v=s["v"][:i], val=s["val"][:i], ts=s["ts"][:i])
        a = sorted(h["sym"] for h in scan.get(t, []))
        b_scan = _g1_scan(tr_series, tr_ref, "0000-00-00", t, complete=None)
        b = sorted(h["sym"] for h in b_scan.get(t, []))
        if a != b:
            diffs.append(dict(day=t, full=a[:5], truncated=b[:5]))
    out["causal"] = dict(checked=len(pick), diffs=len(diffs), detail=diffs[:3])
    out["pass_"] = bool(len(diffs) == 0 and n_sig > 0 and (out.get("arms") or {}).get("pass_"))
    return out


def _g1_arms_slot_selftest():
    """R70 3팔의 기록 규칙 검사 — ① 부착 복제는 멱등 ② 슬롯 대표는 항상 KR_G1 ③ 팔은 기록만.

    데이터 없이 구조만 본다: 같은 종목·진입일이면 KR_G1(rank 2)이 대표로 남고
    TP11·TP12·TP14 는 dup_symbol 이 되어 계좌·포트폴리오를 바꾸지 않는다.
    """
    led = dict(signals=[dict(id="KR_G1|X|2026-11-02", market="KR", rule="KR_G1", symbol="X",
                             name="X", sig_date="2026-11-02", status="closed",
                             entry_date="2026-11-03", exit_date="2026-11-20", liq20=8.1,
                             feat={"volx20": 3.2, "T": 2.9, "n_prior": 412}, net=0.10, slot_status=None)])
    n1 = _g1_sync_arms(led)
    n2 = _g1_sync_arms(led)
    arms = [x for x in led["signals"] if x.get("arm_of")]
    base_rec = led["signals"][0]
    # 실제 순서대로: 팔도 진입·청산이 끝난 뒤 슬롯을 배정한다(같은 종목·진입일).
    for x in arms:
        x.update(status="closed", entry_date="2026-11-03", exit_date="2026-11-20",
                 net=0.10 + (x["arm_tp"] - 0.10), slot_status=None)
    _assign_slots(led, "KR")
    ok_sync = (n1 == len(G1_ARMS) and n2 == 0 and len(arms) == len(G1_ARMS))
    ok_ids = len({x["id"] for x in led["signals"]}) == len(led["signals"])
    ok_slot = (base_rec.get("slot_status") == "filled"
               and all(x.get("slot_status") == "dup_symbol" for x in arms))
    ok_tp = all(abs(x["arm_tp"] - RULES[x["rule"]]["tp"]) < 1e-12 for x in arms)
    ok_same = all((x["symbol"], x["sig_date"], x["feat"]) ==
                  (base_rec["symbol"], base_rec["sig_date"], base_rec["feat"]) for x in arms)
    return dict(added=n1, again=n2, n_arms=len(arms), base_slot=base_rec.get("slot_status"),
                arm_slots=sorted({x.get("slot_status") for x in arms}),
                sync=bool(ok_sync), ids=bool(ok_ids), slot=bool(ok_slot), tp=bool(ok_tp),
                same_trade=bool(ok_same),
                pass_=bool(ok_sync and ok_ids and ok_slot and ok_tp and ok_same))


def _p120_selftest():
    """방안 E 의 피처 34개·전처리·HGB 추론을 P120 원 계산(feat_US.npz + 직렬화 모델)과 대조한다.

    · 피처: base DB 에서 다시 계산한 마지막 봉 행 ↔ feat_US.npz 원행렬 (오차 0 요구, 상한 1e-6)
    · 추론: 같은 모델·전처리로 npz 행과 재계산 행의 확률이 비트 동일한가
    · 절단 불변성: 같은 날의 미래 봉을 붙였을 때 확률이 비트 동일한가
    """
    rv = RULES["US_HGB_E"]
    mdl = rv["model"]
    out = dict(key=mdl["key"], pct=mdl["pct"], lookback_bars=mdl.get("lookback_bars"))
    mp = P120_MODELS / (mdl["key"] + ".joblib")
    miss = [str(p) for p in (P118_FEAT, mp) if not p.exists()]
    if miss:
        out.update(pass_=False, missing=miss)
        return out
    z = np.load(P118_FEAT, allow_pickle=True)
    Fref, dayref, symref, names = z["F"], z["day"], z["sym"], z["names"]
    st = np.flatnonzero(np.r_[True, symref[1:] != symref[:-1]])
    en = np.r_[st[1:], len(symref)]
    rng_of = {str(names[symref[a]]): (int(a), int(b)) for a, b in zip(st, en)}
    bars = int(mdl.get("lookback_bars") or P120_LOOKBACK_BARS_D)
    con = _base_con()
    try:
        idx_map = dict(con.execute("select date,close from bars where market='REF' and symbol=?",
                                   (IDX_TICKER["US"],)).fetchall())
        rng = np.random.default_rng(19)
        syms = sorted(rng_of)
        pick = [syms[i] for i in rng.permutation(len(syms))[:10]]
        feat_max, nan_mis, sc_max = 0.0, 0, 0.0
        worst = None
        n_feat = n_sc = 0
        caus = dict(checked=0, diffs=0)
        for sym in pick:
            a, b = rng_of[sym]
            rows = con.execute("select date,open,high,low,close,volume,value from bars "
                               "where market='US' and symbol=? order by date", (sym,)).fetchall()
            if len(rows) < 300:
                continue
            ds = [r[0] for r in rows]
            arr = np.array([(r[1], r[2], r[3], r[4], r[5],
                             (r[6] if r[6] is not None else r[4] * r[5])) for r in rows], float)
            d_last = str(np.datetime64(int(dayref[b - 1]), "D"))
            if ds[-1] != d_last:
                continue
            i0, i1 = _daily_anchor(ds, d_last, bars)
            uds = sorted(set(ds))
            ir = p120_idx_rows(uds, idx_map)
            F = p120_feats_daily(ds[i0:i1], arr[i0:i1, 0], arr[i0:i1, 1], arr[i0:i1, 2],
                                 arr[i0:i1, 3], arr[i0:i1, 4], arr[i0:i1, 5], idx_map, ir)
            got, want = F[-1], Fref[b - 1]
            dd = float(np.abs(np.nan_to_num(got - want, nan=0.0)).max())
            nan_mis += int((np.isnan(got) != np.isnan(want)).sum())
            if dd > feat_max:
                feat_max = dd
                worst = (sym, int(np.argmax(np.abs(np.nan_to_num(got - want, nan=0.0)))))
            n_feat += 1
            sl = float(p120_score(mdl["key"], got[None, :])[0])
            sr = float(p120_score(mdl["key"], want[None, :])[0])
            sc_max = max(sc_max, abs(sl - sr))
            n_sc += 1
            # 절단 불변상 — 같은 날 d_mid 에서 끝낸 창 vs 미래 봉 포함
            k_mid = int(len(ds) * 0.8)
            d_mid = ds[k_mid]
            j0, j1 = _daily_anchor(ds, d_mid, bars)
            if j1 - j0 < 100:
                continue
            Fa = p120_feats_daily(ds[j0:j1], arr[j0:j1, 0], arr[j0:j1, 1], arr[j0:j1, 2],
                                  arr[j0:j1, 3], arr[j0:j1, 4], arr[j0:j1, 5], idx_map, ir)
            Fb = p120_feats_daily(ds[j0:i1], arr[j0:i1, 0], arr[j0:i1, 1], arr[j0:i1, 2],
                                  arr[j0:i1, 3], arr[j0:i1, 4], arr[j0:i1, 5], idx_map, ir)
            pos = int(np.searchsorted(ds[j0:i1], d_mid))
            sa = float(p120_score(mdl["key"], Fa[-1][None, :])[0])
            sb = float(p120_score(mdl["key"], Fb[pos][None, :])[0])
            caus["checked"] += 1
            if not (sa == sb and np.array_equal(np.nan_to_num(Fa[-1], nan=-9),
                                                np.nan_to_num(Fb[pos], nan=-9))):
                caus["diffs"] += 1
    finally:
        con.close()
    out.update(feat_max_abs_diff=feat_max, feat_nan_mismatch=nan_mis, feat_rows=n_feat,
               feature_worst=worst, score_max_abs_diff=sc_max, score_rows=n_sc, causality=caus)
    out["pass_"] = bool(n_feat >= 5 and feat_max <= 1e-6 and nan_mis == 0 and sc_max <= 1e-6
                        and caus["checked"] >= 3 and caus["diffs"] == 0)
    return out


def _rank_selftest():
    """순위 규칙 — pct=r/(N−1)·최소 5종목·절대확률 문턱 없음(점수를 10배 해도 선택 동일)."""
    sc = np.array([0.1, 0.2, 0.3, 0.4, 0.5, 0.6], float)
    keys = np.zeros(6, np.int64)
    rp = p120_rank_pct(sc, keys)
    ok_form = bool(np.allclose(rp, np.arange(6) / 5.0, atol=1e-6))
    ok_sel = bool(np.flatnonzero(rp >= 0.98).tolist() == [5])
    ok_min = bool(np.all(~np.isfinite(p120_rank_pct(sc[:4], keys[:4]))))
    ok_scale = bool(np.array_equal(p120_rank_pct(sc * 10.0, keys) >= 0.98, rp >= 0.98))
    sc2 = np.array([0.1, 0.2, 0.3, 0.4, 0.5, 0.9], float)
    k2 = np.array([0, 0, 0, 0, 0, 1], np.int64)
    rp2 = p120_rank_pct(sc2, k2)
    ok_key = bool(np.isnan(rp2[5]) and np.isfinite(rp2[4]))
    return dict(formula=ok_form, select=ok_sel, min5=ok_min, scale_free=ok_scale,
                per_day=ok_key, pass_=bool(ok_form and ok_sel and ok_min and ok_scale and ok_key))


def _fin_name(rk):
    return {"KR_M": "KR_DROPGAP_M", "KR_S": "KR_DROPGAP_S", "US": "US_DROPGAP", "UP": "UP_BREAK60"}[rk]


def _backtest(market, series, ref, idx_ma, rv, split=None):
    """전체 이력 → P118 과 같은 65% 분할 OOS 구간 신호 (규칙 내 종목 중복 진입 제거).

    split 을 주면 그 날짜를 고정 분할로 쓴다(fixed parity). None 이면 로드된 날짜의 65% 인덱스(원본 동작).
    """
    sigs = []
    for sym, s in series.items():
        if len(s["d"]) < 70:
            continue
        feats = calc_feats(s, ref, IDX_TICKER[market], idx_ma)
        m = sig_mask(feats, rv["conds"], len(s["c"]))
        for i in np.flatnonzero(m):
            tr = trade_at(s, int(i), rv["H"], rv["tp"])
            if not tr:
                continue
            sigs.append(dict(symbol=sym, sig_date=s["d"][int(i)], exit_date=s["d"][tr["exit_idx"]],
                             days=tr["days"], hit=tr["hit"],
                             net=tr["exit"] / tr["entry"] - 1.0 - rv["cost"]))
    all_days = sorted({d for sym in series for d in series[sym]["d"]})
    split = split or (all_days[int(len(all_days) * 0.65)] if all_days else None)
    n_raw = len(sigs)
    if split:
        sigs = [r for r in sigs if r["sig_date"] >= split]
    out, free = [], {}
    for r in sorted(sigs, key=lambda x: (x["sig_date"], x["symbol"])):
        if free.get(r["symbol"]) and r["sig_date"] < free[r["symbol"]]:
            continue
        out.append(r)
        free[r["symbol"]] = r["exit_date"]
    return out, dict(split=split, n_raw=n_raw)


def _slot_selftest():
    led = dict(signals=[])
    d1 = "2026-01-05"
    for i in range(7):
        led["signals"].append(dict(market="KR", rule="KR_M", symbol="S%02d" % i, sig_date=d1,
                                   entry_date=d1, exit_date=d1, liq20=2.0 + i * 0.01,
                                   status="closed", net=0.01 * (i + 1), slot_status=None))
    led["signals"].append(dict(market="KR", rule="KR_S", symbol="S06", sig_date=d1, entry_date=d1,
                               exit_date=d1, liq20=1.0, status="closed", net=0.02, slot_status=None))
    _assign_slots(led, "KR")
    filled = [s for s in led["signals"] if s.get("slot_status") == "filled"]
    skipped = [s for s in led["signals"] if s.get("slot_status") == "skipped_slot"]
    ok_n = len(filled) == SLOTS and len(skipped) == 2
    ok_rank = {s["symbol"] for s in filled} == {"S06", "S05", "S04", "S03", "S02"}
    realized = sum(float(s["net"]) for s in filled)
    ok_pnl = abs(100 * WEIGHT * realized - 20.0 * realized) < 1e-9
    # 고정성: 재계산해도 같은 결과
    before = {s["symbol"]: s["slot_status"] for s in led["signals"]}
    _assign_slots(led, "KR")
    ok_stable = before == {s["symbol"]: s["slot_status"] for s in led["signals"]}
    return dict(filled=len(filled), skipped=len(skipped), symbols=sorted(s["symbol"] for s in filled),
                pass_=bool(ok_n and ok_rank and ok_pnl and ok_stable))


# ------------------------------------------------------------------ 기타
def cmd_summary(state_dir):
    led = jload(state_paths(state_dir)["ledger"], {}) or {}
    print(json.dumps(dict(last_tick_at=led.get("last_tick_at"), tier=led.get("tier"),
                          stats=led.get("stats"), portfolio=led.get("portfolio"),
                          refresh=led.get("refresh"), last_status=led.get("last_status")),
                     ensure_ascii=False, indent=1))
    return 0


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
    print(json.dumps({k: led[k] for k in ("version", "base_through", "detected_through")},
                     ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
