#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P81 트랙C — 사전 고정 프로토콜(결과 보기 전에 고정). 산출: out/protocol_<MK>.json"""
from __future__ import annotations

import json
import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p81c_common as M  # noqa: E402

PROTO = dict(
    version="P81C_H1_H2_H3_v1",
    frozen_at="2026-11-24T01:0x KST (평가 스크립트 실행 전)",
    entry=dict(rule="C_new", detail="확인봉(종가>신호봉 종가) 다음 봉 시가, 신호봉 종가 대비 상한 +0.5%, 가용 후 300초",
               chase="같은 확인 규칙에서 상한만 해제(무제한) — 이미 오른 종목 추격 대조군"),
    exit=dict(rule="TP2/SL1.5/120", tie="같은 봉 동시 터치는 SL 우선(보수)"),
    cost=dict(note="왕복 1회만 차감", value_pct=M.COST, double_sensitivity="gross - 2×cost"),
    cooldown_sec=1800, caps_per_day=[3, 10, 30], price_floor=M.PRICE_FLOOR,
    turnover_floor=M.FLOOR,
    h1=dict(name="상대강도 초기 변화 + 짧은 눌림/회복 확인",
            watch="rel30>=0.5 and rng_15>=0.8 and 직전 10봉 최대 rel30 < 0.5",
            pullback="내부 관찰 후 min(low) <= 신호봉 종가 × (1-0.3%)",
            recovery="이후 봉 종가 > 직전 봉 고가 그리고 >= 신호봉 종가 × 0.995",
            max_wait_bars=15, internal_vs_user="watch_ts(내부 관찰)와 alert_ts(사용자 발송) 분리 기록"),
    h2=dict(name="알림당 기대순수익 직접 추정",
            target="y = 체결 시 net(gross-cost), 미체결 0 — '거래 생략' 기준선 포함",
            models=["GradientBoostingRegressor(d=3,n=120,lr=0.05,sub=0.5,seed=81)",
                    "Ridge(alpha=10) 강건성", "LogisticRegression 체결확률", "LogisticRegression P(fmax120>=2%)"],
            comparison="P(목표 +2% 도달) 순위 vs 기대순수익 순위 — 같은 후보·예산",
            label_use="fmax120은 학습 라벨·사후 평가에만 사용(실시간 입력 금지)"),
    h3=dict(name="보유 중 N1 발생 또는 5분 무반응 청산/축소",
            n1="rng_60<=1.20 & tv_z2>=3.0 & ret_5>=0.3 & ma20_gap>=0 & ret_60<=3.0 & close_pos_5>=0.6",
            n1_cut="보유 중 첫 N1 봉의 다음 봉 시가 전량(50% 축소 병기, 비례수수료 → 추가비용 0)",
            nr5="진입 후 5분 시점 수익률 < +0.2% → 그 종가 청산",
            same_entry="모든 변형은 같은 진입 ID 사용 — 진입효과/청산효과 분리"),
    metrics=dict(primary="고유 알림 1건당 비용 차감 순손익(미체결 0)",
                 secondary=["체결 1건당 순손익", "체결률", "3슬롯 포트폴리오 수익률", "실현 MDD",
                            "독립 평가 거래일 수", "관측가능 +5% 사건 포착률", "알림 정밀도",
                            "+2/+3/+5% 도달률(고유 체결 1회 카운트)"],
                 ci="거래일 클러스터 부트스트랩 95%(1,000회, seed 81)"),
    min_sample=dict(fills=100, independent_days=8, note="미달이면 우열 단정 금지·'판정 불가'"),
    risk=dict(slots=3, e0=100.0, fixed_notional=True, mdd_limit_pct=20.0, no_leverage=True),
    promotion=dict(
        state="HISTORICAL_OOS_CANDIDATE",
        conditions=["알림 1건당 순손익 > 0 이고 거래일 클러스터 95% CI 하한 > 0",
                    "체결 1건당 순손익 > 0",
                    "비용 2배 · +2분 지연에서도 부호 유지",
                    "체결 ≥ 100건 · 독립 거래일 ≥ 8일",
                    "정밀도 기저배수 ≥ 2배(알림 후 60분 내 +5%)",
                    "같은 창·같은 예산에서 기존 공식 대비 알림당 순손익 개선"],
        note="모두 만족할 때만 별도 버전 비거래 Shadow 동결 초안 작성. 실거래·자동주문 금지."),
    boundaries=["원천 DB mode=ro + query_only", "운영 수집기·예약·동결 전략 무수정",
                "텔레그램 미발송", "산출물은 research/.p81_track_c/ 아래만"],
)


def main():
    for market in ("UP", "KR", "US"):
        d = M.load_index(market)
        pass
        p = dict(PROTO)
        p["market"] = market
        p["cutoff_ts"] = M.CUTOFF
        p["source"] = dict(UP=".p64_long_data 90일 아카이브",
                           KR="kr_1m.db", US="archive/us_1m_full_20261109_20261124.db ∪ us_1m.db")[market]
        json.dump(p, open(f"{M.OUT}/protocol_{market}.json", "w"), ensure_ascii=False, indent=1)
        print("wrote protocol", market)


if __name__ == "__main__":
    main()
