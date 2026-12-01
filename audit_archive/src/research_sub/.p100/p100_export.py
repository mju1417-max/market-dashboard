#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""p100 — 보고서용 백데이터 JSON 조립 (matrix/stage2/base 결과를 한 파일로)."""
from __future__ import annotations

import json
import os
import sys

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import p100_core as C

OUTJ = "<WORKSPACE>/research/evaluation_summaries/p100_cross_asset_leadlag_20261128.json"
M = json.load(open(os.path.join(HERE, "matrix.json")))
MK = ["UP", "UPL", "UP90", "KR", "US"]
COVER = {
    "UP": dict(rows=2549122, symbols_all=304, what="업비트 1분봉 라이브+이력(중복 0)", src="upbit_1m.db + archive part"),
    "UPL": dict(rows=2549122, symbols_all=304, what="UP 전체 종목 확대(거래대금 하한 100만원/일)", src="upbit_1m.db + archive part"),
    "UP90": dict(rows=13638640, symbols_all=300, what="업비트 공식 90일 1분봉 아카이브(.p64_long_data/day, 2026-08-24~11-22)", src="parquet 90일(상위 120종)"),
    "KR": dict(rows=7732305, symbols_all=3170, what="한국주식 1분봉 라이브+이력 3파트", src="kr_1m.db + archive parts"),
    "US": dict(rows=7978337, symbols_all=2448, what="미국주식 1분봉 라이브+이력 4파트", src="us_1m.db + archive parts"),
}
NAMES = {"UP": "업비트", "UPL": "업비트(확대)", "UP90": "업비트 90일 장기", "KR": "한국주식", "US": "미국주식"}


def main():
    out = dict(
        report_id="p100_cross_asset_leadlag_20261128",
        generated_at_kst="2026-11-28",
        title="업종·대장주→후발주 전파(교차 종목 선도-후행) 1분봉 검증",
        verdict="REJECT",
        verdict_note="3시장+확대+90일 장기 = 5개 유니버스·25개 구성에서 비용 차감 후 CI 하한 양수 0건. "
                     "대장 급등 신호는 같은 후발주 무작위 진입(placebo)보다 나쁘거나 같고, "
                     "클러스터 전체에도 시장 대비 전파가 관측되지 않음.",
        data=dict(markets={}, total_rows=sum(v["rows"] for k, v in COVER.items() if k not in ("UPL", "UP90")),
            long_archive_rows=COVER["UP90"]["rows"]),
        design=dict(
            entry="신호 t 이후 첫 체결봉(t+5분, 최대 +8분) 종가",
            exit="진입 후 첫 체결봉(t+5+H분, 최대 +5분) 종가 · 당일 내 미체결 시 당일 마지막 체결가(폴백)",
            cost_rt_pct=dict(UP=0.1999, KR=0.2999, US=0.1999),
            cluster="평가일 시작 전 트레일링 5일 15분수익률 상관(당일 정보 0), 유동성 상위 400종, 상위 25 파트너",
            leader="해당 분 r15 상위 1% & r15 ≥ 절대임계(UP/KR 1.0%, US 0.8%) & r5>0 & 거래대금 60분 중앙값 2배 이상 & 체결·활성",
            follower="상관 임계 이상 · r15 ≤ 0(lag)/±0.3(mild)/≤-1.0(deep) · 대장과 격차 ≥1.0%p · 15분 중 5~8분 이상 체결",
            dedupe="대장 30분·후발주 30분 중복 금지, 일 20슬롯 상한",
            splits="평가일 시간순 IS(앞 55%)/OOS(뒤 30%), 일 블록 부트스트랩 95% CI 3,000회",
            checks="상위3건 제외, 시장 EW 초과, placebo(같은 후발주 무작위 시각), 120분 창, TP/SL 조합"),
    )
    for m in MK:
        g = C.load(m)
        days = g["days"]
        c = C.cfg_for(m)
        res = dict(market=m, name=NAMES[m], cfg=c, coverage=COVER[m],
                   grid=dict(days=int(g["C"].shape[0]), nslot=int(g["NS"]), universe=int(g["C"].shape[2]),
                             first_day=str(days[0]), last_day=str(days[-1])))
        res["runs"] = M[m]
        try:
            res["stage2"] = json.load(open(os.path.join(HERE, f"stage2_{m}.json")))
        except OSError:
            pass
        try:
            res["baseline"] = json.load(open(os.path.join(HERE, f"base_{m}.json")))
        except OSError:
            pass
        out["data"]["markets"][m] = res
    os.makedirs(os.path.dirname(OUTJ), exist_ok=True)
    json.dump(out, open(OUTJ, "w"), ensure_ascii=False, indent=1, default=str)
    print("wrote", OUTJ, os.path.getsize(OUTJ), "bytes")


if __name__ == "__main__":
    main()
