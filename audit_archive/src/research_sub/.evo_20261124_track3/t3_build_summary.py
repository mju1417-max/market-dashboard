#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""트랙3 백데이터 — out/*.json 을 하나의 평가 요약으로 통합.
산출: research/evaluation_summaries/evo_20261124_track3_p2.json
"""
from __future__ import annotations

import hashlib
import json
import os
import sys
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from t3_common import BASE, KST, OUT

EVAL = "<WORKSPACE>/research/evaluation_summaries/evo_20261124_track3_p2.json"


def load(n):
    return json.load(open(f"{OUT}/{n}"))


def sha(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()[:16]


def main():
    audit = load("us_pre_audit.json")
    model = load("us_pre_model.json")
    armb = load("us_armB.json")
    kr = load("kr_censored_ab.json")
    u = audit["markets"]["us_1m"]["total"]
    a = audit["markets"]["us_archive"]["total"]
    out = dict(
        report_id="evo_20261124_track3_p2",
        generated_kst=datetime.now(KST).strftime("%Y-%m-%d %H:%M KST"),
        origin=dict(action="scheduled-actions/🌅-매일-04시-종합-성과-리뷰-보고서",
                    daily_review="research/reports/daily_review_20261124.md",
                    items=["#13 US 프리마켓 volume=0 → 가격전용 모델", "#14 KR 세션종료 CENSORED 익일보유 A/B"]),
        boundary=dict(db_mode="mode=ro + PRAGMA query_only=ON", prod_files_touched=0,
                      reservations_changed=0, strategies_changed=0, telegram_sent=0,
                      live_trading=False, workdir="research/.evo_20261124_track3",
                      sources=dict(kr_db=sha("<WORKSPACE>/scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db"),
                                   us_db=sha("<WORKSPACE>/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db"),
                                   us_archive=sha("<WORKSPACE>/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/archive/us_1m_full_20261109_20261124.db"),
                                   p78_kr_signals="signals_KR_full_part00-06.parquet (152,736 unique signal rows)")),
        item13=dict(
            data_audit=dict(us_1m_premarket_bars=u["pre"], us_1m_premarket_zero_vol_pct=u["pre_zero_pct"],
                            us_1m_premarket_moved_pct=u["pre_moved_pct"],
                            archive_premarket_bars=a["pre"], archive_premarket_zero_vol_pct=a["pre_zero_pct"],
                            archive_premarket_moved_pct=a["pre_moved_pct"],
                            union_premarket_bars_distinct=audit["union"]["premarket_bars_distinct"],
                            union_all_bars_distinct=audit["union"]["all_bars_distinct"],
                            regular_zero_vol_pct_us_1m=u["reg_zero_pct"],
                            regular_zero_vol_pct_archive=a["reg_zero_pct"],
                            by_bucket_archive=audit["markets"]["us_archive"]["by_bucket"]),
            arm_B_frozen_pipeline=armb["premarket"], arm_B_regular_control=armb["regular_first_90min"],
            E1_preopen=model["E1_preopen"], Q_postopen=model["Q_postopen"],
            R_regular_feature_ab=model["R_regular_featureAB"],
            meta=model["meta"]),
        item14=dict(source=kr["source"], policies=kr["policies"],
                    diff=dict(B1_minus_A=kr["diff_B1_minus_A"], B2_minus_A=kr["diff_B2_minus_A"],
                              B3_minus_A=kr["diff_B3_minus_A"]),
                    gap=kr["gap"], gap_risk=kr["gap_risk"], early_drift=kr["early_drift"],
                    cross_check_fix60=kr["cross_check_fix60"],
                    exit_time_mix=kr["exit_time_mix"], calendar_gap_days=kr["calendar_gap_days"],
                    by_day=kr["by_day"], cost_stress_1_5x=kr["cost_stress_1_5x"],
                    cost_pct=kr["cost_pct"], exit_definitions={k: kr[k] for k in
                                                               ("exit_A", "exit_B1", "exit_B2", "exit_B3")},
                    data_limitation=dict(kr_closing_auction_bars_1520_1529=0,
                                         kr_bars_1500_1519=12692,
                                         kr_session_days=10,
                                         note="KR 1분봉에는 15:20~15:29(종가 동시호가) 봉이 10일 전부 0건. "
                                              "'당일 종가 청산'은 실제로 14:5x(77%)·15:0x(21%) 청산이다.")),
        verdicts=dict(
            item13="REJECTED_FOR_EXECUTION / PREDICTIVE_ONLY",
            item13_reason="프리마켓 가격전용 모형은 개장 전 +2% 예측력이 있으나(AUC 0.735, 상위5% 67.2%) "
                          "프리마켓 체결 불가(volume=0)이며, 실행 가능한 개장 후 표본에서는 비용 차감 순손익이 "
                          "전 팔 음수(상위1 −0.39%, 상위3 −0.42%, 기준선 −0.46%)로 모형 우위가 유의하지 않다.",
            item14="REJECTED_FOR_DEPLOYMENT",
            item14_reason="익일보유는 평균 −0.09~−0.19%p로 당일 청산보다 나쁘고 일별 부호가 뒤집힌다(CI 0 포함). "
                          "갭 하위 5% −3.93%, −5% 이하 2.37%. 당일 청산(A)도 −0.37%/건으로 손실이며 "
                          "원인은 비용 0.41%가 총수익 +0.037%의 11배라는 점이다."))
    os.makedirs(os.path.dirname(EVAL), exist_ok=True)
    json.dump(out, open(EVAL, "w"), ensure_ascii=False, indent=1)
    print("wrote", EVAL, os.path.getsize(EVAL))


if __name__ == "__main__":
    main()
