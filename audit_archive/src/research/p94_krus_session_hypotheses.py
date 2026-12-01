#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""92차 3항 — KR·US 시장별 '낙폭 반등형' 가설을 91차 사실과 분리해 연구 대기열에 남긴다(쓰기: knowledge.db).

무엇을 하는가
  1) 91차 표본에서 **사실(fact)** 로 확인된 시장 차이를 그대로 적는다(UP 상승 지속형 vs KR·US 낙폭 반등형).
  2) 그 차이의 **원인 가설(cause_hypothesis)** 을 시장별 2개씩 등록한다 — 사실과 섞지 않는다.
     · KR-1 모집단 구조: KR 급등은 '당일 낙폭 뒤 반등'에서 나오므로 ret30 상승 조건이 모집단을 좁힌다.
     · KR-2 청산·선별 불일치: KR 반등 폭이 작아(중앙 1%대) 고정 TP5/SL3·120분이 비대칭 손실을 만든다.
     · US-1 세션 개시 가격발견: US 신호가 개장 초반·저유동성 구간에 몰려 OOS에서 무너진다.
     · US-2 표본 부족: US OOS 3세션·60건으로는 판정 불가 — 세션이 더 쌓이면 정밀도가 안정화된다.
  3) 각 가설에 **재평가 조건**을 걸어 daily_dev_retests 에 남긴다(신규 KR 09:00 세션 / US 18:00 세션 이후).
     조건은 `research/p94_krus_session_watch.py` 가 읽어 due 여부를 판정한다(무과금 Python).

경계
  · knowledge.db 의 hypotheses·daily_dev_retests 에만 **행을 추가**한다(다른 표·기존 행 무변경).
  · 실행 전 원본을 research/backups_92nd/ 에 백업한다. 실거래·주문·발동 잠금과 무관하다.
  · 같은 hypothesis_id 가 이미 있으면 덮어쓰지 않는다(insert or ignore) — 재실행 안전.

사용: python3 research/p94_krus_session_hypotheses.py [--dry-run]
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sqlite3
import sys
from datetime import datetime, timedelta, timezone

WS = "<WORKSPACE>"
QUEUE_DB = os.path.join(WS, "scheduled-actions", "🔬-자가발전-패턴-연구", "state", "knowledge.db")
BACKUP_DIR = os.path.join(WS, "research", "backups_92nd")
OUT_DIR = os.path.join(WS, "research", ".p94_krus")
KST = timezone(timedelta(hours=9))
TASK = "DDEV-20261127-03"
# 신규 세션 기준 시각(지시 3항: KR 09:00 이후 · US 18:00 이후)
KR_OPEN_EP = int(datetime(2026, 11, 27, 9, 0, tzinfo=KST).timestamp())
US_OPEN_EP = int(datetime(2026, 11, 27, 18, 0, tzinfo=KST).timestamp())
DATA_CUTOFF = "2026-11-27T06:52"

FACT = {
    "source": "91차 3시장 사건-대조군 분석(research/reports/gpt_91st_pattern_discovery_20261127.md §2.2·§2.3·§4)",
    "definition": "사건 = t 에서 전방 60분 고가가 종가 대비 +3% 이상 도달, t = 상승 직전 마지막 판단봉(종목당 120분 비중복)",
    "market_state_before_event": {
        "UP": {"ret_from_open_pct": 2.80, "range_pos": 0.35, "dist_high60_pct": -3.48,
               "vcontract": 0.93, "vol_ratio": 1.07},
        "KR": {"ret_from_open_pct": -2.28, "range_pos": 0.13, "dist_high60_pct": -2.98,
               "vcontract": 0.82, "vol_ratio": 0.94},
        "US": {"ret_from_open_pct": -2.43, "range_pos": 0.15, "dist_high60_pct": -2.94,
               "vcontract": 0.88, "vol_ratio": 1.08},
    },
    "common_trailing_pullback": {"note": "3시장 공통으로 급등 직전 5~15분은 하락(눌림)이고 AUC(사건>대조군) 0.27~0.38",
                                 "ret5_median_pct": {"UP": -0.50, "KR": -0.41, "US": -0.52}},
    "same_skeleton_transfer_result": {
        "KR": {"hypotheses": 3, "is_mean_net_pct": [0.34, 0.23, 0.21],
               "oos_mean_net_pct": [-0.44, -1.73, -0.30],
               "oos_precision_plus3_pct_vs_base": "18.3% vs 4.2%(p=3.2e-5) — 예측은 유지, 손익만 음수"},
        "US": {"hypotheses": 3, "verdict": "보류 1(IS 13.9% → OOS 6.7%, p=0.39, OOS +0.10%/건 n=60) · 기각 2(OOS -0.69%·-0.62%)"},
    },
    "realtime_capture_rate_pct": {"KR": 0.12, "US": 0.32,
                                  "note": "prod_signals 기준, 전 기간 — KR·US는 실시간 신호가 사실상 없다"},
    "cost_roundtrip_pct": {"UP": 0.1999, "KR": 0.2999, "US": 0.1999},
}

HYPOTHESES = [
    dict(
        hypothesis_id="P91_KR_REBOUND_POPULATION_CAUSE_1",
        market="KR",
        bucket="cause:population_structure",
        rationale=("[KR 낙폭 반등형 — 원인 가설 ①] 91차 사실: KR +3% 사건 직전 상태는 당일 시가 대비 -2.28%·60분 레인지 위치 0.13으로 "
                   "'당일 하락 뒤 반등'에서 출발한다(UP +2.80%·0.35와 반대). 가설: 그래서 UP용 'ret30 상승 지속' 조건을 그대로 옮기면 "
                   "모집단이 '이미 반등이 시작된 소수'로 좁혀져 IS에서만 강하고 OOS에서 평균회귀한다. "
                   "검증 예측: KR 신호를 '낙폭 조건(ret_from_open <= -1.5%) + 레인지 하단 + 짧은 눌림'으로 다시 세우면 "
                   "OOS 정밀도가 기준율 대비 유지되면서 건당 순손익이 0을 넘는다(왕복 0.2999% 차감)."),
        spec=dict(kind="cause_hypothesis", not_a_trading_rule=True,
                  market="KR", decision_time="봉 마감 직후(트레일링 특징만)",
                  fact_reference="fact.market_state_before_event.KR",
                  cause=dict(id="C1", statement="KR 급등의 모집단은 '당일 낙폭 반등형'이라 UP의 상승 지속 조건이 모집단을 뒤집는다",
                             mechanism="시가 대비 -2%대 낙폭 상태에서 짧은 눌림 뒤 반등이 시작된다(평균회귀형 수급)"),
                  testable_prediction=dict(rule_skeleton=["ret_from_open <= -0.015", "range_pos <= 0.30",
                                                         "ret5 <= -0.002", "tv60 >= 5e7"],
                                           exit="보유60분 종가 + 민감도 TP1.5/SL3 h60",
                                           metric="OOS +3% 정밀도 > 기준율 & 건당 순손익 > 0",
                                           data="KR 1분봉 신규 세션(2026-11-27 09:00 KST 이후)"),
                  falsifier="새 세션에서 낙폭 조건 신호의 OOS 정밀도가 기준율 이하이거나 건당 순손익이 다시 음수"),
        status="inconclusive",
        retest=dict(type="new_session", market="KR", session_open_kst="2026-11-27T09:00:00+09:00",
                    session_open_ep=KR_OPEN_EP, min_new_bars=20000, min_new_events_3pct=30, min_days=1,
                    needs="KR 09:00 이후 신규 1분봉·+3% 사건이 조건을 채우면 같은 규칙으로 OOS 재판정"),
    ),
    dict(
        hypothesis_id="P91_KR_REBOUND_EXIT_MISMATCH_CAUSE_2",
        market="KR",
        bucket="cause:exit_selection_mismatch",
        rationale=("[KR 낙폭 반등형 — 원인 가설 ②] 91차 사실: KR 후보 3개는 OOS 정밀도가 기준율의 4배(18.3% vs 4.2%, p=3.2e-5)로 "
                   "예측은 맞았는데 OOS 건당 손익이 -0.44%/-1.73%/-0.30%로 전부 음수였다. 가설: 원인은 예측이 아니라 청산·선별이다 — "
                   "KR 반등의 60분 실현 상승폭이 중앙 1%대라 고정 TP5/SL3·120분 사양이 '+3% 미달 시 -3% SL'의 비대칭 손실을 만들고, "
                   "하루 20건 예산을 약한 신호까지 채워 체결됐다. "
                   "검증 예측: TP1.5%/보유30분 + 거래대금 상위 20% 필터에서 OOS 건당 순손익이 개선되고 PF>1이 된다."),
        spec=dict(kind="cause_hypothesis", not_a_trading_rule=True,
                  market="KR",
                  fact_reference="fact.same_skeleton_transfer_result.KR",
                  cause=dict(id="C2", statement="KR 반등 폭이 작아 TP/SL 비대칭과 20건 예산 채우기가 손익을 음수로 만든다",
                             mechanism="실현 상승폭 중앙 1%대 vs SL -3% / 왕복비용 0.2999% / 약한 신호까지 체결"),
                  testable_prediction=dict(variants=[dict(exit="TP1.5/SL3 h30", filter="tv60 상위 20%"),
                                                    dict(exit="보유30분 종가", filter="tv60 상위 20%")],
                                           metric="OOS 건당 순손익 > 0 & PF > 1 & 상위 1건 제외 유지",
                                           data="KR 1분봉 신규 세션(2026-11-27 09:00 KST 이후)"),
                  falsifier="청산·선별을 바꿔도 OOS 손익이 음수이거나 정밀도가 기준율 이하로 떨어짐"),
        status="inconclusive",
        retest=dict(type="new_session", market="KR", session_open_kst="2026-11-27T09:00:00+09:00",
                    session_open_ep=KR_OPEN_EP, min_new_bars=20000, min_new_events_3pct=30, min_days=1,
                    needs="KR 09:00 이후 신규 1분봉·+3% 사건이 조건을 채우면 청산 사양 A/B 를 같은 표본에서 비교"),
    ),
    dict(
        hypothesis_id="P91_US_REBOUND_SESSION_CAUSE_1",
        market="US",
        bucket="cause:session_open_price_discovery",
        rationale=("[US 낙폭 반등형 — 원인 가설 ①] 91차 사실: US +3% 사건 직전 상태는 시가 대비 -2.43%·레인지 0.15(낙폭 반등형)이고, "
                   "IS 9일 정밀도 13.9%가 OOS 3일 6.7%로 반토막(p=0.39). 가설: US 급등 신호가 세션 개시 직후 가격발견 구간과 "
                   "저유동성 구간에 몰려 OOS에서 재현되지 않았다. "
                   "검증 예측: 개장 후 30분을 제외하고 60분 거래대금 상위 20%만 쓰면 OOS 정밀도가 기준율(5.3%)을 넘고 "
                   "건당 순손익이 0 이상이 된다."),
        spec=dict(kind="cause_hypothesis", not_a_trading_rule=True,
                  market="US",
                  fact_reference="fact.market_state_before_event.US + fact.same_skeleton_transfer_result.US",
                  cause=dict(id="C3", statement="US 신호가 개장 초반·저유동성 구간에 몰려 OOS 재현성이 낮다",
                             mechanism="세션 초반 가격발견 변동 + 프리마켓 유동성 부족 → 신호-체결 갭"),
                  testable_prediction=dict(rule_skeleton=["minute_of_session >= 30", "tv60 상위 20%",
                                                         "ret15 <= -0.002", "ret30 >= 0.0034"],
                                           exit="보유60분 종가",
                                           metric="OOS +3% 정밀도 > 기준율 & 건당 순손익 >= 0",
                                           data="US 신규 세션(2026-11-27 18:00 KST 이후)"),
                  falsifier="개장 30분 제외·유동성 상위 20%에서도 OOS 정밀도가 기준율 이하"),
        status="inconclusive",
        retest=dict(type="new_session", market="US", session_open_kst="2026-11-27T18:00:00+09:00",
                    session_open_ep=US_OPEN_EP, min_new_bars=20000, min_new_events_3pct=30, min_days=1,
                    needs="US 18:00 이후 신규 세션 1분봉·+3% 사건이 조건을 채우면 개장 30분 제외·유동성 필터 변형을 재판정"),
    ),
    dict(
        hypothesis_id="P91_US_REBOUND_SAMPLE_CAUSE_2",
        market="US",
        bucket="cause:sample_insufficiency",
        rationale=("[US 낙폭 반등형 — 원인 가설 ②] 91차 사실: US는 라이브 3세션(11-23~25)만 남아 IS 9일 / OOS 3일이었고, "
                   "OOS 60건에서 정밀도 6.7%·p=0.39로 '보류' 판정이었다. 가설: 6.7%는 구조가 아니라 표본 부족의 잡음이며, "
                   "세션이 3개 더 쌓이면 같은 규칙의 OOS 정밀도가 10%대에서 안정된다. "
                   "검증 예측: 세션 6개(누적 OOS n>=120)에서 정밀도가 기준율 대비 p<0.05로 유지되면 C3(구조 가설)은 기각, "
                   "10% 아래로 내려가면 C3이 지지된다."),
        spec=dict(kind="cause_hypothesis", not_a_trading_rule=True,
                  market="US",
                  fact_reference="fact.same_skeleton_transfer_result.US",
                  cause=dict(id="C4", statement="US OOS 3세션·60건은 판정에 부족해 6.7%는 잡음일 수 있다",
                             mechanism="세션 수가 적어 일별 변동이 정밀도를 지배"),
                  testable_prediction=dict(rule_skeleton="91차 US 보류 후보 그대로(ret15<=-0.002, ret30>=0.0034, z_vol>=1.70, 보유60분)",
                                           metric="OOS 세션 6개·n>=120에서 정밀도와 이항 p",
                                           data="US 신규 세션(2026-11-27 18:00 KST 이후) + 기존 OOS"),
                  falsifier="세션이 6개가 되어도 정밀도가 10% 아래로 떨어지고 p가 커짐(→ 구조 가설 C3 지지)"),
        status="inconclusive",
        retest=dict(type="new_session", market="US", session_open_kst="2026-11-27T18:00:00+09:00",
                    session_open_ep=US_OPEN_EP, min_new_bars=20000, min_new_events_3pct=30, min_days=3,
                    needs="US 세션 3개 추가(누적 OOS n>=120) 뒤 같은 규칙 재판정"),
    ),
]


def backup(db):
    os.makedirs(BACKUP_DIR, exist_ok=True)
    tag = datetime.now(KST).strftime("%Y%m%d_%H%M%S")
    dst = os.path.join(BACKUP_DIR, "knowledge.db.bak_p94_krus_%s" % tag)
    shutil.copy2(db, dst)
    return dst


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args(argv)
    os.makedirs(OUT_DIR, exist_ok=True)
    now = datetime.now(KST).isoformat(timespec="seconds")
    if not os.path.exists(QUEUE_DB):
        print(json.dumps({"ok": False, "note": "knowledge.db 없음"}, ensure_ascii=False))
        return 2
    bak = None if a.dry_run else backup(QUEUE_DB)
    con = sqlite3.connect(QUEUE_DB, timeout=30)
    con.execute("pragma busy_timeout=30000")
    inserted, skipped = [], []
    for h in HYPOTHESES:
        spec = dict(h["spec"])
        spec["fact"] = FACT
        spec["retest_condition"] = h["retest"]
        disc = dict(fact=FACT, cause_bucket=h["bucket"], registered_by="DDEV-20261127-03(92차 3항)",
                    fact_vs_hypothesis="fact 는 91차 실측치, cause 는 아직 검증되지 않은 원인 가설이다")
        val = dict(status="inconclusive", verdict="미판정(신규 세션 대기)",
                   verdict_rule="신규 세션 표본이 재평가 조건을 채우면 research/p94_krus_session_watch.py 가 due 로 표시",
                   retest_condition=h["retest"], live_promotion_unchanged={"live_enabled": False},
                   note="이 행은 매매 규칙이 아니라 원인 가설이다 — 승격·발송과 무관하다.")
        cur = con.execute(
            "insert or ignore into hypotheses(hypothesis_id, version, market, source_failure_type, source_bucket,"
            " source_n, rationale, spec_json, features_json, counterexamples_json, discovery_json, validation_json,"
            " holdout_json, status, trigger_sig, data_cutoff, created_at)"
            " values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (h["hypothesis_id"], "p91-krus/1.0.0", h["market"], "P91_MARKET_DIFFERENCE_CAUSE", h["bucket"],
             60, h["rationale"], json.dumps(spec, ensure_ascii=False), json.dumps(
                 dict(feature_set="online_evaluator.compute_feats f0..f17(트레일링)",
                      note="이 가설은 특징 18열 중 시장 상태 열(ret_from_open·range_pos·ret5·tv60)만 쓴다"),
                 ensure_ascii=False),
             json.dumps({}, ensure_ascii=False), json.dumps(disc, ensure_ascii=False),
             json.dumps(val, ensure_ascii=False), None, h["status"], None, DATA_CUTOFF, now))
        if cur.rowcount:
            inserted.append(h["hypothesis_id"])
        else:
            skipped.append(h["hypothesis_id"])
    con.commit()

    # 재평가 조건 → daily_dev_retests
    retests = []
    for h in HYPOTHESES:
        cond = json.dumps(h["retest"], ensure_ascii=False, sort_keys=True)
        rid = "RT-03-" + __import__("hashlib").sha256((TASK + h["hypothesis_id"] + cond).encode()).hexdigest()[:8]
        con.execute("insert or ignore into daily_dev_retests(retest_id, task_id, hypothesis_id, reason, condition_json,"
                    " status, created_at) values(?,?,?,?,?,?,?)",
                    (rid, TASK, h["hypothesis_id"],
                     "91차 사실(시장 차이)에서 나온 원인 가설 — 신규 세션 표본이 조건을 채우면 재판정",
                     cond, "waiting", now))
        retests.append({"retest_id": rid, "hypothesis_id": h["hypothesis_id"], "market": h["market"],
                        "session_open_kst": h["retest"]["session_open_kst"]})
    con.commit()
    rows = con.execute("select retest_id, hypothesis_id, status, condition_json from daily_dev_retests"
                       " where task_id=? order by retest_id", (TASK,)).fetchall()
    con.close()
    out = dict(ok=True, at_kst=now, db=QUEUE_DB, backup=bak,
               inserted=inserted, skipped=skipped, retests=retests,
               db_retests=[dict(zip(["retest_id", "hypothesis_id", "status", "condition_json"], r)) for r in rows])
    json.dump(out, open(os.path.join(OUT_DIR, "hypotheses_registration.json"), "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print(json.dumps({k: out[k] for k in ("ok", "backup", "inserted", "skipped")}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
