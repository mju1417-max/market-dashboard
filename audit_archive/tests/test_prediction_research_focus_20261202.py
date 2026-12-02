#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""test_prediction_research_focus_20261202.py — #28582 연구 코드의 단위 검증.

검증 대상
  1) forecast_eval.m_capture 의 **사전포착(lead>0) / 진행 중(0~300초)** 분리가 실제로 갈리는가
  2) m_fillable_net 의 재생 제외 사유 버킷과 짝비교(집행가−기준가)가 맞는가
  3) 본 연구의 AUC/Brier 블록이 알려진 값에서 맞는가

실행: python3 -m pytest research/tests/test_prediction_research_focus_20261202.py -q
"""
import os
import sys

sys.path.insert(0, "<WORKSPACE>/research")
import forecast_eval as FE  # noqa: E402
import prediction_research_focus_20261202 as R  # noqa: E402


def _pred(market, symbol, ts):
    return {"market": market, "symbol": symbol, "decision_ts": ts}


def test_capture_strict_vs_in_progress():
    base = 1_800_000_000
    events = [
        {"event_key": "e1", "market": "UP", "symbol": "KRW-A", "first_ts": base + 1000},
        {"event_key": "e2", "market": "UP", "symbol": "KRW-B", "first_ts": base + 5000},
        {"event_key": "e3", "market": "UP", "symbol": "KRW-C", "first_ts": base + 5600},
    ]
    preds = [
        _pred("UP", "KRW-A", base + 400),     # 사전(lead 600초)
        _pred("UP", "KRW-B", base + 5120),    # 진행 중(시작 120초 뒤)
        _pred("UP", "KRW-C", base + 7000),    # 음성 대조: 급등 1400초 뒤 → 진행 중 창(300초) 밖
    ]
    out = FE.m_capture(preds, events)
    assert out["n_events"] == 3
    assert out["captured"] == 2
    assert out["strict"]["captured"] == 1
    assert out["in_progress"]["captured"] == 1
    assert out["strict"]["lead_sec_median"] == 600
    assert out["watchlist"]["strict"] == 1
    assert out["watchlist"]["in_progress"] == 1
    # 감시종목 한정: C 도 원장에 예측이 있으므로 3건 모두 감시종목이지만, C 는 창 밖이다.
    assert out["watchlist"]["n_events"] == 3


def test_fillable_net_reasons_and_paired():
    rows = []
    for i in range(10):
        rows.append({"_replay_ok": True, "_ff": {"ts": 100, "px": 101.0, "delay_sec": 10},
                     "_fill_delay_sec": 10, "_entry_ref": 100.0,
                     "_net_up_1m_first_fillable": -0.5, "_net_ledger_entry_ref": -0.2})
    rows.append({"_replay_skip": "봉 희박(5봉<최소 30)", "_net_ledger_entry_ref": 0.4})
    rows.append({"_replay_skip": "판단 이후 1분봉 없음", "_net_ledger_entry_ref": 0.1})
    rows.append({"_replay_skip": "체결 지연 400초>300초", "_net_ledger_entry_ref": -1.0})
    out = FE.m_fillable_net(rows)
    ex = out["excluded"]
    assert ex["replay_ok"] == 10 and ex["skipped"] == 3
    assert ex["reasons"]["봉 희박(<30봉)"] == 1
    assert ex["reasons"]["판단 이후 1분봉 없음"] == 1
    assert ex["reasons"]["체결 지연(>300초)"] == 1
    pf = out["paired_fillable_vs_entry_ref"]
    assert pf["n"] == 10
    assert abs(pf["mean_diff_pct"] + 0.3) < 1e-9
    assert pf["fill_better_rate"] == 0.0
    assert abs(pf["px_gap_median_pct"] - 1.0) < 1e-9


def test_brier_block_known():
    xs = [(0.2, 0), (0.8, 1)]
    b = R.brier_block([0.2, 0.8], [0, 1])
    assert abs(b["brier"] - 0.04) < 1e-12
    assert b["brier_skill"] is not None and b["brier_skill"] > 0
    assert b["auc"] == 1.0
