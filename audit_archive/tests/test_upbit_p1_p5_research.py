#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""upbit_p1_p5_research 회귀·누수 시험 (T1~T8).

실행: python3 -m pytest research/tests/test_upbit_p1_p5_research.py -q
의존성 없이: python3 research/tests/test_upbit_p1_p5_research.py
"""
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, "<WORKSPACE>/research")
import upbit_p1_p5_research_20261202 as M  # noqa: E402

STAGE = Path("<WORKSPACE>/research/.p1p5")


def _frames(n=400, seed=11, start=1795000000):
    """1분봉 합성(결번 없음)."""
    rng = np.random.default_rng(seed)
    t = start + np.arange(n) * 60
    c = 100.0 * np.exp(np.cumsum(rng.normal(0, 0.004, n)))
    o = np.concatenate([[c[0]], c[:-1]])
    h = np.maximum(o, c) * (1 + np.abs(rng.normal(0, 0.002, n)))
    l = np.minimum(o, c) * (1 - np.abs(rng.normal(0, 0.002, n)))
    v = np.abs(rng.normal(1000, 200, n))
    tv = v * c
    return {"KRW-A": (t, o, h, l, c, v, tv)}


def test_T1_feature_truncation_invariance():
    """T1 — 판단 시각 이후 봉을 바꿔도 그 시점 특징이 변하지 않는다(미래참조 없음)."""
    fr = _frames()
    t = fr["KRW-A"][0]
    dec = int(t[200]) + 60
    req = pd.DataFrame({"market": ["KRW-A"], "dec_epoch": [dec]})
    base = M.time_feats_for(fr, {}, req).iloc[0]
    # 미래 전체를 3배로 바꾼 프레임
    t2, o2, h2, l2, c2, v2, tv2 = (x.copy() for x in fr["KRW-A"])
    cut = 201
    c2[cut:] *= 3.0
    h2[cut:] *= 3.0
    l2[cut:] *= 3.0
    fr2 = {"KRW-A": (t2, o2, h2, l2, c2, v2, tv2)}
    alt = M.time_feats_for(fr2, {}, req).iloc[0]
    for k in ("ret5", "ret15", "ret60", "range_pos", "dist_high60", "dist_low60", "rng60",
              "log_tv60", "tv5_share", "vol_ratio", "vcontract", "ret_from_open", "up_frac", "prior15"):
        a, b = base.get(k), alt.get(k)
        if pd.isna(a) and pd.isna(b):
            continue
        assert abs(float(a) - float(b)) < 1e-9, k


def test_T2_receipt_availability_blocks_late_bar():
    """T2 — 늦게 수신된 봉은 판단 시점 특징에 쓰이지 않는다."""
    fr = _frames()
    t = fr["KRW-A"][0]
    # 모든 봉을 판단 시각 +6시간 뒤에 받았다고 영수증에 기록
    rt = t.copy()
    rr = t + 6 * 3600
    rcpt = {"KRW-A": (rt, rr)}
    dec = int(t[200]) + 60
    req = pd.DataFrame({"market": ["KRW-A"], "dec_epoch": [dec]})
    out = M.time_feats_for(fr, rcpt, req)
    assert len(out) == 0, "늦게 수신된 봉만 있으면 특징이 없어야 한다(결측)"
    # 영수증이 제때 도착하면 정상 계산되고, feat_ts 는 dec-60 이하
    rcpt2 = {"KRW-A": (rt, t + 60)}
    out2 = M.time_feats_for(fr, rcpt2, req)
    assert len(out2) == 1
    assert int(out2.iloc[0].feat_ts) <= dec - 60
    # 판단 시각을 10분 뒤로 미루면 feat_ts 도 뒤로 간다(시간 정합)
    out3 = M.time_feats_for(fr, rcpt2, pd.DataFrame({"market": ["KRW-A"], "dec_epoch": [dec + 600]}))
    assert int(out3.iloc[0].feat_ts) >= int(out2.iloc[0].feat_ts)


def test_T3_surge_label_is_future_only():
    """T3 — 급등 라벨은 판단 시각 이후 60분 창만 본다(과거 급등은 라벨 0)."""
    t = 1795000000 + np.arange(200) * 60
    P = pd.DataFrame({"market": ["KRW-A"] * 200, "t": t})
    E = pd.DataFrame({"symbol": ["KRW-A", "KRW-A"], "start_ts": [int(t[10]), int(t[150])]})
    lab = M.panel_surge_labels(P, E)
    # t[10] 급등: 라벨 창 (t+60, t+3660] — 60분 이내 앞쪽 행만 1
    assert lab[0] == 1 and lab[5] == 1 and lab[8] == 1
    assert lab[9] == 0          # t[9]+60 == 급등 시작 → 창은 개구간이라 제외
    assert lab[11] == 0         # 급등 이후 행은 그 급등으로 라벨되지 않는다
    # t[150] 급등: t[89]+3660 == t[150] 은 포함, t[88] 은 창 밖
    assert lab[89] == 1 and lab[88] == 0
    assert lab[149] == 0        # t[149]+60 == 급등 시작 → 창 밖
    assert lab[148] == 1
    assert lab[150] == 0


def test_T4_slot_equity_respects_slots():
    """T4 — 동시 보유 상한과 실제 진입·청산 시각을 지킨다(중첩 거래 제한)."""
    df = pd.DataFrame({
        "entry_epoch": [100, 110, 120, 400],
        "exit_epoch": [400, 400, 400, 800],
        "pnl": [1.0, 1.0, 1.0, 1.0],
    })
    r1 = M.slot_equity(df, slots=1, compound=True)
    assert r1["n"] == 2 and r1["max_concurrent"] == 1   # 100 진입, 400 청산 후 400 진입
    r3 = M.slot_equity(df, slots=3, compound=True)
    assert r3["n"] == 4 and r3["max_concurrent"] == 3
    # 자본: 1슬롯 복리면 +1% 두 번 → 100 → 101 → 102.01
    assert abs(r1["end"] - 102.01) < 0.01
    r2 = M.slot_equity(df, slots=2, compound=False)
    assert r2["n"] == 3                                 # 2슬롯: 100·110 진입, 120 은 슬롯 없음
    assert abs(r2["end"] - 101.5) < 0.01                # 단리: 50×(1%×3회)


def test_T5_path_sim_sequencing_and_no_lookahead():
    """T5 — 같은 봉에서 TP·SL 이 겹치면 SL 먼저(보수), 진입은 decide 이후 첫 봉."""
    n = 100
    t = 1795000000 + np.arange(n) * 60
    o = np.full(n, 100.0)
    h = np.full(n, 100.0)
    l = np.full(n, 100.0)
    c = np.full(n, 100.0)
    h[5] = 106.0     # 5번 봉에서 TP 닿음
    l[5] = 97.0      # 같은 봉에서 SL 도 닿음
    fr = {"KRW-A": (t, o, h, l, c, np.ones(n), np.ones(n))}
    req = pd.DataFrame({"market": ["KRW-A"], "decide_epoch": [int(t[1])]})
    out = M.path_sim(fr, req).iloc[0]
    assert out["why_tp5_sl2"] == "sl", "같은 봉 TP/SL 동시 → SL 우선(보수)"
    assert abs(out["net_tp5_sl2"] - (-2.0 - M.M.COST_TAKER_RT_PCT)) < 1e-9
    assert int(out["entry_epoch"]) >= int(t[1]) + 60, "진입은 판단 이후 봉"


def test_T6_definition_consistency():
    """T6 — 4집단 분해가 원장 정의와 일치(합계·배타 분류)."""
    g = json.loads((STAGE / "groups_stage.json").read_text(encoding="utf-8"))
    c = g["counts"]
    assert sum(c.values()) == g["episode_denominator"]
    assert c["B"] + c["C"] + c["D"] + c.get("X3", 0) + c.get("X6", 0) == g["episode_denominator"]
    assert g["A"]["fail"]["n"] + g["A"]["succ"]["n"] == g["A"]["all"]["n"]
    assert g["A"]["fail"]["win"] == 0.0 and g["A"]["succ"]["win"] == 1.0
    # P1 보고서 대조값(2026-12-01 23:35)과 같은 정의임을 확인 — 시간이 지나면 표본만 늘고 정의는 같다
    reg = g["p1_report_regression"]["episode_level"]
    assert reg.get("②규칙 미충족(감시 중)", 0) >= 201
    assert reg.get("⑤종목 선택 실패", 0) + reg.get("⑤종목 선택 실패(비유동·감시 밖)", 0) >= 163
    assert c["D"] >= 37


def test_T7_alert_rule_uses_panel_not_future():
    """T7 — 사전 경보 규칙의 특징은 라벨 창(t+60~) 이전 봉만 쓴다(패널 빌더 정의 확인)."""
    import upbit_p1_p2_deep_research as B
    n = 300
    rng = np.random.default_rng(5)
    t = 1795000000 + np.arange(n) * 60
    c = 100 * np.exp(np.cumsum(rng.normal(0, 0.003, n)))
    o = np.concatenate([[c[0]], c[:-1]])
    h = np.maximum(o, c) * 1.001
    l = np.minimum(o, c) * 0.999
    tv = np.abs(rng.normal(1e6, 1e5, n))
    fb = B.feature_block(t, o, h, l, c, np.ones(n), tv)
    cut = 200
    part = B.feature_block(t[:cut], o[:cut], h[:cut], l[:cut], c[:cut], np.ones(cut), tv[:cut])
    for k in ("dist_low60", "range_pos", "ret60", "tv5_share"):
        a = np.asarray(fb[k][:cut], float)
        b = np.asarray(part[k], float)
        ok = np.isfinite(a) & np.isfinite(b)
        assert np.max(np.abs(a[ok] - b[ok])) < 1e-9, k


def test_T8_pnl_stats_and_ci():
    """T8 — 통계 도우미: 승률·PF·CI 하한이 맞고 표본 부족 시 None."""
    x = np.array([1.0, -1.0, 2.0, -0.5])
    s = M.pnl_stats(x, np.array(["d1", "d1", "d2", "d2"]))
    assert s["n"] == 4 and abs(s["mean"] - 0.375) < 1e-9
    assert abs(s["pf"] - (3.0 / 1.5)) < 1e-9
    assert M.pnl_stats(np.array([]))["n"] == 0
    lo, hi = M.paired_delta_ci(np.array(["d1"] * 3), np.array([1.0, -1.0, 2.0]), np.array([True, False, True]))
    assert lo is None and hi is None, "일 수 < 2 이면 CI 없음"


if __name__ == "__main__":
    fns = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    ok = 0
    for f in fns:
        f()
        print("PASS", f.__name__)
        ok += 1
    print("all %d tests passed" % ok)
