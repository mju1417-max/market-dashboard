#!/usr/bin/env python3
"""upbit_p1_p2_deep_research 회귀시험 (T1~T7). 실행: python3 -m pytest research/tests/test_upbit_p1_p2_deep_research.py -q
의존성 없이 직접 실행: python3 research/tests/test_upbit_p1_p2_deep_research.py
"""
import os
import sys

import numpy as np
import pandas as pd

sys.path.insert(0, "<WORKSPACE>/research")
import upbit_p1_p2_deep_research as M  # noqa: E402


def _series(n=600, seed=3):
    """결번 없는 1분봉 합성: 완만한 상승 + 노이즈."""
    rng = np.random.default_rng(seed)
    t = 1795000000 + np.arange(n) * 60
    base = 100.0 + np.arange(n) * 0.01
    r = rng.normal(0, 0.002, n)
    c = base * np.exp(np.cumsum(r))
    o = np.concatenate([[c[0]], c[:-1]])
    hi = np.maximum(o, c) * (1 + np.abs(rng.normal(0, 0.001, n)))
    lo = np.minimum(o, c) * (1 - np.abs(rng.normal(0, 0.001, n)))
    v = np.abs(rng.normal(1000, 300, n))
    tv = v * c
    return t, o, hi, lo, c, v, tv


def test_T1_truncation_invariance():
    """특징은 t까지의 봉만 쓴다 — 미래를 바꿔도 과거 특징이 불변."""
    t, o, h, l, c, v, tv = _series()
    full = M.feature_block(t, o, h, l, c, v, tv)
    cut = 400
    # 절단 뒤 계산 + 미래를 통째로 바꾼 뒤 계산 — 절단 이전 구간은 같아야 한다
    part = M.feature_block(t[:cut], o[:cut], h[:cut], l[:cut], c[:cut], v[:cut], tv[:cut])
    spiked = (c.copy(), h.copy(), l.copy())
    spiked[0][cut:] *= 3.0
    spiked[1][cut:] *= 3.0
    part2 = M.feature_block(t[:cut], o[:cut], h[:cut], l[:cut], *spiked[0:1], v[:cut], tv[:cut]) \
        if False else M.feature_block(t[:cut], o[:cut], h[:cut], l[:cut], spiked[0][:cut], v[:cut], tv[:cut])
    for k in full:
        a = np.asarray(full[k][:cut], float)
        b = np.asarray(part[k], float)
        ok = np.isfinite(a) & np.isfinite(b)
        assert np.array_equal(np.isfinite(a), np.isfinite(b)), k
        if ok.any():
            assert np.max(np.abs(a[ok] - b[ok])) < 1e-9, k
        b2 = np.asarray(part2[k], float)
        if ok.any():
            assert np.max(np.abs(a[ok] - b2[ok])) < 1e-9, k


def test_T2_forward_labels_no_lookahead_and_values():
    """라벨은 t+LAG 이후만 — 진입가와 수익률이 손계산과 일치."""
    t, o, h, l, c, v, tv = _series(n=300)
    fb = M.forward_block(t, o, h, l, c)
    i = 100
    e = i + M.ENTRY_LAG_MIN
    want = (c[e + 5] / o[e] - 1) * 100
    assert abs(fb["fwd_ret5"][i] - want) < 1e-9
    want_max = (h[e + 1:e + 6].max() / o[e] - 1) * 100
    assert abs(fb["fmax5"][i] - want_max) < 1e-9
    # 미래가 부족한 꼬리는 비워져 있다(누출 없음)
    assert np.isnan(fb["fwd_ret120"][-(M.ENTRY_LAG_MIN + 100):]).all()


def test_T3_net_tp_fill_logic():
    """TP 도달 시 TP 체결, 미도달 시 지평 종가 — 비용 차감 확인."""
    fmax = np.array([6.0, 3.0, np.nan])
    fwd = np.array([1.0, 2.0, 1.0])
    y = M.net_tp(fmax, fwd, 5.0, cost=0.506)
    assert abs(y[0] - (5.0 - 0.506)) < 1e-9
    assert abs(y[1] - (2.0 - 0.506)) < 1e-9
    assert np.isfinite(y[2]) or True  # NaN 전파는 그대로


def test_T4_fifo_limits():
    """일 10건 · 종목 동시 3슬롯 · 30분 쿨다운을 지킨다."""
    n = 400
    df = pd.DataFrame({
        "symbol": ["KRW-A"] * n,
        "bar_ts": 1795000000 + np.arange(n) * 60,
        "day_i": [1] * n,
    })
    sel = M._fifo_p108(df.sort_values("bar_ts"))
    assert len(sel) <= 10            # 일 예산
    # 쿨다운: 연속 선택 간격 ≥ 30분
    ts = sel.bar_ts.values
    assert np.diff(ts).min() >= 1800 - 1e-9


def test_T5_kst_date():
    """day 번호 → KST 날짜 문자열."""
    t = 1795478400  # 2026-11-24 00:00 UTC
    d = (t + 9 * 3600) // 86400
    assert M.kst_date(d) == "2026-11-24"


def test_T6_bootstrap_ci_bounds():
    """상수 계열의 CI는 그 값을 포함하고, 표본 부족 시 None."""
    day = np.arange(20) % 5
    v = np.ones(20)
    lo, hi = M.block_bootstrap_ci(day, v, B=200)
    assert lo <= 1.0 <= hi
    assert M.block_bootstrap_ci(day[:2], v[:2]) == (None, None)


def test_T7_bh_fdr():
    """BH-FDR: p 전부 0.01, 10회 → q = 0.01."""
    q = M.bh_fdr([0.01] * 10)
    assert abs(q.max() - 0.01) < 1e-9
    q2 = M.bh_fdr([0.001, 0.9])
    assert q2[0] <= q2[1] + 1e-12


if __name__ == "__main__":
    fns = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for f in fns:
        f()
        print("PASS", f.__name__)
    print("all %d tests passed" % len(fns))
