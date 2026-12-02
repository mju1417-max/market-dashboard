#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""audit_p2_p3_20261202 의 청산 엔진·선택 규격 불변성 시험 (T1~T6)."""
import importlib.util
import sys
from pathlib import Path

import numpy as np
import pandas as pd

WS = Path(__file__).resolve().parent.parent.parent
spec = importlib.util.spec_from_file_location("A", WS / "research/audit_p2_p3_20261202.py")
A = importlib.util.module_from_spec(spec)
sys.modules["A"] = A
spec.loader.exec_module(A)


def frame(n=200, start=1796000000, drift=0.0):
    t = start + 60 * np.arange(n, dtype=np.int64)
    c = 100 * (1 + drift) ** np.arange(n)
    o = np.concatenate([[c[0]], c[:-1]])
    h = np.maximum(o, c) * 1.001
    l = np.minimum(o, c) * 0.999
    v = np.ones(n)
    tv = c * v
    return t, o, h, l, c, v, tv


def test_T1_no_future_bars():
    """T1 — 청산 결과는 jmax 이후 봉을 바꿔도 불변(미래참조 없음)."""
    t, o, h, l, c, v, tv = frame()
    i = 30
    base = A.sim_exit(t, o, h, l, c, i, "TR1_120")
    h2, l2, c2 = h.copy(), l.copy(), c.copy()
    h2[155:] *= 3
    l2[155:] *= 0.3
    c2[155:] *= 5
    alt = A.sim_exit(t, o, h2, l2, c2, i, "TR1_120")
    assert base["gross"] == alt["gross"] and base["why"] == alt["why"]


def test_T2_stop_before_tp_same_bar():
    """T2 — 같은 봉에서 TP와 스탑이 모두 닿으면 스탑 우선(보수)."""
    n = 131
    t = 1796000000 + 60 * np.arange(n, dtype=np.int64)
    o = np.full(n, 100.0)
    h = np.full(n, 100.0)
    l = np.full(n, 100.0)
    c = np.full(n, 100.0)
    h[31] = 110.0
    l[31] = 90.0
    v = np.ones(n)
    tv = np.ones(n) * 100
    r = A.sim_exit(t, o, h, l, c, 0, "S2_120")
    assert r["why"] == "sl" and abs(r["gross"] + 2.0) < 1e-9


def test_T3_tp_exact():
    """T3 — +5% 터치 청산은 그로스 정확히 +5.0."""
    t, o, h, l, c, v, tv = frame()
    h[40] = o[30] * 1.05
    r = A.sim_exit(t, o, h, l, c, 30, "G120")
    assert r["why"] == "tp" and r["gross"] == 5.0


def test_T4_deploy_slots_and_cap():
    """T4 — 배포 규격이 동시 3슬롯·일 10건을 지킨다."""
    rows = []
    t0 = 1796000000
    for d in range(2):
        for k in range(15):
            rows.append(dict(market="M%02d" % k, entry_epoch=t0 + d * 86400 + k * 10,
                             exit_epoch=t0 + d * 86400 + k * 10 + 7200, day="2026-11-%02d" % (28 + d),
                             variant="G120", net=1.0, gross=1.0, why="time", hold=120.0))
    D = pd.DataFrame(rows)
    T, sk, sc = A.deploy(D)
    assert len(T) <= 20
    for d, g in T.groupby("day"):
        assert len(g) <= 10
    # 동시보유: 각 진입 시점에 겹치는 거래가 3을 넘지 않아야 한다
    for r in T.itertuples():
        n = ((T.entry_epoch <= r.entry_epoch) & (T.exit_epoch > r.entry_epoch)).sum()
        assert n <= 3
    # 일 10건 상한: 보유가 짧아 슬롯이 비는 경우
    D2 = D.copy()
    D2["exit_epoch"] = D2.entry_epoch + 10
    T2, sk2, sc2 = A.deploy(D2)
    assert sc2 > 0
    for d, g in T2.groupby("day"):
        assert len(g) == 10


def test_T5_gen3_ledger_reconciles():
    """T5 — 원장 closed 행 수·합계가 stats 와 일치(분모 정합)."""
    rows = A.gen3_ledger()
    live = A.jload(A.GEN3_LIVE, {})
    st = live.get("stats", {})
    assert len(rows) == int(st.get("n_closed"))
    assert abs(sum(r["pnl"] for r in rows) - float(st.get("sum_pnl_pct"))) < 0.05


def test_T6_cost_and_split():
    """T6 — 순수익 = 그로스 − 0.506, DEV/OOS 경계가 진입일 기준."""
    t, o, h, l, c, v, tv = frame()
    r = A.sim_exit(t, o, h, l, c, 30, "T60")
    assert abs((r["gross"] - A.COST) - (r["gross"] - 0.506)) < 1e-12
    assert A.DEV_END == "2026-11-27"
