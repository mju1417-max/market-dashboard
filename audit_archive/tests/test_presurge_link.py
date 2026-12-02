#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""presurge_link 격리 테스트 — 합성 데이터로 계약을 고정한다.

  python3 -m pytest research/tests/test_presurge_link.py -q
  python3 research/tests/test_presurge_link.py        # 의존성 없이 직접 실행
"""
from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd

WS = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(WS / "research"))


def _synth(n=900, surge_at=300, jump=1.06):
    ts = np.arange(n) * 60 + 1796000000
    c = np.full(n, 100.0)
    c[surge_at:surge_at + 6] = 100.0 * jump
    c[surge_at + 6:surge_at + 60] = 100.0 * (1 + (jump - 1) / 2)
    h = c * 1.002
    l = c * 0.998
    o = c.copy()
    v = np.full(n, 10.0)
    tv = c * v
    return dict(ts=ts, o=o, h=h, l=l, c=c, v=v, tv=tv)


def test_episode_detect_and_merge():
    from presurge_link import find_episodes, MERGE_SEC
    b = _synth()
    eps = find_episodes(b["ts"], b["c"])
    assert len(eps) == 1
    assert eps[0]["j"] == 300
    assert eps[0]["jump_pct"] >= 5.0
    # 30분 안 두 번째 급등은 같은 episode
    c = b["c"].copy()
    c[320:326] = c[320] * 1.07
    eps2 = find_episodes(b["ts"], c)
    assert len(eps2) == 1
    # 30분 밖은 새 episode
    c3 = b["c"].copy()
    c3[300 + int(MERGE_SEC / 60) + 5:300 + int(MERGE_SEC / 60) + 11] = 110.0
    assert len(find_episodes(b["ts"], c3)) == 2


def test_feature_no_lookahead():
    from presurge_link import feats_at
    b = _synth()
    i = 250
    f1 = feats_at(b, i)
    b2 = {k: v.copy() for k, v in b.items()}
    b2["c"][i + 1:] *= 1.7
    b2["h"][i + 1:] *= 1.7
    b2["tv"][i + 1:] *= 5
    f2 = feats_at(b2, i)
    assert f1 is not None and f2 is not None
    assert np.allclose(f1, f2, equal_nan=True, rtol=0, atol=0)


def test_labels_tp_vs_expiry():
    from presurge_link import label_at
    b = _synth()
    b["h"] = b["c"] * 1.10           # 어디서든 +10% 고가 → TP 도달
    lab = label_at(b, 100, 5, cost_pct=0.5)
    assert lab["tp_hit"] == 1 and abs(lab["net_tp"] - 4.5) < 1e-9
    assert abs(lab["net_exp"] - (lab["exp_ret"] - 0.5)) < 1e-9
    b2 = _synth()
    b2["h"] = b2["c"] * 1.001        # TP 미도달
    lab2 = label_at(b2, 100, 5, cost_pct=0.5)
    assert lab2["tp_hit"] == 0 and abs(lab2["net_tp"] - (lab2["exp_ret"] - 0.5)) < 1e-9


def test_time_split_handles_session_gaps():
    from presurge_link import time_split
    # 장중 2세션만 있는 표본(밤 공백) — 벽시계가 아니라 표본 시각 순위로 나눠야 OOS 가 빈다
    ts = []
    for day in (1796000000, 1796086400):
        ts += list(range(day + 3600, day + 3600 + 4 * 3600, 300))
    df = pd.DataFrame(dict(ts=ts, lead=5, event=0, net_tp=1.0, net_exp=1.0, tp_hit=0,
                           mae=0.0, f0=0.0))
    for k in range(24):
        df[f"f{k}"] = 0.0
    sp = time_split(df)
    assert len(sp["dev"]) > 0 and len(sp["oos"]) > 0 and len(sp["forward"]) > 0


def test_baseline_mask_frozen_thresholds():
    from presurge_link import baseline_mask
    df = pd.DataFrame(dict(f13=[-11.0, -10.0, -11.0], f7=[1.0, 1.0, 0.5]))
    m = baseline_mask(df)
    assert list(m) == [True, False, False]


def test_cost_applied_in_labels():
    from presurge_link import label_at
    b = _synth()
    a = label_at(b, 100, 5, cost_pct=0.0)
    bb = label_at(b, 100, 5, cost_pct=0.506)
    assert abs((a["net_tp"] - bb["net_tp"]) - 0.506) < 1e-9


if __name__ == "__main__":
    fns = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    ok = 0
    for fn in fns:
        try:
            fn()
            ok += 1
            print("PASS", fn.__name__)
        except Exception as e:  # noqa: BLE001
            print("FAIL", fn.__name__, type(e).__name__, e)
    print(json_line := '{"passed": %d, "total": %d}' % (ok, len(fns)))
    sys.exit(0 if ok == len(fns) else 1)
