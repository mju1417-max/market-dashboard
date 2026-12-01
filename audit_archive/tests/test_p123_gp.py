#!/usr/bin/env python3
"""P123 기호 회귀 엔진 회귀시험 (T1~T6). 실행: python3 -m pytest research/tests/test_p123_gp.py -q
의존성 없이 직접 실행해도 된다: python3 research/tests/test_p123_gp.py
"""
import sys

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research/.p123")
import gp_symbolic as G
import lib123 as L


def _data(n=5000, d=6, seed=1):
    rng = np.random.default_rng(seed)
    X = rng.normal(size=(n, d)).astype(np.float32)
    y = (X[:, 0] * X[:, 1] - 0.5 * X[:, 2]).astype(np.float64)
    return X, y


def test_T1_simplify_equivalence():
    """간소화는 출력을 (수치 오차 내에서) 바꾸지 않는다."""
    X, _ = _data()
    cols = [X[:, i] for i in range(X.shape[1])]
    rng = np.random.default_rng(3)
    worst = 0.0
    for _ in range(200):
        t = G.random_tree(rng, X.shape[1], 4)
        a = np.asarray(G.ev(t, cols), np.float32)
        b = np.asarray(G.ev(G.simplify(t), cols), np.float32)
        worst = max(worst, float(np.max(np.abs(a - b))))
    assert worst < 1e-4, worst


def test_T2_safe_ops_no_inf_nan():
    """0 나눗셈·log·sqrt 연산이 inf/nan을 만들지 않는다."""
    X = np.zeros((10, 3), np.float32)
    X[0, 0] = 1e-12
    X[1, 0] = -1e-12
    X[2, 0] = 1e30
    X[3, 0] = -1e30
    cols = [X[:, i] for i in range(3)]
    trees = [("b", "sdiv", ("f", 0), ("f", 1)), ("b", "sdiv", ("c", 1.0), ("f", 1)),
             ("u", "log1p_abs", ("f", 0)), ("u", "sign_sqrt", ("f", 0)),
             ("b", "sdiv", ("f", 0), ("b", "sub", ("f", 0), ("f", 0)))]
    for t in trees:
        v = np.asarray(G.ev(t, cols), np.float64)
        assert np.all(np.isfinite(v)), (t, v)


def test_T3_depth_bound_after_ops():
    """교차·변이 후에도 깊이 ≤ 4, 노드 ≤ 24 를 지킨다."""
    rng = np.random.default_rng(5)
    for _ in range(400):
        a = G.random_tree(rng, 8, 4)
        b = G.random_tree(rng, 8, 4)
        assert G.depth(a) <= 4 and G.nodes(a) <= 24
        c = G.crossover(rng, a, b, 4)
        m = G.mutate(rng, a, 8, 4)
        for t in (c, m):
            assert G.depth(t) <= 4, G.to_str(t, [f"x{i}" for i in range(8)])
            assert G.nodes(t) <= 24


def test_T4_fitness_prefers_true_signal():
    """실제 신호를 담은 수식이 잡음 수식보다 높은 적합도를 받는다."""
    X, y = _data(20000)
    cols = [X[:, i] for i in range(X.shape[1])]
    ex = y - y.mean()
    good = ("b", "sub", ("b", "mul", ("f", 0), ("f", 1)), ("b", "mul", ("c", 0.5), ("f", 2)))
    rng = np.random.default_rng(9)
    bad = [G.fitness(G.random_tree(rng, X.shape[1], 4), cols, ex)[0] for _ in range(30)]
    fg = G.fitness(good, cols, ex)[0]
    assert fg > np.nanmax(bad) * 0.5, (fg, np.nanmax(bad))
    assert fg > 0.05, fg


def test_T5_rank_ts_no_cross_time_leak():
    """봉 단위 순위는 같은 ts 안에서만 매겨진다(다른 ts 값이 바뀌어도 영향 없음)."""
    ts = np.array([1, 1, 1, 2, 2, 2], np.int64)
    valid = np.ones(6, bool)
    sc = np.array([1.0, 2.0, 3.0, 10.0, 20.0, 30.0], np.float32)
    r1 = L.rank_ts(sc, ts, valid, min_n=2)
    sc2 = sc.copy()
    sc2[3:] = [30.0, 20.0, 10.0]          # 두 번째 시각 구간만 뒤집음
    r2 = L.rank_ts(sc2, ts, valid, min_n=2)
    assert np.allclose(r1[:3], r2[:3])
    assert np.allclose(r1[:3], [0.0, 0.5, 1.0])


def test_T6_select_mask_is_top_p():
    """선택 마스크는 ts별 상위 p%만 켠다."""
    n = 1000
    ts = np.repeat(np.arange(100), 10)
    sc = np.random.default_rng(2).normal(size=n).astype(np.float32)
    valid = np.ones(n, bool)
    r = L.rank_ts(sc, ts, valid)
    m = L.select_mask(r, 10, valid, valid)
    assert abs(m.mean() - 0.1) < 0.02, m.mean()
    # 각 ts마다 최소 1개는 선택
    for t in (0, 50, 99):
        assert m[ts == t].sum() >= 1


if __name__ == "__main__":
    fails = 0
    for name, fn in sorted(globals().items()):
        if name.startswith("test_"):
            try:
                fn()
                print(f"PASS {name}")
            except AssertionError as ex:
                fails += 1
                print(f"FAIL {name}: {ex}")
    print("all pass" if not fails else f"{fails} failed")
    sys.exit(1 if fails else 0)
