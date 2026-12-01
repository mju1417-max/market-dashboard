#!/usr/bin/env python3
"""P123 — 순수 NumPy 벡터화 기호 회귀(유전 프로그래밍) 엔진.

외부 라이브러리(PySR/gplearn/SymPy/Numba) 없이 NumPy 배열 연산만으로
해석 가능한 연속 수학식을 진화시킨다.

표현식 트리(tuple)
  ('f', i)            표준화 피처 i
  ('c', v)            상수
  ('u', op, child)    단항: abs, tanh, log1p_abs, sign_sqrt, neg
  ('b', op, l, r)     이항: add, sub, mul, sdiv, max, min   (depth<=4)

평가는 X(행×피처)의 열을 넘겨 재귀적으로 NumPy 배열 연산을 한다.
"""
import time

import numpy as np

UNARY = ("abs", "tanh", "log1p_abs", "sign_sqrt", "neg")
BINARY = ("add", "sub", "mul", "sdiv", "max", "min")
OPS = UNARY + BINARY


# ---------------------------------------------------------------- primitive
def _log1p_abs(x):
    x = np.asarray(x, np.float32) if not np.isscalar(x) else np.float32(x)
    return np.sign(x) * np.log1p(np.abs(x))


def _sign_sqrt(x):
    x = np.asarray(x, np.float32) if not np.isscalar(x) else np.float32(x)
    return np.sign(x) * np.sqrt(np.abs(x))


def _sdiv(a, b):
    """부호 보존 안전 나눗셈 a/(|b|+eps) — 0 나눗셈·폭주 없이 단조성 유지."""
    b = np.asarray(b, np.float32) if not np.isscalar(b) else np.float32(b)
    d = np.abs(b) + np.float32(1e-3)
    q = np.divide(a, d, dtype=np.float32)
    return np.where(b >= 0, q, -q)


def ev(node, cols):
    t = node[0]
    if t == "f":
        return cols[node[1]]
    if t == "c":
        return np.float32(node[1])
    if t == "u":
        op, x = node[1], ev(node[2], cols)
        if op == "abs":
            return np.abs(x)
        if op == "tanh":
            return np.tanh(x)
        if op == "log1p_abs":
            return _log1p_abs(x)
        if op == "sign_sqrt":
            return _sign_sqrt(x)
        if op == "neg":
            return -x
        raise ValueError(op)
    op, a, b = node[1], ev(node[2], cols), ev(node[3], cols)
    if op == "add":
        return a + b
    if op == "sub":
        return a - b
    if op == "mul":
        return a * b
    if op == "sdiv":
        return _sdiv(a, b)
    if op == "max":
        return np.maximum(a, b)
    if op == "min":
        return np.minimum(a, b)
    raise ValueError(op)


def nodes(node):
    if node[0] in ("f", "c"):
        return 1
    if node[0] == "u":
        return 1 + nodes(node[2])
    return 1 + nodes(node[2]) + nodes(node[3])


def depth(node):
    if node[0] in ("f", "c"):
        return 0
    if node[0] == "u":
        return 1 + depth(node[2])
    return 1 + max(depth(node[2]), depth(node[3]))


def vars_used(node, out=None):
    if out is None:
        out = set()
    if node[0] == "f":
        out.add(node[1])
    elif node[0] == "u":
        vars_used(node[2], out)
    elif node[0] == "b":
        vars_used(node[2], out)
        vars_used(node[3], out)
    return out


def to_str(node, feats, prec=3):
    t = node[0]
    if t == "f":
        return feats[node[1]]
    if t == "c":
        v = float(node[1])
        return f"{v:.{prec}g}"
    if t == "u":
        op = node[1]
        inner = to_str(node[2], feats, prec)
        if op == "neg":
            return f"(-{inner})"
        sym = {"abs": "abs", "tanh": "tanh",
               "log1p_abs": "l1a", "sign_sqrt": "ssq"}[op]
        return f"{sym}({inner})"
    op, a, b = node[1], to_str(node[2], feats, prec), to_str(node[3], feats, prec)
    sym = {"add": "+", "sub": "-", "mul": "*", "sdiv": "/", "max": "max", "min": "min"}[op]
    if sym in ("max", "min"):
        return f"{sym}({a},{b})"
    return f"({a}{sym}{b})"


# ---------------------------------------------------------------- simplify
def simplify(node):
    """상수 폴딩 + 중립 노드 제거 + 이중 부정 제거. 수식만 바꾸고 출력은 동일/근사."""
    t = node[0]
    if t in ("f", "c"):
        return node
    if t == "u":
        c = simplify(node[2])
        op = node[1]
        if c[0] == "c":
            v = np.float32(c[1])
            if op == "abs":
                return ("c", float(abs(v)))
            if op == "neg":
                return ("c", float(-v))
            if op == "sign_sqrt":
                return ("c", float(np.sign(v) * np.sqrt(abs(v))))
            if op == "log1p_abs":
                return ("c", float(np.sign(v) * np.log1p(abs(v))))
            if op == "tanh":
                return ("c", float(np.tanh(v)))
        if op == "neg" and c[0] == "u" and c[1] == "neg":
            return c[2]
        if op == "abs" and c[0] == "u" and c[1] == "abs":
            return c
        return ("u", op, c)
    op = node[1]
    a, b = simplify(node[2]), simplify(node[3])
    if a[0] == "c" and b[0] == "c":
        x, y = np.float32(a[1]), np.float32(b[1])
        if op == "add":
            return ("c", float(x + y))
        if op == "sub":
            return ("c", float(x - y))
        if op == "mul":
            return ("c", float(x * y))
        if op == "max":
            return ("c", float(max(x, y)))
        if op == "min":
            return ("c", float(min(x, y)))
        if op == "sdiv":
            return ("c", float(_sdiv(x, y)))
    if op == "add" and b[0] == "c" and b[1] == 0:
        return a
    if op == "add" and a[0] == "c" and a[1] == 0:
        return b
    if op == "sub" and b[0] == "c" and b[1] == 0:
        return a
    if op == "mul" and b[0] == "c" and b[1] == 1:
        return a
    if op == "mul" and a[0] == "c" and a[1] == 1:
        return b
    if op == "mul" and (b[0] == "c" and b[1] == 0 or a[0] == "c" and a[1] == 0):
        return ("c", 0.0)
    if op == "mul" and b[0] == "c":          # 상수를 왼쪽으로
        return ("b", "mul", b, a)
    return ("b", op, a, b)


# ---------------------------------------------------------------- generate
def _rand_leaf(rng, nfeat, forbid=None):
    if rng.random() < 0.18:
        return ("c", float(np.round(rng.normal(0, 1.0), 3)))
    if forbid:
        allow = [i for i in range(nfeat) if i not in forbid]
        return ("f", int(allow[int(rng.integers(len(allow)))]))
    return ("f", int(rng.integers(nfeat)))


def random_tree(rng, nfeat, depth_max=4, full=False, forbid=None):
    def grow(d):
        if d >= depth_max:
            return _rand_leaf(rng, nfeat, forbid)
        # 깊이가 깊을수록 잎 확률↑ (bloat 억제)
        p_inner = (0.72 if full else 0.62) - 0.10 * d
        if rng.random() > p_inner:
            return _rand_leaf(rng, nfeat, forbid)
        if rng.random() < 0.42:
            return ("u", UNARY[int(rng.integers(len(UNARY)))], grow(d + 1))
        return ("b", BINARY[int(rng.integers(len(BINARY)))], grow(d + 1), grow(d + 1))
    return grow(0)


def _positions(node, path=()):
    out = [path]
    if node[0] == "u":
        out += _positions(node[2], path + (2,))
    elif node[0] == "b":
        out += _positions(node[2], path + (2,))
        out += _positions(node[3], path + (3,))
    return out


def _get(node, path):
    for i in path:
        node = node[i]
    return node


def _set(node, path, sub):
    if not path:
        return sub
    i = path[0]
    lst = list(node)
    lst[i] = _set(node[i], path[1:], sub)
    return tuple(lst)


def mutate(rng, tree, nfeat, depth_max=4, max_tries=8, forbid=None):
    for _ in range(max_tries):
        pos = _positions(tree)[int(rng.integers(len(_positions(tree))))]
        kind = rng.random()
        if kind < 0.45:                       # 점 돌연변이: 가지 교체
            sub = random_tree(rng, nfeat, depth_max=min(2, depth_max), forbid=forbid)
            if depth(_set(tree, pos, sub)) <= depth_max:
                return _set(tree, pos, sub)
        elif kind < 0.75:                     # 연산자 교체
            cur = _get(tree, pos)
            if cur[0] == "u":
                return _set(tree, pos, ("u", UNARY[int(rng.integers(len(UNARY)))], cur[2]))
            if cur[0] == "b":
                return _set(tree, pos, ("b", BINARY[int(rng.integers(len(BINARY)))], cur[2], cur[3]))
        else:                                  # 상수 흔들기
            cur = _get(tree, pos)
            if cur[0] == "c":
                return _set(tree, pos, ("c", float(cur[1] + rng.normal(0, 0.5))))
            if cur[0] == "f":
                if forbid and cur[1] in forbid:
                    continue
                return _set(tree, pos, ("c", float(np.round(rng.normal(0, 1.0), 3))))
    return tree


def crossover(rng, a, b, depth_max=4, max_tries=10):
    for _ in range(max_tries):
        pa = _positions(a)[int(rng.integers(len(_positions(a))))]
        pb = _positions(b)[int(rng.integers(len(_positions(b))))]
        sub = _get(b, pb)
        child = _set(a, pa, sub)
        if depth(child) <= depth_max and nodes(child) <= 24:
            return child
    return a


# ---------------------------------------------------------------- fitness
def topk_mask(s, q, min_k=200):
    n = len(s)
    k = max(min_k, int(q * n))
    k = min(k, n)
    idx = np.argpartition(s, n - k)[n - k:]
    m = np.zeros(n, bool)
    m[idx] = True
    return m


def fitness(tree, cols, excess, q=0.02, pen=1.2e-4, min_std=1e-7):
    try:
        s = ev(tree, cols)
    except (FloatingPointError, ValueError, IndexError):
        return -np.inf, {}
    if np.isscalar(s):
        return -np.inf, {}
    s = np.asarray(s, dtype=np.float32)
    if len(s) != len(excess):
        return -np.inf, {}
    fin = np.isfinite(s)
    if fin.mean() < 0.995:
        return -np.inf, {}
    if float(np.nanstd(s)) < min_std:
        return -np.inf, {}
    s = np.where(fin, s, np.float32(-1e30))
    k = topk_mask(s, q)
    v = excess[k]
    m = float(np.mean(v))
    f = m - pen * max(0, nodes(tree) - 3)
    return f, dict(top_mean_excess=m)


def evolve(X, target_excess, nfeat=None, pop_size=300, gens=30, seed=7, depth_max=4,
           q=0.02, elite=8, tour=5, cx_rate=0.55, mut_rate=0.40, immig=0.05,
           hall_size=24, time_limit=None, log=print, forbid=None):
    """세대 진화. target_excess: 행별 (비용 차감 손익 − 그날 평균)."""
    rng = np.random.default_rng(seed)
    nfeat = nfeat or X.shape[1]
    cols = [np.ascontiguousarray(X[:, i]) for i in range(nfeat)]
    pop = [simplify(random_tree(rng, nfeat, depth_max, forbid=forbid)) for _ in range(pop_size)]
    fit = np.full(pop_size, -np.inf)
    hist = []
    hall = {}                     # expr -> (fit, tree)
    t0 = time.time()
    for g in range(gens):
        gt = time.time()
        for i, t in enumerate(pop):
            if not np.isfinite(fit[i]):
                fit[i] = fitness(t, cols, target_excess, q=q)[0]
        order = np.argsort(-fit)
        for j in order[:min(60, pop_size)]:
            f = fit[j]
            if not np.isfinite(f):
                continue
            key = to_str(pop[j], [f"x{k}" for k in range(nfeat)])
            if key not in hall or hall[key][0] < f:
                hall[key] = (float(f), pop[j])
        if len(hall) > hall_size:
            for k in sorted(hall, key=lambda k: -hall[k][0])[hall_size:]:
                del hall[k]
        hist.append(dict(gen=g, best=float(fit[order[0]]), mean=float(np.mean(fit[np.isfinite(fit)])),
                         nodes=int(nodes(pop[order[0]])), sec=round(time.time() - gt, 2)))
        newpop = [pop[j] for j in order[:elite]]
        newfit = [fit[j] for j in order[:elite]]
        while len(newpop) < pop_size:
            if rng.random() < immig:
                t = simplify(random_tree(rng, nfeat, depth_max, forbid=forbid))
                newpop.append(t)
                newfit.append(-np.inf)
                continue
            def pick():
                cand = rng.integers(0, pop_size, tour)
                return int(cand[np.argmax(fit[cand])])
            a = pop[pick()]
            r = rng.random()
            if r < cx_rate:
                b = pop[pick()]
                t = simplify(crossover(rng, a, b, depth_max))
            if r >= cx_rate or rng.random() < mut_rate:
                t = simplify(mutate(rng, t, nfeat, depth_max, forbid=forbid))
            newpop.append(t)
            newfit.append(-np.inf)
        pop, fit = newpop, np.array(newfit, float)
        if time_limit and (time.time() - t0) > time_limit:
            log(f"[evolve] time_limit {time_limit}s at gen {g}")
            break
    for i, t in enumerate(pop):
        if not np.isfinite(fit[i]):
            fit[i] = fitness(t, cols, target_excess, q=q)[0]
    for j in np.argsort(-fit)[:60]:
        if np.isfinite(fit[j]):
            key = to_str(pop[j], [f"x{k}" for k in range(nfeat)])
            if key not in hall or hall[key][0] < fit[j]:
                hall[key] = (float(fit[j]), pop[j])
    out = sorted(hall.items(), key=lambda kv: -kv[1][0])[:hall_size]
    return dict(history=hist, hall=[(k, f, t) for k, (f, t) in out],
                seconds=round(time.time() - t0, 2), pop_size=pop_size, gens=len(hist))
