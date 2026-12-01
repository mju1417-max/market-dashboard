#!/usr/bin/env python3
"""P123 5단계 — 지속 자가발전 체크포인트 실행기(벽시계 예산 준수).

예약 슬롯을 늘리지 않고 기존 '🔬 자가발전 패턴 연구'(15분 주기, AI 호출 0) 회차에
한 단계로 끼워 넣기 위한 실행기다. 회차마다 상태(개체군·세대·명예의 전당)를 이어받아
정해진 초 안에서 세대를 진행하고, 새 후보를 후보 큐에 쌓는다. OOS는 절대 열지 않는다.

사용:
  python3 gp_checkpoint.py --market KR --seconds 45
  python3 gp_checkpoint.py --market KR --status
"""
import argparse
import ast
import json
import os
import sys
import time

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research/.p123")
import lib123 as L
import gp_symbolic as G

BASE = "<WORKSPACE>/research/.p123/"
STATE = BASE + "state/"


def build(mk, sub=150_000, seed=7):
    ctx = L.prep(mk)
    F, base, sp = ctx["d"]["F"], ctx["base"], ctx["split"]
    H, TP = L.DESIGN
    z = ctx["nets"][(H, TP)]
    rows = np.flatnonzero(sp["dev1"] & base & z["ok"])
    step = max(1, len(rows) // sub)
    sample = rows[::step][:sub]
    med, iqr = L.std_fit(F, rows)
    X = np.empty((len(sample), F.shape[1]), np.float32)
    for s in range(0, len(F), L.CHUNK):
        e = min(s + L.CHUNK, len(F))
        lo, hi = np.searchsorted(sample, s), np.searchsorted(sample, e)
        if hi <= lo:
            continue
        xb = L.transform(F, med, iqr, s, e)
        X[lo:hi] = xb[sample[lo:hi] - s]
    day = ctx["day"][sample]
    net = z["pay"][sample] - ctx["cost"]
    okd = np.isfinite(z["pay"][rows])
    ud, inv = np.unique(ctx["day"][rows][okd], return_inverse=True)
    dm = np.bincount(inv, weights=(z["pay"][rows][okd] - ctx["cost"])) / np.maximum(np.bincount(inv), 1)
    dmap = {int(u): float(v) for u, v in zip(ud, dm)}
    ex = np.array([net[i] - dmap.get(int(day[i]), np.nan) for i in range(len(day))], np.float64)
    ex = np.nan_to_num(ex, nan=-1.0)
    return dict(X=X, ex=ex, feats=ctx["d"]["feats"], split=dict(cut=int(sp["cut"]), mid=int(sp["mid"])))


def load_state(mk):
    p = STATE + f"gp_{mk}.json"
    if os.path.exists(p):
        return json.load(open(p))
    return dict(market=mk, gen=0, pop=None, fit=None, hall=[], seeds=[], runs=0, budget_used=[])


def save_state(mk, st):
    os.makedirs(STATE, exist_ok=True)
    L.jwrite(STATE + f"gp_{mk}.json", st)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--market", choices=list(L.MARKETS), required=True)
    ap.add_argument("--seconds", type=float, default=45.0)
    ap.add_argument("--pop", type=int, default=300)
    ap.add_argument("--sub", type=int, default=150_000)
    ap.add_argument("--status", action="store_true")
    ap.add_argument("--reset", action="store_true")
    a = ap.parse_args()
    t0 = time.time()
    mk = a.market
    st = load_state(mk)
    if a.reset:
        st = dict(market=mk, gen=0, pop=None, fit=None, hall=[], seeds=[], runs=0, budget_used=[])
    if a.status:
        print(json.dumps({k: st.get(k) for k in ("market", "gen", "runs", "budget_used")}, ensure_ascii=False))
        print("hall:", [(h["expr"][:60], round(h["fit"], 5)) for h in st.get("hall", [])[:5]])
        return

    ctx = build(mk, a.sub)
    t_build = time.time() - t0
    nfeat = ctx["X"].shape[1]
    pop = [ast.literal_eval(x) for x in st["pop"]] if st.get("pop") else \
        [G.simplify(G.random_tree(np.random.default_rng(1 + i), nfeat)) for i in range(a.pop)]
    fit = np.array(st["fit"], float) if st.get("fit") else np.full(len(pop), -np.inf)
    hall = st.get("hall", [])
    rng = np.random.default_rng(1000 + st["gen"])
    cols = [np.ascontiguousarray(ctx["X"][:, i]) for i in range(nfeat)]
    # 초기 적합도는 상태에 저장된 것을 신뢰하되, 새로 만든 개체만 계산
    for i in range(len(pop)):
        if not np.isfinite(fit[i]):
            fit[i] = G.fitness(pop[i], cols, ctx["ex"])[0]
    t_ready = time.time() - t0

    gens = 0
    while True:
        if time.time() - t0 > a.seconds:
            break
        gt = time.time()
        for i in range(len(pop)):
            fit[i] = G.fitness(pop[i], cols, ctx["ex"])[0]
        order = np.argsort(-fit)
        pop = [pop[j] for j in order]
        fit = fit[order]
        elite = pop[:8]
        ef = fit[:8]
        nxt = list(elite)
        while len(nxt) < len(pop):
            if rng.random() < 0.05:
                nxt.append(G.simplify(G.random_tree(rng, nfeat, 4)))
                continue
            def pick():
                c = rng.integers(0, len(pop), 5)
                return int(c[np.argmax(fit[c])])
            t = pop[pick()]
            if rng.random() < 0.55:
                t = G.simplify(G.crossover(rng, t, pop[pick()], 4))
            if rng.random() < 0.40:
                t = G.simplify(G.mutate(rng, t, nfeat, 4))
            nxt.append(t)
        pop = nxt
        fit = np.r_[ef, np.full(len(pop) - len(ef), -np.inf)]
        gens += 1
        if gens >= 400:
            break
    # 명예의 전당 갱신(수식 문자열 기준)
    hs = {h["expr"]: h for h in hall}
    for i in np.argsort(-fit)[:30]:
        if not np.isfinite(fit[i]):
            continue
        e = G.to_str(pop[i], ctx["feats"])
        if e not in hs or hs[e]["fit"] < fit[i]:
            hs[e] = dict(expr=e, tree=repr(pop[i]), fit=float(fit[i]), gen=int(st["gen"] + gens),
                         nodes=int(G.nodes(pop[i])))
    hall = sorted(hs.values(), key=lambda h: -h["fit"])[:40]
    st.update(pop=[repr(t) for t in pop], fit=[float(x) for x in fit], hall=hall,
              gen=int(st["gen"] + gens), runs=int(st["runs"]) + 1)
    st["seeds"] = st.get("seeds", [])
    st["budget_used"] = (st.get("budget_used", []) + [round(time.time() - t0, 2)])[-20:]
    save_state(mk, st)
    dt = time.time() - t0
    print(f"[{mk}] checkpoint gen {st['gen'] - gens}->{st['gen']} (+{gens} gens) in {dt:.1f}s "
          f"(build {t_build:.1f}s, ready {t_ready:.1f}s, {dt / max(gens, 1):.2f}s/gen) "
          f"budget {a.seconds}s -> {'OK' if dt <= a.seconds + 3 else 'OVER'}", flush=True)
    print("  best:", [(h["expr"][:70], round(h["fit"], 5)) for h in hall[:3]], flush=True)


if __name__ == "__main__":
    main()
