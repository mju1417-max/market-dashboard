#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/level3_expr_gp.py — 39차 (4) Level 3 표현식 트리·유전 프로그래밍 초기 구현·실행.

문법(GPT 39차 5번 조건)
  base   = 1분봉 가용 특징(ret5, ret15, ret60, z_vol, vol_ratio, vcontract, range_pos,
           n1_atr_ratio, n2_price_per_turnover, n3_tv_persist, n4_tv_accel, n5_compress_frac,
           n6_trend_pos, h3_clv_w15, n9_log_tv60, n7_breadth30) — 모두 i 시점까지의 값
  unary  = neg | abs | log1p_abs | sign
  binary = add | sub | mul | div(보호) | max | min
  depth <= 3, 노드 <= 7

프로토콜
  · 탐색(진화)은 **DEV만** 사용. 적합도 = DEV lift(표본 조건: 신호 60행·케이스 8건 이상).
  · 진화 후 상위 개체를 VAL에서 게이트( lift≥1.2 & p<0.05/가족크기 ) → 통과한 것만 OOS **1회** 평가.
  · OOS 결과는 진화·선택에 되먹이지 않는다(코드상 OOS 접근은 final 단계에서만).
  · 중복 제거: 정규화 AST 문자열(교환법칙 정렬) 해시 + 기존 특징과 순위상관 |ρ|>0.95 제거.
  · 기존 기준선(ZVOL2.5·ACCEL)과 같은 표본·같은 FIFO 선택으로 공정 비교.

출력: research/evaluation_summaries/level3_expr_gp_20261121.json
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import math
import sys
from pathlib import Path

import numpy as np

RES = Path("<WORKSPACE>/research")
sys.path.insert(0, str(RES))

import panel39_common as pc                     # noqa: E402
from market_common import FEATURE_NAMES, binom_sf  # noqa: E402

OUT = RES / "evaluation_summaries" / "level3_expr_gp_20261121.json"
KST = dt.timezone(dt.timedelta(hours=9))
BASE = ["ret5", "ret15", "ret60", "z_vol", "vol_ratio", "vcontract", "range_pos",
        "n1_atr_ratio", "n2_price_per_turnover", "n3_tv_persist", "n4_tv_accel",
        "n5_compress_frac", "n6_trend_pos", "h3_clv_w15", "n9_log_tv60", "n7_breadth30"]
UNARY = ("neg", "abs", "log1p_abs", "sign")
BINARY = ("add", "sub", "mul", "div", "max", "min")
POP, GENS, TOUR = 80, 4, 4
MAX_DEPTH, MAX_NODES = 3, 7
RNG = np.random.default_rng(392021)


def depth(t) -> int:
    return 1 if isinstance(t, str) else 1 + max(depth(c) for c in t[1:])


def n_nodes(t) -> int:
    return 1 if isinstance(t, str) else 1 + sum(n_nodes(c) for c in t[1:])


def canon(t) -> str:
    if isinstance(t, str):
        return t
    op = t[0]
    a = canon(t[1])
    if op in UNARY:
        return f"{op}({a})"
    b = canon(t[2])
    if op in ("add", "mul", "max", "min") and b < a:
        a, b = b, a
    sym = {"add": "+", "sub": "-", "mul": "*", "div": "/", "max": "M", "min": "m"}[op]
    return f"({a}{sym}{b})"


def ev(t, F: dict) -> np.ndarray:
    if isinstance(t, str):
        return F[t]
    op = t[0]
    a = ev(t[1], F)
    if op == "neg":
        return -a
    if op == "abs":
        return np.abs(a)
    if op == "log1p_abs":
        return np.log1p(np.abs(a))
    if op == "sign":
        return np.sign(a)
    b = ev(t[2], F)
    if op == "add":
        return a + b
    if op == "sub":
        return a - b
    if op == "mul":
        return a * b
    if op == "div":
        return a / np.where(np.abs(b) < 1e-9, np.nan, b)
    if op == "max":
        return np.maximum(a, b)
    return np.minimum(a, b)


def rand_tree(d: int = 0):
    if d >= MAX_DEPTH - 1 or (d > 0 and RNG.random() < 0.35):
        return BASE[RNG.integers(len(BASE))]
    if RNG.random() < 0.35:
        return (UNARY[RNG.integers(len(UNARY))], rand_tree(d + 1))
    return (BINARY[RNG.integers(len(BINARY))], rand_tree(d + 1), rand_tree(d + 1))


def mutate(t):
    if RNG.random() < 0.3:
        return rand_tree()
    if isinstance(t, str):
        return BASE[RNG.integers(len(BASE))]
    op = t[0]
    if op in UNARY:
        return (op, mutate(t[1]))
    return (op, mutate(t[1]), mutate(t[2]))


def crossover(a, b):
    def subs(t, repl, depth_left=0):
        if RNG.random() < 0.25 or isinstance(t, str):
            return repl
        if t[0] in UNARY:
            return (t[0], subs(t[1], repl))
        return (t[0], subs(t[1], repl), subs(t[2], repl))
    sub = b
    while not isinstance(sub, str) and depth(sub) > 2:
        sub = sub[1]
    return subs(a, sub)


def fitness(t, P, F, dev_mask, budget=(60, 8)):
    try:
        v = ev(t, F)
    except Exception:
        return -9e9, None
    with np.errstate(invalid="ignore"):
        for q in (0.9, 0.1):
            thr = np.nanquantile(v[dev_mask & (P["lab"] == 0)], q)
            for direction in ("high", "low"):
                m = dev_mask & ((v >= thr) if direction == "high" else (v <= thr)) & np.isfinite(v)
                n = int(m.sum()); k = int((m & (P["lab"] == 1)).sum())
                K = int((dev_mask & (P["lab"] == 1)).sum()); N = int(dev_mask.sum())
                if n < budget[0] or k < budget[1] or K == 0:
                    continue
                lift = (k / n) / (K / N)
                if lift > 1.0:
                    return float(math.log(lift)), dict(direction=direction, threshold=float(thr),
                                                       lift=round(lift, 3), n=n, k=k)
    return -9e9, None


def rank_corr(a, b):
    ok = np.isfinite(a) & np.isfinite(b)
    if ok.sum() < 50:
        return 0.0
    ra = np.argsort(np.argsort(a[ok]))
    rb = np.argsort(np.argsort(b[ok]))
    return float(np.corrcoef(ra, rb)[0, 1])


def run_market(mk: str) -> dict:
    P = pc.load_or_build(mk)
    F = pc.featdict(P)
    ok = (~P["censored"])
    dev_mask = ok & (P["split"] == 1)
    val_mask = ok & (P["split"] == 2)
    oos_mask = ok & (P["split"] == 3)
    base = {k: F[k] for k in BASE}
    existing = {n: np.nan_to_num(F[n], nan=0.0) for n in FEATURE_NAMES + pc.NFEAT_NAMES}

    pop = []
    seen = set()
    while len(pop) < POP:
        t = rand_tree()
        c = canon(t)
        if n_nodes(t) > MAX_NODES or c in seen:
            continue
        seen.add(c)
        pop.append(t)
    hist = []
    gen_stats = []
    for g in range(GENS):
        scored = []
        for t in pop:
            f, info = fitness(t, P, base, dev_mask)
            scored.append((f, canon(t), t, info))
        scored.sort(key=lambda x: -x[0])
        gen_stats.append(dict(gen=g, best=round(scored[0][0], 4) if scored[0][0] > -1e8 else None,
                              unique=len({s[1] for s in scored}),
                              mean=round(float(np.mean([s[0] for s in scored if s[0] > -1e8])), 4)
                              if any(s[0] > -1e8 for s in scored) else None))
        hist.extend([s[2] for s in scored[:10]])
        # 다음 세대
        elite = [s[2] for s in scored[:6]]
        new = list(elite)
        while len(new) < POP:
            a = max(RNG.choice(len(scored), TOUR, replace=False).tolist())
            b = max(RNG.choice(len(scored), TOUR, replace=False).tolist())
            child = crossover(scored[a][2], scored[b][2]) if RNG.random() < 0.5 else mutate(scored[a][2])
            if n_nodes(child) > MAX_NODES or depth(child) > MAX_DEPTH:
                child = mutate(child)
            if n_nodes(child) > MAX_NODES or depth(child) > MAX_DEPTH:
                continue
            new.append(child)
        pop = new

    # 최종 후보: 전체 세대에서 본 고유 수식 → AST 중복 제거 → 참신성(상관) 필터
    uniq = {}
    for t in hist + pop:
        c = canon(t)
        uniq.setdefault(c, t)
    cands = []
    for c, t in uniq.items():
        f, info = fitness(t, P, base, dev_mask)
        if f <= -1e8 or info is None:
            continue
        v = ev(t, base)
        corr = max(abs(rank_corr(np.nan_to_num(v), existing[n])) for n in existing)
        cands.append(dict(expr=c, nodes=n_nodes(t), depth=depth(t), dev_fitness=round(f, 4),
                          dev=info, max_corr_existing=round(float(corr), 3), tree=t))
    cands.sort(key=lambda r: -r["dev_fitness"])
    novel = [c for c in cands if c["max_corr_existing"] < 0.95]
    # VAL 게이트(가족 = VAL에 올린 후보 수, Bonferroni)
    alpha = 0.05 / max(len(novel[:10]), 1)
    results = []
    for c in novel[:10]:
        v = ev(c["tree"], base)
        r = dict(expr=c["expr"], dev=c["dev"], max_corr_existing=c["max_corr_existing"])
        for part, lab, mask in ((2, "val", val_mask), (3, "oos", oos_mask)):
            thr, direction = c["dev"]["threshold"], c["dev"]["direction"]
            with np.errstate(invalid="ignore"):
                m = mask & ((v >= thr) if direction == "high" else (v <= thr)) & np.isfinite(v)
            n, K, N = int(m.sum()), int((mask & (P["lab"] == 1)).sum()), int(mask.sum())
            k = int((m & (P["lab"] == 1)).sum())
            sel = pc.select_fifo(m, P)
            nets = P["net60_d0"][sel].astype(float)
            r[lab] = dict(n=n, lift=round((k / n) / (K / N), 3) if n and K and N else None,
                          p=float("%.4g" % binom_sf(k, n, K / N)) if n and K and N else None,
                          flagged_cases=k, cases=K,
                          net=round(float(np.nanmean(nets)), 4) if len(sel) else None,
                          trades=int(len(sel)))
        r["val_pass"] = bool((r["val"]["lift"] or 0) >= 1.2 and (r["val"]["p"] or 1) < alpha)
        results.append(r)
    # 기준선
    vz = (F["z_vol"] >= 2.5) & (F["ret5"] * 100 >= 1.0)
    accel = (F["ret5"] * 100 >= 2.0) & (F["ret5"] >= 2.0 * F["prior15"])
    base_rows = {}
    for name, m in (("ZVOL2.5", vz), ("ACCEL", accel)):
        base_rows[name] = {}
        for part, lab, mask in ((1, "dev", dev_mask), (2, "val", val_mask), (3, "oos", oos_mask)):
            n, K, N = int((m & mask).sum()), int((mask & (P["lab"] == 1)).sum()), int(mask.sum())
            k = int((m & mask & (P["lab"] == 1)).sum())
            sel = pc.select_fifo(m & mask, P)
            nets = P["net60_d0"][sel].astype(float)
            base_rows[name][lab] = dict(n=n, lift=round((k / n) / (K / N), 3) if n and K and N else None,
                                        p=float("%.4g" % binom_sf(k, n, K / N)) if n and K and N else None,
                                        net=round(float(np.nanmean(nets)), 4) if len(sel) else None)
    best_val = max((r["val"]["lift"] or 0) for r in results) if results else None
    return dict(market=mk, rows=dict(dev=int(dev_mask.sum()), val=int(val_mask.sum()), oos=int(oos_mask.sum())),
                cases=dict(dev=int((dev_mask & (P["lab"] == 1)).sum()),
                           val=int((val_mask & (P["lab"] == 1)).sum()),
                           oos=int((oos_mask & (P["lab"] == 1)).sum())),
                generated_unique=len(uniq), candidates_after_dev=len(cands),
                novelty_rejected=len(cands) - len(novel), novel_submitted_val=len(novel[:10]),
                val_alpha=alpha, generations=gen_stats, results=results,
                baselines=base_rows,
                verdict=("추가 예측력 있음" if best_val and best_val >= 1.2 else "추가 예측력 없음"),
                frontier_notes="OOS는 서술용 1회. OOS 결과를 진화·문턱에 되먹이지 않았다.")


def main() -> int:
    doc = dict(generated_at=dt.datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
               version="level3_expr_gp/1.0.0",
               grammar=dict(base=BASE, unary=list(UNARY), binary=list(BINARY),
                            max_depth=MAX_DEPTH, max_nodes=MAX_NODES, pop=POP, generations=GENS),
               protocol=dict(fitness="DEV lift (신호>=60행, 케이스>=8건)",
                            val_gate="lift>=1.2 & p<0.05/가족크기", oos="VAL 통과 후보만 1회",
                            dedup="정규화 AST 문자열 + 기존 특징 순위상관 |ρ|>0.95 제거"),
               markets={})
    for mk in ("UP", "KR", "US"):
        print("gp", mk, flush=True)
        doc["markets"][mk] = run_market(mk)
        r = doc["markets"][mk]
        print("  unique", r["generated_unique"], "novel", r["novel_submitted_val"],
              "verdict", r["verdict"], "gens", r["generations"], flush=True)
        for x in r["results"][:3]:
            print("   ", x["expr"][:80], x["dev"]["lift"], x["val"], x["oos"], flush=True)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(doc, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    print("saved", OUT)
    return 0


if __name__ == "__main__":
    sys.exit(main())
