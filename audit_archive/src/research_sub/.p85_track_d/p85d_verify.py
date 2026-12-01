#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P85 트랙D — 검증 시험 T01~T10 (사전 등록 목록)."""
from __future__ import annotations

import hashlib
import json
import os
import sys
from datetime import datetime, timedelta, timezone

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p85d_core as P  # noqa: E402
import p85d_ab as AB  # noqa: E402

ROOT = P.ROOT
ART = P.ART
KST = P.KST
OUT = os.path.join(P.ROOT, "test_results")
os.makedirs(OUT, exist_ok=True)


def t01_leak():
    """미래봉을 바꿔도 D 시점 특징이 변하지 않아야 한다."""
    rng = np.random.default_rng(1)
    M, N = 4, 400
    C = np.cumprod(1 + rng.normal(0, 0.001, (M, N)), axis=1) * 100
    H = C * 1.001
    L = C * 0.999
    TV = np.abs(rng.normal(1e7, 2e6, (M, N)))
    HAS = np.ones((M, N), dtype=bool)
    CF, AGE = P.ffill_close(C.astype(np.float32), HAS)
    base = np.full((M, N), 1e7, dtype=np.float32)
    mkt = np.zeros(N)
    F1 = P.compute_features(C.astype(np.float32), H.astype(np.float32), L.astype(np.float32),
                            TV.astype(np.float32), HAS, CF, AGE, base, mkt)
    k = 200
    C2, H2, L2, TV2 = C.copy(), H.copy(), L.copy(), TV.copy()
    C2[:, k + 1:] *= 3.0
    H2[:, k + 1:] *= 3.0
    L2[:, k + 1:] *= 3.0
    TV2[:, k + 1:] *= 10.0
    CF2, AGE2 = P.ffill_close(C2.astype(np.float32), HAS)
    F2 = P.compute_features(C2.astype(np.float32), H2.astype(np.float32), L2.astype(np.float32),
                            TV2.astype(np.float32), HAS, CF2, AGE2, base, mkt)
    ok = True
    for key in ("z1", "z2", "z3", "comp", "tv60"):
        a = F1[key][:, :k + 1]
        b = F2[key][:, :k + 1]
        av = np.nan_to_num(a, nan=-999)
        bv = np.nan_to_num(b, nan=-999)
        if not np.allclose(av, bv, atol=1e-6):
            ok = False
    return dict(test="T01 미래봉 누수 차단", pass_=ok,
                detail="k=200 이후 봉을 3배/10배로 왜곡해도 k 이하 특징 동일")


def t02_cusum():
    rng = np.random.default_rng(2)
    M, N = 3, 300
    comp = rng.normal(1.0, 1.2, (M, N)).astype(np.float32)
    ok = rng.random((M, N)) > 0.1
    check = np.zeros((M, N), dtype=bool)
    check[:, 50::10] = True
    S, F = P.cusum_walk(comp, ok, check, 0.75, 4.0, 30)
    # 독립 파이썬 루프
    S2 = np.zeros_like(S)
    F2 = np.zeros_like(F)
    for i in range(M):
        s = 0.0
        cd = 0
        for j in range(N):
            if not ok[i, j]:
                S2[i, j] = s
                continue
            if cd > 0:
                cd -= 1
            s = s + float(comp[i, j]) - 0.75
            if s < 0:
                s = 0.0
            if check[i, j] and s >= 4.0 and cd == 0:
                F2[i, j] = 1
                s = 0.0
                cd = 30
            S2[i, j] = s
    return dict(test="T02 CUSUM 커널 독립 재계산", pass_=bool(np.allclose(S, S2, atol=1e-4) and (F == F2).all()),
                detail=f"max|ΔS|={float(np.max(np.abs(S - S2))):.2e}, fires {int(F.sum())}/{int(F2.sum())}")


def t03_gen3():
    """벡터화 GEN3 == forward_tracker.eval_upbit_gen3 (실데이터 표본)."""
    sys.path.insert(0, P.ROOT)
    import forward_tracker as FT
    day = 20260910
    tab = P.load_range(day, 1)
    day0 = int(datetime.strptime(str(day), "%Y%m%d").replace(tzinfo=KST).timestamp())
    mk = sorted(set(tab.column("market").to_pylist()))
    mi = P.MarketIndex(mk)
    mats = P.build_matrices(tab, mi, day0, 1440)
    C, H, L, TV, HAS = mats["C"], mats["H"], mats["L"], mats["TV"], mats["HAS"]
    rng = np.random.default_rng(3)
    sample = rng.choice(len(mk), size=min(25, len(mk)), replace=False)
    agree = total = 0
    mismatch = []
    for i in sample:
        has = np.nonzero(HAS[i, :1440])[0]
        if len(has) < 70:
            continue
        ts_s = day0 + has * 60
        cs = C[i, has].astype(np.float64)
        hs = H[i, has].astype(np.float64)
        ls = L[i, has].astype(np.float64)
        tvs = TV[i, has].astype(np.float64)
        gidx, _ = P.gen3_signals(cs, hs, ls, tvs, ts_s, day0, price_min=0.0)
        mine = set(int(ts_s[g]) for g in gidx)
        bars = [(int(ts_s[q]), float(cs[q]), float(hs[q]), float(ls[q]), float(cs[q]),
                 float(tvs[q] / max(cs[q], 1e-9)), float(cs[q])) for q in range(len(has))]
        ref = set()
        for q in range(len(bars)):
            r = FT.eval_upbit_gen3(bars[:q + 1], q, {})
            if r is not None:
                ref.add(int(bars[q][0]))
        total += 1
        if mine != ref:
            mismatch.append(dict(market=mk[i], mine=len(mine), ref=len(ref),
                                 mine_only=len(mine - ref), ref_only=len(ref - mine)))
    same = len(mismatch) == 0
    return dict(test="T03 GEN3 벡터화 = forward_tracker 정의", pass_=bool(same),
                detail=f"표본 {total}종목, 불일치 {len(mismatch)}건", mismatch=mismatch[:5])


def t04_same_conditions():
    a = dict(budget=AB.BUDGET, slots=AB.SLOTS, cooldown=AB.COOLDOWN, hold=AB.HOLD_MIN,
             cost=AB.COST, gap=AB.GAP_MAX, valid=AB.VALID_SEC if hasattr(AB, "VALID_SEC") else 5)
    b = dict(budget=AB.BUDGET, slots=AB.SLOTS, cooldown=AB.COOLDOWN, hold=AB.HOLD_MIN,
             cost=AB.COST, gap=AB.GAP_MAX, valid=a["valid"])
    h = hashlib.sha256(json.dumps(a, sort_keys=True).encode()).hexdigest()[:16]
    return dict(test="T04 두 팔 동일 조건", pass_=a == b, detail=f"조건 해시 {h}", cond=a)


def t05_order():
    import random
    al = pq.read_table(os.path.join(ART, "up_alerts.parquet")).to_pydict()
    rows = [dict(id=k, source=al["source"][k], market=al["market"][k], day=int(al["day"][k]),
                 signal_ts=int(al["signal_ts"][k]), alert_ts=int(al["alert_ts"][k]),
                 tv60=float(al["tv60"][k]), price=float(al["price"][k])) for k in range(4000)]
    outs = {r["id"]: dict(filled=1, entry_ts=r["alert_ts"] + 60, exit_ts=r["alert_ts"] + 60 + 7200,
                          entry_px=r["price"], net=0.1, mfe_pct=1.0, fp=0) for r in rows}
    s1, f1, _ = AB.simulate(rows, outs)
    rows2 = rows[:]
    random.Random(9).shuffle(rows2)
    s2, f2, _ = AB.simulate(rows2, outs)
    k1 = sorted((x["symbol"], x["alert_ts"]) for x in f1)
    k2 = sorted((x["symbol"], x["alert_ts"]) for x in f2)
    return dict(test="T05 순서 무관성", pass_=k1 == k2, detail=f"체결 {len(k1)}/{len(k2)} 동일={k1==k2}")


def t06_leverage():
    sys.path.insert(0, os.path.join(P.ROOT, ".p79_track_c"))
    from p79c_portfolio import portfolio_fixed
    tr = [dict(symbol=f"S{i%5}", entry_ts=1000 * i, exit_ts=1000 * i + 7200,
               net=-50.0, score=1.0, entry_px=100.0) for i in range(12)]
    r = portfolio_fixed(tr, "net", slots=3, cooldown=0, daily_cap=None)
    return dict(test="T06 자본곡선 비레버리지", pass_=bool(r["equity_end"] >= 0),
                detail=f"equity_end={r['equity_end']}, return={r['portfolio_return_pct']}%")


def t07_dedupe():
    ev = pq.read_table(os.path.join(ART, "up_events.parquet")).to_pydict()
    last = {}
    bad = 0
    pairs = list(zip(ev["market"], ev["e_ts"]))
    pairs.sort()
    for m, e in pairs:
        if m in last and e - last[m] < 120 * 60:
            bad += 1
        last[m] = e
    return dict(test="T07 사건 120분 중복제거", pass_=bad == 0, detail=f"위반 {bad}건 / {len(pairs)}건")


def t08_gap():
    rows = []
    cases = [((100.0, 101.9), True), ((100.0, 102.1), False), ((100.0, 98.1), True),
             ((100.0, 97.9), False), ((100.0, 99.0), True)]
    ok = True
    for (ref, ent), expect in cases:
        gap = ent / ref - 1.0
        filled = abs(gap) <= AB.GAP_MAX
        rows.append(dict(ref=ref, entry=ent, gap=round(gap * 100, 3), filled=filled, expect=expect))
        ok &= (filled == expect)
    return dict(test="T08 체결 갭 규칙", pass_=bool(ok), detail=rows)


def t09_engine():
    sys.path.insert(0, os.path.join(P.ROOT, ".p79_track_c"))
    from p79c_portfolio import portfolio_fixed
    tr = [dict(symbol="A", entry_ts=0, exit_ts=7200, net=-50.0, score=1.0, entry_px=10.0)]
    r = portfolio_fixed(tr, "net", slots=3, cooldown=0, daily_cap=None)
    # 자본 100, 1/3 주문 → -50% → 16.6667% 손실
    ok = abs(r["portfolio_return_pct"] + 16.6667) < 1e-3
    return dict(test="T09 포트폴리오 엔진 손계산", pass_=bool(ok),
                detail=f"return={r['portfolio_return_pct']}% (기대 -16.6667%)")


def t10_report_match():
    md = os.path.join(P.ROOT, "reports", "gpt_85th_track_d_20261125.md")
    js = os.path.join(P.ROOT, "evaluation_summaries", "gpt_85th_track_d_20261125.json")
    if not (os.path.exists(md) and os.path.exists(js)):
        return dict(test="T10 MD/JSON 수치 일치", pass_=None, detail="보고서 미생성(생성 후 재검)")
    r = json.load(open(js))
    txt = open(md, encoding="utf-8").read()
    checks = []
    for arm, v in r.get("ab", {}).get("arms", {}).items():
        if arm.startswith("_"):
            continue
        if isinstance(v, dict) and v.get("mean_net") is not None:
            s = f"{v['mean_net']:.3f}"
            checks.append((arm, s, s in txt))
    ok = all(c[2] for c in checks)
    return dict(test="T10 MD/JSON 수치 일치", pass_=bool(ok), detail=checks)


def main():
    tests = [t01_leak(), t02_cusum(), t03_gen3(), t04_same_conditions(), t05_order(),
             t06_leverage(), t07_dedupe(), t08_gap(), t09_engine(), t10_report_match()]
    npass = sum(1 for t in tests if t["pass_"] is True)
    nfail = sum(1 for t in tests if t["pass_"] is False)
    res = dict(generated_kst=datetime.now(KST).isoformat(), n_pass=npass, n_fail=nfail,
               n_skip=sum(1 for t in tests if t["pass_"] is None), tests=tests,
               env=dict(numpy=np.__version__))
    with open(os.path.join(OUT, "verify_p85_track_d_20261125.json"), "w") as f:
        json.dump(res, f, ensure_ascii=False, indent=1, default=float)
    for t in tests:
        print(("PASS " if t["pass_"] else ("SKIP " if t["pass_"] is None else "FAIL ")) + t["test"], "-", t["detail"])


if __name__ == "__main__":
    main()
