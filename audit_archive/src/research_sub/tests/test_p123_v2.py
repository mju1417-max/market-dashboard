#!/usr/bin/env python3
"""P123v2 (다중 시간대·레짐 결합) 회귀시험.

T1  feat2 확장피처 절단 불변성 — 마지막 구간을 잘라도 앞부분 특징이 같다(인과성).
T2  condgate.thin_fast — (종목, H버킷) 첫 신호만 남고, 뒤를 잘라도 앞 선택이 그대로다.
T3  condgate.search 의 OOS 차단 — OOS 손익을 바꿔도 dev 필터가 동일하다.
T4  v2.z_by_group / top_idx — 그룹별 z점수 평균≈0, 상위 선택 크기 정확.
T5  v2 적합도 — 참 신호 수식이 무작위 수식보다 높다.
T6  v2.evaluate 게이트 — 강한 규칙은 승격, 반대 방향 수식은 실패.
T7  승격 중복 판정(Jaccard) — 같은 선택집합은 dup_promoted 로 남는다.
T8  CLI 스모크 — 예산 3초에서도 exit 0, state 밖에 쓰지 않는다.

실행: python3 research/tests/test_p123_v2.py
"""
import json
import os
import shutil
import sys
import tempfile

import numpy as np

sys.dont_write_bytecode = True
sys.path.insert(0, "<WORKSPACE>/research/.p123")
sys.path.insert(0, "<WORKSPACE>/research/.p119")
sys.path.insert(0, "<WORKSPACE>/research/.p120")

import condgate as CG   # noqa: E402
import feat2            # noqa: E402
import gp_symbolic as G  # noqa: E402
import v2 as V2         # noqa: E402

FAILS = []


def check(name, cond, detail=""):
    print(("  PASS " if cond else "  FAIL ") + name + ("" if cond else f"  <- {detail}"))
    if not cond:
        FAILS.append(name)


# ------------------------------------------------------------------ synthetic data
def synth(n_sym=3, n=900, seed=5, drift=0.002):
    rng = np.random.default_rng(seed)
    ts, sym, c = [], [], []
    for s in range(n_sym):
        t0 = 1_700_000_000 + s * 3600 * 7
        tt = t0 + 3600 * np.arange(n)
        base = 100.0 * np.cumprod(1 + drift * (1 if s % 2 == 0 else -1) + rng.normal(0, 2e-4, n))
        ts.append(tt)
        sym.append(np.full(n, s, np.int32))
        c.append(base)
    ts = np.concatenate(ts).astype(np.int64)
    sym = np.concatenate(sym)
    c = np.concatenate(c)
    h = c * 1.01
    l = c * 0.99
    o = c * 1.001
    v = np.abs(rng.normal(1e5, 2e4, len(c)))
    F = rng.normal(0, 1, (len(c), len(feat2.BASE_NAMES))).astype(np.float32)
    F[:, feat2.BASE_NAMES.index("r24")] = 0.01
    d = dict(ts=ts, sym=sym, o=o, h=h, l=l, c=c, v=v, value=v * c)
    return F, d


def t1_feat2_truncation():
    F, d = synth(n_sym=2, n=800)
    full, names = feat2.append(F, d)
    cut = 300                                    # 뒤를 잘라 재계산
    tr_d = {k: (v[:cut] if isinstance(v, np.ndarray) and len(v) == len(d["c"]) else v)
            for k, v in d.items()}
    trF = {k: (v[:cut] if isinstance(v, np.ndarray) and len(v) == len(d["c"]) else v)
           for k, v in d.items()}
    tr, _ = feat2.append(F[:cut], trF)
    a, b = tr[30:cut - 3], full[30:cut - 3]
    ok = np.isfinite(a) & np.isfinite(b)
    diff = float(np.max(np.abs(a[ok] - b[ok])))
    nanmis = int((np.isfinite(a) != np.isfinite(b)).sum())
    check("T1 확장피처 절단 불변성", diff < 1e-5 and nanmis == 0, f"diff={diff} nanmis={nanmis}")
    check("T1 피처 이름 51개", len(names) == 51 and names[34] == "r4", str(len(names)))


def t2_thin_fast():
    n_ts, n_sym = 40, 4
    ts = np.repeat(np.arange(n_ts) * 3600 * 5, n_sym).astype(np.int64)
    sym = np.tile(np.arange(n_sym, dtype=np.int32), n_ts)
    idx = np.arange(len(ts))
    keep = CG.thin_fast(sym, ts, idx, H=72)
    # 같은 종목·같은 72시간 버킷(5시간 간격이면 40*5=200시간 → 버킷 3개) 안에서 1개만
    keys = set()
    dup = 0
    for i in keep:
        k = (int(sym[i]), int(ts[i] // (72 * 3600)))
        if k in keys:
            dup += 1
        keys.add(k)
    check("T2 버킷당 1건", dup == 0, f"dup={dup} keep={len(keep)}")
    cut = len(ts) // 2
    keep2 = CG.thin_fast(sym[:cut], ts[:cut], np.arange(cut), H=72)
    check("T2 절단 후 앞 선택 불변", np.array_equal(keep2, keep[keep < cut]),
          f"{keep[:5]} vs {keep2[:5]}")


def t3_search_oos_blind():
    rng = np.random.default_rng(4)
    F, d = synth(n_sym=4, n=700)
    F2, names = feat2.append(F, d)
    n = len(d["c"])
    ts, sym = d["ts"], d["sym"]
    pay = 0.05 + rng.normal(0, 0.08, n)
    # 필터를 심어 둔다: volreg>0 & idx_r24<0 인 행에서만 +수익
    j1, j2 = names.index("idx_r24"), names.index("volreg")
    F2[:, j2] = np.abs(F2[:, j2]) + 0.1
    sig = (F2[:, j1] < 0)
    pay[sig] += 0.06
    half = ts.min() + (ts.max() - ts.min()) // 2
    dev1 = ts < half - 72 * 3600
    dev2 = (ts >= half - 72 * 3600) & (ts < half)
    oos = ts >= half
    r1 = CG.search(F2, names, sym, ts, pay, 0.0025, d["ts"] // 86400, dev1, dev2, top_single=8)
    pay2 = pay.copy()
    pay2[oos] += 1.0                              # OOS 만 크게 교란
    r2 = CG.search(F2, names, sym, ts, pay2, 0.0025, d["ts"] // 86400, dev1, dev2, top_single=8)
    same = [(sorted(map(str, [b["conds"]])), round(b["dev1"]["mean"] or 0, 6)) for b in r1["best"]] == \
           [(sorted(map(str, [b["conds"]])), round(b["dev1"]["mean"] or 0, 6)) for b in r2["best"]]
    check("T3 dev 필터는 OOS 를 보지 않는다", same, f"{r1['best'][:1]} / {r2['best'][:1]}")


def t4_zscore_topk():
    rng = np.random.default_rng(7)
    gid = np.repeat(np.arange(10), 20).astype(np.int32)
    s = rng.normal(size=200).astype(np.float32)
    s[gid == 3] = 5.0                             # 한 그룹은 상수 → sd 0
    z = V2.z_by_group(s, gid, 10)
    mu = np.array([z[gid == g].mean() for g in range(10)])
    check("T4 그룹별 z 평균≈0", float(np.max(np.abs(mu[:-1]))) < 0.2 and np.all(np.isfinite(z)),
          f"max|mu|={np.nanmax(np.abs(mu))}")
    k = V2.top_idx(s, 0.10, min_k=5)
    check("T4 상위 선택 크기", len(k) == 20 and np.all(np.isin(k, np.argsort(s)[-20:])), str(len(k)))


def t5_fitness():
    rng = np.random.default_rng(11)
    n = 4000
    gid = np.repeat(np.arange(200), 20).astype(np.int32)
    X = rng.normal(size=(n, 6)).astype(np.float32)
    y = (X[:, 0] + 0.3 * X[:, 1]).astype(np.float64)
    m = rng.random(n) < 0.3
    ex = y - y.mean()
    exf = ex[m]
    cols = [np.ascontiguousarray(X[:, i]) for i in range(6)]
    cf = [np.ascontiguousarray(X[m, i]) for i in range(6)]
    ga, gf = V2._baseline(cols, ex, gid, 200, cf, exf, V2._group_ids(np.arange(n)[m]), 200, 0.02, 0.2)
    good = ("b", "add", ("f", 0), ("b", "mul", ("c", 0.3), ("f", 1)))
    fg = V2.fitness_pair(good, cols, ex, gid, 200, cf, exf, V2._group_ids(np.arange(n)[m]), 200,
                         ga, gf)
    rng2 = np.random.default_rng(3)
    bad = [V2.fitness_pair(G.random_tree(rng2, 6, 4), cols, ex, gid, 200, cf, exf,
                           V2._group_ids(np.arange(n)[m]), 200, ga, gf) for _ in range(25)]
    bf = max([b["fit"] for b in bad if b] or [-9e9])
    check("T5 참 신호 적합도 우위", fg["fit"] > bf and fg["fit"] > 0.05, f"good={fg['fit']:.4f} bad={bf:.4f}")


def _gate_pack(tmp, n_sym=12, n=800, good=True):
    """합성 게이트 팩 — 절반 종목만 상승 추세, x1 이 그 종목을 표시한다."""
    ts, sym, c = [], [], []
    for s in range(n_sym):
        t0 = 1_700_000_000                     # 전 종목 같은 봉 시각(횡단면 순위가 서도록)
        tt = t0 + 3600 * np.arange(n)
        drift = 0.003 if s < n_sym // 2 else -0.003
        cc = 100.0 * np.cumprod(np.full(n, 1 + drift))
        ts.append(tt)
        sym.append(np.full(n, s, np.int32))
        c.append(cc)
    ts = np.concatenate(ts)
    sym = np.concatenate(sym)
    c = np.concatenate(c)
    o = c * 1.0005
    h = c * 1.02
    l = c * 0.98
    nrow = len(c)
    X = np.zeros((nrow, 51), np.float32)
    tt = (ts - ts.min()) / 3600.0
    win = (sym < n_sym // 2)
    X[:, 1] = np.where(win, 1.0 + 0.5 * np.sin(2 * np.pi * tt / 97.0 + sym),            -1.0 - 0.5 * np.sin(2 * np.pi * tt / 89.0 + sym))
    X[:, 0] = 0.0
    pay = np.where(win, 0.08, -0.08)              # 대략적 손익(게이트는 exact 로 다시 계산)
    base = np.ones(nrow, bool)
    fill = np.ones(nrow, bool)
    filt0 = np.ones(nrow, np.uint8)               # 필터 없음(전 종목)
    np.savez(os.path.join(tmp, "cache", "gate2_KR.npz"), X=X, sym=sym, ts=ts, day=ts // 86400,
             o=o, h=h, l=l, c=c, base=base, fill=fill, ok=np.ones(nrow, bool), pay=pay,
             liq=np.ones(nrow, np.float32), filt0=filt0,
             meta=np.array(json.dumps(dict(market="KR", built_at=1234, n=nrow, cost=0.0025,
                                           cut=int(ts.min()), mid=int(ts.min()),
                                           n_filt={"filt0": int(filt0.sum())}))))
    json.dump(dict(market="KR", built_at=1234, filters=[dict(conds=[], dev1={}, dev2={}, score=1.0)],
                   n_pool=1, n_singles=1, n_pairs=0),
              open(os.path.join(tmp, "filt_KR.json"), "w"))
    return V2.load_gate("KR", tmp)


def t6_evaluate(tmp):
    gpk = _gate_pack(tmp)
    cols = [np.ascontiguousarray(gpk["X"][:, i]) for i in range(gpk["X"].shape[1])]
    filt = V2.jload(os.path.join(tmp, "filt_KR.json"))
    cost = 0.0025
    good = ("f", 1)
    res = V2.evaluate(gpk, cols, good, cost, True, filt, {}, trials_30d=1)
    check("T6 강한 규칙 승격", res.get("status") == "promoted", str(res.get("status")))
    bad = ("u", "neg", ("f", 1))
    res2 = V2.evaluate(gpk, cols, bad, cost, True, filt, {}, trials_30d=1)
    check("T6 반대 방향 실패", res2.get("status") in ("fail", "borderline"), str(res2.get("status")))
    res3 = V2.evaluate(gpk, cols, good, cost, False, filt, {}, trials_30d=1)
    check("T6 불변성 미통과 시 승격 불가", res3.get("status") != "promoted", str(res3.get("status")))


def t7_dup_promotion(tmp):
    sys.path.insert(0, "<WORKSPACE>/research")
    import importlib.util
    spec = importlib.util.spec_from_file_location("p123v2_runner",
                                                  "<WORKSPACE>/research/p123_selfevolve.py")
    M = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(M)
    S = tmp
    os.makedirs(os.path.join(S, "cache"), exist_ok=True)
    _gate_pack(tmp)
    state = dict(version=2, round=1, mk={}, id_seq={}, v2={"KR": {}},
                 trials={"KR": []})
    v = state["v2"]["KR"]
    hall = [dict(expr="x1", tree=repr(("f", 1)), fit=0.05, nodes=1, gen=1),
            dict(expr="tanh(x1)", tree=repr(("u", "tanh", ("f", 1))), fit=0.04, nodes=2, gen=1)]
    json.dump(dict(pack_id="0:0:0", hall=hall, gen=1), open(os.path.join(S, "gp2_KR.json"), "w"))
    g = M.v2_gate_round("KR", S, v, state, 1e18)
    st = g.get("status") or {}
    vals = list(st.values())
    dups = [x for x in vals if "dup" in str(x)] +            [x for x in (v.get("gated") or {}).values() if "dup" in str(x)]
    check("T7 같은 선택은 1건만 승격",
          g.get("promoted") == 1 and bool(dups) and sum(x == "promoted" for x in vals) <= 1,
          f"prom={g.get('promoted')} status={st} gated={v.get('gated')}")


def t8_cli_smoke():
    tmp = tempfile.mkdtemp(prefix="p123v2t_")
    try:
        before = sorted(os.listdir("<WORKSPACE>/research/.p123"))
        os.system(f'cd <WORKSPACE> && python3 research/p123_selfevolve.py --state "{tmp}" '
                  f'--budget 3 --market KR --quiet > "{tmp}/../.p123v2_out" 2>&1')
        out = open(f"{tmp}/../.p123v2_out").read().strip().splitlines()[-1]
        d = json.loads(out)
        after = sorted(os.listdir("<WORKSPACE>/research/.p123"))
        check("T8 CLI exit JSON", isinstance(d, dict) and d.get("engine") == "v2", out[:120])
        check("T8 state 밖 쓰기 없음", before == after, "research/.p123 목록이 바뀜")
        check("T8 짧은 예산에서 오류 없음", not d.get("error"), str(d.get("error")))
        os.remove(f"{tmp}/../.p123v2_out")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def main():
    tmp = tempfile.mkdtemp(prefix="p123v2_")
    os.makedirs(os.path.join(tmp, "cache"), exist_ok=True)
    try:
        t1_feat2_truncation()
        t2_thin_fast()
        t3_search_oos_blind()
        t4_zscore_topk()
        t5_fitness()
        t6_evaluate(tmp)
        t7_dup_promotion(tmp)
        t8_cli_smoke()
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    print("RESULT", "PASS" if not FAILS else f"FAIL({len(FAILS)}): {FAILS}")
    return 0 if not FAILS else 1


if __name__ == "__main__":
    sys.exit(main())
