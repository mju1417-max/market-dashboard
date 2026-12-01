#!/usr/bin/env python3
"""P123 자가발전 편입 회귀시험 (예약 체크 안에서 쓰는 실행기 검증).

T1 원장 시드 — 기존 research/.p123/formula_ledger.jsonl 92행이 state/p123/ledger.jsonl 로 1회 복사된다.
T2 순위 절단 불변성 — 같은 봉 시각 횡단면 순위는 중간 시점에서 잘라도 그 이전 값이 완전히 같다.
T3 통계 게이트 — 같은 날 블록 부트스트랩 CI·상위 5일 제외 평균이 정의대로 계산된다.
T4 승격 기록 — 게이트를 모두 통과한 후보가 promoted.jsonl 에 남고 id 가 이어진다.
T5 상태 분리 — 실행기가 --state 밖에 아무것도 쓰지 않는다(쓰기 가능한 state 안에서만).

실행: python3 research/tests/test_p123_selfevolve.py
"""
import ast
import importlib.util
import json
import os
import shutil
import sys
import tempfile

import numpy as np

sys.dont_write_bytecode = True
SPEC = "<WORKSPACE>/research/p123_selfevolve.py"
SRC_LEDGER = "<WORKSPACE>/research/.p123/formula_ledger.jsonl"
spec = importlib.util.spec_from_file_location("p123_selfevolve", SPEC)
M = importlib.util.module_from_spec(spec)
spec.loader.exec_module(M)

FAILS = []


def check(name, cond, detail=""):
    print(("  PASS " if cond else "  FAIL ") + name + ("" if cond else f"  <- {detail}"))
    if not cond:
        FAILS.append(name)


def t1_seed(tmp):
    S = os.path.join(tmp, "t1")
    os.makedirs(os.path.join(S, "cache"), exist_ok=True)
    first = M.seed_ledger(S)
    n1 = M.count_lines(os.path.join(S, "ledger.jsonl"))
    second = M.seed_ledger(S)
    n2 = M.count_lines(os.path.join(S, "ledger.jsonl"))
    src = M.count_lines(SRC_LEDGER)
    check("T1 원장 시드 1회 복사", first and not second and n1 == src == n2, f"{first},{second},{n1},{n2},{src}")
    seq = M.ledger_id_seq(S)
    check("T1 id 이어받기", seq.get("KR", 0) >= 1 and seq.get("UP", 0) >= 1, str(seq))


def t2_truncation():
    rng = np.random.default_rng(3)
    n = 6000
    ts = np.repeat(np.arange(200), 30) * 3600
    sc = rng.normal(size=n).astype(np.float32)
    valid = rng.random(n) > 0.1
    rk = M.rank_ts(sc, ts, valid)
    tmid = int(np.median(ts))
    keep = ts <= tmid
    rk_tr = M.rank_ts(sc[keep], ts[keep], valid[keep])
    a, b = rk[keep], rk_tr
    ok = np.isfinite(a) & np.isfinite(b)
    d = float(np.max(np.abs(a[ok] - b[ok]))) if ok.any() else 1.0
    nanmis = int((np.isfinite(a) != np.isfinite(b)).sum())
    check("T2 순위 절단 불변성", d == 0.0 and nanmis == 0, f"diff={d} nanmis={nanmis}")


def t3_stats():
    rng = np.random.default_rng(5)
    days = np.repeat(np.arange(120), 20)
    net = rng.normal(0.01, 0.02, size=len(days))          # 평균 +1% · 양수 우세
    s = M.stats(net, days, trials_30d=1)
    check("T3 평균/CI/상위5일", s["n"] == len(net) and s["mean"] > 0 and s["ci_lo"] > 0
          and s["mean_ex_top5"] is not None and s["ci_lo_adj"] <= s["ci_lo"],
          f"mean={s['mean']:.4f} ci={s['ci_lo']:.4f} adj={s['ci_lo_adj']:.4f}")
    zero = M.stats(np.zeros(100), np.repeat(np.arange(10), 10), trials_30d=1)
    check("T3 영분산 처리", zero.get("n") == 100)


def t4_write(tmp):
    S = os.path.join(tmp, "t4")
    os.makedirs(os.path.join(S, "cache"), exist_ok=True)
    M.seed_ledger(S)
    ts = np.repeat(np.arange(300), 40)
    n = len(ts)
    rng = np.random.default_rng(9)
    X = rng.normal(size=(n, 4)).astype(np.float32)
    np.savez(os.path.join(S, "cache", "gate_KR.npz"),
             X=X, sym=np.repeat(np.arange(40), 300), ts=(ts.astype(np.int64) * 3600 + 1_700_000_000),
             o=np.ones(n) * 100.0, h=np.ones(n) * 101.0, l=np.ones(n) * 99.0, c=np.ones(n) * 100.0,
             base=np.ones(n, bool), fill=np.ones(n, bool), ok=np.ones(n, bool), pay=np.ones(n),
             liq=np.ones(n), meta=np.array(json.dumps(dict(built_at=12345))))
    state = M.load_json(os.path.join(S, "state.json")) or {}
    state.setdefault("mk", {})
    state.setdefault("id_seq", M.ledger_id_seq(S))
    mkst = state["mk"].setdefault("KR", {})
    hall = [dict(expr="x0", tree=repr(("f", 0)), fit=0.01, nodes=1, gen=1),
            dict(expr="x1", tree=repr(("f", 1)), fit=0.009, nodes=1, gen=1)]
    cands = M.new_candidates("KR", S, hall, mkst)
    real = M.evaluate_on_pack
    M.evaluate_on_pack = lambda pk, cols, d, tree, cost, inv, trials_30d=1: dict(
        status="promoted", pass_ps=[2, 5], trunc_diff=0.0, trunc_nan_mismatch=0,
        p={str(p): dict(n=100, mean=0.004, ci_lo=0.001, ci_lo_adj=0.0005, mean_ex_top5=0.002,
                        portfolio=dict(ret=0.2), gates={"G1": True}) for p in (2, 5)})
    try:
        g = M.gate_round("KR", S, cands, 1e18, 1e18, mkst, state, os.path.join(S, "ledger.jsonl"))
    finally:
        M.evaluate_on_pack = real
    prom = M.count_lines(os.path.join(S, "promoted.jsonl"))
    rows = [json.loads(l) for l in open(os.path.join(S, "ledger.jsonl")) if l.strip()]
    gates = [r for r in rows if r.get("stage") == "gate"]
    check("T4 승격 기록", g.get("promoted") == prom == 2 and len(gates) == 2, f"{g} prom={prom} gates={len(gates)}")
    ids = [r["id"] for r in gates]
    check("T4 id 연속", len(set(ids)) == 2 and ids[0] != ids[1], str(ids))
    fp = M.load_json(os.path.join(S, "fp_KR.json")) or {}
    check("T4 중복 지문 저장", len(fp.get("rows") or []) == 2, str(fp.get("rows")))


def t5_state_only(tmp):
    S = os.path.join(tmp, "t5")
    before = {p: os.stat(p).st_mtime for p in (SPEC, SRC_LEDGER)}
    os.makedirs(os.path.join(S, "cache"), exist_ok=True)
    os.system(f'cd <WORKSPACE> && python3 research/p123_selfevolve.py --state "{S}" '
              f'--budget 5 --market KR --gate-only > /dev/null 2>&1')
    after = {p: os.stat(p).st_mtime for p in (SPEC, SRC_LEDGER)}
    check("T5 재료 파일 무변경", before == after, f"{before} != {after}")
    inside = os.listdir(S)
    check("T5 state 안에만 산출", "state.json" in inside or "ledger.jsonl" in inside, str(inside))


def main():
    tmp = tempfile.mkdtemp(prefix="p123t_")
    try:
        t1_seed(tmp)
        t2_truncation()
        t3_stats()
        t4_write(tmp)
        t5_state_only(tmp)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    print("RESULT", "PASS" if not FAILS else f"FAIL({len(FAILS)}): {FAILS}")
    return 0 if not FAILS else 1


if __name__ == "__main__":
    sys.exit(main())
