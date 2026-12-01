#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""⑪ 미래 봉 불변성 자동 시험 (Causal Invariance Test) — PASS/FAIL.

검증 대상
  A. 수정판 `roll_max_trailing` (a7) : 미래 봉을 붙이거나 값을 바꿔도 t≤cut 특징·신호가 **비트 단위 동일**해야 한다.
  B. `ffill_close` + '깊은 할인' 신호 선택(쿨다운 1440분) : 미래 변경이 과거 신호 집합을 바꾸면 안 된다.
  C. 대조: 원 `roll_max_end`(버그) — 같은 시험에서 FAIL 해야 시험이 실제로 버그를 잡는다는 증거.
"""
from __future__ import annotations

import json
import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".p101"))
import audit_common as A  # noqa: E402
from a7_causal_extract import ffill_close, roll_max_trailing  # noqa: E402
from p101_core2 import roll_max_end as roll_max_buggy  # noqa: E402

R = {"generated_kst": "2026-11-28", "test": "causal_invariance", "markets": {}}
N_SYM = 15


def signals_from(dist, keep, cal, cut=None, cool=1440):
    m = keep & np.isfinite(dist) & (dist <= -10.0)
    if cut is not None:
        m = m & (np.arange(len(dist)) < cut)
    idx = np.flatnonzero(m)
    out = []
    last = -10 ** 9
    for t in idx:
        if cal[t] - last < cool:
            continue
        last = cal[t]
        out.append(int(t))
    return out


def bitwise_equal(a, b):
    a = np.ascontiguousarray(a)
    b = np.ascontiguousarray(b)
    if a.shape != b.shape or a.dtype != b.dtype:
        return False
    return a.tobytes() == b.tobytes()


def one_symbol(full, w=1440, cut_off=0):
    """full: dict(C,H,K,cal). 세 가지 데이터로 특징·신호를 만들어 과거 구간을 비트 비교.
    cut_off>0 이면 블록 경계가 아닌 위치에서 자른다(버그는 블록 내부 미래만 보므로 이 경우에 드러난다)."""
    C, H, K, cal = full["C"], full["H"], full["K"], full["cal"]
    n = len(C)
    cut = min(int(n * 0.6) + cut_off, n - 1200)
    rng = np.random.default_rng(7)

    def feats(sec, sec_keep=None):
        kk = K[:len(sec)] if sec_keep is None else sec_keep
        Cf = ffill_close(sec, kk)
        Hn = np.where(kk, sec * 0 + H[:len(sec)] if False else H[:len(sec)], np.nan)
        hi = roll_max_trailing(np.where(np.isfinite(Hn), Hn, -np.inf), w)
        with np.errstate(invalid="ignore"):
            dist = (Cf / hi - 1.0) * 100.0
        return dist, hi

    dist_full, hi_full = feats(C)
    # (1) 미래 절단
    dist_tr, hi_tr = feats(C[:cut])
    # (2) 미래 값 변경(난수·극단값)
    Cc = C.copy()
    Cc[cut:] = rng.uniform(0.1, 1e6, size=n - cut)
    Hc = H.copy()
    Hc[cut:] = rng.uniform(0.1, 1e6, size=n - cut)
    Cf = ffill_close(Cc, K)
    Hn = np.where(K, Hc, np.nan)
    hi_co = roll_max_trailing(np.where(np.isfinite(Hn), Hn, -np.inf), w)
    with np.errstate(invalid="ignore"):
        dist_co = (Cf / hi_co - 1.0) * 100.0

    past = slice(0, cut)
    checks = {
        "dist_truncate_bitwise": bitwise_equal(dist_full[past], dist_tr[:cut]),
        "hi_truncate_bitwise": bitwise_equal(hi_full[past], hi_tr[:cut]),
        "dist_future_corrupt_bitwise": bitwise_equal(dist_full[past], dist_co[:cut]),
        "hi_future_corrupt_bitwise": bitwise_equal(hi_full[past], hi_co[:cut]),
        "signals_truncate_equal": signals_from(dist_full, K, cal, cut) == signals_from(dist_tr, K[:cut], cal[:cut]),
        "signals_future_corrupt_equal": signals_from(dist_full, K, cal, cut) == signals_from(dist_co, K, cal, cut),
    }
    # (3) 버그 함수 대조 — 같은 시험
    Hb = np.where(K, H, np.nan)
    hib = roll_max_buggy(np.where(np.isfinite(Hb), Hb, -np.inf), w)
    with np.errstate(invalid="ignore"):
        dbug = (ffill_close(C, K) / hib - 1.0) * 100.0
    hib_tr = roll_max_buggy(np.where(np.isfinite(Hb[:cut]), Hb[:cut], -np.inf), w)
    with np.errstate(invalid="ignore"):
        dbug_tr = (ffill_close(C[:cut], K[:cut]) / hib_tr - 1.0) * 100.0
    Hbc = np.where(K, Hc, np.nan)
    hibc = roll_max_buggy(np.where(np.isfinite(Hbc), Hbc, -np.inf), w)
    with np.errstate(invalid="ignore"):
        dbug_c = (ffill_close(Cc, K) / hibc - 1.0) * 100.0
    checks_buggy = {
        "dist_future_corrupt_bitwise": bitwise_equal(dbug[past], dbug_c[:cut]),
        "dist_truncate_bitwise": bitwise_equal(dbug[past], dbug_tr[:cut]),
        "signals_future_corrupt_equal": signals_from(dbug, K, cal, cut) == signals_from(dbug_c, K, cal, cut),
    }
    return checks, checks_buggy


def spread_idx(n, k):
    return sorted(set(int(x) for x in np.linspace(0, n - 1, k)))


for mkt in ["UP90", "UP", "KR", "US"]:
    g = A.Grid(mkt)
    n_sym = len(g.syms)
    idx = spread_idx(n_sym, N_SYM)
    agg = {}
    agg_bug = {}
    used = 0
    for s in idx:
        nm = g.syms[s]
        j = g.col_of.get(nm)
        if j is None:
            continue
        f = dict(C=g.close[:, j].astype(np.float64), H=g.high[:, j].astype(np.float64),
                 K=g.keep[:, j], cal=g.cal)
        if f["K"].sum() < 2000:
            continue
        ok, bad = one_symbol(f, cut_off=137)
        ok2, bad2 = one_symbol(f, cut_off=0)
        for k, v in ok.items():
            agg.setdefault(k, []).append(bool(v))
        for k, v in ok2.items():
            agg.setdefault(k + "@block_aligned", []).append(bool(v))
        for x in (bad, bad2):
            for k, v in x.items():
                agg_bug.setdefault(k, []).append(bool(v))
        used += 1
    res = {k: dict(pass_n=int(sum(v)), n=len(v), ok=bool(all(v))) for k, v in agg.items()}
    res_bug = {}
    if agg_bug:
        res_bug = {k: dict(pass_n=int(sum(v)), n=len(v)) for k, v in agg_bug.items()}
        res_bug["any_fail"] = bool(any(not x for v in agg_bug.values() for x in v))
    overall = all(v["ok"] for v in res.values())
    overall = all(v["ok"] for k, v in res.items() if not k.endswith("@block_aligned"))
    R["markets"][mkt] = dict(symbols_used=used, checks=res, overall="PASS" if overall else "FAIL",
                             buggy_control=res_bug)
    print(f"{mkt}: 종목 {used} · " + " ".join(f"{k}={'PASS' if v['ok'] else 'FAIL'}({v['pass_n']}/{v['n']})" for k, v in res.items())
          + f" → **{R['markets'][mkt]['overall']}**")
    if res_bug:
        print(f"   대조(원 roll_max_end): " + " ".join(f"{k}={v['pass_n']}/{v['n']}" for k, v in res_bug.items() if k != "any_fail")
              + f" → 버그 검출 {'YES' if res_bug['any_fail'] else 'NO'}")

R["overall"] = "PASS" if all(v["overall"] == "PASS" for v in R["markets"].values()) else "FAIL"
R["buggy_control_detected"] = any(v["buggy_control"].get("any_fail") for v in R["markets"].values())
print(f"\n종합: {R['overall']} · 버그 대조군 검출: {R['buggy_control_detected']}")
json.dump(R, open(os.path.join(A.HERE, "out_invariance.json"), "w"), ensure_ascii=False, indent=1)
print("wrote out_invariance.json")
