#!/usr/bin/env python3
"""7차 미국 독립 연구 — Stage B: 6차 결과 재현 검증 + 5,000회 순열검정.

1) 6차 eval6.py 미국 블록 재현(정규장, KST 날짜 60/40, 사건 d60):
   ACCEL 215신호·TP 31·Precision 14.42%·Recall 29.59% 대조.
2) 6차 순열 설계(신호당 900초~3일 shift, 세션 재검사 없음)를 5,000회로 확대 → 설계 결함·p 한계 실측.
3) 교정 설계 (B) 종목 내 동일세션·다른 거래일 shift, (A) 시장일 블록 shift.
   정확 p=(k+1)/(N+1), BH-FDR / Bonferroni.
"""
import json
import pickle
import sqlite3
import time
from pathlib import Path

import numpy as np

OUT = Path(__file__).resolve().parent
CACHE = OUT / "cache.pkl"
DB = Path("<WORKSPACE>/scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db")
NPERM = 5000
LEAD_LO, LEAD_HI = 900, 3600
RULES = ("ACCEL", "S3", "GEN16", "VOL3X")
ET = 5 * 3600


_DTS = {}


def kst_day(t):
    """KST 날짜 문자열 (6차 eval6.py 의 day_of 와 동일)."""
    d = (int(t) + 9 * 3600) // 86400
    s = _DTS.get(d)
    if s is None:
        import datetime as _dt
        s = _dt.datetime.fromtimestamp(d * 86400, _dt.timezone.utc).strftime("%Y-%m-%d")
        _DTS[d] = s
    return s


def et_day(t):
    return (t - ET) // 86400


def exact_p(obs, null):
    k = int((null >= obs).sum())
    return (k + 1) / (len(null) + 1), k


def bh_fdr(pv):
    m = len(pv)
    order = np.argsort(pv)
    q = np.empty(m)
    prev = 1.0
    for rank, idx in enumerate(order[::-1]):
        i = m - rank
        prev = min(prev, pv[idx] * m / i)
        q[idx] = prev
    return q


def tp_of(sig_arr, ev_arr):
    if not len(sig_arr) or not len(ev_arr):
        return 0
    lo = sig_arr + LEAD_LO
    hi = sig_arr + LEAD_HI
    return int((np.searchsorted(ev_arr, hi, "right") - np.searchsorted(ev_arr, lo, "left") > 0).sum())


def main():
    t0 = time.monotonic()
    c = pickle.load(open(CACHE, "rb"))
    syms = c["symbols"]
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True)
    kst_counts = {r[0]: r[1] for r in con.execute(
        "SELECT strftime('%Y-%m-%d', ts_utc,'unixepoch','+9 hours') d, COUNT(*) FROM candles_1m GROUP BY d") if r[0]}
    con.close()
    # 6차 eval6 실행 시점(2026-11-18 23:05 KST)의 DB 상태로 되돌린다: KST 11-19 버킷 제외
    days = [d for d in sorted(kst_counts) if d <= "2026-11-18"]
    cut = max(1, int(round(len(days) * 0.6)))
    h1, h2 = set(days[:cut]), set(days[cut:])
    print("KST days", days, "\nH1", sorted(h1), "\nH2", sorted(h2), flush=True)

    # ---- 신호(정규장)·사건(d60) 준비 ----
    sig = {r: {} for r in RULES}
    ev60 = {"H1": {}, "H2": {}}
    ev_all = {}
    for sym, d in syms.items():
        for r in RULES:
            s = [t for (t, sess, ed) in d["sig"][r] if sess == "reg"]
            if s:
                sig[r][sym] = np.array(sorted(s), dtype=np.int64)
        e60 = np.array(sorted(t for (t, sess, ed, d60, d15) in d["evA"] if d60), dtype=np.int64)
        ev_all[sym] = np.array(sorted(t for (t, sess, ed, d60, d15) in d["evA"]), dtype=np.int64)
        if len(e60):
            kd = np.array([kst_day(int(t)) for t in e60])
            for w, ds in (("H1", h1), ("H2", h2)):
                mask = np.isin(kd, np.array(sorted(ds)))
                if mask.any():
                    ev60[w][sym] = e60[mask]
    sym_days = {}
    for d, lst in c["day_stats"].items():
        for row in lst:
            sym_days.setdefault(row[0], set()).add(int(d))
    print("prepared %.1fs" % (time.monotonic() - t0), flush=True)

    # ---- (1) 6차 수치 재현 ----
    rep = {}
    for r in RULES:
        rep[r] = {}
        for w, ds in (("H1", h1), ("H2", h2)):
            dsarr = np.array(sorted(ds))
            n_sig = tp = rec = 0
            n_ev = sum(len(v) for v in ev60[w].values())
            for sym, arr in sig[r].items():
                s = arr[np.isin(np.array([kst_day(int(t)) for t in arr]), dsarr)]
                if not len(s):
                    continue
                n_sig += len(s)
                e = ev60[w].get(sym, np.array([], dtype=np.int64))
                tp += tp_of(s, e)
                if len(e):
                    lo = np.searchsorted(s, e - LEAD_HI, "left")
                    hi = np.searchsorted(s, e - LEAD_LO, "right")
                    rec += int((hi > lo).sum())
            nd = len(ds)
            rep[r][w] = dict(signals=n_sig, signals_per_kst_day=round(n_sig / nd, 1), tp=tp,
                             precision_pct=round(100.0 * tp / n_sig, 2) if n_sig else None,
                             n_ev_d60=n_ev, recall_pct=round(100.0 * rec / n_ev, 2) if n_ev else None,
                             fp_per_kst_day=round((n_sig - tp) / nd, 1))
    print("(1) 6차 재현:", json.dumps(rep, ensure_ascii=False), flush=True)

    # ---- (2)(3) 순열검정 ----
    rng = np.random.default_rng(20261119)
    res = {"reproduction_6th": rep,
           "windows": {"H1_kst_days": sorted(h1), "H2_kst_days": sorted(h2)},
           "NPERM": NPERM, "nulls": {}}
    fam = []
    for w, ds in (("H1", h1), ("H2", h2)):
        dsarr = np.array(sorted(ds))
        wdays_et = sorted({et_day(int(t)) for sym in sig["ACCEL"] for t in sig["ACCEL"][sym]
                           if kst_day(int(t)) in ds})
        for r in RULES:
            items = {}
            for sym, arr in sig[r].items():
                s = arr[np.isin(np.array([kst_day(int(t)) for t in arr]), dsarr)]
                if len(s):
                    items[sym] = s
            n_sig = int(sum(len(v) for v in items.values()))
            if not n_sig:
                continue
            obs = sum(tp_of(v, ev60[w].get(sym, np.array([], dtype=np.int64))) for sym, v in items.items())
            obs_rate = obs / n_sig

            # --- L6: 6차 설계 그대로 ---
            null_l6 = np.zeros(NPERM, dtype=np.int64)
            for sym, arr in items.items():
                e = ev60[w].get(sym)
                if e is None or not len(e):
                    continue
                off = rng.integers(900, 86400 * 3, size=(len(arr), NPERM))
                lo = arr[:, None] + LEAD_LO + off
                hi = arr[:, None] + LEAD_HI + off
                null_l6 += (np.searchsorted(e, hi, "right") > np.searchsorted(e, lo, "left")).sum(axis=0)
            p_l6, k_l6 = exact_p(obs_rate, null_l6 / n_sig)

            # 6차 shift 유효성 실측
            tt = np.concatenate([v for v in items.values()])
            off = rng.integers(900, 86400 * 3, size=(len(tt), 400))
            ets = (tt[:, None] + off - ET) % 86400
            in_sess = float(((ets >= 4 * 3600) & (ets < 20 * 3600)).mean())
            in_reg = float(((ets >= 9 * 3600 + 1800) & (ets < 16 * 3600)).mean())
            sample = (tt[:60, None] + off[:60, :40]).ravel()
            in_days = float(np.isin(np.array([kst_day(int(x)) for x in sample]), dsarr).mean())

            # --- B: 종목 내, 같은 시각·다른 ET 거래일 ---
            null_b = np.zeros(NPERM, dtype=np.int64)
            valid_b = np.zeros(NPERM, dtype=np.int64)
            for sym, arr in items.items():
                e = ev60[w].get(sym)
                if e is None or not len(e):
                    continue
                sdays = sym_days.get(sym, set())
                for t in arr:
                    tgt = [d for d in wdays_et if d in sdays and d != et_day(int(t))]
                    if not tgt:
                        continue
                    pick = rng.choice(np.array(tgt), size=NPERM)
                    dd = (pick - et_day(int(t))) * 86400
                    lo = int(t) + LEAD_LO + dd
                    hi = int(t) + LEAD_HI + dd
                    null_b += (np.searchsorted(e, hi, "right") > np.searchsorted(e, lo, "left"))
                    valid_b += 1
            null_b_rate = null_b / np.maximum(valid_b, 1)
            p_b, k_b = exact_p(obs_rate, null_b_rate)

            # --- A: 시장일 블록 shift (창 안 KST 날짜 → 다른 날짜, 전 종목 동일) ---
            dl = sorted(ds)
            kd_idx = {d: i for i, d in enumerate(sorted(days))}
            shift_of = lambda d1, d2: (kd_idx[d2] - kd_idx[d1]) * 86400
            M = np.zeros((len(dl), len(dl)))
            V = np.zeros((len(dl), len(dl)))
            for i, d in enumerate(dl):
                for j, d2 in enumerate(dl):
                    if i == j:
                        continue
                    delta = shift_of(d, d2)
                    tot = 0
                    for sym, arr in items.items():
                        s_ = arr[np.array([kst_day(int(t)) for t in arr]) == d]
                        if not len(s_):
                            continue
                        ok = np.array([(et_day(int(t)) + delta // 86400) in sym_days.get(sym, ()) for t in s_])
                        V[i, j] += int(ok.sum())
                        e = ev60[w].get(sym)
                        if e is None or not len(e):
                            continue
                        lo = s_ + LEAD_LO + delta
                        hi = s_ + LEAD_HI + delta
                        hh = np.searchsorted(e, hi, "right") > np.searchsorted(e, lo, "left")
                        tot += int((hh & ok).sum())
                    M[i, j] = tot
            null_a = np.zeros(NPERM, dtype=np.int64)
            valid_a = np.zeros(NPERM, dtype=np.int64)
            base = np.arange(len(dl))
            for p_ in range(NPERM):
                perm = rng.permutation(len(dl))
                while np.any(perm == base):
                    perm = rng.permutation(len(dl))
                null_a[p_] = sum(M[i, perm[i]] for i in range(len(dl)))
                valid_a[p_] = sum(V[i, perm[i]] for i in range(len(dl)))
            null_a_rate = null_a / np.maximum(valid_a, 1)
            p_a, k_a = exact_p(obs_rate, null_a_rate)

            cell = dict(signals=n_sig, tp=obs, precision_pct=round(100 * obs_rate, 2),
                        null6_shift_sess_share=round(in_sess, 3), null6_shift_reg_share=round(in_reg, 3),
                        null6_shift_day_share=round(in_days, 3),
                        null6_tp_mean=round(float(null_l6.mean() / n_sig), 3),
                        null6_tp_p95=round(float(np.percentile(null_l6 / n_sig, 95)), 3),
                        lift_vs_null6=round(obs_rate / max(null_l6.mean() / n_sig, 1e-9), 2),
                        p_l6=round(p_l6, 6), p_l6_exceed=k_l6,
                        nullB_tp_mean=round(float(null_b_rate.mean()), 3),
                        p_B=round(p_b, 6), p_B_exceed=k_b,
                        nullA_tp_mean=round(float(null_a_rate.mean()), 3),
                        p_A=round(p_a, 6), p_A_exceed=k_a,
                        nullA_valid_frac=round(float(valid_a.mean() / n_sig), 3))
            res["nulls"]["%s_%s" % (r, w)] = cell
            fam.append(("%s_%s" % (r, w), p_b))
            print(r, w, json.dumps(cell, ensure_ascii=False), flush=True)

    keys = [f[0] for f in fam]
    pv = np.array([f[1] for f in fam])
    q = bh_fdr(pv)
    res["multiplicity"] = {"family_size": len(fam),
                           "tests": {k: dict(p=round(float(p), 6), bh_q=round(float(qq), 6),
                                             bonferroni=round(min(1.0, float(p) * len(fam)), 6))
                                     for k, p, qq in zip(keys, pv, q)}}
    res["elapsed_s"] = round(time.monotonic() - t0, 1)
    (OUT / "stage_b.json").write_text(json.dumps(res, ensure_ascii=False, indent=1), encoding="utf-8")
    print("done %.1fs" % res["elapsed_s"], flush=True)
    print(json.dumps(res["multiplicity"], ensure_ascii=False, indent=1), flush=True)


if __name__ == "__main__":
    main()
