#!/usr/bin/env python3
"""7차 미국 독립 연구 — Stage D: ET 세션일 순열검정 (5,000회) + 세션별 + 신뢰구간."""
import json
import pickle
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import numpy as np

OUT = Path(__file__).resolve().parent
CACHE = OUT / "cache.pkl"
ET = 5 * 3600
LEAD_LO, LEAD_HI = 900, 3600
RULES = ("ACCEL", "GEN16", "S3", "VOL3X")
NPERM = 5000
D = lambda d: datetime.fromtimestamp(d * 86400, timezone.utc).strftime("%Y-%m-%d")


def exact_p(obs, null):
    k = int((null >= obs).sum())
    return round((k + 1) / (len(null) + 1), 6), k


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


def main():
    t0 = time.monotonic()
    c = pickle.load(open(CACHE, "rb"))
    syms = c["symbols"]
    evA = {s: np.array(sorted(t for (t, ss, ed, d60, d15) in d["evA"] if d60), dtype=np.int64) for s, d in syms.items()}
    evB = {s: np.array(sorted(t for (t, ss, ed) in d["evB"]), dtype=np.int64) for s, d in syms.items()}
    sig = {}
    for r in RULES:
        sig[r] = {}
        for s, d in syms.items():
            a = sorted((int(t), ss, int(ed)) for (t, ss, ed) in d["sig"][r])
            if a:
                sig[r][s] = a
    days_all = sorted({int(d) for d in c["day_stats"]})
    W1 = [d for d in days_all if D(d) in ("2026-11-11", "2026-11-12", "2026-11-13")]
    W2 = [d for d in days_all if D(d) in ("2026-11-16", "2026-11-17")]
    W12 = W1 + W2
    sym_days = {}
    for d, lst in c["day_stats"].items():
        for row in lst:
            if row[1] > 20:
                sym_days.setdefault(row[0], set()).add(int(d))
    rng = np.random.default_rng(7771)
    res = {"NPERM": NPERM, "tests": {}, "session_tests": {}}

    def run_test(rule, days, evbook, sess=None):
        ds_set = set(days)
        per_sym = {}
        for s, lst in sig[rule].items():
            sel = [(t, ss, ed) for (t, ss, ed) in lst if ed in ds_set and (sess is None or ss == sess)]
            if not sel:
                continue
            per_sym[s] = sel
        n = sum(len(v) for v in per_sym.values())
        if not n:
            return None
        # 관측 TP
        obs = 0
        for s, sel in per_sym.items():
            ev = evbook.get(s, np.array([], dtype=np.int64))
            for t, ss, ed in sel:
                a = np.searchsorted(ev, t + LEAD_LO, "left")
                b = np.searchsorted(ev, t + LEAD_HI, "right")
                obs += int(b > a)
        obs_rate = obs / n
        # 후보 이동일별 적중 미리 계산 (design B: 신호별)
        cand_idx, hit_tab, valid_tab = [], [], []
        for s, sel in per_sym.items():
            ev = evbook.get(s, np.array([], dtype=np.int64))
            for t, ss, ed in sel:
                tg = [d2 for d2 in days if d2 != ed and d2 in sym_days.get(s, ())]
                h = []
                for d2 in tg:
                    sh = (d2 - ed) * 86400
                    a = np.searchsorted(ev, t + LEAD_LO + sh, "left")
                    b = np.searchsorted(ev, t + LEAD_HI + sh, "right")
                    h.append(int(b > a))
                if h:
                    cand_idx.append(len(tg))
                    hit_tab.append(h)
                    valid_tab.append(1)
        # design B
        null_b = np.zeros(NPERM)
        valid_b = np.zeros(NPERM)
        if hit_tab:
            lens = np.array(cand_idx)
            maxl = lens.max()
            H = np.zeros((len(hit_tab), maxl), dtype=np.int64)
            for i, h in enumerate(hit_tab):
                H[i, :len(h)] = h
            pick = (rng.random((len(hit_tab), NPERM)) * lens[:, None]).astype(np.int64)
            hits = np.take_along_axis(H, pick, axis=1).sum(axis=0)
            null_b = hits
            valid_b = np.full(NPERM, len(hit_tab))
        null_b_rate = null_b / np.maximum(valid_b, 1)
        p_b, k_b = exact_p(obs_rate, null_b_rate)
        # design A: 시장일 블록 (같은 날 모든 종목 동일 이동)
        dl = sorted(days)
        M = np.zeros((len(dl), len(dl)))
        V = np.zeros((len(dl), len(dl)))
        for i, d in enumerate(dl):
            for j, d2 in enumerate(dl):
                if i == j:
                    continue
                sh = (d2 - d) * 86400
                tot = v = 0
                for s, sel in per_sym.items():
                    ss_ = [(t, ss, ed) for (t, ss, ed) in sel if ed == d]
                    if not ss_:
                        continue
                    if d2 not in sym_days.get(s, ()):
                        continue
                    ev = evbook.get(s, np.array([], dtype=np.int64))
                    v += len(ss_)
                    if not len(ev):
                        continue
                    arr = np.array([t for t, _, _ in ss_], dtype=np.int64)
                    a = np.searchsorted(ev, arr + LEAD_LO + sh, "left")
                    b = np.searchsorted(ev, arr + LEAD_HI + sh, "right")
                    tot += int((b > a).sum())
                M[i, j] = tot
                V[i, j] = v
        null_a = np.zeros(NPERM)
        valid_a = np.zeros(NPERM)
        base = np.arange(len(dl))
        for p in range(NPERM):
            perm = rng.permutation(len(dl))
            while np.any(perm == base):
                perm = rng.permutation(len(dl))
            null_a[p] = sum(M[i, perm[i]] for i in range(len(dl)))
            valid_a[p] = sum(V[i, perm[i]] for i in range(len(dl)))
        na = null_a / np.maximum(valid_a, 1)
        p_a, k_a = exact_p(obs_rate, na)
        # 종목 클러스터 부트스트랩 precision CI
        boots = []
        keys = list(per_sym)
        if len(keys) >= 10:
            counts = np.array([len(per_sym[k]) for k in keys])
            tps = np.array([sum(1 for t, ss, ed in per_sym[k]
                                if len(evbook.get(k, [])) and
                                int(np.searchsorted(evbook[k], t + LEAD_HI, "right") >
                                    np.searchsorted(evbook[k], t + LEAD_LO, "left"))) for k in keys])
            for _ in range(2000):
                idx = rng.integers(0, len(keys), len(keys))
                csum = counts[idx].sum()
                boots.append(tps[idx].sum() / csum if csum else 0)
        return dict(signals=n, tp=obs, precision_pct=round(100 * obs_rate, 2),
                    obs_rate=round(obs_rate, 5),
                    ci95_pct=[round(100 * float(np.percentile(boots, 2.5)), 2),
                              round(100 * float(np.percentile(boots, 97.5)), 2)] if boots else None,
                    nullB_mean=round(float(null_b_rate.mean()), 5),
                    nullB_p95=round(float(np.percentile(null_b_rate, 95)), 5),
                    p_B=p_b, p_B_exceed=k_b,
                    lift_B=round(obs_rate / max(float(null_b_rate.mean()), 1e-9), 2),
                    nullA_mean=round(float(na.mean()), 5),
                    nullA_p95=round(float(np.percentile(na, 95)), 5),
                    p_A=p_a, p_A_exceed=k_a,
                    lift_A=round(obs_rate / max(float(na.mean()), 1e-9), 2),
                    valid_frac=round(float(np.maximum(valid_b, 1).mean() / n), 3))

    fam = []
    for defname, evbook in (("A", evA), ("B", evB)):
        for wname, days in (("W1", W1), ("W2", W2), ("W12", W12)):
            for r in RULES:
                v = run_test(r, days, evbook)
                if v is None:
                    continue
                res["tests"]["%s/%s/%s" % (defname, wname, r)] = v
                fam.append(("%s/%s/%s" % (defname, wname, r), v["p_B"]))
                print(defname, wname, r, json.dumps({k: v[k] for k in ("signals", "tp", "precision_pct", "nullB_mean", "p_B", "lift_B", "p_A")}), flush=True)
    keys = [f[0] for f in fam]
    pv = np.array([f[1] for f in fam])
    q = bh_fdr(pv)
    res["multiplicity"] = {"family": keys, "family_size": len(keys),
                           "bh_q": {k: round(float(x), 6) for k, x in zip(keys, q)},
                           "bonferroni": {k: round(min(1.0, float(p) * len(keys)), 6) for k, p in zip(keys, pv)}}

    # 세션별 (event B, W12)
    for r in ("ACCEL", "GEN16"):
        for sess in ("pre", "reg", "aft"):
            v = run_test(r, W12, evB, sess)
            if v:
                res["session_tests"]["%s/%s/B" % (r, sess)] = v
                print("sess", r, sess, json.dumps({k: v[k] for k in ("signals", "tp", "precision_pct", "nullB_mean", "p_B", "lift_B")}), flush=True)
            v2 = run_test(r, W12, evA, sess)
            if v2:
                res["session_tests"]["%s/%s/A" % (r, sess)] = v2
    res["elapsed_s"] = round(time.monotonic() - t0, 1)
    (OUT / "stage_d.json").write_text(json.dumps(res, ensure_ascii=False, indent=1), encoding="utf-8")
    print("done %.1fs" % res["elapsed_s"], flush=True)


if __name__ == "__main__":
    main()
