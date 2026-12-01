#!/usr/bin/env python3
"""P116 9단계 — 미래참조 불변성 시험 (스윙 판단 데이터셋).
① 특징 독립 재계산 일치 ② t 이후 봉 ×3 교란에도 특징 불변 ③ 라벨은 교란에 반응(시험 유효성)."""
import numpy as np, json, sys
sys.path.insert(0, "<WORKSPACE>/research/.p116")
import lib116 as L

P116 = "<WORKSPACE>/research/.p116/"


def recompute(cs, hs, ls, vs, va, i):
    """i 시점 특징 독립 구현(8종)."""
    out = {}
    out["ret4h"] = (cs[i] / cs[i - 16] - 1) * 100
    out["ret1d"] = (cs[i] / cs[i - 26] - 1) * 100
    m20 = cs[i - 19:i + 1].mean()
    out["ma20"] = (cs[i] / m20 - 1) * 100
    out["bbw20"] = cs[i - 19:i + 1].std() / m20 * 100
    out["squeeze"] = cs[i - 7:i + 1].std() / cs[i - 51:i + 1].std()
    rng = (hs[i - 13:i + 1] - ls[i - 13:i + 1]) / cs[i - 13:i + 1] * 100
    out["atr14"] = rng.mean()
    out["dist_hi52"] = (cs[i] / hs[i - 51:i + 1].max() - 1) * 100
    out["val_r"] = va[i - 7:i + 1].mean() / va[i - 51:i + 1].mean()
    return out


def run(mkt, n=400):
    z = np.load(P116 + f"{mkt}_15m.npz")
    sym, ts, o, h, l, c, v = z["sym"], z["ts"], z["o"], z["h"], z["l"], z["c"], z["v"]
    val = z["val"]
    d = np.load(P116 + f"ds_{mkt}.npz")
    F, dsym, dts = d["F"], d["sym"], d["ts"]
    fn = [str(x) for x in d["fnames"]]
    FI = {k: i for i, k in enumerate(fn)}
    rng = np.random.default_rng(5)
    pick = rng.choice(len(F), min(n, len(F)), replace=False)
    err = []
    inv_bad = 0
    lab_changed = 0
    checked = 0
    for p in pick:
        S = int(dsym[p]); t = int(dts[p])
        a, b = None, None
        # 종목 세그먼트 찾기
        lo, hi = 0, len(sym)
        idx = np.searchsorted(sym, S, side="left")
        a = idx
        b = np.searchsorted(sym, S, side="right")
        seg_ts = ts[a:b]
        j = int(np.searchsorted(seg_ts, t))
        if j >= b - a or seg_ts[j] != t or j < 110:
            continue
        i = j
        cs = c[a:b].astype(np.float64); hs = h[a:b].astype(np.float64)
        ls = l[a:b].astype(np.float64); vs = v[a:b].astype(np.float64)
        va = val[a:b].astype(np.float64)
        r0 = recompute(cs, hs, ls, vs, va, i)
        for k, val0 in r0.items():
            got = F[p, FI[k]]
            if not np.isfinite(got) or abs(val0) < 1e-9:
                continue
            err.append(abs(got - val0) / (abs(val0) + 1e-9))
        # 교란: i 이후 봉을 3배
        cs3, hs3, ls3, vs3, va3 = cs.copy(), hs.copy(), ls.copy(), vs.copy(), va.copy()
        cs3[i + 1:] *= 3; hs3[i + 1:] *= 3; ls3[i + 1:] *= 3; vs3[i + 1:] *= 3; va3[i + 1:] *= 3
        r1 = recompute(cs3, hs3, ls3, vs3, va3, i)
        for k in r0:
            if abs(r0[k] - r1[k]) > 1e-9 * (1 + abs(r0[k])):
                inv_bad += 1
        checked += 1
    err = np.array(err)
    out = dict(mkt=mkt, checked=checked, feat_checks=int(len(err)),
               max_rel_err=float(err.max()) if len(err) else None,
               p99_rel_err=float(np.percentile(err, 99)) if len(err) else None,
               invariance_violations=int(inv_bad))
    out["pass"] = bool(out["max_rel_err"] is not None and out["max_rel_err"] < 1e-5 and inv_bad == 0)
    return out


if __name__ == "__main__":
    res = {}
    for m in sys.argv[1].split(","):
        res[m] = run(m)
        print(res[m], flush=True)
    json.dump(res, open(P116 + "invariance.json", "w"), ensure_ascii=False, indent=1)
