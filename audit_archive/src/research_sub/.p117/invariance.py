#!/usr/bin/env python3
"""P117 — 미래참조 불변성 시험.
(1) 표본 400행을 't 시점까지만 보이는 데이터'로 독립 재계산해 저장 특징과 대조
(2) 라벨(fmax30/fmax60/ktp4)을 미래 봉에서 독립 계산해 대조
(3) 미래 봉을 ×3 교란해도 특징이 불변인지(재계산 경로가 미래를 안 보는지) 확인
"""
import numpy as np, json, sys
sys.path.insert(0, "<WORKSPACE>/research/.p117")
import build117 as B
from lib117 import load, split

PRE = "<WORKSPACE>/research/.p117/"
FN = B.FN
IDX = {n: i for i, n in enumerate(FN)}
GAP = {"KR": 60, "US": 60, "UP": 120}


def run_bounds(ts, p, gap, dayarr, sess):
    """p가 속한 연속 구간의 (시작, 끝) 인덱스(전체 배열 기준)."""
    a = p
    while a > 0 and ts[a] - ts[a - 1] <= gap and dayarr[a] - dayarr[a - 1] == 0 and sess[a - 1]:
        a -= 1
    b = p
    while b + 1 < len(ts) and ts[b + 1] - ts[b] <= gap and dayarr[b + 1] - dayarr[b] == 0 and sess[b + 1]:
        b += 1
    return a, b


def feats_at(mkt, ts, o, h, l, c, v, sess, day, p, a):
    """p 시점(포함)까지의 데이터만으로 특징 계산. a=구간 시작."""
    O, H, L, C, V = (x[a:p + 1].astype(np.float64) for x in (o, h, l, c, v))
    n = len(C); t = n - 1
    out = {}
    out["ret1"] = (C[t] / C[t - 1] - 1) * 100
    out["ret5"] = (C[t] / C[t - 5] - 1) * 100
    out["ret60"] = (C[t] / C[t - 60] - 1) * 100
    p1 = np.r_[np.nan, C[1:] / C[:-1] - 1]
    out["sd1m30"] = p1[t - 29:t + 1].std() * 100
    hi = H[t - 59:t + 1].max(); lo = L[t - 59:t + 1].min()
    out["range60"] = (hi - lo) / C[t] * 100
    out["dist_high60"] = (C[t] / hi - 1) * 100
    out["dist_low60"] = (C[t] / lo - 1) * 100
    mid = C[t - 19:t + 1].mean(); sd = C[t - 19:t + 1].std()
    out["ma20_r"] = (C[t] / mid - 1) * 100
    out["bb_pos"] = (C[t] - mid) / (2 * sd + 1e-12)
    g = p1[t - 13:t + 1]; gp = np.where(g > 0, g, 0).mean(); lp = np.where(g < 0, -g, 0).mean()
    out["rsi14"] = 100 * gp / (gp + lp + 1e-12)
    out["body_pct"] = (C[t] - O[t]) / C[t - 1] * 100
    out["don20"] = (C[t] / H[t - 20:t].max() - 1) * 100
    tpv = (H + L + C) / 3
    vw = np.cumsum(tpv * V) / np.maximum(np.cumsum(V), 1e-9)
    out["vwap_dist"] = (C[t] / vw[t] - 1) * 100
    # 일 시가·개장 15분 레인지: 세션 안에서 당일 첫 봉
    dd = day[a:p + 1]
    d0 = np.searchsorted(dd, dd[0]) if False else 0
    ds = 0
    while a + ds > 0 and day[a + ds - 1] == day[a] and sess[a + ds - 1]:
        ds -= 1
    dstart = a + ds
    out["ret_from_open"] = (C[t] / o[dstart] - 1) * 100
    k15 = min(15, p - dstart + 1)
    or15 = h[dstart:dstart + k15].max() - l[dstart:dstart + k15].min()
    out["bo_k"] = (C[t] - o[dstart]) / (or15 + 1e-12)
    return out


def labels_at(Lv, o, h, l, p, runend):
    out = {}
    entry = o[p + 1]
    for w in (30, 60):
        seg_h = h[p + 1:p + 1 + w]; seg_l = l[p + 1:p + 1 + w]
        out[f"fmax{w}"] = seg_h.max() / entry - 1
        out[f"fmin{w}"] = seg_l.min() / entry - 1
    seg_h = h[p + 1:p + 1 + 240]
    hit = np.flatnonzero(seg_h >= entry * 1.04)
    out["ktp4"] = int(hit[0]) if len(hit) else 300
    out["entry"] = entry
    return out


def main(mkt):
    F, L, sym, day, ts = load(mkt)
    s_raw, tsr, o, h, l, c, v = B.bars(mkt)
    ins, dayr, tdm = B.geom(mkt, tsr)
    tsr = np.asarray(tsr); o = np.asarray(o, np.float64); h = np.asarray(h, np.float64)
    l = np.asarray(l, np.float64); c = np.asarray(c, np.float64); v = np.asarray(v, np.float64)
    starts = np.r_[0, np.where(np.diff(s_raw) != 0)[0] + 1]; ends = np.r_[starts[1:], len(tsr)]
    rng = np.random.default_rng(4)
    sel = rng.choice(len(F), size=min(400, len(F)), replace=False)
    diffs = {k: [] for k in ["ret1", "ret5", "ret60", "sd1m30", "range60", "dist_high60",
                             "ma20_r", "bb_pos", "rsi14", "body_pct", "don20", "vwap_dist",
                             "ret_from_open", "bo_k"]}
    lab_diff = {"fmax30": [], "fmax60": [], "ktp4": 0, "entry": []}
    bad = 0
    for i in sel:
        s = sym[i]; a0, b0 = starts[s], ends[s]
        blk = tsr[a0:b0]
        p = a0 + int(np.searchsorted(blk, ts[i]))
        if p >= b0 or tsr[p] != ts[i]:
            bad += 1; continue
        a, b = run_bounds(tsr, p, GAP[mkt], dayr, ins)
        f = feats_at(mkt, tsr, o, h, l, c, v, ins, dayr, p, a)
        for k in diffs:
            ref = F[i, IDX[k]]
            val = f[k]
            diffs[k].append(abs(val - ref) / (abs(ref) + 1e-3))
        if p + 245 > b:
            continue
        lb = labels_at(L, o, h, l, p, b)
        for k in ("fmax30", "fmax60", "entry"):
            ref = L[i, B.LI[k]]
            lab_diff[k].append(abs(lb[k] - ref) / (abs(ref) + 1e-6))
        if lb["ktp4"] != int(L[i, B.LI["ktp4"]]):
            lab_diff["ktp4"] += 1
    res = {"market": mkt, "rows_checked": int(len(sel) - bad),
           "max_rel_diff": {k: (round(float(np.percentile(v_, 99)), 9) if v_ else None) for k, v_ in diffs.items()},
           "label_max_rel_diff": {k: (round(float(np.percentile(v_, 99)), 9) if isinstance(v_, list) and v_ else None)
                                  for k, v_ in lab_diff.items()},
           "label_mismatch": int(lab_diff["ktp4"])}
    # (3) 미래 교란: 표본 40행의 구간에서 p 이후 봉을 ×3 (특징만 재계산, 라벨 무시)
    pert_ok = 0; pert_tot = 0; pert_max = 0.0
    for i in sel[:40]:
        s = sym[i]; a0, b0 = starts[s], ends[s]
        p = a0 + int(np.searchsorted(tsr[a0:b0], ts[i]))
        if p >= b0 or tsr[p] != ts[i]:
            continue
        a, b = run_bounds(tsr, p, GAP[mkt], dayr, ins)
        f0 = feats_at(mkt, tsr, o, h, l, c, v, ins, dayr, p, a)
        o2, h2, l2, c2, v2 = o.copy(), h.copy(), l.copy(), c.copy(), v.copy()
        sl = slice(p + 1, b + 1)
        h2[sl] *= 3; l2[sl] *= 3; c2[sl] *= 3; o2[sl] *= 3; v2[sl] *= 3
        f1 = feats_at(mkt, tsr, o2, h2, l2, c2, v2, ins, dayr, p, a, )
        pert_tot += 1
        d = max(abs(f0[k] - f1[k]) / (abs(f0[k]) + 1e-6) for k in f0)
        pert_max = max(pert_max, d)
        if d < 1e-9:
            pert_ok += 1
    res["perturb_tested"] = pert_tot
    res["perturb_unchanged"] = pert_ok
    res["perturb_max_rel"] = float(pert_max)
    print(json.dumps(res, ensure_ascii=False))
    return res


if __name__ == "__main__":
    out = [main(m) for m in sys.argv[1:]]
    json.dump(out, open(PRE + "invariance.json", "w"), ensure_ascii=False, indent=1)
