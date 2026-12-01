#!/usr/bin/env python3
"""P123v2 — 레짐·유동성 **조건 게이트** + 수식 랭킹(2단계) 공용 모듈.

P119/P120 에서 OOS 를 통과한 스윙 규칙의 형태(단일·이중 피처 조건 ∧ 알파 상위 p%)
를 그대로 계승하되, **임계값은 개발구간(dev1)에서만 적합하고 dev2 로 확인**한다.
OOS 는 이 모듈에서 절대 보지 않는다(게이트 채점은 p123_selfevolve 가 담당).

구성
  pool()        조건 후보 풀(피처 × 개발분위 임계 × 방향)
  search()      dev1 스크린 → dev1·dev2 확인 → 시장별 필터 1개(+대안 2개)
  apply()       조건들을 행 인덱스에 적용해 마스크 반환
  thin_fast()   (종목, H시간 버킷) 안에서 첫 신호만 남기는 O(n log n) 중복 제거
  stats()       평균·n·일수·일블록 부트스트랩 CI·상위5일 제외

모든 연산은 봉 시점 정보만 쓴다. thin_fast 의 버킷은 시각의 함수라 미래를 보지 않는다.
"""
import numpy as np

H_DEFAULT = 72
MIN_DEV1 = 100
MIN_DEV2 = 60

# 조건 후보에 올리는 피처 — 다중 시간대·시장 맥락·레짐·유동성·상대강도
COND_FEATS = [
    "idx_r24", "idx_r120", "idx_dd20", "idx_ma60", "idx_ma20_60",
    "vol24", "atr24", "rng24", "vr6_24", "vr24_120", "volreg", "squeeze",
    "r1", "r6", "r12", "r24", "r72", "r4", "r48", "r120", "mtf_align", "accel",
    "d_liq20", "liq_z", "d_rs5", "rs24", "rs_slope",
    "hh24", "hh120", "c_ma24", "c_ma120", "pos24", "pos120", "trend_stack",
    "d_dd20", "d_hh60", "d_sq5_20", "upfrac24", "breadth24", "breadth_z", "tod_sin",
]
QS = (0.02, 0.05, 0.10, 0.25, 0.50, 0.75, 0.90, 0.95, 0.98)


def pool(F2, names, rows, qs=QS):
    """개발구간 rows 의 분위수로 만든 (feat, op, thr) 후보. rows 는 dev 행만."""
    ix = {k: i for i, k in enumerate(names)}
    out = []
    for f in COND_FEATS:
        j = ix.get(f)
        if j is None:
            continue
        v = F2[rows, j].astype(float)
        v = v[np.isfinite(v)]
        if len(v) < 1000:
            continue
        thr = np.unique(np.round(np.quantile(v, qs), 6))
        for t in thr:
            out.append((f, "<=", float(t)))
            out.append((f, ">=", float(t)))
    return out


def apply(F2, names, idx, conds):
    """행 인덱스 idx 에 조건들을 적용한 마스크(길이 len(idx))."""
    ix = {k: i for i, k in enumerate(names)}
    m = np.ones(len(idx), bool)
    for f, op, thr in conds:
        j = ix[f]
        v = F2[idx, j]
        if op == "<=":
            m &= (v <= thr)
        else:
            m &= (v >= thr)
    m &= np.isfinite(v) if len(conds) else m
    return m


def thin_fast(sym, ts, idx, H=H_DEFAULT):
    """같은 종목이 H시간 안에 여러 번 신호를 내면 첫 신호만 남긴다(원장 episodes 와 같은 취지).

    버킷 = ts // (H*3600) 이라 시각만의 함수 — 미래 정보를 쓰지 않는다.
    """
    if len(idx) == 0:
        return idx
    s = sym[idx].astype(np.int64)
    b = ts[idx] // (H * 3600)
    key = s * (1 << 22) + (b + (1 << 21))
    o = np.lexsort((ts[idx], key))
    k = key[o]
    first = np.r_[True, k[1:] != k[:-1]]
    return idx[o][first]


def boot_ci(net, days, n_boot=1000, alpha=0.05, seed=7):
    x = np.asarray(net, float)
    ok = ~np.isnan(x)
    x, days = x[ok], np.asarray(days)[ok]
    if len(x) < 5:
        return np.nan, np.nan, np.nan
    u, inv = np.unique(days, return_inverse=True)
    sums = np.bincount(inv, weights=x)
    cnts = np.bincount(inv).astype(float)
    rng = np.random.default_rng(seed)
    m = len(u)
    means = np.empty(n_boot)
    for b in range(n_boot):
        s = rng.integers(0, m, m)
        c = cnts[s].sum()
        means[b] = sums[s].sum() / c if c else np.nan
    lo, hi = np.nanpercentile(means, [100 * alpha / 2, 100 * (1 - alpha / 2)])
    return float(np.mean(x)), float(lo), float(hi)


def stats(net, day, n_boot=1000):
    x = np.asarray(net, float)
    ok = ~np.isnan(x)
    x, day = x[ok], np.asarray(day)[ok]
    if len(x) < 5:
        return dict(n=int(len(x)))
    mean, lo, hi = boot_ci(x, day, n_boot=n_boot)
    u, inv = np.unique(day, return_inverse=True)
    contrib = np.bincount(inv, weights=x)
    drop = set(np.argsort(contrib)[-5:].tolist()) if len(u) > 5 else set()
    keep = ~np.isin(inv, list(drop))
    return dict(n=int(len(x)), mean=float(mean), ci_lo=lo, ci_hi=hi,
                win=float((x > 0).mean()), days=int(len(u)),
                ex5=float(np.mean(x[keep])) if keep.sum() else None,
                pf=float(x[x > 0].sum() / max(-x[x < 0].sum(), 1e-9)))


def _eval(F2, names, sym, ts, pay, cost, day, idx, conds, H=H_DEFAULT, n_boot=0):
    m = apply(F2, names, idx, conds)
    sel = thin_fast(sym, ts, idx[m], H)
    if len(sel) < 10:
        return dict(n=int(len(sel)), mean=None, days=0, ex5=None)
    net = pay[sel] - cost
    ok = np.isfinite(net)
    sel, net = sel[ok], net[ok]
    if n_boot:
        s = stats(net, day[sel], n_boot=n_boot)
    else:
        s = dict(n=int(len(net)), mean=float(np.mean(net)), win=float((net > 0).mean()),
                 days=int(len(np.unique(day[sel]))))
    s["sec"] = None
    return s


def search(F2, names, sym, ts, pay, cost, day, dev1, dev2, H=H_DEFAULT,
           min_dev1=MIN_DEV1, min_dev2=MIN_DEV2, top_single=10, max_pairs=60, log=False, step=2):
    """개발구간만으로 조건 필터를 찾는다. 반환: dict(best=[...], singles=[...], pairs=[...]).

    단계
      1) dev1 스크린(중복제거 전 원행 평균) → 상위 후보
      2) dev1 중복제거(thinned) 평가 → 단일 조건 상위 top_single
      3) 단일 상위끼리 AND 조합 → dev1 평가
      4) 1·2위 후보를 dev2 로 확인(평균>0, n 충분)
    """
    i1 = np.flatnonzero(dev1)
    i2 = np.flatnonzero(dev2)
    cand = pool(F2, names, i1)
    # 1) 원행 평균 스크린 (중복제거 없이, 절반 표본) — 방향·크기 거르기
    isub = i1[::max(1, step)] if step > 1 else i1
    raw = []
    net_all = pay[isub] - cost
    ok_all = np.isfinite(net_all)
    for f, op, thr in cand:
        m = apply(F2, names, isub, [(f, op, thr)]) & ok_all
        n = int(m.sum())
        if n < 1500:
            continue
        raw.append((float(np.mean(net_all[m])), n, (f, op, thr)))
    raw.sort(key=lambda x: -x[0])
    raw = raw[:80]
    # 2) 중복제거(thinned) dev1 평가
    singles = []
    for mu, n, c in raw:
        s = _eval(F2, names, sym, ts, pay, cost, day, i1, [c], H)
        if s["n"] >= min_dev1 and (s["mean"] or -1) > 0:
            singles.append(dict(conds=[c], dev1=s, raw_mean=mu))
    singles.sort(key=lambda x: -(x["dev1"]["mean"]))
    top = singles[:top_single]
    # 3) AND 조합
    pairs = []
    for a in range(len(top)):
        for b in range(a + 1, len(top)):
            c1, c2 = top[a]["conds"][0], top[b]["conds"][0]
            if c1[0] == c2[0]:
                continue
            cs = [c1, c2]
            s = _eval(F2, names, sym, ts, pay, cost, day, i1, cs, H)
            if s["n"] >= min_dev1 and (s["mean"] or -1) > 0:
                pairs.append(dict(conds=cs, dev1=s))
    pairs.sort(key=lambda x: -(x["dev1"]["mean"]))
    # 4) dev2 확인 — 단일·조합 상위를 모두 확인하고 min(dev1,dev2) 로 정렬
    checked = []
    for row in (pairs[:max_pairs // 2] + top[:min(12, len(top))]):
        s2 = _eval(F2, names, sym, ts, pay, cost, day, i2, row["conds"], H)
        row = dict(row, dev2=s2)
        if s2["n"] >= min_dev2 and (s2["mean"] or -1) > 0:
            row["score"] = float(min(row["dev1"]["mean"], s2["mean"]))
            checked.append(row)
    checked.sort(key=lambda x: -x["score"])
    out = dict(best=checked[:3], n_checked=len(checked), n_pool=len(cand), n_singles=len(singles),
               n_pairs=len(pairs))
    if log:
        for r in checked[:5]:
            print(f"  {r['conds']} dev1 n={r['dev1']['n']} mu={r['dev1']['mean']:.4f} "
                  f"dev2 n={r['dev2']['n']} mu={r['dev2']['mean']:.4f}")
    return out


def cond_str(conds):
    return " & ".join(f"{f}{op}{thr:.6g}" for f, op, thr in conds)


def parse_cond_str(s):
    out = []
    for part in s.split("&"):
        part = part.strip()
        if not part:
            continue
        for op in ("<=", ">="):
            if op in part:
                f, v = part.split(op)
                out.append((f.strip(), op, float(v)))
                break
    return out
