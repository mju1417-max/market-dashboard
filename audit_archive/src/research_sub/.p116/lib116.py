#!/usr/bin/env python3
"""P116 — 3시장 중기·스윙(4h~48h) 공통 라이브러리.

원칙
 - 모든 원천 접근 mode=ro. 리샘플은 (종목, 시장일, bin) 그룹 집계.
 - 판단시각 t 종가 확정 → 진입 t+1 봉 시가. 특징은 t 이하 봉만.
 - 청산: TP/무손절/시간, 트레일. 같은 봉 TP·SL 동시 터치 시 손절 우선(보수).
"""
import numpy as np

# ---------------- 시장 정의 ----------------
MKT = {
    "UP": dict(bin_day="kst", sess=None, cost=0.40, cur="KRW"),
    "KR": dict(bin_day="kst", sess=(9 * 3600, 15 * 3600 + 1800), cost=0.40, cur="KRW"),
    "US": dict(bin_day="utc", sess=(14 * 3600 + 1800, 21 * 3600), cost=0.234, cur="USD"),
}


def day_tod(mkt, ts):
    """시장일(정수)과 하루 중 초."""
    if mkt == "US":
        return (ts // 86400).astype(np.int64), (ts % 86400).astype(np.int64)
    k = ts + 9 * 3600
    return (k // 86400).astype(np.int64), (k % 86400).astype(np.int64)


def in_session(mkt, tod):
    s = MKT[mkt]["sess"]
    if s is None:
        return np.ones(len(tod), bool)
    return (tod >= s[0]) & (tod < s[1])


def resample(mkt, sym, ts, o, h, l, c, v, binsec):
    """(sym,day,bin) 그룹 OHLCV. binsec=0 이면 일봉. 반환 dict of arrays."""
    day, tod = day_tod(mkt, ts)
    keep = in_session(mkt, tod)
    if not keep.all():
        sym, ts, o, h, l, c, v = sym[keep], ts[keep], o[keep], h[keep], l[keep], c[keep], v[keep]
        day, tod = day[keep], tod[keep]
    d0 = int(day.min())
    if binsec:
        binidx = (tod // binsec).astype(np.int64)
        key = sym.astype(np.int64) * (1 << 40) + (day - d0) * 2048 + binidx
    else:
        key = sym.astype(np.int64) * (1 << 20) + (day - d0)
    # key 는 (sym,ts) 정렬 상태에서 비감소
    starts = np.flatnonzero(np.r_[True, key[1:] != key[:-1]])
    ends = np.r_[starts[1:], len(key)]
    g = dict(
        sym=sym[starts].astype(np.int32),
        ts=ts[starts].astype(np.int64),
        day=day[starts].astype(np.int64),
        o=o[starts].astype(np.float32),
        c=c[ends - 1].astype(np.float32),
        h=np.maximum.reduceat(h, starts).astype(np.float32),
        l=np.minimum.reduceat(l, starts).astype(np.float32),
        v=np.add.reduceat(v.astype(np.float64), starts).astype(np.float32),
        nb=(ends - starts).astype(np.int16),
    )
    g["val"] = (g["c"].astype(np.float64) * g["v"]).astype(np.float32)
    g["tod"] = tod[starts].astype(np.int32)
    return g


def seg_bounds(sym):
    """종목 세그먼트 경계."""
    st = np.flatnonzero(np.r_[True, sym[1:] != sym[:-1]])
    en = np.r_[st[1:], len(sym)]
    return st, en


# ---------------- 청산 재생 ----------------
def simulate(entry, H, TP, trail=None, o=None, h=None, l=None, c=None, pathmask=None):
    """경로 재생. entry: 진입가(다음 봉 시가) 배열, H: 보유 봉 수.
    o/h/l/c: 각 봉의 값(판단봉 이후 봉). 모두 (n, H) 형태로 전달.
    반환 gross %, exit code(0 TP,1 trail,2 time), 봉수.
    """
    n = len(entry)
    tp_lvl = entry * (1 + TP / 100.0)
    out = np.full(n, np.nan)
    code = np.full(n, 2, np.int8)
    bars = np.full(n, H, np.int16)
    if trail is None:
        for k in range(H):
            hi = h[:, k]
            hit = (hi >= tp_lvl) & np.isnan(out)
            if hit.any():
                out[hit] = TP
                code[hit] = 0
                bars[hit] = k + 1
            if np.isnan(out).sum() == 0:
                break
        last = c[:, H - 1]
        rem = np.isnan(out)
        out[rem] = (last[rem] / entry[rem] - 1) * 100
        return out, code, bars
    # 트레일
    run = entry.copy()
    for k in range(H):
        hi = h[:, k]
        lo = l[:, k]
        op = o[:, k]
        alive = np.isnan(out)
        # 이전까지의 최고가로 트레일 기준 갱신 전에, 같은 봉에서 고점 후 하락 판정(보수: 봉 내 고점 인식)
        prior = run.copy()
        newrun = np.maximum(prior, hi)
        tp_hit = (hi >= tp_lvl) & alive
        # 손절선: 직전까지의 최고가 기준(같은 봉 고점을 먼저 인식하지 않음 = 보수적 아님) → prior 기준
        sl_lvl = prior * (1 - trail / 100.0)
        sl_hit = (lo <= sl_lvl) & alive & ~tp_hit
        # 갭하락 시 시가 체결
        fill = np.minimum(sl_lvl, op)
        if tp_hit.any():
            out[tp_hit] = TP
            code[tp_hit] = 0
            bars[tp_hit] = k + 1
        if sl_hit.any():
            out[sl_hit] = (fill[sl_hit] / entry[sl_hit] - 1) * 100
            code[sl_hit] = 1
            bars[sl_hit] = k + 1
        run = newrun
        if np.isnan(out).sum() == 0:
            break
    rem = np.isnan(out)
    out[rem] = (c[rem, H - 1] / entry[rem] - 1) * 100
    return out, code, bars


# ---------------- 통계 ----------------
def boot(vals, groups, B=2000, seed=11, lo=2.5, hi=97.5):
    if len(vals) < 8:
        return None, None
    u, inv = np.unique(groups, return_inverse=True)
    if len(u) < 3:
        return None, None
    s = np.bincount(inv, weights=vals)
    cnt = np.bincount(inv)
    rng = np.random.default_rng(seed)
    k = len(u)
    m = np.empty(B)
    for b in range(B):
        p = rng.integers(0, k, k)
        cc = cnt[p].sum()
        m[b] = s[p].sum() / cc if cc else np.nan
    m = m[np.isfinite(m)]
    return float(np.percentile(m, lo)), float(np.percentile(m, hi))


def summ(vals, day=None, ep=None, extra_boot=None):
    if len(vals) == 0:
        return {"n": 0}
    d = dict(n=int(len(vals)), mean=round(float(vals.mean()), 4), median=round(float(np.median(vals)), 4),
             win=round(float((vals > 0).mean()), 3), sd=round(float(vals.std()), 3))
    if day is not None:
        lo, hi = boot(vals, day)
        d["ci_day"] = [None if lo is None else round(lo, 4), None if hi is None else round(hi, 4)]
    if ep is not None:
        lo, hi = boot(vals, ep)
        d["ci_ep"] = [None if lo is None else round(lo, 4), None if hi is None else round(hi, 4)]
    s = np.sort(vals)
    if len(s) > 3:
        d["top3_excl"] = round(float(s[:-3].mean()), 4)
    if len(s) > 5:
        d["top5_excl"] = round(float(s[:-5].mean()), 4)
    if day is not None:
        ud = np.unique(day)
        if len(ud) > 2:
            dm = np.array([vals[day == u].mean() for u in ud])
            d["n_days"] = int(len(ud))
            d["pos_days"] = int((dm > 0).sum())
            d["day_means"] = {str(int(x)): round(float(v), 3) for x, v in zip(ud, dm)}
            if len(ud) > 5:
                worst = np.argsort(-dm)[:5]
                keep = np.ones(len(vals), bool)
                for k in worst:
                    keep &= day != ud[k]
                if keep.sum() > 3:
                    d["top5day_excl"] = round(float(vals[keep].mean()), 4)
    return d


def auc(x, y):
    ok = np.isfinite(x)
    x = x[ok]
    y = y[ok]
    n1 = int(y.sum())
    n0 = len(y) - n1
    if n1 < 10 or n0 < 10:
        return None
    order = np.argsort(x, kind="stable")
    r = np.empty(len(x))
    r[order] = np.arange(1, len(x) + 1)
    return float((r[y].sum() - n1 * (n1 + 1) / 2) / (n1 * n0))


def fifo(sym, day, ts, mask, hold_sec, budget=10, slots=3, cooldown=None, cap_per_day=400):
    """일 예산·슬롯·종목 쿨다운 FIFO. hold_sec=보유 초."""
    idx = np.flatnonzero(mask)
    if len(idx) == 0:
        return idx
    order = idx[np.lexsort((ts[idx], day[idx]))]
    out = []
    per = {}
    busy = []
    last = {}
    seen = {}
    if cooldown is None:
        cooldown = hold_sec
    for i in order:
        d = day[i]
        if seen.get(d, 0) >= cap_per_day:
            continue
        seen[d] = seen.get(d, 0) + 1
        if per.get(d, 0) >= budget:
            continue
        t = ts[i]
        busy = [b for b in busy if b > t]
        if len(busy) >= slots:
            continue
        k = sym[i]
        if t - last.get(k, -10**12) < cooldown:
            continue
        out.append(i)
        busy.append(t + hold_sec)
        last[k] = t
        per[d] = per.get(d, 0) + 1
    return np.array(out, dtype=np.int64)


def ep_ids(sym, ts, gap_sec):
    """같은 종목 gap_sec 내 판단 = 같은 에피소드(중복 베팅 제거)."""
    n = len(sym)
    ids = np.empty(n, np.int64)
    order = np.lexsort((ts, sym))
    prev_s = -1
    prev_t = -10**18
    cur = -1
    for i in order:
        if sym[i] != prev_s or ts[i] - prev_t > gap_sec:
            cur += 1
        ids[i] = cur
        prev_s = sym[i]
        prev_t = ts[i]
    return ids


def ep_pick(sym, ts, gap_sec, score):
    """에피소드당 1건(점수 최고)만. 반환 mask."""
    ids = ep_ids(sym, ts, gap_sec)
    m = np.zeros(len(sym), bool)
    # 점수 내림차순 정렬 후 에피소드 첫 등장 채택
    order = np.argsort(-np.nan_to_num(score, nan=-1e9), kind="stable")
    seen = set()
    for i in order:
        e = ids[i]
        if e in seen:
            continue
        seen.add(e)
        m[i] = True
    return m, ids
