#!/usr/bin/env python3
"""P112 평가 라이브러리 — 청산 규격 재생, FIFO 선택, 일 블록 부트스트랩."""
import numpy as np, pandas as pd

D = np.load("<WORKSPACE>/research/.p112/dataset.npz", allow_pickle=True)
F = D["F"]; O = D["O"]; SYM = D["sym"]; TS = D["ts"]; DAY = D["day"]; TOD = D["tod"]
FN = list(D["fnames"]); ON = list(D["onames"])
OI = {n: i for i, n in enumerate(ON)}
DF = pd.DataFrame(F, columns=FN)
DF["sym"] = SYM; DF["ts"] = TS; DF["day"] = DAY; DF["tod"] = TOD

DEV_DAYS = ["2026-11-21", "2026-11-22", "2026-11-23", "2026-11-24"]
OOS_DAYS = ["2026-11-25", "2026-11-26", "2026-11-27", "2026-11-28", "2026-11-29"]


def exit_ret(O, tp=None, sl=None, trail=None, hold=60):
    """청산 규격별 총수익률(%, 비용 전). 보수적 동시터치 = 손절 우선."""
    kk = lambda v: f"{v/100:g}"
    idx_tp = O[:, OI[f"ktp{kk(tp)}"]] if tp else np.full(len(O), 9999)
    if sl:
        idx_risk = O[:, OI[f"ksl{kk(sl)}"]]
    else:
        idx_risk = np.full(len(O), 9999)
    if trail:
        key = f"ktr{kk(trail)}_{60 if hold <= 60 else 120}"
        k = O[:, OI[key]]
        x = O[:, OI[f"xtr{kk(trail)}_{60 if hold <= 60 else 120}"]]
        # 트레일은 hold 창 안에서만
        k = np.where(k < hold, k, 9999)
        use = k < idx_risk
        idx_risk = np.where(use, k, idx_risk)
        risk_ret = np.where(use, x * 100, -(sl or 0))
    else:
        risk_ret = np.full(len(O), -(sl or 0))
    kt = np.where(idx_tp < hold, idx_tp, 9999)
    kr = np.where(idx_risk < hold, idx_risk, 9999)
    tp_ret = (tp or 0)
    hold_ret = O[:, OI[{30: "ret30", 60: "ret60", 120: "ret120"}.get(hold, "ret60")]] * 100
    # 손절/트레일이 먼저(동시 포함) → 보수적
    out = np.where((kt < kr) & (kt < 9999), tp_ret,
                   np.where(kr < 9999, risk_ret, hold_ret))
    hold_bars = np.where((kt < kr) & (kt < 9999), kt,
                         np.where(kr < 9999, kr, hold))
    code = np.where((kt < kr) & (kt < 9999), "tp", np.where(kr < 9999, "sl", "time"))
    return out, hold_bars, code


def fifo_select(ts, sym, day, mask, budget=10, slots=3, hold=60, cooldown=1800):
    """일별 예산 + 동시 슬롯 + 종목 쿨다운. mask 순서대로(시간순) 수용."""
    idx = np.flatnonzero(mask)
    if len(idx) == 0:
        return idx
    order = idx[np.lexsort((ts[idx], day[idx]))]
    out = []
    per_day = {}
    busy = []  # (exit_ts)
    last = {}
    for i in order:
        d = day[i]
        if per_day.get(d, 0) >= budget:
            continue
        t = ts[i]
        busy = [b for b in busy if b > t]
        if len(busy) >= slots:
            continue
        key = sym[i]
        if t - last.get(key, -10**9) < cooldown:
            continue
        out.append(i)
        busy.append(t + hold * 60)
        last[key] = t
        per_day[d] = per_day.get(d, 0) + 1
    return np.array(out, dtype=np.int64)


def block_ci(day, vals, B=4000, seed=7, lo=2.5, hi=97.5):
    if len(vals) < 5:
        return None, None
    ud, inv = np.unique(day, return_inverse=True)
    if len(ud) < 3:
        return None, None
    sums = np.bincount(inv, weights=vals); cnts = np.bincount(inv)
    rng = np.random.default_rng(seed)
    m = np.empty(B)
    k = len(ud)
    for b in range(B):
        p = rng.integers(0, k, k)
        cc = cnts[p].sum()
        m[b] = sums[p].sum() / cc if cc else np.nan
    m = m[np.isfinite(m)]
    return float(np.percentile(m, lo)), float(np.percentile(m, hi))


def metrics(sel, net, day, gross=None, hold_bars=None, code=None):
    if len(sel) == 0:
        return dict(**{"n": 0})
    n = net[sel]; dd = day[sel]
    ud = np.unique(dd)
    daily = {str(d): float(n[dd == d].mean()) for d in ud}
    dvals = np.array([n[dd == d].sum() for d in ud])
    lo, hi = block_ci(dd, n)
    r = dict(n=int(len(sel)), mean_net=round(float(n.mean()), 4), median_net=round(float(np.median(n)), 4),
             win=round(float((n > 0).mean()), 4), n_days=int(len(ud)),
             n_pos_days=int((dvals > 0).sum()), days={k: round(v, 4) for k, v in daily.items()},
             ci_lo=None if lo is None else round(lo, 4), ci_hi=None if hi is None else round(hi, 4))
    if gross is not None:
        r["mean_gross"] = round(float(gross[sel].mean()), 4)
    if hold_bars is not None:
        r["mean_hold_bars"] = round(float(hold_bars[sel].mean()), 1)
    if code is not None:
        c = pd.Series(code[sel]).value_counts(normalize=True)
        r["codes"] = {k: round(float(v), 3) for k, v in c.items()}
    s = np.sort(n)
    if len(s) > 3:
        r["top3_excl_mean"] = round(float(s[:-3].mean()), 4)
    if len(s) > 5:
        r["top5_excl_mean"] = round(float(s[:-5].mean()), 4)
    if len(ud) > 1:
        r["best_day_excl_mean"] = round(float(np.delete(n, np.argmax([n[dd == d].mean() for d in ud])).mean()), 4) \
            if len(ud) > 1 else None
    return r
