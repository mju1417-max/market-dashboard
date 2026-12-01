#!/usr/bin/env python3
"""3차 재검증 A·C — 한국 쌍끌이 일별 포트폴리오의 '날짜 경계' 규명과 통계 재계산 (읽기 전용)

- s3_krsup_daily.py 와 동일한 거래·포트폴리오 정의를 그대로 재현하되, 일별 시계열을 저장한다.
- 2026-04-01~04-15(IS) / 2026-04-16~ (OOS) 분리 누적, 월별표, NW/블록부트스트랩 비교.
"""
import json
import sys
from collections import defaultdict
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path("<WORKSPACE>/research")
sys.path.insert(0, str(ROOT))
import global_strategies_lab as L  # noqa: E402

OUT = ROOT / ".reval3_20261118"
SRC = ROOT / ".reval_20261118"
COST = 0.41


def nw_se(x, lag):
    x = np.asarray(x, float)
    n = len(x)
    xc = x - x.mean()
    g0 = (xc @ xc) / n
    s = g0
    for l in range(1, lag + 1):
        gl = (xc[l:] @ xc[:-l]) / n
        s += 2 * (1 - l / (lag + 1)) * gl
    return float(np.sqrt(max(s, 1e-18) / n))


def andrews_lag(x):
    """Andrews(1991) AR(1) plug-in bandwidth, 4*(n/100)^(2/9) scaling."""
    x = np.asarray(x, float)
    n = len(x)
    xc = x - x.mean()
    rho = float((xc[1:] @ xc[:-1]) / (xc @ xc)) if n > 2 else 0.0
    rho = max(min(rho, 0.97), -0.97)
    a = 0.97
    denom = (1 - rho) ** 2 * (1 + rho) ** 2
    g = 1.1447 * ((a * (1 - rho) ** 2) / denom if denom > 0 else 0) ** (2 / 3)
    # Andrews 1991: bandwidth from AR(1) with alpha=0.97
    alpha = 4 * rho ** 2 / ((1 - rho) ** 2 * (1 + rho) ** 2)
    q = 1.1447 * (alpha * n) ** (1 / 3)
    return int(max(0, min(n - 2, np.floor(q))))


def block_boot(x, block=10, iters=20000, seed=11, circular=False):
    x = np.asarray(x, float)
    n = len(x)
    rng = np.random.default_rng(seed)
    nb = int(np.ceil(n / block))
    means = np.empty(iters)
    for k in range(iters):
        if circular:
            st = rng.integers(0, n, nb)
            idx = (st[:, None] + np.arange(block)[None, :]) % n
        else:
            st = rng.integers(0, max(1, n - block + 1), nb)
            idx = st[:, None] + np.arange(block)[None, :]
        idx = idx.ravel()[:n]
        means[k] = x[idx].mean()
    lo, hi = np.percentile(means, [2.5, 97.5])
    return dict(block=block, iters=iters, boot_mean=float(means.mean() * 100),
                boot_se=float(means.std(ddof=1) * 100),
                ci=[float(lo * 100), float(hi * 100)],
                p_neg=float((means < 0).mean()), circular=bool(circular))


def iid_boot(x, iters=20000, seed=5):
    x = np.asarray(x, float)
    rng = np.random.default_rng(seed)
    m = rng.choice(x, size=(iters, len(x)), replace=True).mean(axis=1)
    lo, hi = np.percentile(m, [2.5, 97.5])
    return dict(boot_mean=float(m.mean() * 100), boot_se=float(m.std(ddof=1) * 100),
                ci=[float(lo * 100), float(hi * 100)])


def main():
    lab_json = json.loads((SRC / "krsup_lab_trades.json").read_text())
    split = lab_json["split_date"]
    syms, dates = L.load_kr_alpha()
    nd = len(dates)
    trades = lab_json["trades"]["KR_DUAL_STRONG"]

    mkt = defaultdict(list)
    for sym, s in syms.items():
        c, v, di = s["c"], s["v"], s["di"]
        dv20 = L.rmean(c * v, 20)
        r1 = np.r_[np.nan, c[1:] / np.maximum(c[:-1], 1e-12) - 1]
        for j in range(1, len(c)):
            if np.isfinite(dv20[j]) and dv20[j] >= L.LIQ["KRSUP"] and np.isfinite(r1[j]):
                mkt[int(di[j])].append(r1[j])
    mkt_ew = {k: float(np.mean(v)) for k, v in mkt.items()}

    day_sum = defaultdict(float); day_cost = defaultdict(float); day_w = defaultdict(float)
    n_hold = defaultdict(int)
    for t in trades:
        s = syms.get(t["sym"])
        if s is None:
            continue
        di, c, o, n = s["di"], s["c"], s["o"], len(s["c"])
        j0, jx = t["e_i"], t["x_i"]
        if j0 >= n:
            continue
        ep = o[j0]
        xp = ep * (1 + t["gross"] / 100)
        d0 = int(di[j0])
        day_sum[d0] += (c[j0] / ep - 1); day_w[d0] += 1
        day_cost[d0] += COST / 100
        prev = c[j0]
        for j in range(j0 + 1, jx + 1):
            if j >= n:
                break
            dd = int(di[j])
            r = (xp / prev - 1) if j == jx else (c[j] / prev - 1)
            if np.isfinite(r):
                day_sum[dd] += r; day_w[dd] += 1
            prev = c[j]
        for j in range(j0, min(jx, n - 1) + 1):
            n_hold[int(di[j])] += 1

    rows = []
    for i in range(nd):
        if day_w[i] == 0:
            continue
        r = day_sum[i] / day_w[i] - day_cost[i] / day_w[i]
        m = mkt_ew.get(i, np.nan)
        rows.append((dates[i], r, m, r - m, n_hold.get(i, 0)))
    p = pd.DataFrame(rows, columns=["d", "r", "m", "ex", "n_hold"])

    is_apr = p[(p.d >= "2026-04-01") & (p.d < split)]
    oos = p[p.d >= split]
    all_from_apr = p[p.d >= "2026-04-01"]

    def cum(df):
        return float(((1 + df.r).prod() - 1) * 100), float(((1 + df.m).prod() - 1) * 100)

    res = dict(split=split, ref_first=dates[0], ref_last=dates[-1], n_calendar=nd,
               n_rows=len(p),
               is_tail=dict(first=is_apr.d.iloc[0] if len(is_apr) else None,
                            last=is_apr.d.iloc[-1] if len(is_apr) else None, n=len(is_apr),
                            dates=list(is_apr.d)),
               oos=dict(first=oos.d.iloc[0], last=oos.d.iloc[-1], n=len(oos)),
               apr_all=dict(first=all_from_apr.d.iloc[0], last=all_from_apr.d.iloc[-1], n=len(all_from_apr),
                            cum=cum(all_from_apr)),
               oos_cum=cum(oos), is_tail_cum=cum(is_apr) if len(is_apr) else None,
               full_cum=cum(p))
    print("split", split, "rows", len(p), "OOS", len(oos), "IS-tail(4/1~4/15)", len(is_apr))
    print("OOS cum", res["oos_cum"], "155d cum", res["apr_all"]["cum"], "IS-tail cum", res["is_tail_cum"])

    # 월별: 4월 분리
    def monthly(df, tag):
        df = df.copy(); df["mon"] = df.d.str[:7]
        out = []
        for m, g in df.groupby("mon"):
            out.append(dict(period=m, days=len(g), ret=round(float(((1 + g.r).prod() - 1) * 100), 2),
                            mkt=round(float(((1 + g.m).prod() - 1) * 100), 2),
                            ex=round(float(((1 + g.r).prod() - 1) * 100 - ((1 + g.m).prod() - 1) * 100), 2)))
        return out

    res["monthly_full"] = monthly(p, "full")
    apr_split = []
    for lab, df in (("2026-04-01~04-15 (IS)", is_apr), ("2026-04-16~04-30 (OOS)", oos[oos.d < "2026-05-01"])):
        apr_split.append(dict(period=lab, days=len(df),
                              ret=round(float(((1 + df.r).prod() - 1) * 100), 2),
                              mkt=round(float(((1 + df.m).prod() - 1) * 100), 2)))
    res["april_split"] = apr_split

    # ── 통계: 순수 OOS 144일 초과수익
    x = oos.ex.to_numpy(float)
    xr = oos.r.to_numpy(float)
    res["oos_desc"] = dict(n=len(x), mean_ex=float(x.mean() * 100), sd_ex=float(x.std(ddof=1) * 100),
                           skew=float(pd.Series(x).skew()), kurt=float(pd.Series(x).kurt()),
                           min=float(x.min() * 100), max=float(x.max() * 100),
                           median=float(np.median(x) * 100), win=float((x > 0).mean() * 100),
                           mean_abs=float(xr.mean() * 100), sd_abs=float(xr.std(ddof=1) * 100))
    lag_a = andrews_lag(x)
    stats_tbl = {}
    for lag in (0, 5, 10, 20, lag_a):
        se = nw_se(x, lag)
        t = x.mean() / se
        stats_tbl[f"lag{lag}"] = dict(lag=int(lag), se=float(se * 100), t=float(t),
                                      ci95=[float((x.mean() - 1.96 * se) * 100), float((x.mean() + 1.96 * se) * 100)])
    # t분포(df=143)
    from math import sqrt
    try:
        from scipy import stats as st
        tcrit = float(st.t.ppf(0.975, len(x) - 1))
    except Exception:
        tcrit = 1.977
    se_iid = x.std(ddof=1) / sqrt(len(x))
    stats_tbl["iid_normal"] = dict(se=float(se_iid * 100), t=float(x.mean() / se_iid),
                                   ci95=[float((x.mean() - tcrit * se_iid) * 100), float((x.mean() + tcrit * se_iid) * 100)],
                                   tcrit=round(tcrit, 3))
    res["stats_nw"] = stats_tbl
    res["andrews_lag"] = int(lag_a)

    boots = {}
    for b in (5, 10, 20, 30):
        boots[f"fixed{b}"] = block_boot(x, block=b)
    boots["circular10"] = block_boot(x, block=10, circular=True)
    boots["iid"] = iid_boot(x)
    res["bootstrap"] = boots
    res["autocorr"] = {f"lag{k}": round(float(pd.Series(x).autocorr(k)), 4) for k in (1, 2, 3, 5, 10, 20)}

    # 영향력: 상위/하위 5일 제거 후
    order = np.argsort(x)
    res["influence"] = dict(
        drop_worst5=float(np.delete(x, order[:5]).mean() * 100),
        drop_best5=float(np.delete(x, order[-5:]).mean() * 100),
        drop_both5=float(np.delete(x, np.r_[order[:5], order[-5:]]).mean() * 100),
        worst5=[[oos.d.iloc[i], round(float(x[i] * 100), 2), int(oos.n_hold.iloc[i])] for i in order[:5]],
        best5=[[oos.d.iloc[i], round(float(x[i] * 100), 2), int(oos.n_hold.iloc[i])] for i in order[-5:]],
    )

    # 일별 시계열 저장
    p.round(6).to_json(OUT / "krsup_daily_rows.json", orient="records")
    res["daily_head"] = p.head(3).round(4).to_dict("records")
    (OUT / "a_krsup_daily.json").write_text(json.dumps(res, ensure_ascii=False, indent=1, default=str))
    print(json.dumps({k: res[k] for k in ("oos", "apr_all", "oos_cum", "is_tail_cum", "april_split")},
                     ensure_ascii=False, indent=1))
    print(json.dumps(res["stats_nw"], ensure_ascii=False, indent=1))
    print(json.dumps(res["bootstrap"], ensure_ascii=False, indent=1))
    print(json.dumps(res["influence"], ensure_ascii=False, indent=1))
    print("autocorr", res["autocorr"])


if __name__ == "__main__":
    main()
