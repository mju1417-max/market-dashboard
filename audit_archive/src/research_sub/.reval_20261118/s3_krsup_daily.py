#!/usr/bin/env python3
"""쟁점2·5 — 한국 쌍끌이 '일별 포트폴리오' 재구성 v2 (분할보정된 lab 배열 사용, 읽기 전용)

lab의 load_kr_alpha()가 돌려주는 보정된 OHLC 배열을 그대로 써서
- 겹치는 보유를 반영한 일별 동일가중 포트폴리오 수익률
- 같은 날 유동성 통과 전 종목 동일가중 일간수익률(벤치마크)
- 일별 초과수익 평균·Newey-West t·블록 부트스트랩 CI, 월별 표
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

OUT = ROOT / ".reval_20261118"
COST = 0.41


def stats(x, lag=10):
    x = np.asarray(x, float); x = x[np.isfinite(x)]
    n = len(x)
    if n < 5:
        return {}
    mu = x.mean(); sd = x.std(ddof=1)
    xc = x - mu
    g0 = (xc @ xc) / n
    s = g0
    for l in range(1, lag + 1):
        gl = (xc[l:] @ xc[:-l]) / n
        s += 2 * (1 - l / (lag + 1)) * gl
    se = np.sqrt(max(s, 1e-18) / n)
    return dict(n=int(n), mean_pct=round(float(mu * 100), 4), sd_pct=round(float(sd * 100), 3),
                t_nw=round(float(mu / se), 2), win=round(float((x > 0).mean() * 100), 1))


def boot(x, block=10, iters=4000, seed=3):
    x = np.asarray(x, float); x = x[np.isfinite(x)]; n = len(x)
    rng = np.random.default_rng(seed); out = np.empty(iters)
    nb = int(np.ceil(n / block))
    for k in range(iters):
        st = rng.integers(0, max(1, n - block), nb)
        idx = (st[:, None] + np.arange(block)[None, :]).ravel()[:n]
        out[k] = x[idx].mean()
    return [round(float(np.percentile(out, 2.5) * 100), 3), round(float(np.percentile(out, 97.5) * 100), 3)]


def main():
    lab_json = json.loads((OUT / "krsup_lab_trades.json").read_text())
    split = lab_json["split_date"]
    syms, dates = L.load_kr_alpha()
    nd = len(dates)
    trades = lab_json["trades"]["KR_DUAL_STRONG"]
    trades_mkt = lab_json["trades"]["KR_DUAL_STRONG_MKT"]

    # 일별 시장(유동성 통과 동일가중) 수익률
    mkt = defaultdict(list)
    dv_cache = {}
    for sym, s in syms.items():
        c, v, di = s["c"], s["v"], s["di"]
        dv20 = L.rmean(c * v, 20)
        r1 = np.r_[np.nan, c[1:] / np.maximum(c[:-1], 1e-12) - 1]
        dv_cache[sym] = (r1, dv20)
        for j in range(1, len(c)):
            if np.isfinite(dv20[j]) and dv20[j] >= L.LIQ["KRSUP"] and np.isfinite(r1[j]):
                mkt[int(di[j])].append(r1[j])
    mkt_ew = {k: float(np.mean(v)) for k, v in mkt.items()}
    # 극단값 점검
    allr = np.concatenate([v for v in mkt.values() if v])
    print("일별 시장 수익률 분포(%):", np.round(np.percentile(allr, [0.1, 1, 50, 99, 99.9]) * 100, 2))

    def portfolio(trades, label):
        day_sum = defaultdict(float); day_cost = defaultdict(float); day_w = defaultdict(float)
        n_hold = defaultdict(int)
        missing = 0
        for t in trades:
            s = syms.get(t["sym"])
            if s is None:
                missing += 1
                continue
            di = s["di"]; c = s["c"]; o = s["o"]; n = len(c)
            j0, jx = t["e_i"], t["x_i"]
            if j0 >= n:
                missing += 1
                continue
            ep = o[j0]
            xp = ep * (1 + t["gross"] / 100)
            d0 = int(di[j0])
            # 진입일 시가→종가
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
        oos = p["d"] >= split
        res = dict(label=label, days=int(len(p)), missing=missing,
                   pos_avg=round(float(p["n_hold"].mean()), 1), pos_max=int(p["n_hold"].max()),
                   full=stats(p["r"]), full_mkt=stats(p["m"]), ex_full=stats(p["ex"]),
                   oos=stats(p.loc[oos, "r"]), oos_mkt=stats(p.loc[oos, "m"]), ex_oos=stats(p.loc[oos, "ex"]),
                   ci_ex_full=boot(p["ex"].to_numpy()), ci_ex_oos=boot(p.loc[oos, "ex"].to_numpy()))
        p["mon"] = p["d"].str[:7]
        mon = p.groupby("mon").apply(lambda g: pd.Series(dict(
            ret=((1 + g["r"]).prod() - 1) * 100, mkt=((1 + g["m"]).prod() - 1) * 100, days=len(g))),
            include_groups=False)
        mon["ex"] = mon["ret"] - mon["mkt"]
        res["monthly"] = [(m, round(float(r["ret"]), 2), round(float(r["mkt"]), 2), round(float(r["ex"]), 2), int(r["days"]))
                          for m, r in mon.iterrows()]
        res["daily_tail"] = p.sort_values("r").head(5)[["d", "r", "n_hold"]].round(4).values.tolist()
        print(f"[{label}] 일수 {res['days']} 누락 {missing} 동시보유 평균 {res['pos_avg']} 최대 {res['pos_max']}")
        print(f"   일수익 full {res['full']} | OOS {res['oos']}")
        print(f"   초과 full {res['ex_full']} | OOS {res['ex_oos']} CI {res['ci_ex_full']} / {res['ci_ex_oos']}")
        return res

    out = dict(split=split, v1=portfolio(trades, "v1"), v2=portfolio(trades_mkt, "v2(레짐필터, 사후)"))
    (OUT / "krsup_daily_portfolio.json").write_text(json.dumps(out, ensure_ascii=False, indent=1))
    print("월별 v1:", json.dumps(out["v1"]["monthly"], ensure_ascii=False))


if __name__ == "__main__":
    main()
