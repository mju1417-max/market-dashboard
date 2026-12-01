#!/usr/bin/env python3
"""P100 — 메커니즘 독립검증 (읽기 전용).

원장과 무관하게, 전 종목 1분봉에서 '급등 직후'(최근 60분 +3% 이상) 사건을 대량 추출해
그 시점의 시장 Breadth(과열도)에 따라 이후 120분 수익률이 어떻게 달라지는지 본다.
→ 게이트의 경제적 근거(과열 장세의 추격 매수는 되돌림을 맞는다)가 원장 선택과
   무관하게 성립하는지 확인.
"""
import json
import os
import sys

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from p100_regime_prep import read_bars, build_grid, shift_ret  # noqa: E402

WS = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(WS, "research", "p100", "mechanism_20261128.json")
SPLIT = pd.Timestamp("2026-11-25T00:00:00")
LOG = []


def log(*a):
    s = " ".join(str(x) for x in a)
    print(s, flush=True)
    LOG.append(s)


def main():
    bars = read_bars()
    grid, markets, P, A, V = build_grid(bars)
    n_t = len(grid)
    R60 = shift_ret(P, A, 60)
    R15 = shift_ret(P, A, 15)

    # 미래 120분 수익률
    F = np.full_like(P, np.nan)
    h = 120
    cur, fut = P[:, :-h], P[:, h:]
    ok = (cur > 0) & (fut > 0)
    fresh = ((A[:, :-h] - np.arange(0, n_t - h)[None, :]) <= 2) & \
            ((A[:, h:] - np.arange(h, n_t)[None, :]) <= 2)
    with np.errstate(invalid="ignore"):
        F[:, :-h] = np.where(ok & fresh, (fut / cur - 1) * 100, np.nan)

    n60 = (~np.isnan(R60)).sum(axis=0)
    breadth = np.where(n60 >= 50, np.where(np.isnan(R60), False, R60 > 0).sum(axis=0) / np.maximum(n60, 1), np.nan)

    # 60분 거래대금(유동성) — 원장 GEN3 와 비슷한 하한
    tv60 = pd.DataFrame(np.where(A >= 0, V, np.nan).T).rolling(60, min_periods=20).sum().to_numpy().T

    btc = markets.index("KRW-BTC")
    btc60 = R60[btc]

    mj, mi = np.where((R60 >= 3.0) & (tv60 >= 5e7) & ~np.isnan(F) & ~np.isnan(breadth))
    log(f"급등 사건 후보 {len(mj):,} (60분 +3% & 거래대금 6,000만원↑ & 이후 120분 관측가능)")
    df = pd.DataFrame({"market": [markets[i] for i in mj], "mi": mi, "sym_r60": R60[mj, mi],
                       "fwd120": F[mj, mi], "breadth": breadth[mi], "btc60": btc60[mi]})
    df["ts"] = grid[df.mi]
    # 심볼당 3시간 간격 중복 제거
    df = df.sort_values(["market", "mi"])
    keep = np.ones(len(df), dtype=bool)
    last = {}
    for i, (mk, t) in enumerate(zip(df.market.values, df.mi.values)):
        if mk in last and t - last[mk] < 180:
            keep[i] = False
            continue
        last[mk] = t
    df = df[keep].copy()
    log(f"중복 제거 후 사건 {len(df):,}건 ({df.ts.min()}~{df.ts.max()})")
    df["is_is"] = df.ts < SPLIT

    out = {"n_events": int(len(df))}
    edges = [0, .10, .20, .30, .40, .50, .60, 1.01]
    df["bq"] = pd.cut(df.breadth, edges)
    log("\n[Breadth_60m 구간별 — 급등 직후 120분 수익률]")
    rows = []
    for tag, sub in (("all", df), ("is", df[df.is_is]), ("oos", df[~df.is_is])):
        g = sub.groupby("bq", observed=True).fwd120.agg(["size", "mean", "median"])
        for iv, r in g.iterrows():
            rows.append({"period": tag, "bucket": str(iv), "n": int(r["size"]),
                         "mean": round(float(r["mean"]), 4), "median": round(float(r["median"]), 4)})
            log(f"  {tag:4s} {str(iv):14s} n={int(r['size']):5d} mean {r['mean']:+.4f}% median {r['median']:+.4f}%")
    out["by_breadth"] = rows

    log("\n[BTC 60분 수익률 구간별]")
    df["bq2"] = pd.cut(df.btc60, [-10, -.6, -.3, -.1, 0, .2, .5, 10])
    rows2 = []
    for tag, sub in (("all", df), ("is", df[df.is_is]), ("oos", df[~df.is_is])):
        g = sub.groupby("bq2", observed=True).fwd120.agg(["size", "mean", "median"])
        for iv, r in g.iterrows():
            rows2.append({"period": tag, "bucket": str(iv), "n": int(r["size"]),
                          "mean": round(float(r["mean"]), 4), "median": round(float(r["median"]), 4)})
            log(f"  {tag:4s} {str(iv):14s} n={int(r['size']):5d} mean {r['mean']:+.4f}% median {r['median']:+.4f}%")
    out["by_btc60"] = rows2

    log("\n[게이트 규칙 적용 — 급등 사건 표본에서]")
    rules = {"breadth>=0.40": df.breadth >= 0.40, "btc60>=0": df.btc60 >= 0,
             "either": (df.breadth >= 0.40) | (df.btc60 >= 0)}
    rr = {}
    for name, m in rules.items():
        d = {}
        for tag, sub in (("all", df), ("is", df[df.is_is]), ("oos", df[~df.is_is])):
            mm = m.loc[sub.index]
            d[tag] = {"blocked_n": int(mm.sum()), "blocked_mean_fwd120": round(float(sub.fwd120[mm].mean()), 4) if mm.sum() else None,
                      "kept_n": int((~mm).sum()), "kept_mean_fwd120": round(float(sub.fwd120[~mm].mean()), 4) if (~mm).sum() else None,
                      "all_mean_fwd120": round(float(sub.fwd120.mean()), 4)}
        rr[name] = d
        log(f"  {name:16s} " + " | ".join(
            f"{k}: 전체 {v['all_mean_fwd120']:+.4f} → 잔존 {v['kept_mean_fwd120']:+.4f} "
            f"(차단 {v['blocked_n']}건 {v['blocked_mean_fwd120']:+.4f})" for k, v in d.items()))
    out["rules"] = rr
    df[["market", "ts", "sym_r60", "fwd120", "breadth", "btc60"]].to_csv(
        os.path.join(WS, "research", "p100", "surge_events_20261128.csv"), index=False)
    with open(OUT, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    with open(os.path.join(WS, "research", "p100", "mechanism_console.txt"), "w", encoding="utf-8") as f:
        f.write("\n".join(LOG))
    log("saved", OUT)


if __name__ == "__main__":
    main()
