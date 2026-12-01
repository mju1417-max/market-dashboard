#!/usr/bin/env python3
"""P100 — 강건성 검증 (읽기 전용).

1) 임계 민감도 (Breadth/BTC 모멘텀) — IS/OOS
2) 일별 게이트 효과 분해 (블록이 특정 하루에 몰렸는가)
3) 일중 판별력 (같은 날 안에서 breadth 로 갈라지나)
4) 시장 자체의 예측력: 전 종목 1분봉에서 'breadth 낮은 분'의 이후 120분 동일가중 수익률
   → 원장 선택과 무관한 독립 검증(IS/OOS 시간 분리, 비중첩 표본)
5) 결합 게이트(AND) 및 최종 후보 요약
"""
import json
import os

import numpy as np
import pandas as pd

WS = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CSV = os.path.join(WS, "research", "p100", "regime_trades_20261128.csv")
OUT = os.path.join(WS, "research", "p100", "robust_20261128.json")
SPLIT = "2026-11-25T00:00:00"
RNG = np.random.default_rng(7)
LOG = []


def log(*a):
    s = " ".join(str(x) for x in a)
    print(s, flush=True)
    LOG.append(s)


def m(df):
    p = df.pnl_pct.values
    if len(p) == 0:
        return {"n": 0}
    w, l = p[p > 0], p[p <= 0]
    return {"n": len(p), "mean": round(float(p.mean()), 4), "sum": round(float(p.sum()), 3),
            "win": round(100 * float((p > 0).mean()), 1),
            "pf": round(float(w.sum() / -l.sum()), 3) if len(l) and l.sum() < 0 else None,
            "mdd_cum": round(float(np.max(np.maximum.accumulate(np.cumsum(p)) - np.cumsum(p))), 2)}


def load():
    df = pd.read_csv(CSV)
    df["day"] = df.entry_ts_kst.str[:10]
    return df[df.pnl_pct.notna()].copy()


# ---------------------------------------------------------------- 1,2,3
def gate_sensitivity(df):
    rows = []
    for feat, direction, grid in (("breadth_60m", "low", [0.30, 0.35, 0.40, 0.45, 0.50, 0.55]),
                                  ("btc_ret_60m", "low", [-0.6, -0.4, -0.3, -0.2, -0.1, 0.0]),
                                  ("breadth_15m", "low", [0.20, 0.25, 0.30, 0.35, 0.40, 0.45]),
                                  ("btc_ret_240m", "low", [-1.0, -0.7, -0.5, -0.3, -0.1, 0.1]),
                                  # 반대(역방향) 방향 — 과열 장세 차단
                                  ("breadth_60m", "high", [0.40, 0.45, 0.50, 0.55, 0.60, 0.65]),
                                  ("btc_ret_60m", "high", [0.0, 0.2, 0.4, 0.6, 0.8, 1.0]),
                                  ("breadth_15m", "high", [0.30, 0.40, 0.50, 0.60, 0.70, 0.80]),
                                  ("btc_ret_240m", "high", [0.0, 0.3, 0.6, 0.9, 1.2, 1.5]),
                                  ("disp_60m", "high", [0.8, 1.0, 1.2, 1.4, 1.6, 1.8]),
                                  ("disp_60m", "low", [0.6, 0.8, 1.0, 1.2, 1.4, 1.6])):
        for thr in grid:
            r = {"feature": feat, "dir": direction, "thr": thr}
            for tag, sub in (("is", df[df.entry_ts_kst < SPLIT]), ("oos", df[df.entry_ts_kst >= SPLIT])):
                bl = sub[sub[feat] <= thr] if direction == "low" else sub[sub[feat] >= thr]
                kp = sub.drop(bl.index)
                r[f"{tag}_n"] = len(sub); r[f"{tag}_block_n"] = len(bl)
                r[f"{tag}_block_mean"] = round(bl.pnl_pct.mean(), 4) if len(bl) else None
                r[f"{tag}_keep_mean"] = round(kp.pnl_pct.mean(), 4) if len(kp) else None
                r[f"{tag}_delta"] = round(kp.pnl_pct.mean() - sub.pnl_pct.mean(), 4) if len(kp) else None
                r[f"{tag}_keep_pf"] = m(kp).get("pf")
            rows.append(r)
    return rows


def per_day_gate(df, feat="breadth_60m", thr=0.40):
    out = []
    for d, g in df.groupby("day"):
        bl = g[g[feat] <= thr]
        kp = g[g[feat] > thr]
        out.append({"day": d, "n": len(g), "blocked": len(bl),
                    "all_mean": round(g.pnl_pct.mean(), 4),
                    "block_mean": round(bl.pnl_pct.mean(), 4) if len(bl) else None,
                    "keep_mean": round(kp.pnl_pct.mean(), 4) if len(kp) else None,
                    "delta": round(kp.pnl_pct.mean() - g.pnl_pct.mean(), 4) if len(kp) else None,
                    "block_sum": round(bl.pnl_pct.sum(), 2), "keep_sum": round(kp.pnl_pct.sum(), 2)})
    return out


def within_day(df, feat="breadth_60m", thr=0.40, min_n=5):
    """같은 날 안에서 게이트가 갈라주는가 — 일중 차이 부호 일치 일수."""
    res, win, tot = [], 0, 0
    for d, g in df.groupby("day"):
        bl = g[g[feat] <= thr]
        kp = g[g[feat] > thr]
        if len(bl) < min_n or len(kp) < min_n:
            continue
        diff = kp.pnl_pct.mean() - bl.pnl_pct.mean()
        tot += 1
        win += int(diff > 0)
        res.append({"day": d, "n_block": len(bl), "n_keep": len(kp),
                    "block_mean": round(bl.pnl_pct.mean(), 3), "keep_mean": round(kp.pnl_pct.mean(), 3),
                    "diff": round(diff, 3)})
    return res, win, tot


# ---------------------------------------------------------------- 4) 시장 자체 예측력
def market_predictive():
    """전 종목 1분봉: t 시점 breadth_60m 로 나눈 '이후 120분 동일가중 수익률'.
    비중첩 표본(6분 간격) + 시간 IS/OOS 분리. 원장과 독립."""
    import sqlite3
    UP = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state")
    parts = [os.path.join(UP, "archive", "upbit_1m_hist_pre20261121_20261127T160659.db"),
             os.path.join(UP, "upbit_1m.replica.db")]
    frames = []
    for p in parts:
        c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=30)
        frames.append(pd.read_sql_query("select market, ts_utc, close from candles_1m", c))
        c.close()
    bars = pd.concat(frames, ignore_index=True)
    bars["ts"] = pd.to_datetime(bars.ts_utc) + pd.Timedelta(hours=9)
    bars = bars.drop_duplicates(["market", "ts_utc"], keep="last")
    grid = pd.date_range(bars.ts.min().floor("min"), bars.ts.max().floor("min"), freq="1min")
    pos = pd.Series(np.arange(len(grid)), index=grid)
    bars["mi"] = pos.reindex(bars.ts).values
    bars = bars.dropna(subset=["mi"])
    mk = sorted(bars.market.unique())
    midx = {x: i for i, x in enumerate(mk)}
    P = np.full((len(mk), len(grid)), np.nan)
    A = np.full((len(mk), len(grid)), -1, dtype=np.int32)
    mi = bars.mi.astype(int).values
    mj = bars.market.map(midx).values
    P[mj, mi] = bars.close.values
    A[mj, mi] = mi
    lastP = np.full(len(mk), np.nan)
    lastA = np.full(len(mk), -1)
    for t in range(len(grid)):
        col = P[:, t]
        has = ~np.isnan(col)
        lastP[has] = col[has]
        lastA[has] = t
        P[:, t] = lastP
        A[:, t] = lastA

    def ret(h):
        """뒤로 h분 수익률: out[t] = P[t]/P[t-h]-1"""
        out = np.full_like(P, np.nan)
        cur, prev = P[:, h:], P[:, :-h]
        ok = (cur > 0) & (prev > 0)
        fresh = ((A[:, h:] - np.arange(h, len(grid))[None, :]) <= 2) & \
                ((A[:, :-h] - np.arange(0, len(grid) - h)[None, :]) <= 2)
        with np.errstate(invalid="ignore"):
            out[:, h:] = np.where(ok & fresh, (cur / prev - 1) * 100, np.nan)
        return out

    def fwd(h):
        """앞으로 h분 수익률: out[t] = P[t+h]/P[t]-1 (평가용, 진입 신호 아님)"""
        out = np.full_like(P, np.nan)
        cur, fut = P[:, :-h], P[:, h:]
        ok = (cur > 0) & (fut > 0)
        fresh = ((A[:, :-h] - np.arange(0, len(grid) - h)[None, :]) <= 2) & \
                ((A[:, h:] - np.arange(h, len(grid))[None, :]) <= 2)
        with np.errstate(invalid="ignore"):
            out[:, :-h] = np.where(ok & fresh, (fut / cur - 1) * 100, np.nan)
        return out

    R60 = ret(60)
    n60 = (~np.isnan(R60)).sum(axis=0)
    breadth = np.where(n60 >= 50, np.where(np.isnan(R60), False, R60 > 0).sum(axis=0) / np.maximum(n60, 1), np.nan)
    btc = mk.index("KRW-BTC")
    btc60 = R60[btc]
    # 이후 120분 동일가중 수익률
    Fut = fwd(120)
    meanF = np.nanmean(Fut, axis=0)

    step = 6
    idx = np.arange(100, len(grid) - 130, step)
    tab = pd.DataFrame({"ts": grid[idx], "breadth": breadth[idx], "btc60": btc60[idx], "fwd120": meanF[idx]})
    tab = tab.dropna()
    tab["is_flag"] = tab.ts < pd.Timestamp(SPLIT)
    tab["bucket"] = pd.cut(tab.breadth, [-0.01, 0.30, 0.35, 0.40, 0.45, 0.50, 0.60, 1.01])
    g = tab.groupby(["bucket"], observed=True).agg(n=("fwd120", "size"), fwd=("fwd120", "mean"),
                                                   med=("fwd120", "median"))
    out = {"all": json.loads(g.round(4).to_json(orient="index")), "by_period": {}}
    for tag, sub in (("is", tab[tab["is_flag"]]), ("oos", tab[~tab["is_flag"]])):
        gg = sub.groupby("bucket", observed=True).agg(n=("fwd120", "size"), fwd=("fwd120", "mean"),
                                                      med=("fwd120", "median"))
        out["by_period"][tag] = json.loads(gg.round(4).to_json(orient="index"))
    # 게이트 규칙(breadth<=0.40) vs 나머지 — IS/OOS
    for tag, sub in (("is", tab[tab["is_flag"]]), ("oos", tab[~tab["is_flag"]])):
        a = sub[sub.breadth <= 0.40].fwd120
        b = sub[sub.breadth > 0.40].fwd120
        out.setdefault("rule_compare", {})[tag] = {
            "low_n": int(len(a)), "low_mean_fwd120": round(float(a.mean()), 4) if len(a) else None,
            "high_n": int(len(b)), "high_mean_fwd120": round(float(b.mean()), 4) if len(b) else None,
        }
    out["n_timestamps"] = int(len(tab))
    return out, tab


# ---------------------------------------------------------------- 5) 결합
def combined(df):
    isd = df[df.entry_ts_kst < SPLIT]
    oos = df[df.entry_ts_kst >= SPLIT]
    rules = {
        "H1_breadth60_ge40": lambda x: x.breadth_60m >= 0.40,
        "H2_breadth60_ge45": lambda x: x.breadth_60m >= 0.45,
        "H3_btc60_ge0": lambda x: x.btc_ret_60m >= 0.0,
        "H4_breadth15_ge40": lambda x: x.breadth_15m >= 0.40,
        "H5_H1_or_H3": lambda x: (x.breadth_60m >= 0.40) | (x.btc_ret_60m >= 0.0),
        "H6_H1_and_H3": lambda x: (x.breadth_60m >= 0.40) & (x.btc_ret_60m >= 0.0),
        "H7_breadth60_ge40_and_vol_ge0.06": lambda x: (x.breadth_60m >= 0.40) & (x.btc_vol_60m >= 0.06),
        "H8_disp60_ge1.2": lambda x: x.disp_60m >= 1.2,
    }
    res = {}
    for name, f in rules.items():
        r = {}
        for tag, sub in (("is", isd), ("oos", oos)):
            blk = f(sub)
            kp = sub[~blk]
            r[tag] = {"total_n": len(sub), "block_n": int(blk.sum()),
                      "block_rate": round(float(blk.mean()), 3),
                      "all": m(sub), "keep": m(kp), "block": m(sub[blk]),
                      "missed_gain": round(float(sub[blk].pnl_pct[sub[blk].pnl_pct > 0].sum()), 2),
                      "blocked_loss": round(float(sub[blk].pnl_pct[sub[blk].pnl_pct <= 0].sum()), 2)}
        res[name] = r
        log(f"  {name:38s} IS 차단 {r['is']['block_n']:4d}({100*r['is']['block_rate']:.0f}%) "
            f"keep {r['is']['keep']['mean']:+.4f} (all {r['is']['all']['mean']:+.4f}) | "
            f"OOS 차단 {r['oos']['block_n']:4d}({100*r['oos']['block_rate']:.0f}%) "
            f"keep {r['oos']['keep']['mean']:+.4f} (all {r['oos']['all']['mean']:+.4f}) "
            f"Δ{r['oos']['keep']['mean']-r['oos']['all']['mean']:+.4f} PF {r['oos']['all']['pf']}→{r['oos']['keep']['pf']}")
    return res


def main():
    df = load()
    out = {}
    log("=" * 78)
    log("P100 강건성 검증")

    log("\n[1] 임계 민감도 — breadth_60m / btc_ret_60m / breadth_15m / btc_ret_240m")
    sens = gate_sensitivity(df)
    for r in sens:
        log(f"  {r['feature']:12s} {r['dir']:4s} thr={r['thr']:+.2f} | IS 차단 {r['is_block_n']:4d} "
            f"block {r['is_block_mean']} keep {r['is_keep_mean']} (Δ{r['is_delta']}) | "
            f"OOS 차단 {r['oos_block_n']:4d} block {r['oos_block_mean']} "
            f"keep {r['oos_keep_mean']} (Δ{r['oos_delta']}) PF {r['oos_keep_pf']}")
    out["sensitivity"] = sens

    log("\n[2] 일별 (breadth_60m ≤ 0.40)")
    pdg = per_day_gate(df)
    for r in pdg:
        log(f"  {r['day']} n={r['n']:3d} 차단 {r['blocked']:3d} | 전체 {r['all_mean']:+.3f} "
            f"차단군 {r['block_mean']} 잔존 {r['keep_mean']} Δ{r['delta']}")
    out["per_day"] = pdg

    log("\n[3] 일중 판별력 (같은 날 안에서) — 5건 이상 양쪽")
    wz, win, tot = within_day(df)
    for r in wz:
        log(f"  {r['day']} 차단 {r['n_block']:3d} {r['block_mean']:+.3f} / 잔존 {r['n_keep']:3d} "
            f"{r['keep_mean']:+.3f} → diff {r['diff']:+.3f}")
    log(f"  잔존>차단 일수 {win}/{tot}")
    out["within_day"] = {"rows": wz, "better_days": win, "days": tot}

    log("\n[4] 시장 자체 예측력 — breadth_60m 구간별 이후 120분 동일가중 시장수익률")
    mp, tab = market_predictive()
    for tag in ("all", "is", "oos"):
        src = mp["all"] if tag == "all" else mp["by_period"][tag]
        log(f"  -- {tag}")
        for b, v in src.items():
            log(f"     {b:14s} n={v['n']:5d} fwd120 mean {v['fwd']:+.4f}% median {v['med']:+.4f}%")
    log("  규칙 비교:", json.dumps(mp["rule_compare"], ensure_ascii=False))
    out["market_predictive"] = mp
    tab.to_csv(os.path.join(WS, "research", "p100", "market_forward_by_breadth_20261128.csv"), index=False)

    log("\n[5] 결합 게이트")
    out["combined"] = combined(df)

    with open(OUT, "w", encoding="utf-8") as f:
        json.dump({"meta": {"generated_at": pd.Timestamp.now(tz="Asia/Seoul").strftime("%Y-%m-%dT%H:%M:%S+09:00"),
                            "split": SPLIT, "boundary": {"db_mode": "ro", "live_orders": 0,
                                                         "promotions": 0, "operational_files_modified": []}},
                   **out}, f, ensure_ascii=False, indent=1)
    with open(os.path.join(WS, "research", "p100", "robust_console.txt"), "w", encoding="utf-8") as f:
        f.write("\n".join(LOG))
    log("saved", OUT)


if __name__ == "__main__":
    main()
