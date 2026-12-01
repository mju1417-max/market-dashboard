#!/usr/bin/env python3
"""P100 — GEN3(UP_MR120) 규칙 그대로의 독립 재구성 표본으로 장세 상호작용 검증 (읽기 전용).

원장에 실제 기록된 1,612건은 쿨다운·수신·슬롯·선택 때문에 규칙이 낸 신호의 일부다.
여기서는 전 종목 1분봉에 GEN3 규칙(pos≤0.15 & ret60≤-1.5% & 거래대금60m≥1,000만원)을
직접 적용해 수천 건의 신호를 만들고, 그 신호의 이후 120분 수익률이 장세(Breadth/BTC)에
따라 달라지는지 본다. 원장의 선택과 무관한 표본이라 게이트의 경제적 근거를 독립 검증한다.
"""
import json
import os
import sys

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from p100_regime_prep import read_bars, build_grid, shift_ret  # noqa: E402

WS = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(WS, "research", "p100", "mechanism_gen3_20261128.json")
SPLIT = pd.Timestamp("2026-11-25T00:00:00")
LOG = []


def log(*a):
    s = " ".join(str(x) for x in a)
    print(s, flush=True)
    LOG.append(s)


def main():
    bars = read_bars()
    # high/low 포함 격자
    grid, markets, P, A, V = build_grid(bars)
    n_m, n_t = P.shape
    H = np.full_like(P, np.nan)
    L = np.full_like(P, np.nan)
    # 관측봉 high/low 를 격자에 배치
    import sqlite3
    UP = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state")
    frames = []
    for p in (os.path.join(UP, "archive", "upbit_1m_hist_pre20261121_20261127T160659.db"),
              os.path.join(UP, "upbit_1m.replica.db")):
        c = sqlite3.connect(f"file:{p}?mode=ro", uri=True, timeout=30)
        frames.append(pd.read_sql_query("select market, ts_utc, high, low from candles_1m", c))
        c.close()
    hb = pd.concat(frames, ignore_index=True)
    hb["ts"] = pd.to_datetime(hb.ts_utc) + pd.Timedelta(hours=9)
    hb = hb.drop_duplicates(["market", "ts_utc"], keep="last")
    pos_idx = pd.Series(np.arange(n_t), index=grid)
    hb["mi"] = pos_idx.reindex(hb.ts).values
    hb = hb.dropna(subset=["mi"])
    mj = hb.market.map({m: i for i, m in enumerate(markets)}).values
    mi = hb.mi.astype(int).values
    H[mj, mi] = hb.high.values
    L[mj, mi] = hb.low.values
    del hb

    # KST 일자별 누적 고/저 (당일 자정부터)
    day_id = grid.normalize()
    DH = np.full_like(P, np.nan)
    DL = np.full_like(P, np.nan)
    starts = [i for i in range(n_t) if i == 0 or day_id[i] != day_id[i - 1]]
    for s_i, s in enumerate(starts):
        e = starts[s_i + 1] if s_i + 1 < len(starts) else n_t
        hi = np.full(n_m, np.nan)
        lo = np.full(n_m, np.nan)
        for t in range(s, e):
            hcol, lcol = H[:, t], L[:, t]
            obs = ~np.isnan(hcol)
            hi = np.where(obs & (np.isnan(hi) | (hcol > hi)), hcol, hi)
            lo = np.where(obs & (np.isnan(lo) | (lcol < lo)), lcol, lo)
            DH[:, t] = hi
            DL[:, t] = lo
    rng = np.where((DH > 0) & (DL > 0) & (DH >= DL), (P - DL) / np.maximum(DH - DL, 1e-9), np.nan)

    R60 = shift_ret(P, A, 60)
    n60 = (~np.isnan(R60)).sum(axis=0)
    breadth = np.where(n60 >= 50, np.where(np.isnan(R60), False, R60 > 0).sum(axis=0) / np.maximum(n60, 1), np.nan)
    btc = markets.index("KRW-BTC")
    btc60 = R60[btc]
    tv60 = pd.DataFrame(np.where(A >= 0, V, np.nan).T).rolling(60, min_periods=20).sum().to_numpy().T

    # GEN3 규칙: pos ≤ 0.15, ret60 ≤ -1.5, 거래대금 60분 ≥ 1e7, 당일 60분 경과
    minute_of_day = np.array([(grid[i] - day_id[i]).total_seconds() / 60 for i in range(n_t)])
    ok_min = minute_of_day[None, :] >= 60
    sig = (rng <= 0.15) & (R60 <= -1.5) & (tv60 >= 1e7) & ok_min & (A >= 0)

    # 이후 120분 수익률 (신호봉 종가 → 120분 뒤)
    h = 120
    F = np.full_like(P, np.nan)
    cur, fut = P[:, :-h], P[:, h:]
    o = (cur > 0) & (fut > 0)
    fresh = ((A[:, :-h] - np.arange(0, n_t - h)[None, :]) <= 2) & \
            ((A[:, h:] - np.arange(h, n_t)[None, :]) <= 2)
    with np.errstate(invalid="ignore"):
        F[:, :-h] = np.where(o & fresh, (fut / cur - 1) * 100, np.nan)

    mj, mi = np.where(sig & ~np.isnan(F) & ~np.isnan(breadth))
    log(f"GEN3 규칙 신호(120분 관측가능) {len(mj):,}건")
    df = pd.DataFrame({"market": [markets[i] for i in mj], "mi": mi,
                       "ret60": R60[mj, mi], "pos": rng[mj, mi],
                       "pnl": F[mj, mi] - 0.20, "breadth": breadth[mi], "btc60": btc60[mi]})
    df["ts"] = grid[df.mi]
    # 종목별 30분 쿨다운
    df = df.sort_values(["market", "mi"])
    keep = np.ones(len(df), dtype=bool)
    last = {}
    for i, (mk, t) in enumerate(zip(df.market.values, df.mi.values)):
        if mk in last and t - last[mk] < 30:
            keep[i] = False
            continue
        last[mk] = t
    df = df[keep].copy()
    df["is_is"] = df.ts < SPLIT
    log(f"쿨다운 후 {len(df):,}건  {df.ts.min()}~{df.ts.max()} "
        f"(IS {int(df.is_is.sum()):,} / OOS {int((~df.is_is).sum()):,})")
    log(f"전체 평균 {df.pnl.mean():+.4f}%  승률 {100*(df.pnl>0).mean():.1f}%")

    out = {"n": int(len(df)), "mean_pnl": round(float(df.pnl.mean()), 4)}

    def tab(col, edges, name):
        d = df.copy()
        d["bq"] = pd.cut(d[col], edges)
        rows = []
        log(f"\n[{name}]")
        for tag, sub in (("all", d), ("is", d[d.is_is]), ("oos", d[~d.is_is])):
            g = sub.groupby("bq", observed=True).pnl.agg(["size", "mean", "median", lambda x: (x > 0).mean()])
            g.columns = ["n", "mean", "median", "win"]
            for iv, r in g.iterrows():
                rows.append({"period": tag, "bucket": str(iv), "n": int(r["n"]),
                             "mean": round(float(r["mean"]), 4), "median": round(float(r["median"]), 4),
                             "win": round(100 * float(r["win"]), 1)})
                log(f"  {tag:4s} {str(iv):14s} n={int(r['n']):5d} mean {r['mean']:+.4f}% "
                    f"median {r['median']:+.4f}% win {100*r['win']:.0f}%")
        out[name] = rows

    tab("breadth", [0, .1, .2, .3, .4, .5, .6, 1.01], "by_breadth")
    tab("btc60", [-10, -.6, -.3, -.1, 0, .2, .5, 10], "by_btc60")

    log("\n[게이트 규칙 적용]")
    rr = {}
    for name, m in {"breadth>=0.40": df.breadth >= 0.40, "btc60>=0": df.btc60 >= 0,
                    "either": (df.breadth >= 0.40) | (df.btc60 >= 0)}.items():
        d = {}
        for tag, sub in (("all", df), ("is", df[df.is_is]), ("oos", df[~df.is_is])):
            mm = m.loc[sub.index]
            d[tag] = {"blocked_n": int(mm.sum()),
                      "blocked_mean": round(float(sub.pnl[mm].mean()), 4) if mm.sum() else None,
                      "kept_n": int((~mm).sum()),
                      "kept_mean": round(float(sub.pnl[~mm].mean()), 4) if (~mm).sum() else None,
                      "all_mean": round(float(sub.pnl.mean()), 4)}
        rr[name] = d
        log(f"  {name:14s} " + " | ".join(
            f"{k}: 전체 {v['all_mean']:+.4f} → 잔존 {v['kept_mean']} (차단 {v['blocked_n']}건 {v['blocked_mean']})"
            for k, v in d.items()))
    out["rules"] = rr

    df[["market", "ts", "ret60", "pos", "pnl", "breadth", "btc60"]].to_csv(
        os.path.join(WS, "research", "p100", "gen3_signals_independent_20261128.csv"), index=False)
    with open(OUT, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    with open(os.path.join(WS, "research", "p100", "mechanism_gen3_console.txt"), "w", encoding="utf-8") as f:
        f.write("\n".join(LOG))
    log("saved", OUT)


if __name__ == "__main__":
    main()
