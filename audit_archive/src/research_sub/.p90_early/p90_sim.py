#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""89차 후속 — 3단계: 같은 예산(20건/일·30분 쿨다운) 시뮬 — EARLY_CAPTURE 후보 vs GEN3.

· 후보 규칙은 DEV(11-18~23)에서만 고른다. TEST(11-24~26)는 확인용.
· 손익은 pool.pnl(왕복 0.1999% 차감, 정보 도착 뒤 첫 봉 시가 진입, 120분 보유).
· 포착은 사건 onset 60분 전 ~ 5분 후 사이에 같은 종목 진입이 있으면 1건.
"""
from __future__ import annotations

import json
import os
import random

import numpy as np
import pandas as pd

WS = "<WORKSPACE>"
OUT = os.path.join(WS, "research", ".p90_early")
P89 = os.path.join(WS, "research", ".p89_p1")
BUDGET, COOLDOWN, HOLD = 20, 30, 120
DEV_END = "2026-11-24"


def log(*a):
    print(*a, flush=True)


def r(x, k=4):
    if x is None:
        return None
    v = float(x)
    return None if (np.isnan(v) or np.isinf(v)) else round(v, k)


def stats(pnls, seed=89):
    xs = [float(x) for x in pnls if x is not None and not (isinstance(x, float) and np.isnan(x))]
    n = len(xs)
    if not n:
        return {"n": 0}
    w = sum(1 for x in xs if x > 0)
    g = sum(x for x in xs if x > 0)
    l = -sum(x for x in xs if x <= 0)
    rnd = random.Random(seed)
    ci = [None, None]
    if n >= 20:
        ms = []
        for _ in range(1500):
            idx = sorted(rnd.randrange(0, n) for _ in range(n))
            ms.append(np.mean([xs[i] for i in idx]))
        ms.sort()
        ci = [r(ms[int(0.025 * len(ms))]), r(ms[int(0.975 * len(ms))])]
    srt = sorted(xs, reverse=True)
    return {"n": n, "wins": w, "win_rate": r(100 * w / n, 2), "mean_pct": r(np.mean(xs)),
            "median_pct": r(np.median(xs)), "sum_pct": r(sum(xs), 3),
            "pf": r(g / l, 3) if l else None, "ci95": ci,
            "excl_top3": r(np.mean(srt[3:])) if n > 3 else None}


def take_daily(df, rank_col, ascending=False, budget=BUDGET, cooldown=COOLDOWN):
    """하루 예산 FIFO·종목 쿨다운 — runner 와 같은 슬롯 의미."""
    out = []
    for day, g in df.groupby("day"):
        last = {}
        filled = 0
        tb = "ep" if "ep" in g.columns else "decision_epoch"
        gg = g.sort_values([rank_col, tb], ascending=[ascending, True])
        for i, row in gg.iterrows():
            if filled >= budget:
                break
            t = int(row["cap_ep"] if "cap_ep" in row.index and row["cap_ep"] >= 0
                    else (row["entry_ep"] if "entry_ep" in row.index and row["entry_ep"] >= 0 else row.get("ep", row.get("decision_epoch", 0))))
            sym = row["symbol"]
            if sym in last and t - last[sym] < cooldown * 60:
                continue
            out.append(i)
            last[sym] = t
            filled += 1
    return df.loc[out]


def capture(entries, events, key="entry_ep"):
    by = {}
    for sym, t in zip(entries["symbol"], entries[key]):
        by.setdefault(sym, []).append(int(t))
    cap, leads = 0, []
    for row in events.itertuples(index=False):
        arr = by.get(row.symbol, [])
        hits = [x for x in arr if row.onset_ep - 3600 <= x <= row.onset_ep + 300]
        if hits:
            cap += 1
            pre = [row.onset_ep - x for x in hits if x <= row.onset_ep]
            if pre:
                leads.append(min(pre) / 60.0)
    return {"events": int(len(events)), "captured": cap,
            "capture_rate_pct": r(100 * cap / max(len(events), 1), 2),
            "capture_per_100_entries": r(100 * cap / max(len(entries), 1), 2),
            "lead_median_min": r(np.median(leads), 1) if leads else None, "lead_n": len(leads)}


def arm(df, label, dev, test, events_all, events_missed, g3):
    out = {"label": label}
    for w, sub in (("all", df), ("dev", df[df.day < DEV_END]), ("test", df[df.day >= DEV_END])):
        st = stats(sub["pnl"])
        st.update(capture(sub, events_all, key="cap_ep"))
        st["days"] = int(sub["day"].nunique())
        st["n_per_day"] = r(len(sub) / max(sub["day"].nunique(), 1), 2)
        st["capture_missed"] = capture(sub, events_missed, key="cap_ep")
        out[w] = st
    return out


def main():
    pool = pd.read_pickle(os.path.join(OUT, "pool.pkl")).reset_index(drop=True)
    ev = pd.read_pickle(os.path.join(P89, "events.pkl"))
    td = pd.read_pickle(os.path.join(P89, "trades.pkl"))
    g3 = td[td.book == "GEN3"].copy()

    # GEN3 포착 사건 표시(정의 고정)
    by_sym = {}
    for sym, t in zip(g3["symbol"], g3["entry_ts_epoch"]):
        by_sym.setdefault(sym, []).append(int(t))
    ev["captured_gen3"] = [any(row.onset_ep - 3600 <= t <= row.onset_ep + 300
                               for t in by_sym.get(row.symbol, [])) for row in ev.itertuples(index=False)]
    ev_missed = ev[~ev.captured_gen3].reset_index(drop=True)
    log("events", len(ev), "missed", len(ev_missed))

    # 포착 판정은 '진입 시각' 기준 — pool 은 entry_ep(인과 진입), GEN3 는 실제 장부 진입
    pool["cap_ep"] = pool["entry_ep"].where(pool["entry_ep"] >= 0, pool["ep"])
    g3["cap_ep"] = g3["entry_ts_epoch"].astype("int64")
    g3["day"] = g3["day_kst"].fillna("")
    g3 = g3[g3.day != ""]

    # ── 기준군 GEN3 (같은 예산 20건/일 FIFO·30분 쿨다운)
    g3a = take_daily(g3.rename(columns={"pnl_pct": "pnl"}),
                     rank_col="decision_epoch", ascending=True)
    res = {"meta": {"budget": BUDGET, "cooldown_min": COOLDOWN, "hold_min": HOLD,
                    "cost_roundtrip_pct": 0.1999, "dev": "2026-11-18~23", "test": "2026-11-24~26",
                    "events": int(len(ev)), "events_captured_gen3_ledger": int(ev.captured_gen3.sum()),
                    "events_missed": int(len(ev_missed)),
                    "entry": "pool=정보 도착 뒤 첫 봉 시가(인과) / GEN3=장부 실제 진입가"}}
    res["GEN3_A_budget20"] = arm(g3a, "GEN3 (장부·20건/일)", None, None, ev, ev_missed, None)

    # ── 후보 정의(DEV 에서만 평가해 고른다)
    pool["score_A"] = (-pool["rs15"] - pool["rs60"]) * 0.5 + (pool["pos"] - 0.15) * 4
    arms = {}
    arms["M1_유동성순(89차 완화)"] = take_daily(pool, "tv60", ascending=False)
    arms["EC1_RS약세순"] = take_daily(pool, "rs15", ascending=True)
    arms["EC2_일중위치순"] = take_daily(pool, "pos", ascending=False)
    arms["EC3_점수(RS약세+위치)"] = take_daily(pool, "score_A", ascending=False)
    for k, v in arms.items():
        res[k] = arm(v, k, None, None, ev, ev_missed, None)

    # DEV 만 보고 그리드 중 최선 선택 → TEST 확인
    dev = pool[pool.day < DEV_END]
    grid = []
    for rs_th in (-1.2, -0.8, -0.5, None):
        for pos_min in (0.0, 0.10, 0.18, 0.25, None):
            for (rk, asc) in (("rs15", True), ("pos", False), ("tv60", False), ("score_A", False)):
                sub = dev
                if rs_th is not None:
                    sub = sub[sub.rs15 <= rs_th]
                if pos_min is not None:
                    sub = sub[sub.pos >= pos_min]
                if len(sub) < 200:
                    continue
                t = take_daily(sub, rk, ascending=asc)
                if len(t) < 100:
                    continue
                st = stats(t["pnl"])
                cp = capture(t, ev_missed, key="cap_ep")
                grid.append({"rs15_max": rs_th, "pos_min": pos_min, "rank": rk,
                             "n": int(len(t)), "mean_pct": st["mean_pct"], "ci95": st["ci95"],
                             "capture_rate_pct": cp["capture_rate_pct"],
                             "capture_per_100_entries": cp["capture_per_100_entries"],
                             "lead_median_min": cp["lead_median_min"]})
    grid.sort(key=lambda d: -(d["mean_pct"] or -9))
    res["dev_grid_top12"] = grid[:12]
    res["dev_grid_n"] = len(grid)
    best = grid[0] if grid else None
    res["dev_choice"] = best
    if best:
        sub = pool
        if best["rs15_max"] is not None:
            sub = sub[sub.rs15 <= best["rs15_max"]]
        if best["pos_min"] is not None:
            sub = sub[sub.pos >= best["pos_min"]]
        t = take_daily(sub, best["rank"], ascending=(best["rank"] == "rs15"))
        res["EARLY_CAPTURE_R1_devchosen"] = arm(t, "EARLY_CAPTURE_R1(DEV선택)", None, None, ev, ev_missed, None)

    json.dump(res, open(os.path.join(OUT, "sim.json"), "w"), ensure_ascii=False, indent=1, default=str)
    log(json.dumps(res, ensure_ascii=False, indent=1, default=str)[:6000])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
