#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""89차 후속 — 3b단계: EARLY_CAPTURE_R1 규칙 후보 비교(DEV 선택 → TEST 확인).

규칙 형태(고정 골격) — 후보 풀은 89차 완화 풀 그대로.
  자격: rs15 <= a (시장 동일가중 대비 직전 15분 상대강도), turn_ratio >= b (직전 15분 거래대금 / 60분 평균 15분)
  순위: score(팔마다 다름) → 하루 20건 FIFO·종목 30분 쿨다운 → 다음 봉 시가 진입, 120분 보유, 왕복 0.1999%.
"""
from __future__ import annotations

import json
import os

import numpy as np
import pandas as pd

from p90_sim import BUDGET, COOLDOWN, DEV_END, capture, r, stats, take_daily  # noqa

WS = "<WORKSPACE>"
OUT = os.path.join(WS, "research", ".p90_early")
P89 = os.path.join(WS, "research", ".p89_p1")


def main():
    pool = pd.read_pickle(os.path.join(OUT, "pool.pkl")).reset_index(drop=True)
    ev = pd.read_pickle(os.path.join(P89, "events.pkl"))
    td = pd.read_pickle(os.path.join(P89, "trades.pkl"))
    g3 = td[td.book == "GEN3"].copy()
    by = {}
    for sym, t in zip(g3["symbol"], g3["entry_ts_epoch"]):
        by.setdefault(sym, []).append(int(t))
    ev["captured_gen3"] = [any(row.onset_ep - 3600 <= t <= row.onset_ep + 300
                               for t in by.get(row.symbol, [])) for row in ev.itertuples(index=False)]
    ev_missed = ev[~ev.captured_gen3].reset_index(drop=True)

    pool["cap_ep"] = pool["entry_ep"].where(pool["entry_ep"] >= 0, pool["ep"])
    # 표준화 점수(전체 표본 기준 — 순위용이므로 미래 정보 없이 상수 변환만 한다)
    zrs = -(pool["rs15"] - pool["rs15"].mean()) / pool["rs15"].std()
    ztr = (np.log(pool["turn_ratio"].clip(lower=1e-6))
           - np.log(pool["turn_ratio"].clip(lower=1e-6)).mean()) / np.log(pool["turn_ratio"].clip(lower=1e-6)).std()
    pool["score_rs"] = zrs
    pool["score_tr"] = ztr
    pool["score_mix"] = 0.5 * zrs + 0.5 * ztr
    pool["score_mix8"] = 0.8 * zrs + 0.2 * ztr

    variants = {
        "V0_무필터_유동성순": (None, None, "tv60", False),
        "V1_무필터_RS약세순": (None, None, "rs15", True),
        "V2_RS약세_거래대금순": (-0.5, None, "tv60", False),
        "V3_RS약세_가속유지_혼합": (-0.5, 0.8, "score_mix", False),
        "V4_RS약세_가속유지_RS8": (-0.5, 0.8, "score_mix8", False),
        "V5_RS약세_가속유지_유동성": (-0.5, 0.8, "tv60", False),
        "V6_RS2_가속1.2_혼합": (-1.0, 1.2, "score_mix", False),
        "V7_RS약세_가속0.5_혼합": (-0.5, 0.5, "score_mix", False),
    }
    out = {}
    for name, (a, b, rk, asc) in variants.items():
        sub = pool
        if a is not None:
            sub = sub[sub.rs15 <= a]
        if b is not None:
            sub = sub[sub.turn_ratio >= b]
        if len(sub) < 100:
            out[name] = {"error": "too few candidates", "n_pool": int(len(sub))}
            continue
        t = take_daily(sub, rk, ascending=asc)
        rec = {"rule": {"rs15_max": a, "turn_ratio_min": b, "rank": rk},
               "n_pool": int(len(sub)),
               "per_day_pool": r(len(sub) / max(pool["day"].nunique(), 1), 1)}
        for w, m in (("all", slice(None)), ("dev", pool["day"] < DEV_END), ("test", pool["day"] >= DEV_END)):
            s = t if w == "all" else t[(t["day"] < DEV_END) if w == "dev" else (t["day"] >= DEV_END)]
            st = stats(s["pnl"])
            st.update(capture(s, ev, key="cap_ep"))
            st["capture_missed"] = capture(s, ev_missed, key="cap_ep")
            st["days"] = int(s["day"].nunique())
            rec[w] = st
        out[name] = rec
    json.dump(out, open(os.path.join(OUT, "variants.json"), "w"), ensure_ascii=False, indent=1, default=str)
    for k, v in out.items():
        if "error" in v:
            print(k, v); continue
        print("%-28s pool=%5d | DEV n=%3d pnl=%+.4f ci=%s cap=%d | TEST n=%3d pnl=%+.4f cap=%d | ALL pnl=%+.4f cap=%d/%d lead=%s" % (
            k, v["n_pool"], v["dev"]["n"], v["dev"]["mean_pct"], v["dev"].get("ci95"),
            v["dev"]["captured"], v["test"]["n"], v["test"]["mean_pct"], v["test"]["captured"],
            v["all"]["mean_pct"], v["all"]["captured"], v["all"]["events"], v["all"]["lead_median_min"]))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
