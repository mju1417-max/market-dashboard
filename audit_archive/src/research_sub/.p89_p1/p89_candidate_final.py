#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""89차 P1 — 최종 후보 1개 산출: 갭취소(≤0.20%) + 09~11시 제외 + 60분 낙폭 ≥ -2%.

같은 예산(20건/일)에서 현행 GEN3(원장 실적)와 비교해
포착률·선행시간·예상 상승률 오차·비용차감 손익을 산출한다.
산출: research/.p89_p1/candidate.json
"""
from __future__ import annotations

import json
import math
import os
import random
import sqlite3
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

WS = "<WORKSPACE>"
OUT = os.path.join(WS, "research", ".p89_p1")
UP_DB = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state", "upbit_1m.db")
KST = timezone(timedelta(hours=9))
random.seed(89)
BUDGET = 20
TRAIN_END = "2026-11-24"


def r(x, k=4):
    if x is None:
        return None
    try:
        v = float(x)
    except Exception:
        return None
    return None if math.isnan(v) or math.isinf(v) else round(v, k)


def stats(xs):
    xs = [float(x) for x in xs if x is not None and not (isinstance(x, float) and math.isnan(x))]
    n = len(xs)
    if not n:
        return {"n": 0}
    g = sum(x for x in xs if x > 0)
    l = -sum(x for x in xs if x <= 0)
    return {"n": n, "wins": sum(1 for x in xs if x > 0), "win_rate": r(100 * sum(1 for x in xs if x > 0) / n, 2),
            "mean_pct": r(np.mean(xs)), "median_pct": r(np.median(xs)), "sum_pct": r(sum(xs), 3),
            "pf": r(g / l, 3) if l else None}


def boot(df_, col="pnl_pct"):
    grp = [g[col].to_numpy() for _, g in df_.groupby("day_kst")]
    if len(grp) < 2:
        return None
    ms = []
    for _ in range(2000):
        pick = [grp[random.randrange(len(grp))] for _ in range(len(grp))]
        ms.append(np.concatenate(pick).mean())
    ms.sort()
    return [r(ms[50]), r(ms[1949])]


td = pd.read_pickle(os.path.join(OUT, "trades.pkl"))
g = td[(td.book == "GEN3")].dropna(subset=["entry_gap_pct"]).copy()
g = g.sort_values(["day_kst", "turnover_60m_krw"], ascending=[True, False])
ev = pd.read_pickle(os.path.join(OUT, "events.pkl"))

mask = (g["entry_gap_pct"] <= 0.20) & (g["ret_60m_pct"] >= -2.0) & (~g["hour_kst"].isin([9, 10]))

con = sqlite3.connect(f"file:{UP_DB}?mode=ro", uri=True, timeout=60)
con.execute("pragma busy_timeout=60000")
syms = sorted(set(ev["symbol"]) | set(g["symbol"]))
bars = pd.read_sql_query("select market, ts_utc, high, low, close from candles_1m where market in ("
                         + ",".join(["?"] * len(syms)) + ")", con, params=syms)
con.close()
bars["ep"] = pd.to_datetime(bars["ts_utc"], utc=True).dt.tz_localize(None).astype("datetime64[s]").astype("int64")
bars = bars.sort_values(["market", "ep"])
IDX = {m: (gg["ep"].to_numpy(), gg["high"].to_numpy(), gg["low"].to_numpy(), gg["close"].to_numpy())
       for m, gg in bars.groupby("market")}


def path_metrics(m, t0, t1, entry):
    if m not in IDX:
        return None
    ep, h, l, c = IDX[m]
    a = int(np.searchsorted(ep, t0, side="left"))
    b = int(np.searchsorted(ep, t1, side="right"))
    if b <= a or not entry:
        return None
    hh, ll = h[a:b], l[a:b]
    first2 = None
    for k in range(a, b):
        if h[k] >= entry * 1.02:
            first2 = (ep[k] - t0) / 60
            break
    return {"mfe": (hh.max() / entry - 1) * 100, "mae": (ll.min() / entry - 1) * 100, "first2_min": first2}


def add_path(df_):
    out = []
    for t in df_.itertuples(index=False):
        out.append(path_metrics(t.symbol, int(t.entry_ts_epoch), int(t.entry_ts_epoch) + 7200, t.entry_price) or {})
    p = pd.DataFrame(out, index=df_.index)
    return pd.concat([df_, p], axis=1)


base = add_path(g)
cand = add_path(g[mask])


def arm(df_, label):
    """같은 예산: 하루 20건 상한(유동성 우선)."""
    take = df_.groupby("day_kst", group_keys=False).head(BUDGET)
    tr = take[take["day_kst"] < TRAIN_END]
    te = take[take["day_kst"] >= TRAIN_END]
    return {"label": label, "all": {**stats(take["pnl_pct"]), "ci95": boot(take),
                                    "excl_top3": r(np.mean(sorted(take["pnl_pct"], reverse=True)[3:]))},
            "train": stats(tr["pnl_pct"]), "test": stats(te["pnl_pct"]),
            "n_per_day": r(len(take) / take["day_kst"].nunique(), 2),
            "days_used": int(take["day_kst"].nunique())}, take


A = arm(base, "A_현행GEN3")
B = arm(cand, "B_후보(갭≤0.2 & 낙폭≥-2 & 09-11 제외)")


def capture(df_, label):
    by = {}
    for t in df_.itertuples(index=False):
        by.setdefault(t.symbol, []).append(int(t.entry_ts_epoch))
    cap, lead = 0, []
    for row in ev.itertuples(index=False):
        hits = [x for x in by.get(row.symbol, []) if row.onset_ep - 3600 <= x <= row.onset_ep + 300]
        if hits:
            cap += 1
            pre = [row.onset_ep - x for x in hits if x <= row.onset_ep]
            if pre:
                lead.append(min(pre) / 60)
    return {"arm": label, "entries": len(df_), "events": len(ev), "captured": cap,
            "capture_rate_pct": r(100 * cap / len(ev), 2),
            "capture_per_100_entries": r(100 * cap / max(len(df_), 1), 2),
            "lead_median_min": r(np.median(lead)) if lead else None, "lead_n": len(lead)}


def upside(df_tr, df_te, label):
    pred = df_tr["mfe"].median()
    err = (df_te["mfe"] - pred).abs()
    return {"arm": label, "predicted_mfe_median_train": r(pred), "realized_mfe_median_test": r(df_te["mfe"].median()),
            "mae_test_pp": r(err.mean()), "n_test": int(df_te["mfe"].notna().sum())}


trA = base[base["day_kst"] < TRAIN_END]
teA = base[base["day_kst"] >= TRAIN_END]
trB = cand[cand["day_kst"] < TRAIN_END]
teB = cand[cand["day_kst"] >= TRAIN_END]

out = {
    "candidate": {
        "name": "UP_GEN3_EARLY_SELECT_R1",
        "rule": "기존 GEN3 신호 중 ① 진입가가 신호봉 종가 대비 +0.20% 초과로 밀리면 취소, "
                "② KST 09:00~11:59 신호 제외, ③ 60분 낙폭이 -2.0%보다 깊은 신호 제외",
        "rationale": "1,223건 해부에서 (a) 갭>0.2% 620건 평균 -0.223%(승률 39.4%)로 손실 덩어리, "
                     "(b) 09~11시 신호 153건 평균 -0.804%(PF 0.30), (c) -2%보다 깊은 낙폭 구간이 개선 없음",
        "status": "제안·미등록(사전등록 필요). 판정은 등록 이후 신규 표본에서만.",
    },
    "same_budget": {"A": A[0], "B": B[0],
                    "note": "원장은 이미 운영 선택이 끝난 결과라 '취소분을 다음 후보로 채우는' 대체 효과는 반영되지 않는다. "
                            "B의 건수는 하루 20건 상한 안에서 유지되나, 후보가 20건 미만인 날(11-21 9건 등)은 덜 채운다."},
    "capture": [capture(A[1], "A_현행GEN3"), capture(B[1], "B_후보")],
    "lead_time": {
        "A": {"share_hit_2pct_pct": r(100 * base["first2_min"].notna().mean(), 2),
              "median_min_to_2pct": r(base["first2_min"].median())},
        "B": {"share_hit_2pct_pct": r(100 * cand["first2_min"].notna().mean(), 2),
              "median_min_to_2pct": r(cand["first2_min"].median())},
        "note": "진입 시각 기준 +2% 첫 터치까지 분(작을수록 빠름).",
    },
    "upside_error": [upside(trA, teA, "A_현행"), upside(trB, teB, "B_후보")],
    "mfe_mae": {
        "A": {"mfe_mean": r(base["mfe"].mean()), "mfe_median": r(base["mfe"].median()),
              "mae_mean": r(base["mae"].mean()), "mae_median": r(base["mae"].median())},
        "B": {"mfe_mean": r(cand["mfe"].mean()), "mfe_median": r(cand["mfe"].median()),
              "mae_mean": r(cand["mae"].mean()), "mae_median": r(cand["mae"].median())},
    },
    "preserve_remove": {
        "kept_n": int(len(cand)), "kept_share_pct": r(100 * len(cand) / len(base), 2),
        "win_preservation_pct": r(100 * cand["win"].sum() / base["win"].sum(), 2),
        "loss_removal_pct": r(100 * (~cand["win"]).sum() / (~base["win"]).sum(), 2),
    },
    "by_day": [{"day": d_, "base": stats(gg["pnl_pct"]), "cand": stats(gg[mask.loc[gg.index]]["pnl_pct"])}
               for d_, gg in base.groupby("day_kst")],
    "folds": [],
    "verdict": "인샘플 후보. 조건 3개를 같은 표본에서 고른 다중비교 위험이 있어 승격 근거가 아니다. "
               "사전등록 Shadow(신규 신호)에서 성숙 200건·일별 블록 10개를 채운 뒤에만 판정.",
}
folds = [["2026-11-20", "2026-11-21", "2026-11-22"], ["2026-11-23", "2026-11-24"], ["2026-11-25", "2026-11-26"]]
for i, f in enumerate(folds):
    sub = base[base["day_kst"].isin(f)]
    sc = sub[mask.loc[sub.index]]
    out["folds"].append({"fold": i + 1, "days": f, "base": stats(sub["pnl_pct"]), "cand": stats(sc["pnl_pct"])})

json.dump(out, open(os.path.join(OUT, "candidate.json"), "w"), ensure_ascii=False, indent=1, default=str)
print(json.dumps(out, ensure_ascii=False, indent=1, default=str)[:6000])
