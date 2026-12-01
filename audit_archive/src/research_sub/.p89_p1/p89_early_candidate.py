#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""89차 P1 — 3단계: 최근 누락 급등 + 손실 거래 재사용 → 조기 선별 개선 후보 1개.

1) 1분봉 전 종목에서 "+5%/60분 급등 사건"을 정의하고, 기존 GEN3 원장이 사전(60분 내) 포착한 사건과
   누락한 사건을 나눈다. 두 집단의 **급등 직전 상태**를 비교해 누락의 구조를 찾는다.
2) GEN3 규칙을 1분봉으로 재구성(재현율 검증: 원장 신호와 대조)한 뒤, **같은 예산(20건/일)·같은 우선순위
   (60분 거래대금 상위)** 로 (A) 현행 GEN3 와 (B) 개선 후보를 나란히 시뮬레이션한다.
3) 학습 11-18~11-23 / 시험 11-24~11-26 로 나눠 포착률·선행시간·예상 상승률 오차·비용차감 손익을 비교.

산출: research/.p89_p1/early_candidate.json
읽기 전용. 원장·운영 파일 쓰기 0건.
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
FEE, SLIP = 0.0005, 0.0005
random.seed(89)
TRAIN_END = "2026-11-24"     # 시험 시작일(학습은 이 전날까지)
BUDGET = 20
COOLDOWN_MIN = 30
HOLD_MIN = 120
TURN_MIN = 1e7
EVENT_PCT = 5.0


def r(x, k=4):
    if x is None:
        return None
    try:
        v = float(x)
    except Exception:
        return None
    return None if math.isnan(v) or math.isinf(v) else round(v, k)


def net(entry, exit_):
    return (exit_ * (1 - FEE) * (1 - SLIP)) / (entry * (1 + FEE) * (1 + SLIP)) * 100 - 100


def stats(xs):
    xs = [float(x) for x in xs if x is not None]
    n = len(xs)
    if not n:
        return {"n": 0}
    g = sum(x for x in xs if x > 0)
    l = -sum(x for x in xs if x <= 0)
    return {"n": n, "wins": sum(1 for x in xs if x > 0), "win_rate": r(100 * sum(1 for x in xs if x > 0) / n, 2),
            "mean_pct": r(np.mean(xs)), "median_pct": r(np.median(xs)), "sum_pct": r(sum(xs), 3),
            "pf": r(g / l, 3) if l else None}


def boot(df_, col, B=2000):
    grp = [g[col].to_numpy() for _, g in df_.dropna(subset=[col]).groupby("day")]
    if len(grp) < 2:
        return None
    ms = []
    for _ in range(B):
        pick = [grp[random.randrange(len(grp))] for _ in range(len(grp))]
        ms.append(np.concatenate(pick).mean())
    ms.sort()
    return [r(ms[int(0.025 * B)]), r(ms[int(0.975 * B)])]


# ── 1분봉 로드 ────────────────────────────────────────────────
con = sqlite3.connect(f"file:{UP_DB}?mode=ro", uri=True, timeout=90)
con.execute("pragma busy_timeout=90000")
bars = pd.read_sql_query("select market, ts_utc, open, high, low, close, volume from candles_1m", con)
con.close()
bars["ep"] = pd.to_datetime(bars["ts_utc"], utc=True).dt.tz_localize(None).astype("datetime64[s]").astype("int64")
bars = bars.sort_values(["market", "ep"]).reset_index(drop=True)
bars = bars[bars["ep"] >= int(datetime(2026, 11, 18, 0, 0, tzinfo=KST).timestamp())]
print("bars", len(bars), bars["market"].nunique(), flush=True)

FEAT_ROWS = []
CAND_ROWS = []
EVENTS = []

for m, g in bars.groupby("market", sort=False):
    g = g.drop_duplicates("ep").set_index("ep")
    if len(g) < 200:
        continue
    grid = pd.RangeIndex(int(g.index.min()), int(g.index.max()) + 1, 60)
    c = g["close"].reindex(grid).ffill()
    h = g["high"].reindex(grid).ffill()
    lo = g["low"].reindex(grid)
    o = g["open"].reindex(grid)
    v = g["volume"].reindex(grid).fillna(0.0)
    obs = g["close"].reindex(grid).notna().to_numpy()
    day = (grid.to_numpy() + 9 * 3600) // 86400
    gdf = pd.DataFrame({"c": c, "h": h, "lo": lo, "v": v}, index=grid)
    dayser = pd.Series(day, index=grid)
    cum_h = gdf["h"].groupby(dayser).cummax()
    cum_l = gdf["lo"].groupby(dayser).cummin()
    pos = (gdf["c"] - cum_l) / (cum_h - cum_l).replace(0, np.nan)
    ret60 = gdf["c"] / gdf["c"].shift(60) - 1
    ret15 = gdf["c"] / gdf["c"].shift(15) - 1
    ret5 = gdf["c"] / gdf["c"].shift(5) - 1
    tv60 = (g["close"] * g["volume"]).reindex(grid).fillna(0).rolling(60, min_periods=20).sum()
    vol_accel = v.rolling(5).mean() / v.shift(5).rolling(30).mean()
    upshare = (gdf["c"].diff() > 0).rolling(30).mean()
    # 당일 고점 이후 경과(분)
    msh = pd.Series(np.arange(len(grid)), index=grid) - pd.Series(np.where(gdf["h"].to_numpy() >= cum_h.to_numpy(), np.arange(len(grid)), np.nan), index=grid).ffill()
    # 급등 사건: 향후 60분 내 +5% (시간 기준)
    rev = gdf["h"][::-1]
    fwdmax = rev.rolling(60).max()[::-1]
    ev = ((fwdmax / gdf["c"] - 1) * 100 >= EVENT_PCT) & obs & (gdf["c"] >= 10) & (tv60 >= TURN_MIN)
    ev_idx = np.where(ev.fillna(False).to_numpy())[0]
    last = -10**9
    keep = []
    for i in ev_idx:
        if grid[i] - last >= 120 * 60:
            keep.append(i)
            last = grid[i]
    for i in keep:
        EVENTS.append({"symbol": m, "onset_ep": int(grid[i]),
                       "px": float(gdf["c"].iloc[i]),
                       "ret60": r(ret60.iloc[i] * 100), "ret15": r(ret15.iloc[i] * 100),
                       "ret5": r(ret5.iloc[i] * 100), "pos": r(pos.iloc[i]),
                       "msh": r(msh.iloc[i], 1), "vol_accel": r(vol_accel.iloc[i]),
                       "upshare": r(upshare.iloc[i]), "tv60": r(tv60.iloc[i], 0)})
    # 후보(신호) 산출 — GEN3 규칙
    minute_of_day = (grid.to_numpy() + 9 * 3600) % 86400 // 60
    cand = ((pos <= 0.15) & (ret60 <= -0.015) & (tv60 >= TURN_MIN) & (gdf["c"] >= 10)
            & (minute_of_day >= 60) & obs)
    ci = np.where(cand.fillna(False).to_numpy())[0]
    last = -10**9
    for i in ci:
        if grid[i] - last < COOLDOWN_MIN * 60:
            continue
        last = grid[i]
        CAND_ROWS.append({"symbol": m, "ep": int(grid[i]), "close": float(gdf["c"].iloc[i]),
                          "tv60": float(tv60.iloc[i]), "ret60": float(ret60.iloc[i] * 100),
                          "ret15": float(ret15.iloc[i] * 100) if pd.notna(ret15.iloc[i]) else None,
                          "ret5": float(ret5.iloc[i] * 100) if pd.notna(ret5.iloc[i]) else None,
                          "pos": float(pos.iloc[i]), "minute_of_day": int(minute_of_day[i]),
                          "msh": float(msh.iloc[i]) if pd.notna(msh.iloc[i]) else None,
                          "vol_accel": float(vol_accel.iloc[i]) if pd.notna(vol_accel.iloc[i]) else None,
                          "upshare": float(upshare.iloc[i]) if pd.notna(upshare.iloc[i]) else None,
                          "px_next": float(o.iloc[i + 1]) if i + 1 < len(o) and pd.notna(o.iloc[i + 1]) else None})
    FEAT_ROWS.append(m)

cand = pd.DataFrame(CAND_ROWS)
cand["day"] = pd.to_datetime(cand["ep"] + 9 * 3600, unit="s").dt.strftime("%Y-%m-%d")
print("candidates", len(cand), "events", len(EVENTS), flush=True)

# ── 청산 수익(다음 봉 시가 진입 → +120분 종가) ─────────────────
close_by = {}
open_by = {}
for m, g in bars.groupby("market", sort=False):
    close_by[m] = (g["ep"].to_numpy(), g["close"].to_numpy())
    open_by[m] = (g["ep"].to_numpy(), g["open"].to_numpy())


def exit_at(m, ts, minutes=HOLD_MIN):
    ep, c = close_by[m]
    j = int(np.searchsorted(ep, ts + minutes * 60, side="right")) - 1
    if j < 0 or ep[j] < ts + (minutes - 15) * 60:
        return None
    return float(c[j])


cand["entry_ep"] = cand["ep"] + 60
cand["entry_px"] = cand["px_next"].fillna(cand["close"])
cand["exit_px"] = [exit_at(m, int(t), HOLD_MIN) for m, t in zip(cand["symbol"], cand["entry_ep"])]
cand["pnl"] = [net(a, b) if (b is not None and a and a > 0) else None
               for a, b in zip(cand["entry_px"], cand["exit_px"])]
cand = cand.dropna(subset=["pnl"]).reset_index(drop=True)
print("cand with pnl", len(cand), flush=True)


def run_arm(df_, mask, label):
    sub = df_[mask].sort_values(["day", "tv60"], ascending=[True, False]).copy()
    take = sub.groupby("day").head(BUDGET)
    return take


def arm_metrics(take):
    return {**stats(take["pnl"]), "ci95": boot(take, "pnl"),
            "excl_top3": r(np.mean(sorted(take["pnl"], reverse=True)[3:])) if len(take) > 3 else None}


# ── 재현율 검증: 재구성 신호 vs 실제 원장 ────────────────────────
td = pd.read_pickle(os.path.join(OUT, "trades.pkl"))
g3 = td[td.book == "GEN3"].copy()
g3["entry_ep"] = g3["entry_ts_epoch"].astype("int64")
hit = 0
tot = 0
for t in g3.itertuples(index=False):
    if pd.isna(t.signal_bar_epoch):
        continue
    tot += 1
    c = cand[(cand["symbol"] == t.symbol) & (cand["ep"].between(int(t.signal_bar_epoch) - 600, int(t.signal_bar_epoch) + 600))]
    if len(c):
        hit += 1
repro = {"ledger_entries": tot, "matched_within_10min": hit, "match_pct": r(100 * hit / tot, 2)}

A_arm = run_arm(cand, pd.Series(True, index=cand.index), "A")
A_train = A_arm[A_arm["day"] < TRAIN_END]
A_test = A_arm[A_arm["day"] >= TRAIN_END]

# ── 개선 후보 탐색(학습 구간) ───────────────────────────────────
variants = {
    "V1_09-11시 제외": ~cand["minute_of_day"].between(540, 660),
    "V2_당일고점 후 300분 이상": cand["msh"] >= 300,
    "V3_ret60 ≥ -3.5%": cand["ret60"] >= -3.5,
    "V4_5분 거래량가속 ≥1.0": cand["vol_accel"] >= 1.0,
    "V5_15분 낙폭 ≥ -1.5%": cand["ret15"] >= -1.5,
    "V6_V2+V3": (cand["msh"] >= 300) & (cand["ret60"] >= -3.5),
    "V7_V2+09-11 제외": (cand["msh"] >= 300) & (~cand["minute_of_day"].between(540, 660)),
}
variant_report = {}
for name, mask in variants.items():
    tk = run_arm(cand, mask, name)
    tr = tk[tk["day"] < TRAIN_END]
    te = tk[tk["day"] >= TRAIN_END]
    variant_report[name] = {"train": arm_metrics(tr), "test": arm_metrics(te),
                            "n_per_day_train": r(len(tr) / max(tr["day"].nunique(), 1), 2),
                            "n_per_day_test": r(len(te) / max(te["day"].nunique(), 1), 2)}
    print(name, variant_report[name]["train"].get("mean_pct"), variant_report[name]["test"].get("mean_pct"), flush=True)

base_train = arm_metrics(A_train)
base_test = arm_metrics(A_test)

# 선택: 학습 구간 개선폭이 가장 큰 후보(사전 규칙: 학습 평균 − 기준 평균 최대, 표본 60건 이상)
elig = {k: v for k, v in variant_report.items() if v["train"]["n"] >= 60}
best = max(elig.items(), key=lambda kv: (kv[1]["train"]["mean_pct"] - base_train["mean_pct"]))[0] if elig else None
B_mask = variants[best]
B_arm = run_arm(cand, B_mask, "B")
print("BEST", best, flush=True)

# ── 포착률(급등 사건) 비교 ─────────────────────────────────────
ev = pd.DataFrame(EVENTS)
ev["day"] = pd.to_datetime(ev["onset_ep"] + 9 * 3600, unit="s").dt.strftime("%Y-%m-%d")
ev = ev[(ev["onset_ep"] >= int(datetime(2026, 11, 18, 0, 0, tzinfo=KST).timestamp()))]


def capture(entries, label, window_pre=3600, window_post=300):
    e = ev.copy()
    by_sym = {}
    for t in entries.itertuples(index=False):
        by_sym.setdefault(t.symbol, []).append(int(t.entry_ep))
    cap, lead = [], []
    for row in e.itertuples(index=False):
        arr = by_sym.get(row.symbol, [])
        hit_ = [x for x in arr if row.onset_ep - window_pre <= x <= row.onset_ep + window_post]
        if hit_:
            cap.append(1)
            pre = [row.onset_ep - x for x in hit_ if x <= row.onset_ep]
            if pre:
                lead.append(min(pre) / 60.0)
        else:
            cap.append(0)
    return {"arm": label, "events": len(e), "captured": int(sum(cap)),
            "capture_rate_pct": r(100 * sum(cap) / max(len(e), 1), 2),
            "lead_median_min": r(np.median(lead)) if lead else None,
            "lead_mean_min": r(np.mean(lead)) if lead else None,
            "lead_n": len(lead)}


cap_rows = [capture(A_arm, "A_현행GEN3(재구성)"), capture(B_arm, f"B_{best}")]
cap_rows.append(capture(g3, "실제 원장 GEN3(1,318건)"))

# ── 예상 상승률 오차(대체 측정) ─────────────────────────────────
def mfe_of(df_):
    vals = []
    for t in df_.itertuples(index=False):
        m = t.symbol
        ep, c = close_by[m]
        a = int(np.searchsorted(ep, int(t.entry_ep), side="left"))
        b = int(np.searchsorted(ep, int(t.entry_ep) + HOLD_MIN * 60, side="right"))
        if b <= a:
            continue
        vals.append((max(c[a:b]) / t.entry_px - 1) * 100)
    return np.array(vals)


for df_ in (A_arm, B_arm):
    df_["mfe"] = np.nan
mf_tr = {}
A_tr = A_arm[A_arm["day"] < TRAIN_END].copy()
B_tr = B_arm[B_arm["day"] < TRAIN_END].copy()
A_te = A_arm[A_arm["day"] >= TRAIN_END].copy()
B_te = B_arm[B_arm["day"] >= TRAIN_END].copy()
for tag, d_ in (("A_tr", A_tr), ("B_tr", B_tr), ("A_te", A_te), ("B_te", B_te)):
    d_["mfe"] = mfe_of(d_)

mae_A = r(np.mean(np.abs(A_te["mfe"] - A_tr["mfe"].median())))
mae_B = r(np.mean(np.abs(B_te["mfe"] - B_tr["mfe"].median())))

result = {
    "meta": {"period": "2026-11-18~2026-11-26", "train": "11-18~11-23", "test": "11-24~11-26",
             "budget": f"{BUDGET}건/일, 30분 쿨다운, 우선순위=60분 거래대금 상위",
             "cost_pct": 0.1999, "entry": "다음 1분봉 시가", "exit": "120분 뒤 종가",
             "event_def": "+5%/60분 급등, 종목당 120분 비중복, 가격≥10원·60분 거래대금≥1천만원"},
    "reconstruction_check": repro,
    "candidate_pool": {"n": int(len(cand)), "per_day": {k: int(v) for k, v in cand.groupby("day").size().items()}},
    "arms": {"A_baseline": {"all": arm_metrics(A_arm), "train": base_train, "test": base_test},
             "B_best": {"name": best, "all": arm_metrics(B_arm),
                        "train": arm_metrics(B_arm[B_arm["day"] < TRAIN_END]),
                        "test": arm_metrics(B_arm[B_arm["day"] >= TRAIN_END])}},
    "variants": variant_report,
    "capture": cap_rows,
    "upside_error_proxy": {"predicted_train_median_mfe_A": r(A_tr["mfe"].median()),
                           "predicted_train_median_mfe_B": r(B_tr["mfe"].median()),
                           "mae_test_A": mae_A, "mae_test_B": mae_B,
                           "note": "예상 상승률 필드가 없어 '학습구간 실현 MFE 중앙값'을 예측값으로 고정한 대체 측정(참고용)."},
    "missed_surge_profile": {},
    "picked_surge_profile": {},
}

# 누락 vs 포착 급등의 직전 상태 비교
led = g3.copy()
def is_captured(row):
    sub = led[(led["symbol"] == row.symbol)]
    return ((sub["entry_ts_epoch"] >= row.onset_ep - 3600) & (sub["entry_ts_epoch"] <= row.onset_ep + 300)).any()


ev2 = ev.copy()
ev2["captured"] = [is_captured(row) for row in ev2.itertuples(index=False)]
cols = ["ret60", "ret15", "ret5", "pos", "msh", "vol_accel", "upshare"]
for cname in cols:
    a = ev2.loc[ev2["captured"], cname].astype(float)
    b = ev2.loc[~ev2["captured"], cname].astype(float)
    result["picked_surge_profile"][cname] = {"captured_mean": r(a.mean()), "captured_median": r(a.median()),
                                             "missed_mean": r(b.mean()), "missed_median": r(b.median())}
result["event_counts"] = {"events": int(len(ev2)), "captured_by_ledger": int(ev2["captured"].sum()),
                          "missed": int((~ev2["captured"]).sum()),
                          "by_day": {k: int(v) for k, v in ev2.groupby("day").size().items()}}

json.dump(result, open(os.path.join(OUT, "early_candidate.json"), "w"), ensure_ascii=False, indent=1, default=str)
cand.to_pickle(os.path.join(OUT, "candidates.pkl"))
print(json.dumps(result, ensure_ascii=False, indent=1, default=str)[:5000])
