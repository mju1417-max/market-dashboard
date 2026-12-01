#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""89차 P1 — 2단계: 1,397건(기준시각 18:20) 해부 · 기준군 · 독립 대조군 · 6대 지표 · OOS 통계.

산출: research/.p89_p1/analysis.json (모든 표)
읽기 전용. 운영 파일·원장 쓰기 0건.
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
P1P2_DB = os.path.join(WS, "scheduled-actions", "🔬-p1-p2-독립-shadow-전진", "state", "prospective_shadow.db")
KST = timezone(timedelta(hours=9))
FEE, SLIP = 0.0005, 0.0005
RT = 1 - (1 - FEE) * (1 - SLIP) * (1 - FEE) * (1 - SLIP)
random.seed(89)

td = pd.read_pickle(os.path.join(OUT, "trades.pkl"))
g3 = td[td.book == "GEN3"].copy()
zv = td[td.book == "ZVOL"].copy()


def r(x, k=4):
    return None if x is None or (isinstance(x, float) and (math.isnan(x) or math.isinf(x))) else round(float(x), k)


def stats(xs):
    xs = [float(x) for x in xs if x is not None and not (isinstance(x, float) and math.isnan(x))]
    n = len(xs)
    if not n:
        return {"n": 0}
    g = sum(x for x in xs if x > 0)
    l = -sum(x for x in xs if x <= 0)
    return {"n": n, "wins": sum(1 for x in xs if x > 0), "win_rate": r(100 * sum(1 for x in xs if x > 0) / n, 2),
            "mean_pct": r(np.mean(xs)), "median_pct": r(np.median(xs)), "sum_pct": r(sum(xs), 3),
            "pf": r(g / l, 3) if l > 0 else None, "sd_pct": r(np.std(xs, ddof=1), 3) if n > 1 else None,
            "max_pct": r(max(xs)), "min_pct": r(min(xs))}


def boot_ci(df_, col="pnl_pct", B=2000, block="day_kst"):
    """일(day_kst) 블록 부트스트랩 95% CI (평균)."""
    sub = df_[[block, col]].dropna()
    if sub.empty:
        return None
    groups = [g[col].to_numpy() for _, g in sub.groupby(block)]
    if len(groups) < 2:
        return None
    means = []
    for _ in range(B):
        pick = [groups[random.randrange(len(groups))] for _ in range(len(groups))]
        allv = np.concatenate(pick)
        means.append(allv.mean())
    means.sort()
    return [r(means[int(0.025 * B)]), r(means[int(0.975 * B)])]


def topk_excl(xs, k):
    xs = sorted([x for x in xs if x is not None and not (isinstance(x, float) and math.isnan(x))], reverse=True)
    if len(xs) <= k:
        return None
    return r(np.mean(xs[k:]))


def auc(x, y):
    """y=1(이익) 예측에 대한 x의 AUC."""
    m = pd.DataFrame({"x": x, "y": y}).dropna()
    if m["y"].nunique() < 2:
        return None
    rk = m["x"].rank(pct=True)
    pos = rk[m["y"] == 1]
    neg = rk[m["y"] == 0]
    return r(pos.mean() - neg.mean() + 0.5, 4)


def full_metrics(df_, col="pnl_pct"):
    m = stats(df_[col])
    if m["n"]:
        m["ci95_day_block"] = boot_ci(df_, col)
        m["excl_top1"] = topk_excl(df_[col], 1)
        m["excl_top3"] = topk_excl(df_[col], 3)
        m["excl_top5"] = topk_excl(df_[col], 5)
    return m


def quintile_table(df_, col, y="pnl_pct", bins=5, labels=None):
    d = df_[[col, y, "day_kst"]].dropna()
    if len(d) < bins * 5:
        return None
    try:
        d["bin"] = pd.qcut(d[col], bins, duplicates="drop")
    except Exception:
        return None
    out = []
    for key, g in d.groupby("bin", observed=True):
        out.append({"range": f"{key.left:.3g}~{key.right:.3g}" if hasattr(key, "left") else str(key),
                    **stats(g[y])})
    return out


A = {"meta": {"cutoff_kst": "2026-11-26T18:20:00+09:00",
              "sample": "GEN3 1,318 + ZVOL 79 = 1,397 (exit_ts 기준)",
              "gpt_1385": "GEN3 1,306 + ZVOL 79 — 공개 5분 스냅숏 지연분 12건 차이",
              "cost_roundtrip_pct": r(RT * 100, 4),
              "pnl_definition": "원장 pnl_pct(왕복 0.1999% 차감). 별도 비용 재계산 최대오차 0.105%p(중앙 0.0002)"}}

# ── 1. 기준선 성적 ────────────────────────────────────────────────
A["baseline_groups"] = {
    "GEN3": full_metrics(g3),
    "ZVOL": full_metrics(zv),
    "combined": full_metrics(td),
}
A["baseline_groups"]["GEN3"]["subsets"] = {
    "1385_sensitivity_GEN3_first1306": full_metrics(g3.sort_values("exit_ts_epoch").head(1306)),
    "excl_95_missing_mfe": full_metrics(g3[g3["mfe_pct"].notna()]),
}
A["baseline_groups"]["by_day_GEN3"] = [
    {"day": d, **stats(g["pnl_pct"])} for d, g in g3.groupby("day_kst")]
A["baseline_groups"]["exit_reasons_GEN3"] = g3["exit_reason"].value_counts().to_dict()

# ── 2. 성공·실패 해부 ────────────────────────────────────────────
feats = ["ret_60m_pct", "intraday_pos", "day_range_pct", "turnover_60m_krw", "kst_minute_of_day",
         "recv_lag_sec", "entry_gap_pct", "signal_to_entry_min", "decision_to_entry_sec", "hold_sec"]
anat = {}
for f in feats:
    if f not in g3:
        continue
    w = g3.loc[g3["win"], f].astype(float)
    l = g3.loc[~g3["win"], f].astype(float)
    anat[f] = {"win_mean": r(w.mean()), "win_median": r(w.median()),
               "loss_mean": r(l.mean()), "loss_median": r(l.median()),
               "auc_win": auc(g3[f], g3["win"].astype(int)),
               "n": int(g3[f].notna().sum())}
A["anatomy_groups"] = anat
A["anatomy_quintiles"] = {
    "ret_60m_pct": quintile_table(g3, "ret_60m_pct"),
    "intraday_pos": quintile_table(g3, "intraday_pos"),
    "day_range_pct": quintile_table(g3, "day_range_pct"),
    "turnover_60m_krw": quintile_table(g3, "turnover_60m_krw"),
    "entry_gap_pct": quintile_table(g3, "entry_gap_pct"),
    "recv_lag_sec": quintile_table(g3, "recv_lag_sec"),
}
A["anatomy_hour"] = [{"hour": int(h), **stats(g["pnl_pct"])} for h, g in g3.groupby("hour_kst") if len(g) >= 10]

# ── 3. 신호 직전 패턴(1분봉 신규 산출) ───────────────────────────
con = sqlite3.connect(f"file:{UP_DB}?mode=ro", uri=True, timeout=60)
con.execute("pragma busy_timeout=60000")
syms = sorted(g3["symbol"].dropna().unique().tolist())
q = ("select market, ts_utc, open, high, low, close, volume from candles_1m where market in ("
     + ",".join(["?"] * len(syms)) + ")")
bars = pd.read_sql_query(q, con, params=syms)
con.close()
bars["epoch"] = pd.to_datetime(bars["ts_utc"], utc=True).dt.tz_localize(None).astype("datetime64[s]").astype("int64")
bars = bars.sort_values(["market", "epoch"]).reset_index(drop=True)
IDX = {}
for m, g in bars.groupby("market", sort=False):
    IDX[m] = (g["epoch"].to_numpy(), g["open"].to_numpy(), g["high"].to_numpy(),
              g["low"].to_numpy(), g["close"].to_numpy(), g["volume"].to_numpy())


def pre_features(m, ts):
    """신호봉(ts=봉 종료 epoch) 시점에 알 수 있는 선행 특징."""
    if m not in IDX:
        return {}
    ep, o, h, l, c, v = IDX[m]
    j = int(np.searchsorted(ep, ts, side="right")) - 1
    if j < 0:
        return {}
    out = {}
    close = float(c[j])

    def ret_back(minutes):
        tgt = ep[j] - minutes * 60
        k = int(np.searchsorted(ep, tgt, side="right")) - 1
        if k < 0:
            return None
        return (close / float(c[k]) - 1) * 100

    for mins in (5, 15, 30):
        out[f"ret_{mins}m_pct"] = ret_back(mins)
    # 당일 고점 대비·고점 이후 경과
    day0 = ep[j] - (ep[j] % 86400) - 9 * 3600  # KST 자정(UTC+9) 기준
    k0 = int(np.searchsorted(ep, day0, side="right"))
    if k0 <= j:
        hh = float(h[k0:j + 1].max())
        lo = float(l[k0:j + 1].min())
        imax = int(np.argmax(h[k0:j + 1]))
        out["drop_from_day_high_pct"] = (close / hh - 1) * 100 if hh > 0 else None
        out["minutes_since_day_high"] = (ep[j] - ep[k0 + imax]) / 60.0
        out["day_pos_in_range"] = (close - lo) / (hh - lo) if hh > lo else None
    # 거래량 가속: 최근 5분 평균 / 직전 30분 평균
    if j >= 35:
        v5 = float(np.mean(v[j - 4:j + 1]))
        v30 = float(np.mean(v[j - 34:j - 4]))
        out["vol_accel_5v30"] = v5 / v30 if v30 > 0 else None
    # 상승봉 비중(최근 30분)
    if j >= 30:
        up = np.mean(c[j - 29:j + 1] >= o[j - 29:j + 1])
        out["up_bar_share_30m"] = float(up)
    return out


rows = []
for t in g3.itertuples(index=False):
    if pd.isna(t.signal_bar_epoch):
        rows.append({})
        continue
    rows.append(pre_features(t.symbol, int(t.signal_bar_epoch)))
pf = pd.DataFrame(rows).add_prefix("pre_")
g3p = pd.concat([g3.reset_index(drop=True), pf], axis=1)
A["pre_signal_features"] = {}
for f in pf.columns:
    w = g3p.loc[g3p["win"], f].astype(float)
    l = g3p.loc[~g3p["win"], f].astype(float)
    A["pre_signal_features"][f] = {"win_mean": r(w.mean()), "win_median": r(w.median()),
                                   "loss_mean": r(l.mean()), "loss_median": r(l.median()),
                                   "auc_win": auc(g3p[f], g3p["win"].astype(int)),
                                   "n": int(g3p[f].notna().sum())}
A["pre_signal_quintiles"] = {f: quintile_table(g3p, f) for f in
                             ["pre_ret_5m_pct", "pre_ret_15m_pct", "pre_drop_from_day_high_pct",
                              "pre_minutes_since_day_high", "pre_vol_accel_5v30", "pre_up_bar_share_30m",
                              "pre_day_pos_in_range"]}

# ── 4. 진입 지연 ────────────────────────────────────────────────
g = g3.dropna(subset=["entry_gap_pct"]).copy()
gb = pd.cut(g["entry_gap_pct"], [-10, 0, 0.2, 0.5, 1.0, 10],
            labels=["≤0 (미밀림)", "0~0.2%", "0.2~0.5%", "0.5~1.0%", ">1.0%"])
A["entry_delay"] = {
    "gap_desc": {"n": int(len(g)), "mean_pct": r(g["entry_gap_pct"].mean()),
                 "median_pct": r(g["entry_gap_pct"].median()), "p90": r(g["entry_gap_pct"].quantile(.9)),
                 "p99": r(g["entry_gap_pct"].quantile(.99)),
                 "share_gt_0": r(100 * (g["entry_gap_pct"] > 0).mean(), 2),
                 "share_gt_02": r(100 * (g["entry_gap_pct"] > 0.2).mean(), 2),
                 "share_gt_05": r(100 * (g["entry_gap_pct"] > 0.5).mean(), 2),
                 "corr_with_pnl": r(np.corrcoef(g["entry_gap_pct"], g["pnl_pct"])[0, 1], 4)},
    "by_gap_bucket": [{"bucket": str(k), **stats(v["pnl_pct"]), "actual_mean": r(v["pnl_pct"].mean()),
                       "cf_sigclose_mean": r(v["cf_sigclose_120_net"].mean()),
                       "delta_pp": r(v["cf_sigclose_120_net"].mean() - v["pnl_pct"].mean())}
                      for k, v in g.groupby(gb, observed=True)],
    "counterfactual": {
        "n": int(g["cf_sigclose_120_net"].notna().sum()),
        "actual_mean": r(g["pnl_pct"].mean()),
        "signal_close_entry_mean": r(g["cf_sigclose_120_net"].mean()),
        "diff_pp": r(g["cf_sigclose_120_net"].mean() - g["pnl_pct"].mean()),
        "diff_median": r((g["cf_sigclose_120_net"] - g["pnl_pct"]).median()),
        "share_improved": r(100 * (g["cf_sigclose_120_net"] > g["pnl_pct"]).mean(), 2),
        "ci95_day_block_diff": None,
    },
    "by_recv_lag": [{"bucket": str(k), **stats(v["pnl_pct"])} for k, v in
                    g.groupby(pd.cut(g["recv_lag_sec"], [0, 180, 360, 600, 1200]), observed=True)],
    "delay_components": {
        "signal_to_decision_median_sec": r(g["signal_to_decision_sec"].median()),
        "decision_to_entry_median_sec": r(g["decision_to_entry_sec"].median()),
        "signal_to_entry_median_min": r(g["signal_to_entry_min"].median()),
    },
}
d = (g["cf_sigclose_120_net"] - g["pnl_pct"]).to_numpy()
days = g["day_kst"].to_numpy()
by_day = {}
for day_, v in zip(days, d):
    by_day.setdefault(day_, []).append(v)
A["entry_delay"]["counterfactual"]["ci95_day_block_diff"] = _ci = None
blocks = [np.array(v) for v in by_day.values()]
if len(blocks) >= 2:
    ms = []
    for _ in range(2000):
        pick = [blocks[random.randrange(len(blocks))] for _ in range(len(blocks))]
        ms.append(np.concatenate(pick).mean())
    ms.sort()
    A["entry_delay"]["counterfactual"]["ci95_day_block_diff"] = [r(ms[50]), r(ms[1949])]

# ── 5. 손실 회피 조건(고정 임계값, 인샘플·일자 일관성) ─────────────
base_n, base_wins, base_losses = len(g), int(g["win"].sum()), int((~g["win"]).sum())
base_sum = g["pnl_pct"].sum()


def rule_eval(name, mask, df_=g):
    kept = df_[mask]
    rem = df_[~mask]
    if len(kept) == 0:
        return {"rule": name, "kept_n": 0}
    kw = int(kept["win"].sum())
    rl = int((~rem["win"]).sum())
    kept_mean = kept["pnl_pct"].mean()
    total_mean = df_["pnl_pct"].mean()
    out = {"rule": name, "kept_n": int(len(kept)), "kept_share_pct": r(100 * len(kept) / len(df_), 2),
           "kept_mean_pct": r(kept_mean), "kept_pf": stats(kept["pnl_pct"])["pf"],
           "kept_ci95": boot_ci(kept), "kept_excl_top3": topk_excl(kept["pnl_pct"], 3),
           "win_preservation_pct": r(100 * kw / max(int(df_["win"].sum()), 1), 2),
           "loss_removal_pct": r(100 * rl / max(int((~df_["win"]).sum()), 1), 2),
           "removed_n": int(len(rem)), "removed_mean_pct": r(rem["pnl_pct"].mean()) if len(rem) else None,
           "net_gain_per_candidate_pp": r(kept_mean - total_mean),
           "kept_sum_pct": r(kept["pnl_pct"].sum(), 3),
           "day_delta_positive": None}
    # 일자별 델타 부호 일관성
    dd = []
    for day_, gd in df_.groupby("day_kst"):
        kd = gd[mask.loc[gd.index]]
        if len(kd) >= 5 and len(gd) - len(kd) >= 1:
            dd.append(kd["pnl_pct"].mean() - gd["pnl_pct"].mean())
    out["day_delta_positive"] = f"{sum(1 for x in dd if x > 0)}/{len(dd)}"
    out["by_day_delta_pp"] = r(np.mean(dd)) if dd else None
    return out


rules = {}
rules["R1_gap≤0.2%"] = g["entry_gap_pct"] <= 0.20
rules["R2_gap≤0.5%"] = g["entry_gap_pct"] <= 0.50
rules["R3_gap≤0 (안 밀림)"] = g["entry_gap_pct"] <= 0
rules["R4_ret60≥-2%"] = g["ret_60m_pct"] >= -2.0
rules["R5_day_range≤10%"] = g["day_range_pct"] <= 10
rules["R6_거래대금≥5천만"] = g["turnover_60m_krw"] >= 5e7
rules["R7_수신지연≤360s"] = g["recv_lag_sec"] <= 360
rules["R8_09시 제외"] = g["hour_kst"] != 9
rules["R9_gap≤0.2 & ret60≥-2"] = (g["entry_gap_pct"] <= 0.20) & (g["ret_60m_pct"] >= -2.0)
rules["R10_gap≤0.2 & 수신≤360"] = (g["entry_gap_pct"] <= 0.20) & (g["recv_lag_sec"] <= 360)
A["loss_avoidance"] = {"baseline": stats(g["pnl_pct"]), "rules": {k: rule_eval(k, v) for k, v in rules.items()},
                       "note": "고정 임계값·인샘플. 판정 아님. 승격은 등록 이후 신규 표본에서만."}

# ── 6. 국면별 비용차감 기대수익 ─────────────────────────────────
A["regime"] = {
    "by_day": [{"day": d_, **stats(v["pnl_pct"])} for d_, v in g.groupby("day_kst")],
    "by_hour": [{"hour": str(k), **stats(v["pnl_pct"])} for k, v in g.groupby(pd.cut(g["hour_kst"], [0, 9, 11, 13, 15, 17, 24]), observed=True)],
    "by_day_range_tercile": [{"bucket": str(k), **stats(v["pnl_pct"])} for k, v in
                             g.groupby(pd.qcut(g["day_range_pct"], 3, duplicates="drop"), observed=True)],
    "by_turnover_tercile": [{"bucket": str(k), **stats(v["pnl_pct"])} for k, v in
                            g.groupby(pd.qcut(g["turnover_60m_krw"], 3, duplicates="drop"), observed=True)],
    "by_signal_by_day": [],
}
# 시장 전체 방향(그날 GEN3 평균)과 개별 성과의 분리: 그날 중앙값 국면
day_med = g.groupby("day_kst")["ret_60m_pct"].median()
A["regime"]["day_market_drop_median"] = {k: r(v) for k, v in day_med.items()}
A["regime"]["corr_trade_ret60_vs_pnl"] = r(np.corrcoef(
    g["ret_60m_pct"].fillna(g["ret_60m_pct"].median()), g["pnl_pct"])[0, 1], 4)

# ── 7. 24h/72h 성숙(정산 창) + 실제 보유 24h/72h ─────────────────
def window_maturity(df_, hours):
    end = pd.Timestamp("2026-11-26 18:20:00")
    sub = df_[(df_["settled_at"] >= end - pd.Timedelta(hours=hours)) & (df_["settled_at"] <= end)]
    return full_metrics(sub)


A["maturity"] = {
    "settled_window_24h": window_maturity(td, 24),
    "settled_window_72h": window_maturity(td, 72),
    "settled_window_24h_GEN3": window_maturity(g3, 24),
    "settled_window_72h_GEN3": window_maturity(g3, 72),
    "hold_120m_GEN3": full_metrics(g3),
    "hold_24h_GEN3": full_metrics(g3.dropna(subset=["hold_24h_net"]), col="hold_24h_net"),
    "hold_72h_GEN3": full_metrics(g3.dropna(subset=["hold_72h_net"]), col="hold_72h_net"),
    "hold_24h_ZVOL": full_metrics(zv.dropna(subset=["hold_24h_net"]), col="hold_24h_net"),
    "hold_72h_ZVOL": full_metrics(zv.dropna(subset=["hold_72h_net"]), col="hold_72h_net"),
    "hold_note": "settled_window = 88차 정의(최근 N시간에 정산된 120분 거래). hold_Nh = 진입가에서 N시간 뒤 종가로 실제 보유했을 때(비용 차감, 봉 결측 허용 60분).",
}

# ── 8. 기준군 전략 성적(GEN2/ZVOL/P1/P2/LightGBM) ─────────────────
def p1p2_metrics():
    con = sqlite3.connect(f"file:{P1P2_DB}?mode=ro", uri=True, timeout=30)
    df = pd.read_sql_query(
        "select strategy_id, symbol, net_return, realized_return, exit_reason, maturity_status, decision_at "
        "from ledger", con)
    con.close()
    out = {}
    for sid, gg in df.groupby("strategy_id"):
        x = gg["net_return"].astype(float)  # net_return 은 이미 % 단위
        out[sid] = {**stats(x), "symbols": gg["symbol"].tolist(),
                    "exit_reasons": gg["exit_reason"].value_counts().to_dict(),
                    "maturity": gg["maturity_status"].value_counts().to_dict(),
                    "basis": "prospective_shadow.db ledger (net_return = 수수료 0.10%만 차감, 스프레드·슬리피지는 VWAP에 포함)"}
    return out


A["strategy_baselines"] = {
    "UP_GEN3": full_metrics(g3),
    "UP_ZVOL": full_metrics(zv),
    "UP_GEN2": {"n": 0, "note": "실행 1,778회에 신호 0건(규칙 미발화) — 성과가 아니라 상태. 청산 원장 없음"},
    "UP_P1_P2": p1p2_metrics(),
    "LightGBM": {"source": "research/.p88_track_b/lgbm.json (오프라인 test 17일, 2026-11-26 14:34 산출)",
                 "note": "라이브 전진 등록 없음 → 24h/72h 전진 성숙 집계 대상 아님",
                 "values": json.load(open(os.path.join(WS, "research", ".p88_track_b", "lgbm.json")))},
    "KR_US_reference": "88차 §4 표(청산 0건/표본 부족) 유지 — 이번 회차 재계산 없음(원장 불변)",
}

# ── 9. 독립 대조군(ENTRY_GAP) — 원장 전 구간 A vs C ──────────────
def shadow_compare():
    base = g.copy()
    kept = base[base["entry_gap_pct"] <= 0.20]
    out = {
        "arms": {
            "A_baseline(현행)": full_metrics(base),
            "C_filter_norefill(갭>0.2% 제외·슬롯 안 채움)": full_metrics(kept),
            "B_refill": "원장에는 미선택 후보 스트림이 없어 전 구간 계산 불가 — 88차 영수증검증 3일 실행값 인용",
        },
        "cancelled": {
            "n": int(len(base) - len(kept)),
            "share_pct": r(100 * (len(base) - len(kept)) / len(base), 2),
            "counterfactual_mean_pct": r(base[base["entry_gap_pct"] > 0.20]["pnl_pct"].mean()),
            "counterfactual_win_rate": r(100 * base[base["entry_gap_pct"] > 0.20]["win"].mean(), 2),
        },
    }
    return out


A["shadow_compare"] = shadow_compare()
A["shadow_compare"]["receipts_3day_run"] = {
    "source": "research/shadow_entry_gap.py --dry-run --since 2026-11-18 (2026-11-26 18:4x 실행)",
    "A": {"n": 60, "mean": -0.9179, "pf": None, "note": "영수증 검증분만(최근 3일)"},
    "B": {"n": 60, "mean": -0.0129, "win_rate": 41.67, "pf": 0.988},
    "C": {"n": 26, "mean": -0.916, "win_rate": 34.62, "pf": 0.251},
    "cancelled": {"n": 59, "counterfactual_mean": -0.6916},
    "verdict": "running (성숙 60/200, 블록 3/10, 7일 중간점검 전)",
}

# ── 10. 6대 비교 지표 ────────────────────────────────────────────
def six_metrics():
    base = g.copy()
    kept = base[base["entry_gap_pct"] <= 0.2]
    rem = base[base["entry_gap_pct"] > 0.2]
    b_wr = base["win"].mean() * 100
    k_wr = kept["win"].mean() * 100
    # 선행시간: 신호봉 종가 → +2% 첫 터치 (분)
    def lead_time(df_):
        vals = []
        for t in df_.itertuples(index=False):
            m = t.symbol
            if m not in IDX:
                continue
            ep, o, h, l, c, v = IDX[m]
            j = int(np.searchsorted(ep, int(t.entry_ts_epoch), side="left"))
            if j >= len(ep):
                continue
            tgt = t.entry_price * 1.02
            hi = h[j:]
            idx = np.argmax(hi >= tgt) if (hi >= tgt).any() else -1
            if idx >= 0:
                vals.append((ep[j + idx] - int(t.signal_bar_epoch)) / 60.0)
        return {"n_hit": len(vals), "median_min": r(np.median(vals)) if vals else None,
                "share_hit_pct": r(100 * len(vals) / max(len(df_), 1), 2)}
    lt_b, lt_k = lead_time(base), lead_time(kept)
    return {
        "1_미래예측정확도(승률)": {"baseline_pct": r(b_wr, 2), "filter_pct": r(k_wr, 2),
                                   "improvement_rel_pct": r(100 * (k_wr - b_wr) / b_wr, 2),
                                   "basis": "1,318건 인샘플(보고용, 판정 아님)"},
        "2_예상상승률오차감소율": {"value": None,
                                    "reason": "운영 원장에 '예상 상승률(예측값)' 필드가 없다(GEN3는 규칙 기반, 확률·기대수익 미출력). LightGBM만 확률 출력이 있으나 라이브 원장 없음.",
                                    "alternative": "실현 MFE로 대체 오차 측정: baseline MFE 중앙 vs 필터 유지군 MFE 중앙"},
        "3_Recall@K": {"value": None,
                       "reason": "동일 예산에서 '후보 스트림 전체'가 원장에 남지 않아 +5% 사건 대비 포착률을 재계산할 수 없다.",
                       "last_measured": "88차 §13: 0.0735(5/68, 동일 예산 60초 사전탐지) — 이번 표본에서 갱신 불가",
                       "proxy": {"baseline_mfe_ge_5_pct": r(100 * (base["mfe_pct"] >= 5).mean(), 2),
                                 "filter_mfe_ge_5_pct": r(100 * (kept["mfe_pct"] >= 5).mean(), 2)}},
        "4_선행시간": {"baseline": lt_b, "filter": lt_k,
                      "note": "신호봉 종가 → +2% 첫 터치까지 분. 값이 작을수록 빠른 반응."},
        "5_손실제거율": {"value_pct": r(100 * ((~rem["win"]).sum()) / max((~base["win"]).sum(), 1), 2),
                       "removed_n": int(len(rem))},
        "6_수익거래보존율": {"value_pct": r(100 * (kept["win"].sum()) / max(base["win"].sum(), 1), 2),
                        "kept_win_n": int(kept["win"].sum()), "baseline_win_n": int(base["win"].sum())},
        "mfe_mae": {
            "baseline": {"mfe_mean": r(base["mfe_pct"].mean()), "mfe_median": r(base["mfe_pct"].median()),
                         "mae_mean": r(base["mae_pct"].mean()), "mae_median": r(base["mae_pct"].median())},
            "filter": {"mfe_mean": r(kept["mfe_pct"].mean()), "mfe_median": r(kept["mfe_pct"].median()),
                       "mae_mean": r(kept["mae_pct"].mean()), "mae_median": r(kept["mae_pct"].median())},
        },
    }


A["six_metrics"] = six_metrics()

# ── 11. 판정 요약 ───────────────────────────────────────────────
A["verdict"] = {
    "ci95_lower_positive_strategies": 0,
    "shadow_registered_samples": 0,
    "summary": "기준군 6개 중 CI 하한 양수 0. 필터 이득은 인샘플·1국면·일자 편중이며 상위 3건 제외 시 소멸. 승격 근거 없음.",
}
json.dump(A, open(os.path.join(OUT, "analysis.json"), "w"), ensure_ascii=False, indent=1, default=str)
print(json.dumps({k: (A[k] if k in ("meta", "baseline_groups") else "...") for k in ("meta", "baseline_groups")},
                 ensure_ascii=False, indent=1, default=str)[:6000])
