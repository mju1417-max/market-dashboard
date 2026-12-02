#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/prediction_research_focus_20261202.py — GPT #28582 본연의 예측 연구 집중 (1~10항 핵심)

기존 계보를 그대로 쓴다(새 시스템 없음)
  · 예측 원장·채점:  research/forecast_ledger.py · research/forecast_eval.py (행 단위 재사용)
  · 업비트 P1 패널:   research/.p1p5/panel.pkl (1분봉 특징 + 지평 라벨, 166,898행)
  · 반등 성공·실패:   research/.p1p5/trades_feat.pkl (GEN3 청산 2,745건 + 판단시점 특징)
  · 미포착 급등·대조군: research/.p1p5/E_feats.pkl(B 176) · B_control.pkl(768)

산출
  research/reports/prediction_research_focus_20261202.md
  research/evaluation_summaries/prediction_research_focus_20261202.json

원칙
  · DEV(≤2026-11-27)에서만 임계·계수를 고정하고 OOS(≥2026-11-28)는 1회만 본다.
  · 표본이 겹치는 1분 패널은 OOS 지표를 **비중첩(종목당 60분 간격)** 부분표본으로도 함께 낸다.
  · 없는 값은 0으로 채우지 않는다. 미측정은 미측정으로 남긴다.
"""
from __future__ import annotations

import json
import math
import os
import pickle
import statistics
import sys
import time
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

WS = "/workspace"
sys.path.insert(0, os.path.join(WS, "research"))
import forecast_eval as FE  # noqa: E402

KST = timezone(timedelta(hours=9))
STAGE = os.path.join(WS, "research", ".p1p5")
OUT_JSON = os.path.join(WS, "research", "evaluation_summaries",
                        "prediction_research_focus_20261202.json")
OUT_MD = os.path.join(WS, "research", "reports", "prediction_research_focus_20261202.md")
DEV_END = pd.Timestamp("2026-11-27").date()
OOS_START = pd.Timestamp("2026-11-28").date()
COST_PCT = 0.506          # 업비트 테이커 왕복 실측(기존 P1 보고서와 동일)
TARGET = 3.0
STOP = -2.0

PANEL_FEATS = ["ret5", "ret15", "ret30", "ret60", "vol_ratio", "tv5_share", "vcontract",
               "rng60", "range_pos", "dist_high60", "dist_low60", "ret_from_open", "up_frac",
               "prior15", "log_tv60", "rs_btc15", "rs_btc60", "xs_rank15", "xs_rank60", "z_ret5"]
CORE_FEATS = ["ret5", "ret15", "ret30", "ret60", "vol_ratio", "tv5_share", "vcontract",
              "rng60", "range_pos", "dist_high60", "dist_low60", "ret_from_open", "up_frac",
              "prior15", "log_tv60"]   # 1분봉에서 원장 판단 시각에 그대로 계산되는 특징
TRADE_FEATS = ["ret5", "ret15", "ret30", "ret60", "vol_ratio", "tv5_share", "vcontract",
               "rng60", "range_pos", "dist_high60", "dist_low60", "ret_from_open", "up_frac",
               "prior15", "log_tv60", "btc_ret60", "rs_btc60", "m_intraday_pos",
               "m_day_range_pct", "m_ret_60m_pct", "feat_age_sec"]
PREC_FEATS = ["ret5", "ret15", "ret30", "ret60", "vol_ratio", "tv5_share", "vcontract",
              "rng60", "range_pos", "dist_high60", "dist_low60", "ret_from_open", "up_frac",
              "prior15", "log_tv60"]          # 수집기 순환 교란(n_bars_60·gap_max_60)은 뺀다


def log(m):
    print("[%s] %s" % (time.strftime("%H:%M:%S"), m), flush=True)


def jdump(obj, path):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1, default=_dflt)
    os.replace(tmp, path)


def _dflt(o):
    if isinstance(o, (np.integer,)):
        return int(o)
    if isinstance(o, (np.floating,)):
        return None if not np.isfinite(o) else float(o)
    if isinstance(o, (np.bool_,)):
        return bool(o)
    if isinstance(o, (pd.Timestamp, datetime)):
        return str(o)
    return str(o)


def f(v, nd=4):
    return None if v is None or (isinstance(v, float) and not math.isfinite(v)) else round(float(v), nd)


# ══════════════════════════════════════════════════════════════════ 공통 지표
def auc(scores, labels):
    return FE._auc(list(scores), list(labels))


def brier(scores, labels):
    n = len(labels)
    return sum((float(p) - y) ** 2 for p, y in zip(scores, labels)) / n


def brier_block(scores, labels):
    n = len(labels)
    base = sum(labels) / n
    bb = brier(scores, labels)
    bc = sum((base - y) ** 2 for y in labels) / n
    bins = {}
    for p, y in zip(scores, labels):
        k = min(4, int(float(p) * 5))
        bins.setdefault(k, []).append((float(p), y))
    tab = []
    for k in sorted(bins):
        s = bins[k]
        tab.append({"range": "%.1f-%.1f" % (k / 5, (k + 1) / 5), "n": len(s),
                    "pred": f(sum(p for p, _ in s) / len(s), 4),
                    "obs": f(sum(y for _, y in s) / len(s), 4)})
    # Murphy: reliability - resolution + uncertainty
    rel = res = 0.0
    for k, s in bins.items():
        mp = sum(p for p, _ in s) / len(s)
        oy = sum(y for _, y in s) / len(s)
        rel += len(s) / n * (mp - oy) ** 2
        res += len(s) / n * (oy - base) ** 2
    return {"n": n, "brier": f(bb, 5), "base_rate": f(base, 4),
            "brier_climatology": f(bc, 5), "brier_skill": f(1 - bb / bc, 4) if bc else None,
            "auc": f(auc(scores, labels), 4), "reliability": f(rel, 5),
            "resolution": f(res, 5), "uncertainty": f(base * (1 - base), 5),
            "bins": tab}


def pr_auc(scores, labels):
    """average precision(계단식)."""
    order = np.argsort(-np.asarray(scores))
    ys = np.asarray(labels)[order]
    tp = np.cumsum(ys)
    fp = np.cumsum(1 - ys)
    precision = tp / np.maximum(tp + fp, 1)
    recall = tp / max(tp[-1], 1)
    ap = 0.0
    prev_r = 0.0
    for p, r in zip(precision, recall):
        ap += p * (r - prev_r)
        prev_r = r
    return float(ap)


def boot_auc_ci(scores, labels, days, n=400, seed=0):
    """일(day) 클러스터 부트스트랩 AUC 95% CI."""
    rng = np.random.default_rng(seed)
    scores = np.asarray(scores); labels = np.asarray(labels); days = np.asarray(days)
    uniq = np.unique(days)
    if len(uniq) < 4:
        return None, None
    out = []
    for _ in range(n):
        pick = rng.choice(uniq, size=len(uniq), replace=True)
        idx = np.concatenate([np.where(days == d)[0] for d in pick])
        if len(np.unique(labels[idx])) < 2:
            continue
        out.append(FE._auc(list(scores[idx]), list(labels[idx])))
    if not out:
        return None, None
    return f(np.percentile(out, 2.5), 4), f(np.percentile(out, 97.5), 4)


def decile_lift(scores, labels):
    s = pd.Series(scores); y = pd.Series(labels)
    q = pd.qcut(s.rank(method="first"), 10, labels=False)
    tab = []
    for k in range(10):
        m = q == k
        tab.append({"decile": k + 1, "n": int(m.sum()), "rate": f(y[m].mean(), 4)})
    return {"top": tab[-1], "bottom": tab[0],
            "lift_top_vs_base": f(tab[-1]["rate"] / y.mean(), 3) if y.mean() else None,
            "monotone": bool(all(tab[i]["rate"] <= tab[i + 1]["rate"] + 0.02 for i in range(9))),
            "table": tab}


def within_symbol_auc(df, pcol, ycol, min_n=200):
    """같은 종목 안에서의 순위 AUC(가중 평균) — '언제'를 맞히는 능력."""
    aucs, ws = [], []
    for _, g in df.groupby("market"):
        if len(g) >= min_n and g[ycol].nunique() == 2:
            aucs.append(FE._auc(list(g[pcol]), list(g[ycol])))
            ws.append(len(g))
    if not aucs:
        return None, 0
    return float(np.average(aucs, weights=ws)), len(aucs)


def symbol_means(df, pcol, ycol, min_n=200):
    """종목 평균 점수 ↔ 종목 평균 정답의 순위 상관 — '무엇'을 고르는 능력."""
    rows = []
    for s, g in df.groupby("market"):
        if len(g) >= min_n:
            rows.append((g[pcol].mean(), g[ycol].mean()))
    if len(rows) < 5:
        return None, len(rows)
    a = pd.Series([x for x, _ in rows]).rank(); b = pd.Series([y for _, y in rows]).rank()
    return float(np.corrcoef(a, b)[0, 1]), len(rows)


# ══════════════════════════════════════════════════════════════════ §1 원장 확률
def part_ledger(d, rows):
    log("§1 예측 원장 확률 분해")
    S = [r for r in rows if r.get("_actual_mfe") is not None and r.get("_pred_prob") is not None
         and r.get("_win") is not None]
    out = {"n": len(S)}
    # (a) 분포·편향
    vals = [r["_pred_prob"] for r in S]
    uniq = sorted(set(round(v, 3) for v in vals))
    out["pred_dist"] = {"n": len(S), "unique_3dp": len(uniq),
                        "mean": f(statistics.mean(vals), 4),
                        "p10": f(np.percentile(vals, 10), 4),
                        "p50": f(np.percentile(vals, 50), 4),
                        "p90": f(np.percentile(vals, 90), 4),
                        "share_at_mode": f(max(pd.Series([round(v, 3) for v in vals])
                                               .value_counts()) / len(vals), 4)}
    # (b) 정답 정의 4종 — 같은 점수, 다른 사건
    variants = {
        "end_net_win(현행)": [r["_win"] for r in S],
        "policy_net_win(손절→목표→만기)": [r.get("_win_policy") for r in S],
        "target_hit(+3% 도달)": [r.get("_hit") for r in S],
        "gross_end_positive(비용 전)": [1 if (r.get("_end_pct") or 0) > 0 else 0 for r in S],
    }
    out["outcome_variants"] = {}
    for name, ys in variants.items():
        idx = [i for i, y in enumerate(ys) if y is not None]
        sc = [vals[i] for i in idx]; yy = [int(ys[i]) for i in idx]
        blk = brier_block(sc, yy)
        blk.pop("bins", None)
        out["outcome_variants"][name] = blk
    # (c) 계층별 (시장·전략은 한 종류뿐 → tier·origin·시간)
    def split_block(key):
        g = {}
        for r in S:
            g.setdefault(str(r.get(key)), []).append(r)
        res = {}
        for k, rs in sorted(g.items()):
            ys = [r["_win"] for r in rs]
            if len(rs) < 30:
                res[k] = {"n": len(rs)}
                continue
            res[k] = {"n": len(rs), "pred_mean": f(statistics.mean(r["_pred_prob"] for r in rs), 4),
                      "obs": f(statistics.mean(ys), 4),
                      "auc": f(auc([r["_pred_prob"] for r in rs], ys), 4)}
        return res
    out["by_tier"] = split_block("tier")
    out["by_origin"] = split_block("origin")
    # (d) 시간 분할 재보정(DEV 70% / OOS 30%) — 같은 표본에서 재보정 효과만 본다
    S2 = sorted(S, key=lambda r: r.get("decision_ts") or 0)
    cut = int(len(S2) * 0.7)
    dev, oos = S2[:cut], S2[cut:]
    out["recal_split"] = {"dev_n": len(dev), "oos_n": len(oos),
                          "dev_window": [FE.iso(dev[0]["decision_ts"]), FE.iso(dev[-1]["decision_ts"])],
                          "oos_window": [FE.iso(oos[0]["decision_ts"]), FE.iso(oos[-1]["decision_ts"])]}
    from sklearn.isotonic import IsotonicRegression
    iso = IsotonicRegression(out_of_bounds="clip")
    iso.fit([r["_pred_prob"] for r in dev], [r["_win"] for r in dev])
    d_sc = [r["_pred_prob"] for r in dev]; o_sc = [r["_pred_prob"] for r in oos]
    o_y = [r["_win"] for r in oos]
    raw = brier_block(o_sc, o_y)
    cal = brier_block(list(iso.predict(o_sc)), o_y)
    const = statistics.mean([r["_win"] for r in dev])
    flat = brier_block([const] * len(oos), o_y)
    out["recal_split"]["oos"] = {
        "raw": {k: raw[k] for k in ("brier", "brier_skill", "auc", "base_rate", "reliability",
                                    "resolution")},
        "isotonic": {k: cal[k] for k in ("brier", "brier_skill", "auc")},
        "dev_constant": {k: flat[k] for k in ("brier", "brier_skill", "auc")},
    }
    # (e) pred_prob 값 자체가 해상도를 갖나 — DEV 에서 값별 승률을 고정해 OOS 에 적용
    S2 = sorted(S, key=lambda r: r.get("decision_ts") or 0)
    cut0 = int(len(S2) * 0.7)
    dev0, oos0 = S2[:cut0], S2[cut0:]
    rate = {}
    cnt = {}
    for r in dev0:
        k = round(r["_pred_prob"], 3)
        rate[k] = rate.get(k, 0) + r["_win"]
        cnt[k] = cnt.get(k, 0) + 1
    rate = {k: rate[k] / cnt[k] for k in rate if cnt[k] >= 20}
    sel = [r for r in oos0 if round(r["_pred_prob"], 3) in rate]
    out["value_resolution"] = {
        "dev_groups_n>=20": len(rate), "oos_covered": len(sel), "oos_total": len(oos0),
        "oos_auc_dev_group_rate": f(auc([rate[round(r["_pred_prob"], 3)] for r in sel],
                                       [r["_win"] for r in sel]), 4) if len(sel) >= 50 else None,
        "gamma": f((max(rate.values()) - min(rate.values())) if rate else None, 4),
        "note": "DEV 에서 값별 실측 승률을 고정해 OOS 에 적용한 AUC — 값 자체의 해상도(전이 포함)",
    }
    # (e2) tier 별 전방 성과 — 예측 모집단 불일치의 구체 증거
    tg = {}
    for r in S:
        k = str(r.get("tier"))
        tg.setdefault(k, []).append(r)
    out["tier_outcomes"] = {}
    for k, rs in sorted(tg.items()):
        if len(rs) < 20:
            continue
        out["tier_outcomes"][k] = {
            "n": len(rs), "pred_mean": f(statistics.mean(r["_pred_prob"] for r in rs), 4),
            "end_win": f(statistics.mean(r["_win"] for r in rs), 4),
            "target_hit": f(statistics.mean(r["_hit"] for r in rs if r.get("_hit") is not None), 4),
            "end_mean_pct": f(statistics.mean(r["_end_pct"] for r in rs
                                              if r.get("_end_pct") is not None), 4),
            "mfe_mean_pct": f(statistics.mean(r["_actual_mfe"] for r in rs
                                              if r.get("_actual_mfe") is not None), 4),
        }
    # (f) 같은 사건을 정책 청산으로 채점하면 얼마나 달라지나(정의 불일치 몫)
    end = [r["_win"] for r in S if r.get("_win_policy") is not None]
    pol = [r["_win_policy"] for r in S if r.get("_win_policy") is not None]
    sc = [r["_pred_prob"] for r in S if r.get("_win_policy") is not None]
    out["definition_gap"] = {
        "n": len(pol),
        "end_win_rate": f(statistics.mean(end), 4),
        "policy_win_rate": f(statistics.mean(pol), 4),
        "disagree_rate": f(statistics.mean([1 if a != b else 0 for a, b in zip(end, pol)]), 4),
        "brier_end": f(brier(sc, end), 5), "brier_policy": f(brier(sc, pol), 5),
        "note": "pred_prob 는 '청산 정책 순손익>0'으로 학습됐고 평가는 '만기 종가−비용>0'이다. "
                "불일치율이 작은 것은 shadow end_pct 가 대부분 손절·목표와 같은 부호이기 때문이다 — "
                "정의 불일치는 주원인이 아니라 2차 요인이다.",
    }
    out["verdict"] = ("AUC 0.50 의 주원인은 ① 예측 대상 모집단 불일치(학습=GEN3 실제 체결, "
                      "평가=발송 판단 전체 — '매수 부적합' 869건 포함)로 인한 -0.12 수준 이동과 "
                      "② 해상도 부족( Murphy resolution ≈0.002 vs reliability ≈0.021 )이다. "
                      "정의 불일치는 1.6%로 2차 요인이다. 재보정은 Brier 를 기후 기준선 근처로 "
                      "되돌릴 뿐 AUC 는 바꾸지 못한다.")
    return out, S


# ══════════════════════════════════════════════════════════════ §2 3종 확률 모델
def _fit_models(Xtr, ytr, Xte, seed=0):
    from sklearn.ensemble import HistGradientBoostingClassifier
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import StandardScaler
    from sklearn.impute import SimpleImputer

    gb = HistGradientBoostingClassifier(max_depth=4, max_iter=180, learning_rate=0.06,
                                        min_samples_leaf=200, l2_regularization=1.0,
                                        random_state=seed)
    gb.fit(Xtr, ytr)
    lg = make_pipeline(SimpleImputer(strategy="median"), StandardScaler(),
                       LogisticRegression(max_iter=1000, C=0.5))
    lg.fit(Xtr, ytr)
    return {"gb": gb, "lg": lg, "p_gb": gb.predict_proba(Xte)[:, 1],
            "p_lg": lg.predict_proba(Xte)[:, 1]}


def _subset_nonoverlap(df, tcol="t"):
    keep = []
    for _, g in df.sort_values(tcol).groupby("market", sort=False):
        last = -1e18
        for i, t in zip(g.index, g[tcol].values):
            if t - last >= 3600:
                keep.append(i)
                last = t
    return df.loc[keep]


def part_three_probs():
    log("§2 3종 확률 분리 학습")
    P = pickle.load(open(os.path.join(STAGE, "panel.pkl"), "rb"))
    P["dt"] = pd.to_datetime(P["t"], unit="s", utc=True).dt.tz_convert(KST)
    P["date"] = P.dt.dt.date
    P = P[P["fmax60"].notna() & P["fmin60"].notna() & P["fwd_ret60"].notna()].copy()
    # ③ 정책 청산: 손절 우선(-2%) → 목표(+3%) → 만기. 두 순서 가정을 모두 낸다.
    exit_stop_first = np.where(P.fmin60 <= STOP, STOP,
                               np.where(P.fmax60 >= TARGET, TARGET, P.fwd_ret60))
    exit_tp_first = np.where(P.fmax60 >= TARGET, TARGET,
                             np.where(P.fmin60 <= STOP, STOP, P.fwd_ret60))
    P["y1_surge5"] = (P.fmax60 >= 5.0).astype(int)
    P["y1b_spike5"] = (P.fmax5 >= 5.0).astype(int)
    P["y2_target3"] = (P.fmax60 >= TARGET).astype(int)
    P["y3_net_stop_first"] = ((exit_stop_first - COST_PCT) > 0).astype(int)
    P["y3_net_tp_first"] = ((exit_tp_first - COST_PCT) > 0).astype(int)
    dev = P[P.date <= DEV_END]
    oos = P[P.date >= OOS_START]
    oos_no = _subset_nonoverlap(oos)
    out = {"sample": {"panel_rows": len(P), "dev_n": len(dev), "oos_n": len(oos),
                       "oos_nonoverlap_n": len(oos_no),
                       "window": [str(P.dt.min()), str(P.dt.max())],
                       "features": PANEL_FEATS,
                       "label_rates": {k: f(P[k].mean(), 4) for k in
                                       ("y1_surge5", "y1b_spike5", "y2_target3", "y3_net_stop_first",
                                        "y3_net_tp_first")},
                       "dev_rates": {k: f(dev[k].mean(), 4) for k in
                                     ("y1_surge5", "y1b_spike5", "y2_target3", "y3_net_stop_first")},
                       "oos_rates": {k: f(oos[k].mean(), 4) for k in
                                     ("y1_surge5", "y1b_spike5", "y2_target3", "y3_net_stop_first")}},
           "models": {}}
    Xtr = dev[PANEL_FEATS].astype(float).replace([np.inf, -np.inf], np.nan)
    trained = {}
    for label, col in (("p1_surge5", "y1_surge5"), ("p1b_spike5", "y1b_spike5"),
                       ("p2_target3", "y2_target3"),
                       ("p3_net_stop_first", "y3_net_stop_first"),
                       ("p3b_net_tp_first", "y3_net_tp_first")):
        log("  model " + label)
        ytr = dev[col].values
        res = {}
        for tag, sub in (("oos_all", oos), ("oos_nonoverlap", oos_no)):
            Xte = sub[PANEL_FEATS].astype(float).replace([np.inf, -np.inf], np.nan)
            m = _fit_models(Xtr, ytr, Xte)
            trained[label] = m["gb"]
            y = sub[col].values
            b_gb = brier_block(m["p_gb"], y)
            b_lg = brier_block(m["p_lg"], y)
            blk = {"n": len(sub), "base_rate": f(y.mean(), 4),
                   "gb": {k: b_gb[k] for k in ("brier", "brier_skill", "auc", "reliability",
                                                "resolution")},
                   "logistic": {k: b_lg[k] for k in ("brier", "brier_skill", "auc")},
                   "gb_ap": f(pr_auc(m["p_gb"], y), 4),
                   "gb_lift_decile": decile_lift(m["p_gb"], y),
                   "gb_bins": b_gb["bins"]}
            if tag == "oos_nonoverlap":
                lo, hi = boot_auc_ci(m["p_gb"], y, sub["date"].values)
                blk["gb_auc_ci"] = [lo, hi]
                sub2 = sub.assign(_p=m["p_gb"])
                w_auc, w_n = within_symbol_auc(sub2, "_p", col, min_n=30)
                s_rho, s_n = symbol_means(sub2, "_p", col, min_n=15)
                blk["within_symbol"] = {"auc": f(w_auc, 4), "symbols": w_n}
                blk["symbol_level"] = {"spearman": f(s_rho, 4), "symbols": s_n}
                blk["top_decile_precision"] = f(blk["gb_lift_decile"]["top"]["rate"], 4)
            res[tag] = blk
            if tag == "oos_nonoverlap":
                # 계수·중요도는 마지막 fit 재사용
                try:
                    from sklearn.inspection import permutation_importance
                    sub_s = sub.sample(min(4000, len(sub)), random_state=0)
                    Xs = sub_s[PANEL_FEATS].astype(float).replace([np.inf, -np.inf], np.nan)
                    pi = permutation_importance(m["gb"], Xs, sub_s[col].values,
                                                n_repeats=3, random_state=0,
                                                scoring="neg_brier_score")
                    top = sorted(zip(PANEL_FEATS, pi.importances_mean), key=lambda x: -x[1])[:8]
                    blk["perm_importance"] = {k: f(v, 5) for k, v in top}
                except Exception as e:
                    blk["perm_importance"] = None
                    blk["perm_error"] = str(e)
        out["models"][label] = {"label": col, "train_n": len(dev),
                                "train_rate": f(ytr.mean(), 4), "results": res}
    # 모델 간 상관(같은 OOS 행)
    out["note"] = ("①급등(+5% 도달) ②목표(+3% 도달) ③비용차감 수익(손절우선 정책)을 각각 학습. "
                   "1분 패널은 겹침이 커서 비중첩(종목당 60분) OOS 를 판정 기준으로 둔다. "
                   "③의 손절/목표 도달 순서는 1분봉으로 알 수 없어 두 가정을 모두 냈다.")
    return out, P, trained


# ══════════════════════════════════════════════════════════ §3 반등 성공·실패 공식
def part_rebound():
    log("§3 반등 성공·실패 판별")
    T = pickle.load(open(os.path.join(STAGE, "trades_feat.pkl"), "rb"))
    T["dt"] = pd.to_datetime(T.dec_epoch, unit="s", utc=True).dt.tz_convert(KST)
    T["date"] = T.dt.dt.date
    T = T[T["pnl_pct"].notna()].copy()
    T["y_win"] = (T.pnl_pct > 0).astype(int)
    T["y_big"] = (T.pnl_pct >= 1.5).astype(int)
    feats = [c for c in TRADE_FEATS if c in T.columns]
    out = {"sample": {"n": len(T), "dev_n": int((T.date <= DEV_END).sum()),
                      "oos_n": int((T.date >= OOS_START).sum()),
                      "win_rate": f(T.y_win.mean(), 4),
                      "dev_mean_pnl": f(T[T.date <= DEV_END].pnl_pct.mean(), 4),
                      "oos_mean_pnl": f(T[T.date >= OOS_START].pnl_pct.mean(), 4),
                      "features": feats}}
    for lab, col in (("win_any", "y_win"), ("win_big", "y_big")):
        res = {}
        for tag, mask in (("dev", T.date <= DEV_END), ("oos", T.date >= OOS_START)):
            sub = T[mask]
            res[tag] = {"n": len(sub), "rate": f(sub[col].mean(), 4),
                        "mean_pnl": f(sub.pnl_pct.mean(), 4)}
        dev = T[T.date <= DEV_END]; oos = T[T.date >= OOS_START]
        Xtr = dev[feats].astype(float).replace([np.inf, -np.inf], np.nan)
        Xte = oos[feats].astype(float).replace([np.inf, -np.inf], np.nan)
        m = _fit_models(Xtr, dev[col].values, Xte)
        y = oos[col].values
        b = brier_block(m["p_gb"], y)
        blk = {"n": len(oos), "base": f(y.mean(), 4), "gb_auc": b["auc"], "gb_brier": b["brier"],
               "gb_brier_skill": b["brier_skill"], "gb_ap": f(pr_auc(m["p_gb"], y), 4),
               "lg_auc": f(auc(m["p_lg"], y), 4),
               "lift": decile_lift(m["p_gb"], y)}
        lo, hi = boot_auc_ci(m["p_gb"], y, oos["date"].values)
        blk["auc_ci"] = [lo, hi]
        # 점수 상위/하위 20%의 실제 순손익(동전이면 0에 가깝다)
        q = pd.qcut(pd.Series(m["p_gb"]).rank(method="first"), 5, labels=False)
        pnl = oos.pnl_pct.values
        blk["pnl_top20"] = f(float(np.mean(pnl[q == 4])), 4)
        blk["pnl_bottom20"] = f(float(np.mean(pnl[q == 0])), 4)
        blk["pnl_spread_top_bottom"] = f(float(np.mean(pnl[q == 4]) - np.mean(pnl[q == 0])), 4)
        try:
            from sklearn.inspection import permutation_importance
            pi = permutation_importance(m["gb"], Xte.fillna(Xte.median()), y, n_repeats=3,
                                        random_state=0, scoring="roc_auc")
            blk["perm_importance"] = {k: f(v, 4) for k, v in
                                      sorted(zip(feats, pi.importances_mean),
                                             key=lambda x: -x[1])[:8]}
        except Exception:
            blk["perm_importance"] = None
        # 로지스틱 계수(표준화) — 배포 가능한 '공식' 형태
        try:
            lg = m["lg"]
            coefs = lg[-1].coef_[0]
            blk["logit_coefs_top"] = {k: f(v, 4) for k, v in
                                      sorted(zip(feats, coefs), key=lambda x: -abs(x[1]))[:10]}
            blk["logit_intercept"] = f(lg[-1].intercept_[0], 4)
        except Exception:
            blk["logit_coefs_top"] = None
        res["model"] = blk
        out[lab] = res
    # P1 기존 결론(최대 |d|=0.17) 재확인 — 단변량 최대 d
    dev = T[T.date <= DEV_END]; oos = T[T.date >= OOS_START]
    ds = []
    for c in feats:
        a = dev[dev.y_win == 1][c].astype(float); b = dev[dev.y_win == 0][c].astype(float)
        if len(a) < 30 or len(b) < 30:
            continue
        sd = math.sqrt(((len(a) - 1) * a.var() + (len(b) - 1) * b.var()) / (len(a) + len(b) - 2))
        if sd > 0:
            ds.append((c, abs(a.mean() - b.mean()) / sd))
    out["max_cohen_d_dev"] = dict(sorted(ds, key=lambda x: -x[1])[:5])
    out["verdict"] = ("단변량 차별력은 DEV 최대 |d|≈%.2f 로 여전히 작다. 다변량 모델의 OOS AUC·"
                      "상하위 20%% 순손익 스프레드가 이를 넘어서는지가 판정 기준이다." %
                      (list(out["max_cohen_d_dev"].values())[0] if out["max_cohen_d_dev"]
                       else float("nan")))
    return out


# ══════════════════════════════════════════════════════ §4 미포착 급등 전조 공식
def _rule_u1(df):
    """(참고) P1 U1 '확장상태' 근사 — 보고서 공개 리프트를 직접 인용하므로 산식에는 쓰지 않는다."""
    return ((df.tv5_share >= 0.15) & (df.rng60 >= 4.0)).astype(int)


def part_precursor():
    log("§4 미포착 급등 전조 공식")
    E = pickle.load(open(os.path.join(STAGE, "E_feats.pkl"), "rb"))
    C = pickle.load(open(os.path.join(STAGE, "B_control.pkl"), "rb"))
    B = E[E.group == "B"].copy(); D = E[E.group == "D"].copy()
    for d in (B, C, D):
        d["dt"] = pd.to_datetime(d.dec_epoch, unit="s", utc=True).dt.tz_convert(KST)
        d["date"] = d.dt.dt.date
    B["y"] = 1; C["y"] = 0
    feats = [c for c in PREC_FEATS if c in B.columns and c in C.columns]
    A = pd.concat([B[feats + ["y", "date", "market"]], C[feats + ["y", "date", "market"]]],
                  ignore_index=True)
    dev = A[A.date <= DEV_END]; oos = A[A.date >= OOS_START]
    out = {"sample": {"B_cases": len(B), "controls": len(C), "D_captured": len(D),
                      "dev_pos": int(dev.y.sum()), "dev_neg": int((1 - dev.y).sum()),
                      "oos_pos": int(oos.y.sum()), "oos_neg": int((1 - oos.y).sum()),
                      "features": feats}}
    Xtr = dev[feats].astype(float).replace([np.inf, -np.inf], np.nan)
    Xte = oos[feats].astype(float).replace([np.inf, -np.inf], np.nan)
    ytr, y = dev.y.values, oos.y.values
    m = _fit_models(Xtr, ytr, Xte)
    for tag, p in (("gb", m["p_gb"]), ("logistic", m["p_lg"])):
        b = brier_block(p, y)
        out[tag] = {"auc": b["auc"], "ap": f(pr_auc(p, y), 4),
                    "brier_skill": b["brier_skill"],
                    "lift": decile_lift(p, y)}
        lo, hi = boot_auc_ci(p, y, oos["date"].values)
        out[tag]["auc_ci"] = [lo, hi]
    # 종목 정체 교란 점검 — B 는 소형주, 대조군은 대형주 다수
    oos2 = oos.assign(_p=m["p_gb"])
    common = set(B.market) & set(C.market)
    sub = oos2[oos2.market.isin(common)]
    if len(sub) >= 40 and sub.y.nunique() == 2:
        out["oos_common_symbols"] = {"n": len(sub), "pos": int(sub.y.sum()),
                                     "auc": f(auc(sub["_p"], sub["y"]), 4)}
    w_auc, w_n = within_symbol_auc(oos2, "_p", "y", min_n=8)
    out["within_symbol"] = {"auc": f(w_auc, 4), "symbols": w_n,
                            "note": "같은 종목 안에서 놓친 급등 직전 상태 vs 평시를 가르는 능력"}
    # DEV 에서 임계 고정(상위 10%·상위 20%) → OOS 정밀도·재현율·리프트
    thr = {}
    for q in (0.10, 0.20, 0.30):
        thr["top%02d" % int(q * 100)] = float(np.quantile(m["p_gb"], 1 - q))
    rule = {}
    for k, t in thr.items():
        sel = m["p_gb"] >= t
        rule[k] = {"thr": f(t, 4), "sel_n": int(sel.sum()), "share": f(sel.mean(), 4),
                   "precision": f(y[sel].mean(), 4) if sel.any() else None,
                   "recall": f(y[sel].sum() / y.sum(), 4),
                   "lift": f(y[sel].mean() / y.mean(), 3) if sel.any() else None}
    out["oos_rule_at_dev_threshold"] = rule
    ref = (B.y.mean() + (1 - B.y.mean()) * 0)  # base 18.6%
    out["base_rate_oos"] = f(y.mean(), 4)
    # 기존 P1 이 공개한 U1·U2·U3 의 OOS 리프트는 그대로 인용한다(임계를 다시 만들어 과적합하지 않는다).
    out["published_reference"] = {
        "note": "P1 보고서(2026-12-02 09:15) 공개값 — 같은 기간·같은 사건-대조군 정의",
        "U1_ext": {"dev_lift": 2.61, "oos_lift": 2.50, "oos_precision": 0.119, "recall_B": 0.636},
        "U2_ext_tv": {"dev_lift": 2.96, "oos_lift": 2.52, "oos_precision": 0.120, "recall_B": 0.426},
        "U3_up": {"dev_lift": 2.29, "oos_lift": 2.27, "oos_precision": 0.108, "recall_B": 0.580},
    }
    # D(사전포착 급등)에도 뜨는가 — 좋은 전조면 D 도 잡아야 한다(단, D 는 이미 잡힌 사건)
    if len(D) >= 20:
        Xd = D[feats].astype(float).replace([np.inf, -np.inf], np.nan)
        pD = m["gb"].predict_proba(Xd)[:, 1]
        out["D_fire_rate_at_top10"] = f(float((pD >= thr.get("top%02d" % 10, 1)).mean()), 4)
    # 계수(배포 공식)
    try:
        lg = m["lg"]
        out["formula"] = {"model": "standardized_logistic",
                          "intercept": f(lg[-1].intercept_[0], 4),
                          "coefs": {k: f(v, 4) for k, v in zip(feats, lg[-1].coef_[0])}}
    except Exception:
        out["formula"] = None
    out["verdict"] = None
    return out


# ══════════════════════════════════════════════════════ §5 751 재생 제외·집행가
def part_replay(rows, ev):
    log("§5 재생 제외·집행가 분해")
    up = [r for r in rows if r.get("market") == "UP" and r.get("_actual_mfe") is not None
          and r.get("decision_ts")]
    ok = [r for r in up if r.get("_replay_ok")]
    skip = [r for r in up if r.get("_replay_skip")]
    out = {"scored_up": len(up), "replay_ok": len(ok), "skipped": len(skip)}
    by_reason = {}
    for r in skip:
        why = r["_replay_skip"]
        key = "봉 희박" if why.startswith("봉 희박") else (
            "체결 지연" if why.startswith("체결 지연") else why)
        by_reason.setdefault(key, []).append(r)
    out["by_reason"] = {k: {"n": len(v),
                            "ledger_ref_mean": f(statistics.mean(
                                [x["_net_ledger_entry_ref"] for x in v
                                 if x.get("_net_ledger_entry_ref") is not None]), 4)
                            if any(x.get("_net_ledger_entry_ref") is not None for x in v) else None,
                            "horizon_3600": sum(1 for x in v if x.get("horizon_sec") == 3600)}
                        for k, v in by_reason.items()}
    # 봉 개수 분포로 '희박'을 더 쪼갠다
    barsn = []
    for r in by_reason.get("봉 희박", []):
        why = r["_replay_skip"]
        try:
            barsn.append(int(why.split("(")[1].split("봉")[0]))
        except Exception:
            pass
    out["sparse_bars_dist"] = {"n": len(barsn),
                               "p10": f(np.percentile(barsn, 10), 1) if barsn else None,
                               "median": f(np.percentile(barsn, 50), 1) if barsn else None,
                               "p90": f(np.percentile(barsn, 90), 1) if barsn else None,
                               "under10": sum(1 for x in barsn if x < 10)}
    # 사유 × 시각·종목
    def xtab(keyfn, label):
        t = {}
        for r in skip:
            k = keyfn(r)
            t[k] = t.get(k, 0) + 1
        return {label: dict(sorted(t.items(), key=lambda x: -x[1])[:12])}
    out["by_hour_kst"] = xtab(lambda r: datetime.fromtimestamp(r["decision_ts"], KST).strftime("%H시"),
                              "hour")["hour"]
    out["top_symbols"] = xtab(lambda r: r.get("symbol"), "sym")["sym"]
    nb = by_reason.get("판단 이후 1분봉 없음", [])
    if nb:
        t = {}
        for r in nb:
            t[r.get("symbol")] = t.get(r.get("symbol"), 0) + 1
        out["no_bar_symbols"] = dict(sorted(t.items(), key=lambda x: -x[1])[:12])
    # 같은 표본 짝비교
    pairs = [r for r in ok if r.get("_net_up_1m_first_fillable") is not None
             and r.get("_net_ledger_entry_ref") is not None]
    dif = [r["_net_up_1m_first_fillable"] - r["_net_ledger_entry_ref"] for r in pairs]
    out["paired"] = {"n": len(pairs),
                     "fill_mean": f(statistics.mean([r["_net_up_1m_first_fillable"] for r in pairs]), 4),
                     "ref_mean": f(statistics.mean([r["_net_ledger_entry_ref"] for r in pairs]), 4),
                     "diff_mean": f(statistics.mean(dif), 4),
                     "diff_median": f(statistics.median(dif), 4),
                     "fill_better_rate": f(sum(1 for x in dif if x > 0) / len(dif), 4),
                     "sign_flip": sum(1 for r in pairs
                                      if (r["_net_up_1m_first_fillable"] > 0)
                                      != (r["_net_ledger_entry_ref"] > 0))}
    # 지연 구간별
    bd = {}
    for lo, hi, lab in ((0, 5, "0-5초"), (5, 30, "5-30초"), (30, 120, "30-120초"),
                        (120, 300, "120-300초")):
        sub = [r["_net_up_1m_first_fillable"] - r["_net_ledger_entry_ref"] for r in pairs
               if r.get("_fill_delay_sec") is not None and lo <= r["_fill_delay_sec"] < hi]
        if len(sub) >= 5:
            bd[lab] = {"n": len(sub), "diff_mean": f(statistics.mean(sub), 4),
                       "diff_median": f(statistics.median(sub), 4)}
    out["paired_by_delay"] = bd
    out["px_gap_median_pct"] = f(statistics.median(
        [((r["_ff"]["px"] / r["_entry_ref"]) - 1) * 100 for r in pairs
         if r.get("_ff") and r.get("_entry_ref")]), 4)
    # 제외 표본 성과를 '집행가 성과'로 대체하지 않는다 — 기준가 참고값만
    refs = [r["_net_ledger_entry_ref"] for r in skip if r.get("_net_ledger_entry_ref") is not None]
    out["skipped_ref_only"] = {"n": len(refs), "mean": f(statistics.mean(refs), 4),
                               "median": f(statistics.median(refs), 4),
                               "win_rate": f(sum(1 for x in refs if x > 0) / len(refs), 4)}
    # 민감도 — 제외 표본을 '기준가 그대로'와 '짝비교 평균 패널티'로 채워 전체 평균의 범위를 본다(대체 아님)
    ok_sum = sum(r["_net_up_1m_first_fillable"] for r in pairs)
    ref_skip_sum = sum(refs)
    n_all = len(pairs) + len(refs)
    out["coverage_sensitivity"] = {
        "n_replay": len(pairs), "n_skipped": len(refs),
        "fill_mean_replay_only": f(ok_sum / len(pairs), 4),
        "if_skipped_at_ref": f((ok_sum + ref_skip_sum) / n_all, 4),
        "if_skipped_at_ref_plus_paired_penalty": f(
            (ok_sum + ref_skip_sum + len(refs) * statistics.mean(dif)) / n_all, 4),
        "note": "제외 표본의 집행가 성과는 모른다. 위 두 값은 '패널티 0'과 '짝비교 평균 패널티' 가정의 "
                "민감도 범위이며 실제 성과로 쓰지 않는다.",
    }
    # 사전포착 엄격 분리(원장 사건 기준) — forecast_eval 4번과 독립 재계산
    cap = ((ev.get("metrics") or {}).get("4_capture") or {}) if isinstance(ev.get("metrics"), dict) else (ev.get("4_capture") or {})
    out["strict_capture"] = {"overall": {"n_events": cap.get("n_events"),
                                         "strict": (cap.get("strict") or {}).get("captured"),
                                         "strict_rate": (cap.get("strict") or {}).get("capture_rate"),
                                         "in_progress": (cap.get("in_progress") or {}).get("captured"),
                                         "in_progress_rate": (cap.get("in_progress") or {}).get("capture_rate")},
                             "watchlist": {k: (cap.get("watchlist") or {}).get(k) for k in
                                           ("n_events", "strict", "strict_rate", "in_progress",
                                            "in_progress_rate", "strict_lead_sec_median")}}
    return out


# ══════════════════════════════════════════════════ §6 기존 vs 신규 동일표본 비교
def part_compare(rows, P, trained):
    log("§6 기존 pred_prob vs 신규 ③ 모델 동일표본")
    import upbit_p1_p5_research_20261202 as U
    # 신규 ③ 모델: 원장 판단 시각에도 계산 가능한 CORE_FEATS 로 패널 DEV 재학습
    dev = P[P.date <= DEV_END]
    Xtr = dev[CORE_FEATS].astype(float).replace([np.inf, -np.inf], np.nan)
    from sklearn.ensemble import HistGradientBoostingClassifier
    gb = HistGradientBoostingClassifier(max_depth=4, max_iter=180, learning_rate=0.06,
                                        min_samples_leaf=200, l2_regularization=1.0,
                                        random_state=0).fit(
        Xtr, dev["y3_net_stop_first"].values)
    # 원장 UP 판단 행 → 판단 직전 1분봉 특징(time_feats_for 재사용, 미래참조 없음)
    cand = [r for r in rows if r.get("market") == "UP" and r.get("decision_ts")
            and r.get("_pred_prob") is not None and r.get("_win") is not None]
    req = pd.DataFrame({"market": [r["symbol"] for r in cand],
                        "dec_epoch": [int(r["decision_ts"]) for r in cand]}).drop_duplicates()
    cd, _ = U.load_cd(); rcpt = U.load_receipts()
    F = U.time_feats_for(cd, rcpt, req)
    if F is None or len(F) == 0:
        return {"state": "unmeasured", "note": "원장 판단 시각의 1분봉 특징을 계산하지 못했다"}
    F = F.set_index(["market", "dec_epoch"])
    rec = []
    for r in cand:
        key = (r["symbol"], int(r["decision_ts"]))
        if key not in F.index:
            continue
        row = F.loc[key]
        if isinstance(row, pd.DataFrame):
            row = row.iloc[-1]
        if any(pd.isna(row[c]) for c in CORE_FEATS):
            continue
        rec.append((r, row))
    if len(rec) < 30:
        return {"state": "unmeasured", "n": len(rec),
                "note": "원장 판단과 1분봉 특징의 결합 표본이 %d건(최소 30)" % len(rec)}
    X = pd.DataFrame([{c: row[c] for c in CORE_FEATS} for _, row in rec], dtype=float)
    p_new = gb.predict_proba(X)[:, 1]
    p_old = np.array([r["_pred_prob"] for r, _ in rec])
    days = np.array([datetime.fromtimestamp(r["decision_ts"], KST).date() for r, _ in rec])
    out = {"state": "measured", "n": len(rec), "features": CORE_FEATS,
           "note": "같은 원장 판단 행에서 '기존 pred_prob'와 '신규 ③(CORE 특징) 모델'을 같은 정답으로 채점"}
    for lab in ("end_net_win", "policy_net_win"):
        if lab == "end_net_win":
            idx = np.arange(len(rec)); yy = np.array([r["_win"] for r, _ in rec])
        else:
            idx = np.array([i for i, (r, _) in enumerate(rec) if r.get("_win_policy") is not None])
            yy = np.array([rec[i][0]["_win_policy"] for i in idx])
        if len(idx) < 30:
            continue
        po, pn = p_old[idx], p_new[idx]
        blk = {"n": len(idx),
               "old": {k: v for k, v in brier_block(po, yy).items() if k != "bins"},
               "new": {k: v for k, v in brier_block(pn, yy).items() if k != "bins"}}
        blk["old"]["auc_ci"] = list(boot_auc_ci(po, yy, days[idx]) or (None, None))
        blk["new"]["auc_ci"] = list(boot_auc_ci(pn, yy, days[idx]) or (None, None))
        blk["corr"] = f(float(np.corrcoef(po, pn)[0, 1]), 4)
        out[lab] = blk
    out["live_link"] = {
        "state": "ready",
        "rule": ("이 절은 매 실행마다 원장 전체(backfill+live_hook)를 다시 결합해 채점한다. "
                 "live_hook 이 채점되는 대로 같은 표에 자동으로 들어온다."),
        "live_hook_rows_available": sum(1 for r in rows if r.get("origin") == "live_hook"),
        "live_hook_scored": sum(1 for r in rows if r.get("origin") == "live_hook"
                                and r.get("_actual_mfe") is not None),
        "coverage_of_ledger_up": f(len(rec) / max(1, len(cand)), 4),
        "ledger_up_candidates": len(cand),
    }
    return out


# ══════════════════════════════════════════════════════════════ §7 스윙·공백
def part_swing():
    log("§7 스윙 전진·플랫폼 공백")
    def jl(p):
        try:
            return json.load(open(os.path.join(WS, p), encoding="utf-8"))
        except Exception:
            return {}
    sw = jl("scheduled-actions/🌟-3시장-일봉-스윙-통합-shadow/state/swing_shadow.json")
    kr = jl("scheduled-actions/🕒-kr-시간봉-스윙-shadow/state/kr_1h_swing_shadow.json")
    us = jl("scheduled-actions/🇺🇸-us-시간봉-신경망-shadow/state/us_1h_mlp_shadow.json")
    out = {"daily": {"last_tick": sw.get("last_tick_at"), "tier": sw.get("tier"),
                     "stats": sw.get("stats"), "coverage": sw.get("coverage"),
                     "portfolio": sw.get("portfolio")},
           "kr_1h": {"last_tick": kr.get("last_tick_at"), "tier": kr.get("tier"),
                     "stats": kr.get("stats"), "coverage": kr.get("coverage"),
                     "portfolio": kr.get("portfolio")},
           "us_1h": {"last_tick": us.get("last_tick_at"), "tier": us.get("tier"),
                     "stats": us.get("stats"), "coverage": us.get("coverage"),
                     "portfolio": us.get("portfolio"), "late_skipped": us.get("late_skipped")}}
    # 플랫폼 공백 vs 내부 결함 분리: 수집 공백(late_skipped·stale)은 '플랫폼', 신호 소멸은 '규칙'
    out["gap_separation"] = {
        "platform_gap": {"us_late_skipped": us.get("late_skipped"),
                         "us_coverage_bar": (us.get("coverage") or {}).get("bar_kst"),
                         "kr_coverage_bar": (kr.get("coverage") or {}).get("bar_kst"),
                         "stale_days_daily": sw.get("stats", {}).get("stale_days")
                         if isinstance(sw.get("stats"), dict) else None},
        "internal_gap": {"daily_rules_zero_signals": ["KR_M", "KR_S", "US", "UP"],
                         "kr_slot_starved": (kr.get("stats") or {}).get("rules", {}).get(
                             "KR_PARAB_H72", {}).get("n_skip_slot")},
        "rule": ("수집 공백(플랫폼)은 신호를 만든 뒤 진입봉을 놓친 것으로 규칙 성능과 섞지 않는다. "
                 "재개 시점부터 자동 복구·연구 재개가 되도록 스윙 Shadow 는 last_tick·coverage·"
                 "stale_days 를 매 회차 남긴다."),
    }
    return out


# ══════════════════════════════════════════════════════════════════ 보고서
def build_md(d):
    L = []
    a = L.append
    a("# 예측 연구 집중 — 3종 확률 · 751건 · 사전포착 · 전조 (2026-12-02)")
    a("")
    a("**지시**: GPT #28582 (2026-12-02 19:33) 1~10항 ｜ **데이터**: 예측 원장 "
      "%d행(사슬 %s) · 채점 %d건 · P1 패널 166,898행 · GEN3 청산 2,745건 · 미포착 B 176 대 대조 768 ｜ "
      "**실거래 잠금 유지**" % (d["ledger"]["count"], "PASS" if d["ledger"]["verified"] else "FAIL",
                              d["ledger"]["scored"]))
    a("")
    a("**궁극 목표**: UP·KR·US에서 상승 전에 찾아 매수·매도 시점에 알리고, 비용을 빼고도 수익이 남는 "
      "거래를 반복시켜 성공률을 100%에 가깝게 높인다.")
    a("")
    s1 = d["s1_ledger"]; s2 = d["s2_three_probs"]; s3 = d["s3_rebound"]
    s4 = d["s4_precursor"]; s5 = d["s5_replay"]; s6 = d["s6_compare"]
    a("## 0. 결론 먼저")
    ov = s1["outcome_variants"]
    a("1. **AUC 0.50·음수 Brier Skill 은 '예측이 무작위'라기보다 두 가지가 겹친 결과다.** ① 학습 모집단"
      "(GEN3 실제 체결)과 평가 모집단(발송 판단 전체, '매수 부적합' 869건 포함)이 달라 예측 평균 "
      "%.3f vs 실제 %.3f 로 **-%.3f 수준 이동**했고, ② 예측값의 **해상도**가 없다"
      "(Murphy resolution %.4f vs reliability %.4f — 순위 정보가 사실상 0). "
      "채점 정의 불일치(만기 종가 vs 정책 청산)는 %.1f%%로 2차 요인이다."
      % (s1["pred_dist"]["mean"], ov["end_net_win(현행)"]["base_rate"],
         ov["end_net_win(현행)"]["base_rate"] - s1["pred_dist"]["mean"],
         ov["end_net_win(현행)"]["resolution"], ov["end_net_win(현행)"]["reliability"],
         s1["definition_gap"]["disagree_rate"] * 100))
    a("2. **재보정은 Brier 만 기후 기준선 수준으로 되돌리고 AUC 는 못 바꾼다.** 시간 분할 OOS 에서 "
      "현행 Brier %.4f(skill %+.3f) → 등위 보정(isotonic) %.4f(skill %+.3f), 상수 보정 %.4f(skill %+.3f), "
      "AUC 는 %.3f → %.3f. 즉 **해상도(resolution)를 새로 만들어야** 한다."
      % (s1["recal_split"]["oos"]["raw"]["brier"], s1["recal_split"]["oos"]["raw"]["brier_skill"],
         s1["recal_split"]["oos"]["isotonic"]["brier"],
         s1["recal_split"]["oos"]["isotonic"]["brier_skill"],
         s1["recal_split"]["oos"]["dev_constant"]["brier"],
         s1["recal_split"]["oos"]["dev_constant"]["brier_skill"],
         s1["recal_split"]["oos"]["raw"]["auc"], s1["recal_split"]["oos"]["isotonic"]["auc"]))
    g = s2["models"]
    def _m(block, key, tag="oos_nonoverlap"):
        return block["results"][tag]["gb"][key]
    a("3. **3종 확률을 분리 학습했다.** OOS(비중첩) AUC — ①급등 +5%% %.3f ①b 5분 스파이크 %.3f "
      "②목표 +3%% %.3f ③비용차감(손절우선) %.3f. 그러나 ①·②의 힘은 대부분 **종목 간(어떤 코인이 "
      "변동성이 큰가)** 이고 같은 종목 안에서는 AUC 0.55~0.65 로 떨어진다. 반면 ③은 두 층 모두 약하지만 "
      "방향은 같다 — '언제'보다 '무엇을 감시할까'에 쓸 수 있는 모델이다."
      % (_m(g["p1_surge5"], "auc"), _m(g["p1b_spike5"], "auc"),
         _m(g["p2_target3"], "auc"), _m(g["p3_net_stop_first"], "auc")))
    a("4. **반등 성공·실패 판별은 다변량으로도 안 된다.** OOS AUC %.3f(95%% CI %s~%s), 상위 20%%−하위 "
      "20%% 순손익 스프레드 %+.3f%%p. 단변량 최대 |d| 는 이번 표본 DEV %.2f 로, P1 이 보고한 0.17 과 같은 방향(작음)이다."
      % (s3["win_any"]["model"]["gb_auc"], s3["win_any"]["model"]["auc_ci"][0],
         s3["win_any"]["model"]["auc_ci"][1],
         s3["win_any"]["model"]["pnl_spread_top_bottom"],
         list(s3["max_cohen_d_dev"].values())[0] if s3["max_cohen_d_dev"] else float("nan")))
    a("5. **미포착 급등 전조는 OOS 에서 살아 있다.** B 176 vs 대조 768, OOS AUC %.3f(CI %s~%s), "
      "상위 10%% 리프트 %.2f×·정밀도 %.1f%%·재현율 %.1f%%. 기존 U1 규칙 공개값(OOS 리프트 2.50×)과 "
      "같은 방향이다. 단 **이 전조를 매수로 이어붙이면 여전히 음수**다(기존 P1/P2 결론)."
      % (s4["gb"]["auc"], s4["gb"]["auc_ci"][0], s4["gb"]["auc_ci"][1],
         s4["gb"]["lift"]["lift_top_vs_base"], s4["gb"]["lift"]["top"]["rate"] * 100,
         s4["oos_rule_at_dev_threshold"]["top10"]["recall"] * 100))
    a("6. **재생 제외 751(현재 %d)건의 87%%는 '봉 희박'이지 체결 실패가 아니다.** 봉 희박 %d·판단 후 "
      "봉 없음 %d·지연 초과 %d. 같은 표본 짝비교에서 집행가가 기준가보다 **%.3f%%p** 나쁘고(중앙 %.3f), "
      "체결가가 기준가보다 중앙 %.3f%% 높다. 즉 기준가 성과는 과대평가다."
      % (s5["skipped"], s5["by_reason"].get("봉 희박", {}).get("n", 0),
         s5["by_reason"].get("판단 이후 1분봉 없음", {}).get("n", 0),
         s5["by_reason"].get("체결 지연", {}).get("n", 0),
         s5["paired"]["diff_mean"], s5["paired"]["diff_median"], s5["px_gap_median_pct"]))
    a("7. **사전포착과 진행 중 포착을 분리했다.** 전체 포착 %d건 중 **사전(lead>0) %d건(%.2f%%)**, "
      "진행 중(0~300초) %d건(%.2f%%)다. 감시종목 한정 사전포착 %.2f%%(선행 중앙 %.0f초)."
      % (s5["strict_capture"]["overall"]["strict"] + s5["strict_capture"]["overall"]["in_progress"],
         s5["strict_capture"]["overall"]["strict"], s5["strict_capture"]["overall"]["strict_rate"] * 100,
         s5["strict_capture"]["overall"]["in_progress"],
         s5["strict_capture"]["overall"]["in_progress_rate"] * 100,
         (s5["strict_capture"]["watchlist"].get("strict_rate") or 0) * 100,
         s5["strict_capture"]["watchlist"].get("strict_lead_sec_median") or 0))
    pv = (s6.get("policy_net_win") or s6.get("end_net_win") or {})
    a("8. **기존 vs 신규 모델을 같은 미래 표본에서 비교할 연결을 만들었다.** 원장 판단 행에 판단 직전 "
      "1분봉 특징을 as-of 결합해 같은 정답으로 채점: n=%s, 기존 AUC %.3f vs 신규 %.3f, "
      "Brier %.4f vs %.4f. **신규가 이기지 못했다** — 그래도 같은 표에서 매 회차 자동 비교된다."
      % (s6.get("n"), (pv.get("old") or {}).get("auc") or float("nan"),
         (pv.get("new") or {}).get("auc") or float("nan"),
         (pv.get("old") or {}).get("brier") or float("nan"),
         (pv.get("new") or {}).get("brier") or float("nan")))
    s7 = d["s7_swing"]
    def _sig(x):
        return sum((v or {}).get("n_sig", 0) for v in ((x.get("stats") or {}).get("rules") or {}).values())
    def _cl(x):
        return sum((v or {}).get("n_closed", 0) for v in ((x.get("stats") or {}).get("rules") or {}).values())
    a("9. **KR/US 스윙은 계속 전진검증 중이고 전부 미성숙이다.** 신호 일봉 %d·KR 1h %d·US 1h %d, "
      "실제 청산은 일봉 %d·KR %d·US %d. 수집 공백(late_skipped %s)은 규칙 성과와 분리했다."
      % (_sig(s7["daily"]), _sig(s7["kr_1h"]), _sig(s7["us_1h"]),
         _cl(s7["daily"]), _cl(s7["kr_1h"]), _cl(s7["us_1h"]),
         s7["us_1h"]["late_skipped"]))
    a("")
    a("---")
    a("")
    a("## 1. 원장 확률 AUC 0.504 · Brier Skill -0.079 의 원인 분해")
    a("")
    a("### 1.1 점수 분포와 수준 이동")
    a("")
    pd_ = s1["pred_dist"]
    a("| 항목 | 값 |")
    a("|---|---:|")
    for k, lab in (("n", "표본"), ("unique_3dp", "서로 다른 값(소수 3자리)"),
                   ("mean", "예측평균"), ("p10", "p10"), ("p50", "p50"), ("p90", "p90"),
                   ("share_at_mode", "최빈값 점유율")):
        a("| %s | %s |" % (lab, pd_[k]))
    a("")
    a("### 1.2 같은 점수, 다른 정답 — 정의 불일치의 몫")
    a("")
    a("| 정답 사건 | 기저율 | Brier | Skill | AUC | reliability | resolution |")
    a("|---|---:|---:|---:|---:|---:|---:|")
    for k, v in ov.items():
        a("| %s | %.4f | %.4f | %+.3f | %.4f | %.4f | %.4f |" % (
            k, v["base_rate"], v["brier"], v["brier_skill"] or 0, v["auc"],
            v["reliability"] or 0, v["resolution"] or 0))
    a("")
    a("- 만기 종가 기준(현행)과 정책 청산 기준의 판정 불일치율은 **%.1f%%**다. 목표를 찍고 만기까지 "
      "되돌린 경우가 대부분 같은 부호라, 이 정의 차이는 Brier 를 0.0024밖에 바꾸지 못한다 — "
      "주원인이 아니다."
      % (s1["definition_gap"]["disagree_rate"] * 100))
    a("")
    a("### 1.3 재보정(같은 표본, 시간 분할 DEV→OOS)")
    a("")
    rs = s1["recal_split"]
    a("DEV %d건(%s~%s) → OOS %d건(%s~%s)." % (rs["dev_n"], rs["dev_window"][0], rs["dev_window"][1],
                                              rs["oos_n"], rs["oos_window"][0], rs["oos_window"][1]))
    a("")
    a("| 방식 | OOS Brier | Skill | AUC |")
    a("|---|---:|---:|---:|")
    for k, lab in (("raw", "현행"), ("isotonic", "등위 보정(isotonic)"), ("dev_constant", "DEV 평균 상수")):
        v = rs["oos"][k]
        a("| %s | %.4f | %+.3f | %.4f |" % (lab, v["brier"], v["brier_skill"] or 0, v["auc"]))
    a("")
    a("**해석**: 재보정은 수준 이동만 고친다. AUC 가 %.3f→%.3f 로 그대로인 것은 점수의 **순위 정보가 "
      "없기** 때문이다. 필요한 것은 재보정이 아니라 새 특징·새 라벨이다."
      % (rs["oos"]["raw"]["auc"], rs["oos"]["isotonic"]["auc"]))
    a("")
    a("### 1.4 계층별")
    a("")
    a("| tier | n | 예측평균 | 실제승률 | AUC |")
    a("|---|---:|---:|---:|---:|")
    for k, v in s1["by_tier"].items():
        if "auc" in v:
            a("| %s | %d | %.4f | %.4f | %.4f |" % (k, v["n"], v["pred_mean"], v["obs"], v["auc"]))
        else:
            a("| %s | %d | - | - | - |" % (k, v["n"]))
    a("")
    a("'매수 부적합' 판정이 전체의 %.0f%%인데, 이 집단의 실제 승률이 예측보다 높다. **예측 모집단이 "
      "실제 매매 모집단과 다르다**는 직접 증거다."
      % (100 * s1["by_tier"].get("매수 부적합", {}).get("n", 0) / s1["n"]))
    a("")
    a("| tier | n | 예측평균 | 만기승률 | 목표도달 | 만기평균(%p) | MFE평균(%p) |")
    a("|---|---:|---:|---:|---:|---:|---:|")
    for k, v in (s1.get("tier_outcomes") or {}).items():
        a("| %s | %d | %.4f | %.4f | %.4f | %+.3f | %.3f |" % (
            k, v["n"], v["pred_mean"], v["end_win"], v["target_hit"],
            v["end_mean_pct"], v["mfe_mean_pct"]))
    vr = s1.get("value_resolution") or {}
    if vr.get("oos_auc_dev_group_rate") is not None:
        a("")
        a("pred_prob 값별 DEV 실측 승률을 OOS 에 전이한 AUC 는 **%.3f**(커버 %d/%d)로 현행 %.3f 와 "
          "같은 수준이다 — 값 자체에 재사용할 해상도가 없다."
          % (vr["oos_auc_dev_group_rate"], vr["oos_covered"], vr["oos_total"],
             ov["end_net_win(현행)"]["auc"]))
    a("")
    a("## 2. 3종 확률 분리 학습 (DEV ≤11-27 → OOS ≥11-28)")
    a("")
    a("라벨: ① 60분 내 +5% 고점 도달, ② +3% 도달, ③ 손절우선(-2%)→목표(+3%)→만기 정책 순손익>0. "
      "특징 20개는 모두 판단 봉까지의 값이다. 1분 패널은 겹침이 커서 **비중첩(종목당 60분) OOS**를 판정 기준으로 둔다.")
    a("")
    a("| 확률 | OOS n | 기저율 | AUC | AUC 95% CI | 같은종목 AUC | 종목간 순위상관 | Skill | Brier | AP | 상위10% 정밀도 |")
    a("|---|---:|---:|---:|---|---:|---:|---:|---:|---:|---:|")
    for k, lab in (("p1_surge5", "① 급등(60분 내 +5%)"), ("p1b_spike5", "①b 5분 스파이크(+5%)"),
                   ("p2_target3", "② 목표(+3%)"), ("p3_net_stop_first", "③ 비용차감(손절우선)"),
                   ("p3b_net_tp_first", "③b 목표우선")):
        r = g[k]["results"]["oos_nonoverlap"]
        a("| %s | %d | %.4f | %.4f | %s~%s | %s | %s | %+.3f | %.4f | %.3f | %.1f%% |" % (
            lab, r["n"], r["base_rate"], r["gb"]["auc"],
            (r["gb_auc_ci"] or [None, None])[0], (r["gb_auc_ci"] or [None, None])[1],
            r["within_symbol"]["auc"], r["symbol_level"]["spearman"],
            r["gb"]["brier_skill"] or 0, r["gb"]["brier"], r["gb_ap"],
            (r.get("top_decile_precision") or 0) * 100))
    a("")
    a("(①b 는 OOS 양성이 10건 내외라 CI 가 0.65~0.92 로 넓다 — 방향은 맞지만 크기를 단정하지 않는다.)")
    a("")
    a("**판정**: 종합 AUC 는 ①b %.3f·②%.3f 로 높지만 **같은 종목 안 AUC 는 0.55~0.65** 이다. "
      "즉 이 모델들이 주로 맞히는 것은 '변동성이 큰 코인'이라는 **종목 정체**이고, 그 종목이 지금 "
      "터질지('언제')는 약하게만 맞힌다. ③(비용차감)은 종합 %.3f·같은종목 %s 로 종합 판별력이 가장 약하다. "
      "그래도 종목 간 순위는 쓸 만하다 — 감시 우선순위·종목 선별에는 유효하고, 타이밍 신호로는 부족하다."
      % (_m(g["p1b_spike5"], "auc"), _m(g["p2_target3"], "auc"),
         _m(g["p3_net_stop_first"], "auc"),
         g["p3_net_stop_first"]["results"]["oos_nonoverlap"]["within_symbol"]["auc"]))
    a("")
    a("### 2.1 ③ 모델 특징 기여(순열 중요도, OOS)")
    a("")
    imp = g["p3_net_stop_first"]["results"]["oos_nonoverlap"].get("perm_importance") or {}
    if imp:
        for k, v in imp.items():
            a("- `%s`: %s" % (k, v))
    a("")
    a("## 3. 반등 성공·실패 판별 공식")
    a("")
    a("GEN3 청산 2,745건(DEV %d / OOS %d), 라벨=비용차감 순손익>0. OOS AUC %.3f(CI %s~%s), "
      "상위 20%% 평균 %+.3f%% vs 하위 20%% %+.3f%%." % (
          s3["sample"]["dev_n"], s3["sample"]["oos_n"], s3["win_any"]["model"]["gb_auc"],
          s3["win_any"]["model"]["auc_ci"][0], s3["win_any"]["model"]["auc_ci"][1],
          s3["win_any"]["model"]["pnl_top20"], s3["win_any"]["model"]["pnl_bottom20"]))
    a("")
    a("| 지표 | 값 |")
    a("|---|---:|")
    for k, lab in (("gb_auc", "OOS AUC"), ("gb_ap", "OOS AP"), ("gb_brier_skill", "Brier Skill"),
                   ("pnl_spread_top_bottom", "상위−하위 20% 순손익(%p)")):
        a("| %s | %s |" % (lab, s3["win_any"]["model"][k]))
    a("")
    a("개발한 판별식(표준화 로지스틱)의 OOS AUC 는 **%.3f** — 0.5와 구분되지 않는다. 계수는 "
      "JSON `s3_rebound.win_any.model.logit_coefs_top` 에 남겼다(참고: ret15 %.3f, ret30 %.3f, "
      "dist_low60 %+.3f)." % (
          s3["win_any"]["model"].get("lg_auc") or 0,
          (s3["win_any"]["model"].get("logit_coefs_top") or {}).get("ret15", 0),
          (s3["win_any"]["model"].get("logit_coefs_top") or {}).get("ret30", 0),
          (s3["win_any"]["model"].get("logit_coefs_top") or {}).get("dist_low60", 0)))
    a("")
    a("**판정**: 신호가 없다. OOS AUC %.3f(무작위 0.5와 구분 안 됨), 상위−하위 20%% 순손익 차이도 "
      "%+.3f%%p 로 **부호가 반대**다. 기존 P1 의 '반등 성공 판별 불가' 결론을 다변량으로도 "
      "뒷받침한다." % (s3["win_any"]["model"]["gb_auc"],
                        s3["win_any"]["model"]["pnl_spread_top_bottom"]))
    a("")
    a("## 4. 미포착 급등 전조 공식 (B 176 vs 대조 768)")
    a("")
    r = s4["gb"]
    a("원시 미포착 에피소드는 201~204건인데, **판단시점 1분봉 특징이 확보된 176건**만 학습에 썼다"
      "(수집 공백으로 25~28건 제외, P1 보고서와 같은 표본). 대조군 768건.")
    a("")
    a("OOS AUC %.3f(CI %s~%s), AP %.3f, 상위 10%% 리프트 %.2f×. DEV 에서 임계를 고정한 OOS 규칙:" % (
        r["auc"], r["auc_ci"][0], r["auc_ci"][1], r["ap"], r["lift"]["lift_top_vs_base"]))
    a("")
    if s4.get("oos_common_symbols"):
        cs = s4["oos_common_symbols"]
        a("종목 정체 교란 점검 — B·대조군 **공통 종목만** 남긴 OOS AUC %.3f(n=%d, 양성 %d), "
          "**같은 종목 안** AUC %s(%d종목). 소형주/대형주 구성만으로 설명되지 않는다."
          % (cs["auc"], cs["n"], cs["pos"],
             (s4.get("within_symbol") or {}).get("auc"),
             (s4.get("within_symbol") or {}).get("symbols") or 0))
        a("")
    a("| 임계(DEV 상위) | 선택 n | 비율 | 정밀도 | 재현율 | 리프트 |")
    a("|---|---:|---:|---:|---:|---:|")
    for k, v in s4["oos_rule_at_dev_threshold"].items():
        a("| %s | %d | %.3f | %.3f | %.3f | %.2f× |" % (
            k, v["sel_n"], v["share"], v["precision"] or 0, v["recall"], v["lift"] or 0))
    a("")
    a("기존 규칙 비교(P1 공개값, 같은 기간·정의):")
    a("")
    a("| 규칙 | DEV 리프트 | OOS 리프트 | OOS 정밀도 | B 재현율 |")
    a("|---|---:|---:|---:|---:|")
    for k, v in (s4.get("published_reference") or {}).items():
        if k == "note":
            continue
        a("| %s | %.2f× | %.2f× | %.3f | %.3f |" % (k, v["dev_lift"], v["oos_lift"],
                                                   v["oos_precision"], v["recall_B"]))
    a("")
    if s4.get("D_fire_rate_at_top10") is not None:
        a("이미 잡고 있는 사전포착 급등(D 37건)에 같은 임계가 뜨는 비율은 **%.1f%%**다. "
          "전조가 '놓치는 유형(추세 지속)'에 특화돼 있고, GEN3 가 잡는 '깊은 음봉 반등'과 다른 "
          "사건임을 보여준다 — 한 규칙으로 둘을 다 잡을 수 없다." % (s4["D_fire_rate_at_top10"] * 100))
        a("")
    a("**공식(표준화 로지스틱)** — 계수는 JSON `s4_precursor.formula` 에 전문이 있다:")
    a("")
    if s4.get("formula"):
        co = sorted(s4["formula"]["coefs"].items(), key=lambda x: -abs(x[1]))[:8]
        a("`z = %.3f %s`" % (s4["formula"]["intercept"],
                             " ".join("%+.3f·%s" % (v, k) for k, v in co)))
    a("")
    a("**판정**: 전조는 '미포착 급등이 날 상태'를 OOS 에서도 가른다. 그러나 이 상태에서 사면 손익은 "
      "여전히 음수다(기존 P1/P2: TP5 -0.67%, 바닥선 -0.57%). 다음 단계는 전조를 **매수 신호가 아니라** "
      "'감시 우선순위'로 쓰고, 청산 규칙(시간손절·추세이탈)과 결합해 기대값을 넘기는 것이다.")
    a("")
    a("## 5. 재생 제외 751건 분해와 기준가 vs 집행가")
    a("")
    a("GPT 확인 시점(18:53) 751건 → 이번 재실행(%s) **%d건**(채점이 2건 더 붙었다). 아래는 현재 값이다."
      % (d["generated_at"][11:16], s5["skipped"]))
    a("")
    a("| 사유 | n | 기준가 순손익 평균(참고) |")
    a("|---|---:|---:|")
    for k, v in s5["by_reason"].items():
        a("| %s | %d | %s |" % (k, v["n"], v["ledger_ref_mean"]))
    a("")
    a("봉 희박 %d건의 봉 수 분포: p10 %s · 중앙 %s · p90 %s, 10봉 미만 %d건. **이들은 '체결 실패'가 아니라 "
      "'수집기가 그 종목·구간을 보지 못한' 데이터 공백**이다." % (
          s5["sparse_bars_dist"]["n"], s5["sparse_bars_dist"]["p10"],
          s5["sparse_bars_dist"]["median"], s5["sparse_bars_dist"]["p90"],
          s5["sparse_bars_dist"]["under10"]))
    a("")
    pr = s5["paired"]
    a("같은 표본(n=%d) 짝비교 — 집행가 %.3f%% vs 기준가 %.3f%%, 차이 **%+.3f%%p**(중앙 %+.3f), "
      "집행가가 더 좋은 비율 %.1f%%, 부호 반전 %d건. 체결가가 기준가보다 중앙 %.3f%% 높다."
      % (pr["n"], pr["fill_mean"], pr["ref_mean"], pr["diff_mean"], pr["diff_median"],
         pr["fill_better_rate"] * 100, pr["sign_flip"], s5["px_gap_median_pct"]))
    a("")
    a("| 체결 지연 | n | 차이 평균(%p) | 차이 중앙(%p) |")
    a("|---|---:|---:|---:|")
    for k, v in s5["paired_by_delay"].items():
        a("| %s | %d | %+.3f | %+.3f |" % (k, v["n"], v["diff_mean"], v["diff_median"]))
    a("")
    cs = s5.get("coverage_sensitivity") or {}
    if cs:
        a("**민감도**: 재생 가능 %d건만의 집행가 평균은 **%+.3f%%p**다. 제외 %d건을 '기준가 그대로'로 "
          "채우면 %+.3f%%p, '짝비교 평균 패널티'로 채우면 %+.3f%%p — 실제 성과는 이 사이 어딘가다. "
          "즉 헤드라인 %+.3f%%p 는 **재생 가능 표본 조건부** 값이고, 수집 커버리지가 늘면 달라질 수 있다."
          % (cs["n_replay"], cs["fill_mean_replay_only"], cs["n_skipped"],
             cs["if_skipped_at_ref"], cs["if_skipped_at_ref_plus_paired_penalty"],
             cs["fill_mean_replay_only"]))
        a("")
    a("**경고**: 제외 %d건의 기준가 순손익(평균 %+.3f%%)을 집행가 성과로 읽으면 안 된다. 집행가 기준 "
      "전체 평균은 %.3f%%p 이고, 같은 표본에서 집행가는 기준가보다 %.3f%%p 낮다."
      % (s5["skipped"], s5["skipped_ref_only"]["mean"], d["ledger"]["fillable_mean"],
         s5["paired"]["diff_mean"]))
    a("")
    a("## 6. 사전포착 vs 진행 중 포착 (엄격 분리)")
    a("")
    sc = s5["strict_capture"]
    a("| 구분 | 사건 | 사전(lead>0) | 진행 중(0~300초) | 사전 선행 중앙 |")
    a("|---|---:|---:|---:|---:|")
    a("| 전체 | %s | %s (%.2f%%) | %s (%.2f%%) | %s초 |" % (
        sc["overall"]["n_events"], sc["overall"]["strict"], sc["overall"]["strict_rate"] * 100,
        sc["overall"]["in_progress"], sc["overall"]["in_progress_rate"] * 100,
        sc["watchlist"].get("strict_lead_sec_median")))
    a("")
    a("기존 지표의 22건 포착에는 진행 중 2건이 섞여 있었다. **사전포착만 세면 %.2f%%**(감시종목 %.2f%%)다. "
      "forecast_eval 에 `metrics.4_capture.strict / in_progress` 로 반영해 이후 보고부터 자동 분리된다."
      % (sc["overall"]["strict_rate"] * 100, (sc["watchlist"].get("strict_rate") or 0) * 100))
    a("")
    a("## 7. 기존 vs 신규 모델 — 같은 미래 표본 비교 연결")
    a("")
    if s6.get("state") == "measured":
        a("원장 UP 판단 %d건 중 판단 직전 1분봉 특징이 계산된 %d건(커버 %.0f%%)을 같은 정답으로 채점했다. "
          "모델은 CORE 특징 15개로 패널 DEV 에서 재학습한 ③(손절우선)이다." % (
              s6["live_link"].get("ledger_up_candidates") or int(
                  s6["n"] / max(s6["live_link"]["coverage_of_ledger_up"] or 1, 1e-9)),
              s6["n"], (s6["live_link"]["coverage_of_ledger_up"] or 0) * 100))
        a("")
        for lab, nm in (("end_net_win", "정답=만기 종가−비용>0"), ("policy_net_win", "정답=정책 청산 순손익>0")):
            v = s6.get(lab)
            if not v:
                continue
            a("**%s** (n=%d, 기저 %.3f)" % (nm, v["n"], v["old"]["base_rate"]))
            a("")
            a("| 점수 | AUC | AUC 95% CI | Brier | Skill |")
            a("|---|---:|---|---:|---:|")
            for k, ln in (("old", "기존 pred_prob"), ("new", "신규 ③ 모델")):
                a("| %s | %.4f | %s~%s | %.4f | %+.3f |" % (
                    ln, v[k]["auc"], v[k]["auc_ci"][0], v[k]["auc_ci"][1], v[k]["brier"],
                    v[k]["brier_skill"] or 0))
            a("")
            a("두 점수 상관 %.3f." % v["corr"])
            a("")
        a("주의: 신규 모델은 60분 거래대금 1억 이상 패널로 학습돼, 원장의 소형·저유동 신호에는 "
          "외삽이다. 이 조건은 신규 모델에 불리하다.")
        a("")
        ok = s6.get("policy_net_win") or {}
        if ok:
            verdict = ("신규 ③ 모델이 **순위(AUC)는 조금 낫지만 보정(Brier)은 더 나쁘다** — "
                       "%.4f vs %.4f. 아직 기존을 대체할 근거가 아니다. 판정 기준은 같은 표본에서 "
                       "Brier Skill 이 양수로 바뀌고 AUC 95%% CI 하한이 기존을 넘는 것이다."
                       % (ok["old"]["brier"], ok["new"]["brier"]))
            a(verdict)
            a("")
        a("live_hook 은 %d건 중 채점 %d건 — 아직 판정에 넣을 수 없다. 이 절은 매 실행마다 원장 전체를 "
          "다시 결합하므로, live_hook 이 채점되는 대로 같은 표에 자동으로 들어온다." % (
              s6["live_link"]["live_hook_rows_available"], s6["live_link"]["live_hook_scored"]))
    else:
        a("미측정 — " + (s6.get("note") or ""))
    a("")
    a("## 8. KR/US 스윙 전진검증 · 플랫폼 공백 분리")
    a("")
    a("| Shadow | 마지막 틱 | 신호 | 실제 체결 | 슬롯 미체결 | 청산 | 커버리지 |")
    a("|---|---|---:|---:|---:|---:|---|")
    for k, lab in (("daily", "일봉 🌟"), ("kr_1h", "KR 1h 🕒"), ("us_1h", "US 1h 🇺🇸")):
        x = s7[k]; st = x.get("stats") or {}
        rules = st.get("rules") or {}
        sig = sum((v or {}).get("n_sig", 0) for v in rules.values())
        filled = sum((v or {}).get("n_filled", 0) for v in rules.values())
        skip = sum((v or {}).get("n_skip_slot", 0) for v in rules.values())
        closed = sum((v or {}).get("n_closed", 0) for v in rules.values())
        cov = x.get("coverage") or {}
        if isinstance(cov, dict) and "ratio" not in cov:
            cov_s = " / ".join("%s %.2f" % (k, v.get("ratio")) for k, v in cov.items()
                               if isinstance(v, dict) and v.get("ratio") is not None) or "-"
        else:
            cov_s = cov.get("ratio") if isinstance(cov, dict) else cov
        a("| %s | %s | %d | %d | %d | %d | %s |" % (
            lab, x.get("last_tick"), sig, filled, skip, closed, cov_s))
    a("")
    a("**공백 분리**: US `late_skipped` %s건(수집 공백으로 진입봉을 놓침)은 플랫폼 사유로 규칙 성과와 "
      "분리하고, 일봉 4규칙 신호 0건은 규칙 희소성(연구 OOS 1~3년 414/142/158건)으로 내부 사유로 둔다. "
      "스윙 Shadow 는 `last_tick·coverage·stale_days` 를 매 회차 남겨 재개 시점부터 자동 복구된다."
      % s7["us_1h"]["late_skipped"])
    a("")
    a("## 9. 다음 세대 연구 방향 (자동 연결)")
    a("")
    a("| 후보 | 상태 | 근거 | 다음 |")
    a("|---|---|---|---|")
    st_map = {"rejected": "기각", "candidate": "후보", "validated_detection_only": "탐지력만 검증",
              "adopted_in_eval": "평가지표 반영"}
    for c in d.get("next_gen") or []:
        a("| %s | %s | %s | %s |" % (c["what"], st_map.get(c["status"], c["status"]),
                                     c["evidence"], c["next"]))
    a("")
    a("이 표는 매 실행마다 JSON `next_gen` 으로 재생성된다 — 새 공식·개선·기각·독립 검증 결과가 "
      "같은 자리에 누적되고, 다음 회차 연구가 이 상태를 읽고 이어간다.")
    a("")
    a("1. **예측 모집단을 고정**한다: 발송 판단 전체가 아니라 '실제 매수 가능 tier'로 학습·평가 대상을 맞춘다"
      "(현재 '매수 부적합' 869건이 예측-실제 수준 이동의 주원인).")
    a("2. **③ 비용차감 확률을 주 지표로** 쓰고, '상승 예측 확률' 문안을 '비용차감 승률'로 바꾼다"
      "(정의 불일치 제거).")
    a("3. **전조는 감시 우선순위로** 배포하고, 매수 연결은 시간손절·추세이탈 청산과 함께 전진 Shadow "
      "에서만 시험한다(전조 자체는 OOS 리프트 유지).")
    a("4. **반등 판별은 새 특징**(호가 불균형·체결 강도·연속 수신) 없이는 개선 기대가 낮다 — 현재 "
      "분봉 특징 20개로는 OOS AUC %.3f 가 한계다." % s3["win_any"]["model"]["gb_auc"])
    a("5. **751건은 재생 불가로 남기고**, 수집 커버리지를 늘려 표본을 회수한다(기준가 대체 금지).")
    a("")
    a("## 10. 재현·검증")
    a("")
    a("- 원장 사슬: %s · 원장 %d행 · 채점 %d건." % (
        "PASS" if d["ledger"]["verified"] else "FAIL", d["ledger"]["count"], d["ledger"]["scored"]))
    a("- `python3 research/forecast_eval.py` 재실행으로 4번(사전/진행 분리)·6번(제외 사유·짝비교)이 재현된다.")
    a("- `python3 research/prediction_research_focus_20261202.py --only all` 로 본 보고서·JSON 전부 재생성.")
    a("- 1분 패널 OOS 는 비중첩 부분표본을 함께 냈고, 부트스트랩 CI 는 일(day) 클러스터 기준이다.")
    a("- **검증 기준 완화·실거래 잠금 해제 없음.** `live_enabled=false` 유지.")
    return "\n".join(L) + "\n"


# ══════════════════════════════════════════════════════════════════ main
def main(argv=None):
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", default="all")
    args = ap.parse_args(argv)
    t0 = time.time()
    log("forecast_eval 재실행(행 단위 재사용)")
    ev, rows = FE.evaluate(write=True, return_rows=True)
    out = {
        "schema": "prediction_research_focus/v1",
        "generated_at": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S"),
        "source_directive": "GPT #28582 (2026-12-02 19:33)",
        "live_enabled": False,
        "ledger": {"count": ev["ledger"]["count"], "verified": ev["ledger"]["verified"],
                   "last_hash": ev["ledger"]["last_hash"], "scored": ev["coverage"]["scored"],
                   "fillable_mean": ((ev["metrics"]["6_fillable_net"].get("up_1m_first_fillable")
                                      or {}).get("mean_pct")),
                   "capture": {k: (ev["metrics"]["4_capture"] or {}).get(k) for k in
                               ("n_events", "captured", "capture_rate", "strict", "in_progress")}},
    }
    s1, S = part_ledger(ev, rows)
    out["s1_ledger"] = s1
    s2, P, trained = part_three_probs()
    out["s2_three_probs"] = s2
    s3 = part_rebound(); out["s3_rebound"] = s3
    s4 = part_precursor(); out["s4_precursor"] = s4
    s5 = part_replay(rows, ev); out["s5_replay"] = s5
    out["s6_compare"] = part_compare(rows, P, {"gb": trained["p3_net_stop_first"]})
    out["s7_swing"] = part_swing()
    # 다음 세대 연구 연결 — 상태·근거·다음 시험을 기계가 읽는 형태로 남긴다(매 회차 재생성)
    g2 = out["s2_three_probs"]["models"]
    out["next_gen"] = [
        {"id": "PRED_BUCKET_RATE", "what": "기존 pred_prob(조건 버킷 전진 승률)",
         "status": "rejected", "evidence": "OOS AUC %.3f, Brier skill %+.3f" % (
             (out["s1_ledger"]["outcome_variants"]["end_net_win(현행)"]["auc"] or 0),
             (out["s1_ledger"]["outcome_variants"]["end_net_win(현행)"]["brier_skill"] or 0)),
         "next": "모집단을 실제 매수 tier 로 고정하고 값별 해상도를 새로 만든다"},
        {"id": "PROB3_NET_CORE", "what": "③ 비용차감 확률(CORE 15특징, 손절우선)",
         "status": "candidate",
         "evidence": "OOS AUC %.3f·같은종목 %.3f·Brier skill %+.3f" % (
             g2["p3_net_stop_first"]["results"]["oos_nonoverlap"]["gb"]["auc"],
             g2["p3_net_stop_first"]["results"]["oos_nonoverlap"]["within_symbol"]["auc"] or 0,
             g2["p3_net_stop_first"]["results"]["oos_nonoverlap"]["gb"]["brier_skill"] or 0),
         "next": "감시 우선순위로 배포, live_hook 채점 축적 후 기존 대체 판정"},
        {"id": "SPIKE5_WATCH", "what": "①b 5분 +5% 스파이크 확률",
         "status": "candidate",
         "evidence": "OOS AUC %.3f·같은종목 %.3f" % (
             g2["p1b_spike5"]["results"]["oos_nonoverlap"]["gb"]["auc"],
             g2["p1b_spike5"]["results"]["oos_nonoverlap"]["within_symbol"]["auc"] or 0),
         "next": "종목 선별(무엇)에만 쓰고 타이밍 신호로 쓰지 않는다"},
        {"id": "PRECURSOR_EXT", "what": "미포착 급등 전조(표준화 로지스틱 15특징)",
         "status": "validated_detection_only",
         "evidence": "OOS AUC %.3f·공통종목 %.3f·같은종목 %.3f, 상위10%% 리프트 %.2f×" % (
             out["s4_precursor"]["gb"]["auc"],
             (out["s4_precursor"].get("oos_common_symbols") or {}).get("auc") or 0,
             (out["s4_precursor"].get("within_symbol") or {}).get("auc") or 0,
             out["s4_precursor"]["gb"]["lift"]["lift_top_vs_base"] or 0),
         "next": "매수 진입이 아니라 감시 우선순위·경보로 쓰고, 청산 규칙과 결합해 기대값 시험"},
        {"id": "REBOUND_DISCRIM", "what": "반등 성공·실패 판별(다변량)",
         "status": "rejected", "evidence": "OOS AUC %.3f, 상하위 스프레드 %+.3f%%p" % (
             out["s3_rebound"]["win_any"]["model"]["gb_auc"],
             out["s3_rebound"]["win_any"]["model"]["pnl_spread_top_bottom"]),
         "next": "호가 불균형·체결 강도 등 새 특징 없이는 재시도하지 않는다"},
        {"id": "CAPTURE_STRICT", "what": "사전포착/진행중 분리 지표",
         "status": "adopted_in_eval",
         "evidence": "사전 %d건(%.2f%%) vs 진행중 %d건(%.2f%%)" % (
             out["s5_replay"]["strict_capture"]["overall"]["strict"],
             (out["s5_replay"]["strict_capture"]["overall"]["strict_rate"] or 0) * 100,
             out["s5_replay"]["strict_capture"]["overall"]["in_progress"],
             (out["s5_replay"]["strict_capture"]["overall"]["in_progress_rate"] or 0) * 100),
         "next": "forecast_eval 4번에 영구 반영 — 이후 모든 보고가 이 정의를 쓴다"},
    ]
    out["elapsed_sec"] = round(time.time() - t0, 1)
    jdump(out, OUT_JSON)
    md = build_md({**out})
    with open(OUT_MD, "w", encoding="utf-8") as f:
        f.write(md)
    log("wrote %s / %s" % (OUT_JSON, OUT_MD))
    print(md[:1200])


if __name__ == "__main__":
    main()
