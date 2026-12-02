#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P2 — 연구 후보의 **검증 신뢰성** 감사 (2026-12-02).

지시(#28012) P2 네 항목
  1) P108 승격 후보 6개 중 2개의 수익률 재현 불일치 원인을 코드·표본·비용·타이밍 단위로 규명
  2) 개발구간 적자 후보 3개를 `hold_pending_oos` 로 분리(자동 승격 차단)  ← 이 파일은 증거 산출, 상태 반영은 p108_hold_pending_oos.py
  3) 210회 시험의 통계적 차이와 실제 양의 기대수익 구분 — OOS 3~4일·표본중첩·반복탐색·다중검정 재평가
  4) 2분 고정 지연 대신 **실제 수신 시각(bar_receipts)** 기준 집행 가능 진입으로 재검증

산출: research/.p234/stage_p2.json (보고서·백데이터의 원자료)
"""
from __future__ import annotations

import json
import os
import pickle
import sys
import time

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p234_common as C

import upbit_p1_p2_deep_research as P12

OUT = os.path.join(C.STAGE, "stage_p2.json")
COST = 0.506          # 11-28 실측 테이커 왕복 중앙값(%)
COST_ENGINE = 0.326   # P108 원장이 쓰는 실측 스프레드+0.10% 평균(%)[P108 엔진 0.326]
HOLD_MIN = 120
PER_DAY = 10
MAP = {"ret5": "f0", "ret15": "f1", "ret30": "f2", "ret60": "f3", "z_ret5": "f4", "z_ret15": "f5",
       "pct": "f6", "vol_ratio": "f7", "z_vol": "f8", "vcontract": "f9", "range_pos": "f10",
       "dist_high60": "f11", "log_tv60": "f12", "ret_from_open": "f13", "up_frac": "f14",
       "tv5_share": "f15", "prior15": "f16", "ret1_sum5": "f17"}


def load_p108():
    conn, _ = C.ro("p108_engine")
    S = pd.read_sql_query(
        "select market,symbol,bar_ts,day,day_i,tod,delay_s,cost_pct,cost_src,spread_bp,"
        "x4_gross,x5_gross,x6_gross,fmax120,c120_pct,lab5_120,created_at,"
        + ",".join("f%d" % i for i in range(18)) + " from p108_samples", conn)
    trials = pd.read_sql_query("select * from p108_trials", conn)
    prom = pd.read_sql_query("select * from p108_promotions", conn)
    counts = dict(
        samples=int(len(S)),
        trials=int(len(trials)),
        trials_promoted=int((trials.verdict == "promoted").sum()),
        trials_watch=int((trials.verdict == "watch").sum()),
        trials_rejected=int((trials.verdict == "rejected").sum()),
        promotions=int(len(prom)),
        distinct_cand_trials=int(trials.cand_id.nunique()),
        rounds=int(pd.read_sql_query("select count(*) c from p108_rounds", conn).c.iloc[0]),
    )
    conn.close()
    return S, trials, prom, counts


def fifo(df, hold_min=HOLD_MIN, per_day=PER_DAY, cooldown=1800, max_open=3, ts_col="bar_ts"):
    """p108_engine._fifo_slots 재현 — 일 10건 · 종목 30분 쿨다운 · 종목당 3슬롯 · 120분."""
    out, cur, used = [], None, 0
    opens, last_sig = {}, {}
    if ts_col not in df.columns:
        df = df.rename(columns={ts_col: "bar_ts"})
        ts_col = "bar_ts"
    d = df.sort_values([ts_col, "symbol"])
    for row in d.itertuples():
        if row.day_i != cur:
            cur, used = row.day_i, 0
            opens, last_sig = {}, {}
        if used >= per_day:
            continue
        op = opens.get(row.symbol)
        row_ts = getattr(row, ts_col)
        if op:
            op = [e for e in op if e + hold_min * 60 > row_ts]
            opens[row.symbol] = op
            if len(op) >= max_open:
                continue
        h = last_sig.get(row.symbol)
        if h is not None and row_ts - h < cooldown:
            continue
        last_sig[row.symbol] = row_ts
        opens.setdefault(row.symbol, []).append(row_ts)
        out.append(row.Index)
        used += 1
    return d.loc[out] if out else d.iloc[0:0]


def apply_conds(df, conds):
    m = pd.Series(True, index=df.index)
    for c in conds:
        col = MAP.get(c["feature"])
        if col is None or col not in df.columns:
            m &= False
            continue
        v = df[col]
        m &= (v >= c["thr"]) if c["op"] == ">=" else (v <= c["thr"])
    return m


def pick_trial(trials, promo):
    """승격 원장(metrics_json)과 같은 값을 낸 시험행을 찾는다(그 시점 상태의 정본)."""
    m = json.loads(promo.metrics_json)
    o = m.get("oos") or {}
    tt = trials[trials.cand_id == promo.cand_id].copy()
    if len(tt) == 0:
        return None
    tt["_dn"] = (tt.mean_net - float(o.get("mean_net", np.nan))).abs()
    tt["_n"] = tt.oos_json.apply(lambda s: json.loads(s)["n"] if s else None)
    exact = tt[(tt._dn < 1e-6) & (tt._n == o.get("n"))]
    if len(exact):
        return exact.sort_values("evaluated_at").iloc[0]
    return tt.sort_values("_dn").iloc[0]


def asof_rows(S, trial):
    conds = json.loads(trial["conds_json"])
    m = apply_conds(S, conds)
    win = S[m & S.day_i.between(int(trial["oos_start"]), int(trial["oos_end"]))]
    return win[win.created_at <= trial["evaluated_at"]]


def pnl_from_bars(sel, bars, receipts, spec, timing, cost_mode, S_cost):
    rows = []
    tp = float(spec[1:])
    for r in sel.itertuples():
        d = C.delay_for(receipts, r.symbol, int(r.bar_ts))
        tr = C.trade_from_bars(bars, r.symbol, int(r.bar_ts), tp, delay=d, timing=timing)
        if tr is None:
            continue
        if cost_mode == "engine":
            cost = float(S_cost.get((r.symbol, int(r.bar_ts)), np.nan))
            if not np.isfinite(cost):
                continue
        else:
            cost = float(cost_mode)
        rows.append(dict(market=r.market, symbol=r.symbol, bar_ts=int(r.bar_ts), day_i=int(r.day_i),
                         gross=tr["gross"], cost=cost, net=tr["gross"] - cost, hit=tr["hit"],
                         delay_s=(d if d is not None else 158.4)))
    return pd.DataFrame(rows)


def main():
    t0 = time.time()
    out = {"schema": "p2_reliability/v1", "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
           "cost_reference_pct": {"measured_taker_rt_median": COST, "engine_spread_plus_fee": COST_ENGINE}}
    C.log("load P108 ledger")
    S, trials, prom, counts = load_p108()
    out["ledger"] = counts
    C.log("load bars / receipts")
    bars, bmeta = C.load_bars()
    receipts, rmeta = C.load_receipts()
    out["bars"] = bmeta
    out["receipts"] = rmeta

    # ── P2-1 후보별 'as-of 재현' — 평가 시점 스냅숏으로 다시 계산
    C.log("P2-1 as-of reproduction")
    prom_trials = trials[trials.verdict == "promoted"].sort_values("evaluated_at")
    S_cost = dict(zip(zip(S.symbol, S.bar_ts), S.cost_pct))
    repro = []
    for _, prow in prom.iterrows():
        cand = prow.cand_id
        tt = trials[trials.cand_id == cand]
        if len(tt) == 0:
            continue
        t_last = pick_trial(trials, prow)
        if t_last is None:
            continue
        win_all = asof_rows(S, t_last)
        win_now = S[apply_conds(S, json.loads(t_last.conds_json))
                    & S.day_i.between(int(t_last.oos_start), int(t_last.oos_end))]
        sel_asof = fifo(win_all)
        sel_now = fifo(win_now)
        rep = json.loads(prow.metrics_json)["oos"]
        rec = {
            "cand_id": cand, "spec": t_last.spec, "window_id": t_last.window_id,
            "evaluated_at": t_last.evaluated_at,
            "promoted_at": prow.promoted_at,
            "oos_days": [int(t_last.oos_start), int(t_last.oos_end)],
            "reported": {"n": rep["n"], "mean_net": round(float(rep["mean_net"]), 4),
                         "prec": rep["prec"], "median": rep["median"]},
            "recompute_asof": {"n": int(len(sel_asof)),
                               "mean_net": round(float((sel_asof["%s_gross" % t_last.spec]
                                                        - sel_asof.cost_pct).mean()), 4) if len(sel_asof) else None},
            "recompute_now": {"n": int(len(sel_now)),
                              "mean_net": round(float((sel_now["%s_gross" % t_last.spec]
                                                       - sel_now.cost_pct).mean()), 4) if len(sel_now) else None},
            "all_trials": [{"window_id": r.window_id, "spec": r.spec, "verdict": r.verdict,
                            "mean_net": round(float(r.mean_net), 4), "n_oos": json.loads(r.oos_json)["n"],
                            "oos": [int(r.oos_start), int(r.oos_end)], "at": r.evaluated_at}
                           for _, r in tt.iterrows()],
        }
        repro.append(rec)

    # 데이터 가변성 증거: 평가 시점 이후 그 OOS 창에 추가된 표본 수
    growth = []
    for rec in repro:
        lo, hi = rec["oos_days"]
        at = rec["evaluated_at"]
        sub = S[S.day_i.between(lo, hi)]
        growth.append({
            "cand_id": rec["cand_id"], "at": at, "oos_days": [lo, hi],
            "rows_at_eval": int((sub.created_at <= at).sum()),
            "rows_now": int(len(sub)),
            "rows_added_after_eval": int((sub.created_at > at).sum()),
            "rows_added_by_day": {int(d): int(((sub.day_i == d) & (sub.created_at > at)).sum())
                                  for d in sorted(sub.day_i.unique())},
        })
    out["p2_1_reproduction"] = repro
    out["p2_1_panel_growth"] = growth

    # ── 비용·타이밍 단위 민감도 (as-of 선택 고정)
    C.log("P2-1 cost/timing sensitivity")
    sens = []
    for rec in repro:
        cand = rec["cand_id"]
        trial = pick_trial(trials, prom[prom.cand_id == cand].iloc[0])
        if trial is None:
            continue
        sel = fifo(asof_rows(S, trial))
        if len(sel) == 0:
            continue
        cells = {}
        for timing in ("receive", "fixed2"):
            for cmode, label in ((0.0, "gross"), (0.326, "cost0326"), ("engine", "cost_engine"), (0.506, "cost0506")):
                df = pnl_from_bars(sel, bars, receipts, trial.spec, timing, cmode, S_cost)
                cells["%s_%s" % (timing, label)] = {
                    "n": int(len(df)),
                    "mean_net": round(float(df.net.mean()), 4) if len(df) else None,
                    "hit": round(float(df.hit.mean()), 4) if len(df) else None,
                }
        sens.append({"cand_id": cand, "spec": trial.spec, "n_sel": int(len(sel)), "cells": cells})
    out["p2_1_cost_timing_sensitivity"] = sens

    # ── P2-2 개발구간 적자 승격 후보 = hold_pending_oos 대상
    dev_neg = []
    for _, prow in prom.iterrows():
        m = json.loads(prow.metrics_json)
        if m.get("dev") and m["dev"]["mean_net"] is not None and m["dev"]["mean_net"] <= 0:
            dev_neg.append({"cand_id": prow.cand_id, "family": prow.family, "spec": m.get("spec"),
                            "promoted_at": prow.promoted_at,
                            "dev_mean_net": m["dev"]["mean_net"], "dev_n": m["dev"]["n"],
                            "dev_days": m["dev"]["n_days"], "dev_days_pos": m["dev"]["n_days_pos"],
                            "oos_mean_net": m["oos"]["mean_net"], "oos_n": m["oos"]["n"],
                            "oos_days_pos": m["oos"]["n_days_pos"],
                            "conds": json.loads(prow.conds_json)})
    out["p2_2_dev_negative_promotions"] = dev_neg

    # ── P2-3 통계 재평가: 6개 승격 후보 (as-of 선택, 실수신 진입, 0.506% 비용)
    C.log("P2-3 statistical re-evaluation")
    stat = []
    trial_count_this_window = {}
    for rec in repro:
        cand = rec["cand_id"]
        trial = pick_trial(trials, prom[prom.cand_id == cand].iloc[0])
        if trial is None:
            continue
        sel = fifo(asof_rows(S, trial))
        df = pnl_from_bars(sel, bars, receipts, trial.spec, "receive", 0.506, S_cost)
        if len(df) < 5:
            stat.append({"cand_id": cand, "n": int(len(df)), "note": "too_few"})
            continue
        ep = C.episodes(df)
        ep_mean = ep.groupby("episode").net.mean()
        ep_day = ep.groupby("episode").day_i.first()
        naive = C.cluster_bootstrap_ci(df.index.values, df.net.values)
        epci = C.cluster_bootstrap_ci(ep_day.values, ep_mean.values)
        dayci = C.day_bootstrap_ci(df.day_i.values, df.net.values)
        p1, kdays = C.sign_flip_p(df.day_i.values, df.net.values, one_sided=True)
        icc, deff, ess = C.design_effect(df.day_i.values, df.net.values)
        # 겹치는 보유 비율
        ov = 0
        for _, g in df.groupby("symbol"):
            ts = np.sort(g.bar_ts.values)
            ov += int((np.diff(ts) < HOLD_MIN * 60).sum()) if len(ts) > 1 else 0
        stat.append({
            "cand_id": cand, "spec": trial.spec, "n": int(len(df)), "n_days": int(df.day_i.nunique()),
            "mean_net": round(float(df.net.mean()), 4), "median_net": round(float(df.net.median()), 4),
            "win": round(float((df.net > 0).mean()), 4), "sum_net": round(float(df.net.sum()), 2),
            "days_pos": "%d/%d" % (int(df.groupby("day_i").net.mean().gt(0).sum()), df.day_i.nunique()),
            "ci_trade_naive": [None if n is None else round(n, 3) for n in naive],
            "ci_episode": [None if n is None else round(n, 3) for n in epci],
            "ci_day_block": [None if n is None else round(n, 3) for n in dayci],
            "n_episodes": int(ep.episode.nunique()),
            "sign_flip_p_one_sided": None if p1 is None else round(p1, 4),
            "sign_flip_min_possible_p": round(1.0 / (2 ** kdays), 4) if kdays else None,
            "icc_within_day": None if icc is None else round(icc, 4),
            "design_effect": None if deff is None else round(deff, 3),
            "n_effective": None if ess is None else round(ess, 2),
            "overlap_pairs": ov,
            "overlap_share": round(ov / max(len(df) - df.symbol.nunique(), 1), 4),
            "mean_delay_s": round(float(df.delay_s.mean()), 1),
        })
    out["p2_3_promotions"] = stat

    # 다중검정: 시험 총수·창별 시험수·BH-FDR
    pvals = [r.get("sign_flip_p_one_sided") for r in stat]
    bh = C.bh_fdr(pvals, 0.05) if all(p is not None for p in pvals) else []
    for r, b in zip(stat, bh if len(bh) else [False] * len(stat)):
        r["bh_fdr_q05_pass"] = bool(b)
    out["p2_3_multiple_testing"] = {
        "trials_total": counts["trials"],
        "candidates_total": counts["distinct_cand_trials"],
        "promotions": counts["promotions"],
        "promoted_verdict_rows": counts["trials_promoted"],
        "bh_fdr_q05_passed": int(sum(1 for b in (bh if len(bh) else []) if b)),
        "bonferroni_alpha_0.05": round(0.05 / max(counts["trials"], 1), 8),
        "note": "p값은 3일 부호전환 정확검정 — 표본일수가 3이면 최소 p=0.125 이므로 어떤 후보도 5% 유의에 도달할 수 없다",
    }

    # 반복 탐색 보정: 같은 OOS 창에서 무작위 규칙 N개의 '최선' 분포
    C.log("P2-3 random-rule max null")
    # 마지막으로 평가된 승격 창의 OOS 3일을 그대로 쓴다
    last = prom_trials.sort_values("evaluated_at").iloc[-1]
    lo, hi = int(last.oos_start), int(last.oos_end)
    oos = S[S.day_i.between(lo, hi)].copy()
    feats = [f for f in MAP.values() if f in oos.columns]
    rng = np.random.default_rng(20261202)
    N = 300
    best = []
    for _ in range(N):
        cols = rng.choice(feats, size=2, replace=False)
        m = pd.Series(True, index=oos.index)
        for col in cols:
            q = float(np.nanquantile(oos[col].values, rng.uniform(0.1, 0.9)))
            m &= (oos[col] >= q) if rng.random() < 0.5 else (oos[col] <= q)
        sub = oos[m]
        if len(sub) < 30:
            continue
        sel = fifo(sub)
        if len(sel) < 10:
            continue
        net = sel["x5_gross"] - sel.cost_pct
        best.append(float(net.mean()))
    obs_best = max((r["mean_net"] for r in stat if r.get("mean_net") is not None), default=None)
    out["p2_3_random_rule_null"] = {
        "n_rules": len(best), "oos_days": [lo, hi],
        "mean_best": round(float(np.mean(best)), 4) if best else None,
        "p90_best": round(float(np.percentile(best, 90)), 4) if best else None,
        "max_best": round(float(np.max(best)), 4) if best else None,
        "observed_best_promotion_mean": obs_best,
        "p_value_of_observed": round(float(np.mean(np.asarray(best) >= obs_best)), 4) if best and obs_best is not None else None,
        "note": "무작위 2조건 규칙 300개를 같은 창·같은 FIFO·같은 청산으로 평가했을 때의 '최선 평균' 분포. 관측 최선값이 이 분포 안이면 탐색효과와 구분되지 않는다",
    }

    # 반복 탐색 분포: 시험 원장 자체의 OOS 평균 분포 (같은 창)
    tr = trials.copy()
    tr["oos_mean"] = tr.oos_json.apply(lambda s: json.loads(s)["mean_net"] if s else np.nan)
    tr["oos_n"] = tr.oos_json.apply(lambda s: json.loads(s)["n"] if s else np.nan)
    tr["oos_days"] = tr.oos_end.astype(str) + "~" + tr.oos_start.astype(str)
    last_win = trials.sort_values("evaluated_at").iloc[-1].window_id
    _best = prom.sort_values("promoted_at").iloc[-1]
    _bt = pick_trial(trials, _best)
    tw = tr[(tr.oos_start == _bt.oos_start) & (tr.oos_end == _bt.oos_end)] if _bt is not None else tr[tr.window_id == last_win]
    mu = float(tw.oos_mean.mean())
    sd = float(tw.oos_mean.std(ddof=1))
    obs = max((r["mean_net"] for r in stat if r.get("mean_net") is not None), default=None)
    from scipy.stats import norm
    z = (obs - mu) / sd if (sd and obs is not None) else None
    exp_cnt = len(tw) * float(norm.sf(z)) if z is not None else None
    out["p2_3_trial_distribution"] = {
        "window_id": last_win, "null_window": [int(_bt.oos_start), int(_bt.oos_end)] if _bt is not None else None,
        "n_trials_in_window": int(len(tw)),
        "oos_mean_mean": round(mu, 4), "oos_mean_sd": round(sd, 4),
        "oos_mean_p95": round(float(tw.oos_mean.quantile(0.95)), 4),
        "oos_mean_max": round(float(tw.oos_mean.max()), 4),
        "oos_mean_min": round(float(tw.oos_mean.min()), 4),
        "by_verdict": {v: {"n": int(len(g)), "mean": round(float(g.oos_mean.mean()), 4),
                           "max": round(float(g.oos_mean.max()), 4)}
                       for v, g in tw.groupby("verdict")},
        "z_of_observed_best": None if z is None else round(z, 2),
        "expected_trials_above_observed_under_normal_null": None if exp_cnt is None else round(exp_cnt, 2),
        "observed_promotions": counts["promotions"],
        "note": "같은 창의 시험 7,232건 OOS 평균 분포를 정규 근사한 기대 개수 — 관측 승격 6건이 우연 기대보다 큰지를 본다(반복 탐색 보정)",
    }

    # OOS 기간·표본 수 요건(전력): 일평균 표준편차 → 0.5%·1.0% 검출에 필요한 일수
    if stat:
        allnet = []
        for rec in repro:
            _p = prom[prom.cand_id == rec["cand_id"]].iloc[0]
            trial = pick_trial(trials, _p)
            if trial is None:
                continue
            sel = fifo(asof_rows(S, trial))
            df = pnl_from_bars(sel, bars, receipts, trial.spec, "receive", 0.506, S_cost)
            allnet.append(df)
        dfp = pd.concat(allnet, ignore_index=True) if allnet else pd.DataFrame()
        if len(dfp):
            daym = dfp.groupby("day_i").net.agg(["mean", "size"])
            sd = float(daym["mean"].std(ddof=1))
            need = {}
            for eff in (0.5, 1.0):
                # 80% 검정력, 양측 5% 근사: n_days ≈ (2.8·sd/eff)^2
                need["%.1f%%" % eff] = int(np.ceil((2.802 * sd / eff) ** 2))
            out["p2_3_power"] = {"between_day_sd_pct": round(sd, 4),
                                 "days_mean": {str(k): round(v, 3) for k, v in daym["mean"].items()},
                                 "days_needed_80pct": need,
                                 "note": "관측된 승격 후보 6개 통합 일평균의 일간 표준편차 기준. 3일 OOS로는 0.5%p 효과를 검출할 수 없다"}

    # ── P2-4 실제 수신 시각 기준 재검증 (사전등록 가설 H1·H2·H3)
    C.log("P2-4 receipt-based entry re-verification")
    panel = pickle.load(open(os.path.join(C.RESEARCH, ".p1p2", "panel_cache.pkl"), "rb"))
    day_all = sorted(panel.day.unique())
    dev_days, oos_days = set(day_all[:-4]), set(day_all[-4:])
    # 수신시각 라벨 패널(같은 행·다른 진입시각)
    C.log("  build receipt-label panel")
    rlab = []
    for mk, b in bars.items():
        sub = panel[panel.market == mk]
        if len(sub) == 0:
            continue
        t = b["t"]
        pos = np.searchsorted(t, sub.t.values)
        pos = np.clip(pos, 0, len(t) - 1)
        ok = t[pos] == sub.t.values
        if not ok.all():
            continue
        dly = np.full(len(t), 158.4)
        r = receipts.get(mk)
        if r is not None:
            rts, rrc = r
            j = np.searchsorted(rts, t)
            j = np.clip(j, 0, len(rts) - 1)
            hit = rts[j] == t
            dly[hit] = (rrc[j][hit] - (t[hit] + 60)).astype(float)
        fb = C.forward_receipt_block(t, b["o"], b["h"], b["l"], b["c"], dly,
                                     horizons=(60, 120))
        d = pd.DataFrame({"market": mk, "t": t})
        for k, v in fb.items():
            d["r_" + k] = v
        d = d.iloc[pos]
        rlab.append(d)
    RL = pd.concat(rlab, ignore_index=True)
    panel = panel.merge(RL, on=["market", "t"], how="left")
    panel["r_net60"] = panel["r_fwd_ret60"] - COST
    panel["r_net120"] = panel["r_fwd_ret120"] - COST
    panel["f_net60"] = panel["fwd_ret60"] - COST
    panel["f_net120"] = panel["fwd_ret120"] - COST
    rules = {
        "H1 변동성압축+거래대금": [("vcontract", "<=", 0.792137), ("vol_ratio", ">=", 0.24261)],
        "H2 저점반등": [("dist_low60", "<=", 0.005014), ("ret5", ">=", 0.0), ("range_pos", "<=", 0.461538)],
        "H3 BTC상대강도+추세": [("rs_btc60", ">=", 0.004741), ("dist_high60", ">=", -0.01), ("up_frac", ">=", 0.5)],
    }
    rule_res = {}
    for name, conds in rules.items():
        m = pd.Series(True, index=panel.index)
        for col, op, thr in conds:
            m &= (panel[col] >= thr) if op == ">=" else (panel[col] <= thr)
        oos = panel[m & panel.day.isin(oos_days)]
        row = {"n_sig_oos": int(len(oos))}
        for tag, netcol, lagcol in (("fixed2min", "f_net120", "fwd_ret120"),
                                    ("receipt", "r_net120", "r_fwd_ret120")):
            sel = fifo(oos.assign(day_i=oos.day, symbol=oos.market), ts_col="t")
            col = "f_net120" if tag == "fixed2min" else "r_net120"
            vals = sel[col].values
            ok = np.isfinite(vals)
            row[tag] = {"n": int(ok.sum()),
                        "mean_net": round(float(np.nanmean(vals)), 4) if ok.any() else None,
                        "sum_net": round(float(np.nansum(vals)), 2)}
        rule_res[name] = row
    out["p2_4_receipt_vs_fixed"] = {
        "oos_days": [str(x) for x in sorted(oos_days)],
        "rules": rule_res,
        "delay_stats": {"n": int(panel.r_entry_ok.notna().sum()),
                        "entry_ok_rate_fixed": round(float(panel.entry_ok.mean()), 4),
                        "entry_ok_rate_receipt": round(float(panel.r_entry_ok.mean()), 4)},
    }

    out["elapsed_s"] = round(time.time() - t0, 1)
    C.jwrite(OUT, out)
    C.log("wrote %s (%.1fs)" % (OUT, time.time() - t0))
    print(json.dumps({k: (v if not isinstance(v, list) else "list[%d]" % len(v))
                      for k, v in out.items()}, ensure_ascii=False, indent=1, default=str)[:3000])


if __name__ == "__main__":
    main()
