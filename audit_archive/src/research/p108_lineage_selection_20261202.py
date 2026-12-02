#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P108 계보 — 5공식 동결 · 종목 순위화(7방식) · 손실폭/손실확률 · 마이크로·라벨 완전성 · 7대 지표.

2026-12-02 GPT 지시 `#28624`(P108 유효 공식 계승 및 종목 선택 최적화 P0~P5)를
**이미 축적된 표본**(`p108_samples`)으로 답하고, 이후 관측은 `p108_shadow_arms.py` 가 잇는다.

읽기 전용: p108_engine.db · upbit_1m.db · upbit_micro.db (mode=ro).
쓰기: research/evaluation_summaries/p108_lineage_selection_20261202.json 하나.

실행
  python3 research/p108_lineage_selection_20261202.py                # 전체
  python3 research/p108_lineage_selection_20261202.py --sections p0,p1
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd

WS = Path("/workspace")
RES = WS / "research"
sys.path.insert(0, str(RES))
import p108_engine as E                                      # noqa: E402
import p108_focus_20261202 as F                              # noqa: E402

KST = timezone(timedelta(hours=9))
STOR = WS / "scheduled-actions"
STATE = STOR / "🔬-자가발전-패턴-연구" / "state"
EDB = STATE / "p108_engine.db"
BARS = STOR / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
MICRO = STOR / "📈-업비트-모의투자-분석" / "state" / "upbit_micro.db"
OUT = RES / "evaluation_summaries" / "p108_lineage_selection_20261202.json"
CACHE = RES / ".p108_lineage_snap_20261202.pkl"

# ── 표본 구간 — 선택(DEV)·채점(OOS) 은 직전 트랙과 **같은 날**을 쓴다(비교 가능).
DEV_DAYS = [20786, 20787]          # 11-29 · 11-30
OOS_DAYS = [20788, 20789]          # 12-01 · 12-02
FREEZE_AT = "2026-12-02 20:45:00"  # 5공식 동결 시각(KST). 이후 표본만 독립 미래.
STEM = 2       # 3슬롯 = 자본 3분할


def ro(path):
    return sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=30)


def log(msg):
    print(f"[{datetime.now(KST):%H:%M:%S}] {msg}", flush=True)


# ─────────────────────────────────────────────────────────── P0: 5공식 정의·동결
BASE_C = [
    {"feature": "ret_from_open", "op": ">=", "thr": 0.05970149114727974},
    {"feature": "range_pos", "op": ">=", "thr": 0.2857142984867096},
]

ARMS_DEF = {
    "A": dict(
        name="눌림+거래량 (pullback+volume)",
        family="m1",
        conds=[{"feature": "ret_from_open", "op": "<=", "thr": -0.10843373835086823},
               {"feature": "vol_ratio", "op": ">=", "thr": 0.9260066151618958}],
        needs=[],
        source="m1 best_dev_net (p108_research_focus_20261202 §2-2)",
        prior=dict(oos_net=2.307, oos_prec=0.6875, oos_n=96, ep_ci_lo=0.5388, dev_net=0.6128),
    ),
    "B": dict(
        name="눌림+얇은 매도잔량 (pullback+thin asks)",
        family="mx",
        conds=[{"feature": "log_ask_depth", "op": "<=", "thr": 17.495963710302536},
               {"feature": "ret_from_open", "op": "<=", "thr": -0.10843373835086823}],
        needs=["log_ask_depth"],
        source="mx best_dev_net (p108_research_focus_20261202 §2-2)",
        prior=dict(oos_net=1.9102, oos_prec=0.60, oos_n=130, ep_ci_lo=-0.5184, dev_net=0.7926),
    ),
    "C": dict(
        name="승격 1호식+매수호가 불균형 (pump+depth imbalance)",
        family="mx",
        conds=BASE_C + [{"feature": "depth_imb", "op": ">=", "thr": 0.16370402647223514}],
        needs=["depth_imb"],
        source="p108_research_focus_20261202 §5-4 failure filter (DEV median)",
        prior=dict(oos_net=1.1835, oos_prec=0.6815, oos_n=248, ep_ci_lo=None, dev_net=-0.622),
    ),
    "D": dict(
        name="승격 1호식+스프레드 필터 (pump+wide spread)",
        family="mx",
        conds=BASE_C + [{"feature": "spread_bp", "op": ">=", "thr": 28.1}],
        needs=["spread_bp"],
        source="p108_research_focus_20261202 §5-4 (OOS 95% CI 하한 최초 양수)",
        prior=dict(oos_net=0.4628, oos_prec=0.5859, oos_n=297, ep_ci_lo=0.4343, dev_net=-1.8472),
    ),
    "E": dict(
        name="승격 1호식+체결 우위 (pump+trade-side imbalance)",
        family="mx",
        conds=BASE_C + [{"feature": "bar5_imb", "op": ">=", "thr": 1.0868}],
        needs=["bar5_imb"],
        source="p108_research_focus_20261202 §5-4",
        prior=dict(oos_net=0.3118, oos_prec=0.6296, oos_n=270, ep_ci_lo=None, dev_net=-0.9081),
    ),
}

EXIT_RULE = dict(tp_pct=5.0, hold_min=120, stop_pct=None,
                 cost="stored: measured spread+0.10% if micro else 0.60% fallback",
                 entry="first 1m bar open after receipt, ≤180s, else no-fill", slots=3,
                 budget_per_day=10, cooldown_min=30)

EXCLUDED_LIVE = {
    "promoted": ["2ef5aa11c253d9de", "64a2ab7545a97709", "9119ab759e0e8038",
                 "801e71ac4e5f8b37", "697beb36a7248202", "4cabb26e9991a9fe"],
    "hold": ["64a2ab7545a97709", "697beb36a7248202", "4cabb26e9991a9fe"],
}


def spec_hash(arm: str) -> str:
    d = ARMS_DEF[arm]
    body = dict(arm=arm, conds=d["conds"], exit=EXIT_RULE, cost="stored", entry=EXIT_RULE["entry"],
                family=d["family"], version="p108_shadow_arms/1.0.0")
    return hashlib.sha256(json.dumps(body, sort_keys=True, ensure_ascii=False).encode()).hexdigest()[:16]


def section_p0(df, frame):
    out = {"freeze_at": FREEZE_AT, "exit": EXIT_RULE, "arms": {}, "excluded_live_candidate": EXCLUDED_LIVE,
           "note": "이번 OOS(12-01·12-02)는 후보 선정에 이미 쓰였다. 아래 OOS 수치는 '선택 표본 재현'이며, "
                   "최종 성과 판정은 동결 이후 표본(p108_shadow_arms)만 쓴다."}
    for arm, d in ARMS_DEF.items():
        r_all = frame.run(d["conds"], DEV_DAYS, OOS_DAYS, cost_mode="stored", spec="x5", selection="all")
        r_fifo = frame.run(d["conds"], DEV_DAYS, OOS_DAYS, cost_mode="stored", spec="x5", selection="fifo")
        # 적용 범위 — 조건에 필요한 피처가 실제로 존재하는 표본 비율
        cov = {}
        for f in d["needs"]:
            col = E.FCOL[f]
            cov[f] = round(float(df[col].notna().mean()), 4)
        sel_mask = E._mask(df, d["conds"])
        out["arms"][arm] = dict(
            name=d["name"], family=d["family"], conds=d["conds"], spec_hash=spec_hash(arm),
            source=d["source"], prior=d["prior"], needs=d["needs"], feature_coverage=cov,
            eligible_rows=int(sel_mask.sum()),
            oos_all={**F.fmt_metrics(r_all["oos"]), "ci_lo": r_all["ci_lo"], "ci_hi": r_all["ci_hi"],
                     "ep_ci_lo": r_all["ep"]["ci_lo"], "ep_n": r_all["ep"]["n"]},
            oos_fifo={**F.fmt_metrics(r_fifo["oos"]), "ci_lo": r_fifo["ci_lo"],
                      "ep_ci_lo": r_fifo["ep"]["ci_lo"]},
            dev_all={**{k: r_all["dev"][k] for k in ("n", "prec", "mean_net", "win")}},
        )
        log(f"P0 {arm} all n={r_all['oos']['n']} net={r_all['oos']['mean_net']} "
            f"prec={r_all['oos']['prec']} ep_ci={r_all['ep']['ci_lo']} | fifo net={r_fifo['oos']['mean_net']}")
    return out


# ─────────────────────────────────────────────────────────── 계좌 시뮬레이터
def account_sim(df, idx, day, ts, sym, gross_col="x5_gross", cost_col="cost_pct",
                slots=STEM, hold_s=E.HOLD * 60, budget_per_day=10):
    """제한 자본 계좌 — **전체 3슬롯**(종목별이 아니라 계좌 단위) · 슬롯당 자본 1/3 · 120분 보유.

    `idx` 는 수용한 신호(시간순). 반환: 거래별 순손익(자본 대비) 과 일별 곡선.
    """
    out, open_until, used, cur = [], [], 0, None
    for i in idx:
        d = int(day[i])
        if d != cur:
            cur, used, open_until = d, 0, []
        t = int(ts[i])
        open_until = [u for u in open_until if u > t]
        if used >= budget_per_day or len(open_until) >= slots:
            continue
        g = float(df[gross_col].values[i])
        c = float(df[cost_col].values[i])
        if not np.isfinite(g):
            continue
        open_until.append(t + hold_s)
        used += 1
        out.append((i, d, (g - c) / slots))          # 자본 대비 수익률(%p)
    if not out:
        return dict(n=0, mean=None, total=0.0, daily={}, mdd=None, equity=[])
    ii = np.array([o[0] for o in out], dtype=np.int64)
    rr = np.array([o[2] for o in out], dtype=float)
    dd = np.array([o[1] for o in out], dtype=np.int64)
    daily = {}
    for d in np.unique(dd):
        daily[int(d)] = round(float(rr[dd == d].sum()), 4)
    eq, curve = 0.0, []
    for d in sorted(daily):
        eq += daily[d]
        curve.append(round(eq, 4))
    peak, mdd = -1e9, 0.0
    for v in curve:
        peak = max(peak, v)
        mdd = min(mdd, v - peak)
    util = len(out) / max(len(np.unique(dd)), 1)
    return dict(n=len(out), mean=round(float(rr.mean()) * slots, 4),
                mean_capital=round(float(rr.mean()), 5), total=round(float(rr.sum()), 4),
                daily=daily, equity=curve, mdd=round(mdd, 4), per_day=round(util, 2),
                prec=round(float(np.nanmean((df[gross_col].values[ii] >= 5).astype(float))), 4))


def gate_by_score(idx, score, q):
    """DEV 에서 고른 분위(q) 이상만 수용 — 미래 정보 없음(점수는 신호 시점 값)."""
    if len(idx) == 0:
        return idx
    thr = float(np.nanquantile(score[idx], q))
    keep = idx[score[idx] >= thr]
    return keep


# ─────────────────────────────────────────────────────────── P1: 순위화(7방식) · 3슬롯
PUMP_BASE = BASE_C
PULL10 = [{"feature": "ret_from_open", "op": "<=", "thr": -0.10}]
WALK_FOLDS = [  # (train_days, test_days) — 테스트는 훈련의 **엄격한 미래**이고 서로 겹치지 않는다
    ([20784, 20785], [20786, 20787]),
    ([20784, 20785, 20786, 20787], [20788, 20789]),
]
SCORES = ["fifo", "p_surge", "exp_up", "exp_net", "risk_adj", "fill", "rel_strength", "composite"]


def _features(df):
    cols = [E.FCOL[f] for f in E.F1M] + [E.FCOL[f] for f in E.FMX_LOCAL]
    return cols


def _rel_strength(df):
    """같은 봉 시각의 횡단면 중앙값 대비 ret60 — 시장 상대강도(그 시점 정보만)."""
    x = df[E.FCOL["ret60"]].values.astype(float)
    s = pd.Series(x).groupby(df.bar_ts.values).transform("median").values
    return x - s


def _fill_score(df, tr):
    """호가 체결가능성 — 좁은 스프레드·깊은 매수벽일수록 높다. 마이크로 없으면 NaN."""
    sp = df[E.FCOL["spread_bp"]].values.astype(float)
    bd = df[E.FCOL["log_bid_depth"]].values.astype(float)
    trs = tr[E.FCOL["spread_bp"]].values.astype(float)
    trb = tr[E.FCOL["log_bid_depth"]].values.astype(float)
    mu_s, sd_s = np.nanmean(trs), (np.nanstd(trs) or 1.0)
    mu_b, sd_b = np.nanmean(trb), (np.nanstd(trb) or 1.0)
    z = np.where(np.isfinite(sp), -(sp - mu_s) / sd_s, np.nan) + \
        np.where(np.isfinite(bd), (bd - mu_b) / sd_b, 0.0)
    z[~np.isfinite(sp)] = np.nan
    return z


def _rank01(x, day):
    """일 단위 백분위(0~1). NaN 은 -inf 로 두어 선택되지 않게 한다."""
    out = np.full(len(x), np.nan)
    for d in np.unique(day):
        m = day == d
        v = x[m]
        ok = np.isfinite(v)
        if ok.sum() < 2:
            continue
        r = pd.Series(v[ok]).rank(pct=True).values
        w = np.full(m.sum(), np.nan)
        w[ok] = r
        out[m] = w
    return out


def _fit_scores(df, tr_mask, te_mask, train_days):
    """워크포워드 fold 하나 — 훈련일로만 모델을 적합하고 테스트일에 점수를 매긴다."""
    from sklearn.ensemble import HistGradientBoostingClassifier, HistGradientBoostingRegressor
    cols = _features(df)
    Xtr = df.loc[tr_mask, cols].values.astype(float)
    Xte = df.loc[te_mask, cols].values.astype(float)
    ytr = (df.loc[tr_mask, "x5_gross"].values >= 5).astype(int)
    gtr = np.clip(df.loc[tr_mask, "x5_gross"].values.astype(float), -20, 5)
    ftr = np.clip(df.loc[tr_mask, "fmax120"].values.astype(float), -20, 40)
    mtr = np.clip(df.loc[tr_mask, "mae120"].values.astype(float), -40, 5)
    kw = dict(max_iter=140, learning_rate=0.07, max_depth=4, min_samples_leaf=40, random_state=7)
    clf = HistGradientBoostingClassifier(**kw).fit(Xtr, ytr)
    reg_g = HistGradientBoostingRegressor(**kw).fit(Xtr, gtr)
    reg_f = HistGradientBoostingRegressor(**kw).fit(Xtr, ftr)
    reg_m = HistGradientBoostingRegressor(**kw).fit(Xtr, mtr)
    te = df.loc[te_mask]
    sc = {}
    sc["p_surge"] = clf.predict_proba(Xte)[:, 1]
    sc["exp_up"] = reg_f.predict(Xte)
    sc["exp_net"] = reg_g.predict(Xte) - te.cost_pct.values.astype(float)
    sc["risk_adj"] = sc["exp_up"] / (1.0 + np.abs(reg_m.predict(Xte)))
    sc["fill"] = _fill_score(te, df.loc[tr_mask])
    sc["rel_strength"] = _rel_strength(te)
    # composite = 네 축의 일별 백분위 평균(체결가능성은 있는 행만 가점)
    parts = [_rank01(sc[k], te.day_i.values) for k in ("p_surge", "exp_up", "risk_adj", "rel_strength")]
    fillr = _rank01(sc["fill"], te.day_i.values)
    P = np.vstack(parts)
    with np.errstate(invalid="ignore"):
        comp = np.nanmean(P, axis=0)
    comp = np.where(np.isfinite(fillr), np.nanmean(np.vstack([P, fillr]), axis=0) * 1.0, comp)
    sc["composite"] = comp
    return sc


def _pick_q(score, idx_tr, day, ts, target_n, budget=10, slots=STEM):
    """훈련일에서 FIFO 와 **같은 거래 수**가 되는 분위를 고른다(테스트 정보 미사용)."""
    best, bestq = None, 0.0
    for q in np.arange(0.0, 0.991, 0.02):
        keep = gate_by_score(idx_tr, score, q)
        n = _sim_count(keep, day, ts, budget=budget, slots=slots)
        if best is None or abs(n - target_n) < abs(best - target_n):
            best, bestq = n, float(q)
    return bestq


def _sim_count(idx, day, ts, budget=10, slots=STEM, hold_s=E.HOLD * 60):
    out, open_until, used, cur = 0, [], 0, None
    for i in idx:
        d = int(day[i])
        if d != cur:
            cur, used, open_until = d, 0, []
        t = int(ts[i])
        open_until = [u for u in open_until if u > t]
        if used >= budget or len(open_until) >= slots:
            continue
        open_until.append(t + hold_s)
        used += 1
        out += 1
    return out


def section_p1(df, frame):
    day, ts, sym, order = frame.day, frame.ts, frame.sym, frame.order
    net5 = df.x5_gross.values.astype(float) - df.cost_pct.values.astype(float)
    hit5 = (df.x5_gross.values >= 5).astype(float)
    out = {}
    # ── 1-0. 진단: 전량 → FIFO 에서 무엇이 줄고 무엇이 바뀌나
    diag = {}
    for nm, conds in (("pump_base", PUMP_BASE), ("pull10", PULL10),
                      ("loose_fifo_formula", [{"feature": "log_ask_depth", "op": "<=", "thr": 17.495963710302536},
                                              {"feature": "ret_from_open", "op": "<=", "thr": -0.04639175161719322}])):
        m = E._mask(df, conds)
        idx = order[m[order]]
        oos = idx[np.isin(day[idx], OOS_DAYS)]
        if not len(oos):
            continue
        ep = E._episode_stats(day[oos], ts[oos], sym[oos], net5[oos])
        # 엔진 FIFO(종목당 3슬롯·30분 쿨다운·일 10건)
        fe = E._fifo_slots(oos, day, ts, sym)
        # 계좌 3슬롯(전체)
        acc = account_sim(df, oos, day, ts, sym)
        # 같은 날 신호 순번별 성과(1~10, 11~20, ...)
        per_day_order = []
        for d in np.unique(day[oos]):
            ii = oos[day[oos] == d]
            for k, i in enumerate(ii):
                per_day_order.append((k // 10, net5[i]))
        pod = pd.DataFrame(per_day_order, columns=["blk", "net"]) if per_day_order else pd.DataFrame()
        diag[nm] = dict(
            oos_rows=int(len(oos)), oos_days=int(len(np.unique(day[oos]))), oos_ep=int(ep["n"]),
            rows_per_ep=round(len(oos) / max(ep["n"], 1), 1),
            all_mean=round(float(np.nanmean(net5[oos])), 4),
            ep_mean=round(float(ep["mean"] or 0), 4), ep_ci_lo=ep["ci_lo"],
            engine_fifo_n=int(len(fe)), engine_fifo_mean=round(float(np.nanmean(net5[fe])), 4) if len(fe) else None,
            engine_fifo_prec=round(float(np.nanmean(hit5[fe])), 4) if len(fe) else None,
            acct3=dict(n=acc["n"], mean=acc["mean"], total=acc["total"], mdd=acc["mdd"], prec=acc["prec"]),
            by_order_block={str(int(k)): dict(n=int(g.shape[0]), mean=round(float(g.net.mean()), 3))
                            for k, g in pod.groupby("blk")} if len(pod) else {},
            hour_hist={str(h): int(v) for h, v in pd.Series(
                [datetime.fromtimestamp(int(ts[i]), KST).hour for i in oos]).value_counts().sort_index().items()},
        )
    out["diagnosis"] = diag
    log(f"P1 diagnosis: {json.dumps({k: {kk: vv for kk, vv in v.items() if kk in ('oos_rows','oos_ep','all_mean','ep_mean','engine_fifo_n','engine_fifo_mean')} for k, v in diag.items()}, ensure_ascii=False)}")

    # ── 1-1. 워크포워드 순위화 비교 (pool 별)
    out["ranking"] = {}
    for pool_name, conds in (("pump_base", PUMP_BASE), ("pull10", PULL10)):
        m = E._mask(df, conds)
        pool_idx = order[m[order]]
        if len(pool_idx) < 100:
            continue
        res = {k: dict(folds=[], test=dict(n=0, mean=None)) for k in SCORES}
        test_days_all = []
        for tr_days, te_days in WALK_FOLDS:
            tr_idx = pool_idx[np.isin(day[pool_idx], tr_days)]
            te_idx = pool_idx[np.isin(day[pool_idx], te_days)]
            if len(tr_idx) < 50 or len(te_idx) < 10:
                continue
            tr_mask = np.zeros(len(df), dtype=bool)
            tr_mask[tr_idx] = True
            te_mask = np.zeros(len(df), dtype=bool)
            te_mask[te_idx] = True
            sc = _fit_scores(df, tr_mask, te_mask, tr_days)
            full = {}
            for k, v in sc.items():
                arr = np.full(len(df), np.nan)
                arr[te_idx] = np.asarray(v, dtype=float)
                full[k] = arr
            fifo_n_tr = _sim_count(tr_idx, day, ts)
            for k in SCORES:
                if k == "fifo":
                    keep_te = te_idx
                    q = None
                else:
                    q = _pick_q(full[k], tr_idx, day, ts, fifo_n_tr)
                    keep_te = gate_by_score(te_idx, full[k], q)
                acc = account_sim(df, keep_te, day, ts, sym)
                net_kept = net5[keep_te]
                ep = (E._episode_stats(day[keep_te], ts[keep_te], sym[keep_te], net_kept)
                      if len(keep_te) else dict(n=0, mean=None, ci_lo=None))
                res[k]["folds"].append(dict(train_days=tr_days, test_days=te_days, q=q,
                                            fifo_train_n=fifo_n_tr, test_signals=int(len(te_idx)),
                                            n=acc["n"], mean=acc["mean"], total=acc["total"],
                                            mdd=acc["mdd"], prec=acc["prec"],
                                            day_mean=round(float(np.nanmean(net_kept)), 4) if len(net_kept) else None,
                                            ep_n=ep["n"], ep_mean=ep["mean"], ep_ci_lo=ep["ci_lo"]))
                test_days_all.append((k, len(keep_te)))
        # pooled test = fold 별 거래의 합(자본 곡선은 fold 별로 이어 붙인다)
        for k in SCORES:
            fs = res[k]["folds"]
            if not fs:
                continue
            n = sum(f["n"] for f in fs)
            tot = sum(f["total"] for f in fs)
            res[k]["test"] = dict(n=n, total=round(tot, 4),
                                  mean=round(float(np.mean([f["mean"] for f in fs if f["mean"] is not None])), 4) if n else None,
                                  daily_mean=round(tot / max(sum(len(f["test_days"]) for f in fs), 1), 4),
                                  mdd=round(float(min(f["mdd"] for f in fs if f["mdd"] is not None)), 4) if n else None,
                                  prec=round(float(np.mean([f["prec"] for f in fs if f["prec"] is not None])), 4) if n else None,
                                  ep_n=sum(f["ep_n"] for f in fs))
        out["ranking"][pool_name] = res
        log("P1 ranking " + pool_name + ": " + json.dumps({k: (res[k]["test"]["n"], res[k]["test"]["mean"]) for k in SCORES}, ensure_ascii=False))
    return out


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--sections", default="p0")
    a = ap.parse_args(argv)
    secs = [s.strip() for s in a.sections.split(",") if s.strip()]
    t0 = time.time()
    c = F.ro(EDB)
    df = F.load_samples(c, cache=CACHE)
    fp = F.fingerprint(df)
    log(f"samples {fp}")
    frame = F.Frame(df)
    out = dict(schema="p108_lineage_selection/1.0.0", generated_at=datetime.now(KST).isoformat(timespec="seconds"),
               engine=E.ENGINE_VERSION, exit=E.EXIT_VERSION, snapshot=fp,
               protocol=dict(dev_days=DEV_DAYS, oos_days=OOS_DAYS, freeze_at=FREEZE_AT,
                             note="선택은 DEV, OOS 는 채점만. 동결 이후 표본은 shadow arms 가 따로 센다."))
    if "p0" in secs:
        out["p0_arms"] = section_p0(df, frame)
    if "p1" in secs:
        out["p1_ranking"] = section_p1(df, frame)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    log(f"wrote {OUT} in {time.time()-t0:.1f}s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
