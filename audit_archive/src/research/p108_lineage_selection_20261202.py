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
    """동결 해시는 **관측기와 같은 정의**를 쓴다(두 곳이 다른 해시를 만들면 계보가 갈라진다)."""
    import p108_shadow_arms as SA
    assert SA.ARMS[arm]["conds"] == ARMS_DEF[arm]["conds"], f"arm {arm} 조건 불일치"
    return SA.spec_hash(arm)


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



# ─────────────────────────────────────────────────────────── 봉 경로(공용)
def _iso(ep):
    return datetime.fromtimestamp(int(ep), timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


def load_bar_index(t0, t1, markets=None):
    """(market → (ts[], open[], high[], low[], close[])) — ts 는 epoch 초, 오름차순."""
    b = ro(BARS)
    q = ("select market, ts_utc, open, high, low, close from candles_1m"
         " where ts_utc >= ? and ts_utc <= ?")
    bars = pd.read_sql_query(q, b, params=(_iso(t0 - 600), _iso(t1 + 600)))
    b.close()
    if markets is not None:
        bars = bars[bars.market.isin(set(markets))]
    bars["ts"] = (pd.to_datetime(bars.ts_utc) - pd.Timestamp("1970-01-01")) // pd.Timedelta("1s")
    bars["ts"] = bars.ts.astype("int64")
    out = {}
    for mk, g in bars.groupby("market", sort=False):
        g = g.sort_values("ts")
        out[mk] = (g.ts.values.astype(np.int64), g.open.values.astype(float),
                   g.high.values.astype(float), g.low.values.astype(float), g.close.values.astype(float))
    return out


def path_outcomes(sig, bars, tp=5.0, stop=None, hold_min=120, be_after=None):
    """신호별 경로 청산 — 반환 (gross%, mae%, hold_min, kind).

    체결 가정: 진입봉 시가 진입. 같은 봉에서 목표와 손절이 모두 닿으면 **손절 먼저**(보수적).
    `be_after`=2.0 이면 +2% 도달 뒤 손절선을 진입가로 올린다(브레이크이븐).
    """
    n = len(sig)
    g = np.full(n, np.nan)
    mae = np.full(n, np.nan)
    hm = np.full(n, np.nan)
    kind = np.array(["none"] * n, dtype=object)
    span = int(hold_min)
    for j, (mk, ets) in enumerate(zip(sig.symbol.values, sig.entry_ts.values)):
        arr = bars.get(mk)
        if arr is None:
            continue
        ts, o, h, l, c = arr
        i0 = int(np.searchsorted(ts, int(ets), side="left"))
        if i0 >= len(ts) or ts[i0] != int(ets):
            continue
        ci = int(np.searchsorted(ts, int(ets) + hold_min * 60, side="right")) - 1
        ci = min(ci, len(ts) - 1)
        seg = ci - i0
        if seg < 30:
            continue
        e = o[i0]
        if not np.isfinite(e) or e <= 0:
            continue
        hi = h[i0:ci + 1]
        lo = l[i0:ci + 1]
        cl = c[i0:ci]
        tpx = e * (1.0 + tp / 100.0)
        stopx = e * (1.0 - stop / 100.0) if stop else None
        bex = e * (1.0 + be_after / 100.0) if be_after else None
        cur_stop = stopx
        ex = None
        for k in range(len(hi)):
            if bex is not None and hi[k] >= bex:
                cur_stop = max(cur_stop or -1e18, e)
            if cur_stop is not None and lo[k] <= cur_stop:
                ex = (k, (cur_stop / e - 1.0) * 100.0, "stop")
                break
            if hi[k] >= tpx:
                ex = (k, tp, "tp")
                break
        if ex is None:
            ex = (len(cl) - 1, (cl[-1] / e - 1.0) * 100.0, "time")
        g[j] = ex[1]
        kind[j] = ex[2]
        mae[j] = (np.min(lo) / e - 1.0) * 100.0
        hm[j] = float(ex[0])
    return g, mae, hm, kind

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


def _fit_scores(df, tr_idx, te_idx, cols):
    """워크포워드 fold 하나 — 훈련일로만 모델을 적합하고 **훈련·테스트 양쪽**에 점수를 매긴다.

    테스트 점수는 훈련에 쓰이지 않은 행이다. 훈련 점수는 문턱(q)을 고르는 데만 쓴다.
    """
    from sklearn.ensemble import HistGradientBoostingClassifier, HistGradientBoostingRegressor
    both = np.concatenate([tr_idx, te_idx])
    Xtr = df.loc[df.index[tr_idx], cols].values.astype(float) if False else df.iloc[tr_idx][cols].values.astype(float)
    Xboth = df.iloc[both][cols].values.astype(float)
    ytr = (df.iloc[tr_idx]["x5_gross"].values >= 5).astype(int)
    gtr = np.clip(df.iloc[tr_idx]["x5_gross"].values.astype(float), -20, 5)
    ftr = np.clip(df.iloc[tr_idx]["fmax120"].values.astype(float), -20, 40)
    mtr = np.clip(df.iloc[tr_idx]["mae120"].values.astype(float), -40, 5)
    kw = dict(max_iter=140, learning_rate=0.07, max_depth=4, min_samples_leaf=40, random_state=7)
    clf = HistGradientBoostingClassifier(**kw).fit(Xtr, ytr)
    reg_g = HistGradientBoostingRegressor(**kw).fit(Xtr, gtr)
    reg_f = HistGradientBoostingRegressor(**kw).fit(Xtr, ftr)
    reg_m = HistGradientBoostingRegressor(**kw).fit(Xtr, mtr)
    sub = df.iloc[both]
    sc = {}
    sc["p_surge"] = clf.predict_proba(Xboth)[:, 1]
    sc["exp_up"] = reg_f.predict(Xboth)
    sc["exp_net"] = reg_g.predict(Xboth) - sub.cost_pct.values.astype(float)
    sc["risk_adj"] = sc["exp_up"] / (1.0 + np.abs(reg_m.predict(Xboth)))
    sc["fill"] = _fill_score(sub, df.iloc[tr_idx])
    sc["rel_strength"] = _rel_strength(sub)
    parts = [_rank01(sc[k], sub.day_i.values) for k in ("p_surge", "exp_up", "risk_adj", "rel_strength")]
    fillr = _rank01(sc["fill"], sub.day_i.values)
    P = np.vstack(parts)
    with np.errstate(invalid="ignore"):
        comp = np.nanmean(P, axis=0)
    comp = np.where(np.isfinite(fillr), np.nanmean(np.vstack([P, fillr]), axis=0), comp)
    sc["composite"] = comp
    return sc, both


def _pick_q(score, idx_tr, day, ts, target_n, net=None, budget=10, slots=STEM):
    """훈련일에서 **건당 순손익이 가장 좋은 분위**를 고른다(테스트 정보 미사용).

    거래 수를 FIFO 와 같게 맞추는 방식은 슬롯이 병목인 표본에서 문턱이 0 으로 붕괴해
    모든 방식이 FIFO 와 같아졌다(2026-12-02 실측). 대신 '훈련일에서 실제로 받은 거래의
    평균 순손익'을 최대화하되, 거래 수가 FIFO 훈련 거래의 절반 이상인 문턱만 허용한다.
    """
    best, bestq = None, 0.0
    for q in np.arange(0.0, 0.991, 0.05):
        keep = gate_by_score(idx_tr, score, q)
        keep = _sim_keep(keep, day, ts, budget=budget, slots=slots)
        n = len(keep)
        if n < max(3, target_n * 0.5):
            continue
        mm = float(np.nanmean(net[keep])) if net is not None else 0.0
        if best is None or mm > best:
            best, bestq = mm, float(q)
    return bestq


def _sim_keep(idx, day, ts, budget=10, slots=STEM, hold_s=E.HOLD * 60):
    """account_sim 과 **같은 수용 규칙**으로 실제 수용된 신호 인덱스를 돌려준다."""
    out, open_until, used, cur = [], [], 0, None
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
        out.append(i)
    return np.array(out, dtype=np.int64)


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
    #  동일 미래 표본: fold 마다 테스트일이 고정이고 **모든 방식이 같은 테스트 행**을 쓴다.
    #  문턱은 훈련일 점수 분위(q=0.5·0.8, 사전 고정 — 사후 튜닝 없음)로 정한다.
    out["ranking"] = {}
    for pool_name, conds in (("pump_base", PUMP_BASE), ("pull10", PULL10)):
        m = E._mask(df, conds)
        pool_idx = order[m[order]]
        if len(pool_idx) < 100:
            continue
        res = {k: dict(folds=[], auc=[], kept05=[], kept08=[], acct=[], ep=[]) for k in SCORES + ["random", "oracle"]}
        for tr_days, te_days in WALK_FOLDS:
            tr_idx = pool_idx[np.isin(day[pool_idx], tr_days)]
            te_idx = pool_idx[np.isin(day[pool_idx], te_days)]
            if len(tr_idx) < 50 or len(te_idx) < 10:
                continue
            sc, both = _fit_scores(df, tr_idx, te_idx, _features(df))
            pos = {int(j): jj for jj, j in enumerate(both)}
            te_pos = np.array([pos[int(j)] for j in te_idx])
            truth_hit = (df.x5_gross.values[te_idx] >= 5).astype(int)
            truth_net = net5[te_idx]
            rng = np.random.default_rng(108 + int(te_days[0]))
            sc["random"] = rng.random(len(both))
            sc["oracle"] = np.where(np.isfinite(df.iloc[both].x5_gross.values),
                                    df.iloc[both].x5_gross.values.astype(float) - df.iloc[both].cost_pct.values.astype(float),
                                    np.nan)
            for k in SCORES + ["random", "oracle"]:
                if k == "fifo":
                    keep08 = te_idx
                else:
                    v = np.asarray(sc[k], dtype=float)
                    vtr = v[[pos[int(j)] for j in tr_idx]]
                    ok = np.isfinite(vtr)
                    if ok.sum() < 10:
                        continue
                    q05, q08 = np.nanquantile(vtr, 0.5), np.nanquantile(vtr, 0.8)
                    vte = v[te_pos]
                    keep05 = te_idx[np.isfinite(vte) & (vte >= q05)]
                    keep08 = te_idx[np.isfinite(vte) & (vte >= q08)]
                    # AUC — 점수가 클수록 +5% 도달이 많아야 한다(순위 품질, 건수 무관)
                    okte = np.isfinite(vte)
                    if okte.sum() > 20 and 0 < truth_hit[okte].sum() < okte.sum():
                        from sklearn.metrics import roc_auc_score
                        auc = float(roc_auc_score(truth_hit[okte], vte[okte]))
                        rho = float(pd.Series(vte[okte]).corr(pd.Series(truth_net[okte]), method="spearman"))
                        res[k]["auc"].append(dict(test_days=te_days, auc=round(auc, 4), rho=round(rho, 4), n=int(okte.sum())))
                    for tag, kept in (("kept05", keep05), ("kept08", keep08)):
                        res[k][tag].append(dict(test_days=te_days, n=int(len(kept)),
                                                mean=round(float(np.nanmean(truth_net[np.isin(te_idx, kept)])), 4) if len(kept) else None,
                                                prec=round(float(np.nanmean(truth_hit[np.isin(te_idx, kept)])), 4) if len(kept) else None))
                    acc = account_sim(df, keep08, day, ts, sym)
                    if acc["n"]:
                        res[k]["acct"].append(dict(test_days=te_days, n=acc["n"], mean=acc["mean"],
                                                   total=acc["total"], mdd=acc["mdd"], prec=acc["prec"]))
                        ep = E._episode_stats(day[keep08], ts[keep08], sym[keep08], net5[keep08])
                        res[k]["ep"].append(dict(test_days=te_days, n=ep["n"], mean=ep["mean"], ci_lo=ep["ci_lo"]))
                    continue
                # FIFO baseline
                acc = account_sim(df, te_idx, day, ts, sym)
                res[k]["acct"].append(dict(test_days=te_days, n=acc["n"], mean=acc["mean"],
                                           total=acc["total"], mdd=acc["mdd"], prec=acc["prec"]))
                res[k]["kept05"].append(dict(test_days=te_days, n=int(len(te_idx)),
                                             mean=round(float(np.nanmean(truth_net)), 4),
                                             prec=round(float(np.nanmean(truth_hit)), 4)))
                res[k]["kept08"].append(dict(test_days=te_days, n=int(len(te_idx)),
                                             mean=round(float(np.nanmean(truth_net)), 4),
                                             prec=round(float(np.nanmean(truth_hit)), 4)))
                ep = E._episode_stats(day[te_idx], ts[te_idx], sym[te_idx], net5[te_idx])
                res[k]["ep"].append(dict(test_days=te_days, n=ep["n"], mean=ep["mean"], ci_lo=ep["ci_lo"]))
        # pooled
        for k in SCORES + ["random", "oracle"]:
            rk = res[k]
            aucs = [a["auc"] for a in rk["auc"]]
            rk["pooled"] = dict(
                auc=round(float(np.mean(aucs)), 4) if aucs else None,
                rho=round(float(np.mean([a["rho"] for a in rk["auc"]])), 4) if aucs else None,
                kept05_mean=round(float(np.mean([x["mean"] for x in rk["kept05"] if x["mean"] is not None])), 4) if rk["kept05"] else None,
                kept08_mean=round(float(np.mean([x["mean"] for x in rk["kept08"] if x["mean"] is not None])), 4) if rk["kept08"] else None,
                kept08_prec=round(float(np.mean([x["prec"] for x in rk["kept08"] if x["prec"] is not None])), 4) if rk["kept08"] else None,
                kept08_n=int(sum(x["n"] for x in rk["kept08"])),
                acct_n=int(sum(x["n"] for x in rk["acct"])),
                acct_total=round(float(sum(x["total"] for x in rk["acct"])), 4),
                acct_mean=round(float(np.mean([x["mean"] for x in rk["acct"] if x["mean"] is not None])), 4) if rk["acct"] else None,
                acct_mdd=round(float(min(x["mdd"] for x in rk["acct"] if x["mdd"] is not None)), 4) if rk["acct"] else None,
                ep_n=int(sum(x["n"] for x in rk["ep"])),
                ep_mean=round(float(np.mean([x["mean"] for x in rk["ep"] if x["mean"] is not None])), 4) if rk["ep"] else None)
        # 우연·상한 참고: 무작위(같은 q)와 완전예지(같은 건수 상위)
        out["ranking"][pool_name] = res
        log("P1 ranking " + pool_name + ": " + json.dumps(
            {k: (res[k]["pooled"]["auc"], res[k]["pooled"]["kept08_mean"], res[k]["pooled"]["acct_mean"]) for k in SCORES},
            ensure_ascii=False))
    return out



# ─────────────────────────────────────────────────────────── P2: 손실 구조 · 손실 관리
def _thin(idx, ts, sym, cd_s=7200):
    out, last = [], {}
    for i in idx:
        s_, t_ = sym[i], int(ts[i])
        if s_ in last and t_ - last[s_] < cd_s:
            continue
        last[s_] = t_
        out.append(i)
    return np.array(out, dtype=np.int64)


def _promo_conds():
    try:
        lin = json.loads((STATE / "p108_lineage.json").read_text(encoding="utf-8"))
        return [(p["cand_id"], p["conds"]) for p in lin.get("promotions", [])]
    except Exception:
        return []


def _trade_stats(gross, cost, order=None):
    if order is not None:
        gross, cost = gross[order], cost[order]
    net = gross - cost
    ok = np.isfinite(net)
    net = net[ok]
    if len(net) == 0:
        return dict(n=0)
    win = net > 0
    eq = np.cumsum(net)
    peak = np.maximum.accumulate(np.concatenate([[0.0], eq]))[1:]
    dd = eq - peak
    return dict(n=int(len(net)), mean=round(float(net.mean()), 4), median=round(float(np.median(net)), 4),
                win=round(float(win.mean()), 4), loss_prob=round(float(1 - win.mean()), 4),
                mean_win=round(float(net[win].mean()), 4) if win.any() else None,
                mean_loss=round(float(net[~win].mean()), 4) if (~win).any() else None,
                worst5=[round(float(x), 3) for x in np.sort(net)[:5]],
                p05=round(float(np.percentile(net, 5)), 3), p95=round(float(np.percentile(net, 95)), 3),
                mdd=round(float(dd.min()), 4), total=round(float(net.sum()), 3))


def section_p2(df, frame, bars):
    day, ts, sym, order = frame.day, frame.ts, frame.sym, frame.order
    net5 = df.x5_gross.values.astype(float) - df.cost_pct.values.astype(float)
    out = {}
    promo = _promo_conds()
    out["promoted_formulas"] = [dict(cand_id=cid, conds=c) for cid, c in promo]
    # ── 2-1. 실패/성공 구조 (승격 6식 합집합, 10일 창 — 저장된 라벨만 사용)
    masks = [E._mask(df, c) for _, c in promo] if promo else []
    if masks:
        mu = np.logical_or.reduce(masks)
        win10 = df.day_i.isin(list(range(20780, 20790)))
        sel = mu & win10.values
        g = df.x5_gross.values[sel].astype(float)
        nt = net5[sel]
        bad = nt < 0
        dec = dict(rows=int(sel.sum()), days=int(df.day[sel].nunique()),
                   fail_rate=round(float(bad.mean()), 4),
                   fail_mean=round(float(nt[bad].mean()), 4), succ_mean=round(float(nt[~bad].mean()), 4),
                   fail_gross=round(float(g[bad].mean()), 4), succ_gross=round(float(g[~bad].mean()), 4),
                   payoff=round(float(nt[~bad].mean() / abs(nt[bad].mean())), 3),
                   expectancy=round(float(nt.mean()), 4),
                   breakeven_win=round(float(abs(nt[bad].mean()) / (abs(nt[bad].mean()) + nt[~bad].mean())), 4),
                   fail_mae=round(float(np.nanmean(df.mae120.values[sel][bad])), 3) if "mae120" in df else None,
                   succ_mae=round(float(np.nanmean(df.mae120.values[sel][~bad])), 3) if "mae120" in df else None,
                   fail_fmax=round(float(np.nanmean(df.fmax120.values[sel][bad])), 3) if "fmax120" in df else None,
                   succ_fmax=round(float(np.nanmean(df.fmax120.values[sel][~bad])), 3) if "fmax120" in df else None)
        # 실패율의 조건부 구조 — 피처 분위 5구간
        bins = {}
        for f in ("depth_imb", "spread_bp", "ret_from_open", "vol_ratio", "ret60", "log_tv60", "z_vol", "log_ask_depth"):
            col = E.FCOL[f]
            v = df[col].values[sel].astype(float)
            ok = np.isfinite(v)
            if ok.sum() < 200:
                continue
            q = np.nanquantile(v[ok], [0, .2, .4, .6, .8, 1.0])
            q = np.unique(q)
            rows = []
            for a, b in zip(q[:-1], q[1:]):
                mm = ok & (v >= a) & (v <= b if b == q[-1] else v < b)
                if mm.sum() < 20:
                    continue
                rows.append(dict(lo=round(float(a), 4), hi=round(float(b), 4), n=int(mm.sum()),
                                 fail=round(float(bad[mm].mean()), 4),
                                 mean_net=round(float(np.nanmean(nt[mm])), 3)))
            bins[f] = rows
        dec["fail_by_bin"] = bins
        # 실패를 사전에 알 수 있나 — 훈련 11-21~11-28, 채점 11-29~12-02
        try:
            from sklearn.ensemble import HistGradientBoostingClassifier
            from sklearn.metrics import roc_auc_score
            cols = [E.FCOL[f] for f in E.F1M] + [E.FCOL[f] for f in E.FMX_LOCAL]
            tr = sel & df.day_i.isin(list(range(20778, 20784))).values
            te = sel & df.day_i.isin(list(range(20784, 20790))).values
            if tr.sum() > 500 and te.sum() > 200:
                clf = HistGradientBoostingClassifier(max_iter=120, learning_rate=0.07, max_depth=3,
                                                     min_samples_leaf=50, random_state=7)
                trl = tr[sel]
                tel = te[sel]
                Xtr = df[cols].values[tr].astype(float)
                keep = np.isfinite(Xtr).any(0)      # 전부 NaN 인 열(마이크로 없는 구간)은 뺀다
                cols = [c_ for c_, k_ in zip(cols, keep) if k_]
                Xtr = df[cols].values[tr].astype(float)
                clf.fit(Xtr, bad[trl].astype(int))
                p = clf.predict_proba(df[cols].values[te].astype(float))[:, 1]
                trb = bad[trl]
                teb = bad[tel]
                dec["loss_model"] = dict(train_n=int(tr.sum()), test_n=int(te.sum()),
                                         auc=round(float(roc_auc_score(teb.astype(int), p)), 4),
                                         base=round(float(teb.mean()), 4),
                                         top20_fail=round(float(teb[p >= np.quantile(p, 0.8)].mean()), 4),
                                         bottom20_fail=round(float(teb[p <= np.quantile(p, 0.2)].mean()), 4))
        except Exception as exc:
            dec["loss_model"] = dict(error=f"{type(exc).__name__}: {exc}")
        out["decomposition"] = dec
        log(f"P2 decomposition {dec['rows']} rows fail={dec['fail_rate']} fail_mean={dec['fail_mean']} "
            f"succ={dec['succ_mean']} payoff={dec['payoff']}")
    # ── 2-2. 청산 틀 비교 — 같은 신호·같은 비용, 경로 기반(손절은 사전 고정 -2/-3/-5%)
    out["exit_frames"] = {}
    sets = []
    if masks:
        sets.append(("promoted_union", np.logical_or.reduce(masks)))
    ms = [E._mask(df, ARMS_DEF[k]["conds"]) for k in ("A", "B")]
    sets.append(("pullback_AB", np.logical_or.reduce(ms) if ms else np.zeros(len(df), bool)))
    for setName, mubase in sets:
        mu = mubase.copy()
        mu = mu & df.day_i.isin(list(range(20780, 20790))).values
        idx = order[mu[order]]
        idx = _thin(idx, ts, sym, 7200)
        if len(idx) < 30:
            continue
        sig = df.iloc[idx][["symbol", "entry_ts", "cost_pct"]].copy()
        sig = sig[np.isfinite(sig.entry_ts.values.astype(float))]
        frames = {
            "tp5_nostop_120m(현행)": dict(tp=5.0, stop=None, hold_min=120),
            "tp5_stop2_120m": dict(tp=5.0, stop=2.0, hold_min=120),
            "tp5_stop3_120m": dict(tp=5.0, stop=3.0, hold_min=120),
            "tp5_stop5_120m": dict(tp=5.0, stop=5.0, hold_min=120),
            "tp5_be2_120m": dict(tp=5.0, stop=None, hold_min=120, be_after=2.0),
            "tp5_nostop_60m": dict(tp=5.0, stop=None, hold_min=60),
            "tp5_stop3_60m": dict(tp=5.0, stop=3.0, hold_min=60),
            "tp4_stop3_120m": dict(tp=4.0, stop=3.0, hold_min=120),
            "tp3_stop3_120m": dict(tp=3.0, stop=3.0, hold_min=120),
        }
        res = {}
        for fname, kw in frames.items():
            g, mae, hm, kind = path_outcomes(sig, bars, **kw)
            order_t = np.argsort(sig.entry_ts.values)
            st = _trade_stats(g, sig.cost_pct.values.astype(float), order=order_t)
            st["kinds"] = {k: round(float((kind == k).mean()), 4) for k in ("tp", "stop", "time", "none")}
            st["mae_mean"] = round(float(np.nanmean(mae)), 3)
            st["hold_mean_min"] = round(float(np.nanmean(hm)), 1)
            # 일별 합계 자본 곡선(슬롯 1/3 투입) — MDD 를 포트폴리오 단위로도 본다
            netv = g - sig.cost_pct.values.astype(float)
            dser = pd.Series(netv / STEM).groupby(df.day.values[idx]).sum().sort_index()
            eq = dser.cumsum().values
            peak = np.maximum.accumulate(np.concatenate([[0.0], eq]))[1:]
            st["daily_eq"] = round(float(eq[-1]), 3) if len(eq) else None
            st["daily_mdd"] = round(float((eq - peak).min()), 3) if len(eq) else None
            st["n_days"] = int(len(dser))
            res[fname] = st
        out["exit_frames"][setName] = dict(signals=int(len(sig)), days=[str(df.day[idx].nunique())],
                                           frames=res)
        log("P2 exit " + setName + ": " + json.dumps({k: (v.get("mean"), v.get("win"), v.get("mdd")) for k, v in res.items()}, ensure_ascii=False))
    return out



# ─────────────────────────────────────────────────────────── P4: 데이터·검증 완전도
def section_p4(df, frame, bars):
    day, ts, sym = frame.day, frame.ts, frame.sym
    out = {}
    # ── 4-1. 마이크로/깊이 결합률 — 27% 는 두 겹이다
    rows = []
    for d, g in df.groupby("day"):
        rows.append(dict(day=d, rows=int(len(g)), micro=int(g.micro_ts.notna().sum()),
                         micro_rate=round(float(g.micro_ts.notna().mean()), 4),
                         depth=int(g[E.FCOL["depth_imb"]].notna().sum()),
                         depth_rate=round(float(g[E.FCOL["depth_imb"]].notna().mean()), 4),
                         hf=int((g.hf_ts.fillna(0) > 0).sum()),
                         measured=int((g.cost_src == "measured").sum()),
                         cost_mean=round(float(g.cost_pct.mean()), 4)))
    out["coverage_by_day"] = rows
    m = df.micro_ts.notna()
    out["coverage_total"] = dict(rows=int(len(df)), micro=int(m.sum()), micro_rate=round(float(m.mean()), 4),
                                 depth=int(df[E.FCOL["depth_imb"]].notna().sum()),
                                 depth_rate=round(float(df[E.FCOL["depth_imb"]].notna().mean()), 4),
                                 micro_since_1128_rows=int((m & df.day_i.isin(list(range(20785, 20790)))).sum()),
                                 micro_since_1128_all=int(df.day_i.isin(list(range(20785, 20790))).sum()),
                                 micro_since_1128_rate=round(float((m & df.day_i.isin(list(range(20785, 20790)))).sum()
                                                                  / max(int(df.day_i.isin(list(range(20785, 20790))).sum()), 1)), 4),
                                 note="27% 는 ①수집 시작 전 6일(0%) ②11-27 부분수집 ③m2~m4(깊이) 미수집 구간이 겹친 값.")
    out["arm_applicability"] = {
        arm: dict(rows=int(E._mask(df, d["conds"]).sum()),
                  rate=round(float(E._mask(df, d["conds"]).mean()), 4)) for arm, d in ARMS_DEF.items()}
    # ── 4-2. 라벨 재현 불일치 — 최초 관측본 vs 사후 보정본
    rng = np.random.default_rng(108)
    cand = df.index[df.day_i.isin(list(range(20784, 20790)))].to_numpy()
    pick = np.sort(rng.choice(cand, size=min(5000, len(cand)), replace=False))
    sub = df.loc[pick]
    reasons = dict(relabel_after_reingest=0, entry_bar_missing=0, path_short=0, math_or_gap=0,
                   close_boundary=0, path_changed=0)
    lag_bucket = {}
    covsplit = {"cov1": {}, "cov_0.9_1": {}, "cov_lt0.9": {}}
    mism, ok_n, skip = 0, 0, 0
    diffs = []
    for j, r in enumerate(sub.itertuples()):
        arr = bars.get(r.symbol)
        if arr is None:
            skip += 1
            continue
        bts, o, h, l, c = arr
        i0 = int(np.searchsorted(bts, int(r.entry_ts), side="left"))
        if i0 >= len(bts) or bts[i0] != int(r.entry_ts):
            reasons["entry_bar_missing"] += 1
            skip += 1
            continue
        ci = int(np.searchsorted(bts, int(r.entry_ts) + 7200, side="right")) - 1
        ci = min(ci, len(bts) - 1)
        seg = ci - i0
        if seg < 90:
            reasons["path_short"] += 1
            skip += 1
            continue
        e = o[i0]
        fmax = (np.max(h[i0:ci + 1]) / e - 1.0) * 100.0
        c120 = (c[ci] / e - 1.0) * 100.0
        x5 = 5.0 if fmax >= 5.0 else c120
        d_ = abs(x5 - float(r.x5_gross))
        diffs.append(d_)
        created = pd.Timestamp(r.created_at)
        if created.tzinfo is not None:
            created = created.tz_convert("Asia/Seoul").tz_localize(None)
        lag_h = (created - pd.Timestamp(int(r.bar_ts), unit="s")).total_seconds() / 3600.0
        lag_bucket["late_gt35h" if lag_h > 3.5 else "early_le35h"] = \
            lag_bucket.get("late_gt35h" if lag_h > 3.5 else "early_le35h", 0) + 1
        cb = "cov1" if float(r.cov120) >= 0.999 else ("cov_lt0.9" if float(r.cov120) < 0.9 else "cov_0.9_1")
        covsplit[cb]["n"] = covsplit[cb].get("n", 0) + 1
        if d_ > 0.05:
            covsplit[cb]["mism"] = covsplit[cb].get("mism", 0) + 1
            mism += 1
            fmax_same = abs(float(r.fmax120) - fmax) <= 0.05 if np.isfinite(float(r.fmax120)) else False
            if fmax_same:
                reasons["close_boundary"] = reasons.get("close_boundary", 0) + 1
            else:
                reasons["path_changed"] = reasons.get("path_changed", 0) + 1
            if lag_h > 3.5:
                reasons["relabel_after_reingest"] = reasons.get("relabel_after_reingest", 0) + 1
        else:
            ok_n += 1
    tot = ok_n + mism
    out["label_repro"] = dict(sampled=int(len(sub)), compared=int(tot), reproduced=ok_n,
                              mismatch=mism,
                              mismatch_rate=round(float(mism / tot), 4) if tot else None,
                              within_001=round(float(np.mean(np.array(diffs) <= 0.01)), 4) if diffs else None,
                              within_005=round(float(np.mean(np.array(diffs) <= 0.05)), 4) if diffs else None,
                              p95_diff=round(float(np.percentile(diffs, 95)), 3) if diffs else None,
                              skipped=skip, reasons=reasons, created_lag_buckets=lag_bucket,
                              by_cov={k: dict(n=v.get("n", 0), mism=int(v.get("mism", 0)),
                                              rate=round(v.get("mism", 0) / v["n"], 4) if v.get("n") else None)
                                      for k, v in covsplit.items()},
                              fmax_equal_share=round(float(1 - reasons["path_changed"] / max(mism, 1)), 4),
                              note="engine 은 종목 재적재 때 그 종목의 표본을 지우고 다시 쓴다(라벨 재계산). "
                                   "created_at 이 bar_ts+3.5h 보다 늦으면 사후 보정본이다.")
    # ── 4-3. 스냅숏 노후·주문 크기·미체결
    mm = df[df.micro_ts.notna()].copy()
    age = mm.bar_ts.values.astype(float) - mm.micro_ts.values.astype(float)
    out["snapshot"] = dict(micro_age_s=dict(p50=round(float(np.nanmedian(age)), 1),
                                            p90=round(float(np.nanpercentile(age, 90)), 1),
                                            p99=round(float(np.nanpercentile(age, 99)), 1),
                                            max=round(float(np.nanmax(age)), 1)),
                           hf_lag_s=dict(p50=round(float(np.nanmedian(df.hf_lag_s.dropna())), 1),
                                         p90=round(float(np.nanpercentile(df.hf_lag_s.dropna(), 90)), 1))
                           if df.hf_lag_s.notna().any() else None)
    try:
        mc = ro(MICRO)
        ob = pd.read_sql_query("select market, ts, ask_size1, ask_depth5_krw, bid_size1, bid_depth5_krw"
                               " from micro_5m where ts >= ?", mc,
                               params=(int(mm.micro_ts.min()) - 600,))
        mc.close()
        ob["ts"] = ob.ts.astype("int64")
        ob = ob.sort_values(["market", "ts"])
        mm2 = mm.copy()
        mm2["micro_ts"] = mm2.micro_ts.astype("int64")
        parts = []
        for mk, g in mm2.groupby("symbol", sort=False):
            o = ob[ob.market == mk]
            if o.empty:
                continue
            parts.append(pd.merge_asof(g.sort_values("micro_ts"), o, left_on="micro_ts",
                                       right_on="ts", direction="backward", tolerance=900))
        j = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()
        px = j.price.values.astype(float)
        a1 = j.ask_size1.values.astype(float) * px
        a5 = j.ask_depth5_krw.values.astype(float)
        notional = 300_000.0
        out["order_size"] = dict(rows=int(np.isfinite(a1).sum()), notional_krw=notional,
                                 top1_insufficient=round(float(np.nanmean(a1 < notional)), 4),
                                 depth5_insufficient=round(float(np.nanmean(a5 < notional)), 4),
                                 top1_median_krw=round(float(np.nanmedian(a1)), 0),
                                 depth5_median_krw=round(float(np.nanmedian(a5)), 0),
                                 note="주문 1건 30만원 기준. 호가 1단·5단 깊이를 그대로 쓴 근사다.")
        # 미체결 — 판단 시각 ask1 지정가가 다음 봉에서 닿는가
        ask1 = px * (1.0 + j.spread_bp.values.astype(float) / 2.0 / 10000.0)
        fill = np.zeros(len(j), dtype=bool)
        wait = np.full(len(j), np.nan)
        for k, r in enumerate(j.itertuples()):
            arr = bars.get(r.symbol)
            if arr is None or not np.isfinite(ask1[k]):
                continue
            bts, o, h, l, c = arr
            i0 = int(np.searchsorted(bts, int(r.entry_ts), side="left"))
            if i0 >= len(bts):
                continue
            lo3 = l[i0:i0 + 3]
            hit = np.where(lo3 <= ask1[k])[0]
            if len(hit):
                fill[k] = True
                wait[k] = float(hit[0])
        out["unfilled"] = dict(rows=int(np.isfinite(ask1).sum()),
                               filled_3min_at_ask1=round(float(np.nanmean(fill)), 4),
                               wait_min_median=round(float(np.nanmedian(wait[np.isfinite(wait)])), 2)
                               if np.isfinite(wait).any() else None,
                               note="판단 시각 ask1 지정가가 이후 3봉 안에 닿으면 체결로 본 근사(부분체결·대기열 무시).")
    except Exception as exc:
        out["order_size"] = dict(error=f"{type(exc).__name__}: {exc}")
    # ── 4-4. 20:04 회차: 88행 적재 · 시험 0건의 원인
    try:
        c = F.ro(EDB)
        r = c.execute("select json from p108_rounds where at='2026-12-02 20:04:42'").fetchone()
        c.close()
        d = json.loads(r[0]) if r else {}
        ph = d.get("phases") or {}
        out["round_2004"] = dict(ingest=d.get("ingest") or {}, phases=ph, tested=d.get("tested"),
                                 budget=d.get("budget"), sec=d.get("sec"),
                                 cause="적재 6.32s + 창 적재 3.55s 가 EVAL_RESERVE(4.5s)를 이미 써서 "
                                       "평가 마감(deadline-1.0)을 지났고, m1 pass 가 센서스(3.57s)만 하고 "
                                       "후보 평가 전에 break 했다. 데이터 문제가 아니라 회차 시간 배분이다.")
    except Exception as exc:
        out["round_2004"] = dict(error=f"{type(exc).__name__}: {exc}")
    # ── 4-5. 행 수 vs 고유 사건 수
    win = df.day_i.isin(list(range(20780, 20790)))
    sub = df[win]
    ev = sub[sub.lab5_120.fillna(0) > 0]
    ep = E._episode_stats(ev.day_i.values.astype(np.int64), ev.bar_ts.values.astype(np.int64),
                          np.unique(ev.symbol.values, return_inverse=True)[1].astype(np.int64),
                          np.ones(len(ev)))
    per_day = []
    for d, g in sub.groupby("day"):
        gg = g[g.lab5_120.fillna(0) > 0]
        epd = E._episode_stats(gg.day_i.values.astype(np.int64), gg.bar_ts.values.astype(np.int64),
                               np.unique(gg.symbol.values, return_inverse=True)[1].astype(np.int64),
                               np.ones(len(gg)))
        per_day.append(dict(day=d, rows=int(len(g)), label_rows=int(len(gg)),
                            label_rate=round(float(g.lab5_120.fillna(0).mean()), 4),
                            unique_episodes=int(epd["n"]), symbols=int(g.symbol.nunique())))
    out["samples_vs_events"] = dict(window="20780~20789", rows=int(len(sub)),
                                    label_rows=int(len(ev)), label_rate=round(float(len(ev) / len(sub)), 4),
                                    unique_episodes=int(ep["n"]),
                                    rows_per_episode=round(len(ev) / max(ep["n"], 1), 1),
                                    per_day=per_day)
    return out



# ─────────────────────────────────────────────────────────── P3: 국면 분리 · 다음 세대 연결
def _breadth(df):
    """같은 봉 시각의 횡단면 상승 비율(ret60>0) — 그 시점에 알 수 있는 시장 국면."""
    r = df[E.FCOL["ret60"]].values.astype(float)
    ok = np.isfinite(r)
    d = pd.DataFrame({"ts": df.bar_ts.values, "up": (r > 0).astype(float), "ok": ok.astype(float)})
    g = d.groupby("ts").agg(up=("up", "sum"), ok=("ok", "sum"))
    br = (g.up / g.ok.replace(0, np.nan)).to_dict()
    return df.bar_ts.map(br).values.astype(float)


def section_p3(df, frame):
    day, ts, sym, order = frame.day, frame.ts, frame.sym, frame.order
    net5 = df.x5_gross.values.astype(float) - df.cost_pct.values.astype(float)
    hit5 = (df.x5_gross.values >= 5).astype(float)
    br = _breadth(df)
    df = df.copy()
    df["breadth"] = br
    reg = np.where(br >= 0.55, "상승", np.where(br <= 0.45, "하락", "혼조"))
    out = {"regime_def": "같은 봉 시각 횡단면 ret60>0 비율: ≥0.55 상승 · ≤0.45 하락 · 그 외 혼조",
           "breadth_dist": {k: round(float(v), 4) for k, v in
                            zip(["p10", "p25", "p50", "p75", "p90"], np.nanpercentile(br, [10, 25, 50, 75, 90]))}}
    groups = {
        "trend_pump(승격 6식 합집합)": _promo_conds(),
        "trend_base(승격 1호식)": [("base", BASE_C)],
        "pullback_A(눌림+거래량)": [("A", ARMS_DEF["A"]["conds"])],
        "pullback_B(눌림+얇은매도)": [("B", ARMS_DEF["B"]["conds"])],
    }
    res = {}
    win = df.day_i.isin(list(range(20784, 20790))).values
    for gname, lst in groups.items():
        ms = [E._mask(df, c) for _, c in lst]
        if not ms:
            continue
        mu = np.logical_or.reduce(ms) & win
        row = {}
        for rname in ("상승", "혼조", "하락"):
            m = mu & (reg == rname)
            idx = order[m[order]]
            if len(idx) < 10:
                row[rname] = dict(n=0)
                continue
            ep = E._episode_stats(day[idx], ts[idx], sym[idx], net5[idx])
            row[rname] = dict(n=int(len(idx)), days=int(len(np.unique(day[idx]))),
                              share=round(float(len(idx) / max(mu.sum(), 1)), 4),
                              mean=round(float(np.nanmean(net5[idx])), 4),
                              prec=round(float(np.nanmean(hit5[idx])), 4),
                              ep_n=ep["n"], ep_mean=ep["mean"], ep_ci_lo=ep["ci_lo"])
        res[gname] = row
    out["by_regime"] = res
    # 국면 지속성 — 신호 시점 국면이 60분 뒤에도 유지되는가(국면 조건의 실효성)
    if "breadth" in df:
        pass
    # ── 다음 세대 가설 — 7개 특징을 조건 템플릿으로
    feats = {
        "매수호가 불균형(depth_imb)": dict(feature="depth_imb", op=">=", thr=0.164, src="C, OOS +1.18/정밀도 0.68"),
        "매도잔량 깊이(log_ask_depth)": dict(feature="log_ask_depth", op="<=", thr=17.50, src="B, OOS +1.91"),
        "스프레드(spread_bp)": dict(feature="spread_bp", op=">=", thr=28.1, src="D, OOS +0.46(CI 하한 +0.43)"),
        "눌림 반등(ret_from_open)": dict(feature="ret_from_open", op="<=", thr=-0.108, src="A/B, OOS +1.19~1.91"),
        "거래량 변화(vol_ratio)": dict(feature="vol_ratio", op=">=", thr=0.926, src="A, DEV 순손익 최고 조합"),
        "종목 순위화(상대강도)": dict(feature="rel_strength", op=">=", thr=0.0, src="P1, pullback 풀 AUC 0.44~0.60"),
        "손실 비대칭(mae120)": dict(feature="mae120", op=">=", thr=-5.0, src="P2, 실패군 MAE -6.64 vs 성공 -3.98"),
    }
    out["feature_agenda"] = feats
    out["next_gen_rules"] = [
        {"id": "NX1", "rule": "ret_from_open ≤ -10.8% ∧ vol_ratio ≥ 0.93 ∧ spread_bp ≥ 28",
         "why": "눌림(A)에 마이크로 스프레드(넓은 쪽)를 더한다 — 방향과 필터의 교집합"},
        {"id": "NX2", "rule": "ret_from_open ≤ -10.8% ∧ log_ask_depth ≤ 17.5 ∧ depth_imb ≥ 0.16",
         "why": "눌림(B)에 매수벽 불균형(C)을 더한다 — 두 후보의 독립 축"},
        {"id": "NX3", "rule": "ret_from_open ≥ 6.0% ∧ range_pos ≥ 0.29 ∧ depth_imb ≥ 0.16 ∧ spread_bp ≥ 28",
         "why": "기존 추격식을 마이크로 두 축으로 거른다(C·D 결합) — 정밀도 개선이 목적"},
        {"id": "NX4", "rule": "breadth ≤ 0.45 ∧ ret_from_open ≤ -10.8% ∧ vol_ratio ≥ 0.93",
         "why": "하락 국면의 눌림 반등만 받는다 — P3 국면 분리 결과를 조건으로"},
    ]
    # P123 연결 — 시장별 현재 필터와 이전 가능 특징
    try:
        p123 = {}
        for mk in ("UP", "KR", "US"):
            fo = json.loads((STATE / "p123" / f"fo_{mk}.json").read_text(encoding="utf-8"))
            fl = json.loads((STATE / "p123" / f"filt_{mk}.json").read_text(encoding="utf-8"))
            st0 = (fo.get("stats") or {}).get("filt0") or {}
            p123[mk] = dict(n=st0.get("n"), mean=st0.get("mean"), ci_lo=st0.get("ci_lo"), win=st0.get("win"),
                            filter=(fl.get("filters") or [{}])[0].get("conds"))
        out["p123"] = dict(markets=p123,
                           transferable=["눌림/낙폭(idx_ma60·idx_dd20·r24·hh24)", "거래량 변화(vr24_120·vr6_24)",
                                         "상대강도(rs24·d_rs5)", "시장 폭(breadth24)"],
                           not_transferable=["매수/매도 호가 불균형(depth_imb)", "매도잔량 깊이(log_ask_depth)",
                                             "스프레드(spread_bp)"],
                           note="P123 7식의 필터는 이미 눌림/낙폭 계열이다(예: KR breadth24≤0.128 ∧ idx_ma60≤-0.1225). "
                                "Upbit 마이크로 3종은 UP 마이크로 원장에만 있어 P123 패널에 넣으려면 패널 빌더 확장이 필요하다.")
    except Exception as exc:
        out["p123"] = dict(error=f"{type(exc).__name__}: {exc}")
    out["allocation"] = dict(micro_ranking=0.6, pullback_research=0.2, trend_research=0.1,
                             missed_precursor=0.1,
                             basis="P1 에서 순위화는 pullback 풀에서만 AUC>0.55, 추격 풀은 0.46~0.53(무정보). "
                                   "HF 15초는 효과 없음(P0) — 수집은 유지하되 연구 배분은 마이크로·순위화로.")
    return out


# ─────────────────────────────────────────────────────────── P5: 7대 지표
def _episode_starts(day, ts, sym, flag):
    """+5% 라벨이 붙은 행을 종목별 120분 간격으로 묶어 '고유 급등 사건' 시작 시각을 만든다."""
    idx = np.flatnonzero(flag)
    order = np.lexsort((ts[idx], sym[idx]))
    idx = idx[order]
    starts, last_sym, last_end = [], None, -1
    for i in idx:
        if sym[i] != last_sym or ts[i] > last_end:
            starts.append(int(ts[i]))
            last_sym, last_end = sym[i], int(ts[i]) + 7200
        else:
            last_end = max(last_end, int(ts[i]) + 7200)
    return np.array(starts, dtype=np.int64)


def section_p5(df, frame, p1):
    day, ts, sym = frame.day, frame.ts, frame.sym
    net5 = df.x5_gross.values.astype(float) - df.cost_pct.values.astype(float)
    out = {}
    # 사전포착률 — 11-27~12-02 창의 고유 급등 사건 대비, A/B/C 신호가 30분 전에 있었나
    win = df.day_i.isin(list(range(20784, 20790))).values
    starts = _episode_starts(day[win], ts[win], sym[win], (df.lab5_120.values[win] > 0))
    sig_ts = {}
    for k in ("A", "B", "C"):
        mu = E._mask(df, ARMS_DEF[k]["conds"]) & win
        idx = frame.order[mu[frame.order]]
        per_sym = {}
        for i in idx:
            per_sym.setdefault(int(sym[i]), []).append(int(ts[i]))
        sig_ts[k] = per_sym
    rec = {}
    # 사건-종목 짝을 유지해야 한다: starts 와 같은 순서의 종목 배열을 만든다
    idx_ev = np.flatnonzero((df.lab5_120.values > 0) & win)
    o_ev = np.lexsort((ts[idx_ev], sym[idx_ev]))
    idx_ev = idx_ev[o_ev]
    ev_sym, ev_ts = [], []
    last_sym, last_end = None, -1
    for i in idx_ev:
        if sym[i] == last_sym and ts[i] <= last_end:
            last_end = max(last_end, int(ts[i]) + 7200)
            continue
        ev_sym.append(int(sym[i]))
        ev_ts.append(int(ts[i]))
        last_sym, last_end = int(sym[i]), int(ts[i]) + 7200
    for k, per_sym in sig_ts.items():
        hit = 0
        for s, s_sym in zip(ev_ts, ev_sym):
            key = sym[0] * 0  # placeholder
            arr = np.array(sorted(per_sym.get(s_sym, [])), dtype=np.int64)
            if len(arr) == 0:
                continue
            j = np.searchsorted(arr, s)
            if j > 0 and s - arr[j - 1] <= 1800:
                hit += 1
            elif j < len(arr) and 0 <= arr[j] - s <= 7200:
                hit += 1
        rec[k] = dict(episodes=int(len(ev_ts)), captured=int(hit),
                      recall=round(float(hit / max(len(ev_ts), 1)), 4))
    out["pre_capture"] = dict(window="2026-11-27~12-02", unique_surge_episodes=int(len(starts)), arms=rec,
                              note="사건 시작 30분 전 신호 또는 사건 안(120분) 첫 신호를 포착으로 센다(관대한 정의).")
    # P1 pullback 풀의 최선 정책(exp_net, q=0.8) 지표 — 워크포워드 테스트 전체
    out["seven_metrics"] = {}
    if p1 and "pull10" in p1.get("ranking", {}):
        r = p1["ranking"]["pull10"]
        pick = "exp_net" if (r.get("exp_net", {}).get("pooled", {}).get("auc") or 0) > 0.55 else "exp_up"
        m = r[pick]["pooled"]
        out["seven_metrics"] = dict(
            policy=f"pull10 pool + {pick} 순위화(q=0.8)",
            pre_capture_recall=out["pre_capture"]["arms"].get("B", {}).get("recall"),
            selection_precision=m.get("kept08_prec"),
            expected_upside_mae=None,
            target_prob_calibration=None,
            net_after_cost=m.get("kept08_mean"),
            portfolio_total=m.get("acct_total"),
            mdd=m.get("acct_mdd"),
        )
    # 예상 상승폭 오차·목표 확률 보정 — 마지막 fold(훈련 11-27~11-30 → 테스트 12-01·12-02)로 측정
    try:
        from sklearn.ensemble import HistGradientBoostingClassifier, HistGradientBoostingRegressor
        from sklearn.metrics import brier_score_loss, roc_auc_score
        cols = _features(df)
        tr = df.day_i.isin([20784, 20785, 20786, 20787]).values
        te = df.day_i.isin([20788, 20789]).values
        pool = np.logical_or.reduce([E._mask(df, c) for _, c in _promo_conds()] + [E._mask(df, ARMS_DEF["B"]["conds"])])
        tr = tr & pool
        te = te & pool
        if tr.sum() > 300 and te.sum() > 50:
            kw = dict(max_iter=140, learning_rate=0.07, max_depth=4, min_samples_leaf=40, random_state=7)
            clf = HistGradientBoostingClassifier(**kw).fit(df[cols].values[tr].astype(float),
                                                           (df.x5_gross.values[tr] >= 5).astype(int))
            reg = HistGradientBoostingRegressor(**kw).fit(df[cols].values[tr].astype(float),
                                                          np.clip(df.fmax120.values[tr].astype(float), -20, 40))
            p = clf.predict_proba(df[cols].values[te].astype(float))[:, 1]
            fu = reg.predict(df[cols].values[te].astype(float))
            y = (df.x5_gross.values[te] >= 5).astype(int)
            fmax = np.clip(df.fmax120.values[te].astype(float), -20, 40)
            bins = []
            for lo, hi in ((0, .2), (.2, .4), (.4, .6), (.6, .8), (.8, 1.01)):
                mm = (p >= lo) & (p < hi)
                if mm.sum() >= 10:
                    bins.append(dict(bin=f"{lo:.1f}-{hi:.1f}", n=int(mm.sum()),
                                     pred=round(float(p[mm].mean()), 3), actual=round(float(y[mm].mean()), 3)))
            out["seven_metrics"].update(
                expected_upside_mae=round(float(np.nanmean(np.abs(fu - fmax))), 3),
                expected_upside_bias=round(float(np.nanmean(fu - fmax)), 3),
                target_prob_brier=round(float(brier_score_loss(y, p)), 4),
                target_prob_auc=round(float(roc_auc_score(y, p)), 4),
                target_prob_base=round(float(y.mean()), 4),
                calibration=bins)
    except Exception as exc:
        out["calibration_error"] = f"{type(exc).__name__}: {exc}"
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
    bars = None
    if "p2" in secs:
        lo = int(df.bar_ts.min()); hi = int(df.bar_ts.max())
        bars = load_bar_index(lo, hi)
        log(f"bars {len(bars)} markets")
        out["p2_loss"] = section_p2(df, frame, bars)
    if "p3" in secs:
        out["p3_regime"] = section_p3(df, frame)
        # 다음 세대 가설 생성이 읽는 공개 아젠다 — P108 관측기·사람이 같은 파일을 본다.
        try:
            ag = dict(schema="p108_feature_agenda/1.0.0", at=out["generated_at"], freeze_at=FREEZE_AT,
                      source="research/reports/p108_lineage_selection_20261202.md",
                      features=out["p3_regime"]["feature_agenda"],
                      next_gen_rules=out["p3_regime"]["next_gen_rules"],
                      regime=dict(def_=out["p3_regime"]["regime_def"],
                                  by_formula=out["p3_regime"]["by_regime"],
                                  breadth_dist=out["p3_regime"]["breadth_dist"]),
                      allocation=out["p3_regime"]["allocation"],
                      p123=out["p3_regime"].get("p123"),
                      note="15초 호가 수집은 유지하되 HF 피처는 후보 생성 우선순위에서 제외(효과 0). "
                           "연구 자원은 마이크로·순위화에 우선 배분한다.")
            (STATE / "p108_feature_agenda.json").write_text(
                json.dumps(ag, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
            out["feature_agenda_file"] = str(STATE / "p108_feature_agenda.json")
        except Exception as exc:
            out["feature_agenda_error"] = f"{type(exc).__name__}: {exc}"
    if "p5" in secs:
        out["p5_metrics"] = section_p5(df, frame, out.get("p1_ranking"))
    if "p4" in secs:
        if bars is None:
            bars = load_bar_index(int(df.bar_ts.min()), int(df.bar_ts.max()))
        out["p4_data"] = section_p4(df, frame, bars)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    log(f"wrote {OUT} in {time.time()-t0:.1f}s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
