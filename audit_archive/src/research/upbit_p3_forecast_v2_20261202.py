#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P3 — 예측 모델 4대 대상 분리 + 신규 세대 모델 구축·비교 (2026-12-02).

지시(#28012) P3
  · 기준값(고정, 절대 소급 변경 금지): MAE 1.1043%p · RMSE 2.4041%p · 목표도달률 10.31% ·
    비용차감 승률 AUC 0.4919 · Brier 0.2667 · Brier skill -6.74% · 판단 후 첫 봉 순수익 -0.3198%/건
  · 새 모델의 예측 대상 4분리
      ① 비용 차감 수익 확률      P(순손익 > 0)
      ② 목표(+3%) 도달확률       P(MFE60 ≥ 3%)
      ③ 예상 최대 상승률         E[MFE60]  (%)
      ④ 예상 도달시간            이산시간 위험모형(5분×12구간, 미도달 중도절단)
  · **동일 미래 표본(OOS)**: 기준값이 측정된 원장 행(rec_id)과 **같은 행**에 예측을 붙여 비교한다.
  · 불변성: live(실시간 기록) / backfill(과거 복원) 분리 집계 — 현 원장은 100% backfill 이다.

학습은 판단 이전 데이터(11-21~11-25 1분봉 패널)만, OOS는 11-26~12-01 원장 판단이다.
산출: research/.p234/stage_p3.json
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
from p234_common import log

import upbit_p1_p2_deep_research as P12

OUT = os.path.join(C.STAGE, "stage_p3.json")
LEDGER = os.path.join(C.RESEARCH, "state", "forecast_immutable_ledger.jsonl")
BASELINE = dict(mae=1.1043, rmse=2.4041, hit_rate=0.1031, auc=0.4919, brier=0.2667,
                brier_skill=-0.0674, net_first_bar=-0.3198)
HORIZON_MIN = 60
TARGET = 3.0
COST_BP_LEDGER = 20.0
COST_PCT_MEASURED = 0.506
FEATS = ["ret5", "ret15", "ret30", "ret60", "z_ret5", "pct", "vol_ratio", "log_tv60",
         "tv5_share", "vcontract", "range_pos", "dist_high60", "ret_from_open", "up_frac", "prior15", "tod"]


def load_ledger_rows():
    rows = []
    for line in open(LEDGER, encoding="utf-8"):
        r = json.loads(line)
        if r.get("market") != "UP":
            continue
        rows.append(dict(rec_id=r["rec_id"], decision_ts=r.get("decision_ts"), symbol=r.get("symbol"),
                         stage=r.get("stage"), origin=r.get("origin") or "unknown",
                         exp_rise=r.get("exp_rise_pct"), exp_state=r.get("exp_rise_state"),
                         pred_prob=r.get("pred_prob"), pred_n=r.get("pred_prob_n"),
                         model_version=r.get("model_version")))
    return pd.DataFrame(rows)


def load_outcomes():
    conn, _ = C.ro("rec_live")
    sh = pd.read_sql_query("select rec_id, judged_at_ts, entry_ref, max_pct, min_pct, end_pct,"
                           " hit_target, state from shadow_handoff where horizon_sec=3600", conn)
    rs = pd.read_sql_query("select rec_id, cost_bp, first_received_ts, decision_ts, recv_lag_sec"
                           " from rec_state", conn)
    conn.close()
    return sh.merge(rs, on="rec_id", how="left")


def feature_frame(bars, req):
    """(symbol, ts) → 그 시각까지 **마감된** 봉 기준 15특징 + 시간대."""
    out = []
    for sym, g in req.groupby("symbol", sort=False):
        b = bars.get(sym)
        if b is None:
            continue
        t = b["t"]
        fb = P12.feature_block(t, b["o"], b["h"], b["l"], b["c"], b["v"], b["tv"])
        k = np.searchsorted(t, g.ts.values, "left") - 1
        ok = k >= 60
        kk = np.clip(k, 0, len(t) - 1)
        rec = {"symbol": sym, "ts": g.ts.values, "bar_ts": np.where(ok, t[kk], -1),
               "bar_ok": ok.astype(int)}
        for name, arr in fb.items():
            rec[name] = np.where(ok, arr[kk], np.nan)
        rec["tod"] = ((g.ts.values + 9 * 3600) % 86400) / 60.0
        out.append(pd.DataFrame(rec))
    return pd.concat(out, ignore_index=True) if out else pd.DataFrame()


def labels_from_bars(bars, req, entry_lag_s=0):
    """ts 이후 첫 봉 시가 진입 → 60분 MFE·종가·+3% 첫 도달 분(중도절단=60)."""
    out = []
    for sym, g in req.groupby("symbol", sort=False):
        b = bars.get(sym)
        if b is None:
            continue
        t, o, h, c = b["t"], b["o"], b["h"], b["c"]
        e = np.searchsorted(t, g.ts.values + entry_lag_s, "left")
        ok = e < len(t)
        ec = np.clip(e, 0, len(t) - 1)
        ok &= (t[ec] - (g.ts.values + entry_lag_s)) <= 300
        entry = np.where(ok, o[ec], np.nan)
        xi = np.searchsorted(t, t[ec] + HORIZON_MIN * 60, "left")
        ok &= xi < len(t)
        xc = np.clip(xi, 0, len(t) - 1)
        mfe = np.full(len(g), np.nan)
        mae = np.full(len(g), np.nan)
        endr = np.full(len(g), np.nan)
        hit_idx = np.full(len(g), -1, np.int64)
        idx = np.where(ok)[0]
        if len(idx):
            e_, x_ = ec[idx], xc[idx]
            mfe[idx] = (C._range_extreme(h, e_, x_, True) / entry[idx] - 1.0) * 100.0
            mae[idx] = (C._range_extreme(b["l"], e_, x_, False) / entry[idx] - 1.0) * 100.0
            endr[idx] = (c[x_] / entry[idx] - 1.0) * 100.0
            cross = C.first_cross(h, e_, x_, entry[idx] * (1.0 + TARGET / 100.0))
            hit_idx[idx] = np.where(cross >= 0, cross, -1)
        tmin = np.where(hit_idx >= 0, (t[np.clip(hit_idx, 0, len(t) - 1)] - t[ec]) / 60.0, HORIZON_MIN)
        out.append(pd.DataFrame({"symbol": sym, "ts": g.ts.values, "entry": entry, "mfe60": mfe,
                                 "mae60": mae, "end60": endr, "t_hit": tmin,
                                 "event": (hit_idx >= 0).astype(int), "lab_ok": ok.astype(int)}))
    return pd.concat(out, ignore_index=True) if out else pd.DataFrame()


# ─────────────────────────────── 지표
def auc(y, p):
    from scipy.stats import rankdata
    y = np.asarray(y, int)
    p = np.asarray(p, float)
    ok = np.isfinite(p)
    y, p = y[ok], p[ok]
    n1, n0 = int(y.sum()), int((1 - y).sum())
    if n1 == 0 or n0 == 0:
        return None
    r = rankdata(p)
    return float((r[y == 1].sum() - n1 * (n1 + 1) / 2) / (n1 * n0))


def brier(y, p):
    y, p = np.asarray(y, float), np.asarray(p, float)
    ok = np.isfinite(p)
    return float(np.mean((p[ok] - y[ok]) ** 2))


def ece(y, p, bins=10):
    y, p = np.asarray(y, float), np.asarray(p, float)
    ok = np.isfinite(p)
    y, p = y[ok], p[ok]
    edges = np.quantile(p, np.linspace(0, 1, bins + 1))
    tot, n = 0.0, len(p)
    for i in range(bins):
        m = (p >= edges[i]) & (p <= edges[i + 1] if i == bins - 1 else p < edges[i + 1])
        if m.sum():
            tot += m.sum() / n * abs(y[m].mean() - p[m].mean())
    return float(tot)


def harrell_c(time, event, risk):
    t = np.asarray(time, float)
    e = np.asarray(event, int)
    r = np.asarray(risk, float)
    ok = np.isfinite(t) & np.isfinite(r)
    t, e, r = t[ok], e[ok], r[ok]
    num = den = 0.0
    for i in np.where(e == 1)[0]:
        comp = t > t[i]
        den += comp.sum()
        num += (r[i] > r[comp]).sum() + 0.5 * (r[i] == r[comp]).sum()
    return float(num / den) if den else None


def _fit_eval(Tfit, OOS, C, auc, brier, ece, harrell_c):
    """학습셋 하나로 4대 예측 모델을 적합하고 **같은 OOS 행**에서 평가한다."""
    from sklearn.ensemble import HistGradientBoostingClassifier, HistGradientBoostingRegressor
    Xf = Tfit[FEATS].values
    Xo = OOS[FEATS].values
    m1 = HistGradientBoostingClassifier(max_iter=250, learning_rate=0.05, max_depth=5,
                                        min_samples_leaf=300, l2_regularization=1.0, random_state=7)
    m1.fit(Xf, Tfit.y_profit.values)
    p1 = m1.predict_proba(Xo)[:, 1]
    m2 = HistGradientBoostingClassifier(max_iter=250, learning_rate=0.05, max_depth=5,
                                        min_samples_leaf=300, l2_regularization=1.0, random_state=7)
    m2.fit(Xf, Tfit.y_hit3.values)
    p2 = m2.predict_proba(Xo)[:, 1]
    m3 = HistGradientBoostingRegressor(max_iter=300, learning_rate=0.05, max_depth=6,
                                       min_samples_leaf=200, l2_regularization=1.0, random_state=7)
    m3.fit(Xf, Tfit.mfe60.values)
    r3 = m3.predict(Xo)
    O = OOS.assign(p_profit=p1, p_hit=p2, e_mfe=r3)

    # ④ 이산시간 위험(person-period, 5분×12구간)
    sub = Tfit.sample(n=min(20000, len(Tfit)), random_state=7)
    bins = np.arange(0, HORIZON_MIN + 1, 5)
    rows, ys, bs = [], [], []
    Xs, tsub = sub[FEATS].values, sub.time.values
    esub = sub.event.values
    for b in range(len(bins) - 1):
        lo, hi = bins[b], bins[b + 1]
        alive = tsub > lo
        ev = alive & esub.astype(bool) & (tsub <= hi)
        idx = np.where(alive)[0]
        rows.append(idx); ys.append(ev[idx].astype(int)); bs.append(np.full(len(idx), b, float))
    idx = np.concatenate(rows)
    Xpp = np.column_stack([Xs[idx], np.concatenate(bs)])
    mh = HistGradientBoostingClassifier(max_iter=200, learning_rate=0.05, max_depth=4,
                                        min_samples_leaf=400, l2_regularization=1.0, random_state=7)
    mh.fit(Xpp, np.concatenate(ys))
    hz = np.column_stack([mh.predict_proba(np.column_stack([Xo, np.full(len(O), b, float)]))[:, 1]
                          for b in range(len(bins) - 1)])
    S = np.cumprod(1.0 - hz, axis=1)
    grid = [5, 15, 30, 60]
    gidx = [int(g / 5) - 1 for g in grid]
    Sg = S[:, gidx]
    # 기대 도달시간 ≈ Σ S(t)·Δt (생존곡선 아래 면적). (1−S) 를 쓰면 '미도달'이 0분이 되는 역전이 생긴다.
    exp_time = np.sum(S, axis=1) * 5.0
    O = O.assign(exp_time=exp_time)

    res = {}
    mae_rows = O[O.exp_rise.notna()]
    b_err = mae_rows.exp_rise.astype(float) - mae_rows.max_pct.astype(float)
    n_err = mae_rows.e_mfe - mae_rows.max_pct.astype(float)
    res["3_rise_error"] = {
        "n_same_rows": int(len(mae_rows)),
        "baseline_recomputed": {"mae": round(float(np.mean(np.abs(b_err))), 4),
                                "rmse": round(float(np.sqrt(np.mean(b_err ** 2))), 4)},
        "baseline_fixed": {"mae": BASELINE["mae"], "rmse": BASELINE["rmse"]},
        "new_model": {"mae": round(float(np.mean(np.abs(n_err))), 4),
                      "rmse": round(float(np.sqrt(np.mean(n_err ** 2))), 4),
                      "mae_skill": round(float(1 - np.mean(np.abs(n_err)) / np.mean(np.abs(b_err))), 4)},
        "constant_median_control": {"mae": round(float(np.mean(np.abs(np.median(Tfit.mfe60)
                                                                     - mae_rows.max_pct.astype(float)))), 4)},
    }
    hit_rows = O.dropna(subset=["hit_target"])
    res["2_target_hit"] = {
        "n_same_rows": int(len(hit_rows)),
        "actual_rate": round(float(hit_rows.hit_target.astype(int).mean()), 4),
        "baseline_fixed_rate": BASELINE["hit_rate"],
        "new_model": {"auc": round(auc(hit_rows.hit_target, hit_rows.p_hit), 4),
                      "brier": round(brier(hit_rows.hit_target, hit_rows.p_hit), 4),
                      "ece": round(ece(hit_rows.hit_target, hit_rows.p_hit), 4),
                      "pred_mean": round(float(hit_rows.p_hit.mean()), 4)},
        "top_decile_lift": round(float(hit_rows.nlargest(max(10, len(hit_rows) // 10), "p_hit")
                                       .hit_target.mean() / max(hit_rows.hit_target.mean(), 1e-9)), 3),
    }
    pr = O[O.pred_prob.notna()].copy()
    pr["y_actual"] = (pr.end_pct.astype(float) - pr.cost_pct > 0).astype(int)
    base_p = pr.pred_prob.astype(float)
    base_rate = float(pr.y_actual.mean())
    res["1_profit_prob"] = {
        "n_same_rows": int(len(pr)),
        "baseline_recomputed": {"auc": round(auc(pr.y_actual, base_p), 4),
                                "brier": round(brier(pr.y_actual, base_p), 4),
                                "brier_skill": round(1 - brier(pr.y_actual, base_p)
                                                     / brier(pr.y_actual, np.full(len(pr), base_rate)), 4)},
        "baseline_fixed": {"auc": BASELINE["auc"], "brier": BASELINE["brier"],
                           "brier_skill": BASELINE["brier_skill"]},
        "new_model": {"auc": round(auc(pr.y_profit, pr.p_profit), 4),
                      "brier": round(brier(pr.y_profit, pr.p_profit), 4),
                      "brier_skill": round(1 - brier(pr.y_profit, pr.p_profit)
                                           / brier(pr.y_profit, np.full(len(pr), float(pr.y_profit.mean()))), 4),
                      "ece": round(ece(pr.y_profit, pr.p_profit), 4)},
        "economics": {},
    }
    for q, lab in ((0.9, "top_10%"), (0.8, "top_20%"), (0.5, "top_50%")):
        thr = pr.p_profit.quantile(q)
        sel = pr[pr.p_profit >= thr]
        res["1_profit_prob"]["economics"][lab] = {
            "n": int(len(sel)),
            "mean_net_pct_0506": round(float((sel.end60 - COST_PCT_MEASURED).mean()), 4),
            "win": round(float((sel.end60 - COST_PCT_MEASURED > 0).mean()), 4),
            "hit3": round(float((sel.mfe60 >= TARGET).mean()), 4),
        }
    res["1_profit_prob"]["economics"]["all"] = {
        "n": int(len(pr)),
        "mean_net_pct_ledger_cost": round(float(pr.net60.mean()), 4),
        "mean_net_pct_0506": round(float((pr.end60 - COST_PCT_MEASURED).mean()), 4),
        "baseline_fixed_net": BASELINE["net_first_bar"],
    }
    tr_rows = O.dropna(subset=["time", "event"])
    cidx = harrell_c(tr_rows.time.values, tr_rows.event.values, -tr_rows.exp_time.values)
    pj = {}
    for j, g in enumerate(grid):
        v = pd.Series(1.0 - Sg[:, j], index=O.index).loc[tr_rows.index].values
        pj[str(g)] = {"pred_mean": round(float(v.mean()), 4),
                      "observed": round(float(((tr_rows.time <= g) & (tr_rows.event == 1)).mean()), 4)}
    ibs = {}
    for j, g in enumerate(grid):
        y = ((O.time.values <= g) & (O.event.values == 1)).astype(float)
        ibs[str(g)] = round(float(np.mean((1.0 - Sg[:, j] - y) ** 2)), 4)
    km = {str(g): round(float(((Tfit.time <= g) & (Tfit.event == 1)).mean()), 4) for g in grid}
    ibs_km = {}
    for g in grid:
        y = ((O.time.values <= g) & (O.event.values == 1)).astype(float)
        ibs_km[str(g)] = round(float(np.mean((km[str(g)] - y) ** 2)), 4)
    res["4_time_to_target"] = {
        "n_same_rows": int(len(tr_rows)),
        "baseline": "미측정 — 원장 eta/도달시각 부재(eta_measured=0). 기준값 없음",
        "c_index": None if cidx is None else round(cidx, 4),
        "c_index_km_only": 0.5,
        "integrated_brier": ibs,
        "integrated_brier_km_only": ibs_km,
        "calibration": pj,
        "km_training_rate": km,
        "pred_median_min_hit": round(float(np.median(exp_time[tr_rows.event.values == 1])), 2)
        if (tr_rows.event == 1).any() else None,
    }
    rng = np.random.default_rng(7)
    base_auc = auc(pr.y_profit, pr.p_profit) or 0.5
    imp = {}
    for f in FEATS:
        Xp = pr[FEATS].copy()
        Xp[f] = rng.permutation(Xp[f].values)
        imp[f] = round(base_auc - (auc(pr.y_profit, m1.predict_proba(Xp.values)[:, 1]) or 0.5), 5)
    res["feature_importance_perm"] = dict(sorted(imp.items(), key=lambda kv: -abs(kv[1]))[:8])
    res["trained_on"] = int(len(Tfit))
    return res


def main():
    t0 = time.time()
    log("load ledger + outcomes")
    L = load_ledger_rows()
    SH = load_outcomes()
    df = L.merge(SH, on="rec_id", how="inner")
    df = df[df.state == "SCORED"].copy()
    df["judged_at_ts"] = df.judged_at_ts.astype(np.int64)
    df["ts"] = df["judged_at_ts"]
    out = {"schema": "p3_forecast_v2/v1", "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S"),
           "baseline_fixed": BASELINE,
           "ledger": {"rows": int(len(L)), "scored_up": int(len(df)),
                      "origin": L.origin.value_counts().to_dict()}}

    log("load bars")
    bars, bmeta = C.load_bars()
    req = df[["symbol", "judged_at_ts"]].rename(columns={"judged_at_ts": "ts"})
    F = feature_frame(bars, req)
    df = df.merge(F.drop(columns=["bar_ok"]), on=["symbol", "ts"], how="left")
    O = labels_from_bars(bars, req)
    df = df.merge(O.drop(columns=["entry"]), on=["symbol", "ts"], how="left")
    df["time"] = df.t_hit.fillna(HORIZON_MIN)
    df["event"] = df["event"].fillna(0).astype(int)
    df["cost_pct"] = df.cost_bp.fillna(COST_BP_LEDGER).astype(float) / 100.0
    df["net60"] = df.end60 - df.cost_pct
    df["y_profit"] = (df.net60 > 0).astype(int)
    df["y_hit3"] = (df.mfe60 >= TARGET).astype(int)
    out["rows"] = {"n": int(len(df)), "with_features": int(df.bar_ts.fillna(-1).gt(0).sum()),
                   "with_labels": int(df.end60.notna().sum())}

    cmp = df.dropna(subset=["max_pct", "mfe60"])
    out["definition_check"] = {
        "n": int(len(cmp)),
        "mfe_corr": round(float(np.corrcoef(cmp.max_pct.astype(float), cmp.mfe60)[0, 1]), 4) if len(cmp) > 5 else None,
        "mfe_mae": round(float(np.mean(np.abs(cmp.max_pct.astype(float) - cmp.mfe60))), 4) if len(cmp) else None,
        "hit_agree": round(float((cmp.hit_target.astype(int) == (cmp.mfe60 >= TARGET).astype(int)).mean()), 4)
        if len(cmp) else None,
    }

    # ── 학습셋(11-21~11-25) — 판단 이전. 결번이 있는 행도 **버리지 않는다**(HGB 가 NaN 을 직접 처리).
    log("training set from bars")
    day0 = int((np.datetime64("2026-11-21T00:00:00") - np.datetime64("1970-01-01T00:00:00")) / np.timedelta64(1, "s"))
    day1 = day0 + 5 * 86400
    frames = []
    for sym, b in bars.items():
        t = b["t"]
        m = (t >= day0) & (t < day1)
        if m.sum() < 400:
            continue
        fb = P12.feature_block(t, b["o"], b["h"], b["l"], b["c"], b["v"], b["tv"])
        idx = np.where(m)[0][::15]                       # 15분 간격 표본
        if len(idx) == 0:
            continue
        c = b["c"]
        ok_liq = (c[idx] >= 10.0) & (np.nan_to_num(fb["vol_ratio"][idx], nan=0) > 0)
        idx = idx[ok_liq]
        if len(idx) == 0:
            continue
        e = np.searchsorted(t, t[idx] + 120, "left")
        ok = (e < len(t))
        ec = np.clip(e, 0, len(t) - 1)
        ok &= (t[ec] - (t[idx] + 120)) <= 180
        xi = np.searchsorted(t, t[ec] + HORIZON_MIN * 60, "left")
        ok &= xi < len(t)
        xc = np.clip(xi, 0, len(t) - 1)
        entry = np.where(ok, b["o"][ec], np.nan)
        mfe = np.full(len(idx), np.nan)
        endr = np.full(len(idx), np.nan)
        thit = np.full(len(idx), np.nan)
        ev = np.zeros(len(idx), int)
        sel = np.where(ok)[0]
        if len(sel):
            mfe[sel] = (C._range_extreme(b["h"], ec[sel], xc[sel], True) / entry[sel] - 1.0) * 100.0
            endr[sel] = (b["c"][xc[sel]] / entry[sel] - 1.0) * 100.0
            cr = C.first_cross(b["h"], ec[sel], xc[sel], entry[sel] * (1.0 + TARGET / 100.0))
            ev[sel] = (cr >= 0).astype(int)
            thit[sel] = np.where(cr >= 0, (t[np.clip(cr, 0, len(t) - 1)] - t[ec[sel]]) / 60.0,
                                 HORIZON_MIN)
        d = {"symbol": sym, "ts": t[idx], "day": (t[idx] + 9 * 3600) // 86400,
             "mfe60": mfe, "end60": endr, "t_hit": thit, "event": ev}
        for k in FEATS:
            d[k] = fb[k][idx] if k in fb else None
        d["tod"] = ((t[idx] + 9 * 3600) % 86400) / 60.0
        frames.append(pd.DataFrame(d))
    TR = pd.concat(frames, ignore_index=True)
    TR["cost_pct"] = COST_BP_LEDGER / 100.0
    TR["net60"] = TR.end60 - TR.cost_pct
    TR["y_profit"] = (TR.net60 > 0).astype(int)
    TR["y_hit3"] = (TR.mfe60 >= TARGET).astype(int)
    TR["time"] = TR.t_hit.fillna(HORIZON_MIN)
    TR["event"] = TR["event"].fillna(0).astype(int)
    TR = TR.dropna(subset=["net60", "mfe60"])
    tr_days = sorted(TR.day.unique())
    cal_day = tr_days[-1]
    TR_fit = TR[TR.day != cal_day]
    TR_cal = TR[TR.day == cal_day]
    log("train rows %d (cal %d)" % (len(TR_fit), len(TR_cal)))

    from sklearn.ensemble import HistGradientBoostingClassifier, HistGradientBoostingRegressor
    X_fit = TR_fit[FEATS].values
    OOS = df.dropna(subset=["mfe60"]).copy()
    X_oos = OOS[FEATS].values

    res = {}
    ctx = (TR_fit.ret_from_open <= -0.005) & (TR_fit.up_frac <= 0.45)
    arms = {"A_broad": TR_fit, "B_context_matched": TR_fit[ctx]}
    res["training_population"] = {"fit_rows_broad": int(len(TR_fit)),
                                  "fit_rows_context": int(len(TR_fit[ctx])),
                                  "ctx_rule": "ret_from_open <= -0.005 & up_frac <= 0.45 (원장 판단 조건 근사)",
                                  "hit3_broad": round(float(TR_fit.y_hit3.mean()), 4),
                                  "hit3_context": round(float(TR_fit[ctx].y_hit3.mean()), 4),
                                  "oos_hit3": round(float(OOS.y_hit3.mean()), 4)}
    for arm, Tfit in arms.items():
        res[arm] = _fit_eval(Tfit, OOS, C, auc, brier, ece, harrell_c)
    out["models"] = res

    out["models"] = res
    out["training"] = {"fit_rows": int(len(TR_fit)), "cal_rows": int(len(TR_cal)),
                       "days": [int(d) for d in tr_days], "features": FEATS,
                       "label_cost_pct": COST_BP_LEDGER / 100.0, "horizon_min": HORIZON_MIN,
                       "hit_rate_train": round(float(TR_fit.y_hit3.mean()), 4),
                       "profit_rate_train": round(float(TR_fit.y_profit.mean()), 4)}
    out["invariance"] = {
        "origin_counts": {str(k): int(v) for k, v in L.origin.value_counts().items()},
        "live_rows": int((L.origin == "live_hook").sum()),
        "backfill_rows": int((L.origin == "backfill").sum()),
        "note": "원장 전 행이 origin=backfill(과거 복원)이다. live 실시간 기록은 0행 — 기준값도 복원 기록 위에서 측정됐다. "
                "신규 스키마는 record_kind(live|backfill|reconstructed)를 필수로 두고 평가는 kind 별 분리 집계한다.",
    }
    out["elapsed_s"] = round(time.time() - t0, 1)
    C.jwrite(OUT, out)
    log("wrote %s (%.1fs)" % (OUT, time.time() - t0))
    print(json.dumps(out["models"], ensure_ascii=False, indent=1, default=str)[:4500])


if __name__ == "__main__":
    main()
