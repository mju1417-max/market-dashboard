#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P81 트랙C 2단계 — 공정 비교·민감도·기대순수익·청산변형·클러스터 CI.

사용: python3 p81c_eval.py UP|KR|US
산출: out/eval_<MK>.json

공정성(지시서 4항⑤)
  · 모든 공식: 같은 기간·같은 감시 대상·같은 일일 상한(3/10/30)·같은 쿨다운(1,800초)
    · 같은 비용·같은 가격 상한(+0.5%)·같은 대응 지연(확인봉 다음 시가).
  · 점수형 공식의 임계값은 **학습일에서만** 고정하고 검증일에는 시간순으로 예산이 남을 때만 발송.
  · 민감도: +2분 지연(모든 공식 동일) / 비용 2배.

사전 고정 프로토콜은 out/protocol_<MK>.json (이 스크립트 실행 전에 고정 생성).
"""
from __future__ import annotations

import bisect
import glob
import json
import os
import sys

import numpy as np
import polars as pl
from sklearn.ensemble import GradientBoostingRegressor
from sklearn.linear_model import LogisticRegression, Ridge
from sklearn.preprocessing import StandardScaler

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p81c_common as M  # noqa: E402

OUT = M.OUT
COOLDOWN = 1800
CAPS = [3, 10, 30]
EXIST = ["P1_QUIET_BOTTOM", "P2_PULLBACK", "P3_REL_STRENGTH", "P4_SQUEEZE_BREAKOUT",
         "P5_QB_REL", "B_GEN3"]
SLOTS, E0 = 3, 100.0
BASE_RATE = {"UP": 0.02819, "KR": 0.01713, "US": 0.00495}
MODEL_SEED = 81


def load(market):
    fs = sorted(glob.glob(f"{OUT}/cand_{market}_s0_*.parquet"))
    return pl.concat([pl.read_parquet(f) for f in fs], how="diagonal_relaxed")


def arr(d, k):
    return d[k].to_numpy().astype(np.float64)


def icol(d, k):
    return np.nan_to_num(d[k].to_numpy().astype(np.float64), nan=0.0).astype(np.int64)


def sarr(d, k):
    return np.array([str(x) for x in d[k].to_list()], dtype=object)


def prep(d, market):
    c = M.COST[market]
    filled = icol(d, "b_filled")
    gross = arr(d, "b_gross")
    capf = icol(d, "c_filled")
    dfil = icol(d, "d_filled")
    h1f = icol(d, "h1_filled")
    return dict(
        c=c, filled=filled, gross=gross,
        net=np.where(filled == 1, gross - c, np.nan),
        ok=icol(d, "b_h120_ok"), fmax=arr(d, "b_h120_fmax"), fmin=arr(d, "b_h120_fmin"),
        exit_reason=sarr(d, "b_exit_reason"),
        exit_ts=arr(d, "b_exit_ts"), entry_ts=arr(d, "b_entry_ts"), hold=arr(d, "b_hold"),
        chase_filled=capf, net_chase=np.where(capf == 1, arr(d, "c_gross") - c, np.nan),
        d_filled=dfil, net_d2=np.where(dfil == 1, arr(d, "d_gross") - c, np.nan),
        h1_filled=h1f, h1_net=np.where(h1f == 1, arr(d, "h1_gross") - c, np.nan),
        h1_alert=arr(d, "h1_alert_ts"), h1_ok=icol(d, "h1_h120_ok"),
        h1_fmax=arr(d, "h1_h120_fmax"), h1_conf=icol(d, "h1_confirmed"),
        h1_exit_ts=arr(d, "h1_exit_ts"), h1_entry_ts=arr(d, "h1_entry_ts"),
        h1_gross_nocap=arr(d, "h1_gross_nocap"), h1_filled_nocap=icol(d, "h1_filled_nocap"),
        h1_d2_filled=icol(d, "h1_d2_filled"), h1_d2_net=np.where(icol(d, "h1_d2_filled") == 1, arr(d, "h1_d2_gross") - c, np.nan),
        x5=np.where(filled == 1, arr(d, "x5_gross") - c, np.nan),
        x5_ts=arr(d, "x5_exit_ts"),
        xn=np.where(filled == 1, arr(d, "xn_gross") - c, np.nan),
        xn_ts=arr(d, "xn_exit_ts"),
        xn50=np.where(filled == 1, arr(d, "xn_n50") - c, np.nan),
        xc=np.where(filled == 1, arr(d, "xc_gross") - c, np.nan),
        xc_ts=arr(d, "xc_exit_ts"),
        x5_fg=arr(d, "x5_fg"), xn_fg=arr(d, "xn_fg"))
    # 주의: 위 return은 아래에서 dict 확장


def build(d, market):
    P = prep(d, market)
    P["sym"] = sarr(d, "symbol")
    P["ts"] = icol(d, "ts")
    P["day"] = icol(d, "day")
    P["fam"] = sarr(d, "family")
    return P


def dedupe(ts, sym, prefer=None):
    """(symbol, ts) 1건. prefer: 우선 가족 순서 배열(작을수록 우선)."""
    order = np.arange(len(ts))
    if prefer is not None:
        order = np.lexsort((order, prefer))
    key = {}
    keep = []
    for i in order:
        k = (str(sym[i]), int(ts[i]))
        if k in key:
            continue
        key[k] = 1
        keep.append(int(i))
    return np.array(sorted(keep), dtype=np.int64)


def schedule(ts, day, sym, score, thr, cap, cooldown=COOLDOWN):
    cnt, last, sent = {}, {}, []
    for i in np.argsort(ts, kind="stable"):
        if not (score[i] >= thr):
            continue
        dd = int(day[i]); s = str(sym[i]); t = int(ts[i])
        if cnt.get(dd, 0) >= cap:
            continue
        if s in last and t - last[s] < cooldown:
            continue
        cnt[dd] = cnt.get(dd, 0) + 1
        last[s] = t
        sent.append(int(i))
    return np.array(sent, dtype=np.int64)


def wilson(k, n, z=1.96):
    if n == 0:
        return None
    p = k / n
    den = 1 + z * z / n
    cen = p + z * z / (2 * n)
    rad = z * ((p * (1 - p) / n + z * z / (4 * n * n)) ** 0.5)
    return [round(float((cen - rad) / den), 4), round(float((cen + rad) / den), 4)]


def day_ci(x, day, reps=1000, seed=81):
    x = np.asarray(x, float); day = np.asarray(day, np.int64)
    m = np.isfinite(x)
    x, day = x[m], day[m]
    if x.size < 10 or np.unique(day).size < 3:
        return [None, None]
    days = np.unique(day)
    rng = np.random.default_rng(seed)
    means = np.array([x[np.isin(day, rng.choice(days, days.size, replace=True))].mean()
                      for _ in range(reps)])
    return [round(float(np.percentile(means, 2.5)), 4), round(float(np.percentile(means, 97.5)), 4)]


def view(P, idx, ts=None, net="net", filled="filled", ok="ok", fmax="fmax"):
    return dict(idx=idx, ts=np.asarray(P["ts"][idx] if ts is None else ts[idx], np.int64),
                sym=P["sym"][idx], day=P["day"][idx],
                net=np.nan_to_num(P[net][idx], nan=0.0) * (P[filled][idx] == 1),
                filled=P[filled][idx] == 1,
                raw_net=P[net][idx],
                ok=P[ok][idx] == 1, fmax=P[fmax][idx])


def metrics(V, ev, n_days, cap, market):
    idx = V["idx"]
    if len(idx) == 0:
        return dict(n_alerts=0, alerts_per_day=0.0)
    ts, sym, nn, filled = V["ts"], V["sym"], V["net"], V["filled"]
    ok, fmax = V["ok"], V["fmax"]
    al_by, ev_by = {}, {}
    for s, t in zip(sym, ts):
        al_by.setdefault(str(s), []).append(int(t))
    for s, t in zip(ev["sym"], ev["ts"]):
        ev_by.setdefault(str(s), []).append(int(t))
    for v in al_by.values():
        v.sort()
    for v in ev_by.values():
        v.sort()
    capd = np.zeros(len(ev["ts"]), bool)
    for e, (s, t) in enumerate(zip(ev["sym"], ev["ts"])):
        lst = al_by.get(str(s))
        if not lst:
            continue
        j = bisect.bisect_right(lst, int(t)) - 1
        if j >= 0 and int(t) - lst[j] <= 3600:
            capd[e] = True
    hit = np.zeros(len(ts), bool)
    for i, (s, t) in enumerate(zip(sym, ts)):
        lst = ev_by.get(str(s))
        if not lst:
            continue
        j = bisect.bisect_left(lst, int(t))
        if j < len(lst) and lst[j] - int(t) <= 3600:
            hit[i] = True
    obs = ev["elig"] == 1
    nf = int(filled.sum())
    rr = {}
    for th in (2.0, 3.0, 5.0):
        m = ok
        rr[f"reach{int(th)}"] = round(float((fmax[m] >= th).mean()), 4) if m.sum() else None
    return dict(n_alerts=int(len(idx)), alerts_per_day=round(len(idx) / n_days, 2),
                cap_used=round(len(idx) / (n_days * cap), 3),
                n_filled=nf, fill_rate=round(nf / len(idx), 4),
                net_per_alert=round(float(nn.mean()), 4),
                net_per_alert_ci=day_ci(nn, V["day"]),
                net_per_filled=round(float(np.nanmean(V["raw_net"][filled])), 4) if nf else None,
                win_rate=round(float((np.nan_to_num(V["raw_net"][filled]) > 0).mean()), 4) if nf else None,
                captured_all=int(capd.sum()),
                capture_all=round(float(capd.mean()), 4) if len(ev["ts"]) else None,
                captured_obs=int(capd[obs].sum()),
                capture_obs=round(float(capd[obs].mean()), 4) if obs.any() else None,
                precision=round(float(hit.mean()), 4),
                precision_ci=wilson(int(hit.sum()), len(hit)),
                lift=round(float(hit.mean()) / BASE_RATE[market], 2),
                **rr, n_ok=int(ok.sum()),
                n_days_filled=int(np.unique(V["day"][filled]).size) if nf else 0)


def portfolio(P, idx, net_key="net", entry_key="entry_ts", exit_key="exit_ts"):
    tr = []
    for i in idx:
        if P["filled"][i] != 1 and net_key in ("net",):
            continue
        e = P[entry_key][i]; x = P[exit_key][i]
        if not (np.isfinite(e) and np.isfinite(x)):
            continue
        v = P[net_key][i]
        if not np.isfinite(v):
            continue
        tr.append(dict(symbol=str(P["sym"][i]), entry_ts=int(e), exit_ts=int(x), net=float(v)))
    tr.sort(key=lambda t: (t["entry_ts"], t["symbol"]))
    cash, open_pos, last = float(E0), [], {}
    gate = dict(cooldown=0, slot=0, no_cash=0)
    fills = []
    for t in tr:
        ent = t["entry_ts"]
        still = []
        for p in sorted(open_pos, key=lambda x: (x["exit_ts"], x["symbol"])):
            if p["exit_ts"] <= ent:
                cash += p["notional"] * (1.0 + p["net"] / 100.0)
            else:
                still.append(p)
        open_pos = still
        if t["symbol"] in last and ent - last[t["symbol"]] < COOLDOWN:
            gate["cooldown"] += 1
            continue
        if len(open_pos) >= SLOTS:
            gate["slot"] += 1
            continue
        eqc = cash + sum(p["notional"] for p in open_pos)
        notional = min(cash, eqc / SLOTS)
        if notional <= 1e-9:
            gate["no_cash"] += 1
            continue
        open_pos.append(dict(symbol=t["symbol"], exit_ts=t["exit_ts"], notional=notional, net=t["net"]))
        cash -= notional
        last[t["symbol"]] = ent
        fills.append(open_pos[-1])
    eq, peak, mdd = float(E0), float(E0), 0.0
    for p in sorted(fills, key=lambda x: (x["exit_ts"], x["symbol"])):
        eq += p["notional"] * p["net"] / 100.0
        peak = max(peak, eq)
        mdd = max(mdd, (peak - eq) / peak * 100.0)
    nets = np.array([p["net"] for p in fills], float)
    return dict(n_filled=len(fills), skipped=gate,
                mean_net=round(float(nets.mean()), 4) if nets.size else None,
                equity_end=round(float(eq), 4),
                portfolio_return_pct=round(float(eq / E0 - 1) * 100, 3),
                realized_mdd_pct=round(float(mdd), 3),
                n_days=len({int(p["exit_ts"]) // 86400 for p in fills}))


# ─────────────────────────────────────────────────────────────── 모델
def feat_matrix(d, cols):
    X = np.column_stack([np.nan_to_num(d[c].to_numpy().astype(np.float64), nan=0.0, posinf=0.0,
                                       neginf=0.0) for c in cols])
    return X


def fit_models(d, P, pool_idx, train_mask, c, cols):
    """학습일만. ① 체결확률 ② 체결 시 손익 ③ 알림당 기대순수익(직접) ④ P(+2% 도달)."""
    X = feat_matrix(d, cols)
    tr = np.zeros(len(d), bool)
    tr[pool_idx] = True
    tr &= train_mask
    n = int(tr.sum())
    y_net = np.where(P["filled"] == 1, np.nan_to_num(P["net"], nan=0.0), 0.0)   # 알림당 순손익(미체결 0)
    y_fill = (P["filled"] == 1).astype(int)
    ok = P["ok"] == 1
    y_t2 = (np.nan_to_num(P["fmax"], nan=-99.0) >= 2.0).astype(int)
    sc = StandardScaler().fit(X[tr])
    Xs = sc.transform(X)
    out = {}
    # ① 체결확률
    lr = LogisticRegression(max_iter=300, C=0.5).fit(Xs[tr], y_fill[tr])
    out["p_fill"] = lr.predict_proba(Xs)[:, 1]
    # ② 체결 시 손익 회귀
    gb_net = GradientBoostingRegressor(max_depth=3, n_estimators=120, learning_rate=0.05,
                                       subsample=0.5, random_state=MODEL_SEED)
    m2 = tr & (y_fill == 1)
    gb_net.fit(X[tr & (y_fill == 1)], y_net[m2])
    out["e_net_fill"] = gb_net.predict(X)
    # ③ 알림당 기대순수익 직접 추정(미체결 0 포함)
    gb_ev = GradientBoostingRegressor(max_depth=3, n_estimators=120, learning_rate=0.05,
                                      subsample=0.5, random_state=MODEL_SEED)
    gb_ev.fit(X[tr], y_net[tr])
    out["ev_direct"] = gb_ev.predict(X)
    ridge = Ridge(alpha=10.0).fit(Xs[tr], y_net[tr])
    out["ev_ridge"] = ridge.predict(Xs)
    # ④ P(+2% 도달) — OK 라벨만 학습
    lr2 = LogisticRegression(max_iter=300, C=0.5).fit(Xs[tr & ok], y_t2[tr & ok])
    out["p_t2"] = lr2.predict_proba(Xs)[:, 1]
    # 저상승 확률(80차 기준선 보존): B_GEN3 학습
    is_bg = P["fam"] == "B_GEN3"
    tb = tr & is_bg & ok
    y_low = (np.nan_to_num(P["fmax"], nan=-99.0) < 1.0).astype(int)
    lr3 = LogisticRegression(max_iter=300, C=0.5).fit(Xs[tb], y_low[tb])
    out["p_low"] = lr3.predict_proba(Xs)[:, 1]
    out["train_n"] = n
    out["train_n_fill"] = int((tr & (y_fill == 1)).sum())
    return out


def main():
    market = sys.argv[1]
    d = load(market)
    P = build(d, market)
    c = M.COST[market]
    days = sorted(int(x) for x in np.unique(P["day"]))
    fam = P["fam"]
    res = dict(market=market, cost_pct=c, n_rows=int(len(d)),
               period=dict(first=M.day_str(market, days[0]), last=M.day_str(market, days[-1]),
                           n_days=len(days)),
               n_by_family={f: int((fam == f).sum()) for f in sorted(set(fam))})
    # 폴드: UP=확장창 3폴드(주 판정 F3), KR/US=전반 학습/후반 검증
    if market == "UP":
        folds = [dict(name="F1", train=days[:30], test=days[30:50]),
                 dict(name="F2", train=days[:50], test=days[50:70]),
                 dict(name="F3", train=days[:70], test=days[70:])]
    else:
        k = max(2, int(round(len(days) * 0.6)))
        folds = [dict(name="F1", train=days[:k], test=days[k:])]
    res["folds"] = [dict(name=f["name"], train_first=M.day_str(market, f["train"][0]),
                         train_last=M.day_str(market, f["train"][-1]),
                         test_first=M.day_str(market, f["test"][0]),
                         test_last=M.day_str(market, f["test"][-1]),
                         n_train=len(f["train"]), n_test=len(f["test"])) for f in folds]
    primary = folds[-1]
    # 사건(검증일 한정 — 포착률 분모)
    evd = pl.concat([pl.read_parquet(f) for f in sorted(glob.glob(f"{OUT}/events_{market}_s0*.parquet"))],
                    how="diagonal_relaxed").filter(pl.col("th") == 5.0)
    evd = evd.filter(pl.col("elig") == 1)
    evd_all = pl.concat([pl.read_parquet(f) for f in sorted(glob.glob(f"{OUT}/events_{market}_s0*.parquet"))],
                        how="diagonal_relaxed").filter(pl.col("th") == 5.0)
    ev_test = evd_all.filter(pl.col("day").is_in([int(x) for x in primary["test"]]))
    ev_all = dict(sym=np.array(ev_test["symbol"].to_list(), dtype=object),
                  ts=ev_test["ts"].to_numpy().astype(np.int64),
                  elig=ev_test["elig"].to_numpy().astype(np.int64))
    res["events_test"] = dict(all=int(ev_test.height),
                              observable=int((ev_test["elig"] == 1).sum()),
                              days=len(primary["test"]))
    # 전체 사건(elig 무관)은 별도 분모용
    evd2 = pl.concat([pl.read_parquet(f) for f in sorted(glob.glob(f"{OUT}/events_{market}_s0*.parquet"))],
                     how="diagonal_relaxed").filter(pl.col("th") == 5.0)
    res["events"] = dict(all=int(evd2.height), observable=int((evd2["elig"] == 1).sum()))

    cols = list(M.FEATS)
    pool = dedupe(P["ts"], P["sym"])
    P["pool_idx"] = pool
    tr_mask = np.isin(P["day"], primary["train"])
    models = fit_models(d, P, pool, tr_mask, c, cols)
    for k in ("ev_direct", "ev_ridge", "p_t2", "p_fill", "p_low"):
        d = d.with_columns(pl.Series(k, models[k]))
    res["model_train"] = {k: models[k] for k in ("train_n", "train_n_fill")}

    idx_fam = {f: np.flatnonzero(fam == f) for f in sorted(set(fam))}
    # 공식 정의 (모두 같은 진입·비용·상한)
    exist_rows = np.concatenate([idx_fam[f] for f in EXIST if f in idx_fam])
    prio = np.zeros(len(d), np.int64)
    for j, f in enumerate(EXIST):
        prio[fam == f] = j
    exist_idx = dedupe(P["ts"], P["sym"], prefer=prio) if len(exist_rows) else np.array([], int)
    exist_idx = np.array([i for i in exist_idx if fam[i] in EXIST], int)
    rel_idx = dedupe(P["ts"][idx_fam["REL30"]], P["sym"][idx_fam["REL30"]]) if "REL30" in idx_fam else np.array([], int)
    if len(rel_idx):
        rel_idx = idx_fam["REL30"][rel_idx]
    h1w_idx = idx_fam.get("H1WATCH", np.array([], int))
    h1conf = h1w_idx[P["h1_conf"][h1w_idx] == 1]
    h1dir = dedupe(P["ts"][h1w_idx], P["sym"][h1w_idx]) if len(h1w_idx) else np.array([], int)
    if len(h1dir):
        h1dir = h1w_idx[h1dir]
    formulas = {
        "EXIST": dict(idx=exist_idx, ts=None, net="net", filled="filled", ok="ok", fmax="fmax"),
        "REL30": dict(idx=rel_idx, ts=None, net="net", filled="filled", ok="ok", fmax="fmax"),
        "REL30_FILTER": dict(idx=rel_idx[(models["p_low"][rel_idx] < 0.5)], ts=None, net="net",
                             filled="filled", ok="ok", fmax="fmax"),
        "H1_DIRECT": dict(idx=h1dir, ts=None, net="net", filled="filled", ok="ok", fmax="fmax"),
        "H1_PULLBACK": dict(idx=h1conf, ts="h1_alert", net="h1_net", filled="h1_filled",
                            ok="h1_ok", fmax="h1_fmax"),
        "CHASE": dict(idx=rel_idx, ts=None, net="net_chase", filled="chase_filled", ok="ok",
                      fmax="fmax"),
        "POOL": dict(idx=pool, ts=None, net="net", filled="filled", ok="ok", fmax="fmax"),
    }
    # 점수형(임계 고정)
    scores = {"EXIST": None, "REL30": np.nan_to_num(arr(d, "rel30"), nan=-1e9),
              "REL30_FILTER": np.nan_to_num(arr(d, "rel30"), nan=-1e9),
              "H1_DIRECT": np.nan_to_num(arr(d, "rel30"), nan=-1e9),
              "H1_PULLBACK": np.nan_to_num(arr(d, "rel30"), nan=-1e9),
              "CHASE": np.nan_to_num(arr(d, "rel30"), nan=-1e9),
              "POOL": None}
    score_col = {"EV_ALL": "ev_direct", "EV_TOPK": "ev_direct", "EV_RIDGE": "ev_ridge",
                 "P2_TOPK": "p_t2"}
    for k, col in score_col.items():
        formulas[k] = dict(idx=pool, ts=None, net="net", filled="filled", ok="ok", fmax="fmax")
        scores[k] = d[col].to_numpy().astype(np.float64)

    order = ["EXIST", "REL30", "REL30_FILTER", "H1_DIRECT", "H1_PULLBACK", "CHASE", "POOL",
             "P2_TOPK", "EV_TOPK", "EV_ALL", "EV_RIDGE"]
    n_test = len(primary["test"])
    out = dict(formulas={}, sensitivity={})
    for name in order:
        F = formulas[name]
        V_all = view(P, F["idx"], ts=(P[F["ts"]] if F["ts"] else None), net=F["net"],
                     filled=F["filled"], ok=F["ok"], fmax=F["fmax"])
        te = np.isin(P["day"][F["idx"]], primary["test"])
        V = dict(idx=F["idx"][te], ts=V_all["ts"][te], sym=V_all["sym"][te], day=V_all["day"][te],
                 net=V_all["net"][te], raw_net=V_all["raw_net"][te],
                 filled=V_all["filled"][te], ok=V_all["ok"][te], fmax=V_all["fmax"][te])
        sc_te = None if scores.get(name) is None else scores[name][F["idx"]][te]
        tr_idx = F["idx"][np.isin(P["day"][F["idx"]], primary["train"])]
        sc_tr = None if scores.get(name) is None else scores[name][tr_idx]
        ent = dict(n_candidates=int(len(V["idx"])), caps={},
                   unbudgeted=dict(n=int(len(V["idx"])),
                                   fill_rate=round(float(V["filled"].mean()), 4) if len(V["idx"]) else None,
                                   net_per_alert=round(float(V["net"].mean()), 4) if len(V["idx"]) else None,
                                   net_per_filled=round(float(np.nanmean(V["raw_net"][V["filled"]])), 4)
                                   if V["filled"].any() else None))
        for cap in CAPS:
            if name == "EV_ALL":
                thr = 0.0
            elif sc_tr is None:
                thr = -np.inf
            else:
                order_s = np.sort(sc_tr)
                target = min(order_s.size, cap * len(primary["train"]))
                thr = float(np.quantile(order_s, max(0.0, 1.0 - target / max(order_s.size, 1))))
            sel = schedule(V["ts"], V["day"], V["sym"],
                           np.full(len(V["ts"]), 0.0) if sc_te is None else sc_te, thr, cap)
            Vc = dict(idx=V["idx"][sel], ts=V["ts"][sel], sym=V["sym"][sel], day=V["day"][sel],
                      net=V["net"][sel], raw_net=V["raw_net"][sel], filled=V["filled"][sel],
                      ok=V["ok"][sel], fmax=V["fmax"][sel])
            m = metrics(Vc, ev_all, n_test, cap, market)
            m["thr"] = None if not np.isfinite(thr) else round(float(thr), 4)
            # 포트폴리오(3슬롯) — 같은 발송 목록에서 체결분만
            tr_idx2 = V["idx"][sel]
            entry = P[F["ts"]] if F["ts"] else P["entry_ts"]
            exitk = "h1_exit_ts" if name == "H1_PULLBACK" else "exit_ts"
            port = portfolio_subset(P, tr_idx2, entry, exitk, F, c)
            m["portfolio"] = port
            ent["caps"][str(cap)] = m
            # 민감도(같은 발송 목록)
            if cap == 10:
                idxs = Vc["idx"]
                if name == "H1_PULLBACK":
                    f2 = P["h1_d2_filled"][idxs]
                    d2 = np.where(f2 == 1, np.nan_to_num(P["h1_d2_net"][idxs], nan=0.0), 0.0)
                else:
                    f2 = P["d_filled"][idxs]
                    d2 = np.where(f2 == 1, np.nan_to_num(P["net_d2"][idxs], nan=0.0), 0.0)
                out["sensitivity"][name] = dict(
                    base_net_per_alert=m["net_per_alert"],
                    delay2_net_per_alert=round(float(np.mean(d2)), 4),
                    delay2_fill_rate=round(float(np.mean(f2 == 1)), 4),
                    cost2x_net_per_alert=round(float(np.mean(np.where(
                        Vc["filled"], np.nan_to_num(Vc["raw_net"], nan=0.0) - c, 0.0))), 4),
                    note="delay2=같은 발송에서 진입 2봉 추가 지연, cost2x=같은 체결에서 비용 2배")
        out["formulas"][name] = ent
        print(f"[{market}] {name} cap10 net/alert={ent['caps']['10'].get('net_per_alert')} "
              f"alerts={ent['caps']['10'].get('n_alerts')}", flush=True)

    # ── 가설3: 청산 변형(같은 진입 ID)
    out["exits"] = {}
    for label, idx in (("GEN3", np.array([i for i in exist_idx if fam[i] == "B_GEN3"], int)),
                       ("H1", h1conf)):
        te = idx[np.isin(P["day"][idx], primary["test"])]
        if label == "H1":
            base = np.nan_to_num(P["h1_net"][te], nan=0.0)
            filled = P["h1_filled"][te] == 1
            ent_k, ex_k = "h1_entry_ts", "h1_exit_ts"
            x5 = xn = xc = np.full(len(te), np.nan)
            dt = None
        else:
            base = np.nan_to_num(P["net"][te], nan=0.0)
            filled = P["filled"][te] == 1
            ent_k, ex_k = "entry_ts", "exit_ts"
            x5 = np.nan_to_num(P["x5"][te], nan=0.0)
            xn = np.nan_to_num(P["xn"][te], nan=0.0)
            xc = np.nan_to_num(P["xc"][te], nan=0.0)
            dt = P["day"][te]
        if label == "H1":
            continue
        blk = dict(n_filled=int(filled.sum()),
                   base_per_fill=round(float(base[filled].mean()), 4) if filled.any() else None,
                   x5_per_fill=round(float(x5[filled].mean()), 4) if filled.any() else None,
                   xn_per_fill=round(float(xn[filled].mean()), 4) if filled.any() else None,
                   xn50_per_fill=round(float(np.nan_to_num(P["xn50"][te], nan=0.0)[filled].mean()), 4) if filled.any() else None,
                   xc_per_fill=round(float(xc[filled].mean()), 4) if filled.any() else None,
                   x5_ci=day_ci((x5 - base)[filled], dt[filled]) if filled.any() else None,
                   xn_ci=day_ci((xn - base)[filled], dt[filled]) if filled.any() else None,
                   xc_ci=day_ci((xc - base)[filled], dt[filled]) if filled.any() else None,
                   n_trigger_n1=int(np.sum(np.isfinite(P["xn_ts"][te][filled]))),
                   n_trigger_5=0, kind=dict())
        kinds = P.get("xc_kind")
        blk["n_trigger_n1"] = int(np.sum((np.nan_to_num(P["xn"][te], nan=0.0) != base) & filled))
        blk["n_trigger_5"] = int(np.sum((np.nan_to_num(P["x5"][te], nan=0.0) != base) & filled))
        blk["forgone_x5"] = round(float(np.nanmean(P["x5_fg"][te][filled])), 4) if filled.any() else None
        blk["forgone_xn"] = round(float(np.nanmean(P["xn_fg"][te][filled])), 4) if filled.any() else None
        for nm, key, ek in (("BASE", "net", "exit_ts"), ("X5", "x5", "x5_ts"),
                            ("XN", "xn", "xn_ts"), ("XC", "xc", "xc_ts")):
            blk["portfolio_" + nm] = portfolio_subset_np(P, te, ent_k, ek, key, c)
        out["exits"][label] = blk
    # 가설3 — H1 진입에서 같은 변형(진입 개선 vs 청산 개선 분리)
    te = h1conf[np.isin(P["day"][h1conf], primary["test"])]
    out["entry_vs_exit"] = dict(
        n_h1=int(len(te)),
        h1_base_net=round(float(np.nanmean(P["h1_net"][te][P["h1_filled"][te] == 1])), 4)
        if (P["h1_filled"][te] == 1).any() else None,
        rel30_direct_net=round(float(np.nanmean(P["net"][te][P["filled"][te] == 1])), 4)
        if (P["filled"][te] == 1).any() else None,
        note="H1 확인 발송 vs 같은 감시에서 즉시 발송(진입 시각만 다름, 청산 동일)")
    # ── 가설1 시간 구조: 내부 관찰 → 사용자 발송
    te_win = np.isin(P["day"], primary["test"])
    h1rows = np.flatnonzero((fam == "H1WATCH") & te_win)
    conf = h1rows[P["h1_conf"][h1rows] == 1]
    wait = arr(d, "h1_wait_min")[conf]
    pull = arr(d, "h1_pull")[conf]
    res["h1_timing"] = dict(
        n_watch=int(h1rows.size), n_confirmed=int(conf.size),
        confirm_rate=round(conf.size / max(h1rows.size, 1), 4),
        wait_median=round(float(np.nanmedian(wait)), 2) if conf.size else None,
        wait_p90=round(float(np.nanpercentile(wait, 90)), 2) if conf.size else None,
        pull_median=round(float(np.nanmedian(pull)), 3) if conf.size else None,
        fill_rate_confirmed=round(float(P["h1_filled"][conf].mean()), 4) if conf.size else None,
        nocut_ret15=round(float(np.nanmean(arr(d, "h1_late_ret")[h1rows[P["h1_conf"][h1rows] == 0]])), 3),
        drop_alert_lag=round(float(np.nanmedian(arr(d, "h1_alert_ts")[conf]
                                                - arr(d, "ts")[conf])) / 60.0, 2) if conf.size else None,
    )
    # 체결 사유 분포(검증일)
    fr = {}
    for k in ("b_fill_reason",):
        vals = [str(x) for x in d[k].to_list()]
        for f_ in ("B_GEN3", "REL30", "H1WATCH"):
            m = (fam == f_) & te_win
            cc = {}
            for x in np.array(vals, dtype=object)[m]:
                cc[x] = cc.get(x, 0) + 1
            fr[f_] = dict(sorted(cc.items(), key=lambda kv: -kv[1])[:6])
    res["fill_reasons_test"] = fr
    # 과거 재현 대조: 80차 보고 REL30 수치(기록값) 보존
    json.dump(res | out, open(f"{OUT}/eval_{market}.json", "w"), ensure_ascii=False, indent=1,
              default=str)
    print(f"[{market}] done -> out/eval_{market}.json", flush=True)


def portfolio_subset(P, idx, entry_arr, exit_key, F, c):
    tr = []
    for i in idx:
        e = entry_arr[i]
        x = P[exit_key][i]
        if not (np.isfinite(e) and np.isfinite(x)):
            continue
        v = P[F["net"]][i]
        if not np.isfinite(v):
            continue
        tr.append(dict(symbol=str(P["sym"][i]), entry_ts=int(e), exit_ts=int(x), net=float(v)))
    return _port(tr)


def portfolio_subset_np(P, idx, entry_key, exit_key, net_key, c):
    tr = []
    for i in idx:
        e, x = P[entry_key][i], P[exit_key][i]
        v = P[net_key][i] if net_key in P else np.nan
        if net_key in ("x5", "xn", "xc") and not np.isfinite(x):
            continue
        if not (np.isfinite(e) and np.isfinite(x) and np.isfinite(v)):
            continue
        tr.append(dict(symbol=str(P["sym"][i]), entry_ts=int(e), exit_ts=int(x), net=float(v)))
    return _port(tr)


def _port(tr):
    tr.sort(key=lambda t: (t["entry_ts"], t["symbol"]))
    cash, open_pos, last = float(E0), [], {}
    gate = dict(cooldown=0, slot=0)
    fills = []
    for t in tr:
        ent = t["entry_ts"]
        still = []
        for p in sorted(open_pos, key=lambda x: (x["exit_ts"], x["symbol"])):
            if p["exit_ts"] <= ent:
                cash += p["notional"] * (1.0 + p["net"] / 100.0)
            else:
                still.append(p)
        open_pos = still
        if t["symbol"] in last and ent - last[t["symbol"]] < COOLDOWN:
            gate["cooldown"] += 1
            continue
        if len(open_pos) >= SLOTS:
            gate["slot"] += 1
            continue
        eqc = cash + sum(p["notional"] for p in open_pos)
        notional = min(cash, eqc / SLOTS)
        if notional <= 1e-9:
            continue
        open_pos.append(dict(symbol=t["symbol"], exit_ts=t["exit_ts"], notional=notional, net=t["net"]))
        cash -= notional
        last[t["symbol"]] = ent
        fills.append(open_pos[-1])
    eq, peak, mdd = float(E0), float(E0), 0.0
    for p in sorted(fills, key=lambda x: (x["exit_ts"], x["symbol"])):
        eq += p["notional"] * p["net"] / 100.0
        peak = max(peak, eq)
        mdd = max(mdd, (peak - eq) / peak * 100.0)
    nets = np.array([p["net"] for p in fills], float)
    return dict(n_filled=len(fills),
                mean_net=round(float(nets.mean()), 4) if nets.size else None,
                equity_end=round(float(eq), 4),
                portfolio_return_pct=round(float(eq / E0 - 1) * 100, 3),
                realized_mdd_pct=round(float(mdd), 3))


if __name__ == "__main__":
    main()
