#!/usr/bin/env python3
"""마이크로구조 분석 2차 — 비선형 모델·군집 부트스트랩·실제 원장 진입 결합."""
import json, sqlite3, warnings, numpy as np, pandas as pd
from datetime import datetime, timezone, timedelta
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.inspection import permutation_importance
from sklearn.metrics import roc_auc_score
from sklearn.model_selection import GroupKFold
from scipy import stats

warnings.filterwarnings("ignore")
BASE = "<WORKSPACE>"
ST = f"{BASE}/scheduled-actions/📊-업비트-전진검증-채점/state"
KST = timezone(timedelta(hours=9))
BAR = ["ret60", "intraday_pos", "logturn", "rng60", "vol60", "dist_hi60", "day_range"]
MIC = ["bar_top5_bp", "bar_all_bp", "spread_bp10", "logdepth", "bid_conc5_bp",
       "buy_ratio_bp", "netbuy_n", "n_trades", "logspan"]


def prep(df):
    d = df.copy()
    d["logturn"] = np.log10(d["turnover60"].clip(lower=1))
    d["logdepth"] = np.log10(d["bid_depth5_krw"].clip(lower=1))
    d["logspan"] = np.log10(d["tick_span_s"].clip(lower=1))
    d["netbuy_n"] = np.clip(d["net_buy_krw"] / d["turnover60"].clip(lower=1) * 1e4, -3000, 3000)
    d["half_spread_pct"] = d["spread_bp10"] / 2000.0
    d["cost_meas"] = 0.10 + 2 * d["half_spread_pct"]
    d["net60_flat"] = d["r60"] - 0.20
    d["net60_meas"] = d["r60"] - d["cost_meas"]
    d["net120_flat"] = d["r120"] - 0.20
    d["net120_meas"] = d["r120"] - d["cost_meas"]
    return d


def cluster_boot(d, col, by="market", n=2000, seed=7):
    rng = np.random.default_rng(seed)
    g = d.groupby(by)[col].agg(["sum", "count"])
    keys = g.index.values
    sums, cnts = g["sum"].values, g["count"].values
    out = []
    for _ in range(n):
        idx = rng.integers(0, len(keys), len(keys))
        s, c = sums[idx].sum(), cnts[idx].sum()
        out.append(s / c if c else np.nan)
    out = np.array([x for x in out if not np.isnan(x)])
    return [round(float(np.quantile(out, .025)), 3), round(float(np.quantile(out, .975)), 3)]


def main():
    p = prep(pd.read_pickle(f"{BASE}/research/.p103/panel.pkl"))
    bar = p[p.ok_bar == True].copy()
    all60 = bar[bar.ok60 == True].copy()
    all60["y_dir"] = (all60.r60 > 0).astype(int)
    all60["y_net"] = (all60.net60_flat > 0).astype(int)
    d = all60[all60.buy_ratio_bp.notna()].copy()
    res = {"n_all60": int(len(all60)), "n_all60_micro": int(len(d))}

    # ── 1) 비선형 모델(HGB): bar vs bar+micro (GroupKFold by market)
    def hgb_cmp(dd, feats, target):
        y = dd[target].values
        aucs = []
        for tr, te in GroupKFold(n_splits=5).split(dd, y, dd.market.values):
            m = HistGradientBoostingClassifier(max_depth=3, max_iter=200, learning_rate=0.06,
                                               l2_regularization=1.0, min_samples_leaf=40, random_state=0)
            m.fit(dd.iloc[tr][feats].astype(float).values, y[tr])
            pr = m.predict_proba(dd.iloc[te][feats].astype(float).values)[:, 1]
            aucs.append(roc_auc_score(y[te], pr))
        return round(float(np.mean(aucs)), 4), [round(a, 4) for a in aucs]

    res["hgb"] = {}
    for target in ("y_dir", "y_net"):
        for name, feats in (("bar", BAR), ("bar+micro", BAR + MIC)):
            a, folds = hgb_cmp(d, feats, target)
            res["hgb"][f"{target}|{name}"] = {"auc": a, "folds": folds}
    # 순열 중요도 (전체 학습 1회)
    m = HistGradientBoostingClassifier(max_depth=3, max_iter=200, learning_rate=0.06,
                                       l2_regularization=1.0, min_samples_leaf=40, random_state=0)
    m.fit(d[BAR + MIC].astype(float).values, d.y_net.values)
    order = np.arange(len(d))
    rng = np.random.default_rng(3)
    te = rng.choice(order, size=min(2500, len(d)), replace=False)
    pi = permutation_importance(m, d.iloc[te][BAR + MIC].astype(float).values, d.iloc[te].y_net.values,
                                n_repeats=5, random_state=0, scoring="roc_auc")
    res["hgb"]["permutation_importance_net"] = {f: round(float(v), 5) for f, v in zip(BAR + MIC, pi.importances_mean)}

    # ── 2) 전진 분할(06:00) 셀의 군집 부트스트랩 CI
    cut = int(datetime(2026, 11, 28, 6, 0, tzinfo=KST).timestamp())
    from sklearn.pipeline import make_pipeline
    from sklearn.impute import SimpleImputer
    from sklearn.preprocessing import StandardScaler
    from sklearn.linear_model import LogisticRegression
    tr, te = d[d.ts < cut], d[d.ts >= cut]
    cells = {"baseline_all_oos": te}
    scores = {}
    for name, feats in (("bar", BAR), ("bar+micro", BAR + MIC)):
        mdl = make_pipeline(SimpleImputer(strategy="median"), StandardScaler(), LogisticRegression(max_iter=2000))
        mdl.fit(tr[feats].astype(float).replace([np.inf, -np.inf], np.nan).values, tr.y_net.values)
        s_tr = mdl.predict_proba(tr[feats].astype(float).replace([np.inf, -np.inf], np.nan).values)[:, 1]
        s_te = mdl.predict_proba(te[feats].astype(float).replace([np.inf, -np.inf], np.nan).values)[:, 1]
        for q, lab in ((0.90, "p90"), (0.95, "p95"), (0.99, "p99")):
            thr = float(np.quantile(s_tr, q))
            cells[f"{name}_ISthr_{lab}"] = te[s_te >= thr]
        cells[f"{name}_OOSrank_top5pct"] = te[s_te >= float(np.quantile(s_te, 0.95))]
    out = {}
    for k, sel in cells.items():
        if len(sel) == 0:
            out[k] = {"n": 0}
            continue
        out[k] = {"n": int(len(sel)), "markets": int(sel.market.nunique()),
                  "net_flat": round(float(sel.net60_flat.mean()), 3),
                  "net_flat_ci": cluster_boot(sel, "net60_flat"),
                  "net_meas": round(float(sel.net60_meas.mean()), 3),
                  "net_meas_ci": cluster_boot(sel, "net60_meas"),
                  "win_flat_pct": round(100 * float((sel.net60_flat > 0).mean()), 1)}
    res["forward_cells_boot"] = {"cut": "2026-11-28T06:00", "train": int(len(tr)), "test": int(len(te)),
                                 "train_net_flat": round(float(tr.net60_flat.mean()), 3),
                                 "test_net_flat": round(float(te.net60_flat.mean()), 3), "cells": out}

    # ── 3) 사후(post-hoc) 상위 1% — 같은 OOS에서 실현 순손익으로 고른 셀
    ph = te.sort_values("net60_flat", ascending=False)
    k1 = max(1, int(round(len(te) * 0.01)))
    res["posthoc"] = {"n_top1pct": k1, "net_flat_mean": round(float(ph.head(k1).net60_flat.mean()), 3),
                      "net_meas_mean": round(float(ph.head(k1).net60_meas.mean()), 3),
                      "win_pct": round(100 * float((ph.head(k1).net60_flat > 0).mean()), 1),
                      "top_rows": [{"market": r.market, "ts_kst": r.ts_kst, "r60": round(float(r.r60), 2),
                                    "spread_pct": round(float(r.spread_bp10) / 1e5 * 100, 3)}
                                   for r in ph.head(k1).itertuples()]}

    # ── 4) 체결 비용·깊이 실측 (후보 vs 전체)
    cand = bar[(bar.intraday_pos <= 0.15) & (bar.ret60 <= -1.5) & (bar.turnover60 >= 1e7)].copy()
    cand = cand.sort_values(["market", "ts"])
    cand["dt"] = cand.groupby("market")["ts"].diff().fillna(9999)
    cand = cand[cand.dt >= 1800]
    def cost_summary(dd, label):
        return {"label": label, "n": int(len(dd)),
                "spread_bp10_p50": float(dd.spread_bp10.median()), "spread_pct_p50": round(float(dd.spread_bp10.median()) / 1e5 * 100, 3),
                "cost_meas_p50": round(float(dd.cost_meas.median()), 3),
                "cost_meas_p90": round(float(dd.cost_meas.quantile(.9)), 3),
                "share_cost_gt_020_pct": round(100 * float((dd.cost_meas > 0.20).mean()), 1),
                "share_cost_gt_035_pct": round(100 * float((dd.cost_meas > 0.35).mean()), 1),
                "depth_p50_krw": float(dd.bid_depth5_krw.median()),
                "share_depth_ge_1M": round(100 * float((dd.bid_depth5_krw >= 1e6).mean()), 1),
                "share_fillable_10bp_1M_pct": round(100 * float(((dd.spread_bp10 <= 100) & (dd.bid_depth5_krw >= 1e6)).mean()), 1),
                "share_fillable_30bp_5M_pct": round(100 * float(((dd.spread_bp10 <= 300) & (dd.bid_depth5_krw >= 5e6)).mean()), 1)}
    res["cost"] = {"candidates": cost_summary(cand, "GEN3 후보(전체)"),
                   "candidates_60": cost_summary(cand[cand.ok60 == True], "GEN3 후보(60분 결과 보유)"),
                   "all_grid": cost_summary(bar, "전체 격자"),
                   "majors": cost_summary(bar[bar.market.isin(["KRW-BTC", "KRW-ETH", "KRW-XRP", "KRW-SOL", "KRW-DOGE"])], "주요 5종")}

    # ── 5) 실제 원장 진입 131건의 마이크로 결합
    led = []
    for line in open(f"{ST}/forward_trades_closed_archive.jsonl"):
        line = line.strip()
        if line:
            t = json.loads(line)
            if t.get("status") == "closed" and t.get("pnl_pct") is not None:
                led.append(t)
    for f in ("forward_trades_gen3.json", "forward_trades_zvol.json"):
        dd = json.load(open(f"{ST}/{f}"))
        led += [t for t in dd.get("closed", []) if t.get("status") == "closed" and t.get("pnl_pct") is not None]
    buckets = np.sort(p.ts.unique())
    rows = []
    for t in led:
        if not t.get("entry_ts"):
            continue
        e = int(datetime.strptime(t["entry_ts"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST).timestamp())
        prev = buckets[buckets <= e]
        if len(prev) == 0:
            continue
        b = int(prev[-1])
        if e - b > 300:
            continue
        m = p[(p.market == t["symbol"]) & (p.ts == b)]
        if m.empty:
            continue
        m = m.iloc[0]
        rows.append({"id": t["id"], "track": t["track"], "symbol": t["symbol"], "entry_ts": t["entry_ts"],
                     "pnl_pct": t["pnl_pct"], "exit_reason": t.get("exit_reason"), "lag_s": e - b,
                     "buy_ratio_bp": m.buy_ratio_bp, "netbuy_n": m.netbuy_n, "bar_top5_bp": m.bar_top5_bp,
                     "spread_bp10": m.spread_bp10, "cost_meas": m.cost_meas, "depth": m.bid_depth5_krw,
                     "ret60": m.get("ret60"), "intraday_pos": m.intraday_pos, "r60_mkt": m.get("r60")})
    L = pd.DataFrame(rows)
    res["ledger"] = {"n": int(len(L))}
    if len(L):
        Lt = L[L.buy_ratio_bp.notna()]
        res["ledger"].update({
            "wins": int((L.pnl_pct > 0).sum()), "sum_pnl": round(float(L.pnl_pct.sum()), 3),
            "tick_fill_pct": round(100 * len(Lt) / len(L), 1),
            "net_if_meas_cost": round(float((L.pnl_pct - (L.cost_meas - 0.20)).sum()), 3),
            "cost_meas_p50": round(float(L.cost_meas.median()), 3),
            "cost_meas_mean": round(float(L.cost_meas.mean()), 3),
            "phantom_pctp_total": round(float((L.cost_meas - 0.20).sum()), 2),
        })
        if len(Lt) >= 20:
            auc_br = roc_auc_score((Lt.pnl_pct > 0).astype(int), Lt.buy_ratio_bp)
            auc_sp = roc_auc_score((Lt.pnl_pct > 0).astype(int), Lt.spread_bp10)
            res["ledger"].update({"auc_buyratio_win": round(float(auc_br), 3), "auc_spread_win": round(float(auc_sp), 3),
                                  "n_tick": int(len(Lt))})
            Lt = Lt.copy()
            Lt["q"] = pd.qcut(Lt.buy_ratio_bp.rank(method="first"), 3, labels=["low", "mid", "high"])
            res["ledger"]["buyratio_tercile"] = {str(k): {"n": int(len(v)), "mean_pnl": round(float(v.pnl_pct.mean()), 3),
                                                          "win_pct": round(100 * float((v.pnl_pct > 0).mean()), 1)}
                                                 for k, v in Lt.groupby("q", observed=True)}
        res["ledger"]["rows"] = [{k: (None if isinstance(v, float) and np.isnan(v) else v) for k, v in r.items()}
                                 for r in L.to_dict("records")]

    json.dump(res, open(f"{BASE}/research/.p103/micro_analysis2.json", "w"), ensure_ascii=False, indent=1, default=str)
    print(json.dumps({k: res[k] for k in ("n_all60", "n_all60_micro", "hgb", "forward_cells_boot", "posthoc", "cost")}, ensure_ascii=False, indent=1)[:6000])
    print(json.dumps({k: v for k, v in res["ledger"].items() if k != "rows"}, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
