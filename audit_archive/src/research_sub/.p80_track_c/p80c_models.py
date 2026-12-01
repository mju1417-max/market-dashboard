#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P80 트랙C P0 — 저상승(fmax120<1%) 사전 선별 + 확률 기반 기대순수익 선별.

기준선: B_GEN3 후보 × C_new 진입 × TP2/SL1.5/120 (비용 1회 차감).
비교(동일 후보 ID): ① 기준선 ② 저상승 확률 필터 ③ 비용 차감 기대수익 선별 ④ 결합.
라벨 학습은 폴드 학습구간에서만, 임계값은 사전 고정(p_low<0.5, E_net>0).

사용: python3 p80c_models.py UP|KR|US
산출: out/models_<MK>.json
"""
from __future__ import annotations

import json
import os
import sys

import numpy as np
import polars as pl
from sklearn.linear_model import LogisticRegression
from sklearn.preprocessing import StandardScaler

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p80c_core as K  # noqa: E402
import p80c_lib as L  # noqa: E402

OUT = L.OUT


class DS:
    """열 이름 → numpy 배열. mask 부분집합 지원(경량, pandas 불필요)."""

    def __init__(self, cols, n=None):
        self.c = cols
        self.n = n if n is not None else (len(next(iter(cols.values()))) if cols else 0)

    @classmethod
    def from_pl(cls, d: pl.DataFrame):
        return cls({k: d[k].to_numpy() for k in d.columns}, d.height)

    def __getitem__(self, k):
        return self.c[k]

    def __contains__(self, k):
        return k in self.c

    def subset(self, mask):
        mask = np.asarray(mask, bool)
        return DS({k: v[mask] for k, v in self.c.items()}, int(mask.sum()))

    def with_col(self, k, v):
        c = dict(self.c); c[k] = np.asarray(v); return DS(c, self.n)

    def cat(self, other):
        c = {k: np.concatenate([self.c[k], other.c[k]]) for k in self.c}
        return DS(c, self.n + other.n)


def prep(market):
    d = DS.from_pl(L.load_cand(market, families=["B_GEN3"]))
    c = L.COST[market]
    filled = np.nan_to_num(d["x_filled"], nan=0.0).astype(int)
    d = d.with_col("filled", filled)
    d = d.with_col("net", d["x_gross"] - c)
    d = d.with_col("net5", d["x_gross_5nr"] - c)
    d = d.with_col("net2", d["x2_gross"] - c)
    ok = (d["x_h120_ok"] == 1).astype(int)
    d = d.with_col("ok", ok)
    fmax = d["x_h120_fmax"]
    d = d.with_col("low", np.where(ok == 1, (fmax < 1.0).astype(float), np.nan))
    reason = np.array([str(x) for x in d["x_exit_reason"]], dtype=object)
    d = d.with_col("reason", reason)
    d = d.with_col("day", d["day"].astype(int))
    return d


def fmt(x, k=4):
    try:
        x = float(x)
    except (TypeError, ValueError):
        return None
    return None if not np.isfinite(x) else round(x, k)


def nmean(x):
    x = np.asarray(x, float)
    x = x[np.isfinite(x)]
    return float(x.mean()) if x.size else np.nan


def nsum(x):
    x = np.asarray(x, float)
    x = x[np.isfinite(x)]
    return float(x.sum()) if x.size else np.nan


def ev_table(d, c):
    f = d.subset(d["filled"] == 1)
    o = f.subset(f["ok"] == 1)
    out = dict(n_candidates=int(d.n), n_filled=int(f.n), n_ok=int(o.n),
               fill_rate=fmt(f.n / max(d.n, 1)))
    if o.n:
        fm, fn = o["x_h120_fmax"].astype(float), o["x_h120_fmin"].astype(float)
        out.update(fmax120_mean=fmt(np.nanmean(fm), 3), fmax120_median=fmt(np.nanmedian(fm), 3),
                   fmax120_p90=fmt(np.nanpercentile(fm, 90), 3),
                   fmin120_mean=fmt(np.nanmean(fn), 3), fmin120_median=fmt(np.nanmedian(fn), 3),
                   fmin120_p10=fmt(np.nanpercentile(fn, 10), 3),
                   updown_ratio=fmt(np.nanmean(fm) / max(abs(np.nanmean(fn)), 1e-9), 3),
                   p_low_surge=fmt((fm < 1.0).mean()))
    r = f["reason"]
    for k, tag in (("TP", "p_tp"), ("SL", "p_sl"), ("TIME", "p_time"),
                   ("SESSION_END", "p_session_end"), ("AMBIGUOUS_ORDER", "p_ambiguous")):
        out[tag] = fmt((r == k).mean())
    for k, lab in (("TP", "net_tp"), ("SL", "net_sl"), ("TIME", "net_time"), ("SESSION_END", "net_sess")):
        s = f["net"][r == k]
        out[lab] = fmt(nmean(s)) if s.size else None
        out[lab + "_n"] = int(s.size)
    out["unfilled_share"] = fmt(1 - f.n / max(d.n, 1))
    return out


def fit_fold(tr, te, feats, c):
    med = np.nanmedian(tr[feats[0]].astype(float) * 0 + np.column_stack([tr[k] for k in feats]).astype(float), axis=0) \
        if False else np.nanmedian(np.column_stack([tr[k] for k in feats]).astype(float), axis=0)
    med = np.where(np.isfinite(med), med, 0.0)

    def X(d):
        A = np.column_stack([d[k] for k in feats]).astype(float)
        return np.where(np.isfinite(A), A, med)

    tr_f = tr.subset((tr["filled"] == 1) & (tr["ok"] == 1))
    scl = StandardScaler().fit(X(tr_f))
    Xf = scl.transform(X(tr_f))
    lr_low = LogisticRegression(max_iter=3000, C=1.0).fit(Xf, tr_f["low"].astype(int))
    scl_fill = StandardScaler().fit(X(tr))
    lr_fill = LogisticRegression(max_iter=3000, C=1.0).fit(scl_fill.transform(X(tr)), tr["filled"].astype(int))
    mask3 = np.isin(tr_f["reason"], ["TP", "SL", "TIME"])
    tr_o = tr_f.subset(mask3)
    lab = np.where(tr_o["reason"] == "TP", 0, np.where(tr_o["reason"] == "SL", 1, 2))
    lr_out = LogisticRegression(max_iter=3000, C=1.0).fit(scl.transform(X(tr_o)), lab)
    r_tr = tr_o["reason"]
    e_time = float(tr_o["net"][r_tr == "TIME"].mean()) if (r_tr == "TIME").any() else -c
    p_low = lr_low.predict_proba(scl.transform(X(te)))[:, 1]
    p_fill = lr_fill.predict_proba(scl_fill.transform(X(te)))[:, 1]
    po = lr_out.predict_proba(scl.transform(X(te)))
    p_tp, p_sl, p_time = po[:, 0], po[:, 1], po[:, 2]
    e_net = p_fill * (p_tp * (2.0 - c) + p_sl * (-1.5 - c) + p_time * e_time)
    return dict(p_low=p_low, p_fill=p_fill, p_tp=p_tp, p_sl=p_sl, p_time=p_time,
                e_net=e_net, e_time=e_time, p_low_train_mean=float(tr_f["low"].mean()),
                n_low_label_rows=int(tr_f.n),
                n_train_excluded_unobserved=int(((tr["filled"] == 1) & (tr["ok"] != 1)).sum()))


def metrics(sub, label, days):
    f = sub.subset(sub["filled"] == 1)
    o = f.subset(f["ok"] == 1)
    nets = f["net"].astype(float)
    nets_f = nets[np.isfinite(nets)]
    nets = nets_f
    m = dict(variant=label, n_candidates=int(sub.n), n_selected=int(sub.n),
             n_sel_filled=int(f.n), sel_fill_rate=fmt(f.n / max(sub.n, 1)),
             mean_net_per_candidate=fmt(nets.sum() / max(sub.n, 1)),
             mean_net_per_filled=fmt(nets.mean()) if nets.size else None,
             win_rate=fmt((nets > 0).mean()) if nets.size else None,
             sum_net=fmt(nets.sum(), 3),
             alerts_per_day=fmt(sub.n / max(len(days), 1), 2),
             net_per_day=fmt(nets.sum() / max(len(days), 1)))
    if nets.size >= 10:
        m["mean_net_ci"] = L.boot_ci(nets)
    okn = f.subset(f["ok"] == 1)["net"].astype(float)
    okn = okn[np.isfinite(okn)]
    m["ok_only"] = dict(n=int(okn.size), mean_net=fmt(okn.mean()) if okn.size else None,
                        win=fmt((okn > 0).mean()) if okn.size else None)
    m["e_net_pred_mean"] = fmt(np.nanmean(sub["s_e_net"]))
    m["p_low_pred_mean"] = fmt(np.nanmean(sub["s_p_low"]))
    if o.n:
        m["fmax120_mean"] = fmt(o["x_h120_fmax"].mean(), 3)
        m["p_low_surge"] = fmt((o["x_h120_fmax"] < 1).mean())
        m["p_tp"] = fmt((o["reason"] == "TP").mean())
        m["p_sl"] = fmt((o["reason"] == "SL").mean())
    tr = []
    ff = sub.subset((sub["filled"] == 1) & np.isfinite(sub["x_exit_ts"]))
    for i in range(ff.n):
        tr.append(dict(symbol=str(ff["symbol"][i]), entry_ts=int(ff["x_entry_ts"][i]),
                       exit_ts=int(ff["x_exit_ts"][i]), net=float(ff["net"][i]),
                       score=float(ff["score"][i] or 0.0), pattern="B_GEN3"))
    pf = L.portfolio(tr)
    pf.pop("skipped", None)
    m["portfolio"] = pf
    return m


def scorecard(base, sel_mask):
    f = base.subset(base["filled"] == 1)
    keep = sel_mask[base["filled"] == 1]
    out_f, rej = f.subset(keep), f.subset(~keep)
    def s(x):
        n = x["net"].astype(float)
        n = n[np.isfinite(n)]
        return dict(n=int(x.n), sum_net=fmt(n.sum(), 2), mean_net=fmt(n.mean()) if n.size else None,
                    n_loss=int((n < 0).sum()), n_win=int((n > 0).sum()))
    rj = rej["net"].astype(float)
    rj = rj[np.isfinite(rj)]
    return dict(kept=s(out_f), rejected=s(rej),
                losses_avoided=fmt(-rj[rj < 0].sum(), 2),
                profits_missed=fmt(rj[rj > 0].sum(), 2),
                net_delta_from_filter=fmt(-rj.sum(), 2),
                delta_per_kept_candidate=fmt(-rj.sum() / max(out_f.n, 1)))


def main():
    market = sys.argv[1]
    c = L.COST[market]
    d = prep(market)
    feats = list(K.FEATS)
    days = sorted(int(x) for x in np.unique(d["day"]))
    folds = L.folds_for(market, days)
    res = dict(market=market, cost_pct=c, n_candidates=int(d.n), n_days=len(days),
               day_first=L.day_str(market, days[0]), day_last=L.day_str(market, days[-1]),
               folds=[dict(name=f["name"], n_train_days=len(f["train"]), n_test_days=len(f["test"]),
                           train_first=L.day_str(market, min(f["train"])),
                           test_first=L.day_str(market, min(f["test"])),
                           test_last=L.day_str(market, max(f["test"]))) for f in folds],
               ev_baseline=ev_table(d, c))
    parts = []
    for f in folds:
        tr = d.subset(np.isin(d["day"], list(f["train"])))
        te = d.subset(np.isin(d["day"], list(f["test"])))
        if tr.n < 50 or te.n < 10:
            continue
        sc = fit_fold(tr, te, feats, c)
        for k in ("p_low", "p_fill", "p_tp", "p_sl", "p_time", "e_net"):
            te = te.with_col("s_" + k, sc[k])
        res.setdefault("fold_detail", []).append(dict(
            fold=f["name"], train_n=int(tr.n), test_n=int(te.n),
            n_low_label_rows=sc["n_low_label_rows"],
            n_train_excluded_unobserved=sc["n_train_excluded_unobserved"],
            p_low_train_mean=round(sc["p_low_train_mean"], 4), e_time=round(sc["e_time"], 4)))
        te = te.with_col("p_low_train_mean", np.full(te.n, sc["p_low_train_mean"]))
        te = te.with_col("fold", np.full(te.n, f["name"], dtype=object))
        parts.append(te)
        print(f"[{market}] {f['name']} train={tr.n} test={te.n} p_low_train={sc['p_low_train_mean']:.3f}", flush=True)
    te = parts[0]
    for p in parts[1:]:
        te = te.cat(p)
    te_days = sorted(int(x) for x in np.unique(te["day"]))
    res["oos"] = dict(n=int(te.n), n_days=len(te_days),
                      day_first=L.day_str(market, te_days[0]), day_last=L.day_str(market, te_days[-1]))
    variants = {
        "V0_baseline": np.ones(te.n, bool),
        "V1_lowsurge": te["s_p_low"] < 0.5,
        "V2_evnet": te["s_e_net"] > 0,
        "V3_combined": (te["s_p_low"] < 0.5) & (te["s_e_net"] > 0),
    }
    res["models"] = dict(lowsurge_name="C2_LOWSURGE_LOGIT_v1", evnet_name="C2_EVNET_PROB_v1",
                         threshold_low=0.5, threshold_ev=0.0, n_features=len(feats), features=feats,
                         p_low_train_mean=fmt(float(np.nanmean(te["p_low_train_mean"]))))
    res["variants"] = {}
    for name, mask in variants.items():
        sub = te.subset(mask)
        m = metrics(sub, name, te_days)
        m["scorecard_vs_baseline"] = scorecard(te, mask)
        res["variants"][name] = m
        print(f"[{market}] {name} n={sub.n} mean_cand={m['mean_net_per_candidate']} "
              f"mean_filled={m['mean_net_per_filled']} pf={m['portfolio'].get('portfolio_return_pct')}", flush=True)
    # 모델 판별력(검증구간 AUC)
    try:
        from sklearn.metrics import roc_auc_score
        m_auc = (te["filled"] == 1) & (te["ok"] == 1)
        y = (te["low"][m_auc] == 1).astype(int)
        if y.size > 30 and 0 < y.mean() < 1:
            res["models"]["auc_low_oos"] = round(float(roc_auc_score(y, te["s_p_low"][m_auc])), 4)
            res["models"]["n_auc"] = int(y.size)
            res["models"]["auc_base_rate"] = round(float(y.mean()), 4)
    except Exception:
        pass
    # 폴드별 변형 평균(동결 이후 유지 여부)
    res["by_fold"] = []
    fnames = [str(x) for x in np.unique(np.array([str(x) for x in te["fold"]], dtype=object))]
    foldv = np.array([str(x) for x in te["fold"]], dtype=object)
    for fn in sorted(fnames):
        sub = te.subset(foldv == fn)
        row = dict(fold=fn, n=int(sub.n))
        for name, mask in variants.items():
            b = sub.subset(mask[foldv == fn])
            ff = b.subset(b["filled"] == 1)["net"].astype(float)
            ff = ff[np.isfinite(ff)]
            row[name] = dict(n=int(b.n), n_filled=int(ff.size),
                             mean_per_candidate=fmt(ff.sum() / max(b.n, 1)),
                             mean_per_filled=fmt(ff.mean()) if ff.size else None)
        res["by_fold"].append(row)
    # 점수 단조성
    f = te.subset((te["filled"] == 1) & (te["ok"] == 1))
    for key, tag in (("s_p_low", "p_low_buckets"), ("s_e_net", "e_net_buckets")):
        q = np.quantile(te[key], [0.25, 0.5, 0.75])
        rows = []
        for i, lab in enumerate(["Q1_low", "Q2", "Q3", "Q4_high"]):
            lo = -np.inf if i == 0 else q[i - 1]
            hi = np.inf if i == 3 else q[i]
            b = f.subset((f[key] >= lo) & (f[key] < hi))
            if not b.n:
                continue
            rows.append(dict(bucket=lab, n=int(b.n), score_mean=fmt(b[key].mean()),
                             low_surge_rate=fmt((b["x_h120_fmax"] < 1).mean()) if key == "s_p_low" else None,
                             p_low=fmt((b["x_h120_fmax"] < 1).mean()),
                             mean_net=fmt(nmean(b["net"])), sum_net=fmt(np.nansum(b["net"]), 2)))
        res[tag] = rows
    res["exit_5min_noresp"] = dict(
        rule="진입 후 5분 시점 수익률 < +0.2%이면 그 종가 청산, 아니면 기존 TP2/SL1.5/120 유지",
        n=int(f.n), mean_net_base=fmt(nmean(f["net"])), mean_net_5nr=fmt(nmean(f["net5"])),
        diff=fmt(nmean(f["net5"] - f["net"])),
        win_base=fmt((f["net"] > 0).mean()), win_5nr=fmt((f["net5"] > 0).mean()),
        n_early_exit=int(np.nansum(f["x_ret5"] < 0.2)),
        early_share=fmt(np.nanmean(f["x_ret5"] < 0.2)),
        early_base=fmt(nmean(f["net"][f["x_ret5"] < 0.2])),
        early_5nr=fmt(nmean(f["net5"][f["x_ret5"] < 0.2])),
        kept_base=fmt(nmean(f["net"][f["x_ret5"] >= 0.2])))
    ff = te.subset((te["x2_filled"] == 1) & np.isfinite(te["net2"]))
    res["delay_2min"] = dict(n=int(ff.n), mean_net_base=fmt(nmean(ff["net"])),
                             mean_net_delay2=fmt(nmean(ff["net2"])),
                             diff=fmt(nmean(ff["net2"] - ff["net"])))
    json.dump(res, open(f"{OUT}/models_{market}.json", "w"), ensure_ascii=False, indent=1, default=str)
    print(f"[{market}] done")


if __name__ == "__main__":
    main()
