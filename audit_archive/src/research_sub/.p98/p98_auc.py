#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""98차 — 신규 특징 단독 AUC · 결합(정규화 로지스틱/HGB) AUC, 시간순 IS→OOS 분리 평가.

두 단계로 나눠 실행한다(작업공간 메모리 한도 때문에).
  1) `single`: 단독 AUC 표 + 상위 특징 일블록 부트스트랩 CI (IS·OOS)
  2) `model` : IS-fit/IS-val로 집합·조기종료 선택 → IS 전체 재적합 → MID/OOS 1회 평가,
              전 행 점수(score_{mkt}.npz) 저장

프로토콜
  · 단독 방향은 IS에서만 확정(|AUC−0.5|). OOS는 확인용.
  · 결합 모델 선택은 IS 내부(IS-val)만. OOS는 어떤 선택에도 쓰지 않는다.
  · 불균형: 학습은 양성 전량 + 음성 1/20 다운샘플(가중치 보정), 예측은 전량 청크.
"""
from __future__ import annotations

import json
import os
import sys
import time

import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import p98_io  # noqa: E402

FN = ["ret5", "ret15", "ret30", "ret60", "z_ret5", "z_ret15", "pct5", "vol_ratio", "z_vol", "vcontract",
      "range_pos", "dist_high60", "log_tv60", "ret_from_open", "up_frac10", "tv5_share", "prior15", "ret1_sum5"]
XN = ["r1", "r3", "r10", "tv1", "tv3", "tv5x", "tv15", "tv30", "log_tv60x", "tvacc", "dist_dh", "daypos"]
FULL = FN + XN + ["rs60", "rs15", "breadth"]
NEWN = ["clv5", "clv15", "clvw5", "lws5", "lws15", "udtv5", "udtv15", "udn15", "er5", "er15", "body5", "vwapd5",
        "qa5", "qa15", "qa30", "tvr5", "tvr15", "rngsq5", "rngsq15", "tvslope15", "nz15", "chg15", "clvdif", "lwsdif",
        "mkt5", "mkt15", "mkt60", "br5", "lead5", "lead15", "lag5", "lag15", "rk5", "rk15", "mkacc", "nxs"]
SETS = {"A_existing33": FULL, "B_new36": NEWN, "C_all69": FULL + NEWN,
        "D_within24": NEWN[:24], "E_cross12": NEWN[24:]}
BS = 100_000
BASE_KEYS = ["ts", "sym", "day", "tod", "lab0", "labd", "net", "F", "X", "rs60", "rs15", "breadth"]
MODEL_KEYS = BASE_KEYS + ["NF"]


def log(*a):
    import resource
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0
    print(f"[rss {rss:.0f}MB]", *a, flush=True)


def dstr_of(day):
    return pd.to_datetime(np.asarray(day) * 86400, unit="s", utc=True).tz_convert("Asia/Seoul").strftime("%Y-%m-%d").to_numpy()


def splits_of(P, spec, mkt):
    dstr = dstr_of(P["day"])
    sp = spec["splits"][mkt]
    is_m = dstr <= sp["is_end"]
    oos_m = dstr >= sp["oos_start"]
    mid_m = ((dstr >= sp["mid_start"]) & (dstr <= sp["mid_end"])) if sp.get("mid_start") else np.zeros(len(dstr), bool)
    return sp, is_m, mid_m, oos_m


def cols_of(P, names):
    out = []
    for nm in names:
        if nm in FN:
            out.append(np.asarray(P["F"][:, FN.index(nm)], dtype=np.float32))
        elif nm in XN:
            out.append(np.asarray(P["X"][:, XN.index(nm)], dtype=np.float32))
        elif nm in NEWN:
            out.append(np.asarray(P["NF"][:, NEWN.index(nm)], dtype=np.float32))
        else:
            out.append(np.asarray(P[nm], dtype=np.float32))
    return out


def mat(cols, rows):
    return np.column_stack([c[rows] for c in cols])


def fill_med(X, med):
    bad = ~np.isfinite(X)
    if bad.any():
        X[bad] = med[np.nonzero(bad)[1]]
    return X


def score_chunked(mdl, cols, rows, bs=BS):
    out = np.empty(len(rows), np.float32)
    for a in range(0, len(rows), bs):
        sub = rows[a:a + bs]
        out[a:a + bs] = mdl.predict_proba(mat(cols, sub))[:, 1]
    return out


def aucm(x, y, m):
    v = x[m]
    ok = np.isfinite(v)
    yy = y[m][ok]
    if ok.sum() < 50 or yy.sum() < 10 or yy.sum() == len(yy):
        return None
    return float(roc_auc_score(yy, v[ok]))


def day_blocks(day, m, cap=8000, seed=98):
    rng = np.random.default_rng(seed)
    base = np.flatnonzero(m)
    d = day[base]
    order = np.argsort(d, kind="stable")
    ds = d[order]
    starts = np.r_[0, np.flatnonzero(np.diff(ds) != 0) + 1]
    ends = np.r_[starts[1:], len(ds)]
    ob = base[order]
    blocks = []
    for a, b in zip(starts, ends):
        blk = ob[a:b]
        if len(blk) > cap:
            blk = np.sort(rng.choice(blk, cap, replace=False))
        blocks.append(blk)
    return blocks


def boot_stats(xs, y, blocks, B=200, seed=98):
    rng = np.random.default_rng(seed)
    nd = len(blocks)
    names = list(xs)
    vals = {k: [] for k in names}
    for _ in range(B):
        pick = rng.integers(0, nd, nd)
        r = np.concatenate([blocks[i] for i in pick])
        yy = y[r]
        if yy.sum() < 10 or yy.sum() == len(yy):
            continue
        for k in names:
            v = xs[k][r]
            ok = np.isfinite(v)
            if yy[ok].sum() < 10 or yy[ok].sum() == ok.sum():
                continue
            vals[k].append(float(roc_auc_score(yy[ok], v[ok])))
    out = {}
    for k in names:
        a = np.asarray(vals[k])
        out[k] = dict(n_boot=int(len(a)),
                      ci=[round(float(np.percentile(a, 2.5)), 4), round(float(np.percentile(a, 97.5)), 4)] if len(a) > 30 else None,
                      mean=round(float(a.mean()), 4) if len(a) else None)
    return out


def ds_rows(y, neg_per_pos=20, seed=42):
    pos = np.flatnonzero(y == 1)
    neg = np.flatnonzero(y == 0)
    take = min(len(neg), max(int(neg_per_pos * len(pos)), 5000))
    sel = np.random.default_rng(seed).choice(neg, size=take, replace=False)
    rows = np.concatenate([pos, sel])
    w = np.concatenate([np.ones(len(pos), np.float32), np.full(len(sel), len(neg) / max(take, 1), np.float32)])
    return rows, w


def stage_single(mkt, spec, B_BOOT=200):
    P = p98_io.load_panel(mkt, ["day", "labd", "F", "X", "NF", "rs60", "rs15", "breadth"])
    sp, is_m, mid_m, oos_m = splits_of(P, spec, mkt)
    y3 = P["labd"][:, 1].astype(np.int8)
    y5 = P["labd"][:, 2].astype(np.int8)
    allnames = FULL + NEWN
    cols = cols_of(P, allnames)
    log(f"[{mkt}] rows {len(y5):,} · IS {int(is_m.sum()):,} · MID {int(mid_m.sum()):,} · OOS {int(oos_m.sum()):,}")
    single = {}
    t0 = time.time()
    for j, nm in enumerate(allnames):
        v = cols[j]
        a_is = aucm(v, y5, is_m)
        a_oos = aucm(v, y5, oos_m)
        a3_is = aucm(v, y3, is_m)
        a3_oos = aucm(v, y3, oos_m)
        if a_is is None:
            continue
        single[nm] = dict(auc_is=round(a_is, 4), auc_oos=None if a_oos is None else round(a_oos, 4),
                          auc3_is=None if a3_is is None else round(a3_is, 4),
                          auc3_oos=None if a3_oos is None else round(a3_oos, 4),
                          dir_is="+" if a_is >= 0.5 else "-", strength_is=round(abs(a_is - 0.5), 4),
                          group="existing" if nm in FULL else "new")
    log(f"[{mkt}] 단독 AUC {len(single)}개 · {round(time.time() - t0)}s")

    ranked = sorted([(nm, v["strength_is"]) for nm, v in single.items()], key=lambda z: -z[1])
    top_new = [nm for nm, _ in ranked if nm in NEWN][:3]
    best_exist = [nm for nm, _ in ranked if nm in FULL][:2]
    ci_out = {"top_new": top_new, "best_existing": best_exist, "periods": {}}
    for per, m in (("is", is_m), ("oos", oos_m)):
        blocks = day_blocks(P["day"], m, cap=8000)
        sel_names = top_new + best_exist
        xs = {nm: cols[allnames.index(nm)] for nm in sel_names}
        st = boot_stats(xs, y5, blocks, B=B_BOOT)
        ci_out["periods"][per] = dict(n_days=len(blocks), stats=st,
                                      point={nm: (round(float(roc_auc_score(y5[m], cols[allnames.index(nm)][m])), 4)
                                                  if np.isfinite(cols[allnames.index(nm)][m]).all() else None)
                                             for nm in sel_names})
        log(f"[{mkt}] {per} CI " + str({k: v["ci"] for k, v in st.items()}))
    res = dict(market=mkt, split=sp, rows=int(len(y5)), base_labd3=round(float(y3.mean()), 5),
               base_labd5=round(float(y5.mean()), 5),
               uni_net_h60_E5=float(p98_io.load_meta().get(mkt, {}).get("uni_h60_E5", "nan")),
               is_days=int(len(np.unique(P["day"][is_m]))), oos_days=int(len(np.unique(P["day"][oos_m]))),
               single=single, ci=ci_out)
    return res


def stage_model(mkt, spec):
    P = p98_io.load_panel(mkt, MODEL_KEYS)
    sp, is_m, mid_m, oos_m = splits_of(P, spec, mkt)
    y5 = P["labd"][:, 2].astype(np.int8)
    allnames = FULL + NEWN
    cols = cols_of(P, allnames)

    is_day_list = np.unique(P["day"][is_m])
    cut = int(round(len(is_day_list) * 0.7))
    fit_days, val_days = is_day_list[:cut], is_day_list[cut:]
    m_fit = np.isin(P["day"], fit_days)
    m_val = np.isin(P["day"], val_days)
    log(f"[{mkt}] IS-fit {len(fit_days)}일 {int(m_fit.sum()):,} · IS-val {len(val_days)}일 {int(m_val.sum()):,}")

    models = {}
    for nm, names in SETS.items():
        jj = [allnames.index(c) for c in names]
        sel = [cols[j] for j in jj]
        yf_all = y5[m_fit]
        rows_fit, w_fit = ds_rows(yf_all)
        fit_idx = np.flatnonzero(m_fit)
        rows_abs = fit_idx[rows_fit]
        Xf = mat(sel, rows_abs)
        med = np.nanmedian(Xf, 0)
        med = np.where(np.isfinite(med), med, 0.0).astype(np.float32)
        fill_med(Xf, med)
        val_idx = np.flatnonzero(m_val)
        t1 = time.time()
        hgb = HistGradientBoostingClassifier(learning_rate=0.06, max_iter=200, max_leaf_nodes=31,
                                             min_samples_leaf=100, l2_regularization=1.0, early_stopping=True,
                                             validation_fraction=0.15, n_iter_no_change=15, random_state=7)
        hgb.fit(Xf, yf_all[rows_fit], sample_weight=w_fit)
        Xv = fill_med(mat(sel, val_idx), med)
        auc_val = float(roc_auc_score(y5[val_idx], hgb.predict_proba(Xv)[:, 1]))
        del Xv
        rr = np.arange(len(rows_abs))
        if len(rr) > 250_000:
            rr = np.random.default_rng(1).choice(rr, 250_000, replace=False)
        mu, sd = Xf[rr].mean(0), Xf[rr].std(0) + 1e-6
        lr = LogisticRegression(C=0.02, max_iter=300, solver="lbfgs")
        lr.fit((Xf[rr] - mu) / sd, yf_all[rows_fit][rr], sample_weight=w_fit[rr])
        Xv = fill_med(mat(sel, val_idx), med)
        auc_val_lr = float(roc_auc_score(y5[val_idx], lr.predict_proba((Xv - mu) / sd)[:, 1]))
        del Xv, Xf
        models[nm] = dict(n_feat=len(names), auc_val_hgb=round(auc_val, 4), auc_val_lr=round(auc_val_lr, 4),
                          stop_iter=int(getattr(hgb, "n_iter_", -1)), sec=round(time.time() - t1, 1),
                          _names=names, _med=med, _mu=mu, _sd=sd, _stop=int(getattr(hgb, "n_iter_", 50)),
                          _hgb=hgb, _lr=lr)
        log(f"[{mkt}] {nm}: IS-val hgb {auc_val:.4f} / lr {auc_val_lr:.4f} ({models[nm]['sec']}s it {models[nm]['stop_iter']})")

    order_sets = sorted(models, key=lambda k: -max(models[k]["auc_val_hgb"], models[k]["auc_val_lr"]))
    chosen = order_sets[0]
    chosen_kind = "hgb" if models[chosen]["auc_val_hgb"] >= models[chosen]["auc_val_lr"] else "lr"
    log(f"[{mkt}] 선택 {chosen} ({chosen_kind})")

    final, scores = {}, {}
    for nm in dict.fromkeys([chosen, "A_existing33", "B_new36"]):
        M = models[nm]
        sel = [cols[allnames.index(c)] for c in M["_names"]]
        if M["auc_val_hgb"] >= M["auc_val_lr"]:
            mdl = M["_hgb"]
            kind = "hgb"
            def scorer(rows_, _m=mdl, _s=sel):
                return score_chunked(_m, _s, rows_)
        else:
            mdl = M["_lr"]
            kind = "lr"
            def scorer(rows_, _m=mdl, _mu=M["_mu"], _sd=M["_sd"], _s=sel):
                return _m.predict_proba((mat(_s, rows_) - _mu) / _sd)[:, 1]
        out = dict(kind=kind, n_feat=len(sel), fitted_on="IS-fit only (frozen before MID/OOS)")
        for per, m in (("is_fit", m_fit), ("is_val", m_val), ("mid", mid_m), ("oos", oos_m)):
            if m.sum() < 200:
                continue
            idx = np.flatnonzero(m)
            sc = scorer(idx)
            ok = np.isfinite(sc) & np.isfinite(y5[idx])
            out[f"auc_{per}"] = round(float(roc_auc_score(y5[idx][ok], sc[ok])), 4) if y5[idx][ok].sum() > 10 else None
            out[f"n_pos_{per}"] = int(y5[idx].sum())
        final[nm] = out
        log(f"[{mkt}] final {nm} {kind}: {out}")
        s_all = scorer(np.arange(len(y5))).astype(np.float32)
        scores[nm] = s_all
        if nm == chosen:
            sv = s_all[np.isfinite(s_all) & m_val]
            out["score_q_isval"] = {f"q{q}": round(float(np.quantile(sv, q)), 6)
                                    for q in (0.90, 0.95, 0.98, 0.99, 0.995, 0.999)}
            del sv
        log(f"[{mkt}] score {nm} 저장")

    scores["chosen"] = scores[chosen]
    np.savez_compressed(os.path.join(HERE, f"score_{mkt}.npz"),
                        **{k: v for k, v in scores.items()},
                        labd5=y5, lab0_3=P["lab0"][:, 1].astype(np.int8), day=P["day"], ts=P["ts"],
                        sym=P["sym"], tod=P["tod"], net=P["net"][:, [0, 1, 2, 5, 6]])
    return dict(market=mkt, model_sets={k: dict(n_feat=v["n_feat"], auc_val_hgb=v["auc_val_hgb"],
                                                auc_val_lr=v["auc_val_lr"], stop_iter=v["stop_iter"], sec=v["sec"])
                                        for k, v in models.items()},
                set_rank_isval=order_sets, chosen=chosen, chosen_kind=chosen_kind, final_models=final,
                is_fit_days=int(len(fit_days)), is_val_days=int(len(val_days)),
                is_fit_day_list=[int(x) for x in fit_days], is_val_day_list=[int(x) for x in val_days])


def main(argv):
    spec = json.load(open("<WORKSPACE>/research/.p97/p97_spec.json"))
    stage = argv[1] if len(argv) > 1 else "single"
    targets = argv[2:] or list(spec["splits"])
    p = os.path.join(HERE, "auc_results.json")
    allr = json.load(open(p)) if os.path.exists(p) else {}
    for m in targets:
        t0 = time.time()
        if stage == "single":
            allr.setdefault(m, {}).update(stage_single(m, spec))
        else:
            allr.setdefault(m, {}).update(stage_model(m, spec))
        json.dump(allr, open(p, "w"), ensure_ascii=False, indent=1, default=str)
        log(f"[{m}] {stage} 저장 ({round(time.time() - t0)}s)")


if __name__ == "__main__":
    main(sys.argv)
