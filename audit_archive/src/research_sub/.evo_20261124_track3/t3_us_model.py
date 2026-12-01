#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""#13 3단계 — 표본 구축 + A/B 평가. 산출: out/us_pre_model.json

행 레이아웃
  E1/R: [sid, day, ts, px, F(nf), y2, y5, fwd60, (vol特徴 3개: R만)]
  Q   : [sid, day, ts, px, F(np), net(tpsl, 비용전), rcode, gap_open, seg_len]
"""
from __future__ import annotations

import json
import os
import sys

import numpy as np
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from t3_common import OUT, US_ET_OFF, day_bootstrap_ci, describe
from t3_us_model_lib import (COST, HIST, POST_END, PRICE_FEATS, SIG_HI, SIG_LO, VOL_FEATS,
                             build_store, features, _fwd_max, iter_symbols, tpsl_path)

SUB = 3
KEEP_IDX = [i for i, nm in enumerate(PRICE_FEATS) if nm != "gap_prev"]   # gap_prev만 결측 허용


def build_samples():
    z = build_store()
    e1, q, r = [], [], []
    sid_of = {}
    n_sym = 0
    LIM = int(os.environ.get("T3_LIMIT", "0"))
    for sym, a in iter_symbols(z):
        n_sym += 1
        if LIM and n_sym > LIM:
            break
        sid = sid_of.setdefault(sym, len(sid_of))
        ts = a[:, 0].astype(np.int64)
        o, h, l, c = a[:, 1], a[:, 2], a[:, 3], a[:, 4]
        mins = (((ts + US_ET_OFF) // 60) % 1440)
        days = ((ts + US_ET_OFF) // 86400)
        for d in np.unique(days):
            dpos = np.flatnonzero(days == d)
            pre = dpos[(mins[dpos] >= 240) & (mins[dpos] < 570)]
            reg = dpos[(mins[dpos] >= 570) & (mins[dpos] < 700)]
            prev_close = float(c[dpos[0] - 1]) if dpos[0] > 0 else np.nan

            # ── E1 (개장 전) — 프리마켓 세그먼트가 60봉+60분 이상일 때만
            if pre.size >= HIST + 61:
                sen = features(a[pre], mins[pre], prev_close)
                sc, sh, so = a[pre, 4], a[pre, 2], a[pre, 1]
                fm = _fwd_max(sh, 60)
                jmax = min(pre.size - 61, int(np.searchsorted(mins[pre], SIG_LO)) - 1)
                if jmax > HIST:
                    jj = np.arange(HIST, jmax + 1, SUB)
                    good = (np.isfinite(sen[jj][:, KEEP_IDX]).all(axis=1) & (sc[jj] >= 1.0)
                            & np.isfinite(fm[jj + 1]))
                    for j in jj[good]:
                        entry = so[j + 1]
                        fwd = (fm[j + 1] / entry - 1.0) * 100.0
                        e1.append([sid, d, int(ts[pre][j]), float(sc[j])] + sen[j].tolist()
                                  + [int(fwd >= 2.0), int(fwd >= 5.0), float(fwd)])

            # ── Q (개장 직후 60분, 09:30 시가 진입)
            jsig = np.flatnonzero((mins[pre] >= SIG_LO) & (mins[pre] < SIG_HI)) if pre.size else np.array([], int)
            if (jsig.size and pre.size >= HIST + 1 and reg.size >= 10
                    and reg[0] == pre[-1] + 1 and mins[reg][0] == 570
                    and mins[pre][jsig[-1]] >= 540):
                sen = features(a[pre], mins[pre], prev_close)
                sc = a[pre, 4]
                j = int(jsig[-1])
                if j >= HIST and np.isfinite(sen[j][KEEP_IDX]).all() and sc[j] >= 1.0:
                    rw = reg[mins[reg] < POST_END]
                    if rw.size >= 10:
                        entry = float(o[rw[0]])
                        if entry > 0 and np.isfinite(entry):
                            net, rc = tpsl_path(h[rw], l[rw], c[rw], 0, rw.size, entry)
                            gap = (entry / sc[j] - 1.0) * 100.0
                            fmaxp = (h[rw].max() / entry - 1.0) * 100.0
                            fminp = (l[rw].min() / entry - 1.0) * 100.0
                            q.append([sid, d, int(ts[pre][j]), float(sc[j])] + sen[j].tolist()
                                     + [net, float(rc), gap, float(pre.size), float(fmaxp), float(fminp)])

            # ── R (정규장 첫 60분 특징 A/B)
            if reg.size >= HIST + 61:
                segr = a[reg]
                fr = features(segr, mins[reg], prev_close, with_vol=False)
                frv = features(segr, mins[reg], prev_close, with_vol=True)
                rc_, ro_, rh = segr[:, 4], segr[:, 1], segr[:, 2]
                fmr = _fwd_max(rh, 60)
                jj = np.arange(HIST, reg.size - 60, SUB)
                good = (np.isfinite(fr[jj][:, KEEP_IDX]).all(axis=1) & (rc_[jj] >= 1.0)
                        & np.isfinite(fmr[jj + 1]))
                for j in jj[good]:
                    entry = ro_[j + 1]
                    fwd = (fmr[j + 1] / entry - 1.0) * 100.0
                    r.append([sid, d, int(ts[reg][j]), float(rc_[j])] + fr[j].tolist()
                             + [int(fwd >= 2.0), int(fwd >= 5.0), float(fwd)]
                             + frv[j, len(PRICE_FEATS):].tolist())
        if n_sym % 500 == 0:
            print(f"  sample {n_sym} e1={len(e1)} q={len(q)} r={len(r)}", flush=True)
    return np.array(e1, dtype=np.float64), np.array(q, dtype=np.float64), np.array(r, dtype=np.float64)


def loo_fit(X, y, days, cols_idx):
    oos = np.full(len(y), np.nan)
    aucs = []
    for d in np.unique(days):
        tr = days != d
        te = ~tr
        if tr.sum() < 200 or te.sum() < 20 or len(np.unique(y[tr])) < 2:
            continue
        A = X[:, cols_idx]
        med = np.nanmedian(A[tr], axis=0)
        med = np.where(np.isfinite(med), med, 0.0)
        B = A.copy()
        bad = ~np.isfinite(B)
        B[bad] = np.take(med, np.where(bad)[1])
        mu, sd = B[tr].mean(0), B[tr].std(0)
        sd[sd == 0] = 1.0
        m = LogisticRegression(C=1.0, max_iter=2000)
        m.fit((B[tr] - mu) / sd, y[tr])
        p = m.predict_proba((B[te] - mu) / sd)[:, 1]
        oos[te] = p
        if len(np.unique(y[te])) > 1:
            aucs.append(float(roc_auc_score(y[te], p)))
    return oos, aucs


def topk(net, score, days, k):
    per_day, picks = [], []
    for d in np.unique(days):
        idx = np.flatnonzero((days == d) & np.isfinite(score))
        if idx.size == 0:
            continue
        top = idx[np.argsort(-score[idx])[:min(k, idx.size)]]
        per_day.append((d, float(net[top].mean())))
        picks.extend(top.tolist())
    return per_day, picks


def randk_null(net, days, k, reps=500, seed=11):
    rng = np.random.default_rng(seed)
    by_day = {d: np.flatnonzero((days == d) & np.isfinite(net)) for d in np.unique(days)}
    out = []
    for _ in range(reps):
        means = [float(net[rng.choice(idx, min(k, idx.size), replace=False)].mean())
                 for idx in by_day.values() if idx.size]
        out.append(float(np.mean(means)))
    return np.array(out)


def main():
    e1, q, r = build_samples()
    print("rows", e1.shape, q.shape, r.shape, flush=True)
    nP = len(PRICE_FEATS)
    fe = [4 + i for i in range(nP)]
    res = dict(meta=dict(price_feats=PRICE_FEATS, vol_feats=VOL_FEATS, hist=HIST,
                         cost_pct=COST * 100, sig_window="08:30-09:29 ET",
                         post_window="09:30-10:29 ET", entry="09:30 시가",
                         exit="TP+2%/SL-1.5%/60분(같은 봉 동시터치=SL 우선)",
                         rows=dict(e1=int(len(e1)), q=int(len(q)), r=int(len(r)))))

    # ── E1
    d1 = e1[:, 1]
    y2 = e1[:, 4 + nP].astype(int); y5 = e1[:, 5 + nP].astype(int); fwd = e1[:, 6 + nP]
    p2, auc2 = loo_fit(e1, y2, d1, fe)
    p5, auc5 = loo_fit(e1, y5, d1, fe)
    ok = np.isfinite(p2)
    top = ok & (p2 >= np.percentile(p2[ok], 95))
    res["E1_preopen"] = dict(
        n=int(len(e1)), days=int(len(np.unique(d1))),
        base_p2=round(float(y2.mean()), 4), base_p5=round(float(y5.mean()), 4),
        auc2=dict(mean=round(float(np.mean(auc2)), 4) if auc2 else None, folds=len(auc2),
                  per_fold=[round(a, 3) for a in auc2]),
        auc5=dict(mean=round(float(np.mean(auc5)), 4) if auc5 else None, folds=len(auc5)),
        top5pct=dict(n=int(top.sum()), p2=round(float(y2[top].mean()), 4),
                     lift=round(float(y2[top].mean() / max(y2.mean(), 1e-9)), 3),
                     mean_fwd60=round(float(fwd[top].mean()), 4)),
        base_fwd60=round(float(fwd.mean()), 4),
        tradeable="불가 — 프리마켓 100% volume=0(호가·체결 확인 불가), 예측력만 측정")

    # ── Q
    dq = q[:, 1]
    net = q[:, 4 + nP]; rcode = q[:, 5 + nP]; gap = q[:, 6 + nP]
    net_c = net - COST * 100.0
    pq, aucq = loo_fit(q, (rcode == 2).astype(int), dq, fe)
    outq = dict(n=int(len(q)), days=int(len(np.unique(dq))),
                base_all=describe(net_c), gap_open=describe(gap),
                fmax_post=describe(q[:, 8 + nP]),
                p_fmax2=round(float((q[:, 8 + nP] >= 2.0).mean()), 4),
                tp_share=round(float((rcode == 2).mean()), 4),
                sl_share=round(float((rcode == 1).mean()), 4),
                time_share=round(float((rcode == 3).mean()), 4),
                auc_tp=dict(mean=round(float(np.mean(aucq)), 4) if aucq else None,
                            folds=len(aucq), per_fold=[round(a, 3) for a in aucq]))
    for k in (1, 3, 5, 10):
        per_day, picks = topk(net_c, pq, dq, k)
        pv = np.array([v for _, v in per_day])
        dd = np.array([d for d, _ in per_day])
        lo, hi = day_bootstrap_ci(pv, dd)
        null = randk_null(net_c, dq, k)
        vals = net_c[picks]
        outq[f"top{k}"] = dict(n_trades=int(len(picks)), mean=round(float(pv.mean()), 4),
                               day_ci=[round(lo, 4) if lo is not None else None,
                                       round(hi, 4) if hi is not None else None],
                               win=round(float((vals > 0).mean()), 4),
                               days_positive=f"{int((pv > 0).sum())}/{int(pv.size)}",
                               random_mean=round(float(null.mean()), 4),
                               p_value=round(float((null >= pv.mean()).mean()), 4))
    vals5 = net_c[topk(net_c, pq, dq, 5)[1]]
    if vals5.size > 3:
        srt = np.sort(vals5)[::-1]
        outq["top5_robust"] = dict(mean=round(float(vals5.mean()), 4),
                                   exclude_top1=round(float(srt[1:].mean()), 4),
                                   exclude_top3=round(float(srt[3:].mean()), 4),
                                   max=round(float(srt[0]), 4), min=round(float(srt[-1]), 4))
    res["Q_postopen"] = outq

    # ── R
    dr, yr = r[:, 1], r[:, 4 + nP].astype(int)
    frv = fe + [7 + nP + i for i in range(len(VOL_FEATS))]
    pr, aucr = loo_fit(r, yr, dr, fe)
    prv, aucrv = loo_fit(r, yr, dr, frv)
    res["R_regular_featureAB"] = dict(
        n=int(len(r)), days=int(len(np.unique(dr))), base_p2=round(float(yr.mean()), 4),
        price_only=dict(auc=round(float(np.mean(aucr)), 4) if aucr else None, folds=len(aucr),
                        per_fold=[round(a, 3) for a in aucr]),
        price_plus_volume=dict(auc=round(float(np.mean(aucrv)), 4) if aucrv else None,
                               folds=len(aucrv), per_fold=[round(a, 3) for a in aucrv]),
        delta_auc=round(float(np.mean(aucrv) - np.mean(aucr)), 4) if (aucr and aucrv) else None,
        note="정규장은 volume>0 → 두 특징집합 모두 작동. ΔAUC>0 이면 거래량이 정보를 더한다.")

    json.dump(res, open(f"{OUT}/us_pre_model.json", "w"), ensure_ascii=False, indent=1)
    print(json.dumps(res, ensure_ascii=False, indent=1)[:5000])


if __name__ == "__main__":
    main()
