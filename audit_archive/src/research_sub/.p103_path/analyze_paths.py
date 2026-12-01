#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P103-1 — 진입 후 경로 3분류의 인과 구분자 탐색. READ-ONLY.

라벨(진입 후 120분 창의 실제 경로, 사후 — 학습/평가용으로만 사용):
  R 상승 후 반납 : mfe120 >= +2.0% 이고 120분 종가가 고점 상승분의 절반 미만 유지 (r120 < 0.5*mfe120)
  F 회복 실패    : R 이 아니고 mfe120 < +2.0% 이며 r120 <= -1.5%
  D 눌림 후 회복 : R·F 가 아니고 mae120 <= -1.0% 이며 r120 >= +0.5%
  N 중립         : 나머지
우선순위 R > F > D.

구분자는 체크포인트 k 시점까지의 실제 봉만 사용(그때 알 수 있는 값).
산출: research/.p103_path/disc.json
"""
from __future__ import annotations

import json
import os
import sys

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
SPLIT = 20744
KS = (15, 30, 45, 60, 90, 120)
CLS = ("R", "F", "D")
LBL = {"R": "상승 후 반납", "F": "회복 실패", "D": "눌림 후 회복", "N": "중립"}


def labels(z):
    r, mfe, mae = z["r_120"], z["mfe_120"], z["mae_120"]
    R = (mfe >= 2.0) & (r < 0.5 * mfe)
    F = (~R) & (mfe < 2.0) & (r <= -1.5)
    D = (~R) & (~F) & (mae <= -1.0) & (r >= 0.5)
    N = ~(R | F | D)
    return {"R": R, "F": F, "D": D, "N": N}


def auc(x, y):
    ok = np.isfinite(x)
    x = x[ok].astype(float)
    y = y[ok].astype(bool)
    n1, n0 = int(y.sum()), int((~y).sum())
    if n1 < 8 or n0 < 8:
        return None
    rk = np.argsort(np.argsort(x)) + 1.0
    return float((rk[y].sum() - n1 * (n1 + 1) / 2) / (n1 * n0))


def q(x, ps=(10, 25, 50, 75, 90)):
    v = x[np.isfinite(x)]
    if len(v) < 5:
        return None
    return [round(float(p), 2) for p in np.percentile(v, ps)]


def main():
    z = np.load(os.path.join(HERE, "paths_E1.npz"))
    day = z["day"]
    is_ = day < SPLIT
    L = labels(z)
    n = len(day)
    out = {"n": int(n), "n_is": int(is_.sum()), "n_oos": int((~is_).sum()),
           "split_day": SPLIT, "labels": {}, "auc": {}, "quant": {}, "thr": {}, "logit": {}}

    # ── 0. 경로 구성과 결과
    for c in ("R", "F", "D", "N"):
        m = L[c]
        out["labels"][c] = dict(
            name=LBL[c], n=int(m.sum()), share=round(float(m.mean()), 4),
            n_is=int((m & is_).sum()), n_oos=int((m & ~is_).sum()),
            h120=round(float(np.nanmean(z["h120"][m])), 3),
            h1440=round(float(np.nanmean(z["h1440"][m])), 3),
            win120=round(float((z["h120"][m] > 0).mean()), 3),
            mfe_med=round(float(np.nanmedian(z["mfe_120"][m])), 2),
            mae_med=round(float(np.nanmedian(z["mae_120"][m])), 2),
            peak_time_med=round(float(np.nanmedian(z["pk_t_120"][m])), 0) if c != "N" else None)

    # ── 1. 체크포인트별 단변량 AUC (IS / OOS)
    feats = []
    for k in KS:
        feats += [f"r_{k}", f"mfe_{k}", f"mae_{k}", f"pdr_{k}", f"posr_{k}", f"tabok_{k}",
                  f"vol15_{k}", f"tvx15_{k}"]
    feats += [f"mom15_{k}" for k in (30, 45, 60)]
    for c in CLS:
        y = L[c]
        out["auc"][c] = {}
        for f in feats:
            if f not in z:
                continue
            out["auc"][c][f] = dict(
                IS=auc(z[f][is_], y[is_]), OOS=auc(z[f][~is_], y[~is_]))
    # 진입 시점(정적) 특징
    for c in CLS:
        y = L[c]
        out["auc"][c + "_entry"] = {}
        for f in ("dist_hi1440", "r60", "r240", "r15", "vol60", "pos_day", "tv_accel",
                  "rng15", "up_ratio60", "nbar60", "rng_ratio", "ma_r240"):
            if f in z:
                out["auc"][c + "_entry"][f] = dict(IS=auc(z[f][is_], y[is_]), OOS=auc(z[f][~is_], y[~is_]))

    # ── 2. k=60 및 k=45 의 경로별 특징 분포(IS) — '어떤 값이 갈랐나'
    for k in (30, 45, 60):
        key = f"k{k}"
        out["quant"][key] = {}
        for c in ("R", "F", "D", "N"):
            m = L[c] & is_
            out["quant"][key][c] = {f: q(z[f][m]) for f in
                                    (f"r_{k}", f"mfe_{k}", f"mae_{k}", f"pdr_{k}", f"posr_{k}",
                                     f"mom15_{k}" if f"mom15_{k}" in z else f"r_{k}", f"vol15_{k}",
                                     f"tabok_{k}") if f in z}

    # ── 3. IS 에서 고른 임계값 → OOS 적용 (혼동·lift)
    def thr_scan(feature, c, direction):
        """IS 에서 F1 최대 임계값."""
        x = z[feature][is_]
        y = L[c][is_]
        ok = np.isfinite(x)
        x, y = x[ok], y[ok]
        if len(x) < 50 or y.sum() < 10:
            return None
        qs = np.unique(np.percentile(x, np.arange(5, 96, 2.5)))
        best = None
        for t in qs:
            p = x <= t if direction == "<" else x >= t
            tp = int((p & y).sum()); fp = int((p & ~y).sum()); fn = int((~p & y).sum())
            if tp + fp < 10:
                continue
            prec = tp / max(tp + fp, 1); rec = tp / max(tp + fn, 1)
            f1 = 2 * prec * rec / max(prec + rec, 1e-9)
            if best is None or f1 > best[0]:
                best = (f1, float(t), prec, rec)
        if best is None:
            return None
        t = best[1]
        res = dict(thr=t, is_f1=round(best[0], 3), is_prec=round(best[2], 3), is_rec=round(best[3], 3),
                   dir=direction)
        for tag, msk in (("IS", is_), ("OOS", ~is_)):
            x2 = z[feature][msk]; y2 = L[c][msk]
            ok2 = np.isfinite(x2); x2, y2 = x2[ok2], y2[ok2]
            p = x2 <= t if direction == "<" else x2 >= t
            tp = int((p & y2).sum()); fp = int((p & ~y2).sum()); fn = int((~p & y2).sum())
            res[tag] = dict(sel=int(p.sum()), share=round(float(p.mean()), 3),
                            prec=round(tp / max(tp + fp, 1), 3), rec=round(tp / max(tp + fn, 1), 3),
                            base=round(float(y2.mean()), 3))
        return res

    cand = [("r_60", "F", "<"), ("mfe_60", "R", ">"), ("r_45", "F", "<"), ("mfe_45", "R", ">"),
            ("posr_60", "D", ">"), ("mom15_60", "D", ">"), ("pdr_60", "D", ">"),
            ("r_30", "F", "<"), ("mfe_30", "R", ">"), ("posr_90", "D", ">"), ("r_90", "F", "<"),
            ("mfe_90", "R", ">"), ("posr_45", "D", ">"), ("vol15_60", "R", ">")]
    out["thr"] = {}
    for f, c, d in cand:
        t = thr_scan(f, c, d)
        if t:
            out["thr"][f"{c}:{f}{d}"] = t

    # ── 4. 다변량(로지스틱, IS 학습 → OOS)
    try:
        from sklearn.linear_model import LogisticRegression
        from sklearn.metrics import average_precision_score
        from sklearn.preprocessing import StandardScaler
        for k in (30, 45, 60):
            fs = [f"r_{k}", f"mfe_{k}", f"mae_{k}", f"pdr_{k}", f"posr_{k}", f"tabok_{k}",
                  f"vol15_{k}", f"mfe_{k}"] if k == 30 else [f"r_{k}", f"mfe_{k}", f"mae_{k}",
                                                             f"pdr_{k}", f"posr_{k}", f"tabok_{k}",
                                                             f"vol15_{k}", f"mom15_{k}"]
            fs = list(dict.fromkeys(fs))
            X = np.column_stack([z[f] for f in fs])
            for c in CLS:
                y = L[c].astype(int)
                ok = np.isfinite(X).all(1)
                tr = ok & is_; te = ok & ~is_
                if y[tr].sum() < 20:
                    continue
                sc = StandardScaler().fit(X[tr])
                lr = LogisticRegression(max_iter=2000, C=1.0).fit(sc.transform(X[tr]), y[tr])
                p = lr.predict_proba(sc.transform(X[te]))[:, 1]
                pt = lr.predict_proba(sc.transform(X[tr]))[:, 1]
                key = f"{c}_k{k}"
                out["logit"][key] = dict(
                    feats=fs,
                    IS_auc=round(float(auc(pt, y[tr])), 3) if auc(pt, y[tr]) else None,
                    OOS_auc=round(float(auc(p, y[te])), 3) if auc(p, y[te]) else None,
                    IS_ap=round(float(average_precision_score(y[tr], pt)), 3),
                    OOS_ap=round(float(average_precision_score(y[te], p)), 3),
                    OOS_base=round(float(y[te].mean()), 3),
                    coef={f: round(float(cf), 3) for f, cf in zip(fs, lr.coef_[0])})
    except Exception as e:  # noqa: BLE001
        out["logit"]["error"] = str(e)

    json.dump(out, open(os.path.join(HERE, "disc.json"), "w"), ensure_ascii=False, indent=1)
    # 요약 출력
    print("labels:", {c: (out["labels"][c]["n"], out["labels"][c]["h120"], out["labels"][c]["h1440"])
                      for c in ("R", "F", "D", "N")})
    for c in CLS:
        top = sorted(((v["IS"] or 0, k) for k, v in out["auc"][c].items()), reverse=True)[:5]
        print(c, "best IS AUC:", [(k, round(a, 3)) for a, k in top])
    print("logit:", json.dumps(out["logit"], ensure_ascii=False)[:1200])


if __name__ == "__main__":
    main()
