#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p69_track_b_leakage.py — 제69차 트랙B: 학습·검증 시점 누수 감사와 교정.

감사 축
  Q1) 과거 재생 결정시각(decision_ts) 당시 **사용 가능했던 라벨만** 학습에 쓰였는가.
      → 학습 라벨 종료(label_end = 다음가용봉 + 기간 - 1)가 시험 시작 이전인지.
  Q2) 검증(VAL)·보정(isotonic) 라벨이 시험 구간을 관통하지 않는가.
  Q3) 결정시각에 **존재했던 모델**만 쓰였는가(모델 정보시점 ≤ 결정시각).
  Q4) p68(무교정) vs p69(purge+embargo) 성능 차이를 동일 재생 행에서 정량 비교.

교정 정의(사전 고정)
  purge   : 학습·보정 행의 라벨 종료 ≤ 각 컷오프
  embargo : 컷오프 2시간(24봉) 전에 라벨이 끝난 행만 사용(경계 인접 자기상관 차단)
  fit     : p68 train 창 · 라벨 종료 ≤ calib시작 - embargo
  calib   : p68 val 창   · 라벨 종료 ≤ test시작 - embargo
  test    : p68 replay 창(동일)
"""
from __future__ import annotations

import argparse
import pickle
import sys
import time
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import p69_track_b_common as C   # noqa: E402
import p68_track_b_multimarket as M68   # noqa: E402

MM = C.MM69
HB = C.HB
TICK = C.TICK
HORIZ = C.HORIZ
EMB = 7200


def ds(mk):
    z = dict(np.load(MM / f"{mk}_dataset.npz", allow_pickle=False))
    z["nxt"] = np.load(MM / f"{mk}_nxt.npy")
    z["entry_ok"] = np.load(MM / f"{mk}_entry_ok.npy")
    return z


def day_idx(ts):
    return ((np.asarray(ts, np.int64) + 9 * 3600) // 86400)


def dnum(s):
    """날짜 → KST 기준 epoch 일수(1970-01-01=0)."""
    y, m, d = map(int, s.split("-"))
    import datetime as dt
    return dt.date(y, m, d).toordinal() - 719163


def label_end(mk, nxt, b0, hz):
    w = C.HB[hz]
    le_bin = np.asarray(nxt, np.int64) + w - 1
    ts = (le_bin + b0) * TICK + TICK
    ts[np.asarray(nxt) < 0] = -1
    return ts, le_bin


def masks(mk, z):
    b0 = int(z["b0"])
    bins = z["bin"]
    ts = (bins.astype(np.int64) + b0) * TICK + TICK
    P = C.PURGE[mk]
    d = day_idx(ts)
    fit_a, fit_b = dnum(P["fit"][0]), dnum(P["fit"][1])
    cal_a, cal_b = dnum(P["calib"][0]), dnum(P["calib"][1])
    test_start = C.ts_iso(P["test_start"])
    cal_start = cal_a * 86400 - 9 * 3600          # dnum(epoch 일수) → KST 00:00 epoch초
    return dict(ts=ts, b0=b0, fit=(d >= fit_a) & (d <= fit_b), calib=(d >= cal_a) & (d <= cal_b),
                cal_start=cal_start, test_start=test_start,
                fit_a=fit_a, fit_b=fit_b, cal_a=cal_a, cal_b=cal_b)


def audit(mk, z, verbose=True):
    M = masks(mk, z)
    L = z["L"]; nxt = z["nxt"]; eok = z["entry_ok"]
    out = {"market": mk, "test_start": C.kst(M["test_start"]),
           "fit": C.PURGE[mk]["fit"], "calib": C.PURGE[mk]["calib"], "embargo_s": EMB,
           "horizons": {}}
    p68meta_unit = C.jload(C.P68OUT / "mm" / f"{mk}_model_meta.json") or {}
    out["p68_model_trained_at"] = p68meta_unit.get("trained_at")
    for hz in HB:
        le, _ = label_end(mk, nxt, M["b0"], hz)
        ok = (nxt >= 0) & (eok > 0) & (L[:, C.LI[f"pend_{hz}"]] == 0) & \
             np.isfinite(L[:, C.LI[f"r_{hz}"]])
        tr = M["fit"] & ok
        va = M["calib"] & ok
        n_tr = int(tr.sum())
        leak_test = int((tr & (le > M["test_start"])).sum())
        leak_cal = int((tr & (le > M["cal_start"])).sum())
        va_leak = int((va & (le > M["test_start"])).sum())
        # p69 purge
        p_fit = tr & (le <= M["cal_start"] - EMB)
        p_cal = va & (le <= M["test_start"] - EMB)
        out["horizons"][hz] = {
            "p68": {"train_rows": n_tr, "train_label_after_test_start": leak_test,
                    "pct_train_leak_into_test": C.r_(100.0 * leak_test / max(n_tr, 1), 2),
                    "train_label_after_val_start": leak_cal,
                    "val_rows": int(va.sum()), "val_label_after_test_start": va_leak,
                    "max_train_label_end": C.kst(int(le[tr].max())) if n_tr else None,
                    "leak_into_test_hours": C.r_((float(le[tr].max()) - M["test_start"]) / 3600.0, 2)
                    if n_tr and leak_test else 0.0},
            "p69": {"fit_rows": int(p_fit.sum()), "calib_rows": int(p_cal.sum()),
                    "fit_label_after_test_start": int((p_fit & (le > M["test_start"])).sum()),
                    "calib_label_after_test_start": int((p_cal & (le > M["test_start"])).sum()),
                    "max_label_end_used": C.kst(int(le[p_fit | p_cal].max()))
                    if (p_fit | p_cal).any() else None,
                    "purge_cut_fit": C.kst(M["cal_start"] - EMB),
                    "purge_cut_calib": C.kst(M["test_start"] - EMB)},
        }
    # 모델 존재성(p68): 모델 학습시각 > 결정시각 인 재생 행 수
    q = M["test_start"]
    con = C.ro(C.LEDGER69)
    r = con.execute("select count(*), min(decision_ts), max(decision_ts) from predictions "
                    "where market=? and decision_ts>=?", (mk, q)).fetchone()
    tr_at = C.ts_iso(p68meta_unit["trained_at"]) if p68meta_unit.get("trained_at") else None
    out["model_existence_p68"] = {
        "replay_rows": r[0], "model_trained_at": p68meta_unit.get("trained_at"),
        "rows_with_decision_before_model_trained": r[0] if tr_at and tr_at > (r[1] or 0) else 0,
        "verdict": "모델이 결정시각 이후 학습됨(재생 전 구간)" if tr_at and tr_at > (r[1] or 0)
        else "OK"}
    con.close()
    if verbose:
        h2 = out["horizons"]["2h"]
        print(f"[{mk}] 2h train={h2['p68']['train_rows']} leak_into_test="
              f"{h2['p68']['train_label_after_test_start']} val_leak={h2['p68']['val_label_after_test_start']} "
              f"| 72h leak={out['horizons']['72h']['p68']['train_label_after_test_start']}"
              f"/{out['horizons']['72h']['p68']['train_rows']}", flush=True)
    return out


def train_variant(mk, variant, verbose=True):
    """variant: 'unpurged'(p68 프로토콜 재현) | 'purged'(p69 교정)."""
    import lightgbm as lgb
    from sklearn.isotonic import IsotonicRegression
    z = ds(mk)
    X = z["X"]; L = z["L"]; nxt = z["nxt"]; eok = z["entry_ok"]
    M = masks(mk, z)
    params = dict(n_estimators=60, learning_rate=0.06, num_leaves=15, min_child_samples=60,
                  subsample=0.8, subsample_freq=1, colsample_bytree=0.9, reg_lambda=1.0,
                  n_jobs=2, verbose=-1, random_state=69)
    models = {}
    metrics = {}
    cut = {}
    t0 = time.monotonic()
    rng = np.random.default_rng(69)
    for hz in HB:
        le, _ = label_end(mk, nxt, M["b0"], hz)
        ok = (nxt >= 0) & (eok > 0) & (L[:, C.LI[f"pend_{hz}"]] == 0) & \
             np.isfinite(L[:, C.LI[f"r_{hz}"]])
        if variant == "purged":
            fit = M["fit"] & ok & (le <= M["cal_start"] - EMB)
            cal = M["calib"] & ok & (le <= M["test_start"] - EMB)
        else:
            fit = M["fit"] & ok
            cal = M["calib"] & ok
        idx_fit = np.where(fit)[0]
        if idx_fit.size > 300_000:
            idx_fit = rng.choice(idx_fit, 300_000, replace=False)
        idx_cal = np.where(cal)[0]
        cut[hz] = {"fit_rows": int(fit.sum()), "calib_rows": int(cal.sum()),
                   "max_label_end": C.kst(int(le[fit | cal].max())) if (fit | cal).any() else None}
        for lv in (5, 10, 20):
            key = f"p{lv}_{hz}"
            y = L[idx_fit, C.LI[f"hit{lv}_{hz}"]]
            if y.size == 0 or np.nanmean(y) < 1e-4:
                models[key] = None
                continue
            m = lgb.LGBMClassifier(**params)
            m.fit(X[idx_fit], y)
            models[key] = m
            if idx_cal.size >= 200:
                pv = m.predict_proba(X[idx_cal])[:, 1]
                yv = L[idx_cal, C.LI[f"hit{lv}_{hz}"]]
                if 0 < yv.sum() < yv.size:
                    iso = IsotonicRegression(out_of_bounds="clip", y_min=0.0, y_max=1.0)
                    iso.fit(pv, yv)
                    models[key + "_iso"] = iso
                    metrics[key] = {"cal_n": int(idx_cal.size), "cal_base": C.r_(float(yv.mean())),
                                    "cal_auc": C.r_(C.auc(pv, yv)),
                                    "cal_brier": C.r_(float(np.mean((pv - yv) ** 2)), 6),
                                    "cal_mean_p": C.r_(float(pv.mean()))}
                else:
                    metrics[key] = {"cal_skipped": "single_class"}
        for tgt, lab in (("mfe", "mfe"), ("mae", "mae")):
            key = f"{tgt}_{hz}"
            y = L[idx_fit, C.LI[f"{lab}_{hz}"]]
            okk = np.isfinite(y)
            if okk.sum() < 500:
                models[key] = None
                continue
            m = lgb.LGBMRegressor(**params)
            m.fit(X[idx_fit][okk], y[okk])
            models[key] = m
        yt = L[idx_fit, C.LI["t5"]]
        okk = yt >= 0
        key = f"t5_{hz}"
        if okk.sum() >= 500:
            m = lgb.LGBMRegressor(**params)
            m.fit(X[idx_fit][okk], np.minimum(yt[okk], C.HB[hz]))
            models[key] = m
            metrics[key] = {"n_hit": int(okk.sum())}
        else:
            models[key] = None
        y3 = np.where(L[idx_fit, C.LI[f"tp_{hz}"]] > 0.5, 1,
                      np.where(L[idx_fit, C.LI[f"sl_{hz}"]] > 0.5, 2, 0)).astype(int)
        key = f"tpsl_{hz}"
        if np.bincount(y3, minlength=3).min() >= 50:
            m = lgb.LGBMClassifier(**params)
            m.fit(X[idx_fit], y3)
            models[key] = m
        else:
            models[key] = None
    # neither 기대수익(학습 평균)
    en = {}
    le_last, _ = label_end(mk, nxt, M["b0"], "24h")
    for hz in HB:
        le, _ = label_end(mk, nxt, M["b0"], hz)
        ok = (nxt >= 0) & (eok > 0) & (L[:, C.LI[f"pend_{hz}"]] == 0) & \
             np.isfinite(L[:, C.LI[f"r_{hz}"]])
        if variant == "purged":
            fit = M["fit"] & ok & (le <= M["cal_start"] - EMB)
        else:
            fit = M["fit"] & ok
        ne = fit & (L[:, C.LI[f"ne_{hz}"]] > 0.5)
        rr = L[:, C.LI[f"r_{hz}"]]
        okk = ne & np.isfinite(rr)
        en[hz] = C.r_(float(rr[okk].mean())) if okk.sum() > 20 else 0.0
    outdir = MM / f"models_{variant}"
    outdir.mkdir(parents=True, exist_ok=True)
    mp = outdir / f"{mk}.pkl"
    with open(mp, "wb") as f:
        pickle.dump({"models": models, "features": C.FEATS, "en": en, "market": mk}, f)
    mh = C.sha(mp)
    meta = {"market": mk, "variant": variant, "model_version": f"p69-mm-{mk.lower()}-{variant}-v1",
            "model_sha256": mh, "trained_at": C.now_kst(),
            "trained_at_ts": C.utcnow(),
            "label_cutoff_ts": C.ts_iso(cut["72h"]["max_label_end"]) if cut["72h"]["max_label_end"] else None,
            "purge": {"fit_cut": C.kst(M["cal_start"] - EMB), "calib_cut": C.kst(M["test_start"] - EMB),
                      "embargo_s": EMB, "test_start": C.kst(M["test_start"])},
            "rows": cut, "metrics": metrics, "en_neither_mean_pct": en,
            "elapsed_s": round(time.monotonic() - t0, 1),
            "feature_sha256": C.sha_obj(C.FEATS)}
    C.jsave(outdir / f"{mk}_meta.json", meta)
    if verbose:
        print(f"[{mk}/{variant}] trained {round(time.monotonic()-t0,1)}s sha={mh[:12]} "
              f"fit2h={cut['2h']['fit_rows']} fit72h={cut['72h']['fit_rows']}", flush=True)
    return meta


# ─────────────────────────────────────────────────────────── 평가
def load_model(path):
    with open(path, "rb") as f:
        return pickle.load(f)


def p5_of(mod, X, hz, lv=5):
    key = f"p{lv}_{hz}"
    m = mod["models"].get(key)
    if m is None:
        return np.full(X.shape[0], np.nan)
    raw = m.predict_proba(X)[:, 1]
    iso = mod["models"].get(key + "_iso")
    return iso.predict(raw) if iso is not None else raw


def metrics_for(p, y, r, cost, k):
    ok = np.isfinite(p) & np.isfinite(r)
    p, y, r = p[ok], y[ok], r[ok]
    n = p.size
    if n == 0:
        return {"n": 0}
    e, _ = C.ece(p, y)
    order = np.argsort(-p)
    kk = max(10, int(k))
    top = order[:min(kk, n)]
    net = r * 100.0 - cost
    return {"n": int(n), "base_hit5": C.r_(float(y.mean())), "mean_p5": C.r_(float(p.mean())),
            "auc": C.r_(C.auc(p, y)), "brier": C.r_(float(np.mean((p - y) ** 2)), 6),
            "ece": C.r_(e), "topk": int(min(kk, n)),
            "topk_precision": C.r_(float(y[top].mean())), "topk_net_pct": C.r_(float(net[top].mean())),
            "all_net_pct": C.r_(float(net.mean()))}


def evaluate(mk, verbose=True):
    z = ds(mk)
    X = z["X"]; L = z["L"]; syms = np.load(MM / f"{mk}_sym.npy"); bins = np.load(MM / f"{mk}_bin.npy")
    key = M68.row_index(syms, bins)
    M = masks(mk, z)
    con = C.ro(C.LEDGER69)
    rows = con.execute(
        "select p.symbol, p.last_bar_ts, p.decision_ts, p.receipt_proven from predictions p "
        "where p.market=? and p.record_type='HISTORICAL_REPLAY' and p.decision_ts>=?",
        (mk, M["test_start"])).fetchall()
    idx = []
    prov = []
    for sym, lb, dec, rp in rows:
        i = key(sym, int(lb) // TICK - M["b0"])
        if i is not None:
            idx.append(i)
            prov.append(rp)
    idx = np.array(idx, np.int64)
    proven = np.array(prov, np.int8)
    models = {"p68": load_model(C.P68OUT / "mm" / "models" / f"{mk}.pkl")}
    for v in ("unpurged", "purged"):
        p = MM / f"models_{v}" / f"{mk}.pkl"
        if p.exists():
            models[v] = load_model(p)
    Xr = X[idx]
    uni, st = np.unique(syms, return_index=True)
    en = np.append(st[1:], len(syms))
    bmap = {str(u): bins[a:b] for u, a, b in zip(uni, st, en)}
    cost = C.MARKETS[mk]["cost_bps"] / 100.0   # bps → %
    out = {"market": mk, "n_replay_rows": int(idx.size), "n_receipt_proven": int(proven.sum()),
           "by_horizon": {}}
    for hz in HB:
        ok = (z["nxt"][idx] >= 0) & (z["entry_ok"][idx] > 0) & \
             (L[idx, C.LI[f"pend_{hz}"]] == 0) & np.isfinite(L[idx, C.LI[f"r_{hz}"]])
        _, leb = label_end(mk, z["nxt"], M["b0"], hz)
        # 실제 봉이 라벨 종료에 있는 행만(전방채움 제외)
        real = np.zeros(idx.size, bool)
        for j, ii in enumerate(idx):
            if not ok[j]:
                continue
            arr = bmap.get(str(syms[ii]))
            k2 = int(np.searchsorted(arr, int(leb[ii])))
            real[j] = k2 < arr.size and int(arr[k2]) == int(leb[ii])
        sel = ok & real
        y = (L[idx, C.LI[f"hit5_{hz}"]] > 0.5).astype(int)
        r = L[idx, C.LI[f"r_{hz}"]]
        k = 0.01 * sel.sum()
        res = {}
        for name, mod in models.items():
            p = p5_of(mod, Xr, hz)
            res[name] = metrics_for(p[sel], y[sel], r[sel], cost, k)
            if proven.sum() >= 50:
                ps = sel & (proven > 0)
                res[name + "_receipt_proven"] = metrics_for(p[ps], y[ps], r[ps], cost, 0.01 * ps.sum())
        res["label_rows"] = {"all_replay": int(idx.size), "label_real": int(sel.sum()),
                             "excluded_ffill": int((ok & ~real).sum()),
                             "receipt_proven_label": int((sel & (proven > 0)).sum())}
        out["by_horizon"][hz] = res
        if verbose:
            a = res.get("p68", {}); b = res.get("purged", {}); c = res.get("unpurged", {})
            print(f"[{mk}/{hz}] n={sel.sum()} base={a.get('base_hit5')} "
                  f"AUC p68={a.get('auc')} unpurged={c.get('auc')} purged={b.get('auc')} "
                  f"topk_net p68={a.get('topk_net_pct')} purged={b.get('topk_net_pct')}", flush=True)
    con.close()
    return out


def ffill_gap_stats(mk):
    """NO_DATA(전방채움) 라벨의 실제 봉 공백(5분빈) 분포 — 결측 성격 규명."""
    z = ds(mk)
    syms = np.load(MM / f"{mk}_sym.npy"); bins = np.load(MM / f"{mk}_bin.npy")
    uni, st = np.unique(syms, return_index=True)
    ends = np.append(st[1:], len(syms))
    bmap = {str(u): bins[a:b] for u, a, b in zip(uni, st, ends)}
    key = M68.row_index(syms, bins)
    con = C.ro(C.LEDGER69)
    gaps = []
    for hz in HB:
        rows = con.execute(
            "select p.symbol, p.last_bar_ts, s.label_end_ts from prediction_status s "
            "join predictions p using(pred_id) where s.market=? and s.horizon=? "
            "and s.reason='NO_BAR_AT_LABEL_END_FORWARD_FILLED'", (mk, hz)).fetchall()
        b0 = int(z["b0"])
        for sym, lb, le_ts in rows:
            arr = bmap.get(str(sym))
            if arr is None:
                continue
            le_bin = (int(le_ts) - TICK) // TICK - b0
            j = int(np.searchsorted(arr, le_bin))
            if j > 0:
                gaps.append(int(le_bin - int(arr[j - 1])))
    con.close()
    g = np.array(gaps)
    return {"n": int(g.size),
            "gap_bins_p10": int(np.percentile(g, 10)) if g.size else None,
            "gap_bins_p50": int(np.percentile(g, 50)) if g.size else None,
            "gap_bins_p90": int(np.percentile(g, 90)) if g.size else None,
            "gap_le_2_bins_pct": C.r_(100.0 * float((g <= 2).mean()), 1) if g.size else None}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", required=True, choices=["audit", "train", "eval", "ffill", "all"])
    ap.add_argument("--market", default=None)
    a = ap.parse_args()
    mkts = [a.market] if a.market else list(C.MARKETS)
    res = C.jload(C.OUT69 / "leakage_audit.json") or {}
    if a.stage in ("audit", "all"):
        res["audit"] = {}
        res["audit"] = {mk: audit(mk, ds(mk)) for mk in mkts}
        res["generated_at"] = C.now_kst()
        C.jsave(C.OUT69 / "leakage_audit.json", res)
    if a.stage in ("train", "all"):
        res.setdefault("models", {})
        for mk in mkts:
            for v in ("unpurged", "purged"):
                res["models"].setdefault(mk, {})[v] = train_variant(mk, v)
        C.jsave(C.OUT69 / "leakage_audit.json", res)
    if a.stage in ("eval", "all"):
        res["performance"] = {mk: evaluate(mk) for mk in mkts}
        C.jsave(C.OUT69 / "leakage_audit.json", res)
    if a.stage in ("ffill", "all"):
        res["ffill_gap"] = {mk: ffill_gap_stats(mk) for mk in mkts}
        C.jsave(C.OUT69 / "leakage_audit.json", res)


if __name__ == "__main__":
    main()
