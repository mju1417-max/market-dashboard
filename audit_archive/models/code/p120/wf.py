#!/usr/bin/env python3
"""P120 2단계 — 시간순 Walk-Forward 점수 산출.

개발(전반 65%)·OOS(후반 35%)를 각각 4블록으로 나누고, 각 블록은 **그 블록 시작 이전 데이터로만**
학습한 모델이 채점한다(엠바고: 일봉 15일·1h 3일). 스케일러·상위 p% 임계값도 블록 학습창에서만 적합.
즉 모든 점수는 그 시점까지의 정보만 쓴 진짜 전진 예측이다.
"""
import json
import os
import sys
import time
import warnings

import numpy as np

warnings.filterwarnings("ignore")

import lib120 as P

MAXTRAIN = 250_000
CHUNK = 200_000
MIN_TRAIN = 20_000
NDEV, NOOS = 4, 4


def standardize_fit(F, rows):
    sub = F[rows]
    med = np.nanmedian(sub, axis=0)
    iqr = np.nanpercentile(sub, 75, axis=0) - np.nanpercentile(sub, 25, axis=0)
    iqr = np.where(np.isfinite(iqr) & (iqr > 1e-9), iqr, 1.0)
    med = np.where(np.isfinite(med), med, 0.0)
    return med.astype(np.float32), iqr.astype(np.float32)


def transform(F, med, iqr):
    n = len(F)
    X = np.empty((n, F.shape[1]), np.float32)
    for a in range(0, n, CHUNK):
        b = min(a + CHUNK, n)
        x = (F[a:b].astype(np.float32) - med) / iqr
        x = np.nan_to_num(x, nan=0.0, posinf=8.0, neginf=-8.0)
        np.clip(x, -8.0, 8.0, out=x)
        X[a:b] = x
    return X


def score_rows(model, X, rows, positive=True):
    out = np.empty(len(rows), np.float32)
    for a in range(0, len(rows), CHUNK):
        b = min(a + CHUNK, len(rows))
        xb = X[rows[a:b]]
        out[a:b] = model.predict_proba(xb)[:, 1] if positive else model.predict(xb)
    return out


def make_blocks(ud, frac=0.65, n_dev=NDEV, n_oos=NOOS):
    split = int(len(ud) * frac)
    dev_days, oos_days = ud[:split], ud[split:]
    out = []
    for part, nd, tag in ((dev_days, n_dev, "dev"), (oos_days, n_oos, "oos")):
        n = len(part)
        for k in range(nd):
            a = part[min(int(n * k / nd), n - 1)]
            b = part[min(int(n * (k + 1) / nd), n - 1)]
            out.append(dict(tag=tag, k=k, start=int(a), end=int(b) + 1))
    return out, int(ud[split])


def main(mk, ds, only=None):
    t0 = time.time()
    d = P.load_daily(mk) if ds == "daily" else P.load_hourly(mk)
    F = d["F"]
    day = d["day"] if ds == "daily" else (d["ts"] // 86400).astype(np.int32)
    base = np.isfinite(F).sum(axis=1) >= int(0.6 * F.shape[1])
    H, TP = P.LABEL[ds]
    pay, hit, ok, mfe, term = P.payoff(ds, d, H, TP)
    keep = base & ok
    alpha = P.demean_by_day(pay, keep, day)
    embargo = 15 if ds == "daily" else 3

    ud = np.unique(day)
    blocks, split_day = make_blocks(ud)
    n = len(F)
    models = ["mlp_clf", "mlp_reg", "mlp_alpha", "hgb_clf", "hgb_alpha"]
    scores = {m: np.full(n, np.nan, np.float32) for m in models}
    thr = {m: [] for m in models}
    bmeta = []

    from sklearn.ensemble import HistGradientBoostingClassifier, HistGradientBoostingRegressor
    from sklearn.neural_network import MLPClassifier, MLPRegressor

    def new_models():
        return dict(
            mlp_clf=MLPClassifier(hidden_layer_sizes=(64, 32), alpha=1e-3, batch_size=2048,
                                  learning_rate_init=1e-3, max_iter=30, early_stopping=True,
                                  n_iter_no_change=5, validation_fraction=0.12, random_state=7),
            mlp_reg=MLPRegressor(hidden_layer_sizes=(64, 32), alpha=1e-3, batch_size=2048,
                                 learning_rate_init=1e-3, max_iter=30, early_stopping=True,
                                 n_iter_no_change=5, validation_fraction=0.12, random_state=7),
            mlp_alpha=MLPRegressor(hidden_layer_sizes=(64, 32), alpha=1e-3, batch_size=2048,
                                   learning_rate_init=1e-3, max_iter=30, early_stopping=True,
                                   n_iter_no_change=5, validation_fraction=0.12, random_state=7),
            hgb_clf=HistGradientBoostingClassifier(max_iter=250, learning_rate=0.06, max_leaf_nodes=31,
                                                   min_samples_leaf=100, l2_regularization=1.0,
                                                   early_stopping=True, validation_fraction=0.1,
                                                   n_iter_no_change=20, random_state=7),
            hgb_alpha=HistGradientBoostingRegressor(max_iter=250, learning_rate=0.06, max_leaf_nodes=31,
                                                    min_samples_leaf=100, l2_regularization=1.0,
                                                    early_stopping=True, validation_fraction=0.1,
                                                    n_iter_no_change=20, random_state=7),
        )

    part_npz = P.BASE + f"wfpart_{ds}_{mk}.npz"
    part_json = P.BASE + f"wfpart_{ds}_{mk}.json"
    done = set()
    if os.path.exists(part_npz) and os.path.exists(part_json):
        z = np.load(part_npz)
        for m in models:
            scores[m] = z[m]
        st = json.load(open(part_json))
        thr, bmeta = st["thr"], st["blocks"]
        done = {b["bi"] for b in bmeta}
        print(f"  resume: {len(done)} blocks done", flush=True)

    for bi, b in enumerate(blocks):
        if bi in done:
            continue
        if only and bi not in only:
            continue
        start = b["start"]
        tr_mask = keep & (day < start - embargo)
        tr_rows = np.flatnonzero(tr_mask)
        blk_rows = np.flatnonzero(keep & (day >= start) & (day < b["end"]))
        if len(tr_rows) < MIN_TRAIN or len(blk_rows) == 0:
            bmeta.append(dict(bi=bi, **b, train_rows=int(len(tr_rows)), block_rows=int(len(blk_rows)),
                              skipped=True))
            print(f"  block {bi} {b['tag']}{b['k']} skip train={len(tr_rows)} blk={len(blk_rows)}",
                  flush=True)
            continue
        rng = np.random.default_rng(7 + bi)
        if len(tr_rows) > MAXTRAIN:
            tr_rows = tr_rows[rng.permutation(len(tr_rows))[:MAXTRAIN]]
        med, iqr = standardize_fit(F, tr_rows)
        X = transform(F, med, iqr)
        Xt = X[tr_rows]
        y_clf = hit[tr_rows].astype(np.int8)
        y_reg = pay[tr_rows]
        y_alpha = alpha[tr_rows]
        s_reg = float(np.nanstd(y_reg)) or 1.0
        s_alpha = float(np.nanstd(y_alpha)) or 1.0
        mdl = new_models()
        mdl["mlp_clf"].fit(Xt, y_clf)
        mdl["mlp_reg"].fit(Xt, y_reg / s_reg)
        mdl["mlp_alpha"].fit(Xt, y_alpha / s_alpha)
        mdl["hgb_clf"].fit(Xt, y_clf)
        mdl["hgb_alpha"].fit(Xt, y_alpha)
        for m in models:
            st = score_rows(mdl[m], X, tr_rows, positive=m.endswith("clf"))
            sb = score_rows(mdl[m], X, blk_rows, positive=m.endswith("clf"))
            if m == "mlp_reg":
                sb = sb * s_reg
                st = st * s_reg
            if m == "mlp_alpha":
                sb = sb * s_alpha
                st = st * s_alpha
            scores[m][blk_rows] = sb
            thr[m].append(dict(block=bi, q={str(p): float(np.percentile(st, 100 - p))
                                            for p in (1, 2, 5, 10, 20)}))
        bmeta.append(dict(bi=bi, **b, train_rows=int(len(tr_rows)), block_rows=int(len(blk_rows)),
                          skipped=False))
        print(f"  block {bi} {b['tag']}{b['k']} {int(start)}~{int(b['end'])} "
              f"train {len(tr_rows):,} blk {len(blk_rows):,} {round(time.time() - t0, 1)}s",
              flush=True)
        del X, Xt
        np.savez(part_npz, **scores)
        json.dump(dict(thr=thr, blocks=bmeta), open(part_json, "w"), ensure_ascii=False)

    done = {b["bi"] for b in bmeta}
    want = set(range(len(blocks))) if not only else (done | set(only))
    if not want >= set(range(len(blocks))):
        print(f"  partial {ds} {mk}: done {sorted(done)} / {len(blocks)}", flush=True)
        return
    np.savez_compressed(P.BASE + f"wf_{ds}_{mk}.npz", **scores)
    meta = dict(market=mk, dataset=ds, label=dict(H=H, TP=TP), split_day=split_day,
                embargo_days=embargo, models=models, blocks=bmeta, thr=thr,
                base_rate_dev=float(hit[keep & (day < split_day)].mean()),
                base_rate_oos=float(hit[keep & (day >= split_day)].mean()),
                seconds=round(time.time() - t0, 1))
    json.dump(meta, open(P.BASE + f"wf_{ds}_{mk}.json", "w"), ensure_ascii=False, indent=1)
    for p in (part_npz, part_json):
        if os.path.exists(p):
            os.remove(p)
    print(f"[wf {ds} {mk}] done {meta['seconds']}s", flush=True)


if __name__ == "__main__":
    args = sys.argv[1:]
    only = None
    if args and args[0].startswith("blocks="):
        a, b = args[0].split("=")[1].split("-")
        only = list(range(int(a), int(b) + 1))
        args = args[1:]
    for arg in (args or ["daily:KR", "daily:US", "daily:UP",
                         "hourly:KR", "hourly:US", "hourly:UP"]):
        ds, mk = arg.split(":")
        main(mk, ds, only=only)
