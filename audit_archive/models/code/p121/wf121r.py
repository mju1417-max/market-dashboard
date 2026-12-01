#!/usr/bin/env python3
"""P121 부가 실험 — 최근 250거래일 롤링 학습창 WF.

확장창(전체 이력) 학습은 2026년 들어 신호가 죽은 구간에서도 과거를 계속 붙들고 있다.
롤링창으로 바꾸면 적응이 빨라지는지 같은 규격으로 확인한다(설계·블록·엠바고 동일).
"""
import json
import os
import sys
import time

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research/.p121")
import lib121 as Q  # noqa: E402
import lib120 as P  # noqa: E402
from wf121 import HEADS, MAXTRAIN, CHUNK, MIN_TRAIN, make_blocks, standardize_fit, transform  # noqa: E402

from sklearn.ensemble import HistGradientBoostingClassifier, HistGradientBoostingRegressor  # noqa: E402
from sklearn.neural_network import MLPClassifier, MLPRegressor  # noqa: E402


def build(name):
    kind = HEADS[name][0]
    if kind == "clf":
        if name.startswith("hgb"):
            return HistGradientBoostingClassifier(max_iter=250, learning_rate=0.06, max_leaf_nodes=31,
                                                  min_samples_leaf=100, l2_regularization=1.0,
                                                  early_stopping=True, validation_fraction=0.1,
                                                  n_iter_no_change=20, random_state=7)
        return MLPClassifier(hidden_layer_sizes=(64, 32), alpha=1e-3, batch_size=2048,
                             learning_rate_init=1e-3, max_iter=30, early_stopping=True,
                             n_iter_no_change=5, validation_fraction=0.12, random_state=7)
    if kind == "reg":
        return MLPRegressor(hidden_layer_sizes=(64, 32), alpha=1e-3, batch_size=2048,
                            learning_rate_init=1e-3, max_iter=30, early_stopping=True,
                            n_iter_no_change=5, validation_fraction=0.12, random_state=7)
    return HistGradientBoostingRegressor(max_iter=250, learning_rate=0.06, max_leaf_nodes=31,
                                         min_samples_leaf=100, l2_regularization=1.0,
                                         early_stopping=True, validation_fraction=0.1,
                                         n_iter_no_change=20, random_state=7)

WINDOW_DAYS = 365
ROLL_HEADS = {"hgb45": HEADS["hgb45"], "hgb72_5": HEADS["hgb72_5"],
              "hgb48_10": HEADS["hgb48_10"], "alpha4810": HEADS["alpha4810"]}


def main(only=None):
    t0 = time.time()
    ctx = Q.prep()
    d = ctx["d"]
    F, base, day = d["F"], ctx["base"], ctx["day"]
    labels = {}
    for (H, TP) in sorted(set(v[1] for v in ROLL_HEADS.values())):
        pay, hit, ok, mfe, term = P.payoff("hourly", d, H, TP)
        keep = base & ok
        alpha = P.demean_by_day(pay, keep, day)
        labels[(H, TP)] = dict(pay=pay, hit=hit, ok=ok, keep=keep, alpha=alpha,
                               sd_reg=float(np.nanstd(pay[keep])) or 1.0,
                               sd_alpha=float(np.nanstd(alpha[keep])) or 1.0)
    ud = np.unique(day)
    blocks, split_day = make_blocks(ud)
    names = list(ROLL_HEADS)
    scores = {m: np.full(len(F), np.nan, np.float32) for m in names}
    bmeta = []
    part_npz = Q.BASE + "wfpart_r.npz"
    part_json = Q.BASE + "wfpart_r.json"
    done = set()
    if os.path.exists(part_npz) and os.path.exists(part_json):
        z = np.load(part_npz)
        for m in names:
            if m in z.files:
                scores[m] = z[m]
        bmeta = json.load(open(part_json))["blocks"]
        done = {b["bi"] for b in bmeta}
        print(f"  resume {len(done)}", flush=True)

    for bi, b in enumerate(blocks):
        if bi in done or (only and bi not in only):
            continue
        start = b["start"]
        lo = start - 3 - WINDOW_DAYS
        tr_rows = np.flatnonzero(base & (day < start - 3) & (day >= lo))
        blk_rows = np.flatnonzero(base & (day >= start) & (day < b["end"]))
        if len(tr_rows) < MIN_TRAIN or len(blk_rows) == 0:
            bmeta.append(dict(bi=bi, **b, train_rows=int(len(tr_rows)), block_rows=int(len(blk_rows)),
                              skipped=True))
            print(f"  block {bi} skip train={len(tr_rows)}", flush=True)
            continue
        rng = np.random.default_rng(7 + bi)
        tr_all = tr_rows
        if len(tr_all) > MAXTRAIN:
            tr_all = tr_all[rng.permutation(len(tr_all))[:MAXTRAIN]]
        med, iqr = standardize_fit(F, tr_all)
        X = transform(F, med, iqr)
        for name in names:
            kind, (H, TP) = ROLL_HEADS[name]
            lab = labels[(H, TP)]
            s_reg = lab["sd_reg"] if kind == "reg" else lab["sd_alpha"]
            tr_h = np.flatnonzero(lab["keep"] & (day < start - 3) & (day >= lo))
            if len(tr_h) > MAXTRAIN:
                tr_h = tr_h[rng.permutation(len(tr_h))[:MAXTRAIN]]
            Xt = X[tr_h]
            y = lab["hit"][tr_h].astype(np.int8) if kind == "clf" else lab["alpha"][tr_h] / s_reg
            mdl = build(name)
            mdl.fit(Xt, y)
            for a in range(0, len(blk_rows), CHUNK):
                bb = min(a + CHUNK, len(blk_rows))
                rows = blk_rows[a:bb]
                pr = mdl.predict_proba(X[rows])[:, 1] if kind == "clf" else mdl.predict(X[rows]) * s_reg
                scores[name][rows] = pr
            del mdl, Xt
        bmeta.append(dict(bi=bi, **b, train_rows=int(len(tr_all)), block_rows=int(len(blk_rows)),
                          skipped=False))
        print(f"  block {bi} {b['tag']}{b['k']} train {len(tr_all):,} {round(time.time() - t0, 1)}s",
              flush=True)
        del X
        np.savez(part_npz, **scores)
        json.dump(dict(blocks=bmeta), open(part_json, "w"), ensure_ascii=False)

    if not set(range(len(blocks))) <= {b["bi"] for b in bmeta}:
        print("partial — rerun", flush=True)
        return
    np.savez_compressed(Q.BASE + "wf121r_US.npz", **scores)
    json.dump(dict(models=names, window_days=WINDOW_DAYS, blocks=bmeta, split_day=split_day),
              open(Q.BASE + "wf121r_US.json", "w"), ensure_ascii=False, indent=1)
    for p in (part_npz, part_json):
        if os.path.exists(p):
            os.remove(p)
    print(f"[wf121r] {round(time.time() - t0, 1)}s", flush=True)


if __name__ == "__main__":
    only = None
    if len(sys.argv) > 1 and sys.argv[1].startswith("blocks="):
        a, b = sys.argv[1].split("=")[1].split("-")
        only = set(range(int(a), int(b) + 1))
    main(only)
