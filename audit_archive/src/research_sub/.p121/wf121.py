#!/usr/bin/env python3
"""P121 1단계 — US 1h Walk-Forward 점수(설계-정합 라벨 머리 추가 학습).

P120 wf.py 와 동일한 블록·엠바고·스케일러·학습표본 규칙을 쓰되,
라벨을 청산 설계별로 바꾼 머리를 더 학습한다.
  hgb45/hgb72_5/hgb48_10 : 분류(목표 도달) — HGB
  mlp45                  : 분류(48h·TP5) — MLP
  reg45 / alpha45        : 회귀(48h·TP5 손익 / 당일중립) — MLP
  alpha4810              : 회귀(48h·TP10 당일중립) — HGB
결과: wf121_US.npz (모델별 전역 점수), wf121_US.json (블록·라벨 메타)
"""
import json
import os
import sys
import time

import numpy as np

sys.path.insert(0, "<WORKSPACE>/research/.p121")
import lib121 as Q  # noqa: E402
import lib120 as P  # noqa: E402

MAXTRAIN = 250_000
CHUNK = 200_000
MIN_TRAIN = 20_000
NDEV, NOOS = 4, 4

HEADS = {
    # name: (kind, label(H,TP))
    "hgb45": ("clf", (48, 0.05)),
    "hgb72_5": ("clf", (72, 0.05)),
    "hgb48_10": ("clf", (48, 0.10)),
    "mlp45": ("clf", (48, 0.05)),
    "reg45": ("reg", (48, 0.05)),
    "alpha45": ("alpha", (48, 0.05)),
    "alpha4810": ("alpha", (48, 0.10)),
}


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


def make_blocks(ud, frac=0.65, n_dev=NDEV, n_oos=NOOS):
    split = int(len(ud) * frac)
    out = []
    for part, nd, tag in ((ud[:split], n_dev, "dev"), (ud[split:], n_oos, "oos")):
        n = len(part)
        for k in range(nd):
            a = part[min(int(n * k / nd), n - 1)]
            b = part[min(int(n * (k + 1) / nd), n - 1)]
            out.append(dict(tag=tag, k=k, start=int(a), end=int(b) + 1))
    return out, int(ud[split])


def main(only=None):
    t0 = time.time()
    ctx = Q.prep()
    d = ctx["d"]
    F = d["F"]
    base = ctx["base"]
    day = ctx["day"]
    labels = {}
    for (H, TP) in sorted(set(v[1] for v in HEADS.values())):
        pay, hit, ok, mfe, term = P.payoff("hourly", d, H, TP)
        keep = base & ok
        alpha = P.demean_by_day(pay, keep, day)
        labels[(H, TP)] = dict(pay=pay, hit=hit, ok=ok, keep=keep, alpha=alpha,
                               sd_reg=float(np.nanstd(pay[keep])) or 1.0,
                               sd_alpha=float(np.nanstd(alpha[keep])) or 1.0)

    ud = np.unique(day)
    blocks, split_day = make_blocks(ud)
    n = len(F)
    names = list(HEADS)
    scores = {m: np.full(n, np.nan, np.float32) for m in names}
    bmeta = []

    from sklearn.ensemble import HistGradientBoostingClassifier, HistGradientBoostingRegressor
    from sklearn.neural_network import MLPClassifier, MLPRegressor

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

    part_npz = Q.BASE + "wfpart_US.npz"
    part_json = Q.BASE + "wfpart_US.json"
    done = set()
    if os.path.exists(part_npz) and os.path.exists(part_json):
        z = np.load(part_npz)
        for m in names:
            if m in z.files:
                scores[m] = z[m]
        st = json.load(open(part_json))
        bmeta = st["blocks"]
        done = {b["bi"] for b in bmeta}
        print(f"  resume: {len(done)} blocks", flush=True)

    for bi, b in enumerate(blocks):
        if bi in done or (only and bi not in only):
            continue
        start = b["start"]
        tr_mask = base & (day < start - 3)
        tr_rows = np.flatnonzero(tr_mask)
        blk_rows = np.flatnonzero(base & (day >= start) & (day < b["end"]))
        if len(tr_rows) < MIN_TRAIN or len(blk_rows) == 0:
            bmeta.append(dict(bi=bi, **b, train_rows=int(len(tr_rows)), block_rows=int(len(blk_rows)),
                              skipped=True))
            print(f"  block {bi} {b['tag']}{b['k']} skip train={len(tr_rows)}", flush=True)
            continue
        rng = np.random.default_rng(7 + bi)
        tr_all = tr_rows
        if len(tr_all) > MAXTRAIN:
            tr_all = tr_all[rng.permutation(len(tr_all))[:MAXTRAIN]]
        med, iqr = standardize_fit(F, tr_all)
        X = transform(F, med, iqr)
        for name in names:
            kind, (H, TP) = HEADS[name]
            lab = labels[(H, TP)]
            s_reg = lab["sd_reg"] if kind == "reg" else lab["sd_alpha"]
            tr_h = np.flatnonzero(lab["keep"] & (day < start - 3))
            if len(tr_h) > MAXTRAIN:
                tr_h = tr_h[rng.permutation(len(tr_h))[:MAXTRAIN]]
            Xt = X[tr_h]
            y = lab["hit"][tr_h].astype(np.int8) if kind == "clf" else (
                lab["pay"][tr_h] / s_reg if kind == "reg" else lab["alpha"][tr_h] / s_reg)
            mdl = build(name)
            mdl.fit(Xt, y)
            for a in range(0, len(blk_rows), CHUNK):
                bb = min(a + CHUNK, len(blk_rows))
                rows = blk_rows[a:bb]
                pr = mdl.predict_proba(X[rows])[:, 1] if kind == "clf" else mdl.predict(X[rows]) * s_reg
                scores[name][rows] = pr
            del mdl, Xt
            print(f"    head {name} rows {len(tr_h):,} {round(time.time() - t0, 1)}s", flush=True)
        bmeta.append(dict(bi=bi, **b, train_rows=int(len(tr_rows)), block_rows=int(len(blk_rows)),
                          skipped=False))
        print(f"  block {bi} {b['tag']}{b['k']} train {len(tr_all):,} blk {len(blk_rows):,} "
              f"{round(time.time() - t0, 1)}s", flush=True)
        del X
        np.savez(part_npz, **scores)
        json.dump(dict(blocks=bmeta), open(part_json, "w"), ensure_ascii=False)

    if not set(range(len(blocks))) <= {b["bi"] for b in bmeta}:
        print("partial — rerun to finish", flush=True)
        return
    np.savez_compressed(Q.BASE + "wf121_US.npz", **scores)
    br_pay, br_hit, br_ok, _, _ = P.payoff("hourly", d, 72, 0.10)
    meta = dict(market="US", dataset="hourly", models=names, heads={k: list(v) for k, v in HEADS.items()},
                split_day=split_day, embargo_days=3, blocks=bmeta,
                base_rate_oos=float(br_hit[base & br_ok & (day >= split_day)].mean()),
                base_rate_dev=float(br_hit[base & br_ok & (day < split_day)].mean()),
                seconds=round(time.time() - t0, 1))
    json.dump(meta, open(Q.BASE + "wf121_US.json", "w"), ensure_ascii=False, indent=1)
    for p in (part_npz, part_json):
        if os.path.exists(p):
            os.remove(p)
    print(f"[wf121 US] done {meta['seconds']}s", flush=True)


if __name__ == "__main__":
    only = None
    if len(sys.argv) > 1 and sys.argv[1].startswith("blocks="):
        a, b = sys.argv[1].split("=")[1].split("-")
        only = set(range(int(a), int(b) + 1))
    main(only=only)
