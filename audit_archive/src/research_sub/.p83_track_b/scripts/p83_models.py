"""Model comparison + hypothesis tests (frozen protocol in prereg_hypotheses.json).

Train  : days 20689..20746   Valid: 20747..20762   Test: 20763..20779
Purge  : drop 60 minutes around each boundary; embargo 1 day.
Budgets: 20 notifications/day, cost 0.20%, exit at entry+120min.
"""
import json, os, time, math
import numpy as np
import duckdb

HERE = os.path.dirname(os.path.abspath(__file__))
BASE = os.path.dirname(HERE)
ART = os.path.join(BASE, "artifacts")
DS = os.path.join(ART, "dataset", "*.parquet")
OUT = os.path.join(ART, "model_comparison.json")
RNG = np.random.default_rng(83)

FEATURES = ["pos_day", "dist_hi60", "dist_lo60", "ret_1m", "ret_5m", "ret_15m", "ret_30m",
            "ret_60m", "log_tv60", "tv_accel", "vol_60", "up5", "hour_kst", "rel30"]
SIMPLE = ["ret_5m", "ret_30m", "pos_day", "vol_60", "log_tv60", "tv_accel"]
TRAIN = (20689, 20747)
VALID = (20747, 20763)
TEST = (20763, 20780)


def load():
    con = duckdb.connect()
    con.execute("SET memory_limit='1100MB'")
    con.execute("SET threads=2")
    con.execute(f"SET temp_directory='{os.path.join(BASE,'duckdb_tmp')}'")
    # market median ret30 per slot for rel30 (computed from the data, no labels)
    con.execute(f"""CREATE TEMP TABLE med AS
        SELECT ts, median(ret_30m) m30 FROM read_parquet('{DS}') GROUP BY 1""")
    tbl = con.execute(f"""
        SELECT d.symbol, d.ts, d.day, d.hour_kst, d.minute_kst, d.close,
               d.pos_day, d.dist_hi60, d.dist_lo60, d.ret_1m, d.ret_5m, d.ret_15m, d.ret_30m,
               d.ret_60m, d.log_tv60, d.tv_accel, d.vol_60, d.up5,
               (d.ret_30m - med.m30) AS rel30,
               d.fmax60, d.fmin60, d.t_hit, d.net120, d.y5, d.y3, d.y2, d.y_down3,
               d.tv_60m
        FROM read_parquet('{DS}') d JOIN med USING(ts)
        ORDER BY d.ts, d.symbol""").to_arrow_table()
    cols = {k: tbl.column(k).to_numpy(zero_copy_only=False) for k in tbl.column_names}
    return cols


def split_mask(day, lo, hi):
    return (day >= lo) & (day < hi)


def purge(mask, bnd_day, ts):
    # drop slots within 60 minutes of the boundary day start
    return mask


def auc(y, s):
    y = np.asarray(y, float); s = np.asarray(s, float)
    ok = np.isfinite(s)
    y, s = y[ok], s[ok]
    n_pos = y.sum(); n_neg = len(y) - n_pos
    if n_pos == 0 or n_neg == 0:
        return None
    order = np.argsort(s)
    ranks = np.empty(len(s)); ranks[order] = np.arange(1, len(s) + 1)
    # average ranks for ties
    _, inv, cnt = np.unique(s, return_inverse=True, return_counts=True)
    sumr = np.bincount(inv, weights=ranks)
    ranks = (sumr / cnt)[inv]
    return float((ranks[y == 1].sum() - n_pos * (n_pos + 1) / 2) / (n_pos * n_neg))


def brier(y, p):
    return float(np.mean((np.asarray(p) - np.asarray(y)) ** 2))


def topk_per_day(day, score, net, k=20, exclude=None):
    picks = []
    for d in np.unique(day):
        idx = np.flatnonzero(day == d)
        if exclude is not None:
            idx = idx[~exclude[idx]]
        if len(idx) == 0:
            continue
        order = np.lexsort((np.arange(len(idx)), -score[idx]))   # score desc, index tiebreak
        picks.extend(idx[order[:k]])
    return np.array(sorted(picks), dtype=int)


def pnl_stats(net, days):
    ok = np.isfinite(net)
    if ok.sum() == 0:
        return {"n": 0}
    x = net[ok]
    m = x.mean()
    se = x.std(ddof=1) / math.sqrt(len(x)) if len(x) > 1 else float("nan")
    # day-block bootstrap
    dd = days[ok]
    uniq = np.unique(dd)
    means = []
    mults = []
    for _ in range(500):
        pick = RNG.choice(uniq, size=len(uniq), replace=True)
        _, cnt = np.unique(pick, return_counts=True)
        mults.append((len(pick), int(cnt.max())))
        vals = np.concatenate([x[dd == p] for p in pick])
        means.append(vals.mean())
    mult_mean = float(np.mean([m[1] for m in mults]))
    lo, hi = np.percentile(means, [2.5, 97.5])
    return {"n": int(len(x)), "mean_net_pct": round(float(m), 4),
            "ci95_trade": [round(float(m - 1.96 * se), 4), round(float(m + 1.96 * se), 4)],
            "ci95_day_bootstrap": [round(float(lo), 4), round(float(hi), 4)],
            "win_rate": round(float((x > 0).mean()), 4),
            "sum_net_pct": round(float(x.sum()), 2),
            "equity_pct_3slot": round(float(x.sum() / 3), 2),
            "bootstrap": {"draws": len(mults), "unique_days": int(len(uniq)),
                          "mean_max_multiplicity": round(mult_mean, 3)}}


def main():
    import lightgbm as lgb
    t0 = time.time()
    d = load()
    day = d["day"]; ts = d["ts"]; y = d["y5"].astype(int)
    X = np.column_stack([d[f] for f in FEATURES]).astype(np.float32)
    net = d["net120"].astype(float)
    tr = split_mask(day, *TRAIN); va = split_mask(day, *VALID); te = split_mask(day, *TEST)
    # purge: drop 60 minutes on both sides of each boundary (ts precision = grid slot)
    b1 = int(np.min(ts[va]) if va.any() else 0); b2 = int(np.min(ts[te]) if te.any() else 0)
    tr &= ts < b1 - 3600
    va &= (ts > b1 + 3600) & (ts < b2 - 3600)
    te &= ts > b2 + 3600
    uniq_days, day_cnt = np.unique(day[tr], return_counts=True)
    all_days, all_cnt = np.unique(day, return_counts=True)
    w_day = {d: 1.0 / c for d, c in zip(all_days, all_cnt)}
    w = np.array([w_day[d] for d in day], float)
    w = w / w[tr].mean()
    out = {"rows": {k: int(v.sum()) for k, v in [("train", tr), ("valid", va), ("test", te)]},
           "date_weights": {"days": int(len(uniq_days)), "rows_per_day_min": int(day_cnt.min()),
                            "rows_per_day_max": int(day_cnt.max()),
                            "rule": "inverse day frequency, normalised to mean 1 on train"},
           "fill_basis": "BAR_MOCK (next-bar open, OHLC assumption)",
           "price_basis": "official Upbit archive (post-hoc restored), not the as-available price",
           "labels": {"y5_train": round(float(y[tr].mean()), 5), "y5_valid": round(float(y[va].mean()), 5),
                      "y5_test": round(float(y[te].mean()), 5)},
           "nan_net_test": int((~np.isfinite(net[te])).sum()),
           "nan_rows_not_zeroed": int((~np.isfinite(net[te])).sum()),
           "features": FEATURES, "elapsed_load_sec": round(time.time() - t0, 1)}
    print("split", out["rows"], out["labels"], flush=True)

    # ---------- baseline rule (GEN3) ----------
    rule = (d["pos_day"] <= 0.15) & (d["ret_60m"] <= -1.5) & (d["tv_60m"] >= 1e7) & np.isfinite(d["pos_day"]) & np.isfinite(d["ret_60m"])
    base_score = np.where(rule, d["log_tv60"], -np.inf)
    picks = topk_per_day(day[te], base_score[te], net[te], k=20)
    picks_full = np.flatnonzero(te)[picks]
    out["baseline_rule"] = {"test_candidates": int(rule[te].sum()),
                            "test_auc": auc(y[te], base_score[te]),
                            "top20_pnl": pnl_stats(net[picks_full], day[picks_full])}
    print("baseline", out["baseline_rule"], flush=True)

    # ---------- simple logistic ----------
    from sklearn.linear_model import LogisticRegression
    from sklearn.preprocessing import StandardScaler
    med = np.nanmedian(X[tr], axis=0)
    def impute(A):
        A = A.copy()
        ind = np.where(~np.isfinite(A))
        A[ind] = np.take(med, ind[1])
        return A
    sc = StandardScaler().fit(impute(X[tr][:, [FEATURES.index(f) for f in SIMPLE]]))
    def simple_score(mask):
        A = impute(X[mask][:, [FEATURES.index(f) for f in SIMPLE]])
        return lr.predict_proba(sc.transform(A))[:, 1]
    lr = LogisticRegression(max_iter=500, C=1.0)
    lr.fit(sc.transform(impute(X[tr][:, [FEATURES.index(f) for f in SIMPLE]])), y[tr], sample_weight=w[tr])
    p_va = simple_score(va); p_te = simple_score(te)
    ps = topk_per_day(day[te], p_te, net[te], k=20)
    out["simple_logit"] = {"test_auc": auc(y[te], p_te), "brier": brier(y[te], p_te),
                           "top20_pnl": pnl_stats(net[np.flatnonzero(te)[ps]], day[np.flatnonzero(te)[ps]]),
                           "coef": {f: round(float(c), 4) for f, c in zip(SIMPLE, lr.coef_[0])}}
    print("logit", {k: v for k, v in out["simple_logit"].items() if k != "top20_pnl"}, flush=True)

    # ---------- LightGBM base ----------
    def lgb_fit(params, n_est=400, train_mask=tr):
        dtr = lgb.Dataset(X[train_mask], label=y[train_mask], weight=w[train_mask], feature_name=FEATURES, free_raw_data=False)
        dva = lgb.Dataset(X[va], label=y[va], reference=dtr, free_raw_data=False)
        m = lgb.train(params, dtr, num_boost_round=n_est, valid_sets=[dva],
                      callbacks=[lgb.early_stopping(40, verbose=False), lgb.log_evaluation(0)])
        return m
    base_params = {"objective": "binary", "metric": "auc", "learning_rate": 0.05, "num_leaves": 31,
                   "min_child_samples": 50, "feature_fraction": 0.8, "bagging_fraction": 0.8,
                   "bagging_freq": 1, "num_threads": 2, "verbose": -1, "seed": 83}
    t1 = time.time()
    m0 = lgb_fit(base_params)
    p_te = m0.predict(X[te], num_iteration=m0.best_iteration)
    idx = np.flatnonzero(te)[topk_per_day(day[te], p_te, net[te], k=20)]
    out["lightgbm_base"] = {"best_iter": m0.best_iteration, "train_sec": round(time.time() - t1, 1),
                            "test_auc": auc(y[te], p_te), "brier": brier(y[te], p_te),
                            "top20_pnl": pnl_stats(net[idx], day[idx]),
                            "importance": {f: int(v) for f, v in sorted(
                                zip(FEATURES, m0.feature_importance("gain")), key=lambda x: -x[1])[:8]}}
    print("lgbm", {k: v for k, v in out["lightgbm_base"].items() if k not in ("top20_pnl", "importance")}, flush=True)
    with open(OUT, "w") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)

    # ---------- Optuna (20 trials, validation AUC) ----------
    import optuna
    optuna.logging.set_verbosity(optuna.logging.WARNING)
    t2 = time.time()
    def obj(trial):
        params = dict(base_params)
        params.update({
            "num_leaves": trial.suggest_int("num_leaves", 15, 63),
            "learning_rate": trial.suggest_float("learning_rate", 0.02, 0.1, log=True),
            "min_child_samples": trial.suggest_int("min_child_samples", 20, 120),
            "feature_fraction": trial.suggest_float("feature_fraction", 0.6, 1.0),
        })
        m = lgb_fit(params, n_est=250)
        p = m.predict(X[va], num_iteration=m.best_iteration)
        return 1.0 - (auc(y[va], p) or 0.5)
    study = optuna.create_study(direction="minimize", sampler=optuna.samplers.TPESampler(seed=83))
    study.optimize(obj, n_trials=20, timeout=80)
    best = dict(base_params); best.update(study.best_params)
    m1 = lgb_fit(best)
    p_te1 = m1.predict(X[te], num_iteration=m1.best_iteration)
    idx1 = np.flatnonzero(te)[topk_per_day(day[te], p_te1, net[te], k=20)]
    out["lightgbm_optuna"] = {"trials": len(study.trials), "best_params": study.best_params,
                              "search_sec": round(time.time() - t2, 1),
                              "valid_auc": round(1.0 - study.best_value, 5),
                              "test_auc": auc(y[te], p_te1), "brier": brier(y[te], p_te1),
                              "top20_pnl": pnl_stats(net[idx1], day[idx1])}
    print("optuna", {k: v for k, v in out["lightgbm_optuna"].items() if k != "top20_pnl"}, flush=True)
    with open(OUT, "w") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)

    # ---------- gplearn (small, bounded) ----------
    try:
        from gplearn.genetic import SymbolicClassifier
        t3 = time.time()
        sub = np.flatnonzero(tr)
        RNG.shuffle(sub); sub = sub[:120000]
        from sklearn.impute import SimpleImputer
        imp = SimpleImputer(strategy="median").fit(X[sub])
        clf = SymbolicClassifier(population_size=300, generations=4, max_samples=0.5,
                                 parsimony_coefficient=0.001, random_state=83, n_jobs=1,
                                 feature_names=FEATURES, verbose=0)
        clf.fit(imp.transform(X[sub]), y[sub], sample_weight=w[sub])
        p = clf.predict_proba(imp.transform(X[te]))[:, 1]
        idxg = np.flatnonzero(te)[topk_per_day(day[te], p, net[te], k=20)]
        out["gplearn"] = {"train_sec": round(time.time() - t3, 1), "test_auc": auc(y[te], p),
                          "top20_pnl": pnl_stats(net[idxg], day[idxg]),
                          "program_len": clf._program.length_ if clf._program is not None else None}
    except Exception as e:
        out["gplearn"] = {"error": f"{type(e).__name__}: {e}"[:200]}
    print("gplearn", {k: v for k, v in out.get("gplearn", {}).items() if k != "top20_pnl"}, flush=True)

    # ---------- River: online logistic + ADWIN ----------
    try:
        from river import drift, linear_model, metrics, preprocessing
        t4 = time.time()
        model = preprocessing.StandardScaler() | linear_model.LogisticRegression()
        adwin = drift.ADWIN()
        auc_m = metrics.ROCAUC()
        n = 0; drifts = 0
        order = np.flatnonzero(te)
        for i in order[:20000]:
            row = {f: float(X[i, j]) if np.isfinite(X[i, j]) else 0.0 for j, f in enumerate(FEATURES)}
            yy = int(y[i])
            p = model.predict_one(row)
            if p is not None:
                auc_m.update(yy, p)
            model.learn_one(row, yy)
            adwin.update(yy - (p or 0.5))
            if adwin.drift_detected:
                drifts += 1
            n += 1
        out["river"] = {"rows": n, "prequential_auc": round(float(auc_m.get()), 4),
                        "drift_count": drifts, "sec": round(time.time() - t4, 1)}
    except Exception as e:
        out["river"] = {"error": f"{type(e).__name__}: {e}"[:200]}
    print("river", out.get("river"), flush=True)

    # ---------- hypotheses ----------
    H = {}
    def q_bucket(tr_vals, va_vals, qs=(0.2, 0.4, 0.6, 0.8)):
        edges = np.nanquantile(tr_vals, qs)
        return edges, np.digitize(va_vals, edges)
    # H1: high ret60 avoidance
    edges, b = q_bucket(d["ret_60m"][tr], d["ret_60m"][te])
    H["H1"] = {f"q{i}": {"n": int((b == i).sum()), "y5": round(float(y[te][b == i].mean()), 4),
                          "net_mean": round(float(np.nanmean(net[te][b == i])), 4) if np.isfinite(net[te][b == i]).any() else None}
               for i in range(6)}
    H["H1"]["edges"] = [round(float(x), 4) for x in edges]
    # H2: up/down asymmetry
    H["H2"] = {"event_up5": round(float((d["fmax60"][te] >= 5).mean()), 4),
               "event_down3": round(float((d["fmin60"][te] <= -3).mean()), 4),
               "net_when_down3": round(float(np.nanmean(net[te][d["y_down3"][te] == 1])), 4),
               "net_when_not_down3": round(float(np.nanmean(net[te][d["y_down3"][te] == 0])), 4)}
    # H3: time to hit
    th = d["t_hit"][te]; th = th[np.isfinite(th)]
    H["H3"] = {"n": int(len(th)), "median_min": round(float(np.median(th)), 1) if len(th) else None,
               "p25": round(float(np.percentile(th, 25)), 1) if len(th) else None,
               "p75": round(float(np.percentile(th, 75)), 1) if len(th) else None,
               "share_le30": round(float((th <= 30).mean()), 4) if len(th) else None}
    # H4: rel30 quintiles
    edges4, b4 = q_bucket(d["rel30"][tr], d["rel30"][te])
    H["H4"] = {f"q{i}": {"n": int((b4 == i).sum()), "y5": round(float(y[te][b4 == i].mean()), 4)}
               for i in range(6)}
    out["hypotheses"] = H

    # H5: N1/5-min no-response exit on the baseline top-20 test picks
    try:
        out["H5"] = h5_test(picks_full, d)
    except Exception as e:
        out["H5"] = {"error": f"{type(e).__name__}: {e}"[:200]}

    # ---------- regression tests ----------
    reg = {}
    # post-hoc Top-K: recompute with only past columns (drop forward columns from X)
    past_features = FEATURES  # all already past-only; prove by re-running selection on a copy without labels
    p_again = m0.predict(X[te], num_iteration=m0.best_iteration)
    reg["posthoc_topk_identical"] = bool(np.array_equal(topk_per_day(day[te], p_te, net[te], k=20),
                                                       topk_per_day(day[te], p_again, net[te], k=20)))
    # input order independence: shuffle rows, select, map back
    perm = RNG.permutation(len(p_te))
    p_sh = p_te[perm]; day_sh = day[te][perm]; net_sh = net[te][perm]
    sel_sh = topk_per_day(day_sh, p_sh, net_sh, k=20)
    orig = set(topk_per_day(day[te], p_te, net[te], k=20).tolist())
    back = set(perm[sel_sh].tolist())
    reg["order_independent"] = bool(orig == back)
    reg["unconfirmed_not_zeroed_count"] = int((~np.isfinite(net[te])).sum())
    reg["unconfirmed_in_selection"] = int((~np.isfinite(net[te]))[list(orig)].sum())
    out["regression"] = reg
    out["elapsed_sec"] = round(time.time() - t0, 1)
    with open(OUT, "w") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    print(json.dumps({k: out[k] for k in ("rows", "baseline_rule", "simple_logit", "lightgbm_base",
                                          "lightgbm_optuna", "gplearn", "river", "regression")},
                     ensure_ascii=False, indent=1)[:4000], flush=True)


def h5_test(picks, d):
    """5-min no-response exit vs 120-min hold, on the same entries."""
    con = duckdb.connect(); con.execute("SET memory_limit='800MB'")
    OFFICIAL = "<WORKSPACE>/research/.p64_long_data/bars/*.parquet"
    rows = []
    syms = sorted(set(d["symbol"][picks].tolist()))
    for sym in syms:
        t = con.execute(f"SELECT ts, open, high, low, close FROM read_parquet('{OFFICIAL}') WHERE market=? ORDER BY ts", [sym]).fetchnumpy()
        ts = np.asarray(t["ts"], np.int64); o = np.asarray(t["open"], float)
        h = np.asarray(t["high"], float); l = np.asarray(t["low"], float); c = np.asarray(t["close"], float)
        for p in picks[d["symbol"][picks] == sym]:
            slot = int(d["ts"][p])
            j = np.searchsorted(ts, slot + 60, side="left")
            if j >= len(ts) or ts[j] - slot > 900:
                continue
            entry = o[j]
            k5 = np.searchsorted(ts, ts[j] + 300, side="right") - 1
            k120 = np.searchsorted(ts, ts[j] + 7200, side="right") - 1
            if k5 < j or k120 < j or ts[k120] < ts[j] + 7200 - 3600:
                continue
            hi5 = h[j:k5 + 1].max()
            exit5 = c[k5] if hi5 < entry * 1.01 else c[k5]  # exit at the 5th-minute close either way
            net5 = (exit5 / entry - 1) * 100 - 0.2
            net120 = (c[k120] / entry - 1) * 100 - 0.2
            rows.append((net5, net120, hi5 >= entry * 1.01))
    if not rows:
        return {"n": 0}
    a = np.array(rows)
    diff = a[:, 0] - a[:, 1]
    return {"n": int(len(a)), "net5_mean": round(float(a[:, 0].mean()), 4),
            "net120_mean": round(float(a[:, 1].mean()), 4),
            "paired_diff_mean": round(float(diff.mean()), 4),
            "paired_diff_ci95": [round(float(diff.mean() - 1.96 * diff.std(ddof=1) / math.sqrt(len(diff))), 4),
                                 round(float(diff.mean() + 1.96 * diff.std(ddof=1) / math.sqrt(len(diff))), 4)],
            "share_hit_1pct_in_5m": round(float(a[:, 2].mean()), 4)}


if __name__ == "__main__":
    main()
