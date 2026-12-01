#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P84 트랙C 4 — LightGBM 상방 확률 + 하방 선도달 + 체결 가능성 + 비용 차감 손익 결합 평가 (지시 4-5항).

왜 이렇게 하는가
  제83차 결론은 "AUC 0.88 모델이 고른 종목의 순손익이 기준선보다 더 나쁘다"였다. 즉 확률을 잘 맞히는 것과
  돈을 버는 것이 분리됐다. 이번에는 **같은 표본·같은 분할**에서 상방 확률(y5)·하방 선도달(y_down3, −3%)
  ·비용 차감 손익(net120)을 함께 학습하고, 선정 규칙을 사전에 고정해 비교한다.

사전 고정 규칙(튜닝 없음)
  B1 기준선 GEN3 규칙 (log_tv60 순위)
  B2 상방 확률만 (p_up)
  B3 예상 순손익만 (pred_net)
  B4 결합: expected_net_adj = pred_net − p_down × 3.0   (하방 −3% 확률에 −3% 기대손실을 곱해 차감)
  공통: top-20/일, 표본 = test(day 20763~20779), 체결 불가 행은 0으로 채우지 않고 분모·분자에서 분리.

체크포인트 재개
  단계마다 `research/.p84_track_c/ckpt/` 에 npz/json 을 원자적으로 쓴다. 중간에 죽으면
  같은 명령으로 다시 실행할 때 완료 단계를 건너뛴다. `P84_ABORT_AFTER=<단계>` 로 강제 중단을 재현한다.

재현
  LD_LIBRARY_PATH=<WORKSPACE>/.venv_research/lib <WORKSPACE>/.venv_research/bin/python \
      research/.p84_track_c/p84c_model_combined.py
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import sys
import time
from datetime import datetime, timezone, timedelta

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
RESEARCH = os.path.dirname(HERE)
P83 = os.path.join(RESEARCH, ".p83_track_b")
DS = os.path.join(P83, "artifacts", "dataset", "*.parquet")
CKPT = os.path.join(HERE, "ckpt")
OUT = os.path.join(HERE, "artifacts", "model_combined.json")
KST = timezone(timedelta(hours=9))
RNG = np.random.default_rng(84)

FEATURES = ["pos_day", "dist_hi60", "dist_lo60", "ret_1m", "ret_5m", "ret_15m", "ret_30m",
            "ret_60m", "log_tv60", "tv_accel", "vol_60", "up5", "hour_kst", "rel30"]
TRAIN = (20689, 20747)
VALID = (20747, 20763)
TEST = (20763, 20780)
TOP_K = 20
DOWN_PENALTY = 3.0
ABORT_AFTER = os.environ.get("P84_ABORT_AFTER", "")


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for c in iter(lambda: f.read(1 << 20), b""):
            h.update(c)
    return h.hexdigest()


def ck(name):
    return os.path.join(CKPT, name)


def has(name):
    return os.path.exists(ck(name))


def save_npz(name, **arrs):
    tmp = ck(name) + ".tmp.npz"
    np.savez_compressed(tmp, **arrs)
    os.replace(tmp, ck(name))


def save_json(name, obj):
    tmp = ck(name) + ".tmp"
    with open(tmp, "w") as f:
        json.dump(obj, f, ensure_ascii=False)
    os.replace(tmp, ck(name))


def load_json(name):
    with open(ck(name)) as f:
        return json.load(f)


def stage_done(name):
    return has("stage_%s.json" % name)


def mark(name, payload=None):
    if not has("stage_%s.json" % name):          # 재개 시 기존 완료 시각을 덮지 않는다
        body = dict(done_at=datetime.now(KST).isoformat())
        body.update(payload or {})
        save_json("stage_%s.json" % name, body)
    if ABORT_AFTER == name:
        print("ABORT_AFTER", name, flush=True)
        sys.exit(9)


def auc(y, s):
    y = np.asarray(y, float); s = np.asarray(s, float)
    ok = np.isfinite(s)
    y, s = y[ok], s[ok]
    npos = y.sum(); nneg = len(y) - npos
    if npos == 0 or nneg == 0:
        return None
    _, inv, cnt = np.unique(s, return_inverse=True, return_counts=True)
    order = np.argsort(s, kind="mergesort")
    ranks = np.empty(len(s)); ranks[order] = np.arange(1, len(s) + 1)
    sumr = np.bincount(inv, weights=ranks)
    ranks = (sumr / cnt)[inv]
    return float((ranks[y == 1].sum() - npos * (npos + 1) / 2) / (npos * nneg))


def topk_per_day(day, score, k=TOP_K):
    picks = []
    for d in np.unique(day):
        idx = np.flatnonzero(day == d)
        idx = idx[np.isfinite(score[idx])]
        if len(idx) == 0:
            continue
        order = np.lexsort((idx, -score[idx]))
        picks.extend(idx[order[:k]])
    return np.array(sorted(picks), dtype=int)


def pnl_stats(net, days, label=""):
    ok = np.isfinite(net)
    if ok.sum() == 0:
        return {"n": 0, "label": label}
    x = net[ok].astype(float)
    dd = days[ok]
    m = float(x.mean())
    uniq = np.unique(dd)
    means = []
    for _ in range(500):
        pick = RNG.choice(uniq, size=len(uniq), replace=True)
        vals = np.concatenate([x[dd == p] for p in pick])
        means.append(vals.mean())
    lo, hi = np.percentile(means, [2.5, 97.5])
    # 상위 3건 제외
    xs = np.sort(x)
    trimmed = xs[:-3] if len(xs) > 10 else xs
    return {"label": label, "n": int(len(x)), "mean_net_pct": round(m, 4),
            "ci95_day_bootstrap": [round(float(lo), 4), round(float(hi), 4)],
            "win_rate": round(float((x > 0).mean()), 4),
            "sum_net_pct": round(float(x.sum()), 2),
            "mean_excl_top3": round(float(trimmed.mean()), 4),
            "days": int(len(uniq)), "unfilled_excluded": int((~ok).sum())}


def load_dataset():
    import duckdb
    con = duckdb.connect()
    con.execute("SET memory_limit='1000MB'")
    con.execute("SET threads=2")
    con.execute("SET temp_directory='%s'" % os.path.join(HERE, "artifacts", "duckdb_tmp"))
    con.execute(f"""CREATE TEMP TABLE med AS
        SELECT ts, median(ret_30m) m30 FROM read_parquet('{DS}') GROUP BY 1""")
    tbl = con.execute(f"""
        SELECT d.symbol, d.ts, d.day, d.y5, d.y_down3, d.net120, d.t_hit,
               {', '.join('d.' + f for f in FEATURES[:-1])}, (d.ret_30m - med.m30) AS rel30,
               d.fmax60, d.fmin60
        FROM read_parquet('{DS}') d JOIN med USING(ts) ORDER BY d.ts, d.symbol""").to_arrow_table()
    out = {n: tbl.column(i).to_numpy(zero_copy_only=False) for i, n in enumerate(tbl.column_names)}
    con.close()
    return out


def fit_lgb(train_X, train_y, valid_X, valid_y, weight, params, n=400):
    import lightgbm as lgb
    dtr = lgb.Dataset(train_X, label=train_y, weight=weight, free_raw_data=False)
    dva = lgb.Dataset(valid_X, label=valid_y, reference=dtr, free_raw_data=False)
    m = lgb.train(params, dtr, num_boost_round=n, valid_sets=[dva],
                  callbacks=[lgb.early_stopping(40, verbose=False), lgb.log_evaluation(0)])
    return m


BASE = {"learning_rate": 0.05, "num_leaves": 31, "min_child_samples": 50, "feature_fraction": 0.8,
        "bagging_fraction": 0.8, "bagging_freq": 1, "num_threads": 2, "verbose": -1, "seed": 84}


def main():
    t0 = time.time()
    os.makedirs(CKPT, exist_ok=True)
    os.makedirs(os.path.join(HERE, "artifacts", "duckdb_tmp"), exist_ok=True)
    out = {"generated_at": datetime.now(KST).isoformat(),
           "directive": "research/directives/gpt_84th_directive_20261124.md §4-5",
           "dataset": "research/.p83_track_b/artifacts/dataset/*.parquet (897,836행, 15분 격자)",
           "features": FEATURES, "splits": {"train": TRAIN, "valid": VALID, "test": TEST},
           "rules_pre_fixed": {
               "B1": "GEN3 규칙(log_tv60 순위) top-20/일",
               "B2": "p_up 순위 top-20/일",
               "B3": "pred_net 순위 top-20/일",
               "B4": "expected_net_adj = pred_net − p_down×3.0 순위 top-20/일"},
           "top_k_per_day": TOP_K}

    if not has("data.npz"):
        d = load_dataset()
        X = np.column_stack([d[f] for f in FEATURES]).astype(np.float32)
        med = np.nanmedian(X[(d["day"] >= TRAIN[0]) & (d["day"] < TRAIN[1])], axis=0)
        ind = np.where(~np.isfinite(X))
        X[ind] = np.take(med, ind[1])          # 결측 대치(학습 중앙값, 라벨 사용 없음)
        save_npz("data.npz", X=X, day=d["day"], ts=d["ts"], y5=d["y5"].astype(np.float32),
                 ydown=d["y_down3"].astype(np.float32), net=d["net120"].astype(np.float32),
                 symbol=d["symbol"].astype(str))
        del d
    Z = np.load(ck("data.npz"), allow_pickle=True)
    X = Z["X"]; day = Z["day"]; ts = Z["ts"]; y5 = Z["y5"]; ydown = Z["ydown"]; net = Z["net"]
    out["rows"] = int(len(day))
    mark("load", {"rows": int(len(day))})

    tr = (day >= TRAIN[0]) & (day < TRAIN[1])
    va = (day >= VALID[0]) & (day < VALID[1])
    te = (day >= TEST[0]) & (day < TEST[1])
    b1 = int(np.min(ts[va])); b2 = int(np.min(ts[te]))
    tr &= ts < b1 - 3600
    va &= (ts > b1 + 3600) & (ts < b2 - 3600)
    te &= ts > b2 + 3600
    allc = np.bincount(day - day.min())
    w = 1.0 / allc[day - day.min()]
    w = w / w[tr].mean()
    out["split_rows"] = {"train": int(tr.sum()), "valid": int(va.sum()), "test": int(te.sum())}
    out["labels"] = {"y5_train": round(float(y5[tr].mean()), 5), "y5_test": round(float(y5[te].mean()), 5),
                     "y_down3_train": round(float(ydown[tr].mean()), 5),
                     "y_down3_test": round(float(ydown[te].mean()), 5)}

    import lightgbm as lgb
    # ── 1. 상방 확률
    if not has("p_up.npz"):
        m = fit_lgb(X[tr], y5[tr].astype(int), X[va], y5[va].astype(int), w[tr],
                    {**BASE, "objective": "binary", "metric": "auc"})
        p_va = m.predict(X[va], num_iteration=m.best_iteration)
        p_te = m.predict(X[te], num_iteration=m.best_iteration)
        save_npz("p_up.npz", va=p_va, te=p_te)
        save_json("stage_up.json", {"best_iter": int(m.best_iteration),
                                    "valid_auc": auc(y5[va], p_va), "test_auc": auc(y5[te], p_te),
                                    "importance": {f: int(v) for f, v in
                                                   sorted(zip(FEATURES, m.feature_importance("gain")),
                                                          key=lambda x: -x[1])[:8]}})
    up = np.load(ck("p_up.npz"))
    out["model_up"] = load_json("stage_up.json")
    mark("up")

    # ── 2. 하방 −3% 선도달 확률
    if not has("p_down.npz"):
        m = fit_lgb(X[tr], ydown[tr].astype(int), X[va], ydown[va].astype(int), w[tr],
                    {**BASE, "objective": "binary", "metric": "auc"})
        p_va = m.predict(X[va], num_iteration=m.best_iteration)
        p_te = m.predict(X[te], num_iteration=m.best_iteration)
        save_npz("p_down.npz", va=p_va, te=p_te)
        save_json("stage_down.json", {"best_iter": int(m.best_iteration),
                                      "valid_auc": auc(ydown[va], p_va), "test_auc": auc(ydown[te], p_te)})
    down = np.load(ck("p_down.npz"))
    out["model_down"] = load_json("stage_down.json")
    mark("down")

    # ── 3. 비용 차감 순손익 회귀(체결·청산 불가 행은 학습에서 제외, 평가에서는 분리)
    if not has("pred_net.npz"):
        ok_tr = np.isfinite(net[tr])
        m = fit_lgb(X[tr][ok_tr], net[tr][ok_tr], X[va][np.isfinite(net[va])], net[va][np.isfinite(net[va])],
                    w[tr][ok_tr], {**BASE, "objective": "regression", "metric": "l2"})
        p_va = m.predict(X[va], num_iteration=m.best_iteration)
        p_te = m.predict(X[te], num_iteration=m.best_iteration)
        save_npz("pred_net.npz", va=p_va, te=p_te)
        yv = net[va][np.isfinite(net[va])]
        pv = p_va[np.isfinite(net[va])]
        corr = float(np.corrcoef(pv, yv)[0, 1]) if len(yv) > 10 else None
        save_json("stage_net.json", {"best_iter": int(m.best_iteration), "valid_corr": round(corr, 4) if corr else None,
                                     "valid_mae": round(float(np.mean(np.abs(pv - yv))), 4),
                                     "train_rows_used": int(ok_tr.sum())})
    reg = np.load(ck("pred_net.npz"))
    out["model_net"] = load_json("stage_net.json")
    mark("net")

    # ── 4. 선정·평가
    tst = np.flatnonzero(te)
    idx = {"B1": "rule", "B2": "up", "B3": "net", "B4": "adj"}
    rule = (X[te, FEATURES.index("pos_day")] <= 0.15) & (X[te, FEATURES.index("ret_60m")] <= -1.5) \
        & (X[te, FEATURES.index("log_tv60")] >= math.log10(1e7))
    score = {
        "B1": np.where(rule, X[te, FEATURES.index("log_tv60")], -np.inf),
        "B2": up["te"].astype(float),
        "B3": reg["te"].astype(float),
        "B4": reg["te"].astype(float) - DOWN_PENALTY * down["te"].astype(float),
    }
    res = {}
    for k, s in score.items():
        picks = tst[topk_per_day(day[te], s, TOP_K)]
        res[k] = dict(pnl_stats(net[picks], day[picks], label=k),
                      auc_up_test=auc(y5[picks], up["te"][np.isin(tst, picks)]),
                      n_unique_days=int(len(np.unique(day[picks]))),
                      selection_up_rate=round(float(y5[picks].mean()), 4),
                      selection_down_rate=round(float(ydown[picks].mean()), 4),
                      mean_pred_net=round(float(reg["te"][np.isin(tst, picks)].mean()), 4),
                      mean_p_down=round(float(down["te"][np.isin(tst, picks)].mean()), 4))
    out["test_selection"] = res
    out["baseline_note"] = ("B1은 GEN3 규칙 통과 행이 test에 %d건뿐이라 순위가 사실상 log_tv60 상위 선택이다."
                            % int(rule.sum()))
    mark("select", {"k": list(res)})

    # ── 5. 체결 가능성: test 선택분이 '결정 직후 첫 봉'을 실제로 갖는지 원천 봉에서 확인(스트리밍)
    try:
        import duckdb
        con = duckdb.connect()
        con.execute("SET memory_limit='450MB'"); con.execute("SET threads=1")
        con.execute("SET preserve_insertion_order=false")
        con.execute("SET temp_directory='%s'" % os.path.join(HERE, "artifacts", "duckdb_tmp"))
        lo_ts = int(np.min(ts[te])) - 3600
        hi_ts = int(np.max(ts[te])) + 7800
        cur = con.execute("""SELECT market, ts, open FROM read_parquet(
            '<WORKSPACE>/research/.p64_long_data/bars/*.parquet') WHERE ts BETWEEN ? AND ?""",
            [lo_ts, hi_ts])
        book = {}
        while True:
            chunk = cur.fetchmany(100000)
            if not chunk:
                break
            for mk, t, o in chunk:
                book.setdefault(mk, []).append((int(t), float(o)))
        con.close()
        book = {k: np.array(sorted(v), float) for k, v in book.items()}
        Zsym = Z["symbol"]
        fill_info = {}
        for k, s in score.items():
            picks = tst[topk_per_day(day[te], s, TOP_K)]
            win = {300: 0, 900: 0}
            for i in picks:
                a = book.get(str(Zsym[i]))
                if a is None:
                    continue
                D = int(ts[i]) + 60
                j = int(np.searchsorted(a[:, 0], D, side="left"))
                if j >= len(a):
                    continue
                for v in (300, 900):
                    if a[j, 0] <= D + v:
                        win[v] += 1
            nn = net[picks]
            fill_info[k] = {
                "selected": int(len(picks)),
                "fill_rate_300s_live_rule": round(win[300] / len(picks), 4),
                "fill_rate_900s_dataset_rule": round(win[900] / len(picks), 4),
                "net_nan_rows": int((~np.isfinite(nn)).sum()),
                "mean_net_excl_unfilled": round(float(np.nanmean(nn)), 4),
                "mean_net_incl_unfilled_as_0": round(float(np.nan_to_num(nn, nan=0.0).mean()), 4),
            }
        out["fill_check"] = {
            "rule": ("결정 이후 첫 봉이 유효시간 안에 시작하면 체결 가능으로 본다. 라이브 규칙은 300초, "
                     "제83차 데이터셋(net120)은 900초 유효시간을 썼다 — 두 기준을 모두 적는다. "
                     "미체결을 0으로 채운 평균도 함께 낸다(손익을 좋아 보이게 하지 않기 위해)."),
            "per_arm": fill_info,
        }
        mark("fill")
    except Exception as exc:
        out["fill_check"] = {"error": str(exc)[:300], "status": "미측정"}
        mark("fill", {"error": str(exc)[:120]})

    out["verdict"] = {
        "best_mean_net": max((v for v in res.values() if v.get("mean_net_pct") is not None),
                             key=lambda v: v["mean_net_pct"])["label"] if res else None,
        "promotion": "없음 — 이번 회차는 결합 지표 비교까지만. 승격은 독립 전진 표본과 비용 차감 CI 하한>0 이후.",
    }
    out["elapsed_sec"] = round(time.time() - t0, 1)
    out["script_sha256"] = sha256(os.path.abspath(__file__))
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w") as f:
        json.dump(out, f, ensure_ascii=False, indent=1)
    print(json.dumps(out["test_selection"], ensure_ascii=False, indent=1))
    print("out", OUT, out["elapsed_sec"], "s")


if __name__ == "__main__":
    main()
