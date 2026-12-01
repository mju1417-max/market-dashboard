#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""88차 트랙B — LightGBM(B1~B4) 선정 규칙을 기존 84차 체크포인트로 재채점.

84차 산출물(ckpt/data.npz + p_up/p_down/pred_net.npz)은 **읽기만** 한다.
동일 분할(train 20689-20746 / valid 20747-20762 / test 20763-20779), 동일 규칙(top-20/일),
동일 지표(PF·상위 1/3/5건 제외·블록 부트스트랩 95% CI)로 다시 계산해 비교표를 만든다.
산출: research/.p88_track_b/lgbm.json
"""
from __future__ import annotations

import json
import os
import random
import statistics
from datetime import datetime, timedelta, timezone

import numpy as np

WS = "<WORKSPACE>"
CK = os.path.join(WS, "research", ".p84_track_c", "ckpt")
OUT = os.path.join(WS, "research", ".p88_track_b", "lgbm.json")
KST = timezone(timedelta(hours=9))
K = 20
FEATURES = ["pos_day", "dist_hi60", "dist_lo60", "ret_1m", "ret_5m", "ret_15m", "ret_30m",
            "ret_60m", "log_tv60", "tv_accel", "vol_60", "up5", "hour_kst", "rel30"]


def metrics(pn, block=20, iters=2000, seed=88):
    n = len(pn)
    if not n:
        return {"n": 0}
    g = sum(p for p in pn if p > 0)
    l = -sum(p for p in pn if p <= 0)
    s = sorted(pn, reverse=True)
    out = {"n": n, "wins": sum(1 for p in pn if p > 0),
           "win_rate_pct": round(100 * sum(1 for p in pn if p > 0) / n, 2),
           "mean_net_pct": round(sum(pn) / n, 4), "sum_net_pct": round(sum(pn), 3),
           "median_net_pct": round(statistics.median(pn), 4),
           "profit_factor": None if l == 0 else round(g / l, 4)}
    for k in (1, 3, 5):
        out[f"mean_excl_top{k}"] = round(sum(s[k:]) / (n - k), 4) if n > k else None
    rng = random.Random(seed)
    means = []
    for _ in range(iters):
        idx = [rng.randrange(n) for _ in range(n)]
        means.append(sum(pn[i] for i in idx) / n)
    means.sort()
    out["ci95_block_bootstrap"] = [round(means[int(0.025 * iters)], 4),
                                   round(means[int(0.975 * iters) - 1], 4)]
    out["ci95_note"] = "행 단위 부트스트랩(84차는 일 단위)"
    return out


def main():
    d = np.load(os.path.join(CK, "data.npz"), allow_pickle=True)
    X, day, ts, net, symbol = d["X"], d["day"], d["ts"], d["net"], d["symbol"]
    p_up = np.load(os.path.join(CK, "p_up.npz"))["te"]
    p_down = np.load(os.path.join(CK, "p_down.npz"))["te"]
    pred_net = np.load(os.path.join(CK, "pred_net.npz"))["te"]
    tr0 = (day >= 20689) & (day < 20747)
    va0 = (day >= 20747) & (day < 20763)
    te0 = (day >= 20763) & (day < 20780)
    b1 = int(np.min(ts[va0]))
    b2 = int(np.min(ts[te0]))
    test_mask = te0 & (ts > b2 + 3600)
    n_test = int(test_mask.sum())
    te_idx = np.where(test_mask)[0]
    out = {"generated_at": datetime.now(KST).isoformat(timespec="seconds"),
           "rows_total": int(len(day)), "rows_test": n_test,
           "pred_len": int(len(p_up)),
           "alignment_ok": bool(n_test == len(p_up)),
           "split": {"train": [20689, 20746], "valid": [20747, 20762], "test": [20763, 20779]},
           "k_per_day": K}
    if not out["alignment_ok"]:
        json.dump(out, open(OUT, "w"), ensure_ascii=False, indent=1)
        print(json.dumps(out, ensure_ascii=False))
        return

    dtest = day[te_idx]
    xtest = X[te_idx]
    nettest = net[te_idx]
    symtest = symbol[te_idx]
    tstest = ts[te_idx]
    log_tv60 = xtest[:, FEATURES.index("log_tv60")]
    rule = ((xtest[:, FEATURES.index("pos_day")] <= 0.15)
            & (xtest[:, FEATURES.index("ret_60m")] <= -1.5)
            & (log_tv60 >= np.log10(1e7)))
    scores = {
        "B1_gen3_rule_log_tv60": np.where(rule, log_tv60, -np.inf),
        "B2_p_up": p_up,
        "B3_pred_net": pred_net,
        "B4_net_minus_3x_pdown": pred_net - 3.0 * p_down,
    }
    res = {}
    for name, sc in scores.items():
        picks = []
        for dd in np.unique(dtest):
            idx = np.where(dtest == dd)[0]
            idx = idx[np.isfinite(sc[idx])]
            if not len(idx):
                continue
            order = idx[np.lexsort((idx, -sc[idx]))][:K]
            picks.extend(order.tolist())
        pn = [float(nettest[i]) for i in picks if np.isfinite(nettest[i])]
        unfilled = sum(1 for i in picks if not np.isfinite(nettest[i]))
        r = metrics(pn)
        r["unfilled_excluded"] = unfilled
        r["days"] = int(len(np.unique(dtest)))
        # 일별 성과 분포
        by_day = {}
        for i in picks:
            if np.isfinite(nettest[i]):
                by_day.setdefault(int(dtest[i]), []).append(float(nettest[i]))
        r["daily_mean"] = {str(k): round(statistics.mean(v), 3) for k, v in sorted(by_day.items())}
        r["positive_days"] = sum(1 for v in by_day.values() if statistics.mean(v) > 0)
        res[name] = r
    out["selections"] = res
    # 24h/72h 성숙 OOS: 테스트 마지막 1일/3일을 별도 표기(전진 등록이 없으므로 오프라인 OOS)
    days_sorted = sorted(set(int(x) for x in dtest))
    for label, take in (("last1d", 1), ("last3d", 3)):
        sel_days = set(days_sorted[-take:])
        sub = {}
        for name, sc in scores.items():
            picks = []
            for dd in sel_days:
                idx = np.where(dtest == dd)[0]
                idx = idx[np.isfinite(sc[idx])]
                if not len(idx):
                    continue
                order = idx[np.lexsort((idx, -sc[idx]))][:K]
                picks.extend(order.tolist())
            pn = [float(nettest[i]) for i in picks if np.isfinite(nettest[i])]
            sub[name] = metrics(pn)
        out[label] = {"days": [str(x) for x in sorted(sel_days)],
                      "dates": [(datetime(1970, 1, 1) + timedelta(days=x)).isoformat() for x in sorted(sel_days)],
                      "selections": sub}
    json.dump(out, open(OUT, "w"), ensure_ascii=False, indent=1)
    print(json.dumps({k: v for k, v in out.items() if k != "selections"}, ensure_ascii=False)[:800])
    for name, r in res.items():
        print(name, r["n"], r["win_rate_pct"], r["mean_net_pct"], r["profit_factor"],
              r["mean_excl_top1"], r["mean_excl_top3"], r["mean_excl_top5"], r["ci95_block_bootstrap"], r["unfilled_excluded"], r["positive_days"])


if __name__ == "__main__":
    main()
