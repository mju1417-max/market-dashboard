#!/usr/bin/env python3
"""P102 분석 — UP 극단 손실 꼬리 해부 + R2 게이트 대조 (읽기 전용).

입력: research/.p102_audit/tail_dataset.json (1,737건)
출력: stdout 요약 + research/.p102_audit/analysis.json
"""
import json, collections
import numpy as np
from scipy import stats

D = json.load(open("<WORKSPACE>/research/.p102_audit/tail_dataset.json"))
for r in D:
    r["blk"] = r.get("r2_block")
    r["br"] = (r.get("regime") or {}).get("btc_ret_60m")
    r["bh"] = (r.get("regime") or {}).get("breadth_60m")
    r["day"] = r["entry_ts"][:10]

OUT = {}
P = np.array([r["pnl_pct"] for r in D])

def agg(sub):
    if not sub:
        return {}
    p = np.array([r["pnl_pct"] for r in sub])
    wins = p > 0
    gain = p[wins].sum()
    loss = -p[~wins].sum()
    blk = [r["blk"] for r in sub if r["blk"] is not None]
    return {
        "n": len(sub), "sum": round(float(p.sum()), 2), "mean": round(float(p.mean()), 4),
        "win_rate": round(float(wins.mean() * 100), 1),
        "pf": round(float(gain / loss), 3) if loss > 0 else None,
        "r2_block_n": len(blk), "r2_block_pct": round(float(np.mean(blk) * 100), 1) if blk else None,
        "btc60_mean": round(float(np.mean([r["br"] for r in sub if r["br"] is not None])), 3) if any(r["br"] is not None for r in sub) else None,
        "btc60_ge0_pct": round(float(np.mean([r["br"] >= 0 for r in sub if r["br"] is not None]) * 100), 1) if any(r["br"] is not None for r in sub) else None,
        "breadth_mean": round(float(np.mean([r["bh"] for r in sub if r["bh"] is not None])), 3) if any(r["bh"] is not None for r in sub) else None,
        "hour9_11_pct": round(float(np.mean([9 <= r["kst_hour"] <= 11 for r in sub]) * 100), 1),
        "zvol_pct": round(float(np.mean([r["track"] == "UP_ZVOL_GATE" for r in sub]) * 100), 1),
        "sl_pct": round(float(np.mean([r.get("exit_reason") == "SL" for r in sub]) * 100), 1),
        "timeout_pct": round(float(np.mean([str(r.get("exit_reason") or "").startswith("120") for r in sub]) * 100), 1),
        "mfe_mean": round(float(np.mean([r["mfe_pct"] for r in sub if r.get("mfe_pct") is not None])), 3) if any(r.get("mfe_pct") is not None for r in sub) else None,
        "mae_mean": round(float(np.mean([r["mae_pct"] for r in sub if r.get("mae_pct") is not None])), 3) if any(r.get("mae_pct") is not None for r in sub) else None,
    }

# ── 1. 손익 분위·꼬리 구조
buckets = [(-100, -6), (-6, -5), (-5, -4), (-4, -3), (-3, -2), (-2, -1), (-1, 0), (0, 1), (1, 3), (3, 1000)]
tail_table = []
for lo, hi in buckets:
    sub = [r for r in D if lo < r["pnl_pct"] <= hi]
    a = agg(sub)
    a["range"] = f"{lo}~{hi}"
    tail_table.append(a)
OUT["buckets"] = tail_table

OUT["overall"] = agg(D)
OUT["tail_le3"] = agg([r for r in D if r["pnl_pct"] <= -3])
OUT["tail_le4"] = agg([r for r in D if r["pnl_pct"] <= -4])
OUT["tail_le5"] = agg([r for r in D if r["pnl_pct"] <= -5])
OUT["rest_gt3"] = agg([r for r in D if r["pnl_pct"] > -3])
OUT["tail_q5"] = agg([r for r in D if r["pnl_pct"] <= np.percentile(P, 5)])
OUT["tail_q10"] = agg([r for r in D if r["pnl_pct"] <= np.percentile(P, 10)])

# ── 2. R2 게이트가 꼬리를 얼마나 막는가
def r2_effect(sub):
    kept = [r for r in sub if r["blk"] is False]
    blkd = [r for r in sub if r["blk"] is True]
    return {"kept_n": len(kept), "kept_sum": round(float(sum(r["pnl_pct"] for r in kept)), 2),
            "blocked_n": len(blkd), "blocked_sum": round(float(sum(r["pnl_pct"] for r in blkd)), 2)}
OUT["r2_effect_all"] = r2_effect([r for r in D if r["blk"] is not None])
OUT["r2_effect_tail_le3"] = r2_effect([r for r in D if r["blk"] is not None and r["pnl_pct"] <= -3])

# 분위별 차단율
q_edges = [-100, -5, -4, -3, -2, -1, 0, 1, 3, 1000]
block_by_bin = []
for lo, hi in zip(q_edges[:-1], q_edges[1:]):
    sub = [r for r in D if r["blk"] is not None and lo < r["pnl_pct"] <= hi]
    if sub:
        block_by_bin.append({"range": f"{lo}~{hi}", "n": len(sub),
                             "block_pct": round(float(np.mean([r["blk"] for r in sub]) * 100), 1),
                             "sum": round(float(sum(r["pnl_pct"] for r in sub)), 1)})
OUT["r2_block_by_pnl_bin"] = block_by_bin

# ── 3. 꼬리 vs 나머지 특징 비교 (Fisher/Mann-Whitney + 일블록 부트스트랩)
tail = [r for r in D if r["pnl_pct"] <= -3 and r["blk"] is not None]
rest = [r for r in D if r["pnl_pct"] > -3 and r["blk"] is not None]
tab = [[sum(1 for r in tail if r["blk"]), len(tail) - sum(1 for r in tail if r["blk"])],
       [sum(1 for r in rest if r["blk"]), len(rest) - sum(1 for r in rest if r["blk"])]]
f = stats.fisher_exact(tab)
OUT["fisher_r2_tail_vs_rest"] = {"table": tab, "odds_ratio": round(float(f.statistic), 3), "p": float(f.pvalue)}

feat_cmp = {}
for k in ("br", "bh", "recv_lag_sec", "entry_delay_sec"):
    a = [r[k] for r in tail if r.get(k) is not None]
    b = [r[k] for r in rest if r.get(k) is not None]
    if len(a) > 5 and len(b) > 5:
        u = stats.mannwhitneyu(a, b, alternative="two-sided")
        feat_cmp[k] = {"tail_mean": round(float(np.mean(a)), 3), "rest_mean": round(float(np.mean(b)), 3),
                       "tail_median": round(float(np.median(a)), 3), "rest_median": round(float(np.median(b)), 3),
                       "p": float(u.pvalue), "n_tail": len(a), "n_rest": len(b)}
OUT["feature_compare"] = feat_cmp

# 범주형
def cat_share(sub, keyfn):
    return round(float(np.mean([keyfn(r) for r in sub]) * 100), 1)
for name, fn in [("zvol", lambda r: r["track"] == "UP_ZVOL_GATE"),
                 ("hour9_11", lambda r: 9 <= r["kst_hour"] <= 11),
                 ("delayed", lambda r: r["ledger_label"] == "delayed_observation")]:
    a = sum(1 for r in tail if fn(r)); b = sum(1 for r in rest if fn(r))
    t2 = [[a, len(tail) - a], [b, len(rest) - b]]
    ff = stats.fisher_exact(t2)
    OUT.setdefault("cat_compare", {})[name] = {"tail_pct": round(a / len(tail) * 100, 1), "rest_pct": round(b / len(rest) * 100, 1),
                                               "odds_ratio": round(float(ff.statistic), 2), "p": float(ff.pvalue)}

# ── 4. 일블록 부트스트랩: tail vs rest 평균차, R2 Δ
def day_block_boot(groups, n=4000, seed=7):
    """groups: list of (day -> values array). returns CI of difference of means."""
    rng = np.random.default_rng(seed)
    days = sorted(set(groups[0].keys()) | set(groups[1].keys()))
    diffs = []
    for _ in range(n):
        pick = rng.choice(days, size=len(days), replace=True)
        vals = []
        for g in groups:
            v = np.concatenate([g[d] for d in pick if d in g]) if any(d in g for d in pick) else np.array([])
            vals.append(v)
        if len(vals[0]) and len(vals[1]):
            diffs.append(vals[0].mean() - vals[1].mean())
    return np.percentile(diffs, [2.5, 97.5])

def day_groups(subset, key):
    g = collections.defaultdict(list)
    for r in subset:
        g[r["day"]].append(r[key])
    return {k: np.array(v) for k, v in g.items()}

b1 = day_groups([r for r in D if r["blk"] is True], "pnl_pct")
b0 = day_groups([r for r in D if r["blk"] is False], "pnl_pct")
ci = day_block_boot([b1, b0])
OUT["r2_blocked_minus_kept_ci95"] = [round(float(ci[0]), 3), round(float(ci[1]), 3)]
OUT["r2_blocked_minus_kept_point"] = round(float(np.mean([r["pnl_pct"] for r in D if r["blk"] is True]) -
                                               np.mean([r["pnl_pct"] for r in D if r["blk"] is False])), 3)

# ── 5. 사전 예측력 검증 (시간 분할) — 극단 손실(≤-3%) 라벨
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score, average_precision_score

def build(sub):
    X, y = [], []
    for r in sub:
        if r["br"] is None or r["bh"] is None:
            continue
        X.append([r["br"], r["bh"], 1.0 if r["track"] == "UP_ZVOL_GATE" else 0.0,
                  1.0 if 9 <= r["kst_hour"] <= 11 else 0.0,
                  (r.get("recv_lag_sec") or 0) / 60.0,
                  (r.get("entry_delay_sec") or 0) / 60.0])
        y.append(1 if r["pnl_pct"] <= -3 else 0)
    return np.array(X), np.array(y)

train = [r for r in D if r["day"] < "2026-11-27"]
test = [r for r in D if r["day"] >= "2026-11-27"]
Xtr, ytr = build(train); Xte, yte = build(test)
OUT["lab_dataset"] = {"train_n": int(len(ytr)), "train_pos": int(ytr.sum()), "test_n": int(len(yte)), "test_pos": int(yte.sum())}
if len(ytr) > 50 and ytr.sum() > 5 and yte.sum() > 3:
    mu, sd = Xtr.mean(0), Xtr.std(0) + 1e-9
    m = LogisticRegression(max_iter=2000, C=0.5)
    m.fit((Xtr - mu) / sd, ytr)
    pr = m.predict_proba((Xte - mu) / sd)[:, 1]
    OUT["logit"] = {"auc_test": round(float(roc_auc_score(yte, pr)), 3),
                    "ap_test": round(float(average_precision_score(yte, pr)), 3),
                    "base_rate_test": round(float(yte.mean()), 3),
                    "coef_std": [round(float(c), 3) for c in m.coef_[0]],
                    "feat_names": ["btc60", "breadth60", "zvol", "hour9_11", "recv_lag_min", "entry_delay_min"]}
    # 1% 상위 점수 구간 정밀도
    thr = np.percentile(pr, 90)
    sel = pr >= thr
    OUT["logit"]["top10pct"] = {"n": int(sel.sum()), "precision": round(float(yte[sel].mean()), 3) if sel.sum() else None,
                                "recall": round(float(yte[sel].sum() / yte.sum()), 3)}

# 단일 특징 AUC (전체)
def auc_feat(key, cond):
    xs, ys = [], []
    for r in D:
        v = cond(r)
        if v is None:
            continue
        xs.append(v); ys.append(1 if r["pnl_pct"] <= -3 else 0)
    if len(set(ys)) < 2:
        return None
    return round(float(roc_auc_score(ys, xs)), 3)

OUT["single_feature_auc"] = {
    "btc_ret_60m": auc_feat("br", lambda r: r["br"]),
    "breadth_60m": auc_feat("bh", lambda r: r["bh"]),
    "zvol": auc_feat("z", lambda r: 1.0 if r["track"] == "UP_ZVOL_GATE" else 0.0),
    "hour9_11": auc_feat("h", lambda r: 1.0 if 9 <= r["kst_hour"] <= 11 else 0.0),
    "recv_lag": auc_feat("l", lambda r: r.get("recv_lag_sec")),
    "r2_block": auc_feat("b", lambda r: (1.0 if r["blk"] else 0.0) if r["blk"] is not None else None),
}

# ── 6. 후보 회피 규칙 — 전체 원장에 적용했을 때 (전부 사전 조건)
def eval_rule(name, cond):
    kept = [r for r in D if not cond(r)]
    blkd = [r for r in D if cond(r)]
    kp = np.array([r["pnl_pct"] for r in kept])
    bp = np.array([r["pnl_pct"] for r in blkd])
    return {"rule": name, "blocked_n": len(blkd), "block_rate": round(len(blkd) / len(D) * 100, 1),
            "blocked_sum": round(float(bp.sum()), 1), "blocked_tail_n": int((bp <= -3).sum()),
            "blocked_tail_sum": round(float(bp[bp <= -3].sum()), 1),
            "blocked_win_sum": round(float(bp[bp > 0].sum()), 1),
            "kept_n": len(kept), "kept_sum": round(float(kp.sum()), 1),
            "kept_mean": round(float(kp.mean()), 4) if len(kp) else None,
            "delta_mean": round(float(kp.mean() - np.mean([r["pnl_pct"] for r in D])), 4) if len(kp) else None}

rules = {
    "R2 btc60>=0": lambda r: (r["br"] is not None and r["br"] >= 0),
    "R2 strong btc60>=0.2": lambda r: (r["br"] is not None and r["br"] >= 0.2),
    "R2 strong btc60>=0.3": lambda r: (r["br"] is not None and r["br"] >= 0.3),
    "R1 breadth>=0.4": lambda r: (r["bh"] is not None and r["bh"] >= 0.4),
    "R4 (R1 or R2)": lambda r: ((r["bh"] is not None and r["bh"] >= 0.4) or (r["br"] is not None and r["br"] >= 0)),
    "ZVOL track off": lambda r: r["track"] == "UP_ZVOL_GATE",
    "hour 9-11 off": lambda r: 9 <= r["kst_hour"] <= 11,
    "R2 or hour9-11": lambda r: ((r["br"] is not None and r["br"] >= 0) or (9 <= r["kst_hour"] <= 11)),
    "R2 + ZVOL off": lambda r: ((r["br"] is not None and r["br"] >= 0) or r["track"] == "UP_ZVOL_GATE"),
    "R2 or (hour9-11 & btc60>=0)": lambda r: ((r["br"] is not None and r["br"] >= 0) or (9 <= r["kst_hour"] <= 11)),
}
OUT["rules"] = [eval_rule(k, v) for k, v in rules.items()]

# ── 7. 극단 꼬리 상세 (worst 15)
worst = sorted(D, key=lambda r: r["pnl_pct"])[:15]
OUT["worst15"] = [{k: r[k] for k in ("id", "track", "symbol", "entry_ts", "exit_ts", "pnl_pct", "exit_reason",
                                     "mfe_pct", "mae_pct", "blk", "br", "bh", "kst_hour", "ledger_label", "recv_lag_sec")} for r in worst]

# ── 8. MAE 기준 손절 프록시: 120분 만기 손실 중 MAE<=-3 인 건
to = [r for r in D if str(r.get("exit_reason") or "").startswith("120") and r["pnl_pct"] <= -3 and r.get("mae_pct") is not None]
OUT["timeout_tail"] = {"n": len(to), "sum": round(float(sum(r["pnl_pct"] for r in to)), 1),
                       "mae_le3_n": int(sum(1 for r in to if r["mae_pct"] <= -3)),
                       "mae_le3_sum": round(float(sum(r["pnl_pct"] for r in to if r["mae_pct"] <= -3)), 1),
                       "mfe_pos_n": int(sum(1 for r in to if (r.get("mfe_pct") or 0) > 0.5))}

# ── 9. 10:58 이후 추가 청산 23건
new = sorted([r for r in D if (r.get("settled_at") or "") >= "2026-11-28T10:54:11"], key=lambda r: r["settled_at"])
p_new = np.array([r["pnl_pct"] for r in new])
OUT["new_settlements"] = {"n": len(new), "wins": int((p_new > 0).sum()), "sum": round(float(p_new.sum()), 2),
                          "rows": [{k: r[k] for k in ("id", "symbol", "entry_ts", "exit_ts", "settled_at", "pnl_pct", "exit_reason", "blk")} for r in new]}

# ── 10. 두 신규 청산건
two = {r["id"]: r for r in D if r["id"] in ("UP_ZVOL_GATE-00097", "UPBIT_GEN3-01696")}
OUT["two_trades"] = two

json.dump(OUT, open("<WORKSPACE>/research/.p102_audit/analysis.json", "w"), ensure_ascii=False, indent=1)

# 콘솔 요약
print("overall", OUT["overall"])
print("tail<=-3", OUT["tail_le3"])
print("tail<=-4", OUT["tail_le4"])
print("rest", OUT["rest_gt3"])
print("fisher", OUT["fisher_r2_tail_vs_rest"])
print("r2 effect all", OUT["r2_effect_all"])
print("r2 effect tail", OUT["r2_effect_tail_le3"])
print("boot CI", OUT["r2_blocked_minus_kept_ci95"], OUT["r2_blocked_minus_kept_point"])
print("feat", OUT["feature_compare"])
print("cat", OUT["cat_compare"])
print("logit", OUT["logit"])
print("auc", OUT["single_feature_auc"])
for r in OUT["rules"]:
    print("rule", r["rule"], r["block_rate"], r["blocked_sum"], r["blocked_tail_n"], r["kept_sum"], r["kept_mean"], r["delta_mean"])
print("new", OUT["new_settlements"]["n"], OUT["new_settlements"]["wins"], OUT["new_settlements"]["sum"])
print("timeout tail", OUT["timeout_tail"])
