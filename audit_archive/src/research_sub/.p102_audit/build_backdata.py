#!/usr/bin/env python3
"""P102 백데이터 생성 — gpt_98th_1248_audit_and_loss_tail_20261128.json (읽기 전용)."""
import json, collections
import numpy as np
from scipy import stats
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score, average_precision_score

BASE = "<WORKSPACE>"
D = json.load(open(f"{BASE}/research/.p102_audit/tail_dataset.json"))
E = json.load(open(f"{BASE}/research/.p102_audit/early_path.json"))
ST = f"{BASE}/scheduled-actions/📊-업비트-전진검증-채점/state"

for r in D:
    reg = r.get("regime") or {}
    r["br"] = reg.get("btc_ret_60m")
    r["br_src"] = "seed" if r["br"] is not None else None
    if r["br"] is None and r.get("btc_ret_60m_calc") is not None:
        r["br"] = r["btc_ret_60m_calc"]; r["br_src"] = "calc"
    r["bh"] = reg.get("breadth_60m")
    r["day"] = r["entry_ts"][:10]
    r["blk"] = None if r["br"] is None else r["br"] >= 0

P = np.array([r["pnl_pct"] for r in D])
tail = [r for r in D if r["pnl_pct"] <= -3]
rest = [r for r in D if r["pnl_pct"] > -3]

def block(sub):
    s = [r for r in sub if r["blk"] is not None]
    return len(s), sum(1 for r in s if r["blk"])

def boot(ga, gb, n=4000, seed=5):
    rng = np.random.default_rng(seed)
    days = sorted(set(ga) | set(gb))
    out = []
    for _ in range(n):
        pick = rng.choice(days, size=len(days), replace=True)
        x = np.concatenate([ga[d] for d in pick if d in ga])
        y = np.concatenate([gb[d] for d in pick if d in gb])
        out.append(x.mean() - y.mean())
    return [round(float(v), 3) for v in np.percentile(out, [2.5, 97.5])]

def dayg(sub, flag=None):
    g = collections.defaultdict(list)
    for r in sub:
        if flag is None or r["blk"] is flag:
            g[r["day"]].append(r["pnl_pct"])
    return {k: np.array(v) for k, v in g.items()}

OUT = {}

# ── 감사 원본
status = json.load(open(f"{BASE}/tmp/p98/status_1058.json"))
latest = json.load(open(f"{BASE}/tmp/p98/latest_1058.json"))
OUT["audit_source"] = {
    "status_generated_at": status["generated_at"],
    "monitor_generated_at": latest["generated_at"],
    "up_research": {k: latest["markets"]["upbit"].get(k) for k in ("forward_closed", "forward_wins", "forward_sum_pnl_pct")},
    "up_tracks": {t["track"]: {"closed": t["closed"], "wins": t["wins"], "sum_pnl_pct": t["sum_pnl_pct"]}
                  for t in status["forward_tracks"] if t["market"] == "upbit"},
    "research_snapshot_at": latest["totals"].get("research_snapshot_at"),
    "research_cache_age_sec": latest["totals"].get("research_cache_age_sec"),
    "forward_research_delta": latest["totals"].get("forward_research_delta"),
    "micro": status["markets"]["upbit"].get("micro"),
    "candles": {m: status["markets"][m].get("candles_1m") for m in ("upbit", "kr", "us")},
    "candles_total": status["totals"].get("candles_1m"),
    "us_unified": status["totals"].get("us_unified_candles_1m"),
    "forward_signals": status["totals"].get("forward_signals"),
}

# 10:13:38 스냅숏(=감사의 '직전') 확인값
OUT["audit_source"]["prior_snapshot"] = {"generated_at": "2026-11-28T10:28:52+09:00",
                                         "research_snapshot_at": "2026-11-28T10:13:38+09:00",
                                         "up_closed": 1712, "up_wins": 763, "up_sum_pnl_pct": -66.610}
OUT["audit_source"]["transition_snapshot"] = {"generated_at": "2026-11-28T10:34:07+09:00",
                                              "research_snapshot_at": "2026-11-28T10:33:33+09:00",
                                              "up_closed": 1714, "up_wins": 763, "up_sum_pnl_pct": -74.816}

# ── 2건
two = {r["id"]: r for r in D if r["id"] in ("UP_ZVOL_GATE-00097", "UPBIT_GEN3-01696")}
detail = {}
led = {}
for f in ("forward_trades_gen3.json", "forward_trades_zvol.json"):
    d = json.load(open(f"{ST}/{f}"))
    for t in d["closed"]:
        led[t["id"]] = t
for tid, r in two.items():
    t = led[tid]
    detail[tid] = {
        "track": t["track"], "symbol": t["symbol"],
        "signal_bar_ts": t.get("signal_bar_ts"), "decision_at": t.get("decision_at"),
        "recv_lag_sec": t.get("recv_lag_sec"), "entry_ts": t["entry_ts"], "entry_delay_sec": t.get("entry_delay_sec"),
        "entry_price": t.get("entry_price"), "net_entry_price": t.get("net_entry_price"),
        "exit_ts": t.get("exit_ts"), "exit_price": t.get("exit_price"), "exit_reason": t.get("exit_reason"),
        "pnl_pct": t.get("pnl_pct"), "mfe_pct": t.get("mfe_pct"), "mae_pct": t.get("mae_pct"),
        "hold_sec": t.get("hold_sec"), "roundtrip_cost_pct": t.get("roundtrip_cost_pct"),
        "ledger_label": t.get("ledger_label"), "recommendable": t.get("recommendable"),
        "settled_at": t.get("settled_at"),
        "btc_ret_60m": r["br"], "btc60_src": r["br_src"], "breadth_60m": r["bh"],
        "r2_block": (r["blk"] if r["blk"] is not None else None),
    }
OUT["two_trades"] = {"sum_pnl_pct": round(sum(v["pnl_pct"] for v in detail.values()), 3),
                     "wins": sum(1 for v in detail.values() if v["pnl_pct"] > 0),
                     "cumulative_diff_reported": -8.206, "rows": detail}

# ── 10:53:50 이후 정산
rows = []
for f in ("forward_trades_gen3.json", "forward_trades_zvol.json"):
    d = json.load(open(f"{ST}/{f}"))
    for t in d["closed"]:
        if t.get("status") == "closed":
            rows.append(t)
for line in open(f"{ST}/forward_trades_closed_archive.jsonl"):
    t = json.loads(line)
    if t.get("status") == "closed":
        rows.append(t)
new = sorted([r for r in rows if (r.get("settled_at") or "") > "2026-11-28T10:53:50"], key=lambda r: r["settled_at"])
npn = np.array([r["pnl_pct"] for r in new])
OUT["post_audit_settlements"] = {
    "as_of": "2026-11-28T13:53+09:00",
    "n": len(new), "wins": int((npn > 0).sum()), "sum_pnl_pct": round(float(npn.sum()), 3),
    "ex_TPSDS": round(float(npn.sum() - 49.85), 3),
    "rows": [{k: r.get(k) for k in ("id", "symbol", "entry_ts", "exit_ts", "settled_at", "pnl_pct", "exit_reason")} for r in new],
}
OUT["ledger_now"] = {"as_of": "2026-11-28T13:53+09:00", "up_closed": 1740, "up_wins": 771,
                     "up_sum_pnl_pct": -38.245,
                     "tracks": {"UPBIT_GEN3": {"n_closed": 1641, "wins": 735, "sum_pnl_pct": -3.0921},
                                "UP_ZVOL_GATE": {"n_closed": 99, "wins": 36, "sum_pnl_pct": -35.1528}}}

# ── 2항 수치
OUT["audit_item2"] = {
    "up_reported_bars": 1245613,
    "up_live_count_star": 1013024,
    "up_live_count_sec": 5.139,
    "dashboard_count_budget_sec": 2.5,
    "up_sum_fetch_log_now": 1239173,
    "delta": 1239173 - 1013024,
    "delta_decomposition": {"markets_total": 304, "mismatch": 76, "positive_markets": 33, "positive_sum": 242680,
                            "negative_markets": 43, "negative_sum": -16531},
    "micro_at_audit": 52850, "micro_now": 62816, "micro_meta_rows": 62514,
    "micro_markets": 302, "micro_tick_symbols": 100, "micro_last_elapsed_s": 14.32, "micro_budget_hit": 0,
    "ledger_diff_at_audit": 1, "ledger_diff_reason": "research 캐시 10:53:50 이후 10:54:11 KRW-WLFI(−3.075) 정산 — tracks 1,749 vs research 1,748",
    "ledger_diff_now": 0,
    "cache_age_sec_at_audit": 301, "cache_ttl_sec": 1200, "cache_refresh_trigger_sec": 900,
    "scan_coverage": {"up": {"completed": 302, "target": 304, "pct": 99.3},
                      "us": {"completed": 1398, "target": 1400, "pct": 99.9},
                      "kr": {"completed": 0, "target": 3218, "note": "휴장 — 판정 면제"},
                      "public_analyzed_symbols": {"completed": 1700, "target": 4922, "pct": 34.5, "judged_pct": 99.8},
                      "actual_scan": {"up_scanned": 280, "up_dense": 258, "up_universe": 304,
                                      "us_scanned": 2449, "us_universe": 2449}},
    "kr_us_cached_counts": {"kr": 1691232, "us": 2471241, "verified_at": "2026-11-28T08:02"},
}

# ── 꼬리
def agg(sub):
    p = np.array([r["pnl_pct"] for r in sub])
    n, b = block(sub)
    return {"n": len(sub), "sum": round(float(p.sum()), 2), "mean": round(float(p.mean()), 4),
            "win_rate": round(float((p > 0).mean() * 100), 1),
            "r2_n": n, "r2_block_n": b, "r2_block_pct": round(b / n * 100, 1) if n else None,
            "zvol_n": sum(1 for r in sub if r["track"] == "UP_ZVOL_GATE"),
            "hour9_11_n": sum(1 for r in sub if 9 <= r["kst_hour"] <= 11),
            "btc60_mean": round(float(np.mean([r["br"] for r in sub if r["br"] is not None])), 3) if any(r["br"] is not None for r in sub) else None,
            "breadth_mean": round(float(np.mean([r["bh"] for r in sub if r["bh"] is not None])), 3) if any(r["bh"] is not None for r in sub) else None,
            "mfe_mean": round(float(np.mean([r["mfe_pct"] for r in sub if r["mfe_pct"] is not None])), 3) if any(r["mfe_pct"] is not None for r in sub) else None,
            "mae_mean": round(float(np.mean([r["mae_pct"] for r in sub if r["mae_pct"] is not None])), 3) if any(r["mae_pct"] is not None for r in sub) else None}

OUT["tail"] = {
    "sample_n": len(D), "sample_sum": round(float(P.sum()), 2), "sample_mean": round(float(P.mean()), 4),
    "gross_gain": round(float(P[P > 0].sum()), 1), "gross_loss": round(float(-P[P < 0].sum()), 1),
    "le3": agg(tail), "le4": agg([r for r in D if r["pnl_pct"] <= -4]),
    "le5": agg([r for r in D if r["pnl_pct"] <= -5]),
    "le6": agg([r for r in D if r["pnl_pct"] <= -6]),
    "rest": agg(rest),
    "worst100_share_of_gross_loss": round(float(-np.sort(P)[:100].sum() / (P[P < 0].sum() * -1) * 100), 1),
    "by_track": {tr: agg([r for r in D if r["track"] == tr]) for tr in ("UPBIT_GEN3", "UP_ZVOL_GATE")},
    "by_exit": {er: agg([r for r in tail if r["exit_reason"] == er]) for er in ("120분 만기", "SL", "SL(갭)")},
    "btc60_bins": [],
    "pnl_buckets": [{"range": f"{lo}~{hi}", **agg([r for r in D if lo < r["pnl_pct"] <= hi])}
                     for lo, hi in ((-100, -6), (-6, -5), (-5, -4), (-4, -3), (-3, -2), (-2, -1), (-1, 0), (0, 1), (1, 3), (3, 1000))],
    "hour_bins": [{"hour": h, **agg([r for r in D if r["kst_hour"] == h])} for h in range(24)],
}
bins = [-99, -0.5, -0.2, 0, 0.2, 0.5, 99]
for lo, hi in zip(bins[:-1], bins[1:]):
    sub = [r for r in D if r["br"] is not None and lo <= r["br"] < hi]
    a = agg(sub)
    a["range"] = f"{lo}~{hi}"
    OUT["tail"]["btc60_bins"].append(a)

# ── 진입 조건
def cmp_feat(key):
    a = [r[key] for r in tail if r.get(key) is not None]
    b = [r[key] for r in rest if r.get(key) is not None]
    if len(a) < 6 or len(b) < 6:
        return None
    u = stats.mannwhitneyu(a, b, alternative="two-sided")
    return {"tail_mean": round(float(np.mean(a)), 3), "rest_mean": round(float(np.mean(b)), 3),
            "tail_median": round(float(np.median(a)), 3), "rest_median": round(float(np.median(b)), 3),
            "p": float(f"{u.pvalue:.3e}"), "n_tail": len(a), "n_rest": len(b)}

def cmp_cat(fn):
    a = sum(1 for r in tail if fn(r)); b = sum(1 for r in rest if fn(r))
    f = stats.fisher_exact([[a, len(tail) - a], [b, len(rest) - b]])
    return {"tail_pct": round(a / len(tail) * 100, 1), "rest_pct": round(b / len(rest) * 100, 1),
            "odds_ratio": round(float(f.statistic), 2), "p": float(f"{f.pvalue:.3e}")}

OUT["entry_conditions"] = {
    "feature_compare": {k: cmp_feat(k) for k in ("br", "bh", "recv_lag_sec", "entry_delay_sec", "ret_60m_ledger", "intraday_pos_ledger", "turnover_60m_ledger")},
    "categorical": {"zvol": cmp_cat(lambda r: r["track"] == "UP_ZVOL_GATE"),
                    "hour9_11": cmp_cat(lambda r: 9 <= r["kst_hour"] <= 11),
                    "delayed_label": cmp_cat(lambda r: r["ledger_label"] == "delayed_observation")},
}

# 로지스틱 시간분할
def build(sub):
    X, y = [], []
    for r in sub:
        if r["br"] is None or r["bh"] is None:
            continue
        X.append([r["br"], r["bh"], 1.0 if r["track"] == "UP_ZVOL_GATE" else 0.0,
                  1.0 if 9 <= r["kst_hour"] <= 11 else 0.0,
                  (r.get("recv_lag_sec") or 0) / 60.0, (r.get("entry_delay_sec") or 0) / 60.0])
        y.append(1 if r["pnl_pct"] <= -3 else 0)
    return np.array(X), np.array(y)

tr = [r for r in D if r["day"] <= "2026-11-26"]; te = [r for r in D if r["day"] >= "2026-11-27"]
Xtr, ytr = build(tr); Xte, yte = build(te)
mu, sd = Xtr.mean(0), Xtr.std(0) + 1e-9
m = LogisticRegression(max_iter=3000, C=0.5).fit((Xtr - mu) / sd, ytr)
pr = m.predict_proba((Xte - mu) / sd)[:, 1]
thr = np.percentile(pr, 90); sel = pr >= thr
OUT["entry_conditions"]["logit"] = {
    "train_n": int(len(ytr)), "train_pos": int(ytr.sum()), "test_n": int(len(yte)), "test_pos": int(yte.sum()),
    "auc_test": round(float(roc_auc_score(yte, pr)), 3),
    "ap_test": round(float(average_precision_score(yte, pr)), 3),
    "base_rate_test": round(float(yte.mean()), 3),
    "top10pct_precision": round(float(yte[sel].mean()), 3), "top10pct_recall": round(float(yte[sel].sum() / yte.sum()), 3),
    "coef": {k: round(float(c), 3) for k, c in zip(["btc_ret_60m", "breadth_60m", "zvol", "hour9_11", "recv_lag_min", "entry_delay_min"], m.coef_[0])},
}
def auc(key, fn):
    xs, ys = [], []
    for r in D:
        v = fn(r)
        if v is None:
            continue
        xs.append(v); ys.append(1 if r["pnl_pct"] <= -3 else 0)
    return round(float(roc_auc_score(ys, xs)), 3)
OUT["entry_conditions"]["single_auc"] = {
    "btc_ret_60m": auc("br", lambda r: r["br"]),
    "breadth_60m": auc("bh", lambda r: r["bh"]),
    "zvol": auc("z", lambda r: 1.0 if r["track"] == "UP_ZVOL_GATE" else 0.0),
    "hour9_11": auc("h", lambda r: 1.0 if 9 <= r["kst_hour"] <= 11 else 0.0),
    "r2_block": auc("b", lambda r: (1.0 if r["blk"] else 0.0) if r["blk"] is not None else None),
    "turnover_60m_ledger": auc("t", lambda r: r.get("turnover_60m_ledger")),
    "intraday_pos_ledger": auc("i", lambda r: r.get("intraday_pos_ledger")),
    "day_range_pct_ledger": auc("d", lambda r: r.get("day_range_pct_ledger")),
    "ret_60m_ledger": auc("r", lambda r: r.get("ret_60m_ledger")),
}

# 거래대금 5분위 (원장 metrics 보유 1,642건)
tv = sorted([r for r in D if r.get("turnover_60m_ledger") is not None], key=lambda r: r["turnover_60m_ledger"])
q = []
for i in range(5):
    seg = tv[i * len(tv) // 5:(i + 1) * len(tv) // 5]
    p = np.array([r["pnl_pct"] for r in seg])
    q.append({"quintile": i + 1, "tv_from": round(seg[0]["turnover_60m_ledger"]), "tv_to": round(seg[-1]["turnover_60m_ledger"]),
              "n": len(seg), "mean": round(float(p.mean()), 3), "sum": round(float(p.sum()), 1),
              "win_rate": round(float((p > 0).mean() * 100), 1), "tail_n": int((p <= -3).sum()),
              "abs_mean": round(float(np.abs(p).mean()), 2), "best": round(float(p.max()), 1), "worst": round(float(p.min()), 1)})
OUT["entry_conditions"]["turnover_quintiles"] = q
CUT = tv[int(len(tv) * 0.8)]["turnover_60m_ledger"]
OUT["entry_conditions"]["turnover_q5_cutoff_krw"] = round(float(CUT))

# 후보 조합 (IS/OOS 분리)
def is_oos(fn):
    res = {}
    for lab, cond in (("IS", lambda r: r["day"] <= "2026-11-26"), ("OOS", lambda r: r["day"] >= "2026-11-27")):
        s = [r for r in D if cond(r)]
        k = [r for r in s if not fn(r)]; b = [r for r in s if fn(r)]
        kp = np.array([r["pnl_pct"] for r in k]); bp = np.array([r["pnl_pct"] for r in b])
        res[lab] = {"kept_n": len(k), "kept_mean": round(float(kp.mean()), 4), "blocked_n": len(b),
                    "blocked_mean": round(float(bp.mean()), 3), "diff": round(float(kp.mean() - bp.mean()), 3),
                    "tail_n": int((bp <= -3).sum())}
    return res

OUT["entry_conditions"]["candidates"] = {
    "turnoverQ5 & btc60>=0": is_oos(lambda r: (r.get("turnover_60m_ledger") or 0) >= CUT and r["br"] is not None and r["br"] >= 0),
    "hour9-11 & btc60>=0": is_oos(lambda r: 9 <= r["kst_hour"] <= 11 and r["br"] is not None and r["br"] >= 0),
    "R2 btc60>=0": is_oos(lambda r: r["br"] is not None and r["br"] >= 0),
    "turnoverQ5": is_oos(lambda r: (r.get("turnover_60m_ledger") or 0) >= CUT),
    "hour9_11": is_oos(lambda r: 9 <= r["kst_hour"] <= 11),
    "zvol_off": is_oos(lambda r: r["track"] == "UP_ZVOL_GATE"),
}

# ── R2
tab = [[sum(1 for r in tail if r["blk"]), len([r for r in tail if r["blk"] is not None]) - sum(1 for r in tail if r["blk"])],
       [sum(1 for r in rest if r["blk"]), len([r for r in rest if r["blk"] is not None]) - sum(1 for r in rest if r["blk"])]]
f = stats.fisher_exact(tab)
kept = [r for r in D if r["blk"] is False]; blkd = [r for r in D if r["blk"] is True]
OUT["r2_gate"] = {
    "coverage_n": len(kept) + len(blkd),
    "block_rate_pct": round(len(blkd) / (len(kept) + len(blkd)) * 100, 1),
    "blocked": agg(blkd), "kept": agg(kept),
    "fisher_tail_vs_rest": {"table": tab, "odds_ratio": round(float(f.statistic), 3), "p": float(f"{f.pvalue:.3e}")},
    "tail_pass_through": {"n": len([r for r in tail if r["blk"] is False]),
                          "sum": round(float(sum(r["pnl_pct"] for r in tail if r["blk"] is False)), 2)},
    "diff_CI95": boot(dayg(blkd), dayg(kept)),
    "block_by_bin": [],
}
edges = [-100, -5, -4, -3, -2, -1, 0, 1, 3, 1000]
for lo, hi in zip(edges[:-1], edges[1:]):
    sub = [r for r in D if r["blk"] is not None and lo < r["pnl_pct"] <= hi]
    if sub:
        OUT["r2_gate"]["block_by_bin"].append({"range": f"{lo}~{hi}", "n": len(sub),
                                               "block_pct": round(float(np.mean([r["blk"] for r in sub]) * 100), 1),
                                               "sum": round(float(sum(r["pnl_pct"] for r in sub)), 1)})

def rule_eval(name, fn):
    k = [r for r in D if not fn(r)]; b = [r for r in D if fn(r)]
    kp = np.array([r["pnl_pct"] for r in k]); bp = np.array([r["pnl_pct"] for r in b])
    return {"rule": name, "blocked_n": len(b), "block_rate_pct": round(len(b) / len(D) * 100, 1),
            "blocked_sum": round(float(bp.sum()), 1), "blocked_tail_n": int((bp <= -3).sum()),
            "blocked_tail_sum": round(float(bp[bp <= -3].sum()), 1), "blocked_win_sum": round(float(bp[bp > 0].sum()), 1),
            "kept_n": len(k), "kept_sum": round(float(kp.sum()), 1), "kept_mean": round(float(kp.mean()), 4),
            "delta_mean": round(float(kp.mean() - P.mean()), 4),
            "diff_CI95": boot(dayg(b), dayg(k))}

OUT["r2_gate"]["rules"] = [
    rule_eval("R2 btc60>=0 (등록 규칙)", lambda r: r["br"] is not None and r["br"] >= 0),
    rule_eval("R2 btc60>=0.1", lambda r: r["br"] is not None and r["br"] >= 0.1),
    rule_eval("R2 btc60>=0.2", lambda r: r["br"] is not None and r["br"] >= 0.2),
    rule_eval("R1 breadth>=0.4", lambda r: r["bh"] is not None and r["bh"] >= 0.4),
    rule_eval("R4 (R1 or R2)", lambda r: (r["bh"] is not None and r["bh"] >= 0.4) or (r["br"] is not None and r["br"] >= 0)),
    rule_eval("hour 9-11 off", lambda r: 9 <= r["kst_hour"] <= 11),
    rule_eval("ZVOL off", lambda r: r["track"] == "UP_ZVOL_GATE"),
    rule_eval("hour9-11 & btc60>=0", lambda r: 9 <= r["kst_hour"] <= 11 and r["br"] is not None and r["br"] >= 0),
    rule_eval("R2 or hour9-11", lambda r: (r["br"] is not None and r["br"] >= 0) or 9 <= r["kst_hour"] <= 11),
]

# shadow 상태
sh = json.load(open(f"{BASE}/scheduled-actions/🔬-p100-장세게이트-r2-shadow/state/p100_reg_gate_r2_shadow.json"))
fw = sh["stats"]["forward"]
OUT["r2_gate"]["shadow"] = {
    "last_tick_at": sh["last_tick_at"], "tick_count": sh["tick_count"], "tier": sh["tier"],
    "forward_obs": fw["n_obs"], "forward_closed": fw["n_closed"], "forward_blocked": fw["n_blocked"],
    "forward_block_rate": fw["block_rate"], "A": fw["A"], "B": fw["B"], "blocked": fw["blocked"],
    "A_excl_TP_usds": round(float(fw["A"]["sum_pct"] - 49.85), 2),
    "A_mean_excl_TP_usds": round(float((fw["A"]["sum_pct"] - 49.85) / (fw["A"]["n"] - 1)), 4),
    "retro_summary": sh["retro_summary"],
    "btc60_forward_share_ge0": 0.691,
    "note": "전진 차단율 96.6%는 오늘 08~11시 BTC 60분이 93~100% 양수였던 표본 특성. 특징값 4건 독립 재계산 일치.",
}

# ── 청산측
have = [r for r in D if r.get("mae_pct") is not None]
base = sum(r["pnl_pct"] for r in have)
sl = []
for T in (2.0, 2.5, 3.0, 3.5, 4.0):
    new = [min(r["pnl_pct"], -(T + 0.15)) if r["mae_pct"] <= -T else r["pnl_pct"] for r in have]
    sl.append({"stop_pct": -T, "triggered": sum(1 for r in have if r["mae_pct"] <= -T),
               "sum_before": round(base, 1), "sum_after": round(float(sum(new)), 1),
               "delta": round(float(sum(new) - base), 1)})
Ee = [x for x in E if x["r30"] is not None and x["r15"] is not None and x["r5"] is not None]
bs = sum(x["pnl_pct"] for x in Ee)
early = []
for name, fn in {
    "30분 −2% 이하 청산": lambda x: x["r30"] <= -2,
    "30분 −3% 이하 청산": lambda x: x["r30"] <= -3,
    "30분 −2% & 30분까지 고점 <+0.3%": lambda x: x["r30"] <= -2 and max(x["r5"], x["r15"], x["r30"]) < 0.3,
    "60분 −2% 이하 청산": lambda x: x["r60"] is not None and x["r60"] <= -2,
}.items():
    t = [x for x in Ee if fn(x)] if "60분" not in name else [x for x in E if x["r60"] is not None and x["r60"] <= -2]
    sub = Ee if "60분" not in name else [x for x in E if x["r60"] is not None]
    b = sum(x["pnl_pct"] for x in sub)
    new = b - sum(x["pnl_pct"] for x in t) + sum(x["r30"] if "30분" in name else x["r60"] for x in t)
    early.append({"rule": name, "triggered": len(t), "base_sum": round(b, 1), "sum_after": round(float(new), 1),
                  "delta": round(float(new - b), 1)})
OUT["exit_side"] = {
    "fixed_stop_mae_proxy": {"n_with_mae": len(have), "base_sum": round(base, 1), "rows": sl},
    "early_exit": {"n_with_path": len(Ee), "base_sum": round(bs, 1), "rows": early},
    "deep_tail_path": {"deep_le4_n": 44, "share_r30_le_minus2": 54.5, "winner_share_r30_le_minus2": 1.6,
                       "auc_r30_deep": 0.837, "auc_r60_deep": 0.892},
    "timeout_tail_mae": {"n": 105, "mae_le3": 98, "note": "120분 만기 꼬리 99건 중 98건이 −3%를 지나갔다"},
}

json.dump({**OUT, "verdict": {
    "audit_two_trades": "identified: UP_ZVOL_GATE-00097 (-3.145) + UPBIT_GEN3-01696 (-5.060) = -8.205",
    "tail_le3": "156/1737 (9.0%), -679.31%p, 46.6% of gross loss",
    "tail_predictable": "partial: time-split logit AUC 0.793, top-10% precision 36% vs base 8.5%",
    "r2_tail_capture": "52.6% (82/156); 74 tail trades pass through = -310.91%p",
    "r2_book_effect": "+0.074%/trade point estimate, day-block CI [-0.505, +0.100] (not significant)",
    "r2_on_two_trades": "both blocked (btc60 +0.260 / +0.156)",
    "exit_side": "fixed stop and early exit all worsen (stop -3%: -33.4 -> -257.7)",
    "action": "no promotion, no change; shadow only; add tail-capture metric next round",
}}, open(f"{BASE}/research/evaluation_summaries/gpt_98th_1248_audit_and_loss_tail_20261128.json", "w"),
          ensure_ascii=False, indent=1)
print("written")
print(json.dumps(OUT["r2_gate"]["rules"], ensure_ascii=False)[:1500])
print(json.dumps(OUT["exit_side"], ensure_ascii=False)[:1200])
