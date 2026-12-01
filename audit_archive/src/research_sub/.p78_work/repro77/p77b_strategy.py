#!/usr/bin/env python3
"""P77 트랙B 3단계 — 예측공식 × 매매실행 분리 경쟁(모의 포트폴리오).

- 예측공식: 패턴 단독(P1~P5), 기준선(GEN3/ZVOL/GEN16/S3), 로지스틱 결합(LR)
- 실행규칙: X1 60분 고정 / X1b 120분 고정 / X2 TP2-SL1.5 / X2b TP3-SL2 / X3 변동성 동적
- 포트폴리오: 3슬롯(자본 1/3씩), 종목당 60분 쿨다운, 동시보유 상한, (옵션) 일일 상한
산출물: out/strategy_<M>_<mode>.json, out/ledger_rows.json(전 시장 누적)
"""
import json
import os
import sys
import numpy as np
import polars as pl
from sklearn.linear_model import LogisticRegression
from sklearn.preprocessing import StandardScaler
from sklearn.metrics import roc_auc_score, average_precision_score

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from p77b_common import PATTERNS, BASELINES, FEATURE_COLS, TARGETS

OUT = "<WORKSPACE>/research/.p78_work/repro77/out"
RULES = ["x1_h30", "x1_h60", "x1_h120", "x2_tp2_sl1.5_h120", "x2b_tp3_sl2_h120", "x3_vol_tp_sl_h60"]
SLOTS = 3
SYM_COOLDOWN = 3600
BASE_BY_MARKET = {"UP": ["B_GEN3", "B_ZVOL"], "KR": ["B_S3", "B_GEN3"], "US": ["B_GEN16", "B_S3"]}


def boot_ci(x, reps=4000, seed=7717):
    x = np.asarray(x, float)
    x = x[np.isfinite(x)]
    if len(x) < 5:
        return (None, None)
    rng = np.random.default_rng(seed)
    ms = np.array([x[rng.integers(0, len(x), len(x))].mean() for _ in range(reps)])
    return (round(float(np.percentile(ms, 2.5)), 4), round(float(np.percentile(ms, 97.5)), 4))


def simulate(trades, rule, slots=SLOTS, cooldown=SYM_COOLDOWN, daily_cap=None, day_sec=86400, off=0):
    """trades: dict(symbol, ts, score, <rule>) — 시간순 슬롯 배정."""
    tr = sorted(trades, key=lambda r: (-r["score"], r["ts"]))
    tr = sorted(tr, key=lambda r: r["ts"])
    open_until = []      # (exit_ts) per slot
    last_entry = {}
    day_count = {}
    filled, skipped_slot, skipped_cd, skipped_cap = [], 0, 0, 0
    for r in tr:
        v = r.get(rule)
        if v is None or not np.isfinite(v):
            continue
        t = r["ts"]
        # 슬롯 해제
        open_until = [x for x in open_until if x > t]
        if r["symbol"] in last_entry and t - last_entry[r["symbol"]] < cooldown:
            skipped_cd += 1
            continue
        day = (t + off) // day_sec
        if daily_cap is not None and day_count.get(day, 0) >= daily_cap:
            skipped_cap += 1
            continue
        if len(open_until) >= slots:
            skipped_slot += 1
            continue
        hold = r.get(rule.replace("x1", "x1") + "_hold_min")
        hold_min = r.get("x2_hold_min") if rule.startswith("x2") else (
            r.get("x3_hold_min") if rule.startswith("x3") else (30 if rule.endswith("h30") else (60 if rule.endswith("h60") else 120)))
        if hold_min is None or not np.isfinite(hold_min):
            hold_min = 60
        open_until.append(t + hold_min * 60)
        last_entry[r["symbol"]] = t
        day_count[day] = day_count.get(day, 0) + 1
        filled.append(dict(ts=t, symbol=r["symbol"], raw=float(v)))
    n = len(filled)
    res = dict(rule=rule, n_candidates=len(tr), n_filled=n,
               fill_rate=round(n / len(tr), 4) if tr else None,
               skipped_slot=skipped_slot, skipped_cooldown=skipped_cd, skipped_daily_cap=skipped_cap)
    if n == 0:
        return res
    net = np.array([f["raw"] for f in filled]) - 0.0   # 비용은 이미 차감된 값 사용
    res.update(mean_net=round(float(net.mean()), 4), sd=round(float(net.std(ddof=1)), 4) if n > 1 else None,
               win_rate=round(float((net > 0).mean()), 4),
               total_return=round(float(net.sum() / slots), 3),
               profit_factor=None if not (net < 0).any() else round(float(net[net > 0].sum() / -net[net < 0].sum()), 3),
               ci=boot_ci(net),
               top5_excluded_mean=round(float(np.sort(net)[:-5].mean()), 4) if n > 5 else None,
               sharpe_like=round(float(net.mean() / net.std(ddof=1) * np.sqrt(n)), 3) if n > 2 and net.std(ddof=1) > 0 else None)
    eq = np.cumsum(net / slots)      # 초기자본 대비 누적 수익률(%p)
    peak = np.maximum.accumulate(eq)
    res["mdd_pp"] = round(float((peak - eq).max()), 3)   # 초기자본 대비 %p
    res["equity_end"] = round(float(1 + eq[-1] / 100.0), 4)
    return res


def fit_logit(tag):
    smp = np.load(f"{OUT}/sample_{tag}.npz")
    cols = list(smp["cols"])
    meta = smp["meta"]
    X = np.column_stack([smp[c] for c in cols]).astype(np.float32)
    y60 = (meta[:, 2] >= 2.0).astype(int)
    y120 = (meta[:, 3] >= 2.0).astype(int)
    tr = meta[:, 4] == 1
    # 중앙값 대치 + 표준화
    med = np.nanmedian(np.where(tr[:, None], X, np.nan), axis=0)
    Xi = np.where(np.isfinite(X), X, med)
    sc = StandardScaler().fit(Xi[tr])
    Xs = sc.transform(Xi)
    m60 = LogisticRegression(max_iter=2000, C=0.5).fit(Xs[tr], y60[tr])
    m120 = LogisticRegression(max_iter=2000, C=0.5).fit(Xs[tr], y120[tr])
    p60 = m60.predict_proba(Xs[~tr])[:, 1]
    p120 = m120.predict_proba(Xs[~tr])[:, 1]
    info = dict(features=cols,
                auc_60_tr=round(float(roc_auc_score(y60[tr], m60.predict_proba(Xs[tr])[:, 1])), 4),
                auc_60_os=round(float(roc_auc_score(y60[~tr], p60)), 4),
                ap_60_os=round(float(average_precision_score(y60[~tr], p60)), 4),
                base_rate_os=round(float(y60[~tr].mean()), 4),
                auc_120_os=round(float(roc_auc_score(y120[~tr], p120)), 4),
                ap_120_os=round(float(average_precision_score(y120[~tr], p120)), 4),
                coef_60={c: round(float(w), 4) for c, w in zip(cols, m60.coef_[0])},
                n_train=int(tr.sum()), n_oos=int((~tr).sum()))
    return sc, med, m60, m120, cols, info


def score_rows(rows_sc, med, model, cols):
    X = np.column_stack([np.array([r.get(c) if r.get(c) is not None else np.nan for r in rows_sc], float)
                         for c in cols])
    Xi = np.where(np.isfinite(X), X, med)
    return model.predict_proba(rows_sc.transform(Xi))[:, 1]


def main(market, mode):
    tag = f"{market}_{mode}"
    base = json.load(open(f"{OUT}/baseline_{tag}.json"))
    cost = base["cost_pct"]
    df = pl.read_parquet(f"{OUT}/signals_{tag}.parquet")
    rows = df.to_dicts()
    sc, med, m60, m120, cols, linfo = fit_logit(tag)

    # 후보군 구성: 신호별 점수 부여
    cand = []
    for r in rows:
        d = dict(symbol=r["symbol"], ts=r["ts"], pattern=r["pattern"], is_train=bool(r["is_train"]))
        for rule in RULES:
            v = r.get(rule)
            d[rule] = None if v is None else round(float(v) - cost, 4)   # 비용 차감 순수익
        d["_raw"] = r
        cand.append(d)
    # 로지스틱 점수(모든 신호에 동일 모델 적용)
    allraw = [c["_raw"] for c in cand]
    X = np.column_stack([np.array([r.get(k) if r.get(k) is not None else np.nan for r in allraw], float) for k in cols])
    Xi = np.where(np.isfinite(X), X, med)
    lp60 = m60.predict_proba(sc.transform(Xi))[:, 1]
    lp120 = m120.predict_proba(sc.transform(Xi))[:, 1]
    for c, a, b in zip(cand, lp60, lp120):
        c["lr60"] = round(float(a), 5); c["lr120"] = round(float(b), 5)
    # 패턴 고정 스코어(단순 순위): P1>P2>P3>P5>P4, 기준선 동일
    rank = {p: 0.5 for p in PATTERNS + BASELINES}

    strategies = {}
    off = {"UP": 9 * 3600, "KR": 9 * 3600, "US": -5 * 3600}[market]

    def run(name, subset, score_key, rules=RULES, daily_cap=None, note=""):
        tr = [dict(x, score=x.get(score_key, 0.0)) for x in subset]
        out = dict(strategy=name, note=note, n_candidates=len(tr),
                   score_key=score_key, daily_cap=daily_cap, per_rule={},
                   train={}, oos={})
        for rule in rules:
            out["per_rule"][rule] = simulate(tr, rule, daily_cap=daily_cap, off=off)
            vals = np.array([x[rule] for x in tr if x.get(rule) is not None and np.isfinite(x[rule])], float)
            if len(vals):
                lo, hi = boot_ci(vals)
                out.setdefault("unconstrained", {})[rule] = dict(
                    n=int(len(vals)), mean_net=round(float(vals.mean()), 4),
                    win_rate=round(float((vals > 0).mean()), 4), ci=[lo, hi],
                    top5_excluded=round(float(np.sort(vals)[:-5].mean()), 4) if len(vals) > 5 else None)
            out["train"][rule] = simulate([x for x in tr if x["is_train"]], rule, daily_cap=daily_cap, off=off)
            oosr = [x for x in tr if not x["is_train"]]
            out["oos"][rule] = simulate(oosr, rule, daily_cap=daily_cap, off=off)
            if len(oosr) > 8:
                ts_sorted = sorted(x["ts"] for x in oosr)
                mid = ts_sorted[len(ts_sorted) // 2]
                for fi, sub in (("f1", [x for x in oosr if x["ts"] < mid]), ("f2", [x for x in oosr if x["ts"] >= mid])):
                    v = np.array([x[rule] for x in sub if x.get(rule) is not None and np.isfinite(x[rule])], float)
                    if len(v) >= 5:
                        out.setdefault("oos_folds", {}).setdefault(rule, {})[fi] = dict(
                            n=int(len(v)), mean_net=round(float(v.mean()), 4))
        strategies[name] = out

    # 1) 단일 패턴
    for p in PATTERNS:
        run(f"S_{p}", [c for c in cand if c["pattern"] == p], "score", note="패턴 단독, 점수=패턴 고정값")
    # 2) 기준선
    for b in BASE_BY_MARKET[market]:
        run(f"S_{b}", [c for c in cand if c["pattern"] == b], "score", note="동결/기존 기준선 규칙")
    # 3) 로지스틱 결합(모든 신호 후보에서 점수 상위만)
    cand_sorted = sorted(cand, key=lambda c: -c["lr60"])
    topk_frac = 0.25
    top = cand_sorted[:max(20, int(len(cand_sorted) * topk_frac))]
    run("S_LR_TOP25", top, "lr60", note="로지스틱 +2%/60분 확률, 상위 25%만 진입")
    top10 = cand_sorted[:max(10, int(len(cand_sorted) * 0.10))]
    run("S_LR_TOP10", top10, "lr60", note="로지스틱 상위 10%만 진입")
    # 4) 패턴 앙상블(모든 패턴 신호, 로지스틱 점수로 순위)
    run("S_PATTERN_ALL", [c for c in cand if c["pattern"] in PATTERNS], "lr60",
        note="P1~P5 전체 신호, 로지스틱 순위")
    # 5) 일일 상한 운영형
    run("S_PATTERN_ALL_CAP10", [c for c in cand if c["pattern"] in PATTERNS], "lr60",
        daily_cap=10, note="P1~P5 전체 + 일 10건 상한(운영 제약)")
    # 6) P4 회피 필터: 같은 종목 30분 내 P4 신호가 있으면 진입 금지
    p4_by_sym = {}
    for c in cand:
        if c["pattern"] == "P4_SQUEEZE_BREAKOUT":
            p4_by_sym.setdefault(c["symbol"], []).append(c["ts"])
    filt = []
    for c in cand:
        if c["pattern"] not in PATTERNS or c["pattern"] == "P4_SQUEEZE_BREAKOUT":
            continue
        lst = p4_by_sym.get(c["symbol"], [])
        if any(0 <= c["ts"] - t <= 1800 for t in lst):
            continue
        filt.append(c)
    run("S_PATTERN_NOP4", filt, "lr60", note="P1~P3·P5 + P4 최근 30분 발생 시 회피")

    # 개선 판정
    bench = {}
    for b in BASE_BY_MARKET[market]:
        s = strategies.get(f"S_{b}")
        if s:
            bench[b] = s["oos"].get("x1_h60", {}).get("mean_net")
    for name, s in strategies.items():
        best = None
        for rule, m in s["oos"].items():
            if m.get("n_filled", 0) >= 20 and m.get("mean_net") is not None:
                if best is None or m["mean_net"] > best[1]:
                    best = (rule, m["mean_net"], m)
        s["best_oos"] = None if best is None else dict(rule=best[0], mean_net=best[1],
                                                       ci=best[2].get("ci"), n=best[2].get("n_filled"))
        ok = bool(best and best[1] > 0 and best[2].get("ci") and best[2]["ci"][0] is not None
                  and best[2]["ci"][0] > 0)
        s["verdict"] = "IMPROVEMENT_VALIDATED" if ok else (
            "FORWARD_EVALUATING" if (best and best[1] > 0) else "REJECTED")
    out = dict(market=market, mode=mode, cost_pct=cost, slots=SLOTS, cooldown_sec=SYM_COOLDOWN,
               logistic=linfo, benchmarks=bench, strategies=strategies,
               split_date=base["split_date"])
    json.dump(out, open(f"{OUT}/strategy_{tag}.json", "w"), ensure_ascii=False, indent=1)
    print(f"[{tag}] AUC60 tr={linfo['auc_60_tr']} os={linfo['auc_60_os']} AP={linfo['ap_60_os']} base={linfo['base_rate_os']}")
    for name, s in strategies.items():
        b = s["best_oos"]
        print(f"  {name:22s} best={b['rule'] if b else None} net={b['mean_net'] if b else None} "
              f"ci={b['ci'] if b else None} n={b['n'] if b else 0} -> {s['verdict']}")


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
