#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P78 3단계 — 전략 경쟁(사후 최고규칙 선택 금지 · 학습기간 고정 임계값 · 자본잔고 포트폴리오).

P0-D 준수
  · 청산규칙은 **사전 고정**(PRIMARY_RULE=TP2/SL1.5/120분). 모든 규칙을 보고하되 판정은 primary만.
  · 점수 임계값은 **학습구간에서만** 산출(q80/q90)하고 검증구간에 그대로 적용.
  · 상위 25%/10% 사후 전체정렬 금지 → ① 고정 임계값 ② 당일 현재까지 관측된 후보 중 순차 상위K.
  · 상태는 HISTORICAL_EVALUATED(과거분할) 이며 SHADOW_REGISTERED/FORWARD_* 는 미실행(예약 대기).
포트폴리오
  · 초기자본 100, 슬롯 3(자본 1/3), 청산시각 기준 슬롯 반환, 자본잔고 복리, MDD는 자본곡선 기준.
  · 거래별 손익률 합계와 포트폴리오 수익률을 분리 보고.
산출: out/strategy_<tag>.json
"""
from __future__ import annotations

import argparse
import json
import os
import sys

import numpy as np
import polars as pl
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score, average_precision_score
from sklearn.preprocessing import StandardScaler

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p78_common as C

OUT = "<WORKSPACE>/research/.p78_work/out"
SLOTS = 3
COOLDOWN = 3600
E0 = 100.0


def fit_lr(tag):
    smp = np.load(f"{OUT}/sample_{tag}.npz")
    cols = list(smp["cols"])
    X = np.column_stack([smp[c] for c in cols]).astype(np.float64)
    meta = smp["meta"]
    tr = meta[:, 4] == 1
    y60 = (meta[:, 2] >= 2.0).astype(int)
    y120 = (meta[:, 3] >= 2.0).astype(int)
    ok60 = np.isfinite(meta[:, 2]); ok120 = np.isfinite(meta[:, 3])
    med = np.nanmedian(np.where(tr[:, None], X, np.nan), axis=0)
    med = np.where(np.isfinite(med), med, 0.0)
    Xi = np.where(np.isfinite(X), X, med)
    sc = StandardScaler().fit(Xi[tr])
    ml = LogisticRegression(max_iter=3000, C=0.5)
    ml.fit(sc.transform(Xi[tr & ok60]), y60[tr & ok60])
    m2 = LogisticRegression(max_iter=3000, C=0.5)
    m2.fit(sc.transform(Xi[tr & ok120]), y120[tr & ok120])
    p_tr = ml.predict_proba(sc.transform(Xi[tr]))[:, 1]
    p_os = ml.predict_proba(sc.transform(Xi[~tr]))[:, 1]
    ytr = y60[tr]; yos = y60[~tr]
    info = dict(features=cols, n_train=int(tr.sum()), n_oos=int((~tr).sum()),
                auc_tr=round(float(roc_auc_score(ytr, p_tr)), 4) if len(set(ytr)) > 1 else None,
                auc_os=round(float(roc_auc_score(yos, p_os)), 4) if len(set(yos)) > 1 else None,
                ap_os=round(float(average_precision_score(yos, p_os)), 4) if len(set(yos)) > 1 else None,
                base_rate_tr=round(float(ytr.mean()), 4), base_rate_os=round(float(yos.mean()), 4),
                auc_120_os=None, ap_120_os=None,
                coef={c: round(float(w), 4) for c, w in zip(cols, ml.coef_[0])})
    p120_os = m2.predict_proba(sc.transform(Xi[~tr]))[:, 1]
    y120os = y120[~tr]
    if len(set(y120os[np.isfinite(meta[~tr, 3])])) > 1:
        okm = np.isfinite(meta[~tr, 3])
        info["auc_120_os"] = round(float(roc_auc_score(y120os[okm], p120_os[okm])), 4)
        info["ap_120_os"] = round(float(average_precision_score(y120os[okm], p120_os[okm])), 4)
    return sc, med, ml, m2, cols, info, meta, p_tr


def score(rows, sc, med, model, cols):
    X = np.column_stack([np.array([np.nan if r.get(c) is None else float(r[c]) for r in rows], float)
                         for c in cols])
    Xi = np.where(np.isfinite(X), X, med)
    return model.predict_proba(sc.transform(Xi))[:, 1]


def portfolio(trades, rule, slots=SLOTS, cooldown=COOLDOWN, daily_cap=None, off=0,
              cost=None, delay=None, start_ts=None):
    """자본잔고 기반 포트폴리오. trades: dict(symbol, entry_ts, exit_ts, net, score)."""
    ts_key = "entry_ts"
    tr = [t for t in trades if t.get(rule) is not None and np.isfinite(t[rule])]
    tr.sort(key=lambda t: (t[ts_key], -t["score"]))
    open_until = []
    last = {}
    daycnt = {}
    filled, skip = [], dict(slot=0, cooldown=0, cap=0, nots=False)
    for t in tr:
        if t["exit_ts"] is None or not np.isfinite(t["exit_ts"]):
            skip["nots"] += 1
            continue
        ent = t[ts_key]
        open_until = [x for x in open_until if x > ent]
        if t["symbol"] in last and ent - last[t["symbol"]] < cooldown:
            skip["cooldown"] += 1
            continue
        day = (ent + off) // 86400
        if daily_cap is not None and daycnt.get(day, 0) >= daily_cap:
            skip["cap"] += 1
            continue
        if len(open_until) >= slots:
            skip["slot"] += 1
            continue
        open_until.append(t["exit_ts"])
        last[t["symbol"]] = ent
        daycnt[day] = daycnt.get(day, 0) + 1
        filled.append(t)
    n = len(filled)
    res = dict(rule=rule, n_candidates=len(tr), n_sent=len(tr), n_filled=n,
               fill_rate=round(n / len(tr), 4) if tr else None, skipped=skip)
    if n == 0:
        return res
    # 자본곡선(청산시각 순)
    eq = E0
    peak = E0
    mdd = 0.0
    curve = []
    nets = []
    for t in sorted(filled, key=lambda x: x["exit_ts"]):
        notional = eq / slots
        pnl = notional * t[rule] / 100.0
        eq += pnl
        nets.append(t[rule])
        peak = max(peak, eq)
        mdd = max(mdd, (peak - eq) / peak * 100.0)
        curve.append((t["exit_ts"], round(eq, 4)))
    nets = np.array(nets, float)
    lo, hi, _ = C.boot_ci(nets)
    n_amb = int(sum(1 for t in filled if t.get("_ambig")))
    alt_gain = sum((t.get("_net_alt") or 0.0) - t[rule] for t in filled if t.get("_ambig"))
    res.update(mean_net=round(float(nets.mean()), 4),
               sd=round(float(nets.std(ddof=1)), 4) if n > 1 else None,
               win_rate=round(float((nets > 0).mean()), 4), ci=[lo, hi],
               sum_trade_nets=round(float(nets.sum()), 3),
               net_per_sent=round(float(nets.sum()) / len(tr), 4) if tr else None,
               win_rate_sent=round(float((nets > 0).sum()) / len(tr), 4) if tr else None,
               n_ambiguous=n_amb,
               share_ambiguous=round(n_amb / n, 4) if n else None,
               sum_alt_gain_if_tp_first=round(float(alt_gain), 4) if n_amb else None,
               portfolio_return_pct=round((eq / E0 - 1.0) * 100.0, 4),
               equity_end=round(eq, 4), mdd_pct=round(mdd, 4),
               profit_factor=None if not (nets < 0).any() else round(float(nets[nets > 0].sum() / -nets[nets < 0].sum()), 3),
               top5_excluded=round(float(np.sort(nets)[:-5].mean()), 4) if n > 5 else None,
               hold_median_min=(float(np.median([t["hold"] for t in filled
                                                 if t.get("hold") is not None])) if any(
                   t.get("hold") is not None for t in filled) else None),
               n_symbols=len({t["symbol"] for t in filled}))
    return res


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("tag")
    args = ap.parse_args()
    tag = args.tag
    base = json.load(open(f"{OUT}/baseline_{tag}.json"))
    market = base["market"]
    off = C.MARKETS[market]["offset"]
    df = C.read_signals(tag, OUT)
    keep_cols = (["symbol", "entry_ts", "is_train", "pattern", "family"]
                 + [c for c in C.FEATURE_COLS if c in df.columns]
                 + [f"{r}_net" for r in C.RULE_NAMES] + [f"{r}_exit_ts" for r in C.RULE_NAMES]
                 + [f"{r}_hold" for r in C.RULE_NAMES]
                 + ["primary_net_d1", "primary_exit_ts_d1", "primary_hold_d1"])
    rows = df.select([c for c in keep_cols if c in df.columns]).to_dicts()
    del df
    cost = base["cost_pct"]
    sc, med, m60, m120, cols, linfo, meta, _ = fit_lr(tag)

    # 후보군: P1~P5 + 신규공식(평가 대상) / 기준선은 비교 전용
    kinds = {"pattern": [r for r in rows if r["family"] == "pattern"],
             "new": [r for r in rows if r["family"] == "new"],
             "baseline": [r for r in rows if r["family"] == "baseline"]}
    for k in kinds:
        if kinds[k]:
            p = score(kinds[k], sc, med, m60, cols)
            for r, v in zip(kinds[k], p):
                r["lr60"] = float(v)

    # 학습구간에서만 임계값 고정
    tr_pat = [r for r in kinds["pattern"] if r["is_train"]]
    tr_scores = np.array([r["lr60"] for r in tr_pat]) if tr_pat else np.array([])
    thr = {}
    if tr_scores.size >= 50:
        thr = dict(q70=float(np.quantile(tr_scores, 0.70)),
                   q80=float(np.quantile(tr_scores, 0.80)),
                   q90=float(np.quantile(tr_scores, 0.90)))
    else:
        thr = dict(q70=None, q80=None, q90=None)

    def prep(r, delay=False):
        rule = C.PRIMARY_RULE
        if delay:
            raw = r.get("primary_net_d1")
            d = dict(symbol=r["symbol"], entry_ts=r["entry_ts"], exit_ts=r.get("primary_exit_ts_d1"),
                     hold=r.get("primary_hold_d1"), score=r["lr60"], is_train=bool(r["is_train"]),
                     pattern=r["pattern"], family=r["family"], raw_primary=r.get(f"{rule}_net"))
            d[rule] = None if raw is None else float(raw) - cost
            return d
        raw = r.get(f"{rule}_net")
        d = dict(symbol=r["symbol"], entry_ts=r["entry_ts"], exit_ts=r.get(f"{rule}_exit_ts"),
                 hold=r.get(f"{rule}_hold"), score=r["lr60"], is_train=bool(r["is_train"]),
                 pattern=r["pattern"], family=r["family"], raw_primary=raw)
        for rr in C.RULE_NAMES:
            v = r.get(f"{rr}_net")
            d[rr] = None if v is None else float(v) - cost
        d[rule] = None if raw is None else float(raw) - cost
        d["_ambig"] = bool(r.get(f"{rule}_ambig"))
        a = r.get(f"{rule}_net_alt")
        d["_net_alt"] = None if a is None else float(a) - cost
        return d

    def run(name, subset, note, rules=(C.PRIMARY_RULE,), delay=False):
        tr = [prep(r, delay) for r in subset]
        out = dict(strategy=name, note=note, n_candidates=len(tr), per_rule={},
                   is_historical_oos_candidate=False)
        for rule in rules:
            out["per_rule"][rule] = portfolio(tr, rule, off=off)
        # 학습/검증 분리
        tr_train = [t for t in tr if t["is_train"]]
        tr_oos = [t for t in tr if not t["is_train"]]
        out["train"] = portfolio(tr_train, C.PRIMARY_RULE, off=off) if tr_train else None
        out["oos"] = portfolio(tr_oos, C.PRIMARY_RULE, off=off) if tr_oos else None
        # 비용 스트레스 1.0% — 거래별 원수익에서 1.00% 차감(사전 고정 동일규칙)
        oos_c = []
        for t in tr_oos:
            q = dict(t)
            v = t.get("raw_primary")
            q[C.PRIMARY_RULE] = None if v is None else float(v) - 1.00
            oos_c.append(q)
        out["oos_cost_1p0"] = portfolio(oos_c, C.PRIMARY_RULE, off=off) if oos_c else None
        # 참고용: 모든 사전 정의 규칙의 검증구간 성과(판정에는 primary만 사용)
        out["oos_all_rules"] = {rr: portfolio([dict(t) for t in tr_oos], rr, off=off)
                                for rr in C.RULE_NAMES}
        # 체결 1봉 지연 스트레스(검증구간, 지연 진입 청산시각 사용)
        tr_d = [prep(r, delay=True) for r in subset if not r["is_train"]]
        out["oos_delay1"] = portfolio(tr_d, C.PRIMARY_RULE, off=off) if tr_d else None
        return out

    def sequential(rows_, k=3):
        """당일 현재까지 관측된 후보 중 상위 k 만 진입(순차 정책, 미래 후보 수 모름)."""
        from collections import defaultdict
        by_day = defaultdict(list)
        for r in sorted(rows_, key=lambda x: x["entry_ts"]):
            by_day[(r["entry_ts"] + off) // 86400].append(r)
        keep = []
        for day, lst in by_day.items():
            for i, r in enumerate(lst):
                prior = np.array([x["lr60"] for x in lst[:i + 1]], float)
                if int((prior > r["lr60"]).sum()) < k:
                    keep.append(r)
        ids = {id(r) for r in keep}
        return [r for r in rows_ if id(r) in ids]

    strategies = {}
    pats = {p: [r for r in kinds["pattern"] if r["pattern"] == p] for p in C.PATTERNS}
    for p, rs in pats.items():
        if not rs:
            continue
        strategies[f"S_{p}"] = run(f"S_{p}", rs, "패턴 단독(전 신호), 사전고정 청산 TP2/SL1.5/120")
    for b in C.BASELINES:
        rs = [r for r in kinds["baseline"] if r["pattern"] == b]
        if rs:
            strategies[f"S_{b}"] = run(f"S_{b}", rs, "기존 기준선, 동일 사전고정 청산")
    if kinds["pattern"]:
        strategies["S_PATTERN_ALL"] = run("S_PATTERN_ALL", kinds["pattern"], "P1~P5 전체, 고정 청산")
        if thr.get("q80") is not None:
            strategies["S_FIXED_Q80"] = run(
                "S_FIXED_Q80", [r for r in kinds["pattern"] if r["lr60"] >= thr["q80"]],
                f"학습구간 q80 임계값 {thr['q80']:.4f} 고정(사후 정렬 아님)")
            strategies["S_FIXED_Q90"] = run(
                "S_FIXED_Q90", [r for r in kinds["pattern"] if r["lr60"] >= thr["q90"]],
                f"학습구간 q90 임계값 {thr['q90']:.4f} 고정")
        strategies["S_SEQ_TOP3"] = run("S_SEQ_TOP3", sequential(kinds["pattern"], 3),
                                       "당일 현재까지 관측 후보 중 순차 상위 3(미래 후보 미사용)")
    if kinds["new"]:
        for nf in C.NEW_FORMULAS:
            rs = [r for r in kinds["new"] if r["pattern"] == nf]
            if rs:
                strategies[f"S_{nf}"] = run(f"S_{nf}", rs, "신규공식 후보, 동일 사전고정 청산")
        strategies["S_NEW_ALL"] = run("S_NEW_ALL", kinds["new"], "신규공식 전체, 고정 청산")

    # 판정(8단계) — 미래전진 미실행 상태를 명시
    for name, s in strategies.items():
        if s is None:
            continue
        oos = s.get("oos") or {}
        ci = oos.get("ci") or [None, None]
        mean = oos.get("mean_net")
        pos = mean is not None and mean > 0
        sig = pos and ci[0] is not None and ci[0] > 0
        s["verdict"] = dict(
            HISTORICAL_OOS_CANDIDATE=bool(pos),
            improvement_historically_significant=bool(sig),
            stages=dict(CODE_CHANGED=True, EXECUTION_VERIFIED=True, HISTORICAL_EVALUATED=True,
                        SHADOW_REGISTERED=False, FORWARD_RUNNING=False, FORWARD_EVALUATED=False,
                        IMPROVEMENT_VALIDATED=False,
                        REJECTED=bool(not sig)),
            final=("HISTORICAL_EVALUATED" if pos else "REJECTED"),
            reason=("과거 검증구간 평균 순수익>0 이나 CI 하한<=0 또는 미래전진 미실행 → 승격 불가"
                    if pos else "과거 검증구간 평균 순수익<=0 → 기각"),
            forward_block="LIVE_PROSPECTIVE_SHADOW 예약 미등록(사용자 승인 대기) — 실제 신규 신호 표본 0")
    out = dict(market=market, mode=base["mode"], cost_pct=cost, slots=SLOTS, cooldown_sec=COOLDOWN,
               primary_rule=C.PRIMARY_RULE, thresholds=thr, logistic=linfo,
               split_date=base["split_date"], cutoff_kst=base["cutoff_kst"],
               status_note="HISTORICAL_EVALUATED(과거 분할)만 완료. SHADOW/FORWARD는 미등록·미실행.",
               strategies={k: v for k, v in strategies.items() if v})
    json.dump(out, open(f"{OUT}/strategy_{tag}.json", "w"), ensure_ascii=False, indent=1)
    print(f"[{tag}] AUC60 tr={linfo['auc_tr']} os={linfo['auc_os']} AP={linfo['ap_os']} "
          f"base_tr={linfo['base_rate_tr']} base_os={linfo['base_rate_os']} thr={thr}")
    for name, s in out["strategies"].items():
        o = s.get("oos") or {}
        p = s["per_rule"].get(C.PRIMARY_RULE, {})
        print(f"  {name:24s} n={s['n_candidates']:6d} all_n={p.get('n_filled')} "
              f"all_net={p.get('mean_net')} oos_n={o.get('n_filled')} oos_net={o.get('mean_net')} "
              f"ci={o.get('ci')} -> {s['verdict']['final']}")


if __name__ == "__main__":
    main()
