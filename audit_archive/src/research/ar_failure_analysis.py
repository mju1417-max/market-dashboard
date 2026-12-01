#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P0-3 — 자동 탐색 272개 후보 '통과 0개'의 원인 분해 (읽기 전용).

GPT 13차 P0-3이 요구한 것을 그대로 낸다.
  1) 탈락 사유별 분포(272건)와 사유별 성적 분포
  2) 게이트별 단독 탈락 수(funnel) — 어느 관문에서 얼마나 걸러졌는가
  3) 최상위 미통과 후보 Top-5(정밀도 기준) + 각각의 실패 사유·기준선(ACCEL/ZVOL2.5) 대비 격차
  4) GPT가 든 6가지 가설에 대한 실측 대조(사건 수·표본·대조군·특징 이상·조합 편중)
  * 기준선 사후 완화 없음: 진단용 대체 게이트 수치는 '채택 아님'으로만 기록한다.

산출: research/ar_failure_analysis_<date>.json
사용: python3 research/ar_failure_analysis.py [--db PATH]
"""
import argparse
import json
import sqlite3
from collections import Counter
from pathlib import Path

WS = Path("<WORKSPACE>")
DB_DEFAULT = WS / "scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db"
OUT = WS / "research" / "ar_failure_analysis_20261119.json"

# auto_researcher.py gate constants (코드와 같은 값 — 여기서는 읽기만 한다)
GATE = dict(min_sel=30, min_sel_abs=10, min_per_day=3.0, prec_edge=0.05, net_edge=0.3,
            alpha=0.05, budget_per_day=10)


def q(c, sql, args=()):
    return [dict(r) for r in c.execute(sql, args)]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=str(DB_DEFAULT))
    ap.add_argument("--out", default=str(OUT))
    a = ap.parse_args()
    c = sqlite3.connect("file:%s?mode=ro" % a.db, uri=True)
    c.row_factory = sqlite3.Row
    run = dict(c.execute("select * from research_runs order by started_at desc limit 1").fetchone())
    base = json.loads(run["baselines_json"])
    trials = q(c, "select * from candidate_trials where run_key=?", (run["run_key"],))
    doc = {"db": a.db, "run": {k: run[k] for k in ("run_key", "market", "engine_version",
                                                  "grid_hash", "split_version", "started_at",
                                                  "n_new_rows", "n_panel_total", "n_dev_rows",
                                                  "n_dev_days", "base_rate", "n_tested",
                                                  "n_passed", "n_rejected", "status")},
           "baselines": base,
           "gate": dict(GATE, min_sel_used=max(GATE["min_sel_abs"],
                                               min(GATE["min_sel"],
                                                   int(GATE["budget_per_day"] * run["n_dev_days"] * 0.5))),
                        p_threshold=GATE["alpha"] / len(trials)),
           "n_trials": len(trials)}
    if not trials:
        Path(a.out).write_text(json.dumps(doc, ensure_ascii=False, indent=1))
        print("no trials"); return

    # 1) 탈락 사유 분포
    reasons = Counter(t["reason"] for t in trials)
    doc["reason_counts"] = dict(reasons)
    doc["reason_share_pct"] = {k: round(100.0 * v / len(trials), 1) for k, v in reasons.items()}
    by_reason = {}
    for r in reasons:
        sub = [t for t in trials if t["reason"] == r]
        precs = [t["precision"] for t in sub if t["precision"] is not None]
        nets = [t["mean_net"] for t in sub if t["mean_net"] is not None]
        by_reason[r] = {"n": len(sub),
                        "median_precision": round(sorted(precs)[len(precs) // 2], 4) if precs else None,
                        "median_mean_net": round(sorted(nets)[len(nets) // 2], 4) if nets else None,
                        "median_n_sel": sorted(t["n_sel"] for t in sub)[len(sub) // 2],
                        "median_per_day": sorted(t["per_day"] for t in sub if t["per_day"] is not None)[
                            len(sub) // 2]}
    doc["by_reason"] = by_reason

    # 2) 게이트 단독 탈락(funnel) — 각 조건만 봤을 때 몇 건이 걸리는가
    bprec = max((v["precision"] or 0) for v in base.values())
    bnet = max((v["mean_net"] if v["mean_net"] is not None else -9e9) for v in base.values())
    min_sel = doc["gate"]["min_sel_used"]
    funnel = {"too_few_selected": 0, "min_per_day": 0,
              "precision_le_baseline_plus_edge": 0, "precision_le_baseline": 0,
              "net_le_baseline_plus_edge": 0, "net_le_baseline": 0,
              "binom_p_fail": 0, "unstable_days": 0}
    for t in trials:
        if t["n_sel"] is None or t["n_sel"] < min_sel:
            funnel["too_few_selected"] += 1
        if t["per_day"] is None or t["per_day"] < GATE["min_per_day"]:
            funnel["min_per_day"] += 1
        if t["precision"] is None or t["precision"] < bprec + GATE["prec_edge"]:
            funnel["precision_le_baseline_plus_edge"] += 1
        if t["precision"] is None or t["precision"] < bprec:
            funnel["precision_le_baseline"] += 1
        if t["mean_net"] is None or t["mean_net"] < bnet + GATE["net_edge"]:
            funnel["net_le_baseline_plus_edge"] += 1
        if t["mean_net"] is None or t["mean_net"] < bnet:
            funnel["net_le_baseline"] += 1
        if t["binom_p"] is None or t["binom_p"] >= doc["gate"]["p_threshold"]:
            funnel["binom_p_fail"] += 1
        day_need = max(1, -(-int(0.6 * (t["n_days_sel"] or 0)) // 1))
        if (t["n_days_pos"] or 0) < day_need:
            funnel["unstable_days"] += 1
    doc["funnel_single_gate_fail"] = funnel
    doc["baseline_best"] = {"precision": bprec, "mean_net": bnet,
                            "which_precision": max(base, key=lambda k: base[k]["precision"] or 0),
                            "which_net": max(base, key=lambda k: (base[k]["mean_net"]
                                                                 if base[k]["mean_net"] is not None
                                                                 else -9e9))}
    doc["required"] = {"precision_min": round(bprec + GATE["prec_edge"], 4),
                       "mean_net_min": round(bnet + GATE["net_edge"], 4),
                       "min_sel": min_sel, "min_per_day": GATE["min_per_day"],
                       "binom_p_max": round(GATE["alpha"] / len(trials), 6)}

    # 3) 최상위 미통과 후보 Top-5
    def margins(t):
        return {"precision": t["precision"],
                "precision_gap_to_required": (None if t["precision"] is None else
                                              round(t["precision"] - (bprec + GATE["prec_edge"]), 4)),
                "precision_gap_to_baseline": (None if t["precision"] is None else
                                              round(t["precision"] - bprec, 4)),
                "net_gap_to_required": (None if t["mean_net"] is None else
                                        round(t["mean_net"] - (bnet + GATE["net_edge"]), 4)),
                "net_gap_to_baseline": (None if t["mean_net"] is None else
                                        round(t["mean_net"] - bnet, 4))}

    elig = [t for t in trials if (t["n_sel"] or 0) >= min_sel]
    top_prec = sorted(elig, key=lambda t: (-(t["precision"] or -1), -(t["mean_net"] or -9e9)))[:5]
    top_net = sorted(elig, key=lambda t: (-(t["mean_net"] if t["mean_net"] is not None else -9e9),
                                          -(t["precision"] or -1)))[:5]

    def pack(t, rank):
        return {"rank": rank, "rule_id": t["rule_id"], "conditions": t["candidate_key"],
                "reason": t["reason"], "n_sig": t["n_sig"], "n_sel": t["n_sel"],
                "per_day": t["per_day"], "precision": t["precision"],
                "mean_net": t["mean_net"], "median_net": t["median_net"], "win": t["win"],
                "n_days_sel": t["n_days_sel"], "n_days_pos": t["n_days_pos"],
                "binom_p": t["binom_p"], "base_rate": t["base_rate"],
                "margins": margins(t),
                "fails": [k for k, v in (("too_few_selected", (t["n_sel"] or 0) < min_sel),
                                         ("min_per_day", (t["per_day"] or 0) < GATE["min_per_day"]),
                                         ("precision_not_above_baseline",
                                          (t["precision"] or -1) < bprec + GATE["prec_edge"]),
                                         ("net_not_above_baseline",
                                          (t["mean_net"] or -9e9) < bnet + GATE["net_edge"]),
                                         ("multiple_comparison_fail",
                                          (t["binom_p"] or 1) >= doc["gate"]["p_threshold"]),
                                         ("unstable_days", (t["n_days_pos"] or 0) <
                                          max(1, int(0.6 * (t["n_days_sel"] or 1))))) if v]}

    doc["top5_by_precision"] = [pack(t, i + 1) for i, t in enumerate(top_prec)]
    doc["top5_by_net"] = [pack(t, i + 1) for i, t in enumerate(top_net)]

    # 전체 성적 분포(표본 있는 후보만)
    precs = sorted((t["precision"] for t in elig if t["precision"] is not None))
    nets = sorted((t["mean_net"] for t in elig if t["mean_net"] is not None))
    doc["eligible_distribution"] = {
        "n": len(elig),
        "precision_min_median_max": [round(precs[0], 4), round(precs[len(precs) // 2], 4),
                                     round(precs[-1], 4)] if precs else None,
        "net_min_median_max": [round(nets[0], 4), round(nets[len(nets) // 2], 4),
                               round(nets[-1], 4)] if nets else None,
        "n_precision_ge_baseline": sum(1 for p in precs if p >= bprec),
        "n_precision_ge_required": sum(1 for p in precs if p >= bprec + GATE["prec_edge"]),
    }

    # 4) 조합 편중·조건 빈도
    anchors = ["ret5_1", "ret5_2", "zret5_2", "zvol_25", "volr_3", "pct_917"]
    cond_count = Counter()
    anchor_count = Counter()
    ncond = Counter()
    for t in trials:
        conds = json.loads(t["conditions_json"])
        names = [x["cond"] for x in conds]
        ncond[len(names)] += 1
        for nm in names:
            cond_count[nm] += 1
        anc = [nm for nm in names if nm in anchors]
        for nm in anc:
            anchor_count[nm] += 1
    doc["grid"] = {"n_trials": len(trials), "n_unique_candidate_keys": len({t["candidate_key"] for t in trials}),
                   "by_n_conditions": dict(ncond),
                   "anchor_counts": dict(anchor_count),
                   "condition_counts": dict(cond_count.most_common())}

    # 5) 가설 대조(사건 수·표본·대조군·특징 이상)
    dev = q(c, "select count(*) n, sum(lab=1) pos, sum(lab=0) neg,"
               " count(distinct symbol||'|'||day) symday, count(distinct symbol) syms,"
               " sum(f0 is null) f0_null, sum(f10 is null) f10_null,"
               " min(f10) rp_min, max(f10) rp_max,"
               " sum(case when f10 < -1e-6 or f10 > 1+1e-6 then 1 else 0 end) rp_invalid"
               " from research_panel where market=? and day_i between ? and ?",
            (run["market"], int(c.execute("select value from research_meta where market=? and key='dev_day_i_start'",
                                          (run["market"],)).fetchone()[0]),
             int(c.execute("select value from research_meta where market=? and key='dev_day_i_end'",
                           (run["market"],)).fetchone()[0])))
    pos_by_day = q(c, "select day, count(*) n, sum(lab=1) pos from research_panel"
                      " where market=? and day_i between ? and ? group by day",
                   (run["market"], int(c.execute("select value from research_meta where market=? and key='dev_day_i_start'",
                                                 (run["market"],)).fetchone()[0]),
                    int(c.execute("select value from research_meta where market=? and key='dev_day_i_end'",
                                  (run["market"],)).fetchone()[0])))
    ev = q(c, "select count(*) n, sum(captured) cap, sum(censored) cens from event_outcome_ledger where market=?",
           (run["market"],))
    doc["hypothesis_checks"] = {
        "dev_panel": dev[0] if dev else None,
        "dev_by_day": pos_by_day,
        "events_total": ev[0] if ev else None,
        "n_sel_total_available": {
            "min": min(t["n_sel"] or 0 for t in trials), "max": max(t["n_sel"] or 0 for t in trials),
            "n_at_least_10": sum(1 for t in trials if (t["n_sel"] or 0) >= 10),
            "n_at_least_30": sum(1 for t in trials if (t["n_sel"] or 0) >= 30),
            "n_zero_signal": sum(1 for t in trials if not t["n_sig"]),
        },
        "feature_health": {"f10_range_pos_definition": "min (compute_feats 정상)",
                           "note": "auto_researcher는 online_evaluator.compute_feats(min 창)로 특징을 만들므로 range_pos 오염 없음"},
    }
    # 진단용(사후 채택 아님): 게이트를 각각 하나만 풀면 몇 건이 통과하는가
    alt = {
        "relax_prec_edge_to_0": sum(1 for t in elig if (t["precision"] or -1) >= bprec
                                    and (t["mean_net"] or -9e9) >= bnet + GATE["net_edge"]
                                    and (t["binom_p"] or 1) < doc["gate"]["p_threshold"]),
        "relax_net_edge_to_0": sum(1 for t in elig if (t["mean_net"] or -9e9) >= bnet
                                   and (t["precision"] or -1) >= bprec + GATE["prec_edge"]
                                   and (t["binom_p"] or 1) < doc["gate"]["p_threshold"]),
        "drop_binom_gate": sum(1 for t in elig if (t["precision"] or -1) >= bprec + GATE["prec_edge"]
                               and (t["mean_net"] or -9e9) >= bnet + GATE["net_edge"]),
        "precision_ge_0.5_any_p": sum(1 for t in elig if (t["precision"] or 0) >= 0.5),
        "NOTE": "진단 전용 — 이 수치로 후보를 채택하지 않는다(기준 사후 완화 금지).",
    }
    doc["diagnostic_alt_gates"] = alt
    Path(a.out).write_text(json.dumps(doc, ensure_ascii=False, indent=1))
    print(json.dumps({k: doc[k] for k in ("n_trials", "reason_share_pct", "required",
                                         "baseline_best", "funnel_single_gate_fail",
                                         "eligible_distribution", "diagnostic_alt_gates")},
                     ensure_ascii=False, indent=1))
    print("top5 precision:", json.dumps(doc["top5_by_precision"], ensure_ascii=False)[:1200])
    print("saved", a.out)
    return doc


if __name__ == "__main__":
    main()
