#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/recompute_binom_p.py — P0-1 이항검정 p값 재산출(읽기 전용).

GPT 15차 P0-1 검증용. `auto_researcher.py`의 p값 함수가 정규근사였음을 규명하고
정확 단측 이항검정(P(X>=k))으로 바꾼 뒤, **이미 원장에 기록된 272개 후보 전체**를
같은 입력으로 두 방법으로 다시 계산해 비교한다.

원칙
  * 원장은 `mode=ro`로만 연다(쓰기 0건). 결과는 JSON 한 파일로 남긴다.
  * 추정 금지: 원장에 없는 값은 만들지 않는다. tp는 precision×n_sel을 반올림해 복원하고,
    복원이 맞는지 (tp/n_sel == precision) 로 전수 확인한다.
  * 수정 전후를 모두 보존한다: binom_p_normal(구 방법) / binom_p(정확) / 판정 차이.

사용
  python3 research/recompute_binom_p.py
  python3 research/recompute_binom_p.py --db <knowledge.db> --run-key <run_key> --out <json>
"""
from __future__ import annotations

import argparse
import json
import math
import sqlite3
import sys
from pathlib import Path

RESEARCH = Path("<WORKSPACE>/research")
sys.path.insert(0, str(RESEARCH))
import auto_researcher as AR  # noqa: E402  (binom_p / binom_p_normal 그대로 사용)

DEFAULT_DB = Path("<WORKSPACE>/scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db")
DEFAULT_OUT = RESEARCH / "binom_p_recheck_20261119.json"
ALPHA, N_TESTS = 0.05, 272


def sign_test_p(pos, neg):
    """부호검정(양측) — 동점 제외. 이항(n=pos+neg, p=0.5) 정확 양측 p."""
    n = pos + neg
    if n <= 0:
        return 1.0
    k = min(pos, neg)
    # 양측 = 2 * P(X <= k), 1.0 상한
    tail = sum(math.comb(n, j) for j in range(0, k + 1)) / (2.0 ** n)
    return min(1.0, 2.0 * tail)


def load_trials(db, run_key=None):
    c = sqlite3.connect("file:%s?mode=ro" % db, uri=True)
    c.row_factory = sqlite3.Row
    if run_key is None:
        row = c.execute(
            "select run_key, max(created_at) t, count(*) n from candidate_trials"
            " where market='UP' group by run_key order by t desc limit 1").fetchone()
        if row is None:
            raise SystemExit("candidate_trials 없음")
        run_key = row["run_key"]
    runs = c.execute("select * from research_runs where run_key=?", (run_key,)).fetchone()
    trials = c.execute("select * from candidate_trials where run_key=? order by precision desc",
                       (run_key,)).fetchall()
    c.close()
    return run_key, runs, trials


def recompute(trials, p_thr):
    out = []
    bad_tp = []
    for t in trials:
        n = int(t["n_sel"] or 0)
        prec = t["precision"]
        if n <= 0 or prec is None:
            out.append(dict(rule_id=t["rule_id"], n_sel=n, precision=prec, tp=0, p0=t["base_rate"],
                            p_normal=None, p_exact=1.0, stored=t["binom_p"], verdict=t["verdict"],
                            reason=t["reason"], pass_normal=False, pass_exact=False))
            continue
        tp = int(round(float(prec) * n))
        if n and abs(tp / n - float(prec)) > 5e-5:
            bad_tp.append([t["rule_id"], n, prec, tp])
        p0 = float(t["base_rate"])
        pn = AR.binom_p_normal(tp, n, p0)
        pe = AR.binom_p(tp, n, p0)
        out.append(dict(rule_id=t["rule_id"], n_sel=n, precision=float(prec), tp=tp, p0=p0,
                        p_normal=pn, p_exact=pe, stored=t["binom_p"],
                        pass_normal=bool(pn < p_thr), pass_exact=bool(pe < p_thr),
                        verdict=t["verdict"], reason=t["reason"],
                        conditions=json.loads(t["conditions_json"]) if t["conditions_json"] else None,
                        mean_net=t["mean_net"], base_prec=t["base_precision_best"],
                        base_net=t["base_net_best"], n_days_pos=t["n_days_pos"],
                        n_days_sel=t["n_days_sel"]))
    return out, bad_tp


def summarize(rows, p_thr):
    s = dict(p_threshold=p_thr, n_trials=len(rows),
             n_with_sample=sum(1 for r in rows if r["n_sel"] > 0),
             n_p_gate_fail_normal=sum(1 for r in rows if r["n_sel"] > 0 and not r["pass_normal"]),
             n_p_gate_fail_exact=sum(1 for r in rows if r["n_sel"] > 0 and not r["pass_exact"]),
             n_pass_normal=sum(1 for r in rows if r["pass_normal"]),
             n_pass_exact=sum(1 for r in rows if r["pass_exact"]))
    changed = [r for r in rows if r["n_sel"] > 0 and r["pass_normal"] != r["pass_exact"]]
    s["n_pass_changed"] = len(changed)
    s["changed_examples"] = [dict(rule_id=r["rule_id"], tp=r["tp"], n=r["n_sel"],
                                  p_normal=r["p_normal"], p_exact=r["p_exact"]) for r in changed[:10]]
    ratios = [r["p_exact"] / r["p_normal"] for r in rows
              if r["n_sel"] > 0 and r["p_normal"] and r["p_normal"] > 0 and r["p_exact"] > 0]
    s["understatement_ratio"] = dict(
        n=len(ratios), median=round(sorted(ratios)[len(ratios) // 2], 3) if ratios else None,
        min=round(min(ratios), 3) if ratios else None,
        max=round(max(ratios), 3) if ratios else None)
    maxdiff = max((abs(r["stored"] - r["p_normal"]) for r in rows
                   if r["stored"] is not None and r["p_normal"] is not None), default=0.0)
    s["stored_vs_normal_max_abs_diff"] = maxdiff
    # 판정 사유 재계산: p 게이트가 '첫 실패'가 되는 후보 수(정확 p 기준)
    s["p_gate_only_reason_exact"] = sum(
        1 for r in rows if r["n_sel"] > 0 and not r["pass_exact"] and r["reason"] == "multiple_comparison_fail")
    return s


def paired(rows, baselines):
    """기준선(ACCEL·ZVOL2.5) 대비 후보별 대응 비교(표본 있는 후보만)."""
    sel = [r for r in rows if r["n_sel"] > 0]
    res = {}
    for bn in ("ACCEL", "ZVOL2.5"):
        b = baselines.get(bn) or {}
        bp, bnet = b.get("precision"), b.get("mean_net")
        if bp is None:
            continue
        dprec = [r["precision"] - bp for r in sel]
        dnet = [r["mean_net"] - bnet for r in sel if r["mean_net"] is not None]
        pos_p = sum(1 for x in dprec if x > 0)
        neg_p = sum(1 for x in dprec if x < 0)
        pos_n = sum(1 for x in dnet if x > 0)
        neg_n = sum(1 for x in dnet if x < 0)
        res[bn] = dict(
            base_precision=bp, base_mean_net=bnet, n=len(sel),
            prec_beats=pos_p, prec_ties=len(dprec) - pos_p - neg_p, prec_below=neg_p,
            prec_median_delta=round(sorted(dprec)[len(dprec) // 2], 4) if dprec else None,
            prec_sign_test_p_two_sided=round(sign_test_p(pos_p, neg_p), 6),
            net_beats=pos_n, net_ties=len(dnet) - pos_n - neg_n, net_below=neg_n,
            net_median_delta=round(sorted(dnet)[len(dnet) // 2], 4) if dnet else None,
            net_sign_test_p_two_sided=round(sign_test_p(pos_n, neg_n), 6))
    return res


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=str(DEFAULT_DB))
    ap.add_argument("--run-key", default=None)
    ap.add_argument("--out", default=str(DEFAULT_OUT))
    a = ap.parse_args(argv)
    run_key, runs, trials = load_trials(a.db, a.run_key)
    if runs is None:
        raise SystemExit("research_runs에 run_key 없음: %s" % run_key)
    baselines = json.loads(runs["baselines_json"] or "{}")
    p_thr = ALPHA / N_TESTS
    rows, bad_tp = recompute(trials, p_thr)
    doc = dict(
        purpose="P0-1 정규근사 → 정확 단측 이항검정 수정 전후 재산출(읽기 전용)",
        db=str(a.db), run_key=run_key, run_started_at=runs["started_at"],
        dev_rows=runs["n_dev_rows"], dev_days=runs["n_dev_days"], base_rate=runs["base_rate"],
        n_tested=runs["n_tested"], bonferroni=dict(alpha=ALPHA, n_tests=N_TESTS, threshold=p_thr),
        baselines=baselines, tp_reconstruction_mismatch=bad_tp,
        order="precision desc",
        summary=summarize(rows, p_thr),
        paired_vs_baseline=paired(rows, baselines),
        trials=rows)
    Path(a.out).write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(dict(run_key=run_key, summary=doc["summary"],
                          paired=doc["paired_vs_baseline"],
                          tp_mismatch=len(bad_tp)), ensure_ascii=False, indent=1))
    print("saved", a.out)


if __name__ == "__main__":
    main()
