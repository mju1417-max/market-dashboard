#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""DDEV-20261127-01 정정 — 무작위 팔 Recall@20(1.24% vs 0.83%) 규명과 FIFO 신뢰구간 문구 정정.

왜 (사용자 #19837 3항)
  91차 보고서·백데이터에서 같은 무작위 팔의 Recall@20 이 **1.24%** 로도 **0.83%** 로도 적혀 있었고,
  "모든 팔 CI 가 0 포함"이라는 문구와 FIFO 의 CI(−1.18 ~ −0.22)가 서로 맞지 않았다.

규명한 원인
  `research/p92_rank_eval.py` 의 RANDOM 블록에서 회차별 `recall_at_k(d2, ...)`·`auc` 를
  **시드 5(마지막 시드)의 d2** 로 계산했다(루프 변수 재사용). 그래서 다섯 회차의 Recall@K 곡선이
  0.83%(=6/724, 시드 5의 K20 값)로 **전부 같았고**, 회차별 실제 포착(6~11건, 평균 9건 → 1.24%)과
  어긋났다. 회차별 값(1.24%)이 맞고 K 곡선(0.83%)은 버그였다.

정정 방식
  · 시드를 5 → 200 으로 늘려 회차마다 **자기 점수**로 알림 선택·Recall@K·AUC·손익을 다시 계산한다.
  · 평균 + 2.5/97.5 백분위 구간(재표집 구간)을 함께 낸다.
  · FIFO 등 모든 팔의 95% CI 가 0 을 포함하는지 **다시 판정**하고, 문구를 사실에 맞춘다.

읽기 전용: cand.pkl·events.pkl. 쓰기: research/.p93_watch/random_fix.json
사용: python3 research/p93_random_fix.py [--seeds 200]
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

WS = "<WORKSPACE>"
R = os.path.join(WS, "research")
sys.path.insert(0, R)
import p92_rank_eval as P  # noqa: E402  (take_daily · capture · recall_at_k · stats 재사용)

OUT = os.path.join(R, ".p93_watch")
KST = timezone(timedelta(hours=9))


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--seeds", type=int, default=200)
    a = ap.parse_args(argv)
    os.makedirs(OUT, exist_ok=True)

    cand = P.pd.read_pickle(os.path.join(P.OUT, "cand.pkl"))
    cand = cand[(cand.day >= P.W0) & (cand.day < P.W1)].reset_index(drop=True)
    ev = pd.read_pickle(os.path.join(P.P89, "events.pkl"))
    ev = ev.assign(day=pd.to_datetime(ev.onset_ep + 9 * 3600, unit="s").dt.strftime("%Y-%m-%d"))
    ev = ev[(ev.day >= P.W0) & (ev.day < P.W1)].drop_duplicates(["symbol", "onset_ep"]).reset_index(drop=True)
    cand["entry_ep"] = pd.to_numeric(cand.get("entry_ep"), errors="coerce").fillna(-1).astype("int64")
    cand["pnl"] = pd.to_numeric(cand.get("pnl"), errors="coerce")

    coh = cand[cand.recv_state == "timely"].copy().reset_index(drop=True)
    n_day = int(coh.day.nunique())
    ks = (1, 3, 5, 10, 20)
    runs = []
    for seed in range(a.seeds):
        d2 = coh.copy()
        d2["s"] = np.random.RandomState(1000 + seed).rand(len(d2))
        sel, _ = P.take_daily(d2, "s", budget=P.BUDGET, cooldown=P.COOLDOWN)
        s = d2.loc[sel]
        cp, _ = P.capture(s, ev)
        st = P.stats(s["pnl"].dropna().tolist(), seed=seed, boot=200)
        rk = {k: v["recall_pct"] for k, v in P.recall_at_k(d2, ev, "s", ks=ks).items()}
        # 같은 회차의 예산 20건 알림 = K20 과 같아야 한다(정합 확인용)
        runs.append({"seed": seed, "alerts": int(len(s)), "fills": int((s["fill"] == "filled").sum()),
                     "captured": cp["captured"], "recall_pct": cp["recall_pct"],
                     "recall_at_k": rk, "mean_pnl_pct": st.get("mean_pct"),
                     "median_pnl_pct": st.get("median_pct"), "sum_pnl_pct": st.get("sum_pct"),
                     "k20_equals_budget_capture": (int(round(rk["K20"] / 100 * len(ev))) == cp["captured"])})
        if (seed + 1) % 50 == 0:
            print("  seed", seed + 1, flush=True)

    def dist(key, path=None):
        vals = []
        for x in runs:
            v = x
            for p in (path or []):
                v = v[p]
            if key is not None:
                v = v[key]
            if v is not None:
                vals.append(float(v))
        vals = np.array(vals, dtype="float64")
        return {"n_runs": int(len(vals)), "mean": round(float(vals.mean()), 3),
                "median": round(float(np.median(vals)), 3),
                "p2_5": round(float(np.percentile(vals, 2.5)), 3),
                "p97_5": round(float(np.percentile(vals, 97.5)), 3),
                "min": round(float(vals.min()), 3), "max": round(float(vals.max()), 3)}

    recall20 = dist("recall_pct")
    k20 = dist(None, ["recall_at_k", "K20"])
    pnl = dist("mean_pnl_pct")

    # ── FIFO·다른 팔의 CI 가 0 을 포함하는지 다시 판정 (기존 eval.json 그대로)
    ev_old = json.load(open(os.path.join(P.OUT, "eval.json"), encoding="utf-8"))
    ci_audit = {}
    for cname, blk in (ev_old.get("cohorts") or {}).items():
        for aname, st in (blk.get("arms") or {}).items():
            if "ci95" in st and st.get("ci95") and st["ci95"][0] is not None:
                lo, hi = st["ci95"]
                ci_audit.setdefault(cname, {})[aname] = {
                    "ci95": [lo, hi], "includes_zero": bool(lo <= 0 <= hi),
                    "verdict": ("0 포함" if lo <= 0 <= hi else ("전부 음수 — 유의하게 나쁨" if hi < 0 else "전부 양수")),
                    "n": st.get("n"), "mean_pct": st.get("mean_pct")}

    # FIFO CI 재계산(같은 표본·같은 부트스트랩 규칙, 시드만 고정)
    fifo = ev_old["cohorts"]["T_timely"]["arms"]["FIFO"]
    d2 = coh.copy()
    d2["score_FIFO"] = -pd.to_numeric(d2["ep"], errors="coerce").astype("float64")
    sel, _ = P.take_daily(d2, "score_FIFO", budget=P.BUDGET, cooldown=P.COOLDOWN)
    fs = d2.loc[sel]
    fst = P.stats(fs["pnl"].dropna().tolist(), seed=92, boot=1500)
    fifo_recheck = {"files_value": {"n": fifo.get("n"), "mean_pct": fifo.get("mean_pct"),
                                    "ci95": fifo.get("ci95")},
                    "recomputed": {"n": fst.get("n"), "mean_pct": fst.get("mean_pct"),
                                   "ci95": fst.get("ci95"),
                                   "includes_zero": bool(fst["ci95"][0] <= 0 <= fst["ci95"][1])},
                    "match": (fst.get("mean_pct") == fifo.get("mean_pct"))}

    doc = {
        "task_id_corrected": "DDEV-20261127-01",
        "correction_task": "DDEV-20261127-02 (3항)",
        "generated_at_kst": datetime.now(KST).isoformat(timespec="seconds"),
        "cohort": "T_timely", "n_candidates": int(len(coh)), "unique_events": int(len(ev)),
        "days": n_day, "budget_per_day": P.BUDGET, "cooldown_min": P.COOLDOWN,
        "seeds": a.seeds,
        "issue_1_random_recall": {
            "observed_in_91st": {"report_table_recall20_pct": 1.24,
                                 "json_recall_at_k_mean_K20_pct": 0.83,
                                 "json_mean_over_runs_recall_pct": 1.242},
            "root_cause": ("p92_rank_eval.py RANDOM 블록이 회차별 recall_at_k·auc 를 시드 루프가 끝난 뒤의 "
                           "d2(마지막 시드=4)로 계산해, 다섯 회차 K 곡선이 모두 0.83%(=6/724)로 같아졌다. "
                           "회차별 실제 포착은 6·8·10·10·11건(평균 9건=1.24%)이었다."),
            "which_was_right": "회차별 값(평균 1.24%)이 맞고, K 곡선 0.83% 는 버그 값이었다.",
            "corrected": {"recall20_pct": recall20, "recall20_from_k_curve_pct": k20,
                          "mean_pnl_per_fill_pct": pnl,
                          "k20_matches_budget_capture_share_pct": round(
                              100.0 * sum(1 for x in runs if x["k20_equals_budget_capture"]) / max(len(runs), 1), 1)},
            "per_run_examples": runs[:5],
        },
        "issue_2_fifo_ci": {
            "statement_in_91st": "모든 팔 CI 가 0 포함",
            "fact": "FIFO 의 95% CI 는 음수 구간에만 있다(0 미포함) — '차이 없음'이 아니라 '유의하게 나쁨'이다.",
            "audit_all_arms": ci_audit,
            "fifo_recheck": fifo_recheck,
            "corrected_statement": ("체결당 평균 손익의 95% CI 가 0 을 포함하는 팔은 R1_BASE·GAP·GAP_RS·LGBM 이고, "
                                    "FIFO 는 CI 전체가 0 아래(유의하게 열등, 단 상위 1건 제외에도 음수), "
                                    "무작위는 회차 평균만 있어 CI 대신 재표집 구간을 쓴다."),
        },
        "consequences_for_91st_numbers": {
            "note": ("무작위 Recall@20 을 1.24% → 200회 평균/구간으로 바꾸면 '점수 팔이 무작위의 2.5배'라는 "
                     "표현의 분모가 바뀐다. 아래 값으로 91차 표를 다시 읽어야 한다."),
            "random_recall20_pct": recall20,
            "ratio_gap_rs_over_random": round(3.31 / max(recall20["mean"], 1e-9), 2),
            "ratio_r1_over_random": round(3.04 / max(recall20["mean"], 1e-9), 2),
        },
        "method": "research/p92_rank_eval.py 의 take_daily·capture·recall_at_k·stats 를 그대로 재사용(규칙 동일). 시드만 200개.",
    }
    p = os.path.join(OUT, "random_fix.json")
    with open(p, "w", encoding="utf-8") as f:
        json.dump(doc, f, ensure_ascii=False, indent=1)
    print(json.dumps({"ok": True, "out": p, "recall20": recall20, "k20": k20,
                      "fifo": fifo_recheck}, ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
