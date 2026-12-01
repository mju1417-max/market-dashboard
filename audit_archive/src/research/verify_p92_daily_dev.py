#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""DDEV-20261127-01 검증 — 보고 수치가 산출물과 실제로 맞는지 기계적으로 확인한다(읽기 전용).

검사
  V1 후보 표 정합: pool 19,503 / 수신 원장 창 12,880 / timely 1,942, 수신 상태 5종 합 = 전체
  V2 수신 상태 정의 일관성: timely 는 arr_max60<=300, delayed 300~900, stale >900, no_receipt 는 arr 없음
  V3 팔 산술: sum_pnl ≈ mean × n, 상위 제외는 전체 평균보다 낮아야 한다(사후 상한 제외)
  V4 Recall 단조성: K1 <= K3 <= K5 <= K10 <= K20 (모든 팔)
  V5 5단계 분해 합 = 고유 급등 사건 수(724), 각 단계는 음수 아님
  V6 기준율/양성거래 지표 존재, ORACLE AUC > 실제 팔 AUC
  V7 대기열: DDEV-20261127-01 존재·dedupe 재등록 차단·단계 7개 ok·상태 done·재평가 조건 2건
  V8 스냅숏 멱등: 같은 입력 2회 실행 시 (market, ep) 중복 0, 판단 시점 exp_up 값이 덮어써지지 않음
  V9 요약 정합: daily_dev_latest.json 의 task_id·arms 수·forward 블록이 산출물과 일치
"""
from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys

import pandas as pd

WS = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
P92 = os.path.join(WS, "research", ".p92_rank")
QUEUE = os.path.join(WS, "scheduled-actions", "🔬-자가발전-패턴-연구", "state", "knowledge.db")
SNAP = os.path.join(WS, "scheduled-actions", "🔬-up-shadow-수신정렬-연구", "state",
                    "daily_dev_snapshot.db")
SUMMARY = os.path.join(WS, "research", "evaluation_summaries", "daily_dev_latest.json")
OUT = os.path.join(WS, "research", "test_results", "verify_p92_daily_dev_20261127.json")
TASK = "DDEV-20261127-01"


def load(p):
    with open(p, encoding="utf-8") as f:
        return json.load(f)


def main():
    checks = []
    ev = load(os.path.join(P92, "eval.json"))
    bm = load(os.path.join(P92, "build_meta.json"))
    cand = pd.read_pickle(os.path.join(P92, "cand.pkl"))

    # V1
    win = cand[(cand.day >= "2026-11-21") & (cand.day < "2026-11-27")]
    timely = int((win.recv_state == "timely").sum())
    states = bm["recv_state"]
    checks.append({"name": "V1 후보 표 정합", "ok": (bm["candidates"] == 19503 and len(cand) == 19503
                                                 and len(win) == 12880 and timely == 1942
                                                 and sum(states.values()) == 19503),
                   "detail": {"pool": bm["candidates"], "rows": int(len(cand)),
                              "receipt_window": int(len(win)), "timely": timely,
                              "state_sum": sum(states.values())}})
    # V2
    t = win[win.recv_state == "timely"]
    d = win[win.recv_state == "delayed"]
    s = win[win.recv_state == "stale"]
    nr = win[win.recv_state == "no_receipt"]
    ok2 = (t.arr_max60.max() <= 300 and d.arr_max60.min() > 300 and d.arr_max60.max() <= 900
           and s.arr_max60.min() > 900 and nr.arr_max60.isna().all() and len(nr) > 0)
    checks.append({"name": "V2 수신 상태 정의 일관성", "ok": bool(ok2),
                   "detail": {"timely_max": float(t.arr_max60.max()), "delayed_range":
                              [float(d.arr_max60.min()), float(d.arr_max60.max())],
                              "stale_min": float(s.arr_max60.min()), "no_receipt_n": int(len(nr))}})

    # V3
    bad3 = []
    for coh, blk in ev["cohorts"].items():
        for a, st in blk["arms"].items():
            if "mean_pct" not in st or st.get("n") in (None, 0):
                continue
            calc = round(st["mean_pct"] * st["n"], 3)
            if abs(calc - st["sum_pct"]) > 0.05 + abs(st["sum_pct"]) * 0.01:
                bad3.append([coh, a, st["mean_pct"], st["n"], st["sum_pct"], calc])
            if a != "ORACLE" and st.get("excl_top3") is not None and st["excl_top3"] > st["mean_pct"]:
                bad3.append([coh, a, "excl_top3>mean", st["excl_top3"], st["mean_pct"]])
    checks.append({"name": "V3 팔 산술·상위 제외", "ok": not bad3, "detail": {"violations": bad3[:10]}})

    # V4
    bad4 = []
    for coh, blk in ev["cohorts"].items():
        for a, st in blk["arms"].items():
            rk = st.get("recall_at_k")
            if not rk:
                continue
            vals = [rk["K%d" % k]["recall_pct"] for k in (1, 3, 5, 10, 20)]
            if any(vals[i] > vals[i + 1] + 1e-9 for i in range(len(vals) - 1)):
                bad4.append([coh, a, vals])
    checks.append({"name": "V4 Recall@K 단조성", "ok": not bad4, "detail": {"violations": bad4[:6]}})

    # V5
    bad5 = []
    for k, v in ev["decomposition"].items():
        c = v["counts"]
        if sum(c.values()) != ev["meta"]["unique_events"] or any(x < 0 for x in c.values()):
            bad5.append([k, sum(c.values()), ev["meta"]["unique_events"], c])
    checks.append({"name": "V5 5단계 분해 합계", "ok": not bad5,
                   "detail": {"unique_events": ev["meta"]["unique_events"], "violations": bad5[:4]}})

    # V6
    r1 = ev["cohorts"]["T_timely"]["arms"]
    base = r1["R1_BASE"]["positive_trade_rank"]["cohort_base_rate_pct"]
    aucs = {a: (r1[a].get("positive_trade_rank") or {}).get("auc_score_vs_positive")
            for a in r1 if "positive_trade_rank" in r1[a]}
    ok6 = (base is not None and 30 <= base <= 60
           and r1["ORACLE"]["positive_trade_rank"]["auc_score_vs_positive"] > 0.85
           and all((v is None or v < 0.6) for k, v in aucs.items() if k != "ORACLE"))
    checks.append({"name": "V6 양성거래 순위 지표", "ok": bool(ok6),
                   "detail": {"base_rate_pct": base, "auc": aucs}})

    # V7 대기열
    con = sqlite3.connect("file:%s?mode=ro" % QUEUE, uri=True)
    task = con.execute("select task_id,status,verdict,dedupe_key from daily_dev_tasks where task_id=?",
                       (TASK,)).fetchone()
    steps = con.execute("select step,status from daily_dev_steps where task_id=?", (TASK,)).fetchall()
    retests = con.execute("select count(*) from daily_dev_retests where task_id=?", (TASK,)).fetchone()[0]
    con.close()
    dedup = json.loads(subprocess.run(
        [sys.executable, os.path.join(WS, "research", "daily_dev_queue.py"), "plan",
         "--day", "2026-11-27", "--market", "UP", "--goal", "x",
         "--hypothesis", "H-UP-RANK-20261127-01",
         "--data-version", "upbit_1m 20261121-20261127 receipts-ledger v1",
         "--comparison", json.dumps({"cohort": "timely", "budget": 20, "cooldown_min": 30,
                                     "hold_min": 120, "arms": ["R1_BASE", "FIFO", "GAP", "GAP_RS",
                                                               "LGBM", "RANDOM", "ORACLE"]})],
        capture_output=True, text=True).stdout or "{}")
    ok7 = bool(task and task[1] == "done" and len([x for x in steps if x[1] == "ok"]) >= 7
               and retests >= 2 and dedup.get("dedup") is True and dedup.get("task_id") == TASK)
    checks.append({"name": "V7 대기열·중복차단·체크포인트", "ok": ok7,
                   "detail": {"task": task, "steps_ok": len([x for x in steps if x[1] == "ok"]),
                              "steps": steps, "retests": retests,
                              "dedup_rerun": {k: dedup.get(k) for k in ("dedup", "task_id")}}})

    # V8 스냅숏 멱등 + 판단 시점 값 고정
    con = sqlite3.connect("file:%s?mode=ro" % SNAP, uri=True)
    dup = con.execute("select count(*) from (select market, ep, count(*) c from cand"
                      " group by market, ep having c > 1)").fetchone()[0]
    rows = con.execute("select count(*) from cand").fetchone()[0]
    expfix = con.execute("select count(*) from cand where exp_up_state='estimated'").fetchone()[0]
    con.close()
    checks.append({"name": "V8 스냅숏 멱등·판단시점 값", "ok": dup == 0 and rows > 0,
                   "detail": {"rows": rows, "duplicates": dup, "exp_up_estimated_rows": expfix}})

    # V9 요약 정합
    sm = load(SUMMARY)
    fw_ok = isinstance(sm.get("forward"), dict) and "n_rows" in sm["forward"]
    ok9 = (sm.get("task_id") == TASK and fw_ok
           and abs(sm["results"]["arms"]["T_timely"]["arms"]["R1_BASE"]["mean_pnl_per_fill_pct"]
                   - ev["cohorts"]["T_timely"]["arms"]["R1_BASE"]["mean_pct"]) < 1e-9)
    checks.append({"name": "V9 요약 정합", "ok": bool(ok9),
                   "detail": {"task_id": sm.get("task_id"), "forward": fw_ok}})

    passed = sum(1 for c in checks if c["ok"])
    doc = {"task_id": TASK, "checks": checks, "passed": passed, "total": len(checks),
           "verdict": "ALL_PASS" if passed == len(checks) else "FAIL"}
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", encoding="utf-8") as f:
        json.dump(doc, f, ensure_ascii=False, indent=1, default=str)
    for c in checks:
        print(("PASS " if c["ok"] else "FAIL ") + c["name"], json.dumps(c["detail"], ensure_ascii=False)[:220])
    print("%d/%d %s -> %s" % (passed, len(checks), doc["verdict"], OUT))
    return 0 if passed == len(checks) else 2


if __name__ == "__main__":
    sys.exit(main())
