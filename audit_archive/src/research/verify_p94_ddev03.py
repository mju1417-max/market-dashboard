#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""92차 DDEV-20261127-03 검증 — 숫자 정합·사전 고정 순서·표면 일치·경계 무변경(읽기 전용).

검사 12개(V1~V12)를 실제 산출물에서 다시 계산해 대조한다. 쓰기: research/test_results/verify_p94_ddev03_<일자>.json
사용: python3 research/verify_p94_ddev03.py [--date 20261127]
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
from datetime import datetime, timedelta, timezone

WS = "<WORKSPACE>"
R = os.path.join(WS, "research")
P94 = os.path.join(R, ".p94_mix")
P93 = os.path.join(R, ".p93_watch")
ES = os.path.join(R, "evaluation_summaries")
QUEUE = os.path.join(WS, "scheduled-actions", "🔬-자가발전-패턴-연구", "state", "knowledge.db")
KST = timezone(timedelta(hours=9))
TASK = "DDEV-20261127-03"


def load(p, d=None):
    try:
        with open(p, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return d


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", default="20261127")
    a = ap.parse_args(argv)
    checks = []

    def chk(name, ok, detail):
        checks.append({"id": name, "pass": bool(ok), "detail": detail})

    ev = load(os.path.join(P94, "eval_diag.json"), {}) or {}
    bm = load(os.path.join(P94, "build_meta_diag.json"), {}) or {}
    frz = load(os.path.join(P94, "frozen_thresholds.json"), {}) or {}
    fix = load(os.path.join(P93, "eval.json"), {}) or {}
    arms = ev.get("arms") or {}

    # V1 사전 고정 순서 — spec 이 평가 산출물보다 먼저
    mspec = os.stat(os.path.join(P94, "spec.json")).st_mtime if os.path.exists(os.path.join(P94, "spec.json")) else 0
    meval = os.stat(os.path.join(P94, "eval_diag.json")).st_mtime if os.path.exists(os.path.join(P94, "eval_diag.json")) else 0
    chk("V1_prereg_before_eval", bool(mspec and meval and mspec < meval),
        {"spec_mtime": datetime.fromtimestamp(mspec, KST).strftime("%H:%M:%S"),
         "eval_mtime": datetime.fromtimestamp(meval, KST).strftime("%H:%M:%S")})

    # V2 표본 수
    rows = bm.get("rows") or {}
    chk("V2_sample_counts", (rows.get("A") == 1942 and rows.get("B") == 1373 and bm.get("days") == 6
                             and (bm.get("lgbm") or {}).get("scored_pct") == 100.0),
        {"A": rows.get("A"), "B": rows.get("B"), "days": bm.get("days"), "lgbm": bm.get("lgbm")})

    # V3 p93 재현 — A_SEQ·B_SEQ 가 DDEV-02 값과 일치
    rep = ev.get("reproduction") or {}
    ok3 = all((rep.get(k) or {}).get("alerts", {}).get("match") for k in ("A_SEQ", "B_SEQ"))
    chk("V3_reproduces_p93", ok3, rep)

    # V4 팔 산술 — 포착 ≤ 알림, 일별 20건 한도
    worst = {}
    ok4 = True
    for nm, b in arms.items():
        cap = (b.get("capture") or {}).get("captured")
        al = b.get("alerts")
        over = [d for d, v in (b.get("by_day") or {}).items() if v.get("alerts", 0) > 20]
        cap_over = cap is None or al is None or cap > al
        ok4 &= (not over) and (not cap_over) and ((cap or 0) <= 724)
        worst[nm] = {"alerts": al, "captures": cap, "days_over_20": over}
    chk("V4_arm_arithmetic", ok4, worst)

    # V5 미사용 슬롯 = 120 - 알림
    ok5 = all((b.get("unused_slots") == 120 - b.get("alerts")) for b in arms.values())
    chk("V5_unused_slots", ok5, {nm: {"unused": b.get("unused_slots"), "alerts": b.get("alerts")}
                                for nm, b in arms.items()})

    # V6 새 포착/밀려난 포착 산술
    def hits(k):
        return set((arms.get(k) or {}).get("hits", {}).keys())
    ok6 = True
    det = {}
    for k in ("C_GAPRS", "C_LGBM", "C_R1"):
        b = arms.get(k) or {}
        new = len(hits(k) - hits("A_SEQ"))
        dis = len(hits("A_SEQ") - hits(k))
        ok = (new == b.get("new_capture_vs_A")) and (dis == b.get("displaced_A_capture"))
        ok6 &= ok
        det[k] = {"new_calc": new, "new_reported": b.get("new_capture_vs_A"),
                  "displaced_calc": dis, "displaced_reported": b.get("displaced_A_capture")}
    chk("V6_new_displaced_math", ok6, det)

    # V7 고정 문턱 일치
    th = ev.get("thresholds") or {}
    ok7 = all(frz.get(k) is not None and abs(float(frz[k]) - float(th.get(k, 1e18))) < 1e-9 for k in
              ("theta_A", "theta_B", "theta_C_GAPRS", "theta_C_LGBM", "theta_C_R1"))
    chk("V7_frozen_thresholds", ok7, {"frozen": frz, "eval": th})

    # V8 대기열 — 7단계 ok·판정·재평가 2건
    con = sqlite3.connect("file:%s?mode=ro" % QUEUE, uri=True, timeout=15)
    steps = con.execute("select step, status from daily_dev_steps where task_id=? order by seq", (TASK,)).fetchall()
    task = con.execute("select status, verdict, next_action from daily_dev_tasks where task_id=?", (TASK,)).fetchone()
    rets = con.execute("select hypothesis_id, status from daily_dev_retests where task_id=?", (TASK,)).fetchall()
    chk("V8_queue", bool(task and task[0] == "done" and len(steps) == 7
                         and all(s[1] == "ok" for s in steps) and len([r for r in rets if r[0].startswith("H-UP-MIX")]) >= 2),
        {"status": task and task[0], "steps": dict(steps), "retests": dict(rets)})

    # V9 표면 일치 — 전용/공개/04시 블록
    d1 = load(os.path.join(ES, "daily_dev_latest.json"), {}) or {}
    d2 = load(os.path.join(WS, "monitor", "daily_dev_latest.json"), {}) or {}
    same = (d1.get("task_id") == TASK and d2.get("task_id") == TASK
            and ((d1.get("work") or {}).get("work_id") == (d2.get("work") or {}).get("work_id") == TASK))
    blk = ""
    try:
        sys.path.insert(0, R)
        import p91_blocks as B
        out = B.daily_dev_block({"cutoff_dt": datetime(2026, 11, 28, 4, 0, tzinfo=KST)})
        blk = "\n".join(out["lines"])
    except Exception as exc:
        blk = "ERROR %s" % exc
    chk("V9_surfaces", bool(same and (TASK in blk) and ("혼합 팔 6일 진단" in blk)),
        {"private_summary": os.path.join(ES, "daily_dev_latest.json"), "public_summary": "monitor/daily_dev_latest.json",
         "same_task": same, "block_has_task": TASK in blk, "block_has_mixed": "혼합 팔 6일 진단" in blk})

    # V10 KR·US 원인 가설·세션 조건
    hyps = {r[0]: r[1] for r in con.execute(
        "select hypothesis_id, status from hypotheses where hypothesis_id like 'P91_KR_REBOUND%' or"
        " hypothesis_id like 'P91_US_REBOUND%'")}
    kr = con.execute("select count(*) from daily_dev_retests where hypothesis_id like 'P91_KR%'").fetchone()[0]
    us = con.execute("select count(*) from daily_dev_retests where hypothesis_id like 'P91_US%'").fetchone()[0]
    watch = load(os.path.join(R, ".p94_krus", "session_watch.json"), {}) or {}
    conds = [json.loads(r[0]) for r in con.execute(
        "select condition_json from daily_dev_retests where hypothesis_id like 'P91_%REBOUND%'")]
    eps = {c.get("market"): c.get("session_open_ep") for c in conds}
    chk("V10_krus_hypotheses", bool(len(hyps) == 4 and kr >= 2 and us >= 2
                                    and eps.get("KR") == 1795737600 and eps.get("US") == 1795770000
                                    and watch.get("state") in ("waiting", "due")),
        {"hypotheses": hyps, "kr_retests": kr, "us_retests": us, "session_open_ep": eps,
         "watch_state": watch.get("state"), "watch_due": watch.get("due")})
    con.close()

    # V11 P91 shadow — 등록 상태·전진 신호 분리·필드 연결
    led = load(os.path.join(WS, "scheduled-actions", "🔬-p91-up-상승지속-shadow", "state", "p91_up_shadow.json"), {}) or {}
    meta = load(os.path.join(WS, "scheduled-actions", "🔬-p91-up-상승지속-shadow", "meta.json"), {}) or {}
    sigs = led.get("signals") or []
    fields_ok = all(all(k in s for k in ("first_received_at", "decision_at", "mock_alert", "entry_possible_at",
                                         "expected_rise_state", "reference_max_rise_pct")) for s in sigs) if sigs else True
    chk("V11_p91_shadow", bool(meta.get("registered_at") and led.get("rule_id") == "P91_UP_DIPRESUME_R1"
                               and fields_ok and (led.get("verify_plan") or {}).get("min_labelled") == 200),
        {"registered_at_utc": meta.get("registered_at"), "last_tick": led.get("last_tick_at"),
         "signals": len(sigs), "prospective": sum(1 for s in sigs if s.get("capture_class") == "prospective"),
         "catch_up": sum(1 for s in sigs if s.get("capture_class") == "catch_up_window"),
         "fields_ok": fields_ok, "verify_plan": led.get("verify_plan")})

    # V12 경계 — 실거래·발송 잠금 무변경
    locks = {}
    for name in ("🚀-실시간-추천-발송-연결", "📈-업비트-모의투자-분석"):
        p = os.path.join(WS, "scheduled-actions", name, "meta.json")
        locks[name] = (load(p, {}) or {}).get("live_enabled")
    p91 = load(os.path.join(WS, "scheduled-actions", "🔬-p91-up-상승지속-shadow", "meta.json"), {}) or {}
    chk("V12_no_live_change", (p91.get("live_enabled") in (None, False)) and
        all(v in (None, False) for v in locks.values()),
        {"p91": p91.get("live_enabled"), "locks": locks,
         "note": "이 작업은 실주문·발송·동결 전략을 건드리지 않았다(코드 경로에 주문/발송 호출 없음)"})

    npass = sum(1 for c in checks if c["pass"])
    doc = dict(task_id=TASK, at_kst=datetime.now(KST).isoformat(timespec="seconds"),
               checks=checks, n_pass=npass, n_total=len(checks),
               result=("ALL_PASS" if npass == len(checks) else "PARTIAL"))
    os.makedirs(os.path.join(R, "test_results"), exist_ok=True)
    out = os.path.join(R, "test_results", "verify_p94_ddev03_%s.json" % a.date)
    json.dump(doc, open(out, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    for c in checks:
        print(("PASS " if c["pass"] else "FAIL ") + c["id"])
    print("%d/%d %s -> %s" % (npass, len(checks), doc["result"], out))
    return 0 if npass == len(checks) else 1


if __name__ == "__main__":
    sys.exit(main())
