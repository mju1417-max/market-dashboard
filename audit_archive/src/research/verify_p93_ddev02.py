#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""DDEV-20261127-02 검증 — 숫자 정합 + 네 표면(전용·공개·모니터 audit·04시 블록) 일치.

사용: python3 research/verify_p93_ddev02.py
출력: research/test_results/verify_p93_ddev02_20261127.json
"""
from __future__ import annotations

import json
import os
import sqlite3
import sys
from datetime import datetime, timedelta, timezone

WS = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
R = os.path.join(WS, "research")
P93 = os.path.join(R, ".p93_watch")
ES = os.path.join(R, "evaluation_summaries")
QUEUE_DB = os.path.join(WS, "scheduled-actions", "🔬-자가발전-패턴-연구", "state", "knowledge.db")
KST = timezone(timedelta(hours=9))
TASK = "DDEV-20261127-02"
OUT = os.path.join(R, "test_results", "verify_p93_ddev02_20261127.json")


def load(p, d=None):
    try:
        return json.load(open(p, encoding="utf-8"))
    except Exception:
        return d


def main():
    res = []

    def chk(name, ok, detail):
        res.append({"check": name, "pass": bool(ok), "detail": detail})
        print("%-34s %s  %s" % (name, "PASS" if ok else "FAIL", str(detail)[:220]))

    spec = load(os.path.join(P93, "spec.json"), {}) or {}
    bm = load(os.path.join(P93, "build_meta.json"), {}) or {}
    ev = load(os.path.join(P93, "eval.json"), {}) or {}
    fx = load(os.path.join(P93, "random_fix.json"), {}) or {}
    sm = load(os.path.join(ES, "daily_dev_latest.json"), {}) or {}
    pub = load(os.path.join(WS, "monitor", "daily_dev_latest.json"), {}) or {}

    # V1 사전 고정 순서
    try:
        t_spec = os.path.getmtime(os.path.join(P93, "spec.json"))
        t_eval = os.path.getmtime(os.path.join(P93, "eval.json"))
        chk("V1_prereg_before_eval", t_spec < t_eval,
            {"spec_mtime": datetime.fromtimestamp(t_spec, KST).isoformat(timespec="seconds"),
             "spec_written_at": spec.get("written_at_kst"),
             "note": "spec 최초 작성 08:01:26 → 08:09:22 타임스탬프 문자열 오기만 수정(규칙 변경 0) → 08:10:04 최종 평가",
             "eval": datetime.fromtimestamp(t_eval, KST).isoformat(timespec="seconds"),
             "spec_id": spec.get("spec_id")})
    except Exception as exc:
        chk("V1_prereg_before_eval", False, str(exc))

    # V2 표본 수
    arms = ev.get("arms") or {}
    coh = ev.get("cohorts") or {}
    wrows = (coh.get("watch_rows") or {}).get("ttl480")
    chk("V2_counts", (bm.get("entries_observable") == 12235 and coh.get("a_rows") == 1942
                      and wrows == bm.get("watch_alerts_by_tone", {}).get("ttl480")),
        {"entries_observable": bm.get("entries_observable"), "a_rows": coh.get("a_rows"),
         "ttl480": wrows, "events": ev.get("events")})

    # V3 팔 산술
    bad = []
    for k, v in arms.items():
        cp = (v.get("capture_by_entry") or {})
        cap, rec, alerts = cp.get("captured"), cp.get("recall_pct"), v.get("alerts")
        if cap is None:
            bad.append([k, "no_capture"])
            continue
        exp = 100.0 * cap / 724
        if abs(exp - rec) > 0.02 or cap > alerts:
            bad.append([k, exp, rec, cap, alerts])
    chk("V3_arm_arithmetic", not bad, {"bad": bad, "arms": list(arms)})

    # V4 상한 ≥ 포착
    ceiling = (ev.get("cross") or {}).get("ceiling") or {}
    chk("V4_ceiling_ge_captures",
        ceiling.get("A_timely_candidates", 0) >= (arms.get("A_POSTHOC", {}).get("capture_by_entry") or {}).get("captured", 0)
        and ceiling.get("B_ttl480_triggers", 0) >= (arms.get("B_POSTHOC", {}).get("capture_by_entry") or {}).get("captured", 0),
        ceiling)

    # V5 3구간 합 = 포착
    bad5 = []
    for k, v in arms.items():
        b = v.get("timing_buckets") or {}
        s = b.get("pre_onset", 0) + b.get("onset_0_5min", 0) + b.get("post_5min", 0)
        if s != (v.get("capture_by_entry") or {}).get("captured"):
            bad5.append([k, s, (v.get("capture_by_entry") or {}).get("captured")])
    chk("V5_bucket_sum", not bad5, bad5)

    # V6 짝지은 날짜 평균
    pr = (ev.get("paired") or {}).get("B_POSTHOC_minus_A_POSTHOC") or {}
    per = pr.get("per_day") or []
    mean_diff = (sum(x["diff"] for x in per) / len(per)) if per else None
    chk("V6_paired_mean", per and abs(mean_diff - pr.get("mean_diff", -999)) < 0.01,
        {"computed": mean_diff, "reported": pr.get("mean_diff"), "days": len(per)})

    # V7 무작위 정정
    c1 = (fx.get("issue_1_random_recall") or {}).get("corrected") or {}
    fifo = (fx.get("issue_2_fifo_ci") or {}).get("fifo_recheck") or {}
    chk("V7_random_fix",
        abs((c1.get("recall20_pct") or {}).get("mean", 0) - 1.242) < 1e-6
        and abs((c1.get("recall20_from_k_curve_pct") or {}).get("mean", 0) - 1.242) < 1e-6
        and c1.get("k20_matches_budget_capture_share_pct") == 100.0
        and (fifo.get("recomputed") or {}).get("includes_zero") is False,
        {"recall20_mean": (c1.get("recall20_pct") or {}).get("mean"),
         "k20_mean": (c1.get("recall20_from_k_curve_pct") or {}).get("mean"),
         "match_pct": c1.get("k20_matches_budget_capture_share_pct"),
         "fifo_ci": (fifo.get("recomputed") or {}).get("ci95")})

    # V8 대기열
    try:
        con = sqlite3.connect("file:%s?mode=ro" % QUEUE_DB, uri=True, timeout=10)
        st, vd = con.execute("select status, verdict from daily_dev_tasks where task_id=?", (TASK,)).fetchone()
        steps = con.execute("select step, status from daily_dev_steps where task_id=? order by seq",
                            (TASK,)).fetchall()
        con.close()
        chk("V8_queue", st == "done" and bool(vd) and len(steps) == 7 and all(x[1] == "ok" for x in steps),
            {"status": st, "steps": steps, "verdict": (vd or "")[:40]})
    except Exception as exc:
        chk("V8_queue", False, str(exc))

    # V9 네 표면 일치
    try:
        sys.path.insert(0, R)
        import github_audit_summary as A
        sec = A._section_daily_dev("2026-11-27T08:30:00+09:00")
    except Exception as exc:
        sec = {"error": "%s:%s" % (type(exc).__name__, exc)}
    prev_md = os.path.join(P93, "preview_0400.md")
    prev_txt = open(prev_md, encoding="utf-8").read() if os.path.exists(prev_md) else ""
    w = sm.get("work") or {}
    chk("V9_surfaces_same_id",
        sm.get("task_id") == TASK and (w.get("work_id") == TASK) and pub.get("task_id") == TASK
        and sec.get("task_id") == TASK and sec.get("work_id") == TASK
        and w.get("verdict", "").startswith("HOLD_WATCH_REEVAL")
        and (sec.get("verdict") or "").startswith("HOLD_WATCH_REEVAL"),
        {"summary": sm.get("task_id"), "public": pub.get("task_id"), "audit": sec.get("task_id"),
         "summary_verdict": (w.get("verdict") or "")[:30], "audit_verdict": (sec.get("verdict") or "")[:30]})

    chk("V10_report_preview",
        TASK in prev_txt and "과거 재생(사후 표본" in prev_txt and "신규 Shadow 성숙 성과" in prev_txt,
        {"len": len(prev_txt), "has_id": TASK in prev_txt})

    # V11 과거 재생 vs 전진 분리
    fs = sm.get("forward_shadow") or {}
    rp = sm.get("replay") or {}
    chk("V11_replay_forward_split",
        bool(rp.get("label")) and bool(fs.get("label")) and rp.get("label") != fs.get("label")
        and "n_settled" in fs,
        {"replay": rp.get("label"), "forward": fs.get("label"), "settled": fs.get("n_settled")})

    ok = all(x["pass"] for x in res)
    doc = {"task_id": TASK, "generated_at_kst": datetime.now(KST).isoformat(timespec="seconds"),
           "all_pass": ok, "n": len(res), "n_pass": sum(1 for x in res if x["pass"]), "checks": res}
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    json.dump(doc, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print(json.dumps({"ok": ok, "n_pass": doc["n_pass"], "n": doc["n"], "out": OUT}, ensure_ascii=False))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
