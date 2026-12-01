#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""92차 DDEV-20261127-03 요약 — `daily_dev_latest.json` + `monitor/daily_dev_latest.json` (DDEV-03).

왜 이 구조인가
  04시 보고(`p91_blocks.daily_dev_block`)와 공개 모니터(`github_audit_summary._section_daily_dev`)가 같은 파일의
  `work` 블록을 읽는다. DDEV-03(혼합 팔)이 '가장 최근 일일 개발'이므로 이 파일을 DDEV-03 내용으로 갱신한다.
  · `work.result.mixed` — 혼합 팔 진단(6일) 전용 블록. 04시 보고는 이 블록이 있으면 그 줄을 쓴다.
  · `work.result.replay` — 기존(audit 스키마) 호환용: A_POSTHOC=A_SEQ, B_POSTHOC=C_GAPRS 로 채우고
    `kind` 로 '혼합 팔 진단'임을 명시한다(다른 이름으로 오해되지 않게).
  · `work.result.forward_shadow` — 판단 시점에 기록된 신규 Shadow 성숙 표본(사후 재생과 분리).

읽는 것: research/.p94_mix/{eval_diag,build_meta_diag,forward_status}.json · spec.json · knowledge.db
쓰는 것: research/evaluation_summaries/daily_dev_latest.json · monitor/daily_dev_latest.json
사용: python3 research/p94_mix_summary.py [--no-public]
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
ES = os.path.join(R, "evaluation_summaries")
MON = os.path.join(WS, "monitor")
QUEUE_DB = os.path.join(WS, "scheduled-actions", "🔬-자가발전-패턴-연구", "state", "knowledge.db")
SNAP_DB = os.path.join(WS, "scheduled-actions", "🔬-up-shadow-수신정렬-연구", "state", "daily_dev_snapshot.db")
KST = timezone(timedelta(hours=9))
TASK = "DDEV-20261127-03"
PREV = "DDEV-20261127-02"
OUT = os.path.join(ES, "daily_dev_latest.json")
PUB = os.path.join(MON, "daily_dev_latest.json")


def load(p, d=None):
    try:
        with open(p, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return d


def now_iso():
    return datetime.now(KST).isoformat(timespec="seconds")


def queue_state(task):
    if not os.path.exists(QUEUE_DB):
        return {"available": False}
    con = sqlite3.connect("file:%s?mode=ro" % QUEUE_DB, uri=True, timeout=15)
    cols = [d[1] for d in con.execute("pragma table_info(daily_dev_tasks)")]
    row = con.execute("select * from daily_dev_tasks where task_id=?", (task,)).fetchone()
    steps = [dict(zip(["step", "seq", "status", "started_at", "finished_at"], r))
             for r in con.execute("select step, seq, status, started_at, finished_at from daily_dev_steps"
                                  " where task_id=? order by seq", (task,))]
    retests = [dict(zip(["retest_id", "hypothesis_id", "reason", "condition_json", "status"], r))
               for r in con.execute("select retest_id, hypothesis_id, reason, condition_json, status"
                                    " from daily_dev_retests where task_id=?", (task,))]
    con.close()
    return {"available": True, "task": dict(zip(cols, row)) if row else None, "steps": steps, "retests": retests}


def forward_state():
    if not os.path.exists(SNAP_DB):
        return {"available": False}
    con = sqlite3.connect("file:%s?mode=ro" % SNAP_DB, uri=True, timeout=10)
    n, settled = con.execute("select count(*), sum(settled_at is not null) from cand").fetchone()
    pnls = [r[0] for r in con.execute("select pnl_pct from cand where pnl_pct is not null")]
    first = con.execute("select min(first_seen_at) from cand").fetchone()[0]
    last = con.execute("select max(first_seen_at) from cand").fetchone()[0]
    con.close()
    return {"available": True, "n_rows": int(n or 0), "n_settled": int(settled or 0),
            "first_seen_at": first, "last_seen_at": last,
            "matured_pnl": {"n": len(pnls), "mean_pnl_pct": (round(sum(pnls) / len(pnls), 4) if pnls else None)},
            "note": ("성숙 0건 — 판단 시점에 기록한 전진 표본은 진입 후 200분 채점에서만 성숙한다. "
                     "DDEV-03 의 혼합 팔 전진 평가는 별도로 2026-11-27 09:00 KST 이후 구간을 쓴다"
                     if not settled else "성숙 표본만 집계(사후 재생과 분리).")}


def build_public(doc):
    w = doc.get("work") or {}
    mx = ((w.get("result") or {}).get("mixed") or {})
    return {
        "schema": 2, "kind": "daily_dev_latest_public", "task_id": doc.get("task_id"),
        "generated_at": doc.get("generated_at_kst"), "market": w.get("market"),
        "objective": w.get("goal"),
        "labels": doc.get("labels"),
        "work": {"work_id": w.get("work_id"), "date_kst": w.get("date_kst"), "market": w.get("market"),
                 "goal": w.get("goal"), "started_kst": w.get("started_kst"),
                 "finished_kst": w.get("finished_kst"), "evaluated_n": w.get("evaluated_n"),
                 "evaluated_detail": w.get("evaluated_detail"), "comparators": w.get("comparators"),
                 "verdict": w.get("verdict"), "blocked_reason": w.get("blocked_reason"),
                 "next_task": w.get("next_task"), "not_run": w.get("not_run"),
                 "evidence_paths": w.get("evidence_paths")},
        "mixed": {"window": mx.get("window"), "events": mx.get("events"),
                  "arms": {k: {kk: (v or {}).get(kk) for kk in
                               ("alerts", "captures", "recall_pct", "mean_pnl_pct", "ci95", "unused_slots",
                                "false_alarms", "new_capture_vs_A", "displaced_A_capture")}
                           for k, v in (mx.get("arms") or {}).items()},
                  "note": mx.get("note")},
        "replay": doc.get("replay"),
        "forward_shadow": doc.get("forward_shadow"),
        "correction": doc.get("correction"),
        "queue": {"task_id": TASK, "verdict_status": ((doc.get("queue") or {}).get("task") or {}).get("status"),
                  "steps": {s["step"]: s["status"] for s in ((doc.get("queue") or {}).get("steps") or [])},
                  "retests": [{k: r.get(k) for k in ("retest_id", "hypothesis_id", "status")}
                              for r in ((doc.get("queue") or {}).get("retests") or [])]},
        "note": ("과거 6일은 **진단용**, 판정은 사전 고정 규칙 이후(2026-11-27 09:00 KST~) 신규 전진에서만. "
                 "실전·발송·동결 전략 무변경(live_enabled=false)."),
    }


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--no-public", action="store_true")
    a = ap.parse_args(argv)
    ev = load(os.path.join(P94, "eval_diag.json"), {}) or {}
    bm = load(os.path.join(P94, "build_meta_diag.json"), {}) or {}
    sp = load(os.path.join(P94, "spec.json"), {}) or {}
    fw = load(os.path.join(P94, "forward_status.json"), {}) or {}
    g = (ev.get("arms") or {})
    th = ev.get("thresholds") or {}
    q = queue_state(TASK)
    fstate = forward_state()

    def A(nm):
        return g.get(nm) or {}

    def cap(nm):
        return (A(nm).get("capture") or {})

    arms = {}
    for nm in ("A_SEQ", "B_SEQ", "C_GAPRS", "C_LGBM", "C_R1"):
        b = A(nm)
        arms[nm] = dict(alerts=b.get("alerts"), fills=b.get("fills"),
                        captures=cap(nm).get("captured"), recall_pct=cap(nm).get("recall_pct"),
                        lead_median_min=cap(nm).get("lead_median_min"),
                        mean_pnl_pct=(b.get("pnl") or {}).get("mean_pct"),
                        ci95=(b.get("pnl") or {}).get("ci95"),
                        median_pnl_pct=(b.get("pnl") or {}).get("median_pct"),
                        pf=(b.get("pnl") or {}).get("pf"),
                        excl_top1_pct=(b.get("pnl") or {}).get("excl_top1"),
                        unused_slots=b.get("unused_slots"), unused_per_day=b.get("unused_slots_per_day"),
                        false_alarms=(b.get("false_alarms") or {}).get("n"),
                        false_alarm_pnl_pct=(b.get("false_alarms") or {}).get("mean_pnl_pct"),
                        new_capture_vs_A=b.get("new_capture_vs_A"),
                        displaced_A_capture=b.get("displaced_A_capture"),
                        round_competition=b.get("round_competition"),
                        median_entry_delay_min=b.get("median_entry_delay_min"),
                        median_entry_gap_pct=b.get("median_entry_gap_pct"),
                        by_day=b.get("by_day"))
    mixed = dict(window=ev.get("window"), dev=ev.get("dev"), test=ev.get("test"),
                 events=(A("A_SEQ").get("capture") or {}).get("events"),
                 arms=arms, paired=ev.get("paired"), split=ev.get("split"), timing=ev.get("timing"),
                 thresholds=th, reproduction=ev.get("reproduction"), spec_id=sp.get("spec_id"),
                 role="diagnostic_only",
                 note=("6일(11-21~26) 진단 전용 — 이 표에서 팔을 고르지 않는다. 관찰목록 트리거는 이미 상승이 시작된 상태라 "
                       "'갭+상대강도'와 구조적으로 반대다(GAP_RS 승자의 9%만 관찰목록). 판정은 규칙을 고정한 뒤인 "
                       "2026-11-27 09:00 KST 이후 전진 3일·60건에서만 한다."))
    replay = dict(kind="mixed_arm_diagnostic", window=ev.get("window"), test=ev.get("test"),
                  events=(A("A_SEQ").get("capture") or {}).get("events"),
                  arms={"A_POSTHOC": dict(recall_pct=cap("A_SEQ").get("recall_pct"),
                                          captured=cap("A_SEQ").get("captured"),
                                          mean_pnl_pct=(A("A_SEQ").get("pnl") or {}).get("mean_pct"),
                                          label="A_SEQ(기존 순차)"),
                        "B_POSTHOC": dict(recall_pct=cap("C_GAPRS").get("recall_pct"),
                                          captured=cap("C_GAPRS").get("captured"),
                                          mean_pnl_pct=(A("C_GAPRS").get("pnl") or {}).get("mean_pct"),
                                          new_capture_339=A("C_GAPRS").get("new_capture_vs_A"),
                                          label="C_GAPRS(혼합·회차 경쟁)")},
                  gate={"decision": "DIAGNOSTIC_ONLY", "rule": (sp.get("decision") or {}).get("adopt_shadow_if")},
                  note="audit 스키마 호환용 — A_POSTHOC=A_SEQ, B_POSTHOC=C_GAPRS(혼합)로 매핑했다(kind 로 명시).")
    v = dict(
        A_SEQ="86건·포착17(2.35%)·-0.70%", B_SEQ="90건·포착14(1.93%)·+0.07%",
        C_GAPRS="89건·포착18(2.49%)·-0.50%, 새 포착4·밀려남3·B승자9%",
        C_LGBM="77건·포착6(0.83%)·+0.63%(PF1.67), 새 포착4·밀려남15·B승자84%",
        C_R1="74건·포착12·+0.32%, B승자39%")
    verdict_txt = ("DIAGNOSTIC_ONLY_NO_ADOPT: 6일 진단에서 혼합 팔은 포착과 손익을 동시에 이기지 못했다 — "
                   "C_GAPRS 는 포착 18(2.49%)로 최고지만 손익 -0.50%(A -0.70%), C_LGBM 은 손익 +0.63%(PF 1.67)지만 "
                   "포착 6(0.83%)이고 기존 포착 15건을 밀어냈다. 혼합의 사용하지 못한 슬롯은 31~46/120 으로 "
                   "예산 20건보다 score 문턱이 병목이다. 규칙은 사전 고정(research/.p94_mix/spec.json 08:46:36, "
                   "평가 산출물 08:52 이후)했고 판정은 2026-11-27 09:00 KST 이후 전진 3일·60건에서만 한다.")
    work = {
        "work_id": TASK, "date_kst": "2026-11-27", "market": "UP",
        "goal": (sp.get("question") or "")[:300] or
                "기존 순차 vs 관찰목록 단독 vs 혼합(같은 5분 회차에 도착한 후보끼리 갭+상대강도·동결 LightGBM 경쟁) — 하루 20건·같은 비용",
        "hypothesis_id": "H-UP-MIX-COMPETE", "prereg_id": sp.get("spec_id"),
        "started_kst": (sp.get("written_at_kst") or "")[:19], "finished_kst": now_iso(),
        "code_version": {"prereg": "research/.p94_mix/spec.json", "build": "research/p94_mix_build.py",
                         "eval": "research/p94_mix_eval.py", "forward": "research/p94_mix_forward.py",
                         "summary": "research/p94_mix_summary.py"},
        "data_period": {"from": (ev.get("window") or [None])[0], "to": (ev.get("window") or [None, None])[1],
                        "cutoff_kst": "2026-11-27T08:52", "role": "diagnostic_only"},
        "evaluated_n": int((bm.get("rows") or {}).get("A", 0)) + int((bm.get("rows") or {}).get("B", 0)),
        "evaluated_detail": ("고유 급등 724건 · 기존 후보 %s건(timely) · 관찰목록 트리거 %s건 · 혼합 회차 964개 · 팔 5개" %
                             ((bm.get("rows") or {}).get("A"), (bm.get("rows") or {}).get("B"))),
        "comparators": ["A_SEQ(기존·순차)", "B_SEQ(관찰목록·순차)", "C_GAPRS(혼합·갭+상대강도)",
                        "C_LGBM(혼합·동결 LightGBM)", "C_R1(혼합·기존점수 통제)"],
        "result": {"summary": " · ".join("%s %s" % (k, x) for k, x in v.items()),
                   "mixed": mixed, "replay": replay, "forward_shadow": fstate,
                   "forward_eval_waiting": True},
        "verdict": verdict_txt,
        "blocked_reason": ("혼합 팔은 진단에서 포착-손익 트레이드오프를 보였다. 채택 보류 이유: (1) 포착 최고 팔(C_GAPRS)의 "
                           "손익이 A와 같고 (2) 손익 최고 팔(C_LGBM)이 포착을 15건 밀어냈고 (3) 6일은 진단 전용이기 때문."),
        "next_task": ("N1 전진 평가 실행 경로 — `research/p94_mix_forward.py --due` → `--build --tag fwd` → "
                      "`p94_mix_build.py --tag fwd` → `p94_mix_eval.py --tag fwd`(frozen_thresholds.json 고정 문턱). "
                      "N2 점수 2단 슬롯 분할(포착형 GAP_RS 12 + 모멘텀형 LGBM 8) 실험. "
                      "N3 관찰목록 트리거 점수를 상대강도 대신 '직전 60분 대비 위치·거래대금 가속'으로 교체."),
        "not_run": ["실전 승격·live_enabled 변경·자동주문(별도 판단)", "KR·US 혼합 팔(이번 작업은 UP 단일)",
                    "전진 구간 평가(2026-11-27 09:00 KST 이후 데이터가 쌓인 뒤)"],
        "evidence_paths": ["research/reports/gpt_92nd_p91_shadow_and_ddev03_20261127.md",
                           "research/evaluation_summaries/gpt_92nd_p91_shadow_and_ddev03_20261127.json",
                           "research/.p94_mix/spec.json", "research/.p94_mix/eval_diag.json",
                           "research/.p94_mix/build_meta_diag.json", "research/.p94_mix/frozen_thresholds.json",
                           "research/p94_mix_forward.py"],
    }
    doc = dict(schema=2, kind="daily_dev_latest", task_id=TASK, generated_at_kst=now_iso(),
               market="UP", objective=work["goal"],
               labels={"replay": "혼합 팔 6일 진단(과거 재생) — 승격 근거 아님. A_POSTHOC=A_SEQ, B_POSTHOC=C_GAPRS 매핑",
                       "forward_shadow": "신규 Shadow 성숙 성과 — 판단 시점 기록 후 채점",
                       "correction": "DDEV-02 관찰목록 재평가(next_action N1) 이행"},
               work=work, previous_day=load(os.path.join(ES, "daily_dev_latest.json"), {}) and None,
               replay=replay, forward_shadow=fstate,
               correction={"upstream": "DDEV-20261127-02 는 관찰목록 재평가를 HOLD 하고 '혼합 팔'을 다음 작업으로 남겼다",
                           "this_work": "그 혼합 팔을 진단하고 전진 평가 경로를 고정했다"},
               results={"arms": arms, "paired": ev.get("paired"), "split": ev.get("split"),
                        "timing": ev.get("timing"), "thresholds": th, "reproduction": ev.get("reproduction"),
                        "build": bm, "spec": sp},
               queue=q, forward={"ddev03_forward_status": fw, "snapshot_shadow": fstate},
               run={"started_at_kst": work["started_kst"], "finished_at_kst": now_iso()})
    # 직전 회차 요약을 덮어쓰기 전에 보존한다.
    prev = load(OUT, {}) or {}
    if prev and (prev.get("work") or {}).get("work_id") == PREV:
        doc["previous_day"] = {"date_kst": "2026-11-27", "work_id": PREV,
                               "result": ((prev.get("work") or {}).get("result") or {}).get("summary"),
                               "verdict": (prev.get("work") or {}).get("verdict")}
        os.makedirs(os.path.join(P94, "prev"), exist_ok=True)
        if not os.path.exists(os.path.join(P94, "prev", "daily_dev_latest_ddev02.json")):
            json.dump(prev, open(os.path.join(P94, "prev", "daily_dev_latest_ddev02.json"), "w",
                                 encoding="utf-8"), ensure_ascii=False, indent=1)
    json.dump(doc, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    pub = build_public(doc)
    if not a.no_public:
        os.makedirs(MON, exist_ok=True)
        json.dump(pub, open(PUB, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print(json.dumps({"ok": True, "task_id": TASK, "out": OUT, "public": (None if a.no_public else PUB),
                      "arms": {k: (v["captures"], v["mean_pnl_pct"]) for k, v in arms.items()},
                      "queue_status": ((q.get("task") or {}).get("status")),
                      "steps": {s["step"]: s["status"] for s in (q.get("steps") or [])}},
                     ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
