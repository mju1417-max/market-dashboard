#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""일일 개발 요약 생성 — `research/evaluation_summaries/daily_dev_latest.json` (DDEV-20261127-02).

왜 이 구조인가 (사용자 #19837 3항)
  · 04시 보고(`p91_blocks.daily_dev_block`)와 공개 모니터(`github_audit_summary._section_daily_dev`)가
    같은 파일의 **`work` 블록**을 읽는다. 91차 파일에는 `work` 가 없어 두 곳 모두 빈 값이 나왔다.
    여기서 `work`(작업 ID·판정·다음 작업·증거) 를 채워 세 곳(전용 파일·통합 모니터·04시 보고)이
    **같은 작업 ID와 같은 판정**을 보게 만든다.
  · `labels` 로 **과거 재생(사후 표본)** 과 **신규 Shadow 성숙 성과** 를 구분해 표시한다.

읽는 것(원천 DB 전수 조회 0):
  research/.p93_watch/eval.json · random_fix.json · build_meta.json · spec.json
  research/evaluation_summaries/gpt_91st_daily_dev_20261127.json (전날 작업)
  연구 대기열 knowledge.db · 전진 스냅숏 daily_dev_snapshot.db

쓰는 것:
  research/evaluation_summaries/daily_dev_latest.json  (전체)
  monitor/daily_dev_latest.json                        (공개 요약 — 종목·가격·전략 임계값 제외)
사용: python3 research/daily_dev_summary.py [--public-out PATH] [--no-public]
"""
from __future__ import annotations

import argparse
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
SNAP_DB = os.path.join(WS, "scheduled-actions", "🔬-up-shadow-수신정렬-연구", "state",
                       "daily_dev_snapshot.db")
OUT = os.path.join(ES, "daily_dev_latest.json")
KST = timezone(timedelta(hours=9))
TASK = "DDEV-20261127-02"
PREV = "DDEV-20261127-01"


def now_iso():
    return datetime.now(KST).isoformat(timespec="seconds")


def load(path, default=None):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def queue_state(task):
    if not os.path.exists(QUEUE_DB):
        return {"available": False}
    try:
        con = sqlite3.connect("file:%s?mode=ro" % QUEUE_DB, uri=True, timeout=10)
        cols = [d[1] for d in con.execute("pragma table_info(daily_dev_tasks)")]
        row = con.execute("select * from daily_dev_tasks where task_id=?", (task,)).fetchone()
        steps = [dict(zip(["step", "seq", "status", "started_at", "finished_at", "detail_json"], r))
                 for r in con.execute("select step, seq, status, started_at, finished_at, detail_json"
                                      " from daily_dev_steps where task_id=? order by seq", (task,))]
        retests = [dict(zip(["retest_id", "hypothesis_id", "reason", "condition_json", "status"], r))
                   for r in con.execute("select retest_id, hypothesis_id, reason, condition_json, status"
                                        " from daily_dev_retests where task_id=?", (task,))]
        con.close()
        return {"available": True, "task": dict(zip(cols, row)) if row else None,
                "steps": steps, "retests": retests}
    except Exception as exc:
        return {"available": False, "error": "%s: %s" % (type(exc).__name__, str(exc)[:120])}


def forward_state():
    """신규 Shadow(전진 표본) 성숙 성과 — 판단 시점에 기록된 표본만."""
    if not os.path.exists(SNAP_DB):
        return {"available": False}
    try:
        con = sqlite3.connect("file:%s?mode=ro" % SNAP_DB, uri=True, timeout=10)
        n, elig, near, settled = con.execute(
            "select count(*), sum(elig), sum(near), sum(settled_at is not null) from cand").fetchone()
        pnls = [r[0] for r in con.execute("select pnl_pct from cand where pnl_pct is not null")]
        errs = [r[0] for r in con.execute("select mfe_err_pct from cand where mfe_err_pct is not null")]
        arr = [r[0] for r in con.execute("select arr_max60 from cand where arr_max60 is not null")]
        first = con.execute("select min(first_seen_at) from cand").fetchone()[0]
        last = con.execute("select max(first_seen_at) from cand").fetchone()[0]
        rounds = [dict(zip(["at", "n_markets_seen", "n_cand", "n_elig", "n_near", "sec"], r))
                  for r in con.execute("select at, n_markets_seen, n_cand, n_elig, n_near, sec"
                                       " from rounds order by at desc limit 5")]
        con.close()

        def med(xs):
            if not xs:
                return None
            xs = sorted(xs)
            n2 = len(xs)
            return round(xs[n2 // 2] if n2 % 2 else (xs[n2 // 2 - 1] + xs[n2 // 2]) / 2.0, 4)

        return {"available": True, "first_seen_at": first, "last_seen_at": last,
                "n_rows": int(n or 0), "n_elig": int(elig or 0), "n_near": int(near or 0),
                "n_settled": int(settled or 0),
                "matured_pnl": {"n": len(pnls), "mean_pnl_pct": (round(sum(pnls) / len(pnls), 4) if pnls else None)},
                "matured_exp_error_pct": {"n": len(errs), "median": med(errs),
                                          "median_abs": med([abs(x) for x in errs])},
                "arr_max60_median_sec": med(arr), "recent_rounds": rounds,
                "note": "판단 시점에 기록한 전진 표본(신규 Shadow). 성숙은 진입 200분 뒤 채점에서만 채워진다 — 사후 재생과 분리 집계."}
    except Exception as exc:
        return {"available": False, "error": "%s: %s" % (type(exc).__name__, str(exc)[:120])}


def build():
    ev = load(os.path.join(P93, "eval.json"), {}) or {}
    bm = load(os.path.join(P93, "build_meta.json"), {}) or {}
    spec = load(os.path.join(P93, "spec.json"), {}) or {}
    fix = load(os.path.join(P93, "random_fix.json"), {}) or {}
    prev = load(os.path.join(ES, "gpt_91st_daily_dev_20261127.json"), {}) or {}
    q = queue_state(TASK)
    fw = forward_state()
    arms = ev.get("arms") or {}
    a = arms.get("A_POSTHOC") or {}
    b = arms.get("B_POSTHOC") or {}
    bs = arms.get("B_SEQ") or {}
    b180 = arms.get("B_POSTHOC_TTL180") or {}
    gt = ev.get("gate") or {}
    cross = ev.get("cross") or {}
    split = ev.get("split") or {}

    def arm_lite(x):
        return {"alerts": x.get("alerts"), "alerts_per_day": x.get("alerts_per_day"),
                "captured": (x.get("capture_by_entry") or {}).get("captured"),
                "recall_pct": (x.get("capture_by_entry") or {}).get("recall_pct"),
                "mean_pnl_pct": (x.get("pnl") or {}).get("mean_pct"),
                "ci95": (x.get("pnl") or {}).get("ci95"),
                "false_alarms": (x.get("false_alarms") or {}).get("n"),
                "false_alarm_mean_pnl_pct": (x.get("false_alarms") or {}).get("mean_pnl_pct"),
                "new_capture_339": x.get("new_capture_339"),
                "buckets": x.get("timing_buckets")}

    replay = {
        "label": "과거 재생(사후 표본) — 11-21~26 수신 원장으로 재구성",
        "window": ev.get("window"), "dev": ev.get("dev"), "test": ev.get("test"),
        "events": ev.get("events"), "candidates_timely": (ev.get("cohorts") or {}).get("a_rows"),
        "watch_alerts": (ev.get("cohorts") or {}).get("watch_rows"),
        "subset_60m_earlier": ev.get("subset339"),
        "arms": {k: arm_lite(v) for k, v in arms.items()},
        "ceiling": cross.get("ceiling"), "random_expectation": cross.get("random_expectation"),
        "overlap": {k: v for k, v in (cross.get("overlap") or {}).items() if k != "B_only_events"},
        "test_only": {k: {"recall_pct": ((v.get("test") or {}).get("capture_by_entry") or {}).get("recall_pct"),
                          "captured": ((v.get("test") or {}).get("capture_by_entry") or {}).get("captured"),
                          "mean_pnl_pct": ((v.get("test") or {}).get("pnl") or {}).get("mean_pct")}
                      for k, v in split.items()},
        "paired_daily": {k: {"mean_diff": v.get("mean_diff"), "ci95": v.get("ci95"),
                             "days_positive": v.get("days_positive"), "days_negative": v.get("days_negative"),
                             "sum_pnl_diff_mean": v.get("sum_pnl_diff_mean")}
                         for k, v in (ev.get("paired") or {}).items()},
        "timing_audit": ev.get("timing_audit"), "gate": gt,
    }
    forward_shadow = {
        "label": "신규 Shadow 성숙 성과 — 판단 시점 기록 표본(사후 재생과 별개)",
        "n_rows": fw.get("n_rows"), "n_settled": fw.get("n_settled"),
        "first_seen_at": fw.get("first_seen_at"), "last_seen_at": fw.get("last_seen_at"),
        "matured_pnl": fw.get("matured_pnl"), "matured_exp_error_pct": fw.get("matured_exp_error_pct"),
        "note": ("성숙 0건 — 5분 회차 표본이 200분 뒤 `--settle` 로 채점된다. 이 작업의 판정은 사후 재생으로만 했고, "
                 "전진 성과로 승격을 주장하지 않는다." if (fw.get("n_settled") or 0) == 0 else
                 "성숙 표본만 집계(사후 재생과 분리)."),
    }
    verdict_txt = ("HOLD_WATCH_REEVAL: 사전 고정 게이트 4개 중 3개 미달(테스트 Recall@20 B 3.26% < A 4.23%, "
                   "짝지은 포착 차이 CI 하한 -2.67). 다만 관찰목록 재평가는 (1) 탐지 상한을 92→119사건(+27)으로 넓히고 "
                   "(2) 60분 이전 후보만 있던 340사건 중 42건을 닿게 해 6건을 새로 포착했고 "
                   "(3) 체결당 손익이 +0.36%(A -0.35%)였다. 예산 20건/일이 병목이라 실전·Shadow 연결은 보류.")
    work = {
        "work_id": TASK, "date_kst": "2026-11-27", "market": "UP",
        "goal": "UP 초기 눌림 후보를 내부 관찰목록에 남겨 5분 회차마다 재평가하는 방식과 기존 후보 즉시 알림 방식을 같은 예산·비용에서 비교",
        "hypothesis_id": "H-UP-WATCH-REEVAL", "prereg_id": spec.get("spec_id"),
        "started_kst": (bm.get("built_at_kst") or "")[:19],
        "finished_kst": ev.get("generated_at_kst"),
        "code_version": {"prereg": "research/.p93_watch/spec.json",
                         "build": "research/p93_watch_build.py",
                         "eval": "research/p93_watch_eval.py",
                         "correction": "research/p93_random_fix.py",
                         "summary": "research/daily_dev_summary.py",
                         "snapshot": "research/daily_dev_snapshot.py (전진 판단 스냅숏)",
                         "queue": "research/daily_dev_queue.py"},
        "data_period": {"from": (ev.get("window") or [None])[0], "to": ev.get("test", [None])[-1] if ev.get("test") else None,
                        "cutoff_kst": (bm.get("built_at_kst") or "")[:19]},
        "evaluated_n": ev.get("events"),
        "evaluated_detail": ("고유 급등 %s건 · timely 후보 %s건 · 관찰목록 항목 %s건 · 재평가 트리거 %s건 · 팔 7개"
                             % (ev.get("events"), (ev.get("cohorts") or {}).get("a_rows"),
                                (bm.get("entries_observable")), (ev.get("cohorts") or {}).get("watch_rows", {}).get("ttl480"))),
        "comparators": ["A_POSTHOC(기존·사후상위20)", "A_SEQ(기존·실시간순차)", "B_POSTHOC(관찰목록·사후상위20)",
                        "B_SEQ(관찰목록·실시간순차)", "B_POSTHOC_TTL180", "B_TIMELY_POSTHOC", "B_TIMELY_SEQ"],
        "result": {"summary": ("Recall@20 A 3.04%(22건) vs B 2.07%(15건) — 총 포착은 기존이 우세. "
                               "그러나 B 는 60분 이전 후보만 있던 340사건에서 6건을 새로 잡았고(A 0건) 체결당 손익 +0.36% vs A -0.35%, "
                               "탐지 상한 119 vs 92."),
                   "replay": replay, "forward_shadow": forward_shadow,
                   "correction": {"random_recall20_pct": ((fix.get("issue_1_random_recall") or {}).get("corrected") or {}).get("recall20_pct"),
                                  "fifo_ci": ((fix.get("issue_2_fifo_ci") or {}).get("fifo_recheck") or {})}},
        "verdict": verdict_txt,
        "blocked_reason": ("사전 게이트 미달 — (1) TEST Recall@20 B<A (2) 짝지은 포착 차이 CI 하한<0 "
                           "(3) SEQ Recall B<A. 예산 20건/일로는 재평가 트리거 1,373건(229/일)을 쓸 수 없다."),
        "next_task": ("N1 후보: 관찰목록 트리거 119사건(상한)에 기존 순위(갭+상대강도·LightGBM)를 적용해 '예산 20건'에서 "
                      "기존 후보와 경쟁시키는 혼합 팔 — 이번엔 트리거 점수=15분 수익률(무작위 기대 10.4건 대비 15건)로 순위 부가가치가 낮았다. "
                      "N2: 만료·재평가 조건을 20분 회차로 좁힌 재평가(현재 5분 고정)."),
        "not_run": ["실전 승격·live_enabled 변경·자동주문(별도 판단)", "KR·US 시장 재평가(이번 작업은 UP 단일)"],
        "evidence_paths": ["research/reports/gpt_92nd_ddev02_reeval_20261127.md",
                           "research/evaluation_summaries/gpt_92nd_ddev02_reeval_20261127.json",
                           "research/.p93_watch/spec.json", "research/.p93_watch/eval.json",
                           "research/.p93_watch/random_fix.json", "research/.p93_watch/build_meta.json"],
    }
    previous_day = {
        "date_kst": "2026-11-27", "work_id": PREV,
        "result": ("timely 후보 1,942건·고유 급등 724건에서 순위 팔 비교 — Recall@20 GAP_RS 3.31% > R1_BASE 3.04% > GAP 2.35% "
                   "> LGBM 1.80% > 무작위 1.24%(200회 평균) > FIFO 0.69%(사후 상한 5.52%)"),
        "verdict": "INCONCLUSIVE_RANKING — 손익 CI 가 0 포함(단 FIFO 는 CI 전체 음수), 순위는 Recall 에서만 방향성",
        "corrections": ["무작위 Recall@20 1.24% vs 0.83% — 회차별 K 곡선이 마지막 시드 값(0.83%)으로 덮여 있던 버그. 1.24%(200회, 2.5~97.5% 0.69~1.93)가 맞다.",
                        "FIFO 95% CI 는 -1.18~-0.22 로 0 을 포함하지 않는다 — '모든 팔 CI 0 포함' 문구를 정정."],
    }
    doc = {
        "schema": 2, "kind": "daily_dev_latest",
        "task_id": TASK, "generated_at": now_iso(), "generated_at_kst": now_iso(),
        "market": "UP",
        "objective": "UP 관찰목록 재평가 vs 기존 후보 즉시 알림 — 같은 20건/일 예산·같은 비용·같은 청산",
        "labels": {"replay": "과거 재생(사후 표본) — 11-21~26 수신 원장 재구성, 승격 근거 아님",
                   "forward_shadow": "신규 Shadow 성숙 성과 — 판단 시점 기록 후 200분 뒤 채점",
                   "correction": "DDEV-20261127-01 정정(무작위 Recall@20·FIFO CI 문구)"},
        "work": work, "previous_day": previous_day,
        "replay": replay, "forward_shadow": forward_shadow,
        "correction": {"random_recall20_pct": ((fix.get("issue_1_random_recall") or {}).get("corrected") or {}).get("recall20_pct"),
                       "fifo_ci": ((fix.get("issue_2_fifo_ci") or {}).get("fifo_recheck") or {}),
                       "all_arm_ci": (fix.get("issue_2_fifo_ci") or {}).get("audit_all_arms"),
                       "ratio_vs_random": (fix.get("consequences_for_91st_numbers") or {})},
        "results": {"arms": {k: v for k, v in arms.items()}, "split": split,
                    "paired": ev.get("paired"), "cross": cross, "timing_audit": ev.get("timing_audit"),
                    "gate": gt, "thresholds": ev.get("thresholds")},
        "forward": fw, "queue": q,
        "publish": {"record": "research/evaluation_summaries/daily_dev_publish_20261127_ddev02.json",
                    "note": "게시 커밋 해시의 최종값은 이 기록 파일에 있다(요약 자신의 커밋을 자기 안에 넣지 않는다)",
                    "last_run": (load(os.path.join(ES, "daily_dev_publish_20261127_ddev02.json"), {}) or {}).get("at_kst")},
        "run": {"started_at_kst": work["started_kst"], "finished_at_kst": now_iso(),
                "note": "실거래·자동주문·동결 전략·발송 잠금(live_enabled=false) 변경 0. upbit_1m.db 는 mode=ro."},
    }
    return doc


def public_view(doc):
    """공개 저장소용 — 종목명·가격·전략 임계값 제외, 집계·상태만."""
    w = doc.get("work") or {}
    rp = doc.get("replay") or {}
    fw = doc.get("forward_shadow") or {}
    return {
        "schema": 2, "kind": "daily_dev_latest_public",
        "task_id": doc.get("task_id"), "generated_at": doc.get("generated_at"),
        "market": doc.get("market"), "objective": doc.get("objective"),
        "labels": doc.get("labels"),
        "work": {k: w.get(k) for k in ("work_id", "date_kst", "market", "goal", "started_kst",
                                       "finished_kst", "evaluated_n", "evaluated_detail",
                                       "comparators", "verdict", "blocked_reason", "next_task",
                                       "evidence_paths", "prereg_id")},
        "replay": {"label": rp.get("label"), "window": rp.get("window"), "dev": rp.get("dev"),
                   "test": rp.get("test"), "events": rp.get("events"),
                   "arms": rp.get("arms"), "ceiling": rp.get("ceiling"),
                   "random_expectation": rp.get("random_expectation"), "overlap": rp.get("overlap"),
                   "test_only": rp.get("test_only"), "paired_daily": rp.get("paired_daily"),
                   "gate": rp.get("gate")},
        "forward_shadow": fw,
        "correction": {"random_recall20_pct": (doc.get("correction") or {}).get("random_recall20_pct"),
                       "fifo_ci": (doc.get("correction") or {}).get("fifo_ci")},
        "queue": {"available": (doc.get("queue") or {}).get("available"),
                  "status": ((doc.get("queue") or {}).get("task") or {}).get("status")},
        "note": "공개 요약 — 종목·가격·전략 임계값 제외. 전체 문서는 비공개 연구 저장소.",
    }


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=OUT)
    ap.add_argument("--public-out", default=os.path.join(WS, "monitor", "daily_dev_latest.json"))
    ap.add_argument("--no-public", action="store_true")
    a = ap.parse_args(argv)
    doc = build()
    os.makedirs(os.path.dirname(a.out), exist_ok=True)
    with open(a.out, "w", encoding="utf-8") as f:
        json.dump(doc, f, ensure_ascii=False, indent=1, default=str)
    if not a.no_public:
        pub = public_view(doc)
        os.makedirs(os.path.dirname(a.public_out), exist_ok=True)
        with open(a.public_out, "w", encoding="utf-8") as f:
            json.dump(pub, f, ensure_ascii=False, indent=1, default=str)
    print(json.dumps({"ok": True, "out": a.out, "public_out": (None if a.no_public else a.public_out),
                      "task_id": doc["task_id"], "work_id": (doc.get("work") or {}).get("work_id"),
                      "verdict_head": (doc.get("work") or {}).get("verdict", "")[:40],
                      "forward_settled": (doc.get("forward_shadow") or {}).get("n_settled")},
                     ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
