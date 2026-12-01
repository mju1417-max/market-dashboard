#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""DDEV-20261127-02 백데이터 묶음 — `research/evaluation_summaries/gpt_92nd_ddev02_reeval_20261127.json`.

이미 만든 산출물만 읽어 한 파일로 묶는다(원천 1분봉 DB 조회 0):
  research/.p93_watch/spec.json · build_meta.json · random_fix.json · eval.json
  연구 대기열 knowledge.db · 전진 스냅숏 daily_dev_snapshot.db

사용: python3 research/build_92nd_ddev02_bundle.py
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
OUT = os.path.join(ES, "gpt_92nd_ddev02_reeval_20261127.json")


def load(p, d=None):
    try:
        return json.load(open(p, encoding="utf-8"))
    except Exception:
        return d


def queue(task):
    try:
        con = sqlite3.connect("file:%s?mode=ro" % QUEUE_DB, uri=True, timeout=10)
        cols = [c[1] for c in con.execute("pragma table_info(daily_dev_tasks)")]
        row = con.execute("select * from daily_dev_tasks where task_id=?", (task,)).fetchone()
        steps = [dict(zip(["step", "seq", "status", "started_at", "finished_at", "detail_json"], r))
                 for r in con.execute("select step,seq,status,started_at,finished_at,detail_json"
                                      " from daily_dev_steps where task_id=? order by seq", (task,))]
        ret = [dict(zip(["retest_id", "hypothesis_id", "reason", "condition_json", "status"], r))
               for r in con.execute("select retest_id,hypothesis_id,reason,condition_json,status"
                                    " from daily_dev_retests where task_id=?", (task,))]
        con.close()
        return {"task": dict(zip(cols, row)) if row else None, "steps": steps, "retests": ret}
    except Exception as exc:
        return {"error": "%s:%s" % (type(exc).__name__, exc)}


def main():
    spec = load(os.path.join(P93, "spec.json"), {}) or {}
    bm = load(os.path.join(P93, "build_meta.json"), {}) or {}
    fx = load(os.path.join(P93, "random_fix.json"), {}) or {}
    ev = load(os.path.join(P93, "eval.json"), {}) or {}
    q = queue("DDEV-20261127-02")
    doc = {
        "kind": "daily_dev_backdata",
        "task_id": "DDEV-20261127-02",
        "generated_at_kst": datetime.now(KST).isoformat(timespec="seconds"),
        "market": "UP",
        "prereg": {"spec_id": spec.get("spec_id"), "written_at_kst": spec.get("written_at_kst"),
                   "file": "research/.p93_watch/spec.json", "rules": spec},
        "build": bm,
        "correction_ddev01": {"random_fix": fx},
        "evaluation": ev,
        "queue": q,
        "files": {
            "report": "research/reports/gpt_92nd_ddev02_reeval_20261127.md",
            "prereg": "research/.p93_watch/spec.json",
            "build_meta": "research/.p93_watch/build_meta.json",
            "a_alerts": "research/.p93_watch/a_alerts.pkl",
            "watch_alerts": "research/.p93_watch/watch_alerts.pkl",
            "watch_entries": "research/.p93_watch/watch_entries.pkl",
            "random_fix": "research/.p93_watch/random_fix.json",
            "eval": "research/.p93_watch/eval.json",
            "summary": "research/evaluation_summaries/daily_dev_latest.json",
            "public_summary": "monitor/daily_dev_latest.json",
            "report_preview": "research/.p93_watch/preview_0400.md",
        },
        "code": ["research/p93_watch_build.py", "research/p93_watch_eval.py",
                 "research/p93_random_fix.py", "research/daily_dev_summary.py",
                 "research/build_92nd_ddev02_bundle.py", "research/verify_p93_ddev02.py"],
    }
    json.dump(doc, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=str)
    print(json.dumps({"ok": True, "out": OUT, "bytes": os.path.getsize(OUT)}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
