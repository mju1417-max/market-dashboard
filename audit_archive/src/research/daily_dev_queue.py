#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""일일 개발 작업 대기열 — 연구 대기열(knowledge.db)에 하루 1건 작업·단계·재평가 조건을 남긴다.

왜 필요한가 (GPT 91차 1항 · 사용자 #19680)
  · KST 하루에 전략 개선 1건을 **고유 ID**로 관리하고, 같은 가설·데이터 버전·비교 조건의
    중복 실행을 막고, 한도·경합으로 끊기면 **마지막 완료 단계부터 같은 ID로 재개**한다.
  · 기각한 가설은 기각 사유와 **다시 평가할 조건(retest_condition)** 을 대기열에 남기고,
    누적 데이터·수신 품질이 그 조건을 채우면 다시 평가한다.

원장
  기본 DB = `scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db` (연구 대기열 원장)
  추가 테이블만 만든다(기존 테이블·행은 건드리지 않는다):
    daily_dev_tasks(task_id PK, day, market, goal, hypothesis_id, data_version, comparison_spec,
                    dedupe_key UNIQUE, status, verdict, artifacts_json, next_action,
                    retest_condition_json, created_at, updated_at)
    daily_dev_steps(task_id, step, seq, status, started_at, finished_at, detail_json,
                    PRIMARY KEY(task_id, step))
    daily_dev_retests(retest_id PK, task_id, hypothesis_id, reason, condition_json, status,
                      created_at, evaluated_at, result_json)

CLI
  plan     --day 2026-11-27 --market UP --goal "..." --hypothesis H1 --data-version dv1 \
           --comparison '{"cohort":"timely","budget":20}' [--db PATH]
  step     --task DDEV-... --step build --status start|ok|failed [--detail '{"n":1}']
  status   [--task DDEV-...]
  retest-add --task ... --hypothesis ... --reason "..." --condition '{"type":"new_days","min":2}'
  retest-due --rows 20000 --days 7 --receipt-quality 0.9
  retest-eval --retest-id ... --status evaluated --result '{"recall@20":0.041}'
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sqlite3
import sys
from datetime import datetime, timedelta, timezone

WS = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
QUEUE_DB = os.path.join(WS, "scheduled-actions", "🔬-자가발전-패턴-연구", "state", "knowledge.db")
KST = timezone(timedelta(hours=9))
STEPS = ("plan", "build", "features", "arms", "metrics", "decompose", "publish")

DDL = """
create table if not exists daily_dev_tasks(
  task_id text primary key,
  day text not null,
  market text not null,
  goal text not null,
  hypothesis_id text,
  data_version text,
  comparison_spec text,
  dedupe_key text not null unique,
  status text not null,              -- planned | running | done | failed | blocked
  verdict text,
  artifacts_json text,
  next_action text,
  retest_condition_json text,
  created_at text not null,
  updated_at text not null
);
create table if not exists daily_dev_steps(
  task_id text not null,
  step text not null,
  seq integer not null default 0,
  status text not null,              -- running | ok | failed | skipped
  started_at text,
  finished_at text,
  detail_json text,
  primary key(task_id, step)
);
create table if not exists daily_dev_retests(
  retest_id text primary key,
  task_id text,
  hypothesis_id text,
  reason text not null,
  condition_json text not null,
  status text not null default 'waiting',   -- waiting | due | evaluated | dropped
  created_at text not null,
  evaluated_at text,
  result_json text
);
"""


def now():
    return datetime.now(KST).isoformat(timespec="seconds")


def connect(path, timeout=20):
    con = sqlite3.connect(path, timeout=timeout)
    con.execute("pragma busy_timeout=%d" % (timeout * 1000))
    con.execute("pragma journal_mode=WAL")
    con.executescript(DDL)
    return con


def dedupe_key(market, hypothesis_id, data_version, comparison_spec):
    raw = "|".join([str(market), str(hypothesis_id), str(data_version),
                    json.dumps(comparison_spec, sort_keys=True, ensure_ascii=False)
                    if isinstance(comparison_spec, (dict, list)) else str(comparison_spec)])
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]


def cmd_plan(a):
    con = connect(a.db)
    comp = a.comparison or "{}"
    try:
        comp_obj = json.loads(comp)
    except Exception:
        comp_obj = comp
    key = dedupe_key(a.market, a.hypothesis, a.data_version, comp_obj)
    cur = con.execute("select task_id, status, day, verdict from daily_dev_tasks where dedupe_key=?",
                      (key,)).fetchone()
    if cur:
        print(json.dumps({"ok": True, "dedup": True, "task_id": cur[0], "status": cur[1],
                          "day": cur[2], "verdict": cur[3],
                          "note": "같은 가설·데이터 버전·비교 조건으로 이미 등록됨 — 새 실행을 만들지 않는다"},
                         ensure_ascii=False))
        return 0
    n = con.execute("select count(*) from daily_dev_tasks where day=?", (a.day,)).fetchone()[0]
    task_id = "DDEV-%s-%02d" % (a.day.replace("-", ""), n + 1)
    con.execute("insert into daily_dev_tasks(task_id, day, market, goal, hypothesis_id, data_version,"
                " comparison_spec, dedupe_key, status, created_at, updated_at)"
                " values(?,?,?,?,?,?,?,?,?,?,?)",
                (task_id, a.day, a.market, a.goal, a.hypothesis, a.data_version,
                 json.dumps(comp_obj, ensure_ascii=False, sort_keys=True), key, "planned", now(), now()))
    con.execute("insert or replace into daily_dev_steps(task_id, step, seq, status, started_at, finished_at,"
                " detail_json) values(?,?,?,?,?,?,?)",
                (task_id, "plan", 0, "ok", now(), now(),
                 json.dumps({"hypothesis": a.hypothesis, "data_version": a.data_version,
                             "comparison": comp_obj}, ensure_ascii=False)))
    con.commit()
    print(json.dumps({"ok": True, "dedup": False, "task_id": task_id, "dedupe_key": key,
                      "day": a.day, "market": a.market}, ensure_ascii=False))
    return 0


def cmd_step(a):
    con = connect(a.db)
    row = con.execute("select status, finished_at, detail_json from daily_dev_steps"
                      " where task_id=? and step=?", (a.task, a.step)).fetchone()
    t = now()
    if a.status == "start":
        if row and row[0] == "ok":
            print(json.dumps({"ok": True, "skipped": True, "task_id": a.task, "step": a.step,
                              "note": "이미 완료된 단계 — 같은 작업 ID로 재개 시 이 단계는 건너뛴다",
                              "finished_at": row[1]}, ensure_ascii=False))
            return 0
        nxt = con.execute("select coalesce(max(seq),0)+1 from daily_dev_steps where task_id=?",
                          (a.task,)).fetchone()[0]
        con.execute("insert into daily_dev_steps(task_id, step, seq, status, started_at, detail_json)"
                    " values(?,?,?,?,?,?) on conflict(task_id, step) do update set"
                    " status='running', started_at=excluded.started_at, finished_at=null",
                    (a.task, a.step, nxt, "running", t, a.detail))
        con.execute("update daily_dev_tasks set status='running', updated_at=? where task_id=?"
                    " and status in ('planned','blocked')", (t, a.task))
    else:
        if not row or row[0] != "running":
            print(json.dumps({"ok": False, "task_id": a.task, "step": a.step,
                              "note": "start 되지 않은 단계는 닫을 수 없다(체크포인트 규칙)"},
                             ensure_ascii=False))
            return 2
        con.execute("update daily_dev_steps set status=?, finished_at=?, detail_json=coalesce(?, detail_json)"
                    " where task_id=? and step=?", (a.status, t, a.detail, a.task, a.step))
        if a.status == "failed":
            con.execute("update daily_dev_tasks set status='failed', updated_at=? where task_id=?",
                        (t, a.task))
        else:
            left = con.execute("select count(*) from daily_dev_steps where task_id=? and status!='ok'",
                               (a.task,)).fetchone()[0]
            if left == 0:
                con.execute("update daily_dev_tasks set updated_at=? where task_id=?", (t, a.task))
    con.commit()
    print(json.dumps({"ok": True, "task_id": a.task, "step": a.step, "status": a.status},
                     ensure_ascii=False))
    return 0


def cmd_status(a):
    con = connect(a.db)
    if a.task:
        t = con.execute("select * from daily_dev_tasks where task_id=?", (a.task,)).fetchone()
        if not t:
            print(json.dumps({"ok": False, "note": "없는 작업 ID"}, ensure_ascii=False))
            return 2
        cols = [d[0] for d in con.execute("select * from daily_dev_tasks limit 0").description]
        task = dict(zip(cols, t))
        steps = [dict(zip(["step", "seq", "status", "started_at", "finished_at"],
                          r)) for r in con.execute(
            "select step, seq, status, started_at, finished_at from daily_dev_steps"
            " where task_id=? order by seq", (a.task,))]
        done = [s for s in steps if s["status"] == "ok"]
        pending = [s["step"] for s in steps if s["status"] != "ok"]
        resume = (pending[0] if pending else
                  next((s for s in STEPS if s not in {x["step"] for x in steps}), None))
        print(json.dumps({"ok": True, "task": task, "steps": steps, "done": len(done),
                          "resume_from": resume}, ensure_ascii=False, default=str))
        return 0
    rows = con.execute("select task_id, day, market, status, verdict, goal from daily_dev_tasks"
                       " order by day desc, task_id desc limit 10").fetchall()
    print(json.dumps({"ok": True, "tasks": [dict(zip(["task_id", "day", "market", "status",
                                                      "verdict", "goal"], r)) for r in rows]},
                     ensure_ascii=False))
    return 0


def cmd_retest_add(a):
    con = connect(a.db)
    rid = "RT-%s-%s" % (a.task.split("-")[-1] if a.task else "GEN",
                        hashlib.sha256((a.task + a.hypothesis + a.condition).encode()).hexdigest()[:8])
    con.execute("insert or replace into daily_dev_retests(retest_id, task_id, hypothesis_id, reason,"
                " condition_json, status, created_at) values(?,?,?,?,?,?,?)",
                (rid, a.task, a.hypothesis, a.reason, a.condition, "waiting", now()))
    con.execute("update daily_dev_tasks set retest_condition_json=?, updated_at=? where task_id=?",
                (a.condition, now(), a.task))
    con.commit()
    print(json.dumps({"ok": True, "retest_id": rid, "condition": a.condition}, ensure_ascii=False))
    return 0


def cmd_retest_due(a):
    """누적 데이터·수신 품질이 조건을 채운 재평가 후보를 고른다(조건 평가만, 실행은 별도)."""
    con = connect(a.db)
    rows = con.execute("select retest_id, task_id, hypothesis_id, reason, condition_json, status"
                       " from daily_dev_retests where status in ('waiting','due')").fetchall()
    out = []
    for rid, task, hyp, reason, cj, st in rows:
        try:
            c = json.loads(cj)
        except Exception:
            c = {}
        met, why = True, []
        if "min_days" in c:
            ok = a.days is not None and a.days >= c["min_days"]
            met &= ok
            why.append("days %s>=%s:%s" % (a.days, c["min_days"], ok))
        if "rows_gte" in c:
            ok = a.rows is not None and a.rows >= c["rows_gte"]
            met &= ok
            why.append("rows %s>=%s:%s" % (a.rows, c["rows_gte"], ok))
        if "receipt_quality_gte" in c:
            ok = a.receipt_quality is not None and a.receipt_quality >= c["receipt_quality_gte"]
            met &= ok
            why.append("receipt %s>=%s:%s" % (a.receipt_quality, c["receipt_quality_gte"], ok))
        if "new_forward_signals_gte" in c:
            ok = a.forward_signals is not None and a.forward_signals >= c["new_forward_signals_gte"]
            met &= ok
            why.append("fwd %s>=%s:%s" % (a.forward_signals, c["new_forward_signals_gte"], ok))
        item = {"retest_id": rid, "task_id": task, "hypothesis_id": hyp, "reason": reason,
                "status": st, "met": bool(met), "check": why, "condition": c}
        out.append(item)
        if met and st == "waiting":
            con.execute("update daily_dev_retests set status='due' where retest_id=?", (rid,))
    con.commit()
    print(json.dumps({"ok": True, "checked": len(out), "due": [x for x in out if x["met"]],
                      "waiting": [x for x in out if not x["met"]]}, ensure_ascii=False))
    return 0


def cmd_retest_eval(a):
    con = connect(a.db)
    con.execute("update daily_dev_retests set status=?, evaluated_at=?, result_json=? where retest_id=?",
                (a.status, now(), a.result, a.retest_id))
    con.commit()
    print(json.dumps({"ok": True, "retest_id": a.retest_id, "status": a.status}, ensure_ascii=False))
    return 0


def cmd_verdict(a):
    con = connect(a.db)
    if not con.execute("select 1 from daily_dev_tasks where task_id=?", (a.task,)).fetchone():
        print(json.dumps({"ok": False, "note": "없는 작업 ID"}, ensure_ascii=False))
        return 2
    con.execute("update daily_dev_tasks set status=?, verdict=?, next_action=?, artifacts_json=?,"
                " updated_at=? where task_id=?",
                (a.status, a.verdict, a.next_action, a.artifacts, now(), a.task))
    con.commit()
    print(json.dumps({"ok": True, "task_id": a.task, "status": a.status, "verdict": a.verdict},
                     ensure_ascii=False))
    return 0


def main(argv=None):
    ap = argparse.ArgumentParser(description="일일 개발 작업 대기열(연구 knowledge.db 연결)")
    ap.add_argument("--db", default=QUEUE_DB)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("plan")
    p.add_argument("--day", required=True)
    p.add_argument("--market", default="UP")
    p.add_argument("--goal", required=True)
    p.add_argument("--hypothesis", default="")
    p.add_argument("--data-version", dest="data_version", default="")
    p.add_argument("--comparison", default="{}")
    p.set_defaults(func=cmd_plan)
    p = sub.add_parser("step")
    p.add_argument("--task", required=True)
    p.add_argument("--step", required=True)
    p.add_argument("--status", required=True, choices=["start", "ok", "failed", "skipped"])
    p.add_argument("--detail", default=None)
    p.set_defaults(func=cmd_step)
    p = sub.add_parser("status")
    p.add_argument("--task", default=None)
    p.set_defaults(func=cmd_status)
    p = sub.add_parser("verdict")
    p.add_argument("--task", required=True)
    p.add_argument("--status", default="done", choices=["done", "failed", "blocked", "running"])
    p.add_argument("--verdict", default="")
    p.add_argument("--next-action", dest="next_action", default="")
    p.add_argument("--artifacts", default="")
    p.set_defaults(func=cmd_verdict)
    p = sub.add_parser("retest-add")
    p.add_argument("--task", required=True)
    p.add_argument("--hypothesis", default="")
    p.add_argument("--reason", required=True)
    p.add_argument("--condition", required=True)
    p.set_defaults(func=cmd_retest_add)
    p = sub.add_parser("retest-due")
    p.add_argument("--rows", type=int, default=None)
    p.add_argument("--days", type=int, default=None)
    p.add_argument("--receipt-quality", dest="receipt_quality", type=float, default=None)
    p.add_argument("--forward-signals", dest="forward_signals", type=int, default=None)
    p.set_defaults(func=cmd_retest_due)
    p = sub.add_parser("retest-eval")
    p.add_argument("--retest-id", dest="retest_id", required=True)
    p.add_argument("--status", default="evaluated")
    p.add_argument("--result", default="{}")
    p.set_defaults(func=cmd_retest_eval)
    a = ap.parse_args(argv)
    if not os.path.exists(a.db):
        print(json.dumps({"ok": False, "note": "대기열 DB 없음: %s" % a.db}, ensure_ascii=False))
        return 2
    return a.func(a)


if __name__ == "__main__":
    sys.exit(main())
