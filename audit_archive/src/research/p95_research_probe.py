#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""95차 #20250 4항(a) — 실운영 연구 회차의 `run_key` 동일성 증거 수집(읽기 전용).

  python3 research/p95_research_probe.py  → research/evaluation_summaries/p95_research_runkey_20261127.json

경계: knowledge.db 는 `mode=ro`, 하트비트는 읽기만. 회차를 새로 띄우지 않는다.
"""
from __future__ import annotations

import json
import re
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
ACT = WS / "scheduled-actions" / "🔬-자가발전-패턴-연구" / "state"
DB = ACT / "knowledge.db"
HB = ACT / "check_heartbeat.log"
OUT = WS / "research" / "evaluation_summaries" / "p95_research_runkey_20261127.json"


def ro(path):
    c = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=20)
    c.execute("pragma busy_timeout=20000")
    return c


def rows(cur, q, args=()):
    cur.execute(q, args)
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]


def heartbeat_today():
    out = []
    if not HB.exists():
        return out
    for line in HB.read_text(encoding="utf-8", errors="replace").splitlines():
        if not line.strip().startswith("2026-11-27"):
            continue
        parts = line.split("\t")
        rec = {"at": parts[0], "rest": parts[1:]}
        for p in parts[1:]:
            m = re.match(r"^([a-z_]+)=(.*)$", p)
            if m:
                rec.setdefault("fields", {})[m.group(1)] = m.group(2)
        out.append(rec)
    return out[-12:]


def main():
    c = ro(DB)
    cur = c.cursor()
    data = {"at_kst": datetime.now(KST).isoformat(timespec="seconds"), "db": str(DB)}
    data["rounds_today_up"] = rows(cur, """
        select rotation_id, market, status, run_status, checkpoint_status, run_key, started_at, finished_at,
               resume_of, deferred_steps, tested, round(sec,1) sec, resume_decision, run_origin,
               origin_evidence, substr(coalesce(note,''),1,120) note
          from rotation_runs where market='UP' and started_at >= '2026-11-27 08' order by started_at""")
    data["rounds_today_all"] = rows(cur, """
        select market, status, substr(run_key,1,16) run_key16, started_at, finished_at, tested
          from rotation_runs where started_at >= '2026-11-27 12' order by started_at""")
    data["run_key_chains"] = rows(cur, """
        select substr(run_key,1,16) run_key16, market, count(*) n, min(started_at) first, max(started_at) last,
               group_concat(status) chain
          from rotation_runs where run_key is not null
         group by run_key having n > 1 order by last desc limit 10""")
    data["research_runs_recent"] = rows(cur, """
        select substr(run_key,1,16) run_key16, market, status, n_tested, n_passed, n_new_rows,
               n_dev_rows, n_dev_days, started_at, finished_at, substr(data_sig,1,16) data_sig
          from research_runs order by started_at desc limit 10""")
    data["resume_decision_counts"] = rows(cur, """
        select resume_decision, count(*) n from rotation_runs
         where started_at >= '2026-11-26' group by resume_decision""")
    data["ingest_checkpoint"] = rows(cur, "select * from ingest_checkpoint where rule_id='panel'")
    data["heartbeat_today"] = heartbeat_today()
    c.close()

    # 판정 요약 — 동일 run_key 로 이어진 운영 증거
    chains = data["run_key_chains"]
    data["evidence"] = {
        "same_run_key_multi_round_in_production": bool(chains),
        "chains_with_budget_stop_then_completed": [
            ch for ch in chains if "budget_stop" in (ch["chain"] or "") and "completed" in (ch["chain"] or "")],
        "rounds_today_with_run_key": [r["run_key"] for r in data["rounds_today_up"] if r["run_key"]],
        "rounds_today_without_run_key": [r["started_at"] for r in data["rounds_today_up"] if not r["run_key"]],
        "rounds_today_status": {r["started_at"]: r["status"] for r in data["rounds_today_up"]},
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(data, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(dict(out=str(OUT),
                          chains=len(chains),
                          today=[(r["started_at"], r["status"], bool(r["run_key"])) for r in data["rounds_today_up"]],
                          ingest=[(r["market"], r["last_bar_ts"], r["updated_at"]) for r in data["ingest_checkpoint"]]),
                     ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
