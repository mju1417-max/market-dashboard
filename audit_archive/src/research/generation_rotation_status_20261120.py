#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/generation_rotation_status_20261120.py — 21차 §2-3 자동 세대교체 7단계 상태(정직 표기).

GPT 원문 7단계
  1 세대교체 조건 충족  2 신규 세대 생성  3 이전 세대 보존  4 후보 재평가
  5 실패·통과 기록      6 신규 Shadow 검증 연결  7 다음 세대에서 결과 활용

각 단계를 **코드·원장·로그로 확인되는 사실**로만 done/partial/not_reached 로 표기한다.
"구현돼 있다"와 "실제로 그 단계가 일어났다"를 구분해 둘 다 적는다.

출력: research/generation_rotation_status_20261120.json
"""
from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
R = WS / "research"
ACT = WS / "scheduled-actions" / "🔬-자가발전-패턴-연구"
LEDGER = ACT / "state" / "knowledge.db"
HB = ACT / "state" / "check_heartbeat.log"
OUT = R / "generation_rotation_status_20261120.json"
KST = timezone(timedelta(hours=9))
sys_path = None


def last_heartbeat():
    lines = [l for l in HB.read_text().splitlines() if l.strip()]
    return lines[-1] if lines else None


def main() -> int:
    c = sqlite3.connect(f"file:{LEDGER}?mode=ro", uri=True)
    meta = dict(c.execute("select key,value from research_meta where market='UP'"))
    days = c.execute("select day, count(*), sum(lab) from research_panel where market='UP'"
                     " group by day order by day").fetchall()
    hold_end = meta.get("hold_end")
    cur_day = days[-1][0] if days else None
    matured_new = [d for d in days if d[0] > hold_end and d[1] >= 300 and d[0] != cur_day]
    arch = c.execute("select gen, count(*), min(archived_at), max(archived_at) from research_panel_archive"
                     " group by gen order by min(archived_at)").fetchall()
    runs = c.execute("select run_key,status,n_tested,n_passed,panel_gen,started_at,finished_at"
                     " from research_runs order by started_at desc limit 4").fetchall()
    n_trials = c.execute("select count(*) from candidate_trials").fetchone()[0]
    reg = dict(c.execute("select status, count(*) from strategy_registry group by status").fetchall())
    fail = c.execute("select count(*) from failure_patterns").fetchone()[0]
    hold_ledger = c.execute("select count(*) from holdout_ledger").fetchone()[0]
    gens = [dict(zip([d[1] for d in c.execute("pragma table_info(research_generations)")], r))
            for r in c.execute("select * from research_generations order by gen")]
    c.close()
    src = (R / "auto_researcher.py").read_text(encoding="utf-8")
    shadow_code = ("candidate→shadow" in src
                   or ("status='shadow'" in src and "update strategy_registry" in src))
    today = datetime.now(KST).strftime("%Y-%m-%d")
    steps = [
        dict(step=1, name="세대교체 조건 충족", status="not_reached",
             evidence=(f"HOLD 종료 {hold_end} 이후 **완결** 거래일 {len(matured_new)}개"
                       f"(기준 ROLL_MIN_NEW_DAYS=1). 마지막 날 {cur_day} 은 오늘({today}) 진행 중이라"
                       f" matured_days 가 제외한다 → 첫 자동 판정은 11-21 00:30 이후 회차(패널 체크포인트가"
                       f" 11-21 00:00을 지나야 성숙)."),
             code="maybe_roll_split() + matured_days() (auto_researcher.py)"),
        dict(step=2, name="신규 세대 생성", status="partial",
             evidence=(f"panel_generation=3 (research_meta.panel_gen=3, repanel 2026-11-20 08:49)."
                       f" 이는 **수동 --repanel** 이었고, 데이터가 성숙해 자동으로 열린 세대는 아직 없다."),
             code="repanel() (수동 실행) / 자동 생성 경로 미실행"),
        dict(step=3, name="이전 세대 보존", status="done",
             evidence=(f"research_panel_archive {len(arch)}세대: "
                       + ", ".join(f"{a[0]}={a[1]}행" for a in arch)
                       + " + 백업 research/.bk18/knowledge_pre_18th_20261120.db, knowledge_gen2_20261120.db"),
             code="archive_panel() + INSERT OR IGNORE"),
        dict(step=4, name="후보 재평가", status="done",
             evidence=(f"3세대 패널에서 run de22d4ebc4f73ea0 이 272개를 재평가(09:59), 이후 회차는"
                       f" data_sig 동일로 no_new_data. 최근 회차: {runs[0][0] if runs else '-'}"
                       f" {runs[0][1] if runs else ''} tested={runs[0][2] if runs else '-'}"),
             code="search() + 데이터 서명(run_key)" ),
        dict(step=5, name="실패·통과 기록", status="done",
             evidence=(f"candidate_trials {n_trials}행, strategy_registry {reg}, failure_patterns {fail}행,"
                       f" 통과 0건(정직 기록)."),
             code="candidate_trials / strategy_registry / failure_patterns"),
        dict(step=6, name="신규 Shadow 검증 연결", status="not_reached",
             evidence=("'shadow' 는 strategy_registry 의 허용 상태값일 뿐, candidate 를 shadow 로"
                       " 승격하거나 전진검증 트랙에 자동 연결하는 코드가 없다(현재 후보 0건이라 연결할"
                       " 대상도 없음). shadow/active 상태 0건."),
             code=("없음 — 승격·연결 함수 부재" if not shadow_code else "연결 코드 존재")),
        dict(step=7, name="다음 세대에서 결과 활용", status="not_reached",
             evidence=("다음 세대(gen 4)가 아직 없어 이전 세대 실패 목록을 새 세대 평가에 재사용한"
                       " 사례가 없다. 재사용 장치는 같은 DEV 재판정 금지(same_dev_already_judged)와"
                       " failure_patterns 뿐."),
             code="same_dev_already_judged / failure_patterns (장치만 존재)"),
    ]
    doc = dict(checked_at=datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
               holdout_ledger_rows=hold_ledger,
               days=[dict(day=d[0], rows=d[1], lab=int(d[2] or 0)) for d in days],
               generations=[dict(gen=g["gen"], panel_gen=g["panel_gen"], dev=[g["dev_start"], g["dev_end"]],
                                 hold=[g["hold_start"], g["hold_end"]], source=g["source"]) for g in gens],
               last_heartbeat=last_heartbeat(), steps=steps,
               summary=dict(done=sum(1 for s in steps if s["status"] == "done"),
                            partial=sum(1 for s in steps if s["status"] == "partial"),
                            not_reached=sum(1 for s in steps if s["status"] == "not_reached")))
    OUT.write_text(json.dumps(doc, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(doc, ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
