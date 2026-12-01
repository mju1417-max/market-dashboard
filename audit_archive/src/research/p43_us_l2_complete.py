#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p43_us_l2_complete.py — 43차 P0-B: US Layer 2(합계 보존 변형) **272 격자 평가 완주** 재현.

42차에서 US 의 Layer 2 검증(합계 보존 변형 +0.125/−0.125)은
`status=budget_stop` / `tested=null` 로 멈췄는데도 보고에는 "PASS" 로 적혔다.
원인은 **회차 예산**이다(US rotate 12.9초 중 12.6초를 적재가 써서 평가 단계에 예산이 없다).

이 스크립트가 하는 일(운영 무수정)
  1) 운영 원장(`state/knowledge.db`)을 **backup API 사본**으로 격리한다(mode=ro 로만 읽는다).
  2) 사본에서 US rotate 를 **충분한 내부 예산**(기본 120초)으로 돌려
     · 지문 기준값 생성 → ①
     · DEV 1행 f0 +0.5 (합계 변형, Layer 1) → 새 run_key·272 평가 완주 ②
     · DEV 2행 +0.125/−0.125 (합계 보존, Layer 2) → 새 run_key·**272 평가 완주** ③  ← 42차 미완주 지점
     · ③ 이 budget_stop 이면 예산을 늘려 재시도(최대 3회)하고 매 시도 결과를 그대로 남긴다.
  3) 각 회차의 `status · run_status · tested · candidate_trials 수 · run_key · integrity_action` 을 기록.
  4) 운영 US 회전에 지문이 아직 없는 이유/현황을 원장에서 그대로 읽어 병기한다.

사용
  python3 research/p43_us_l2_complete.py --json research/test_results/p43_us_l2_complete.json
"""
from __future__ import annotations

import argparse
import json
import shutil
import sqlite3
import subprocess
import sys
import time
import datetime as _dt
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
PROD = WS / "scheduled-actions" / "🔬-자가발전-패턴-연구" / "state" / "knowledge.db"
OUTDIR = RES / ".p43usl2"
KST = _dt.timezone(_dt.timedelta(hours=9))
EXPECTED_GRIDS = 272


def ro(path):
    c = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=30)
    c.execute("PRAGMA temp_store=MEMORY")
    return c


def copy_ledger():
    if OUTDIR.exists():
        shutil.rmtree(OUTDIR)
    OUTDIR.mkdir(parents=True, exist_ok=True)
    dst = OUTDIR / "knowledge.db"
    src = ro(PROD)
    try:
        o = sqlite3.connect(dst)
        try:
            src.backup(o)
        finally:
            o.close()
    finally:
        src.close()
    return OUTDIR, dst


def rotate(db, market, state_dir, total_budget, eng_budget=None):
    cmd = [sys.executable, str(RES / "generation_rotation.py"), "--market", market, "--db", str(db),
           "--state-dir", str(state_dir), "--total-budget", str(total_budget),
           "--budget", str(eng_budget if eng_budget else total_budget - 4),
           "--run-origin", "test", "--origin-evidence", "p43_us_l2", "--quiet"]
    t0 = time.time()
    p = subprocess.run(cmd, capture_output=True, text=True, timeout=total_budget + 60)
    out = {}
    for line in (p.stdout or "").strip().splitlines()[::-1]:
        line = line.strip()
        if line.startswith("{") and line.endswith("}"):
            try:
                out = json.loads(line)
                break
            except Exception:
                continue
    out["_rc"] = p.returncode
    out["_wall_s"] = round(time.time() - t0, 1)
    out["_stderr"] = (p.stderr or "")[-400:]
    return out


def snap(db, state_dir, market):
    """원장·체크포인트에서 '지금' 상태를 읽는다(stdout 을 믿지 않는다)."""
    out = {}
    c = ro(db)
    try:
        r = c.execute("""select rotation_id, started_at, finished_at, status, run_status, tested,
                                passed, rejected, run_key, checkpoint_status, deferred_steps,
                                data_cutoff_ts, resume_decision, sec
                         from rotation_runs where market=? order by started_at desc limit 1""",
                      (market,)).fetchone()
        if r:
            out["rotation"] = dict(rotation_id=r[0], started_at=r[1], finished_at=r[2], status=r[3],
                                   run_status=r[4], tested=r[5], passed=r[6], rejected=r[7],
                                   run_key=r[8], checkpoint=r[9], deferred=r[10],
                                   data_cutoff=r[11], resume_decision=r[12], sec=r[13])
            if r[8]:
                out["candidate_trials_for_run_key"] = c.execute(
                    "select count(*), count(distinct trial_id) from candidate_trials where run_key=?",
                    (r[8],)).fetchone()
        dg = c.execute("select value, updated_at from research_meta where market=? and key like 'input_digest:%'",
                       (market,)).fetchone()
        if dg:
            out["digest"] = json.loads(dg[0])
            out["digest_updated_at"] = dg[1]
        out["research_runs"] = dict(zip(
            ("total", "completed", "last_tested", "last_status"),
            c.execute("select count(*), sum(case when status='completed' then 1 else 0 end),"
                      " max(n_tested), (select status from research_runs where market=? order by started_at desc limit 1)"
                      " from research_runs where market=?", (market, market)).fetchone()))
        out["panel_rows_dev"] = c.execute(
            "select count(*) from research_panel where market=? and lab>=0", (market,)).fetchone()[0]
    finally:
        c.close()
    try:
        ck = json.loads((Path(state_dir) / "rotation_checkpoint.json").read_text(encoding="utf-8"))
        m = (ck.get("markets") or {}).get(market) or {}
        out["checkpoint"] = dict(status=m.get("status"), run_key=m.get("run_key"),
                                 deferred=m.get("deferred_steps"),
                                 pending=len(m.get("pending") or []),
                                 resume_decision=m.get("resume_decision"),
                                 engine_sec=(m.get("engine") or {}).get("sec"))
    except Exception:
        pass
    return out


def prod_reality(market):
    """운영 원장에서 '왜 지문이 아직 없는가'를 사실만 읽는다(쓰기 0)."""
    out = dict(market=market)
    c = ro(PROD)
    try:
        out["input_digest"] = c.execute(
            "select count(*) from research_meta where market=? and key like 'input_digest:%'", (market,)).fetchone()[0]
        out["recent"] = [dict(rotation_id=r[0], started_at=r[1], status=r[2], run_status=r[3],
                              sec=r[4], run_key=r[5], checkpoint=r[6], deferred=r[7])
                         for r in c.execute("""select rotation_id, started_at, status, run_status, sec, run_key,
                                                      checkpoint_status, deferred_steps
                                               from rotation_runs where market=? and run_origin='scheduled'
                                               order by started_at desc limit 8""", (market,))]
        out["ingest_share"] = [dict(rotation_id=r[0], started_at=r[1],
                                    sec_ingest=r[2], sec_eval=r[3], status=r[4], note=r[5])
                               for r in c.execute("""select rotation_id, started_at,
                                                            json_extract(stages_json,'$[2].elapsed_s'),
                                                            json_extract(stages_json,'$[3].elapsed_s'),
                                                            status, note
                                                     from rotation_runs where market=? and run_origin='scheduled'
                                                     order by started_at desc limit 8""", (market,))]
        out["scheduled_rounds_since_0630"] = c.execute(
            "select count(*) from rotation_runs where market=? and run_origin='scheduled' and started_at>?",
            (market, "2026-11-21 06:27:00")).fetchone()[0]
        out["scheduled_rounds_with_digest_since_0630"] = c.execute(
            "select count(*) from rotation_runs r where r.market=? and r.run_origin='scheduled' and r.started_at>?"
            " and r.run_key is not null and r.status in ('completed','no_new_data')",
            (market, "2026-11-21 06:27:00")).fetchone()[0]
        out["panel_rows"] = c.execute("select count(*) from research_panel where market=?", (market,)).fetchone()[0]
    finally:
        c.close()
    return out


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", default=None)
    ap.add_argument("--budget", type=float, default=120.0)
    ap.add_argument("--market", default="US", choices=["US", "KR"])
    a = ap.parse_args(argv)
    t_all = time.time()
    market = a.market
    doc = dict(version="p43_us_l2_complete/1.0.0",
               generated_at=_dt.datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S KST"),
               question=("42차에서 budget_stop/tested=null 로 멈춘 %s Layer 2(합계 보존 변형) 272 격자 평가를 "
                         "격리 사본에서 충분한 내부 예산으로 **완주**까지 재현한다." % market),
               boundary=dict(prod_ledger=str(PROD.relative_to(WS)), prod_access="sqlite backup API (mode=ro 읽기만)",
                             isolated_dir=str(OUTDIR.relative_to(WS)), ops_code_changed=False,
                             ops_budget_changed=False))
    doc["prod_reality"] = prod_reality(market)
    d, db = copy_ledger()
    doc["isolated_copy"] = dict(path=str(db.relative_to(WS)), bytes=db.stat().st_size)
    c = ro(db)
    try:
        d0 = int(c.execute("select value from research_meta where market=? and key='dev_day_i_start'", (market,)).fetchone()[0])
        d1 = int(c.execute("select value from research_meta where market=? and key='dev_day_i_end'", (market,)).fetchone()[0])
    finally:
        c.close()
    doc["dev_range"] = [d0, d1]
    attempts = []
    t_c = time.time()
    attempts.append(dict(step="baseline(지문 기준값)", budget=a.budget,
                         out=rotate(db, market, d, a.budget)))
    attempts[-1]["after"] = snap(db, d, market)

    # ② 합계 변형(Layer 1): DEV 1행 f0 +0.5
    c = sqlite3.connect(db)
    try:
        row = c.execute("""select rowid, symbol, bar_ts, f0 from research_panel
                           where market=? and day_i>=? and day_i<=? and lab>=0
                           order by bar_ts desc limit 1""", (market, d0, d1)).fetchone()
        c.execute("update research_panel set f0=f0+0.5 where rowid=?", (row[0],))
        c.commit()
        doc["mutation_l1"] = dict(kind="합계 변형(f0 +0.5, DEV 1행)", symbol=row[1], bar_ts=row[2], f0_before=row[3])
    finally:
        c.close()
    attempts.append(dict(step="① DEV 1행 f0 +0.5 (Layer 1)", budget=a.budget,
                         out=rotate(db, market, d, a.budget)))
    attempts[-1]["after"] = snap(db, d, market)
    key_l1 = (attempts[-1]["after"].get("rotation") or {}).get("run_key")

    # ③ 합계 보존 변형(Layer 2): DEV 2행 +0.125 / −0.125 — **여기서 42차는 budget_stop 이었다**
    c = sqlite3.connect(db)
    try:
        two = c.execute("""select rowid, symbol, bar_ts, f0 from research_panel
                           where market=? and day_i>=? and day_i<=? and lab>=0
                           order by bar_ts desc limit 2""", (market, d0, d1)).fetchall()
        if len(two) != 2:
            raise SystemExit("DEV 두 행을 찾지 못함")
        c.execute("update research_panel set f0=f0+0.125 where rowid=?", (two[0][0],))
        c.execute("update research_panel set f0=f0-0.125 where rowid=?", (two[1][0],))
        c.commit()
        doc["mutation_l2"] = dict(kind="합계 보존 변형(+0.125/−0.125, DEV 2행)",
                                  rows=[dict(symbol=x[1], bar_ts=x[2], f0=x[3]) for x in two])
    finally:
        c.close()
    key_before_l2 = key_l1
    l2_attempts = []
    budget = a.budget
    for i in range(3):
        out = rotate(db, market, d, budget)
        s = snap(db, d, market)
        l2_attempts.append(dict(try_no=i + 1, budget=budget, out=out, after=s))
        st = (s.get("rotation") or {}).get("status")
        tested = (s.get("rotation") or {}).get("tested")
        if st == "completed" and tested == EXPECTED_GRIDS:
            break
        budget = budget * 2
    doc["layer2"] = dict(attempts=l2_attempts, budget_used=l2_attempts[-1]["budget"],
                         final=sorted(l2_attempts[-1]["after"].items()) and l2_attempts[-1]["after"])
    s2 = l2_attempts[-1]["after"]
    key_l2 = (s2.get("rotation") or {}).get("run_key")
    doc["verdict"] = dict(
        l2_status=(s2.get("rotation") or {}).get("status"),
        l2_run_status=(s2.get("rotation") or {}).get("run_status"),
        l2_tested=(s2.get("rotation") or {}).get("tested"),
        l2_candidate_trials=(s2.get("candidate_trials_for_run_key") or [None])[0],
        l2_run_key=key_l2, l1_run_key=key_l1,
        new_run_key_issued=bool(key_l2 and key_l1 and key_l2 != key_l1),
        integrity_action=(s2.get("digest") or {}).get("integrity_action"),
        layer2_detected=bool((s2.get("digest") or {}).get("integrity_action") == "recomputed_input_changed"
                             or (key_l2 and key_l1 and key_l2 != key_l1)),
        completed_272=(bool((s2.get("rotation") or {}).get("status") == "completed"
                            and (s2.get("rotation") or {}).get("tested") == EXPECTED_GRIDS)),
        attempts_used=len(l2_attempts), budget_used=l2_attempts[-1]["budget"],
        grids=EXPECTED_GRIDS,
        meaning=("completed + tested=272 는 합계 보존 변형이 Layer 1(합계 지문)을 통과한 뒤 "
                 "Layer 2(행 단위 지문)가 입력 변경을 감지하고 272 격자를 **실제로 재평가해 끝냈다**는 뜻이다."),
    )
    doc["verdict"]["all_pass"] = all(bool(doc["verdict"][k]) for k in
                                     ("new_run_key_issued", "integrity_action" in doc["verdict"] and "completed_272"))
    doc["elapsed_s"] = round(time.time() - t_all, 1)
    doc["attempts_other"] = attempts
    if a.json:
        Path(a.json).parent.mkdir(parents=True, exist_ok=True)
        Path(a.json).write_text(json.dumps(doc, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
        print("saved", a.json)
    print(market, json.dumps(doc["verdict"], ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
