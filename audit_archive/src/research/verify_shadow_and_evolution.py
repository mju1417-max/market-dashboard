#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_shadow_and_evolution.py — 25차 신규 모듈 통합 검증기.

검증 항목
  S1  Shadow 합성 end-to-end : candidate → frozen → shadow → 신호 수집 → 성과 확정 → 자동 기각
      + 운영 원장에 합성 행 0건(완전 분리) + @market 10/day·30분 쿨다운 + first_received/decision_at 기록
  S2  Shadow 실등록 0건      : 현재 원장의 동결 후보 수 = 0 → 등록 0건(기준 완화 없음)을 원장 사본에서 확인
  R1  자동 세대교체 재현     : 격리 사본에서 신규 완결일 유입 → 자동 롤링 → 새 세대 등록 + 7단계 기록
      + 이전 세대 보존 + Shadow 등록(동결 후보 1건, 격리 환경 한정)
  R2  정상 대기(no_new_data): 같은 입력으로 재실행 → 재평가 0·중복 0, 상태 no_new_data
  R3  운영 스케줄 실측       : 실제 state 원장의 마지막 회차가 no_new_data 이고 quiet 인지
  H1  실패 원장 가설 생성    : 4개 실패 유형 분석 + 발견/검증 구간 분리 + 근거·반례·비교 기록 + 멱등
  L1  선행 가속 실험 정합    : 유니버스 분리(66+236=302, 교집합 0) · 평가기 파리티 ·
      @market 예산 준수 · 특징의 트레일링(절단) 불변 · 결과 기록
  A1  기존 auto_researcher 검증기 7/7 (별도 실행 결과를 읽어 확인)

모든 격리 작업은 research/.verify25/ 아래에서만 한다(운영 원장·운영 DB 쓰기 0).

사용: python3 research/verify_shadow_and_evolution.py [--test all|s1,s2,r1,...]
"""
from __future__ import annotations

import argparse
import datetime as _dt
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

import numpy as np

WS = Path("<WORKSPACE>")
RESEARCH = WS / "research"
sys.path.insert(0, str(RESEARCH))

import auto_researcher as AR          # noqa: E402
import shadow_engine as SE            # noqa: E402
import generation_rotation as GR      # noqa: E402
import failure_hypothesis as FH       # noqa: E402
import leading_accel as LA            # noqa: E402

VDIR = RESEARCH / ".verify25"
STATE_DB = WS / "scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db"
OP_DB = LA.OP_DB
OUT = RESEARCH / "verify_shadow_and_evolution_20261120.json"
RES = {}


def say(*a):
    print(*a, flush=True)


def backup(src, dst):
    if Path(dst).exists():
        Path(dst).unlink()
    s = sqlite3.connect(f"file:{src}?mode=ro", uri=True)
    d = sqlite3.connect(str(dst))
    s.backup(d)
    d.close()
    s.close()


def op_copy(dst, symbols=None):
    """운영 1분봉 사본(읽기 전용 원본에서 복사). symbols 가 있으면 그 종목만."""
    if Path(dst).exists():
        Path(dst).unlink()
    s = sqlite3.connect(f"file:{OP_DB}?mode=ro", uri=True)
    d = sqlite3.connect(str(dst))
    d.execute("""CREATE TABLE candles_1m (market TEXT NOT NULL, ts_utc TEXT NOT NULL,
      ts_kst TEXT NOT NULL, open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL,
      close REAL NOT NULL, volume REAL NOT NULL, trade_price REAL NOT NULL,
      PRIMARY KEY(market, ts_utc))""")
    s.close()
    # SQL 레벨 복사(ATTACH) — 파이썬 왕복 없이 수 초 안에 끝난다.
    d.execute("attach database ? as src", (str(OP_DB),))
    if symbols:
        q = ",".join("?" * len(symbols))
        cols = "market,ts_utc,ts_kst,open,high,low,close,volume,trade_price"
        d.execute(f"insert into candles_1m({cols}) select {cols} from src.candles_1m"
                  f" where market in ({q})", list(symbols))
    else:
        d.execute("insert into candles_1m select * from src.candles_1m")
    d.commit()
    d.execute("detach database src")
    n = d.execute("select count(*) from candles_1m").fetchone()[0]
    d.close()
    return n


# ───────────────────────────────────────────── S1
def test_s1():
    t0 = time.time()
    say("\n[S1] Shadow 합성 end-to-end (격리)")
    before = SE.status(STATE_DB)
    out = SE.synth_demo()
    synth_rows = out["status"]["synthetic_rows"]
    work = Path(out["work"])
    # 등록·신호·판정 확인
    c = sqlite3.connect(str(work / "synth_knowledge.db"))
    sig = c.execute("select market,bar_ts,first_received_ts,decision_at,decision_latency_sec,lab "
                    "from shadow_signals").fetchall()
    reg = c.execute("select status, source from shadow_registry").fetchall()
    reg_status = c.execute("select status from strategy_registry where rule_id='SYNTH_SHADOW_001'").fetchone()
    ev = c.execute("select verdict, reason, n_labelled from shadow_evaluations").fetchone()
    c.close()
    per_day, last, viol = {}, {}, 0
    for m, bt, *_ in sig:
        d = (int(bt) + 9 * 3600) // 86400
        per_day[d] = per_day.get(d, 0) + 1
        if m in last and int(bt) - last[m] < SE.COOLDOWN_SEC:
            viol += 1
        last[m] = int(bt)
    recv_ok = all(int(b) + 60 == int(fr) for _m, b, fr, *_ in sig)
    dec_ok = all(int(dc) - int(fr) == int(lat) for _m, _b, fr, dc, lat, _l in sig)
    after = SE.status(STATE_DB)
    ok = (reg and reg[0][0] == "rejected" and reg_status and reg_status[0] == "rejected"
          and ev and ev[0] == "reject" and len(sig) > 0 and recv_ok and dec_ok
          and max(per_day.values()) <= SE.BUDGET_PER_DAY and viol == 0
          and before["counts"]["shadow_registry"] == after["counts"]["shadow_registry"]
          and synth_rows == 1)
    RES["S1_shadow_synthetic"] = dict(
        pass_=bool(ok), sec=round(time.time() - t0, 1),
        register=out["register"], scan={k: out["scan"][k] for k in ("added", "latency_sec", "latency_source")},
        settle=out["settle"], verdict=ev[0] if ev else None, reason=ev[1] if ev else None,
        n_labelled=ev[2] if ev else None, signals=len(sig),
        per_day=per_day, max_per_day=max(per_day.values()) if per_day else 0,
        cooldown_violations=viol, first_received_eq_bar_plus_60=recv_ok,
        decision_at_eq_received_plus_latency=dec_ok,
        synthetic_rows_in_synth_ledger=synth_rows,
        operational_ledger_unchanged=before["counts"]["shadow_registry"] == after["counts"]["shadow_registry"],
        work=str(work), note="합성 결과는 격리 원장에만 있고 실제 성적과 분리")
    say(f"  → {'PASS' if ok else 'FAIL'}  signals={len(sig)} verdict={ev} "
        f"max/day={max(per_day.values()) if per_day else 0} viol={viol}")
    return ok


# ───────────────────────────────────────────── S2
def test_s2():
    say("\n[S2] Shadow 실등록 0건(현재 원장 후보 0)")
    VDIR.mkdir(parents=True, exist_ok=True)
    cp = VDIR / "s2_knowledge.db"
    backup(STATE_DB, cp)
    c = sqlite3.connect(cp)
    cand = c.execute("select count(*) from strategy_registry where status='candidate'").fetchone()[0]
    c.close()
    sc = SE.connect(cp)
    try:
        reg = SE.sync(sc, "UP")
        ev = SE.evaluate(sc, "UP")
        n = sc.execute("select count(*) from shadow_registry where source='live'").fetchone()[0]
    finally:
        sc.close()
    ok = (cand == 0 and reg["registered"] == 0 and n == 0 and reg["note"] is not None)
    RES["S2_shadow_real_zero"] = dict(pass_=bool(ok), candidates=cand, registered=reg["registered"],
                                      shadow_rows=n, note=reg["note"], evaluate=ev)
    say(f"  → {'PASS' if ok else 'FAIL'}  candidates={cand} registered={reg['registered']}")
    return ok


# ───────────────────────────────────────────── R1·R2
def _prepare_rotation_env(symbols=20):
    VDIR.mkdir(parents=True, exist_ok=True)
    led = VDIR / "rot_knowledge.db"
    snap = VDIR / "rot_snap.db"
    backup(STATE_DB, led)
    c = sqlite3.connect(led)
    panel_syms = [r[0] for r in c.execute("select distinct symbol from research_panel where market='UP'")]
    A = set(json.loads((RESEARCH / "common_ledger_populations_dev_20261120.json").read_text())["A"])
    syms = [m for m in sorted(A) if m in set(panel_syms)][:symbols]
    c.close()
    n = op_copy(snap, syms)
    kst = _dt.timezone(_dt.timedelta(hours=9))
    end118 = int(_dt.datetime(2026, 11, 19, tzinfo=kst).timestamp()) - 60
    c = sqlite3.connect(led)
    q = ",".join("?" * len(syms))
    # 27차 P0-F: DELETE 로 10만 행을 지우면 이 환경에서 150초 넘게 걸렸다(페이지 재작성).
    #   남길 행만 골라 표를 새로 만들어 이름만 바꾼다(결과 데이터는 동일, 수 초).
    idx_ddl = [r[0] for r in c.execute("select sql from sqlite_master where type='index'"
                                       " and tbl_name='research_panel' and sql is not null")]
    c.execute(f"create table rp_keep as select * from research_panel where market<>'UP'"
              f" or (symbol in ({q}) and day_i<20776)", syms)
    c.execute("drop table research_panel")
    c.execute("alter table rp_keep rename to research_panel")
    for ddl in idx_ddl:
        try:
            c.execute(ddl)
        except sqlite3.Error:
            pass
    c.execute("update ingest_checkpoint set last_bar_ts=?, n_signal=(select count(*) from research_panel"
              " where market='UP') where dataset='auto_researcher/panel' and market='UP'", (end118,))
    for k, v in dict(dev_start="2026-11-09", dev_end="2026-11-17", hold_start="2026-11-18",
                     hold_end="2026-11-18", dev_day_i_start="20766", dev_day_i_end="20774",
                     hold_day_i_start="20775", hold_day_i_end="20775",
                     holdout_history="[]", split_cycle="1").items():
        c.execute("insert into research_meta(market,key,value,updated_at) values('UP',?,?,datetime('now'))"
                  " on conflict(market,key) do update set value=excluded.value", (k, v))
    c.commit()
    c.close()
    return led, snap, syms, n


def test_r1():
    say("\n[R1] 자동 세대교체 재현 (격리)")
    t0 = time.time()
    led, snap, syms, nrows = _prepare_rotation_env()
    before = sqlite3.connect(led)
    gens_before = [r[0] for r in before.execute("select gen from research_generations order by gen")]
    panel_before = before.execute("select count(*) from research_panel where market='UP'").fetchone()[0]
    before.close()
    out = GR.rotate(str(led), "UP", budget=38, source_db=str(snap), quiet=True, do_hypothesis=False)
    passes = 1
    while out["status"] == "ingest_partial" and passes < 6:
        out = GR.rotate(str(led), "UP", budget=38, source_db=str(snap), quiet=True, do_hypothesis=False)
        passes += 1
    c = sqlite3.connect(led)
    gens_after = [r[0] for r in c.execute("select gen from research_generations order by gen")]
    steps = {r[0]: r[1] for r in c.execute("select step_name,status from rotation_steps where rotation_id=?",
                                          (out["rotation_id"],))}
    gen_row = c.execute("select gen,dev_start,dev_end,hold_start,hold_end,data_sig,run_key,n_trials,n_passed"
                        " from research_generations order by gen desc limit 1").fetchone()
    sh = c.execute("select count(*) from shadow_registry where source='live'").fetchone()[0]
    links = c.execute("select source_bucket,n_failures from rotation_failure_links where rotation_id=?",
                      (out["rotation_id"],)).fetchall()
    panel_after = c.execute("select count(*) from research_panel where market='UP'").fetchone()[0]
    c.close()
    ok = (out["status"] == "completed" and out["prev_preserved"] is True
          and len(gens_after) == len(gens_before) + 1
          and all(steps.get(s) == "ok" for s in GR.STEPS)
          and gen_row and gen_row[6] == out["engine"].get("run_key")
          and panel_after > panel_before and nrows > 0)
    RES["R1_rotation_isolated"] = dict(
        pass_=bool(ok), sec=round(time.time() - t0, 1), symbols=len(syms), snapshot_rows=nrows,
        rotation_id=out["rotation_id"], status=out["status"], prev_gen=out["prev_gen"],
        new_gen=out["new_gen"], prev_preserved=out["prev_preserved"],
        gens_before=gens_before, gens_after=gens_after, steps=steps,
        new_generation=dict(zip(("gen", "dev_start", "dev_end", "hold_start", "hold_end", "data_sig",
                                 "run_key", "n_trials", "n_passed"), gen_row)) if gen_row else None,
        passes=passes, tested=out.get("tested"), passed=out.get("passed"), failed=out.get("rejected"),
        shadow_registered=sh, failure_links=links,
        engine_sec=out["engine"].get("sec"), total_sec=out["sec"],
        note=("격리 사본에서 11-18·11-19 가 신규 완결일로 유입되어 자동 롤링이 일어났다. "
              "이 환경은 20종목 부분집합이며 성능 수치는 운영 결론이 아니다."))
    say(f"  → {'PASS' if ok else 'FAIL'}  gen {gens_before} → {gens_after} steps={steps} "
        f"shadow={sh} tested={out.get('tested')}")
    RES["_rot_env"] = dict(led=str(led), snap=str(snap))
    return ok


def test_r2():
    say("\n[R2] 같은 입력 재실행 → no_new_data")
    led = RES.get("_rot_env", {}).get("led")
    snap = RES.get("_rot_env", {}).get("snap")
    if not led or not Path(led).exists():
        RES["R2_no_new_data"] = dict(pass_=False, error="R1 환경 없음")
        say("  → FAIL (R1 환경 없음)")
        return False
    t0 = time.time()
    c = sqlite3.connect(led)
    n_trials = c.execute("select count(*) from candidate_trials").fetchone()[0]
    n_sh = c.execute("select count(*) from shadow_registry").fetchone()[0]
    c.close()
    out = GR.rotate(led, "UP", budget=20, source_db=snap, quiet=True, do_hypothesis=False)
    c = sqlite3.connect(led)
    n_trials2 = c.execute("select count(*) from candidate_trials").fetchone()[0]
    n_sh2 = c.execute("select count(*) from shadow_registry").fetchone()[0]
    c.close()
    ok = (out["status"] == "no_new_data" and n_trials2 == n_trials and n_sh2 == n_sh
          and out["tested"] == 0)
    RES["R2_no_new_data"] = dict(pass_=bool(ok), sec=round(time.time() - t0, 1), status=out["status"],
                                 tested=out["tested"], trials_before=n_trials, trials_after=n_trials2,
                                 shadow_before=n_sh, shadow_after=n_sh2,
                                 note=(out.get("engine") or {}).get("note"),
                                 steps=out["steps"])
    say(f"  → {'PASS' if ok else 'FAIL'}  status={out['status']} trials {n_trials}→{n_trials2}")
    return ok


def test_r3():
    say("\n[R3] 운영 스케줄 실측(no_new_data·quiet)")
    hb = STATE_DB.parent / "check_heartbeat.log"
    lines = hb.read_text().strip().splitlines() if hb.exists() else []
    last = lines[-1] if lines else ""
    c = sqlite3.connect(f"file:{STATE_DB}?mode=ro", uri=True)
    row = c.execute("select rotation_id,status,prev_preserved,shadow_registered,sec,started_at"
                    " from rotation_runs order by started_at desc limit 1").fetchone()
    reg_cand = c.execute("select count(*) from strategy_registry where market='UP' and status='candidate'").fetchone()[0]
    sh = c.execute("select count(*) from shadow_registry where source='live'").fetchone()[0]
    c.close()
    ok = (row is not None and row[1] == "no_new_data" and "no_new_data" in last and "rot=" in last)
    RES["R3_schedule_live"] = dict(pass_=bool(ok), last_heartbeat=last,
                                   last_rotation=dict(zip(("rotation_id", "status", "prev_preserved",
                                                           "shadow_registered", "sec", "started_at"), row))
                                   if row else None,
                                   live_candidates=reg_cand, live_shadow_rows=sh)
    say(f"  → {'PASS' if ok else 'FAIL'}  {last[:120]}")
    return ok


# ───────────────────────────────────────────── H1
def test_h1():
    say("\n[H1] 실패 원장 기반 가설 생성")
    t0 = time.time()
    VDIR.mkdir(parents=True, exist_ok=True)
    cp = VDIR / "h1_knowledge.db"
    backup(STATE_DB, cp)
    out1 = VDIR / "h1_a.json"
    out2 = VDIR / "h1_b.json"
    c = sqlite3.connect(cp)
    doc = FH.generate(c, "UP", out_path=out1)
    doc2 = FH.generate(c, "UP", out_path=out2)
    rows = c.execute("select hypothesis_id,source_failure_type,status,spec_json,validation_json from hypotheses"
                     " order by source_failure_type").fetchall()
    links = c.execute("select count(*) from hypothesis_links").fetchone()[0]
    c.close()
    d, v, h = FH.SPLIT["discovery"], FH.SPLIT["validation"], FH.SPLIT["holdout"]
    disjoint = (d[1] < v[0]) and (v[1] < h[0])
    ids1 = sorted(x["hypothesis_id"] for x in doc["hypotheses"])
    ids2 = sorted(x["hypothesis_id"] for x in doc2["hypotheses"])
    has_evidence = all(x.get("discovery") and x.get("rationale") for x in doc["hypotheses"])
    validated = [x for x in doc["hypotheses"] if x["status"] == "validated"]
    ok = (len(doc["hypotheses"]) == 4 and disjoint and has_evidence and ids1 == ids2
          and len(rows) == 4)
    RES["H1_failure_hypothesis"] = dict(
        pass_=bool(ok), sec=round(time.time() - t0, 1), result=doc, deterministic_ids=ids1 == ids2,
        split=dict(discovery=d, validation=v, holdout=h, disjoint=bool(disjoint)),
        hypotheses=[dict(hypothesis_id=r[0], type=r[1], status=r[2], spec=json.loads(r[3] or "[]"),
                         validation=json.loads(r[4] or "null")) for r in rows],
        validated=[x["hypothesis_id"] for x in validated], links=links)
    say(f"  → {'PASS' if ok else 'FAIL'}  4개 유형, 검증됨={[x['tag'] for x in validated]}, "
        f"구간분리={disjoint}")
    return ok


# ───────────────────────────────────────────── L1
def test_l1():
    say("\n[L1] 거래대금 선행 가속 실험 정합")
    doc = json.loads((RESEARCH / "leading_accel_20261120.json").read_text())
    A = LA.load_A_symbols()
    B = LA.load_B_symbols()
    split_ok = (len(A) == 66 and len(B) == 236 and not (set(A) & set(B)))
    parity = doc.get("parity_check_ACCEL", {})
    # 예산 준수: 보유 결과의 hold 쪽 budget_check 가 없으면 dev top 규칙으로 재계산
    conn = sqlite3.connect(f"file:{OP_DB}?mode=ro", uri=True)
    D = LA.build_A(conn, A[:6], "dev")
    conn.close()
    # 트레일링 불변: 데이터를 자른 뒤 같은 시점 특징이 완전히 같은가
    import sparse_grid as SG
    conn = sqlite3.connect(f"file:{OP_DB}?mode=ro", uri=True)
    Am = SG.read_market(conn, A[0], LA.ep("2026-11-15 00:00") - 7200, LA.ep("2026-11-16 00:00") + 7200)
    conn.close()
    f_full = LA.feats_A(Am)
    k = len(Am["ts"]) - 200
    cut = {x: Am[x][:k + 1] for x in Am}
    f_cut = LA.feats_A(cut)
    same = True
    if f_full and f_cut:
        m = np.isin(f_full["ts"], f_cut["ts"])
        same = bool(np.array_equal(np.nan_to_num(f_full["F"][m]), np.nan_to_num(f_cut["F"])))
    budget_ok = True
    for r in (doc.get("A", {}).get("dev", {}).get("top") or [])[:1]:
        guard = [("ret5", "<=", 0.005), ("ret15", "<=", 0.010), ("ret60", "<=", 0.03)]
        spec = next(x for x in LA.rules_A() if x["name"] == r["rule"])
        mm = LA.mask_from_parts(D, spec["parts"], dict(ret5=0, ret15=1, ret60=2), guard)
        bc = LA.select_market_day(D, mm, r["rule"])
        budget_ok = bc["max_per_day"] <= LA.PER_DAY and bc["cooldown_violations"] == 0
    honest = all((doc[u].get("result") or {}).get("valid_candidates") in (0, 1) for u in ("A", "B")
                 if u in doc)
    ok = split_ok and bool(parity.get("match")) and same and budget_ok and honest
    RES["L1_leading_accel"] = dict(pass_=bool(ok), universe=dict(A=len(A), B=len(B),
                                                                disjoint=not (set(A) & set(B))),
                                   parity_check=parity, trailing_invariance=same,
                                   budget_ok=budget_ok, honest_result=honest,
                                   results={u: (doc[u].get("result") or {}) for u in ("A", "B") if u in doc},
                                   capture_diagnostics={u: doc[u].get("dev", {}).get("capture_diagnostics")
                                                        for u in ("A", "B") if u in doc})
    say(f"  → {'PASS' if ok else 'FAIL'}  A={len(A)} B={len(B)} parity={parity.get('match')} "
        f"trailing={same} budget={budget_ok}")
    return ok


# ───────────────────────────────────────────── A1
def test_a1():
    say("\n[A1] 기존 verify_auto_researcher 7/7 확인")
    js = RESEARCH / "auto_researcher_verify_20261119.json"
    ok = False
    det = None
    if js.exists():
        d = json.loads(js.read_text())
        det = {k: v.get("pass") if isinstance(v, dict) else v for k, v in d.items() if k != "pass_all"}
        ok = bool(d.get("pass_all"))
    RES["A1_legacy_verify"] = dict(pass_=ok, file=str(js), detail=det)
    say(f"  → {'PASS' if ok else 'FAIL'}  {str(js)}")
    return ok


TESTS = [("s1", test_s1), ("s2", test_s2), ("r1", test_r1), ("r2", test_r2),
         ("r3", test_r3), ("h1", test_h1), ("l1", test_l1), ("a1", test_a1)]


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--test", default="all")
    ap.add_argument("--out", default=str(OUT))
    a = ap.parse_args(argv)
    VDIR.mkdir(parents=True, exist_ok=True)
    want = {t[0] for t in TESTS} if a.test == "all" else {x.strip() for x in a.test.split(",")}
    res = {}
    t0 = time.time()
    for name, fn in TESTS:
        if name not in want:
            continue
        try:
            ok = fn()
        except Exception as e:
            import traceback
            traceback.print_exc()
            ok = False
            RES[f"{name}_error"] = f"{type(e).__name__}: {e}"
        res[name] = bool(ok)
    RES.pop("_rot_env", None)
    RES["_summary"] = res
    RES["pass_all"] = all(res.values())
    RES["sec"] = round(time.time() - t0, 1)
    Path(a.out).write_text(json.dumps(RES, ensure_ascii=False, indent=1, default=str))
    say(f"\n요약: {json.dumps(res)} → {'PASS' if RES['pass_all'] else 'FAIL'} ({RES['sec']}s)")
    say(f"저장: {a.out}")
    return 0 if RES["pass_all"] else 1


if __name__ == "__main__":
    sys.exit(main())
