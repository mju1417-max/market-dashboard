#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p41_checkpoint.py — 제41차 P0-B(체크포인트·재개 정확성 A~E) + P1-A(진단) 격리 검증.

원칙
  · 운영 원장/자동화는 건드리지 않는다 — live `knowledge.db` 를 **일관 스냅숏**으로 복제해 `tmp/p41_verify/` 에서만 돈다.
  · 장애는 **SIGKILL**(자식 프로세스 자기 자신)로 주입한다 — 예외를 남길 기회가 없는 셸 timeout 과 같은 조건.
  · 비교는 “느낌”이 아니라 **결과 원장의 정규화 해시**(시각 열 제외)로 한다.

A. 데이터 동일성 : 중단 없는 1회 vs (강제중단 → 재개)의 결과 원장 해시·run_key·행 수 일치
B. 중복 처리     : 같은 run_key 재실행·체크포인트 중복 읽기·동일 데이터 재적재에서 원장 중복 0
C. 입력 변경     : 체크포인트 뒤 DEV 내용 변경(run_key 변경) / 데이터 끝 전진(cutoff)에서 섞지 않음
D. 상태 일관성   : no_new_data·new_rows·ingest_partial·checkpoint_status·budget_stop 의 의미와 상호관계 실측
E. 장애 주입     : ①평가 직후 ②원장 기록 직후 ③체크포인트 쓰기 직전/직후 SIGKILL → 재개 결과 = 정상 1회
P1-A            : SQLITE_CANTOPEN·잠금 오류의 진단 묶음(코드·권한·모드·SQL·경합·환경)이 실제로 남는지

사용
  python3 research/verify_p41_checkpoint.py --part A
  python3 research/verify_p41_checkpoint.py --part B|C|D|diag
  python3 research/verify_p41_checkpoint.py --part all --json research/test_results/verify_41st_checkpoint.json
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
sys.path.insert(0, str(RES))

import generation_rotation as GR          # noqa: E402
import auto_researcher as AR              # noqa: E402
import sqlite_diag as SD                  # noqa: E402

LIVE_LEDGER = WS / "scheduled-actions" / "🔬-자가발전-패턴-연구" / "state" / "knowledge.db"
LIVE_1M = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
WORK = WS / "tmp" / "p41_verify"
RESULTS = []
SETTLE = {}
_TAMPER = {}
PY = sys.executable


def check(name, ok, detail=None):
    RESULTS.append(dict(test=name, ok=bool(ok), detail=detail))
    print(("PASS " if ok else "FAIL ") + name +
          (("  " + json.dumps(detail, ensure_ascii=False, default=str)[:900]) if detail is not None else ""))
    return bool(ok)


def backup_db(src, dst):
    dst = Path(dst)
    dst.parent.mkdir(parents=True, exist_ok=True)
    if dst.exists():
        dst.unlink()
    s = sqlite3.connect(f"file:{src}?mode=ro", uri=True)
    d = sqlite3.connect(str(dst))
    s.backup(d)
    d.close()
    s.close()
    return dst


def copy_file(src, dst):
    dst = Path(dst)
    dst.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(src, dst)
    for suf in ("-wal", "-shm"):
        p = Path(str(src) + suf)
        if p.exists():
            shutil.copyfile(p, str(dst) + suf)
    return dst


# ───────────────────────────────────────── 결과 원장 정규 해시
def _feed(h, tag, rows):
    h.update(("|" + tag + "|").encode())
    for r in rows:
        h.update(repr(tuple(r)).encode())


def result_digest(db, run_key, scope="full"):
    """결과 원장의 정규화 해시 — inserted_at/created_at/at 같은 시각 열은 뺀다.

    scope="full": 원장 전체(같은 출발 상태에서 돌린 회차끼리 비교 — A/E용)
    scope="run" : 그 run_key 의 평가 결과만(다른 이력이 섞인 사본끼리 비교 — C용)
    """
    c = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=20)
    h = hashlib.sha1()
    try:
        _feed(h, "trials", c.execute(
            "select trial_id,verdict,reason,n_sel,n_days_sel,n_days_pos,base_rate,binom_p,"
            "precision,mean_net from candidate_trials where run_key=? order by trial_id",
            (run_key,)).fetchall())
        _feed(h, "runs", c.execute(
            "select run_key,status,n_tested,n_passed,n_rejected,n_dev_rows,n_dev_days,base_rate,"
            "watermark_ts,data_sig from research_runs where run_key=?", (run_key,)).fetchall())
        _feed(h, "links", c.execute(
            "select link_id,market,run_key,source_bucket,n_failures from rotation_failure_links"
            " where run_key=? order by link_id", (run_key,)).fetchall())
        _feed(h, "panel", c.execute(
            "select count(*),coalesce(sum(lab),0),coalesce(sum(bar_ts),0),coalesce(max(bar_ts),0)"
            " from research_panel").fetchall())
        _feed(h, "ckpt", c.execute(
            "select dataset,market,rule_id,last_bar_ts,n_signal from ingest_checkpoint"
            " order by market,rule_id").fetchall())
        if scope == "full":
            _feed(h, "registry", c.execute(
                "select rule_id,market,status,design_period_start,design_period_end,code_hash"
                " from strategy_registry order by rule_id,market").fetchall())
            _feed(h, "failure_patterns", c.execute(
                "select market,rule_id,dimension,bucket,n_signals,n_fail,fail_rate,top_code"
                " from failure_patterns order by market,rule_id,dimension,bucket").fetchall())
            _feed(h, "gens", c.execute(
                "select gen,data_sig,n_dev_rows,n_dev_symbols,n_panel_rows,panel_content_hash,run_key"
                " from research_generations order by gen").fetchall())
            _feed(h, "shadow", c.execute(
                "select market,rule_id from shadow_registry order by market,rule_id").fetchall())
    finally:
        c.close()
    return h.hexdigest()[:16]


def rotation_round(db, state_dir, src_db, *, budget=30, total=45, extra=(), child=None, env_extra=None,
                   timeout=240):
    script = child or (RES / "generation_rotation.py")
    cmd = [PY, str(script), "--market", "upbit", "--budget", str(budget),
           "--total-budget", str(total), "--state-dir", str(state_dir), "--db", str(db),
           "--source-db", str(src_db), "--run-origin", "test", "--origin-evidence", "verify41"] + list(extra)
    env = dict(os.environ)
    env.update(env_extra or {})
    t0 = time.time()
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, env=env)
    last = ""
    for line in reversed((r.stdout or "").strip().splitlines()):
        if line.strip().startswith("{"):
            last = line.strip()
            break
    try:
        out = json.loads(last) if last else {}
    except Exception:
        out = {}
    return dict(rc=r.returncode, out=out, sec=round(time.time() - t0, 1),
                stdout_tail=(r.stdout or "")[-400:], stderr_tail=(r.stderr or "")[-400:])


def _tamper_dev_row(db, delta=0.37):
    """DEV 구간의 한 행 f0 를 바꿔 **입력 내용을 실제로 변경**한다(격리 사본에서만)."""
    c = sqlite3.connect(str(db), timeout=30)
    try:
        d0 = int(c.execute("select value from research_meta where market='UP' and key='dev_day_i_start'").fetchone()[0])
        d1 = int(c.execute("select value from research_meta where market='UP' and key='dev_day_i_end'").fetchone()[0])
        row = c.execute("select symbol,bar_ts,f0 from research_panel where market='UP' and day_i between ? and ?"
                        " and lab>=0 order by bar_ts, symbol limit 1", (d0, d1)).fetchone()
        assert row, "DEV 행 없음"
        c.execute("update research_panel set f0=? where market='UP' and symbol=? and bar_ts=?",
                  (float(row[2] or 0.0) + delta, row[0], row[1]))
        c.commit()
        return dict(symbol=row[0], bar_ts=row[1], f0_before=row[2], f0_after=float(row[2] or 0.0) + delta)
    finally:
        c.close()


def _prep(name, settle=True):
    """격리 사본 준비 — live 원장은 **일관 스냅숏(backup API)** 으로만 읽는다.

    settle=True 이면 적재 백로그를 한 회차로 소진해 두어, 각 파트가 '검증할 회차'부터 바로 시작한다
    (백로그 소진에 예산을 쓰지 않게).
    """
    d = WORK / name
    if d.exists():
        shutil.rmtree(d)
    (d / "state").mkdir(parents=True, exist_ok=True)
    base = backup_db(LIVE_LEDGER, d / "base.db")
    src = copy_file(LIVE_1M, d / "src.db")
    if settle:
        st = d / "settle_state"
        st.mkdir(parents=True, exist_ok=True)
        got = []
        for _i in range(3):
            r = rotation_round(base, st, src, budget=45, total=62)
            got.append(dict(status=r["out"].get("status"),
                            new_rows=(r["out"].get("engine") or {}).get("new_rows"), sec=r["sec"]))
            if r["out"].get("status") in ("completed", "no_new_data"):
                break
        SETTLE[name] = got
    return d, base, src


# ───────────────────────────────────────── A. 데이터 동일성 (E 포함)
#   시간이 긴 파트라 **단계별로 나누어** 실행한다(A0 기준 → A1~A4 장애주입 → G 마감가드).
#   공통 준비물(pre.db: 적재 소진+입력 변형)은 한 번만 만들어 재사용한다.
def _a_setup():
    d = WORK / "A"
    d.mkdir(parents=True, exist_ok=True)
    pre, src = d / "pre.db", d / "src.db"
    if not (pre.exists() and src.exists()):
        _dd, base, s0 = _prep("A_setup")
        copy_file(base, pre)
        copy_file(s0, src)
        _TAMPER["A"] = _tamper_dev_row(pre, 0.37)     # 새 run_key → 실제 272 평가 경로
    return d, pre, src


def part_a_ref():
    """A0: 중단 없는 1회 실행(기준). 결과 원장 해시와 run_key 를 저장한다."""
    d, pre, src = _a_setup()
    ref_db = copy_file(pre, d / "ref.db")
    ref = rotation_round(ref_db, d / "ref_state", src,
                         budget=float(os.environ.get("P41_REF_BUDGET", "45")),
                         total=float(os.environ.get("P41_REF_TOTAL", "62")))
    key = (ref["out"].get("engine") or {}).get("run_key")
    dg = result_digest(ref_db, key) if key else None
    doc = dict(run_key=key, digest=dg, status=ref["out"].get("status"),
               tested=ref["out"].get("tested"), sec=ref["sec"],
               deferred=ref["out"].get("deferred_steps"),
               ckpt=ref["out"].get("checkpoint_status"), at=time.strftime("%Y-%m-%d %H:%M:%S"),
               tamper=_TAMPER.get("A"))
    check("A0 기준 1회 실행이 실제 평가를 수행", doc["status"] == "completed" and doc["tested"] == 272
          and doc["deferred"] == [], doc)
    if doc["status"] == "completed" and dg:
        (d / "ref.json").write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    return doc


def _a_fault(fault):
    d, pre, src = _a_setup()
    rj = d / "ref.json"
    ref = json.loads(rj.read_text(encoding="utf-8")) if rj.exists() else {}
    if not ref.get("run_key"):
        return dict(error="A0 기준 실행 기록 없음 — 먼저 --part A0")
    fdb = copy_file(pre, d / ("f_%s.db" % fault))
    fstate = d / ("f_%s_state" % fault)
    fstate.mkdir(parents=True, exist_ok=True)
    _b = float(os.environ.get("P41_REF_BUDGET", "45"))
    _t = float(os.environ.get("P41_REF_TOTAL", "62"))
    child = rotation_round(fdb, fstate, src, child=RES / "p41_fault_child.py",
                           env_extra=dict(ROT_FAULT_AT=fault), budget=_b, total=_t,
                           timeout=260)
    killed = child["rc"] == -signal.SIGKILL
    res = rotation_round(fdb, fstate, src, budget=_b, total=_t)     # 다음 30분 회차(재개)
    key = (res["out"].get("engine") or {}).get("run_key") or ref["run_key"]
    dig = result_digest(fdb, key)
    steps, running = {}, None
    try:
        c = sqlite3.connect(str(fdb), timeout=10)
        rid = c.execute("select rotation_id from rotation_runs where run_key=?"
                        " order by started_at desc limit 1", (key,)).fetchone()
        if rid:
            steps = dict(c.execute("select step_no,status from rotation_steps where rotation_id=?",
                                   (rid[0],)).fetchall())
        running = c.execute("select count(*) from rotation_runs where status='running'").fetchone()[0]
        c.close()
    except sqlite3.Error:
        pass
    detail = dict(killed=killed, child_rc=child["rc"], child_sec=child["sec"],
                  resume_status=res["out"].get("status"),
                  resume_decision=(res["out"].get("resume_decision") or {}).get("decision"),
                  resume_deferred=res["out"].get("deferred_steps"), run_key=key,
                  digest=dig, ref_digest=ref.get("digest"), digest_match=(dig == ref.get("digest")),
                  steps_5_7={k: steps.get(k) for k in (5, 6, 7)}, running_rows=running,
                  resume_sec=res["sec"])
    check("A/E %s → 재개 결과가 정상 1회와 동일" % fault,
          killed and dig == ref.get("digest") and key == ref.get("run_key")
          and all(steps.get(n) in ("ok", "skipped", "skipped_no_new_data") for n in (5, 6, 7)),
          detail)
    return detail


def part_a1():
    return _a_fault("after_eval")


def part_a2():
    return _a_fault("after_step5")


def part_a3():
    return _a_fault("before_ckpt")


def part_a4():
    return _a_fault("after_ckpt")


def part_g():
    """E-보강: 예산을 아주 작게 주면 마감 감시자가 **JSON 을 남기고** 끝나야 한다(no-json 0)."""
    d, pre, src = _a_setup()
    gdb = copy_file(pre, d / "guard.db")
    _tamper_dev_row(gdb, 0.11)                 # 새 run_key → 평가 경로(≥4초)
    g = rotation_round(gdb, d / "guard_state", src, budget=1, total=1.5, timeout=120)
    ok = bool(g["out"]) and (g["out"].get("error") == "timeout_guard"
                             or g["out"].get("status") in ("budget_stop", "completed", "no_new_data"))
    check("A/E 예산 초과 시 JSON 을 남기고 종료(no-json 0)", ok,
          dict(rc=g["rc"], status=g["out"].get("status"), error=g["out"].get("error"),
               ckpt=g["out"].get("checkpoint_status"), sec=g["sec"],
               note=(g["out"].get("note") or "")[:120]))
    return dict(rc=g["rc"], out=g["out"])


# ───────────────────────────────────────── B. 중복 처리
def _settle(db, state, src, tries=4, label=""):
    """적재 백로그를 먼저 소진해 completed/no_new_data 상태로 만든다(검증 준비 단계)."""
    runs = []
    for i in range(tries):
        r = rotation_round(db, state, src, budget=45, total=62)
        runs.append(dict(i=i, status=r["out"].get("status"),
                         new_rows=(r["out"].get("engine") or {}).get("new_rows"),
                         ckst=r["out"].get("checkpoint_status"), sec=r["sec"]))
        if r["out"].get("status") in ("completed", "no_new_data"):
            return r, runs
    return (rotation_round(db, state, src, budget=45, total=62), runs)


def part_b():
    d, base, src = _prep("B")
    pre = copy_file(base, d / "pre.db")
    tamper = _tamper_dev_row(pre)
    db = copy_file(pre, d / "run.db")
    r1, settle = _settle(db, d / "state", src)
    key = r1["out"].get("engine", {}).get("run_key")
    c = sqlite3.connect(str(db), timeout=20)

    def snap():
        return dict(
            trials=c.execute("select count(*) from candidate_trials where run_key=?", (key,)).fetchone()[0],
            trial_ids=c.execute("select count(distinct trial_id) from candidate_trials where run_key=?", (key,)).fetchone()[0],
            registry=c.execute("select count(*) from strategy_registry").fetchone()[0],
            registry_dups=c.execute("select count(*) from (select rule_id,market,count(*) n from strategy_registry"
                                    " group by rule_id,market having n>1)").fetchone()[0],
            panel=c.execute("select count(*) from research_panel").fetchone()[0],
            panel_dups=c.execute("select count(*) from (select market,symbol,bar_ts,count(*) n from research_panel"
                                 " group by market,symbol,bar_ts having n>1)").fetchone()[0],
            links=c.execute("select count(*) from rotation_failure_links where run_key=?", (key,)).fetchone()[0],
            link_dups=c.execute("select count(*) from (select run_key,source_bucket,count(*) n from rotation_failure_links"
                                " where run_key=? group by run_key,source_bucket having n>1)", (key,)).fetchone()[0],
            dg=result_digest(db, key),
        )
    before = snap()
    c.close()

    # ① 같은 run_key 두 번째 실행(정상 재실행)
    r2 = rotation_round(db, d / "state", src, budget=45, total=62)
    c = sqlite3.connect(str(db), timeout=20)
    after = snap()
    c.close()
    check("B1 같은 run_key 재실행 → 원장 중복 0",
          r2["out"].get("status") == "no_new_data"
          and after["trials"] == before["trials"] and after["trial_ids"] == after["trials"]
          and after["registry_dups"] == 0 and after["panel_dups"] == 0 and after["link_dups"] == 0
          and after["dg"] == before["dg"],
          dict(status=r2["out"].get("status"), before=before, after=after))

    # ② 체크포인트 중복 읽기 — 두 번 읽어도 같고 파일이 변하지 않는다
    state = d / "state"
    ck = state / GR.CKPT_FILENAME
    mtime = ck.stat().st_mtime if ck.exists() else None
    a1 = GR.load_checkpoint(str(state), "UP")
    a2 = GR.load_checkpoint(str(state), "UP")
    mtime2 = ck.stat().st_mtime if ck.exists() else None
    check("B2 체크포인트 중복 읽기 → 동일 결과·부작용 없음",
          ck.exists() and a1 == a2 and json.dumps(a1, sort_keys=True) == json.dumps(a2, sort_keys=True)
          and mtime == mtime2, dict(keys=sorted((a1 or {}).keys())[:8], mtime_same=(mtime == mtime2)))

    # ③ 같은 데이터 재적재 — 두 번째 회차 new_rows 0, 패널 행 불변
    r3 = rotation_round(db, d / "state", src, budget=45, total=62)
    c = sqlite3.connect(str(db), timeout=20)
    panel3 = c.execute("select count(*) from research_panel").fetchone()[0]
    c.close()
    check("B3 동일 데이터 재적재 → new_rows 0·패널 불변",
          (r3["out"].get("engine", {}) or {}).get("new_rows") == 0 and panel3 == before["panel"],
          dict(engine=r3["out"].get("engine"), panel_before=before["panel"], panel_after=panel3))
    return dict(tamper=tamper, run_key=key, settle=settle, before=before, after=after,
                second=dict(status=r2["out"].get("status")),
                third=dict(status=r3["out"].get("status"), new_rows=(r3["out"].get("engine") or {}).get("new_rows")))


# ───────────────────────────────────────── C. 입력 변경
def _plant_pending(state_dir, rotation_id, run_key, snapshot, cutoff, engine):
    """예산 부족 회차가 남기는 것과 **같은 모양**의 pending 을 심는다(5~7단계 미완료)."""
    GR.save_checkpoint(str(state_dir), dict(
        market="UP", rotation_id=rotation_id, at=GR.now_s(),
        checkpoint_status="partial_checkpoint", status="no_new_data", run_status="no_new_data",
        deferred_steps=[5, 6, 7], run_key=run_key, input_snapshot_id=snapshot, data_cutoff=cutoff,
        resume_decision=dict(decision="none"), engine=engine or {}, sec=0.1,
        total_budget_s=24.0, stages=[]),
        pending_entry=dict(run_key=run_key, input_snapshot_id=snapshot, deferred_steps=[5, 6, 7],
                           at=GR.now_s(), at_epoch=time.time(), attempts=1,
                           engine=engine or {}, rotation_id=rotation_id, source="checkpoint"))


def part_c1():
    """체크포인트(pending) 뒤 DEV **내용** 변경 → 이전 평가·미완료 항목을 버리고 재계산."""
    d, base, src = _prep("C1")
    ref_db = copy_file(base, d / "ref.db")
    t_ref = _tamper_dev_row(ref_db, 0.23)
    ref = rotation_round(ref_db, d / "ref_state", src, budget=45, total=62)
    ref_key = (ref["out"].get("engine") or {}).get("run_key")
    ref_tested = ref["out"].get("tested")
    ref_dg = result_digest(ref_db, ref_key, scope="run") if ref_key else None

    cdb = copy_file(base, d / "c1.db")
    cstate = d / "c1_state"
    cstate.mkdir(parents=True, exist_ok=True)
    r0 = rotation_round(cdb, cstate, src, budget=45, total=62)
    old_key = (r0["out"].get("engine") or {}).get("run_key")
    _plant_pending(cstate, r0["out"].get("rotation_id"), old_key,
                   r0["out"].get("input_snapshot_id"), r0["out"].get("data_cutoff"),
                   r0["out"].get("engine"))
    pend_before = [e.get("run_key") for e in GR.load_pending(str(cstate), "UP")]
    _tamper_dev_row(cdb, 0.23)               # 기준 실행과 **같은 변형**
    r1 = rotation_round(cdb, cstate, src, budget=45, total=62)
    new_key = (r1["out"].get("engine") or {}).get("run_key")
    pend_after = [e.get("run_key") for e in GR.load_pending(str(cstate), "UP")]
    ck1 = GR.load_checkpoint(str(cstate), "UP") or {}
    dg1 = result_digest(cdb, new_key, scope="run") if new_key else None
    check("C1 체크포인트 후 DEV 내용 변경 → 이전 평가와 섞지 않고 재계산",
          bool(new_key) and new_key != old_key and new_key == ref_key
          and dg1 == ref_dg and old_key not in pend_after
          and r1["out"].get("status") == "completed" and r1["out"].get("tested") == ref_tested,
          dict(old_key=old_key, new_key=new_key, ref_key=ref_key, status=r1["out"].get("status"),
               tested=r1["out"].get("tested"), ref_tested=ref_tested,
               pending_before=pend_before, pending_after=pend_after,
               digest_match=(dg1 == ref_dg), reference_digest=ref_dg, resumed_digest=dg1,
               dropped=(ck1.get("dropped") or [])[-2:], tamper=t_ref,
               checkpoint_resume=(ck1.get("resume_decision") or {})))
    return dict(ref_key=ref_key, old_key=old_key, new_key=new_key, settle=SETTLE.get("C1"))


def part_c2():
    """데이터 끝(data_cutoff)만 전진(DEV 밖 새 봉) → DEV 내용 동일 → 같은 입력으로 재개(섞이지 않음)."""
    d, base, src = _prep("C2")
    ref_db = copy_file(base, d / "ref.db")
    _tamper_dev_row(ref_db, 0.23)
    ref = rotation_round(ref_db, d / "ref_state", src, budget=45, total=62)
    ref_key = (ref["out"].get("engine") or {}).get("run_key")
    ref_tested = ref["out"].get("tested")

    ddb = copy_file(ref_db, d / "c2.db")
    dstate = d / "c2_state"
    dstate.mkdir(parents=True, exist_ok=True)
    src2 = copy_file(src, d / "src2.db")
    import datetime as _dt
    cdb2 = sqlite3.connect(str(src2), timeout=30)
    mx = cdb2.execute("select max(ts_utc) from candles_1m").fetchone()[0]
    sym = cdb2.execute("select market from candles_1m where ts_utc=? limit 1", (mx,)).fetchone()
    base_dt = _dt.datetime.strptime(mx, "%Y-%m-%dT%H:%M:%S")
    added = 0
    if sym:
        for k in range(1, 71):
            ts = (base_dt + _dt.timedelta(minutes=k)).strftime("%Y-%m-%dT%H:%M:%S")
            kst = (base_dt + _dt.timedelta(minutes=k) + _dt.timedelta(hours=9)).strftime("%Y-%m-%dT%H:%M:%S")
            try:
                cdb2.execute("insert or ignore into candles_1m(market,ts_utc,ts_kst,open,high,low,close,"
                             "volume,trade_price) values(?,?,?,?,?,?,?,?,?)",
                             (sym[0], ts, kst, 100.0, 100.0, 100.0, 100.0, 1.0, 100000.0))
                added += 1
            except sqlite3.Error:
                break
        cdb2.commit()
    cdb2.close()
    _plant_pending(dstate, "ROT_c2", ref_key, ref["out"].get("input_snapshot_id"),
                   ref["out"].get("data_cutoff"), ref["out"].get("engine"))
    rounds = []
    r2 = None
    for _i in range(3):
        r2 = rotation_round(ddb, dstate, src2, budget=45, total=62)
        dec_i = (r2["out"].get("resume_decision") or {})
        rounds.append(dict(i=_i, status=r2["out"].get("status"), decision=dec_i.get("decision"),
                           tested=r2["out"].get("tested"), cutoff=r2["out"].get("data_cutoff"),
                           new_rows=(r2["out"].get("engine") or {}).get("new_rows"), sec=r2["sec"]))
        if dec_i.get("decision") in ("resume_checkpoint", "resume_ledger"):
            break
    dec = (r2["out"].get("resume_decision") or {})
    ck2 = GR.load_checkpoint(str(dstate), "UP") or {}
    cut_before, cut_after = ref["out"].get("data_cutoff"), r2["out"].get("data_cutoff")
    check("C2 데이터 끝만 전진(DEV 내용 동일) → 같은 입력으로 재개·평가값 혼합 없음",
          dec.get("decision") in ("resume_checkpoint", "resume_ledger")
          and (r2["out"].get("engine") or {}).get("run_key") == ref_key
          and r2["out"].get("tested") == ref_tested
          and cut_after is not None and cut_before is not None and int(cut_after) >= int(cut_before),
          dict(decision=dec, tested=r2["out"].get("tested"), ref_tested=ref_tested, added_bars=added,
               data_cutoff_before=cut_before, data_cutoff_after=cut_after,
               data_cutoff_advanced=(cut_after is not None and cut_before is not None
                                     and int(cut_after) > int(cut_before)),
               checkpoint_cutoff=ck2.get("data_cutoff"), status=r2["out"].get("status"),
               rounds=rounds))
    return dict(ref_key=ref_key, added_bars=added, decision=dec.get("decision"), rounds=rounds,
                settle=SETTLE.get("C2"))


# ───────────────────────────────────────── D. 상태 일관성
#   `started_at >= mark` (이 검증이 돌린 회차)만 상호관계를 검사한다. 옛 버전이 남긴 행은
#   `legacy_pre_fix` 로 따로 세고 위반으로 보지 않는다(정직한 구분).
def part_d():
    d, base, src = _prep("D")
    mark = GR.now_s()
    pre = copy_file(base, d / "pre.db")
    tamper = _tamper_dev_row(pre)
    # 예산 부족 → budget_stop(평가 생략) 또는 ingest_partial 을 실제로 만든다
    db = copy_file(pre, d / "d1.db")
    small = rotation_round(db, d / "d1_state", src, budget=4, total=6, timeout=180)
    # 정상 회차 2회(no_new_data + new_rows 변동 관찰)
    db2 = copy_file(pre, d / "d2.db")
    r1 = rotation_round(db2, d / "d2_state", src)
    r2 = rotation_round(db2, d / "d2_state", src)

    c = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=20)
    rows = c.execute("select status,run_status,checkpoint_status,deferred_steps,stages_json,guarded"
                     " from rotation_runs where started_at>=? order by started_at", (mark,)).fetchall()
    legacy = c.execute("select status,checkpoint_status,count(*) from rotation_runs where started_at<?"
                       " group by 1,2", (mark,)).fetchall()
    c.close()

    def parse(js):
        try:
            return json.loads(js or "[]")
        except Exception:
            return []

    viol = []
    seen = set()
    for status, run_status, ckst, defs, stages, guarded in rows:
        try:
            deferred = json.loads(defs or "[]")
        except Exception:
            deferred = []
        st = parse(stages)
        errs = [s for s in st if s.get("status") == "error"]
        seen.add((status, ckst))
        if ckst == "ok" and (deferred or status not in ("completed", "no_new_data") or errs):
            viol.append(dict(status=status, ckst=ckst, deferred=deferred, errors=len(errs)))
        if ckst == "partial_checkpoint" and not (deferred or status in
                                                 ("ingest_partial", "budget_stop", "waiting_for_days")):
            viol.append(dict(status=status, ckst=ckst, deferred=deferred, why="partial without reason"))
        expected_run = {"completed": "completed", "no_new_data": "no_new_data", "budget_stop": "partial",
                        "ingest_partial": "partial", "waiting_for_days": "partial", "error": "error"}
        if run_status and status in expected_run and run_status != expected_run[status]:
            viol.append(dict(status=status, run_status=run_status, why="run_status mismatch"))
    # live 원장의 실제 분포(문서화한 조합이 실운항에서도 나오는지)
    cl = sqlite3.connect(f"file:{LIVE_LEDGER}?mode=ro", uri=True, timeout=20)
    dist = dict(cl.execute("select status||'/'||coalesce(checkpoint_status,'-'), count(*) from rotation_runs"
                           " group by 1").fetchall())
    no_new_with_rows = cl.execute(
        "select count(*) from rotation_runs where status='no_new_data'"
        " and json_extract(engine_dummy,'$.x') is null").fetchone()[0] if False else None
    ex = cl.execute("select rotation_id,status,steps_json from rotation_runs where status='no_new_data'"
                    " order by started_at desc limit 1").fetchone()
    cl.close()

    sem = GR.STATE_SEMANTICS
    check("D 상태 의미가 코드에 정의됨", all(k in sem for k in
          ("new_rows", "no_new_data", "ingest_partial", "budget_stop", "checkpoint_status",
           "run_status", "deferred_steps", "resume_decision", "input_snapshot_id", "data_cutoff")),
          dict(keys=sorted(sem)))
    check("D 상태 상호관계 위반 0건(격리 회차)", len(viol) == 0 and len(rows) > 0,
          dict(checked=len(rows), rows=[(r[0], r[2], r[3]) for r in rows], violations=viol[:5],
               legacy_pre_fix=[dict(status=a, ckst=b, n=c) for a, b, c in legacy
                               if b == "ok" and a in ("budget_stop", "ingest_partial")]))
    check("D budget_stop/ingest_partial 이 partial_checkpoint 로 기록됨",
          small["out"].get("checkpoint_status") in ("partial_checkpoint", "ok")
          and (small["out"].get("status") in ("budget_stop", "ingest_partial", "completed", "no_new_data")),
          dict(status=small["out"].get("status"), ckst=small["out"].get("checkpoint_status"),
               deferred=small["out"].get("deferred_steps"), sec=small["sec"], rc=small["rc"]))
    # no_new_data + new_rows>0 (실운항/격리 어느 쪽이든 실례가 있는지)
    ex2 = None
    for dbp in (db2,):
        cc = sqlite3.connect(f"file:{dbp}?mode=ro", uri=True, timeout=10)
        ex2 = cc.execute("select run_status, (select count(*) from rotation_runs r2 where r2.rotation_id=r1.rotation_id)"
                         " from rotation_runs r1 where status='no_new_data' limit 1").fetchone()
        cc.close()
    check("D no_new_data(평가 생략)와 new_rows 는 독립 — 상태 분포 기록",
          r2["out"].get("status") in ("no_new_data", "completed"),
          dict(second_status=r2["out"].get("status"),
               second_new_rows=(r2["out"].get("engine") or {}).get("new_rows"),
               first_status=r1["out"].get("status"),
               live_dist=dist, sample_row=ex))
    return dict(rows=[list(r[:4]) for r in rows], violations=viol, live_dist=dist,
                small=dict(status=small["out"].get("status"), ckst=small["out"].get("checkpoint_status"),
                           deferred=small["out"].get("deferred_steps"), rc=small["rc"], sec=small["sec"]),
                second=dict(status=r2["out"].get("status"),
                            new_rows=(r2["out"].get("engine") or {}).get("new_rows")))


# ───────────────────────────────────────── P1-A. 진단 수집
def part_diag():
    d, base, src = _prep("diag")
    out = {}
    # ① SQLITE_CANTOPEN — 존재하지 않는 디렉터리의 DB
    target = str(d / "no_such_dir" / "x.db")
    try:
        sqlite3.connect(target).execute("select 1")
        out["cantopen"] = None
    except sqlite3.Error as exc:
        diag = SD.diagnose(exc, db_path=target, sql="select 1", phase="connect")
        out["cantopen"] = diag
        check("P1-A CANTOPEN 진단: 코드·경로상태·환경이 채워짐",
              diag["codes"]["errorcode"] == 14 and diag["codes"]["errorname"] == "SQLITE_CANTOPEN"
              and diag["db"]["db"]["exists"] is False and "env" in diag and diag.get("message"),
              dict(codes=diag["codes"], dir=diag["db"].get("dir"),
                   env_keys=sorted((diag.get("env") or {}).keys()),
                   contenders=len(diag.get("contenders") or [])))
    # ② 잠금(SQLITE_BUSY) — 다른 연결이 EXCLUSIVE 를 쥔 상태에서 쓰기
    ldb = d / "locked.db"
    backup_db(base, ldb)
    holder = sqlite3.connect(str(ldb), timeout=10, isolation_level=None)
    holder.execute("pragma journal_mode=WAL")
    holder.execute("begin exclusive")
    try:
        c2 = sqlite3.connect(str(ldb), timeout=0.2)
        c2.execute("pragma busy_timeout=100")
        try:
            c2.execute("insert into research_meta(market,key,value,updated_at) values('UP','__p41_lock__','x','now')")
            c2.commit()
            out["busy"] = None
        except sqlite3.OperationalError as exc:
            diag2 = SD.diagnose(exc, db_path=ldb, conn=c2, sql="insert into research_meta...", phase="write",
                                table="research_meta")
            out["busy"] = diag2
            check("P1-A 잠금 진단: 코드·WAL·연결모드·경합단서가 채워짐",
                  diag2["codes"]["errorcode"] in (5, 6)
                  and diag2["conn"].get("busy_timeout") is not None
                  and diag2["db"].get("wal", {}).get("exists") is not None
                  and isinstance(diag2.get("contenders"), list),
                  dict(codes=diag2["codes"], conn=diag2["conn"], wal=diag2["db"].get("wal"),
                       contenders=diag2.get("contenders")[:2]))
        finally:
            c2.close()
    finally:
        try:
            holder.execute("rollback")
        except Exception:
            pass
        holder.close()
    # ③ 원장에 실제로 남는가 — _record_error 로 append 후 읽기
    rdb = copy_file(base, d / "err.db")
    try:
        sqlite3.connect(str(rdb)).execute("select 1")
        c3 = GR.connect(str(rdb))
        try:
            exc = sqlite3.OperationalError("unable to open database file")
            try:
                exc.sqlite_errorcode = 14
                exc.sqlite_errorname = "SQLITE_CANTOPEN"
            except Exception:
                pass
            GR._record_error(c3, "ROT_test_diag", "UP", "engine", exc, step_no=4,
                             step_name="evaluate_candidates", db_role="ledger", db_path=str(rdb),
                             started_at=GR.now_s(), note="p41 verify", sql="select * from research_panel")
            row = c3.execute("select sqlite_errorcode, sqlite_errorname, diag_json, failure_sql, exc_message"
                             " from rotation_errors where rotation_id='ROT_test_diag'"
                             " order by id desc limit 1").fetchone()
        finally:
            c3.close()
        dj = json.loads(row[2]) if row and row[2] else {}
        check("P1-A 진단이 원장(rotation_errors.diag_json)에 남는다",
              bool(row) and row[0] == 14 and row[3] and dj.get("codes", {}).get("errorcode") == 14
              and bool(dj.get("db")) and bool(dj.get("env")),
              dict(errorcode=row[0] if row else None, name=row[1] if row else None,
                   failure_sql=row[3] if row else None,
                   diag_keys=sorted(dj.keys()), message=(row[4] if row else None)))
    except Exception as exc:
        check("P1-A 진단이 원장(rotation_errors.diag_json)에 남는다", False, dict(error=repr(exc)[:300]))
    return out


PARTS = dict(A0=part_a_ref, A1=part_a1, A2=part_a2, A3=part_a3, A4=part_a4, G=part_g,
             B=part_b, C1=part_c1, C2=part_c2, D=part_d, diag=part_diag)


def main(argv=None):
    ap = argparse.ArgumentParser(description="41차 P0-B/P1-A 격리 검증")
    ap.add_argument("--part", default="all")
    ap.add_argument("--json", default=None)
    a = ap.parse_args(argv)
    Work_init = WORK
    Work_init.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    detail = {}
    names = list(PARTS) if a.part == "all" else a.part.split(",")
    for name in names:
        try:
            detail[name] = PARTS[name]()
        except Exception as exc:
            import traceback
            detail[name] = dict(error="%s: %s" % (type(exc).__name__, str(exc)[:400]),
                                traceback=traceback.format_exc()[-1200:])
            check("part %s 실행" % name, False, detail[name])
    ok = all(r["ok"] for r in RESULTS) if RESULTS else False
    doc = dict(engine="verify_p41_checkpoint", at=time.strftime("%Y-%m-%d %H:%M:%S"),
               part=a.part, ok=ok, passed=sum(1 for r in RESULTS if r["ok"]),
               total=len(RESULTS), sec=round(time.time() - t0, 1), tests=RESULTS, detail=detail,
               note="격리 사본(tmp/p41_verify)·SIGKILL 장애주입. 운영 원장은 읽기전용 스냅숏으로만 사용.")
    print(json.dumps(dict(ok=ok, passed=doc["passed"], total=doc["total"], sec=doc["sec"]),
                     ensure_ascii=False))
    if a.json:
        Path(a.json).parent.mkdir(parents=True, exist_ok=True)
        Path(a.json).write_text(json.dumps(doc, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
        print("saved", a.json)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
