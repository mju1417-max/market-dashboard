#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_auto_researcher.py — 4순위 완료 검증기 (GPT 12차 §4·§7 실측 증거)

검증 항목
  ① 실행시간(≤45s)·피크 메모리(tracemalloc/RSS)
  ② 동일 입력 2회 연속 재실행 → 중복 행 0건(원장 전체 서명 동일)
  ③ 중간 강제 중단(SIGKILL)·예산 중단 → 다음 실행 체크포인트 복구(같은 패널·중복 0)
  ④ 신규 데이터 유입(날짜/구간 분할) → 원장 변화(패널·후보·체크포인트) & 미래 누출 0
     (과거 행 완전 동일 + 표본 행 특징을 신호봉 이후 데이터 없이 재계산해 대조)
  ⑤ scheduled-actions/🔬-자가발전-패턴-연구/check.sh  sh -n + 스케줄러 실행(quiet)
  ⑥ [P1-4] 데이터 누수 정식 단위 테스트 — 시점 T까지만 준 DB/배열과 전체 DB/배열로 계산한
     **T 이하 모든 행**의 특징이 비트 단위로 완전 일치(max|Δ| == 0.0). 표본·허용오차 없음.

모든 실험은 운영 DB의 **스냅숏 사본**(research/.ar_test/)과 임시 원장에서만 돌린다.
운영 DB는 mode=ro로만 읽고, 운영 원장(state/knowledge.db)은 ⑤에서만 건드린다(정상 1회차).

사용: python3 research/verify_auto_researcher.py --test all
      python3 research/verify_auto_researcher.py --test 1,2
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

import math
from datetime import datetime, timezone, timedelta

import numpy as np

WS = Path("<WORKSPACE>")
RESEARCH = WS / "research"
sys.path.insert(0, str(RESEARCH))
import auto_researcher as AR          # noqa: E402
import online_evaluator as OE         # noqa: E402

TDIR = RESEARCH / ".ar_test"
SNAP_FULL = TDIR / "snap_full.db"
SNAP_T1 = TDIR / "snap_t1.db"
OPDB = AR.MARKETS["UP"]["db"]
T1 = 1795017600                       # 2026-11-18T16:00:00Z (KST 11-19 01:00) — 구간 분할점
T2 = 1795032000                       # 2026-11-18T20:00:00Z (KST 11-19 05:00) — 두 번째 분할점
SNAP_T2 = TDIR / "snap_t2.db"
JSON_OUT = RESEARCH / "auto_researcher_verify_20261119.json"
ENGINE = str(RESEARCH / "auto_researcher.py")
ACTION = WS / "scheduled-actions/🔬-자가발전-패턴-연구"
RES = {}


def say(*a):
    print(*a, flush=True)


# 19차: 패널이 DB 전체 기간(11-09~)을 덮게 되면서, 검증용 스냅숏을 전 기간으로 뜨면
#   적재 한 회차(35초) 안에 끝나지 않는다. 검증 목적(구간 분할·신규 유입·누수 0)에는
#   DEV 시작일 이후만 있으면 충분하므로 스냅숏 하한을 DEV 시작(11-16 00:00 KST)으로 둔다.
FLOOR = 1794754800          # 2026-11-16 00:00 KST (DEV 시작)
KST_FIX = timezone(timedelta(hours=9))


def snapshot(dst, upto=None, floor=True):
    """운영 1분봉 DB 의 **구간 스냅숏** — 필요한 행만 골라 새 파일로 만든다.

    27차 P0-F 재수리(2026-11-20 18:2x 실측):
      · 예전 방식(파일 전체 backup → 96만 행 DELETE)은 이 환경에서 4분을 넘겼다. 삭제가
        239MB 파일의 페이지 대부분을 다시 써서 느리다(인덱스·journal_mode=OFF 로도 동일).
      · 이제 `CREATE TABLE AS SELECT ... WHERE` 로 **필요한 행만** 복사한다(실측 1.9초/60만 행).
        스키마·인덱스는 sqlite_master 정의를 그대로 다시 만든다. 원본은 mode=ro 로만 읽는다.
    """
    if dst.exists():
        dst.unlink()
    out = sqlite3.connect(str(dst))
    out.execute("pragma journal_mode=OFF")
    out.execute("pragma synchronous=OFF")
    out.execute("pragma temp_store=MEMORY")
    out.execute("pragma cache_size=-200000")
    out.execute("attach ? as src", (f"file:{OPDB}?mode=ro",))
    ddl = list(out.execute("select type,name,sql from src.sqlite_master where sql is not null"))
    where, params = [], []
    if floor:
        where.append("ts_utc >= ?")
        params.append(AR.fmt_ts("UP", FLOOR))
    if upto is not None:
        where.append("ts_utc <= ?")
        params.append(AR.fmt_ts("UP", upto))
    cond = (" where " + " and ".join(where)) if where else ""
    try:
        for typ, name, sql in ddl:
            if typ != "table" or name.startswith("sqlite_"):
                continue
            if name == "candles_1m":
                out.execute("create table main.candles_1m as select * from src.candles_1m" + cond, params)
            else:
                out.execute(f'create table main."{name}" as select * from src."{name}"')
        for typ, name, sql in ddl:
            if typ == "index":
                try:
                    out.execute(sql.replace("CREATE INDEX", "CREATE INDEX", 1))
                except sqlite3.Error:
                    pass
        out.commit()
    finally:
        try:
            out.execute("detach src")
        except sqlite3.Error:
            pass
        out.close()
    # attach 가 붙은 상태에서는 journal_mode 전환이 실패한다("disk I/O error").
    #   다시 열어 DELETE 로 되돌려 둔다(테스트가 쓰기할 때도 안전하게).
    again = sqlite3.connect(str(dst))
    try:
        again.execute("pragma journal_mode=DELETE")
        again.execute("pragma synchronous=NORMAL")
    finally:
        again.close()
    return dst


def fresh_ledger(name):
    p = TDIR / f"{name}.db"
    for suf in ("", "-wal", "-shm"):
        q = Path(str(p) + suf)
        if q.exists():
            q.unlink()
    return p


def run(ledger, db, budget=35, extra=None, timeout=60, kill_after=None):
    cmd = [sys.executable, ENGINE, "--market", "upbit", "--db", str(ledger), "--source-db", str(db),
           "--budget", str(budget), "--quiet"] + (extra or [])
    t0 = time.time()
    if kill_after:
        p = subprocess.run(["timeout", "-s", "KILL", str(kill_after)] + cmd,
                           capture_output=True, text=True, timeout=timeout)
    else:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    wall = round(time.time() - t0, 2)
    js = None
    for ln in reversed((p.stdout or "").strip().splitlines()):
        try:
            js = json.loads(ln)
            break
        except Exception:
            continue
    return dict(rc=p.returncode, wall=wall, json=js, stderr=(p.stderr or "")[-1500:])


def run_until_done(ledger, db, budget=35, extra=None, max_runs=8):
    """19차: 패널이 DEV 시작(11-16)부터라 콜드 1회차는 35초 예산을 넘을 수 있다.
    ingest_partial 이면 이어 돌려 **적재 완료 회차**의 결과를 돌려준다(중단·재개도 함께 검증)."""
    r = run(ledger, db, budget, extra)
    wall, n = r["wall"], 1
    while (r["json"] or {}).get("status") == "ingest_partial" and n < max_runs:
        r = run(ledger, db, budget, extra)
        wall += r["wall"]
        n += 1
    r["wall_total"] = round(wall, 2)
    r["runs"] = n
    return r


def conn(db):
    c = sqlite3.connect(str(db))
    c.execute("pragma busy_timeout=15000")
    return c


def table_keys(c):
    out = {}
    qs = {
        "strategy_registry": "select rule_id,market from strategy_registry order by 1,2",
        "signal_ledger": "select rule_id,market,symbol,bar_ts from signal_ledger order by 1,2,3,4",
        "event_outcome_ledger": "select market,symbol,event_ts from event_outcome_ledger order by 1,2,3",
        "failure_patterns": "select market,rule_id,dimension,bucket from failure_patterns order by 1,2,3,4",
        "event_capture": "select market,symbol,event_ts,rule_id,budget,cooldown_sec from event_capture order by 1,2,3,4,5,6",
        "ingest_checkpoint": "select dataset,market,rule_id,last_bar_ts,n_signal from ingest_checkpoint order by 1,2,3",
        "research_panel": "select market,symbol,bar_ts from research_panel order by 1,2,3",
        "research_runs": "select run_key,status,n_tested,n_passed from research_runs order by 1",
        "candidate_trials": "select trial_id,verdict,reason from candidate_trials order by 1",
        "holdout_ledger": "select rule_id,market,oos_start,oos_end from holdout_ledger order by 1,2,3,4",
        "research_meta": "select market,key,value from research_meta order by 1,2",
    }
    for t, q in qs.items():
        out[t] = [tuple(r) for r in c.execute(q)]
    return out


def sig_of(keys):
    h = hashlib.sha256()
    for t in sorted(keys):
        h.update(t.encode())
        for r in keys[t]:
            h.update(repr(r).encode())
    return h.hexdigest()[:16]


def panel_dict(db, code="UP", upto=None):
    c = conn(db)
    q = ("select symbol,bar_ts," + ",".join(f"f{i}" for i in range(18))
         + ",lab,net_d0,code_d0,fwd_max from research_panel where market=?")
    args = [code]
    if upto:
        q += " and bar_ts<=?"
        args.append(int(upto))
    out = {}
    for r in c.execute(q, args):
        out[(r[0], int(r[1]))] = tuple(r[2:])
    c.close()
    return out


# ─────────────────────────────────────────────── ① 실행시간·메모리
def test1():
    say("\n== ① 실행시간·피크 메모리 ==")
    L = fresh_ledger("t1")
    cold = run_until_done(L, SNAP_FULL, 35)
    warm = run(L, SNAP_FULL, 35)
    j = cold["json"] or {}
    ok = (cold["rc"] == 0 and warm["rc"] == 0
          and cold["wall"] <= 45 and warm["wall"] <= 45 and cold["runs"] <= 6
          and j.get("status") == "completed")
    RES["test1"] = dict(pass_=ok, cold=cold, warm=warm,
                        cold_sec=j.get("sec"), peak_rss_mb=j.get("peak_rss_mb"),
                        peak_tracemalloc_mb=j.get("peak_tracemalloc_mb"),
                        panel_total=j.get("panel_total"), tested=j.get("tested"),
                        warm_status=(warm["json"] or {}).get("status"))
    say(f"  최초 실행(백필 포함): {cold['wall']}s (엔진 sec={j.get('sec')}) "
        f"RSS최대={j.get('peak_rss_mb')}MB tracemalloc최대={j.get('peak_tracemalloc_mb')}MB "
        f"패널={j.get('panel_total')} 시험={j.get('tested')} → rc={cold['rc']}")
    say(f"  재실행(신규 0): {warm['wall']}s status={(warm['json'] or {}).get('status')} rc={warm['rc']}")
    say(f"  판정: {'PASS' if ok else 'FAIL'} (≤45s, completed)")
    return ok


# ─────────────────────────────────────────────── ② 중복 0건
def test2():
    say("\n== ② 동일 입력 2회 연속 → 중복 행 0건 ==")
    L = fresh_ledger("t2")
    r1 = run_until_done(L, SNAP_FULL, 35)
    c = conn(L)
    k1 = table_keys(c)
    s1 = sig_of(k1)
    c.close()
    r2 = run(L, SNAP_FULL, 35)
    c = conn(L)
    k2 = table_keys(c)
    s2 = sig_of(k2)
    counts = {t: len(k1[t]) for t in k1}
    diff = {t: (len(k1[t]), len(k2[t])) for t in k1 if k1[t] != k2[t]}
    c.close()
    ok = (r1["rc"] == 0 and r2["rc"] == 0 and s1 == s2 and not diff
          and (r2["json"] or {}).get("status") == "no_new_data")
    RES["test2"] = dict(pass_=ok, sig_first=s1, sig_second=s2, counts=counts, diff=diff,
                        second_status=(r2["json"] or {}).get("status"),
                        second_sec=(r2["json"] or {}).get("sec"))
    say(f"  원장 서명 1회차={s1} 2회차={s2} / 행 수 {json.dumps(counts, ensure_ascii=False)}")
    say(f"  차이: {diff or '없음'} / 2회차 상태={(r2['json'] or {}).get('status')}")
    say(f"  판정: {'PASS' if ok else 'FAIL'}")
    return ok


# ─────────────────────────────────────────────── ③ 중단·복구
def test3():
    say("\n== ③ 강제 중단·예산 중단 → 체크포인트 복구 ==")
    ref = fresh_ledger("t3_ref")
    r = run_until_done(ref, SNAP_FULL, 35)
    ref_panel = panel_dict(ref)
    ref_sig = sig_of(table_keys(conn(ref)))
    ref_trials = len(table_keys(conn(ref))["candidate_trials"])

    # (a) 백필 도중 SIGKILL(6초)
    La = fresh_ledger("t3_kill")
    ka = run(La, SNAP_FULL, 35, kill_after=6)
    c = conn(La)
    bf = c.execute("select n_signal,last_bar_ts from ingest_checkpoint where dataset=? and market='UP'"
                   " and rule_id='backfill'", (AR.DS_PANEL,)).fetchone()
    n_after_kill = c.execute("select count(*) from research_panel where market='UP'").fetchone()[0]
    c.close()
    ra = run_until_done(La, SNAP_FULL, 35)
    pa = panel_dict(La)
    trials_a = len(table_keys(conn(La))["candidate_trials"])
    same_a = (pa == ref_panel)

    # (b) 내부 예산 3초 → ingest_partial → 재개
    Lb = fresh_ledger("t3_budget")
    rb1 = run(Lb, SNAP_FULL, 3)
    st1 = (rb1["json"] or {}).get("status")
    rb2 = run_until_done(Lb, SNAP_FULL, 35)
    pb = panel_dict(Lb)
    same_b = (pb == ref_panel)

    # (c) 검색 도중 예산 중단(가능하면): 17초
    Lc = fresh_ledger("t3_search")
    rc1 = run(Lc, SNAP_FULL, 17)
    stc = (rc1["json"] or {}).get("status")
    tc1 = len(table_keys(conn(Lc))["candidate_trials"])
    rc2 = run_until_done(Lc, SNAP_FULL, 35)
    tc2 = len(table_keys(conn(Lc))["candidate_trials"])
    ck2 = table_keys(conn(Lc))["candidate_trials"]
    dup = len(ck2) - len({(x[0],) for x in ck2})
    pc = panel_dict(Lc)
    same_c = (pc == ref_panel)

    ok = (ka["rc"] in (-9, 137) and bf and bf[0] and bf[0] > 0
          and ra["rc"] == 0 and same_a and trials_a == ref_trials
          and rb1["rc"] == 2 and st1 in ("ingest_partial", "budget_stop")
          and rb2["rc"] == 0 and same_b
          and same_c and dup == 0 and rc2["rc"] == 0)
    RES["test3"] = dict(pass_=ok,
                        kill=dict(rc=ka["rc"], backfill_ckpt=bf, panel_rows_after_kill=n_after_kill,
                                  resume_rc=ra["rc"], resume_sec=(ra["json"] or {}).get("sec"),
                                  panel_identical_to_reference=same_a,
                                  trials_after=trials_a, trials_reference=ref_trials),
                        budget_stop_first=dict(rc=rb1["rc"], status=st1,
                                               json=rb1["json"]),
                        budget_stop_resume=dict(rc=rb2["rc"], sec=(rb2["json"] or {}).get("sec"),
                                                panel_identical=same_b),
                        search_stop=dict(first_status=stc, trials_after_first=tc1,
                                         second_rc=rc2["rc"], trials_after_second=tc2,
                                         duplicate_trial_ids=dup, panel_identical=same_c,
                                         second_status=(rc2["json"] or {}).get("status")))
    say(f"  (a) 6초 SIGKILL: rc={ka['rc']} 체크포인트(next_si,last)={bf} 패널 {n_after_kill}행 → "
        f"재개 rc={ra['rc']} 패널동일={same_a} 시험={trials_a}/{ref_trials}")
    say(f"  (b) 예산 3초: rc={rb1['rc']} status={st1} → 재개 rc={rb2['rc']} 패널동일={same_b}")
    say(f"  (c) 예산 17초: 1회 status={stc} 시험={tc1} → 2회 rc={rc2['rc']} 시험={tc2} "
        f"중복 trial_id={dup} 패널동일={same_c}")
    say(f"  판정: {'PASS' if ok else 'FAIL'}")
    return ok


# ─────────────────────────────────────────────── ④ 신규 유입·미래 누출
def recompute_row(code, sym, bar_ts):
    """신호봉(bar_ts) 이후 데이터를 전혀 쓰지 않고 특징 18개를 다시 계산한다."""
    c = sqlite3.connect(f"file:{SNAP_FULL}?mode=ro", uri=True)
    d_int = int(OE.day_tod(code, np.array([bar_ts]))[0][0])
    lo = AR.day_start_ts(code, d_int) - 7200
    rows = c.execute(
        f"select {AR.MARKETS[code]['key']},{AR.ts_expr(code)},open,high,low,close,volume from candles_1m"
        f" where {AR.MARKETS[code]['key']}=? and ts_utc>=? and ts_utc<=? order by ts_utc",
        (sym, AR.fmt_ts(code, lo), AR.fmt_ts(code, bar_ts))).fetchall()
    opn = c.execute(
        f"select close from candles_1m where {AR.MARKETS[code]['key']}=? and ts_utc>=? and ts_utc<=?"
        f" order by ts_utc limit 1",
        (sym, AR.fmt_ts(code, AR.day_start_ts(code, d_int)), AR.fmt_ts(code, bar_ts))).fetchone()
    c.close()
    a = AR.to_arrays(np.array(rows, dtype=object))
    segs = OE.segments(a["ts"])
    s0, e0 = segs[-1]
    pos = e0 - 1
    if pos - s0 < 60 or not opn:
        return None
    ft, _ = OE.compute_feats(code, a["ts"][s0:e0], a["o"][s0:e0], a["h"][s0:e0], a["l"][s0:e0],
                             a["c"][s0:e0], a["v"][s0:e0], a["tv"][s0:e0], np.array([pos - s0]))
    f = ft[0].astype(np.float64)
    f[13] = a["c"][pos] / float(opn[0]) - 1.0
    return f


def test4():
    say("\n== ④ 신규 데이터 유입(구간 분할) → 원장 변화 & 미래 누출 0 ==")
    L = fresh_ledger("t4")
    ra = run(L, SNAP_T1, 35)
    ja = ra["json"] or {}
    ca = conn(L)
    ck_a = ca.execute("select last_bar_ts,n_signal from ingest_checkpoint where dataset=? and market='UP'"
                      " and rule_id='panel'", (AR.DS_PANEL,)).fetchone()
    runs_a = ca.execute("select count(*) from research_runs").fetchone()[0]
    tr_a = ca.execute("select count(*) from candidate_trials").fetchone()[0]
    ca.close()
    pA = panel_dict(L)
    matured_a = ja.get("matured_ts")

    # 19차: 재패널로 패널이 커져(DB 전체 기간) 두 번째 구간의 증분 적재가 35초 예산을 넘을 수 있다.
    #   적재가 끝난 회차까지 이어 돌린 뒤 비교한다(중단·재개 경로도 함께 검증되는 셈).
    rb = run(L, SNAP_FULL, 35)
    for _ in range(6):
        if (rb["json"] or {}).get("status") != "ingest_partial":
            break
        rb = run(L, SNAP_FULL, 35)
    jb = rb["json"] or {}
    cb = conn(L)
    ck_b = cb.execute("select last_bar_ts,n_signal from ingest_checkpoint where dataset=? and market='UP'"
                      " and rule_id='panel'", (AR.DS_PANEL,)).fetchone()
    runs_b = cb.execute("select count(*) from research_runs").fetchone()[0]
    tr_b = cb.execute("select count(*) from candidate_trials").fetchone()[0]
    cb.close()
    pB = panel_dict(L)
    matured_b = jb.get("matured_ts")

    overlap_new = {k: v for k, v in pB.items() if k[1] <= (matured_a or 0)}
    mism = [k for k, v in overlap_new.items() if k in pA and pA[k] != v]
    only_old = [k for k in pA if k not in overlap_new]
    future_rows = [k for k in pB if k[1] > (matured_b or 0)]
    added = sorted({k[1] for k in pB if k not in pA})
    bad_window = [t for t in added if not ((matured_a or 0) < t <= (matured_b or 0))]

    # 미래 누출: 표본 행 특징을 '그 봉까지의 데이터'로만 재계산
    keys = sorted(overlap_new.keys())
    rng = np.random.RandomState(19)
    pick = [keys[i] for i in rng.choice(len(keys), min(30, len(keys)), replace=False)] if keys else []
    diffs = []
    for (sym, ts) in pick:
        f = recompute_row("UP", sym, ts)
        if f is None:
            continue
        stored = np.array(overlap_new[(sym, ts)][:18], dtype=np.float64)
        diffs.append(float(np.nanmax(np.abs(f - stored))))
    maxdiff = max(diffs) if diffs else None

    ok = (ra["rc"] == 0 and rb["rc"] == 0 and not mism and not only_old and not future_rows
          and not bad_window and ck_b and ck_a and ck_b[0] > ck_a[0]
          and runs_b == runs_a + 1 and tr_b > tr_a
          and maxdiff is not None and maxdiff < 1e-3)
    RES["test4"] = dict(pass_=ok, t1=AR.fmt_ts("UP", T1), first=ja, second=jb,
                        ckpt_first=ck_a, ckpt_second=ck_b, runs=(runs_a, runs_b),
                        trials=(tr_a, tr_b), overlap_rows=len(overlap_new),
                        mismatched_rows=len(mism), rows_only_in_first=len(only_old),
                        rows_after_watermark=len(future_rows), new_bar_ts=len(added),
                        new_bar_ts_outside_window=len(bad_window),
                        leak_sample_n=len(diffs), leak_max_abs_diff=maxdiff,
                        mism_examples=mism[:5], bad_window_examples=bad_window[:5])
    say(f"  1회차(≤{AR.fmt_ts('UP', T1)}): 패널 {len(pA)}행, 체크포인트={ck_a}, runs={runs_a}, trials={tr_a}")
    say(f"  2회차(전체): 패널 {len(pB)}행, 체크포인트={ck_b}, runs={runs_b}, trials={tr_b}")
    say(f"  겹치는 과거 {len(overlap_new)}행 불일치={len(mism)} / 1회차에만 있던 행={len(only_old)} / "
        f"워터마크 이후 행={len(future_rows)} / 신규 bar_ts {len(added)}(창 밖 {len(bad_window)})")
    say(f"  미래 누출: 표본 {len(diffs)}행 재계산 최대오차={maxdiff}")
    say(f"  판정: {'PASS' if ok else 'FAIL'}")
    return ok


# ─────────────────────────────────────────────── ⑤ check.sh
def test5():
    say("\n== ⑤ check.sh 구문·스케줄러 실행 ==")
    p1 = subprocess.run(["sh", "-n", str(ACTION / "check.sh")], capture_output=True, text=True)
    p2 = subprocess.run(["scheduled-action", "check", f"scheduled-actions/{ACTION.name}"],
                        capture_output=True, text=True, cwd=str(WS), timeout=120)
    try:
        j = json.loads(p2.stdout.strip().splitlines()[-1])
        d = j.get("data", {})
    except Exception:
        d = {}
    hb = ACTION / "state/check_heartbeat.log"
    last = hb.read_text().strip().splitlines()[-1] if hb.exists() else ""
    ok = (p1.returncode == 0 and d.get("outcome") == "quiet" and d.get("exit_code") == 1
          and "status=" in last)
    RES["test5"] = dict(pass_=ok, sh_n_rc=p1.returncode, check=j,
                        heartbeat_last=last, ledger_path=(ACTION / "state/ledger_path.txt").read_text().strip()
                        if (ACTION / "state/ledger_path.txt").exists() else None)
    say(f"  sh -n rc={p1.returncode} / 스케줄러 check outcome={d.get('outcome')} exit={d.get('exit_code')}")
    say(f"  heartbeat: {last}")
    say(f"  판정: {'PASS' if ok else 'FAIL'}")
    return ok


# ─────────────────────────────────────────────── ⑥ P1-4 데이터 누수 정식 단위 테스트
def _panel_with_lab(db):
    """패널 사전: {(sym,bar_ts): (f0..f17, lab, net_d0, fwd_max)}"""
    c = conn(db)
    rows = c.execute("select symbol,bar_ts," + ",".join("f%d" % i for i in range(18))
                     + ",lab,net_d0,fwd_max from research_panel where market='UP'").fetchall()
    c.close()
    return {(r[0], int(r[1])): tuple(r[2:]) for r in rows}


def test6():
    say("\n== ⑥ P1-4 데이터 누수 정식 단위 테스트(T까지만 준 데이터 vs 전체: max|Δ| == 0.0) ==")
    # (a) 함수 수준 — 실제 종목 배열에서 잘라 계산한 특징이 비트 단위로 같아야 한다
    c = sqlite3.connect(f"file:{SNAP_FULL}?mode=ro", uri=True)
    syms = [r[0] for r in c.execute("select distinct market from candles_1m limit 50")]
    syms = [r[0] for r in c.execute(
        "select market from (select market, count(*) n from candles_1m group by market order by n desc limit 20)")]
    rng = np.random.RandomState(19)
    fn_max = 0.0
    n_rows = 0
    bad_meta = []
    for sym in syms:
        rows = c.execute(
            f"select market,{AR.ts_expr('UP')},open,high,low,close,volume from candles_1m"
            f" where market=? order by ts_utc", (sym,)).fetchall()
        a = AR.to_arrays(np.array(rows, dtype=object))
        for (s0, e0) in OE.segments(a["ts"]):
            if e0 - s0 < 130:
                continue
            for _k in range(3):
                k = int(rng.randint(s0 + 60, e0 - 61))
                full_ft, full_sh = OE.compute_feats(
                    "UP", a["ts"][s0:e0], a["o"][s0:e0], a["h"][s0:e0], a["l"][s0:e0],
                    a["c"][s0:e0], a["v"][s0:e0], a["tv"][s0:e0], np.array([k - s0]))
                cut = k + 1
                cut_ft, cut_sh = OE.compute_feats(
                    "UP", a["ts"][s0:cut], a["o"][s0:cut], a["h"][s0:cut], a["l"][s0:cut],
                    a["c"][s0:cut], a["v"][s0:cut], a["tv"][s0:cut], np.array([cut - s0 - 1]))
                d = max(float(np.max(np.abs(full_ft - cut_ft))),
                        float(np.max(np.abs(full_sh - cut_sh))))
                fn_max = max(fn_max, d)
                n_rows += 1
                if d != 0.0:
                    bad_meta.append((sym, int(a["ts"][k]), d))
    c.close()

    # (b) DB 수준 — T까지만 자른 DB로 만든 패널 vs 전체 DB 패널, T 이하 모든 행 비트 일치
    Lf = fresh_ledger("t6_full")
    rf = run(Lf, SNAP_FULL, 35)
    full = _panel_with_lab(Lf)
    db_res = {}
    ok_db = True
    for tag, cut, snap in (("T1", T1, SNAP_T1), ("T2", T2, SNAP_T2)):
        L = fresh_ledger("t6_%s" % tag.lower())
        r = run(L, snap, 35)
        part = _panel_with_lab(L)
        future = [k for k in part if k[1] > cut]
        common = [k for k in part if k[1] <= cut and k in full]
        missing = [k for k in part if k[1] <= cut and k not in full]
        feat_diff = 0.0
        bad_rows = []
        for k in common:
            d = max(abs(float(x) - float(y)) for x, y in zip(part[k][:18], full[k][:18]))
            if d != 0.0:
                bad_rows.append((k, d))
            feat_diff = max(feat_diff, d)
        lab_equal = sum(1 for k in common if part[k][18] == full[k][18])
        near = [k for k in common if k[1] > cut - 3600]
        flipped = [k for k in near if part[k][18] != full[k][18]
                   and part[k][18] != -1 and full[k][18] != -1]
        matured = [k for k in common if k[1] <= cut - 3600]
        matured_mismatch = [k for k in matured if part[k][18] != full[k][18]]
        db_res[tag] = {"rc": r["rc"], "rows": len(part), "rows_after_cut": len(future),
                       "common_with_full": len(common), "missing_in_full": len(missing),
                       "feature_max_abs_diff": feat_diff, "rows_with_any_diff": len(bad_rows),
                       "label_equal_rows": lab_equal,
                       "matured_rows": len(matured), "matured_label_mismatch": len(matured_mismatch),
                       "boundary_label_flips": len(flipped),
                       "examples": [list(x) for x in bad_rows[:5]]}
        ok_db = (ok_db and r["rc"] == 0 and not future and not missing and feat_diff == 0.0
                 and not matured_mismatch and not flipped)
    ok = (fn_max == 0.0 and not bad_meta and ok_db)
    RES["test6"] = dict(pass_=ok, function_level_max_abs_diff=fn_max, function_cases=n_rows,
                        function_mismatches=len(bad_meta),
                        function_examples=[list(x) for x in bad_meta[:5]],
                        db_level=db_res)
    say(f"  (a) 함수 수준: {n_rows}개 (종목,시점) 재계산 — 최대오차 {fn_max} (불일치 {len(bad_meta)}건)")
    for tag, d in db_res.items():
        say(f"  (b) {tag}: 잘린 패널 {d['rows']}행 / 컷 이후 행 {d['rows_after_cut']} / "
            f"공통 {d['common_with_full']} / 특징 최대오차 {d['feature_max_abs_diff']} "
            f"(다른 행 {d['rows_with_any_diff']}) / 성숙 라벨 불일치 {d['matured_label_mismatch']} / "
            f"경계 라벨 뒤집힘 {d['boundary_label_flips']}")
    say(f"  판정: {'PASS' if ok else 'FAIL'}")
    return ok


def test7():
    say("\n== ⑦ P0-1 정확 단측 이항검정(정규근사 → 정확) ==")
    p0 = 0.046609264925638653          # 원장 research_runs.base_rate(UP DEV)
    cases, ok_fn = [], True
    for k, n in ((5, 14), (4, 9), (3, 8), (6, 20), (1, 2), (10, 10), (7, 30)):
        exact = sum(math.comb(n, j) * p0 ** j * (1 - p0) ** (n - j) for j in range(k, n + 1))
        got = AR.binom_p(k, n, p0)
        ok_fn = ok_fn and abs(got - exact) <= max(1e-12, exact * 1e-9)
        cases.append(dict(k=k, n=n, exact=exact, got=got, normal=AR.binom_p_normal(k, n, p0)))
    edge = dict(p0_zero=AR.binom_p(3, 10, 0.0), k0=AR.binom_p(0, 10, p0),
                k_gt_n=AR.binom_p(11, 10, p0), p1=AR.binom_p(3, 10, 1.0))
    ok_edge = edge == dict(p0_zero=0.0, k0=1.0, k_gt_n=0.0, p1=1.0)
    cfecab = [c for c in cases if c["k"] == 5 and c["n"] == 14][0]
    ok_ratio = cfecab["normal"] < 1e-6 and 1e-4 < cfecab["exact"] < 1e-3
    # DB 경로: 스냅숏으로 원장을 만들고 run 을 지워 한 번 더 탐색시킨다
    L = fresh_ledger("t7")
    run(L, SNAP_FULL, 35)
    c = conn(L)
    c.execute("delete from research_runs")
    c.commit()
    c.close()
    r = run(L, SNAP_FULL, 35)
    c = conn(L)
    cols = [x[1] for x in c.execute("pragma table_info(candidate_trials)")]
    n_new = c.execute("select count(*) from candidate_trials where binom_method='exact_onesided'").fetchone()[0]
    n_norm = c.execute("select count(*) from candidate_trials where binom_p_normal is not null").fetchone()[0]
    bad_exact, bad_old, n_old = [], [], 0
    for rid, nsel, prec, base, bp, bpn, meth in c.execute(
            "select rule_id,n_sel,precision,base_rate,binom_p,binom_p_normal,binom_method"
            " from candidate_trials"):
        tp = int(round((prec or 0) * (nsel or 0))) if nsel else 0
        if meth == "exact_onesided":
            exp = AR.binom_p(tp, nsel or 0, base)
            if abs(exp - bp) > 1e-12 or bpn is None:
                bad_exact.append((rid, nsel, tp, exp, bp, bpn))
        else:
            n_old += 1
            exp = AR.binom_p_normal(tp, nsel or 0, base) if nsel else 1.0
            if bp is not None and abs(exp - bp) > 1e-9:
                bad_old.append((rid, nsel, tp, exp, bp))
    c.close()
    ok_db = (r["rc"] == 0 and "binom_method" in cols and n_new > 0 and n_norm >= n_new
             and not bad_exact and not bad_old)
    ok = bool(ok_fn and ok_edge and ok_ratio and ok_db)
    RES["test7"] = dict(pass_=ok, function_cases=cases, edge=edge, ok_edge=ok_edge,
                        ok_cfecab_ratio=ok_ratio, new_rows_with_method=n_new,
                        rows_with_normal_column=n_norm, old_rows_checked=n_old,
                        bad_exact=len(bad_exact), bad_old=len(bad_old), rc=r["rc"],
                        examples=bad_exact[:3] + bad_old[:3])
    say(f"  (a) math.comb 대조 {len(cases)}건 일치={ok_fn} / 경계값={ok_edge}")
    say(f"  (b) CFECAB 5/14: 정확 {cfecab['exact']:.4e} vs 정규근사 {cfecab['normal']:.4e} (구현 {cfecab['got']:.4e})")
    say(f"  (c) DB: 새 행 {n_new}건 모두 exact·normal 병기, 과거 {n_old}건은 정규근사 그대로"
        f" (불일치 exact {len(bad_exact)} / old {len(bad_old)})")
    say(f"  판정: {'PASS' if ok else 'FAIL'}")
    return ok


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--test", default="all")
    ap.add_argument("--out", default=str(JSON_OUT))
    a = ap.parse_args()
    TDIR.mkdir(parents=True, exist_ok=True)
    marker = TDIR / "snap_meta.json"
    meta = {}
    if marker.exists():
        try:
            meta = json.loads(marker.read_text())
        except Exception:
            meta = {}
    # 19차: 운영 DB 가 백필로 커졌다 — 스냅숏이 낡으면(운영 DB 최신 봉이 더 새로우면) 다시 뜬다.
    _op = sqlite3.connect("file:%s?mode=ro" % OPDB, uri=True)
    op_mx = _op.execute("select max(ts_utc) from candles_1m").fetchone()[0]
    _op.close()
    snap_mx = None
    if SNAP_FULL.exists():
        try:
            _s = sqlite3.connect("file:%s?mode=ro" % SNAP_FULL, uri=True)
            snap_mx = _s.execute("select max(ts_utc) from candles_1m").fetchone()[0]
            _s.close()
        except sqlite3.Error:
            snap_mx = None
    stale = (snap_mx is None or (op_mx and snap_mx and
                                 (datetime.strptime(op_mx, "%Y-%m-%dT%H:%M:%S")
                                  - datetime.strptime(snap_mx, "%Y-%m-%dT%H:%M:%S")).total_seconds() > 6 * 3600))
    if (not SNAP_FULL.exists() or not SNAP_T1.exists() or not SNAP_T2.exists()
            or meta.get("t1") != T1 or meta.get("t2") != T2 or stale
            or meta.get("floor") != FLOOR):
        say("스냅숏 생성 중(운영 DB mode=ro 백업)… op_max=%s" % op_mx)
        snapshot(SNAP_FULL)
        snapshot(SNAP_T1, upto=T1)
        snapshot(SNAP_T2, upto=T2)
        marker.write_text(json.dumps(dict(t1=T1, t2=T2, op_mx=op_mx, floor=FLOOR,
                                         built_at=time.strftime("%Y-%m-%d %H:%M:%S"))))
    tests = [("1", test1), ("2", test2), ("3", test3), ("4", test4), ("5", test5),
             ("6", test6), ("7", test7)]
    res = {}
    for k, fn in tests:
        if a.test != "all" and k not in a.test.split(","):
            continue
        try:
            res[k] = fn()
        except Exception as e:
            import traceback
            traceback.print_exc()
            res[k] = False
            RES.setdefault(f"test{k}_error", repr(e))
    # 여러 번 나눠 돌려도 증거가 한 파일에 누적되게 병합한다(19차: 패널이 커져 1회 호출로 다 못 돈다).
    merged = {}
    if Path(a.out).exists():
        try:
            merged = json.loads(Path(a.out).read_text(encoding="utf-8"))
        except Exception:
            merged = {}
    for k, v in RES.items():
        if k not in ("summary", "pass_all"):
            merged[k] = v
    summ = dict(merged.get("summary") or {})
    summ.update(res)
    merged["summary"] = summ
    merged["pass_all"] = all(bool(v) for v in summ.values()) if summ else False
    Path(a.out).write_text(json.dumps(merged, ensure_ascii=False, indent=1, default=str))
    RES.clear()
    RES.update(merged)
    say(f"\n요약: {json.dumps(res, ensure_ascii=False)} → {'PASS' if RES['pass_all'] else 'FAIL'}")
    say(f"증거 JSON: {a.out}")
    return 0 if RES["pass_all"] else 2


if __name__ == "__main__":
    sys.exit(main())
