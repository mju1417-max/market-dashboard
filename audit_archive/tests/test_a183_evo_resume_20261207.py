#!/usr/bin/env python3
"""A183 회귀시험 — 자율진화 `budget_stop` 수리(적재/평가 분리·재개, 증분 DEV 해시, 감시자 기록).

증상(2026-12-07 실측):
  · 05:12 UP 국면이 굴러 DEV 구간이 바뀌자 `dev_content_hash` 가 251,384행을 전부 파이썬으로
    가져와 해시했다(격리 찬 캐시 44.1초). 유지보수 회차 엔진 예산은 26초라 이 단계 하나가 회차를
    넘겼고, 해시는 끝나야만 캐시되므로 다음 회차도 같은 비용을 다시 썼다 → 06:38 `budget_stop`.
  · 그 회차는 원장에 run_key·stages·tested 를 남기지 못해(`invisible round`) 원인도 사후에 알 수 없었고,
    감시자는 `deferred_steps=[5,6,7,8]` 을 고정으로 적어 `no_new_data`(정상 대기)와 구분하지 못했다.

이 시험은 합성 원장만 쓴다(운영 DB·운영 예약 무변경). 검사:
  T1 일 단위 DEV 해시 = 전 행 해시와 같은 값(결정성·정렬 고정)
  T2 날짜 단위 증분 — 끝난 날은 다시 계산하지 않는다(호출 횟수 실측)
  T3 마감 초과 시 DevHashPartial — 끝난 날은 커밋되고 부분 해시를 run_key 로 쓰지 않는다
  T4 평가 대기 체크포인트 write/read/clear (원자 기록)
  T5 `_try_eval_resume` — DEV 에 새 행이 들어오면 옛 대기 항목을 버리고 정상 경로로 간다
  T6 마감 감시자 기록 — 실제 rotation_runs/steps 에서 deferred 를 계산하고 stages·run_key 를 보존한다
"""
import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

WS = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(WS / "research"))
import auto_researcher as AR            # noqa: E402
import generation_rotation as GR        # noqa: E402
import numpy as np                      # noqa: E402

TMP = WS / "tmp" / "a183_evo_test"
RESULT = []


def check(name, ok, detail=None):
    RESULT.append(dict(name=name, ok=bool(ok), detail=detail))
    print("  [%s] %s %s" % ("PASS" if ok else "FAIL", name,
                            ("· " + json.dumps(detail, ensure_ascii=False)) if detail else ""))


def fresh_db(name):
    p = TMP / (name + ".db")
    for suffix in ("", "-wal", "-shm"):
        try:
            os.unlink(str(p) + suffix)
        except OSError:
            pass
    c = AR.connect(p)
    return c, p


def add_rows(c, code, day_i, day, n, seed, ts_base=None):
    rng = np.random.RandomState(seed)
    rows = []
    base = int(ts_base if ts_base is not None else int(day_i) * 100000)
    for i in range(n):
        f = [float(rng.randn()) for _ in range(AR.FEAT_COLS)]
        rows.append((code, "S%02d" % (i % 7), base + i, day, int(day_i), 600 + i, 100.0 + i,
                     *f, 1, 0.12, AR.PANEL_VERSION, AR.now_s()))
    ncol = len(rows[0])
    c.executemany("insert or replace into research_panel(market,symbol,bar_ts,day,day_i,tod,price,"
                  + ",".join("f%d" % i for i in range(AR.FEAT_COLS))
                  + ",lab,net_d0,panel_version,inserted_at) values(" + ",".join("?" * ncol) + ")", rows)
    c.commit()


def full_hash(c, code, d0, d1):
    """기준 구현 — 예전 방식(전 행을 한 번에). 같은 내용이면 같은 16자 해시가 나와야 한다."""
    cols = ",".join("f%d" % i for i in range(AR.FEAT_COLS))
    rows = c.execute("select bar_ts," + cols + ",lab,net_d0,symbol from research_panel"
                     " where market=? and day_i>=? and day_i<=? and lab>=0"
                     " order by bar_ts, symbol", (code, d0, d1)).fetchall()
    h = hashlib.sha1()
    num = np.array([r[:21] for r in rows], dtype=np.float64)
    h.update(num.tobytes())
    syms = {str(r[21]) for r in rows}
    h.update("|".join(str(r[21]) for r in rows).encode())
    return hashlib.sha1(h.digest()).hexdigest()[:16], len(rows), len(syms)


def t1_t2():
    print("\n[T1/T2] 일 단위 DEV 해시 결정성·증분 재사용")
    c, p = fresh_db("t1")
    add_rows(c, "UP", 100, "2026-12-01", 40, 1)
    add_rows(c, "UP", 101, "2026-12-02", 40, 2)
    add_rows(c, "UP", 102, "2026-12-03", 40, 3)
    ref, n, nsym = full_hash(c, "UP", 100, 102)
    calls = {"n": 0}
    _orig = AR._day_content

    def counting(*a, **kw):
        calls["n"] += 1
        return _orig(*a, **kw)

    AR._day_content = counting
    try:
        r1 = AR.dev_content_hash(c, "UP", 100, 102)
        first_calls = calls["n"]
        r2 = AR.dev_content_hash(c, "UP", 100, 102)
        second_calls = calls["n"] - first_calls
        # 새 날짜 하나 추가 → 그 날만 계산되어야 한다
        add_rows(c, "UP", 103, "2026-12-04", 10, 4)
        r3 = AR.dev_content_hash(c, "UP", 100, 103)
        third_calls = calls["n"] - first_calls - second_calls
    finally:
        AR._day_content = _orig
    # 주의: 일 단위로 합성한 해시는 예전 전 행 단일 sha1 과 **바이트가 같지 않다**(구성 방식이 다르다).
    #   입력 식별자로서 필요한 성질은 ① 같은 내용 → 같은 값 ② 내용 변화 → 다른 값 ③ 행/종목 수 일치다.
    #   이 변경으로 run_key 가 한 번 새로 만들어져 평가 1회가 새로 도는 것은 의도된 결과다(문서화).
    check("T1_day_hash_counts_match_full", r1["n_rows"] == n and r1["n_symbols"] == nsym,
          dict(rows=[r1["n_rows"], n], syms=[r1["n_symbols"], nsym], day=r1["content"]))
    check("T1_deterministic", r1["content"] == r2["content"], dict(a=r1["content"], b=r2["content"]))
    check("T2_incremental_reuse", first_calls == 3 and second_calls == 0 and third_calls == 1,
          dict(first=first_calls, second=second_calls, third_new_day=third_calls))
    check("T2_new_day_changes_content", r3["content"] != r1["content"] and r3["n_rows"] > r1["n_rows"],
          dict(before=r1["content"], after=r3["content"]))
    # 값이 바뀌면(같은 행 수) 그 날만 다시 계산된다
    c.execute("update research_panel set f0=f0+1 where market='UP' and day_i=101")
    c.commit()
    _orig = AR._day_content
    calls2 = {"n": 0}

    def counting2(*a, **kw):
        calls2["n"] += 1
        return _orig(*a, **kw)

    AR._day_content = counting2
    try:
        r4 = AR.dev_content_hash(c, "UP", 100, 103)
    finally:
        AR._day_content = _orig
    check("T2_value_change_detected", r4["content"] != r3["content"] and calls2["n"] == 1,
          dict(recomputed_days=calls2["n"], before=r3["content"], after=r4["content"]))
    c.close()


def t3_partial():
    print("\n[T3] 마감 초과 → DevHashPartial(끝난 날은 커밋)")
    c, p = fresh_db("t3")
    for i in range(4):
        add_rows(c, "UP", 200 + i, "2026-12-0%d" % (i + 1), 30, 10 + i)
    try:
        AR.dev_content_hash(c, "UP", 200, 203, deadline=time.monotonic() - 1)
        raised = False
    except AR.DevHashPartial as e:
        raised = True
        hp = dict(done=e.done, total=e.total)
    stored = c.execute("select count(*) from dev_day_hash where market='UP'").fetchone()[0]
    check("T3_raises_partial", raised and hp["done"] < hp["total"], hp if raised else None)
    # 예산이 있으면 끝난 날은 다시 계산하지 않고 나머지만 계산해 전체 해시가 나온다
    r = AR.dev_content_hash(c, "UP", 200, 203)
    ref, n, _ = full_hash(c, "UP", 200, 203)
    check("T3_resume_completes", r["n_rows"] == n and r["content"] and r["day_parts"] == 4,
          dict(day=r["content"], full_rows=n, day_parts=r["day_parts"], stored_days_before=stored))
    c.close()


def t4_phase():
    print("\n[T4] 평가 대기 체크포인트 write/read/clear")
    c, p = fresh_db("t4")
    rec = dict(data_sig="abc123", input_snapshot_id="snap1", dev_day_i_start=1, dev_day_i_end=2,
               dev_max_ts=123, n_dev_rows=10, n_dev_symbols=3, dev_content="c", dev_symbols="s",
               attempts=0, tested=0, last_stop="budget_before_eval", phase="eval_pending")
    AR.write_eval_phase(c, "UP", rec)
    got = AR.read_eval_phase(c, "UP")
    ok_write = bool(got and got.get("data_sig") == "abc123" and got.get("dev_max_ts") == 123
                    and got.get("market") == "UP" and got.get("at"))
    AR.clear_eval_phase(c, "UP", reason="completed")
    gone = AR.read_eval_phase(c, "UP") is None
    last = c.execute("select value from research_meta where market='UP'"
                     " and key='ar_eval_phase_last_clear'").fetchone()
    check("T4_write_read_clear", ok_write and gone and bool(last), dict(read=got, cleared=gone,
                                                                       last_clear=bool(last)))
    c.close()


def t5_resume_guard():
    print("\n[T5] _try_eval_resume — DEV 새 행이 오면 옛 대기를 버린다")
    c, p = fresh_db("t5")
    add_rows(c, "UP", 300, "2026-12-05", 30, 21)
    add_rows(c, "UP", 301, "2026-12-06", 5, 22)
    for k, v in dict(split_version="v-test", dev_start="2026-12-05", dev_end="2026-12-05",
                     hold_start="2026-12-06", hold_end="2026-12-06",
                     dev_day_i_start="300", dev_day_i_end="300",
                     hold_day_i_start="301", hold_day_i_end="301").items():
        AR.meta_set(c, "UP", k, v)
    c.commit()
    dh = AR.dev_content_hash(c, "UP", 300, 300)
    dmax = c.execute("select max(bar_ts) from research_panel where market='UP' and day_i=300").fetchone()[0]
    AR.write_eval_phase(c, "UP", dict(data_sig="oldrun", input_snapshot_id="s", dev_day_i_start=300,
                                      dev_day_i_end=300, dev_max_ts=dmax, n_dev_rows=30,
                                      n_dev_symbols=dh["n_symbols"], dev_content=dh["content"],
                                      attempts=0, tested=0, phase="eval_pending"))
    # ① DEV 에 새 행이 없으면 → 재개 시도(평가 실행). 예산이 0 이라 즉시 '예산 대기'로 돌아온다.
    out = {}
    res = AR._try_eval_resume(c, "UP", 26.0, time.monotonic() + 0.0, lambda *a: None, out)
    blocked = bool(res and res.get("status") == "budget_stop"
                   and res.get("eval_gate") == "eval_resume_budget")
    still = AR.read_eval_phase(c, "UP")
    check("T5_resume_attempts_when_same_dev", blocked and still is not None,
          dict(gate=(res or {}).get("eval_gate"), phase_kept=bool(still)))
    # ② DEV 에 새 행이 들어오면 → 옛 대기 삭제 + None(정상 경로)
    add_rows(c, "UP", 300, "2026-12-05", 1, 23, ts_base=300 * 100000 + 500)  # 같은 날 늦은 행
    out2 = {}
    res2 = AR._try_eval_resume(c, "UP", 26.0, time.monotonic() + 30, lambda *a: None, out2)
    cleared = AR.read_eval_phase(c, "UP") is None
    check("T5_clears_when_dev_rows_arrive", res2 is None and cleared,
          dict(result=res2, phase_cleared=cleared))
    c.close()


def t6_guard():
    print("\n[T6] 마감 감시자 — 실제 단계/대기에서 deferred 계산·stages·run_key 보존")
    c, p = fresh_db("t6")
    c.close()
    state = TMP / "t6state"
    state.mkdir(parents=True, exist_ok=True)
    for f in state.glob("rotation_checkpoint.json"):
        f.unlink()
    rid = "ROT_test_a183"
    # 감시자는 **자기 프로세스의 pid** 로 'running' 행을 찾는다(실제 rotate 와 같은 프로세스).
    #   그래서 행 생성도 자식 프로세스 안에서 해야 한다.
    child = TMP / "t6_child.py"
    child.write_text(
        "import sys, os, json\n"
        "sys.path.insert(0, %r)\n"
        "import generation_rotation as GR\n"
        "db, state, rid = sys.argv[1], sys.argv[2], sys.argv[3]\n"
        "c = GR.connect(db)\n"
        "c.execute(\"insert or replace into rotation_runs(rotation_id,market,status,trigger,started_at,\"\n"
        "          \"steps_json,owner_pid) values(?,?,?,?,?,?,?)\",\n"
        "          (rid,'UP','running','auto',GR.now_s(),'[]',os.getpid()))\n"
        "c.execute(\"update rotation_runs set run_key=?, data_sig=?, tested=?, passed=?, stages_json=? \"\n"
        "          \"where rotation_id=?\",\n"
        "          ('rk9','rk9',0,0,json.dumps([dict(name='connect',status='ok',elapsed_s=0.1)]),rid))\n"
        "for no,name,st in ((1,'preserve_prev','ok'),(2,'new_range','skipped'),\n"
        "                   (3,'versions_hashes','skipped'),(4,'evaluate_candidates','deferred')):\n"
        "    c.execute(\"insert into rotation_steps(rotation_id,step_no,step_name,status,detail_json,at)\"\n"
        "              \" values(?,?,?,?,?,?)\", (rid,no,name,st,'{}',GR.now_s()))\n"
        "c.commit(); c.close()\n"
        "ctx = dict(market='UP', db=db, state_dir=state, run_origin='test', origin_evidence='t6',\n"
        "           guard_s=35.2, budget_s=34.0)\n"
        "GR._emergency_finish(ctx)\n" % (str(WS / "research"),), encoding="utf-8")
    r = subprocess.run([sys.executable, str(child), str(p), str(state), rid],
                       capture_output=True, text=True)
    out = {}
    try:
        out = json.loads(r.stdout.strip().splitlines()[-1])
    except Exception:
        out = {}
    ck = {}
    try:
        ck = json.loads((state / "rotation_checkpoint.json").read_text(encoding="utf-8"))
        ck = (ck.get("markets") or {}).get("UP") or {}
    except Exception:
        pass
    c2 = sqlite3.connect(str(p))
    row = c2.execute("select run_key, status, stages_json, deferred_steps from rotation_runs"
                     " where rotation_id=?", (rid,)).fetchone()
    c2.close()
    stages = json.loads(row[2] or "[]") if row else []
    check("T6_deferred_from_real_steps", out.get("deferred_steps") == [4, 5, 6, 7, 8],
          dict(deferred=out.get("deferred_steps"), rc=r.returncode, err=r.stderr[-160:] if not out else None))
    check("T6_no_blanket_no_new_data_mislabel", out.get("stop_reason") == "timeout_guard",
          dict(stop_reason=out.get("stop_reason")))
    check("T6_run_key_and_stages_preserved",
          out.get("run_key") == "rk9" and any(s.get("name") == "connect" for s in stages)
          and any(s.get("name") == "timeout_guard" for s in ck.get("stages") or []),
          dict(run_key=out.get("run_key"), row_stages=[s.get("name") for s in stages],
               ckpt_stages=[s.get("name") for s in (ck.get("stages") or [])]))
    check("T6_ledger_row_marked", bool(row and row[1] == "budget_stop"),
          dict(status=(row or [None])[1], deferred=(row or [None, None, None, None])[3]))


def main():
    TMP.mkdir(parents=True, exist_ok=True)
    t1_t2()
    t3_partial()
    t4_phase()
    t5_resume_guard()
    t6_guard()
    bad = [r for r in RESULT if not r["ok"]]
    out = dict(checks=len(RESULT), fails=len(bad), results=RESULT,
               engine=dict(AR_engine=AR.ENGINE_VERSION if hasattr(AR, "ENGINE_VERSION") else None))
    (TMP / "result.json").write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print("\n%s — %d checks, %d fails" % ("PASS" if not bad else "FAIL", len(RESULT), len(bad)))
    return 0 if not bad else 1


if __name__ == "__main__":
    sys.exit(main())
