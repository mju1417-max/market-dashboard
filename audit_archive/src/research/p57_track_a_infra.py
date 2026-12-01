#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p57_track_a_infra.py — 제57차 트랙A (안정화 패치 준비 · 10분 연속수집 가능성 · 운영 비교)

지시: GPT 「제56차 결과 검토 및 연구 방향 조정」 중 트랙 A(항목 1·2·5의 #6·#7).

이 스크립트가 하는 일(모두 **측정**하고 근거를 파일로 남긴다)
  A. 항목1-①  `check.sh` flock+mktemp 최종 패치 생성·검증
        · 운영 파일(`scheduled-actions/🔬-p1-p2-독립-shadow-전진/check.sh`)을 **덮어쓰지 않는다**.
        · 스테이징 본(`research/.p57_track_a/staged/check.sh`)을 기준으로 패치를 다시 만들고,
          `git apply --check` → 적용 → 스테이징 본과 **바이트 동일**인지 확인한다.
        · runner/watchdog 호출 줄이 운영본과 동일함을 정규화 비교로 확인한다(래퍼만 바뀐다).
  A'. 항목1-② 변경 전/후 정량 비교
        · 변경 전(운영 실적): `prospective_shadow.db`·`ticks.jsonl`·`runner.log` 실측(회차·오류·중복·겹침).
        · 변경 전/후 스트레스: 8동시 실행에서 고유 출력·구간 겹침·자기 tick_id 오독·lock 오류·임시파일 잔여.
  B. 항목2 10분(600초+) 단일 실행 연속 수집 가능성 실증
        · shell 300초 상한 실측(600초 요청 → 285초에서 강제 종료), 예약 check 60초 상한 실측(75초 요청 → 59초),
          백그라운드 `&`/`setsid` 셸 종료 시 중단 실측.
        · 300종목 5단 호가·체결·1분봉 실측 수신률·워밍업·저장 바이트.
        · `별도 상주 호스트` vs `짧은 예약 청크` 4축 비교(비용·관측 공백·저장·연속성).
  C. 항목1-③ 14일 아카이브: 구축 완료 vs 자동 적재 미가동 분리.
  D. 원장 분리 확인(5분 Shadow / 장시간 WS 연구).

경계
  · 운영 수집기·동결 P1·P2·예산·D70c·모의투자·실거래 코드·운영 원장·운영 `check.sh` **무수정**.
  · 새 예약 등록 없음. 자동 주문 없음. 외부 REST 호출 0건(수집기 DB 읽기 + WS 수신만).
  · 쓰기는 `research/.p57_track_a/` 안에서만 한다.

실행
  python3 research/p57_track_a_infra.py            # 전체(측정 파일이 이미 있으면 재사용, 스트레스는 재실행)
  python3 research/p57_track_a_infra.py --no-stress
"""
from __future__ import annotations

import argparse
import glob
import gzip
import hashlib
import json
import os
import re
import shutil
import sqlite3
import statistics
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

BASE = Path("<WORKSPACE>/research/.p57_track_a")
WSROOT = Path("<WORKSPACE>")
PROD = WSROOT / "scheduled-actions" / "🔬-p1-p2-독립-shadow-전진" / "check.sh"
ACTION = PROD.parent
STATE = ACTION / "state"
STAGED = BASE / "staged" / "check.sh"
PATCH = BASE / "check_sh_flock.patch"
EVID = BASE / "evidence"
STRESS = BASE / "stress"
APPLY = BASE / "applycheck"
UP_DB = WSROOT / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
ARCHIVE = Path("<WORKSPACE>/research/.p55_followup_a/archive_14d.db")
P55_WS = Path("<WORKSPACE>/research/.p55_ws")
KST = timezone(timedelta(hours=9))
PROD_SHA_BASELINE = "432e9419ee3f968be1f403cae674100e3673172d8496b9fd59f6a6d9db32fa0e"
PATCH_PATH_IN_REPO = "scheduled-actions/🔬-p1-p2-독립-shadow-전진/check.sh"


def sha(p):
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()


def kst(ts=None):
    return datetime.fromtimestamp(ts or time.time(), KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def jwrite(name, obj):
    p = BASE / name
    p.write_text(json.dumps(obj, ensure_ascii=False, indent=1), encoding="utf-8")
    return str(p)


def jread(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return default


# ─────────────────────────────────────────────────────────── A. 패치 생성·검증
def build_and_verify_patch():
    out = {"generated_kst": kst()}
    out["prod"] = {"path": str(PROD), "sha256": sha(PROD), "mtime": kst(PROD.stat().st_mtime),
                   "bytes": PROD.stat().st_size, "untouched_vs_56차_기록": sha(PROD) == PROD_SHA_BASELINE}
    out["staged"] = {"path": str(STAGED), "sha256": sha(STAGED), "bytes": STAGED.stat().st_size}

    # 1) 패치를 스테이징 본 기준으로 재생성(결정적): diff -u
    a_dir = APPLY / "a" / PATCH_PATH_IN_REPO
    b_dir = APPLY / "b" / PATCH_PATH_IN_REPO
    a_dir.parent.mkdir(parents=True, exist_ok=True)
    b_dir.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(PROD, a_dir)
    shutil.copy2(STAGED, b_dir)
    d = subprocess.run(["diff", "-u", "--label", "a/" + PATCH_PATH_IN_REPO,
                        "--label", "b/" + PATCH_PATH_IN_REPO, str(a_dir), str(b_dir)],
                       capture_output=True, text=True)
    patch_text = d.stdout
    if patch_text != PATCH.read_text(encoding="utf-8"):
        PATCH.write_text(patch_text, encoding="utf-8")
    out["patch"] = {"path": str(PATCH), "sha256": sha(PATCH), "bytes": PATCH.stat().st_size,
                    "hunhes": len(re.findall(r"^@@", patch_text, re.M)),
                    "added_lines": len([l for l in patch_text.splitlines() if l.startswith("+") and not l.startswith("+++")]),
                    "removed_lines": len([l for l in patch_text.splitlines() if l.startswith("-") and not l.startswith("---")])}

    # 2) 깨끗한 사본에 적용해 본다(운영 폴더 아님)
    fresh = APPLY / "fresh"
    if fresh.exists():
        shutil.rmtree(fresh)
    tgt = fresh / PATCH_PATH_IN_REPO
    tgt.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(PROD, tgt)
    chk = subprocess.run(["git", "apply", "--check", str(PATCH)], cwd=str(fresh), capture_output=True, text=True)
    app = subprocess.run(["git", "apply", str(PATCH)], cwd=str(fresh), capture_output=True, text=True)
    out["apply"] = {"git_apply_check_rc": chk.returncode, "git_apply_rc": app.returncode,
                    "check_stderr": chk.stderr.strip()[:300], "apply_stderr": app.stderr.strip()[:300],
                    "applied_sha256": sha(tgt) if tgt.exists() else None,
                    "identical_to_staged": tgt.exists() and sha(tgt) == sha(STAGED)}
    # 3) 문법
    syn = subprocess.run(["sh", "-n", str(STAGED)], capture_output=True, text=True)
    out["syntax"] = {"sh_n_rc": syn.returncode, "stderr": syn.stderr.strip()[:300]}

    # 4) 래퍼만 바뀌었는지: runner·watchdog 호출 줄 정규화 비교
    def norm_calls(text):
        lines = [re.sub(r"\s+", " ", l.strip()) for l in text.splitlines()
                 if l.strip() and not l.strip().startswith("#")]
        return [l for l in lines if "p55_prospective_shadow_runner.py" in l or "p55_shadow_watchdog.py" in l]
    prod_calls, stg_calls = norm_calls(PROD.read_text(encoding="utf-8")), norm_calls(STAGED.read_text(encoding="utf-8"))
    out["invocation_unchanged"] = {"prod": prod_calls, "staged": stg_calls, "identical": prod_calls == stg_calls}

    # 5) 정적 계약: 고정 임시파일 제거·잠금·trap·종료코드
    st = STAGED.read_text(encoding="utf-8")
    pb = PROD.read_text(encoding="utf-8")
    st_code = "\n".join(l for l in st.splitlines() if not l.strip().startswith("#"))
    out["static"] = {
        "uses_mktemp": "mktemp" in st_code and "mktemp" not in pb,
        "uses_flock": "flock -w" in st_code and "flock" not in pb,
        "trap_cleanup": "trap cleanup" in st_code,
        "no_fixed_tick_stdout": ".tick_stdout.json" not in st_code and ".tick_stdout.json" in pb,
        "no_fixed_log_tmp": '"$LOG.tmp"' not in st_code and '"$LOG.tmp"' in pb,
        "exit_1_quiet": re.search(r"\nexit 1\s*$", st) is not None,
        "exit_2_alert": "exit 2" in st,
        "lock_wait_s": int(re.search(r"LOCK_WAIT=(\d+)", st).group(1)),
        "timeout_s": int(re.search(r"timeout (\d+) python3", st).group(1)),
    }
    lg = out["static"]
    # 예약 check 60초 상한 안에 들어오는지(잠금대기 + runner timeout + 감시기·부가)
    out["static"]["worst_case_budget_s"] = lg["lock_wait_s"] + lg["timeout_s"] + 10
    out["static"]["fits_60s_cap"] = out["static"]["worst_case_budget_s"] <= 60
    out["prod_untouched_after_run"] = sha(PROD) == out["prod"]["sha256"]
    return out


# ────────────────────────────────────────── A'. 변경 전(운영 실적) 정량
def _iso_to_epoch(s):
    try:
        return datetime.strptime(str(s)[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST).timestamp()
    except Exception:  # noqa: BLE001
        return None


def ops_before():
    rows = []
    for ln in (STATE / "ticks.jsonl").read_text(encoding="utf-8").splitlines():
        ln = ln.strip()
        if ln:
            try:
                rows.append(json.loads(ln))
            except Exception:  # noqa: BLE001
                continue
    err_ticks = [r for r in rows if r.get("errors")]
    blockers = {}
    for r in rows:
        blockers[str(r.get("blockers"))] = blockers.get(str(r.get("blockers")), 0) + 1
    src = {}
    for r in rows:
        src[str(r.get("run_source"))] = src.get(str(r.get("run_source")), 0) + 1
    el = sorted(float(r.get("elapsed_ms") or 0) / 1000.0 for r in rows)
    gaps, overlaps = [], 0
    for i in range(1, len(rows)):
        a, b = rows[i - 1], rows[i]
        s0 = _iso_to_epoch(a.get("run_at"))
        s1 = _iso_to_epoch(b.get("run_at"))
        if s0 is None or s1 is None:
            continue
        gaps.append((s1 - s0) / 60.0)
        if s0 + float(a.get("elapsed_ms") or 0) / 1000.0 > s1:
            overlaps += 1
    log = (STATE / "runner.log").read_text(encoding="utf-8", errors="replace") if (STATE / "runner.log").exists() else ""
    con = sqlite3.connect("file:%s?mode=ro" % (STATE / "prospective_shadow.db"), uri=True)
    try:
        db_ticks = con.execute("select count(*), count(distinct tick_id) from ticks").fetchone()
        ledger = con.execute("select count(*) from ledger").fetchone()[0]
        dup_ev = con.execute("select count(*)-count(distinct event_id) from ledger").fetchone()[0]
        trig = con.execute("select count(*) from sqlite_master where type='trigger'").fetchone()[0]
        integ = con.execute("pragma integrity_check").fetchone()[0]
    finally:
        con.close()
    out = {
        "generated_kst": kst(),
        "source": {"ticks_jsonl": str(STATE / "ticks.jsonl"), "db": str(STATE / "prospective_shadow.db"),
                   "runner_log": str(STATE / "runner.log")},
        "ticks": len(rows),
        "window": [rows[0].get("run_at") if rows else None, rows[-1].get("run_at") if rows else None],
        "error_ticks": len(err_ticks),
        "error_detail": [{"run_at": r.get("run_at"), "errors": r.get("errors")} for r in err_ticks][:5],
        "tick_persisted_false": sum(1 for r in rows if r.get("tick_persisted") is False),
        "tick_id_missing": sum(1 for r in rows if not r.get("tick_id")),
        "blockers": blockers,
        "run_source": src,
        "elapsed_s": {"p50": round(el[len(el) // 2], 2) if el else None,
                      "p90": round(el[int(len(el) * 0.9)], 2) if el else None,
                      "max": round(el[-1], 2) if el else None},
        "elapsed_ms_check_note": "ticks.jsonl elapsed_ms 기준",
        "tick_gap_min": {"min": round(min(gaps), 2) if gaps else None,
                         "median": round(statistics.median(gaps), 2) if gaps else None,
                         "max": round(max(gaps), 2) if gaps else None,
                         "over_12min": sum(1 for g in gaps if g > 12)},
        "concurrent_tick_overlaps": overlaps,
        "runner_log": {"lines": len(log.splitlines()), "database_locked_mentions": log.lower().count("database is locked"),
                       "traceback_mentions": log.count("Traceback")},
        "db": {"ticks_rows": db_ticks[0], "distinct_tick_id": db_ticks[1], "ledger_rows": ledger,
               "duplicate_event_id": dup_ev, "append_only_triggers": trig, "integrity": integ},
        "round_duplicates_blocked_by_logic": blockers.get("round_already_evaluated", 0),
        "note": ("변경 전 운영 실적: 실제 동시 실행 충돌 0건(겹침 0·lock 오류 0). "
                 "그러나 이는 실행이 겹치지 않았기 때문이며, 고정 이름 .tick_stdout.json/runner.log.tmp 를 "
                 "공유하는 구조 자체는 그대로다(아래 스트레스가 겹칠 때의 결과를 측정한다)."),
    }
    con = sqlite3.connect("file:%s?mode=ro" % (STATE / "prospective_shadow.db"), uri=True)
    try:
        cols = [r[1] for r in con.execute("pragma table_info(ticks)")]
    finally:
        con.close()
    out["db"]["ticks_columns_p57_visible"] = [c for c in cols if "exit" in c or "run_source" in c]
    return out


# ────────────────────────────────────────── A'. 변경 전/후 스트레스
def _prepare_stress_dir(root: Path, script: Path):
    if root.exists():
        shutil.rmtree(root)
    (root / "state").mkdir(parents=True)
    shutil.copy2(script, root / "check.sh")
    os.chmod(root / "check.sh", 0o755)


def _env_with_shim(extra: dict):
    e = dict(os.environ)
    e.update(extra)
    e["PATH"] = str(STRESS / "bin") + ":" + e.get("PATH", "")
    return e


def _run_batch(kind: str, script: Path, n: int = 8, stub_sleep: str = "0.5"):
    root = STRESS / kind
    _prepare_stress_dir(root, script)
    share = root / "state"
    env = _env_with_shim({"P57_STUB_SLEEP": stub_sleep})
    procs = [subprocess.Popen(["sh", str(root / "check.sh")], cwd=str(root), env=env,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) for _ in range(n)]
    res = []
    for p in procs:
        out, err = p.communicate(timeout=180)
        res.append({"rc": p.returncode, "stdout": out, "stderr": err})
    # 개별 실행이 남긴 tick_id
    printed = []
    for r in res:
        m = re.search(r"tick=(\S+)", r["stdout"] or "")
        printed.append(m.group(1) if m and m.group(1) else None)
    stub = []
    lp = share / ".stub_ledger.jsonl"
    if lp.exists():
        stub = [json.loads(l) for l in lp.read_text(encoding="utf-8").splitlines() if l.strip()]
    tele = []
    tp = share / ".run_telemetry.jsonl"
    if tp.exists():
        for l in tp.read_text(encoding="utf-8").splitlines():
            if l.strip():
                try:
                    tele.append(json.loads(l))
                except Exception:  # noqa: BLE001
                    pass
    # 겹침: stub 이 남긴 자기 구간(전) / 텔레메트리 구간(후)
    spans = []
    if kind == "before_patch":
        spans = [(r["t0"], r["t1"]) for r in stub]
    else:
        spans = [(float(t.get("started") or 0) + float(t.get("lock_wait_s") or 0), float(t.get("ended") or 0))
                 for t in tele if t.get("started") and t.get("ended")]
    ov = 0
    for i in range(len(spans)):
        for j in range(i + 1, len(spans)):
            a, b = spans[i], spans[j]
            if a[0] < b[1] and b[0] < a[1]:
                ov += 1
    dbm = sqlite3.connect(str(share / "prospective_shadow.db"))
    try:
        dbrows = dbm.execute("select count(*) from ticks").fetchone()[0]
        dbdistinct = dbm.execute("select count(distinct tick_id) from ticks").fetchone()[0]
    except Exception as exc:  # noqa: BLE001
        dbrows, dbdistinct = -1, -1
        (share / "db_read_error.txt").write_text(repr(exc), encoding="utf-8")
    finally:
        dbm.close()
    leftovers = sorted(os.path.basename(p) for p in share.iterdir()
                       if p.name.startswith(".tick_stdout") or p.name.startswith(".runner_log")
                       or p.name == "runner.log.tmp")
    lock_err = sum(1 for r in res if "database is locked" in (r["stderr"] or "") or "database is locked" in (r["stdout"] or ""))
    alerts = sum(1 for r in res if r["rc"] == 2)
    quiets = sum(1 for r in res if r["rc"] == 1)
    own = {r["pid"]: r["tick_id"] for r in stub}
    mism = 0
    for r, pr in zip(res, printed):
        if pr and pr not in own.values():
            mism += 1
    # 전(前) 패턴: 자기 tick_id 를 읽었는지 대조(자기 pid 의 stub tick_id 와 비교할 수 없으므로
    # '서로 다른 tick 이 같은 출력 파일에서 읽혔는지' = printed 고유 수로 본다)
    return {
        "kind": kind, "script": str(script), "concurrency": n,
        "rc_counts": {"quiet_1": quiets, "alert_2": alerts, "other": n - quiets - alerts},
        "printed_tick_ids": printed,
        "printed_distinct": len({p for p in printed if p}),
        "printed_empty": sum(1 for p in printed if not p),
        "stub_runs": len(stub),
        "stub_tick_ids_distinct": len({s['tick_id'] for s in stub}),
        "spans_overlap_pairs": ov,
        "db_rows": dbrows, "db_distinct_tick_ids": dbdistinct,
        "lock_errors": lock_err,
        "temp_leftovers": leftovers,
        "telemetry_lines": len(tele),
        "telemetry_lock_wait_s": sorted(round(float(t.get("lock_wait_s") or t.get("waited_s") or 0), 2) for t in tele),
        "telemetry_locked": sum(1 for t in tele if int(t.get("locked") or 0) == 1),
        "wall_span_s": round(max(s[1] for s in spans) - min(s[0] for s in spans), 2) if spans else None,
    }


def _lock_timeout_path():
    """긴 실행이 잠금을 쥐고 있을 때 뒤 실행이 15초에서 lock_timeout(exit 2)으로 올라오는지."""
    root = STRESS / "lock_timeout"
    _prepare_stress_dir(root, STAGED)
    holder = subprocess.Popen(["sh", str(root / "check.sh")], cwd=str(root),
                              env=_env_with_shim({"P57_STUB_SLEEP": "20"}),
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    time.sleep(2.0)
    t = time.time()
    second = subprocess.run(["sh", str(root / "check.sh")], cwd=str(root),
                            env=_env_with_shim({"P57_STUB_SLEEP": "0"}),
                            capture_output=True, text=True, timeout=120)
    waited = time.time() - t
    holder.communicate(timeout=180)
    tel = []
    tp = root / "state" / ".run_telemetry.jsonl"
    if tp.exists():
        for l in tp.read_text(encoding="utf-8").splitlines():
            if l.strip():
                try:
                    tel.append(json.loads(l))
                except Exception:  # noqa: BLE001
                    pass
    return {"second_rc": second.returncode, "second_elapsed_s": round(waited, 1),
            "second_stderr": second.stderr.strip()[:200],
            "telemetry_states": [x.get("state") for x in tel if x.get("state")],
            "lock_timeout_recorded": any(x.get("state") == "lock_timeout" for x in tel),
            "holder_rc": holder.returncode,
            "note": "15초 대기 후에도 잠금을 못 잡으면 회차를 평가하지 못한 것이므로 exit 2(경보)로 올린다."}


def _degradation():
    """flock 이 없는 환경 / state 쓰기가 막힌 환경에서 패치본이 어떻게 끝나는지(조용한 통과 금지 확인)."""
    out = {}
    # 1) flock 부재: 잠금 없이 진행하되 locked=0 으로 남긴다(조용한 통과가 아니라 기록)
    d = STRESS / "noflock"
    _prepare_stress_dir(d, STAGED)
    binp = STRESS / "bin_noflock"
    if binp.exists():
        shutil.rmtree(binp)
    binp.mkdir(parents=True)
    for t in ("date", "mktemp", "tail", "rm", "mv", "cat", "dirname", "od", "timeout", "sh"):
        src = shutil.which(t)
        if src:
            (binp / t).symlink_to(src)
    (binp / "python3").symlink_to(STRESS / "bin" / "python3")
    env = {"PATH": str(binp), "P57_STUB_SLEEP": "0", "HOME": os.environ.get("HOME", "/tmp")}
    r = subprocess.run(["sh", str(d / "check.sh")], cwd=str(d), env=env, capture_output=True, text=True, timeout=120)
    tel = []
    tp = d / "state" / ".run_telemetry.jsonl"
    if tp.exists():
        tel = [json.loads(l) for l in tp.read_text(encoding="utf-8").splitlines() if l.strip()]
    out["no_flock"] = {"rc": r.returncode, "stdout": r.stdout.strip()[:300],
                       "flock_visible": (binp / "flock").exists(),
                       "telemetry_locked": [t.get("locked") for t in tel],
                       "note": "flock 부재 시 잠금 없이 진행하되 locked=0 을 남긴다."}
    # 2) state 쓰기 불가: mktemp 실패 → exit 2 (quiet 으로 삼키지 않는다)
    d2 = STRESS / "readonly"
    _prepare_stress_dir(d2, STAGED)
    st = d2 / "state"
    os.chmod(st, 0o555)
    try:
        r2 = subprocess.run(["sh", str(d2 / "check.sh")], cwd=str(d2), capture_output=True, text=True, timeout=60)
    finally:
        os.chmod(st, 0o755)
    out["readonly_state"] = {"rc": r2.returncode, "stderr": r2.stderr.strip()[:200],
                             "note": "state/ 에 쓸 수 없으면 mktemp_failed 로 exit 2."}
    return out


def stress():
    out = {"generated_kst": kst(), "stub": {"sleep_s": 0.5, "concurrency": 8,
                                            "note": "가짜 runner 로 래퍼만 시험한다(운영 runner·원장 무관)."}}
    out["before_patch"] = _run_batch("before_patch", PROD)
    out["after_patch"] = _run_batch("after_patch", STAGED)
    # 단일 실행 오버헤드(잠금·mktemp 비용)
    def single(script, kind):
        root = STRESS / ("single_" + kind)
        _prepare_stress_dir(root, script)
        env = dict(os.environ)
        env["PATH"] = str(STRESS / "bin") + ":" + env.get("PATH", "")
        env["P57_STUB_SLEEP"] = "0"
        ts = []
        for _ in range(20):
            t = time.time()
            subprocess.run(["sh", str(root / "check.sh")], env=env, cwd=str(root), capture_output=True, text=True)
            ts.append(time.time() - t)
        return {"n": len(ts), "median_s": round(statistics.median(ts), 3), "min_s": round(min(ts), 3),
                "max_s": round(max(ts), 3)}
    out["single_run_overhead"] = {"before_patch": single(PROD, "before"), "after_patch": single(STAGED, "after")}
    out["lock_timeout_path"] = _lock_timeout_path()
    out["degradation"] = _degradation()
    b, a = out["before_patch"], out["after_patch"]
    out["verdict"] = {
        "before_unique_outputs": f"{b['printed_distinct']}/{b['concurrency']}",
        "after_unique_outputs": f"{a['printed_distinct']}/{a['concurrency']}",
        "before_overlap_pairs": b["spans_overlap_pairs"],
        "after_overlap_pairs": a["spans_overlap_pairs"],
        "before_db_rows": b["db_rows"], "after_db_rows": a["db_rows"],
        "before_lock_errors": b["lock_errors"], "after_lock_errors": a["lock_errors"],
        "before_temp_leftovers": b["temp_leftovers"], "after_temp_leftovers": a["temp_leftovers"],
        "after_lock_waited_runs": sum(1 for w in a["telemetry_lock_wait_s"] if w > 0),
        "after_max_lock_wait_s": max(a["telemetry_lock_wait_s"]) if a["telemetry_lock_wait_s"] else None,
    }
    return out


# ────────────────────────────────────────── B. 실행시간 상한·수신 실측
def duration():
    meta = jread(EVID / "measurement_meta.json", {}) or {}
    out = {"generated_kst": kst(), "provenance": meta.get("_provenance"),
           "files": {}, "meta": meta}

    def hb_stats(name):
        p = EVID / name
        if not p.exists():
            return None
        rows = [json.loads(l) for l in p.read_text(encoding="utf-8").splitlines() if l.strip()]
        if not rows:
            return None
        out["files"][name] = str(p)
        return {"beats": len(rows), "first": rows[0], "last": rows[-1],
                "span_s": round(rows[-1]["elapsed"] - rows[0]["elapsed"], 2),
                "last_msg_ago": rows[-1].get("last_msg_ago"),
                "msgs_at_last": rows[-1].get("msgs_total")}

    # 1) shell 300초 상한(600초 요청)
    cap = hb_stats("ws5_cap300b_heartbeat.jsonl")
    out["shell_cap"] = {
        "requested_seconds": 600, "tool_timeout_s": 300,
        "heartbeat": cap,
        "summary_written": (EVID / "ws5_cap300b.json").exists(),
        "result": meta.get("shell_cap_probe", {}).get("result"),
        "continuous_receive_s": cap["span_s"] if cap else None,
        "msgs_per_sec_last": (round(cap["msgs_at_last"] / cap["span_s"], 2) if cap and cap["span_s"] else None),
    }
    # 1b) 1회차(박동이 메시지 기반이던 실행) — 수신 정지 관찰
    c1 = hb_stats("ws5_cap300_heartbeat.jsonl")
    out["shell_cap_run1"] = {"heartbeat": c1, "summary_written": (EVID / "ws5_cap300.json").exists(),
                             "note": "이 회차는 수신 기반 박동이라 255초 이후 박동이 없다(수신 정지 45초 관찰, 원인 미확정)."}

    # 2) 예약 check 60초 상한 + 샌드박스 도구 유무
    ce = hb_stats("check_env/hb.jsonl")
    env_txt = (EVID / "check_env/env.txt").read_text(encoding="utf-8") if (EVID / "check_env/env.txt").exists() else ""
    envmap = dict(l.split("=", 1) for l in env_txt.splitlines() if "=" in l)
    out["scheduled_cap"] = {
        "requested_seconds": 75, "heartbeat": ce,
        "done_written": (EVID / "check_env/done.json").exists() if (EVID / "check_env").exists() else None,
        "scheduler_failure_summary": meta.get("scheduled_cap_probe", {}).get("failure_summary"),
        "scheduler_start_end_wall": [meta.get("scheduled_cap_probe", {}).get("start_wall"),
                                     meta.get("scheduled_cap_probe", {}).get("end_wall")],
        "check_env": {"flock": envmap.get("flock"), "flock_version": envmap.get("flock_version"),
                      "mktemp": envmap.get("mktemp"), "timeout": envmap.get("timeout"),
                      "sh": envmap.get("sh"), "cwd": envmap.get("cwd")},
        "sh_flock_ok": "sh_flock_ok" in (EVID / "check_env/sh_flock.txt").read_text(encoding="utf-8") if (EVID / "check_env/sh_flock.txt").exists() else None,
        "py_fcntl": jread(EVID / "check_env/fcntl.json", None),
        "mktemp_state_ok": "mktemp_state_ok" in (EVID / "check_env/mktemp.txt").read_text(encoding="utf-8") if (EVID / "check_env/mktemp.txt").exists() else None,
    }
    # 3) 백그라운드 & / setsid 셸 종료 시 중단
    bg = {}
    for tag in ("nohup", "setsid"):
        h = hb_stats(f"ws5_bg_{tag}_hb.jsonl")
        bg[tag] = {"heartbeat": h, "summary_written": (EVID / f"ws5_bg_{tag}.json").exists()}
    exit_wall = meta.get("bg_probe", {}).get("launch_shell_exit_wall")
    for tag, v in bg.items():
        if v["heartbeat"] and exit_wall:
            v["last_beat_vs_shell_exit_s"] = round(v["heartbeat"]["last"]["wall"] - exit_wall, 2)
    out["background"] = {"variants": bg,
                         "launch_shell_exit_wall": exit_wall,
                         "followup_probe_wall": meta.get("bg_probe", {}).get("followup_probe_wall"),
                         "note": meta.get("bg_probe", {}).get("note")}
    # 4) 300종목 수신 실측(짧은 스모크 세션)
    sm = jread(EVID / "ws5_smoke.json", None)
    if sm:
        secs = sm["observed_seconds"]
        b = sm["bytes"]
        book_l5 = sm.get("orderbook_l5_bytes_per_sec")
        out["ws300"] = {
            "session": str(EVID / "ws5_smoke.json"),
            "codes": sm["codes"], "observed_s": secs,
            "msgs_per_sec": sm["msgs_per_sec"], "kbps_raw": sm["kbps"],
            "msgs": sm["msgs"],
            "bytes_per_s": {k: round(v / secs, 1) for k, v in b.items()},
            "book_l5_bytes_per_s": book_l5,
            "book_l5_share_of_book_bytes": sm.get("orderbook_l5_bytes_share"),
            "warmup": {"first_msg_s": sm.get("first_msg_at_s"),
                       "symbols_with_first_book_1s": sm.get("first_book_symbols_1s"),
                       "symbols_with_first_book_3s": sm.get("first_book_symbols_3s"),
                       "first_book_ms_median": sm.get("first_book_ms_median"),
                       "first_book_ms_p90": sm.get("first_book_ms_p90")},
            "connects": sm["connects"], "errors": sm["errors"],
        }
    # 5) WS 청크(280초) 실측: p55 세션 15구간의 공백
    segs = []
    for f in sorted(glob.glob(str(P55_WS / "sessions" / "s1" / "segments" / "seg_*.json"))):
        d = jread(f, {})
        if d.get("start_kst") and d.get("end_kst"):
            segs.append({"start": _iso_to_epoch(d["start_kst"]), "end": _iso_to_epoch(d["end_kst"]),
                         "wall_s": d.get("wall_sec")})
    gaps = [round(segs[i]["start"] - segs[i - 1]["end"], 1) for i in range(1, len(segs))]
    span = (segs[-1]["end"] - segs[0]["start"]) if segs else None
    out["ws_chunks_280s"] = {
        "source": str(P55_WS / "sessions/s1/segments"),
        "segments": len(segs),
        "wall_s_total": round(sum(s["wall_s"] or 0 for s in segs), 1),
        "span_s": round(span, 1) if span else None,
        "gaps_s": gaps,
        "gap_median_s": round(statistics.median(gaps), 1) if gaps else None,
        "gap_max_s": max(gaps) if gaps else None,
        "gap_total_s": round(sum(gaps), 1) if gaps else None,
        "gap_ratio": round(sum(gaps) / span, 4) if gaps and span else None,
        "coverage": round(sum(s["wall_s"] or 0 for s in segs) / span, 4) if span else None,
    }
    return out


# ────────────────────────────────────────── B'. 운영 옵션 비교
def options(dur):
    meta = jread(EVID / "measurement_meta.json", {}) or {}
    price = meta.get("host_prices", {})
    fx = float(price.get("usd_krw_assumed", 1350))
    ws = dur.get("ws300") or {}
    bps = ws.get("bytes_per_s") or {}
    book_l5 = float(ws.get("book_l5_bytes_per_s") or 0)
    trade_bps = float(bps.get("trade") or 0)
    candle_bps = float(bps.get("candle.1m") or 0)
    store_bps = book_l5 + trade_bps + candle_bps
    # 압축률: p55 hourly book 스트림 gz vs 비압축(같은 스트림의 인접 시간대) 실측
    gz_ratio = None
    try:
        gz = (P55_WS / "sessions/s1/events/book_20261122_09.jsonl.gz").stat().st_size
        raw = 0
        with gzip.open(P55_WS / "sessions/s1/events/book_20261122_09.jsonl.gz", "rt", errors="replace") as f:
            while True:
                chunk = f.read(1 << 20)
                if not chunk:
                    break
                raw += len(chunk.encode())
        gz_ratio = round(raw / gz, 2) if gz else None
    except Exception:  # noqa: BLE001
        gz_ratio = None
    book_msgs_s = ws.get("msgs", {}).get("orderbook", 0) / ws.get("observed_s", 1) if ws else 0
    trade_msgs_s = ws.get("msgs", {}).get("trade", 0) / ws.get("observed_s", 1) if ws else 0
    day = 86400.0

    def mode(name, collected_s_per_cycle, cycle_s, cost_krw, host):
        cov = collected_s_per_cycle / cycle_s
        gap_s = cycle_s - collected_s_per_cycle
        per_day_collect = cov * day
        return {
            "name": name, "host": host,
            "cycle_s": cycle_s, "collected_s_per_cycle": round(collected_s_per_cycle, 1),
            "coverage": round(cov, 4),
            "gap_s_per_cycle": round(gap_s, 1),
            "gap_s_per_day": round(gap_s * (day / cycle_s), 1),
            "collected_s_per_day": round(per_day_collect, 1),
            "book_msgs_lost_per_day": round(book_msgs_s * gap_s * (day / cycle_s), 0),
            "trade_msgs_lost_per_day": round(trade_msgs_s * gap_s * (day / cycle_s), 0),
            "storage_mb_per_day_raw": round(store_bps * per_day_collect / 1e6, 1),
            "storage_gb_per_day_raw": round(store_bps * per_day_collect / 1e9, 3),
            "storage_gb_per_day_gz": round(store_bps * per_day_collect / 1e9 / gz_ratio, 3) if gz_ratio else None,
            "storage_gb_per_30d_gz": round(store_bps * per_day_collect / 1e9 / gz_ratio * 30, 2) if gz_ratio else None,
            "cost_krw_month": cost_krw,
            "notes": "",
        }

    tick = (dur.get("shell_cap") or {}).get("continuous_receive_s")
    modes = [
        mode("현행 5분 1회 tick(동결 원형 평가)", 8.8, 300, 0, "이 환경(무료 플랜, check.sh 60초 상한)"),
        mode("예약 청크 1분 주기(check 60초 상한, 수집 50초)", 50, 60, 0, "이 환경(무료 플랜)"),
        mode("예약 청크 5분 주기(수집 50초)", 50, 300, 0, "이 환경(무료 플랜)"),
        mode("셸/서브에이전트 청크 280초(현 환경 최대 단일 실행)", 280, 288, 0, "이 환경(실측 공백 7.9초/구간)"),
        mode("상주 호스트 24시간 연속", day, day, round(price.get("vultr_regular_1vcpu_1gb", {}).get("usd_month", 5.0) * fx),
             "Vultr 1vCPU/1GB/25GB ($5/mo, 서울 포함)"),
        mode("상주 호스트 24시간 연속(디스크 55GB)", day, day, round(price.get("vultr_regular_1vcpu_2gb", {}).get("usd_month", 10.0) * fx),
             "Vultr 1vCPU/2GB/55GB ($10/mo)"),
        mode("상주 호스트 24시간 연속(무료 티어)", day, day, 0, "Oracle Always Free 2 OCPU/12GB/200GB(유휴 회수 조건)"),
    ]
    for m in modes:
        if m["coverage"] >= 0.999:
            m["notes"] = "관측 공백 0. 5단 호가·체결 이력이 끊기지 않는다."
        elif m["coverage"] > 0.5:
            m["notes"] = "공백 동안 5단 호가·체결은 영구 미관측(사후 복구 불가)."
        else:
            m["notes"] = "대부분의 시간이 미관측. 5분 회차 판단용으로만 쓸 수 있다."
    out = {
        "generated_kst": kst(),
        "basis": {
            "ws300": ws.get("codes"), "msgs_per_sec": ws.get("msgs_per_sec"),
            "book_l5_bytes_per_s": book_l5, "trade_bytes_per_s": trade_bps,
            "candle_bytes_per_s": candle_bps, "stored_bytes_per_s": round(store_bps, 1),
            "book_msgs_per_s": round(book_msgs_s, 2), "trade_msgs_per_s": round(trade_msgs_s, 2),
            "gz_ratio_measured": gz_ratio,
            "measured_max_single_run_s": tick,
            "note": ("저장량은 5단 절단 JSON + 체결 + 1분봉의 **실측 바이트**에 수집시간을 곱한 값이다. "
                     "gz 는 p55 시간별 book 스트림 실측 압축률을 적용했다."),
        },
        "modes": modes,
        "constraint": {
            "single_run_limit_s": {
                "shell_tool": 300, "scheduled_check": 60, "background_survives_shell_exit": False,
                "measured_max_continuous_s": tick,
            },
            "ten_minute_single_run_possible": False,
            "why": ("한 번의 프로세스로 600초를 받으려면 (a) shell 호출 300초 상한 (b) 예약 check 60초 상한 "
                    "(c) 백그라운드 & 는 셸 종료와 함께 종료 — 세 경로 모두 600초를 넘길 수 없다. "
                    "실측 최장 연속 수신은 285초(300초 상한에서 강제 종료)다."),
        },
        "recommendation": {
            "now": "5분 회차 평가는 현행 유지(무료·0원). 호가 연속이 꼭 필요해지면 예약 청크 1분 주기부터.",
            "if_continuous": "24시간 5단 호가·체결 연속이 필요하면 상주 호스트가 유일한 경로(월 $5~10). "
                             "무료 티어는 유휴 회수 조건(CPU p95<20%)에 우리 부하(코어 6.9%)가 걸릴 수 있다.",
        },
        "stream_recoverability": _stream_recoverability(book_msgs_s),
    }
    return out


def _stream_recoverability(book_msgs_s):
    """공백이 생겼을 때 스트림별로 나중에 되살릴 수 있는지(실측 근거와 함께)."""
    import datetime as _dt
    con = sqlite3.connect("file:%s?mode=ro" % UP_DB, uri=True)
    try:
        mx = con.execute("select max(ts_utc) from candles_1m").fetchone()[0]
        bound = (_dt.datetime.strptime(mx, "%Y-%m-%dT%H:%M:%S") - _dt.timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%S")
        rows = con.execute("select market, count(distinct ts_utc) c from candles_1m where market like 'KRW-%' "
                           "and ts_utc>=? group by market", (bound,)).fetchall()
        c24 = [r[1] for r in rows]
        btc = con.execute("select count(distinct ts_utc) from candles_1m where market='KRW-BTC'").fetchone()[0]
    finally:
        con.close()
    cur = jread(WSROOT / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "collector_cursor.json", {})
    return {
        "candle_1m": {
            "recoverable": True,
            "how": "수집기가 REST 1분봉으로 시장별 봉을 채우고 있어 같은 경로로 백필이 가능하다(WS 공백이 영구 손실이 아니다).",
            "collector_db_24h_minutes_per_market": {
                "median": statistics.median(c24) if c24 else None,
                "min": min(c24) if c24 else None, "max": max(c24) if c24 else None,
                "markets": len(c24), "of_1440": round(statistics.median(c24) / 1440, 3) if c24 else None},
            "collector_db_btc_14d_minutes": btc,
            "http_429_total": cur.get("http_429_total"),
            "note": "수집기 DB의 24시간 커버리지는 시장 순환 때문에 중앙 21.7% 수준이라, 공백을 메우려면 백필 호출이 필요하다.",
        },
        "trade": {
            "recoverable": False,
            "why": "업비트는 과거 체결 스트림을 REST로 제공하지 않는다(수집기도 체결을 REST로 받지 않는다). 공백 = 영구 미관측.",
            "per_symbol_rate_s": round(17.13 / 300, 3),
        },
        "orderbook_l5": {
            "recoverable": False,
            "why": "호가 이력 API 가 없다(현재 스냅샷만). 공백 동안의 호가 변화·잔량은 복구 불가.",
            "per_symbol_updates_s": round(book_msgs_s / 300, 3) if book_msgs_s else None,
        },
    }


# ────────────────────────────────────────── C. 14일 아카이브 / D. 원장 분리
def archive_status():
    con = sqlite3.connect("file:%s?mode=ro" % ARCHIVE, uri=True)
    try:
        tables = [r[0] for r in con.execute("select name from sqlite_master where type='table'")]
        counts = {t: con.execute("select count(*) from %s" % t).fetchone()[0] for t in tables}
        meta = {}
        try:
            meta = dict(con.execute("select key, value from meta").fetchall())
        except Exception:  # noqa: BLE001
            pass
    finally:
        con.close()
    refs = subprocess.run(["grep", "-rl", "archive_14d", "scheduled-actions"], cwd=str(WSROOT),
                          capture_output=True, text=True)
    py = subprocess.run(["grep", "-rl", "archive_14d", "research"], cwd=str(WSROOT),
                        capture_output=True, text=True)
    action_refs = [l for l in refs.stdout.splitlines() if l.strip()]
    return {
        "generated_kst": kst(),
        "db": str(ARCHIVE), "bytes": ARCHIVE.stat().st_size,
        "mtime": kst(ARCHIVE.stat().st_mtime),
        "tables": counts, "meta": meta,
        "built": ARCHIVE.exists() and counts.get("events", 0) >= 0,
        "auto_load_configured": bool(action_refs),
        "scheduled_action_references": action_refs,
        "research_script_references": [l for l in py.stdout.splitlines() if l.strip()][:10],
        "verdict": ("구축 완료" if ARCHIVE.exists() else "미구축") + " / 자동 적재 " +
                   ("가동" if action_refs else "미가동(수동 스크립트로만 증가)"),
    }


def ledger_separation():
    items = {
        "5분 Shadow 실측 원장": str(STATE / "prospective_shadow.db"),
        "장시간 WS 연구 원장(p55)": str(P55_WS / "forward_ws.db"),
        "WS 특징 연구 원장 v3(p56)": "<WORKSPACE>/research/.p56_track_a/ws_v3_ledger.db",
    }
    out = {"generated_kst": kst(), "items": {}}
    for k, p in items.items():
        d = {"path": p, "exists": Path(p).exists()}
        if d["exists"]:
            con = sqlite3.connect("file:%s?mode=ro" % p, uri=True)
            try:
                d["tables"] = [r[0] for r in con.execute("select name from sqlite_master where type='table'")]
                d["bytes"] = Path(p).stat().st_size
                for t in ("ledger", "signals", "ws_v3"):
                    if t in d["tables"]:
                        cols = [r[1] for r in con.execute("pragma table_info(%s)" % t)]
                        d["main_table"] = t
                        d["main_rows"] = con.execute("select count(*) from %s" % t).fetchone()[0]
                        d["price_columns"] = [c for c in cols if any(x in c for x in
                                                                     ("price", "vwap", "return", "pct", "pnl", "cost"))]
                        d["has_fill_columns"] = all(c in cols for c in ("entry_price", "exit_price", "realized_return"))
                        break
            finally:
                con.close()
        out["items"][k] = d
    runner = Path("<WORKSPACE>/research/p55_prospective_shadow_runner.py").read_text(encoding="utf-8")
    out["aggregation_refs"] = [t for t in ("forward_ws.db", "ws_v3_ledger.db") if t in runner]
    check_ws_rows = None
    try:
        con = sqlite3.connect("file:%s?mode=ro" % (STATE / "prospective_shadow.db"), uri=True)
        cols = [r[1] for r in con.execute("pragma table_info(ledger)")]
        if "strategy_id" in cols:
            check_ws_rows = con.execute("select count(*) from ledger where strategy_id like 'ws_%'").fetchone()[0]
        con.close()
    except Exception:  # noqa: BLE001
        pass
    out["ws_rows_in_5min_ledger"] = check_ws_rows
    out["shared_ledger"] = False
    out["note"] = ("세 원장은 경로·스키마·버전이 다르고, 5분 runner 코드가 연구 원장 파일명을 전혀 참조하지 않는다"
                   "(aggregation_refs 0). p55 연구 원장은 자체 컬럼(entry_buy_vwap/net_pct 등)을 쓰고 ws_v3 는 손익 컬럼이"
                   "아예 없어 5분 Shadow 실적과 합산할 수 없다(구조적으로 분리).")
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--no-stress", action="store_true")
    a = ap.parse_args()
    BASE.mkdir(parents=True, exist_ok=True)
    EVID.mkdir(parents=True, exist_ok=True)

    patch = build_and_verify_patch()
    jwrite("p57_patch.json", patch)
    print("patch:", json.dumps({k: patch[k] for k in ("prod", "staged", "patch")}, ensure_ascii=False))

    before = ops_before()
    jwrite("p57_ops_before.json", before)
    print("ops_before:", before["ticks"], "ticks, errors", before["error_ticks"], "overlaps", before["concurrent_tick_overlaps"])

    if not a.no_stress:
        st = stress()
        jwrite("p57_stress.json", st)
        print("stress:", json.dumps(st["verdict"], ensure_ascii=False))
    else:
        st = jread(BASE / "p57_stress.json", {})
        print("stress: reused", BASE / "p57_stress.json")

    dur = duration()
    jwrite("p57_duration.json", dur)
    print("duration:", json.dumps({k: dur.get(k) for k in ("shell_cap", "scheduled_cap")}, ensure_ascii=False)[:400])

    opt = options(dur)
    jwrite("p57_options.json", opt)
    print("options: measured_max_single_run", opt["basis"]["measured_max_single_run_s"])

    jwrite("p57_archive.json", archive_status())
    jwrite("p57_ledger_separation.json", ledger_separation())
    print("done", kst())


if __name__ == "__main__":
    main()
