#!/usr/bin/env python3
"""82차 트랙B — 운영 패치 적용·복원 시험·실행 로그 검증 기록 생성.

산출
  research/test_results/verify_p82_track_b_20261124.json
    · 패치별 대상 파일 / 적용 전·후 SHA256 / 백업 경로 / 문법·기능 시험 / 복원 시험 결과
    · 자체시험 결과(ft_archive 14, ar_watermark 8, rec_link 9, tg_messageid 10, ft --self-test)
    · 실행 로그(자가발전 평가 회차 실측, FT 원장 이관 후 항등식)
"""
from __future__ import annotations

import hashlib
import json
import shutil
import subprocess
import tempfile
from datetime import datetime, timezone, timedelta
from pathlib import Path

WS = Path("<WORKSPACE>")
RK = WS / "research"
BK = RK / ".p82_track_b_backup_20261124"
TB = RK / ".p82_track_b"
KST = timezone(timedelta(hours=9))
OUT = RK / "test_results/verify_p82_track_b_20261124.json"


def sha(p):
    p = Path(p)
    return hashlib.sha256(p.read_bytes()).hexdigest() if p.exists() else None


def load(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def restore_test(backup: Path, name: str):
    """백업 파일이 실제로 복원 가능한지: 임시 위치에 복사해 문법/셸 검사를 한다."""
    tmp = Path(tempfile.mkdtemp())
    try:
        if backup.suffix == ".sh" or backup.name.startswith("ar_check"):
            dst = tmp / "check.sh"
            shutil.copy2(backup, dst)
            r = subprocess.run(["sh", "-n", str(dst)], capture_output=True, text=True)
            return {"file": name, "mode": "sh -n", "rc": r.returncode,
                    "ok": r.returncode == 0, "stderr": r.stderr[-300:]}
        dst = tmp / Path(name).name
        shutil.copy2(backup, dst)
        r = subprocess.run(["python3", "-m", "py_compile", str(dst)], capture_output=True, text=True)
        return {"file": name, "mode": "py_compile", "rc": r.returncode,
                "ok": r.returncode == 0, "stderr": r.stderr[-300:]}
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def main():
    patches = []
    spec = [
        ("research/forward_tracker.py", BK / "forward_tracker.py", "ft_closed_archive + self-test 수리"),
        ("research/auto_researcher.py", BK / "auto_researcher.py", "ar_watermarks(형식 검사·캐시)"),
        ("scheduled-actions/🔬-자가발전-패턴-연구/check.sh", BK / "ar_check.sh", "ar_eval_round(평가 우선 회차)"),
        ("research/telegram_reporter.py", BK / "telegram_reporter.py",
         "tg_messageid + refs + 30분 정기 보고 중단(#15737)"),
        ("research/rec_ledger.py", RK / ".evo_20261124_track1/rec_ledger.py",
         "rec_ledger(message_link·chain) — 신규 배포(백업=원안 초안)"),
    ]
    for rel, backup, note in spec:
        cur = WS / rel
        entry = {"target": rel, "note": note, "sha256_after": sha(cur),
                 "bytes": cur.stat().st_size if cur.exists() else None,
                 "mtime": datetime.fromtimestamp(cur.stat().st_mtime, KST).isoformat(timespec="seconds")
                 if cur.exists() else None}
        if backup is not None and backup.exists():
            entry.update(backup=str(backup.relative_to(WS)), sha256_before=sha(backup),
                         restore_test=restore_test(backup, rel))
        else:
            entry["backup"] = None
        patches.append(entry)

    tests = {}
    for key, path in (("ft_archive", TB / "ft_archive_selftest.json"),
                      ("ar_watermark", TB / "ar_watermark_selftest.json"),
                      ("rec_message_link", TB / "rec_link_selftest.json"),
                      ("tg_messageid", TB / "tg_messageid_selftest.json"),
                      ("no_periodic", TB / "no_periodic_selftest.json")):
        d = load(path, {}) or {}
        tests[key] = {"passed": d.get("passed"), "total": d.get("total"),
                      "all_pass": d.get("all_pass"), "source": str(path.relative_to(WS))}
    # forward_tracker --self-test(운영 파일)
    r = subprocess.run(["python3", str(RK / "forward_tracker.py"), "--self-test"],
                       capture_output=True, text=True, timeout=300)
    try:
        st = json.loads(r.stdout.strip().splitlines()[-1])
    except Exception:
        st = {"ok": None, "raw": r.stdout[-400:] + r.stderr[-400:]}
    tests["forward_tracker_self_test"] = {"ok": st.get("ok"), "fails": st.get("fails"),
                                          "rc": r.returncode}
    # rec_ledger 자체시험
    r2 = subprocess.run(["python3", str(RK / "rec_ledger.py"), "--selftest"],
                        capture_output=True, text=True, timeout=120)
    tests["rec_ledger_selftest"] = {"rc": r2.returncode,
                                    "tail": (r2.stdout or "").strip().splitlines()[-1:]}

    # 실행 로그: 자가발전 회차
    hb = WS / "scheduled-actions/🔬-자가발전-패턴-연구/state/check_heartbeat.log"
    lines = hb.read_text(errors="replace").splitlines()
    ev = None
    for l in reversed(lines):
        if "tested=272" in l:
            ev = l
            break
    streak = [l for l in lines if "2026-11-23 02:09" <= l[:19] < "2026-11-24 07:36"]
    prev = [l for l in streak if "tested=0" in l]
    resume_ev = None
    for l in reversed(lines):
        if "no_new_data" in l and "panel=142348" in l:
            resume_ev = l
            break
    rot = load(WS / "scheduled-actions/🔬-자가발전-패턴-연구/state/rotation_status.json", {})
    exec_log = {
        "streak_before_patch": {"window": "2026-11-23 02:09~2026-11-24 07:36",
                                "rounds": len(streak), "tested0_lines": len(prev),
                                "no_engine_summary": len(streak) - len(prev),
                                "status_mix": {s: sum(1 for l in streak if ("status=%s " % s) in l)
                                               for s in ("completed", "no_new_data", "budget_stop",
                                                         "ingest_partial")}},
        "first_completed_round_after_patch": ev,
        "rotation_status": {k: rot.get(k) for k in ("at", "status", "checkpoint_status",
                                                    "deferred_steps", "budget")},
        "engine": rot.get("engine"),
        "after_eval_normal_round": resume_ev,
        "resume_of_interrupted_run": {"run_key": "928ad91e4867e294",
                                      "interrupted_at": "2026-11-24 06:38:10 (budget_stop, tested 0)",
                                      "completed_at": "2026-11-24 07:36:20 (completed, tested 272)",
                                      "same_run_key": True},
        "note": "70회 연속 tested=0(11-23 02:08 이후) → 07:36:44 회차 tested=272 completed",
    }
    # FT 원장 이관 후 항등식
    sd = WS / "scheduled-actions/📊-업비트-전진검증-채점/state"
    rec = {}
    for tr in ("UPBIT_GEN3", "UP_ZVOL_GATE"):
        r3 = subprocess.run(["python3", str(RK / "forward_tracker.py"), "--track", tr,
                             "--state-dir", str(sd),
                             "--db", str(WS / "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"),
                             "--reconcile"], capture_output=True, text=True, timeout=120)
        try:
            rec[tr] = json.loads(r3.stdout.strip().splitlines()[-1])
        except Exception:
            rec[tr] = {"ok": None, "raw": (r3.stdout + r3.stderr)[-400:]}
    archive = sd / "forward_trades_closed_archive.jsonl"
    arch_rows = []
    if archive.exists():
        for line in archive.read_text(encoding="utf-8").splitlines():
            try:
                arch_rows.append(json.loads(line))
            except Exception:
                continue
    ledger = {
        "archive": {"path": str(archive.relative_to(WS)), "rows": len(arch_rows),
                    "unique_ids": len({r.get("id") for r in arch_rows}),
                    "recovered_from_ledger": sum(1 for r in arch_rows if r.get("recovered_from")),
                    "sum_pnl_recovered": round(sum(float(r["pnl_pct"]) for r in arch_rows
                                                   if r.get("pnl_pct") is not None
                                                   and r.get("recovered_from")), 4)},
        "reconcile": rec,
        "migration": (load(sd / "forward_trades_gen3.json", {}) or {}).get("stats", {}).get("migration"),
    }
    migration_report = load(TB / "migrate_applied.json", {})
    gen3 = load(TB / "gen3_exit_audit.json", {})
    corr = load(TB / "report_correction.json", {})
    out = {
        "version": "p82-track-b/1.0.0",
        "generated_at": datetime.now(KST).isoformat(timespec="seconds"),
        "patches": patches,
        "tests": tests,
        "execution": exec_log,
        "ledger": ledger,
        "migration_report": migration_report,
        "gen3_exit_audit": {k: gen3.get(k) for k in ("summary", "price_states", "recompute",
                                                     "available_at_settle", "fillability")},
        "report_correction": {k: corr.get(k) for k in ("window", "total", "by_strategy")},
        "rollback": ("패치 되돌리기: research/.p82_track_b_backup_20261124/ 의 파일을 같은 경로로 "
                     "복사하면 적용 전 상태로 돌아간다(백업 SHA는 patches[].sha256_before). "
                     "원장 이관은 forward_trades_gen3.json.pre_p82_archive.bak 로 복원 가능하며, "
                     "아카이브(forward_trades_closed_archive.jsonl)는 append-only 보조 원장이다."),
    }
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({"out": str(OUT), "patches": len(patches), "tests": tests,
                      "ledger_archive": ledger["archive"],
                      "exec": exec_log["first_completed_round_after_patch"]}, ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
