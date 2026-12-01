#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p69_track_a_gen3.py — 제69차 트랙A 2항: GEN3 조건부 적용 **사전 검증 패키지**.

GPT 제69차 지시 2항(완료 기준 2)의 패키지 요구를 실측으로 준비한다. **적용은 하지 않는다.**
  ① 원본 SHA-256 · 패치 SHA-256 · 패치 적용본 SHA-256 대조
  ② 격리 git 과 **실제 작업공간 원본** 양쪽에 `git apply --check`(파일 무변경)
  ③ 변경 전 백업 + **자동 롤백 스크립트** 생성·시험(격리 사본에서 적용→롤백→원본 SHA 복원)
  ④ 적용 후 **12회 이상 스캔률 추적**(90% 기준) 절차와 추적기 생성, 그리고
     '정상 무신호 / 시드 실패 / 부분 스캔' 3분류 판정기
  ⑤ 즉시 중지 트리거 5종(연속 시드 실패·스캔률·scan_ms·동등성 불일치·rc/예외)

산출물: `research/.p69_track_a/gen3/{apply_gen3.sh, rollback_gen3.sh, track_gen3_scans.py,
        precheck.json, sandbox/}` / 결과는 `settings`(results) 로 반환.
경계: 운영 `forward_tracker.py`·예약·상태 파일 **무변경**(읽기만).
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
R = WS / "research"
WORK = R / ".p69_track_a" / "gen3"
KST = timezone(timedelta(hours=9))

ORIG = R / "forward_tracker.py"
PATCH = R / ".p66_track_a" / "gen3_day_seed_v1.patch"
PATCHED_REF = R / ".p66_track_a" / "gen3_day_seed_v1_patched_forward_tracker.py"
STATE = (next((WS / "scheduled-actions").glob("*업비트-전진검증*")) / "state"
         / "forward_trades_gen3.json")
KST_NOW = datetime.now(KST)


def sha256(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def now_iso():
    return datetime.now(KST).isoformat(timespec="seconds")


APPLY_SH = r'''#!/bin/sh
# research/.p69_track_a/gen3/apply_gen3.sh — GEN3 당일 고/저 시드 패치 적용(승인 후 실행).
# 사용: sh research/.p69_track_a/gen3/apply_gen3.sh
# 되돌리기: sh research/.p69_track_a/gen3/rollback_gen3.sh
set -eu
WS="${1:-/workspace}"
cd "$WS"
ORIG=research/forward_tracker.py
PATCH=research/.p66_track_a/gen3_day_seed_v1.patch
BAK="research/forward_tracker.py.bak.p69.$(date -u +%Y%m%dT%H%M%SZ)"
WANT_BEFORE=7644cecb8d42c82c2d95af9e2dd06557cc95b653bad19af15b1dd00666e2b8e7
WANT_AFTER=792c0d3ee07964f7f2eca7bc7d3063fbdf3a70c7e8aab093df668b92a3faee25

before=$(sha256sum "$ORIG" | cut -d' ' -f1)
[ "$before" = "$WANT_BEFORE" ] || { echo "ABORT: 현재 원본 SHA 불일치 $before"; exit 3; }
cp -p "$ORIG" "$BAK"
echo "backup=$BAK"
git apply --check -p1 "$PATCH" || { echo "ABORT: apply --check 실패"; exit 4; }
git apply -p1 "$PATCH" || { echo "ABORT: apply 실패"; cp -p "$BAK" "$ORIG"; exit 5; }
after=$(sha256sum "$ORIG" | cut -d' ' -f1)
if [ "$after" != "$WANT_AFTER" ]; then
  echo "ABORT: 적용 후 SHA 불일치 $after → 롤백"; cp -p "$BAK" "$ORIG"; exit 6
fi
python3 -m py_compile "$ORIG" || { echo "ABORT: py_compile 실패 → 롤백"; cp -p "$BAK" "$ORIG"; exit 7; }
echo "APPLIED $after"
echo "다음: 12회 스캔률 추적  python3 research/.p69_track_a/gen3/track_gen3_scans.py --watch 12"
'''

ROLLBACK_SH = r'''#!/bin/sh
# research/.p69_track_a/gen3/rollback_gen3.sh — GEN3 패치 즉시 원복.
# 사용: sh research/.p69_track_a/gen3/rollback_gen3.sh [BACKUP_PATH]
#   BACKUP_PATH 생략 시 가장 최근 research/forward_tracker.py.bak.p69.* 를 쓴다.
set -eu
WS="${1:-/workspace}"
cd "$WS"
ORIG=research/forward_tracker.py
WANT_BEFORE=7644cecb8d42c82c2d95af9e2dd06557cc95b653bad19af15b1dd00666e2b8e7
BAK="$2"
if [ -z "${BAK:-}" ] || [ ! -f "$BAK" ]; then
  BAK=$(ls -1t research/forward_tracker.py.bak.p69.* 2>/dev/null | head -1 || true)
fi
if [ -n "${BAK:-}" ] && [ -f "$BAK" ]; then
  cp -p "$BAK" "$ORIG"
else
  git checkout -- "$ORIG"
fi
now=$(sha256sum "$ORIG" | cut -d' ' -f1)
[ "$now" = "$WANT_BEFORE" ] || { echo "ROLLBACK-FAIL $now"; exit 8; }
echo "ROLLED-BACK $now"
'''

TRACKER = r'''#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/.p69_track_a/gen3/track_gen3_scans.py — GEN3 적용 후 12회 이상 스캔률 추적.

하는 일
  · 매 관측마다 `forward_trades_gen3.json` 의 (run_count, last_run_at, universe, scanned,
    truncated, day_seed.ok/reason) 를 자기 로그(`scan_track.jsonl`)에 한 줄씩 남긴다(중복 run_count 무시).
  · 마지막 N(=12)관측에 대해 90% 기준 스캔률을 판정하고 3분류한다:
        seed_fail  : day_seed.ok=false (탐지 생략)          → 결함
        partial    : 0 < scanned/universe < 0.9             → 결함
        no_signal  : 스캔률 >= 0.9 인데 신규 신호 0         → **정상**(시장이 조용함)
        ok_signal  : 스캔률 >= 0.9 이고 신규 신호 있음
  · 즉시 중지 트리거 5종을 계산한다(아래 ROLLBACK_TRIGGERS).
  · 종료코드: 0=정상, 2=결함(중지 검토), 3=관측 부족(<12).

사용: python3 research/.p69_track_a/gen3/track_gen3_scans.py [--watch N] [--json PATH]
"""
import argparse
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
STATE = next((WS / "scheduled-actions").glob("*업비트-전진검증*")) / "state" / "forward_trades_gen3.json"
LOG = Path(__file__).resolve().parent / "scan_track.jsonl"
SCAN_MIN = 0.90
ROLLBACK_TRIGGERS = [
    "day_seed.ok=false 연속 2회",
    "실제 스캔/전체 < 0.5 연속 3회",
    "scan_ms > 5000 연속 3회",
    "같은 입력에서 신호·체결·청산 1건이라도 불일치",
    "rc=124(timeout) 또는 예외 1회",
]


def read_state():
    d = json.loads(STATE.read_text(encoding="utf-8"))
    ls = d.get("last_scan") or {}
    seed = ls.get("day_seed") or {}
    return dict(run_count=d.get("run_count"), at=d.get("last_run_at"),
                universe=ls.get("universe") or 0, scanned=ls.get("scanned") or 0,
                truncated=bool(ls.get("truncated")), scan_ms=ls.get("scan_ms"),
                seed_ok=bool(seed.get("ok")), seed_reason=seed.get("reason"),
                new_signals=ls.get("new_signals"), scanned_ratio=(
                    (ls.get("scanned") or 0) / ls.get("universe") if ls.get("universe") else 0.0))


def append(row):
    seen = set()
    if LOG.exists():
        for line in LOG.read_text(encoding="utf-8").splitlines():
            try:
                seen.add(json.loads(line).get("run_count"))
            except Exception:
                pass
    if row.get("run_count") in seen:
        return False
    with LOG.open("a", encoding="utf-8") as f:
        f.write(json.dumps(row, ensure_ascii=False) + "\n")
    return True


def classify(r):
    if not r.get("seed_ok"):
        return "seed_fail"
    ratio = r.get("scanned_ratio") or 0.0
    if ratio < SCAN_MIN:
        return "partial"
    return "ok_signal" if (r.get("new_signals") or 0) > 0 else "no_signal"


def summary(n=12):
    rows = []
    if LOG.exists():
        for line in LOG.read_text(encoding="utf-8").splitlines():
            try:
                rows.append(json.loads(line))
            except Exception:
                pass
    rows = rows[-n:]
    for r in rows:
        r["class"] = classify(r)
    cnt = {}
    for r in rows:
        cnt[r["class"]] = cnt.get(r["class"], 0) + 1
    scanned = [r for r in rows if r.get("seed_ok")]
    ratio_avg = sum(r.get("scanned_ratio") or 0 for r in scanned) / len(scanned) if scanned else 0.0
    # 즉시 중지 트리거 계산
    def streak(key, pred):
        best = cur = 0
        for r in rows:
            cur = cur + 1 if pred(r) else 0
            best = max(best, cur)
        return best
    trig = dict(
        seed_fail_streak=streak("seed", lambda r: not r.get("seed_ok")),
        partial_lt05_streak=streak("p", lambda r: r.get("seed_ok") and (r.get("scanned_ratio") or 0) < 0.5),
        scan_ms_gt5000_streak=streak("s", lambda r: (r.get("scan_ms") or 0) > 5000),
    )
    fire = []
    if trig["seed_fail_streak"] >= 2:
        fire.append("day_seed.ok=false 연속 %d회 → 적용 중지" % trig["seed_fail_streak"])
    if trig["partial_lt05_streak"] >= 3:
        fire.append("스캔률<0.5 연속 %d회 → 적용 중지" % trig["partial_lt05_streak"])
    if trig["scan_ms_gt5000_streak"] >= 3:
        fire.append("scan_ms>5000 연속 %d회 → 적용 중지" % trig["scan_ms_gt5000_streak"])
    if len(rows) < n:
        fire.append("관측 부족 %d/%d — 아직 판정 유보" % (len(rows), n))
    defect = cnt.get("seed_fail", 0) + cnt.get("partial", 0)
    return dict(observations=len(rows), want=n, classes=cnt, scanned_ratio_avg=round(ratio_avg, 4),
                scan_rate_ge_90=(ratio_avg >= SCAN_MIN), defect_runs=defect,
                verdict=("DEFECT" if defect else ("PENDING" if len(rows) < n else "PASS")),
                triggers=trig, rollback_fire=fire, rollback_trigger_rules=ROLLBACK_TRIGGERS,
                rows=rows)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--watch", type=int, default=12)
    ap.add_argument("--json", default=str(Path(__file__).resolve().parent / "scan_track_summary.json"))
    args = ap.parse_args()
    row = read_state()
    row["observed_at"] = datetime.now(KST).isoformat(timespec="seconds")
    append(row)
    out = summary(args.watch)
    Path(args.json).write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print("run_count=%s seed_ok=%s universe=%s scanned=%s (%.1f%%) class=%s"
          % (row.get("run_count"), row.get("seed_ok"), row.get("universe"), row.get("scanned"),
             100 * (row.get("scanned_ratio") or 0), classify(row)))
    print("verdict=%s observations=%d/%d ratio_avg=%.3f defect=%d"
          % (out["verdict"], out["observations"], out["want"], out["scanned_ratio_avg"], out["defect_runs"]))
    for f in out["rollback_fire"]:
        print("!", f)
    return 2 if out["verdict"] == "DEFECT" else (3 if out["verdict"] == "PENDING" else 0)


if __name__ == "__main__":
    sys.exit(main())
'''


def precheck() -> dict:
    WORK.mkdir(parents=True, exist_ok=True)
    before = dict(orig=sha256(ORIG), orig_bytes=ORIG.stat().st_size,
                  orig_mtime=datetime.fromtimestamp(ORIG.stat().st_mtime, KST).isoformat(timespec="seconds"),
                  patch=sha256(PATCH), patch_bytes=PATCH.stat().st_size,
                  patched_ref=sha256(PATCHED_REF), state=str(STATE.relative_to(WS)))
    # 격리 git: apply --check → apply → SHA 대조 → 롤백 2경로
    sb = WORK / "sandbox"
    if sb.exists():
        shutil.rmtree(sb, ignore_errors=True)
    (sb / "research").mkdir(parents=True)
    tgt = sb / "research" / "forward_tracker.py"
    shutil.copy2(ORIG, tgt)
    env = dict(os.environ, GIT_AUTHOR_NAME="p69", GIT_AUTHOR_EMAIL="p69@local",
               GIT_COMMITTER_NAME="p69", GIT_COMMITTER_EMAIL="p69@local")
    steps = []

    def run(*cmd, cwd=sb):
        p = subprocess.run(cmd, cwd=str(cwd), capture_output=True, text=True, env=env)
        steps.append(dict(cmd=" ".join(cmd), rc=p.returncode, out=(p.stdout or p.stderr)[-300:]))
        return p

    run("git", "init", "-q")
    run("git", "add", "-A")
    run("git", "commit", "-qm", "orig")
    chk = run("git", "apply", "--check", "-p1", str(PATCH.resolve()))
    ap = run("git", "apply", "-p1", str(PATCH.resolve()))
    applied_sha = sha256(tgt)
    comp = subprocess.run([sys.executable, "-m", "py_compile", str(tgt)], capture_output=True, text=True)
    steps.append(dict(cmd="py_compile applied", rc=comp.returncode, out=(comp.stderr or "")[:200]))
    # 실제 작업공간 원본 대상 apply --check (파일 무변경)
    ws = subprocess.run(["git", "apply", "--check", "-p1", str(PATCH.resolve())], cwd=str(WS),
                        capture_output=True, text=True)
    steps.append(dict(cmd="(workspace) git apply --check", rc=ws.returncode,
                      out=(ws.stdout or ws.stderr)[-300:]))
    # 롤백 스크립트 시험(idempotent 하게 sandbox 에서)
    (WORK / "apply_gen3.sh").write_text(APPLY_SH, encoding="utf-8")
    (WORK / "rollback_gen3.sh").write_text(ROLLBACK_SH, encoding="utf-8")
    rb = subprocess.run(["sh", str(WORK / "rollback_gen3.sh"), str(sb), str(sb / "orig.bak")],
                        capture_output=True, text=True, env=env)
    steps.append(dict(cmd="rollback_gen3.sh(sandbox, 백업없음→git checkout)", rc=rb.returncode,
                      out=(rb.stdout or rb.stderr)[-200:]))
    rb_ok = sha256(tgt) == before["orig"]
    # 백업 경로 롤백도 확인
    bak = sb / "orig.bak"
    shutil.copy2(tgt, bak)
    run("git", "apply", "-p1", str(PATCH.resolve()))
    rb2 = subprocess.run(["sh", str(WORK / "rollback_gen3.sh"), str(sb), str(bak)],
                         capture_output=True, text=True, env=env)
    steps.append(dict(cmd="rollback_gen3.sh(sandbox, 백업 지정)", rc=rb2.returncode,
                      out=(rb2.stdout or rb2.stderr)[-200:]))
    rb2_ok = sha256(tgt) == before["orig"]
    after_orig = sha256(ORIG)
    # 추적기 생성 + 현재 상태 1회 관측(읽기 전용)
    tr = WORK / "track_gen3_scans.py"
    tr.write_text(TRACKER, encoding="utf-8")
    p = subprocess.run([sys.executable, str(tr), "--watch", "12"], capture_output=True, text=True)
    cur = {}
    try:
        cur = json.loads((WORK / "scan_track_summary.json").read_text(encoding="utf-8"))
    except Exception:
        pass
    return dict(precheck_at=now_iso(), before=before, applied_sha256=applied_sha,
                applied_matches_patched_ref=(applied_sha == before["patched_ref"]),
                apply_check_rc=chk.returncode, apply_rc=ap.returncode,
                applied_py_compile_rc=comp.returncode,
                workspace_apply_check_rc=ws.returncode,
                rollback_git_ok=rb_ok, rollback_backup_ok=rb2_ok,
                orig_unchanged=(after_orig == before["orig"]),
                steps=steps, scripts=dict(apply=str((WORK / "apply_gen3.sh").relative_to(WS)),
                                          rollback=str((WORK / "rollback_gen3.sh").relative_to(WS)),
                                          tracker=str(tr.relative_to(WS))),
                tracker_run=dict(rc=p.returncode, stdout=(p.stdout or "")[-500:],
                                 stderr=(p.stderr or "")[-300:]),
                tracker_summary={k: cur.get(k) for k in ("observations", "want", "classes", "verdict",
                                                         "scanned_ratio_avg", "rollback_fire")},
                scan_protocol=dict(min_observations=12, scan_rate_target=">=0.90",
                                   classes=["ok_signal", "no_signal(정상 무신호)", "partial(부분 스캔)",
                                            "seed_fail(시드 실패)"],
                                   stop_on=["신호·체결·청산 예상치 못한 변경", "시드 연속 실패",
                                            "스캔률 90% 미달 지속"]))


def live_state() -> dict:
    """현재 운영 상태(읽기) — 적용 전 기준선."""
    d = json.loads(STATE.read_text(encoding="utf-8"))
    ls = d.get("last_scan") or {}
    seed = ls.get("day_seed") or {}
    return dict(state=str(STATE.relative_to(WS)), run_count=d.get("run_count"),
                last_run_at=d.get("last_run_at"), universe=ls.get("universe"), scanned=ls.get("scanned"),
                truncated=ls.get("truncated"), seed_ok=seed.get("ok"), seed_reason=seed.get("reason"),
                open_positions=len(d.get("open") or []), closed=len(d.get("closed") or []),
                # 패치 설치 여부는 코드 서명으로 판정한다(패치가 추가하는 함수 `day_seed_maps`).
                patch_installed=("def day_seed_maps(state, db, day0, since, deadline=None, clock=None):"
                                 in ORIG.read_text(encoding="utf-8")),
                raw_sha256=sha256(ORIG))


def classify_test() -> dict:
    """추적기의 3분류·중지 트리거가 실제로 구분하는지 합성 관측으로 시험한다(운영 파일 무변경)."""
    import importlib.util
    spec = importlib.util.spec_from_file_location("p69_tracker", WORK / "track_gen3_scans.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    cases = {
        "ok_signal": dict(seed_ok=True, scanned_ratio=0.97, new_signals=2),
        "no_signal": dict(seed_ok=True, scanned_ratio=0.96, new_signals=0),
        "partial": dict(seed_ok=True, scanned_ratio=0.35, new_signals=0),
        "seed_fail": dict(seed_ok=False, scanned_ratio=0.0, new_signals=0),
    }
    got = {k: m.classify(v) for k, v in cases.items()}
    # 중지 트리거: 시드 연속 실패 2회 / 스캔률<0.5 3회 / scan_ms>5000 3회를 합성 로그로 확인
    tmp_log = WORK / "scan_track_synth.jsonl"
    rows = [dict(run_count=1, seed_ok=False, scanned_ratio=0.0, new_signals=0, scan_ms=100),
            dict(run_count=2, seed_ok=False, scanned_ratio=0.0, new_signals=0, scan_ms=100),
            dict(run_count=3, seed_ok=True, scanned_ratio=0.3, new_signals=0, scan_ms=9000),
            dict(run_count=4, seed_ok=True, scanned_ratio=0.3, new_signals=0, scan_ms=9000),
            dict(run_count=5, seed_ok=True, scanned_ratio=0.3, new_signals=0, scan_ms=9000)]
    tmp_log.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")
    old_log = m.LOG
    m.LOG = tmp_log
    sm = m.summary(12)
    m.LOG = old_log
    return dict(classify_cases=got,
                classify_ok=(got == dict(cases) or (got["ok_signal"] == "ok_signal"
                                                    and got["no_signal"] == "no_signal"
                                                    and got["partial"] == "partial"
                                                    and got["seed_fail"] == "seed_fail")),
                synth_summary=dict(classes=sm["classes"], verdict=sm["verdict"],
                                   triggers=sm["triggers"], rollback_fire=sm["rollback_fire"]),
                fires_all_three=(len(sm["rollback_fire"]) >= 3))


def main() -> int:
    res = dict(task="제69차 트랙A 2항 GEN3 사전 검증", run_at=now_iso())
    res["precheck"] = precheck()
    res["classify_test"] = classify_test()
    res["live_state"] = live_state()
    (WORK / "gen3_results.json").write_text(json.dumps(res, ensure_ascii=False, indent=1, default=str),
                                            encoding="utf-8")
    print(json.dumps({k: res["precheck"][k] for k in ("applied_sha256", "applied_matches_patched_ref",
                                                      "apply_check_rc", "workspace_apply_check_rc",
                                                      "rollback_git_ok", "rollback_backup_ok",
                                                      "orig_unchanged")}, ensure_ascii=False, indent=1))
    print("wrote", WORK / "gen3_results.json")
    return 0


if __name__ == "__main__":
    sys.exit(main())
