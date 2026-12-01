#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/.p84_track_b/kr_rerun_driver.py — 격리 사본에서 KR 재탐색 단계를 회차 단위로 재현.

각 회차 = 예약 check.sh 와 같은 조건(`kr_daily_step.py --budget 44`)을 격리 state 로 실행.
  · rc, 소요(초), 자식 프로세스 최대 RSS(KB)를 남긴다 → 런타임 상한 vs OOM 판별 근거.
  · 회차 JSON 의 action/step/partial/attempts 로 진행·재개를 확인한다.

사용: python3 kr_rerun_driver.py --state <격리 state> --rounds 5 [--budget 44]
"""
from __future__ import annotations

import argparse
import json
import resource
import subprocess
import sys
import time
from pathlib import Path

WS = Path("<WORKSPACE>")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--state", required=True)
    ap.add_argument("--rounds", type=int, default=3)
    ap.add_argument("--budget", type=float, default=44.0)
    ap.add_argument("--stop-on-ok", action="store_true", default=True)
    a = ap.parse_args()
    state = Path(a.state)
    if not state.is_absolute():
        state = (WS / state).resolve()
    log = []
    for i in range(a.rounds):
        t0 = time.time()
        before = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
        p = subprocess.run([sys.executable, str(WS / "research" / "kr_daily_step.py"),
                            "--state", str(state), "--budget", str(a.budget), "--force"],
                           cwd=str(WS), capture_output=True, text=True, timeout=120)
        elapsed = round(time.time() - t0, 1)
        after = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
        rec = {"round": i + 1, "rc": p.returncode, "seconds": elapsed,
               "max_rss_kb": after, "max_rss_mb": round(after / 1024.0, 1)}
        try:
            out = json.loads(p.stdout.strip().splitlines()[-1])
            rec.update({k: out.get(k) for k in ("action", "step", "rc", "seconds", "attempts",
                                                "partial", "grid_partial")})
            rec["tail"] = (out.get("note") or "")[-160:]
        except Exception:
            rec["stdout_tail"] = p.stdout[-200:]
        log.append(rec)
        print(json.dumps(rec, ensure_ascii=False))
        if a.stop_on_ok and rec.get("action") in ("already_done", "gave_up"):
            break
        if rec.get("action") == "step_ok" and rec.get("step") == "surge":
            break
    outp = state.parent / ("rerun_log_%s.json" % time.strftime("%H%M%S"))
    outp.write_text(json.dumps({"state": str(state), "budget": a.budget, "rounds": log},
                               ensure_ascii=False, indent=1), encoding="utf-8")
    print("log:", outp)
    return 0


if __name__ == "__main__":
    sys.exit(main())
