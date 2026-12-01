#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/.p55_followup_a/p55_24h_supervisor.py — 24시간 무중복·자동재기동 감독기 (P1 산출물)

원칙
  · 단일 인스턴스: fcntl.flock(LOCK_EX|LOCK_NB) + PID 파일(생존 확인). 이미 돌고 있으면 exit 3.
  · 자식 1개만: 재기동 전 반드시 이전 자식 종료를 기다린다(좀비/중복 없음).
  · 봉 경계 정렬 재기동: --bar-align 1 이면 (분 경계 +2초)까지 대기 후 띄운다(봉 결손 최소화).
  · 폭주 방지: 1시간 재기동 상한(--max-restarts-per-hour) 초과 시 정지.
  · 정지: SIGTERM/SIGINT → 자식 terminate → 대기 → 필요 시 kill. 저널에 기록.
  · 기록: <out>/supervisor.jsonl (start/child_start/child_exit/restart/stop), <out>/supervisor.pid
  · 아무것도 주문·등록하지 않는다. 예약 액션 등록은 승인 후 별도.
"""
from __future__ import annotations
import argparse, fcntl, json, os, signal, subprocess, sys, time
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))


def now():
    return datetime.now(KST).isoformat(timespec="seconds")


def jlog(p: Path, obj):
    p.parent.mkdir(parents=True, exist_ok=True)
    with open(p, "a", encoding="utf-8") as f:
        f.write(json.dumps(dict(at=now(), **obj), ensure_ascii=False) + "\n")


def pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--name", required=True)
    ap.add_argument("--out-dir", required=True)
    ap.add_argument("--child", required=True, help="자식 명령(문자열)")
    ap.add_argument("--max-restarts", type=int, default=6)
    ap.add_argument("--max-restarts-per-hour", type=int, default=12)
    ap.add_argument("--max-seconds", type=float, default=86400.0)
    ap.add_argument("--bar-align", type=int, default=0)
    ap.add_argument("--backoff", type=float, default=2.0)
    a = ap.parse_args()

    out = Path(a.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    lock_fd = os.open(str(out / "supervisor.lock"), os.O_CREAT | os.O_RDWR, 0o644)
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        print("ALREADY_RUNNING", flush=True)
        return 3
    pidf = out / "supervisor.pid"
    if pidf.exists():
        try:
            old = int(pidf.read_text().strip())
        except Exception:
            old = 0
        if old and old != os.getpid() and pid_alive(old):
            print("PID_ALIVE:%d" % old, flush=True)
            return 3
    pidf.write_text(str(os.getpid()), encoding="utf-8")

    stop = {"flag": False}

    def _stop(signum, frame):
        stop["flag"] = True

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    jl = out / "supervisor.jsonl"
    jlog(jl, dict(event="supervisor_start", pid=os.getpid(), child=a.child,
                  max_restarts=a.max_restarts, max_seconds=a.max_seconds))
    t_start = time.time()
    restarts = 0
    history = []
    child = None
    print("SUPERVISOR_START pid=%d out=%s" % (os.getpid(), out), flush=True)
    try:
        while not stop["flag"] and time.time() - t_start < a.max_seconds:
            if a.bar_align:
                wait = 62 - (time.time() % 60)
                if wait < 61:
                    end = time.time() + wait
                    while time.time() < end and not stop["flag"]:
                        time.sleep(0.5)
                    if stop["flag"]:
                        break
            child = subprocess.Popen(a.child, shell=True)
            jlog(jl, dict(event="child_start", child_pid=child.pid, restart_no=restarts))
            print("CHILD_START pid=%d restart_no=%d" % (child.pid, restarts), flush=True)
            while child.poll() is None and not stop["flag"] and time.time() - t_start < a.max_seconds:
                time.sleep(1.0)
            rc = child.poll()
            if rc is None:
                child.terminate()
                try:
                    rc = child.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    child.kill()
                    rc = child.wait(timeout=10)
            jlog(jl, dict(event="child_exit", child_pid=child.pid, rc=rc, restart_no=restarts))
            print("CHILD_EXIT rc=%s" % rc, flush=True)
            if stop["flag"] or time.time() - t_start >= a.max_seconds:
                break
            now_t = time.time()
            history = [h for h in history if now_t - h < 3600]
            if restarts >= a.max_restarts:
                jlog(jl, dict(event="stop", reason="max_restarts", restarts=restarts))
                print("STOP max_restarts", flush=True)
                break
            if len(history) >= a.max_restarts_per_hour:
                jlog(jl, dict(event="stop", reason="restarts_per_hour", restarts=len(history)))
                print("STOP restarts_per_hour", flush=True)
                break
            history.append(now_t)
            restarts += 1
            jlog(jl, dict(event="restart", restart_no=restarts, backoff_s=a.backoff))
            time.sleep(a.backoff)
    finally:
        if child is not None and child.poll() is None:
            child.terminate()
            try:
                child.wait(timeout=15)
            except subprocess.TimeoutExpired:
                child.kill()
        jlog(jl, dict(event="supervisor_end", restarts=restarts,
                      uptime_s=round(time.time() - t_start, 1)))
        try:
            pidf.unlink()
        except OSError:
            pass
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_UN)
        except OSError:
            pass
        os.close(lock_fd)
    print("SUPERVISOR_END restarts=%d" % restarts, flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
