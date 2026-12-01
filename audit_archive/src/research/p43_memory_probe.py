#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p43_memory_probe.py — 43차 P1-A: 메모리 한도·동시실행 RSS **실측**.

측정하는 것
  · 호스트 전체 RAM(/proc/meminfo)과 현재 사용/가용
  · 컨테이너 cgroup 한도·사용량(/sys/fs/cgroup v2·v1 경로를 실제로 확인, 없으면 없다고 적는다)
  · 수집기 프로세스 RSS(실행 중일 때 /proc/<pid>/status 샘플링, 최대값)
  · 연구 단독 RSS(격리 DB 에서 272 격자 재평가를 실제로 돌리며 샘플링)
  · 수집기 + 연구 **동시 실행** 시 컨테이너 전체·수집기·연구의 최대 사용량

원칙
  · 운영 원장·수집기 예산·코드는 건드리지 않는다. 수집기는 **이미 도는 것**을 관찰만 한다.
  · 수치가 없으면 추정으로 채우지 않고 null + 이유를 적는다.

사용
  python3 research/p43_memory_probe.py --phase baseline
  python3 research/p43_memory_probe.py --phase collector     --wait-tick   # 다음 수집 회차를 기다려 관찰
  python3 research/p43_memory_probe.py --phase research
  python3 research/p43_memory_probe.py --phase concurrent     --wait-tick
  (결과는 research/.p43_mem/state.json 에 누적)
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
import threading
import time
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
PROD = WS / "scheduled-actions" / "🔬-자가발전-패턴-연구" / "state" / "knowledge.db"
US_SA = WS / "scheduled-actions" / "🇺🇸-미국주식-패턴-분석"
OUT = RES / ".p43_mem"
STATE = OUT / "state.json"
ISODB = OUT / "knowledge.db"
KST = _dt.timezone(_dt.timedelta(hours=9))


def now_kst():
    return _dt.datetime.now(KST)


def read_meminfo():
    out = {}
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            k, v = line.split(":", 1)
            num = int(v.strip().split()[0])
            out[k] = num
    except Exception:
        return {}
    return dict(total_kb=out.get("MemTotal"), free_kb=out.get("MemFree"),
                available_kb=out.get("MemAvailable"), cached_kb=out.get("Cached"),
                swap_total_kb=out.get("SwapTotal"),
                used_kb=(out.get("MemTotal", 0) - out.get("MemAvailable", 0)))


def cgroup_limits():
    """cgroup v2/v1 한도·사용량을 실제 경로에서 읽는다. 없으면 없다고 적는다."""
    out = dict(paths_checked={}, found=False)
    try:
        out["self_cgroup"] = Path("/proc/self/cgroup").read_text().strip()
    except Exception:
        out["self_cgroup"] = None
    v2 = Path("/sys/fs/cgroup")
    v1 = Path("/sys/fs/cgroup/memory")
    checks = {
        "v2_memory_max": v2 / "memory.max",
        "v2_memory_current": v2 / "memory.current",
        "v2_memory_peak": v2 / "memory.peak",
        "v2_memory_stat": v2 / "memory.stat",
        "v1_memory_limit": v1 / "memory.limit_in_bytes",
        "v1_memory_usage": v1 / "memory.usage_in_bytes",
        "v1_memory_max_usage": v1 / "memory.max_usage_in_bytes",
    }
    for name, p in checks.items():
        try:
            if p.exists():
                txt = p.read_text()
                out["paths_checked"][name] = dict(path=str(p), value=txt.strip()[:400])
                out["found"] = True
            else:
                out["paths_checked"][name] = dict(path=str(p), exists=False)
        except Exception as e:
            out["paths_checked"][name] = dict(path=str(p), error=type(e).__name__)
    if not out["found"]:
        out["note"] = ("이 환경에는 /sys/fs/cgroup 이 마운트되어 있지 않다(파일 없음). "
                       "따라서 컨테이너 한도는 **파일로 확인 불가**이고, 호스트 /proc/meminfo 의 "
                       "MemTotal 이 실제 상한 역할을 한다(no swap).")
    else:
        out["note"] = "cgroup 파일에서 한도·사용량을 읽었다."
    return out


def proc_table():
    """보이는 /proc 프로세스의 RSS·cmdline."""
    rows = []
    for d in Path("/proc").iterdir():
        if not d.name.isdigit():
            continue
        try:
            st = (d / "status").read_text()
            cmd = (d / "cmdline").read_bytes().replace(b"\0", b" ").decode("utf-8", "replace").strip()
        except Exception:
            continue
        rss = None
        for line in st.splitlines():
            if line.startswith("VmRSS:"):
                rss = int(line.split()[1])
                break
        rows.append(dict(pid=int(d.name), rss_kb=rss, cmd=cmd))
    return rows


def classify(rows):
    out = dict(collector=[], research=[], other=[])
    for r in rows:
        c = r["cmd"]
        if not c:
            continue
        if ("🇺🇸-미국주식-패턴-분석" in c or "us_1m" in c or ("check.sh" in c and "🇺🇸" in c)
                or "check.sh" in c):
            out["collector"].append(r)
        elif ("generation_rotation" in c or "auto_researcher" in c or "p43_memory" in c
              or "research/" in c):
            out["research"].append(r)
        else:
            out["other"].append(r)
    return out


def sample(seconds, tag, watch_collector=True, stop=None, watch_pid=None):
    """(초) 동안 프로세스·호스트를 샘플링해 최대값을 낸다."""
    t_end = time.time() + seconds
    peak = dict(host_used_kb=0, host_avail_min_kb=10 ** 12, proc_rss_total_kb=0,
                collector_rss_kb=0, research_rss_kb=0, other_rss_kb=0,
                collector_seen=False, research_seen=False,
                collector_cmds=[], research_cmds=[], samples=0, series=[])
    while time.time() < t_end:
        if stop is not None and stop.is_set():
            break
        mi = read_meminfo()
        if mi:
            peak["host_used_kb"] = max(peak["host_used_kb"], mi.get("used_kb") or 0)
            peak["host_avail_min_kb"] = min(peak["host_avail_min_kb"], mi.get("available_kb") or 10 ** 12)
            peak["series"].append([int(time.time()), mi.get("used_kb") or 0, mi.get("available_kb") or 0])
        rows = proc_table()
        cls = classify(rows)
        tot = sum(r["rss_kb"] or 0 for r in rows)
        peak["proc_rss_total_kb"] = max(peak["proc_rss_total_kb"], tot)
        cre = sum(r["rss_kb"] or 0 for r in cls["collector"])
        rre = sum(r["rss_kb"] or 0 for r in cls["research"])
        oth = sum(r["rss_kb"] or 0 for r in cls["other"])
        if cre:
            peak["collector_seen"] = True
            peak["collector_rss_kb"] = max(peak["collector_rss_kb"], cre)
            for r in cls["collector"]:
                if r["cmd"][:160] not in peak["collector_cmds"]:
                    peak["collector_cmds"].append(r["cmd"][:160])
        if rre:
            peak["research_seen"] = True
            peak["research_rss_kb"] = max(peak["research_rss_kb"], rre)
            for r in cls["research"]:
                if r["cmd"][:160] not in peak["research_cmds"]:
                    peak["research_cmds"].append(r["cmd"][:160])
        peak["other_rss_kb"] = max(peak["other_rss_kb"], oth)
        if watch_pid:
            try:
                st_ = Path("/proc/%d/status" % watch_pid).read_text()
                for line in st_.splitlines():
                    if line.startswith("VmRSS:"):
                        peak["child_rss_kb"] = max(peak.get("child_rss_kb") or 0, int(line.split()[1]))
                        break
            except Exception:
                pass
        peak["samples"] += 1
        time.sleep(0.4)
    peak["tag"] = tag
    peak["at"] = now_kst().strftime("%Y-%m-%d %H:%M:%S")
    peak["host_avail_min_kb"] = (None if peak["host_avail_min_kb"] == 10 ** 12
                                 else peak["host_avail_min_kb"])
    used = [s[1] for s in peak["series"]]
    if used:
        used_sorted = sorted(used)
        peak["host_used_median_kb"] = used_sorted[len(used_sorted) // 2]
        peak["host_used_first_kb"] = used[0]
        peak["host_used_last_kb"] = used[-1]
    return peak


def wait_tick(max_wait=200):
    """수집기 다음 회차 시작 직전(5초 전)까지 기다린다."""
    try:
        m = json.loads((US_SA / "meta.json").read_text())
        nxt = _dt.datetime.fromisoformat(m["next_run_at"].replace("Z", "+00:00")).astimezone(KST)
    except Exception:
        return dict(waited=0, note="meta.next_run_at 읽기 실패")
    target = nxt - _dt.timedelta(seconds=3)
    wait = (target - now_kst()).total_seconds()
    if wait < 0:
        wait = 0
    if wait > max_wait:
        return dict(waited=0, note="다음 회차가 %.0f초 뒤 — 이번 호출에서는 기다리지 않음" % wait,
                    next_run_at=nxt.strftime("%Y-%m-%d %H:%M:%S"))
    time.sleep(wait)
    return dict(waited=round(wait, 1), next_run_at=nxt.strftime("%Y-%m-%d %H:%M:%S"),
                started_at=now_kst().strftime("%Y-%m-%d %H:%M:%S"))


def prepare_iso():
    """연구 단독/동시 실행용 격리 DB — 운영 원장 backup 사본 + DEV 1행 변형(272 재평가 유도)."""
    OUT.mkdir(parents=True, exist_ok=True)
    if not ISODB.exists():
        src = sqlite3.connect(f"file:{PROD}?mode=ro", uri=True)
        try:
            o = sqlite3.connect(ISODB)
            try:
                src.backup(o)
            finally:
                o.close()
        finally:
            src.close()
    c = sqlite3.connect(ISODB)
    try:
        c.execute("PRAGMA journal_mode=WAL")
        if not c.execute("select name from sqlite_master where name='p43_mem_mutations'").fetchone():
            c.execute("create table p43_mem_mutations(x integer)")
        # 매 호출마다 DEV 1행을 조금 바꿔 '새 입력'을 만든다(합계 변형이라 Layer 1 이 잡는다).
        n = c.execute("select count(*) from p43_mem_mutations").fetchone()[0]
        d0 = int(c.execute("select value from research_meta where market='US' and key='dev_day_i_start'").fetchone()[0])
        d1 = int(c.execute("select value from research_meta where market='US' and key='dev_day_i_end'").fetchone()[0])
        row = c.execute("""select rowid from research_panel where market='US' and day_i between ? and ? and lab>=0
                           order by bar_ts desc limit 1 offset ?""", (d0, d1, n)).fetchone()
        if row:
            c.execute("update research_panel set f0=f0+0.5 where rowid=?", (row[0],))
            c.execute("insert into p43_mem_mutations values(?)", (n,))
            c.commit()
        return dict(mutated=bool(row), mutation_index=n)
    finally:
        c.close()


def start_research():
    prep = prepare_iso()
    env = dict(os.environ)
    env["ROT_RUN_ORIGIN"] = "test"
    cmd = [sys.executable, str(RES / "generation_rotation.py"), "--market", "US",
           "--db", str(ISODB), "--state-dir", str(OUT), "--total-budget", "90", "--budget", "86",
           "--run-origin", "test", "--origin-evidence", "p43_memory", "--quiet"]
    p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env)
    return p, prep


def proc_namespace():
    """이 실행 환경의 PID 네임스페이스에서 보이는 프로세스 수 — 수집기가 보이는지 판단하는 근거."""
    rows = proc_table()
    cls = classify(rows)
    return dict(visible_pids=len(rows), visible_cmdlines=[r["cmd"][:120] for r in rows if r["cmd"]][:12],
                collector_visible=bool(cls["collector"]), research_visible=bool(cls["research"]),
                note=("명령 실행은 각각 별도 PID 네임스페이스다. 다른 실행(수집기·병렬 서브에이전트)의 "
                      "프로세스는 여기서 보이지 않으므로, 수집기 RSS 는 **호스트 /proc/meminfo 의 사용량 델타**로만 "
                      "관측된다(직접 RSS 조회 불가)."))


def wait_until(hhmmss, max_wait=265):
    """KST 목표 시각(예: 09:38:01)까지 기다린다."""
    try:
        h, m, s = [int(x) for x in hhmmss.split(":")]
    except Exception:
        return dict(waited=0, note="--at 형식 오류(HH:MM:SS)")
    n = now_kst()
    target = n.replace(hour=h, minute=m, second=s, microsecond=0)
    if target < n:
        target += _dt.timedelta(days=1)
    wait = (target - n).total_seconds()
    if wait > max_wait:
        return dict(waited=0, note="목표까지 %.0f초 — 이번 호출에서 기다리지 않음" % wait)
    time.sleep(wait)
    return dict(waited=round(wait, 1), at=now_kst().strftime("%Y-%m-%d %H:%M:%S"))


def collector_round_started(started_iso, end_time):
    """수집기가 **실제로 이 측정 창 안에서 돌았는지** — meta.json 의 last_started_run_at 로 확인.

    프로세스가 보이지 않으므로(별도 PID 네임스페이스) 시작 시각이 유일한 증거다.
    """
    try:
        m = json.loads((US_SA / "meta.json").read_text())
        t = _dt.datetime.fromisoformat(m["last_started_run_at"].replace("Z", "+00:00"))
        t0 = _dt.datetime.fromisoformat(started_iso).replace(tzinfo=KST)
        t1 = t0 + _dt.timedelta(seconds=end_time)
        nxt = _dt.datetime.fromisoformat(m["next_run_at"].replace("Z", "+00:00"))
        return dict(last_started_run_at=t.astimezone(KST).strftime("%Y-%m-%d %H:%M:%S"),
                    next_run_at=nxt.astimezone(KST).strftime("%Y-%m-%d %H:%M:%S"),
                    in_window=bool(t0 <= t <= t1))
    except Exception as e:
        return dict(error=type(e).__name__, in_window=None)


def load_state():
    try:
        return json.loads(STATE.read_text())
    except Exception:
        return dict(version="p43_memory_probe/1.0.0", phases={})


def save_state(s):
    OUT.mkdir(parents=True, exist_ok=True)
    STATE.write_text(json.dumps(s, ensure_ascii=False, indent=1, default=str), encoding="utf-8")


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--phase", required=True,
                    choices=["baseline", "collector", "research", "concurrent"])
    start_iso = now_kst().strftime("%Y-%m-%d %H:%M:%S")
    ap.add_argument("--wait-tick", action="store_true")
    ap.add_argument("--at", default=None, help="KST HH:MM:SS 까지 기다렸다가 측정")
    ap.add_argument("--seconds", type=float, default=0)
    a = ap.parse_args(argv)
    st = load_state()
    base = dict(at=now_kst().strftime("%Y-%m-%d %H:%M:%S"), meminfo=read_meminfo(),
                cgroup=cgroup_limits(), nproc=os.cpu_count(), namespace=proc_namespace())
    if a.phase == "baseline":
        secs = a.seconds or 20
        st["phases"]["baseline"] = dict(base, sample=sample(secs, "baseline"))
        save_state(st)
        print(json.dumps({k: v for k, v in st["phases"]["baseline"]["sample"].items() if k != "series"},
                         ensure_ascii=False))
        return 0
    if a.phase == "collector":
        tick = wait_until(a.at) if a.at else (wait_tick() if a.wait_tick else dict(waited=0))
        secs = a.seconds or 75
        sm = sample(secs, "collector")
        st["phases"]["collector"] = dict(base, tick=tick, sample=sm, seconds=secs,
                                         collector_round=collector_round_started(start_iso, secs))
        save_state(st)
        print(json.dumps({k: v for k, v in sm.items() if k != "series"}, ensure_ascii=False))
        print("tick", json.dumps(tick, ensure_ascii=False))
        return 0
    if a.phase == "research":
        tick = wait_until(a.at) if a.at else dict(waited=0)
        p, prep = start_research()
        sm = sample(a.seconds or 60, "research", stop=None, watch_pid=p.pid)
        try:
            out, err = p.communicate(timeout=120)
        except subprocess.TimeoutExpired:
            p.kill()
            out, err = p.communicate()
        st["phases"]["research"] = dict(base, tick=tick, prep=prep, sample=sm,
                                        rc=p.returncode,
                                        stdout=(out or b"").decode("utf-8", "replace")[-800:])
        save_state(st)
        print(json.dumps({k: v for k, v in sm.items() if k != "series"}, ensure_ascii=False))
        return 0
    if a.phase == "concurrent":
        tick = wait_until(a.at) if a.at else (wait_tick() if a.wait_tick else dict(waited=0))
        p, prep = start_research()
        sm = sample(a.seconds or 90, "concurrent", watch_pid=p.pid)
        try:
            out, err = p.communicate(timeout=120)
        except subprocess.TimeoutExpired:
            p.kill()
            out, err = p.communicate()
        overlap = bool((collector_round_started(start_iso, a.seconds or 90) or {}).get("in_window"))
        st["phases"]["concurrent"] = dict(base, tick=tick, prep=prep, sample=sm,
                                         overlap=overlap, rc=p.returncode,
                                         collector_round=collector_round_started(start_iso, a.seconds or 90),
                                         stdout=(out or b"").decode("utf-8", "replace")[-800:])
        save_state(st)
        print(json.dumps(dict(sample={k: v for k, v in sm.items() if k != "series"}, overlap=overlap),
                         ensure_ascii=False))
        return 0
    return 2


if __name__ == "__main__":
    sys.exit(main())
