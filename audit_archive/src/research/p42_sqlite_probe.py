#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p42_sqlite_probe.py — 42차 P1-A: SQLite 진단 후속 실측.

세 가지를 잰다(운영 DB 쓰기 0).
  1) 임시파일 **실제 생성** 테스트 — sqlite_diag.temp_probe(): 같은 정렬을 TMPDIR 만 바꿔 두 번,
     그리고 temp_store=MEMORY 로 한 번. (자식 프로세스 + 격리 디렉터리)
  2) temp_store=MEMORY 메모리 사용 — 패널 폭(30열) 행 95,516개(= UP DEV 실제 행수)·363,304개
     (= research_panel 전체) 정렬의 **최대 RSS 증가**를 실측 → MemAvailable 과 비교해 OOM 위험 판정.
  3) 진단 묶음 검증 — CANTOPEN(없는 디렉터리)과 잠금(BUSY)을 일부러 만들어
     확장 오류코드·연결 순서·동시 프로세스(fd 보유·POSIX 잠금)·temp_probe 가 실제로 채워지는지.

사용
  python3 research/p42_sqlite_probe.py --json research/test_results/p42_sqlite_probe.json
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import sqlite_diag as SD  # noqa: E402

WS = Path("<WORKSPACE>")
RES = WS / "research"
OUT = RES / ".p42sql"

MEMPROG = r'''
import json, os, sqlite3, sys, time
n = int(sys.argv[1]); path = sys.argv[2]; mode = sys.argv[3]; ncols = int(sys.argv[4])
def stat(k):
    for line in open("/proc/self/status"):
        if line.startswith(k):
            return int(line.split()[1])
    return None
c = sqlite3.connect(path)
c.execute("PRAGMA journal_mode=OFF"); c.execute("PRAGMA synchronous=OFF")
c.execute("PRAGMA temp_store=%s" % ("MEMORY" if mode == "memory" else "FILE"))
c.execute("PRAGMA cache_size=-256")          # 256KB — 정렬이 외부로 넘어간다
cols = ", ".join("c%d real" % i for i in range(ncols))
c.execute("create table if not exists t(id integer primary key, %s)" % cols)
c.execute("delete from t")
vals = ",".join("?" * ncols)
c.executemany("insert into t(%s) values(%s)" % (",".join("c%d" % i for i in range(ncols)), vals),
              ([float((i * (j + 3)) % 977) for j in range(ncols)] for i in range(n)))
c.commit()
base_rss, base_peak = stat("VmRSS"), stat("VmHWM")
t0 = time.time()
order = ", ".join("c%d" % i for i in range(ncols - 1, -1, -1))
try:
    r = c.execute("select count(*) from (select * from t order by %s)" % order).fetchone()[0]
    g = c.execute("select c0 % 97, count(*), sum(c1) from t group by 1 order by 2 desc").fetchall()
    ok = True; err = None
except sqlite3.Error as e:
    ok = False; err = "%s: %s" % (type(e).__name__, str(e)[:120]); r = None; g = []
print(json.dumps(dict(ok=ok, error=err, n=n, ncols=ncols, mode=mode,
                      rows=r, groups=len(g), sec=round(time.time() - t0, 2),
                      peak_kb=stat("VmHWM"), rss_kb=stat("VmRSS"),
                      base_peak_kb=base_peak, base_rss_kb=base_rss,
                      delta_peak_kb=(stat("VmHWM") or 0) - (base_peak or 0))))
'''


def mem_probe(n_rows, ncols=30):
    OUT.mkdir(parents=True, exist_ok=True)
    db = OUT / ("mem_%d.db" % n_rows)
    prog = OUT / "mem_child.py"
    prog.write_text(MEMPROG, encoding="utf-8")
    out = {}
    for mode in ("file", "memory", "memory"):
        if db.exists():
            db.unlink()
        p = subprocess.run([sys.executable, str(prog), str(n_rows), str(db), mode, str(ncols)],
                           capture_output=True, text=True, timeout=300)
        try:
            rec = json.loads((p.stdout or "").strip().splitlines()[-1])
        except Exception:
            rec = dict(ok=False, error="child_output", stderr=(p.stderr or "")[-200:])
        key = mode if mode not in out else mode + "_2"
        out[key] = rec
    if db.exists():
        db.unlink()
    return out


def mem_available_kb():
    for line in Path("/proc/meminfo").read_text().splitlines():
        if line.startswith("MemAvailable"):
            return int(line.split()[1])
    return None


def mem_total_kb():
    for line in Path("/proc/meminfo").read_text().splitlines():
        if line.startswith("MemTotal"):
            return int(line.split()[1])
    return None


def diag_cantopen():
    bad = "/proc/p42_not_here/x.db"
    rec = {}
    try:
        conn = SD.connect_ro(bad, busy_ms=500)
        conn.close()
        rec["unexpected"] = "opened"
    except sqlite3.Error as exc:
        rec = SD.diagnose(exc, db_path=bad, sql="select 1", phase="connect", include_env=True,
                          include_contenders=True)
    verdict = dict(
        errorcode=(rec.get("codes") or {}).get("errorcode"),
        errorname=(rec.get("codes") or {}).get("errorname"),
        base=(rec.get("codes") or {}).get("base"),
        extended_known=(rec.get("codes") or {}).get("extended_known"),
        connect_order_present=bool(rec.get("connect_order")
                                   or (rec.get("conn") or {}).get("connect_order")
                                   or rec.get("connect_attempt")),
        connect_steps=((rec.get("conn") or {}).get("connect_steps")
                       or (rec.get("connect_attempt") or {}).get("steps")),
        contenders_has_fd_field=any("holds_db_fd" in c for c in (rec.get("contenders") or [])
                                    if isinstance(c, dict)),
        temp_probe_present=bool(rec.get("temp_probe")),
        temp_probe_verdict=(rec.get("temp_probe") or {}).get("verdict"),
        env_present=bool(rec.get("env")),
    )
    return dict(diagnosis=rec, verdict=verdict)


def diag_busy():
    """잠금 경합: A 가 BEGIN EXCLUSIVE, B 는 busy_timeout=100 → SQLITE_BUSY(5)."""
    d = OUT
    d.mkdir(parents=True, exist_ok=True)
    p = d / "lock.db"
    if p.exists():
        p.unlink()
    a = sqlite3.connect(p)
    a.execute("create table if not exists t(x)")
    a.commit()
    a.execute("BEGIN EXCLUSIVE")
    a.execute("insert into t values(1)")
    rec = {}
    try:
        b = SD.connect_ro(p, busy_ms=100, timeout=0.2)
        try:
            b.execute("select count(*) from t").fetchone()   # 읽기는 되지만...
            b.execute("insert into t values(2)")             # 쓰기에서 BUSY (읽기전용이라도 진단 경로)
        finally:
            b.close()
    except sqlite3.Error as exc:
        rec = SD.diagnose(exc, db_path=p, sql="insert into t values(2)", phase="write",
                          include_env=True, include_contenders=True)
    a.rollback()
    a.close()
    v = dict(errorcode=(rec.get("codes") or {}).get("errorcode"),
             errorname=(rec.get("codes") or {}).get("errorname"),
             is_busy=((rec.get("codes") or {}).get("base") == "SQLITE_BUSY"
                      or (rec.get("codes") or {}).get("errorcode") in (5, 261, 517, 773)),
             holder_seen=any(isinstance(c, dict) and c.get("holds_db_fd")
                             for c in (rec.get("contenders") or [])),
             posix_locks=any(isinstance(c, dict) and c.get("_posix_locks")
                             for c in (rec.get("contenders") or [])),
             connect_order_present=bool(rec.get("connect_order")
                                        or (rec.get("conn") or {}).get("connect_order")
                                        or rec.get("connect_attempt")),
             holder_note="잠금 보유자가 이 프로세스 자신이면 contenders 는 자기 PID 를 제외하므로 비어 있다(POSIX 잠금으로 확인).",
             temp_probe_present=bool(rec.get("temp_probe")))
    return dict(diagnosis=rec, verdict=v)


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", default=None)
    ap.add_argument("--skip-mem", action="store_true")
    a = ap.parse_args(argv)
    t0 = time.time()
    doc = dict(version="p42_sqlite_probe/1.0.0", generated_at=time.strftime("%Y-%m-%d %H:%M:%S"))

    doc["mem_available_kb"] = mem_available_kb()
    doc["mem_total_kb"] = mem_total_kb()

    # ① 임시파일 실제 생성
    doc["temp_probe"] = SD.temp_probe(n_rows=60000)

    # ② temp_store=MEMORY 메모리
    if not a.skip_mem:
        dev_rows, all_rows = 95516, 363304       # UP DEV 실측 · research_panel 전체(3시장)
        m1 = mem_probe(dev_rows)
        m2 = mem_probe(all_rows)
        def delta(m):
            mem = m.get("memory") or {}
            fil = m.get("file") or {}
            return dict(n=mem.get("n"), sec_mem=mem.get("sec"), sec_file=fil.get("sec"),
                        rss_base_kb=mem.get("base_peak_kb"), peak_mem_kb=mem.get("peak_kb"),
                        delta_mem_kb=mem.get("delta_peak_kb"),
                        delta_file_kb=fil.get("delta_peak_kb"),
                        ok=(mem.get("ok") and fil.get("ok")))
        d1, d2 = delta(m1), delta(m2)
        d1["raw"] = m1
        d2["raw"] = m2
        avail = doc["mem_available_kb"] or 0
        risk = ("낮음" if (d2.get("delta_mem_kb") or 0) < avail * 0.25 else
                ("중간" if (d2.get("delta_mem_kb") or 0) < avail * 0.5 else "높음"))
        doc["temp_store_memory"] = dict(
            definition=("같은 정렬(30열·역순 ORDER BY + GROUP BY)을 temp_store=FILE/MEMORY 로 각각 돌려 "
                        "자식 프로세스의 VmHWM 증가를 잰 값. 행 폭은 research_panel 30열과 같다."),
            dev_rows=d1, panel_all_rows=d2,
            estimation=dict(
                formula="MEMORY 정렬 최대 추가 RSS ≈ 측정 delta (행수에 거의 선형)",
                extrapolation_per_100k_rows_kb=(
                    round((d2.get("delta_mem_kb") or 0) / max(1, (d2.get("n") or 1)) * 100000, 1)),
                worst_case_1m_rows_kb=(
                    round((d2.get("delta_mem_kb") or 0) / max(1, (d2.get("n") or 1)) * 1000000, 1)),
                mem_available_kb=avail, mem_total_kb=doc.get("mem_total_kb")),
            oom_risk=risk,
            verdict=("현재 워크로드(최대 %d행 정렬)에서는 MEMORY 추가 사용이 MemAvailable 의 %.1f%% — "
                     "OOM 위험 %s. 단 100만행 이상 단일 정렬을 MEMORY 로 돌리면 위험이 커진다(표의 외삽값)."
                     % (all_rows, 100.0 * (d2.get("delta_mem_kb") or 0) / max(1, avail), risk)))

    # ③ 진단 묶음 검증
    doc["diag_cantopen"] = diag_cantopen()
    doc["diag_busy"] = diag_busy()
    doc["elapsed_s"] = round(time.time() - t0, 1)
    if a.json:
        Path(a.json).parent.mkdir(parents=True, exist_ok=True)
        Path(a.json).write_text(json.dumps(doc, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
        print("saved", a.json)
    print(json.dumps(dict(
        temp_verdict=doc["temp_probe"]["verdict"],
        mem=doc.get("temp_store_memory", {}).get("plot") or
            {k: doc.get("temp_store_memory", {}).get(k) for k in ("dev_rows", "panel_all_rows", "oom_risk")},
        cantopen={k: doc["diag_cantopen"]["verdict"].get(k) for k in
                  ("errorcode", "errorname", "connect_order_present", "temp_probe_present")},
        busy={k: doc["diag_busy"]["verdict"].get(k) for k in
              ("errorcode", "errorname", "is_busy", "holder_seen", "posix_locks")},
    ), ensure_ascii=False, indent=1, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
