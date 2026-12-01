#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""27차 P0-F — 수정된 운영 DB 스냅숏 생성기의 실제 소요 시간·잠금 영향 측정(1회).

안전 규칙
  · 수집기 유휴 구간(5분 수집 회차가 끝난 직후)에만 1회 돌린다.
  · 산출물은 **임시 폴더**에만 쓰고 끝나면 지운다(운영 스냅숏·장부는 건드리지 않는다).
  · 같은 시간에 대시보드가 하는 것과 같은 read-only 열기를 0.5초 간격으로 시도해
    "스냅숏이 도는 동안 읽기가 막히는가"를 실측한다.

출력: research/p0f_snapshot_probe_20261120.json
"""
from __future__ import annotations

import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
R = WS / "research"
KST = timezone(timedelta(hours=9))
OPDB = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
OUT = R / "p0f_snapshot_probe_20261120.json"
WORK = R / ".p0f_probe"

SNIP = """
import sys, time
sys.path.insert(0, "<WORKSPACE>/research")
from pathlib import Path
import verify_auto_researcher as V
dst = Path(sys.argv[1])
t0 = time.monotonic()
V.snapshot(dst)
print("SNAP_SEC", round(time.monotonic() - t0, 2))
print("SNAP_BYTES", dst.stat().st_size)
"""


def ro_probe(timeout=1.0):
    t = time.monotonic()
    try:
        c = sqlite3.connect("file:%s?mode=ro" % OPDB, uri=True, timeout=timeout)
        c.execute("select count(*) from fetch_log").fetchone()
        c.close()
        return round(time.monotonic() - t, 3), None
    except Exception as exc:
        return round(time.monotonic() - t, 3), f"{type(exc).__name__}: {exc}"


def main() -> int:
    WORK.mkdir(parents=True, exist_ok=True)
    dst = WORK / "snap_probe.db"
    if dst.exists():
        dst.unlink()
    t_start = datetime.now(KST)
    lat0, err0 = ro_probe()
    p = subprocess.Popen([sys.executable, "-c", SNIP, str(dst)], stdout=subprocess.PIPE,
                         stderr=subprocess.PIPE, text=True)
    samples = []
    while p.poll() is None:
        lat, err = ro_probe()
        samples.append(dict(at=round(time.monotonic(), 2), latency_s=lat, error=err))
        time.sleep(0.1)
    out, err = p.communicate()
    sec = bytes_ = None
    for line in out.splitlines():
        if line.startswith("SNAP_SEC"):
            sec = float(line.split()[1])
        if line.startswith("SNAP_BYTES"):
            bytes_ = int(line.split()[1])
    fails = [s for s in samples if s["error"]]
    res = dict(
        at=t_start.strftime("%Y-%m-%d %H:%M:%S"),
        db_before=dict(size=OPDB.stat().st_size, mtime=datetime.fromtimestamp(
            OPDB.stat().st_mtime, KST).strftime("%Y-%m-%d %H:%M:%S")),
        snapshot_sec=sec, snapshot_bytes=bytes_,
        concurrent_ro_probes=len(samples),
        ro_probe_failures=len(fails),
        ro_probe_max_latency_s=max((s["latency_s"] for s in samples), default=None),
        ro_probe_p95_s=sorted(s["latency_s"] for s in samples)[int(len(samples) * 0.95)]
        if samples else None,
        first_failure=next((s for s in fails), None),
        stderr_tail=(err or "")[-400:],
        collector_heartbeat_tail=[l for l in (
            (WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "check_heartbeat.log")
            .read_text(encoding="utf-8").splitlines())[-3:]],
    )
    if dst.exists():
        shutil.rmtree(WORK, ignore_errors=True)
    OUT.write_text(json.dumps(res, ensure_ascii=False, indent=1))
    print(json.dumps(res, ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
