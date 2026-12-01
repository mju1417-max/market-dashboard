#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""91차 KR 예산 A/B — 같은 입력 스냅숏에서 20/36/42초를 차례로 측정한다.

각 회차는 **운영 kr_1m.db 의 원본 사본**에서 시작한다(앞 회차의 삽입이 다음 회차 입력에
영향을 주지 않게). 사본마다 `SELECT count(*)` 로 페이지 캐시를 균일하게 덥힌 뒤 실행하므로,
세 회차의 출발 조건이 같다. 결과는 `research/.p91_kr/ab_result.json`.
"""
from __future__ import annotations
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

WS = Path("<WORKSPACE>")
SRC_DB = WS / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db"
SRC_STATE = SRC_DB.parent
BASE = WS / ".p91_kr_probe"
PROBE = WS / "research/.p91_kr/probe.py"
BUDGETS = [float(x) for x in (sys.argv[1:] or ["20", "36", "42"])]


def fresh(work: Path):
    if work.exists():
        shutil.rmtree(work)
    (work / "state").mkdir(parents=True)
    shutil.copy2(SRC_DB, work / "state/kr_1m.db")
    for f in ("market_history.json", "surge_patterns.json"):
        shutil.copy2(SRC_STATE / f, work / "state" / f)


def warm(work: Path):
    con = sqlite3.connect(str(work / "state/kr_1m.db"))
    con.execute("SELECT count(*) FROM candles_1m").fetchone()
    con.execute("SELECT count(*) FROM bar_receipts").fetchone()
    con.close()


def main():
    out = []
    for b in BUDGETS:
        work = BASE / ("b%02d" % int(b))
        fresh(work)
        warm(work)
        t0 = time.time()
        env = dict(os.environ, KR_PROBE_BUDGET=str(b), KR_PROBE_OUT="probe_result.json")
        p = subprocess.run([sys.executable, str(PROBE)], cwd=str(work), env=env,
                           capture_output=True, text=True, timeout=150)
        wall = round(time.time() - t0, 2)
        res = json.loads((work / "probe_result.json").read_text()) if (work / "probe_result.json").exists() else {}
        res["wall_s_incl_copy_warm"] = wall
        res["rc"] = p.returncode
        res["stdout_tail"] = (p.stdout or "").strip()[-300:]
        res["stderr_tail"] = (p.stderr or "").strip()[-300:]
        vs = res.pop("visited_syms", []) or []
        (work / "visited.json").write_text(json.dumps(vs))
        res["visited_csv_head"] = ",".join(vs[:8])
        out.append(res)
        print(json.dumps({k: v for k, v in res.items() if k not in ("stdout_tail",)},
                         ensure_ascii=False))
        print("---- %ss done, wall %ss" % (b, wall))
    (Path(__file__).with_name("ab_result.json")).write_text(
        json.dumps(out, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
