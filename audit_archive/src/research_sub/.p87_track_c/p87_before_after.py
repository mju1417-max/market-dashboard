#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/.p87_track_c/p87_before_after.py — 같은 데이터·같은 시각으로 변경 전/후 집계 비교.

방법: 87차 변경 **전** 모듈 사본(research/.p87_track_c/backup/)과 현재 모듈을
`2026-11-26 09:05 KST` 고정 시각·동일 DB 사본(backup/rec_live_pre.db)에 각각 돌려 비교한다.
(운영 DB를 두 번 읽으면 5분마다 행이 늘어 비교가 흔들리므로 사본을 쓴다.)
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path("<WORKSPACE>")
RES = ROOT / "research"
BAK = RES / ".p87_track_c" / "backup"
WORK = RES / ".p87_track_c" / "before_after"
KST = timezone(timedelta(hours=9))
NOW = int(datetime(2026, 11, 26, 9, 5, 0, tzinfo=KST).timestamp())


def _run(module, code, cwd, extra_path):
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join([str(extra_path), str(cwd)]) if extra_path else str(cwd)
    p = subprocess.run([sys.executable, "-c", code], cwd=str(cwd), env=env,
                       capture_output=True, text=True, timeout=180)
    if p.returncode != 0:
        raise RuntimeError("실패(%s): %s\n%s" % (module, p.stderr[-1200:], p.stdout[-500:]))
    return json.loads(p.stdout)


DS_CODE = """
import json, sys
sys.path.insert(0, ".")
import rec_daily_status as DS
st = DS.build_status(db_path=%(db)r, now=%(now)d)
print(json.dumps(st, ensure_ascii=False))
"""

ST_CODE = """
import json, sys
sys.path.insert(0, ".")
import rec_market_link as M
print(json.dumps(M.status_report(%(db)r), ensure_ascii=False))
"""


def main():
    WORK.mkdir(parents=True, exist_ok=True)
    db = WORK / "base.db"
    shutil.copy2(BAK / "rec_live_pre.db", db)
    # 변경 전 모듈은 자기 폴더(backup)를 먼저 보게 한다. 새 모듈은 research 를 먼저 본다.
    out = {"db": str(db), "now": NOW,
           "now_iso": datetime.fromtimestamp(NOW, KST).strftime("%Y-%m-%dT%H:%M:%S")}
    out["before"] = dict(
        daily=_run("old rec_daily_status", DS_CODE % dict(db=str(db), now=NOW), BAK, RES),
        status=_run("old rec_market_link", ST_CODE % dict(db=str(db)), BAK, RES))
    out["after"] = dict(
        daily=_run("new rec_daily_status", DS_CODE % dict(db=str(db), now=NOW), RES, None),
        status=_run("new rec_market_link", ST_CODE % dict(db=str(db)), RES, None))

    def pick_daily(d):
        return dict(one_lines=d["one_lines"],
                    markets={m: dict(category=v["category"], n_candidates=v.get("n_candidates"),
                                     n_ready=v.get("n_ready"), n_eligible=v.get("n_eligible"),
                                     recommendations_24h=v.get("recommendations_24h"),
                                     reason=v.get("reason"))
                             for m, v in d["markets"].items()})

    def pick_status(s):
        return dict(tier_scope=s.get("tier_scope"),
                    recommendations=[r for r in s.get("recommendations", [])],
                    n_rec_by_scope={})

    cmp = dict(before=pick_daily(out["before"]["daily"]), after=pick_daily(out["after"]["daily"]),
               status_before=pick_status(out["before"]["status"]),
               status_after=pick_status(out["after"]["status"]))
    out["comparison"] = cmp
    p = WORK / "before_after.json"
    p.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(cmp, ensure_ascii=False, indent=1)[:5000])
    print("->", p)
    return 0


if __name__ == "__main__":
    sys.exit(main())
