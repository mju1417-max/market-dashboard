#!/usr/bin/env python3
"""리허설/운영 분할의 **이어하기** 러너 — 엔진 build_both/finalize 의 체크포인트를 그대로 쓴다.
셸 1회 상한(300초)에 잘려도 build_progress_<tag>.json 의 last_rowid 부터 이어진다.

usage: python3 kr_split_resume_20261202.py --mode rehearsal --keep-days 4 [--finalize]
"""
import argparse
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path("/workspace")
KST = timezone(timedelta(hours=9))
KR_STATE = ROOT / "scheduled-actions" / "🇰🇷-한국주식-패턴-분석" / "state"
WORK = ROOT / "research" / ".kr_split_20261202"
sys.path.insert(0, str(ROOT / "research" / "p82_track_a"))
import kr_db_split as SPLIT  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--mode", choices=("rehearsal", "prod"), required=True)
ap.add_argument("--keep-days", type=int, default=4)
ap.add_argument("--finalize", action="store_true")
a = ap.parse_args()

state = (WORK / "rehearsal" / "state") if a.mode == "rehearsal" else KR_STATE
SPLIT.KR, SPLIT.LIVE, SPLIT.ARCH, SPLIT.OUT = state, state / "kr_1m.db", state / "archive", WORK
SPLIT.PROGRESS = WORK / ("build_progress_%s.json" % a.mode)
state_path = WORK / ("split_state_%s.json" % a.mode)

if a.finalize:
    res = SPLIT.finalize(str(state_path))
    print(json.dumps({k: res.get(k) for k in ("stamp", "cutoff_kst", "arch_mib", "final_mib",
                                              "live_after_mib", "swapped", "elapsed_s")},
                     ensure_ascii=False))
    print(json.dumps(res.get("checks"), ensure_ascii=False, indent=1)[:3000])
else:
    r = SPLIT.apply(a.keep_days, build_only=True, state_path=str(state_path))
    if r.get("skipped"):
        print("SKIP", json.dumps(r, ensure_ascii=False)[:500])
    else:
        p = json.loads(Path(SPLIT.PROGRESS).read_text())
        print("built/resumed", json.dumps({k: p.get(k) for k in
                                           ("last_rowid", "n_old", "n_new", "done",
                                            "receipts_done", "fetchlog_done")}, ensure_ascii=False))
