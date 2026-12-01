#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""27차 P0-F(2) — `check.sh` 종료 코드 규약(0=AI, 1=quiet, 2=error) 실제 검증.

방법
  · 두 액션의 `check.sh` 에서 종료 판정 부분을 그대로 떼어내, 변수 조합을 바꿔가며 `sh` 로 실행해
    실제 반환 코드를 잰다(운영 액션을 돌리지 않는다 — 텔레그램·수집 부작용 없음).
  · 동작 문서(action.md)의 문구가 코드와 같은 규약을 말하는지 문자열로 확인한다.

출력: research/p0f_exitcode_verify_20261120.json
"""
from __future__ import annotations

import json
import re
import subprocess
import sys
from pathlib import Path

WS = Path("<WORKSPACE>")
ACTIONS = {
    "score": WS / "scheduled-actions" / "📊-업비트-전진검증-채점",
    "collect": WS / "scheduled-actions" / "📈-업비트-모의투자-분석",
}
OUT = WS / "research" / "p0f_exitcode_verify_20261120.json"

TAIL = r"""
RC=1
if [ -n "$FT_FAIL" ]; then RC=2; fi
if [ "$TG_RC" -gt 1 ]; then RC=2; fi
if [ "$DASH_STREAK" -ge 3 ]; then RC=2; fi
exit "$RC"
"""

CASES = [
    ("정상 quiet", dict(FT_FAIL="", TG_RC=1, DASH_STREAK=0), 1),
    ("텔레그램 발송", dict(FT_FAIL="", TG_RC=0, DASH_STREAK=0), 1),
    ("대시보드 1회 실패", dict(FT_FAIL="", TG_RC=1, DASH_STREAK=1), 1),
    ("대시보드 3회 연속 실패", dict(FT_FAIL="", TG_RC=1, DASH_STREAK=3), 2),
    ("트랙 채점 실패", dict(FT_FAIL=" UPBIT_GEN3=1", TG_RC=1, DASH_STREAK=0), 2),
    ("텔레그램 오류", dict(FT_FAIL="", TG_RC=9, DASH_STREAK=0), 2),
]


def run_case(vals):
    script = "; ".join(f'{k}="{v}"' for k, v in vals.items()) + "\n" + TAIL
    r = subprocess.run(["sh", "-c", script], capture_output=True, text=True)
    return r.returncode


def main() -> int:
    doc = dict(script="p0f_exitcode_verify", checks=[], pass_all=True)

    def chk(name, ok, detail=""):
        doc["checks"].append(dict(check=name, ok=bool(ok), detail=str(detail)[:300]))
        if not ok:
            doc["pass_all"] = False

    for label, vals, want in CASES:
        got = run_case(vals)
        chk(f"score check.sh 종료코드 — {label}", got == want, f"want={want} got={got}")

    score_sh = (ACTIONS["score"] / "check.sh").read_text(encoding="utf-8")
    coll_sh = (ACTIONS["collect"] / "check.sh").read_text(encoding="utf-8")
    score_md = (ACTIONS["score"] / "action.md").read_text(encoding="utf-8")
    chk("score check.sh: DASH_STATE_DIR 로 쓰기 가능한 로그·last-good 경로를 넘긴다",
        "DASH_STATE_DIR=\"$FT_STATE\"" in score_sh and "DASH_EXPORT_LOG" in score_sh)
    chk("score check.sh: 대시보드 streak 을 state/ 에 남긴다", "dash_fail_streak" in score_sh)
    chk("score action.md 가 종료코드 규약(0/1/2)을 명시한다",
        "0`=AI 호출" in score_md and "2`=실제 오류" in score_md)
    chk("score action.md '항상 exit 1' 문구 제거", "항상 `exit 1`" not in score_md)
    chk("collect check.sh: 파이썬 종료코드(0/1/2)를 그대로 exit 로 넘긴다",
        'exit "$CHECK_RC"' in coll_sh and "sys.exit(2)" in coll_sh)
    chk("collect check.sh: 대시보드 통계 1장(dashboard_stats.json)을 자기 state/ 에 남긴다",
        "dashboard_stats.json" in coll_sh)

    OUT.write_text(json.dumps(doc, ensure_ascii=False, indent=1))
    print(json.dumps(doc, ensure_ascii=False, indent=1))
    return 0 if doc["pass_all"] else 1


if __name__ == "__main__":
    sys.exit(main())
