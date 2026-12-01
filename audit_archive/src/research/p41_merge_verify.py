#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p41_merge_verify.py — 41차 검증 파트 JSON 들을 하나의 회귀 결과로 합친다.

`research/test_results/p41_part_*.json` (verify_p41_checkpoint / verify_p41_fingerprint 가 남긴 것)을
읽어 테스트 단위로 합치고, 코드 지문(수정 파일 sha)과 함께 `verify_41st_20261121.json` 으로 저장한다.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import time
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
TR = RES / "test_results"
FILES = {
    "P0-B/A": "p41_part_A0.json",
    "P0-B/E-1": "p41_part_A1.json",
    "P0-B/E-2": "p41_part_A23.json",
    "P0-B/E-3": "p41_part_A4G.json",
    "P0-B/B": "p41_part_B.json",
    "P0-B/C": "p41_part_C1.json",
    "P0-B/C2": "p41_part_C2.json",
    "P0-B/D": "p41_part_D.json",
    "P1-A": "p41_part_diag.json",
    "P1-B/1-3": "p41_part_fp.json",
    "P1-B/4-5": "p41_part_fp45.json",
    "P1-B/통합": "p41_part_fp_engine.json",
    "P1-C": "p41_part_monitor.json",
}
CODE = ["research/generation_rotation.py", "research/auto_researcher.py", "research/sqlite_diag.py",
        "research/failure_hypothesis.py", "research/shadow_engine.py", "research/monitor_research_20261120.py",
        "research/verify_p41_checkpoint.py", "research/verify_p41_fingerprint.py",
        "research/p41_fault_child.py", "research/p41_rotation_24h_report.py",
        "research/p41_us_queue_compare.py",
        "scheduled-actions/🔬-자가발전-패턴-연구/check.sh"]


def sha(p):
    try:
        return hashlib.sha1(Path(WS / p).read_bytes()).hexdigest()[:12]
    except Exception:
        return None


def main(argv=None):
    ap = argparse.ArgumentParser(description="41차 검증 결과 합치기")
    ap.add_argument("--json", default=str(TR / "verify_41st_20261121.json"))
    a = ap.parse_args(argv)
    tests, parts, missing = [], {}, []
    for part, fn in FILES.items():
        p = TR / fn
        if not p.exists():
            missing.append(fn)
            continue
        d = json.loads(p.read_text(encoding="utf-8"))
        parts[part] = dict(file=fn, ok=d.get("ok"), passed=d.get("passed"), total=d.get("total"),
                           at=d.get("at"), sec=d.get("sec"))
        for t in d.get("tests") or []:
            tests.append(dict(part=part, test=t.get("test"), ok=t.get("ok"), detail=t.get("detail")))
    passed = sum(1 for t in tests if t["ok"])
    doc = dict(engine="verify_41st", at=time.strftime("%Y-%m-%d %H:%M:%S"),
               ok=(passed == len(tests) and not missing), passed=passed, total=len(tests),
               failed=[t["test"] for t in tests if not t["ok"]], missing_files=missing,
               parts=parts, tests=tests,
               code_sha={p: sha(p) for p in CODE},
               scope=("운영 원장은 backup API 스냅숏·읽기전용으로만 사용. 장애는 SIGKILL 자식 프로세스로 주입. "
                      "US 큐 비교는 코드·예산 변경 없이 측정·시뮬레이션만."))
    out = Path(a.json)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(doc, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    print(json.dumps(dict(ok=doc["ok"], passed=passed, total=len(tests), failed=doc["failed"],
                          missing=missing, saved=str(out)), ensure_ascii=False))
    return 0 if doc["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
