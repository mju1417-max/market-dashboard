#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""공개용 축약 보고서(P115·P118·P119·P120·05:24 감사 대조) 게시 — 기존 공개 경로만 쓴다.

사용자 승인 #24977: "GitHub 공개 저장소에 연구 결과·축약본 반영 (임계값 제외)"

원칙
  · 기존 게시 경로(`collab_ledger.push` → `mju1417-max/market-dashboard` main)만 쓴다.
  · **요약만** 올린다: 수치·건수·CI·한계는 싣고, 매매 공식의 구체 임계값·파라미터·종목·가격·
    절대경로·원본 DB 는 싣지 않는다. 게시 전에 금지 토큰 검사를 통과해야 한다.
  · 실패를 0으로 삼키지 않는다. 하나라도 게시·검증에 실패하면 exit 2.

사용
  python3 research/publish_public_research_summaries.py            # 검사 + 요약만(게시 없음)
  python3 research/publish_public_research_summaries.py --push     # 게시 + 되읽어 검증
"""
from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path(__file__).resolve().parent.parent
R = WS / "research"
SRC_DIR = R / "reports" / "public"
STATE_FILE = R / ".public_research_publish_state.json"
KST = timezone(timedelta(hours=9))

# 로컬 파일 → 공개 저장소 경로
FILES = {
    "p115_public_summary_20261129.md": "research/reports/public/p115_public_summary_20261129.md",
    "p118_public_summary_20261129.md": "research/reports/public/p118_public_summary_20261129.md",
    "p119_public_summary_20261129.md": "research/reports/public/p119_public_summary_20261129.md",
    "p120_public_summary_20261129.md": "research/reports/public/p120_public_summary_20261129.md",
    "gpt_20261130_0524_audit_public_summary.md":
        "research/reports/public/gpt_20261130_0524_audit_public_summary.md",
}

# 금지 토큰 — 하나라도 있으면 게시하지 않는다(임계값·파라미터·경로·식별자 노출 방지).
FORBIDDEN = [
    "<WORKSPACE>", "scheduled-actions/", "research/.p", "joblib", ".db ",
    "ret_from_open", "ret60", "ret15", "range_pos", "conds", "thr",
    "PREREG_H60", "hh60", "vratio5", "KR_DROPGAP", "UP_BREAK60", "US_DROPGAP",
    "KR_BREAK_VR25", "KR_PARAB_H72", "KR_INDEXDIP_RANGE", "KR_INDEXDIP_MLP_A",
    "UPBIT_GEN3-", "01713",
]
REQUIRED_SECTION = "공개하지 않은 것"


def _now():
    return datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")


def _collab():
    spec = importlib.util.spec_from_file_location("cl", R / "collab_ledger.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def check(name: str, text: str) -> list:
    problems = []
    low = text
    for tok in FORBIDDEN:
        if tok in low:
            line = next((i + 1 for i, ln in enumerate(text.splitlines()) if tok in ln), None)
            problems.append({"file": name, "token": tok, "line": line})
    if REQUIRED_SECTION not in text:
        problems.append({"file": name, "token": "missing_section", "line": None})
    return problems


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--push", action="store_true")
    args = ap.parse_args(argv)

    out = {"at_kst": _now(), "files": [], "pushed": False, "push": [], "verify": []}
    texts = {}
    problems = []
    for name, repo_path in FILES.items():
        p = SRC_DIR / name
        if not p.exists():
            problems.append({"file": name, "token": "missing_file", "line": None})
            continue
        text = p.read_text(encoding="utf-8")
        texts[name] = text
        problems += check(name, text)
        out["files"].append({"name": name, "repo_path": repo_path,
                             "bytes": len(text.encode("utf-8")),
                             "sha256_16": hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]})
    out["boundary_check"] = {"forbidden_tokens": FORBIDDEN, "problems": problems,
                             "ok": not problems}
    if problems:
        print(json.dumps(out, ensure_ascii=False, indent=1))
        print("BOUNDARY_FAIL — 게시하지 않았다", file=sys.stderr)
        return 2

    if not args.push:
        print(json.dumps(out, ensure_ascii=False, indent=1))
        return 0

    cl = _collab()
    ok = True
    for name, repo_path in FILES.items():
        body = texts[name].encode("utf-8")
        res = cl.push(repo_path, body, "research: public summary %s" % name)
        out["push"].append(res)
        if res.get("pushed"):
            _sha, cur = cl.remote(repo_path)
            equal = (cur == body)
            out["verify"].append({"repo_path": repo_path, "bytes_equal": bool(equal),
                                  "remote_sha": _sha})
            ok = ok and bool(equal)
        elif res.get("reason") == "unchanged":
            out["verify"].append({"repo_path": repo_path, "bytes_equal": True,
                                  "reason": "unchanged"})
        else:
            ok = False
            out["verify"].append({"repo_path": repo_path, "pushed": False,
                                  "reason": res.get("reason")})
    out["pushed"] = all(v.get("bytes_equal") for v in out["verify"])
    STATE_FILE.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    out["state"] = str(STATE_FILE.relative_to(WS))
    print(json.dumps(out, ensure_ascii=False, indent=1))
    if not ok:
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
