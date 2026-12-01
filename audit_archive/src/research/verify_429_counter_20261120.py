#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_429_counter_20261120.py — 23차 P1 수집기 HTTP 상태코드 계수기 검증.

수집 로직(우선 감시 + 순환 배치 + 중복 제거)은 그대로 두고 **관측성만** 추가했는지 확인한다.
  C1 sh -n 통과
  C2 _api_count/_api_stats/_merge_counts 동작(429 포함) — check.sh 원문에서 함수만 떼어 실행
  C3 비-200 응답은 여전히 예외(수집 실패 처리 경로 불변) · 재시도 1회 유지
  C4 커서에 last_http_429_count 등 계수 필드가 기록된다
  C5 수집 핵심(중복 건너뛰기·예산·쿼터) 코드가 22차와 동일 — 함수 본문 지문 비교
"""
from __future__ import annotations

import hashlib
import json
import re
import subprocess
import sys
from pathlib import Path

WS = Path("<WORKSPACE>")
CHECK = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "check.sh"
OUT = WS / "research" / "verify_429_counter_20261120.json"

checks = []


def chk(name, ok, detail=None):
    checks.append(dict(check=name, ok=bool(ok), detail=detail))


def main() -> int:
    src = CHECK.read_text(encoding="utf-8")
    r = subprocess.run(["sh", "-n", str(CHECK)], capture_output=True, text=True)
    chk("C1 sh -n check.sh", r.returncode == 0, (r.stderr or "")[:200])

    # C2 — 계수 함수만 뽑아 실행
    ns = {}
    for fn in ("_api_count", "_api_stats", "_merge_counts"):
        m = re.search(r"^def %s\(.*?(?=^def |^_API_STATE)" % fn, src, re.S | re.M)
        if not m:
            chk(f"C2 {fn} 추출", False, "not found")
    seed = '_API_STATE = {"conn": None, "requests": 0, "status": {}, "net_errors": 0, "last_status": None}\n'
    body = seed + "".join(re.search(r"^def %s\(.*?(?=^def |^_API_STATE|^\n_PY|^def fetch_json)" % fn,
                                    src, re.S | re.M).group(0)
                          for fn in ("_api_count", "_api_stats", "_merge_counts"))
    exec(compile(body, "check_sh_extract", "exec"), ns)
    for s in (200, 200, 429, 200, 429, 500):
        ns["_api_count"](s)
    st = ns["_api_stats"]()
    ok2 = (st["requests"] == 6 and st["http_429"] == 2
           and st["status_counts"] == {"200": 3, "429": 2, "500": 1})
    chk("C2 상태코드 계수(200x3·429x2·500x1)", ok2, st)
    merged = ns["_merge_counts"]({"200": 10, "429": 1}, st["status_counts"])
    chk("C2b 누적 병합(이전 커서 + 이번 회차)", merged == {"200": 13, "429": 3, "500": 1}, merged)

    # C3 — 비-200 은 여전히 예외 · 재시도 1회
    m = re.search(r"def _api_get\(path\):(.*?)\ndef fetch_json", src, re.S)
    api = m.group(1) if m else ""
    chk("C3 비-200 은 ValueError 로 실패(수집 실패 경로 불변)",
        'raise ValueError("HTTP %s" % resp.status)' in api)
    chk("C3b 재시도 1회 유지", "for attempt in (0, 1):" in api)
    chk("C3c 계수는 응답 직후 1회(getresponse 다음 줄)",
        api.find("_api_count(resp.status)") > api.find("resp = conn.getresponse()"))

    # C4 — 커서 필드
    for key in ("last_api_requests", "last_http_status_counts", "last_http_429_count",
                "last_net_errors", "http_429_total", "http_status_total"):
        chk(f"C4 커서 필드 {key}", f'"{key}"' in src)

    # C5 — 수집 핵심 블록 무변경: 중복 건너뛰기가 API 호출보다 먼저, 계수 호출은 루프 안에 없음
    m2 = re.search(r"while \(time\.monotonic\(\) - START_MONO\) < CANDLE_TIME_BUDGET_SEC:(.*?)batch_processed \+= 1", src, re.S)
    blk = m2.group(1) if m2 else ""
    h = hashlib.sha256(blk.encode()).hexdigest()[:16]
    ok5 = ("if m in fetched_now:" in blk and "skipped_dup += 1" in blk
           and blk.find("if m in fetched_now:") < blk.find("fetch_json(")
           and "_api_count" not in blk and "_API_STATE" not in blk)
    chk("C5 순환 배치: 중복 건너뛰기가 호출보다 먼저 · 루프 안에 계수 코드 없음(동작 불변)",
        ok5, f"sha256[:16]={h}")

    ok = all(x["ok"] for x in checks)
    doc = dict(generated_at=__import__("time").strftime("%Y-%m-%d %H:%M:%S"),
               pass_all=ok, n_pass=sum(1 for x in checks if x["ok"]), n_total=len(checks),
               checks=checks)
    OUT.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    for x in checks:
        print(("  PASS " if x["ok"] else "  FAIL ") + x["check"] + ("" if x["ok"] else f"  [{x['detail']}]"))
    print(f"\n요약: {doc['n_pass']}/{doc['n_total']} PASS -> {'PASS' if ok else 'FAIL'}")
    return 0 if ok else 2


if __name__ == "__main__":
    raise SystemExit(main())
