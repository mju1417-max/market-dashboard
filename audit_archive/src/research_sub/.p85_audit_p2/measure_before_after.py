#!/usr/bin/env python3
"""제85차 GitHub 자동감사 2단계 — 적용 전/후 동일 조건 실측.

같은 status·같은 research 캐시로 두 번 빌드한다.
  before = `audit` 블록을 뺀 문서(종전 게시물과 같은 바이트)
  after  = `audit` 블록을 넣은 문서(이번 구현)
GitHub 요청·업로드 바이트는 push_dashboard_api.main() 을 **네트워크 없이** 돌려
api 함수만 가로채서 센다(실제 커밋 없음).
"""
from __future__ import annotations

import base64
import json
import os
import sys
import time
from pathlib import Path

WS = Path(__file__).resolve().parents[2]
R = WS / "research"
sys.path.insert(0, str(R))
os.environ.setdefault("DASH_STATE_DIR",
                      str(WS / "scheduled-actions" / "📊-업비트-전진검증-채점" / "state"))

import export_dashboard_json as E          # noqa: E402
import collab_ledger as C                  # noqa: E402
import push_dashboard_api as P             # noqa: E402
import github_audit_summary as A           # noqa: E402

OUT = R / ".p85_audit_p2" / "measure_before_after.json"


def _stats_doc(doc: dict) -> dict:
    body = json.dumps(doc, ensure_ascii=False, indent=1) + "\n"
    return {"bytes": len(body.encode("utf-8")),
            "json_keys": len(doc),
            "audit_keys": len((doc.get("audit") or {}) if isinstance(doc.get("audit"), dict) else {})}


def main() -> int:
    t = time.perf_counter()
    status = E.build_status()
    build_status_s = round(time.perf_counter() - t, 3)
    research, cname = C._load_research_cache()

    # ── before: audit 없는 종전 경로 (build() 를 빈 dict 로 대체)
    orig_build = A.build
    A.build = lambda *a, **k: {}
    try:
        tb = []
        for _ in range(3):
            t = time.perf_counter()
            doc_old = C.build_latest(status, research)
            tb.append(time.perf_counter() - t)
        old = _stats_doc(doc_old)
    finally:
        A.build = orig_build
    old.update(build_latest_s_min=round(min(tb), 4), build_latest_s_mean=round(sum(tb) / len(tb), 4))

    # ── after: audit 포함
    ta = []
    for _ in range(3):
        t = time.perf_counter()
        doc_new = C.build_latest(status, research)
        ta.append(time.perf_counter() - t)
    new = _stats_doc(doc_new)
    new.update(build_latest_s_min=round(min(ta), 4), build_latest_s_mean=round(sum(ta) / len(ta), 4))

    # ── 네트워크 없는 게시 시뮬레이션: api 함수만 기록기로 교체
    def run_push(with_audit: bool):
        calls = []
        uploaded = {"bytes_total": 0, "by_path": {}}

        def fake_api(url, token, method="GET", payload=None, timeout=8):
            calls.append((method, url.split("/contents/")[-1]))
            if method == "PUT":
                n = len(base64.b64decode(payload["content"]))
                uploaded["bytes_total"] += n
                path = url.split("/contents/")[-1]
                uploaded["by_path"][path] = n
                return {"commit": {"sha": "0" * 40}}
            return {"sha": "f" * 40, "content": base64.b64encode(b"{}").decode()}

        def fake_api_req(url, token, method="GET", payload=None, timeout=6):
            calls.append((method, url.split("/contents/")[-1]))
            if method == "PUT":
                n = len(payload["content"].encode())
                uploaded["bytes_total"] += n
                path = url.split("/contents/")[-1]
                uploaded["by_path"][path] = n
                return {"commit": {"sha": "0" * 40}}
            return {"sha": "f" * 40, "content": base64.b64encode(b"{}").decode()}

        o_api, o_req = C.api, P.api_req
        C.api, P.api_req = fake_api, fake_api_req
        if not with_audit:
            A.build = lambda *a, **k: {}
        try:
            t = time.perf_counter()
            rc = P.main()
            elapsed = round(time.perf_counter() - t, 3)
        finally:
            C.api, P.api_req = o_api, o_req
            A.build = orig_build
        gets = sum(1 for m, _ in calls if m == "GET")
        puts = sum(1 for m, _ in calls if m == "PUT")
        return {"rc": rc, "api_calls": len(calls), "get": gets, "put": puts,
                "uploaded_bytes": uploaded["bytes_total"],
                "uploaded_by_path": uploaded["by_path"], "elapsed_s": elapsed,
                "calls": calls}

    before_push = run_push(False)
    after_push = run_push(True)

    out = {
        "generated_at_kst": time.strftime("%Y-%m-%dT%H:%M:%S+09:00"),
        "research_cache": cname,
        "build_status_s": build_status_s,
        "before": {"doc": old, "push": before_push},
        "after": {"doc": new, "push": after_push},
        "delta": {
            "doc_bytes": new["bytes"] - old["bytes"],
            "doc_bytes_pct": round((new["bytes"] - old["bytes"]) / old["bytes"] * 100, 2),
            "build_latest_s_mean": round(new["build_latest_s_mean"] - old["build_latest_s_mean"], 4),
            "api_calls": after_push["api_calls"] - before_push["api_calls"],
            "uploaded_bytes": after_push["uploaded_bytes"] - before_push["uploaded_bytes"],
            "push_elapsed_s": round(after_push["elapsed_s"] - before_push["elapsed_s"], 3),
            "ai_calls": 0,
            "handoffs": 0,
        },
        "note": ("같은 status·같은 research 캐시. 네트워크 없음(api 함수 기록기) — 실제 커밋 없음. "
                 "before 는 audit 키를 뺀 문서 = 종전 게시물과 같은 바이트 구성."),
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(out, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
    print(json.dumps(out["delta"], ensure_ascii=False, indent=1))
    print("before:", json.dumps({"doc": old, "push": {k: v for k, v in before_push.items() if k != "calls"}},
                                ensure_ascii=False))
    print("after :", json.dumps({"doc": new, "push": {k: v for k, v in after_push.items() if k != "calls"}},
                                ensure_ascii=False))
    print("saved:", OUT)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
