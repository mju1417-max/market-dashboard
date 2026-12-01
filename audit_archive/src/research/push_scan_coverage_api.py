#!/usr/bin/env python3
"""3시장 스캔 커버리지 사본을 공개 저장소에 게시 (97차 0031 C, 2026-11-28).

`📊-업비트-전진검증-채점/check.sh` ⓪-2 가 15분 TTL 로 만드는
`state/scan_coverage_latest.json`(경량 모드)을 GitHub Contents API 로
`mju1417-max/market-dashboard` 의 `research/scan_coverage_latest.json` 에 올린다.

왜 파일을 따로 올리나
  · 감사(0031)는 `scan_coverage_latest.json` 이 **11-27 11:47 이후 갱신되지 않은 것**을 지적했다.
    그 값을 쓰는 정본은 예약 check 샌드박스에서 쓸 수 없고(research/ 읽기전용), 유일한 작성자가
    📉-스캔-커버리지-감시 의 **열린 실행**뿐이라 정상인 날에는 영원히 갱신되지 않았다.
  · 공개물(monitor/latest.json·data/status.json)의 `markets.*.scan_coverage` 가 같은 사본을 읽으므로,
    파일 자체를 게시하면 소비자가 값과 출처(`producer.mode`·`as_of`)를 함께 볼 수 있다.

경계
  · 읽는 것은 이 액션 state/ 사본 1개. DB 를 열지 않는다(추가 비용 0).
  · 내용이 같으면 커밋하지 않는다(`unchanged`).
  · 어떤 실패도 check.sh 를 깨지 않는다 — 호출부가 `|| true` 로 받고, 종료코드는 0/2 만 쓴다.
"""
from __future__ import annotations

import argparse
import base64
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

WORKSPACE = Path(__file__).resolve().parent.parent
REPO = "mju1417-max/market-dashboard"
REPO_PATH = "research/scan_coverage_latest.json"
TOKEN_FILE = WORKSPACE / "research" / ".dashboard_pat"
COMMIT_AUTHOR = {"name": "mju1417-max", "email": "mju1417-max@users.noreply.github.com"}


def api_req(url, token, method="GET", payload=None, timeout=6):
    headers = {"Authorization": f"Bearer {token}",
               "Accept": "application/vnd.github+json",
               "X-GitHub-Api-Version": "2022-11-28",
               "User-Agent": "ScanCoverageSync/1.0"}
    data = None
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--state-dir", default=None,
                    help="scan_coverage_latest.json 사본이 있는 디렉터리(기본: research)")
    ap.add_argument("--path", default=REPO_PATH, help="저장소 경로")
    a = ap.parse_args(argv)

    src = Path(a.state_dir or (WORKSPACE / "research")) / "scan_coverage_latest.json"
    try:
        doc = json.loads(src.read_text(encoding="utf-8"))
    except Exception as exc:
        print(f"scan_cov_skip:read:{type(exc).__name__}", file=sys.stderr)
        return 0
    if not isinstance(doc, dict) or not isinstance(doc.get("markets"), dict):
        print("scan_cov_skip:schema", file=sys.stderr)
        return 0
    if not TOKEN_FILE.exists():
        print("scan_cov_skip:no_token", file=sys.stderr)
        return 0
    token = TOKEN_FILE.read_text(encoding="utf-8").strip()
    if not token:
        print("scan_cov_skip:no_token", file=sys.stderr)
        return 0

    body_bytes = (json.dumps(doc, ensure_ascii=False, indent=1) + "\n").encode("utf-8")
    url = f"https://api.github.com/repos/{REPO}/contents/{a.path}"
    as_of = str(doc.get("as_of") or "")[:19]
    last = None
    for attempt in range(3):
        try:
            cur = {}
            try:
                cur = api_req(url + "?ref=main", token)
            except urllib.error.HTTPError as exc:
                if exc.code != 404:      # 404 = 아직 파일 없음 → 새로 만든다
                    raise
            if cur.get("content"):
                if base64.b64decode(cur["content"]) == body_bytes:
                    print("scan_cov_unchanged")
                    return 0
            payload = {"message": f"scan_coverage: {as_of} KST",
                       "content": base64.b64encode(body_bytes).decode("ascii"),
                       "branch": "main", "author": COMMIT_AUTHOR, "committer": COMMIT_AUTHOR}
            if cur.get("sha"):
                payload["sha"] = cur["sha"]
            res = api_req(url, token, method="PUT", payload=payload)
            print(f"scan_cov_pushed:{(res.get('commit') or {}).get('sha', '')[:7]}")
            return 0
        except urllib.error.HTTPError as exc:
            last = exc
            if exc.code != 409:          # 409 = 그 사이 다른 회차가 커밋 — sha 다시 읽어 재시도
                print(f"scan_cov_fail:http_{exc.code}", file=sys.stderr)
                return 2
            time.sleep(0.4 * (attempt + 1))
        except Exception as exc:          # 네트워크·시간 초과 — 게시 실패는 check 를 깨지 않는다
            print(f"scan_cov_fail:{type(exc).__name__}", file=sys.stderr)
            return 2
    print(f"scan_cov_fail:http_{getattr(last, 'code', '?')}", file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main())
