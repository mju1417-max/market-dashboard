#!/usr/bin/env python3
"""Zero-credit 5-minute dashboard publisher via GitHub Contents REST API.

Reads `research/.dashboard_pat` and updates `data/status.json` in
`mju1417-max/market-dashboard` (main branch) without needing `git` or
workspace write access. Fails softly (exits 0) so it never breaks `check.sh`.
"""
import base64
import json
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

WORKSPACE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(Path(__file__).resolve().parent))
import export_dashboard_json  # noqa: E402

REPO = "mju1417-max/market-dashboard"
FILE_PATH = "data/status.json"
TOKEN_FILE = WORKSPACE / "research" / ".dashboard_pat"
KST = timezone(timedelta(hours=9))

# Commit identity for every automated snapshot. Without this the Contents API
# stamps the token owner's default (private) email on a public commit forever;
# the noreply address keeps attribution while publishing nothing personal.
COMMIT_AUTHOR = {
    "name": "mju1417-max",
    "email": "mju1417-max@users.noreply.github.com",
}


def api_req(url: str, token: str, method: str = "GET", payload: dict = None, timeout: int = 6):
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
        "User-Agent": "MarketDashboardSync/1.0",
    }
    data = None
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def main() -> int:
    if not TOKEN_FILE.exists():
        return 0
    token = TOKEN_FILE.read_text(encoding="utf-8").strip()
    if not token:
        return 0

    try:
        status = export_dashboard_json.build_status()
        content_str = json.dumps(status, ensure_ascii=False, separators=(",", ":")) + "\n"
        b64 = base64.b64encode(content_str.encode("utf-8")).decode("ascii")

        api_url = f"https://api.github.com/repos/{REPO}/contents/{FILE_PATH}"
        now_str = datetime.now(KST).strftime("%Y-%m-%d %H:%M KST")
        res = None
        last_err = None
        # 409 Conflict = 그 사이 다른 회차/프로세스가 같은 파일을 갱신해 sha 가 낡았다.
        #   30차 P0-E: sha 를 다시 읽어 최대 3회 재시도한다(이 실패가 3회 연속이면 액션 오류로 올라갔다).
        for attempt in range(3):
            cur = api_req(api_url + "?ref=main", token)
            sha = cur.get("sha")
            body = {
                "message": f"Auto snapshot {now_str}",
                "content": b64,
                "branch": "main",
                "author": COMMIT_AUTHOR,
                "committer": COMMIT_AUTHOR,
            }
            if sha:
                body["sha"] = sha
            try:
                res = api_req(api_url, token, method="PUT", payload=body)
                break
            except urllib.error.HTTPError as exc:
                last_err = exc
                if exc.code != 409:
                    raise
                time.sleep(0.4 * (attempt + 1))
        if res is None:
            raise last_err if last_err else RuntimeError("status_push_failed")
        commit_sha = res.get("commit", {}).get("sha", "")[:7]
        print(f"dashboard_api_pushed:{commit_sha}")
        # 27차 Ⅲ장: 같은 회차에 monitor/latest.json 도 갱신한다(내용이 같으면 커밋하지 않음).
        # 30차 P0-E: research 3시장 문서를 반드시 실어 보낸다. 예전에는 인자 없이 호출해
        #   build_latest 의 `research=verification or {}` 가 **매 5분 빈 dict 로 덮어썼다**
        #   (2026-11-20 21:05·21:15 KST GitHub 실조회 research={} 의 원인).
        try:
            import collab_ledger
            research = None
            try:
                import monitor_research_20261120 as MR
                # 31차: 푸시(25초 예산) 안에서는 캐시만 읽고 재계산하지 않는다(재계산은 ②-1 단계 전담).
                research = MR.load_cached()
            except Exception as exc:
                print(f"research_refresh_skip:{type(exc).__name__}", file=sys.stderr)
            out = collab_ledger.push_latest(status, research)
            if out.get("pushed"):
                print(f"collab_latest_pushed:{out.get('commit')}")
            else:
                print(f"collab_latest_skip:{out.get('reason')}")
        except Exception as exc:
            print(f"collab_latest_skip:{type(exc).__name__}", file=sys.stderr)
    except Exception as exc:
        # 27차 P0-F: 실패를 0으로 삼키지 않는다 — check.sh 가 3회 연속일 때만 오류로 올린다.
        print(f"dashboard_api_fail:{type(exc).__name__}:{str(exc)[:160]}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
