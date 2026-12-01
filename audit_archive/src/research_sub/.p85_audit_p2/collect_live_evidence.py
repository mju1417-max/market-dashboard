#!/usr/bin/env python3
"""배포 후 실제 5분 자동 게시 회차 증거 수집(읽기 전용).

  · `check_heartbeat.log` 의 회차 줄(시각·상태·소요)
  · `dash_fail_streak`
  · GitHub `monitor/latest.json` 커밋 이력(SHA·메시지·시각·URL)
  · 08:30(배포 전) · 08:40(배포 후) 게시물 실측 바이트
"""
from __future__ import annotations

import base64
import json
import urllib.request
from datetime import datetime, timezone, timedelta
from pathlib import Path

WS = Path(__file__).resolve().parents[2]
R = WS / "research"
W = R / ".p85_audit_p2"
KST = timezone(timedelta(hours=9))
HB = WS / "scheduled-actions" / "📊-업비트-전진검증-채점" / "state" / "check_heartbeat.log"
STREAK = HB.parent / "dash_fail_streak"
TOKEN = (R / ".dashboard_pat").read_text(encoding="utf-8").strip()
REPO = "mju1417-max/market-dashboard"


def api(url):
    req = urllib.request.Request(url, headers={"Authorization": f"Bearer {TOKEN}",
                                               "Accept": "application/vnd.github+json",
                                               "User-Agent": "p85-audit-evidence/1.0"})
    with urllib.request.urlopen(req, timeout=20) as r:
        return json.loads(r.read().decode())


def main() -> int:
    rows = []
    for line in HB.read_text(encoding="utf-8", errors="replace").splitlines():
        parts = line.split("\t")
        if len(parts) >= 3 and parts[0][:14] in ("2026-11-25 08:", "2026-11-25 09:"):
            rows.append({"ts_kst": parts[0], "state": parts[1], "elapsed": parts[2]})

    commits = api(f"https://api.github.com/repos/{REPO}/commits?path=monitor/latest.json&per_page=6")
    commit_rows = [{"sha": c["sha"], "sha7": c["sha"][:7], "message": c["commit"]["message"],
                    "committed_at_utc": c["commit"]["author"]["date"], "url": c["html_url"]}
                   for c in commits]

    def blob(ref):
        d = api(f"https://api.github.com/repos/{REPO}/contents/monitor/latest.json?ref={ref}")
        doc = json.loads(base64.b64decode(d["content"]).decode())
        return {"ref": ref, "size": d.get("size"), "sha": d.get("sha"),
                "generated_at": doc.get("generated_at"),
                "has_audit": isinstance(doc.get("audit"), dict),
                "audit_keys": sorted((doc.get("audit") or {}).keys()),
                "audit_published_at": (doc.get("audit") or {}).get("published_at")}

    before = blob("eae68a5b5019f663d1035ffa46862b30d4289e45")   # 08:30 (배포 전)
    after = blob("main")
    out = {
        "generated_at_kst": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
        "heartbeat_0809h": rows,
        "dash_fail_streak": STREAK.read_text().strip() if STREAK.exists() else None,
        "commits": commit_rows,
        "published_before_deploy": before,
        "published_latest": after,
        "size_delta": (None if not (before.get("size") and after.get("size"))
                       else after["size"] - before["size"]),
    }
    W.mkdir(parents=True, exist_ok=True)
    (W / "live_rounds.json").write_text(json.dumps(out, ensure_ascii=False, indent=1) + "\n",
                                        encoding="utf-8")
    print(json.dumps(out, ensure_ascii=False, indent=1)[:2600])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
