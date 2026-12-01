#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""DDEV-20261127-01 게시 — 공개 대시보드(Contents API) + 비공개 연구 저장소(로컬 커밋).

공개: `monitor/daily_dev_latest.json` (집계·상태만; 종목·가격·전략 임계값 없음)
비공개: `research/reports/gpt_91st_daily_dev_20261127.md`,
        `research/evaluation_summaries/daily_dev_latest.json`,
        `research/evaluation_summaries/gpt_91st_daily_dev_20261127.json`,
        `research/test_results/verify_p92_daily_dev_20261127.json`
기존 `monitor/latest.json` 은 건드리지 않는다(다른 트랙이 게시 중).

사용: python3 research/publish_daily_dev.py [--dry]
"""
from __future__ import annotations

import base64
import json
import os
import subprocess
import sys
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

WS = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
KST = timezone(timedelta(hours=9))
REPO = "mju1417-max/market-dashboard"
TOKEN_FILE = os.path.join(WS, "research", ".dashboard_pat")
AUTHOR = {"name": "mju1417-max", "email": "mju1417-max@users.noreply.github.com"}
PRIVATE = os.path.join(WS, "market-research-private")
OUT = os.path.join(WS, "research", "evaluation_summaries", "daily_dev_publish_20261127.json")

FILES = {
    "monitor/daily_dev_latest.json": os.path.join(WS, "monitor", "daily_dev_latest.json"),
}
PRIV_FILES = [
    ("research/reports/gpt_91st_daily_dev_20261127.md",
     os.path.join(WS, "research", "reports", "gpt_91st_daily_dev_20261127.md")),
    ("research/evaluation_summaries/daily_dev_latest.json",
     os.path.join(WS, "research", "evaluation_summaries", "daily_dev_latest.json")),
    ("research/evaluation_summaries/gpt_91st_daily_dev_20261127.json",
     os.path.join(WS, "research", "evaluation_summaries", "gpt_91st_daily_dev_20261127.json")),
    ("research/test_results/verify_p92_daily_dev_20261127.json",
     os.path.join(WS, "research", "test_results", "verify_p92_daily_dev_20261127.json")),
]


def api(url, token, method="GET", payload=None, timeout=15):
    headers = {"Authorization": "Bearer %s" % token,
               "Accept": "application/vnd.github+json",
               "X-GitHub-Api-Version": "2022-11-28",
               "User-Agent": "PickleDailyDev/1.0"}
    data = None
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8"))


def push_public(dry=False):
    token = open(TOKEN_FILE, encoding="utf-8").read().strip()
    out = {}
    for path, local in FILES.items():
        content = open(local, encoding="utf-8").read()
        b64 = base64.b64encode(content.encode("utf-8")).decode("ascii")
        url = "https://api.github.com/repos/%s/contents/%s" % (REPO, path)
        try:
            cur = api(url + "?ref=main", token)
            sha = cur.get("sha")
        except urllib.error.HTTPError as exc:
            if exc.code != 404:
                raise
            sha = None
        body = {"message": "daily dev: DDEV-20261127-01 순위 검증 요약 (UP)",
                "content": b64, "branch": "main", "author": AUTHOR, "committer": AUTHOR}
        if sha:
            body["sha"] = sha
        if dry:
            out[path] = {"dry": True, "sha_before": sha, "bytes": len(content)}
            continue
        res = api(url, token, method="PUT", payload=body)
        out[path] = {"commit": (res.get("commit") or {}).get("sha"),
                     "html": (res.get("commit") or {}).get("html_url"),
                     "sha_before": sha}
        print("public_pushed", path, out[path]["commit"])
    return out


def commit_private(dry=False):
    if not os.path.isdir(os.path.join(PRIVATE, ".git")):
        return {"ok": False, "reason": "private_repo_missing"}
    copied = []
    for rel, local in PRIV_FILES:
        dst = os.path.join(PRIVATE, rel)
        os.makedirs(os.path.dirname(dst), exist_ok=True)
        data = open(local, "rb").read()
        if (not os.path.exists(dst)) or open(dst, "rb").read() != data:
            if not dry:
                with open(dst, "wb") as f:
                    f.write(data)
            copied.append(rel)
    if dry:
        return {"ok": True, "dry": True, "would_change": copied}
    subprocess.run(["git", "add", "-A"] + [r for r in [x[0] for x in PRIV_FILES]], cwd=PRIVATE,
                   capture_output=True, text=True)
    staged = subprocess.run(["git", "status", "--porcelain"], cwd=PRIVATE,
                            capture_output=True, text=True).stdout.strip()
    if not staged:
        log = subprocess.run(["git", "log", "-1", "--format=%H"], cwd=PRIVATE,
                             capture_output=True, text=True).stdout.strip()
        return {"ok": True, "changed": False, "head": log}
    msg = ("daily dev DDEV-20261127-01: UP 제때 관측 후보 순위 검증\n\n"
           "- 창 2026-11-21~26, timely 후보 1,942건, 고유 급등 724건, 예산 20건/일\n"
           "- Recall@20: GAP_RS 3.31% > R1_BASE 3.04% > GAP 2.35% > LGBM 1.80% > RANDOM 1.24% > FIFO 0.69%\n"
           "- 양성거래 AUC 0.489~0.531(무작위 수준), 전 팔 CI 0 포함 -> INCONCLUSIVE\n"
           "- 병목: 탐지 60.1% / 수신 27.1% / 예산 9.3%\n")
    c = subprocess.run(["git", "commit", "-m", msg], cwd=PRIVATE, capture_output=True, text=True)
    head = subprocess.run(["git", "log", "-1", "--format=%H"], cwd=PRIVATE,
                          capture_output=True, text=True).stdout.strip()
    remotes = subprocess.run(["git", "remote", "-v"], cwd=PRIVATE, capture_output=True,
                             text=True).stdout.strip()
    pushed = None
    if remotes:
        p = subprocess.run(["git", "push", "origin", "HEAD:main"], cwd=PRIVATE,
                           capture_output=True, text=True)
        pushed = {"rc": p.returncode, "out": (p.stdout + p.stderr)[:300]}
    return {"ok": c.returncode == 0, "changed": True, "files": copied, "head": head,
            "commit_out": (c.stdout + c.stderr).strip()[:300], "remote": bool(remotes),
            "push": pushed}


def main(argv=None):
    dry = "--dry" in (argv or sys.argv[1:])
    doc = {"task_id": "DDEV-20261127-01",
           "at_kst": datetime.now(KST).isoformat(timespec="seconds"),
           "public": push_public(dry), "private": commit_private(dry)}
    if not dry:
        with open(OUT, "w", encoding="utf-8") as f:
            json.dump(doc, f, ensure_ascii=False, indent=1)
    print(json.dumps(doc, ensure_ascii=False, indent=1)[:2000])
    return 0


if __name__ == "__main__":
    sys.exit(main())
