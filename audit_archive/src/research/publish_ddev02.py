#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""DDEV-20261127-02 게시 — 공개 대시보드(Contents API) + 비공개 연구 저장소(로컬 커밋).

공개: `monitor/daily_dev_latest.json` (집계·상태만; 종목·가격·전략 임계값 없음)
비공개: 보고서 · 백데이터 · 전용 요약 · 검증 결과 · 사전 고정 규칙 · 평가

`monitor/latest.json` 의 `audit.daily_dev` 는 기존 게시기(`research/collab_ledger.py --push-latest`)가
`daily_dev_latest.json` 을 읽어 채운다(이 스크립트는 건드리지 않는다).

사용: python3 research/publish_ddev02.py [--dry]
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
OUT = os.path.join(WS, "research", "evaluation_summaries", "daily_dev_publish_20261127_ddev02.json")
TASK = "DDEV-20261127-02"

FILES = {
    "monitor/daily_dev_latest.json": os.path.join(WS, "monitor", "daily_dev_latest.json"),
}
PRIV_FILES = [
    ("research/reports/gpt_92nd_ddev02_reeval_20261127.md",
     os.path.join(WS, "research", "reports", "gpt_92nd_ddev02_reeval_20261127.md")),
    ("research/evaluation_summaries/gpt_92nd_ddev02_reeval_20261127.json",
     os.path.join(WS, "research", "evaluation_summaries", "gpt_92nd_ddev02_reeval_20261127.json")),
    ("research/evaluation_summaries/daily_dev_latest.json",
     os.path.join(WS, "research", "evaluation_summaries", "daily_dev_latest.json")),
    ("research/.p93_watch/spec.json", os.path.join(WS, "research", ".p93_watch", "spec.json")),
    ("research/.p93_watch/eval.json", os.path.join(WS, "research", ".p93_watch", "eval.json")),
    ("research/.p93_watch/random_fix.json", os.path.join(WS, "research", ".p93_watch", "random_fix.json")),
    ("research/test_results/verify_p93_ddev02_20261127.json",
     os.path.join(WS, "research", "test_results", "verify_p93_ddev02_20261127.json")),
]


def api(url, token, method="GET", payload=None, timeout=20):
    headers = {"Authorization": "Bearer %s" % token,
               "Accept": "application/vnd.github+json",
               "X-GitHub-Api-Version": "2022-11-28",
               "User-Agent": "PickleDailyDev92/1.0"}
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
        if sha and cur.get("content"):
            try:
                if base64.b64decode(cur["content"]).decode("utf-8") == content:
                    out[path] = {"unchanged": True, "sha_before": sha}
                    continue
            except Exception:
                pass
        body = {"message": "daily dev: DDEV-20261127-02 관찰목록 재평가 요약 (UP)",
                "content": b64, "branch": "main", "author": AUTHOR, "committer": AUTHOR}
        if sha:
            body["sha"] = sha
        if dry:
            out[path] = {"dry": True, "sha_before": sha, "bytes": len(content)}
            continue
        res = api(url, token, method="PUT", payload=body)
        out[path] = {"commit": ((res.get("commit") or {}).get("sha") or "")[:40],
                     "html": (res.get("commit") or {}).get("html_url"), "sha_before": sha}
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
    subprocess.run(["git", "add", "-A"] + [r[0] for r in PRIV_FILES], cwd=PRIVATE,
                   capture_output=True, text=True)
    staged = subprocess.run(["git", "status", "--porcelain"], cwd=PRIVATE,
                            capture_output=True, text=True).stdout.strip()
    if not staged:
        head = subprocess.run(["git", "log", "-1", "--format=%H"], cwd=PRIVATE,
                              capture_output=True, text=True).stdout.strip()
        return {"ok": True, "changed": False, "head": head}
    msg = ("daily dev DDEV-20261127-02: UP 관찰목록 재평가·91차 정정\n\n"
           "- 사전 고정(spec 08:01, PREREG-v1) 후 평가: 창 2026-11-21~26, 급등 724건, 예산 20건/일\n"
           "- Recall@20 기존 3.04%(22) vs 관찰목록 2.07%(15) / TTL180 2.35%(17)\n"
           "- 60분 이전 후보만 있던 340사건 신규 포착 6건(기존 0) · 추가 오탐 105건(손익 +0.02%)\n"
           "- 게이트 3/4 미달 -> HOLD(Shadow 연결 보류) · 탐지 상한 92->119\n"
           "- 정정: 무작위 Recall@20 1.24%(200회, 0.69~1.93) · FIFO CI -1.18~-0.22(0 미포함)\n")
    c = subprocess.run(["git", "commit", "-m", msg], cwd=PRIVATE, capture_output=True, text=True)
    head = subprocess.run(["git", "log", "-1", "--format=%H"], cwd=PRIVATE,
                          capture_output=True, text=True).stdout.strip()
    remotes = subprocess.run(["git", "remote", "-v"], cwd=PRIVATE, capture_output=True,
                             text=True).stdout.strip()
    return {"ok": c.returncode == 0, "changed": True, "files": copied, "head": head,
            "remote": bool(remotes), "commit_out": (c.stdout + c.stderr).strip()[:200]}


def main(argv=None):
    dry = "--dry" in (argv or sys.argv[1:])
    doc = {"task_id": TASK, "at_kst": datetime.now(KST).isoformat(timespec="seconds"),
           "public": push_public(dry), "private": commit_private(dry)}
    if not dry:
        json.dump(doc, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print(json.dumps(doc, ensure_ascii=False, indent=1)[:2000])
    return 0


if __name__ == "__main__":
    sys.exit(main())
