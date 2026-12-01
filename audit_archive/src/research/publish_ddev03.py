#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""DDEV-20261127-03 게시 — 공개 대시보드(Contents API) + 비공개 연구 저장소(로컬 커밋).

공개: `monitor/daily_dev_latest.json` (집계·상태만; 종목·가격·전략 임계값 없음)
비공개: 보고서 · 백데이터 · 전용 요약 · 사전 고정 규칙 · 진단 평가 · 전진 상태 · 검증 · 코드
`monitor/latest.json` 의 `audit.daily_dev` 는 기존 게시기(`research/collab_ledger.py --push-latest`)가 채운다.
사용: python3 research/publish_ddev03.py [--dry]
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
OUT = os.path.join(WS, "research", "evaluation_summaries", "daily_dev_publish_20261127_ddev03.json")
TASK = "DDEV-20261127-03"

FILES = {"monitor/daily_dev_latest.json": os.path.join(WS, "monitor", "daily_dev_latest.json")}
PRIV = [
    ("research/reports/gpt_92nd_p91_shadow_and_ddev03_20261127.md",
     "research/reports/gpt_92nd_p91_shadow_and_ddev03_20261127.md"),
    ("research/evaluation_summaries/gpt_92nd_p91_shadow_and_ddev03_20261127.json",
     "research/evaluation_summaries/gpt_92nd_p91_shadow_and_ddev03_20261127.json"),
    ("research/evaluation_summaries/daily_dev_latest.json", "research/evaluation_summaries/daily_dev_latest.json"),
    ("research/.p94_mix/spec.json", "research/.p94_mix/spec.json"),
    ("research/.p94_mix/eval_diag.json", "research/.p94_mix/eval_diag.json"),
    ("research/.p94_mix/build_meta_diag.json", "research/.p94_mix/build_meta_diag.json"),
    ("research/.p94_mix/frozen_thresholds.json", "research/.p94_mix/frozen_thresholds.json"),
    ("research/.p94_mix/forward_status.json", "research/.p94_mix/forward_status.json"),
    ("research/.p94_mix/selftest_selftest.json", "research/.p94_mix/selftest_selftest.json"),
    ("research/.p94_krus/hypotheses_registration.json", "research/.p94_krus/hypotheses_registration.json"),
    ("research/.p94_krus/session_watch.json", "research/.p94_krus/session_watch.json"),
    ("research/test_results/verify_p94_ddev03_20261127.json",
     "research/test_results/verify_p94_ddev03_20261127.json"),
    ("research/p94_mix_build.py", "research/p94_mix_build.py"),
    ("research/p94_mix_eval.py", "research/p94_mix_eval.py"),
    ("research/p94_mix_forward.py", "research/p94_mix_forward.py"),
    ("research/p94_mix_summary.py", "research/p94_mix_summary.py"),
    ("research/p94_krus_session_hypotheses.py", "research/p94_krus_session_hypotheses.py"),
    ("research/p94_krus_session_watch.py", "research/p94_krus_session_watch.py"),
    ("research/verify_p94_ddev03.py", "research/verify_p94_ddev03.py"),
    ("research/publish_ddev03.py", "research/publish_ddev03.py"),
]


def api(url, token, method="GET", payload=None, timeout=25):
    headers = {"Authorization": "Bearer %s" % token, "Accept": "application/vnd.github+json",
               "X-GitHub-Api-Version": "2022-11-28", "User-Agent": "PickleDailyDev92/1.0"}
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
        url = "https://api.github.com/repos/%s/contents/%s" % (REPO, path)
        sha = None
        for _ in range(2):
            try:
                cur = api(url + "?ref=main", token)
                sha = cur.get("sha")
                if sha and cur.get("content"):
                    if base64.b64decode(cur["content"]).decode("utf-8") == content:
                        out[path] = {"unchanged": True, "sha_before": sha}
                        break
            except urllib.error.HTTPError as exc:
                if exc.code != 404:
                    raise
            body = {"message": "daily dev: DDEV-20261127-03 혼합 팔(기존+관찰목록) 6일 진단 (UP)",
                    "content": base64.b64encode(content.encode("utf-8")).decode("ascii"),
                    "branch": "main", "author": AUTHOR, "committer": AUTHOR}
            if sha:
                body["sha"] = sha
            if dry:
                out[path] = {"dry": True, "sha_before": sha, "bytes": len(content)}
                break
            try:
                res = api(url, token, method="PUT", payload=body)
                out[path] = {"commit": ((res.get("commit") or {}).get("sha") or "")[:40],
                             "html": (res.get("commit") or {}).get("html_url"), "sha_before": sha}
                print("public_pushed", path, out[path]["commit"])
                break
            except urllib.error.HTTPError as exc:
                if exc.code in (409, 422) and not sha:
                    continue
                raise
    return out


def commit_private(dry=False):
    if not os.path.isdir(os.path.join(PRIVATE, ".git")):
        return {"ok": False, "reason": "private_repo_missing"}
    copied = []
    for rel, src in PRIV:
        local = os.path.join(WS, src)
        dst = os.path.join(PRIVATE, rel)
        if not os.path.exists(local):
            continue
        os.makedirs(os.path.dirname(dst), exist_ok=True)
        data = open(local, "rb").read()
        if (not os.path.exists(dst)) or open(dst, "rb").read() != data:
            if not dry:
                open(dst, "wb").write(data)
            copied.append(rel)
    if dry:
        return {"ok": True, "dry": True, "would_change": copied}
    subprocess.run(["git", "add", "-A"] + [r for r, _ in PRIV if os.path.exists(os.path.join(PRIVATE, r))],
                   cwd=PRIVATE, capture_output=True, text=True)
    staged = subprocess.run(["git", "status", "--porcelain"], cwd=PRIVATE, capture_output=True, text=True).stdout.strip()
    if not staged:
        head = subprocess.run(["git", "log", "-1", "--format=%H"], cwd=PRIVATE, capture_output=True, text=True).stdout.strip()
        return {"ok": True, "changed": False, "head": head}
    msg = ("daily dev DDEV-20261127-03: 혼합 팔(기존+관찰목록) 6일 진단 · P91 Shadow 필드 보완 · KR/US 원인 가설\n\n"
           "- P91 shadow: 08:03 등록·5분 자동 실행 정상·전진 신호 0, 수신→판단→모의알림→진입가능 시각 연결\n"
           "  (진입가가 수신보다 앞선다: action_window -68s/-271s — '다음 봉 시가' 체결 불가)\n"
           "- DDEV-03: spec 08:46:36 선고정(진단 6일/판정은 09:00 KST 이후 전진만)\n"
           "  A_SEQ 86·17·-0.70% / B_SEQ 90·14·+0.07% / C_GAPRS 89·18·-0.50% / C_LGBM 77·6·+0.63% / C_R1 74·12·+0.32%\n"
           "  새 포착 +4(밀려남 3~15) · 미사용 슬롯 31~46/120 · GAP_RS 승자 중 관찰목록 9%\n"
           "- 전진 평가기(p94_mix_forward) 셀프테스트 통과 · --due waiting(09:00 이전)\n"
           "- KR/US 원인 가설 4건 + KR 09:00/US 18:00 세션 재평가 조건 · 세션 감시 waiting\n"
           "- 검증 12/12 ALL_PASS · live_enabled=false 유지\n")
    c = subprocess.run(["git", "commit", "-m", msg], cwd=PRIVATE, capture_output=True, text=True)
    head = subprocess.run(["git", "log", "-1", "--format=%H"], cwd=PRIVATE, capture_output=True, text=True).stdout.strip()
    remotes = subprocess.run(["git", "remote", "-v"], cwd=PRIVATE, capture_output=True, text=True).stdout.strip()
    return {"ok": c.returncode == 0, "changed": True, "files": copied, "head": head, "remote": bool(remotes),
            "commit_out": (c.stdout + c.stderr).strip()[:300]}


def main(argv=None):
    dry = "--dry" in (argv or sys.argv[1:])
    doc = {"task_id": TASK, "at_kst": datetime.now(KST).isoformat(timespec="seconds"),
           "public": push_public(dry), "private": commit_private(dry)}
    if not dry:
        json.dump(doc, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print(json.dumps(doc, ensure_ascii=False, indent=1)[:2500])
    return 0


if __name__ == "__main__":
    sys.exit(main())
