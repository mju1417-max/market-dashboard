#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""94차 #20171 게시 — 비공개 연구 저장소(로컬 커밋) + 공개 저장소 상태 확인.

공개(`mju1417-max/market-dashboard`)의 `monitor/latest.json` 은 5분 발행기(`push_dashboard_api.py →
collab_ledger.push_latest`)가 이미 `p91_shadow`·`research_cache_health` 를 실어 보낸다. 이 스크립트는
그 게시본을 **읽어서 확인**만 하고(공개 쓰기 0), 보고서·백데이터·집계·코드·검증은 비공개 저장소에 커밋한다.

사용: python3 research/publish_94th.py [--dry]
"""
from __future__ import annotations

import base64
import json
import os
import subprocess
import sys
import urllib.request
from datetime import datetime, timedelta, timezone

WS = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
KST = timezone(timedelta(hours=9))
PRIVATE = os.path.join(WS, "market-research-private")
OUT = os.path.join(WS, "research", "evaluation_summaries", "publish_94th_20261127.json")
REPO = "mju1417-max/market-dashboard"
TOKEN_FILE = os.path.join(WS, "research", ".dashboard_pat")

PRIV = [
    ("research/reports/gpt_94th_p91_research_rowid_20261127.md",
     "research/reports/gpt_94th_p91_research_rowid_20261127.md"),
    ("research/evaluation_summaries/gpt_94th_p91_research_rowid_20261127.json",
     "research/evaluation_summaries/gpt_94th_p91_research_rowid_20261127.json"),
    ("research/p91_shadow_latest.json", "research/p91_shadow_latest.json"),
    ("research/p91_shadow_report.py", "research/p91_shadow_report.py"),
    ("research/test_results/verify_p94_rowid_20261127.json",
     "research/test_results/verify_p94_rowid_20261127.json"),
    ("research/test_p94_rowid_invalidation.py", "research/test_p94_rowid_invalidation.py"),
    ("research/build_94th_report_data.py", "research/build_94th_report_data.py"),
    ("research/backup_94th_p91/README.md", "research/backups_94th_p91/README.md"),
    ("research/auto_researcher.py", "research/auto_researcher.py"),
    ("research/generation_rotation.py", "research/generation_rotation.py"),
    ("research/monitor_research_20261120.py", "research/monitor_research_20261120.py"),
    ("research/collab_ledger.py", "research/collab_ledger.py"),
    ("research/p91_blocks.py", "research/p91_blocks.py"),
    ("research/daily_report_generator.py", "research/daily_report_generator.py"),
]


def check_public():
    try:
        tok = open(TOKEN_FILE, encoding="utf-8").read().strip()
        url = "https://api.github.com/repos/%s/contents/monitor/latest.json?ref=main" % REPO
        req = urllib.request.Request(url, headers={"Authorization": "Bearer " + tok,
                                                   "Accept": "application/vnd.github+json",
                                                   "User-Agent": "Pickle94/1.0"})
        with urllib.request.urlopen(req, timeout=20) as r:
            d = json.loads(r.read().decode("utf-8"))
        doc = json.loads(base64.b64decode(d["content"]).decode())
        p = doc.get("p91_shadow") or {}
        h = doc.get("research_cache_health") or {}
        return dict(ok=True, generated_at=doc.get("generated_at"), sha=(d.get("sha") or "")[:12],
                    p91_shadow_present=bool(p), p91_counts=p.get("counts"),
                    p91_rule_arm_mean=(p.get("rule_arm") or {}).get("mean_net_pct"),
                    cache_health_present=bool(h),
                    cache_health={k: h.get(k) for k in ("last_ok_at", "stale_age_sec", "last_error",
                                                       "attempt_unfinished")})
    except Exception as exc:
        return dict(ok=False, error="%s: %s" % (type(exc).__name__, str(exc)[:160]))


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
    subprocess.run(["git", "add", "-A"] + [r for r, _ in PRIV], cwd=PRIVATE,
                   capture_output=True, text=True)
    staged = subprocess.run(["git", "status", "--porcelain"], cwd=PRIVATE,
                            capture_output=True, text=True).stdout.strip()
    if not staged:
        head = subprocess.run(["git", "log", "-1", "--format=%H"], cwd=PRIVATE,
                              capture_output=True, text=True).stdout.strip()
        return {"ok": True, "changed": False, "head": head, "files": copied}
    msg = ("94차 #20171: P91 시각 대조(전진 15건·행동창 15/15 음수) · 연구 회전 budget_stop/no_new_data 분리"
           "+체크포인트 재개 · rowid 자동 무효화·캐시 실패 기록\n\n"
           "- P91: 원장 '다음 봉 시가' 체결가는 수신보다 중앙 134초 앞선 가격(집행 불가). 규칙 −2.68%/건(12건), "
           "수신 뒤 첫 봉 대조 팔 −2.16%/건. 사전 기준 전부 미충족 → 전진검증 중·비거래\n"
           "  · research/p91_shadow_latest.json 신규, monitor/latest.json 분리 섹션 p91_shadow, 04시 블록 p91_shadow_block\n"
           "- 연구 회전: 서명을 예산 게이트 앞으로(캐시 2.0초/미캐시 6.2초), budget_stop 은 run_key 기록 + 4단계 deferred, "
           "timeout_guard 는 체크포인트 run_key 보존\n"
           "  · 격리 사본 검증: 새 입력+4초 → budget_stop(4,5,6,7) → 38초 → completed·tested 272 → 이후 no_new_data\n"
           "- rowid: max(rowid) 참고값 라벨, 정확 COUNT(*) 검증시각, DB 교체·크기감소·rowid감소 자동 무효화, "
           "캐시 실패 last_error/last_failed_at/stale_age_sec 게시(research_cache_health)\n"
           "- 검증: rowid/캐시 10/10 PASS · 보고 생성기 rc=0(P91 블록 본문 삽입) · live_enabled=false 유지\n")
    c = subprocess.run(["git", "commit", "-m", msg], cwd=PRIVATE, capture_output=True, text=True)
    head = subprocess.run(["git", "log", "-1", "--format=%H"], cwd=PRIVATE,
                          capture_output=True, text=True).stdout.strip()
    remotes = subprocess.run(["git", "remote", "-v"], cwd=PRIVATE,
                             capture_output=True, text=True).stdout.strip()
    return {"ok": c.returncode == 0, "changed": True, "files": copied, "head": head,
            "remote": bool(remotes), "commit_out": (c.stdout + c.stderr).strip()[:300]}


def main(argv=None):
    dry = "--dry" in (argv or sys.argv[1:])
    doc = dict(task="94th-20171-publish",
               at_kst=datetime.now(KST).isoformat(timespec="seconds"),
               public_check=check_public(), private=commit_private(dry))
    if not dry:
        json.dump(doc, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print(json.dumps(doc, ensure_ascii=False, indent=1)[:2500])
    return 0


if __name__ == "__main__":
    sys.exit(main())
