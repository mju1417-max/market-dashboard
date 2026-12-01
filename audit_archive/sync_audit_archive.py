#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""audit_archive/sync_audit_archive.py — 감사 아카이브 증분 동기화 (AI 호출 0원)

하는 일
  1. 지정한 원본(research/, scheduled-actions/, monitor/ 등)에서 **바뀐 파일만** audit_archive/ 로 복사
  2. 복사하면서 PII/경로를 정규화 (성명→사용자, /workspace→<WORKSPACE>, chat_id→<CHAT_ID_REDACTED>)
  3. 게시 트리 전체를 비밀정보 정규식으로 스캔 → 1건이라도 걸리면 **커밋 중단**
  4. manifest.json 의 해당 항목(size·sha256·mtime)만 갱신, 파일 수 대조표 재계산
  5. git pull --rebase → add → commit → push (실패 시 최대 3회, rebase 후 재시도)

안전 규칙
  · 대용량 DB·npz·parquet 등은 복사 대상이 아니다(규칙에 없으면 건너뜀).
  · 대시보드 자동 게시(`data/status.json`, `monitor/latest.json`)와 경로가 겹치지 않는다 —
    이 스크립트는 오직 `audit_archive/` 아래만 건드린다.
  · 기본값은 dry-run 이 아니다. 처음 쓸 때는 `--dry-run` 으로 확인할 것.

사용
  python3 audit_archive/sync_audit_archive.py --repo /workspace/dashboard-repo --workspace /workspace
  python3 audit_archive/sync_audit_archive.py --dry-run
  python3 audit_archive/sync_audit_archive.py --no-push          # 로컬 커밋까지만
"""
from __future__ import annotations

import argparse
import fnmatch
import hashlib
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path

TEXT_EXT = {".py", ".sh", ".md", ".json", ".jsonl", ".txt", ".csv", ".yaml", ".yml", ".html", ".css", ".js"}
SKIP_PARTS = {"__pycache__", ".git", ".venv", ".venv_research", "node_modules", "pkgs", "lgbpkg"}
INTERNAL_ACTIONS = {"heartbeat", "explore-offer-review", "my-day-preparation"}

# (원본 글롭, 대상 하위 경로, 카테고리, 설명, 운영 적용)
MAP = [
    ("research/*.py", "src/research", "src", "운영·연구 파이썬 모듈(최상위)", True),
    ("research/*.sh", "src/research", "src", "운영 셸 스크립트", True),
    ("research/reports/*.md", "research/reports", "research", "연구 보고서 원문", False),
    ("research/evaluation_summaries/*.json", "research/evaluation_summaries", "research", "평가·백테스트 결과 JSON", False),
    ("research/directives/*.md", "coordination/directives", "coordination", "GPT 감사 지시서 원문", False),
    ("research/tests/*.py", "tests", "tests", "테스트 코드", False),
    ("research/test_results/*.json", "tests/test_results", "tests", "테스트 실행 결과", False),
    ("research/.p118/*.json", "backtests/p118", "backtests", "P118 결과 원본", False),
    ("research/.p119/*.json", "backtests/p119", "backtests", "P119 결과 원본", False),
    ("research/.p120/*.json", "backtests/p120", "backtests", "P120 결과 원본", False),
    ("research/.p121/*.json", "backtests/p121", "backtests", "P121 결과 원본", False),
    ("research/.p123/*.json", "backtests/p123", "backtests", "P123 결과 원본", False),
    ("scheduled-actions/*/runner/*.py", "strategies/code/_runner", "strategies", "동결 전략 runner(동기화분)", True),
    ("scheduled-actions/*/action.md", "operations/scheduled_actions_src", "operations", "예약 작업 정의 원문", True),
    ("scheduled-actions/*/check.sh", "operations/scheduled_actions_src", "operations", "예약 작업 실행 스크립트", True),
]

PATH_RE = (re.compile(rb"/workspace/"), b"<WORKSPACE>/")
NAME = ("문정욱".encode("utf-8"), "사용자".encode("utf-8"))
CHAT = (re.compile(rb'(?i)(chat[_-]?id\s*[:=]\s*"?)(-?\d{6,13})'), b'\\1<CHAT_ID_REDACTED>')

SECRETS = {
    "telegram_bot_token": re.compile(rb"\b\d{8,10}:[A-Za-z0-9_-]{35}\b"),
    "github_token": re.compile(rb"\b(ghp_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})\b"),
    "aws_key": re.compile(rb"\bAKIA[0-9A-Z]{16}\b"),
    "openai_key": re.compile(rb"\bsk-[A-Za-z0-9]{20,}\b"),
    "private_key": re.compile(rb"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
    "exchange_key": re.compile(rb"(?i)(access[_-]?key|secret[_-]?key)\s*[:=]\s*[\"'][A-Za-z0-9+/=_-]{32,}[\"']"),
    "chat_id": re.compile(rb"(?i)chat[_-]?id\D{0,6}-?\d{7,13}"),
    "phone": re.compile(rb"(?<![\d.])01[016789][-\s]\d{3,4}[-\s]\d{4}(?![\d-])|(?<![\d.])01[016789]\d{7,8}(?![\d.\-])"),
    "rrn": re.compile(rb"\b\d{6}-[1-4]\d{6}\b"),
    "email": re.compile(rb"[A-Za-z0-9._%+-]+@(?:gmail|naver|daum|hanmail|kakao|nate)\.com"),
    "birth": re.compile(rb"1983-?07-?23"),
    "name": re.compile("문정욱".encode("utf-8")),
    "abs_path": re.compile(rb"/workspace/"),
    "env_value": re.compile(rb"(?im)^(TELEGRAM_BOT_TOKEN|UPBIT_SECRET_KEY|UPBIT_ACCESS_KEY|GITHUB_TOKEN)\s*=\s*\S+"),
}


def sha(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as fh:
        for b in iter(lambda: fh.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def norm(raw: bytes) -> bytes:
    raw = PATH_RE[0].sub(PATH_RE[1], raw)
    raw = raw.replace(NAME[0], NAME[1])
    raw = CHAT[0].sub(CHAT[1], raw)
    return raw


def walk_sources(ws: Path):
    for pattern, dest, cat, purpose, operating in MAP:
        for path in sorted(ws.glob(pattern)):
            if not path.is_file() or path.name.startswith("."):
                continue
            if any(part in SKIP_PARTS for part in path.parts):
                continue
            if path.parts[len(ws.parts) - 1:][:2] and path.parent.name in INTERNAL_ACTIONS:
                continue
            yield path, dest, cat, purpose, operating


def scan_tree(root: Path) -> list[dict]:
    bad = []
    for dp, dn, fn in os.walk(root):
        dn[:] = [d for d in dn if d not in SKIP_PARTS]
        for f in fn:
            p = Path(dp) / f
            if p.name == "sync_audit_archive.py" or p.suffix.lower() not in TEXT_EXT:
                continue
            data = p.read_bytes()
            for name, rx in SECRETS.items():
                m = rx.search(data)
                if m:
                    bad.append(dict(pattern=name, path=str(p.relative_to(root.parent)),
                                    masked=m.group(0)[:4].decode("utf-8", "replace") + "***"))
    return bad


def git(repo: Path, *args, check=True):
    r = subprocess.run(["git", "-C", str(repo), *args], capture_output=True, text=True)
    if check and r.returncode != 0:
        raise SystemExit("git %s 실패: %s" % (" ".join(args), (r.stderr or r.stdout).strip()[:400]))
    return r


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--workspace", default=os.environ.get("AUDIT_WORKSPACE", "/workspace"))
    ap.add_argument("--repo", default=os.environ.get("AUDIT_REPO", "/workspace/dashboard-repo"))
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--no-push", action="store_true")
    ap.add_argument("--message", default=None)
    a = ap.parse_args()

    ws, repo = Path(a.workspace), Path(a.repo)
    root = repo / "audit_archive"
    if not root.exists():
        print("audit_archive 가 없다: %s" % root)
        return 2

    if not a.dry_run and not a.no_push:
        git(repo, "pull", "--rebase", "--autostash")   # 대시보드 자동 게시와 충돌 방지

    manifest_path = root / "manifest.json"
    manifest = json.loads(manifest_path.read_text()) if manifest_path.exists() else {"files": []}
    index = {f["path"]: f for f in manifest.get("files", [])}

    copied, skipped, changed = 0, 0, []
    for src, dest, cat, purpose, operating in walk_sources(ws):
        target = root / dest / src.name
        if target.exists():
            st_src, st_dst = src.stat(), target.stat()
            if int(st_src.st_mtime) <= int(st_dst.st_mtime) and st_src.st_size == st_dst.st_size:
                skipped += 1
                continue
        raw = src.read_bytes()
        data = norm(raw) if src.suffix.lower() in TEXT_EXT else raw
        if target.exists() and target.read_bytes() == data:
            skipped += 1
            continue
        copied += 1
        changed.append("audit_archive/%s/%s" % (dest, src.name))
        if a.dry_run:
            continue
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
        index["audit_archive/%s/%s" % (dest, src.name)] = dict(
            path="audit_archive/%s/%s" % (dest, src.name), category=cat, purpose=purpose,
            bytes=len(data), sha256=hashlib.sha256(data).hexdigest(),
            mtime_kst=time.strftime("%Y-%m-%d %H:%M:%S"),
            operating_applied=operating, published=True, exclude_reason=None,
            source_path=str(src.relative_to(ws)), sanitized=(["경로·성명·chat_id 정규화"] if data != raw else []),
        )
    print("changed=%d skipped=%d" % (copied, skipped))
    for c in changed[:20]:
        print("  +", c)

    bad = scan_tree(root)
    print("secret scan findings=%d" % len(bad))
    for f in bad[:10]:
        print("  !", f)
    if bad:
        print("비밀정보가 걸려 커밋을 중단한다. 원본에서 제거한 뒤 다시 실행할 것.")
        return 3

    if a.dry_run:
        print("dry-run: 파일 변경·커밋 없음")
        return 0

    files = []
    for dp, dn, fn in os.walk(root):
        dn[:] = [d for d in dn if d not in SKIP_PARTS]
        for f in fn:
            p = Path(dp) / f
            rel = "audit_archive/" + str(p.relative_to(root))
            if rel in ("audit_archive/manifest.json", "audit_archive/audit/integrity_summary.json"):
                continue
            row = index.get(rel, dict(path=rel, category=rel.split("/")[1], purpose="생성 문서",
                                      operating_applied=None, sanitized=[], source_path=None))
            row.update(bytes=p.stat().st_size, sha256=sha(p),
                       mtime_kst=time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(p.stat().st_mtime)),
                       published=True, exclude_reason=None)
            files.append(row)
    files.sort(key=lambda r: r["path"])
    manifest["files"] = files
    manifest["generated_at"] = time.strftime("%Y-%m-%dT%H:%M:%S+09:00")
    manifest["counts"] = dict(manifest.get("counts") or {})
    manifest["counts"]["published"] = len(files) + 2
    manifest["counts"]["published_listed"] = len(files)
    if "excluded" in manifest["counts"]:
        manifest["counts"]["total_source_files"] = len(files) + 2 + int(manifest["counts"]["excluded"])
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")

    git(repo, "add", "audit_archive")
    if git(repo, "diff", "--cached", "--quiet", check=False).returncode == 0:
        print("변경 없음 — 커밋 생략")
        return 0
    msg = a.message or ("audit_archive: sync %s KST (%d files)" % (time.strftime("%Y-%m-%d %H:%M"), copied))
    git(repo, "-c", "user.name=mju1417-max", "-c", "user.email=mju1417-max@users.noreply.github.com",
        "commit", "-q", "-m", msg)
    print("committed:", git(repo, "rev-parse", "--short", "HEAD").stdout.strip())

    if a.no_push:
        print("--no-push: 푸시 생략")
        return 0
    for attempt in range(3):
        r = git(repo, "push", "-q", "origin", "HEAD:main", check=False)
        if r.returncode == 0:
            print("pushed ok")
            return 0
        print("push 실패(%d/3) — pull --rebase 후 재시도" % (attempt + 1))
        git(repo, "pull", "--rebase", "--autostash", check=False)
    print("push 실패 3회 — 수동 확인 필요")
    return 4


if __name__ == "__main__":
    sys.exit(main())
