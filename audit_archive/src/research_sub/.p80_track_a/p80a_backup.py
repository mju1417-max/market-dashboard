#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P80 트랙A — 회계 패치 적용 **전** P78 원본 코드·산출물 보존 백업.

경계
  · 읽기: research/.p78_work/ (원본). 쓰기: research/.p78_work_v78_backup/<ts>/ 만.
  · 원본은 읽기만 하고 절대 수정하지 않는다.
  · 매니페스트에 SHA-256·바이트·mtime 을 남기고, 백업 후 재해시로 자체 검증한다.

산출: research/.p78_work_v78_backup/v78_pre_p80_<ts>/manifest.json (+ README.md)
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
from datetime import datetime, timezone, timedelta

KST = timezone(timedelta(hours=9))
SRC = "<WORKSPACE>/research/.p78_work"
BKROOT = "<WORKSPACE>/research/.p78_work_v78_backup"

CODE_GLOBS = ["p78_common.py", "p78_scan.py", "p78_analysis.py", "p78_strategy.py",
              "p78_wf.py", "p78_abcd.py", "p78_build.py", "p78_oracle.py", "p78_shadow.py"]
# 산출물: out/ 의 JSON·로그·npz·parquet 전부(구버전 수치 재현용), 원장/큐/로그
OUT_SUBDIRS = ["out"]


def sha256(p: str) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def collect():
    items = []
    for name in CODE_GLOBS:
        p = os.path.join(SRC, name)
        if os.path.exists(p):
            items.append((p, f"code/{name}", "CODE"))
    # out/ 재귀(로그 포함)
    for root, _dirs, files in os.walk(os.path.join(SRC, "out")):
        for f in sorted(files):
            p = os.path.join(root, f)
            rel = os.path.relpath(p, SRC)
            items.append((p, rel, "OUTPUT"))
    # 원장·큐·실행로그(--pycache__ 제외)
    for name in ["strategy_ledger.json", "research_queue.json", "runlog.txt",
                 "p78_audit_package_20261123.zip", "p78_audit_package_20261123.zip.sha256"]:
        p = os.path.join(SRC, name)
        if os.path.exists(p):
            items.append((p, name, "LEDGER" if name.endswith(".json") else "META"))
    # shadow 상태(읽기 전용 사본; 트랙B 소유 파일은 수정하지 않음)
    for sub in ["shadow", "shadow_draft"]:
        base = os.path.join(SRC, sub)
        if not os.path.isdir(base):
            continue
        for root, _dirs, files in os.walk(base):
            for f in sorted(files):
                if f.endswith(".pyc") or "__pycache__" in root:
                    continue
                p = os.path.join(root, f)
                items.append((p, os.path.relpath(p, SRC), "SHADOW_STATE"))
    return items


def main():
    stamp = datetime.now(KST).strftime("%Y%m%d_%H%M%S")
    dest = os.path.join(BKROOT, f"v78_pre_p80_{stamp}")
    os.makedirs(dest, exist_ok=True)
    items = collect()
    man = dict(created_kst=datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
               purpose="P80 트랙A 회계 패치 적용 전 P78 구버전 코드·산출물 보존",
               source=SRC, dest=dest, n_files=len(items), files=[])
    total = 0
    for src, rel, role in items:
        dst = os.path.join(dest, rel)
        os.makedirs(os.path.dirname(dst), exist_ok=True)
        shutil.copy2(src, dst)
        s = os.stat(src)
        h = sha256(src)
        man["files"].append(dict(path=rel, role=role, bytes=s.st_size,
                                 mtime_kst=datetime.fromtimestamp(s.st_mtime, KST).strftime("%Y-%m-%d %H:%M:%S"),
                                 sha256=h))
        total += s.st_size
    man["total_bytes"] = total
    # 자체 검증: 백업본 재해시 == 원본 해시
    bad = []
    for rec in man["files"]:
        dst = os.path.join(dest, rec["path"])
        if sha256(dst) != rec["sha256"]:
            bad.append(rec["path"])
    man["selfcheck"] = dict(n_checked=len(man["files"]), mismatch=bad,
                            passed=(len(bad) == 0))
    json.dump(man, open(os.path.join(dest, "manifest.json"), "w"), ensure_ascii=False, indent=1)
    readme = f"""# P78 구버전 보존 백업 (P80 트랙A 회계 패치 전)

- 생성: {man['created_kst']} KST
- 원본: `{SRC}`
- 파일 수: {len(man['files'])} / 총 {total/1048576:.1f} MB
- 재해시 자체검증: {'통과' if not bad else '불일치 ' + str(bad)}

복원: 이 폴더의 파일을 `research/.p78_work/` 의 같은 상대경로로 되돌리면 패치 전 상태가 된다.
`manifest.json` 의 `sha256` 으로 복원 결과를 대조할 수 있다.

포함: `code/`(패치 대상 원본 파이썬), `out/`(구버전 단일분할·워크포워드·ABCD 산출물 전체),
`strategy_ledger.json`·`research_queue.json`·`runlog.txt`, `shadow*`(상태 사본, 읽기 전용 보존).
"""
    open(os.path.join(dest, "README.md"), "w").write(readme)
    print(f"backup → {dest}")
    print(f"files={men_n(man)} bytes={total} selfcheck={'PASS' if not bad else bad}")
    return 0 if not bad else 1


def men_n(man):
    return man["n_files"]


if __name__ == "__main__":
    raise SystemExit(main())
