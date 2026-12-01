#!/usr/bin/env python3
"""P74 감사 ZIP 빌더 — research/.p74_work/p74_audit_package_20261123.zip

포함: 보고서·백데이터·독립검증·작업 산출물 JSON/스크립트·동봉 패키지 사본·MANIFEST_P74.json.
원본 운영 파일·DB는 포함하지 않는다(용량·개인정보·무결성 경계).
"""
from __future__ import annotations

import hashlib
import json
import zipfile
from datetime import datetime, timezone, timedelta
from pathlib import Path

WS = Path("<WORKSPACE>")
KST = timezone(timedelta(hours=9))
WORK = WS / "research/.p74_work"
OUT = WORK / "p74_audit_package_20261123.zip"

FILES = [
    "research/reports/gpt_74th_report_20261123.md",
    "research/evaluation_summaries/gpt_74th_bundle_20261123.json",
    "research/test_results/verify_p74_20261123.json",
    "research/.p74_work/p74_preflight.json",
    "research/.p74_work/p74_live_gen3_history.json",
    "research/.p74_work/p74_universe_edge_tests.json",
    "research/.p74_work/p74_universe_edge_tests.py",
    "research/.p74_work/p74_collector_bench.json",
    "research/.p74_work/p74_collector_bench.py",
    "research/.p74_work/p74_fresh_symbol_coverage.json",
    "research/.p74_work/p74_fresh_symbol_coverage.py",
    "research/.p74_work/p74_signal_mismatch_reconcile.json",
    "research/.p74_work/p74_signal_mismatch_reconcile.py",
    "research/.p74_work/p74_snapshot_gen3.json",
    "research/.p74_work/p74_build_bundle.py",
    "research/.p74_work/verify_p74.py",
    "research/.p74_inbox/HANDOFF_P74.md",
    "research/.p74_inbox/MANIFEST_SHA256.json",
    "research/.p74_inbox/TEST_RESULTS.txt",
    "research/.p74_inbox/p74_ops_preflight.py",
    "research/.p74_inbox/p74_universe_temporal_audit.py",
    "research/.p74_inbox/p74_preflight_vs_p73.diff",
    "research/.p74_inbox/ACTUAL_US_PREMARKET_REPRO.json",
    "research/.p74_inbox/tests/test_p74.py",
    "research/.p74_inbox/tests/repro_actual_us_premarket.py",
]


def sha(p: Path) -> str:
    return hashlib.sha256(p.read_bytes()).hexdigest()


def main() -> int:
    manifest = {"package": "Pickle-P74-audit", "generated_at": datetime.now(KST).isoformat(timespec="seconds"),
                "note": "읽기 전용 감사 산출물. 운영 DB·원본 소스·전략 파일은 포함하지 않는다.",
                "files": {}}
    missing = []
    for rel in FILES:
        p = WS / rel
        if not p.exists():
            missing.append(rel)
            continue
        manifest["files"][rel] = {"size": p.stat().st_size, "sha256": sha(p)}
    if missing:
        manifest["missing"] = missing
    OUT.parent.mkdir(parents=True, exist_ok=True)
    tmp_manifest = WORK / "MANIFEST_P74.json"
    tmp_manifest.write_text(json.dumps(manifest, ensure_ascii=False, indent=1), encoding="utf-8")
    with zipfile.ZipFile(OUT, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=9) as z:
        for rel in FILES:
            p = WS / rel
            if p.exists():
                z.write(p, arcname=rel)
        z.write(tmp_manifest, arcname="MANIFEST_P74.json")
    info = dict(zip=str(OUT.relative_to(WS)), bytes=OUT.stat().st_size,
                sha256=sha(OUT), files=len(manifest["files"]), missing=missing,
                generated_at=manifest["generated_at"])
    (WORK / "p74_zip_info.json").write_text(json.dumps(info, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(info, ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
