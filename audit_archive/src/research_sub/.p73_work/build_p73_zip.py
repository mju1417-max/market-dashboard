#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/.p73_work/build_p73_zip.py — 제73차 감사 ZIP 생성(결정적 목록)."""
from __future__ import annotations

import hashlib
import json
import zipfile
from pathlib import Path

WS = Path("<WORKSPACE>")
W = WS / "research/.p73_work"
ZIP = W / "p73_audit_package_20261123.zip"

ITEMS = [
    ("report/gpt_73rd_report_20261123.md", WS / "research/reports/gpt_73rd_report_20261123.md"),
    ("bundle/gpt_73rd_bundle_20261123.json", WS / "research/evaluation_summaries/gpt_73rd_bundle_20261123.json"),
    ("verify/verify_p73_20261123.json", WS / "research/test_results/verify_p73_20261123.json"),
    ("preflight/p73_preflight.json", W / "p73_preflight.json"),
    ("preflight/p73_gen3_history.json", W / "p73_gen3_history.json"),
    ("preflight/p73_gen3_history_replay.json", W / "p73_gen3_history_replay.json"),
    ("preflight/p73_gen3_replay_report.json", W / "p73_gen3_replay_report.json"),
    ("preflight/p73_collector_probe.json", W / "p73_collector_probe.json"),
    ("patch/kr_rotate_state_path.patch", WS / "research/.p73_inbox/kr_rotate_state_path.patch"),
    ("patch/production_connected.diff", W / "production_connected.diff"),
    ("patch/research_universe.diff", W / "research_universe.diff"),
    ("originals/production_connected.py.before", W / "backup/production_connected.py.before"),
    ("originals/research_universe.py.before", W / "backup/research_universe.py.before"),
    ("applied/production_connected.py", WS / "research/production_connected.py"),
    ("applied/research_universe.py", WS / "research/research_universe.py"),
    ("functions/production_connected_original.py", W / "functions/production_connected_original.py"),
    ("functions/production_connected_applied.py", W / "functions/production_connected_applied.py"),
    ("functions/research_universe_original.py", W / "functions/research_universe_original.py"),
    ("functions/research_universe_applied.py", W / "functions/research_universe_applied.py"),
    ("rollback/rollback_p73_kr.sh", W / "rollback_p73_kr.sh"),
    ("preseed/p73_preseed_report.json", W / "p73_preseed_report.json"),
    ("preseed/p73_preseed_universe.py", W / "p73_preseed_universe.py"),
    ("cutoff_1338/p73_cutoff_1338.json", W / "p73_cutoff_1338.json"),
    ("cutoff_1338/p73_cutoff_1338.py", W / "p73_cutoff_1338.py"),
    ("rounds/p73_rounds_reconcile.json", W / "p73_rounds_reconcile.json"),
    ("rounds/p73_rounds_reconcile.py", W / "p73_rounds_reconcile.py"),
    ("dashboard/p73_dashboard_status_snapshot.json", W / "p73_dashboard_status_snapshot.json"),
]


def sha(p: Path) -> str:
    return hashlib.sha256(p.read_bytes()).hexdigest()


def main() -> int:
    manifest = {
        "title": "P73 audit package — KR rotate 저장경로 패치 운영 적용·프리시드·컷오프 규명·집계 정정",
        "created_by": "Pickle (제73차)",
        "honesty": [
            "KR rotate 는 Errno 30 이 사라졌고 8/8 ok 이지만, 패널 백필이 남아 next_stage=rotate 고정이다.",
            "KR shadow_sync/scan/settle/evaluate 는 이번 창에서 실행되지 않았다(미완).",
            "GEN3 12회 연속은 공개 커밋 재생으로 PASS, 실시간 관측은 2회뿐(INSUFFICIENT).",
            "운영 shadow 신호의 first_received_ts 는 75건 전부 NULL(수신 증명 0%).",
        ],
        "files": {},
    }
    missing = []
    with zipfile.ZipFile(ZIP, "w", compression=zipfile.ZIP_DEFLATED) as z:
        for arc, p in ITEMS:
            if not p.exists():
                missing.append(str(p))
                continue
            z.write(p, arc)
            manifest["files"][arc] = {"bytes": p.stat().st_size, "sha256": sha(p)}
        z.writestr("MANIFEST_P73.json", json.dumps(manifest, ensure_ascii=False, indent=2))
        z.writestr("SHA256_BEFORE_AFTER.txt",
                   "production_connected.py before 91d11ad75093a261d550bb7257294d179e4ec213ed692c509f44b9b19bf1de76\n"
                   "production_connected.py after  96e4b90f6ee958f815c8c556686fb54a5256ee6e8f29a3c3225b0f37b383c441\n"
                   "research_universe.py    before 2676effcbab617fa3cb90da1d0993646bc9c82c978c69ce36ac5ca473d54fbf4\n"
                   "research_universe.py    after  359d9e5e4b1f3a49831dcb54cf43d8682d70503019ad67442c994edde37b9998\n"
                   "kr_rotate_state_path.patch      d4999868c46a150c1ddd5b1bfc930f84211e00c24ddeabf89e3109790b2c8e65\n"
                   "rollback: sh research/.p73_work/rollback_p73_kr.sh [--dry-run]\n")
    print("wrote", ZIP, ZIP.stat().st_size, "bytes;", len(manifest["files"]), "files")
    if missing:
        print("MISSING:", missing)
    with zipfile.ZipFile(ZIP) as z:
        print("zip test:", z.testzip())
        print("entries:", len(z.namelist()))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
