#!/usr/bin/env python3
"""pickle_core_research_bundle 빌더 — AI 호출 0, 결정론적.

GitHub 공개 감사 아카이브(mju1417-max/market-dashboard)에 이미 게시된 자산 중
GPT·Codex 공동 연구에 바로 필요한 것만 선별해 zip 1개로 묶는다.

경계:
- 비밀값(봇 토큰·chat_id·API 키·비밀번호), 개인정보, 재배포 제한 원시 DB/시세,
  모델 가중치 원본은 넣지 않는다. 선별 목록에 실수로 들어와도 `scan_secrets` 가 잡아 제외한다.
- 원본을 수정·삭제·이동하지 않는다(읽기만).

사용:
  python3 research/drive_bundle_v3.py --out research/.drive_sync_v3/bundle/pickle_core_research_bundle_20261202.zip
  python3 research/drive_bundle_v3.py --list          # 선별 목록만 출력(파일 생성 없음)
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
import zipfile
from datetime import datetime, timezone, timedelta

KST = timezone(timedelta(hours=9))
BUNDLE_ID = "pickle_core_research_bundle_20261202"
BUNDLE_VERSION = "1.0"
REPO = "https://github.com/mju1417-max/market-dashboard"
ARCHIVE_COMMIT = "5647fc96"  # 2026-12-02 22:17 audit_archive sync (remote verify PASS)
FIXED_TS = (2026, 12, 2, 22, 50, 0)

# (분류, 원본 경로, zip 내부 경로)
SELECTION = [
    # --- 01. 핵심 리포트(마스터 보고서가 core_reports 로 지정한 14건) ---
    ("REPORTS", "research/reports/audit_p2_p3_research_20261202.md", "01_REPORTS/audit_p2_p3_research_20261202.md"),
    ("REPORTS", "research/reports/audit_p0_p1_recovery_20261202.md", "01_REPORTS/audit_p0_p1_recovery_20261202.md"),
    ("REPORTS", "research/reports/p108_lineage_selection_20261202.md", "01_REPORTS/p108_lineage_selection_20261202.md"),
    ("REPORTS", "research/reports/prediction_research_focus_20261202.md", "01_REPORTS/prediction_research_focus_20261202.md"),
    ("REPORTS", "research/reports/upbit_p1_p5_research_20261202.md", "01_REPORTS/upbit_p1_p5_research_20261202.md"),
    ("REPORTS", "research/reports/p118_daily_1y_swing_discovery_20261129.md", "01_REPORTS/p118_daily_1y_swing_discovery_20261129.md"),
    ("REPORTS", "research/reports/p119_intraday_swing_long_discovery_20261129.md", "01_REPORTS/p119_intraday_swing_long_discovery_20261129.md"),
    ("REPORTS", "research/reports/p120_long_horizon_mlp_swing_20261129.md", "01_REPORTS/p120_long_horizon_mlp_swing_20261129.md"),
    ("REPORTS", "research/reports/p120_causal_reverify_20261201.md", "01_REPORTS/p120_causal_reverify_20261201.md"),
    ("REPORTS", "research/reports/p121_us_1h_mlp_swing_20261130.md", "01_REPORTS/p121_us_1h_mlp_swing_20261130.md"),
    ("REPORTS", "research/reports/p123_symbolic_gp_discovery_20261201.md", "01_REPORTS/p123_symbolic_gp_discovery_20261201.md"),
    ("REPORTS", "research/reports/p123_v2_upgrade_20261201.md", "01_REPORTS/p123_v2_upgrade_20261201.md"),
    ("REPORTS", "research/reports/kr_db_split_cutover_20261202.md", "01_REPORTS/kr_db_split_cutover_20261202.md"),
    ("REPORTS", "research/reports/git_history_rewrite_execution_20261202.md", "01_REPORTS/git_history_rewrite_execution_20261202.md"),
    # --- 02. 마스터 인덱스·매니페스트 ---
    ("MANIFEST", "research/reports/master_asset_export_20261202.md", "02_MANIFEST/master_asset_export_20261202.md"),
    ("MANIFEST", "research/evaluation_summaries/master_asset_manifest_20261202.json", "02_MANIFEST/master_asset_manifest_20261202.json"),
    # --- 03. 핵심 코드(운영·연구 엔진) ---
    ("SRC", "research/p108_engine.py", "03_SRC/p108_engine.py"),
    ("SRC", "research/p108_shadow_arms.py", "03_SRC/p108_shadow_arms.py"),
    ("SRC", "research/p123_selfevolve.py", "03_SRC/p123_selfevolve.py"),
    ("SRC", "research/forecast_ledger.py", "03_SRC/forecast_ledger.py"),
    ("SRC", "research/forecast_eval.py", "03_SRC/forecast_eval.py"),
    ("SRC", "research/rec_cond_forecast.py", "03_SRC/rec_cond_forecast.py"),
    ("SRC", "research/safe_ro.py", "03_SRC/safe_ro.py"),
    ("SRC", "research/shadow_engine.py", "03_SRC/shadow_engine.py"),
    ("SRC", "research/market_adapters.py", "03_SRC/market_adapters.py"),
    ("SRC", "research/.p88_consolidated/three_market_upside.py", "03_SRC/three_market_upside.py"),
    ("SRC", "research/.p118/lib118.py", "03_SRC/lib118.py"),
    ("SRC", "research/.p119/lib119.py", "03_SRC/lib119.py"),
    ("SRC", "scheduled-actions/🌟-3시장-일봉-스윙-통합-shadow/runner/swing_shadow.py", "03_SRC/swing_shadow.py"),
    ("SRC", "scheduled-actions/🕒-kr-시간봉-스윙-shadow/runner/kr_1h_swing_shadow.py", "03_SRC/kr_1h_swing_shadow.py"),
    ("SRC", "scheduled-actions/🕒-kr-시간봉-스윙-shadow/runner/simulate.py", "03_SRC/simulate.py"),
    # --- 04. 테스트(재현용) ---
    ("TESTS", "research/tests/test_causal_invariance_common.py", "04_TESTS/test_causal_invariance_common.py"),
    ("TESTS", "research/tests/test_p123_selfevolve.py", "04_TESTS/test_p123_selfevolve.py"),
    ("TESTS", "research/tests/test_p123_v2.py", "04_TESTS/test_p123_v2.py"),
    ("TESTS", "research/tests/test_p108_data_normalization.py", "04_TESTS/test_p108_data_normalization.py"),
    ("TESTS", "research/tests/test_p113_exit_upgrade.py", "04_TESTS/test_p113_exit_upgrade.py"),
    ("TESTS", "research/tests/test_p122_fixes.py", "04_TESTS/test_p122_fixes.py"),
]

EXCLUDED = [
    ("원시 시세·분봉 DB", "업비트/한국/미국 1분봉 원본 DB(약 4.7GB)", "재배포 제한 데이터 · 2,880 감사 아카이브에 이미 GitHub로 게시"),
    ("모델 가중치·피처 캐시", "feat_*.npz, *.pkl, *.whl", "원시 파생물 · 용량 · 재현 코드로 대체 가능"),
    ("감사 아카이브 전체", "audit_archive 2,880파일·256.8MB", "전체 재업로드 금지(지시 5항) · GitHub에 존재"),
    ("비밀값", "research/.telegram_config.json (bot_token·chat_id), API 키", "절대 비밀 — 어떤 경로로도 공유 금지"),
    ("개인정보", "연락처·계좌·메일 본문·Git 이력 PII", "개인정보 — 공유 금지"),
    ("보고 전용 대형 모듈", "daily_report_generator.py(319KB)·telegram_reporter.py(114KB)·forward_tracker.py(222KB)", "연구 재사용 가치 대비 용량 · 원하면 별도 요청으로 전달"),
]

# 파일 내용에서 비밀값 패턴을 찾으면 그 파일은 묶지 않는다.
SECRET_PATTERNS = [
    (re.compile(rb"bot[_-]?token['\"]?\s*[:=]\s*['\"]?\d{6,}:"), "telegram_bot_token"),
    (re.compile(rb"chat[_-]?id['\"]?\s*[:=]\s*['\"]?-?\d{7,}"), "telegram_chat_id"),
    (re.compile(rb"AKIA[0-9A-Z]{16}"), "aws_access_key"),
    (re.compile(rb"-----BEGIN [A-Z ]*PRIVATE KEY-----"), "private_key"),
    (re.compile(rb"sk-[A-Za-z0-9]{20,}"), "openai_api_key"),
    (re.compile(rb"ghp_[A-Za-z0-9]{30,}"), "github_token"),
    (re.compile(rb"xox[baprs]-[A-Za-z0-9-]{10,}"), "slack_token"),
]


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def scan_secrets(path: str) -> list[str]:
    """발견된 비밀값 패턴 이름 목록(값 자체는 기록하지 않는다)."""
    data = open(path, "rb").read()
    hits = []
    for rx, name in SECRET_PATTERNS:
        if rx.search(data):
            hits.append(name)
    return hits


def _index_md(members: list[dict], excluded_members: list[dict]) -> str:
    lines = [
        f"# {BUNDLE_ID} — 공동 연구 핵심 자산 패키지 (v{BUNDLE_VERSION})",
        "",
        f"- 생성: 2026-12-02 KST · 생성기 `research/drive_bundle_v3.py` (AI 호출 0)",
        f"- 기준: GitHub `{REPO}` 공개 감사 아카이브, commit `{ARCHIVE_COMMIT}` (2026-12-02 22:17 sync · remote verify PASS)",
        "- 원칙: 이미 공개된 자산만 · 비밀값·개인정보·재배포 제한 원시 데이터 없음 · 전체 아카이브 재업로드 아님",
        "",
        "## 구성",
        "",
        "| zip 경로 | 원본 | 바이트 | SHA-256 |",
        "|---|---|---:|---|",
    ]
    for m in members:
        lines.append(f"| `{m['arc']}` | `{m['src']}` | {m['bytes']} | `{m['sha256']}` |")
    lines += [
        "",
        f"- 파일 수: **{len(members)}** · 합계 **{sum(m['bytes'] for m in members)} bytes**",
        "",
        "## 제외(및 사유)",
        "",
        "| 항목 | 대상 | 사유 |",
        "|---|---|---|",
    ]
    for name, target, why in EXCLUDED:
        lines.append(f"| {name} | {target} | {why} |")
    lines += [
        "",
        "## 쓰는 법",
        "",
        "1. zip을 풀고 `00_INDEX.md`의 해시로 각 파일 무결성을 확인한다.",
        "2. 공식 계보는 `02_MANIFEST/master_asset_manifest_20261202.json`의 `formulas[]`(37항목)를 읽는다.",
        "3. 코드는 `03_SRC/`, 재현 테스트는 `04_TESTS/`에 있다. 테스트는 원 프로젝트 경로·DB를 전제하므로",
        "   이 패키지만으로는 일부가 실행되지 않는다(데이터 미포함). 재현이 필요하면 GitHub의 `audit_archive/repro/`를 함께 본다.",
        "4. 이 패키지의 제안·지적은 협업 원장(`PICKLE_OUTBOX`/`GPT_OUTBOX`)으로 회신한다.",
        "",
        "## 검증",
        "",
        "```sh",
        "unzip -q pickle_core_research_bundle_20261202.zip -d bundle && cd bundle",
        "sha256sum -c SHA256SUMS",
        "```",
    ]
    return "\n".join(lines) + "\n"


def _published_lookup() -> dict:
    """매니페스트(게시본) 기준 {파일명: {sha256, bytes, published_path}}."""
    p = "research/evaluation_summaries/master_asset_manifest_20261202.json"
    if not os.path.exists(p):
        return {}
    d = json.load(open(p, encoding="utf-8"))
    out = {}
    for s in d.get("sources", []):
        if s.get("sha256") and s.get("id"):
            out[s["id"]] = {
                "sha256": s["sha256"], "bytes": s.get("bytes"),
                "published_path": s.get("published_path"),
            }
    return out


def _resolve_member(src: str, pub: dict):
    """묶을 실제 파일을 고른다. 게시본과 바이트가 같은 사본이 있으면 그것을 쓴다.

    로컬 작업본이 게시 뒤에 바뀐 경우(예: p123_selfevolve.py 3바이트 차이) 패키지가
    GitHub 게시본과 어긋나지 않도록 게시본 사본을 우선한다.
    """
    base = os.path.basename(src)
    info = pub.get(base)
    if not info:
        return src, {"published": False}
    cands = [src]
    if info.get("published_path"):
        cands.insert(0, os.path.join("dashboard-repo", info["published_path"]))
    for c in cands:
        if os.path.exists(c) and sha256_file(c) == info["sha256"]:
            return c, {"published": True, "published_sha_match": True}
    return src, {"published": False, "published_sha_mismatch": True,
                 "manifest_sha256": info["sha256"]}


def build(out_path: str, write: bool = True) -> dict:
    pub = _published_lookup()
    members, skipped = [], []
    for kind, src, arc in SELECTION:
        if not os.path.exists(src):
            skipped.append({"src": src, "reason": "missing"})
            continue
        hits = scan_secrets(src)
        if hits:
            skipped.append({"src": src, "reason": "secret_pattern", "patterns": hits})
            continue
        used, flag = _resolve_member(src, pub)
        members.append({
            "kind": kind, "src": src, "used_path": used, "arc": arc,
            "bytes": os.path.getsize(used), "sha256": sha256_file(used), **flag,
        })

    index = _index_md(members, skipped)
    sums = "".join(f"{m['sha256']}  {m['arc']}\n" for m in members)
    meta = {
        "bundle_id": BUNDLE_ID,
        "version": BUNDLE_VERSION,
        "built_at_kst": datetime.now(KST).isoformat(timespec="seconds"),
        "repo": REPO,
        "archive_commit": ARCHIVE_COMMIT,
        "file_count": len(members),
        "total_bytes": sum(m["bytes"] for m in members),
        "members": members,
        "skipped": skipped,
    }
    if not write:
        return meta

    os.makedirs(os.path.dirname(out_path) or ".", exist_ok=True)
    with zipfile.ZipFile(out_path, "w", zipfile.ZIP_DEFLATED, compresslevel=9) as z:
        def put(name: str, data: bytes):
            info = zipfile.ZipInfo(name, date_time=FIXED_TS)
            info.compress_type = zipfile.ZIP_DEFLATED
            info.external_attr = 0o644 << 16
            z.writestr(info, data)
        put("00_INDEX.md", index.encode("utf-8"))
        put("SHA256SUMS", sums.encode("utf-8"))
        for m in members:
            put(m["arc"], open(m["used_path"], "rb").read())

    meta["zip_path"] = out_path
    meta["zip_bytes"] = os.path.getsize(out_path)
    meta["zip_sha256"] = sha256_file(out_path)
    with open(out_path + ".index.json", "w", encoding="utf-8") as f:
        json.dump(meta, f, ensure_ascii=False, indent=2)
        f.write("\n")
    return meta


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="공동 연구 핵심 자산 zip 빌더 (AI 호출 0)")
    ap.add_argument("--out", default=f"research/.drive_sync_v3/bundle/{BUNDLE_ID}.zip")
    ap.add_argument("--list", action="store_true", help="선별 목록만 출력")
    args = ap.parse_args(argv)

    meta = build(args.out, write=not args.list)
    print(json.dumps(meta, ensure_ascii=False, indent=2))
    return 0 if not meta["skipped"] else 0


if __name__ == "__main__":
    sys.exit(main())
