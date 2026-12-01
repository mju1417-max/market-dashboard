#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""audit_archive/sync_audit_archive.py — 감사 아카이브 증분 동기화 (AI 호출 0원)

하는 일
  1. 원본(연구 코드·보고서·예약 작업·전진 원장·DB 원장)에서 **바뀐 것만** audit_archive/ 로 복사한다.
     복사할 때 원본의 **상대경로를 그대로 보존**한다(파일명만으로 평탄화하지 않는다).
  2. 복사본에서 개인정보를 정규화한다. 개인정보 목록은 **저장소 밖 비공개 설정**에서 읽는다
     (`AUDIT_PII_CONFIG`, 기본값 `<workspace>/.audit_pii.local.json`). 스크립트에는 값이 없다.
  3. 비밀정보·개인정보를 스캔한다. `--dry-run` 에서도 **게시 예정 내용**을 실제로 스캔한다.
     1건이라도 걸리면 커밋하지 않는다.
  4. 같은 회차(run_id) 기준으로 `manifest.json` · `audit/integrity_summary.json` ·
     `audit/secret_scan_report.json` 을 갱신한다.
  5. 전용 클론 + 임시 `GIT_INDEX_FILE` 로 감사 전용 커밋만 만든다(다른 작업의 스테이징과 섞이지 않는다).
  6. 푸시 후 원격 게시 파일(`git ls-tree`)과 raw HTTP 표본의 SHA-256 을 대조하고
     `audit/remote_verify.json` 에 기록한다.

실행 안전장치
  · 실행 잠금(fcntl flock) — 중복 실행 방지
  · 시간 예산(기본 45초) — 넘으면 커밋하지 않고 체크포인트만 저장하고 종료
  · 체크포인트(`.audit_sync/state.json`) — DB 증분 위치·스캔 캐시·해시 캐시
  · 재시도(지수 백오프) — fetch/push
  · 실패 복구 — 임시 스테이징에서 검증 후 반영, 실패 시 이번 회차 변경만 되돌림

사용
  python3 audit_archive/sync_audit_archive.py --dry-run
  python3 audit_archive/sync_audit_archive.py --repo /workspace/audit_sync/md_clone --workspace /workspace
  python3 audit_archive/sync_audit_archive.py --event research-complete
  python3 audit_archive/sync_audit_archive.py --verify-run          # 세 장부 정합 재검증
"""
from __future__ import annotations

import argparse
import errno
import fcntl
import hashlib
import json
import os
import random
import re
import shutil
import sqlite3
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
TEXT_EXT = {".py", ".sh", ".md", ".json", ".jsonl", ".txt", ".csv", ".yaml", ".yml",
            ".html", ".css", ".js", ".toml", ".ini", ".cfg", ".log", ".out", ".err"}
SKIP_PARTS = {"__pycache__", ".git", ".venv", ".venv_research", "node_modules", "pkgs",
              "lgbpkg", ".mypy_cache", ".pytest_cache"}
SKIP_FILES = {"sync_audit_archive.py"}  # 자기 자신은 복사 대상이 아니다(스캔 제외와 별개)
INTERNAL_ACTIONS = {"heartbeat", "explore-offer-review", "my-day-preparation"}
DEFAULT_MAX_FILE_MB = 8.0
DEFAULT_MAX_TOTAL_MB = 140.0
DEFAULT_BUDGET_S = 45.0
DELTA_FILE_MAX_MB = 40.0
CHANGED_SCAN_MAX_ROWS = 12000
FULL_SCAN_INTERVAL_H = 144.0
REPO_SLUG = "mju1417-max/market-dashboard"
TEMP_REF = "refs/heads/audit-sync-pending"

PII_ENV = "AUDIT_PII_CONFIG"
PII_KEYS = ("names", "birth_dates", "phones", "chat_ids", "emails", "extra_literals")
PII_PLACEHOLDER = {
    "names": "사용자",
    "birth_dates": "<BIRTH_DATE_REDACTED>",
    "phones": "<PHONE_REDACTED>",
    "chat_ids": "<CHAT_ID_REDACTED>",
    "emails": "<EMAIL_REDACTED>",
    "extra_literals": "<REDACTED>",
}


class SyncError(RuntimeError):
    def __init__(self, code: int, message: str):
        super().__init__(message)
        self.code = code


class BudgetExceeded(SyncError):
    def __init__(self, stage: str):
        super().__init__(5, f"시간 예산 초과({stage}) — 커밋하지 않고 체크포인트만 저장했다")


def now_kst() -> datetime:
    return datetime.now(KST)


def iso(dt: datetime | None = None) -> str:
    return (dt or now_kst()).isoformat(timespec="seconds")


def new_run_id() -> str:
    return now_kst().strftime("%Y%m%dT%H%M%S") + "-" + os.urandom(3).hex()


# ---------------------------------------------------------------------------
# 개인정보 설정 (값은 저장소에 두지 않는다)
# ---------------------------------------------------------------------------
def default_pii_path(ws: Path) -> Path:
    return Path(os.environ.get(PII_ENV) or (ws / ".audit_pii.local.json"))


def load_pii(path: Path) -> dict:
    """비공개 설정에서 개인정보 치환 목록을 읽는다. 없으면 fail-closed."""
    cfg = {k: [] for k in PII_KEYS}
    if not path.exists():
        raise SyncError(2, f"개인정보 설정이 없다: {path}\n"
                           f"  {PII_ENV} 환경변수나 위 경로에 {list(PII_KEYS)} 목록을 둘 것. "
                           f"(값은 공개 저장소에 커밋하지 않는다)")
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except Exception as e:  # pragma: no cover - 손상된 설정
        raise SyncError(2, f"개인정보 설정을 읽을 수 없다({path}): {e}")
    if not isinstance(raw, dict):
        raise SyncError(2, f"개인정보 설정 형식이 dict 가 아니다: {path}")
    for k in PII_KEYS:
        v = raw.get(k) or []
        if isinstance(v, str):
            v = [v]
        cfg[k] = [str(x) for x in v if str(x)]
    if not cfg["names"]:
        raise SyncError(2, f"개인정보 설정에 names 가 비어 있다: {path}")
    return cfg


# ---------------------------------------------------------------------------
# 정규화 · 스캔
# ---------------------------------------------------------------------------
ABS_PATH = (re.compile(rb"/workspace/"), b"<WORKSPACE>/")
HOME_PATH = (re.compile(rb"/home/[A-Za-z0-9_.-]+/"), b"<HOME>/")
PLATFORM_ID = (re.compile(rb"user_user-live-[0-9a-fA-F-]{20,}"), b"<USER_ID_REDACTED>")
_CHAT_WORD = "(?:chat|대화방|챗)".encode("utf-8")
_CHAT_KEY = "(?:id|아이디)".encode("utf-8")
CHAT_ID = re.compile(b"(?i)((" + _CHAT_WORD + b")[ _-]?" + _CHAT_KEY + br"[\s\"']*[=:][\s\"']*)(-?\d{6,13})")
PHONE = re.compile(rb"(?<![0-9a-fA-F.])01[016789][-\s]?\d{3,4}[-\s]?\d{4}(?![0-9a-fA-F-])")
RRN = re.compile(rb"(?<![\d.])\d{6}-[1-4]\d{6}(?![\d.])")
EMAIL = re.compile(rb"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
NOREPLY_OK = re.compile(rb"@users\.noreply\.github\.com$")

SECRETS = {
    "telegram_bot_token": re.compile(rb"\b\d{8,10}:[A-Za-z0-9_-]{35}\b"),
    "github_token": re.compile(rb"\b(ghp_[A-Za-z0-9]{20,}|gho_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})\b"),
    "aws_key": re.compile(rb"\bAKIA[0-9A-Z]{16}\b"),
    "openai_key": re.compile(rb"\bsk-[A-Za-z0-9]{20,}\b"),
    "private_key": re.compile(rb"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
    "exchange_key": re.compile(rb"(?i)(access[_-]?key|secret[_-]?key)\s*[:=]\s*[\"'][A-Za-z0-9+/=_-]{32,}[\"']"),
    "env_value": re.compile(rb"(?im)^(TELEGRAM_BOT_TOKEN|TELEGRAM_CHAT_ID|UPBIT_SECRET_KEY|UPBIT_ACCESS_KEY|GITHUB_TOKEN)\s*=\s*\S+"),
    "chat_id": re.compile(b"(?i)" + _CHAT_WORD + b"[ _-]?" + _CHAT_KEY + br"[\s\"']*[=:][\s\"']*-?\d{6,13}"),
    "phone": PHONE,
    "rrn": RRN,
    "email": re.compile(rb"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.(?:com|net|org|co\.kr|kr)\b"),
    "abs_path": re.compile(rb"/workspace/"),
    "home_path": re.compile(rb"/home/[A-Za-z0-9_.-]+/"),
    "platform_user_id": PLATFORM_ID[0],
}

ALLOWED_HITS = [
    (re.compile(rb"mju1417-max@users\.noreply\.github\.com"), "공개 저장소 커밋 작성자 noreply 별칭"),
    (re.compile(rb"/workspace/"), "sync_audit_archive.py 자체의 정규화 패턴 리터럴"),
]


def normalize(data: bytes, pii: dict) -> tuple[bytes, dict]:
    """개인정보·경로를 일반화한다. 실제 값은 반환값에 남기지 않는다."""
    out = data
    counts: Counter = Counter()

    for key in PII_KEYS:
        placeholder = PII_PLACEHOLDER[key].encode("utf-8")
        for term in pii.get(key, []):
            b = term.encode("utf-8")
            if b and b in out:
                counts[key] += out.count(b)
                out = out.replace(b, placeholder)

    if ABS_PATH[0].search(out):
        counts["abs_path"] += len(ABS_PATH[0].findall(out))
        out = ABS_PATH[0].sub(ABS_PATH[1], out)
    if HOME_PATH[0].search(out):
        counts["home_path"] += len(HOME_PATH[0].findall(out))
        out = HOME_PATH[0].sub(HOME_PATH[1], out)
    if PLATFORM_ID[0].search(out):
        counts["platform_user_id"] += len(PLATFORM_ID[0].findall(out))
        out = PLATFORM_ID[0].sub(PLATFORM_ID[1], out)

    def _chat(m: re.Match) -> bytes:
        counts["chat_id"] += 1
        return m.group(1) + b"<CHAT_ID_REDACTED>"

    out = CHAT_ID.sub(_chat, out)
    counts["phone"] += len(PHONE.findall(out))
    out = PHONE.sub(b"<PHONE_REDACTED>", out)
    counts["rrn"] += len(RRN.findall(out))
    out = RRN.sub(b"<RRN_REDACTED>", out)

    def _email(m: re.Match) -> bytes:
        if NOREPLY_OK.search(m.group(0)):
            return m.group(0)
        counts["email"] += 1
        return b"<EMAIL_REDACTED>"

    out = EMAIL.sub(_email, out)
    return out, {k: v for k, v in counts.items() if v}


def scan_bytes(data: bytes, rel: str, pii: dict) -> list[dict]:
    """게시 예정/게시된 바이트에서 비밀정보·개인정보를 찾는다(값은 마스킹해 보고)."""
    hits: list[dict] = []
    # 게시 도구·검증 코드가 담는 패턴 리터럴·더미 값은 실제 유출이 아니다.
    allowed_literal = (
        b"123456789", b"010-1234-5678", b"01012345678", b"someone@gmail.com",
        b"ghp_" + b"A" * 36, b"ghp_" + b"B" * 36,
        b"t@example.com", b"t@example", b"example.com",
    )
    for name, rx in SECRETS.items():
        for m in rx.finditer(data):
            frag = m.group(0)
            if name == "email" and NOREPLY_OK.search(frag):
                continue
            if name in ("abs_path", "home_path") and rel.endswith("sync_audit_archive.py"):
                continue
            # 더미 값 허용은 테스트·도구 파일로 한정한다(실제 유출은 어디서든 잡는다)
            is_fixture = "/tests/" in rel or rel.endswith("test_sync_audit_archive.py") \
                or rel.endswith("sync_audit_archive.py")
            if is_fixture and name in ("chat_id", "phone", "email", "github_token") \
                    and any(a in frag for a in allowed_literal):
                continue
            masked = frag[:3].decode("utf-8", "replace") + "***"
            hits.append(dict(pattern=name, path=rel, masked=masked))
    for key in PII_KEYS:
        for term in pii.get(key, []):
            b = term.encode("utf-8")
            if b and b in data:
                hits.append(dict(pattern=f"pii_{key}", path=rel, masked=b[:2].decode("utf-8", "replace") + "***"))
    return hits


# ---------------------------------------------------------------------------
# 게시 규칙 (원본 상대경로 보존)
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class FileRule:
    base: str
    pattern: str
    dest: str
    category: str
    purpose: str
    operating: bool
    max_mb: float | None = None


RULES: list[FileRule] = [
    # 운영·연구 코드
    FileRule("research", "*.py", "src/research", "src", "운영·연구 파이썬 모듈(최상위)", True),
    FileRule("research", "*.sh", "src/research", "src", "운영 셸 스크립트", True),
    # 연구 보고서·평가 결과 (P1: 연구 보고서·테스트 결과)
    FileRule("research/reports", "*.md", "research/reports", "research", "연구 보고서 원문", False),
    FileRule("research/evaluation_summaries", "*.json", "research/evaluation_summaries", "research",
             "평가·백테스트·예측 평가 결과 JSON", False),
    FileRule("research/directives", "*.md", "coordination/directives", "coordination", "GPT 감사 지시서 원문", False),
    # 테스트 (P1)
    FileRule("research/tests", "*.py", "tests", "tests", "테스트 코드", False),
    FileRule("research/test_results", "*.json", "tests/test_results", "tests", "테스트 실행 결과", False),
    # 독립 재현 패키지 (P3 산출물 경로 자동 포함)
    FileRule("research/repro_package", "**/*", "repro", "repro", "독립 재현 패키지(P3 스키마·스크립트·기대값)", False),
    FileRule("research/repro", "**/*", "repro", "repro", "독립 재현 패키지(보조 경로)", False),
    # 예측 성능 평가 원장 (P4 산출물 경로 자동 포함)
    FileRule("research", "*forecast*ledger*.jsonl", "forward/prediction_ledger", "forward",
             "판단 시점 예측 기록(append-only)", False),
    FileRule("research", "*forecast*.jsonl", "forward/prediction_ledger", "forward",
             "판단 시점 예측 기록(append-only)", False),
    FileRule("research", "*forecast*eval*.json", "research/evaluation_summaries", "research",
             "예측 성능 평가 결과", False),
    FileRule("research/state", "*forecast*", "forward/prediction_ledger", "forward",
             "판단 시점 예측 불변 원장(P4 append-only)", False),
    # 백테스트 원본
    FileRule("research/.p118", "*.json", "backtests/p118", "backtests", "P118 결과 원본", False),
    FileRule("research/.p119", "*.json", "backtests/p119", "backtests", "P119 결과 원본", False),
    FileRule("research/.p120", "*.json", "backtests/p120", "backtests", "P120 결과 원본", False),
    FileRule("research/.p121", "*.json", "backtests/p121", "backtests", "P121 결과 원본", False),
    FileRule("research/.p123", "*.json", "backtests/p123", "backtests", "P123 결과 원본", False),
    FileRule("research/.p108_exits", "*.json", "backtests/p108_exits", "backtests", "P108 청산 비교 결과", False),
    # 모델 사양·특징 정의 (P1)
    FileRule("research/.p118", "*.py", "models/code/p118", "models", "P118 모델 코드", False),
    FileRule("research/.p119", "*.py", "models/code/p119", "models", "P119 모델 코드", False),
    FileRule("research/.p120", "*.py", "models/code/p120", "models", "P120 모델 코드", False),
    FileRule("research/.p121", "*.py", "models/code/p121", "models", "P121 모델 코드", False),
    FileRule("research/.p123", "*.py", "models/code/p123", "models", "P123 모델 코드", False),
    FileRule("research/.p121/models", "*.json", "models/artifacts", "models", "모델 아티팩트 메타", False),
    FileRule("research/models", "*.json", "models/specs", "models", "모델 사양·특징 정의", False),
    FileRule("research/models", "*.md", "models/specs", "models", "모델 문서", False),
    # 예약 작업 원문·runner (경로 보존: <action>/...)
    FileRule("scheduled-actions", "*/action.md", "operations/scheduled_actions_src", "operations",
             "예약 작업 정의 원문", True),
    FileRule("scheduled-actions", "*/check.sh", "operations/scheduled_actions_src", "operations",
             "예약 작업 실행 스크립트", True),
    FileRule("scheduled-actions", "*/meta.json", "operations/scheduled_actions_src", "operations",
             "예약 작업 실행 메타(주기·마지막 실행·실패)", True),
    FileRule("scheduled-actions", "*/runner/*.py", "strategies/runner_source", "strategies",
             "동결 전략 runner(자동 미러)", True),
    # 전진검증·모의매매 원장 상태 파일 (P1)
    FileRule("scheduled-actions", "*/state/*.json", "forward/state", "forward", "전진검증·모의매매 원장 상태", False),
    FileRule("scheduled-actions", "*/state/*.jsonl", "forward/state", "forward", "전진검증·모의매매 원장(JSONL)", False),
    FileRule("scheduled-actions", "*/state/*.log", "forward/state_logs", "forward", "전진검증 실행 로그", False),
    # 운영 상태
    FileRule("monitor", "*.json", "operations/monitor", "operations", "5분 운영 게시 스냅숏(읽기 전용 사본)", False),
]

# 원본 경로 → 게시 경로 고정(2026-12-01 수동 큐레이션 이름을 그대로 이어 쓴다)
SOURCE_OVERRIDES = {
    "scheduled-actions/🔬-gen3-2x2-할인15-보유24h-shadow/state/gen3_2x2_shadow.json": "forward/gen3_2x2_shadow_full.json",
    "scheduled-actions/🔬-gen3-a-b-눌림제거-shadow/state/gen3_ab_shadow.json": "forward/gen3_ab_shadow.json",
    "scheduled-actions/🔬-gen3-트레일3-청산-ab-shadow/state/gen3_trail3_ab_shadow.json": "forward/gen3_trail3_shadow.json",
    "scheduled-actions/🔬-p101c-급등-가속전조-shadow/state/shadow.json": "forward/p101c_shadow.json",
    "scheduled-actions/🔬-p110-c3-tp3-60m-shadow/state/p110_c3_tp3_60m_shadow.json": "forward/p110_c3_shadow.json",
    "scheduled-actions/🔬-p113-모멘텀-tp5-120m-shadow/state/p113_momentum_shadow.json": "forward/p113_shadow.json",
    "scheduled-actions/🌟-3시장-일봉-스윙-통합-shadow/state/swing_shadow.json": "forward/swing_daily_shadow.json",
    "scheduled-actions/🇺🇸-us-시간봉-신경망-shadow/state/us_1h_mlp_shadow.json": "forward/us_1h_mlp_shadow.json",
    "scheduled-actions/🕒-kr-시간봉-스윙-shadow/state/tick.log": "forward/kr_1h_swing_tick.log",
    "scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_closed_archive.jsonl": "forward/up_forward_closed_archive.jsonl",
    "scheduled-actions/📈-업비트-모의투자-분석/state/portfolio.json": "forward/up_paper_portfolio.json",
}

# 파일명 평탄화로 서로 덮어쓰던 구 경로 — 새 경로 체계에서 남으면 제거한다
LEGACY_COLLISION_PREFIXES = (
    "audit_archive/operations/scheduled_actions_src/",
    "audit_archive/strategies/code/_runner/",
)

# 파일 복사가 아니라 DB 에서 직접 뽑는 원장 (P1 · P4)
DB_PATHS = {
    "rec_live": ("scheduled-actions/🚀-실시간-추천-발송-연결/state/rec_live.db",
                 "REC_LIVE_DB"),
    "knowledge": ("scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db",
                  "KNOWLEDGE_DB"),
    "p108": ("scheduled-actions/🔬-자가발전-패턴-연구/state/p108_engine.db",
             "P108_DB"),
    "prospective": ("scheduled-actions/🔬-p1-p2-독립-shadow-전진/state/prospective_shadow.db",
                    "PROSPECTIVE_DB"),
}


@dataclass(frozen=True)
class DbSpec:
    db: str
    table: str
    out: str
    category: str
    purpose: str
    operating: bool = False


# 작은 원장: 매 회차 전체 스냅숏(내용이 같으면 쓰지 않는다)
DB_SNAPSHOTS: list[DbSpec] = [
    DbSpec("knowledge", "strategy_registry", "strategies/registry.json", "strategies",
           "전략 등록·승격·기각 원장(규칙 단위)", True),
    DbSpec("knowledge", "prod_signals", "strategies/prod_signals.json", "strategies",
           "운영 신호 원장(판단 시각·수신 시각)", True),
    DbSpec("knowledge", "research_generations", "strategies/research_generations.json", "strategies",
           "연구 세대 원장", False),
    DbSpec("knowledge", "research_meta", "strategies/research_meta.json", "strategies",
           "연구 메타(가설·상태)", False),
    DbSpec("knowledge", "hypotheses", "strategies/hypotheses.json", "strategies", "가설 등록 원장", False),
    DbSpec("knowledge", "prod_runs", "forward/prod_runs.json", "forward", "운영 회차 원장", False),
    DbSpec("p108", "p108_promotions", "strategies/p108_promotions.json", "strategies",
           "P108 승격·기각 원장", True),
    DbSpec("p108", "p108_oos_ledger", "strategies/p108_oos_ledger.json", "strategies",
           "P108 OOS 판정 원장", True),
    DbSpec("p108", "p108_meta", "strategies/p108_meta.json", "strategies", "P108 엔진 메타", False),
    DbSpec("p108", "p108_rounds", "forward/p108_rounds.json", "forward", "P108 회차 결과", False),
    DbSpec("p108", "p108_ckpt", "data_manifest/p108_ckpt.json", "data_manifest",
           "P108 처리 커서(데이터 컷오프 근거)", False),
    # 예측 상승률·확률·도달시간 원장 (판단 시점 값) — P4 평가의 원천
    DbSpec("rec_live", "judgment_record", "forward/judgment_records.jsonl", "forward",
           "판단 당시 예측값(exp_rise_pct·p_up·eta·버전·decision_ts)", True),
    DbSpec("rec_live", "outcome", "forward/outcomes.jsonl", "forward",
           "만기 실제 결과 대조(pred_prob·prob_error·target_hit)", True),
    DbSpec("rec_live", "recommendation", "forward/recommendations.jsonl", "forward",
           "추천 원장(판단·발송 시각)", True),
    DbSpec("rec_live", "surge_event", "forward/surge_events.jsonl", "forward",
           "급등 사건 원장(포착·미포착·사후확인)", False),
    DbSpec("rec_live", "missed_surge", "forward/missed_surges.jsonl", "forward",
           "미포착 급등 원장(차단 사유)", False),
    DbSpec("rec_live", "surge_path", "forward/surge_paths.jsonl", "forward",
           "급등 이후 경로(MFE·도달시간)", False),
    DbSpec("rec_live", "failure_class", "strategies/failure_patterns.json", "strategies",
           "실패 원인 분류 원장", False),
    DbSpec("rec_live", "correction_record", "forward/correction_records.jsonl", "forward",
           "정정 기록(원장 값 변경 이력)", False),
    DbSpec("rec_live", "rec_state", "forward/rec_state.json", "forward", "추천 상태 원장", False),
    DbSpec("rec_live", "shadow_handoff", "forward/shadow_handoff.json", "forward",
           "Shadow 인계·채점 원장", False),
    DbSpec("rec_live", "rec_readiness", "forward/rec_readiness.json", "forward", "발송 자격 점검 원장", False),
    DbSpec("rec_live", "surge_round_stat", "forward/surge_round_stats.json", "forward",
           "급등 스캔 회차 통계(포착률 분모)", False),
    DbSpec("prospective", "ledger", "forward/p1_p2_ledger.jsonl", "forward", "P1·P2 전진 원장", False),
    DbSpec("prospective", "exit_fills", "forward/p1_p2_exit_fills.jsonl", "forward", "P1·P2 청산 체결", False),
    DbSpec("prospective", "rejections", "forward/p1_p2_rejections_sample.jsonl", "forward",
           "P1·P2 기각 표본", False),
]

# 큰·추가 전용 원장: rowid 증분 + 행 해시로 변경분만 일별 JSONL 에 덧붙인다
DB_DELTAS: list[DbSpec] = [
    DbSpec("rec_live", "dual_time_eval", "forward/db/dual_time_eval", "forward",
           "판단 시각 vs 발송 시각 이중 평가(예측 대비 실제)"),
    DbSpec("rec_live", "rec_event", "forward/db/rec_event", "forward", "추천 이벤트 로그"),
    DbSpec("rec_live", "gate_eval", "forward/db/gate_eval", "forward", "발송 게이트 평가"),
    DbSpec("rec_live", "shadow_rescore", "forward/db/shadow_rescore", "forward", "Shadow 재채점"),
    DbSpec("knowledge", "candidate_trials", "forward/db/candidate_trials", "forward",
           "자가발전 후보 시험 원장"),
    DbSpec("knowledge", "rotation_runs", "forward/db/rotation_runs", "forward", "연구 회전 실행"),
    DbSpec("knowledge", "rotation_errors", "forward/db/rotation_errors", "forward", "연구 회전 오류"),
    DbSpec("knowledge", "shadow_runs", "forward/db/shadow_runs", "forward", "Shadow 실행 기록"),
    DbSpec("knowledge", "prod_late_observations", "forward/db/prod_late_observations", "forward",
           "지연 수신 관측"),
    DbSpec("p108", "p108_trials", "forward/db/p108_trials", "forward", "P108 시험 결과"),
    DbSpec("p108", "p108_candidates", "forward/db/p108_candidates", "forward", "P108 후보 규칙"),
    DbSpec("p108", "p108_census", "forward/db/p108_census", "forward", "P108 피처 센서스"),
]

# DB 메타데이터(행 수·기간·수신 지연) — data_manifest
DATA_MANIFEST_DBS = {
    "UP": "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db",
    "KR": "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db",
    "US": "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db",
}


# ---------------------------------------------------------------------------
# 기본 도구
# ---------------------------------------------------------------------------
def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def atomic_write(p: Path, data: bytes) -> None:
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_name(p.name + ".tmp-sync")
    with open(tmp, "wb") as fh:
        fh.write(data)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, p)


def load_json(p: Path, default=None):
    if not p.exists():
        return default
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except Exception:
        return default


def jdump(obj) -> bytes:
    return (json.dumps(obj, ensure_ascii=False, indent=1, default=str) + "\n").encode("utf-8")


def jline(obj) -> bytes:
    return (json.dumps(obj, ensure_ascii=False, separators=(",", ":"), sort_keys=True, default=str) + "\n").encode("utf-8")


def open_ro(path: Path) -> sqlite3.Connection:
    con = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=5.0)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA query_only=ON")
    return con


def human(n: int) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024 or unit == "GB":
            return f"{n:.1f}{unit}" if unit != "B" else f"{n}B"
        n /= 1024.0
    return f"{n}B"


# ---------------------------------------------------------------------------
# 동기화 컨텍스트
# ---------------------------------------------------------------------------
@dataclass
class Plan:
    rel: str
    data: bytes
    category: str
    purpose: str
    operating: bool
    source_path: str
    kind: str = "file"
    sanitized: dict = field(default_factory=dict)


@dataclass
class Ctx:
    ws: Path
    repo: Path
    root: Path
    pii: dict
    state_dir: Path
    state: dict
    budget_s: float
    started: float
    dry_run: bool = False
    no_push: bool = False
    event: str = "daily"
    full_scan: bool = False
    keep_stale: bool = False
    skip_db: bool = False
    max_total_mb: float = DEFAULT_MAX_TOTAL_MB
    max_mb: float = DEFAULT_MAX_FILE_MB
    verbose: bool = False
    message: str | None = None

    @property
    def deadline(self) -> float:
        return self.started + self.budget_s

    def check_budget(self, stage: str) -> None:
        if time.time() > self.deadline:
            raise BudgetExceeded(stage)

    def log(self, *parts) -> None:
        print(*parts)


def make_ctx(args) -> Ctx:
    ws = Path(args.workspace).resolve()
    repo = Path(args.repo).resolve()
    root = repo / "audit_archive"
    if not root.exists():
        raise SyncError(2, f"audit_archive 가 없다: {root}")
    pii = load_pii(Path(args.pii_config) if args.pii_config else default_pii_path(ws))
    state_dir = Path(os.environ.get("AUDIT_SYNC_STATE") or (ws / ".audit_sync"))
    state_dir.mkdir(parents=True, exist_ok=True)
    state = load_json(state_dir / "state.json", {}) or {}
    state.setdefault("db", {})
    state.setdefault("scan_cache", {})
    state.setdefault("plan_cache", {})
    state.setdefault("hash_cache", {})
    return Ctx(ws=ws, repo=repo, root=root, pii=pii, state_dir=state_dir, state=state,
               budget_s=float(args.budget), started=time.time(), dry_run=args.dry_run,
               no_push=args.no_push, event=args.event, full_scan=args.full_scan,
               keep_stale=args.keep_stale, skip_db=args.skip_db,
               max_total_mb=float(args.max_total_mb), max_mb=float(args.max_file_mb),
               verbose=args.verbose,
               message=args.message)


def save_state(ctx: Ctx) -> None:
    atomic_write(ctx.state_dir / "state.json", jdump(ctx.state))


# ---------------------------------------------------------------------------
# 실행 잠금
# ---------------------------------------------------------------------------
class Lock:
    def __init__(self, path: Path):
        self.path = path
        self.fh = None

    def __enter__(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.fh = open(self.path, "a+")
        try:
            fcntl.flock(self.fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as e:
            self.fh.close()
            self.fh = None
            if e.errno in (errno.EACCES, errno.EAGAIN):
                raise SyncError(0, f"다른 동기화 실행이 진행 중이다(잠금: {self.path}) — 이번 회차는 건너뛴다")
            raise
        return self

    def __exit__(self, *exc):
        if self.fh:
            try:
                fcntl.flock(self.fh.fileno(), fcntl.LOCK_UN)
            finally:
                self.fh.close()
                self.fh = None


# ---------------------------------------------------------------------------
# git (격리 커밋)
# ---------------------------------------------------------------------------
def git(repo: Path, *args: str, check: bool = True, env: dict | None = None,
        timeout: int = 120, input_text: str | None = None) -> subprocess.CompletedProcess:
    e = dict(os.environ)
    e.update(env or {})
    try:
        r = subprocess.run(["git", "-C", str(repo), *args], capture_output=True, text=True,
                           env=e, timeout=timeout, input=input_text)
    except subprocess.TimeoutExpired:
        raise SyncError(6, f"git {' '.join(args)} 시간 초과")
    if check and r.returncode != 0:
        raise SyncError(6, f"git {' '.join(args)} 실패: {(r.stderr or r.stdout).strip()[:400]}")
    return r


def git_retry(repo: Path, *args: str, attempts: int = 4, base: float = 1.0) -> subprocess.CompletedProcess:
    last = None
    for i in range(attempts):
        r = git(repo, *args, check=False)
        if r.returncode == 0:
            return r
        last = r
        if i < attempts - 1:
            time.sleep(base * (2 ** i) + random.uniform(0, 0.3))
    raise SyncError(6, f"git {' '.join(args)} {attempts}회 실패: {(last.stderr or last.stdout).strip()[:400]}")


AUTHOR = ["-c", "user.name=mju1417-max",
          "-c", "user.email=mju1417-max@users.noreply.github.com"]

AUTHOR_ENV = {
    "GIT_AUTHOR_NAME": "mju1417-max",
    "GIT_AUTHOR_EMAIL": "mju1417-max@users.noreply.github.com",
    "GIT_COMMITTER_NAME": "mju1417-max",
    "GIT_COMMITTER_EMAIL": "mju1417-max@users.noreply.github.com",
}


def commit_isolated(repo: Path, pathspec: str, message: str, base: str = "HEAD") -> str | None:
    """임시 GIT_INDEX_FILE 로 base 위에 pathspec 만 담은 커밋을 만든다.

    작업 트리의 다른 변경·스테이징과 무관하고(전용 임시 인덱스), 리베이스도 필요 없다.
    base 트리와 결과 트리가 같으면 None 을 반환한다.
    """
    idx = repo / ".git" / f"audit_sync_{os.getpid()}.index"
    env = {"GIT_INDEX_FILE": str(idx)}
    try:
        git(repo, "read-tree", base, env=env)
        git(repo, "add", "-A", "--", pathspec, env=env)
        git(repo, "reset", "-q", "--", ":(glob)**/__pycache__/**", env=env, check=False)
        tree = git(repo, "write-tree", env=env).stdout.strip()
        base_tree = git(repo, "rev-parse", f"{base}^{{tree}}").stdout.strip()
        if tree == base_tree:
            return None
        commit = git(repo, "commit-tree", tree, "-p", base, "-F", "-",
                     env={**env, **AUTHOR_ENV}, input_text=message).stdout.strip()
        return commit
    finally:
        if idx.exists():
            try:
                idx.unlink()
            except OSError:
                pass


# ---------------------------------------------------------------------------
# 수집: 파일
# ---------------------------------------------------------------------------
def collect_files(ctx: Ctx) -> tuple[list[Plan], list[dict], dict[str, str]]:
    plans: list[Plan] = []
    excluded: list[dict] = []
    expected_by_source: dict[str, str] = {}
    seen: dict[str, str] = {}
    max_bytes = int(ctx.max_mb * 1024 * 1024)

    def add(src: Path, rel: str, cat: str, purpose: str, operating: bool) -> None:
        source_path = str(src.relative_to(ctx.ws))
        if rel in seen:
            excluded.append(dict(path=rel, source_path=source_path, reason=f"경로 충돌({seen[rel]})"))
            return
        st = src.stat()
        size = st.st_size
        if size > max_bytes:
            excluded.append(dict(path=rel, source_path=source_path,
                                 reason=f"크기 상한({ctx.max_mb:.0f}MiB) 초과 — {human(size)}"))
            return
        # 이전 회차와 원본이 같고 게시본도 그대로면 다시 읽지 않는다(예산 보호)
        pc = (ctx.state.get("plan_cache") or {}).get(source_path)
        if (not ctx.full_scan and pc and pc.get("rel") == rel and pc.get("size") == size
                and pc.get("mtime") == int(st.st_mtime)):
            dst = ctx.root / rel
            if dst.exists() and dst.stat().st_size == pc.get("bytes", -1):
                seen[rel] = source_path
                expected_by_source[source_path] = rel
                return
        raw = src.read_bytes()
        data = raw
        sanitized: dict = {}
        if src.suffix.lower() in TEXT_EXT:
            data, sanitized = normalize(raw, ctx.pii)
        seen[rel] = source_path
        expected_by_source[source_path] = rel
        (ctx.state.setdefault("plan_cache", {}))[source_path] = {
            "rel": rel, "size": size, "mtime": int(st.st_mtime),
            "bytes": len(data), "sha256": sha256_bytes(data), "sanitized": sanitized}
        plans.append(Plan(rel=rel, data=data, category=cat, purpose=purpose, operating=operating,
                          source_path=source_path, kind="file", sanitized=sanitized))

    # 1) 고정 경로(이름 유지)
    for source_path, rel in SOURCE_OVERRIDES.items():
        src = ctx.ws / source_path
        if src.is_file():
            add(src, rel, "forward", "전진검증·모의매매 원장(연속 게시)", False)

    # 2) 규칙 기반 (상대경로 보존)
    for rule in RULES:
        if not rule.base:
            continue
        base = ctx.ws / rule.base
        if not base.exists():
            continue
        for src in sorted(base.glob(rule.pattern)):
            if not src.is_file():
                continue
            if any(part in SKIP_PARTS for part in src.parts):
                continue
            if src.name.startswith(".") or ".superseded" in src.name or src.name.endswith(".bak"):
                continue
            rel_src = src.relative_to(base)
            if rule.base == "scheduled-actions" and rel_src.parts and rel_src.parts[0] in INTERNAL_ACTIONS:
                continue
            source_path = str(src.relative_to(ctx.ws))
            if source_path in SOURCE_OVERRIDES:
                continue
            add(src, f"{rule.dest}/{rel_src.as_posix()}", rule.category, rule.purpose, rule.operating)
    return plans, excluded, expected_by_source


# ---------------------------------------------------------------------------
# 수집: DB
# ---------------------------------------------------------------------------
def db_path(ctx: Ctx, name: str) -> Path | None:
    rel, env = DB_PATHS[name]
    p = Path(os.environ.get(env) or (ctx.ws / rel))
    return p if p.exists() else None


def rows_to_jsonl(con, table: str, where: str = "", params=()) -> list[tuple[int, dict]]:
    cols = [r[1] for r in con.execute(f'PRAGMA table_info("{table}")')]
    sql = f'SELECT rowid AS __rowid, * FROM "{table}"'
    if where:
        sql += f" WHERE {where}"
    sql += " ORDER BY rowid"
    out = []
    for row in con.execute(sql, params):
        d = {k: row[k] for k in row.keys() if k != "__rowid"}
        out.append((row["__rowid"], d))
    return out


def collect_db_snapshots(ctx: Ctx) -> tuple[list[Plan], list[dict]]:
    plans: list[Plan] = []
    excluded: list[dict] = []
    for spec in DB_SNAPSHOTS:
        ctx.check_budget(f"db snapshot {spec.table}")
        p = db_path(ctx, spec.db)
        if not p:
            excluded.append(dict(path=spec.out, source_path=DB_PATHS[spec.db][0], reason="DB 없음"))
            continue
        try:
            con = open_ro(p)
            try:
                rows = rows_to_jsonl(con, spec.table)
            finally:
                con.close()
        except sqlite3.DatabaseError as e:
            excluded.append(dict(path=spec.out, source_path=f"{DB_PATHS[spec.db][0]}:{spec.table}",
                                 reason=f"DB 읽기 실패: {e}"))
            continue
        payload = {
            "run_id": ctx.state.get("current_run_id"),
            "generated_at": iso(),
            "source": {"db": str(Path(DB_PATHS[spec.db][0]).name), "table": spec.table},
            "count": len(rows),
            "rows": [d for _, d in rows],
        }
        if spec.out.endswith(".jsonl"):
            data = b"".join(jline(d) for _, d in rows)
        else:
            data = jdump(payload)
        data, sanitized = normalize(data, ctx.pii)
        plans.append(Plan(rel=spec.out, data=data, category=spec.category, purpose=spec.purpose,
                          operating=spec.operating,
                          source_path=f"{DB_PATHS[spec.db][0]}:{spec.table}",
                          kind="db_snapshot", sanitized=sanitized))
    return plans, excluded


def delta_state(ctx: Ctx, spec: DbSpec) -> dict:
    key = f"{spec.db}:{spec.table}"
    return ctx.state["db"].get(key) or {"max_rowid": 0, "hashes": {}, "last_full_scan": None}


def collect_db_deltas(ctx: Ctx) -> tuple[list[Plan], list[dict]]:
    """rowid 증분 + 행 내용 해시로 변경분만 덧붙인다(append-only 일별 JSONL)."""
    plans: list[Plan] = []
    excluded: list[dict] = []
    day = now_kst().strftime("%Y-%m-%d")
    for spec in DB_DELTAS:
        ctx.check_budget(f"db delta {spec.table}")
        p = db_path(ctx, spec.db)
        if not p:
            excluded.append(dict(path=spec.out, source_path=DB_PATHS[spec.db][0], reason="DB 없음"))
            continue
        st = delta_state(ctx, spec)
        try:
            con = open_ro(p)
            try:
                nrows = con.execute(f'SELECT COUNT(*) FROM "{spec.table}"').fetchone()[0]
                max_rowid = con.execute(f'SELECT COALESCE(MAX(rowid),0) FROM "{spec.table}"').fetchone()[0]
                wm = int(st.get("max_rowid") or 0)
                hashes: dict = dict(st.get("hashes") or {})
                full_due = False
                if st.get("last_full_scan"):
                    try:
                        full_due = (now_kst() - datetime.fromisoformat(st["last_full_scan"])).total_seconds() > FULL_SCAN_INTERVAL_H * 3600
                    except ValueError:
                        full_due = True
                else:
                    full_due = True
                changed: list[tuple[int, dict]] = []
                new_rows: list[tuple[int, dict]] = []
                if nrows <= CHANGED_SCAN_MAX_ROWS:
                    for rowid, row in rows_to_jsonl(con, spec.table):
                        h = hashlib.blake2b(jline(row), digest_size=8).hexdigest()
                        if rowid > wm or hashes.get(str(rowid)) != h:
                            changed.append((rowid, row))
                            hashes[str(rowid)] = h
                        if rowid > wm:
                            new_rows.append((rowid, row))
                else:
                    for rowid, row in rows_to_jsonl(con, spec.table, "rowid > ?", (wm,)):
                        h = hashlib.blake2b(jline(row), digest_size=8).hexdigest()
                        changed.append((rowid, row))
                        hashes[str(rowid)] = h
                    if full_due:
                        # 큰 표는 6일에 한 번 전체를 훑어 갱신 누락을 잡는다
                        for rowid, row in rows_to_jsonl(con, spec.table):
                            h = hashlib.blake2b(jline(row), digest_size=8).hexdigest()
                            if hashes.get(str(rowid)) != h:
                                changed.append((rowid, row))
                                hashes[str(rowid)] = h
            finally:
                con.close()
        except sqlite3.DatabaseError as e:
            excluded.append(dict(path=spec.out, source_path=f"{DB_PATHS[spec.db][0]}:{spec.table}",
                                 reason=f"DB 읽기 실패: {e}"))
            continue

        dedup = {rowid: row for rowid, row in changed}
        if dedup:
            lines = [jline({"t": iso(), "rowid": r, "row": row}) for r, row in sorted(dedup.items())]
            blob = b"".join(lines)
            rel = f"{spec.out}/{day}.jsonl"
            existing_path = ctx.root / rel
            limit = DELTA_FILE_MAX_MB * 1024 * 1024
            prior = existing_path.stat().st_size if existing_path.exists() else 0
            if prior + len(blob) > limit:
                rel = f"{spec.out}/{day}_b.jsonl"
                existing_path = ctx.root / rel
                prior = existing_path.stat().st_size if existing_path.exists() else 0
            data = blob if (ctx.dry_run or not existing_path.exists()) else existing_path.read_bytes() + blob
            data, sanitized = normalize(data, ctx.pii)
            plans.append(Plan(rel=rel, data=data, category=spec.category, purpose=spec.purpose,
                              operating=spec.operating,
                              source_path=f"{DB_PATHS[spec.db][0]}:{spec.table}",
                              kind="db_delta", sanitized=sanitized))
            if not ctx.dry_run:
                st["max_rowid"] = max(int(st.get("max_rowid") or 0), max(dedup))
                st["hashes"] = hashes
                if nrows > CHANGED_SCAN_MAX_ROWS and full_due:
                    st["last_full_scan"] = iso()
                ctx.state["db"][f"{spec.db}:{spec.table}"] = st
        elif not st.get("max_rowid"):
            st["max_rowid"] = int(max_rowid)
            if not ctx.dry_run:
                ctx.state["db"][f"{spec.db}:{spec.table}"] = st
    return plans, excluded


# ---------------------------------------------------------------------------
# 수집: 운영·데이터 메타데이터
# ---------------------------------------------------------------------------
def scheduled_actions_meta(ctx: Ctx) -> bytes:
    actions = []
    for meta_path in sorted((ctx.ws / "scheduled-actions").glob("*/meta.json")):
        name = meta_path.parent.name
        if name in INTERNAL_ACTIONS:
            continue
        meta = load_json(meta_path, {}) or {}
        title = None
        act = meta_path.parent / "action.md"
        if act.exists():
            for line in act.read_text(encoding="utf-8", errors="replace").splitlines()[:12]:
                if line.startswith("title:"):
                    title = line.split(":", 1)[1].strip().strip('"')
                    break
        actions.append({
            "name": name,
            "title": title,
            "paused": bool(meta.get("paused")),
            "next_run_at": meta.get("next_run_at"),
            "last_started_run_at": meta.get("last_started_run_at"),
            "last_finished_run_at": meta.get("last_finished_run_at"),
            "check_fail_count": meta.get("check_fail_count"),
            "last_failed_check_run_at": meta.get("last_failed_check_run_at"),
        })
    return jdump({"generated_at": iso(), "source": "scheduled-actions/*/meta.json",
                  "count": len(actions), "actions": actions})


def resources_meta(ctx: Ctx) -> bytes:
    info: dict = {"generated_at": iso()}
    try:
        la = os.getloadavg()
        info["loadavg"] = [round(x, 2) for x in la]
        info["cpu_cores"] = os.cpu_count()
    except OSError:
        pass
    try:
        mem = {}
        for line in open("/proc/meminfo"):
            k, _, rest = line.partition(":")
            mem[k] = rest.strip()
        info["meminfo"] = {k: mem.get(k) for k in ("MemTotal", "MemFree", "MemAvailable")}
    except OSError:
        pass
    try:
        du = shutil.disk_usage(str(ctx.ws))
        info["disk"] = {"total_gb": round(du.total / 1e9, 1), "used_gb": round(du.used / 1e9, 1),
                        "free_gb": round(du.free / 1e9, 1), "used_pct": round(100 * du.used / du.total, 1)}
    except OSError:
        pass
    return jdump(info)


def data_manifest_meta(ctx: Ctx) -> bytes | None:
    """3시장 원본 DB 메타데이터(행 수·기간·마지막 봉). DB 바이너리는 게시하지 않는다."""
    markets: dict = {}
    for mk, rel in DATA_MANIFEST_DBS.items():
        p = ctx.ws / rel
        if not p.exists():
            markets[mk] = {"path": rel, "state": "missing"}
            continue
        entry: dict = {"path": rel, "bytes": p.stat().st_size,
                       "mtime_kst": datetime.fromtimestamp(p.stat().st_mtime, KST).isoformat(timespec="seconds")}
        try:
            con = open_ro(p)
            try:
                tables = [r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")]
                tr: dict = {}
                for t in tables:
                    if not re.match(r"^[A-Za-z0-9_]+$", t):
                        continue
                    try:
                        tr[t] = int(con.execute(f'SELECT COALESCE(MAX(rowid),0) FROM "{t}"').fetchone()[0])
                    except sqlite3.DatabaseError:
                        continue
                entry["tables_maxrowid"] = tr
                for t in tables:
                    cols = [r[1] for r in con.execute(f'PRAGMA table_info("{t}")')]
                    ts = next((c for c in ("ts", "bar_ts", "minute_ts", "open_ts") if c in cols), None)
                    if ts and tr.get(t, 0) > 0:
                        row = con.execute(f'SELECT MIN("{ts}"), MAX("{ts}") FROM "{t}"').fetchone()
                        entry.setdefault("ranges", {})[t] = {
                            "min_ts": row[0],
                            "max_ts": row[1],
                            "min_kst": datetime.fromtimestamp(row[0], KST).isoformat(timespec="seconds") if row[0] else None,
                            "max_kst": datetime.fromtimestamp(row[1], KST).isoformat(timespec="seconds") if row[1] else None,
                        }
                        break
            finally:
                con.close()
        except sqlite3.DatabaseError as e:
            entry["state"] = f"read_error: {e}"
        markets[mk] = entry
    payload = {"run_id": ctx.state.get("current_run_id"), "generated_at": iso(),
               "access_rule": "mode=ro + PRAGMA query_only=ON (바이너리 DB 는 게시하지 않음)",
               "markets": markets}
    return jdump(payload)


# ---------------------------------------------------------------------------
# manifest · 무결성 장부
# ---------------------------------------------------------------------------
def build_manifest(ctx: Ctx, plans: list[Plan], excluded: list[dict],
                   previous: dict) -> tuple[dict, list[str]]:
    files = []
    hash_cache = ctx.state.setdefault("hash_cache", {})
    for plan in plans:
        rel_repo = f"audit_archive/{plan.rel}"
        files.append({
            "path": rel_repo,
            "category": plan.category,
            "purpose": plan.purpose,
            "bytes": len(plan.data),
            "sha256": sha256_bytes(plan.data),
            "mtime_kst": iso(),
            "operating_applied": plan.operating,
            "published": True,
            "exclude_reason": None,
            "source_path": plan.source_path,
            "kind": plan.kind,
            "sanitized": sorted(plan.sanitized.keys()),
        })
    planned_paths = {f["path"] for f in files}
    self_ref = {"audit_archive/manifest.json", "audit_archive/audit/integrity_summary.json",
                "audit_archive/audit/secret_scan_report.json", "audit_archive/audit/remote_verify.json"}
    # 이번 회차에 다시 쓰지 않은 기존 게시 파일도 장부에 남긴다
    missing = []
    for entry in previous.get("files", []):
        p = entry.get("path")
        if not p or p in planned_paths or p in self_ref:
            continue
        if p == "audit_archive/sync_audit_archive.py":
            sp = ctx.repo / p
            if sp.exists():
                files.append({**entry, "bytes": sp.stat().st_size, "sha256": sha256_file(sp),
                              "mtime_kst": iso(), "sanitized": [], "source_path": "(동기화 스크립트 자체)"})
            continue
        fp = ctx.repo / p
        if not fp.exists():
            missing.append(p)
            continue
        st = fp.stat()
        cached = hash_cache.get(p)
        if not cached or cached.get("size") != st.st_size or cached.get("mtime") != int(st.st_mtime):
            digest = sha256_file(fp)
            hash_cache[p] = {"size": st.st_size, "mtime": int(st.st_mtime), "sha256": digest}
        else:
            digest = cached["sha256"]
        files.append({**entry, "bytes": st.st_size, "sha256": digest,
                      "mtime_kst": datetime.fromtimestamp(st.st_mtime, KST).isoformat(timespec="seconds")})
    files.sort(key=lambda r: r["path"])
    counts = dict(previous.get("counts") or {})
    counts["published"] = len(files) + 3          # manifest + integrity_summary + secret_scan_report
    counts["published_listed"] = len(files)
    counts["self_referential_unlisted"] = 3
    marshaled = {"generated_at": iso(), "repo": REPO_SLUG, "root": "audit_archive",
                 "counts": counts, "files": files}
    return marshaled, missing


def write_ledgers(ctx: Ctx, run_id: str, plans: list[Plan], findings: list[dict],
                  scan_stats: dict, excluded: list[dict], stale: list[str],
                  extra: dict) -> tuple[dict, bytes, bytes, bytes]:
    """manifest · integrity_summary · secret_scan_report 를 같은 회차(run_id)로 만든다."""
    manifest_path = ctx.root / "manifest.json"
    previous = load_json(manifest_path, {}) or {}
    manifest, missing = build_manifest(ctx, plans, excluded, previous)
    if excluded:
        manifest["excluded_files_this_run"] = excluded
    if stale:
        manifest["removed_stale_this_run"] = stale
    manifest["sync"] = {**(previous.get("sync") or {}), **extra, "run_id": run_id, "generated_at": iso()}
    manifest_bytes = jdump(manifest)
    manifest_sha = sha256_bytes(manifest_bytes)

    by_cat: Counter = Counter()
    bytes_by_cat: Counter = Counter()
    for f in manifest["files"]:
        by_cat[f.get("category") or "other"] += 1
        bytes_by_cat[f.get("category") or "other"] += int(f.get("bytes") or 0)

    integrity = {
        "run_id": run_id,
        "generated_at": iso(),
        "manifest_path": "audit_archive/manifest.json",
        "manifest_sha256": manifest_sha,
        "published_files": manifest["counts"]["published"],
        "published_listed": manifest["counts"]["published_listed"],
        "published_bytes": sum(int(f.get("bytes") or 0) for f in manifest["files"]),
        "by_category": dict(sorted(by_cat.items())),
        "bytes_by_category": dict(sorted(bytes_by_cat.items())),
        "changed_this_run": extra.get("changed", 0),
        "secret_scan": {"findings": len(findings), "run_id": run_id},
        "consistency": {
            "same_run_id_required": ["manifest.json", "audit/integrity_summary.json",
                                     "audit/secret_scan_report.json", "audit/remote_verify.json"],
            "check_command": "python3 audit_archive/sync_audit_archive.py --verify-run",
        },
    }
    scan_report = {
        "run_id": run_id,
        "generated_at": iso(),
        "scope": "게시 예정/게시된 audit_archive/ 파일 전체(이번 회차 변경분은 메모리에서 먼저 스캔)",
        "method": "정규식 14종(토큰·키·chat_id·전화·주민번호·이메일·절대경로·홈경로·플랫폼ID) + 비공개 설정 개인정보 목록",
        "manifest_sha256": manifest_sha,
        "scanned_files": scan_stats.get("scanned", 0),
        "scanned_bytes": scan_stats.get("bytes", 0),
        "cache_hits": scan_stats.get("cache_hits", 0),
        "planned_files_scanned": scan_stats.get("planned", 0),
        "findings_total": len(findings),
        "findings_by_pattern": dict(Counter(f["pattern"] for f in findings)),
        "allowed_identifiers": [
            "mju1417-max@users.noreply.github.com (공개 커밋 작성자 noreply 별칭)",
            "sync_audit_archive.py (정규화 패턴 리터럴 — 값 아님)",
        ],
        "redactions_applied": extra.get("redactions", {}),
        "verdict": "PASS — 비밀정보·개인정보 0건" if not findings else "FAIL — 커밋 중단",
        "findings": findings[:50],
    }
    return manifest, manifest_bytes, jdump(integrity), jdump(scan_report)


# ---------------------------------------------------------------------------
# 스테이징 · 반영 · 되돌림
# ---------------------------------------------------------------------------
def apply_plans(ctx: Ctx, plans: list[Plan]) -> list[str]:
    """임시 스테이징에 먼저 쓰고, 검증이 끝난 뒤 대상 경로로 옮긴다."""
    stage = ctx.repo / ".git" / "audit_sync_stage"
    if stage.exists():
        shutil.rmtree(stage, ignore_errors=True)
    stage.mkdir(parents=True, exist_ok=True)
    for plan in plans:
        dst = stage / plan.rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        dst.write_bytes(plan.data)
    return sorted(plans_paths(plans))


def plans_paths(plans: list[Plan]) -> list[str]:
    return [p.rel for p in plans]


def rollback(ctx: Ctx, written: list[str], deleted: list[str] | None = None) -> None:
    """이번 회차에 작업 트리에 반영한 파일을 마지막 커밋 상태로 되돌린다."""
    for rel in written:
        tracked = git(ctx.repo, "ls-files", "--error-unmatch", f"audit_archive/{rel}", check=False)
        p = ctx.repo / "audit_archive" / rel
        if tracked.returncode == 0:
            git(ctx.repo, "checkout", "--", f"audit_archive/{rel}", check=False)
        elif p.exists():
            p.unlink()
    for rel in deleted or []:
        git(ctx.repo, "checkout", "--", rel, check=False)


def commit_stage(ctx: Ctx, plans: list[Plan]) -> list[str]:
    """게시 내용을 작업 트리에 반영한다. 실패하면 이번 회차에 만진 파일만 되돌린다.

    커밋은 임시 인덱스로 origin/main 위에서 만들므로, 여기서는 작업 트리만 맞춘다.
    """
    written: list[str] = []
    try:
        for plan in plans:
            dst = ctx.root / plan.rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            if dst.exists() and dst.read_bytes() == plan.data:
                continue
            atomic_write(dst, plan.data)
            written.append(plan.rel)
        return written
    except Exception:
        rollback(ctx, written)
        raise


# ---------------------------------------------------------------------------
# 원격 대조
# ---------------------------------------------------------------------------
def ls_tree(repo: Path, ref: str) -> dict[str, str]:
    r = git(repo, "-c", "core.quotepath=false", "ls-tree", "-r", "-z", ref,
            "--", "audit_archive", check=False)
    out = {}
    for entry in r.stdout.split("\0"):
        if not entry:
            continue
        meta, _, path = entry.partition("\t")
        parts = meta.split()
        if len(parts) == 3:
            out[path] = parts[2]
    return out


def verify_remote(ctx: Ctx, run_id: str, sample_count: int = 3) -> dict:
    """푸시 후 원격 트리·raw 표본을 로컬과 대조한다."""
    git_retry(ctx.repo, "fetch", "origin", "--prune", attempts=3, base=1.0)
    temp_exists = git(ctx.repo, "show-ref", "--verify", "--quiet", TEMP_REF, check=False).returncode == 0
    ref = TEMP_REF if temp_exists else "main"
    local = ls_tree(ctx.repo, ref)
    remote = ls_tree(ctx.repo, "origin/main")
    head = git(ctx.repo, "rev-parse", ref).stdout.strip()
    remote_head = git(ctx.repo, "rev-parse", "origin/main").stdout.strip()

    missing = sorted(set(local) - set(remote))
    extra = sorted(set(remote) - set(local))
    differ = sorted(p for p in set(local) & set(remote) if local[p] != remote[p])

    samples = []
    candidates = [p for p in sorted(local) if "manifest" in p or "integrity" in p
                  or "secret_scan" in p or p.endswith("registry.json")]
    for path in candidates[:sample_count]:
        try:
            local_sha = sha256_file(ctx.repo / path)
            url = (f"https://raw.githubusercontent.com/{REPO_SLUG}/main/"
                   + urllib.parse.quote(path, safe="/"))
            req = urllib.request.Request(url, headers={"User-Agent": "audit-sync/1.0",
                                                       "Cache-Control": "no-cache"})
            with urllib.request.urlopen(req, timeout=15) as resp:
                body = resp.read()
            samples.append({"path": path, "local_sha256": local_sha,
                            "remote_sha256": sha256_bytes(body),
                            "match": sha256_bytes(body) == local_sha})
        except Exception as e:
            msg = f"{type(e).__name__}: {e}".replace(str(ctx.repo), "<REPO>")
            samples.append({"path": path, "error": msg})
    # git 트리 대조가 본체다. raw 표본은 GitHub CDN 지연(최대 수분)이 있어
    # 트리가 일치하면 불일치 표본은 'CDN 지연'으로 기록만 한다.
    tree_ok = not missing and not extra and not differ and head == remote_head
    raw_stale = [s2["path"] for s2 in samples if s2.get("match") is False and tree_ok]
    ok = tree_ok
    return {
        "run_id": run_id,
        "verified_at": iso(),
        "local_head": head,
        "remote_head": remote_head,
        "remote_equal_local_head": head == remote_head,
        "tree_files": {"local": len(local), "remote": len(remote)},
        "missing_on_remote": missing[:20],
        "unexpected_on_remote": extra[:20],
        "hash_mismatch": differ[:20],
        "raw_samples": samples,
        "verdict": ("PASS — 원격 게시 파일이 로컬과 일치" if ok
                    else "FAIL — 원격 대조 불일치"),
        "note": "raw 표본 불일치는 GitHub CDN 지연일 수 있다 — git 트리 대조가 기준이다" if raw_stale else None,
        "raw_stale_cdn": raw_stale,
    }


def push_with_rebuild(ctx: Ctx, msg: str, attempts: int = 5) -> str | None:
    """origin/main 위에 커밋을 만들어 푸시한다. 경합으로 밀리면 새 base 로 다시 만든다.

    반환값: 푸시한 커밋 SHA (모두 실패하면 None)
    """
    for attempt in range(attempts):
        git_retry(ctx.repo, "fetch", "origin", "--prune", attempts=3, base=1.0)
        commit = commit_isolated(ctx.repo, "audit_archive", msg, base="origin/main")
        if not commit:
            return "clean"
        git(ctx.repo, "update-ref", "-m", "audit_archive sync", TEMP_REF, commit)
        r = git(ctx.repo, "push", "-q", "origin", f"{TEMP_REF}:main", check=False)
        if r.returncode == 0:
            return commit
        ctx.log(f"push 실패({attempt+1}/{attempts}): {(r.stderr or '').strip()[:160]}")
        time.sleep((2 ** attempt) + random.uniform(0, 0.4))
    return None


# ---------------------------------------------------------------------------
# --verify-run
# ---------------------------------------------------------------------------
def verify_run(ctx: Ctx) -> int:
    manifest_path = ctx.root / "manifest.json"
    integrity_path = ctx.root / "audit" / "integrity_summary.json"
    scan_path = ctx.root / "audit" / "secret_scan_report.json"
    remote_path = ctx.root / "audit" / "remote_verify.json"
    problems: list[str] = []
    manifest = load_json(manifest_path)
    integrity = load_json(integrity_path)
    scan = load_json(scan_path)
    remote = load_json(remote_path) or {}
    if not manifest or not integrity or not scan:
        print("장부 누락: manifest/integrity/secret_scan 중 없는 파일이 있다")
        return 7
    manifest_run = manifest.get("run_id") or (manifest.get("sync") or {}).get("run_id")
    ids = {"manifest": manifest_run,
           "integrity": (integrity or {}).get("run_id"), "scan": (scan or {}).get("run_id"),
           "remote": (remote or {}).get("run_id")}
    if len(set(v for v in ids.values() if v)) > 1:
        problems.append(f"run_id 불일치: {ids}")
    manifest_sha = sha256_file(manifest_path)
    if integrity.get("manifest_sha256") != manifest_sha:
        problems.append("integrity_summary.manifest_sha256 != 실제 manifest 해시")
    if scan.get("manifest_sha256") != manifest_sha:
        problems.append("secret_scan_report.manifest_sha256 != 실제 manifest 해시")
    if scan.get("findings_total"):
        problems.append(f"비밀정보 발견 {scan.get('findings_total')}건")
    for entry in manifest.get("files", []):
        p = ctx.repo / entry["path"]
        if not p.exists():
            problems.append(f"게시 파일 누락: {entry['path']}")
            continue
        if p.stat().st_size != entry.get("bytes"):
            problems.append(f"크기 불일치: {entry['path']}")
        elif sha256_file(p) != entry.get("sha256"):
            problems.append(f"해시 불일치: {entry['path']}")
    print(json.dumps({"run_id": ids.get("manifest"), "files": len(manifest.get("files", [])),
                      "manifest_sha256": manifest_sha, "problems": problems[:20],
                      "verdict": "PASS" if not problems else "FAIL"}, ensure_ascii=False, indent=1))
    return 0 if not problems else 7


# ---------------------------------------------------------------------------
# 메인
# ---------------------------------------------------------------------------
def scan_all(ctx: Ctx, plans: list[Plan]) -> tuple[list[dict], dict]:
    """이번 회차 게시 예정 내용 + 기존 트리(캐시) 전체를 스캔한다."""
    findings: list[dict] = []
    stats = {"scanned": 0, "bytes": 0, "cache_hits": 0, "planned": 0}
    cache = ctx.state.setdefault("scan_cache", {})
    for plan in plans:
        stats["planned"] += 1
        stats["scanned"] += 1
        stats["bytes"] += len(plan.data)
        findings.extend(scan_bytes(plan.data, f"audit_archive/{plan.rel}", ctx.pii))

    planned = {f"audit_archive/{p.rel}" for p in plans}
    planned.add("audit_archive/audit/remote_verify.json")  # 매 회차 재생성(이전 회차 오류문이 스캔을 걸지 않게)
    for fp in sorted(ctx.root.rglob("*")):
        if not fp.is_file():
            continue
        if any(part in SKIP_PARTS for part in fp.parts):
            continue
        rel = f"audit_archive/{fp.relative_to(ctx.root).as_posix()}"
        if rel in planned:
            continue
        if fp.suffix.lower() not in TEXT_EXT:
            continue
        st = fp.stat()
        hit = cache.get(rel)
        if (not ctx.full_scan and hit and hit.get("size") == st.st_size
                and hit.get("mtime") == int(st.st_mtime)):
            stats["cache_hits"] += 1
            continue
        data = fp.read_bytes()
        stats["scanned"] += 1
        stats["bytes"] += len(data)
        findings.extend(scan_bytes(data, rel, ctx.pii))
        cache[rel] = {"size": st.st_size, "mtime": int(st.st_mtime)}
    return findings, stats


def prune_cache(ctx: Ctx) -> None:
    keep = {f"audit_archive/{p}" for p in (ctx.repo / "audit_archive").rglob("*")}
    cache = ctx.state.get("scan_cache") or {}
    for k in [k for k in cache if k not in keep]:
        cache.pop(k, None)


def find_stale(ctx: Ctx, plans: list[Plan], expected_by_source: dict[str, str],
               manifest: dict) -> list[str]:
    """평탄화 시절 경로·원본이 사라진 게시 파일을 찾는다."""
    stale: list[str] = []
    expected_paths = {f"audit_archive/{p.rel}" for p in plans}
    for entry in manifest.get("files", []):
        path = entry.get("path") or ""
        sp = entry.get("source_path") or ""
        if path in expected_paths:
            continue
        if any(path.startswith(pre) for pre in LEGACY_COLLISION_PREFIXES):
            # 구 평탄화 경로: 같은 원본이 이제 다른 경로로 게시된다
            stale.append(path)
            continue
        if not sp or sp.startswith("("):
            continue
        if sp in expected_by_source:
            # 수동 큐레이션된 동결 사본은 남긴다(경로가 달라도 삭제하지 않음)
            continue
        if ":" not in sp and not (ctx.ws / sp).exists():
            stale.append(path)
    return sorted(set(stale))


def run(args) -> int:
    ctx = make_ctx(args)
    with Lock(ctx.state_dir / "sync.lock"):
        return _run_locked(ctx)


def _run_locked(ctx: Ctx) -> int:
    run_id = new_run_id()
    ctx.state["current_run_id"] = run_id
    os.environ.setdefault("GIT_TERMINAL_PROMPT", "0")
    t0 = time.time()

    # 0) git 준비 — 전용 클론에서만 동작한다
    head = git(ctx.repo, "rev-parse", "--abbrev-ref", "HEAD").stdout.strip()
    if head != "main":
        raise SyncError(2, f"전용 클론의 브랜치가 main 이 아니다: {head}")
    # 전용 클론이며 커밋은 origin/main 위 임시 인덱스로 만들므로,
    # 작업 트리에 이전 회차의 미커밋 반영분이 있어도 안전하다(그대로 이번 회차에 포함된다).
    if not ctx.dry_run:
        git_retry(ctx.repo, "fetch", "origin", "--prune", attempts=3)

    ctx.check_budget("collect")
    _t = time.time()
    plans, excluded, expected_by_source = collect_files(ctx)
    ctx.log(f"collect_files: {len(plans)} files in {time.time()-_t:.1f}s")

    # 운영·데이터 메타데이터 생성
    gen = [
        Plan("operations/scheduled_actions.json", scheduled_actions_meta(ctx), "operations",
             "예약 작업 목록·마지막 실행(meta 실측)", True, "scheduled-actions/*/meta.json", "generated"),
        Plan("operations/resources.json", resources_meta(ctx), "operations",
             "CPU·메모리·디스크 사용량", False, "(시스템 실측)", "generated"),
    ]
    dm = data_manifest_meta(ctx)
    if dm:
        gen.append(Plan("data_manifest/collection_stats.json", dm, "data_manifest",
                        "3시장 원본 DB 행 수·기간·마지막 봉", False, "(DB 메타 실측)", "generated"))
    plans.extend(gen)

    if not ctx.skip_db:
        ctx.check_budget("db snapshots")
        snaps, ex_s = collect_db_snapshots(ctx)
        plans.extend(snaps)
        excluded.extend(ex_s)
        ctx.check_budget("db deltas")
        deltas, ex_d = collect_db_deltas(ctx)
        plans.extend(deltas)
        excluded.extend(ex_d)

    # 같은 경로 중복 방지(뒤 규칙 우선)
    uniq: dict[str, Plan] = {}
    for p in plans:
        uniq[p.rel] = p
    plans = list(uniq.values())

    # 회차 총량 상한 — 초과분은 큰 것부터 다음 회차로 미룬다(작은 원장은 항상 간다)
    total = sum(len(p.data) for p in plans)
    limit = int(ctx.max_total_mb * 1024 * 1024)
    if total > limit:
        ctx.log(f"회차 총량 {human(total)} > 상한 {ctx.max_total_mb:.0f}MiB — 큰 원장부터 이번 회차에서 뺀다")
        deferred = []
        keep_total = total
        for p in sorted(plans, key=lambda x: -len(x.data)):
            if keep_total <= limit:
                break
            if p.kind == "db_delta":
                keep_total -= len(p.data)
                deferred.append((p.rel, human(len(p.data))))
        if deferred:
            for rel, size in deferred:
                dropped = uniq.pop(rel, None)
                if dropped:
                    ctx.state["db"].setdefault("_deferred", {}).setdefault(rel, iso())
            plans = list(uniq.values())
            ctx.log(f"  미룬 원장 {len(deferred)}건: " + ", ".join(f"{r}({sz})" for r, sz in deferred[:8]) +
                    (f" 외 {len(deferred)-8}건" if len(deferred) > 8 else ""))
            ctx.log(f"  이번 회차 총량: {human(keep_total)}")

    # 변경 판정
    changed: list[Plan] = []
    for p in plans:
        dst = ctx.root / p.rel
        if not dst.exists() or dst.read_bytes() != p.data:
            changed.append(p)
    ctx.log(f"run_id={run_id} planned={len(plans)} changed={len(changed)} excluded={len(excluded)}")

    ctx.check_budget("scan")
    _t = time.time()
    findings, scan_stats = scan_all(ctx, changed)
    ctx.log(f"scan_all: {time.time()-_t:.1f}s")
    redactions: Counter = Counter()
    for p in changed:
        for k, v in p.sanitized.items():
            redactions[k] += v
    ctx.log(f"secret scan: files={scan_stats['scanned']} bytes={human(scan_stats['bytes'])} "
            f"cache_hits={scan_stats['cache_hits']} findings={len(findings)}")
    for f in findings[:10]:
        ctx.log("  !", f)
    if findings:
        ctx.log("비밀정보/개인정보가 걸려 커밋을 중단한다. 원본을 정리하거나 개인정보 설정에 값을 추가할 것.")
        return 3

    manifest_path = ctx.root / "manifest.json"
    previous_manifest = load_json(manifest_path, {}) or {}
    stale = [] if ctx.keep_stale else find_stale(ctx, plans, expected_by_source, previous_manifest)

    if ctx.dry_run:
        ctx.log("-- dry-run: 게시 예정 변경 %d건" % len(changed))
        for p in changed[:40]:
            ctx.log(f"  + {p.rel} ({human(len(p.data))}, {p.kind}) <- {p.source_path}")
        if len(changed) > 40:
            ctx.log(f"  ... 외 {len(changed)-40}건")
        for s in stale[:20]:
            ctx.log(f"  - {s} (구 경로/원본 소멸)")
        for e in excluded[:10]:
            ctx.log(f"  x {e['path']}: {e['reason']}")
        ctx.log(f"개인정보 치환: {dict(redactions) or '없음'}")
        ctx.log("dry-run: 파일 변경·커밋 없음")
        return 0

    # 스테이징 → 반영 (작업 트리에 바로 쓴다; 커밋은 origin/main 위에서 임시 인덱스로 만든다)
    deleted: list[str] = []
    written = commit_stage(ctx, changed)
    try:
        for rel in stale:
            p = ctx.repo / rel
            if p.exists():
                p.unlink()
                deleted.append(rel)
        ctx.check_budget("ledgers")
        extra = {"event": ctx.event, "changed": len(changed), "deleted": len(deleted),
                 "redactions": dict(redactions), "budget_s": ctx.budget_s,
                 "elapsed_s": round(time.time() - t0, 1)}
        manifest, manifest_bytes, integrity_bytes, scan_bytes_ = write_ledgers(
            ctx, run_id, plans, findings, scan_stats, excluded, stale, extra)
        atomic_write(manifest_path, manifest_bytes)
        atomic_write(ctx.root / "audit" / "integrity_summary.json", integrity_bytes)
        atomic_write(ctx.root / "audit" / "secret_scan_report.json", scan_bytes_)

        ctx.check_budget("commit")
        msg = ctx.message or (f"audit_archive: sync {now_kst():%Y-%m-%d %H:%M} KST "
                               f"[{ctx.event}] run {run_id} (+{len(changed)} ~{len(deleted)} files)")
        commit = commit_isolated(ctx.repo, "audit_archive", msg,
                                 base="HEAD" if ctx.no_push else "origin/main")
        if commit and not ctx.no_push:
            # main 을 움직이지 않고 임시 ref 로 커밋을 보관한다(경합에도 안전)
            git(ctx.repo, "update-ref", "-m", "audit_archive sync", TEMP_REF, commit)
        ctx.log("commit:", commit[:12] if commit else "변경 없음")
    except Exception:
        rollback(ctx, written, deleted)
        raise

    save_state(ctx)
    if ctx.no_push or not commit:
        ctx.log("--no-push 또는 변경 없음: 푸시 생략")
        return 0

    if time.time() > ctx.deadline + 60:
        ctx.log("시간 예산 초과로 푸시를 생략한다(커밋은 로컬에 보관)")
        return 5
    pushed = push_with_rebuild(ctx, msg)
    if not pushed:
        ctx.log("푸시 실패 — 커밋은 로컬에 남아 있다")
        return 4

    verdict = {"run_id": run_id, "verdict": "SKIPPED — 시간 예산 초과로 대조 생략"}
    if time.time() < ctx.deadline + 30:
        try:
            verdict = verify_remote(ctx, run_id)
            atomic_write(ctx.root / "audit" / "remote_verify.json", jdump(verdict))
            vmsg = f"audit_archive: remote verify {run_id} ({'PASS' if verdict['verdict'].startswith('PASS') else 'FAIL'})"
            commit2 = push_with_rebuild(ctx, vmsg, attempts=3)
        except Exception as e:
            ctx.log(f"원격 대조 실패: {e}")
            verdict = {"run_id": run_id, "verdict": f"ERROR — {e}"}

    ctx.state["last_run"] = {"run_id": run_id, "at": iso(), "event": ctx.event,
                             "changed": len(changed), "deleted": len(deleted),
                             "verdict": verdict.get("verdict")}
    save_state(ctx)
    prune_cache(ctx)
    ctx.log("원격 대조:", verdict.get("verdict"))
    print(json.dumps({"run_id": run_id, "commit": commit, "changed": len(changed),
                      "deleted": len(deleted), "elapsed_s": round(time.time() - t0, 1),
                      "remote": verdict.get("verdict")}, ensure_ascii=False))
    return 0 if str(verdict.get("verdict", "")).startswith(("PASS", "SKIPPED")) else 6


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description="감사 아카이브 증분 동기화(AI 호출 0원)")
    ap.add_argument("--workspace", default=os.environ.get("AUDIT_WORKSPACE", "/workspace"))
    ap.add_argument("--repo", default=os.environ.get("AUDIT_REPO", "/workspace/audit_sync/md_clone"))
    ap.add_argument("--pii-config", default=None, help="개인정보 설정 경로(기본 <workspace>/.audit_pii.local.json)")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--no-push", action="store_true")
    ap.add_argument("--message", default=None)
    ap.add_argument("--event", default="daily",
                    choices=["daily", "research-complete", "promotion", "rejection", "manual", "backfill"])
    ap.add_argument("--budget", type=float, default=DEFAULT_BUDGET_S, help="시간 예산(초)")
    ap.add_argument("--max-file-mb", type=float, default=DEFAULT_MAX_FILE_MB)
    ap.add_argument("--max-total-mb", type=float, default=DEFAULT_MAX_TOTAL_MB)
    ap.add_argument("--full-scan", action="store_true", help="스캔 캐시 무시")
    ap.add_argument("--keep-stale", action="store_true", help="구 경로 파일을 지우지 않는다")
    ap.add_argument("--skip-db", action="store_true")
    ap.add_argument("--verify-run", action="store_true", help="세 장부(run_id·해시) 정합만 재검증")
    ap.add_argument("--verbose", action="store_true")
    return ap


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.verify_run:
            return verify_run(make_ctx(args))
        return run(args)
    except SyncError as e:
        print(f"[sync] {e}")
        return e.code
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    sys.exit(main())
