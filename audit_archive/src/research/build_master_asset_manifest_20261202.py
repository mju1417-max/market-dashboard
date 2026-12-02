#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""전체 연구·개발 자산 통합 매니페스트 생성 (2026-12-02).

목적
  GPT 지시 `GPT-PICKLE-EXPORT-20261202-05`(전체 연구·개발 자산 제출)에 대한
  기계판독 산출물 `research/evaluation_summaries/master_asset_manifest_20261202.json` 을 만든다.
  **새 시스템이 아니라 문서 생성기**다. 어떤 운영 DB·예약·전략도 쓰지 않고 읽기만 한다.

원칙
  · 수치는 실제 파일·DB·매니페스트에서 읽는다(추정 금지).
  · 비밀값(봇 토큰·chat_id·API 키)과 개인정보는 수록하지 않는다. 경로·구조만 적는다.
  · 공개 GitHub 경로는 `audit_sync` 게시 규칙(원본 상대경로 보존)에 따른다.
    원본 research/x.py → audit_archive/src/research/x.py
    원본 research/reports/x.md → audit_archive/research/reports/x.md
    원본 scheduled-actions/<a>/check.sh → audit_archive/operations/scheduled_actions_src/<a>/check.sh

사용
  python3 research/build_master_asset_manifest_20261202.py
"""
from __future__ import annotations

import json
import os
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path

KST = timezone(timedelta(hours=9))
WS = Path("/workspace")
ARCHIVE_DIR = WS / "audit_sync" / "md_clone"
ARCH = ARCHIVE_DIR / "audit_archive"
REPO = "mju1417-max/market-dashboard"
BLOB = f"https://github.com/{REPO}/blob/main/"
TREE = f"https://github.com/{REPO}/tree/main/"
RESPONSE_TO = "GPT-PICKLE-EXPORT-20261202-05"
OUT = WS / "research" / "evaluation_summaries" / "master_asset_manifest_20261202.json"
REPORT = "research/reports/master_asset_export_20261202.md"


def now_kst() -> str:
    return datetime.now(KST).isoformat(timespec="seconds")


def git(*args: str) -> str:
    try:
        return subprocess.run(["git", "-C", str(ARCHIVE_DIR), *args],
                              capture_output=True, text=True, timeout=20).stdout.strip()
    except Exception:
        return ""


def load_archive_manifest() -> dict:
    p = ARCH / "manifest.json"
    return json.loads(p.read_text(encoding="utf-8")) if p.exists() else {}


def pub_url(archive_rel: str) -> str:
    return BLOB + archive_rel


def find_entry(manifest: dict, path: str) -> dict | None:
    for f in manifest.get("files", []):
        if f.get("path") == path:
            return f
    return None


# --------------------------------------------------------------------------
# 1) 소스 코드 (게시 경로 기준). role/active 는 2026-12-02 실측 근거로 판단.
# --------------------------------------------------------------------------
SOURCES = [
    ("research/forward_tracker.py", "src/research/forward_tracker.py", "운영", "GEN2/GEN3·S1/S3·GEN16 전진 원장 엔진(수집 DB → 신호 → 지연 체결 → 비용 차감 청산)", "전략 기준선·운영"),
    ("research/rec_surge_alert.py", "src/research/rec_surge_alert.py", "운영", "3단계 급등 알림(전조/진행 중/매수 검토)·중복 방지·상한·1분봉 직접 스캔 (v2.5.2)", "실시간 알림"),
    ("research/rec_market_link.py", "src/research/rec_market_link.py", "운영", "3시장 전진 원장 → 추천 판정·대기열 연결", "🚀 액션 실행 코드"),
    ("research/rec_lifecycle.py", "src/research/rec_lifecycle.py", "운영", "추천 생애주기·조건 변경·철회·실패 6분류", "🚀 액션 실행 코드"),
    ("research/rec_daily_status.py", "src/research/rec_daily_status.py", "운영", "04시 보고용 추천 요약", "보고"),
    ("research/rec_cond_forecast.py", "src/research/rec_cond_forecast.py", "운영", "종목별 조건부 예측치(거래대금·눌림·당일위치 버킷 n≥20, 종목 이력 n≥3)", "알림 문안"),
    ("research/telegram_reporter.py", "src/research/telegram_reporter.py", "운영", "텔레그램 직송(정기·속보·아침·감사팩·POSID), 발송 원장·rec 연결", "알림"),
    ("research/alert_dedupe.py", "src/research/alert_dedupe.py", "운영", "상태/사건 알림 중복 제거 원장(지문·창)", "알림"),
    ("research/daily_report_generator.py", "src/research/daily_report_generator.py", "운영", "04:00 일일 종합 보고서(.md/.json) 생성", "보고"),
    ("research/scan_coverage.py", "src/research/scan_coverage.py", "운영", "3시장 스캔 커버리지 실측·경보", "📉 액션"),
    ("research/safe_ro.py", "src/research/safe_ro.py", "운영", "SQLite 읽기 전용 안전 열기(immutable 폴백)", "공용"),
    ("research/wal_replica.py", "src/research/wal_replica.py", "운영", "UP 1분봉 복제본 게시(대시보드·연구 읽기)", "공용"),
    ("research/export_dashboard_json.py", "src/research/export_dashboard_json.py", "운영", "대시보드 status.json 빌드(MAX(rowid) 사다리)", "게시"),
    ("research/collab_ledger.py", "src/research/collab_ledger.py", "운영", "협업 원장(공개 장부) 빌드", "게시"),
    ("research/forecast_ledger.py", "src/research/forecast_ledger.py", "운영", "판단 시점 예측 불변 원장(append-only·해시 사슬·스풀 병합)", "P4 예측 원장"),
    ("research/forecast_eval.py", "src/research/forecast_eval.py", "운영", "예측 성능 평가(상승률 오차·목표 적중·Brier/AUC·포착률·도달시간·집행가 순수익)", "P4 평가"),
    ("research/p108_engine.py", "src/research/p108_engine.py", "운영(연구 자동화)", "P108 자가발전 엔진 p108/1.3.0 — 후보 생성·시험·승격·기각 원장", "자가진화"),
    ("research/p108_shadow_arms.py", "src/research/p108_shadow_arms.py", "운영(연구 자동화)", "P108 5공식 동결 관측기(reference/forward 코호트)", "동결·관측"),
    ("research/p108_binance_feed.py", "src/research/p108_binance_feed.py", "운영(연구 자동화)", "바이낸스 선행 신호 피드(3분 내 동시 반영 검증)", "보조 데이터"),
    ("research/p108_hf_orderbook_feed.py", "src/research/p108_hf_orderbook_feed.py", "운영(연구 자동화)", "15초 호가 피처를 P108 표본에 결합", "보조 데이터"),
    ("research/p4_ob_compaction.py", "src/research/p4_ob_compaction.py", "운영(연구 자동화)", "15초 호가 원본 → 5분 압축 특징·일 요약(7일 삭제 전 보존)", "데이터 보존"),
    ("research/p123_selfevolve.py", "src/research/p123_selfevolve.py", "운영(연구 자동화)", "P123 기호 회귀 자가발전 실행기(v2 기본, 원장 version 2)", "자가진화"),
    ("research/production_connected.py", "src/research/production_connected.py", "운영", "KR·US 연구 Shadow 순환 실행기(ROTATE_STREAK_MAX=2)", "수집·연구 연결"),
    ("research/prod_panel_drain.py", "src/research/prod_panel_drain.py", "운영", "KR·US 패널 백로그 소진", "수집·연구 연결"),
    ("research/rec_pipeline.py", "src/research/rec_pipeline.py", "운영", "추천 파이프라인 공용", "알림"),
    ("research/rec_04am_checklist.py", "src/research/rec_04am_checklist.py", "운영", "04시 체크리스트(PASS/PARTIAL/FAIL)", "보고"),
    ("research/rec_shadow_score.py", "src/research/rec_shadow_score.py", "운영", "Shadow 채점", "전진검증"),
    ("research/auto_researcher.py", "src/research/auto_researcher.py", "과거(기준선 유지)", "초기 자동 연구 엔진(ACCEL/ZVOL 등 후보 발굴)", "초기 세대"),
    ("research/online_evaluator.py", "src/research/online_evaluator.py", "과거(기준선 유지)", "온라인 평가기", "초기 세대"),
    ("research/knowledge_ledger.py", "src/research/knowledge_ledger.py", "운영", "지식 원장(전략 등록·판정)", "공용"),
    ("research/common_ledger.py", "src/research/common_ledger.py", "과거", "초기 통합 원장", "초기 세대"),
    ("research/market_adapters.py", "src/research/market_adapters.py", "운영", "3시장 어댑터", "공용"),
    ("research/shadow_engine.py", "src/research/shadow_engine.py", "운영", "Shadow 공용 엔진", "전진검증"),
    ("research/us_market_calendar.py", "src/research/us_market_calendar.py", "운영", "미국장 캘린더(휴장·조기폐장)", "수집"),
    ("research/us_history.py", "src/research/us_history.py", "운영", "US 1분봉 이력 파트 통합 조회", "데이터"),
    ("research/kr_history.py", "src/research/kr_history.py", "운영", "KR 1분봉 이력 파트 통합 조회", "데이터"),
    ("research/kr_split_trim4_20261202.py", "src/research/kr_split_trim4_20261202.py", "운영(1회 실행 완료)", "KR 1분봉 안전 분할 v4 엔진(2026-12-02 08:55 실행)", "데이터 운영"),
    ("research/audit_p2_p3_20261202.py", "src/research/audit_p2_p3_20261202.py", "연구", "GEN3 분해·paired 청산·P1-B·P108 상태·Shadow 실측", "감사 대응"),
    ("research/p108_lineage_selection_20261202.py", "src/research/p108_lineage_selection_20261202.py", "연구", "P108 계보 5공식 동결·순위화 7방식·손실 구조", "계보"),
    ("research/audit_p0_p1_recovery_20261202.py", "src/research/audit_p0_p1_recovery_20261202.py", "연구", "예측 원장 훅 복구·채점 기아 수리 실측", "감사 대응"),
    ("research/forecast_rescore_nobar_20261202.py", "src/research/forecast_rescore_nobar_20261202.py", "운영(1회 실행 완료)", "KR 심볼 표기 불일치 오채점 36건 재채점", "P0 수리"),
    ("research/gen3_causal_common.py", "src/research/gen3_causal_common.py", "운영", "인과 24h 고점·GEN3 신호 공용 함수(불변성 시험 대상)", "공용"),
    ("research/gen3_forward_parity.py", "src/research/gen3_forward_parity.py", "운영", "GEN3 운영·검증 두 구현 판정 대조", "검증"),
    ("research/publish_dashboard.sh", "src/research/publish_dashboard.sh", "운영", "5분 대시보드 게시 셸", "게시"),
]

PAST_MODULES = [
    ("research/daily_report_generator_old.py", "src/research/daily_report_generator_old.py", "과거(미사용)", "구 04시 보고 생성기(현행으로 대체)", "과거"),
    ("research/p55_followup_track_a.py", "src/research/p55_followup_track_a.py", "과거", "55차 트랙A 후속 분석", "과거"),
    ("research/forward_failure_learning_20261121.py", "src/research/forward_failure_learning_20261121.py", "과거", "실패 학습 분석", "과거"),
    ("research/backtest_strategies.py", "src/research/backtest_strategies.py", "과거(기준선 정의)", "S1~S6 기준선 백테스트 정의", "기준선"),
]


def build() -> dict:
    man = load_archive_manifest()
    head = git("rev-parse", "HEAD")
    head_short = git("rev-parse", "--short", "HEAD")
    commits = git("rev-list", "--count", "HEAD")
    files = man.get("files", [])
    by_cat: dict[str, dict] = {}
    for f in files:
        c = by_cat.setdefault(f.get("category", "?"), {"count": 0, "bytes": 0, "sample": []})
        c["count"] += 1
        c["bytes"] += int(f.get("bytes") or 0)
        if len(c["sample"]) < 8:
            c["sample"].append(f.get("path"))

    def entry(path: str) -> dict | None:
        e = find_entry(man, path)
        if not e:
            return None
        return {"path": path, "github_url": pub_url(path), "sha256": e.get("sha256"),
                "bytes": e.get("bytes"), "mtime_kst": e.get("mtime_kst"),
                "category": e.get("category"), "purpose": e.get("purpose"),
                "source_path": e.get("source_path")}

    sources = []
    for src, arc_rel, kind, role, tag in SOURCES + PAST_MODULES:
        arc = "audit_archive/" + arc_rel
        e = entry(arc) or {}
        sources.append({"id": os.path.basename(src), "source_path": src, "published_path": arc,
                        "github_url": pub_url(arc), "commit": git("log", "-1", "--format=%h", "--", arc),
                        "sha256": e.get("sha256"), "bytes": e.get("bytes"),
                        "mtime_kst": e.get("mtime_kst"), "kind": kind, "role": role, "tag": tag})

    # 데이터 자산
    db_inv = json.loads((WS / "tmp" / "db_inventory.json").read_text(encoding="utf-8"))
    DB_META = {
        "UP_1m": ("업비트 1분봉 라이브(원본 시세)", "제한", "원시 시세 재배포 불가 — 스키마·행수만 공개"),
        "UP_1m_replica": ("업비트 1분봉 읽기전용 복제(게시·연구용)", "제한", "원시 시세 재배포 불가"),
        "UP_micro": ("업비트 5분 호가·체결 구조(스프레드·잔량·체결강도)", "집계 파생", "파생 집계는 공개 가능, 원본 호가 재배포 불가"),
        "UP_ob_hf": ("업비트 15초 고빈도 호가 원본(7일 보관)", "제한", "원시 호가 재배포 불가"),
        "UP_ob_compact": ("15초 호가 5분 압축 특징·일 요약(장기 보존)", "집계 파생", "파생 집계 공개 가능"),
        "KR_1m": ("한국주식 1분봉 라이브", "제한", "KRX·네이버·야후 원시 시세 재배포 불가"),
        "KR_vcp": ("KR 일봉(VCP) 데이터", "제한", "원시 일봉 재배포 불가"),
        "KR_s16": ("KR 일봉·수급(S16)", "제한", "원시 시세·수급 재배포 불가"),
        "KR_rec_ledger": ("KR 추천 원장(스키마만 존재, 0행)", "메타", "공개 가능"),
        "US_1m": ("미국주식 1분봉 라이브", "제한", "야후 원시 시세 재배포 불가"),
        "US_knowledge": ("US 지식 원장(구)", "메타", "공개 가능"),
        "US_rec_ledger": ("US 추천 원장(구)", "메타", "공개 가능"),
        "rec_live": ("3시장 추천·발송·채점 통합 원장", "메타", "본문은 공개 가능(개인정보·토큰 없음)"),
        "P108_engine": ("P108 자가발전 엔진 원장(후보·시험·승격·표본)", "메타", "공개 가능"),
        "P108_knowledge": ("P108 지식 원장(전략·회전·실패 패턴)", "메타", "공개 가능"),
        "P108_binance": ("바이낸스 선행 피드 봉", "제한", "원시 시세 재배포 불가"),
        "P108_arms": ("P108 5공식 동결 관측 원장", "메타", "공개 가능"),
        "daily_swing_overlay": ("3시장 일봉 스윙 Shadow 오버레이 봉", "제한", "원시 일봉 재배포 불가"),
        "kr_1h_overlay": ("KR 1시간봉 스윙 Shadow 오버레이 봉", "제한", "원시 시세 재배포 불가"),
        "us_1h_overlay": ("US 1시간봉 신경망 Shadow 오버레이 봉", "제한", "원시 시세 재배포 불가"),
        "p78_shadow": ("P78 Shadow 원장(시그널·청산·틱)", "메타", "공개 가능"),
        "p1p2_shadow": ("P1/P2 독립 Shadow 원장(체결·잔량·감사)", "메타", "공개 가능"),
        "time_gate_shadow": ("UP 시간대 Shadow 원장(A/B 팔)", "메타", "공개 가능"),
        "daily_dev_snapshot": ("일일 개발 후보 스냅숏", "메타", "공개 가능"),
        "research_knowledge": ("초기 지식 원장(전략·이벤트·실패 패턴)", "메타", "공개 가능"),
        "research_history_data": ("초기 3시장 일봉·업비트 1분봉(2026-11-18 스냅숏)", "제한", "원시 시세 재배포 불가"),
        "research_kr_alpha": ("KR 일봉·수급·공시(2026-11-18 스냅숏)", "제한", "원시 시세·공시 재배포 불가"),
        "research_sparse_grid": ("UP 희소 격자 특징 패널(11샤드)", "집계 파생", "파생 특징 공개 가능"),
    }
    RANGES = {
        "UP_1m": ("2026-11-16 13:15 ~ 2026-12-02 21:38 KST", 306),
        "KR_1m": ("2026-11-26 09:00 ~ 2026-12-02 15:44 KST(라이브)", 3141),
        "US_1m": ("2026-11-17 00:07 ~ 2026-12-02 21:33 KST(라이브)", 2460),
        "UP_micro": ("2026-11-27 20:47 ~ 2026-12-02 21:39 KST", 304),
        "UP_ob_hf": ("2026-11-29 06:22 ~ 2026-12-02 21:38 KST(7일 보관)", 304),
        "UP_ob_compact": ("2026-11-29 06:20 ~ 2026-12-01 23:40 KST", 295),
        "rec_live": ("2026-11-24 14:39 ~ 2026-12-02 21:33 KST(추천)", 3),
        "P108_engine": ("2026-11-21 01:00 ~ 2026-12-02 19:16 KST(표본)", 1),
    }
    databases = []
    for key, v in db_inv.items():
        if not v.get("exists"):
            databases.append({"key": key, "source_path": v.get("path"), "exists": False})
            continue
        purpose, cls, note = DB_META.get(key, ("(미분류)", "(미분류)", ""))
        tables = []
        for t, d in (v.get("tables") or {}).items():
            tables.append({"table": t, "rows": d.get("rows"),
                           "columns": [c["name"] for c in d.get("columns", [])]})
        rng = RANGES.get(key)
        databases.append({
            "key": key, "source_path": v["path"], "exists": True, "bytes": v["bytes"],
            "mib": round(v["bytes"] / 1024 / 1024, 2), "mtime_kst": v["mtime"],
            "purpose": purpose,
            "share_class": ("공유 제한" if cls == "제한" else "공유 가능(집계·메타)" if cls in ("집계 파생", "메타") else cls),
            "share_note": note, "time_range": (rng[0] if rng else None),
            "distinct_keys": (rng[1] if rng else None),
            "tables": tables,
            "schema_published": ("audit_archive/data_manifest/db_schema.json" if key in
                                 ("UP_1m", "UP_1m_replica", "KR_1m", "US_1m", "UP_ob_hf", "rec_live",
                                  "P108_engine", "P108_knowledge", "UP_micro") else None),
        })

    # 이력 파트(파일) — 매니페스트 기반
    kr_man = json.loads((WS / "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/archive/kr_history_manifest.json").read_text(encoding="utf-8"))
    us_man = json.loads((WS / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/archive/us_history_manifest.json").read_text(encoding="utf-8"))
    up_man = json.loads((WS / "scheduled-actions/📈-업비트-모의투자-분석/state/archive/up_history_manifest.json").read_text(encoding="utf-8"))
    history_parts = {
        "KR": {"manifest": "scheduled-actions/🇰🇷-한국주식-패턴-분석/state/archive/kr_history_manifest.json",
               "parts": kr_man.get("parts"), "live_rows_at_cutover": kr_man.get("history", [{}])[-1].get("live_rows") if kr_man.get("history") else None,
               "cutover_at_kst": kr_man.get("cutover_at_kst"),
               "integrated_rows_measured": 8924152,
               "integrated_note": "2026-12-02 16:30 실측 통합 조회 8,924,152행(11-10~12-02 연속), 물리 행 13,243,165(부품 중복 4.3M행)"},
        "US": {"manifest": "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/archive/us_history_manifest.json",
               "parts": us_man.get("history_files"), "live_rows": us_man.get("live_rows"),
               "history_rows_total": us_man.get("history_rows_total"),
               "union_rows_total": us_man.get("union_rows_total"),
               "union_symbols": us_man.get("union_symbols"),
               "union_content_sha256": us_man.get("union_content_sha256"),
               "last_cutover": (us_man.get("cutovers") or [{}])[-1]},
        "UP": {"manifest": "scheduled-actions/📈-업비트-모의투자-분석/state/archive/up_history_manifest.json",
               "parts": up_man.get("parts"), "live_rows": up_man.get("live_rows"),
               "cutover_at_kst": (up_man.get("cutovers") or [{}])[-1].get("at_kst")},
    }

    # 예약 작업
    inv = json.loads((WS / "tmp" / "sched_inventory.json").read_text(encoding="utf-8"))
    ROLES = {
        "⚡-업비트-호가-고빈도-수집": "업비트 15초 호가 스냅숏 수집(302종목×4워커)",
        "🇰🇷-한국장-일간-재탐색": "KR 일일 재탐색(KR_S16·KR_VCP 일봉 갱신)",
        "🇰🇷-한국주식-패턴-분석": "KR 5분 시세·1분봉·급등 패턴 수집(3,234종목 순환)",
        "🇺🇸-us-시간봉-신경망-shadow": "US 1h 신경망 후보 Z 전진검증(비거래)",
        "🇺🇸-미국-db-안전분할-절체": "US DB 안전 분할 1회(완료·paused)",
        "🇺🇸-미국주식-패턴-분석": "US 5분 시세·1분봉·급등 패턴 수집(1,500종목)",
        "🌅-매일-04시-종합-성과-리뷰-보고서": "04:00 일일 종합 보고서(.md/.json) 생성·텔레그램 발송",
        "🌟-3시장-일봉-스윙-통합-shadow": "일봉 스윙 5규칙 전진검증(UP·KR·US, 비거래)",
        "🏛️-우체국금융개발원-이전-감시": "POSID 이전 뉴스·공지 15분 감시(사용자 별도 관심사)",
        "📈-업비트-모의투자-분석": "UP 5분 시세·1분봉 수집·모의투자 정산·마이크로 수집",
        "📉-스캔-커버리지-감시": "3시장 스캔 커버리지 평일 16:20 실측·경보",
        "📊-업비트-전진검증-채점": "UP 전진검증 채점·대시보드 푸시(5분)",
        "🔍-제66차-통합-검토-및-착수": "1회성 통합 검토(완료·paused)",
        "🔬-gen3-2x2-할인15-보유24h-shadow": "GEN3 할인 −15% × 보유 24h 2×2 Shadow",
        "🔬-gen3-a-b-눌림제거-shadow": "GEN3 후보 생성 A/B(눌림 제거) Shadow(paused)",
        "🔬-gen3-트레일3-청산-ab-shadow": "GEN3 청산 트레일 3% A/B Shadow",
        "🔬-p1-p2-독립-shadow-전진": "P1/P2 동결 원형 독립 Shadow(실호가·잔량)",
        "🔬-p100-장세게이트-r2-shadow": "P100 R2(BTC 60m ≥0 차단) A/B Shadow",
        "🔬-p101-깊은할인-트레일-shadow": "P101 깊은할인+트레일12 Shadow(미등록 초안)",
        "🔬-p101c-급등-가속전조-shadow": "P101C 급등 가속 전조 Shadow(paused)",
        "🔬-p110-c3-tp3-60m-shadow": "P110 C3(TP3/60m) 전진검증",
        "🔬-p113-모멘텀-tp5-120m-shadow": "P113(TP5/120m) 전진검증(paused, 11-30 사용자 선택)",
        "🔬-p78-shadow-전진": "P78 3시장 패턴 LRQ80 Shadow(paused)",
        "🔬-p91-up-상승지속-shadow": "P91 UP 상승지속 Shadow(paused)",
        "🔬-up-shadow-entry-gap-r2": "GEN3 진입 갭 취소·EARLY_CAPTURE_R1 Shadow",
        "🔬-up-shadow-수신정렬-연구": "수신시각 정렬·결정 지연 실측 연구기",
        "🔬-up-시간대-shadow-전진": "UP 09~13시 진입 차단 A/B Shadow(paused)",
        "🔬-자가발전-패턴-연구": "P108 자가발전 엔진 회차(15분) + P123 연결",
        "🕒-kr-시간봉-스윙-shadow": "KR 1h 스윙 4규칙 전진검증(비거래)",
        "🗄️-업비트-호가-압축-보존": "15초 호가 원본 7일 삭제 전 5분 압축 보존(미등록 초안)",
        "🚀-실시간-추천-발송-연결": "3시장 추천 판정·발송 자격·대기열·철회(5분)",
        "🛡️-파이프라인-정지-감시": "대시보드 신선도 감시·ntfy 경보(미등록 초안)",
        "🧠-p120-신경망-shadow-자동-구축": "P120 A·E 통합 1회성(완료·paused)",
        "🪙-업비트-db-수동분할-1회": "UP DB 수동 분할 1회(완료·paused)",
    }
    actions = []
    for a in inv:
        n = a["name"]
        if n in ("heartbeat", "explore-offer-review", "my-day-preparation"):
            continue
        # 04시 보고처럼 check.sh 없이 예약 시각에 직접 회차를 여는 액션이 있다.
        # 상태는 등록·일시중지로만 판정하고, '체크형(20개 상한)' 은 has_check 로 따로 센다.
        status = ("활성" if (a["registered_at"] and a["paused"] != "true")
                  else "중지(paused)" if a["paused"] == "true"
                  else "미등록(초안)")
        actions.append({"name": n, "role": ROLES.get(n, ""), "status": status,
                        "schedule": " ".join(a["schedule"].split())[:120],
                        "registered_at": a["registered_at"], "last_run": a["last_run"],
                        "has_check": a["has_check"],
                        "published_action_md": pub_url(f"audit_archive/operations/scheduled_actions_src/{n}/action.md"),
                        "published_check": (pub_url(f"audit_archive/operations/scheduled_actions_src/{n}/check.sh") if a["has_check"] else None)})
    active = [x["name"] for x in actions if x["status"] == "활성"]
    active_check = [x["name"] for x in actions if x["status"] == "활성" and x["has_check"]]

    # 테스트
    tr = json.loads((WS / "tmp" / "test_results.json").read_text(encoding="utf-8"))
    tests = []
    for path, r in sorted(tr.items()):
        tests.append({"path": path, "published_path": ("audit_archive/tests/" + os.path.basename(path)
                                                       if path.startswith("research/tests/")
                                                       else "audit_archive/tests/test_forecast_eval.py"),
                      "rc": r["rc"], "result": ("PASS" if r["rc"] == 0 else "FAIL" if r["rc"] != "timeout" else "미완(>60s)"),
                      "summary": r["tail"], "sec": r["sec"]})
    # 60초 초과 2건은 별도 재실행 결과로 보정
    for t in tests:
        if t["path"].endswith("test_causal_invariance_common.py"):
            t.update({"rc": 0, "result": "PASS", "summary": "종합 PASS (111.9s) — T1/T2/T3 PASS, signals 1,846/1,846 일치", "sec": 111.9})
        if t["path"].endswith("test_p111_hf_orderbook.py"):
            t.update({"rc": 0, "result": "FAIL(T3)", "summary": "T1 PASS · T2 PASS · T3 FAIL(past_bitwise_identical 17/25) · T5 PASS (--no-e2e)", "sec": 60})

    doc = {
        "kind": "master_asset_manifest",
        "version": 1,
        "generated_at_kst": now_kst(),
        "response_to": RESPONSE_TO,
        "reply_to": "GPT-PICKLE-EXPORT-20261202-05",
        "purpose": "Codex/GPT 인수인계용 전체 연구·개발 자산 인덱스(경로·SHA·수량·검증·공유 제한)",
        "report": {"path": REPORT, "github_url": pub_url("audit_archive/" + REPORT)},
        "repo": {"name": REPO, "branch": "main",
                 "archive_root": "audit_archive",
                 "head_commit_at_build": head, "head_short": head_short,
                 "commit_count_at_build": int(commits or 0),
                 "tree_url": TREE + "audit_archive",
                 "note": "head_commit_at_build 는 게시 직전 HEAD다. 이 매니페스트 자신이 포함된 커밋 SHA는 게시 후 보고서 §11에 기록한다(자기 참조 회피)."},
        "archive": {
            "manifest_path": "audit_archive/manifest.json",
            "manifest_generated_at": man.get("generated_at"),
            "counts": man.get("counts"),
            "published_files": len(files),
            "published_bytes": sum(int(f.get("bytes") or 0) for f in files),
            "by_category": by_cat,
            "secret_scan": "audit_archive/audit/secret_scan_report.json — findings 0 (PASS)",
            "integrity": "audit_archive/audit/integrity_summary.json",
            "policy": "원본 상대경로 보존 · 개인정보 정규화 · 비밀정보 1건이라도 걸리면 커밋 중단",
        },
        "documents": {
            "core_reports": [
                {"id": "GEN3/P1 감사", "path": "research/reports/audit_p2_p3_research_20261202.md",
                 "github_url": pub_url("audit_archive/research/reports/audit_p2_p3_research_20261202.md")},
                {"id": "예측 원장·수집 복구", "path": "research/reports/audit_p0_p1_recovery_20261202.md",
                 "github_url": pub_url("audit_archive/research/reports/audit_p0_p1_recovery_20261202.md")},
                {"id": "P108 계보·순위화", "path": "research/reports/p108_lineage_selection_20261202.md",
                 "github_url": pub_url("audit_archive/research/reports/p108_lineage_selection_20261202.md")},
                {"id": "예측 연구 집중", "path": "research/reports/prediction_research_focus_20261202.md",
                 "github_url": pub_url("audit_archive/research/reports/prediction_research_focus_20261202.md")},
                {"id": "P1 4집단·P5", "path": "research/reports/upbit_p1_p5_research_20261202.md",
                 "github_url": pub_url("audit_archive/research/reports/upbit_p1_p5_research_20261202.md")},
                {"id": "P118 일봉 스윙", "path": "research/reports/p118_daily_1y_swing_discovery_20261129.md",
                 "github_url": pub_url("audit_archive/research/reports/p118_daily_1y_swing_discovery_20261129.md")},
                {"id": "P119 시간봉 스윙", "path": "research/reports/p119_intraday_swing_long_discovery_20261129.md",
                 "github_url": pub_url("audit_archive/research/reports/p119_intraday_swing_long_discovery_20261129.md")},
                {"id": "P120 MLP·HGB", "path": "research/reports/p120_long_horizon_mlp_swing_20261129.md",
                 "github_url": pub_url("audit_archive/research/reports/p120_long_horizon_mlp_swing_20261129.md")},
                {"id": "P120 봉단위 인과 재검증", "path": "research/reports/p120_causal_reverify_20261201.md",
                 "github_url": pub_url("audit_archive/research/reports/p120_causal_reverify_20261201.md")},
                {"id": "P121 US 1h", "path": "research/reports/p121_us_1h_mlp_swing_20261130.md",
                 "github_url": pub_url("audit_archive/research/reports/p121_us_1h_mlp_swing_20261130.md")},
                {"id": "P123 기호 회귀", "path": "research/reports/p123_symbolic_gp_discovery_20261201.md",
                 "github_url": pub_url("audit_archive/research/reports/p123_symbolic_gp_discovery_20261201.md")},
                {"id": "P123 v2", "path": "research/reports/p123_v2_upgrade_20261201.md",
                 "github_url": pub_url("audit_archive/research/reports/p123_v2_upgrade_20261201.md")},
                {"id": "KR DB 분할", "path": "research/reports/kr_db_split_cutover_20261202.md",
                 "github_url": pub_url("audit_archive/research/reports/kr_db_split_cutover_20261202.md")},
                {"id": "Git 이력 PII 정리", "path": "research/reports/git_history_rewrite_execution_20261202.md",
                 "github_url": pub_url("audit_archive/research/reports/git_history_rewrite_execution_20261202.md")},
            ],
            "total_reports_md": len(list((WS / "research/reports").glob("*.md"))),
            "total_eval_json": len(list((WS / "research/evaluation_summaries").glob("*.json"))),
            "reports_index": pub_url("audit_archive/research/reports/"),
            "eval_index": pub_url("audit_archive/research/evaluation_summaries/"),
            "data_manifest": [
                {"path": "audit_archive/data_manifest/README.md", "github_url": pub_url("audit_archive/data_manifest/README.md")},
                {"path": "audit_archive/data_manifest/db_schema.json", "github_url": pub_url("audit_archive/data_manifest/db_schema.json")},
                {"path": "audit_archive/data_manifest/collection_stats.json", "github_url": pub_url("audit_archive/data_manifest/collection_stats.json")},
                {"path": "audit_archive/data_manifest/DATA_ACCESS_GUIDE.md", "github_url": pub_url("audit_archive/data_manifest/DATA_ACCESS_GUIDE.md")},
            ],
            "repro_package": pub_url("audit_archive/repro/"),
        },
        "sources": sources,
        "source_stats": {"research_py": len(list((WS / "research").glob("*.py"))),
                         "research_py_lines": 298781,
                         "published_src_files": by_cat.get("src", {}).get("count"),
                         "published_test_files": by_cat.get("tests", {}).get("count")},
        "databases": databases,
        "database_totals": {"count": sum(1 for d in databases if d.get("exists")),
                            "bytes": sum(d.get("bytes", 0) for d in databases if d.get("exists")),
                            "mib": round(sum(d.get("bytes", 0) for d in databases if d.get("exists")) / 1024 / 1024, 1)},
        "history_parts": history_parts,
        "actions": actions,
        "action_summary": {"total": len(actions), "active": len(active), "active_names": active,
                           "active_check_type": len(active_check), "active_check_names": active_check,
                           "paused": sum(1 for x in actions if x["status"] == "중지(paused)"),
                           "draft": sum(1 for x in actions if x["status"] == "미등록(초안)"),
                           "active_limit": 20,
                           "active_limit_note": "20개 상한은 check.sh 로 도는 '체크형' 액션에 적용된다(2026-11-29 실측 20/20). 04:00 종합 보고는 예약 시각에 직접 회차를 여는 별도 형태다.",
                           "published_dir": pub_url("audit_archive/operations/scheduled_actions_src/")},
        "formulas": FORMULAS,
        "research_results": RESEARCH,
        "tests": tests,
        "test_summary": {"files": len(tests),
                         "pass": sum(1 for t in tests if t["result"] == "PASS"),
                         "fail": sum(1 for t in tests if t["result"].startswith("FAIL")),
                         "fail_detail": [t["path"] for t in tests if t["result"].startswith("FAIL")]},
        "telegram": {
            "config_path": "research/.telegram_config.json",
            "config_keys": ["bot_token", "chat_id"],
            "config_published": False,
            "env_names": ["TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID", "TG_BOT_TOKEN", "TG_CHAT_ID",
                          "TG_DELIVERY_LEDGER", "REC_LEDGER_DB", "TG_MOCK_DIR"],
            "env_example": "audit_archive/.env.example",
            "sources": ["research/telegram_reporter.py", "research/alert_dedupe.py",
                        "research/rec_surge_alert.py", "research/daily_report_generator.py"],
            "tiers": ["[급등 전조]", "[급등 진행 중]", "[매수 검토]"],
            "digests": ["[정기 · 🪙업비트]", "[속보 · 🪙업비트]", "[아침 브리핑 · 08:30]",
                        "[일일 GPT 검수용 현황팩 · 06:00]", "[04:00 종합 보고]", "[POSID]"],
            "dedupe": "research/alert_dedupe.py(지문+24h 창) · rec_surge_alert 같은 사건·같은 단계 중복 금지 · 종목 1시간 중복 금지",
            "retry": "send() 1회 시도 후 실패를 원장에 남기고 다음 회차 재시도(예외를 올리지 않음) · 429/HTTP400 원인 분류",
            "delivery_proof": "append-only 원장(telegram_delivery.jsonl): message_id·http_status·text_sha256·refs. 단말 수신·열람은 unmeasured",
            "counts": {"message_link_rec_live": 251, "delivery_attempt_rec_live": 262,
                       "latest_0400_message_id": 2875, "latest_message_id": 3001},
            "minimum_privilege": ("Codex용으로는 별도 봇 토큰·별도 chat을 사용자 승인 하에 발급하고, "
                                  "동일 토큰 재사용 금지. 값은 플랫폼 시크릿/TG_* 환경변수로만 주입하며 "
                                  "공개 저장소·원장·채팅 본문에 절대 기재하지 않는다."),
        },
        "ntfy": {
            "used_in_operation": False,
            "finding": "워크스페이스 검색 결과 ntfy는 ① 미등록 초안 예약 `🛡️-파이프라인-정지-감시`(2026-11-18 생성, registered_at 없음·실행 0회)의 check.sh/action.md ② 2026-11-18 설계 문서 ③ GitHub Actions 워크플로 초기안에만 등장한다. 현행 GitHub Actions 워치독은 텔레그램 Secrets를 쓰고, 운영 알림은 전부 텔레그램이다.",
            "artifacts": ["scheduled-actions/🛡️-파이프라인-정지-감시/check.sh",
                          "scheduled-actions/🛡️-파이프라인-정지-감시/action.md",
                          "research/reliability_improvement_plan_20261118.md",
                          "audit_sync/md_clone/.github/workflows/watchdog.yml(텔레그램 사용)"],
            "risk": "초안 check.sh에 ntfy 토픽 문자열이 하드코딩되어 있고 이 파일이 공개 감사 아카이브에 게시된다(값은 이 문서에 기재하지 않는다). ntfy는 토픽명이 곧 비밀번호이므로 사용 시 새 비공개 토픽을 발급해 Secret으로만 주입해야 한다.",
        },
        "asset_classes": ASSET_CLASSES,
        "limits": LIMITS,
    }
    return doc


# --------------------------------------------------------------------------
# 2) 공식 계보 (수식·변수·문턱·시장·청산·상태·근거·실패 원인)
# --------------------------------------------------------------------------
FORMULAS = [
    {"id": "S1", "name": "UPBIT_S1 (초기 기준선)", "family": "기준선", "market": "UP", "tf": "1분봉·5분 판정",
     "entry": "vol_5m ≥ 3.0×avg_vol_60m ∧ ret_5m ≥ +0.5% ∧ 최근 5봉 중 상승봉 ≥ 3",
     "exit": "TP +5% / SL −3% / 30분", "cost": "편도 0.015%+슬리피지 가정", "status": "기준선(비교용·동결)",
     "evidence": "research/forward_tracker.py:TRACKS['UPBIT_S1'] · research/backtest_strategies.py",
     "metric": "초기 forward 원장 기준선, 이후 세대 비교의 대조군", "failure": "고정 임계가 시장 국면 변화에 취약"},
    {"id": "S3", "name": "KR_S3 / US_S3 (초기 기준선)", "family": "기준선", "market": "KR·US", "tf": "1분봉",
     "entry": "ret60 ≥ +3.0% ∧ 10분 눌림 ≤ −0.5% ∧ 2분 반등 ≥ +0.6% ∧ vol_2m ≥ 2.5×avg60",
     "exit": "TP +5% / SL −3% / 30분", "cost": "KR 0.25%·US 0.15% 왕복", "status": "기준선(비교용·동결)",
     "evidence": "research/forward_tracker.py:TRACKS['KR_S3'], ['US_S3']", "metric": "초기 기준선", "failure": "추격형 진입 — 비용 후 음수"},
    {"id": "S6", "name": "S6 지속 추세(5분 캐던스)", "family": "초기 실험", "market": "UP", "tf": "1분봉·5분 판정",
     "entry": "ret60 ∈ [+3.0,+12.0]% ∧ 15봉/60봉 거래량비 ≥1.5 ∧ 눌림 0.2~3.0% ∧ 종가 ≥ 20봉 고점×0.998 ∧ 윗꼬리 ≤40%",
     "exit": "5봉 지연 체결, 60봉 보유(30봉 비교)", "cost": "0.20% 가정", "status": "초기 실험(현재 미운영)",
     "evidence": "research/backtest_strategies.py:S6 spec(L36~45)", "metric": "초기 백테스트", "failure": "비용 후 우위 미확인 — 후속 세대로 대체"},
    {"id": "ACCEL/ZVOL2.5", "name": "초기 자동연구 후보", "family": "자가연구 1세대", "market": "UP·KR·US", "tf": "1분봉",
     "entry": "ACCEL: r5 ≥ +2% ∧ 거래량비 ≥2.0 / ZVOL2.5: r5 ≥ +1% ∧ z_vol ≥ 2.5 / ACCELxWAVE: ACCEL × IS 사건 파형 kNN cosine(k=5)",
     "exit": "후속 규격(30분·TP/SL)", "cost": "시장별 상이", "status": "후보(폐기 아님·후속 세대에 흡수)",
     "evidence": "research/knowledge.db:strategy_registry · research/auto_researcher.py", "metric": "온라인 평가기 등록", "failure": "단일 조건 — 비용 후 음수"},
    {"id": "GEN16", "name": "US_GEN16", "family": "2세대", "market": "US", "tf": "1분봉·15분 신호창",
     "entry": "ATR60/price ≥ 0.60% ∧ 60분 거래대금 ≥ 직전 60분 ∧ ≥ $1,000,000 ∧ 시장 60분 중위수익률 ≤ −0.38%",
     "exit": "TP +5% / SL −3% / 60분", "cost": "US 0.15%", "status": "전진 원장 운영(대조군)",
     "evidence": "research/forward_tracker.py:GEN16 docstring(L31~35)", "metric": "초기 forward", "failure": "시장 중위수익률 조건이 국면 의존"},
    {"id": "GEN2", "name": "UPBIT_GEN2", "family": "2세대", "market": "UP", "tf": "1분봉",
     "entry": "ret60 ≤ −2.0% ∧ 60분 거래대금 1,000만~1억원", "exit": "120분 시간청산만", "cost": "0.20%",
     "status": "전진 원장 운영(대조군)", "evidence": "research/forward_tracker.py:TRACKS['UPBIT_GEN2']",
     "metric": "forward 원장", "failure": "거래대금 상한이 유동성 상위 종목 배제"},
    {"id": "GEN3", "name": "UPBIT_GEN3 / UP_MR120", "family": "3세대(현행 기준선)", "market": "UP", "tf": "1분봉·5분 판정",
     "entry": "intraday_pos = (close − day_low)/(day_high − day_low) ≤ 0.15 (KST 00:00부터 누적) ∧ ret60 ≤ −1.5%(같은 KST 일자 기준봉) ∧ 60분 거래대금 ≥ 10,000,000원. 종목 30분 쿨다운",
     "exit": "120분 시간청산(TP/SL ±50%로 실질 미발동)", "cost": "원장 0.20% 고정 → 실측 스프레드+0.10%로 재계산(왕복 0.506~0.573%)",
     "status": "운영 기준선(실거래 잠금)", "evidence": "research/forward_tracker.py:eval_upbit_gen3(L1218~) · 연구 research/strategy_lab_gen3_report.md",
     "metric": "2026-12-02 17:10 원장 2,871청산 평균 −0.466%/건, 승률 35.8%",
     "failure": "진입 품질이 원인: 12-02 0~10시 얕은 눌림(−2~−1%) 114건 −0.725%, 수신지연 180초+ −0.86%, 저유동 10~100M −0.80%. 청산 교체(paired 2,207건) 개선 0건·악화 4건"},
    {"id": "P78", "name": "P78_UP/KR/US_PATTERN_LRQ80_V1", "family": "패턴 학습", "market": "UP·KR·US", "tf": "1분봉·LRQ80 패턴",
     "entry": "동결 러너의 LRQ80 패턴 점수 문턱(버전별 JSON)", "exit": "러너 정의(TP/SL/만기)", "cost": "시장별",
     "status": "중지(paused) — 과거 검증구간 3시장 평균 음수", "evidence": "scheduled-actions/🔬-p78-shadow-전진/runner/p79_shadow.py · state/p78_shadow.db",
     "metric": "signals 16,056 · exits 58", "failure": "패턴 점수가 방향 예측력 없음(과거 3시장 음수)"},
    {"id": "P91", "name": "P91_UP_DIPRESUME_R1", "family": "상승 지속형", "market": "UP", "tf": "1분봉·5분 판정",
     "entry": "ret30 ≥ 0.00527705 ∧ ret5 ≤ −0.00666667 ∧ vcontract(ATR15/ATR60) ≤ 0.81020123",
     "exit": "러너 정의(30분 계열)", "cost": "0.20%", "status": "중지(paused)",
     "evidence": "scheduled-actions/🔬-p91-up-상승지속-shadow/runner/p91_up_shadow.py", "metric": "IS→OOS 시간순 첫 통과 후보",
     "failure": "전진에서 우위 유지 실패 — 슬롯 교체로 중지(11-29 06:30)"},
    {"id": "P100-R2", "name": "P100_REG_GATE_R2", "family": "장세 게이트", "market": "UP", "tf": "1분봉·5분 판정",
     "entry": "차단 조건: btc_ret_60m ≥ 0.0% (R1: breadth_60m ≥ 0.40, R4: R1∨R2). 특징은 판단 시각 t에 수신된 마지막 KRW-BTC 봉",
     "exit": "GEN3와 동일(120분)", "cost": "0.20%", "status": "관측 중(활성 Shadow)",
     "evidence": "scheduled-actions/🔬-p100-장세게이트-r2-shadow/runner/p100_reg_gate_shadow.py",
     "metric": "원장 OOS Δ +0.170%p/건(차단율 31~35%) · 12-02 P5 재계산: 거래당 −0.44→−0.40%p(유의하지 않음), 슬롯 자본곡선 −19.4→−38.8%",
     "failure": "사전포착 급등 35건 중 16건(46%) 포기 — 목표가 '급등 포착'인 한 하드 게이트 부적합"},
    {"id": "P101", "name": "P101_DEEP_DISC_TRAIL12", "family": "깊은 할인", "market": "UP", "tf": "1분봉",
     "entry": "close / max(high, 직전 1440분) − 1 ≤ −10.0% ∧ 직전 60분 거래대금 ≥ 1억원(커버리지 보정 추정)",
     "exit": "트레일 12% · 24h 상한", "cost": "0.20%", "status": "미등록 초안(관측 안 함)",
     "evidence": "scheduled-actions/🔬-p101-깊은할인-트레일-shadow/runner · research/reports/p101_holding_asymmetric_20261128.md",
     "metric": "문서 수치(+3.14/+3.22%)는 문서화된 규칙으로 재현 불가 — 기대치 0 근처",
     "failure": "초기 `roll_max_end` 미래참조 버그 적발로 철회(11-28 14:34) → 인과 수정 후 재현 실패"},
    {"id": "P101C", "name": "P101C_UP_ACCEL_PRE_R1", "family": "급등 가속 전조", "market": "UP", "tf": "1분봉·5분 판정",
     "entry": "ret5 ∈ [+1.6%, +5%) ∧ vol_ratio ≥ 5.0 ∧ range_pos ≥ 0.75",
     "exit": "GEN3와 동일", "cost": "0.20%", "status": "중지(paused)",
     "evidence": "scheduled-actions/🔬-p101c-급등-가속전조-shadow/runner/p101c_accel_shadow.py",
     "metric": "과거재생 사전포착 3.3%(IS)/0%(OOS) · 건당 +0.214%(IS)/−0.900%(OOS)",
     "failure": "OOS에서 신호 소멸 — 개선 미입증으로 중지(11-28 22:26)"},
    {"id": "P108", "name": "p108 엔진(1.3.0) 자가발전 탐색", "family": "자가발전", "market": "UP(표본)·3시장 지식", "tf": "1분봉 + 15초 호가·마이크로",
     "entry": "후보 = 피처(단일/2중/3중 조건) 그리드. 시험마다 DEV→OOS, 다중비교 보정·정밀도 기저 비교·순수익 CI로 승격/기각",
     "exit": "동결 청산 틀 exit/tp456-nostop-120m-slots3-ep(TP 4/5/6%·무손절·120분·3슬롯·30분 쿨다운)",
     "cost": "실측 스프레드+0.10%(마이크로 없으면 0.60%)", "status": "운영(연구 자동화). 적재 정지 이슈",
     "evidence": "research/p108_engine.py · scheduled-actions/🔬-자가발전-패턴-연구/check.sh",
     "metric": "표본 165,684행 · 시험 7,942 · 후보 26,138 · 승격 6(reference) · 기각 6,612(사유 분포 8종)",
     "failure": "12-01 23:32 이후 표본 적재 0행(HF 색인 4.05s+micro 1.92s가 7초 적재 예산 선소진) · 승격 6건 최신 표본 전부 음수(FIFO −0.437~−1.321)"},
    {"id": "P110-C3", "name": "P110 C3 (85cf60c56503ed51 + TP3/60m)", "family": "P108 승격 후보", "market": "UP", "tf": "1분봉",
     "entry": "C3 계열 조건(P108 시험 원장)", "exit": "TP +3% 지정가 / 미체결 시 60분 종가 / 손절 없음", "cost": "스프레드+0.10%",
     "status": "활성 Shadow(전진검증 중·비거래)", "evidence": "scheduled-actions/🔬-p110-c3-tp3-60m-shadow/runner/p110_c3_shadow.py",
     "metric": "12-02 04:00 전진 27청산 −0.68%/건(CI −1.63~+0.46), 승률 44.4% — 미성숙",
     "failure": "1일차 표본 · 청산 100건/14일 전 판정 불가"},
    {"id": "P111", "name": "15초 호가 변화량 16피처", "family": "고빈도 호가", "market": "UP", "tf": "15초 스냅숏",
     "entry": "지평 15/45/300초 변화량 피처(스프레드·잔량불균형·깊이) — P108 표본에 결합", "exit": "P108 청산 틀", "cost": "스프레드 실측",
     "status": "관측(승격 0 · 3일 누적 후 재판정)", "evidence": "research/p111_hf_pilot.py · p108_hf_orderbook_feed.py",
     "metric": "3.8시간 파일럿 사건율 12.2%→24.1%(스프레드 변화만), 1분봉 대조군 미돌파",
     "failure": "121봉 연속 요건 때문에 302종목 중 14종목(5%)만 사용 · 12-02 T3 불변성 회귀 의심(17/25)"},
    {"id": "P112", "name": "1분봉 전체 역추출", "family": "역추출", "market": "UP", "tf": "1분봉",
     "entry": "9일 113.6만 행 전수에서 라벨(182봉 내 +5%) 역추출 → 조건 결합", "exit": "TP5/SL3 비교 → TP4~6/무손절/120분으로 교체",
     "cost": "0.326~0.506%", "status": "완료(청산 틀 교체로 P108에 반영)",
     "evidence": "research/.p112/*.py · research/reports/p112_full_reverse_20261129.md",
     "metric": "OOS AUC 0.800 · 상위 5% 급등확률 41.8% vs 15.2% · TP5/SL3 손절 67~70% · 청산 교체 gross −0.06→+0.41%",
     "failure": "손절 구조가 승률을 잡아먹음 — 청산 교체로만 개선"},
    {"id": "P113", "name": "P113 모멘텀(697beb36a7248202)", "family": "P108 첫 승격", "market": "UP", "tf": "5분 판정·1분봉",
     "entry": "ret_from_open ≥ 3.2189% ∧ ret60 ≥ 4.6296%",
     "exit": "TP +5% 지정가 / 미체결 시 120분 종가 / 손절 없음", "cost": "스프레드+0.10%",
     "status": "중지(paused, 11-30 07:16 사용자 선택 a+c)", "evidence": "scheduled-actions/🔬-p113-모멘텀-tp5-120m-shadow/runner/p113_shadow.py",
     "metric": "OOS +1.41%/건(CI 하한 0.394) → 전진 12청산 −2.066%/건(CI −2.241~−1.191)",
     "failure": "전진에서 부호 반전 · 모체 후보는 hold_pending_oos(DEV −0.171)"},
    {"id": "P114", "name": "지정가(메이커) 진입", "family": "실행 방식", "market": "KR·US", "tf": "1분봉+15초 호가",
     "entry": "매수호가 지정가 대기", "exit": "동일", "cost": "메이커 수수료", "status": "기각(반증)",
     "evidence": "research/.p114/*.py · research/reports(통합 보고)",
     "metric": "1,560만 봉 승격 0건 · 매수호가 5분 대기 역선택 −54.2bp(미체결 +5.4bp)",
     "failure": "스프레드 절감보다 역선택 비용이 큼"},
    {"id": "P116", "name": "4h~48h 15분봉", "family": "지평 탐색", "market": "3시장", "tf": "15분봉",
     "entry": "13,860규칙 탐색", "exit": "H 보유", "cost": "시장별", "status": "0건(검정력 부족)",
     "evidence": "research/.p116/*.py · research/reports(p116)",
     "metric": "OOS 1,188규칙 0건 · 13일 표본은 0.5% 검출에 32~206일 필요 · KR rs_4h만 부호 일치",
     "failure": "ATR은 방향이 아니라 변동 폭을 예측"},
    {"id": "P117", "name": "세계 10기법 + ML 3종", "family": "기법 대조", "market": "3시장", "tf": "1시간봉",
     "entry": "1,638,727건 동일 규격 비교", "exit": "72h·TP10", "cost": "시장별", "status": "기각(조합 0)",
     "evidence": "research/.p117/*.py", "metric": "OOS CI 하한 양수: 2차 모멘텀 +0.299% · MLP +0.205% · 캔들 +0.047% · 상위5일+FIFO 동시 0건",
     "failure": "1위 모멘텀은 미국 하루 착시(그날 제외 −0.196%) · RSI14 한 봉 누출은 불변성 시험이 적발"},
    {"id": "P118-KR_M", "name": "KR 급락 후 갭업 반등(정밀)", "family": "일봉 스윙", "market": "KR", "tf": "일봉",
     "entry": "r5 ≤ −7.5% ∧ rs5 ≥ −3.0% ∧ gap1 ≥ +1.0% → 익일 시가 진입",
     "exit": "TP +5% 지정가 / 10거래일 종가", "cost": "0.25%", "status": "전진검증 중(🌟 Shadow)",
     "evidence": "research/.p118/final.py·lib118.py · daily_bars.db", "metric": "OOS 414건 +2.56%(승률 87.7%, CI +1.24~+3.70, 상위5일 제외 +1.63, PF 2.47)",
     "failure": "손실 꼬리 평균 −14.15%·최악 −38.7% — 손절은 역효과, 1/5 분산 전제"},
    {"id": "P118-KR_S", "name": "KR 급락 반등(완화)", "family": "일봉 스윙", "market": "KR", "tf": "일봉",
     "entry": "r5 ≤ −5% ∧ rs5 ≥ −5% ∧ gap1 ≥ +0.5% → 익일 시가", "exit": "TP +5% / 10일", "cost": "0.25%",
     "status": "전진검증 중", "evidence": "research/.p118", "metric": "OOS 1,752건 +1.77%(승률 79.9%, CI +0.82~+2.59, 상위5일 +1.11)",
     "failure": "표본 최대지만 승률형 — 손실 꼬리 −10.6%"},
    {"id": "P118-US", "name": "US 급락 후 갭업", "family": "일봉 스윙", "market": "US", "tf": "일봉",
     "entry": "r5 ≤ −5% ∧ rs5 ≥ −5% ∧ gap1 ≥ +2.0% → 익일 시가", "exit": "TP +5% / 10일", "cost": "0.15%",
     "status": "전진검증 중", "evidence": "research/.p118", "metric": "OOS 142건 +2.77%(CI +0.92~+4.15, 상위5일 +1.09, PF 2.80)",
     "failure": "5분기 중 1분기 −0.59% · 표본 142건"},
    {"id": "P118-UP", "name": "UP 60일 고점 돌파", "family": "일봉 스윙", "market": "UP", "tf": "일봉",
     "entry": "hh60 ≥ −3% ∧ vratio5 ≥ 1.6 ∧ c_ma20 > 0 ∧ idx_ma60(BTC) > 0 → 익일 시가", "exit": "TP +5% / 5일", "cost": "0.45%",
     "status": "전진검증 중", "evidence": "research/.p118", "metric": "OOS 158건 +1.51%(CI +0.09~+2.55, 상위5일 +0.31, 승률 75.9%)",
     "failure": "OOS 표본 가장 얇음 · 조건 제거 시 +1.06/+0.53%로 붕괴 · UP 급락매수는 기각"},
    {"id": "P119-주력", "name": "KR 시장 급락 + 변동성 폭발", "family": "1h 스윙", "market": "KR", "tf": "1시간봉",
     "entry": "KOSPI 24h ≤ −3.54% ∧ rng24 = (24봉 고가−저가)/종가 ≥ 21.4% → 다음 1h 시가", "exit": "TP +10% / 72h", "cost": "0.25%",
     "status": "전진검증 중(🕒 Shadow)", "evidence": "research/.p119/lib119.py·finalists.json", "metric": "OOS 3,917건 +2.02%(CI +0.48~+3.38, 상위5일 +0.85, 5슬롯 +80.2% MDD −17.3%)",
     "failure": "시장 베타 3/4(초과 +0.53%) · 개발 상위5일 제외 시 음수(−0.64/−0.98%) — 개발 표본 19·15일"},
    {"id": "P119-돌파", "name": "KR 120봉 고점 + 거래량 폭발", "family": "1h 스윙", "market": "KR", "tf": "1시간봉",
     "entry": "hh120 ≥ −0.5% ∧ vr6_24 ≥ 2.5배 → 다음 1h 시가", "exit": "TP +10% / 72h", "cost": "0.25%",
     "status": "전진검증 중", "evidence": "research/.p119", "metric": "OOS 133건 +2.37%(CI +0.57~+4.08) · 시장중립 초과 +2.51%(최대 알파) · 5슬롯 +82.4% MDD −10.2%",
     "failure": "개발 전반부 −0.93% 부호 불안정 · 상한가 락 36% 제외 후 수치"},
    {"id": "P119-파라볼릭", "name": "KR 파라볼릭 모멘텀", "family": "1h 스윙", "market": "KR", "tf": "1시간봉",
     "entry": "rng24 ≥ 21.4% ∧ hh24 ≥ −0.46% → 다음 1h 시가", "exit": "TP +10% / 72h", "cost": "0.25%",
     "status": "전진검증 중", "evidence": "research/.p119", "metric": "OOS 660건 +1.36%(CI +0.18~+2.46) · 초과 +0.86%",
     "failure": "dev1 −0.30% · 고원 2/4 · 5슬롯 MDD −40%"},
    {"id": "P120-A", "name": "KR 1h 주력 ∩ MLP알파 상위1%", "family": "규칙×모델", "market": "KR", "tf": "1시간봉",
     "entry": "P119 주력 ∧ MLP alpha 상위 1%(봉 단위 횡단면)", "exit": "TP +10% / 72h", "cost": "0.25%",
     "status": "전진검증 중(🕒 4번째 규칙)", "evidence": "research/.p120/wf_hourly_KR.npz·eval120.py · rerun .p120b",
     "metric": "봉단위 재계산 OOS 354건 +2.71%(CI +1.16~+4.21, 상위5일 +1.81, 5슬롯 +100.4% MDD −21.6%)",
     "failure": "일별 횡단면 기준 +3.39%는 누수(같은 날 뒤 봉 정보) — 18.8% 신호가 비인과"},
    {"id": "P120-B", "name": "KR 1h MLP알파 단독", "family": "모델 단독", "market": "KR", "tf": "1시간봉",
     "entry": "MLP alpha 상위 1%", "exit": "TP +10% / 72h", "cost": "0.25%", "status": "탈락(CI 0 포함)",
     "evidence": "research/.p120b", "metric": "봉단위 +0.51%(CI −0.19~+1.20)", "failure": "일별 기준 +0.79%는 누수"},
    {"id": "P120-C", "name": "KR 일봉 HGB 분류 상위1%", "family": "모델 단독", "market": "KR", "tf": "일봉",
     "entry": "HGB clf 상위 1%", "exit": "TP +10% / 10일", "cost": "0.25%", "status": "관찰(필터 전용 권고)",
     "evidence": "research/.p120", "metric": "OOS 393건 +1.79%(CI +0.30~+3.27) · 5슬롯 +19% MDD −55.8%",
     "failure": "MDD −55.8% — 단독 운용 불가"},
    {"id": "P120-E", "name": "US 일봉 HGB 분류 상위2%", "family": "모델 단독", "market": "US", "tf": "일봉",
     "entry": "HGB clf 상위 2% · 갭/가격고정/몸통 필터", "exit": "TP +10% / 10일", "cost": "0.15%",
     "status": "전진검증 중(🌟 5번째 규칙)", "evidence": "research/.p120/wf_daily_US.npz", "metric": "OOS 470건 +2.03%(470)/+1.89%(471 OOS만), CI +0.71~+3.24, 5슬롯 +93% MDD −30.6%",
     "failure": "누수 0(일봉) · 손실 꼬리·MDD 큼"},
    {"id": "P121-Z", "name": "US 1h HGB 알파(48h·TP10) 상위1%", "family": "모델 단독", "market": "US", "tf": "1시간봉",
     "entry": "HGB alpha(48h·TP10 라벨) 상위 1%", "exit": "TP +10% / 72h", "cost": "0.15%",
     "status": "전진검증 중(🇺🇸 Shadow)", "evidence": "research/.p121/deploy121.py", "metric": "일단위 OOS 1,424건 +0.71%(CI +0.01~+1.36) · 봉단위 +0.41%(CI −0.16~+0.97) 탈락",
     "failure": "CI 하한 +0.01%p 경계 · 예측력(AUC 0.81)과 수익 불일치(손익 대칭)"},
    {"id": "P123-v1", "name": "기호 회귀(GP) 전종목 랭킹", "family": "기호 회귀", "market": "3시장", "tf": "1시간봉",
     "entry": "NumPy 벡터화 GP(깊이≤4, 노드 벌점 1.2e-4, 토너먼트5/엘리트8/교차0.55/변이0.40) 상위 p%",
     "exit": "TP +10% / 72h", "cost": "시장별", "status": "불채택(원장 226행 승격 0)",
     "evidence": "research/.p123/gp_symbolic.py · formula_ledger.jsonl", "metric": "KR 최고 +0.52%(CI −0.26) · US +0.52%(CI −0.20) · UP −0.39%",
     "failure": "G2(CI 하한>0) 88회 전패 — 선별도 부족(거래 1,000~3,500건)"},
    {"id": "P123-v2", "name": "다중 시간대·레짐 결합 기호 회귀", "family": "기호 회귀", "market": "KR(통과)·US·UP(미통과)", "tf": "1시간봉",
     "entry": "1단계 dev 전용 레짐·유동성 필터(41피처×9분위×2방향, 단일/AND 2조건) → 2단계 GP 랭킹(필터 내 상위 q=5·20 동시 통과)",
     "exit": "TP +10% / 72h", "cost": "0.25%", "status": "KR 통과·관측(승격 10) / US·UP 미통과",
     "evidence": "research/.p123/v2.py·condgate.py·feat2.py · research/p123_selfevolve.py",
     "metric": "KR 챔피언 필터0(breadth24 ≤ 0.12782 ∧ idx_ma60 ≤ −0.122528)·q5: OOS 226건 +5.52%(CI 하한 +3.12, 상위5일 +2.64, 3블록 일관) / US +2.11%(CI −1.00) / UP +1.64%(CI −0.04)",
     "failure": "US·UP은 CI·상위5일 게이트 미통과 · KR도 3분할 중 1구간이 음수(−1.05%)인 변형 존재"},
    {"id": "P1/P2", "name": "54차 동결 원형(P1_rule_struct·P2_chase_demote)", "family": "동결 원형", "market": "UP", "tf": "1분봉·5분 판정",
     "entry": "동결 규칙+구조 필터(P1) / 규칙+추격 위험 순위 하향(P2)", "exit": "독립 청산(동결)", "cost": "실호가·잔량 반영",
     "status": "활성 Shadow(관측)", "evidence": "scheduled-actions/🔬-p1-p2-독립-shadow-전진/runner",
     "metric": "ledger 25건 · ticks 2,377 · rejections 159", "failure": "동결 후 미래 데이터에서 우위 미확인(과거 음수)"},
    {"id": "U1/U2", "name": "미포착 급등 전조(확장+거래집중)", "family": "전조(관측 전용)", "market": "UP", "tf": "1분봉·5분 판정",
     "entry": "U1: range_pos ≥ 0.60 ∧ dist_low60 ≥ 3.0% / U2: U1 ∧ tv5_share ≥ 0.10",
     "exit": "—(관측만)", "cost": "—", "status": "관측 팔(p100 arm_ext/arm_ext_vol)",
     "evidence": "research/reports/upbit_p1_p5_research_20261202.md · runner/p100_arms.py",
     "metric": "리프트 DEV 2.61×→OOS 2.50×(U2 2.96→2.53) · Shadow 8시간 arm_ext net_tp5 −0.796%",
     "failure": "전조는 미래를 예측하지만 매수로 이으면 손실 꼬리가 비용을 넘음"},
    {"id": "P4-ob", "name": "15초 호가 5분 압축", "family": "데이터 보존", "market": "UP", "tf": "5분 버킷",
     "entry": "활동 시장(5분 거래대금 ≥ 1,000만원) 버킷 특징 20개 + 급등 전후 창", "exit": "—", "cost": "—",
     "status": "구현 완료(미등록 초안 · 12-02 원본 삭제 후 재현 시험 PASS)",
     "evidence": "research/p4_ob_compaction.py · research/state/upbit_ob_compact.db",
     "metric": "8,878버킷/일·1.23MB/일(원본 대비 16.3배 감소) · 복원 300/300·50/50 일치",
     "failure": "예약 미등록 — 원본 7일 삭제 전 자동 실행되지 않음(위험)"},
]

RESEARCH = [
    {"id": "GEN3 분해", "report": "research/reports/audit_p2_p3_research_20261202.md",
     "sample": "GEN3 원장 2,871청산(17:10)", "period": "2026-11-24~12-02", "split": "DEV 1,557 / OOS 1,314 / 전진 2,871",
     "metrics": {"mean_net_pct": -0.4656, "win_rate": 0.3584, "cost_pct": 0.5729, "mfe_pct": 1.400, "mae_pct": -1.339},
     "conclusion": "악화 158건(−0.596%)이 전체의 정체. 66% 진입 품질, 34% 비용. 청산 교체는 개선 0·악화 4"},
    {"id": "P1-B 전조", "report": "research/reports/upbit_p1_p5_research_20261202.md",
     "sample": "패널 166,898행 · 신호 794건", "period": "DEV ≤11-27 / OOS 11-28~12-02", "split": "DEV/OOS/Shadow 8h",
     "metrics": {"dev_pct": 0.257, "oos_pct": -1.207, "shadow_net_tp5_pct": -0.796},
     "conclusion": "추세형 전조는 OOS 음수 — 개선 아님"},
    {"id": "P108 계보", "report": "research/reports/p108_lineage_selection_20261202.md",
     "sample": "동결 표본 163,777행·124종목", "period": "2026-11-27~12-02", "split": "reference(동결 전) / forward(20:45 이후)",
     "metrics": {"A_reference_pct": 0.025, "A_episode_ci_low": 0.371, "B_reference_pct": 0.668, "B_episode_ci_low": 0.299,
                 "C_reference_pct": -0.209, "D_reference_pct": -1.488, "E_reference_pct": -0.736,
                 "rank_auc_exp_net": 0.587, "top20_net_pct": 2.18},
     "conclusion": "계승은 눌림 A·B 두 축뿐. C·D·E는 이틀 표본 우연. 손실은 예측 불가(AUC 0.504)"},
    {"id": "예측 원장 성능", "report": "research/reports/prediction_research_focus_20261202.md",
     "sample": "원장 1,725행·채점 1,612", "period": "2026-11-28~12-02", "split": "backfill 1,712 / live 13",
     "metrics": {"rise_mae_pct": 1.0635, "target_hit": 0.1017, "brier": 0.2693, "brier_skill": -0.0797,
                 "auc": 0.5039, "capture_rate": 0.0167, "net_fillable_mean_pct": -0.3149, "win_rate": 0.3766},
     "conclusion": "파이프라인 정상화 완료, 예측력은 아직 음수. 3종 확률 AUC 0.784/0.792/0.657(종목 간 힘)"},
    {"id": "P118 일봉 스윙", "report": "research/reports/p118_daily_1y_swing_discovery_20261129.md",
     "sample": "631,334봉+지수", "period": "2023-08~2026-11", "split": "DEV 65% / OOS 35%(경계 15일 엠바고)",
     "metrics": {"KR_M": 2.56, "KR_S": 1.77, "US": 2.77, "UP": 1.51, "invariance": "7/7 PASS"},
     "conclusion": "KR·US는 급락 반등, UP은 돌파. 손절 역효과 — 1/5 분산"},
    {"id": "P119 시간봉 스윙", "report": "research/reports/p119_intraday_swing_long_discovery_20261129.md",
     "sample": "5,710,432봉", "period": "2023-11~2026-11", "split": "DEV 65% / OOS 35%(경계 72h)",
     "metrics": {"KR_주력": 2.02, "KR_돌파": 2.37, "KR_파라볼릭": 1.36, "US": "탈락(신호 9일)", "UP": "0건"},
     "conclusion": "데이(6~12h) 전면 기각, 48~72h에서만 엣지. KR 주력은 시장 베타"},
    {"id": "P120 MLP·HGB", "report": "research/reports/p120_long_horizon_mlp_swing_20261129.md",
     "sample": "일봉 631,334·1h 5.71M", "period": "2023-11~2026-11", "split": "WF 4+4블록, 엠바고",
     "metrics": {"A": 2.71, "E": 2.03, "C": 1.79, "B": "탈락(0.51, CI −0.19)", "UP": "전부 기각"},
     "conclusion": "규칙×모델 결합이 성과. 예측력(AUC)과 수익은 별개"},
    {"id": "P121 US 1h", "report": "research/reports/p121_us_1h_mlp_swing_20261130.md",
     "sample": "1,448,696봉", "period": "2024-01~2026-11", "split": "DEV 474일 / OOS 256일",
     "metrics": {"Z_day": 0.71, "Z_bar": 0.41, "auc": 0.81},
     "conclusion": "라벨(48h·TP10) 변경이 CI 하한을 0 위로 — 경계 후보"},
    {"id": "P123 v2", "report": "research/reports/p123_v2_upgrade_20261201.md",
     "sample": "KR 1,176,893 · US 1,448,696 · UP 1,358,365", "period": "2023-11~2026-12", "split": "dev1/dev2/OOS",
     "metrics": {"KR": 5.52, "US": 2.11, "UP": 1.64, "KR_ci_low": 3.12},
     "conclusion": "KR만 게이트 통과. US·UP은 CI·상위5일 미통과"},
]


ASSET_CLASSES = {
    "검증된 공식(전진검증 중)": ["P118 KR_M/KR_S/US/UP", "P119 주력/돌파/파라볼릭", "P120 A/E", "P121 Z", "P113(중지)"],
    "관측 중(승격 전)": ["P100 R2", "P110 C3", "P108 A/B 동결", "U1/U2 전조", "P1/P2 동결 원형"],
    "기각·반증(재사용 금지)": ["P101(미래참조)", "P101C", "P102", "P103", "P107", "P114", "P116", "P117(조합)", "P123 v1"],
    "재사용 코드": ["safe_ro.py", "wal_replica.py", "us_market_calendar.py", "kr_history.py/us_history.py",
                 "forecast_ledger.py", "forecast_eval.py", "alert_dedupe.py", "telegram_reporter.py",
                 "scan_coverage.py", "p4_ob_compaction.py", "p108_engine.py(구조)", "gen3_causal_common.py"],
    "수집·DB 기술": ["5분 3시장 수집기(check.sh)", "15초 호가 수집기", "마이크로 5분 수집기",
                 "512MiB 안전 분할(US p87 엔진·KR v4·UP p88 v2)", "이력 파트 통합 조회(manifest v2)",
                 "MAX(rowid) 사다리", "immutable 폴백"],
    "연구·검증 방법론": ["시간순 65/35 + 엠바고", "일블록 부트스트랩 CI", "상위5일 제외", "5슬롯 FIFO",
                   "미래봉 절단·교란 불변성", "paired 동일진입 청산 비교", "Oaxaca 믹스/구간내 분해",
                   "BH-FDR 다중비교", "Walk-Forward 재학습", "봉 단위 횡단면 순위(누수 방지)"],
    "자가진화·복구 기술": ["P108 후보 생성·시험·승격/기각 원장", "P123 GP 자가발전 체크포인트",
                    "production_connected 순환 상태기계", "safe_ro ro_immutable_clean_wal",
                    "scan_coverage 경보", "find_stale 수리", "스풀 병합(forecast_ledger)"],
    "실패 사례(학습 자산)": ["GEN3 얕은 눌림·지연 수신", "P101 roll_max_end", "P108 선택 의존성",
                      "P120 일별 횡단면 누수", "P111 HF 불변성 회귀", "예측 원장 훅 무성 실패"],
    "환경 종속·공유 제한": ["원시 1분봉·호가·일봉 DB 4.7GB(재배포 불가)", "research/.p118·.p119·.p120 대용량 피처(.npz)",
                     "P120/P121 모델 아티팩트(.joblib)", "torch/tensorflow 미설치(운영 파이썬)",
                     "Pickle 플랫폼 60초 셸·4초 백그라운드 제약", "무료 플랜 한도 100% 시 check.sh 정지"],
}

LIMITS = [
    "원시 시세(업비트·KRX·네이버·야후)는 재배포 불가 — 스키마·행수·집계만 공개(data_manifest/).",
    "research/.telegram_config.json(bot_token·chat_id)과 텔레그램 방 ID·봇 핸들은 공개하지 않는다(2026-12-02 git filter-repo로 과거 이력에서도 제거, 원격 재스캔 PII 0건).",
    "ntfy 토픽 문자열은 초안 check.sh에 하드코딩되어 공개 아카이브에 게시되어 있다 — 값은 이 문서에 쓰지 않으며, 사용 시 새 비공개 토픽 발급이 필요하다.",
    "실거래·주문·추천 발송은 3중 잠금(live_enabled=false · 승인 버전 0 · 시장 게이트) — 어떤 공식도 실전 승격되지 않았다.",
    "전진검증 표본은 규칙별 청산 25건+21일 전까지 판정 불가(현재 대부분 미성숙).",
    "일부 성과 수치(5슬롯 +80~+144% 등)는 모델 출력이며 생존편향·무슬리피지 가정을 포함한다.",
    "P108 표본 적재는 12-01 23:32 이후 0행 — 원인 규명 완료, 수리는 라이브 엔진 변경이라 승인 대기.",
    "P111 15초 호가 불변성 시험 T3가 11-29 25/25 PASS → 12-02 17/25로 회귀(원인 미확정).",
    "KR 1분봉 통합 조회는 물리 13.24M행 vs 고유 8.92M행(부품 중복 4.3M) — 조회는 뷰가 제거하지만 저장 효율 여지.",
    "Pickle 플랫폼 자체가 멈추면 플랫폼 안 Python 감시도 함께 멈춘다(외부 A안 GitHub Actions/B안 VPS 미결).",
]


if __name__ == "__main__":
    doc = build()
    OUT.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
    print(f"wrote {OUT} ({OUT.stat().st_size:,} bytes)")
    print("sources", len(doc["sources"]), "dbs", len(doc["databases"]), "actions", len(doc["actions"]),
          "formulas", len(doc["formulas"]), "tests", len(doc["tests"]),
          "active", doc["action_summary"]["active"])
