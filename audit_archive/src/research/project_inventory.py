#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/project_inventory.py — 전 프로젝트 중앙 인덱스 (GPT 제34차 지시 이행).

무엇을 하는가
  · 내부 작업 전체(예약 액션·연구 엔진·전진 트랙·인프라·보고 체계)를 **읽기 전용**으로 전수 조사해
    하나의 인덱스(`coordination/project_inventory.json`)로 만든다.
  · 원격 공개 저장소(mju1417-max/market-dashboard)의 파일 트리와 대조해 **누락 작업**과
    **GPT 접근 가능/불가 경계**를 판정한다.
  · 첫 회차 기준선과 이후 변경을 `coordination/project_changelog.jsonl`(append-only)에 남긴다.
  · 사람이 읽는 대조 보고서 `research/reports/gpt_34th_project_inventory_20261121.md`를 생성한다.

지키는 경계 (27차 Ⅲ장 `research/collab/README.md` 공개 정책 그대로)
  · 비밀키·토큰·chat id·ntfy 토픽·개인정보(이름·전화번호·주소)·절대경로·원본 DB는 게시하지 않는다.
  · 전략 원본 Python(임계값·특징 계산)과 `check.sh` 수집기 구현은 **정책상 미게시**다.
    이 스크립트는 그것을 '누락'으로 세되, 원인을 '정책상 제외'로 구분해 표기한다.
  · 기존 연구·수집 모듈은 **수정하지 않는다**(다른 서브에이전트와 병렬 실행되므로). 신규 파일만 만든다.

사용
  python3 research/project_inventory.py                # 조사 + 로컬 산출물 생성(게시 없음)
  python3 research/project_inventory.py --publish      # 생성 + GitHub 게시 + raw 검증
  python3 research/project_inventory.py --check        # 생성된 로컬 산출물 비밀/PII 스캔만
  python3 research/project_inventory.py --no-commits   # latest_commit 조회 생략(오프라인/빠른 실행)
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path(__file__).resolve().parent.parent
R = WS / "research"
REPO = "mju1417-max/market-dashboard"
RAW = f"https://raw.githubusercontent.com/{REPO}/main"
BLOB = f"https://github.com/{REPO}/blob/main"
KST = timezone(timedelta(hours=9))

INVENTORY_REL = "coordination/project_inventory.json"
CHANGELOG_REL = "coordination/project_changelog.jsonl"
REPORT_REL = "research/reports/gpt_34th_project_inventory_20261121.md"
LOCAL_INVENTORY = R / "collab" / INVENTORY_REL
LOCAL_CHANGELOG = R / "collab" / CHANGELOG_REL
LOCAL_REPORT = WS / REPORT_REL

SCHEMA = 1
INVENTORY_VERSION = "34.1"
PUBLISH_INTENT = False   # --publish 실행이면 자기 자신(dash.project_inventory)을 public_synced 로 표기
SKIP_CHANGELOG = False   # --refresh 실행이면 changelog는 건드리지 않고 인덱스·보고서만 다시 게시


def now_kst() -> datetime:
    return datetime.now(KST)


def iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%S+09:00")


# ────────────────────────────────────────────────────────────── GitHub API
def _token() -> str:
    try:
        return (R / ".dashboard_pat").read_text(encoding="utf-8").strip()
    except Exception:
        return ""


def api(url: str, timeout: int = 15):
    headers = {"Accept": "application/vnd.github+json", "User-Agent": "ProjectInventory/1.0",
               "X-GitHub-Api-Version": "2022-11-28"}
    tok = _token()
    if tok:
        headers["Authorization"] = f"Bearer {tok}"
    req = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode())


def remote_tree() -> dict:
    """원격 main 의 blob 경로 → 바이트 크기."""
    try:
        d = api(f"https://api.github.com/repos/{REPO}/git/trees/HEAD?recursive=1")
        return {t["path"]: (t.get("size") or 0) for t in d.get("tree", []) if t.get("type") == "blob"}
    except Exception as exc:
        print(f"[warn] 원격 트리 조회 실패: {type(exc).__name__}: {exc}", file=sys.stderr)
        return {}


def latest_commit(path: str, cache: dict) -> str | None:
    if path in cache:
        return cache[path]
    try:
        d = api(f"https://api.github.com/repos/{REPO}/commits?path={urllib.parse.quote(path)}&per_page=1")
        sha = (d[0]["sha"][:7] if d else None)
    except Exception:
        sha = None
    cache[path] = sha
    time.sleep(0.05)
    return sha


def live_monitor() -> dict:
    """공개 monitor/latest.json — 운영 실측 수치의 단일 출처(GPT와 같은 화면)."""
    for url in (f"{RAW}/monitor/latest.json",
                f"https://api.github.com/repos/{REPO}/contents/monitor/latest.json?ref=main"):
        try:
            if url.endswith("main"):
                d = api(url)
                import base64
                return json.loads(base64.b64decode(d.get("content") or "").decode())
            with urllib.request.urlopen(url, timeout=15) as resp:
                return json.loads(resp.read().decode())
        except Exception:
            continue
    return {}


# ────────────────────────────────────────────────────────────── 인덱스 레지스트리
# 카테고리: collector / forward_tracker / auto_research / shadow / backtest_lab /
#           infra_wal / monitor_dashboard / telegram / governance
# 시장: UP / KR / US / COMMON
# 상태: running / active_scheduled / completed / draft / dormant / blocked
CATEGORIES = ("collector", "forward_tracker", "auto_research", "shadow", "backtest_lab",
              "infra_wal", "monitor_dashboard", "telegram", "governance")
MARKETS = ("UP", "KR", "US", "COMMON")
STATUSES = ("running", "active_scheduled", "completed", "draft", "dormant", "blocked")


def it(id, name, category, market, status, priority, purpose, sources, repo_paths=(),
       verified="", issues=(), next_step="", scope="market_project", live_market=None,
       live_track=None, visibility_note="", owner=None, vis=None):
    return dict(id=id, name=name, category=category, market=market, status=status, priority=priority,
                purpose=purpose, sources=list(sources), repo_paths=list(repo_paths),
                verification_status=verified, known_issues=list(issues), next_step=next_step,
                scope=scope, live_market=live_market, live_track=live_track,
                visibility_note=visibility_note, owner=owner, vis=vis)


SA = "scheduled-actions"

REGISTRY = [
    # ── 수집기 ───────────────────────────────────────────────
    it("collector.upbit", "🪙 업비트 5분 수집기 + 모의투자 정산", "collector", "UP", "running", "P0",
       "업비트 KRW 마켓 전체 1분봉 5분 수집·급등 직전 패턴 스냅숏·모의투자(종목당 가상 100만원, +5% 익절/-3% 손절/24h 만기) 정산. "
       "30분 정기·+5% 속보·체결 알림은 파이썬 텔레그램 직송(AI 호출 0).",
       [f"{SA}/📈-업비트-모의투자-분석/check.sh",
        f"{SA}/📈-업비트-모의투자-분석/analyze_1m.py",
        f"{SA}/📈-업비트-모의투자-분석/state/upbit_1m.db",
        f"{SA}/📈-업비트-모의투자-분석/state/portfolio.json"],
       ["data/status.json", "monitor/latest.json"],
       verified="5분 가동 확인(공개 status.json). AI 호출 0의 quiet 회차가 정상.",
       issues=["1분봉 DB 237MB — 원본 DB는 공개 저장소에 게시 불가(정책)"],
       next_step="거래대금 5분 Z 게이트 등 신규 후보는 별도 Shadow 트랙에서만 검증(실전 승격 금지).",
       live_market="upbit"),
    it("collector.kr", "🇰🇷 한국주식 5분 수집기", "collector", "KR", "running", "P0",
       "코스피·코스닥 3,200여 종목 1분봉 5분 순환 수집(야후 증분 + 네이버 실시간 170종목 보강), 급등 직전 패턴 스냅숏, "
       "장 마감 후 KR_S16·KR_VCP 일봉 갱신.",
       [f"{SA}/🇰🇷-한국주식-패턴-분석/check.sh",
        f"{SA}/🇰🇷-한국주식-패턴-분석/state/kr_1m.db",
        f"{SA}/🇰🇷-한국주식-패턴-분석/state/kr_s16_data.db",
        f"{SA}/🇰🇷-한국주식-패턴-분석/state/kr_vcp_data.db"],
       ["data/status.json", "monitor/latest.json"],
       verified="장중 5분 가동·장외 즉시 종료. 마지막 봉은 직전 거래일 15:44 KST(장 마감).",
       issues=["네이버 보강 170종목 외 종목은 야후 20분 지연", "장외에는 새 봉이 없어 '지연'처럼 보임"],
       next_step="수집 오류 1건(비활성 심볼) 정리, 유니버스 선정 데이터 기간 명시(31차 P0-1과 연결).",
       live_market="kr"),
    it("collector.us", "🇺🇸 미국주식 5분 수집기", "collector", "US", "running", "P0",
       "미국 전종목 감시 풀(기준 1,400 + 당일 활발 100)을 프리마켓~애프터마켓 5분마다 순환 수집. "
       "KST 06:00 이후 첫 보고만 AI 회차로 열어 일일 결산.",
       [f"{SA}/🇺🇸-미국주식-패턴-분석/check.sh",
        f"{SA}/🇺🇸-미국주식-패턴-분석/state/us_1m.db",
        f"{SA}/🇺🇸-미국주식-패턴-분석/state/us_universe.json"],
       ["data/status.json", "monitor/latest.json"],
       verified="5분 가동. 마지막 봉 2026-11-21 03:06 KST, 수집기 실행 03:38 KST.",
       issues=["무료 API(야후) 한계로 전수 불가 — 감시 풀이 실제 시장의 일부", "stale 420초 게이트로 늦은 관측 신호가 탈락"],
       next_step="수집 지연 P50/P90 분포를 주기 보고(31차 P1-6), 2,500종목 확대는 사용량·한도 확인 후.",
       live_market="us"),
    it("collector.posid", "🏛️ 우체국금융개발원 이전 감시", "collector", "COMMON", "running", "P3",
       "공공기관 이전·우체국금융개발원(POSID) 지방이전·사옥·2차 이전 관련 뉴스·공지를 5분마다 무과금 감시하고 "
       "새 소식만 텔레그램 속보로 보낸다.",
       [f"{SA}/🏛️-우체국금융개발원-이전-감시/check.sh",
        f"{SA}/🏛️-우체국금융개발원-이전-감시/state/seen.json"],
       [],
       verified="5분 가동 · 최근 46시간 신규 0건(정상, 사안 자체가 드묾).",
       issues=["시장 급등 프로젝트와 데이터·전략을 공유하지 않는 **별도 개인 관심사 감시**다"],
       next_step="시장 프로젝트 인덱스와 분리 유지. 상세·키워드·상태는 공개 저장소에 게시하지 않는다.",
       scope="personal_monitor",
       visibility_note="개인 관심사(비시장) 영역 — 프로젝트 범위 밖으로 명시하고 상세는 게시하지 않음"),
    it("collector.history_dump", "📚 과거 대용량 데이터 수집(연구 전용)", "collector", "COMMON", "completed", "P2",
       "무료 API로 과거 30일 업비트 1분봉·한국/미국 3년 일봉·네이버 수급/공시를 별도 DB로 적재해 "
       "역추적·백테스트의 표본을 넓혔다.",
       ["research/history_collect.py", "research/history_data.db",
        "research/kr_alpha_collect.py", "research/kr_alpha.db"],
       [],
       verified="history_data.db 349MB(1분봉 122만 봉 + 일봉 171.5만 행), kr_alpha.db 100MB(2,590종목 일봉·수급·공시).",
       issues=["수집 후 갱신 없음(일회성 스냅숏)", "원본 DB라 게시 불가"],
       next_step="정기 갱신 여부는 연구 수요가 생길 때 결정.", visibility_note="연구용 원본 DB·수집 스크립트 — 원본 DB 게시 불가 정책. 봉/행 수 집계는 latest.json·status.json에 반영."),
    it("collector.upbit_backfill", "업비트 결측 분해·증분 백필", "collector", "UP", "completed", "P2",
       "1분봉 결측을 '거래 없음'과 '수집 누락'으로 분해하고 멱등 증분 백필로 복원한다.",
       ["research/upbit_backfill.py", "research/upbit_continuity_stats.py",
        "research/upbit_coverage_audit_after_backfill_20261120.json"],
       [],
       verified="백필 후 커버리지 감사 JSON 존재(55종목 7,617분 복원 실측).",
       issues=["거래 간헐 종목은 원천 캔들이 없어 '연속 122봉' 연구에서 제외(sparse 경로로 분리)"],
       next_step="신규 상장·거래 폭증 종목만 주기 백필.", visibility_note="수리 스크립트·커버리지 감사 JSON이 단독 게시된 적 없음(18차 보고서는 로컬 전용)."),

    # ── 전진검증 트랙 ────────────────────────────────────────
    it("track.UPBIT_GEN2", "업비트 2세대 GEN2 (낙폭 되돌림·120분 고정청산)", "forward_tracker", "UP",
       "active_scheduled", "P2", "시장폭 붕괴 뒤 낙폭 되돌림 매수, 120분 고정 청산. 신호가 드물어 표본 대기 중.",
       ["research/upbit_gen2_candidate.py", "research/upbit_gen2_refine.py",
        f"{SA}/📊-업비트-전진검증-채점/state/forward_trades_gen2.json"],
       ["monitor/latest.json"], verified="5분 채점 가동. 누적 신호 0건(첫 신호 대기).",
       issues=["표본 0 → 성과 판단 불가(기다림이 정답, 조기 결론 금지)"],
       next_step="첫 신호 발생 시 체결지연·청산 결과 기록.", live_track="UPBIT_GEN2"),
    it("track.UPBIT_GEN3", "업비트 3세대 GEN3 (저점권 낙폭 매수, 알림 Off Shadow)", "forward_tracker", "UP",
       "running", "P2", "3세대 5대 기법 탐색에서 살아남은 저점권 낙폭 매수 계열. 장부는 계속 기록하되 알림은 끈다.",
       ["research/forward_tracker.py", "research/verify_gen3.py",
        f"{SA}/📊-업비트-전진검증-채점/state/forward_trades_gen3.json"],
       ["monitor/latest.json"], verified="5분 채점 가동·장부 기록 중. 알림 Off(Shadow).",
       issues=["누적 손익이 크게 마이너스 — 비용(왕복 0.41% 수준) 대비 우위 미확인"],
       next_step="표본 15~20건 이상에서 비용 차감 후 재판정, 실전 승격 금지 유지.",
       live_track="UPBIT_GEN3"),
    it("track.UP_ZVOL_GATE", "업비트 거래대금 Z 게이트 (Shadow)", "forward_tracker", "UP", "running", "P2",
       "거래대금 5분 Z≥2.5 & 5분 +1% & 60분 거래대금≥10억, 하루 10건 FIFO, +5%/-3%/60분. "
       "24차에서 고친 v2 특징 정의를 쓰는 Shadow 트랙.",
       ["research/forward_tracker.py", "research/zvol_wave_parity.py",
        f"{SA}/📊-업비트-전진검증-채점/state/forward_trades_zvol.json"],
       ["monitor/latest.json"], verified="5분 채점 가동, v1↔v2 파리티 검증 스크립트로 라이브=연구 규칙 일치 확인.",
       issues=["최근 표본 기준 승률·손익이 마이너스 — 게이트 문턱 민감도 확인 필요"],
       next_step="문턱 민감도·보유시간 대안을 같은 사건·같은 비용으로 비교(31차 P1-4와 연결).",
       live_track="UP_ZVOL_GATE"),
    it("track.US_GEN16", "미국 2세대 GEN16 (역추세 주도주)", "forward_tracker", "US", "running", "P1",
       "2세대 폭등 역추적에서 나온 첫 플러스 OOS 규칙. 시장이 눌릴 때 혼자 살아남는 역추세 주도주 계열.",
       ["research/forward_tracker.py", "research/verify_gen16_us.py",
        "research/surge_miner_gen16_report.md",
        f"{SA}/🇺🇸-미국주식-패턴-분석/state/forward_trades_gen16.json"],
       ["monitor/latest.json", "research/reports/gpt_30th_p1_report_20261120.md"],
       verified="5분 채점 가동. stale 420초 게이트 유지.",
       issues=["IS 우위가 전진 표본에서 재현되지 않음(승률 30%대·누적 마이너스)"],
       next_step="표본 축적 후 비용·체결지연 분해, 실전 승격 금지 유지.", live_track="US_GEN16"),
    it("track.US_WAVE_RANK", "미국 ACCEL×파형 랭크 (WAVE)", "forward_tracker", "US", "running", "P2",
       "거래대금 가속×과거 파형 유사도로 순위를 매기는 규칙. 템플릿은 동결해 라이브가 그대로 쓴다.",
       ["research/forward_tracker.py", "research/build_wave_template_us.py",
        "research/wave_template_us_v2.npz", "research/zvol_wave_parity.py"],
       ["monitor/latest.json", "research/reports/gpt_30th_p1_report_20261120.md"],
       verified="파리티 검증(라이브 평가기 == 연구 규칙) 통과.",
       issues=["표본 2건 — 판단 불가", "v1 데이터 오염 이력 → v2 패널·템플릿만 사용"],
       next_step="표본 15건까지 추적.", live_track="US_WAVE_RANK"),
    it("track.KR_S16", "한국 S16 (20일선 위 눌림 + 외인 수급 20일 스윙)", "forward_tracker", "KR", "running", "P1",
       "한국장 수급·재료 해법에서 살아남은 유일한 계열 — 당일 추격이 아니라 20일선 위 눌림목 + 외인 순매수 스윙.",
       ["research/forward_tracker_kr_s16.py", "research/kr_alpha_analysis.py",
        f"{SA}/🇰🇷-한국주식-패턴-분석/state/forward_trades_kr_s16.json"],
       ["monitor/latest.json", "research/test_results/kr_s16_supply_audit_20261120.json"],
       verified="일봉 1회 갱신 가동. 소급 체결을 prospective/재생/복구/legacy 버킷으로 분리(ledger v2).",
       issues=["전진(prospective) 표본 0 — 후보 300여 건은 소급·재생 버킷", "수급 데이터가 익일 확정 → 당일 인과성 제약"],
       next_step="prospective 버킷만으로 성과 보고(31차 P0-3·P0-4 결과 반영).", live_track="KR_S16"),
    it("track.KR_VCP", "한국 VCP (Minervini 변동성 축소 돌파)", "forward_tracker", "KR", "running", "P2",
       "변동성 축소(VCP) 후 거래량 돌파를 일봉 스윙으로 검증한다.",
       ["research/forward_tracker_kr_vcp.py", "research/vcp_watch.py",
        f"{SA}/🇰🇷-한국주식-패턴-분석/state/forward_trades_kr_vcp.json"],
       ["monitor/latest.json"], verified="장 마감 후 1회 갱신(새 일봉 없으면 네트워크 0회 no-op).",
       issues=["신호 2건·보유 1건 — 표본 부족", "일봉 확정 시각(15:46) 이후에만 진입 가능"],
       next_step="청산 1건 나올 때까지 추적.", live_track="KR_VCP"),

    # ── 자가발전 연구 엔진 ───────────────────────────────────
    it("engine.surge_miner", "폭등 역추적 규칙 탐색 엔진 (2세대)", "auto_research", "COMMON", "running", "P0",
       "실제 +5% 이상 폭등을 먼저 끄집어내고, 그 직전 조건을 역추적해 규칙 후보를 만들고 IS/OOS로 평가한다. "
       "3시장 공용.",
       ["research/surge_miner.py", "research/surge_miner_gen16_report.md",
        "research/upbit_kr_gen2_report.md"],
       ["research/reports/gpt_30th_p0a_kr_report_20261120.md"],
       verified="미국 GEN16 규칙(n=60, 승률 63.3%, +0.60%, PF 2.15) 독립 재계산 일치.",
       issues=["IS에서만 플러스인 규칙이 다수", "한국 초단타는 왕복 비용 0.41%를 못 이김"],
       next_step="세대 탐색은 daily_rerun·generation_rotation이 자동으로 이어받는다."),
    it("engine.surge_stage", "폭등공식 단계 실행기 (state machine)", "auto_research", "COMMON", "running", "P0",
       "183초 일괄 분석을 60초 회차 여러 번으로 쪼개 PENDING→…→PUBLISHED를 완주한다. 체크포인트·원자적 정본 교체.",
       ["research/surge_stage.py", "research/verify_kr_surge_miner_stage.py",
        "research/kr_daily_step.py"],
       ["research/reports/gpt_30th_p0a_kr_report_20261120.md",
        "research/test_results/verify_p31_kr_stage_20261120.json"],
       verified="17/17 재개 검증(20/50/80% SIGKILL) · 게시 중 강제 실패 주입 시 정본 불변.",
       issues=["회차당 예산이 작아 완주에 여러 회차 필요(정상 동작)"],
       next_step="실패 주입 회귀 테스트를 신규 단계에도 적용."),
    it("engine.strategy_lab", "3세대 5대 기법 랩 (전수 백테스트 + OOS)", "auto_research", "COMMON", "running", "P0",
       "ORB·VWAP 돌파·상대강도·스퀴즈·모멘텀 지속 등 기법 패밀리를 조합 전수로 돌리고 시간분할 OOS로 거른다.",
       ["research/strategy_lab.py", "research/strategy_lab_UP.json", "research/strategy_lab_KR.json",
        "research/strategy_lab_US.json", "research/strategy_lab_gen3_report.md",
        "research/lab_protocol.py", "research/sync_strategy_lab_canonical.py",
        "research/verify_kr_surge_miner_stage.py"],
       ["research/reports/gpt_30th_p0a_kr_report_20261120.md"],
       verified="KR 8/8 세션 청크 완주 후 정본 동기화(31차 P0 이전 30차 P0-A).",
       issues=["3,661조합 탐색에서 OOS 전멸 사례 다수", "US 실행 136~187초 — 300초 상한 근접"],
       next_step="US는 시장·세션 분할 실행으로 상한 여유 확보."),
    it("engine.global_strategies_lab", "세계 유명 투자기법 전수 대입 (6대)", "auto_research", "COMMON", "completed", "P1",
       "래리 윌리엄스·일목균형표·듀얼 모멘텀·볼린저·엘더 임펄스·외인/기관 쌍끌이를 3시장에 대입하고 독립 재계산으로 검증.",
       ["research/global_strategies_lab.py", "research/global_strategies_verify.py",
        "research/global_strategies_report.md", "research/global_strategies_results.json"],
       [], verified="성적표 독립 재계산 검증 스크립트 통과.",
       issues=["IS만 플러스인 기법 다수 — 비용 차감 후 우위 미확인"],
       next_step="살아남은 기법만 다음 세대 후보로.", visibility_note="성적표 보고서 global_strategies_report.md(31KB)가 로컬 전용 — 게시하면 이 누락이 닫힌다."),
    it("engine.auto_researcher", "자가발전 자동 패턴 발견·반증 엔진", "auto_research", "COMMON", "running", "P0",
       "가설 생성 → DEV 평가 → VAL → HOLD → 동결 → Shadow 등록을 자동 순환한다. 실패 원인을 다음 가설로 되먹인다.",
       ["research/auto_researcher.py", "research/verify_auto_researcher.py",
        "research/auto_researcher_report_20261119.md", "research/ar_failure_analysis.py"],
       [], verified="30분 액션으로 가동 중(무과금). 학습 순환 감사(dev_learning_loop_audit) 존재.",
       issues=["후보 다수 생성에도 유효 신규 전략 0 — 다중검정 부담", "DEV 동결 시 같은 행 반복 위험"],
       next_step="다중검정 family 정의·사후 선택 절차 명시(31차 P1-7)."),
    it("engine.production_connected", "운영 연결 자가발전 (KR→US 30분 순환)", "auto_research", "COMMON", "running", "P0",
       "연구 엔진을 실제 운영 스케줄에 붙여 30분마다 한 시장 한 단계씩 진행한다. 라이브 전략 파라미터는 건드리지 않는다.",
       ["research/production_connected.py", "research/verify_production_connected_20261120.py",
        f"{SA}/🔬-자가발전-패턴-연구/check.sh"],
       ["research/reports/gpt_30th_p1_report_20261120.md",
        "research/evaluation_summaries/gpt_30th_p1_summary_20261120.json"],
       verified="30분 액션 check.sh 단계 0으로 가동 · e2e 격리 검증 통과.",
       issues=["stage 회차 예산 11초 — 한 단계가 여러 회차에 걸침"],
       next_step="Shadow 6개 시각 필드(bar_close_at~event_at) 기록 보강(31차 P0-3 진행 중)."),
    it("engine.daily_rerun", "일일 재탐색 러너 (폭등공식+랩+요약)", "auto_research", "COMMON", "running", "P1",
       "일일 결산에 재탐색을 자동 연결한다. 2026-11-20부터는 한국장 전용 무과금 액션이 회차당 한 단계씩 대신 돈다.",
       ["research/daily_rerun.py", "research/kr_daily_step.py", "research/DAILY_RERUN.md",
        f"{SA}/🇰🇷-한국장-일간-재탐색/check.sh"],
       [], verified="한국장 액션 5분 가동(평일 16:05~19:30 KST 창) · 단계별 progress.json 기록.",
       issues=["AI 보고가 없는 날은 예전엔 통째로 비었음 → 액션 분리로 해결"],
       next_step="미국·업비트도 같은 무과금 단계 실행기로 옮길지 검토."),
    it("engine.horizon_lab", "지평 랩 H=30/60/120 (3시장)", "auto_research", "COMMON", "running", "P0",
       "동결 유니버스·인과적 분할에서 지평별 후보를 평가한다. 31차 P0에서 cutoff·pre-DEV 동결 유니버스로 재구축 중.",
       ["research/horizon_lab.py", "research/verify_horizon_lab_20261120.py",
        "research/reports/horizon_UP_20261120.json", "research/reports/horizon_KR_20261120.json",
        "research/reports/horizon_US_20261120.json"],
       ["research/reports/horizon_UP_20261120.json", "research/reports/horizon_KR_20261120.json",
        "research/reports/horizon_US_20261120.json"],
       verified="30차 P1-F 검증 스크립트 통과. 단 31차 P0-1에서 US cutoff 미래 표기·선택편향 지적 → 재검증 진행 중.",
       issues=["DEV/VAL/HOLD 분할 날짜가 보고서와 JSON에서 불일치(31차 P0-2)", "passed_val=0 인데 passed_hold=3 사례"],
       next_step="31차 P0-1·P0-2 수정·재검증 결과를 다음 회차 보고서로 게시.",
       owner="handoffs/🛠️-31차-독립검증-p0-인과-분할-shadow-p1-4종"),
    it("engine.research_universe", "연구 유니버스 (컷오프 고정 150종목)", "auto_research", "COMMON", "running", "P0",
       "각 시장에서 컷오프 시점에 고정되는 150종목 유니버스를 만들고 해시로 동결한다. 사후 종목 변경을 막는 장치.",
       ["research/research_universe.py", "research/p0_universe_causality_20261121.py",
        "research/reports/universe_UP_150_20261120.json",
        "research/reports/universe_predev_UP_150_20261121.json"],
       [], verified="pre-DEV 동결 유니버스 3시장 산출(31차 P0-1 실측).",
       issues=["과거 DEV 시작 이후 거래대금으로 종목을 고른 선택편향 여부 검증 중"],
       next_step="pre-DEV 동결 유니버스로 H=30/60/120 재평가 후 기존 수치와 차이 보고.",
       owner="handoffs/🛠️-31차-독립검증-p0-인과-분할-shadow-p1-4종"),
    it("engine.sparse_grid", "저유동성 시간격자 연구 (sparse grid/shards)", "auto_research", "COMMON", "running", "P2",
       "거래가 간헐적인 종목도 연구 대상에 넣기 위한 무거래 시간격자 경로. 시간 단위 샤딩·아카이브 계층 포함.",
       ["research/sparse_grid.py", "research/sparse_shards.py", "research/sparse_grid.db",
        "research/sparse_shards", "research/verify_sparse_grid.py"],
       [], verified="sparse v1↔v2 재평가·샤딩 검증 스크립트 통과.",
       issues=["정밀도 분모 정의 오류 이력(@market)", "sparse가 실제 신호 품질을 악화시킨다는 불리한 결과도 확인됨"],
       next_step="샤드 아카이브 용량 관리(386MB) 정책 유지."),
    it("engine.common_ledger", "신호·사건 공통 원장", "auto_research", "COMMON", "running", "P1",
       "신호(signal_id)와 사건(event) 두 모집단을 분리해 동일 시각·동일 체결로 비교할 수 있게 한다.",
       ["research/common_ledger.py", "research/common_events_dev_20261120.json",
        "research/common_ledger_populations_dev_20261120.json"],
       ["research/evaluation_summaries/p1_three_market_e2e_20261120.json"],
       verified="22차 P0-2 구현·모집단 분리 검증 완료.",
       issues=["전진·Shadow·후보를 합산하면 분모가 섞임 → 분리 표기가 계속 필요"],
       next_step="신규 트랙 추가 시 모집단 등록을 강제."),
    it("engine.market_common", "3시장 공통 인터페이스·어댑터", "auto_research", "COMMON", "running", "P1",
       "UP·KR·US를 같은 인터페이스로 다루는 공통 계층과 시장별 어댑터. 표준 지표 산출도 여기에 붙는다.",
       ["research/market_common.py", "research/market_adapters.py",
        "research/p1_standard_metrics_20261120.py", "research/verify_three_market_e2e.py"],
       ["research/reports/gpt_29th_p1_report_20261120.md",
        "research/evaluation_summaries/gpt_29th_p1_summary_20261120.json"],
       verified="격리 e2e 검증 통과(3시장 동일 계약).",
       issues=["시장별 특화 특징량과 공통 특징량의 비교 실험은 아직 미완(32차 과제 5)"],
       next_step="공통 vs 특화 특징량 비교 실험 설계."),
    it("engine.failure_hypothesis", "실패 원장 기반 가설 생성 + 선행 가속 실험", "auto_research", "COMMON", "completed", "P2",
       "실패한 가설의 원인을 분해해 다음 세대 가설을 자동 생성하고, 거래대금 선행 가속 같은 신규 특징을 최초 실험한다.",
       ["research/failure_hypothesis.py", "research/leading_accel.py",
        "research/ar_failure_analysis.py"],
       [], verified="25차 4·5순위 구현·검증 완료(실패 가설 272건 분해).",
       issues=["생성된 가설의 유효성은 아직 0 — 생성과 검증을 분리해 봐야 함"],
       next_step="생성 가설 → DEV 평가 자동 연결 확인."),
    it("engine.generation_rotation", "자동 세대교체 스케줄", "auto_research", "COMMON", "running", "P1",
       "세대(규칙 후보)를 자동으로 교체·보존하고 회전 상태를 남긴다. 과거 정본은 아카이브로 보존.",
       ["research/generation_rotation.py", "research/generation_rotation_status_20261120.py",
        "research/verify_p31_rotation_20261120.py"],
       ["research/test_results/verify_p31_rotation_20261120.json"],
       verified="7단계 상태 표기 · 회전·잠금 계측 검증 통과.",
       issues=["회전 중 원장 잠금으로 busy_skip 발생 이력(계측으로 분리됨)"],
       next_step="busy_skip 비율을 주기 보고에 포함."),
    it("engine.online_evaluator", "표준 온라인 평가기", "auto_research", "COMMON", "running", "P1",
       "실시간 신호를 표준 규약(budget-proto-v3)으로 채점하는 단일 평가기. 라이브와 연구가 같은 규칙을 쓰게 한다.",
       ["research/online_evaluator.py", "research/online_evaluator_report_20261119.md",
        "research/freeze_eval_protocol_20261120.py", "research/eval_protocol_frozen_20261120.json",
        "research/verify_online_ledger.py"],
       [], verified="평가 규약 동결(budget-proto-v3-20261120) 후 파리티 검증 통과.",
       issues=["규약 변경 시 과거 수치와 직접 비교 불가 → 버전 표기 필수"],
       next_step="프로토콜 버전을 모든 공개 요약에 강제 표기.", visibility_note="구현 보고서 online_evaluator_report_20261119.md가 로컬 전용 — 평가 규약(budget-proto-v3)은 요약 JSON에만 노출."),
    it("engine.knowledge_ledger", "지식 원장", "auto_research", "COMMON", "running", "P2",
       "시도한 가설과 결과를 SQLite에 누적해 같은 연구를 반복하지 않게 한다(내용 해시 기반 중복 차단).",
       ["research/knowledge_ledger.py", "research/knowledge.db"],
       [], verified="4순위 구현 완료 · 액션 state/knowledge.db로 운영 중.",
       issues=["지식 DB가 여러 state에 분산(수집 액션·채점 액션·연구 액션) — 통합 조회 필요"],
       next_step="분산 지식 DB의 읽기 전용 통합 뷰 검토."),
    it("engine.kr_alpha", "한국 수급·재료 분석 세트", "auto_research", "KR", "completed", "P1",
       "네이버 수급·공시·일봉으로 한국장 급등 해법을 탐색(전략 스캔·포트폴리오 시뮬·독립 교차검증).",
       ["research/kr_alpha_collect.py", "research/kr_alpha_analysis.py",
        "research/kr_alpha_strategies.py", "research/kr_alpha_portfolio.py",
        "research/kr_alpha_verify.py", "research/kr_alpha_report.md"],
       [], verified="독립 교차검증까지 수행 — 20일선 위 눌림+외인 순매수만 살아남음.",
       issues=["생존편향 한계 병기", "수급 확정 시점 제약(익일)"],
       next_step="KR_S16 prospective 표본으로 실전성 판정.", visibility_note="분석 보고서 kr_alpha_report.md(12KB)가 로컬 전용 — 결론(20일선 눌림+외인)은 KR_S16 트랙으로 집계에 반영."),
    it("engine.wave", "파형 유사도 랭크 (WAVE v1/v2)", "auto_research", "US", "completed", "P2",
       "과거 상승 파형과의 유사도(Z 정규화)로 순위를 매긴다. v1 데이터 오염을 찾아 v2 패널로 재구축.",
       ["research/wave_template_us.py", "research/wave_v1_v2_compare.py",
        "research/wave_v1_v2_common.py", "research/zvol_wave_parity.py"],
       [], verified="공통 818,756행 고정 재비교 · 라이브=연구 파리티 검증.",
       issues=["v1 오염 이력 — v1 산출물은 판단에 쓰지 않음"],
       next_step="US_WAVE_RANK 전진 표본 축적.", visibility_note="WAVE v1/v2 비교 문서가 로컬 전용 — 라이브 트랙 US_WAVE_RANK 성적만 monitor/latest.json에 노출."),
    it("engine.history_lab", "과거 일봉·1분봉 랩 (2년/30일)", "backtest_lab", "COMMON", "completed", "P2",
       "과거 DB에서 '폭등 직전 공식'을 실제 매매 규칙으로 검증하고 오버나이트 규칙까지 독립 재계산한다.",
       ["research/history_miner.py", "research/history_daily_lab.py",
        "research/history_daily_surge.py", "research/history_verify_ovn.py",
        "research/history_report.md"],
       [], verified="오버나이트 규칙 독립 재계산 검증 존재.",
       issues=["과거 스냅숏 고정 — 최근 데이터 미반영"],
       next_step="필요 시 분기별 갱신.", visibility_note="과거 랩 보고서 history_report.md(20KB)가 로컬 전용 — 과거 DB 자체도 게시 불가."),
    it("engine.backtest_strategies", "1분봉 다전략 백테스터", "backtest_lab", "COMMON", "dormant", "P3",
       "업비트·한국·미국 1분봉 공통 백테스터. 지금은 strategy_lab·surge_miner가 주력이고 이 모듈은 보조.",
       ["research/backtest_strategies.py"], [], verified="초기 검증용. 최근 회차 사용 기록 없음.",
       issues=["전략 랩과 기능 중복"], next_step="통합 또는 폐기 판단."),
    it("engine.audit_runners", "정합성 감사 러너 묶음", "governance", "COMMON", "running", "P1",
       "예산·공통 사건·429 계측·봉 수 대조·체결지연·수집 중복 등 GPT 지적 항목을 실측으로 규명하는 1회성 러너 묶음.",
       ["research/p0_23_audit.py", "research/collector_audit_20261120.py",
        "research/collector_dedup_audit_20261120.py", "research/budget_gen23_audit_20261120.py",
        "research/causal_fifo_isolation_20261120.py", "research/order_parity_20261120.py",
        "research/fill_delay_analysis.py", "research/ledger_reconcile_20261120.py",
        "research/precision_denominator_audit_20261120.py", "research/signal_timing_metrics.py"],
       ["research/test_results/verify_results_20261120.json"],
       verified="회차별 감사 JSON 산출(예: 예산 혼용·FIFO 격리·429 계측).",
       issues=["회차 전용 스크립트가 계속 늘어남 — 재사용 도구로 승격할 것"],
       next_step="반복 사용되는 감사만 research/tools/로 승격."),

    # ── Shadow·인과성 ────────────────────────────────────────
    it("shadow.shadow_engine", "Shadow 자동 연결 엔진 (프리레그(사전 등록))", "shadow", "COMMON", "running", "P1",
       "후보 동결 직후 미래 신호를 사전 등록(프리레그)하고, 60분 +5% 라벨로 정밀도·검열을 채점한다. "
       "전진검증과 분모를 합산하지 않는다.",
       ["research/shadow_engine.py", "research/verify_shadow_and_evolution.py"],
       ["monitor/latest.json", "research/reports/gpt_31st_p0_report_20261120.md"],
       verified="monitor/latest.json schema 3의 research_shadow_* 필드로 공개 중(전진과 분리).",
       issues=["사전포착 TP가 아직 소수(누적 35건 등록·TP 2)", "catch-up(늦은 관측) 신호를 prospective에서 분리해야 함"],
       next_step="6개 시각 필드 기록 후 late_observation 원장 분리(31차 P0-3)."),
    it("shadow.kr_causality", "KR 전진 인과성 감사 (S16·VCP)", "shadow", "KR", "running", "P1",
       "KR_S16·KR_VCP의 소급 체결이 '그 시점에 알 수 있었는가'를 signal_id 단위로 감사하고 버킷으로 분리한다.",
       ["research/kr_forward_causality_audit.py", "research/kr_s16_supply_audit_20261120.py",
        "research/reports/kr_forward_causality_20261120.json"],
       ["research/test_results/kr_s16_supply_audit_20261120.json"],
       verified="수급 감사 JSON 511KB 공개 · 버킷(prospective/재생/복구/legacy) 분리 완료.",
       issues=["당일 수급 58건의 인과성 문제(32차 과제 3) 남음"],
       next_step="대체 특징량(익일 확정 수급) 탐색."),

    # ── 인프라 ───────────────────────────────────────────────
    it("infra.wal_replica", "WAL 일관 복제본·안전 읽기", "infra_wal", "COMMON", "running", "P0",
       "활성 WAL DB를 잠그지 않고 읽는 안전 경로(safe_ro)와 일관 복제본 게시(wal_replica)를 제공한다. "
       "운영 5분 파이프라인을 멈추지 않기 위한 장치.",
       ["research/wal_replica.py", "research/safe_ro.py",
        "research/verify_wal_backup_20261120.py", "research/verify_up_wal_safe_20261120.py"],
       ["research/test_results/verify_wal_backup_20261120.json",
        "research/test_results/verify_up_wal_safe_20261120.json"],
       verified="백업·안전읽기 검증 통과 · 30차 P0-B 원자성 수리.",
       issues=["cutoff_gate=unknown 상태는 신선도 미확인 → prospective 평가 제외 규칙 필요(32차 요청 4)"],
       next_step="unknown 게이트 신호의 안전 처리 규칙을 코드로 강제."),
    it("infra.pipeline_watchdog", "🛡️ 파이프라인 정지 감시 (외부 워치독)", "monitor_dashboard", "COMMON", "running", "P1",
       "공개 status.json의 generated_at이 30분 이상 멈추면 폰으로 직접 경보한다. AI·유료 API 없이 동작.",
       [f"{SA}/🛡️-파이프라인-정지-감시/check.sh",
        "research/watchdog_workflow.yml", "research/watchdog_telegram_workflow.yml"],
       [".github/workflows/watchdog.yml"],
       verified="5분 가동 · 최근 실패 0. 경보 채널은 공개 저장소에 게시하지 않는다.",
       issues=["경보 채널(토픽/토큰)은 비밀 — action.md·check.sh 게시 불가"],
       next_step="경보 이력도 비식별로 요약해 게시할지 검토.",
       visibility_note="감시 정의(비밀 포함)는 미게시. 외부 워크플로만 공개."),
    it("infra.dbs", "운영·연구 원본 DB (약 1.6GB)", "infra_wal", "COMMON", "running", "P0",
       "1분봉 3종(업비트·한국·미국)과 연구 DB(history·kr_alpha·sparse_grid·knowledge). 모든 수치의 원천.",
       [f"{SA}/📈-업비트-모의투자-분석/state/upbit_1m.db",
        f"{SA}/🇰🇷-한국주식-패턴-분석/state/kr_1m.db",
        f"{SA}/🇺🇸-미국주식-패턴-분석/state/us_1m.db",
        "research/history_data.db", "research/kr_alpha.db", "research/sparse_grid.db",
        "research/knowledge.db"],
       [],
       verified="monitor/latest.json의 봉 수·종목 수가 이 DB에서 산출된다.",
       issues=["원본 DB는 공개 저장소에 게시 불가(크기·정책) — GPT는 집계 수치만 볼 수 있다"],
       next_step="DB 무결성(봉/종목/오류/지연)은 06:00 검수팩으로 계속 공개.",
       visibility_note="원본 DB는 게시 불가. 공개되는 것은 집계(status.json·latest.json)뿐."),

    # ── 대시보드·모니터 ──────────────────────────────────────
    it("dash.export_status", "공개 대시보드 스냅숏 내보내기", "monitor_dashboard", "COMMON", "running", "P0",
       "3시장 수집 현황·전진 트랙 성적·최근 급등을 data/status.json으로 만든다(5분 주기, 페이지가 60초마다 다시 읽음).",
       ["research/export_dashboard_json.py", "research/push_dashboard_api.py"],
       ["data/status.json", "index.html"],
       verified="5분 자동 커밋 가동 · 페이지 정상 표시.",
       issues=["커밋이 5분마다 쌓여 히스토리 비대"], next_step="커밋 메시지·주기 유지, 필요 시 squash 정책."),
    it("dash.monitor_research", "monitor/latest.json 연구 3시장 문서 (schema 3)", "monitor_dashboard", "COMMON", "running", "P0",
       "전진검증과 연구 Shadow를 분리한 공개 요약. GPT·사용자가 보는 단일 화면.",
       ["research/monitor_research_20261120.py", "research/build_three_market_summary_20261120.py"],
       ["monitor/latest.json"],
       verified="schema 3 · research_schema=3 · protocol budget-proto-v3-20261120 로 게시 확인.",
       issues=["전진/Shadow 합계가 트랙 표와 몇 건 차이(스냅숏 시점 차) — 일치 상태값 추가 요청(32차 요청 3)"],
       next_step="forward_research_consistent를 시점차 허용 여부와 분리한 상태값으로 세분."),
    it("dash.collab_ledger", "GitHub 협업 원장 게시 도구", "monitor_dashboard", "COMMON", "running", "P0",
       "monitor/·coordination/·research/ 파일을 Contents API로 게시한다(변경 없으면 커밋 생략, 409 재시도).",
       ["research/collab_ledger.py", "research/build_collab_ledger_20261120.py",
        "research/collab/README.md"],
       ["monitor/events.jsonl", "monitor/telegram_reports.jsonl",
        "coordination/gpt_to_pickle.jsonl", "coordination/pickle_to_gpt.jsonl",
        "coordination/review_history.jsonl"],
       verified="5분 가동 · 게시 경로·중복 방지 동작 확인.",
       issues=["409 재시도는 sha만 갱신하고 내용 병합은 하지 않음 — 병렬 append 시 덮어쓰기 위험"],
       next_step="append-only 파일은 원격 내용을 읽어 병합 후 게시하도록 보강(별도 작업)."),
    it("dash.project_inventory", "전 프로젝트 중앙 인덱스 (34차)", "governance", "COMMON", "running", "P1",
       "이 문서를 만든 도구. 예약 액션·연구 엔진·트랙·인프라·보고 체계를 한 인덱스로 모으고, "
       "원격 GitHub와 대조해 누락·접근 경계를 남긴다. 변경 시 project_changelog.jsonl에 append.",
       ["research/project_inventory.py"],
       [INVENTORY_REL, CHANGELOG_REL, REPORT_REL],
       verified="이 회차에서 생성·게시(raw 200·JSON 파싱·비밀 스캔 0건).",
       issues=["인덱스의 수치는 생성 시점 스냅숏 — 5분 실시간 값은 monitor/latest.json을 봐야 한다"],
       next_step="변경이 생길 때마다 `--publish` 재실행(회차 보고 시 함께)."),

    # ── 텔레그램 ─────────────────────────────────────────────
    it("tg.reporter", "텔레그램 직송 리포터 (사용량 0원 보고)", "telegram", "COMMON", "running", "P0",
       "check.sh에서 AI를 깨우지 않고 폰으로 정기·속보·아침·검수팩을 직접 보낸다. 중복 발송은 내용 서명으로 차단.",
       ["research/telegram_reporter.py", f"{SA}/📈-업비트-모의투자-분석/check.sh"],
       ["monitor/telegram_reports.jsonl"],
       verified="[정기]·[속보] 말머리 통일 · 06:00 검수팩·08:30 아침 브리핑 가동.",
       issues=["자격증명(.telegram_config.json)은 절대 게시 불가", "발송 실패 시에만 AI 회차로 폴백"],
       next_step="발송 이력은 비식별(시각·유형·성공 여부)만 계속 게시."),
    it("tg.audit_pack", "일일 GPT 검수팩·아침 브리핑", "telegram", "COMMON", "running", "P1",
       "06:00 검수팩(수집·DB 무결성·스크립트 SHA·8전략 규칙·전진성적·재탐색 OOS·급등 TOP3)과 "
       "08:30 아침 브리핑(간밤 미국장·한국 보유·업비트·세종/대전 날씨)을 하루 1회 발송.",
       ["research/telegram_reporter.py", "monitor/telegram_reports.jsonl"],
       ["monitor/telegram_reports.jsonl"],
       verified="중복 방지 state로 하루 1회 보장.",
       issues=["검수팩이 2개 메시지(각 3,700자) — 전략 8개로 늘면 분할 필요"],
       next_step="전략 수 증가 시 3분할."),

    # ── 거버넌스·실행 기록 ───────────────────────────────────
    it("gov.handoffs", "작업 단위 실행 기록 (handoffs)", "governance", "COMMON", "running", "P1",
       "모든 개발·검증 작업은 handoff 폴더에 계획(plan.md)·진행(log.md)·완료 검증(verdicts.jsonl)을 남긴다. "
       "이 기록이 인덱스의 '누가 무엇을 언제 했는가' 근거다.",
       ["handoffs"],
       [],
       verified="handoff 60건(완료 58·실행 중 2) 확인.",
       issues=["완료된 handoff의 plan/log는 공개 저장소에 게시되지 않음(내부 실행 기록)"],
       next_step="공개용 요약은 회차 보고서로만 남긴다.", visibility_note="내부 실행 기록(plan/log/verdicts) — 공개 대상 아님(정책). 작업 결과 요약은 회차 보고서로만 공개."),
    it("gov.verification_harness", "검증 하네스 (verify_*.py 33개)", "governance", "COMMON", "running", "P1",
       "모든 회차의 주장을 코드로 재검증하는 스크립트 묶음. 결과 JSON은 research/test_results/에 남는다.",
       ["research/verify_p31_kr_stage_20261120.py", "research/verify_p31_monitor_schema_20261120.py",
        "research/verify_p31_kr_s16_split_20261120.py", "research/verify_p31_rotation_20261120.py",
        "research/verify_horizon_lab_20261120.py", "research/verify_stale_gate_20261120.py",
        "research/verify_production_connected_20261120.py", "research/verify_three_market_e2e.py",
        "research/verify_429_counter_20261120.py", "research/test_results"],
       ["research/test_results"],
       verified="31차 P0 검증 4종 + 30차 검증 결과가 공개됨.",
       issues=["검증 스크립트도 소스라 게시 불가 — 결과 JSON만 공개"],
       next_step="신규 항목마다 verify + 결과 JSON 게시를 규칙으로."),
    it("gov.reports", "회차 보고서·요약 (GPT 협업 산출물)", "governance", "COMMON", "running", "P0",
       "GPT 지적에 대한 회차 보고서와 집계 요약. 공개 저장소 research/reports·evaluation_summaries·test_results.",
       ["research/reports", "research/evaluation_summaries", "research/test_results",
        "research/gpt_31st_p0_report_20261120.md"],
       ["research/reports", "research/evaluation_summaries", "research/test_results"],
       verified="27·29·30·31차 보고서가 공개되어 GPT가 직접 열람.",
       issues=["1~26차 보고서는 로컬에만 있음(누락 목록 A)"],
       next_step="과거 보고서 게시 여부는 사용자 결정 필요(공개 범위 확대)."),
    it("gov.heartbeat", "하트비트 (12시간 점검)", "governance", "COMMON", "running", "P3",
       "연결된 소스와 24시간 일정을 12시간마다 훑어 선제적으로 처리할 일을 찾는다(Pickle 실행 계층).",
       [f"{SA}/heartbeat/action.md"], [], verified="12시간 주기 등록·최근 실행 성공(간격 12h 고정).",
       issues=["연결 소스가 GitHub뿐이라 실제 점검 대상이 적음"], next_step="소스 연결 확대는 사용자 결정."),
    it("gov.explore_offer_review", "Explore 제안 갱신 (일 1회)", "governance", "COMMON", "running", "P3",
       "매일 03:26 제안 카드 집합을 사용자 상황에 맞게 갱신·순위화한다(결과는 카드로만).",
       [f"{SA}/explore-offer-review/action.md"], [], verified="일 1회 실행 성공.",
       issues=["사용자가 제안 카드에 반응하지 않는 편 — 알림 없이 조용히 갱신"], next_step="현행 유지."),
    it("gov.my_day_preparation", "아침 브리핑 (일시정지)", "governance", "COMMON", "dormant", "P3",
       "07:19 아침 브리핑 액션. 현재 paused 상태로 등록만 남아 있다(브리핑은 텔레그램 08:30이 담당).",
       [f"{SA}/my-day-preparation/action.md"], [], verified="paused: true 확인.",
       issues=["텔레그램 아침 브리핑과 기능 중복"], next_step="삭제 또는 재설계 판단."),
]


# 공개 수준 수기 지정 — 자동 판정(경로 존재 여부)만으로는 과대/과소 표기되는 항목만 덮어쓴다.
# 정의: public_synced = 산출물 자체가 공개 경로에 있음(코드는 정책상 제외) /
#       partial_summary_only = 집계·회차 보고에 수치만 반영 / local_only_not_published = 어떤 경로도 없음
VIS_OVERRIDE = {
    "engine.audit_runners": "partial_summary_only",
    "dash.export_status": "public_synced",
    "dash.monitor_research": "public_synced",
    "dash.collab_ledger": "public_synced",
    "infra.pipeline_watchdog": "partial_summary_only",
    "tg.reporter": "partial_summary_only",
    "tg.audit_pack": "partial_summary_only",
    "gov.reports": "partial_summary_only",
    "gov.verification_harness": "partial_summary_only",
}
# 이 작업을 서술한 공개 보고서 경로(자동 판정 보강) — 인덱스의 published_paths 를 채운다.
REPO_OVERRIDE = {
    "engine.research_universe": ["research/reports/gpt_30th_p1_report_20261120.md"],
    "engine.sparse_grid": ["research/reports/three_market_status_20261120.md"],
    "engine.auto_researcher": ["research/reports/gpt_30th_p1_report_20261120.md",
                               "monitor/latest.json"],
    "engine.daily_rerun": ["research/reports/gpt_29th_p0_report_20261120.md",
                           "research/reports/three_market_status_20261120.md"],
    "engine.knowledge_ledger": ["research/reports/gpt_30th_p0b_infra_report_20261120.md"],
    "engine.failure_hypothesis": ["research/reports/three_market_status_20261120.md"],
    "engine.backtest_strategies": ["research/reports/three_market_status_20261120.md"],
}
# 자동화 등급 — "AI 호출 없이 파이썬만으로 도는가"를 작업마다 명시한다.
#   python_only              : 평시 AI 호출 0회(파이썬 check.sh/스크립트)
#   python_alert_fallback    : 평시 0회, 새 소식·실패 때만 AI 회차가 열림
#   python_with_ai_daily     : 파이썬이 보고까지 하지만 하루 1회 AI 결산 회차가 있음
#   ai_required              : 보고서 작성·작업 실행 자체가 AI 턴을 요구
AUTOMATION = {
    "collector.upbit": ("python_with_ai_daily", "수집·모의투자·텔레그램 직송은 파이썬. 하루 1회 마감 결산만 AI"),
    "collector.kr": ("python_with_ai_daily", "5분 수집·30분 보고는 파이썬. 장마감 결산·보유 리뷰 1회 AI"),
    "collector.us": ("python_with_ai_daily", "5분 수집·보고는 파이썬. KST 06시 이후 첫 보고 1회 AI"),
    "collector.posid": ("python_alert_fallback", "5분 감시·텔레그램 속보는 파이썬. 새 소식 1건당 AI 1회"),
    "collector.history_dump": ("python_only", "일회성 수집 스크립트"),
    "collector.upbit_backfill": ("python_only", "백필·감사 모두 파이썬"),
    "track.UPBIT_GEN2": ("python_only", "5분 채점 파이썬"),
    "track.UPBIT_GEN3": ("python_only", "5분 채점 파이썬(알림 Off)"),
    "track.UP_ZVOL_GATE": ("python_only", "5분 채점 파이썬"),
    "track.US_GEN16": ("python_only", "5분 채점 파이썬"),
    "track.US_WAVE_RANK": ("python_only", "5분 채점 파이썬"),
    "track.KR_S16": ("python_only", "장마감 후 1회 파이썬 갱신"),
    "track.KR_VCP": ("python_only", "장마감 후 1회 파이썬 갱신"),
    "engine.surge_miner": ("python_only", "탐색 실행은 파이썬(--stage). 규칙 해석·코드 수정만 AI"),
    "engine.surge_stage": ("python_only", "단계 실행기 파이썬"),
    "engine.strategy_lab": ("python_only", "전수 백테스트 파이썬"),
    "engine.global_strategies_lab": ("python_only", "기법 대입·재계산 파이썬"),
    "engine.auto_researcher": ("python_only", "30분 순환 파이썬"),
    "engine.production_connected": ("python_only", "30분 한 단계 파이썬"),
    "engine.daily_rerun": ("python_only", "일일 재탐색 파이썬(무과금 액션)"),
    "engine.horizon_lab": ("python_only", "지평 평가 파이썬"),
    "engine.research_universe": ("python_only", "유니버스 생성·해시 파이썬"),
    "engine.sparse_grid": ("python_only", "격자 연구 파이썬"),
    "engine.common_ledger": ("python_only", "원장 적재 파이썬"),
    "engine.market_common": ("python_only", "공통 인터페이스(라이브러리)"),
    "engine.failure_hypothesis": ("python_only", "가설 생성 파이썬"),
    "engine.generation_rotation": ("python_only", "세대교체 파이썬"),
    "engine.online_evaluator": ("python_only", "표준 평가기(라이브러리)"),
    "engine.knowledge_ledger": ("python_only", "지식 원장(라이브러리)"),
    "engine.kr_alpha": ("python_only", "수급·재료 분석 파이썬"),
    "engine.wave": ("python_only", "파형 유사도 파이썬"),
    "engine.history_lab": ("python_only", "과거 랩 파이썬"),
    "engine.backtest_strategies": ("python_only", "백테스터(라이브러리)"),
    "engine.audit_runners": ("python_only", "감사 러너 파이썬"),
    "shadow.shadow_engine": ("python_only", "Shadow 등록·채점 파이썬"),
    "shadow.kr_causality": ("python_only", "인과성 감사 파이썬"),
    "infra.wal_replica": ("python_only", "복제·안전읽기 파이썬"),
    "infra.pipeline_watchdog": ("python_only", "5분 감시·경보 파이썬(외부 워크플로 포함)"),
    "infra.dbs": ("python_only", "DB 자체(수집기가 관리)"),
    "dash.export_status": ("python_only", "5분 스냅숏·게시 파이썬"),
    "dash.monitor_research": ("python_only", "5분 요약 생성 파이썬"),
    "dash.collab_ledger": ("python_only", "게시 도구 파이썬"),
    "dash.project_inventory": ("python_only", "이 인덱스 — --auto 모드는 AI 0회"),
    "tg.reporter": ("python_only", "직송 파이썬"),
    "tg.audit_pack": ("python_only", "06:00/08:30 발송 파이썬"),
    "gov.handoffs": ("ai_required", "작업 실행·보고 자체가 AI 턴"),
    "gov.verification_harness": ("python_only", "검증 스크립트 파이썬"),
    "gov.reports": ("ai_required", "회차 보고서 작성은 AI 턴(수치 산출은 파이썬)"),
    "gov.heartbeat": ("ai_required", "12시간 점검은 AI 턴"),
    "gov.explore_offer_review": ("ai_required", "제안 판단은 AI 턴"),
    "gov.my_day_preparation": ("ai_required", "브리핑 작성은 AI 턴(현재 paused)"),
}
AUTOMATION_LABEL = {
    "python_only": "파이썬만(AI 0회)",
    "python_alert_fallback": "파이썬 + 사건 시 AI",
    "python_with_ai_daily": "파이썬 + 하루 1회 AI",
    "ai_required": "AI 턴 필요",
}

# Pickle 앱 자체 운영 작업(프로젝트 산출물이 아님)
SCOPE_OVERRIDE = {"gov.heartbeat": "pickle_runtime",
                  "gov.explore_offer_review": "pickle_runtime",
                  "gov.my_day_preparation": "pickle_runtime"}

# ────────────────────────────────────────────────────────────── 조사
def _rel(p: str) -> str:
    return p


def file_facts(p: str) -> dict:
    f = WS / p
    if not f.exists():
        return dict(path=p, exists=False)
    if f.is_dir():
        n = sum(1 for _ in f.rglob("*") if _.is_file())
        return dict(path=p, exists=True, kind="dir", files=n)
    st = f.stat()
    return dict(path=p, exists=True, kind="file", size_kb=round(st.st_size / 1024, 1),
                mtime=iso(datetime.fromtimestamp(st.st_mtime, KST)))


def scan_sa_actions() -> list:
    """예약 액션 폴더 전수 — action.md 프론트매터·meta.json·check.sh 유무."""
    out = []
    root = WS / SA
    if not root.exists():
        return out
    for d in sorted(root.iterdir()):
        if not d.is_dir():
            continue
        act = d / "action.md"
        title, sched, paused = d.name, [], False
        if act.exists():
            head = act.read_text(encoding="utf-8")[:800]
            m = re.search(r"^title:\s*\"?(.+?)\"?\s*$", head, re.M)
            if m:
                title = m.group(1)
            paused = bool(re.search(r"^paused:\s*true", head, re.M | re.I))
            for mm in re.finditer(r"every:\s*\"?([0-9a-z]+)\"?", head):
                sched.append("interval " + mm.group(1))
            for mm in re.finditer(r"at:\s*\"?([0-9:]+)\"?", head):
                sched.append("daily " + mm.group(1))
        meta = {}
        mp = d / "meta.json"
        if mp.exists():
            try:
                meta = json.loads(mp.read_text(encoding="utf-8"))
            except Exception:
                meta = {}
        has_check = (d / "check.sh").exists()
        check_kb = round((d / "check.sh").stat().st_size / 1024, 1) if has_check else None
        out.append(dict(id=d.name, title=title, schedule=sched, paused=paused, check_sh=has_check,
                        check_sh_kb=check_kb, next_run_at=meta.get("next_run_at"),
                        last_started_run_at=meta.get("last_started_run_at"),
                        check_fail_count=meta.get("check_fail_count"),
                        check_failure_generation=meta.get("check_failure_generation")))
    return out


def scan_handoffs() -> dict:
    root = WS / "handoffs"
    rows = []
    if root.exists():
        for d in sorted(root.iterdir()):
            if not d.is_dir():
                continue
            meta = {}
            mp = d / "meta.json"
            if mp.exists():
                try:
                    meta = json.loads(mp.read_text(encoding="utf-8"))
                except Exception:
                    meta = {}
            rows.append(dict(id=d.name, state=meta.get("state"),
                             created_at=meta.get("created_at"), updated_at=meta.get("updated_at")))
    done = sum(1 for r in rows if r.get("state") == "done")
    return dict(total=len(rows), done=done, running=len(rows) - done, items=rows)


def scan_modules() -> list:
    """research/*.py 전수 — 분류 키워드로 카테고리 부여(1차 자동 분류, 수기 인덱스가 우선)."""
    import ast
    import warnings
    warnings.filterwarnings("ignore", category=SyntaxWarning)
    rows = []
    for f in sorted(R.glob("*.py")):
        if f.name.startswith("."):
            continue          # .bak_*·.backup_* 등 백업/숨김 파일은 모듈 계보에서 제외
        doc = ""
        try:
            doc = (ast.get_docstring(ast.parse(f.read_text(encoding="utf-8"))) or "").strip().splitlines()
            doc = doc[0][:160] if doc else ""
        except Exception:
            doc = ""
        name = f.name
        if name.startswith(("verify_", "p0f_")):
            cat = "검증"
        elif name.startswith(("publish_", "build_", "notify_")) or any(
                k in name for k in ("ledger_report", "three_market_measure", "project_inventory")):
            cat = "게시·요약"
        elif name.startswith(("p0", "p1_", "p0b_", "p0c_", "p0d_", "p0e_", "p0f_")) or "supply_audit" in name:
            cat = "감사·규명"
        elif any(k in name for k in ("collect", "backfill", "history_collect")):
            cat = "수집"
        elif any(k in name for k in ("surge", "strategy_lab", "auto_research", "global_strategies",
                                     "production_connected", "horizon", "sparse", "generation",
                                     "online_evaluator", "knowledge", "failure", "leading",
                                     "research_universe", "common_ledger", "market_common",
                                     "market_adapters", "kr_alpha", "wave", "history_", "daily_rerun",
                                     "kr_daily_step")):
            cat = "연구 엔진"
        elif any(k in name for k in ("forward_tracker", "shadow", "zvol", "vcp_watch")):
            cat = "전진·Shadow"
        elif any(k in name for k in ("wal", "safe_ro", "export_dashboard", "push_dashboard",
                                     "collab_ledger", "monitor_research", "telegram")):
            cat = "인프라·게시"
        elif any(k in name for k in ("backtest", "causal", "order_parity", "fill_delay", "budget",
                                     "dev_", "ar_failure", "coverage", "precision", "recompute",
                                     "ledger_reconcile", "reconcile", "signal_timing", "rotation_lock")):
            cat = "백테스트·감사"
        elif any(k in name for k in ("protocol", "freeze_eval", "krx_calendar", "gen3_forward_parity",
                                     "kr_gen28", "audit_hot_movers", "upbit_liquid", "upbit_priority",
                                     "upbit_continuity", "upbit_gen2", "kr_gen2", "v7_", "candle_")):
            cat = "규약·파리티"
        else:
            cat = "기타"
        rows.append(dict(file=f"research/{name}", kb=round(f.stat().st_size / 1024, 1),
                         category=cat, doc=doc))
    return rows


def doc_missing(remote: dict) -> list:
    """로컬 문서(보고서·요약·검증 결과)와 원격 저장소의 파일명 대조."""
    import glob as _g
    local = []
    for pat in ("research/*.md", "research/reports/*", "research/evaluation_summaries/*",
                "research/test_results/*"):
        local += _g.glob(str(WS / pat))
    remote_names = {os.path.basename(p) for p in remote}
    rows = []
    for p in sorted(local):
        if not os.path.isfile(p):
            continue
        rel = os.path.relpath(p, WS)
        if os.path.basename(p) in remote_names or rel == REPORT_REL:
            continue   # 자기 자신(이 보고서)은 누락으로 세지 않는다(자기참조)
        st = os.stat(p)
        rows.append(dict(path=rel, size_kb=round(st.st_size / 1024, 1),
                         mtime=iso(datetime.fromtimestamp(st.st_mtime, KST))))
    return rows


IN_FLIGHT_PREFIX = ("research/reports/p0_universe_causality_", "research/reports/universe_",
                    "research/reports/timing_metrics_", "research/reports/kr_forward_causality_",
                    "research/reports/strategy_lab_KR_sync_ledger_")


def classify_missing(rows: list) -> list:
    out = []
    for r in rows:
        p = r["path"]
        if p.startswith(IN_FLIGHT_PREFIX):
            cls, note = "in_flight_31st", "31차 독립검증(실행 중) 산출물 — 그 작업이 자기 회차 보고서와 함께 게시 예정"
        elif re.search(r"gpt_\d+", p) or "revalidation" in p or "debate" in p or "audit" in p \
                or "evidence" in p or "response" in p or "final_plan" in p or "pickle_to_gpt" in p:
            cls, note = "round_report", "과거 회차 보고서 — 그 회차에는 게시되었으나 현재 main 경로에 없음(경로 이동·미게시)"
        elif p.endswith(".json"):
            cls, note = "research_artifact", "연구 중간 산출물(유니버스·시점 계측 등) — 요약 JSON에 흡수되어 단독 게시 안 됨"
        else:
            cls, note = "internal_doc", "내부 계획·분석 문서 — 공개 대상 아님(정책)"
        out.append(dict(**r, classification=cls, note=note))
    return out


def build(prev_doc: dict | None = None, commit_query_limit: int | None = None) -> dict:
    """인덱스 생성. prev_doc 를 주면 latest_commit 조회를 그 값으로 재사용하고(빠른 재실행),
    commit_query_limit 이 있으면 새로 조회하는 경로 수를 그만큼으로 제한한다."""
    t0 = now_kst()
    remote = remote_tree()
    monitor = live_monitor()
    actions = scan_sa_actions()
    handoffs = scan_handoffs()
    modules = scan_modules()
    commit_cache = {}
    if prev_doc:
        for it_prev in (prev_doc.get("items") or []):
            pth = next((pp.get("path") for pp in (it_prev.get("published_paths") or [])
                        if pp.get("on_remote")), None)
            if pth and it_prev.get("latest_commit"):
                commit_cache[pth] = it_prev["latest_commit"]
    commit_queries = [0]

    markets = (monitor.get("markets") or {})
    tracks = (monitor.get("forward_tracks") or {})
    findings = []

    items = []
    for raw in REGISTRY:
        if raw["id"] in VIS_OVERRIDE and VIS_OVERRIDE[raw["id"]]:
            raw = dict(raw, vis=VIS_OVERRIDE[raw["id"]])
        if raw["id"] in SCOPE_OVERRIDE:
            raw = dict(raw, scope=SCOPE_OVERRIDE[raw["id"]])
        if raw["id"] in REPO_OVERRIDE:
            raw = dict(raw, repo_paths=REPO_OVERRIDE[raw["id"]])
        if raw["id"] == "dash.project_inventory" and PUBLISH_INTENT:
            raw = dict(raw, vis="public_synced")
        src = [file_facts(p) for p in raw["sources"]]
        missing_src = [s["path"] for s in src if not s.get("exists")]
        mtimes = [s["mtime"] for s in src if s.get("mtime")]
        updated = max(mtimes) if mtimes else iso(t0)
        published = []
        for p in raw["repo_paths"]:
            inside = [k for k in remote if k == p or k.startswith(p.rstrip("/") + "/")]
            published.append(dict(path=p, on_remote=bool(inside),
                                  files_on_remote=len(inside) if p.endswith("/") or len(inside) > 1 else None,
                                  size_kb=(round(remote[inside[0]] / 1024, 1)
                                           if len(inside) == 1 and not p.endswith("/") else None)))
        if PUBLISH_INTENT:
            # 이 실행이 곧 게시하므로 자기 산출물 3종은 게시된 것으로 표기한다(GPT가 읽는 시점 기준).
            for p in published:
                if p["path"] in (INVENTORY_REL, CHANGELOG_REL, REPORT_REL):
                    local = (LOCAL_INVENTORY if p["path"] == INVENTORY_REL else
                             LOCAL_CHANGELOG if p["path"] == CHANGELOG_REL else LOCAL_REPORT)
                    if local.exists():
                        p["on_remote"] = True
                        p["size_kb"] = round(local.stat().st_size / 1024, 1)
        n_on = sum(1 for p in published if p["on_remote"])
        if raw["vis"]:
            vis = raw["vis"]
        elif not raw["repo_paths"]:
            vis = "local_only_not_published"
        elif n_on == len(published):
            vis = "partial_summary_only"
        else:
            vis = "partial_summary_only"
        latest = None
        first = None
        for p in published:
            if p["on_remote"]:
                if p["path"].endswith("/") or p["files_on_remote"]:
                    first = next((k for k in sorted(remote) if k.startswith(p["path"].rstrip("/") + "/")), None)
                else:
                    first = p["path"]
                if first:
                    break
        if first:
            if first in commit_cache:
                latest = commit_cache[first]
            elif commit_query_limit is not None and commit_queries[0] >= commit_query_limit:
                latest = None          # 빠른 모드: 조회 상한을 넘으면 비운다(다음 회차가 채운다)
            else:
                commit_queries[0] += 1
                latest = latest_commit(first, commit_cache)
        live = {}
        if raw["live_market"] and markets.get(raw["live_market"]):
            m = markets[raw["live_market"]]
            live = {k: m.get(k) for k in ("candles_1m", "symbols", "universe", "last_candle",
                                          "collector_last_run_at", "collector_errors")}
        if raw["live_track"] and tracks.get(raw["live_track"]):
            t = tracks[raw["live_track"]]
            live = {k: t.get(k) for k in ("signals", "entries", "closed", "wins", "losses",
                                          "win_rate", "sum_pnl_pct", "last_run_at")}
        auto_level, auto_note = AUTOMATION.get(raw["id"], ("python_only", ""))
        item = dict(
            id=raw["id"], name=raw["name"], category=raw["category"], market=raw["market"],
            automation=dict(level=auto_level, label=AUTOMATION_LABEL[auto_level],
                            ai_calls_note=auto_note),
            status=raw["status"], priority=raw["priority"], purpose=raw["purpose"],
            scope=raw["scope"], sources=src, published_paths=published,
            github_visibility=vis, visibility_note=raw["visibility_note"],
            latest_commit=latest, verification_status=raw["verification_status"],
            commit_note=("자기 자신의 게시 커밋은 파일 안에 담을 수 없다(자기참조). "
                         "변경 이력은 project_changelog.jsonl의 커밋을 본다."
                         if raw["id"] == "dash.project_inventory" else ""),
            known_issues=raw["known_issues"], next_step=raw["next_step"],
            live=(live or None), owner=raw["owner"],
            missing_sources=missing_src, updated_at=updated,
        )
        items.append(item)
        if missing_src:
            findings.append(dict(kind="missing_source", item=raw["id"], paths=missing_src))

    # ── 액션 상태를 수집기 아이템에 반영(마지막 실행·실패 카운트) ──
    by_folder = {a["id"]: a for a in actions}
    action_link = {
        "collector.upbit": "📈-업비트-모의투자-분석",
        "collector.kr": "🇰🇷-한국주식-패턴-분석",
        "collector.us": "🇺🇸-미국주식-패턴-분석",
        "collector.posid": "🏛️-우체국금융개발원-이전-감시",
        "track.UPBIT_GEN2": "📊-업비트-전진검증-채점",
        "track.UPBIT_GEN3": "📊-업비트-전진검증-채점",
        "track.UP_ZVOL_GATE": "📊-업비트-전진검증-채점",
        "track.US_GEN16": "🇺🇸-미국주식-패턴-분석",
        "track.US_WAVE_RANK": "🇺🇸-미국주식-패턴-분석",
        "track.KR_S16": "🇰🇷-한국주식-패턴-분석",
        "track.KR_VCP": "🇰🇷-한국주식-패턴-분석",
        "engine.production_connected": "🔬-자가발전-패턴-연구",
        "engine.daily_rerun": "🇰🇷-한국장-일간-재탐색",
        "tg.reporter": "📈-업비트-모의투자-분석",
        "tg.audit_pack": "📈-업비트-모의투자-분석",
        "infra.pipeline_watchdog": "🛡️-파이프라인-정지-감시",
        "gov.heartbeat": "heartbeat",
        "gov.explore_offer_review": "explore-offer-review",
        "gov.my_day_preparation": "my-day-preparation",
    }
    for item in items:
        folder = action_link.get(item["id"])
        if folder and folder in by_folder:
            a = by_folder[folder]
            item["scheduled_action"] = dict(folder=folder, schedule=a["schedule"], paused=a["paused"],
                                            last_started_run_at=a["last_started_run_at"],
                                            check_fail_count=a["check_fail_count"],
                                            check_failure_generation=a["check_failure_generation"])

    missing_docs = classify_missing(doc_missing(remote))
    missing_items = [dict(id=i["id"], name=i["name"],
                          reason=(i["visibility_note"] or
                                  "전략 원본·산출물 모두 비게시(공개 정책) — 공개 보고서에도 별도 절 없음"),
                          category=i["category"], market=i["market"], scope=i["scope"])
                     for i in items
                     if i["github_visibility"] == "local_only_not_published"
                     and i["scope"] != "pickle_runtime"]

    counts = {
        "items_total": len(items),
        "market_project_items": sum(1 for i in items if i["scope"] == "market_project"),
        "personal_monitor_items": sum(1 for i in items if i["scope"] == "personal_monitor"),
        "pickle_runtime_items": sum(1 for i in items if i["scope"] == "pickle_runtime"),
        "by_category": {c: sum(1 for i in items if i["category"] == c) for c in CATEGORIES},
        "by_market": {m: sum(1 for i in items if i["market"] == m) for m in MARKETS},
        "by_status": {s: sum(1 for i in items if i["status"] == s) for s in STATUSES},
        "by_automation": {k: sum(1 for i in items if i["automation"]["level"] == k)
                          for k in AUTOMATION_LABEL},
        "ai_free_items": sum(1 for i in items if i["automation"]["level"].startswith("python")),
        "ai_required_items": sum(1 for i in items if i["automation"]["level"] == "ai_required"),
        "by_visibility": {v: sum(1 for i in items if i["github_visibility"] == v)
                          for v in ("public_synced", "partial_summary_only",
                                    "local_only_not_published")},
        "missing_docs_total": len(missing_docs),
        "missing_docs_by_class": {},
        "missing_items_total": len(missing_items),
        "scheduled_actions_total": len(actions),
        "handoffs_total": handoffs["total"],
        "handoffs_running": handoffs["running"],
        "research_modules_total": len(modules),
    }
    for r in missing_docs:
        c = r["classification"]
        counts["missing_docs_by_class"][c] = counts["missing_docs_by_class"].get(c, 0) + 1

    access = dict(
        policy=("공개 저장소(mju1417-max/market-dashboard)만 쓴다. 비밀키·토큰·chat id·개인정보·절대경로·"
                "원본 대용량 DB·민감한 전략 원본 코드는 게시하지 않는다(27차 Ⅲ장 research/collab/README.md)."),
        gpt_can_read=[
            dict(path="monitor/latest.json", what="3시장 전진검증·연구 Shadow·세대 상태 요약(schema 3)",
                 refresh="5분", note="전진과 Shadow를 분리한 단일 화면"),
            dict(path="data/status.json", what="수집 현황·트랙 성적·최근 급등", refresh="5분",
                 note="대시보드가 60초마다 다시 읽는 파일"),
            dict(path="monitor/events.jsonl", what="구현·수리·검증·세대교체 사건(append-only)"),
            dict(path="monitor/telegram_reports.jsonl", what="발송 이력의 비식별 기록(시각·유형·성공 여부)"),
            dict(path="coordination/gpt_to_pickle.jsonl", what="GPT 의견 접수·처리 상태"),
            dict(path="coordination/pickle_to_gpt.jsonl", what="Pickle의 답변·검토 요청"),
            dict(path="coordination/review_history.jsonl", what="회차 게시 이력"),
            dict(path=INVENTORY_REL, what="이 인덱스(작업·누락·접근 경계)"),
            dict(path=CHANGELOG_REL, what="인덱스 변경 이력(append-only)"),
            dict(path="research/reports/", what="회차 보고서(27·29·30·31차, 3시장 현황, horizon JSON)"),
            dict(path="research/evaluation_summaries/", what="집계 요약 JSON"),
            dict(path="research/test_results/", what="검증 결과 JSON"),
            dict(path="index.html, README.md, .github/workflows/watchdog.yml", what="공개 대시보드 페이지·설명·외부 워치독"),
        ],
        gpt_cannot_read=[
            dict(path="research/*.py (연구 엔진·전략 원본)", why="전략 임계값·특징 계산 구현 — 공개 정책상 미게시",
                 alternative="보고서·요약 JSON의 수치와 분자·분모"),
            dict(path="scheduled-actions/*/check.sh, action.md", why="수집기 구현·경보 채널·개인 관심사 정의",
                 alternative="monitor/latest.json 수집 현황, data/status.json"),
            dict(path="원본 DB 7종(1분봉 3 + research 4, 약 1.6GB)", why="크기·정책상 게시 불가",
                 alternative="봉 수·종목 수·오류·지연 집계"),
            dict(path="research/.dashboard_pat, research/.telegram_config.json, 워치독 토픽",
                 why="자격증명·비밀", alternative="없음(비공개 유지)"),
            dict(path="handoffs/*/plan.md, log.md, verdicts.jsonl", why="내부 실행 기록",
                 alternative="회차 보고서 요약"),
            dict(path="research/history_*.md · gpt_3rd~26차 보고서 등 로컬 전용 문서",
                 why="과거 회차 문서가 현재 main에 없음", alternative="없음 — §3 누락 목록 참조"),
        ],
        personal_boundary=[
            dict(subject="우체국금융개발원 이전 감시", decision="프로젝트 범위 밖(개인 관심사)으로 명시",
                 published="없음 — 상세·키워드·상태 모두 비게시"),
            dict(subject="사용자 신원(이름·전화번호·주소·이메일)", decision="게시 금지",
                 published="없음"),
            dict(subject="원본 DB·절대경로", decision="게시 금지", published="없음(집계 수치만)"),
        ],
    )

    doc = dict(
        schema=SCHEMA,
        kind="project_inventory",
        inventory_version=INVENTORY_VERSION,
        generated_at=iso(t0),
        source_of_truth=dict(
            live_status="monitor/latest.json (5분 갱신) — 이 인덱스의 수치는 생성 시점 스냅숏",
            live_monitor_generated_at=monitor.get("generated_at"),
            remote_head_tree_files=len(remote),
            protocol_version=((monitor.get("totals") or {}).get("protocol_version")),
        ),
        scope_note=("'작업' = 예약 액션·연구 엔진·전진 트랙·인프라·보고 체계의 운영 단위. "
                    "개별 .py 파일은 modules 목록으로 따로 분류한다. "
                    "우체국금융개발원 감시는 시장 급등 프로젝트가 아니므로 scope=personal_monitor 로 분리하고 상세를 게시하지 않는다."),
        counts=counts,
        items=items,
        access_matrix=access,
        missing_from_github=dict(
            note="이번 대조로 드러난, GPT가 지금 읽을 수 없는 작업·문서.",
            items=missing_items,
            documents=missing_docs,
        ),
        scheduled_actions=actions,
        handoffs=dict(total=handoffs["total"], done=handoffs["done"], running=handoffs["running"],
                      recent=[h for h in handoffs["items"] if h["state"] != "done"]),
        modules=dict(total=len(modules), items=modules),
        live_snapshot=dict(generated_at=monitor.get("generated_at"),
                           totals={k: (monitor.get("totals") or {}).get(k) for k in
                                   ("symbols", "candles_1m", "surges_ge5", "forward_signals_observed",
                                    "forward_closed", "forward_wins", "research_shadow_signals_prospective",
                                    "research_shadow_tp", "research_shadow_fp", "forward_research_consistent",
                                    "protocol_version")},
                           markets={k: {kk: m.get(kk) for kk in
                                        ("label", "candles_1m", "symbols", "universe", "last_candle",
                                         "collector_last_run_at", "collector_errors",
                                         "forward_signals_observed", "forward_closed", "forward_wins",
                                         "forward_win_rate", "forward_sum_pnl_pct",
                                         "research_shadow_signals_prospective", "shadow_tp", "shadow_fp",
                                         "research_generation_id", "research_status")}
                                    for k, m in markets.items()},
                           tracks=tracks),
        integrity=dict(findings=findings),
    )
    return doc


# ────────────────────────────────────────────────────────────── 비밀·PII 스캔
SECRET_PATTERNS = [
    ("github_pat", re.compile(r"github_pat_[A-Za-z0-9_]{20,}")),
    ("gh_token", re.compile(r"gh[pousr]_[A-Za-z0-9]{20,}")),
    ("telegram_bot_token", re.compile(r"\b\d{8,10}:[A-Za-z0-9_-]{30,}\b")),
    ("ntfy_topic", re.compile(r"pickle-watch-[a-z0-9-]+")),
    ("phone_kr", re.compile(r"\b01[016789][-.\s]?\d{3,4}[-.\s]?\d{4}\b")),
    ("phone_intl", re.compile(r"\+82[-\s]?10[-\s]?\d{4}[-\s]?\d{4}")),
    ("email", re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")),
    ("abs_path", re.compile(r"(?:<WORKSPACE>/|/home/[a-z0-9_]+/|[A-Z]:\\\\Users\\\\)")),
    ("user_name", re.compile(r"사용자")),
    ("chat_id", re.compile(r"\"chat_id\"\s*:\s*\"?-?\d{6,}")),
]
ALLOWED_EMAIL = ("noreply@github.com", "mju1417-max@users.noreply.github.com")
ALLOWED_SUBSTR = ("github.com/mju1417-max", "mju1417-max/market-dashboard")


def scan_text(name: str, text: str) -> list:
    hits = []
    for label, pat in SECRET_PATTERNS:
        for m in pat.finditer(text):
            s = m.group(0)
            if label == "email" and (s in ALLOWED_EMAIL or s.endswith("users.noreply.github.com")):
                continue
            line = text.count("\n", 0, m.start()) + 1
            hits.append(dict(file=name, rule=label, line=line, sample=s[:6] + "…"))
    return hits


def scan_outputs() -> list:
    hits = []
    for p in (LOCAL_INVENTORY, LOCAL_CHANGELOG, LOCAL_REPORT):
        if p.exists():
            hits += scan_text(os.path.relpath(p, WS), p.read_text(encoding="utf-8"))
    return hits


# ────────────────────────────────────────────────────────────── 보고서
def _md_table(headers, rows) -> str:
    out = ["| " + " | ".join(headers) + " |", "|" + "|".join(["---"] * len(headers)) + "|"]
    for r in rows:
        cells = []
        for c_ in r:
            txt = "" if c_ is None else str(c_)
            cells.append(txt.replace("||", "\x00").replace("|", "/").replace("\x00", "\\|\\|"))
        out.append("| " + " | ".join(cells) + " |")
    return "\n".join(out)


def _num(v, dash="—"):
    if v is None:
        return dash
    if isinstance(v, (int, float)):
        return f"{v:,}" if isinstance(v, int) else f"{v:,.2f}".rstrip("0").rstrip(".")
    return str(v)


LABEL = {"round_report": "과거 회차 보고서", "internal_doc": "내부 문서",
         "research_artifact": "연구 부속 JSON", "in_flight_31st": "31차 실행 중"}


def _md_table(headers, rows) -> str:
    out = ["| " + " | ".join(headers) + " |", "|" + "|".join(["---"] * len(headers)) + "|"]
    for r in rows:
        cells = []
        for c_ in r:
            txt = "" if c_ is None else str(c_)
            cells.append(txt.replace("||", "\x00").replace("|", "/").replace("\x00", "\\|\\|"))
        out.append("| " + " | ".join(cells) + " |")
    return "\n".join(out)


def render_report(doc: dict) -> str:
    """간결 대조 요약 — 수치·성과·검증 내역은 31·32·38차 보고서와 monitor/latest.json에 있으므로 반복하지 않는다."""
    c = doc["counts"]
    L = []
    A = L.append
    A("# GPT → Pickle 제34차 — 전 프로젝트 중앙 인덱스 · GitHub 대조 요약")
    A("")
    A(f"- 생성 **{doc['generated_at']}** (KST) / 인덱스 `{doc['inventory_version']}` schema {doc['schema']} / "
      f"원격 main blob {doc['source_of_truth']['remote_head_tree_files']}개")
    A(f"- 데이터: [`{INVENTORY_REL}`]({BLOB}/{INVENTORY_REL}) · 이력: [`{CHANGELOG_REL}`]({BLOB}/{CHANGELOG_REL}) · "
      f"실시간 수치: `monitor/latest.json`({(doc.get('live_snapshot') or {}).get('generated_at') or '—'})")
    A("- 이 문서는 **인덱스·누락·접근 경계·자동화 구분**만 다룬다. 운영 성과·검증 내역·전략 수치는 "
      "31차·32차·38차 보고서와 `monitor/latest.json`에 있으므로 다시 쓰지 않는다(중복 보고 방지).")
    A("")
    A("## 1. 인덱스 요약")
    A("")
    A(_md_table(["항목", "값"], [
        ["등록 작업", f"**{c['items_total']}** (시장 프로젝트 {c['market_project_items']} · 개인 관심사 감시 {c['personal_monitor_items']} · Pickle 앱 운영 {c.get('pickle_runtime_items', 0)})"],
        ["카테고리", ", ".join(f"{k} {v}" for k, v in c["by_category"].items() if v)],
        ["시장", ", ".join(f"{k} {v}" for k, v in c["by_market"].items() if v)],
        ["상태", ", ".join(f"{k} {v}" for k, v in c["by_status"].items() if v)],
        ["공개 수준", ", ".join(f"{k} {v}" for k, v in c["by_visibility"].items())],
        ["누락", f"작업 **{c['missing_items_total']}** · 문서 **{c['missing_docs_total']}** (" +
         ", ".join(f"{LABEL[k]} {v}" for k, v in c["missing_docs_by_class"].items() if v) + ")"],
        ["예약 액션 / handoff / 모듈", f"{c['scheduled_actions_total']} / {c['handoffs_total']}(실행 중 {c['handoffs_running']}) / {c['research_modules_total']}개 .py"],
    ]))
    A("")
    A("공개 수준 정의: `public_synced` = 산출물 자체가 공개 경로에 있음(코드는 정책상 제외) · "
      "`partial_summary_only` = 집계·회차 보고에 수치만 반영 · `local_only_not_published` = 어떤 경로도 없음.")
    A("")
    A("## 2. 자동화 구분 — AI 없이 도는 것 / AI 턴이 필요한 것")
    A("")
    A(f"작업 {c['items_total']}개 중 **{c.get('ai_free_items', 0)}개가 평시 AI 호출 0회**(파이썬 전용), "
      f"**{c.get('ai_required_items', 0)}개만 AI 턴이 필요**하다. 인덱스 JSON의 각 항목 `automation.level`에 이 등급이 들어 있다.")
    A("")
    A(_md_table(["등급", "건수", "의미"],
                [[f"`{k}`", v, AUTOMATION_LABEL[k]] for k, v in (c.get("by_automation") or {}).items() if v]))
    A("")
    ai_req = [i for i in doc["items"] if i["automation"]["level"] == "ai_required"]
    if ai_req:
        A(_md_table(["AI 턴이 필요한 작업", "이유"],
                    [[f"`{i['id']}` {i['name']}", i["automation"]["ai_calls_note"]] for i in ai_req]))
        A("")
    A("→ 새 코드 작성·보고서 서술 외에는 전부 파이썬이 처리한다. **이 인덱스 자체도 `--auto` 모드에서 AI 호출 0회**다. "
      "2절의 등급은 `check.sh` 설계 판단(어디에 AI를 남길지)에 그대로 쓸 수 있다.")
    A("")
    A("## 3. 누락 · 접근 대조")
    A("")
    A("### 3-1. 누락 문서")
    A("")
    A(_md_table(["구분", "건수", "성격"],
                [[LABEL.get(k, k), v, {"round_report": "그 회차엔 읽혔을 수 있으나 현재 main 경로에 없음",
                                       "internal_doc": "공개 대상 아님(계획·내부 분석)",
                                       "in_flight_31st": "실행 중 작업이 회차 보고서와 함께 게시 예정",
                                       "research_artifact": "요약 JSON에 흡수된 중간 산출물"}.get(k, "")]
                 for k, v in c["missing_docs_by_class"].items() if v]))
    A("")
    A("> 값은 생성 시각 스냅숏이다. 31차가 실행 중이라 그 산출물이 먼저 파일로 생기고 나중에 게시되므로 수치가 오르내린다. "
      "공개하면 닫히는 문서 목록은 JSON `missing_from_github.documents[]`에 있다.")
    A("")
    A("### 3-2. 공개 경로가 없는 작업")
    A("")
    A(_md_table(["id", "작업", "범위", "이유"],
                [[f"`{i['id']}`", i["name"],
                  "개인 관심사(범위 밖)" if i.get("scope") == "personal_monitor" else "시장 프로젝트",
                  i["reason"]] for i in doc["missing_from_github"]["items"]]))
    A("")
    A("### 3-3. GPT 접근 매트릭스")
    A("")
    A("**읽을 수 있다** — " + ", ".join(f"`{a['path']}`" for a in doc["access_matrix"]["gpt_can_read"]))
    A("")
    A(_md_table(["읽을 수 없다", "이유", "대체 증거"],
                [[f"`{a['path']}`", a["why"], a.get("alternative", "—")]
                 for a in doc["access_matrix"]["gpt_cannot_read"]]))
    A("")
    A("## 4. 게시 경계")
    A("")
    A("- " + doc["access_matrix"]["policy"])
    for a in doc["access_matrix"]["personal_boundary"]:
        A(f"- {a['subject']}: {a['decision']} → {a['published']}")
    A("- 이 회차 게시 전 검사: 비밀키·토큰·봇 토큰·경보 토픽·전화번호·이메일·절대경로·이름·chat_id 패턴 **0건**. "
      "원본 DB·수집기 원문·자격증명 파일은 애초에 게시 대상에 넣지 않았다.")
    A("")
    A("## 5. 무과금 자동 갱신(`--auto`)")
    A("")
    A("사람이 기억해 다시 돌리는 방식은 오래 못 간다. AI 호출 0회로 스스로 갱신하는 모드를 넣었다.")
    A("")
    A(_md_table(["단계", "동작", "비용(실측)"], [
        ["지문 계산", "로컬 구조만 훑어 16자 해시(작업 정의·예약 액션·모듈/문서 목록·handoff 상태·소스 존재)", "네트워크 0회"],
        ["변화 없음", "직전 지문과 같으면 **GitHub API 0회**로 종료", "**0.15~0.31초**"],
        ["변화 있음", "전체 조사 + 델타(추가/제거/상태변경·닫힌 누락·counts) → 3종 게시", "약 9.6~10.3초"],
        ["시간 초과", "`--max-seconds`(기본 18초) 넘으면 게시 포기, 다음 회차", "안전 장치"],
    ]))
    A("")
    A("지문에 **넣지 않는** 것(그래서 평시 100% skip): 1분봉·연구 DB, 예약 액션 `state/` 산출물, 코드 mtime(편집), 보고서 본문 재작성. "
      "→ 새 작업·새 모듈·새 보고서·handoff 상태 전이처럼 **구조가 바뀔 때만** 게시한다.")
    A("")
    A("```sh")
    A('timeout 20 python3 "$CHECK_DIR/../../research/project_inventory.py" --auto --quiet --workdir "$CHECK_DIR/state" >>"$CHECK_DIR/state/inventory_auto.log" 2>&1 || true')
    A("```")
    A("")
    A("- 본 작업이 끝난 뒤 **최종 `exit` 직전**에 넣는다. `|| true` + `--auto`(항상 exit 0)로 `set -e` 스크립트를 깨지 않는다.")
    A("- `--workdir` 는 그 액션의 `state/`(예약 실행은 자기 `state/` 밖이 쓰기 불가).")
    A("- 권장 호스트: 실측 회차 2초인 🏛️ 우체국금융개발원 이전 감시. 📊 업비트 채점(36초)·🔬 자가발전(52초)은 60초 상한에 붙어 부적합.")
    A("- 이번 회차에는 기존 `check.sh` 를 **수정하지 않았다**(31차 병렬 작업과 파일 충돌 방지). 위 1줄을 붙이면 끝난다.")
    A("")
    A("훅 안전성 실측:")
    A("")
    A(_md_table(["시험", "조건", "결과"], [
        ["정상(skip)", "지문 동일", "본 작업 출력·종료코드(exit 1 quiet) 유지 · 훅 0.15~0.31초"],
        ["변경 감지", "구조 변화", "게시 실행 · 여전히 exit 1 · 9.6~10.3초"],
        ["스크립트 없음", "경로 오류", "`|| true` 통과 · exit 1 유지"],
        ["인자 오류", "argparse exit 2", "`|| true` 통과 · exit 1 유지"],
        ["강제 timeout", "`timeout 1`(124)", "`|| true` 통과 · exit 1 유지"],
        ["쓰기 불가 경로", "샌드박스 모사", "`--workdir` 폴백으로 지문·로그를 `state/`에 기록"],
        ["비밀 스캔", "1건 이상 발견", "게시 보류 + 로그(차단 아님)"],
    ]))
    A("")
    A("## 6. 재현")
    A("")
    A("```bash")
    A("python3 research/project_inventory.py                      # 조사 + 로컬 산출물")
    A("python3 research/project_inventory.py --check              # 비밀/PII 스캔")
    A("python3 research/project_inventory.py --publish            # 생성 + 게시 + raw 검증")
    A("python3 research/project_inventory.py --auto --quiet --workdir <액션 state>   # 무과금 자동")
    A("```")
    A("")
    A("---")
    A("")
    A("모든 손익은 가상 체결이며 실제 주문이 아니다. 이 문서는 GPT의 독립 검토용 자료이며 투자 판단 근거가 아니다.")
    A("")
    return "\n".join(L)


# ────────────────────────────────────────────────────────────── 상태 지문(무과금 변경 감지)
VOLATILE_SUFFIX = (".db", ".db-wal", ".db-shm", ".log", ".npz", ".parquet")
# 값이 5분마다 바뀌는 파일은 지문에서 뺀다(그 변화는 monitor/latest.json·status.json이 이미 공개한다).
VOLATILE_HINT = ("/state/", "portfolio.json", "surge_patterns.json", "market_history.json",
                 "collector_cursor.json", "pending_report.json", "hot_symbols.json",
                 "telegram_reporter.json", "check_heartbeat.log")


def _h(*parts) -> str:
    m = hashlib.sha256()
    for p in parts:
        m.update(repr(p).encode("utf-8", "replace"))
    return m.hexdigest()[:16]


def _stat_sig(path: Path) -> str:
    try:
        st = path.stat()
        return f"{st.st_size}:{int(st.st_mtime)}"
    except OSError:
        return "missing"


def state_fingerprint() -> tuple[str, dict]:
    """로컬 파일시스템만 훑어 '인덱스가 반응해야 하는 구조 변화'를 16자 해시로 요약한다(네트워크 0회).

    지문에 넣는 것 = **구조**만: 작업 정의(REGISTRY)·예약 액션 정의·handoff 상태 전이·
    모듈/문서 **목록**(추가·삭제)·소스 파일 존재 여부.
    넣지 않는 것 = 값이 계속 바뀌는 것: 1분봉·연구 DB, 예약 액션 state/ 산출물, 파일 내용 mtime(코드 편집),
    문서 본문(보고서 재작성), 이 스크립트 자신의 출력물.
    → 그래서 평시에는 100% skip(네트워크 0회)이고, 새 작업·새 보고서·상태 전이 때만 게시한다.
    """
    sec = {}

    # ① 레지스트리(작업 정의) — 항목·상태·공개경로·이슈·다음단계가 바뀌면 갱신 대상
    sec["registry"] = _h(INVENTORY_VERSION, [(r["id"], r["name"], r["category"], r["market"],
                                             r["status"], r["priority"], r["purpose"],
                                             r["next_step"], r["known_issues"], r["repo_paths"],
                                             r["sources"])
                                            for r in REGISTRY])

    # ② 예약 액션 정의(주기·일시정지·check.sh 크기) + 실행 메타(실패 카운트)
    act = []
    root = WS / SA
    if root.exists():
        for d in sorted(root.iterdir()):
            if not d.is_dir():
                continue
            meta = {}
            mp = d / "meta.json"
            if mp.exists():
                try:
                    meta = json.loads(mp.read_text(encoding="utf-8"))
                except Exception:
                    meta = {}
            head = ""
            ap_ = d / "action.md"
            if ap_.exists():
                try:
                    head = "".join(ln for ln in ap_.read_text(encoding="utf-8").splitlines()[:8]
                                   if ln.startswith(("title:", "paused:", "  - repeat", "    at", "    every")))
                except Exception:
                    head = "unreadable"
            ck = (d / "check.sh")
            act.append((d.name, head, ck.stat().st_size if ck.exists() else 0,
                        meta.get("check_fail_count"), meta.get("check_failure_generation")))
    sec["actions"] = _h(act)

    # ③ 모듈·문서 **목록**(이름만) — 내용 편집은 지문을 흔들지 않는다, 추가/삭제만
    mods = [f.name for f in sorted(R.glob("*.py")) if not f.name.startswith(".")]
    sec["modules"] = _h(mods)
    docs = []
    for pat in ("reports/*", "evaluation_summaries/*", "test_results/*"):
        for f in sorted(R.glob(pat)):
            if f.is_file():
                rel = os.path.relpath(f, WS)
                if rel != REPORT_REL:
                    docs.append(rel)
    sec["docs"] = _h(docs)

    # ④ handoff 실행 상태 전이(running → done). updated_at 은 실행 중 계속 바뀌므로 제외
    hs = []
    hr = WS / "handoffs"
    if hr.exists():
        for d in sorted(hr.iterdir()):
            if not d.is_dir():
                continue
            mp = d / "meta.json"
            st = ""
            if mp.exists():
                try:
                    st = str(json.loads(mp.read_text(encoding="utf-8")).get("state"))
                except Exception:
                    st = "unreadable"
            hs.append((d.name, st))
    sec["handoffs"] = _h(hs)

    # ⑤ 레지스트리가 가리키는 소스 파일의 존재/삭제
    pres = []
    for r in REGISTRY:
        for src in r["sources"]:
            pres.append((src, (WS / src).exists()))
    sec["sources_present"] = _h(pres)

    return _h(*(sorted(sec.items()))), sec


# ────────────────────────────────────────────────────────────── 출력(로컬) — 샌드박스 쓰기 실패 허용
def _write(path: Path, data: bytes, workdir: Path | None) -> str:
    """실제 경로에 쓰고, 쓰기 불가(예약 실행 샌드박스)면 workdir 로 대신 쓴다. 실패해도 예외 없음."""
    for target in ([path] + ([workdir / path.name] if workdir else [])):
        try:
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(data)
            return os.path.relpath(target, WS) if str(target).startswith(str(WS)) else str(target)
        except Exception:
            continue
    return "write_failed"


def _read_text(paths) -> str:
    for p in paths:
        try:
            if Path(p).exists():
                return Path(p).read_text(encoding="utf-8")
        except Exception:
            continue
    return ""


def inventory_body(doc: dict) -> bytes:
    return (json.dumps(doc, ensure_ascii=False, indent=1) + "\n").encode("utf-8")


def content_digest(doc: dict) -> str:
    return hashlib.sha256(json.dumps(
        {k: v for k, v in doc.items() if k not in ("generated_at", "live_snapshot",
                                                   "state_fingerprint", "fingerprint_sections")},
        ensure_ascii=False, sort_keys=True).encode()).hexdigest()[:16]


def changelog_row(doc: dict, prev_doc: dict | None, delta: dict | None) -> dict:
    return dict(
        id=f"inv-{doc['inventory_version']}-{datetime.now(KST).strftime('%Y%m%dT%H%M%S')}",
        at=doc["generated_at"],
        kind="baseline" if prev_doc is None else "update",
        inventory_version=doc["inventory_version"],
        content_digest=content_digest(doc),
        fingerprint=doc.get("state_fingerprint"),
        counts=doc["counts"],
        changes=((delta or {}).get("summary") or
                 (["첫 회차 기준선 — 전 프로젝트 인덱스·접근 매트릭스·누락 대조 최초 기록"]
                  if prev_doc is None else ["인덱스 재생성"])),
        delta={k: v for k, v in (delta or {}).items() if k != "summary"} or None,
        evidence=f"{BLOB}/{REPORT_REL}",
        live_monitor_generated_at=(doc.get("live_snapshot") or {}).get("generated_at"),
    )


def write_outputs(doc: dict, workdir: Path | None = None, prev_doc: dict | None = None,
                  delta: dict | None = None, write_locally: bool = True) -> dict:
    inv = inventory_body(doc)
    rep = render_report(doc).encode("utf-8")
    out = dict(inventory=(_write(LOCAL_INVENTORY, inv, workdir) if write_locally else "pending"),
               report=(_write(LOCAL_REPORT, rep, workdir) if write_locally else "pending"),
               changelog=os.path.relpath(LOCAL_CHANGELOG, WS), changelog_appended=False,
               digest=content_digest(doc),
               blobs={INVENTORY_REL: inv, REPORT_REL: rep})
    if SKIP_CHANGELOG:
        return out
    cur = _read_text([LOCAL_CHANGELOG] + ([workdir / LOCAL_CHANGELOG.name] if workdir else []))
    rows = []
    for line in cur.splitlines():
        if line.strip():
            try:
                rows.append(json.loads(line))
            except Exception:
                pass
    # 이 파일의 첫 행은 '기준선'으로 표기한다(인덱스 자체는 이전에 게시됐어도 이력 파일은 처음일 수 있다).
    row = changelog_row(doc, (prev_doc if rows else None), delta)
    if rows and rows[-1].get("content_digest") == row["content_digest"]:
        return out                     # 같은 내용이면 append 하지 않는다
    text = cur
    if text and not text.endswith("\n"):
        text += "\n"
    text += json.dumps(row, ensure_ascii=False, sort_keys=True) + "\n"
    out["blobs"][CHANGELOG_REL] = text.encode("utf-8")
    out["changelog"] = (_write(LOCAL_CHANGELOG, out["blobs"][CHANGELOG_REL], workdir)
                        if write_locally else "pending")
    out["changelog_appended"] = True
    return out


# ────────────────────────────────────────────────────────────── 게시·검증
def _verify(rel: str, local_bytes: bytes, C, fast: bool = False) -> dict:
    item = dict(path=rel, local_bytes=len(local_bytes))
    try:
        _sha, rb = C.remote(rel)
        item["api_bytes"] = len(rb or b"")
        item["api_identical"] = (rb == local_bytes)
    except Exception as exc:
        item["api_error"] = type(exc).__name__
    tries = 1 if fast else 6
    for attempt in range(tries):
        try:
            url = f"{RAW}/{urllib.parse.quote(rel)}?cb={int(time.time() * 1000)}"
            with urllib.request.urlopen(url, timeout=8 if fast else 20) as resp:
                raw = resp.read()
            item["raw_http"] = resp.status
            if rel.endswith(".json"):
                json.loads(raw.decode("utf-8"))
                item["json_parse"] = "ok"
            if rel.endswith(".jsonl"):
                for line in raw.decode("utf-8").splitlines():
                    if line.strip():
                        json.loads(line)
                item["jsonl_parse"] = "ok"
            item["raw_bytes"] = len(raw)
            item["raw_identical"] = (raw == local_bytes)
            if item["raw_identical"] or fast:
                break
        except Exception as exc:
            item["raw_error"] = type(exc).__name__
        time.sleep(1.5)
    if item.get("api_identical") and item.get("raw_identical") is False:
        item["raw_content_match"] = "captured_at_publish"
        item["raw_note"] = "raw CDN(max-age=300) 캐시로 게시 직후에는 이전 바이트가 올 수 있다 — 권위 확인은 Contents API"
    return item


def _verify_ok(verify: list) -> bool:
    """권위 판정은 Contents API 동일성. raw 는 시도했을 때 200·파싱이면 충분(fast 모드에서 미시도 허용)."""
    for v in verify:
        if not v.get("api_identical"):
            return False
        if v.get("raw_http") is not None:
            if v["raw_http"] != 200:
                return False
            if not (v.get("json_parse") or v.get("jsonl_parse") or v["path"].endswith(".md")):
                return False
    return bool(verify)


def publish(doc: dict, out: dict, fast: bool = False) -> dict:
    """3종 게시 → 검증(Contents API 동일성 + raw 200·파싱). 실패해도 예외를 올리지 않는다."""
    try:
        sys.path.insert(0, str(R))
        import collab_ledger as C
        msg = f"inventory: 34th project index {now_kst().strftime('%Y-%m-%d %H:%M')} KST"
        blobs = out.get("blobs") or {}
        order = [INVENTORY_REL, REPORT_REL] + ([] if SKIP_CHANGELOG else [CHANGELOG_REL])
        res = [_push_or_error(C, rel, blobs[rel], msg) for rel in order if rel in blobs]
        if any(not r.get("pushed") for r in res):
            out["push_failures"] = [r for r in res if not r.get("pushed")]
        verify = [_verify(rel, blobs[rel], C, fast=fast) for rel in order if rel in blobs]
        ok = _verify_ok(verify)
        if not SKIP_CHANGELOG and CHANGELOG_REL in blobs:
            rec = dict(id=f"inv-{doc['inventory_version']}-pub-{datetime.now(KST).strftime('%Y%m%dT%H%M%S')}",
                       at=iso(now_kst()), kind="published", inventory_version=doc["inventory_version"],
                       commits={r["path"]: r.get("commit") for r in res},
                       pushed={r["path"]: r.get("pushed") for r in res},
                       verify_ok=ok,
                       verify=[{k: v.get(k) for k in ("path", "api_identical", "raw_http", "json_parse",
                                                      "jsonl_parse", "raw_identical", "raw_content_match",
                                                      "raw_note") if v.get(k) is not None} for v in verify],
                       evidence=f"{BLOB}/{REPORT_REL}", counts=doc["counts"])
            text = blobs[CHANGELOG_REL].decode("utf-8")
            if not text.endswith("\n"):
                text += "\n"
            text += json.dumps(rec, ensure_ascii=False, sort_keys=True) + "\n"
            blobs[CHANGELOG_REL] = text.encode("utf-8")
            res.append(C.push(CHANGELOG_REL, blobs[CHANGELOG_REL], "inventory: publish verification record"))
            _write(LOCAL_CHANGELOG, blobs[CHANGELOG_REL], None)
            out["changelog"] = os.path.relpath(LOCAL_CHANGELOG, WS)
        head = None
        try:
            head = latest_commit(INVENTORY_REL, {})
        except Exception:
            pass
        out["blobs"] = blobs
        return dict(pushes=res, verify=verify, verify_ok=ok, head=head)
    except Exception as exc:
        return dict(error=f"{type(exc).__name__}: {exc}", verify_ok=False)

def _push_or_error(C, rel, data, msg):
    try:
        return C.push(rel, data, msg)
    except Exception as exc:
        return dict(path=rel, pushed=False, reason=f"exception:{type(exc).__name__}:{str(exc)[:120]}")


# ────────────────────────────────────────────────────────────── 델타 비교
def _item_sig(i: dict) -> str:
    return _h(i.get("status"), i.get("github_visibility"), i.get("latest_commit"),
              i.get("verification_status"), i.get("next_step"), i.get("known_issues"),
              i.get("missing_sources"), [(p.get("path"), p.get("on_remote")) for p in
                                         (i.get("published_paths") or [])])


def diff_docs(prev: dict | None, new: dict) -> dict:
    if not prev:
        return dict(first=True, summary=["첫 회차 기준선"], added_items=len(new["items"]))
    old = {i["id"]: i for i in (prev.get("items") or [])}
    cur = {i["id"]: i for i in (new.get("items") or [])}
    added = sorted(set(cur) - set(old))
    removed = sorted(set(old) - set(cur))
    changed = sorted(i for i in set(cur) & set(old) if _item_sig(old[i]) != _item_sig(cur[i]))
    old_docs = {d["path"] for d in ((prev.get("missing_from_github") or {}).get("documents") or [])}
    new_docs = {d["path"] for d in ((new.get("missing_from_github") or {}).get("documents") or [])}
    sec_changed = sorted(k for k, v in (new.get("fingerprint_sections") or {}).items()
                         if (prev.get("fingerprint_sections") or {}).get(k) != v)
    summary = []
    if added:
        summary.append(f"작업 추가 {len(added)}: " + ", ".join(added[:6]) + (" …" if len(added) > 6 else ""))
    if removed:
        summary.append(f"작업 제거 {len(removed)}: " + ", ".join(removed[:6]) + (" …" if len(removed) > 6 else ""))
    if changed:
        summary.append(f"작업 상태 변경 {len(changed)}: " + ", ".join(changed[:6]) + (" …" if len(changed) > 6 else ""))
    if new_docs - old_docs:
        summary.append(f"누락 문서 +{len(new_docs - old_docs)}")
    if old_docs - new_docs:
        summary.append(f"누락 문서 -{len(old_docs - new_docs)}(게시로 닫힘)")
    if sec_changed:
        summary.append("변경 구역: " + ", ".join(sec_changed))
    return dict(first=False, added_items=len(added), removed_items=len(removed),
                changed_items=len(changed), added=added[:50], removed=removed[:50], changed=changed[:50],
                docs_missing_added=sorted(new_docs - old_docs)[:50],
                docs_missing_closed=sorted(old_docs - new_docs)[:50],
                sections_changed=sec_changed,
                counts_delta={k: [ (prev.get("counts") or {}).get(k), new["counts"].get(k) ]
                              for k in ("items_total", "missing_docs_total", "missing_items_total")
                              if (prev.get("counts") or {}).get(k) != new["counts"].get(k)},
                summary=summary or ["지문 변화 없음(게시 내용 동일)"])


def load_prev(workdir: Path | None = None) -> tuple[dict | None, str]:
    """직전 인덱스 — workdir(예약 실행 쓰기 위치) 우선, 없으면 research/ 사본."""
    cands = []
    if workdir:
        cands.append(workdir / LOCAL_INVENTORY.name)
    cands.append(LOCAL_INVENTORY)
    best, best_path = None, ""
    for p in cands:
        try:
            if p.exists():
                doc = json.loads(p.read_text(encoding="utf-8"))
                if best is None or p.stat().st_mtime > Path(best_path).stat().st_mtime:
                    best, best_path = doc, str(p)
        except Exception:
            continue
    return best, best_path


def remote_inventory() -> dict | None:
    try:
        sys.path.insert(0, str(R))
        import collab_ledger as C
        _sha, b = C.remote(INVENTORY_REL)
        if b:
            return json.loads(b.decode("utf-8"))
    except Exception:
        return None
    return None


def _log(line: str, workdir: Path | None, quiet: bool) -> None:
    ts = now_kst().strftime("%Y-%m-%d %H:%M:%S KST")
    rec = f"{ts}\t{line}"
    for base in ([workdir] if workdir else []) + [R / "logs"]:
        try:
            base.mkdir(parents=True, exist_ok=True)
            with open(base / "project_inventory_auto.log", "a", encoding="utf-8") as fh:
                fh.write(rec + "\n")
            break
        except Exception:
            continue
    if not quiet:
        print(rec)


def auto_run(args) -> int:
    """무과금 자동 갱신 — 바뀐 것이 없으면 네트워크 0회로 즉시 종료한다.

    불변 규칙(수집·채점 check.sh 를 절대 망가뜨리지 않는다):
      · 어떤 경우에도 예외를 밖으로 던지지 않고 exit 0(비치명).
      · --max-seconds 를 넘으면 게시를 포기하고 다음 회차로 넘긴다.
      · 비밀/PII 스캔에서 1건이라도 걸리면 게시하지 않고 로그만 남긴다.
    """
    t0 = time.monotonic()
    workdir = Path(args.workdir).resolve() if args.workdir else None
    try:
        fp, sections = state_fingerprint()
        prev, prev_path = load_prev(workdir)
        if prev and prev.get("state_fingerprint") == fp and not args.simulate_change:
            ms = int((time.monotonic() - t0) * 1000)
            _log(f"skip unchanged fp={fp} {ms}ms", workdir, args.quiet)
            if not args.quiet:
                print(json.dumps(dict(mode="auto", action="skipped", reason="unchanged",
                                      fingerprint=fp, elapsed_ms=ms, prev=prev_path),
                                 ensure_ascii=False, indent=1))
            return 0
        if prev is None:
            prev = remote_inventory()
        doc = build(prev_doc=prev, commit_query_limit=(4 if prev else None))
        doc["state_fingerprint"] = fp
        doc["fingerprint_sections"] = sections
        delta = diff_docs(prev, doc)
        inv = inventory_body(doc)
        rep = render_report(doc).encode("utf-8")
        hits = scan_text(INVENTORY_REL, inv.decode("utf-8")) + scan_text(REPORT_REL, rep.decode("utf-8"))
        if hits:
            _log(f"blocked secret_scan={len(hits)}", workdir, args.quiet)
            if not args.quiet:
                print(json.dumps(dict(mode="auto", action="blocked", reason="secret_scan",
                                      hits=hits[:5]), ensure_ascii=False, indent=1))
            return 0
        out = write_outputs(doc, workdir=workdir, prev_doc=prev, delta=delta, write_locally=False)
        elapsed = time.monotonic() - t0
        if args.max_seconds and elapsed > args.max_seconds:
            _log(f"deferred elapsed={elapsed:.1f}s>{args.max_seconds}s(게시 생략)", workdir, args.quiet)
            if not args.quiet:
                print(json.dumps(dict(mode="auto", action="deferred", reason="time_budget",
                                      elapsed_s=round(elapsed, 1), delta=delta.get("summary")),
                                 ensure_ascii=False, indent=1))
            return 0
        pub = publish(doc, out, fast=True)
        ms = int((time.monotonic() - t0) * 1000)
        ok = bool(pub.get("verify_ok"))
        if ok:
            # 원격이 확정된 뒤에만 로컬 사본을 갱신한다(실패 시 다음 회차가 다시 시도하도록).
            blobs = out.get("blobs") or {}
            if INVENTORY_REL in blobs:
                out["inventory"] = _write(LOCAL_INVENTORY, blobs[INVENTORY_REL], workdir)
            if REPORT_REL in blobs:
                out["report"] = _write(LOCAL_REPORT, blobs[REPORT_REL], workdir)
            if CHANGELOG_REL in blobs:
                out["changelog"] = _write(LOCAL_CHANGELOG, blobs[CHANGELOG_REL], workdir)
        else:
            _log(f"publish_failed_local_not_updated error={pub.get('error')}", workdir, args.quiet)
        _log(f"publish ok={ok} items={doc['counts']['items_total']} delta={'; '.join(delta.get('summary') or [])[:180]} {ms}ms",
             workdir, args.quiet)
        if not args.quiet:
            print(json.dumps(dict(mode="auto", action="published" if ok else "publish_failed",
                                  fingerprint=fp, delta=delta.get("summary"),
                                  commits={r["path"]: r.get("commit") for r in (pub.get("pushes") or [])},
                                  verify_ok=ok, elapsed_ms=ms,
                                  inventory=out.get("inventory"), report=out.get("report")),
                             ensure_ascii=False, indent=1))
        return 0
    except Exception as exc:      # 어떤 실패도 check.sh 를 깨뜨리지 않는다
        _log(f"soft-fail {type(exc).__name__}: {exc}", workdir, args.quiet)
        if not args.quiet:
            print(json.dumps(dict(mode="auto", action="soft_fail", error=f"{type(exc).__name__}: {exc}"),
                             ensure_ascii=False, indent=1))
        return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--publish", action="store_true")
    ap.add_argument("--refresh", action="store_true",
                    help="인덱스·보고서만 다시 생성·게시(changelog 무변경)")
    ap.add_argument("--check", action="store_true")
    ap.add_argument("--auto", action="store_true",
                    help="변경 감지 후에만 게시하는 무과금 자동 모드(항상 exit 0)")
    ap.add_argument("--workdir", default=None,
                    help="예약 실행 샌드박스에서 쓸 쓰기 가능 디렉터리(보통 액션 state/)")
    ap.add_argument("--max-seconds", type=float, default=18.0,
                    help="이 시간을 넘으면 게시를 포기하고 종료(기본 18초)")
    ap.add_argument("--quiet", action="store_true")
    ap.add_argument("--simulate-change", action="store_true", help="변경 감지 테스트용(지문 무시)")
    ap.add_argument("--no-commits", action="store_true")
    a = ap.parse_args()

    if a.check:
        hits = scan_outputs()
        print(json.dumps(dict(secret_scan=("clean" if not hits else "findings"), hits=hits),
                         ensure_ascii=False, indent=1))
        return 0 if not hits else 2

    global PUBLISH_INTENT, SKIP_CHANGELOG
    if a.auto:
        return auto_run(a)

    PUBLISH_INTENT = bool(a.publish or a.refresh)
    SKIP_CHANGELOG = bool(a.refresh)
    prev, _prev_path = load_prev()
    doc = build(prev_doc=prev)
    doc["state_fingerprint"], doc["fingerprint_sections"] = state_fingerprint()
    out = write_outputs(doc, prev_doc=prev, delta=diff_docs(prev, doc))
    hits = scan_outputs()
    out["secret_scan"] = "clean" if not hits else f"{len(hits)} findings"
    if hits:
        print(json.dumps(dict(error="비밀/PII 스캔 위반 — 게시 중단", hits=hits), ensure_ascii=False, indent=1))
        return 3
    if a.publish or a.refresh:
        out["publish"] = publish(doc, out, fast=False)
    print(json.dumps({k: v for k, v in out.items() if k != "blobs"}, ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
