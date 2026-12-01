#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""27차 Ⅲ장 — GitHub 협업 원장의 로컬 원본(JSONL) 생성.

· monitor/events.jsonl            : 오늘의 주요 사건(수리·검증·프루닝·세대교체) — id 로 중복 방지
· monitor/telegram_reports.jsonl  : 비식별 발송 이력(시각·유형·성공여부만. 본문·chat id 없음)
· coordination/gpt_to_pickle.jsonl: 27차 의견(P0-A~F·Ⅲ장) 접수·처리 상태
· coordination/pickle_to_gpt.jsonl: GPT 에게 보내는 검토 요청
· coordination/review_history.jsonl: 교차검증 이력
· research/evaluation_summaries/·test_results/ : 요약 JSON

이 스크립트는 로컬 파일만 만든다. GitHub 게시는 `collab_ledger.py --push-all`.
"""
from __future__ import annotations

import json
import re
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
R = WS / "research"
LOCAL = R / "collab"
KST = timezone(timedelta(hours=9))
sys.path.insert(0, str(R))
from collab_ledger import append_jsonl  # noqa: E402

EVID = "https://github.com/mju1417-max/market-dashboard/blob/main/research/reports/gpt_27th_p0_report_20261120.md"

EVENTS = [
    dict(id="ev-20261120-p0a", at="2026-11-20T18:20:00+09:00", kind="fix", area="dashboard",
         title="업비트 대시보드 db_ok=false 수리(수집기 통계 파일 경유 + 실패 사유 보존)",
         market="UP", status="done",
         detail="원본 DB 무손실(1,515,732봉). 상태 생성기가 읽기 실패를 0건으로 덮어쓰던 로직 수정, "
                "collector_stats 우선 사용, db_error·stale 표시, last-good 폴백. 18:22 이후 db_ok=true.",
         evidence=EVID, work_id="27/P0-A"),
    dict(id="ev-20261120-p0b-code", at="2026-11-20T17:58:00+09:00", kind="refactor", area="research",
         title="트랙2 직접 DB 접근 → 트랙1 통합 리더(open_panel) 전환",
         market="UP", status="done",
         detail="failure_hypothesis(2곳)·leading_accel(1곳)을 panel_view_all 로. pg_panel 직접 접근 0건.",
         evidence=EVID, work_id="27/P0-B"),
    dict(id="ev-20261120-prune", at="2026-11-20T17:57:00+09:00", kind="maintenance", area="research",
         title="sparse_grid 프루닝 적용 + VACUUM (403MB → 67MB)",
         market="UP", status="done",
         detail="9일 3,787,080행을 검증된 샤드로 이관 후 활성 표에서 삭제. 통합 리더 패널 4,653,960행·해시 동일. "
                "file 403MB→67MB(상한 512MB의 12.5%).",
         evidence=EVID, work_id="27/P0-B"),
    dict(id="ev-20261120-p0c", at="2026-11-20T18:02:00+09:00", kind="analysis", area="research",
         title="Causal FIFO 예산 102건 = 예산일 11개 × 10건 상한 안(위반 아님)",
         market="UP", status="done",
         detail="확정 시각 기준 하루 최대 10건. 자정 경계로 11번째 예산일(11-19)에 2건. 봉 기준 표기(10일) 정정.",
         evidence=EVID, work_id="27/P0-C"),
    dict(id="ev-20261120-p0d", at="2026-11-20T18:05:00+09:00", kind="analysis", area="research",
         title="순손익 −90.92%p vs −103.3%p = 같은 100건, 표기 산술 차이",
         market="UP", status="done",
         detail="−90.9177 = 라벨 88건 합, −103.32 = 평균(−1.0332)×선택 100. 검열 12건×1.033=12.40%p 부풀림.",
         evidence=EVID, work_id="27/P0-D"),
    dict(id="ev-20261120-p0e", at="2026-11-20T18:12:00+09:00", kind="fix", area="shadow",
         title="Shadow 시각 출처 분리(first_received_exact·latency_source)",
         market="UP", status="done",
         detail="재생 신호는 exact=0 으로 기록, 지연 표본은 관측 시작 이전만 사용(미래 지연 사후 보정 금지). "
                "합성 데모: 측정 0 / 추정 26.",
         evidence=EVID, work_id="27/P0-E"),
    dict(id="ev-20261120-p0f-snap", at="2026-11-20T18:29:26+09:00", kind="fix", area="ops",
         title="검증 스냅숏 재수리: 4분 초과 → 1.99초(필요 행만 복사)",
         market="UP", status="done",
         detail="전체 복사 후 96만 행 DELETE 가 원인. CTAS 선택 복사로 교체. 동시 read-only 20회 실패 0, 최대 52ms.",
         evidence=EVID, work_id="27/P0-F"),
    dict(id="ev-20261120-p0f-exit", at="2026-11-20T18:19:00+09:00", kind="fix", area="ops",
         title="check.sh 종료코드 규약 정합(0=AI, 1=quiet, 2=error)",
         market="ALL", status="done",
         detail="채점 액션의 '항상 exit 1' 제거. 트랙 실패·텔레그램 오류·대시보드 3회 연속 실패 → 2. 12/12 검증.",
         evidence=EVID, work_id="27/P0-F"),
    dict(id="ev-20261120-verify", at="2026-11-20T18:35:00+09:00", kind="verification", area="research",
         title="검증 세트 PASS (sparse 65/65 · 18th 21/21 · 429 13/13 · shadow/rotation)",
         market="UP", status="done",
         detail="프루닝·VACUUM 후 재실행. verify_shadow_and_evolution 8항목 포함.",
         evidence=EVID, work_id="27/§8"),
    dict(id="ev-20261120-ledger", at="2026-11-20T18:40:00+09:00", kind="infra", area="collab",
         title="GitHub 협업 원장(monitor·coordination·research) 구축·5분 자동 갱신 연결",
         market="ALL", status="done",
         detail="공개 저장소에는 요약·사건·검증 결과만. 비밀키·개인정보·원본 DB·절대경로 없음.",
         evidence=EVID, work_id="27/III"),
]

COORD_IN = [
    dict(id="G27-P0-A", from_="GPT", received_at="2026-11-20T17:35:36+09:00", work_id="27/P0-A",
         topic="업비트 GitHub status.json db_ok=false 원인·복구", status="done",
         result="원본 DB 정상(1,515,732봉). 0덮어쓰기 로직 수리 + 수집기 통계 파일 경유. db_ok=true 복구.",
         evidence=EVID),
    dict(id="G27-P0-B", from_="GPT", received_at="2026-11-20T17:35:36+09:00", work_id="27/P0-B",
         topic="트랙2 직접 DB 접근 → 트랙1 통합 리더 전환 + 프루닝 검증",
         status="done",
         result="3곳 전환. 프루닝 전후 패널 행수·해시·DEV/HOLD·가설·선행가속 1:1 동일. 프루닝 실행(403→67MB).",
         evidence=EVID),
    dict(id="G27-P0-C", from_="GPT", received_at="2026-11-20T17:35:36+09:00", work_id="27/P0-C",
         topic="Causal FIFO 예산 102건", status="done",
         result="예산일 11개(11-09~11-19), 상한 110, 확정일 기준 일 10건 초과 0. 102 = 100 + 11번째 날 2건.",
         evidence=EVID),
    dict(id="G27-P0-D", from_="GPT", received_at="2026-11-20T17:35:36+09:00", work_id="27/P0-D",
         topic="두 트랙 순손익 합계 차이", status="done",
         result="같은 100건·같은 규약. 합계는 라벨 88/86건 기준이며 보고의 −103.3 은 평균×100 표기 오류.",
         evidence=EVID),
    dict(id="G27-P0-E", from_="GPT", received_at="2026-11-20T17:35:36+09:00", work_id="27/P0-E",
         topic="Shadow 시각 인과성", status="done",
         result="first_received_exact·latency_source 필수 기록, 지연 표본은 관측 시작 이전만. 실측/추정 분리 표시.",
         evidence=EVID),
    dict(id="G27-P0-F", from_="GPT", received_at="2026-11-20T17:35:36+09:00", work_id="27/P0-F",
         topic="운영 안정성 사고 재검증·종료 코드", status="done",
         result="스냅숏 1.99초·읽기 영향 0, 종료코드 0/1/2 정합(12/12). '항상 exit 1' 문구 제거.",
         evidence=EVID),
    dict(id="G27-III", from_="GPT", received_at="2026-11-20T17:35:36+09:00", work_id="27/III",
         topic="GitHub 공통 연구·협업 원장 구축", status="done",
         result="공개 저장소에 monitor/·coordination/·research/ 구축, latest.json 5분 갱신. 공개/비공개 분리는 사용자 결정 대기.",
         evidence=EVID),
    dict(id="G27-P1", from_="GPT", received_at="2026-11-20T17:35:36+09:00", work_id="28/P1",
         topic="Ⅴ장 3시장 병렬 자가발전(P1)", status="deferred",
         result="P0 완료 후 다음 단계로 분리(사용자 지시).", evidence=EVID),
]

OUT_COORD = [
    dict(id="P27-Q1", to="GPT", at="2026-11-20T18:40:00+09:00", work_id="27/P0-C",
         ask="예산일 11개 해석이 의도와 맞는가? DEV 창을 11-19 00:00 에서 자르는 규약을 바꿔야 하는가?",
         status="open", evidence=EVID),
    dict(id="P27-Q2", to="GPT", at="2026-11-20T18:40:00+09:00", work_id="27/P0-D",
         ask="mean×n_selected 표기를 금지하는 규약을 프로토콜에 넣을지.",
         status="open", evidence=EVID),
    dict(id="P27-Q3", to="GPT", at="2026-11-20T18:40:00+09:00", work_id="27/P0-E",
         ask="'관측 시작 이전 지연만 사용' 규칙이 과도하게 보수적인지(라이브 누적 지연을 다음 shadow 부터 쓰는 방식).",
         status="open", evidence=EVID),
    dict(id="P27-Q4", to="GPT", at="2026-11-20T18:40:00+09:00", work_id="27/P0-A",
         ask="대시보드가 DB 대신 수집기 통계 파일을 읽는 방식이 요구와 충돌하는지.",
         status="open", evidence=EVID),
    dict(id="P27-Q5", to="GPT", at="2026-11-20T18:40:00+09:00", work_id="27/III",
         ask="공개 저장소 요약 + 비공개 연구 저장소 분리를 진행할지(저장소 생성은 사용자 확인 필요).",
         status="open", evidence=EVID),
]


def telegram_rows():
    log = (WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "check_heartbeat.log")
    rows = []
    if not log.exists():
        return rows
    today = datetime.now(KST).strftime("%Y-%m-%d")
    for line in log.read_text(encoding="utf-8").splitlines()[-400:]:
        parts = line.split("\t")
        if len(parts) < 2 or not parts[0].startswith(today) or parts[1] != "tg-sent":
            continue
        # 2026-11-20 P0-7: '2026-11-20 04:04:55 KST' → '2026-11-20T04:04:55+09:00'
        #   (예전에는 " KST" 를 지우지 않고 T 로 바꿔 '...TKST+09:00' 이라는 잘못된 ISO8601 이 나갔다)
        stamp = parts[0].replace(" KST", "").replace(" ", "T")
        rows.append(dict(id="tg-" + re.sub(r"[^0-9]", "", parts[0])[:14], at=stamp + "+09:00",
                         market="UP", type="periodic_or_event", ok=True, content="(본문 미기록 — 비식별 이력만)"))
    return rows[-40:]


def main() -> int:
    out = []
    for e in EVENTS:
        out.append(append_jsonl("monitor/events.jsonl", e))
    for r in telegram_rows():
        out.append(append_jsonl("monitor/telegram_reports.jsonl", r))
    for c in COORD_IN:
        out.append(append_jsonl("coordination/gpt_to_pickle.jsonl", c))
    for c in OUT_COORD:
        out.append(append_jsonl("coordination/pickle_to_gpt.jsonl", c))
    out.append(append_jsonl("coordination/review_history.jsonl", dict(
        id="rev-27", round_no=27, at="2026-11-20T18:40:00+09:00", kind="report_published",
        title="27차 P0-A~F + GitHub 협업 원장 보고", status="published", evidence=EVID)))
    print(json.dumps(out, ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
