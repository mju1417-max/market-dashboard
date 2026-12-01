---
title: 🇺🇸 미국 DB 안전분할 절체
kind: scheduled-action
flexible: false
schedule:
- repeat: once
  date: '2026-11-25'
  at: '10:20'
paused: true
---

2026-11-25 10:20 KST(미국 애프터장 종료 15분 후 안전 작업창, 10:15~17:45 KST)에 정욱님 승인(#17068)에 따라 `scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db` 안전 분할 절체를 수행합니다.

## 수행 절차
1. `us_1m.db` 전체 일관 백업(`state/archive/us_1m_precutover_20261125T1020.db`) 및 SHA-256 기록.
2. 최근 세션(최근 3세션 이상, 240봉+ 이력 확보)과 종목별 최신 수집 커서(MAX ts_utc)를 라이브 DB에 유지하고, 이전 분봉과 해당 구간 `bar_receipts`(최초 수신시각)를 아카이브 파트 DB로 분할 보존.
3. 고유 키, 내용 지문, 종목별 최신 커서, 아카이브 포함 `bar_receipts`, 통합 조회(`us_history`), `quick_check ok`, 쓰기 시험을 모두 대조 검증.
4. 검증 전항목 통과 시에만 `os.replace`로 원자 교체(문제 발생 시 즉시 백업본으로 복귀).
5. 교체 후 `scheduled-actions/🇺🇸-미국주식-패턴-분석/check.sh`의 `BACKFILL_RANGE`를 `"1d"` → `"5d"`로 복구(필요 시 대량 백필 속도 상한 유지 여부 확인)하고 `scheduled-action check scheduled-actions/🇺🇸-미국주식-패턴-분석`으로 `quiet` 통과를 확인.
6. 분할 전후 용량, 데이터 보존 검증 결과, 통합 조회 결과를 `research/evaluation_summaries/us_cutover_20261125.json`에 저장(내일 11-26 04시 보고에 분할 전후 용량·보존 검증·교체 후 첫 실제 신규 분봉·야간 수집 공백 여부 포함용).

## 보고 규칙
- 절체 완료(또는 문제 발생으로 기존 DB 복귀) 직후 정욱님께 분할 전후 용량, 보존 검증 결과, 복구 상태를 짧게 보고합니다.
