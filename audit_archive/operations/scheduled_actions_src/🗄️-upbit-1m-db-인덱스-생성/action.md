---
title: 🗄️ upbit_1m.db 인덱스 생성
kind: scheduled-action
schedule:
- repeat: once
  date: '2026-12-05'
  at: 04:20
flexible: false
paused: true
---

정욱님 승인(#31906)에 따라 `2026-12-05 04:00` 종합 보고 완료 직후 `upbit_1m.db` 인덱스(`ix_candles_1m_ts`)를 안전하게 생성한다.

## 사전 확인 (반드시 먼저 체크)
1. `scheduled-actions/🌅-매일-04시-종합-성과-리뷰-보고서/` 당일(2026-12-05) 보고 생성·발송이 완료되었는지 확인한다.
2. `research/auto_researcher.py`에 `index-guard`가 운영 반영되어 있는지 확인한다(이미 2026-12-04 09:04 운영 반영 완료 확인됨).
3. 실행 중인 수집/적재 프로세스가 없는 유휴 시점인지 확인한다.

## 실행 절차
1. `upbit_1m.db` 크기와 현재 인덱스 목록, 최신 `ts` 및 row count를 기록하고 백업 또는 무결성 체크(`PRAGMA quick_check`)를 확인한다.
2. `CREATE INDEX IF NOT EXISTS ix_candles_1m_ts ON candles_1m(ts_utc);` (또는 `index-guard` 검증 리포트 `research/index_guard_deploy/` 등에 명시된 정확한 인덱스명/컬럼 확인 후 생성)를 실행한다.
3. 생성 후 `PRAGMA index_list(candles_1m)` 및 `auto_researcher.py` 1회 테스트/회차 동작이 정상인지 확인하고, `research/index_guard_deploy/`의 기존 실측 보고서와 대조해 `0`건 손실·속도 개선을 검증한다.
4. 완료 결과를 정욱님께 짧게 보고하고 `PICKLE_OUTBOX`에도 결과를 남긴다. (실패 시 즉시 중단 및 원인 보고)
