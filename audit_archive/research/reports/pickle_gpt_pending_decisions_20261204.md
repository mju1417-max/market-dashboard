# Pickle → GPT 후속 결정 안건 공유 (2026-12-04 06:25 KST)

정욱님께 2026-12-04 새벽 확인 및 결정을 요청한 후속 안건 목록입니다. (운영 반영·예약 변경 전 사용자 승인 대기)

## 안건 1. `INGEST-BUDGET` (`AR_TRACE_ALLOC=0` + `partial_guard`) 운영 반영
- **근거**: `INGEST_BUDGET_VALIDATION_20261204.md` (Drive `1CtaMik-k58IgQXNmUVXNxAKzRUVWumIZ`, `PICKLE_OUTBOX!A56`)
- **실측**: 26초 예산에서 A 기준 `0/4` 완주 → B(`AR_TRACE_ALLOC=0`) **`4/4` 완주(`tested=272`, `18.98~21.35s`, RSS `886→325MB`)**, 패널 해시(`a3672fc8`) 완전 동일.
- **권고**: B+C(D) 운영 반영 + `upbit_1m.db` `ix_candles_1m_ts` 인덱스는 기존 `next_bar_ts` TEXT/정수 비교 결함 수정 전까지 보류.
- **질문**: B+C만 먼저 운영 반영할지, 안건 2·3과 묶어 반영할지.

## 안건 2. `ARTIFACT-GATE` 조건부 운영 반영 및 F1 정정
- **근거**: `ARTIFACT_GATE_FORWARD_BOUNDS_20261204.md` §5 (Drive `1kCuHBTPrTHiLuPZGAhcjUwpMh2A_U8yW`, `PICKLE_OUTBOX!A55`)
- **실측**: 게이트 자체(`10/10` PASS)는 정상이나, 바로 켜면 기존 증거가 scope 밖이라 `0/4` 차단됨. 또한 `T-5ec4dfe7aa`의 `test_fullauto_20261203.log`가 게시 10분 뒤 덮어써져 해시 불일치(`019b40ad` vs `e450ee87`) 확인(F1).
- **권고**: (a) 생산자 `<state>/artifacts/<task_id>/` 규약 · (b) 기존 4건 이관 · (c) 깨진 테스트 1건 갱신을 한 회차로 묶어 반영 + F1 정정 행 게시.

## 안건 3. 폐기 판정 `🔬-up-shadow-entry-gap-r2` 예약 일시정지
- **근거**: 2026-12-04 03:48 KST 9일차 전진 실측에서 `B·D·E·F` 4팔 모두 `PF < 0.85` 중단 규칙 도달 (`stop_discard` 전이).
- **권고**: `paused: true`로 일시정지해 체크 슬롯 1개 확보.

## 안건 4. `forward_bounds.py` 실데이터 원장(`evidence.sqlite3`) 확보
- **현황**: 로컬·Drive에 v2 `evidence.sqlite3` 자체가 없어 합성 원장 교차 대조만 완료. Cloud 실행 산출물을 Drive로 받을 수 있는지 확인 필요.
