---
title: "🔬 P1·P2 독립 Shadow 전진"
kind: scheduled-action
paused: true
schedule:
  - repeat: interval
    every: "5m"
---

54차에서 **2026-11-22 08:24:02 KST 에 동결된** 두 원형(`P1_rule_struct` 규칙+구조필터, `P2_natural_rule_chase_demote` 규칙+추격 위험 순위 하향)을 **동결된 규칙·게이트·예산·쿨다운 그대로** 5분마다 평가해 독립 원장에 쌓는 연구용 Shadow다. 실제 주문은 절대 실행하지 않는다(자동 주문·실거래 비활성 유지). GPT 「제55차 독립검증 결과에 따른 긴급 수정 지시」 P0~P3 실행기이며, 2026-11-22 10:5x 신뢰성 7대 수정(독립 청산·봉품질·잔량·해시 일치·무과금 감시)을 반영했다.

## 이 액션의 동작 (AI 호출 0원, 경보만 exit 2)

`check.sh`가 5분마다 `research/p55_prospective_shadow_runner.py --tick`을 한 번 돌린 뒤 `research/p55_shadow_watchdog.py`로 상태를 판정한다.

- **정상(신호 0건 포함)**: `exit 1`(quiet). AI를 깨우지 않는다.
- **경보**: `exit 2`. 예약 시스템이 복구 turn을 연다. 조건은 ①연속 오류 3회 ②직전 tick과 간격 12분 초과(실행 누락) ③이번 실행이 tick 기록을 남기지 못함(tick_missing) ④마지막 tick이 12분보다 오래됨.

## 이 액션이 (예외적으로) 열렸을 때

1. `state/last_tick.json`의 `errors`·`blocking_reason`·`exit_eval`과 `state/ticks.jsonl` 마지막 줄을 읽는다.
2. `state/pipeline_diagnostics.jsonl` 마지막 줄에서 단계별 통과/차단 수(`blocks.causality_violation`·`missing_bar`·`incomplete_bar`·`stale_quote`·`insufficient_depth`·`budget`·`cooldown`)를 확인한다.
3. `python3 research/p55_prospective_shadow_runner.py --status --db "state/prospective_shadow.db"` 또는 `--report`로 누적 신호·체결·탈락·열린 포지션·순손익을 센다.
4. `research/p55_shadow_watchdog.py --state-dir "state"`를 직접 돌려 경보 사유를 확인한다.
5. 원인을 확인해 보고한다. **동결 파라미터·규칙·게이트를 이 자리에서 바꾸지 않는다.** 바꿔야 한다면 새 버전 동결로만 한다.
6. 정상 무신호 회차는 그대로 기록한다. 조건을 완화해 신호를 만들지 않는다.

## 매 tick 동작 순서

1. **미청산 포지션 독립 청산 평가(최우선)**: `round_already_evaluated`·수집 지연·신규 후보 0건과 무관하게, 열린 포지션이 있으면 짧은 WS 호가(4초)로 청산을 먼저 판정한다. 목표 +5% / 손절 −3% / 60분. `state/ticks.jsonl`의 `exits`와 `last_tick.json`의 `exit_eval`에 결과가 남는다.
2. **회차 평가**: 판단시각이 지났고 판단봉이 수집기에 도착한 가장 최근 5분 회차. 판단시각은 회차마감 + 98.1초(동결 fast lag).
3. **차단은 사유별로 분리 기록**: `rejections`의 `stage`/`reason`이 `causality_violation`(후착 봉), `missing_bar`(직전 5분 봉 공백), `incomplete_bar`(봉 마감 전 수신), `stale_quote`(호가 나이 >5초), `insufficient_depth`(30단 잔량 < 100만원), `budget`, `cooldown`, `duplicate`로 나뉜다.

## 인과성·품질 규칙

모든 정상 신호는 `first_received_at <= decision_at` 그리고 `feature_available_at <= decision_at`을 만족해야 한다. 판단시각 이후 도착한 봉(예: KRW-POD +592초, KRW-PUFFER +586초)은 `causality_violation`으로 차단한다. 여기에 더해 **누락 봉**(직전 5분 중 빠진 봉 → 5분 특징이 공백을 건너뛰어 계산됨)과 **불완전 봉**(봉 마감 전에 처음 받은 값)을 각각 별도 사유로 차단하고, **오래된 호가**(관측 후 5초 초과)는 진입·청산 어느 쪽도 체결로 기록하지 않는다.

## 실호가·잔량 규칙

진입은 Public WebSocket 30단 호가의 **ask VWAP**, 청산은 **bid VWAP**으로만 기록하며 호가 시각·수신시각·나이·판단시각 대비 지연·100만원 체결가능 금액을 함께 남긴다. **30단 누적 잔량이 100만원에 못 미치면 가상 전량체결로 기록하지 않는다**: 10% 이상이면 `partial_fill_insufficient_depth`로 실제 체결가능 금액·비율만 기록하고 손익은 그 금액 기준으로만 계산하며, 10% 미만이면 `unfilled_insufficient_depth`로 미체결 처리한다. 청산 쪽 잔량이 부족하면 `exit_insufficient_depth`로 청산을 미루고 포지션을 유지한다(실현손익 null 유지). 양쪽 호가가 없으면 `entry_price`·`exit_price`·`realized_return`·`net_return`은 null이다.

## 경계

운영 수집기(`📈-업비트-모의투자-분석`)의 `state/upbit_1m.db`는 **읽기 전용**으로만 읽는다. UP·KR·US 수집기·모델·예산·D70c·실거래 코드·운영 원장은 수정하지 않는다. REST 호출은 0건(수집기 429 무간섭), 자동 주문 없음, 동결 파라미터 변경 없음. 쓰기는 자기 `state/` 안에서만 한다.

실측 전진 원장: `state/prospective_shadow.db` (append-only, 삭제·핵심필드 덮어쓰기는 DB 트리거가 거부). 회차별 진단: `state/ticks.jsonl`(최근 400줄) · `state/pipeline_diagnostics.jsonl` · `state/last_tick.json` · `state/runner.log`. 연구측 사본: `research/.p55_prospective/`(읽기 전용 미러).

## 2026-12-01 회차 시간 예산 수리 — `timeout 52(rc=124)` 반복

증상: 09:49~11:03 사이 6회가 `timeout 52(rc=124)` 로 죽어 tick 기록 자체가 사라졌고,
`runner_timeout_streak=2` 가 AI 복구 경보를 열어 무료 플랜 사용량을 소모했다. 같은 코드가 수동 재체크에서는 6~10초에 끝났다.

실측 원인(`cProfile`, 12:47 회차 43.2초):
- `_symbol_coverage` **21.4초**(두 번 호출됨: 소스 수용 검사 + tick 진단), 그중 `select market, max(ts_kst) from candles_1m group by market`
  전수 집계가 4.8~5.6초 — 기한 검사는 질의 **전에만** 있어 질의 자체는 끊을 수 없었다.
- `_open_source` 16.4초(스냅숏 경로·재시도 포함), `evaluate_round` 11.9초.
- `patched_db_bars` 가 행마다 `strptime` 을 돌려 **137,394회 = 3.6초**.
- 그리고 이 모든 구간에 **하드 마감이 없었다** — `max_sec=35` 는 각 단계의 개별 기한일 뿐 전역 상한이 아니었다.

수리:
1. **전역 하드 마감**: `_arm_budget()`(SIGALRM)이 `max_sec+2` 초에 `BudgetStop` 을 올리고,
   청산·평가 구간에서 이를 받아 `blocking_reason=budget_stop:round_deadline` 으로 **부분 완료 저장 후 rc=0**.
   `BudgetStop` 은 `BaseException` 이라 곳곳의 `except Exception` 에 삼켜지지 않는다.
   예산 소진은 오류로 세지 않는다(rc=3 → watchdog `runner_failed` → AI 복구 호출을 막는다).
2. **마지막 알람**: 기록·저장 단계가 느려도 `max_sec+8` 초에 stdout 한 줄을 반드시 내고 끝난다(rc=124 원천 차단).
3. **질의 단위 기한**(`_query_deadline`, SQLite progress handler)으로 커버리지·깊은 지연 집계를 기한에서 중단.
   남은 예산이 10초 미만이면 깊은 검사를 생략한다.
4. **파싱 벡터화**: `_kst_epoch_array` 로 3.6초 → 0.03초.
5. **중복 회차 동시 쓰기**: `rounds` 삽입이 맨 `insert` 라 동시 실행 시 `IntegrityError: UNIQUE constraint failed:
   rounds.round_at` 로 tick 전체가 실패했다(2026-12-01 11:48 실측, runner_rc=3 경보). `insert or ignore` 로 멱등하게 바꿨다.
6. **단계별 소요 기록**: `pipeline_diagnostics.jsonl` 의 `timings_ms`(db_open·coverage·escalate·exits·evaluate).

실측(2026-12-01 12:05~12:10): 정상 회차 3.3~7.9초(수리 전 40~53초), 동시 3개 tick·같은 회차 실행 시 IntegrityError 0건·전원 rc=0.


보고서: `research/reports/gpt_p55_shadow_reliability_fix_20261122.md` · 회귀검증: `research/verify_p55_prospective_shadow.py`
