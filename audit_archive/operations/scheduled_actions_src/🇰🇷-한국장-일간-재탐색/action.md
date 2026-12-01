---
title: "🇰🇷 한국장 일간 재탐색"
kind: scheduled-action
schedule:
  - repeat: interval
    every: "5m"
---

> **2026-11-24 84차 복구·재개** — 11-23 의 `rc=-9` 는 **메모리가 아니라 회차 예산 초과**였습니다. `research/kr_daily_step.py` 가 `lab` 자식 프로세스에 44초 상한(`subprocess.run(timeout=min(budget,52))`)을 주는데, `strategy_lab.py` 가 ① 격자를 부분 생성하고 돌아온 뒤 `finalize_market` 에서 **예산 없는 `build_grid` 를 다시 시작**해 44초를 넘겼고(→ SIGKILL, rc=-9), ② 격자 재개 지점(`start_si`)을 읽기만 하고 0부터 다시 만들어 진행이 멈춰 있었습니다. 실측 최대 메모리는 269MB(2GB 대비 13%)로 OOM 이 아닙니다.
> 수리: `finalize_market` 은 격자가 미완결이면 build_grid 를 부르지 않고, 격자 재개가 실제로 이어지며, 세션 청크는 시장별 실측 소요(KR 14초)로 계획해 회차 상한을 넘기지 않습니다. 같은 단계가 3회 실패하면 **하루 한 번만** 경보하고 그날 재시도를 멈춥니다(5분마다 알림 반복 금지).
> 검증: 격리 사본(`research/.p84_track_b/kr_rerun_test3/`)에서 격자 생성 → lab 5세션 → report → surge PUBLISHED 까지 **9회차 전부 rc=0**으로 완주(최대 297.7MB). 이 액션은 `paused` 없이 다시 돕니다. 수리 전 실패 원본은 `research/.p84_track_b/kr_rerun_test/progress_before.json` 에 보존했습니다.

한국장 마감 뒤 **AI 호출 0**으로 그날 데이터의 폭등공식 재역추적·5대기법 랩 재채점·요약을 갱신하는 무과금 파이프라인입니다. 2026-11-20 제29차 P0-6에서 신설했습니다 — 이전에는 AI 보고 회차가 열려야만 `research/daily_rerun.py`(하루 약 401초 = 폭등공식 183.8초 + 랩 153.7초 + 요약 64.3초)가 돌아서, 보고가 빠진 날은 재탐색이 통째로 비었습니다.

## `check.sh`가 하는 일 (정상 회차는 항상 `exit 1` quiet — AI 를 깨우지 않습니다)

1. **워터마크 확인**: 운영 1분봉 DB(`scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db`)의 마지막 봉 날짜가 오늘(KST)인지 읽기전용으로 확인합니다. 오늘 봉이 아직 없으면 아무것도 하지 않습니다(미완결 날을 채점하지 않음).
2. **창 제한**: 평일 16:05~19:30 KST 에만 단계를 돕니다(장 마감 15:30 + 일봉 확정 15:46 이후).
3. **작업 분할**: 하루치 일을 회차당 **한 단계**씩만 돌립니다(60초 셸 상한). 단계는 `lab`(`strategy_lab.py --market KR --session-chunks --finalize`, 세션별 청크로 40~50초 단위) → `report`(`daily_rerun.py --market kr --skip-run`, 요약 md) → `surge`(폭등공식 `surge_miner.py --market KR --stage next`) 순서입니다.
   - **`surge` 는 이제 `--stage` 상태머신으로 돌립니다(제30차 P0-A).** `PENDING→PREPARED→FEATURES_DONE→SEARCH_DONE→EVALUATED→VERIFIED→PUBLISHED` 를 40초 회차 여러 번으로 나눠 완주하며, 체크포인트는 `state/surge_stage/checkpoint.json` 에 남습니다. 진행 중이면 `partial` 로 기록하고 다음 회차가 이어받으며, `PUBLISHED` 일 때만 `state/evolved_rules_kr.json` 이 원자적으로 교체됩니다(중간 실패 시 이전 정본 유지).
   - 단계마다 자체 `timeout`(surge 45초·lab 50초·report 30초)과 엔진 내부 예산을 줍니다.
4. **이어하기·오류 복구**: 진행 상황은 `state/progress.json`(날짜별 단계 상태·시도 횟수·소요·로그 꼬리)에 남습니다. 실패한 단계는 다음 5분 회차가 재시도하고, 같은 단계가 3회 연속 실패하면 그때만 `exit 2` 로 올려 사람/AI 가 보게 합니다. 성공한 단계는 같은 날 다시 돌지 않습니다.
5. 산출물은 모두 이 액션의 `state/` 안에 둡니다(예약 실행은 자기 `state/` 밖이 읽기전용이므로 `SURGE_OUT`·`LAB_CHUNK_ROOT`·`LAB_OUT_DIR`·`DAILY_OUT` 을 state 로 돌립니다).

## 산출물 경로

- `state/evolved_rules_kr.json` — 그날 데이터로 다시 적합한 폭등공식(조건·청산·검증 성적). `--stage` 러너가 **모든 단계·검증을 통과했을 때만** 원자적으로 교체합니다.
- `state/surge_stage/` — 폭등공식 단계 실행기 작업장: `checkpoint.json`(입력 서명·실험 ID·단계·청크 진행·산출물 해시), `features/chunk_*.npz`(종목 배치), `merged/*.npy`(병합 행), `regime/`(시장 방향 원자료·집계), `units/*.json`(검색·평가 단위 산출물)
- `state/lab_chunks/KR/<experiment_id>/sess_XX_<day>.npz` — 5대기법 세션별 청크(체크포인트·재개 단위)
- `state/strategy_lab_KR.json` — 세션 전부가 끝났을 때만 원자적으로 교체되는 최종 랩 결과(미완결이면 이전 검증본 유지)
- `state/daily/kr_latest.md` — 그날 요약(전일 대비 폭등공식·랩 변화, 전진검증 장부 현황)
- `state/progress.json` — 단계 진행·시도·오류 꼬리. `state/check_heartbeat.log` 한 줄 = 시각·상태·소요·요약.

## 이 실행(AI)이 열렸을 때

`check.sh` 는 진행 중에도, 끝난 뒤에도 `exit 1` 이라 정상적으로는 열리지 않습니다. 열렸다면 같은 단계가 3회 연속 실패한 경우입니다:

1. `state/progress.json` 의 `steps.<단계>.tail` 과 `state/logs/*.log` 끝부분에서 원인을 확인합니다(대개 네이버/Yahoo 응답 지연, `.lab` 격자 캐시 부재, 또는 `research/` 쓰기 시도).
   - `surge` 단계라면 `state/surge_stage/checkpoint.json` 의 `stage`·`units`·`errors` 와 `state/surge_stage/units/verify.json` 을 먼저 봅니다. 검증 실패는 게시를 막고 이전 정본을 그대로 둡니다.
2. 고친 뒤 `scheduled-action check scheduled-actions/🇰🇷-한국장-일간-재탐색` 으로 조용(quiet)을 확인합니다.
3. 정욱님께는 **그날 재탐색이 끝내 실패해 폭등공식·랩 갱신이 비었다**는 사실이 확인될 때만 알립니다. 단계 하나가 늦어진 것은 알리지 않습니다.
4. 같은 단계가 3회 연속 실패하면 `progress.json` 의 `steps.<단계>.gave_up_alarm=true`·`gave_up_at` 이 남고, 그날은 더 시도하지 않습니다(다음 회차는 조용). 원인을 고친 뒤 재시도하려면 `state/progress.json` 의 해당 단계 `status` 를 지우거나 날짜가 바뀌기를 기다립니다.

이 액션은 실거래·주문·알림 발송을 하지 않습니다. 사람에게 나가는 것은 없습니다.
