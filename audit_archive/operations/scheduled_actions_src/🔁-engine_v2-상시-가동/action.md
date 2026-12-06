---
title: "🔁 ENGINE_V2 상시 가동"
kind: scheduled-action
schedule:
  - repeat: interval
    every: "5m"
flexible: false
---

`ENGINE_V2`(사전등록 `ENGINE-V2-FWD-20261206-01`)의 **24시간 무인 러너**다. 정욱님이 승인한
A144 지시(GPT-PICKLE-ENGINE-ALWAYS-ON-20261206-01)에 따라, 5분마다 `check.sh` 가 **AI를 깨우지
않고** Python 만으로 한 회차씩 돌린다. **AI 호출 0 · 새 API 수집 0 · DB `mode=ro` · 발송/추천/승격/
실거래(`live_enabled=false`)/12-8 embargo 무변경.**

러너 본체: `research_isolated/engine_v2_20261206/always_on/runner.py`
- 모든 상태·원장은 **이 폴더 `state/`** 에만 쓴다(체크 샌드박스는 자기 `state/` 밖이 읽기 전용).
  `state/ledger.jsonl`(해시 사슬 원장) · `state/runs.jsonl`(회차 1줄) · `state/checkpoint.json` ·
  `state/summary.json`(최신 요약 — 3시간 감시·04시 보고가 읽는 값) · `state/windows/{D}.json`.
- 연구 기록 사본은 `research_isolated/engine_v2_20261206/always_on/` 에 두고, 연구 회차가 동기화한다.

## 매 회차(5분) — 하는 일

1. `flock` 배타잠금 + `lease`(90초) — 겹치면 `SKIP_BUSY` 로 조용히 끝난다(중복 동결 금지).
2. 만기 채점: `D+900+300` 이 지난 동결 중 아직 채점 안 된 창을 **멱등**으로 채점한다
   (`MATURITY` 는 창당 1회, 이미 있으면 건너뛴다). 예산이 모자라면 다음 회차로 넘긴다.
3. 결정 창 동결: 다음 정각 분 `D`(300초 배수)에 맞춰 **D 이전 수신분만**으로 특징을 만들고
   6개 엔진(+유동성 기준선, A137 순위)의 확률·선택 top3·차단 사유·전체 시장 분모를 원장에 append
   한 뒤 `fsync` 한다. `fsync` 완료가 `D` 를 넘으면 `SEAL_LATE`(채점 거부)로 남긴다.
4. 신선도 게이트(60초): EVENT_AGE / RECEIPT_AGE / STORE_AGE 중 하나라도 걸리면 그 종목은
   **기권 사유와 함께 분모에 남는다**(사후 재구성·소급 예측 없음).

## 회차 시작 시각(위상) 계약 — 중요

러너는 `D` **45초 전**(20~60초 허용)에 시작해야 60초 체크 상한 안에서 `D` 전 `fsync` 를 끝낼 수 있다.
`schedule` 은 5분 간격이고 `flexible: false` 다. 이 액션을 **등록하거나 `action.md` 를 저장한 시각**이
위상이 되므로, 위상이 `D-45`(초 = 15, 분 ≡ 4 mod 5, 예: `:04:15`·`:09:15`)가 되도록 등록·저장한다.
위상이 어긋나면 러너는 `SKIP_EARLY`/`SKIP_LATE` 로 **사실만 남기고 조용히** 끝난다(거짓 동결 금지).
`state/summary.json` 의 `last_run.lead_before_D` 가 계속 20~60 밖이면 위상을 다시 맞춘다.
(2026-12-06 18:44·18:59·19:09·19:29 KST 재저장으로 위상을 `D-45` 로 재정렬했다. **위상이 맞은 뒤에는 이 파일을 저장하지 않는다** — 저장 시각이 곧 위상이라 다음 회차가 취소되고 위상이 밀린다. `scheduled-action check` 시험도 같은 이유로 돌리지 않는다.)

## 종료 코드

- `exit 1`(quiet) = 정상. 동결·만기·기권·건너뜀 기록을 남기고 AI 를 깨우지 않는다.
- `exit 2` = DB 읽기 불가·모델 서명 불일치·러너 예외 같은 **관측 실패**. 사유는 `state/last_error.txt`.
- `exit 0` = AI 회차로 사람이 봐야 할 사실이 있다는 뜻(현재 경로는 없음 — 있으면 stdout 을 읽는다).

## 이 실행(AI 회차)이 열렸다면

1. `state/last_error.txt`, `state/checkpoint.json`(`fail_streak`), `state/runs.jsonl` 끝 3줄을 읽는다.
2. 원인을 고친다. **모델·사전등록·게이트·문턱은 바꾸지 않는다** — 바꿔야 하면 새 `research_id` 다.
3. 고친 뒤 `python3 research_isolated/engine_v2_20261206/always_on/runner.py once --state-dir <이 폴더>/state --trigger repair`
   로 1회 확인하고, 결과를 `PICKLE_OUTBOX` 에 남긴다.
4. 정욱님께는 "상시 가동이 멈췄다/복구됐다"와 원인 한 줄만 보고한다(정상 회차는 조용히 지나간다).

## 경계

- 쓰기: 이 폴더 `state/` 만. 읽기: `upbit_1m.db`(mode=ro), 동결 모델, 사전등록·설계 파일.
- 새 유료 AI 회차·추가 API 수집량·비용·권한·기존 수집/알림/04시 보고/실거래 변경 금지.
- 이 원장은 **연구 전용**이다. 어떤 예측도 알림·추천·실거래로 나가지 않는다.  
