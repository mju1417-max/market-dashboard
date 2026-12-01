---
title: "🔬 UP Shadow 수신정렬 연구"
kind: scheduled-action
schedule:
  - repeat: interval
    every: 5m
---

업비트 연구 Shadow 를 **수집기가 끝난 직후**에 돌려, 결정 지연·행동가능 신호 수를 실측하는
연구 전용 측정기다. GPT 46차 지시 P0-A(수신시각 정렬)의 실행체이며, 운영 수집기·예산·
forward_tracks·거래 코드는 건드리지 않는다.

## 매 회차(5분) — `check.sh` 가 AI 없이 수행

1. 라이브 수집기 DB(`scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db`)를 `mode=ro` 로만 읽는다.
2. `bar_receipts` 로 종목별 **최신 실수신 봉**을 잡는다(그 봉이 결정봉).
3. 그 봉까지만 특징을 계산해 `feature_available_at <= decision_at` 을 지키고,
   결정 시각(실행 시각) **이후 마감되는 첫 봉 종가**를 진입가로 기록한다(`entry_at > decision_at`).
4. 동결 모델(`research/.p45_shadow/fold_models.pkl` 마지막 fold)로 규칙·로지스틱·LightGBM
   상위 3건(종목당 60분 쿨다운)을 남긴다.
5. 결과는 `state/live_signals.jsonl`(행 단위 7시각 원장), 회차 인덱스는 `state/runs.jsonl`,
   마지막 실행은 `state/last_run.json`, 상태는 `state/check_heartbeat.log`.
   같은 수신 사이클이면 아무것도 쓰지 않는다(중복 측정 방지).

## 하루 1회(06:00~06:59 KST) — `check.sh` 가 AI 없이 끝낸다(0원)

2026-11-23 정욱님 승인(`#13892`)으로 다이제스트도 AI 를 깨우지 않고 텔레그램으로 직송합니다.
`check.sh` 가 다이제스트 체인(`p49 --stage digest`)을 끝낸 회차에 `research/up_shadow_digest_close.py` 를 돌려:

1. 지난 24시간 측정 사실(회차 수, 결정 지연 중앙/p90, 60·120·300초 이내 비율, 신호 건수)과
   누적 종목별 지연(`research/.p46_shadow/alignment.json`, 마지막 계산 시각 표기), 특이사항
   (실행 공백·러너 정지·수신 공백·체인 실패)을 **한 메시지**로 만들어 텔레그램에 보냅니다
   (`research/.telegram_config.json` 의 기존 설정, `telegram_reporter.Telegram`).
2. `state/last_digest.json` 을 닫고 `state/digest_history.jsonl` 에 한 줄 남깁니다.
3. **주의(실측)**: 체크 샌드박스는 자기 `state/` 밖이 읽기전용이라 `p46 --stage ingest`·`--stage alignment`
   는 `research/.p46_shadow/` 쓰기에서 막힙니다(2026-11-23 실측: `sqlite3.OperationalError: unable to open database file`).
   그래서 원본 `state/live_signals.jsonl` 은 그대로 두고 다이제스트에 "연구 DB 적재 보류(체크 환경 쓰기 차단)"로 적습니다.
   적재는 쓰기가 되는 AI 회차(아래 폴백)에서 합니다.
4. 발송 실패(설정·네트워크) 시에만 `exit 0` 으로 AI 폴백을 엽니다(하루 1회까지만 — 그 뒤로는 조용히 넘어감).

검증용 스위치: `state/.digest_force`(06시가 아니어도 다이제스트 회차로 봄) + `state/.digest_dry`(발송 없이 본문만 `state/p49_digest/close.log` 에 남김).

## 이 실행(AI)이 열렸을 때 — 폴백 회차

`check.sh` 는 평시·다이제스트 직송 성공 모두 `exit 1`(quiet)이라 정상적으로는 열리지 않습니다. 열렸다면 다이제스트 텔레그램 직송이 실패한 회차입니다:

1. `state/p49_digest/close.log` 끝부분과 `state/p49_digest/chain.log` 의 `close rc=` 로 원인(설정·네트워크)을 확인합니다.
2. 쓰기가 되므로 **미뤄 둔 적재를 지금 합니다**: `python3 research/p46_up_shadow_causality_and_models.py --stage ingest --state-dir scheduled-actions/🔬-up-shadow-수신정렬-연구/state` → `--stage alignment`.
3. 같은 내용을 정욱님께 텔레그램으로 한 번 보내고 `state/last_digest.json` 을 닫습니다(라이브 폴백 마커 `state/digest_fallback.json` 은 하루 1회 제한용).

## 지켜야 할 경계

- 쓰기는 이 폴더 `state/`(체크)와 `research/.p46_shadow/`·`research/reports/`·`evaluation_summaries/`(턴)뿐.
- 라이브 수집기 `check.sh`, 3시장 액션, 예산, forward_tracks, 모의투자·실거래 코드는 **수정 금지**.
- 이 측정은 연구 전용이다. 어떤 신호도 실거래·모의투자로 보내지 않는다.
- 표본이 작을 때(수신검증 회차 수백 미만) 성과를 주장하지 않는다. 지연·인과성 사실만 말한다.
- 수집기가 15분 이상 멈춰 있으면(최근 봉 수신 없음) 그것을 특이사항으로 알린다 — 측정 불가는 정상이 아니다.
