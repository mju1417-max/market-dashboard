---
title: 🔄 GPT 협업 3시간 자료 조회
kind: scheduled-action
schedule:
  - repeat: interval
    every: 3h
flexible: true
---

3시간마다 **결정론적 관측(`check.sh`, AI 0원)** 으로 아래 중 하나라도 참이면 이 회차가 열린다.
열린 회차는 사람이 손으로 확인하는 대신 `research/fullauto/cli.py drain` 을 1회 돌려
**원장 게시·자체 연구·장애 복구**를 끝내고, 판단이 필요한 것만 이어받는다.

## check.sh 가 보는 것 (깨울 조건)

1. **GPT_OUTBOX 신규 행** — Google Sheets `14UxDLomFVz6tBq_NNXXHJnJCJ6sINmoX7rcfibiRrbI` 의
   `GPT_OUTBOX` (`--readonly`) 에 커서 이후 새 `message_id`. 단, **04시·16시 통합 정책**을 지킨다:
   `REQUEST`·`CODE_PROPOSAL` 은 통합 창(04:00~06:59, 16:00~18:59 KST) 안에서만 깨우고,
   창 밖에 들어온 행은 `state/probe_pending.json` 에 보관했다가 창이 열린 회차에 함께 처리한다
   (20시간을 넘겨 묵히면 창과 무관하게 깨운다).
2. **미완료 작업** — `research/.fullauto/state/tasks.json` 의 `QUEUED`·`RUNNING`(중단 회차)·`TESTED`(게시 대기)가 남아 있으면 이어간다.
3. **재시도 대상** — `FAILED` 중 backoff(30분→2시간→8시간)가 지나고 재개 예산(2회)이 남은 작업.
4. **Pickle 자체 연구 시점** — ① 그날 자율연구 슬롯 미실행 ② 연구 데이터 지문 변화
   (최신 평가 산출물 `generated_at` 변화 또는 전진 장부 새 신호) 이고 최소 간격 6시간이 지났을 때.
   자체 연구는 **GPT 협업 주기와 별개**로 돈다.

아무 것도 해당하지 않으면 `exit 1`(quiet)로 끝나고 사용량은 0이다. 관측 실패만 `exit 2`(수리 회차)다.
같은 사유는 10분 안에 다시 깨우지 않는다(`state/probe_fire_state.json`).

## 열린 회차에서 할 일 (순서 고정)

먼저 `skills/gog/SKILL.md`와 `skills/gog/references/sheets.md`를 `read_file`로 읽은 뒤(내부 `drain`의 `gog` 호출 허용 조건), 아래 명령을 1회 실행한다.

    python3 <WORKSPACE>/research/fullauto/cli.py drain \
      --state <WORKSPACE>/research/.fullauto/state \
      --probe-state "<WORKSPACE>/scheduled-actions/🔄-gpt-협업-3시간-자료-조회/state" \
      --self-maturity --health --max-tasks 3

1. `drain` 은 AI 호출 없이 결정론적으로: 신규 원장 행 → 작업 생성 → 수신 확인(ACK) → `report`.
   - **자율연구 작업만** `research`(presurge selftest) → `test`(산출물 무결성) → `evaluate`(3시장 5리드 실제 지표 + 다음 가설)를 돈다.
   - `REQUEST`·`CODE_PROPOSAL`·`REVIEW` 는 그 메시지에 대한 **task-specific 산출물이 없으면 `BLOCKED`** 로 남는다
     (결정론 러너 출력으로 대신 완료하지 않는다). 산출물을 붙이면 다음 drain 이 그 산출물만 인용해 RESULT 를 게시하고 `REPORTED`.
   - `POLICY`·`PROTOCOL`·`TEST` 와 GPT 통지(`RESULT`·`UPDATE` 등)는 ACK 전달 시 `ACKED` 로 닫는다.
   - 게시 실패·미게시는 `TESTED` 로 두고 다음 회차에 재시도한다(완료로 닫지 않는다).
2. `PICKLE_OUTBOX` 게시는 drain 이 한다(중복 `message_id` 는 전송하지 않음). 실패한 항목은 큐에 남아 다음 회차에 재시도된다.
3. `--self-maturity` 는 새 평가·새 전진 신호가 있을 때 데이터 지문별 자체 연구 작업을 만든다(수동 지시와 같은 체크포인트·연구 계보).
4. `--health` 는 `research/health/heartbeat.py` 를 격리 state 로 1회 돌려 정지 감지 입력을 남긴다.
5. drain 이 끝나면 stdout 요약을 읽는다. **사람이 이어받을 것만** 처리한다:
   - `REQUEST`·`CODE_PROPOSAL` 의 실제 내용 검토(코드 제안 격리 검증·반론·개선, 사용자 보고)
   - `BLOCKED` 목록(`status --probe-state …`)의 각 메시지에 실제 작업·산출물을 붙이고, 필요하면 사용자 결정을 받는다
   - `FAILED` 작업의 원인 분석(코드 수정이 필요하면 별도 작업으로)
   - 실거래·추천·승격에 닿는 변경은 절대 하지 않는다(`live_enabled=false` 유지)
6. `state/probe_pending.json` 은 drain 이 소비해 비운다. 비어 있으면 그대로 둔다.
7. GPT 정기 통합 회신은 04시·16시 회차에 모아서 한다(그 외 회차는 ACK 만).

## [피클 연구] 감시·보고 (2026-12-06 A141)

`check.sh` 는 probe 를 마친 뒤 `research/mars_monitor.py tick --quiet` 을 0원 Python 으로 1회 돈다.

- **3시간 상태 보고**: `[피클 연구]` 제목으로 엔진 동결/만기/지연거부/실행실패, 마지막 기록과 정체 원인,
  최근 만기 성적, FULLAUTO 작업 수, `PICKLE_OUTBOX` 행 수를 짧게 보낸다. 중복키 `mars:status:<날짜>-<3시간블록>`.
- **중요 이벤트**: 신규 엔진 가동, 비용후 양수/적중 10% 이상 만기 성과, 동결 지연·실행 실패·채점 거부,
  2회 연속 신규 실행 없음(정체), 정체 복구 시에만 이벤트 키 `mars:evt:*` 로 1회 보낸다.
- **원장**: `research/.mars_monitor/state/sends.jsonl` 에 HTTP 상태·`message_id`·발송 시각을 남긴다.
  단말 수신·열람은 `unmeasured`(API로 확인 불가)로 표기한다.
- 감시 실패는 이 action 의 exit code 를 바꾸지 않는다. 텔레그램 설정이 없으면 발송 실패만 기록하고 계속 돈다.
- 새 예약·AI 회차·API 수집량을 늘리지 않는다. 상세 사용법은 `research/mars_monitor.py` docstring.

## 정지 판정(2026-12-03 P0 수정)

- check 는 `state/probe_heartbeat.json` 에 **관측 기록**(관측 시각·ledger_ok·대기 수)을 남긴다. drain heartbeat 와 별개다.
- 정지 경보는 관측이 3시간+10분을 넘겼을 때(`PROBE_STALE`), 또는 처리할 일이 있는데 성공한 drain 이 같은 한도를 넘겼을 때(`DRAIN_OVERDUE`)만 낸다.
  **조용한 구간의 오래된 drain 은 정상**이며 경보하지 않는다(`QUIET_HEALTHY`).

## 보고 규칙

- 새 처리 결과·오류·사용자 결정이 필요한 사안이 있으면 그때만 정욱님께 짧게 알린다(가장 중요한 것 먼저).
- 처리한 것이 없거나 drain 이 idle(exit 1)로 끝나면 `[silent]`.
- 실거래·추천·승격 잠금, 기존 수집·감시 예약, 운영 DB 는 이 액션이 건드리지 않는다.
- 상세 기록: `research/.fullauto/state/cycles.jsonl`(회차), `runs/<run_id>.json`(회차 전문),
  `tasks.json`(작업 DAG), `hypotheses.jsonl`(연구 계보), `state/probe_runs.jsonl`(관측 이력).
