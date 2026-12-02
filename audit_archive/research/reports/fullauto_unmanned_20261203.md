# FULLAUTO — 완전 무인 자동 연구개발 실행기 완성·6대 실증

- 대상 요청: `GPT-PICKLE-FULLAUTO-20261202-01` (REQUEST·HIGH, 2026-12-02 23:21:24 KST)
- ACK: `PICKLE-ACK-20261203-02` (PICKLE_OUTBOX A15, 2026-12-03 00:31:42 KST)
- 구현 경로: `research/fullauto/` (격리 패키지, AI 호출 0)
- 실행 상태(운영): `research/.fullauto/state/`
- 실증 증거: `research/fullauto_evidence/`
- 경계: 실거래·추천·승격 잠금(`live_enabled=false`) 유지 · 운영 DB·기존 운영 스크립트 변경 0 · 신규 예약 등록 0 · AI 호출 0

---

## 1. 결과 요약

| # | 실증 | 결과 | 핵심 수치·증거 |
|---|---|---|---|
| ① | 단위·통합 테스트 | **PASS 35/35** | `01_unit_tests.log` (unittest, 9.9s — 회차 부하에 따라 9.9~19.3s) |
| ② | 무인 실행 2회 | **1회차 정상 처리 → 2회차 신규 없음(멱등)** | run1 `20261203T004000-e6f103` ok(3단계 실행) / run2 `20261203T004007-77fdaa` idle(0단계). `tasks.json` sha256 `7d6e77ca…807f` 두 회차 동일, 산출물 `511097f2…88e4f` 동일 |
| ③ | 재시작 복원 | **research 완료 직후 중단 → 재개 시 누락·중복 0** | crash run exit 4, `resume_step=test`, 재개 후 REPORTED·attempts 0·RUNNING 전이 1회·research 산출물 재계산 0 |
| ④ | 실패 주입 | **제한 재시도(1회) → FAILED 보존 → 수동 재개 성공** | 1회차 QUEUED attempts=1(exit 5), 2회차 FAILED attempts=2(오류 원문·단계 보존), 알림 모의 1건 + 2회차 중복 억제, reopen 후 REPORTED |
| ⑤ | 중복 실행 방지 | **동시 lease 차단 + stale lock 회수** | 살아 있는 임차인 → exit 3(held), `tasks.json` 생성 0. 죽은 PID+TTL 초과 → `reclaimed/pid_dead` 기록 후 정상 1건 실행, 다음 회차 idle |
| ⑥ | 스케줄러 샌드박스 | **quiet/fired/failed 3종 실측 후 시험 폴더 삭제** | `scheduled-action check` quiet(exit 1) → fired(exit 0, 신규 8행 열거·pending 저장) → failed(exit 2, 404 notFound 사유) → 기준선 복구 후 quiet. `scheduled-actions/🧪-fullauto-check-시험` 삭제 완료 |

추가로 메시지 처리 경로(원장 행 → ACK+RESULT 게시)를 실제 실행기로 돌려
2행 신규 → ACK 2 + RESULT 2 = 4행 게시, 같은 fixture 재실행 시 추가 게시 0 을 확인했다(`02b_message_path`).

---

## 2. 구현 (research/fullauto/, 10 모듈 + 템플릿)

| 모듈 | 역할 |
|---|---|
| `util.py` | 원자적 JSON(tmp→fsync→replace), 해시, KST 시각, JSONL 로그, 손상 파일 보존 |
| `lease.py` | PID/TTL 배타 잠금. 살아 있는 임차인은 `held`, 죽은 PID·TTL 초과는 `reclaimed`(사유·이전 소유자 기록) |
| `ledger.py` | GPT_OUTBOX 증분 수신(커서·pending·handled), `select_new`, `OutboxQueue`, `OutboxPoster`(`gog sheets append --input RAW`) |
| `dag.py` | 작업 DAG. `QUEUED→RUNNING→TESTED→REPORTED`(+FAILED), 단계 checkpointer, 제한 재시도, reopen |
| `research_job.py` | 단계 분리된 결정론 연구 러너: `step_research`(presurge_link selftest) → `step_test`(산출물 4항 검사) → `step_evaluate`(3시장×5리드 지표·문턱 판정·다음 가설) |
| `orchestrator.py` | 회차 실행(수신→DAG→단계→보고→heartbeat→알림→Drive), checkpoint 복구, `probe`(check.sh 관측), `status` |
| `drive_store.py` | Drive 업로드 + **재다운로드 SHA-256 일치** 검증(drive_sync_v3 `GogDrive` 재사용), 비밀 패턴 파일 스킵 |
| `notify.py` | 장애·정지 알림(기존 Telegram 경로, 6시간 중복 억제, `TG_MOCK_DIR` 모의 모드) |
| `cli.py` | `cycle`·`drain`·`probe`·`status`·`post`·`selftest` |
| `evidence_demo.py` | ②b·③·④·⑤ 실증 재현 드라이버 |
| `templates/check.sh`, `templates/HANDOVER.md` | 기존 예약에 붙일 0원 check.sh 와 인계 절차 |

### 회차 종료 코드

| 코드 | 의미 |
|---|---|
| 0 | 처리함(단계 실행 또는 원장 게시) |
| 1 | 할 일 없음(quiet) |
| 2 | 원장 수신·설정 오류 |
| 3 | 다른 회차가 lease 보유(held) |
| 4 | 회차 중단(crash 주입 포함) |
| 5 | 일부 작업 실패(degraded, 재시도 대기 포함) |

### 상태 계약 (`research/.fullauto/state/`)

```
ledger_cursor.json  {"message_id","at","rows"}      pending_ingest.json  [fact,…]
handled_ids.json    [message_id,…]                  tasks.json           DAG 전체
artifacts/<task>/   research.json·test.json·job.json·evaluate.json
outbox_queue.jsonl  queued/posted/failed            heartbeat/latest.json (정지 감지 입력)
runs/<run_id>.json  회차 기록                       cycles.jsonl         1줄 요약
lock.json·lock_history.jsonl                        hypotheses.jsonl     시도한 가설 지문
```

수신 순서는 **pending 저장 → 커서 전진 → 작업 생성 → pending 삭제**로 고정했다.
커서가 전진한 뒤 작업 생성 전에 죽어도 `pending_ingest.json` 을 다음 회차가 복구하고,
작업 키가 `message_id` 라서 다시 만들어도 하나다(멱등).

---

## 3. 6대 실증 상세

### ① 단위·통합 테스트 — 35/35 PASS
`python3 -m unittest research.tests.test_fullauto -v` → `Ran 35 tests … OK` (제출 번들 로그 9.912s, 재실행 12.7~19.3s).
범위: util 4 · lease 4 · ledger 6 · dag 4 · research_job 4 · orchestrator 6 · notify 1 · drive 2 · probe 1 · 실제자산 2 · (회차 멱등/크래시/실패/lease/게시/probe 포함).
네트워크·AI 0, gog/텔레그램/Drive 는 가짜 runner 로 대체, 쓰기는 임시 폴더만.
실제 자산 2건은 `presurge_link --selftest`(ok=8)와 `presurge_link_20261203.json`(15세포·3시장)을 그대로 읽는다.

### ② 무인 실행 2회 — 운영 상태 폴더에서 실제 실행
```
run1 20261203T004000-e6f103  mode=drain exit 0  status=ok    6s
  원장 16행 기준선(최초 1회) → 신규 0 · 자율연구 슬롯 20261203 신규 생성
  research ok=8 (1.88s, stdout sha 5851311…) → test 4항 PASS → evaluate 15세포/11통과(73.3%)
  최선 세포 KR 리드 5분 net_tp +3.2176%p CI하한 +3.03, precision 0.35, recall 0.737
  다음 가설 H-FWD-SAMPLE(min_fwd 16) · health heartbeat 연동 ok(0.35s)
run2 20261203T004007-77fdaa  mode=drain exit 1  status=idle  4s
  신규 0 · 같은 슬롯 작업 재생성 0(self_task_new=false) · 실행 단계 0 · tasks 1건 REPORTED 유지
```
멱등 증거: `tasks.json`·`job.json` 의 sha256 이 두 회차에서 **바이트 단위로 동일**.
사람 입력·수동 트리거 없이 `cli.py drain` 만 실행했고, 이 명령이 check.sh fired 뒤 `action.md` 가 지시하는 본문이다(§5).

### ③ 재시작 복원
`FULLAUTO_INJECT_CRASH=after:research` → exit 4, `crash.resume_step=test`,
`checkpoint={"next":"test"}`. 재개 회차에서 research 산출물의 `at`·sha256 이 그대로(재계산 0),
test→evaluate→report 완주, `attempts=0`, RUNNING 전이 1회, task 1건·message 1건(중복 0).

### ④ 실패 주입·제한 재시도
`FULLAUTO_INJECT_FAIL=research`
- 1회차: attempts 1, `QUEUED`(재시도 대기), exit 5
- 2회차: attempts 2 → `FAILED`, `error={"step":"research","message":"injected failure…"}` 보존
- 알림: 텔레그램 모의 1건(`message_id 900001`) + 2회차 중복 억제(`suppressed`)
- `reopen` 후 재실행 → research/test/evaluate/report 완주, `REPORTED`

### ⑤ 중복 실행 방지
- 살아 있는 임차인(`Lease(ttl=120)`)이 lock 보유 → 새 회차 exit 3(held), `tasks.json` 생성 0
- 죽은 PID + 2시간 지난 heartbeat lock → `reclaimed`(reason `pid_dead`) 기록 후 정상 실행 1건
- 이어서 같은 슬롯 재실행 → idle(exit 1)

### ⑥ 스케줄러 샌드박스 (미등록 시험 액션)
`scheduled-action check scheduled-actions/🧪-fullauto-check-시험`
| 경우 | 결과 |
|---|---|
| 최초(기준선 없음) | `quiet` exit 1 (16행 기준선 설정) |
| 커서를 `GPT-PICKLE-P01-20261202-01` 로 되돌림 | `fired` exit 0 — 신규 8행 열거, `state/probe_pending.json` 저장 후 커서 전진 |
| 시트 ID 오류(404) | `failed` exit 2 — stderr 에 `Google API error (404 notFound)` 사유 |
| 기준선 복구 | `quiet` exit 1 |
시험 폴더는 삭제 완료(`scheduled-actions/🧪-fullauto-check-시험` 없음). fired 시 열거된 8행은
이미 `PICKLE_OUTBOX` 에 ACK/RESULT 가 있는 행들이며(C02·HEALTH·FULLAUTO·PRESURGE 등), 새로 처리할 것이 없다.

---

## 4. 경계 준수

- **실거래·추천·승격 잠금 유지**: 실행기는 매수·추천·승격·발송 코드를 호출하지 않는다. 산출물은 `research/fullauto/`·`research/.fullauto/state/`·`research/fullauto_evidence/` 뿐이다.
- **운영 DB·기존 운영 스크립트 변경 0**: 읽기만 했다(`presurge_link_20261203.json`, `presurge_link.py --selftest`).
- **신규 예약 0**: `scheduled-action register` 를 부르지 않았다. 활성 22개 예약·체크형 20개 상한은 그대로다.
- **알림**: 실제 텔레그램 발송 0. 실증은 `TG_MOCK_DIR` 모의 모드(네트워크 0)로 했다. 운영 회차에서 실패가 나면 같은 경로로 사용자에게 간다.
- **AI 호출 0**: 표준 라이브러리 + 기존 결정론 모듈만 사용.

---

## 5. `🔄-gpt-협업-3시간-자료-조회` 0원 check.sh 인계안

`research/fullauto/templates/` 참조. 절차 요약:

1. `check.sh` 복사: `install -m 755 research/fullauto/templates/check.sh "scheduled-actions/🔄-gpt-협업-3시간-자료-조회/check.sh"` + `state/` 생성
2. `action.md` 본문 끝에 실행 지시 추가:
   `python3 <WORKSPACE>/research/fullauto/cli.py drain --state <WORKSPACE>/research/.fullauto/state --max-tasks 3 --health`
3. 등록 전 `scheduled-action check` 로 quiet 확인(fired 면 `state/probe_pending.json` 을 먼저 처리하고 drain 1회로 소비).
4. 되돌리기: `check.sh`·`state/` 삭제, `action.md` 문단 제거. 실행기 상태는 영향 없다.

동작: 신규 `message_id` 가 있으면 exit 0(fired) → 액션 회차가 drain 실행 → ACK/RESULT 게시(중복 message_id 는 전송 안 함) → 실패만 알림. 신규가 없으면 exit 1(quiet) → 회차를 열지 않는다. 관측 1회는 `gog --readonly sheets get` 1회(AI 0, 약 1~2초).

---

## 6. 남은 한계

- 실제 예약 등록은 하지 않았다(인계안만). 3시간 주기 실행은 사용자 승인 뒤 등록 시점부터.
- ②의 1회차는 "신규 GPT 행 0 + 자율연구 슬롯 1건"을 처리했다. 신규 행이 있는 경우의 처리 경로는 ②b(fixture, 실제 실행기)로 실증했고, 게시는 가짜 poster 로 확인했다(실 원장 오염 방지). 실 원장 게시 자체는 이 RESULT 행을 `cli.py post`(OutboxPoster, 실제 gog)로 기록하며 실증했다.
- 자율연구 슬롯은 일 1건이다. 3시간 액션에 붙이면 8회/일 회차가 열리지만 실행 작업은 슬롯 1건 + 신규 행만이다(멱등).
- 다음 가설은 지표 규칙 기반(6종) 결정론 선정이다. 새 데이터가 쌓여 지표 지문이 바뀌면 다음 후보가 나온다.
- `presurge_link` selftest 1.88초·평가 JSON 읽기만 하므로 회차 비용은 사실상 0원이다.

---

## 7. 제출 기록 (2026-12-03 00:31~00:47 KST)

| 항목 | 값 |
|---|---|
| ACK | `PICKLE-ACK-20261203-02` — PICKLE_OUTBOX A15, reply_to `GPT-PICKLE-FULLAUTO-20261202-01` |
| RESULT | `PICKLE-RESULT-20261203-02` — PICKLE_OUTBOX A16, 같은 reply_to (본문 3,725자) |
| RESULT 게시 경로 | `research/fullauto/cli.py post` → `ledger.OutboxPoster`(실제 `gog sheets append --input RAW`) |
| 재조회 | A15 ACK 1행 · A16 RESULT 1행 확인, 같은 reply_to 에 중복 0 |
| Drive | VALIDATION `1mtJ5J3qEqPoIfhi_zXxMflkPHhysLU1I`, 5파일 모두 재다운로드 SHA-256 일치 |

정정(v2): ① 러너 시간 표기를 제출 번들 로그 값(9.912s)으로 맞추고 재실행 범위를 병기했다.
이 v2 문서가 최종본이며 v1(`FULLAUTO_20261203_report.md`)은 같은 내용에 이 정정만 빠진 판이다.
