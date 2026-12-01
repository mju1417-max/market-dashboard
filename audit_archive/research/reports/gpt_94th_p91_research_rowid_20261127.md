---
title: "🔬 제94차 — P91 시각 대조 · 연구 체크포인트 재개 · rowid 무효화"
---

# 제94차 — P91 시각 대조 · 연구 체크포인트 재개 · rowid 무효화

- 작성: 2026-11-27 13:00 KST · 백그라운드 작업 `handoffs/🔬-94차-p91대조-연구체크포인트-rowid무효화`
- 근거 지시: `research/directives/gpt_94th_p91_and_40trades_20261127.md`(2026-11-27 12:33 KST, msg #20171) **완료 기준 1~3항**
- 백데이터: `research/evaluation_summaries/gpt_94th_p91_research_rowid_20261127.json`
- 경계: 실거래·자동주문·동결 전략·발송 잠금(`live_enabled=false`) **변경 0**, 외부 발송 **0**, `📉-스캔-커버리지-감시`·`🇰🇷-한국주식-패턴-분석` 폴더 **수정 0**.

## 0. 요약 — 지시 1~3항의 상태

| 항 | 결과 | 핵심 수치·증거 |
|---|---|---|
| 1) P91 수신·판단·진입 가능 시각 대조 + 별도 게시 | **완료** | 전진 신호 **15건**(과거 재생 0) · **행동 가능 창 15/15 음수**(중앙 −134초) · 원장 −2.33%/건 vs 대조 팔 −2.01%/건(청산 14건) · 사전 기준 **전부 미충족** → `전진검증 중·비거래`. `research/p91_shadow_latest.json` 신규 + `monitor/latest.json`의 **분리 섹션 `p91_shadow`** 게시 확인 + 04시 보고 전용 블록 |
| 2) `budget_stop` vs `no_new_data` 분리·체크포인트 재개 | **완료(격리 검증)** | 원인 3건 규명·수리. 사본 원장에서 `새 입력+예산 4초 → budget_stop(run_key 기록)` → `다음 회차 38초 → completed·tested 272` → `이후 회차 전부 no_new_data`. 교대 현상 소멸 |
| 3) `MAX(rowid)` 참고값·검증 시각·자동 무효화·캐시 실패 기록 | **완료(테스트 10/10 PASS)** | DB 교체(inode)·크기 감소(삭제·VACUUM)·rowid 감소에서 검증값 자동 무효화 확인 · 캐시 갱신 실패 시 `last_error`·`last_failed_at`·`stale_age_sec` 게시 확인 |

---

## 1. P91_UP_DIPRESUME_R1 — 최초 수신 · 판단 · 진입 가능 시각 대조 (지시 1항)

집계기: **`research/p91_shadow_report.py`**(신규, 읽기 전용) → `research/p91_shadow_latest.json`.
규칙·엔진(`runner/p91_up_shadow.py`)은 **한 줄도 바꾸지 않았다** — 집계·게시만 연결했다(지시대로 `fetch_log` 0.13초 개선 유지).

### 1.1 표본 분리 (엄격)

| 구분 | 내용 |
|---|---|
| **전진(이 문서의 표본)** | `state/p91_up_shadow.json` 의 `capture_class=prospective` **15건** — 등록(2026-11-27 08:03) 이후 판단 시각 신호 |
| 등록 전 봉(catch-up) | **0건** |
| 과거 재생 | `research/.p91/shadow_replay_20261124.json`(11-24 08:19~11-25 10:19) — **표본에서 제외**, 수치 인용만 |

### 1.2 시각 대조 — 신호 15건 전부

| # | 종목 | 봉(판단 기준) | 최초 수신 | 판단 | 진입 가능 | 행동가능창 | 상태 | 원장 순손익 | 대조팔 손익 | 실현 최고 | 참조 대비 |
|---|---|---|---|---|---|---|---|---:|---|---:|---:|---:|---:|
| 1 | KRW-USDS | 11-27 09:42 | 11-27 09:43 | 11-27 09:46 | 11-27 09:43 | -36s | CLOSED | +3.2144 | +2.761 | 12.46 | +9.08 |
| 2 | KRW-EGLD | 11-27 09:46 | 11-27 09:48 | 11-27 09:51 | 11-27 09:48 | -94s | CLOSED | -2.4885 | -3.858 | 3.61 | +0.23 |
| 3 | KRW-ME | 11-27 09:55 | 11-27 09:58 | 11-27 10:01 | 11-27 09:58 | -134s | CLOSED | +0.1274 | -0.850 | 2.46 | -0.92 |
| 4 | KRW-ME | 11-27 10:01 | 11-27 10:03 | 11-27 10:06 | 11-27 10:03 | -114s | CLOSED | -0.5276 | +0.455 | 2.63 | -0.75 |
| 5 | KRW-WAVES | 11-27 10:03 | 11-27 10:08 | 11-27 10:11 | 11-27 10:08 | -268s | CLOSED | -2.1490 | -1.747 | 3.12 | -0.26 |
| 6 | KRW-TOKAMAK | 11-27 10:05 | 11-27 10:08 | 11-27 10:11 | 11-27 10:08 | -142s | CLOSED | -1.3671 | +0.096 | 0.88 | -2.50 |
| 7 | KRW-SLX | 11-27 10:13 | 11-27 10:18 | 11-27 10:21 | 11-27 10:18 | -282s | CLOSED | -0.6245 | +4.790 | 2.34 | -1.04 |
| 8 | KRW-0G | 11-27 10:27 | 11-27 10:28 | 11-27 10:31 | 11-27 10:28 | -47s | CLOSED | -3.3349 | -3.351 | 0.00 | -3.38 |
| 9 | KRW-EGLD | 11-27 10:30 | 11-27 10:33 | 11-27 10:35 | 11-27 10:33 | -139s | CLOSED | -10.1384 | -8.616 | 0.14 | -3.24 |
| 10 | KRW-ME | 11-27 10:50 | 11-27 10:54 | 11-27 10:56 | 11-27 10:54 | -181s | CLOSED | -1.5087 | -2.163 | 2.62 | -0.76 |
| 11 | KRW-SKY | 11-27 11:11 | 11-27 11:13 | 11-27 11:15 | 11-27 11:13 | -77s | CLOSED | -5.2744 | -5.274 | 1.69 | -1.69 |
| 12 | KRW-EGLD | 11-27 11:12 | 11-27 11:13 | 11-27 11:15 | 11-27 11:13 | -17s | CLOSED | -8.0484 | -8.198 | 0.22 | -3.16 |
| 13 | KRW-USDS | 11-27 11:48 | 11-27 11:53 | 11-27 11:57 | 11-27 11:53 | -260s | CLOSED | +0.4066 | -1.314 | 3.47 | +0.09 |
| 14 | KRW-BIRB | 11-27 11:50 | 11-27 11:53 | 11-27 11:57 | 11-27 11:53 | -142s | CLOSED | -0.8521 | -0.855 | 0.13 | -3.25 |
| 15 | KRW-EGLD | 11-27 12:02 | 11-27 12:03 | 11-27 12:06 | 11-27 12:03 | -28s | OPEN | - | -4.099(대조만 측정) | - | - |

- **행동 가능 창(action window) = 진입가 시각 − 진입 가능 시각.** 15건 전부 음수(중앙 **−134초**, 10~90% −268~−28초).
  즉 원장의 체결가(‘신호봉 다음 봉 시가’)는 **그 봉을 실제로 받은 시각보다 앞선 가격**이다 → 규칙 원장 손익은 집행 가능 가격이 아니다.
- 최초 수신 − 봉 마감: 중앙 **134초**(28~268초) · 판단 − 수신: 중앙 **159초**(146~230초). 5분 회차·데이터 지연(최근 회차 264초)과 일치한다.
- 신규 신호는 이번 시간대에 **15건**에서 늘지 않았다(12:31 이후 회차 신규 0 — 규칙이 드물게 발동).

### 1.3 비용 차감 손익 — 원장 vs 대조 팔 (왕복 0.1999%)

| 팔 | 표본 | 승률 | 건당 | 합계 | PF | 95% CI(백분위 부트스트랩) | 상위3 제외 평균 |
|---|---:|---:|---:|---:|---:|---|---:|
| **규칙 원장**('신호봉 다음 봉 시가' 진입·60분 종가) | 14 | 21.43% | **−2.3261%** | −32.565% | 0.103 | −4.2150 ~ −0.6728 | −3.3012% |
| **대조 팔**(‘수신 이후 첫 1분봉 시가’ 진입·동일 청산·동일 비용) | 14 | 28.57% | **−2.0090%** | −28.126% | 0.224 | −4.0082 ~ −0.1582 | −3.2847% |

- 대조 팔은 **분석용**이다(규칙 변경 아님·런너 무변경). 진입 지연은 중앙 **38초**(수신 후 다음 봉까지).
- 두 팔은 **원장에서 청산된 같은 14건**으로 센다(분모 일치). 아직 청산 전인 1건(KRW-EGLD)은 원장 손익이 없고, 대조 팔만 -4.0988%로 측정됐다(`extra_measured_not_closed`).

### 1.4 사전 고정 승격 기준 적용 (91차 spec 그대로)

| 기준 | 요구 | 규칙 원장 | 대조 팔 |
|---|---|---|---|
| 성숙 표본 | 200건 | 14 ❌ | 14 ❌ |
| 일 블록 | 10개 | 1 ❌ | 1 ❌ |
| 비용 차감 95% CI 하한 | > 0 | −4.22 ❌ | −4.01 ❌ |
| PF | > 1.05 | 0.103 ❌ | 0.224 ❌ |
| 상위 3건 제외 평균 | > 0 | −3.30 ❌ | −3.28 ❌ |
| **판정** | | **`전진검증 중 · 비거래`** | **`전진검증 중 · 비거래`** |

- `live_enabled=false` 유지, 승격 없음. 표본이 기준의 7% 수준이므로 **손익 수치를 성과로 읽지 않는다**.
- 다만 91차 OOS 보고(+0.22%/건)와 이번 14건(−2.01%/건, 대조 팔)은 **방향이 반대**다. 하루·1블록 표본이라 판정 근거는 아니지만, 다음 성숙 구간에서 tail(1번 +2.76%, 7번 +4.79%) 의존이 남는지 지켜볼 항목이다.

### 1.5 게시(별도 집계)

| 표면 | 내용 | 상태 |
|---|---|---|
| `research/p91_shadow_latest.json` | 신호 15건 전체(수신·판단·진입가능·행동창·손익·실현/참조 상승폭) + 두 팔 집계 + 판정 (2026-11-27 13:02 재생성) | 생성 완료 |
| `monitor/latest.json` → `p91_shadow` | **집계만**(종목·가격 없음). 기존 +5% 집계와 합산 금지 문구 포함 | 13:05 게시본에서 **실조회 확인**(closed 14·−2.3261%/건) |
| 04시 보고 | `research/p91_blocks.py::p91_shadow_block` → `daily_report_generator.py` 블록 목록 등록 | 생성기 실제 실행(rc=0)으로 본문 삽입 확인 |

---

## 2. 연구 회전 — `budget_stop` / `no_new_data` 분리와 체크포인트 재개 (지시 2항)

### 2.1 원인(실측 진단)

운영 하트비트(`🔬-자가발전-패턴-연구/state/check_heartbeat.log`)는 08:38~12:08 동안 **`budget_stop` 과 `no_new_data` 가 30분마다 교대**했고 `tested` 는 계속 0이었다. 원인은 셋이다.

1. **게이트 순서**: 엔진이 DEV 입력 서명(`dev_content_hash`)을 `MIN_EVAL_SEC(27초)` 예산 게이트 **뒤**에서 계산했다. DEV 가 그대로인(재평가 불필요) 회차도 예산이 모자라면 `budget_stop` 으로 기록됐다.
2. **재개 실마리 없음**: 예산 중단 회차는 `run_key` 를 남기지 않았다(11:08 `run_key=null`, `deferred=[]`). 다음 회차는 무엇을 이어할지 몰라 적재·보존을 처음부터 다시 했다.
3. **감시자 덮어쓰기**: `timeout_guard`(예산+1.2초)가 체크포인트를 `run_key=null`·`engine={}` 로 덮어썼다(12:08). 앞서 한 일이 기록에서 사라졌다.

### 2.2 수리 내용

| 파일 | 변경 |
|---|---|
| `research/auto_researcher.py` | `dev_sig_of()` 를 예산 게이트 **앞**으로. 결과는 `research_meta`(`dev_sig_precheck`)에 캐시하되 **DEV 구간에 새 행이 없을 때만** 재사용(인덱스 조회, 실측 캐시 2.0초/미캐시 6.2초). 새 입력인데 예산 < 27초일 때만 `budget_stop` + **`run_key`·`input_snapshot_id`·`eval_gate`** 기록. `publish_rotation_progress()` 로 진행 중 `rotation_runs` 행에 run_key 선기록(감시자가 끊어도 남는다) |
| `research/generation_rotation.py` | `pending_eval` 판정 · **4단계(272 격자) deferred** · ⑤~⑧도 `eval_pending` 이면 deferred(평가 전 저장·Shadow 등록 금지) · `stop_reason`(`completed`·`no_new_data`·`budget_stop_eval_pending`·`timeout_guard`) 분리 · 감시자가 체크포인트 `run_key`·엔진 요약을 **보존**(`run_key_source` 표기) · 이전 회차 값이 이번 엔진 결과를 덮어쓰지 않게 수정 |
| `🔬-자가발전-패턴-연구/check.sh` | 평가 우선 회차 판정을 `eval_pending`/4단계 deferred 기준으로(구 조건은 호환 유지) · 하트비트에 `stop=`·`eval=` 필드 |
| `🔬-자가발전-패턴-연구/action.md` | 위 동작·검증 기록 |

### 2.3 격리 검증 (운영 원장 사본 · 쓰기 0)

`knowledge.db` 사본(`tmp/rot94/`)과 격리 상태 디렉터리에서 돌렸다. 운영 원장·운영 상태는 쓰지 않았다.
먼저 현재 run_key 의 `research_runs` 행을 지워 “새 입력이 생긴” 상황을 만들었다.

| 회차 | 예산 | 결과 | stop_reason | deferred | tested |
|---|---|---|---:|---:|---:|
| 1 | 4/22초 | `budget_stop` | **budget_stop_eval_pending** | 4,5,6,7 | 0 |
| 2 | 38/50초 | **`completed`** | completed | - | **272** (passed 0) |
| 3 | 30/40초 | `no_new_data` | no_new_data | - | 272 |
| 4 | 4/22초 (예전엔 budget_stop) | **`no_new_data`** | no_new_data | - | 272 |
| 5 | 30/40초 | `no_new_data` | no_new_data | - | 272 |

- 회차 2의 `resume_decision=resume_checkpoint`(같은 run_key·같은 입력 스냅숏) — 체크포인트에서 이어 272개 격자를 완주했다.
- 서명 캐시를 지운 상태에서 돌린 별도 회차는 감시자(`timeout_guard`)가 실제로 발동했고, 그때 체크포인트는 **`deferred=[4,5,6,7,8]`·`run_key` 보존·`run_key_source=running_row`** 로 남았다 → 다음 회차가 `completed`(272)로 회복했다.
- 교대 현상은 재현되지 않았다: 같은 서명에서는 예산이 4초여도 `no_new_data` 로 끝난다.

### 2.4 남은 확인

- **실제 예약 환경 검증**: `scheduled-action check scheduled-actions/🔬-자가발전-패턴-연구` → `outcome=quiet, exit_code=1`(정상). 그 회차(13:01:34 KST)는 `status=ingest_partial`(신규 96행 적재, 엔진 37.6초)로 끝났고, 하트비트에 **`stop=ingest_partial eval=ingest_partial`** 필드가 처음 찍혔다 — 새 필드가 운영 로그에서 동작한다. 종전 같으면 이 회차는 timeout_guard(def=5,6,7,8)로 잘렸을 가능성이 높다(12:08 43초 timeout_guard).
- 운영 30분 회전은 다음 예약 회차부터 새 코드로 돈다(이 작업 중 운영 원장 쓰기는 이 검증 회차 1회뿐). 04시 보고 전에 `state/check_heartbeat.log` 의 `stop=`/`eval=` 필드로 실제 분리를 확인한다.
- 평가가 실제로 “돈이 되는 후보”를 찾는 것과는 별개다 — 이번 수리는 **멈춘 평가를 다시 돌게 만든 것**이고, 272개 격자 통과는 여전히 0건이다.

---

## 3. `MAX(rowid)` 무효화 · 캐시 실패 기록 (지시 3항)

### 3.1 변경 (`research/monitor_research_20261120.py`)

| 항목 | 이전 | 이후 |
|---|---|---|
| `MAX(rowid)` 표기 | 참고값이라는 표기 없음 | `candle_count_label="빠른 참고값(MAX(rowid)) — COUNT(*) 와 다를 수 있다"`, 정확값은 `candle_count_method=count_exact`+`candle_count_verified_at` |
| 검증값 무효화 | rowid 불일치만 사실상 반영 | `_db_identity()`(크기·mtime·inode·device) + `_identity_change()` + `_invalidate_dbfacts()` — **DB 교체(inode/device)·크기 감소(삭제·VACUUM·아카이브 분할)·rowid 감소·mtime 역행** 시 자동 무효화(`invalidated_at`·`invalidate_reason`·`invalidated_snapshot` 보존, 게시물에 `candle_count_verified_invalidated`·사유) |
| 검증 실행 경로 | 문서에만 적힘 | `verify_counts(invoked_by=…)` 가 호출 경로·`publish_path=false` 기록. **5분 경로(`check.sh ⓪ --refresh`)는 이 함수를 호출하지 않음**(grep 0건), 호출 지점은 04시 `action.md` 165행 하나 |
| 캐시 갱신 실패 | 게시물에 캐시 나이만 | `mark_refresh_attempt/ok/fail` + `cache_health()` — `last_error`·`last_failed_at`·`stale_age_sec`(직전 정상값 나이)·`attempt_unfinished`(timeout/강제종료)·`consecutive_failures`. 상태 `mr_refresh_state.json` + 게시 `monitor/latest.json → research_cache_health` |

`research/collab_ledger.py` 는 게시 시점에 `research_cache_health` 를 **라이브로** 계산해 싣는다(캐시 문서 안의 값은 한 회차 낡을 수 있으므로).

### 3.2 검증 — `research/test_p94_rowid_invalidation.py` (10/10 PASS)

| 케이스 | 기대 | 결과 |
|---|---|---|
| `verify_counts` 가 파일 신원·호출경로 기록 | `equal=true`·`db_identity.inode`·`publish_path=false` | PASS |
| 변화 없음 → 정확값 사용 | `count_exact`·`verified_at` | PASS |
| 행 삭제(rowid 감소) | 무효화(`rowid_decreased`)·스냅숏 보존·참고값 전환 | PASS |
| 재검증 | 무효화 해제·정확값 복귀 | PASS |
| VACUUM(크기 감소) | 무효화(`size_decreased`, 28,672→20,480B) | PASS |
| DB 파일 교체 | 무효화(`db_replaced`) | PASS |
| 갱신 시도가 안 끝남(timeout) | `attempt_unfinished=true`·`last_error=timeout_or_killed`·`last_failed_at` | PASS |
| 정상 갱신 | 실패 기록 소거·`last_ok_at`·`consecutive_failures=0` | PASS |
| 문서에 `cache_health` 포함 | `cache_state`+`cache_health` | PASS |
| 예외 실패 | `last_error=TimeoutError…`·`consecutive_failures=1` | PASS |

산출물: `research/test_results/verify_p94_rowid_20261127.json`.

### 3.3 운영 확인

- 12:54:50 KST 5분 회차의 `--refresh` 가 새 코드로 성공(`mr_refresh_state.json`: `last_ok_at 12:54:54`, 실패 0). 게시본 `monitor/latest.json`(13:05:12 갱신)에 `research_cache_health`(last_ok_at·stale_age_sec·last_error=null·attempt_unfinished=false)와 `p91_shadow` 가 함께 실렸다(실조회 확인).
- 봉 수 provenance 에 `candle_count_label`·`candle_count_verified_invalidated`·`db_identity_now` 가 실린다(KR 실측).

---

## 4. 변경 파일 · 백업 · 경계

| 구분 | 경로 |
|---|---|
| 신규 | `research/p91_shadow_report.py` · `research/p91_shadow_latest.json` · `research/test_p94_rowid_invalidation.py` · `research/build_94th_report_data.py` · `research/test_results/verify_p94_rowid_20261127.json` |
| 수정 | `research/p91_blocks.py`(+`p91_shadow_block`) · `research/daily_report_generator.py`(블록 등록 1줄) · `research/collab_ledger.py`(+`p91_shadow`, +`research_cache_health`) · `research/auto_researcher.py` · `research/generation_rotation.py` · `research/monitor_research_20261120.py` · `🔬-자가발전-패턴-연구/check.sh`·`action.md` · `🌅-매일-04시-종합-성과-리뷰-보고서/action.md`(verify 필드 설명) |
| 백업 | `research/backups_94th_p91/*.pre_94th_20171`(수정 전) · `*.after_94th_20171`(수정 후) · `README.md`(복원 절차) · 복원 스크립트 `research/backup_94th_p91.py`·`_b.py` |
| 경계 | 실거래·자동주문·동결 전략·`live_enabled=false` 변경 **0** · 외부 발송 **0** · `📉-스캔-커버리지-감시`/`🇰🇷-한국주식-패턴-분석` 수정 **0** · 운영 `knowledge.db` 쓰기 **0**(사본만) · 원천 1분봉 DB `mode=ro` |

## 5. 한계 · 미검증

1. P91 표본 15건(청산 14)·일 1블록 — 판정 아님. 대조 팔도 같은 15건의 판단이라 **표본 부족**을 공유한다.
2. 운영 회전의 새 동작은 다음 예약 회차부터 확인 가능(이번 작업은 사본 검증).
3. 실제 DB 교체·VACUUM 사건은 이번 작업 중 발생하지 않아 무효화는 **합성 케이스**로만 검증했다.
4. P91 예상 상승폭은 여전히 **미측정**(신호별 예측식 없음) — 참조값(3.38%)과 실현값 차이만 쌓는다.

## 6. 다음 단계 제안

- N1: P91 진입을 ‘수신 이후 첫 봉 시가’로 바꾼 **변형 Shadow**를 같은 사전등록 방식으로 추가(이번 대조 팔이 −2.01%/건이므로 그대로 승격할 근거는 없다 — 규칙 변경은 별도 spec 필요).
- N2: 연구 회전의 `budget_stop` 발생률·`tested` 를 30분 회차 로그에서 24시간 집계해, 서명 캐시가 실제로 재평가를 막지 않는지 점검.
- N3: 04시 `--verify-counts` 결과에 이번 `db_identity` 가 쌓이므로, US 라이브/아카이브 분할 때 자동 무효화가 실제로 걸리는지 그 시점에 확인.
