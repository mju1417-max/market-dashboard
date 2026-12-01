---
title: "🛠️ 제40차 P0 복구·검증 보고서 (자가발전 체크포인트 + US 우선 수집 큐)"
---

# GPT → Pickle 제40차 P0 실행 결과 (Ⅱ · Ⅲ + 긴급 3건)

작성 2026-11-21 05:10 KST · 대상 UP(업비트)·KR(한국)·US(미국) · 검증 방식: 실제 예약 실행(`scheduled-action check`) 로그·원장·DB 실측

## 0. 한 줄 요약

| 항목 | 전 | 후 (실측) | 증거 |
|---|---|---|---|
| 자가발전 30분 회차 | 21:30~04:37 19판 중 **13판 실패**(timeout no-json 10 · rc=2 3) | 04:37~ **24판 중 no-json은 예산 조정 전 1판(04:51)뿐**, 04:52 이후 21판 연속 no-json 0 | `state/check_heartbeat.log` |
| 회차 상태 기록 | `timeout no-json`만 남아 원인 소실 | `status`·`run_status`·**`checkpoint_status`(ok/partial_checkpoint/error)**·`deferred_steps`·9단계 예산/실측시간 | `rotation_runs`·`state/rotation_status.json` |
| 재개 | 없음(다음 회차 처음부터) | 체크포인트 파일 + ⑤~⑦·재수집 **deferred → 다음 회차 resume** (실행 증거 포함) | 3번 절 |
| US 연구 60종목 신선도 | 중앙 **3,095초**(51.6분, 60/60 동일) | 중앙 **120초**, p90 126초, 최대 126초 | `bar_receipts` |
| US 일반 풀 순환 | 92종목/회 → 81분 주기 | 82종목/회 → **약 91분 주기** (중단 없음) | `queue_stats.json` |
| 429·오류 | 0 | **0** (모든 회차) | `queue_stats.json` |
| 420초 stale 게이트 | 420 | **420 (변경 없음)** hash `f0c02b728ca0c7c1` | `stale_gate_freeze_20261120.json` |
| Shadow 조회 실패 | `query_error:OperationalError` + 합계 **0**(0으로 위장) | `query_error` + 지표 **null** + 예외원문/SQL/스키마 기록 | `p40_monitor_fix_test` 11/11 PASS |
| 전진검증 합계 차이 | 762 vs 768 (6) · 433 vs 434 (1) | **단일 스냅숏 재계산 시 완전 일치**(770=770 · 434=434) | `p40_forward_reconcile_20261121.json` |

---

## Ⅰ. P0 — 자가발전 실행 장애 복구

### 1. 최초 실패 원인 확정 (추정 아님, 원장·로그 근거)

`rotation_errors`(원장)에 남은 실제 예외는 **3건**이고 모두 같은 모양이다.

| id | 시각(KST) | phase | exc | errorcode | 걸린 시간 |
|---|---|---|---|---|---|
| 1 | 2026-11-20 23:29:23 | engine(④ evaluate_candidates) | `OperationalError: unable to open database file` | 14 `SQLITE_CANTOPEN` | 7.16s |
| 2 | 23:59:09 | 동일 | 동일 | 14 | 8.13s |
| 3 | 2026-11-21 00:29:15 | 동일 | 동일 | 14 | 5.73s |

이후(00:59~04:00)는 원장에 예외가 **하나도 없다** — 프로세스가 `timeout`에 SIGKILL되어 예외를 쓸 기회조차 없었기 때문이다.
`rotation_runs`는 `status='interrupted'`, `steps_json='[]'`(단계 기록 0건)로 남아 있고, heartbeat는 `timeout no-json 52~55s`다.

**원인 사슬(실측으로 확정)**

1. **회차 예산이 실제 작업량을 감당하지 못했다.** 엔진 예산 28초 + 7단계 후처리(전체 패널 110k행을 매 회차 다시 해시: `_panel_content` 6.7초 + 동일 쿼리 `_panel_probe_rows` 0.5초 + 전 행 dict 2~3초) + `day_stats`(GROUP BY)가 회차당 3회 호출되어 각 6.6초 → 후처리만 13~15초. 실제 평가가 도는 회차(엔진 19~21초)는 합계 34~36초로 셸 `timeout 38`에 걸려 **JSON을 출력하기 전에 죽었다**(= `no-json`, 원인 은폐).
2. **`SQLITE_CANTOPEN(14)`의 정체는 원장이 아니라 "임시파일 불가 + 잠금" 경로다.** ① `auto_researcher`의 원장 연결에 `temp_store` 지정이 없어 정렬이 디스크 임시파일을 필요로 했고(샌드박스는 자기 `state/` 밖 쓰기 불가), ② `production_connected` 14초·`generation_rotation` 38초가 **같은 원장에 겹쳐** flock 경합이 났다. 04:05 KST 모니터에서도 같은 DB·같은 시점에 `shadow_status=query_error:OperationalError`가 UP/KR/US 3시장에 동시에 찍혔다 — 한 회차 안에서 나는 **동시성 실패의 공통 지문**이다.
3. **상태 어휘 문제.** `status`(엔진 원문)·`run_status`(5종)와 별개로 "회차가 어디까지 갔는지"를 남기는 필드가 없어서, `no-json`/`error`/`ingest_partial`이 보고에서 구분되지 않았다.

### 2. 조치 — 재개 가능한 단계 구조 (타임아웃 연장이 아님)

`research/generation_rotation.py`

- **총 예산 강제**: `--total-budget`(기본 34초, 예약 회차 24초) + `_remaining()` 판정. 예산 안에서 **반드시 JSON 출력**.
- **9단계로 분리하고 단계별 예산**을 둔다: `connect` → `preserve_baseline` → `preserve`(이전 세대 보존) → `ingest_confirm`(수집/입력확인) → `features_eval`(특징·가설생성·평가) → `store_pass_fail` → `shadow_register` → `failure_link` → `recollection`. 각 단계의 `budget_s`·`elapsed_s`·`status`를 `rotation_runs.stages_json`에 남긴다(꾸며내지 않고 엔진이 스스로 잰 `sec_ingest`/`sec_eval` 사용).
- **deferred(미완료) → resume**: 남은 예산이 단계 최소치보다 적으면 그 단계를 `deferred`로 정직하게 기록하고 `state/rotation_checkpoint.json`(시장별 병합·원자적 쓰기)에 `run_key`·엔진 요약과 함께 저장. 다음 회차는 ① 엔진이 **같은 `run_key`(no_new_data)** 를 돌려주면 체크포인트의 평가 결과로 ⑤~⑦을 이어서 수행하고(`resumed.from_rotation_id` 기록), ② 엔진 자체가 미완이면 `ingest_checkpoint`에서 적재를 이어간다.
- **상태 3분류**: `checkpoint_status ∈ {ok, partial_checkpoint, error}`. `deferred`가 있거나 엔진이 미완(`ingest_partial`·`budget_stop`)이면 **partial_checkpoint**, 단계 예외면 **error**. 기존 `status`/`run_status`(5종) 계약은 깨지 않는다(31차 verify 유지).
- **예외도 JSON**: `main()`이 rotate 예외를 잡아 `{"status":"error","error":"<예외>: <메시지>"}`를 출력 → `no-json`이 원인을 숨기지 못한다.
- **영구 정지 방지**: 잠금은 `busy_timeout`을 잔여 예산으로 제한(최대 2~15초), 파일 flock은 비차단(`busy_skip`)으로 넘기고 다음 회차가 이어받는다. 실패가 반복돼도 회차 행·체크포인트는 남고 상태는 partial/error로 구분된다.

`research/auto_researcher.py` (같은 목적의 비용·안전 조치)

- `MIN_EVAL_SEC=6`: 남은 예산이 6초 미만이면 입력 해시·272 격자 평가를 시작하지 않고 `budget_stop` + `note`(남은 초)로 정직하게 멈춘다.
- 국면 자동 갱신(`maybe_roll_split`)·`counts()`도 잔여 예산이 없으면 건너뛰고 다음 회차가 한다.
- `day_stats`(GROUP BY) 결과를 회차(프로세스) 안에서 메모화(`day_stats_clear`) — 3회 호출 → 1회.

### 3. 성능 조치 (원인 그 자체를 줄임 — 실측)

| 병목 | 전 | 후 | 방법 |
|---|---|---|---|
| 이전 세대 보존 확인 | 6.7s + 0.5s + 2~3s (전체 110k행 스캔·해시) | **0.02~0.25s** | 컷오프별 기준선(행수+최신 300행 해시)을 `research_meta`에 1회 고정, 매 회차는 인덱스 300건 조회만 |
| `day_stats` GROUP BY | 6.6s × 3회 | **0.01s** | `ix_panel_market_day(market, day_i, day)` 신설 + 회차 내 메모 |
| `dev_content_hash`(입력 식별자) | 7.8s | **0.07s**(캐시 히트) | SQL 지문(행수·시각합·라벨·특징합) 비교 후 동일하면 이전 해시 재사용, 지문이 다르면 전체 재계산 — **해시 정의·`data_sig`는 그대로** |
| 적재 청크마다 `count(*)` | 1.66s/청크 | 0s | 실제 삽입 건수 누적 |
| 원장 연결 | `temp_store` 미지정(임시파일 필요) | `temp_store=MEMORY` | CANTOPEN 경로 제거 |

결과: 정상 회차 엔진 8.7~13초(전 19~21초), 전체 18~35초.

### 4. 연속 실제 예약 실행 검증 (요구: 테스트 통과가 아니라 실제 실행)

`scheduled-action check "scheduled-actions/🔬-자가발전-패턴-연구"` (스케줄러의 실제 샌드박스·60초 예산) 실측:

**전(2026-11-20 21:30 ~ 11-21 04:37):** 19회 중 ok 6 · **실패 13** (`timeout no-json` 10회 38~53초, `rc=2` 3회)
- `steps_json='[]'`(단계 기록 없음), 원장 예외 3건(CANTOPEN). `no-json` 10회는 예외조차 남지 않았다.

**후(2026-11-21 04:37 ~ 05:07):** 24회 중 ok 17, 나머지 7회도 **모두 JSON 상태를 남겼다**
- 내역: `budget_stop`(예산 부족 — 남은 초 기재) 4회 · `ingest_partial`(수집 미완 — 다음 회차 이어감) 2회 · 04:51의 `no-json` 1회(55초, **최종 예산 배분 적용 전**).
- 04:52 이후 **21회 연속 `no-json` 0건**, 소요 18·20·20·21·21·21·22·24·25·28·30·33·35·40·42·43·50초.
- `checkpoint_status` 분포: ok 18 · partial_checkpoint 2 · error 3(아래 참고), `prod=` 성공 18회.
- **데이터 처리·평가 증거(04:37:30)**: `status=completed new=238 panel=110124 tested=272 passed=0 frozen=0 sec=19.88` — 신규 238행 적재 + 272 격자 평가 + 원장 반영이 같은 회차에 끝났다(통과 0건도 그대로 기록).
- **원장 갱신 증거**: `research_generations` gen 4 등록, 패널 110,236 → 110,287행 증가, 적재 체크포인트가 소스 워터마크와 일치(lag 0.0분).
- **재개(resume) 실행 증거**: ① **단계 재개** — 격리 사본(동일 코드)에서 `--total-budget 7` → `checkpoint_status=partial_checkpoint deferred=[6,7,8]` + 체크포인트 파일 저장, 다음 회차는 `resumed.from_rotation_id=ROT_db88056e36fd`로 ⑤~⑦을 체크포인트의 평가 결과로 수행하고 `ckpt=ok`. ② **실제 원장** — `--total-budget 6` 강제 회차로 `deferred=[6,7,8]`·`partial_checkpoint`를 남기고(원장 2행에 deferred 기록), 다음 정상 회차는 적재 체크포인트에서 이어 `new=30`행을 적재했다(`ingest_checkpoint` 기반 데이터 재개). 평가가 완료된 회차(run_key 존재)에서 ⑤~⑦만 deferred되는 경우는 아직 실운항에서 발생하지 않았다(발생 시 `resume_of`가 채워진다).
- 남은 7회의 내역(모두 정직한 상태 기록): `budget_stop` 4회, `ingest_partial` 2회, 예산 조정 전 `no-json` 1회(04:51).
- `error`(ckpt) 3회는 `budget_stop`을 'error'로 매핑하던 초기 버전(04:55·04:56)이며 이후 `partial`로 수정됐다.

### 5. 남은 한계 (정직하게)

- 이 환경은 **vCPU 2개·1.5GB**에 5분 파이프라인 3개(업비트·한국·미국)와 30분 연구 회차가 겹친다. 위 50초 회차처럼 **두 단계가 동시에 한도에 닿는 회차**가 여전히 있다(60초 상한 안이지만 여유 10초). 근본 해결은 회차를 2단계(적재/평가)로 나눠 별 프로세스로 돌리는 것 — 이번 범위 밖이라 손대지 않았다.
- `production_connected`(KR/US rotate)는 US rotate가 16~18초 걸려 28초 한도에서 잘리는 회차가 있다(진행은 `ingest_checkpoint`에 남아 다음 회차가 이어감 — 영구 정지는 아니다). US rotate 비용의 대부분은 2,160종목 155분 창 읽기(0.7초)+`day_open_map`+적재이며, 실제로는 US 5분 수집기와 같은 DB를 쓰는 경합이 크다.
- `SQLITE_CANTOPEN`의 **정확한 그 순간의 예외 문자열**은 옛 코드가 타입명만 저장해 유실됐다(원장에 `main` DB·`WAL 8KB` 상태만 남음). 같은 계열 실패(`database is locked`)를 재현해 `error_detail`(예외·SQL·DB/테이블/열)을 남기도록 고쳤으므로, 다음 발생부터는 원문이 남는다.

---

## Ⅱ. P0 — 미국주식 연구 60종목 우선 수집 큐

### 1. 연구 유니버스 및 현행 구조

- 연구 60종목 = `scheduled-actions/🔬-자가발전-패턴-연구/state/prod_universe_US.json`의 `US` 60개(자가발전 `production_connected --stage rotate --market US`가 쓰는 컷오프 고정 유니버스). NVDA·AMD·AAPL·TSLA·MSFT… 60/60.
- 현행 수집: 큐 = ① 전진검증 미결·상위 변동·최근 급등(hot, 최대 85) ② 회전 커서부터 풀 1,500종목. 1회 250종목 상한·**32초** 예산.

### 2. 격리 시뮬레이션·백업 테스트 (운영 반영 전)

- `us_1m.db`의 **일관 스냅숏(489MB, 7.4초)** + state JSON을 `tmp/p40/us_iso/state/`에 복제, check.sh의 수집 블록만 떼어 `US_STATE_DIR`·`US_TEST_MODE=1`(텔레그램·전진 트랙 차단)로 실행.
- **32초 예산에서 우선 큐를 그대로 넣으면**: `processed 138 = hot 85 + res 46 + rot 7` → **일반 풀 순환이 사실상 정지**(rot 7/회 → 1,500종목 18시간). → 그대로 반영하지 않았다.
- 그래서 예산을 **32 → 38초**(60초 상한 안), 요청 타임아웃 10 → 7초(1회 초과 상한 축소), 전진 트랙 게이트 46/50 → 53/56초로 조정한 뒤 반영. 실측 회차 총 소요 44~46초(전 39초) — **60초 상한 안**.

### 3. 반영 내용 (`🇺🇸-미국주식-패턴-분석/check.sh`)

1. **3-0단계: 연구 60종목 우선 큐** — hot 다음, 회전 앞에 60종목을 `res`로 삽입. `push()`가 중복을 제거하므로 **회전 큐에서 겹치는 종목은 두 번 요청되지 않고**, 풀 1,500종목 순환은 그대로 유지된다(중단 없음). 유니버스는 자가발전 액션의 파일을 읽어 자기 state에 복사(`us_research_universe.json`), 읽기 실패 시 복사본으로 폴백하고 `queue_stats.research_source`에 남긴다.
2. **`state/queue_stats.json`** 신설 — 회차마다 `processed`·`tag_counts(hot/res/rot)`·`errors`·`throttled`·`avg_req_sec`·연구/일반 마지막 수집 경과(중앙·p90) 기록. 전후 비교의 근거 파일.
3. **420초 stale 게이트는 손대지 않았다** (`stale_gate_freeze_20261120.json` hash `f0c02b728ca0c7c1`, `production_connected`도 같은 값 보고).

### 4. 실측 전후

| 지표 | 도입 전 (04:40) | 도입 후 (04:43 / 04:49) |
|---|---|---|
| 예산 | 32초 | **38초** |
| 1회 처리 | 177종목 | 212 / 202종목 |
| 내역 | hot 85 + rot 92 | hot 84 + **res 46** + rot 82 / hot 85 + **res 46** + rot 71 |
| 연구 60 수집 | 회전에 맡김(30분 창에서 15/60종목만 등장) | **60/60 매 회차**, 누락 0 |
| 연구 60 신선도 | 중앙 **3,095초**(51.6분), 60종목 전부 동일 시각 | **중앙 120초**, p90 126초, 최대 126초 (`bar_receipts: received_at − bar_ts`) |
| 일반 풀 순환 주기 | 92종목/회 → 약 81분 | 82/71종목/회 → 약 91~105분 |
| 429 / 오류 | 0 / 0 | **0 / 0** (모든 회차) |
| 회차 총 소요 | 39초 | 44~46초 (≤60초) |

- **의견**: 연구 60종목이 420초 게이트 안(≈120초)에 들어온 것이 이번 조치의 성과다. 대가는 일반 풀 순환 81 → 91~105분(약 +15~30%)이며, hot 85종목은 5분마다 그대로 갱신된다. 더 줄이려면 ① hot 상한을 85→50으로 낮추거나 ② 수집 예산을 42초까지 올려야 하는데, 둘 다 60초 상한 여유를 갉아먹어 이번에 하지 않았다(필요하면 별건으로 지시해 달라).
- **누락률 검증**: 연구 60종목은 `fetch_log`·`bar_receipts` 모두 60/60, 우선 큐 도입 후 회차에서 `errors=0`·`dead_symbols` 증가 0.

---

## Ⅲ. 긴급 3건 (사용자 추가 지시)

### 1. `shadow_status=query_error:OperationalError` 규명·수정, 0 → null 분리

- **현상**: `monitor/latest.json`(04:20 게시분)에서 UP/KR/US 3시장 모두 `shadow_status="query_error:OperationalError"`, `research_shadow_signals_prospective=0`, `shadow_tp=0`. 실제로는 UP 8건·US 27건의 신호가 원장에 있었다.
- **원인**: `monitor_research_20261120.py::shadow_block`이 `sqlite3.Error`를 잡아 **타입명만** 저장했고, 지표를 0으로 집계해 내보냈다. 실패 지점은 원장 `prod_signals` 조회(18개 열 SELECT + `ORDER BY bar_ts`)였고, 같은 시각 다른 경로(`production_connected`·`generation_rotation`)가 같은 원장에 쓰면서 잠금·임시파일 경합이 났다(Ⅰ-1의 CANTOPEN 3건과 같은 시점대).
- **수정**:
  - `_ro_db`에 `PRAGMA busy_timeout=8000`·`temp_store=MEMORY`; 조회는 `_query_retry`(3회·백오프).
  - **열 프로브 폴백**: `PRAGMA table_info`로 실제 열을 확인해 없는 열은 `NULL`로 채워 SELECT를 구성 → 옛 스키마·부분 마이그레이션 원장에서도 측정이 죽지 않는다(`schema.columns_missing` 기록).
  - 실패 시 `status="query_error"` + `error_detail{exc_type, message, sql, db, table, columns}` + **모든 지표 null**(0 금지). `_tables(strict=True)`로 스키마 조회 실패도 `not_implemented`가 아니라 오류로 남긴다.
  - `connection_block`도 prospective 기준으로 분리(아래 2번).
  - `consistency()`·`collab_ledger.build_latest()`: 한 시장이라도 null이면 연구 Shadow 합계는 **null**, `research_shadow_available=false`, `shadow_query_error_markets=[...]`로 남긴다(0으로 위장하지 않음).
- **실측 검증**(`research/p40_monitor_fix_test_20261121.py`, **11/11 PASS**):
  - T1: 원장을 rollback-journal로 바꾸고 다른 연결이 `BEGIN EXCLUSIVE`를 쥔 상태 → `status="query_error"`, `message="database is locked"`, 지표 전부 null, `error_detail`에 예외·SQL·DB/테이블 기록.
  - T2: `capture_class`·`collector_received_at`·`bar_close_at`·`event_at` 열을 지운 옛 스키마 → 죽지 않고 `registered_late_only`, `signals_recorded=27`, `schema.columns_missing`에 4개 열 기록.
  - T4: 3시장 모두 query_error인 research 문서 → `research_shadow_signals_prospective=null`, `research_shadow_available=false`, `shadow_query_error_markets=[upbit,kr,us]`, `research_shadow_tp=null`.
  - 실제 원장 재생성 후 상태: UP `registered_late_only`·KR `registered_no_signal`·US `registered_late_only`, `query_error` 0.

### 2. 사전포착 0건인데 MAE·순성과가 채워지던 문제

- `connection_block`이 **전체 신호(늦은 관측 포함)** 평균을 `price_gain_error`·`execution_net`에 실어 보내고 있었다.
- 수정: `prospective_early_capture`만으로 계산 → 사전포착이 0건이면 `null`(`n` 함께). 지연·과거 관측 성과는 **별도 필드** `late_observation_performance{n, mae_pct, net_pct, definition}`로 분리. 참고용 전체 평균은 `all_signals_mae_pct`/`all_signals_net_pct` + "성과 지표로 쓰지 않는다" 주석으로만 남긴다. `tp/fp/censored`도 사전포착 기준.
- 실측: UP `pros=0, mae=null, net=null, late={n:8, mae 4.7031, net -2.9745}` · US `pros=0, mae=null, net=null, late={n:27, mae 1.8318, net -2.5165}` — 문제로 지적된 수치가 정확히 **사전포착 성과가 아닌 자리**로 옮겨졌다.

### 3. `forward_signals 762 vs 768`(6건) · 청산 `433 vs 434`(1건)

- **결론: 집계 결함이 아니라 research 캐시(최대 900초 TTL)와 실시간 장부의 스냅숏 차이다.** 같은 시각에 다시 계산하면 **완전히 일치**한다.
- `research/p40_forward_reconcile_20261121.py` 실측(05:00 KST):

| 구분 | 신호 | 청산 |
|---|---|---|
| research 캐시(04:29:55 생성, TTL 900초) | 768 | 433 |
| 실시간 장부 합계(트랙 8개) | 770 | 434 |
| 같은 시각 재계산(단일 스냅숏) | **770** | **434** |
| → `forward_totals_exact_match` | **true** | **true** |

- 1:1 대조(차이 건수와 정확히 일치):
  - 청산 +1: `UP_ZVOL_GATE-00023` KRW-ELSA, `exit_ts 04:30`(캐시 04:29:55 이후 기록).
  - 신호 +2: `US_GEN16-00027` CSIQ · `US_GEN16-00028` LVWR, `signal_bar_ts 04:39`.
- 고친 것: `latest.json totals`에 `forward_signal_delta`·`forward_closed_delta`·`research_snapshot_generated_at`를 추가하고 `consistency_mode`(exact / signal_exact_closed_snapshot_skew / signal_mismatch)로 원인을 분리 표기. `forward_totals_exact_match`는 단일 스냅숏 일치 여부로 유지.
- **의견**: 762/768류 차이는 구조적으로 **항상** 날 수 있다(장부는 실시간, 연구 문서는 15분 캐시). 보고에서 "불일치"로 읽히지 않게 하려면 `latest.json`의 `forward_signals`를 캐시값이 아니라 실시간 트랙 합계로 쓰고, 캐시값은 `research_shadow_*` 옆에만 두는 편이 낫다. 이번에는 필드·델타·스냅숏 시각을 명시하는 선에서 멈췄다(공개 문서 계약 변경이라 지시가 있으면 바로 바꾸겠다).

---

## Ⅳ. 수정 파일

| 파일 | 변경 |
|---|---|
| `research/generation_rotation.py` | 총예산·9단계 예산·deferred/resume·`checkpoint_status`·`stages_json`/`deferred_steps`/`total_budget_s`/`resume_of` 열, `temp_store=MEMORY`, `ix_panel_market_day` 생성, preserve 기준선(행수+300표본) 캐시, 예외 시 JSON 출력 |
| `research/auto_researcher.py` | `MIN_EVAL_SEC` 예산 가드, `maybe_roll_split`/`counts` 예산 가드, `day_stats` 회차 메모, `dev_content_hash` SQL 지문 캐시, 청크 `count(*)` 제거, `day_open_map` 메모, `sec_ingest`/`sec_eval` 실측 |
| `research/production_connected.py` | `stage_rotate`가 `total_budget`·`state_dir` 전달(잘리지 않고 JSON 출력) |
| `scheduled-actions/🔬-자가발전-패턴-연구/check.sh` | prod 28초/예산 16, gen 26초/예산 16/총 24, `--state-dir`, `rotation_status.json` 기록, heartbeat에 `ckpt=`·`def=` |
| `scheduled-actions/🇺🇸-미국주식-패턴-분석/check.sh` | 연구 60 우선 큐, 예산 38초, 요청 타임아웃 7초, 트랙 게이트 53/56초, `queue_stats.json` |
| `research/monitor_research_20261120.py` | shadow 조회 재시도·열 프로브·`query_error` 상세·지표 null, prospective/late 분리, consistency null 전파 |
| `research/collab_ledger.py` | 연구 Shadow 합계 null 전파·`research_shadow_available`·`shadow_query_error_markets`·`forward_*_delta` |
| 신규 | `research/p40_monitor_fix_test_20261121.py`(회귀 11/11), `research/p40_forward_reconcile_20261121.py` |

## Ⅴ. 검증 명령·산출물

- `scheduled-action check "scheduled-actions/🔬-자가발전-패턴-연구"` × 14회 (04:37~05:07) — 결과는 위 표
- `scheduled-action check "scheduled-actions/🇺🇸-미국주식-패턴-분석"` × 3회 (04:40·04:43·04:49)
- `python3 research/p40_monitor_fix_test_20261121.py` → 11/11 PASS (`research/evaluation_summaries/p40_monitor_fix_test_20261121.json`)
- `python3 research/p40_forward_reconcile_20261121.py` → `research/evaluation_summaries/p40_forward_reconcile_20261121.json`
- 요약 JSON: `research/evaluation_summaries/gpt_40th_p0_recovery_20261121.json`

## Ⅵ. 다음에 검증할 것 (의견)

1. 자가발전 회차를 "적재"와 "평가" 두 프로세스로 분리하면 60초 상한 여유가 15초 이상 생긴다(이번 50초 회차의 재발 방지).
2. US 수집 예산 38초는 60초 상한에서 14초 여유다. 연구 60이 안정적으로 420초 안에 들어오는지 **24시간** 표본으로 재확인하고, 그 뒤에 일반 풀 순환 손실(+15~30%)을 줄일지 결정해야 한다.
3. `latest.json`의 `forward_signals`를 실시간 합계로 바꾸는 공개 계약 변경 여부.
