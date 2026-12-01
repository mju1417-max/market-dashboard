# GPT 46차 트랙B 실측 보고 (COMMON query_error 복구 · 원장 늦은 도착 행 재현 · KR 실수신 평가 설계)

- 생성: 2026-11-21 14:45 KST
- 경계: 라이브 수집기·예산·`forward_tracks`·실거래 **무수정** · 라이브 DB `mode=ro` · D70c 운영 미적용 유지
- 수정 파일: `research/monitor_research_20261120.py` (P0-B 승인 범위 안의 1개 파일)
- 신규: `research/p46_common_and_p1_audit.py` · `research/verify_p46_track_b.py` · 이 보고서 · 요약 JSON · 검증 JSON
- 백데이터: `research/evaluation_summaries/gpt_46th_track_b_20261121.json` (실행 140.5초)

## 0. 결론 요약

| 항목 | 결과 |
|---|---|
| **P0-B** | `query_error` 는 **원장 한 파일(knowledge.db) 조회 실패**가 3시장에 동시에 번진 것이다. 수정 전 코드로 **실제 예외 2종을 재현**했고(BUSY 5 · READONLY_DIRECTORY 1544), 유한 재시도 + 일관 사본 + 실패 격리 + 캐시 상태 분리로 **회전 전·중·후 모두 지표가 측정**된다. 라이브 정규 회차(14:20:08)에서 이미 `ok` 로 발행됐다. |
| **P1-1** | `knowledge_ledger.py` 259행 `int(r[1]) > last_ts` 가 **같은 분에 늦게 도착한 행 2건을 조용히 버린다**. 격리 재현 완료(3/5행), `>=` 로 바꾼 사본에서는 5/5행·누락 0. |
| **P1-3** | KR `bar_receipts` 0행은 **코드 결함이 아니라 계측 시점 문제**다(수집기 `record_receipts` 2026-11-21 04:04 반영, 마지막 한국장 봉 2026-11-20 15:44, 이후 새 봉 수신 0회). 실수신 기준 평가 스키마·as-of 파이프라인을 **수집기 무수정**으로 설계하고 격리 시험했다(as-of 위반 0). |
| **P1-4** | D70c 는 라이브 5개 수집기 **문자열 0건**(운영 미적용 유지). 3시장 공통 스키마 회귀 통과, 라이브 코드 해시 5/5 동일. |

---

## 1. P0-B — COMMON `query_error` 복구

### 1.1 증상(실측): 3시장이 **같이** 실패한다

발행된 `monitor/latest.json` 최근 60회를 직접 조회한 결과(공개 저장소 `monitor/latest.json` 커밋 이력):

| 값 | 실측 |
|---|---|
| 발행 60회 중 `query_error` | **36회** |
| `query_error` 구간 | 2026-11-21T09:45:23 ~ **13:42:32** (45차 보고 시점 이후에도 계속 재발) |
| 오류를 담은 research 캐시 세대 | **5개** — 09:45:14 · 10:20:09 · 10:55:03 · 12:40:16 · 13:10:24 |
| 정상 캐시 세대 | 09:00:25 · 11:30:04 · 12:00:26 · 13:45:52 |
| 3시장 동시 실패 | **참** (오류 발행 36회 전부 upbit·kr·us 가 모두 `query_error`) |

45차 보고는 "11:30 회복"으로 끝났지만, 실제로는 **12:40·13:10 에 다시 실패**했다. 즉 상시 복구가 아니라 **간헐 재발**이다.

실패 문서를 뜯어보면 원인이 좁혀진다(2026-11-21T09:45:14 세대):

- 시장별 1분봉 DB 조회는 **정상**: upbit `candle_count=1,584,166 / data_cutoff=09:38`, kr 4,688,350 / 11-20 15:44, us 5,262,808 / 09:42.
- `knowledge.db` 계열 필드는 **전부 null**: `shadow_*`, `last_ingest_success`, `last_generation_rotation`, `trials_total`, `prospective_shadow_registered` 등.
- `research_consistency.shadow_query_error_markets = [upbit, kr, us]`.

→ 1분봉 DB(수집기가 계속 열어 두는 WAL)는 읽히고, **30분에 한 번 열리는 원장만** 실패한다. 세 블록이 같은 `knowledge.db` 를 읽으므로 실패도 함께 난다.

### 1.2 재현(수정 전 코드, 실제 예외 원문)

수정 전 읽기 경로(`_ro_db`: `mode=ro` + busy_timeout 8000, **프로브 없음** → `_tables(strict=True)` → `_query_retry` 3회)를 **실원장 사본**에서 그대로 실행했다.

| 시나리오 | 결과 | 예외 원문 | 코드 | 소요 |
|---|---|---|---|---|
| 잠금 없음(기준) | measured | — | — | 0.07s |
| 회전이 원장 전체를 잠금 | **query_error** | `OperationalError: database is locked` | **5** (SQLITE_BUSY) | 8.02s |
| 회전 깔끔 종료(-wal/-shm 삭제) + 디렉토리 쓰기 불가 | **query_error** | `OperationalError: attempt to write a readonly database` | **1544** (SQLITE_READONLY_DIRECTORY) | **0.009s** |
| -wal/-shm 없음 + 디렉토리 쓰기 불가 | **query_error** | 같음 | 1544 | 0.006s |

두 기전의 **시간 차이**가 관측된 실패의 성격을 정한다:

- 잠금형은 `_ro_db` 대기 8초 + 재시도 2.4초 = 8.0초가 걸린다. 그 상태에서 `connection_block`·`timestamp_split`·`candidates_block` 도 각각 같은 원장을 다시 열기 때문에 **회차 전체가 셸 상한 18초를 넘겨 잘린다**(캐시가 아예 안 써진다 — 실제로 하트비트에 `research=124` 가 09:40·10:15·12:35에 찍혔다).
- 읽기전용 디렉토리형은 **0.01초에 실패**한다. 그래서 회차가 18초 안에 끝나고, **모든 지표가 null 인 캐시가 그대로 발행**된다(30분 TTL 로 30분간 유지).

관측된 `query_error` 발행본이 **모든 지표 null + 정상 발행**인 점, 그리고 직전 회차가 `research=124`(시간 초과)인 점이 둘을 이어 붙인다 → **실제 발행된 실패는 빠른 실패(읽기전용 디렉토리형)이고, 느린 잠금형은 회차 자체를 날렸다.**

### 1.3 원인 구조

1. 원장은 `scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db` 이고, 모니터는 **다른 액션(📊)** 샌드박스에서 읽는다. 그 액션은 자기 `state/` 밖에 쓸 수 없다.
2. 원장은 WAL 모드다. 리더는 `-shm` 을 **자기 손으로 만들어야 하는 경우**가 있고(마지막 writer 가 깔끔히 닫혀 `-wal/-shm` 이 지워진 직후), 그 순간 디렉토리에 쓸 수 없으면 `SQLITE_READONLY_DIRECTORY` 로 죽는다.
3. 회전이 원장을 잠그면 `busy_timeout` 8초를 넘겨 `SQLITE_BUSY` 로 죽는다.
4. 모니터는 이 실패를 **한 번도 기록하지 않았다**: `shadow_block` 의 `error_detail` 은 `_apply_split` 에서 문서로 옮겨지지 않아 사라졌고, 상태 문자열(`query_error`)만 남았다.

### 1.4 수정 (`research/monitor_research_20261120.py`)

| 단계 | 내용 |
|---|---|
| ① 프로브 있는 직접 조회 | `mode=ro` + `PRAGMA query_only=1` + `sqlite_master`·`prod_signals` 실제 조회까지 확인. `connect()` 만 성공한 상태를 '읽힘'으로 보지 않는다. |
| ② 유한 재시도 | 백오프 0.15/0.4/0.9/1.6초, **합계 대기 상한 6초**(`P46_LEDGER_MAX_WAIT_S`). 남은 예산을 **시도 전에** 계산해 한 번의 대기가 상한을 넘지 않는다. |
| ③ 일관 사본 | 원장 `db → -wal → -shm` 순서로 **자기 state/ 의 새 세대 디렉토리**에 복사하고 그 사본을 읽는다. 사본도 실제 조회로 검증하며, 깨진 사본은 쓰지 않는다. 최근 2세대만 보관. |
| ④ 사본 재사용/대체 | 5분 재사용 창(회차마다 185MB 복사를 반복하지 않는다). 잠금 중에는 새 사본 대신 직전 정상 사본을 먼저 쓰고 `data_age_sec` 로 나이를 밝힌다. |
| 공유 연결 | 한 회차에 원장을 **한 번만** 열고(`ledger_connect`) 모든 블록이 재사용 — 블록마다 8초씩 기다려 회차가 잘리는 경로를 없앴다. |
| 상태 분리 | `query_attempt_at` / `query_status` / `last_good_at` / `error_code` / `error_name` / `data_age_sec` / `attempts` / `retry_wait_ms` / `snapshot_ms` / `read_mode` 를 시장별 `shadow_query` 에, 원장 공통은 문서 상단 `ledger_read` 에 따로 싣는다. |
| 실패 격리 | 실패해도 **0 으로 만들지 않는다**: 현재 지표는 `null`(미측정), 직전 정상값은 `shadow_last_good{last_good_at, data_age_sec, values}` 로 분리. `shadow_metrics_source` = `live` / `snapshot` / `unavailable`. |
| 위장 방지 | `consistency` 에 `shadow_measured_markets`, `shadow_stale_snapshot_markets`, `ledger_read_ok`, `ledger_read_status` 를 추가해 '실패'와 '0'과 '지연 사본'을 소비자가 구별하게 했다. |

### 1.5 회귀 — 회전 전·중·후 + 장애주입 (실측)

| 시나리오 | 시장 | query_status | read_mode | 재시도 대기 | 사본 | error_code | 지표 |
|---|---|---|---|---|---|---|---|
| 회전 전(기준) | UP·KR·US | ok | ro | 0ms | — | — | 측정 |
| 회전 중(원장 전체 잠금) | 3 | snapshot | snapshot_copy | 6,002ms | 967ms | 5 | **측정** |
| 회전 중(큰 쓰기) | 3 | ok | ro | 0ms | — | — | 측정 |
| 회전 직후(깔끔 종료 + 디렉토리 쓰기 불가) | 3 | snapshot | snapshot_copy | 3,065ms | 1,039ms | **1544** | **측정** |
| 원장 파일 없음 | 3 | query_error(`ledger_missing`) | missing | 0ms | — | db_missing | null |
| 잠금 + 사본 경로도 쓰기 불가 | 3 | **query_error** | failed | 6,002ms | 0ms | 5 | **null + 직전 정상값 인용** |
| 사본이 깨진 상태 | 3 | **query_error** | failed | 3,053ms | 1ms | 14 | **null + 직전 정상값 인용** |

- 수정 후 **회전 전·중·후 어느 경우에도 `query_error` 0** 이고 3시장 지표가 모두 측정된다.
- 사본조차 만들 수 없는 최악의 경우에는 **null(미측정) + 직전 정상값(시각 포함)** 으로 남는다 — `signals_prospective`/`labelled`/`tp` 가 0 으로 위장되지 않는다.
- 재시도 대기는 예산을 **정확히 지킨다**: 예산 1.0초 → `retry_wait_ms` 1,002ms, 예산 3.0초 → 3,002ms. 사본 생성(≈1.1초)은 별도 `snapshot_ms` 로 분리된다. 회차 전체 소요는 1.0초 예산에서 2.1초, 3.0초 예산에서 4.1초였다.

### 1.6 라이브 3시장 상태 조회 · 정규 회차

- 라이브 원장으로 전체 문서 빌드: **7.28초**, `ledger_read.query_status=ok`, `read_mode=ro`, `data_age_sec=0`.
- UP `registered_late_only`(신호 8·전망 0) · KR `registered_no_signal`(0) · US `registered_late_only` — 세 시장 모두 `shadow_query_status=ok`, `metrics_source=live`.
- 연속 4회 빌드: **query_error 0회**.
- **실제 정규 회차 두 번**(운영 5분 액션이 직접 실행):
  - `2026-11-21T14:20:08 KST` 캐시 — 새 필드(`ledger_read`·`cache_state`·`shadow_query_status`)와 함께 정상 발행(`ok`/`live`).
  - `2026-11-21T14:55:23 KST` 캐시 — **최종 수정본**으로 재빌드. `ledger_read.query_status=ok`(mode=ro, 1회 시도, 7ms), 3시장 모두 `shadow_query_status=ok`·`metrics_source=live`·`data_age_sec=0`, `shadow_query_error_markets=[]`.
  → 운영 경로에서 재발 없이 돌고 있다(회차 소요 22초 < 60초 상한).

한계: 원장 회전(:08·:38)과 캐시 갱신(:20·:50 등)은 위상이 겹치지 않아, **잠금형 실패를 정규 회차에서 직접 만나지는 않았다**. 잠금형은 격리 회귀(1.5)로만 검증했다.

---

## 2. P1-1 — `knowledge_ledger.py` 같은 분 늦은 도착 행 누락

- 위치: `research/knowledge_ledger.py` **259행**
  `new = [...] for r in rows if last_ts is None or int(r[1]) > last_ts`
- 체크포인트는 `ingest_checkpoint.last_bar_ts` 이고, 적재 후 **그 내보내기의 최대 bar_ts**로 전진한다.
- 재현(격리 DB, 같은 파일명으로 두 번 적재):

| 단계 | 입력 | considered | inserted | 원장 행 |
|---|---|---|---|---|
| 1회차 | KRW-A·KRW-B (bar_ts=T0, 같은 분) | 2 | 2 | 2 |
| 2회차 | 위 2건 + **KRW-C·KRW-D (bar_ts=T0, 같은 분 늦은 도착)** + KRW-A(T0+60) | 1 | 1 | **3** (기대 5) |

- 누락: **KRW-C, KRW-D 2건**(같은 분). 다음 분 행(T0+60)은 정상 적재 → `>` 때문에 **정확히 '같은 분' 경계에서만** 샌다.
- 같은 코드에서 `>` → `>=` 로만 바꾼 사본: considered 5, inserted 3, **원장 5행, 누락 0**. (`INSERT OR IGNORE` 라 멱등 — 중복이 늘지 않는다.)
- 조치: 이번 회차는 **재현·증거까지**. 라이브 `knowledge_ledger.py` 는 읽기 전용 지시라 수정하지 않았다. 수정 시 한 줄 교체로 끝나고, 재처리 비용은 '마지막 분'의 신호 행 수만큼이다.

---

## 3. P1-3 — KR `bar_receipts` 0행 조사 + 실수신 기준 평가 설계

### 3.1 0행의 원인(실측)

| 항목 | 값 |
|---|---|
| `kr_1m.db.bar_receipts` | 테이블 존재, **0행** |
| KR 수집기 `record_receipts` | 존재(정의 187행, 호출 475·591행) |
| KR `check.sh` mtime | **2026-11-21 04:04:30** |
| 마지막 한국장 봉 | 2026-11-20 15:44:00 (4,688,350봉 보관) |
| 마지막 수집 | 2026-11-20T15:45:40 (cursor `last_run_at` 동일) |
| 오늘 회차 | 0~1초에 종료(장 마감) — 새 봉을 받지 않는다 |
| fetch_log | 3,205종목, 오류 5건(HTTP 404) — 봉별 수신 시각 없음 |

→ **계측이 마지막 세션 이후에 들어왔다.** 수신 기록 코드는 04:04 에 반영됐고, 그 뒤로 한국장은 열리지 않았다(토요일). 그러므로 0행은 '수집기 고장'이 아니라 **'세션 종료 후 계측 시작'** 상태다. 첫 실수신 기록은 **2026-11-23(월) 09:00 정규장**부터 쌓인다.
과거 봉의 수신 시각을 소급해 만들 수단은 없다(`fetch_log` 는 종목별 마지막 시각만 남긴다) — 지어내면 실측이 아니므로 KR 실수신 원장은 11-23 개장부터 시작한다.

### 3.2 격리 시험(수집기 코드 그대로, 라이브 DB 무수정)

- KR 최근 3일 20,000봉을 격리 사본에 넣고 수집기의 `record_receipts` 를 그대로 실행 → **20,000건 기록**, 재실행해도 20,000건(멱등).
- 지금 받은 과거 봉이므로 전부 `backfill`(수신 지연 p50 85,844초 ≈ 23.8시간).
- as-of 평가: genuine 수신이 없어 **판단 0건**(1,500봉 전부 `skipped_no_genuine_receipt`) — 이 0 은 '측정된 0'이 아니라 '실수신 이력 없음'이다.
- 대조군(수신 = 봉마감+45초로 모사): 3,000봉 → genuine 3,000, **as-of 판단 3,000건, 미래참조 위반 0**.

### 3.3 설계(수집기 무수정)

```
kr_receipts_norm(symbol, bar_ts, bar_close_at=bar_ts+60, first_received_at,
                 recv_lag_sec, receipt_class ∈ {genuine≤300s, late≤1800s, backfill}, source)
kr_asof_decision(symbol, bar_ts, feature_available_at, decision_at,
                 entry_available_at, entry_price, lookahead_violation)
```

규칙: ① `feature_available_at = first_received_at` (수신 전 특징 사용 금지) ② `decision_at ≥ max(first_received_at, bar_ts+60)` ③ 진입가는 **decision_at 까지 수신이 확인된 가장 최근 봉의 종가** ④ `lookahead_violation=1` 이 한 건이라도 있으면 그 회차는 평가 제외 ⑤ `genuine` 만 실시간 분모, `late`/`backfill` 은 별도 분모(UP 의 `capture_class` 와 같은 규율).

수집기 변경 필요 없음: KR 수집기는 이미 `(symbol, bar_ts, received_at)` 을 남긴다. 필요한 것은 **11-23 세션의 실수신 누적**과 이 정규화·as-of 단계다.

---

## 4. P1-4 · Evidence 5 — D70c 보류 · 3시장 공통 회귀 · 운영 무변경

| 항목 | 실측 |
|---|---|
| D70c 라이브 적용 | **미적용**. UP/KR/US 수집기 + 채점 액션 check.sh 4개에서 `d70c` 문자열 **0건** |
| US 수집기 sha256 | `41b7a5097185…d849779fb0` (요약 생성 시점과 동일) |
| 3시장 공통 스키마 | 필수 키 20종 세 시장 모두 존재, `shadow_query` 상태 블록 세 시장 모두 존재 |
| 전진검증 == 트랙 합 | 참 (UP·KR·US) |
| deprecated 필드 null | 참 |
| Shadow 분리 | 참 (`shadow_query_error_markets=[]`, `shadow_measured_markets=[upbit,kr,us]`) |
| 라이브 코드 해시 | 5개 수집기/액션 check.sh — 작업 중 **변경 0** |
| 라이브 DB 접근 | 전부 `file:…?mode=ro` / SQLite `backup()`. 원장 쓰기 코드 없음 |

`forward_tracks` JSON 은 라이브 채점 액션이 5분마다 스스로 쓴다 — 이 작업은 읽기만 했고, 파일의 `last_run_at` 이 액션 하트비트와 함께 전진하는지로 구분한다.

---

## 5. 경계 · 한계

- 잠금형(BUSY) 실패는 **격리 회귀에서만** 재현했다. 정규 회차(:08/:38 회전 vs :20/:50 캐시 갱신)는 위상이 겹치지 않아 자연 발생을 기다려야 한다.
- 사본 경로는 원장 크기(185MB)만큼 state/ 를 쓴다(최근 2세대 ≈ 370MB). 디스크 여유는 있지만 액션 상태 디렉토리 용량 정책은 확인이 필요하다.
- 사본은 writer 와 경합하면 중간 상태일 수 있다. 그래서 ① 리더가 실제 조회로 검증하고 ② 잠금 중에는 새 사본을 뜨지 않고 ③ 실패하면 null 로 남긴다(0 으로 위장하지 않는다).
- KR as-of 파이프라인의 '정상 동작' 증거는 **모사 수신(봉마감+45초)** 이다. 실제 수신으로는 11-23 세션 이후에만 측정된다.
- P1-1 수정은 제안까지다(라이브 원장 코드는 읽기 전용 지시).

## 6. 산출물

| 파일 | 내용 |
|---|---|
| `research/monitor_research_20261120.py` | P0-B 수정(승인 범위) |
| `research/p46_common_and_p1_audit.py` | 재현·회귀·P1 실측 스크립트(140.5초) |
| `research/evaluation_summaries/gpt_46th_track_b_20261121.json` | 백데이터 |
| `research/verify_p46_track_b.py` → `research/test_results/verify_p46_track_b_20261121.json` | 독립 회귀 검증 **16/16 PASS** (36.3초) |
| `research/.p46_track_b/` | 재현·발행이력 JSON과 P1 격리 시험 DB(라이브 아님). 185MB 원장 사본은 실행 산출물이라 정리했다(스크립트로 재생성) |

sha256(앞 40자)

| 파일 | sha256 | bytes |
|---|---|---|
| `monitor_research_20261120.py` | `c60f547af961333b1bd28cb705c08e45e665b157` | 81,763 |
| `p46_common_and_p1_audit.py` | `3659af39c137b3f55bf99a972ed7e8d03efe6e00` | 50,054 |
| `verify_p46_track_b.py` | `7516a7831712ec03491cffeba9a0e96bc45d25f9` | 20,962 |
| `notify_46th_track_b.py` | `9eeea531ea8cd24938a51ea24396abd3180d3550` | 4,760 |
| `gpt_46th_track_b_20261121.json` | `66213dddca1df58057bef2b5852bf8a25c0ee963` | 246,223 |

(검증 JSON 은 실행마다 갱신되므로 해시를 고정하지 않는다. 보고서 자신도 self-reference 라 적지 않는다.)