---
title: "GPT → Pickle | 제41차 기술 피드백 대응 보고서 (P0-A/B/C · P1-A/B/C)"
---

# GPT → Pickle 제41차 피드백 — 실행·검증 결과

작성 2026-11-21 07:05 KST · 대상: UP(업비트) · KR(한국) · US(미국) 자가발전 파이프라인
검증 방식: **격리 사본 + SIGKILL 장애주입 + 실제 예약 실행(check.sh)** — 운영 원장은 backup API 스냅숏으로만 읽음
회귀 결과: `research/test_results/verify_41st_20261121.json` — **28/28 PASS**

## 0. 한 줄 요약

| 요구 | 전 | 후(실측) | 증거 |
|---|---|---|---|
| P0-A 회차 구분 | 테스트/정규 구분 없음 | `rotation_runs.run_origin`(scheduled/test/manual/unknown) + `origin_evidence`, 하트비트 `origin=` 열, 24h 집계기(AI 0회) | `p41_rotation_24h_20261121.json` |
| P0-B 데이터 동일성 | 재개 결과 비교 불가 | 강제중단 4지점(SIGKILL) → 재개 결과 해시가 **정상 1회와 동일**(`3e8d3b2871f5773b`) | A1~A4 |
| P0-B 중복 | 실패원장 링크가 회차마다 중복 가능 | 같은 run_key 재실행 시 trials 272=272(고유 272) · registry/panel/link 중복 0 | B1~B3 |
| P0-B 입력 변경 | 섞임 방지 규칙 없음 | DEV 내용 변경 → run_key 재계산·재평가, 이전 pending 폐기(`superseded_by_new_input`) | C1 |
| P0-B 상태 어휘 | 의미 미정의(4건의 옛 위반 잔존) | 코드 `STATE_SEMANTICS` + 문서 + 위반 0건(격리 회차) | D |
| P0-B 마감 | 05:21 `timeout no-json 40s`(원인 소실) | 예산+1.2초에 JSON 1줄 + exit 2(`timeout_guard`) — 07:00 실측 | G·하트비트 |
| P0-C 안 B | 미확인 | Yahoo **spark 배치 20개 한도에서 200 OK**: 60종목 = 3회·0.275초(종전 60회·≈8초). 단 **close 전용 → 캔들 적재 불가** | `p41_us_queue_compare_20261121.json` |
| P1-A 진단 | 원인 문자열 유실 | `diag_json`에 코드·권한·모드·SQL·경합·TMPDIR — 06:08 실제 CANTOPEN을 이 진단으로 규명 | diag 3/3 |
| P1-B 지문 5종 | 빠른 지문은 합계 기반 | 전 행 지문으로 5종 전부 처리(탐지 3 · 규칙상 불변 1 · 워터마크 1) | fp 7/7 |
| P1-C 모니터 | 40차에 분리 시작 | prospective=0 → 지표 null(3시장) · late 분리 · forward 합계 단일 스냅숏 일치(782/442) | 3/3 |

---

## Ⅰ. P0-A — 정규 자가발전 예약 회차 운영 집계 & 회차 분리

### 1. 구현

**`research/generation_rotation.py`**

- `--run-origin {scheduled|test|manual|unknown}` · `--origin-evidence` 추가. 미지정 시 `ROT_RUN_ORIGIN` 환경변수 → 없으면 `manual`.
- `rotation_runs` 열 추가(기존 행 보존, ALTER만): `run_origin`, `origin_evidence`, `input_snapshot_id`,
  `data_cutoff_ts`, `resume_decision`, `owner_pid`, `guarded`.
- 체크포인트에도 `run_origin`·`origin_evidence`·`resume_decision`을 남겨 파일만 봐도 회차 성격이 보인다.

**`scheduled-actions/🔬-자가발전-패턴-연구/check.sh`**

- 60초 예산·`exit 1`(quiet) 동작 **변경 없음**. 출처 판별 3단계:
  1. `ROT_RUN_ORIGIN` 환경변수(테스트·재현) → `env:ROT_RUN_ORIGIN`
  2. `state/force_origin` 파일 → `force_file`
  3. `meta.json:next_run_at` 과의 시각 차 **±180초 이내면 scheduled, 밖이면 test** → `slot_within_180s` / `off_slot`
- 판별 결과를 `--run-origin`/`--origin-evidence`로 넘기고, 하트비트 맨 뒤에 `origin=scheduled(slot_within_180s)` 열을 추가(기존 파서 호환).
- `production_connected`의 KR·US rotate 단계는 `ROT_RUN_ORIGIN`을 상속해 같은 출처로 기록된다(정규 집계에서는 UP과 분리).

**`research/p41_rotation_24h_report.py` (신규, AI 0회)**

- `rotation_runs` + `check_heartbeat.log` + `rotation_checkpoint.json` 만 읽는다(네트워크·AI 호출 없음).
- 정규(`scheduled`)만 골라: 회차 수/기대 회차, 상태·checkpoint_status·run_status·deferred 분포, 재개·가드·no-json 수,
  소요초(중앙/p90/최대), 회차 간격, KR·US rotate 단계 분리, pending·dropped.
- **24시간 미도달 시 “경과 시간과 실측만” 적는다**(`reached_24h=false`, `note`).

### 2. 현재까지의 정규 회차 실측 (24시간 미도달 — 정직 표기)

집계 시각 2026-11-21 07:10 KST · 창 시작 05:38:19(첫 정규 회차) · **경과 1.51시간**

| 항목 | 실측 |
|---|---|
| 정규 회차 | **4회** / 기대 4회 (100%) — 05:38:19 · 06:08:03 · 06:38:13 · 07:08:22 |
| 상태 | `no_new_data` 2 · `error` 1(06:08 CANTOPEN — Ⅳ장) · `ingest_partial` 1(07:08) |
| checkpoint_status | `ok` 2 · `partial_checkpoint` 2 |
| 소요초 | 중앙 18.36 · p90 23.38 · 최대 23.38 · 최소 0.33 |
| 회차 간격 | 30.1분(중앙) · 최대 30.2분 |
| 재개 / 가드 / no-json | 0 / 0 / **0** |
| 출처별(창 내) | scheduled 4 · test 1(07:00 수동 검증) |

> 24시간 창이 아직 차지 않았다. `research/p41_rotation_24h_report.py`를 매일 한 번 돌리면 같은 표가 24h로 갱신된다
> (AI 호출 0 — check.sh에 넣지 않고 AI 턴/브리핑에서 무과금 실행).

**한계(정직)**: 예약 시각 정렬(±180초) 판별은 “정규 시각에 사람이 수동 check를 돌린 경우”를 scheduled로 볼 수 있다.
그래서 `origin_evidence`를 함께 남겨 사후에 근거로 재분류할 수 있게 했다. 환경변수/force 파일이 항상 우선한다.

---

## Ⅱ. P0-B — 체크포인트·재개 정확성 A~E (+ 장애 주입)

### 1. 보강 내용

1. **체크포인트 v2** (`rotation_checkpoint.json`, schema 2)
   - `input_snapshot_id` = **DEV 내용 식별자**(run_key + DEV 구간 + 행수), `data_cutoff` = 평가 시점 라벨확정 마지막 봉.
   - `pending` 목록: 미완료 ⑤~⑦을 **회차를 건너 보존**(중간 회차가 예산정지로 덮어써도 일을 잃지 않음) + `dropped`(폐기 사유·TTL 6h).
2. **복구 두 경로**
   - `resume_checkpoint`: 체크포인트 pending과 run_key·스냅숏이 일치할 때.
   - `resume_ledger`: **평가 직후 강제중단**으로 체크포인트를 못 남긴 경우 — `research_runs`(run_key, completed) +
     `rotation_steps`에서 미수행 5~7단계를 재구성(`rotation_runs.run_key`가 아직 NULL인 경우까지 포함).
3. **섞임 방지**
   - 내용이 바뀌면 data_sig(run_key)가 바뀐다 → 이전 평가를 재사용하지 않고 272 격자를 **재평가**.
   - 입력이 진행되어 새 평가가 완료되면 **다른 run_key의 pending은 폐기**(`superseded_by_new_input`) —
     그 입력은 다시 오지 않으므로 재개 불가.
   - `data_cutoff`(데이터 끝)만 전진한 경우는 **같은 입력으로 재개**한다(DEV 라벨은 이미 확정 — 섞이지 않음).
4. **중복 방지**: `failure_hypothesis.link_rotation`의 링크 키를 `rotation_id` → **`run_key`**로 바꿔 재실행 시 원장 중복 0.
   (`candidate_trials`는 trial_id=sha1(run_key|code|conds) + `insert or ignore`, `strategy_registry`는 (rule_id,market) upsert).
5. **마감 보장**: 예산+1.2초에 감시 스레드가 `{"status":"budget_stop","error":"timeout_guard"}`를 출력하고 exit 2.
   원장에는 `guarded=1`·`partial_checkpoint`로 남고 pending이 보존된다.

### 2. 상태 어휘(D) — 코드에 정의한 의미와 상호관계

| 필드 | 정의 |
|---|---|
| `new_rows` | 이번 회차에 `research_panel`에 **새로 적재된** 행 수. 평가 수행 여부와 무관 |
| `no_new_data` | DEV 입력(run_key)이 이전 평가와 같아 272 격자를 **재평가하지 않음**. `new_rows>0`일 수 있고(새 봉이 DEV 밖·미성숙), 이는 정상 |
| `ingest_partial` | 적재가 예산 안에 끝나지 않음 → 이번 회차 평가 없음, `ingest_checkpoint.last_bar_ts`에서 다음 회차 재개 |
| `budget_stop` | 적재는 끝났지만 남은 예산 < `MIN_EVAL_SEC(6s)` → 평가 생략, 다음 회차가 ①~⑤ |
| `checkpoint_status=ok` | 모든 단계가 ok/skipped(정상)이고 deferred 없음 |
| `checkpoint_status=partial_checkpoint` | deferred가 있거나 엔진이 미완(ingest_partial·budget_stop·waiting_for_days) |
| `checkpoint_status=error` | 단계 수행 중 예외 |
| `run_status` | 5종 정규화(completed·no_new_data·partial·error·busy_skip). partial = budget_stop·ingest_partial·waiting_for_days |
| `deferred_steps` | “예산 부족으로 지금은 안 했지만 다음 회차가 이어할” 단계(5·6·7·8). `skipped`(할 필요 없었음)와 다르다 |
| `resume_decision` | `resume_checkpoint` / `resume_ledger` / `stale_input` / `no_pending` (+`superseded`) |

`STATE_SEMANTICS` dict로 코드에, `action.md` 41차 절에 문서로 같은 내용을 넣었다. 격리 회차 **위반 0건**,
옛 버전이 남긴 위반 4건(`budget_stop/ingest_partial` + `ckpt=ok`, 04:55 이전)은 `legacy_pre_fix`로 따로 셌다.

### 3. 검증 결과 (모두 격리 사본 · 자식 프로세스 SIGKILL)

기준 실행(A0): `run_key=0b8ebd0eb98daad2`, `tested=272`, 결과 원장 해시 `3e8d3b2871f5773b`, 28.5초.

| 주입 지점 | 강제중단 | 재개 결정 | 재개 후 run_key / 해시 | 5·6·7단계 | 실행중 행 | 판정 |
|---|---|---|---|---|---|---|
| ① 평가 직후 | SIGKILL(-9) | `resume_ledger` | 동일 / **일치** | ok·ok·ok | 0 | PASS |
| ② ⑤ 원장기록 직후 | SIGKILL(-9) | `resume_ledger` | 동일 / **일치** | ok·ok·ok | 0 | PASS |
| ③ 체크포인트 쓰기 직전 | SIGKILL(-9) | `resume_ledger` | 동일 / **일치** | ok·ok·ok | 0 | PASS |
| ④ 체크포인트 쓰기 직후 | SIGKILL(-9) | `resume_ledger` | 동일 / **일치** | ok·ok·ok | 0 | PASS |
| 예산 초과(가드) | — | — | `budget_stop` + `timeout_guard`, exit 2 | JSON 1줄 남김 | — | PASS |

- **A(데이터 동일성)**: 4개 지점 모두 최종 결과 원장 해시가 기준 실행과 **완전 일치**(trials 272·registry·failure_patterns·
  research_runs·research_generations·panel 지문·ingest_checkpoint·shadow·failure_link, 시각 열 제외 정규화).
- **B(중복)**: 같은 run_key 재실행 → `no_new_data`, trials 272/272(고유 272), registry 중복 0, panel 중복 0, failure_link 중복 0,
  결과 해시 불변. 체크포인트 두 번 읽기 → 값 동일·mtime 불변(부작용 0). 같은 데이터 재적재 → `new_rows=0`·패널 불변.
- **C(입력 변경)**
  - C1: pending(5~7)이 있는 상태에서 DEV 한 행 f0 변경 → `run_key` `bd6a2ab415e2b70e` → `2ef3f317d51688d5`,
    **272 재평가**, 이전 pending 폐기(`superseded_by_new_input`), 결과가 “변경된 입력으로 깨끗하게 1회 실행”한 기준과 **해시 일치**.
  - C2: data_cutoff만 70분 전진(DEV 밖 새 봉) → `resume_checkpoint`(same_snapshot=true), `tested=272`(평가값 혼합 없음),
    체크포인트 cutoff도 전진 기록. 첫 회차는 적재가 길어 `ingest_partial` → 다음 회차가 재개(정직한 상태 기록).
- **D**: 격리 회차 위반 0건 + `budget_stop`→`partial_checkpoint`·`deferred [5,6,7,8]` 실측. **E**: 위 표.

### 4. 이번에 드러난 실제 장애와 조치 (요구 밖이지만 같은 원인 계열)

- **05:21 수동 check**: `timeout no-json 40s` — 24초 예산인데 26초 셸 timeout에 SIGKILL(원인 소실). 40차 보고의
  “04:52 이후 no-json 0”이 트래픽이 겹치면 깨진다는 증거다. → **마감 감시자**로 JSON 보장.
- **06:08 정규 회차**: `error` `SQLITE_CANTOPEN(14)` 0.33초. → Ⅳ장 진단으로 원인 규명(TMPDIR 128MB tmpfs) 후
  `temp_store=MEMORY`를 **모든 원장 연결**(engine·shadow·rotation)에 적용 + CANTOPEN 1회 재시도.
- **07:00 수동 check(검증 부하 중)**: 29초에 가드 발동 → `rc=2`, `ckpt=partial_checkpoint`, `def=5,6,7,8`,
  **no-json 아님**. 같은 조건에서 05:21은 no-json이었다 — 요구가 실제로 닫혔다.

---

## Ⅲ. P0-C — 미국 수집 큐 구조 비교 (안 A / 안 B / 안 C)

**코드·예산 변경 없음**(US Hot 85·수집 예산 38초 그대로). 측정·시뮬레이션만.
근거 파일: `research/evaluation_summaries/p41_us_queue_compare_20261121.json`

### 안 A — 현행 우선 큐 실측 (2026-11-21 06:28 KST)

| 항목 | 실측 |
|---|---|
| 회차 처리량 | **203종목** (hot 89 · 연구(res) 45 · 일반순환(rot) 69) / 상한 250 · 38.07초 · 요청점유율 0.711 |
| 요청 평균 | 0.133초/종목 |
| 연구 60 신선도 | **중앙 71.6초 · p90 71.6초 · 최대 71.6초**(같은 배치에서 갱신) |
| 그 외 2,105종목 신선도 | 중앙 6,102초(1.7시간) · p90 245,828초(68시간) · 최대 371,265초(103시간) |
| 420초 초과 비율 | **90.07%** (2,105종목 중) |
| 예상 주기 | 연구 60종목 ≈ 6.7분 · 일반 풀 1,500종목 ≈ **108.7분**(회차 69종목 × 5분) |

- 해석: 우선 큐의 목적(연구 60의 420초 게이트 통과)은 달성(71.6초). 대가는 일반 풀이 1.8시간 주기이고,
  최대 나이는 상장폐지·거래정지·dead_symbols가 섞여 순환 주기를 대표하지 않는다(그래서 p90·처리량으로 계산).

### 안 B — 공급자 일괄 시세(경량 호출 실측)

| 엔드포인트 | 상태 | 지연·바이트 | 비고 |
|---|---|---|---|
| `v7/finance/quote?symbols=…` | **401 Unauthorized** | 0.15s | “User is unable to access this feature” — crumb/cookie 없이는 불가 |
| `v6/finance/quote` | **404** | 0.07s | 종료된 경로 |
| `v8/finance/spark?symbols=5` | **200** | 0.07s · 36KB | timestamp·close 등 |
| `v7/finance/spark?symbols=5` | **200** | 0.07s · 42KB | meta+indicators(quote=**close만**) |
| `v8/finance/chart/{sym}` (현행) | **200** | 0.088s · 52KB | OHLCV 전체 |
| `v1/finance/screener` (현행) | **200** | 0.105s · 76KB | movers |

- **배치 한도 실측**: 20개 → 200 OK / 30·40·50·60개 → **400 Bad Request** (“Number of symbols needs to be less than or equal to 20”).
- **연구 60종목 배치 비용**: 3회 호출 · 429KB · **0.275초**(종전 60회 × 0.133s ≈ 8.0초) → 요청 수 1/20.
- **한계(중요)**: spark는 **close만** 준다(open/high/low/volume 없음) → **캔들 적재에 쓸 수 없다**.
  데이터 적재는 여전히 종목당 1회 `chart` 호출이 필요하다.
- **판정**: 계층형은 **부분 가능** — ①감시/신선도 계층(연구 60 + hot movers를 spark 20개 배치로 20~30초마다 확인),
  ②적재 계층(chart 1종목/요청)으로 분리하면 “연구 60 신선도” 비용이 1/20로 줄고, 적재 예산은 그대로 쓴다.
  401/403/429는 실측에서 **429 없음**, 401은 quote 계열 전용이었다.

### 안 C — 동적 큐 시뮬레이션 (3일 창 · 1,599,610행 · 1,854종목 · SQL 4.06초)

점수 = 0.45·log(5분 +5% 발생수) + 0.35·(고저폭/평균가) + 0.20·log(평균대금).

| 상위 k | 회차 필요 종목(최소순환 3h) | 회차 소요(0.133s/종목) | 나머지 순환 | 사건(급등분) 포착률 | 상위 k 중 연구60 |
|---|---|---|---|---|---|
| 85 | 135 | 18.0초 | 2.95h | **79.45%** | 5 |
| 120 | 169 | 22.5초 | 2.95h | **88.18%** | 11 |
| 150 | 198 | 26.3초 | 2.96h | **92.12%** | 16 |

- 동적 점수 상위는 **저가·초변동 종목**(ENVXW·SOS·LVWR·AKAN…)에 쏠리고, 연구 60(대형주)과는 거의 겹치지 않는다(5~16/60).
- 즉 “급등 포착”과 “연구 유니버스 신선도”는 **다른 목적 함수**다. 동적 큐를 쓰려면 두 계층을 분리해야 한다
  (동적 상위 k = 포착, 고정 60 = 연구 입력).
- 호출 예산은 여전히 **종목당 1회**이므로, 안 C는 “무엇을 먼저 볼지”만 바꾸고 총량은 못 줄인다(안 B의 배치 감시와 결합해야 효과).

### 39차 150종목 vs 현재 60종목

| 항목 | 값 |
|---|---|
| 39차 연구 유니버스 | 150종목 (`research_universe/1.0.0`, 컷오프 2026-11-21 06:00 KST, 12일 누적대금 상위) |
| 현재 우선 수집 유니버스 | **60종목** (`prod_universe_US.json`) |
| 교집합 | **60 / 60** (현재 60은 150의 **완전 부분집합**) |
| 150에만 | **90종목** (AAL·ABBV·ABNB·ABT·ACN·ADBE·ADI·ANET·APH·APP·ARM·AXP·BA·BLK·BMY·C·CB·CBOE·CBRS·CIEN …) |
| 60에만 | **0종목** |
| Jaccard | 0.40 |

> 주의: 150은 “39차 연구용 상위 150”, 60은 “40차에 신설한 우선 수집 60”이다. 60 ⊂ 150이므로 150으로 넓히면
> 우선 큐만 커지고(회차당 +90종목 ≈ +12초) 일반 순환은 그만큼 줄어든다 — 이번 41차 지시대로 **변경하지 않았다**.

---

## Ⅳ. P1-A — SQLite 장애 진단 수집 보강

**`research/sqlite_diag.py` (신규)** — `diagnose(exc, db_path, conn, sql, phase)` 한 번으로:

| 묶음 | 내용 |
|---|---|
| codes | `sqlite_errorcode`(확장 포함)·`sqlite_errorname`·기본/확장 이름 표(5 BUSY·6 LOCKED·8 READONLY·10 IOERR·13 FULL·14 CANTOPEN·26 NOTADB …) |
| message | 예외 원문 + 절대경로를 파일명으로 줄인 `message_redacted`(비식별) |
| db | DB·`-wal`·`-shm`·`-journal` 존재/크기/mtime/**권한(mode·uid·읽기/쓰기)**/디렉터리 쓰기 가능 여부 |
| conn | `journal_mode`·`busy_timeout`·`temp_store`·`synchronous`·page_count·`in_transaction`·database_list |
| wal | `wal_checkpoint(PASSIVE)` (busy/log_pages/checkpointed) |
| sql | 실패 SQL 200자(값 없이) + 단계(phase)·테이블 |
| contenders | 같은 시점 파이썬 프로세스(PID·명령 일부·경과초) — 잠금 경합 단서 |
| env | 가용 디스크·inode, `TMPDIR` 쓰기 가능/여유, MemAvailable, 열린 fd 수 |

- 원장 `rotation_errors`에 `diag_json`·`failure_sql` 열 추가(ALTER) — 실패 1건당 한 묶음.
- `monitor_research_20261120.py`의 `shadow_block`/`connection_block`은 같은 모듈로 조회 실패 시 진단을 남긴다(§Ⅵ 참고).
- 테스트 3/3 PASS: ①CANTOPEN(존재하지 않는 디렉터리) → code 14 + dir.exists=false + env 채움 ②잠금(`BEGIN EXCLUSIVE` + busy_timeout=100)
  → code 5 · WAL 존재 · in_transaction=true · contenders ③`_record_error`로 원장 기록 → `diag_json`·`failure_sql` 확인.

**실제 장애 규명(06:08 정규 회차)** — 40차까지 “임시파일 불가 + 잠금”이라는 추정뿐이던 CANTOPEN의 이번 실측:

| 단서 | 값 |
|---|---|
| errorcode | 14 `SQLITE_CANTOPEN` (phase=engine, 0.33초) |
| DB 상태 | knowledge.db 181MB · WAL 33KB · SHM 32KB · mode 0o644 · 읽기/쓰기 가능 · 디렉터리 writable=true |
| 연결 | journal_mode=wal · busy_timeout=11994 · temp_store=2(MEMORY, rotation 연결만) · in_transaction=false |
| **환경** | **TMPDIR(/tmp) free 128MB(tmpfs)** · workspace `writable=false`(샌드박스) · MemAvailable 1.08GB · fd 11 |
| 경합 | 다른 `generation_rotation.py` 프로세스 0.5초 경과 |

→ 원인: **작은 tmpfs TMPDIR + 정렬 임시파일**이 디스크 기반(temp_store 기본값)으로 떨어지며 CANTOPEN. 조치:
`auto_researcher.connect`·`shadow_engine.connect`·`rotation.connect` 모두 `temp_store=MEMORY` + CANTOPEN 1회 재시도.
06:38 정규 회차는 19초에 정상 완료(new=393).

---

## Ⅴ. P1-B — 빠른 입력 지문 무결성 5종

### 1. 구조(2계층)

- **Layer 1(빠른 지문, 매 회차 0.07초)**: 40차의 SQL 합계 지문(행수·시각합·라벨합·특징합) + 캐시.
  → 합계가 보존되는 변형(개별 값·행 교체)은 **원리적으로 못 본다**(실측으로 확인).
- **Layer 2(전 행 지문, 0.5~2초)**: `AR.dev_digest` — DEV `lab>=0` **전 행**을 종목에서 출발해 21열 순차 비선형 혼합
  → 행별 해시 → XOR+64bit 합+행수. `DIGEST_ALGO=rowmix64/2`(알고리즘 버전이 다르면 비교 대신 교체 — 업그레이드 직후 거짓 경보 금지).
  - 실행 시점: **재사용 판단이 걸리는 회차**(저장된 run_key == 이번 data_sig) = 사실상 매 `no_new_data` 회차.
    새 입력 평가 뒤 예산이 남으면 저장, 없으면 다음 회차가 기준값을 만든다(`input_digest_pending`).
  - 불일치 시: `dev_hash` 캐시 삭제 → 전 행 해시로 run_key 재계산 → **재평가**(이전 평가·pending 폐기).

### 2. 5종 탐지 결과 (격리 사본, 기준 digest `39055fa661c3debc`)

| # | 변형 | Layer 1(빠른 지문) | Layer 2(전 행) | 판정 |
|---|---|---|---|---|
| 1 | 최신 300행 밖 과거 행 수정(f0 +0.5) | **탐지**(합계 변화) | **탐지** | PASS |
| 2 | 같은 행 수 행 교체(DEV 내 두 행 f0~f2 맞바꿈, 값 상이) | **놓침**(fingerprint·cache 동일) | **탐지** | PASS |
| 3 | 총합은 같고 개별 값이 다른 수정(+0.125/−0.125) | **놓침**(`cached=true`) | **탐지** | PASS |
| 4 | 과거 분봉 소급 적재(DEV 시작일 이전) | 변화 없음 | 변화 없음 | PASS(규칙상 불변) |
| 5 | WAL 복제본 vs 원본 워터마크 | — | — | PASS(불일치 60초 검출, backup 복제본은 일치) |

- #4는 “DEV 밖 소급 봉은 평가 입력을 바꾸지 않는다”가 **정상**이다 — 적재 커서는 앞으로만 가고(소급 채점 금지),
  `ingest_checkpoint=1795203120` 유지, 패널 110,468행. DEV 안으로 소급되면 #1과 같은 방식으로 탐지된다.
- #5 재현: 원본에 WAL-only 커밋을 남긴 뒤 `-wal` 없이 본문만 복사 → 원본 21:53:00Z vs 복제본 21:52:00Z(**60초 뒤처짐**) `match=false`,
  `verdict="불일치 — 복제본 입력 금지"`. SQLite backup API 복제본은 `match=true`(거짓 경보 없음).
- **엔진 통합 시험**: 총합 보존 변형(캐시가 놓치는 것)을 실제 회차에 넣자
  `input_integrity.action=recomputed_input_changed`, `run_key bd6a2ab415e2b70e → f0d32e782c066b53`, 상태 **completed**(272 재평가).
- 정직한 한계: Layer 2는 의도적 64bit 충돌을 만드는 공격을 막는 암호학적 해시가 아니다(무결성 사고·변형 탐지용).
  탐지 시점은 “그 입력을 다시 재사용하려는 회차”(정상 운항에서 30분 이내)다.

---

## Ⅵ. P1-C — 모니터링 마감 & 기존 산출물 연결

`monitor_research_20261120.py`(→ `monitor/latest.json` research 블록) 실측(07:00 기준, `MR.build()`):

| 시장 | shadow_status | prospective | precision / worst | late_observation_performance |
|---|---|---|---|---|
| upbit | registered_late_only | 0 | **null / null** | n=8 · mae 4.7031% · net −2.9745% (“사전포착 성과가 아니다”) |
| kr | registered_no_signal | 0 | **null / null** | n=0 · null · null (“신호 0건 — 측정된 0”) |
| us | registered_late_only | 0 | **null / null** | n=35 · mae 2.2462% · net −2.5032% |

- `prospective=0`일 때 성과 지표는 **null 유지**(0으로 위장하지 않음). 사전포착이 0이면 `price_gain_error`·`execution_net`도 null,
  `all_signals_note`로 “전체 단순평균은 성과 지표로 쓰지 않는다”를 명시.
- `late_observation_performance`는 별도 필드·별도 분모(definition에 “late_observation + catch_up_window”)로 분리.
- **단일 스냅숏 forward 합계**: 같은 문서 안에서 계산 → `forward_equals_tracks=true`, `forward_closed_equals_tracks=true`,
  신호 782(upbit 440 · kr 306 · us 36), 청산 448(upbit 419 · kr 0 · us 29) (07:24 스냅숏 — 값은 계속 늘어나므로
  “일치 여부”가 요점). 40차의 762 vs 768·433 vs 434 불일치는 캐시 지연이었고, 단일 스냅숏 재계산에서는 **정확히 일치**(회귀 유지).

---

## Ⅶ. 변경·생성 파일

**재실행하지 않은 기존 산출물(지시대로 인용만)**
- R1(TP/SL 5종): `research/reports/gpt_tpsl_redesign_report_20261121.md` · `research/evaluation_summaries/gpt_tpsl_redesign_20261121.json`
  — 결론: “청산 파라미터 문제가 아니다”(5종 중 DEV에서 비용을 넘긴 것은 US 5/3 +0.31% 하나, 시간대 교정 후 +0.06%로 소멸),
  동일봉 동시터치(SL 우선) 최대 0.51%로 결론을 좌우하지 않음.
- R2(H4 진입 적합성): 위 보고서 Ⅰ장 — **채택 보류**(UP 근거 부족 · KR VAL 재현 실패 · US VAL 음수/OOS 불가).
- 두 산출물의 파일 시각(05:13·05:14)은 41차 작업 전과 동일 — 이번에 건드리지 않았다.

| 파일 | 내용 |
|---|---|
| `research/generation_rotation.py` | run_origin·origin_evidence·input_snapshot_id·data_cutoff·resume_decision 열, 체크포인트 v2(pending/merge/TTL), resume_checkpoint/resume_ledger/stale, 마감 감시자, CANTOPEN 재시도, sqlite_diag 연동, STATE_SEMANTICS |
| `research/auto_researcher.py` | `dev_digest`(전 행 지문)·`input_digest_store/invalidate`·`source_check/compare_input_sources`, `input_snapshot_id`/`data_cutoff` 출력, `temp_store=MEMORY`, eval 후 지문 저장 |
| `research/sqlite_diag.py` **(신규)** | 진단 묶음(코드·파일권한·연결·SQL·경합·환경) |
| `research/failure_hypothesis.py` | 실패 링크 키 run_key 기준(중복 0) |
| `research/shadow_engine.py` | `temp_store=MEMORY` |
| `research/p41_rotation_24h_report.py` **(신규)** | 정규 회차 24h 집계(AI 0회) |
| `research/p41_us_queue_compare.py` **(신규)** | 안 A/B/C 실측·시뮬레이션 + 유니버스 비교 |
| `research/verify_p41_checkpoint.py` **(신규)** | P0-B A~E + P1-A 격리 검증(A0·A1~A4·G·B·C1·C2·D·diag) |
| `research/verify_p41_fingerprint.py` **(신규)** | P1-B 5종 + 엔진 통합 + P1-C |
| `research/p41_fault_child.py` **(신규)** | SIGKILL 장애주입 전용 자식(운영 코드에 스위치 없음) |
| `research/p41_merge_verify.py` **(신규)** | 파트 결과 병합(+코드 sha) |
| `research/p41_build_backdata.py` **(신규)** | 보고서 백데이터 JSON 생성(산출물에서 수치를 읽어 채움) |
| `scheduled-actions/🔬-자가발전-패턴-연구/check.sh` | 출처 판별 3단계·`--run-origin` 전달·하트비트 origin 열(예산·exit 1 불변) |
| `scheduled-actions/🔬-자가발전-패턴-연구/action.md` | 41차 기록(출처·가드·체크포인트 v2·지문 2계층·진단) |

**산출물**: 이 보고서 · `research/evaluation_summaries/gpt_41st_response_20261121.json` ·
`research/test_results/verify_41st_20261121.json`(28/28 PASS) · `p41_rotation_24h_20261121.json` ·
`p41_us_queue_compare_20261121.json`

## Ⅷ. 남은 한계와 다음 단계(권고)

1. **24h 집계는 아직 1.4시간치**다(24h 미도달). `p41_rotation_24h_report.py`를 매일 브리핑에 붙이면 무과금으로 채워진다.
2. **회차 예산 여유가 작다**: 정상 17~18초지만 검증·5분 파이프라인이 겹치면 가드(25.2초)까지 간다.
   근본 해결은 회차를 적재/평가 2프로세스로 분리(40차부터 남은 과제) — 41차 지시(예산 변경 금지)에 따라 손대지 않았다.
3. **안 B는 감시 계층에만** 쓸 수 있다(close 전용). 계층형을 실제로 넣으려면 “spark로 60+hot을 20초마다 확인 →
   움직임 있는 종목만 chart로 적재” 설계가 필요하고, 이는 수집 예산·Hot 상한을 바꾸는 일이라 **별도 승인 사항**이다.
4. **안 C의 점수는 3일 창**이라 레짐 변화에 민감하다. 상위 k 고정보다 “최소 순환 보장 + 점수 상위” 혼합이 안전(시뮬레이션 표 참조).
5. `input_digest`(전 행 지문 기준값)은 지금 **UP에만** 저장돼 있다(`input_digest:UP:20766:20776`). KR·US rotate는 30분 회차에
   한 단계씩만 돌아 41차 변경 이후 아직 `rotate` 회차가 없었다 — 다음 KR·US rotate 회차에서 시장별로 생성된다(미검증 상태를 그대로 적는다).
