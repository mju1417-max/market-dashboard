---
title: "GPT → Pickle | 제42차 기술 피드백 대응 보고서 (트랙1: P0-A/B · P0-C · P1-A/B/C)"
---

# GPT → Pickle 제42차 피드백 — 트랙1 실행·검증 결과

작성 2026-11-21 09:20 KST · 대상: UP(업비트) · KR(한국) · US(미국) 자가발전 파이프라인
검증 방식: **운영 원장은 `mode=ro` 읽기만** / 실제 rotate·장애 주입은 **격리 사본** / 집계기는 **AI 0회**
회귀 결과: `research/test_results/verify_42nd_infra_20261121.json` — **37/37 PASS**
백데이터: `research/evaluation_summaries/gpt_42nd_infra_20261121.json`

## 0. 한 줄 요약

| 요구 | 전 | 후(실측) | 증거 |
|---|---|---|---|
| P0-A `rates.error_ratio=0` | `checkpoint_status=='error'` 로 계산 → **구조적으로 항상 0** | 모집단 분리: `run_status` 기준 **0.125**(8회차 중 1) / 옛 값은 `error_ratio_legacy_checkpoint=0.0` 로 보존 | `p42_rotation_metrics_20261121.json` |
| P0-A 42차 10개 지표 | 없음 | 10개 + 부분체크포인트 다음회차 완료율·TTL 폐기·superseded·원장 중복 | 위 파일 `metrics_42` |
| P0-B 모집단 명시 | 두 상태를 같은 분모로 섞음 | `run_status`(5종) / `checkpoint_status`(3종) 분모·정의를 코드·JSON에 명시 | `metrics_42.populations` |
| P0-C 가설 Q1 | 3일 사후 집계(미래 참조) | **시간순 워크포워드** 864회차·1,500종목·44사건, A/B/C/B+C 비교 | `p42_us_walkforward_20261121.json` |
| P1-A 임시파일·메모리 | 추정("TMPDIR 128MB") | 실제 생성 테스트 3종 + MEMORY 정렬 RSS 실측(363k행 +108MB, OOM 위험 낮음) | `p42_sqlite_probe.json` |
| P1-B KR·US 지문 | UP만 존재 | 운영 원장 **KR·US 지문 없음(사실)** → 격리에서 생성·변경·재평가·Layer2·DEV밖 불변 **전부 PASS** | `p42_fingerprint_kr_us.json` |
| P1-C `last_success=04:37` | 세대 등록 시각을 '마지막 성공'으로 표기 | 원인 확정 + 시각 7종 분리(기존 필드 유지) | `monitor_research_20261120.py` |

---

## Ⅰ. P0-A / P0-B — 정규 회차 지표 정정과 24시간 집계기 보강

### 1. `error_ratio=0` 의 **코드 원인** (확정)

`research/p41_rotation_24h_report.py` 는 `error_ratio` 를 이렇게 계산했다.

```python
error_ratio = dist("checkpoint_status").get("error", 0) / len(s_win)
```

그런데 `generation_rotation.rotate()` 의 기록 규칙은

```python
unfinished = status not in ("completed", "no_new_data")
checkpoint_status = ("partial_checkpoint" if (deferred or unfinished)
                     else ("error" if errors else "ok"))
```

이다. 즉 **엔진이 `status='error'` 로 끝난 회차는 `unfinished=True` → 반드시 `partial_checkpoint`** 가 되고,
`checkpoint_status='error'` 는 "정상 완료 회차인데 단계 하나가 예외" 인 드문 경우에만 붙는다.
게다가 `main()` 의 예외 경로는 `checkpoint_status='error'` 를 **stdout 에만** 쓰고 `rotation_runs` 행을 남기지 않는다.

증거(실제 06:08 회차 `ROT_24d738a70ecf`):

| 필드 | 값 |
|---|---|
| status / run_status | `error` / `error` |
| checkpoint_status | `partial_checkpoint` |
| 소요 | 0.33초 · `SQLITE_CANTOPEN(14)` |

그래서 회차 표에는 **오류 1건**이 있는데 `error_ratio` 는 0 이었다 — 세는 모집단이 달랐다.

### 2. 고친 방식 (모집단 분리 + 하위 호환)

| 모집단 | 분모 | 값 | 뜻 |
|---|---|---|---|
| `run_status` | 정규 회차 수(8) | completed · **no_new_data** · partial · error · busy_skip | 회차가 **무엇을 했는지** |
| `checkpoint_status` | 체크포인트를 남긴 회차 수(8) | ok · partial_checkpoint · error | 회차의 **재개 가능 상태** |

- 옛 키(`ok_ratio`·`partial_ratio`·`error_ratio`)는 그대로 두되, **`error_ratio` 의 의미를 `run_status` 기준으로 정정**하고
  옛 계산값은 `error_ratio_legacy_checkpoint` 로 보존했다(대시보드 소비자 호환).
- `no_new_data` 는 **새 가설 검증 성공이 아니다**(입력 동일 → 재평가 생략). `completed` 와 따로 센다.

### 3. 42차 요구 10개 지표 (실측, 창 05:38:19 ~ 09:08:17 · 경과 3.50h · **24h 미도달**)

| 지표 | 값 | 비고 |
|---|---|---|
| `scheduled_expected` | **8** | 첫 정규 회차에 맞춘 30분 격자(meta 의 `next_run_at`−`last_started_run_at`=30.0분) |
| `scheduled_started` | **8** | 05:38:19 · 06:08:03 · 06:38:13 · 07:08:22 · 07:37:54 · 08:08:30 · 08:38:20 · 09:08:41 |
| `scheduled_completed_ok` | **0** | 272 격자 평가를 끝낸 회차 없음(입력이 그대로라 재평가할 것이 없었음) |
| `scheduled_no_new_data` | **4** | 적재는 성공, 평가 생략 |
| `scheduled_partial` | **3** | budget_stop 2 · ingest_partial 1 |
| `scheduled_error` | **1** | 06:08 `SQLITE_CANTOPEN(14)` |
| `checkpoint_saved` | **8** | 8/8 회차가 체크포인트를 남김(ok 4 · partial 4) |
| `deferred_resumed` | **1/1 회차(2/2 단계)** | 07:08 의 `[6,8]` → 07:37 에 6=`ok`, 8=`ok` |
| `deferred_dropped` | **0** | 폐기 없음 |
| `timeout_no_json` | **0** | 05:38 이후 no-json 0건 |
| `maximum_pending_age` | **0초(pending 0건)** | TTL 6h |
| 부분 체크포인트 → 다음 정규 회차 완료율 | **0.667**(2/3) | 06:08→06:38 ✅ · 07:08→07:37 ✅ · **08:38→09:08 ❌**(둘 다 budget_stop) |
| TTL 6h 만료 폐기 | **0** | |
| `superseded` | **0** | 입력 변경으로 pending 을 폐기한 회차 없음 |
| 재개 후 원장 중복 | **post-fix 0** | `candidate_trials` 5,712/5,712 · `strategy_registry` 816/816 · `research_panel` 363,304/363,304 · `rotation_runs` 105/105 |

**정직한 한계**
- 24시간 창이 아직 차지 않았다(3.50h). 이 표는 **24h 운영 성적이 아니라 현재까지의 실측**이다.
- `scheduled_completed_ok = 0` 은 "고장"이 아니라 **입력이 04:37 이후 그대로**여서다(재평가할 새 입력이 없음).
  검증 중 272 격자 재평가는 KR·US 격리 테스트에서 실제로 확인했다(Ⅴ장).
- **검증 부하와 겹친 08:38·09:08 두 회차가 `budget_stop`** 으로 떨어졌다(엔진 10.6·14.0초, 회차 22·45초).
  회차 예산 여유(25.2초 가드)가 얇다는 41차 지적이 그대로 재현된 것이다. 이번 지시대로 예산·Hot 상한은 **바꾸지 않았다**.

### 4. 부수 발견 — `rotation_failure_links` 의 legacy 중복

`(run_key, source_bucket)` 기준 90행 중 82행이 중복처럼 보인다. 추적 결과:

- 19행/키는 **41차 중복제거 배포(06:27) 이전** 회차가 `rotation_id` 기준 `link_id` 로 남긴 **legacy** 다.
- 배포 이후에는 `link_id = hash(code|run_key|bucket)` + `insert or replace` 로 **1행만 유지**된다
  (`FL_88D2BA13FA` 가 07:38·08:08 회차에서 같은 행으로 갱신됨).
- 그래서 집계기는 `post_fix`(배포 이후)와 `legacy` 를 **나눠서** 센다 → post-fix 중복 **0**.

---

## Ⅱ. P0-C — 가설 Q1: 미국 동적 큐 **시간순 워크포워드** (신규 평가기)

`research/us_queue_walkforward_q1.py` (신규) · 코드·예산·Hot 상한 **무변경**(측정·시뮬레이션만)

### 1. 데이터 인과성 설계 (누출 0)

| 요소 | 규칙 |
|---|---|
| 원천 | `us_1m.db` `candles_1m` + **`bar_receipts`(봉별 실제 수신 시각)** + `queue_stats.json`·`collector_cursor.json` |
| 관측 시점 | 어떤 봉 b 는 `b.ts + 60 ≤ 방문시각` 이고 **정책이 그 종목을 그 시각에 fetch 했을 때만** 관측으로 친다 |
| 정책의 특징량·점수 | **자기 마지막 방문 시각까지**의 봉만 사용(미방문 구간은 모른다) |
| 정답(사건) | 전체 봉에서 계산(5분 수익률 ≥ +5% 첫 돌파, 가격 ≥ $1, 거래량 > 0, 종목별 30분 독립) |
| 감지 | 그 봉을 **실제로 fetch 한 라운드 시각**. 봉 마감 전에는 볼 수 없다 |
| 사전포착 | `감지시각 < 사건 봉 마감시각` **엄격 비교**. **상위 k 목록 포함은 감지로 세지 않는다** |
| 사전 신호 규칙 | 5분 수익률 ≥ +3% (모든 정책 **동일 규칙**), 사건 30분 전 구간에서만 인정 |

### 2. 창·표본

| 항목 | 값 |
|---|---|
| 워크포워드 창 | 2026-11-18 09:08 ~ 11-21 09:03 (3.0일) · **864회차**(5분) |
| 종목 풀 | **1,500**(운영 `universe_size`) · 봉 1,537,865행 |
| **독립 급등 사건** | **44건** (전부 사건 시작이 창 안 · 평가 불가 0건) |
| 수신 기록(`bar_receipts`) | 최근 **4.4시간치만** 보존 → 지연 실측·모델 검증에만 사용 |
| 수집 지연(실측) | 방문 직후 받은 봉 = 중앙 **65초**, p10 20초, p90 2,886초 · 60초 이내 **46.6%** |
| 모델 검증 | 연구 60 실제 수신 간격 **300초**(중앙) vs 시뮬레이션 A 방문 간격 **300초** · 시뮬 방문↔실제 수신 중앙 차이 **266초** |

> `bar_receipts` 가 4.4시간치만 남아 창을 수신 기록으로 자를 수 없었다. 그래서 **창은 봉 데이터**로 자르고,
> "방문 시각에 그 봉을 본다"는 모델은 **실제 수신 기록과 대조**(간격 300초 vs 300초, 중앙 차 266초)해 정당화했다.

### 3. 4종 비교 (요청 예산 220/회 동일 · 실측 초당 비용 0.108초/종목)

| 정책 | 사전포착 | 선행 5분 | 10분 | 15분 | 30분 | 최초 감지 지연(중앙/p90) | 늦은 감지 | 놓침 | 순환 주기 | 최장 미수집(중앙/최대) | API/회차 | 실행/회차 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| **A 현행** (Hot85+연구60+순환) | **16/44 (36.4%)** | 29.6% | 25.0% | 20.5% | 0% | **120초** / 1,800초 | 24 | 4 | **95분** | 5,700 / 5,700초 | 220 | 23.75초 |
| **B** (spark 감시+chart 적재) | 2/44 (4.5%) | 4.5% | 2.3% | 2.3% | 0% | 360초 / 2,280초 | 4 | **38** | **1,600분** | 96,000 / 160,200초 | 220 | 20.91초 |
| **C** (동적 점수 상위+최소순환) | **19/44 (43.2%)** | 34.1% | 31.8% | 27.3% | 0% | **0초** / 2,280초 | 20 | 5 | 145분 | 8,700 / 11,100초 | 220 | 23.76초 |
| **B+C** | 2/44 (4.5%) | 4.5% | 2.3% | 2.3% | 0% | 360초 / 2,280초 | 4 | 38 | 1,600분 | 96,000 / 160,200초 | 220 | 20.91초 |
| **B의 watch 채널**(spark 전 종목·close 전용) | **23/44 (52.3%)** | **43.2%** | 36.4% | 31.8% | 0% | **−60초** / 120초 | — | — | 전 종목 5분 | — | 75콜 포함 | — |

- **API 총량(3일)**: A·C 9.9GB / B·BC 15.8GB. 요청 수는 4정책 모두 회차당 220으로 같다(스파크 1콜=20종목).
- **연구 60 신선도**: 4정책 모두 방문 간격 **300초**(420초 게이트 통과).
- **전체 커버리지**: 4정책 모두 1,500종목을 창 안에 1회 이상 관측(비율 1.0). 차이는 **주기**다.

### 4. 해석 (내 판단)

1. **"사전포착"을 만드는 것은 큐가 아니라 규칙 + 그 종목을 그 순간 보고 있었는가다.**
   44건 중 사전 신호(5분 +3%) 자체가 있었던 사건은 A가 16, C가 19, B의 watch가 23건이다.
   동적 점수(C)는 변동성·거래대금 상위를 먼저 보므로 **급등 직전 종목을 더 자주 본다**(+3건) — 대신 일반 순환이
   145분으로 느려져 **놓침이 A 4건 → C 5건**으로 늘고 최장 미수집이 5,700초 → 11,100초가 된다.
2. **A는 이미 사전포착에서 크게 뒤지지 않는다**(36.4% vs 43.2%, 3건 차이). Hot85 가 일중 상승 상위를 매 회차
   먼저 보는 구조가 실제로 작동한다는 뜻이다. 41차의 "동적 큐 상위 120이 사건의 88%를 덮는다"는 사후 집계와 달리,
   **시간순으로는 그 우위가 3건**으로 줄어든다 — 사후 집계가 큐 우위를 과대평가했다.
3. **B(계층형)의 진짜 값은 chart 가 아니라 watch 다.** spark 는 close 만 주므로 캔들·거래량 규칙을 못 쓰고,
   chart 예산을 145로 깎아 일반 풀이 1,600분(27시간)이 된다 → chart 채널만 보면 **최악**(4.5%).
   그런데 **watch 채널로는 52.3% 사전포착·중앙 −60초**(사건보다 먼저!)다. 즉 "감시=spark, 검증=chart" 분리는
   **탐지 속도**를 사는 대신 **검증 깊이**를 판다.
4. **B+C 는 B와 같다**(chart 쪽 선택만 동적). 같은 예산에서 spark 75콜이 chart 75슬롯을 잡아먹기 때문이다.

### 5. 그래서 무엇을 하자는 것인가 (변경 아님 · 제안)

- **현행 A 유지**가 근거 있는 기본값이다. 동적 C 로 바꾸면 사전포착 +3건에 순환 95→145분을 지불한다.
- A에 **spark watch 를 얹는** 안이 가장 값이 크다: 75콜 = 5.25초 ≈ **chart 49슬롯(22%)**. 그 대가로 전 종목 5분
  감시(사전포착 36%→52%)를 얻고 순환은 95→약 119분이 된다. **다만 이는 회차 예산·구조 변경**이므로 이번 지시대로
  손대지 않았고, 승인 없이는 넣지 않는다.
- 사전포착 30분 구간은 4정책 모두 0%다. 5분 +3% 규칙으로는 30분 전에 알 수 없다 — **규칙 쪽 문제**이지 큐 문제가 아니다.

---

## Ⅲ. P1-A — SQLite 진단 후속 · `temp_store=MEMORY` 메모리

### 1. 임시파일 **실제 생성** 테스트 (격리 자식 프로세스)

같은 정렬(6만행·40바이트 텍스트)을 **TMPDIR 만 바꿔** 3번 돌렸다.

| 경우 | TMPDIR | temp_store | 결과 | 최대 RSS |
|---|---|---|---|---|
| 정상 | `/tmp` | FILE | **ok** 0.25초 | 13.6MB |
| 임시디렉터리 없음 | `/nonexistent_tmpdir_42` | FILE | **ok** 0.23초 | 13.4MB |
| 정상 | `/tmp` | MEMORY | **ok** 0.23초 | 17.0MB(+5.0MB) |

**정직한 결론**: TMPDIR 을 없애도 SQLite 는 `/var/tmp` → `/usr/tmp` → `/tmp` 로 **폴백**하므로 CANTOPEN 이 재현되지 않았다.
41차 보고의 "TMPDIR 128MB(tmpfs) + 디스크 임시 정렬" 설명은 **인과 확정이 아니다**. 실제 06:08 오류 코드도 확장코드 없는
plain `14`(CANTOPEN)였고 0.059초 만에 실패했다(정렬 스필이라면 시간이 걸린다).
이번에 추가로 시도해 **재현 실패**한 가설: ①TMPDIR 없음 ②WAL 을 쓰는 3중 프로세스 동시 open/close ③open 중 `-wal/-shm` 삭제
④fd 고갈. 넷 다 코드 14 를 만들지 못했다.
→ 그러므로 지금 남는 사실은 **"41차 조치(temp_store=MEMORY + CANTOPEN 1회 재시도) 이후 정규 회차 CANTOPEN 0건"** 뿐이고,
원인은 **미확정**으로 두는 것이 맞다. 다음 발생 시 이번에 보강한 진단이 확장코드·연결순서·보유 프로세스를 남긴다.

### 2. 진단 보강 (실측 확인)

| 항목 | 결과 |
|---|---|
| CANTOPEN(없는 경로) | `errorcode=14`, `SQLITE_CANTOPEN`, `extended_known=true` |
| 연결 순서 | `connect_ro()` 로 열면 `busy_timeout → temp_store → journal_mode(read) → query_only` 순서가 **기록됨**(실패해도 `connect_attempt` 로 남김) |
| 동시 프로세스 | contenders 에 `holds_db_fd`(그 프로세스가 DB/-wal fd 를 열고 있는지) + `/proc/locks` 의 **POSIX 잠금** |
| 잠금 실험 | `BEGIN EXCLUSIVE` + `busy_timeout=100` → `errorcode=5 SQLITE_BUSY`, POSIX 잠금 검출 ✅ (보유자가 자기 프로세스라 contenders PID 목록은 비어 있고, 그 사실을 `holder_note` 로 적는다) |
| 임시파일 | 진단 묶음에 `temp_probe`(위 표)가 함께 저장됨 |

### 3. `temp_store=MEMORY` 최대 메모리 · OOM 위험 (실측)

research_panel 과 같은 **30열** 행을 역순 ORDER BY + GROUP BY 로 정렬(외부 정렬 강제, cache 256KB).

| 행 수 | FILE 추가 RSS | MEMORY 추가 RSS | 소요(FILE/MEMORY) |
|---|---|---|---|
| 95,516 (UP DEV 실제) | 1.1MB | **28.3MB** | 0.72 / 0.83초 |
| 363,304 (research_panel 3시장 전체) | 1.4MB | **107.8MB** | 4.02 / 3.48초 |
| 외삽 100만행 | — | ≈ **297MB** | — |

- MemAvailable **1.23GB**(측정 시점) → 최대 워크로드가 **8.6%** 사용. **OOM 위험 낮음.**
- 단 100만행 이상 단일 정렬을 MEMORY 로 돌리면 300MB급이 되므로, 앞으로 패널이 100만행을 넘으면
  `temp_store` 를 임시로 FILE 로 두거나 정렬을 청크로 나누는 편이 안전하다(현재는 불필요).

---

## Ⅳ. P1-B — KR·US **실제 입력 지문** 생성 확인

### 0. `prod_shadow_ledger.db` 라는 파일은 없다 (용어 정리)

이 워크스페이스에 그 이름의 DB 파일은 없다. 지시서의 "prod_shadow_ledger" 는 실제로
**`scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db` 안의 `prod_shadow`(등록 4건: UP 2·KR 1·US 1)·`prod_signals`(43건) 테이블**이고,
입력 지문은 같은 DB 의 `research_meta`(`input_digest:<시장>:<d0>:<d1>`)에 저장된다. 아래 조회는 전부 그 DB 기준이다.

### 1. 운영 원장 실태 (읽기 전용 조회)

| 시장 | `input_digest` 기준값 | `dev_hash`(Layer 1) | 최근 rotate | 해석 |
|---|---|---|---|---|
| **UP** | **있음** `39055fa661c3debc` / run_key `bd6a2ab415e2b70e` / 95,516행 (08:08:48) | 있음 | 08:08 no_new_data | 정상 |
| **KR** | **없음** | 있음(05:21) | 05:20 no_new_data · **이후 rotate 없음** | 41차 코드 배포(06:27) 이후 **평가 단계까지 간 KR rotate 회차가 아직 없다** |
| **US** | **없음** | 있음(05:03) | 08:08 **ingest_partial** | US rotate 는 매번 ingest_partial 로 끝나 평가 단계에 도달하지 못했다 |

즉 "KR·US 지문이 실제로 생성됐는가"의 답은 **아직 아니다**. 원인은 코드 결함이 아니라 **회차 예산**이다
(US rotate 는 12.9초 중 12.6초를 적재에 쓰고 끝난다). 이 사실을 그대로 적는다.

### 2. 격리 사본에서 실제 rotate 로 확인한 것 (KR·US 각각, 6회 실행)

`research/p42_verify_fingerprint_kr_us.py` — 운영 원장 backup API 사본, `--total-budget 40`(검증용)

| 단계 | KR | US | 판정 |
|---|---|---|---|
| ① 지문 기준값 생성 | `c0b49c6b30f1ccee` / run_key `3db005c08e0ddbfb` / 91,704행 | `126075914de35520` / `7d9972ed370225d3` / 102,882행 | PASS |
| ② 같은 입력 재실행 | `no_new_data` · 지문 동일 · `integrity_action=none` | `no_new_data` · `stored_baseline` | PASS |
| ③ DEV 1행 `f0 +0.5` | **새 run_key `7d793794ef1f90fa`** · **tested=272** · `completed` · 지문 `c33ebc735ff19c6e` | **새 run_key `9f7982660a177c46`** · **tested=272** · `completed` · 지문 `93246198256b11b8` | PASS |
| ③-b **합계 보존 변형**(+0.125/−0.125) | run_key `7d79…` → **`2a6dcee39b79bb48`** · `recomputed_input_changed` · tested=272 | 동일 방식 새 run_key · `recomputed_input_changed` | PASS (Layer 2 작동) |
| ④ DEV **밖** 백필 1행 추가 | run_key **불변** · `no_new_data` | run_key **불변** · `no_new_data` | PASS |

### 3. DEV 밖 입력 변경(백필·정정) 정의 점검

`dev_content_hash` 는 `day_i between d0·d1 and lab>=0` 만 해싱한다 → **DEV 밖 백필은 입력 식별자에 영향이 없다**(설계대로).
정정의 경우:
- **DEV 안** 행 값 정정 → 합계 지문(Layer 1)이 먼저 잡고, 총합이 보존되면 **Layer 2** 가 잡아 run_key 재계산·재평가(③·③-b 실측).
- **DEV 밖** 행 정정 → 평가 입력 불변(정상). 단 그 행이 나중에 DEV 로 편입되는 국면 이동이 있으면 그때 run_key 가 바뀐다.
- 소급 백필이 DEV **안**으로 들어오면 값이 바뀌므로 ①과 같은 경로로 재평가된다.

---

## Ⅴ. P1-C — UP 06:38 정상 회차 vs GitHub `last_success=04:37` 불일치 규명

### 1. 원인 (확정)

`monitor_research_20261120.py` 의 `up_research()` 는

```python
row = c.execute("select generation_id, data_sig, created_at from research_generations order by gen desc limit 1")
last_success = row[2]        # ← '마지막 성공'이 아니라 **마지막 새 세대 등록 시각**
```

이다. 06:38 정규 회차는 `no_new_data`(적재 new=393, 평가 생략)로 **정상 완료**했지만 새 세대를 만들지 않았으므로
값이 **04:37:27**(gen 4 등록)에 머물렀다. GitHub `status.json` 은 이 값을 그대로 실어 보낸다.

### 2. 시각 7종 분리 (기존 계약 유지: `last_success` 는 그대로 둠)

| 필드 | UP 실측 | 뜻 |
|---|---|---|
| `last_success` (기존) | 2026-11-21 04:37:27 | **하위 호환**. UP 기준 "마지막 새 세대 등록" |
| `last_collect_success` | 2026-11-21T09:02:50+09:00 (수집기 cursor) | 운영 1분봉 수집 성공 |
| `last_ingest_success` | **2026-11-21 08:08:50** | 적재를 끝내고 평가 단계에 도달한 마지막 회차(no_new_data 포함) |
| `last_eval_success` | 2026-11-21 04:37:30 | 272 격자를 **실제 평가**한 마지막 회차(no_new_data 는 제외) |
| `last_generation_rotation` | 2026-11-21 04:37:27 | 새 세대 등록(= 옛 last_success) |
| `last_partial_checkpoint` | 2026-11-21 09:08:17 | 재개가 필요한 체크포인트(부분 완료 회차) |
| `last_error` / `last_error_recovery` | **06:08:03 / 06:38:31** | 오류와 **복구 완료 시각**을 분리 |
| `last_new_hypothesis_validation` | **null** | 통과(passed>0)를 낸 회차 없음 — `no_new_data` 38회는 여기 세지 않는다 |

KR·US 에도 같은 7종을 붙였다(각 시장의 `rotation_runs`·`rotation_errors`·`research_generations` 기준).
`timestamp_semantics` 로 각 필드의 뜻을 JSON 안에 함께 싣는다. (시각 값은 09:15 KST 재조회 기준이며, 회차가 돌 때마다 전진한다.)

### 3. `no_new_data` 를 새 가설 검증 성공으로 계산하지 않는지 확인

- `last_eval_success`(04:37:30)와 `last_new_hypothesis_validation`(null)을 분리했고, `no_new_data` 회차 38건은
  어느 쪽에도 들어가지 않는다.
- 집계기(P0-A)도 `scheduled_completed_ok`(0)와 `scheduled_no_new_data`(4)를 따로 센다.

---

## Ⅵ. 변경·생성 파일

| 파일 | 내용 |
|---|---|
| `research/p41_rotation_24h_report.py` | **수정**: error_ratio 모집단 정정 + 42차 10개 지표 + `metrics_42` + legacy/post-fix 중복 분리 |
| `research/us_queue_walkforward_q1.py` | **신규**: 시간순 워크포워드 평가기(A/B/C/B+C, watch 채널 분리) |
| `research/sqlite_diag.py` | **수정**: `connect_ro()`(연결 순서 기록), `temp_probe()`(임시파일 실제 생성), contenders fd 보유·POSIX 잠금, 확장코드 |
| `research/monitor_research_20261120.py` | **수정**: `timestamp_split()` — 수집·적재·평가·세대·부분체크포인트·오류/복구·가설검증 시각 분리(3시장) |
| `research/p42_verify_fingerprint_kr_us.py` | **신규**: KR·US 지문 생성·변경·Layer2·DEV밖 불변 검증 |
| `research/p42_sqlite_probe.py` | **신규**: 임시파일·MEMORY 메모리·진단 검증 |
| `research/p42_verify_all.py` | **신규**: 42차 회귀 37항목 |
| `research/p42_build_backdata.py` | **신규**: 보고서 백데이터 생성 |
| **산출물** | `research/reports/gpt_42nd_infra_report_20261121.md` · `research/evaluation_summaries/gpt_42nd_infra_20261121.json` · `research/test_results/verify_42nd_infra_20261121.json`(37/37) · `p42_rotation_metrics_20261121.json` · `p42_us_walkforward_20261121.json` · `p42_sqlite_probe.json` · `p42_fingerprint_kr_us.json` |

**건드리지 않은 것**: US 수집 예산(38초)·Hot 상한(86/70)·`FETCH_CAP`·풀 1,500·회차 예산 25.2초. 트랙2(`strategy_research_42_*`) 파일 없음.

## Ⅶ. 남은 한계와 다음 단계

1. **24시간 운영은 아직 3.5시간**이다. 24h 판정은 내일 같은 집계기를 다시 돌려야 한다(AI 0회).
2. **회차 예산 여유가 얇다** — 검증 부하가 겹친 08:38·09:08 이 `budget_stop`. 적재/평가 2프로세스 분리가 여전히 근본 해법이다.
3. **US rotate 가 매번 ingest_partial** 이라 US 평가·지문이 운영에서 만들어지지 않는다(Ⅳ-1). 적재 예산을 늘리거나
   US 전용 회차(예: 교대 1회는 US 에 온전히) 를 주는 결정이 필요하다 — **예산 변경이라 승인 사항**.
4. **CANTOPEN 원인은 미확정**으로 남는다(재현 4종 실패). 진단은 보강됐으니 다음 발생 시 코드·보유 프로세스가 남는다.
5. 워크포워드 **44사건·3일**은 표본이 짧다. `bar_receipts` 보존을 늘리면 같은 평가기를 더 긴 창·실수신 기준으로 돌릴 수 있다.
