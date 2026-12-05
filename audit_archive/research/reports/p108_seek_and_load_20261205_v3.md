# P108 seek · 창읽기 개선 및 검증 (2026-12-05)

대상: `research/p108_engine.py` (엔진 버전 문자열은 소비자 호환 때문에 `p108/1.3.0` 유지)
백업: `research/.bak_p108_engine_pre_seek_20261205.py` (2026-12-05 12:50 기준, 148,480 B)
패치: `research_verify/p108_patch/p108_seek_window.patch` (+145 / −19 행, 301줄 diff)
GPT 리뷰: `GPT-PICKLE-SWING-MARKET-SEEK-20261205-01` (ZIP `1OK1lPUJblBnk7-Lgxfwnq289sbZlRqOz`),
`GPT-PICKLE-DEEP-CAUSAL-THROUGHPUT-20261205-01` (16:07 접수, native 반례 4건)

---

## 0. 결론

1. **P108이 12-05 00:01부터 15:31까지 25회 연속 `new=0 · tested=0`였던 원인을 확정**했다. 콜드 `full-load`
   읽기(20종목×10일, 실측 콜드 29.5초)가 하드마감에 잘려 `bars.empty`로 끝나면, 종전 코드는 **커서를
   갱신하지 않고 반환**해 다음 회차가 같은 구간을 다시 읽는 교착이었다.
2. **읽기 워터마크(`p108_scan`) + 최근 우선 묶음 읽기 + 처리 몫 예약 + 커서 원자성**으로 수리했다.
   동결 스냅숏 A/B에서 **행 단위 100% 패리티**(217,010 / 235,342 / 178,278행, diff 0, ckpt 동일)를
   확인했고, 같은 증분 회차 적재가 **72.65초 → 5.30초**로 줄었다.
3. **라이브 반영 후 16:31 회차가 정상 가동**: `p108=st=ok, tested=48(new 32)`, 표본 +96,
   `full_cursor KRW-OPG` 전진, 분석 창 정상 적재. 12-05 15:31 이전 39연속이던 `zero_test_budget`
   경보도 해소 국면이다.
4. GPT의 `market-seek-v1`은 **원본 그대로는 채택하지 않았다**. 같은 목적을 단일 질의
   `select market, max(ts_utc) … group by market`로 달성했고(콜드 69.7초 → 0.21~0.25초,
   활성 305종목 **집합 완전 일치**), 이어 수집기 원장 `market_visit`(0.027초)을 정본으로 삼아
   신규상장까지 즉시 반영한다(6번).
5. GPT native 반례 4건은 **전부 native 코드에서 재현·확인**했고, 3건은 가드/수정을 반영했다
   (현 데이터에서 영향 0 → 패리티 유지), 1건(커서)은 이미 수리 항목과 동일하다.
6. **신규상장 누락을 실측으로 잡았다**: 7일 캐시(298종목)에 12-04 상장 `KRW-STABLE`이 없고, 사라진
   `KRW-SOPH`·`KRW-ZIL`이 남아 있었다. 수집기 원장 `market_visit`(307행, 읽기 0.027초)을 정본으로
   쓰고 갱신 주기를 6시간으로 낮춰, 같은 14일 활성 집합(297=297)을 사실상 0 비용으로 최신 유지한다.

---

## 1. GPT `market-seek-v1` ZIP 검증

| 항목 | 값 |
|---|---|
| 다운로드 | `downloads/GPT-market-seek-v1.zip` (4,162 B) |
| SHA-256 | `aa781e88f7d45b1b9d5057157df363cc5b6a60fb0d1e1c68ae8fc4c5a8c15c41` — **일치** |
| 내부 `SHA256SUMS` | 5/5 OK (`sha256sum -c`) |
| 단위 테스트 | `python3 -m unittest test_market_seek` → **7/7 OK** |
| 격리 위치 | `research_verify/gpt_market_seek_v1/` |

프로토타입 주장(합성 1,842,000행·307종목): distinct 0.0673초 vs keyset 0.0010초(66.8배), exact=True.
**합성 벤치이며 native 콜드 I/O가 아니다** — HANDOFF.md도 그렇게 밝히고 있다.

### native 계약 확인 (`upbit_1m.db`, mode=ro)

| 확인 항목 | 실측 |
|---|---|
| 테이블 | `candles_1m(market TEXT NOT NULL, ts_utc TEXT NOT NULL, …, PRIMARY KEY(market, ts_utc))` |
| PK 인덱스 | `sqlite_autoindex_candles_1m_1` — `market` BINARY(1) + `ts_utc` BINARY(1) |
| 보조 인덱스 | `ix_candles_1m_ts(ts_utc)` (12-05 04:20 생성) |
| `market` NULL / 빈 문자열 | **0 / 0** |
| distinct market | 307 (누적), 최근 14일 활성 **305**(스테이블 포함) · 스테이블 제외 **297** |
| 행 수 | 2,030,933 (11-16 04:15 ~ 12-05 06:24 UTC) |
| `market_list` 캐시 | 298종목(스테이블 제외), 12-03 12:00 UTC 갱신 — 신규 `KRW-STABLE` 누락 상태였음 |

### 시장 목록 열거 실측

| 방법 | 웜 | 콜드(첫 실행/BAK) | 비고 |
|---|---|---|---|
| `select distinct market … order by market` | 1.01초 | **21.2 ~ 69.7초** | PK 커버링 인덱스 전 구간 스캔(~12,000페이지) |
| keyset seek 307회 (GPT) | 0.028초 | (미측정) | 307회 × B-tree 탐색, 집합 동일 |
| `(market, max(ts_utc)) GROUP BY` | 0.21 ~ 0.25초 | 0.21~0.25초* | SQLite min/max 최적화, **14일 활성 집합 완전 일치(305=305, 스테이블 포함)** |

\* 직전 distinct 스캔으로 색인이 데워진 상태의 측정. 콜드 상한은 종목당 색인 엔트리 1개 탐색(≈600페이지)이다.

**계약 준수 메모(채택 판단)**: keyset은 "역사적 전체 목록"을 돌려주므로 활성 유니버스와 다르다
(307 vs 305). 엔진의 `market_list`는 최근 14일 활성 목록이 계약이므로, GPT 프로토타입을 그대로 쓰면
상장폐지 종목이 섞인다. `GROUP BY max(ts_utc)`는 이 계약을 그대로 지키면서 콜드 비용을 없앤다.
→ 엔진의 `market_list` 갱신 질의만 이 형태로 교체했다(12:13에 들어간 캐시·4초 데드라인·실패 시
캐시 유지 로직은 그대로 둔다).

---

## 2. 병목 규명 (native)

### 2-1. 증상
- `p108_rounds` 12-05 00:01~15:31: 회차 25건 **전부** `tested=0, tested_new=0`, `note=no_window_rows`.
- `p108_status.json`: `ingest.budget_hit=true`, `window_error=OperationalError: interrupted`,
  `zero_test_budget_streak=39`, `full_cursor` 고정.
- 표본 마지막 적재: **12-04 06:46:43 UTC**(bar_ts 12-03 19:48 UTC). 이후 24시간 공백.

### 2-2. 원인 사슬
1. `last_full_load`가 12-02 22:15 UTC라 12-03 22:15 UTC부터 `full=True`(10일 창).
2. full 회차는 `FULL_CHUNK=20`종목 × 10일을 `_read_bars_chunked`(10종목 묶음)로 읽는다.
   콜드 실측: **20종목×10일 29.5초**(웜 4.0초, 두 번째 0.22초) — 회차 적재 예산 6.3초의 5배.
3. 질의가 하드마감(`hard_end-2`)에 인터럽트되면 그 묶음까지 전부 잃고 `bars.empty`.
4. 종전 코드는 `if bars.empty: return stats` — **`full_cursor`를 갱신하지 않는다.**
   (`last_done or mk_sel[-1]` 갱신 경로는 bars가 있을 때만 닿는다.)
5. 다음 회차도 같은 20종목을 다시 읽는다 → 교착. `last_full_load`도 갱신되지 않아 full 모드 고정.
6. 게다가 적재 예산을 읽기에 다 쓰면 **방금 읽은 종목을 처리할 시간이 없어** `new=0`
   (실측: `read_done=4, new=0`).

### 2-3. 12-04 16:00 ~ 12-05 00:01 P108 회차 공백 (요청 항목)
- P108 버그가 아니다. **전 예약 액션이 동시에 멈춘 환경 중단**이다.
  - 🔬 자가발전 heartbeat: 12-04 16:00:57 → **21:31:29** (중간 기록 없음)
  - 📈 업비트 수집 heartbeat: 12-04 16:05:08 → **21:30:29** (`sched_delay=91s`로 재개)
- 재개(21:30) 이후에도 00:01까지 P108 회차가 없던 것은 `check.sh`가 **유지보수·적재·따라잡기 회차에서
  P108을 쉬기** 때문이다(21:31 maint, 21:46 catchup, 22:01/22:16 ingest, 22:31 maint, 22:46/23:01/23:16
  ingest, 23:31 maint) — 23:46부터 P108 회차 재개, 그때는 이미 콜드 교착 구간.

---

## 3. 패치 내용 (반영 완료)

| # | 변경 | 이유 |
|---|---|---|
| 1 | 신규 테이블 `p108_scan(market, last_scan_ts)` | ckpt는 "표본이 생긴 마지막 봉"이라 표본 0인 종목(시장 목록 298 중 ckpt 보유 142, 나머지 156)이 영원히 전진하지 않는다. 읽고 판정을 끝낸 봉을 따로 기록해 다음 읽기 하한으로 쓴다. |
| 2 | 종목별 읽기 하한 `max(start_ts, KST자정(워터마크−67분))` | 워터마크 앞 67분이면 `span60 ≤ 65분`을 통과하는 모든 판단봉의 60봉 룩백이 창 안에 들어온다. **하한을 KST 자정으로 내리는 이유**: f13(`ret_from_open`)이 "그 KST 일의 첫 봉" 기준이라, 낮 중간을 자르면 값이 달라진다(패리티 검증에서 실제 검출·수정). |
| 3 | 하한 최근 순 정렬 + 워터마크 없음은 1종목씩, 있음은 10종목 묶음 | 콜드에서 비싼 10일치 묶음이 앞에 오면 예산을 다 먹고 표본 0. 최근 것부터 읽어 회차마다 진척. |
| 4 | 읽기 예산에서 처리 몫 예약(`min(2.0, max(0.6, 25%))`) | 읽기만 하고 처리 못 하는 회차 제거. |
| 5 | 커서는 **처리한 종목까지만** 전진, `bars.empty`여도 (읽기가 정상 완료되면) 전진 | 미처리 종목 건너뛰기·교착 제거. GPT 반례 3번과 동일 항목. |
| 6 | `market_list` 갱신 질의 → `(market, max(ts_utc)) GROUP BY` | 콜드 69.7초 → 0.2초대, 활성 집합 동일(305=305). 9번에서 `market_visit` 정본으로 한 번 더 대체(폴백으로 유지). |
| 7 | look-ahead 가드: 판단봉 `delay < 0` 제외, **이전 59봉 수신 ≤ J** 강제 | GPT 반례 1번. 60봉 특징창에 미래 도착 봉이 섞이는 경로 차단. |
| 8 | `_round_quality(..., bool(fb[q]))` → `bool(fb[s0+ii[q]])` | GPT 반례 2번. `fb`는 세그먼트 위치 배열인데 후보 순번으로 조회하고 있었다(계측 오류). |
| 9 | 시장 목록 갱신: 7일→6시간, 정본을 수집기 `market_visit`으로, 없으면 group-by 폴백 | 12-05 16:39 캐시에 신규상장 `KRW-STABLE` 누락·폐지 `KRW-SOPH`/`KRW-ZIL` 잔존. `market_visit` 읽기 0.027초, 활성 집합 candles group-by와 완전 일치(297=297). |

변경하지 않은 것: 승격·추천·실거래·예약·DB 스키마(운영 DB는 `mode=ro`만), 엔진 버전 문자열(1.3.0),
후보 생성·평가·승격 규칙.

---

## 4. 패리티 검증 (동결 스냅숏 A/B)

방법: 운영 DB 4종(`upbit_1m`·`upbit_micro`·`upbit_ob_hf`·`p108_binance`)을 sqlite backup API로 동결하고,
`end_ts`를 고정(`P108_NOW`)한 테스트 사본에서 **기존 엔진 vs 패치 엔진**을 같은 상태에서 돌려
`p108_samples` 65개 열(생성시각·hf 부착 열 제외) + `p108_ckpt`를 비교했다.

| 시나리오 | 기존 | 패치 | 결과 |
|---|---|---|---|
| 전체 재적재(10일, rebuild) | 178,278행 | 178,278행 | **0 diff**, ckpt 동일 |
| 10일 창 1회차 (스냅숏 04:24) | 15,421표본 / 217,010행 | 동일 | **0 diff** |
| 다음 증분 회차 (최신 스냅숏, 워터마크 경로) | 18,332표본 / 235,342행 (적재 72.65초) | 동일 (적재 **5.30초**) | **0 diff**, ckpt 동일 |

- `end_ts`를 고정하지 않은 1차 시험에서는 시장별 1건(총 44건)이 어긋났는데, 원인은 코드가 아니라
  **회차 시작 시각 차이(56초)**로 6시간 창의 시작 봉이 달라진 것이었다 → 고정 후 0 diff.
- `f13(ret_from_open)` 불일치(5,660행)는 하한을 KST 자정으로 내려 해소(3-2).
- hf 열(`h0..h15`, `hf_ts`, `hf_lag_s`)은 부착 타이밍에 따라 달라 비교에서 제외했다(표본 생성과 무관).

### 복구 실측 (격리 상태, 라이브 파라미터 `--budget 14 --shell-budget 20`)

| 회차 | tested | new | budget_hit | read_done | full_cursor |
|---|---|---|---|---|---|
| 1 | 32 | 96 | True | 8 | KRW-ORBS |
| 2 | 38 | 1,920 | False | 20 | KRW-PRL |
| 3 | 46 | 2,644 | False | 20 | KRW-RE |
| 4 | 46 | 2,680 | False | 20 | KRW-SENT |

**라이브(16:31:44 KST)**: `p108=st=ok tested=48(new 32)`, 표본 +96, `read_done 7`, `scan_advance 7`,
`full_cursor KRW-OPG`, 창 `a45d5cc9ea43` 정상.

---

## 5. GPT native 반례 4건 실측 (`research/p108_engine.py` 최신 기준)

### ① `trailing60` look-ahead (L973~976) — **경로 확인, 현재 데이터 누출 0, 가드 추가**
- 코드는 판단봉 자신의 `delay = J − (t+60) ≤ 600`만 본다. **이전 59봉의 수신 시각이 J보다 늦는지
  검사하지 않는다** → 지적대로 누출 경로가 열려 있다.
- native 실측(11-25~12-05, 305종목, 세그먼트 2,000개, 성숙 후보 **193,409**):
  - 이전 59봉 수신 최댓값 > J: **0건 (0.000%)**
  - `delay < 0`: **0건** (bar_receipts min delay = 60초)
  - 수신 결측(`fb`): **0건** — 1,433,955봉 = 1,433,955영수증, `received_at` 역전 0건
  - 최대 지연 75,343초(20.9시간) 봉이 있으나 수신 시각이 단조라 역전은 없다.
- 조치: `delay < 0` 제외 + 이전 59봉 수신 ≤ J 강제. **합성 주입 시험**에서 3봉 전 수신을 5분 늦추자
  해당 후보들이 정확히 걸러짐을 확인. 현 데이터에서는 0건이라 **패리티 불변**.
- `t+150` 프록시: 결측 시 `J = ts+150`(보수적으로 늦은 시각)이고 `fb`로 계측된다. 별도 표식은
  `new_no_receipt`로 남는다. 현 데이터 결측 0.

### ② `fb[q]` 인덱스 불일치 (L1077) — **확인, 수정**
- `fb`는 `ts[s0:e0]` 길이의 배열인데 `q`는 `sel` 안의 후보 순번이다. `fb[q]`는 엉뚱한 봉을 본다.
  → `fb[s0 + ii[q]]`로 수정. 현 데이터 결측 0이라 값 변화 없음(계측 정합성만 회복).

### ③ `full_cursor` 전진 (L1108~1117) — **확인, 수리 항목과 동일**
- 종전: `meta_set(full_cursor, last_done or (mk_sel[-1] …))` + `bars.empty` 조기 반환.
  빈 묶음/미처리에서 **묶음 마지막 종목으로 건너뛰거나(손실) 아예 전진하지 않는다(교착)**.
- 수리: 처리한 종목까지만 전진, 읽기가 정상 완료된 빈 묶음은 전진. 미처리 종목은 다음 회차가 다시 읽는다.

### ④ `market-seek-v1` + `ts_utc` 창 읽기 패리티
- seek: §1 실측. `ts_utc` 인덱스는 **count·max에는 즉효**(10일 1.43M행 count 0.025초)지만,
  행을 실제로 가져오는 창 읽기는 웜 0.78초(PK 묶음 0.58초)로 **더 낫지 않다**(테이블 랜덤 액세스).
  → 창 읽기는 PK 종목 구간 + 워터마크를 유지하고, `ts_utc` 인덱스는 시장 목록·신선도 질의에만 쓴다.

---

## 6. 남은 위험 · 미완

1. **첫 사이클 비용**: 워터마크가 없는 156종목은 첫 읽기가 10일치(콜드 종목당 ~1.7초)다. 회차당
   1~2종목씩 전진하므로 한 바퀴에 하루 안팎 걸릴 수 있다. 그동안에도 매 회차 표본은 쌓인다.
2. **시장 목록 갱신**: `market_visit` 경로는 콜드에서도 3페이지(0.03초)라 4초 데드라인에 걸리지 않는다
   (강제 갱신 시험: 적재 6.08초→3.41초, 신규 3,647표본). `market_visit`이 없을 때만 쓰는 group-by
   폴백은 콜드에서 4초를 넘길 수 있고, 그때는 기존 캐시로 계속한다.
3. **패리티 범위**: hf 부착 열과 `created_at`은 비교 제외. `p108_scan`은 신규 테이블(기존 소비자 무영향).
4. 후보 생성·평가·승격 로직은 건드리지 않았다. look-ahead 가드는 현 데이터에서 발동 0건이다.
5. GPT `market_seek.py` 원본은 채택하지 않았다(§1 계약 사유). 필요하면 `research_verify/`에 보존.

---

## 7. 산출물

- 패치: `research_verify/p108_patch/p108_seek_window.patch`
- 백업: `research/.bak_p108_engine_pre_seek_20261205.py`
- 패리티 작업장: `research_verify/parity/` (freeze.py, run_frozen.py, eng_old_tf.py, eng_new_tf.py)
- 반례 실측: `research_verify/seek_bench/native_counterexample.py`, `bench_market_seek.py`, `bench_cold.py`
- GPT ZIP 격리: `research_verify/gpt_market_seek_v1/`
