# GPT 49차 트랙A 보고서 — candles_1m PK 인덱스 조회 · 06시 다이제스트 무과금 체인

생성 2026-11-21T17:10:40+09:00 · 프로토콜 `p49-track-a/1.0.0`
실행 `research/p49_pk_and_digest_verify.py` · 검증 `research/test_results/verify_p49_track_a_20261121.json`
경계: 라이브 수집기·예산·forward_tracks·D70c·동결모델·모의투자·실거래 **무수정**. 아래 값은 전부 실측이고 추정치는 쓰지 않았다.

## 0. 결론

- **P0-1 등가성**: 시장·봉시각·OHLCV·특징 17개·모델점수·선택경보·진입가가 이전 쿼리와 **완전 일치** (사례 2개, stage_live 산출 JSONL 바이트 동일).
- **P0-1 성능(동일 스냅샷·교대 측정)**: 조회 p50 2.108s → **0.501s** (×4.21), p90 2.274s → 0.524s. 커널에서 읽은 바이트 243.2MB → **38.4MB** (×6.33).
- **전 경로(stage_live)**: 벽시계 p50 5.04s → **3.3s** (×1.53) · peak RSS 146.9MB → 146.9MB · 신호 수 동일.
- **P0-2 06시 체인**: state 사본에서 전체 체인 완주(25.25s) · 재실행 멱등(추적 249행 동일, API 증가 0) · 예산 분할→재개 정상 · 실패주입 후 완주.
- **실제 5분 러너 벽시계**: 교체 전 n=32 p50 11.0s·p90 48.0s(40초 이상 11회) → 교체 후 n=14 p50 1.0s·p90 9.0s.

## 1. P0-1 — 무엇을 바꿨나

파일: `research/p46_up_shadow_causality_and_models.py` 의 `live_matrices()` **한 함수**. `stage_live` 의 결정 로직(수신매핑·as-of·진입가·쿨다운·상위 3건)은 한 줄도 바꾸지 않았다.

### 스키마 (읽기전용 확인)

```
CREATE TABLE candles_1m (
            market TEXT NOT NULL,
            ts_utc TEXT NOT NULL,
            ts_kst TEXT NOT NULL,
            open REAL NOT NULL,
            high REAL NOT NULL,
            low REAL NOT NULL,
            close REAL NOT NULL,
            volume REAL NOT NULL,
            trade_price REAL NOT NULL,
            PRIMARY KEY (market, ts_utc)
        )
```

- PK = `(market, ts_utc)` · 자동 인덱스 `sqlite_autoindex_candles_1m_1` · 저널 wal · 1690288행 · 302종목 · 2026-11-08T22:02:00~2026-11-21T08:03:00
- `ts_utc` 는 19자 고정 포맷(`YYYY-MM-DDTHH:MM:SS`) → 문자열 비교 = 시간 비교(전수 확인: 단일 길이)

### 조회 변경

| | 이전 | 이후 |
| --- | --- | --- |
| 봉 조회 | `where market like 'KRW-%' and ts_utc>=?` **전체 인덱스 스캔(168만행)** | 종목별 `where market=? and ts_utc>=? and ts_utc<=?` **PK 범위 SEARCH** |
| 종목 목록 | `group by market order by market` (168만 인덱스 엔트리 + 임시 정렬) | `fetch_log ∪ bar_receipts` (302행, 수집기가 봉과 같은 종목에 반드시 쓰는 두 테이블) |

- 종목 목록 근거: 수집기는 `INSERT OR IGNORE candles_1m` 직후 **같은 종목의 `fetch_log` 행을 ok/error 둘 다 upsert** 한다(collector `check.sh` 596·610행). 그래서 `fetch_log` 는 `candles_1m` 종목을 구조적으로 포함하는 상위집합이고, 상위집합에만 있는 종목은 해당 구간 봉이 없어 전부 NaN 행이 되어 선택·횡단면 특징(`f_market_med60`)에 영향을 주지 않는다.
- 폐기 조건(`j<0`, `j>=n_col`)·배열 배치·시장 정렬 순서는 그대로다. 상한(`ts_utc<=?`)은 격자 마지막 열 다음 분이라 이전에 버려지던 행만 잘라낸다.

### EXPLAIN QUERY PLAN (실측)

- `legacy` 이전 → ['SCAN candles_1m USING INDEX sqlite_autoindex_candles_1m_1']
- `pk` 이후 봉 조회 → ['SEARCH candles_1m USING INDEX sqlite_autoindex_candles_1m_1 (market=? AND ts_utc>? AND ts_utc<?)']
- `markets` 종목 목록 → ['MERGE (UNION)', 'LEFT', 'SCAN fetch_log USING COVERING INDEX sqlite_autoindex_fetch_log_1', 'RIGHT', 'SCAN bar_receipts USING COVERING INDEX sqlite_autoindex_bar_receipts_1']

## 2. P0-1 — 등가성 실측

같은 DB 스냅샷(`<WORKSPACE>/research/.p49_pk/equiv/snap.db`, sha256 `4118700707e97902`)에서 이전 구현과 새 구현을 **같은 결정시각**으로 돌려 비교했다.

| 사례 | 결정시각 | 격자 | 시장 | 채워진 셀(이전/이후) | 봉시각 | 배열 | 특징 | stage_live 행 | 신호 수 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| latest | 2026-11-21 16:41:00 | 462 | 302 | 63485/63485 | True | True | True | True | 9/9 |
| utc_day_boundary | 2026-11-21 12:17:00 | 198 | 302 | 24321/24321 | True | True | True | True | 9/9 |

세부: 시장 목록 `True` · 점수 `True` · 진입가 `True` · 특징 차이 없음

## 3. P0-1 — 성능·동시성 실측

스냅샷 267.59MB · 1688651행 · 조회구간 2026-11-21 09:00:00~2026-11-21 16:51:54. 이전/이후를 **교대**로 돌려 같은 캐시 상태에서 쟀다.

| 조건 | 이전 p50 | 이전 p90 | 이전 p99 | 이후 p50 | 이후 p90 | 이후 p99 | 배율(p50) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 읽기량 측정 회차(페이지캐시 비움 시도) | 1.454s | 2.055s | 2.055s | 0.38s | 0.496s | 0.496s | ×3.83 |
| 온 캐시 | 2.108s | 2.274s | 2.31s | 0.501s | 0.524s | 0.66s | ×4.21 |
| 합성 동시 쓰기(수집기 INSERT 패턴) | 2.171s | 2.308s | 2.371s | 0.469s | 0.49s | 0.505s | ×4.63 |
| 실제 라이브 DB + 실제 수집기 동시 | 2.023s | 2.661s | 2.661s | 0.532s | 1.508s | 1.508s | ×3.8 |

- 커널에서 읽어온 바이트(rchar) 중앙: 이전 **243.2MB** → 이후 **38.4MB** (×6.33)
- 이 환경은 저장소가 RAM 기반이라 `/proc/self/io` 의 read_bytes 가 항상 0 이었다(페이지캐시 DONTNEED 후에도 0 — 별도 확인). 그래서 **디스크 냉캐시 지연은 측정 불가**이고, rchar(캐시가 비었다면 필요할 IO 량)로 대체했다. 이전 구현이 168만행을 매 회차 훑던 것이 IO 6.3배 차이의 원인이다.
- 합성 동시 쓰기: writer writes=49 busy=0 · 조회 중 SQLite busy/lock 예외 **0건**
- 실제 라이브 DB(창 16:53:29~16:53:41): busy/lock **0건** · 수집기 수신 사이클 38회, 그 사이 최대 간격 **1s**(직전 30분 기준선 313s) → 수집기 무영향
- 전 경로 `stage_live` 3회씩: 이전 [7.34, 4.92, 5.04]초 / 이후 [3.5, 3.2, 3.3]초 · peak RSS 146.9MB / 146.9MB

### 실제 5분 러너 벽시계 (체크 heartbeat)

| 구간 | 회차 | p50 | p90 | 최대 | 40초 이상 |
| --- | --- | --- | --- | --- | --- |
| 교체 전(14:32~16:38) | 32 | 11.0s | 48.0s | 53s | 11 |
| 교체 후(17:02~) | 14 | 1.0s | 9.0s | 9s | 0 |

주의: 교체 후 구간은 표본 10회이고 그중 여러 회차가 '같은 수신 사이클'이라 0~1초에 끝난 quiet 회차다(러너 코드 동일). 실제 수신이 있던 회차는 9s·1s 였다. 회차가 더 쌓이면 분포가 갱신된다.

## 4. P0-2 — 06시 다이제스트 체인

`scheduled-actions/🔬-up-shadow-수신정렬-연구/check.sh` 의 **06:00~06:59 다이제스트 분기 안에서만** `p49_pk_and_digest_verify.py --stage digest` 를 부른다. 5분 러너·수집기·예산·거래 코드는 무수정.

- 순서: `collect`(러너 원장 현재+최근 archive+호가 → state 안 추적 DB) → `prune`(러너 live 경보만·48h 창 유지, 45차 p45_549 배치와 창 밖은 history 로) → `backfill`(결측 분만·종목당 1회·회차 40·하루 400호출 상한) → `track` → `quotes-paired` → `report`(일일 MD/JSON)
- 체크포인트 `state/p49_digest/ckpt.json`: 단계별 소요·오류·연속실패. 남은 시간이 3초 미만이면 다음 회차로 넘기고 완료 단계는 재실행하지 않는다. 같은 단계 3연속 실패면 건너뛰고 보고서에 남긴다.
- AI 호출 0: 체인이 끝난 회차에서만 check.sh 가 exit 0 → 기존 06시 다이제스트 턴 1회. 미완료 회차는 exit 1(quiet). 06:45 이후 미완료면 `--final` 로 부분 다이제스트를 닫고 사실만 보고한다.
- 샌드박스 제약: 체크 환경은 `state/` 밖이 읽기전용(실측: research·downloads 쓰기 실패, state만 성공). 그래서 추적 DB·요약·피드·잠금을 전부 `state/p49_digest/` 에 두고, p48 모듈은 **전역 경로만** state 로 돌려 그대로 재사용한다(코드 무수정).
- 추적 규칙은 p48 그대로다: 61분 창(진입봉+60분), +5%/-3%/60분 만기, 무거래 캐리, 호가 진입 vs 봉종가 쌍대비교.

### 격리 검증 (state 사본 + 라이브 DB 스냅샷 고정)

- 현재 원장 9행 + p46 연구 DB + 최근 archive 수집 → 경보 249 · 추적 249 · history 0 · 무거래확정 1335 · API 40
- 단계 소요: {"collect": 0.49, "prune": 0.15, "backfill": 19.53, "track": 3.29, "quotes_paired": 1.48, "report": 0.06}
- 재실행: 추적 249행 **동일 True** · API 40→40 (증가 0)
- 4.5초 예산: 완료단계 ['collect', 'prune', 'backfill'] → 다음 회차 재개 완주 True
- 실패 주입(연속): 시도 ['error', 'error', None, None] · 3회 후 건너뛰고 완주 True · 오류기록 3
- 추적 상태: {"carried_stale": 1, "immature": 66, "no_data": 71, "priced": 73, "priced_carry": 38}

### 실행환경 실측 (`scheduled-action check`)

- 06시 분기를 테스트 창으로 열어 실제 실행: **outcome=fired, exit 0**, stdout 에 `digest_due ...` 블록.
- 두 조건 실측: (a) 체인 상태가 이미 찬 회차 — 러너 1~9초 + 체인 6초 = **11초**. (b) `state/p49_digest/` 를 통째로 비운 **첫 실행** — collect 0.5s·prune 0.16s·backfill 19.8s(회차 상한 40콜)·track 3.6s·quotes-paired 1.3s·report 0.06s = 체인 26초, 러너 포함 **27초**(60초 상한 안), 오류 0.
- 창을 06:00~06:59 로 되돌린 뒤 같은 명령: **quiet(exit 1)** — 창 밖에서는 깨우지 않는다.
- 체인 중 1회 `OperationalError: unable to open database file`(수동 파일 삭제와 겹친 순간)이 기록되고 다음 회차에 그대로 재시도되어 완주 — **오류 기록·복구 경로가 실제로 동작**함을 확인.

### 이 체인이 실제로 낸 첫 다이제스트 (2026-11-21, state 실데이터)

- 경보 296건(p48_live 18, shadow 278) · 추적 296 · 성숙 217 · 정확가격 27.4% · 캐리10분내 44.6% · 순손익 평균 0.652%·합계 88.1% · 승률 0.593
- 결측: DB 8201 · API 0 · 무거래 2890 · 미확보 5084 · 결정지연 중앙 293.0초/p90 715.0초
- 호가 진입 vs 봉종가: 쌍대 49/50 · 진입가 차이 중앙 0.221% · 순손익 차이 평균 -0.276% · 호가 우세 0.102
- 파일: `<WORKSPACE>/scheduled-actions/🔬-up-shadow-수신정렬-연구/state/p49_digest/daily/2026-11-21.json`
- 주의: 이 값은 **회차 API 상한(40콜)** 안에서 채운 첫 실행 결과다. 결측 미확보 5084 분은 다음 회차들이 이어서 채우므로(무거래 확정은 3일 캐시) 표본이 늘면 가격확인율이 올라간다.

## 5. 남긴 것 / 확인하지 못한 것

- 06:00 **정각**의 자동 실행은 시각을 기다릴 수 없어, 같은 실행환경에서 분기를 직접 돌려 확인했다. 다음 실제 06:00 실행이 첫 자동 회차다.
- 디스크 냉캐시 지연은 이 환경에서 재현 불가(저장소 RAM 기반, read_bytes 항상 0) → IO 량(rchar)으로 대체 보고.
- `candles_1m` 외 조회는 손대지 않았다: `bar_receipts` 전체 스캔(99,286행, 약 0.04초), p48 `track`/`quotes-paired` 의 `ts_utc` 범위 스캔(종목 필터 없음). P0-1 범위 밖.
- `action.md`(06시 턴 지시문)는 소유 파일이 아니어서 고치지 않았다. 체인 산출물은 stdout 으로 전달되고, ingest·alignment 는 기존 턴 절차가 그대로 수행한다.

## 6. 산출물

- `research/p46_up_shadow_causality_and_models.py` — `live_matrices` 조회만
- `scheduled-actions/🔬-up-shadow-수신정렬-연구/check.sh` — 06시 다이제스트 분기만
- `research/p49_pk_and_digest_verify.py` · `research/verify_p49_track_a.py`
- `research/test_results/verify_p49_track_a_20261121.json` · `research/evaluation_summaries/gpt_49th_track_a_20261121.json`
- 다이제스트 산출물: `state/p49_digest/daily/YYYY-MM-DD.md|json` · `state/p49_digest/summary_*.json`

## 7. 참고 — 최근 5분 러너 상태

```
2026-11-21 17:04:14 KST	quiet	1s
2026-11-21 17:04:55 KST	quiet	1s
2026-11-21 17:05:24 KST	measured	9s
2026-11-21 17:05:37 KST	measured	1s
2026-11-21 17:08:55 KST	quiet	0s
2026-11-21 17:09:27 KST	quiet	0s
2026-11-21 17:09:51 KST	quiet	1s
2026-11-21 17:10:30 KST	measured	5s
```
