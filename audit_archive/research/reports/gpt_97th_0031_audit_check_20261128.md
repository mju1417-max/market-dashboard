---
title: "🔍 0031 GPT 감사 대조·UP 원천 보존 검증"
---

# 제97차(0031) GPT 감사 대조 · UP 원천 보존 검증

- 작성: 2026-11-28 00:40~00:58 KST · 백그라운드 작업 `handoffs/🔍-0031-gpt-감사-대조-보존-검증` → `handoffs/🔍-0031-gpt-감사-대조-이어서-완결`(이어받아 JSON 미완성 편집 완료·재검증·완결성 대응표 추가)
- 대상: 2026-11-27 23:03:51 KST GPT 독립감사(공개본 커밋 `9c82ca43`(23:03:50) · `e2de45f6`(23:03:52), `data/status.json`·`monitor/latest.json` `generated_at` 23:03:47/23:03:51)
- 실측: 2026-11-28 00:40~00:57 KST (UP 원천 DB·아카이브, 공개 게시본 22:13~00:44 커밋, 전진 원장)
- 백데이터: `research/evaluation_summaries/gpt_97th_0031_audit_check_20261128.json`
- 보조 증거: `research/evaluation_summaries/gpt_97th_0031_scan_coverage_recompute_20261128.json` (읽기 전용 재계산 1회, `--no-write`)
- 경계: **실거래·자동주문·동결 전략·`live_enabled`·예약·수집기 설정 변경 0. 외부 발송 0.** 모든 DB는 `mode=ro`로만 열었고, 운영 코드는 한 줄도 수정하지 않았다(수정안은 5절 제안만).

## 0. 요약 — 감사 4개 항목 판정

| # | 감사 지적 | 판정 | 핵심 근거 |
|---|---|---|---|
| 1 | UP 원천 DB 936,213봉 vs 수집 로그 차이 409,021봉 · 절체로 1,567,429봉 이동 · 삭제/유실 여부 | **유실·삭제 0건. 409,021은 카운터 정의·잔존값 차이** | 절체 원본 2,461,676행 = 라이브 894,247 + 아카이브 1,567,429(겹침 0). 현재 재검증: 원본 2,461,676행 중 **라이브∪아카이브에 없는 행 0**, 내용 불일치 0, 영수증 누락 0. 409,021은 `SUM(fetch_log.candles_saved)`(1,345,234) − `COUNT(*)`(936,213)이며, `candles_saved`는 **시장별 마지막 수집 시점 COUNT**인데 11-27 16:07 절체 전 값이 남은 44개 시장이 +303,780을 만든다(현재 실측). |
| 2 | 상위 집계는 "UP 고유 행 수 미확인", 상세는 "936,213봉" 불일치 · 캐시 지연 608초 | **불일치 사실. 원인은 하드코딩. 608초는 정상 주기** | `research/collab_ledger.py` `build_latest()`의 `totals.candles_1m_unique_rows="미확인"`·설명 문자열이 **상태와 무관하게 고정**되어 있고, 시장 상세는 `export_dashboard_json._bars_count()`가 이번 회차 COUNT(*)에 성공해 936,213을 실었다. 캐시는 TTL 1,200초·갱신 트리거 900초이며 23:03 608초 → 23:08 910초 → **23:14 20초(23:13:45 재생성)**로 정상 순환했다. |
| 3 | 3시장 "실제 분석 종목 수"가 왜 미확인인가 | **필드 부재(null 아님)** | 공개 `monitor/latest.json`의 `markets.{upbit,kr,us}`에는 스캔/분석 종목 필드 자체가 없고(`symbols`=봉 보유 종목, `universe`만 존재), `data/status.json`의 시장 블록에도 `last_scan` 필드가 없다. 실제 분석 수는 `scan_coverage` 계열에만 있다. |
| 4 | UP 추가 청산 6건·3승·+2.207%p (1,607→1,613) 원장 일치 | **일치** | 공개 22:13:29(1,607/704/−51.763) → 23:03:51(1,613/707/−49.556) = +6건·+3승·+2.207%p. 원장 `settled_at` 창 안 6건·3승·**+2.206%p**(0.001%p는 게시 반올림). 6건 ID·시각·손익 전건 대조 완료. |

> 감사가 든 숫자 자체는 **23:03:51 공개본과 소수점까지 일치**한다(409,021 = 1,345,234 − 936,213, 1,607→1,613, +2.207%p, 608초). 다만 그 숫자를 "유실"로 읽은 해석 3건(1·2·3)은 실측과 다르다. **유실은 없다.**

## 1. UP 원천 DB·아카이브 보존 검증

### 1.1 실측 스냅숏 (2026-11-28 00:55:17 KST, 모두 `mode=ro`)

| 대상 | 행수 | 고유종목 | 구간(KST) | 파일 |
|---|---:|---:|---|---|
| 라이브 `upbit_1m.db` | **951,963** | **304** | 2026-11-16 13:15 ~ 2026-11-28 00:49 | 192,479,232 B(183.56 MiB) |
| 아카이브 `upbit_1m_hist_pre20261121_20261127T160659.db` | **1,567,429** | **302** | 2026-11-09 07:02 ~ 2026-11-20 23:59 | 244,412,416 B(233.09 MiB) |
| 16:07 절체 직전 원본 `upbit_1m_precutover_20261127T160659_old.db` | **2,461,676** | **304** | 2026-11-09 07:02 ~ 2026-11-27 16:02 | 425,070,592 B(405.38 MiB) |
| 라이브 ∪ 아카이브 | **2,519,392** | **304** | — | — |

- 라이브∪아카이브 **겹침 0행**, 중복 키 0, `pragma quick_check` 3개 파일 모두 `ok`(2.3 / 4.5 / 2.4초).
- 라이브 304종목 중 아카이브에 없는 2종목은 **11-20 이후 상장된 `KRW-HAEDAL`(첫 봉 11-27 12:25)·`KRW-ON`(11-24 14:05)** 이다. 아카이브 302종목은 11-20까지 존재한 종목 전부다.
- 라이브에 11-21 이전 봉이 **2행** 남아 있는데, 이는 휴면 종목의 "시장별 최신 봉 1개 보존" 규칙에 따른 것이다(설계값, 유실 아님).

### 1.2 16:07 분할 검증 재확인 (분할기 자기 기록 + 현재 재검증)

`research/.p88_track_d/work_prod/state.json`의 `split`·`verify`·`swap`·`inflow_merge`·`post`·`manifest`를 그대로 재확인했다.

| 검사 | 결과 |
|---|---|
| 16:00:33 백업 원본 | 2,461,106행 = 라이브 893,677 + 아카이브 1,567,429, **`sum_equals_src: true`** |
| 키 대조 | `overlap_live_arch 0` · **`missing_from_both 0`** · **`extra_in_parts 0`** |
| 내용 지문 | `content_sha_union = content_sha_src = d094c1dc9fdd6d54…` (일치) |
| 영수증 | 873,018 = 라이브 870,869 + 아카이브 2,149, `receipt_sha_equal: true`. 최초 수신시각 불일치 0 |
| 스키마·정합 | `ddl_live_equal_src: true` · `quick_check live/arch ok` · `fetch_log 304 = 304` |
| 쓰기 시험 | 중복 키 무시·첫 값 보존·정리 복원 모두 통과 |
| **`ALL_PASS`** | **true** (하나라도 실패면 교체 금지로 설계됨) |
| 절체 중 유입 | 백업(16:00:33)~교체(16:07) 사이 도착 **570봉·570영수증**을 새 라이브에 병합(`missing_after_merge 0`) |
| 절체 후 | 라이브 **894,247행**, 아카이브 1,567,429행 → 합 **2,461,676행 = 절체 직전 원본 행수와 정확히 일치** |
| 파일 보존 | `hist_sha256 36cf55a9…`, `old_live_sha256 9cc83196…` — **지금 다시 계산해도 동일**(아카이브 파일이 그대로 보존됨) |

### 1.3 현재 시점 독립 재검증 (감사 주장 "유실" 반박의 핵심)

원본(절체 직전, 2,461,676행)을 기준으로 현재 라이브∪아카이브를 전수 대조했다.

| 검사 | 결과 | 의미 |
|---|---:|---|
| 원본 행 중 라이브∪아카이브에 **없는 행** | **0** | 삭제·유실 0 |
| 원본 행과 값(open/high/low/close/volume/trade_price)이 다른 행 | **0** | 변조·덮어쓰기 0 |
| 원본 영수증 중 라이브∪아카이브에 **없는 영수증** | **0** | 수신 이력 보존 |
| 라이브∪아카이브가 원본보다 많은 행 | **57,716** | 절체 후 신규 수집분과 정확히 일치 |
| 라이브 증가분 | 951,963 − 894,247 = **57,716** | 동일 |
| 영수증 증가분 | 929,155 − 871,439 = **57,716** | 봉 1개당 영수증 1개, 정확히 일치 |

- **00:57:17 재확인**(이어받기 후 독립 재실행, 같은 `mode=ro`): 원본 2,461,676행 중 라이브∪아카이브 미존재 **0행**, 내용 불일치 **0행**, 라이브 952,535(=00:55 대비 +572, 정상 수집분)·아카이브 1,567,429·합집합 2,519,964행. `SUM(fetch_log.candles_saved)` 1,254,153 → 차이 301,618로 **00:55의 301,823보다 감소**(절체 전 잔존 카운터가 정정되는 방향).

→ **"1,567,429봉이 아카이브로 넘어갔다"는 것은 11-09~11-20 구간이 그대로 옮겨진 것이고, 원본 2,461,676행은 한 행도 사라지지 않았다.** 시간차를 둔 두 번의 실측(00:55·00:57)에서 모두 "미존재 0"이다.

### 1.4 409,021 차이의 정체 — `candles_saved`는 "누적 수집량"이 아니다

23:03:51 공개 `data/status.json`의 UP 값:

| 항목 | 값 |
|---|---:|
| `candles_1m` = `COUNT(*)` | 936,213 |
| `candles_1m_saved` = `SUM(fetch_log.candles_saved)` | 1,345,234 |
| `candle_count_delta` | **−409,021** |

원인은 수집기 코드에 있다. `scheduled-actions/📈-업비트-모의투자-분석/check.sh`(약 647~657행)는 시장을 수집할 때마다

```
SELECT COUNT(*), MIN(ts_kst), MAX(ts_kst) FROM candles_1m WHERE market = ?
…
INSERT INTO fetch_log (…, candles_saved, …) … ON CONFLICT(market) DO UPDATE SET
  candles_saved=excluded.candles_saved
```

로 **그 시장의 현재 행 수를 덮어쓴다.** 즉 `candles_saved`는 "받은 봉의 누적 카운터"가 아니라 **"그 시장을 마지막으로 갱신한 시점의 행 수"**다. 11-27 16:07 절체로 라이브에서 1,567,429행이 빠졌지만, 절체 후 그 시장의 `fetch_log` 행이 갱신되지 않은 동안에는 **절체 전(아카이브 포함) 행 수가 그대로 남는다.**

현재 실측 분해(00:55):

| 구분 | 시장 수 | `SUM(candles_saved) − COUNT(*)` |
|---|---:|---:|
| 불일치 시장 전체 | 74 / 304 | **+301,823** |
| 그중 `last_fetched_at`이 11-27 16:07 **이전**(절체 전 값 잔존) | **44** | **+303,780** |
| 나머지(절체 후 갱신, 소폭 음수) | 30 | −1,957 |

대표 예: `KRW-BTC` 카운터 22,001 vs 라이브 9,214(+12,787), `KRW-XRP` 22,000 vs 9,216(+12,784), `KRW-SOL` 25,139 vs 9,129(+16,010). 이 값들은 11-09~11-20 아카이브분을 포함한 **절체 전 행 수**다.

결정적 증거: 23:03 `SUM(candles_saved)` **1,345,234** → 00:55 **1,253,786**으로 **92,112 감소**했고, 같은 기간 `COUNT(*)`는 936,213 → 951,963으로 **15,750 증가**했다. 누적 카운터라면 감소할 수 없다. 카운터가 시장별로 실제 라이브 값으로 **정정**되는 중이라는 뜻이다. (참고로 `SUM(candles_saved)`는 2,461,676+57,716=2,519,392인 전체 보존량보다도 작다 — 애초에 누적 총계가 아니다.)

**같은 종류의 차이는 UP만의 일이 아니다**(감사는 UP만 지적):

| 시장 | 23:03 `COUNT(*)` | 23:03 `SUM(candles_saved)` | 차이 | 비고 |
|---|---:|---:|---:|---|
| UP | 936,213 | 1,345,234 | −409,021 | 11-27 16:07 절체 |
| KR | 1,691,232 | 3,585,670 | **−1,894,438** | 11-25·11-27 절체, 아카이브 파트 3개 보존 |
| US | 2,087,524 | 2,088,675 | −1,151 | 11-24~26 절체 |

### 1.5 1절 결론

- **삭제·유실 0건.** 분할 전 2,461,676행 전부가 라이브∪아카이브에 값까지 동일하게 존재하고, 그 위에 신규 57,716행이 더해졌다.
- 아카이브 1,567,429행은 11-09~11-20 구간 그대로이며, 파일 SHA-256이 절체 시 기록과 일치한다.
- 409,021은 **절체 전 `fetch_log.candles_saved` 잔존값**이 만든 표시 차이다. 다만 공개 문구가 이를 "수집 누적 카운터"로 설명해 "누적과 현재 행 수의 차이=유실"로 오독되기 쉽다(5절 수정안 A·B).

## 2. 연구 모니터 상위 집계 불일치 · 캐시 608초

### 2.1 23:03:51 게시본 실측 대조

| 위치 | 값 |
|---|---|
| `totals.candles_1m_unique_rows` | **"미확인"** |
| `totals.candles_1m_unique_reason` | "UP 원천 DB 의 COUNT(*) 를 수집 회차에서 중단했다(60초 타임아웃 유발)…" |
| `markets.upbit.candles_1m` | **936,213** |
| `markets.upbit.candles_1m_query` | **"COUNT(*)"** |
| `markets.upbit.candles_1m_unique_rows` | **936,213** |
| `candle_count_audit.upbit.bars_actual` | `{bars: 936213, sym_bars: 304, first: 2026-11-16T13:15, last: 23:00, mode: ro, seconds: 1.8}` |

→ 같은 회차 `monitor/latest.json` 안에서 **상위는 "미확인", 상세는 "936,213"** 이다. 상세 값은 실제로 1.8초에 측정에 성공했다. 상위 문구가 틀렸다.
- 문서별 표기 차이: 같은 회차 `data/status.json`은 `totals.candles_1m_unique_rows=null`, `markets.upbit.candles_1m_unique_rows=null`로 **null**을 싣고, `monitor/latest.json`은 **문자열 "미확인"**과 936,213을 싣는다. 같은 원인(2.2의 하드코딩)이 두 문서에 다르게 나타난 것이므로, 대조 시 어느 문서를 보는지 명시해야 한다.

또한 23:03 게시본은 UP·KR·US **세 시장 모두 `candles_1m_query="COUNT(*)"`** 였는데, 상위 설명은 "UP·US는 수집 로그 합계, KR은 원천 고유 행 수"라고 되어 있어 **설명 자체가 그 회차 상태와 불일치**한다(총계 4,714,969 = 936,213 + 1,691,232 + 2,087,524, 세 시장 COUNT의 합).

### 2.2 원인 (코드)

1. **`research/collab_ledger.py` `build_latest()` (268~271행)**: `totals.candles_1m_label`·`candles_1m_unique_rows`·`candles_1m_unique_reason`을 **시장 값과 무관한 고정 문자열**로 넣는다.
   - 시장별 값은 바로 위(139~145행)에서 `m.get("candles_1m_query")`에 따라 정확히 계산해 `markets[k]`에 넣고 있으므로, **상위만 파생하지 않은 것이 원인**이다.
2. **`research/export_dashboard_json.py` `_bars_count()` (128~180행)**: UP `COUNT(*)`는 `Timer(2.5, conn.interrupt)` + `progress_handler`로 **2.5초에서 강제 중단**한다(5분 푸시 25초 예산 보호, 설계). 00:44 게시본에서는 `bars_actual.error="OperationalError: interrupted", seconds 2.57`로 실패해 `unique_rows`가 null → 상세도 "미확인"이 됐다. 즉 **COUNT 성공/실패에 따라 상세는 바뀌는데 상위 문구는 항상 "미확인"**이라, 23:03 같은 성공 회차에만 불일치가 드러난다.
3. 고정 문구의 "60초 타임아웃"은 대시보드 경로(2.5초)와 맞지 않는다. 60초는 수집 회차 예산이고, 여기서 문제된 것은 대시보드 COUNT 예산이다.

### 2.3 캐시 608초는 지연이 아니다

| 시각(KST) | 게시본 `research_cache_age_sec` | 스냅숏 `generated_at` | 판정 |
|---|---:|---|---|
| 22:13:29 | 0에 가까움(직후 재생성) | 22:10 전후 | 정상 |
| **23:03:51(감사)** | **608** | 22:53:43 | TTL 1,200 이내, stale false |
| 23:08:53 | 910 | 22:53:43 | 트리거(900) 직후 회차에서 곧 갱신 |
| **23:14:05** | **20** | **23:13:45** | **재생성 완료** |
| 00:44:37 | 662 | 00:33:35 | 정상 |
| 00:53:51 | 1,216 → 갱신 | **00:53:51** | 900초 트리거로 재생성, 직후 0 |

- `check.sh` ⓪(30~52행): `RESEARCH_TTL=1200`, 갱신 트리거 `1200−300=900`초. 캐시 나이 상한이 1,200초가 되도록 설계돼 있다.
- `research_cache_health`: `consecutive_failures 0`, `last_error null`, `attempt_unfinished false`.
- 즉 608초는 **정상 5분 주기 안의 중간값**이며, 정지·지연이 아니다. 현재도 00:53:51에 자동 갱신되어 나이 0으로 돌아왔다.

## 3. 3시장 "실제 분석 종목 수 미확인" — 필드 부재

### 3.1 공개 장부에 그 필드가 없다

| 문서 | 시장 블록 필드 | 스캔/분석 종목 필드 |
|---|---|---|
| `monitor/latest.json` | `label, db_ok, candles_1m, symbols, universe, last_candle, …` | **없음** (스캔 관련 키 자체가 없음) |
| `data/status.json` | `universe, symbols_with_candles, candles_1m, …` | **없음** (`last_scan` 키도 없음) |

- `monitor/latest.json`의 `symbols`는 "봉을 가진 종목 수"(UP 304 / KR 3,123 / US 2,360 at 23:03), `universe`는 감시 유니버스(304 / 3,218 / 2,396)로, **분석 완료 종목 수가 아니다.**
- 유일하게 스캔 수가 있는 곳은 ① 전략별 `forward_tracks.*.last_scan`(예: UPBIT_GEN3 `universe 304, scanned 302`) ② `research/evaluation_summaries/scan_coverage_latest.json` ③ 04시 보고의 스캔 커버리지 표다.

### 3.2 실제 분석 종목 수(읽기 전용 재계산, 00:54:44 · 컷 23:00)

`python3 research/scan_coverage.py --date 2026-11-27 --cut 23:00 --json --no-write` 결과:

| 시장 | 대상 | 완료(창 내 봉) | 미처리 | 커버리지 | 비고 |
|---|---:|---:|---:|---:|---|
| UP | 304 | **298** | 6 | **98.0%** | 24h 시장, 마지막 봉 00:49 |
| KR | 3,218 | **3,099** | 119 | **96.3%** | 장 마감 후, 404 격리 5 |
| US | 1,400 | **480** | 920 | **34.3%** | 정규장 진행 중(23:00 컷 이후 계속 스캔) |

- 23:03 게시본에 실렸다면 참고했을 `scan_coverage_latest.json`은 `as_of 2026-11-27 11:47:48`로 **11시간 이상 낡은 값**(UP 301/303, KR 2,813/3,216, US 1,397/1,400)이었다.
- 11-27 04:00 보고 표는 UP 301/303, KR 1,431/3,210, US 1,726/2,378(04:00 컷)로, 정의·컷이 서로 다르다.

### 3.3 3절 결론

`"미확인"`은 **null 값이 아니라 필드 부재**다. 공개 시장 블록은 "유니버스·봉 보유 종목"만 싣고 "이번 창에서 분석 완료한 종목"을 싣지 않는다. 분석이 안 된 것이 아니라(UP 98.0%·KR 96.3% 완료), **게시 스키마에 그 칸이 없어서** 소비자(감사·대시보드)가 미확인으로 읽는다.

## 4. UP 추가 6건·+2.207%p 원장 대조

### 4.1 공개 카운터 변화 (정확히 감사 수치와 일치)

| 게시본 | UP_ZVOL_GATE | UPBIT_GEN3 | UP 합계(청산/승/합계%p) |
|---|---|---:|---:|---:|
| 2026-11-27 **22:13:29** (`5283f79e`) | 89 / 35 / −9.152 | 1,518 / 669 / −42.611 | **1,607 / 704 / −51.763** |
| 2026-11-27 **23:03:51** (`e2de45f6`) | 89 / 35 / −9.152 | 1,524 / 672 / −40.404 | **1,613 / 707 / −49.556** |
| 차이 | 0 | +6 / +3 / +2.207 | **+6 / +3 / +2.207** |

- 1,613은 **청산(closed) 합계**다. 같은 게시본의 `forward_split_by_market.upbit=1,707`은 **신호(signals) 합계**(1,617+90)로 분모가 다르다. 혼동하지 않아야 한다.

### 4.2 원장 실측 (`settled_at` 기준, `forward_trades_gen3.json`)

| ID | 종목 | exit_ts | settled_at | 손익(%p) | 승/패 |
|---|---|---|---:|---:|---|
| UPBIT_GEN3-01600 | KRW-WAXP | 22:10 | 22:18:44 | +0.644 | 승 |
| UPBIT_GEN3-01601 | KRW-PROM | 22:15 | 22:23:43 | −0.200 | 패 |
| UPBIT_GEN3-01602 | KRW-MNT | 22:06 | 22:38:40 | −0.003 | 패 |
| UPBIT_GEN3-01603 | KRW-CAP | 22:18 | 22:38:40 | +0.605 | 승 |
| UPBIT_GEN3-01604 | KRW-LSK | 22:28 | 22:38:40 | +1.360 | 승 |
| UPBIT_GEN3-01605 | KRW-BLUR | 22:44 | 22:48:34 | −0.200 | 패 |

- 합계 **+2.206%p**, 3승 3패 → 게시 카운터 차이 **+2.207%p**(각 게시 합계가 소수 3자리로 반올림되어 0.001%p 차이).
- 위 6건의 `settled_at` 창은 `(2026-11-27T22:13:29, 2026-11-27T23:03:51]`이다.
- ZVOL·GEN2는 이 창에 청산 0건(게시값과 동일: ZVOL 89/35, GEN2 0).
- **주의(정직한 한계)**: 6건 중 2건(WAXP 01600·MNT 01602)은 **청산 시각이 22:13:29 이전**이고 정산(`settled_at`)만 창 안이다. 반대로 POD(01606, 청산 22:28·정산 **23:08:33**)는 청산은 창 안이나 정산이 23:03:51 게시 뒤다. 청산 시각(`exit_ts`) 기준으로 다시 자르면 **PROM·CAP·LSK·POD·BLUR 5건·3승·+1.583%p**(WAXP·MNT 제외)가 된다.
  - 감사의 "추가 청산 6건"은 **정산 카운터 기준으로는 정확**하지만, 사건 시각 기준으로는 5건이다. 두 기준을 섞으면 표본이 달라진다.
  - 원장에서 직접 재계산해 확인한 결과: 정산 기준 `[01600, 01601, 01602, 01603, 01604, 01605]` = +2.206%p, 청산 기준 `[01601, 01603, 01604, 01606, 01605]` = +1.583%p. JSON `up_forward_6_trades.exit_time_basis`에 두 목록·행별 손익을 모두 수록했다.

## 5. 운영 코드 수정 제안 (승인 전 적용 금지 — 이번 작업에서 수정 0)

### A. 상위 집계를 시장 값에서 파생 (불일치 제거)

- 파일: `research/collab_ledger.py` `build_latest()` 268~271행
- 현행: `candles_1m_label`·`candles_1m_unique_rows="미확인"`·`candles_1m_unique_reason` 고정 문자열
- 수정안(개념):
  ```python
  uniq = {k: v.get("candles_1m_unique_rows") for k, v in markets.items()}
  measured = {k: v for k, v in uniq.items() if isinstance(v, int)}
  totals_unique = (sum(measured.values()) if len(measured) == len(markets)
                   else (f"부분 미확인({len(measured)}/{len(markets)} 시장)" if measured else "미확인"))
  q = {k: str(v.get("candles_1m_query") or "") for k, v in markets.items()}
  label = ("시장별 라이브 DB 고유 행 수(COUNT(*)) 합계" if all("COUNT(*)" in x for x in q.values())
           else "시장별 정의 혼합 — markets.*.candles_1m_query 참조")
  ```
  실패 시에만 `미확인`을 남기고, 사유에는 "이번 회차 COUNT 미실행/2.5초 초과"를 쓴다.
- 기대 효과: 23:03 같은 회차에 상위도 4,714,969/시장별 COUNT로 일치. 실패 회차에는 "부분 미확인"으로 정직하게 남음.
- 위험: 낮음(읽기·표시 계층만). 기존 키 이름은 유지(호환).

### B. `candles_saved` 문구 정정 (오독 방지)

- 파일: `research/export_dashboard_json.py` 128~131행 docstring, `research/collab_ledger.py` 139~145·268행 label, `research/daily_report_generator.py` 3525~3531행(D2 문단)
- 현행: "수집기가 받았다고 센 누적 카운터" / "수집 로그 합계" → **틀린 설명**(실제는 시장별 마지막 갱신 시점 COUNT이며 절체 전 값이 잔존할 수 있음).
- 수정안: `"시장별 마지막 수집 시점의 그 시장 행 수(COUNT) — 절체·미갱신 시 과거 값이 남을 수 있음. 전체 보존량은 라이브∪아카이브로 따로 센다"` + `candle_count_delta_reason` 필드 신설(예: `"절체 전 카운터 잔존 44개 시장"`).
- 기대 효과: 409,021·1,894,438 같은 차이가 "유실"로 읽히지 않게 됨.
- **추가 근거(04시 보고 문구도 같은 문제)**: `daily_report_generator.py` 3525~3531행 D2 문단은 이미 "`candle_count_delta`는 유실 지표가 아니다"를 설명하지만, ① `candles_saved`를 "수집 누적 카운터"로 표기하고 ② **"UP 게시 `candles_1m` 은 카운터(약 1.4M)여서 라이브 행(약 0.9M)과 정의가 다르고"** 라는 문장을 회차 상태와 무관하게 고정 출력한다. 23:03 회차 UP은 `COUNT(*)`=936,213이므로 이 문장은 그대로 나가면 틀린 서술이 된다. B·E는 대시보드뿐 아니라 04시 보고 생성기까지 함께 고쳐야 한다.

### C. 3시장 분석 종목 수 게시

- 파일: `research/export_dashboard_json.py` `build_status()`(시장 블록), `research/collab_ledger.py` `build_latest()` 전달부
- 수정안: `scan_coverage_latest.json` 1개만 읽어(추가 DB 조회 0) 시장별
  `scan_coverage: {as_of, target, completed, unprocessed, coverage_pct, stale}`를 싣고, `totals.analyzed_symbols` 합계와 `as_of`를 함께 표기. 파일이 없거나 30분 초과면 `stale: true`로 값은 유지.
- 기대 효과: "실제 분석 종목 수 미확인" 해소. 읽기 1회로 푸시 예산 영향 사실상 0.
- 위험: 낮음. 단 `scan_coverage_latest.json` 자체가 11:47 이후 낡아 있으므로 **갱신 주체(예약) 확인이 선행**돼야 한다(현재 13시간 이상 정지).

### D. (근본) `fetch_log` 갱신 누락 경로 점검

- 관찰: `KRW-BTC`는 라이브 봉이 00:49까지 최신인데 `fetch_log.last_fetched_at`은 **11-24 13:43**, `candles_saved` 22,001(라이브 9,214)이다. ETH·XRP·DOGE 등 주요 종목이 같다. 봉은 들어오는데 `fetch_log` 행이 갱신되지 않는 경로(벌크/백필/중복 스킵)가 있는 것으로 보인다.
- 영향: ① 카운터가 영구히 낡아 `SUM(candles_saved)`가 실제와 무관해짐 ② `scan_coverage`의 `last_fetched_at` 기반 신선도 판정이 왜곡됨.
- 수정안: 해당 경로에서도 `fetch_log` upsert(또는 일 1회 재계산), 게시물에 시장별 `counter_as_of` 추가. **원인 경로 확정 전 운영 변경 금지** — 별도 조사 1건 제안.

### E. 사유 문구 정정

- `collab_ledger.py`의 "60초 타임아웃 유발" → "대시보드 COUNT 예산 2.5초 초과(interrupt)"로 정정(실제 코드와 일치).

## 6. 한계·미확인

- 23:03 시점의 DB 파일은 남아 있지 않아 **그 시각의 `fetch_log` 행 상태를 직접 재구성할 수는 없다.** 다만 ① 공개값(1,345,234−936,213=409,021) ② 현재 실측(74개 시장·+301,823, 그중 절체 전 44개 +303,780) ③ 코드(수집 시 COUNT 덮어쓰기) ④ 시계열(카운터 합 감소·COUNT 증가)이 같은 방향으로 일치한다.
- 6건 중 2건은 정산 지연분(exit < 창)이다. "추가 청산"의 기준(정산 vs 사건)에 따라 5건/6건이 된다.
- US 커버리지 34.3%는 정규장 진행 중 스냅숏이며 최종치가 아니다.
- 공개 게시본은 GitHub 커밋을 기준으로 읽었다(로컬 `dashboard-repo`는 11-26 19:06에서 멈춰 있어 사용하지 않음).

## 7. 재현

```bash
# 1) 보존 검증(읽기 전용)
cd "scheduled-actions/📈-업비트-모의투자-분석/state"
python3 - <<'PY'
import sqlite3
c=sqlite3.connect('file:upbit_1m.db?mode=ro',uri=True)
c.execute("ATTACH DATABASE 'file:archive/upbit_1m_hist_pre20261121_20261127T160659.db?mode=ro' AS h")
c.execute("ATTACH DATABASE 'file:archive/upbit_1m_precutover_20261127T160659_old.db?mode=ro' AS s")
print(c.execute("select count(*) from s.candles_1m x where not exists(select 1 from main.candles_1m a where a.market=x.market and a.ts_utc=x.ts_utc) and not exists(select 1 from h.candles_1m b where b.market=x.market and b.ts_utc=x.ts_utc)").fetchone())
PY

# 2) 23:03 공개본 재확인
git -C .tmp_md_latest show e2de45f6:data/status.json | python3 -m json.tool | grep -A3 candle_count_delta

# 3) 캐시 상태
python3 -c "import json;d=json.load(open('scheduled-actions/📊-업비트-전진검증-채점/state/monitor_research_20261120.json'));print(d['generated_at'],d['cache_health'])"

# 4) 스캔 커버리지(쓰기 없음)
cd research && python3 scan_coverage.py --date 2026-11-27 --cut 23:00 --json --no-write --no-queue --quiet
```

## 8. 부수 관찰 (감사 항목 외)

- `fetch_log.last_fetched_at`이 주요 종목(BTC·ETH·XRP)에서 11-24에 멈춰 있으나 실제 봉은 최신이다. 공개 `last_candle`은 정상이라 표면상 문제없어 보이지만, 이 필드를 신선도 근거로 쓰는 곳(스캔 커버리지 일부·감사)에서는 오판 위험이 있다(5-D).
- KR의 `candles_saved` 차이(−1,894,438)가 UP(−409,021)보다 크다. 같은 원인이므로 UP만 고치면 다음 감사에서 KR이 같은 지적으로 돌아온다(B·D 함께 처리 권장).

## 9. 완결성 체크 — 감사 4개 항목 대응표

| # | 감사 항목 | 보고서 | 백데이터 JSON | 판정 | 핵심 수치 |
|---|---|---|---|---|---|
| 1 | UP 936,213 vs 수집 로그 차이 409,021 · 아카이브 합산 무손실 | 1절(1.1~1.5) | `up_db_preservation`, `split_2026_11_27_1607`, `candles_saved_delta` | 유실 0 | 원본 2,461,676 = 라이브 894,247 + 아카이브 1,567,429, 미존재 0·불일치 0, 차이 = `SUM(candles_saved)` 1,345,234 − 936,213 |
| 2 | 상위 "미확인" vs 상세 936,213 · 캐시 608초 | 2절(2.1~2.3) | `monitor_inconsistency` | 불일치 사실 / 캐시 정상 | `collab_ledger.py` 268~271 고정 문자열, 608초 < TTL 1,200(트리거 900, 23:13:45 재생성) |
| 3 | 3시장 실제 분석 종목 수 미확인 | 3절(3.1~3.3) | `analyzed_symbols` | 필드 부재 | UP 298/304(98.0%) · KR 3,099/3,218(96.3%) · US 480/1,400(34.3%, 장중) |
| 4 | UP 추가 6건·3승·+2.207%p 원장 대조 | 4절(4.1~4.2) | `up_forward_6_trades`(+`exit_time_basis`) | 일치 | 1,607→1,613 · 704→707 · −51.763→−49.556, 원장 6건 +2.206%p |

- 이번 이어받기에서 완료한 것: ① JSON `exit_time_basis`의 미완성 편집(`ids`·행별 손익·제외/포함 사유) 완료 ② JSON 문법 검증(`json.load`·`python3 -m json.tool` 통과) ③ 00:57 독립 재검증 결과 추가 ④ 문서별(null vs "미확인") 표기 차이 명시 ⑤ 04시 보고 생성기의 고정 문구 추가 근거.
- 산출물 3종: `research/reports/gpt_97th_0031_audit_check_20261128.md`, `research/evaluation_summaries/gpt_97th_0031_audit_check_20261128.json`, `research/evaluation_summaries/gpt_97th_0031_scan_coverage_recompute_20261128.json`.
