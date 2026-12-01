---
title: "🔧 공개장부·04시 문구 정합 및 scan_coverage 자동갱신 (97차 0031 후속)"
---

# 97차(0031) 감사 후속 — 공개장부 문구 정합 · scan_coverage 자동갱신·게시

- 작성: 2026-11-28 07:33~07:52 KST · 백그라운드 작업 `handoffs/🔧-공개장부-04시-문구-정합-및-scan-coverage-자동갱신`
- 근거: `research/reports/gpt_97th_0031_audit_check_20261128.md`(감사 2·3번), `research/evaluation_summaries/gpt_97th_0031_audit_check_20261128.json`
- 사용자 승인: 2026-11-28 07:32 KST "진행시켜"
- 경계: **실거래(`live_enabled`)·동결 전략 파라미터·기존 원장 데이터 변경 0.** 외부 발송 0. 운영 DB는 `mode=ro`/`query_only`로만 열었다. 바꾼 것은 표시·게시 계층과 5분 무과금 check 1개 단계다.

## 0. 결과 요약

| 항목 | 이전 | 이후 |
|---|---|---|
| `monitor/latest.json` `totals.candles_1m_unique_rows` | **고정 문자열 "미확인"**(상세는 936,213 → 같은 문서 안 모순) | 시장 값에서 **파생**: `부분 미확인(2/3 시장 COUNT(*))`, 세 시장 모두 COUNT(*)면 **합계 숫자** |
| `totals.candles_1m_label` / `unique_reason` | "UP·US는 로그 합계, KR은 고유 행 수 … 60초 타임아웃" (회차 상태와 무관) | 시장별 `candles_1m_query` 에서 파생. 사유는 "이번 회차 COUNT(*) 미측정 시장: upbit — 2.5초 예산 초과" |
| `candles_saved` 설명 | "수집 누적 카운터" | **"그 시장을 마지막으로 갱신한 시점에 덮어쓴 행 수"** + `counter_stale`(절체 전 잔존 시장 수·saved 합) + `candle_count_delta_reason` |
| 3시장 분석 종목 수 | **필드 부재**(감사 3번: null이 아니라 없음) | `markets.{upbit,kr,us}.scan_coverage`(대상·완료·제외·격리·미처리·커버리지·session_state·judged) + `totals.analyzed_symbols` |
| `research/evaluation_summaries/scan_coverage_latest.json` | 2026-11-27 11:47 이후 **13시간 정지** | 5분 경로가 **15분 TTL로 state 사본 자동 갱신** + 공개 저장소 `research/scan_coverage_latest.json` 게시 |
| 04시 보고 D2 문단 | "UP 게시 `candles_1m` 은 카운터(**약 1.4M**)여서 라이브 행(**약 0.9M**)과 정의가 다르고" 고정 출력 | 회차 실측값 + 절체 전 잔존 시장 수 실측으로 대체(고정 숫자 없음) |

## 1. 감사 2번 — 상위 집계 고정 문자열 (원인·수리)

**원인**: `research/collab_ledger.py` `build_latest()` 가 `totals.candles_1m_label`·`candles_1m_unique_rows="미확인"`·`candles_1m_unique_reason` 을 **시장 값과 무관한 고정 문자열**로 넣었다. 시장별 값은 그 위에서 `candles_1m_query` 에 따라 정확히 계산되고 있었으므로, 상위만 파생하지 않은 것이 원인이었다.

**수리**
- `_candles_totals(markets)` 신설 — 시장별 `candles_1m_query`/`candles_1m_unique_rows` 에서만 파생한다.
  - 세 시장 모두 `COUNT(*)` → `candles_1m_unique_rows` = **합계 숫자**
  - 일부만 측정 → `부분 미확인(n/3 시장 COUNT(*))`
  - 전부 미측정 → `미확인` (0·추정으로 채우지 않는다)
- 사유 문구의 "60초 타임아웃" → **"대시보드 COUNT 예산 2.5초 초과(interrupt) 또는 미실행"**(E). `_bars_count()` 실제 코드와 일치.
- `candles_1m_query_by_market`·`candles_1m_exact_rows`·`candles_1m_method_note`·`candles_1m_source_facts` 추가 — research/mr_db_facts 가 실제로 잰 행 수와 **측정 방법**(`count_exact` COUNT(*) / `rowid_max` 참고값 / `collector_stats_sum_saved`)과 `verified_at`·`equals_count_star`·`invalidated` 를 시장별로 싣는다(감사 지적 "COUNT(*)/MAX(rowid) 검증 상태" 반영). research 문서의 `candle_count`·`candle_count_provenance` 를 `SPLIT_KEYS` 에 추가해 그대로 통과시킨다.

**검증(단위)**: 3×COUNT → `600` · 3×SUM → `미확인` · 혼합 → `부분 미확인(2/3 시장 COUNT(*))` · 3×count_exact → `candles_1m_exact_rows=600`.

## 2. `candles_saved` 문구 정정 (B) — 대시보드·04시 보고 동시

`candles_saved` 는 누적 카운터가 아니다. 수집기(`📈 check.sh`)가 시장을 수집할 때마다 `SELECT COUNT(*) … WHERE market=?` 로 **그 시장의 현재 행 수를 덮어쓴다**. 절체·미갱신 시장은 절체 전(아카이브 포함) 행 수가 남는다.

- `research/export_dashboard_json.py`
  - `_bars_count()` docstring 정정, `CANDLES_SAVED_NOTE` 상수 신설.
  - `split_cutover()`(시장별 마지막 절체 시각 — `state/archive/*_history_manifest.json`) + `counter_stale()`(절체 이전 마지막 갱신 시장 수·saved 합, 30분 캐시) + `_counter_fields()`.
  - 시장 블록 신설 필드: `candles_1m_definition`, `candles_1m_saved_note`, `counter_as_of`, `counter_stale`, `candle_count_delta_reason`.
  - `totals.candles_1m_definition`·`candles_1m_query_by_market` 추가(SUM/COUNT 혼합을 합계에서도 밝힌다).
- `research/daily_report_generator.py`
  - `counter_stale_rows()` 신설, `bar_scope_block()` 이 시장별 `counter_stale` 을 싣는다(백데이터 JSON 포함).
  - D2 문단 재작성: "약 1.4M/약 0.9M" 고정 문장 삭제 → 이번 회차 실측(라이브 COUNT − saved) + **절체 전 잔존 실측**(시장 수·saved 합·절체 시각) + "게시본 정의는 회차마다 다르다(2.5초 초과 시 SUM 폴백)" 문장.
  - 코드 주석에 있던 부호 오류(`candle_count_delta = saved − COUNT`)도 `COUNT − saved` 로 정정.

**실측(2026-11-28 07:44 생성분)**
```
KR 1,691,232 − 3,585,670 = −1,894,438 · UP 976,950 − 1,237,325 = −260,375 · US 2,471,241 − 2,471,241 = +0
절체 전 잔존: UP 40/304개 시장(saved 506,299봉, 절체 11-27 16:07)
              KR 3,001/3,218개 시장(saved 3,463,353봉, 절체 11-27 15:42)
              US 742/2,449개 시장(saved 232,085봉, 절체 11-26 10:41)
```

## 3. 감사 3번 — 3시장 분석 종목 수 자동 갱신·게시 (C)

### 3.1 왜 13시간 멈췄나
`research/evaluation_summaries/scan_coverage_latest.json` 의 작성자는 **전체 실행**뿐이다(`scan_coverage.py` 기본 실행). 유일한 정기 호출자인 `📉-스캔-커버리지-감시`(월~금 16:20)의 check 는 `--no-write` 이고, **정상이면 실행이 열리지 않으므로** 정상인 날에는 아무도 쓰지 않는다. 게다가 예약 check 샌드박스는 `research/` 쓰기가 막혀 있다(실측). 그래서 11-27 11:47(수동 실행) 이후 13시간 이상 정지했다.

### 3.2 연결 방식 (예산 보호)
1. `research/scan_coverage.py` 에 `--light`·`--out PATH` 추가.
   - `--light`: KR 상세(`on_time`·`fresh`·`attribution`)만 생략. **실측 9.8초 → 1.8초**(경량 빌드 0.8~1.8초).
   - `--out`: 결과 JSON 을 그 경로에만 쓰고 `research/*`·대기열·knowledge.db 기록은 전부 생략(샌드박스 제약).
   - 부수 수리: 정본 JSON 에 `written`·`detection`·`producer.elapsed_s` 가 **null 로 남던 저장 순서**를 바로잡았다(세 키를 채운 뒤 저장).
2. `📊-업비트-전진검증-채점/check.sh` ⓪-2 신설 — `scan_coverage.py --light --out state/scan_coverage_latest.json`, **TTL 900초**, `timeout 12`, 경과 30초 가드. 하트비트에 `scan=Ns/ttl900s`, 1시간(4 TTL) 초과면 `exit 2`.
3. ③-1 신설 — 방금 갱신한 회차에만 `research/push_scan_coverage_api.py`(신규, fail-soft)로 **공개 저장소 `research/scan_coverage_latest.json`** 게시(내용 같으면 커밋 안 함).
4. `research/export_dashboard_json.py` `scan_coverage_block()` — `DASH_STATE_DIR` 사본과 research 정본 중 `as_of` 가 새로운 것을 읽어(파일 1회, 추가 DB 조회 0) `data/status.json`·`monitor/latest.json` 의 `markets.*.scan_coverage`·`totals.analyzed_symbols` 에 싣는다. `stale`(1시간 초과) 표시, 시장별 `judged=false`(휴장·개장 전)와 사유 문구 포함.
5. `candidate_zero_suffix()` — 휴장일·개장 전에는 "스캔 미완료"로 적지 않고 "(휴장일 — 마지막 거래일 기준, 미처리 판정 면제)"로 적는다(주말 0/3,218 오독 방지).

### 3.3 게시 결과(실측, 07:51 최종)
```
research/scan_coverage_latest.json   1d2418d  scan_coverage: 2026-11-28T07:49:26 KST
                                                (as_of 07:49:26, producer.mode=light, elapsed 0.85s)
data/status.json                     886934d  Auto snapshot 2026-11-28 07:51 KST   (gen 07:51:19)
monitor/latest.json                  1362337  monitor: latest 2026-11-28 07:51 KST (gen 07:51:24)
```
중간 커밋(검증 회차): `794f75c`(07:46 첫 게시) · `2f97b29`(07:48 TTL 강제) · `1d2418d`(07:49) · `a2e7d31`/`30628b9`(07:49 문서)

## 4. 검증

| 검증 | 결과 |
|---|---|
| `py_compile` 4개 스크립트 + `sh -n check.sh` | 통과 |
| `scheduled-action check scheduled-actions/📊-업비트-전진검증-채점` (반복 4회) | **모두 `quiet`**, 소요 **14~17초**(5분 회차 60초 상한, 대시보드 몫 25초 이내) |
| 하트비트 | `quiet db=replica cache=Ns/ttl1200s p91=Ns/ttl600s scan=Ns/ttl900s` — 신규 `scan=` 표기 확인 |
| scan TTL 만료 강제 후 1회차 | `scan_coverage.py --light` 0.85초 + 게시 1회 = 회차 17초, `scan_cov_pushed` 기록 |
| `export_dashboard_json.build_status()` (샌드박스 밖) | 57초 — 콜드 캐시(KR `COUNT(*)` 20~50초). 5분 경로는 30분 캐시로 이 비용을 내지 않는다(회차 14~17초 실측) |
| `daily_report_generator.py --cutoff "2026-11-28 04:00" --out-*` | 정상 생성(exit 0), D2 3문단 실측값·잔존 실측 출력 확인, 백데이터 `bar_scope.markets.*.counter_stale` 확인 |
| 게시본 대조 | `totals.candles_1m_unique_rows="부분 미확인(2/3 시장 COUNT(*))"` ↔ 상세 `upbit SUM / kr COUNT 1,691,232 / us COUNT 2,471,241` **모순 없음** |
| `scan_coverage_latest.json` 게시 | as_of 07:49:26, `producer.mode="light"`, `elapsed_s 0.85`, 재실행 시 `scan_cov_unchanged`(중복 커밋 없음) |
| 원본 보존 | 정본 덮어쓰기 전 `research/evaluation_summaries/archive/scan_coverage_latest_20261127T1147.json` 로 백업 |

## 5. 바꾼 파일

| 파일 | 내용 |
|---|---|
| `research/collab_ledger.py` | `_candles_totals()` 신설·고정 문자열 제거, `SPLIT_KEYS` 에 candle_count·provenance 추가, 시장별 `scan_coverage` 전달 |
| `research/export_dashboard_json.py` | `_bars_count` docstring, `split_cutover`/`counter_stale`/`_counter_fields`, `scan_coverage_block`, 시장·합계 신규 필드 |
| `research/daily_report_generator.py` | `counter_stale_rows`, `bar_scope_block` 잔존 실측, D2 3문단 동적화, 주석 부호 정정 |
| `research/scan_coverage.py` | `--light`/`--out`, `producer` 블록, 정본 저장 순서, `candidate_suffix` 휴장 처리 |
| `research/push_scan_coverage_api.py` | **신규** — state 사본 → 공개 저장소 `research/scan_coverage_latest.json`(fail-soft, 중복 커밋 방지) |
| `scheduled-actions/📊-업비트-전진검증-채점/check.sh` | ⓪-2(scan TTL 갱신)·③-1(게시)·하트비트·오류 승격 |
| `scheduled-actions/📊-업비트-전진검증-채점/action.md` | ⓪-2·게시물 표기 규칙 추가 |
| `scheduled-actions/📉-스캔-커버리지-감시/action.md` | 정본/사본 작성자·소비자 관계 명시 |
| 데이터 | `research/evaluation_summaries/scan_coverage_latest.json`(정본 갱신), `archive/scan_coverage_latest_20261127T1147.json`(백업), `kr_scan_recovery_latest.json`·`scan_coverage_alerts.json`(전체 실행 부산물) |

## 6. 남은 한계·주의

1. **research 정본(`research/evaluation_summaries/scan_coverage_latest.json`)은 아직 전체 실행만 쓴다.** 예약 check 는 `research/` 에 쓸 수 없어서 정본은 📉 액션 실행·04시 보고 앞단계·수동 실행 몫으로 남는다. 대신 5분 경로가 state 사본을 15분마다 갱신하고 공개 저장소에 게시하므로, **소비자(대시보드·감사)가 보는 값은 항상 15분 이내**다. 정본 자체도 2026-11-28 07:49 로 갱신해 두었다.
2. **주말·휴장일에는 KR 완료가 0/3,218 로 게시된다** — `session_state="holiday"`, `judged=false`, 사유 문구로 스캔 실패가 아님을 밝힌다. 마지막 거래일 값으로 대체하지는 않았다(정의가 달라지므로).
3. UP `COUNT(*)` 는 2.5초 예산에서 자주 interrupt 된다(07:40·07:49 회차 `delta=None`). 그래서 `candle_count_delta_reason` 이 "COUNT 미측정"을 명시하고, 행 수는 `candles_1m_source_facts` 의 검증값(04:00 `--verify-counts`)을 함께 싣는다. UP COUNT 성공률 자체를 올리는 것은 이번 범위 밖(별도 과제).
4. `mr_db_facts_verify.json` 의 검증값은 DB 가 다시 분할되면 무효가 된다(11-28 04:00 UP은 2,531,661 이었고 07:35 현재 976,950 — 그 사이 재분할). 게시는 research 모듈의 무효화 로직을 그대로 통과시킨 값만 쓰므로, 무효 상태면 `invalidated=true` 로 실린다.
5. `📉-스캔-커버리지-감시` 의 check 는 종전대로 `--no-write` 전체 계산(최대 55초)이다. 이번 작업으로 그 액션의 check 는 바꾸지 않았고, 변경 후 실행해 `quiet`·4초(휴장일)를 확인했다.

## 6-1. 부수 발견 — 04:00 `--verify-counts` 가 낡은 복제본을 "라이브"로 기록함 (고치지 않음, 보고만)

- `state/mr_db_facts_verify.json` 의 `upbit`: `rowid=2,531,661 = count_exact=2,531,661, equal=true, read_mode="replica_ro"`, `db_identity` 는 **라이브 파일의 inode(6861258979361759350)·크기(195MB)**.
- 같은 시각 실측: 라이브 `upbit_1m.db` 는 **977,245행**(rowid=count, 197.6MB), 복제본 `upbit_1m.replica.db` 는 **2,544,674행**(379.8MB).
- 즉 `verify_counts()` 는 신원(inode·크기)을 **원본 경로**에서 재고 DB 는 `safe_ro.open_ro` 가 고른 **복제본**을 열어, 복제본의 행 수를 라이브 값처럼 남겼다. 신원이 그대로라 `_rowid_count` 의 자동 무효화(행 감소·크기 감소)도 걸리지 않는다.
- 영향: UP 은 현재 수집기 통계(SUM)를 먼저 쓰므로 게시물에 2.53M 이 실리지 않았고, 위 2절의 `candles_1m_source_facts` 에도 UP 은 `collector_stats_sum_saved` 로 나갔다. 다만 수집기 통계가 30분 넘게 낡은 회차에는 이 값이 `count_exact`로 게시될 수 있다.
- **고치지 않은 이유**: 이번 승인 범위(표시·문구·scan_coverage 연결) 밖이고, 04:00 검증 경로를 바꾸면 다음 감사의 기준값이 달라진다. 별도 과제로 남긴다(수리안: `verify_counts` 가 연 실제 파일 경로의 신원을 기록하고, 원본과 다르면 `read_target:"replica"` 로 명시 + 복제본 신선도 확인).

## 7. 재현

```bash
cd <WORKSPACE>
python3 -m py_compile research/scan_coverage.py research/export_dashboard_json.py \
    research/collab_ledger.py research/daily_report_generator.py research/push_scan_coverage_api.py
sh -n "scheduled-actions/📊-업비트-전진검증-채점/check.sh"
scheduled-action check "scheduled-actions/📊-업비트-전진검증-채점"      # quiet(1), 14~17초

python3 research/scan_coverage.py --light --out /tmp/sc.json            # 0.8~1.8초
python3 research/push_scan_coverage_api.py --state-dir "scheduled-actions/📊-업비트-전진검증-채점/state"
python3 research/daily_report_generator.py --cutoff "2026-11-28 04:00" \
    --out-md /tmp/dr.md --out-json /tmp/dr.json
```
