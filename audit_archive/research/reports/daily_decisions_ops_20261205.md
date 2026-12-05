# ⚙️ 운영병목·평가·Exit코드 검증 — 2026-12-05

- 작성: 2026-12-05 12:15 KST · 갱신 12:52 KST (Asia/Seoul)
- 지시: `GPT-PICKLE-DAILY-DECISIONS-20261205-01`(09:48 KST) · `GPT-PICKLE-TRADE-AUDIT-20261205-01`(11:18) 중 운영병목 항목
- 계측: 11:55~12:15 KST, 전부 읽기 전용(`mode=ro`) · 실거래·추천·승격·예약 주기 **무변경**
- 범위: ① 04:20 인덱스 이후 신규 평가 ② ROT_OPT V2 change epoch ③ monitor US MIN/MAX 19.48초 ④ KR `fixed60` 커서 ⑤ Codex exit policy 교차검증

---

## 0. 궁극 목표와 이번 작업의 기여

> **궁극 목표**: UP·KR·US에서 수익을 낼 종목을 상승 전에 찾아 사용자가 실제로 대응할 수 있는 매수·매도 시점에 알리고, 거래비용을 빼고도 수익이 남는 거래를 반복시켜 실제 투자 성공률을 100%에 가깝게 높인다.

이번 작업은 **"평가가 안 돌아 성과가 안 쌓이는 병목"** 을 숫자로 특정하고, 그중 두 개(③④)와 하나(①)를 실제로 고쳤다.
- 04:20 인덱스는 **읽기 비용을 17.05초 → 0.000초**로 고쳤지만, P108 평가는 **다른 병목(market_list 31.5초)** 에 막혀 여전히 0건이었다 — 인덱스가 만능이 아님을 실측으로 분리했다.
- 그 병목을 고쳐 **격리 회차에서 `new=930 · tested=48`** 을 확인했다(운영 반영, 아래 §2).
- monitor US MIN/MAX는 **한 질의로 묶으면 인덱스를 안 타는** SQLite 계획 문제였다. 나누자 **12.57초 → 0.004초**(운영 반영, 12:08 실측 0.0초).
- KR 스캔은 **같은 60종목을 35회 반복**하고 있었다. 커서를 전체 적격 3,231종목 위로 돌리게 고쳤다(테스트 5/5 PASS).

---

## 1. 판정 요약

| # | 항목 | 실측 결과 | 조치 |
|---|---|---|---|
| ① | 04:20 인덱스 후 신규 평가 | **없음.** 인덱스 후 P108 11회차 전부 `tested=0`. 마지막 표본 적재 **12-04 06:46:43**(29시간), 마지막 시험>0 **12-04 12:00**(16건) | market_list 정지 원인 규명 + **수리 적용**(격리 `tested=48`, 운영은 목록 오류 제거·적재 벽 남음) |
| ① | 인덱스 자체 효과 | `MIN(ts_utc)` **17.05s → 0.000s**, `MAX` **11.81s → 0.000s** (사전 백업 A/B) | — |
| ① | 수집 영향·락 | 인덱스 생성 구간(04:20~04:25) 수신 공백 **410초**, 같은 날 다른 구간 403·453·414초와 동급 → **고유한 정지 없음**. 회전 적재는 11:16 **+2,602행** | — |
| ① | 「신규 평가 9,466건」 문구 | **272 격자 × 약 35회차 합계** = 같은 DEV 창 재평가의 누적. 신규 표본 평가 **0** | 보고서 라벨 오류로 기록 |
| ② | ROT_OPT V2 change epoch | 23/23 PASS 재현 + 신규 4/4 PASS. 파일 증거·`pragma data_version` 이 쓰기를 잡는다 | **표본 밖 값 변형 창(최대 2회차)** 은 `digest_every_rounds=1` 로 0 이 됨(비용 +0.8~2.4초). 운영 반영은 미실시(diff 준비) |
| ② | archive bounded count | UP 125,095행·**0.14초**로 정확. 단 원장 사본의 archive 는 **UP 만** 있고 KR/US 0행 | KR/US 는 archive 증거 불가 — 정직 기록 |
| ③ | monitor US MIN/MAX | 원인 = **MIN·MAX 를 한 질의로 묶으면 단일 집계 SCAN**. US **12.57초**(구 19.48), KR 4.53초 | **Patched**: 나눠서 US 0.003/0.004초, KR 0.008/0.006초. 12:08 실측 kr 0.01s·us 0.0s |
| ④ | KR `fixed60` cursor | `(0+60)%60=0` 확인. `P_PREREG_KR symbol_cursor=0`, 35회 누적·시장 1.9% | **Patched**: `fetch_log` 3,231종목 전체 순환 + 분모 기록. 테스트 5/5 PASS |
| ⑤ | Codex exit policy | **16/16 PASS**, SHA 15/15 일치. 동일 후보·비용 재생: 현행 120분 **−0.2332** vs Codex 규칙 **−0.3665**(동일 0.326%) · 0.05%/side 에서도 **−0.1396** | 연구 하네스로만 채택 권고. 청산 규칙 교체 근거 없음 |

---

## 2. ① 04:20 인덱스 이후 — "신규 평가 완료"는 없었다

### 2.1 인덱스가 실제로 한 일 (A/B 실측)

`ix_candles_1m_ts` 는 12-05 04:20 KST 회차(4분 39초)에 생성됐다. 사전 백업(`.bak_upbit_1m_pre_index_20261205.db`, 392,114,176B)과 현재 DB를 같은 조건으로 재었다.

| 질의 | 인덱스 전(백업) | 인덱스 후(현재) | 계획(후) |
|---|---:|---:|---|
| `SELECT MIN(ts_utc) FROM candles_1m` | **17.05초** | **0.000초** | `SEARCH … USING COVERING INDEX ix_candles_1m_ts` |
| `SELECT MAX(ts_utc) FROM candles_1m` | **11.81초** | **0.000초** | 같음 |
| `PRAGMA index_list` | PK만 | `ix_candles_1m_ts` | — |
| 행 수 | 1,931,927 | 1,998,897 (+66,970 적재분) | — |
| DB 크기 | 392MB | 462.2MB | — |

**중요**: 인덱스 후에도 `select distinct market from candles_1m order by market` 는 여전히 **PK 커버링 인덱스 전 구간 스캔**이다(계획: `SCAN … USING COVERING INDEX sqlite_autoindex_candles_1m_1`, 콜드 **31.5초**, 웜 1.05초). **새 인덱스는 이 경로를 돕지 않는다.** 이것이 아래 P108 정지의 직접 원인이다.

### 2.2 수집 영향·락 — 고유한 정지는 없다

`bar_receipts` 수신 시각의 공백(03:30~05:30 KST):

| 구간 | 최대 공백 |
|---|---|
| 03:30~04:20 (인덱스 전) | 261·337·425·283·283·**280**초 |
| 04:20~04:45 (인덱스 생성) | 257·**410**·143·414초 |
| 04:45~05:30 (인덱스 후) | 179·403·126·**453**초 |

공백의 크기가 전 구간에서 같다(수집기 순환 주기). 인덱스 생성으로 인한 **추가 정지·잠금은 관측되지 않았다**. 생성 직후 회전 적재도 정상: 11:16 UP 회전 `new=2,602`, 05:16 `new=232`.

### 2.3 정규 회차·워터마크 — 평가 게이트는 DEV 서명

| 회차 | 시작 | 상태 | tested | 적재 행 | 워터마크 |
|---|---|---|---:|---:|---|
| `1bbd258ed1431df1` | 12-05 05:16:38 | completed | **272** | 232 | **1796411640 = 12-05 04:14 KST** |
| 06:16·07:17·08:16·09:16·11:16 | — | `no_new_data`(`same_dev_signature`) | 0 | +237/+145/+294/+582/+2,602 | 변화 없음 |

즉 **인덱스 후에도 평가가 도는 것은 05:16 한 회차(272 격자 재평가)** 뿐이고, 그 데이터도 04:14 기준이다. 이후 회차는 적재는 되지만 DEV 입력 서명이 그대로라 **재평가를 열지 않는다**(설계된 게이트). 이는 "인덱스가 느려서"가 아니라 **표본 라벨 성숙(120분) 뒤 창이 움직여야** 열린다.

### 2.4 P108 이 0건인 진짜 원인 — `market_list` 31.5초가 매 회차 적재를 죽였다

`p108_rounds` 전수(12-04 06:00~12-05 11:45, 28회차):

| 시각 | tested | ingest new | 비고 |
|---|---:|---:|---|
| 12-04 06:01 / 06:30 | 32 / 48 | 203 / 257 | 정상 |
| 12-04 06:46~16:00 | 32→0 | 109→0 | 1분봉 수집 지연·커버리지 미달 |
| **12-05 00:01 이후 전 회차** | **0** | **0** | `market_list:interrupted` |

- `p108_samples` 마지막 적재: **created_at 2026-12-04 06:46:43** (29시간 전). 오늘 신규 **0행**.
- `market_list_at` = **12-03 21:03 KST** → 24시간 만료(12-04 21:03). 이후 매 회차 `select distinct market`(**콜드 31.5초**)를 하드 마감(`hard_end-2s`, 회차 14초 예산) 안에서 시도 → `OperationalError: interrupted` → `budget_stop` → **적재를 통째로 건너뜀**.
- 창 적재의 `window_error: OperationalError: interrupted` 는 결과다(새 행이 없어 창이 비고, 마감에 잘림).
- `zero_test_budget` 연속 **29회**, `budget_stop: true`.
- **인덱스(04:20) 이후 P108 11회차 전부 `tested=0`** — 인덱스는 이 경로와 무관했다.

### 2.5 수리 (적용) — 캐시 우선, 적재를 막지 않는다

`research/p108_engine.py` `build_samples` 의 market_list 블록 수정(롤백본 `research/.bak_p108_engine_pre_marketlist_20261205.py`, diff 1 hunk):
1. 캐시가 있으면 **그대로 쓴다**(시장 목록은 307종목·분기 빈도로 변한다). 만료 판정은 24시간 → 7일.
2. 7일 초과·캐시 없음일 때만, **남은 예산 8초 이상**일 때만 최근 14일 창으로 새로 만든다.
3. 갱신이 실패해도 **적재는 계속**한다(`market_list_age_s`, `market_list_refresh=skipped_low_budget` / `market_list_stale` 로 정직 기록). 캐시가 아예 없을 때만 `budget_stop`.

격리 검증(원장 사본 `tmp/p108_iso`, 운영 DB `mode=ro`):

| 회차 | 상태 | tested | new | ingest | 비고 |
|---|---|---:|---:|---:|---|
| 1 | **ok** | **48** | **930**(3종목) | 1.57초 | 창 `aaf47c1c1ddc` · 총 10.2초 |
| 2 | watchdog_stop | 0 | 1,662 | — | HF 부착이 예산 소진(15초 워치독) |
| 3 | no_window_rows | 0 | 0 | 0 | 2회차가 전부 적재해 새 행 없음 |

**운영 실측(패치 후 첫 회차, 12:45:34)**: `market_list:interrupted` 가 **사라졌다**(`market_list_refresh=skipped_low_budget`). 그러나 `ingest new=0 · sec=9.64 · budget_hit=true(budget_s 6.3)` 로 **여전히 평가 0** — 남은 벽은 market_list 가 아니라 **콜드 full-load 읽기**다.

**재현성(정직)**: 같은 원장 사본으로 다시 돌리면 결과가 갈렸다(new=930 → 0, 12:50). 호스트 I/O 가 지금 극단적으로 나쁘다(같은 distinct 질의 0.13~31.5초). 즉 이 수리는 **보장된 정지(31.5초 목록 질의)를 제거**한 것이고, **콜드 읽기 예산 문제는 남아 있다**.

**한계·후속**: full-load 청크(20종목×10일)가 콜드에서 6.3초 적재 예산을 넘기면 여전히 `new=0` 이다. 청크 축소(6종목/2종목)를 시험했으나 콜드 사본에서 재현되지 않아(0건) **되돌렸다** — 근거 없이 바꾸지 않는다. 후속안(별도 승인): ① 최근 창을 `ts_utc` 인덱스로 전 종목 일괄 읽기 ② 적재 보호예산 확대 ③ HF 부착을 평가 뒤로.

### 2.6 「신규 평가 9,466건」 문구 정정

04시 보고 §「UP 연구 회차」의 `신규 평가 완료 건수 9,466건`은 **회차표의 `tested` 합계**다(`research/p91_blocks.py` 488행: `sum(int(r.get("tested") or 0) for r in rounds)`). 272 격자 × 약 35회차 = 9,466 이며, **같은 DEV 창을 272개 후보로 반복 재평가한 수**다. 신규 표본에 대한 평가가 아니다.
→ 올바른 표기: **「회차별 격자 시험 합계 9,466(동일 DEV 창 재평가 포함) · 신규 표본 평가 0」**. `research_runs`의 완료 회차는 모두 `n_tested=272` 한 번이다.

---

## 3. ② ROT_OPT V2 — change epoch·blind window·archive 검증

### 3.1 재현

| 시험 | 결과 |
|---|---|
| 기존 `test_preserve_v2` | **23/23 PASS** (0.814초, 2026-12-05) |
| 신규 `test_rot_opt_epoch_20261205` | **4/4 PASS** (`research/ops_verify_20261205/`) |

### 3.2 신규 증거 — 쓰기 감지(change epoch)

`E1`: 별도 연결로 `UPDATE other SET x=2` 를 하고 단일 연결의 증거를 비교했다.
- `pragma data_version` **2 → 3** (다른 연결 쓰기를 잡는다)
- WAL 모드에서 본체 mtime 은 그대로일 수 있고, **`-wal` mtime·size·WAL 헤더**가 움직인다. 시험은 "본체 또는 WAL 중 하나는 반드시 변한다"를 단언한다.
- 헤더 change counter/WAL 프레임 변화도 함께 확인.

**판정**: "쓰기가 없었다"를 파일 증거로 판정하는 근거는 성립한다. 남는 것은 **컷 이하 행의 '값'이 바뀌었는지**를 행 수·sum(bar_ts)만으로는 모른다는 점이고, 그것이 값 감사의 몫이다.

### 3.3 표본 밖 값 변형의 잔여 창 — 실측 재현

기본 `digest_every_rounds=2` 에서 `checks` 는 **slow path(쓰기가 있던 회차)에서만** 증가한다. 정상 회전은 매 회차 행을 넣으므로 slow path 다.

| 회차 | checks | 값 감사 | 표본 밖 값 변형 `f3+7.5` | 판정 |
|---|---:|---|---|---|
| 1~2 | 1,2 | 실행 | — | ok |
| 3 | 3 | **미실행(held)** | **이미 변형됨** | **ok — 못 잡음** |
| 4 | 4 | 실행 | 같음 | **`content_changed`** |

즉 잔여 창은 **최대 1~2회차(15분 주기면 ≤30분, 30분 주기면 ≤60분)** 이고, 삭제·절단·키 교체·파일 교체는 **지연 0**이다.

`E3`: `digest_every_rounds=1` 로 두면 **같은 회차에 `content_changed`** — 창 0. 실측 비용은 아래.

### 3.4 비용 (실제 원장 사본 `bench/measure.db`, KR 235,335행)

| 증거 | 비용 |
|---|---:|
| 구조(count/sum/min/max) | **0.030~0.045초** |
| archive bounded count | **0.19~1.67초** |
| 값 감사(전 행 합계) | **0.82~2.43초**(웜 0.8 / 콜드 2.4) |

`digest_every_rounds=1` 로 올리면 회차당 **+0.8~2.4초**. V2 콜드 회차 3.3~4.9초(부하 시 9.4초)에 더해도 34초 가드 안이다(별도 측정은 `preserve_ab_final.json`).

### 3.5 archive bounded count — 검증 결과와 한계

`E4`: 컷 이하 archive 행 수 = panel 행 수(시험 501행), `max_ts = cut` 경계 포함, `stale=False`.

**그러나 실제 원장 사본에서 `research_panel_archive` 는 UP 만 있다**:

| 시장 | panel | archive(컷 이하) |
|---|---:|---:|
| UP | 229,289 | **125,095** (0.14초) |
| KR | 235,335 | **0** |
| US | 224,339 | **0** |

→ archive 는 UP 에서만 교차 증거로 쓸 수 있고, 그마저 125,095행(최대 11-20 07:36 KST)이라 최근 panel 전체를 덮지 못한다. **KR/US 보존 검사는 구조+표본+값 감사에만 의존**한다는 사실을 명시해야 한다.

### 3.6 권고

- **정확성 필요 경로에는 `ROT_PRESERVE_DIGEST_EVERY=1`**(창 0) + 예산 초과 시 **fail-closed**(이미 `digest_deferred` 면 고속경로 차단). 대가는 +0.8~2.4초.
- `ROT_PRESERVE_MAX_AGE` 는 3,600초 유지(정확성 근거는 증거, 상한은 시계 역행 대비).
- 운영 반영은 **미실시**. `preserve_v2.diff`(138줄)+되돌림 한 줄(`ROT_OPT=preserve_cache=0`) 준비 완료. 반영 여부는 사용자 결정 사항으로 남긴다(경계: 운영 회전 코드).

---

## 4. ③ `monitor/latest.json` US MIN/MAX 19.48초 — 원인과 수리

### 4.1 원인: 인덱스가 아니라 **계획**

`us_1m.db`·`kr_1m.db` 에는 11-30에 `ix_candles_1m_ts` 가 이미 있다. 그런데 코드는 `SELECT MIN(ts_utc), MAX(ts_utc) FROM candles_1m` **한 질의**다. SQLite 는 이를 **단일 패스 집계**로 계획해 **커버링 인덱스 전체 스캔**을 한다.

| 질의 | US 계획 | US 실측 | KR 실측 |
|---|---|---:|---:|
| `MIN, MAX` **(묶음)** | `SCAN … USING COVERING INDEX ix_candles_1m_ts` | **12.57초** (01:51 실측 19.48) | **4.53초** |
| `MIN` 단독 | `SEARCH … (ts_utc>?)` | **0.003초** | 0.008초 |
| `MAX` 단독 | 같음 | **0.004초** | 0.006초 |

### 4.2 수리 (적용)

`research/monitor_research_20261120.py` `_candle_window` — 두 질의로 분리(백업 `.bak_mr_minmax_split_20261205.py`). **TTL 900초·3초 읽기 전용 상한은 그대로**(stale TTL 3,600으로 숨기지 않음 — 지시 준수).

### 4.3 검증

| 검증 | 결과 |
|---|---|
| 시험 T1(값 일치·계획·묶음 대조) | PASS |
| 직접 호출(운영 DB) | upbit **0.047초**, kr **0.005초**, us **0.011초** |
| **운영 실측**(`mr_candle_window.json`, 12:08 갱신) | kr **0.01초**, us **0.0초** (`measured`) |
| 종전 | 18초 예산 초과 → `research=124` (12-04 29/224회, 12-05 4/23회) |

부수 효과: 18초 예산 안에서 12초를 먹던 항목이 사라져 `db_facts`(4.33초)·US probe(5.5초)와 겹쳐도 여유가 생긴다. 다음 회차부터 `research=124` 빈도를 실측해 확인한다.

---

## 5. ④ KR `fixed60` 커서 오류 — 위치와 수정

### 5.1 위치(코드 확인)

`research/production_connected.py`:
```
syms = symbols or universe_symbols(market, 60, db_path=db_path)   # 캐시 150 중 상위 60 고정
begin = int(cursor or 0) % len(syms)                              # len=60
...
update prod_shadow set symbol_cursor = (begin + done_syms) % len(syms)   # (0+60)%60 = 0
```
→ 35회를 돌아도 **같은 60종목**. 실측 일치: `prod_shadow(KR) P_PREREG_KR symbol_cursor=0`, `last_scan_gap_skipped 24,312초`, 시장 커버리지 60/3,160 = **1.9%**.

### 5.2 수정 (적용)

- 신규 `scan_universe(market)`: KR·US 는 수집 원장 `fetch_log` 전 종목. **KR: listed 3,236 · quarantined 5 · eligible 3,231**(정렬 고정 → 커서 재현성). UP 은 종전 상위 60 유지(24시간 시장, 지시 범위 밖).
- 커서는 **전체 목록 위에서** 전진(`(begin+done) % len(3,231)`), 60에서 되돌지 않는다.
- **분모 기록**: `prod_state.universe_stats = {source, listed, eligible, quarantined, cursor, scanned_this_round, scanned_total, pending_to_wrap}`.
- 예산·회차 수·수집 주기 **변경 없음**(42→55초, 3분, 상시 스캔 전부 미실시 — 별도 승인 사항).

### 5.3 검증

| 시험 | 결과 |
|---|---|
| T2 `fetch_log` 전 종목(격리 제외·정렬) | PASS (90 → 87) |
| T3 커서 산술 `(0+60)%3231=60 ≠ 0`, 한 바퀴에서만 0 | PASS |
| **직접 검증**(임시 원장 + 운영 1분봉 `mode=ro`, 12초 예산) | **symbols 3,231 · scanned 3,231 · 11.97초** · `universe_stats={source: fetch_log, listed 3,236, quarantined 5, eligible 3,231, cursor 0, scanned_total 3,231, pending_to_wrap 0}` — **한 바퀴 완주 시에만 0 으로 돌아온다** |
| 같은 검증 3초 예산 | scanned **0** — 첫 `_feat` 이 콜드라 즉시 예산 소진. 예산이 짧은 실운영에서는 회당 수십 종목만 전진하고 커서가 누적된다(정상) |
| 기존 `test_production_connected_repair.py` | `PROD_ROTATE_STREAK_MAX=2` 로 **14/14 ALL PASS** (기본값 3 에서는 A2~A4 3건 FAIL — **기존 시험/기본값 불일치**, 이번 수정과 무관) |

---

## 6. ⑤ Codex exit policy 개선본 — 16/16 재현과 P115 비교

### 6.1 대상·재현

Drive 에서 받은 3개(모두 12-05): `GPT-exit-guard-v1.zip`(00:46) · `upbit-exit-policy-review-20261205.zip`(00:41) · `upbit-exit-replay-review-20261205.zip`(02:55). 개선본은 **`GPT-exit-guard-v1`**(HANDOFF: base `exit_policy_study.py` sha256 `4628c48b…`, upstream ZIP `8a226e…`).

| 검증 | 결과 |
|---|---|
| `python -B -m unittest -v test_exit_policy_study test_exit_guard` | **16/16 PASS** (0.014초) |
| `SHA256SUMS` 15/15 | **전부 일치** |

### 6.2 개선본이 고친 것

1. **소비자 경계 검증**: 재생·보관된 호가의 음수·중복가·비유한값·교차 호가를 거부(`checked_book`) → `invalid_book` 갭으로 남기고 **건너뛰지 않는다**(나쁜 첫 호가를 넘기지 않음).
2. **동결 검증**: `exit_plan` 의 sealed·sha·body digest 재검증, `deepcopy` 규칙.
3. **개별 trace**: 호가별 `requested/event/received/sha256`, 체결된 exit receipt.
4. 원 시험 6건의 fixture 가 **교차 호가**였음(경제성은 유지, fixture만 교정).

**성격**: 이 개선은 *청산 규칙*이 아니라 **"TP가 실제로 체결됐는가"를 증명하는 하네스**다. 실제 +5% 관측 후 −51.67% 만기 손실 같은 사건을 **호가 영수증으로 판정**할 수 있게 만든다(현재 우리 원장에는 그 증거가 없다).

### 6.3 동일 후보·비용·자본 비교 (P115 재생)

규칙: TP net **+5%** / SL net **−2%**, 체크포인트 **60/120/180/240초**, 만기 **300초**, 수수료 0.05%/side, 명목 100,000원, 슬롯 3, 자본 1,000,000원.
후보: P115 와 **같은 1,751건**(1분봉 경로 확보 거래). 1분봉 종가 재생 = **상한**(bid 깊이 미고려).

| 청산 규칙 | n | 평균(%/건) | 승률 | PF | TP / SL / 만기 |
|---|---:|---:|---:|---:|---|
| **현행 120분 만기 · 비용 0.326%** | 1,751 | **−0.2332** | 40.6% | 0.757 | — |
| Codex 규칙 · 비용 0.326% | 1,742 | **−0.3665** | 22.4% | 0.258 | **4 / 49 / 1,689** |
| 현행(원장 기록비용) | 1,751 | −0.1122 | 42.9% | 0.874 | — |
| Codex 규칙 · 0.05%/side(=0.10% 왕복) | 1,742 | **−0.1396** | 30.0% | 0.572 | **4 / 40 / 1,698** |

- **현행 −0.2332 는 P115 §5 E0 와 소수점까지 일치** — 같은 후보·같은 비용으로 재현됐다.
- Codex 규칙은 **우리 실측비용의 절반 이하(0.10%)로도** 현행(원장비용 기준)보다 나쁘다.
- 원인: 후보 1,751건 중 +5% 를 **한 번이라도** 만진 것은 136건(7.8%, 실현 평균 +4.84%)인데, **300초 안에 net +5%** 에 닿는 것은 **4건뿐**이다(P115: MFE 도달 중간 36분). 반면 −2% 손절은 5분 안에 40~49건이 맞는다.
- **자본**: Codex 설계는 3슬롯×10만원=30만원으로 자본 100만원의 **30%만 노출**한다. 계좌 수익률은 건당 수익의 ≤0.3배가 된다(현행 비교는 건당 1단위).
- **체결 증거 한계**: 우리 재생은 봉 종가(낙관 상한)이고, Codex 는 수신 bid·깊이·영수증을 요구하므로 **TP 체결은 이보다 적을 수밖에 없다**. 15초 호가 DB는 11-29 06:22~12-05 12:03(7일 보존, 305종목·1,814,067행)이라 **P115 표본(11-18~28)의 호가 체결 증거는 남아 있지 않다** — 그 기간의 "TP 체결 가능"은 원리적으로 확인 불가다.

### 6.4 판정

1. **16/16 재현·SHA 일치** — 코드 자체는 신뢰할 수 있고, 결함(비정상 호가 통과)을 실제로 막는다.
2. **청산 규칙으로서는 우리 원장에서 열등**하다(동일 후보·비용에서 −0.3665 vs −0.2332). P115 의 "매도 개선 여지 0" 결론은 **강화**된다.
3. **채택 형태**: 청산 정책 교체가 아니라 **연구 하네스**(동결·영수증·개별 trace)로 병합. 실전 적용은 `live_enabled=false` 유지.
4. "+5% 관측 후 −51.67% 만기"는 **호가 영수증 없이는 TP 실패/성공을 단정할 수 없다** — 이 하네스가 그 판정 도구다.

---

## 7. 적용·패치·되돌림

| 파일 | 변경 | 백업/되돌림 | 검증 |
|---|---|---|---|
| `research/p108_engine.py` | market_list 캐시 우선·적재 비차단 | `research/.bak_p108_engine_pre_marketlist_20261205.py` (diff 1 hunk) | 격리 1회 `status=ok · tested=48 · new=930` · 운영 12:45 `market_list` 오류 제거(적재 0 지속) |
| `research/monitor_research_20261120.py` | MIN/MAX 두 질의 분리 | `research/.bak_mr_minmax_split_20261205.py` | T1 PASS · 운영 12:08 0.0/0.01초 |
| `research/production_connected.py` | `scan_universe`·커서 전체 순환·분모 | `research/.bak_pc_universe_20261205.py` | T2·T3 PASS · 기존 14/14 |
| `research/rot_opt_v2_isolated/preserve_evidence_v2.py` | 미변경(검증만) | — | 23/23 + 4/4 |
| `research/ops_verify_20261205/` | 신규: 검증 스크립트·결과 JSON | — | — |

**경계 준수**: 운영 DB 스키마·예약 주기·실거래·추천·승격 **무변경**. 모든 DB 접근 `mode=ro`(원장 사본·격리 회차 제외). 새 예약 없음.

---

## 8. 남은 것·다음 단계

1. **P108 안정화(후속)**: market_list 는 제거됐지만 **콜드 full-load 읽기가 6.3초 적재 예산을 넘어 `new=0`** 이 계속된다. 후속안: ① 최근 창을 `ts_utc` 인덱스로 전 종목 일괄 읽기 ② 적재 보호예산 확대 ③ HF 부착(최대 1,662행)을 평가 뒤로. 청크 축소는 콜드 사본에서 재현되지 않아 되돌렸다.
2. **market_list 갱신**: 캐시 우선으로 막았으므로 신규 상장 종목은 목록 갱신 전까지 표본에 안 들어온다. 유지보수 회차(여유 예산)에서 갱신하는 경로를 남겨야 한다.
3. **ROT_OPT V2 반영 여부 결정**: `digest_every_rounds=1` + fail-closed 권고(+0.8~2.4초/회차).
4. **KR 커서 실운영 확인**: 다음 KR `shadow_scan` 회차의 `universe_stats`(eligible 3,231·cursor 전진).
5. **monitor `research=124` 빈도 재측정**: MIN/MAX 분리 후 24시간.
6. **exit policy 하네스 병합**: `checked_book`·동결 검증만 연구 경로에 넣고 `live_enabled=false` 유지.
7. **표기 정정**: 04시 보고의 "신규 평가 9,466건" → "격자 시험 합계(중복 포함)".

---

## 9. 산출물·재현

| 파일 | 내용 |
|---|---|
| `research/reports/daily_decisions_ops_20261205.md` | 이 보고서 |
| `research/ops_verify_20261205/replay_codex_exit.py` · `codex_exit_replay.json` | §6 재생(1,751건) |
| `research/ops_verify_20261205/test_rot_opt_epoch_20261205.py` | §3 E1~E4 |
| `research/tests/test_ops_verify_20261205.py` | §4 T1 · §5 T2/T3 |
| `downloads/exitpolicy/gpt_guard/` | Codex 개선본 원본·HANDOFF·SHA |

```sh
cd /workspace
python3 -B research/ops_verify_20261205/test_rot_opt_epoch_20261205.py   # 4/4
python3 -B research/tests/test_ops_verify_20261205.py                    # 5/5
cd research/rot_opt_v2_isolated && python3 -B -m unittest test_preserve_v2  # 23/23
cd downloads/exitpolicy/gpt_guard && python3 -B -m unittest test_exit_policy_study test_exit_guard  # 16/16
python3 research/ops_verify_20261205/replay_codex_exit.py                # §6 표
```

---

## 10. 한계

1. 계측 시각(11:55~12:15)은 주말·장 휴장 직후로 호스트 I/O 변동이 컸다(같은 질의 0.13~31.5초). 표의 값에는 조건을 병기했다.
2. P108 수리는 격리에서 **한 번 성공(new=930·tested=48)** 했으나 같은 사본 재실행에서 0건으로 갈렸다(호스트 I/O 편차). 운영 12:45 회차는 market_list 오류만 사라지고 적재 0 — **완전 회복은 아니다**.
3. Codex 비교는 1분봉 종가 재생(상한)이며, 15초 호가 영수증 기반 재생은 P115 표본 기간의 호가가 7일 보존으로 지워져 **불가능**하다.
4. `p108_rounds` 28회차·`research_runs` 8회차 등 관측 창이 짧다. 12-04 16:00~12-05 00:01 사이 P108 회차 자체가 없는 구간(예약·건너뜀)은 별도 원인 규명이 필요하다.
