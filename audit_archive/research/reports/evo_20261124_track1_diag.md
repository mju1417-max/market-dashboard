---
title: "🛠️ 자가진화 트랙1 — P0·P1 결함진단·원장개발 6건 (2026-11-24)"
kind: report
---

# 🛠️ 자가진화 트랙1 보고서 — P0·P1 결함진단·원장개발 6건

- 작성: 2026-11-24 04:26~05:05 KST / 실측 스냅샷 **04:24~04:45 KST**
- 근거: 오늘 04시 일일 종합 보고서(`research/reports/daily_review_20261124.md`) §12 후속 후보 **#1·#2·#10·#11·#12·#15** (6건, 축소 없음)
- 격리 작업 폴더: `research/.evo_20261124_track1/`
- 경계 준수: 운영 코드 **변경 0건**(패치 초안만), 예약(`scheduled-actions/*`) **변경 0건**, 텔레그램 **발송 0건**,
  실거래 0건. 원천 DB는 전부 `mode=ro` + `PRAGMA query_only=ON`. 운영 파일은 읽기만 했다.
- 검증: `research/test_results/verify_evo_20261124_track1.json` (**본 보고서 형식·시험·수치 대조**)

---

## 0. 결론 6줄

| # | 항목 | 결론(한 줄) | 8단계 최종 판정 |
|---|---|---|---|
| 1 | US 수집 공백 복구·커버리지 감시 | **복구는 되고 있으나 구조적으로 늦고, 04:5x부터는 영구 소실이 시작된다.** 4시간 창 절단이 원인(제공자에는 데이터가 있다). 경량 감시기 초안 13/13 PASS. | `CODE_CHANGED`(격리) → `EXECUTION_VERIFIED` |
| 2 | UP 원장 stats ↔ 레코드 불일치 | **회계 오류가 아니라 "집계 범위" 차이다.** `CLOSED_KEEP=600` 절단으로 사라진 확정 21건(−21.15%p)이 stats에만 남아 있다. 항등식 7개로 완전히 닫혔다. | `CODE_CHANGED`(격리) → `EXECUTION_VERIFIED` |
| 10 | 자가발전 budget_stop 4회 연속 | **회차 고정비용(≈20초)이 엔진 예산(16초)을 넘고, 272 격자 평가는 21~26초가 필요** — 구조적으로 평가 단계에 도달할 수 없다. 11-23 02:08 이후 **70회차 연속 평가 0건**. | `CODE_CHANGED`(격리) → `EXECUTION_VERIFIED` |
| 11 | P1/P2 causality 거부 45건 | **45/45 정상 차단**(미래정보 누설 0). 원인은 수집기 봉 도착 지연(257~325초) > 판단 지연(98.1초). 다만 그 결과 전진 표본이 "최근 수집된 소수 종목"으로 편향된다. | `EXECUTION_VERIFIED` → `HISTORICAL_EVALUATED` |
| 12 | 4등급·12항목 추천 원장 신설 | **신설·단위검증 22/22 PASS.** 실제 P78 원장 476건을 이관해 ⑮(예측 vs 실제·오차·송신)를 처음으로 산출했다. | `CODE_CHANGED` → `EXECUTION_VERIFIED` |
| 15 | 텔레그램 message_id 원장화 | **API 응답의 `message_id`·서버 접수 여부를 append-only 원장에 남기는 패치 초안 17/17 PASS**(실발송 0). | `CODE_CHANGED`(격리) → `EXECUTION_VERIFIED` |

**사용자 관점 한 줄**: 이번 6건 중 **돈을 벌어다 주는 항목은 아직 없다.** 2·10번은 "보고 숫자가 왜 어긋났고 왜 30시간 동안 연구가 멈췄는지"를 확정했고, 1번은 아직 진행 중인 데이터 손실의 **시작 시각**을 특정했으며, 12·15번은 "무엇을 추천했고 실제로 어떻게 됐는지"를 처음으로 한 장부에서 볼 수 있게 만드는 토대다. 운영 적용은 승인 후에 한다.

---

## 1. #1 — US 수집 공백(296종목·3시간) 복구 검증 + 커버리지 회귀 감시

### 1-1. 실측: 사고는 "봉이 없다"가 아니라 "회전이 늦게 닿으면 영구 소실"이다

| 시각(KST) | 구간(00:57~04:00) 봉이 복구된 종목 | 00:57~04:00 봉 수 | 비고 |
|---|---:|---:|---|
| 04:17 (일일보고) | 183 | — | 보고서 §7 결함 2 |
| 04:24 | 271 | 41,808 | 첫 5회차 |
| 04:40 | **378** | **57,952** | 10회차, 증가율 122→116→84→59/10분 (감속) |

- 복구 방식은 정상 동작한다: 각 종목을 다시 조회할 때 `p1 = max(last_ts−120, now−4h)` 창으로 **밀린 구간을 한 번에 채운다**. 271종목은 구간 봉을 빠짐없이(AAOI 233/233, AAPL 323/323, 구간 내부 구멍 0) 회복했다.
- 그런데 **회전 처리량이 병목**이다. `queue_stats` 실측 = 회차당 `hot 91 · res 51 · rot 34` — 회전 몫이 **34종목/회차**뿐이라 풀 1,500종목 한 바퀴에 **약 44회차(3.7시간)** 걸린다. 04:00 재개 기준 완전 복구 예상 시각은 **≈07:45 KST**.
- 그래서 `lag_other_median_s = 17,991초(5시간)`, p90 = 23,097초. **회전 꼬리 종목은 이번 세션 내내 3시간 구멍을 안고 있다.**

### 1-2. 치명적 부분 — 4시간 창 절단이 "영구 소실"을 만든다

`check.sh:553`의 `p1 = max(last_ts−120, now−4h)`는, 종목이 4시간 넘게 밀렸으면 **4시간보다 앞선 봉을 요청하지 않는다.**
사고 종목의 마지막 봉은 00:52~00:56이므로 **04:52~04:56 이후에 조회되는 종목은 구간 앞부분이 잘려 나간다.**

실측 투영(풀 1,400종목, 세션 봉 보유 672, 구간 복구 329, **미복구 277**):

| 조회 시각 가정 | 영구 손실 종목 | 손실 봉(합) |
|---|---:|---:|
| 지금(04:4x) | 0 | 0 |
| 05:00 | 277 | 1,385 |
| 05:30 | 277 | 9,695 |
| 06:00(정규장 종료) | 277 | **18,005** |

구간 전체 상한이 51,245봉이므로 **정규장 종료까지 최대 35%가 영구 결손**된다.
(일일보고의 "296종목·약 4.4만봉" 추정은 상한값이고, 세션 봉을 가진 종목으로 좁히면 277종목·최대 5.1만봉이 정확한 상한이다.)

**데이터는 제공자에 남아 있다** — 같은 종목(ACGL, 현재 구간 봉 0개)에 00:55~04:40 창을 직접 요청한 결과 **225봉(구간 180봉 포함)이 0.09초에** 돌아왔다. 즉 손실 원인은 Yahoo가 아니라 **수집기의 창 절단 + 회전 지연**이다.

### 1-3. 산출물

1. **`us_coverage_guard.py`** — 경량 회귀 감시(원천 `mode=ro`, 30초 이내, 텔레그램·AI 0).
   - 지표: `coverage(now/prev/ratio)` · **`fresh_coverage`**(봉 마감 후 ≤300초에 도착한 봉만 셈 — 백필에 속지 않는 지표) · `zero_run_min` · `stale_p50` · `receipt_p90` · `heartbeat_gap`.
   - 판정: ALERT(ratio<0.60 · fresh_ratio<0.60 · zero_run≥10분 · heartbeat>900초 · cov<10) / WARN / OK. `--strict`면 ALERT=exit 2.
   - 시험 **13/13 PASS**(정상·진행 중 정지·최근 30분 정지·부분복구·하트비트 공백·빈 DB·**회복된 과거 정지는 오탐 없음**).
   - 실DB 스냅샷(04:24): `verdict=WARN`, ratio 0.913, **fresh_coverage 35.8/분**, stale_p50 **18,624초(5.2시간)**, receipt_p90 1,703초, heartbeat_gap 305초.
2. **`us_incremental_window.patch`**(47줄) — `window_start(last_ts, now)`로 분리해 **4시간 넘게 밀린 종목은 last_ts부터** 요청(6일 상한). `check.sh` 안 파이썬 블록 문법 검사 + `window_start` 단위시험 **6/6 PASS**(평소/경계 4h/4h+1s/5h/3일/10일 상한).

### 1-4. 8단계 판정

| CODE_CHANGED | EXECUTION_VERIFIED | HISTORICAL_EVALUATED | SHADOW_REGISTERED | FORWARD_RUNNING | FORWARD_EVALUATED | IMPROVEMENT_VALIDATED | REJECTED |
|:--:|:--:|:--:|:--:|:--:|:--:|:--:|:--:|
| ✅(격리 초안) | ✅(13/13·6/6·실DB) | ✅(복구 추이·영구손실 투영) | ❌ | ❌ | ❌ | ❌ | — |

---

## 2. #2 — UP 원장 `stats` vs 레코드 불일치(−19건/+14.975%p) 규명·단일화

### 2-1. 원인: 회계 오류가 아니라 **범위 차이**(lifetime stats vs 마지막 600건 창)

`forward_tracker.py:107` `CLOSED_KEEP = 600` — `state["closed"]`는 **마지막 600건만** 보관하고, `stats`는 **개장 이래 누적**이다. 두 값을 같은 이름(`closed`)으로 보고하니 매번 어긋난다.

04:35 실측으로 항등식을 세우면(운영 파일 읽기 전용):

| 구분 | 값 |
|---|---:|
| 보존된 closed 레코드 | 600 (= 확정 569 + `no_fill` 31) |
| 보존된 확정 합계 | +105.982%p (270승 299패) |
| `stats.n_closed`(lifetime) | 590 |
| `stats.sum_pnl_pct` | +84.8322%p (277승 313패) |
| **버려진 확정(역산)** | **21건 · −21.1498%p (7승 14패, 건당 −1.007%p)** |
| 발급 id | 1~651, 보존 id 22~634, **id 1~21이 결번** |

7개 항등식 전부 성립(`stats.n_closed = 569+21`, `stats.sum = 105.982−21.1498`, 승/패 277=270+7·313=299+14, `exit_reasons` 합 590 = n_closed, 결번 21 = 버려진 확정 21, 보존 범위 내 미설명 결번 0 = 620·622~633은 전부 open/pending에 존재) → **`SCOPE_MISMATCH`로 확정**.

**보고에 미치는 실제 영향(중요)**: 04시 보고의 "확정 571건 +0.1341%p"는 **창 안 레코드만** 센 값이다. 같은 원장의 lifetime 값은 **590건 +0.1440%p**, 창 안만 보면 **569건 +0.1863%p** — 즉 "건당 성과"가 약 29% 부풀려져 보인다(초기 손실 21건이 창 밖으로 밀려났기 때문). 건수는 반대로 과소 계상된다.

### 2-2. 단일화 초안

- **`ft_patched.py`**(`forward_tracker.py` 패치 사본) — 절단 지점을 `truncate_closed()` **한 곳**으로 모으고:
  ① 절단 직전 버려지는 확정/no_fill 건수·합계를 `stats.settled_dropped_n`·`settled_dropped_sum_pnl_pct`에 누적,
  ② 버려진 레코드를 **append-only** `forward_trades_closed_archive.jsonl`에 기록(사라지지 않게),
  ③ `summarize()`가 `closed_scope=lifetime`·`records_kept`·`records_settled`·`settled_dropped_*`를 함께 노출,
  ④ `--reconcile` CLI로 항등식 5개를 검사(불일치 return 3).
- 시험 **16/16 PASS**: 700건→600건 절단 시 회계·아카이브 100줄·재절단 시 중복 기록 없음·**구(舊) 코드 모양(회계 없이 자르기)은 불일치로 검출**.
- 실원장 대조: 패치 코드로 현재 원장을 검사하면 `n_closed`·`sum` 2개 항목이 불일치로 잡히고, **1회성 이관 시드(21건·−21.1498%p)**를 넣으면 5/5 통과 — 그대로 마이그레이션 절차로 쓸 수 있다.
- **단일화 정의(레코드 기준)**: 패치 후 `stats`는 **창 레코드 + append-only 아카이브 레코드**로부터 계산·검증된다(`stats.n_closed = 창 확정 + 아카이브 확정`). 즉 진실의 원천이 stats(누적 카운터)가 아니라 **레코드**로 옮겨가고, stats는 그 파생값이 된다.
- `up_ledger_reconcile.py` → `up_ledger_reconcile.json`(위 표·검사·판정 전체).

### 2-3. 8단계 판정

| CODE_CHANGED | EXECUTION_VERIFIED | HISTORICAL_EVALUATED | SHADOW_REGISTERED | FORWARD_RUNNING | FORWARD_EVALUATED | IMPROVEMENT_VALIDATED | REJECTED |
|:--:|:--:|:--:|:--:|:--:|:--:|:--:|:--:|
| ✅(격리 초안) | ✅(16/16·실원장 5/5) | ✅(04:35 스냅샷 항등식) | ❌ | ❌ | ❌ | ❌ | — |

---

## 3. #10 — 자가발전 `budget_stop` 4회 연속(tested=0) 원인 진단·재개

### 3-1. 정체의 크기

- 하트비트 262줄: `no_new_data 124 · budget_stop 81 · completed 20 · ingest_partial 15 · error 9` (04:39 회차가 추가되어 검증 시점에는 82).
- **마지막 `completed`(272 평가) = 2026-11-23 02:08:33**. 그 뒤 **70회차** = `no_new_data 37 · budget_stop 30 · ingest_partial 3` → **평가 0건**.
- 마지막 6회차는 `budget_stop`이며 그중 3회차는 `engine=null`(감시자 timeout_guard, 요약 자체가 없음).

### 3-2. 원인 3개(모두 격리 재현으로 실측)

원장 사본(`state/knowledge.db` 200MB)으로 `auto_researcher.run_one()`을 직접 돌려 잰 값:

| # | 원인 | 실측 |
|---|---|---|
| ① | **회차 고정비용이 예산을 먹는다** | 워터마크 `min/max`가 `CAST(strftime(...))`로 200만행 전수 변환 = **6.31초**(콜드 18.2초), DEV 22개 합계 지문 `dev_content_hash` = **8.07초**, `maybe_roll_split` 4.53초, 적재 4.49초 → **고정비 ≈ 20.6초 > 엔진 예산 16초** |
| ② | **272 격자 평가 자체가 21~26초** | 예산 34초에서 `completed 272/272` = 총 28.11초(적재 5.46 + 평가 22.65). 예산 38초에서 30.57초. **16초 회차에는 원리적으로 들어갈 수 없다** |
| ③ | **cut된 평가는 처음부터 다시 한다** | `search()`는 격자 루프 안에서는 `candidate_trials`로 재개되지만, **루프 진입 전**(`load_panel`·기준선·조건마스크)에 예산이 바닥나면 0행만 남고 다음 회차도 같은 지점에서 다시 죽는다 → 70회차 리브락 |

부수 관찰: 같은 코드가 회차에 따라 `sec_ingest` 3.28초 ↔ 18.37초로 흔들린다(I/O 바운드 2 vCPU). 그래서 예산 여유 6초는 사실상 여유가 아니다.

### 3-3. 재개 초안 2개(격리 검증)

1. **`ar_watermarks_devhash.patch`**(87줄, `auto_researcher.py`) — ①워터마크를 TEXT 사전순 min/max로(캐스트 제거, 6.31→1.34초: 실제로 **no_new_data 회차 20.61→15.57초**로 줄었다), ②DEV 해시 **layer-0**(행수·최대 bar_ts) 단락으로 8초 지문 생략. 예산 34초 회차 27.86초(18.38초 평가).
2. **`ar_eval_round.patch`**(58줄, `check.sh`) — **직전 회차가 `budget_stop`(평가 미완)이면 이번 회차를 "평가 우선 회차"로** 돌린다: 앞단 운영 연결은 6초/4로 축소하고 회전에 `--budget 34 --total-budget 46`, 셸 `timeout 50`. 판별 로직 단위시험 **5/5 PASS**(예산중단→평가회차, 완료→일반, no_new_data→일반, 미완료 단계→평가회차, 상태없음→일반).
   - 근거: **34초만 주면 272/272가 28.1초에 끝난다**(실측). 현재는 `MAX_BUDGET_SEC=38`이 `timeout 26`보다 커서 셸이 먼저 죽는 **가드 불일치**도 함께 고친다.

### 3-4. 8단계 판정

| CODE_CHANGED | EXECUTION_VERIFIED | HISTORICAL_EVALUATED | SHADOW_REGISTERED | FORWARD_RUNNING | FORWARD_EVALUATED | IMPROVEMENT_VALIDATED | REJECTED |
|:--:|:--:|:--:|:--:|:--:|:--:|:--:|:--:|
| ✅(격리 초안 2개) | ✅(재현 4회·단위 5/5) | ✅(262회차 상태 집계) | ❌ | ❌ | ❌ | ❌ | — |

---

## 4. #11 — P1/P2 `causality` 거부 45건 원인 규명

### 4-1. 45건은 전부 같은 사유·같은 구조

- `rejections` 45행 **전부** `stage=causality`, `reason=causality_violation:first_received_or_feature_after_decision`, `data_provenance=prospective_shadow`.
- 전략 분포: `P2_natural_rule_chase_demote` 34 · `P1_rule_struct` 11. 발생 회차 11개(11-23 19:05~23:15).
- 45건 모두 `would_have_emitted=true`(게이트가 막지 않았으면 발송됐을 신호), 22건은 `gate_frozen=true`.

### 4-2. 판단시각은 고정 98.1초, 봉은 257~325초에 도착한다

- 러너는 `decision_at = 회차마감 + 98.1초`(54차 동결 fast lag)로 판단 시각을 **고정**한다(`choose_round`).
- 45건의 판단 입력봉(회차마감−60초 봉)을 수집기 원장에서 직접 조회: **봉 마감 → 최초 수신 257 / 298(중앙) / 325초**, 판단시각 대비 **+99 ~ +167초 늦음**.
- **회차별로 "그 봉을 판단시각까지 받은 종목 수"를 세면 11회차 전부 0/95·0/92·0/83 … 0/254 = 0%**(예외 없음). 즉 차단은 우연이 아니라 그 봉의 도착 자체가 늦은 것이다.
- 정상 통과한 6건은 반대로 **판단 23초 전**에 봉이 도착해 있었다(`first_received 19:21:15` vs `decision 19:21:38`).

### 4-3. 정상/결함 분해

| 구분 | 판정 | 근거 |
|---|---|---|
| 미래정보 누설 | **없음(정상)** | 45/45 차단, 통과 6건은 모두 판단 전 도착. 원장은 append-only 트리거로 사후 변조 불가 |
| 차단 로직 | **정상 작동** | 사용된 봉의 수신시각 > 판단시각이면 신호 대신 `rejections`에 근거를 남김(설계대로) |
| **구조적 결함(P1)** | **있음** | 판단 지연 98.1초 < 비핫 종목 봉 도착 지연(중앙 298초). 결과: **검증 가능한 신호가 "최근 98초 안에 수집된 소수 종목"으로 편향**되고, 51회 검사 중 45회가 사문화. P1/P2 전진 성과(6건 +1.568%p 등)는 이 편향된 부분집합의 성적이다 |
| 관측 결함(P2) | 경미 | `causality()`가 계산한 `bar_receipt_lag_s`·`receipts_missing`·`window_bars`가 `rejections.detail_json`에 저장되지 않아(현재 `None`), 사후 원인분석 때 매번 수집기 원장을 다시 조회해야 했다 |

**권고**: (a) 판단 지연을 수집기 실측 분포에 맞춰 재동결(예: p50 300초)하거나, (b) "지연 98초 판단 = 핫/연구 종목 전용, 나머지는 지연 판단"으로 **두 계층**을 분리해 각각 따로 집계. 어느 쪽이든 **성과 해석에 편향 라벨**을 붙이는 것이 먼저다.

### 4-4. 8단계 판정

| CODE_CHANGED | EXECUTION_VERIFIED | HISTORICAL_EVALUATED | SHADOW_REGISTERED | FORWARD_RUNNING | FORWARD_EVALUATED | IMPROVEMENT_VALIDATED | REJECTED |
|:--:|:--:|:--:|:--:|:--:|:--:|:--:|:--:|
| ❌(진단·권고만) | ✅(45/45 원장 대조) | ✅(11회차 0% 실측) | — | — | — | — | — |

---

## 5. #12 — 4등급·12항목 추천 원장 신설(⑮ 미측정 해소)

### 5-1. 만든 것 — `rec_ledger.py`(격리, SQLite)

| 테이블 | 역할 |
|---|---|
| `recommendation` | 추천 1건(등급·근거·전략·시장·종목·신호/판단 시각·출처) |
| `rec_item` | **12항목**(번호 고정): 종목코드·시장·전략버전·신호봉시각·추천시각·진입기준가·**상승예측확률**·예상왕복비용·목표상승률·손절최대손실·유효시간·**등급** |
| `delivery_attempt` | 송신 시도(성공/실패·`message_id`·HTTP·오류) — #15와 같은 키 구조 |
| `outcome` | 추천 이후 실제 결과(MFE/MAE·비용차감 실현손익·승/패·목표/손절 도달) + **`prob_error = 예측확률 − 실제승패`** |
| `tier_event` | 등급 전이(append-only) |
| `v_rec_vs_result` | **⑮ 본문 뷰** — 등급 × 예측 × 실제 × 오차 × 송신 |

- **등급은 한 함수에서만 만든다**(`classify_tier`, `tier/1.0.0`): ①`매수 부적합`(전략 REJECTED·CI 상한<0·예측확률<문턱·게이트 탈락) ②`매수 검토 가능`(**전진 표본≥100 & 비용차감 순수익 CI 하한>0**) ③`전진검증 중`(20~99) ④`실험 후보`(<20). "검토 가능"은 근거 없이 기록하면 **예외로 거부**한다(등급 인플레 방지).
- 전 테이블 append-only 트리거(UPDATE/DELETE 차단).
- 단위검증 **22/22 PASS**: 12항목 누락 검출 · 4등급 6케이스 · 근거 없는 "검토 가능" 거부 · UPDATE/DELETE 차단 · 오차·송신 분리 계상 · 멱등(중복 추천/결과) · 등급 전이 2행 · 등급 오타 거부.

### 5-2. 실제 원장으로 돌려본 결과(P78 Shadow 476건 이관, 읽기전용)

| 등급 | 추천 | 확정 결과 | 승 | 평균 실현 | 예측오차 MAE | 송신 성공 | `message_id` |
|---|---:|---:|---:|---:|---:|---:|---:|
| 실험 후보 | 53 | 7 | 2 | −0.3816%p | 0.6099 | 53 | **0** |
| 전진검증 중 | 0 | 0 | 0 | — | — | 0 | 0 |
| 매수 검토 가능 | 0 | 0 | 0 | — | — | 0 | 0 |
| 매수 부적합 | 423 | 0 | 0 | — | — | 423 | **0** |

- 423건 "매수 부적합"은 대부분 `gate`가 `LATE_RECOVERY`·`SKIPPED_*`인 신호다 — P81 정책상 사용자에게 넘기면 안 되는 것들이 **등급으로 자동 분류**된다(지금까지는 이 구분이 원장에 없었다).
- **예측확률 오차 MAE 0.61**은 확률이 사실상 "동전 던지기 수준의 정보량"이라는 뜻으로, 보고서 §1 "확률 보정 곡선 −0.025"와 같은 방향의 독립 확인이다.
- `message_id` 476/476 미기록 = **#15 결함의 정량 증거**(송신 성공은 아는데 어느 메시지인지 모른다).
- "매수 검토 가능" 0건은 정직한 결과다(전진 표본 100건·CI 하한>0 조건을 만족하는 전략이 아직 없다).

### 5-3. 8단계 판정

| CODE_CHANGED | EXECUTION_VERIFIED | HISTORICAL_EVALUATED | SHADOW_REGISTERED | FORWARD_RUNNING | FORWARD_EVALUATED | IMPROVEMENT_VALIDATED | REJECTED |
|:--:|:--:|:--:|:--:|:--:|:--:|:--:|:--:|
| ✅ | ✅(22/22·476건 이관) | ✅(등급×실제 대조표) | ❌(예약 미등록) | ❌ | ❌ | ❌ | — |

---

## 6. #15 — 텔레그램 `message_id` 원장화

### 6-1. 현행 결함

`Telegram.send()`는 `payload["ok"]`만 보고 `result.message_id`를 **버린다**. 그래서 04시 보고의 "텔레그램 메시지 수"가 계속 `미측정`이고, 3단 확인(서버 접수 / 단말 수신 / 사용자 열람) 중 1단도 원장에 남지 않는다.

### 6-2. 패치 초안 `tg_messageid.patch`(116줄)

- `send()`/`send_document()` 응답에서 `message_id`·HTTP 상태를 뽑아 **append-only JSONL**(`<state>/telegram_delivery.jsonl`)에 1줄 기록:
  `sent_at · api · ok · http_status · message_id · chat_tail(마스킹) · text_sha256 · text_len · tag(말머리) · stages{server_accepted, terminal_received:"unmeasured", user_read:"unmeasured"} · error`
- API로 알 수 없는 2·3단은 **`unmeasured`로 정직하게** 남긴다(추정 금지). 토큰은 기록하지 않는다(마스킹 검사 포함).
- 원장 쓰기 실패가 발송/체크를 죽이지 않는다(예외 삼킴) — 반환값·동작은 종전과 동일(호출부 무변경).

### 6-3. 시험 **17/17 PASS**(실발송 0, `urlopen` 가짜 응답)

성공(message_id 4711 기록·stage 서버접수 true·chat 마스킹·토큰 미기록) · HTTP 429(실패·status 기록·message_id 없음) · `ok=false`(사유 남김) · 설정 없음(발송 시도 없음·원장 미기록) · 원장 경로 쓰기 불가(발송 결과는 유지) · 3단 요약 계수.

### 6-4. 8단계 판정

| CODE_CHANGED | EXECUTION_VERIFIED | HISTORICAL_EVALUATED | SHADOW_REGISTERED | FORWARD_RUNNING | FORWARD_EVALUATED | IMPROVEMENT_VALIDATED | REJECTED |
|:--:|:--:|:--:|:--:|:--:|:--:|:--:|:--:|
| ✅(격리 초안) | ✅(17/17) | —(해당없음) | ❌ | ❌ | ❌ | ❌ | — |

---

## 7. 운영 적용 순서(승인 필요 · 이번 트랙은 적용하지 않았다)

| 순서 | 패치 | 대상 | 위험 | 되돌리기 |
|---:|---|---|---|---|
| 1 | `us_incremental_window.patch` | `🇺🇸-미국주식-패턴-분석/check.sh` | 낮음(요청 창만 확대, 응답 크기 4MB 한도 내) | 원복 1줄 |
| 2 | `ft_closed_archive.patch` + 이관 시드(21건·−21.1498%p) | `research/forward_tracker.py` + `📊` state | 낮음(쓰기 1회·stats 필드 추가) | 원복 + state 백업 |
| 3 | `ar_watermarks_devhash.patch` | `research/auto_researcher.py` | 낮음(캐시·조회 최적화) | 원복 |
| 4 | `ar_eval_round.patch` | `🔬-자가발전-패턴-연구/check.sh` | 중간(회차 46초·셸 50초, 60초 상한 내) | 원복 |
| 5 | `tg_messageid.patch` | `research/telegram_reporter.py` | 낮음(원장 기록 추가) | 원복 |
| 6 | `rec_ledger.py`·`us_coverage_guard.py` 연결 | 신규 예약 or 각 `check.sh` 말미 1줄(무과금·종료코드 0) | 낮음 | 미등록 |

- 1·2번은 **데이터 손실/보고 왜곡**이 계속되는 항목이라 우선순위가 가장 높다(1번은 04:5x부터 매 분 손실이 늘어난다).
- #11은 코드 변경 없이 **해석 라벨**만 필요(성과 표에 "지연 98초 부분집합" 표기).

## 8. 재현 파일

| 용도 | 경로 |
|---|---|
| 격리 작업 폴더 | `research/.evo_20261124_track1/` |
| #1 감시기 / 시험 | `us_coverage_guard.py`, `test_us_coverage_guard.py`, `us_coverage_guard_selftest.json`, `us_gap_projection.json` |
| #1 패치 / 시험 | `us_incremental_window.patch`, `test_us_window_start.py`, `us_window_start_selftest.json` |
| #2 대조 / 시험 | `up_ledger_reconcile.py`, `up_ledger_reconcile.json`, `ft_patched.py`, `test_ft_unify.py`, `ft_unify_selftest.json`, `ft_reconcile_real.json` |
| #10 재현 / 패치 | `ar/` (원장 사본·`repro_engine.py`), `ar_watermarks_devhash.patch`, `ar_eval_round.patch`, `ar_eval_round_selftest.json` |
| #12 원장 / 시험 | `rec_ledger.py`, `rec_ledger_selftest.json`, `rec_ledger_live.db`, `rec_ledger_backfill.json` |
| #15 패치 / 시험 | `tg_messageid.patch`, `tg_patched.py`, `test_tg_messageid.py`, `tg_messageid_selftest.json` |
| 검증 기록 | `research/test_results/verify_evo_20261124_track1.json` |
| 백데이터 | `research/evaluation_summaries/evo_20261124_track1_diag.json` |

> 모든 수치는 2026-11-24 04:24~04:45 KST 사이 `mode=ro` 실측이다. 원장은 계속 움직이므로(예: UP closed 600건 창이 04:35 이후에도 갱신) 재현 시각을 함께 봐야 한다.
