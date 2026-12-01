---
title: "📒 87차 트랙C — 과거재생 40건 분리·판단시점 확률·기간·버전 고정 기록"
kind: report
---

# 📒 제87차 트랙C 보고서 — 과거 재생은 실시간 집계에서 빠졌고, 판단 시점 기록이 스키마에 박혔다

- 작성: 2026-11-26 09:00~09:45 KST / **운영 적용 완료**(5분 회차·p55 shadow 회차에 반영, 09:10·09:12 회차부터 유효)
- 지시: `research/directives/gpt_86th_followup_20261126.md` **4항**
- 근거 조사: `research/reports/gpt_86th_track_c_20261126.md` §3·§5 (재조사하지 않고 고치고 검증하는 데 집중)
- 작업 폴더: `research/.p87_track_c/` (백업·마이그레이션·스냅숏·전후 비교)
- 경계: 발송 잠금 **그대로**(`live_enabled=false`, 승인 0, 시장 닫힘, `outbox` 0·자격 0·메시지 0). 원장 기존 행 **삭제·덮어쓰기 0**(지문 검사 통과). 실거래·자동주문 0.

---

## 0. 결론 8줄

| # | 항목 | 결론 | 단계 |
|---|---|---|---|
| 1 | 과거 재생 분리 | 집계를 **함수·스키마 레벨**에서 갈랐다. `data_provenance='prospective_shadow'`만 실시간이고, 과거 재생은 후보·준비·자격·대기열·발송 경로를 **아예 타지 않는다**. 라벨로만 나누고 원장 행은 그대로 보존 | `EXECUTED`·`VERIFIED` |
| 2 | 소비처 | 04시 1줄(`rec_daily_status`), 상태 리포트(`rec_market_link`), 공개 감사 요약(`github_audit_summary`), 04시 보고 지침·5분 액션 지침 — **5곳 모두 같은 술어**를 쓰도록 바꾸고 각각 검사했다 | `VERIFIED` |
| 3 | 변경 전후 | 같은 데이터·같은 시각 비교: 24시간 추천 **153 → 152**(줄어든 1건이 정확히 과거 재생 1건), 실시간 수치 불변. `매수 검토 가능` 41 = **실시간 1 + 과거 재생 40**(분리 표기) | `MEASURED` |
| 4 | 판단 시점 기록 | `judgment_record` 신설 — **모델 확률·예측 기간·전략 버전**을 1행에 고정. 이관 405건 + 신규 기록 누적 **417건(09:30)**, 확률·도달시간은 **전부 미측정(NULL)** | `EXECUTED` |
| 5 | 3600/86400 | 이제 **`horizon_sec`(예측 기간)** 으로만 기록한다. `eta_sec`(도달 예상 시간)는 신규 행에 **값이 0건**(미측정). 기존 행은 상수를 예측 기간으로 **재표기**(원본 무변경) | `VERIFIED` |
| 6 | Shadow 채점 | `shadow_handoff` 신설 — 미측정분을 넘겨 1분봉 고저로 **사후 채점**. 6→13건 대기, 3건 채점 완료(목표 1·손절 1·무적중 1). 확률을 만들어 넣지 **않는다** | `EXECUTED` |
| 7 | decision_lag_s | 원인은 `decision_lag_s`에 **설계 상수 98.1**을 기록한 것. 실측(`decision_at − first_received_at`)으로 고치고 설계값은 `decision_lag_planned_s`로 분리. 기존 9행의 실측값은 **1~82초**, 신규 1건은 **47.0초**로 저장됨 | `VERIFIED` |
| 8 | 검증 | `verify_p87_track_c.py` **48/48 PASS**. 자체시험: rec_ledger 40/40 · rec_pipeline 23/23 · rec_market_link 23/23 · 생애주기 25/25 · p55 회귀 35/35 | `VERIFIED` |

**사용자 관점**: ⑴ 과거 재생 40건은 이제 "실시간 매수 검토 가능"으로 읽히지 않고, 04시 요약에 **별도 줄**(`과거 재생 원장 181건 … 매수 검토 가능 40 … 발송 자격 0`)로만 남습니다. ⑵ 추천 1건마다 "확률·예측 기간·전략 버전"이 한 행에 고정되어, 나중에 **확률을 채점할 수 있는 자리**가 생겼습니다(지금 확률은 정직하게 미측정). ⑶ 3600/86400초는 "언제 닿는다"가 아니라 **"얼마 동안 지켜보는가"(예측 기간)** 로만 표기됩니다. ⑷ 실전 발송은 여전히 0건입니다.

---

## 1. (a) 과거 재생 40건 — 실시간 집계에서 구조적으로 분리

### 1-1. 무엇이 문제였나(86차 진단 요약)
- 추천 원장 405행 중 **247행이 과거 재생**(`data_provenance=backfill_recent`), 그중 **40행이 tier `매수 검토 가능`**.
- `rec_daily_status`의 `recommendations_24h`는 provenance와 무관하게 셌고(24시간 154건 중 재생 1건 혼입), 회차의 `n_new`(후보)는 **과거 재생을 포함한 평가 건수**였다.
- 과거 재생도 준비 상태·발송 게이트·대기열 경로를 그대로 탔다(자격은 3중 잠금으로 0이었지만, 경로 자체는 열려 있었다).

### 1-2. 어떻게 고쳤나 — 술어 하나, 스키마 뷰, 경로 차단

| 층 | 구현 | 파일 |
|---|---|---|
| 술어 단일 출처 | `SCOPE_WHERE{realtime,backfill,all}` · `scope_where()` · `tier_counts()` · `count_scope()` · `scope_of()` | `research/rec_ledger.py` |
| 스키마 뷰(정본) | `v_rec_realtime` · `v_rec_backfill` · `v_tier_scope` — DB에 생성(추가만) | `research/rec_ledger.py` SCHEMA |
| 기록 경로 | 과거 재생은 원장에 기록하되 **준비 판정·게이트·대기열·발송을 타지 않는다**. 자격 판정 흔적은 `gate_eval.failing='provenance_backfill'`(eligible=0) | `research/rec_market_link.py` `eval_strategy` |
| 회차 계정 | `n_new`=**실시간 후보만**, `n_evaluated`=전체 평가, `n_backfill`=과거 재생 — 3개를 따로 기록 | `eval_strategy`·`record_round` |
| 과거 재생 최적화 | 과거 재생은 `bar_receipts` 조회(준비 판정)를 하지 않는다 — 회차 시간도 줄었다 | `eval_strategy` |

**시간이 지나도 다시 섞이지 않는 이유**: 구분은 시각이 아니라 **행에 박힌 라벨**이다. 회차가 지나도 `recommendation.data_provenance`는 append-only로 고정이고, 집계는 그 라벨만 본다. 실증: 합성 시험에서 3일 뒤 시각으로 조회해도 실시간 2 / 과거 재생 3이 그대로였다(`B` 검사).

### 1-3. 소비처 5곳 — 하나도 빠뜨리지 않았는지

| 소비처 | 이전 | 이후 | 검사 |
|---|---|---|---|
| `rec_daily_status.build_status` (04시 1줄·요약 JSON) | 후보=회차 `n_new`(재생 포함), 24시간 추천=전체, 등급 분리 없음 | 후보=`n_prospective`, `backfill_lines`·`scope`·`judgment`·`markets.*.tier_counts{realtime,backfill}` 추가, 24시간 추천 분리 | `C` 4항 |
| `rec_market_link.status_report` (상태 CLI) | `recommendations` 시장·전략별 합계만 | `provenance` 축 추가 + `tier_scope`(review 실시간 1 / 재생 40) + `judgment` | `C` 2항 |
| `github_audit_summary` (공개 감사 요약) | 시장별 `evaluated_symbols`(재생 포함) | `records_by_scope`·`review_counts`·`backfill_candidates`·`candidates_scope` 추가(기존 필드 유지) | `C` 1항 |
| 04시 종합 보고 지침(`action.md` ⑮) | 등급별 현황만 요구 | `rec_daily_status.json`의 분리 필드를 인용하고 **과거 재생 40건을 실시간 후보로 읽지 말 것** 명시 | 문서 수정 |
| 5분 추천 액션 지침(`action.md` 경계) | "조건 변경·철회 알림 대상에서 제외"만 | "후보·준비·자격·대기열·발송 경로를 타지 않는다" + 판단 기록·Shadow 채점 규칙 명시 | 문서 수정 |

- 대시보드(`dashboard-repo/data/status.json`)는 `rec_live.db`를 직접 읽지 않고(정적 `forward_signals` 기반) 추천 등급 집계가 없어 **대상 아님**을 확인했다(마지막 생성 11-20 19:42).

### 1-4. 실제 화면(운영 산출물, 09:27 회차)

```
업비트: 발송 비활성·실패 — 실시간 후보 4·준비 4·자격 0 — 게이트 차단(version_approved,market_enabled,cost_adjusted_ci_low)
한국주식: 보낼 종목 없음 — 평가 44건·실시간 후보 0 · 자격 0 (발송 비활성: live=False·승인 0건·mode=live)
미국주식: 보낼 종목 없음 — 평가 37건·실시간 후보 0 · 자격 0 (발송 비활성: live=False·승인 0건·mode=live)
업비트: 과거재생 원장 181건(이번 회차 재생 0건) — 등급(매수 검토 가능 40·전진검증 중 141·실험 후보 0·매수 부적합 0) · 실시간 집계 제외 · 발송 자격 0
한국주식: 과거재생 원장 66건(이번 회차 재생 0건) — 등급(매수 검토 가능 0·전진검증 중 0·실험 후보 66·매수 부적합 0) · 실시간 집계 제외 · 발송 자격 0
미국주식: 과거재생 원장 0건(이번 회차 재생 0건) — 등급(…) · 실시간 집계 제외 · 발송 자격 0
```

---

## 2. (b) 판단 시점 고정 기록 — 확률·예측 기간·전략 버전

### 2-1. 새 테이블 `judgment_record`(append-only)

| 열 | 뜻 | 87차 현재 값 |
|---|---|---|
| `judged_at_ts` | 판단(추천) 시각 | `recommend_ts` |
| `strategy_version` | 전략·규칙 버전 문자열 | `UP_GEN3/V3.1` 등 |
| `model_prob` + `model_prob_state` | **모델이 실제로 낸 확률** / measured·unmeasured | **NULL(미측정)** 417/417 |
| `horizon_sec` + `horizon_label` + `horizon_state` | **예측 기간**(3600=PT60M, 86400=PT1440M) | 417/417 측정 |
| `eta_sec` + `eta_state` | 도달 예상 시간 | **NULL(미측정)** 417/417 |
| `pred_source` | none / model / shadow_scored | `none` |
| `scope` | realtime / backfill | 실시간 170 · 재생 247 |

- `judgment_record`는 UPDATE·DELETE 트리거로 수정 금지(사후 조작 방지).
- `rec_item`에도 같은 축을 추가했다(끝에 append, 기존 항목 번호 불변): `horizon_sec`(필수) · `horizon_label` · `model_prob` · `model_prob_state` · `eta_state`.

### 2-2. `3600`/`86400` 재표기 — 값은 같고 **의미가 바뀌었다**

| 구분 | 이전 | 이후 |
|---|---|---|
| 87차 이전 405행 | `rec_item.eta_sec = 3600/86400` (**도달 예상 시간**으로 표기) | 원본은 그대로 두고, `judgment_record.horizon_sec`에 같은 값을 **예측 기간**으로 재표기(note에 근거 기록). `model_prob`·`eta`는 미측정 |
| 87차 이후 신규 행 | `eta_sec` 상수 대입 | `horizon_sec`에 기록, **`eta_sec` 값 없음**(미측정 텍스트) |

검사: 기존 `eta_sec` 값과 이관된 `horizon_sec` 값 **불일치 0**, 87차 이후 생성 행의 `eta_sec` 값 보유 **0건**.

### 2-3. 확률을 지어내지 않는다
- `p_up_2/p_up_3/p_up_5`·`pred_prob`·`model_prob`·`err_rise_pct`는 **값이 없으면 text '미측정'**(코드에서 상수·휴리스틱 대입 금지).
- 유일한 예외였던 P78 재생 경로의 `pred_prob = score/(2×threshold)`는 **보정 확률이 아니다**. 그 경로의 `judgment_record`는 `model_prob=NULL`(미측정)로 두고, note에 "점수/문턱 비율은 비보정"이라고 적었다(원장 값은 과거 사실이라 그대로 둠).

---

## 3. (b) 미측정 → 독립 Shadow 채점 경로

### 3-1. 설계
```
추천 기록 → judgment_record(model_prob=NULL, eta=NULL, horizon=3600/86400)
          → shadow_handoff(PENDING: 목표·손절·지평·진입 기준가)
회차 후처리(rec_shadow_score.score_pass, 회당 최대 10건)
          → 지평 도래 행만: 1분봉 high/low/close 로 max/min/end 계산
          → SCORED(max_pct·min_pct·end_pct·hit_target·hit_stop·n_bars)
```
- 채점은 **관측된 적중 여부**일 뿐, 모델 확률로 승격하지 않는다(`judgment_record.model_prob`는 계속 NULL, `pred_source`도 `none`).
- 목표·손절은 **전략 규칙**(`spec.target_pct`/`spec.stop_pct`)을 쓴다. 처음에는 12항목의 `downside_risk_pct`(과거 최악 MAE, −22.207%)를 넣어 손절선이 22% 벌어지는 오류가 있었고, 이를 발견해 전략 규칙(−2.0%)으로 고친 뒤 **재채점**했다(사유를 `score_note`에 남김).

### 3-2. 실측 결과(09:29 기준, 실시간 3건)
| 종목 | 목표 | 손절 | 최고 | 최저 | 종가 | 목표 적중 | 손절 적중 | 봉 수 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| KRW-MON | +3.0% | −2.0% | +4.08% | +1.36% | +3.40% | **1** | 0 | 55 |
| KRW-BARD | +3.0% | −2.0% | +0.93% | 0.00% | +0.93% | 0 | 0 | 14 |
| KRW-OPG | +3.0% | −2.0% | 0.00% | −2.80% | −0.47% | 0 | **1** | 40 |

- **표본 3건으로 어떤 결론도 내지 않는다.** 이 표의 목적은 "확률 없이도 채점이 가능한 경로가 실제로 돈다"는 증명이다(3건 중 목표 1·손절 1·무적중 1).
- 대기 13건은 지평(60분)이 도래하는 대로 회차마다 채점된다(5분 주기, 회당 10건 상한).

### 3-3. 채점의 한계(숨기지 않음)
- **1분봉 고저 기준**이라 UP 1분봉 밀도(약 29%)에서는 실제 고저를 놓칠 수 있다 → `n_bars`를 함께 남긴다(BARD 14봉은 사실상 표본 부족).
- 채점은 지평 도래 직후 **1회**다. 늦게 도착한 봉은 반영되지 않는다(같은 3건 재채점에서 `n_bars` 52→55, OPG 종가 −1.40→−0.47). 필요하면 "지평+1h 재채점" 창을 추가해야 한다(**미적용**).

---

## 4. `decision_lag_s = 98.1초 고정` 결함 — 원인과 수정

| 항목 | 내용 |
|---|---|
| 증상 | 사전등록 Shadow 원장(`prospective_shadow.ledger`) 9행 모두 `decision_lag_s=98.1`, 실제 `decision_at − first_received_at`은 1~82초 |
| 원인 | `p55_prospective_shadow_runner.py`가 신호 기록 시 `decision_lag_s=r4(DECISION_LAG_S, 1)`로 **설계 상수**(동결 fast lag = 판단봉 마감+98.1초)를 그 필드에 넣었다. 실제 지연을 계산하는 코드는 없었다 |
| 수정 | `decision_lag_s` = **실측**(`decision_at − first_received_at`), 관측 전 first_received가 없으면 NULL. 설계 상수는 새 열 `decision_lag_planned_s`(98.1), 근거는 `decision_lag_source`(measured / planned_not_observed) |
| 기존 9행 | append-only 원칙에 따라 **그대로 보존**(98.1). 보고서·감사에서는 `decision_at − first_received_at`로 실측값을 계산해 함께 본다: **23·23·35·27·27·28·82·1·1초** |
| 실증 | 87차 이후 첫 신규 신호(09:18:16 생성)는 `decision_lag_s=47.0`, `planned=98.1`, `source=measured`로 저장됐다. 테스트 삽입도 24.0/98.1/measured |
| 회귀 | `p55 --regression` **35/35 PASS**(새 열 추가 후에도 삽입·인과성·append-only 유지) |

---

## 5. 변경 전후 집계 비교표 (요구 산출물)

### 5-1. 같은 데이터·같은 시각(2026-11-26 09:05 KST 고정, DB 사본) — 순수 코드 효과
`research/.p87_track_c/before_after/before_after.json`

| 지표 | 변경 전 | 변경 후 | 차이 | 해석 |
|---|---:|---:|---:|---|
| 04시 1줄(3시장) | `실시간 후보 0` ×3 | `실시간 후보 0` ×3 | **동일** | 그 회차 신규가 0이라 문구 불변(회귀 없음) |
| 과거 재생 별도 줄 | 없음 | `과거재생 원장 181/66/0건 … 매수 검토 가능 40` | 신설 | 재생 인벤토리가 분리 표기됨 |
| 24시간 추천(UP) | 153 | **152**(+재생 1 별도) | **−1** | 줄어든 1건 = 과거 재생 1건(정확히 그만큼만 변함) |
| 24시간 추천 실시간(UP) | 152 | **152** | 0 | 실시간 수치는 불변 |
| 매수 검토 가능 | 41(구분 없음) | 실시간 **1** / 재생 **40** | 분리 | 요구의 핵심 |
| 상태 리포트 `tier_scope` | 없음 | `review_realtime 1 / review_backfill 40` | 신설 | 두 번째 소비처도 같은 기준 |
| 회차 후보 수(`n_candidates`) 의미 | 평가 건수(재생 포함) | 실시간 후보만 | 정의 변경 | `n_evaluated`(전체)·`n_backfill`(재생) 별도 열 |
| 발송 자격 / 발송 | 0 / 0 | 0 / 0 | 0 | 잠금 유지 |

### 5-2. 합성 시나리오(과거 재생 3 + 실시간 2) — 구조적 분리 증명
`verify_p87_track_c` `B` 검사

| 항목 | 값 |
|---|---|
| 전체 평가 | 5 (= 실시간 2 + 재생 3) |
| **후보(`n_new`)** | **2**(실시간만) |
| 과거 재생(`n_backfill`) | 3 |
| 준비(READY)/자격/발송 | 2 / 0 / 0 (재생은 준비 판정 자체를 안 함) |
| 재생 자격 판정 기록 | `gate_eval.failing='provenance_backfill'` 3건, eligible 0 |
| 대기열(`outbox`)에 재생 | **0건** |
| 다음 회차 재집계 | 0 |
| 3일 뒤 라벨 | 실시간 2 / 재생 3 그대로 |
| **게이트를 연 경우**(임시 게이트: UP 개방·버전 승인) | 실시간 1건은 자격 통과(eligible 1)·대기열 진입, **과거 재생 3건은 자격 0·대기열 0** |

### 5-3. 운영 실측(2026-11-26 09:30 KST)
| 지표 | 값 |
|---|---|
| 추천 원장 | 417행 (실시간 170 · 재생 247) |
| 실시간 매수 검토 가능 | **1** (KRW-BFC, `forward_ci_low_positive(n=554)` — 전략 등급이지 발송 자격 아님) |
| 과거 재생 매수 검토 가능 | **40** (집계 제외, 별도 줄) |
| `outbox` / 자격 1 / 메시지 id | **0 / 0 / 0** |
| 회차(09:10·09:22·09:27·09:32·09:37) | 후보 2·6·4·0·0, 준비 동일, 자격 0, 발송 0, 소요 11.2·13.9·10.7·19.6·16.3초(최근 40회 중앙값 17.9초) |
| `judgment_record`(09:30) | 417 (실시간 170 · 재생 247), 확률 측정 0 · 예측기간 측정 417 · 도달시간 측정 0 |
| `shadow_handoff` | PENDING 13 · SCORED 3 |

> 회차 소요 시간: 09:16 회차가 37.7초로 튀었는데, 같은 시각에 이 작업의 검증·감사 스크립트가 DB를 읽고 있었다. 09:22(13.9초)·09:27(10.7초) 회차는 정상 범위(최근 40회 중앙값 17.9초)로 돌아왔다. **내 작업이 만든 일시적 경합**으로 판단하며, 추가 지연 요인(`shadow_score` 대기 0건)은 확인되지 않았다.

---

## 6. 검증 48/48 + 회귀

| 구분 | 결과 | 파일 |
|---|---|---|
| `verify_p87_track_c.py` | **48/48 PASS** (A 스코프 4 · B 분리 11 · C 소비처 7 · D 판단기록 9 · E Shadow 7 · F decision_lag 4 · G 경계 5 · H 회귀 1) | `research/test_results/verify_p87_track_c_20261126.json` |
| rec_ledger 자체시험 | 40/40 (스코프·판단기록·handoff 10항목 신설) | 위 파일 `artifacts` |
| rec_market_link selftest | 23/23 (게이트 11조건·모의 발송·재시작) | `.p84_track_b/rec_market_link_selftest.json` |
| 생애주기 종단 | 25/25 (후보→자격→모의접수→조건변경→확정) | `.p85_track_e/lifecycle_e2e.json` |
| p55 shadow 회귀 | 35/35 | `.p55_diag/p55_prospective_regression.json` |
| 85차 트랙E 검증 | 20/21 — 실패 1건은 `scheduled-action` CLI가 `workspace-authoring` 스킬 미독출로 거부한 **실행 제약**(이번 변경과 무관) | `research/test_results/verify_p85_track_e_20261125.json` |
| 스키마 변경 | 추가 7객체(테이블 2·뷰 3·트리거 2), **삭제 0·기존 열 변경 0** | `.p87_track_c/artifacts/schema_diff.json` |
| 기존 행 무변경 | 87차 이전 405행 `recommendation`+`rec_item` 내용 지문 **일치** | `G` 검사 |

---

## 7. 경계 — 발송 잠금은 그대로

| 항목 | 값 | 비고 |
|---|---|---|
| `rec_send_gate.json` | `live_enabled: false`, markets UP/KR/US 전부 `enabled: false` | 수정 0 |
| `rec_approved_versions.json` | `approved: []` | 수정 0 |
| `outbox` | 0행 | 검사 시점 |
| `gate_eval.eligible=1` | 0건 | |
| `rec_event.message_id` / `delivery_attempt ok` / `message_link` | 0 / 0 / 0 | |
| 새 경로가 자격을 만들 수 있나 | **없다**. 과거 재생은 게이트를 타지 않고(eligible 0 고정), 실시간은 기존 11조건 그대로 | 합성 시험에서 게이트를 열어도 재생은 대기열 0 |

---

## 8. 미확인·한계

1. **채점 표본 3건** — 목표 1·손절 1·무적중 1은 결론이 아니라 경로 증명이다.
2. **채점 시점 1회** — 늦게 도착한 1분봉은 반영되지 않는다(재채점 창 미구현).
3. **UP 1분봉 밀도 약 29%** — 고저 기반 채점은 실제 고저를 놓칠 수 있다(`n_bars`로 표기).
4. **기존 9행의 `decision_lag_s=98.1`은 그대로** — append-only 원칙. 보고·감사에서는 실측(1~82초)을 계산해 함께 본다. 원장 값 자체를 실측으로 바꾸려면 별도 승인(기존 행 UPDATE 금지 원칙과 충돌).
5. **P78 재생 경로의 `pred_prob`(score/threshold 비율)** 은 여전히 원장에 남아 있다(과거 사실). 새 `judgment_record`에서는 미측정으로 처리했지만, 그 값을 확률로 읽는 외부 보고가 있으면 혼동 여지가 남는다.
6. **`n_candidates` 의미 변경** — 구 버전 회차 행(`scheduled_round`)의 `n_candidates`는 재생 포함 값이다. `rec_daily_status`는 `round_semantics`(v87/legacy)로 표시하지만, 과거 회차를 소급 재계산하지는 않았다.
7. **실시간 1건이 여전히 `매수 검토 가능`** — 등급 규칙(전략 전진 표본·CI)이 신호 단위가 아니라 **전략 단위**라서 생기는 표기다. 발송 자격은 0이다. 등급과 자격의 두 축을 화면에서 더 분명히 나누는 것은 다음 후속 후보.
8. **05:00 이전 등 과거 시점 비교** — 이번 before/after는 09:05 고정 시각·사본 DB 1회다. 다른 시각에서의 수치 이동은 24시간 창 이동 때문이며 코드 효과가 아니다.
9. **검증 중 게이트 파일을 임시로 덮어쓴 사고(복구 완료)** — 09:34경 `gate_open_test`(게이트를 열어도 과거 재생이 자격·대기열 0인지 보는 시험)가 처음 작성된 상태에서 **운영 `rec_send_gate.json`·`rec_approved_versions.json`을 임시로 덮어쓰고 내용을 되돌리지 않았다**(파일을 원래대로 복원하지 않는 버그). 발견 즉시 09:35에 원문 그대로 복원했고(`live_enabled=false`, 3시장 `enabled=false`, `approved=[]`), 그 사이 회차는 돌지 않았다(마지막 회차 09:32:39, 다음 09:37:39). 자격 1건·대기열·발송 메시지 모두 0으로 확인했다. 시험은 **임시 경로 게이트 파일**만 쓰도록 고쳤고, 수정 후 검증 전후 게이트 파일 MD5가 동일함을 확인했다(`1331053273d4…` / `19fdae398f5c…`).

---

## 9. 결정·승인이 필요한 것(모두 미적용)

1. **등급과 발송 자격의 화면 분리** — 실시간 `매수 검토 가능` 1건도 자격 0이다. 04시 보고·공개 요약에서 "등급"과 "발송 자격"을 별도 열로 고정할지.
2. **채점 재실행 창(지평+1h)** — 늦게 도착한 봉 반영. 지금은 1회 채점.
3. **`decision_lag_s` 기존 9행 정정 여부** — append-only 예외를 둘지(권고: 두지 말고 실측 열을 추가 기록하는 방식 유지).
4. **P78 재생 `pred_prob` 표기 정리** — 비보정 비율을 확률 열에 두는 것을 폐기할지(신규 기록은 이미 미측정).

---

## 10. 곁들여 본 것(이번 작업과 별개)

- **등급 근거 불일치 의심**: 실시간 1건의 `tier_reason`은 `forward_ci_low_positive(n=554)`인데, 86차 보고의 GEN3 누적은 **−31.40%p(1,218건)** 다. 표본·기준(건별 평균 CI vs 누적 %p)이 달라 같은 전략을 다르게 말한다. `strategy_stats`가 어느 장부·구간을 세는지 다음 회차에 확인이 필요하다.
- **`shadow_handoff` 손절 기준**은 처음에 `downside_risk_pct`(과거 최악 MAE −22.207%)를 썼고, 채점 3건이 나온 뒤 전략 규칙(−2.0%)으로 정정했다(재채점, 사유 기록). 같은 실수를 반복하지 않도록 `Pipeline.record(handoff_target_pct=, handoff_stop_pct=)` 인자로 **전략 규칙을 명시적으로** 넘긴다.
- 5분 회차 09:16이 37.7초로 튄 것은 이 작업의 병렬 검증과의 경합으로 보인다(09:22·09:27은 10~14초). 같은 시간대에 검증 스크립트를 돌릴 때는 회차와 겹치지 않게 하는 편이 안전하다.

---

## 11. 산출물·재현

| 구분 | 경로 |
|---|---|
| 이 보고서 | `research/reports/gpt_87th_track_c_20261126.md` |
| 백데이터 | `research/evaluation_summaries/gpt_87th_track_c_20261126.json` |
| 검증(48/48) | `research/test_results/verify_p87_track_c_20261126.json` |
| 변경 전 소스·DB 백업 | `research/.p87_track_c/backup/` (`rec_ledger.py`·`rec_market_link.py`·`rec_daily_status.py`·`github_audit_summary.py`·`p55_prospective_shadow_runner.py`·`rec_live_pre.db`) |
| 스냅숏 | `.p87_track_c/artifacts/snapshot_before.json` · `snapshot_after.json` |
| 전후 비교 | `.p87_track_c/before_after/before_after.json` · `.p87_track_c/p87_before_after.py` |
| 스키마 차이 | `.p87_track_c/artifacts/schema_diff.json` |
| 1회 이관 | `.p87_track_c/p87_migrate.py` → `artifacts/migrate_prod.json`(판단기록 405건 이관 · handoff 4건 · 이미 기록된 2건은 건너뜀) |
| 신규 모듈 | `research/rec_shadow_score.py`(Shadow 채점) |
| 손절 기준 정정 | `.p87_track_c/p87_fix_handoff_stop.py` |

```sh
python3 research/rec_ledger.py --selftest
python3 research/rec_market_link.py --selftest
python3 research/rec_market_link.py --lifecycle-test
python3 research/verify_p87_track_c.py                 # 48/48
python3 research/rec_shadow_score.py --summary --db "scheduled-actions/🚀-실시간-추천-발송-연결/state/rec_live.db"
python3 research/.p87_track_c/p87_snapshot.py --db …   # 스냅숏
python3 research/.p87_track_c/p87_before_after.py      # 동일 데이터 전후 비교
```
