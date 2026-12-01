# GPT 50차 트랙A 보고서 — 모델 계보 확정 · v16 병렬 섀도 · 운영 계측 보완

생성 2026-11-21T19:10:45+09:00 · 프로토콜 `p50-track-a/1.0.0`
실행 `research/p50_lineage_and_ops_fix.py` · 검증 `research/test_results/verify_p50_track_a_20261121.json`
경계: 라이브 수집기·예산·forward_tracks·D70c·동결모델·모의투자·실거래 **무수정**(읽기 전용). 아래 값은 전부 실측이며 추정은 추정이라고 적었다.

## 0. 결론

- **P0-A 계보**: P46LIVE(`lightgbm`, 17특징 `fold_models.pkl`)와 P48LIVE(`lightgbm_v16`, 16특징 `lgbm_v16_frozen.pkl`)는 **서로 다른 모델**이다 — 두 산출물은 학습 라벨·파라미터·폴드(3)는 같지만 입력 특징 집합이 17개 vs 16개(f_market_med60 제외)로 다르고, 동결된 LightGBM 부스터의 트리 구조 해시가 다르며(n_features_in 17 vs 16), 같은 스냅샷 예측도 동일하지 않다. v16 은 v17 을 잘라낸 것이 아니라 **다시 학습한 별도 동결 모델**이다.
  - 근거: 특징 수 17 vs 16 (f_market_med60 은 v16 에서 제외) · booster dump sha256 불일치 (33a324732bab vs 24375e1b1f7c) · med 벡터 길이 17 vs 16 · 동일 입력 예측 동일 비율 0.000% · spearman 0.9841 · OOF 동일 비율 0.000% (같은 fold test 구간)
- **v16 전진 표본 게이트**: 모델명·모델해시·프로토콜해시·특징버전·특징스키마·시간순서·동결시점 7조건을 모두 만족하는 행만 독립 v16 표본이다. 이번 측정에서 v16 표본 **6행**(제외 {}), 기존 P46LIVE 원장 207행은 전부 제외(비-v16 207).
- **병렬 섀도 운영**: v16 점수는 `state/v16_signals.jsonl` 별도 파일에만 기록되어 기존 v17 원장(`live_signals.jsonl`)을 오염시키지 않는다(라이브 원장 207행 중 `lightgbm_v16` 0행). 러너 추가 소요는 마지막 회차 기준 **23.6ms**(v16 predict 23.4ms), 러너 전체 5.16s — 60초 예산 안.
- **P1 measured-only 재비교**: 실제 수신이 있던 회차만 보면 5분 러너 p50 **18.0s → 10.0s** (×1.8), p90 48.0s → 15.0s, 40초 초과 11회 → 0회 (quiet 회차 제외).
- **P1 다이제스트 partial**: 필수 단계 3연속 실패→건너뛰기 시 상태가 `partial=1`·`complete=0`·`digest_complete=0` 으로 닫힌다(주입 시험 통과). 정상 체인은 그대로 `complete=1`.
- **P1 priced / fillable 분리**: priced_rate 는 1분봉 가격확인률, fillable_rate 는 결정시점 호가 기반 체결가능률로 증거원·분모가 다르다(단위시험 통과). 한 지표를 바꿔도 다른 지표는 움직이지 않는다.

## 1. P0-A-1 — 계보 판정 (같은 모델인가, 다른 모델인가)

| 항목 | P46LIVE (현행 5분 러너) | P48LIVE (v16 동결) |
| --- | --- | --- |
| 산출물 | `research/.p45_shadow/fold_models.pkl` | `research/.p48_shadow/lgbm_v16_frozen.pkl` |
| sha256 | `c1e1bec2993c284c6c9634512964f2cc` | `5ecc6d9afa97f17dbc29aa64c3ad6d38` |
| 모델 버전 | p46-up-causal/1.0.0(live), p45 fold_models(max fold=3) | p48-up-lgbm/v16-research |
| 특징 수 / n_features_in | 17 / 17 | 16 / 16 |
| med 벡터 길이 | 17 | 16 |
| booster dump sha256 | `33a324732bab…` | `24375e1b1f7c…` |
| 파라미터 동일 | True | (기준) |

- 특징 차이: P46만 `f_market_med60`. 이 특징은 결정 시점에 전 시장 횡단면 중앙값이 필요해 실시간 계산이 늦거나 불가능하다 — v16 은 이 특징을 **아예 빼고 다시 학습**했다.
- 트리 구조 해시가 다르고(n_features_in 17 vs 16), 두 산출물의 sha256·바이트 수도 다르다. LightGBM 부스터는 입력 열 수가 다르면 같은 트리일 수 없다.
- **동일 입력 예측 시험**(같은 5,000행 16특징, v17은 `f_market_med60`를 학습 중앙값으로 대체): 완전 동일 비율 **0.00%**, 최대 차이 0.5431, 평균 차이 0.0401, spearman 0.9841.
- v17 부스터에 16특징만 넣으면: ValueError: X has 16 features, but LGBMClassifier is expecting 17 features as input.
- **같은 fold test 구간 OOF**: 정렬 21044행 중 완전 동일 0.00%, 최대차 7.07e-01, spearman 0.9802, AP v16 0.3051 vs v17 0.3151 (양성 2282).
- 48차 비교 파일(동일 수신시각): top1 일치율 0.828, 회차 단위 top3 Jaccard 0.7707.

**판정: 서로 다른 모델.** v16 은 v17 을 다른 이름으로 부른 것이 아니라, v17 과 같은 라벨·파라미터·폴드 조건에서 횡단면 특징 하나를 뺀 16특징으로 **다시 학습해 동결한 별도 산출물**이다. 따라서 P46LIVE(lightgbm) 표본과 v16 표본은 합산할 수 없다.

## 2. P0-A-2 — 계보 메타데이터 기록과 v16 전진 표본 게이트

v16 경보 1행에 다음을 기록한다(러너 코드 `research/p46_up_shadow_causality_and_models.py`):

| 필드 | 값 |
| --- | --- |
| `model_version` | `p48-up-lgbm/v16-research` |
| `model_sha256` | `5ecc6d9afa97f17dbc29aa64c3ad6d38…` |
| `protocol_sha256` | `2ee74b480fca2c7eb6bb2aa22fbeb33a…` |
| `feature_version` | `p50-fv/16f-noxs-1` (스키마 해시 `3c6ffbf0c77824af…`) |
| `decision_at` / `signal_written_at` | 결정 시각 / 실제 기록 시각(역전 금지) |

게이트 조건(모두 만족): 모델명 `lightgbm_v16` · 모델 버전 · 산출물 sha256 · 프로토콜 sha256 · 특징 버전 · 특징 스키마 해시 · `signal_written_at >= decision_at` · `decision_at >= 프로토콜 동결 시각`.

| 대상 | 행 수 | 통과 | 제외 사유 |
| --- | --- | --- | --- |
| `state/v16_signals.jsonl` (v16 섀도) | 6 | 6 | {} |
| `state/live_signals.jsonl` (P46LIVE 원장) | 207 | 0 | {"model_not_v16": 207} |
| `research/.p48_shadow/latency_signals.jsonl` (P48LIVE 즉시결정) | 18 | 0 | {"model_not_v16": 9, "model_version_mismatch": 9} |

- P48LIVE 즉시결정 경로(`p48 stage_latency`)도 **같은 두 산출물**을 직접 쓴다: 회차 ['P48LIVE-20261121160455', 'P48LIVE-20261121161003', 'P48LIVE-20261121161457'] · 모델별 {"lightgbm_v17": 9, "lightgbm_v16": 9} · 계보 메타데이터 포함 여부 **False**. 이 원장의 `lightgbm_v16` 행도 모델은 v16 이지만 계보 필드가 없어 새 전진 표본에서는 제외된다(과거 점수는 같은 특징으로 재생 불가).

- 오염 주입 단위시험(게이트가 실제로 막는지): tamper_model→차단(model_not_v16), tamper_version→차단(model_version_mismatch), tamper_artifact→차단(model_sha256_mismatch), tamper_protocol→차단(protocol_sha256_mismatch), tamper_feature_version→차단(feature_version_mismatch), tamper_feature_schema→차단(feature_schema_mismatch), tamper_time_reversal→차단(written_before_decision), tamper_before_freeze→차단(before_protocol_freeze), clean→통과
- 즉 P46LIVE(rule/logistic/lightgbm) 행은 계보 메타데이터가 없어 **전부 제외**된다 — v16 표본에 섞이지 않는다. 기존 v17 표본과 v16 표본은 앞으로도 별도로만 집계한다.

## 3. P0-A-3 — v16 병렬 섀도 운영 검증

- 러너(`p46 stage_live`)가 같은 결정 회차에서 v16 점수를 계산해 `state/v16_signals.jsonl` 에 **별도 파일**로 남긴다. `live_signals.jsonl`·p46 연구 DB·다이제스트 수집 대상에는 들어가지 않는다.
- 훅은 기본 켜짐(대조 측정은 `P50_V16_SHADOW=0`). 실패는 조용히 기록만 하고 예외를 밖으로 내지 않는다. 예산 가드: 회차 경과 25초 초과 시 v16 기록을 건너뛴다.
- 마지막 회차 실측: v16 기록 3행 · v16 계산 23.6ms(predict 23.4ms) · 러너 전체 5.16s · 생성 파일 `v16_last.json`.
- 추적은 **격리 DB**(`research/.p50_shadow/v16/v16_track.db`)에서 p48 추적기를 그대로 재사용한다. 운영 p48 DB·다이제스트 체인과 파일이 분리되어 서로 덮어쓰지 않는다.
- 이번 실행: 표본 출처 production:state/v16_signals.jsonl · 경보 6행 · backfill 1.61s(API 4) · track 3.12s · 격리 DB에 비-v16 행 0.
- 60초 예산 판정: 5분 러너에 추가되는 것은 v16 점수 계산뿐(수십 ms)이고, 추적은 러너가 아니라 별도 배치(06시 다이제스트 창)에서 돈다. 따라서 러너 60초 예산에는 영향이 없다.
- 하루치 규모 추적 벤치(격리 DB·가짜 점수, 성과 아님): 경보 864건·종목 120 · backfill 18.92s(API 30) · track 3.8s · 합계 **24.84s** → 06시 다이제스트 60초 창 안.

## 4. P1-① — PK 조회 성능 재비교 (measured 회차만)

**quiet 회차(새 수신 없음 → 조회·특징계산 없이 0~1초 종료)를 제외**하고 실제 수신이 있던 회차만 비교했다.

| 구간 | measured n | p50 | p90 | 최대 | 40초 이상 | quiet n |
| --- | --- | --- | --- | --- | --- | --- |
| 교체 전(14:26~16:38, 전체 인덱스 SCAN) | 28 | 18.0s | 48.0s | 53s | 11 | 4 |
| 교체 후(17:02~, 종목별 PK 범위 SEARCH) | 24 | 10.0s | 15.0s | 19s | 0 | 11 |

- measured-only 배율: p50 **×1.8**, p90 **×3.2**.
- 같은 스냅샷 교대 측정(온캐시): 조회 p50 2.127s → **0.54s** (×3.94) · 읽은 바이트 256.7MB → 49.5MB.
- 전 경로 stage_live: 벽시계 p50 4.79s → **3.15s** (×1.62) · peak RSS 148.5MB → 149.0MB.
- 실제 라이브 DB·수집기 동시: busy/lock 0건 · 수집기 사이클 최대 간격 2s(기준 415s).

해석: quiet 를 섞은 이전 보고(13s→9s)보다 개선 폭이 크다. 두 조건 모두 같은 회차 정의(실제 수신→조회·특징계산·결정)에서 잰 값이므로 비교가 성립한다.

## 5. P1-② — 다이제스트 '건너뛰기'를 완료로 보고하지 않기

이전 동작: 같은 단계가 3연속 실패하면 `done=True, skipped=True` 로 체크포인트를 닫아, `complete = all(done)` 이 **참**이 되어 `digest_complete=1` 로 보고됐다(필수 단계가 빠졌는데 완료).

수정: `complete = (건너뛴 단계 없음) and all(done and not skipped)`. 건너뛴 단계가 있으면 `partial=1, complete=0`, 요약·`last_digest.json` 모두 `digest_complete=0` 으로 닫는다. 06시 창 종료(`--final`)에는 부분 다이제스트로 사실만 남긴다.

주입 시험(실제 `stage_digest` 제어 흐름, 단계 함수만 가짜):

| 회차 | ok | complete | partial | 건너뜀 | 요약 digest_complete | last_digest |
| --- | --- | --- | --- | --- | --- | --- |
| 정상(대조) | True | True | False | - | True | 완료 |
| fault_1 | False | False | False | [] | - | - |
| fault_2 | False | False | False | [] | - | - |
| fault_3 | True | False | True | ['track'] | - | - |
| fault_4 | True | False | True | ['track'] | - | - |

`--final` 회차: partial=True · complete=False · 요약 digest_complete=False/partial=True · 건너뜀=['track'] · last_digest digest_complete=False/partial=True (main rc=0)
- 3회째 실패에서 `skipped=True`, 그 회차부터 `partial=1`·`complete=0`, `last_digest.json` 도 `digest_complete=0/partial=1`. `--final` 도 부분 요약을 쓴다(rc=0).
- 판정: **통과 — 건너뛴 필수 단계를 완료로 보고하는 경로가 제거됨**
- 실제 체인 통합검증(`p49 --stage digest-dryrun`, state 사본·DB 스냅샷): 전체 체인 26.81s 완주·멱등·예산 재개 정상, 실패주입 3회 후 **partial_after_skip=True · complete_after_skip=False · 건너뜀=['track']**, last_digest `digest_complete=False`.

## 6. P1-③ — priced_rate 와 fillable_rate 의 엄격한 분리

- **priced_rate** = 진입·청산 가격이 1분봉(라이브 DB 또는 거래소 API)으로 확인된 성숙(60분 창 종료) 경보의 비율. 분모 = 추적 창이 끝난 경보. 이것은 **데이터 확인률**이며 체결 가능성을 뜻하지 않는다.
- **fillable_rate** = 같은 결정 회차에 실제 호가창이 결정 후 300초 이내 조회됐고, 최우선 매도호가>0 · 스프레드≤1.0%인 경보의 비율. 분모 = 그 회차에 호가 조회가 실제로 있었던 경보. 호가만 쓰고 봉 가격은 쓰지 않는다(체결 가능성).
- 증거원이 다르다: priced 는 1분봉(DB/API), fillable 은 호가창. 분모도 다르다(성숙 경보 vs 호가 조회가 있었던 회차의 경보). 교집합(`priced_and_fillable`)은 **별도 표기만** 하고 어느 비율에도 더하지 않는다.
- 단위시험(합성 4건: 봉만/호가만/둘다/없음): priced=2/4, fillable=2/4.
- 시험 항목: {"priced_counts_only_bars": true, "fillable_counts_only_quotes": true, "bar_change_moves_only_priced": true, "quote_change_moves_only_fillable": true, "no_shared_key": true, "live_definitions_separated": true, "live_denominators_can_differ": true}
- 실측(이번 v16 표본): priced_rate_carry10 None (분모 0) · fillable_rate 0.5 (분모 6) · 호가 커버리지 {"rounds_with_quotes": 29, "quote_rows": 235, "alerts_priced": 6}
- 판정: **통과 — 두 지표는 서로의 증거원을 쓰지 않는다**

## 7. 남긴 것 / 확인하지 못한 것

- v16 전진 표본은 이 보고 작성 시점에 **운영 원장 6행**이다. 계보 게이트를 통과한 행만 쌓이며, 표본이 300건(프로토콜 승격 기준)에 이르기 전에는 성과를 주장하지 않는다.
- fillable_rate 의 호가 커버리지는 기존 5분 호가 캡처(선택된 시장만 조회)에 묶여 있다. v16 표본의 호가 커버리지가 낮으면 fillable 분모가 작아진다 — 비율과 함께 분모를 항상 표기한다.
- 06:00 다이제스트의 v16 추적 편입은 이번 범위 밖이다(현재는 별도 배치·격리 DB). 편입하려면 06시 창 60초 예산에서 backfill 상한을 v16 몫으로 나눠야 한다.
- 라이브 수집기·예산·forward_tracks·D70c·동결모델은 읽기만 했고, 지문(sha256)을 `research/.p50_shadow/readonly_manifest.json` 에 남겼다.

## 8. 산출물

- `research/reports/gpt_50th_track_a_report_20261121.md`
- `research/evaluation_summaries/gpt_50th_track_a_20261121.json`
- `research/test_results/verify_p50_track_a_20261121.json`
- `research/.p50_shadow/lineage.json`
- `research/.p50_shadow/v16_population.json`
- `research/.p50_shadow/v16_track.json`
- `research/.p50_shadow/ops.json`
- `research/.p50_shadow/partial_test.json`
- 수정: `research/p49_pk_and_digest_verify.py`(partial 상태·measured-only heartbeat), `research/p46_up_shadow_causality_and_models.py`(v16 병렬 섀도 훅)
- 신규: `research/p50_lineage_and_ops_fix.py`, `research/verify_p50_track_a.py`

## 9. 참고 — 최근 5분 러너 heartbeat

```
2026-11-21 18:33:44 KST	measured	12s
2026-11-21 18:38:51 KST	measured	9s
2026-11-21 18:43:56 KST	measured	15s
2026-11-21 18:48:40 KST	measured	9s
2026-11-21 18:53:52 KST	measured	5s
2026-11-21 18:58:34 KST	measured	6s
```
