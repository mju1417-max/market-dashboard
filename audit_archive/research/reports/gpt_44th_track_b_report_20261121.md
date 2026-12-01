# GPT 44차 트랙B 실측 보고 (P1-1 · P1-2 D70c · P1-3 모델A/B · P2)

- 생성: 2026-11-21 11:07:33 KST
- 경계: 라이브 DB `mode=ro` 읽기 전용 · 라이브 `scheduled-actions/`·예산·`forward_tracks`·트레이딩 코드 **무수정**
- 프로토콜 동결 해시: `f14ff8da843d1497d53a0d1df22c6b9b9531d398`
- Shadow DB: `<WORKSPACE>/research/.p44_shadow/shadow_research.db`

## 0. 결론 요약
- **D70c 사전포착**: 18/44 (watch+차트검증 21) vs D70b 16 (watch+차트검증 19) · A 17 · C 19
- **D70c 검증지연**: 중앙 0.0s · 5분내 1.0 · late 0건
- **순환 희생**: D70c 순환주기 140.0분 vs D70b 140.0분 / A 95.0분
- **모델A 파일럿 AP**: {'rule': 0.036437, 'logistic': 0.169308, 'lightgbm': 0.155299}
- **모델B**: −117.91% 단순합 · 순차복리 -72.75%
- **P2**: AI콜 0 · 4.892s · RSS 46.3MB

## 1. P1-2 — D70c(Priority-Verify Hybrid) vs A / C / D70b
창 2026-11-18 09:59:59 ~ 2026-11-21 09:54:59 · 회차 864개(5분) · 풀 1500종목 · 봉 1537360 · 사건 44건(평가가능 44)

| 정책 | 요청/회차 | 최대회차 초 | 연구60 최대나이 s | 420s 게이트 | 차트 사전포착 | watch 사전 | watch+차트검증 | 검증지연 중앙 s | 5분내 검증 | late | 순환주기 분 | 순환슬롯 합 | 심볼 최대간격 s |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| A | 220.0 | 23.75 | 0 | True | 17/44 | — | — | — | — | — | 95.0 | 66708 | 6000 |
| C | 220.0 | 23.76 | 0 | True | 19/44 | — | — | — | — | — | 145.0 | 49300 | 9300 |
| D70b | 220.0 | 23.75 | 0 | True | 16/44 | 22 | 19 | 0.0 | 0.6901 | 5 | 140.0 | 46673 | 8400 |
| D70c | 220.0 | 23.75 | 0 | True | 18/44 | 22 | 21 | 0.0 | 1.0 | 0 | 140.0 | 46640 | 8400 |

- **watch 사전** = spark close 스냅숏만으로 사건 시작 전에 잡은 수(차트 검증 아님). **watch+차트검증** = 그 후보가 사건 시작 **전에** 차트(거래량·OHLC)로 검증된 수다.
- **late** = 후보를 차트로 검증했을 때 이미 급등이 시작된 건(사전포착으로 세지 않음).
- spark 유효 관측 주기: spark 격회(2회차마다 1회) → 한 회차 5분이므로 **종목별 spark 스냅숏 주기 = 10분** (spark 회차 432 / 비-spark 432, 회차당 호출 75회=5.25s)
- 동일 예산: 요청/회차 {'A': 220.0, 'C': 220.0, 'D70b': 220.0, 'D70c': 220.0}
- D70c 설계: 연구60(신선도 예약 60슬롯) → spark 검증대기(FIFO) → Hot70 → 전종목 순환
- D70b 검증: 후보 71 → 검증 71 / 미검증 0 · 버킷 {'verified_pre_onset': 37, 'late': 5, 'no_event': 29} · 지연 중앙 0.0s / p90 4500.0s / 최대 7500s · 1분내 0.6197 · 15분내 0.6901 · 회차 최대 대기 14건 · 대기 있는 회차 234
- D70c 검증: 후보 77 → 검증 77 / 미검증 0 · 버킷 {'verified_pre_onset': 46, 'late': 0, 'no_event': 31} · 지연 중앙 0.0s / p90 0.0s / 최대 0s · 1분내 1.0 · 15분내 1.0 · 회차 최대 대기 12건 · 대기 있는 회차 55

**판단**
- D70c 는 D70b 와 요청·슬롯·spark 호출이 같고 **순서만** 바꿨다. 그 결과 엄격 지표(watch 사전포착 ∩ 사건 전 차트검증)가 19 → 21 로 늘고, 검증 p90 이 4500.0s → 0.0s, late 검증 5건 → 0건이 됐다.
- 희생은 순환 슬롯 33개(전체 46673의 0.071%)이고, 전종목 순환주기·심볼 최대간격은 140.0분·8400s 로 D70b 와 같다.
- 차트만 보면 C 가 사전포착 19/44 로 가장 높지만, 검증 채널이 없고 순환주기가 145.0분이다. A 는 순환주기 95.0분으로 가장 빠르지만 검증 채널이 없다.
- 한계: D70c 의 이득은 spark 종목별 10분 스냅숏 위에 서 있다. 10분 사이에 시작·종료되는 급등은 watch 가 못 보고, 그 경우 차트 순환만이 유일한 경로다.
- **권고**: 다음 큐 개정 때 D70b 대신 D70c 를 검토할 근거는 충분하다(같은 예산·같은 순환주기·검증 지연 제거). 다만 이는 운영 수집 순서 변경이므로 이번 회차에는 **적용하지 않았다** — 사용자 승인 후 별도 반영이다.
- 43차 평가기(q2) 동일 창 재실행 대조: `same_window=True` · {'A': {'q2': 17, 'p44': 17, 'equal': True}, 'C': {'q2': 19, 'p44': 19, 'equal': True}, 'D70b': {'q2': 16, 'p44': 16, 'equal': True}, 'D70b_watch': {'q2': 22, 'p44': 22, 'equal': True}} → **all_equal=True**

## 2. P1-3 — 모델 A(급등확률) vs 모델 B(체결·순경제)
### 2.1 모델 A 파일럿 판넬
- 행 196221 · 양성 681 (양성률 0.003471) · 특징 16개 · 구간 ['2026-11-18 23:34:00', '2026-11-21 06:04:00']
- 미래(OOS) 행 수: **0** — 아직 0이므로 OOS 성능 주장은 하지 않는다.
- 593행(trade_economics 2026-11-21)은 **급등예측 주 학습셋으로 부족**하다. 그래서 모델 A 는 3일 전 종목 5분 판넬(196221행)로 따로 만들었고, 모델 B 는 455 전진 청산행으로 **배선 검증만** 했다.

| 모델 | AP | ROC-AUC | Brier | ECE | AP 95% CI(클러스터 부트스트랩) |
|---|---|---|---|---|---|
| rule | 0.036437 | 0.441865 | None | None | 0.01446 ~ 0.065602 |
| logistic | 0.169308 | 0.873211 | 0.035176 | 0.08998 | 0.059707 ~ 0.274695 |
| lightgbm | 0.155299 | 0.852366 | 0.026018 | 0.03865 | 0.060786 ~ 0.26777 |

지평별(같은 점수, 다른 라벨) AP:

| 모델 | 5분 | 15분 | 30분 | 60분 |
|---|---|---|---|---|
| rule | 0.050021 | 0.029454 | 0.050024 | 0.036437 |
| logistic | 0.080196 | 0.154682 | 0.183088 | 0.169308 |
| lightgbm | 0.055061 | 0.139908 | 0.166363 | 0.155299 |

동일 알림 수(matched K) 비교:

| fold | 규칙 알림 K | 규칙 precision | 로지스틱 precision | LightGBM precision | LGBM 사건 recall |
|---|---|---|---|---|---|
| 1 | 28 | 0.428571 | 0.75 | 0.535714 | 0.0227 |
| 2 | 25 | 0.24 | 0.32 | 0.2 | 0.0 |

기존 트리거 대비 고유 사건 포착:
- fold 1: 규칙 1 · 로지스틱 1 · LightGBM 1 · LGBM만 잡은 사건 [] · Jaccard(LGBM,규칙) 1.0
- fold 2: 규칙 0 · 로지스틱 0 · LightGBM 0 · LGBM만 잡은 사건 [] · Jaccard(LGBM,규칙) 0.0
- 규칙 리드타임(사건 기준): n=15 · 중앙 180.0s · p90 3300.0s · 양수 리드 9

### 2.2 모델 B — 593행·−117.91%의 정체
- CSV 593행 / closed 481 / 전진 closed 455
- **−117.91%는 455건 순손익의 단순 합**이다. 같은 455건을 순차 복리로 계산하면 **-72.75%** (겹치는 보유·중복노출 2건 때문에 복리도 엄밀한 포트폴리오 수익률이 아니다).
- 평균 -0.259% · 승률 42.64% · 평균 이익 1.564% / 평균 손실 -1.614% · 왕복비용 중앙 0.1% · execution_price_estimated 48건
- 청산 관측 분해: {"confirmed_real_exit": {"n": 283, "sum_net": -114.137, "mean_net": -0.403}, "no_trade": {"n": 172, "sum_net": -3.769, "mean_net": -0.022}, "other": {"n": 0, "sum_net": null, "mean_net": null}}
- 무체결(no_fill) 31건 (0.0523) — 체결 불가 자체가 리스크다.
- 모델 B 테스트: {"train": {"n": 375, "pos": 165}, "test": {"n": 72, "pos": 26, "base_rate": 0.3611}, "auc_logistic": 0.5569, "auc_lightgbm": 0.2977, "brier_lightgbm": 0.3477, "p_win_mean": 0.295}
- 판단: 테스트 72행 규모다 — 성능 주장 근거가 아니라 파이프라인 배선 검증용이다. 593행 전체가 급등예측 주 학습셋으로 부족하다는 판단은 그대로다.

## 3. P1-1 — 미래 독립평가 사전등록
- 탐색 데이터 컷오프 **2026-11-21T10:35:00+09:00** / 평가 시작 **2026-11-21T11:00:00+09:00**
- 최소 평가: {'days': 30, 'events': 200}
- 채택 규칙: LightGBM 채택은 ① AP 의 클러스터 부트스트랩 95% CI 하한 > 규칙 AP 이고 ② 동일 알림 수 K 에서 precision 이 규칙보다 높고 ③ 사건 recall 이 규칙 이상일 때만.
- 정지 규칙: 미래 구간에서 규칙 대비 precision 이 5%p 이상 악화되고 CI 가 0을 배제하면 즉시 중단.

| # | 차원 | 정의 | 구현 | 파일럿 실측 |
|---|---|---|---|---|
| 1 | 새 미래 구간만 사용 | as_of_ts ≥ evaluation_start(2026-11-21 11:00 KST) 행만 OOS 로 인정. 탐색 구간(≤ 10:35)은 pilot/explored 로만 남긴다. | shadow_research.model_a_predictions.split_tag='oos_future' + DB 트리거 trg_oos_future_guard(사전 시각 INSERT 거부) | as_of 스캔에서 미래 구간 행 0개(아직 없음) |
| 2 | 5/15/30/60분 지평 | 같은 decision 시각에서 5·15·30·60분 지평의 라벨(지평 내 고가 ≥ 종가×1.05)을 따로 만들어 같은 점수로 채점한다. 지평별 알림 예산은 동일 K. | model_a_predictions.horizon_min ∈ {5,15,30,60} + horizon_summary(4지평 AP/ROC/양성률) | {"rule": {"5m": 0.050021, "15m": 0.029454, "30m": 0.050024, "60m": 0.036437}, "logistic": {"5m": 0.080196, "15m": 0.154682, "30m": 0.183088, "60m": 0.169308}, "lightgbm": {"5m": 0.055061, "15m": 0.139908, "30m": 0.166363, "60m": 0.155299}} |
| 3 | 동일 알림 수·동일 유니버스 | 비교는 fold 별 규칙 알림 수 K 로 상위 K개를 잘라 precision/recall 을 비교한다. 유니버스는 같은 (시장·날짜·유동성 하한) 통과 종목으로 고정. | matched_alert[fold][model] / panel valid 마스크(가격≥1, 거래량>0, f_ret_5m·f_ret_60m 유한 + 나머지 학습fold 중앙값 대체) | [{"fold": 1, "K": 28, "rule": 0.428571, "logistic": 0.75, "lightgbm": 0.535714}, {"fold": 2, "K": 25, "rule": 0.24, "logistic": 0.32, "lightgbm": 0.2}] |
| 4 | precision/alert · 사건 recall | precision/alert = 알림 행 중 60분 내 +5% 발생 비율. 사건 recall = 사건 시작 전 60분 내 알림이 있었던 사건 비율(사건 단위). | _event_recall() + calibration/정밀도 표 | {"rule_precision": [[1, 0.428571], [2, 0.24]], "lead": {"n": 15, "median_s": 180.0, "p90_s": 3300.0, "positive_lead_n": 9}} |
| 5 | 급등 전 리드타임 | captured 사건마다 (사건 close_ts − 첫 알림 as_of) 초. 중앙·p90·양수 리드 비율을 낸다. | lead_time{median_s,p90_s,positive_lead_n} | {"n": 15, "median_s": 180.0, "p90_s": 3300.0, "positive_lead_n": 9} |
| 6 | Calibration · PR-AUC(AP) · ROC-AUC | AP·ROC-AUC·Brier·10구간 ECE 를 fold 통합 OOF 로 계산. 규칙은 확률이 아니므로 임계값 성능으로만 비교. | ap_score()/roc_auc()/calibration() | {"rule": {"ap": 0.036437, "roc_auc": 0.441865, "ece": null, "brier": null, "ap_ci": [0.01446, 0.065602], "positives": 511}, "logistic": {"ap": 0.169308, "roc_auc": 0.873211, "ece": 0.08998, "brier": 0.035176, "ap_ci": [0.059707, 0.274695], "positives": 511}, "… |
| 7 | 실제 수신 지연·거래비용 | 결정 시각은 recv_ts 기준. 비용은 실제 원장 roundtrip_cost_pct(이번 표본 중앙 0.1%) + 실측 진입 슬리피지를 차감한 순수익으로 채점. | trade_economics CSV(roundtrip_cost_pct, net_pnl) + bar_receipts 수신 지연 | {"roundtrip_cost_median_measured": 0.1, "slippage_source": "forward_trades_*.json 실측"} |
| 8 | 날짜/종목 클러스터 부트스트랩 CI | 클러스터 = (날짜, 종목). 10,000회 재표본, AP·precision@K 의 95% CI. 점수 정렬 고정 + 다중도 가중 누적으로 계산. | _cluster_bootstrap_ci() | [0.060786, 0.26777] |
| 9 | 시장별 vs 통합 모델 | 시장별 모델(UP/KR/US)과 통합 모델을 같은 알림 예산으로 비교. 시장별 표본이 최소 사건 200건에 못 미치면 통합을 기본으로 하고 시장별은 참고로만. | model_a_predictions.market + pooled 비교(같은 알림 K, 시장 라벨 고정) | 이번 파일럿은 US 단일 창이라 pooled == US 다. UP/KR 창을 붙여야 시장별 vs 통합 비교가 성립한다(프로토콜은 3시장 병렬 로깅 전제). |
| 10 | 기존 트리거 대비 고유 사건 포착 | 기존 규칙 알림이 잡지 못한 사건을 모델이 잡은 비율(고유 포착)과 Jaccard 를 낸다. | unique_capture(): 모델별 사건ID 집합의 차집합·Jaccard | [{"fold": 1, "lgbm_only": [], "jaccard": 1.0}, {"fold": 2, "lgbm_only": [], "jaccard": 0.0}] |

## 4. Shadow DB
- 파일 `<WORKSPACE>/research/.p44_shadow/shadow_research.db` · 503808 bytes · integrity `ok`
- 병렬 로깅(같은 as_of_ts·같은 종목): [{'as_of_ts': '2026-11-21 05:59:00', 'models': 3, 'rows': 1200, 'symbols': 400, 'all_three': True}]
- 세 모델 종목집합 동일: True · {'rule': 400, 'logistic': 400, 'lightgbm': 400}
- 가드 실측 — OOS 과거행 거부: True / 라이브 주문 결정 거부: True
- rows: {'access_control': 6, 'combined_decisions': 400, 'meta': 3, 'model_a_predictions': 1200, 'model_b_scores': 455, 'protocol': 3, 'shadow_runs': 13, 'sqlite_sequence': 2}
- 접근제어: {'live_trading_blocked': '1', 'live_order_allowed': '0', 'live_db_access': 'read_only_mode_ro', 'live_trading_code_path': 'none — this DB is never read by any scheduled action', 'purpose': 'research shadow only', 'paths_forbidden': '<WORKSPACE>/scheduled-actions'}

## 5. P2 — AI 0콜 파이썬 배치
- 1회차(label_maturation_mechanics): runtime 4.892s · CPU 2.741s · peak RSS 46.3MB (VmHWM(/proc/self/status)) · AI콜 0 · 라벨성숙 400 · 재학습 생략 True
- 2회차(steady_state): runtime 4.668s · CPU 2.737s · peak RSS 45.6MB (VmHWM(/proc/self/status)) · AI콜 0 · 라벨성숙 0 · 재학습 생략 True
- 3회차(steady_state): runtime 4.649s · CPU 2.591s · peak RSS 45.5MB (VmHWM(/proc/self/status)) · AI콜 0 · 라벨성숙 0 · 재학습 생략 True
- 라벨 성숙 경로 실측: True · 정상상태 재학습 생략: True
- 재학습 실행 분기: OOS 라벨이 아직 0 이라 실행 분기는 타지 않았다(미래 구간이 쌓이면 발동).
- 격리(live_db): sqlite mode=ro (URI file:...?mode=ro)
- 격리(writes): research/.p44_shadow/ only (batch_state.json, failure_ledger.jsonl)
- 격리(no_network): 배치 경로에 urllib/requests 호출 없음
- 격리(no_budget): scheduled-actions/ 예산·큐 코드를 읽지도 쓰지도 않는다

## 6. 경계·한계
- 실행 중 라이브 파일 변경 1건: ['scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db-shm']
- 실행 중 바뀐 라이브 파일은 업비트 수집·전진검증 채점, 한국장 재탐색·리포트, POSID 감시 등 라이브 예약 액션 자신의 산출물이다(각자 주기로 실행). 내 프로세스는 라이브 DB 를 mode=ro 로만 열었고(쓰기 거부 실측), 쓰기 경로는 research/.p44_shadow·evaluation_summaries·reports·test_results 로 한정된다(정적 검사).
- 라이브 DB 읽기전용 실측: us_1m.db=차단, upbit_1m.db=차단, kr_1m.db=차단
- P1-1 은 프로토콜·로깅 구조 검증까지다. 미래 OOS 행이 0이므로 모델 채택 근거는 아직 없다.
- 모델 A 파일럿은 3일 창 안의 시간순 expanding 2-fold(50%·75% 분할) 이며, 같은 기간을 탐색한 특징이라 OOS 가 아니다.
- 모델 B 는 455 전진 청산행으로 학습·평가 표본이 작아 성능 주장에 쓰지 않는다.
- D70c 는 시뮬레이션이다. 운영 큐·예산·Hot 상한을 바꾸지 않았다.
- 스파크는 봉별 OHLC·거래량이 없어 차트 검증을 대체하지 못한다.
- D70b 검증후보 71 vs D70c 77 — 미검증 대기 중인 종목은 30분 재경보가 억제되어 D70b 쪽 후보 기록이 적다. 비교는 같은 watch 채널의 '사건 전 검증' 수로 한다.

## 7. 산출물·해시
- summary_body_sha1: `3c730a0732f099fbccb849a16d20a89bf8fc3919`
- shadow_db: `research/.p44_shadow/shadow_research.db sha1=5e7ea1b73783ba0a8f25e14882f44dfead27ce58`
- protocol_freeze: `f14ff8da843d1497d53a0d1df22c6b9b9531d398`
- evaluation_summary: `research/evaluation_summaries/gpt_44th_track_b_20261121.json`

