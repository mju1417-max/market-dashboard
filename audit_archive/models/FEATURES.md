# 피처(특징 변수) 사전

피처는 두 층으로 나뉜다.

1. **캐논 18피처** — `market_common.FEATURE_NAMES` (3시장 공통, P108·P118~P121·P123이 공유)
2. **N계열 16피처** — `panel39_common.NFEAT_NAMES` (구조·유동성 특징)
3. 위 둘을 합친 **34피처**가 P108 m1 창(`features: 34`)과 P123의 기본 벡터다.

## 캐논 18 (`FEATURE_NAMES`)

| # | 이름 | 뜻 |
| --- | --- | --- |
| 1 | `ret5` | 5분 수익률 |
| 2 | `ret15` | 15분 수익률 |
| 3 | `ret30` | 30분 수익률 |
| 4 | `ret60` | 60분 수익률 |
| 5 | `z_ret5` | 5분 수익률의 종목 내 z점수 |
| 6 | `z_ret15` | 15분 수익률 z점수 |
| 7 | `pct5m` | 5분 등락률(분모 정규화) |
| 8 | `vol_ratio` | 현재 거래량 / 기대 거래량 |
| 9 | `z_vol` | 거래량 z점수 |
| 10 | `vcontract` | 거래량 수축 정도 |
| 11 | `range_pos` | 당일 레인지 내 위치(0=저점, 1=고점) |
| 12 | `dist_high60` | 60분 고점 대비 위치(≤0) |
| 13 | `log_tv60` | 60분 거래대금 로그 |
| 14 | `ret_from_open` | 세션 시가 대비 수익률 |
| 15 | `up_frac` | 최근 봉 중 양봉 비율 |
| 16 | `tv5_share` | 5분 거래대금이 60분에서 차지하는 비중 |
| 17 | `prior15` | 직전 15분 누적 수익률 |
| 18 | `ret1_sum5` | 1분 수익률 5개 합(미세 모멘텀) |

## N계열 16 (`NFEAT_NAMES`)

| 이름 | 뜻 |
| --- | --- |
| `n1_atr_ratio` | ATR 대비 가격 |
| `n1_atr_expand` | ATR 확장 비율 |
| `n2_price_per_turnover` | 거래대금 1원당 가격(유동성) |
| `n3_tv_persist` | 거래대금 지속성 |
| `n4_tv_accel` | 거래대금 가속 |
| `n5_compress_frac` | 변동성 압축 정도 |
| `n6_trend_pos` | 추세 내 위치 |
| `n6_trend_align` | 다중 기간 추세 정렬 |
| `n7_breadth30` | 최근 30봉 상승 비율(시장 폭) |
| `n7_breadth_delta` | 시장 폭 변화 |
| `n8_open30` | 시가 후 30분 위치 |
| `n8_close30` | 종가 전 30분 위치 |
| `n9_log_tv60` | 60분 거래대금 로그(중복 스케일) |
| `n9_amihud` | Amihud 비유동성 |
| `h3_clv_w15` | CLV 가중 15봉 |
| `h3_clv_sum5` | CLV 합 5봉 |

## P1·P2 전진 Shadow가 쓰는 34피처 벡터 (앞 12개)

`f_ret_5m(0)`, `f_ret_15m(1)`, `f_ret_30m(2)`, `f_ret_60m(3)`, `f_range_5m(4)`, `f_range_15m(5)`,
`f_range_60m(6)`, `f_rvol_15m(7)`, `f_tv_accel(8)`, `f_z_vol_5m(9)`, `f_intraday_pos(10)`, `f_dist_day_high(11)` …
전체는 `src/research/p54_track_b_precursor_chasing.py`의 `BASE_FEATURES + DERIVED_FEATURES + ASOF_FEATURES`.

## P123 표현식 문법

- 단항: `neg`, `abs`, `log1p_abs`, `sign` / 이항: `add`, `sub`, `mul`, `div`, `max`, `min`
- `x1`~`xN`은 피처 인덱스(위 벡터). `l1a` = `log1p(abs(·))`, `ssq` = 부호보존 제곱.
- 트리 최대 노드·깊이 제한 (`MAX_NODES`, `MAX_DEPTH`), 4세대 진화(POP 80) — `level3_expr_gp.py`.
- 승격 수식 원문은 `research/evaluation_summaries/p123_v2_run_20261201/ledger.jsonl`과 `strategies/p108_promotions.json`.

## 학습 데이터셋 (P118·P119·P120·P123)

| 데이터셋 | 원본 | 크기 | 구간 | 라벨 |
| --- | --- | --- | --- | --- |
| P118 일봉 | `research/.p118/daily_bars.db` bars 634,554 · symbols 1,059 | 67.0 MB | 1~3년 3시장 | 향후 10일 +5% 도달 |
| P119 1시간봉 | `research/.p119/bars.db` bars 5,719,590 · symbols 1,849 | 383.7 MB | 3시장 1시간봉 | 48~72시간 +5% |
| P120 신경망 | `research/.p120/train_daily_KR.json` 등 + walk-forward npz | 수 MB | P118/P119 파생 | 동일 |
| P123 GP | P119 1시간봉 파생 패널 | — | KR/US/UP | 조건부 필터(상위 수익 구간) |

`.npz` 피처셋 실측 형상은 `models/ARTIFACTS_INDEX.json` 참조(예: P118 feat_UP 107MB).
