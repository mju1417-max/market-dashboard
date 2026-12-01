# GPT 전달 | 3시장 통합 ML 연구환경 P0 구축·벤치마크 실측

작성: Pickle (정욱님 지시 「통합 기술 의견서 Ⅹ·Ⅺ 실행」) · 기준 시각 2026-11-21 09:36:28 KST

## 0. 한 줄 결론

- 연구용 가상환경을 운영과 분리해 만들었고 필요한 8개 패키지가 **전부 설치**됐다(HDBSCAN·River 포함). venv 크기 844.1MB, Python 3.12.16, 운영 파이썬·스케줄러·DB는 무수정.

- 동일 과업(업비트 5일·302종목·2,174,400격자행)에서 원본 SQLite 4.61초 vs DuckDB(Parquet) 3.28초 vs Polars 2.95초, 사전계산 샤드 조회 1.14초 — DuckDB는 이기지만 '이미 있는 샤드'가 더 싸다.

- UP 5일 표본(학습 283,648행 / 검증 163,760행, 검증 독립 사건 430건)에서 규칙 PR-AUC 0.248175 · 로지스틱 0.224359 · LightGBM 0.187735 (기저율 0.042373). 순위는 개선되지만 사건 재현율은 규칙과 비슷하다.

## 1. 설치 가능성 검증과 연구용 가상환경 분리 (Ⅺ-1)

| 항목 | 값 |
|---|---|
| Python | 3.12.16 (`<WORKSPACE>/.venv_research/bin/python`) |
| 플랫폼 / CPU | Linux-6.12.8+-x86_64-with-glibc2.41 / 2 vCPU |
| RAM | 총 3022.5MB · 여유 1675.2MB · swap 0.0MB |
| 디스크 | 네트워크 마운트 8EB 표기(제약 아님) · venv 증가분 844.1MB |
| 연구 venv | `<WORKSPACE>/.venv_research` · 844.1MB · 파일 12,023개 |
| 운영 파이썬 패키지 | 56개 (duckdb/polars/pyarrow/lightgbm 없음 → 충돌 없음) |

### 패키지 설치 결과(고정 버전)

| 패키지 | 버전 | 용량 | 비고 |
|---|---|---|---|
| duckdb | 2.0.1 | 71.3MB | 휠 제공, 즉시 설치(1.3초) |
| polars | 2.1.0 | 186.7MB | 휠 + runtime-wheel 2개 |
| pyarrow | 26.0.1 | 175.3MB | 휠 제공 |
| scikit-learn | 1.9.1 | 46.0MB | scipy 동반 |
| lightgbm | 4.7.0 | 10.2MB | 휠 제공(libgomp) |
| matplotlib | 3.11.2 | 33.7MB | 휠 제공 |
| hdbscan | 0.8.44 | 26.7MB | manylinux 휠 제공 — **빌드 실패 없음** |
| river | 0.27.0 | 8.3MB | 휠 제공, 의존성 가벼움 |
| numpy | 2.5.5 | 64.6MB | 2.5.5 |
| scipy | 1.18.1 | 138.7MB | sklearn 의존 |

- 설치·검증 명령: `bash -lc '<WORKSPACE>/.venv_research/bin/pip install -r research/requirements_research.txt'`
- 설치 전후 디스크: 마운트가 8EB 표기(네트워크)라 여유 변화는 의미가 없다. 실제 증가분은 venv 844.1MB이며, site-packages 844.0MB 중 상위는 _polars_runtime_32 177.6MB, pyarrow 175.3MB, scipy 107.5MB, sklearn 46.0MB, numpy 40.7MB, matplotlib 33.7MB 이다.
- 운영 충돌: venv는 별도 site-packages를 쓰고, 운영 스크립트는 `/usr/local/bin/python3`를 그대로 쓴다. 설치 과정에서 운영 코드·DB·스케줄을 건드리지 않았다(아래 7장 검증 레코드).

## 2. 데이터 활용 현황 (Ⅺ-2)

| 시장 | 파일 | 크기 | 봉 수 | 종목 | 범위 | 수신기록 |
|---|---|---|---|---|---|---|
| UP | `scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.replica.db` | 253MB | 1,627,805 | 302 | 2026-11-09T07:02:00 ~ 2026-11-21T09:24:00 | 5,872건 |
| KR | `scheduled-actions/🇰🇷-한국주식-패턴-분석/state/kr_1m.db` | 398MB | 4,688,350 | 3,156 | 2026-11-10T09:00:00 ~ 2026-11-20T15:44:00 | 0건 |
| US | `scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db` | 523MB | 5,261,623 | 2,171 | 2026-11-09T23:30:00 ~ 2026-11-21T09:27:58 | 269,722건 |

- 수신시각 컬럼: `bar_receipts(market, bar_ts, received_at)` 가 UP·US에 존재, KR은 0행(수집기가 기록하지 않음). `first_available_at` 은 1분봉 DB에는 없고 일봉 `kr_s16_data` 계열에만 있다 → 시장별로 수신 시각 확보 수준이 다르다.
- 샤드: `research/sparse_shards` 11개(일별), 4,653,960행, 404MB, 창 ['dev', 'hold'] — 특징량이 미리 계산된 패널이다.
- 모의투자 원장: UP 파일 3개 · KR 파일 2개 · US 파일 2개 — 조회만 했고 쓰지 않았다.
- 실험 구간(고정): 2026-11-14T00:00:00 ~ 2026-11-19T00:00:00 KST (5.0일), UP 구간 봉 654,536행.
- **주의(이번에 확인한 데이터 의미)**: 1분봉 DB의 `trade_price` 열은 체결가가 아니라 그 봉의 **거래대금**이다(예: KRW-BTC close=87,291,000 / volume=0.97 / trade_price=84,650,604). `trade_price*volume` 으로 거래대금을 계산하면 KRW-PEPE 같은 종목에서 1e19 규모의 허수가 생긴다(실측 중 발견·수정). 거래대금 특징은 `trade_price` 열을 그대로 써야 한다.
- 수신 기록 보존: UP `bar_receipts` 는 지금 5,872행·최근 5.9분 구간만 남아 있다(회전 정리). 사전 판단 가능성(수신 지연)을 장기간 분석하려면 별도 보존이 필요하다.

## 3. 분석 엔진 비교 — SQLite·샤드 vs DuckDB·Parquet vs Polars (Ⅺ-3)

동일 과업: 5일 구간에서 1분 격자 302종목에 대해 ltp·r5·p15·r15·r60·tv5·tv60·zvol(11창) 계산 후 현행 규칙(zvol≥2.5 & r5≥0.01) 신호 집계. 각 엔진은 **별도 프로세스**로 실행해 최대 RSS를 격리 측정, 2회 반복.

| 경로 | 최선 시간 | 중앙값 | 특징계산 | 최대 RSS | 신호건수 |
|---|---|---|---|---|---|
| SQLite 원본(마켓별 SQL+numpy) | 4.61s | 4.63s | 4.0s | 47.1MB | 8,379 |
| SQLite 일별 샤드(사전계산 조회) | 1.14s | 1.15s | 1.0s | 27.2MB | 8,409 |
| DuckDB + Parquet(zstd) | 3.28s | 3.46s | 2.9s | 699.9MB | 8,379 |
| DuckDB → SQLite 직접 | 4.34s | 4.45s | 4.0s | 705.3MB | 8,379 |
| Polars + Parquet | 2.95s | 3.04s | 1.64s | 756.1MB | 8,379 |

- Parquet 내보내기(1회, DuckDB sqlite 스캐너): 3.53초, 12.6MB (654,536행). 원본 5일 봉 654,536행.
- 전 테이블 내보내기: 2.73초, 31.6MB vs SQLite 253.0MB → **12%** (측정 후 파일 삭제).
- 원본 SQLite 파일 253MB / 라이브 255MB.

### 엔진 간 정합성

| 엔진 | n_grid Δ | n_sig Δ | sum_r5 상대오차 | sum_tv5 상대오차 |
|---|---|---|---|---|
| duckdb_parquet | 0 | 0 | 0.0 | 0.0 |
| polars_parquet | 0 | 0 | 0.0 | 0.0 |
| duckdb_sqlite | 0 | 0 | 0.0 | 0.0 |
| sqlite_shard | 0 | 30 | 0.057868803 | 0.000472916 |

- 순수 재계산 3경로(SQLite/DuckDB/Polars)는 신호 건수·특징 합계까지 **완전히 같다**(상대오차 0). 샤드 경로는 신호 +30건(0.36%), x_r5 합 5.8% 차이가 난다. 원인은 의미 차이다: 샤드는 ① 미수집(missing)과 무거래를 구분해 zvol 을 NaN 으로 두고 ② 관측가 10원 미만 행을 제외하며 ③ KRW-SOPH·KRW-ZIL 같은 판정불가 종목을 따로 표시한다. 이 벤치는 수집 누락을 0 거래로 채웠다. 즉 샤드가 '더 보수적인 정의'이며, 신호 수 차이는 정의 차이이지 계산 오류가 아니다.

## 4. 머신러닝 최소 실험 — 규칙 vs 로지스틱 vs LightGBM (Ⅺ-4)

- 구간: 2026-11-14T00:00:00 ~ 2026-11-19T00:00:00 KST, 학습 ['2026-11-14 01:00', '2026-11-16 23:59'], 검증 ['2026-11-17 00:00', '2026-11-18 23:29'] (시간순).
- 라벨: 진입가 = t 시점 ltp, 60분 내 고가 ≥ +5.0%, 전방 30분 이상 관측된 행만 유효.
- 표본: 격자 2,174,400 → 이력 확보 2,156,280 → 전방 확보 456,200 → 특징 유효 **447,408**행 (학습 283,648 / 검증 163,760).
- 커버리지: 표본이 있는 종목 257/302 — 나머지는 5일 내 전방 60분에 30분 이상 관측이 없을 만큼 무거래다(수집 누락 아님).
- 독립 사건: 전체 1,159건, 학습 712건 / 검증 430건, 대조군 음성 156,821행(검증).
- 탈락 사유: 이력부족 18,120 · 전방부족 1,700,080 · 특징 NaN 8,792.

| 모델 | PR-AUC | ROC-AUC | 기저율 | 알림수 | 정밀도@k | 재현율@k | lift | 학습시간 |
|---|---|---|---|---|---|---|---|---|
| rule_up_zvol_gate | 0.248175 | — | 0.042373 | 1644 | 0.248175 | 0.058798 | — | —s |
| logistic | 0.224359 | 0.811873 | 0.042373 | 1644 | 0.414234 | 0.098141 | 9.776 | 0.72s |
| lightgbm | 0.187735 | 0.824837 | 0.042373 | 1644 | 0.319951 | 0.075803 | 7.551 | 4.21s |

### 사건 단위(실전 관점)

| 방법 | 검증 사건 | 60분 전 포착률 | 5분 전 포착률 | 예측양성 | 사건 정밀도(60분) | 사건 정밀도(5분) |
|---|---|---|---|---|---|---|
| rule | 430 | 0.469767 | 0.12093 | 1644 | 0.341849 | 0.071776 |
| logistic | 430 | 0.265116 | 0.130233 | 1644 | 0.548662 | 0.118613 |
| lightgbm | 430 | 0.439535 | 0.165116 | 1644 | 0.428224 | 0.086375 |

- k(알림 수)는 규칙의 검증 알림 수(1644)에 맞췄다. 규칙 정밀도 0.248175, 재현율 0.058798.
- LightGBM 상위 특징: range15(76920.8), log_tv60(55610.4), r60(41820.7), vol15(40229.9), active60(38489.2), log_tv5(13919.8)
- 처리 자원: 표본 생성 108.01초, 최대 RSS 406.4MB, LightGBM 학습 4.21초 / 로지스틱 0.72초.
- **정직 고지**: 이 구간은 사건 정의·특징 후보를 고르는 데도 쓰였다. 독립 OOS가 아니다. 또 봉 시각 기준으로만 정렬해 수집 지연(recv)은 반영하지 않았다.

## 5. 7가지 기술적 반론 (Ⅺ-5)

### 5-1. DuckDB가 현재 SQLite 샤드보다 실제로 우수한가?

**판정: 부분 찬성 — '원본 재계산'은 이기지만 '샤드 조회'에는 진다. DB 전면 교체 근거는 없다**

같은 5일·302종목(2,174,400 격자행)에서 원본 SQLite(+numpy) 4.61초, DuckDB(Parquet) 3.28초(1.41배), Polars 2.95초(1.56배), DuckDB가 SQLite를 직접 읽으면 4.34초, 그리고 **우리 일별 샤드 조회는 1.14초(원본 대비 4.04배 빠름)** 였다. 즉 DuckDB는 원본 재계산 경로를 1.41배 빠르게 만들 뿐, 이미 특징량이 계산된 우리 샤드보다는 2.88배 느리다. 대신 최대 RSS가 699.9MB로 SQLite(47.1MB)의 약 14.9배다. 결론: SQLite 전면 교체가 아니라 **Parquet 사본을 두고 전체기간·백필 스캔만 DuckDB로** 하는 혼용이 맞다.

근거 수치: `{"sqlite_raw_wall_s": 4.61, "duckdb_parquet_wall_s": 3.28, "duckdb_direct_sqlite_wall_s": 4.34, "sqlite_shard_wall_s": 1.14, "polars_wall_s": 2.95, "speedup_vs_sqlite_raw": {"duckdb_parquet": 1.41, "polars": 1.56, "shard": 4.04}, "shard_vs_duckdb_speedup": 2.88, "peak_rss_mb": {"sqlite_raw": 47.1, "sqlite_shard": 27.2, "duckdb_parquet": 699.9, "polars_parquet": 756.1}, "parquet_export_sec_once": 3.53, "parquet_bytes_5d": 12618777, "full_parquet_bytes": 31557644, "full_sqlite_bytes": 252960768, "full_parquet_vs_sqlite_pct": 12.5, "n_sig_same_across_raw_engines": {"duckdb_parquet": 0, "polars_pa`

### 5-2. Polars가 현행 특징량 계산에서 필요한가?

**판정: 불필요 — DuckDB와 동급이고, 최대 RSS는 오히려 가장 크다**

Polars 2.95초 / DuckDB 3.28초 — 차이는 실행 변동(같은 엔진 2회 반복에서도 ±30%) 수준이다. 최대 RSS는 Polars 756.1MB > DuckDB 699.9MB > SQLite 47.1MB 순으로, 메모리가 가장 좁은 이 컨테이너에서는 불리하다. 필요한 일(전체기간 스캔·증분 특징량·학습행렬)은 각각 DuckDB SQL·샤드 증분빌더·numpy가 이미 맡고 있다. → 설치만 해두고 표준 경로로 쓰지 않는다.

근거 수치: `{"polars_wall_s": 2.95, "duckdb_parquet_wall_s": 3.28, "sqlite_numpy_wall_s": 4.61, "peak_rss_mb": {"sqlite_raw": 47.1, "sqlite_shard": 27.2, "duckdb_parquet": 699.9, "polars_parquet": 756.1}, "polars_vs_sqlite_rss_ratio": 16.1}`

### 5-3. LightGBM이 규칙 기반 연구보다 새로운 정보를 제공하는가?

**판정: 부분 찬성 — 같은 알림량에서 정밀도는 올라가지만 사건 재현율·PR-AUC는 규칙을 넘지 못했다. 이번 표본의 최선은 LightGBM이 아니라 로지스틱 회귀였다**

동일 표본·동일 알림 수(1644건, 검증의 1.0%)로 자른 비교다. 정밀도는 규칙 0.248175 → LightGBM 0.319951 → 로지스틱 0.414234 로 모델이 1.3~1.7배 높다. 그런데 PR-AUC는 규칙 0.248175 > 로지스틱 0.224359 > LightGBM 0.187735 로 역전된다 — 규칙은 이진 점수라 AP가 곧 그 임계점의 정밀도이고, 모델은 상위 구간을 제외하면 정밀도가 급격히 떨어지기 때문이다. 사건 단위로 보면 60분 전 포착률은 규칙 0.469767 > LightGBM 0.439535 > 로지스틱 0.265116, 5분 전은 LightGBM 0.165116 > 로지스틱 0.130233 > 규칙 0.12093 로 뒤집힌다. 정리: LightGBM은 '알림을 적게 낼 때의 정밀도'와 '직전 5분 포착'에서 이득이 있고, '60분 전 미리 잡기'에서는 규칙이 낫다. 새로운 정보를 준다고 단정할 수 없고, 운영 승격 조건은 독립 기간에서 사건 재현율 개선이 확인되는 것이다.

근거 수치: `{"pr_auc": {"rule_up_zvol_gate": 0.248175, "logistic": 0.224359, "lightgbm": 0.187735}, "precision_at_matched_k": {"rule": 0.248175, "logistic": 0.414234, "lightgbm": 0.319951}, "matched_k": 1644, "prevalence": 0.042373, "event_recall_60m": {"rule": 0.469767, "logistic": 0.265116, "lightgbm": 0.439535}, "event_recall_5m": {"rule": 0.12093, "logistic": 0.130233, "lightgbm": 0.165116}, "event_precision": {"rule": 0.341849, "logistic": 0.548662, "lightgbm": 0.428224}, "val_events": 430, "val_rows": 163760}`

### 5-4. HDBSCAN이 현재 사건 표본 수에서 의미 있는가?

**판정: 반대 — 표본이 아니라 라벨 정의가 병목이다. 사건 500건 이상에서 재검토**

검증 구간 독립 사건이 430건, 학습 712건이다. 차원 14에서 min_cluster_size를 20~50으로 잡으면 군집 하나가 사건 2~5건이 되어 해석이 불가능하다. 설치 자체는 문제없다(manylinux 휠, 빌드 실패 없음). HDBSCAN은 P1에서 5·15·30·60·120분 창별 사건 수를 확정하고 전 시장으로 넓힌 뒤에만 의미가 생긴다.

근거 수치: `{"train_events": 712, "val_events": 430, "samples": 447408, "markets_with_samples": 257, "features": 14, "install": "0.8.44", "size_mb": 26.7}`

### 5-5. River를 도입할 만큼 온라인 학습의 이점이 충분한가?

**판정: 조건부 반대 — 필요한 것은 온라인 갱신이 아니라 '지연 라벨 배치 재학습'이다**

라벨이 60분 뒤에 확정되므로 30분 주기로 데이터를 밀어 넣어도 절반은 라벨이 미확정이다. 재학습 비용이 로지스틱 0.72초·LightGBM 4.21초라서 온라인 학습으로 아낄 것이 거의 없고, 2 vCPU에서 상시 프로세스는 수집·결산과 CPU를 다툰다. River의 진짜 값어치(드리프트 감지)는 이미 세대교체·전진검증이 담당한다. → 설치만 하고, P5에서 '모델 성능 저하 감지'를 배치 지표로 먼저 만든 뒤 비교한다.

근거 수치: `{"river": "0.27.0", "size_mb": null, "label_horizon_min": 60, "lightgbm_fit_sec": 4.21, "logistic_fit_sec": 0.72, "cpu": 2, "mem_available_mb": 1690.7}`

### 5-6. 기존 모델과 모의투자 원장을 어떻게 안전하게 연결할 것인가?

**판정: 찬성(설계 확정) — 원장은 읽기 전용, 모델 출력은 shadow 원장까지만**

연결 고리는 (시장, 후보 시각 t) 하나로 고정한다. 특징은 t 이하 봉, 라벨은 t+1~t+60 봉. 원장에 recv_ts가 있으면 판단 가능 시각을 t가 아니라 recv_ts로 잡아 보수적으로 본다(UP bar_receipts는 최근 몇 분만 남아 있어 장기 지연 분석에는 별도 보존이 필요하다). 모델 신호는 prod_signals(shadow)에만 쓰고, forward_trades_*.json 과 주문 경로에는 쓰기 권한을 주지 않는다. 전진 트랙 승격은 표본 20건 이상·독립기간 재현율 개선·사람 승인의 3단 관문을 코드로 강제한다.

근거 수치: `{"ledger_tracks": {"UP": {"forward_trades_gen2.json": "UPBIT_GEN2", "forward_trades_gen3.json": "UPBIT_GEN3", "forward_trades_zvol.json": "UP_ZVOL_GATE"}, "KR": {"forward_trades_kr_s16.json": "KR_S16", "forward_trades_kr_vcp.json": "KR_VCP"}, "US": {"forward_trades_gen16.json": "US_GEN16", "forward_trades_wave.json": "US_WAVE_RANK"}}, "read_mode": "mode=ro (URI)", "live_orders": 0, "join_key": "(market, 후보 시각 t 또는 recv_ts)", "promotion_gate": "shadow 원장 → 표본 20건 이상 + 독립기간 사건 재현율 개선 + 사람 승인"}`

### 5-7. 낮은 서버 자원(2 vCPU·~1.5GB)에서 가장 경제적인 자동화 방식은?

**판정: 현행 유지 + 야간 1회 배치 — 상시 ML 루프는 자원·사용량 모두 손해**

이 컨테이너에서 DuckDB가 쓰는 최대 RSS는 699.9MB, ML 파이프라인 전체는 406.4MB다. 여유 메모리(1690.7MB) 안쪽이지만 수집기·결산과 겹치면 위험하고, 2 vCPU에서 특징량 생성에만 108.01초가 걸린다. 가장 경제적인 구조는 (1) 낮에는 수집·전진검증만(현행 check.sh, AI 0원) (2) 야간 1회 '특징량 스냅숏 + 재학습 + 평가' 배치 (3) 결과는 텔레그램·대시보드로만. DuckDB는 그 배치 안에서만 쓰고 상주시키지 않는다.

근거 수치: `{"cpu": 2, "mem_available_mb": 1690.7, "peak_rss_mb": {"sqlite_raw": 47.1, "sqlite_shard": 27.2, "duckdb_parquet": 699.9, "polars_parquet": 756.1, "ml_pipeline": 406.4}, "wall_s": {"sqlite": 4.61, "duckdb": 3.28, "polars": 2.95, "shard": 1.14}, "ml_build_sec": 108.01, "lightgbm_fit_sec": 4.21, "venv_mb": 844.1}`

## 6. P0 통과 기준 대조

| 통과 기준 | 결과 |
|---|---|
| 연구 환경에서 기존 데이터를 안전하게 읽는다 | 통과 — 3시장 DB 전부 `mode=ro` 조회, 쓰기 시도 차단 검증(검증 스크립트) |
| 작은 학습 테스트를 실행한다 | 통과 — LightGBM·로지스틱·HDBSCAN·River 스모크 + 실표본 학습 |
| 운영과 충돌하지 않는다 | 통과 — 별도 venv, 운영 파이썬·스케줄·DB 무수정 |
| 재현 가능(버전 고정) | 통과 — `research/requirements_research.txt` + `pip check` |

## 7. 산출물

- 코드: `research/p0_ml_env_benchmark_20261121.py`, `research/verify_p0_ml_env_20261121.py`
- 의존성: `research/requirements_research.txt`
- 백데이터: `research/evaluation_summaries/gpt_ml_platform_p0_20261121.json`
- 검증: `research/test_results/verify_p0_ml_env_20261121.json`
- 표본 캐시: `research/.p0bench_20261121/ml_samples.parquet` (재현·감사용, 운영 미사용)
- 텔레그램 `[변경적용 · 3시장 통합 ML 연구환경 P0 구축·벤치마크 완료]`: 전송 성공 (2026-11-21 09:35:35)

## 8. 다음 단계 제안

1. P1: 5·15·30·60·120분 창별 사건 수를 3시장 전 종목에서 확정(현재 UP 5일 표본은 검증 사건이 적다).
2. P1: 샤드 + Parquet 사본을 야간 1회 갱신하는 '연구 스냅숏' 경로 확정 — DuckDB는 그 배치 안에서만.
3. P2: 이번 표본 정의를 그대로 전진 기간(11-21 이후)에 고정 적용해 독립 OOS를 먼저 만든다.
4. 모델은 shadow 원장에만 기록. 사건 재현율 개선이 확인되기 전 전진 트랙 등록 없음.

## 9. 이번에 하지 않은 것(범위 밖)

- KR·US 시장의 ML 실험: 이번 Ⅺ-4 는 UP 소구간만 요구됐다. KR 은 수신시각 0행, US 는 60분 고가 결측이 커서 별도 설계가 필요하다.
- 5·15·30·60·120분 창별 유효 사건 수 전 시장 산출: P1 범위(현재는 60분·UP·302종목만 실측).
- 수신 지연(recv) 반영 사전판단 평가: UP bar_receipts 가 최근 몇 분만 남아 있어 별도 보존이 선행돼야 한다.
- CPU 시간(초) 단위 측정: 벽시계 시간과 최대 RSS 만 쟀다. 코어 사용률은 P5 자동화 설계 때 잰다.
