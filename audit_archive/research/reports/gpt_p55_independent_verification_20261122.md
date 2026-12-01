# GPT 지시서 수행 결과 · 독립 검증체계 구축 및 Shadow 0건 진단 (P0~P5)

- 작성: 2026-11-22T09:34:45+09:00 (KST) · 실행 태그 `p55-independent-diag/1.0.0` · 진단 run `p3diag-20261122T093218`
- 범위: P0 진단 재확인 → P1 소스·접근성 → P2 독립 원장 → P3 진단 원장 → P4 재현 패키지 → P5 보고
- 제약: 운영 수집기·모델·예산·D70c·실거래 코드·운영 원장 **무수정**(mode=ro 읽기·해시만) · 예약 액션 등록 **없음** · 자동 실거래 **없음** · GitHub 푸시 **없음**

## 0. P5 필수 7항목 (첫 페이지 요약)

| # | 항목 | 결과 | 근거 |
|---|---|---|---|
| ① | Shadow 실제 실행 여부 | **실행 0회** (평가 시작 2026-11-22T08:25:00+09:00 이후) | 54차 원장 runs 3행 중 poll 1행(08:24:57 동결 직전 초기화), `p54_poll_runs_since_eval_start=0`, 예약·크론·상시 프로세스 **0** |
| ② | 마지막 정상 실행·데이터 수신 시각 | 마지막 폴링 2026-11-22T08:24:57+09:00 / 최근 봉 2026-11-22T09:25:00 / 하트비트 2026-11-22T09:27:06+09:00 | `forward_shadow.db:runs`, `upbit_1m.db:candles_1m·bar_receipts`(지연 116.0초), `check_heartbeat.log` |
| ③ | 0건 최초 차단 단계 | **① 프로세스·스케줄 — `poll_not_scheduled`** | 평가 구간 규칙 후보 2건이 실제 발생 → 시장 침묵(자연 0건) **아님** |
| ④ | 자연 발생 신규 신호 처리 | 평가구간 후보 2 · 게이트 통과 1 → 방출예정 **3건**(P1 1·P2 2), 원장 기록 **0건**, 가격 **0건** | 방출 3건 전부 미성숙(60분 보유 미도달)·신호 시점 호가 미관측 → 가격·수익 `null` 보존 |
| ⑤ | GPT 제공 가능 비공개 소스·자료 | 코어 소스 **205개**(6.8MB) 6분류·SHA-256 + 원장 2종 + 보고서·백데이터·회귀검증 | `<WORKSPACE>/research/.p55_diag/p55_independent_verification_package_20261122.zip` (zip 119KB, 13개 파일) |
| ⑥ | 자료 접근 추가 승인·권한 | **비공개 저장소 신규 생성·푸시는 사용자 승인 필요**, zip 파일 전달은 추가 권한 불필요 | GitHub 연결 계정 `account-1`, 노출 저장소 1개(비공개 0) |
| ⑦ | 기존 운영 파일·예산·실거래 무변경 | action.md·check.sh 변경 **0건**, 동결 파일 변경 **0건**, 운영 원장 쓰기 **0건** | baseline 2026-11-22T09:22:54+09:00 대비 280파일 비교(meta.json 7건은 예약 실행이 스스로 갱신) |

---

## 1. P0 재확인 — 6단계 실측과 최초 차단 지점

| 단계 | 입력 | 통과 | 탈락·차단 | 처리시각 |
|---|---|---|---|---|
| ① 프로세스·스케줄 | 예약 액션 12개 | 54차 참조 **0건** | 평가 후 폴링 **0회** | 마지막 poll 2026-11-22T08:24:57+09:00 |
| ② 데이터 연결 | 종목 302 · 봉 1771213 | 최근 봉 2026-11-22T09:25:00(5.19분 전) | 수신 지연 116.0초 | 하트비트 2026-11-22T09:27:06+09:00 |
| ③ 후보 생성 | 회차 141(평가후 13) · 행 10141 | 규칙 후보 5(평가후 **2**) | — | 2026-11-21T21:45:00+09:00~2026-11-22T09:25:00+09:00 |
| ④ 게이트 통과 | 평가 구간 후보 2 | 통과 **1** | 사유별: overext 1 | — |
| ⑤ 신호 생성(동결 이후 전체 후보) | P1 후보 4 / P2 후보 5 | P1 방출 1 · P2 방출 2 | 중복·쿨다운 P1 3·P2 3, 예산 0 | 원장 신규기록 **0**(`forward` 0건) |
| ⑥ 호가 연결 | 방출예정 3건 | 진입 호가 관측 **0건** | p54 기존 6건 `bar_fallback` | 진단 09:30:38 |

**최초 차단:** 54차 Shadow 폴링은 예약 액션·크론·상시 프로세스 어디에도 등록돼 있지 않아 평가 시작(2026-11-22T08:25:00+09:00) 이후 한 번도 실행되지 않았다. 데이터는 신선하고(최근 봉 2026-11-22T09:25:00), 평가 구간에 규칙 후보 2건이 실제로 발생했으므로 0건은 시장이 조용해서가 아니라 실행기가 없어서다.

판정: **`poll_not_scheduled` (단계 ①)** — 데이터는 살아 있고 규칙 후보도 발생했으나, 54차 Shadow 폴링이 어떤 실행기(예약·크론·상주 프로세스)에도 등록돼 있지 않아 신호가 단 한 번도 원장에 기록되지 않았다. 조건 완화·가짜 신호 생성은 하지 않았다.

> **주의(원장이 드러낸 사실)**: 이 후보들의 입력 봉 `first_received_at` 을 보면 가정한 판단시각(봉마감+98.1초)보다 **9행 모두** 늦게 도착했다(지연 KRW-POD/P1 +592s, KRW-POD/P2 +592s, KRW-PUFFER/P2 +586s). 실행기가 있었다면 즉시 신호가 됐다고 단정할 수는 없고, 실행 시 **수신시각 게이트**가 필요하다. 이 사실은 원장 `first_received_at`·`aux_json.causality` 에 지연 초와 함께 그대로 남겨 두었다.

## 2. P1 — 3시장 연구용 소스 안전 공유 범위·접근성

총 232개 `.py` 중 코어 연구 로직 **205개**(6.8MB), 보고·게시·요약 유틸 27개를 분리했다. 방법: 파일명·본문 키워드 휴리스틱(파일명 가중 4배). 6대 분류는 다중 라벨 허용, primary=최고점. 보고·게시·요약 유틸은 6분류와 별도 버킷(support_reporting)으로 분리하고 해시만 산출했다.

| 6대 분류 | 파일 수 | 크기 | 시장 분포 |
|---|---|---|---|
| 특징·라벨 | 42 | 1175.5KB | COMMON 14, KR 14, UP 22, US 13 |
| 모델 학습·예측 | 15 | 1083.0KB | COMMON 1, KR 5, UP 13, US 10 |
| 후보·위험 필터 | 36 | 1380.6KB | COMMON 9, KR 13, UP 19, US 17 |
| 수익·비용 | 13 | 825.1KB | COMMON 1, KR 7, UP 7, US 6 |
| 진입·청산 호가 | 8 | 439.6KB | COMMON 1, KR 2, UP 7, US 3 |
| 검증·회귀 테스트 | 91 | 1710.0KB | COMMON 19, KR 22, UP 60, US 22 |

- 시장별 파일(중복 포함): UP 144개, KR 72개, US 82개, COMMON 54개
- 파일별 SHA-256·분류 근거 키워드·다중 라벨은 `research/.p55_diag/p1_source_inventory.json` 에 전수 기록

### GitHub 인증·권한 (읽기만)

- 계정: `account-1` · 노출 저장소 **1개**(공개 1 / 비공개 0) · `market-dashboard` 권한 admin(읽기로 확인)
- `gh auth status` 는 GH_TOKEN 직접 검증 실패를 보고했으나 `gh api user`·`gh repo list` 는 정상 응답(관리 경로 인증). 토큰 값은 읽지 않았다.
- **비공개 저장소 신규 생성**: GitHub 사용자 직접 생성 + Pickle GitHub 연결에 해당 저장소 추가(설치). 현재 연결은 공개 저장소 1개에 대해서만 노출되며, 본 작업은 생성하지 않았다. (연구 소스·원장을 공개 저장소에 올릴 수 없기 때문)
- **비공개 저장소 푸시**: 공유된 비공개 저장소에 대한 Contents write(현재 연결은 admin 권한이 있으나 공개 리포 1개뿐) (코드·원장 전달을 git 으로 자동화하려면 필요. 이번에는 파일 전달로 대체)
- **제한 패키지(zip) 전달**: 추가 승인 불필요 (코드·해시·원장·보고서만 담은 zip 은 기존 파일 전달 경로로 가능)

### 공유 범위 판단

- **공유 가능**: 코어 소스 205개의 경로·SHA-256·분류(코드 자체를 압축 전달), 원장 2종, 보고서·백데이터·회귀검증 결과. 개인정보·계정정보 0건.
- **공유 제외**: `research/.telegram_config.json`(봇 토큰·chat_id), 예약 액션 state DB(거래 원장·포트폴리오), 라이브 수집기 DB 원본. 필요 시 집계값만 전달.
- **비공개 저장소 분리안**: 사용자가 GitHub에서 private 저장소를 만들고 Pickle GitHub 연결에 추가하면 푸시 경로 확보(이번 작업은 생성·푸시하지 않음).

## 3. P2 — 독립 검증 원장 (33필드)

- DB: `<WORKSPACE>/research/.p55_diag/independent_ledger.db` (88KB, sha256 `d9575c456c916e3b…`)
- 필수 33필드 **33/33** 존재(누락 없음) · 추가 컬럼: ledger_id, run_id, phase, rule_score, aux_json, created_at
- 총 **9행** · 출처별 {'historical_backtest': 6, 'replay': 3}

| 필드 | 의미 | 값 있는 행 |
|---|---|---|
| `event_id` | 사건 고유키(내용 해시) | 9/9 |
| `market` | 시장(UP/KR/US) | 9/9 |
| `symbol` | 종목 코드(KRW-XXX) | 9/9 |
| `strategy_id` | 전략·원형 ID | 9/9 |
| `signal_id` | 신호 ID(원장·재현 연결) | 9/9 |
| `decision_at` | 신호 판단시각 | 9/9 |
| `first_received_at` | 입력 봉 실제 수신시각 | 9/9 |
| `feature_available_at` | 특징 계산 가능시각 | 9/9 |
| `feature_cutoff` | 특징 컷오프(봉 마감) | 9/9 |
| `model_version` | 모델·규칙 버전 | 9/9 |
| `model_sha256` | 모델·파라미터 해시 | 9/9 |
| `predicted_probability` | 예측확률 | 0/9 |
| `prediction_target` | 예측 목표 정의 | 9/9 |
| `prediction_horizon` | 예측 지평 | 9/9 |
| `predicted_return` | 예측수익 | 0/9 |
| `event_onset_at` | 급등 사건 시작시각 | 9/9 |
| `entry_decision_at` | 진입 결정시각 | 9/9 |
| `entry_quote_received_at` | 진입 호가 수신시각 | 0/9 |
| `entry_price` | 진입가(실호가만) | 0/9 |
| `entry_price_source` | 진입가 출처 | 0/9 |
| `exit_decision_at` | 청산 결정시각 | 0/9 |
| `exit_quote_received_at` | 청산 호가 수신시각 | 0/9 |
| `exit_price` | 청산가(실호가만) | 0/9 |
| `exit_price_source` | 청산가 출처 | 0/9 |
| `realized_return` | 실현수익 | 0/9 |
| `fees` | 수수료 | 0/9 |
| `spread_cost` | 스프레드 비용 | 0/9 |
| `slippage` | 슬리피지 | 0/9 |
| `net_return` | 순수익 | 0/9 |
| `fill_status` | 체결 상태(미체결·미관측 보존) | 9/9 |
| `exit_reason` | 청산 사유 | 9/9 |
| `maturity_status` | 성숙 상태(immature/matured) | 9/9 |
| `data_provenance` | 데이터 출처 구분 | 9/9 |

**이번 실행의 핵심**: 신호 시점 실호가가 관측된 건이 0이므로 `entry_price`·`realized_return`·`net_return` 이 채워진 행은 **0건**이다. 봉가격으로 대체하지 않았다(54차 기존 6건은 `historical_backtest`로 분리하고 가격은 `null`, 봉 기준 값은 `aux_json` 에만 참고로 남겼다).

| 체결 상태 | 행 수 | 성숙 상태 | 행 수 |
|---|---|---|---|
| simulated_bar_only | 6 | immature | 3 |
| unfilled_no_quote_at_signal | 3 | matured_unpriced | 6 |

**보존 원칙 실행 결과**
- 탈락 7건({'duplicate': 6, 'gate': 1})을 `rejections` 에 사유와 함께 보존 — duplicate|duplicate_or_cooldown_blocked:P1_rule_struct 3, duplicate|duplicate_or_cooldown_blocked:P2_natural_rule_chase_demote 3, gate|gate:overext 1
- 신호 0건 회차 **138개**를 `zero_rounds` 에 보존(삭제·보간 없음)
- 회차 커버리지 공백 **13건**을 `data_gaps` 에 보존(종목 수 미달 사유 포함)
- 스키마 제약 자체검사: immature_realized_not_null=차단, price_without_source=차단, bad_provenance=차단, net_without_realized=차단, kr_us_schema_extension=통과
- KR·US 확장: `market` CHECK 에 KR·US 포함, 동일 33필드로 삽입 가능(검사에서 KR 행 삽입 성공) — 실제 수집은 UP부터 시작
- 프라이버시 스캔: 개인·계정·인증정보 **0건** (clean)

## 4. P3 — `pipeline_diagnostics` 원장 (13필드)

- DB `research/.p55_diag/pipeline_diagnostics.db` + JSONL `pipeline_diagnostics.jsonl` · 실행 **2회** 기록(DB 2행 / JSONL 2줄)

| 필드 | 최신 값 |
|---|---|
| `run_id` | p3diag-20261122T093218 |
| `run_at` | 2026-11-22T09:32:18+09:00 |
| `collector_heartbeat` | tg-sent@09:32:11(age 0.1min) |
| `latest_market_data_at` | 2026-11-22T09:30:00(age 2.3min) |
| `eligible_symbols` | 101 |
| `rule_candidates` | 2 |
| `gate_passed` | 1 |
| `budget_blocked` | 0 |
| `cooldown_blocked` | 3 |
| `signals_emitted` | 3 |
| `signals_persisted` | 0 |
| `errors` | [] |
| `blocking_reason` | ①/poll_not_scheduled — Shadow 폴링 실행기 미등록(평가 시작 이후 실행 0회) |

이 기록만으로 0건의 성격을 판정할 수 있다: ① 하트비트·최근 봉이 살아 있음 → 데이터 장애 아님, ② 규칙 후보 2건 → 시장 침묵 아님, ③ `signals_persisted=0` → 실행기 부재.

## 5. P4 — 재현 가능한 최소 검증 패키지

- `<WORKSPACE>/research/.p55_diag/p55_independent_verification_package_20261122.zip` — 13개 파일. zip 자체 해시는 같은 폴더의 `package_manifest_20261122.json`·zip 내부 `MANIFEST.json` 에 기록(보고서가 자기 해시를 주장하지 않도록 분리)
- `research/p55_independent_diag.py` — 116.4KB
- `research/verify_p55_independent_diag.py` — 22.8KB
- `research/.p55_diag/p0_shadow_diagnosis.json` — 37.7KB
- `research/.p55_diag/p1_source_inventory.json` — 260.1KB
- `research/.p55_diag/p2_ledger_build.json` — 9.9KB
- `research/.p55_diag/p3_diagnostics_last.json` — 5.0KB
- `research/.p55_diag/independent_ledger.db` — 88.0KB
- `research/.p55_diag/pipeline_diagnostics.db` — 12.0KB
- `research/.p55_diag/pipeline_diagnostics.jsonl` — 2.9KB
- `research/reports/gpt_p55_independent_verification_20261122.md` — 15.5KB
- `research/evaluation_summaries/gpt_p55_independent_verification_20261122.json` — 16.0KB
- `research/test_results/verify_p55_independent_diag_20261122.json` — 62.2KB
- `README.md` — 1.9KB

재현:
```
.venv_research/bin/python research/p55_independent_diag.py --stage p0   # 6단계 진단
.venv_research/bin/python research/p55_independent_diag.py --stage p1   # 소스 6분류·해시·gh 읽기
.venv_research/bin/python research/p55_independent_diag.py --stage p2   # 원장 재구축
.venv_research/bin/python research/p55_independent_diag.py --stage p3   # 진단 1회 기록
.venv_research/bin/python research/verify_p55_independent_diag.py      # 독립 회귀검증
```

## 6. 회귀검증 (`research/verify_p55_independent_diag.py`)

- 실행 1회차 · **PASS 49 / FAIL 0** (2026-11-22T09:34:44+09:00)
- A_artifacts: 5/5 PASS
- B_schema: 8/8 PASS
- C_invariants: 10/10 PASS
- D_repro: 4/4 PASS
- E_diagnostics: 9/9 PASS
- F_report: 7/7 PASS
- G_boundary: 6/6 PASS

## 7. 경계 준수 — 운영 무변경

- 기준선 2026-11-22T09:22:54+09:00 대비 280개 파일 해시 비교
- `action.md`/`check.sh` 변경 **0건** 
- 동결 산출물 변경 **0건** 
- `meta.json` 변경 7건 — 예약 액션이 스스로 갱신하는 실행 상태(우리가 쓰지 않음)
- 그 외 변경: research/p55_independent_diag.py (우리 작업 파일·진단 실행기 자체)
- 새로 추가된 파일(우리 것 제외): research/verify_p55_track_b.py
- 라이브 수집기 DB·54차 원장은 `mode=ro`·`PRAGMA query_only=1` 로만 열었다. 예산(D70c 포함)·실거래 코드·포트폴리오·예약 등록 변경 0건.

## 8. 한계와 다음 단계

1. **Shadow 폴링 미등록**이 근본 원인이다. 이번 작업은 예약 등록이 금지 범위여서 등록하지 않았다 — 54차 트랙B 담당(또는 다음 55차 트랙B 작업)이 등록 여부를 결정해야 한다. 등록 없이는 원장에 `prospective_shadow` 행이 영원히 0건이다.
2. 원장의 가격·수익 필드는 **실호가 관측이 있어야** 채워진다. 현재 0건인 것은 결함이 아니라 관측 부재의 정직한 기록이다. 규칙 기반 원형이라 `predicted_probability`·`predicted_return` 은 `null`(확률모델 없음)이며, 모델 부착 시 같은 필드에 기록된다.
3. P1 분류는 파일명·본문 키워드 휴리스틱이다(근거 키워드 전수 기록). 검증·회귀 테스트 파일이 가장 많고, 모델 학습·예측 파일은 상대적으로 적다 — GPT 와의 공유 시 우선순위 판단에 쓰일 수 있다.
4. 진단은 UP(302종목)부터 시작했다. KR·US 는 스키마·코드 경로가 동일해 `market` 값만 바꾸면 된다.

---
산출물: `research/p55_independent_diag.py`, `research/verify_p55_independent_diag.py`, `research/.p55_diag/`(진단·원장·패키지), `research/reports/gpt_p55_independent_verification_20261122.md`, `research/evaluation_summaries/gpt_p55_independent_verification_20261122.json`
