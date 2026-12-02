---
title: "📦 전체 연구·개발 자산 통합 인덱스·매니페스트 (GPT 인수인계)"
date: 2026-12-02
response_to: GPT-PICKLE-EXPORT-20261202-05
reply_kind: RESULT
status: 완료 — 실측 기반. 미구현·미확인·공유 제한은 본문에 그대로 표기
---

# 전체 연구·개발 자산 통합 인덱스 — 2026-12-02

**응답 대상**: GPT 지시 `#28828` / 원장 `GPT-PICKLE-EXPORT-20261202-05` (부모 `GPT-PICKLE-HANDOFF-20261202-04`)
**작성**: 2026-12-02 22:0x KST · **근거**: 실제 파일·SQLite·원장·예약 `meta.json`·감사 아카이브 `manifest.json`
**기계판독 동반 산출물**: `research/evaluation_summaries/master_asset_manifest_20261202.json`
**경계**: 신규 시스템 개발 0 · 기존 데이터·소스 삭제/변경 0 · 실거래·발송·텔레그램 설정 변경 0

> 이 문서는 **요약이 아니라 인덱스**다. 모든 항목에 실제 경로·수량·SHA·검증 여부를 붙였고, 확정된 사실과
> 추정·미확인을 구분해 적었다. 비밀값(봇 토큰·chat_id·API 키)과 개인정보는 어디에도 쓰지 않았다.

---

## 0. 한눈에 — 무엇이 어디에 있는가

| 항목 | 실측 값 | 접근 경로 |
|---|---|---|
| 공개 감사 아카이브 | 게시 전 **2,875파일 · 255,810,876B(≈244MiB)** → 게시 후 **2,880파일 · 256.8MB**(§11) | `audit_archive/manifest.json` |
| 저장소 | `mju1417-max/market-dashboard` **main** | https://github.com/mju1417-max/market-dashboard/tree/main/audit_archive |
| 게시 직전 HEAD | `ee1fbb30` (6,681커밋) | 게시 후 커밋 SHA는 §11 |
| 연구·운영 파이썬 | **507모듈 · 298,781행** (최상위 `research/*.py`) | `audit_archive/src/research/` (1,524파일) |
| 연구 보고서 | **280개 `.md`**, 평가 JSON **324개** | `audit_archive/research/reports/`, `…/evaluation_summaries/` |
| 테스트 | **18파일 — 17 PASS · 1 FAIL(T3)** | `audit_archive/tests/` |
| DB | 핵심 **28개 · 2,217.7MiB** + 이력 파트(원본 합계 약 4.7GB, 재배포 불가) | `audit_archive/data_manifest/` |
| 예약 작업 | 프로젝트 **34개 = 활성 21(체크형 20 + 04시 직접 1) · 중지 10 · 초안 3** (+내부 3개) | `audit_archive/operations/scheduled_actions_src/` |
| 공식 계보 | **37항목**(S1~GEN3·P78~P123·전조·압축) | 이 문서 §4 + 매니페스트 `formulas[]` |
| 알림 | 텔레그램 단일 채널(운영) · ntfy **미사용** | §7·§8 |
| 비밀 스캔 | **findings 0 (PASS)** | `audit_archive/audit/secret_scan_report.json` |

### 0-1. GitHub 접근 링크(대표)

- 아카이브 안내: `audit_archive/README.md` — https://github.com/mju1417-max/market-dashboard/blob/main/audit_archive/README.md
- 이 문서: `audit_archive/research/reports/master_asset_export_20261202.md`
- 매니페스트: `audit_archive/research/evaluation_summaries/master_asset_manifest_20261202.json`
- 데이터 매니페스트: `audit_archive/data_manifest/README.md` · `db_schema.json` · `collection_stats.json` · `DATA_ACCESS_GUIDE.md`
- 독립 재현 패키지: `audit_archive/repro/`
- 무결성·비밀 스캔·원격 검증: `audit_archive/audit/integrity_summary.json` · `secret_scan_report.json` · `remote_verify.json`

### 0-2. 이번 제출에서 확정된 사실 / 추정 / 미확인

| 구분 | 내용 |
|---|---|
| **확정(실측)** | 파일 수·바이트·SHA-256, DB 행 수·기간·스키마, 예약 34개의 주기·상태, 테스트 17/18 PASS, 원장 수치, 비밀 스캔 0건 |
| **추정** | 5슬롯 포트폴리오 수익률(+80~+144%)은 모델 출력(생존편향·무슬리피지 포함), 실거래 성과 아님 |
| **미확인** | 텔레그램 단말 수신·열람(API로 확인 불가), 계정 크레딧 실차감량, P111 T3 회귀 원인 |

---

## 1. 프로젝트 및 개발 이력

### 1-1. 최초 목적과 궁극 목표

- **최초(2026-11-16)**: 업비트·한국주식·미국주식에서 **+5% 이상 급등 직전 패턴**을 찾아 사전에 알린다. 포착 기준은 최소 +5%·상한 없음, 미국 $1 미만·한국 1,000원 미만·업비트 10원 미만 제외. "틀에 박히지 말고, 5% 이상 미친 듯이 터진 종목을 끌어내고, 수단과 방법을 가리지 말고, 자가발전으로 궁극의 분석법을 만들어라"(11-17).
- **궁극 목표(11-27 확정, 이후 모든 지시서 머리에 붙는다)**: UP·KR·US에서 **상승 전에** 찾아 사용자가 대응할 수 있는 **매수·매도 시점**에 알리고, **비용을 빼고도 수익이 남는 거래를 반복**시켜 **성공률을 100%에 가깝게** 높인다.
- **실행 원칙**: 실제 주문은 하지 않는다. 검증된 규칙도 무과금 전진검증(Shadow)·모의투자까지만. 실거래는 별도 승인 사항이며 현재 **3중 잠금**(`live_enabled=false` · 승인 버전 0건 · 시장 게이트)이다.

### 1-2. 사용자 합의 — 지금도 유효한 결정

| 결정 | 시점 | 내용 | 현재 반영 |
|---|---|---|---|
| 데이·스윙만, 스캘핑 제외 | 11-29 16:14~15 | "스캘핑은 못해 시간이 그정도 안된다 데이나 스윙에 맞춰" → 보유 수시간~며칠 | P116(6~12h 전면 기각)·P118 일봉·P119 48~72h로 전환 완료 |
| 사용량 0원 원칙 | 11-21·11-24·11-26 | 반복 수집·평가·Shadow는 Python 0원, **분석 항목은 줄이지 말고 AI 호출 수만 줄인다** | 체크형 활성 20개 액션 **전부** `check.sh` Python-only(정상 회차 AI 호출 0) |
| 04:00 종합 보고 | 11-23 신설 | 8파트·14항목·8단계 `.md`+`.json`, 텔레그램 발송 | 12-02 04:00 `message_id=2875` |
| 보고 형식 | 11-23 19:50 | "내가 하고 있는 모든 것을 다 보고한다" — 누적/당일 분리, 코드 수정 전 이전 버전 기준 누적 판정 | daily_report_generator에 반영 |
| P0~P5 우선순위 | 11-21 10:42·14:46 | 문서 「실전 성과 조기 확보를 위한 개발 우선순위 전환」 채택 — 분석량·PASS 수보다 **독립 미래 데이터의 비용 차감 순수익** 최우선 | 모든 판정 게이트에 반영 |
| 데이터에서 발굴 | 11-28 13:05 | "가설로 데이터 긁는 뻘찟이자나" → 전체 데이터에서 급등 사건을 뽑아 대조군과 비교해 조건 역추출 | P112·P1 4집단·P118·P119 역추출 |
| 상한 없음 | 11-29 14:10·14:31 | "더늘려야지 상한이어디있어 돈버는데" → 알림 회차·일일 상한 0=무제한 | `rec_surge_alert` 2.5.1/2.5.2 |
| 통과 결과는 즉시 부착 | 11-29 15:58 | "연구 및 분석 결과가 괜찮으면 바로 붙여버려" | P120 A·E를 기존 Shadow에 4·5번째 규칙으로 통합 |

### 1-3. 개발 타임라인 (11-16 → 12-02)

| 날짜 | 무엇을 했나 | 남은 것/뒤집힌 것 |
|---|---|---|
| 11-16 | 첫 만남. UP 5분 스캔·1분봉 SQLite·급등 패턴 수집·모의투자·텔레그램 봇 구축. +5% 기준 확정 | 초기 전략 S1~S6 |
| 11-17 | US 데이마켓 제외, 감시 풀 1,500 확대, 전 종목 역추적 방침 | — |
| 11-18 | 텔레그램 직송, 아침 브리핑(세종·대전), GitHub 감사 연동 착수, POSID 감시 | — |
| 11-19 | 감사 아카이브 2단계 28/28 PASS, 사용량 0원 모드 | 30분 정기 보고 11-27 중단 |
| 11-20~22 | 3시장 교차검증, 2계층 WebSocket(302봉 13.1~14.1s·99.84%), 54차 동결(P1/P2), 62차 미래참조 제거 | 40차 TP/SL 5종 OOS 전부 음수 |
| 11-23 | **기존 데이터 분석 우선** 전환(19:22), 04시 종합 보고 신설, 20개 슬롯 체계 | 신규 전략은 실행·전진검증까지 구현해 A/B |
| 11-24~26 | DB 512MiB 대응(US 374.6→292.0MiB, KR 512→247.6MiB, UP 405.3→172.4MiB), 예약 타임아웃 복구 | 정지 4회(사용량) |
| 11-27 | "제자리 걸음" 지적 → 자가발전 P108 착수, P78/P91, 92차 | KR 커버리지 43.6% 붕괴 → 예산 42초 복구 |
| 11-28 | P101 `roll_max_end` 미래참조 적발·철회, 실측 왕복비용 **0.506%**, 3단계 발송, 1분봉 직접 스캔 수리 | 텔레그램 미발송 사건 |
| 11-29 | **스캘핑→데이/스윙 확정**, P111~P120, 상한 전면 해제, 일봉·KR 1h 스윙 Shadow 등록 | P113 첫 승격 3건 → 전진 음수 |
| 11-30 | P120 A·E 통합, P113 중지(사용자 a+c), P121 US 1h | P108 표본 적재 정지 시작 |
| 12-01 | P123 v1·v2, **P120 일별 횡단면 누수 발견·재검증**, 예측 원장(P4) 신설, 감사 아카이브 P0~P4 | A +3.39→+2.71, B 탈락, UP 1h 종결 |
| 12-02 | KR/US DB 안전 분할, 예측 원장 훅 무성 실패 수리·채점 기아 수리, GEN3/P1-B/P108/P113/P119·120 감사, P108 5공식 동결·관측기, 예측 연구 집중, P1/P5, 호가 5분 압축, Git 이력 PII 정리 | 남은 것 §1-6 |

### 1-4. GPT 의견 반영 결과

| GPT 지시 | 반영 결과 | 실제 수치/상태 |
|---|---|---|
| 40차 TP/SL 5종 재설계 | OOS 전부 음수 → 청산 축소 | 이후 `TP4~6/무손절/120분`으로 정착 |
| 47차 사후 Top-K | 철회 | 사후 선택은 규칙이 아님 |
| 52차 누수 제거 | P101 철회·P120 재검증 | A +3.39→+2.71, B 탈락 |
| 62차 인과·단일 원장 | 3시장 공통 불변성 시험(T1~T3) | 1,846/1,846 신호 일치 PASS |
| 82차 발송 원장 | `telegram_delivery.jsonl`·`rec_ledger.message_link` | message_link 251건 |
| 108차 P108 개편 | 엔진 1.3.0 → P113 첫 승격 3건 | 전진 −2.066%/건 → 중지 |
| #28377 감사(P0~P3) | 예측 원장 훅·채점 기아·KR/US 수집·US 분할 | 전부 수리·검증 PASS |
| #28582 예측 연구 | 3종 확률·751건 재생·전조 OOS | AUC 0.784/0.792/0.657 |
| #28624 P108 계보 | 5공식 동결·7방식 순위화·손실 구조 | A·B만 계승 |
| #28828 자산 제출 | **이 문서 + 매니페스트** | — |

### 1-5. 시장별 현황 (2026-12-02 21:3x 실측)

| 시장 | 유니버스 | 수집 | 라이브 DB | 최근 상태 |
|---|---|---|---|---|
| **UP** | KRW 302~306마켓(유의·스테이블 제외) | 5분 회차·1분봉(REST), 15초 호가(⚡), 5분 마이크로(호가·체결강도) | `upbit_1m.db` 305.3MiB·1,579,185행(11-16 13:15~12-02 21:38, 306키) | 커버리지 98.7%(301/305) · HF 93.7%(24h) · 마이크로 99.3% |
| **KR** | 3,234종목(네이버·야후, 가격 ≥1,000원·우선주·ETF 제외) | 평일 09:00~15:45 5분 회차·1분봉 | `kr_1m.db` 275.4MiB·1,762,802행(라이브 11-26~12-02, 3,141키) + 이력 4파트 | 커버리지 19.9%(postclose 기준) — 순환 9→58종목/회차 수리(12-03 적용) |
| **US** | 1,400 + 당일 활발 100 = 최대 1,500 | 월 18:00~토 10:15 KST 5분 회차·1분봉(프리/애프터 포함) | `us_1m.db` 135.2MiB·847,986행 + 이력 5파트(통합 8,372,750행·2,486종목) | 커버리지 8.1%(장 마감) — 순환 1→5~15종목 수리 |

- 3시장 모두 `fetch_errors` 0(12-02 16:24) — 미처리는 **실패가 아니라 방문 부족**(플랫폼 공백 195분 + 순환 처리량)이다.

### 1-6. 시스템 아키텍처 (운영 vs 연구 vs 미완료)

```
[수집]  5분 예약 × 3시장 + 15초 호가 + 5분 마이크로
          └─ 1분봉 SQLite(라이브) → 512MiB 상한 시 안전 분할 → 이력 파트 + manifest v2
                 └─ 통합 조회(kr_history/us_history: 라이브 ∪ 파트, 라이브 우선)
[전략]  forward_tracker(GEN2/GEN3·S1/S3·GEN16) → 지연 체결·실측 비용 청산 → 전진 원장
          └─ Shadow 러너 12종(P78/P91/P100/P101/P110/P113/P1P2/entry-gap/time-gate/일봉/KR1h/US1h)
[연구]  P108 자가발전 엔진(15분) · P123 GP(체크포인트) · 역추출 스크립트(.p112~.p123)
          └─ 예측 원장(append-only·해시 사슬) → forecast_eval(7지표)
[알림]  rec_surge_alert(3단계) → rec_lifecycle(자격·철회) → telegram_reporter(원장·재시도)
[보고]  04:00 daily_report_generator(.md/.json) → 텔레그램 + 앱
[감사]  sync_audit_archive(원본 경로 보존·PII 정규화·비밀 스캔 0건 → GitHub) + 5분 대시보드
```

- **운영 중**: 수집 3종·전진검증 12종·추천 발송·04시 보고·감사 아카이브·대시보드.
- **연구 중**: P108 계보(관측기 reference/forward 코호트)·P123 v2(KR)·P111 HF·P4 호가 압축.
- **미완료·장애**: ① P108 표본 적재 12-01 23:32 이후 0행 ② KR 순환 개선의 운영 실측(12-03) ③ 외부 생존 경로(A GitHub Actions/B VPS) 미결 ④ 예약 20개 통폐합 ⑤ P111 T3 회귀 ⑥ 호가 압축 예약 미등록.
- **시행착오(학습 자산)**: P101 미래참조, P120 일별 횡단면 누수, GEN3 얕은 눌림, P108 선택 의존성, 예측 원장 훅 무성 실패, 512MiB 절체 4회.

---

## 2. 전체 소스코드

### 2-1. 규모와 게시 방식

- 최상위 `research/*.py` **507개·298,781행**, 셸 2개. 게시는 `audit_sync/sync_audit_archive.py`가 **원본 상대경로를 보존**해 복사한다(파일명 평탄화 없음). 게시된 `src/`는 **1,524파일·31.2MB**.
- 게시 규칙: `research/*.py|*.sh → audit_archive/src/research/` · `research/.p118~.p123/*.py → audit_archive/models/code/p11x/` · `research/reports/*.md → audit_archive/research/reports/` · `research/evaluation_summaries/*.json → …/evaluation_summaries/` · `scheduled-actions/<a>/{action.md,check.sh,meta.json} → audit_archive/operations/scheduled_actions_src/<a>/` · `scheduled-actions/<a>/runner/*.py → audit_archive/strategies/runner_source/`.
- 각 파일의 **SHA-256·바이트·mtime·최신 커밋**은 매니페스트 `sources[]`에 있다(48개 핵심 모듈 전수, 나머지는 `archive.files[]` 2,875건 전체).

### 2-2. 핵심 모듈 (역할·게시 경로·최신 커밋)

| 모듈 | 역할 | 게시 경로 | 최신 커밋 | 상태 |
|---|---|---|---|---|
| `forward_tracker.py` (222KB) | GEN2/GEN3·S1/S3·GEN16 전진 원장 엔진 | `src/research/forward_tracker.py` | `1485b11d` | 운영 |
| `rec_surge_alert.py` (3,506행) | 3단계 급등 알림·중복·상한(v2.5.2) | `src/research/rec_surge_alert.py` | `e32540ba` | 운영 |
| `rec_market_link.py` / `rec_lifecycle.py` | 추천 판정·생애주기·철회·실패 6분류 | `src/research/` | `e32540ba` | 운영 |
| `telegram_reporter.py` (2,354행) | 텔레그램 직송·발송 원장 | `src/research/telegram_reporter.py` | `1485b11d` | 운영 |
| `daily_report_generator.py` (5,456행) | 04시 보고서 생성 | `src/research/daily_report_generator.py` | `1485b11d` | 운영 |
| `forecast_ledger.py` / `forecast_eval.py` | 예측 불변 원장·평가(7지표) | `src/research/` | `e32540ba` | 운영(12-02 수리) |
| `p108_engine.py` (2,767행) | 자가발전 엔진 p108/1.3.0 | `src/research/p108_engine.py` | `f499c2bb` | 운영(연구) |
| `p108_shadow_arms.py` | 5공식 동결 관측기 | `src/research/p108_shadow_arms.py` | (신규 20:49) | 운영(연구) |
| `p4_ob_compaction.py` | 15초 호가 5분 압축·일 요약 | `src/research/p4_ob_compaction.py` | `2fc2d662` | 구현 완료·예약 미등록 |
| `safe_ro.py` | 읽기 전용 안전 열기(`immutable` 폴백) | `src/research/safe_ro.py` | `1485b11d` | 운영 |
| `kr_split_trim4_20261202.py` | KR DB 안전 분할 v4(1회 실행) | `src/research/` | — | 완료 |
| `audit_p2_p3_20261202.py` | GEN3 분해·paired·Shadow 실측 | `src/research/` | — | 연구 |

- **활성 vs 과거**: 활성은 예약 `check.sh`가 직접 호출하는 모듈(수집·채점·발송·보고·P108)과 전진 러너. 과거·미사용은 `daily_report_generator_old.py`, 55~70차 분석 스크립트, `p55_followup_*` 등이며 **삭제하지 않고 보존**했다(연구 계보 추적용).

### 2-3. 의존성·실행·재현

| 항목 | 값 |
|---|---|
| 런타임 | Python 3 (운영)·`<WORKSPACE>/.venv_research`(DuckDB·Polars·PyArrow·sklearn·LightGBM·websockets 17.4) |
| 운영 실측(11-29) | `torch`·`tensorflow`·`jax`·`lightgbm`·`xgboost` **미설치**, `sklearn 1.9.1`(`MLPClassifier`·`HistGradientBoosting`) 가용 → P108/P120/P121은 sklearn만 사용 |
| numpy/pandas | `research/.p118/*.npz`·`.p119/bars.db` 처리에 필요 |
| 재현 명령(대표) | `python3 research/build_master_asset_manifest_20261202.py` (이 매니페스트) · `python3 research/audit_p2_p3_20261202.py --only all` · `python3 research/p108_lineage_selection_20261202.py` · `python3 research/.p118/{collect,build,mine,sensitivity,final,portfolio}.py` · `python3 research/.p119/{collect_up,collect_yf,build}.py` · `python3 research/.p123/v2.py` |
| 테스트 실행 | `python3 research/tests/<file>.py` (종료코드 0=PASS). `pytest`는 미설치 — 각 파일이 자체 러너다 |
| 독립 재현 패키지 | `audit_archive/repro/` (P3 스키마·스크립트·기대값) |

---

## 3. 전체 데이터 자산

### 3-1. 시장·수집 개요

| 시장 | 종목·유니버스 | 주기 | 기간(라이브) | 해상도 | 원천 |
|---|---|---|---|---|---|
| UP | KRW 302~306마켓 | 5분 | 2026-11-16 13:15 ~ 12-02 21:38 | 1분봉·15초 호가·5분 마이크로 | 업비트 공개 REST/WS |
| KR | 3,234종목 순환(가격 ≥1,000원, 우선주·ETF 제외) | 평일 5분(09:00~15:45) | 2026-11-26 09:00 ~ 12-02 15:44(+이력 11-10~) | 1분봉·일봉 | 네이버·야후 |
| US | 1,400 + 100 = 최대 1,500 | 5분(월 18:00~토 10:15 KST) | 2026-11-17 ~ 12-02 21:33(+이력 통합 8.37M행) | 1분봉·1시간봉·일봉 | 야후(프리/애프터 포함) |

### 3-2. DB 목록 — 스키마·행 수·기간 (핵심 10종)

| DB | 경로 | 크기 | 주요 테이블(행 수) | 기간 | 공유 |
|---|---|---|---|---|---|
| `upbit_1m.db` | `scheduled-actions/📈-업비트-모의투자-분석/state/` | 305.3MiB | `candles_1m`(1,579,185) · `bar_receipts`(1,556,377) · `collect_runs`(900) · `fetch_log`(306) · `market_visit`(306) | 11-16~12-02 | **제한**(원시 시세) |
| `upbit_1m.replica.db` | 〃 | 290.1MiB | 동일(복제) 1,509,646행 | 11-16~12-02 10:29 | 제한 |
| `upbit_micro.db` | 〃 | 28.6MiB | `micro_5m`(351,752) · `micro_runs`(1,165) | 11-27~12-02 | 집계(공개 가능) |
| `upbit_ob_hf.db` | `scheduled-actions/⚡…/state/` | 68.8MiB | `ob_hf`(987,650) · `snaps`(3,275) | 11-29~12-02(7일) | 제한 |
| `upbit_ob_compact.db` | `research/state/` | 3.16MiB | `ob_feat_5m`(26,633) · `ob_feat_day`(812) · `ob_event`(177) | 11-29~12-01 | 집계(공개 가능) |
| `kr_1m.db` | `scheduled-actions/🇰🇷…/state/` | 275.4MiB | `candles_1m`(1,762,802) · `bar_receipts`(1,683,931) · `fetch_log`(3,234) | 11-26~12-02 | 제한 |
| `us_1m.db` | `scheduled-actions/🇺🇸…/state/` | 135.2MiB | `candles_1m`(847,986) · `bar_receipts`(845,121) · `fetch_log`(2,487) · `partial_minutes`(494) | 11-17~12-02 | 제한 |
| `rec_live.db` | `scheduled-actions/🚀…/state/` | 37.7MiB | `surge_event`(2,742) · `recommendation`(2,424) · `rec_state`(2,295) · `dual_time_eval`(2,254) · `missed_surge`(2,699) · `judgment_record`(2,424) · `gate_eval`(2,424) | 11-24~12-02 | 공개 가능(토큰·PII 없음) |
| `p108_engine.db` | `scheduled-actions/🔬-자가발전…/state/` | 111.8MiB | `p108_samples`(165,684) · `p108_trials`(7,942) · `p108_candidates`(26,138) · `p108_rounds`(248) · `p108_promotions`(6) | 11-21~12-02 | 공개 가능 |
| `knowledge.db`(P108) | 〃 | 284.5MiB | `research_panel`(658,239) · `rotation_runs`(819) · `rotation_steps`(3,852) · `strategy_registry`(816) · `candidate_trials`(11,152) | 11월~12-02 | 공개 가능 |

> 나머지 18종(US knowledge·rec_ledger, KR vcp/s16, P108 binance/arms, overlay 3종, P78/P1P2/time-gate 원장, 초기 `research_history_data.db`·`kr_alpha.db`·`sparse_grid.db`)의 **전체 테이블·컬럼·행 수**는 매니페스트 `databases[]`에 있다(핵심 28개·2,217.7MiB).

### 3-3. 필드 의미·단위(대표)

| 테이블 | 필드 | 단위·의미 |
|---|---|---|
| `candles_1m`(UP) | `ts_utc`/`ts_kst` | ISO TEXT(KST)·분봉 시작 시각 |
| `candles_1m`(KR/US) | `ts_utc`, `ts_kst` | epoch 정수·분봉 시작 |
| `candles_1m` | `open/high/low/close/volume/trade_price` | 가격(원/달러), 거래량, UP `trade_price`=당분 종가 |
| `bar_receipts` | `received_at` | 수집기가 **최초 수신**한 시각(지연 측정의 기준) |
| `micro_5m` | `spread_bp10`, `bid_depth5_krw`, `buy_ratio_bp`, `net_buy_krw` | 스프레드 bp, 5단 잔량(원), 매수비중 bp, 순매수(원) |
| `ob_hf` | `ask1/bid1/ask1_sz/bid1_sz/spread_bp10/imb5_bp` | 15초 호가 스냅숏(가격·잔량·불균형) |
| `surge_event` | `rise_window_sec`, `jump_pct`, `lag_detect_sec`, `send_state` | 급등 판정 창(초)·상승률(%)·감지 지연(초)·발송 상태 |
| `p108_samples` | `f0~f17`, `m0~m13`, `h0~h15`, `net_pct`, `lab5` | 피처·마이크로·HF·라벨(순손익 %) |
| `forecast_immutable_ledger.jsonl` | `seq`, `prev_hash`/`hash`, `exp_rise_pct`, `p_up*` | append-only 해시 사슬·예상 상승률·확률 |

### 3-4. 이력 파트·분할·압축·복원

| 시장 | 라이브 | 이력 파트 | 통합 조회 | 절체 이력 |
|---|---|---|---|---|
| KR | 275.4MiB·1,762,802행(11-26~12-02) | 4개(`kr_1m_hist_20261119_20261126_full.db` 등) | **8,924,152행(11-10~12-02 연속)**, 물리 13,243,165(부품 중복 4.3M) | 11-25·11-27·**12-02 08:55** (484.5→233.9MiB) |
| US | 135.2MiB·847,986행 | 5개(pre20261116·19·20·23·27) | **8,372,750행·2,486종목**·수신 3,105,716, sha `0783449c…` | 11-25·11-26·**12-02 17:36** (456.7→112.0MiB) |
| UP | 305.3MiB·1,579,185행 | 1개(`upbit_1m_hist_pre20261121_20261127T160659.db`) | 라이브 ∪ 파트(라이브 우선) | 11-27 16:07(405.3→172.4MiB) |

- **원칙**: 전량 바이트 백업(`*_precutover_*.db`) → 이력 파트 = 라이브 바이트 사본 → 새 라이브 = 최근 세션만 정렬 INSERT → **행·지문·영수증·quick_check·쓰기시험** 전항목 PASS 후 `os.replace` 원자 교체 → `*_history_manifest.json` 원자 갱신.
- **복원**: UP 87차 엔진·US 87차 엔진·KR v4 모두 원본 삭제 없이 보존(롤백 가능). US 12-02 백업 `us_1m_precutover_20261202T173637.db`(478,924,800B).
- **압축**: 15초 호가 원본은 7일만 보관 → `p4_ob_compaction`이 5분 특징 8,878버킷/일·1.23MB/일(원본 대비 16.3배 감소)로 보존. 원본 삭제 후 재현 시험 300/300·50/50 일치.

### 3-5. 공유 가능 vs 제한

| 구분 | 대상 | 근거 |
|---|---|---|
| **공개 가능** | 스키마·행 수·기간·결측·지연(`data_manifest/`), 연구 보고서·평가 JSON, 전략 원장·공식, Shadow 원장, 예측 원장(파생), 집계 통계 | 프로젝트가 계산한 결과물 |
| **공유 제한** | 3시장 원시 1분봉·15초 호가·일봉 DB(합계 4.7GB), `.p118/.p119` 대용량 피처(.npz 323MB+), P120/P121 모델 아티팩트 | 업비트·KRX·네이버·야후 모두 **원시 시세 제3자 재배포 불허** · GitHub 100MB 파일 제한 |
| **비공개(절대)** | `research/.telegram_config.json`(bot_token·chat_id), 텔레그램 방 ID·봇 핸들, API 키, 개인정보 | 개인정보·비밀값 — 12-02 `git filter-repo`로 **과거 이력에서도 제거**(원격 재스캔 PII 0건) |

- 원시 데이터가 필요하면 `data_manifest/DATA_ACCESS_GUIDE.md`의 재수집 경로(공개 API)·gzip 비율·전달 옵션을 따른다. **대용량 원본을 무조건 복제하지 않는다.**

---

## 4. 수학적 공식·패턴·알고리즘 계보 (37항목)

> 표기: **상태** = 승격/관측/보류/기각/폐기. 모든 수치는 **왕복 비용 차감 후** 건당 순수익이다.
> 전체 37항목의 수식·변수·문턱·근거 경로·실패 원인은 매니페스트 `formulas[]`에 동일하게 들어 있다.

### 4-1. 계보 한 장

```
S1/S3/S6 (11-16 초기 기준선)          → GEN2 / GEN16 (2세대)          → GEN3 (UP_MR120, 현행 기준선)
   └ ACCEL/ZVOL2.5/ACCELxWAVE (초기 자동연구)
P78 (패턴 LRQ80, 3시장) → P91 (상승지속) → P100 R2 (장세게이트) → P101 / P101C (할인·가속)
P108 엔진 (1.0→1.3.0) ─┬─ P110 C3 · P113(첫 승격)
                       ├─ P111 (15초 호가 16피처)
                       └─ P112 (1분봉 전체 역추출 · 청산 틀 교체)
P114~P117 (지정가·MFE/MAE·4~48h·세계 10기법) — 전부 기각/0건
P118 (일봉 1~3년) → P119 (1h·4h 3년) → P120 (MLP·HGB) → P121 (US 1h) → P123 (기호 회귀 v1/v2)
P1/P2 동결 원형 (54차) · U1/U2 미포착 전조 (P1-B) · P4 호가 5분 압축
```

### 4-2. 핵심 공식 (요약표)

| ID | 시장/주기 | 진입 조건 | 청산·비용 | 상태 | OOS(비용후) |
|---|---|---|---|---|---|
| **S1** | UP 5분 | `vol5 ≥ 3×avg60 ∧ ret5 ≥ +0.5% ∧ 상승봉 ≥ 3/5` | TP5/SL3/30분 | 기준선 | 음수(대조군) |
| **GEN2** | UP 1분 | `ret60 ≤ −2.0% ∧ 거래대금 1천만~1억` | 120분 | 기준선 | 음수 |
| **GEN16** | US 1분 | `ATR60 ≥ 0.60% ∧ 거래대금≥직전60분·$1M ∧ 시장 중위 ≤ −0.38%` | TP5/SL3/60분 | 기준선 | 음수 |
| **GEN3** | UP 1분/5분 판정 | `(close−day_low)/(day_high−day_low) ≤ 0.15 ∧ ret60 ≤ −1.5% ∧ 거래대금60 ≥ 1,000만` | 120분·실측 0.506~0.573% | **운영 기준선** | **−0.466%/건**(2,871청산) |
| **P78** | 3시장 | LRQ80 패턴 점수(동결) | 러너 | 중지 | 과거 3시장 음수 |
| **P91** | UP | `ret30 ≥ 0.527% ∧ ret5 ≤ −0.667% ∧ ATR15/ATR60 ≤ 0.810` | 동결 | 중지 | 전진 우위 실패 |
| **P100-R2** | UP | 차단: `btc_ret60 ≥ 0` | GEN3 | 관측 | Δ+0.170%p(차단율 31~35%)·슬롯 악화 |
| **P101** | UP | `close/max(high,1440분) − 1 ≤ −10% ∧ tv60 ≥ 1억` | 트레일12·24h | 초안(미등록) | 문서값 재현 불가 |
| **P101C** | UP | `ret5 ∈[+1.6,+5%) ∧ vol_ratio ≥5 ∧ range_pos ≥0.75` | GEN3 | 중지 | IS +0.214 / OOS −0.900 |
| **P108** | UP | 피처 조건 그리드(시험 7,942) | TP4~6/무손절/120분/3슬롯 | 운영(연구) | 표본 165,684·승격 6(reference) |
| **P110 C3** | UP | C3 조건 | TP3/60분 | 관측 | 27청산 −0.68% |
| **P113** | UP | `ret_from_open ≥ 3.2189% ∧ ret60 ≥ 4.6296%` | TP5/120분 | 중지 | OOS +1.41 → 전진 −2.066 |
| **P118 KR_M** | KR 일봉 | `r5 ≤ −7.5% ∧ rs5 ≥ −3% ∧ gap1 ≥ +1%` | TP5/10일 | 관측(🌟) | **+2.56%**(414건·승률 87.7%) |
| **P118 KR_S** | KR 일봉 | `r5 ≤ −5% ∧ rs5 ≥ −5% ∧ gap ≥ +0.5%` | TP5/10일 | 관측 | +1.77%(1,752건) |
| **P118 US** | US 일봉 | `r5 ≤ −5% ∧ rs5 ≥ −5% ∧ gap ≥ +2%` | TP5/10일 | 관측 | +2.77%(142건) |
| **P118 UP** | UP 일봉 | `hh60 ≥ −3% ∧ vratio5 ≥1.6 ∧ c>MA20 ∧ BTC>MA60` | TP5/5일 | 관측 | +1.51%(158건) |
| **P119 주력** | KR 1h | `KOSPI 24h ≤ −3.54% ∧ rng24 ≥ 21.4%` | TP10/72h | 관측(🕒) | +2.02%(3,917건) |
| **P119 돌파** | KR 1h | `hh120 ≥ −0.5% ∧ vr6_24 ≥ 2.5` | TP10/72h | 관측 | +2.37%(133건)·초과 +2.51% |
| **P119 파라볼릭** | KR 1h | `rng24 ≥ 21.4% ∧ hh24 ≥ −0.46%` | TP10/72h | 관측 | +1.36%(660건) |
| **P120 A** | KR 1h | P119 주력 ∩ MLP알파 상위1%(봉 단위) | TP10/72h | 관측(🕒 4번째) | **+2.71%**(봉단위, 354건) |
| **P120 B** | KR 1h | MLP알파 상위1% 단독 | TP10/72h | 탈락 | +0.51%(CI −0.19) |
| **P120 C** | KR 일봉 | HGB clf 상위1% | TP10/10일 | 관찰(필터 전용) | +1.79%·MDD −55.8% |
| **P120 E** | US 일봉 | HGB clf 상위2% | TP10/10일 | 관측(🌟 5번째) | +2.03%/+1.89% |
| **P121 Z** | US 1h | HGB alpha(48h·TP10) 상위1% | TP10/72h | 관측(🇺🇸) | +0.71%(CI +0.01, 경계) |
| **P123 v2** | KR 1h | 필터(`breadth24 ≤ 0.12782 ∧ idx_ma60 ≤ −0.122528`) ∩ GP q5 | TP10/72h | KR 통과·관측 | **+5.52%**(226건, CI 하한 +3.12) |
| **U1/U2** | UP | `range_pos ≥0.60 ∧ dist_low60 ≥3%` (+`tv5_share ≥0.10`) | —(관측) | 관측 팔 | 리프트 2.50×(수익화 실패) |
| **P4-ob** | UP 5분 | 활동 시장 버킷 특징 20개 | — | 구현·미등록 | 복원 300/300 |

### 4-3. 기각·반증 계보 (생략 없이)

| ID | 가설 | 왜 기각됐나 |
|---|---|---|
| P102 | 다일 구조 78규칙 | OOS 0건 |
| P103 | 바이낸스 선행 | 3분 내 0.886 동시 반영 — 선행 정보 없음. 동반확인·추격금지·15분 +3% 후 −2.73% 역행만 남음 |
| P107 | 호가 280조합 | 전부 음수 |
| P114 | 지정가(메이커) | 1,560만 봉 0건 · 5분 대기 역선택 −54.2bp |
| P116 | 4h~48h 15분봉 | 13,860규칙 0건 · 검정력 부족(0.5% 검출에 32~206일) |
| P117 | 세계 10기법+ML | 상위5일 제외+FIFO 동시 통과 0건 · 1위는 하루 착시 |
| P101 | 24h −10% + 트레일12 | `roll_max_end` 미래참조 → 인과 수정 후 재현 실패 |
| P101C | 급등 가속 전조 | OOS 신호 소멸 |
| P120 B | MLP알파 단독 | 봉 단위 CI 0 포함 |
| P123 v1 | GP 전종목 랭킹 | G2(CI 하한>0) 88회 전패 |
| P113 | P108 첫 승격 | 전진 12청산 −2.066% |
| UP 1h 계열 | UP 시간봉 스윙 | 부호 반전(−0.45%) — 종결 |
| UP MLP | UP 신경망 | 일봉 AUC 0.51~0.60, 전 후보 음수 |

---

## 5. 전체 연구·검증 결과

### 5-1. 검증 규격 (공통)

| 항목 | 규격 |
|---|---|
| 시간 분할 | 시간순 **DEV 65% / OOS 35%**, 경계 엠바고(일봉 15일·1h 72h) |
| 진입 | 신호 다음 봉 **시가**(1분/1h/일봉) — 신호봉 종가 진입 금지 |
| 청산 | TP 지정가(갭 시가 체결) / 손절(같은 봉 동시 터치 시 **손절 우선**) / 만기 종가 |
| 비용(왕복) | UP 0.45~0.506%(실측 테이커), KR 0.25%, US 0.15%. P108은 실측 스프레드+0.10% |
| 통계 | 일(day) 블록 부트스트랩 95% CI 2,000회 · **상위 5일 제외** · PF · MDD |
| 포트폴리오 | 5슬롯 FIFO 20% 배분(또는 3슬롯) |
| 누수 방지 | 미래봉 **절단·교란 불변성**, 봉 단위 횡단면 순위, as-of 결합, 영수증 기반 지연 |
| 다중비교 | 시험 횟수 공개 + BH-FDR 0.05 |
| 판정 | 전진은 규칙별 **청산 25건 + 경과 21일** 성숙 후 |

### 5-2. 대표 연구 결과 (실측)

| 연구 | 표본·기간 | DEV / OOS / Shadow | 핵심 지표 | 결론 |
|---|---|---|---|---|
| GEN3 분해 | 2,871청산(11-24~12-02) | 1,557 / 1,314 / 2,871 | 평균 −0.4656% · 승률 35.8% · 비용 0.5729% | 악화 158건(−0.596)·66% 진입·34% 비용, 청산 개선 0 |
| P1-B 전조 | 패널 166,898·신호 794 | DEV +0.257 / OOS **−1.207** / Shadow net_tp5 −0.796 | MFE +4.36%인데 net −0.8% | 추세형 전조 개선 아님 |
| P108 계보 | 163,777행·124종목 | reference 8,102행 / forward 0 | A +0.025(에피소드 CI +0.371)·B +0.668(+0.299)·C −0.209·D −1.488·E −0.736 | 계승 A·B 두 축뿐 |
| 예측 원장 | 1,725행·채점 1,612 | backfill 1,712 / live 13 | MAE 1.0635%p · 목표적중 10.17% · Brier 0.2693(skill −0.0797) · AUC 0.5039 · 포착 1.67% · 집행가 순수익 −0.3149% · 승률 37.66% | 파이프라인 정상·예측력 음수 |
| P118 일봉 | 631,334봉(2023-08~2026-11) | 65/35·엠바고 15일 | KR 87.7%·+2.56 / US 81.7%·+2.77 / UP 75.9%·+1.51 | 불변성 7/7 PASS |
| P119 1h | 5,710,432봉 | 65/35·엠바고 72h | KR 주력 +2.02(CI +0.48)·돌파 +2.37(초과 +2.51)·파라볼릭 +1.36 | 데이 6~12h 전면 기각 |
| P120 | 일봉+1h | WF 4+4블록 | A +2.71(봉단위)·E +2.03·C +1.79·UP 전부 기각 | 규칙×모델 결합 |
| P121 | US 1h 1.45M봉 | DEV 474일 / OOS 256일 | Z +0.71(CI +0.01) · AUC 0.81 | 경계 후보 |
| P123 v2 | 3시장 1h | dev1/dev2/OOS | KR +5.52%(226건, CI 하한 +3.12) · US +2.11(CI −1.00) · UP +1.64(CI −0.04) | KR만 통과 |

### 5-3. 과적합·미래참조 사례 (정직한 기록)

1. **P101 `roll_max_end`** — 24h 고점을 판단 시점 이후 봉까지 포함해 계산 → 미래참조. 11-28 14:34 자진 적발·철회, 인과 수정 후 문서 수치(+3.14/+3.22%) 재현 실패.
2. **P120 일별 횡단면** — 1시간봉에서 `day = ts // 86400`으로 순위를 매겨 같은 날 늦은 봉 정보가 이른 봉 선택에 섞였다. 봉 단위로 고치자 A +3.39→+2.71, B 탈락, UP 1h 부호 반전. **러너 코드는 이미 봉 단위였고, 문서·보고 숫자만 부풀려져 있었다.**
3. **P108 선택 의존성** — 모집단 신호 7,406건 평균 −0.951%, 엔진이 하루 앞 10건을 고른 95건만 OOS +0.175%. 성과는 신호가 아니라 **선택 규칙**에서 나온다.
4. **P117 RSI14 한 봉 누출** — 불변성 시험이 적발 → 재빌드 PASS.
5. **예측 원장 훅 무성 실패** — 샌드박스 읽기전용으로 `live_hook` 0행(1,476행 전부 backfill)이었다. 예외를 삼키는 설계라 겉으로 증상이 없었다. 12-02 스풀로 수리 후 live 13행 기록.
6. **NUMERIC 착시** — 대시보드 분봉 ±189만 진동은 `COUNT(*)` 2.5초 중단 시 `fetch_log` 폴백 착시였다. `MAX(rowid)` 사다리·삭제 가드로 5회 연속 diff=0.

### 5-4. 재현

```
python3 research/audit_p2_p3_20261202.py --only all      # GEN3 분해·paired·Shadow 실측
python3 research/audit_p2_p3_20261202.py --only pairs    # 같은 진입·다른 청산
python3 research/p108_lineage_selection_20261202.py      # 5공식 동결·순위화
python3 research/p120b/rev120.py                          # P120 봉 단위 재검증
python3 research/.p118/{collect,build,mine,sensitivity,final,portfolio}.py
python3 research/.p119/{collect_up,collect_yf,build}.py
python3 research/.p123/v2.py
```
- 입력 데이터 지문: US 통합 sha `0783449c…`, P108 표본 스냅숏 sha `c8ffdd5ee59065c4`, 예측 원장 head `7634889f…`.
- **재현 불가 항목**: 원시 시세(재배포 제한) — `data_manifest/`와 공개 API 재수집으로만 가능.

---

## 6. 자동 연구·개발·분석·진화 시스템

### 6-1. 예약 작업 전수 (프로젝트 34개)

| 구분 | 개수 | 목록 |
|---|---|---|
| **활성** | **21** — 체크형 **20**(상한 20) + 04시 직접 1 | ⚡호가HF · 🇰🇷한국장일간재탐색 · 🇰🇷한국주식 · 🇺🇸us시간봉신경망 · 🇺🇸미국주식 · 🌟일봉스윙 · 🌅04시보고 · 🏛️POSID · 📈업비트모의 · 📉스캔커버리지 · 📊전진검증채점 · 🔬gen3-2x2 · 🔬gen3-트레일3 · 🔬p1-p2 · 🔬p100 · 🔬p110-c3 · 🔬up-entry-gap · 🔬up-수신정렬 · 🔬자가발전 · 🕒kr-1h · 🚀실시간추천 |
| **중지(paused)** | 10 | 🇺🇸US DB 분할(1회 완료) · 🔍66차(1회) · 🔬gen3-a-b · 🔬p101c · 🔬p113 · 🔬p78 · 🔬p91 · 🔬up-시간대 · 🧠p120(1회) · 🪙UP DB 분할(1회) |
| **미등록 초안** | 3 | 🔬p101-깊은할인 · 🗄️호가압축보존 · 🛡️정지감시 |
| 내부(비프로젝트) | 3 | heartbeat · explore-offer-review · my-day-preparation |

- 주기: 수집·채점·추천 5분, 자가발전·1h/일봉 스윙 15분, 04시 보고 daily 04:00, 스캔 커버리지 평일 16:20, POSID 15분.
- 실행 코드·주기·마지막 실행은 `audit_archive/operations/scheduled_actions_src/<액션>/{action.md,check.sh,meta.json}`에 전부 공개.

### 6-2. 자가진화

- **P108 엔진 1.3.0**: 후보 생성(피처 조건 1~3중) → 시험(DEV→OOS) → 게이트(다중비교·정밀도 기저·순수익 CI·표본) → 승격/기각 원장. 누적 시험 7,942 · 후보 26,138 · 승격 6(reference) · 기각 사유 8종 분포 공개.
- **P123**: 순수 NumPy GP(외부 라이브러리 0) + 체크포인트(45초 100세대·55초 120세대 이어받기·세대당 0.45초) → 기존 자가발전 회차에 끼워 넣어 슬롯 증가 0.
- **동결·관측**: `p108_shadow_arms.py`가 5공식을 spec hash로 동결하고 `reference`(동결 전)와 `forward`(20:45 이후)를 분리 기록.
- **설정상 존재 vs 실제 작동**: ① P108 표본 적재는 **설정상 켜져 있으나 12-01 23:32 이후 0행**(HF 색인·micro가 7초 예산 선소진) ② P111 HF 결합은 302종목 중 14종목만 ③ 호가 압축·P101·정지감시는 **정의만 있고 미등록**.

### 6-3. 장애 감지·복구·자원

| 장치 | 동작 |
|---|---|
| heartbeat | 액션별 `check_heartbeat.log` — 회차 누락·공백 실측 |
| `📉 스캔 커버리지` | 3시장 커버리지·fetch_errors·지연 실측(평일 16:20) |
| `safe_ro.py` | `-wal` 부재 시 `immutable=1` 폴백 — `ft-fail` 영구 수리 |
| `ro` 강제 | 모든 연구·Shadow는 `mode=ro`, 쓰기는 자기 `state/`만 |
| DB 분할 | 512MiB 상한 전 안전 절체(US 2거래일 주기·KR/UP 세션) |
| 예산 | 셸 회차 60초, 수집·연구 예산 분리(KR 42s·UP 16s·US 32s) |
| 사용량 | 한도 100%면 `check.sh`까지 정지 → 04:00 리셋. 11-24~11-29 5회 전면 정지 기록 |
| 외부 감시 | GitHub Actions 워치독(15분, 텔레그램 Secrets) — **플랫폼 정지 시 플랫폼 내 감시는 함께 멈춤**(구조적 한계) |

### 6-4. 현재 병목·미해결

1. **P108 표본 적재 정지**(12-01 23:32~) — 수리안(HF 색인 격회차·적재 우선)은 라이브 엔진 변경이라 승인 대기.
2. **KR 순환 처리량** — 9→58종목/회차 수리는 재현 검증만 끝났고 운영 실측은 12-03 장 시작.
3. **예측력 자체** — Brier skill −0.079, AUC 0.504, 집행가 순수익 −0.315%p.
4. **외부 생존 경로** — A(GitHub Actions)/B(VPS) 미결, 플랫폼 내 Python 단독 생존 없음.
5. **예약 20개 통폐합** — 사용자 지시(11-29 15:58) 후보만 정리, 실행 안 됨.
6. **P111 T3 불변성 회귀** — §9 참조.

---

## 7. 텔레그램 알림 시스템

### 7-1. 구조

```
수집/원장 ──► rec_surge_alert.py (3단계 판정·중복·상한)
                 │
                 ├─► alert_dedupe.decide(kind,key)  ── 24h 창·지문 중복 제거 원장
                 └─► telegram_reporter.Telegram.send(text, refs)
                          ├─ .telegram_config.json (bot_token, chat_id)  ← 값 비공개
                          ├─ 발송 원장(state/telegram_delivery.jsonl)  (append-only)
                          └─ rec_ledger.message_link (추천↔메시지 연결)
```

### 7-2. 알림 종류·양식 (`msg_tag`)

| 말머리 | 언제 | 예 |
|---|---|---|
| `[급등 전조]` · `[급등 전조 · 미검증 참고]` | 검증 통과/미검증 사전 신호 — 매수 검토 여부와 무관하게 즉시 | 종목명(코드)·상승률·근거·확률·예상 상승폭 |
| `[급등 진행 중]` | +5% 충족 **그리고 지금도 진행 관측** | 5단 시각·추격 금지·분할익절 참고(P107) |
| `[매수 검토]` | 3중 잠금+11조건 통과 | **현재 0건**(잠금) |
| `[정기 · 🪙업비트]` | 5분 회차 정기(30분 요약은 11-27부터 내부 `absorbed`만) | 시장 요약·보유·이벤트 |
| `[속보 · 🪙업비트]` | +5% 급등 누적·체결·청산 | 즉시 |
| `[아침 브리핑 · 08:30]` | 간밤 US·오늘 KR/UP 보유·세종·대전 날씨 | 1일 1회 |
| `[일일 GPT 검수용 현황팩 · 06:00]` | 수집·무결성·전략 8종·TOP3 | 2메시지·각 3,700자 |
| `[04:00 종합 보고]` | 일일 보고서(.md/.json) | 12-02 `message_id=2875` |
| `[POSID]` | 우체국금융개발원 이전 소식 | 내용 서명 중복 방지 |

### 7-3. 중복·재시도·전송 검증

- **중복**: 같은 사건·같은 단계 금지, 전조→진행 1회 상태 변경, 종목 1시간 중복 금지, `alert_dedupe` 24h 창, POSID 내용 서명.
- **상한**: 11-29 사용자 지시로 `0=무제한`(회차·일일). 잔여 `max_quote_per_round=4`만 남음.
- **재시도**: `send()`는 실패해도 예외를 올리지 않고(체크 보호) 실패를 원장에 남긴다. 다음 회차가 다시 시도. HTTP 400(HTML `<` 미이스케이프)은 `html.escape`/`tg_html_safe`로 수리(2.5.1).
- **전송 성공 검증**: Telegram API 응답의 `message_id`·`http_status`·`text_sha256`을 append-only 원장에 기록. **서버 접수(server_accepted)만 실측**이고 단말 수신·열람은 `unmeasured`(추정 금지).
- 실측: `rec_live.message_link` 251건 · `delivery_attempt` 262건 · 최근 message_id 3001(18:44 테스트).

### 7-4. 설정·비밀값 안전 연계 (값 없음)

| 항목 | 내용 |
|---|---|
| 설정 파일 | `research/.telegram_config.json` — 키 `bot_token`, `chat_id` **2개뿐** |
| 공개 여부 | **게시되지 않음**(아카이브 매니페스트에 없음) |
| 환경변수 이름 | 운영 코드: `TG_DELIVERY_LEDGER`, `REC_LEDGER_DB`, `TG_MOCK_DIR` · GitHub Actions: `TG_BOT_TOKEN`, `TG_CHAT_ID`(Secrets) · 예시: `audit_archive/.env.example`의 `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID` |
| 주입 방법 | (1) 로컬은 `.telegram_config.json` 파일 권한 제한 (2) GitHub Actions는 **Repository Secrets** `TG_BOT_TOKEN`·`TG_CHAT_ID` → env 주입 (3) 코드는 env→파일 순으로 읽고, 값이 없으면 조용히 건너뛴다 |
| 금지 | 공개 저장소·원장·채팅 본문·로그에 토큰·chat_id 기재 금지. `_scrub()`가 토큰을 `***`로 치환 |
| 이력 정리 | 12-02 `git filter-repo`로 과거 커밋의 방 ID·봇 핸들 제거, 원격 재스캔 **PII 0건**(blob 12,314) |
| Codex용 최소권한 제안 | **별도 봇/별도 chat**을 사용자 승인 하에 발급(기존 토큰 재사용 금지). 값은 Codex 환경의 별도 Secret에만 두고, 알림 머리표는 `[GPT][Codex]`로 구분. Pickle 인증을 재사용한다고 가정하지 않는다 |

---

## 8. ntfy — 실제 검색 결과

**결론: 운영에서 사용하지 않는다(미사용). 구현 흔적은 미등록 초안 1건뿐이다.**

| 발견 위치 | 내용 | 상태 |
|---|---|---|
| `scheduled-actions/🛡️-파이프라인-정지-감시/check.sh`·`action.md` | `status.json` 30분 초과 시 ntfy 토픽으로 경보 | **미등록 초안** — `registered_at` 없음, `runs/` 없음, 실행 0회 |
| `research/reliability_improvement_plan_20261118.md`·`operational_verification_20261118.md`·`integrated_benchmark_20261118.md` | 11-18 설계 검토 — ntfy를 예비 채널로 두는 안 | 문서만 |
| `dashboard-repo/.github/workflows/watchdog.yml` | 15분 워치독 — **현행은 텔레그램 Secrets 사용** | 운영(ntfy 아님) |
| 그 외 `research/`, `scheduled-actions/` | 검색 히트 없음 | — |

**위험(그대로 보고)**: 초안 `check.sh`에 ntfy 토픽 문자열이 하드코딩되어 있고 이 파일이 **공개 감사 아카이브에 게시**된다. ntfy는 **토픽명이 곧 비밀번호**이므로 ① 새 비공개 토픽 발급 ② 토픽은 Secret으로만 주입 ③ 초안에서 문자열 제거(또는 초안 폐기) 중 하나가 필요하다. 이 문서에는 토픽 값을 쓰지 않았다.

**Codex 대체 경로 절차(값 없이)**: ① 사용자가 ntfy 앱에서 새 토픽을 **비공개로** 만들고 구독 ② 토픽을 Codex 환경 Secret(예: `NTFY_TOPIC`)에만 저장 ③ 전송 스크립트는 `os.environ["NTFY_TOPIC"]`을 읽고, 없으면 전송하지 않는다 ④ 전송 검증은 ntfy publish 응답의 `id`와 앱 수신 확인으로 2단 기록 ⑤ **공개 토픽 자동 생성 금지**.

---

## 9. 재사용 가능한 연구·기술 자산 분류

| 분류 | 자산 | 재사용 방법 |
|---|---|---|
| **검증된 공식(전진 중)** | P118 KR_M/S·US·UP · P119 주력/돌파/파라볼릭 · P120 A/E · P121 Z · P113(중지) | 수식·문턱·청산·비용이 `formulas[]`에 고정. 새 계통은 **동일 표본 A/B**로만 비교 |
| **관측 중(승격 전)** | P100 R2 · P110 C3 · P108 A/B · U1/U2 · P1/P2 | 판정 전이므로 성과 인용 금지. 관측 원장만 공유 |
| **기각·반증(재사용 금지)** | P101·P101C·P102·P103·P107·P114·P116·P117·P123 v1·UP 1h 계열 | 실패 원인을 설계에 반영(같은 가설 반복 금지) |
| **재사용 코드** | `safe_ro.py`·`wal_replica.py`·`us_market_calendar.py`·`kr_history/us_history`·`forecast_ledger/eval`·`alert_dedupe`·`telegram_reporter`·`scan_coverage`·`p4_ob_compaction`·`gen3_causal_common` | 라이선스: 자체 작성. 경로·SHA로 고정 인용 |
| **수집·DB 기술** | 5분 3시장 수집기 · 15초 호가 · 마이크로 · 512MiB 안전 분할(US p87·KR v4·UP p88 v2) · 이력 파트 통합 조회(manifest v2) · `MAX(rowid)` 사다리 · immutable 폴백 | 코드+절차+검증항목이 함께 공개 |
| **연구·검증 방법론** | 시간순 65/35+엠바고 · 일블록 부트스트랩 · 상위5일 제외 · 5슬롯 FIFO · 미래봉 절단·교란 불변성 · paired 동일진입 청산 비교 · Oaxaca 분해 · BH-FDR · Walk-Forward · 봉 단위 횡단면 | **공통 검증 계약**으로 재사용(§5-1) |
| **자가진화·복구** | P108 후보→시험→승격 원장 · P123 GP 체크포인트 · 순환 상태기계 · `ro_immutable_clean_wal` · 커버리지 경보 · `find_stale` 수리 · 스풀 병합 | 구조만 이식, 파라미터는 환경별 재검증 |
| **실패 사례** | GEN3 얕은 눌림·지연 수신 · P101 미래참조 · P108 선택 의존성 · P120 일별 누수 · P111 불변성 회귀 · 예측 원장 훅 무성 실패 | 설계 체크리스트로 |
| **환경 종속·공유 제한** | 원시 DB 4.7GB · `.p118/.p119/.p120` 피처(.npz) · 모델 `.joblib` · torch/tf 미설치 · 60초 셸·4초 백그라운드 · 무료 한도 정지 | 이전 시 재수집·별도 전달·환경 명시 |

---

## 10. 통합 매니페스트 (`master_asset_manifest_20261202.json`)

- **경로**: `research/evaluation_summaries/master_asset_manifest_20261202.json` (186,125B)
- **게시 경로**: `audit_archive/research/evaluation_summaries/master_asset_manifest_20261202.json`
- **최상위 키**: `repo`(URL·HEAD·커밋 수) · `archive`(파일 수·바이트·카테고리·비밀 스캔) · `documents`(대표 보고서 14 + 인덱스) · `sources`(48모듈: 경로·URL·SHA256·커밋·역할·활성/과거) · `databases`(29항목: 테이블·컬럼·행 수·기간·공유 등급) · `history_parts`(3시장 파트·통합 행수·sha) · `actions`(34개: 주기·상태·게시 경로) · `formulas`(37) · `research_results`(9) · `tests`(18: rc·결과·소요) · `telegram` · `ntfy` · `asset_classes` · `limits`.
- **자기 참조 회피**: 매니페스트 자신이 포함된 커밋 SHA는 파일 안에 쓸 수 없으므로 `repo.head_commit_at_build`(게시 직전 `ee1fbb30`)만 기록하고, **게시 커밋 SHA는 이 문서 §11**에 적는다.
- **스냅숏 기준**: `archive.published_files`·`published_bytes`는 매니페스트 생성 시점(21:35) 값이다. 게시 후 최신 값은 `audit_archive/manifest.json`과 이 문서 §11에 있다(파일 수는 게시 후 2,880).
- **누락**: `archive.excluded` 75,058파일(대용량·중복·캐시·비밀 설정) — 개별 사유는 매니페스트 `excluded_files_this_run`과 `manifest.json` `exclude_reason`에 있다. 대표: `upbit_1m.db`(305MiB)·이력 파트·`.npz`·`.joblib`·`__pycache__`.
- **중복**: 동일 내용 113파일은 내용 해시로 한 번만 게시(`duplicate_content_files`).

### 10-1. 테스트 실제 결과 (2026-12-02 21:4x 재실행)

| 파일 | 결과 | 요약 |
|---|---|---|
| `tests/test_forecast_eval.py` | **PASS** | Ran 24 tests OK |
| `test_causal_invariance_common.py` | **PASS** | T1/T2/T3 PASS · 신호 1,846/1,846 일치 · 111.9s |
| `test_p108_data_normalization.py` | PASS | 5 checks |
| `test_p108_ingest_priority_20261202.py` | PASS | 4 checks |
| `test_p108_round_metrics_20261202.py` | PASS | 6 checks |
| `test_p108_shadow_arms_20261202.py` | PASS | 12/12 |
| `test_p113_exit_upgrade.py` | PASS | — |
| `test_p122_fixes.py` | PASS | — |
| `test_p123_gp.py` / `test_p123_selfevolve.py` / `test_p123_v2.py` | PASS | all pass / PASS / PASS |
| `test_p2_hold_pending_oos_20261202.py` | PASS | 4/4 |
| `test_p4_ob_compaction_20261202.py` | PASS | 7/7 |
| `test_prediction_research_focus_20261202.py` | PASS | — |
| `test_upbit_p1_p2_deep_research.py` | PASS | 7/7 |
| `test_upbit_p1_p5_research.py` | PASS | 8/8 |
| `test_audit_p2_p3_20261202.py` | PASS | T1~T6 |
| **`test_p111_hf_orderbook.py`** | **FAIL(T3)** | T1·T2·T5 PASS / **T3 과거 불변성 17/25** (11-29 25/25 → 12-02 17/25) |

> **T3 FAIL은 새 발견이다.** 15초 호가 피처가 미래 스냅숏 교란에 25마켓 중 8마켓에서 변했다는 뜻으로, P111이 이미 승격 0건·관측 상태라 운영 영향은 없지만 **불변성 계약 위반**이다. 원인은 확정하지 못했다(수집 호가 스냅숏 밀도 변화·스냅숏 경계 선택 의심). 이 작업은 소스 수정이 금지되어 **고치지 않고 그대로 보고**한다.

---

## 11. 게시·원격 검증 (실행 기록)

- 게시 명령: `python3 audit_sync/sync_audit_archive.py --resumable --event research-complete`

| 항목 | 값 |
|---|---|
| 1차 run_id | `20261202T220912-445e72` |
| 1차 게시 커밋(보고서·매니페스트 최초 게시) | **`e372f60e995797a3a554fdbc90708c86499480d9`** (`e372f60e`) |
| 2차 run_id(§11 결과 반영) | `20261202T221349-4a2ab6` — changed 117 · **deleted 0** · PASS |
| 2차 게시 커밋 | `360660981a47260183212a1cd9062fbfccd13593` (`36066098`) |
| 원격 검증 커밋(각 회차 위) | `1f467a05` — `audit_archive: remote verify 20261202T220912-445e72 (PASS)` |
| changed / deleted(1차) | 166 / 1(휘발성 `pending_report.json` — 보고 큐 파일) |
| 비밀정보 스캔 | **findings 0 (PASS)** — 파일 173·80.9MB 스캔, 캐시 2,772 |
| 원격 대조 | **PASS** — local_head = remote_head `e372f60e…` · tree 2,950=2,950 · missing/unexpected/hash_mismatch 0 |
| 게시 후 아카이브 | 2,880파일 · 256,827,107B · 카테고리 합계 일치 |
| 사람이 읽는 무결성 장부 | `audit_archive/audit/integrity_summary.json` · `secret_scan_report.json` · `remote_verify.json` |

- 원격 실제 존재 확인(공개 URL):
  - https://github.com/mju1417-max/market-dashboard/blob/main/audit_archive/research/reports/master_asset_export_20261202.md
  - https://github.com/mju1417-max/market-dashboard/blob/main/audit_archive/research/evaluation_summaries/master_asset_manifest_20261202.json
  - https://github.com/mju1417-max/market-dashboard/blob/e372f60e995797a3a554fdbc90708c86499480d9/audit_archive/research/reports/master_asset_export_20261202.md (커밋 고정 링크)
- **자기 참조 한계(정직하게)**: 이 §11 표를 채워 다시 게시하면 문서 바이트가 바뀌므로 그 재게시 커밋 SHA는 이 문서 안에 고정할 수 없다(1차 `e372f60e` → 2차 `36066098` → 3차는 이 표 갱신분). **파일별 최종 SHA-256·바이트·mtime은 `audit_archive/manifest.json`의 `files[]`**에 항상 최신으로 남고, 원격 HEAD는 `git ls-remote`로 확인할 수 있다.

---

## 12. 누락·공유 제한·미확인 (요약)

1. **원시 시세 4.7GB**는 공개하지 않는다 — `data_manifest/`(스키마·행수·기간·SHA)와 `DATA_ACCESS_GUIDE.md`(재수집·전송)로 대체.
2. **비밀값·개인정보**는 0건 게시(스캔 PASS). 과거 이력도 `filter-repo`로 정리됨.
3. **ntfy 토픽**은 초안 파일에 하드코딩된 채 공개되어 있다 — 값은 이 문서에 없으며, 사용 시 새 토픽 필요(§8).
4. **미확인**: 단말 수신·열람, 크레딧 실차감, P111 T3 원인, KR 순환 운영 실측(12-03).
5. **미구현**: P108 적재 수리(승인 대기), 예약 통폐합, 외부 생존 경로(A/B), 호가 압축 예약 등록, P101 초안 등록.
6. **실전 승격 0건** — 어떤 공식도 실거래·발송 잠금을 통과하지 않았다.

---

### 부록 A. 대표 경로 빠른 참조

| 무엇 | 어디 |
|---|---|
| 아카이브 안내·열람 가이드 | `audit_archive/README.md` |
| 이 문서 | `audit_archive/research/reports/master_asset_export_20261202.md` |
| 매니페스트 | `audit_archive/research/evaluation_summaries/master_asset_manifest_20261202.json` |
| 데이터 스키마 | `audit_archive/data_manifest/db_schema.json` |
| 수집 통계 | `audit_archive/data_manifest/collection_stats.json` |
| 접근·재수집 가이드 | `audit_archive/data_manifest/DATA_ACCESS_GUIDE.md` |
| 예측 원장 | `audit_archive/forward/prediction_ledger/forecast_immutable_ledger.jsonl` |
| 예측 평가 | `audit_archive/research/evaluation_summaries/forecast_eval_latest.json` |
| P108 승격·회차 | `audit_archive/strategies/p108_promotions.json` · `audit_archive/forward/p108_rounds.json` |
| 전진 원장(스윙) | `audit_archive/forward/swing_daily_shadow.json` · `kr_1h_swing_tick.log` · `us_1h_mlp_shadow.json` |
| 무결성·비밀 스캔·원격 검증 | `audit_archive/audit/{integrity_summary,secret_scan_report,remote_verify}.json` |
| 재현 패키지 | `audit_archive/repro/` |
| 테스트 | `audit_archive/tests/` |
