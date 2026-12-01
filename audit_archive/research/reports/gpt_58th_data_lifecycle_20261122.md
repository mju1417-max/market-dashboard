# 58차 — 데이터 수집·추출·보존·삭제 체계 최적화 (장기보존 카탈로그 + 4대 게이트 dry-run)

- 작성: 2026-11-22T14:23:21.656379+09:00 (KST) · 구현 `p58-lifecycle/1.0.0` · 카탈로그 스키마 `p58-catalog/1.0.0`
- 대상: GPT 지시서 「데이터 수집·추출·보존·삭제 체계 최적화」(#11951)
- 제약 준수: UP·KR·US 운영 수집기(`scheduled-actions/`), 동결 전략, 예산, `D70c`, 실거래 코드, 운영 원장 **무수정**. **실제 파일 삭제 0건**(dry-run). 금지 경로 외 신규 파일만 작성(`research/p58_data_lifecycle.py`, `research/verify_p58_data_lifecycle.py`, `research/.p58_lifecycle/`).

## 0. 성과지표 기준 — 저장량은 성과가 아니다

이 체계의 목적은 **디스크를 비우는 것이 아니다.** 판정 기준은 오직 아래 3개이며, 저장 절감은 그 3개를 해치지 않는 범위에서만 허용되는 부산물이다.

| 순위 | 지표 | 정의 | 이번 작업에서의 취급 |
|---|---|---|---|
| 1 | **급등 사전탐지율** | +3~5% 급등 **직전**에 경고가 나간 비율(사후 감지 제외) | 삭제 게이트 G3·G4가 이 지표의 입력(급등 사건·대조군)을 카탈로그에서 보존하는지 검사 |
| 2 | **최초 경고 선행시간** | 급등 시작 시각 − 최초 경고 시각(분) | 인과성 근거 레이어(`lt_causality_evidence`)에 판단시각·수신시각을 영구 보존 |
| 3 | **실제 비용 차감 매매 수익** | 수수료+스프레드+슬리피지 차감 후 순수익 | 성공·실패 거래 원장(`lt_trades`)에 순손익·MFE·MAE 그대로 보존 |

따라서 이 보고서의 dry-run 수치는 ‘얼마나 지울 수 있나’가 아니라 **‘지워도 위 3개 지표를 다시 계산할 수 있나’**의 답이다. 오늘 삭제 후보 0건은 실패가 아니라, 위 지표를 재계산할 수 없는 원시 파일을 지우지 않았다는 뜻이다.

## 1. 30초 요약

- 원시 수집 파일 **44개 / 259.66MB** 스캔. **삭제 후보 0건 · 실제 삭제 0건 · 해제 바이트 0** (44개 파일 SHA-256 전수 재계산 → 무변경 44건, 변경 0건).
- **압축 계획**: 지금 실행 가능 0건(모두 72시간 미경과). 72시간 경과 시 대상 **11개 / 250.47MB**, 실측 표본비율 0.087~0.234 → 예상 절감 **200.54MB**.
- **4대 게이트 차단 22건**: 특징 7건(890.07KB) · 비급등 6건(69.67MB) · 특징_비급등 4건(3.90MB) · 특징_SHA256 4건(0B) · SHA256 1건(0B). 파일별 상세는 5.1 표.
- 장기보존 카탈로그(`research/.p58_lifecycle/lifecycle_catalog.db`) 적재: 급등 사건 **3,110건**(업비트 1분봉 파생 2,813 + 기존 원장 297) · 비급등 대조군 **2,160표본** · 거래 **73건** · 특징 스냅샷 **505건** · 모델 버전 **5건** · 인과성 근거 **585건** · 무신호 회차 **3,321건** · 특징 채택/제외 이력 **62건**.
- 14일 보존기간 경과 시 삭제 후보가 될 수 있는 상한(게이트 전부 통과분) **185.20MB** — 오늘 실제 삭제 0건이며 이는 전망치다.

## 2. 계층 설계

| 계층 | 보존기간 | 내용 | 위치 |
|---|---|---|---|
| **L1 장기 보존** | 영구 | 급등 사건·비급등 대조군·성공/실패 거래·진입/청산 호가·특징 스냅샷·모델 버전·인과성 근거·검증 원장·무신호 회차 요약·특징 채택/제외 이력 | `research/.p58_lifecycle/lifecycle_catalog.db` |
| **L2 순환 보존** | 14~30일 | 상세 호가·체결·봉 원본(`book_*`, `trade_*`, `candle_*`, `.gz`) — 특징 추출·품질검증 완료 + 4대 게이트 통과 구간만 삭제 후보 | 원본 위치 그대로(현재 무변경) |
| **HOT** | 72시간 | 최근 원시 호가 — 무조건 보존(55차후속 P1의 72h 원시 보존과 정합) | 원본 위치 그대로 |

### 2.1 카탈로그 테이블(실측 행수)

| 테이블 | 행수 | 역할 |
|---|---|---|
| `lt_surge_events` | 3,110 | 급등 사건(+기존 원장 포착·성과) |
| `lt_control_samples` | 2,163 | 비급등 대조군(동시각·유동성·변동성 매칭) |
| `lt_trades` | 73 | 성공·실패 거래 원장(순손익·MFE·MAE) |
| `lt_entry_exit_quotes` | 6 | 진입·청산 호가 스냅샷 |
| `lt_feature_snapshots` | 505 | 특징 스냅샷(마스크 규칙 포함) |
| `lt_model_versions` | 5 | 모델·프로토타입 버전과 해시 |
| `lt_causality_evidence` | 585 | 인과성 근거(판단시각·수신시각·위반 여부) |
| `lt_verification_ledger` | 76 | 기존 검증 결과 원장(해시 포함) |
| `lt_quiet_rounds` | 3,321 | 시장 미변동/무신호 5분 회차 요약 |
| `feature_registry` | 62 | 특징 채택·제외 이력(재검증 예정일) |
| `raw_files` | 44 | L2 원시 파일 스캔 결과 |
| `raw_gate_results` | 176 | 파일×4대 게이트 판정 |
| `deletion_plan` | 0 | 삭제 예정(오늘 0건) |
| `compression_plan` | 11 | 압축 계획·실측 비율 |
| `source_manifest` | 10 | 입력 소스 해시·행수·창 |

## 3. L1 장기보존 계층 적재 결과

### 3.1 급등 사건

- 업비트 1분봉 302종목 · 2026-11-09T08:31:00+09:00 ~ 2026-11-22T14:00:00+09:00에서 E5(5분+3%)·E15(15분+5%)·E60(60분+5%) 규칙으로 **2,813건** 색인(같은 h분 창 안 중복 1회).
- 유형별: E15 613건 · E5 1,342건 · E60 858건
- 기존 운영 원장(`research/knowledge.db:event_outcome_ledger`) **297건**을 포착·성과(net_pnl d0/d1/d3/d5) 그대로 편입: KR 36건(포착 2건, 평균 d5 순손익 None) · UP 196건(포착 46건, 평균 d5 순손익 +1.6045) · US 65건(포착 11건, 평균 d5 순손익 -0.8021)
- 오늘(2026-11-22) 발생분 **67건**, 그중 원시 세션 창(09:00~13:20) 안 **45건** — 이 창의 원시 파일들이 사건 근거와 직접 겹친다.
- 전방 수익률(15분·60분)이 기록된 사건 **2,686건** — 사건→성과 재계산이 카탈로그만으로 가능.

### 3.2 비급등 대조군

- 사건별 **동일 분·24시간 거래대금 ±25%·배경변동성 ±30%** 최근접 8종목 매칭, 사건 ±90분 구간 제외 → **2,160표본 / 사건 1,145건**에 연결. 유형별 매칭률: E15 241/613(39.3%) · E5 511/1342(38.1%) · E60 393/858(45.8%).
- 매칭되지 않은 사건은 ‘비교 가능한 동시각 이웃이 없음’이며, 이 비율을 숨기지 않고 그대로 보고한다(57차 보고서 §3는 E5 21.7%·E15 23.2%·E60 18.2%였고, 이번 카탈로그는 13.7일 전체를 대상으로 해 표본이 다르다 — 직접 비교하지 않는다).
- 대조군 전방수익 평균 15분 -0.0984% · 60분 -0.3704%.
- 3시장 공통 대조군 요약(57차 §3 표에서 파싱, `granularity=aggregate`)도 별도 보존:
  - E15 pre_ret60 · 매칭 n=98 · 사건 +1.868% vs 대조군 -0.123% · SMD +0.64 · AUC 0.74
  - E5 pre_ret60 · 매칭 n=220 · 사건 +2.447% vs 대조군 -0.187% · SMD +0.70 · AUC 0.76
  - E60 pre_ret60 · 매칭 n=63 · 사건 +0.818% vs 대조군 -0.319% · SMD +0.43 · AUC 0.70

### 3.3 성공·실패 거래

| 트랙 | 건수 |
|---|---|
| US_GEN16 | 34 |
| UP_MOCK | 27 |
| KR_S16 | 9 |
| US_WAVE_RANK | 2 |
| KR_VCP | 1 |

- 결과 분포: loss 37건 · win 21건 · signal_only 9건 · open 3건 · no_fill 3건
- 승/패 **21승 37패**, 평균 순손익 **-0.2084%** (n=58)
- 최고 `UP_MOCK/KRW-TRUST` +12.500% · 최저 `UP_MOCK/KRW-PIEVERSE` -7.790%
- 원장은 append-only 원칙: 기존 트랙 파일(`forward_trades_*.json`, `portfolio.json`)을 **읽기만** 했고 카탈로그에 복제했다.

### 3.4 진입·청산 호가 · 특징 스냅샷 · 모델 버전

- 진입·청산 호가: **6건** (leg 분포: entry 3, exit 3) — `forward_ws.db:signals`의 실현 VWAP·스프레드·충족액. 원시 `quote_obs` 84,330행은 L2 계층에 그대로 둔다.
- 특징 스냅샷: **505건** (`ffl-feat/1.1.0-20261121`, 트랙별) — 마스크 규칙 `bar_ts + 60s <= decision_at`과 `first_received_at`을 함께 보존해 사후 누출 여부를 재검증할 수 있다.
- 모델 버전: **5건** — `p54::P1_rule_struct`(frozen, `94fc4b1b5f8b…`), `p54::P2_natural_rule_chase_demote`(frozen, `d5e5e3dece66…`), `p54frozen::P1_rule_struct`(frozen_protocol, `94fc4b1b5f8b…`), `p54frozen::P2_natural_rule_chase_demote`(frozen_protocol, `d5e5e3dece66…`) 등

### 3.5 인과성 근거 · 검증 원장

- 인과성 근거 **585건** (위반 **0건**) — feature_snapshot_mask 505 · tick 80
- 기존 검증 원장 **76개 파일** 전부 재적재(해시 포함), PASS 43건. 최신 2026-11-22T14:16:17.826353+09:00.

### 3.6 시장 미변동/무신호 회차

- 5분 회차 요약 **3,321건** (2026-11-09T07:07:00+09:00 ~ 2026-11-22T14:12:00+09:00), 무신호 회차 **1,956건**. 오늘 구간 112건 · 평균 조용비율 0.741.
- 정의: 5분 창에서 급등 사건 0건 **그리고** |5분 수익| < 0.5% 종목 비율 ≥ 0.95. 무신호 회차를 ‘데이터 없음’과 구분해 기록하는 것이 목적이다(미변동 구간을 나중에 ‘신호 실패’로 오독하지 않게 하기 위함).

## 4. 특징 채택·제외 레지스트리 (55~57차 실측 반영)

규칙: 모델 입력 채택은 **예측력(IC/AUC)·순수익 기여**가 확인된 특징만. 제외해도 평가 결과·근거·버전은 지우지 않고 재검증 예정일과 함께 남긴다.

| 특징 | 지표 | 값 | n | 판정 | 근거 |
|---|---|---|---|---|---|
| `arep300` | spearman_ic_fwd15 | -0.0132 | 7634 | **excluded_negative** | IC -0.0132 ≤ -0.005 (부호 반대) |
| `aunexp1800` | spearman_ic_fwd15 | +0.0204 | 8021 | **weak_hold** | 0.010 ≤ IC +0.0204 < 0.030 (약함, 보류) |
| `aunexp300` | spearman_ic_fwd15 | +0.0203 | 7634 | **weak_hold** | 0.010 ≤ IC +0.0203 < 0.030 (약함, 보류) |
| `bunexp300` | spearman_ic_fwd15 | +0.0242 | 7893 | **weak_hold** | 0.010 ≤ IC +0.0242 < 0.030 (약함, 보류) |
| `cvd1800` | spearman_ic_fwd15 | +0.0224 | 3009 | **weak_hold** | 0.010 ≤ IC +0.0224 < 0.030 (약함, 보류) |
| `cvd300` | spearman_ic_fwd15 | +0.0150 | 3009 | **weak_hold** | 0.010 ≤ IC +0.0150 < 0.030 (약함, 보류) |
| `ddepth300` | spearman_ic_fwd15 | +0.0023 | 4519 | **excluded_no_information** | abs(IC) 0.0023 < 0.010 |
| `dimb300` | spearman_ic_fwd15 | +0.0826 | 4519 | **adopted** | IC +0.0826 ≥ 0.050 |
| `dimb900` | spearman_ic_fwd15 | +0.1068 | 1356 | **adopted** | IC +0.1068 ≥ 0.050 |
| `disthigh60` | auc_event_vs_control | +0.5000 | 70 | **excluded_weak_auc** | abs(AUC-0.5) 0.00 < 0.10 외 2건 |
| `imb15` | ic_fwd60 | +0.0110 | 4801 | **weak_hold** | 0.010 ≤ IC +0.0110 < 0.030 (약함, 보류) |
| `imb15_qty` | ic_fwd60 | +0.0030 | 4801 | **excluded_no_information** | abs(IC) 0.0030 < 0.010 |
| `imb5` | ic_fwd60 | +0.0575 | 4801 | **exploratory_only** | 보고서 판정: 탐색 특징으로만 유지, 단독 매매전략 우선 개발 제외 · 미시 실호가 15분 순수익 -0.392%(n=22) 외 1건 |
| `imb_full` | ic_fwd60 | +0.0030 | 4801 | **excluded_no_information** | abs(IC) 0.0030 < 0.010 |
| `logtv60` | auc_event_vs_control | +0.8000 | 115 | **adopted_signal** | abs(AUC-0.5) 0.30 ≥ 0.20 (양방향 구분력) 외 2건 |
| `ofi1800` | spearman_ic_fwd15 | +0.0449 | 3009 | **adopted_candidate** | 0.030 ≤ IC +0.0449 < 0.050 |
| `ofi300` | spearman_ic_fwd15 | +0.0466 | 3009 | **adopted_candidate** | 0.030 ≤ IC +0.0466 < 0.050 |
| `ofi60` | spearman_ic_fwd15 | +0.0446 | 1744 | **adopted_candidate** | 0.030 ≤ IC +0.0446 < 0.050 |
| `ofi900` | spearman_ic_fwd15 | +0.0468 | 3009 | **adopted_candidate** | 0.030 ≤ IC +0.0468 < 0.050 |
| `range60` | auc_event_vs_control | +0.8000 | 115 | **adopted_signal** | abs(AUC-0.5) 0.30 ≥ 0.20 (양방향 구분력) 외 2건 |
| `ret15` | auc_event_vs_control | +0.6500 | 221 | **weak_hold** | 0.10 ≤ abs(AUC-0.5) 0.15 < 0.20 (약함) 외 2건 |
| `ret30` | auc_event_vs_control | +0.7000 | 232 | **adopted_signal** | abs(AUC-0.5) 0.20 ≥ 0.20 (양방향 구분력) 외 2건 |
| `ret300` | spearman_ic_fwd15 | -0.1913 | 4802 | **usable_inverse_only** | IC -0.1913 ≤ -0.030 (역방향 정보 — 롱 진입 신호로는 사용 불가) |
| `ret5` | auc_event_vs_control | +0.5900 | 235 | **excluded_weak_auc** | abs(AUC-0.5) 0.09 < 0.10 외 2건 |
| `ret60` | auc_event_vs_control | +0.7600 | 220 | **adopted_signal** | abs(AUC-0.5) 0.26 ≥ 0.20 (양방향 구분력) 외 2건 |
| `ret900` | spearman_ic_fwd15 | -0.1483 | 1570 | **usable_inverse_only** | IC -0.1483 ≤ -0.030 (역방향 정보 — 롱 진입 신호로는 사용 불가) |
| `tv300` | spearman_ic_fwd15 | -0.0083 | 3009 | **excluded_negative** | IC -0.0083 ≤ -0.005 (부호 반대) |
| `tv900` | spearman_ic_fwd15 | +0.0006 | 3009 | **excluded_no_information** | abs(IC) 0.0006 < 0.010 |
| `tvrel15` | auc_event_vs_control | +0.6100 | 111 | **weak_hold** | 0.10 ≤ abs(AUC-0.5) 0.11 < 0.20 (약함) 외 2건 |
| `tvrel30` | auc_event_vs_control | +0.6500 | 111 | **weak_hold** | 0.10 ≤ abs(AUC-0.5) 0.15 < 0.20 (약함) 외 2건 |
| `tvrel5` | auc_event_vs_control | +0.5200 | 196 | **excluded_weak_auc** | abs(AUC-0.5) 0.02 < 0.10 외 2건 |
| `upr15` | auc_event_vs_control | +0.7600 | 261 | **adopted_signal** | abs(AUC-0.5) 0.26 ≥ 0.20 (양방향 구분력) 외 2건 |
| `vol60` | auc_event_vs_control | +0.7400 | 114 | **adopted_signal** | abs(AUC-0.5) 0.24 ≥ 0.20 (양방향 구분력) 외 2건 |
| `vol60_ops` | spearman_ic_fwd15 | +0.0340 | 5120 | **adopted_candidate** | 0.030 ≤ IC +0.0340 < 0.050 |
| `z5` | auc_event_vs_control | +0.5600 | 83 | **excluded_weak_auc** | abs(AUC-0.5) 0.06 < 0.10 외 2건 |

핵심 판정:
- `imb5`(5단 호가불균형 수준) — **탐색 전용**. 56차 독립 세션 IC +0.0575(양의 CI)였지만 57차 미시 실호가 15분 순수익 **-0.392%(n=22)** 로 단독 매매 제외.
- `dimb300`(불균형 변화량) — IC **+0.0826**(n=4,519)으로 호가 계열 최대. 채택 후보이나 사건 기준 표본이 부족해 **보류**.
- `ofi300`(적극매수 우위) — IC **+0.0466**, 부호는 기대대로지만 크기가 작아 보조 특징.
- `ret60`(직전 60분 상승) — E5 사건 vs 대조군 **+2.447% vs -0.187%**(AUC 0.76). 가격 특징 중 최상위, 단 5분 지연 매수로는 비용 차감 후 음수였다는 55차 결과를 함께 남긴다.

## 5. 4대 게이트 — 정의·임계·실측

| 게이트 | 질문 | 통과 조건 | 실패 파일 수 |
|---|---|---|---|
| G1 특징 추출 완료 | 이 원시 파일의 정보가 특징으로 뽑혔나 | (종목,30초격자) 소비율 ≥ 95% (trade는 45초 내 신선 호가 없는 버킷 제외) | 15 |
| G2 SHA-256 무결성 | 지금 읽는 바이트가 스캔 때와 같은가 | 재계산 해시 일치 · 마지막 줄 JSON 유효 · 바이트>0 · 열린 FD 0 | 5 |
| G3 급등 사건 커버리지 | 이 창의 급등 사건이 카탈로그에 있나 | 원시 체결에서 독립 검출한 창의 급등 사건 일치율 ≥ 95% (0건이면 회차 요약이 창을 덮음) | 0 |
| G4 비급등 대조군 보존 | 이 창의 사건에 비교 기준이 남나 | 창의 사건 중 대조군 보유 비율 ≥ 80% + 3시장 기준선 존재 | 10 |

게이트는 **삭제 전에만** 쓰인다. G3은 카탈로그와 원시 체결을 서로 다른 출처로 교차검증하므로 순환 논리가 아니다(카탈로그는 운영 1분봉 DB, 원시 검출은 세션 `trade_*.jsonl`).

- 한계(정직): 이번 세션 창에서 원시 체결로 독립 검출된 급등 사건은 p55ws 1건뿐이다(세션이 짧고 종목별 체결이 성겨 5분 전 가격이 없는 경우가 많다). 그래서 G3은 대부분 ‘사건 0건 → 회차 요약이 창을 덮는가’로 판정됐다. 사건 표본이 쌓이면 교차검증 강도가 올라간다.
- G3이 0건 차단인 것은 ‘사건 커버리지가 모두 통과’라는 뜻이지 ‘검증이 불필요’하다는 뜻이 아니다. G4(대조군)가 실질적인 방어선으로 작동해 이번에는 10개 파일을 차단했다.

### 5.1 파일별 판정

| 파일 | 종류 | 경과 | G1 | G2 | G3 | G4 | 결정 |
|---|---|---|---|---|---|---|---|
| `research/.p54_ws/stage20/candle_events.jsonl` | candle | 0.26일 | ❌ | ✅ | ✅ | ✅ | blocked_특징 |
| `ch/.p54_ws/stage20_errpath/candle_events.jsonl` | candle | 0.24일 | ❌ | ✅ | ✅ | ✅ | blocked_특징 |
| `research/.p54_ws/stage302/candle_events.jsonl` | candle | 0.24일 | ❌ | ✅ | ✅ | ✅ | blocked_특징 |
| `rch/.p54_ws/stage302_chaos/candle_events.jsonl` | candle | 0.24일 | ❌ | ✅ | ✅ | ✅ | blocked_특징 |
| `research/.p54_ws/stage302b/candle_events.jsonl` | candle | 0.24일 | ❌ | ✅ | ✅ | ✅ | blocked_특징 |
| `research/.p54_ws/stage72/candle_events.jsonl` | candle | 0.25일 | ❌ | ✅ | ✅ | ✅ | blocked_특징 |
| `esearch/.p54_ws/unit_dedup/candle_events.jsonl` | candle | 0.23일 | ❌ | ✅ | ✅ | ✅ | blocked_특징 |
| `ch/.p55_followup_b/live/book_20261122_10.jsonl` | book | 0.14일 | ✅ | ✅ | ✅ | ❌ | blocked_비급등 |
| `ch/.p55_followup_b/live/book_20261122_11.jsonl` | book | 0.13일 | ✅ | ✅ | ✅ | ✅ | hold_age_policy |
| `h/.p55_followup_b/live/trade_20261122_10.jsonl` | trade | 0.14일 | ✅ | ✅ | ✅ | ❌ | blocked_비급등 |
| `h/.p55_followup_b/live/trade_20261122_11.jsonl` | trade | 0.13일 | ✅ | ✅ | ✅ | ✅ | hold_age_policy |
| `s/sessions/s1/events/book_20261122_09.jsonl.gz` | book | 0.18일 | ✅ | ✅ | ✅ | ❌ | blocked_비급등 |
| `5_ws/sessions/s1/events/book_20261122_10.jsonl` | book | 0.17일 | ✅ | ✅ | ✅ | ❌ | blocked_비급등 |
| `essions/s1/events/candles_20261122_09.jsonl.gz` | candle | 0.18일 | ❌ | ✅ | ✅ | ❌ | blocked_특징_비급등 |
| `s/sessions/s1/events/candles_20261122_10.jsonl` | candle | 0.17일 | ❌ | ✅ | ✅ | ❌ | blocked_특징_비급등 |
| `s/sessions/s1/events/conn_20261122_09.jsonl.gz` | conn | 0.18일 | ✅ | ✅ | – | – | hold_age_policy |
| `5_ws/sessions/s1/events/conn_20261122_10.jsonl` | conn | 0.17일 | ✅ | ✅ | – | – | hold_age_policy |
| `ions/s1/events/ticker_min_20261122_09.jsonl.gz` | ticker_min | 0.18일 | ❌ | ✅ | ✅ | ❌ | blocked_특징_비급등 |
| `essions/s1/events/ticker_min_20261122_10.jsonl` | ticker_min | 0.17일 | ❌ | ✅ | ✅ | ❌ | blocked_특징_비급등 |
| `/sessions/s1/events/tier2_20261122_09.jsonl.gz` | tier2 | 0.18일 | ✅ | ✅ | – | – | hold_age_policy |
| `_ws/sessions/s1/events/tier2_20261122_10.jsonl` | tier2 | 0.17일 | ✅ | ✅ | – | – | hold_age_policy |
| `sessions/s1/events/trades_20261122_09.jsonl.gz` | trade | 0.18일 | ✅ | ✅ | ✅ | ❌ | blocked_비급등 |
| `ws/sessions/s1/events/trades_20261122_10.jsonl` | trade | 0.17일 | ✅ | ✅ | ✅ | ❌ | blocked_비급등 |
| `ws/sessions/unit/events/book_20261122_10.jsonl` | book | 0.16일 | ❌ | ❌ | – | – | blocked_특징_SHA256 |
| `sessions/unit/events/candles_20261122_10.jsonl` | candle | 0.16일 | ❌ | ❌ | – | – | blocked_특징_SHA256 |
| `ws/sessions/unit/events/conn_20261122_10.jsonl` | conn | 0.16일 | ✅ | ❌ | – | – | blocked_SHA256 |
| `sions/unit/events/ticker_min_20261122_10.jsonl` | ticker_min | 0.16일 | ❌ | ❌ | – | – | blocked_특징_SHA256 |
| `s/sessions/unit/events/tier2_20261122_10.jsonl` | tier2 | 0.16일 | ✅ | ✅ | – | – | hold_age_policy |
| `/sessions/unit/events/trades_20261122_10.jsonl` | trade | 0.16일 | ❌ | ❌ | – | – | blocked_특징_SHA256 |
| `research/.p56_track_b/live/book_R1_12.jsonl` | book | 0.08일 | ✅ | ✅ | ✅ | ✅ | hold_age_policy |
| `research/.p56_track_b/live/book_R2_12.jsonl` | book | 0.08일 | ✅ | ✅ | ✅ | ✅ | hold_age_policy |
| `research/.p56_track_b/live/book_R3_12.jsonl` | book | 0.07일 | ✅ | ✅ | ✅ | ✅ | hold_age_policy |
| `research/.p56_track_b/live/book_R4_12.jsonl` | book | 0.07일 | ✅ | ✅ | ✅ | ✅ | hold_age_policy |
| `research/.p56_track_b/live/candle_R1_12.jsonl` | candle | 0.08일 | ✅ | ✅ | ✅ | ✅ | hold_age_policy |
| `research/.p56_track_b/live/candle_R2_12.jsonl` | candle | 0.08일 | ✅ | ✅ | ✅ | ✅ | hold_age_policy |
| `research/.p56_track_b/live/candle_R3_12.jsonl` | candle | 0.07일 | ✅ | ✅ | ✅ | ✅ | hold_age_policy |
| `research/.p56_track_b/live/candle_R4_12.jsonl` | candle | 0.07일 | ✅ | ✅ | ✅ | ✅ | hold_age_policy |
| `research/.p56_track_b/live/trade_R1_12.jsonl` | trade | 0.08일 | ✅ | ✅ | ✅ | ✅ | hold_age_policy |
| `research/.p56_track_b/live/trade_R2_12.jsonl` | trade | 0.08일 | ✅ | ✅ | ✅ | ✅ | hold_age_policy |
| `research/.p56_track_b/live/trade_R3_12.jsonl` | trade | 0.07일 | ✅ | ✅ | ✅ | ✅ | hold_age_policy |
| `research/.p56_track_b/live/trade_R4_12.jsonl` | trade | 0.07일 | ✅ | ✅ | ✅ | ✅ | hold_age_policy |
| `research/.p57_track_b/live/book_L1_13.jsonl` | book | 0.04일 | ✅ | ✅ | ✅ | ✅ | hold_age_policy |
| `research/.p57_track_b/live/candle_L1_13.jsonl` | candle | 0.04일 | ✅ | ✅ | ✅ | ✅ | hold_age_policy |
| `research/.p57_track_b/live/trade_L1_13.jsonl` | trade | 0.04일 | ✅ | ✅ | ✅ | ✅ | hold_age_policy |

## 6. Dry-run 결과

### 6.1 삭제 예정 목록 — **0건**

- 보존기간(14일) 경과 파일 0건. 오늘 원시 파일의 최대 경과는 0.26일이다.
- 삭제 계획 파일 `deletion_plan_20261122.csv` 는 헤더만 있는 빈 목록이다. 코드에는 **원시 데이터 경로에 대한 삭제·이동 호출이 없다**(유일한 `unlink`는 압축 비율 측정용 임시 파일 `research/.p58_lifecycle/tmp/` 정리뿐).
- 원본 무변경 증명: 44개 파일 SHA-256 재계산 → 무변경 44건, 변경/누락 0건.

### 6.2 압축 예정 목록(무손실)

- 현재 실행 가능 **0건**(모두 72시간 미경과). 정책 도달 시 대상 **11건**.

| 파일 | 원본 | 실측 표본비율 | 예상 gzip | 예상 절감 | 지금 가능 |
|---|---|---|---|---|---|
| `/.p55_followup_b/live/book_20261122_10.jsonl` | 59.81MB | 0.202 | 12.08MB | 47.72MB | 아니오(경과 부족) |
| `/.p55_followup_b/live/book_20261122_11.jsonl` | 40.46MB | 0.200 | 8.07MB | 32.39MB | 아니오(경과 부족) |
| `research/.p56_track_b/live/book_R3_12.jsonl` | 29.22MB | 0.205 | 6.00MB | 23.21MB | 아니오(경과 부족) |
| `research/.p56_track_b/live/book_R4_12.jsonl` | 28.08MB | 0.209 | 5.87MB | 22.21MB | 아니오(경과 부족) |
| `research/.p56_track_b/live/book_R2_12.jsonl` | 28.06MB | 0.204 | 5.73MB | 22.33MB | 아니오(경과 부족) |
| `research/.p56_track_b/live/book_R1_12.jsonl` | 27.99MB | 0.200 | 5.60MB | 22.40MB | 아니오(경과 부족) |
| `research/.p57_track_b/live/book_L1_13.jsonl` | 26.19MB | 0.197 | 5.17MB | 21.03MB | 아니오(경과 부족) |
| `ws/sessions/s1/events/book_20261122_10.jsonl` | 6.04MB | 0.087 | 523.92KB | 5.52MB | 아니오(경과 부족) |
| `sessions/s1/events/candles_20261122_10.jsonl` | 2.06MB | 0.234 | 480.60KB | 1.58MB | 아니오(경과 부족) |
| `.p55_followup_b/live/trade_20261122_10.jsonl` | 1.51MB | 0.162 | 244.06KB | 1.27MB | 아니오(경과 부족) |
| `.p55_followup_b/live/trade_20261122_11.jsonl` | 1.05MB | 0.152 | 159.28KB | 888.61KB | 아니오(경과 부족) |

- 합계: 원본 250.47MB → 예상 49.93MB, **절감 200.54MB** (80.1%).
- 비율은 파일 앞 4MiB를 실제 gzip level 6으로 압축해 측정한 값이다(호가 JSONL은 키 반복이 많아 0.09~0.21로 압축률이 매우 높다).
- 압축은 무손실이며, 압축 시 원본 해시와 압축 후 해시를 함께 원장에 남기는 것을 전제로 한다(G2만 요구).

## 7. 이번 실행에서 드러난 데이터 결함(참고)

1. **0바이트 원시 파일 5개** — `sessions/unit/events/*` 등. G2에서 차단되며, 수집기 종료 경로에서 빈 파일을 남기는 원인 조사 필요.
2. **세션 봉(`candles_*`) 특징 미소비** — p55ws 세션 봉 파일의 특징 커버리지 12.7%. 300종목 봉을 받았지만 특징 스토어는 103종목만 사용했다. 이 파일을 지우면 나머지 197종목의 봉 기반 특징을 다시 만들 수 없다.
3. **`ticker_min` 스냅샷 커버리지 4.1%** — 시장 전체 스냅샷 300종목 중 특징 행이 있는 종목은 103종목뿐.
4. **`.p54_ws` 세션(08시대) 특징 0%** — 해당 세션은 특징 추출 대상이 아니었다(테스트 세션). 카탈로그에 특징이 없으므로 삭제 후보가 될 수 없다.
5. **오늘 시간대별 수집 완전성**(같은 시간대 7일 중앙값 대비): 00시 0.99배 · 01시 0.94배 · 02시 0.88배 · 03시 0.89배 · 04시 0.89배 · 05시 0.79배 · 06시 0.80배 · 07시 0.82배 · 08시 0.88배 · 09시 0.91배 · 10시 0.80배 · 11시 1.01배 · 12시 1.01배 · 13시 0.86배. 0.90배 미만 시간대: 02시(0.88), 03시(0.89), 04시(0.89), 05시(0.79), 06시(0.80), 07시(0.82), 08시(0.88), 10시(0.80), 13시(0.86). 해당 구간은 원시 호가가 유일한 보완 자료이므로 임의 삭제 금지 근거가 된다.
6. **대조군 매칭률** — E15 241/613(39.3%) · E5 511/1342(38.1%) · E60 393/858(45.8%). 칼리퍼스(±25%/±30%)에 맞는 동시각 이웃이 없는 사건은 비교에서 빠진다. 매칭 반경을 넓힌 민감도 분석이 다음 과제.

## 8. 성과지표와의 연결(이번 작업이 지표를 바꾸지 않았음의 근거)

- **사전탐지율**: 이번 작업은 수집기·전략·게이트 로직을 **수정하지 않았다**. 원시 파일도 그대로다. 따라서 탐지율은 변하지 않는다(이번에 원시 체결에서 독립 검출한 세션 급등 사건은 세션별 p55ws 1건이고, 이는 기존 수집 결과의 사후 색인·교차검증일 뿐 새 신호가 아니다).
- **최초 경고 선행시간**: 인과성 근거 레이어에 `decision_at`·`first_received_at`·마스크 규칙을 보존해, 이후 선행시간을 언제든 재계산할 수 있게 했다(위반 0건).
- **비용 차감 순수익**: 거래 원장의 순손익 평균은 -0.2084%(n=58)로, 여전히 **플러스가 아니다**. 저장을 줄였다고 성과가 좋아진 것이 아니며, 이 카탈로그의 목적은 ‘나중에 다시 계산할 수 있게’ 하는 것이다.

## 9. 한계와 다음 단계

- **삭제 자동화는 아직 켜지 않았다.** 14일 이상 경과한 실데이터가 없어 실제 후보가 0건이므로, 삭제 경로는 합성 픽스처로만 검증했다(검증 스크립트 `verify_p58_data_lifecycle.py`의 F1~F5, 실제 삭제는 여전히 0).
- **카탈로그는 13.7일 창**이다(운영 1분봉 DB 보존 범위). 그 이전 사건은 기존 원장 297건이 유일한 기록이므로, 원장 백업을 카탈로그와 분리 보관해야 한다.
- 다음 단계 후보: ① 대조군 매칭 반경 민감도(±25/±30 → ±40/±50) ② 14일 경과 후 첫 실삭제를 **승인 후** 실행 ③ 세션 봉 300종목 특징 확대(2번 결함 수리) ④ 카탈로그에 사건별 MFE/MAE 경로 추가.

### 9.1 재현 방법

```bash
python3 research/p58_data_lifecycle.py all      # 카탈로그 build → 원시 스캔 → 게이트/계획(dry-run)
python3 research/p58_data_lifecycle.py report   # 보고서·요약 JSON 생성
python3 research/verify_p58_data_lifecycle.py   # 독립 검증(50개 항목)
python3 research/p58_data_lifecycle.py notify   # 텔레그램 1건
```

파일 삭제 기능은 코드에 넣지 않았다. 14일 경과 후 실제 삭제를 원하면 별도 승인 후 `deletion_plan` 행을 읽어 실행하는 별도 스크립트가 필요하다(이번 범위 밖).

## 10. 부록 — 산출물·정책

| 산출물 | 경로 |
|---|---|
| 카탈로그 DB | `research/.p58_lifecycle/lifecycle_catalog.db` |
| 삭제 예정 목록 | `research/.p58_lifecycle/deletion_plan_20261122.csv` (0건) |
| 압축 예정 목록 | `research/.p58_lifecycle/compression_plan_20261122.csv` |
| 게이트 차단 목록 | `research/.p58_lifecycle/gate_blocklist_20261122.csv` |
| dry-run 원장 | `research/.p58_lifecycle/dryrun_20261122.json` |
| 실행 로그 | `research/.p58_lifecycle/run_log.json` |

정책 값(그대로 집행):

| 키 | 값 | 의미 |
|---|---|---|
| `hot_keep_hours` | 72 | |
| `raw_ttl_min_days` | 14 | |
| `raw_ttl_max_days` | 30 | |
| `gate1_min_coverage` | 0.95 | |
| `gate1_grid_tolerance_sec` | 30 | |
| `gate1_book_stale_sec` | 45 | |
| `gate3_max_missing_bar_share` | 0.1 | |
| `gate4_min_control_share` | 0.8 | |
| `gate4_min_controls_per_event` | 1 | |
| `compress_min_age_hours` | 72 | |
| `compress_min_bytes` | 1000000 | |
| `dedup_min_age_hours` | 72 | |

