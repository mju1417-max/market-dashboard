# GPT 지시서 수행 결과 · 독립 Shadow 인과성 수정·예약 준비 (P0~P5)

- 작성: 2026-11-22T10:00 (KST) · 실행 태그 `p55-prospective-shadow/1.0.0` · 원장 스키마 `p55-prospective-ledger/1.0.0`
- 범위: P0 인과성 강제 연구용 실행기 → P1 후착 차단 → P2 append-only 원장·물리 분리 → P3 실진입·청산 호가 → P4 공유 패키지·식별자 제거 → P5 예약 파일 준비·회귀검증
- 제약: 운영 수집기·모델·예산·D70c·실거래 코드·운영 원장 **무수정**(수집기 DB는 `mode=ro` 읽기만) · 자동 주문 **없음** · 동결 파라미터 변경 **없음** · 예약 액션 **등록하지 않음**(메인이 등록)

## 0. P5 완료기준 대조 (요약)

| 완료기준 | 상태 | 근거 |
|---|---|---|
| 연구용 Shadow 실행기 등록·정상 실행 확인 | **파일 준비 완료 · 등록은 메인** | `scheduled-actions/🔬-p1-p2-독립-shadow-전진/{action.md,check.sh}`. 등록 전 점검 실행 1회 성공(quiet·exit 1·9.7초·`rest_calls=0`) |
| 실제 WebSocket 데이터에서 동결 전략 평가 성공 | **성공** | 30단 호가 30레벨·1분봉 실수신 확인, 회차 평가 64행/302종목, 동결 규칙·게이트 재적용(게이트 통과 59) |
| 후착 데이터 이용 미래정보 누수 0건 | **0건** | 라이브 경로에서 POD·PUFFER 후보 3건이 `causality_violation`으로 차단(591.9초·585.9초), 신호 0건. 회귀 15/15 |
| 원장 영속 저장·중복 방지 | **확인** | `INSERT` + `event_id UNIQUE`(결정론적 24자), 삭제·핵심필드 변경 트리거 차단, 재실행 시 중복 0 |
| 최초 정상 신호 또는 정상 무신호 회차의 인과성 증명 | **정상 무신호 회차 기록** | 09:50 회차: 후보 0·게이트 통과 59·신호 0 — 원인을 `ticks` 행에 그대로 기록(조건 완화 없음) |
| 실호가 관측 거래 수·신규 전진 누적 기간 | **0건 · 0.1시간** | 등록 전이므로 실측 원장 신호 0건. 회차당 실호가 배관은 실제 WS 호가로 통합검증 통과 |
| 기존 운영 코드·예산·모델·실거래 무변경 | **무변경** | 수집기 `action.md`·`check.sh` 해시 기준선 일치, 동결 파일 무변경, REST 호출 0건 |

**등록 필요(메인)**: `scheduled-action register "scheduled-actions/🔬-p1-p2-독립-shadow-전진"` — 등록 시각은 **5분 경계 +2분경(예: HH:02:00)** 이 좋다. 판단시각이 회차마감+98.1초이고 실호가 진입은 그 뒤 첫 tick 이므로, tick 위상이 경계 +2분이면 진입 지연이 20~40초로 동결 정합 구간(≤120초)에 들어온다.

---

## 1. P0 — 인과성 강제 연구용 Shadow 실행기

`research/p55_prospective_shadow_runner.py` (1회 실행 = 1 tick, 5분 주기 전제).

1. **동결 원형만 평가**: `research/.p54_shadow/frozen_prototypes.json`(2026-11-22T08:24:02 KST, 평가시작 08:25:00)의 P1·P2를 읽는다. 파일의 `code_sha256`과 실제 `p54_track_b_precursor_chasing.py` 해시가 **일치**함을 매 tick 확인하고, 파라미터 해시(P1 `94fc4b1b…`, P2 `d5e5e3de…`)를 원장 `model_sha256`에 그대로 쓴다. 규칙(`f_z_vol_5m≥2.5 & f_ret_5m≥1%`), 게이트(52차 stage2 구조필터), 예산 15/일, 쿨다운 60분을 **완화하지 않는다**.
2. **특징 계산은 54차 원본 함수 재사용**: `fresh_rows`·`score_fresh`를 그대로 호출한다(정의 불일치 0). 속도를 위해 1분봉은 시장별 개별 쿼리 대신 **한 번의 배치 조회**로 읽어 주입했다 — 배치 주입 결과와 원본 결과의 특징 차이는 실측 `max_abs_diff = 0`(전 특징 동일)이다.
3. **데이터 경로(429 무간섭)**: 특징 입력은 운영 수집기 `state/upbit_1m.db`를 **읽기 전용**으로 읽는다(REST 캔들 호출 0건). 실시간성은 Public WebSocket `wss://api.upbit.com/websocket/v1`에서 **30단 호가 + 1분봉**을 9초만 구독해 확보한다. REST 호출은 **0건**(원장 `ticks.rest_calls=0`), 수집기 HTTP 429 누적값(`ops_429_total`)도 tick마다 기록해 증가 0을 확인한다.
4. **판단시각 정의**: 회차 C(5분 격자)의 마감 + **98.1초**(동결 fast lag = 수신 30.1초 + 처리 68초)를 `decision_at`으로 쓴다. tick은 그 시각이 지난 뒤 가장 최근 회차를 고르되, 판단봉이 수집기에 아직 없으면 최대 2회차(10분)까지 되짚는다.
5. **승격 금지**: `prospective_shadow` 행은 `decision_at ≥ prospective_start_at − 300초`일 때만 삽입된다(코드 가드 + 회귀검증 `no_replay_promotion`). 과거 `replay`·`historical_backtest` 후보를 읽어 승격하는 경로 자체가 없다.

## 2. P1 — 인과성 오류 차단 (핵심 결과)

강제 조건: 모든 정상 신호에 `first_received_at ≤ decision_at` **그리고** `feature_available_at ≤ decision_at`.
- `first_received_at` = 판단 입력봉을 수집기가 **처음 받은 시각**(`bar_receipts.received_at`)
- `feature_available_at` = 특징 계산에 쓰인 봉들 중 **가장 늦게 도착한 시각**

### 실측 차단 (라이브와 같은 코드 경로, 실제 수집 데이터)

09:05 회차(판단시각 09:06:38)를 그대로 평가하면 동결 규칙 후보 2종목이 나오고, 예전 54차 폴러는 이 3건을 신호로 만들었다. 이번 실행기는 **전부 차단**하고 탈락 원장에 사유와 지연을 남겼다.

| 종목 | 원형 | 규칙점수 | 수신시각 | 판단시각 | 후착 | 처리 |
|---|---|---|---|---|---|---|
| KRW-POD | P1_rule_struct | 1.0097 | 09:16:30 | 09:06:38 | **+591.9초** | `causality_violation` 차단 |
| KRW-POD | P2_natural_rule_chase_demote | 1.0097 | 09:16:30 | 09:06:38 | **+591.9초** | 차단 |
| KRW-PUFFER | P2_natural_rule_chase_demote | 1.0020 | 09:16:24 | 09:06:38 | **+585.9초** | 차단 |

→ 신호 0건, `rejections` 3건(`stage=causality`, `lag_s` 591.9/585.9, `would_have_emitted=true`). 미래정보 누수 **0건**.

### 왜 이런 후착이 계속 생기는가 (데이터 경로 병목, 실측)

`bar_receipts.received_at − bar_ts` 분포(2026-11-22 10:00 직전 측정):

| 구간 | 표본 | p50 | p90 | 최대 | 98초 이내 | 218초 이내 |
|---|---|---|---|---|---|---|
| 최근 1시간 | 6,193 | 265초 | 618초 | 1,062초 | **10.4%** | 40.7% |
| 최근 3시간 | 14,930 | 251초 | 521초 | 1,062초 | **9.6%** | 43.0% |
| 최근 6시간 | 23,638 | 241초 | 479초 | 1,062초 | **9.1%** | 44.0% |

즉 302종목 순환 수집(회차당 우선 감시 72종목 + 순환)은 **봉 마감 후 중앙 4분**이 지나야 도착한다. 동결 원형의 fast lag(98초) 안에 도착하는 봉은 **10% 내외**이고, 판단+호가예산(218초) 안에 들어오는 것도 **41~44%**다. 이 사실이 아래 두 가지를 결정한다.
1. fast lag 그대로 진입 가능한 표본은 소수다(핫 종목·우선 감시 종목).
2. 나머지는 "판단은 동결 시각에 하되 진입 호가는 도착 후 첫 실호가"로 기록할 수밖에 없다 → 진입 지연을 **`entry_policy`로 분리**한다: `frozen_consistent`(지연 ≤120초) / `delayed_entry`(120~900초) / 그 초과는 `unfilled_quote_window_expired`(미체결, 가격 null). 두 구간의 성과는 **절대 합산하지 않는다**(요약에서도 분리 집계).

## 3. P2 — 독립 원장 수정 (append-only · 물리 분리)

### 3.1 스키마·불변식
- 요구 33필드 전부 + 측정 부가필드(호가 시각·나이·지연·체결가능액·북레벨·`entry_policy`/`exit_policy` 등).
- `CHECK`: ①가격은 출처가 있을 때만 ②가격 출처는 `ws_orderbook%`만(봉가격 대체 원천 금지) ③실현손익은 양쪽 가격이 다 있을 때만 ④순손익은 실현손익이 있을 때만 ⑤`event_onset_at ≠ feature_cutoff`.
- 트리거: `ledger` 삭제 금지 / 핵심필드(사건·시각·종목·전략·진입가) 변경 금지 / 청산·실현손익·사건시작은 **1회만** 기록(write-once). `rejections`·`ticks`·`events`·`rounds` 도 삭제·수정 금지.

### 3.2 `event_id` (run과 분리, 결정론적)
`event_id = sha256("market|symbol|strategy_id|decision_at|feature_cutoff")[:24]` — 실행(run_id)이 달라도 같은 사건은 같은 ID. 재실행 시 `UNIQUE` 충돌로 **중복 0**. 회귀검증에서 안정성·회차 구분 모두 확인.

### 3.3 `event_onset_at`
삽입 시 **항상 null**(사건 미확인). 사건이 확인된 뒤에만 `--resolve-events`가 채운다: 판단 이후 60분 안에 5분 수익률 +5% 이상이 처음 성립한 창의 **시작 봉 마감**을 사건 시작으로 기록하고, 평가 기준 봉 시각과 같으면 거부(`CHECK`). 즉 "평가 기준 봉 시각을 사건 시작으로 쓰는" 이전 결함이 구조적으로 불가능하다.

### 3.4 물리 분리 (샌드박스 실측으로 위치 확정)
실측: 예약 `check.sh`는 **자기 `state/` 밖에 쓸 수 없다**(`research/`·`.p55_diag/` 쓰기 모두 거부). 그래서
- **실측 전진 원장**: `scheduled-actions/🔬-p1-p2-독립-shadow-전진/state/prospective_shadow.db` (check만 쓰는 유일한 경로)
- **연구측 사본**: `research/.p55_prospective/prospective_shadow.db` — `--snapshot`이 SQLite backup으로 만드는 **읽기 전용 사본**이며, 이전 사본의 `event_id`가 하나라도 사라지면 `ok=false`로 실패를 표시한다(무손실 검사).
- **테스트/재생성**: `research/.p55_diag/prospective_test/` — 러너가 테스트 모드에서 이 밖의 경로를 **거부**한다(경로 가드).
따라서 회귀테스트·재생성이 실측 기록을 삭제할 수 없다(물리적으로 다른 파일).

## 4. P3 — 실제 진입·청산 호가 연결

- 진입: WS **30단 호가 ask VWAP(100만원 상당)**, 청산: **bid VWAP**. 함께 기록: 호가 시각(market timestamp), 수신 시각, **호가 나이(초)**, **판단시각 대비 지연(초)**, **100만원 체결가능 금액/여부**, 북 레벨 수, 스프레드.
- 양쪽 호가 중 하나라도 없으면 `entry_price`/`exit_price`/`realized_return`/`net_return` = **null**(CHECK로 강제). 보유 중 청산 tick에서 호가가 없으면 포지션을 열어둔 채 실현손익 null 유지.
- 손익: `realized_return = (청산 bid VWAP / 진입 ask VWAP − 1)×100`, `net_return = realized_return − 0.10`(왕복 수수료). VWAP 체결가가 스프레드·임팩트를 이미 포함하므로 **재차 감산하지 않는다**(이중계산 금지). 스프레드·임팩트 성분은 `spread_cost`/`slippage`에 측정치로만 남긴다.
- **봉 재생 손익과 실시간 호가 손익을 합산하지 않는다**: 봉 기준 참고값은 `aux_json`에만 존재하고 원장 가격·손익 필드에는 들어갈 수 없다(출처 CHECK).
- 청산 판정은 tick 시점 실호가로만 한다: 목표 +5% / 손절 −3%(손절 우선) / 60분 고정. 5분 격자이므로 tick 사이에 목표·손절이 스쳐간 경우는 **놓친 것으로 남기고** 소급 체결을 만들지 않는다(사후 봉으로 체결가를 만들지 않는다).

## 5. P4 — 공유 패키지 보완·식별자 제거

`research/.p55_diag/p55_independent_verification_package_20261122.zip` 재구성.

> 이전 13파일 패키지(2026-11-22 09:34 산출)는 이 패키지로 **대체**되었다. 식별자 제거 때문에 `p55_independent_diag.py`·`verify_p55_independent_diag.py`·`p1_source_inventory.json`·진단 보고서의 SHA-256 이 이전 기록과 다르다(바뀐 내용은 계정 문자열 일반화와 chat_id 패턴의 설정 참조뿐, 계산 로직 무변경).

- **핵심 알고리즘 소스 포함**: `p54_track_b_precursor_chasing.py`(동결 원형 코드), `p55_independent_diag.py`, `p55_prospective_shadow_runner.py`, `verify_p55_prospective_shadow.py`, `verify_p55_independent_diag.py`, `frozen_prototypes.json` — 해시 목록만이 아니라 **독립 실행 가능한 코드**를 담았다.
- **식별자 제거(수정한 곳)**: ①진단 코드의 GitHub 계정 문자열 → 실행 시 `gh api user`로 확인한 로그인만 사용 ②텔레그램 chat_id 하드코딩 → 설정 파일에서 읽어 검사 패턴 생성 ③진단 보고서·요약·소스 인벤토리의 계정명 → `account-1`/일반 표현 ④새 코드·보고서에는 전화번호·핸들·실명·계정을 쓰지 않음.
- **전수 스캔**: 코드·메타데이터·`aux_json`·원장 DB·압축파일 전체에서 토큰/chat_id/전화/이메일/계정/실명 **0건**(회귀검증 `H_privacy`). 해시처럼 보이는 16진 문자열은 오탐으로 제외.
- **ZIP SHA-256**: 압축 자체의 해시는 자기참조가 되므로 압축 안에 넣을 수 없다. 그래서 내부 `MANIFEST.json` 은 **파일별 SHA-256만** 담고, 압축 자체의 확정 해시는 **외부 `package_manifest_20261122.json` 과 이 보고서(외부 사본)** 에 기록한다. 압축 내부 보고서 사본의 'ZIP 최종 SHA-256' 줄은 중립 문구로 바뀌어 들어가 있다(거짓 값을 넣지 않는다). 최종 ZIP: `p55_independent_verification_package_20261122.zip`, 파일 26개+MANIFEST.

## 6. P5 — 예약 파일 준비·점검

`scheduled-actions/🔬-p1-p2-독립-shadow-전진/`
- `action.md`: 5분 간격(`every: "5m"`), 목적·데이터 경로·인과성 규칙·실호가 규칙·경계·예외 시 확인 절차를 담았다.
- `check.sh`: `timeout 26 python3 … --max-sec 22` → **항상 `exit 1`**(AI 호출 0). 쓰기는 자기 `state/`만. 로그 400줄 회전. stdout에는 사실 한 줄(tick 결과 JSON).
- 점검 실행 실측: `outcome=quiet`, `exit_code=1`, **9.7초**, tick 결과 `round 09:50 / 후보 0 / 게이트 통과 59 / 신호 0 / rest_calls 0 / errors []`.
- 회귀검증 중 같은 회차를 다시 돌리면 **2초 만에 `round_already_evaluated`** 로 끝나고 신호가 중복 생성되지 않았다(회차 중복 방지 실측). 누적 tick 6회·`rest_calls` 합계 0·429 증가 0.
- **항상 exit 1의 대가(명시)**: 실제 오류도 조용히 끝나 알림이 오지 않는다. 상태는 `state/last_tick.json`·`state/ticks.jsonl`·`state/runner.log`·원장 `ticks.errors`에 남는다. 사용량 0원을 우선한 선택이며, 필요하면 3회 연속 오류 시에만 exit 2로 열리도록 바꿀 수 있다(현재는 바꾸지 않았다).

## 7. 회귀검증 (`research/verify_p55_prospective_shadow.py`)

검사 11개 묶음: A 산출물 / B 스키마·제약 / C 인과성 불변식 / D 후착 회귀 / E 실호가(P3) 배관 / F append-only·중복 / G 물리 분리·미러 / H 민감정보 / I 패키지·ZIP 해시 / J 예약·check 실행·운영 무변경 / K 보고서·요약 일치. 결과 파일 `research/test_results/verify_p55_prospective_shadow_20261122.json`.
**결과: PASS 114 / FAIL 0 (총 114)** — A_artifacts 16/16, B_schema 17/17, C_causality 7/7, D_regression 8/8, E_quotes_p3 14/14, F_append_only 7/7, G_separation 6/6, H_privacy 1/1, I_package 13/13, J_scheduled 15/15, K_report 10/10
- 러너 자체 회귀(`--regression`, 테스트 원장): **15/15 PASS** — POD 592±2초, PUFFER 586±2초 차단, `event_id` 결정론, 삭제·덮어쓰기 차단, 양쪽 호가 없을 때 실현손익 null, 봉가격 출처 금지, 물리 분리, replay 승격 금지.
- P3 배관 통합검증(실제 WS 호가 사용): 30레벨 확인, ask VWAP 진입, 62분 뒤 bid VWAP timeout 청산, `realized = (bid/ask−1)×100`, `net = realized − 0.10`, 한쪽 호가 없을 때 실현손익 null 유지.

## 8. 경계 준수

- 운영 수집기 `action.md`/`check.sh` 해시 = 기준선과 동일(변경 0). 동결 산출물(`.p54_shadow/*`, `frozen_prototypes.json`) 무변경.
- 수집기 DB는 항상 `mode=ro`(+`PRAGMA query_only`)로만 열었다. 예산·D70c·실거래·포트폴리오 코드 접근 0.
- 자동 주문·실거래 활성화 없음. GitHub 푸시 없음. 텔레그램은 사용자 지시에 따른 변경 통지 1건만 발송.

## 9. 한계와 다음 단계

1. **신호 희소**: 규칙(`z≥2.5 & +1%`) 자체가 드물고, 그중 fast lag(98초) 안에 데이터가 도착하는 비율이 10% 내외다. 등록 후 14일/유료표본 300건 승격 기준은 **현 데이터 경로로는 도달 불가**하다. 다음 지렵: ①후보 근처 종목을 수집기 우선 감시에 넣기(운영 수정이므로 사용자 승인 필요) ②러너 자체 WS로 판단봉을 직접 수집하는 상시 프로세스(1분 주기, 별도 승인) — 어느 쪽도 이번 범위(운영 무수정)에서는 하지 않았다.
2. **진입 지연**: 5분 폴러 + 순환 수집 구조에서 동결 fast lag 진입은 일부만 가능하다. 원장이 `entry_policy`로 분리해 두므로, 성과표는 `frozen_consistent`와 `delayed_entry`를 **따로** 읽어야 한다.
3. **청산 정밀도**: 5분 격자 판정이라 tick 사이 스침은 놓친 것으로 남는다. 봉 재생으로 메우지 않는다(의도).
4. **등록 필요**: 이번 작업은 파일 준비·점검까지다. 메인이 등록하면 첫 tick이 `prospective_start_at`을 확정하고, 그때부터 실측 전진 표본이 쌓인다.
5. **알림 없음**: check가 항상 exit 1이므로 상태는 파일로만 확인된다(§6 참조).

---

## 산출물

| 경로 | 내용 |
|---|---|
| `research/p55_prospective_shadow_runner.py` | P0~P3 실행기(5분 tick, 무과금) |
| `research/verify_p55_prospective_shadow.py` | 회귀검증(11묶음) |
| `scheduled-actions/🔬-p1-p2-독립-shadow-전진/action.md` · `check.sh` | 예약 정의·점검 스크립트(등록은 메인) |
| `scheduled-actions/…/state/prospective_shadow.db` | **실측 전진 원장**(append-only, 현재 tick 1·신호 0) |
| `research/.p55_prospective/prospective_shadow.db`(+`mirror_manifest.json`) | 실측 원장의 읽기 전용 사본·무손실 검사 |
| `research/.p55_diag/prospective_test/` | 테스트/재생성 전용 원장(실측과 물리 분리) |
| `research/.p55_diag/p55_prospective_regression.json` | 후착·event_id·append-only 회귀 15건 |
| `research/.p55_diag/p55_prospective_latency_20261122.json` | 수신 지연 분포 실측 |
| `research/.p55_diag/p55_independent_verification_package_20261122.zip` · `package_manifest_20261122.json` | 공유 패키지·최종 SHA-256 |
| `research/reports/gpt_p55_prospective_fix_20261122.md` · `research/evaluation_summaries/gpt_p55_prospective_fix_20261122.json` | 이 보고서·백데이터 |
| `research/test_results/verify_p55_prospective_shadow_20261122.json` | 회귀검증 결과 |

**ZIP 최종 SHA-256**: `b9cee27d210b85571d739774f916fac8ddb53a47ff83c2580f985e1d8f964c1f` (229,143 bytes · 파일 26개+MANIFEST) — `research/.p55_diag/package_manifest_20261122.json` 의 `sha256` 과 동일(이 외부 사본이 확정값을 담고, 압축 내부 사본은 자기참조 방지를 위해 중립 문구).

**회귀검증**: `research/test_results/verify_p55_prospective_shadow_20261122.json` — **PASS 114 / FAIL 0 (총 114)** (검증 실행마다 갱신되는 결과 파일)
