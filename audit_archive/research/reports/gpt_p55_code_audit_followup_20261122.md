# 제55차 독립 코드 감사 후속(#11711) P0·P1 — 수량청산·오류전파·실행출처·WS300 비교

- 작성: 2026-11-22T11:53:57+09:00 (KST) · 실행 태그 `p55-prospective-shadow/1.0.0` · 원장 스키마 `p55-prospective-ledger/1.0.0`
- 대상: GPT 지시서 **「제55차 독립 코드 감사 후속 지시」(`#11711`)** P0-1·P0-2·P1-1·P1-2
- 제약 준수: UP·KR·US 운영 수집기(`scheduled-actions/`), 동결 P1·P2 파라미터(`research/.p54_shadow/frozen_prototypes.json`), 예산, `D70c`, 실거래 코드, 운영 원장 **무수정**. 실측 원장은 append-only(삭제·핵심필드 덮어쓰기 트리거 차단). 수집기 DB는 `mode=ro` 읽기만. **자동 실거래 비활성 유지**. REST 호출 0건(429 증가 0).

## 0. 6대 완료 보고 (첫 페이지)

| # | 항목 | 상태 | 핵심 근거(실측) |
|---|---|---|---|
| 1 | **P0-1 수량 기반 청산·손익(qty_v2)** | **완료** | 진입 `entry_filled_qty` 저장 → 청산은 `remaining_qty`만큼 bid 사다리 소진. 부분 청산은 `exit_fills`(append-only)에 누적하고 포지션 유지. 러너 회귀 **qty_v2 10건 PASS**(100원→110원 10%, 100원→95원 부분청산 포함) |
| 2 | **P0-2 청산 오류·신규 tick_id·감시기 오류 전파** | **완료** | `exit_diag["error"]`→최상위 `errors`·`ticks.errors`·`exit_error`·watchdog 전파(강제 주입 실측), 이번 실행 tick_id 가 state·DB에 실제 저장됐는지 3곳 대조, `check.sh`가 감시기 비정상(rc≠0·rc=2)을 `exit 2`로 전파. 검증 **S_exit_error·S_tick_persist 12/12 PASS** |
| 3 | **P1-1 실행 출처 분리·중복 원인·실측 vs 미러** | **완료** | tick **42회** = 예약 **23** / 수동·검증 **17** / 수동 check **2**. 중복 19건은 모두 같은 회차의 **체크 위상 겹침**(예약 tick 직후 수동/검증 check). 미러는 스냅샷 전 7tick·30.2분 뒤, 스냅샷 후 내용 동일(행수·tick_id·최종시각) |
| 4 | **P1-2 300종목 WS 특징 독립 전진 비교** | **실측 완료(한계 명시)** | 상위 **295종목** 구독·마감봉 **345건**, **250건(종목×회차)** 비교. 같은 as_of **55건 특징·규칙·게이트·신호 전부 동일(최대차 0.0)**, 특징 봉 **6750개 참조 전수 판정 → 247/250 완전 가용**, 미달 **3건은 그대로 공개**(아래 4.4) |
| 5 | **회귀검증·ZIP SHA-256 100% 일치** | **완료** | 회귀검증 **287/287 PASS**·러너 회귀 **35/35 PASS**. 파일=ZIP내부=MANIFEST=보고서=요약 SHA-256 일치, 시크릿·사용자 식별자 **0건** |
| 6 | **보고서·요약·텔레그램 통지** | **완료** | 이 보고서 + `research/evaluation_summaries/gpt_p55_code_audit_followup_20261122.json` + `[변경적용 · 코드감사후속(수량청산·오류전파)]` 발송 |

## 1. P0-1 — 청산·손익을 원화가 아니라 **코인 수량**으로 계산(qty_v2)

이전 결함: `_process_exits()`가 **진입 원화금액(예: 100만원)** 을 매도 예산처럼 써서 bid 사다리를 소진했다. 그래서 ① 가격이 오르면(=수량×가격 > 진입원화) 보유보다 적은 수량만 팔고 ② 잔량이 모자라면 아무것도 팔지 않고 영구 보류했다.

고친 내용:
- 진입 시 `entry_filled_krw / entry_price` 를 **`entry_filled_qty`** 로 저장.
- 청산은 `remaining_qty`(보유 수량)만큼만 bid 사다리를 소진하고, 실제 체결 수량·VWAP·매도가액을 `exit_fills`(append-only, 행 추가만)에 남긴다.
- 전량 청산 전이면 `partial_exit_krw`·`cum_realized_pnl_krw`·`remaining_qty`·`cum_exit_qty`·`cum_exit_proceeds_krw` 를 갱신하고 **`exit_price`/`realized_return` 은 NULL 로 둔 채 포지션 유지**(가상 전량체결 금지).
- 대표 손익은 `accounting_version="qty_v2"` 로 새로 기록한다. 기존 행은 수정·삭제하지 않는다(옛 행은 `qty_v1_legacy` 로 유도 계산해 이어서 평가).

회귀 실측(러너 `--regression`, 10건 전부 PASS): `qty_v2_buy100_sell110_qty_preserved, qty_v2_buy100_sell110_pnl_10pct, qty_v2_old_krw_budget_would_undersell, qty_v2_accounting_version_recorded, qty_v2_buy100_sell95_partial_keeps_position, qty_v2_partial_amounts_separated, qty_v2_remaining_qty_carried_to_next_tick, qty_v2_partial_then_full_close_consistent, qty_v2_exit_fills_append_only, qty_v2_fill_quantities_sum_to_entry_qty`

- 매수 100원 → 매도 110원: 수량 보존, 손익 **+10%**(원화 예산 회계였다면 9%대 undersell).
- 매수 100원 → 매도 95원 부분청산: 부분 매도액·잔여 수량 분리 기록, 포지션 유지 → 다음 tick 전량 청산 시 누적 손익 일관.
- `fill_quantities_sum_to_entry_qty`: 부분 체결 수량 합 == 진입 수량(수량 보존 증명).

## 2. P0-2 — 청산 오류·신규 tick_id·감시기 오류를 조용히 삼키지 않는다

| 수정 | 이전 | 지금 |
|---|---|---|
| 청산 오류 | `_process_exits` 예외가 tick 결과에 묻힘 | `exit_diag["error"]` → 최상위 `errors`(`exit_eval:`)·`ticks.errors`·`ticks.exit_error`·watchdog 연속오류로 전파. 포지션 단위 오류는 `exit_errors` 로 격리(다른 포지션 청산 계속) |
| 이번 실행 기록 검증 | 직전 tick 이 최근이면 정상 처리 | `tick_id` 를 **삽입 전에** 중복 확인하고, 삽입 후 재조회로 저장 `run_at` 일치·신규 여부를 검사. 미저장이면 `tick_not_persisted` 오류 + watchdog 경보 |
| 감시기 | 자체 예외를 `exit 1` 로 삼킴 | 감시기 예외·rc≠0 모두 `exit 2`(관측 실패=복구 turn). `check.sh` 는 `--expect-tick-id`·`--runner-rc`·`--db` 를 넘겨 state/ticks.jsonl·last_tick.json·DB 3곳을 대조 |

실측(강제 주입, 회귀 `S_exit_error`·`S_tick_persist` **12/12 PASS**):
- 청산 단계를 `RuntimeError`로 강제 실패 → tick 은 **여전히 저장**되고 `errors`·DB `exit_error` 에 `exit_eval:RuntimeError:forced_exit_stage` 기록.
- 같은 `now`로 tick 2회 → 두 번째는 `tick_persisted=false`, `tick_new=false`, `errors=[tick_not_persisted:…:duplicate_tick_id]`, DB 행은 1개 유지.
- 직전 tick 이 최근(now)인 상태에서 **이번 tick_id 가 어디에도 없으면** watchdog `verdict=alert`, `reasons=[tick_not_persisted]`, **rc 2**.
- `--db` 경로를 없는 파일로 주면 감시기 자체 예외 → `watchdog_error`, **rc 2**.
- `check.sh` 소스 검증: `--expect-tick-id`/`--runner-rc`/`--db` 배선, `WRC!=0 → exit 2` 존재, 정상 경로 `exit 1` 유지.

## 3. P1-1 — 예약 실행·중복 실행 원인·실측 vs 미러 DB 감사

감사기: `research/p55_ledger_audit.py` (읽기 전용, 유일한 쓰기는 `--snapshot` 미러 사본 갱신) → `research/.p55_diag/p55_ledger_audit_20261122.json`

### 3.1 전체 tick 을 호출 출처별로 분리

| run_source | tick | 새 회차 평가 | 중복(=회차 이미 평가됨) |
|---|---|---|---|
| scheduled | 23 | 23 | 0 |
| manual_or_verification | 17 | 0 | 17 |
| manual_check | 2 | 0 | 2 |
| **합계** | **42** | **23** | **19** |

- 이번 수정 이후 tick 은 runner 가 `ticks.run_source` 를 **직접 기록**한다(기록 8건).
- 그 이전 34건은 기록이 없어 **스케줄러 5분 위상**(meta `last_started_run_at`, 위상 11:42:11)과 회차 창으로 사후 분류했고, 행마다 `why`·`confidence` 를 남겼다(추정임을 숨기지 않음).
- `runner.log` 호출 수(42) = DB tick 수(42) → **모든 tick 이 check.sh 경유**(직접 `python --tick` 실행 없음).
- **한계(정직)**: `check.sh` 의 run_source 판정은 meta `last_started_run_at` 과 **120초 이내**면 `scheduled` 로 본다. 그래서 예약 실행 직후에 손으로 돌린 check 는 `scheduled` 로 기록될 수 있다(실측: 11:53:48 수동 check 가 scheduled 로 기록됨). 즉 `scheduled` 개수는 "예약 위상과 2분 이내에 실행된 tick" 이라는 뜻이고, 순수 예약 실행 수와 ±1~2건 차이날 수 있다. 분류 근거는 행마다 `why`·`confidence` 로 남겼다.

### 3.2 중복 실행 원인(명시)

- 회차 23개 중 **7개 회차에서 2회 이상** 평가됐고, 중복은 전부 **19건**이다.
- 원인은 **체크 위상 겹침**: 예약 실행(5분 위상)이 그 회차를 평가한 직후, `scheduled-action check`(수동/검증)를 같은 5분 안에 다시 돌리면 두 번째 tick 은 `round_already_evaluated` 로 **새 신호·진입을 만들지 않고** 진단 행만 남긴다. 같은 회차 중복 tick 간격은 모두 5분 미만(최대 2.73분).
- 회차별 예약 tick 은 정확히 1회(`one_scheduled_tick_per_round`) — 스케줄러 이중 등록은 없다. 즉 중복은 **검증 편집·수동 check 실행 때문**이며 데이터 오염은 없다(회차 1회 평가 규칙이 막는다).

### 3.3 최신 실측 DB vs 미러

| 항목 | 실측(액션 state/) | 미러(research/.p55_prospective) |
|---|---|---|
| tick 수 (스냅샷 직전) | 42 | 35 |
| 최종 tick (스냅샷 직전) | 2026-11-22T11:45:26+09:00 | 2026-11-22T11:15:11+09:00 |
| SHA-256 (스냅샷 직전) | `a9e1be7d14c745688bce2736116d31ea1df364fa20c6468c15923d57c869bfa7` | `206b5990af1428437f8db2815bd0898f8183f73ba68a5675d9a74b43d23b0706` |
| SHA-256 (스냅샷 직후) | `a9e1be7d14c745688bce2736116d31ea1df364fa20c6468c15923d57c869bfa7` | `0cbab0d9a00d0625a663164c7a67bb6e84253b98bfbf6c256ce72de99e988c68` |
| 미러 갱신 시차 | — | **7 tick · 30.2분**(스냅샷 전) → 스냅샷 후 0 |

- 스냅샷: `2026-11-22T11:46:47+09:00` · `ok=True` · 행 수 {"ledger": 0, "rejections": 0, "ticks": 42, "events": 0, "rounds": 23}
- 스냅샷 직후 **행 수·tick_id 집합·최종 시각 동일**(`content_equal_after=True`). 파일 SHA-256 은 `False` 인데, SQLite backup 사본은 페이지 배치가 달라 **바이트가 달라지는 것이 정상**이며 그 근거를 `file_sha_note` 에 남겼다.
- 미러는 **읽기 전용 사본**이다. 스냅샷 이후 실측 원장이 계속 늘어 미러가 다시 뒤처지는 것은 설계상 정상이며, 검증 `T_mirror.mirror_never_ahead_of_live` 가 미러가 원장을 앞서지 않음을 확인한다.

## 4. P1-2 — 300종목 WS 특징 독립 전진 비교(연구버전 `ws_300_v2`)

실행: `python3 research/p55_ws_feature_bridge_v2.py --seconds 250 --top 300` (4세션 누적 마감봉 1051건·메시지 8,149건, 오류 0). 분석에는 **최근 세션 마감봉 345건**을 사용했다.

### 4.1 범위·방법

- 활성 상위 **295종목** 구독(거래대금 1시간 상위), WS 마감봉 **345건**을 원본 그대로 `research/.p55_ws_300_v2/ws_bars.jsonl` 에 append.
- 과거 2일 특징 창은 수집기 DB(`mode=ro`) 시드 + **마지막 as_of 봉만 WS 실시간 마감봉으로 대체**. 특징·규칙·게이트 코드는 54차 동결 그대로(정의 변경 0).
- 비교 단위 = 종목×회차 **250건**(서로 다른 종목 76개, 5회차).

### 4.2 같은 시각·같은 신호

| 항목 | 값 |
|---|---|
| 수집기 DB가 같은 as_of 봉을 가진 비교 | **55건** |
| 특징 벡터 동일 | **55/55** (최대 절대차 **0.0**) |
| 규칙점수·게이트(신호) 동일 | **55/55** |
| 봉 OHLCV 값 동일 | **55/55** |
| WS 봉이 판단시각 전에 도착 | **250/250** (p50 -90.02초·최대 -38.03초, 음수=판단시각 이전) |
| 수집기 DB가 as_of 봉을 아직 못 받은 종목 | 195건 — 이 경우 특징이 다른 것이 정상(그 차이가 WS 경로의 신선도 이점) |

### 4.3 특징별 사용 봉 전수 가용성

- 각 특징이 실제로 쓰는 봉 시각을 **이름별로 열거**해(`feature_bars`), 봉마다 수집기 수신시각(`bar_receipts.received_at`)이 `decision_at` 이하인지 **개별 판정**했다.
- **참조 봉 6750개 판정 · 위반 75개 · 전 특징 가용 종목 247/250**.
- 추가 직접 증거: `decision_at` 이후 수신된 봉을 **제거한 캐시로 특징을 다시 계산**해 값이 달라지지 않는지 확인(`removal_test_equal 247/250`).
- 이 검사는 저장된 WS 봉으로 **지금 다시 계산**해도 동일하다(검증 `U_ws300.independent_recompute_matches_stored_rules`: 같은 봉 값 종목에서 DB경로·WS경로 규칙점수/게이트 동일).
- REST 호출 **0건**, 수집기 429 증가 **0**.

### 4.4 미달 3건 — 숨기지 않고 그대로 보고

KRW-BLEND 11:35(특징 25개); KRW-ENS 11:35(특징 25개); KRW-ETC 11:35(특징 25개)

- 이 3종목(첫 회차 11:35 회차)은 as_of 포함 특징 창의 **1~4개 봉**이 수집기에 `decision_at` 이후(11:36:43 등)에 들어왔다. 즉 **그 봉들은 판단시각에 수집기 경로에 없었다**.
- 증거: 그 봉들을 제거하고 다시 계산하면 특징이 달라진다(`removal_equal=false`, 최대차 예: 6860928.5). 즉 원래 그 봉에 의존했다.
- 해석: WS 실시간 경로는 정상(봉 마감 즉시 수신)이지만, **수집기 시드 구간**에 늦게 들어온 봉이 섞이면 그 종목은 "판단시각 가용"이 깨진다. 이 3건은 위반으로 **계수해 보고**하고 성과·패리티 집계에서 제외하지 않고 별도 표기했다. 비율은 3/250(1.2%).

### 4.5 원장 분리(실적 합산 금지)

- 별도 원장 `research/.p55_ws_300_v2/ws_300_v2_ledger.db` · `strategy_version='ws_300_v2'` · `data_provenance='ws_feature_research_v2'` · append-only 트리거(delete/update 거부).
- 5분 Shadow 원장(`prospective_shadow`, `strategy_id=P1_rule_struct` 등)과 **테이블·파일·버전이 모두 다르고**, 이 원장에는 `entry_price`·`exit_price`·`realized_return` 컬럼 자체가 없다 → **실적 합산 불가 구조**.
- 이번 연구 결과는 신호 비교까지이며, 수익률·모의투자 실적으로 계산하지 않는다.

## 5. 회귀검증 · 패키지 해시 일치

`research/verify_p55_prospective_shadow.py` — 총 **287/287 PASS** (0 FAIL)

| 구간 | 검사 | 통과 | 결과 |
|---|---|---|---|
| A_artifacts | 27 | 27 | PASS |
| B_schema | 17 | 17 | PASS |
| C_causality | 7 | 7 | PASS |
| D_regression | 8 | 8 | PASS |
| E_quotes_p3 | 14 | 14 | PASS |
| F_append_only | 7 | 7 | PASS |
| G_separation | 6 | 6 | PASS |
| H_privacy | 1 | 1 | PASS |
| I_package | 16 | 16 | PASS |
| J_scheduled | 15 | 15 | PASS |
| K_report | 29 | 29 | PASS |
| L_bar_quality | 10 | 10 | PASS |
| M_depth_fill | 9 | 9 | PASS |
| N_independent_exit | 5 | 5 | PASS |
| O_watchdog | 8 | 8 | PASS |
| P_ws_bridge | 7 | 7 | PASS |
| Q_hash | 39 | 39 | PASS |
| R_entry_integration | 7 | 7 | PASS |
| S_exit_error | 4 | 4 | PASS |
| S_tick_persist | 8 | 8 | PASS |
| T_duplicate | 5 | 5 | PASS |
| T_mirror | 7 | 7 | PASS |
| T_run_source | 10 | 10 | PASS |
| U_ws300 | 21 | 21 | PASS |

러너 자체 회귀(`--regression`, 테스트 원장): **35/35 PASS** (qty_v2 10건 + 기존 25건)

### 5.1 최종 SHA-256 (파일 = ZIP 내부 = MANIFEST = 보고서 = 요약)

| 대상 | SHA-256 |
|---|---|
| `research/p55_prospective_shadow_runner.py` | `cc61c8edd65f119f92dece4e66a02a7632e92f095c290075145211d30308fe4b` |
| `research/verify_p55_prospective_shadow.py` | `27e09ff48f539531eb2955fedfb7b8f2a2ffccf69761363685ed8fba77c622ba` |
| `research/p55_ws_feature_bridge.py` | `66f1324c7740deba81472100247bd641cb94f7f218d07b4bc2ad0e32a30cfd05` |
| `research/p55_ws_feature_bridge_v2.py` | `67c91c106c23b0fea25296acc9d6690ea7eaac45f0b8da2e27e3ea9593ad3d5f` |
| `research/p55_ledger_audit.py` | `50b9747b18ceb909f02f0080e48417af35ea00e740023a0d6a4c2afa39b87925` |
| `research/p55_shadow_watchdog.py` | `7aa797654f3aa45bcb2ce4d81f7305e3c7c85153848cb27b7a6906bb474414cc` |
| `scheduled-actions/🔬-p1-p2-독립-shadow-전진/check.sh` | `432e9419ee3f968be1f403cae674100e3673172d8496b9fd59f6a6d9db32fa0e` |
| `scheduled-actions/🔬-p1-p2-독립-shadow-전진/action.md` | `f43093ae3d5cd4d0a968895cdf73e23cf7ab4c78e5ec44b095bd751f5a9c53e8` |
| `research/p54_track_b_precursor_chasing.py` | `3eb0854ca54424de323cfcbc267bd716446aef9240d07c4b36ab42858c0d0a32` |
| **ZIP 최종 SHA-256** | `3e9e6d1d33a14f8a361f3140e7d8d63a0f17024bb17c355f48d21ef431d9dab2` |

- ZIP 은 `research/.p55_diag/p55_independent_verification_package_20261122.zip`, 외부 매니페스트는 `research/.p55_diag/package_manifest_20261122.json`.
- ZIP 멤버는 **원본 파일 바이트 그대로** 넣었다(변형 사본 없음). 검증 `Q_hash.all_zip_members_byte_identical_to_source` 가 전 멤버를 대조한다.
- ZIP 자체 해시는 자기참조라 내부에 넣지 않고, 외부 MANIFEST·이 보고서·요약에만 적는다.
- 민감정보·사용자 식별자 스캔(코드·메타데이터·원장 DB·압축 전체): **0건**(`H_privacy`).

## 6. 텔레그램 변경 적용 통지

`[변경적용 · 코드감사후속(수량청산·오류전파)]` 1건 발송(발송 결과는 `research/.p55_diag/telegram_p55_code_audit_followup_20261122.json`).

## 7. 경계 준수

- 운영 수집기 `action.md`·`check.sh` 해시 **기준선 일치**(`J_scheduled.ops_collector_files_unchanged`).
- 동결 코드 `research/p54_track_b_precursor_chasing.py` SHA-256 `3eb0854ca54424de…` — 패키지·MANIFEST·원장 meta `frozen_code_sha256` 동일.
- 원장 `ticks.rest_calls` 합계 **0**, `ops_429_delta` 합계 **0**. 자동 주문 경로 없음, 실거래 비활성 유지.
- 실측 원장 append-only: 삭제·핵심필드 update·중복 event_id 삽입 모두 트리거가 거부(검증 `F_append_only`).

## 8. 정직한 해석·남은 한계

1. **실측 표본 0**: 등록 2026-11-22T09:52:36+09:00 이후 tick **49회**(감사 시점 42회·보고 시점 49회, 매 5분 누적) 동안 동결 규칙 후보가 0건이라 **신호 0·진입 0·청산 0·순손익 0**. 수량 청산·부분체결·오류전파는 **회귀·강제주입으로만** 입증됐고 실거래 표본은 아직 없다.
2. **qty_v2 이전 행**: 실측 원장에는 옛 회계 행이 없어(신호 0) 이행 문제가 없지만, 생기면 `qty_v1_legacy` 로 유도 계산해 이어서 평가한다(수정·덮어쓰기 없음).
3. **WS 300 독립의 한계**: 2일 특징 창은 여전히 수집기 DB 시드를 쓴다. 완전 독립은 상시 WS 이력 저장기가 필요하다. 이번 판은 **마지막 봉만 WS**로 대체한 비교다.
4. **미달 3건**: 위 4.4. 수집기 늦은 봉이 섞이면 그 종목은 판단시각 가용성이 깨진다 — 이 사실을 계수에서 빼지 않았다.
5. **중복 tick**: 검증·수동 check 로 같은 회차가 2회 이상 평가된다(데이터 영향 0, 진단 행만 증가). 자동 검증을 줄이면 자연히 사라진다.

## 9. 산출물

| 파일 | 내용 |
|---|---|
| `research/p55_prospective_shadow_runner.py` | P0-1 qty_v2 청산 회계 + P0-2 오류전파·tick_id 검증·run_source |
| `research/p55_shadow_watchdog.py` | tick_id 3곳 대조·runner rc·자체 오류 exit 2 |
| `research/verify_p55_prospective_shadow.py` | 회귀검증 A~U (287건) |
| `research/p55_ledger_audit.py` · `research/.p55_diag/p55_ledger_audit_20261122.json` | 실행 출처 분리·중복 원인·미러 대조(스냅샷 전/후) |
| `research/p55_ws_feature_bridge_v2.py` · `research/.p55_diag/p55_ws_feature_bridge_v2_20261122.json` | 300종목 WS 특징·신호 비교, 봉 가용성 전수 판정 |
| `research/.p55_ws_300_v2/ws_bars.jsonl` · `ws_300_v2_ledger.db` | WS 마감봉 원본·별도 비교 원장 |
| `scheduled-actions/🔬-p1-p2-독립-shadow-전진/check.sh` | run_source·tick_id·watchdog exit 2 전파 |
| `research/test_results/verify_p55_prospective_shadow_20261122.json` | 회귀검증 상세 |
| `research/.p55_diag/p55_independent_verification_package_20261122.zip` | 공유 패키지(원본과 바이트 동일) |
