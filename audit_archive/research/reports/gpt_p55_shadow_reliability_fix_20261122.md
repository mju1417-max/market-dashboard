# 제55차 P1·P2 Shadow 검토에 따른 7대 신뢰성 수정 결과

- 작성: 2026-11-22T10:49:52+09:00 (KST) · 실행 태그 `p55-prospective-shadow/1.0.0` · 원장 스키마 `p55-prospective-ledger/1.0.0`
- 대상: GPT 지시서 **제55차 P1·P2 Shadow 등록 결과 검토에 따른 7대 신뢰성 수정**(`#11585`)
- 범위: ①해시 불일치 규명·일치 ②매 tick 독립 청산 ③연구용 WS → 특징 연결 실측 ④누락/불완전 봉·오래된 호가 분리 차단 ⑤잔량 부족 시 가상 전량체결 금지 ⑥신규 미래 Shadow 실측 보고 ⑦무과금 오류·실행누락 감지
- 제약 준수: P1·P2 동결 규칙·파라미터, UP·KR·US 운영 수집기, 모델, 예산, D70c, 실거래 코드, 운영 원장 **무수정**. 수집기 DB는 `mode=ro` 읽기만. **자동 실거래 비활성 유지**. REST 호출 0건(429 증가 0). 진행 중인 55차 트랙A 파일(`p55_ws_2tier_forward.py`, `.p55_ws/`)은 **읽기만** 했다.

## 0. 7항목 결과 요약

| 항목 | 상태 | 핵심 근거 |
|---|---|---|
| 1 해시 불일치 규명·일치 | **완료** | 원인 = 요약의 해시 채집(09:58:52 KST) 후 runner(10:01:19)·verify(10:00:55) 추가 수정, 패키지만 10:03:19 재빌드. 최종 파일에서 다시 계산해 파일·ZIP내부·MANIFEST·보고서·요약 SHA-256 **전부 동일** |
| 2 매 tick 독립 청산 | **완료** | 청산 평가를 tick 진입점으로 옮겨 `round_already_evaluated`·수집 지연·후보 0건과 무관하게 실행. 회귀 5건 PASS(차단된 회차에서도 청산 1건 체결) |
| 3 WS → 특징 연결 | **실측 완료** | WS 마감봉 133개 수집, 수집기 보유 봉 **값 완전 일치 126/126**, 같은 as_of 특징 **최대차 0.0**(52건), 판단시각 전 WS 가용 **62/62** vs 수집기 32/62, REST 0·429 Δ0 |
| 4 봉·호가 품질 분리 차단 | **완료** | `missing_bar`·`incomplete_bar`·`stale_quote`를 별도 stage/reason으로 `rejections`·`ticks`·`pipeline_diagnostics.jsonl`에 분리 기록. 실데이터 회차로 게이트 배선 검증 |
| 5 잔량 부족 시 가상 전량체결 금지 | **완료** | 100만원 미만이면 `partial_fill_insufficient_depth`(실제 금액·비율) 또는 `unfilled_insufficient_depth`, 청산 쪽 부족은 `exit_insufficient_depth`로 보류(실현손익 null). 회귀·통합검증 포함 |
| 6 신규 미래 Shadow 실측 | **보고(표본 0건 거래)** | 등록 2026-11-22T09:52:36+09:00 · tick 27회(2026-11-22T09:56:22+09:00~2026-11-22T10:48:52+09:00) · 정상 회차 12 · 오류 0 · 진입 0·청산 0·순손익 0 (아래 6절) |
| 7 무과금 오류·누락 감지 | **완료** | `p55_shadow_watchdog.py` (stdlib) + `check.sh` 연결: 정상은 exit 1(quiet, AI 0원), 연속오류 3회/간격 12분 초과/기록 누락 시 exit 2. 고정 4상황 실측 |

## 1. 러너 SHA-256과 ZIP 내부 사본 불일치 — 원인 규명과 일치

### 1.1 무엇이 달랐나 (실측)

| 대상 | 값 |
|---|---|
| 이전 요약(`gpt_p55_prospective_fix_20261122.json`)에 기록된 runner SHA-256 | `b51b40e9f220d772c7feab4ea2fb2466d80bba5539fd379d0117f64653d7a6ba` |
| 이전 요약에 기록된 verify SHA-256 | `356c9913b20b6ff665f886aa09b797e3afea76d9c1018a34fe2347109761c81f` |
| ZIP 안 runner 사본(당시 패키지) | `5d12816706f4b335bf30c43e62f3f05accb429c976ec493c7b00a5fbacbde810` |
| ZIP 안 verify 사본(당시 패키지) | `94f5ec811e1b5500e620aad6f3dadf95ef6963f99ec1ba44a4772ef6563c7891` |

### 1.2 원인 (시각 증거로 확정)

1. 요약 JSON의 `generated_at`은 `2026-11-22T18:58:52+09:00`인데, 이는 **UTC 09:58:52를 +09:00으로 표기한 오류**다(실제 09:58:52 KST). 즉 해시를 **09:58:52에 채집**했다.
2. 그 뒤 `verify_p55_prospective_shadow.py`가 **10:00:55**, `p55_prospective_shadow_runner.py`가 **10:01:19**에 마지막으로 수정됐다(파일 mtime).
3. 패키지 ZIP은 **10:03:19**에 다시 만들어졌고, 그 안에는 최종 runner(`5d1281…`)가 들어갔다.
4. 요약의 runner/verify 해시 줄은 **재계산하지 않았다** → 요약은 `b51b40e9…`, ZIP 내부는 `5d128167…` 로 갈라졌다.
5. 보고서 본문은 runner 해시를 직접 적지 않았고 ZIP 해시(`b9cee27d…`)만 적었다. 그래서 GPT가 본 불일치는 **요약의 해시 vs ZIP 내부 사본**이었다.

즉 계산 로직의 문제가 아니라 **해시 채집 시점과 최종 산출물 시점의 순서 결함**(스냅샷 후 추가 수정·재패키징, 요약 미갱신)이다. 코드·데이터의 위·변조는 없었다(당시 ZIP 내부 파일과 원본 파일이 동일했음).

### 1.3 이번 판의 일치 보장 (구조로 고정)

- 해시는 **최종 파일에서** 계산한다(`build_shadow_reliability_report_20261122.py`).
- ZIP 멤버는 **원본과 바이트 단위로 동일**하게 넣는다(이전 판의 '중립 문구' 변형 사본을 없앴다). 회귀검증 `Q_hash`의 `all_zip_members_byte_identical_to_source`가 전 멤버를 대조한다.
- 보고서 본문은 ZIP 자기참조를 피하려고 **압축에 넣지 않는다**. ZIP SHA-256은 외부 `package_manifest_20261122.json`·이 보고서·요약에만 적는다.
- 이전 회차 요약의 낡은 해시는 지우지 않고 `MANIFEST.json`의 `superseded` 블록에 **기록값·실제값·원인·수정판 이름**으로 남겼다(역사 보존 + 재발 방지).
- 민감정보·사용자 식별자 재확인: 코드·메타데이터·`aux_json`·원장 DB·압축 전체 스캔 **0건**(회귀검증 `H_privacy` 1/1 PASS).

### 1.4 최종 SHA-256 (파일 = ZIP 내부 = MANIFEST = 보고서 = 요약)

| 대상 | SHA-256 |
|---|---|
| `research/p55_prospective_shadow_runner.py` | `f8a0a17d5e53a5d761c046d4059786ce8b71a161b7055890bc94e0fa65778e5a` |
| `research/verify_p55_prospective_shadow.py` | `fb8a957763f47bada2c66b9ef929cb8bbee1010e5db68a359e1d495736b2bf54` |
| `research/p55_ws_feature_bridge.py` | `66f1324c7740deba81472100247bd641cb94f7f218d07b4bc2ad0e32a30cfd05` |
| `research/p55_shadow_watchdog.py` | `aa1a2e6d9e74a9e596abdbf511e5729b856dcfa510749d9e3396b064b1453105` |
| `scheduled-actions/🔬-p1-p2-독립-shadow-전진/check.sh` | `5c070109e59a43fbdd7b8b3342605d7bf4d7d449146919fd96b88a0159412ed5` |
| `scheduled-actions/🔬-p1-p2-독립-shadow-전진/action.md` | `f43093ae3d5cd4d0a968895cdf73e23cf7ab4c78e5ec44b095bd751f5a9c53e8` |
| `research/p54_track_b_precursor_chasing.py` (동결 코드) | `3eb0854ca54424de323cfcbc267bd716446aef9240d07c4b36ab42858c0d0a32` |
| **ZIP 최종 SHA-256** | `b0b51185dbe5832fd034742e9f44c2b1255b135c8ea425f8e8277064db9f8cbc` |

## 2. 매 tick 미청산 포지션 독립 청산 평가

**변경**: 청산 평가를 `evaluate_round`(회차 중복·수집 지연에 막히는 경로)에서 `tick()` **진입점 최우선 단계**로 옮겼다.

- 열린 포지션이 있으면 회차 평가보다 먼저 짧은 WS 호가(4초)를 받아 청산을 판정한다. `round_already_evaluated`·`data_stale`·후보 0건과 무관하다.
- 결과는 `ticks`의 `open_positions`·`exit_eval_independent`·`exits_checked`·`exits_filled`·`exit_stale_quote`·`exit_insufficient_depth`와 `state/last_tick.json`의 `exit_eval`, `pipeline_diagnostics.jsonl`의 `exits`에 남는다.
- 청산 판정 자체는 동결 규칙 그대로다: 목표 +5% / 손절 −3%(손절 우선) / 60분. 호가가 없으면 포지션을 유지한다.

**실측 검증(회귀 `N_independent_exit` 5/5 PASS)**: 이미 평가된 회차(`blocking_reason=round_already_evaluated`)에서도 열린 포지션 1건이 `bid VWAP 105.0`으로 청산되어 `realized 5.0%`, `net 4.9%`, `exit_fill_status=filled_full`, `exit_eval_independent=1`로 기록됐다. 다음 tick에서 열린 포지션 0.

**운영 현황(정직)**: 등록 이후 실제 신호가 0건이라 열린 포지션도 0건 → 실측 원장의 `exit_eval_independent`는 아직 0회다. 위 동작은 테스트 원장에서만 확인됐다.

## 3. 연구용 WebSocket 실시간 수신 경로 ↔ 특징 계산 연결 (실측 검증)

### 3.1 검증한 설계

- **과거 이력**은 수집기 DB(`upbit_1m.db`, `mode=ro`)에서 시드한다. 1분봉 몇 분치로 2일 특징 창을 만들 수는 없기 때문이다(이 한계를 숨기지 않는다).
- **마지막 봉(들)** 은 Public WS `candle.1m` 실시간 봉이 우선한다. 54차 `fresh_rows`가 쓰는 `_db_bars`만 병합 함수로 교체해 **특징 정의를 한 줄도 바꾸지 않았다**(`research/p55_ws_feature_bridge.py`, 55차 트랙A `MergedBars`와 같은 방식).
- 봉 마감 판정: 같은 종목의 다음 분 첫 메시지가 오는 순간 이전 봉을 마감으로 확정(트랙A 수신기와 동일 기준).

### 3.2 실측 결과 (2회 수집, 상위 거래대금 24종목)

| 항목 | 값 |
|---|---|
| 수집 세션 | 2회(150초·160초, WS 메시지 722·841건, 오류 0) |
| 마감 봉 관측 | **133건** |
| 수집기 보유 봉 | 126건 |
| **봉 값 일치(OHLCV)** | **126/126 완전 일치** |
| **특징 값 일치(같은 as_of)** | **52건, 최대 절대차 0.0**, 규칙점수 동일 52/52 |
| as_of 봉 가용성(판단시각 기준) | **WS 62/62 (100%)** vs 수집기 32/62 |
| WS 봉 마감 감지 지연 | p50 5.08초 · p90 35.08초 · 최대 58.08초 |
| 같은 봉의 수집기 수신 지연 | p50 82.0초 · p90 268.0초 · 최대 302.0초 |
| REST 호출 / 429 | 0건 / 누적 429 Δ0 |

해석: ①값은 완전히 같다(특징 왜곡 0) ②WS는 봉 마감 후 수 초~수십 초에 쓰지만 수집기는 같은 봉을 중앙 82초·p90 268초 뒤에 받는다 ③그래서 판단시각(회차마감+98.1초)에 as_of 봉이 DB에 있는 비율이 **32/62**에 그친다. 즉 현재 인과성 차단의 상당 부분은 **수집 경로 지연** 때문이고, WS 병합 경로는 그 지연을 없앤다.

### 3.3 남은 한계

- 완전 독립(수집기 DB 없이)은 **장시간 상시 WS 이력 저장**이 필요하다(현재 없음). 55차 트랙A `MergedBars`는 메모리 병합이라 재시작 시 이력이 사라진다.
- 따라서 이번 판은 **검증까지** 했고 러너의 기본 특징 소스는 바꾸지 않았다. 특징 소스 변경은 동결 원형의 진입시각 의미를 바꾸므로 **새 버전 동결**로만 해야 한다(이번 제약 위반 방지).

## 4. 누락 봉·불완전 봉·오래된 호가 별도 차단·기록

새 사유 코드(모두 `rejections.stage/reason` + `ticks` 카운터 + `pipeline_diagnostics.jsonl`에 분리 기록):

| 코드 | 정의 | 기록 위치 |
|---|---|---|
| `missing_bar` | as_of 봉이 없거나, 직전 5분 중 빠진 봉이 있어 5분 특징이 공백을 건너뛰어 계산됨 | `rejections(stage=bar_quality)`, `ticks.missing_bar_blocked`, `ticks.missing_bar_universe`, `pipeline_diagnostics.blocks.missing_bar` |
| `incomplete_bar` | as_of 봉을 **마감 전**(bar_ts+60 이전)에 처음 받아 부분 값일 가능성 | `rejections(stage=bar_quality)`, `ticks.incomplete_bar_blocked`·`incomplete_bar_universe` |
| `stale_quote` | 호가 관측 후 **5.0초** 초과(진입·청산 공통) | `rejections(stage=quote 또는 exit)`, `ticks.stale_quote_blocked`·`exit_stale_quote` |
| `insufficient_depth` | 30단 누적 잔량 < 100만원(진입) / 청산 필요금액 미달(청산) | `rejections(stage=depth 또는 exit)`, `ticks.insufficient_depth_blocked`·`exit_insufficient_depth` |
| `causality_violation` | 후착 봉(기존) | 그대로 유지 |

**실데이터 검증(회귀 `L_bar_quality` 10/10 PASS)**: 09:05 회차(POD/PUFFER 후착 사례)에서
- 기준선은 이전과 같이 `causality_violation`으로 차단,
- POD의 as_of 봉 수신기록만 제거하면 **`bar_quality/missing_bar`**로만 차단(인과성 사유로 새지 않음),
- POD 수신시각을 마감 30초 전으로 바꾸면 **`bar_quality/incomplete_bar`**로 차단,
- 라이브 원장에서는 봉 품질 통계가 매 tick `missing_bar_universe`로 남는다(최근 tick 예: 47행 중 25종목).

## 5. 100만원 호가잔량 부족 시 가상 전량체결 금지

| 상황 | 기록 |
|---|---|
| ask 30단 누적 ≥ 100만원 | `filled_ws_ask_vwap` (기존) |
| 10% ≤ 누적 < 100만원 | **`partial_fill_insufficient_depth`**, `entry_price`=실제 체결분 VWAP, `entry_filled_krw`·`entry_fill_ratio` 기록, 손익은 **그 금액 기준으로만** |
| 누적 < 10% | **`unfilled_insufficient_depth`**, `entry_price`·`realized_return`·`net_return` = NULL + `rejections(stage=depth)` |
| 청산 bid 잔량 < 필요금액 | **`exit_insufficient_depth`**로 청산 보류, 포지션 유지, 실현손익 NULL |
| 호가 나이 > 5.0초 | **`unfilled_stale_quote`** / 청산은 `exit/stale_quote`로 보류 |

검증(회귀 9건 신규 + 통합 6건): 진입 부분체결 400,000원(비율 0.4) → `entry_filled_krw=400000`, 손익 NULL 유지 → 목표가 청산 시 **청산도 400,000원 기준**(`exit_filled_krw=400000`, `realized 5.8941%`, `net 5.7941%`). 청산 잔량 300,000원이면 **체결 0건**으로 두고 `exit/insufficient_depth`만 남기며 실현손익은 NULL. `unfilled_*` 상태가 손익을 갖는 행 0건.

## 6. 신규 미래 Shadow 실제 실측 (등록 이후)

원장: `scheduled-actions/🔬-p1-p2-독립-shadow-전진/state/prospective_shadow.db`
(append-only · 삭제·핵심필드 변경 트리거 차단 · 테스트 원장과 물리 분리)

| 항목 | 실측 |
|---|---|
| 등록 시각 | 2026-11-22T09:52:36+09:00 |
| prospective 시작 | 2026-11-22T09:56:22+09:00 |
| tick 실행 | **27회** (2026-11-22T09:56:22+09:00 ~ 2026-11-22T10:48:52+09:00) |
| tick 간격 | p50 1.02분 · 최대 5.55분 · 12분 초과 0회 |
| 오류 tick | **0건** |
| 정상 회차(오류·차단 없음) | **12회** |
| 차단 회차 | {"round_already_evaluated": 15} |
| 평가 회차(rounds) | 12 |
| 인과성 차단 | 0건 (누적 탈락 0건) |
| 누락 봉·불완전 봉·오래된 호가 차단 | 0건 (해당 단계까지 도달한 후보가 없음) |
| 신호 / 진입 체결 / 청산 체결 | **0 / 0 / 0** |
| 순손익(realized·net) | **0** (실현 0건, 평균 null) |
| 미청산 포지션 | 0 |

**정직한 해석**: 등록 이후 약 52.5분(tick 27회) 동안 동결 규칙(규칙점수 ≥1.0)을 만족하는 후보가 **한 건도 발생하지 않았다**(회차별 `rule_candidates=0`, 게이트 통과 47~59종목). 그래서 진입·청산·손익이 모두 0이다. 이는 조건을 완화하지 않은 결과이며, 표본 0건을 성과로 포장하지 않는다. 표본이 쌓이면 같은 `--report` 명령으로 그대로 재산출된다.

## 7. 저비용 오류·실행 누락 감지 체계

`research/p55_shadow_watchdog.py`(표준 라이브러리만, 과금 0) + `check.sh` 연결.

| 판정 | 조건(기본값) | check.sh |
|---|---|---|
| 정상 | 연속 오류 < 3, 간격 ≤ 12분, 마지막 tick 12분 이내 | `exit 1`(quiet, AI 0원) |
| 경보 | `consecutive_errors`(3회 연속) / `missed_run`(직전 tick 간격 > 12분) / `tick_missing`(이번 실행이 기록을 못 남김) / `tick_aged`(마지막 tick > 12분) | `exit 2` → 예약 시스템이 복구 turn을 연다 |

실측(회귀 `O_watchdog` 8/8 PASS): 정상 → rc 0, 3회 연속 오류 → rc 2, 60분 공백 → rc 2, 40분 경과 기록 → rc 2, 기록 없음 → rc 2. `check.sh`가 감시기를 호출하고 경보에서만 `exit 2`를 내는지 소스로도 확인. 실제 예약 점검 실행: `outcome=quiet`, `exit_code=1`, 13초, `rest_calls=0`.

**한계(정직)**: 이 액션이 아예 실행되지 않으면(스케줄러 정지) 감시기 자신도 돌지 않는다. 이 경우는 별도 30분 주기 감시 액션이 `last_tick.json` 나이만 보고 `exit 2`를 내야 잡힌다(등록은 메인 판단). 필요 시 그 정의를 추가로 준비한다.

## 8. 회귀검증 결과

`research/verify_p55_prospective_shadow.py` — 총 **207/207 PASS** (0 FAIL)

| 구간 | 검사 | 통과 | 결과 |
|---|---|---|---|
| A_artifacts | 21 | 21 | PASS |
| B_schema | 17 | 17 | PASS |
| C_causality | 7 | 7 | PASS |
| D_regression | 8 | 8 | PASS |
| E_quotes_p3 | 14 | 14 | PASS |
| F_append_only | 7 | 7 | PASS |
| G_separation | 6 | 6 | PASS |
| H_privacy | 1 | 1 | PASS |
| I_package | 13 | 13 | PASS |
| J_scheduled | 15 | 15 | PASS |
| K_report | 21 | 21 | PASS |
| L_bar_quality | 10 | 10 | PASS |
| M_depth_fill | 9 | 9 | PASS |
| N_independent_exit | 5 | 5 | PASS |
| O_watchdog | 8 | 8 | PASS |
| P_ws_bridge | 7 | 7 | PASS |
| Q_hash | 31 | 31 | PASS |
| R_entry_integration | 7 | 7 | PASS |

러너 자체 회귀(`--regression`, 테스트 원장): **24/24 PASS** — 기존 15건(후착 592·586초 차단, event_id 결정론, append-only, 봉가격 금지, replay 승격 금지) + 신규 9건(잔량 부분체결·미체결·호가 나이, 봉 품질 3사유, 청산 잔량 보류·충분 시 체결).

## 9. 경계 준수

- 운영 수집기 `action.md`·`check.sh` 해시 **기준선 일치**(회귀 `J_scheduled.ops_collector_files_unchanged`).
- 원장 `ticks.rest_calls` 합계 **0**, `ops_429_delta` 합계 **0**.
- 동결 파라미터·게이트·예산 15/일·쿨다운 60분 **변경 없음**(동결 파일 `code_sha256` 일치 확인).
- 자동 주문 코드 경로 없음, 실거래 비활성 유지.
- 55차 트랙A 파일은 읽기만(`p55_ws_2tier_forward.py`·`.p55_ws/` 쓰기 0). 트랙A 원장 `forward_ws.db`는 `mode=ro`로도 쓰지 않았다(컬럼·테이블 구조만 읽음).

## 10. 이번 수정에서 추가로 발견·수정한 결함 (숨기지 않음)

**진입 호가 필드가 원장 INSERT에서 빠져 있었다.** 이전 판 `evaluate_round`는 `entry` 딕셔너리를 만들어 `entry_decision_at` 판단에만 쓰고, 실제 INSERT 레코드에는 `entry_price`·`entry_price_source`·`entry_quote_received_at`·`entry_quote_ts`·`entry_quote_age_s`·`entry_quote_delay_s`·`entry_fillable_krw`·`entry_fillable_1m`·`entry_best_ask/bid`·`entry_spread_pct`·`entry_book_levels`를 넣지 않았다. 그대로 두면 **첫 실제 신호가 `fill_status=filled_ws_ask_vwap`인데 `entry_price=NULL`로 저장되어 실현손익을 영원히 계산할 수 없게 된다.**

- 왜 드러나지 않았나: 등록 이후 실제 신호가 0건이었고, 기존 검증은 `insert_signal`을 직접 호출해 이 누락을 지나갔다.
- 조치: `rec`에 `**entry`를 넣어 12개 진입 필드를 모두 원장에 기록. 통합검증 `R_entry_integration` 6/6 PASS(부분체결 진입 100.1원·40만원 → 목표 청산 106.0원, realized 5.8941%).
- 데이터 영향: 실측 원장 신호 0건이므로 **기존 기록 오염 없음**(append-only 원장에 잘못된 행이 없다).

## 11. 남은 한계와 다음 단계

1. **표본 부족**: 등록 후 52.5분, 실제 신호 0건. 신뢰성은 구조·회귀로 입증했지만 성과 표본은 아직 없다.
2. **특징 소스**: WS 병합 경로는 값 일치·지연 우위가 실측됐으나 기본값으로 바꾸지 않았다(동결 의미 변경). 다음 동결 판에서 채택 후보.
3. **완전 독립 WS 이력**: 상시 수신기 + 디스크 이력이 있어야 수집기 DB 의존을 0으로 만들 수 있다(55차 트랙A 계보).
4. **감시 사각지대**: 액션 자체가 안 돌면 감시기도 안 돈다(7절 한계).
5. **시각 표기 버그**: 이전 요약의 `generated_at`이 UTC를 +09:00으로 표기했다(09:58:52 → 18:58:52). 이번 산출물은 KST로 통일했다.

## 12. 산출물

| 파일 | 내용 |
|---|---|
| `research/p55_prospective_shadow_runner.py` | 신뢰성 1~7항 실행기(독립청산·봉품질·잔량·--report) |
| `research/p55_shadow_watchdog.py` | 무과금 오류·실행누락 감시(exit 0/2) |
| `research/p55_ws_feature_bridge.py` | WS → 특징 연결 실측기 |
| `research/verify_p55_prospective_shadow.py` | 회귀검증(A~R) |
| `research/.p55_diag/p55_ws_feature_bridge_20261122.json` | WS 봉 값·특징 일치·가용시각 실측 |
| `research/.p55_diag/p55_prospective_regression.json` | 러너 회귀 24건 |
| `research/test_results/verify_p55_prospective_shadow_20261122.json` | 회귀검증 상세 |
| `research/.p55_diag/p55_independent_verification_package_20261122.zip` | 공유 패키지(원본과 바이트 동일) |
| `research/.p55_diag/package_manifest_20261122.json` | ZIP·멤버 SHA-256, superseded 기록 |
| `scheduled-actions/🔬-p1-p2-독립-shadow-전진/action.md` · `check.sh` | 5분 tick + exit 2 경보 |
