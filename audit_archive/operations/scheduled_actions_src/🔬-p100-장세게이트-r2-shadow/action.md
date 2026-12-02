---
title: "🔬 P100 장세게이트 R2 Shadow A/B"
kind: scheduled-action
schedule:
  - repeat: interval
    every: "5m"
---

`P100_REG_GATE_R2`(**BTC 60분 수익률 ≥ 0% 이면 눌림 매수 진입 차단**)의 **비거래·관측 전용 Shadow A/B**를 5분마다 한 회차씩 돌린다. AI를 깨우지 않고 `check.sh`가 Python만으로 처리한다(사용량 0원). 실주문·자동주문·예산 집행·실거래·추천 발송은 없다. 기존 GEN3·ZVOL 전진 원장과 1분봉 DB 는 **`mode=ro` 로만 읽고 절대 쓰지 않는다**.

## 왜 이 게이트인가 (p100 실측)

눌림 매수(GEN3·ZVOL)의 손실은 약세장이 아니라 **시장이 오르는 중의 상대적 약세** 눌림에서 난다. 원장 1,706건에서 손실의 26~28%가 "BTC 60분 상승 중 / 시장 광범위 상승 중" 진입이었다. 반대 방향 게이트(약세장 회피)는 IS·OOS 모두 악화돼 기각됐다. 근거 원문: `research/reports/p100_regime_loss_gate_20261128.md`, 백데이터 `research/evaluation_summaries/p100_regime_loss_gate_20261128.json`.

| 후보 | 규칙 | 차단율 | 원장 OOS Δ |
|---|---|---|---|
| **R2 (이 액션, 주)** | `btc_ret_60m >= 0.0%` 차단 | 31~35% | +0.170%p/건 |
| R1 (보조) | `breadth_60m >= 0.40` 차단 | 28% | +0.180%p/건 |
| R4 (공격형) | R1 or R2 | 42% | +0.227%p/건 |

**확정 아님.** OOS가 4일뿐이고 개선폭이 극단 수익 몇 건에 기대며, 독립 재구성 표본의 정직한 기대효과는 +0.05~0.10%p/건이다. 그래서 실전 적용이 아니라 Shadow 전진 등록 후 판정이다.

## 규칙(고정 — 바꾸지 않는다)

- **차단 조건 R2**: `btc_ret_60m >= 0.0`(%). R1 = `breadth_60m >= 0.40`. R4 = R1 or R2. breadth = 60분(15분) 수익률 > 0 인 종목 비율(유효종목 50개 이상일 때만).
  - 주의: 이 섀도의 breadth 는 **봉 신선도 5분·유효 50종목** 위에서 계산한다(수집기가 종목을 순환 조회해 1분봉은 유동 상위 ~70종목만 존재). p100 리포트의 breadth 는 무제한 ffill 로 302종목을 세어 값 자체가 다르다 — **p100 과 직접 비교 가능한 것은 R2 뿐이고 R1·R4 는 정의가 다르다**(11-28 실측).
- **특징 시점**: 판단 시각 `t`(원장 `decision_epoch`)에 **실제로 수신되어 있던 마지막 KRW-BTC 봉**(`bar_receipts` 의 `received_at <= t` 중 최대 `bar_ts`, 중위 수신지연 161초). 영수증이 없으면 `t` 에 완료된 봉으로 대체하고 `feat_basis` 에 남긴다. 1분봉은 직전 완료봉만 쓰고 오래된 봉(2분 초과)은 결측 처리 — 미래 정보 없음.
- **A/B**: 진입을 새로 시뮬레이션하지 않는다. **A** = 원장이 실제로 진입한 그 거래 전부, **B** = 그중 R2 미차단만, **차단군** = R2 가 막았을 진입(원장에는 존재하므로 그 실현 손익을 그대로 관측). 같은 표본의 paired 분해다.
- **민감도 변형**: `r2_at_decision`(판단 시각에 완료된 봉), `r2_at_signal`(신호봉 직전 봉), `r2_at_entry`(p100 정의 — 진입 직전 봉)를 함께 남긴다.

## 하는 일 (AI 호출 0원)

`check.sh` → `runner/p100_reg_gate_shadow.py tick --state state` 1회(5분 주기). 정상이면 항상 `exit 1`(quiet). 판정 표본이 성숙한 회차에만 `exit 0` 으로 AI 턴을 열고, 예외만 `exit 2`(수리 턴).

1. `scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_{gen3,zvol,gen2}.json` 를 읽어 **새 신호 id 만** 관측 행으로 추가한다. 이미 청산된 과거 건은 seed 가 `retro` 로 따로 고정했으므로 전진 표본에 넣지 않는다(`seed.max_entry_epoch` 기준).
2. 신규 행마다 판단 시점 특징과 `regime_block_r2/r1/r4` 를 계산해 기록한다. 데이터가 아직 없으면 `gate_state=features_pending` 으로 남겨 다음 회차에 재시도한다.
3. 원장 상태(체결·청산·`pnl_pct`·`no_fill`)를 동기화한다.
4. A(전체)·B(잔존)·차단군의 건수·차단율·평균·승률·PF·누적·MDD 를 누적하고, 트랙별(GEN3/ZVOL)·일별 분해와 승격조건 4개를 갱신한다.

## 상태 파일

- `state/p100_reg_gate_r2_shadow.json` — 설정·전진 관측 행·전진 통계·`retro_summary`. tick 이 쓰는 유일한 파일.
- `state/retro_seed.json` — 2026-11-28 seed 시점의 과거 재계산본(`cohort=retro`, p100 재현 대조 포함). tick 은 쓰지 않는다.
- `state/tick.log` — 회차 1줄. `state/runner.err` — stderr.
- `research/evaluation_summaries/p100_reg_gate_r2_shadow_latest.json` — 집계 사본. **check 샌드박스는 자기 `state/` 밖이 읽기전용**이라 tick 이 만들 수 없다. 04시 보고 앞단계나 메인 에이전트가 아래로 갱신한다:
  `python3 scheduled-actions/🔬-p100-장세게이트-r2-shadow/runner/p100_reg_gate_shadow.py summary --state scheduled-actions/🔬-p100-장세게이트-r2-shadow/state`

## 2026-12-02 추가 — P1 역추출 관측 팔(추가 플래그만, R2 규칙 불변)

`research/reports/upbit_p1_p5_research_20261202.md` 의 P1 결과를 **관측 전용**으로 계승한다. **R2·R1·R4 규칙과 판정 기준은 한 글자도 바꾸지 않았고**, 새 예약 액션도 만들지 않았다(활성 상한 유지).

- `runner/p100_arms.py` — 판단 시각까지 수신된 1분봉만으로 `range_pos`·`dist_low60`·`tv5_share`·`ret60` 을 계산해 세 팔의 참/거짓을 관측 행에 기록한다.
  - `arm_ext`: `range_pos >= 0.60` & `dist_low60 >= 3.0%` (P1-B 확장상태 — DEV→OOS 리프트 2.61→2.50)
  - `arm_ext_vol`: `arm_ext` & `tv5_share >= 0.10` (확장+거래집중, 2.96→2.53)
  - `arm_dlow5`: `dist_low60 >= 5.4%` (단일 최고 리프트 3.54→3.48)
- **전진 관측 스캔**: 매 tick 마다 `fetch_log` 최근 15분 종목을 훑어 위 상태를 기록한다(`state/arm_scan`). 60분 창 봉이 **40개 미만인 희소 종목은 평가하지 않는다** — 희소 표본에서는 60분 저점이 과소평가되어 연구 기준(조밀 60봉)과 달라진다. 경보는 종목당 60분 1회, 60분 뒤 1분봉으로 `net_hold`·`net_tp5` 를 채운다(진입=경보+60초 첫 봉 시가, 청산=+60분 종가). **발송·주문·예산 집행 없음.**
- tick 시간 예산: 팔 채우기는 25초, 스캔은 30초를 넘으면 그 회차를 건너뛴다(`budget_skip_scan`). 실측 tick 2.4~11.8초(check.sh 상한 45초).
- 관측 팔이 예외로 죽어도 tick 은 기존 R2 경로·통계를 그대로 낸다(`arm_scan_status=error:...` 만 남는다).

## 판정 기준(사전 고정 · p100 6항)

전진 표본에서 ①차단군 평균 < 잔존군 평균 **5일 연속** ②**일(day) 블록 부트스트랩 95% CI 하한 > 0** ③차단율 **≤ 35%** ④**GEN3·ZVOL 양쪽 같은 부호** — 4개를 모두 채워야 "판정 검토 가능"으로 표기한다. 성숙 최소선은 청산 **200건**·**5일**. 그 전까지 모든 표기는 **`전진검증 중 · 비거래`** 이고, 이 액션은 **승격하지 않는다**(`live_enabled`·동결 파라미터·기존 원장 무수정).

**판정은 전진(`cohort=forward`) 표본으로만 한다.** `retro` 는 p100 구간 재계산으로, 판정 표본이 아니라 구현 재현성·현재 그림 확인용이다.

## 정상/경보

- 정상: `tick.log` 마지막 줄 `status=ok`, `p100_reg_gate_r2_shadow.json` 의 `last_tick_at` 이 15분 이내.
- 경보(수리 필요): `status=error`(원문 `error` 필드) 또는 `skipped_lock` 이 30분 이상 지속.
- 이 액션은 사용자에게 따로 메시지를 보내지 않는다. 성과는 **04시 종합 보고**가 `state/p100_reg_gate_r2_shadow.json`(전진)과 `state/retro_seed.json`(과거 재계산)을 읽어 요약한다.
- 판정 표본이 성숙하면 `state/verdict_pending.json` 이 생기고 그 회차에만 check 가 열린다. 검토 후 그 파일을 지우면 다시 quiet 로 돌아간다.

## 등록·경계

- 이 폴더는 2026-11-28 에 **준비만** 했고 등록은 메인 에이전트가 `scheduled-action register scheduled-actions/🔬-p100-장세게이트-r2-shadow` 로 한다.
- 읽기 전용 경계: `forward_trades_*.json`, `upbit_1m.db`·`upbit_1m.replica.db`, `bar_receipts` 는 읽기만. 쓰기는 이 폴더의 `state/` 뿐이고 다른 예약 액션의 원장·장부는 건드리지 않는다.
- `📈-업비트-모의투자-분석`·`📊-업비트-전진검증-채점` 액션과 동결 전략 파라미터, `live_enabled` 는 이 액션이 바꾸지 않는다.
