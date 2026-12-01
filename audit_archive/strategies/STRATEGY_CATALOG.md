# 동결 전략 카탈로그 (실제 공식·파라미터·실행 코드)

2026-12-01 20:30 KST 기준. 각 항목의 전체 원본은 `forward/`의 상태 JSON, 실행 코드는 `strategies/code/` 아래에 있다.
표기: 조건은 모두 **봉 마감 값** 기준이며, 진입은 판단 시각 이후 첫 1분봉 시가다. **실주문 없음(비거래·관측 전용).**

## 1. 3시장 일봉 스윙 (P118 + P120 E) — `🌟` Shadow

| 규칙 | 시장 | 조건 | 보유 | 목표 | 비용 |
| --- | --- | --- | --- | --- | --- |
| `KR_M` KR 급락반등 정밀 | KR | r5 <= -0.075 · rs5 >= -0.03 · gap1 >= 0.01 | 10일 | +5% | 0.25% |
| `KR_S` KR 급락반등 완화 | KR | r5 <= -0.05 · rs5 >= -0.05 · gap1 >= 0.005 | 10일 | +5% | 0.25% |
| `US` US 급락반등 | US | r5 <= -0.05 · rs5 >= -0.05 · gap1 >= 0.02 | 10일 | +5% | 0.15% |
| `UP` UP 신고가 돌파 | UP | hh60 >= -0.03 · vratio5 >= 1.6 · c_ma20 > 0.0 · idx_ma60 > 0.0 | 5일 | +5% | 0.45% |
| `US_HGB_E` US HGB분류 상위2% | US |  | 10일 | +10% | 0.15% |

- 슬롯 5 · 가중 0.2 · 판정: 청산 25건+경과 21일(현재 미성숙)
- 코드: `strategies/code/P118_P120_SWING_DAILY/swing_shadow.py`
- 원본: `forward/swing_daily_shadow.json` (규칙별 신호·커버리지)

## 2. KR 1시간봉 스윙 (P119 + P120 A) — `🕒` Shadow

| 규칙 | 조건 | 보유 | 목표 | 비용 |
| --- | --- | --- | --- | --- |
| `KR_INDEXDIP_RANGE` KR 주력 시장급락+레인지 | idx_r24 <= -0.035364 · rng24 >= 0.21448 | 72시간 | +10% | 0.25% |
| `KR_BREAK_VR25` KR 돌파+거래량 | hh120 >= -0.005 · vr6_24 >= 2.5 | 72시간 | +10% | 0.25% |
| `KR_PARAB_H72` KR 파라볼릭 모멘텀 | rng24 >= 0.21448 · hh24 >= -0.0046083 | 72시간 | +10% | 0.25% |
| `KR_INDEXDIP_MLP_A` KR 급락∩MLP알파 상위1% | idx_r24 <= -0.035364 · rng24 >= 0.21448 | 72시간 | +10% | 0.25% |

- 코드: `strategies/code/P119_KR_1H/kr_1h_swing_shadow.py`, `simulate.py`
- 원본: `forward/kr_1h_swing_tick.log`, `backtests/p119/*.json`

## 3. US 1시간봉 신경망 (P121) — `🇺🇸` Shadow

- `US_1H_HGB_Z` US P121 알파 상위1%: P121 Z(경계 후보 · 전진검증) · 보유 72시간 · 목표 +10% · 상위 1.0% · lookback 520봉
  - OOS: A(하루 전체 순위) +0.71%/건 (CI +0.01~+1.36, 1,424건/252일) · B(봉 마감 누적 순위, 이 액션) +0.55%/건 (CI −0.11~+1.21, 1,284건/249일, 상위5일 제외 +0.29%, 5슬롯 +64% MDD −40%)

- 코드: `strategies/code/P121_US_1H/us_1h_mlp_shadow.py` · 모델 사양 `models/artifacts/p121_us1h_alpha4810.json`

## 4. P110 C3 (TP3/60분) — `🔬` Shadow

- 조건: **dist_high60 ≤ −1.2048% & ret60 ≥ +1.0204% & ret15 ≥ +1.2121%**
- 진입: 판단 시각(실수신) 이후 첫 1분봉 시가 · 5분 내 봉 없으면 EXPIRED_NO_FILL
- 청산: +3.00% 지정 매도(터치=체결 가정) · 미체결 시 60분 시점 종가 · 손절 없음
- 비용: 실측 스프레드(수신 가능 스냅숏) + 왕복 0.10%; 없으면 직전 24시간 스프레드 중앙값 + 0.10%
- 상한: 일 10건 · 쿨다운 30분
- 코드: `strategies/code/P110_C3/p110_c3_shadow.py` · 원본: `forward/p110_c3_shadow.json`

## 5. P113 모멘텀 (TP5/120분) — `🔬` Shadow

- 조건: **ret_from_open ≥ 3.2189% & ret60 ≥ 4.6296%**
- 피처 정의: ret60 = c[i]/c[i-60]-1 · ret_from_open = c[i]/c[anchor]-1 · anchor = 같은 세션(3분 초과 공백 분리)에서 KST 자정 이후 첫 봉 (엔진 dsys 동일)
- 청산: +5.00% 지정 매도(터치=체결 가정) · 미터치 시 120분 시점 종가 · 손절 없음
- 코드: `strategies/code/P113/p113_shadow.py` · 원본: `forward/p113_shadow.json`

## 6. GEN3 2×2 (−15% 할인 · 24h 보유) — `🔬` Shadow

- 규칙: pos<=0.15 (KST 00:00 누적 레인지) & ret60<=-1.5% & 60분거래대금>=1,000만원, 30분 쿨다운
- 필터: 고점 대비 -15.0% · 제외 ['-10%', '-20%', 'R2 결합']
- 보유: A 120분 / B 1440분 · 비용 수수료 0.05%/편도 + 슬리피지 0.05%/편도(호가 관측 시 스프레드 절반과 max, 중복차감 없음)
- 코드: `strategies/code/GEN3_2X2/gen3_2x2_shadow.py` · 원본: `forward/gen3_2x2_shadow_full.json`

## 7. GEN3 트레일3% 청산 A/B — `🔬` Shadow

- 정의: {'A': '현행 GEN3 만기 청산 — 진입 후 최대 120분, 만기 봉 종가(현행 마지막 가용 봉)', 'B': '진입 후 분봉 종가 고점 대비 −3% 하락 시 청산, 최대 120분', 'entry': '동일 신규 GEN3(UP_MR120) — pos≤0.15 & ret60≤−1.5% & 거래대금60분≥1,000만원, 종목별 30분 쿨다운, 판단 후 첫 봉 시가 진입, 15분 내 미체결은 no_fill', 'cost_bid': '매수 ask·매도 bid(호가 관측) — 미관측이면 0.05% 슬리피지', 'cost_flat': '원장과 같은 왕복 0.20%(수수료 0.05%×2 + 슬리피지 0.05%×2)', 'slots': '동일 초기자본 100.0% · 3슬롯 · 비복리 · 건당 자본/3', 'excluded': 'R2·pos 차단 없음(이번 비교 범위 밖)'}
- 코드: `strategies/code/GEN3_TRAIL3/gen3_trail3_ab_shadow.py` · 원본: `forward/gen3_trail3_shadow.json`

## 8. GEN3 A/B 눌림 조건 제거 — `🔬` Shadow(중지)

- 코드: `strategies/code/GEN3_A_B/gen3_ab_shadow.py` · 원본: `forward/gen3_ab_shadow.json`

## 9. P1·P2 동결 프로토타입 (전진 Shadow) — `🔬`

- P1 `P1_rule_struct`: **f_ret_60m ≥ 1.7114% AND f_z_vol_5m ≥ 1.27803** (frozen_param_sha256 `94fc4b1b…f718`, code_sha256 `3eb0854c…0a32`)
- P2 `P2_natural_rule_chase_demote`: 같은 조건에 추격 확률 감점을 적용한 탐색 팔 (sha256 `d5e5e3de…7e48`)
- 청산: +5% / −3% / 60분 · 진입은 판단 후 실호가 ask VWAP, 청산은 bid 사다리 소진
- 코드: `strategies/code/P1_P2/p55_prospective_shadow_runner.py` · 원본: `forward/p1_p2_ledger.jsonl`

## 10. P101C 급등 가속 전조 — `🔬` Shadow

- 요약: {"at": "2026-11-29T07:21:26", "rule": "P101C_UP_ACCEL_PRE_R1", "version": "p101c/1.0.0", "tier": "전진검증 중 · 비거래", "n_signals": 4, "n_filled": 4, "n_unfilled": 0, "n_closed": 2, "fills_in_900": 4, "fillable_rate": 1.0, "hit_target_rate": 0.0, "mfe_p50_pct": 0.4878, "cost_pct": 0.2, "pnl_per_trade_pct": -2.3483, "ci_low": -3.8741, "ci_high": -0.8226, "win_rate": 0.0, "n_days": 1, "day_blocks": [{"day": "2026-11-29", "n": 2, "mean": -2.3483}], "events": {"n": 1, "PRE": 0, "DURING": 0, "NONE": 1}, "pre_capture_rate": 0.0, "lead_p50_min": null, "verdict": "전진검증 중 · 비거래", "verdict_need": {"labelled": "2/200", "days": "1/10", "ci_low": -3.8741}, "verify_plan": {"min_labelled": 200, "min_days": 10, "ci_lower_gt": 0.0, "vs_baseline": "기존 GEN3 원장(같은 창) 비용 차감 손익 대비 개선", "note": "101차 사전등록 — 비거래 관측 전용. live_enabled=false 유지, 승격 없음."}, "expected_rise": {"per_signal_model": "미측정", "reference_max_rise_p
- 코드: `strategies/code/P101C/p101c_accel_shadow.py` · 원본: `forward/p101c_shadow.json`

## 11. P108 자가발전 엔진 (`p108/1.2.0`)

- 시험 후보를 세대별로 만들고 OOS·불변성·비용차감 CI를 통과한 것만 승격 후보로 등록한다.
- 누적 시험 6,634 · 승격 16 · watch 671 (2026-12-01 16:40 기준).
- 코드: `strategies/code/P108_ENGINE/p108_engine.py` · 원본: `strategies/p108_promotions.json`, `strategies/p108_candidates_sample.jsonl`

## 12. P123 심볼릭 GP (`v2`, round 44)

- 1시간봉 3시장에서 수식 트리(+,−,×,÷,max,min,log1p,abs,tanh…)를 진화시켜 조건 게이트를 만든다.
- 누적 승격 7건(promoted.jsonl) · 시장별 id_seq KR 121 / US 120 / UP 138
- 코드: `strategies/code/P123/p123_selfevolve.py`, `models/code/p123/level3_expr_gp.py`
- 원본: `research/evaluation_summaries/p123_v2_run_20261201/ledger.jsonl`, `backtests/p123/*.json`

## 부록: 조건 피처 정의

`r5` = 5일 수익률, `rs5` = 5일 시장 대비 상대강도, `gap1` = 시가 갭, `hh60` = 60일 신고가 대비 위치,
`dist_high60` = 60분 고점 대비 위치, `ret60` = 60분 수익률, `ret15` = 15분 수익률,
`ret_from_open` = 세션 시가 대비 수익률. 전체 피처 목록은 `models/FEATURES.md`.
