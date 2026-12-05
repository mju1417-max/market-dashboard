---
title: "🔬 ENTRY_GAP R2 Shadow 전진"
kind: scheduled-action
schedule:
  - repeat: interval
    every: "5m"
paused: true
flexible: true
---

`UP_GEN3_ENTRY_GAP_R2` 사전등록(`research/.p88_track_b/shadow_prereg_UP_GEN3_ENTRY_GAP_R2.json`)의 **독립 Shadow(비거래·연구 전용)** 를 5분마다 한 회차씩 돌린다. AI를 깨우지 않고 `check.sh`가 Python만으로 처리한다(사용량 0원).

## 무엇을 재는가

GEN3 원규칙(다음 1분봉 시가 진입, 120분 만기)에 **진입 취소 규칙 하나**만 더한다: `entry_price / signal_bar_close - 1 > +0.20%` 이면 그 진입을 **취소**(체결 없음으로 기록, 손익 0 아님·분모 제외).

세 팔을 같은 후보·같은 비용(왕복 0.1999%)·같은 예산(하루 20건 FIFO·종목 30분 쿨다운)으로 비교한다.

- **A_baseline** — 필터 없음(현행).
- **B_refill** — 필터 적용 + 취소분은 예산·슬롯을 쓰지 않고 **다음 후보가 그 슬롯을 채운다**(실제 운영 방식). **판정 기준 팔**.
- **C_norefill** — 필터 적용 + 취소로 빈 슬롯은 그대로 빈 채(순수 필터 효과). 하루 후보 슬롯 20개 고정.

기계 의미(2026-11-26 18:50, 성숙 표본 0건 상태에서 고정): 쿨다운으로 건너뛴 후보는 A·B·C 어느 팔에서도 슬롯을 쓰지 않는다. 취소는 C에서만 슬롯을 쓴다.

## 89차(#18983) 추가 2팔 — 같은 회차에서 나란히

2026-11-26 19:51:20 사전등록(`research/.p88_track_b/shadow_prereg_UP_GEN3_LOW_TURNOVER_ONLY_R1.json`)으로 두 팔을 **이 액션의 같은 5분 회차**에 추가했다. 입력(1분봉 DB·`bar_receipts`·GEN3 장부)과 저장소(`state/shadow_entry_gap.jsonl`)를 R2 와 공유하므로 추가 계산·AI 호출이 없다.

- **D_GAP_LE_0** — 진입가가 신호봉 종가 **이하**(갭 ≤ 0)일 때만 진입. 조건 탈락은 예산·슬롯을 쓰지 않고 다음 후보가 채운다(B_refill 과 같은 슬롯 의미).
- **E_LOW_TURNOVER_ONLY_R1** — 갭 ≤ 0 **그리고** 신호 시점 60분 거래대금 ≤ **88,860,000원(8,886만원)** 일 때만 진입. 거래대금은 GEN3 장부 `metrics.turnover_60m_krw` 를 그대로 쓴다(없으면 진입하지 않는다 — 추정 금지). 8,886만원은 89차 P1 표본 1,232건의 중앙값이다.
- 두 팔의 분모는 **사전등록(19:51:20) 이후 신호만**이다. 그 전 후보 수는 `candidates.n_pre_registration_excluded` 에 남는다.
- 판정은 R2 와 같은 게이트(성숙 200·블록 10·CI하한>0·PF>1.05·상위3 제외>0)에 2차 대조만 **E 는 D 대비**, **D 는 A 대비** 건당 +0.10%p 로 둔다.
- 상태는 `shadow_entry_gap_status.json` 의 `candidates` 블록(`arms`·`judgement`·`turnover_effect_vs_gap_le_0`)에 있다. `judgement`(R2)는 손대지 않았다.

## 89차 후속(#19092) 추가 1팔 — 조기 포착 F_EARLY_CAPTURE_R1

2026-11-26 21:05 사전등록(`research/.p88_track_b/shadow_prereg_UP_EARLY_CAPTURE_R1.json`)으로 **조기 포착 팔 F** 를 같은 5분 회차에 넣었다. A~E 의 계산·저장소·판정은 **한 줄도 바꾸지 않았고**, F 는 자기 저장소(`state/shadow_early_capture.jsonl`)에만 쓴다.

- **무엇을 재나** — GEN3가 놓친 급등을 미리 잡을 수 있는가. 후보는 89차 P1 완화 풀(일중 위치 ≤0.40 · 직전 60분 ≤−0.5% · 60분 거래대금 ≥1,000만원 · 가격 ≥10원 · 하루 첫 60분 제외 · 종목 30분 쿨다운)이고, 자격은 ① `rs15`(종목 15분 수익률 − 전 종목 동일가중 15분 수익률) ≤ **−0.50%p**, ② `turn_ratio`(15분 거래대금 ÷ (60분 거래대금/4)) ≥ **0.80**, ③ 60분 거래대금 ≥ **3억원**.
- **예산·비용** — 하루 **체결 20건 FIFO**(GEN3 A팔과 같은 예산) · 30분 쿨다운 · 120분 보유 · 왕복 0.1999% 차감.
- **진입** — 신호를 실제로 본 시점 **이후 첫 1분봉 시가**(룩어헤드 0). 회차가 돌 때 그 봉이 아직 없으면 다음 회차에 채운다(추정 금지).
- **판정** — R2 와 같은 게이트(성숙 200 · 블록 10 · CI하한>0 · PF>1.05 · 상위3 제외>0)에 2차 조건 둘을 **모두** 요구한다: ① 100건당 포착 = GEN3의 **1.5배 이상**, ② 건당 손익이 GEN3 대비 **−0.10%p 이내**.
- **과거 근거(DEV 11-18~23)** — 누락 급등 직전 후보 369건 vs 동시간대·동유동성 대조군 1,488건: rs15 중앙 −0.658 vs −0.313%p(AUC 0.383 — 급등 직전이 시장 대비 더 약하다), turn_ratio 0.954 vs 0.880(AUC 0.518). 같은 예산·같은 창(11-20~26) 모의 결과는 GEN3 +0.41%/건·포착 14건 vs F +0.19%/건·포착 23건(놓친 급등 14건 포함) — **포착은 우월, 손익은 낮다**. 판정은 전진 표본으로만.
- **인과성 주의** — 과거 표본은 `bar_receipts` 로 확인된 데이터 도착시각 이후 진입으로만 계산했다. 60분 창(61봉) 전체가 1분 안에 도착한 판단점은 **0건**이고, 영수증이 하나라도 있는 창이 63.6%다(도착 지연 중앙 8분·p90 162분). 그래서 과거 표본은 '늦게 도착하면 늦게 진입' 기준이며, 영수증 확인 행만 쓰면 손익이 +0.19 → +0.03 → −0.94로 흔들린다. **무가정 측정은 라이브 전진이 맡는다.**

## 90차(#19217, 2026-11-26) 추가 기록 — 진입시점 분해·수신시각·예측 고정

기존 A~E·F 팔의 규칙·임계·저장소·판정은 **그대로** 두고, 기록 필드만 보강했다.

- `shadow_entry_gap_status.json` 의 `entry_timing` 에 팔별(GEN3 / EARLY_CAPTURE_R1)로 **① 급등 시작 전 진입**(onset > entry) · **② 급등 시점·이후 진입**(onset ≤ entry) · **연결 급등 없음** · **미측정**(+2시간 채점 전·데이터 부족) · **③ 수신시각 확인 건수**(`bar_receipts` 에 신호봉 영수증) 를 따로 누적한다. 네 칸의 합은 전체 진입 수와 같고, 채점 전 진입은 0으로 계상하지 않는다.
- 판단 시점 **예상 상승률**(`expected_upside_pct`)은 이 팔들에 산출기가 없어 `expected_upside_state='unmeasured'`(NULL)로 남긴다. **예측 기간**은 사전등록 보유 **120분 고정**(`horizon_state='rule_fixed'`)이며 도달 예상시간(eta)이 아니다. F 저장소 `shadow_early_capture.jsonl` 도 `received_at`·`recv_verified`·`entry_vs_onset`·`expected_upside_*`·`horizon_*` 를 함께 남긴다.
- 미수신·데이터 부족으로 포착을 계산할 수 없는 진입은 `unmeasured` 로 두고 다음 회차에 다시 본다(추정 금지).

## 판정 (사전 고정 — 바꾸면 새 사전등록)

- **7일은 중간 점검**일 뿐 판정이 아니다(값만 기록, `verdict=running`).
- **성숙 200건**(120분 만기 청산 완료) **그리고 독립 블록 10개**(블록=KST 일, 그날 성숙 체결 5건 이상)를 **모두** 채운 뒤에만 판정한다.
- 1차: B팔 비용 차감 건당 손익 블록 부트스트랩 95% CI 하한 > 0 · PF > 1.05 · 상위 3건 제외 평균 > 0.
- 2차(대조): 같은 기간 A팔 대비 건당 +0.10%p 이상, 델타 CI 하한 > 0.
- 중단: 성숙 75건에서 CI 상한 < 0 또는 PF < 0.85 → 폐기 기록 후 종료.
- 같은 표본으로 기준을 바꾸지 않는다. 실패하면 폐기 또는 새 사전등록.

## `check.sh`가 하는 일 (평시 `exit 1` quiet)

1. `runner/shadow_entry_gap.py --run --state state` 1회.
2. GEN3 전진 장부(`📊-업비트-전진검증-채점/state/forward_trades_gen3.json`, **읽기 전용**)에서 사전등록 시각(2026-11-26 17:10 KST) 이후 신호만 고르고, `bar_receipts`(UP 수집기, **읽기 전용**)에 신호봉·진입봉 영수증이 있는 건만 측정 대상으로 넣는다. 영수증 없는 건은 `n_unverified`로 세고 분모에서 뺀다(추정 금지).
3. 신호 단위 행을 `state/shadow_entry_gap.jsonl`(**자기 저장소**)에 남기고 **저장소 ∪ 현재 장부**로 측정한다. GEN3 장부는 `CLOSED_KEEP=600` 창(약 3.7일)만 보존하므로, 이 저장소가 없으면 10일 블록 판정이 불가능하다. 저장소는 임시파일→rename 원자 교체.
4. 회차 스냅숏을 `state/shadow_entry_gap_runs.jsonl`에 append, 최신 상태를 `state/shadow_entry_gap_status.json`에 쓴다(`cycle`·`arms`·`cancelled`·`blocks`·`diagnosis`·`judgement`·`sim_semantics`).

쓰기는 이 폴더의 `state/` 안에서만 한다. GEN3 장부·업비트 1분봉 DB·동결 전략·운영 원장·예산·실거래 **수정 0**.

## 경보/정상

- 정상(신규 후보 0건 회차 포함): `exit 1`(quiet) — AI를 깨우지 않는다.
- **판정이 바뀌는 회차만 `exit 0`**(열림): `judgement.verdict` 가 `running` 에서 `stop_discard` 또는 `pass_candidate_promotion` 으로 바뀐 순간, 또는 `candidates.judgement.{D_GAP_LE_0|E_LOW_TURNOVER_ONLY_R1}.verdict` 가 같은 방식으로 바뀐 순간(89차). 판정 이력은 `state/.judgement.json` 에 남는다(`candidate_verdicts` 포함).
- 경보: `exit 2` — runner 비정상 종료 · status/저장소 미갱신 · JSON 파싱 실패. 예약 시스템이 복구 turn을 연다.

## 이 액션이 (예외적으로) 열렸을 때

1. `state/shadow_entry_gap_status.json`의 `judgement`·`cycle`·`arms`·`cancelled`와 `state/shadow_entry_gap_runs.jsonl` 마지막 3줄을 읽는다.
2. 판정이 바뀐 경우에만 그 사실(어느 팔·성숙 수·블록 수·CI·PF·델타)을 정욱님 보고에 올린다. **이 자리에서 임계·규칙·팔 구성을 바꾸지 않는다** — 바꿔야 하면 새 사전등록 파일을 만들고 별도 승인을 받는다.
3. runner 실패면 `state/runner.log` 마지막 40줄에서 원인을 확인한다. 원인만 보고하고, 측정 조건을 완화해 표본을 만들지 않는다.

## 04시 보고 연결

`research/daily_report_generator.py`는 이 액션의 `state/shadow_entry_gap_status.json`을 읽어 보고서 맨 앞 3줄 중 1번 줄(**첫 전진 표본이 실제로 쌓였는지**: 후보·모의 진입/취소·성숙/200·블록/10·판정·첫 평가 예정)을 만든다. 그 파일이 없을 때만 `research/shadow/shadow_entry_gap_status.json`(첫 회차 기록)으로 물러난다. 상세 수치(취소군 반사실 손익·팔별 성적)는 보고서 본문이 아니라 이 상태 파일과 `runs.jsonl`에서 읽는다.

89차부터는 보고서 **상단 `📌 Shadow 후보` 블록**이 이 상태 파일의 `candidates` 를 읽어 D·E 의 등록 이후 성숙 표본·차단 사유·E−D 델타를 먼저 적고, 같은 블록에서 저장소의 종목별 상승폭 추정 오차와 추천 자격(`recommendable`) 통과 수를 함께 낸다.
