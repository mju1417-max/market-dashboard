---
title: "🔬 84차 트랙B — 3시장 추천 연결·게이트, 종목명 표기, UP Shadow 404 수리, KR 재탐색 복구"
kind: report
---

# 🔬 제84차 트랙B 보고서 — 추천 파이프라인 실입력 연결 · 종목명 표기 · UP Shadow 404 수리 · KR rc=-9 복구

- 작성: 2026-11-24 14:31~15:20 KST / 실측 스냅샷 14:37~15:12 KST
- 지시: `research/directives/gpt_84th_directive_20261124.md` §3(추천 파이프라인·UP Shadow)·§5-1(KR 재탐색)
- 추가 지시: 정욱님 `#16374` — "텔레그램 올 때 종목명이 나왔으면 좋겠다"
- 작업 폴더: `research/.p84_track_b/` (스크립트·원장·격리 재현 사본)
- 산출물: 이 보고서 · `research/evaluation_summaries/gpt_84th_track_b_20261124.json` · `research/test_results/verify_p84_track_b_20261124.json`
- 경계: 실거래·자동주문·D70c·동결 모델 변경 **0**, 운영 텔레그램 발송 **0**(모의 응답·미발송 생성만), 예약 액션은 자기 `state/` 밖 쓰기 없음

---

## 0. 결론 7줄

| # | 항목 | 결론 | 단계 |
|---|---|---|---|
| 1 | 3시장 추천 파이프라인 연결 | **연결 완료.** UP_GEN3·KR_S16·KR_VCP·US_GEN16·US_WAVE 5개 전략을 실제 전진 원장에 붙여 **시장·전략별 25개 회차 행·추천 129건** 기록(등급·근거·유효시간·12항목+확장 30필드). 회차 상태는 `SIGNALS 5 / NO_SIGNAL 20`, `DATA_GAP` 은 시험으로 확인. **발송 비활성(off)** 유지. | `EXECUTED` |
| 2 | 등급 vs 발송 자격 | **분리 확인.** UP 41건이 등급상 `매수 검토 가능`(전진 548건·CI 하한 +)이지만 **발송 자격 0건** — 승인 버전·시장 개방·기준선 개선·낙폭 4개 조건에서 전부 차단. "표본 100+CI 양수만으로 발송 금지"가 실제 데이터에서 지켜졌다. | `VERIFIED` |
| 3 | 발송 게이트 | **11개 조건 전부 연결.** 승인 버전 정확 일치·시장 개방·독립 전진 표본·비용차감 CI·기준선 대비 개선(부트스트랩 CI)·비용 스트레스(+10bp)·지연 스트레스(+5분)·낙폭·가격·신선도·유효시간. 하나라도 실패면 발송 없음. | `VERIFIED` |
| 4 | 종목명 표기(`#16374`) | **반영 완료.** `종목명 (종목코드)` 형식으로 추천/변경/철회·체결·청산·보유·대기·급등 TOP·미국 급등 상세·04시 보고 표까지 보완. 회귀 **14/14**(reporter)·**23/23**(rec_pipeline·rec_market_link). 04시 미리보기에서 **코드만 나온 종목 0건**. | `VERIFIED` |
| 5 | UP Shadow HTTP 404 | **수리.** 운영 채널로 38건 재시도하던 경로를 **내부 기록 전용**으로 바꿔 네트워크 호출 **0** 확인(격리 tick, urlopen 차단). 공용 경로 점검은 `probe --chat <테스트>`만, 운영 chat_id 거부. | `VERIFIED` |
| 6 | UP 등록 전/후 집계 | **분리.** `orders.pre_reg` 도입 — 09:02:01 확정분 6건(합 −0.6508%)은 **등록 전 진입분**, 등록 후 신규 확정 **0건**. | `VERIFIED` |
| 7 | KR 재탐색 `rc=-9` | **원인 확인·복구.** OOM 아님(최대 297.7MB). `lab` 자식 44초 상한을 `strategy_lab.py` 의 **예산 없는 2차 격자 생성**이 넘겨 SIGKILL. 재개 포인터 미적용으로 진척도 없었다. 수리 후 격리 사본에서 **9회차 전부 rc=0**으로 lab→report→surge PUBLISHED 완주, 예약은 `paused` 없이 quiet 통과. | `FIXED` |

**사용자 관점**: ⑴ 이제 세 시장의 새 신호가 자동으로 추천 원장에 등급·근거·유효시간과 함께 쌓이고, ⑵ 그중 **돈이 되는 조건을 통과한 시장만** 알림이 열리는 구조가 실제 데이터로 검증됐으며(현재 통과 0 — UP은 낙폭·기준선, KR·US는 표본 부족), ⑶ 텔레그램에는 이제 코드가 아니라 **"바이프로스트 (KRW-BFC)"** 처럼 이름이 함께 나오고, ⑷ 새벽마다 404를 38번 두드리던 Shadow와 5분마다 알림을 반복시키던 KR 재탐색이 조용해졌습니다.

---

## 1. 경계·환경·재현

| 항목 | 값 |
|---|---|
| 격리 | `research/.p84_track_b/` — `rec_live.db`, `up_shadow_test/`(액션 사본), `kr_rerun_test{,2}/`(상태 사본), `selftest/` |
| 운영 접근 | 원장·1분봉 DB 모두 `mode=ro`/파일 읽기. 예약 액션은 `state/` 안에서만 기록 |
| 발송 | `rec_market_link --send-mode off`(기본). 시험은 `MockSender`/`TG_MOCK_DIR` 모의 응답. 운영 원장 `telegram_delivery.jsonl` **바이트·mtime 무변경** 검사 통과 |
| 자원 | 2 vCPU / 2GB. 실측 최대 RSS: KR lab 297.7MB, UP Shadow tick 21초 내외 |
| 재현 | 아래 §7 명령 순서(전부 300초 이내) |

---

## 2. 3시장 추천 파이프라인 — 실입력 연결

### 2-1. 구조

```
전진 원장(읽기 전용)  →  rec_market_link.eval_strategy  →  rec_pipeline.Pipeline.record(12+30 필드)
   UP  forward_trades_gen3.json  (UP_GEN3/V3.1)
   KR  forward_trades_kr_s16.json (KR_S16/V1) · kr_vcp.json (KR_VCP/V1)
   US  forward_trades_gen16.json (US_GEN16/V16) · wave.json (US_WAVE/V1)
        ↓
   cycle_market(회차·상태) → recommendation/rec_item(등급·근거·유효시간) → gate_eval(11조건)
        ↓ (게이트 전부 통과할 때만)
   outbox(QUEUED) → send_queued → message_id → fill_link/outcome(이후 성과)
```
- 코드: `research/rec_market_link.py` (신규). `rec_pipeline.py` 의 `record/enqueue/send_queued/recover_on_restart/GuardedSender` 와 `rec_ledger.classify_tier` 를 그대로 재사용한다(등급은 오직 그 함수만 만든다).
- 커서: `link_cursor(market,strategy)` — 마지막으로 평가한 decision epoch. 최초 회차는 최근 창(장중 2h·일봉 36h)만 본다(과거 전량 소급 금지).

### 2-2. 회차 결과(실측, 14:39~15:12)

| 시장/전략 | 회차 상태 | 내용 |
|---|---|---|
| UP/UP_GEN3 | `SIGNALS` 4 · `NO_SIGNAL` 1 | 신호 1~40건씩 평가 → 추천 **101건** 기록, 발송자격 0 |
| KR/KR_S16 | `SIGNALS` 1 · `NO_SIGNAL` 4 | 11-23 장 마감 후 대기 후보 **28건** 평가(등급 `실험 후보`), 발송자격 0 |
| KR/KR_VCP | `NO_SIGNAL` 5 | 원장 신선·신규 0(누적 2건, closed 0) |
| US/US_GEN16 | `NO_SIGNAL` 5 | 원장 신선(수십 초)·신규 0(누적 34건 closed) |
| US/US_WAVE | `NO_SIGNAL` 5 | 원장 신선·신규 0(누적 2건 closed) |

- 상태 구분 문구: `DATA_GAP` = "수신·평가 불가 — ledger_missing / 원장 정체 N초", `NO_SIGNAL` = "평가했으나 유효 추천 없음 — 원장 신선(N초)·신규 신호 0 · 누적 M건". 둘 다 회귀시험에 포함(PASS).
- 추천 유래: `backfill_recent 128`(6시간 재생분 — 판단 시점이 신호 후 300초 초과) + **`prospective_shadow 1`**.
  - 실시간 신규 예: **바이프로스트 (KRW-BFC)**, `rec_id 5b0f8be51939e3efaad5`, 신호 14:56:00 → 기록 15:00:15(**255초**), 등급 `매수 검토 가능`.
- 등급 분포: UP `매수 검토 가능` 41 · `전진검증 중` 60, KR `실험 후보` 28. **등급은 증거 수준, 발송 자격은 게이트** — 41건이 자격 0인 이유는 §2-4.
- 이후 성과 연결: `fill_link` **99건(BAR_MOCK)** + `MISSING 30건`(KR 대기 후보 — 아직 진입가 없음), `outcome` **65건**(평균 실현 −0.666%, 승 26). 추천 ID ↔ 원장 거래 ID ↔ 확정이 한 행에서 대조된다.

### 2-3. 12항목 + 확장 30필드

- 필수 12(rec_ledger 고정): 종목·시장·전략버전·신호봉시각·판단시각·진입기준가·상승확률·왕복비용·목표·손절·유효시간·등급.
- 확장 30(ITEMS_V2): 종목명·관측가·매수 검토가 밴드·예상상승/최대상승·p2/p3/p5·도달시간·하락위험·무효화조건·매도목표·비용차감기대·과거/전진 적중률·표본·CI·오차·근거·측정상태.
- 값이 없는 항목은 **0으로 채우지 않고 `미측정`**으로 남긴다(확률 보정 모델이 없어 p2/p3/p5는 전부 `미측정`).

### 2-4. 발송 게이트 — 11개 조건 전부 연결

`research/.p84_track_b/rec_send_gate.json`(전 시장 `enabled:false`), `rec_approved_versions.json`(`approved: []`).

| 조건 | 판정 근거 | 129건 중 실패 |
|---|---|---:|
| `version_approved` | 정확한 버전 문자열이 승인 목록에 있어야 | **129** |
| `market_enabled` | 시장별 개방 스위치 | **129** |
| `independent_forward_n` | 독립 전진 표본 ≥100 | 28(KR — closed 0) |
| `cost_adjusted_ci_low` | 비용 차감 순손익 95% CI **하한 > 0** | 88 |
| `baseline_improvement` | 기준선 대비 개선 Δ의 부트스트랩 CI 하한 > 0 | **129**(기준선 원장 분리 전 — 미측정) |
| `cost_stress` | 왕복비용 +10bp 후에도 평균 > 0 | 28 |
| `latency_stress` | +5분 지연(−0.15%p) 후에도 평균 > 0 | 28 |
| `drawdown_ok` | 거래순 합계 자본곡선 MDD ≥ −25% | 101(UP MDD −84.72%) |
| `price_valid` | 관측가 > 0 | 0 |
| `freshness_ok` | 신호 후 경과 ≤ 유효시간 | 128 |
| `valid_window` | 지금 ≤ 신호+유효시간 | 126 |

- **발송 자격 0건 / outbox 0건.** "표본 100 + CI 양수"만 통과한 41건(UP)은 위 표의 버전·개방·기준선·낙폭에서 막혔다 — 지시 3항의 "표본 100건과 CI 하한 양수만으로 발송 권한을 부여하지 않는다"가 실제 신호에서 지켜졌다.
- 시장별로 조건이 검증되면 `markets.<시장>.enabled=true` + `approved` 에 정확 버전을 넣어 그 시장만 연다(코드 변경 불필요).

### 2-5. 통합 시험 (`--selftest`, **23/23 PASS**)

미승인 버전 차단 · 정확 버전 불일치 차단 · 표본 99건 차단 · CI 하한 음수 차단 · 비용 스트레스 붕괴 차단 · 기준선 CI 0 포함 차단 · 낙폭 초과 차단 · 유효시간 경과 차단 · 만료 신호 미발송(EXPIRED_NO_FILL) · 중복 신호 멱등 · 재시작 복구(REQUESTED→UNCERTAIN_ACK, 재발송 0) · 서버 응답 유실(UNCERTAIN_ACK, 호출 1회) · 운영 채널 오발송 차단(GuardedSender blocked=1) · DATA_GAP/NO_SIGNAL 구분 · 메시지/원장 종목명 표기 · 운영 발송 원장 무변경.

---

## 3. 종목명 표기 (`#16374`)

### 3-1. 리졸버

`research/symbol_names.py` (신규)

| 시장 | 출처 | 비고 |
|---|---|---|
| UP | `api.upbit.com/v1/market/all` → `korean_name` | 1회 조회·캐시, 실패 시 캐시/코드 |
| KR | `kr_1m.db fetch_log.name` (`mode=ro`) | 원장 코드가 `323410` 이면 `.KS/.KQ` 자동 시도 |
| US | Yahoo `quoteType` → `longName/shortName` | 심볼당 1회·캐시, 메시지에 나온 종목만 |

표기 규칙: `종목명 (종목코드)`. 이름을 모르면 **코드만**(`None (코드)` 금지), 종목이 없으면 `-`.

### 3-2. 보완한 발송 지점

| 파일 | 지점 | 이전 → 이후 |
|---|---|---|
| `rec_pipeline.py` | `build_recommendation_message` · `build_change_message` (신규·변경·철회) | 새 함수(이름+코드 보장) |
| `telegram_reporter.py` | `event_lines`(진입·청산) | `KRW-BTC` → `비트코인 (KRW-BTC)` |
| `telegram_reporter.py` | `track_holdings`(보유) · 아침 대기 목록 | 이름만/코드만 → 이름+코드 |
| `telegram_reporter.py` | `build_market_report`(US 급등 상세) · `surge_today`(오늘 급등 TOP) | 코드 → 이름+코드 |
| `telegram_reporter.py` | `build_audit_blocks` 최근 청산 | 코드 → 이름+코드 |
| `daily_report_generator.py` (04시) | 급등 표본 문구 · 추적 문구 · **청산시각 재구성 표 종목 열** | `KRW-BIRB` → `문버드 (KRW-BIRB)` |

### 3-3. 검증

- `research/.p84_track_b/test_reporter_names.py` — 실제 운영 장부로 본문 생성 후 검사 **14/14 PASS** (UP·KR·US 체결/청산 줄, 보유·대기, 급등 TOP, 미국 급등 상세, 모의 발송, 운영 원장 무변경).
- `rec_pipeline.py --selftest` **23/23**, `rec_market_link.py --selftest` **23/23**(메시지·철회·원장 종목명 포함).
- 04시 보고 미리보기(`daily_report_generator.py --out-md`, **미발송**) — 코드만 나온 종목 **0건**. 실행 결과 예: `최대 문버드 (KRW-BIRB) +21.57%`, `Kymera Therapeutics, Inc. (KYMR)`.

---

## 4. UP 시간대 Shadow — HTTP 404 수리 (3-4항)

### 4-1. 원인

`runner/time_gate_shadow.py tick` 이 새 체결·청산·차단(모의) 이벤트 회차마다 운영 텔레그램으로 **3회 재시도**하고, 그 위에 이전 회차 미발송 큐를 **회차당 3건** 더 재시도했다. 2026-11-24 07:53~12:59 사이 `notify` 38행 전부 `HTTP 404` — 같은 요청을 회차마다 반복 호출했고 한 건도 도달하지 않았다.

### 4-2. 수리

1. `tick` 에서 **네트워크 발송 경로를 제거**. 이벤트는 `notify(kind='tick_internal', channel='internal', api_ok=NULL)` 내부 기록으로만 남는다(본문·머리표 `[전진검증 중 · 비거래]` 유지).
2. 재시도 대상은 `kind='probe_test'` 만. 84차 이전 404 38행은 **역사 기록으로 보존**하고 재발송하지 않는다.
3. 공용 발송 경로 점검은 `probe --state ... --chat <테스트 chat_id>` 로 분리 — **운영 chat_id 거부**, 같은 실패 3회면 회로 `open`(`notify_circuit`).
4. `orders.pre_reg` 컬럼 추가(기존 원장은 컬럼 추가만, 데이터 삭제·재생성 없음).

### 4-3. 검증

| 항목 | 결과 |
|---|---|
| 격리 사본 tick(urlopen 차단) | `tick-1795500759` 신규 2건 평가 회차에서 **네트워크 호출 0**, `sent=None`. 이벤트 회차(신규 3건·차단)에서는 `notify(kind=tick_internal)` 1행만 생성(앞선 수동 시험 `tick-1795498932`) — 사본 원장에 `tick_internal` 2행, 신규 404 0행 |
| 라이브 `scheduled-action check` | **quiet**(exit 1) — `ticks=… signals=192 open=0 closed=6 blocked=146 queued=0 internal=0 closed_pre=6 closed_post=0` |
| 등록 전/후 | `registered_at 2026-11-24 07:58:08` 기준: 등록 전 진입 CLOSED **6건(−0.6508%)**, 등록 후 CLOSED **0건** → **09:02:01 확정 KRW-AXIS A/B −1.0385% 는 등록 전 진입분**으로 분류 |
| 상태 출력 | `registration`·`entry_split`·`settlement_split`·`notify_by_kind`·`notify_circuit` 신설 |

---

## 5. KR 자동 재탐색 `rc=-9` — 진단·복구 (5-1항)

### 5-1. 원인 (증거 기반)

- `rc=-9` 는 외부 kill 이 아니라 `research/kr_daily_step.py` 의 **자체 처리값**이다: `subprocess.run(..., timeout=min(budget,52))` → `TimeoutExpired` → `rc=-9`. 회차 예산 44초.
- 11-23 실패 3회: 소요 **44.2·44.1·44.4초**(`research/.p84_track_b/kr_rerun_test/progress_before.json` 에 원본 보존), `state/step_err.log` **0바이트**(OOM·트레이스백 없음), 로그는 `grid 1600/3206` 중간에서 끊김.
- 격리 재현(수리 전): `rc=-9, 44.1s` — 로그가
  `grid 부분 2230/3209 (예산 종료) 22s` → `격자 생성 중(0/3209)` → `grid 재개 2230/3209` → `grid 0/3209 21s` 순서로 찍혔다.
  → ① `run_chunks` 가 22초만 격자를 만들고 돌아온 뒤 **`finalize_market` 이 예산 없는 `build_grid` 를 다시 시작**해 44초를 넘겼고(그래서 SIGKILL), ② 재개 지점 `start_si` 는 **읽기만 하고 루프에서 건너뛰지 않아** 매 회차 0번 종목부터 다시 만들었다(진척 0).
- 메모리는 원인이 아니었다: 격리 재현 최대 **297.7MB**(2GB의 15%).

### 5-2. 수리

| 파일 | 변경 |
|---|---|
| `research/strategy_lab.py` | `build_grid`: `if si < start_si: continue` — 재개 실제 적용 / 완료 시 `flush()` |
| `research/strategy_lab.py` | `finalize_market`: 격자 진행 파일이 있고 meta 가 없으면 **build_grid 호출 없이** `grid_partial` 반환 + CLI 에서도 건너뜀 |
| `research/strategy_lab.py` | `run_chunks`: 세션 1개 소요를 시장별 실측(KR 14초, US 40초, UP 20초)으로 계획하고, 측정 후에는 여유 8초 → 44초 상한 회피 |
| `research/kr_daily_step.py` | 같은 단계 3회 연속 실패 시 **하루 한 번만 경보**하고 `status=not_finished` 로 그날 재시도 중단(5분마다 알림 반복 금지) |

### 5-3. 격리 사본 완주 (동일 입력)

`research/.p84_track_b/kr_rerun_test3/` (11-23 상태 사본: 격자 캐시 223MB·부분 진행 2000/3206·lab_chunks). 수리 전 같은 입력으로 재현한 `kr_rerun_test/` 는 1회차부터 `rc=-9, 44.1s` 였다.

| 회차 | rc | 소요 | step | 결과 |
|---:|---:|---:|---|---|
| 1 | 0 | 29.3s | lab | 격자 재개 → 부분/완료 판정 |
| 2 | 0 | 15.1s | lab | 세션 청크 진행 |
| 3 | 0 | 14.8s | lab | 세션 청크 진행 |
| 4 | 0 | 16.7s | lab | 세션 청크 진행 |
| 5 | 0 | 18.3s | lab | **step_ok** (5/5 완결) |
| 6 | 0 | 0.3s | report | 요약 md 생성 → step_ok |
| 7 | 0 | 32.0s | surge | 단계 상태기계 |
| 8 | 0 | 30.0s | surge | 단계 상태기계 |
| 9 | 0 | 26.6s | surge | **step_ok = PUBLISHED** (`completed_count 3,110/3,110`) |

→ 9회차 전부 **rc=0**, `progress.json` 의 `done=true`, lab·report·surge 세 단계 `ok`. 최대 RSS 297.7MB(2GB의 15%). 산출물 `state/evolved_rules_kr.json`(612KB)·`state/daily/kr_latest.md` 가 격리 사본 안에서만 갱신됐다(운영 정본 무변경).

### 5-4. 예약 복구

- `action.md` frontmatter 에서 `paused: true` 제거(재개). 같은 파일에 원인·수리·검증을 기록.
- `scheduled-action check scheduled-actions/🇰🇷-한국장-일간-재탐색` → **quiet**(exit 1). 현재 15:0x 는 창(16:05~19:30) 밖이라 `outside_window` 로 조용히 종료.
- 16:05 첫 실행부터 격리 사본과 같은 경로(격자 재개 → 세션 청크 → 요약 → 폭등공식)로 돈다.

---

## 6. 미확인·한계 (숨기지 않음)

1. **실발송 0건** — 승인 목록·시장 개방이 비어 있고, 어떤 시장도 11조건을 통과하지 못했다. "조건이 검증되면 그 시장부터 연다"는 구조만 준비됐고 실제 개방은 아직 없다.
2. **UP 기준선 개선이 구조적으로 측정 불가** — UP의 기준선이 GEN3 자신이라 같은 원장으로 비교가 안 된다. 별도 기준선 원장(예: GEN3 이전 규칙 재생)을 만들어야 `baseline_improvement` 가 채워진다.
3. **KR·US 표본 부족** — KR_S16 closed 0(대기 28·보유 3), KR_VCP closed 0, US_GEN16 closed 34, US_WAVE closed 2. 전진 표본 100 미달은 실제 데이터 상태다.
4. **`backfill_recent` 128건** — 6시간 재생으로 만든 추천이다. 판단 시점이 신호 후 300초를 넘겨 `prospective` 로 세지 않았다(성과 근거로 쓰면 안 됨). 실시간 신규는 현재 1건(바이프로스트, 255초).
5. **UP 등급 `매수 검토 가능` 41건** — 등급 규칙(전진 548건·CI 하한 +)의 결과일 뿐 발송 자격이 아니다. 낙폭(−84.72%)·기준선·버전 승인이 막고 있다. 등급 문구가 사용자에게 오해를 줄 수 있으니 알림에는 **등급과 자격을 함께** 적는다.
6. **04시 보고 표기** — `daily_report_generator.py` 로 미리보기만 생성해 확인했다. 실제 04시 예약 발송은 이번 트랙에서 돌리지 않았다(발송은 6항 소관).
7. **UP Shadow `probe` 실제 전송 미검증** — 테스트 채널 chat_id 가 없어 호출하지 않았다. 운영 chat_id 거부·회로 open 로직만 시험했다.
8. **KR 재탐색 격리 완주는 11-23 입력**이다. 11-24 데이터로는 16:05 실제 회차가 처음 돈다(같은 코드 경로).

---

## 7. 산출물·재현

| 산출물 | 경로 |
|---|---|
| 이 보고서 | `research/reports/gpt_84th_track_b_20261124.md` |
| 백데이터 | `research/evaluation_summaries/gpt_84th_track_b_20261124.json` |
| 검증 기록 | `research/test_results/verify_p84_track_b_20261124.json` (실행 ID·코드 지문·재현 명령 포함) |
| 추천 원장 | `research/.p84_track_b/rec_live.db` |
| 게이트 설정 | `research/.p84_track_b/rec_send_gate.json` · `rec_approved_versions.json` |
| 종목명 회귀 | `research/.p84_track_b/test_reporter_names.json` |
| 04시 미리보기 | `research/.p84_track_b/report04_preview.md` |
| UP Shadow 사본 | `research/.p84_track_b/up_shadow_test/` |
| KR 재현 로그 | `research/.p84_track_b/kr_rerun_test3/rerun_log_*.json` (수리 전 원본: `kr_rerun_test/progress_before.json`) |
| 신규 코드 | `research/symbol_names.py`, `research/rec_market_link.py` |
| 수정 코드 | `research/strategy_lab.py`, `research/kr_daily_step.py`, `research/rec_pipeline.py`, `research/telegram_reporter.py`, `research/daily_report_generator.py`, `scheduled-actions/🔬-up-시간대-shadow-전진/{runner/time_gate_shadow.py,check.sh,action.md}`, `scheduled-actions/🇰🇷-한국장-일간-재탐색/action.md` |

```bash
python3 research/symbol_names.py --selftest
python3 research/rec_pipeline.py --selftest
python3 research/rec_market_link.py --selftest
python3 research/rec_market_link.py --cycle --send-mode off
python3 research/rec_market_link.py --status
python3 research/.p84_track_b/test_reporter_names.py
python3 research/daily_report_generator.py --out-md research/.p84_track_b/report04_preview.md   # 미발송
python3 research/.p84_track_b/kr_rerun_driver.py --state research/.p84_track_b/kr_rerun_test3/state --rounds 5
scheduled-action check "scheduled-actions/🔬-up-시간대-shadow-전진"
scheduled-action check "scheduled-actions/🇰🇷-한국장-일간-재탐색"
```
