---
title: "🌟 P123 v3 UP 3종 전진 Shadow"
kind: scheduled-action
schedule:
  - repeat: interval
    every: "15m"
---

# 무슨 일을 하는가

`research/p123_v3`(REPORT_P123_V3_20261203.md)에서 **동결 OOS 로 통과한 UP 규칙 3개**를 앞으로의 데이터에 그대로 고정 관찰한다. **주문·실거래·추천·승격은 없다**(`live_enabled=false`). 15분마다 `check.sh`가 Python만 돌려(**)AI 호출 0원**) 1시간봉 판단을 원장에 쌓고, 새 신호·청산이 있을 때만 회차가 열린다.

**2026-12-13 추가 — 유의·상폐 종목 신규 진입 차단**(`epoch = PICKLE-APPLY-P123V3-DELIST-GUARD-20261213-01`). P124 상장폐지 생존편향 검증 결과를 받아, 업비트 투자유의(`warning`)·거래지원 종료(상폐) 예정 종목에는 **새 진입을 열지 않는다**. 아래 「유의·상폐 진입 차단」 항목 참고. 규칙·임계값·비용·만기는 바뀌지 않았다.

## 왜 이 3개인가

P123 v3 는 만기 미관측 라벨 누출을 막고(`label_ready`), 시장 베타를 횡단면 상대강도로 제거한 뒤 UP 에서만 통과 규칙을 남겼다. UP OOS(2026-04-17~12-02, 왕복 0.506% 차감):

| 규칙 | 선택 | OOS 건당 | 95% CI | 승률 | β | 5슬롯/MDD |
|---|---|---|---|---|---|---|
| `v3-UP-01` | 필터 + 수식 상위 20% | **+3.75%** | +1.94~+5.40 | 71% | 0.86 | +43.2% / −6.9% |
| `v3-UP-06` | 같은 수식 상위 5% | **+4.20%** | +2.17~+5.99 | 75% | **0.60** | +53.3% / −6.1% |
| `v3-UP-04` | `-volreg` 상위 20% | **+2.89%** | +0.73~+4.68 | 68% | 0.91 | +35.5% / −16.1% |

같은 표본에서 v2 챔피언 UP +0.56%(CI −1.40), P119 규칙 +0.63%(CI −1.41)였고, UP 무작위 선택 기준선은 **−0.64%/건**이었다.

## 유의·상폐 진입 차단 (2026-12-13 적용)

`research/p123_v3/delist_guard.py`. **신규 진입만** 막고, 이미 열린 포지션(OPEN)·마감 기록(VALID/NO_FILL/CENSORED)·과거 원장은 손대지 않는다.

- **차단 집합** = ① 업비트 KRW 마켓 `market_event.warning == true`(투자유의) ∪ ② 「거래지원 종료 안내 (M/D HH:MM)」 공지의 종료 시각이 아직 지나지 않은 종목.
  - `market_event.caution`(PRICE_FLUCTUATIONS·TRADING_VOLUME_SOARING 등)은 **기록만** 한다. 이 플래그를 차단에 쓰면 급등 국면 종목 대부분(실측 220/924 마켓)이 걸려 전략 표본이 비므로, '유의'의 정의인 `warning` 과 상폐 예정만 막는다.
- **소스** — A) `https://api.upbit.com/v1/market/all?is_details=true`(공식 Quotation, 서버에서 접근 가능) B) `https://api-manager.upbit.com/api/v1/announcements?os=web&page=1&per_page=20&category=trade`(업비트 웹이 쓰는 공개 공지 API).
  - B 는 서버 IP 에서 Cloudflare **403** 이 잦다. 그때는 마지막 성공/시드 스케줄(`state/delist_guard.json` 의 `schedule`)을 그대로 쓰고 `source_b.ok=false`·`notices_failed` 로 남긴다. 시드는 2026-12-13 21:56 KST 브라우저 세션으로 읽은 실제 공지 5건(`state/notices_seed_20261213.json`)이다.
- **폴백** — 두 소스가 모두 실패해도 러너는 멈추지 않는다. 직전 스냅샷의 warning/스케줄을 유지하고, 스냅샷이 아예 없으면 `unknown` 으로 기록만 한다(차단 근거 없음). 스냅샷은 30분 TTL, 판단 회차(1시간)마다 갱신 시도.
- **차단이 일어나는 곳** — ㉠ 신호 생성 직전(`decide`): 선택된 종목이 차단이면 신호를 만들지 않고 `decisions_up_v3.jsonl` 의 `skipped[].why="SKIP_WARNING_DELIST"`·`guard_blocked[]` 에 남긴다. ㉡ 대기→진입 직전(`advance_positions`): 신호 뒤에 유의·상폐로 지정된 경우 상태를 `SKIP_WARNING_DELIST`(라벨 미관측)로 닫고 `guard_skips.jsonl` 에 남긴다.
- **적용 전/후 비교** — `epoch` 는 상태 JSON `guard`, 판단 기록 `guard`, 새 신호 `guard` 에 붙는다. `epoch` 가 없는 기록 = 적용 전.

## U_AB(V0·V1) 독립 Shadow — 2026-12-13 연결 (`epoch = PICKLE-APPLY-UP-UAB-SHADOW-20261213-01`)

`work_up_uab_m17`(PREREG `f35f70bf…` · UAB_M17_RESULT)에서 **M17 공통 회계로 합격**한 `U_AB`(A = rel1 원값 q20 ∧ M1_surge≥0, B = 강한 낙폭 q10, U_AB = A∪B)를 **P123 v3 원장과 완전히 분리된** 관측 트랙으로 붙였다. 주문·추천·승격 없음(`live_enabled=false`).

- **코드** — `research/p123_v3/uab_shadow.py`(새 모듈). `shadow_up_v3.py tick` 이 같은 판단봉 특징(`build_features`)을 **재사용**해 호출하므로 추가 피처 계산이 없다(회차 +0.2s). 이 블록이 예외로 죽어도 P123 v3 관측은 계속된다.
- **두 전략 · 각 독립 가상 5슬롯**(10슬롯 병기) — M17 회계(`work_m17_audit/m17lib.py` 그대로): 동시각 슬롯 재사용 금지(`free_at < e_key`)·같은 종목 1포지션·수수료 예약·stale mark 계수·reinvest.
  - `U_AB_V0` = 원본(TP +10% 지정가 · 72h 만기 · 6h 초과 CENSORED)
  - `U_AB_V1` = + R6 오버레이 D3 (**liq24 > 9.0 신규 제외** · **BTC 24h≤−3% & 1h≤−0.5% 진입 차단** · **48h 무진전(<+2%) 청산**). 게이트는 **신호 채택 시점 정보**로만 판정하며, 게이트에 걸린 신호도 72h 중복 계열은 그대로 점유한다(연구와 동일).
- **패리티**(`state/uab_shadow_parity.json`) — ①정의: 연구 팩에 내 선택기를 돌려 A·B·U_AB 마스크 비트 동일 + 신호 **133/133 일치** ②회계: 연구 133신호 재생 ALL 5슬롯 **+109.03%/−12.20%/84건**, V1 **+88.21%/−11.24%/64건** = 공표치 일치 ③피처: 캐시 창 vs `F_UP.npy` 사용 열 150행 **최대 상대오차 2.27e−05**.
- **의도된 편차 1개(기록)** — 연구 `elig` = `ready`(72h 라벨 관측) ∧ `fill`(진입봉 갭·고정·거래량) ∧ `base`. 앞의 둘은 **판단 시점에 알 수 없는 미래정보**라 라이브는 `base ∧ 신호봉 몸통<25%` 로만 고른다. 그래서 라이브 선택집합은 연구와 다를 수 있고, 최근 10일의 라이브-only 8건은 **8/8 모두 `ready=False`** 로 설명된다.
- **유의·상폐 가드 연동** — 신호 생성 직전 `DG.check` → 차단이면 신호를 만들지 않고 `skipped`·`uab_shadow_guard_skips.jsonl` 에 epoch 와 함께 남긴다. 대기→진입 직전 재확인 → `SKIP_WARNING_DELIST`(기존 OPEN·마감 불변). `delist_guard.py` 는 수정 0.
- **상태** — `state/shadow_up_v3_status.json` 의 **독립 키 `uab_shadow`** 에 두 전략의 counts·forward·portfolio(5/10슬롯)·open_positions·guard·deviations 가 들어간다. P123 v3 키·원장은 그대로다.

## 규칙(고정 — 이 액션에서 바꾸지 않는다)

`research/p123_v3/eval_UP.json`·`libv3.py` 와 같은 식·같은 임계값이다. 러너는 기동 시 이 파일과 **동결 대조**(`--selftest`)를 통과해야 한다.

- 공통 필터 `rel1` : **`hh120 ≤ −18.476%` 그리고 `squeeze ≥ 1.966749`**
  (`hh120` = 현재가/직전 120봉 고가−1, `squeeze` = 24봉 레인지 ÷ 그 120봉 평균 레인지. 투매 후 변동성 확장 국면.)
- `v3-UP-01` q20 · `v3-UP-06` q5 : `score = −((|d_rs5| + 1.367) + ssq(d_gap / d_hh60))`
  (`ssq(x)=sign(x)·√|x|`, 나눗셈은 부호보존 안전나눗셈 `sign(b)·a/(|b|+1e-3)`. 상대 5일수익 중립 + 고점 아래 위쪽 갭.)
- `v3-UP-04` q20 : `score = −volreg` (변동성 수축 우선).
- **선택** = 같은 봉 시각의 필터 통과 종목 중 점수 백분위 `r/(N−1) ≥ 1−q/100` (N<5 이면 그 시각은 건너뛴다 — 연구와 같은 규칙).
- **진입 = 신호봉 다음 1시간봉 시가**, **목표 +10% 지정가**(고가가 목표 이상이면 목표가 체결, 시가 갭 상향 이익 불인정), **만기 = 신호시각+72h 의 첫 봉 시가**, 만기 지연 6h 초과면 `CENSORED`(라벨 미관측), **왕복 비용 0.506%**.
- **체결 필터**(연구와 동일, 단 라이브에서는 사후 판정): 진입봉 시가 갭 >+5% · 진입봉 가격고정(시=고=저) · 진입봉 거래량 < 신호봉의 20% → `NO_FILL`.
- 중복 금지: **규칙별 계열**에서 같은 종목은 72시간 내 재진입 금지(연구 `episodes` 와 동일). 규칙끼리는 독립 계열이라 같은 종목이 `01`·`04`·`06` 에 동시에 잡힐 수 있다(상태 JSON 의 union 이 중복 제거 뷰).

## 시점(미래참조 금지의 근거)

- 판단봉 = **이미 끝난 마지막 1시간봉**. 그 봉의 종가까지만 특징에 들어간다(이후 봉을 붙여도 판단봉 특징이 비트 동일함을 `--selftest` 가 확인한다).
- 봉은 **업비트 공개 60분봉**을 종목별로 받아 확정 봉만 쓴다(미마감 봉 제외). 판단 회차에 캐시에 그 시각 봉이 없는 종목만 1회씩 요청한다(초당 7건 상한·5동시·34초 예산, 실측 134/135·약 25초). 하루 1회(04:00) 갱신되는 `research/.p119/bars.db` 꼬리를 캐시가 이어받는다.
- 그 시각 봉을 못 받은 종목이 남으면 **그 시각 판단을 다음 회차로 미룬다**(`decisions_up_v3.jsonl` 에 `waiting_symbols`). 받은 종목만으로 유니버스를 깨뜨려 판단하지 않는다. 연속 4회 실패한 종목은 판단을 영원히 막지 않도록 기록만 남기고 넘긴다(상태 JSON `data_health.stale_symbols`). 상장폐지(404)는 `inactive_404` 로 표시해 제외한다(현재 `KRW-BLUR`).
- 특징 계산은 연구와 **같은 코드**(`lib119.compute` → `feat2.extend` → `libv3.extra_features`, 같은 float32, 같은 66피처)다. 실데이터 대조(`parity`)에서 규칙 사용 열의 상대오차는 **2.3e-05 이하**였다.
- 판단은 15분 회차 위상 때문에 봉 마감 후 **최대 15분 늦게** 동결될 수 있다. 원장에 `decided_at`(실제 기록 시각)을 남기므로, 나중에 "판단 지연"을 분리해 채점할 수 있다.

## 실행·판정 규칙

`check.sh` → `python3 <WORKSPACE>/research/p123_v3/shadow_up_v3.py tick --state state`

- 종료 0 = **새 신호 또는 청산(VALID·NO_FILL·CENSORED)** — stdout 에 사실만 적는다(규칙·종목·점수·랭크·체결가·순수익). U_AB 독립 Shadow 의 새 신호·청산도 회차를 연다(`U_AB NEW`/`U_AB CLOSE` 줄).
- 종료 1 = 조용(변화 없음, 대부분의 회차).
- 종료 2 = 관측 실패(업비트 수집 붕괴·6시간 이상 판단 정체) — `state/runner.err` 꼬리와 함께 원인을 본다.
- 회차가 열렸을 때 사용자에게 알릴지는 메인 에이전트가 판단한다. 이 액션은 **비거래 관측**이므로 신호 1건은 "포착 사실"이고 매수 권유가 아니다.

## 원장·상태 파일

- `state/shadow_ledger_up_v3.json` — 신호·진입·청산 전체(상태 `PENDING/OPEN/VALID/NO_FILL/CENSORED`, `label_ready`, `features`, `plan`, `tracking`, `exit`).
- `state/shadow_ledger_up_v3.jsonl` — 사건 append-only(신호 발생).
- `state/delist_guard.json` — 유의·상폐 가드 스냅샷(`epoch`, `blocked`, `schedule`, 두 소스의 성공/실패·경과시간·경고).
- `state/guard_skips.jsonl` — 가드가 신호를 막은 사건(규칙·종목·사유·epoch).
- `state/notices_seed_20261213.json` — 공지 스케줄 시드(실제 공지 5건, 출처·조회 시각 포함).
- `state/decisions_up_v3.jsonl` — 회차별 판단 기록(그 시각 유니버스·필터 통과 수·선택·건너뛴 사유). "왜 신호가 없었나"는 여기서 답한다.
- `state/shadow_up_v3_status.json` — **04시 보고가 읽을 요약**: `one_line`, `counts`, `forward`(규칙별·UNION: n·평균·CI·승률·3구간·5슬롯), `maturity`(마감 20건 전/후), `gates`, `today`, `open_positions`, `data_health`, `baseline`(정직한 라이브 선택 OOS 기준선).
- `state/up1h_cache.db` — 1시간봉 캐시(종목당 1,800봉 창·약 25MB, 읽기 전용 원천의 꼬리 + 업비트 확정 봉). 지우면 다음 회차에 다시 채운다(콜드 스타트 1회 약 40초).
- `state/scaler_up_v3.npz` — 표준화 상수(med/iqr) **동결 사본**(sha16 기록). 연구 팩(`pack_UP.npz`)이 재생성돼도 이 Shadow 의 기준은 바뀌지 않는다.
- `state_source_evidence.json`(폴더 바로 아래) — 1시간봉을 1분봉 DB 리샘플이 아니라 업비트 60분봉으로 받기로 한 실측 근거.
- `state/tick.log` — 판단이 돈 회차마다 1줄(판단봉·신규·진입·청산·한 줄 요약). 조용한 회차(변화 없음)는 줄을 남기지 않고, 살아있음은 상태 JSON `data_health.last_tick_at`(15분마다 갱신)으로 확인한다.
- `state/baseline_honest_oos.json` — `--baseline` 산출(연구 수치가 아니라 **라이브 규율로 재생한** 기대치).
- `state/uab_shadow_ledger.json` — U_AB 신호·진입·청산(V0·V1 각각). `uab_shadow_decisions.jsonl`(회차별 판단·건너뛴 사유) · `uab_shadow_signals.jsonl`(신호 사건) · `uab_shadow_status.json`(U_AB 요약) · `uab_shadow_guard_skips.jsonl` · `uab_shadow_parity.json`(패리티 결과) · `uab_shadow_tick.log`.
- `research/p123_v3/uab_shadow.py --help` — `selftest`(34항목) · `parity` · `status` · `tick`.

## 경계

- 쓰기는 이 폴더 `state/` 뿐이다. 운영 DB(`upbit_1m.db` 등)·`research/`·다른 액션 폴더는 **읽기 전용**(`mode=ro`).
- 주문·자동주문·예산 집행·추천 발송·텔레그램 없음. `live_enabled=false` 유지.
- U_AB Shadow 의 쓰기도 이 폴더 `state/uab_shadow_*` 뿐이다. P123 v3 원장·포지션·`delist_guard` 동작은 건드리지 않는다.
- 규칙·임계값·비용·만기를 이 액션에서 바꾸지 않는다. 바꾸려면 새 연구(P124 이후)로 다룬다.
- 네트워크는 업비트 공개 60분봉 조회(초당 6.5건 상한) + 가드 조회 2종(시장 코드 목록·공지 목록, 판단 회차에만)뿐이다. 수집이 60% 미만으로 실패하면 그 시각 판단을 건너뛰고 `data_health.warnings` 에 남긴다.

## 판정(승격) 기준

마감(`VALID`) 표본이 규칙별 **20건**을 넘고, 독립일 10일 이상이면 `forward` 의 CI 하한·3구간·상위5일 제외로 재판정한다. 승격·폐기는 이 액션이 스스로 하지 않고 04시 보고 안건으로 올린다.

기대 기준선(라이브 규율 재생, 왕복 0.506%, OOS 2026-04-17~12-02):

| 규칙 | n | 건당 | CI | 승률 | NO_FILL |
|---|---|---|---|---|---|
| v3-UP-01 | 116 | **+2.88%** | +0.80~+4.79 | 69% | 12 |
| v3-UP-04 | 136 | **+2.58%** | +0.29~+4.48 | 67% | 17 |
| v3-UP-06 | 70 | **+2.86%** | +0.60~+4.94 | 70% | 8 |

(연구 수치 +3.75/+2.89/+4.20 은 체결필터·만기관측을 **사전에 아는** 선택이라 라이브에서 재현되지 않는다. 이 표가 정직한 기대치다.)
