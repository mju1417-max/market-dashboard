---
title: "🔬 자가발전 패턴 연구"
kind: scheduled-action
schedule:
  - repeat: interval
    every: "15m"
---

# 🔬 자가발전 패턴 연구 (P108 엔진)

**궁극 목표**: UP·KR·US에서 수익을 낼 종목을 상승 **전에** 찾아 사용자가 대응할 수 있는 매수·매도 시점에 알리고,
거래비용을 빼고도 수익이 남는 거래를 반복시켜 실제 투자 성공률을 100%에 가깝게 높인다. 이 액션은 그 목표의
**발굴 엔진**이다. 30분마다 **AI 호출 0(무과금)** 으로 새 1분봉·마이크로구조를 파고, 데이터에서 조건을 역추출해
실측 비용 차감 OOS 검증까지 돌린다.

## 2026-11-29 108차 개편 — 왜 바꿨나

개편 전에는 `scheduled-actions/🔬-자가발전-패턴-연구` 가 하루 종일 `tested=0` 이었다(11-23~11-29 실측).
원인 두 가지:
1. 엔진(`auto_researcher.py`)의 게이트가 **DEV 입력 서명**이라 DEV 창이 하루에 한 번만 넓어지는 동안
   서명이 같아 272 격자를 아예 돌리지 않았다(`eval=same_dev_signature`).
2. 하루 한 번 서명이 바뀐 회차는 적재(16초)+격자(21초)가 예산을 넘겨 `budget_stop` 으로 미뤄졌다.

개편 후 이 액션의 주인공은 **P108 엔진**(`research/p108_engine.py`)이다. 회차마다 표본을 증분 적재하고
데이터 역추출 후보를 **1~2 배치 실제로 평가**한다. 세대교체 회전(`auto_researcher` 272 격자)은 고정비용이
30초라 매 회차에 넣을 수 없어 **6회차마다 한 번** 유지보수로 돌린다(2026-12-05 4→6회 완화).

## 2026-12-01 P108 회차 예산 수리 — `p108=no-json(rc=124)` 4회 연속

증상: 11:04·11:05·11:18·11:32 네 회차가 모두 `bn=cut`, `p108=no-json(rc=124)` 였다. 셸 `timeout 18` 에
SIGKILL 되어 평가 0건으로 회차가 사라졌다.

실측 원인 세 가지(하나라도 있으면 매 회차 같은 결과):
1. **마감 기준이 어긋났다.** 엔진의 워치독·예산은 모듈 import 후 시각(T0) 기준인데 셸 `timeout` 은
   **프로세스 시작** 기준이다. import 에 4~5초를 쓰므로 엔진 마감(T0+15)이 셸 상한(18초)보다 늦었다.
   → `--shell-budget 19` 와 `/proc` 기반 `proc_age_s()` 로 **프로세스 시작 기준** 마감을 계산한다.
2. **워치독 예외가 삼켜졌다.** `_Watchdog` 가 `Exception` 이라 회차 곳곳의 `except Exception`(단계별 오류 기록)에
   잡혀 watchdog 이 한 번 불린 뒤 사라졌다. → `BaseException` 으로 바꿔 반드시 최상위까지 올라가게 했다.
3. **보강 재료가 평가보다 앞에 있었다.** 바이낸스(2.5초)+마이크로(3초)+HF(콜드 27초)+소급(9초)을 먼저 읽고
   창 적재(4~20초)를 하니 18초를 넘겼다. HF 는 **7일 창을 두 번**(HFIndex 용 24시간 + 소급용 7일) 읽었다.

수리:
- **단계 우선순위 재배치**(`run_round`): ① 마이크로(1.8초 상한) ② 표본 적재 ③ **창 적재 + 1분봉 계열 평가**
  ④ 보강(바이낸스·HF 적재와 소급, 남는 시간에만) ⑤ mx/hf 계열 ⑥ 정리·큐. 평가가 항상 먼저 확보된다.
- **HF 는 적재 뒤에 필요한 종목·구간만** 읽는다(2026-12-02 수리). 24시간/12시간 창 전 테이블 스캔은
  없앴다 — 위 「2026-12-02 P108 신규 적재 정지 수리」 참조.
- **질의 단위 기한**: `install_deadline()`(SQLite progress handler)으로 운영 1분봉 읽기·창 적재·HF 읽기를
  기한에서 **질의 자체를 중단**한다. SIGALRM 은 C 질의 중에는 늦게 실행되어 그것만으로는 부족했다.
- **출력 순서**: 집계 → 상태파일 → **JSON 출력** → 원장 쓰기. 꼬리 단계는 별도 알람(`_final_alarm`)이
  무조건 한 줄을 내고 끝난다.
- **바이낸스 피드**(`p108_binance_feed.py`): 내부 워치독(SIGALRM)으로 예산+1.2초에 JSON 을 반드시 내고,
  끝의 `count(distinct market)` 전수 스캔(3~6초)을 제거하고 `bn_meta` 캐시로 바꿨다. 셸 timeout 5초.

실측(2026-12-01 12:00): 수리 전 4연속 `no-json(rc=124)` → 수리 후 회차 `p108=st=ok tested=32~46`·
벽시계 10~15초·`no-json` 0회. 예산을 인위로 줄여 하드 마감 경로도 확인했다(`--shell-budget 6` → rc=0,
JSON 정상 출력, note=no_window_rows).

## 2026-12-02 P108 신규 적재 정지 수리 — `new=0` 18시간

증상: 12-01 23:32 이후 신규 표본 적재가 **0행**(12-02 0건). 회차는 계속 `st=ok` 로 돌고 같은 10일 창
(`b1be9e4bbf54`)만 재평가했다. 감사 #28377(P2)이 17:35 에 적발.

실측 원인:
1. 적재 마감이 `t_start + budget*0.5`(=7초) 로 **회차 시작 기준**이었다. 앞 단계가 조금만 늦어도 이미 과거다.
2. 그 앞의 15초 호가 색인이 `where ts >= ?` 로 `upbit_ob_hf.db` 를 읽는데, 이 테이블은
   `WITHOUT ROWID` + PK(market, ts) 라 **전 테이블 스캔**이다(928,382행·68MB · 캐시가 식으면 9.7~16.2초,
   진단용 `min(ts),max(ts)` 질의까지 두 번 스캔). 게다가 기한에 끊기면 **기한 없이 한 번 더** 읽었다.
3. → 적재는 진입 즉시 `budget_hit` → `bars.empty` → `new=0`.

수리(엔진 `p108_engine.py` · 피드 `p108_hf_orderbook_feed.py`):
- **적재가 회차의 첫 본작업**이다. 마감은 **적재 시작 시점부터** 상대 산정
  (`min(hard_end-EVAL_RESERVE, 시작+max(2.5, budget*0.45))`).
- 15초 호가는 **적재 뒤에**, 표본이 필요로 하는 **종목·시각만** PK 구간으로 읽어 붙인다
  (`attach_hf` → `load_hf_frame(markets=, ts_from=, ts_to=, diag=False)`). 실측 0.02~1.0초.
  같은 6시간 창 303종목이 0.16초(따뜻한 캐시), 값은 전 구간 읽기와 **비트 단위로 같다**(회귀시험 T1).
- 전 테이블 스캔 진단질의 제거, 기한 초과 시 무기한 재시도 금지(`retry_no_deadline=False`).
- 값은 메우지 않는다 — HF 스냅숏이 없는 표본은 NULL 로 남기고 다음 회차가 잇는다.

실측(12-02 18:11): `new=475`(16종목) · 적재 3.46초 · `hf_index` 0.00초 · `hf_attach` 695 NULL → 475 부착
(27종목·15,471행 읽기 0.99초) · `tested 48` · 회차 14.5초(벽시계 18.0초 < timeout 21).
18:11:45 예약 회차도 `p108=st=ok tested=46 sec=9.61` 로 정상. 표본 160,505 → 161,771.
회귀시험 `research/tests/test_p108_ingest_priority_20261202.py`(4검사) 신규, 기존 4종(P0·P111·P113·P122) PASS.

남은 한계(수리 후에도 12-02 표본이 16종목·14:48 이후뿐인 이유): **1분봉 수집기 지연**.
KRW-BTC 실측 11:30~14:45 KST 봉의 수신 지연이 1~3시간(최대 10,827초)이라, 엔진의 stale 규칙
(수신 600초 초과)이 그 구간을 **정직하게** 제외했다 — 그때는 실제로 거래할 수 없던 봉이다.
또 6시간 창에서 121봉 연속(3분 이하 결번)을 만족하는 종목은 159개 중 32개뿐(중앙 최장 연속 26봉)이다.

## 2026-12-02 P108 1.3.0 — 매 회차 지표·정체 자동 복구·계보 연결 (#28584 3·8 · #28582 9)

증상: 표본 적재량·HF 결합률·실측 비용 적용률이 **회차마다 어디에도 남지 않아**, 12-02 오전처럼 적재가
0행으로 멈춰도 하트비트의 `ing=0` 한 글자 말고는 알 수 없었다. 또 새 공식·기존 공식 개선·독립 검증 결과가
원장(`p108_engine.db`)에만 쌓여 04시 보고·감사가 매번 손으로 다시 세야 했다.

바꾼 것(새 예약 슬롯 0개, 전부 이 액션 안):

| 항목 | 구현 | 확인 |
|---|---|---|
| 회차 지표 | `build_samples` 가 새 행의 `measured/hf/no_receipt` 를 세고, `attach_hf(mark=회차 now)` 가 **이번 회차 신표본**에 붙인 수를 `new_hf` 로 되돌린다 → `state/p108_round_metrics.json`(공개·아카이브 게시) + `.jsonl`(원장) | 19:55 회차 `new=124 · hf=124(100%) · measured=124(100%)` |
| 집계 | 24시간·당일·누적(1시간 캐시, `full scan` 1회/시간) 3단 | `last24h`·`today`·`cumulative` |
| 정체 감지 | meta `zero_new_streak`·`zero_test_streak`. **적재 0행 3회** → `full_cursor` 초기화·`last_full_load=0`(다음 회차 전 구간 훑기), **시험 0건 3회** → `census3%`·`last_refresh_dv%` 삭제 | 시험 T2 |
| 경보 | 6회 연속 → `state/p108_alerts.jsonl`(같은 경보 6시간 중복 금지) + 하트비트 `stag=`. **예산에 먹혀 시험 0건**도 따로 세어(meta `zero_test_budget_streak`) 6회면 `tested_zero_budget` 경보 — 엔진 고장과 시간 배분 문제를 구분한다 | 시험 T2·T3·T6 |
| 계보 | `state/p108_lineage.json` — 승격·보류·최근 판정·**다음 방향** 4회차마다 자동 생성 | 6승격·3보류 연결 |
| 하트비트 | `p108=...[ing=124 hf%=100 cost%=100 stag=-]` | check.sh 1줄 |

실측(2026-12-02 19:55 수동 회차): `check.sh` 완주 31초 · P108 11.3초 · `tested=62(new=46,ref=16)` ·
`ing=124 hf%=100 cost%=100` · `scheduled-action check` quiet(exit 1) 정상.
회귀시험 신규 `research/tests/test_p108_round_metrics_20261202.py` **6/6 PASS**(T1 카운터 · T2 3회 복구/6회 경보 ·
T3 지표 파일·24h 집계·경보 중복 · T4 계보 · T5 `backfill_hf(mark=)` · T6 예산성 시험 0건 경보). 기존 4종(P0 적재우선·데이터정규화·P113·P122) PASS.
(이 과정에서 경보 중복 방지가 aware−naive 시각 뺄셈 `TypeError` 로 조용히 무력화된 것을 시험이 잡아 고쳤다.)

보고서·백데이터: `research/reports/p108_research_focus_20261202.md` ·
`research/evaluation_summaries/p108_research_focus_20261202.json`(표본 스냅숏 지문 포함).

## 2026-12-02 P108 계승 — 동결 5공식 비거래 Shadow (#28624 P0)

P108 유망공식 A~E 를 **spec hash 로 동결**하고, 일반 회차마다 `research/p108_shadow_arms.py` 가
표본 원장에서 그 조건에 맞는 신표본을 골라 `state/p108_shadow_arms.json`(공개) +
`state/p108_shadow_arms.db`(원장)에 기록한다. **새 예약 슬롯 없음 · `live_enabled=false`**
(실주문·추천·예산집행 경로 없음). 실패해도 P108 회차를 죽이지 않고 하트비트에 `sa=ok/f<n>` 만 남는다.

- 코호트: 동결 `2026-12-02 20:45 KST` 이전 표본은 `reference`(동결 수치 재현용), 이후는 `forward`(**최종 판정은 forward 만**).
- 제외: 승격 6건·보류 3건은 `excluded_live_candidate` 로 실전 후보에서 뺀다(사유 포함).
- 다음 세대 가설: `state/p108_feature_agenda.json`(7개 특징·국면 분리·NX1~NX4)을 남긴다.
- 회귀시험: `research/tests/test_p108_shadow_arms_20261202.py` **12/12 PASS**.
- 보고서: `research/reports/p108_lineage_selection_20261202.md` · 백데이터 `research/evaluation_summaries/p108_lineage_selection_20261202.json`.

## 회차 구성 (`check.sh`, 항상 `exit 1` quiet)

> **2026-12-05 변경(⑤ 회차 배분)**: 유지보수 주기 **4 → 6회**, 적재(rotate) 회차에서도 P108 을
> **경량 8초**(`--budget 8 / shell-budget 11 / timeout 12`, 지터 sleep·바이낸스·Shadow 팔·P123 생략)로 돌려
> 평가가 아예 없는 회차를 줄였다. 근거 실측: budget 4는 import+적재로 끝나 `tested=0`(2.9초),
> budget 8은 `tested=16`(7.9초, 지터 sleep 생략 시 9.6초 wall), 격리 콜드 측정도 budget 8에서 `tested=32`.
> rotate 예산 32초는 그대로다.
> 엔진도 같은 날 **p108/1.5.0**(증분 창 캐시 `state/p108_wcache_m1.pkl` + 평가 우선)으로 교체됐다
> — 창 적재 2.7~4.2초 → 0.83~1.49초, 증분/전량 패리티 불일치 0셀(12-05 21:35 실측).
> 되돌리기: `research/.bak_check_sh_pre_p108v15_20261205.sh`, `research/.bak_p108_engine_pre_v15_20261205.py`.

| 회차 | 무엇을 하나 | 예산 |
| --- | --- | --- |
| 일반(대부분) | `research/p108_engine.py --budget 14 / timeout 20` → **동결 5공식 Shadow**(`p108_shadow_arms.py`, budget 4 / timeout 6) → 운영 연결 한 단계(`production_connected`, budget 10 / timeout 26) → **P123 기호 회귀 증분 진화**(budget ≤12 / timeout 예산+3) | ≤ 45초 |
| 적재(이번 시장 `next_stage=rotate`) | **경량 P108**(`--budget 8 / shell-budget 11 / timeout 12`, 지터 sleep·바이낸스·Shadow 팔 생략 · 2026-12-05 ⑤) → rotate **budget 32 / timeout 42** (2026-11-30 P122) | ≤ 54초 |
| 따라잡기(백로그 또는 회전 정체) | **백로그가 가장 큰 시장**을 `--stage rotate --market` 으로 직결, **budget 36 / timeout 44** | ≤ 44초 |
| 유지보수(1/6 또는 회전 평가 대기) | 세대교체 회전 `generation_rotation.py --budget 26/34` (P108 은 쉼) | ≤ 38초 |

## 2026-12-01 P123 — 기호 회귀(GP) 자가발전 편입 (12초/회 · 3시장 순환)

P123(`research/.p123/`)은 NumPy 만으로 해석 가능한 수식을 진화시키는 엔진이다(1세대 0.45초, 12초면 ~26세대).
그 회차를 새로 만들지 않고 **일반 회차 꼬리에 붙였다**. 96회차/일 × ~25세대 ≈ 하루 2,000~5,000세대가 돈다.

### 예산 가드 (60초 초과 원천 차단)

- 예산 = `min(12, 45 − 경과 − 2)`초. 4초 미만이면 **아예 건너뛴다**(`p123=skip(el=Ns)`).
- 셸은 `timeout -k 2 (예산+3)` — 최악(경과 27초 + 15초)에도 **42초**다.
- **적재·따라잡기·유지보수 회차는 P123 을 건너뛴다**(이미 35~46초를 쓴다). 하트비트에 `p123=skip(maint|catchup|ingest)` 로 남는다.

### 회차 안에서 하는 일

1. **캐시**(`state/p123/cache/`): 개발표본 팩 `dev_MK.npz`(X·ex·med·iqr) + OOS 게이트 팩 `gate_MK.npz`
   (OOS 구간 변환 특징·가격·체결필터·거래대금). 20시간마다·잔여 8초 이상일 때만 다시 만든다.
   재생성이 잘리면 이전 캐시로 계속 간다(원자적 교체, 부분 파일 없음).
2. **승격 게이트**: 명예의 전당(최대 40개)에서 아직 안 본 후보를 회차당 최대 3개 채점.
   - 선택은 **같은 봉 시각(ts) 횡단면 상위 p%**(p=2·5 고정, 사후 선택 없음) — 같은 날 늦은 봉 정보가 새지 않는다.
   - 진입은 다음 봉 시가, 청산은 72시간 안 +10% 또는 만기 종가, **시장별 왕복비용 차감**(KR 0.25%·US 0.15%·UP 0.45%).
   - 게이트(두 p **모두** 통과해야 승격):
     G1 평균>0 · G2 일 블록 부트스트랩 **95% CI 하한>0** · G3 **상위 5일 제외 평균>0** ·
     G4 시간순 3블록 **모두**>0 · G5 **미래봉 절단 불변성** · G6 실효크기 ≥ +0.10%/거래.
   - **불변성**: ① 수식 채점·순위를 중간 시점에서 잘라 재계산해도 값이 그대로(차이 0.0, NaN 불일치 0),
     ② 종목 표본 3개의 특징을 60%에서 잘라 재계산·미래봉 교란해도 값이 그대로(`inv_MK.json`, 24시간 캐시).
   - 상관 0.97 이상 중복 수식은 시험을 낭비하지 않는다(`fp_MK.json` 지문).
   - 다중비교를 숨기지 않는다: 행마다 `trials_30d`(최근 30일 시험 수)와 Šidák 보정 하한 `ci_lo_adj` 를 함께 남긴다.
     승격 판정 자체는 브리프대로 95% 단건 게이트이며, **실거래 반영 전에는 `trials_30d` 를 보고 판단**해야 한다.
3. **진화**: 남은 예산만큼 세대 진행(개체군 300·엘리트 8·교차 0.55·돌연변이 0.40·이민 0.05, 깊이 4).
   적합도는 개발 전반(dev1) 표본의 **날짜 평균 초과수익** 상위 2% 평균에서 노드 벌점을 뺀 값.

### 3시장 순환

`state/p123/state.json` 의 `round % 3` 으로 KR→US→UP 순환(`state/p123/gp_{MK}.json` 에 개체군·세대·명예의 전당).
캐시를 새로 만들면 그 시장 세대 카운터는 0부터 다시 센다(표본이 바뀌면 적합도 비교가 성립하지 않으므로).

### 원장·경로 (P123 은 전부 `state/p123/` 아래)

| 파일 | 내용 |
| --- | --- |
| `state/p123/ledger.jsonl` | **시드 = `research/.p123/formula_ledger.jsonl` 92행을 최초 1회 복사**. 이후 후보(`stage=candidate`)·게이트 결과(`stage=gate`)를 append. 같은 id 의 마지막 행이 최신 상태다. |
| `state/p123/promoted.jsonl` | 게이트를 모두 통과한 공식(승격 원장) |
| `state/p123/gp_{KR,US,UP}.json` | 세대·개체군·적합도·명예의 전당 체크포인트 |
| `state/p123/cache/{dev,gate}_{MK}.npz` | 개발표본·OOS 게이트 팩(재생성 원자적) |
| `state/p123/inv_{MK}.json`, `fp_{MK}.json`, `trials` | 불변성 결과·중복 지문·시험 수 |
| `state/p123/last_round.json` | 직전 실행 전문(시장·예산·세대·게이트·원장 행수·초) |

하트비트 한 줄 끝에 `p123=st=ok mk=KR budget=12 cache=fresh gens=68/97 gate=3/prom0 inv=PASS best=+0.0084 sec=11.1 led=115+5` 가 붙는다.
그 뒤에 `p119=lag=UP1.9h/KR1.9h/US5.4h` 가 붙는다 — 피처 신선도(읽기 전용·AI 0). 30시간 넘으면 `p119=STALE(...)` 로 표시된다.
상태 확인: `python3 research/p123_selfevolve.py --state "<이 폴더>/state/p123" --status`.

### 2026-12-01 P119 1시간봉 피처 자동 최신화 (P123 OOS 정지 방지)

증상: `research/.p119/feat_{KR,US,UP}.npz` 와 `bars.db` 가 **2026-11-29 19:58 에서 멈춰** P123 OOS 구간이 11-27 05:00(2~4일 전)에 묶여 있었다.
이 액션의 회차는 샌드박스라 `research/` 가 **읽기전용**(하트비트 `research=ro`)이므로 피처를 직접 고칠 수 없다. 시간도 부족하다(UP 수집만 실측 63초).

수리(두 갈래)

1. **갱신은 04시 종합 보고 회차에서 하루 1회** — `scheduled-actions/🌅-매일-04시-종합-성과-리뷰-보고서/action.md` 6절 1단계 **첫 줄**이
   `python3 research/.p119/daily_update.py --quiet` 를 돌린다(추가 AI 호출 0). 그 스크립트가
   `research/.p119/update_1h.py` 로 빠진 1시간봉만 수집(UP=업비트 60분봉, KR/US=yfinance, 지수 REF, **미마감 봉 제외**) →
   DB 최신 봉이 npz 보다 앞선 시장만 `build.py` 로 재생성한다(원자적 교체). 상태는 `research/.p119/update_status.json`·`update_log.jsonl`.
2. **캐시는 이 액션이 스스로 따라간다** — `p123_selfevolve.py` 는 `feat_*.npz` 의 `mtime` 변화를 감지해
   `state/p123/cache/{dev,gate}_{mk}.npz` 를 다시 만든다(실측 3.4~5.8초/시장 — 12초 예산 안). 별도 연결이 필요 없다.
   단 **캐시를 새로 만들면 그 시장 세대 카운터가 0부터 다시 센다**(표본이 바뀌면 적합도 비교가 성립하지 않으므로).

정렬 가드(같은 날 추가): 체결필터용 거래량은 `bars.db` 에서 따로 읽으므로, DB 에 새 봉이 먼저 들어가고 npz 가 아직 예전인 수십 초 창에는
두 길이가 어긋난다. `lib123.prep` 이 길이 불일치를 발견하면 **이번 캐시를 만들지 않고 멈춘다**(`cache=build-error` → 다음 회차 재시도).
조용히 밀린 판정을 만들지 않기 위한 가드다. 회귀시험 `python3 research/tests/test_p123_selfevolve.py`·`test_p123_gp.py` 모두 PASS(2026-12-01 실측).

검증(2026-12-01 10:43~10:55 실측): 재생성 후 `last_ts` = UP/KR **12-01 09:00 KST**, US **11-30 20:30 UTC(미장 마지막 봉)**.
일반 회차 하트비트 `p123=st=ok ... cache=built(b3.8s) gate=3/prom0 inv=PASS` (ELAPSED 31~33초), `scheduled-action check` quiet(exit 1).
US Shadow 의 `feat_US.npz` 대조 selftest 도 `feat_max_abs_diff=0.0` 로 통과.


### 2026-11-30 P122 — KR 연구 70시간 정지 수리 (D2)

증상: `research_panel` KR 마지막 봉 **11-27 14:19**, 적재 커서가 11-27 15:04 에서 3일간 고정,
오늘 KR 가설 평가 **0회**. 원인은 세 가지였고 모두 실측으로 확인했다.

1. 일반 회차의 rotate 예산이 총 **12초**(엔진 예산 ≈5.6초)라 3분 청크(1.5~2.5초)를 몇 개 넣고 끝났다.
2. 백로그 판정(`--backlog`)이 **UP 1분봉 DB 의 `max(ts_utc)` 전수 스캔(콜드 21.5초)** 에 걸려 6초 timeout 으로
   죽었다 → `catchup_needed=0` 으로 읽혀 **따라잡기 회차가 한 번도 열리지 않았다**(10:50 만 예외).
3. 주말 68시간 공백을 3분 청크로 기어가면 1,300청크·40분이 들었다 — 데이터는 없는데 비용만 나간다.

수리(실측 근거)

- `check.sh`: 이번 회차가 실제 `rotate` 차례면(`--backlog` 의 `next_stage`) P108 을 쉬고 rotate 에 32초.
  따라잡기 회차는 커서 시장이 아니라 **백로그가 가장 큰 시장**을 직결로 rotate(36초). 연속 partial 상한 3.
- `production_connected._panel_backlog`: 따라잡기 판정에 쓰이지 않는 UP 은 재지 않는다(`not_measured`).
  판정 시간 0.95초 → **0.28초**(콜드에서도 timeout 없음).
- `auto_researcher.ingest`: `candles_1m(ts_utc)` 인덱스가 있는 시장은 `min(ts_utc)` 한 번으로 **봉이 없는
  구간을 커서만 전진**시키고 건너뛴다(`gaps_skipped` 로 기록). 인덱스가 없는 시장(UP)은 기존 경로 그대로.
- 운영 DB **`kr_1m.db`·`us_1m.db` 에 `ix_candles_1m_ts` 생성**(각 1.77초·+35MB). `MAX(ts_utc)` 2.86초 → 0.03초,
  적재 청크의 구간 조회도 인덱스를 탄다.
- **적재 청크 240초 → 600초**(`AR_INGEST_CHUNK_SEC=600`). 청크 비용은 데이터 양이 아니라 청크마다 반복되는
  구간 조회(전 종목 2시간 창, 약 20만행)가 지배해서, 같은 30분 구간이 **18.1초 → 3.7초**(4.9배)로 줄었다.
  커서 단위가 10분으로 굵어지지만 "회차마다 최소 1청크 전진"은 그대로다.

실측 결과(2026-11-30 13:21~13:35): 커서 11-27 15:04 → **11-30 12:24**, 패널 176,521 → **184,773행**,
백로그 250,260초 → **0**. KR rotate 에서 **tested=272**(오늘 데이터로 272격자 평가). 이후 13:35 정규 회차에서
KR 백로그 300초(정상 범위)로 돌아와 적재 회차 분기 없이 P108 이 다시 돈다.

> 2026-11-29 수리(🔧 KR·US 연구 Shadow 정지): 108차 개편이 운영 연결에 준 예산이 6초 + `timeout 8` 이라
> `production_connected` 가 **한 번도 완주하지 못했다**(rotate 가 SIGKILL → stdout 없음). 그 결과 KR·US
> `.prod_last.json` 이 비고, `next_stage=rotate` 가 `ingest_partial` 로 고정되어 shadow_scan 이 4일간
> 0회였다. 위 예산 조정과 `ROTATE_STREAK_MAX`(연속 partial 상한)로 회복했다.

## 2026-11-29 P113 — 청산 틀 교체 (`p108/1.2.0`)

P112 심층 분석에서 `p108` 신호가 **청산 틀 때문에** 적자 처리되고 있었다: `TP5/SL3/60분` 고정 틀에서
+5% 전에 −3% 를 먼저 맞는 비율이 67~70% 라, AUC 0.800 짜리 신호도 전부 마이너스로 남았다.
그래서 청산 규격을 **`TP4/120분` · `TP5/120분` · `TP6/120분` (손절 없음, 120분 시간청산)** 셋으로 바꿨다.

- **세 규격을 모두 평가한다(사전 등록).** 결과를 보고 유리한 규격을 고르지 않도록 다중비교 보정에
  규격 수 3을 곱한다(`alpha_eff = 0.05 / (시험수 × 3)`). 셋 중 **하나라도** 모든 게이트를 넘으면 승격이다.
- **선택은 종목당 동시 3슬롯 FIFO.** 손절 없이 120분을 들고 있으므로 같은 종목에 이미 3건이 열려 있으면
  새 신호를 건너뛴다(일 10건 예산·종목 30분 쿨다운은 그대로).
- **검증은 에피소드 단위 CI.** 같은 종목의 겹치는 보유(120분 창이 겹치는 신호)를 **1건으로 묶어**
  일(day) 블록 부트스트랩 95% CI 를 낸다. 겹치는 보유를 거래 수로 세면 표본이 3~4배로 부풀어
  CI 가 좁아지는 착시(거짓 양성)가 생기기 때문이다. **거래 단위 CI 하한 > 0 과 에피소드 CI 하한 > 0 을
  둘 다** 요구한다.
- **사건 정의도 청산 지평과 맞췄다.** 센서스 사건은 `lab5_120` = 120분 안 +5% 도달(구 `lab5` 60분은 비교용으로 남김).
- 구 틀(`TP5/SL3/60분`)의 손익은 `specs_json.legacy` 에 계속 기록한다(전후 비교용, 게이트에는 안 씀).

### 표본 커버리지 확대 (같은 버전)

수집기가 종목을 **순환 조회**하므로 1분봉에는 1~3분 결번이 흔하다. 종전에는 90초 넘는 공백마다 세그먼트를
끊어 **121연속봉이 있는 74종목(76,716행)** 만 표본이 됐다. 이제 **3분 이하 공백은 같은 세션으로 병합**하되
값을 채우지 않고(관측봉만 사용) 판단 조건을 함께 조인다:

| 조건 | 값 | 이유 |
| --- | --- | --- |
| 세션 분리 공백 | 3분 초과 | 그 이상은 조회가 멈춘 구간(값을 이어 붙이면 가짜 흐름) |
| 60봉 직전 창 실제 폭 | ≤ 65분 | 결번이 누적된 창으로 특징을 만들지 않는다 |
| 전방 120분 관측 비율 | ≥ 75% | 청산 경로를 못 본 표본은 라벨을 확정하지 않는다 |
| 120분 종가봉 | 지평 10분 이내 | 시간청산 가격이 지평에서 너무 멀면 버린다 |
| 진입 지연 | 판단 후 3분 이내 | 체결 현실성(수신 후 늦게 잡히는 봉 금지) |

실측: **74종목·76,716행 → 114종목·141,383행**(행 1.84배, 종목 1.54배), 전방 관측비율 평균 0.976·최소 0.75.

### 운영 수리(같은 버전)

- 회차 `window_load` 가 141k행에서 10~20초까지 튀었다 → `ORDER BY` 제거(정렬은 `_prep` 이 한다)로 1.4~3초.
- `backfill_binance`/`backfill_hf` 가 141k행 전체 스캔으로 매 회차 10~16초를 썼다 → **부분 인덱스**(`bn_ts IS NULL`,
  `hf_ts IS NULL`)와 `bn_ts` 센티널(0=확인됨·없음)로 0.5~0.6초. 시간 상한도 3초.
- 파일시스템이 느린 회차에 셸 `timeout` 이 SIGKILL 해 **회차 기록이 사라지는** 것을 막기 위해 엔진에
  **워치독**을 넣었다 — 스스로 `p108_status.json` 을 쓰고 `note=watchdog_stop` 으로 끝난다.
  (2026-12-01: 마감을 프로세스 시작 기준으로 바꾸고 `BaseException` 워치독 + 마지막 알람으로 강화했다. 위 항목 참조.)
- 하루 1회 전 구간 훑기는 1.1M봉을 한 회차에 읽으면 예산을 넘기므로 **종목 20개씩 나누어** 여러 회차에 걸쳐 진행한다
  (`meta.full_cursor`).

## P108 엔진이 하는 일

1. **표본 증분 적재** (`state/p108_engine.db` 의 `p108_samples`)
   - 원천: 운영 `upbit_1m.db`(mode=ro). **판단 시각 = 그 봉의 실수신 시각**(`bar_receipts.received_at`),
     **진입 = 수신 이후 첫 봉(3분 이내)의 시가**, 청산 라벨 = 진입봉부터 **120분**. 미래 봉·미래 스냅숏을 쓰지 않는다.
   - 라벨(P113): `x4_gross`/`x5_gross`/`x6_gross` = TP4/5/6 · 손절 없음 · 120분 시간청산의 gross%,
     `lead4/5/6` = 도달 분, `mae120` = 120분 최대 역행, `c120_pct` = 120분 종가, `lab5_120` = 120분 안 +5% 도달.
     구 틀 라벨(`lab5`/`lab3`/`gross_pct`/`net_pct`/`hold_pct`/`lead_min`)도 60분 지평으로 함께 남긴다.
   - 비용: **0.20% 고정이 아니라** 판단 시각에 실제로 수신 가능했던 `upbit_micro.db` 버킷의
     **호가 스프레드 + 왕복 수수료 0.10%**. 마이크로가 없는 과거 표본은 보수적 0.60% 로 표시(`cost_src`).
   - 마이크로 피처 12개(스프레드·양방향 5단 잔량/깊이·집중도·체결강도·거래건수·30분 z)를 붙인다.
   - 유니버스: 스테이블 제외, 위 커버리지 규칙을 만족하는 종목(현재 **114종목**).
2. **데이터 우선 역추출(센서스)** — +5% 급등 사건 vs 비급등 대조군에서 특징별 AUC·분리 문턱·lift 를 센다.
   미리 정한 기법 목록을 쓰지 않고, **이 센서스 상위 특징의 문턱 변형에서만** 후보를 만든다.
3. **증분 탐색** — 회차마다 (a) 아직 안 본 후보 1배치 + (b) 새 표본이 쌓인 watch/상위 후보 재평가 1배치.
   큐가 마르면 문턱 이웃(`neighbor`)·반려 2조건의 3조건 확장(`beam3`)으로 새 후보를 만든다.
   완료 조합은 `p108_trials`(cand_id·window_id·data_version)로 체크포인트해 같은 데이터 버전에서 두 번 재지 않는다.
4. **새 재료** — `mx` 계열은 1분봉+마이크로(호가·체결강도) 표본에서 같은 방식으로 센서스를 낸다.
   원장(`knowledge.db`)의 연구 큐(`hypotheses`)는 `p108_queue` 로 연결한다. 바이낸스 선행(P103-A·P103-C)은
   로컬 수집분이 없어 `blocked(missing_source)` 로 사유를 남긴다(수집분이 생기면 그때 평가 대상이 된다).
5. **엄격 검증** — 선택은 온라인 FIFO(일 10건·종목 30분 쿨다운·**동시 3슬롯**), 검증은 **시간 순서 마지막 30%(최소 3일) OOS**.
   승격 조건(모두 만족, 청산 규격 3개 중 하나라도):
   - OOS 선택 ≥ 20건, OOS 일수 ≥ 3일
   - OOS 정밀도(그 규격의 TP 도달률) ≥ OOS 모집단 기준율 + 5%p, 정확 이항검정 p < 0.05/(시험수×3)
   - **실측 비용 차감 평균 순손익의 95% 일(day) 블록 부트스트랩 CI 하한 > 0** (거래 단위)
   - **같은 OOS 선택을 에피소드로 묶은 평균의 95% CI 하한 > 0** (에피소드 ≥ 6)
   후보는 같은 OOS 일구간에서 두 번 판정하지 않는다(`p108_oos_ledger`). 억지 통과 금지 —
   통과가 없으면 `tested>0, passed=0` 으로 남긴다. `watch` 는 예측 우위는 있으나 CI/표본이 모자란 후보.
6. **기록** — `state/p108_status.json`(회차 전문: `exit`=청산 틀·`phases`=단계별 초·`families`=계열별 시험/규격별 집계),
   `state/p108_engine.db`(표본·센서스·후보·시험·승격·OOS 장부).
   `state/check_heartbeat.log` 한 줄 끝에 `p108=st=ok tested=N(new=a,ref=b) pass=P watch=W w=창 rows=… ev=… sec=…` 가 붙는다.
   P113 보고서: `research/reports/p113_p108_exit_upgrade_20261129.md` ·
   실측 백데이터: `research/evaluation_summaries/p113_p108_exit_upgrade_20261129.json` ·
   회귀시험: `research/tests/test_p113_exit_upgrade.py`(T1~T6) · 파일럿 집계: `research/p113_p108_exit_pilot.py`.

## 원장·경로 (고정)

- 이 액션의 **세대교체 원장**은 `state/knowledge.db` 로 고정이다(예약 샌드박스에서 `state/` 밖은 읽기전용).
  경로를 바꾸면 체크포인트·홀드아웃 장부가 갈라져 같은 OOS 를 다시 보게 된다.
- **P108 원장**은 `state/p108_engine.db` 로 분리한다(세대교체 원장과 섞지 않는다).
- **2026-12-13 분할(500MiB 언더 연속 보관)**: `p108_engine.db` 는 최근 21일만 라이브에 두고,
  그보다 오래된 행(`p108_samples`·`p108_trials`·`p108_candidates`·`p108_census`·`p108_rounds`)은
  `state/p108_archive/` 파트로 **무손실 이동**된다(`research/p108_split.py`, `🗄️-3시장-db-자동분할` 이 실행).
  종전 12일·7일 **삭제 로직은 폐기**했다. 엔진은 회차 시작에 `state/.p108_split.lock` 을 보고 분할 중이면
  그 회차를 건너뛰며, 누적 수치는 `research/p108_history.py` 의 `*_all` 통합 뷰로 센다.

## knowledge.db 500MiB 관리 (2026-12-13 분할 적용)

- 원장 `state/knowledge.db` 의 93%는 `research_panel` 이고 하루 약 8.5MiB씩 컸다. 512MiB 한도에서 쓰기가
  `disk I/O error` 로 깨지므로 400MiB 를 넘으면 분할한다. **2026-12-13 10:40 적용 완료**: 362.73 → 226.91MiB,
  `research_panel` 11-09~11-22(381,939행)를 `state/knowledge_parts/knowledge_panel_001.db`(130.0MiB)로 옮겼다.
  **행은 하나도 지우지 않았다**(라이브 484,821 + 파트 381,939 = 866,760 = 분할 전).
- 읽기: `research/knowledge_parts.py` 의 `connect_ledger()`(또는 `install_panel_shadow()`)가 파트를 ATTACH 하고
  **`research_panel` 이라는 TEMP VIEW** 를 깐다 → 기존 SELECT 문은 고치지 않고 전체 이력을 본다.
  쓰기는 `main.research_panel` 로 명시해야 한다(뷰에 쓰면 즉시 `cannot modify ... because it is a view`).
  엔진(`auto_researcher.py`·`generation_rotation.py`)은 `research/knowledge_split_patch.py` 로 이미 패치됐다.
- 회차: `check.sh` 는 `state/.split_in_progress` 표식이 살아 있으면 이번 회차를 열지 않는다(잃는 행 0).
  heartbeat 끝에 `split=mib=<현재>/512 due=<0|1> floor=<day_i> parts=<n> cov=<ok|BAD>` 를 남기고,
  due 이거나 구간검사가 실패하면 `state/.split_due.json` 을 만든다(04시 보고·자동분할이 읽는다).
- 분할 실행은 `🗄️-3시장-db-자동분할`(4시간 점검)이 "넘었다"고 보고할 때만 `research/knowledge_split.py apply`
  로 한다(콜드 3~5분, 검증 실패 시 라이브 무변경). 파트는 삭제·수정 금지.
- 직접 원장을 여는 새 스크립트는 반드시 `connect_ledger()` 를 써야 한다(그냥 sqlite3 로 열면 라이브만 보인다).
- 운영 DB(`scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db`, `upbit_micro.db`)는 **mode=ro 전용**.
- AI 턴에서 상태를 볼 때: `python3 research/p108_engine.py --state "<이 폴더>/state" --budget 1 --batch 1 --batches 1`
  는 쓰지 말고, `state/p108_status.json` 과 `state/p108_engine.db` 를 직접 읽는다.

## 세대교체 회전(유지보수) 요약

`generation_rotation.py` 가 `auto_researcher.py` 를 불러 9단계(connect → preserve_baseline → ingest_confirm →
features_eval → preserve → store_pass_fail → shadow_register → failure_link → recollection)를 돈다. 272 고정 격자를
DEV(롤링 창)에서 온라인 FIFO 로 평가하고, 홀드아웃은 규칙당 1회만 쓴다. 예산이 모자라면 `deferred` 로 남기고
다음 유지보수 회차가 같은 `run_key` 로 잇는다. 회차 상태는 `state/rotation_status.json`·`rotation_runs` 에 남는다.

## 메시지 규칙

이 액션은 정욱님께 따로 보고하지 않는다(무과금 조용한 연구). 승격 후보(`p108_promotions`)나 회전 후보 동결
(`frozen`)이 생기면, 대화 중일 때 `state/p108_status.json` 을 읽어 사실만 전한다.
