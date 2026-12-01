# 🔧 KR·US 연구 Shadow 정지 수리 — 원인 규명 · 복구 · 실측 검증

- 작성: 2026-11-29 09:50 KST · 0원 파이썬 수리(AI 호출 0) · 실거래·자동주문·동결 전략 파라미터 **무변경**
- 대상: `scheduled-actions/🔬-자가발전-패턴-연구`(운영 연결 `research/production_connected.py`) + `check.sh`
- 계기: `research/reports/gpt_0848_audit_verification_20261129.md` §5(항목 5) — "KR·US 연구 Shadow 의 4일째 정지,
  `rotate=ingest_partial` 고착 → `next_stage=rotate` 무한 대기, `shadow_scan` 미실행"
- 백데이터: `research/evaluation_summaries/krus_shadow_stall_repair_20261129.json`
  (재생성: `python3 research/krus_shadow_repair_evidence.py`)

---

## 0. 결론

| 항목 | 수리 전 | 수리 후(실측) |
|---|---|---|
| KR `shadow_scan` | 마지막 **11-25 09:08:18** · 이후 0회 | **11-29 09:39:16 · 09:48:45** 실행(2회) — full cycle 1회 완주 |
| US `shadow_scan` | 마지막 **11-24 05:38:39** · 이후 0회 | **11-29 09:39:17** 실행 |
| KR `next_stage` | `rotate` **고정**(11-27~11-29 모든 회차 `ingest_partial`) | 순환(`rotate→sync→scan→settle→evaluate→rotate`) 실측 확인 |
| US `next_stage` | `rotate` 고정 | 순환 확인 |
| KR 연구 패널 | 145,963행 · 마지막 봉 **11-25 13:59** · 체크포인트 11-25 14:16 | **176,521행(+30,558)** · 체크포인트 **11-27 14:44** · 11-26/27 적재 완료 |
| US 연구 패널 | 199,303행 · 체크포인트 **11-26 04:55** | **208,123행(+8,820)** · 체크포인트 **11-28 05:59** |
| KR/US 272 격자 평가 | 4일간 `tested=0` | **`tested=272, passed=0`, `completed`**(KR gen4 · US gen3) |
| `scheduled-action check` | KR rotate 가 매 회차 SIGKILL(`interrupted` 행, stdout 없음) | 3개 액션 모두 **quiet(exit 1)**, 자가발전 11~32초 · KR 0초 · US 3초 |

**원인은 세 겹이었다**: ① 108차 개편이 운영 연결에 준 예산(6초)·셸 timeout(8초)이 rotate 완주보다 짧아
매 회차 SIGKILL → `prod_runs` 에 아무것도 남지 않음, ② 적재가 예산 안에 못 끝나면 `next_stage=rotate` 로
**무한 회귀**하는 상태 기계(스캔·라벨·평가를 영원히 굶김), ③ 그 사이 쌓인 2일치(KR)·이틀치(US) 백로그는
회차 예산으로는 원리적으로 못 따라잡음.

---

## 1. 원인 규명 (코드 레벨)

### 1-1. 회귀: 운영 연결 회차가 완주할 수 없는 예산으로 돌았다 (직접 원인)
- 108차 개편(2026-11-29 07:03) 후 `check.sh` 일반 회차는
  `timeout 8 python3 research/production_connected.py --stage next --db … --budget 6`.
- `production_connected.run()` 은 `stage_rotate(c, market, min(30, budget))` → `GR.rotate(budget=6, total_budget=8)`.
  실측: 같은 조건에서 **`timeout 8` 이 정확히 8.0초에 SIGKILL(rc=124), stdout 0바이트**.
  rotate 1회는 최소 11~22초(엔진 단계 + 후속 5~7단계)가 필요하다.
- 그래서 07:26 이후 정규 회차는 `prod=None/None/None`(빈 `.prod_last.json`)이었고,
  `rotation_runs` 에는 `running→interrupted` 행만 남았다(실측: KR `interrupted` 07:56:59·08:27:56·08:57:08,
  US 07:03:48). **파이프라인이 아예 돌지 않은 상태**였다.

### 1-2. 상태 기계 결함: `partial` 이면 무조건 `next_stage=rotate` 로 회귀
```python
# 수리 전 (production_connected.run)
if stage == "rotate" and str(detail.get("status")) in ("ingest_partial", "budget_stop", "partial"):
    set_state(c, market, next_stage="rotate")      # ← 상한 없음
```
- 적재 백로그가 회차 예산보다 크면 rotate 는 **영원히** `ingest_partial` → `shadow_sync/scan/settle/evaluate`
  가 한 번도 실행되지 않는다. KR 4일(11-25 09:08 → 11-29), US 5일(11-24 05:38 → 11-29) 정지가 이것이다.
- 감사가 본 "KR rotate 회차 전부 `ingest_partial`"(11-27~11-29: 4.23·4.48·4.39·7.58·5.36·4.23초)이 이 상태.

### 1-3. 왜 패널이 11-25/11-26 에서 멈췄나 (적재 백로그)
- `auto_researcher.ingest()` 는 `ingest_checkpoint(panel).last_bar_ts` 이후만 240초 창으로 적재한다.
  KR 체크포인트가 **11-25 14:16**에 고정, US는 **11-26 04:55**에 고정.
- 소스에는 데이터가 **있었다**: KR `kr_1m.db` 최대 **11-27 15:44**(11-26 575,344행·11-27 533,696행),
  US `us_1m.db` 최대 **11-28 06:59**.
- 백로그 크기(라벨 확정분 − 체크포인트): KR **약 2,490분**, US **약 2,884분**.
  실측 처리량은 KR ≈ 50분/초, US ≈ 20분/초였지만, 회차 예산 4~6초로는 40~200분씩만 전진 →
  4단계 회귀 규칙과 맞물려 **영구 정지**.
- US가 유독 비어 보인 데는 시장 사정도 있다: **11-26(목) 추수감사절 휴장, 11-27(금) 조기 마감**이라
  소스 자체가 11-27 18시 이전 구간을 갖지 않는다(실측 원천 커버리지). 즉 "US 미적재"의 절반은
  수집이 아니라 휴장이고, 나머지 절반(11-27 반장 세션·11-25 세션 꼬리)이 백로그였다.

### 1-4. 부수 결함: 정지 후 첫 스캔이 4일치 과거 봉을 "신호"로 소급 기록할 수 있었다
- `stage_shadow_scan` 은 `max(shadow_start_ts, last_scanned_ts) ~ now` 전 구간을 훑는다.
  KR은 `stale_max_sec=None` 이라 늦은 관측도 `status='signal'` 로 남고, `shadow_evaluate` 는
  **capture_class 를 가리지 않고** 모든 라벨을 검증계획(정밀도·평균순손익)에 넣는다.
- 그대로 두면 4일치 `late_observation` 20~30건이 `P_PREREG_KR`(n=13)에 섞여 **자동기각이 잘못 발동**할 수 있었다.
  (사전등록 규칙·문턱은 건드리지 않는 것이 원칙이므로, 신호를 만들지 않는 쪽으로 막았다.)

---

## 2. 수리 내용

### 2-1. `research/production_connected.py`
| 변경 | 내용 |
|---|---|
| `ROTATE_STREAK_MAX = 2` (신규) | rotate 가 `ingest_partial/budget_stop/partial` 이면 `rotate_partial_streak` 를 올려 **2회까지는 rotate 유지**, 3번째에는 백로그가 남아 있어도 `shadow_sync` 로 전진(`advanced_despite_partial` 표시, streak 초기화). Shadow 단계가 다시는 무한정 굶지 않는다. |
| `SCAN_GAP_SKIP_SEC = 7200` (신규) | 스캔 창이 2시간 넘게 벌어졌으면 **과거 봉을 소급 신호로 만들지 않고** 창을 지금으로 당긴다(전진 기록만). 건너뛴 구간은 `prod_state.last_scan_gap_skipped` + `detail.scan_gap_skipped` 에 남긴다. 정상 회차(26~30분)에서는 발동하지 않는다. |
| `_panel_backlog()` · `backlog_report()` · `--backlog` (신규) | 시장별 `next_stage`·체크포인트·소스 워터마크·백로그 초·직전 rotate 상태·`catchup_needed` 를 **읽기 전용**으로 낸다(쓰기 0, 2.1초). `check.sh` 의 따라잡기 판정과 보고가 같은 숫자를 쓴다. |
| `_epoch()` | `ts_utc` 가 INTEGER(KR·US)와 ISO TEXT(UP) 혼용이어도 워터마크를 읽는다(UP 백로그가 `null` 로 보이던 문제). |
| `stage_rotate` 반환 | `backlog_sec`/`backlog` 를 회차 detail 에 실어 매 회차가 "얼마나 밀렸는지" 남긴다. |
| rotate 예산 상한 | `min(30, budget)` → `min(40, budget)` (따라잡기 회차가 주는 32초가 상한에 잘리지 않게). |

### 2-2. `scheduled-actions/🔬-자가발전-패턴-연구/check.sh`
| 변경 | 내용 |
|---|---|
| 일반 회차 예산 | P108 `--budget 14 / timeout 18`(종전 18/22) → 운영 연결 **`--budget 10 / timeout 26`**(종전 6/8). binance `--budget 4 / timeout 6`. 최악 50초 — 60초 상한 안. 운영 연결은 '새 데이터 없음'이어도 고정비용으로 14~18초가 필요해 26초로 잡았다. |
| 따라잡기 회차(신규) | `production_connected.py --backlog` 가 "KR·US rotate 정체" 또는 "KR·US 백로그 ≥ 4시간"을 보고하면 **P108 을 쉬고** 운영 연결에 `--budget 32 / timeout 42` 를 준다. **연속 2회까지만**(`state/.catchup_streak`) — P108 탐색이 계속 굶지 않게. |
| 하트비트 | 끝에 `cu=<따라잡기 실행>/<백로그초>s stuck=<정체 시장>` 추가(위치 기반 파서 영향 없음: 필드는 뒤에만 붙였다. `awk` 가 없는 실행 환경이라 POSIX `set --` 로 파싱). |
| 정지 방지 | `timeout` > 내부 예산+2초 규칙을 지켜 rotate 가 SIGKILL 로 출력을 잃지 않게 했다. |

### 2-3. 백로그 소진(1회성, 0원) — `research/prod_panel_drain.py` (신규)
- `AR.ingest()` 를 그대로 쓰되 예산을 길게 줘서 체크포인트를 끝까지 민다. 유니버스·필터·체크포인트는
  운영 회차와 **같은 함수**를 쓴다. `knowledge.db.rotation.lock` flock 을 잡아 예약 회차와 겹치지 않는다.
- 실측 결과

| 시장 | 실행 | 신규 행 | 체크포인트 | 백로그(후) |
|---|---|---|---|---|
| KR | 3 step · 140초 | **+30,558** (145,963 → 176,521) | 11-25 14:16 → **11-27 14:44** | **0분** |
| US | 2회 · 152초 | **+8,820** (199,303 → 208,123) | 11-26 04:55 → **11-28 05:59** | **0분** |
| UP | 1 step · 4초 | +6 (181,456 → 181,462) | 08:33 → 08:36 | 0분 |

- KR 일자별 적재: 11-26 **15,191행** · 11-27 **15,367행**(11-23/24의 14.1k와 같은 규모 → 정상 적재).
  US는 11-27(반장) 7,677행, 11-25 세션 18,117행.
- 과거 봉은 **연구 패널(모델 학습 표본)에만** 들어간다. Shadow 신호 원장에는 한 행도 소급 기록하지 않았다
  (§2-1 gap skip, §3-B 검증).

### 2-4. `action.md` 갱신
- 회차 구성 표를 실제 예산(16/10/22, 따라잡기 32/42, 유지보수 26/34)으로 고치고, 이번 수리 사유를 3줄로 남겼다.

---

## 3. 검증 (실측)

### 3-1. 자기 테스트 — `research/test_production_connected_repair.py` → **15/15 PASS**
임시 DB(`tmp/…/selftest/`)만 사용, 운영 원장·운영 1분봉 DB 무접촉.

```
A1 1회차 partial → 다음 회차도 rotate                      PASS
A2 2회차 partial → 다음 단계(shadow_sync)로 전진             PASS
A3 전진 회차에 advanced_despite_partial 표시                 PASS
A4 전진 뒤 streak 초기화                                    PASS
A5 정상 rotate → 다음 단계                                  PASS
A6 정상 rotate → streak 0                                   PASS
B1 상태 ok                                                 PASS
B2 5일 공백을 건너뛰었다                                     PASS
B3 건너뛴 초 ≈ 5일(432,001초)                               PASS
B4 과거 봉을 신호로 소급 기록하지 않음(0행)                    PASS
B5 last_scan_gap_skipped 가 원장에 남았다                    PASS
B6 last_scanned_ts 가 지금으로 전진                          PASS
C1 백로그 초를 낸다 / C2 matured=소스최대−3600s              PASS
C3 보고에 KR·US 판정이 실린다 / C4 ISO TEXT 파싱              PASS
D1 짧은 공백(5분)은 건너뛰지 않는다                            PASS
```

### 3-2. `scheduled-action check` (스케줄러 실행 환경)
| 액션 | 결과 | 소요 | 하트비트 |
|---|---|---|---|
| 🔬 자가발전 패턴 연구 | **quiet(exit 1)** | 14초(09:44:58) · 20초(09:46:39) · **19초(09:49:44) · 11초(09:50:00)** | `p108=st=ok tested=40~56 … prod=UP/rotate/ok` |
| 🇰🇷 한국주식 패턴 분석 | **quiet(exit 1)** | 0초 | `quiet` |
| 🇺🇸 미국주식 패턴 분석 | **quiet(exit 1)** | 3초 | `quiet` |

- 자가발전 액션은 **P108 과 운영 연결이 같은 회차에 둘 다 실행**됨을 확인(`tested=40` + `prod=KR|US|UP/<단계>/ok`).
- 따라잡기 분기 실측(임계 0초로 강제): `p108=skipped(catchup)`, `bn=-`, 운영 연결 실행, `cu=1/0s` →
  2회 연속 후 3회차에는 `cu=0`, streak 0 복귀(상한 동작 확인).

### 3-3. 단계 순환·스캔 실행 증거 (`prod_runs`·`rotation_runs`·`prod_state`)
```
09:33:27 KR rotate completed  tested=272 passed=0 gen=4   (백로그 0)
09:33:53 KR shadow_sync ok (candidates 0)
09:33:54 KR shadow_scan ok  shadows=1 scanned_symbols=60  scan_gap_skipped=347,135초(4.02일)
09:33:54 KR shadow_settle ok → shadow_evaluate ok (P_PREREG_KR n=13, precision 0.077, watching)
09:34:29 US rotate completed  tested=272 passed=0 gen=3
09:34:31~33 US shadow_sync/scan/settle/evaluate ok (shadows=0)
09:38:26 US rotate no_new_data → 09:39:17 US shadow_scan ok
09:43:40 KR rotate no_new_data → 09:44:36 KR shadow_sync ok → next_stage=shadow_scan
09:48:45 KR shadow_scan ok(2번째) → 09:49:05 settle ok → 09:50:00 evaluate ok → next_stage=rotate   ← **full cycle 1회 완주**
09:49:04 US rotate no_new_data → 09:49:05 US shadow_sync ok → next_stage=shadow_scan
```
- `prod_state`: KR `last_scan_at=11-29T09:39:16` → 이후 09:48:45 재스캔, US `…09:39:17`(정지 전: 11-25 09:08 / 11-24 05:38),
  KR `last_scan_gap_skipped={from 11-25 09:08, to 11-29 09:33, 347,135초, forward_only}`,
  양 시장 `rotate_partial_streak=0`.
- 패널 최신: KR 체크포인트 **11-27 14:44**(소스 최대 15:44, 라벨 60분 확정분까지), US **11-28 05:59**
  (소스 최대 06:59). 양 시장 백로그 **0**.

### 3-4. 0원·경계 준수
- `check.sh` 는 python3 만 실행(AI 호출 0). 수리·백로그 소진도 순수 파이썬.
- 운영 1분봉 DB(`kr_1m.db`·`us_1m.db`·`upbit_1m.db`)는 `mode=ro/query_only` 로만 읽었다.
- 쓰기는 `state/knowledge.db`(research_panel·ingest_checkpoint·prod_state·prod_runs)와 `state/` 하위 파일뿐.
- **실거래·자동주문·동결 전략 파라미터·사전등록 규칙(PREREG 문턱·검증계획) 무변경.** 공개 장부 게시 정합과
  `090710.KQ` 라벨 불일치는 이번 범위에서 손대지 않았다.

---

## 4. 남은 한계 · 다음 판단이 필요한 것

1. **스캔 주기**: 운영 연결은 "한 회차 = 한 시장 한 단계"이고 `prod_markets=["UP","KR","US"]` 라
   3시장 × 5단계 = **시장당 full cycle 약 7.5시간**(30분 회차 기준)이다. 정지(4일)는 풀렸지만
   "새 독립 예측"이 하루 3회 수준으로 쌓인다. 주기를 올리려면 회차당 시장 수나 단계 회전 설계를 바꿔야 하고,
   이는 사용량·P108 몫과 맞바꾸는 **설계 결정**이라 손대지 않았다.
2. **US Shadow 는 지금 활성 규칙이 없다**: `P_PREREG_US` 는 11-24 이전에 사전등록 계획대로 **자동기각**된 상태다.
   따라서 US `shadow_scan` 은 정상 실행되지만 `shadows=0`(스캔 대상 없음)이다. 되살리려면 새 전략 등록이
   필요하고, 기각된 사전등록을 되돌리는 것은 규약 위반이라 하지 않았다.
3. **KR 신호는 아직 3건(1적중/2오탐) 그대로**다. 주말 휴장이라 새 봉이 없고, gap skip 으로 과거 4일치를
   신호로 만들지 않았다(정밀도 보호). 다음 거래일(11-30 월)부터 `prospective_early_capture` 가 다시 쌓인다.
4. **UP 은 여전히 rotate 가 `ingest_partial` 로 자주 끝난다**(24시간 시장 + 회전에서 유니버스 60종목 제한을
   쓰지 않아 적재 1회차가 구조적으로 김). streak 상한 덕에 UP 단계 순환은 계속되지만, UP 패널은 회차마다
   조금씩 밀린다(수리 후 백로그 0으로 한 번 정리). UP 까지 따라잡기 대상에 넣으면 매 회차가 따라잡기가 되어
   P108 이 굶으므로 **KR·US 만** 판정에 넣었다(`CATCHUP_MARKETS`).
5. 04시 종합 보고서·`daily_report_generator.py` 는 이번 변경(하트비트 `cu=` 필드 추가)에 영향을 받지 않는다
   (파서는 앞 두 필드만 쓴다). 다만 새 필드는 보고서에 아직 노출되지 않으므로, 원하면 04시 보고에
   "적재 백로그·따라잡기 회차" 한 줄을 추가하는 후속 작업이 가능하다.
6. 별건(이번 범위 밖, 손대지 않음): 유지보수 회차의 UP 세대교체 회전은 지금도 가끔 자체
   `deadline_guard`(총예산+1.2초)에 걸려 `rc=2` 로 끝난다(예: 09:27:14 회차 heartbeat `rc=2`,
   `[deadline_guard] budget exceeded` 로그 83줄). UP 쪽 고정비용 문제이고 KR·US 수리와 무관하며,
   건드리면 P108 이 아닌 세대교체 회전 예산 설계를 바꾸게 되므로 그대로 두었다.

---

## 5. 변경·추가 파일

| 구분 | 파일 |
|---|---|
| 수정 | `research/production_connected.py` (streak 상한 · 스캔 gap skip · 백로그 진단 · rotate 예산 상한) |
| 수정 | `scheduled-actions/🔬-자가발전-패턴-연구/check.sh` (예산 재배분 · 따라잡기 회차 · 하트비트 `cu=`) |
| 수정 | `scheduled-actions/🔬-자가발전-패턴-연구/action.md` (회차 구성 표·수리 사유) |
| 신규 | `research/prod_panel_drain.py` (백로그 소진 도구, 0원, flock) |
| 신규 | `research/test_production_connected_repair.py` (자기 테스트 15항목) |
| 신규 | `research/krus_shadow_repair_evidence.py` (증거 JSON 생성) |
| 산출 | `research/evaluation_summaries/krus_shadow_stall_repair_20261129.json` |
| 산출 | 이 보고서 `research/reports/krus_shadow_stall_repair_20261129.md` |
