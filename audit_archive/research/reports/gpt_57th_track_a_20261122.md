# GPT 제57차 트랙A — 안정화 패치 최종본(flock+mktemp) · 10분 연속수집 가능성 실증 · 운영 비교

생성 2026-11-22T13:36:00+09:00 KST · 지시: GPT 「제56차 결과 검토 및 연구 방향 조정」(`#11868`) 트랙 A — 항목 1(안정화 마무리·14일 아카이브 분리), 항목 2(10분 연속 관측 가능성·운영 비교), 5의 #6·#7

산출: `research/.p57_track_a/check_sh_flock.patch`(최종 패치) · `research/.p57_track_a/staged/check.sh`(스테이징 본) · `research/p57_track_a_infra.py` · `research/verify_p57_track_a.py`
검증: `research/test_results/verify_p57_track_a_20261122.json` **53/53 PASS** (0 FAIL)
원자료: `research/.p57_track_a/p57_{patch,ops_before,stress,duration,options,archive,ledger_separation}.json` · 하트비트/샌드박스 증거 `research/.p57_track_a/evidence/`

> 이번 턴에 **운영 파일을 하나도 바꾸지 않았다**. `scheduled-actions/🔬-p1-p2-독립-shadow-전진/check.sh` 는 해시 `432e9419…`(56차 기록과 동일)·mtime 11:14:57 그대로이고, 패치는 **깨끗한 사본에 적용해 바이트 동일성까지만** 확인했다(승인 후 적용). 수집기·동결 P1·P2·예산·D70c·모의투자·실거래·운영 원장·새 예약 등록 모두 무변경이다.

## 0. 첫 페이지 — 지시받은 4개 질문의 답

| # | 질문 | 답 | 근거(실측) |
|---|---|---|---|
| 1 | flock+mktemp 패치를 안전하게 적용할 수 있나 | **예. 패치 4 hunks(+44/−9), 적용 결과가 스테이징 본과 바이트 동일**(sha `ebdb7b8f…`) · `sh -n` 통과 · runner/watchdog 호출 줄 무변경 | `p57_patch.json` |
| 2 | 적용 전/후가 실제로 다른가 | **8동시에서 고유 출력 2~3/8 → 8/8, 실행구간 겹침 28쌍 → 0쌍, 임시파일 잔여 1 → 0** | `p57_stress.json` |
| 3 | 운영 원장은 지금 건강한가 | **회차 71 · 오류 tick 0 · tick 미저장 0 · 실제 구간겹침 0 · `database is locked` 0 · integrity ok · 중복 회차 26건은 로직이 차단** | `p57_ops_before.json` |
| 4 | 10분(600초+) 단일 실행 연속 수집이 가능한가 | **불가능.** 실측 최장 연속 수신 **285.1초**(300초 상한에서 SIGKILL) · 예약 check 는 **59.1초**에서 끊김 · 백그라운드 `&`/`setsid` 는 **셸 종료와 함께 사망** | `p57_duration.json` |
| 5 | 14일 아카이브는? | **구축 완료 / 자동 적재 미가동**(예약 액션 참조 0, mtime = 마지막 수동 구축 10:56) | `p57_archive.json` |

## 1. 항목 1-① — 최종 패치 `check_sh_flock.patch`

### 1.1 무엇을 바꾸는가(래퍼만)

| 요소 | 변경 전 | 변경 후 |
|---|---|---|
| 실행 직렬화 | 없음(동시 실행 시 같은 runner 가 같은 DB 를 두드림) | `flock -w 15 state/.run.lock` — tick 전체 직렬화. 15초 내 미획득이면 `lock_timeout` + **exit 2** |
| stdout 파일 | 고정 `state/.tick_stdout.json` | `mktemp state/.tick_stdout.<RUN_ID>.XXXXXX` (실행별 고유) |
| 로그 회전 | 고정 `$LOG.tmp` | 고유 `$LOGTMP` → `mv`(rename) 원자 교체 |
| 정리 | 없음 | `trap cleanup EXIT INT TERM HUP` |
| 텔레메트리 | 없음 | `state/.run_telemetry.jsonl` 1줄/실행 (run_id·pid·시작·잠금대기·rc·tick_id·watchdog_rc·locked·elapsed·출력파일명) |
| stdout 요약줄 | `... source=%s tick=%s ...` | `... source=%s lock_wait=%ss locked=%s tick=%s ...` (필드 추가만) |

- **예산**: 잠금대기 15초 + runner `timeout 26` + 감시기·파이썬 기동 10초 = **51초 ≤ 60초**(예약 check 상한). 실측 runner tick 중앙 8.8초(p90 11.1초)이므로 정상 경로는 15초 대기에 닿지 않는다.
- **부작용 0 확인**: `shadow-tick …` 요약줄을 파싱하는 다른 소비자는 없다(grep 0건, 인쇄는 check.sh 자신뿐). `.tick_stdout.json` 을 읽는 운영 코드도 없다(연구 스크립트뿐).
- **같이 고친 결함**: 초안에 있던 `exec 9>"$LOCK" 2>/dev/null` 은 셸의 fd 2 를 **영구히** `/dev/null` 로 돌려 이후 모든 stderr(경보 문구 포함)를 삼킨다. `if ! exec 9>"$LOCK"` 로 고쳤고, 샌드박스 실측에서 `stderr_tail` 에 경보 문구가 그대로 전달되는 것을 확인했다.

### 1.2 적용 검증(운영 폴더 아님, 깨끗한 사본)

```
git apply --check research/.p57_track_a/check_sh_flock.patch   → rc 0
git apply         (같은 사본)                                  → rc 0
적용 결과 sha256 = ebdb7b8f…  == 스테이징 본 sha256            → 바이트 동일
sh -n 적용결과                                                → rc 0
runner/watchdog 호출 줄 정규화 비교                            → 동일(래퍼만 변경)
```

### 1.3 변경 전 — 운영 `prospective_shadow.db` 실측(`p57_ops_before.json`)

| 항목 | 값 |
|---|---|
| tick 회차 | **71** (2026-11-22T09:56:22 ~ 13:32:30, 13:34 스냅샷 · 5분마다 계속 증가) |
| 오류 tick / tick 미저장 / tick_id 누락 | **0 / 0 / 0** |
| 실제 실행구간 겹침 | **0** (겹칠 만한 동시 실행이 없었다) |
| tick 간격 | min 0.03분 · median 3.0분 · **max 5.62분** · 12분 초과 0 |
| 중복 회차 | `round_already_evaluated` **26건**(로직이 재평가를 막음) |
| `runner.log` | `database is locked` **0** · Traceback **0** |
| DB | ticks 71 / distinct tick_id 71 · ledger 0행 · event_id 중복 0 · append-only 트리거 **12** · integrity **ok** |
| 소요 | p50 8.79초 · p90 11.13초 · max 23.49초(상한 22초) |

즉 **지금까지 사고는 없었다**. 사고가 없었던 이유는 실행이 겹치지 않았기 때문이고, 고정 이름을 공유하는 구조 자체는 그대로였다(아래 스트레스가 겹칠 때를 측정한다).

### 1.4 변경 전/후 스트레스 — 8동시(가짜 runner, 래퍼만 시험)

| 지표 | 변경 전(현행 check.sh) | 변경 후(패치본) |
|---|---|---|
| 고유 출력(=자기 tick_id 를 읽은 실행) | **2~3 / 8** | **8 / 8** |
| 실행구간 겹침 | **28쌍**(8개 전부 겹침) | **0쌍** |
| 잠금 대기 | — (잠금 없음) | 0·1·2·3·4·5·6초 (직렬화 실측) |
| `locked=1` 기록 | — | 8/8 |
| 텔레메트리 | 없음 | 8줄 |
| 임시파일 잔여 | 고정 `.tick_stdout.json` 1개 남음 | **0** |
| DB tick 행 | 8 | 8 (충돌은 DB 가 아니라 **stdout·로그 쪽에서** 났다) |
| 종료코드 | quiet 8/8 | quiet 8/8 (의미 보존) |

- 변경 전 실패의 성격: 8개 실행이 8개의 서로 다른 tick 을 DB 에 남겼는데, 실행 5~6개가 **남의 tick_id**(`stub-80-348237`)를 자기 것으로 읽었다. watchdog 이 그 tick_id 를 state·DB 에서 찾을 수 있어 경보 없이 통과한다 → **틀린 귀속이 조용히 통과**하는 결함이다.
- 잠금 15초 초과 경로: 긴 실행(20초 대역) 뒤에 온 실행이 **15.1초에서 exit 2**, stderr `lock_timeout:15s (다른 tick 이 진행 중)`, 텔레메트리 `state=lock_timeout`.
- 열화 경로: **flock 이 없는 환경** → 잠금 없이 정상 수행하되 `locked=0` 기록·exit 1 / **state 쓰기 불가** → `mktemp_failed` + exit 2(조용히 넘기지 않음).
- 래퍼 자체 오버헤드: 20회 중앙값 **0.460 → 0.484초**(+24ms, 파이썬 기동 포함 측정).

### 1.5 실제 예약 샌드박스에서의 실행 증거

패치본을 **임시 프로브 액션**의 `check.sh` 로 넣어 `scheduled-action check` 로 실제 실행했다(등록은 하지 않았고, 측정 후 폴더 삭제).

| 실행 | 결과 |
|---|---|
| 단독 | `locked=1`, `lock_wait=0s`, runner rc=1(실측 원장 경로 가드가 격리 폴더를 거부) → watchdog `runner_failed,tick_missing` → **exit 2**, `stderr_tail` 에 `shadow-watchdog ALERT …` 전달 |
| 2개 동시 | 2번째가 **lock_wait=1s** 로 대기 후 획득(`locked=1`) → 샌드박스에서도 flock 직렬화 동작 |
| 환경 | `flock=/usr/bin/flock`(util-linux 2.41.5) · `mktemp` · `timeout` · `dash` · 파이썬 `fcntl.flock` **전부 사용 가능**, `mktemp` 로 `state/` 안에 고유 임시파일 생성 성공 |

**남은 미검증 1건(정직하게)**: 패치본이 **실제 운영 원장에 라이브 tick 을 남기는 것**은 이번 턴에 확인하지 못했다. runner 가 실측 원장 경로를 `…/🔬-p1-p2-독립-shadow-전진/state/prospective_shadow.db` 로 제한하고 있어(정상 가드) 격리 폴더에서는 라이브 tick 을 만들 수 없다. 적용 후 **첫 예약 tick** 에서 `locked=1`·`lock_wait`·`tick_persisted=true` 를 보면 확정된다(아래 승인 요청의 검증 절차).

### 1.6 14일 아카이브 — 구축 완료 vs 자동 적재 미가동(분리 보고)

| 축 | 상태 | 근거 |
|---|---|---|
| **구축** | **완료** — events 3 · event_identity 3 · event_features 27 · quote_snapshots 64 · fills 6 · rejections 2 · prune_log 1 · 120KB | `research/.p55_followup_a/archive_14d.db` |
| **자동 적재** | **미가동** — `scheduled-actions/` 안에서 이 DB 를 참조하는 파일 **0건**, mtime 2026-11-22T10:56(마지막 수동 구축 시각) | `grep -rl archive_14d scheduled-actions` = 0 |
| 의미 | 지금은 **수동 스크립트를 돌려야만** 늘어난다. 예약에서 돌리려면 새 예약(또는 기존 액션 check 안에서의 호출)이 필요 = 사용자 승인 사항 | — |

## 2. 항목 2 — 10분(600초+) 단일 실행 연속 수집 가능성

### 2.1 세 경로 전부 600초를 넘길 수 없다(실측)

| 경로 | 요청 | 실측 결과 | 증거 |
|---|---|---|---|
| `shell` 호출 | 600초 WS 수집 | **285.1초에서 SIGKILL**(300초 도구 상한), 요약파일 없음. 마지막 박동 `last_msg_ago=0.01s`·누적 58,651건 → **끊김 없이 받다가 잘렸다** | `evidence/ws5_cap300b_heartbeat.jsonl` |
| 예약 `check.sh` | 75초 sleep | **59.05초에서 강제 종료**, `done.json` 없음, 스케줄러 메시지 `check.sh exceeded the 60s wall clock` | `evidence/check_env/hb.jsonl` |
| 백그라운드 `&`/`setsid` | 120초 | 두 변형 모두 **런처 셸 종료와 함께 사망**(마지막 박동 = 셸 종료 0.95초 전, 48초 뒤에도 새 박동 없음, 요약 없음) | `evidence/ws5_bg_*` |

**결론: 현 실행환경에서 단일 프로세스 최장 연속 수신 = 285초. 600초 단일 실행은 구조적으로 불가능하다.**

- 관찰 1건(숨기지 않음): 같은 조건 1회차에서는 255초에 **수신이 멈춘 채** 300초까지 45초 무수신으로 끝났다(원인 미확정). 2회차는 285초까지 `last_msg_ago 0.01초`로 정상이었다. 즉 장시간 실행에는 "끊김" 외에 "조용한 수신 정지" 위험도 있다 → 상주 호스트를 만들더라도 **수신 정지 감지(하트비트+재구독)** 가 필수다.

### 2.2 300종목 5단 호가·체결·1분봉 실측(`evidence/ws5_smoke.json`)

| 항목 | 실측 |
|---|---|
| 종목 | 300 (KRW, 24h 거래대금 상위) |
| 수신 | **208.7 msg/s** · **494.3 KB/s**(원시 JSON, 30단) · 연결 1회, 오류 0 |
| 구성 | 호가 180.0 msg/s · 체결 17.1 msg/s · 1분봉 11.7 msg/s |
| 5단 절단 시 호가 바이트 | **57.0 KB/s** (30단 대비 **11.5%**) |
| 저장 대상(5단 호가+체결+1분봉) | **69.0 KB/s** = 원시 5.96 GB/일 · gz(실측 11.0배) **0.54 GB/일** |
| 구독 워밍업 | 첫 메시지 0.79초, **300종목 첫 호가 3초 이내**(1초 24종목, p50 1.18초) |

### 2.3 상주 호스트 vs 짧은 예약 청크 — 4축 정량 비교(`p57_options.json`)

| 모드 | 관측 커버리지 | 공백(초/일) | 5단 호가·체결 손실/일 | 저장(원시 / gz·30일) | 비용/월 |
|---|---|---|---|---|---|
| **현행 5분 1회 tick**(8.8초) | 2.9% | 83,866 | 호가 14.6만·체결 1.4만 건 | 0.18GB / 0.48GB | **0원** |
| **예약 청크 1분 주기**(수집 50초) | **83.3%** | 14,400 | 호가 2.6만·체결 2,500건 | 4.97GB / 13.5GB | **0원** |
| 예약 청크 5분 주기(수집 50초) | 16.7% | 72,000 | 호가 12.5만·체결 1.2만 건 | 0.99GB / 2.7GB | **0원** |
| 셸/서브에이전트 청크 280초(실측 공백 5초 중앙·28초 최대) | **97.2%** | 2,400 | 호가 4,300·체결 410건 | 5.80GB / 15.8GB | 0원(AI 사용량 소모) |
| **상주 호스트 24h** (Vultr 1vCPU/1GB/25GB) | **100%** | **0** | **0** | 5.96GB / 16.3GB | **약 6,750원**($5) |
| 상주 호스트 24h (2GB/55GB) | 100% | 0 | 0 | 5.96GB / 16.3GB | 약 13,500원($10) |
| 상주 호스트 24h (Oracle Always Free) | 100% | 0 | 0 | 5.96GB / 16.3GB | **0원**(조건부) |

- 환율은 1,350원/달러 가정, Vultr 가격은 게시 페이지 기준($5=1vCPU·1GB·25GB·1TB, 서울 포함 30여 리전 / $10=2GB·55GB).
- 무료 티어 위험: Oracle Always Free 는 **유휴 회수** 조건(7일간 CPU p95<20%·네트워크<20%·메모리<20%)이 있고, 우리 300종목 2계층 실측 부하가 **코어 6.9%**라 걸릴 수 있다. 또 A1 무료는 홈 리전 한정(춘천 불가)이고 블록스토리지는 200GB 총량(부트 포함)이다.
- 저장: 25GB 디스크면 gz 0.54GB/일 → **약 45일** 보존 가능(프루닝 30일 권장), 30일치 16.3GB.
- **스트림별 복구 가능성(중요)**: ① **1분봉 = 복구 가능**(수집기가 REST 1분봉으로 채우는 경로가 이미 있고, 429 여유도 크다: 누적 98·당일 Δ0). 단 수집기 DB의 24시간 커버리지는 시장 순환 때문에 **중앙 313/1440분(21.7%)** 이라 공백을 메우려면 백필 호출이 필요하다. ② **5단 호가·체결 = 복구 불가**(이력 API 없음) — 공백이 곧 영구 미관측이다. 이것이 상주 호스트 필요성을 결정하는 유일한 축이다.

### 2.4 권고

1. **5분 회차 평가(동결 P1·P2)는 현행 유지** — 0원, 계측·원장 건강, 10분 연속이 필요 없다.
2. 호가 연속이 연구상 필요해지면 **예약 청크 1분 주기(수집 50초, 커버리지 83%)** 가 다음 단계다. 0원이고 새 예약 1개(사용자 승인)로 된다. 단 워밍업 1.3~3초를 빼면 실사용 47초/분이다.
3. **24시간 무공백 5단 호가·체결**이 필요해지면 상주 호스트가 유일한 경로다(월 6,750원 또는 무료 티어+유휴 회수 위험). 이 결정은 비용이 발생하므로 사용자 몫으로 남긴다.

## 3. 원장 분리 확인(5분 Shadow / 장시간 WS 연구)

| 원장 | 경로 | 스키마 | 손익 컬럼 | 행 |
|---|---|---|---|---|
| 5분 Shadow 실측 | `scheduled-actions/🔬-p1-p2-독립-shadow-전진/state/prospective_shadow.db` | `ledger`(표준 `entry_price/exit_price/realized_return`) | **있음** | 0 |
| 장시간 WS 연구(p55) | `research/.p55_ws/forward_ws.db` | `signals`(자체 `entry_buy_vwap/net_pct`) | 표준 컬럼 없음 | 3 |
| WS 특징 연구 v3(p56) | `research/.p56_track_a/ws_v3_ledger.db` | `ws_v3` | **손익 컬럼 자체 없음** | 1,812 |

- 5분 runner 코드는 두 연구 원장 파일명을 **전혀 참조하지 않는다**(`aggregation_refs` 0). 5분 원장에 `ws_%` 행 0건. → **합산 불가 구조 유지 확인**.

## 4. 검증 · 재현

```
python3 research/p57_track_a_infra.py       # 패치 생성·검증 → 전/후 스트레스 → 상한 실측 → 옵션 산술 → 아카이브/원장
python3 research/verify_p57_track_a.py      # 독립 검증 53검사
```

`verify_p57_track_a.py` → **53/53 PASS** (A 패치 10, B 변경전 8, C 스트레스 12, D 상한·수신 11, E 옵션 6, F 아카이브·원장 6). 검증은 JSON 을 믿지 않고 원자료에서 다시 계산하며, 패치는 **다시 적용해** 바이트 동일성을 확인한다.

## 5. 승인 요청 · 적용 절차

1. **[승인 필요] 예약 `check.sh` 교체**. 적용은 운영 폴더에서 다음 한 줄이면 되고, 결과 해시가 `ebdb7b8f…` 와 같아야 한다.
   ```
   cd <WORKSPACE> && git apply research/.p57_track_a/check_sh_flock.patch
   sha256sum scheduled-actions/🔬-p1-p2-독립-shadow-전진/check.sh   # ebdb7b8f… 기대
   ```
   - 적용 시점: tick 간격(5분) **직후**(직전 tick 종료 후)에 하는 것이 가장 안전하다. 적용 직후 `scheduled-action check scheduled-actions/🔬-p1-p2-독립-shadow-전진` 를 한 번 돌려 ① 새 `check_sha` 기록 ② `locked=1`·`lock_wait`·`tick_persisted=true` 확인을 권한다.
   - 적용 후 첫 예약 tick 의 `state/.run_telemetry.jsonl` 1줄과 `ticks.jsonl` 마지막 줄이 확인 지표다.
2. **[결정 필요] 예약 청크 1분 주기 수집**을 새 예약으로 만들지 — 0원이지만 새 예약 1개가 생기고, 50초/분 WS 를 계속 받는다(수집기 429 무관, WS 만).
3. **[결정 필요] 상주 호스트** 도입 여부(월 6,750원 또는 무료 티어) — 24시간 5단 호가·체결 연속이 필요할 때만.
4. **[결정 필요] 14일 아카이브 자동 적재**를 어디서 돌릴지(새 예약 vs 기존 액션 check 내 호출). 현재는 수동뿐이다.

---
### 부록 — 파일·해시

| 파일 | sha256 |
|---|---|
| 운영 `check.sh`(무변경) | `432e9419ee3f968be1f403cae674100e3673172d8496b9fd59f6a6d9db32fa0e` |
| 스테이징 본 `research/.p57_track_a/staged/check.sh` | `ebdb7b8feb6f227c03b4c2b211765075e030eb59b5aab841a34244388045797f` |
| 패치 `research/.p57_track_a/check_sh_flock.patch` | `27c0c96a5fdbc71abbb21a496c5ccc1cb786dbeb2c9599ee826a90404ed3917f` |
| 프로브 `research/.p57_track_a/ws5_probe.py` | 300종목 5단 호가·체결·1분봉 수신 실측기(읽기 전용, 쓰기는 자기 evidence) |
| 원자료 | `research/.p57_track_a/p57_*.json` · `evidence/` |
| 임시 프로브 액션 | `scheduled-actions/🧪-p57-환경프로브` 는 측정 후 **삭제**(등록 안 했음) |
