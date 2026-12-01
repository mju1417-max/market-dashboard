---
title: "제73차 — KR rotate 패치 운영 적용·프리시드·13:38 컷오프 규명·집계 정정"
---

# 제73차 보고서 — KR 운영 정상화 + GEN3/수집기 독립 감시 + 집계 정정

- 작성: 2026-11-23 (KST) · Pickle
- 대상 패키지: `research/.p73_inbox/HANDOFF_P73.md` (수령 SHA `4fbedff1…`), 패치 `d4999868c46a150c1ddd5b1bfc930f84211e00c24ddeabf89e3109790b2c8e65`
- 백데이터: `research/evaluation_summaries/gpt_73rd_bundle_20261123.json`
- 독립 검증: `research/test_results/verify_p73_20261123.json` (31개 검사 · **31/31 PASS**)
- 감사 ZIP: `research/.p73_work/p73_audit_package_20261123.zip`
- 경계: **동결 전략(`P1/P2`·`KR_S16`·`KR_VCP`·`US_WAVE_RANK`·`US_GEN16`)·실거래·자동주문 무변경.** 패치 파일은 `production_connected.py`·`research_universe.py` 2개뿐.

---

## 0. 한눈에 (최우선)

### 0-1. KR 운영 정상화 — **원인 제거 완료, 백필은 진행 중**

| 항목 | 결과 |
|---|---|
| `Errno 30` 소멸 | **예.** 패치 후 KR `rotate` **8회 연속 `ok`**, 오류 0회 (전부 예약과 같은 `research=ro` 샌드박스 실행) |
| KR 저장 위치 | `research/reports/`(읽기전용) → `state/universe_cache/`(쓰기가능). UP·US 도 같은 경로로 **18:38·18:40 에 실제 생성 성공** |
| 첫 회차 예산 초과 방지 | KR 150종목 기준본 프리시드(빌드 12.15초 → rotate 예산 11초 초과 위험 제거) |
| KR 패널 백필 | **진행 중.** `research_panel` KR 106,907 → **112,408행**, 최신 봉 11-20 14:19 → **11-23 11:44**. 회차당 2,299~3,202행 적재 |
| KR 단계 순환 | 아직 **`next_stage=rotate` 고정**. `ingest_partial` 이면 rotate 를 이어가는 기존 설계대로이며, 백필이 끝나야 `shadow_sync` 로 넘어간다. **KR shadow 4단계는 아직 실측 전(미완).** |

> 한 줄: **막혀 있던 KR rotate 가 뚫렸고 데이터가 실제로 들어오기 시작했다. 다만 11-20~11-23 백필이 남아 KR 은 아직 rotate 에 머문다.**

### 0-2. 3시장 실제 전진평가 최신 상태 (기준: 공개 `status.json` 2026-11-23 **18:45:03 KST**)

| 트랙 | 시장 | 신호 | 체결 | 미체결 | 청산 | 승/패 | 승률 | 평균손익(비용차감) | 누적 | 진행 중 |
|---|---|---|---|---|---|---|---|---|---|---|
| `UPBIT_GEN3` | UP | 549 | 521 | 26 | 505 | 226/279 | 44.8% | **-0.134%** | -67.6% | 16 |
| `UP_ZVOL_GATE` | UP | 50 | 50 | 0 | 50 | 19/31 | 38.0% | **-0.331%** | -16.5% | 0 |
| `UPBIT_GEN2` | UP | 0 | 0 | 0 | 0 | – | – | – | – | 0 |
| `KR_S16` | KR | 332 | **3** | **320** | **0** | – | – | – | 0.0% | 3 |
| `KR_VCP` | KR | 2 | 2 | 0 | **0** | – | – | – | – | 2 |
| `US_GEN16` | US | 34 | 31 | 3 | 31 | 13/18 | 41.9% | **-0.139%** | -4.3% | 0 |
| `US_WAVE_RANK` | US | 2 | 2 | 0 | 2 | 1/1 | 50.0% | **+1.943%** | +3.9% | 0 |

- **표본이 있는 곳은 UP·US 뿐이고 둘 다 비용차감 후 마이너스**다. `+1.943%` 는 표본 2건이라 판단 근거가 못 된다.
- **KR 은 청산 0건**이다. `KR_S16` 은 신호 332건 중 320건이 미체결이라 전진평가 표본이 없다. **KR "성적"은 아직 존재하지 않는다.**
- 3시장 공통: `UP`/`US` 운영 shadow 원장(`prod_signals`)은 **수신 증명(`first_received_ts`)이 100% NULL** — 실시간 수신 증명률 **0%**. UP 67건은 `capture_class=late_observation`(staleness 최대 244,041초)으로, **실시간 신호가 아니라 소급 관측**이다. UP 49건 라벨 평균 -1.04%는 이 소급 표본이므로 전략 성과로 읽으면 안 된다.
- 호라이즌: 원장에 측정된 것은 **30·60·120분(2h)뿐**이고 **6h·24h·72h 는 어떤 원장·계획에도 없다**(미측정).

### 0-3. 제72차 수치 2건 정정

1. **13:38 컷오프** — 13:38:05 시점의 실제 `last_complete_cutoff(KR)` 은 **2026-11-23 15:30**(그 시각보다 **6,715초=111분55초 미래**)이었다. 값은 72차와 같지만, 72차가 붙인 **"세션 종료 후 봉"·"17시 이후 관측값의 소급"** 설명은 **틀렸다**. 15:30 은 **장중 봉의 날짜**에서 나온 세션종료 라벨이다. (§5)
2. **SQLite 신규 회차 13/14/15** — 셋은 **같은 정의의 서로 다른 스냅숏 시각**이었다. **17:59:04(백데이터 기록 시각) 기준 15개**, 현재(18:51:55) **23개**. 집계 오류가 아니라 **집계 종료 시각 미표기** 문제다. (§6)

---

## 1. KR 패치 적용 — 절차·SHA·백업·롤백

### 1-1. 사전 검증과 적용

| 단계 | 명령/결과 |
|---|---|
| 패치 SHA | `d4999868c46a150c1ddd5b1bfc930f84211e00c24ddeabf89e3109790b2c8e65` (HANDOFF 일치) |
| 원본 SHA 확인 | `production_connected.py` = `91d11ad75093a261…` ✅ / `research_universe.py` = `2676effcbab617fa…` ✅ (보고값과 일치) |
| 백업 | `research/.p73_work/backup/{production_connected.py.before, research_universe.py.before}` (원본 SHA 재확인 완료) |
| context 검증 | `git apply --check -p1` → 오류 0 |
| 격리 적용 | `research/.p73_work/iso/` 사본에 먼저 적용 → 결과 SHA 가 기대값과 **완전 일치** |
| 운영 적용 | `git apply -p1` clean → `py_compile` 통과 |
| 적용 후 SHA | `production_connected.py` = `96e4b90f6ee958…` ✅ / `research_universe.py` = `359d9e5e4b1f3…` ✅ |
| diff 규모 | 2개 파일 +62/-11 (HANDOFF 기재와 동일) |

### 1-2. 롤백 준비

- 스크립트: `research/.p73_work/rollback_p73_kr.sh` (+`--dry-run`)
- `--dry-run` 출력: 현재 SHA 2개 → 원본 SHA 2개 복원 예정 표시, **종료코드 0**
- 롤백은 **원본 두 파일만** 되돌린다. `knowledge.db`·`universe_cache`·`prod_universe_*.json`·예약 정의·전략/주문 코드는 손대지 않는다(스크립트에 명시).

### 1-3. KR 150종목 프리시드 (첫 회차 예산 보호)

| 항목 | 값 |
|---|---|
| 저장 | `scheduled-actions/🔬-자가발전-패턴-연구/state/universe_cache/universe_KR_150_20261120.json` |
| 생성 | 2026-11-23T18:29:56+09:00 (AI 턴, 쓰기가능 환경) |
| 컷오프 | **2026-11-23 15:30** (`1795415400`, 실행 시각보다 과거 — 미래 정보 0) |
| 빌드 소요 | **12.15초** ← rotate 예산 11초·하드 타임아웃 14초를 넘김. **프리시드가 없었으면 첫 회차가 예산에 걸렸을 것** |
| 규모 | 150종목 / 후보 3,086 / 제외(가격하한 11·봉부족 60), lookback 12일, 가격하한 1,000원 |
| 파일 SHA-256 | `ad14b78641953c881cdaceb3c0760ccc66189e6d757afca4b7bf2f6da7d66186` |
| 순서반영 SHA-256 | `7e0137aa5c71ac8e566f0dded440286c7f0d915f7768bd3923741bca8af2e93e` |
| 상위 60 순서반영 SHA | `4b29e24854c2b6bc52af993c87c1e115a53a8fb73705255abeb0e5bc8b5398b9` |
| 기존 운영 60종목 대비 | **집합 56/60 동일 · 4개 교체**(신규 `034730.KS`·`108490.KQ`·`271160.KQ`·`475630.KS`, 제외 `003490.KS`·`009830.KS`·`010120.KS`·`128940.KS`) · 순서까지 같은 위치는 13개(3일치 거래대금 변동으로 순위 재배열) |
| 150종목 목록 | 백데이터 `p1_kr_patch.preseed` 및 감사 ZIP `p73_preseed_report.json` 에 전문 수록 |

### 1-4. 패치 후 캐시 생성 실측 — **세 시장 모두 state/ 경로에서 성공**

| 파일 | 생성 시각 | 컷오프 | 종목 |
|---|---|---|---|
| `universe_KR_150_20261120.json` | 18:29:56 (프리시드) | 11-23 15:30 | 150 |
| `universe_US_150_20261120.json` | **18:38:06** (샌드박스 자동 생성) | 18:35:57 | 150 |
| `universe_UP_150_20261120.json` | **18:40:21** (샌드박스 자동 생성) | 18:35 | 150 |

→ 이전 코드라면 두 파일 모두 `research/reports/*.tmp` 쓰기에서 `Errno 30` 으로 죽었을 경로다. **쓰기 위치 교체가 실제로 작동함을 세 시장에서 확인**했다.

---

## 2. KR 운영 실측 — rotate 8회·백필 진행

### 2-1. 패치 전 오류 (원인 확정)

`knowledge.db` `prod_runs` · KR/rotate/error **4건, 전부 동일**:

| run_id | at | sec | detail |
|---|---|---|---|
| `R_20261123133752284955_KR_rotate_284` | 13:38:05 | 12.92 | `OSError: [Errno 30] ... <WORKSPACE>/research/reports/universe_KR_150_20261120.tmp` |
| `R_20261123153801964122_KR_rotate_964` | 15:38:12 | 10.30 | 동일 |
| `R_20261123163816774634_KR_rotate_774` | 16:38:29 | 12.66 | 동일 |
| `R_20261123170800509315_KR_rotate_509` | 17:08:22 | 22.31 | 동일 |

### 2-2. 패치 후 실행 (`prod_runs`, 전부 `status=ok`)

| at | status | engine | new_rows | panel_total | 비고 |
|---|---|---|---|---|---|
| 18:30:20 | ok | ingest_partial | 0 | 106,907 | 첫 적용 회차(수동 test) |
| 18:37:27 | ok | ingest_partial | 0 | 106,907 | |
| 18:39:07 | ok | ingest_partial | 0 | 106,907 | |
| 18:41:02 | ok | ingest_partial | 0 | 106,907 | |
| 18:42:50 | ok | ingest_partial | 0 | 106,907 | |
| 18:44:25 | ok | ingest_partial | 0 | 106,907 | |
| 18:46:23 | ok | ingest_partial | **2,299** | 109,206 | 주말 구간 통과, 월요일 봉 적재 시작 |
| 18:48:21 | ok | ingest_partial | **3,202** | 112,408 | |

- 회차 소요 12.9~16.3초(회차 전체 28초 상한 안), **오류 0**.
- 실행 환경: heartbeat 25회 전부 `research=ro` — **예약과 같은 읽기전용 샌드박스**에서 성공했다는 증거.
- 원장 영수증: `rotation_runs` `ROT_df5427ec20a1` 등 8행, `rotation_steps` 정상(1 preserve_prev ok / 2~5 skipped `ingest_partial` / 6 shadow_register ok / 7 failure_link ok).

### 2-3. KR 패널 백필 진행

| 시점 | KR 체크포인트 | KR 패널 행 | 최신 봉 |
|---|---|---|---|
| 패치 전 | 11-20 22:14 | 106,907 | 11-20 14:19 |
| 18:46:23 | — | 109,206 | 11-23 10:44 |
| 18:48:21 | **11-23 11:44** | **112,408** | **11-23 11:44** |
| 남은 구간 | 11-23 11:44 → 15:44 (약 4시간) | 예상 +4,000~5,000행 | 회차당 ~1시간 진행 → **3~4회 더** |

- 백필이 끝나면 `next_stage` 가 `rotate → shadow_sync` 로 넘어가고, 그 다음 KR 회차부터 `shadow_sync → shadow_scan → shadow_settle → shadow_evaluate` 가 순환한다.
- **정직하게**: 이번 창에서 KR shadow 4단계는 **한 번도 실행되지 않았다**(rotate 고정). 예약은 30분 간격으로 계속 돌므로 추가 조치 없이 자동으로 이어진다.

### 2-4. 관측된 부작용(정직 기록)

- 30초~1분 간격으로 수동 회차를 연속 실행했기 때문에 엔진 회차 4건이 `budget_stop`, `prod` JSON 1건 누락(`18:49:42 prod=None/None/None`)이 발생했다. **간격을 지키는 정규 예약(30분)에서는 재현되지 않는, 연속 실행 부하의 결과**다. 원장 오류(`rotation_errors`)·잠금 이벤트(`lock_events`·`rotation_busy`)는 0건.

---

## 3. 무영향 증명 — UP·US·동결 전략·주문

| 확인 | 근거 |
|---|---|
| UP 5단계 전부 정상 | 18:36:38 rotate ok · 18:38:36 shadow_sync ok · 18:40:25 shadow_scan ok(**late 67건**) · 18:42:02 shadow_settle ok(settled 45·censored 25) · 18:43:50 shadow_evaluate ok |
| US 정상 | 18:36:04 shadow_evaluate ok · rotate 6회 ok |
| UP cutoff gate 개선 | `state=open, source=replica_manifest, manifest_at=18:37:36`(이전엔 `source_direct/no_replica_manifest`) |
| 패치 범위 | `universe_symbols()` 에 `db_path` 인자 추가(저장 위치 결정) + `stage_shadow_scan` 시그니처, `save_universe` 원자쓰기 — **선정 규칙·컷오프 규칙·상위60 절단·동결·주문 로직 무변경** |
| 동결 전략 파일 무변경 | `forward_tracker_kr_s16.py`(11-20 23:00) · `forward_tracker_kr_vcp.py`(11-20 20:20) · `build_wave_template_us.py`(11-19 08:34) · `generation_rotation.py`(11-21 06:27) · `auto_researcher.py`(11-21 06:27) — **모두 패치 이전 mtime** |
| 실거래·자동주문 | 이번 작업에서 주문·포지션 변경 호출 0회 |

---

## 4. 시험 11/11 · 프리플라이트(GEN3·수집기)

### 4-1. 단위시험

```
PYTHONPATH=research/.p73_inbox python3 -m unittest discover -s research/.p73_inbox/tests -v
→ Ran 11 tests ... OK   (11/11 PASS, 0.010s)
```
HANDOFF 의 `TEST_RESULTS.txt` 와 동일 목록·동일 결과. 미래 컷오프(13:38) 탐지 시험 포함.

### 4-2. 실 DB 경로와 수집기 신선도

- 실제 수집기 1분봉 DB: **`scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db`** (194만행, `upbit_1m.replica.db` 는 복제본). HANDOFF 예시의 `📊-업비트-1분봉-수집` 폴더는 **존재하지 않는다**(그대로 쓰면 UNVERIFIED).
- `p73_ops_preflight.py --collector-db ... upbit_1m.db` 실행 결과
  - **실 DB `MAX(ts_utc)` = 2026-11-23 18:31 KST, 나이 295.7초 → `VERIFIED_FRESH`**
  - 같은 응답의 공개 `status.json.candle_to` = 18:25(게시 지연 247초) → **30분 캐시값**이며 GEN3 실패 조건으로 쓰지 않음(경고만) ✅ 의도대로 분리
- **주의(신규 발견)**: `candles_1m` 에 `ts_utc` 단독 인덱스가 없어( PK autoindex 가 `(market, ts_utc)` 선두) 도구의 `MAX(ts_utc)` 는 **194만행 전표 스캔**이다. 콜드 캐시에서 **23.3초**가 걸려 2.5초 시한을 넘고 `OperationalError: interrupted → UNVERIFIED` 가 됐다(같은 시각 3회 연속). 워밍 후에는 1.45초로 `VERIFIED_FRESH`. 시장별 `GROUP BY market` MAX 는 0.24초.
  → **단발 `UNVERIFIED` 를 "수집 중단"으로 읽으면 안 된다.** 실측 근거: `research/.p73_work/p73_collector_probe.json`(전표 23.3s vs 시장별 0.24s, 최신 봉 18:31).

### 4-3. GEN3 연속성 — 재생 12회 PASS / 실시간 2회(미달)

| 구분 | 결과 |
|---|---|
| **공개 커밋 재생** (17:05~18:30 발행본 18개) | **12개 고유 회차 연속 PASS**(12/12), 최소 스캔률 **92.05%**, 평균 92.44%, 최대 간격 438초 |
| **실시간 관측** (이 세션) | **2회**(18:30:04·18:35:05), 둘 다 ok → `INSUFFICIENT`(12회 미달) |
| 최신 게시 | 278/302 = **92.05%**, `day_seed.ok=true`, 무절단, `run_count 1120` |

- HANDOFF 지침대로 **재생과 실시간을 섞어 "12회 연속"이라고 말하지 않는다.** 실시간 12회는 앞으로 60분 이상 관측이 더 필요하다.
- 산출물: `research/.p73_work/p73_preflight.json`, `p73_gen3_history.json`(실시간), `p73_gen3_history_replay.json`+`p73_gen3_replay_report.json`(재생).

---

## 5. 13:38:05 시점 `last_complete_cutoff(KR)` 규명 (과업3)

### 5-1. 실측 재현 (읽기 전용, `research/.p73_work/p73_cutoff_1338.json`)

| 항목 | 값 |
|---|---|
| 13:38:05 시점 존재했던 마지막 KR 봉 | `max(ts_utc ≤ 13:38:05)` = **2026-11-23 13:38:00** |
| 그 봉으로 계산한 `last_complete_cutoff(KR)` | **2026-11-23 15:30:00** (epoch `1795415400`) |
| 관측 시각 대비 | **+6,715초(111분55초) 미래 라벨** |
| 민감도(±90초) | 13:36:27 / 13:37:21 / 13:38:32 / 13:39:35 어느 쪽이어도 **15:30 동일** |
| 장중 봉 존재 | 11-23 09시 89,343 · 10시 114,018 · 11시 107,243 · 12시 90,008 · 13시 44,899봉(3,000여 종목) — **정상 장중** |
| 캐시(11-20 22:24 생성) 컷오프 | 2026-11-20 15:30 (`1795156200`) |
| 차이 / 재사용 조건 | **259,200초(3일) / `< 86,400초` 불만족 → 재빌드 → `save_universe` 쓰기 시도 → Errno 30** |

**논리 교차검증(현재 DB 상태와 무관하게 성립)**: `save_universe` 까지 도달했다는 것은 `|cur − 11-20 15:30| ≥ 86,400` 을 뜻한다. KR 세션 라벨은 마지막 봉 날짜의 15:30 이므로 11-21 15:30 이후여야 하고, 11-21·11-22 는 주말(봉 없음)이므로 **cur = 11-23 15:30** 으로 유일하게 결정된다.

### 5-2. 제72차 표현 정정

| 72차 표현 | 사실 |
|---|---|
| "월요일 장중 봉이 들어온 뒤 첫 KR rotate(13:38)에서 컷오프가 11-23 15:30 으로 뛰었고**(세션 종료 후 봉)**" | **장 마감(15:30) 뒤 봉이 아니다.** 13:38 은 장중이고, 15:30 은 **장중 봉의 날짜**로 만들어진 **세션종료 라벨**이다. 컷오프 값 자체(15:30)는 맞지만 **인과 설명이 틀렸다.** |
| "15:30 은 17:43 관측값이므로 13:38 의 실제 컷오프로 소급할 수 없다"(HANDOFF 지적) | **지적대로 소급 근거는 제시되지 않았다.** 이번에 시점을 고정해 다시 계산했고, 결과적으로 **13:38 시점에도 15:30** 이었음이 확인됐다(단, 위와 같이 **미래 라벨**). |
| 원인 표기 | 저장 위치 오류가 **1차 원인**이고, 컷오프 미래 라벨은 **재빌드를 촉발한 조건**이다. 두 과제는 분리해 기록한다(아래 5-3). |

### 5-3. 남는 결함(수정하지 않음, 보고만)

- `last_complete_cutoff(KR/US)` 는 **세션이 끝나지 않았는데도 그날 15:30/16:00 라벨**을 돌려준다. 이번에는 라벨이 쓰기 경로만 결정해 피해가 없었지만, **컷오프가 결정 시각보다 미래인 행을 인과 위반으로 차단하는 가드가 없다.** 72차 패치는 이 부분을 건드리지 않았다(HANDOFF §2 "컷오프가 결정 시각을 넘는 경우 차단" 은 **미적용 과제**).

---

## 6. SQLite 신규 회차 13/14/15 집계 정정 (과업4)

### 6-1. 원인 규명 — 같은 정의, 다른 스냅숏

정의: `rounds` 테이블에서 `round_at ≥ 16:35` 이고 **`evaluated_at ≤ T`** 인 행 수(첫 신규 회차의 평가시각이 16:41:49 → 이름의 `1641`).

| 스냅숏 T | 회차 수 | 마지막 포함 회차 |
|---|---|---|
| 17:47:28 (17:45 평가 직후) | **13** | 17:45 |
| 17:52:44 (17:50 평가 직후) | **14** | 17:50 |
| **17:59:04 (제72차 백데이터 기록 시각)** | **15** | 17:55 |
| 18:51:55 (현재) | **23** | 18:40 |

- 72차 보고서 표(14)는 17:52~17:57 사이 값, 백데이터 `rounds_since_1641`(15)는 17:59 값, `verdict.p0_2_sqlite`(13)는 더 이른 시점 값이었다. **세 숫자는 각각 그 시각에는 옳았고, 한 문서 안에 섞여 신뢰를 떨어뜨렸다.**
- **통일 규칙(적용)**: 보고 시점을 명시하고 `evaluated_at ≤ T` 로 한 번만 센다.
  - **73차 기준값: 제72차 백데이터 시점(17:59:04) = 15회 / 이 보고 시점(18:51:55) = 23회.**
- 원장에서 직접 재계산(15)해 교차 확인했다.

### 6-2. 함께 확인한 사실

- 신규 회차 23건 전부 `candidates=0`, `signals=0`, `rejections` 0행 → **"신호가 나는 회차"는 여전히 미관측**(마지막 신호 11-22 23:05).
- 5분 격자 중 **rounds 행이 없는 슬롯 3개**(16:40·17:40·18:20) — 평가 지연으로 그 회차가 아예 평가되지 않았다(중복 tick 과 다른 현상). 시간당 실제 평가 회차는 12회 만점이 아니다.

---

## 7. 3시장 전진평가 상세 (HANDOFF §6 대응)

| 요구 항목 | 실측 / 판정 |
|---|---|
| 실제 고유 사건 수 | UP `UPBIT_GEN3` 549신호·505청산 / `UP_ZVOL_GATE` 50 / US `US_GEN16` 34·31청산 / KR `KR_S16` 332신호이나 **청산 0** |
| 데이터 수신증명률 | 운영 shadow 원장 `prod_signals` **75건 전부 `first_received_ts=NULL`** → **0%**. `shadow_signals`(엔진) 0행 |
| 체결가능 시각 | `entry_available_ts` 는 기록되나 **수신 증명이 없어** "그 시각에 실제로 체결 가능했다"는 증명 불가. UP 8건은 `staleness 2,120~5,120초`, 소급 67건은 59,181~244,041초 |
| 확정 2h | `horizon_*_20261120.json` 에 120분 결과 있음(UP ACCEL hold 8건 prec 0.50 net +0.80% / KR 10건 0.10 prec net -1.09% / US 11건 prec 0 net -1.19%) — **11-20 스냅숏의 소표본** |
| 확정 6h·24h·72h | **없음.** 원장에도 계획에도 측정이 없다(새로 만들어야 함) |
| 비용차감 경제성 | UP GEN3 **-0.134%/건**, UP ZVOL **-0.331%**, US GEN16 **-0.139%**, US WAVE +1.943%(n=2), KR 표본 없음 → **현재 비용차감 후 플러스 전략 없음** |

---

## 8. 미완·한계·다음 단계

1. **KR 백필 완료 후 4단계 순환 실측** — 남은 11-23 11:44~15:44 구간. 예약이 자동으로 이어간다(추가 조치 불필요). 완료 시 `next_stage` 가 `shadow_sync` 로 넘어간다.
2. **GEN3 실시간 12회** — 현재 2회. 재생 12회와 **분리 표기 유지**.
3. **컷오프 미래 라벨 가드** — 결정 시각보다 미래인 컷오프 행을 차단하는 규칙이 아직 없다(§5-3).
4. **수신 증명 0%** — `first_received_ts` 를 채우지 않으면 "실시간 신호"를 증명할 수 없다. `late_observation` 분류는 정상 작동 중이나, 원장의 `status='signal'` 표기와 섞여 오독 위험이 있다.
5. **KR `KR_S16` 미체결 320건** — 체결 모형/유니버스 문제로 전진평가 표본이 0. 별도 조사 필요.
6. **6h·24h·72h 호라이즌** — 측정 자체가 없다.
7. **수집기 인덱스** — `candles_1m(ts_utc)` 인덱스 부재로 프리플라이트가 간헐 `UNVERIFIED`. 인덱스 추가는 수집기 DB 스키마 변경이라 **이번 경계(동결·수집기 무변경) 밖** — 승인 필요 사항으로 남긴다.

---

## 9. 반환물

| 산출물 | 경로 |
|---|---|
| 보고서 | `research/reports/gpt_73rd_report_20261123.md` |
| 백데이터 | `research/evaluation_summaries/gpt_73rd_bundle_20261123.json` |
| 독립 검증 | `research/test_results/verify_p73_20261123.json` |
| 감사 ZIP | `research/.p73_work/p73_audit_package_20261123.zip` |
| 프리플라이트 | `research/.p73_work/p73_preflight.json`, `p73_gen3_history.json`, `p73_gen3_history_replay.json`, `p73_gen3_replay_report.json`, `p73_collector_probe.json` |
| 컷오프 규명 | `research/.p73_work/p73_cutoff_1338.json` (+ 재현 스크립트 `p73_cutoff_1338.py`) |
| 집계 정정 | `research/.p73_work/p73_rounds_reconcile.json` (+ `p73_rounds_reconcile.py`) |
| 프리시드 | `research/.p73_work/p73_preseed_report.json` (+ `p73_preseed_universe.py`) |
| 패치·백업·롤백 | `research/.p73_work/rollback_p73_kr.sh`, `research/.p73_work/backup/*.before`, 적용 diff |
| 운영 원본 함수 | `research/.p73_work/functions/{production_connected,research_universe}_applied.py` (수정본 함수 발췌) |

**독립 검증 결과: 31/31 PASS** (SHA·원장 재계산·시험·프리플라이트·집계·동결파일 무변경 포함).

## 10. 알림

| 시각(KST) | 메시지 | 결과 |
|---|---|---|
| 18:53:32 | `[변경적용 · KR rotate 저장경로 패치 운영 적용]` | 발송 성공(466자) |
| 18:53:32 | `[제73차 완료] KR 정상화 · GEN3/수집기 감시 · 13:38 컷오프 · 13/14/15 정정` | 발송 성공(856자) |

- 중복 가드: `research/.p73_work/telegram_sent.json` (`which`별 1회) — 재실행 시 `skipped: already_sent` 확인.
- 발송 스크립트: `research/notify_p73_20261123.py`.
