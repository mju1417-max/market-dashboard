---
title: "제69차 트랙A — SQLite 백업중단 교정·GEN3 사전검증·UP prod 준비·건강점검 분리"
kind: report
date: 2026-11-23
---

# 제69차 트랙A 독립 보고서

- 작성 기준: **2026-11-23 13:00~13:48 KST** (실측 시각은 항목별 표기)
- 범위: GPT 제69차 지시 **1항(SQLite 교정) · 2항(GEN3 사전검증) · 4항(UP 자가발전 연결 준비) · 5항(건강점검 부하·분리)** 및 **6항 완료 기준 1·2·3·6·7**
- 경계: 운영 러너·`forward_tracker.py`·예약 액션·`check.sh`·`knowledge.db`·모의투자·실거래 코드 **무변경**. 쓰기는 `research/.p69_track_a/` 안에서만. 신규 예약 등록·기존 예약 수정·GitHub push·자동매매 연결 없음.
- 회귀검증: `research/test_results/verify_p69_track_a_20261123.json` — **V01~V20 20/20 PASS**
- 백데이터: `research/evaluation_summaries/gpt_69th_track_a_20261123.json`
- 산출물: `research/p69_track_a_sqlite.py` · `p69_track_a_gen3.py` · `p69_track_a_up.py` · `p69_track_a_healthcheck.py` · `verify_p69_track_a_20261123.py`

---

## 0. 결론 요약

1. **GPT 지적이 맞았다. 재현 성공.** Python 3.12.16 · sqlite3 3.46.1 에서 `Connection.backup()` 의 progress 콜백이 **1/2/True 를 반환해도 백업은 끝까지 진행**된다(40만행 78MB DB, 반환값별 3회 모두 **400,000행 전량 복사**, 예외 없음). 제68차 수정안의 "`return 1` 로 중단" 가정은 **거짓**이었고, 그 6.0초 측정은 중단된 시간이 아니라 그냥 복사 시간이었다.
2. **교정 완료(적용 대기).** 중단을 **예외(SnapshotTimeout)** 로만 하도록 바꾸고 `try/finally` 로 `.building`·`-wal`·`-shm`·`-journal` 정리를 보장했다. 짧은 상한(1.0초)과 **실제 15.0초 상한 둘 다**에서 강제 중단을 실측했다(1.07초/16.74초에 예외, 승격 0, 임시파일 잔여 0).
3. **장애 3종 시험 완료.** ⑴ 쓰기 경합: writer 가 커밋하는 동안 **온라인 스냅숏은 수렴하지 못한다**(연속 writer 20초·완만한 writer 120초 모두 상한에서 중단, 승격 0·잔여 0). ⑵ 장시간 잠금: `mode=ro` 읽기 실패 → 사다리 전체가 **29.0초 만에 DBReadError(fail-closed)**, 잠금 해제 후 같은 사다리가 정상(영수증 커버리지 1.0). ⑶ 백업 중 SIGKILL 3회: `.snapshot.db` **부분 승격 0**, 다음 회차가 잔여물(`.building`, `-journal`)을 청소하고 17.9초에 정상 완료·무결성 `ok`.
4. **302종목별 판단봉+영수증 검사로 교체.** `MAX(bar_ts)` 단독 증명을 없앴다. 실데이터에서 원본은 **121/121 = 1.000**, 복제본은 **121봉 전부 영수증 없음(0.000)** 으로 갈린다. 인위로 만든 **1종목 결손**(전체 MAX 는 신선)과 **20종목 15분 지연**(전체 MAX 는 신선)을 종목 단위로 검출했다. 대조: 현행 원본도 **155/302종목이 판단봉보다 뒤처져 있다**(p50 6분, 최대 7일=거래 없는 종목) — 그래서 90% 기준을 '302 전체'가 아니라 **'판단봉을 가진 종목 대비'** 로 두었다.
5. **35개 회귀시험 재실시·전부 동일.** 원본/수정안 각 35/35 PASS, 테스트 단위 차이 0, 원장 counts·exits·fills 동일, 강제회차(11-22 23:05) tick 진단(302/101/67/1/1)·신호 **완전 동일**. 실데이터 장애주입 4종(정상/90분 오래됨/복제본 영수증 정지/부분 결손)도 의도대로 갈렸다.
6. **원본 적용성·롤백 완료.** 실제 작업공간 원본에 `git apply --check` **rc=0**(파일 무변경), 격리 git 에서 적용본 SHA = `4ccfc2fe…`, 롤백 2경로 모두 원본 SHA `2629233f…` 복원. 원본 무변경 확인.
7. **GEN3 조건부 적용 패키지 완료.** 원본 `7644cecb…`(172,280B)·패치 `ac942230…`(9,604B)·적용본 `792c0d3e…`, `apply --check` 0(격리·실작업공간), 백업·자동롤백 셸, **12회·90% 스캔률 추적기**와 **정상 무신호/부분 스캔/시드 실패 3분류**, 중지 트리거를 만들고 합성 시퀀스로 동작 확인. **현재 라이브는 여전히 시드 실패**(13:39 run=1059, `day_seed.ok=false`, universe 0).
8. **UP prod 연결 준비 완료(원본 무변경).** 계획서의 `state/prod_state.json` 은 **없다** — 실제 상태는 `knowledge.db` 의 `prod_state` 표다. `GLOBAL/prod_markets` 행이 없어 코드 기본값 `["KR","US"]` 가 쓰이고 있고(UP prod 마지막 스캔 **62.8시간 전**), 적용 SQL·원복 SQL·백업 셸·**24시간 추적기**를 준비해 격리 시험(적용→원복, 17행 유지)까지 통과했다.
9. **건강점검 분리 실측.** 경량 확인은 **p50 0.048초 / p95 0.067초**(파일 tail·mtime 만, DB 쿼리 0건, 10항목), 정밀 점검은 **12.7~15.3초**(p66 15항목 위임, 같은 날 7.2초~80.7초 편차 관측). 고부하(2프로세스 I/O+CPU 30초)에서 경량 p50 0.044초·최대 0.915초, 정밀 p50 13.97초. **90분 전체 정지 감시는 공개 대시보드 JSON(HTTPS)만으로 판정 가능**함을 실측(현재 4.7분=OK, 90분 시뮬=STALE_ALERT).
10. **알림 규칙 검증.** 60분 중복 억제·3회 지속 승격·2회 PASS 복구·복구 후 무반복 — 합성 시퀀스 6/6 통과(실제 발송 없음).

---

## 1. 1항 SQLite — 백업 중단 결함 독립 재현·교정

### 1.1 독립 재현 (GPT 지적 검증)

운영 코드와 무관한 새 DB(400,000행·78MB, WAL)에서 `Connection.backup(pages=256, progress=cb, sleep=0.02)`. 콜백이 0.5초 뒤부터 값을 반환하거나 예외를 던진다.

| 사례 | 경과 | 콜백 호출 | 결과 행 | 예외 |
|---|---|---|---|---|
| 반환 0 고정 | 1.047s | 75 | **400,000** | — |
| **반환 1 고정** | 1.157s | 75 | **400,000** | **없음** |
| 반환 2 고정 | 1.206s | 75 | 400,000 | 없음 |
| 반환 True 고정 | 1.247s | 75 | 400,000 | 없음 |
| 0.5초 뒤 반환 1 | 1.013s | 75 | **400,000** | 없음 |
| 0.5초 뒤 **예외** | 0.792s | 55 | 0 (읽기 오류) | `TimeoutError` |

> **판정: 콜백 반환값은 무시되고, 예외만 중단시킨다.** 제68차 수정안이 "15초 상한에서 중단된다"고 한 근거는 성립하지 않는다(그 6.0초는 단순 복사 시간).

### 1.2 교정 내용 (`research/.p69_track_a/p69_sqlite_safe_ro.patch`)

| 항목 | 값 |
|---|---|
| 적용 대상 | `research/p55_prospective_shadow_runner.py` · sha `2629233f768af625…` · 135,465B |
| 수정안 | `research/.p69_track_a/p55_runner_fixed_p69.py` · 160,111B · sha `4ccfc2fec6ca72a8…` |
| 패치 | 31,638B · sha `4827c727fd6b6141…` · **7 hunk · +502 / −36** |
| `py_compile` | rc=0 |
| `immutable=1` | 코드에서 완전 제거(`immutable_left=false`) |
| `return 1` 중단 가정 | 제거(`return1_abort_left=false`) |

바뀐 지점 5개(계획서 1항 + 지시 1항만):

1. **`_snapshot_bounded` 예외 중단**: `SnapshotTimeout(sqlite3.OperationalError)` 을 콜백에서 던진다. `st["promoted"]` 플래그로 성공/실패를 구분해 `finally` 에서 실패 시 항상 `_tmp_cleanup`(본체·`-wal`·`-shm`·`-journal`), 시작 시에도 이전 회차 잔여물을 청소한다. 성공 시 `PRAGMA synchronous=FULL` → `fsync` → `os.replace` 로 승격.
2. **종목별 영수증 커버리지 `_symbol_coverage`**(신규): 판단봉 `ts_kst` 기준으로 `candles_1m` 종목 집합 ↔ `bar_receipts` 종목·수신시각을 **종목 단위로** 대조한다. 반환: `bars/both/bar_no_receipt/receipt_no_bar/missing/ratio` + 표본 종목 + `late_receipts`(판단시각 이후 수신) + `stale_symbols`(종목별 마지막 봉 지연, p50·max, 첫 12종목).
3. **소스 수용 판정**: `max(ts_kst)` 확인 **그리고** 판단봉 기준 영수증 비율 `ratio ≥ 0.50` 을 요구한다(원본 실측 1.000, 복제본 0.000). 0.98 미만이면 `receipts_cover_partial` 로 기록하고, 종목별 신호 차단은 기존 인과성 게이트가 계속 맡는다.
4. **tick 커버리지**: 302종목 패널(`.p52_shadow/track_b_panel.json`)을 읽어 tick 진단에 종목별 커버리지를 남긴다.
5. **차단 사유 분리**: 판단봉이 없으면 `data_stale:decision_bar_not_in_collector_db`, **봉은 있는데 영수증이 없을 때만** `data_incomplete:receipts_missing`. (68차 수정안은 이 둘이 뒤섞여 오래된 DB가 '영수증 결손'으로 보고됐다 — 이번에 고쳤다.)

### 1.3 15초 상한 강제 중단 실측

writer 가 0.2초마다 302종목을 커밋하는 292MB DB 사본(WAL)에서:

| 사례 | 상한 | 경과 | 결과 |
|---|---|---|---|
| 짧은 상한 | 1.0s | **1.07s** (콜백 75회) | `SnapshotTimeout`, 승격 0, 잔여 0 |
| **실제 상한** | **15.0s** | **16.74s** (콜백 11회) | `SnapshotTimeout`, 승격 0, 잔여 0 |
| 대조: writer 없음 | 120s | 4.57s | 완료 292,646,912B, `integrity_check=ok`, 잔여 0 |

> 상한 초과 폭은 최대 **1.74초**(콜백이 256페이지 단위로 불리므로 1청크 지연). 15초 예산에 이 오버슈트를 포함해 판단해야 한다.
> 이 두 사례 동안 writer 는 총 **1,208행(4커밋)** 을 커밋했다 — 즉 상한 구간에 쓰기가 진행 중이었고, 같은 DB·writer 없음 조건(4.57초)보다 3.6배 느려졌다. 다만 **"재시작 때문인지 I/O 경합 때문인지"는 이 실험으로 분리되지 않았다**(writer 초기화의 전체 스캔이 콜드 캐시에서 수십 초 걸리는 사례가 있었다). 연속 쓰기에서 수렴하지 못한다는 근거는 아래 1.4 의 경합 시험(24·37커밋 관측)이다. 실측 로그 원문: `research/.p69_track_a/snapshot_abort.log`.

### 1.4 장애 3종

| 시험 | 결과 |
|---|---|
| **쓰기 경합** | 연속 writer(**24커밋·7,248행**/20초): **20.44초에 상한 중단**, 승격 0, 잔여 0. 완만한 writer(**37커밋·11,174행**/120초): **120.64초에도 미수렴** → 상한 중단. writer 가 전혀 없을 때만 4~7초에 완료. 원본 DB 는 시험 후 `integrity_check=ok`·읽기 정상(단, 콜드 `count(*)` 가 51초 걸린 사례 — 이 볼륨의 콜드 읽기 특성) |
| **장시간 잠금**(`BEGIN EXCLUSIVE` 40초, rollback journal) | `mode=ro` 읽기 `database is locked`(2.0초) → 2초 예산 스냅숏 중단(3.0초, 콜백 1회) → **사다리 전체 29.02초 만에 DBReadError**(원본 실패·스냅숏 15초 상한·복제본 실패). 잠금 해제 후 같은 사다리 `ro`·커버리지 1.0 으로 정상. 잔여 0·무결성 `ok` |
| **백업 중 SIGKILL**(0.8/1.5/2.5초) | 3회 모두 `.snapshot.db` **승격 없음**(부분 파일이 소비자에게 노출되지 않음), 잔여물은 `.building`+`.building-journal` 2개(SIGKILL 은 finally 를 못 돌리므로 정상). **다음 회차가 잔여물을 청소하고 17.9초에 정상 완료**, `integrity_check=ok`, 잔여 0 |

### 1.5 302종목별 판단봉 + 영수증 (실데이터)

| 대상 | 판단봉 종목 | 영수증 있는 종목 | 비율 | 판정 | 사유 |
|---|---|---|---|---|---|
| 원본 `upbit_1m.db` | 121 | 121 | **1.0000** | 수용 | — |
| 복제본 `upbit_1m.replica.db` | 121 | 0 | **0.0000** | 거부 | `receipts_cover_low(0.000 < 0.50, 0/121)` |

- 쿼리 비용: 판단봉 종목 조회 **0.958초**, 영수증 조회 **0.018초**, 종목별 마지막 봉(deep) **0.781초**, 함수 전체 **1.49초**.
- **MAX 단독으로는 못 잡는 두 경우를 검출**: ⑴ 1종목만 영수증 삭제(전체 `max(bar_ts)` 는 신선) → `bar_no_receipt=1`, 그 종목 표본에 표시. ⑵ 20종목만 15분 지연(전체 `max(ts_kst)` 는 신선) → `stale_symbols=20`, 지연 종목 표본·p50 900초.
- **현행 원본도 155/302종목이 판단봉보다 뒤처져 있다**(p50 6분, 최대 7일 — KRW-ZIL·KRW-SOPH 는 거래 정지/저유동). 그래서 커버리지 비율의 분모를 '302 전체'가 아니라 **'그 봉을 가진 종목'** 으로 두었다. 302 전체를 90% 기준으로 잡으면 정상 상태에서도 매 회차 차단된다.

### 1.6 회귀·실데이터 장애주입

| 항목 | 결과 |
|---|---|
| 회귀 스위트 | 원본 **35/35**, 수정안 **35/35**, 테스트 단위 차이 **0** |
| 원장 | counts(ledger 5·rejections 1·exit_fills 5)·exits·fills **동일** |
| 강제회차 tick(11-22 23:05) | 진단 `[302, 101, 67, 1, 1, 0, 0, 0]` **양쪽 동일**, 신호·거부·회차 행 동일 |
| 실행시간 | 회귀 2.8초 → **8.6초**(종목별 커버리지 쿼리 추가분) |
| 실데이터 슬라이스(최근 8시간, 43,285봉) | 정상: universe 302·bars 64·rows 51·신호 0·커버리지 1.0 / 90분 오래됨: **`data_stale:decision_bar_not_in_collector_db`**, 신호 0 / 복제본: **`data_incomplete:receipts_missing`**(0/64) / 25% 종목 영수증 삭제: 커버리지 **0.750 `partial`**, 16종목 명시, tick 은 정상 평가하고 그 종목은 인과성 게이트에서 제외(`first_received_at=null`) |
| tick SIGKILL 3회 | 3회 모두 `integrity_check=ok`, 복구 tick rc=0, 중복 tick_id **0** |

### 1.7 적용성·SHA·롤백

| 항목 | 값 |
|---|---|
| 원본 `p55_prospective_shadow_runner.py` | sha `2629233f768af625987f557c4c5c9367ba2ee1b1f109d8eb901e062300a13010` · 135,465B (**68차 이후 불변**) |
| 실제 작업공간 `git apply --check` | **rc=0** (파일 무변경) |
| 격리 git `apply --check` → `apply` | rc=0 → rc=0, 적용본 sha `4ccfc2fe…` = 수정안, `py_compile` 0 |
| 롤백 ⑴ `git checkout --` | 원본 SHA 복원 ✔ |
| 롤백 ⑵ 백업 `cp` | 원본 SHA 복원 ✔ |
| 시험 후 원본 | **무변경 확인**(`2629233f…`) |

### 1.8 이번에 새로 드러난 사실 (설계에 영향)

1. **온라인 스냅숏은 쓰기가 계속되는 동안 수렴하지 않는다.** 완만한 writer(3초 간격)에서도 120초에 끝나지 않았다. 즉 ②번 경로(스냅숏)는 **writer 가 잠시 멈춘 구간에서만** 성공한다. ①`mode=ro` 가 실패할 때 ②로 넘어가는 사다리는 여전히 옳지만, "②가 항상 15초 안에 스냅숏을 준다"고 기대하면 안 된다 — **상한 초과 시 그 회차는 차단**이 정답이다.
2. **rollback journal 모드 DB 에서는 스냅숏 독자가 writer 를 막는다.** 복제본 파일을 그대로 쓰면(운영 DB 는 WAL) 이 차이가 생기므로, 시험 사본은 WAL 로 맞춰야 실제와 같다.
3. **장시간 잠금에서 사다리 전체가 29초를 쓴다.** 회차 예산(41~56초)의 절반 이상이다. 잠금이 감지되면 스냅숏(15초)을 건너뛰는 개선이 가능하지만, 지금은 fail-closed 안전을 우선해 그대로 두었다.
4. **이 볼륨의 콜드 캐시 읽기는 매우 느리다.** 292MB DB `count(*)` 가 콜드에서 **51초** 걸린 사례가 있었다(같은 쿼리 warm 1.1초). 68차의 "건강점검 127초"도 같은 성격으로 설명된다(정밀 점검 7.2초 ↔ 80.7초 편차 관측).

---

## 2. 2항 GEN3 조건부 적용 사전 검증 패키지

| 항목 | 값 |
|---|---|
| 운영 `research/forward_tracker.py` | sha `7644cecb8d42c82c…` · 172,280B · 2026-11-20 22:48:27 (**68차 기록과 동일**) |
| 패치 `research/.p66_track_a/gen3_day_seed_v1.patch` | 9,604B · sha `ac942230f0d50d8…` |
| 적용본 참조 | sha `792c0d3ee07964f7…` |
| 격리 git | `apply --check` **0** → `apply` **0** → SHA 일치 → `py_compile` **0** |
| 실제 작업공간 `apply --check` | **rc=0** (원본 무변경) |
| 롤백 스크립트 | `research/.p69_track_a/gen3/rollback_gen3.sh` — 격리에서 2경로(백업 지정 / 없으면 `git checkout`) 모두 원본 SHA 복원 |
| 설치 여부 판정 | 코드 서명(`def day_seed_maps(state, db, day0, since, deadline=None, clock=None)`)으로 판정 → **미설치** |

준비물:

- `apply_gen3.sh` — 원본 SHA 가 `7644cecb…` 가 아니면 즉시 중단, 백업(`forward_tracker.py.bak.p69.<UTC>`), `apply --check` → `apply` → 적용 후 SHA `792c0d3e…` 검증 실패 시 **자동 원복**, `py_compile` 실패 시 자동 원복. 마지막에 "12회 추적" 안내.
- `rollback_gen3.sh` — 백업 지정 또는 최신 백업 자동 선택, 없으면 `git checkout`, 원복 후 SHA 검증(실패 시 rc=8).
- `track_gen3_scans.py` — 관측할 때마다 `(run_count, last_run_at, universe, scanned, truncated, scan_ms, day_seed.ok/reason)` 를 자기 로그에 남기고(중복 run_count 무시), 마지막 **12관측**에 대해:
  - **스캔률 기준 90%** (`scanned/universe ≥ 0.90`) 판정
  - **3분류**: `seed_fail`(시드 실패=탐지 생략) · `partial`(<90%) · `no_signal`(≥90% 인데 신규 신호 0 = **정상 무신호**) · `ok_signal`
  - **즉시 중지 트리거**: `day_seed.ok=false` 연속 2회 · 스캔률 <0.5 연속 3회 · `scan_ms>5000` 연속 3회 (+보고서 트리거: 신호·체결·청산 불일치 1건, rc=124/예외 1회)
  - 종료코드 0=정상, 2=결함, 3=관측 부족
- 합성 시험: 4분류 전부 의도대로 분류, 5관측 합성 로그에서 세 트리거가 **동시에 발화**함을 확인.

**적용 후 12회 추적 절차(승인 시)**: 적용 → 5분 주기로 `track_gen3_scans.py` 를 12회 이상 실행(1시간+) → `verdict=PASS`(scan_rate_avg ≥0.90 & defect_runs=0)일 때만 유지. `DEFECT` 면 `rollback_gen3.sh` 즉시 실행.

**현재 라이브(패치 미적용)**: 13:39:53 run=1059, `day_seed.ok=false`("당일 고/저 집계 실패"), universe 0·scanned 0. 07:15(290/302)·07:35(14/302)·07:50·09:15·09:30·13:xx 모두 실패/부분 — **같은 원인 지속**.

---

## 3. 4항 UP 자가발전 단계적 연결 준비

### 3.1 먼저, 계획서 경로가 틀렸다

- 계획서: `scheduled-actions/🔬-자가발전-패턴-연구/state/prod_state.json` → **존재하지 않는다**.
- 실제: `state/knowledge.db` 의 **`prod_state(market, key, value, updated_at)`** 표. `production_connected.py:704,741` 이 이 표를 읽고 없으면 `["KR","US"]` 기본값을 쓴다.
- 현재 표: 17행, `GLOBAL` 에는 `market_cursor=US` 만 있고 **`prod_markets` 행 없음** → 코드 기본값 적용 중.

| 항목 | 값 |
|---|---|
| `knowledge.db` | 192,794,624B · sha `281a388a67a72a1d…` · mtime 13:38:26 |
| UP prod 마지막 스캔 | **2026-11-20 22:51:21** (62.8시간 전) · UP prod 실행 24시간 **0회** |
| KR·US prod 단계(24h) | KR rotate 4(ok 3·error 1)·scan 3·settle 4·evaluate 4 / US 유사 · `shadow_evaluations` **0행** |

### 3.2 준비물

| 파일 | 내용 |
|---|---|
| `up/backup_prod_state.sh` | 승인 시 실행: `knowledge.db` 전체 `sqlite backup` 사본 + `prod_state` JSON 덤프(sha 기록용) |
| `up/apply_up_prod.sql` | `INSERT … ('GLOBAL','prod_markets','["UP","KR","US"]') ON CONFLICT DO UPDATE` (1행, 코드 무변경) |
| `up/rollback_up_prod.sql` | `DELETE FROM prod_state WHERE market='GLOBAL' AND key='prod_markets'` → 코드 기본값 `["KR","US"]` 복귀 |
| `up/track_up_prod.py` | 읽기 전용 24시간 추적: 시장별·단계별 실행 횟수/`sec` p50·max/status 분포, 시장별 단계 지연, UP prod 실행 수, 회전 status(budget_stop 등), `shadow_evaluations` 이력, `prod_shadow` 상태, 자동 승격 금지 경계 확인 |

- **격리 시험**: `prod_state` 표만 복제한 작은 DB 에서 적용 → `["UP","KR","US"]` 확인 → 원복 → 행 수 17 유지·`prod_markets` 행 없음 확인. **apply_ok=True, rollback_ok=True**.
- **기대 효과(정직하게)**: 5단계×3시장=15회×30분 = 한 시장 완전 순환 **7.5시간**(KR·US 는 이미 그 주기, UP 이 1/3 몫을 차지). 24시간 추적에서 UP 단계 실행 수·회차 소요·예산 소진을 KR·US 와 나란히 비교해야 "기존 시장 작업 영향"을 판정할 수 있다.
- **경계**: 신규 전략 자동 승격 금지, 기존 등록 모델(PREREG 2건)의 연구용 전진평가만. `stage_shadow_evaluate` 가 `shadow_evaluations` 에 행을 남기지 않는 결함(68차 6항 #3)은 이번에도 **미수정**(운영 코드라 승인 필요) — 4항의 "평가 이력 저장" 요구와 같은 항목이다.

---

## 4. 5항 건강점검 부하·분리

### 4.1 분리 구조 (`research/p69_track_a_healthcheck.py`)

| 모드 | 하는 일 | 비용 | 판정 |
|---|---|---|---|
| `--light` (기본) | 하트비트 **마지막 줄만** tail, GEN3 `last_run_at`·`day_seed`·스캔률, 복제본 manifest, 대시보드 JSON, 자가발전 rotation (10항목, **DB 쿼리 0건**) | **p50 0.048초 · p95 0.067초**(n=20) | DEGRADED 1(실제 GEN3 시드 실패)·PASS 9 |
| `--precise` | 경량 + 기존 15항목 정밀 점검(`p66_track_a_healthcheck.py` 위임, 150초 타임아웃) | **12.7 / 14.3 / 15.3초**(3회), 같은 날 관측 7.2초~80.7초 | PASS 41·WARN 3·DEGRADED 6·INFO 4 |

### 4.2 평시·고부하

| 조건 | 경량 | 정밀 |
|---|---|---|
| 평시 | p50 **0.048s** / p95 **0.067s** / p99 0.067s (n=20) | 14.3s (n=1) · 고부하 포함 3회 12.7~15.3s |
| 고부하(292MB DB I/O + CPU 30초, 2프로세스) | p50 **0.044s** / **최대 0.915s**(n=10) | p50 13.97s / 최대 15.27s |
| 읽기 전용 쿼리 최대 소요 | `count(*)` **1.097s** · `max(ts_kst)` 0.574s · `group by market` 0.005s(웜) | 콜드 캐시에서는 51초 사례 관측 |

> 경량은 고부하에서도 **1초 미만**(디스크 포화 시 1회 0.915초 스파이크). 정밀은 14초대 — **5분 주기 감시로는 정밀만 5% 미만 점유**지만, 콜드 캐시·대용량 I/O 가 겹치면 80초까지 늘어난다. 그래서 **5분 주기는 경량만** 돌리고, 정밀은 30~60분 주기 또는 이상 징후 시에만 도는 구성이 맞다.

### 4.3 감시 중 수집기·GEN3 영향

하트비트 로그에서 **회차 소요(초)** 를 구간별로 비교(heavy=13:05~13:35 — 이번 작업의 대용량 복사·스냅숏·kill 시험 구간, quiet=11:30~12:20):

| 액션 | heavy 회차 | quiet 회차 | 간격 최대 |
|---|---|---|---|
| UP 수집기 | p50 **45.0초** / max **57.0초** | p50 45.5 / max 50.0 | 5.8분(주기 5분) |
| 전진검증(GEN3) | p50 **19.0초** / max **37.0초** | p50 17.0 / max 33.0 | 5.6분 |

- 대용량 I/O 구간에서 회차 소요가 **최대 +7~12%**, 회차 누락은 없었다(간격 최대 5.8분).
- GEN3 는 그 구간에 `day_seed` 실패로 **스캔 자체가 0** 이라 `scan_ms` 영향은 측정 불가(시드 실패가 먼저 고쳐져야 한다).
- `🔬-p1-p2` 는 `check_heartbeat.log` 가 없어 이 비교에서 빠졌다(경량 확인은 state mtime 사용).

### 4.4 90분 전체 정지 시 독립 외부 감시

| 경로 | 실측 |
|---|---|
| 공개 대시보드 JSON `https://mju1417-max.github.io/market-dashboard/data/status.json` | **HTTP 200, 17,870B**, `generated_at 13:39:55` → **4.7분 전 = OK** |
| 같은 판정기에 90분 지난 값 적용(시뮬) | **STALE_ALERT** |
| 판정 소요 | **0.14초** |
| 플랫폼 의존성 | 없음(순수 HTTPS GET) — 예약·액션 상태와 무관 |

> 3시장 액션이 동시에 멈춰도 대시보드 JSON 발행이 같이 멈추면 이 경로가 잡는다. 단 **외부 cron 등록은 하지 않았다**(승인 필요). 등록 위치는 무료 외부 cron 1개 또는 기기 밖 폴링으로, 둘 다 0원이다.

### 4.5 알림·중복 억제·복구 (합성 검증 6/6)

| 순간 | 기대 | 결과 |
|---|---|---|
| 첫 DEGRADED | 1건 | degraded ✔ |
| 10분 뒤 같은 원인 | 0건 | 억제 ✔ |
| 61분 뒤 같은 원인 | 재발송 | degraded ✔ |
| 3회 연속 지속 | 승격 1건 | persist ✔ |
| PASS 1회 | 0건 | ✔ |
| PASS 2회 | 복구 1건 | recovery ✔ |
| PASS 3회 | 0건 | ✔ |

규칙: 키 = (항목, 시장), 원인지문이 바뀌면 즉시 통지, WARN 은 일일 요약만, 저장 `state/last_alert.json`. **실제 발송은 하지 않았다**(로컬 outbox).

---

## 5. 승인 필요 운영 변경 목록 (실행 안 함)

| # | 우선 | 대상 | 변경 | 근거(실측) | 롤백 |
|---|---|---|---|---|---|
| 1 | **P0** | `research/p55_prospective_shadow_runner.py` | `p69_sqlite_safe_ro.patch` 적용 | `return 1` 중단 불가 재현, 복제본 영수증 0/121, 15초 상한 실측 | 원본 SHA `2629233f…` 복원(2경로 검증) |
| 2 | **P0** | `research/forward_tracker.py` | `gen3_day_seed_v1.patch` 적용 | 13:39 까지 `day_seed.ok=false` 지속 | `rollback_gen3.sh` (자동 원복 내장) |
| 3 | **P0** | `knowledge.db prod_state` | `GLOBAL/prod_markets=["UP","KR","US"]` 1행 | UP prod 62.8시간 정지 | `rollback_up_prod.sql` |
| 4 | P1 | 건강점검 예약 | 5분 = **경량**, 30~60분 = **정밀** | 경량 0.048초 / 정밀 14초(최대 80초) | 등록 해제 |
| 5 | P1 | 외부 감시 | 무료 외부 cron 1개가 대시보드 JSON 신선도 확인 | 90분 시뮬 STALE_ALERT | 해제 |
| 6 | P1 | 복제본 `bar_receipts` | 증분 동기화(현재 11-21 04:12 정지) | 복제본 영수증 0/121 | 다음 게시부터 |
| 7 | P2 | `stage_shadow_evaluate` | `shadow_evaluations` 에 판정 근거 기록 | 3시장 전부 0행 | 코드 원복 |

---

## 6. 산출물 SHA-256

| 파일 | 바이트 | SHA-256(앞 16) |
|---|---|---|
| `research/.p69_track_a/p69_sqlite_safe_ro.patch` | 31,638 | `4827c727fd6b6141` |
| `research/.p69_track_a/p55_runner_fixed_p69.py` | 160,111 | `4ccfc2fec6ca72a8` |
| `research/p69_track_a_sqlite.py` | — | (매니페스트 참조) |
| `research/p69_track_a_gen3.py` / `p69_track_a_up.py` / `p69_track_a_healthcheck.py` | — | (매니페스트 참조) |
| `research/.p69_track_a/gen3/{apply_gen3.sh, rollback_gen3.sh, track_gen3_scans.py}` | — | — |
| `research/.p69_track_a/up/{apply_up_prod.sql, rollback_up_prod.sql, backup_prod_state.sh, track_up_prod.py}` | — | — |
| 원자료 | `.p69_track_a/sqlite_results.json`, `gen3/gen3_results.json`, `up/up_results.json`, `hc/healthcheck_results.json` | — | — |

> 전체 SHA-256 은 `research/test_results/verify_p69_track_a_20261123.json` 의 `manifest` 에 있다(V19).

---

## 7. 미확인·한계 (과장 없이)

1. **수정안은 운영에 적용되지 않았다.** 실운영 p1-p2 회차에서의 확인은 승인 후 1회차 `db_read_health`·`blocking_reason` 으로 해야 한다.
2. **"잠금 시 스냅숏 15초 낭비"는 고치지 않았다.** fail-closed 안전을 우선했다(29초 소요 실측).
3. **쓰기 경합에서 스냅숏이 수렴하지 못하는 것은 이 환경의 실측**이다. SQLite 문서상 백업은 소스 변경 시 재시작하며, 이번 시험(연속·완만 writer 모두)이 그 동작과 일치한다.
4. **SIGKILL 은 반드시 잔여물을 남긴다.** 원자적 승격(`os.replace`)과 다음 회차 청소로 "부분 파일 사용"만 막았다.
5. **커버리지 임계 0.50 은 설계 선택**이다(원본 1.000 ↔ 복제본 0.000 을 가르는 값). 0.98 미만은 경고로 기록하고 종목별 게이트에 맡긴다.
6. **GEN3 패치의 실제 적용 후 12회 추적은 실행하지 않았다** — 적용 승인 전이므로. 추적기만 준비·시험했다.
7. **UP prod 24시간 추적은 baseline 만 확보**했다(연결 전 상태). 연결 후 `track_up_prod.py` 를 주기적으로 돌려야 한다.
8. **정밀 건강점검 시간은 캐시 상태에 크게 좌우된다**(7.2~80.7초). 5분 주기로는 부적합하다는 결론은 유지되지만, 평시 비용을 한 값으로 단정하지 않는다.
9. **GEN3 스캔 영향은 측정 불가** — 현재 시드 실패로 스캔이 0건이다.
10. **`🔬-p1-p2` 는 하트비트 로그가 없다.** 경량 확인은 state mtime 으로 대체했고, 정확한 회차 소요 비교에서는 빠졌다.
11. **계획서의 `prod_state.json` 경로는 존재하지 않는다**(3.1). 이번 보고는 실제 저장소(`knowledge.db.prod_state`) 기준이다.

---

## 8. 별도로 확인된 것 (작업 무관, 알아두실 사항)

1. **GEN3 는 지금도 매 회차 탐지를 생략하고 있다**(13:39 기준 run=1059, `day_seed.ok=false`). 패치 적용 전까지 업비트 전진 신호는 계속 0이다.
2. **정밀 건강점검 DEGRADED 6건**: HC03(GEN3 day_seed) · HC04(GEN3 연속 0종목 스캔) · HC09 UP prod 62.8시간·KR prod 마지막 07:38 · HC12 UP 수집기·p1-p2 check 실패. WARN 은 HC01(11:15~11:30 15분 공백) · HC07(`fetch_log` 행 불일치 1,919,478 vs 1,767,454) · HC15(정지감시 미등록).
3. **자가발전 24시간 회전**: `budget_stop 15` · `completed 1` · `ingest_partial 1` · `no_new_data 10` — UP 회전은 절반 이상이 예산 중단이다.
4. **`shadow_evaluations` 3시장 전부 0행** — 평가 판정 이력이 원장에 남지 않는 결함 지속.
5. **복제본 `bar_receipts` 는 11-21 04:12 에 멈춰 있다**(원본 32만행 vs 복제본 5,872행).
