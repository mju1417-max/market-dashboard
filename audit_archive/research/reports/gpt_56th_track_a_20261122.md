# GPT 제56차 트랙A — SAVEPOINT · 실행충돌차단 · WS 시각정합 · 장기운영 구조

생성 2026-11-22T12:33:24+09:00 KST · 지시: GPT 「제56차 우선 개발 지시」 P0(2건)·P1(WS)·P4·P5(1·2·3·7·8)

산출: `research/p55_prospective_shadow_runner.py`(P0-1 수정) · `research/p56_check_wrapper_staging.sh` · `research/p56_ws_feature_v3.py` · `research/p56_track_a_ops.py` · `research/p56_p0_savepoint_tests.py` · `research/p56_p0_wrapper_stress.py`
검증: `research/verify_p56_track_a.py` → `research/test_results/verify_p56_track_a_20261122.json` **37/37 PASS** (0 FAIL)
원자료: `research/.p56_track_a/{p0_savepoint_fault_injection,p0_wrapper_stress,p1_ws_v3,p4_ops}.json` · `research/.p56_track_a/ws_v3_ledger.db` · 격리 테스트 DB `research/.p56_track_a/**`

> 이번 턴에 **바꾼 운영 파일은 하나**다. `p55_prospective_shadow_runner.py` 의 청산 경로(P0-1)만 고쳤고 백업은 `research/.bak_p56_pre_p0_20261122.py` 다. 수집기·동결 P1·P2·예산·D70c·모의투자·실거래·운영 원장·예약 `check.sh` 는 수정하지 않았다(해시·mtime 으로 증명). 새 예약·상주 등록 없음.

## 0. 첫 페이지 — P5 필수 수치

| # | 항목 | 결과 | 근거 |
|---|---|---|---|
| 1 | 다중 포지션 롤백 장애주입 | **반환 성공 수 = 영속 완전청산 수** (3포지션 중 1예외 → 2=2). 수정 전 백업본은 **반환 2 vs 영속 1** 로 결함 재현 | 장애주입 23/23 · 독립 재검증 10/10 |
| 2 | 실행 중복·잠금 | 동시 8개: **고유 출력 8/8 · 구간 겹침 0 · SQLite lock 오류 0 · 임시파일 잔여 0**. 수정 전 패턴은 DB 0행·lock 8회·출력 3/8 | 8동시 스트레스 + 독립 4동시 재검증 |
| 3 | WS 특징 시각 위반 | **3/250 → 0/250** (같은 250건 전수). 원 위반 3종목 = KRW-BLEND·KRW-ENS·KRW-ETC | v2 원본 산출물(수정 전) vs v3 250건 |
| 7 | 신규 미래 Shadow 거래 | **0건** · 실제 호가 완전 관측 **0건** · 진입 시도 0 · 신호 0 | 프로스펙티브 시작 2026-11-22T09:56:22 이후 ledger 0행 |
| 8 | 손실·429·CPU·저장량·무변경 | 누락 회차 **0** · 오류 tick **0** · 12분 초과 gap **0** · 429 **98→98 (Δ0)** · tick p50 **8.55s**·duty **4.09%** · live DB 100 KB · 56차 산출 2043 KB · 동결 param/code **3자 일치** | DB 실측·해시 |

## 1. P0-1 — 다중 포지션 청산 원장 무결성 (포지션별 SAVEPOINT)

### 1.1 무엇이 결함이었나

이전 `_process_exits()` 는 포지션 하나가 예외를 내면 `con.rollback()` 으로 **그 tick 의 모든 미커밋 변경**을 되돌렸다. 앞 포지션의 청산 성공은 사라지는데 반환값 `n` 에는 이미 더해져 있어, tick 은 `exits_filled=1` 을 기록하고 원장에는 청산이 없는 상태가 됐다. 백업본에 같은 시나리오를 넣어 **반환 2 / 영속 1** 로 재현했다(`X_legacy`).

### 1.2 수정

- 포지션마다 `SAVEPOINT exit_sp_<i>` → 성공 시 `RELEASE`, 실패 시 `ROLLBACK TO` + `RELEASE`.
- `ROLLBACK TO` 마저 실패하면(연결·트랜잭션 손상) 그때만 전체 `con.rollback()` 으로 폴백하고 `exit_txn_broken` 을 남긴다(조용히 넘기지 않는다).
- 성공 포지션의 `event_id` 를 모아, tick 이 `con.commit()` **후에** 원장을 재조회해 `exits_filled_persisted`·`exit_count_match` 를 새 컬럼으로 기록한다. 불일치면 tick 오류로 승격된다.
- 제55차 검증 계약과의 호환: 필수 컬럼·append-only 트리거·청산 부분체결 시나리오는 그대로다(컬럼은 superset 으로만 늘었다). 라이브 원장 트리거 12개 유지, integrity_check ok.
- 수정 범위: diff 4개 지점(EXTRA_COLUMNS · `_process_exits` · tick 청산 대조 · ticks 행), 변경 59줄. 검증이 hunk 범위를 확인한다.
- 원장 스키마: 위 2개 컬럼은 runner 의 기존 `ensure_columns`(ADD COLUMN 전용) 경로로 **운영 원장 `ticks` 에 추가**됐다. 기존 행은 수정·삭제되지 않았고(append-only 트리거 그대로), 이후 변화는 정상 tick append 뿐이다. `ledger`·`exit_fills` 등 다른 표는 스키마·행 모두 무변경이다.

### 1.3 장애주입 결과 (격리 DB `research/.p56_track_a/p0/`)

| 시나리오 | 결과 |
|---|---|
| ① 3포지션 중 B 예외(진입 전 / exit_fills INSERT 후 / ledger UPDATE 후 3종) | A·C 영속·B만 원자적 소거, **반환 2 = 영속 2**, B exit_fills 0행, exit_fills 합계 = 누적 청산수량 |
| ② 부분 청산 후 예외 | 부분 청산(4,000/10,000)만 영속, 잔량 6,000 유지, 실패 포지션 무변경·반환 0 |
| ③ 청산 원장 INSERT 후 예외 | exit_fills 고아 행 0, events 0, ledger 미청산 유지 |
| ④ 재실행 | 이미 닫힌 포지션 재청산 0, 남은 1건만 1회 청산, 포지션당 체결 1건(부분+전량은 2건) |
| ⑤ 크래시(`os._exit(9)`) | DB integrity ok. 릴리스된 A는 영속(중복 없음), B는 미적용 → 복구 실행이 B를 1회 청산 |
| ⑥ 회계 불변식 | `entry_qty = cum_exit_qty + remaining_qty` · `Σexit_fills.qty = cum_exit_qty` · `Σleg_pnl = cum_realized_pnl` · 청산행 잔량 0·matured · 미청산행 exit_price null 전부 통과(11회) |

### 1.4 라이브 적용 확인

수정 후 예약 tick 이 실제로 이 코드로 돌았다: `2026-11-22T12:22:25+09:00, 2026-11-22T12:27:24+09:00, 2026-11-22T12:32:31+09:00`(scheduled, errors `[]`). 현재 미청산 포지션이 0건이라 청산 단계 자체가 실행되지 않아 `exits_filled_persisted` 는 null 이다 — 포지션이 있는 tick 에서만 채워지고, 그때는 커밋 후 재조회로 반환 수와 대조한다.

## 2. P0-2 — 예약 실행 충돌 차단 (연구 스테이징, 실제 예약 미적용)

### 2.1 래퍼 설계 `research/p56_check_wrapper_staging.sh`

- `flock -w 60 state/.run.lock` 으로 **tick 전체를 직렬화**(동시 실행은 대기).
- `mktemp` 로 실행별 고유 stdout·로그회전 임시파일. 고정 `.tick_stdout.json`·`runner.log.tmp` 를 쓰지 않는다.
- 로그 회전은 고유 임시파일에 쓴 뒤 `mv`(rename) 로 원자 교체. `trap` 으로 임시파일 정리.
- 실행별 텔레메트리(`.run_telemetry.jsonl`): pid·대기초·시작/종료·rc·출력파일명.

### 2.2 동시 실행 스트레스 (스텁 runner, `8`동시, 실행 0.45s 간격 유지)

| 구분 | 고유 출력 | 구간 겹침 | DB 쓰기 | lock 오류 | 임시파일 잔여 |
|---|---|---|---|---|---|
| **flock + mktemp** | 8/8 | **0** | **8행** | **0** | **0** |
| 수정 전 패턴(고정 이름·잠금 없음) | 3/8 | 7쌍 | 0행 | 8 | 고정 `.tick_stdout.json` 남음 |

대기 시간 0~4초로 직렬화가 실제로 일어났고, 손상된 JSON 줄 0, 텔레메트리 8줄. 독립 4동시 재검증도 겹침 0·DB 4행으로 통과했다. **실제 `check.sh` 는 그대로**(해시 `432e9419ee3f968b`, mtime 11:14:57).

### 2.3 run_source: 기록값과 위상 추정값 분리

- **기록값**(runner 가 `ticks.run_source` 에 직접 기록): 24행 — {"manual_check": 5, "scheduled": 19}
- **추정값**(기록 없던 이전 tick, 예약 5분 그리드 ±2분 + 같은 회차 재평가 여부): 34행 — {"est:scheduled": 23, "est:manual_or_validation": 11}
- 한계(숨기지 않음): 기록값은 그대로 신뢰한다. 기록이 없는 구간의 추정은 '예약 위상 ±2분' 기준이며, 예약 실행 직후 손으로 돌린 check 도 scheduled 로 보일 수 있어 ±1~2건 오차가 가능하다. runner 가 기록을 시작한 뒤로는 추정을 쓰지 않는다.
- 추정 행마다 `why`·`confidence` 를 남겼다(`p4_ops.json` → `run_source.rows`). runner 가 기록을 시작한 뒤로는 추정을 쓰지 않는다.

## 3. P1-WS — 특징 시각 정합성 (신규 연구버전 `ws_300_v3`)

동결 P1·P2(파라미터·게이트·예산·청산)는 **무변경**이다. 입력 봉 선택 규칙만 고친 새 버전이며 원장도 분리했다. 비교는 v2 와 **같은 250건**(5회차 × 76종목, 11:35~11:39 회차)이다.

### 3.1 위반 → 해결

| 규칙 | 위반 종목 | 특징 참조 위반 |
|---|---|---|
| 수정 전(v2, 11:39 실측 원본) | **3/250** (KRW-BLEND, KRW-ENS, KRW-ETC) | 75개 특징 플래그 |
| 수정 후(v3) | **0/250** | **0** |

- 전수 판정: 250건의 **모든 특징 입력 봉**을 봉 단위로 열거하고, 수집기 봉은 `bar_receipts.received_at`, WS 봉은 마감 확인시각(`close_detected_at`)으로 `<= decision_at` 을 개별 검사했다. 수신기록이 없는 구간 봉은 위반으로 세지 않고 따로 셌으나, **특징이 실제로 참조한 그런 봉은 0개**다(감사 밖 시드 봉 208531개는 모두 판단보다 최소 31.6시간 이상 오래된 봉).
- 필터가 실제로 값을 바꿨다: 특징이 달라진 비교 **85건**, 신호(규칙점수·게이트)가 달라진 **25건**, 판단시각 이후 도착으로 배제한 시드 봉 **9775개**. 원 위반 3종목은 특징 최대차 BLEND 1.68e6 · ENS 3.51e6 · ETC 4.78e6(거래대금·거래량 스케일)로, 그 봉에 실제로 의존하고 있었다.
- **주의(정직)**: 같은 250건을 *지금* DB로 다시 계산하면 수정 전 규칙의 위반은 52/250 다. 11:39 이후 수집기가 판단시각보다 늦게 백필한 봉이 시드에 섞여 들어오기 때문이다(그래서 v2 당시 3건이 지금은 52건). v3 의 필터는 이 사후 백필분까지 배제하므로, **수정 전 규칙의 실제 누설은 3건보다 넓다**.

### 3.2 나머지 요구

- **부분봉/확정봉 분리**: WS 봉은 다음 봉 첫 메시지(롤오버)로 마감이 확인된 것만 확정봉으로 인정한다. `close_detected_at` 이 없거나 봉 마감 이전이면 부분봉으로 분류해 입력에서 제외하고 카운트한다(합성 봉 시험: final 1 / incomplete 2 분류 확인). 저장된 v2 원본은 345봉 전부 확정봉이었다.
- **3시간 시드와 2일 시드 차이 제거**: 시드·수신기록 창을 `SEED_S = BAR_LOOKBACK_S = 2일` 로 통일했다(3h·4h·24h 창 없음). 3h 창은 (a) 수신기록 없는 봉의 보수 상한 (b) 3h vs 2일 비교 함수에만 남아 있다. 실측: 11:35~11:39 회차에서는 3h 창도 UTC 일 시작(09:00 KST)을 덮어 차이 0. **12:00 KST 이후**(12:15 회차, 103종목)에는 일내 특징이 27종목에서 달라졌다(최대 0.436, f_intraday_pos/f_dist_day_low). 규칙점수 차 0·게이트 반전 0 — 이번 표본에선 신호가 뒤집히진 않았지만 시드 불일치는 실재한다.
- **판단시각 가용성 정책**: as_of 봉이 판단시각에 손에 없으면 그 종목은 **이전 가용 봉 기준**으로 후퇴하고 차단 표시를 남긴다. 이번 250건은 as_of 봉을 WS 로 확보해 후퇴 0건(차단 0)이었고, 규칙 자체는 살아 있다(합성 시험으로 동작 확인).
- **원장 분리**: `research/.p56_track_a/ws_v3_ledger.db` · `ws_300_v3` · `data_provenance='ws_feature_research_v3'` · append-only 트리거. 손익 컬럼(entry_price/exit_price/realized_return)이 **없어** 5분 Shadow 실적과 합산 불가. 5분 원장에는 ws_행 0건.

## 4. P4 — 장기 검증 운영 구조

| 축 | 예약 분할(현행) | 별도 상주 호스트 |
|---|---|---|
| 비용 | 0원/일(AI 호출 0, 무과금 check.sh) | 월 호스트비(무료 플랜 밖 현금 지출) |
| 연속성 | 5분 tick, 실행 사이 프로세스 없음 | 연속 WS 수신 가능 |
| 재시작 누락 | 스케줄러 정지 시 tick 공백, `tick_gap_min`>12분이면 watchdog 경보 | 프로세스/호스트 재시작 구간 손실 |
| 보존 | append-only SQLite + 미러 + 14일 아카이브 | 디스크·백업·프루닝 책임 |

- 근거: 이 환경의 백그라운드 상주는 셸 종료 후 약 4초 내 중단(55차 실측) → 24h 상주는 예약 분할 또는 외부 호스트만 가능.
- 현재 실측 연속성: tick 58개, 누락 회차 0, 12분 초과 gap 0, 오류 tick 0.
- **14일 아카이브**: **구축 완료**(`archive_14d.db` events 3·event_features 27·quote_snapshots 64·fills 6·rejections 2, 마지막 적재 2026-11-22T10:56:23) / **자동 적재 미가동**(예약 액션 참조 0건, 파일 mtime = 마지막 수동 구축 시각 2026-11-22T10:56:23). 즉 지금은 수동 스크립트를 돌려야만 늘어난다.
- 권고: 단기에는 예약 분할 유지 + (승인 후) flock/mktemp 래퍼로 check.sh 교체. 호가 연속 수집이 필요해지는 시점에 상주 호스트 비용을 사용자에게 제시한다.

## 5. P5-7 · P5-8 실측

### 5.1 신규 미래 Shadow 거래·호가 관측 (P5-7)

- 프로스펙티브 시작 `2026-11-22T09:56:22` 이후 **신규 Shadow 거래 0건**, 완전 청산 0건, 진입 시도 0, 신호 0.
- **실제 호가 완전 관측 0건** — 5분 경로는 진입·청산 후보가 없으면 WS 호가를 구독하지 않는다(ws_orderbooks 0 · ws_messages 0 · live_quote_symbols 0 · 청산 호가평가 0). 호가 관측은 별도 WS 2tier 연구 경로에서만 존재한다.
- 왜 0건인가: 누적 특징행 1888개(회차당 약 33개, 유니버스 172종목)를 계산했지만 동결 규칙점수 후보(rule ≥ 1.0)는 **0건**이고, 구조 게이트 통과만 1740건이다. 즉 신호가 없어 진입도 청산도 없다(오류가 아니라 임계 미달).

### 5.2 손실·429·CPU·저장량·운영 무변경 (P5-8)

- 데이터 손실: 평가 회차 33(프로스펙티브 시작 이후 5분 회차 32 + 시작 직전 회차 포함)·누락 0·중복 0 · tick gap 최대 5.62분(>12분 0) · 오류 tick 0.
- 429: 수집기 누적 **98**(직전 tick 대비 Δ0, tick delta 합 0) — 이번 작업에서 외부 호출은 수집기 읽기 전용뿐이다.
- CPU: 프로덕션 tick p50 **8.55s**·평균 6.60s·max 23.49s(상한 22s, timeout 26s), duty **4.09%**. 격리 tick 1회 wall 11.7s·cpu 5.27s(want_ws=False, 쓰기는 .p56_track_a 안).
- 저장량: live DB 100 KB(WAL 0 KB)·미러 96 KB·아카이브 120 KB·56차 산출 전체 2043 KB. research 전체 7.73 GB(기존 백업·원장 포함).
- **운영 무변경 증명**: 동결 파라미터 `P1 94fc4b1b5f8b…`·`P2 d5e5e3dece66…` 가 원장 meta 와 일치, 동결 코드 sha `3eb0854ca54424de` 일치. 수집기 check.sh(`22f2cdb885497678`, mtime 06:04)·analyze_1m.py·frozen_prototypes.json·p54 코드·예약 check.sh(`432e9419ee3f968b`, mtime 11:14) 모두 **mtime 이 이 작업 시작(12:11) 이전** = 이번 턴에 쓰지 않았다. 유일한 스키마 변경은 위 P0-1 의 `ticks` ADD COLUMN 2개(기존 행 무변경)다.

## 6. 검증 · 재현

`python3 research/verify_p56_track_a.py` → **37/37 PASS** (A_p0_1 10/10, B_p0_2 7/7, C_ws 10/10, D_ops 10/10)

재현 순서:
```
python3 research/p56_p0_savepoint_tests.py        # P0-1 장애주입 23검사
python3 research/p56_p0_wrapper_stress.py         # P0-2 8동시 스트레스 + 수정 전 대조
python3 research/p56_ws_feature_v3.py --from-raw  # WS 250건 전수(네트워크 0)
python3 research/p56_track_a_ops.py               # P4·P5 실측(읽기 전용)
python3 research/verify_p56_track_a.py            # 독립 검증 37검사
```

## 7. 승인 요청 · 다음 단계

1. **[승인 필요] 예약 `check.sh` 교체**: 이번 턴은 스테이징 래퍼만 만들고 실제 예약 파일은 건드리지 않았다. 교체 시 `flock`·`mktemp`·텔레메트리가 라이브에 적용된다(동시 실행 시 뒤 실행이 최대 60초 대기).
2. **[결정 필요] WS 연구버전의 2일 시드 통일을 5분 라이브 경로에도 적용할지**: 현재 5분 runner 는 수신기록 감사를 `max(C-4h, 일 시작)` 으로 하고 특징 창은 2일이다. v3 는 2일로 통일했지만, 5분 경로를 바꾸는 것은 동결 실행 경로 수정이라 이번 턴에 하지 않았다(영향: 감사 범위 확대, 계산량 소폭 증가).
3. **[정직한 관찰] 동결 P1·P2 는 2시간 30분간 규칙 후보 0건**이다. 게이트(구조)는 통과하지만 규칙점수 임계를 넘는 종목이 없다. 장애는 아니지만, 이 속도면 미래 Shadow 거래 표본이 매우 느리게 쌓인다 — 표본 확보 전략(감시 풀 확대·임계 재검토)은 동결 변경이라 사용자 결정이 필요하다.
4. 상주 호스트(월 비용) 도입 여부는 비용이 발생하므로 사용자 결정 사항으로 남긴다.

---

### 부록 — GPT 전달용 파일

- 소스: `research/p55_prospective_shadow_runner.py`(P0-1 수정, sha `7a4c648a96392e46`) · 백업 `research/.bak_p56_pre_p0_20261122.py`(sha `cc61c8edd65f119f`)
- 래퍼: `research/p56_check_wrapper_staging.sh`(sha `40c1aee90a705790`)
- WS v3: `research/p56_ws_feature_v3.py`(sha `17a7083e77c44597`)
- 실측 원본: `research/.p56_track_a/*.json` · `ws_v3_ledger.db` · `research/test_results/verify_p56_track_a_20261122.json`
