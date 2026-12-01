# UPBIT_GEN3 전진 장부 초기화 사고 — 원인 규명·복원·재발 방지 가드

작성 2026-12-01 07:50 KST · 대상: `scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_gen3.json`

## 0. 요약

| 항목 | 결과 |
|---|---|
| 복원 | 청산 **2,598건** · 승 939 · 패 1,659 · 누적 **−1,227.6269%p** (사고 전 2,464 → 0 이던 것) |
| 항등식 | `reconcile_state` 7개 검사 전부 PASS (창+절단=누적, exit_reasons 합=n_closed, id 유일성, 아카이브 보존) |
| 원인 | 공유 state 마운트에서 장부의 **디렉터리 엔트리가 일시 소실**(트리거) + `load_state`가 "파일 없음"을 "신규 트랙"으로 취급하고 **무검증 저장**(코드 결함) |
| 가드 | `load_state` 자동복구 + `guarded_save`(급감·시작시각 리셋·미독 파일·과거흔적 대비 빈 저장 차단, `.lastgood` 롤링 백업, 저장 후 read-back 검증) — 단위 테스트 **19/19 PASS** |
| 공개 반영 | `monitor/latest.json`(커밋 `d1fc4052` 07:41 → 이후 `95967a71` 07:44 KST) GEN3 **2,598 / 939 / −1,227.627%p** 게시, `data/status.json` 합계 청산 154 → **2,754**(사고 전 2,614 수준 이상 회복) |
| 미복원 | 18:08:10~18:17:54(약 10분) 구간 신호 — 어떤 스냅숏에도 없음. 추정 0~3건(확정 불가) |

## 1. 복원 전/후 대조

| 구간 | 청산 | 승 | 패 | 누적 손익(%p) | open | pending | 근거 |
|---|---:|---:|---:|---:|---:|---:|---|
| 13:35 백업 `forward_trades_gen3.json.bak_p122cost_20261130T133518` | 2,402 | 880 | 1,522 | −1,070.0915 | 28 | 2 | 파일 |
| **13:35→18:08 복구분** | **+62** | +17 | +45 | **−61.1497** | 28→32 | 2→3 | 18:08:10 저장본(`.nfs2d46964b95407f6d00043a89`) − 백업 |
| 18:08 상태(= 사고 직전 마지막 정상본) | 2,464 | 897 | 1,567 | −1,131.2412 | 32 | 3 | 〃 |
| **18:08→18:17:54 정산분** | **+35** | +8 | +27 | **−40.0037** | 32→0 | 3→0 | open 32 + pending 3을 현행 규칙(`settle_open`/`fill_pending`)으로 1분봉 정산 (전부 "120분 만기") |
| **18:17:54 이후 병합** | **+99** | +34 | +65 | **−56.3813** | 2 | 0 | 사고 뒤 정상 회차가 기록한 101신호(id 00001~ 재부여, 원 id는 `reset_era_id`) |
| **최종(적용 결과)** | **2,598** | **939** | **1,659** | **−1,227.6269** | 2 | 0 | state 반영·`--reconcile` PASS |

- 합계 검산: 2,402+62+35+99 = 2,598 · 승 880+17+8+34 = 939 · 패 1,522+45+27+65 = 1,659.
- 손익 검산: −1,070.0915 −61.1497 −40.0037 −56.3813 = **−1,227.6262**. 실제 장부 −1,227.6269 와 0.0007%p 차이는 행별 반올림(0.001 단위) 누적이다.
- 18:17 이전 신호 수: 13:35 2,542 → 18:08 2,610 (+68), entries 2,430 → 2,496 (+66), no_fill 110 → 111 (+1).
- 13:35 시점 이후 신규분이 早 보고서의 "약 34건"이 아니라 **62건**인 이유: 33분 더 최신인 18:08:10 저장본이 `.nfs` 잔재로 남아 있었다.
- 창(보존 600건) + 절단 아카이브(2,109행) 회계: `settled_dropped_n 2,019`, `no_fill_dropped_n 90`, `n_closed = 창 확정 579 + 2,019` 로 닫힘.

## 2. 원인 규명

### 2.1 트리거 — 공유 state 마운트에서 장부 엔트리가 사라졌다

| 시각(KST) | 관측 | 출처 |
|---|---|---|
| 18:08:10 | GEN3 장부 정상 저장 (2,464/897/−1,131.2412, open 32, pending 3) | `state/.nfs2d46964b95407f6d00043a89` (내용 = 이 시점) |
| ~18:13 | 공개 `monitor/latest.json` 커밋 `6bf6d28c`(18:13:14) 에 **`forward_tracks` 에 UPBIT_GEN3 블록 자체가 없음**. 같은 커밋에서 ZVOL(18:13:03)·GEN2(18:13:04) 는 정상 | GitHub 커밋 대조 |
| ~18:13 | 18:08 inode 가 `.nfs...` 로 silly-rename 됨 = **다른 프로세스가 그 파일을 열고 있는 동안 `os.replace` 로 덮었다** (그 회차 ③ 대시보드 내보내기가 장부를 읽는 중) | 파일 시스템 잔재 |
| ~18:13 | 같은 state 의 `knowledge.db` 가 `unable to open database file` 반복 | `state/p91_report.log` 등 |
| 18:17:54 | 회차가 장부를 **없는 파일**로 보고 빈 상태를 새로 저장 (`forward_started_at 18:17:54`, run 1, closed 0) | 공개 커밋 `06616347`·장부 |
| 18:18:01~ | 공개 장부 UPBIT_GEN3 0/0/0.0, UP 청산 2,614 → 154 | 공개 커밋 |

- **코드에 삭제 경로는 없다**: `--reset`(유일한 `unlink`) 호출자가 저장소 어디에도 없고, `*.corrupt-*.json` 파일도 생기지 않았다(= 파싱 실패가 아니라 **파일 부재**).
- 즉 사고는 "누가 지웠다"가 아니라 **"내용을 모르는 상태에서 빈 장부를 덮어썼다"** 이다. 저장소·virtiofs 공유 마운트에서 1.6MB 파일의 엔트리가 잠깐 사라질 수 있다는 것은 같은 창의 세 증거(커밋 누락·`.nfs`·DB open 실패)가 함께 가리킨다.

### 2.2 코드 결함 — 일시적 미보임을 영구 0건으로 바꾼 두 줄

1. `forward_tracker.load_state()` — `path.exists()` 가 False 면 **무조건** `empty_state()`. 신규 트랙과 파일 유실을 구분하지 않음.
2. `main()` 말미 — 상태를 **무조건** `save_json_atomic(state_path, state)`. 직전 장부와 비교도, 백업도, 저장 후 확인도 없음.

이 조합에서 한 번의 읽기 실패가 곧 "0건 장부 영구 저장"이 된다. (18:17:54 이후 04시 기준 97건이 다시 쌓였지만 `forward_started_at` 이 18:17:54 라 소급 복구는 자동으로 되지 않았다.)

**장부를 건드리는 모든 경로 조사 결과**

| 경로 | 장부와의 관계 | 삭제 가능성 |
|---|---|---|
| `research/forward_tracker.py` | 장부의 **유일한 작성자** (`save_json_atomic`) | `--reset` 에서만 `unlink`. 호출자 없음 |
| `📊…/check.sh` | 트래커 호출만 (`timeout 15`). 장부 직접 쓰기 없음 | 없음 |
| `research/safe_ro.py` | DB 읽기 전용 오픈과 `state/db_snapshots/*.snapshot.db` 생성만 | 장부 미접촉 |
| p122 비용 패치 (`--recompute-cost`) | 쓰기 전 `*.bak_p122cost_*` 백업 후 같은 `save_json_atomic` | 없음 |
| `export_dashboard_json`·`monitor_research`·`telegram_reporter`·`daily_rerun` | 읽기 전용 | 없음 |
| 18:17 시각의 다른 작업(17:14 감사) | 읽기만 — 자체 보고서에 "state 에 쓴 것 0건" | 없음 |

⇒ 장부를 지우는 코드는 존재하지 않는다. 같은 창의 세 증거(18:13 커밋의 GEN3 블록 부재 · `.nfs` silly-rename · 같은 state 의 `knowledge.db` open 실패)가 **마운트 계층의 엔트리 소실**을 가리키고, 그 결과를 영구화한 것은 위의 두 줄이다.

## 3. 복원 방법

1. **재료 보존**: `.nfs...`(18:08:10), 07:33 시점 리셋 장부, 아카이브를 `state/recovery/` 로 복사.
2. **정산**: `settle_open` → `fill_pending` → `settle_open` 을 **현행 코드 그대로** 호출(1분봉은 `upbit_1m.db` 를 `safe_ro` 로 읽기 전용). 32건 + 3건 = 35건 전부 "120분 만기" 청산.
3. **병합**: 리셋 이후 101신호를 시각 순으로 id 재부여(2611~2711). `reset_era_id`·`recovered_from` 필드로 출처를 남겨 원 id 추적 가능. `closed`/`open`/`pending` 각각 정상 경로의 stats 누적 규칙으로 반영. `symbol_first_seen`(min)·`last_signal_ts`(max)·`bar_seen`(max) 을 합집합해 재검출을 막음.
4. **회계**: `truncate_closed` 로 창 600건 재절단, 버려진 행은 아카이브로(중복 id 스킵). `reconcile_state` 로 항등식 7종 검증 → **전부 true**.
   - **유실·중복 없음 점검**(trade id 전수 대조): 13:35 백업의 open 28건 → **28건 모두 존재·정산 완료**(미발견 0) · 18:08 open+pending 35건 → **35건 모두 존재** · 리셋 이후 101신호 → **101건 모두 1회씩 병합**(누락 0·중복 0) · 신호 수 2,610+101 = **2,711** 정확.
5. **백업**: 적용 직전 `forward_trades_gen3.json.bak_gen3restore_20261201T073824`, 아카이브도 동일 스탬프로 백업, 결과 스냅숏 `recovery/gen3_restore_20261201T073824.json`.
6. 스크립트: `research/gen3_ledger_restore_20261201.py` (`--write` 없이는 계산만; 항등식이 깨지면 쓰지 않고 exit 3).

**비용 기준**: 병합·정산 행 모두 각 거래의 `cost_pct`(체결 시점 5분 호가 버킷 스프레드 + 수수료 0.10%)를 그대로 쓴다. 소급 재계산(`--recompute-cost`) 흔적은 건드리지 않았고 `stats.cost_model`(13:35:30 재계산 2,402건, n_measured 878) 도 그대로 보존했다.

**행별 항등식 재검증(창 579행)**: `pnl = (exit/entry − 1)×100 − cost_pct` → 편차 **중앙 0.005%p · 최대 0.1295%p**, 0.1%p 초과 4행(스프레드가 큰 행의 체결가 반영 차이). 18:08 정산 35행은 모두 `cost_src=measured:micro_5m@…`(예: `UPBIT_GEN3-02576` KRW-MMT −2.427%, cost 0.687%).

**소급 재계산 멱등성**: `--recompute-cost --dry-run` 을 복원 장부에 돌리면 `changed 2,598 · sum_after −1,227.6261%p · wins 939` — 현재 장부값(−1,227.6269, 939)과 같다. = 복원 행이 이미 p122 실측비용 기준이며, 다음 재계산이 값을 바꾸지 않는다(이중 차감 없음).

## 4. 미복원 구간(정직 표기)

- **18:08:10~18:17:54 (약 9분 44초)**: 이 사이에 검출·진입·청산된 신호는 18:17:54 회차가 빈 상태로 시작해 기록하지 않았고, 18:13 공개 커밋에도 GEN3 블록이 없어 대조할 수치가 없다. **복원 불가**.
- 규모 추정: 11-18 17:29~11-30 18:08 누적 2,610신호 / 12.03일 = 9.04건/시간 → 약 10분에 **1.5건**(추정 0~3건). 확정치가 아니다.
- 18:08 상태의 open 32건이 "그때 열려 있던" 거래이므로, 그 구간에 새로 열린 거래는 위 추정 범위 안에서만 누락된다.

## 5. 재발 방지 가드

### 5.1 `research/forward_tracker.py`

| 장치 | 동작 |
|---|---|
| `read_state_file()` | 장부를 4회 재시도로 읽고 **`missing` / `io` / `parse` / `track_mismatch` 를 구분** |
| `load_state()` | 파일 없음 → `.lastgood.json`(직전 정상본) **자동 복구** 후 계속. `.lastgood` 도 없으면 빈 상태로 시작하되 **저장은 가드가 판단**. 읽을 수 없으면 corrupt 로 원본 보존 |
| `save_allowed()` | `n_closed` 0화(10건 이상이던 장부) · `n_closed` 감소 · `forward_started_at` 뒤로 밀림 · track 변경 → **차단** |
| `guarded_save()` | 기존 파일이 있는데 못 읽으면 **덮어쓰지 않음**. 과거 흔적(`*.bak*`·`*.guard-backup-*`·`*.corrupt-*`·아카이브 행)이 있는데 빈 장부 저장 시도 → 차단. 통과 시 ①`.lastgood` 갱신 ②원자적 저장 ③**다시 읽어 `n_closed` 일치 확인** ④불일치면 직전 정상본으로 되돌림 |
| 차단 시 | `state/ledger_guard.jsonl` 에 `save_blocked`(사유·이전/새 지표·백업명) 기록, `*.guard-backup-*.json`(최근 5개) 보존, stderr 로 사유 출력, **exit 2** → 하트비트 `ft-fail` → repair 턴 |
| 오버라이드 | 의도적 초기화 `--reset`(`.lastgood` 까지 삭제), 의도적 축소 `--allow-shrink` |

### 5.2 테스트 — `research/test_ledger_guard.py` (19/19 PASS)
정상 증가(100→105) 통과 · 디스크 반영 · `.lastgood` 보존 · **0건 덮어쓰기 차단**(디스크 불변·가드백업·로그) · 청산 급감(2,402→1,200) 차단 · `forward_started_at` 리셋 차단 · `--reset` 이면 0건 통과 · **파일 미보임 → `.lastgood` 자동복구**(2,464 유지) · 자동복구본 저장 통과 · 과거 흔적 대비 빈 저장 차단 · 신규 트랙 첫 저장 허용 · 깨진 장부 corrupt 보존 · 깨진 장부 뒤 빈 저장 차단 · 정상 1건 증가 통과.
기존 자기검증 `forward_tracker.py --self-test` → `{"ok": true, "fails": []}`.

**끝단(實 프로세스) 검증**: 임시 state 폴더에 track 이 다른(깨진) 장부를 놓고 트래커를 돌리면 — 원본을 `*.corrupt-*.json` 으로 보존하고 **빈 장부를 쓰지 않은 채 `exit 2`**. `--reset` 을 주면 같은 폴더에서 exit 0 으로 새 장부 시작(`ledger_guard.jsonl` 에 `reset_requested`·`save_ok`).

### 5.3 공개 측 내성

- `export_dashboard_json.read_forward_json()` — 3회 재시도 → `.lastgood` 폴백, 게시물에 `ledger_source`/`ledger_note` 표기(트랙이 말없이 사라지지 않게). 18:13 회차처럼 블록이 통째로 빠지는 현상 방지.
- `monitor_research_20261120._track_ledger()` — 같은 방식(재시도 + `.lastgood`, `ledger_source`/`note` 를 행에 실음).
- `action.md` 에 가드 동작·로그 위치·`exit 2` 의미를 기록.

## 6. 검증·공개 반영

- `scheduled-action check scheduled-actions/📊-업비트-전진검증-채점` → **outcome quiet, exit_code 1** (07:41·07:44 회차, 소요 17초). 새 export 코드 반영 뒤에도 quiet 유지.
- 공개 `monitor/latest.json` 커밋 `d1fc4052`(07:41) → `95967a71`(07:44): `UPBIT_GEN3` signals 2,711 · entries 2,600 · closed **2,598** · wins 939 · losses 1,659 · win_rate 36.1 · sum **−1,227.627**.
- 공개 `data/status.json`: `totals.forward_closed` 154 → **2,754** (사고 전 2,614 수준 회복).
- `.lastgood` 3트랙 모두 생성(gen3 1.57MB·zvol 0.29MB·gen2 21KB), 하트비트 소요 17초(60초 상한 대비 여유).

## 7. 남은 한계·다음 조치

1. **파일 시스템 계층 원인은 내부에서 더 파고들 수 없다.** virtiofs 공유 마운트의 엔트리 소실은 재현 조건이 불확실해, 현재 대응은 ①가드(피해 0·경보) ②리더 재시도·폴백 ③저장 후 read-back ④`.lastgood` 자동복구다. 플랫폼 측 로그(체크 샌드박스 마운트 동작)는 이 작업 범위 밖.
2. 미복원 10분 구간은 복원 불가(추정 0~3건) — 봉 DB로 재생하면 "그때 없던 신호"를 만들 위험이 있어 하지 않았다.
3. `monitor/latest.json` 의 `forward_tracks.UPBIT_GEN3.started_at` 이 `null` 인 것은 이번 사고와 무관한 기존 표기 문제(18:03 커밋에서도 null) — 별건으로 남긴다.

## 8. 파일

- 복원 스크립트: `research/gen3_ledger_restore_20261201.py`
- 가드 테스트: `research/test_ledger_guard.py`
- 가드 구현: `research/forward_tracker.py` (`read_state_file`/`load_state`/`save_allowed`/`guarded_save`/`history_evidence`)
- 공개 내성: `research/export_dashboard_json.py`, `research/monitor_research_20261120.py`
- 증거·백업: `state/recovery/forward_trades_gen3.prefail_20261130T180810.json`(= `.nfs` 사본), `state/recovery/forward_trades_gen3.reset_20261130T181754_before_restore.json`, `state/recovery/forward_trades_closed_archive.prefail_20261201.jsonl`, `state/forward_trades_gen3.json.bak_gen3restore_20261201T073824`
