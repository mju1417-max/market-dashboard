---
title: 🪙 업비트 DB 수동 분할 1회
kind: scheduled-action
schedule:
- repeat: once
  date: '2026-11-27'
  at: '16:00'
flexible: false
paused: true
---

업비트 1분봉 DB(`scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db`)가 플랫폼 파일 상한 512MiB의 **75.1%(384.6MiB, 2026-11-26 20:00 실측)** 까지 차서, 저부하 창(2026-11-27 03:10 KST, 04:00 보고 전)에 **딱 한 번** v2 엔진으로 분할한다. 사본 검증은 2026-11-26 17:49~17:54에 끝났고(`research/reports/up_split_v2_runplan_20261126.md`), 이 실행은 그 절차를 운영 DB에 적용하는 단계다.

이 실행은 AI 턴이다. `check.sh` 없이 아래 순서를 그대로 밟는다. **한 단계라도 실패하면 즉시 멈추고 다음 단계로 가지 않는다.**

## 0. 먼저 확인할 것 — 승인번호

- `scheduled-actions/🪙-업비트-db-수동분할-1회/state/approval.json` 을 읽는다.
- `approval_no` 가 비어 있으면 **아무것도 실행하지 않는다**(DB·파일 무변경). 사용자에게 "분할 실행 승인번호가 없어 실행하지 않았다 — 승인 후 이 액션을 다시 열거나 같은 날 16:00·다음 날 03:10 저부하 창으로 옮기자"고 한 번 알리고 끝낸다.
- 승인번호가 있으면 그 값을 그대로 `--prod-approval` 로 넘긴다. 엔진은 이 값이 없으면 운영 경로를 거부한다(`research/p88_up_split_v2.py`, `Ctx(allow_prod=...)`).

## 1. 실행 전 상태(모두 참이어야 진행)

    cd /workspace
    P="<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state"
    E=research/p88_up_split_v2.py


1. `state/check_heartbeat.log` 마지막 줄의 회차 시각이 **45초 이상 지났는지**(회차 유휴). 아니면 60초 기다렸다 다시 본다(최대 5회).
2. `ls "$P"/upbit_1m.db*` — `-journal`(롤백 저널)이 없어야 한다. 있으면 중단·보고.
3. 디스크 여유 ≥ 2GiB: `df -k /workspace`.
4. 이전 실행 잔여물 정리: `research/.p88_track_d/work_prod/split.lock` 이 없고 `work_prod/state.json` 이 남아 있으면 **지운다**(`rm -rf research/.p88_track_d/work_prod`). 이 폴더는 엔진의 작업 사본 자리이고 운영 데이터가 아니다.

## 2. WAL 정리 → preflight

수집기는 1분마다 쓰므로 `-wal` 이 금방 1MiB를 넘는다. **preflight 직전에 체크포인트**를 잡는다.

    python3 - "$P/upbit_1m.db" <<'PY'
    import sqlite3,sys
    c=sqlite3.connect(sys.argv[1], timeout=20); c.execute("PRAGMA busy_timeout=20000")
    print("checkpoint:", c.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()); c.close()
    PY
    python3 $E --state-dir "$P" --tag prod --prod-approval "<승인번호>" --phase preflight


- `guards` 가 전부 true(`safe_to_proceed: true`)일 때만 계속한다. `collector_idle` 이 false 면 1항의 대기를 다시 하고 preflight 를 재실행한다.
- preflight 실측을 기록해 둔다(크기·행수·마켓수·80% 기준까지 남은 MiB).

## 3. backup → build → verify (약 3~4분)

    python3 $E --state-dir "$P" --tag prod --prod-approval "<승인번호>" --phase backup
    python3 $E --state-dir "$P" --tag prod --prod-approval "<승인번호>" --phase build
    python3 $E --state-dir "$P" --tag prod --prod-approval "<승인번호>" --phase verify


- `verify` 의 `ALL_PASS` 가 true 여야 swap 으로 간다(겹침 0·누락 0·추가 0·지문 일치·커서·영수증·쓰기시험).
- 백업은 `state/archive/upbit_1m_precutover_<ts>.db` 에 남는다. **지우지 않는다.**

## 4. swap 직전 — 체크포인트 + 유휴 확인 후 즉시 교체

swap 은 `-wal < 1MiB`·`-journal` 없음·회차 유휴를 다시 본다. 그 판정이 실패하면 엔진이 `SWAP GUARD FAIL` 로 멈추므로, **실패는 정상 경로**다 — 60초 뒤 체크포인트부터 다시 시도한다(최대 5회).

    # 회차 유휴(heartbeat 45초 이상) 확인 → 체크포인트 → 곧바로 swap
    python3 $E --state-dir "$P" --tag prod --prod-approval "<승인번호>" --phase swap
    python3 $E --state-dir "$P" --tag prod --prod-approval "<승인번호>" --phase post
    python3 $E --state-dir "$P" --tag prod --prod-approval "<승인번호>" --phase manifest


- swap 안에서 **쓰기 잠금(BEGIN IMMEDIATE)** → 원자 교체 → 옛 라이브를 `archive/upbit_1m_precutover_<ts>_old.db` 로 보존 → **절체 중 유입분 병합**(워터마크 이후 옛 라이브에만 들어온 봉·영수증)까지 한 번에 한다.
- 5회 모두 swap 가드에 걸리면 **swap 을 하지 않고 멈춘다**(새 라이브는 `work_prod/live_new.db` 에 그대로 있고, 라이브는 손대지 않은 상태다). 그 사실과 마지막 가드 값을 보고한다.

## 5. 실행 후 검증(이 액션이 직접 확인할 것)

1. `post`: 새 라이브 크기(≈167MiB)·`quick_check ok`·WAL 모드.
2. `manifest`: `live_rows + parts_rows_sum`, `overlap_live_parts=0`.
3. **지연 유입 보존**: `swap` 결과의 `inflow_merge` 에서 병합 건수와 `missing`(손실) 0 을 확인한다. 0 이 아니면 즉시 보고(그때는 이미 교체된 뒤이므로 되돌리지 말고, 어떤 키가 빠졌는지 적는다).
4. **합집합 불변**: 분할 전 `preflight` 행수와 `post` 라이브 행 + 아카이브 부품 행 합이 같은지(사본 실측 2,340,712 = 라이브+부품). 다르면 차이를 그대로 보고.
5. **다음 수집 회차 1회**: 5분 안에 새 라이브에 신규 봉이 들어오는지, 통합 조회(`research/up_history`) 결과가 분할 전과 같은지.
6. 전진검증 채점·대시보드가 계속 도는지: `scheduled-actions/📊-업비트-전진검증-채점/state/check_heartbeat.log` 의 다음 2줄이 quiet 인지.

## 6. 원복(문제가 생겼을 때만)

- 정상 순서에 rollback 은 없다. 되돌려야 하면 `--phase rollback-test`(백업 복원본 지문 대조)로 원복본이 온전한지 먼저 확인하고, `archive/upbit_1m_precutover_<ts>_old.db` 를 `upbit_1m.db` 로 되돌린 뒤 `-wal/-shm` 을 지운다. 교체가 0.09초라 되돌림 창이 좁다는 점을 사용자에게 먼저 알린다.
- **하지 않는 것**: 아카이브 파일 이동·삭제, 동결 전략·발송 잠금·예산 변경, 자동 절체 예약 등록.

## 7. 메시지 규칙

- 승인번호가 없어 실행하지 못한 경우: 그 사실을 한 번 알린다.
- 분할이 끝까지 성공: 결과 한 번(새 크기·보존 행수·유입 병합·합집합 대조·다음 회차 정상 여부).
- 도중에 멈춘 경우: 어느 단계에서 무엇 때문에 멈췄고, 라이브가 바뀌었는지/안 바뀌었는지, 남은 조치를 알린다.
- 그 외 진행 중에는 조용히 한다(`[silent]`).
