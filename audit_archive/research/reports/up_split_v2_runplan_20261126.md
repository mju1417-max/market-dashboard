# UP 1분봉 DB 수동 분할 v2 — 승인 후 1회 실행안 (2026-11-26)

- 엔진: `research/p88_up_split_v2.py` (테스트 태그 `inflow`, 사본 `.p88_finalize/up_sbx/state`)
- 상태: **준비 완료 · 운영 실행 보류(승인 대기)**. 자동 절체 예약 등록·아카이브 이동/삭제 **없음**.
- 80% 기준: **409.60 MiB (429,496,729 B)** — `TRIGGER_BYTES`. 512.00 MiB(536,870,912 B)의 80%.

## 1. 지금 상태(운영 UP, 2026-11-26 16:26 실측)

| 항목 | 값 |
|---|---|
| 파일 크기 | 380.26 MiB (398,733,312 B) · 상한의 74.27% |
| 80% 기준까지 | **27.86 MiB** (기준의 93.2% 지점) |
| 7일 증가 | 21.13 MiB/일 → **약 1.3일 후 80%**(409.60 MiB), 6.2일 후 512 MiB |
| 행 | 2,332,950 · 303마켓 · 영수증 733,022 |
| journal | WAL |

## 2. 사본 검증 결과(2026-11-26 17:49~17:54, `.p88_finalize/up_sbx`)

| 단계 | 실측 |
|---|---|
| preflight | 381.74 MiB(74.56%) · 트리거까지 27.86 MiB · idle=True · 가드 전부 통과 |
| backup | 381.74 MiB · **6.19s** · quick_check ok · 내용 sha 8.8s · watermark `17:42` |
| build | 라이브 167.81 MiB/914,989행 · 아카이브 213.49 MiB/1,425,683행 · 합=백업 ✓ · 95s |
| verify | ALL_PASS(겹침 0·누락 0·추가 0·내용 지문 일치·커서 0·영수증 0·쓰기시험 ok) |
| **swap** | **0.0865s** · 쓰기 잠금 `BEGIN IMMEDIATE` **ok** · -wal 0B · 회차 유휴 |
| **inflow 병합** | **+40행(+40영수증)** — 1차 7행(워터마크 초과분) + 2차 33행(워터마크보다 **오래된 늦은 유입**) · 누락 **0** |
| post | 167.82 MiB(32.78%) · quick_check ok · WAL |
| manifest | live 915,029 + parts 1,425,683 · 겹침 **0** |

보존 검증(사본): **precutover 2,340,712행 = 라이브+아카이브 합집합 2,340,712행** → 손실 0·중복 0.
합성 유입 키 40/40이 새 라이브에 존재. 잠금 시험: 잠금 중 다른 연결 쓰기 = `database is locked`(1.0s 후), 해제 후 정상.

## 3. 실행 전 조건(모두 참이어야 실행)

1. KST 저부하 창(02~05시 또는 16시) — 마지막 회차 종료 후 **60초 이상** 지난 시점.
2. `research/p88_up_split_v2.py --phase preflight --state-dir <운영>` 가드 전부 True
   (보조저널 없음 · -wal < 1 MiB · quick_check ok · 회차 유휴).
3. 디스크 여유 ≥ 2 GiB(백업 + 부품 + 새 라이브).
4. 승인 번호를 `--prod-approval <번호>` 로 전달(없으면 엔진이 운영 경로를 거부).

## 4. 실행 순서(각 단계 실패 시 즉시 중단, 다음 단계 금지)

```bash
cd <WORKSPACE>
E=research/p88_up_split_v2.py
S="<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state"
python3 $E --state-dir "$S" --tag prod --prod-approval <번호> --phase preflight
python3 $E --state-dir "$S" --tag prod --prod-approval <번호> --phase backup
python3 $E --state-dir "$S" --tag prod --prod-approval <번호> --phase build
python3 $E --state-dir "$S" --tag prod --prod-approval <번호> --phase verify
python3 $E --state-dir "$S" --tag prod --prod-approval <번호> --phase swap    # 잠금+교체+유입병합
python3 $E --state-dir "$S" --tag prod --prod-approval <번호> --phase post
python3 $E --state-dir "$S" --tag prod --prod-approval <번호> --phase manifest
```

- 정상 순서에 **rollback 단계는 없다**(v2). 원복이 필요하면 실패 경로에서만:
  `--phase rollback-test`(백업 복원본 지문 대조) → 문제 시 `archive/upbit_1m_precutover_<ts>_old.db` 를
  `upbit_1m.db` 로 되돌리고 `-wal/-shm` 을 지운다(교체는 0.09초라 되돌림 창이 좁다).
- 소요 예상(사본 실측): preflight 5s · backup 15s · build 95s · verify 110s · swap 1s · post 6s · manifest 6s
  → **약 4분**. 회차 유휴 창(28~35초 주기에서 최대 ~4분)이 짧으면 단계별로 나눠 실행해도 된다
  (각 단계는 자기 상태를 `work_prod/state.json` 에 남겨 이어받는다 — 단 swap 은 유휴 가드를 다시 본다).

## 5. 실행 직후 확인(자동·수동)

- `post`: 167 MiB 내외, quick_check ok, WAL, 겹침 0.
- `manifest`: `live_rows + parts_rows_sum`, `overlap_live_parts=0`.
- 다음 수집 회차 1회(≤5분): 새 라이브에 신규 봉 유입, `research/up_history`(통합 조회) 결과가 pre 와 동일.
- 통합 조회 대조: 분할 전후 `select count(*)` 합집합이 같아야 한다(사본: 2,340,712 동일).

## 6. 하지 않은 것(지시대로 보류)

- 자동 절체 **예약 등록 안 함**.
- 아카이브 파일 **이동·삭제 안 함**(`precutover` 사본 포함 전부 보존).
- 운영 UP DB **직접 분할 안 함**(위 사본만 시험).
