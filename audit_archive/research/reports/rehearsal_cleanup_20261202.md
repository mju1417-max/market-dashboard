# 리허설 잔여 정리·최종 체크 (2026-12-02 15:10 KST)

대상 3건(KR DB 안전 분할 · Git 이력 PII 정리 계획 · 04시 동기화 연결)은 2026-12-02 11:46에
완료·게시됐다. 이 문서는 그 뒤 사용자 지시("리허설 잔여 파일 정리 및 최종 체크만 마무리,
원격 force-push는 실행하지 말 것")에 따라 수행한 정리와 재확인 실측을 남긴다.
검증 JSON: `research/evaluation_summaries/rehearsal_cleanup_20261202.json`.

## 1. 지운 것 (모두 리허설 산출물, 검증된 정본 아님)

| 경로 | 크기 | 왜 지워도 되는가 |
|---|---|---|
| `scheduled-actions/🇰🇷-한국주식-패턴-분석/state/archive/kr_1m_precutover_20261202T083059.db` | 484.5MiB | 08:30 실패 시도 백업. sha256 `9de2a370…` = 최종 파트·검증된 백업(084505)과 **바이트 동일** |
| `…/kr_1m_precutover_20261202T083620.db` | 484.5MiB | 08:36 실패 시도 백업. 같은 sha256 `9de2a370…` |
| `…/kr_1m_hist_20261119_20261125.db` | 484.5MiB | 08:41 중단 시도 산출 파트. manifest 미등재 + `PRAGMA quick_check` **malformed**(btree 오류 다수)·`candles_1m` 조회 실패 = 손상 잔여물 |
| `research/.kr_split_20261202/rehearsal/` | 1.5GiB | 08:17 예행연습 사본 3개(`kr_1m.db`·precutover·stage+journal). `kr_1m.db`·precutover는 sha256 `9de2a370…`로 정본과 동일 |
| `research/.git_history_plan/{dryrun.git,verify_clone,seed,seed2}` | 319MiB | 번들에서 재생성 가능한 드라이런·복원테스트 클론. 삭제 전 `verify_clone` 작업트리 clean 확인 |
| `.sqltmp/bench_a.db`, `bench_b.db` | 16MiB | 분할 속도 벤치 사본 |

합계 약 **3.2GiB** 회수. `state/archive` 6.6GiB → 5.2GiB, `.git_history_plan` 363MiB → 45MiB,
`.kr_split_20261202` 1.5GiB → 296KiB.

**지우지 않은 것**: 이력 번들(`market-dashboard_prehistory_20261202.bundle`, 43,108,245B),
드라이런 증거(ball*.json·allobjects*.txt·filter2.log·replacements.txt), KR manifest 등재 파트 4개,
검증된 백업 `kr_1m_precutover_20261202T084505.db`. 11-24 이전 폐기 사본(`kr_1m_hist_20261110_20261116*.db`·`…20261117`·`…20261118*` 13개,
2,667.8MiB = 2.61GiB)과 11-25·11-27 절체 백업 2개(803.4MiB)는 이번 지시 범위 밖이라 손대지 않았다(사용자가 원하면 별도 삭제 가능 — manifest `excluded`에
"폐기 리허설·분할 사본"으로 이미 기록됨).

## 2. 정리 후 재확인 (실측)

| 항목 | 결과 |
|---|---|
| KR 통합 조회 | `kr_history.connect_kr()` ATTACH `h0~h3`(파트 4개) · `candles_1m_all` **8,889,508행** · 2026-11-10 09:00 ~ 2026-12-02 15:04 · 종목 3,188 — 이력 소실 0 |
| KR 라이브 DB | 282,324,992B(269.25MiB) · 1,719,885행 · 최종 봉 15:09 · `quick_check=ok` · 사이드카 없음 (512MiB 상한 대비 52.6%) |
| 수집기 | 15:01 `tg-sent`, 15:06 `quiet` — 절체 후 정상 가동, 신규 봉 계속 유입 |
| 연구 엔진 | 14:56 회차 `rc=2 budget_stop`(기존 예산 회차 유형), KR rotate/패널 적재 정상 이력 유지 |
| 원격 이력 | `origin/main` HEAD `5b81b102`(2026-12-02 11:46) — **force-push 없음**. 과거 PII blob 4개가 여전히 도달 가능(이력 미재작성 증거), HEAD 트리 리터럴 0건 |
| 게시물 정합 | 게시된 4개 파일 중 KR 분할 보고서·검증 JSON은 로컬과 sha256 일치. Git 이력 계획서·검증 JSON은 **게시본이 리터럴을 `<REDACTED>`로 정규화한 사본**(원문 대조 결과 차이는 그 3개 리터럴뿐) |
| 동기화 상태 | `.audit_sync/state.json` `run_phase=idle` — 남은 체크포인트 없음(다음 04시 회차가 깨끗하게 시작) |

## 3. 남은 결정

승인 ①(Git 이력 정리 실행 방식 A/B/C)은 **사용자 결정 대기** 그대로다. 원격 force-push·저장소
재생성은 실행하지 않았다. 실행 시 절차·되돌림은 계획서 §4·§6, 재현용 파일은
`research/.git_history_plan/`(README 포함)에 있다.
