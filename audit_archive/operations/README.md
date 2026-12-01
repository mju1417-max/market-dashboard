# 운영 개요 — 구조·프로세스·자원·장애·게시

## 1. 디렉터리 구조 (워크스페이스, 2026-12-01 20:20 KST)

| 경로 | 크기 | 성격 |
| --- | --- | --- |
| `research/` | 49 GB | 연구·백테스트 산출물, 대용량 DB·npz, 보고서. **이 아카이브의 주 원천** |
| `scheduled-actions/` | 14 GB | 예약 작업 33개(사용자 프로젝트)의 `action.md`·`check.sh`·`runner/`·`state/`(라이브 DB) |
| `audit_archive/`(이 저장소 경로) | 140 MB | 게시용 사본 |
| `audit_build/` | — | 이번 구축용 임시 클론·스크립트(게시하지 않음) |
| `dashboard-repo/` | 7.2 MB | 대시보드 게시용 로컬 클론(2026-11-26 이후 미사용, 실제 게시는 Contents API) |
| `market-research-private/` | 54 MB | 비공개 연구 작업공간 |

`research/` 안에는 `.p118`~`.p123`(연구별 원본), `reports/`(286편), `evaluation_summaries/`(310건),
`tests/`·`test_results/`, `.bak_*`(코드 백업)이 있다. 49GB 중 대부분은 `.db`·`.npz`·`.npy`·`.zip`이며
게시 대상이 아니다(`manifest.json` 미게시 목록 참조).

## 2. 실행 프로세스 / 예약 작업

- 사용자 프로젝트 예약 작업 **33개** 중 가동 28개, 중지 5개. 전부 `check.sh`(Python)로 돌며 **AI 호출 0원**이다.
- 목록·주기·마지막 실행·다음 실행은 `scheduled_actions.md`(표) / `scheduled_actions.json`(원본) 참조.
- 수집 계층: 업비트 1분봉(5분 주기, 3워커·8rps) · 업비트 15초 호가(5분 주기, 301마켓) · 한국주식 1분봉(5분) ·
  미국주식 1분봉(5분) · 마이크로 구조(5분) · 스캔 커버리지(일 1회 07:23).
- 연구 계층: P108 엔진(자가발전), P123 GP(v2), P118/P119/P120/P121 스윙 Shadow, GEN3 계열 Shadow 3종,
  P1·P2 전진 Shadow, P110 C3·P113·P101C 단타 Shadow.
- 보고: 04:00 종합 보고(텔레그램), 급등 3단계 발송(`rec_surge_alert/2.5.2`), 5분 대시보드 게시.

## 3. 자원 사용량 (측정 시점 실측)

| 항목 | 값 |
| --- | --- |
| CPU | 2코어 · loadavg 0.80 / 0.96 / 0.76 |
| 메모리 | 총 2.51 GB · 가용 1.36 GB |
| 디스크 | 플랫폼 오버레이(4.7T 여유로 표시 — 절대치로 쓰지 말 것) |
| `/tmp` | tmpfs 128 MB (대형 정렬 쿼리는 `temp_store=MEMORY` 필요) |
| 단일 DB 상한 | SQLite 파일 512 MiB가 실질 병목(KR 508MB·US 454MB) |

## 4. 최근 장애·복구 (2026-11-30~12-01)

| 시각(KST) | 현상 | 근거 | 현재 |
| --- | --- | --- | --- |
| 12-01 16:38 → 20:09 | **워크스페이스 전체 3시간31분 공백** — 대시보드 게시(16:38→20:11), HF 호가 수집(gap 12,597초), 스윙 Shadow 틱이 동시 정지 | `data/status.json` 커밋 이력(`08862bc1` 16:38 → `514bcfa7` 20:11), `upbit_ob_hf_stats.json.recent_snap_gap_max_s=12597` | 자동 재개(사람 개입 없음) |
| 12-01 | KR 스캔 커버리지 **0.0%** 경보(`KR:scan_drop`) | `📉` 감시 `alert_state.json.last_verdict` | 20:11 기준 55.2%로 회복, 미처리 1,446 |
| 12-01 16:40 | P108 `ingest` 단계 `OperationalError: interrupted`(적재 중단, `hf rows 0`) | `p108_status.json.ingest.error` | tested 46건은 완료, 다음 회차 재시도 |
| 11-30 07:12 이후 | P113 Shadow 틱 정지(마지막 tick) — 청산 12건에서 멈춤 | `p113_momentum_shadow.json.last_tick_at` | 액션은 가동 상태, 후보 0건이 계속 |
| 상시 | KR 1분봉 실시간 수신 비중 1.2%(백필 90.7%) — Naver 배치 수집 특성 | `bar_receipts` 지연 분포 | 구조적(문서화) |

## 5. GitHub 자동 게시 경로

- 저장소: `mju1417-max/market-dashboard` (public, default `main`)
- 게시 방식: **로컬 git 클론이 아니라 GitHub Contents API**(`research/collab_ledger.py: push()`).
  파일 1개당 커밋 1개, 409 충돌 시 sha 재조회 후 최대 3회 재시도 → **다른 작업이 동시에 push해도 깨지지 않는다.**
- 게시 파일: `data/status.json`(5분, `export_dashboard_json.py`), `monitor/latest.json`(5분, `push_latest`),
  `monitor/scan_coverage` 관련 커밋(일 1회), `research/reports/*`(보고서).
- 이번 아카이브 push 직전 마지막 커밋: `decd5d7` — "monitor: latest 2026-12-01 20:29 KST" (20:29:27 KST)
- 12-01 16:38~20:11 게시 공백이 있었고, 20:11 재개 후 5분 주기로 정상.

## 6. 작업 시간·크레딧 제약 (설계 전제)

- 무료 플랜. 반복 수집·평가·감시는 전부 Python/`check.sh`로 돌려 **AI 호출 0원**.
- 사용량이 100%면 `check.sh`까지 멈춘다(실측). 그래서 주기 작업은 AI를 깨우지 않는 구조로 되어 있다.
- 04:00 보고만 AI 1회. 새 가설은 등록하되 04:00에 가설 수만큼 AI 작업을 만들지 않는다.
- 이 아카이브 동기화도 AI 호출 0(`sync_audit_archive.py`는 Python만).

## 7. 보안 경계

- 공개 저장소이므로 다음은 **절대** 커밋하지 않는다: API 키, 텔레그램 토큰·chat_id, 비밀번호, 계좌, 전화번호,
  생년월일, 개인 메일, DB 바이너리, `.env`.
- 커밋 전 `audit/secret_scan_report.json`으로 0건을 확인하고 push한다.
- 내부 절대경로는 `<WORKSPACE>/`로 치환, 성명은 `사용자`로 비식별화(해당 파일은 manifest에 `sanitized` 표시).
- `.env.example`만 제공한다.
