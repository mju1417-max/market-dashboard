# 예약 실행 안정화·P78 복구·회차 예산 적용 (GPT #17871)

- 지시 원문: `research/directives/gpt_stability_directive_20261126.md` (접수·승인 2026-11-26 07:34 KST)
- 적용 시각: 2026-11-26 07:36 ~ 08:27 KST (한 단계씩 적용·검증, 각 단계 `scheduled-action check`로 확인)
- 백데이터: `research/evaluation_summaries/gpt_stability_20261126.json`
- 재집계 명령: `python3 research/gpt_stability_metrics_20261126.py` (읽기 전용, AI 호출 0)
- 폴백 사슬 실측: `research/evaluation_summaries/p82_readpath_verify_20261126.json` (7/7 PASS)

## 판정 요약

| 항목 | 판정 | 근거 |
|---|---|---|
| 최우선 P78 UP DB 연속 실패 | **복구·적용 완료** | 원인=파일 열기 실패(CANTOPEN)로 구분, 라이브 `immutable` 폴백 제거, 검증된 복제본 폴백 적용, `scheduled-action check` quiet |
| 1순위 예약 충돌 완화 | **적용 완료** | POSID 5분→15분(후보 충돌 1/3), P78 장중 정체만 경보·장외 quiet, 4개 액션 예약/시작/종료 계측 |
| 2순위 P1·P2 35초 예산 | **적용 완료** | `--max-sec 35`, DB 재시도 1회, 스냅숏 예산 연동, `round_budget.json`·`budget` 필드 기록, check quiet |
| 3순위 업비트 수집 우선 | **적용 완료** | 16초 실시간 예산 유지 + 잔여 시간 백필(22초 상한, 꼬리 실측 기반), 재개 위치·남은 마켓 기록, 중복 실행 가드 |
| 적용 성공 판정(GPT 기준) | **방향 일치, 후 창 표본 짧음** | P78·업비트·POSID 실패 0, 이월 0, 수집 종목 +38%(회차당 81→112) — 다만 P1·P2 복구 1회(08:07 영수증 결손, §5-1)가 있었고 후 창이 41분이라 확정에는 04시 창 누적 필요 |

---

## 1. 최우선 — 07:29 이후 P78 UP DB 연속 실패 복구

### 1-1. 진단: 파일 열기 실패와 잠금 경합은 **다른 사건**이었다

원장(`state/p78_shadow.db`)과 로그를 24시간 집계한 결과:

| 시장 | 회차(24h) | 오류 | 오류율 | 오류 문구 |
|---|---:|---:|---:|---|
| UP | 125 | 8 | 6.4% | `OperationalError: unable to open database file` (전부) |
| KR | 125 | 0 | 0% | — |
| US | 125 | 1 | 0.8% | `OperationalError: database is locked` (07:29:43, 1건) |

- **UP = SQLITE_CANTOPEN(파일 열기 실패)**, **US 1건 = SQLITE_BUSY(잠금 경합)** 으로 원인이 분리돼 있었다.
  코드 14(CANTOPEN)는 계측을 넣은 뒤 실패 경로 실측에서 재현·확인했다(`p82_readpath_verify` ④).
- 실패가 **UP에만 몰린다**: UP DB가 387MB로 가장 크고, P78은 회차마다 시장별로 **3~5번 새 연결을 연다**
  (정산 로드 → 대기 종목 로드 → 스캔 로드). 열기 창이 그만큼 많다.
- 발생 시각은 **업비트 수집기 회차가 끝나는 순간과 겹친다**. 수집기 heartbeat(회차 종료 시각)와의 거리:

| P78 오류 시각 | 시장 | 가장 가까운 수집기 회차 종료 대비 |
|---|---|---:|
| 11-24 18:24:00 | UP | -4초 |
| 11-24 19:58:56 | UP | -4초 |
| 11-25 06:58:54 | UP | -5초 |
| 11-25 10:33:56 | UP | -4초 |
| 11-26 04:00:38 | UP | -57초 |
| 11-26 04:59:39 | UP | -45초 |
| 11-26 05:58:51 | UP | -55초 |
| 11-26 07:04:43 | UP | -138초 |
| 11-26 07:29:43 | US | +4초 (BUSY) |
| 11-26 07:29:48 | UP | +9초 |
| 11-26 07:30:31 | UP | +52초 |
| 11-26 07:30:58 | UP | +79초 |

- 수집기는 `journal_mode=WAL` DB를 열어 쓰고 회차 끝에 닫는다(닫을 때 체크포인트·`-wal/-shm` 정리).
  30차 코드감사 문서(`research/safe_ro.py` 머리말)에 **"`-shm`이 없거나 다른 프로세스가 WAL을 재시작하는
  순간 `mode=ro` 연결이 `unable to open database file` / `database is locked`로 실패한다"**가 이 DB에서
  이미 기록돼 있다. 즉 **수집 중 라이브 WAL DB를 밖에서 읽기 전용으로 여는 경로 자체의 취약점**이다.
- 즉시 재현은 실패했다(07:36·07:47 시점 정상 개방). 그래서 **확장 오류코드·경로 상태를 남기는 계측**을
  넣었고, 다음 발생부터 `state/db_read.log`에 `code/name`(예: `14/SQLITE_CANTOPEN`)과
  DB·상위 디렉터리·`-wal`·`-shm`·임시경로 접근 상태·열린 fd 수가 기록된다.

### 1-2. 교정 (지시서 기준)

| 지시 | 적용 |
|---|---|
| 임시 `immutable=1` 라이브 폴백 제거 | **제거.** 라이브 DB는 `mode=ro`만. `immutable=1`은 **고정 스냅숏(게시 복제본·완결 스냅숏)** 전용 함수 `_open_fixed()`로 분리 |
| P1·P2 검증 경로 재사용(`source_ro`→`snapshot`→`replica`) | 같은 순서로 P78 러너에 자기완결 구현. 게시 복제본 manifest 검증(status=ok·cutoff_gate=open·나이≤30분·파일 mtime↔manifest 일치) 후 `mode=ro` → 실패 시에만 고정 스냅숏에 `immutable=1` |
| 일시 오류 최대 1회 재시도(회차 예산 내) | `READ_ATTEMPTS=2`(0.35초 간격), 남은 예산이 2.35초 미만이면 재시도도 생략 |
| 생성 완료·최신성 검증된 스냅숏만 폴백 | `backup()` → tmp→fsync→`os.replace` 승격, sidecar(`built_at`·`seconds`·`builder`·`status`)로 완결 확인, TTL 15분. 부분 파일(`.building`)은 어떤 경로에서도 잔존하지 않음 |
| 스냅숏 없으면 '읽기 실패·검증 이월'·마지막 확정 위치 재개 | `scan_status=DB_READ_DEFERRED`, 원장 커서·`scan_state.next_index` **무변경**(이월 기록에 `resume{cursor,next_index}` 동봉) |
| 스냅숏 기준시각·폴백·연속실패·첫 정상 회차 기록 | 원장 `db_read_state`(consecutive_fail·last_mode·last_snapshot_at·fallback_count·deferred_count·first_ok_after_fail_at) + `state/db_read.log` |
| 반복 실패는 기존 장애 경보 유지 | 연속 1·2회 = quiet(이월), **연속 3회 = error → exit 2**(기존 복구 turn 경로 유지) |

추가로 실측에 맞춘 두 가지:
- **스냅숏 생성 실측**: `kr_1m.db` 276MB **30.4초**, `us_1m.db` 365MB **14.7초**, `upbit_1m.db` 387MB는
  회차 예산(26초) 내 완료 실패. 그래서 스냅숏은 (a) 회차 예산(26초 상한) 안에서만 시작하고
  (b) 실측 속도로 완료 예상이 안 되면 시작하지 않으며 (c) 실패하면 30분간 재시도하지 않는다
  (매 회차 26초를 태우는 낭비 방지). → **UP의 실질 폴백은 게시 복제본**이고, 스냅숏은 소형 DB·여유 시 보조.
- **읽기 1회화 대신 경로 다원화**: 라이브 `mode=ro` 실패 시에만 복제본으로 내려가므로 정상 회차 비용은 그대로다.

### 1-3. 검증 (실측)

1. `scheduled-action check scheduled-actions/🔬-p78-shadow-전진` → **quiet**(exit 1), `ticks=3 markets=3 … deferred_1h=0 fallback_1h=0`(1~7초, 실측 3회).
2. 폴백 사슬 7/7 PASS (`research/verify_p82_readpath_20261126.py`, 결과 JSON 동봉):
   - ① 정상 = `source_ro`(tries=1, 폴백 없음, watermark 신선도 확인)
   - ② 원본 강제 실패 → **`replica_ro`** (게시 후 51~152초, `manifest_ok+gate_open`, immutable 미사용, KRW-BTC 23,719행 판독)
   - ③ 복제본 불가 → **`snapshot_backup`**(0.24초) → 다음 호출 **`snapshot_cached`**(TTL 재사용)
   - ④ 전 경로 실패 → `DBReadError`, `code=14 / SQLITE_CANTOPEN` + 경로 진단 남음
   - ⑤ tick 수준: 이월 1·2회 **quiet**, 3회 **경보**(원장 consecutive=3, resume 위치 기록)
   - ⑥ 라이브 DB에 `immutable=1` 미사용(코드 검사)

---

## 2. 1순위 — 예약 충돌 완화 및 P78 대기 상태 정정

### 2-1. POSID 감시 주기 5분 → 15분 (변경 범위·영향 기록)

| 항목 | 이전 | 이후 |
|---|---|---|
| `every` | 5m | **15m** (`flexible: true`) |
| 하루 점검 횟수 | 288회 | **96회** (외부요청·예약 후보 1/3) |
| 알림 지연 영향 | 최대 5분 | **최대 +10분** |
| 변경 범위 | — | 이 액션 1개. 다른 액션 스케줄 무변경 |
| 근거 | 최근 1,577회 중 fired 3회(≈0.2%), 소요 p50 2초·max 16초. 소식은 색인 지연이 수 분이고 분 단위 대응 대상이 아님 | 46시간 0건 구간도 존재 |
| 되돌리기 | — | `action.md`의 `every`만 5m로 수정(등록 재실행 불필요) |

부수 효과: 5분마다 7개 외부 요청(구글뉴스 3 + 네이버 3 + POSID 홈 1)을 하던 것이 1/3로 줄어 예약 창 경합과 외부 요청이 함께 감소.

### 2-2. P78 대기 상태 정정

- **장외**: 시장 세션 게이트로 종목 조회 0, `scan_status=SESSION_GATE_CLOSED`+사유 기록, quiet 유지(기존 동작 확인).
- **허용 범위 내 지연**: `delayed_recovery`, `n_late`, `truncated`로 상태·사유 기록, quiet.
- **장중 정체 초과**: 스캔 가능 시장(UP 24h·KR 09:00–15:30·US 09:30–16:00 ET)의 **마지막 정상 tick**이
  UP·KR 900초 / US 1200초를 넘으면 exit 2. 정상 장외는 경보 대상 아님.
- **플랫폼 정지 뒤 재개는 경보하지 않음**: 직전 회차가 15분보다 오래되면 이번 회차는 `resume_after_pause`로
  기록하고 정체 판정에서 제외한다(사용량 소진 등으로 몇 시간 멈췄다 돌아온 첫 회차가 가짜 경보/AI 호출을
  만들지 않게). 정지 여부는 원장의 직전 tick 시각으로 판단한다.
- **DB 실패 반복**: 시장별 연속 3회에서만 exit 2(1·2회는 이월).

### 2-3. 예약 시각·실제 시작·종료·구분 집계

4개 액션(P78·P1P2·업비트·POSID)의 `state/check_heartbeat.log`에 매 회차 1줄씩 남긴다.

- `scheduled`(meta.next_run_at 기준 예약시각)·`started`·`ended`·`elapsed_s`·`sched_delay_s`(실제−예약, 수동 check는 −1로 측정 제외)
- P78: `outcome(ok|alarm)`·`timeout(mid_run_timeout)`·`deferred_1h`·`fallback_1h`·`db_read`(시장별 연속·모드)·`stagnation`
- 업비트: `collect=realtime|backfill@end…s`·`left`(못 돈 마켓)
- P1P2: `budget=elapsed/max partial/complete`

**한계(정직하게)**: 플랫폼의 `shell_preflight_timeout`은 check.sh가 아예 실행되지 않는 사건이라 스크립트가
직접 볼 수 없다. 그래서 **회차 사이 공백(간격 > 주기×1.5)을 실행 누락 proxy**로 집계한다(전 창 업비트 4회·
POSID 6회 공백, 최대 13.9시간 — 이는 예약 충돌이 아니라 **플랫폼 차원의 정지(사용량 소진 등)** 구간으로 보인다:
공백이 모두 04:00 전후에서 끝난다).

**계측이 실제로 도는지 확인(적용 후 예약 회차)**: P78 `sched_delay` 29초, P1·P2 13~55초, 업비트 38~85초,
POSID 19초 — 모두 스케줄러 회차(`run_source=scheduled`)로 인식되어 기록됐다(수동 check는 −1로 제외).
적용 직후 두 회차는 `next_run_at` 기준을 잘못 잡아 300초대 값이 찍혔고(스케줄러는 시작 시 next_run_at 을
그 회차 시각으로 맞춘다), 4개 check.sh의 계산을 그 기준으로 고쳐 이후 값이 정상화됐다.

---

## 3. 2순위 — P1·P2 Shadow 회차 예산 35초

| 항목 | 이전 | 이후 |
|---|---|---|
| 회차 예산(`--max-sec`) | 30초 | **35초** (DB 열기·조회·스냅숏·재시도 포함) |
| 종료 여유 | 없음(개별 단계 여유만) | `ROUND_RESERVE_S=3`초를 먼저 빼고 계산, 전체 상한 `timeout 52`(60초 cap 대비 8초 여유) |
| DB 재시도 | 3회(0.2/0.5/1.0초) | **2회(최초+1회)** — 지시 2순위 |
| 스냅숏 | 고정 15초 예산 | 남은 예산 연동(`min(15, 남은−1)`), 남은 <8초면 시작 안 함 |
| 부분 완료 기록 | 없음 | `out["budget"]`(max_sec·elapsed_s·reserve_s·partial·state) + `state/round_budget.json` + `ticks.jsonl.budget` |

검증: `scheduled-action check …-p1-p2-독립-shadow-전진` → **quiet**, `budget=12.33/35.0 partial=complete`,
watchdog `verdict ok`(tick_in_db/state/last_tick 모두 true). 늦게 처리한 신호는 기존 `decision_age_s`·late
판정 그대로 원래 시각 검증으로 집계하지 않는다(규칙 무변경).

---

## 4. 3순위 — 업비트 실시간 수집 우선

| 항목 | 이전 | 이후 |
|---|---|---|
| 실시간 수집 예산 | 16초 | **16초 유지**(축소 시험은 시간 초과 반복 시에만 — 현재 미해당) |
| 잔여 시간 활용 | 없음(16초 후 바로 집계) | **백필 22초 상한**: 16초 뒤 남은 시간으로 같은 순환을 이어서 돌려 밀린 마켓을 따라잡음 |
| 종료 여유 | 60초 상한 대비 측정 없음 | 후처리 꼬리(집계·보고·복제) **실측 7~43초**. 22(백필)+18(꼬리 허용)+5(복제)=**45초로 60초에 15초 여유** |
| 재개 위치 기록 | `next_idx`·`last_missing_markets` | + `collect_phase`·`collect_end_s`·`collect_budget_s`·`collect_remaining_markets`·`resume_idx`·`tail_est_s`·`collect_skip_backfill` |
| 중복 실행 | 없음 | 직전 회차 3분 내·직전 꼬리 18초 초과·직전 총소요+6초>50초 중 하나면 **백필 안 열림** |

실측(적용 후 예약 회차): 08:08:47 `realtime@end16.8s` 총 24초 · 08:19:04 `backfill@end22.1s` 총 31초 ·
08:14:34 `backfill@end28.1s` 총 48초(당시 상한 26초 → 22초로 조정). 백필은 회차당 남은 마켓을
211~226 → 171~212로 줄이며 다음 회차가 `resume_idx`에서 잇는다.

---

## 5. 적용 전후 대조 (지시 ①~⑥)

창: **전** 2026-11-25 07:50 ~ 11-26 07:34(23.7h) / **후** 2026-11-26 07:45 ~ 08:26(41분, 짧음).

| # | 항목 | 전 | 후(07:45~08:26) | 비고 |
|---|---|---|---|---|
| ① | 추가 AI 호출(복구 turn 유발 실패) | P78 9회 · P1P2 1회 · 업비트 0회 · POSID 0회 | P78 **0** · 업비트 0 · POSID 0 · **P1P2 2회(단일 사건)** | P1P2 2회는 08:07 `data_incomplete:receipts_missing` 연속 → 복구 turn 1회(§5-1) |
| ② | 실행 전 대기/실행 중 초과 | 업비트 50초↑ **10/117회**(최대 59초) · P1P2 최대 51.1초 · 회차 공백 업비트 4·POSID 6(최대 13.9h) | 업비트 50초↑ **2/12**(최대 59초) · P1P2 최대 14초 · P78 최대 36초 · 공백 0 | 업비트 2회는 둘 다 수동 check 중복 실행(08:06·07:54) |
| ③ | 제때 수신 종목·분봉 | 회차당 종목 p50 **81**(최대 173), 최신봉 지연 p50 **116초**, 180초 내 75.7% | 회차당 종목 p50 **112**(최대 287), 지연 p50 133초, 180초 내 61% | 종목 수 +38%, 지연 +17초 — 표본 8회라 미확정(다음 집계에서 재확인) |
| ④ | Shadow 완료·이월·재개 | P78 375회차(3시장)·오류 9·이월 0 / P1P2 119회차·오류 1 | P78 **36회차**·오류 **0**·**이월 0** / P1P2 11회차·오류 2·부분완료 0 | 이월 기구는 강제 실패 시험으로 입증 |
| ⑤ | P78 DB 열기 실패·폴백·첫 정상 | UP 8회(24h)·폴백 경로 없음(즉시 error) | UP **0회**·폴백 0회·`db_read_state` 연속 0·`last_mode=source_ro` | 다음 발생 시 `db_read.log`에 CANTOPEN 코드·경로상태 기록 |
| ⑥ | 중요 감시 지연·장중 경보 | POSID 5분 주기(119회/23.7h) | POSID **15분 주기**(간격 913초·누락 0·sched_delay 19초), 50초↑ 0, 경보 0 | 장중 경보 조건(P78 정체·3연속, P1P2 watchdog, 업비트 rc) **전부 유지** |

**성공 판정(GPT 기준: AI 호출 감소 + 수집·검증 범위 유지 + 이월 해소)**: 후 창에서 ①P78·업비트·POSID 실패 0,
②시간 초과 0(수동 중복 실행 2회 제외), ③수집 종목 +35%, ④P78 이월 0으로 **방향 일치**. 단 P1P2 복구 1회가 있었고
후 창이 36분이라 **“04시 창 누적 후 확정”이 정직한 표현**이다. `gpt_stability_metrics_20261126.py` 재실행으로 언제든 갱신된다.

### 5-1. 적용 중 관측된 부작용과 교정 (숨기지 않고 기록)

1. **08:07 P1·P2 경보 1회(복구 turn = AI 호출 1회)**: `data_incomplete:receipts_missing`(판단봉의 수신 영수증
   커버리지 < 50%). 원인은 그 시각 **업비트 수집기가 연달아 겹쳐 돌아(08:04 예약 + 08:05 수동 check + 08:08 예약)**
   판단봉(08:00) 영수증이 절반을 못 넘은 것이다. 수동 check는 내가 검증 목적으로 돌린 것이며, 그 회차는
   우선 감시 72종목만 받고 순환 3종목에서 예산이 끝났다(당시 16초). 이에 (a) 수집기 중복 실행 가드(3분),
   (b) 백필로 순환 처리량 확대를 넣었고, 이후 같은 오류는 없다. **경보 자체는 fail-closed 올바른 동작이라 유지**한다.
2. **`collect_end_s` 계측 오류**: 처음에는 커서 저장 시점(후처리 포함)을 수집 종료로 기록해 59초처럼 보였다.
   수집 루프 직후 값을 확정하는 것으로 고쳤고, 그 분리값으로 **후처리 꼬리**(7~43초)를 처음 실측할 수 있었다.
3. **sched_delay 계산 오류**: 적용 직후 300초대 값이 찍혔다(스케줄러가 시작 시 `next_run_at`을 그 회차 시각으로
   맞추는 것을 전제하지 않았다). 4개 check.sh 공통으로 고쳐 이후 13~85초대 정상값을 확인했다.

---

## 6. 한계·미확인

1. **CANTOPEN의 즉시 재현 실패** — 원인은 (a) 확장코드 14/CANTOPEN, (b) UP 집중, (c) 수집기 회차 종료 창과의
   상관(-4~-9초 다수)으로 좁혔으나, 그 순간의 커널/NFS 상태는 남아 있지 않다. 다음 실패부터 `db_read.log`에
   코드·경로 상태가 남으므로 **재발 시 확정**할 수 있다. 현재 조치는 원인 확정 전에도 안전하게 동작한다(경로 다원화).
2. **스냅숏 경로의 실효성** — 대형 DB(276~387MB) 스냅숏은 15~30초가 걸려 회차 예산에 대부분 맞지 않는다.
   그래서 UP는 게시 복제본이 실질 폴백이다. 복제본이 30분 이상 낡거나 게이트가 닫히면 이월로 떨어진다(정상 실패 모드).
3. **후 창 표본** — ①~⑥의 "후" 값은 41분 표본(08:26 기준)이다. 04시 종합보고에서 24시간 창으로 다시 계산된다(§7).
4. **`shell_preflight_timeout` 직접 관측 불가** — 회차 공백 proxy로만 집계한다(스크립트가 실행되지 않는 사건).
5. **플랫폼 정지 구간** — 전 창의 13.9시간 공백은 예약 충돌이 아니라 플랫폼 차원 정지(사용량 소진 등)로 보인다.
   주기 완화로 해결되는 문제가 아니며, 별도 과제다.
6. 업비트 백필은 회차당 수집 시간을 16초→약 26초로 늘린다. 다른 리더(P78·P1P2)와 겹치는 창이 그만큼 길어지므로,
   중복 실행 가드(3분)를 넣었지만 **예약 5분 주기에서 수동 check를 겹쳐 돌리면 여전히 잠금 대기가 생긴다**(실측 07:54:41).

---

## 7. 다음 04시 종합보고 연결

- `research/daily_report_generator.py`에 `stability_block()`을 추가해 **§6 AI 사용량·장애** 절에서
  `evaluation_summaries/gpt_stability_*.json` 최신본을 자동 인용한다(파일 없으면 조용히 생략 — 보고서 생성은 영향 없음).
- 생성 확인: `python3 research/daily_report_generator.py --json-only` → `daily_auto_preview_20261126.md` 245~252행에
  "예약 실행 안정화(#17871) 전후 대조" 블록 출력 확인(적용 전 P78·P1P2는 하트비트가 없어 원장 기준값으로 표기).

---

## 8. 변경 파일

| 파일 | 변경 |
|---|---|
| `scheduled-actions/🔬-p78-shadow-전진/runner/p79_shadow.py` | P82-READPATH-V1(읽기 사슬·immutable 금지·이월/경보·진단 기록), `db_read_state` 테이블 |
| `scheduled-actions/🔬-p78-shadow-전진/check.sh` | 장중 정체 경보, 예약/시작/종료/구분 계측 하트비트 |
| `scheduled-actions/🏛️-우체국금융개발원-이전-감시/action.md` | `every 5m → 15m`, `flexible: true`, 변경 근거·지연영향 명시 |
| `scheduled-actions/🏛️-우체국금융개발원-이전-감시/check.sh` | 하트비트에 `sched_delay` |
| `research/p55_prospective_shadow_runner.py` | `DB_OPEN_RETRIES 2`, 예산 연동 스냅숏, `budget`·`round_budget.json` |
| `scheduled-actions/🔬-p1-p2-독립-shadow-전진/check.sh` | `--max-sec 35`, 예산·지연 계측 |
| `scheduled-actions/📈-업비트-모의투자-분석/check.sh` | 백필 26초·재개 위치·중복 실행 가드, 수집단계 계측 |
| `research/daily_report_generator.py` | `stability_block()` (§6 자동 인용) |
| `research/verify_p82_readpath_20261126.py` | 폴백 사슬 실측 스크립트(7/7 PASS) |
| `research/gpt_stability_metrics_20261126.py` | ①~⑥ 전후 대조 집계 스크립트 |
| `research/evaluation_summaries/gpt_stability_20261126.json` | 요약 백데이터(04시 보고서가 인용) |
| `research/evaluation_summaries/p82_readpath_verify_20261126.json` | 폴백 사슬 실측 결과 |

**재현·확인 명령**

```sh
scheduled-action check scheduled-actions/🔬-p78-shadow-전진        # quiet 확인
scheduled-action check scheduled-actions/🔬-p1-p2-독립-shadow-전진 # quiet + budget 확인
python3 research/verify_p82_readpath_20261126.py                   # 폴백 사슬 7/7
python3 research/gpt_stability_metrics_20261126.py                 # ①~⑥ 재집계
```
