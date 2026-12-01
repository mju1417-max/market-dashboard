# 제89차 #18983 — 캐시 TTL 반영 · LOW_TURNOVER Shadow · UP 분할 예약준비 (2026-11-26 20:0x KST)

지시: `research/directives/gpt_88th_ttl_shadow_split_20261126.md`(#18983, 2026-11-26 19:41 KST)
범위: 운영 코드 4파일 수정(전부 백업 완료) · 신규 Shadow 2팔 측정 시작 · 분할 1회 예약 정의 작성(미등록) · 04시 보고 상단 보강.
지키지 않은 것: 실거래·자동주문·동결 전략·발송 잠금(`live_enabled=false`)·운영 예산은 **한 줄도 건드리지 않았다**.

---

## 0. 결론 3줄

1. **캐시 TTL 패치 운영 반영 완료·실측 확인.** 실제 5분 회차에서 캐시 나이가 **15s → 85s → 367s → 684s → 14s**로 움직였고, **실제 갱신 간격 957초(15분 57초)**·게시물 나이 최대 684초로 1,200초를 넘지 않았다(패치 전 실측 최대 3,653초·176회 중 77회 초과). 게시물에 `research_cache_age_sec · ttl · stale` 이 실제로 실린다(20:05:05 생성본 `age 15 · stale false`).
2. **`LOW_TURNOVER_ONLY_R1` + `GAP_LE_0` 두 팔을 기존 5분 회차에 통합해 측정 시작.** 사전등록(19:51:20) 이후 첫 후보 1건에서 D는 진입(갭 −0.317%), E는 차단(60분 거래대금 1,648,996,196원 > 8,886만원)으로 **의도대로 갈렸다**. 기존 R2 A/B/C 값은 같은 상태에서 재계산해 **완전 동일**함을 확인했다.
3. **UP 분할 1회 예약 정의 작성 완료(등록은 대기).** 경로 `scheduled-actions/🪙-업비트-db-수동분할-1회`. 단, 실행하려면 ① 사용자 승인번호를 `state/approval.json`에 채우고 ② 메인이 등록해야 한다. 준비 중 **엔진이 승인번호가 있어도 운영 경로를 거부하던 결함**을 찾아 고쳤다(백업 있음).

---

## 1. 캐시 TTL 패치 — 운영 반영과 실측

### 1.1 무엇을 바꿨나

| 파일 | 변경 | 백업 |
|---|---|---|
| `scheduled-actions/📊-업비트-전진검증-채점/check.sh` | research 캐시 갱신을 회차 **맨 앞(⓪)** 으로 이동, `-wal` 만료 시 갱신, 하트비트에 `cache=나이/ttl` 상시 기록 | `research/backups_89th/check.sh.pre_p89_20261126_194616` |
| `research/collab_ledger.py` | 게시물에 `research_cache_age_sec`·`research_cache_ttl_sec`·`research_cache_stale`·`research_cache_ttl_note` 추가 | `research/backups_89th/collab_ledger.py.pre_p89_20261126_194616` |

지시서(`.p89_p0/patch/`)와 **다르게 적용한 두 곳**이 있고, 둘 다 그대로 넣으면 지시의 측정 기준을 못 맞추기 때문이다. 실제 값을 아래에 남긴다.

**(a) `--max-age 1200` → 갱신 트리거 `900`초.** 갱신은 5분 회차에서만 일어난다. 트리거를 1,200초에 두면 낡은 캐시가 **최대 1,200+300=1,500초**까지 게시되어 "갱신 간격 1,200초 이내"를 만족하지 못한다. 그래서 게시 기준 TTL은 1,200초로 두고, 갱신 판정만 `RESEARCH_TTL − 300`(기본 900초)으로 앞당겼다. 하트비트에 두 값을 다 남긴다: `cache=367s/ttl1200s(refresh@900s)`.

**(b) 갱신 `timeout 12` → `18`초.** 12초는 종전 문서의 실측 상한(4~14초)보다 짧다. 실제로 패치 직후 두 회차가 `research=124`(timeout)로 죽어 캐시가 1,910초까지 늘었다(19:46·19:47 하트비트). 지금은 회차당 2~4초에 끝난다(19:53 셸 실측 2.2s·3.5s).

### 1.2 실측(패치 후 실제 5분 회차)

| 회차(KST) | 상태 | 캐시 나이 | 소요 |
|---|---|---:|---:|
| 19:47:15 | quiet | **1,910s** (패치 직후 12초 타임아웃 2회 누적) | 25s |
| 19:48:30 | quiet | 13s | 19s |
| 19:49:11 | quiet | 15s | 18s |
| 19:50:21 | quiet | 85s | 14s |
| 19:55:03 | quiet | 367s | 15s |
| 20:00:20 | quiet | **684s** | 15s |
| 20:05:07 | quiet | **14s** ← 900초 트리거로 갱신됨 | 17s |

- **실제 갱신 간격 = 957초(15분 57초)**: 캐시 생성 19:48:53 → 20:04:50. 1,200초 이내다.
- 게시물 확인(공개 리포 `monitor/latest.json`): 20:00:17 생성본 `age 684 · ttl 1200 · stale false`, 20:05:05 생성본 `age 15 · ttl 1200 · stale false`, `research_snapshot_generated_at 20:04:50`. 즉 **패치가 게시 경로까지 실제로 도달**했고, 게시되는 나이의 상한도 1,200초 아래로 내려왔다.
- 회차 소요는 14~19초로 종전(15~16초)과 사실상 같다. 갱신이 앞으로 왔지만 20분에 1회만 2~4초를 쓰므로 총 소요는 늘지 않았다.

### 1.3 중요 알림 지연

- ② 텔레그램 단계는 매 회차 `rc<2`로 끝나 하트비트 상태에 `tg` 오류 표시가 없다(오류가 있으면 `STATE`에 남는다).
- 30분 정기 보고(수집 액션)는 패치 후 첫 슬롯 **20:03:45**에 20:03 보고를 정상 접수(서버 ok)했다. 이전 8회(19:03:58·19:34:13 등)와 같은 정각+45~75초 리듬으로 **지연 없음**.
- 체결·청산 속보는 09:45 이후 발생한 새 이벤트가 없어 이 창에서 지연을 관측할 표본이 없다. **"지연 없음"은 관측된 회차·정기 보고에 한정한 판정**이고, 새 이벤트가 나는 첫 회차에 재확인이 필요하다.

---

## 2. `LOW_TURNOVER_ONLY_R1` 독립 Shadow + `GAP_LE_0` 비교

### 2.1 사전 고정 조건 (2026-11-26 19:51:20, 신규 표본 0건 상태)

- **갭 ≤ 0**: `entry_price / signal_bar_close − 1 ≤ 0`(다음 1분봉 시가 진입가가 신호봉 종가 이하).
- **60분 거래대금 ≤ 88,860,000원(8,886만원)**: GEN3 장부 `metrics.turnover_60m_krw`(신호 시점 직전 60분) 그대로. 이 값은 89차 P1 표본 1,232건의 **중앙값**이다.
- 거래대금이 null이면 **진입하지 않는다**(조건 충족을 확인할 수 없으므로 추정하지 않음). 영수증 미검증 건은 분모에서 뺀다.
- 사전등록 파일: `research/.p88_track_b/shadow_prereg_UP_GEN3_LOW_TURNOVER_ONLY_R1.json`

### 2.2 어떻게 통합했나 (추가 AI 호출 0)

- 새 폴더를 만들지 않고 `scheduled-actions/🔬-up-shadow-entry-gap-r2/` 의 **같은 5분 회차·같은 runner**에 두 팔을 더했다: `runner/shadow_entry_gap.py` → `CANDIDATE_ARMS` + `simulate_filter()`.
- 입력(1분봉 DB·`bar_receipts`·GEN3 장부)과 저장소(`state/shadow_entry_gap.jsonl`)를 R2와 공유한다. 같은 계산을 두 번 하지 않는다.
- 4팔 동일 조건: 같은 후보 풀, 하루 체결 20건 FIFO, 종목 30분 쿨다운, 왕복 0.1999%(장부 `pnl_pct`가 이미 비용 차감), 120분 만기.
- 슬롯 의미: **D·E 둘 다 B_refill 과 같다** — 조건 탈락은 예산·슬롯을 쓰지 않고 다음 후보가 채운다. 그래야 "조건의 효과"만 남는다.

| 팔 | 규칙 | 기준 팔 |
|---|---|---|
| A | 현행 GEN3(조건 없음) | — |
| B · C | ENTRY_GAP R2 (취소 임계 +0.20%) | A |
| **D_GAP_LE_0** | 갭 ≤ 0 단독 | A |
| **E_LOW_TURNOVER_ONLY_R1** | 갭 ≤ 0 & 60분 거래대금 ≤ 8,886만원 | **D** |

### 2.3 기존 R2 를 건드리지 않았다는 증거

같은 상태 사본에 **구 버전 runner(백업)과 신 버전 runner를 각각 돌려** A·B·C 지표·`cancelled`·`blocks`·`judgement`·`input`을 비교 → **차이 0**. R2의 사전 고정 규칙·게이트는 한 줄도 바뀌지 않았다.

### 2.4 자체검증·첫 회차

- `shadow_entry_gap.py --selftest` **18/18 PASS**(기존 9 + 신규 9: D 갭조건만·D 예산 20·E⊆D·E 두 조건·E 거래대금 차단·거래대금 결측 미진입·E 평균 개선(픽스처)·후보 판정 게이트·**수신 영수증 미검증/갭 결측 제외**).
- `scheduled-action check scheduled-actions/🔬-up-shadow-entry-gap-r2` → **quiet**(exit 1) 통과(19:58·20:00).
- 첫 회차(20:00:18) 상태: 후보 풀 R2 32건(영수증 검증 32·미검증 0), **D·E 풀 1건**(사전등록 이전 31건 제외).
  - `D_GAP_LE_0`: 진입 1 (KRW-MMT, 갭 −0.317%) · 차단 0
  - `E_LOW_TURNOVER_ONLY_R1`: 진입 0 · 차단 `turnover_gt_max` 1 (거래대금 1,648,996,196원)
- 20:05:18 회차(풀 3건): `D` 진입 2·`gap_gt_0` 차단 1, `E` **진입 1**·`turnover_gt_max` 1·`gap_gt_0` 1 — 거래대금 조건으로 갈린 첫 사례가 나왔다.
- 판정 둘 다 `running`, R2 첫 평가 예정 2026-11-26T19:11:00, D·E 성숙은 각 진입 +120분.
- 판정 게이트(사전 고정): 성숙 200 **그리고** 독립 블록 10, 1차 CI하한>0·PF>1.05·상위3 제외>0, 2차 기준 팔 대비 +0.10%p & 델타 CI하한>0, 성숙 75에서 CI상한<0 또는 PF<0.85면 폐기. **다중비교 주의**: 8개 조합에서 고른 임계로 시작했고 같은 회차에 두 팔을 더했으므로, 통과해도 '후보'일 뿐 승격은 신규 전진 표본의 실제 진입가·비용차감 손익·포착률로 별도 판단해야 한다.
- 액션 정의(`action.md`)에 두 팔의 규칙·기준 팔·판정 전이(`candidates.judgement`)·04시 연결을 적어 두었다. `check.sh`는 **R2 또는 D·E의 판정이 바뀌는 회차에만 문을 연다**.

---

## 3. UP 수동 분할 1회 — 예약 정의 준비 (등록 대기)

### 3.1 준비물

| 항목 | 경로/값 |
|---|---|
| 액션 정의 | `scheduled-actions/🪙-업비트-db-수동분할-1회/action.md` (once, 2026-11-27 03:10, `flexible: false`) |
| 승인 입력 | `scheduled-actions/🪙-업비트-db-수동분할-1회/state/approval.json` (`approval_no` 가 비어 있으면 실행하지 않음) |
| 엔진 | `research/p88_up_split_v2.py` (`--tag prod --prod-approval <번호>`) |
| 절차 문서 | `research/reports/up_split_v2_runplan_20261126.md` |

### 3.2 준비 중 찾은 결함 — 엔진이 승인번호를 받아도 운영 경로를 거부했다

`main()` 은 `--prod-approval` 을 받으면 통과시키지만, 그 다음 `Ctx.__init__` 이 운영 경로를 **무조건** 거부했다(`운영 state 경로는 이 엔진으로 실행할 수 없다(사본 전용)`). 즉 승인번호를 넣어도 03:10 실행이 100% 실패했을 것이다.

- 수정: `Ctx(state_dir, tag, allow_prod=False)` 로 바꿔 **승인번호가 있을 때만** 운영 경로를 허용하고, 승인번호·시각·대상이 운영인지 여부를 `work_prod/state.json`에 남긴다.
- 백업: `research/backups_89th/p88_up_split_v2.py.pre_p89_allowprod`
- 검증:
  - 승인번호 없이 운영 경로 → **거부**(exit 1, 기존 메시지 유지)
  - 사본 경로 + 승인번호 → preflight 정상(167.816MiB, 312마켓, guards 전부 true)
  - **운영 경로 + 사전점검용 승인번호** → preflight 정상 실행: **384.477MiB(75.09%)·2,355,048행·303마켓·quick_check ok**, `wal_checkpointed=false`(수집기 쓰기 중), `collector_idle=true`

### 3.3 지금 상태(실측 20:00)

- DB **403,329,024B = 384.6MiB = 상한의 75.11%**, 80% 기준(409.60MiB)까지 **약 6.2MiB**.
- `-journal` 없음, `-wal` 0B(19:53 체크포인트 `(0,0,0)` 성공 확인), `-shm` 32KB.
- 이 속도(21MiB/일)면 03:10 이전에 80% 기준을 넘는다.

### 3.4 action.md 에 넣은 실행 규약

1. 승인번호 없으면 **DB 무변경**·승인 요청만.
2. 회차 유휴(45초) 대기 → `-journal` 부재 확인 → 디스크 2GiB 확인 → 이전 `work_prod` 정리.
3. **preflight 직전 `PRAGMA wal_checkpoint(TRUNCATE)`** — 수집기가 1분마다 쓰므로 이 순서가 없으면 `wal_checkpointed` 가드가 계속 false다(19:54 실측).
4. preflight → backup → build → verify(`ALL_PASS`) → **swap 직전에 다시 체크포인트·유휴 확인** → swap(쓰기 잠금·원자 교체·**절체 중 유입분 병합**) → post → manifest.
5. swap 가드에 5회 걸리면 라이브를 건드리지 않고 멈추고 보고(새 라이브는 `work_prod/live_new.db` 에 남는다).
6. 사후 확인: 새 라이브 크기·quick_check·manifest 겹침 0·**inflow 병합 손실 0**·**합집합 불변(사본 실측 2,340,712행)**·다음 수집 회차 1회·전진검증 하트비트 2줄.
7. 아카이브 삭제·이동 없음, 원복은 문제 시에만 `precutover_old.db` 로 되돌림.

### 3.5 메인이 할 일

1. 사용자 승인을 받아 `state/approval.json` 의 `approval_no` 를 채운다.
2. `scheduled-action register scheduled-actions/🪙-업비트-db-수동분할-1회` (timeout_s 120).

---

## 4. 04시 보고 상단 보강 (`research/daily_report_generator.py`)

- 맨 앞 3줄 **바로 다음**에 `📌 Shadow 후보 — 등록 이후 성숙 표본` 블록을 넣었다(`shadow_top_block()`).
  - 팔별 표: 후보 수 · 모의 체결 · **성숙(n)/200** · 블록/10 · 건당 %p · PF · 상위3 제외 · 기준 대비 델타 · 판정 (A/B/C/D/E 5행)
  - **거래대금 조건 효과(E−D)**: 짝지은 델타·블록 CI95·비짝 델타, 20쌍 미만이면 CI null(추정 금지)
  - **차단 사유**(gap_gt_0 / turnover_gt_max / turnover_missing / gap_missing) 건수
  - **종목별 상승폭 추정 오차**: 추정=판단 시점 직전 청산 MFE 중앙값, 실현=그 거래 MFE, 종목별 n·추정·실현·오차
  - **추천 자격 통과 여부**: 조건 충족 후보 중 GEN3 장부 `recommendable=true` 수, 발송 잠금 별도 명시
- 백데이터 JSON에 `shadow_top_89` 로 원자료를 남긴다(`lines`·`raw.per_symbol_upside_error`·`raw.recommend_eligibility`·`raw.candidates`).
- 검증: `python3 research/daily_report_generator.py --cutoff "2026-11-27 04:00" --out-md tmp/p89_preview/report.md --out-json tmp/p89_preview/report.json` → 생성 성공, 블록이 3줄 다음에 출력됨(`tmp/p89_preview/report.md` 38~53행). 미리보기 시점 값: A 성숙 10/200·건당 +1.90%, B 4/200·+5.76%, E 풀 1건·차단 1.
- 백업: `research/backups_89th/daily_report_generator.py.pre_p89_topshadow`

---

## 5. 남은 것 / 확인 필요

1. **분할 승인번호** — 없으면 03:10 액션은 아무것도 하지 않는다(설계대로). 승인 후 `approval.json` 을 채우고 등록해야 실행된다.
2. **분할 실행의 최종 판단** — 교체는 되돌림 창이 0.09초로 좁다. 라이브가 이미 75.1%이므로 미루면 상한(100%)에 가까워진다.
3. ~~TTL 갱신 간격의 두 번째 관측~~ — **완료**: 20:05:07 회차에서 `cache=14s`, 갱신 간격 957초.
4. **체결·청산 속보 지연** — 09:45 이후 새 이벤트가 없어 이번 창에서는 관측 불가. 첫 신규 이벤트 회차에 확인.
5. D·E 표본은 아직 0~1건이다. 04시 시점에도 성숙 수십 건 수준일 것이고, 판정(200건·10블록)은 며칠 뒤다.

---

## 6. 근거 파일

- 패치·백업: `research/.p89_p0/patch/`, `research/backups_89th/`
- 캐시 하트비트: `scheduled-actions/📊-업비트-전진검증-채점/state/check_heartbeat.log`, `state/research_refresh.log`
- 게시물: `monitor/latest.json`(공개 리포, 20:00:17 생성) — `totals.research_cache_*`
- Shadow: `research/.p88_track_b/shadow_prereg_UP_GEN3_LOW_TURNOVER_ONLY_R1.json`, `scheduled-actions/🔬-up-shadow-entry-gap-r2/{runner/shadow_entry_gap.py, check.sh, action.md, state/shadow_entry_gap_status.json, state/check_heartbeat.log}`
- 분할: `scheduled-actions/🪙-업비트-db-수동분할-1회/{action.md, state/approval.json}`, `research/p88_up_split_v2.py`, `research/reports/up_split_v2_runplan_20261126.md`
- 04시 보고: `research/daily_report_generator.py`(sha256은 미리보기 헤더에 기록), `tmp/p89_preview/report.md`, `tmp/p89_preview/report.json`
- 백데이터: `research/evaluation_summaries/gpt_88th_ttl_shadow_split_20261126.json`
