# 제90차 #19217 — GEN3 `no_fill` 사유 보존 · Shadow 진입시점 분리 · 04시 탈락표/MDD 확인

- 지시: `research/directives/gpt_90th_nofill_and_mdd_fix_20261126.md` (**#19217**, 2026-11-26 22:44 KST)
- 생성: 2026-11-26 23:17 KST · 백데이터 `research/evaluation_summaries/gpt_90th_nofill_and_mdd_fix_20261126.json`
- 경계: 실거래·자동주문 **0**, `live_enabled=false` · `approved_versions` 0건 · 시장 개방 0/3 **유지**, 이 작업으로 인한 텔레그램 발송 **0건**. 적용은 **기록 필드와 04시 보고 표시**에 한정했고 체결·매매·신호 생성·발송 자격 로직은 바꾸지 않았다. 운영 파일 4개 + `action.md` 2개는 **백업 후** 수정했다.
- 백업: `research/backups_89th/{forward_tracker.py.pre_p93_nofill, daily_report_generator.py.pre_p93_mdd, early_capture.py.pre_p93_timing, shadow_entry_gap.py.pre_p93_timing}_20261126_2254`

---

## 0. 첫 문장

**세 가지를 모두 적용·검증했고, 그 과정에서 Shadow F팔이 2시간 뒤부터 조용히 죽었을 결함을 하나 찾아 고쳤다.** ① GEN3 `no_fill`은 신규 신호부터 `signal_id`·`decision_ts`·`expire_ts`·`no_fill_reason`을 남기고, 기존 76건=창 안 13+아카이브 63 중 4필드를 갖춘 행은 **0건**이라 지시대로 63건을 `미확인`으로 유지했다. ② Shadow는 `entry_timing`으로 ①급등 전 진입·②급등 시점·이후 진입·수신시각 확인을 분리 누적하고, 판단 시점 예상 상승률은 산출기가 없어 `unmeasured`, 예측 기간은 120분 `rule_fixed`로 고정했다. ③ 04시 보고의 탈락 집계는 **6탈락·1미확정·4통과**로 표와 일치시켰고(원인: `gate_eval.failing` 7개 키에 미확정 항목이 섞임), **`MDD −205.377`은 계산이 아니라 단위·모형 불일치**임을 재현·분해해 표와 각주에 병기했다(같은 표본 자본 1슬롯 **89.202%**, 3슬롯 **7.842%**).

---

## 1. GEN3 `no_fill` 사유 보존 — 실제 기록 경로는 `forward_tracker.fill_pending()`

### 1-1. 경로 확인

| 후보 경로 | 확인 결과 |
|---|---|
| `upbit_sim` | **존재하지 않음**(research·scheduled-actions 전체 grep 0) |
| 모의 포트폴리오 `📈-업비트-모의투자-분석/state/portfolio.json` | `no_fill` 개념 없음(보유·청산·통계만) |
| **`research/forward_tracker.py` → `fill_pending()`** | **실제 기록 경로** — GEN3 장부 `stats.no_fill=76` = 창 안 13 + 아카이브 63, 정확히 일치 |
| rec 파이프라인(`rec_live.db`)의 `unfilled` | 별개 경로(이번 범위 밖, 변경 없음) |

### 1-2. 필드 정의(기록 전용)

| 필드 | 값 | 시점 |
|---|---|---|
| `signal_id` | 장부 `id`와 같은 고유 신호 ID | **신호 생성 시** |
| `decision_ts` | 판단 확정 시각 ISO(`decision_at`과 동일 값) | 신호 생성 시 |
| `expire_ts` | `decision + PENDING_MAX_SEC(900초)` | 신호 생성 시 |
| `no_fill_reason` | 무체결 사유 문자열 | 생성 시 `None`, 무체결 확정 시 기입 |

- 두 무체결 종결 경로(결정시각 없음 / 900초 내 새 봉 없음) 모두에서 4필드를 스탬프한다(`_stamp_no_fill_fields`).
- 패치 **이전에** 생성돼 아직 pending이던 거래가 무체결로 끝나면 기록된 `decision_at`에서만 채우고 `no_fill_fields_backfilled=true`로 구분한다. 체결로 끝나는 legacy pending도 `signal_id`·`decision_ts`·`expire_ts`를 채우고 `record_fields_backfilled=true`를 남긴다(**추정 시각 생성 없음**).

### 1-3. 기존 76건 실측 — 지시대로 63건 미확인 유지

| 구분 | 건수 | 4필드 완비 | 사유 문자열 | 판단시각 |
|---|---:|---:|---:|---:|
| 창 안(`closed`) | 13 | 0 | 13 (`no_fill_reason`) | 13 |
| 아카이브(보존창 밖) | 63 | 0 | 63 (`no_fill_reason` 62 + `exit_reason` 1) | 62 |
| **합계** | **76** | **0** | **76** | **75** |

- 기존 행은 **한 줄도 수정하지 않았다**(미확인 유지). 4필드를 모두 갖춘 기존 행이 0건이라는 사실을 04시 보고 각주에 그대로 적는다.
- 정확성 메모: GPT 지시의 "세부 기록이 없는 63건"은 **신규 4필드 기준**으로는 맞지만, 그중 62건은 `decision_at`·`no_fill_reason`을 이미 갖고 있다(이관 요약본 1건만 전무). 보고에는 두 수를 함께 적어 과장하지 않는다.

### 1-4. 검증

| 검증 | 결과 |
|---|---|
| `forward_tracker.py --self-test` | **PASS** — 신규 신호 4필드 존재·`signal_id==id`·`expire_ts==decision+900`, pre-patch pending 무체결 4필드+플래그, `stats.no_fill` 증가 |
| 사본 실경로(무체결) | `UPBIT_GEN3-01457`(가짜 종목) → `no_fill`, `decision_ts 22:00:00`, `expire_ts 22:15:00`, 사유, `no_fill_fields_backfilled=true` |
| **실제 회차(사본 아님)** | 23:03:53~57 KST 3트랙(`UP_ZVOL_GATE`·`GEN2`·`GEN3`) 모두 **rc=0 · stderr 0바이트 · `last_status.ok=true`**. GEN3 pending 0으로 정리, `01457`·`01458`은 `signal_id`·`decision_ts`·`expire_ts` 기록(backfilled 표시) |
| 신규 신호 native 기록 | `UPBIT_GEN3-01459`(22:55:48 생성) — `signal_id`·`decision_ts 22:55:48`·`expire_ts 23:10:48`·`no_fill_reason null`, backfilled 플래그 없음 |

> `scheduled-action check` CLI는 이 실행 환경 셸에 없어(unknown command) 직접 실행할 수 없었다. 대신 **액션의 `check.sh`가 부르는 것과 같은 runner 명령을 실운영 상태에 그대로 1회 실행**했고(위 실제 회차), 별도로 Shadow 액션은 `check.sh` 자체를 실행했다(§2-4).

---

## 2. Shadow — GEN3 vs `EARLY_CAPTURE_R1` 진입시점 분리

### 2-1. 무엇을 남기나 (`entry_timing`)

`state/shadow_entry_gap_status.json`의 **`entry_timing`** 에 팔별로 자동 누적된다. 네 칸의 합은 전체 진입 수와 같다.

| 칸 | 정의 |
|---|---|
| ① `pre_onset` | `onset > entry` — 급등 시작 **전** 모의 진입 가능(사전 포착) |
| ② `at_or_after_onset` | `onset ≤ entry` — 급등 **시점·이후** 진입(진입 창은 onset−5분~+60분) |
| `no_surge` | 채점 후 연결된 급등 없음(미포착) |
| `unmeasured` | +2시간 채점 전 또는 onset 미상 — **0으로 계상하지 않음** |
| ③ `receipt` | `bar_receipts`에 **신호봉 수신 기록**이 있는 진입 건수(수신시각 확인) |

### 2-2. 실측 (2026-11-26 23:14:19 KST, 실제 회차)

| 팔 | 진입 | ① 급등 전 | ② 급등 시점·이후 | 연결 급등 없음 | 미측정 | ③ 수신시각 확인 | 예상 상승률 |
|---|---:|---:|---:|---:|---:|---:|---|
| GEN3(A팔, R2 사전등록 17:10~) | 20 | **1**(성숙 1·평균 +21.539%p) | 0 | 13(성숙 13·+0.4602%p) | 6(−0.54%p) | **20(100%)** | 미측정 20/20 |
| `EARLY_CAPTURE_R1`(21:05~) | 13 | 0 | 0 | 4(채점 완료·미포착) | 9(그중 8건 수신확인) | **12(92.3%)** | 미측정 13/13 |

- F팔은 채점이 시작돼 **4건은 연결 급등 없음으로 판정**됐고 9건은 채점 전이다(0으로 채우지 않았다). 진입 **성숙은 아직 0건** — 첫 진입(21:12)의 120분 청산봉(23:12)이 23:14 회차에 아직 수집되지 않았다(청산봉 오면 다음 회차에 채워진다).
- ②가 0인 것은 정의상 자연스럽다 — GEN3는 신호 확인 직후 진입하므로 연결 급등은 대부분 진입 **후**에 시작한다(①).
- **예상 상승률**: 이 두 팔에는 판단 시점 예측 산출기가 없어 `expected_upside_pct=null`·`expected_upside_state='unmeasured'`로 원장에 고정한다(상수·휴리스틱 대입 없음). **예측 기간**은 사전등록 보유 **120분**(`horizon_state='rule_fixed'`)이며 도달 예상시간(eta)이 아니다. `expected_upside` 집계는 `measured`/`unmeasured`/중앙값을 따로 낸다.
- 저장소: F `shadow_early_capture.jsonl`에 `received_at`·`recv_verified`·`entry_vs_onset`·`expected_upside_*`·`horizon_*`, GEN3 저장소 `shadow_entry_gap.jsonl`에 `expected_upside_*`·`horizon_*`를 추가했다. **기존 13행은 미측정(null) 그대로**이고, 수신시각만 실제 영수증으로 채웠다(관측값).

### 2-3. 발견·수정 — F팔 2시간 채점이 예외로 죽었을 결함

- `runner/early_capture.py :: surge_near()`가 `pd.to_datetime(Series).tz_localize(None)`을 호출해 pandas **Series에서는 `TypeError: index is not a valid DatetimeIndex`** 가 났다.
- 이 함수는 진입 **+2시간** 뒤 포착 채점에서 처음 호출된다. 사전등록이 21:05였으므로 **23:05부터 매 회차 F팔 `measure()`가 예외로 중단**될 상태였다(장부는 남지만 포착률·성숙·판정 갱신 불가). 진입 200건 이상·영수증 있는 종목에서만 발생해 지금까지 드러나지 않았다.
- 수정 후 실제 회차(23:14:19)에서 F팔 `capture_evaluated=4`가 **예외 없이** 채점되고 `entry_timing.no_surge=4`가 나왔다 — 수정 전이면 이 회차에서 `TypeError`로 F팔 블록이 통째로 error가 됐을 지점이다.

### 2-4. 검증

| 검증 | 결과 |
|---|---|
| `early_capture.py` 자체검증 | **21/21 PASS** (기존 13 + 분해 8: ①/②/무포착/미측정·합계 일치·수신확인·예상상승률 미측정·기간 규칙고정) |
| `shadow_entry_gap.py --selftest` | **42/42 PASS** (기존 31 + F 공유 API·저장 필드·분해 카운트) |
| Shadow 액션 `check.sh` 실행 | 2026-11-26 **22:58:38, exit 1(quiet), 4초**, `status`에 `entry_timing` 생성, `early_capture.error=null` |
| A~E 판정·임계·저장소 | **불변**(90차 추가는 기록 필드와 출력 키만) |

---

## 3. 04시 보고 — 탈락 집계 일치 · MDD 산식/단위 · 진입일·첫 성숙 정합

### 3-1. 후보 탈락 집계: 7 → **6탈락 · 1미확정 · 4통과**

- **원인 규명**: 요약줄이 `gate_eval.failing` 문자열(콤마 7개)을 그대로 탈락 수로 썼다. 그 안에는 기준선 쌍대 표본이 없어 **계산 자체가 안 된** `baseline_improvement`(게이트는 `ok=false`로 저장)가 포함돼 있었고, 상세표는 같은 항목을 **미확정**으로 판정했다 → 표 6 vs 요약 7.
- **수정**: 상세표 판정에서 `통과/탈락/미확정`을 먼저 계산해 요약줄·미발송 사유줄·백데이터(`up_reject_90.raw.reject_counts`)가 **같은 수**를 쓴다. 요약줄 바로 아래에 "failing 목록은 7개 키이며 그중 `baseline_improvement`는 미확정이라 탈락 수에 넣지 않는다"를 한 줄로 남긴다.

| | 값 |
|---|---:|
| 기준 수 | 11 |
| 탈락 | **6** |
| 미확정 | **1** (`baseline_improvement`) |
| 통과 | **4** (`independent_forward_n`·`price_valid`·`freshness_ok`·`valid_window`) |
| 게이트 `failing` 키 | 7 (미확정 1 포함 — 문자열 그대로 보존) |

### 3-2. `MDD −205.377` 산식·단위

| 기준 | 값 | 단위·산식 |
|---|---:|---|
| 게이트 기록 `max_dd_pct` | **−205.377%p** | 거래당 손익(%p) **단순 누적** 곡선의 최대 낙폭 — `rec_market_link.max_drawdown()` |
| 자본 1슬롯(전액 복리) | **89.202%** | 한 종목에 전 자본, 청산순 복리 자본곡선의 실현 MDD |
| 자본 3슬롯(동시보유) | **7.842%** | 3분할·청산순 복리(04시 본문 (7)과 같은 모형) |

- **재현 확인**: GEN3 확정 587건으로 같은 순서 합산 → **−205.377** (정확히 일치). 계산은 틀리지 않았다.
- **불일치의 정체**: 게이트 임계는 **자본 대비 −25%** 인데 값은 **%p 누적**이다. 기록 문자열도 `MDD=-205.377% (한도 -25.0%)`처럼 `%`로 표기해 단위가 섞인다. `inputs_json`에는 `max_dd_pct`가 없고 `checks_json.drawdown_ok.detail`에만 있어, 보고 생성기는 이 문자열에서 값을 읽어 `gate_record_source`로 출처를 남긴다.
- **판정**: 게이트 기록(−205.377%p)과 1슬롯(89.202%) 모두 한도 초과 → **탈락 유지**. 다만 **3슬롯 모형에서는 7.842%로 한도 안**이므로, 자본 모형을 명시하지 않으면 판정이 뒤집힌다. 표의 판정은 "게이트 기록·1슬롯 기준"임을 각주에 적었다.
- **정정 여부**: 게이트 로직(발송 자격)은 이번 **기록 범위 밖**이라 바꾸지 않았다. 자본 모형·단위를 게이트 스펙에 명시하는 정정은 **별도 승인 과제**로 남긴다(§5).

### 3-3. 진입일(KST)·첫 성숙 정합

- `early_detail`의 "진입일 기준" 수치를 `detail.json :: day_basis_sensitivity.*.'진입일(정본)'`에서 **직접 읽도록** 바꾸고, 아래 팔 성적 표와 같은지 매번 검사하는 **"정합"** 줄을 추가했다(현재 "같다(한 원천)").
  - GEN3: 결산일 +0.4062%p·포착 13 → **진입일 +0.0672%p·포착 7**
  - R1: 신호일 +0.1911%p·포착 23 → **진입일 +0.1570%p·포착 24**
- `first_mature_block`(①)의 성숙 수를 **상단 ⏫ 표와 같은 저장소**(`shadow_early_capture.jsonl`)에서 계산하도록 맞추고, 상태파일 카운터와 다르면 그 사실을 한 줄로 적는다(현재 0=0). 첫 성숙 예정 **2026-11-26 23:12**.
- ⏫ `first_improvement_block`은 **예산(하루 20건)을 적용하지 않는 건당 손익**으로 팔을 비교하므로 '진입일/결산일' 보정의 영향권 밖이다(진입일 정정값은 동일 예산을 쓰는 ③에만 해당). 대신 ⏫의 F팔 행과 ①은 **같은 `_early_rows()` 저장소·같은 성숙 정의**를 쓰므로, 첫 성숙이 들어오면 두 표에 동시에 1건으로 나타난다.
- ③에 **진입 시점 분해 표**(§2-2와 같은 수)를 신설해 04시 보고에서 바로 보이게 했다.
- **승격 기준 불변**: 성숙 **200건** · 독립 블록 **10개**(`JUDGEMENT` 상수 손대지 않음).

### 3-4. 미리보기 검증

| 항목 | 결과 |
|---|---|
| 실행 | `python3 research/daily_report_generator.py --cutoff "2026-11-27 04:00"` (생성 23:16:47, 575줄) |
| **실패 줄** (`실패:` · `블록 실패` · `Traceback` · `읽기 오류`) | **0건** |
| 블록 오류 | `up_reject_90`·`first_mature_90`·`early_detail_90` errors 모두 `[]` |
| 산출물 | `research/reports/preview_20261127_0400_p93.md` · `research/evaluation_summaries/preview_20261127_0400_p93.json` (발송 없음) |
| ② 결과줄 | "11개 기준 중 **6개 탈락 · 1개 미확정 · 4개 통과**" |
| ③ no_fill 각주 | "누적 76건 = 창 안 13 + 아카이브 63 · 4필드 완비 기존 0건" |

---

## 4. 경계·기준 유지 확인

- 실거래·자동주문·동결 전략 변경 **0**, `live_enabled=false`·`approved_versions=[]`·`markets.{UP,KR,US}.enabled=false` **그대로**.
- 이 작업으로 인한 텔레그램 발송 **0건**(별도 변경 알림 없음). 04시 보고에만 반영된다.
- 성숙 200건·블록 10 승격 기준, A~E 판정, 사전등록 임계 **모두 불변**.

---

## 5. 남은 것 / 승인 필요

1. **게이트 drawdown 스펙 정정(승인 필요)** — 자본 모형(1슬롯/3슬롯/전액복리)과 단위(%p vs %)를 `rec_send_gate` 스펙에 명시하고, `max_dd_pct`를 자본 기준 %로 계산할지 정해야 한다. 현재는 1슬롯이면 탈락, 3슬롯이면 통과로 **판정이 뒤집힌다**. 이번에는 기록·표기만 했다.
2. **F팔 첫 성숙** — 23:14 회차에는 첫 진입(21:12)의 120분 청산봉이 아직 미수집이라 성숙 0건이었다(포착 채점은 4건 시작). 청산봉이 들어오는 다음 회차에 자동으로 채워지고, ①·⏫ 표·`entry_timing`이 같은 저장소에서 같이 갱신된다.
3. **기존 F 저장소 13행** — `expected_upside_state`·`horizon_*`가 null(미측정). 신규 행부터 기록되며, 기존 행은 소급 생성하지 않았다.
