# 제86차 트랙A — 04시 보고·GitHub 집계 원본 수정 (2026-11-26)

**한 줄 결론**: 11-26 04시 UP 확정 161건의 평균이 **GEN3 단독(-0.3605%/건)** 으로 실려 있던 것을 **전체 확정 161건(-29.386%p, -0.182522%/건)** 으로 고쳤고, GitHub `audit.performance_0400` 이 **전날(11-25) 트랙A의 381+9건을 오늘 표에 붙이던 경로를 제거**했다. 회귀 3케이스 모두 PASS, **07:30(`b50dff4`)·07:35(`0afa3b5`) 자동 게시 회차에 반영 확인**. **텔레그램 재발송 0회**(기존 message_id=897 그대로).

- 작업 시각: 2026-11-26 07:20~07:40 KST
- 지시 원문: `research/directives/gpt_86th_directive_20261126.md` P0-1 + 사용자 추가 통합본(#17761)
- 수정 파일: `research/daily_report_generator.py` (sha16 `bb4ef138477aaa6b`), `research/github_audit_summary.py` (sha16 `b0e53d4ed84ee978`)
- 정정 파일: `research/evaluation_summaries/daily_review_20261126.json`, `research/reports/daily_review_20261126.md` (원본은 `.p86_track_a/backup/`에 보존)
- 검증 스크립트: `research/.p86_track_a/regression_p86.py`, `research/.p86_track_a/correct_daily_review_20261126.py`

---

## 1. 해결 / 미해결

| # | 항목 | 상태 | 증거 |
|---|---|---|---|
| 1 | 04시 UP 확정 161건(=-29.386%p, -0.182522%/건) GEN3·ZVOL 분리 | **해결** | headline `up_confirmed_*` + `up_confirmed_by_track` |
| 2 | 이벤트 183(전략) + 별도 포트폴리오 1 = 184, 04시 이후 확정 22 + 포트폴리오 미확인 1 분리 표시 | **해결** | headline `up_event_in_window`·`up_event_with_portfolio`·`up_portfolio_confirm_unknown` |
| 3 | 3슬롯 -0.8747% · MDD 1.925%를 같은 04:00 확정 기준으로 표시 | **해결** | `up_confirmed_slot3_return`·`up_confirmed_slot3_mdd` (승 62/161) |
| 4 | 생성기 `headline.up_confirmed_mean_pnl` 이 GEN3 단독이던 결함 | **해결(생성기 본체)** | `up_headline()` 신설 — sum/n 을 생성기가 직접 계산 |
| 5 | GitHub `audit.performance_0400` 이 11-25 트랙A(381+9)를 11-26 표에 붙이던 경로 | **해결(경로 제거)** | `gpt_85th_track_a_20261125.json` 의존 삭제, 같은 daily_review 파일만 읽음 |
| 6 | 회귀 3케이스(11-25 390 / 11-26 161 / 청산 0) | **해결(PASS)** | `regression_p86.json` `all_ok=true` |
| 7 | 04시 보고 JSON의 `'발송 시도'` 라벨 — 실제 서버 접수 증거와 구분 | **해결** | JSON `meta.telegram=발송 완료` + `telegram_result`(897/HTTP 200) · 정정본에도 반영 |
| 8 | 897을 예약 회차·API 응답에 연결해 `monitor/latest.json` audit에 게시 | **해결** | `audit.report_delivery` (07:30 회차 `b50dff4`) |
| 9 | 이번 창 참조 10건 vs 전체 원장 연결 17건 구분, 발송 종류별 집계 | **해결** | `rec_ids_proven_sent=10` · `rec_ids_linked_ledger_total=17` · `messages_by_kind` |
| 10 | 실제 5분 자동 게시 회차에 반영 확인 | **해결** | `b50dff4`(07:30)·`0afa3b5`(07:35) `performance_0400.consistency.ok=true` |
| 11 | 지연 확정으로 이벤트 수가 소급 증가(재생성 시 183→185, 22→24) | **미해결(구조)** | 아래 8-2 · 원장 기록 시각 컷오프 필요 |
| 12 | 11-25 보고 JSON의 `headline.up_confirmed_mean_pnl` 은 여전히 GEN3 단독(-0.0395) | **미수정(의도)** | 그 파일의 정본은 `markets.UP.pnl.confirmed_0400=-0.042131` — 파일 재생성은 보존 창 때문에 불가(9절) |
| 13 | 계정 크레딧 차감 실측 | **미확인(도구 불가)** | 10절 |

---

## 2. 11-26 04:00 확정 수치 (정정 후 정본)

| 구분 | 건수 | 합계(%p) | 평균(%p/건) | 승 |
|---|---:|---:|---:|---:|
| **전체 확정(GEN3+ZVOL)** | **161** | **-29.386** | **-0.182522** | **62** |
| UPBIT_GEN3 | 151 | -54.434 | -0.3605 | 55 |
| UP_ZVOL_GATE | 10 | +25.048 | +2.5048 | 7 |
| UPBIT_GEN2 | 0 | - | - | - |

- 같은 04:00 확정 기준: 3슬롯 자본곡선 **-0.8747%** · 실현 MDD **1.925%** · 승 **62/161**.
- 검산: `-54.434 + 25.048 = -29.386` · `-29.386 / 161 = -0.1825217… → -0.182522` (소수 6자리).
- GEN3 단독 평균(-0.3605)과 전체 평균(-0.182522)은 **분모가 다르다** — 어느 쪽도 섞어 쓰지 않는다(감사 블록은 `gen3_only`·`zvol_only`로 분리).

### 2-1. 이벤트 / 확정 / 이후 확정 (엄격 분리)

| 구분 | 건수 | 합계(%p) | 평균(%p/건) |
|---|---:|---:|---:|
| 전략 이벤트(청산 시각이 창 안) | **183** | -71.922 | -0.3930 |
| 별도 모의 포트폴리오 이벤트 | 1 | (확정시각 미확인 → 손익 계상 제외) | - |
| **이벤트 합계** | **184** | - | - |
| 04:00까지 확정 인지 | **161** | **-29.386** | **-0.182522** |
| 04:00 이후 확정(지연 확정) | **22** | -42.536 | -1.9335 |
| 확정시각 미확인(별도 포트폴리오) | **1** | - | - |

### 2-2. 11-25 회차 회귀 기준값(비교용)

| 구분 | 건수 | 합계(%p) | 평균(%p/건) |
|---|---:|---:|---:|
| 전체 확정(GEN3+ZVOL) | 390 | -16.431 | **-0.042131** |
| UPBIT_GEN3 | 381 | -15.046 | -0.039491 |
| UP_ZVOL_GATE | 9 | -1.385 | -0.153889 |

> 11-25 파일의 `headline.up_confirmed_mean_pnl` 은 -0.0395(GEN3 단독)로 남아 있으나, 그 회차의 정본은 같은 파일의 `markets.UP.pnl.confirmed_0400 = {n:390, sum:-16.431, mean:-0.042131}` 이고 85차 감사 게시본도 sum/n 으로 계산해 -0.042131 을 실었다. 11-25 파일은 **재생성하지 않았다**(보존 창 때문에 지금 돌리면 338건으로 줄어든다 — 9절).

---

## 3. 결함 3개 — 원인과 증거

### 3-1. 생성기가 GEN3 단독 평균을 '전체 평균' 자리에 넣었다

```python
# 수정 전 (daily_report_generator.py)
"up_confirmed_in_window": sum(tb["confirmed_by_cutoff"] for tb in markets["UP"]["tracks"]),   # 161
"up_confirmed_mean_pnl": next((tb["confirmed_mean_pnl_window"] for tb in ... if tb["track"]=="UPBIT_GEN3"), None),  # -0.3605
```
한 줄 안에서 **분자(GEN3)와 분모(161)가 다른 장부**였다. 85차에서 감사 측이 sum/n 으로 덮어써 가렸지만 생성기 본체는 고쳐지지 않아, 11-26 04:02 자동 생성에서 **같은 값이 다시 실렸다**(`daily_review_20261126.json` 원본 `up_confirmed_mean_pnl=-0.3605`).

### 3-2. 감사 블록이 **전날 파일**을 전략별 원본으로 읽었다 (지시 #17761 4항의 그 경로)

```python
# 수정 전 (github_audit_summary.py)
track_a, ta_reason = _load_json(EVAL_DIR / "gpt_85th_track_a_20261125.json")   # 11-25 산출물
... by_rule[rule] = track_a.p1[rule].confirmed_0400                             # 381 + 9
```
11-26 07:15·07:25 GitHub 게시본 실측:

| 필드 | 07:25 게시본(`bb1ca9b`) |
|---|---|
| `confirmed_by_cutoff.UP` | 161 |
| `confirmed_by_cutoff.by_rule` | **UPBIT_GEN3 381 · UP_ZVOL_GATE 9** ← 11-25 값 |
| `confirmed_by_cutoff.by_rule_source_ts` | **2026-11-25T07:50** |
| `confirmed_metrics.n / sum / mean` | **미확인 / 미확인 / 미확인** |
| `after_cutoff.confirm_unknown_portfolio` | **5** ← 11-25 값 |
| `consistency.ok` | **false** |

### 3-3. JSON 이 `'발송 시도'` 로 끝나 있었다

`meta.telegram` 은 **발송 전에** 쓰이고 이후 갱신되지 않았다. 실제 서버 접수 기록(마커 `auto_report_sent_20261126.json`, 원장 `auto_report_delivery.jsonl`)에는 `ok=true, HTTP 200, message_id=897` 이 있는데도 JSON 만 보면 "시도"로 읽힌다.

---

## 4. 수정 내용

### 4-1. `research/daily_report_generator.py`

1. **`market_pnl(tracks)` 신설** — 손익 블록(이벤트 기준/04:00 확정 기준·3슬롯·MDD·승수)을 함수로 분리. 생성기와 회귀 검증이 **같은 코드**를 쓴다(검증이 로직을 복제하면 생성기가 틀려도 통과한다). `mean_confirmed` 는 소수 6자리.
2. **`up_headline(markets, delivery, lo_ep, hi_ep)` 신설** — UP 헤드라인을 한 시장·한 창·한 컷오프의 확정분으로 계산:
   - `up_confirmed_n / sum / mean` = GEN3+ZVOL **같은 분모** (`sum/n`, 6자리)
   - `up_confirmed_by_track` = 트랙별 `{event, confirmed, after, unknown, n, sum, mean, wins}`
   - `up_confirmed_gen3_*` / `up_confirmed_zvol_*` 분리 필드
   - `up_event_in_window(183)` · `up_event_with_portfolio(184)` · `up_portfolio_event_in_window(1)` · `up_portfolio_confirm_unknown(1)`
   - `up_confirmed_slot3_return` · `up_confirmed_slot3_mdd` · `up_confirmed_wins`
   - `rec_ids_proven_sent` = **창 내 10건**, `rec_ids_linked_ledger_total` = **17건**(창 밖 7 포함)으로 분리
3. **`track_block`** 에 `confirmed_wins_window` 추가(트랙 승수 합 검산용).
4. **`delivery_block`** 에 `messages_by_kind` 추가 — tag 말머리로 `[04시 종합 보고]`/점검/모의 속보/정기/실전 추천/기타 분류.
5. **발송 후 JSON 되쓰기** — `meta.telegram` 을 `발송 완료`/`중복 가드`/`발송 실패`로 갱신하고 `meta.telegram_result`(message_id·http_status·stages·재발송 여부)를 넣는다. 다음 회차부터 '발송 시도'로 끝나지 않는다.

### 4-2. `research/github_audit_summary.py`

1. **`_section_performance` 전면 교체** — 원본은 `daily_review_YYYYMMDD.json` **하나**뿐.
   - `confirmed_by_cutoff.by_rule` ← `markets.UP.tracks` (같은 파일·같은 창)
   - `confirmed_metrics`(n·sum·mean·wins·3슬롯·MDD) ← `headline` + 교차 확인용 `markets.UP.pnl`
   - `event_basis`(183·184·포트폴리오 1) · `after_cutoff`(22·포트폴리오 미확인 1)
   - `source_alignment{file_date, cutoff_date, same_date, files_used:[1개], no_cross_date_source, removed_source}`
   - `consistency{ n_match, sum_match, mean_match(|mean-sum/n|<1e-6), gen3_distinct_from_total, same_date_source, ok }`
   - `correction.before` = `P86_BEFORE_0720` (07:15 게시본 실측 기록), `after` = 현재 값
   - 청산 0건이면 `ok=null` + `zero_liquidation_case=true` (0으로 위장도, 실패로 몰지도 않음)
2. **`_section_report_delivery` 신설** — 예약 회차(`runs/20261125T190053Z`) · 중복 가드 마커 · Telegram API 응답 원장(ok/HTTP/message_id)을 대조해 `audit.report_delivery` 로 게시. `resend.performed=false`.
3. `schema_version` `audit/1.0-p85` → **`audit/1.1-p86`**, `pending_followup` 의 옛 문구(“헤드라인 정정 필요”)를 현재 상태로 교체.

---

## 5. 회귀 검증 3케이스 — 전부 PASS

`python3 research/.p86_track_a/regression_p86.py` → `research/.p86_track_a/regression_p86.json` (`all_ok: true`)

| 케이스 | 기대 | 실측 | 판정 |
|---|---|---|---|
| **(a) 2026-11-25** | 390건 · -16.431%p · -0.042131%/건 (GEN3 381·-15.046 / ZVOL 9·-1.385), 이벤트 432, 이후 42 | 동일 | **PASS** |
| **(b) 2026-11-26** | 161건 · -29.386%p · -0.182522%/건 (GEN3 151·-54.434 / ZVOL 10·+25.048), 이벤트 183, 이후 22, 3슬롯 -0.8747, MDD 1.925 | 동일 | **PASS** |
| **(c) 청산 0건** | n=0 · 합계·평균 `null`(해당없음), 감사 `ok=null` + `zero_liquidation_case=true` | 동일 | **PASS** |

검증 방법(중요):
- (a)는 **라이브 재현이 불가능**하다. GEN3 장부가 `CLOSED_KEEP=600` 으로 잘려 11-25 04:00 시점 423건 중 375건만 남았다(지금 돌리면 338건). 그래서 **11-25 04:00 산출물의 `trades_window + liquidation_timeline`(그 시점 스냅숏)** 을 장부 모양으로 되살려 같은 `track_block → market_pnl → up_headline` 경로에 넣었다. 확정 시각은 `exit_ep + confirm_lag_sec` 로 **초 단위**까지 복원했다(분 단위로 자르면 04:00:21 확정이 04:00:00 으로 새어 42건이 0건이 된다 — 처음 시도에서 실측).
- (b)는 같은 스냅숏 재현 + **라이브 생성기 실행 결과**(`live_11-26.json`)를 함께 대조했고, GEN3 단독 값이 전체 값과 섞이지 않는 것까지 확인했다.
- (c)는 빈 장부 + 합성 `daily_review` 로 감사 블록까지 확인했다.

---

## 6. 11-26 정정본 (재생성이 아니라 '스냅숏 보존 정정')

| 파일 | 정정 전 sha256 | 정정 후 |
|---|---|---|
| `daily_review_20261126.json` | `9b2d2a54…20fc29` | headline·meta.telegram·delivery 종류별·pnl 6자리 |
| `daily_review_20261126.md` | `b27c6a74…bca1b9` | 정정 이력 1줄 + 경계 줄(실제 1회 발송 표기) |

정정 내용:
- `headline` → 2절 표 전체(`up_confirmed_mean_pnl=-0.182522`, by_track, 이벤트/이후/포트폴리오, 3슬롯·MDD)
- `headline.correction` = {정정 전 -0.3605·rec 17 → 정정 후 -0.182522·rec 10, 왜, 스냅숏 보존 사유, 재발송 false}
- `meta.telegram` `발송 시도` → **`발송 완료`**, `telegram_result{message_id 897, http 200, accepted_at 04:02:14, stages}` 
- `delivery.messages_by_kind` = {periodic_report 21, mock_flash 13, daily_report_0400 1}
- `markets.UP.pnl.mean_confirmed` = -0.1825 → **-0.182522**(6자리)

**왜 생성기로 다시 돌리지 않았나(실측)**: 07:26 에 같은 컷오프로 생성기를 재실행하면 이벤트가 **183 → 185**, 04시 이후 확정이 **22 → 24**, 원장 연결이 **17 → 22** 로 바뀐다. 04:00 이후에 기록된 청산(exit 시각은 창 안)이 소급 편입되기 때문이다. 지시가 준 값(183/22/1)은 **04:00 스냅숏**이므로, 스냅숏은 그대로 두고 틀린 필드만 같은 파일의 같은 원본으로 다시 계산했다. 생성기 본체는 다음 04:00 회차부터 새 로직으로 돈다.

---

## 7. GitHub 게시 검증 (실제 5분 자동 회차)

- 경로: `📊-업비트-전진검증-채점` check.sh → `push_dashboard_api.py` → `data/status.json`(`bcfe534`) + `collab_ledger.push_latest` → `monitor/latest.json`
- **07:30 회차 `b50dff407ed803143694d27c0c3ddba5f221752c`** (07:30:44 KST, 하트비트 `07:30:46 quiet db=replica 14s`) — headline·by_rule·consistency·`report_delivery` 반영
- **07:35 회차 `0afa3b53a6e4e4c0e1722adbf73257b659da9b53`** (07:35:13 KST, 하트비트 `07:35:15 quiet db=replica 18s`) — 최종 코드 상태(발송 경로별 합계 분리)
- 파일: https://github.com/mju1417-max/market-dashboard/blob/main/monitor/latest.json

| 필드 | 수정 전 `bb1ca9b` (07:25) | 수정 후 `0afa3b5` (07:35) |
|---|---|---|
| `file` / `cutoff_kst` | daily_review_20261126 / 04:00 | 동일 |
| `by_rule` | GEN3 **381**, ZVOL **9** (11-25) | GEN3 **151**, ZVOL **10**, GEN2 0 |
| `n` (by_rule 합) | 미확인 (합 390) | **161** (합 161 일치) |
| `sum_pnl_pct` | 미확인 | **-29.386** (by_rule 합 -29.386, 차 0.0) |
| `mean_pnl_pct` | 미확인 (원본 -0.3605) | **-0.182522** (sum/n 과 차 0.0) |
| `wins / slot3 / MDD` | 미확인 | **62 / -0.8747% / 1.925%** |
| `event_basis` | 183 (합계 미확인) | **183**(+포트폴리오 1=184, 합 -71.922, 평균 -0.3930, 승 66) |
| `after_cutoff` | UP 22 · 포트폴리오 미확인 **5** | UP 22 · 포트폴리오 미확인 **1** |
| `consistency.ok` | **false** | **true** (n/sum/mean/same_date 전부 true) |
| `report_delivery` | 없음 | **897 / ok true / HTTP 200 / 마커 일치 / 재발송 false** (`b50dff4` 부터) |
| `separation` 발송 종류 | 없음 | periodic 21 · mock_flash 13 · daily_report 1 = **35** (시장 원장 합 34 + 04시 보고 원장 1) |
| `schema_version` | audit/1.0-p85 | **audit/1.1-p86** |

3시장 원장 대조(같은 04:00 창):
- UP: `forward_trades_gen3.json` 151 + `forward_trades_zvol.json` 10 = **161** — 감사·보고서와 일치.
- KR: `forward_trades_kr_s16/vcp.json` 창 내 청산 **0** (KR 장부 closed 0, 마지막 채점 `2026-11-24T22:03` — KR 채점 공백은 P0-2 소관).
- US: `forward_trades_gen16/wave.json` 창 내 청산 **0** (보존 35+2건 모두 창 밖).

---

## 8. 04시 발송 증거 (897) — 재발송 없음

| 단계 | 값 | 출처 |
|---|---|---|
| 예약 회차 | `runs/20261125T190053Z` (04:00:53 KST, 컷오프 +53초) | `scheduled-actions/🌅-매일-04시-종합-성과-리뷰-보고서/runs/` |
| 중복 가드 마커 | `20261126` / `2026-11-26 04:00` / sent_at **04:02:09** / message_id **897** / mock **false** | `research/.daily/auto_report_sent_20261126.json` |
| Telegram API | sendMessage **ok=true** / **HTTP 200** / message_id **897** / 04:02:14 / text_sha16 `b386f2813045ecbc` / tag `[04시 종합 보고 · 2026-11-26]` | `research/.daily/auto_report_delivery.jsonl` |
| 전달 단계 | ① 서버 접수 **O** ② 단말 수신 **미측정** ③ 열람 **미측정** | 봇 API 한계 |
| 재발송 | **0회**(이번 정정 포함) | `resend.performed=false` |

`JSON 의 '발송 시도'` 는 위 표의 ①을 부정하는 값이 아니라 **생성 시점의 사전 라벨**이었다. 정정본은 `발송 완료` + `telegram_result` 로 바꿔 같은 JSON 만 봐도 ①이 확인되게 했다.

---

## 9. 추천 참조 · 원장 연결 · 발송 종류별 (이번 창 11-25 04:00~11-26 04:00)

| 구분 | 건수 | 내용 |
|---|---:|---|
| 이번 창 `message_link` 참조 rec_id | **10** | 전부 `UP_ZVOL_GATE` 모의 체결/청산 속보(message 850·852·853·855·861·862·864) — **실전 추천 0** |
| `rec_ledger.message_link` 전체 | **17** | 창 밖 7건(11-24 07:38~09:25: 718 점검 1 + 742 등 모의 속보 6) |
| 실전 추천 발송 | **0** | — |
| 점검 메시지 | **0** (창 내) | 718 점검은 11-24 |
| 모의 속보 | **13** | UP 12 + US 1 |
| 30분 정기(`[정기 · 업비트]`) | **21** | 04:03~14:05, **0원 텔레그램 직송**(AI 호출 0 — UP 액션 정의 경로) |
| 04시 종합 보고 | **1**(창 내 825, 11-25 04:00:35) + 897(창 밖, 11-26 04:02) | `.daily/auto_report_delivery.jsonl` |

`rec_ids_proven_sent` 가 이전에는 **전체 원장 연결(17)** 을 가리켜 창 성과와 섞였고, 본문 문장은 10건이라고 적어 **같은 JSON 안에서 두 수가 충돌**했다. 정정본은 10(창 내)과 17(전체)을 필드로 분리했다.

---

## 10. AI 호출 실측 vs 계정 크레딧

| 구분 | 값 | 근거 |
|---|---|---|
| AI 작업(핸드오프) 10건? | **8건** | `handoffs/*/meta.json` 생성·갱신 시각이 창 안: 85차 트랙 A·B·C·D·E(06:58~07:23), GitHub 감사 연동(08:27), 감사 정정(10:14), US 절체(10:20) |
| 예약 액션이 AI를 깨운 횟수 | **2회** | `scheduled-actions/*/runs/` 중 `[report]/[page]` 단계가 있는 회차: 04시 리뷰(04:00), US 절체(10:20) |
| Python만 돈 회차 | 다수(0원) | 5분 채점 288회/일 · 30분 정기 21회 · 수집·백필 — AI 호출 0 |
| **AI 호출 합계(실측 가능분)** | **10회** (8 핸드오프 + 2 예약) | 위 두 표 |
| 계정 크레딧 차감 | **미확인** | 앱 계정 화면 전용 — Python/도구로 조회 불가. 호출 수와 크레딧 소모를 **같다고 단정하지 않는다** |

---

## 11. 남은 결함 · 다음 조치

1. **지연 확정 소급 편입(구조)**: 생성기는 "지금 장부에 있는 행"을 창으로 자른다. 04:00 이후 기록된 청산(exit 시각은 창 안)이 다음 재생성에 편입돼 이벤트·이후 확정 수가 늘어난다(실측 183→185, 22→24). → 장부에 **기록 시각(settled_at) 컷오프**를 추가해 `event_in_window_recorded_by_cutoff` 를 별도로 남기는 변경이 필요(운영 코드 변경이라 승인 대상).
2. **11-25 파일 headline**: GEN3 단독(-0.0395) 그대로. 그 파일의 `pnl.confirmed_0400`(=-0.042131)이 정본이며 현재 감사는 11-26 파일만 읽으므로 영향 없음. 필요하면 같은 방식(스냅숏 보존)으로 정정 가능.
3. **KR 채점 공백**: `forward_trades_kr_s16/vcp.json` 마지막 채점이 11-24(22:03/15:59) — 11-25 장마감 채점이 없다. P0-2(중단 원인·복구) 소관으로 넘긴다.
4. `audit.performance_0400` 는 04:00~다음 04:00 사이 내내 **직전 04:00 회차 파일**을 싣는다(설계). `source_ts`·`cutoff_kst` 로 구분되지만, 04:00 이전 시간대에는 전날 값이라는 표기를 한 줄 더 넣는 것이 좋다.

---

## 12. 산출물 · 재현 명령

- 정정본: `research/evaluation_summaries/daily_review_20261126.json` · `research/reports/daily_review_20261126.md`
- 원본 백업: `research/.p86_track_a/backup/daily_review_20261126.{json,md}.before_p86`
- 회귀: `research/.p86_track_a/regression_p86.py` → `regression_p86.json`
- 정정 스크립트: `research/.p86_track_a/correct_daily_review_20261126.py`
- 이 보고서: `research/reports/gpt_86th_track_a_20261126.md` · `research/evaluation_summaries/gpt_86th_track_a_20261126.json`

```sh
python3 research/.p86_track_a/regression_p86.py                       # 3케이스
python3 research/daily_report_generator.py --cutoff "2026-11-26 04:00" \
        --out-md tmp/x.md --out-json tmp/x.json                       # 라이브 재현(161/-29.386/-0.182522)
python3 -c "import sys,json;sys.path.insert(0,'research');import github_audit_summary as A;print(json.dumps(A.build({},budget_s=10)['performance_0400']['consistency'],ensure_ascii=False))"
```

**경계**: 운영 예약·전략·실거래 **변경 0**, 텔레그램 **재발송 0회**, 수정은 보고 생성기·감사 요약·11-26 정정본에 한정.
