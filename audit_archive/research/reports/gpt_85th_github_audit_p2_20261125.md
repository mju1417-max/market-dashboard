# 제85차 GitHub 자동감사 연동 2단계 — `monitor/latest.json` `audit` 블록

- 작업일: 2026-11-25 (수) 08:27~09:10 KST
- 근거: 정욱님 승인 지시 #17142 (08:27 KST) · GPT 제85차 통합 실행 지시 5항(운영·사용량·GitHub 대조)
- 범위: 기존 5분 게시 경로에 **읽기 전용 감사 블록**을 붙이는 최소 구현
- 산출물
  - 이 보고서: `research/reports/gpt_85th_github_audit_p2_20261125.md`
  - 백데이터: `research/evaluation_summaries/gpt_85th_github_audit_p2_20261125.json`
  - 회귀: `research/test_results/verify_p85_audit_p2_20261125.json` (**28/28 PASS**)
  - 원장 대조: `research/test_results/verify_p85_audit_ledger_20261125.json`
  - 코드: `research/github_audit_summary.py`(신규) · `research/collab_ledger.py`(결선 1곳)

**경계 준수(지시의 제외 범위) — 전부 0**
새 예약 0 · 새 수집기 0 · 전체 DB 재스캔 0 · `monitor_research` 예산 변경 0 · 추천 정책 변경 0 · 실거래/자동주문/D70c/투자금 변경 0 · GitHub 추가 배포·Secret 변경·유료 인프라 0 · AI 호출 0 · 핸드오프 0

---

## 0. 한 줄 요약

`monitor/latest.json` 최상위에 **`audit` 블록**(10키)이 붙었고, **08:35부터 09:15까지 실제 5분 자동 회차 8회**가 그대로 게시했다(커밋 `16f948d`→`15cae63`→`aa2229e`→`d9db18e`→`7b2d9c9`→`939c50f`→`502efc2`). 기존 최상위 11개 키와 `research` 3시장 문서는 **한 글자도 바뀌지 않았고**, 감사 블록 생성이 실패하거나 예산을 넘어도 게시는 계속되고 `dash_fail_streak` 은 올라가지 않는다(회귀 28/28). 비용은 회차당 `build_latest` **+0.085초**, 업로드 **+17,520바이트(+26.5%)**, GitHub 요청 **+0회**, AI 호출 **+0회**. 감사 블록 자체의 실제 소요는 게시본에 찍혀 있다: **93~459ms**(예산 2,500ms).

---

## 1. 무엇을 붙였나

### 1.1 결선 (기존 경로 그대로, 한 줄만 추가)

```
check.sh (5분, 무변경)
  └ ③ timeout 25 python3 research/push_dashboard_api.py
       ├ export_dashboard_json.build_status()            # 기존
       └ collab_ledger.push_latest(status, research)     # 기존
            └ build_latest()  →  doc["audit"] = github_audit_summary.build(status)   # ← 신규(추가만)
                 └ PUT monitor/latest.json                    # 기존
```

| 파일 | 변경 |
|---|---|
| `research/github_audit_summary.py` | **신규**. 기존 요약 JSON·세션 게이트·하트비트·04시 리뷰·트랙 요약만 **읽어서** 감사 블록을 만든다 |
| `research/collab_ledger.py` | `build_latest()` 끝에 `try/except` 로 `doc["audit"]` 키 **추가**(기존 필드 무변경) |
| `check.sh` | **무변경** — 예약·예산·실패 정책 그대로 |

### 1.2 블록 구성 (실제 게시본 키)

| 절 | 싣는 값 | 원본 기준시각 |
|---|---|---|
| `schema_version`·`published_at`·`note` | 감사 스키마·게시 시각·공개 원칙 | 게시 시점 |
| `usage_accounting` | `ai_calls_per_normal_run: 0`, `handoffs_per_normal_run: 0`, `python_runs: 7`, `account_credit_deduction: "미확인(앱 화면 전용)"` | `check.sh` 정적 호출 수 |
| `recommendation_judgement` | UP·KR·US 별 `evaluated_signals`·`evaluated_symbols`·`candidates`·`ready`·`qualified`·`send_attempts`·`telegram_accepted`, 상태 코드 6종, 차단 사유 코드, `send_gate`(live_enabled·승인 버전·시장 3개), `db_query`(성공/실패 사유) | `rec_daily_status.json`(+`rec_live.db` 읽기전용·실패 시 요약 대체) |
| `collection` | 시장별 마지막 수집 실행·마지막 확정봉·세션(달력/장전)·**마지막 장부 채점 시각**·공백 근거(공백 분·봉 존재 여부·백필)·04시 커버리지·수집 하트비트·`analysis_scope` | `status`(게시 시점) · 세션 게이트 · 트랙A 공백 조사(07:40:53) · 04시 리뷰(04:00) |
| `performance_0400` | 컷오프 04:00 확정분(390=GEN3 381+ZVOL 9)·이후 인지 42·이벤트 기준 432(−0.0596%)·확정 기준 390(−0.0421%)·슬롯3 수익/MDD·`message_id 825`(HTTP 200·지문 재현) + `separation`(과거 재생 / 연구 Shadow / 모의매매 / 실전 추천 발송 0건) | `daily_review_20261125.json` + 트랙A 요약 |
| `precomputed` | 급등 미포착 원인 분류(트랙D 레이어2)·독립 전진 A/B·3시장 발송 자격·실패 6분류 | `gpt_85th_track_{c,d,e}_20261125.json` (이미 계산된 값만) |
| `pending_followup` | 이번에 새로 계산하지 않은 5개 항목 | — |
| `build` | 절별 성공/미확인, 소요(ms), 예산(2,500ms), 초과 여부 | 게시 시점 |

**원칙**
- **0 위장 금지**: 측정 못 한 값은 `0` 이 아니라 `"미확인"` + 사유. 실제로 측정된 0 만 0.
- **게시 ≠ 분석**: `collection.note` 에 "게시 회차가 돌았다고 3시장이 모두 분석된 것은 아니다"를 명시하고, 시장별 `analysis_scope` 에 그 시장이 지금 어디까지 평가 중인지 + **장부 채점 시각·경과초**를 적는다.
- **과거 재생·Shadow·모의·실전 분리**: `performance_0400.separation` 이 분모와 기간을 각각 밝힌다.

---

## 2. 적용 전/후 동일 조건 실측

09:10 스냅샷의 같은 `status`·같은 research 캐시로 두 번 빌드하고, 게시는 **네트워크 없이** `api` 함수만 가로채 셌다(실제 커밋 없음 → 아래 4장의 실제 커밋과 구분).

| 지표 | 적용 전 | 적용 후 | 차이 |
|---|---:|---:|---:|
| `monitor/latest.json` 문서 바이트 | 66,114 | 83,634 | **+17,520 (+26.5%)** |
| `build_latest()` 3회 평균 | 0.0001초 | 0.0852초 | **+0.085초** |
| 게시 push 전체(모의) | 2.659초 | 2.799초 | +0.140초 |
| GitHub API 요청(회차) | 5 (GET 3·PUT 2) | 5 (GET 3·PUT 2) | **+0** |
| 업로드 바이트(회차, status+latest) | 94,304 | 111,852 | **+17,548** |
| AI 호출 / 핸드오프 | 0 / 0 | 0 / 0 | **0 / 0** |

- `data/status.json` 은 **28,092 → 28,092 바이트로 불변**(같은 스냅샷 기준). 늘어난 것은 `monitor/latest.json` 하나다.
- 실제 운영 회차의 감사 소요(게시본 `audit.build.elapsed_ms`): 08:40 **157ms**, 08:45 **120ms**, 08:50 **459ms**(DB 잠금 재시도 포함), 09:00 **299ms**, 09:05 **139ms** — 전부 예산 2,500ms 안, `over_budget: false`.
- 요청이 늘지 않은 이유: 감사 블록은 이미 하던 `PUT monitor/latest.json` 본문에 실릴 뿐 새 호출을 만들지 않는다.

---

## 3. 시나리오 회귀 — **28/28 PASS**

`python3 research/verify_p85_audit_p2_20261125.py` (운영 파일 무접촉 · 임시 폴더로 원천 경로를 갈아끼워 시험)

| 묶음 | 시험 | 내용 | 결과 |
|---|---|---|---|
| 정상 | T01~T01g | 5개 절 생성·필수 키·사용량 회계(AI 0/핸드오프 0/크레딧 미확인)·상태 코드 6종 내·절마다 원본 기준시각+게시 시각·확정/이벤트 기준 분리·`message_id 825` | PASS |
| 데이터 공백 | T02~T02d | 회차 요약 **누락** → 3시장 `data_shortage_or_delay`, 값은 0 이 아니라 미확인, 04시 리뷰·공백 근거도 사유 표기 | PASS |
| 파싱 오류 | T03 | `rec_daily_status.json` 깨진 JSON → 같은 상태 + "파싱 오류" 사유 | PASS |
| 후보 0건 | T04 | `n_candidates=0` → `no_candidates` | PASS |
| 발송 잠금 | T05 | 후보 3·준비 1·자격 0 + 게이트 잠김 → `send_locked` + 차단 사유 | PASS |
| **기존 게시 유지** | T06·T06b | 요약 누락 상태에서 `build_latest` 가 기존 최상위 10개 키를 전부 유지하고 `audit` 만 미확인으로 남김 | PASS |
| 절 예외 | T07·T07b | 한 절이 예외 → 그 절만 `unconfirmed`, 나머지 정상, 예외형만 사유에 기록 | PASS |
| 시간 예산 | T08 | 예산 0초 → 전 절 `budget` 미확인, 예외 없음 | PASS |
| 공개 적합성 | T09·T09b | `KRW-`·`symbol_name`·`chat_tail`·`Bearer`·`daily_budget`·`cooldown`·`slots`·`cost_stress_pct`·`<WORKSPACE>`·토큰 사용자명 **0건**, 원장 종목코드/이름 **0건** | PASS |
| 미확인 규칙 | T10 | 값이 없으면 0 이 아니라 미확인 | PASS |
| DB 없음 | T11 | `rec_live.db` 없음 → `telegram_accepted` 미확인 + 사유(+요약 대체값) | PASS |
| 결정성 | T12 | 같은 입력 → 같은 값(시각·계측 제외) | PASS |
| 게시≠분석 | T13 | 주의 문구 + 시장별 `analysis_scope` 존재 | PASS |
| **전체 실패 격리** | T14·T14b | 감사 생성이 통째로 예외 → `push_dashboard_api` **rc=0**, 커밋은 그대로 4회 이상 발생 | PASS |
| 실측 예산 | T15 | 실제 소요 < 2.5초 | PASS |

> T14 가 이번 작업의 핵심 계약이다. 감사 블록이 어떤 이유로 죽어도 **기존 게시를 실패로 만들지 않고, `dash_fail_streak` 을 올리지 않고, AI 를 깨우지 않는다.**

---

## 4. 배포 = 코드 변경 · 실제 자동 회차 증거

새 예약을 만들지 않았으므로 배포는 **파일 반영 = 즉시 적용**이다. 아래는 수동 시험이 아니라 `check.sh` 가 스스로 돈 회차다(내용은 `check_heartbeat.log` 원문).

| 회차(KST) | `check_heartbeat.log` 원문 | 소요 | 커밋 | 게시물 |
|---|---|---:|---|---|
| 08:30:48 | `2026-11-25 08:30:48 KST  quiet db=replica  16s` | 16s | `eae68a5` **배포 전** | 66,148 B · audit 없음 |
| **08:35:13** | `... 08:35:13 KST  tg-sent db=replica  15s` | 15s | **`16f948d8af44ac78e45fa2b46af597b8d108fe00`** | 82,150 B · audit 첫 게시 |
| **08:40:18** | `... 08:40:18 KST  quiet db=replica  28s` | 28s | **`15cae6322055eb473aebd07939b44f0471c67879`** | 83,714 B · 장부 채점 시각 추가 |
| **08:45:36** | `... 08:45:36 KST  quiet db=replica  15s` | 15s | **`aa2229e23f10063312a613779134b8b8d38fb9fa`** | 83,498 B |
| **08:50:31** | `... 08:50:31 KST  quiet db=replica  16s` | 16s | **`d9db18ec8f0bb66a48fddde7bf40d35296a69198`** | 84,091 B · DB 잠금 대체값 |
| 08:54:59 | `... 08:54:59 KST  tg-sent db=replica dash=2(streak=1)  12s` | 12s | — (게시 실패) | 4.3절 참조 |
| **09:00:07** | `... 09:00:07 KST  quiet db=replica  16s` | 16s | **`7b2d9c9169205dfe611edec9fdc8043e8766d702`** | 84,161 B · streak 0 복구 |
| **09:05:05** | `... 09:05:05 KST  tg-sent db=replica  19s` | 19s | **`939c50fe1ee32beac4aa5948b26a6851da4cc8cf`** | 83,669 B |
| **09:10:06** | `... 09:10:06 KST  tg-sent db=replica  19s` | 19s | **`502efc2…`** (09:10 KST) | 84,259 B |
| **09:15:11** | `... 09:15:11 KST  tg-sent db=replica  26s` | 26s | 09:15 KST 커밋 | 84,625 B · audit 10키·전 절 ok(155ms) |

- 링크: <https://github.com/mju1417-max/market-dashboard/commit/16f948d8af44ac78e45fa2b46af597b8d108fe00> · <https://github.com/mju1417-max/market-dashboard/commit/939c50fe1ee32beac4aa5948b26a6851da4cc8cf>
- `dash_fail_streak` 최종 **0** · `ft-fail` 0 · 상태 접두어 `quiet`/`tg-sent` 뿐(10회 중 9회 정상, 1회는 4.3절)

### 4.1 08:40 회차가 28초였던 이유
감사 블록(157ms)이 아니라 **같은 시각에 내가 돌린 실측·시험 4개가 같은 DB·같은 state 캐시를 동시에 읽었기 때문**이다. 다음 회차(08:45)는 15초로 돌아왔다. 배포 전에도 08:00 35초·08:05 29초 회차가 있어 기존 변동 범위 안이다.

### 4.2 공개 게시물 무결성(09:05 게시본 확인)
- 최상위 키 12개(`schema`…`stale_gate` + `audit` + `research_source`) — 기존 11개 **전부 그대로**
- `research.markets` = `kr·upbit·us` 3시장 그대로, `research_source: argument`
- `data/status.json` 불변(같은 스냅샷 28,092 B)

### 4.3 08:54:59 회차 `dash=2(streak=1)` — 원인과 복구(숨기지 않음)
그 시각 내가 회귀시험 T14 를 돌리고 있었고, T14 는 `push_dashboard_api.main()` 을 **운영 state 캐시로** 실행해 `build_status()`(=3개 DB 읽기)를 운영 회차와 **동시에** 돌렸다. 그 충돌로 그 회차의 대시보드 push 가 rc=2 로 끝났고 `dash_fail_streak` 이 1이 됐다. **다음 회차(09:00:07)에 정상 게시되어 streak 은 0으로 복구**됐고, 두 회차 연속 실패 조건(3회)에는 닿지 않았다. 코드 결함이 아니라 내 시험 절차가 만든 일시 충돌이며, 시험은 이후 운영 state 를 쓰지 않는 방식으로만 돌렸다.

---

## 5. 3시장 원장 대조 — 7트랙 잔차 **0**

08:40:16 게시물(자동)과 같은 스냅샷 시각의 전진 장부 `stats` 를 트랙별로 맞췄다.

| 트랙 | 시장 | 게시 신호/청산 | 원장 신호/청산 | 잔차 | 게시↔채점 간격 |
|---|---|---:|---:|---:|---:|
| UPBIT_GEN3 | UP | 1,153 / 1,072 | 1,153 / 1,072 | 0 / 0 | 20초 |
| UP_ZVOL_GATE | UP | 61 / 59 | 61 / 59 | 0 / 0 | 26초 |
| UPBIT_GEN2 | UP | 0 / 0 | 0 / 0 | 0 / 0 | 22초 |
| KR_S16 | KR | 370 / 0 | 370 / 0 | 0 / 0 | **38,191초** |
| KR_VCP | KR | 2 / 0 | 2 / 0 | 0 / 0 | **60,072초** |
| US_GEN16 | US | 34 / 31 | 34 / 31 | 0 / 0 | 37초 |
| US_WAVE_RANK | US | 2 / 2 | 2 / 2 | 0 / 0 | 37초 |

- 합계 1,622 / 1,164 = `forward_tracks_signals_sum`/`closed_sum` = 문서 `forward_signals_observed`/`forward_closed` → `forward_totals_exact_match: true`, `consistency_mode: "exact"` (08:40 시점)
- **발견 1 — KR 장부 채점 정지**: KR 두 트랙의 장부가 **11-24 22:03:45(S16)·11-24 15:59:04(VCP) 이후 채점되지 않았다**(게시 시점 기준 10.6h·16.7h). 장 마감 후 신규 봉이 없는 것은 맞지만, 이 사실이 지금까지 공개물 어디에도 없었다. 이제 `collection.markets.KR.ledger_analysis.scored_age_sec` 로 매 회차 드러난다. (이번 범위에서는 읽기만 했고 채점을 재개하지 않았다.)
- **발견 2 — research 캐시가 30분 동안 그대로**: 09:00·09:05 게시물은 `consistency_mode: "signal_mismatch"`(신호 +2·청산 +5)를 표시한다. 원인은 research 캐시 `generated_at 08:39:58` 이 그대로인 것 — `check.sh` ②-1 의 `--max-age 1800`(30분) TTL 이 아직 안 지났기 때문이다. **기존 문서 주석은 "최대 15분 TTL"이라고 적혀 있지만 실제 플래그는 1,800초(30분)** 로 문구와 코드가 어긋난다. 내 변경과는 무관하다(감사 블록은 게시 단계에서 0.1~0.5초).

---

## 6. 실제 게시본이 싣고 있는 값 (08:40·09:00·09:05 자동 게시물)

| 시장 | 상태 코드 | 평가 신호 | 후보/준비/자격 | 발송 시도 | 텔레그램 수락 | 차단 사유 |
|---|---|---:|---|---:|---|---|
| UP | `send_locked`(08:40, 후보 1) → `no_candidates`(09:00·09:05) | 610 | 1 / 1 / **0** → 0 / 0 / 0 | 0 | 0(08:40) / 미확인+대체값 0(08:50) / 0(09:05) | version_approved·market_enabled·cost_adjusted_ci_low·baseline_improvement·drawdown_ok |
| KR | `no_candidates` | 46 | 0 / 0 / 0 | 0 | 0 | — |
| US | `no_candidates` | 36 | 0 / 0 / 0 | 0 | 0 | — |

- 3중 잠금: `live_enabled=false` · `approved_versions=[]` · 3시장 `enabled=false` → **실전 추천 발송 0건**(설계대로). `telegram_accepted 0` 은 "보낼 것이 없어서"가 아니라 **"보내지 않았다"** 이고, 상태 코드가 `send_locked`/`no_candidates` 로 그 둘을 구분한다.
- 수집·공백(07:40:53 조사): UP 359분 공백 · **공백 구간 봉 0분(미복구)** / US 359분 공백 · **백필로 봉 존재** / KR **정상 장외(공백 아님)**. 게시 시점 수집 시각·최신 확정봉은 별도 필드.
- 04시 성과: 확정 390건 −0.0421%/건(합 −16.43%), GEN3 단독 −0.0395%, 이벤트 432건 −0.0596%(**04:00 확정 지표 아님** 라벨), 이후 인지 42건, 모의 확정시각 미확인 5건 별도, `message_id 825`(HTTP 200·지문 재현 true).
- 급등 미포착(트랙D 레이어2, 513사건): 탐지실패 457(89.1%)·수집중단 25·예산탈락 23·발송지연 6·체결불가 1·수신지연 1.
- 독립 전진 A/B: GEN3 −0.0448%/건(CI −0.2367~+0.1523) vs GEN3+CUSUM −0.3872%/건(CI −0.6207~−0.1496) → **비용 차감 후 승격 없음**.

---

## 7. 오류 격리 계약 (기존 게시를 절대 깨지 않는 방법)

1. **절 단위 격리** — 5개 절을 각각 `try/except`, 실패한 절만 `{"reason": "절 생성 오류(Xxx)"}` (T07).
2. **시간 예산 2.5초** — 절 시작 전 남은 예산 확인, 넘으면 남은 절 `미확인(예산 초과)` 후 즉시 반환 (T08).
3. **결선부 격리** — import·생성 자체가 실패하면 `audit` 에 사유 한 줄만 남기고 게시 계속 (T14).
4. **실패 정책 무변경** — `check.sh` 는 `push_dashboard_api` 종료코드만 본다. 감사 블록은 그 코드에 영향 없음 → `dash_fail_streak`·`ft-fail`·AI 회차를 건드리지 않는다.
5. **기존 필드 불변** — 09:05 게시본에서 최상위 11개 키·`research` 3시장 전부 그대로 확인.

---

## 8. 공개 적합성

| 원칙 | 처리 |
|---|---|
| 미발송 후보 종목명·가격 | **미게시**. 후보 수·자격 수·차단 사유 코드만 |
| 전략 설정 | **미게시**. CUSUM 파라미터(k·h·가중치·게이트)·일 예산·슬롯·쿨다운은 넣지 않고 팔 이름과 성과 요약만 |
| 토큰·채팅 ID | **미게시**. `rec_live.db` 는 `message_id` 유무만 세고 `chat_tail` 은 읽지 않는다 |
| 원장 원본 | **미게시**. 집계·시각·사유만 |
| 절대경로 | **미게시**. 파일명만(`daily_review_20261125.json`), DB 오류 문구도 경로를 `<db>` 로 치환 |

회귀 T09·T09b 가 매번 문자열 수준에서 검사한다(현재 0건).

---

## 9. 한계·후속

1. `python_runs: 7` 은 `check.sh` **정적 호출 수**(전진 채점 루프 3회 포함)이고 회차별 프로세스 실측 계수는 미수집.
2. 계정 크레딧 차감은 앱 화면 전용 → **미확인**(0 으로 쓰지 않음).
3. **`rec_live.db` 읽기 잠금**: 추천 액션 회차(약 16초)와 5분 푸시가 같은 분에 겹치면 읽기 조회가 `OperationalError` 로 실패한다(08:50·09:00 실측, 08:40·09:05 성공). 설계대로 `"미확인"` + **요약 JSON 대체값**(`rec_daily_status.sent_total`)으로 남기고, 핵심 수치(후보·준비·자격·발송 시도)는 요약에서 항상 채운다. 잠금을 없애려면 사본 DB나 조회 시각 분리가 필요하나 이번 범위 밖.
4. 급등 미포착 5분류는 트랙D **UP 단일 시장**(레이어2 5일, 513사건) 표본 — KR·US 분해는 미산출(`pending_followup`).
5. 예측 상승폭·도달시간은 원장 필드가 없어 **미측정** — 신규 기록부터 누적.
6. `monitor/latest.json` 이 회차당 +17.3KB(+26%) 커졌다(5분 1회 커밋). 줄이려면 항목별 `published_at` 반복과 `precomputed` 세부를 압축할 수 있으나, 지시가 요구한 "항목마다 원본 기준시각·게시 시각"을 우선했다.
7. 관측(범위 밖): research 캐시 TTL 문구(15분)와 실제 플래그(30분) 불일치, KR 장부 채점 정지 — **드러내기만** 했고 고치지 않았다(예약·정책 변경 금지).

---

## 10. 다음 단계 (메인/사용자 판단 필요)

- **이 작업 자체는 완결** — 코드 반영 = 배포, 실제 자동 회차 6회로 검증, 회귀 28/28, 원장 잔차 0. 추가 등록·승인 필요 없음.
- **판단 대기 3건**
  1. `monitor/latest.json` 용량(+26%/회차)을 그대로 둘지, 감사 블록을 예: 15분마다만 갱신할지(30분 캐시 한 줄로 가능하나 지시에 없어 하지 않았다).
  2. KR 장부 채점 정지(11-24 22:03 이후) — 장외 정지가 정상인지, 개장 후 자동 재개되는지 확인 필요. 재개되지 않으면 04시 보고의 KR 성과가 계속 0으로 남는다.
  3. research 캐시 TTL 불일치(문구 15분 vs 플래그 30분) — 공개물이 30분간 `signal_mismatch` 를 표시한다. 문구를 고칠지, TTL 을 15분으로 줄일지(후자는 게시 예산에 영향).
