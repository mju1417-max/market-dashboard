# 제85차 정정 — GitHub 감사 게시본 정정 · KR 채점 확인

- 작업일: 2026-11-25 (수) 10:15~10:35 KST
- 근거: 정욱님 전달 **#17243**(10:14 KST) · GPT 「GitHub 감사 게시본 정정 및 KR 채점 확인」1~4항
- 산출물
  - 이 보고서: `research/reports/gpt_85th_github_audit_fix_20261125.md`
  - 백데이터: `research/evaluation_summaries/gpt_85th_github_audit_fix_20261125.json`
  - 공백 대조 실측: `research/evaluation_summaries/gpt_85th_gap_reconcile_20261125.json`
  - 회귀(신규 22건): `research/test_results/verify_p85_audit_fix_20261125.json` (**22/22 PASS**)
  - 회귀(2단계 28건): `research/test_results/verify_p85_audit_p2_20261125.json` (**28/28 PASS**, 2건 요구 변경)
  - 원장 대조: `research/test_results/verify_p85_audit_fix_ledger_20261125.json` (**8/8 PASS**)

**경계 준수 — 전부 0**
새 예약 0 · 전체 DB 재스캔 0 · 수집기·추천 정책·실거래 변경 0 · 잠금 변경 0 · 텔레그램 발송 0 · 게시 경로 AI 호출 0.
모든 시험은 **임시 격리 디렉터리(tempfile)** 에서만 돌렸고 운영 `scheduled-actions/*/state/` 에 쓴 것은 0이다(읽기만).

---

## 0. 한 줄 요약

04시 성과의 **390건 합계 −16.431%p 옆에 GEN3 단독(381건) 평균 −0.0395 가 붙어 있던 분모 불일치**를 **−0.042131%(=sum/n)** 로 바로잡고 GEN3 381건은 `gen3_only` 행으로 분리했다. KR은 장중에 채점이 없는 일봉 트랙이라 **'후보 없음' → '채점 예정 시각(15:45) 전'** 으로 표기 규칙을 고쳤고, '후보 있으나 자격 0'은 **`qualified_zero`** 로 **`send_locked` 와 분리**했다. UP 공백 359분의 `0분`은 **`ts_utc` TEXT vs epoch 정수 비교 결함**임을 재현으로 확정했고, `34분`은 원 조회 조건이 남아 있지 않아 재현 불가로 표기했다. 캐시 주석 `15분` → **`30분(--max-age 1800)`** 로 정정한 뒤 **10:25·10:30 실제 자동 게시 커밋**에서 새 블록이 그대로 올라간 것을 확인했다.

---

## 1. 04시 성과 정정 (#17243 1항)

### 1-1. 무엇이 틀렸나

게시본 `audit.performance_0400.confirmed_metrics` 가 이렇게 나가고 있었다(10:20 커밋 기준).

```json
{"n": 390, "sum_pnl_pct": -16.431, "mean_pnl_pct": -0.0395, ...}
```

`-16.431 / 390 = -0.042131` 인데 평균만 **GEN3 단독 381건 값(−0.0395)** 이었다. 원인은 원본 필드다:
`daily_review_20261125.json → headline.up_confirmed_mean_pnl = -0.0395`. 즉 **04시 보고 생성기가 GEN3 단독 평균을 전체 평균 자리에 넣었다.**

### 1-2. 정정 후 (게시본 10:30)

|항목|before (10:20 게시)|after (10:30 게시)|
|---|---|---|
|`confirmed_metrics.n`|390|390|
|`confirmed_metrics.sum_pnl_pct`|−16.431|−16.431|
|`confirmed_metrics.mean_pnl_pct`|**−0.0395** (분모 불일치)|**−0.042131** (`mean_basis: sum/n`)|
|`gen3_only`|없음|**n 381 · sum −15.046 · mean −0.039491**|
|`by_strategy_confirmed`|없음|GEN3 381/−15.046/−0.039491 · ZVOL 9/−1.385/−0.153889|
|`consistency`|없음|n_match ✔ · sum_match ✔(차 0.0) · mean 차 2.31e-07 ✔ · GEN3≠전체 ✔ → **ok=true**|
|`correction`|없음|before/after·원본 필드명·불일치 탐지 기록|

- 집계 검증식: `n_by_rule(390) == n_total(390)`, `sum_by_rule(−16.431) == sum_total(−16.431)`, `|sum/n − mean| = 2.31e-07 < 1e-4`.
- GEN3 381 ≠ 전체 390 을 **별도 필드**로 표시(전략별 표에도 같은 값).
- 원본 생성기(`daily_report_generator.py`)는 **건드리지 않았다** — 04:00 보고를 다시 만들면 텔레그램 재발송·과거 창 혼입 위험이 있어, 게시본에서 `sum/n` 으로 우회하고 원본 수정은 `pending_followup` 에 남겼다.

### 1-3. 회귀시험 (T01~T04)

|시험|내용|결과|
|---|---|---|
|T01|실제 원장: 390건 평균 = sum/n|PASS|
|T01b|GEN3 단독 381 · −0.0395 분리|PASS|
|T01c|`consistency.ok`|PASS|
|T02|픽스처: 원본 평균 불일치(`mean_source_mismatch`) 탐지|PASS|
|T03|전략별 합계를 일부러 어긋나게 → `ok=false` (조용히 게시하지 않음)|PASS|
|T04|트랙A p1 없음 → 평균은 sum/n, GEN3는 `미확인`|PASS|

---

## 2. KR 수집·채점·추천 판단 상태 (#17243 2항)

### 2-1. 정상 일정 (코드 정적 조건)

`scheduled-actions/🇰🇷-한국주식-패턴-분석/check.sh` 280~312행:

- **수집(1분봉)**: 장중(09:00~15:45) 매 회차
- **KR_VCP 채점**: 평일 **15:45 이후** 매 회차 (일봉 확정 후)
- **KR_S16 채점**: 평일 **15:46 이후** 매 회차 (일봉 확정 후)
- **장중에는 일봉 채점이 없다** — 후보 0 이 '시장에 후보가 없다'는 뜻이 아니다

### 2-2. 오늘 실제 실행 로그

|항목|실측|판정|
|---|---|---|
|수집 하트비트|09:04:17 `tg-sent 21s` · 09:09~10:14 매 회차 `quiet 20~21s` (실패 0)|정상|
|세션 게이트|`in_session` · `trading_day=true` (10:14:01)|정상|
|DB 최신 봉|**10:22** · 개장 후 286분 · 17,934봉 · 444종목|정상|
|KR_S16 장부 `last_run_at`|**2026-11-24T22:03:45**|어제 장마감 후 마지막 채점|
|KR_VCP 장부 `last_run_at`|**2026-11-24T15:59:04**|어제 장마감 후 마지막 채점|

→ **오늘 15:45/15:46 전에는 신규 채점이 존재할 수 없다.** 기존 표기 `no_candidates / 보낼 종목 없음` 은 사실과 다른 인상을 준다.

### 2-3. 표기 규칙 변경

|상황|이전|이후|
|---|---|---|
|장전·장중, 장부 오래됨|`no_candidates`|**`scoring_pending`** — "채점 예정 시각(15:45) 전 — 개장 중에는 일봉 채점이 없다. 마지막 채점 N초 전"|
|장마감 후 경과, 신규 채점 없음|`no_candidates`|**`scoring_delayed`** — "평가 미확인·지연"|
|후보·준비 있음, 전략 자격 0|`send_locked` 로 뭉갬|**`qualified_zero`** + 차단 사유 병기, `send_locked` 는 **별도 불리언**|
|후보 있음, 기준 통과 0|`below_threshold`|그대로(`below_threshold`)|
|게이트 닫힘|`send_locked`|그대로 + `send_locked_reason: 게이트 닫힘` (상태 코드와 분리)|

부가로 `evaluation`(마지막 채점 경과초·신선 임계 1,800초·신선 여부), `ledger_age_by_strategy`(S16/VCP 각각), `scoring_schedule`(예정 시각·근거), `collection.KR.scoring`(수집과 채점을 따로 판정)을 싣는다.

### 2-4. 실제 게시 결과(10:30)

```json
"KR": {"state": "scoring_pending",
       "state_reason": "채점 예정 시각(15:45) 전 — 개장 중에는 일봉 채점이 없다. 마지막 채점 44784초 전",
       "send_locked": true, "send_locked_reason": "게이트 닫힘",
       "evaluation_fresh": false,
       "category": "보낼 종목 없음"}
```

요약 원문(`rec_daily_status.json`)은 손대지 않고 **게시 상태만** 정정했다(다른 소비자와의 호환 유지).

### 2-5. 회귀시험 (T05~T10)

T05 장중·오래된 장부 → `scoring_pending` / T05b `send_locked` 별도 / T06 장마감 후 → `scoring_delayed` / T07 신선·후보 0 → `no_candidates` / T08 후보 4·준비 4·자격 0 → `qualified_zero` + `send_locked` / T09 준비 0 → `below_threshold` / T10 게이트 닫힘+자격 → `send_locked` — **전부 PASS**.

---

## 3. UP 야간 공백 359분 — `0분` vs `34분` 대조 (#17243 3항)

### 3-1. 두 값의 출처

|값|출처|조회 시각|
|---|---|---|
|**0분**|`gpt_85th_track_a_20261125.json → gap.markets.UP.gap_minutes_with_any_bar`|07:40:53|
|**34분(1,992봉·201/303종목)**|`gpt_85th_track_a_20261125.md` 2-1 표|같은 회차(07:4x)|

### 3-2. `0분`의 원인 — 확정

`research/.p85_track_a/gap.py` 는 이렇게 센다.

```sql
select count(distinct ts_utc/60) from candles_1m where ts_utc >= ? and ts_utc < ?   -- ?는 epoch 정수
```

그런데 **UP `candles_1m.ts_utc` 는 TEXT(ISO)** 이고 US·KR 은 INTEGER 다.

|시장|`typeof(ts_utc)`|같은 쿼리 결과|
|---|---|---|
|UP|**text**|**0**|
|US|integer|360|
|KR|integer|0 (공백 구간 봉이 실제로 없음 — 정상 장외)|

SQLite 는 TEXT 를 INTEGER 보다 크게 정렬하므로 `ts_utc < g1` 이 **모든 행에서 거짓** → 0행. **US 는 같은 쿼리로 360 이 나와** 원인이 시장별 저장 형식 차이임이 확정된다.

### 3-3. `34분` — 재현 불가

- 현재 같은 DB 를 분 단위로 다시 세면 **공백 창 360분 전부에 봉이 있다**(28,011봉·301종목).
- 보고서의 34분(1,992봉)은 어느 부분집합을 센 것인지 **조회 스크립트가 남아 있지 않아 확정할 수 없다.** 07:4x 시점에도 원장에는 28,011봉의 **최초 수신 시각이 04:03:48~04:28:39** 로 이미 찍혀 있었다(백필 배치).
- 따라서 보고서의 **"325분(90.5%) 여전히 비어 있다"** 도 **과대 결손** 표기였다.

### 3-4. 지금의 3분류 (게시본에 그대로 실림)

|구분|값|근거|
|---|---|---|
|**① 당시 수집 공백**|**359분** (11-24 22:03:53 ~ 11-25 04:03:48)|`bar_receipts` 마지막/최초 수신|
|**② 사후 복구(백필)**|공백 창 **360분 전부** 봉 존재 · **28,011봉 · 301종목** (분당 중앙 73봉, 이후 6시간 정상치 78봉과 유사) — 단 **실시간 수신은 154봉뿐**, 나머지는 04:03:48~04:28:39 백필|`candles_1m`+`bar_receipts` 재측정 10:23:45|
|**③ 아직 조회하지 못한 구간**|**200봉 API 상한**에 걸린 **36종목의 앞 구간** — 중앙 **94분**·최대 **160분** (BTC 00:44·ETH 00:41·XRP 00:44·SOL 00:37부터)|종목별 봉 수·최초 봉 시각|
|**④ 제공자 미반환**|**미확정** — Upbit `to=` 파라미터가 먹지 않아 확증 실패|트랙A 프로브 재확인|

게시본에는 `gap_evidence.reconciliation` 으로 `reported`(0·34·1,992·201/303) / `zero_cause` / `report_34_status` / `classified`(①②③④) / `recheck`(재측정 원값) 를 **따로** 실었다. 종목명은 공개하지 않고 시각 범위만 쓴다.

### 3-5. CUSUM A/B 3계층 분리

|계층|표본|A(GEN3)|B(GEN3+CUSUM)|D(CUSUM 단독)|
|---|---|---|---|---|
|**과거 시간순 OOS**|공식 1분봉 87일 · fold 82일|1,230건 `−0.0448%/건`·포트폴리오 −20.1%|1,230건 `−0.3872`·−79.3%|1,230건 `−0.4244`·−83.1%|
|**실수신 영수증 재생(Layer2)**|5일 · 1,038 알림 · 513 사건 · 수신확인 879건 중 583(66.3%)·중앙 지연 241초|63건 `−0.4742`|67건 `−0.1980`|67건 `−0.1693`|
|**신규 Shadow**|**미실행**|—|—|— (두 계층 모두 음수 → 미등록)|

기존 `precomputed.forward_ab`(한 덩어리)를 **`cusum_ab.strata` 3계층**으로 바꾸고, 계층별 `basis`·`source_ts`·`folds`·`recv_confirm` 을 함께 실었다. **과거 OOS 를 실시간 성과로 쓰지 않는다**는 문구도 블록에 넣었다.

---

## 4. 캐시 주석 정정 · 실제 자동 게시 커밋 (#17243 4항)

### 4-1. 주석 정정

```diff
- #   (21:50·21:55 dash=124 실측). 여기서는 15분 TTL 캐시만 갱신하고, 푸시는 캐시를 읽는다.
+ #   (21:50·21:55 dash=124 실측). 여기서는 30분 TTL 캐시(--max-age 1800초)만 갱신하고, 푸시는 캐시를 읽는다.
+ #   (85차 정정 #17243 4항: 종전 주석의 '15분'은 실제 설정 1800초=30분과 달랐다. 값은 그대로 두고 설명만 고쳤다.)
```

설정값(`--max-age 1800`)은 **바꾸지 않았다** — 설명만 실제와 맞췄다.

### 4-2. 실제 5분 자동 게시 (수동 시험 아님)

|회차|커밋|게시 시각|audit 소요|문서/감사 바이트|확인된 내용|
|---|---|---|---|---|---|
|10:20 (정정 전)|`701a121a`|10:20:28|269ms|70,605 / 14,133|`mean −0.0395`, KR `no_candidates`, 공백 `0분`(대조 없음)|
|**10:25 (첫 반영)**|**`b565cf21`**|10:25:28|306ms|77,684 / 21,229|`mean −0.042131`·`gen3_only`·KR `scoring_pending`·공백 3분류·CUSUM 3계층|
|**10:30 (최종)**|**`e8ac07fb`**|10:30:41|404ms (예산 2,500ms)|78,326 / 21,817|주석·문구 수정판까지 반영|

- 링크: <https://github.com/mju1417-max/market-dashboard/commit/b565cf21ea8a812ea5b9c613cb3bab5a666debdf> · <https://github.com/mju1417-max/market-dashboard/commit/e8ac07fbc4409e307d8e05702a588ef14161671b>
- `check_heartbeat.log`(📊 채점 액션): `10:20:30 quiet db=replica 12s` → `10:25:30 quiet db=replica 28s` → `10:30:44 quiet db=replica 16s` (dash 실패·연속 실패 0)
- GitHub 요청 수 증가 **0**(기존 PUT 1회 그대로), 게시 경로 AI 호출 **0**

### 4-3. 원장 대조 8/8 PASS

`research/test_results/verify_p85_audit_fix_ledger_20261125.json`

|대조|결과|
|---|---|
|04시 확정 n/합계/평균 = 원장 `sum/n` (390 / −16.431 / −0.042131)|PASS|
|GEN3 단독 381·−0.039491 = 트랙A p1|PASS|
|전략별 합 = 전체 합 (381+9=390, −15.046−1.385=−16.431)|PASS|
|KR 채점 시각 = `forward_trades_kr_s16.last_run_at` (11-24 22:03:45)|PASS|
|KR 추천 상태 = 요약 + 채점 예정 판정 (`scoring_pending`·`send_locked`)|PASS|
|UP 공백 재측정 = 현재 DB (360분 / 28,011봉 / 301종목)|PASS|
|공백 3분류 분리 (359분 · 200봉 상한 36종목)|PASS|
|CUSUM 3계층 = 트랙D (ab 4팔·l2 3팔)|PASS|

---

## 5. 회귀시험 총괄

|스위트|결과|비고|
|---|---|---|
|신규 `verify_p85_audit_fix_20261125.py`|**22/22 PASS**|T01~T15 (성과·KR·공백·CUSUM·공개 적합성·격리·결선)|
|기존 `verify_p85_audit_p2_20261125.py`|**28/28 PASS**|T05·T12 두 시험은 **새 요구에 맞게 기대값 변경**(아래)|

변경한 시험 2건(다른 사람이 봐도 이유가 남도록 백업 보관: `test_results/verify_p85_audit_p2_20261125.before_fix_backup.json`)

- **T05**: 종전에는 "후보 3·준비 1·자격 0 → `send_locked`" 를 기대했다. #17243 2항이 **'후보 있으나 자격 0'을 발송 잠금과 구분**하라고 요구했으므로 기대 상태를 `qualified_zero` 로 바꾸고 `send_locked` 불리언·사유 필드를 함께 확인한다.
- **T12**: 새 필드(경과초·예정시각)가 매 회차 달라지므로 결정성 비교에서 **시각 파생 키만** 제외한다(값 결정성 자체는 그대로 본다).

---

## 6. 남은 것 / 한계

1. **트랙A `34분(1,992봉)` 은 재현 불가** — 원 조회 스크립트가 보존되지 않았다. 게시본에는 "보고서 표기값(미재현)"으로만 싣고, 3분류는 지금 원장 실측으로 채웠다. 앞으로 구간 측정은 **조회 스크립트를 파일로 남기는 규칙**이 필요하다(`pending_followup` 등재).
2. **04시 생성기 원본 필드**(`headline.up_confirmed_mean_pnl`)는 아직 GEN3 단독 평균이다. 게시본은 우회했지만, 다음 04:00 보고를 만들 때 원본을 고치지 않으면 같은 불일치가 다시 생긴다.
3. **Upbit 제공자 반환 여부**는 `to=` 파라미터 무시로 미확증(② 미확정 유지).
4. **CUSUM 신규 Shadow** 는 미등록(두 계층 모두 음수). 등록하려면 사전 고정 규칙과 표본이 더 필요하다.
5. **대시보드 `candle_to`** 는 30분 봉수 캐시 값이라 최대 30분 늦다(10:15 게시 09:47 vs 실 DB 10:22). 수집 자체는 5분마다 정상이며, 이 사실을 `collection.note` 에 명시했다.

---

## 부록 — 변경·산출 파일

|파일|변경|
|---|---|
|`research/github_audit_summary.py`|`performance_0400` 정정(+consistency·correction·gen3_only), KR 채점 상태·`qualified_zero`, 공백 3분류 결선, CUSUM 3계층, 캐시 유의 문구|
|`research/verify_p85_audit_fix_20261125.py`|신규 회귀 22건|
|`research/.p85_audit_fix/measure_gap_reconcile.py`|공백 대조 1회 실측(읽기 전용)|
|`research/.p85_audit_fix/verify_ledger_crosscheck.py`|게시본↔원장 대조|
|`scheduled-actions/📊-업비트-전진검증-채점/check.sh`|주석 1줄(15분→30분, 설정값 무변경)|
|`research/verify_p85_audit_p2_20261125.py`|T05·T12 기대값 변경(사유 명시)|
|`research/evaluation_summaries/gpt_85th_gap_reconcile_20261125.json`|신규(공백 3분류 원값)|
|`research/evaluation_summaries/gpt_85th_github_audit_fix_20261125.json`|신규(백데이터)|
