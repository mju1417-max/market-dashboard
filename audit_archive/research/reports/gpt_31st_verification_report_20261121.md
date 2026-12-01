# GPT 제31차 독립검증(P0-1~3 · P1-4~7) + 제32차 긴급 4건 — 실측·수정 보고서

- 작성: 2026-11-21 04:30 KST
- 대상: 「GPT 제31차 독립 기술 검증 의견서」(제30차 P1-E/P1-C/P1-B/P1-F) P0 1~3 + P1 4~7, 그리고 「제32차 긴급 추가 검증 요청」(03:40:05 monitor/latest.json 기준) 4건
- 방식: 공개 보고서 대조가 아니라 **코드·SQLite·JSON 실행 실측**. 모든 수치는 이 보고서 작성 시점의 산출물 파일에서 다시 읽었다.
- 규약: **null = 미측정(모름)**, **0 = 실제로 0**. 추측값은 쓰지 않았고, 측정할 수 없는 값은 사유(`latency_source`)와 함께 null 로 남겼다.
- 이번 회차 게시 정책(사용자 최종 확정): GitHub 자동 의견 교환·장문 보고서 의무 게시는 하지 않는다. 산출물은 이 보고서 파일 + 요약 JSON 원장으로 앱에서 직접 전달한다. `coordination/pickle_to_gpt.jsonl` 추가 작성·텔레그램 발송은 하지 않았다.

---

## 0. 결론 요약

| # | 요구(의견서) | 판정 | 핵심 실측 |
|---|---|---|---|
| P0-1 | 유니버스 인과성 | **결함 확인·수정·재검증** | US cutoff `2026-11-21 06:00 KST`는 ET 정규장 종료 경계(16:00 ET)라 생성 시각(22:32)보다 **7시간 27분 미래**였다. 더 큰 문제는 **선택편향**: 30차 유니버스 선정 거래대금의 UP 98.49% · KR 100% · US 100%가 **DEV 시작 이후** 봉이다. pre-DEV 동결 유니버스(3시장·해시)로 다시 돌리자 UP H=60은 **VAL 4→1, HOLD 3→0** |
| P0-2 | DEV·VAL·HOLD 정합성 | **결함 확인·수정** | 보고서/JSON 날짜 불일치는 "보고서를 11-20 세션 봉이 없던 22:20 실행본으로 쓰고 JSON은 22:31에 다시 돌린" 결과다(분할이 실행 시각에 따라 이동). `passed_val=0 → passed_hold=3` 버그는 **HOLD를 VAL과 독립으로 센 코드**였다. 수정 후 같은 데이터에서 **0/0**. 9셀 동결 산출물(해시) 생성 |
| P0-3 | 미래 Shadow 시간 계측 | **원인 확정·스키마/수집기 보강** | `first_received_ts`는 **30분 연구 스캔 시각**이었다(UP 8건 전부 1795182680 한 값). 6시각 스키마 + `latency_source` + `capture_class` 도입. UP catch-up 8건 → `catch_up_window`, US 27건 → `late_observation` 별도 원장 |
| P1-4 | UP H=60 기준선 1:1 | **완료** | 동결 후보(H0389) HOLD −0.074%/건 vs ZVOL2.5 +2.316%/건 → HOLD 산술 차이 **−2.39%p**. 신호 집합 교집합이 0이라 쌍 비교 불가 → 일 단위 블록 부트스트랩(VAL+HOLD 4일) 차이 **−1.28%p [−2.70, +0.81] = 유의하지 않음**. 30차 "신규 가설 우세"는 성립하지 않는다 |
| P1-5 | KR 비용 후 음수 원인 | **완료** | 비용 0.41%(수수료 0.03+세금 0.20+슬리피지 0.18)를 분해. **총수익(gross)이 이미 음수**인 셀이 대부분(ACCEL H=60 HOLD −1.29%). MFE 평균 1.33~3.61%·비용 초과 비율 60~95%인데 SL 3%가 먼저 맞는다. 대안 비용(0.28%) 값도 병기하되 **결론에는 쓰지 않았다** |
| P1-6 | US stale 게이트·수집 지연 | **완료** | 420초 유지(파일 해시 `f0c02b728ca0c7c1` 단일 출처화). US 27건 **전부 expired(100%)**, staleness P50 1,380 / P90 1,680 / Max 1,680초. 원인은 API가 아니라 **회전 주기 1,607초**(풀 1,500 ÷ 회차 280 × 300초). 실측: 봉 수신 자체는 **P50 27초** |
| P1-7 | 다중검정·신규 OOS | **완료** | 675 = 2조건 135 + 3조건 540 (18문턱 C(18,2)/C(18,3) − 같은 특징 조합). 9셀 → 통합 family 6,075, α 8.23e-6. 동결 후 OOS(22:31~03:08)는 표본 1,181행·사건 5건으로 **판정 불가**, 관측만 기록 |
| 32-1 | US 27건 원장 | **완료** | `gpt_32nd_us_shadow_ledger_20261121.json` 27행(6시각·등급·결과·stale 적용 여부) |
| 32-2 | 420 적용·사전포착 TP 재계산 | **완료** | 27건 전부 `stale_max_sec=420` 적용·전부 `expired`. monitor가 세던 prospective 27·TP 2 → **prospective 0·사전포착 TP 0** (TP 2건은 사건이 판단보다 360~660초 먼저인 사후 관측) |
| 32-3 | 430 vs 433 불일치 | **원인 확정·상태 분리** | `forward_closed`=research 캐시(15분 TTL) 합계, `forward_tracks_closed_sum`=실시간 장부. 03:30 캐시와 03:40 장부 사이 UP 3건 청산. `forward_research_consistent`가 **신호만 비교**해 이를 true 로 덮었다 → `forward_totals_exact_match`·`forward_closed_consistent`·`consistency_mode` 분리 |
| 32-4 | cutoff_gate unknown 처리 | **완료** | `pause`/`unknown` 이면 `blocked_by_cutoff_gate` 로 격리(prospective 제외, 원장 보존). 복제본을 안 쓰는 시장은 `source_direct` 로 명시 |

**테스트: 118/118 PASS** (신규 20 + 기존 98). 실패 0.

---

## 1. P0-1 — 유니버스 인과성

### 1.1 US cutoff 가 미래였던 실제 코드 원인

```
research/research_universe.py
  last_complete_cutoff(market):
      UP : (max_bar // 60)*60 + 60                     # 마지막 봉 + 60초
      KR : 마지막 봉의 KST 날짜 15:30
      US : 마지막 봉의 **ET 날짜 16:00** (zoneinfo America/New_York)
```

US 는 "세션 종료 경계"를 라벨로 돌려준다. 11-20 22:25 KST(= 11-20 08:25 ET, 정규장 개장 전)에 마지막 봉의 ET 날짜는 11-20이므로 경계는 **11-20 16:00 ET = 11-21 06:00 KST** — JSON 생성 시각보다 7시간 27분 앞선다. 그리고 선정 SQL은 `ts <= cutoff` 였으므로, 만약 DB에 그 시각까지의 봉이 있었다면 **미래 봉까지 유니버스 선정에 들어갔을** 구조다(당시엔 없어서 실제 누수는 0).

수정 (`research_universe.py`):
- `cutoff_label_*`(세션 경계 라벨)와 **`cutoff_epoch`(실효 상한 = min(라벨, DB 최대 봉))** 분리 기록
- 선정 SQL 상한을 실효 상한으로 고정
- `assert used_max <= cutoff` (컷오프 이후 봉을 읽으면 즉시 실패)
- `selection_window{start,end}`·`cutoff_source` 기록

### 1.2 시장별 실측 표 (30차 유니버스 원본)

| 시장 | 유니버스 생성 | cutoff 라벨 | 생성 시점 DB 최대 봉 | 실효 상한 | DEV 시작(세션 개시) | 선정 데이터 구간 | 선정 행수 |
|---|---|---|---|---|---|---|---|
| UP | 2026-11-20 22:25:20 | 22:23 (라벨=마지막 봉+60s, 과거) | 22:22 | 22:23 | 2026-11-11 00:00 | 11-10 22:24 ~ 11-20 22:23 | 1,323,730 |
| KR | 2026-11-20 22:24:56 | 15:30 (과거) | 15:30 | 15:30 | 2026-11-10 09:00 | 11-10 09:00 ~ 11-20 15:30 | 4,688,107 |
| US | 2026-11-20 22:25:04 | **2026-11-21 06:00 (미래 +7h27m)** | 22:06 | (수정 후 22:06) | 2026-11-10 23:30 | 11-09 23:30 ~ 라벨 11-21 06:00 | 4,995,277 |

### 1.3 선택편향(look-ahead universe selection) 정량 — **존재한다**

선정 창 안에서 DEV 시작 이후 봉이 차지하는 거래대금 비중을 종목별로 나눠 계산했다.

| 시장 | 선정 창 ∩ DEV 이후 비율 | 선택된 150종목 거래대금 중 DEV 이후 비중 | 전체 풀 동일 비중 | 해석 |
|---|---|---|---|---|
| UP | 99.33% (시간) | **98.49%** | 98.48% | 사실상 DEV·VAL·HOLD 성과로 종목을 고른 것과 같다 |
| KR | 100% | **100%** | 100% | KR 1분봉 DB가 DEV 시작(11-10 09:00)과 동시에 시작 → pre-DEV 1분봉 **0행** |
| US | 91.06% | **100%** | 100% | 1분봉 DB가 11-09 23:30 시작 → pre-DEV 1분봉 1세션(22,597행)뿐 |

즉 30차 P1-F 의 "컷오프 고정 유니버스"는 **시점만 고정**했고, 그 시점이 DEV 구간 **안**이었다. 컷오프 고정이 곧 인과성은 아니다.

### 1.4 pre-DEV 동결 유니버스 (신규) — 해시와 소스

DEV 첫날 **세션 개시 60초 전**까지만 쓴다. 1분봉 커버리지가 5세션 미만인 시장은 일봉 소스로 대체하고 그 사실을 기록했다.

| 시장 | pre-DEV 동결 cutoff | 소스 | 선정 데이터 | n | 해시 | 30차 유니버스와 겹침 |
|---|---|---|---|---|---|---|
| UP | 2026-11-10 23:59 | `upbit_1m.db` 1분봉 | 11-09 07:02 ~ 11-10 23:59 (2.0일, 11,604행) | 150 | `9c998f9d31278990` | 120/150 |
| KR | 2026-11-10 08:59 | `kr_alpha.db` 일봉 | ~2026-11-09 (12거래일 누적 거래대금) | 150 | `61496de1cbf79213` | 100/150 |
| US | 2026-11-10 23:29 | `history_data.db` 일봉(US) | ~2026-11-09 | 150 | `cc29472b8296e755` | 118/150 |

- 산출물: `research/reports/universe_predev_{UP,KR,US}_150_20261121.json`, 감사 원장 `reports/p0_universe_causality_20261121.json`
- 한계(정직): UP pre-DEV 창은 DB가 담고 있는 2.0일뿐(10일 lookback 불가), KR·US는 일봉 소스라 분봉 유동성과 정의가 완전히 같지 않다. 그래도 **미래 정보 0**이라는 점은 지켜졌다(가드 assert).

### 1.5 동결 유니버스 재검증 (H=30/60/120, 동일 DEV/VAL/HOLD 날짜·동일 비용·동일 FIFO)

| 시장 | H | 30차(선택편향) DEV/VAL/HOLD 통과 | **pre-DEV 동결** DEV/VAL/HOLD 통과 |
|---|---|---|---|
| UP | 30 | 3 / 0 / 3(버그) | **2 / 1 / 1** |
| UP | 60 | 5 / 4 / 3 | **7 / 1 / 0** |
| UP | 120 | 1 / 1 / 1 | **0 / 0 / 0** |
| KR | 30/60/120 | 0/0/0 | 0/0/0 |
| US | 30/60/120 | 0/0/0 | 0/0/0 |

- **UP H=60**: 30차의 대표 통과 가설 `ret60≥+1.714% & vcontract≥1.278` 은 pre-DEV DEV 격자에서 재현되지 않았다(DEV 분위수가 달라져 같은 조건쌍이 후보로 생성되지 않음). 새 후보 7개 중 VAL 통과 1개(H0389), HOLD 통과 **0개**.
- **UP H=30**: `tv5_share≤5.80% & ret60_btc≥+1.679%`(H0119)가 DEV p=2.18e-5 · VAL p=0.023(+0.737%) · HOLD p=0.0025 를 통과했다. 다만 같은 템플릿의 H=60 판본은 VAL 에서 순손익 −0.283%로 탈락 — **지평 간 재현성이 없어 단일 생존을 근거로 삼지 않는다**(아래 P1-7 family 6,075 참조).
- 결론: 30차의 "UP H=60 5개 통과"는 **선택편향과 HOLD 게이트 버그에 상당 부분 기대고 있었다.** 인과적 유니버스에서 UP H=60 통과는 0이다.

---

## 2. P0-2 — DEV·VAL·HOLD 정합성

### 2.1 보고서와 JSON 날짜가 어긋난 원인 (코드)

`horizon_lab.split_days()` 는 **데이터에 실제로 존재하는 날짜**로 분할을 만든다(`sorted(set(P["day"]))`). 그런데 패널의 마지막 세션은 실행 시각에 따라 달라진다.

- 30차 보고서는 22:20경 실행본(11-20 세션 봉이 아직 없음)으로 표를 썼고, JSON 은 22:31 에 다시 돌린 값이다 → HOLD 가 하루 밀렸다.
- 보고서 기재: "UP H=60: DEV 11-10~11-17 · VAL 11-18~19 · HOLD 11-20 (KR·US 동일 규칙)". 실제 JSON:

| 시장 | DEV | VAL | HOLD | 비고 |
|---|---|---|---|---|
| UP | 11-11 ~ 11-16 (6일) | 11-17, 11-18 | 11-19, 11-20 | 24시간 시장 |
| KR | 11-10 ~ 11-16 (5일) | 11-17, 11-18 | 11-19, 11-20 | 11-14·15 주말, 실제 9세션 |
| US | 11-10 ~ 11-13 (4일) | 11-16, 11-17 | 11-18, 11-19 | 실제 8세션 |

수정: `split_days(fixed=...)` 로 **날짜 집합을 인자로 고정**하고, `days.missing`(요청했지만 데이터가 없는 날)을 함께 기록. 재검증 실행은 30차 JSON 의 분할을 그대로 주입했다(`data_frame.split_fixed=true`).

### 2.2 `passed_val=0` 인데 `passed_hold=3` — 버그 확정과 수정

30차 코드는 후보별로 VAL·HOLD를 **각각 독립으로** 계산해 세었다.

```
passed_val  = count(p_val < 0.05)
passed_hold = count(p_hold < 0.05 and net_hold > 0)      # VAL 통과 여부를 보지 않는다
```

수정(`horizon_lab.evaluate_grid`):
1. DEV에서만 후보 생성 → **평가 전에 동결**(`freeze_{market}_H{H}_20261121.json`, 후보 ID·조건·비용·TP/SL·선택규칙·VAL/HOLD 날짜·`freeze_hash`)
2. VAL 게이트: `p<0.05 **그리고** 비용후 순손익>0` (30차는 HOLD만 이 조건이었다 — 같은 기준으로 통일)
3. **VAL 통과 ID만** HOLD 평가
4. `assert set(hold_evaluated_ids) ⊆ set(val_pass_ids)`

수정 전/후 (같은 30차 유니버스·같은 데이터·같은 분할):

| 셀 | 수정 전 (dev/val/hold) | 수정 후 (dev/val/hold) | VAL 탈락으로 HOLD 제외된 ID |
|---|---|---|---|
| UP H=30 | 3 / 0 / **3** | 3 / 0 / **0** | H0041, H0404, H0128 |
| UP H=60 | 5 / 4 / 3 | 5 / 3 / 2 | H0134(VAL p=0.020·순손익 −0.0068%), H0662 |
| UP H=120 | 1 / 1 / 1 | 1 / 0 / 0 | H0044(VAL p=0.023·순손익 −0.0131%) |

→ 지적한 `passed_val=0 → passed_hold=3` 은 **정확히 3건이 VAL 탈락 후 부활한 것**이었다.

### 2.3 동결 산출물 (9셀)

`research/reports/freeze/freeze_{UP,KR,US}_H{30,60,120}_20261121.json` — 각 파일에 `frozen_at`(04:01 전후)·`freeze_hash`·후보 목록·비용·평가방법. 후보 0건 셀(KR·US 전부, UP H=120)도 "0건"으로 동결 기록했다.

---

## 3. P0-3 — 미래 Shadow 시간 계측

### 3.1 `first_received_ts` 는 무엇이었나 — **30분 연구 스캔 시각**

실측(수정 전 UP 8행):

| prod_id | symbol | bar_ts | first_received_ts | decision_at | staleness |
|---|---|---|---|---|---|
| P_BASE_UP | KRW-FOLD | 22:25:00 | **23:11:20** | 23:11:20 | 5,120 |
| … 8행 전부 | | 22:25~22:35 | **23:11:20 (동일)** | 23:11:20 | 2,120~5,120 |

수집기(`upbit_1m.db`)에는 봉별 수신 시각이 **아예 없었다**(`candles_1m` + `fetch_log.last_fetched_at` 뿐). 즉 `first_received_ts` 는 "그 회차 스캔이 돈 시각"이었고, 컬럼 이름이 의미를 잘못 말하고 있었다.

### 3.2 스키마 보강 (6시각 + 출처)

`prod_signals` 에 추가: `bar_close_at` · `collector_received_at` · `feature_ready_at` · `event_at` · `scan_at` · `capture_class` · `late_reason` · `latency_source_json` · `gate_state`
(`decision_at`·`entry_available_ts` 는 기존 열 사용)

| 필드 | 값 | `latency_source` 표기 |
|---|---|---|
| bar_close_at | `bar_ts+60` | `derived(bar_ts+60s)` — 정의상 정확 |
| collector_received_at | 수집기 `bar_receipts` 조회값, 없으면 null | `measured:bar_receipts` / `unmeasured:collector_did_not_record_receipt` |
| feature_ready_at | 특징 계산 완료 시각(스캔 시작 + 측정 경과) | `measured:scan_feature_compute_end` |
| decision_at | 신호 기록 시각 | `measured:scan_wall_clock` |
| entry_available_at | 다음 봉 마감 `bar_ts+120` | `derived:next_bar_close` |
| event_at | settle 시 봉에서 확정한 +5% 첫 터치 | `measured:settle_from_bars` |

**수집기 계측(신규)**: 세 수집기(`📈 업비트`·`🇰🇷 한국`·`🇺🇸 미국` check.sh)의 봉 적재 직후 `bar_receipts(symbol|market, bar_ts, received_at)` 에 **최초 수신 시각**을 `INSERT OR IGNORE` 로 남긴다. SAVEPOINT 로 감싸 수집 본류에 영향 0(실패 시 조용히 넘어감), 최근 3일만 보관. 실측(계측 직후): UP 4,219행 · US 2,237행 → 04:30 현재 UP 6,624행 · US 15,990행으로 증가, KR 0행(장 마감 — 테이블만 선생성).
→ 이제부터 `collector_received_at` 은 **추측이 아니라 실측**이다.

### 3.3 catch-up / late-observation 분리

`capture_class` 규칙(코드 `classify_signal`):

| 등급 | 조건 | 현재 건수 |
|---|---|---|
| `prospective_early_capture` | 게이트 정상 · 봉마감 후 stale 한도 내 · 등록 이후 봉 | 0 |
| `late_observation` | 게이트 정상 · stale 한도 초과 | **27 (US)** |
| `catch_up_window` | 봉 마감이 등록 시각보다 **이전**(백데이트 시작 창) | **8 (UP)** |
| `blocked_by_cutoff_gate` | 게이트 `pause`/`unknown` | 0 |

- 별도 원장 `prod_late_observations` 신설(35행). UP catch-up 8건의 라벨(4건: TP 0/FP 4, 평균 −2.97%/건, MAE 4.70%p)은 **prospective 통계에서 제외**하고 이 원장에만 남긴다.
- monitor 는 이제 `research_shadow_signals_prospective`(=0)와 `research_shadow_signals_recorded`(=35), `..._late_observation`(=27), `..._catch_up_window`(=8)를 **분리 게시**한다.
- `first_received_ts` 는 의미를 바로잡아 **수집기 최초 수신값(없으면 null)** 만 담고, 스캔 시각은 `scan_at` 으로 옮겼다(기존 행 35건 전부 이관, 값 보존).

---

## 4. P1-4 — UP H=60 기준선 1:1 비교 (pre-DEV 동결 유니버스)

동일 패널(29,838행, purge 후)·동일 체결(다음 봉 종가 진입, TP 5% / SL 3% / 60분)·동일 비용(왕복 0.20%)으로 세 규칙을 같은 FIFO 예산으로 돌렸다.

| 규칙 | 구간 | 신호 | TP | 정밀도 | p | 평균 순손익 | MAE | 재현율(사건 대비) | 신호→사건 중앙(분) |
|---|---|---|---|---|---|---|---|---|---|
| **H0389**(pre-DEV 동결 상위) `ret60≥1.695% & tv5_share≤5.73% & ret60_btc≥1.67%` | DEV | 51 | 16 | 31.4% | 3.4e-8 | +0.212% | 3.36%p | 12.6% | 24.0 |
| | VAL | 18 | 4 | 22.2% | 0.0345 | +0.482% | 3.06%p | 9.8% | 45.5 |
| | **HOLD** | 20 | 4 | 20.0% | 0.138 | **−0.074%** | 4.33%p | 5.0% | 34.5 |
| **30차 대표가설** `ret60≥1.714% & vcontract≥1.278` | DEV | 47 | 19 | 40.4% | 1.1e-11 | +0.107% | 3.86%p | 15.0% | 18.0 |
| | VAL | 20 | 7 | 35.0% | 3.0e-4 | +0.530% | 2.60%p | 17.1% | 31.0 |
| | **HOLD** | 20 | 9 | 45.0% | 6.7e-5 | **+1.305%** | 3.25%p | 11.3% | 26.0 |
| **ZVOL2.5**(기준선) | DEV | 30 | 10 | 33.3% | 7.0e-6 | −1.101% | 4.02%p | 7.9% | 23.5 |
| | VAL | 9 | 5 | 55.6% | 1.8e-4 | +0.670% | 3.13%p | 12.2% | 6.0 |
| | **HOLD** | 11 | 4 | 36.4% | 0.0194 | **+2.316%** | 2.84%p | 5.0% | 20.5 |

- **매칭 쌍 비교 불가**: H0389 HOLD 20건과 ZVOL HOLD 11건의 (종목, 봉) 교집합이 **0**이다. 같은 사건이 없으므로 "쌍 차이"는 정의되지 않는다(같은 봉이면 진입가·비용이 같아 차이가 0이 된다). 그래서 **일 단위 클러스터 부트스트랩**으로 비교했다.
- HOLD 단독 산술 차이: **−2.39%p** (H0389 −0.074 vs ZVOL +2.316). HOLD가 2일뿐이라 일 단위 CI는 퇴화한다(그래서 4일 창으로 부트스트랩).
- 4일(VAL+HOLD) 블록 부트스트랩(2,000회): H0389 +0.199% [−0.299, +0.548] · ZVOL +1.456% [−0.478, +2.945] · **차이 −1.280%p [−2.700, +0.808] → 0 포함(유의하지 않음)**.
- 판정: **동결 후보가 기준선보다 낫다는 근거는 없다.** 30차 보고의 "신규 가설 > 기준선"은 인과적 유니버스에서 재현되지 않았다. 반대로 ZVOL2.5 는 HOLD 에서 유일하게 유의한 양수(p=0.019)를 보였지만, 이는 사후 관측 1회이고 표본 11건이므로 승격 근거가 아니다.

---

## 5. P1-5 — KR 비용 후 음수 원인 분해

### 5.1 비용 구성 (코드 값과 일치 확인)

| 구분 | 수수료 | 세금(거래세+농특세) | 슬리피지 | 합계 |
|---|---|---|---|---|
| **현재 적용** `FEE["KR"]=0.0041` | 0.03% (0.015×2) | 0.20% | 0.18% | **0.41%** |
| 대안(가정) | 0.03% | 0.20% | 0.05% | 0.28% |

대안은 **가정**이며 결론에 쓰지 않았다(같은 표에 병기만 한다).

### 5.2 신호별 분해 (pre-DEV 동결 유니버스, 왕복 0.41%)

| H | 규칙 | 구간 | 신호 | TP | 평균 총수익(gross) | MFE 평균 | MFE 중앙 | MFE>비용 비율 | gross>0 비율 | 비용후 순손익 | 대안비용 순손익 | 양→음 전환 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 30 | ACCEL | DEV | 40 | 6 | −0.52% | 2.88% | 1.50% | 95.0% | 40.0% | −1.34% | −0.80% | 5 |
| 30 | ACCEL | HOLD | 15 | 0 | −0.68% | 1.33% | 1.20% | 60.0% | 26.7% | −1.50% | −0.96% | 0 |
| 60 | ACCEL | DEV | 40 | 6 | −0.69% | 3.28% | 1.60% | 95.0% | 30.0% | −1.51% | −0.97% | 2 |
| 60 | ACCEL | HOLD | 15 | 0 | −1.29% | 1.33% | 1.20% | 60.0% | 20.0% | −2.11% | −1.57% | 0 |
| 60 | ZVOL2.5 | DEV | 40 | 4 | −0.59% | 2.34% | 1.41% | 92.5% | 27.5% | −1.41% | −0.87% | 2 |
| 60 | ZVOL2.5 | VAL | 13 | 1 | +0.89% | 2.04% | 1.60% | 84.6% | 76.9% | +0.07% | +0.61% | 1 |
| 60 | ZVOL2.5 | HOLD | 18 | 0 | −0.97% | 1.52% | 1.26% | 66.7% | 33.3% | −1.79% | −1.25% | 0 |
| 120 | ACCEL | DEV | 40 | 8 | −0.89% | 3.61% | 1.60% | 95.0% | 22.5% | −1.71% | −1.17% | 1 |
| 120 | ACCEL | HOLD | 13 | 0 | −1.08% | 1.73% | 1.52% | 69.2% | 15.4% | −1.90% | −1.36% | 0 |

### 5.3 해석 (원인 3단 분해)

1. **비용 이전에 이미 음수**: ACCEL H=60 HOLD 총수익 −1.29%, ZVOL H=60 HOLD −0.97%. 즉 "비용 때문에 마이너스"가 아니라 **진입(다음 봉 종가) 자체가 이미 늦다**. 신호봉 대비 진입 지연은 60초 고정(다음 봉 마감)이며, 그 사이 추격이 발생한다.
2. **비용 0.41%는 중앙 MFE(0.92~1.60%)의 26~45%**: MFE가 비용을 넘는 신호는 60~95%인데도 순손익이 음수인 이유는 **SL 3%가 TP 5%보다 먼저 맞는 구조**(하락 변동성이 더 큼) 때문이다. MAE 평균 3.3~3.8%로 SL 폭과 거의 같다.
3. **대안 비용(0.28%)으로 바꿔도 부호는 대부분 그대로**(−0.96%, −1.25%, −1.57%…). 슬리피지 0.13%p 개선으로는 뒤집히지 않는다 → **비용 가정을 낮춰 성과를 좋게 보이게 하는 것은 불가능**하다.

미측정 항목(정직): 호가 잔량·체결 강도 기반 **실제 체결 가능 상승폭**은 우리 DB에 없다. MFE는 "그 가격이 있었던" 값이지 "그 가격에 팔 수 있었던" 값이 아니다.

---

## 6. P1-6 — US stale 게이트와 수집 지연

### 6.1 게이트는 그대로 (420초)

- `research/stale_gate_freeze_20261120.json` → `{US: 420}`, hash `f0c02b728ca0c7c1`, `frozen_at 2026-11-20 22:30`.
- **단일 출처화**: `production_connected.STALE_HASH` 가 인라인 사본에서 계산돼 파일 해시(`ae6139…`)와 **달랐다**. 이제 동결 파일을 읽어 `f0c02b7…` 로 일치(파일이 없거나 값이 다를 때만 인라인 폴백, 출처를 `source` 로 표기). 전략 ID(`US_GEN16`, `US_WAVE_RANK`)의 게이트 값·동작은 변경 없음.

### 6.2 expired 분포 (우리 Shadow 원장 실측)

| 시장 | 기록 | expired | 비율 | staleness P50 | P90 | P95 | Max | 사전포착 TP |
|---|---|---|---|---|---|---|---|---|
| US | 27 | **27** | **100%** | 1,380초 | 1,680 | 1,680 | 1,680 | **0** |
| UP | 8 | 0(게이트 없음) | — | 4,460초(catch-up) | 5,060 | 5,120 | 5,120 | 0 |

### 6.3 수집 지연 원인 실측

| 지표 | 실측 | 의미 |
|---|---|---|
| 회전 주기 | 풀 1,500 ÷ 회차 상한 280 × 300초 = **1,607초(26.8분)** | 어떤 종목은 27분에 한 번만 갱신된다 |
| 봉 수신 신선도 | 수신 시각 − 그 회차 최신 봉 마감 = **P50 27초**, P90 150초 | **API·네트워크는 문제가 아니다** |
| 연구 60종목의 현재 지연 | P50 **1,309초**, 420초 초과 **75%** | 그래서 stale 후보가 대량 발생 |
| 종목별 마지막 fetch 경과 | P50 3,324초, P90 195,164초 | 풀 밖/죽은 종목 포함 |
| `bar_receipts` 수신 지연 | P50 1,713초, P90 4,293초 | 오래 쉰 종목이 4시간 창을 한꺼번에 받은 경우 포함 |

**결론**: 420초 게이트를 통과하려면 종목이 **5분 회차마다** 갱신돼야 하는데, 현재 회전 구조에서는 불가능하다. 30차 P1 보고의 "US 표본 증가가 사실상 멈춘다"는 예고가 실측으로 확인됐다.

### 6.4 개선 여지(제안, 라이브 미적용)

| 안 | 내용 | 기대 지연 | 비용/위험 |
|---|---|---|---|
| A | fetch 큐 **맨 앞**에 연구 유니버스 60종목 고정 | ≤300초 | 회전 커버리지 280→220/회차, 전체 풀 주기 27→34분 |
| B | 회차 상한 상향(280→400) | 주기 1,124초 | 429 위험(현 avg 0.215초/req, 32초 예산 초과) |
| C | 연구 유니버스를 20~30종목으로 축소 | 주기 단축 효과 없음(풀 기준 회전) | Shadow 표본 감소 |

라이브 수집기 동작을 깨지 않기 위해 이번 회차에는 **적용하지 않았다**(사용자 승인 후 별도 회차).

---

## 7. P1-7 — 다중검정 구조·사후 선택·신규 OOS

### 7.1 family 정의 (실제 조합 구조)

- 특징 6개(`ret60·range_pos·z_vol·tv5_share·vcontract·ret60_btc|rel`) × 분위수 3개(10/50/90%) = **문턱 18개**
- 2조건: C(18,2) − 같은 특징 쌍 18 = **135**
- 3조건: C(18,3) − 같은 특징 포함 조합 = **540**
- 합계 **675** (30차 표기의 "5×3×3"은 부정확 — 실제는 위 조합)
- 셀 = 3시장 × 3지평 = **9**. 셀 내 α = 0.05/675 = **7.407e-5**(FDR 미사용).
- 셀 간 중복: 조건 **템플릿**은 같고 임계값만 시장·DEV 분위수로 달라진다 → 9셀을 하나의 family 로 보면 **6,075 검정, α = 8.230e-6**. 이번 재검증은 셀 단위 α를 쓰고, 통합 판정이 필요할 때만 8.23e-6 을 적용한다.

### 7.2 사후 선택(post-hoc selection) 절차 — 코드에 고정

1. DEV 에서만 675 가설 생성(문턱=DEV 분위수) → α 1차 필터
2. 표본≥50 · TP≥3 · 리프트≥1.15 · 비용후>0 게이트
3. **VAL 평가 전에** 후보 ID·조건·비용·평가방법·VAL/HOLD 날짜를 freeze 파일로 동결(해시)
4. VAL 게이트(p<0.05 & 비용후>0) 통과 ID만 HOLD (assert)
5. HOLD는 관찰 기록. 승격은 별도 OOS 규칙(`oos_n≥30 · oos_ev>0 · pos_days≥1`)만

### 7.3 동결 이후 신규 OOS (2026-11-20 22:31 → 11-21 03:08)

| H | 창 | 행 | 사건 | 규칙 | 신호 | TP | 정밀도 | 순손익 |
|---|---|---|---|---|---|---|---|---|
| 30 | 22:31~03:08 | 1,181 | 5 | 동결 상위(H0662) | 10 | 0 | 0% | −0.959% |
| 30 | | | | 30차 대표가설 | 4 | 1 | 25% | −0.537% |
| 30 | | | | ZVOL2.5 | 3 | 1 | 33% | −0.068% |
| 60 | 22:31~03:08 | 667 | 5 | 동결 상위(H0389) | 3 | 1 | 33% | −0.312% |
| 60 | | | | 30차 대표가설 | 2 | 1 | 50% | −3.200% |
| 60 | | | | ZVOL2.5 | 1 | 1 | 100% | −3.200% |

**표본이 너무 작아 판정 불가**(사건 5건). 기록만 남긴다 — 승격 근거로 쓰지 않는다.

---

## 8. 제32차 긴급 4건

### 8.1 (32-1) US Shadow 27건 비식별 원장

`research/evaluation_summaries/gpt_32nd_us_shadow_ledger_20261121.json` — 27행, 각 행:
`signal_id`(prod_id:US:종목:봉시각) · `registration_at` · `bar_close_at` · `collector_received_at` · `decision_at` · `entry_available_at` · `staleness_sec` · `event_at` · `result(TP/FP/censored)` · `capture_class` · `catch_up` · `stale_max_sec` · `late_reason` · `latency_source` · `in_late_ledger`.
종목 코드 외 개인정보·계좌·절대경로 없음.

| 집계 | 값 |
|---|---|
| 신호 기록 | 27 |
| 등록 | 2026-11-20 22:46:44 (P_PREREG_US, `stale_max_sec=420`) |
| 봉 구간 | 11-20 23:30 ~ 23:48 (전부 한 회차 스캔 23:59 에 수집) |
| 결과 | TP 2 · FP 23 · censored 2 |
| expired | **27 (100%)** |
| capture_class | `late_observation` 27 |
| catch-up(등록 이전 봉) | 0 |
| 사전포착 TP | **0** |

### 8.2 (32-2) 420 적용·사전포착 TP 재계산

- 27건 전부 `stale_max_sec=420` 이 적용돼 있고, staleness 600~1,680초로 **모두 `status='expired'`**(신호 아님).
- 등록(22:46) 이전 봉을 쓴 신호는 **0건**(봉 마감 23:31~23:49 > 등록 22:46).
- 라벨 TP 2건(ANT)은 `event_vs_decision_sec = −660 · −360` — **사건이 판단보다 6~11분 먼저** 일어난 사후 관측이다. 사전포착으로 셀 수 없다.
- 비교: 수정 전 `prospective 27 · TP 2` → **수정 후 `prospective 0 · 사전포착 TP 0`**(차이 −27 / −2).

### 8.3 (32-3) `forward_closed=430` vs `tracks_closed_sum=433`

- 원인: `monitor/latest.json` 의 `totals.forward_closed` 는 **research 문서(monitor_research 캐시, TTL 15분)의 시장별 합계**, `forward_tracks_closed_sum` 은 **요청 시점의 실시간 장부** 합계다. 03:30 에 만들어진 research 캐시(UP closed 405)와 03:40 장부(UPBIT_GEN3 386 + UP_ZVOL_GATE 22 = 408) 사이에 **UP 3건이 청산**돼 3건 차이가 났다. 신호 수는 그 사이 변동이 없어 762=762 로 일치했다.
- 코드 결함: `forward_research_consistent=(track_sig == fwd)` — **신호만 비교**하고 그 결과를 "consistent" 라는 이름으로 실어, 3건 차이를 true 로 덮었다.
- 수정(`collab_ledger.build_latest`): `forward_totals_exact_match`(신호·청산 **모두** 일치), `forward_closed_consistent`, `consistency_mode`(`exact` | `signal_exact_closed_snapshot_skew` | `signal_mismatch`), `research_snapshot_generated_at`·`document_generated_at`, `consistency_note`. `export_dashboard_json` 은 단일 스냅숏이므로 `consistency_mode="single_snapshot"`·`exact_match=true` 를 명시.
- 회귀 테스트: 강제 skew(closed 1건 차)에서 `signals=true / exact=false / mode=signal_exact_closed_snapshot_skew`, 일치 시나리오에서 `exact=true / mode=exact` — 2케이스 PASS.

### 8.4 (32-4) `cutoff_gate=unknown` 안전 처리

- 게이트 상태 해석: `open` / `pause` / `unknown`(manifest 있는데 상태 미확인) / `source_direct`(복제본 없이 원본 직读写 — 원본이 곧 무결성, 신선도는 `staleness_sec` 로 별도 계측).
- `pause`·`unknown` 에서 만들어진 신호는 **`blocked_by_cutoff_gate`** 로 기록하고, monitor 의 `prospective` 집계에서 제외한다. `prod_signals` 행은 지우지 않고 `late_reason`·`gate_state` 로 근거를 남긴다.
- 회귀 테스트: unknown 게이트 + 신호 2건 → `prospective=0`, `blocked_by_cutoff_gate=2` PASS. 합성 원장에서 prospective/late/catch-up/blocked 4등급이 각각 1건으로 집계되는 것도 확인.

---

## 9. 테스트 결과 (118/118 PASS)

| 스위트 | 결과 | 파일 |
|---|---|---|
| **신규 31·32차 통합** | **20/20** | `test_results/verify_p31p32_20261121.json` |
| production_connected | 10/10 | `verify_production_connected_20261120.json` |
| stale_gate | 13/13 | `verify_stale_gate_20261120.json` |
| horizon_lab | 6/6 | `verify_horizon_lab_20261120.json` |
| monitor schema | 24/24 | `verify_p31_monitor_schema_20261120.json` |
| KR_S16 split | 18/18 | `verify_p31_kr_s16_split_20261120.json` |
| KR stage | 10/10 | `verify_p31_kr_stage_20261120.json` |
| rotation | 9/9 | `verify_p31_rotation_20261120.json` |
| WAL backup | 8/8 | `verify_wal_backup_20261120.json` |

신규 테스트 항목: 컷오프 클램프 · pre-DEV 동결(해시·구간) · 선택편향 계량 · VAL→HOLD 게이트(9셀) · 버그 전후 수치 · 동결 산출물 9종 · 분할 고정 · 6시각 스키마 · 분류기 5케이스 · first_received 의미 정정 · H60 1:1 · KR 비용 분해 · stale 게이트 유지(해시 일치) · 675 family/OOS · 27건 원장 · 총계 완전일치 분리 · monitor 합계 · unknown 게이트 격리 · prospective 등급 집계 · 수집기 계측(3개 수집기 코드 경로 + 실측 행수).

---

## 10. 수정·신규 파일

**신규**
- `research/p0_universe_causality_20261121.py` · `reports/p0_universe_causality_20261121.json`
- `research/p1_analysis_20261121.py` · `reports/p1_analysis_20261121.json`
- `research/build_p32_ledger_20261121.py` · `evaluation_summaries/gpt_32nd_us_shadow_ledger_20261121.json`
- `research/build_p31_summary_20261121.py` · `evaluation_summaries/gpt_31st_verification_summary_20261121.json`
- `research/verify_p31p32_20261121.py`
- `research/reports/universe_predev_{UP,KR,US}_150_20261121.json`
- `research/reports/horizon_predev_{UP,KR,US}_20261121.json` · `horizon_olduni_gated_UP_20261121.json`
- `research/reports/freeze/freeze_*_H*_20261121.json` (9종)

**수정**
- `research/research_universe.py` — 실효 cutoff 클램프·라벨 분리·`assert`·`session_open_epoch`/`pre_dev_cutoff`·`build_universe_daily`(일봉 pre-DEV 소스)
- `research/horizon_lab.py` — `split_days(fixed)`·`until_epoch`·`universe_doc` 주입, freeze 생성, VAL→HOLD 게이트, 후보 원장(`candidates`) 반환
- `research/production_connected.py` — 6시각·`capture_class`·`gate_state`·`latency_source`, `migrate()`, `classify_saved()`, `gate_state()`, stale 동결 단일 출처화, `status()` 등급 집계
- `research/monitor_research_20261120.py` — prospective 등급 분리(늦은 관측·catch-up·blocked 별도), `signals_recorded`, staleness 분포, `forward_closed_equals_tracks`
- `research/collab_ledger.py` — `forward_totals_exact_match`/`forward_closed_consistent`/`consistency_mode`/스냅숏 시각
- `research/export_dashboard_json.py` — `totals_source`·`consistency_mode=single_snapshot`
- `scheduled-actions/{📈 업비트, 🇰🇷 한국, 🇺🇸 미국 ...}/check.sh` — `bar_receipts` DDL + `record_receipts()` + 적재 직후 호출(SAVEPOINT, 실패 무해)
- `research/verify_production_connected_20261120.py` — 시각 순서 검사를 새 의미(`bar_close ≤ scan_at ≤ feature_ready ≤ decision`)로 갱신

---

## 10-1. 운영 관찰 (이번 작업과 무관하지만 즉시 알아야 할 것)

`🔬 자가발전 패턴 연구` 30분 액션의 하트비트가 **2026-11-20 23:29 이후 `timeout no-json`/`rc=2 status=error`로 반복**되고 있다(00:59·01:30·02:00·02:29·02:59·03:30·04:00 전부).

- `generation_rotation`(UP, 셸 상한 38초)이 23:29 부터 JSON 을 못 내고, 02:59 부터는 `production_connected`(상한 14초)도 함께 `prod=None/None/None` 이다. 실측: 이 모듈을 직접 돌리면 US rotate 가 **16.9초**(내부 예산 11초를 넘겨 14초 상한에 잘림) 걸린다 → `timeout 14` 가 먼저 죽여 JSON 이 사라진다.
- 이 실패는 **본 작업의 수정 이전(23:29)** 에 시작됐다. 같은 시각 UP 회전이 `status=error` 로 떨어졌고 이후 회차가 계속 38초를 쓰고 잘린다. 액션은 여전히 조용히 종료(exit 1)해서 AI 를 깨우지 않지만, **그 시간 동안 새 세대·격자 평가·Shadow 등록이 진행되지 않았다.**
- 다음 회차 과제(권고): ① `stage_rotate` 가 내부 예산을 ingest 루프에서 실제로 확인하도록 수정, ② 셸 상한(14/38초)과 내부 예산의 간격 확대 또는 단계 분할, ③ 23:29 `status=error` 의 원인(회전 원장 `rotation_errors`) 확인.

## 11. 남은 한계 · 하지 않은 것

1. **pre-DEV 유니버스의 표본 한계**: UP 은 DB 가 담은 2.0일, KR·US 는 일봉 소스. "DEV 이전 10~12일 분봉 거래대금"은 우리 DB에 존재하지 않는다.
2. **UP H=30의 단일 생존 후보(H0119)**: 6,075 검정 family 로 보면 α=8.23e-6 이고 p=2.18e-5 는 이를 넘는다 → **셀 단위 생존일 뿐**이며 승격 근거가 아니다.
3. **P1-4 쌍 비교 불가**: 두 규칙의 신호가 겹치지 않아 동일 사건 1:1 비교를 만들 수 없었다. 보고한 차이는 일 단위 부트스트랩 추정이다.
4. **KR 실제 체결 가능 상승폭 미측정**: 호가·체결 데이터가 없다. MFE 는 이론 상한이다.
5. **US 수집 지연 개선 미적용**: 제안 3안만 제시(라이브 수집기 보호). 적용은 승인 후.
6. **OOS 표본 부족**: 동결 후 4.7시간, 사건 5건 — 판정 불가.
7. **legacy 행 35건 `collector_received_at = null`**: 계측 이전 봉이라 실측 불가(사유 기록). 이후 신규 신호부터 실측값이 채워진다.
8. **GitHub 게시·텔레그램 발송·`pickle_to_gpt.jsonl` 작성은 이번 회차 지침에 따라 하지 않았다**(수동 파일 전달 방식).
9. 실주문·전략 승격·사용자 알림 없음. 모든 수치는 연구·모의 기록이다.
