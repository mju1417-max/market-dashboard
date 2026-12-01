# REPRO_SPEC — 독립 재현 규격

작성 2026-12-01 KST · 대상: P119(1시간봉 특징·전방 라벨), P120(분할·체결필터·MLP/HGB), P123(기호 회귀·승격 게이트)
함께 보는 파일: `repro_verify.py` · `test_repro_verify.py` · `expected_outputs.json` · `universe_frozen.json`
· `REPRO_ENVIRONMENT.md` · `NON_RECOVERABLE_DATA.md` · `DATA_ACCESS_GUIDE_ADDENDUM.md`

---

## 0. 한 줄 요약

원시 시세는 넘기지 않는다. 대신 **① 계산 규칙(수식 그대로)**, **② 고정 시드 합성 표본**,
**③ 기대 출력값**을 주고, 받는 쪽이 `repro_verify.py --check` 한 번으로 우리 계산을 독립 재현한다.
실데이터 수치는 원장·보고서로만 공유한다.

```
python3 repro_verify.py --check     → PASS 독립 재현 일치 (특징·라벨·분할·선택·게이트, rtol 1e-6)
```
현재 상태(2026-12-01 21:5x KST): **PASS** · 단위 테스트 21/21 PASS.

---

## 1. 데이터 스키마

### 1.1 1분봉 원본 (수집기 산출, 비공개 경로)
`📈-업비트-모의투자-분석/state/upbit_1m.db` · `🇰🇷-한국주식-패턴-분석/state/kr_1m.db` · `🇺🇸-미국주식-패턴-분석/state/us_1m.db`

```sql
CREATE TABLE candles_1m(
  market TEXT,          -- UP: 'KRW-BTC' / KR: '005930' / US: 'NVDA' (인덱스는 'REF' 행)
  ts_utc TEXT,          -- 'YYYY-MM-DDTHH:MM:SS' (UTC, 봉 시작)
  ts_kst TEXT,          -- 같은 시각 KST
  open REAL, high REAL, low REAL, close REAL,
  volume REAL,          -- 봉 거래량(코인 수/주)
  trade_price REAL,     -- 마지막 체결가
  PRIMARY KEY(market, ts_utc));
CREATE TABLE bar_receipts(market TEXT, bar_ts INTEGER, received_at INTEGER,  -- epoch sec
  PRIMARY KEY(market, bar_ts));                                              -- '우리가 언제 받았나'
```

### 1.2 연구용 봉 DB (`research/.p119/bars.db`, 383.7MB)
```sql
CREATE TABLE bars(
  market TEXT,      -- 'UP' | 'KR' | 'US' | 'REF'(시장 지수)
  symbol TEXT, interval TEXT,   -- '1h' | '4h' | '15m'
  ts INTEGER,                   -- 봉 시작 epoch
  open REAL, high REAL, low REAL, close REAL, volume REAL, value REAL,  -- value = close×volume(거래대금)
  PRIMARY KEY(market, symbol, interval, ts)) WITHOUT ROWID;
```
실측 범위(2026-12-01): `UP 1h` 1,363,474행(135종목, 2025-02~) · `KR 1h` 1,178,860행(281종목, 2023-11~) ·
`US 1h` 1,450,743행(293종목, 2023-12~) · `REF 1h` 23,896행(지수 5종). 인덱스 종목: UP `KRW-BTC`, KR `^KS11`, US `^GSPC`.

### 1.3 특징 행렬 (`research/.p119/feat_{MK}.npz`, `research/.p118/feat_{MK}.npz`)
`F`(float32, 행=봉, 열=34) · `ts` · `sym`(종목 인덱스) · `names` · 1h는 `entry/mfe/mae/term`(5개 지평) 동봉.
행 순서는 **(symbol, ts) 오름차순** — 정렬이 어긋나면 라벨이 한 칸 밀리므로 로드 시 길이 검사를 한다.

### 1.4 예측·결과 원장 (`scheduled-actions/🚀-실시간-추천-발송-연결/state/rec_live.db`, 비공개)
| 테이블 | 역할 | 이 평가가 쓰는 열 |
|---|---|---|
| `judgment_record` | 판단 시점 예측 | `exp_rise_pct`, `pred_version`, `horizon_sec`, `judged_at_ts` |
| `surge_event` | 급등 사건·발송 스냅숏 | `detail_json.alert`(발송 본문에 적은 값), `send_state`, `first_ts` |
| `shadow_handoff` | 결과 채점 | `max_pct`(MFE), `end_pct`, `hit_target`, `hit_stop`, `entry_ref`, `stop_pct` |
| `outcome` | 비용 차감 손익 | `realized_pct`, `mfe_pct`, `settle_basis` |
| `missed_surge` | 미포착 분류(참고) | `class_code`, `start_ts` |

### 1.5 예측 불변 원장 (P4 산출, `research/state/forecast_immutable_ledger.jsonl`)
한 줄 = 한 판단. 필드 정의·해시 사슬 규칙은 8절.

---

## 2. 데이터 컷오프

| 구분 | 값(실측) | 의미 |
|---|---|---|
| 유니버스 컷오프 | UP `2026-11-10T23:59+09:00` · KR `2026-11-10T08:59+09:00` · US `2026-11-10T23:29+09:00` | 이 시점 **이전 봉만** 보고 종목 선정. 이후 정보 0 |
| 개발 구간 시작 | 컷오프 직후 | 학습·특징 표준화·임계값 고정 구간 |
| OOS 시작 | 전체 기간의 65% 지점(+72h 엠바고) | **1회만** 평가 |
| 연구 봉 DB 최신 | `bars.db` 2026-12-01 이전 마감 봉 | 이후 봉은 다음 갱신에서 |
| 1분봉 DB | UP 2026-11-16~ · 수신기록 2026-11-21~ | 수신 시각은 그 이전 복원 불가 |
| 고빈도 호가 | 2026-11-29~ (7일 보존) | 지나면 삭제 — `NON_RECOVERABLE_DATA.md` |

원칙: **컷오프 이후 데이터는 특징·라벨·유니버스 어디에도 쓰지 않는다.** 재현 시에도 같은 순서를 지켜야
같은 숫자가 나온다.

---

## 3. 고정 유니버스 (UP/KR/US 각 150종목)

`universe_frozen.json` — 종목 코드·컷오프·해시가 들어 있다(가격·거래대금은 넣지 않았다).

| 시장 | 종목 수 | 컷오프 | lookback | 가격 하한 | 지문(sha256[:16]) |
|---|---:|---|---:|---:|---|
| UP | 150 | 2026-11-10 23:59 KST | 10일 | 10 KRW | `9c998f9d31278990` |
| KR | 150 | 2026-11-10 08:59 KST | 12일 | 1,000 KRW | `61496de1cbf79213` |
| US | 150 | 2026-11-10 23:29 KST | 12일 | 1 USD | `cc29472b8296e755` |

지문 재계산(`repro_verify.py --report` 가 자동 확인, 현재 3/3 일치):
```python
sha256(json.dumps({market, cutoff, lookback_days, n, price_floor, symbols},
                  sort_keys=True).encode()).hexdigest()[:16]
```
선정 규칙: 컷오프 이전 lookback 구간의 누적 거래대금(close×volume) 내림차순 → 가격 하한 미만 제외 →
상위 150. 층화·랜덤 없음. 컷오프 이후 봉·상장폐지 정보는 쓰지 않는다.

---

## 4. 특징 정의 (P119 · 26개 재현 대상 / 원본 34개 중)

수식은 `research/.p119/lib119.py` 와 **문자 단위로 같다**. 재현 구현은 `repro_verify.compute_features`.

| # | 이름 | 정의 |
|---:|---|---|
| 0 | `r1` | `c[t]/c[t-1]-1` (첫 봉 0) |
| 1..5 | `r3 r6 r12 r24 r72` | `c[t]/c[t-k]-1` |
| 6 | `vol24` | `rstd(r1,24)` |
| 7 | `atr24` | `mean(TR,24)/c`, `TR=max(h-l,|h-c_prev|,|l-c_prev|)` |
| 8 | `rng24` | `(max(h,24)-min(l,24))/c` |
| 9,10 | `vr6_24 vr24_120` | `mean(v,6)/mean(v,24)` · `mean(v,24)/mean(v,120)` |
| 11 | `hh24` | `c/max(h,24)-1` |
| 12,13,14 | `c_ma24 c_ma120 ma24_120` | `c/mean(c,24)-1` · `c/mean(c,120)-1` · `mean(c,24)/mean(c,120)-1` |
| 15 | `pos24` | `(c-min(l,24))/(max(h,24)-min(l,24))` |
| 16 | `upfrac24` | `mean(1[r1>0],24)` |
| 17,18,19 | `d_ret1 d_gap d_dd20` | **전일까지**의 일봉: 전일 수익률 · 당일 시가/전일 종가−1 · 전일 종가/20일 최고−1 |
| 20..24 | `idx_r24 idx_r120 idx_ma20_60 idx_dd20 idx_ma60` | 시장 지수: 24·120봉 수익률, MA20/MA60−1, **아래 ⚠**, MA60 위치 |
| 25 | `tod` | `(ts % 86400)/86400` |

**⚠ 이름/값 불일치(생산 코드 그대로 재현, 수정 대상) — `P119-IDX-LABEL-SWAP`**
`lib119.compute` 는 `idx_dd20` 열에 **지수/MA60−1**(지수 위치)을, `idx_ma60` 열에 **지수/480봉 최고−1**(낙폭)을
넣는다. 즉 두 열의 이름과 의미가 뒤바뀌어 있다. 재현은 **값 그대로** 옮겨 숫자를 맞추고, 해석·보고에서는
이 사실을 명시한다(합성 표본 대조: 24개 특징 최대상대오차 6e-8, 이 두 열만 맞바꾸면 일치).

정규화: 개발 구간 중앙값·IQR 로 `x=(f−median)/IQR`, NaN→0, `clip[-8,8]`. **전체 구간 통계 금지.**

---

## 5. 라벨 · 체결 규칙 (P119/P120)

- 진입: 신호봉 **다음 봉 시가**(`entry`). 청산: 목표가/손절가/보유시간 만기(마지막 봉 종가).
- 지평 `H ∈ {6,12,24,48,72}시간`, 목표 `TP ∈ {3,5,8,10}%`, 손절 `SL ∈ {없음,3,5}%`.
- 전방 라벨: `mfe = max(h[t+1..t+H])/entry−1`, `mae = min(l[…])/entry−1`, `term = c[만기]/entry−1`.
- 수익: 목표 도달 봉이 있으면 `+TP`, 없으면 `term`. **손절 검사가 목표보다 먼저**(보수적).
- 비용(왕복): `UP 0.45% · KR 0.25% · US 0.15%`.
- 체결 필터(제외 조건): 다음 봉 시가 갭 >5%, 진입봉 가격 고정(시=고=저), 진입봉 거래량 < 신호봉 20%,
  신호봉 자체 +25% 이상.

---

## 6. 학습·검증 분할 (P120)

| 구분 | 규칙 |
|---|---|
| 개발(IS) | 전체 시간축의 전반 **65%**, 끝에서 **72시간 엠바고** |
| 개발 내부 | 개발 구간을 다시 전/후반으로 나눠 `dev1`(학습)·`dev2`(조기종료·모델선택) |
| OOS | 나머지 35% — **1회만** 평가(재선택 금지) |
| 표준화 | 개발 구간 중앙값·IQR (OOS 통계 사용 금지) |
| 임계값 | 선택률 p%의 점수 컷은 개발 구간에서 고정 |

재현 코드: `repro_verify.split_hourly` (원본 `lib120.split_hourly` 와 동일, 교차검증 일치).

### 6.1 Walk-Forward (P120 `wf.py`)

IS/OOS 한 번 자르기만으로는 "그 시점에 실제로 예측할 수 있었나"를 보여주지 못한다. 그래서 P120 은
개발·OOS 를 각각 **4블록**으로 나누고, **각 블록은 그 블록 시작 이전 데이터로만 학습한 모델**이 채점한다.

| 규칙 | 값 |
|---|---|
| 블록 수 | 개발 4 · OOS 4 (일자 경계로 균등 분할) |
| 엠바고 | 1시간봉 **3일(72h)** · 일봉 15일 |
| 학습 상한 | 250,000행(`MAXTRAIN`), 최소 20,000행(`MIN_TRAIN`) |
| 표준화·임계값 | 블록 학습창에서만 적합(블록 밖 통계 0) |
| 모델 | MLP(max_iter 30, n_iter_no_change 5)·HGB(250, no_change 20), `random_state=7` |

재현 코드는 모델 학습을 빼고 **같은 블록 규칙**으로 GP 수식을 채점한다(`repro_verify.wf_blocks`,
`evaluate_expr_wf`). 블록마다 표준화를 그 블록의 학습행으로만 다시 적합하므로, 재현 결과가
"미래 정보를 쓰지 않았다"는 것까지 확인된다(테스트: `test_walk_forward_blocks_have_no_leakage`).

---

## 7. 난수 시드 · 모델 사양

| 대상 | 값 |
|---|---|
| 합성 표본 | `SEED = 20261201` (`numpy.random.default_rng`) |
| 부트스트랩 | `seed = 7`, 2,000회, **일(day) 블록** 재표집, 95% 구간 |
| 표준화 표본 추출 | `P123 std_fit` 은 개발행 60,000개 상한, `seed=3` (재현 코드는 전량 사용 — 아래 참조) |
| MLP(분류·회귀·알파) | `MLPClassifier/Regressor(hidden=(64,32), relu, alpha=1e-3, batch=2048, lr=1e-3, max_iter=40, early_stopping, n_iter_no_change=6, validation_fraction=0.12, random_state=7)` |
| HGB(분류·회귀) | `max_iter=300, lr=0.06, max_leaf_nodes=31, min_samples_leaf=100, l2=1.0, early_stopping, n_iter_no_change=25, random_state=7` |
| GP(P123) | 개체군 300, 부분표본 120,000, 깊이 ≤4, 선택률 p∈{2,5} **둘 다** 통과해야 승격 |

**재현하지 않는 것**: 위 신경망·부스트팅 **가중치 학습**은 라이브러리·스레드에 따라 비트 단위가 달라진다.
그래서 재현 대상은 ⑴ 입력(특징·라벨·분할·체결필터) ⑵ 평가 게이트 ⑶ GP 수식 해석·선택까지다.
모델을 다시 학습해 같은 숫자를 얻으려면 같은 sklearn 버전·같은 행 순서·같은 스레드 수가 필요하다.

---

## 8. P4 예측 불변 원장 스키마 (이번에 신설)

파일: `research/state/forecast_immutable_ledger.jsonl` (+ `.head.json`)
한 줄 = `{schema, seq, forecast_id, recorded_at, origin, rec_id, event_key, market, symbol, symbol_name,
strategy, model_version, stage, tier, decision_ts, horizon_sec, exp_rise_pct, exp_rise_state,
exp_rise_scope, exp_rise_strategy_pct, pred_prob, pred_prob_n, pred_prob_ci_low, eta_min, eta_state,
target_pct, stop_pct, cost_bp, base_px, send_state, source, source_ref, prev_hash, record_hash}`

| 규칙 | 내용 |
|---|---|
| append-only | 코드가 파일을 `"a"` 로만 연다. 기존 줄을 고치는 경로가 없다 |
| 해시 사슬 | `record_hash = sha256(prev_hash + b"\n" + canonical(payload))` |
| 꼬리 탐지 | `.head.json` 에 마지막 `count`·`seq`·`record_hash` — 마지막 줄 삭제도 잡는다 |
| 멱등 | `forecast_id = sha256(f"{rec_id}|{stage}|{horizon_sec}")[:16계열]` 로 한 판단 1행 |
| 검증 | `forecast_ledger.py --verify` → 변조·삭제 위치를 줄 번호로 알려준다 |
| 한계 | 파일 전체를 통째로 다시 쓰는 행위는 막지 못한다 → 머리 해시를 보고서·감사 아카이브에 남겨 대조 |

값의 정의: **발송 본문에 적은 그 값**을 고정한다. `pred_prob` 는 `rec_cond_forecast` 의 **비용차감 승률**이며
`exp_rise_pct` 는 조건 버킷의 **MFE 중앙값**이다. 원장에 없는 값은 `unmeasured` 로 두고 0 으로 채우지 않는다.

---

## 9. 기대 출력값 (`expected_outputs.json`)

`repro_verify.py --emit` 이 만든 값과 `--check` 가 다시 계산한 값이 **rtol 1e-6** 으로 같아야 한다.
현재 값(2026-12-01, seed 20261201, 12종목×900봉):

| 항목 | 값 |
|---|---|
| 특징 유한비율 | 0.8937 (26개 열) |
| 라벨 유효(72h) | 10,788행 |
| 체결 필터 통과율 | 0.9489 |
| MFE(72h) | 평균 0.0385 · 중앙 0.0307 · p90 0.0776 |
| 분할 | cut 1796102460 (dev 6,156 / oos 3,780) |
| 수식 A · p=2 | n=71 · 평균 −0.00553 · CI하한 −0.02054 · 게이트 fail |
| 수식 A · p=5 | n=178 · 평균 −0.00082 · CI하한 −0.01541 · 게이트 fail |
| 수식 B(부호 반전) · p=2 | n=71 · 평균 +0.00989 · CI하한 −0.00222 · 게이트 fail |
| 난수 대조 C · p=2 | n=71 · 평균 −0.00523 · 게이트 fail |
| 수식 A · Walk-Forward p=2 (OOS 4블록) | n=160 · 평균 −0.00665 · CI하한 −0.01737 · 블록별 [−0.00402, +0.005902, −0.025078, −0.003407] · 게이트 fail |

읽는 법: 합성 표본에는 **실제 알파가 없다**(수익률 평균 0으로 맞췄다). 그래서 게이트가 전부 fail 인 것이
정상이다 — 이 숫자들의 목적은 "같은 계산이 같은 값을 낸다"를 확인하는 것이지 성과 주장이 아니다.
게이트가 **통과를 내는 조건**(평균>0 · CI하한>0 · 상위5일 제외>0 · 3블록 모두>0)은 단위 테스트에서
합성 손익 배열로 따로 검증한다(`test_repro_verify.GateTest`).

---

## 10. 재현 절차 (받는 쪽)

```bash
pip install "numpy==2.5.4"
python3 repro_verify.py --check      # PASS 면 우리 계산과 일치
python3 test_repro_verify.py         # 21/21 PASS
python3 repro_verify.py --report     # 위 표를 직접 확인
```
실데이터 수치까지 검증하려면 원장·DB 가 필요하다(비공개 경로). 그때는 값이 아니라 **규칙**만 공유하고,
수치는 `forecast_eval_latest.json` 요약으로 비교한다.
