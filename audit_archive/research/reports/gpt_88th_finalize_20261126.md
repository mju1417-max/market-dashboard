# 제88차 마무리 (1~4 순차 적용·준비) — 실행 보고서

- 작성: 2026-11-26 18:06 KST · 지시: `research/directives/gpt_88th_finalize_20261126.md`
- 백데이터: `research/evaluation_summaries/gpt_88th_finalize_20261126.json`
- 경계(지시 준수): **실거래·자동주문·동결 전략·발송 잠금 그대로** · **운영 UP 분할 안 함** · **자동 절체 등록 안 함** · **아카이브 이동/삭제 안 함** · **REGIME_GATE 작업 안 함** · 회차 AI 호출 증가 0.

---

## 0. 한 줄 요약

| 단계 | 무엇을 | 결과 |
|---|---|---|
| 1 KR S16 R1·R2 | 운영 적용 | **적용 완료**(17:26 KST). 사본 실측: 41.6% 표본 → 보류 → 88.4% → 100% 완료. 실제 거래일 무수신은 `collection_delayed`로 표기(1,238종목 시도→0행, 다음 회차 30종목 표본) |
| 1 원장 라벨 | 보존 + 라벨 | 423건 신호 **삭제·덮어쓰기 0**(id·핵심필드 지문 대조 통과). 11-23 28 · 11-24 38 · 11-25 25 · 11-26 28 = `low_coverage_confirmed`, 11-17~20은 `pre_r1_zone` |
| 1 분리 | 판단>체결 | S16 `initialization_replay` 4건(decision_after_fill) + **VCP 044820**(15:59 판단/09:00 체결)를 처음으로 분모에서 분리 |
| 2 US reconcile | 운영 적용 | `p87_cutover.py phase_reconcile` 실측 갱신 적용. 소형 사본 전 단계 PASS(union 16,800 vs 합계 17,700, 겹침 900) |
| 2 US 백필 라우팅 | 운영 적용 | `check.sh`에 아카이브 직행 라우팅 연결. **운영과 byte-identical한 사본**에서 live 8,636 / archive 1,921 / fallback 0, 라이브∩부품 겹침 **0** |
| 2 공개 집계 | 일치 | 7,481,395 → **7,481,377**. 원인은 낡은 겹침 캐시(부품 3개 시절) → 부품끼리 겹친 18행 이중 계산. 캐시 자동 재계산으로 수정, 18:00 게시분에 반영 확인 |
| 3 UP 분할 | 준비 완료(보류) | v2 엔진: rollback 정상순서 제외 · **쓰기 잠금** · **유입분 anti-join 병합**. 사본에서 유입 40/40 보존, 라이브+아카이브 = precutover 정확히 일치. 80% = **409.60 MiB** |
| 4 Shadow ENTRY_GAP | 준비 완료(등록 대기) | `shadow_entry_gap.py` 자체검증 8/8 PASS, 영수증 검증 599/623, 슬롯 채움 비교(B vs C) 산출. 판정은 **성숙 200 + 블록 10** 뒤, 7일은 중간 점검 |
| 5 04시 3구분 | 연결 | `apply_status_88.py` + 생성기 §7-3. 테스트 보고서에서 **적용 6 · 사본 2 · 미확정 1** 출력 확인 |

---

## 1단계 — KR S16 R1·R2 운영 적용 · 원장 라벨 · 전진 분리

### 1.1 적용
| 항목 | 값 |
|---|---|
| 파일 | `research/forward_tracker_kr_s16.py` (86,297B) |
| sha256 | `972d8b57c813f137034cc5b357948297587b8ae7a7dbe93ad238542e3a2055f5` |
| 백업 | `.bak_p88_pre_r1r2_20261126T1725.py` (81,922B) |
| 자체검증 | `--self-test` **PASS**(신호 1·체결 1·청산 1·누적 +9.590%) |
| 적용 시각 | 2026-11-26 17:26 KST |

적용 후 **실제 회차**가 곧바로 돌았다(15:46 이후 매 5분 회차에서 트래커를 부른다):
- 17:24:00 회차 2초 quiet, `last_status`: `gate_dates=[]`, `coverage_pre={}`, `data_gate=complete`, 0.3s(no-op)
- 17:59:08 회차도 동일(0.6s). **오류 0.**
- 오늘 재검사 대상이 빈 이유: 최근 5거래일(11-20·23·24·25·26)이 모두 이미 `signal_dates`에 있어 R1이 **소급 재검사하지 않는다**(설계). 즉 오늘 회차는 "패치가 운영에서 정상 동작"만 증명하고, **새 평가일이 생기는 첫 회차는 11-27 15:46**이다.

### 1.2 R1·R2 동작 실측(운영 DB 사본, 운영과 같은 코드)
사본 `research/.p88_finalize/rt1` — 상태에서 11-26 확정 표시만 제거해 재검사를 강제했다.

| 회차 | gate_dates | 커버리지(전) | 수집 | 커버리지(후) | data_gate | 신규 신호 |
|---|---|---|---|---|---|---|
| 1 | 11-26 | **41.6%**(515/1,238) | 579종목 | 88.4% | **incomplete** | **0** |
| 2 | 11-26 | 88.4% | 144종목 | **100.0%** | complete | **0**(중복 확정 없음) |

→ **미달이면 완료를 보류하고, 채워지면 완료**한다. 41.6% 표본이 그대로 확정되던 종전 동작(오늘 2회차 `data_gate=complete`·`coverage=null`)이 재현되지 않는다.

사본 `research/.p88_finalize/rt2` — `--force-date 2026-11-27`(내일, 실제 거래일·아직 봉 없음):

| 회차 | 시도 | 봉 | 표기 |
|---|---|---|---|
| 1 | **1,238종목** | 0 | **`collection_delayed:2026-11-27`**(휴장 아님) · `nontrading` 마커 **없음** · `data_gate=incomplete` |
| 2 | **30종목**(PROBE_SYMBOLS) | 0 | 2.2초 — 예산 보호 확인 |

메타 실측: `collect_attempts:2026-11-27=1`, `collection_delayed:2026-11-27={attempted:1238, note:"실제 거래일 무수신 — 수집 지연 처리(휴장 아님)"}`.

### 1.3 원장 보존·라벨 (`research/p88_ledger_labels.py`)
- 라벨: 11-23·24·25·26 `low_coverage_confirmed`(47.0 / 43.9 / 41.6 / 41.6%), 11-17~20 `pre_r1_zone`.
- 구간 합계: **66건(28+38) · 53건(25+28)** = 보고 기준과 일치.
- 100% 재평가 대조(사본 H_full): 11-25 운영 25 vs 100% 63(누락 38), 11-26 운영 28 vs 74(운영만 2·누락 48). 원장은 **보존**, 참고값으로만 병기.
- 보존 검증(저장 전 자동): `s16 signals/pending/open ids·핵심필드`, `vcp open/closed/signals ids·핵심필드` **전부 불변** → 실패 시 저장 거부. 결과 **ok=true**, 총 신호 423건.

### 1.4 판단>체결 건 분리
- S16: `initialization_replay` 4건, 사유 전부 `decision_after_fill`(11-18 3건 + **11-26 094800 맵스리얼티**). 전진 분모 제외 유지.
- VCP: 장부에 late_fill 필드가 없었다 → `forward_separation` 추가, **044820.KS-2026-11-25** 분리(판단 11-26 15:59 / 체결 11-26 09:00, 6.98시간 늦음). 보유 3 → 실시간 2 + 분리 1. **삭제 없음.**
- VCP 트래커 보강(`forward_tracker_kr_vcp.py`, 백업 `.bak_p88_pre_sep_vcp_20261126.py`): 매 회차 `recompute_stats`가 분리 표시된 건을 **분모에서 빼고** `realtime_entries=2 · excluded_from_forward=1 · excluded_ids`를 남긴다(회차가 덮어써도 분리가 유지된다). 실행 확인: entries 3 / realtime 2 / excluded 1.

### 1.5 돈이 걸린 지점(보고)
11-26 확정 28건(41.6% 표본)은 **11-27 15:30 종가에 top3가 체결**된다. 부분 표본의 f5 상위3는 100% 재평가의 top3(에스텍·케이티알파·바디텍메드)와 **다른 종목**이다(운영: 맵스리얼티·메디톡스·CJ대한통운 계열). 지시대로 원장은 건드리지 않고 라벨로만 구분했으며, 이 사실을 04시 §7-3에 남긴다.

---

## 2단계 — US 백필 아카이브 직행 · 매니페스트 수정

### 2.1 `phase_reconcile` 수정 운영 반영
- `research/.p87_track_a/p87_cutover.py` 교체(sha `…`는 백데이터 참조). 마커: `[88차 트랙D 수정]`·`union_selfcheck`·`retention_cutoff_utc`.
- **원본 백업 공개**: 수정 전에 원본을 복사하지 않아, 88차 diff(부품 서명·행수 대조)를 역적용해 복원한 `research/.p88_finalize/p87_cutover_pre88.py`를 백업으로 남겼다. 코드 의미는 pre-88과 같고 주석·공백은 원본과 다를 수 있다(제 실수이며 숨기지 않는다).
- 소형 픽스처 전 단계 실행(3.4초): verify `ALL_PASS=True`, 교체 0.016s, **union 16,800**(합계 17,700·겹침 900), `union_selfcheck` 4항 전부 true, `retention_cutoff_utc=1795410000`(ET 11-23). → 종전에는 17,700을 '고유'로 게시했을 값이다.

### 2.2 오래된 백필 → 아카이브 직행
- 모듈 `research/us_bar_routing.py`(자체검증 PASS: 멱등·충돌 무해·창 분할).
- 수집기 `check.sh` 연결: `store_bars` 확정봉을 창 안/밖으로 갈라, 창 밖은 **최신 부품**에 `INSERT OR IGNORE`, 영수증도 부품에만. 실패하면 **라이브 폴백**(손실 0)하고 `us_bar_route.json`에 남긴다. 백업 `check.sh.bak-p88-pre-route-20261126`.
- 사본 통합 시험(운영과 **byte-identical** check.sh, `US_FORCE_RUN=1 US_TEST_MODE=1`):

| 항목 | 값 |
|---|---|
| 이번 회차 | live 8,636행 · **archive 1,921행** · fallback 0 |
| 부품 증가 | 731,930 → 733,851 (+1,921) |
| 라이브∩부품 겹침 | **0** |
| 백필된 종목의 창 밖 봉 | MU 0/1,921 · SNDK 0/1,920 · TMC 0/960 · JMIA 0/1,003 (전부 부품으로) |
| 영수증 | 부품에 5,084건 이동(신규 봉 1,921 + 이미 있던 봉 재수신) |

### 2.3 공개 집계 일치
- 원인: `us_overlap` 캐시 서명이 **부품 3개 시절** 값이라, 4번째 부품이 추가된 뒤 `overlap=None → 0`으로 계산돼 **부품끼리 겹친 18행**(11-18 ET 애프터장 12 + 6)이 두 번 세어졌다. 게시값 7,481,395 = 라이브 1,996,960 + 부품 5,484,435(겹침 포함).
- 수정(`research/export_dashboard_json.py`, 백업 `.bak_p88_pre_overlap_20261126.py`): 서명이 바뀌면 겹침(라이브∩부품 + 부품∩부품)을 **그 자리에서 재계산**(8.82초, 서명당 1회)하고, 계산 실패 시 `unified_bars=null`(틀린 수를 게시하지 않음).
- 결과: **게시 7,481,377 = 고유 7,481,377**(2026-11-26 18:00:49 게시, computed 18:00:47). 04시 검사는 GitHub API로 읽어 CDN 캐시를 피한다.

### 2.4 11-27 18:00 재개 후 첫 신규 봉
- 연결: `research/apply_status_88.py`의 `US_FIRST_NEW_BAR`(max(ts_kst) ≥ 11-26 10:00 & 재개 시각 이후 판정) + `rec_04am_checklist.py` 3항 주석.
- 현재: `max_bar=2026-11-26T09:59:00` → **"추수감사절 휴장 — 11-27 18:00 KST 재개 후 확인 예정(미확정)"**.

---

## 3단계 — UP 수동 분할 준비(실행 아님)

### 3.1 엔진 v2 (`research/p88_up_split_v2.py`)
1. **정상 순서에서 rollback 제거** — `order = preflight→backup→build→verify→swap→post→manifest`. 원복 검증은 `--phase rollback-test`(별도)로만.
2. **쓰기 잠금** — 교체 직전 라이브 DB에 `BEGIN IMMEDIATE`, 교체·유입병합 후 커밋. 수집기 쓰기는 busy_timeout으로 밀린다.
3. **절체 중 유입분 보존** — 교체 후 옛 라이브에서 **키 anti-join**(라이브·부품에 없는 행)을 워터마크−24h 창으로 병합.
4. **80% 기준 명시** — `TRIGGER_BYTES=429,496,729B = 409.60 MiB`.

### 3.2 사본 검증(실측)
| 단계 | 값 |
|---|---|
| preflight | 381.742 MiB(74.56%) · 트리거까지 **27.86 MiB** · idle=True |
| backup | 6.19s · 2,340,672행 · 영수증 752,584 · qc ok · watermark 17:42 |
| build | live 167.805 MiB/914,989 · archive 213.488 MiB/1,425,683 · 합=백업 |
| verify | ALL_PASS(겹침 0·누락 0·추가 0) |
| **swap** | **0.0865s** · 잠금 ok · -wal 0B · 유휴 |
| **유입 병합** | 1차 +7 / 수정 후 +33 = **40행·40영수증** · 누락 0 · 15.8s |
| post | 167.816 MiB(32.78%) · qc ok · WAL |
| manifest | live 915,029 + parts 1,425,683 · 겹침 0 |
| 보존 | **precutover 2,340,712 = 라이브∪아카이브 2,340,712** · 합성 유입 40/40 라이브 존재 |
| 잠금 시험 | 잠금 중 다른 연결 `database is locked`(1.01s) → 해제 후 정상 |

### 3.3 시험이 잡아낸 결함(중요)
워터마크 초과분만 옮기는 1차 구현은, **워터마크보다 조금 오래된 봉이 늦게 들어오면** 그 행을 precutover 사본에만 남겨 통합 조회에서 사라지게 했다(합성 40건 중 **33건**). anti-join 병합으로 고쳐 40/40 보존을 확인했다. 이 수정이 없었다면 운영 첫 절체에서 조용한 손실이 났을 것이다.

### 3.4 실행안
`research/reports/up_split_v2_runplan_20261126.md` — 승인 후 1회, 단계별 명령·소요(약 4분)·직후 확인·원복 경로·80% 기준 포함. **운영 실행·예약 등록·아카이브 이동/삭제는 하지 않았다.**
현재 운영 UP: **382.2 MiB(400,736,256B)** — 80% 기준의 93.3%, **27.4 MiB 남음**. 7일 증가(21.13 MiB/일)면 **약 1.3일** 후 80%.

---

## 4단계 — Shadow `ENTRY_GAP` 우선 준비 (`REGIME_GATE` 보류)

- 실행기 `research/shadow_entry_gap.py`, 사전등록 `research/.p88_track_b/shadow_prereg_UP_GEN3_ENTRY_GAP_R2.json`.
- **영수증 검증**: `bar_receipts`에 신호봉·진입봉 영수증이 있는 건만 측정(인샘플 확인 623건 중 **599 검증 / 24 미검증**, 미검증은 분모 제외).
- **슬롯 채움 비교**(같은 후보·같은 비용·20건/일·30분 쿨다운): A 기준선 / **B 필터+다음 후보로 슬롯 채움(실제 운영)** / C 필터+슬롯 비움(순수 효과). C는 후보 슬롯 20개에서 끊어 빈 슬롯이 남는다.
- **판정 고정**: 7일 = 중간 점검(verdict=running 유지) / 최종은 **성숙 200건 + 독립 블록 10개**(블록=KST 일, 성숙 5건 이상) 동시 충족 후. 1차 CI하한>0·PF>1.05·상위3 제외 양수, 2차 A 대비 +0.10%p, 중단 성숙 75건에서 CI상한<0 또는 PF<0.85.
- **자체검증 8/8 PASS**(예산·취소 슬롯·C<B·B>A·중간점검 미판정·200+10 충족 후 판정·통과 판정).
- 인샘플 기계 확인(판정 아님): A n=60 평균 −0.7241%(PF 0.351) / B n=60 +0.0012%(PF 1.001) / C n=24 — **인샘플 수치는 판정에 쓰지 않는다.**
- **등록 안 함(승인 대기)** · `REGIME_GATE` 작업 안 함.

---

## 5단계 — 04시 보고 3구분 + 통합 보고서

- `research/apply_status_88.py`: 항목마다 **지금 상태를 확인하는 검사**를 붙였다(파일 지문·원장 키·공개값 대조·최대 봉). 검사가 실패한 '적용' 항목은 자동으로 **미확정으로 내려** 표기한다.
- `daily_report_generator.py` §7-3 연결(백업 `.bak_p88_pre_applyblock.py`). 테스트 생성(`research/.p88_finalize/report_test.md`):

| 구분 | 건수 | 항목 |
|---|---|---|
| 실제 운영 적용 | 6 | KR R1·R2 · 원장 라벨 · 전진 분리 · p87 reconcile · US 백필 라우팅 · 공개 집계 일치 |
| 사본 검증 | 2 | UP 분할 v2 실행안 · Shadow ENTRY_GAP R2 |
| 미확정 | 1 | 11-27 18:00 재개 후 첫 신규 봉 |

- 백데이터 JSON에도 같은 블록(`apply_status_88`)이 들어간다.

---

## 6. 미확정·남은 일

1. **KR R1·R2의 새 평가일 첫 실제 회차 = 11-27 15:46**. (오늘은 재검사 대상이 없어 no-op만 확인)
2. **US 첫 신규 봉 = 11-27 18:00 재개 후** — 04시 §7-3·체크리스트 3항이 자동 판정.
3. **US 백필 라우팅의 운영 첫 발동**도 재개 후 수집 회차에서 확인된다(사본에서는 실측 완료).
4. **UP 수동 분할 실행 = 승인 대기**. 80% 기준까지 27.4 MiB(약 1.3일) 남았다. 실행안은 준비 완료.
5. **Shadow ENTRY_GAP 등록 = 승인 대기**(폴더·스크립트 준비 완료, 등록 전 표본 0건).
6. `p87_cutover.py` 원본 백업은 diff 역적용 복원본이다(제 실수 공개).
7. 대형 사본(`sbx_us2`)의 `phase_reconcile` 재실행은 2.7M행 손실검사가 셸 300초를 넘겨 미완 — 같은 코드 경로를 소형 픽스처(`p87_us_cutover_mini.json`)로 전 단계 검증했다.

## 7. 산출물

- 보고서·백데이터: `research/reports/gpt_88th_finalize_20261126.md` · `research/evaluation_summaries/gpt_88th_finalize_20261126.json`
- 코드: `forward_tracker_kr_s16.py`(패치) · `p88_ledger_labels.py` · `us_bar_routing.py` · `.p87_track_a/p87_cutover.py`(패치) · `export_dashboard_json.py`(패치) · `scheduled-actions/🇺🇸-미국주식-패턴-분석/check.sh`(패치) · `p88_up_split_v2.py` · `shadow_entry_gap.py` · `apply_status_88.py` · `rec_04am_checklist.py`(보강)
- 증거: `evaluation_summaries/p88_ledger_labels_20261126.json` · `p87_us_cutover_mini.json` · `.p88_finalize/up_inflow_verify.json` · `.p88_finalize/us_sbx/state/us_bar_route.json` · `.p88_finalize/rt1`·`rt2` · `shadow/shadow_entry_gap_status.json` · `.p88_finalize/report_test.md`
- 계획·백업: `reports/up_split_v2_runplan_20261126.md` · `.bak_p88_pre_r1r2_20261126T1725.py` · `.bak_p88_pre_labels_*.json` · `.bak_p88_pre_overlap_20261126.py` · `check.sh.bak-p88-pre-route-20261126` · `.bak_p88_pre_applyblock.py` · `.p88_finalize/p87_cutover_pre88.py`
