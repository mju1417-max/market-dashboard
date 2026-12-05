# 16시 심층감사 후속 검증 — 모니터 원장 오류 · 04시 발송 증거 · 스윙 표기 · GEN3 장부차

- 감사 ID: `GPT-PICKLE-DEEP-CAUSAL-THROUGHPUT-20261205-01` (2026-12-05 16:07:10 KST 접수)
- 처리: P108 외 4개 항목(모니터/원장 · 04시 메타/발송 · 스윙 v3 · GEN3 장부차)을 로컬 파일·코드·원장(`mode=ro`)으로 독립 실측하고, 확인된 표기·파싱 결함 4건을 수정·시험했다.
- 경계: 원본 DB는 `mode=ro`만 사용. 텔레그램 재발송 0, 실거래·추천·승격·예약 변경 0. P108 코드는 건드리지 않았다(별도 핸드오프에서 처리 중).
- 기준 시각: 2026-12-05 16:30 KST.

## 0. 결론 요약

| 항목 | GPT 지적 | 실측 판정 | 조치 |
|---|---|---|---|
| 15:49 `SQLITE_CANTOPEN(14)` | 발생·재현 여부 | **사실이고 상시적** — 오늘 07:03~16:14 게시 100회 중 96회, research 갱신 24창 중 23창이 error 14. 전부 사본 폴백으로 `ok=true`, 데이터 손실 0 | 표기 2건 수정(사본을 `live`로, 나이 0.0초로) |
| `audit 2.563s / 2.5s` 초과 | 3절 미확인 | **사실** — 15:49 2563ms, 100회 중 20회 초과(최대 3410ms). 원인은 `rec_live.db` 질의(잠금 시 2.4~3.8초), 원장 재시도와 별개 | 질의 전체 마감 1.2s + 절 순서(가벼운 절 먼저) 수정 |
| `data_age0=live` | 표현 오류 | **사실** — 사본 96회 중 93회를 `shadow_metrics_source=live`로 게시. `data_age_sec=0.0`은 사본 생성시각 기준이라 항상 0 | `mode` 기준 판정 + 사본 나이를 원장 mtime 기준으로 |
| `daily_auto_preview_20261205` vs `20261205` `same_date=false` | 파싱 원인 | **사실** — 파일명에서 `daily_review_`만 제거해 auto 파일이면 stem 전체가 남았다 | 접두 2종 처리, 시험 `true` |
| `message_id=3537` vs API 증거·`① 확인` | 문구 충돌 | **문구가 틀림** — 마커에 3537·04:14:30·`direct_send_after_gen_timeout`이 있고 API 원장 행은 없다. 감사문은 "①만 확인"이라 썼지만 같은 블록의 `server_accepted=false`와 모순 | 마커 키(`cutoff_kst`/`sent_at_kst`) 수정 + 문구를 "① 부분 확인"으로. **재발송 안 함** |
| 스윙 `47/55` 전역 자본 | 분모 혼용 | **수치 영향 없음** — 47청산 집합으로 다시 계산해도 5슬롯 성과 동일(6건 +2.4808%, 기록 7건 +5.9081%). 55/57은 8~10건(미청산·후속 청산)을 분모에 더한 표기 문제 | 보고서에 재계산 근거 기재(코드 무변경) |
| `C1 no-fill gap>5%` vs `-5.27%` | 부호 불일치 | **표기 오류** — 필터는 `|gap|>5%`이고 203650은 −5.27%. 데이터·필터는 정상 | 코드 라벨 `abs_gap_gt_5pct`로 수정(게시된 v3 표기는 유지) |
| GEN3 `211건 / -76.422pp` | 신규 거래 여부 | **사실(신규 211건)** — ID 기준 211건(4684~4895), 합 −76.434pp, 전부 `120분 만기`. 소급 재채점 없음 | 조치 없음 |

---

## 1. `monitor/latest.json` · `knowledge.db`

### 1.1 15:49 회차 실측

`mju1417-max/market-dashboard` 커밋 `52104d89`(`monitor: latest 2026-12-05 15:49 KST`):

- `audit.build`: `elapsed_ms=2563`, `budget_ms=2500`, `over_budget=true`
- `daily_dev` · `kr_scan_recovery` · `precomputed`: `status=unconfirmed`, `reason=시간 예산(2.5s) 초과 — 이번 회차 미확인`
- 같은 회차 `research.ledger_read`: `mode=snapshot_copy`, `ok=true`, `error_code=14`, `error_name=SQLITE_CANTOPEN`, `error_text=OperationalError: unable to open database file`, `attempts=4`, `waited_ms=6384`, `retry_wait_ms=3070`, `snapshot_ms=3309`, `snapshot_at=15:38:35`, `snapshot_gen=gen_1796452712654`, `ledger_mtime_age_sec=411.5`, `data_age_sec=0.0`
- 세 시장 `markets.*.shadow_query`가 동일 실패를 공유하고, 셋 다 `shadow_metrics_source=live`로 게시됐다.

### 1.2 CANTOPEN은 일회성이 아니라 상시 경로다

오늘 07:03~16:14 게시 100회(같은 research 캐시를 쓰는 회차 포함)를 전부 내려받아 집계했다.

- `mode=snapshot_copy` **96회**(전부 `error_code=14`), `mode=ro` 4회(12:09~12:24 한 창)
- research 갱신 창 24개 중 **23개가 error 14**, 1개(12:09~12:24)만 직접 조회 성공
- 재시도 비용: 창마다 4,493~8,835ms(`retry_wait_ms` 3,070~5,670 + `snapshot_ms` 1,423~5,670)
- 폴백은 매번 성공(`ok=true`)했고, 사본은 `gen_*` 새 세대에 만들어져 손실은 없다. 다만 사본 내용의 기준은 원장 mtime이며, 15:49에는 **411.5초 전**(15:31:50) 값이었다.

원인: 이 원장은 `knowledge.db` 322MB **WAL** DB이고, 모니터는 `📊-업비트-전진검증-채점` 액션 샌드박스에서 다른 액션의 `state/`를 `file:...?mode=ro`로 연다. 예약 샌드박스는 자기 `state/` 밖이 읽기전용이라 WAL `-shm` 경로를 정상적으로 열지 못한다. 같은 원인이 `research/safe_ro.py`에 1분봉 DB용으로 이미 문서화돼 있고, P108 액션은 같은 이유로 `TMPDIR=$STATE/tmp`를 고정해 두었다(주석: "SQLITE_CANTOPEN(14) 재발 방지 — 기본 TMPDIR 이 작은 tmpfs").

재현 시도(격리 사본):
- WAL DB를 읽기전용 디렉터리에 두고 `mode=ro` → `SQLITE_READONLY_DIRECTORY(1544)` (14 아님)
- `-shm`을 0444로 두고 `mode=ro` → 정상 오픈
- 즉 "읽기전용 디렉터리" 하나로 14를 재현하지는 못했다. 관측된 14는 `-shm` 접근과 임시파일 경로(tmpfs) 중 하나가 막힌 경우로 보이며, 이 환경에서 공유 `/tmp`를 채우는 재현은 다른 액션에 피해가 가서 하지 않았다. **현상·빈도·폴백·비용은 실측으로 확정**이고, 정확한 errno 분기만 미확정으로 남긴다.

권고(미적용): 모니터 액션에도 `TMPDIR=$FT_STATE/tmp`를 걸고, 가능하면 `safe_ro`의 복제본/backup 경로를 쓰거나 원장 소유 액션이 `knowledge.db.replica.db`를 게시해 직접 조회 경로를 되살린다. 지금은 매 갱신마다 5~9초를 실패에 쓰고 있다.

### 1.3 2.5초 예산 초과의 원인은 원장이 아니라 `rec_live.db`

`github_audit_summary.build()`의 절별 소요를 직접 쟀다(2회, 16:2x):

| 절 | 1회차 | 2회차 |
|---|---:|---:|
| usage_accounting | 18ms | 10ms |
| **recommendation_judgement** | **2,903ms** | **2,436ms** |
| collection | 1,100ms | 810ms |
| performance_0400 | 607ms | 546ms |
| report_delivery | 492ms | 680ms |
| daily_dev | 25ms | 14ms |
| kr_scan_recovery | 8ms | 14ms |
| precomputed | 41ms | 49ms |

`_rec_db_facts()`만 따로 재면 **3,790 / 2,896 / 282ms** — 추천 액션 회차(약 16초)와 겹칠 때 6개 질의 × `busy_timeout=800ms`가 그대로 쌓인다. 절 순서상 이 절이 앞에 있어 예산을 다 먹고, 뒤의 가벼운 세 절이 `unconfirmed`가 됐다. 100회 중 20회(20%)가 2,500ms 초과, 중앙 1,748ms, p90 2,744ms, 최대 3,410ms.

수정(시험 완료):
- `_rec_db_facts(deadline_s=1.2)` — 질의마다 남은 시간을 확인하고 초과 시 `TimeoutError` → 기존 폴백(요약 JSON·UNKNOWN)
- `busy_timeout` 800→200ms
- `build()` 절 순서를 가벼운 정적 절 먼저로 변경(무거운 절이 미확인이 되도록)
- 시험: 잠금을 건 사본에서 358ms에 폴백, 정상 상태 `build()` 2,334ms에 8절 전부 `ok`

### 1.4 `data_age0=live` 오표기

`research/monitor_research_20261120.py`:
- 기존: `shadow_metrics_source = "live" if led["data_age_sec"] in (0, 0.0) else "snapshot"`
- 사본의 `data_age_sec`는 `time.time() - snap["at"]`이라 **항상 0.0으로 반올림** → 사본 96회 중 93회가 `live`로 게시(나머지 3회만 0.1초로 `snapshot`).
- 수정: `_metrics_source(led)`가 `mode=ro`일 때만 `live`, `snapshot_copy`/`snapshot_cache`는 `snapshot`, 그 외 `unknown`.
- 사본 나이도 `ledger_mtime_age_sec + 경과`로 바꿔 "0=살아있는 원장 직접"이라는 정의와 일치시켰다.
- 시험: 강제로 직접 조회를 실패시킨 경로에서 `mode=snapshot_copy`, `data_age_sec=114.3`(원장 mtime 109.1 + 경과), 라벨 `snapshot` 확인. 라벨 단위시험 `ro→live`, `snapshot_copy→snapshot`, `snapshot_cache→snapshot`, `failed→unknown` 통과.

---

## 2. 04시 보고서 메타·발송 증거

### 2.1 `same_date=false` 파싱 원인

`research/github_audit_summary.py` `_section_performance()`:

- 기존 `file_date = dpath.stem.replace("daily_review_", "")`
- 실제 파일은 `daily_auto_preview_20261205.json` → 치환 대상이 없어 `file_date="daily_auto_preview_20261205"`, `cutoff_date="20261205"` → **항상 false**
- 수정: `daily_review_`·`daily_auto_preview_` 두 접두을 처리 → `file_date="20261205"`, `same_date=true` (시험 확인)
- 이 값 하나 때문에 `source_alignment`의 정합 검사가 매 회차 실패로 남아 있었다. 수치 자체는 이전과 동일하다.

### 2.2 `message_id=3537`과 `① 확인` 문구

실제 마커 `research/.daily/auto_report_sent_20261205.json`:

```json
{"date":"2026-12-05","cutoff_kst":"2026-12-05 04:00","sent_at_kst":"2026-12-05T04:14:30+09:00",
 "message_id":3537,"mode":"direct_send_after_gen_timeout"}
```

- 감사 블록은 `cutoff`·`sent_at` 키를 읽어 둘 다 `null`로 게시했다. 실제 키는 `cutoff_kst`·`sent_at_kst`다(수정).
- `auto_report_delivery.jsonl`에는 `[04시 종합 보고 · 2026-12-05]` 태그 행이 없다 → HTTP 200/ok 증거 없음. `direct_send_after_gen_timeout` 경로가 API 원장을 남기지 않았다.
- 같은 날 04:00 실행 로그(`runs/20261204T190025Z/log.md`)는 "`gen --send` 120s 타임아웃 후 직접 발송 완료(`message_id=3537`, 서버 접수 O)"라고 기록한다.
- 정황: 같은 창 UP 메시지 ID의 마지막이 3536이고 3537이 바로 다음 번호다(`daily_auto_preview_20261205.delivery`).
- 따라서 ①(서버 접수)은 **마커·실행로그로 부분 확인**, API 원장으로는 미확인이다. 기존 문구 "이 회차는 ①만 확인됐고"는 같은 블록의 `server_accepted=false`와 모순이었다.
- 수정: 문구를 "①은 부분 확인 — 중복 가드 마커에 message_id=3537 기록은 있으나 API 원장 행은 없음"으로 계산해서 쓰게 했다. `acceptance_split.periodic_report.accepted`는 근거 규칙(API ok + 날짜 일치)대로 **0을 유지**한다.
- **재발송은 하지 않았다.** (지시대로 기록 정정만)

권고: 직접 발송 경로도 `auto_report_delivery.jsonl`에 `{api, ok, http_status, message_id, text_sha256, tag}`를 남기게 해 다음부터 ①을 원장으로 판정한다.

---

## 3. 스윙 감사 v3 재확인

대상: `research/reports/swing_causal_audit_20261205.json`/`.md` (= Drive v3 `a8e9d3b9…`/`eb702ab1…`, 15:33 재다운로드 일치본) 및 생성 코드 `research/causal_audit_20261205/swing_causal_audit.py`.

### 3.1 `47/55` 전역 자본 분모

- `table47`: 청산 47건. `sets.SNAP47 c1`: 관측 46 + 미체결 1 = 47.
- `global_slot`: `live n=57`, `c1 n=55`, `c2 n=57` — `A`의 해당 arm이 계산된 **전 신호**를 분모로 쓴다. 47 집합 밖의 후속 청산·미청산 8~10건이 `n_skipped`에 포함된다(49/50 vs 40).
- 47 청산 집합만으로 5슬롯 포트폴리오를 다시 계산(동일 `portfolio()` 규칙, `exit_bar_end` 재구성):

| arm | 47집합 재계산 | 게시 global_slot |
|---|---|---|
| live | 7건 체결 / 40 탈락 / **+5.9081%** / MDD 1.7085% | 7 / 50 / +5.90808% |
| c1 | 6건 체결 / 40 탈락 / **+2.4808%** / MDD 1.7955% | 6 / 49 / +2.480794% |

**체결 건수·수익률·MDD가 완전히 같다.** 55/57에 더해진 신호는 전부 슬롯을 못 받아 탈락 수만 늘렸다. 따라서 "전역 자본 분모 혼용"은 **표기·분모 설명의 문제이지 성과 수치의 오류가 아니다**. 보고서의 "47건 전체 15%"는 7/47=14.9%로 47집합 기준과 일치한다.

권고(미적용): `global_slot`에 `n_universe`(55/57)와 `n_closed_universe`(47)를 함께 싣고, 표 행 이름을 "전 신호 5슬롯(55건, 청산 47)"으로 바꾼다.

### 3.2 `C1 no-fill gap>5%`와 `-5.27%`

- 필터 코드: `abs(entry / sig_close - 1) > 0.05` → `why="gap_gt_5pct"`. **절댓값**이라 추격(+)과 할인(−)을 모두 잡는다.
- 사례 `203650.KQ` 드림시큐리티: 신호 12-01 14:00 종가 **3,035**, c1 진입 12-02 10:00 시가 **2,875** → `2875/3035-1 = -5.27%`. `|gap|>5%`에 해당해 미체결로 빠진 것이 맞다.
- 라벨 `gap_gt_5pct`가 부호를 반대로 읽히게 만든 것이 문제다. 코드 라벨을 `abs_gap_gt_5pct`로 고쳤다(향후 재생성본부터 적용).
- **게시된 v3 JSON의 `voids.KR.c1.*.why`와 md 75행 "gap>5%"는 그대로 남아 있다.** 수치·판정은 변하지 않는다. v4 재발간은 하지 않았다(요청 범위 밖).
- 참고: 같은 47집합 c1 합 1.997891 / 46건 = **+4.3432%**, 분모 47 민감도 4.2508%로 보고서 값과 일치.

---

## 4. GEN3 장부차 `211건 / -76.422pp`

모니터 `forward_tracks[UPBIT_GEN3]`:

| 시각 | closed | sum_pnl_pct |
|---|---:|---:|
| 09:43:13 | 4,512 | −3,259.136 |
| 15:49:03 | 4,723 | −3,335.558 |
| 차이 | **+211** | **−76.422** |

원장(`forward_trades_gen3.json` 600 + `forward_trades_closed_archive.jsonl`, ID 중복 제거 4,897행)으로 대조:

- `settled_at`이 09:43:13~15:49:03에 있는 **고유 ID 211건**, 합 **−76.434pp**, 승 105/211, 전부 `exit_reason=120분 만기`, ID 범위 **4684~4895**.
- 보고된 −76.422와 0.012pp 차이는 15:49 스냅샷(15:48:54 실행)과 이후 몇 초의 정산 경계 차이다.
- 소급 재채점 여부: 각 시각(`settled_at ≤ t`)으로 현재 원장 합을 다시 내면 보고값과 **+26.79pp 상수 차이**만 난다. 이는 `settled_at`이 없는 마이그레이션 복구 95건(합 −26.79pp) 때문이고, 시각이 달라도 차이가 일정하다 → **기존 청산의 손익이 나중에 바뀐 흔적 없음**.
- 현재(16:25) `stats`: signals 4,915 · entries 4,742 · closed 4,725 · sum −3,333.8256 (15:49 이후 2건 추가 정산과 일치).
- 결론: 211건은 중복·백필이 아닌 **실제 신규 청산**이다. 장부차는 수집·정산 지연이 만든 정상 증가폭이다.

---

## 5. 코드 수정 내역 (전부 시험 완료)

| 파일 | 위치 | 수정 |
|---|---|---|
| `research/monitor_research_20261120.py` | 1,236–1,239 | 사본 `data_age_sec`를 원장 mtime 기준으로 |
| 〃 | 1,269 (`_metrics_source`) | `live`는 `mode=ro`만, 사본은 `snapshot` |
| 〃 | 1,562 | `shadow_metrics_source = _metrics_source(led)` |
| 〃 | 2,254 | 주석 정의 갱신 |
| `research/github_audit_summary.py` | 250 (`_rec_db_facts`) | 전체 마감 1.2s, `busy_timeout` 200ms |
| 〃 | 744 | `daily_auto_preview_` 접두 처리 |
| 〃 | 1,123 | 마커 `cutoff_kst`/`sent_at_kst`·`mode` |
| 〃 | 1,184 | 발송 증거 문구를 실제 증거에 맞춰 계산 |
| 〃 | 1,373 | 감사 절 순서(가벼운 절 먼저) |
| `research/causal_audit_20261205/swing_causal_audit.py` | 392 | `gap_gt_5pct` → `abs_gap_gt_5pct` |

시험: `py_compile` 3파일 통과, `_metrics_source` 4케이스, 강제 폴백 1회(사본 나이 114.3초), `build()` 8절 전부 ok, 잠금 시 358ms 폴백, `same_date=true`, 마커 필드 4개 정상, `date_check` 규칙 유지.

## 6. 남은 것 / 권고

1. **모니터 액션 TMPDIR·원장 복제본**: 상시 error 14를 없애려면 `📊-업비트-전진검증-채점/check.sh`에 `TMPDIR=$FT_STATE/tmp`를 넣거나 `knowledge.db.replica.db` 게시 경로를 만든다. 지금은 갱신마다 5~9초를 실패에 쓴다.
2. **04시 직접 발송 로깅**: `direct_send_after_gen_timeout`도 API 원장 행을 남기게 한다.
3. **스윙 v4(선택)**: `abs_gap` 라벨과 `global_slot` 분모 설명을 반영해 재발간. 수치는 불변.
4. **`daily_dev` 신선도**: 15:43 감사 블록의 `daily_dev.source_ts`가 **2026-11-27T08:57**로 8일 전이다. 별도 확인 필요(감사 항목 외 발견).
5. **모니터 게시 공백**: 오늘 15:49 다음 커밋이 16:04로 15:54·15:59 두 회차가 없다(5분 퍼블리셔 공백). 감사 항목 외 관측.
6. **정리**: `scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db?mode=ro`(0바이트, 11-26)는 `?mode=ro`가 파일명으로 붙은 흔적이다. 해는 없지만 오래된 경로 결함의 잔재다.

## 7. 산출물

- 이 보고서: `research/reports/deep_audit_followup_20261205.md`
- 근거 데이터: `tmp/deep_audit/mon/*.json`(오늘 게시 100회), `tmp/deep_audit/commits_today.tsv`, `research/causal_audit_20261205/out/summary.json`
- 무변경 확인: 원본 DB `mode=ro`, 텔레그램·실거래·추천·승격·예약 변경 0
