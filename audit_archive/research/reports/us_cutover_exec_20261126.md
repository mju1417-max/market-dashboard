---
title: "🇺🇸 US DB 3차 수동 절체 실행·검증 결과 (2026-11-26 10:29~10:52 KST)"
kind: research-report
---

# US DB 1회 수동 절체 실행 결과

정욱님 승인(`#18248`, 2026-11-26 10:29 KST)에 따라 87차 트랙A가 준비한 엔진
`research/.p87_track_a/p87_cutover.py`로 운영 US DB(`scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db`)
3차 수동 절체를 **실행 완료**했다. 8단계 전부 성공, 실패·중단 없음.

## 1. 전후 실측

| 항목 | 절체 전 (10:29) | 절체 후 (10:41) | 차이 |
|---|---|---|---|
| 파일 크기 | 392,826,880 B / 374.629 MiB | **306,196,480 B / 292.012 MiB** | −86,630,400 B (−82.62 MiB) |
| 상한 512MiB 대비 | 73.17% | **57.03%** | −16.14pp |
| 여유 | 137.37 MiB | **219.99 MiB** | +82.62 MiB |
| `candles_1m` 행수 | 2,728,890 | **1,996,960** | −731,930 (아카이브로 이동) |
| 종목 수 | 2,342 | 2,342 | 0 |
| `bar_receipts` | 2,290,141 | 2,001,693 | −288,448 (아카이브로 이동) |
| `quick_check` | ok | ok | — |
| 페이지 | — | 74,755 (page_size 4,096, freelist 0) | — |
| 보조저널 | 없음 | 없음 (`journal_mode=delete`) | — |

라이브에 남은 ET 세션: **11-23(711,662) · 11-24(642,270) · 11-25(642,620)** + 종목별 최신 봉(11-16~11-20에 408행).
최대 봉 `2026-11-26 09:59 KST`(11-25 애프터장 마지막 봉) 그대로.

## 2. 아카이브 부품 / 보존 파일

| 파일 | 크기 | 내용 |
|---|---|---|
| `state/archive/us_1m_hist_pre20261123_20261126T103958.db` (신규 부품) | 86,720,512 B = **82.703 MiB** (상한의 16.2%) | 731,930행 · 수신 288,448 · ET 11-17~11-21 · `quick_check ok` |
| `state/archive/us_1m_precutover_20261126T103958.db` (교체된 옛 라이브) | 392,826,880 B = 374.629 MiB | 삭제하지 않고 보존 |
| `state/archive/us_1m_precutover_20261126T103000.db` (절체 전 일관 백업) | 392,826,880 B = 374.629 MiB | 내용 sha `b5780e4a…`, 파일 sha `7d43e28d…` |

`state/archive/` 현재 **11개 .db / 3,248.7 MiB**(삭제 0건). 디스크 8.0 EiB 중 1% 사용.

## 3. 검증 (전항목 PASS)

| 항목 | 결과 |
|---|---|
| 키 합계 | 1,996,960 + 731,930 = 2,728,890 = 백업 전량 ✅ |
| 겹침 / 누락 / 초과 | **0 / 0 / 0** ✅ |
| 내용 지문 | 라이브∪부품 `b5780e4a…` = 백업 `b5780e4a…` (2,728,890행 전량) ✅ |
| 종목별 커서 | 불일치 **0 / 2,342** ✅ |
| `bar_receipts` | 2,001,693 + 288,448 = 2,290,141, 겹침 0, 지문 일치 ✅ |
| 최초 수신시각(`first_received_ts`) | 불일치 **0 / 1,953종목** ✅ |
| 스키마·테이블 | 동일, `fetch_log` 2,378=2,378, `partial_minutes` 262=262 ✅ |
| `quick_check` | 라이브·부품 모두 ok ✅ |
| 쓰기 시험 | 중복 키 무시 · 첫 값 보존 · 정리 후 원복 · ok ✅ |
| 통합 조회(손실 검출) | pre 7,481,377행 `c64fee18…` → post **7,481,377행 `c64fee18…`** (종목 2,377 · 240봉+ 2,293 · 수신 2,294,564 동일) ✅ |
| 운영 리더 재확인 | `research/us_history.connect_us()` → `candles_1m_all` 7,481,377 / `bar_receipts_all` 2,294,564 ✅ |
| 롤백 가능성 | 백업 복원본의 파일·내용·영수증 지문 전부 백업과 일치 ✅ |

교체: `os.replace` **0.0164초**, 교체 직전 유입 병합 0행(장외), 교체 후 재조정 0행, 매니페스트에 신규 부품 등록.

## 4. 교체 후 수집기 확인

- `scheduled-action check scheduled-actions/🇺🇸-미국주식-패턴-분석` → **quiet(exit 1)**, stderr 없음.
- **실제 운영 회차는 11-27 18:00 KST**(11-26 ET 추수감사절 휴장)이라 이번에 못 기다렸다. 대신 교체된 라이브의
  **사본**(`research/.p87_track_a/postchk/state`)에 실제 `check.sh`를 `US_FORCE_RUN=1 US_TEST_MODE=1`로 1회 실행:
  - **quiet(exit 1) · 38.06초 · 218종목 · fetch_errors 0 · throttled 0**
  - **+403봉(전부 ET 11-25, 보관 창 안) · 수신 +517 · 중복 키 0 · `quick_check ok` · 종목 2,342 유지**
  - 운영 DB는 무변경(sha `70ecf5f4…` = 리포트 post 값).
- 절체 후 **첫 정기 5분 회차**(10:53:22 실행)도 정상: heartbeat `quiet 2s`, `check_fail_count 0`,
  `db_read_health` mode `ro`·`last_error null`·재시도 0. (`replica_reject: manifest_missing`은 WAL 복제본 미설정 상태의 기존 값으로 원본 ro 폴백 — 교체와 무관)

## 5. 남은 것

1. **11-27 재개 시 재유입 가능**: 커서가 11-23 이전인 종목 **408개**(11-16:45·11-17:101·11-18:100·11-19:49·11-20:113).
   `GAP_WINDOW_SEC=4h`·`WIDE_BACKFILL_MAX_SEC=6d` 조건에서 이 종목들이 밀린 만큼 6일 창을 요청해 보관 창 밖 봉이 다시 라이브로 들어올 수 있다(87차 §1.8).
   여유 220 MiB라 즉시 상한 위험은 없으나 다음 절체 주기를 앞당긴다. 구조적 해법(보관 창 밖 → 아카이브 라우팅)은
   수집기 코드 수정이 필요해 **미적용**(승인 항목).
2. **엔진 결함 1건 발견·보정**: `phase_reconcile`가 `union_rows_total`만 합계로 쓰고 `union_content_sha256`·`union_symbols`·
   `union_symbols_240plus`·`union_receipts`를 11-25 값으로 남겨 두었다. 실측값으로 매니페스트를 갱신했다
   (7,481,377 / `c64fee18…` / 2,377 / 2,293 / 2,294,564, `latest_backup`·`live_plus_history_sum`·`union_meta_note` 추가).
   **다음 절체 전에 엔진 자체를 고쳐야 같은 문제가 재발하지 않는다.**
3. 부수 흔적: 사본 테스트 실행이 `state/check_heartbeat.log`에 `10:46:23 tg-sent 38s` 한 줄을 남겼다(운영 DB 무관).

## 6. 산출물

| 파일 | 내용 |
|---|---|
| `research/evaluation_summaries/us_cutover_20261126.json` | 엔진 리포트 + `postcheck`(롤백 시험·수집기 시험·매니페스트 보정·아카이브 목록) |
| `research/.p87_track_a/prod_run.log` | 8단계 실행 로그 |
| `research/.p87_track_a/work_prod/state.json` | 단계별 상태·지문 |
| `research/.p87_track_a/postchk/state/` | 교체 후 수집기 시험 사본(운영 무관) |
