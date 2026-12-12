---
title: "🗄️ 업비트 호가 압축 보존"
kind: scheduled-action
schedule:
  - repeat: daily
    at: "04:10"
flexible: true
---

업비트 호가 원본(`scheduled-actions/⚡-업비트-호가-고빈도-수집/state/upbit_ob_hf.db`)을
판단 시점 연구에 쓰기 좋은 **5분 압축 특징**으로 장기 저장소(`research/state/upbit_ob_compact.db`)에
옮겨 두는 작업이다. 2026-12-12 부터 원본은 **삭제되지 않고 무손실 분할로 영구 보존**되므로
(라이브 최근 6일 + `state/archive/upbit_ob_hf_hist_pre*.db` 파트), 이 압축은 '삭제 전 구조작업'이
아니라 **장기 특징 테이블**이다. 밀려도 원본은 사라지지 않는다 — 대신 5분 상세 조회가 느려진다.
`due`·`build` 는 라이브에 없는 날짜를 **아카이브 파트에서 자동으로 찾아** 읽는다(2026-12-12 수리).

## 이 실행이 열렸을 때 할 일

1. 압축 대상 확인(라이브+아카이브 파트 자동 탐색):
   `python3 research/p4_ob_compaction.py due`
   → `due` 목록(원본에는 있으나 아직 압축 안 된 KST 날짜, 최대 3일)을 본다. `partial: true` 는 그 날 호가가 일찍 끊긴 경우다 — **2일 이상 지난 부분일은 반드시 압축**한다(미루면 5분 특징이 늦게 만들어진다(원본은 보존)). `skipped_partial` 은 아직 2일이 안 된 부분일이다.
2. 있으면 압축 실행(날짜마다 30~90초):
   `python3 research/p4_ob_compaction.py build --days <날짜1,날짜2>`
   → 출력의 `buckets`·`events`·`src_rows`·`db_bytes` 를 기록한다.
3. 용량 확인: `python3 research/p4_ob_compaction.py capacity`
   → `compact.bytes_per_day`·`annual_bytes`·`retention_policy.fits_limit` 를 본다.
4. 보존 정책 집행(5분 상세 180일 초과분 삭제, 일 요약은 영구):
   `python3 -c "import sys;sys.path.insert(0,'research');import p4_ob_compaction as P;print(P.prune_detail(180))"`

## 무엇을 알릴 때

- **압축 실행이 실패**했거나 `due` 가 2일 이상 연속 밀렸으면 사용자에게 한 줄로 알린다
  (원본은 남아 있으므로 손실은 아니고, 5분 상세 특징이 늦게 만들어진다는 뜻).
- `fits_limit` 이 false 가 되거나 파일이 400MiB 를 넘으면 알린다.
- 그 외 정상 회차는 `[silent]` 로 끝낸다(매일 알림을 보내지 않는다).

## 배경·경계

- 원본: `upbit_ob_hf.db`(306마켓 × 8초 6스냅숏/5분, 약 25~32MB/일). **원자료 100% 보존** — 390MiB 에서
  `🗄️-3시장-db-자동분할` 이 파트로 나눈다(라이브 최근 6일).
- 압축: 5분 버킷 × 활동 시장(5분 거래대금 ≥ 1,000만원). 2026-12-02 실측 8,878버킷/일·1.23MB/일
  (원본 대비 16.3배 감소), 일 요약·급등 전후 창 포함. 180일 상세 + 일 요약 영구로 512MiB 한도 안에 든다.
- 원본 삭제 후 복원 시험(2026-12-02): 11-30 원본 322,188행 전량 삭제 후에도 압축 특징 300/300 재조회,
  일 요약 재계산 50/50 일치.
- 실거래·주문·수집 액션·전략 임계값은 건드리지 않는다. 이 작업은 읽기(원본)와 압축 DB 쓰기만 한다.

## 기록

- 압축 DB: `research/state/upbit_ob_compact.db` (테이블 `ob_compact_runs` 에 회차별 이력)
- 코드: `research/p4_ob_compaction.py` · 회귀시험 `research/tests/test_p4_ob_compaction_20261202.py`
- 보고서: `research/reports/upbit_p2_p3_p4_research_20261202.md`
