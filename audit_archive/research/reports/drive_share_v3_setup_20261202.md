---
title: "공동 Google Drive 공유 체계 구축 v3.0 — 실행 기록 (2026-12-02)"
date: 2026-12-02
kind: ops-record
source_instruction: "GPT #29052 · 공동 연구개발 저장소 통합 및 양방향 자료 공유 지시서 v3.0 (2026-12-02 22:31 KST 수신)"
ledger_row: "PICKLE_OUTBOX!A4:H4 · PICKLE-DRIVE-SYNC-20261202-01"
status: 완료 — 5·10·11·13항. 권한 확대·비밀값·원본 삭제 0. 실거래·발송 잠금 유지
---

# 공동 Drive 공유 체계 구축 — 실행 기록

## 1. 접근·권한 (실측)

| 항목 | 값 |
|---|---|
| 공동 폴더 | `1ZHTMF7NHA4FBiGyuQntvBNQX0oYpxr4D` (Research_Backup, 상위 "ChatGPT" `1iNwZ6X2lfNtI6-kL2i_iupzaQDEcIhFM`) |
| 읽기/쓰기/다운로드 | 성공(업로드·다운로드·해시 대조까지) |
| 권한 | `<EMAIL_REDACTED>` owner 1건. **공유·권한 확대 0건** |
| 기존 내용 | `cloud-backup-probe-20261202.zip`(553B) 1건, 하위 폴더 0 → **재사용 0**, 역할 폴더 9개 신규 |

## 2. 폴더

| 역할 | 폴더 ID |
|---|---|
| GPT | `1f__av99jqiPm74XpM8niNQqGh6Yb3soL` |
| PICKLE | `1q7Vm4bAJ0hyU1kmzLjj5E2MTe-xCFcRn` |
| CODEX | `1l_xFfuRiGk_iJZVfuzeYawbuOoAEGyA5` |
| SHARED | `1TSUAqzpGJ_bvyII1JQtXqkHMTpfYZ0UI` |
| VALIDATION | `1mtJ5J3qEqPoIfhi_zXxMflkPHhysLU1I` |
| DAILY_REPORTS | `1tYN_lAyx3VhN8AKGTbUvUc-b2W-mIOtB` |
| BACKUP | `1kAWQOg9HtOCY54EYj0XX_eQQUB7z5Wyw` |
| MANIFEST | `176OFNjchScCn7MPVLQprExpPWLIm8cqI` |
| GUIDE | `19Fm1cgx3zRPvoK6y33JG8aVj4LKUqNk_` |

## 3. 왕복 검증 (테스트)

`drive_handshake_test_20261202.json` 653B → PICKLE 업로드 `1bFCOIs_46Fn_8FxlNfm5JDVfWrHwwPQG`
→ 다른 경로 재다운로드 → SHA-256 `9787fa52…71db` 로컬=원격 **MATCH**.

## 4. 공유 파일 (13건 · 2,857,213B ≈ 2.72MiB)

| 폴더 | 파일 | Drive ID | 바이트 | 검증 |
|---|---|---|---|---|
| GUIDE | GUIDE.md | `1QbBoMIavX0x5O0a4Igr6cfBdjiIUUtUN` | 5,609 | 다운로드 해시 일치 |
| MANIFEST | master_asset_export_20261202.md | `1KgiWIpSviJhYR1Nw732A2A3g8x8i84_I` | 52,894 | 다운로드 해시 일치 |
| MANIFEST | master_asset_manifest_20261202.json | `1OvZvVTvkBJnB-XPGqIUmzs_XsEOYtAGN` | 187,263 | 다운로드 해시 일치 |
| MANIFEST | drive_sync_manifest_20261202.json | `1T8a_ZpTmz2jZ-F-E0OsFenaBTYQZ3sfm` | 5,781 | 업로드 확인 |
| PICKLE | drive_handshake_test_20261202.json | `1bFCOIs_46Fn_8FxlNfm5JDVfWrHwwPQG` | 653 | 왕복 해시 일치 |
| SHARED | pickle_core_research_bundle_20261202.zip | `1D2SpdSXOFTCgnj9tZ56lemvFXzxVGamU` | 426,051 | 다운로드 해시 일치 + zip 39엔트리 무결 |
| DAILY_REPORTS | daily_auto_preview_20261202.md | `1rmYQm9jyzPHbmO-8YclQDiVxxMWJUW0m` | 157,996 | 해시 일치 |
| DAILY_REPORTS | daily_auto_preview_20261202.json | `1HBL-W4TvcRVmqd3L0rRbQbt8WYjZ9dPI` | 1,776,104 | 해시 일치 |
| BACKUP | forecast_eval_latest.json | `1h1uOwbJMHZgzWlUgcnSwUb6FtH8xmM6y` | 11,183 | 해시 일치 |
| BACKUP | three_market_expected_upside_latest.json | `1NJb8Zjf320hQDYzARk5bVFLYRJqZ9cZT` | 11,500 | 해시 일치 |
| BACKUP | scan_coverage_latest.json | `1VSGg_-m0r3pMn-v1BKt12WsNTNiyRIgr` | 9,746 | 해시 일치 |
| BACKUP | finalists.json | `1qDk8bKZWN8zj5ia2OwuTQTG9RvuyrmQa` | 133,877 | 해시 일치 |
| BACKUP | swing_shadow.json | `1IHhdFu-oFPqhtGN6tHTMa3xFcZ6NMpc7` | 35,924 | 해시 일치 |
| BACKUP | kr_1h_swing_shadow.json | `115CJzXXHzUWNSLq5Gwypi0jg5GEroSgQ` | 48,413 | 해시 일치 |

개별 SHA-256 전문은 협업 원장 `PICKLE_OUTBOX` 행 `PICKLE-DRIVE-SYNC-20261202-01` 본문에 있다.

## 5. 선별 패키지 구성

`pickle_core_research_bundle_20261202.zip` = 37파일 1,242,685B → zip 426,051B
`01_REPORTS` 14 · `02_MANIFEST` 2 · `03_SRC` 15 · `04_TESTS` 6 · `00_INDEX.md` · `SHA256SUMS`.
생성기 `research/drive_bundle_v3.py`(AI 0). 게시본 바이트 일치 9건(매니페스트 SHA 대조, 불일치 0).

## 6. 증분 자동화

- `research/drive_sync_v3.py` — 해시 변경 감지·내용 중복 제거·증분 전송·항목 체크포인트·재다운로드 SHA-256 검증·재시도 2회·비밀 패턴 차단·삭제/덮어쓰기 없음(`_v2`).
- `research/tests/test_drive_sync_v3.py` — 13/13 PASS.
- dry-run: upload 8 · skip 2 · 실패 0. 실제 1회: upload 8 · verified 8 · rc=0 (`20261202T223945-785`, 29.1초). 2회차: upload 0 · skip 10 · rc=0(멱등).
- 04시: `scheduled-actions/🌅-매일-04시-종합-성과-리뷰-보고서/action.md` 6-5절에 1줄 연결. 신규 예약 액션 0.

## 7. 상대 시스템 (구분 보고)

- Codex 쓰기: `CODEX/codex-drive-probe-v1.0.0.json` 96B (22:39:56 KST).
- GPT 쓰기: 루트 `GPT-P01-v1.0.0.zip` 2,504B (22:40:24), `GPT-C01-v1.0.0.zip` 2,838B — GPT_OUTBOX `GPT-PICKLE-P01-20261202-01`(CODE_PROPOSAL) 첨부.
- 두 시스템의 **읽기·검증 완료**는 미확인(원장 회신 대기). 쓰기 가능은 실측.
