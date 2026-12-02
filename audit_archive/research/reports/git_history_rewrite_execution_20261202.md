# Git 과거 이력 PII 정리 — 실행·검증 완료 (옵션 A, 2026-12-02 15:22 KST)

사용자 승인(옵션 A: `git filter-repo` 이력 재작성 + `origin/main` force-push)에 따라 계획서
`git_history_pii_cleanup_plan_20261202.md` §4·§7 절차를 실행했다. 검증 JSON:
`research/evaluation_summaries/git_history_rewrite_execution_20261202.json`.

## 1. 백업(실행 전)

| 항목 | 값 |
|---|---|
| 기존 번들(12-01 22:05 HEAD) 무결성 | `git bundle verify` → "The bundle records a complete history" PASS · 43,108,245B · sha256 `1157ebe3…80522` |
| **실행 시점 재백업** | `research/.git_history_plan/exec_20261202/pre_rewrite_24cb14d9.bundle` · 59,081,075B · sha256 `983f2407b9a5c0739b1f31ed5a9a0dfd834ddcb1caefb9f4c2c82a6c8617df77` |
| 재백업 범위 | 실행 직전 `origin/main` = `24cb14d9` · 6,661커밋 (기존 번들의 1fe610a0 이후 커밋 포함) |
| 번들 복원 실측 | 번들 → 클론: HEAD `24cb14d9` · 6,661커밋 · 트리 `01f13547…` = 원본과 동일 PASS |

기존 12-01 번들은 최신 커밋을 포함하지 않으므로, **force-push 직전 상태를 담은 새 번들**을 추가로
만들어 두었다(계획서 §4-3).

## 2. 이력 재작성(치환 규칙은 드라이런과 동일)

- 도구: `git filter-repo --force --replace-text replacements.txt`
  — 텔레그램 대화방 id → `<CHAT_ID_REDACTED>`, 봇 id → `<BOT_ID_REDACTED>`, 봇 사용자명 → `<BOT_NAME_REDACTED>`
  (실제 문자열은 `research/.git_history_plan/replacements.txt`)
- 소요: 새 이력 21.91초 · repack 포함 28.85초 · 커밋 6,661 → 6,661(보존)
- **HEAD 트리 해시 동일**: 전 `01f13547b4e457dc460748824b9be075b0394871` = 후 `01f13547…` (현재 게시 파일은 이미 치환본이라 게시 내용 무변화)
- blob 인벤토리 대조(전 11,871 → 후 11,869):
  - 제거된 blob **정확히 4개** = 노출 판정 4개(`112ffe78`·`675e41e0`·`93fe18a6`·`af7f5736`)
  - 추가된 blob **정확히 2개** = `0302187b`(md)·`8f6feee5`(json) — 두 파일의 구·신 버전이 각각 동일 내용으로 수렴
  - 나머지 **11,867개 blob은 해시까지 전부 동일**(다른 파일 무변화 증거)
- 재작성 후 전 이력 스캔(11,869 blob): **PII 0건**

## 3. 원격 반영

```
+ 24cb14d9...8c5b039a main -> main (forced update)
```
- `git push --force-with-lease=main:24cb14d9…` 성공(직전 `ls-remote`로 원격이 필터 기준 커밋과
  같은 것을 확인한 뒤 push — 그 사이 커밋 유실 0)
- 새 `origin/main` = `8c5b039a` · 6,661커밋 · 트리 `01f13547…`
- 원격 ref는 `refs/heads/main` 하나뿐(임시 `audit-sync-pending` 없음)

## 4. 로컬 클론 재동기화(5개)

| 클론 | 조치 | 결과 |
|---|---|---|
| `audit_sync/md_clone` | 작업트리 260개 변경분 patch 백업 후 fetch+reset --hard | `84f2e3d4` · clean |
| `dashboard-repo` (5분 게시) | fetch+reset --hard | `84f2e3d4` · clean |
| `tmp/md_repo`, `.tmp_md_latest`, `.p88_tb_repo` | 로컬 fetch(네트워크 fetch 실패 대체)+reset --hard | `84f2e3d4` · clean |

초기에는 `audit_sync/md_clone`의 네트워크 fetch가 `invalid index-pack output`(NFS write 오류)으로
실패해 재시도했고, 같은 증상이 `tmp/md_repo`에서도 나 재작성 클론에서 로컬 fetch로 우회했다.
**원격 상태는 5개 클론 모두 최신 `84f2e3d4`와 트리 동일**임을 확인했다.

## 5. 무중단 검증(실제 게시·동기화)

| 경로 | 증거 | 판정 |
|---|---|---|
| 5분 대시보드 게시(Contents API) | 재작성 직후 `787c4fb7 monitor: latest 15:24` · `660da39e monitor: latest 15:29` push 성공 | PASS |
| 10분 Auto snapshot | `8c90fe01 Auto snapshot 15:29` (재작성 후) | PASS |
| 공개 대시보드 | `https://mju1417-max.github.io/market-dashboard/data/status.json` HTTP 200 · `generated_at 2026-12-02T15:29:14+09:00` | PASS |
| 감사 아카이브 동기화 | `sync_audit_archive.py --resumable` run `20261202T153105-32c6bf` → rc=0 · commit `2fb314c0` · **원격 대조 PASS** | PASS |
| 사전 준비 | 재작성 직전 수동 sync run `20261202T151134-92a5d5` rc=0(리허설 정리 기록 게시) | PASS |

## 6. 최종 원격 이력 재스캔

- 원격에서 **새로 클론**(HEAD `84f2e3d4`)해 전 오브젝트 스캔: blob 12,024개 · **PII 0건**
- 이후 게시 3회(실행 기록·계획서 상태 갱신 포함) 뒤 **다시 새로 클론**(HEAD `481664e8` · 6,677커밋)해
  재스캔: blob 12,314개 · **PII 0건** (`exec_20261202/final_remote_scan_20261202.json`)
- 기존 노출 blob 4개(`112ffe78`·`675e41e0`·`93fe18a6`·`af7f5736`)는 원격 클론에 **존재하지 않음**
- `origin/main` 트리 파일 전체 리터럴 0건

### 로컬 클론 잔여 객체 정리

로컬 클론 5개는 재작성 전 이력을 이미 fetch해 두어 **unreachable 객체로 PII blob 4개를 여전히 보관**하고
있었다(reflog가 gc 보존을 유도). `git reflog expire --expire=now --all && git gc --prune=now`를 5개
클론(`audit_sync/md_clone`·`dashboard-repo`·`tmp/md_repo`·`.tmp_md_latest`·`.p88_tb_repo`)에 실행해
전부 제거(4개 blob `cat-file` 불가, md_clone 전 오브젝트 스캔 0건).

## 7. 남는 사항·주의

- **GitHub 측 캐시**: force-push 직후에도 과거 커밋 직링크·이벤트 페이지가 GitHub 캐시/CDN에
  일정 시간 남을 수 있다. 즉시 완전 소멸을 보장해야 하면 옵션 B(저장소 재생성)가 유일한 방법이다.
  현재 이력 자체는 재작성되어 접근 불가.
- 이 작업 전에 저장소를 **클론한 제3자**가 있었다면 그 사본은 소멸하지 않는다.
- 복구: `pre_rewrite_24cb14d9.bundle`(또는 12-01 번들) → 클론 → `git push --force origin main`.
- 관련 번들·증거는 `research/.git_history_plan/`에 보존(README 참조).
