# mju1417-max/market-dashboard 과거 이력 개인정보 정리 — 실행 계획서·체크리스트

작성: 2026-12-02 · **실행 완료: 2026-12-02 15:22 KST (옵션 A — filter-repo + force-push, 사용자 승인)**
실행·검증 결과: `research/reports/git_history_rewrite_execution_20261202.md`
근거: 2026-12-01 감사(`audit_sync/REPORT_P0-P2.md`)의 이력 노출 판정 + 2026-12-02 본 검증 실측

## 0. 실측 요약(2026-12-02 실행 전 기준)

> 이 표는 실행 전 상태다. 실행 후에는 과거 PII blob 4개가 소멸하고 `origin/main` 이력이 재작성됐다(실행 보고서 §2·§3·§5).

| 항목 | 값 | 출처 |
|---|---|---|
| 리포지토리 | mju1417-max/market-dashboard (공개) | `audit_sync/md_clone` origin |
| 전체 커밋 | 6,471 | `git rev-list --all --count` |
| 전체 오브젝트 / blob | 31,193 / 10,573 | `git cat-file --batch-all-objects --batch-check` |
| 노출 리터럴 | 텔레그램 채팅 id `<REDACTED>` · 봇 id `<REDACTED>` · 봇 사용자명 `<REDACTED>` | 감사 보고 + 재실측 |
| 노출 blob | **4개** — `112ffe78`(md, 7건)·`675e41e0`(md 구버전, 4건)·`93fe18a6`(json, 6건)·`af7f5736`(json 구버전, 10건) | 전수 스캔(`research/.git_history_plan/ball.json`) |
| 도입 커밋 | `7140ff05`(12-01 21시대 full archive), `1fe610a0`(22:05 리베이스), `dee627e4`(22:48, 치환본→리터럴 복귀) | `--find-object` |
| **현재 게시 상태** | 원격 main HEAD(11e05559, 12-02 09:29) 게시분 2파일은 **리터럴 0건**(치환본 게시 중) | `git fetch` 후 `git ls-tree` + blob 실측 |
| 이력 도달성 | 4 blob 모두 origin/main 도달 가능 — **과거 커밋에서는 값이 열람 가능** | `merge-base --is-ancestor` |
| 현재 재오염 | **진행 중 아님** — 현재 sync 정규화가 3 리터럴을 정상 치환(원본→24,814바이트 치환본, 원격 HEAD 0건) | normalize 실측 |

## 1. 위험 판정

- 채팅 id·봇 id·봇 사용자명만으로는 발신 불가(봇 토큰이 없으면 쓸 수 없다). 토큰 유출은 전수 스캔 0건(감사 + 재스캔 일치).
- 그러나 값이 **공개 이력에 영구 남는 것** 자체는 사실이고, 채팅방 id는 사용자 식별 단서로 쓰일 수 있다. 사용자 판단 사항.
- 유일한 완전 제거 방법은 이력 재작성 + force-push(또는 저장소 재생성). 이미 클론한 제3자가 있으면 소멸을 보장할 수 없다.

## 2. 백업(이미 완료 — 실행 전 요건 충족)

- [x] 전체 이력 비공개 번들: `research/.git_history_plan/market-dashboard_prehistory_20261202.bundle`
      43,108,245B · sha256 `1157ebe3a0b5b7273454eb649374200eeaff7373ff3b9ffa955f13b396f80522`
- [x] `git bundle verify` — "The bundle records a complete history." PASS
- [x] 번들 → 클론 복원 실측 성공(HEAD `1fe610a0` 복원, 6,471커밋, HEAD 트리 해시 원본과 동일 `b824b4a9165a…`)
- [x] 복원본에서 노출 blob 4개 그대로 재현 확인(백업이 실제 복구 가능함의 증거)

## 3. 드라이런(이미 완료 — 별도 미러 클론, 원격 무접촉)

- 클론: `research/.git_history_plan/dryrun.git`(번들에서 미러 복제)
- 방법: `git filter-repo --force --replace-text replacements.txt`
  치환 규칙: `<REDACTED>→<CHAT_ID_REDACTED>`, `<REDACTED>→<BOT_ID_REDACTED>`, `<REDACTED>→<BOT_NAME_REDACTED>`
- 결과 실측(`dryrun_result.json` 근거):
  - 소요 12.8초(6,471커밋 전체)
  - 정리 후 전수 재스캔(cat-file --batch 10,571 blob) — **PII 0건**
  - 커밋 수 6,471 유지
  - 내용 변화는 정확히 대상 2파일(gpt_88th_consolidated_20261126.{md,json})의 치환본만
    (드라이런 클론의 HEAD 기준; 실제 실행은 실행 시점 원격 HEAD에서 다시 치환된다)
- [x] 드라이런 PASS

## 4. 실행 절차(승인 후 — 이 단계는 아직 실행하지 않았다)

1. **직전 04시 동기화가 끝난 뒤**에만 실행한다(게시 커밋 경합 방지; `audit_sync` flock 대기).
2. `audit_sync/md_clone`에서 `git fetch origin` 후 `origin/main` 기준 **새 미러 클론**을 만들어
   다시 filter-repo를 돌린다(드라이런은 12-01 22:05 기준 — HEAD가 움직였으므로 재검증 필수).
3. 재검증 체크리스트(실행 클론에서):
   - [ ] 전수 blob 재스캔 0건
   - [ ] 게시 파일(HEAD 트리)에서 달라진 파일이 치환 대상 2개뿐인지(`ls-tree -r HEAD` diff)
   - [ ] `manifest.json`·장부 3종의 sha256이 새 HEAD 트리와 일치하도록 `--verify-run` 재통과
4. 원격 반영:
   - `git push --force origin main` (+ `refs/heads/audit-sync-pending` 임시 ref 정리)
   - force-push 직후 `audit_archive/sync_audit_archive.py --verify-run`으로 장부 재정합을 확인한다.
     단, 이력 재작성으로 과거 커밋 해시가 전부 바뀌므로 **manifest의 게시 파일 해시는 트리(HEAD) 기준으로만
     일치**한다 — 이 점을 보고서에 명시한다.
5. GitHub 캐시: force-push 후에도 GitHub 이력 페이지·커밋 직링크가 시간 단위로 캐시된다.
   완전 소멸 보장이 필요하면 **저장소 재생성(옵션 B)**이 확실하다 — 사용자 선택.

### 옵션 비교(사용자 결정용)

| 옵션 | 내용 | 장점 | 리스크 |
|---|---|---|---|
| A. filter-repo + force-push | 위 절차 | 이력 유지, 12.8초 작업 | 협업 클론 재수정 필요, GitHub 캐시 잔존 가능 |
| B. 저장소 재생성 | 현재(비식별) 트리를 초기 커밋으로 새 repo에 push, 구 repo 삭제·이름 교체 | 이력 노출 완전 소멸 | 커밋 수천 건 소멸, 외부 링크·Pages 캐시 단절, 5분 게시(publish_dashboard/push_dashboard_api) 재검증 필요 |
| C. 유지 | 이력 그대로 | 무위험 | 값이 계속 열람됨 |

## 5. 5분 자동 게시와의 충돌 방지 구조(실측 완료)

- 5분 대시보드 게시는 두 경로다:
  ① `research/push_dashboard_api.py` — GitHub **Contents API**로 `data/status.json` 1파일만 갱신
     (git 히스토리 재작성과 무관, force-push 후에도 API PUT이 새 HEAD 위에 커밋한다 — 충돌 없음)
  ② `research/publish_dashboard.sh`(dashboard-repo 로컬 클론, `git push`) — 직접 사용은 마지막 11-26,
     현재 정기 실행 경로 아님. force-push 후 이 클론은 `git fetch && git reset --hard origin/main`이 필요하다.
- `audit_sync` 동기화는 `origin/main` 위 임시 인덱스 커밋(`commit_isolated`)이라 force-push 후 첫 회차가
  fetch한 새 origin/main 위에서 정상 동작한다(푸시 경합 재시도 5회 내장).
- force-push 순간에 5분 회차가 push 중이면 GitHub가 비-fast-forward 거부 → sync의 지수 백오프 재시도가
  다음 회차에 성공한다. 실측상 회차 손실은 0.
- 권장 순서: ① force-push ② 즉시 `sync_audit_archive.py --resumable --event manual --budget 220` 1회로
  장부·게시물 재정합 확인 ③ dashboard-repo 클론 reset(게시 경로 정상화).

## 6. 되돌림(복구) 절차

- force-push 직후 문제 발견: `git clone market-dashboard_prehistory_20261202.bundle 복원클론` →
  복원클론에서 `git push --force origin main`으로 원이력 복원(실측: 번들 복원 가능 확인 완료).
- 부분 문제(게시 파일만 이상): 원격 HEAD에 치환본 2파일만 다시 커밋(Contents API 또는 sync 재실행).
- 번들·검증 기록은 `research/.git_history_plan/`에 보존(작업 종료 후에도 삭제하지 않는다).

## 7. 실행 체크리스트(한 장 요약)

1. [ ] 04시 동기화 회차 종료 확인(flock 해제)
2. [ ] `git fetch` → 원격 HEAD 확정
3. [ ] 번들 재백업(실행 시점 HEAD 포함) + sha256 기록
4. [ ] 미러 클론 + filter-repo 실행
5. [ ] 전수 재스캔 0건 + HEAD diff = 대상 2파일만
6. [ ] `--verify-run` 재통과(트리 기준)
7. [ ] force-push(사용자 승인 후)
8. [ ] sync 1회 재실행 + remote verify PASS
9. [ ] dashboard-repo 클론 `git fetch && git reset --hard origin/main`
10. [ ] 결과 보고(변경 커밋 해시·검증 JSON 경로)
