---
title: 🔍 21:42 자료 검토 및 후속 연결
kind: scheduled-action
schedule:
- repeat: once
  date: '2026-12-03'
  at: '21:42'
flexible: false
paused: true
---

정욱님 요청(#30535, 2026-12-03 21:32 KST): 10분 후인 21:42 KST에 `GPT_OUTBOX` 시트와 Drive 최신 자료를 조회·검토하고, 현재 진행 중이거나 완료된 작업과 충돌 없이 이어 붙여 착수 가능한 개선 작업을 바로 시작한다.

## 실행 절차

1. `skills/gog/SKILL.md`, `skills/gog/references/sheets.md`, `skills/gog/references/drive.md`를 먼저 읽는다.
2. `gog --readonly sheets get 14UxDLomFVz6tBq_NNXXHJnJCJ6sINmoX7rcfibiRrbI 'GPT_OUTBOX!A25:H50'` 및 Drive(`ROOT` `1ZHTMF7NHA4FBiGyuQntvBNQX0oYpxr4D`, `CODEX` `1l_xFfuRiGk_iJZVfuzeYawbuOoAEGyA5`)를 조회해 21:25 KST 이후 새로 올라온 지시·자료가 있는지 확인한다.
3. 현재 실행 중인 백그라운드 서브에이전트 슬롯(`handoffs/`)을 확인한다:
   - 실행 중인 작업과 파일·주제가 겹치면 `subagent_steer`로 합쳐 이어 붙인다.
   - 겹치지 않고 여유 슬롯이 있으면 `subagent_spawn`으로 즉시 격리 검증/개선을 시작한다.
   - 슬롯이 4개 모두 차 있으면 먼저 끝나는 트랙이 완료될 때 이어갈 수 있게 정리해 둔다.
4. 새로 확인된 자료와 착수/연결 결과를 정욱님께 짧고 명확한 카드로 보고한다. 새 자료가 없으면 그 사실만 짧게 알린다.

## 경계

- 운영 DB·운영 코드·안전잠금(`live_enabled=false`·실전 승격 금지) 임의 변경 금지. 격리 검증 우선.
