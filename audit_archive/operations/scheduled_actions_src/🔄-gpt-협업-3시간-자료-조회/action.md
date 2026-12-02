---
title: 🔄 GPT 협업 3시간 자료 조회
kind: scheduled-action
schedule:
  - repeat: interval
    every: 3h
flexible: true
---

3시간마다 GPT와 Codex가 Google Sheets 협업 원장과 Google Drive 공동 폴더에 새로 올린 자료를 확인한다.

- **확인 대상**
  1. Google Sheets `14UxDLomFVz6tBq_NNXXHJnJCJ6sINmoX7rcfibiRrbI` 의 `GPT_OUTBOX` (`--readonly`)에서 아직 `PICKLE_OUTBOX`로 처리(ACK/RESULT)되지 않은 신규 `message_id`가 있는지 확인한다.
  2. Google Drive 공동 폴더 `1ZHTMF7NHA4FBiGyuQntvBNQX0oYpxr4D` 및 하위 `GPT`(`1f__av99jqiPm74XpM8niNQqGh6Yb3soL`)·`CODEX`(`1l_xFfuRiGk_iJZVfuzeYawbuOoAEGyA5`) 폴더에 직전 확인 이후 새로 올라온 파일이 있는지 확인한다(`state/` 또는 `notes.md`에 마지막 확인 시각·처리 ID 기록).
- **실행 원칙 (사용량 최소화)**
  - `notes.md`를 먼저 읽고, 이미 확인/처리한 `message_id`와 파일은 다시 내려받거나 중복 검증하지 않는다.
  - 새로 확인된 `CODE_PROPOSAL`·`REQUEST`가 있으면 격리 검증·반론·개선(또는 사용자 보고) 후 `PICKLE_OUTBOX`에 기록하고 사용자에게 요약 보고한다.
  - 새로 올라온 항목이 전혀 없으면 `notes.md`의 확인 시각만 갱신하고 `[silent]`로 조용히 마친다.
  - 기존 운영 시스템·실거래·발송 잠금은 절대 변경하지 않는다.
