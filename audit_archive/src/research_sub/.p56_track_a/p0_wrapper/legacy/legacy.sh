#!/bin/sh
# 수정 전 패턴 대조군: 고정 파일 이름 · flock 없음 (실제 check.sh 를 복사한 것이 아니라 같은 패턴의 스테이징 사본)
set -u
STATE="$P56_STATE_DIR"
LOG="$STATE/runner.log"
OUT="$STATE/.tick_stdout.json"
: > "$OUT" 2>/dev/null || true
sh -c "$P56_RUNNER_CMD" > "$OUT" 2>> "$LOG"
RC=$?
cat "$OUT" >> "$LOG" 2>/dev/null || true
tail -n 400 "$LOG" > "$LOG.tmp" 2>/dev/null && mv "$LOG.tmp" "$LOG" 2>/dev/null || true
exit "$RC"
