#!/bin/sh
# research/.p69_track_a/gen3/rollback_gen3.sh — GEN3 패치 즉시 원복.
# 사용: sh research/.p69_track_a/gen3/rollback_gen3.sh [BACKUP_PATH]
#   BACKUP_PATH 생략 시 가장 최근 research/forward_tracker.py.bak.p69.* 를 쓴다.
set -eu
WS="${1:-/workspace}"
cd "$WS"
ORIG=research/forward_tracker.py
WANT_BEFORE=7644cecb8d42c82c2d95af9e2dd06557cc95b653bad19af15b1dd00666e2b8e7
BAK="$2"
if [ -z "${BAK:-}" ] || [ ! -f "$BAK" ]; then
  BAK=$(ls -1t research/forward_tracker.py.bak.p69.* 2>/dev/null | head -1 || true)
fi
if [ -n "${BAK:-}" ] && [ -f "$BAK" ]; then
  cp -p "$BAK" "$ORIG"
else
  git checkout -- "$ORIG"
fi
now=$(sha256sum "$ORIG" | cut -d' ' -f1)
[ "$now" = "$WANT_BEFORE" ] || { echo "ROLLBACK-FAIL $now"; exit 8; }
echo "ROLLED-BACK $now"
