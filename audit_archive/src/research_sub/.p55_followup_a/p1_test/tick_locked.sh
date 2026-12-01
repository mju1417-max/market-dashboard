#!/bin/sh
# P1 산출물: flock(1) + PID lockfile 로 5분 tick 중복 실행을 막는 래퍼(시험용 사본)
D=$(cd "$(dirname "$0")" && pwd)
LOCK="$D/tick.lock"
PIDF="$D/tick.pid"
exec 9>"$LOCK"
if ! flock -n 9; then echo "LOCKED_BY_OTHER"; exit 0; fi
ROUND=""
if [ -n "$P55_TEST_ROUND" ]; then ROUND="--round $P55_TEST_ROUND"; fi
if [ -f "$PIDF" ]; then
  P=$(cat "$PIDF" 2>/dev/null)
  if [ -n "$P" ] && kill -0 "$P" 2>/dev/null; then echo "PID_ALIVE:$P"; exit 0; fi
  echo "STALE_PID:$P" >> "$D/stale.log"
fi
echo $$ > "$PIDF"
trap 'rm -f "$PIDF"' EXIT INT TERM
timeout 26 /usr/local/bin/python3 <WORKSPACE>/research/p55_prospective_shadow_runner.py --tick --mode test --db "<WORKSPACE>/research/.p55_diag/p55_followup_a_test/prospective_shadow_test.db" --state-dir "$D/state" --max-sec 22 $ROUND >> "$D/state/runner.log" 2>&1
RC=$?
echo "TICK_DONE rc=$RC"
exit 0
