#!/bin/sh
D=$(cd "$(dirname "$0")" && pwd)
STATE="$D/state"
mkdir -p "$STATE" 2>/dev/null || true
LOG="$STATE/runner.log"
T0=$(date +%s 2>/dev/null || echo 0)
ROUND=""
if [ -n "$P55_TEST_ROUND" ]; then ROUND="--round $P55_TEST_ROUND"; fi
timeout 26 /usr/local/bin/python3 <WORKSPACE>/research/p55_prospective_shadow_runner.py --tick --mode test --db "<WORKSPACE>/research/.p55_diag/p55_followup_a_test/prospective_shadow_test.db" --state-dir "$STATE" --max-sec 22 $ROUND >> "$LOG" 2>&1
RC=$?
if [ -f "$LOG" ]; then tail -n 400 "$LOG" > "$LOG.tmp" 2>/dev/null && mv "$LOG.tmp" "$LOG" 2>/dev/null || rm -f "$LOG.tmp"; fi
NOW=$(date +%s 2>/dev/null || echo 0)
ELAPSED=$(( NOW - T0 ))
WATCH=$(/usr/local/bin/python3 <WORKSPACE>/research/p55_shadow_watchdog.py --state-dir "$STATE" --runner-rc "$RC" 2>/dev/null)
WRC=$?
printf 'rc=%s elapsed=%s watchdog_rc=%s watchdog=%s\n' "$RC" "$ELAPSED" "$WRC" "$WATCH"
if [ "$WRC" = "2" ]; then exit 2; fi
exit 1
