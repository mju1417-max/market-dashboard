#!/bin/sh
# p56_check_wrapper_staging.sh — 제56차 P0-2 후보: 예약 실행 충돌 차단 래퍼 (연구 스테이징, 실제 예약 미적용)
#
# 지금 check.sh 는 state/.tick_stdout.json 과 state/runner.log.tmp 라는 **고정 이름**을 쓴다.
# 두 실행이 겹치면 앞 실행의 stdout 이 덮이고, 로그 회전 임시파일이 서로를 지우며, 같은 runner 가
# 같은 DB 를 동시에 두드린다. 이 래퍼는 그 셋을 구조적으로 없앤다.
#
#   1) flock  — state/.run.lock 을 잡고 tick 전체를 직렬화한다(동시 실행은 대기, 겹침 0).
#   2) mktemp — stdout·로그회전·텔레메트리 임시파일을 실행마다 고유 이름으로 만든다(덮어쓰기 0).
#   3) 원자적 회전 — tail 로 고유 임시파일에 쓴 뒤 mv(rename) 로 교체한다(부분 파일 노출 0).
#   4) 텔레메트리 — 실행별 pid·대기초·시작/종료·rc·출력파일을 .run_telemetry.jsonl 에 append 한다.
#
# 종료코드(기본, check.sh 의미 유지): 1 = 정상 무신호(quiet, AI 호출 0) · 2 = 경보/판정불가.
# 스테이징 검증용 스위치(운영 check.sh 에는 없음):
#   P56_STATE_DIR     state 디렉터리(기본: 이 파일 옆 state/)
#   P56_RUNNER_CMD    runner 실행 명령(기본: python3 p55_prospective_shadow_runner.py --tick …)
#   P56_WATCHDOG=0    watchdog 생략하고 runner rc 를 그대로 반환(장애주입 스트레스 전용)
#   P56_LOCK_WAIT     flock 대기 상한 초(기본 60)
#
# 이 파일은 **연구 스테이징**이다. 실제 예약(scheduled-actions/🔬-p1-p2-독립-shadow-전진/check.sh)은
# 사용자 승인 전까지 이 내용으로 바꾸지 않는다.
set -u
D=$(cd "$(dirname "$0")" && pwd)
STATE=${P56_STATE_DIR:-"$D/state"}
mkdir -p "$STATE" 2>/dev/null || true
LOG="$STATE/runner.log"
TEL="$STATE/.run_telemetry.jsonl"
LOCK="$STATE/.run.lock"
LOCK_WAIT=${P56_LOCK_WAIT:-60}
T0=$(date +%s 2>/dev/null || echo 0)
RUN_ID="$(date +%Y%m%dT%H%M%S 2>/dev/null || echo 0)-$$-$(od -An -N2 -tx1 /dev/urandom 2>/dev/null | tr -d ' \n')"

# 실행별 고유 임시파일(고정 이름 금지) — trap 으로 반드시 정리한다.
OUT=$(mktemp "$STATE/.tick_stdout.${RUN_ID}.XXXXXX") || { echo "mktemp_failed" >&2; exit 2; }
LOGTMP=$(mktemp "$STATE/.runner_log.${RUN_ID}.XXXXXX") || { rm -f "$OUT"; echo "mktemp_failed" >&2; exit 2; }
cleanup() { rm -f "$OUT" "$LOGTMP" 2>/dev/null || true; }
trap cleanup EXIT INT TERM HUP

# 1) 실행 잠금 — tick 전체를 직렬화한다.
T_WAIT0=$(date +%s 2>/dev/null || echo 0)
if command -v flock >/dev/null 2>&1; then
    exec 9>"$LOCK" || { echo "lock_open_failed" >&2; exit 2; }
    if ! flock -w "$LOCK_WAIT" 9; then
        echo "lock_timeout:${LOCK_WAIT}s (다른 tick 이 진행 중)" >&2
        exit 2
    fi
    LOCKED=1
else
    LOCKED=0      # flock 부재 환경: 텔레메트리에 남겨 판정한다(조용히 넘기지 않음)
fi
T_WAIT1=$(date +%s 2>/dev/null || echo 0)
WAITED=$(( T_WAIT1 - T_WAIT0 ))

if [ "${P56_WATCHDOG:-1}" = "0" ]; then
    if [ -n "${P56_RUNNER_CMD:-}" ]; then
        sh -c "$P56_RUNNER_CMD" > "$OUT" 2>> "$LOG"
    else
        timeout 26 python3 <WORKSPACE>/research/p55_prospective_shadow_runner.py --tick \
            --db "$STATE/prospective_shadow.db" --state-dir "$STATE" --max-sec 22 \
            --run-source "${P56_RUN_SOURCE:-manual_check}" > "$OUT" 2>> "$LOG"
    fi
    RC=$?
    cat "$OUT" >> "$LOG" 2>/dev/null || true
    cleanup
    T1=$(date +%s 2>/dev/null || echo 0)
    printf '{"run_id":"%s","pid":%s,"started":%s,"waited_s":%s,"ended":%s,"rc":%s,"locked":%s,"out":"%s","mode":"raw"}\n' \
        "$RUN_ID" "$$" "$T0" "$WAITED" "$T1" "$RC" "$LOCKED" "$(basename "$OUT")" >> "$TEL" 2>/dev/null || true
    [ "$LOCKED" = "1" ] && exec 9>&- 2>/dev/null || true
    exit "$RC"
fi

# 기본 모드: check.sh 와 같은 의미(1 quiet / 2 경보) — runner + watchdog.
TICK_ID=""
if [ -n "${P56_RUNNER_CMD:-}" ]; then
    sh -c "$P56_RUNNER_CMD" > "$OUT" 2>> "$LOG"
else
    timeout 26 python3 <WORKSPACE>/research/p55_prospective_shadow_runner.py --tick \
        --db "$STATE/prospective_shadow.db" --state-dir "$STATE" --max-sec 22 \
        --run-source "${P56_RUN_SOURCE:-manual_check}" > "$OUT" 2>> "$LOG"
fi
RC=$?
cat "$OUT" >> "$LOG" 2>/dev/null || true

# 3) 원자적 로그 회전(고유 임시파일 → rename)
if [ -f "$LOG" ]; then
    tail -n 400 "$LOG" > "$LOGTMP" 2>/dev/null && mv "$LOGTMP" "$LOG" 2>/dev/null || rm -f "$LOGTMP" 2>/dev/null || true
fi

TICK_ID=$(python3 -c "import json
try:
    print((json.load(open('$OUT',encoding='utf-8')) or {}).get('tick_id') or '')
except Exception:
    print('')" 2>/dev/null)

WATCH=$(python3 <WORKSPACE>/research/p55_shadow_watchdog.py --state-dir "$STATE" --runner-rc "$RC" \
    --expect-tick-id "$TICK_ID" --since-ts "$T0" --db "$STATE/prospective_shadow.db" 2>> "$STATE/watchdog.err")
WRC=$?
T1=$(date +%s 2>/dev/null || echo 0)
printf '{"run_id":"%s","pid":%s,"started":%s,"waited_s":%s,"ended":%s,"rc":%s,"tick_id":"%s","watchdog_rc":%s,"locked":%s,"out":"%s","mode":"shadow"}\n' \
    "$RUN_ID" "$$" "$T0" "$WAITED" "$T1" "$RC" "$TICK_ID" "$WRC" "$LOCKED" "$(basename "$OUT")" >> "$TEL" 2>/dev/null || true
cleanup
[ "$LOCKED" = "1" ] && exec 9>&- 2>/dev/null || true

if [ "$WRC" = "2" ]; then
    printf 'shadow-watchdog ALERT — state/ticks.jsonl·last_tick.json 확인\n' >&2
    exit 2
fi
if [ "$WRC" != "0" ]; then
    printf 'shadow-watchdog FAILURE rc=%s (판정 불가)\n' "$WRC" >&2
    exit 2
fi
exit 1
