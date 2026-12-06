#!/bin/sh
# 🔁 ENGINE_V2 상시 가동 — 5분 무인 회차 (AI 호출 0 · Python 전용 · DB mode=ro)
#
# 계약
#   · 정상(동결/만기/기권/건너뜀) = exit 1(quiet). AI 회차를 열지 않는다.
#   · 관측 실패(러너 예외·DB 불가·모델 서명 불일치) = exit 2. 사유는 state/last_error.txt.
#   · 60초 체크 상한 안에서 반드시 끝난다: 러너 자체 watchdog(hard 55s) + 바깥 timeout 57s.
#   · 상태·원장은 이 폴더 state/ 에만 쓴다(샌드박스가 자기 state/ 밖을 읽기 전용으로 둔다).
set +e
DIR=$(cd "$(dirname "$0")" && pwd)
STATE="$DIR/state"
mkdir -p "$STATE" 2>/dev/null || true
export ENG_V2_AO_STATE="$STATE"
export PYTHONDONTWRITEBYTECODE=1
RUNNER=<WORKSPACE>/research_isolated/engine_v2_20261206/always_on/runner.py
[ -r "$RUNNER" ] || { echo "runner 없음: $RUNNER" >&2; exit 2; }

timeout -k 2 57 python3 "$RUNNER" once --state-dir "$STATE" --trigger scheduled \
    --budget-sec 52 --hard-sec 55 --hist-lead 25 --inc-lead 8 --min-lead 20 --max-lead 60 \
    > "$STATE/last_run_stdout.json" 2> "$STATE/last_error.txt"
rc=$?

if [ "$rc" -eq 124 ]; then
    STREAK=$(cat "$STATE/timeout_streak" 2>/dev/null || echo 0)
    STREAK=$((STREAK + 1))
    echo "$STREAK" > "$STATE/timeout_streak" 2>/dev/null || true
    echo "$(date '+%Y-%m-%dT%H:%M:%S%z' 2>/dev/null) watchdog_timeout streak=$STREAK" >> "$STATE/check_heartbeat.log"
    if [ "$STREAK" -ge 3 ]; then
        echo "ENGINE_V2 always-on watchdog_timeout ${STREAK}회 연속: $(tail -c 300 "$STATE/last_error.txt" 2>/dev/null | tr '\n' ' ')" >&2
        exit 2
    fi
    exit 1
fi
echo 0 > "$STATE/timeout_streak" 2>/dev/null || true

if [ "$rc" -eq 2 ]; then
    echo "$(date '+%Y-%m-%dT%H:%M:%S%z' 2>/dev/null) runner_error: $(tail -c 300 "$STATE/last_error.txt" 2>/dev/null | tr '\n' ' ')" >> "$STATE/check_heartbeat.log"
    exit 2
fi

# rc=1(정상) 또는 rc=0(AI 회차로 볼 사실 있음). rc=0 이면 stdout 을 그대로 넘긴다.
if [ "$rc" -eq 0 ]; then
    cat "$STATE/last_run_stdout.json" 2>/dev/null
    exit 0
fi
exit 1
