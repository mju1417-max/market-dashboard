#!/bin/sh
# 🔬 P1·P2 독립 Shadow 전진 — 5분마다 무과금(AI 호출 0)으로 54차 동결 원형을 평가한다.
#
# 규약
#   · 정상 무신호 tick: exit 1 (quiet). AI 를 깨우지 않는다(비용 0).
#   · 경보(연속 오류·실행 누락·이번 tick 미저장·runner 실패·감시기 자체 오류): exit 2 —
#     예약 시스템이 복구 turn 을 연다. 판정은 research/p55_shadow_watchdog.py(무과금 stdlib)가 한다.
#   · 제55차 코드감사 P0: runner 가 돌려준 tick_id 를 watchdog 에 넘겨 **이번 실행이 자기 tick_id 를
#     실제로 남겼는지**(state/ticks.jsonl·last_tick.json·DB ticks) 확인한다. 이전 tick 이 최근에 있다는
#     이유로 이번 실행 실패를 조용히 통과시키지 않는다. watchdog 자체가 비정상 종료해도 exit 1 로
#     삼키지 않고 exit 2 로 전파한다.
#   · 제57차 트랙A P0-2: 실행 충돌 차단. state/.run.lock 에 flock 을 잡아 tick 전체를 직렬화하고,
#     stdout·로그회전 임시파일을 mktemp 로 실행마다 고유 이름으로 만든다(고정 이름 사용 안 함).
#     동시 실행이 오면 뒤 실행은 최대 15초 대기하고, 그 안에 잠금을 못 잡으면 exit 2(경보)로 올린다
#     (이번 실행은 회차를 평가하지 못했으므로 조용히 넘기지 않는다). 15초 + runner 26초 + 감시기 ≈ 46초로
#     예약 check 의 60초 상한 안에 남는다.
#   · 쓰기는 자기 state/ 안에서만 한다(샌드박스가 state/ 밖 쓰기를 막는다). 그래서 실측 전진
#     원장은 state/prospective_shadow.db 이고, research/.p55_prospective/ 쪽은 읽기 전용 사본이다.
#   · 수집기 state/upbit_1m.db 는 **읽기 전용**으로만 읽는다. REST 호출 0건(웹소켓만), 자동주문 없음.
#   · 30초 안에 끝난다(runner 자체 상한 22초 + timeout 26초, watchdog 은 수 ms).
#
# 상태 확인: state/last_tick.json · state/ticks.jsonl(마지막 줄) · state/pipeline_diagnostics.jsonl · state/runner.log
D=$(cd "$(dirname "$0")" && pwd)
STATE="$D/state"
mkdir -p "$STATE" 2>/dev/null || true
LOG="$STATE/runner.log"
TEL="$STATE/.run_telemetry.jsonl"
LOCK="$STATE/.run.lock"
LOCK_WAIT=15
T0=$(date +%s 2>/dev/null || echo 0)
RUN_ID="$(date +%Y%m%dT%H%M%S 2>/dev/null || echo 0)-$$"

# 실행별 고유 임시파일(P0-2). 고정 이름 .tick_stdout.json / runner.log.tmp 를 쓰지 않는다.
OUT=$(mktemp "$STATE/.tick_stdout.${RUN_ID}.XXXXXX" 2>/dev/null) || { echo "mktemp_failed" >&2; exit 2; }
LOGTMP=$(mktemp "$STATE/.runner_log.${RUN_ID}.XXXXXX" 2>/dev/null) || { rm -f "$OUT"; echo "mktemp_failed" >&2; exit 2; }
cleanup() { rm -f "$OUT" "$LOGTMP" 2>/dev/null || true; }
trap cleanup EXIT INT TERM HUP

# 실행 잠금(P0-2): tick 전체를 직렬화한다. flock 이 없는 환경이면 잠금 없이 진행하되 telemetry 에 남긴다.
LOCKED=0
if command -v flock >/dev/null 2>&1; then
    if ! exec 9>"$LOCK"; then
        echo "lock_open_failed" >&2
        exit 2
    fi
    if flock -w "$LOCK_WAIT" 9; then
        LOCKED=1
    else
        printf '{"run_id":"%s","pid":%s,"started":%s,"lock_wait_s":%s,"rc":null,"locked":0,"state":"lock_timeout"}\n' \
            "$RUN_ID" "$$" "$T0" "$LOCK_WAIT" >> "$TEL" 2>/dev/null || true
        echo "lock_timeout:${LOCK_WAIT}s (다른 tick 이 진행 중)" >&2
        exit 2
    fi
fi
LOCK_WAIT_S=$(( $(date +%s 2>/dev/null || echo 0) - T0 ))

# 실행 출처 분리(P1-1): 예약 스케줄러가 방금 실행을 시작했으면 meta.json 의 last_started_run_at 이
# 현재와 120초 이내다. 수동 `scheduled-action check`·회귀검증은 meta 를 갱신하지 않으므로 구분된다.
RUN_SOURCE=$(python3 - "$D" <<'PY' 2>/dev/null || echo unknown
import datetime as dt, json, sys
try:
    m = json.load(open(sys.argv[1] + "/meta.json", encoding="utf-8"))
except Exception:
    print("manual_check")
    raise SystemExit
s = (m.get("last_started_run_at") or "").replace("Z", "+00:00")
if not s:
    print("manual_check")
    raise SystemExit
try:
    d = abs((dt.datetime.now(dt.timezone.utc) - dt.datetime.fromisoformat(s)).total_seconds())
except Exception:
    print("manual_check")
    raise SystemExit
print("scheduled" if d <= 120 else "manual_check")
PY
)
[ -n "$RUN_SOURCE" ] || RUN_SOURCE=unknown

timeout 26 python3 <WORKSPACE>/research/p55_prospective_shadow_runner.py --tick \
    --db "$STATE/prospective_shadow.db" --state-dir "$STATE" --max-sec 22 \
    --run-source "$RUN_SOURCE" > "$OUT" 2>> "$LOG"
RC=$?
cat "$OUT" >> "$LOG" 2>/dev/null || true

# 로그 회전(최근 400줄만 유지) — 고유 임시파일에 쓴 뒤 mv(rename) 로 원자 교체한다(P0-2).
if [ -f "$LOG" ]; then
    tail -n 400 "$LOG" > "$LOGTMP" 2>/dev/null && mv "$LOGTMP" "$LOG" 2>/dev/null \
        || rm -f "$LOGTMP" 2>/dev/null
fi

NOW=$(date +%s 2>/dev/null || echo 0)
ELAPSED=$(( NOW - T0 ))

TICK_ID=$(python3 -c "import json,sys
try:
    d=json.load(open('$OUT',encoding='utf-8'))
    print(d.get('tick_id') or '')
except Exception:
    print('')" 2>/dev/null)

# 무과금 감시: 연속 오류·실행 누락·이번 tick 미저장·runner 실패·감시기 오류만 경보
WATCH=$(python3 <WORKSPACE>/research/p55_shadow_watchdog.py --state-dir "$STATE" --runner-rc "$RC" \
    --expect-tick-id "$TICK_ID" --since-ts "$T0" --db "$STATE/prospective_shadow.db" 2>> "$STATE/watchdog.err")
WRC=$?

if [ -f "$STATE/ticks.jsonl" ]; then
    printf 'shadow-tick rc=%s elapsed=%ss source=%s lock_wait=%ss locked=%s tick=%s watchdog_rc=%s watchdog=%s %s\n' \
        "$RC" "$ELAPSED" "$RUN_SOURCE" "$LOCK_WAIT_S" "$LOCKED" "$TICK_ID" "$WRC" "$WATCH" "$(tail -n 1 "$STATE/ticks.jsonl" 2>/dev/null)"
else
    printf 'shadow-tick rc=%s elapsed=%ss source=%s lock_wait=%ss locked=%s tick=%s watchdog_rc=%s watchdog=%s state=ticks_missing runner_log_tail=%s\n' \
        "$RC" "$ELAPSED" "$RUN_SOURCE" "$LOCK_WAIT_S" "$LOCKED" "$TICK_ID" "$WRC" "$WATCH" "$(tail -n 1 "$LOG" 2>/dev/null)"
fi

printf '{"run_id":"%s","pid":%s,"started":%s,"lock_wait_s":%s,"ended":%s,"rc":%s,"tick_id":"%s","watchdog_rc":%s,"locked":%s,"elapsed_s":%s,"out":"%s"}\n' \
    "$RUN_ID" "$$" "$T0" "$LOCK_WAIT_S" "$NOW" "$RC" "$TICK_ID" "$WRC" "$LOCKED" "$ELAPSED" "$(basename "$OUT")" \
    >> "$TEL" 2>/dev/null || true

if [ "$WRC" = "2" ]; then
    printf 'shadow-watchdog ALERT (연속 오류/실행 누락/tick 미저장/감시기 오류) — state/ticks.jsonl·last_tick.json 확인\n' >&2
    exit 2
fi
if [ "$WRC" != "0" ]; then
    printf 'shadow-watchdog FAILURE rc=%s (판정 불가) — state/watchdog.err 확인\n' "$WRC" >&2
    exit 2
fi
exit 1
