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
T0=$(date +%s 2>/dev/null || echo 0)
OUT="$STATE/.tick_stdout.json"
: > "$OUT" 2>/dev/null || true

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

# 로그 회전(최근 400줄만 유지)
if [ -f "$LOG" ]; then
    tail -n 400 "$LOG" > "$LOG.tmp" 2>/dev/null && mv "$LOG.tmp" "$LOG" 2>/dev/null \
        || rm -f "$LOG.tmp" 2>/dev/null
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
    printf 'shadow-tick rc=%s elapsed=%ss source=%s tick=%s watchdog_rc=%s watchdog=%s %s\n' \
        "$RC" "$ELAPSED" "$RUN_SOURCE" "$TICK_ID" "$WRC" "$WATCH" "$(tail -n 1 "$STATE/ticks.jsonl" 2>/dev/null)"
else
    printf 'shadow-tick rc=%s elapsed=%ss source=%s tick=%s watchdog_rc=%s watchdog=%s state=ticks_missing runner_log_tail=%s\n' \
        "$RC" "$ELAPSED" "$RUN_SOURCE" "$TICK_ID" "$WRC" "$WATCH" "$(tail -n 1 "$LOG" 2>/dev/null)"
fi

if [ "$WRC" = "2" ]; then
    printf 'shadow-watchdog ALERT (연속 오류/실행 누락/tick 미저장/감시기 오류) — state/ticks.jsonl·last_tick.json 확인\n' >&2
    exit 2
fi
if [ "$WRC" != "0" ]; then
    printf 'shadow-watchdog FAILURE rc=%s (판정 불가) — state/watchdog.err 확인\n' "$WRC" >&2
    exit 2
fi
exit 1
