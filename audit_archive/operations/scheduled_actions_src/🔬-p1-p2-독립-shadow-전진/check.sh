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
#   · **회차 예산 35초** (2026-11-26 GPT #17871 2순위): DB 열기·조회·스냅숏·재시도를 포함한 전체
#     예산이다. runner 안에서 진행상태 저장·종료 여유(3초)를 미리 빼고, 남은 시간이 부족하면 새
#     처리를 시작하지 않는다. 일시적 DB 잠금 경합은 남은 시간 안에서 1회만 재시도하고, 시간이
#     모자라면 마지막 처리 확정 지점(회차)부터 다음 회차에 잇는다 — 기록은 '부분 완료·재개 대기'
#     (state/round_budget.json · ticks.jsonl budget). 뒤늦게 처리한 신호를 원래 시각에 검증·발송한
#     것으로 집계하지 않는다(decision_age_s·late 판정은 그대로).
#   · 전체 실행 상한은 timeout 52초(60초 cap 대비 여유 8초).
#
# 상태 확인: state/last_tick.json · state/ticks.jsonl(마지막 줄) · state/round_budget.json ·
#            state/pipeline_diagnostics.jsonl · state/runner.log · state/check_heartbeat.log
D=$(cd "$(dirname "$0")" && pwd)
STATE="$D/state"
mkdir -p "$STATE" 2>/dev/null || true
LOG="$STATE/runner.log"
T0=$(date +%s 2>/dev/null || echo 0)
OUT="$STATE/.tick_stdout.json"
: > "$OUT" 2>/dev/null || true

# 실행 출처 분리(P1-1): 예약 스케줄러가 방금 실행을 시작했으면 meta.json 의 last_started_run_at 이
# 현재와 120초 이내다. 수동 `scheduled-action check`·회귀검증은 meta 를 갱신하지 않으므로 구분된다.
# 같은 값에서 예약 지연(실제시작 - 예약시각)도 잰다(스케줄러는 시작 시 next_run_at 을 그 회차 시각으로 맞춘다).
SCHED=$(python3 - "$D" <<'PY' 2>/dev/null || echo "unknown -1"
import datetime as dt, json, sys, time
EVERY_S = 300
try:
    m = json.load(open(sys.argv[1] + "/meta.json", encoding="utf-8"))
except Exception:
    print("manual_check -1"); raise SystemExit
def ep(s):
    try:
        return int(dt.datetime.fromisoformat(str(s).replace("Z", "+00:00")).timestamp())
    except Exception:
        return 0
s = (m.get("last_started_run_at") or "")
nr = ep(m.get("next_run_at"))
try:
    d = abs((dt.datetime.now(dt.timezone.utc) - dt.datetime.fromisoformat(s.replace("Z", "+00:00"))).total_seconds())
except Exception:
    print("manual_check -1"); raise SystemExit
src = "scheduled" if d <= 120 else "manual_check"
delay = int(time.time() - nr) if (nr and src == "scheduled") else -1
print(src, delay)
PY
)
RUN_SOURCE=$(echo "$SCHED" | cut -d' ' -f1)
SCHED_DELAY=$(echo "$SCHED" | cut -d' ' -f2)
[ -n "$RUN_SOURCE" ] || RUN_SOURCE=unknown
[ -n "$SCHED_DELAY" ] || SCHED_DELAY=-1

timeout 52 python3 <WORKSPACE>/research/p55_prospective_shadow_runner.py --tick \
    --db "$STATE/prospective_shadow.db" --state-dir "$STATE" --max-sec 28 \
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

# 이번 회차 예산 사용(35초 중 실제 소요·부분완료 여부) — runner 가 남긴 값을 그대로 인용한다.
BUDGET=$(python3 -c "import json
try:
    d=json.load(open('$OUT',encoding='utf-8'))
    b=d.get('budget') or {}
    print('budget=%s/%s elapsed=%s partial=%s' % (b.get('elapsed_s'), b.get('max_sec'), b.get('elapsed_s'), b.get('state')))
except Exception:
    print('budget=unknown')" 2>/dev/null)

# 무과금 감시: 연속 오류·실행 누락·이번 tick 미저장·runner 실패·감시기 오류만 경보
WATCH=$(python3 <WORKSPACE>/research/p55_shadow_watchdog.py --state-dir "$STATE" --runner-rc "$RC" \
    --expect-tick-id "$TICK_ID" --since-ts "$T0" --db "$STATE/prospective_shadow.db" 2>> "$STATE/watchdog.err")
WRC=$?

# 실행 타임아웃(rc=124) 완충 — 환경 전체가 느려지는 구간(대규모 백필·병렬 연구 실행)에서는
# 정상 4~7초짜리 tick 이 52초 상한에 걸려 한 번씩 죽는다. 그 한 번으로 AI 를 깨우면 비용만 나가고
# 얻는 정보가 없다. **연속 2회부터 경보**하고, 성공하면 즉시 0으로 리셋한다.
#   · 연속 오류(DatabaseError 등)·실행 누락·tick 미저장은 이 완충의 대상이 아니다 — 그대로 경보.
#   · 타임아웃이 반복되면 그때는 실제 결함이므로 exit 2 로 올린다.
TSTREAK="$STATE/runner_timeout_streak.json"
TIMEOUT_NOTE=$(python3 - "$TSTREAK" "$RC" "$WRC" "$WATCH" <<'PY' 2>/dev/null
import json, sys
p, rc, wrc, watch = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]
rc = int(rc or 0)
try:
    d = json.load(open(p, encoding="utf-8"))
except Exception:
    d = {}
streak = int(d.get("streak") or 0)
streak = streak + 1 if rc == 124 else 0
try:
    json.dump({"streak": streak, "last_rc": rc, "last_watchdog_rc": int(wrc or 0)}, open(p, "w", encoding="utf-8"))
except OSError:
    pass
# 완충 조건을 엄격히 좁힌다: 타임아웃이고, 감시 사유가 'runner_failed' 하나뿐이고,
# 연속 오류가 0 일 때만 1회 유예한다. 누락(missed_run)·연속 오류·tick 미저장이 겹챴면 그냥 경보.
try:
    reasons = (json.loads(watch or "{}") or {}).get("reasons") or []
except Exception:
    reasons = ["unparsed"]
soften = (rc == 124 and streak <= 1 and reasons == ["runner_failed"])
print("runner_timeout_streak=%d watch_reasons=%s soften=%s" % (streak, ",".join(reasons) or "-", "yes" if soften else "no"))
PY
)
case "$TIMEOUT_NOTE" in
    *"soften=yes"*) WRC=0 ;;
esac
case "$RC" in
    124) printf 'timeout-guard %s\n' "$TIMEOUT_NOTE" >&2 ;;
esac


if [ -f "$STATE/ticks.jsonl" ]; then
    printf 'shadow-tick rc=%s elapsed=%ss source=%s sched_delay=%ss tick=%s watchdog_rc=%s watchdog=%s %s %s\n' \
        "$RC" "$ELAPSED" "$RUN_SOURCE" "$SCHED_DELAY" "$TICK_ID" "$WRC" "$WATCH" "$BUDGET" "$(tail -n 1 "$STATE/ticks.jsonl" 2>/dev/null)"
else
    printf 'shadow-tick rc=%s elapsed=%ss source=%s sched_delay=%ss tick=%s watchdog_rc=%s watchdog=%s state=ticks_missing runner_log_tail=%s\n' \
        "$RC" "$ELAPSED" "$RUN_SOURCE" "$SCHED_DELAY" "$TICK_ID" "$WRC" "$WATCH" "$(tail -n 1 "$LOG" 2>/dev/null)"
fi

# 회차 기록(무과금): 예약지연·실제 소요·예산 상태·판정을 1줄 남긴다(AI 0).
python3 - "$STATE" "$RUN_SOURCE" "$SCHED_DELAY" "$ELAPSED" "$RC" "$WRC" "$BUDGET" "$TICK_ID" <<'PY' 2>/dev/null || true
import datetime, json, os, sys
state, src, delay, elapsed, rc, wrc, budget, tick = sys.argv[1:9]
rec = dict(at=datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"), run_source=src,
           sched_delay_s=int(delay or -1), elapsed_s=int(elapsed or 0), runner_rc=int(rc or 0),
           watchdog_rc=int(wrc or 0), budget=budget, tick_id=tick,
           outcome=("quiet" if int(wrc or 0) == 0 else "alarm"))
p = os.path.join(state, "check_heartbeat.log")
try:
    with open(p, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
    lines = open(p, encoding="utf-8").readlines()
    if len(lines) > 600:
        open(p, "w", encoding="utf-8").writelines(lines[-400:])
except OSError:
    pass
PY

if [ "$WRC" = "2" ]; then
    printf 'shadow-watchdog ALERT (연속 오류/실행 누락/tick 미저장/감시기 오류) — state/ticks.jsonl·last_tick.json 확인\n' >&2
    exit 2
fi
if [ "$WRC" != "0" ]; then
    printf 'shadow-watchdog FAILURE rc=%s (판정 불가) — state/watchdog.err 확인\n' "$WRC" >&2
    exit 2
fi
exit 1
