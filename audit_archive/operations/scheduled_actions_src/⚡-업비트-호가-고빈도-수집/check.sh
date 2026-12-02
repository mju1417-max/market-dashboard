#!/bin/sh
# ⚡ 업비트 호가 고빈도 수집 — 회차 1번에 /v1/orderbook 전종목을 15초 간격 4번(≈45초 커버).
#  · AI 호출 0: 이 스크립트는 어떤 경우에도 회차(사용량)를 열지 않는다. 정상·부분실패 모두 exit 1.
#  · 예외 하나: **3회 연속 전멸**(15분간 스냅숏 0개)이면 exit 2로 수리 회차를 연다(무성 정지 방지).
#  · 60초 상한: python 내부 마감 49초 + timeout -k 2 53초. 마지막 스냅숏 뒤 정리·로그는 1초 미만.
set -u
DIR=$(cd "$(dirname "$0")" && pwd)
STATE="$DIR/state"
mkdir -p "$STATE" 2>/dev/null || true
T0=$(date +%s 2>/dev/null || echo 0)

OUT=$(timeout -k 2 53 python3 "$DIR/hf_ob_collect.py" \
        --state-dir "$STATE" --budget-s 49 --spacing 15 --snapshots 4 --quiet \
        2>>"$STATE/hf_ob.err")
RC=$?
NOW=$(date +%s 2>/dev/null || echo 0)
ELAPSED=$(( NOW - ${T0:-$NOW} ))

# 종료코드: 스냅숏이 하나라도 저장됐으면 0, 전멸이면 1.
#   전멸이 streak 3 이상으로 이어질 때만 2로 올려 수리 회차를 연다(그 전에는 조용히 넘긴다).
STREAK=$(printf '%s' "$OUT" | python3 -c 'import sys,json
try:
    print(int((json.load(sys.stdin) or {}).get("fail_streak") or 0))
except Exception:
    print(0)' 2>/dev/null) || STREAK=0
EXIT=1
if [ "$RC" -eq 0 ]; then
    EXIT=1
elif [ "${STREAK:-0}" -ge 3 ]; then
    EXIT=2
    printf '%s check failed %s runs in a row\n' "$(TZ=Asia/Seoul date '+%Y-%m-%d %H:%M:%S KST')" "$STREAK" >&2
    printf '%s\n' "$OUT" >&2
fi

HB_STATE=quiet
if [ "$EXIT" -eq 2 ]; then HB_STATE="rc=2"; fi
LB_STATE="ok"
if [ "$RC" -ne 0 ]; then LB_STATE="fail"; fi
printf '%s\t%s\t%ss\t%s\n' \
    "$(TZ=Asia/Seoul date '+%Y-%m-%d %H:%M:%S KST' 2>/dev/null)" "$HB_STATE" "${ELAPSED}" "$LB_STATE $OUT" \
    >> "$STATE/check_heartbeat.log" 2>/dev/null || true

# 로그 무한 증가 방지 — 매시 00분 회차에 2,000줄로 줄인다.
if [ "$(TZ=Asia/Seoul date '+%M' 2>/dev/null)" = "00" ]; then
    tail -n 2000 "$STATE/check_heartbeat.log" > "$STATE/check_heartbeat.log.tmp" 2>/dev/null \
        && mv "$STATE/check_heartbeat.log.tmp" "$STATE/check_heartbeat.log" 2>/dev/null \
        || rm -f "$STATE/check_heartbeat.log.tmp" 2>/dev/null
    if [ -f "$STATE/hf_ob.err" ]; then
        tail -n 200 "$STATE/hf_ob.err" > "$STATE/hf_ob.err.tmp" 2>/dev/null \
            && mv "$STATE/hf_ob.err.tmp" "$STATE/hf_ob.err" 2>/dev/null \
            || rm -f "$STATE/hf_ob.err.tmp" 2>/dev/null
    fi
fi

exit "$EXIT"
