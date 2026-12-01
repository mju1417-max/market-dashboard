#!/bin/sh
# 📉 스캔 커버리지 감시 (91차) — 3시장 대상·완료·제외·미처리를 세고, 급감/반복 이월이면 실행을 연다.
#
# 왜: 11-24 13:43 KR 회차 예산 36→20초로 회차당 방문이 15~18종목이 되면서 하루 순환이 끝나지 않아
#     3,210종목 중 1,758(54.8%)이 그날 미방문이었는데 보고에는 '후보 0건'만 남았다.
#     이 check 는 그 상태를 매 거래일 16:20 에 실측해 드러낸다.
#
# 종료코드
#   0  새 이상(급감·반복 이월·회차 처리량 저하) — 실행을 열고 stdout 에 사실을 남긴다
#   1  정상 또는 이미 본 이상 — 조용히 끝난다(AI 호출 0)
#   2  관측 실패 — stderr 에 원인
#
# 경계: 예약 check 환경은 state/ 밖이 읽기전용이라 `--no-write` 로 **계산만** 한다.
#       대기열·knowledge.db 등록은 실행(열린 회차)이 action.md 1항의 명령으로 한다.
CHECK_DIR=$(cd "$(dirname "$0")" && pwd)
WS=$(cd "$CHECK_DIR/../.." && pwd)
STATE="$CHECK_DIR/state"
mkdir -p "$STATE" 2>/dev/null || true
T0=$(date +%s 2>/dev/null || echo 0)

set +e
OUT=$(cd "$WS" && timeout 55 python3 research/scan_coverage.py --no-write --json 2>>"$STATE/err.log")
RC=$?
if [ "$RC" -ne 0 ] || [ -z "$OUT" ]; then
    echo "scan_coverage: 실행 실패 rc=$RC (state/err.log 마지막 줄 확인)" >&2
    tail -n 3 "$STATE/err.log" 2>/dev/null >&2
    exit 2
fi

printf '%s' "$OUT" | python3 "$WS/research/scan_coverage_decide.py" --state "$STATE"
DRC=$?

# 무과금 하트비트 1줄(state/ 안). 어떤 경우에도 종료코드를 바꾸지 않는다.
NOW=$(date +%s 2>/dev/null || echo 0)
ELAPSED=$((NOW - T0))
[ "$ELAPSED" -lt 0 ] && ELAPSED=0
case "$DRC" in
    0) HB="fired" ;;
    1) HB="quiet" ;;
    *) HB="rc=$DRC" ;;
esac
printf '%s\t%s\t%ss\n' "$(TZ=Asia/Seoul date '+%Y-%m-%d %H:%M:%S KST' 2>/dev/null || echo 'unknown KST')" \
    "$HB" "$ELAPSED" >> "$STATE/check_heartbeat.log" 2>/dev/null || true
# 로그 무한 증가 방지(매시 00분)
if [ "$(TZ=Asia/Seoul date '+%M' 2>/dev/null)" = "00" ]; then
    tail -n 2000 "$STATE/check_heartbeat.log" > "$STATE/check_heartbeat.log.tmp" 2>/dev/null \
        && mv "$STATE/check_heartbeat.log.tmp" "$STATE/check_heartbeat.log" 2>/dev/null || true
fi

exit "$DRC"
