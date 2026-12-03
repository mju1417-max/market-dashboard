#!/bin/sh
# 🇰🇷 한국장 일간 재탐색 — 한국장 마감 후 **AI 호출 0**으로 폭등공식·5대기법 랩·요약을 하루 한 번 갱신.
#
# 왜 별도 액션인가 (2026-11-20 P0-6)
#   지금까지 일일 재탐색은 AI 보고 회차가 열려야만 돌았다(연구/daily_rerun.py, 하루 약 401초 =
#   183.8+153.7+64.3). AI 보고가 없으면 그날 재탐색이 통째로 비었다. 이 액션은 데이터 워터마크만
#   확인하고 파이썬으로 직접 돈다 — AI 를 깨우지 않는다(항상 exit 1/2).
#
# 하는 일 (회차당 한 단계, 60초 셸 상한 안)
#   ① 워터마크: 운영 1분봉 DB(state/kr_1m.db)의 마지막 봉 날짜가 오늘(KST)인지 확인 — 아니면 종료
#   ② 창: 평일 16:05~19:30 KST 에만 단계를 돈다(장 마감·정산 후)
#   ③ 단계: lab(5대기법 세션청크) → report(요약 md) → surge(폭등공식 --stage 상태머신)
#      surge 는 40초 회차 여러 번으로 나눠 PENDING→…→PUBLISHED 를 완주한다(진행 중이면 partial).
#      단계마다 자체 timeout·엔진 내부 예산, 실패는 오류 꼬리와 함께 progress.json 에 남기고 다음 회차 재시도
#   ④ 산출물은 모두 state/ 안 (예약 실행은 자기 state/ 밖이 읽기전용)
#      state/evolved_rules_kr.json · state/lab_chunks/ · state/strategy_lab_KR.json · state/daily/kr_latest.md
#      · state/surge_stage/(폭등공식 단계 체크포인트·배치)
#
# 종료: 0/3/4 = 진행(조용), 2 = 같은 단계 3회 연속 실패(사람이 볼 신호)
#   → 정상 회차는 1(quiet). 2 만 이상으로 올린다.

CHECK_DIR=$(cd "$(dirname "$0")" && pwd)
STATE="$CHECK_DIR/state"
WS=$(cd "$CHECK_DIR/../.." && pwd)
mkdir -p "$STATE" 2>/dev/null || true
T0=$(date +%s 2>/dev/null || echo 0)

OUT=$(cd "$WS" && timeout 55 python3 research/kr_daily_step.py --state "$CHECK_DIR/state" \
        --budget 44 2>>"$STATE/step_err.log")
RC=$?

# 요약 1줄을 하트비트에 남긴다(무과금).
NOW=$(date +%s 2>/dev/null || echo 0)
ELAPSED=$((NOW - T0))
[ "$ELAPSED" -lt 0 ] && ELAPSED=0
TS=$(TZ=Asia/Seoul date '+%Y-%m-%d %H:%M:%S KST' 2>/dev/null) || TS="unknown KST"
STATE_TXT="ok"
case "$RC" in
    0|3|4) STATE_TXT="progress" ;;
    2) STATE_TXT="gave_up" ;;
    124) STATE_TXT="timeout" ;;
    *) STATE_TXT="rc=$RC" ;;
esac
printf '%s\t%s\t%ss\t%s\n' "$TS" "$STATE_TXT" "$ELAPSED" "$(printf '%s' "$OUT" | tr -d '\n' | cut -c1-300)" \
    >> "$STATE/check_heartbeat.log" 2>/dev/null || true
# 로그 무한 증가 방지(매시 00분)
MIN=$(TZ=Asia/Seoul date '+%M' 2>/dev/null) || MIN="00"
if [ "$MIN" = "00" ]; then
    tail -n 2000 "$STATE/check_heartbeat.log" > "$STATE/check_heartbeat.log.tmp" 2>/dev/null \
        && mv "$STATE/check_heartbeat.log.tmp" "$STATE/check_heartbeat.log" 2>/dev/null || true
    tail -n 500 "$STATE/step_err.log" > "$STATE/step_err.log.tmp" 2>/dev/null \
        && mv "$STATE/step_err.log.tmp" "$STATE/step_err.log" 2>/dev/null || true
fi

if [ "$RC" -eq 2 ]; then
    # 2026-12-03 DOT01: rc=2 는 두 가지다 — ①같은 단계 3회 연속 실패 ②1분봉 DB 워터마크 **읽기 실패**
    #   (종전에는 DB 읽기 실패도 조용한 watermark_pending 으로 묻혔다). 사유를 구분해 남긴다.
    ACTION=$(printf '%s' "$OUT" | sed -n 's/.*"action": *"\([^"]*\)".*/\1/p')
    case "$ACTION" in
        watermark_error) echo "kr_daily_rerun: 1분봉 DB 워터마크 읽기 실패(하루 1회 경보) — state/progress.json 의 watermark_error 확인" >&2 ;;
        *) echo "kr_daily_rerun: 같은 단계가 3회 연속 실패했습니다 — state/progress.json 의 last_error 확인" >&2 ;;
    esac
    exit 2
fi
exit 1
