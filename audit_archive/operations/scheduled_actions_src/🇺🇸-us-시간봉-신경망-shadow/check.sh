#!/bin/sh
# 🇺🇸 US 1시간봉 신경망 Shadow — 15분마다 1회차(무과금 · AI 호출 0).
#
#   runner/us_1h_mlp_shadow.py tick --state state 1회 실행.
#   · P119 US 1h DB(research/.p119/bars.db)는 mode=ro 로만 읽고, 증분 봉은 이 폴더의 state/overlay.db 에만 쓴다.
#   · 모델(research/.p121/models/p121_us1h_alpha4810.joblib)도 읽기 전용.
#   · 실주문·추천 발송·텔레그램은 없다. 관측값은 state/us_1h_mlp_shadow.json 에만 남는다.
#   · 장외·주말·휴장일에는 네트워크를 쓰지 않고 즉시 계산만 한다.
#   · 종료 코드: 정상 1(quiet, AI 실행 없음) / 전진 표본이 성숙해 판정할 때만 0 /
#               예외·수집 실패·데이터 2거래일 정체면 2(수리 턴).
CHECK_DIR=$(cd "$(dirname "$0")" && pwd)
cd "$CHECK_DIR" || exit 2
mkdir -p state
# 회차 로그 비대 방지(1MB 초과 시 마지막 400줄만 유지)
if [ -f state/runner.err ] && [ "$(wc -c < state/runner.err)" -gt 1000000 ]; then
    tail -n 400 state/runner.err > state/runner.err.tmp 2>/dev/null && mv state/runner.err.tmp state/runner.err
fi
timeout 55 python3 runner/us_1h_mlp_shadow.py tick --state state > state/last_tick.out 2>> state/runner.err
RC=$?
if [ "$RC" -eq 0 ]; then
    echo 0 > state/timeout_streak 2>/dev/null || true
    cat state/last_tick.out 2>/dev/null
    rm -f state/last_tick.out
    exit 0
fi
rm -f state/last_tick.out
if [ "$RC" -eq 1 ]; then
    echo 0 > state/timeout_streak 2>/dev/null || true
    exit 1
fi
if [ "$RC" -eq 124 ]; then
    STREAK=$(cat state/timeout_streak 2>/dev/null || echo 0)
    STREAK=$((STREAK + 1))
    echo "$STREAK" > state/timeout_streak 2>/dev/null || true
    if [ "$STREAK" -ge 3 ]; then
        echo "us_1h_mlp_shadow rc=124 (${STREAK}회 연속)" >&2
        tail -n 3 state/runner.err >&2 2>/dev/null
        exit 2
    fi
    exit 1
fi
echo "us_1h_mlp_shadow rc=$RC" >&2
tail -n 3 state/runner.err >&2 2>/dev/null
exit 2
